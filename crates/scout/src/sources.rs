//! Port of `internal/scout/sources.go`.
//!
//! A household's own sources: Stremio stream addons it configured itself — its own MediaFusion, Comet, or
//! Torrentio with its debrid account — named in the install config and scraped beside the indexers.
//!
//! They exist because the shared indexer instances increasingly answer only with a debrid account attached,
//! and scout does not send a household's token to a third party to get one. A household that pastes its own
//! addon link sends its token only where it chose to, and the link stays sealed inside the install config like
//! the token does.
//!
//! The URL is the caller's, so the fetch is guarded where it can't be talked around: at dial time, every
//! address a connection is about to reach must be public. A hostname that resolves to the LAN, loopback or
//! the tailnet is refused however it got there — by DNS, a rebinding answer or a redirect.

use std::fmt;
use std::io;
use std::net::IpAddr;
use std::sync::LazyLock;
use std::time::Duration;

use async_trait::async_trait;
use den_upstream::guard::{bare_host as host_str, is_refusal, literal_refused};
use den_upstream::{ClientProfile, Guard, Redirect};
use futures_util::StreamExt;

use crate::config::Config;
use crate::handler::presentation::den_source_facts;
use crate::hostlimit::{new_bounded_host_limiter, HostLimiter};
use crate::locator::SourceLocator;
use crate::rank::{rank_order, RankFilters};
use crate::resolver::claim;
use crate::scrape::{parse_stremio_element, DoError, Doer};

/// Go `ownSources`: the metrics and log name every household source shares. Its hosts are not used as names: they are
/// chosen by whoever built the config, so a map keyed by them would grow with traffic. (Go types it `Indexer`.)
pub(crate) const OWN_SOURCES: &str = "own";

/// Go `maxSources`: how many household sources one config may name. Four is the most that keeps the largest config
/// the field caps admit (each source at `MAX_SOURCE_URL`) inside `MAX_CONFIG_BLOB` once sealed; `tests/core.rs`
/// checks that, and five would not fit. The sources are fetched concurrently, so the count does not lengthen a scrape.
pub(crate) const MAX_SOURCES: usize = 4;
/// Go `maxSourceURL`: the longest source URL kept.
pub(crate) const MAX_SOURCE_URL: usize = 2048;
/// Go `errNotPublic`: the refusal a source connection gets for a non-public address. A reason constant.
pub(crate) use den_upstream::NOT_PUBLIC as ERR_NOT_PUBLIC;

/// Go `normalizeSources` keeps the sources a config may name, as base URLs, in order, without repeats.
pub(crate) fn normalize_sources(raw: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for s in raw {
        if let Some(n) = normalize_source(s) {
            if !out.contains(&n) {
                out.push(n);
                if out.len() == MAX_SOURCES {
                    break;
                }
            }
        }
    }
    out
}

/// Go `normalizeSource` turns a pasted addon link into the base its routes hang off: the `/manifest.json` an
/// addon's configure page hands out is dropped, and a `stremio://` install link read as the https address
/// it stands for. Anything but a plain https URL is refused — no credentials, query or fragment, which a
/// stream path would not keep — and so is a host that is literally a non-public address. The dial guard
/// is the real defence; this keeps a link that can never work out of the config.
pub fn normalize_source(s: &str) -> Option<String> {
    let s = s.trim();
    let s = match s.strip_prefix("stremio://") {
        Some(rest) => format!("https://{rest}"),
        None => s.to_owned(),
    };
    let s = s.strip_suffix("/manifest.json").unwrap_or(&s).trim_end_matches('/').to_owned();
    if s.is_empty() || s.len() > MAX_SOURCE_URL {
        return None;
    }
    // Go's parser reads `https:host` as an opaque URL with no host, which is refused; the url crate would read it
    // as `https://host/`, so the authority marker has to be there to begin with.
    if !s.get(..8).is_some_and(|p| p.eq_ignore_ascii_case("https://")) {
        return None;
    }
    let u = url::Url::parse(&s).ok()?;
    // `https://@host` has an empty user, which Go's `u.User != nil` refuses and the url crate does not report.
    // The url crate also reads `https:///host` and a backslash as the `//host` and `/` they stand for in a browser;
    // Go reads the first as an empty host and refuses the second as a character no host may hold.
    let authority = s[8..].split(['/', '?', '#']).next().unwrap_or_default();
    if u.scheme() != "https"
        || host_str(&u).is_none_or(str::is_empty)
        || authority.is_empty()
        || authority.contains(['@', '\\'])
        || !u.username().is_empty()
        || u.password().is_some()
        || u.query().is_some_and(|q| !q.is_empty())
        || u.fragment().is_some_and(|f| !f.is_empty())
    {
        return None;
    }
    let host = host_str(&u)?;
    if let Ok(ip) = host.parse::<IpAddr>() {
        if !public_addr(ip) {
            return None;
        }
    }
    if host == "localhost" || host.ends_with(".localhost") {
        return None;
    }
    Some(s)
}

/// One stream of an addon's stock Stremio answer that something configured can play, as `rank_addon_streams`
/// returns it.
#[derive(Debug, Clone, PartialEq)]
pub struct AddonSource {
    /// Where the stream sits in the slice it was read from.
    pub index: usize,
    /// What plays it. Without a debrid account this is always a direct link, played as the addon served it.
    pub locator: SourceLocator,
    /// The `denSource` facts Scout states for it (`readiness`, `actions`, and `media` when anything is known). The
    /// caller adds the `sourceOptionId` and play reference its own list uses.
    pub den_source: serde_json::Value,
}

/// An addon's stock Stremio `streams` through the pipeline a scrape's releases go through: each element is parsed
/// as a source's answer is, handed to the resolver that plays it for `config` (`resolver::claim`), and what is left
/// is ranked on media facts, best first. An element nothing configured can play (a torrent with no debrid account,
/// a link no player can be handed) is left out, for the caller to list as unavailable.
///
/// Nothing is filtered or capped, and the elements are not merged with each other: the household chose the addon,
/// so its answer is listed whole and only reordered. `episode` is the requested season and episode, which sinks a
/// release naming another one.
pub fn rank_addon_streams(
    config: &Config,
    streams: &[serde_json::Value],
    episode: Option<[i64; 2]>,
) -> Vec<AddonSource> {
    let mut claimed = Vec::new();
    let mut index = Vec::new();
    for (i, raw) in streams.iter().enumerate() {
        // Claimed one at a time, so each release stays tied to the element it came from.
        if let Some(stream) =
            parse_stremio_element(raw, OWN_SOURCES).and_then(|s| claim(config, vec![s]).pop())
        {
            claimed.push(stream);
            index.push(i);
        }
    }
    let filters = RankFilters { result_cap: i64::MAX, episode, ..Default::default() };
    rank_order(&claimed, filters, None)
        .into_iter()
        .map(|at| AddonSource {
            index: index[at],
            locator: claimed[at].locator.clone(),
            den_source: den_source_facts(&claimed[at]),
        })
        .collect()
}

/// Go `sourceHost`: the host of a source's base URL, or the shared `own` name when it does not parse.
pub(crate) fn source_host(base: &str) -> String {
    match url::Url::parse(base) {
        Ok(u) => host_str(&u).unwrap_or_default().to_owned(),
        Err(_) => OWN_SOURCES.to_owned(),
    }
}

/// Go `sourceLimiter`: household sources are paced like the indexers, per host, but with a ceiling on how many hosts
/// it remembers: the hosts come from configs anyone can build, and `indexerLimiter` keeps a bucket per host forever.
pub(crate) static SOURCE_LIMITER: LazyLock<HostLimiter> =
    LazyLock::new(|| new_bounded_host_limiter(Duration::from_secs(1), 30, 4096));

/// Go `publicAddr`: whether an address is one a source may be fetched from. The classifier is shared with
/// Subtitles and Remux (`den-net`), so every service refuses the same ranges.
pub(crate) use den_net::is_public as public_addr;

/// Go `newSourceClient` is the client household sources are fetched with. No proxy: a proxy is dialled in the
/// source's place, which would put the guard in front of the proxy instead of the source. Redirects stay on
/// https and stop after three hops.
///
/// Go refuses a non-public address in the dialer's `Control` hook, which sees the address of every connection
/// about to be made. reqwest has no such hook, so the same guarantee is built from three pieces that together
/// cover every way a connection gets its address:
///
///  - a host NAME is resolved by `den_upstream::PublicOnly`, which drops every non-public answer before anything connects
///    (and connects to exactly the addresses it returned, so a rebinding answer cannot be swapped in later);
///  - a host that is an IP LITERAL never reaches a resolver, so [`SourceClient::do_request`] judges it before the
///    first request goes out;
///  - the same literal check runs on every redirect hop in [`redirect_verdict`], and a redirect to a name goes
///    through the resolver like any other.
#[derive(Clone)]
pub struct SourceClient {
    client: reqwest::Client,
}

/// The household sources' profile: thirty seconds in all and ten to connect, the redirect verdict below,
/// and the dial-time public-address guard (which is also what keeps the proxy out). Hosts come from caller
/// configs, so even a small idle pool per host can retain unbounded sockets across distinct hosts. Keep no
/// idle connections here; the fixed upstream clients retain their own connection pools.
pub(crate) fn source_profile() -> ClientProfile {
    ClientProfile::new()
        .total(Duration::from_secs(30))
        .connect(Duration::from_secs(10))
        .pool(0, Duration::ZERO)
        .redirect(Redirect::Custom(follow_source_redirect))
        .guard(Guard::PublicDial)
}

pub fn new_source_client() -> SourceClient {
    // An error here can only come from the static configuration above, never from the network.
    let client = source_profile().build().expect("the household source client's static configuration builds");
    SourceClient { client }
}

#[async_trait]
impl Doer for SourceClient {
    async fn do_request(&self, req: reqwest::Request) -> Result<reqwest::Response, DoError> {
        if literal_refused(req.url()) {
            return Err(refused());
        }
        // Without the URL: it carries the household's addon config, which is a credential.
        self.client.execute(req).await.map_err(|e| {
            if is_refusal(&e) {
                refused()
            } else {
                Box::new(e.without_url()) as DoError
            }
        })
    }
}

impl SourceClient {
    /// Fetch one configured addon's bounded JSON resource through the same public-address guard used by Scout.
    pub async fn json(&self, url: url::Url) -> Result<serde_json::Value, JsonError> {
        const MAX_JSON: usize = 4 * 1024 * 1024;
        let request = self.client.get(url).build().map_err(|_| JsonError::Request)?;
        let response = self.do_request(request).await.map_err(|_| JsonError::Transport)?;
        if !response.status().is_success() {
            return Err(JsonError::Status);
        }
        if response.content_length().is_some_and(|length| length > MAX_JSON as u64) {
            return Err(JsonError::TooLarge);
        }
        let mut bytes = Vec::new();
        let mut body = response.bytes_stream();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|_| JsonError::Transport)?;
            if bytes.len().saturating_add(chunk.len()) > MAX_JSON {
                return Err(JsonError::TooLarge);
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes).map_err(|_| JsonError::Invalid)
    }

    /// Fetch a configured addon's manifest for activity forwarding, distinguishing retryable
    /// network/server errors from terminal 4xx/SSRF/JSON failures without leaking URLs.
    pub async fn fetch_manifest(&self, url: url::Url) -> ManifestDelivery {
        const MAX_JSON: usize = 4 * 1024 * 1024;
        let Ok(request) = self.client.get(url).build() else {
            return ManifestDelivery::Terminal;
        };
        let response = match self.do_request(request).await {
            Ok(response) => response,
            Err(err) => {
                return if is_ssrf_refusal(&*err) {
                    ManifestDelivery::Terminal
                } else {
                    ManifestDelivery::Retryable
                };
            }
        };
        let status = response.status();
        if !status.is_success() {
            return if matches!(status.as_u16(), 408 | 429) || status.is_server_error() {
                ManifestDelivery::Retryable
            } else {
                ManifestDelivery::Terminal
            };
        }
        if response.content_length().is_some_and(|length| length > MAX_JSON as u64) {
            return ManifestDelivery::Terminal;
        }
        let mut bytes = Vec::new();
        let mut body = response.bytes_stream();
        while let Some(chunk) = body.next().await {
            let Ok(chunk) = chunk else {
                return ManifestDelivery::Retryable;
            };
            if bytes.len().saturating_add(chunk.len()) > MAX_JSON {
                return ManifestDelivery::Terminal;
            }
            bytes.extend_from_slice(&chunk);
        }
        match serde_json::from_slice(&bytes) {
            Ok(value) => ManifestDelivery::Loaded(value),
            Err(_) => ManifestDelivery::Terminal,
        }
    }

    /// Deliver one Stremio `player` or `library` activity request (`activity-events-v1`).
    /// The response body is ignored; only HTTP status and transport classification matter.
    pub async fn deliver_activity(&self, url: url::Url) -> ActivityDelivery {
        let Ok(request) = self.client.get(url).build() else {
            return ActivityDelivery::Terminal;
        };
        match self.do_request(request).await {
            Ok(response) => {
                let status = response.status();
                if status.is_success() {
                    ActivityDelivery::Delivered
                } else if matches!(status.as_u16(), 408 | 429) || status.is_server_error() {
                    ActivityDelivery::Retryable
                } else {
                    ActivityDelivery::Terminal
                }
            }
            Err(err) => {
                if is_ssrf_refusal(&*err) {
                    ActivityDelivery::Terminal
                } else {
                    ActivityDelivery::Retryable
                }
            }
        }
    }
}

fn is_ssrf_refusal(err: &(dyn std::error::Error + 'static)) -> bool {
    err.downcast_ref::<io::Error>().is_some_and(|io| io.to_string() == ERR_NOT_PUBLIC)
}

/// Outcome of delivering one Stremio activity request without leaking household addon URLs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActivityDelivery {
    Delivered,
    Retryable,
    Terminal,
}

/// Outcome of loading a configured addon's manifest for activity eligibility.
#[derive(Debug)]
pub enum ManifestDelivery {
    Loaded(serde_json::Value),
    Retryable,
    Terminal,
}

/// Why a configured addon's bounded JSON resource could not be read. It deliberately carries no URL because the
/// configured endpoint may contain household credentials.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonError {
    Request,
    Transport,
    Status,
    TooLarge,
    Invalid,
}

impl fmt::Display for JsonError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Request => "invalid addon request",
            Self::Transport => "addon request failed",
            Self::Status => "addon returned an unsuccessful status",
            Self::TooLarge => "addon response is too large",
            Self::Invalid => "addon response is not JSON",
        })
    }
}

impl std::error::Error for JsonError {}

/// Go `errNotPublic`, as the error a refused connection returns.
fn refused() -> DoError {
    Box::new(io::Error::other(ERR_NOT_PUBLIC))
}

/// What the source client does with a redirect.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RedirectVerdict {
    /// Follow it.
    Follow,
    /// Return the redirect response itself, as Go's `http.ErrUseLastResponse` does.
    Stop,
    /// Fail the request: the redirect points at a non-public address.
    Refuse,
}

/// Go `CheckRedirect` on the source client: https only, and at most three hops (`hops` counts the requests made so
/// far, as Go's `len(via)`). A hop that is allowed and is an IP literal is judged like the first request; a name is
/// resolved, and filtered, when it is connected to.
pub(crate) fn redirect_verdict(next: &url::Url, hops: usize) -> RedirectVerdict {
    if next.scheme() != "https" || hops >= 3 {
        RedirectVerdict::Stop
    } else if literal_refused(next) {
        RedirectVerdict::Refuse
    } else {
        RedirectVerdict::Follow
    }
}

fn follow_source_redirect(attempt: reqwest::redirect::Attempt) -> reqwest::redirect::Action {
    match redirect_verdict(attempt.url(), attempt.previous().len()) {
        RedirectVerdict::Follow => attempt.follow(),
        RedirectVerdict::Stop => attempt.stop(),
        RedirectVerdict::Refuse => attempt.error(io::Error::other(ERR_NOT_PUBLIC)),
    }
}
