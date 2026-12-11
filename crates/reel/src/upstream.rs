//! ADDON discovery: imdb id → ordered YouTube trailer candidates, via TMDB (primary) and KinoCheck
//! (fallback). Behind a trait so tests can swap in a fake with no network.

use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use den_upstream::{Pauses, Throttle};
use futures_util::StreamExt;
use serde_json::Value;

use crate::config::Config;

/// Max upstream JSON body we'll buffer.
///
/// 256 KB, down from 4 MB. Asking for `include_video_language={lang},en,null` made these responses
/// 10–30× larger — a title can now come back with 57 videos instead of two — so "these payloads are
/// a few KB" stopped being the whole story, and the cap is the only thing standing between a runaway
/// or hostile body and memory. It is not one buffer either: nothing gates concurrent resolves, so the
/// real ceiling is this times however many `/meta` misses are in flight, and each buffer becomes a
/// `serde_json::Value` tree several times its own size.
///
/// 256 KB still admits roughly a thousand videos for one title, which is orders of magnitude past
/// anything TMDB actually returns.
const MAX_UPSTREAM_BODY: usize = 256 * 1024;

/// How long den-edge's shared TMDB cache is given before TMDB is asked instead. A hit is a local read there; a miss
/// is one TMDB question from the box, well under a second.
const EDGE_TIMEOUT: Duration = Duration::from_secs(4);

/// A source could not be asked: transport error, a wrong key's 401, a 429, a 5xx, a 200 whose body
/// never arrived, or the host pause one of those started. Distinct from a source that answered with
/// nothing, which is a real result.
/// The distinction has to travel with the call — a shared counter compared across one cannot say
/// which lookup faulted, so an unrelated title's outage was read as this one's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoAnswer;

pub type Answered<T> = Result<T, NoAnswer>;

/// The two upstream lookups the resolver needs, plus the title lookup behind the search fallback.
#[async_trait]
pub trait Upstream: Send + Sync {
    /// `tmdb_key` / `kinocheck_key` are the per-request BYOK credentials (from the URL config, or the
    /// env fallback during migration) — resolved by the caller so the upstream holds no key of its own.
    /// An empty `tmdb_key` is `Ok(vec![])`: TMDB was not consulted, which is not a failure.
    async fn tmdb_candidates(
        &self,
        tmdb_key: &str,
        imdb: &str,
        ty: &str,
        lang: &str,
    ) -> Answered<Vec<String>>;
    async fn kinocheck_youtube_id(
        &self,
        kinocheck_key: Option<&str>,
        imdb: &str,
        ty: &str,
        lang: &str,
    ) -> Answered<Option<String>>;
    /// imdb → the title (+ year, e.g. "Hollowroom 2025") for a YouTube-search fallback query, or None on
    /// miss. Used only when TMDB/KinoCheck carry no trailer for the title.
    async fn tmdb_title(&self, tmdb_key: &str, imdb: &str, ty: &str) -> Answered<Option<String>>;
    /// A TMDB id → the title's IMDb id, from TMDB's own `external_ids`. `Ok(None)` when TMDB has no such
    /// title or names no IMDb id for it. Hearth maps a `tmdb:` stream or subtitles request through this.
    async fn tmdb_imdb_id(&self, tmdb_key: &str, tmdb_id: u32, ty: &str) -> Answered<Option<String>>;
    /// Consecutive hard upstream faults, for /health (ADDON-02). Non-HTTP upstreams report 0.
    fn recent_failures(&self) -> u32 {
        0
    }
}

/// Which language band a TMDB /videos entry falls in: the language asked for, English, or other.
///
/// An untagged video (`iso_639_1` absent or empty) lands in `other` rather than being guessed at. We
/// ask for `null` in `include_video_language` so those are not lost, but an untagged video is not
/// evidence of anything, so it sorts behind the two we can actually identify.
fn lang_band(v: &Value, preferred: &str) -> u8 {
    match v["iso_639_1"].as_str() {
        Some(l) if l.eq_ignore_ascii_case(preferred) => 0,
        Some(l) if l.eq_ignore_ascii_case("en") => 1,
        _ => 2,
    }
}

/// Rank a TMDB /videos entry: official trailer first, then trailer, teaser, anything else.
fn rank(v: &Value) -> u8 {
    let ty = v["type"].as_str().unwrap_or("");
    let official = v["official"].as_bool().unwrap_or(false);
    match (ty, official) {
        ("Trailer", true) => 0,
        ("Trailer", _) => 1,
        ("Teaser", _) => 2,
        _ => 3,
    }
}

/// Rank + dedupe a TMDB /videos result into an ordered list of YouTube ids. Pure — unit-tested.
///
/// Ordered by language band first, then by kind (official trailer, trailer, teaser, other). The
/// bands are: the FILM'S OWN language, then English, then anything else.
///
/// `original` is the film's `original_language`, not the viewer's. That is the whole point: a trailer
/// tagged with the viewer's language is a dub or a local-market cut, and the thing worth watching is
/// the film as it was made — with subtitles if the client wants them, which is the client's business.
/// English second because it is both the most common original language and the most likely to exist
/// at all; when the film IS English the two bands coincide and this is simply kind order.
pub fn pick_trailer_candidates(results: &[Value], preferred: &str) -> Vec<String> {
    let mut yt: Vec<&Value> = results
        .iter()
        // An id from upstream is untrusted: it ends up as a cache filename and a yt-dlp -o path,
        // so `../../tmp/evil` would write outside the cache dir. The inbound imdb id is already
        // checked for the same reason; this is the other direction.
        .filter(|v| v["site"] == "YouTube" && v["key"].as_str().is_some_and(crate::is_valid_vid))
        .collect();
    // stable → preserves TMDB order within a rank, like JS's sort
    yt.sort_by_key(|v| (lang_band(v, preferred), rank(v)));
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for v in yt {
        if let Some(k) = v["key"].as_str() {
            if seen.insert(k.to_string()) {
                out.push(k.to_string());
            }
        }
    }
    out
}

pub struct HttpUpstream {
    cfg: Arc<Config>,
    http: reqwest::Client,
    /// Consecutive hard upstream faults (transport / 401 / 403 / 429 / 5xx) — surfaced as `degraded`
    /// on /health (ADDON-02). A 404 "not found" is a miss, not a fault, so it doesn't count.
    fails: AtomicU32,
    /// One pause per upstream and credential. A 429 (or a 503 that names a Retry-After) is about the
    /// caller's allowance, not the title, so the per-title failure cooldown still sent every other
    /// title straight back to an upstream that had just refused. TMDB keys are per install, so one
    /// install's throttle must not stop another's lookups; the server-side fallback key is a single
    /// credential and so a single pause. Keyed by (is TMDB, hash of the credential).
    pauses: Pauses<PauseKey>,
}

type PauseKey = (bool, u64);

/// Epoch time as the pause table's clock.
fn now() -> Duration {
    Duration::from_millis(crate::state::default_clock())
}

impl HttpUpstream {
    pub fn new(cfg: Arc<Config>, http: reqwest::Client) -> HttpUpstream {
        HttpUpstream { cfg, http, fails: AtomicU32::new(0), pauses: crate::state::discovery_pauses() }
    }

    /// The pause a request belongs to: its upstream, and the credential it carries (TMDB's `api_key`
    /// query parameter, or KinoCheck's `X-Api-Key`; none is its own key).
    fn pause_key(&self, url: &str, headers: &[(&str, &str)]) -> PauseKey {
        let from_query = reqwest::Url::parse(url)
            .ok()
            .and_then(|u| u.query_pairs().find(|(k, _)| k == "api_key").map(|(_, v)| v.into_owned()));
        let credential = from_query
            .or_else(|| {
                headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("x-api-key")).map(|(_, v)| v.to_string())
            })
            .unwrap_or_default();
        let mut h = std::collections::hash_map::DefaultHasher::new();
        credential.hash(&mut h);
        (self.counts_toward_health(url), h.finish())
    }

    fn pause_name(key: PauseKey) -> &'static str {
        if key.0 {
            "tmdb"
        } else {
            "kinocheck"
        }
    }

    /// Is this credential's upstream paused?
    fn is_paused(&self, key: PauseKey) -> bool {
        self.pauses.remaining(&key, now()).is_some()
    }

    fn trip(&self, key: PauseKey, stated: Option<Duration>, why: &str) {
        crate::state::note_paused(Self::pause_name(key), why, self.pauses.refuse(&key, stated, now()));
    }

    /// The upstream answered this credential's request: end its pause, unless a refusal landed since it left.
    fn clear_pause(&self, key: PauseKey, observed: den_upstream::Observation) {
        crate::state::note_lifted(Self::pause_name(key), self.pauses.answered(&key, observed));
    }

    /// Is this the source /health speaks for? KinoCheck is a fallback — its outage does not mean
    /// trailers are broken, and counting it let `/health` say "TMDB/KinoCheck have been failing"
    /// while TMDB was answering every request.
    fn counts_toward_health(&self, url: &str) -> bool {
        url.starts_with(&self.cfg.tmdb_base)
    }

    /// Which upstream a URL is, for naming a logged failure's condition.
    fn source(&self, url: &str) -> &'static str {
        if self.counts_toward_health(url) {
            "tmdb"
        } else {
            "kinocheck"
        }
    }

    /// A title's IMDb id from den-edge's shared TMDB cache (`EDGE_URL`): `Some(Some(id))`, `Some(None)` when the
    /// title's record names none, `None` when den-edge gave no usable answer and TMDB itself is to be asked.
    ///
    /// Asked as the title's record with its external ids appended, which den-edge answers from the one record it
    /// keeps per title for every client, a TV's or Den Web's detail page included, and on a miss fetches whole once
    /// with its own key. No key is sent: den-edge substitutes its own. Not part of TMDB's pause or `/health`, which
    /// speak for TMDB, and any refusal (a 404 included: the proxy may be off) falls back rather than being believed.
    async fn edge_imdb_id(&self, edge: &str, tmdb_type: &str, tmdb_id: u32) -> Option<Option<String>> {
        let url = format!("{edge}/tmdb/3/{tmdb_type}/{tmdb_id}?append_to_response=external_ids");
        let res = match self.http.get(&url).timeout(EDGE_TIMEOUT).send().await {
            Ok(res) => res,
            Err(e) => {
                crate::log_limited("edge tmdb transport", || transport_fault_line(&url, e));
                return None;
            }
        };
        if res.status() != reqwest::StatusCode::OK {
            let status = res.status();
            crate::log_limited(&format!("edge tmdb {}", status.as_u16()), || {
                format!("upstream {} -> {status}, asking TMDB", redact(&url))
            });
            return None;
        }
        // Capped as every upstream body is; one past it is asked of TMDB, whose external ids are a few bytes.
        let mut stream = res.bytes_stream();
        let mut buf: Vec<u8> = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.ok()?;
            if buf.len() + chunk.len() > MAX_UPSTREAM_BODY {
                return None;
            }
            buf.extend_from_slice(&chunk);
        }
        let body: Value = serde_json::from_slice(&buf).ok()?;
        // A record for some other title (or no record at all) is no answer about this one.
        if body["id"].as_u64() != Some(u64::from(tmdb_id)) {
            return None;
        }
        let imdb = body["external_ids"]["imdb_id"].as_str().or_else(|| body["imdb_id"].as_str());
        Some(imdb.filter(|id| crate::addon::is_imdb(id)).map(str::to_owned))
    }

    /// `Ok(Some(v))` parsed; `Ok(None)` the upstream said "not there" (404); `Err(NoAnswer)` we did
    /// not get an answer at all.
    async fn get_json(&self, url: &str, headers: &[(&str, &str)]) -> Answered<Option<Value>> {
        let pause_key = self.pause_key(url, headers);
        if self.is_paused(pause_key) {
            // Not asked: the host told us to back off, and asking anyway is what keeps a throttle
            // from lifting. Still no answer — and counted for /health like the 429 it stands in
            // for, or a throttled TMDB would read as healthy just because we stopped asking.
            if self.counts_toward_health(url) {
                self.fails.fetch_add(1, Ordering::Relaxed);
            }
            return Err(NoAnswer);
        }
        let observed = self.pauses.begin(&pause_key);
        let mut req = self.http.get(url);
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        let res = match req.send().await {
            Ok(r) => r,
            Err(e) => {
                // A network/DNS/TLS fault is a HARD failure (vs a 200-with-no-results miss) — log it
                // with the path only. redact() strips the api_key from OUR url, but reqwest's own
                // Display re-appends the whole thing ("… for url (…?api_key=…)"), so redacting one
                // side and interpolating the error beside it published the BYOK key on every
                // outage. without_url() drops reqwest's copy; keep both, or neither works. Once a
                // minute per upstream: an outage fails every lookup the same way.
                crate::log_limited(&format!("{} transport", self.source(url)), || {
                    transport_fault_line(url, e)
                });
                if self.counts_toward_health(url) {
                    self.fails.fetch_add(1, Ordering::Relaxed);
                }
                return Err(NoAnswer);
            }
        };
        let status = res.status();
        // Only a 429, or a 503 that says how long, is the upstream telling this credential to wait. Any
        // other 5xx is that one request failing and says nothing about the next, so it pauses nobody.
        match den_upstream::throttle(status, res.headers(), SystemTime::now()) {
            Some(Throttle::Stated(wait)) => {
                self.trip(pause_key, Some(wait), &format!("answered {}", status.as_u16()))
            }
            Some(Throttle::Unstated) => self.trip(pause_key, None, &format!("answered {}", status.as_u16())),
            None if !status.is_server_error() => {
                // Any other status is the host answering, which ends a pause — a 404 or a bad key's 401
                // included, since those are about the title or the install, not the host's capacity.
                self.clear_pause(pause_key, observed);
                if let Some(ms) = rate_limit_spent_ms(res.headers(), crate::state::default_clock()) {
                    self.pauses.hold(&pause_key, Duration::from_millis(ms), now());
                    eprintln!(
                        "{}: rate limit spent — pausing requests for {}s",
                        Self::pause_name(pause_key),
                        ms.div_ceil(1000)
                    );
                }
            }
            None => {}
        }
        if !status.is_success() {
            // A 404 is a real "this title is not there": a miss, not a fault. KinoCheck answers it
            // for every title it has no trailer for, so it is neither counted nor logged.
            if status == 404 {
                return Ok(None);
            }
            // Surface the faults that mean "misconfigured / throttled / upstream down", so a broken
            // TMDB_KEY isn't a silent empty result — once a minute per upstream and status.
            crate::log_limited(&format!("{} {}", self.source(url), status.as_u16()), || {
                format!("upstream {} -> {status}", redact(url))
            });
            // 401/403 is THIS install's key, not the upstream — and /health is process-wide while
            // keys are per-install, so counting them let one bad key report "TMDB has been failing"
            // for everyone, and a healthy install's traffic cleared the counter so a persistently
            // broken one never surfaced. The CALLER still hears about it: a wrong key means this
            // request got no answer, which is a different question from whether TMDB is up.
            if (status == 429 || status.is_server_error()) && self.counts_toward_health(url) {
                self.fails.fetch_add(1, Ordering::Relaxed);
            }
            return Err(NoAnswer);
        }
        // Cap the body (defense-in-depth beyond the 15s timeout): these JSON payloads are small, so a
        // multi-MB response is either broken or hostile — stop reading rather than buffer it all.
        let mut stream = res.bytes_stream();
        let mut buf: Vec<u8> = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = match chunk {
                Ok(c) => c,
                // A body that stalls or truncates after a 200 — the shape an overloaded upstream
                // takes. Everything below returns the same empty result as "no trailer", so a
                // status line alone must not count as an answer: it used to return here silently,
                // having ALREADY cleared the health signal, and the caller then pinned "no trailer"
                // for an hour for every install.
                Err(e) => return self.no_answer(url, &body_fault_why(e)),
            };
            if buf.len() + chunk.len() > MAX_UPSTREAM_BODY {
                return self.no_answer(url, &format!("body over {MAX_UPSTREAM_BODY} bytes"));
            }
            buf.extend_from_slice(&chunk);
        }
        let Ok(v) = serde_json::from_slice(&buf) else {
            return self.no_answer(url, "body was not JSON");
        };
        if self.counts_toward_health(url) {
            self.fails.store(0, Ordering::Relaxed); // a parsed TMDB response clears the signal
        }
        Ok(Some(v))
    }

    /// Log and return: we did not get an answer, whatever the status line said. A fault that lands
    /// after the status line is the same outage as one that lands before it — reqwest's timeout
    /// spans the body read, so which side of the line a wedged upstream falls on is arbitrary.
    fn no_answer(&self, url: &str, why: &str) -> Answered<Option<Value>> {
        crate::log_limited(&format!("{} body", self.source(url)), || {
            format!("upstream {}: {why}", redact(url))
        });
        if self.counts_toward_health(url) {
            self.fails.fetch_add(1, Ordering::Relaxed);
        }
        Err(NoAnswer)
    }
}

/// The log line for a transport fault, built here so it can be tested for what it must NOT contain.
///
/// Both halves have to be redacted. `redact()` strips the api_key from our own URL, but reqwest's
/// Display re-appends the entire thing ("… for url (…?api_key=…)") whenever the error carries one,
/// so interpolating the error beside a redacted URL published the BYOK key on every transport fault
/// — throughout precisely the outage that generates the most log lines.
/// An error plus its source chain. Display alone is a bare category ("error sending request",
/// "error decoding response body") that renders connection-refused, DNS failure, TLS failure and
/// timeout identically — the cause is only in the chain. Debug carries it too, but re-includes the
/// url and with it the api_key, so walk source(): those are hyper/rustls/std errors, which never
/// carry a url.
fn cause_chain(e: &(dyn std::error::Error + 'static)) -> String {
    let mut out = e.to_string();
    let mut cause = e.source();
    while let Some(c) = cause {
        out.push_str(&format!(": {c}"));
        cause = c.source();
    }
    out
}

/// Why a body read failed, with its cause. Same reason as `transport_fault_line`: "error decoding
/// response body" is identical for a truncation and for a timeout, and the difference — one is the
/// upstream dying mid-response, the other is it wedging — is the whole diagnostic.
pub(crate) fn body_fault_why(e: reqwest::Error) -> String {
    // Body errors carry no url today (reqwest sets one only on the send path), so this is belt and
    // braces — but the function is pub(crate), and a future caller handing it a send-path error
    // would leak the api_key immediately. Costs nothing to not depend on that.
    format!("body read failed ({})", cause_chain(&e.without_url()))
}

pub(crate) fn transport_fault_line(url: &str, e: reqwest::Error) -> String {
    // without_url() is what keeps the api_key out: reqwest's Display re-appends the whole url, and
    // it is the only error in the chain that carries one.
    let e = e.without_url();
    format!("upstream request failed: {} ({})", redact(url), cause_chain(&e))
}

/// Drop the query string (which carries `api_key=…`) so a logged URL never leaks the key.
fn redact(url: &str) -> &str {
    url.split('?').next().unwrap_or(url)
}

/// `Retry-After` as a delay in ms — delta-seconds or an HTTP-date — capped at `PAUSE_CAP_MS`. `None`
/// when absent, unreadable or already past, and the caller falls back to its own exponential window:
/// "retry now" on a 429 is not advice worth taking.
pub(crate) fn retry_after_ms(headers: &reqwest::header::HeaderMap, now: u64) -> Option<u64> {
    let wait = den_upstream::retry_after(headers, UNIX_EPOCH + Duration::from_millis(now))?;
    (!wait.is_zero()).then_some(wait.as_millis() as u64)
}

/// How long until the rate-limit window resets, in ms, when a response says none of it is left
/// (`den_upstream::exhausted_for` reads the spellings).
pub(crate) fn rate_limit_spent_ms(headers: &reqwest::header::HeaderMap, now: u64) -> Option<u64> {
    den_upstream::exhausted_for(headers, UNIX_EPOCH + Duration::from_millis(now))
        .map(|w| w.as_millis() as u64)
}

#[async_trait]
impl Upstream for HttpUpstream {
    /// `tmdb:<id>` goes straight to /videos; an imdb id resolves through /find first. Ordered YouTube
    /// trailer candidates, `[]` on miss.
    async fn tmdb_candidates(&self, tmdb_key: &str, id: &str, ty: &str, lang: &str) -> Answered<Vec<String>> {
        if tmdb_key.is_empty() {
            return Ok(Vec::new()); // not consulted, which is not a failure
        }
        let key = tmdb_key;
        let tmdb_type = if ty == "series" { "tv" } else { "movie" };
        // A tmdb id is the one TMDB wants, so it reaches the videos below with no lookup at all. An imdb
        // id costs a /find first — exactly the round trip a client already holding a tmdb id need not pay.
        let hit_id = match id.strip_prefix("tmdb:") {
            Some(n) => n.to_string(),
            None => {
                let find_url =
                    format!("{}/find/{id}?external_source=imdb_id&api_key={key}", self.cfg.tmdb_base);
                let Some(found) = self.get_json(&find_url, &[]).await? else {
                    return Ok(Vec::new());
                };
                let results =
                    if tmdb_type == "movie" { &found["movie_results"] } else { &found["tv_results"] };
                let Some(hit) = results.get(0).and_then(|h| h["id"].as_i64()) else {
                    return Ok(Vec::new());
                };
                hit.to_string()
            }
        };
        // `include_video_language` is what makes this work at all.
        //
        // Without it, `/videos` returns only videos TAGGED with `language=` — and with no `language=`
        // at all TMDB defaults to en-US, which is the same thing. Measured against the live API:
        // Amélie returns 14 videos, all English, and NOT its two French trailers.
        //
        // `null` is what keeps an UNTAGGED video, which is how a great many original trailers arrive.
        //
        // The language asked for is the caller's preference, English unless it says otherwise, and it
        // is deliberately a preference rather than the film's own language: reading `original_language`
        // meant a /find on every lookup, which is the round trip a tmdb id exists to avoid. A film's own
        // trailer is usually untagged and still arrives through `null`; what is lost is one tagged
        // French video for Amélie, against a lookup saved on every title.
        //
        // A caller that DOES ask (`?lang=es`) gets Spanish first, then English, then the untagged —
        // worth knowing that a video tagged `es` is often a dub rather than the film as made, which is
        // why nothing asks for it by default.
        let videos_url = format!(
            "{}/{tmdb_type}/{hit_id}/videos?api_key={key}&language=en&include_video_language={lang},en,null",
            self.cfg.tmdb_base
        );
        let Some(data) = self.get_json(&videos_url, &[]).await? else {
            return Ok(Vec::new());
        };
        let empty = Vec::new();
        let results = data["results"].as_array().unwrap_or(&empty);
        Ok(pick_trailer_candidates(results, lang))
    }

    /// An imdb or tmdb id → "Title Year", for the YouTube-search fallback query. None on miss.
    async fn tmdb_title(&self, tmdb_key: &str, id: &str, ty: &str) -> Answered<Option<String>> {
        if tmdb_key.is_empty() {
            return Ok(None); // not consulted, which is not a failure
        }
        let tmdb_type = if ty == "series" { "tv" } else { "movie" };
        // A tmdb id names the title's own record, which carries the name and date outright; an imdb id
        // has to be looked up before anything can be read off it.
        let (url, named_outright) = match id.strip_prefix("tmdb:") {
            Some(n) => (format!("{}/{tmdb_type}/{n}?api_key={tmdb_key}", self.cfg.tmdb_base), true),
            None => (
                format!("{}/find/{id}?external_source=imdb_id&api_key={tmdb_key}", self.cfg.tmdb_base),
                false,
            ),
        };
        let Some(found) = self.get_json(&url, &[]).await? else {
            return Ok(None);
        };
        let hit = if named_outright {
            Some(&found)
        } else if tmdb_type == "movie" {
            found["movie_results"].get(0)
        } else {
            found["tv_results"].get(0)
        };
        let Some(hit) = hit else { return Ok(None) };
        // Movies carry `title` + `release_date`; TV carries `name` + `first_air_date`.
        let Some(title) = hit["title"].as_str().or_else(|| hit["name"].as_str()) else {
            return Ok(None);
        };
        let title = title.trim();
        if title.is_empty() {
            return Ok(None);
        }
        let year = hit["release_date"]
            .as_str()
            .or_else(|| hit["first_air_date"].as_str())
            .and_then(|d| d.get(0..4))
            .filter(|y| y.len() == 4);
        Ok(Some(match year {
            Some(y) => format!("{title} {y}"),
            None => title.to_string(),
        }))
    }

    async fn tmdb_imdb_id(&self, tmdb_key: &str, tmdb_id: u32, ty: &str) -> Answered<Option<String>> {
        let tmdb_type = if ty == "series" { "tv" } else { "movie" };
        if let Some(edge) = &self.cfg.edge_url {
            if let Some(found) = self.edge_imdb_id(edge, tmdb_type, tmdb_id).await {
                return Ok(found);
            }
        }
        if tmdb_key.is_empty() {
            return Err(NoAnswer); // no key, so nothing was asked: not evidence the title has no IMDb id
        }
        let url = format!("{}/{tmdb_type}/{tmdb_id}/external_ids?api_key={tmdb_key}", self.cfg.tmdb_base);
        let Some(found) = self.get_json(&url, &[]).await? else {
            return Ok(None);
        };
        Ok(found["imdb_id"].as_str().filter(|id| crate::addon::is_imdb(id)).map(str::to_owned))
    }

    /// KinoCheck discovery fallback: an imdb OR tmdb id → the official trailer's YouTube id (or None).
    /// It takes either, so a tmdb id needs no resolving here — and it answers without a key, which is
    /// what a caller with no TMDB key of its own is left with.
    async fn kinocheck_youtube_id(
        &self,
        kinocheck_key: Option<&str>,
        id: &str,
        ty: &str,
        lang: &str,
    ) -> Answered<Option<String>> {
        let endpoint = if ty == "series" { "shows" } else { "movies" };
        let language = if lang.starts_with("de") { "de" } else { "en" };
        let param = match id.strip_prefix("tmdb:") {
            Some(n) => format!("tmdb_id={n}"),
            None => format!("imdb_id={id}"),
        };
        let url =
            format!("{}/{endpoint}?{param}&categories=Trailer&language={language}", self.cfg.kinocheck_base);
        let mut headers: Vec<(&str, &str)> = vec![("Accept", "application/json")];
        if let Some(k) = kinocheck_key {
            headers.push(("X-Api-Key", k));
            headers.push(("X-Api-Host", "api.kinocheck.com"));
        }
        let Some(data) = self.get_json(&url, &headers).await? else {
            return Ok(None);
        };
        Ok(data["trailer"]["youtube_video_id"]
            .as_str()
            .filter(|id| crate::is_valid_vid(id))
            .map(|s| s.to_string()))
    }

    fn recent_failures(&self) -> u32 {
        self.fails.load(Ordering::Relaxed)
    }
}
