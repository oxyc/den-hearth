//! TorBox's managed-HLS adapter.
//!
//! This module only prepares a direct HLS result. Hearth owns whether it is eligible, candidate ordering,
//! and fallback to Remux. It is deliberately not wired into Scout's existing play route.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use reqwest::header::{HeaderValue, ACCEPT, AUTHORIZATION};
use serde::Deserialize;

use crate::cache::{Cache, CacheClass};
use crate::client::ClientPlayable;
use crate::config::{Config, DebridService};
use crate::loglimit::log_limited;
use crate::managed_subtitles::Sidecar;
use crate::metrics::metrics;
use crate::scrape::{DoError, Doer};
use crate::stores::refusal::{is_torrent_gone, refusal_is_about_the_account, without_url};
use crate::stores::torbox::{TorBoxStore, TORBOX_API};
use crate::stores::{redact_token, ResolveTarget, StoreError};

const CREATE_STREAM_URL: &str = "https://api.torbox.app/v1/api/stream/createstream";
const CREATE_BODY_LIMIT: usize = 64 << 10;
const PLAYLIST_BODY_LIMIT: usize = 256 << 10;
const PLAYLIST_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a managed request waits for an add that is still settling (see `prepare_when_settled`), and how often it
/// looks again. The same eight seconds Scout gives a status read (`DEFAULT_STATUS_BUDGET`).
const ITEM_SETTLE_WAIT: Duration = Duration::from_secs(8);
const ITEM_SETTLE_POLL: Duration = Duration::from_secs(1);
const SUBTITLE_SIDECAR_TTL: Duration = Duration::from_secs(30 * 24 * 60 * 60);
/// TorBox's published managed-stream CDN base domains. Keep this an explicit list: accepting an arbitrary
/// `tb-cdn.*` suffix would turn TorBox's signed URL into an open redirect to a lookalike domain.
const MANAGED_HLS_CDN_SUFFIXES: [&str; 7] =
    [".tb-cdn.cx", ".tb-cdn.io", ".tb-cdn.pw", ".tb-cdn.sh", ".tb-cdn.st", ".tb-cdn.to", ".tb-cdn.earth"];

/// The only distinctions Hearth needs while trying candidates and deciding whether to fall back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagedHlsError {
    /// The selected TorBox item or file does not exist. Another candidate may still work.
    NotFound,
    /// Every listed release asked for is Dolby Vision, whose managed rendition is known to be damaged. Remux plays it.
    DolbyVision,
    /// A receiver would need every listed release asked for converted (its `playable` says so). Remux can.
    ReceiverUnsupported,
    /// The account was not authorized to create the stream.
    Refused,
    /// TorBox rejected the API credential. Kept separate so the caller can tell the user to fix their key.
    Authentication,
    /// The account is valid but its plan does not permit managed streaming.
    Entitlement,
    /// TorBox asked this credential to wait. The shared transport also remembers and enforces the pause.
    RateLimited { retry_after: Option<Duration> },
    /// The request failed before TorBox returned an HTTP response.
    Transport,
    /// TorBox returned a response that did not match the documented/observed JSON contract.
    MalformedResponse,
    /// TorBox returned a URL outside the deliberately narrow HTTPS CDN allow-list.
    UnsafeResponse,
    /// The signed playlist could not be verified without following redirects or exceeding its strict bounds.
    PlaylistUnavailable,
    /// TorBox, its answer, or the returned playlist was temporarily unusable.
    Unavailable,
    /// TorBox is known down (Scout's play route answers `debrid_down` now too), so it was not asked. Asking again
    /// can help after `retry_after`, when the next recovery probe is let through.
    DebridDown { retry_after: Duration },
}

impl ManagedHlsError {
    /// Stable, non-secret detail suitable for an error response, metric label, or log line.
    pub fn code(self) -> &'static str {
        match self {
            Self::NotFound => "torbox_item_not_found",
            Self::DolbyVision => "torbox_dolby_vision_unsupported",
            Self::ReceiverUnsupported => "torbox_receiver_unsupported",
            Self::Refused => "torbox_refused",
            Self::Authentication => "torbox_authentication_failed",
            Self::Entitlement => "torbox_managed_streaming_unavailable_for_plan",
            Self::RateLimited { .. } => "torbox_rate_limited",
            Self::Transport => "torbox_unreachable",
            Self::MalformedResponse => "torbox_malformed_response",
            Self::UnsafeResponse => "torbox_unsafe_stream_url",
            Self::PlaylistUnavailable => "torbox_playlist_unavailable",
            Self::Unavailable => "torbox_unavailable",
            Self::DebridDown { .. } => "torbox_down",
        }
    }

    pub fn retry_after(self) -> Option<Duration> {
        match self {
            Self::RateLimited { retry_after } => retry_after,
            Self::DebridDown { retry_after } => Some(retry_after),
            _ => None,
        }
    }
}

/// Hearth's title-level managed-playback question. Provider identifiers deliberately do not appear here.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ManagedHlsRequest {
    pub imdb: String,
    pub season: Option<i64>,
    pub episode: Option<i64>,
    /// Preferred audio languages, most wanted first. Managed HLS must not discard the same choice Remux honours.
    pub audio: Vec<String>,
    /// A concrete track chosen from a previous managed answer. Unlike a preference, this must be preserved.
    pub audio_track: Option<i64>,
    /// When present, keep the user's explicit release selection instead of choosing the first ranked release.
    pub filename: Option<String>,
    /// Exact neutral source choice. A miss is never permission to rank another release.
    pub source_option_id: Option<String>,
    /// The same browser capability report Scout already uses for stream-list ranking.
    pub playable: Option<ClientPlayable>,
    /// Asked for a receiver, which plays TorBox's stream as it is: a release `playable` says its video would have to
    /// be converted for is left to Remux, rather than handed over to fail on the TV.
    pub receiver: bool,
    /// The packaged TV platform, where one has identified itself. Browser-native HLS remains unspecified.
    pub platform: Option<String>,
    /// TorBox's zero-based position in `metadata.subtitles`. None keeps subtitles out of the managed playlist.
    pub subtitle: Option<i64>,
    /// A viewer pressed Play and is waiting (`X-Den-Early-Answer`): the release list may go out before the slowest
    /// indexer (`LATE_GRACE`). Not for a release named by `filename`, which only a complete list is sure to hold.
    pub early_answer: bool,
    /// The viewer chose Play anyway on a title with only cinema recordings (`allowCinema=1` on the stream list).
    pub allow_cinema_recordings: bool,
}

/// Non-secret release metadata returned beside a managed URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedHlsRelease {
    pub label: String,
    pub filename: String,
    pub size: Option<i64>,
}

/// A verified direct result. The URL's `Debug` output remains redacted through `ManagedHlsUrl`.
#[derive(Clone, PartialEq, Eq)]
pub struct ManagedHlsResult {
    pub url: ManagedHlsUrl,
    pub release: ManagedHlsRelease,
    pub subtitles: Vec<ManagedHlsSubtitle>,
    pub selected_subtitle: Option<i64>,
    /// Container-order languages when the probe accounted for every audio track.
    pub audio_tracks: Vec<String>,
    pub audio_track: i64,
}

/// One embedded track TorBox found in the selected file. All strings are display metadata, never capabilities.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedHlsSubtitle {
    pub index: i64,
    pub language: Option<String>,
    pub name: Option<String>,
    pub codec: Option<String>,
    /// Complete, formatting-neutral WebVTT extracted through Matroska's index. Never an upstream capability.
    pub sidecar: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedHlsPrepared {
    pub url: ManagedHlsUrl,
    pub subtitles: Vec<ManagedHlsSubtitle>,
    pub selected_subtitle: Option<i64>,
}

/// The internal seam Handler uses, so title selection and provider resolution stay separate responsibilities.
#[async_trait]
pub trait ManagedHlsResolver: Send + Sync {
    async fn resolve(
        &self,
        config: &Config,
        target: &ResolveTarget,
        subtitle: Option<i64>,
    ) -> Result<ManagedHlsPrepared, ManagedHlsError>;
}

impl fmt::Debug for ManagedHlsResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManagedHlsResult")
            .field("url", &self.url)
            .field("release", &self.release)
            .field("audio_tracks", &self.audio_tracks)
            .field("audio_track", &self.audio_track)
            .finish()
    }
}

/// A validated TorBox CDN URL. Its `Debug` representation is intentionally redacted because the query is a
/// bearer credential.
#[derive(Clone, PartialEq, Eq)]
pub struct ManagedHlsUrl(reqwest::Url);

impl ManagedHlsUrl {
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    pub fn into_string(self) -> String {
        self.0.into()
    }

    #[cfg(test)]
    pub(crate) fn fixture(raw: &str) -> Self {
        Self(validate_hls_url(raw).expect("a valid managed-HLS fixture URL"))
    }
}

impl fmt::Debug for ManagedHlsUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ManagedHlsUrl([redacted])")
    }
}

/// A small client Hearth can retain and call after it has selected a TorBox torrent and file.
pub struct TorBoxManagedHls {
    create_client: Arc<dyn Doer>,
    cache: Arc<dyn Cache>,
    // Separate from Scout's normal read client: a signed playlist URL must never be replayed to a redirect
    // target. The five-second outer deadline is the total bound; the client timeout is defence in depth.
    probe_client: reqwest::Client,
    subtitle_slots: Arc<tokio::sync::Semaphore>,
}

impl TorBoxManagedHls {
    pub fn new(create_client: Arc<dyn Doer>, cache: Arc<dyn Cache>) -> Result<Self, ManagedHlsError> {
        let probe_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(PLAYLIST_PROBE_TIMEOUT);
        #[cfg(feature = "stub-upstreams")]
        let probe_client = stub_cdn(probe_client);
        let probe_client = probe_client.build().map_err(|_| ManagedHlsError::Unavailable)?;
        Ok(Self {
            create_client,
            cache,
            probe_client,
            // One extractor may use high concurrency for tiny, sparse CDN ranges. Keeping a single global slot
            // prevents simultaneous viewers from multiplying that bounded fan-out against TorBox.
            subtitle_slots: Arc::new(tokio::sync::Semaphore::new(1)),
        })
    }

    /// Resolves Scout's ordinary target to the account-local TorBox torrent and file, then creates and probes
    /// one managed stream. Provider ids never cross this boundary. Torrent acquisition goes through the same
    /// add-budgeted, refusal-aware path as ordinary Scout playback.
    async fn resolve_target(
        &self,
        config: &Config,
        target: &ResolveTarget,
        subtitle: Option<i64>,
    ) -> Result<ManagedHlsPrepared, ManagedHlsError> {
        let token = config
            .debrid
            .iter()
            .find(|account| account.service == DebridService::TorBox)
            .map(|account| account.token.as_str())
            .ok_or(ManagedHlsError::Refused)?;

        let store = TorBoxStore {
            token: token.to_owned(),
            client: self.create_client.clone(),
            cache: Some(self.cache.clone()),
            api: TORBOX_API.to_owned(),
        };
        let (torrent_id, file_id, direct_file) =
            prepare_when_settled(&store, target).await.map_err(|error| {
                let reason = store_reason(&error);
                report_resolution_failure(reason, classify_store_error(error))
            })?;

        let sidecar_key = subtitle.map(|ordinal| {
            format!(
                "torbox-sidecar-v1:{}:{}:{ordinal}",
                target.info_hash,
                file_id.map_or_else(|| "single".to_owned(), |value| value.to_string())
            )
        });
        let cached = sidecar_key
            .as_deref()
            .and_then(|key| self.cache.get(key))
            .filter(|vtt| vtt.starts_with("WEBVTT\n") && vtt.len() <= 2 * 1024 * 1024)
            .zip(subtitle)
            .map(|(vtt, ordinal)| Sidecar { ordinal, vtt: vtt.to_string() });
        // The metadata-only request has no selected track to extract, and a cache hit has nothing left to extract.
        // Neither competes for the extraction slot.
        let extraction = match (subtitle, &cached) {
            (Some(ordinal), None) => {
                match (direct_file, self.subtitle_slots.clone().try_acquire_owned().ok()) {
                    (Some(direct_file), Some(slot)) => {
                        let cache = self.cache.clone();
                        Some(async move {
                            let _slot = slot;
                            let sidecars =
                                crate::managed_subtitles::sidecars(&direct_file, Some(ordinal)).await;
                            if let (Some(key), [sidecar]) = (sidecar_key.as_deref(), sidecars.as_slice()) {
                                cache.put_class(key, &sidecar.vtt, SUBTITLE_SIDECAR_TTL, CacheClass::Durable);
                            }
                            sidecars
                        })
                    }
                    (None, _) => {
                        report_sidecar_skipped("direct_file_unavailable", subtitle);
                        None
                    }
                    (Some(_), None) => {
                        report_sidecar_skipped("extractor_busy", subtitle);
                        None
                    }
                }
            }
            _ => None,
        };
        let audio_track = target.audio_track;
        let created = with_selected_subtitle(subtitle, cached, extraction, |selected| {
            self.create(token, torrent_id, file_id, selected, audio_track)
        })
        .await;
        if created == Err(ManagedHlsError::NotFound) {
            store.forget_torrent_id(&target.info_hash);
        }
        created
    }

    async fn create(
        &self,
        token: &str,
        torrent_id: i64,
        file_id: Option<i64>,
        subtitle: Option<i64>,
        audio_track: Option<i64>,
    ) -> Result<ManagedHlsPrepared, ManagedHlsError> {
        let audio_track = audio_track.unwrap_or(0);
        let request = create_request(token, torrent_id, file_id, subtitle, audio_track)
            .map_err(report_create_failure_without_status)?;
        let host = request.url().host_str().unwrap_or("unknown").to_owned();
        // A GET whose only effect is a stream URL for the account's own file, with scrobbling off: the same call this
        // adapter repeats on every Play and every subtitle switch. Sending it again after an attempt that got no
        // response asks for nothing a viewer pressing Play again would not.
        let sent = send_with_one_connection_retry(
            || {
                let attempt = request.try_clone();
                async move {
                    match attempt {
                        Some(attempt) => self.create_client.do_request(attempt).await,
                        None => Err("createstream request cannot be repeated".into()),
                    }
                }
            },
            |error: &DoError| TransportFailure::of(error.as_ref()),
        )
        .await;
        if let (Ok(_), Some(first)) = (&sent.result, &sent.first_failure) {
            report_connection_retry("createstream", &transport_detail(first.as_ref(), &host, token, 1));
        }
        let attempts = sent.attempts();
        let mut response = match sent.result {
            Ok(response) => response,
            Err(error) => {
                metrics().torbox_call("createstream", false);
                return Err(report_create_failure_with(
                    ManagedHlsError::Transport,
                    None,
                    &transport_detail(error.as_ref(), &host, token, attempts),
                ));
            }
        };
        let status = response.status();
        if status == reqwest::StatusCode::UNAUTHORIZED {
            metrics().torbox_call("createstream", false);
            return Err(report_create_failure(ManagedHlsError::Authentication, Some(status)));
        }
        if status == reqwest::StatusCode::FORBIDDEN {
            metrics().torbox_call("createstream", false);
            return Err(report_create_failure(ManagedHlsError::Refused, Some(status)));
        }
        if status == reqwest::StatusCode::PAYMENT_REQUIRED {
            metrics().torbox_call("createstream", false);
            return Err(report_create_failure(ManagedHlsError::Entitlement, Some(status)));
        }
        if let Some(throttle) = den_upstream::throttle(status, response.headers(), SystemTime::now()) {
            let retry_after = match throttle {
                den_upstream::Throttle::Stated(wait) => Some(wait),
                den_upstream::Throttle::Unstated => None,
            };
            metrics().torbox_call("createstream", false);
            return Err(report_create_failure(ManagedHlsError::RateLimited { retry_after }, Some(status)));
        }
        let body = read_capped(&mut response, CREATE_BODY_LIMIT).await.map_err(|_| {
            metrics().torbox_call("createstream", false);
            report_create_failure(ManagedHlsError::MalformedResponse, Some(status))
        })?;
        if status != reqwest::StatusCode::OK {
            metrics().torbox_call("createstream", false);
            return Err(report_create_failure(classify_failure(&body), Some(status)));
        }

        let prepared = parse_success(&body, subtitle, audio_track).map_err(|error| {
            metrics().torbox_call("createstream", false);
            report_create_failure(error, Some(status))
        })?;
        metrics().torbox_call("createstream", true);
        probe_playlist(&self.probe_client, &prepared.url.0).await?;
        Ok(prepared)
    }
}

/// The stream a subtitle choice plays. A cached sidecar sits beside TorBox's subtitle-free stream: asking TorBox for
/// the same track there would burn it into the video, under the browser's own copy. Without one, the answer is TorBox's
/// stream with the track burned in, and a cold extraction runs on after it only to fill the cache for the next choice
/// of this track. The answer never waits for that extraction: against a slow TorBox CDN node it runs to its minute-long
/// deadline (`managed_subtitles::DEADLINE`) and then produces nothing, while the viewer is left at "Switching subtitles".
async fn with_selected_subtitle<Create, Created, Extraction>(
    subtitle: Option<i64>,
    cached: Option<Sidecar>,
    extraction: Option<Extraction>,
    create: Create,
) -> Result<ManagedHlsPrepared, ManagedHlsError>
where
    Create: FnOnce(Option<i64>) -> Created,
    Created: Future<Output = Result<ManagedHlsPrepared, ManagedHlsError>>,
    Extraction: Future<Output = Vec<Sidecar>> + Send + 'static,
{
    match (subtitle, cached) {
        (Some(_), Some(sidecar)) => create(None).await.map(|mut prepared| {
            attach(&mut prepared, vec![sidecar]);
            prepared
        }),
        (Some(ordinal), None) => {
            if let Some(extraction) = extraction {
                tokio::spawn(extraction);
            }
            create(Some(ordinal)).await
        }
        (None, _) => create(None).await,
    }
}

fn attach(prepared: &mut ManagedHlsPrepared, sidecars: Vec<Sidecar>) {
    if !sidecars.is_empty() {
        log_limited(
            "managed-subtitle-sidecar-ready",
            &format!("managed HLS: prepared {} indexed subtitle sidecar(s)", sidecars.len()),
        );
    }
    for sidecar in sidecars {
        if let Some(track) = prepared.subtitles.iter_mut().find(|track| track.index == sidecar.ordinal) {
            track.sidecar = Some(sidecar.vtt);
        }
    }
}

/// Cross-repo e2e builds only: `HEARTH_STUB_TORBOX_CDN=<cdn host>=<ip:port>` sends the playlist probe for that
/// TorBox CDN name to a local https fake with a self-signed certificate. The URL's own checks are unchanged.
#[cfg(feature = "stub-upstreams")]
fn stub_cdn(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    let Ok(stub) = std::env::var("HEARTH_STUB_TORBOX_CDN") else { return builder };
    let Some((host, addr)) = stub.split_once('=') else { return builder };
    let Ok(addr) = addr.parse::<std::net::SocketAddr>() else { return builder };
    builder.resolve(host, addr).danger_accept_invalid_certs(true)
}

/// `prepare_managed_item`, waiting a bounded time for an add that is still settling. `AddInFlight` (an add of ours
/// is out and unanswered) and `AddQueued` (TorBox parked the add) both mean the release IS being fetched into this
/// account, so an immediate refusal only makes the viewer press again; the answer usually lands within seconds, when
/// the pending add settles and records the torrent id. Every other error is a fact about the request (a rejected key,
/// a refusal, a missing item, a backoff) that waiting cannot change, so it is returned at once.
async fn prepare_when_settled(
    store: &TorBoxStore,
    target: &ResolveTarget,
) -> Result<(i64, Option<i64>, Option<String>), StoreError> {
    let deadline = tokio::time::Instant::now() + ITEM_SETTLE_WAIT;
    loop {
        match store.prepare_managed_item(target).await {
            Err(StoreError::AddInFlight | StoreError::AddQueued)
                if tokio::time::Instant::now() + ITEM_SETTLE_POLL <= deadline =>
            {
                tokio::time::sleep(ITEM_SETTLE_POLL).await;
            }
            settled => return settled,
        }
    }
}

fn report_sidecar_skipped(reason: &'static str, selected: Option<i64>) {
    log_limited(
        &format!("managed-subtitle-sidecar-skipped-{reason}"),
        &format!(
            "managed HLS: indexed subtitle sidecar unavailable: outcome=skipped reason={reason} selected={}",
            selected.map_or_else(|| "all".to_owned(), |value| value.to_string())
        ),
    );
}

fn report_create_failure(error: ManagedHlsError, status: Option<reqwest::StatusCode>) -> ManagedHlsError {
    report_create_failure_with(error, status, "")
}

/// `report_create_failure` with `detail` (a `transport_detail`, already redacted) appended to its one line.
fn report_create_failure_with(
    error: ManagedHlsError,
    status: Option<reqwest::StatusCode>,
    detail: &str,
) -> ManagedHlsError {
    let status = status.map_or_else(|| "none".to_owned(), |status| status.as_u16().to_string());
    let retry = error.retry_after().map_or_else(|| "none".to_owned(), |wait| wait.as_secs().to_string());
    let detail = if detail.is_empty() { String::new() } else { format!(" {detail}") };
    log_limited(
        error.code(),
        &format!(
            "managed HLS: TorBox createstream failed: cause={} http_status={status} retry_after_seconds={retry}{detail}",
            error.code()
        ),
    );
    error
}

fn report_create_failure_without_status(error: ManagedHlsError) -> ManagedHlsError {
    report_create_failure(error, None)
}

/// `detail` is a `transport_detail` when the probe got no response, and None for an answer that did not count.
fn report_probe_failure(detail: Option<&str>) -> ManagedHlsError {
    let error = ManagedHlsError::PlaylistUnavailable;
    let detail = detail.map_or_else(String::new, |detail| format!(" {detail}"));
    log_limited(
        error.code(),
        &format!("managed HLS: TorBox playlist probe failed: cause={}{detail}", error.code()),
    );
    error
}

/// A first attempt that got no response, followed by a second that did. Logged so a recurring server-side close
/// stays visible after the retry has hidden it from the viewer.
fn report_connection_retry(call: &'static str, detail: &str) {
    log_limited(
        &format!("torbox-connection-retry-{call}"),
        &format!("managed HLS: TorBox {call} answered on its second attempt after: {detail}"),
    );
}

/// How a request that got no HTTP response failed, read by type from the error's chain. reqwest says only "error
/// sending request"; the cause underneath (a hyper or io error) is what tells a pooled keep-alive connection the
/// server was closing apart from a host that is down or a budget that ran out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TransportFailure {
    /// No connection was made (refused, name lookup, TLS handshake), so the request never reached the server.
    Connect,
    /// The connection closed before a response arrived: typically a pooled keep-alive connection the server closed
    /// as the request went down it.
    Closed,
    /// The connection was reset or broken before a response arrived.
    Reset,
    /// The connection was dropped before the request was dispatched on it.
    Canceled,
    /// The attempt ran out of time. Its budget is spent, so it is never sent again.
    Timeout,
    /// Anything else, including errors that are not reqwest's own. Never sent again.
    Other,
}

impl TransportFailure {
    fn of(error: &(dyn std::error::Error + 'static)) -> Self {
        use std::io::ErrorKind;
        let mut found = None;
        let mut link = Some(error);
        while let Some(cause) = link {
            if cause.downcast_ref::<reqwest::Error>().is_some_and(reqwest::Error::is_timeout) {
                return Self::Timeout;
            }
            if let Some(hyper) = cause.downcast_ref::<hyper::Error>() {
                if hyper.is_timeout() {
                    return Self::Timeout;
                }
                if hyper.is_incomplete_message() {
                    found = found.or(Some(Self::Closed));
                } else if hyper.is_canceled() {
                    found = found.or(Some(Self::Canceled));
                }
            }
            if let Some(io) = cause.downcast_ref::<std::io::Error>() {
                match io.kind() {
                    ErrorKind::TimedOut => return Self::Timeout,
                    ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::BrokenPipe
                    | ErrorKind::UnexpectedEof => found = found.or(Some(Self::Reset)),
                    ErrorKind::ConnectionRefused => found = found.or(Some(Self::Connect)),
                    _ => {}
                }
            }
            link = cause.source();
        }
        found
            .or_else(|| {
                error.downcast_ref::<reqwest::Error>().filter(|e| e.is_connect()).map(|_| Self::Connect)
            })
            .unwrap_or(Self::Other)
    }

    fn word(self) -> &'static str {
        match self {
            Self::Connect => "connect",
            Self::Closed => "closed",
            Self::Reset => "reset",
            Self::Canceled => "canceled",
            Self::Timeout => "timeout",
            Self::Other => "other",
        }
    }

    /// The connection failed and no HTTP response was received, so the attempt can be made again on a new one.
    fn is_connection_level(self) -> bool {
        matches!(self, Self::Connect | Self::Closed | Self::Reset | Self::Canceled)
    }
}

/// One request's outcome after `send_with_one_connection_retry`.
struct Sent<T, E> {
    result: Result<T, E>,
    /// The first attempt's error when it was sent again.
    first_failure: Option<E>,
}

impl<T, E> Sent<T, E> {
    fn attempts(&self) -> u8 {
        if self.first_failure.is_some() {
            2
        } else {
            1
        }
    }
}

/// Sends a request, and once more when the first attempt failed at the connection with no HTTP response
/// (`TransportFailure::is_connection_level`). For idempotent GET/HEAD requests only. An HTTP status is an answer and
/// is never retried, nor is a timeout, which has already spent the attempt's time. Whatever outer deadline the caller
/// holds still bounds both attempts.
async fn send_with_one_connection_retry<T, E, Attempt, Attempting>(
    mut send: Attempt,
    failure: impl Fn(&E) -> TransportFailure,
) -> Sent<T, E>
where
    Attempt: FnMut() -> Attempting,
    Attempting: Future<Output = Result<T, E>>,
{
    match send().await {
        Err(first) if failure(&first).is_connection_level() => {
            Sent { result: send().await, first_failure: Some(first) }
        }
        result => Sent { result, first_failure: None },
    }
}

/// A transport failure for a log line: its kind, the host asked, how many attempts were made, and the error's chain
/// with any URL cut out and `token` replaced. The host is the only part of the address kept: TorBox's API takes the
/// account key and its CDN takes a signed query, and neither may reach a log.
fn transport_detail(
    error: &(dyn std::error::Error + 'static),
    host: &str,
    token: &str,
    attempts: u8,
) -> String {
    let mut chain = Vec::new();
    let mut link = Some(error);
    while let Some(cause) = link {
        chain.push(without_url(&cause.to_string()));
        link = cause.source();
    }
    let chain = redact_token(&chain.join(": "), token).replace('"', "'");
    format!(
        "error_kind={} host={host} attempts={attempts} error=\"{chain}\"",
        TransportFailure::of(error).word()
    )
}

fn report_resolution_failure(reason: &'static str, error: ManagedHlsError) -> ManagedHlsError {
    log_limited(
        &format!("{}-{reason}", error.code()),
        &format!("managed HLS: TorBox item preparation failed: cause={} store={reason}", error.code()),
    );
    error
}

/// A fixed word for which store answer ended item preparation, since `ManagedHlsError::Unavailable` alone cannot
/// tell a pending add from a backoff or a failed add. Never carries the store's own text, which can name a hash.
fn store_reason(error: &StoreError) -> &'static str {
    use crate::stores::torbox::support::no_file_list;
    match error {
        StoreError::AddInFlight => "add_in_flight",
        StoreError::AddQueued => "add_queued",
        StoreError::TorrentGone => "torrent_gone",
        StoreError::Cancelled => "cancelled",
        StoreError::ScoutSide(_) | StoreError::PlayReserve(_) => "budget",
        StoreError::Unavailable(unavailable) if unavailable.reason.ends_with("(backing off)") => {
            "backing_off"
        }
        StoreError::Unavailable(unavailable) if unavailable.status == 401 || unavailable.status == 403 => {
            "account"
        }
        StoreError::Unavailable(unavailable) if unavailable.status == 429 => "rate_limited",
        StoreError::Unavailable(_) if *error == no_file_list() => "mylist_unusable",
        StoreError::Unavailable(_) | StoreError::DeadLink(_) => "add_failed",
        StoreError::Other(_) => "other",
    }
}

#[async_trait]
impl ManagedHlsResolver for TorBoxManagedHls {
    async fn resolve(
        &self,
        config: &Config,
        target: &ResolveTarget,
        subtitle: Option<i64>,
    ) -> Result<ManagedHlsPrepared, ManagedHlsError> {
        self.resolve_target(config, target, subtitle).await
    }
}

fn classify_store_error(error: crate::stores::StoreError) -> ManagedHlsError {
    if is_torrent_gone(&error) {
        ManagedHlsError::NotFound
    } else if matches!(
        &error,
        StoreError::Unavailable(unavailable) | StoreError::ScoutSide(unavailable)
            if unavailable.status == 429
    ) {
        ManagedHlsError::RateLimited { retry_after: None }
    } else if refusal_is_about_the_account(&error) {
        ManagedHlsError::Authentication
    } else if matches!(error, StoreError::Cancelled) {
        ManagedHlsError::Transport
    } else {
        ManagedHlsError::Unavailable
    }
}

fn create_request(
    token: &str,
    torrent_id: i64,
    file_id: Option<i64>,
    subtitle: Option<i64>,
    audio_track: i64,
) -> Result<reqwest::Request, ManagedHlsError> {
    let mut url = reqwest::Url::parse(CREATE_STREAM_URL).map_err(|_| ManagedHlsError::Unavailable)?;
    {
        let mut query = url.query_pairs_mut();
        query.append_pair("id", &torrent_id.to_string());
        if let Some(file_id) = file_id {
            query.append_pair("file_id", &file_id.to_string());
        }
        query.append_pair("type", "torrent");
        if let Some(subtitle) = subtitle {
            query.append_pair("chosen_subtitle_index", &subtitle.to_string());
        }
        // Scout's ordered probe metadata lets managed playback honour the same language choice as Remux. With no
        // reliable mapping (an untagged track shifts the indices), retain TorBox's index-zero default.
        query.append_pair("chosen_audio_index", &audio_track.max(0).to_string());
        query.append_pair("scrobbling_enabled", "false");
    }
    let bearer = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| ManagedHlsError::Refused)?;
    let mut request = reqwest::Request::new(reqwest::Method::GET, url);
    request.headers_mut().insert(AUTHORIZATION, bearer);
    request.headers_mut().insert(ACCEPT, HeaderValue::from_static("application/json"));
    Ok(request)
}

#[derive(Deserialize)]
struct CreateEnvelope {
    success: bool,
    error: Option<String>,
    data: Option<CreateData>,
}

#[derive(Deserialize)]
struct CreateData {
    audio_index: i64,
    subtitle_index: serde_json::Value,
    scrobbling_enabled: bool,
    hls_url: String,
    metadata: CreateMetadata,
}

#[derive(Deserialize)]
struct CreateMetadata {
    #[serde(default)]
    subtitles: Vec<CreateSubtitle>,
}

#[derive(Deserialize)]
struct CreateSubtitle {
    #[serde(rename = "index")]
    _stream_index: i64,
    language: Option<String>,
    language_full: Option<String>,
    title: Option<String>,
    codec: Option<String>,
}

fn parse_success(
    body: &[u8],
    requested_subtitle: Option<i64>,
    requested_audio: i64,
) -> Result<ManagedHlsPrepared, ManagedHlsError> {
    // from_slice consumes exactly one complete JSON document. Unknown response fields remain additive, but
    // every field this adapter relies on must be present with the observed type and value.
    let answer: CreateEnvelope =
        serde_json::from_slice(body).map_err(|_| ManagedHlsError::MalformedResponse)?;
    if !answer.success {
        return Err(match answer.error.as_deref() {
            Some("ITEM_NOT_FOUND") => ManagedHlsError::NotFound,
            _ => ManagedHlsError::Unavailable,
        });
    }
    let data = answer
        .data
        .filter(|_| answer.success && answer.error.is_none())
        .ok_or(ManagedHlsError::MalformedResponse)?;
    let selected_subtitle = match &data.subtitle_index {
        serde_json::Value::Null => None,
        serde_json::Value::String(value) if value == "null" => None,
        serde_json::Value::String(value) => value.parse().ok(),
        serde_json::Value::Number(value) => value.as_i64(),
        _ => return Err(ManagedHlsError::MalformedResponse),
    };
    if data.audio_index != requested_audio
        || selected_subtitle != requested_subtitle
        || data.scrobbling_enabled
    {
        return Err(ManagedHlsError::MalformedResponse);
    }
    let url = ManagedHlsUrl(validate_hls_url(&data.hls_url)?);
    let subtitles = data
        .metadata
        .subtitles
        .into_iter()
        // TorBox's own player sends the array position to `chosen_subtitle_index`. `track.index` is the
        // underlying media stream index and can include video/audio streams, so sending it selects another
        // subtitle (or no useful one) in multi-track files.
        .enumerate()
        .map(|(selection_index, track)| ManagedHlsSubtitle {
            index: selection_index as i64,
            language: track.language,
            name: track.title.or(track.language_full),
            codec: track.codec,
            sidecar: None,
        })
        .collect();
    Ok(ManagedHlsPrepared { url, subtitles, selected_subtitle })
}

fn validate_hls_url(raw: &str) -> Result<reqwest::Url, ManagedHlsError> {
    let url = reqwest::Url::parse(raw).map_err(|_| unsafe_hls_url("not_a_url", None))?;
    let host = url.host_str().ok_or_else(|| unsafe_hls_url("no_host", Some(&url)))?;
    let torbox_cdn = MANAGED_HLS_CDN_SUFFIXES
        .iter()
        .any(|suffix| host.strip_suffix(suffix).is_some_and(|label| !label.is_empty()));
    // The signed path and query are opaque TorBox output. Privacy is enforced by the false request parameter
    // and the false response field checked above; interpreting a duplicate provider query here made harmless
    // signing changes break playback. Keep this boundary about URL transport and ownership instead.
    let reason = if url.scheme() != "https" {
        Some("not_https")
    } else if !url.username().is_empty() || url.password().is_some() {
        Some("credentials")
    } else if url.fragment().is_some() {
        Some("fragment")
    } else if url.port().is_some_and(|port| port != 443) {
        Some("nonstandard_port")
    } else if !torbox_cdn {
        Some("unrecognized_cdn")
    } else {
        None
    };
    match reason {
        Some(reason) => Err(unsafe_hls_url(reason, Some(&url))),
        None => Ok(url),
    }
}

/// Record enough of a refused URL to diagnose a TorBox CDN contract change without ever recording its signed
/// path or query. The suffix is deliberately restricted to a short DNS-shaped `tb-cdn.*` value; an arbitrary
/// upstream hostname is reported only as `other`.
fn unsafe_hls_url(reason: &'static str, url: Option<&reqwest::Url>) -> ManagedHlsError {
    let scheme = match url.map(reqwest::Url::scheme) {
        Some("https") => "https",
        Some(_) => "other",
        None => "unknown",
    };
    let port = match url.and_then(reqwest::Url::port) {
        Some(443) => "443".to_owned(),
        Some(port) => port.to_string(),
        None => "default".to_owned(),
    };
    let cdn_suffix = url
        .and_then(reqwest::Url::host_str)
        .and_then(|host| host.find("tb-cdn.").map(|at| &host[at..]))
        .filter(|suffix| {
            suffix.strip_prefix("tb-cdn.").is_some_and(|tld| {
                (2..=10).contains(&tld.len()) && tld.bytes().all(|byte| byte.is_ascii_lowercase())
            })
        })
        .unwrap_or("other");
    log_limited(
        "torbox_unsafe_stream_url_detail",
        &format!(
            "event=managed_hls_url_validation outcome=refused reason={reason} scheme={scheme} \
             cdn_suffix={cdn_suffix} port={port}"
        ),
    );
    ManagedHlsError::UnsafeResponse
}

fn classify_failure(body: &[u8]) -> ManagedHlsError {
    #[derive(Deserialize)]
    struct Failure {
        success: bool,
        error: String,
    }

    match serde_json::from_slice::<Failure>(body) {
        Ok(failure) if !failure.success && failure.error == "ITEM_NOT_FOUND" => ManagedHlsError::NotFound,
        _ => ManagedHlsError::Unavailable,
    }
}

/// Reads the signed playlist once to prove it is ready, and logs its own failure (one line). A GET of a read-only CDN
/// object, so an attempt that got no response is sent once more; both attempts share the five-second deadline.
async fn probe_playlist(client: &reqwest::Client, url: &reqwest::Url) -> Result<(), ManagedHlsError> {
    let host = url.host_str().unwrap_or("unknown");
    let probed = tokio::time::timeout(PLAYLIST_PROBE_TIMEOUT, async {
        let sent = send_with_one_connection_retry(
            || {
                client
                    .get(url.clone())
                    .header(ACCEPT, "application/vnd.apple.mpegurl, application/x-mpegURL")
                    .send()
            },
            |error: &reqwest::Error| TransportFailure::of(error),
        )
        .await;
        let attempts = sent.attempts();
        let Sent { result, first_failure } = sent;
        if let (Ok(_), Some(first)) = (&result, first_failure) {
            report_connection_retry("playlist", &transport_detail(&first.without_url(), host, "", 1));
        }
        let mut response =
            result.map_err(|error| Some(transport_detail(&error.without_url(), host, "", attempts)))?;
        // Redirects are deliberately not followed. Only a complete, successful playlist counts as ready.
        if response.status() != reqwest::StatusCode::OK {
            return Err(None);
        }
        let body = read_capped(&mut response, PLAYLIST_BODY_LIMIT).await.map_err(|_| None)?;
        let text = std::str::from_utf8(&body).map_err(|_| None)?;
        let first = text.lines().next().map(str::trim_end);
        if first != Some("#EXTM3U") {
            return Err(None);
        }
        Ok(())
    })
    .await
    .unwrap_or_else(|_| Err(Some(format!("error_kind=timeout host={host}"))));
    probed.map_err(|detail| report_probe_failure(detail.as_deref()))
}

async fn read_capped(response: &mut reqwest::Response, limit: usize) -> Result<Vec<u8>, ManagedHlsError> {
    // Refuse an already-known oversize answer before reading it, and reserve only within our hard ceiling. This
    // keeps the small create response to one allocation while an upstream cannot make us reserve arbitrary
    // memory with a hostile Content-Length. A decoded/chunked answer still meets the streaming check below.
    let declared = response.content_length().and_then(|length| usize::try_from(length).ok());
    if declared.is_some_and(|length| length > limit) {
        return Err(ManagedHlsError::Unavailable);
    }
    let mut body = Vec::with_capacity(declared.unwrap_or(0));
    while let Some(chunk) = response.chunk().await.map_err(|_| ManagedHlsError::Unavailable)? {
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(ManagedHlsError::Unavailable);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::MemoryCache;
    use crate::config::DebridAccount;

    struct MockDoer<F>(F)
    where
        F: Fn(reqwest::Request) -> Result<reqwest::Response, crate::scrape::DoError> + Send + Sync;

    #[async_trait]
    impl<F> Doer for MockDoer<F>
    where
        F: Fn(reqwest::Request) -> Result<reqwest::Response, crate::scrape::DoError> + Send + Sync,
    {
        async fn do_request(
            &self,
            request: reqwest::Request,
        ) -> Result<reqwest::Response, crate::scrape::DoError> {
            (self.0)(request)
        }
    }

    fn response(status: u16, body: &str) -> reqwest::Response {
        reqwest::Response::from(http::Response::builder().status(status).body(body.to_owned()).unwrap())
    }

    fn response_with_headers(status: u16, headers: &[(&str, &str)], body: &str) -> reqwest::Response {
        let mut answer = http::Response::builder().status(status);
        for (name, value) in headers {
            answer = answer.header(*name, *value);
        }
        reqwest::Response::from(answer.body(body.to_owned()).unwrap())
    }

    fn adapter(
        answer: impl Fn() -> Result<reqwest::Response, crate::scrape::DoError> + Send + Sync + 'static,
    ) -> TorBoxManagedHls {
        let doer = Arc::new(MockDoer(move |_| answer()));
        TorBoxManagedHls::new(doer, Arc::new(MemoryCache::new(1 << 20))).unwrap()
    }

    const SUCCESS: &[u8] = include_bytes!("../testdata/torbox-stream/create-success.json");
    const NOT_FOUND: &[u8] = include_bytes!("../testdata/torbox-stream/create-item-not-found.json");
    const PLAYLIST: &[u8] = include_bytes!("../testdata/torbox-stream/media-playlist.m3u8");

    /// A createstream answer that takes `secs` of TorBox's time, for the track asked for, with a second subtitle.
    async fn created_after(secs: u64, selected: Option<i64>) -> Result<ManagedHlsPrepared, ManagedHlsError> {
        tokio::time::sleep(Duration::from_secs(secs)).await;
        let track = |index| ManagedHlsSubtitle {
            index,
            language: Some("eng".to_owned()),
            name: None,
            codec: Some("subrip".to_owned()),
            sidecar: None,
        };
        Ok(ManagedHlsPrepared {
            url: ManagedHlsUrl::fixture("https://flux-002.wnam.tb-cdn.io/opaque/index.m3u8?token=secret"),
            subtitles: vec![track(0), track(1)],
            selected_subtitle: selected,
        })
    }

    // Production, 2026-11-09: a switch to a built-in subtitle on a TorBox stream waited 61.8 s for its answer while
    // the extraction made 762 range reads against a TorBox CDN node that timed out, and the viewer gave up first.
    #[tokio::test(start_paused = true)]
    async fn a_subtitle_switch_is_answered_without_waiting_for_its_extraction() {
        let asked = std::sync::Mutex::new(Vec::new());
        let extracted = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done = extracted.clone();
        let extraction = async move {
            tokio::time::sleep(Duration::from_secs(60)).await;
            done.store(true, std::sync::atomic::Ordering::SeqCst);
            Vec::new()
        };
        let started = tokio::time::Instant::now();
        let prepared = with_selected_subtitle(Some(1), None, Some(extraction), |selected| {
            asked.lock().unwrap().push(selected);
            created_after(2, selected)
        })
        .await
        .expect("TorBox's stream with the subtitle");

        assert!(started.elapsed() < Duration::from_secs(5), "answered after {:?}", started.elapsed());
        assert_eq!(prepared.selected_subtitle, Some(1), "TorBox burns the chosen track in");
        assert_eq!(*asked.lock().unwrap(), vec![Some(1)], "one createstream, for the chosen track");
        // The extraction carries on, so the next choice of this track finds its sidecar cached.
        assert!(!extracted.load(std::sync::atomic::Ordering::SeqCst));
        tokio::time::sleep(Duration::from_secs(61)).await;
        assert!(extracted.load(std::sync::atomic::Ordering::SeqCst), "the extraction ran to its end");
    }

    #[tokio::test(start_paused = true)]
    async fn a_cached_sidecar_plays_beside_the_subtitle_free_stream() {
        let asked = std::sync::Mutex::new(Vec::new());
        let cached = Sidecar { ordinal: 1, vtt: "WEBVTT\n\n00:01.000 --> 00:02.000\nHi\n".to_owned() };
        let prepared = with_selected_subtitle(
            Some(1),
            Some(cached),
            None::<std::future::Ready<Vec<Sidecar>>>,
            |selected| {
                asked.lock().unwrap().push(selected);
                created_after(2, selected)
            },
        )
        .await
        .expect("TorBox's subtitle-free stream");

        assert_eq!(*asked.lock().unwrap(), vec![None]);
        assert_eq!(prepared.selected_subtitle, None);
        assert!(prepared.subtitles[1].sidecar.as_deref().is_some_and(|vtt| vtt.contains("Hi")));
        assert!(prepared.subtitles[0].sidecar.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn no_subtitle_asks_for_the_subtitle_free_stream_alone() {
        let asked = std::sync::Mutex::new(Vec::new());
        let prepared =
            with_selected_subtitle(None, None, None::<std::future::Ready<Vec<Sidecar>>>, |selected| {
                asked.lock().unwrap().push(selected);
                created_after(2, selected)
            })
            .await
            .expect("TorBox's stream");

        assert_eq!(*asked.lock().unwrap(), vec![None]);
        assert!(prepared.subtitles.iter().all(|track| track.sidecar.is_none()));
    }

    #[test]
    fn skipped_sidecar_log_names_the_reason_without_provider_details() {
        let captured = crate::loglimit::capture(|| {
            report_sidecar_skipped("direct_file_unavailable", Some(2));
        });
        assert!(captured.contains("outcome=skipped reason=direct_file_unavailable selected=2"), "{captured}");
    }

    #[test]
    fn item_preparation_log_names_which_store_answer_ended_it_and_nothing_else() {
        use crate::stores::{dead_link, unavailable};
        let backoff =
            unavailable(DebridService::TorBox, "createtorrent http 400 secret-detail (backing off)", 0);
        let cases = [
            (StoreError::AddInFlight, "add_in_flight"),
            (StoreError::AddQueued, "add_queued"),
            (backoff, "backing_off"),
            (dead_link("torbox createtorrent http 400 secret-detail"), "add_failed"),
            (unavailable(DebridService::TorBox, "mylist gave no usable answer", 0), "mylist_unusable"),
            (
                StoreError::ScoutSide(crate::stores::StoreUnavailableError {
                    service: DebridService::TorBox,
                    reason: "secret-detail".to_owned(),
                    status: 0,
                }),
                "budget",
            ),
        ];
        for (error, word) in cases {
            let captured = crate::loglimit::capture(|| {
                let reason = store_reason(&error);
                report_resolution_failure(reason, classify_store_error(error.clone()));
            });
            assert!(
                captured.contains(&format!("cause=torbox_unavailable store={word}")),
                "{word}: {captured}"
            );
            assert!(!captured.contains("secret-detail"), "{captured}");
        }
    }

    #[test]
    fn successful_fixture_is_strict_and_url_is_redacted() {
        let prepared = parse_success(SUCCESS, None, 0).expect("observed create response");
        assert_eq!(prepared.url.0.host_str(), Some("flux-002.wnam.tb-cdn.io"));
        assert_eq!(format!("{:?}", prepared.url), "ManagedHlsUrl([redacted])");
        assert_eq!(prepared.subtitles.len(), 1);
        assert_eq!(prepared.subtitles[0].language.as_deref(), Some("eng"));

        let mut changed: serde_json::Value = serde_json::from_slice(SUCCESS).unwrap();
        changed["data"]["hls_url"] =
            serde_json::json!("https://flux-002.wnam.tb-cdn.io/opaque/index.m3u8?token=secret");
        assert!(parse_success(&serde_json::to_vec(&changed).unwrap(), None, 0).is_ok());

        changed["data"]["scrobbling_enabled"] = serde_json::Value::Bool(true);
        assert_eq!(
            parse_success(&serde_json::to_vec(&changed).unwrap(), None, 0),
            Err(ManagedHlsError::MalformedResponse)
        );
        changed["data"]["scrobbling_enabled"] = serde_json::Value::Bool(false);
        changed["data"]["subtitle_index"] = serde_json::json!(0);
        assert_eq!(
            parse_success(&serde_json::to_vec(&changed).unwrap(), Some(0), 0)
                .map(|prepared| prepared.selected_subtitle),
            Ok(Some(0))
        );

        changed["data"]["audio_index"] = serde_json::json!(2);
        assert!(parse_success(&serde_json::to_vec(&changed).unwrap(), Some(0), 2).is_ok());
        assert_eq!(
            parse_success(&serde_json::to_vec(&changed).unwrap(), Some(0), 0),
            Err(ManagedHlsError::MalformedResponse)
        );
    }

    #[test]
    fn subtitle_choices_are_metadata_positions_not_media_stream_indexes() {
        let mut changed: serde_json::Value = serde_json::from_slice(SUCCESS).unwrap();
        changed["data"]["metadata"]["subtitles"] = serde_json::json!([
            {
                "codec": "subrip",
                "codec_type": "subtitle",
                "default": false,
                "index": 7,
                "language": "ara",
                "language_full": "Arabic",
                "title": "Arabic"
            },
            {
                "codec": "subrip",
                "codec_type": "subtitle",
                "default": false,
                "index": 11,
                "language": "eng",
                "language_full": "English",
                "title": "English"
            }
        ]);

        let prepared = parse_success(&serde_json::to_vec(&changed).unwrap(), None, 0).unwrap();
        assert_eq!(prepared.subtitles[0].index, 0);
        assert_eq!(prepared.subtitles[1].index, 1);
        assert_eq!(prepared.subtitles[1].language.as_deref(), Some("eng"));
    }

    #[test]
    fn every_published_torbox_managed_stream_domain_is_accepted() {
        for suffix in MANAGED_HLS_CDN_SUFFIXES {
            let raw = format!("https://flux-002.wnam{suffix}/playlist.m3u8?token=secret");
            let url = validate_hls_url(&raw).unwrap_or_else(|error| panic!("{suffix}: {error:?}"));
            assert_eq!(url.host_str(), Some(format!("flux-002.wnam{suffix}").as_str()));
        }
    }

    #[test]
    fn torbox_cdn_allow_list_does_not_accept_lookalikes_or_base_domains() {
        for host in [
            "tb-cdn.io",
            "tb-cdn.earth",
            "flux.tb-cdn.invalid",
            "flux.tb-cdn.io.example.com",
            "flux.tb-cdn.earth.example.com",
            "flux.not-tb-cdn.io",
        ] {
            let raw = format!("https://{host}/playlist.m3u8?scrobbling_enabled=false");
            assert_eq!(validate_hls_url(&raw), Err(ManagedHlsError::UnsafeResponse), "{host}");
        }
    }

    #[test]
    fn unsafe_url_log_names_the_stage_without_leaking_the_signed_url() {
        let captured = crate::loglimit::capture(|| {
            assert_eq!(
                validate_hls_url(
                    "https://flux.tb-cdn.future/secret/movie/path.m3u8?token=never-log-me&scrobbling_enabled=false"
                ),
                Err(ManagedHlsError::UnsafeResponse)
            );
        });
        assert!(captured.contains("event=managed_hls_url_validation outcome=refused"), "{captured}");
        assert!(captured.contains("reason=unrecognized_cdn"), "{captured}");
        assert!(captured.contains("scheme=https cdn_suffix=tb-cdn.future port=default"), "{captured}");
        for secret in ["never-log-me", "secret", "movie", "path.m3u8", "flux"] {
            assert!(!captured.contains(secret), "log leaked {secret:?}: {captured}");
        }
    }

    #[test]
    fn item_not_found_is_the_only_provider_error_that_escapes() {
        assert_eq!(classify_failure(NOT_FOUND), ManagedHlsError::NotFound);
        assert_eq!(
            classify_failure(br#"{"success":false,"error":"ACTIVE_LIMIT","detail":"private"}"#),
            ManagedHlsError::Unavailable
        );
        assert_eq!(classify_failure(b"not json"), ManagedHlsError::Unavailable);
    }

    #[test]
    fn create_request_has_only_the_safe_v1_choices() {
        let request = create_request("secret-token", 42, Some(7), Some(3), 2).expect("request");
        assert_eq!(request.method(), reqwest::Method::GET);
        assert_eq!(request.url().path(), "/v1/api/stream/createstream");
        let pairs: std::collections::HashMap<_, _> = request.url().query_pairs().into_owned().collect();
        assert_eq!(pairs.get("id").map(String::as_str), Some("42"));
        assert_eq!(pairs.get("file_id").map(String::as_str), Some("7"));
        assert_eq!(pairs.get("type").map(String::as_str), Some("torrent"));
        assert_eq!(pairs.get("chosen_audio_index").map(String::as_str), Some("2"));
        assert_eq!(pairs.get("scrobbling_enabled").map(String::as_str), Some("false"));
        assert_eq!(pairs.get("chosen_subtitle_index").map(String::as_str), Some("3"));
        assert!(!request.url().as_str().contains("secret-token"));
        assert_eq!(request.headers()[AUTHORIZATION], "Bearer secret-token");
    }

    #[tokio::test]
    async fn create_respects_rate_limits_without_retrying_and_preserves_safe_detail() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = calls.clone();
        let managed = adapter(move || {
            seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(response_with_headers(429, &[("retry-after", "37")], "private provider detail"))
        });
        let captured = crate::loglimit::Capture::start();
        assert_eq!(
            managed.create("never-log-this-key", 123456, Some(789), None, None).await,
            Err(ManagedHlsError::RateLimited { retry_after: Some(Duration::from_secs(37)) })
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1, "a throttle must not be retried");
        let log = captured.text();
        assert!(log.contains("cause=torbox_rate_limited http_status=429 retry_after_seconds=37"), "{log}");
        for secret in ["never-log-this-key", "123456", "789", "private provider detail"] {
            assert!(!log.contains(secret), "log leaked {secret:?}: {log}");
        }
    }

    #[tokio::test]
    async fn create_accepts_retry_after_http_date_and_caps_the_wait() {
        let managed = adapter(|| {
            Ok(response_with_headers(503, &[("retry-after", "Sat, 06 Nov 2094 08:49:37 GMT")], "ignored"))
        });
        assert_eq!(
            managed.create("key", 1, None, None, None).await,
            Err(ManagedHlsError::RateLimited { retry_after: Some(den_upstream::MAX_RETRY_AFTER) })
        );
    }

    #[tokio::test]
    async fn create_distinguishes_account_item_transport_and_shape_failures() {
        let cases = [
            (401, "{}", ManagedHlsError::Authentication),
            (403, "{}", ManagedHlsError::Refused),
            (402, "{}", ManagedHlsError::Entitlement),
            (500, std::str::from_utf8(NOT_FOUND).unwrap(), ManagedHlsError::NotFound),
            (200, "not json", ManagedHlsError::MalformedResponse),
            (
                200,
                r#"{"success":false,"error":"ACTIVE_LIMIT","detail":"private"}"#,
                ManagedHlsError::Unavailable,
            ),
        ];
        for (status, body, expected) in cases {
            let body = body.to_owned();
            let managed = adapter(move || Ok(response(status, &body)));
            assert_eq!(managed.create("key", 1, None, None, None).await, Err(expected), "http {status}");
        }

        let managed = adapter(|| Err(Box::new(std::io::Error::other("connection refused"))));
        assert_eq!(managed.create("key", 1, None, None, None).await, Err(ManagedHlsError::Transport));
    }

    #[tokio::test]
    async fn target_resolution_keeps_torbox_ids_inside_the_adapter() {
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = calls.clone();
        let doer = Arc::new(MockDoer(move |request| {
            let url = request.url().clone();
            seen.lock().unwrap().push(url.clone());
            if url.path().ends_with("/stream/createstream") {
                return Ok(response(500, std::str::from_utf8(NOT_FOUND).unwrap()));
            }
            if url.path().ends_with("/torrents/createtorrent") {
                return Ok(response(200, r#"{"success":true,"data":{"torrent_id":42}}"#));
            }
            if url.path().ends_with("/torrents/requestdl") {
                return Ok(response(200, r#"{"success":true,"data":"https://download.example/file.mkv"}"#));
            }
            let by_id = url.query_pairs().any(|(name, _)| name == "id");
            if by_id {
                return Ok(response(
                    200,
                    r#"{"success":true,"data":{"id":42,"files":[{"id":6,"name":"Show.S01E01.mkv","size":10},{"id":7,"name":"Show.S01E02.mkv","size":20}]}}"#,
                ));
            }
            Ok(response(
                200,
                r#"{"success":true,"data":[{"id":42,"hash":"0123456789abcdef0123456789abcdef01234567"}]}"#,
            ))
        }));
        let cache: Arc<dyn Cache> = Arc::new(MemoryCache::new(1 << 20));
        let adapter = TorBoxManagedHls::new(doer, cache).unwrap();
        let config = Config {
            debrid: vec![DebridAccount {
                service: DebridService::TorBox,
                token: "managed-target-test".to_owned(),
            }],
            ..Default::default()
        };
        let target = ResolveTarget {
            info_hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            season: Some(1),
            episode: Some(2),
            ..Default::default()
        };
        assert_eq!(adapter.resolve_target(&config, &target, None).await, Err(ManagedHlsError::NotFound));
        let calls = calls.lock().unwrap();
        let create = calls.iter().find(|url| url.path().ends_with("/stream/createstream")).unwrap();
        let query: std::collections::HashMap<_, _> = create.query_pairs().into_owned().collect();
        assert_eq!(query.get("id").map(String::as_str), Some("42"));
        assert_eq!(query.get("file_id").map(String::as_str), Some("7"));
    }

    const SETTLE_HASH: &str = "89abcdef0123456789abcdef0123456789abcdef";
    const SETTLE_TOKEN: &str = "settle-wait-test";

    /// A managed adapter over a stubbed TorBox that holds the torrent once an add settles. `createtorrent`
    /// answers `add_status`; the managed stream itself answers ITEM_NOT_FOUND, which is enough to show a request got
    /// past item preparation without a real CDN.
    struct Settling {
        adapter: TorBoxManagedHls,
        cache: Arc<dyn Cache>,
        adds: Arc<std::sync::atomic::AtomicUsize>,
        config: Config,
        target: ResolveTarget,
    }

    fn settling(add_status: u16) -> Settling {
        let adds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = adds.clone();
        let doer = Arc::new(MockDoer(move |request| {
            let path = request.url().path().to_owned();
            if path.ends_with("/stream/createstream") {
                return Ok(response(500, std::str::from_utf8(NOT_FOUND).unwrap()));
            }
            if path.ends_with("/torrents/createtorrent") {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                return Ok(response(add_status, "{}"));
            }
            if path.ends_with("/torrents/requestdl") {
                return Ok(response(200, r#"{"success":true,"data":"https://download.example/file.mkv"}"#));
            }
            Ok(response(200, r#"{"success":true,"data":[]}"#))
        }));
        let cache: Arc<dyn Cache> = Arc::new(MemoryCache::new(1 << 20));
        Settling {
            adapter: TorBoxManagedHls::new(doer, cache.clone()).unwrap(),
            cache,
            adds,
            config: Config {
                debrid: vec![DebridAccount {
                    service: DebridService::TorBox,
                    token: SETTLE_TOKEN.to_owned(),
                }],
                ..Default::default()
            },
            target: ResolveTarget { info_hash: SETTLE_HASH.to_owned(), ..Default::default() },
        }
    }

    fn identity() -> String {
        crate::stores::refusal::torbox_account_identity(TORBOX_API, SETTLE_TOKEN)
    }

    // Production, 2026-11: a guest who had just added their own TorBox was refused `torbox_unavailable` on three
    // presses over a minute, each in under a second, and played on the fourth. An add of theirs was out and
    // unanswered; the request now waits for it to settle instead of refusing at the first not-ready answer.
    #[tokio::test(start_paused = true)]
    async fn an_add_still_settling_is_waited_for_not_refused() {
        let held = settling(200);
        crate::stores::refusal::note_add_attempt(
            held.cache.as_ref(),
            DebridService::TorBox,
            &identity(),
            SETTLE_HASH,
        );
        let cache = held.cache.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(3)).await;
            crate::stores::refusal::settle_add_attempt(
                cache.as_ref(),
                DebridService::TorBox,
                &identity(),
                SETTLE_HASH,
            );
            cache.put(
                &crate::stores::refusal::torrent_id_key(&identity(), SETTLE_HASH),
                "42",
                Duration::from_secs(60),
            );
        });
        let started = tokio::time::Instant::now();
        let answer = held.adapter.resolve_target(&held.config, &held.target, None).await;
        // Past item preparation: the managed stream was asked for, and TorBox said it has no such item.
        assert_eq!(answer, Err(ManagedHlsError::NotFound));
        assert!(started.elapsed() >= Duration::from_secs(3) && started.elapsed() < Duration::from_secs(5));
        assert_eq!(
            held.adds.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the pending add must not be repeated"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_add_that_never_settles_is_refused_after_the_bounded_wait() {
        let held = settling(200);
        crate::stores::refusal::note_add_attempt(
            held.cache.as_ref(),
            DebridService::TorBox,
            &identity(),
            SETTLE_HASH,
        );
        let started = tokio::time::Instant::now();
        let answer = held.adapter.resolve_target(&held.config, &held.target, None).await;
        assert_eq!(answer, Err(ManagedHlsError::Unavailable));
        assert!(
            started.elapsed() >= Duration::from_secs(7) && started.elapsed() <= ITEM_SETTLE_WAIT,
            "waited {:?}",
            started.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_real_refusal_is_not_waited_for() {
        let held = settling(403);
        let started = tokio::time::Instant::now();
        let answer = held.adapter.resolve_target(&held.config, &held.target, None).await;
        assert_eq!(answer, Err(ManagedHlsError::Authentication));
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(held.adds.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn only_https_torbox_cdn_subdomains_are_accepted() {
        for good in [
            "https://a.tb-cdn.io/x.m3u8?token=x&future=value",
            "https://a.tb-cdn.io/x.m3u8?token=x&scrobbling_enabled=false&future=value",
            "https://a.tb-cdn.io/x.m3u8?scrobbling_enabled=false&scrobbling_enabled=false",
            "https://a.tb-cdn.io/x.m3u8?scrobbling_enabled=true",
            "https://a.tb-cdn.io/x.m3u8?scrobbling_enabled=true&scrobbling_enabled=false",
        ] {
            assert!(validate_hls_url(good).is_ok(), "refused {good}");
        }
        for bad in [
            "http://a.tb-cdn.io/x.m3u8?scrobbling_enabled=false",
            "https://tb-cdn.io/x.m3u8?scrobbling_enabled=false",
            "https://eviltb-cdn.io/x.m3u8?scrobbling_enabled=false",
            "https://tb-cdn.io.evil.example/x.m3u8?scrobbling_enabled=false",
            "https://user:pass@a.tb-cdn.io/x.m3u8?scrobbling_enabled=false",
            "https://a.tb-cdn.io:444/x.m3u8?scrobbling_enabled=false",
            "https://a.tb-cdn.io/x.m3u8?scrobbling_enabled=false#fragment",
        ] {
            assert_eq!(validate_hls_url(bad), Err(ManagedHlsError::UnsafeResponse), "accepted {bad}");
        }
    }

    #[tokio::test]
    async fn playlist_probe_accepts_the_fixture_and_refuses_redirects_and_oversize() {
        async fn serve(response: Vec<u8>) -> reqwest::Url {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0u8; 2048];
                let _ = socket.read(&mut request).await;
                socket.write_all(&response).await.unwrap();
            });
            reqwest::Url::parse(&format!("http://{addr}/playlist.m3u8")).unwrap()
        }

        let client = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
        let ok =
            format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", PLAYLIST.len())
                .into_bytes();
        let mut ok = ok;
        ok.extend_from_slice(PLAYLIST);
        assert_eq!(probe_playlist(&client, &serve(ok).await).await, Ok(()));

        let redirect = b"HTTP/1.1 302 Found\r\nLocation: https://evil.example/x.m3u8\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec();
        assert_eq!(
            probe_playlist(&client, &serve(redirect).await).await,
            Err(ManagedHlsError::PlaylistUnavailable)
        );

        let large = vec![b'x'; PLAYLIST_BODY_LIMIT + 1];
        let mut response =
            format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", large.len())
                .into_bytes();
        response.extend_from_slice(&large);
        assert_eq!(
            probe_playlist(&client, &serve(response).await).await,
            Err(ManagedHlsError::PlaylistUnavailable)
        );
    }

    /// What a `loopback` server does with one connection, after reading the request off it.
    enum Conn {
        /// Closes it without a byte of response, as a server closing a keep-alive connection does.
        Close,
        /// Resets it (zero linger) without a response.
        Reset,
        /// Holds it open, answering nothing, for longer than any test waits.
        Hang,
        /// Writes this response.
        Answer(Vec<u8>),
    }

    /// A loopback HTTP server that treats its n-th connection as `plan[n]`, and the number of connections it accepted.
    async fn loopback(plan: Vec<Conn>) -> (std::net::SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = accepted.clone();
        tokio::spawn(async move {
            for conn in plan {
                let Ok((mut socket, _)) = listener.accept().await else { return };
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut request = [0u8; 4096];
                let _ = socket.read(&mut request).await;
                match conn {
                    Conn::Close => drop(socket),
                    Conn::Reset => {
                        socket.set_zero_linger().unwrap();
                        drop(socket);
                    }
                    Conn::Hang => {
                        tokio::time::sleep(Duration::from_secs(30)).await;
                        drop(socket);
                    }
                    Conn::Answer(response) => {
                        let _ = socket.write_all(&response).await;
                    }
                }
            }
        });
        (addr, accepted)
    }

    fn http_answer(status: &str, body: &[u8]) -> Vec<u8> {
        let mut answer =
            format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len())
                .into_bytes();
        answer.extend_from_slice(body);
        answer
    }

    fn playlist_url(addr: std::net::SocketAddr) -> reqwest::Url {
        reqwest::Url::parse(&format!("http://{addr}/opaque/index.m3u8?token=cdn-secret-token")).unwrap()
    }

    /// Starts a capture with this thread's limiter emptied, so a line an earlier case wrote does not hold back the next.
    fn fresh_capture() -> crate::loglimit::Capture {
        crate::loglimit::with_limited_log(|logged| logged.clear());
        crate::loglimit::Capture::start()
    }

    fn probe_client() -> reqwest::Client {
        reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap()
    }

    // den-edge's stack e2e: the playlist probe went down a connection the server was closing, and the play failed
    // `torbox_playlist_unavailable` though the playlist was there to read.
    #[tokio::test]
    async fn playlist_probe_retries_once_when_the_first_connection_closes_without_an_answer() {
        for first in [Conn::Close, Conn::Reset] {
            let (addr, accepted) = loopback(vec![first, Conn::Answer(http_answer("200 OK", PLAYLIST))]).await;
            let captured = fresh_capture();
            assert_eq!(probe_playlist(&probe_client(), &playlist_url(addr)).await, Ok(()));
            assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 2);
            let log = captured.text();
            assert!(log.contains("playlist answered on its second attempt after: error_kind="), "{log}");
            assert!(log.contains("host=127.0.0.1 attempts=1"), "{log}");
            assert!(!log.contains("cdn-secret-token"), "{log}");
        }
    }

    #[tokio::test]
    async fn playlist_probe_never_retries_an_http_status_or_a_timeout() {
        let (addr, accepted) = loopback(vec![
            Conn::Answer(http_answer("503 Service Unavailable", b"")),
            Conn::Answer(http_answer("200 OK", PLAYLIST)),
        ])
        .await;
        assert_eq!(
            probe_playlist(&probe_client(), &playlist_url(addr)).await,
            Err(ManagedHlsError::PlaylistUnavailable)
        );
        assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 1, "a status is an answer");

        let (addr, accepted) =
            loopback(vec![Conn::Hang, Conn::Answer(http_answer("200 OK", PLAYLIST))]).await;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(200))
            .build()
            .unwrap();
        let captured = fresh_capture();
        assert_eq!(
            probe_playlist(&client, &playlist_url(addr)).await,
            Err(ManagedHlsError::PlaylistUnavailable)
        );
        assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 1, "a timeout spent its budget");
        let log = captured.text();
        assert!(log.contains("error_kind=timeout host=127.0.0.1 attempts=1"), "{log}");
    }

    #[tokio::test]
    async fn playlist_probe_failure_log_names_the_kind_and_host_never_the_signed_query() {
        let (addr, _) = loopback(vec![Conn::Close, Conn::Close]).await;
        let captured = fresh_capture();
        assert_eq!(
            probe_playlist(&probe_client(), &playlist_url(addr)).await,
            Err(ManagedHlsError::PlaylistUnavailable)
        );
        let log = captured.text();
        assert!(
            log.contains(
                "cause=torbox_playlist_unavailable error_kind=closed host=127.0.0.1 attempts=2 error=\""
            ),
            "{log}"
        );
        assert!(log.contains("connection closed before message completed"), "{log}");
        for secret in ["cdn-secret-token", "token=", "opaque", "index.m3u8"] {
            assert!(!log.contains(secret), "log leaked {secret:?}: {log}");
        }
    }

    /// TorBox's API, served from a loopback server: the request keeps its path, query and headers, and only its origin
    /// is moved, so the adapter's own URL and host are the ones it reports.
    struct ToLoopback {
        addr: std::net::SocketAddr,
        client: crate::deps::ReqwestDoer,
    }

    #[async_trait]
    impl Doer for ToLoopback {
        async fn do_request(&self, mut request: reqwest::Request) -> Result<reqwest::Response, DoError> {
            let url = request.url_mut();
            url.set_scheme("http").unwrap();
            url.set_host(Some("127.0.0.1")).unwrap();
            url.set_port(Some(self.addr.port())).unwrap();
            self.client.do_request(request).await
        }
    }

    fn loopback_adapter(addr: std::net::SocketAddr) -> TorBoxManagedHls {
        let doer = Arc::new(ToLoopback { addr, client: crate::deps::ReqwestDoer(reqwest::Client::new()) });
        TorBoxManagedHls::new(doer, Arc::new(MemoryCache::new(1 << 20))).unwrap()
    }

    // den-edge's stack e2e: createstream went down a pooled connection the server was closing and failed
    // `torbox_unreachable http_status=none`, with nothing in the log to say why.
    #[tokio::test]
    async fn createstream_is_sent_again_when_the_first_connection_closes_without_an_answer() {
        for first in [Conn::Close, Conn::Reset] {
            let not_found = http_answer("500 Internal Server Error", NOT_FOUND);
            let (addr, accepted) = loopback(vec![first, Conn::Answer(not_found)]).await;
            // TorBox's own answer to the second attempt (no such item) shows the request got through.
            assert_eq!(
                loopback_adapter(addr).create("key", 1, None, None, None).await,
                Err(ManagedHlsError::NotFound)
            );
            assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 2);
        }
    }

    #[tokio::test]
    async fn createstream_is_not_sent_again_after_an_http_status() {
        let (addr, accepted) = loopback(vec![
            Conn::Answer(http_answer("503 Service Unavailable", b"{}")),
            Conn::Answer(http_answer("500 Internal Server Error", NOT_FOUND)),
        ])
        .await;
        assert_eq!(
            loopback_adapter(addr).create("key", 1, None, None, None).await,
            Err(ManagedHlsError::Unavailable)
        );
        assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn createstream_failure_log_names_the_kind_and_host_never_the_key() {
        let (addr, accepted) = loopback(vec![Conn::Close, Conn::Close]).await;
        let captured = fresh_capture();
        assert_eq!(
            loopback_adapter(addr).create("never-log-this-key", 123456, Some(789), None, None).await,
            Err(ManagedHlsError::Transport)
        );
        assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 2);
        let log = captured.text();
        assert!(
            log.contains(
                "cause=torbox_unreachable http_status=none retry_after_seconds=none error_kind=closed \
                 host=api.torbox.app attempts=2 error=\""
            ),
            "{log}"
        );
        assert!(log.contains("connection closed before message completed"), "{log}");
        assert_eq!(log.lines().count(), 1, "one line per failure: {log}");
        for secret in ["never-log-this-key", "123456", "789", "createstream?"] {
            assert!(!log.contains(secret), "log leaked {secret:?}: {log}");
        }
    }

    // An error that is only text (a wrapper that kept a message) is not read as a connection failure, so it is not
    // sent again; its URL and any echo of the key are still cut from the line.
    #[tokio::test]
    async fn an_untyped_transport_error_is_logged_redacted_and_not_retried() {
        const TOKEN: &str = "tb-super-secret-token-do-not-log";
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = calls.clone();
        let managed = adapter(move || {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(format!(
                "error sending request for url (https://api.torbox.app/v1/api/stream/createstream?token={TOKEN}): \
                 proxy echoed Bearer {TOKEN}"
            )
            .into())
        });
        let captured = fresh_capture();
        assert_eq!(managed.create(TOKEN, 1, None, None, None).await, Err(ManagedHlsError::Transport));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let log = captured.text();
        assert!(
            log.contains(
                "error_kind=other host=api.torbox.app attempts=1 error=\"proxy echoed Bearer <token>\""
            ),
            "{log}"
        );
        assert!(!log.contains(TOKEN), "{log}");
    }

    #[test]
    fn a_timeout_is_never_a_connection_failure() {
        let timed_out: DoError = Box::new(std::io::Error::from(std::io::ErrorKind::TimedOut));
        assert_eq!(TransportFailure::of(timed_out.as_ref()), TransportFailure::Timeout);
        assert!(!TransportFailure::Timeout.is_connection_level());
        let reset: DoError = Box::new(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        assert_eq!(TransportFailure::of(reset.as_ref()), TransportFailure::Reset);
    }

    #[tokio::test]
    async fn capped_read_rejects_a_declared_oversize_body_before_buffering() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 2048];
            let _ = socket.read(&mut request).await;
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 17\r\nConnection: close\r\n\r\n0123456789abcdefg",
                )
                .await
                .unwrap();
        });
        let mut response = reqwest::get(format!("http://{addr}/body")).await.unwrap();
        assert_eq!(read_capped(&mut response, 16).await, Err(ManagedHlsError::Unavailable));
    }
}
