//! den-remux — Den's playback for browsers, AirPlay and Cast receivers.
//!
//!   POST /remux/login   {key}               → cookie for what needs this service to vouch
//!   POST /remux/session {imdb, season?, episode?, filename?, scout?, maxBitrate?} → a signed session: /remux/s/<sid>/<sig>/master.m3u8
//!   POST /remux/releases {imdb, season?, episode?, scout?, videoCodecs?, playable?} → what a session could play:
//!                        [{label, filename, size, plays: "yes"|"convert"|"no", why?}], no URLs. `plays` is decided by
//!                        `playable` as a session is (and by what opening a release has shown of it); without either
//!                        every release is "yes". A session's `release.requested {filename, why}` says why the release
//!                        it was asked for was passed over.
//!   GET  /remux/speed?bytes=<n>             → n random bytes (8 MiB at most), for a remote player to time its link
//!   GET  /remux/s/<sid>/<sig>/…             → HLS (fMP4) and a session-bound speed probe
//!   POST /remux/s/<sid>/<sig>/report {code?, message?, stats?} → why the player couldn't play it, and how playing
//!                        went (`report::stats_line`), into the log; a fatal error ends the session at once, freeing
//!                        its slot rather than waiting out its idle timer for a tab that already gave up on it
//!   POST /remux/s/<sid>/<sig>/heartbeat     → a paused viewer's "still here": holds the session's slot a while
//!                        past it, so a closed tab frees it sooner (`UNATTENDED_IDLE`) than a deliberate pause does
//!   DELETE /remux/s/<sid>/<sig>             → end it (410 from then on)
//!   POST /remux/s/<sid>/<sig>/end           → the same, `navigator.sendBeacon`-compatible (beacon is POST-only),
//!                        for den-edge to call as the page goes away
//!   POST /remux/segments/scan {imdb, season, episode} (X-Den-Segments-Key) → queue an intro/credits scan
//!   GET  /remux/segments/<tt>/<season>/<episode> (X-Den-Segments-Read) → what a scan found (`segments`)
//!   GET  /health, /metrics
//!
//! A release comes from den-scout — the full install the request names, which is its own credential; for a
//! logged-in browser also a scope=availability install opened with this service's key, or this service's
//! own install. Its video is copied, its audio re-encoded to AAC — stereo, or 5.1 or 7.1 for a player that plays it — and it
//! is served as a VOD playlist cut on its own keyframes.

mod auth;
mod client;
mod config;
mod httputil;
mod job;
mod lang;
mod playback_request;
mod playlist;
mod probe;
mod redact;
mod report;
mod resume;
mod scout;
mod segments;
mod session;
mod source;
mod state;
mod subs;

#[cfg(feature = "bench")]
pub mod bench_api;

#[cfg(test)]
mod tests;

use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{Method, Request, Response, StatusCode};
use serde::Deserialize;

pub use crate::config::Config;
pub use crate::httputil::Body;
pub use crate::job::kill_live_groups;
pub use crate::playback_request::PlaybackRequest;
use crate::session::SubFile;
use crate::state::unix_now;
pub use crate::state::AppState;
// Hearth's playback facade must apply these same checks before consulting idempotent replay state.
pub use auth::{edge_secret_ok, is_grant_owner};

/// The release the runtime image carries (`DEN_VERSION`, from the repository's `VERSION`). Keeping it out of
/// Cargo.toml means a release does not invalidate the cached dependency and compile layers merely to change its
/// number. Developer builds and tests have no image metadata, so they fall back to the package version.
pub fn release_version() -> &'static str {
    static VERSION: OnceLock<String> = OnceLock::new();
    VERSION.get_or_init(|| {
        std::env::var("DEN_VERSION")
            .ok()
            .filter(|version| !version.is_empty())
            .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned())
    })
}

/// `den-remux/<release>`, the User-Agent of every request this service and its ffmpeg make.
pub fn user_agent() -> &'static str {
    static AGENT: OnceLock<String> = OnceLock::new();
    AGENT.get_or_init(|| format!("den-remux/{}", release_version()))
}

/// Log a failure at most once a minute per `condition`, saying how many were held back — the log is for state
/// changes, and in an outage every request fails the same way (`den_http::log::LimitedLog`).
pub fn log_limited(condition: &str, line: impl FnOnce() -> String) {
    static LIMITED: den_http::log::LimitedLog = den_http::log::LimitedLog::new();
    LIMITED.log(condition, line);
}

/// The /health verdict: `None` when ok, else the first reason sessions cannot work and what to do.
fn health_verdict(state: &AppState) -> Option<(&'static str, &'static str)> {
    if !state.ffmpeg_ok.load(Relaxed) {
        Some((
            "ffmpeg_unavailable",
            "ffmpeg is missing or lacks matroska/mov/hls/aac/https — check FFMPEG_PATH and the image",
        ))
    } else if !state.scratch_ok.load(Relaxed) {
        Some(("scratch_unwritable", "SCRATCH_DIR cannot be written — check the volume and its owner (65532)"))
    } else if state.transcode_broken.load(Relaxed) {
        Some((
            "transcode_unavailable",
            "the GPU is present but a test encode with a session's flags failed (see the startup log) — \
             check the VAAPI driver (Debian's intel-media-va-driver-non-free) and VAAPI_DEVICE",
        ))
    } else if state.cfg.scout_install_url.is_none() && state.cfg.scout_origins.is_empty() {
        Some((
            "scout_unconfigured",
            "set SCOUT_ORIGINS and REMUX_SCOUT_KEY (or a fallback SCOUT_INSTALL_URL)",
        ))
    } else if !state.cfg.scout_origins.is_empty() && state.cfg.scout_key.is_none() {
        Some(("scout_key_missing", "set REMUX_SCOUT_KEY, or a scoped scout config refuses to list or play"))
    } else if state.cfg.url_key_ephemeral {
        Some(("url_key_ephemeral", "set REMUX_URL_KEY, or every restart logs the browsers out"))
    } else {
        None
    }
}

fn health_body(state: &AppState) -> serde_json::Value {
    match health_verdict(state) {
        Some((reason, detail)) => {
            serde_json::json!({"status": "degraded", "reason": reason, "detail": detail})
        }
        None => serde_json::json!({"status": "ok"}),
    }
}

/// Prometheus text, by hand. Every number is an atomic or a map length; nothing walks the disk.
fn metrics_body(state: &AppState) -> String {
    let mut b = String::with_capacity(2048);
    let mut metric = |name: &str, kind: &str, help: &str, labels: &str, v: u64| {
        den_http::prom::series(&mut b, name, kind, help, labels, v)
    };
    metric(
        "remux_build_info",
        "gauge",
        "The running build.",
        &format!("version=\"{}\"", release_version()),
        1,
    );
    let sessions = state.sessions();
    metric("remux_sessions", "gauge", "Sessions playing now.", "", sessions.len() as u64);
    metric(
        "remux_public_sessions",
        "gauge",
        "Sessions created through den-edge's authenticated public origin.",
        "",
        sessions.values().filter(|session| session.public).count() as u64,
    );
    drop(sessions);
    metric("remux_sessions_max", "gauge", "MAX_SESSIONS.", "", state.cfg.max_sessions as u64);
    metric(
        "remux_ffmpeg_running",
        "gauge",
        "ffmpeg processes alive (running or paused).",
        "",
        job::live_groups() as u64,
    );
    metric(
        "remux_producers_active",
        "gauge",
        "FFmpeg producers holding an active-remux slot.",
        "",
        state.active_producers.load(Relaxed) as u64,
    );
    metric(
        "remux_producers_waiting",
        "gauge",
        "Segment requests queued fairly for a producer slot.",
        "",
        state.producer_waiters.load(Relaxed) as u64,
    );
    metric("remux_producers_max", "gauge", "MAX_ACTIVE_REMUXES.", "", state.cfg.max_active_remuxes as u64);
    metric(
        "remux_scratch_bytes",
        "gauge",
        "Bytes of GOP files on the scratch volume.",
        "",
        state.scratch_bytes.load(Relaxed),
    );
    metric("remux_scratch_max_bytes", "gauge", "SCRATCH_MAX_BYTES.", "", state.cfg.scratch_max_bytes);
    metric(
        "remux_transcodes",
        "gauge",
        "FFmpeg producers transcoding on the GPU now.",
        "",
        state.transcodes.load(Relaxed) as u64,
    );
    metric(
        "remux_transcodes_max",
        "gauge",
        "MAX_TRANSCODES, or 0 when transcoding is off.",
        "",
        if state.transcode_ok.load(Relaxed) { state.cfg.max_transcodes as u64 } else { 0 },
    );
    metric(
        "remux_sessions_started_total",
        "counter",
        "Sessions created since start.",
        "",
        state.sessions_started.load(Relaxed),
    );
    metric(
        "remux_ffmpeg_runs_total",
        "counter",
        "ffmpeg runs started since start, restarts included.",
        "",
        state.jobs_started.load(Relaxed),
    );
    let source = state.doors.stats();
    metric(
        "remux_source_bytes_requested_total",
        "counter",
        "Bytes named by upstream Range requests through session doors.",
        "",
        source.requested.load(Relaxed),
    );
    metric(
        "remux_source_bytes_consumed_total",
        "counter",
        "Upstream bytes delivered from session doors to ffmpeg.",
        "",
        source.consumed.load(Relaxed),
    );
    metric(
        "remux_source_bytes_abandoned_total",
        "counter",
        "Requested upstream bytes left when ffmpeg abandoned a read or sought elsewhere.",
        "",
        source.abandoned.load(Relaxed),
    );
    b
}

/// The CORS a receiver needs on a session's files: any origin (a Cast receiver's is Google's), and
/// Cast's adaptive player may preflight `Content-Type`, `Accept-Encoding`, and `Range`; byte-range response headers
/// remain readable. POST is the player's error report.
fn add_cors(resp: &mut Response<Body>) {
    use hyper::header::HeaderValue;
    let h = resp.headers_mut();
    den_http::cors_stamp(h, "Accept-Ranges, Content-Range, Content-Length, ETag");
    h.insert("access-control-allow-methods", HeaderValue::from_static("GET, HEAD, POST, DELETE, OPTIONS"));
    h.insert(
        "access-control-allow-headers",
        HeaderValue::from_static("Content-Type, Accept-Encoding, Range, If-Range, X-Request-Id"),
    );
    h.insert("access-control-max-age", HeaderValue::from_static("86400"));
}

pub async fn handle_request<B>(state: Arc<AppState>, req: Request<B>) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let start = std::time::Instant::now();
    let (parts, body) = req.into_parts();
    let mut resp = route(&state, &parts, body).await;
    // Set by `create_session` on a 201, for the log line below alone — never sent on, a client has no use
    // for it, and `POST /remux/session` isn't in the CORS-exposed list anyway.
    let created_session =
        resp.headers_mut().remove("x-den-session-id").and_then(|v| v.to_str().ok().map(str::to_string));
    // The route sets this private marker only after the session signature verifies. Removing it before the answer
    // leaves malformed and forged paths without CORS, so a public listener cannot be used as a cross-origin oracle.
    if resp.headers_mut().remove("x-den-valid-session").is_some() {
        add_cors(&mut resp);
    } else if matches!(
        parts.uri.path(),
        "/remux/login" | "/remux/session" | "/remux/releases" | "/remux/health" | "/remux/speed"
    ) {
        if let Some(origin) = web_origin(&state, &parts.headers) {
            resp.headers_mut().insert("access-control-allow-origin", origin);
            // `/remux/session`'s `Server-Timing` too (den-edge#234's step 0): a cross-origin `fetch` can only read
            // a response header this lists, and den-remux is cross-origin from the page on every deployment but
            // the dev server's.
            resp.headers_mut().insert(
                "access-control-expose-headers",
                if parts.uri.path() == "/remux/session" {
                    hyper::header::HeaderValue::from_str(&format!(
                        "{}, Server-Timing",
                        auth::BROWSER_TOKEN_HEADER
                    ))
                    .expect("a fixed ASCII header-name list is always a valid header value")
                } else {
                    hyper::header::HeaderValue::from_static(auth::BROWSER_TOKEN_HEADER)
                },
            );
        }
        resp.headers_mut().append("vary", hyper::header::HeaderValue::from_static("origin"));
    }
    if state.cfg.log_requests {
        let mut line = den_http::log::request_head(
            parts.method.as_str(),
            &redact::path(parts.uri.path()),
            resp.status().as_u16(),
            start.elapsed().as_millis(),
        );
        den_http::log::push_rid(&mut line, redact::request_id(&parts.headers).as_deref());
        // Joins this line to every one the session itself goes on to write, including its end-of-session
        // summary, by the same id.
        if let Some(sid) = &created_session {
            line.push_str(" session=");
            line.push_str(sid);
        }
        eprintln!("{line}");
    }
    resp
}

/// The request's `Origin` when it is one of `WEB_ORIGINS`.
fn web_origin(state: &AppState, headers: &hyper::HeaderMap) -> Option<hyper::header::HeaderValue> {
    let origin = headers.get(hyper::header::ORIGIN)?;
    let value = origin.to_str().ok()?.to_ascii_lowercase();
    state.cfg.web_origins.contains(&value).then(|| origin.clone())
}

/// A web origin's preflight for login or a session: a JSON POST, remembered for a day. The allow-origin comes
/// from `handle_request`, and only for `WEB_ORIGINS`.
fn preflight() -> Response<Body> {
    Response::builder()
        .status(StatusCode::NO_CONTENT)
        .header("access-control-allow-methods", "POST")
        .header("access-control-allow-headers", "content-type, authorization")
        .header("access-control-max-age", "86400")
        .body(httputil::full(""))
        .unwrap()
}

fn rate_limited(detail: &str) -> Response<Body> {
    httputil::json(
        StatusCode::TOO_MANY_REQUESTS,
        &serde_json::json!({"error": "rate_limited", "detail": detail}),
        &[("retry-after", "60")],
    )
}

/// Most bytes `/remux/speed` sends, and what it sends when no count is named.
const SPEED_MAX_BYTES: u64 = 8 * 1024 * 1024;
const SPEED_DEFAULT_BYTES: u64 = 2 * 1024 * 1024;

/// `GET /remux/speed?bytes=<n>`: n random bytes, for a player away from home to time the link it would play over and
/// ask for a session that fits it (`maxBitrate`). It reveals nothing, so it asks for no more than `/health` does; every
/// byte crosses the home upload, so it is counted per visitor with logins and new sessions.
fn speed(parts: &hyper::http::request::Parts) -> Response<Body> {
    let named = parts.uri.query().unwrap_or("").split('&').find_map(|p| p.strip_prefix("bytes="));
    let bytes = match named.map(str::parse::<u64>) {
        None => SPEED_DEFAULT_BYTES,
        Some(Ok(n)) => n.min(SPEED_MAX_BYTES),
        Some(Err(_)) => return bad_request("bytes is a count of bytes."),
    };
    let body = if parts.method == Method::HEAD { httputil::full("") } else { httputil::random_body(bytes) };
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/octet-stream")
        .header("content-length", bytes)
        .header("cache-control", "no-store")
        .body(body)
        .unwrap()
}

fn method_not_allowed(allow: &str) -> Response<Body> {
    httputil::json(
        StatusCode::METHOD_NOT_ALLOWED,
        &serde_json::json!({"error": "method_not_allowed"}),
        &[("allow", allow)],
    )
}

async fn route<B>(state: &Arc<AppState>, parts: &hyper::http::request::Parts, body: B) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let path = parts.uri.path();
    let get = matches!(parts.method, Method::GET | Method::HEAD);
    match path {
        // `/remux/health` too: behind a path-mounting reverse proxy and on the LAN the service is mounted at `/remux`, and clients
        // probe each route's `<url>/health` (den-spec routes-v1).
        "/health" | "/remux/health" if get => httputil::json(StatusCode::OK, &health_body(state), &[]),
        "/metrics" => den_http::metrics_response(
            &parts.method,
            &parts.headers,
            state.cfg.metrics_token.as_deref(),
            httputil::not_found,
            || metrics_body(state),
        ),
        "/remux/speed" if get && !state.admit(visitor(state, parts)) => {
            rate_limited("Too many speed tests, logins or new sessions from here; wait a minute.")
        }
        "/remux/speed" if get => speed(parts),
        "/health" | "/remux/health" | "/remux/speed" => method_not_allowed("GET, HEAD"),
        "/remux/login" | "/remux/session" | "/remux/releases" if parts.method == Method::OPTIONS => {
            preflight()
        }
        "/remux/login" | "/remux/session" | "/remux/releases"
            if parts.method == Method::POST && !state.admit(visitor(state, parts)) =>
        {
            rate_limited("Too many logins or new sessions from here; wait a minute.")
        }
        "/remux/login" if parts.method == Method::POST => login(state, body).await,
        "/remux/session" if parts.method == Method::POST => create_session(state, parts, body).await,
        "/remux/releases" if parts.method == Method::POST => list_releases(state, parts, body).await,
        "/remux/admin/kill" if parts.method == Method::POST && edge_authorized(state, &parts.headers) => {
            admin_kill(state, body).await
        }
        "/remux/login" | "/remux/session" | "/remux/releases" => method_not_allowed("POST"),
        "/remux/segments/scan" if parts.method == Method::POST => {
            segments::scan_route(state, &parts.headers, read_body(body).await).await
        }
        _ => match (path.strip_prefix("/remux/s/"), path.strip_prefix("/remux/segments/")) {
            (Some(rest), _) => session_route(state, parts, rest, body).await,
            (_, Some(rest)) if get => segments::get_route(state, &parts.headers, rest).await,
            _ => httputil::not_found(),
        },
    }
}

/// The connection's peer address, which the server puts on every request.
#[derive(Clone, Copy)]
pub struct Peer(pub std::net::IpAddr);

/// Who is asking, for the per-visitor limit: the connection's address, or — through a proxy in
/// `TRUSTED_PROXIES` — the last address its `X-Forwarded-For` names, the one that proxy saw.
pub(crate) fn visitor(state: &AppState, parts: &hyper::http::request::Parts) -> Option<std::net::IpAddr> {
    let peer = parts.extensions.get::<Peer>()?.0;
    if !state.cfg.trusted_proxies.contains(&peer) {
        return Some(peer);
    }
    let forwarded = parts
        .headers
        .get_all("x-forwarded-for")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
        .rfind(|s| !s.is_empty());
    Some(forwarded.and_then(|s| s.parse().ok()).unwrap_or(peer))
}

fn public_session_request(state: &AppState, parts: &hyper::http::request::Parts) -> bool {
    parts.headers.get("x-den-public-session").is_some_and(|value| value.as_bytes() == b"1")
        && parts.extensions.get::<Peer>().map(|peer| peer.0) == state.cfg.public_session_proxy
}

/// A small JSON request body; `None` if it is larger than any real request.
async fn read_body<B>(body: B) -> Option<Bytes>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    // Two install URLs with sealed configs fit well inside this.
    read_body_up_to(body, 16 * 1024).await
}

const REQUEST_BODY_TIMEOUT: Duration = Duration::from_secs(15);

/// A request body of at most `cap` bytes that must arrive promptly; `None` past either bound.
async fn read_body_up_to<B>(body: B, cap: usize) -> Option<Bytes>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    tokio::time::timeout(REQUEST_BODY_TIMEOUT, http_body_util::Limited::new(body, cap).collect())
        .await
        .ok()?
        .ok()
        .map(|collected| collected.to_bytes())
}

/// A player's report on the session `sid` (`short` for the log) — why it couldn't play it, how playing went.
/// A fatal error ends the session at once: a player that has given up on it is not coming back to be idle-reaped,
/// and no replacement logic needs telling apart — ending it here already drops this owner's pending
/// `Replacement`, if any (`AppState::end_removed`).
async fn report<B>(state: &Arc<AppState>, sid: &str, short: &str, body: B) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let Some(r) = read_body_up_to(body, report::MAX_BODY).await.and_then(|b| report::parse(&b)) else {
        return httputil::error(
            StatusCode::BAD_REQUEST,
            "bad_report",
            "Expected {code, message} or {stats}.",
        );
    };
    if let Some((code, message)) = r.failure() {
        let context = state.session(sid).map(|s| format!(" — {}", s.failure_context())).unwrap_or_default();
        eprintln!(
            "session {short}: the player couldn't play it: error {code} \"{}\"{context}",
            redact::player_message(message)
        );
        state.end_session(sid, "player_error").await;
    }
    if let Some(stats) = &r.stats {
        eprintln!("{}", report::stats_line(short, stats));
    }
    Response::builder().status(StatusCode::NO_CONTENT).body(httputil::full("")).unwrap()
}

fn bad_request(detail: &str) -> Response<Body> {
    httputil::error(StatusCode::BAD_REQUEST, "bad_request", detail)
}

/// A 400 to a title request (`POST /remux/session`, `POST /remux/releases`) whose reason the access line alone does
/// not carry: logged with the request id, and the reason sent back, so a refusal a player reports as "unreachable"
/// can be told from a body it got wrong. `reason` is a fixed sentence or serde's account of the first field it could
/// not read, cut short: it names the field and the kind of value, never a credential (`scout` and `subtitles` are
/// taken out of the body before it is parsed).
fn bad_title_request(
    parts: &hyper::http::request::Parts,
    endpoint: &str,
    expected: &str,
    reason: &str,
) -> Response<Body> {
    let reason: String = reason.chars().take(160).collect();
    let rid = redact::request_id(&parts.headers).map(|r| format!(" rid={r}")).unwrap_or_default();
    let said = if reason.is_empty() { expected } else { reason.as_str() };
    eprintln!("{endpoint}: refused the request: {said}{rid}");
    match reason.is_empty() {
        true => bad_request(expected),
        false => bad_request(&format!("{expected} ({reason})")),
    }
}

async fn login<B>(state: &AppState, body: B) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    #[derive(Deserialize)]
    struct Login {
        key: String,
    }
    let Some(parsed) = read_body(body).await.and_then(|b| serde_json::from_slice::<Login>(&b).ok()) else {
        return bad_request("Expected {\"key\": \"…\"}.");
    };
    let Some(browser) = auth::browser_for_key(&state.cfg.browser_key_hashes, parsed.key.trim()) else {
        log_limited("login_refused", || {
            "login: refused a key that matches no BROWSER_KEY_HASHES entry".to_string()
        });
        return httputil::error(
            StatusCode::UNAUTHORIZED,
            "bad_key",
            "That key is not one of this server's browsers.",
        );
    };
    let value = auth::cookie_value(&state.cfg.url_key, &browser, unix_now() + auth::COOKIE_TTL_SECS);
    let token = auth::browser_token(&state.cfg.url_key, &browser, unix_now() + auth::BROWSER_TOKEN_TTL_SECS);
    Response::builder()
        .status(StatusCode::NO_CONTENT)
        .header("set-cookie", auth::set_cookie(&value))
        .header(auth::BROWSER_TOKEN_HEADER, token)
        .header("cache-control", "no-store")
        .body(httputil::full(""))
        .unwrap()
}

/// The picture's size as it plays: the release's, or what a conversion brings it down to.
fn played(s: &session::Session) -> (u32, u32) {
    match s.transcoded {
        true => session::transcode_size(s.info.width, s.info.height, s.preset),
        false => (s.info.width, s.info.height),
    }
}

/// The logged-in browser the request's cookie names, if any.
fn browser_of(state: &AppState, parts: &hyper::http::request::Parts) -> Option<String> {
    // An explicit credential takes precedence; a bad token cannot silently fall back to a cookie.
    if let Some(header) = parts.headers.get(hyper::header::AUTHORIZATION) {
        let token = header.to_str().ok()?.strip_prefix("Bearer ")?.trim();
        return auth::token_browser(&state.cfg.url_key, &state.cfg.browser_key_hashes, token, unix_now());
    }
    let cookies: Vec<&str> =
        parts.headers.get_all(hyper::header::COOKIE).iter().filter_map(|v| v.to_str().ok()).collect();
    let cookie = cookies.join("; ");
    auth::cookie_browser(&state.cfg.url_key, &state.cfg.browser_key_hashes, Some(&cookie), unix_now())
}

/// Does the request carry den-edge's `x-den-edge-secret`? False when `EDGE_SECRET` is unset.
fn edge_authorized(state: &AppState, headers: &hyper::HeaderMap) -> bool {
    auth::edge_secret_ok(
        state.cfg.edge_secret.as_deref(),
        headers.get("x-den-edge-secret").map(|v| v.as_bytes()),
    )
}

/// The grant owner den-edge names with `x-den-owner`, honoured only alongside a valid `x-den-edge-secret`.
fn guest_owner(state: &AppState, headers: &hyper::HeaderMap) -> Option<String> {
    if !edge_authorized(state, headers) {
        return None;
    }
    let owner = headers.get("x-den-owner")?.to_str().ok()?;
    auth::is_grant_owner(owner).then(|| owner.to_string())
}

/// Who a request plays as: a vouched-for guest grant naming a scout install, else a logged-in browser, else the
/// scout install it names. `None` when it has neither.
fn admission_of(
    state: &AppState,
    parts: &hyper::http::request::Parts,
    browser: Option<String>,
    scout: &Option<String>,
) -> Option<session::Admission> {
    match (guest_owner(state, &parts.headers), browser, scout) {
        (Some(owner), _, Some(_)) => Some(session::Admission::Guest(owner)),
        (_, Some(b), _) => Some(session::Admission::Browser(b)),
        (_, None, Some(_)) => Some(session::Admission::Install),
        _ => None,
    }
}

/// `POST /remux/admin/kill`, with den-edge's secret: end every session of the grant named, as a client's DELETE
/// would. Answers only to a valid secret, so without one the route does not exist.
async fn admin_kill<B>(state: &Arc<AppState>, body: B) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    #[derive(Deserialize)]
    struct Kill {
        owner: String,
    }
    let Some(req) = read_body(body)
        .await
        .and_then(|b| serde_json::from_slice::<Kill>(&b).ok())
        .filter(|k| auth::is_grant_owner(&k.owner))
    else {
        return bad_request("Expected {\"owner\": \"grant:<8 hex>\"}.");
    };
    let ended = state.end_owner(&req.owner, "grant ended").await;
    eprintln!("admin: ended {ended} session(s) of {}", req.owner);
    httputil::json(StatusCode::OK, &serde_json::json!({ "ended": ended }), &[])
}

/// `POST /remux/releases`: what a session for the title could play, admitted as a session is — by the cookie, or
/// the scout install named.
async fn list_releases<B>(
    state: &Arc<AppState>,
    parts: &hyper::http::request::Parts,
    body: B,
) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Title {
        imdb: String,
        season: Option<u32>,
        episode: Option<u32>,
        scout: Option<String>,
        /// As in `POST /remux/session`: what the player decodes, so each release can say whether it plays.
        #[serde(default)]
        video_codecs: Vec<String>,
        playable: Option<session::Playable>,
    }
    const EXPECTED: &str =
        "Expected {\"imdb\": \"tt…\", \"season\"?: n, \"episode\"?: n, \"scout\"?: \"…\", \
             \"videoCodecs\"?: [\"h264\", \"hevc\"], \"playable\"?: {…as in /remux/session}}.";
    let Some(bytes) = read_body(body).await else {
        return bad_title_request(parts, "POST /remux/releases", EXPECTED, "no body arrived");
    };
    let req = match serde_json::from_slice::<Title>(&bytes) {
        Ok(req) => req,
        Err(why) => return bad_title_request(parts, "POST /remux/releases", EXPECTED, &why.to_string()),
    };
    if req.video_codecs.len() > 8 || req.video_codecs.iter().any(|c| c.len() > 35) {
        return bad_title_request(parts, "POST /remux/releases", "videoCodecs is at most 8 short tags.", "");
    }
    let admission = match admission_of(state, parts, browser_of(state, parts), &req.scout) {
        Some(a) => a,
        None => {
            return httputil::error(
                StatusCode::UNAUTHORIZED,
                "not_logged_in",
                "Name a scout install, or log in with this browser's key.",
            )
        }
    };
    if !scout::is_imdb(&req.imdb) {
        return bad_title_request(
            parts,
            "POST /remux/releases",
            "imdb must be an IMDb id, tt followed by digits.",
            &format!("imdb was {} characters", req.imdb.len()),
        );
    }
    let episode = match (req.season, req.episode) {
        (Some(s), Some(e)) => Some((s, e)),
        (None, None) => None,
        _ => {
            return bad_title_request(
                parts,
                "POST /remux/releases",
                "An episode needs both season and episode.",
                &format!("season {:?}, episode {:?}", req.season, req.episode),
            )
        }
    };
    let id = scout::title_id(&req.imdb, episode);
    let listed = session::releases(
        state,
        admission,
        req.scout.as_deref(),
        &id,
        req.playable.as_ref(),
        &req.video_codecs,
    )
    .await;
    match listed {
        Ok(list) => httputil::json(
            StatusCode::OK,
            &serde_json::json!({
                // `plays`: "yes" as it is, "convert" only converted on the server, "no" not at all; `why` says
                // so where it isn't a plain yes.
                "releases": list.iter().map(|v| serde_json::json!({
                    "label": v.stream.attributes.label,
                    "filename": v.stream.filename(),
                    "size": v.stream.attributes.size_bytes,
                    // The season pack this episode came from, present only when it differs meaningfully
                    // from `size` — context for a client that renders its own compact label rather than
                    // scout's, never a number to budget or rank on.
                    "packSize": v.stream.attributes.pack_size_bytes,
                    "plays": v.plays.as_str(),
                    "why": v.why,
                })).collect::<Vec<_>>(),
            }),
            &[],
        ),
        Err(e) => {
            // A refused install URL is as much the request's mistake as a bad body, and the access line alone cannot
            // tell it from one; said the way `bad_title_request` says it.
            if e.status == StatusCode::BAD_REQUEST {
                let rid = redact::request_id(&parts.headers).map(|r| format!(" rid={r}")).unwrap_or_default();
                eprintln!("POST /remux/releases: refused the request: {}: {}{rid}", e.code, e.detail);
            }
            api_error(&e)
        }
    }
}

/// The JSON error a session or release request ends in; `formats` appears only when some release was left out by name.
fn api_error(e: &session::ApiError) -> Response<Body> {
    if e.formats.is_empty() {
        return httputil::error(e.status, e.code, &e.detail);
    }
    httputil::json(
        e.status,
        &serde_json::json!({"error": e.code, "detail": e.detail, "formats": e.formats}),
        &[],
    )
}

async fn create_session<B>(
    state: &Arc<AppState>,
    parts: &hyper::http::request::Parts,
    body: B,
) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let browser = browser_of(state, parts);
    const EXPECTED: &str = "Expected {\"imdb\": \"tt…\", \"season\"?: n, \"episode\"?: n, \"filename\"?: \"…\", \"scout\"?: \"…\", \
             \"audio\"?: [\"en\", …], \"audioTrack\"?: n, \"subtitles\"?: \"…\", \"subtitleLanguages\"?: [\"en\", …], \"originalLanguage\"?: \"en\", \
             \"videoCodecs\"?: [\"h264\", \"hevc\"], \"playable\"?: {\"h264\", \"h264High10\", \"hevcMain\", \"hevcMain10\", \"hevcHighTier\", \"hdr\", \"eac3\", \"aacMultichannel\", \"dolbyVision\": {\"p5\", \"p8\"}, \"av1\", \"av1Main10\", \"av1Hdr\", \"flac\", \"aac71\", \"vp9\", \"vp9Profile2\"}, \
             \"startAt\"?: seconds, \"maxBitrate\"?: bits a second, \"player\"?: \"native\" | \"hls.js\" | \"cast\", \
             \"exclude\"?: [\"filename\", …], \"transcode\"?: \"never\", \"fitsOnly\"?: bool, \"replaces\"?: \"sid\"}.";
    const ENDPOINT: &str = "POST /remux/session";
    let Some(body) = read_body(body).await else {
        return bad_title_request(parts, ENDPOINT, EXPECTED, "no body arrived");
    };
    let mut value = match serde_json::from_slice::<serde_json::Value>(&body) {
        Ok(value) => value,
        Err(why) => {
            return bad_title_request(parts, ENDPOINT, "Expected a JSON playback request.", &why.to_string())
        }
    };
    let Some(object) = value.as_object_mut() else {
        return bad_title_request(parts, ENDPOINT, "Expected a JSON playback request.", "not an object");
    };
    let take_url =
        |object: &mut serde_json::Map<String, serde_json::Value>, name: &str| match object.remove(name) {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::String(value)) => Ok(Some(value)),
            Some(_) => Err(()),
        };
    let Ok(scout_url) = take_url(object, "scout") else {
        return bad_title_request(parts, ENDPOINT, "scout must be a URL string.", "scout is not a string");
    };
    let Ok(subtitles_url) = take_url(object, "subtitles") else {
        return bad_title_request(
            parts,
            ENDPOINT,
            "subtitles must be a URL string.",
            "subtitles is not a string",
        );
    };
    let req = match serde_json::from_value::<PlaybackRequest>(value) {
        Ok(req) => req,
        Err(why) => {
            return bad_title_request(
                parts,
                ENDPOINT,
                "Expected a closed playback request with no unknown fields.",
                &why.to_string(),
            )
        }
    };
    if let Err(detail) = req.validate() {
        return bad_title_request(parts, ENDPOINT, detail, "");
    }
    let no_transcode = req.transcode.as_deref() == Some("never");
    // A logged-in browser, or — with no cookie — whoever holds the scout install the request names: that
    // URL is the credential, as every addon's is. Without either there is nothing to play with.
    let admission = match admission_of(state, parts, browser, &scout_url) {
        Some(a) => a,
        None => {
            return httputil::error(
                StatusCode::UNAUTHORIZED,
                "not_logged_in",
                "Name a scout install, or log in with this browser's key.",
            )
        }
    };
    let episode = match (req.season, req.episode) {
        (Some(s), Some(e)) => Some((s, e)),
        (None, None) => None,
        _ => {
            return bad_title_request(
                parts,
                ENDPOINT,
                "An episode needs both season and episode.",
                &format!("season {:?}, episode {:?}", req.season, req.episode),
            )
        }
    };
    let id = scout::title_id(&req.imdb, episode);
    // As the browser reported it, for every player. 10-bit VP9 used to be cleared for a native session because
    // nobody had played it in Apple's own player; codec lab has now done so, on an iPhone and on a Mac, and it
    // plays.
    let rid = redact::request_id(&parts.headers);
    let audio = req.audio.as_deref().unwrap_or_default();
    let subtitle_languages = req.subtitle_languages.as_deref().unwrap_or_default();
    let video_codecs = req.video_codecs.as_deref().unwrap_or_default();
    let exclude = req.exclude.as_deref().unwrap_or_default();
    let want = session::Want {
        id: &id,
        filename: req.filename.as_deref(),
        source_option_id: req.source_option_id.as_deref(),
        scout: scout_url.as_deref(),
        audio,
        audio_track: req.audio_track,
        subtitles: subtitles_url.as_deref(),
        subtitle_languages,
        original_language: req.original_language.as_deref(),
        video_codecs,
        playable: req.playable.as_ref(),
        start_at: req.start_at.unwrap_or(0.0),
        max_bitrate: req.max_bitrate,
        client: client::label(
            parts.headers.get("x-den-client"),
            parts.headers.get(hyper::header::USER_AGENT),
            req.player.as_deref(),
        ),
        player: req.player.as_deref(),
        exclude,
        no_transcode,
        fits_only: req.fits_only.unwrap_or(false),
        replaces: req.replaces.as_deref(),
        rid: rid.as_deref(),
        early_answer: parts
            .headers
            .get(scout::EARLY_ANSWER_HEADER)
            .is_some_and(|value| value.as_bytes() == b"1"),
        allow_cinema: req.allow_cinema.unwrap_or(false),
    };
    let public = public_session_request(state, parts);
    let created = session::create(state, admission, &want, public).await;
    // Apple's players give up on an init.mp4 that takes more than about five seconds; hls.js doesn't need this.
    // Timed too, for the `Server-Timing` header below (den-edge#234's step 0).
    let mut init_ms: Option<u64> = None;
    if let (Ok((s, _)), Some("native")) = (&created, req.player.as_deref()) {
        let started = Instant::now();
        s.prepare(state).await;
        init_ms = Some(started.elapsed().as_millis() as u64);
    }
    match created {
        Ok((s, timing)) => {
            // den-edge#234's step 0: measure first, before writing the web client's copy. `timing-allow-origin`
            // is already sent (`add_cors`), so a cross-origin page can read this too.
            let server_timing = format!(
                "resolve;dur={},open;dur={};desc=\"{} tried\"{}",
                timing.resolve_ms,
                timing.open_ms,
                timing.tried,
                init_ms.map(|ms| format!(",init;dur={ms}")).unwrap_or_default(),
            );
            httputil::json(
                StatusCode::CREATED,
                &serde_json::json!({
                    // What is playing, which a converted release is not what its name says: the size it came down to,
                    // and whether its colours were tone-mapped to SDR.
                    "video": {
                        "codec": match (s.transcoded, &s.info.video) {
                            (false, probe::VideoCodec::Hevc) => "hevc",
                            (false, probe::VideoCodec::Av1) => "av1",
                            (false, probe::VideoCodec::Vp9) => "vp9",
                            _ => "h264",
                        },
                        "transcoded": s.transcoded,
                        "width": played(&s).0,
                        "height": played(&s).1,
                        "tonemapped": s.transcoded && session::tonemaps(&s.info),
                    },
                    "sid": s.sid,
                    "playlist": format!("/remux/s/{}/{}/master.m3u8", s.sid, s.sig),
                    "subtitleResync": {"supported":s.subs.is_some(),"url":format!("/remux/s/{}/{}/subtitle-resync",s.sid,s.sig)},
                    "speed": format!("/remux/s/{}/{}/speed", s.sid, s.sig),
                    // `requested`: the release the player named, when another was played, and why it was passed over.
                    "release": {
                        "label": s.release.label,
                        "filename": s.release.filename,
                        "size": s.release.size,
                        "packSize": s.release.pack_size,
                        "requested": s.release.requested.as_ref().map(|r| serde_json::json!({
                            "filename": r.filename,
                            "why": r.why,
                        })),
                    },
                    "duration": s.info.duration,
                    // Seconds to buffer before playing, on the link the player named, so a copy then plays through
                    // without running dry; null where that isn't known.
                    "prebuffer": s.prebuffer.map(|p| (p * 10.0).ceil() / 10.0),
                    // What that wait stands for, and what the player holds for: seconds of media buffered ahead. A
                    // light opening buffers more media than the seconds waited, so the wait itself is only the
                    // countdown; null where `prebuffer` is, and for a transcode. Rounded down: it ends on a segment's
                    // end, which a player's buffer reaches exactly, and rounded up it would wait for the next one.
                    "prebufferLead": s.prebuffer_lead.map(|p| (p * 10.0).floor() / 10.0),
                    // What a copy needs of a link, bits a second, to start within 10 s and never run dry — and each
                    // segment's `[start, bytes]` as the session sends it, from which a player can work that out again at
                    // the rate it is getting.
                    "need": s.need.map(|n| n.bitrate),
                    "segments": s.demand.as_ref().map(|d| d.iter()
                        .map(|(start, bytes)| serde_json::json!([(start * 1000.0).round() / 1000.0, bytes]))
                        .collect::<Vec<_>>()),
                    "expiresAt": s.exp,
                    "audioTrack": s.audio,
                    // The channels the session's audio carries, beside the track's own in `audioTracks`: fewer is a
                    // conversion to stereo.
                    "audioChannels": s.audio_channels,
                    "audioTracks":s.info.audio.iter().map(|a| serde_json::json!({
                        "language": a.language,
                        "name": a.name,
                        "channels": a.channels,
                        "commentary": a.commentary,
                    })).collect::<Vec<_>>(),
                    "subtitles": s.renditions.iter().enumerate().map(|(n,r)| serde_json::json!({
                        "language": r.lang,
                        "name": crate::subs::name(r),
                        "source":if r.den && r.own.is_none() {"opensubtitles"} else {"built-in"},
                        "hashMatch": if r.den {serde_json::Value::Null} else {serde_json::json!(false)},
                        "resyncSupported":r.den && r.own.is_none() && s.subs.is_some(),
                        "rendition":n,
                    })).collect::<Vec<_>>(),
                }),
                // Read and stripped by `handle_request`'s own log line, never sent on: so the request that
                // created a session can be joined to everything that session later logs, by one grep.
                &[("server-timing", server_timing.as_str()), ("x-den-session-id", s.short())],
            )
        }
        Err(e) => api_error(&e),
    }
}

async fn session_route<B>(
    state: &Arc<AppState>,
    parts: &hyper::http::request::Parts,
    rest: &str,
    body: B,
) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let mut it = rest.splitn(3, '/');
    let (sid, sig, file) = (it.next().unwrap_or(""), it.next().unwrap_or(""), it.next());
    if !auth::is_id(sid) || !auth::is_id(sig) {
        return session_not_found();
    }
    let key = &state.cfg.url_key;
    let s = match state.session(sid) {
        Some(s) => s,
        // An ended session answers 410 — but only to someone holding its URL; to anyone else it is as
        // absent as a session that never existed.
        None => match state.tombstone(sid) {
            Some(exp) if auth::url_sig_ok(key, sid, exp, sig) => return valid_session(session::gone()),
            Some(_) => return session_not_found(),
            // One an earlier process of this service started, which its record in scratch rebuilds.
            None => match session::revive(state, sid, sig).await {
                session::Revived::Session(s) => s,
                session::Revived::Unknown => return session_not_found(),
                session::Revived::Gone => return valid_session(session::gone()),
                session::Revived::Busy => return valid_session(session::busy()),
            },
        },
    };
    if !auth::url_sig_ok(key, sid, s.exp, sig) {
        return session_not_found();
    }
    if parts.method == Method::OPTIONS {
        return valid_session(
            Response::builder().status(StatusCode::NO_CONTENT).body(httputil::full("")).unwrap(),
        );
    }
    if unix_now() >= s.exp {
        state.end_session(sid, "expired").await;
        return valid_session(session::gone());
    }
    let head = parts.method == Method::HEAD;
    let response = match (&parts.method, file) {
        (&Method::DELETE, None | Some("")) => {
            state.end_session(sid, "deleted").await;
            Response::builder().status(StatusCode::NO_CONTENT).body(httputil::full("")).unwrap()
        }
        // The same, as a POST so `navigator.sendBeacon` — which only sends POST — can call it as the page goes
        // away: a beacon reaches the server even on an unload that a keepalive DELETE fetch sometimes doesn't.
        (&Method::POST, Some("end")) => {
            state.end_session(sid, "deleted").await;
            Response::builder().status(StatusCode::NO_CONTENT).body(httputil::full("")).unwrap()
        }
        (&Method::POST, Some("subtitle-resync")) => {
            if parts.uri.query().is_some() {
                session::resync::error("invalid_selection")
            } else {
                match read_body_up_to(body, 1024).await.and_then(|body| serde_json::from_slice(&body).ok()) {
                    Some(choice) => s.resync_subtitle(state, choice).await,
                    None => session::resync::error("invalid_selection"),
                }
            }
        }
        // A paused viewer's own "still here": see `Session::heartbeat`.
        (&Method::POST, Some("heartbeat")) => {
            s.heartbeat();
            Response::builder().status(StatusCode::NO_CONTENT).body(httputil::full("")).unwrap()
        }
        // The player's verdict when it can't play what it was sent — a browser's MediaError, or hls.js's — which
        // no server log sees otherwise. Only the holder of the session's signed URL gets here.
        (&Method::POST, Some("report")) if s.take_report_slot() => report(state, sid, s.short(), body).await,
        (&Method::POST, Some("report")) => rate_limited("This session already reported its player failures."),
        (&Method::HEAD, Some("speed")) => speed(parts),
        (&Method::GET, Some("speed")) if s.take_speed_slot() => {
            s.touch();
            speed(parts)
        }
        (&Method::GET, Some("speed")) => rate_limited("This session already measured its link."),
        (&Method::GET | &Method::HEAD, Some(f)) => {
            let resp = match f {
                // VOD with an ENDLIST, fixed when the session was made: kept for its life. Idleness is judged by
                // segment and init requests, so a player that doesn't fetch these again still counts as watching.
                "master.m3u8" | "media.m3u8" => {
                    s.touch();
                    let text = if f == "master.m3u8" { s.master.clone() } else { s.media.clone() };
                    httputil::text("application/vnd.apple.mpegurl", &s.cache_control(), text)
                }
                f if session::resync::aligned_file(f).is_some() => {
                    if parts.uri.query().is_some() {
                        session::resync::error("invalid_selection")
                    } else {
                        s.aligned_subtitle(session::resync::aligned_file(f).unwrap()).await
                    }
                }
                "init.mp4" => s.serve_init(state, head, &parts.headers).await,
                _ => match session::sub_file(f).filter(|file| {
                    let n = match file {
                        SubFile::Playlist(n) | SubFile::Document(n) | SubFile::Window(n, _) => *n,
                    };
                    n < s.renditions.len()
                }) {
                    Some(SubFile::Playlist(n)) => {
                        s.touch();
                        httputil::text(
                            "application/vnd.apple.mpegurl",
                            &s.cache_control(),
                            s.subtitle_playlist(n),
                        )
                    }
                    // A found subtitle is kept for the session; an empty document is not, so a player that asks
                    // again after den-subtitles failed gets another try.
                    Some(SubFile::Document(n)) => {
                        s.touch();
                        match s.subtitle(state, n).await {
                            Some(doc) => httputil::text("text/vtt; charset=utf-8", &s.cache_control(), doc),
                            None => httputil::text("text/vtt; charset=utf-8", "no-store", subs::EMPTY.into()),
                        }
                    }
                    Some(SubFile::Window(n, w)) => {
                        s.touch();
                        s.serve_subtitle_window(state, n, w).await
                    }
                    None => match session::seg_index(f).filter(|n| *n < s.segments.len()) {
                        Some(n) => {
                            let served = s.serve_segment(state, n, head, &parts.headers).await;
                            // A replacement mid-film takes over once it serves media.
                            if !head && served.status().is_success() {
                                state.replacement_played(&s).await;
                            }
                            served
                        }
                        None => httputil::not_found(),
                    },
                },
            };
            if head {
                let (p, _) = resp.into_parts();
                return valid_session(Response::from_parts(p, httputil::full("")));
            }
            resp
        }
        _ => method_not_allowed("GET, HEAD, POST, DELETE, OPTIONS"),
    };
    valid_session(response)
}

fn valid_session(mut response: Response<Body>) -> Response<Body> {
    response.headers_mut().insert("x-den-valid-session", hyper::header::HeaderValue::from_static("1"));
    response
}

/// A forged or unknown signed URL is intentionally identical to Caddy's public catch-all: no JSON clue,
/// no CORS, and no method advertisement. Only a verified session path reaches `valid_session`.
fn session_not_found() -> Response<Body> {
    Response::builder().status(StatusCode::NOT_FOUND).body(httputil::full("")).unwrap()
}

/// Everything the service does before it listens: check the scratch dir and ffmpeg, restore the probe
/// caches and start the segment worker. `run` is this plus a listener; den-hearth calls it and routes
/// requests to `handle_request` itself.
pub async fn init(cfg: Config) -> Arc<AppState> {
    let state = AppState::new(cfg);
    state.take_up_scratch();
    state.scratch_ok.store(state::check_scratch(&state.cfg.scratch_dir), Relaxed);
    state.load_unplayable();
    state.load_probe_cache();
    state.ffmpeg_ok.store(state::check_ffmpeg(&state.cfg.ffmpeg).await, Relaxed);
    let mut transcode = state.cfg.max_transcodes > 0
        && state::check_transcode(&state.cfg.ffmpeg, &state.cfg.vaapi_device).await;
    if transcode {
        // ffmpeg listing the encoder proves nothing about the driver under it: run one for a few frames.
        if let Err(why) = state::probe_encode(&state.cfg.ffmpeg, &state.cfg.vaapi_device).await {
            eprintln!("transcode: the GPU's test encode failed, transcoding is off — {why}");
            state.transcode_broken.store(true, Relaxed);
            transcode = false;
        }
    }
    state.transcode_ok.store(transcode, Relaxed);
    state.segments_ffmpeg.store(segments::check_ffmpeg(&state.cfg.ffmpeg).await, Relaxed);
    if state.segments_ok() {
        tokio::spawn(segments::worker(state.clone()));
    }
    if let Some((reason, detail)) = health_verdict(&state) {
        eprintln!("health: degraded ({reason}) — {detail}");
    }
    state
}

/// Everything the service does after its last request: suspend every session, which kills and reaps its
/// ffmpeg and keeps its scratch for the next process to resume it from (`resume`), then sweep the process
/// groups that slipped between them.
pub async fn finish(state: &Arc<AppState>) {
    state.suspend_all().await;
    state.flush_persistence().await;
    let killed = job::kill_live_groups();
    if killed > 0 {
        eprintln!("shutdown: killed {killed} ffmpeg process group(s)");
    }
}

/// The line Remux logs once it is listening: its version, port and the switches an operator checks,
/// `transcode=` among them. Hearth prints it too, since its own startup line only names the services.
pub fn startup_line(state: &AppState) -> String {
    let transcode = state.transcode_ok.load(Relaxed);
    let on = |b: bool| if b { "on" } else { "off" };
    format!(
        "den-remux {} listening on :{} — metrics={} log_requests={} scout_origins={} scout_key={} scout_install={} \
         browser_keys={} url_key={} trusted_proxies={} public_session_proxy={} \
         max_sessions={} per_install={} active_remuxes={} producer_idle={}s uplink={} session_idle={}s scratch={} \
         scratch_max={} ffmpeg={} transcode={} segments={} segments_read={}",
        release_version(),
        state.cfg.port,
        on(state.cfg.metrics_token.is_some()),
        on(state.cfg.log_requests),
        state.cfg.scout_origins.len(),
        on(state.cfg.scout_key.is_some()),
        on(state.cfg.scout_install_url.is_some()),
        state.cfg.browser_key_hashes.len(),
        if state.cfg.url_key_ephemeral { "ephemeral" } else { "set" },
        state.cfg.trusted_proxies.len(),
        on(state.cfg.public_session_proxy.is_some()),
        state.cfg.max_sessions,
        state.cfg.max_sessions_per_install,
        state.cfg.max_active_remuxes,
        state.cfg.producer_idle.as_secs(),
        state.cfg.uplink_bps.map_or_else(|| "unset".to_string(), |b| format!("{}Mbit/s", b / 1_000_000)),
        state.cfg.session_idle.as_secs(),
        state.cfg.scratch_dir.display(),
        state.cfg.scratch_max_bytes,
        if state.ffmpeg_ok.load(Relaxed) { "ok" } else { "missing" },
        if transcode { format!("vaapi(max {})", state.cfg.max_transcodes) } else { "off".to_string() },
        if state.segments_ok() {
            format!("on(cap {}/day)", state.cfg.segments_daily_cap)
        } else {
            "off(ffmpeg)".to_string()
        },
        if state.cfg.segments_read_require_auth { "auth" } else { "open" },
    )
}
