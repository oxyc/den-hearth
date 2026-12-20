//! den-spec playback-sessions v1 on top of Hearth's existing managed-playback facade.
//!
//! This module owns only neutral handles, idempotency, and ownership. Actual preparation and media sessions are
//! still created and ended by the existing facade/Remux path; there is no second provider adapter or scheduler.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use bytes::Bytes;
use http_body_util::Full;
use hyper::header::{HeaderValue, CONTENT_LENGTH, CONTENT_TYPE};
use hyper::{Method, Request, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use super::{content_type_is_json, owner_scope, snapshot, stamp, trusted_edge, Body, Hearth, Snapshot};

const VERSION: u64 = 1;
const SOURCE_REF_FOR: Duration = Duration::from_secs(2 * 60 * 60);
// Stock addon URLs carry no expiry metadata. A short delivery lease makes renewal re-resolve them while the
// opaque source reference is still live, instead of claiming an unknown signed URL is good for that full window.
const ADDON_DELIVERY_FOR: Duration = Duration::from_secs(5 * 60);
// Direct TorBox CDN links stay valid for hours; a two-hour delivery lease matches the managed/sidecar
// window so clients renew proactively on long pauses without churning mid-movie.
const DIRECT_NATIVE_DELIVERY_FOR: Duration = Duration::from_secs(2 * 60 * 60);
// Minimum Apple client build that supports client-owned embedded tracks + external subtitles on direct file
// deliveries (older 1533 builds expect server-populated tracks from Remux HLS).
const DIRECT_NATIVE_MIN_APPLE_VERSION: u64 = 1534;
const MAX_SOURCE_REFS: usize = 1024;
const MAX_MUTATIONS: usize = 512;
const MUTATION_REPLAY_FOR: Duration = Duration::from_secs(120);
const GRANTS_HEADER: &str = "x-den-playback-grants";

#[derive(Default)]
pub(super) struct State {
    mutations: HashMap<(String, String, String), Mutation>,
    preparations: HashMap<String, Preparation>,
    sessions: HashMap<String, Session>,
}

struct Mutation {
    input: Bytes,
    gate: Arc<Mutex<()>>,
    completed: Option<Outcome>,
    completed_at: Option<Instant>,
}

#[derive(Clone)]
enum Outcome {
    Preparation(String),
    Session(String),
    Value(StatusCode, Value),
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Selection {
    mode: String,
    source_option_id: Option<String>,
}

#[derive(Clone, Default, Debug, PartialEq, Eq)]
struct LanguagePreferences {
    audio: Option<Vec<String>>,
    subtitle_languages: Option<Vec<String>>,
    original_language: Option<String>,
}

impl LanguagePreferences {
    fn merge_from(&mut self, incoming: Self) {
        if incoming.audio.is_some() {
            self.audio = incoming.audio;
        }
        if incoming.subtitle_languages.is_some() {
            self.subtitle_languages = incoming.subtitle_languages;
        }
        if incoming.original_language.is_some() {
            self.original_language = incoming.original_language;
        }
    }
}

/// A remote receiver that fetches and decodes the session's delivery itself (playback-sessions-v1 `player`), so the
/// delivery must suit that device rather than the client that asked for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Receiver {
    AirPlay,
    Cast,
}

impl Receiver {
    /// Unknown values are ignored like unknown members: they name no receiver.
    fn from_member(value: Option<&Value>) -> Option<Self> {
        match value?.as_str()? {
            "airplay" => Some(Self::AirPlay),
            "cast" => Some(Self::Cast),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::AirPlay => "airplay",
            Self::Cast => "cast",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeliveryMode {
    Auto,
    Converted,
    Direct,
}

impl DeliveryMode {
    fn parse(value: Option<&str>) -> Option<Option<Self>> {
        match value {
            None => Some(None),
            Some("auto") => Some(Some(Self::Auto)),
            Some("converted") => Some(Some(Self::Converted)),
            Some("direct") => Some(Some(Self::Direct)),
            Some(_) => None,
        }
    }
}

#[derive(Clone)]
struct Content {
    imdb: Option<String>,
    season: Option<i64>,
    episode: Option<i64>,
    managed_ref: Option<String>,
    addon: Option<AddonContent>,
    languages: LanguagePreferences,
    receiver: Option<Receiver>,
    start_at: Option<f64>,
    playable: Option<Value>,
    max_bitrate: Option<u64>,
    delivery_mode: Option<DeliveryMode>,
    native_player: bool,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AddonContent {
    pub(crate) owner: String,
    pub(crate) config: String,
    pub(crate) scope: String,
    pub(crate) authority: String,
    pub(crate) content: Value,
    pub(crate) video: Value,
    pub(crate) locator: Value,
    pub(crate) arguments: Value,
    pub(crate) origin: String,
}

pub(super) struct SourceRef {
    content: AddonContent,
    touched: Instant,
}

#[derive(Clone)]
struct Failure {
    code: &'static str,
    scope: &'static str,
    display: &'static str,
    retry_at: Option<u64>,
}

#[derive(Clone)]
enum Prepared {
    Preparing { percent: Option<u64> },
    Ready(Value),
    Failed(Failure),
    Unavailable(Failure),
    External(Value),
}

#[derive(Clone)]
struct Preparation {
    owner: String,
    handle: String,
    job_id: String,
    content: Content,
    selection: Selection,
    result: Prepared,
    attempt: u64,
    accepted_rechecks: u8,
    running: bool,
    standalone_owner: bool,
    session_owners: usize,
    closed: bool,
    degraded: bool,
    can_convert: bool,
}

#[derive(Clone)]
struct Session {
    owner: String,
    id: String,
    preparation: String,
    continuity_id: String,
    receipt_id: String,
    delivery: String,
    requested_audio: String,
    requested_subtitle: String,
    /// Session intent: kept through renew, retry, track changes and replacements that do not name another.
    receiver: Option<Receiver>,
    closed: bool,
}

#[derive(Clone, Copy)]
struct Sources<'a> {
    direct_config: Option<&'a str>,
    scope_config: &'a str,
    remux_scout: Option<&'a str>,
    remux_subtitles: Option<&'a str>,
    guest: bool,
}

#[derive(Clone)]
struct OwnedSources {
    direct_config: Option<String>,
    scope_config: String,
    remux_scout: Option<String>,
    remux_subtitles: Option<String>,
    guest: bool,
}

impl OwnedSources {
    fn new(sources: Sources<'_>) -> Self {
        Self {
            direct_config: sources.direct_config.map(str::to_owned),
            scope_config: sources.scope_config.to_owned(),
            remux_scout: sources.remux_scout.map(str::to_owned),
            remux_subtitles: sources.remux_subtitles.map(str::to_owned),
            guest: sources.guest,
        }
    }

    fn borrowed(&self) -> Sources<'_> {
        Sources {
            direct_config: self.direct_config.as_deref(),
            scope_config: &self.scope_config,
            remux_scout: self.remux_scout.as_deref(),
            remux_subtitles: self.remux_subtitles.as_deref(),
            guest: self.guest,
        }
    }
}

#[derive(Clone)]
struct RunContext {
    headers: hyper::HeaderMap,
    peer: Option<den_remux::Peer>,
    #[cfg(test)]
    reader: Option<crate::read::TestReader>,
}

impl RunContext {
    fn new(parts: &hyper::http::request::Parts) -> Self {
        Self {
            headers: parts.headers.clone(),
            peer: parts.extensions.get::<den_remux::Peer>().copied(),
            #[cfg(test)]
            reader: parts.extensions.get::<crate::read::TestReader>().cloned(),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PrepareRequest {
    content_ref: String,
    request_id: String,
    selection: Selection,
    #[serde(default)]
    audio: Option<Vec<String>>,
    #[serde(default)]
    subtitle_languages: Option<Vec<String>>,
    #[serde(default)]
    original_language: Option<String>,
    #[serde(default)]
    start_at: Option<f64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartRequest {
    content_ref: Option<String>,
    preparation_handle: Option<String>,
    selection: Option<Selection>,
    continuity_id: Option<String>,
    delivery: String,
    request_id: String,
    #[serde(default)]
    audio: Option<Vec<String>>,
    #[serde(default)]
    subtitle_languages: Option<Vec<String>>,
    #[serde(default)]
    original_language: Option<String>,
    #[serde(default)]
    player: Option<Value>,
    #[serde(default)]
    start_at: Option<f64>,
    #[serde(default)]
    playable: Option<Value>,
    #[serde(default)]
    max_bitrate: Option<u64>,
    #[serde(default)]
    delivery_mode: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RequestId {
    request_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RenewRequest {
    request_id: String,
    #[serde(default)]
    start_at: Option<f64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplaceRequest {
    request_id: String,
    selection: Selection,
    delivery: String,
    #[serde(default)]
    audio: Option<Vec<String>>,
    #[serde(default)]
    subtitle_languages: Option<Vec<String>>,
    #[serde(default)]
    original_language: Option<String>,
    #[serde(default)]
    player: Option<Value>,
    #[serde(default)]
    start_at: Option<f64>,
    #[serde(default)]
    playable: Option<Value>,
    #[serde(default)]
    max_bitrate: Option<u64>,
    #[serde(default)]
    delivery_mode: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TrackRequest {
    request_id: String,
    audio: Option<String>,
    subtitle: Option<String>,
    #[serde(default)]
    start_at: Option<f64>,
}

pub async fn handle<B>(hearth: &Arc<Hearth>, config: &str, path: &str, req: Request<B>) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    if !hearth.playback.enabled {
        return den_http::not_found();
    }
    let install = match hearth.den.open(config) {
        Ok(install) if install.members.contains(&"scout") || !install.addons.is_empty() => install,
        _ => return error(StatusCode::BAD_REQUEST, "bad_request"),
    };
    let combined = super::install_url(config);
    let subtitles = install.members.contains(&"subs").then_some(combined.as_str());
    handle_with_sources(
        hearth,
        Sources {
            direct_config: install.members.contains(&"scout").then_some(config),
            scope_config: config,
            remux_scout: Some(&combined),
            remux_subtitles: subtitles,
            guest: false,
        },
        path,
        req,
    )
    .await
}

pub async fn handle_guest<B>(
    hearth: &Arc<Hearth>,
    direct_config: Option<&str>,
    personal_scope: Option<&str>,
    remux_scout: Option<&str>,
    remux_subtitles: Option<&str>,
    path: &str,
    req: Request<B>,
) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let scope = super::guest_scope(personal_scope, remux_scout, remux_subtitles);
    handle_with_sources(
        hearth,
        Sources { direct_config, scope_config: &scope, remux_scout, remux_subtitles, guest: true },
        path,
        req,
    )
    .await
}

async fn handle_with_sources<B>(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    path: &str,
    req: Request<B>,
) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let (parts, body) = req.into_parts();
    let auth = match authorize_headers(hearth, &parts, sources) {
        Ok(auth) => auth,
        Err(response) => return *response,
    };
    if path == "/capabilities" {
        if parts.method != Method::GET {
            return method_not_allowed("GET");
        }
        return reply(
            StatusCode::OK,
            json!({"minimumClientVersion":auth.minimum,"playbackSessions":1,"v":1}),
        );
    }
    if parts.method == Method::OPTIONS {
        return preflight();
    }
    if !content_type_is_json(&parts.headers) {
        return error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported_media_type");
    }
    let body = match super::read_body(body).await {
        Ok(body) => body,
        Err(_) => return error(StatusCode::BAD_REQUEST, "bad_request"),
    };
    let value: Value = match serde_json::from_slice::<Value>(&body) {
        Ok(value) if value.get("v").and_then(Value::as_u64) == Some(VERSION) => value,
        _ => return error(StatusCode::BAD_REQUEST, "bad_request"),
    };

    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
    match (parts.method.clone(), segments.as_slice()) {
        (Method::POST, ["preparations"]) => {
            let Ok(input) = serde_json::from_value::<PrepareRequest>(value.clone()) else {
                return error(StatusCode::BAD_REQUEST, "bad_request");
            };
            if !valid_id(&input.request_id) || !valid_selection(&input.selection) {
                return error(StatusCode::BAD_REQUEST, "bad_request");
            }
            if !auth.grant("prepare") {
                return error(StatusCode::FORBIDDEN, "not_allowed");
            }
            prepare(hearth, sources, &parts, &auth, input, value).await
        }
        (Method::POST, ["preparations", handle, "retry"]) => {
            let Ok(input) = serde_json::from_value::<RequestId>(value.clone()) else {
                return error(StatusCode::BAD_REQUEST, "bad_request");
            };
            retry_preparation(hearth, sources, &parts, &auth, handle, input, value).await
        }
        (Method::POST, ["preparations", handle, "close"]) => {
            let Ok(input) = serde_json::from_value::<RequestId>(value.clone()) else {
                return error(StatusCode::BAD_REQUEST, "bad_request");
            };
            close_preparation(hearth, &auth, handle, input, value).await
        }
        (Method::POST, ["sessions"]) => {
            let Ok(input) = serde_json::from_value::<StartRequest>(value.clone()) else {
                return error(StatusCode::BAD_REQUEST, "bad_request");
            };
            start(hearth, sources, &parts, &auth, input, value).await
        }
        (Method::POST, ["sessions", session, "renew"]) => {
            let Ok(input) = serde_json::from_value::<RenewRequest>(value.clone()) else {
                return error(StatusCode::BAD_REQUEST, "bad_request");
            };
            renew(hearth, sources, &parts, &auth, session, input, value).await
        }
        (Method::POST, ["sessions", session, "replace"]) => {
            let Ok(input) = serde_json::from_value::<ReplaceRequest>(value.clone()) else {
                return error(StatusCode::BAD_REQUEST, "bad_request");
            };
            replace(hearth, sources, &parts, &auth, session, input, value).await
        }
        (Method::POST, ["sessions", session, "retry"]) => {
            let Ok(input) = serde_json::from_value::<RequestId>(value.clone()) else {
                return error(StatusCode::BAD_REQUEST, "bad_request");
            };
            retry_session(hearth, sources, &parts, &auth, session, input, value).await
        }
        (Method::PUT, ["sessions", session, "tracks"]) => {
            let Ok(input) = serde_json::from_value::<TrackRequest>(value.clone()) else {
                return error(StatusCode::BAD_REQUEST, "bad_request");
            };
            tracks(hearth, sources, &parts, &auth, session, input, value).await
        }
        (Method::POST, ["sessions", session, "heartbeat"]) => heartbeat(hearth, &auth, session).await,
        (Method::POST, ["sessions", session, "close"]) => {
            let Ok(input) = serde_json::from_value::<RequestId>(value.clone()) else {
                return error(StatusCode::BAD_REQUEST, "bad_request");
            };
            close_session(hearth, &auth, session, input, value).await
        }
        _ => den_http::not_found(),
    }
}

struct Auth {
    owner: String,
    grants: u16,
    minimum: u64,
}

impl Auth {
    fn grant(&self, action: &str) -> bool {
        grant_bit(action).is_some_and(|grant| self.grants & grant != 0)
    }
}

const PREPARE: u16 = 1 << 0;
const START: u16 = 1 << 1;
const RETRY: u16 = 1 << 2;
const RENEW: u16 = 1 << 3;
const REPLACE: u16 = 1 << 4;
const SELECT_TRACKS: u16 = 1 << 5;
const CLOSE: u16 = 1 << 6;
const DELIVER_LAN: u16 = 1 << 7;
const DELIVER_REMOTE: u16 = 1 << 8;

fn grant_bit(action: &str) -> Option<u16> {
    Some(match action {
        "prepare" => PREPARE,
        "start" => START,
        "retry" => RETRY,
        "renew" => RENEW,
        "replace" => REPLACE,
        "select_tracks" => SELECT_TRACKS,
        "close" => CLOSE,
        "deliver_lan" => DELIVER_LAN,
        "deliver_remote" => DELIVER_REMOTE,
        _ => return None,
    })
}

fn authorize_headers(
    hearth: &Hearth,
    parts: &hyper::http::request::Parts,
    sources: Sources<'_>,
) -> Result<Auth, Box<Response<Body>>> {
    let contract = parts
        .headers
        .get("x-den-playback-sessions")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    let client = parts.headers.get("x-den-client").and_then(|value| value.to_str().ok());
    let version = parts
        .headers
        .get("x-den-client-version")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    let locale = parts.headers.get("x-den-interface-locale").and_then(|value| value.to_str().ok());
    let Some(client @ ("apple-tv" | "apple-mobile" | "web")) = client else {
        return Err(Box::new(error(StatusCode::BAD_REQUEST, "bad_request")));
    };
    if locale.is_none_or(|locale| !valid_locale(locale)) || version.is_none_or(|version| version == 0) {
        return Err(Box::new(error(StatusCode::BAD_REQUEST, "bad_request")));
    }
    let minimum = match client {
        "web" => 411,
        _ => 1533,
    };
    if contract != Some(1) || version.is_some_and(|version| version < minimum) {
        let action = if client == "web" { "reload" } else { "update_required" };
        let code =
            if contract == Some(1) { "minimum_client_version" } else { "playback_sessions_unsupported" };
        let spanish = locale.is_some_and(|locale| locale.split('-').next() == Some("es"));
        let display = match (client == "web", spanish) {
            (true, true) => "Recarga Den para continuar.",
            (true, false) => "Reload Den to continue.",
            (false, true) => "Actualiza Den para reproducir este título.",
            (false, false) => "Update Den to play this title.",
        };
        return Err(Box::new(reply(
            StatusCode::UPGRADE_REQUIRED,
            json!({"action":action,"displayText":display,"error":code,"minimumClientVersion":minimum,"playbackSessions":1,"v":1}),
        )));
    }
    let edge = trusted_edge(hearth, parts);
    if sources.guest && !edge {
        return Err(Box::new(den_http::not_found()));
    }
    let grants = match grants_for(&parts.headers, sources, edge) {
        Some(grants) => grants,
        None => return Err(Box::new(error(StatusCode::BAD_REQUEST, "bad_request"))),
    };
    let authority = if edge {
        let Some(authority) = parts
            .headers
            .get("x-den-owner")
            .and_then(|value| value.to_str().ok())
            .filter(|authority| valid_id(authority))
        else {
            return Err(Box::new(error(StatusCode::BAD_REQUEST, "bad_request")));
        };
        authority.to_owned()
    } else {
        owner_scope(hearth, parts)
    };
    let owner = authority_owner(&authority, sources.scope_config);
    Ok(Auth { owner, grants, minimum })
}

fn grants_for(headers: &hyper::HeaderMap, sources: Sources<'_>, edge: bool) -> Option<u16> {
    if edge {
        let issued = headers.get(GRANTS_HEADER)?.to_str().ok()?;
        let mut grants = 0;
        if issued.is_empty() {
            return Some(grants);
        }
        for action in issued.split(',') {
            let grant = grant_bit(action)?;
            if grants & grant != 0 {
                return None;
            }
            grants |= grant;
        }
        Some(grants)
    } else if !sources.guest {
        // Opening the admitted install is the local principal's authority. Remote callers instead arrive through
        // authenticated Edge context above and carry the exact grants Edge issued to that principal.
        Some(PREPARE | START | RETRY | RENEW | REPLACE | SELECT_TRACKS | CLOSE | DELIVER_LAN)
    } else {
        Some(0)
    }
}

fn authority_owner(authority: &str, scope: &str) -> String {
    format!("{authority}:playback:{:016x}", den_http::stable_hash(scope.as_bytes()))
}

pub(crate) fn request_owner(headers: &hyper::HeaderMap, config: &str) -> String {
    let authority = headers
        .get("x-den-owner")
        .and_then(|value| value.to_str().ok())
        .filter(|value| valid_id(value))
        .unwrap_or("local");
    authority_owner(authority, config)
}

pub(crate) fn addon_content_ref(playback: &super::Playback, content: AddonContent) -> String {
    use blake2::{Blake2s256, Digest};

    let bytes = serde_json::to_vec(&content).expect("addon content reference serializes");
    let mut digest = Blake2s256::new();
    digest.update(playback.source_key);
    digest.update(&bytes);
    let tag = digest.finalize();
    let reference =
        format!("content_addon_{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&tag[..16]));
    let now = Instant::now();
    let mut refs = playback.source_refs.lock().expect("addon source reference lock");
    refs.retain(|_, entry| now.duration_since(entry.touched) <= SOURCE_REF_FOR);
    let oldest = (refs.len() >= MAX_SOURCE_REFS && !refs.contains_key(&reference))
        .then(|| refs.iter().min_by_key(|(_, entry)| entry.touched).map(|(key, _)| key.clone()))
        .flatten();
    if let Some(oldest) = oldest {
        refs.remove(&oldest);
    }
    refs.insert(reference.clone(), SourceRef { content, touched: now });
    reference
}

fn addon_continuity_id(group: &str) -> String {
    use blake2::{Blake2s256, Digest};

    let digest = Blake2s256::digest(group.as_bytes());
    format!("continuity_addon_{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&digest[..16]))
}

fn open_addon_content_ref(
    playback: &super::Playback,
    owner: &str,
    config: &str,
    value: &str,
) -> Option<AddonContent> {
    value.strip_prefix("content_addon_")?;
    let mut refs = playback.source_refs.lock().ok()?;
    let entry = refs.get_mut(value)?;
    if entry.content.owner != owner || entry.content.scope != config {
        return None;
    }
    entry.touched = Instant::now();
    Some(entry.content.clone())
}

fn open_content(hearth: &Hearth, sources: Sources<'_>, owner: &str, value: &str) -> Option<Content> {
    if let Some((imdb, season, episode)) = sources
        .direct_config
        .and_then(|config| hearth.scout.as_ref().and_then(|scout| scout.open_content_ref(config, value)))
    {
        return Some(Content {
            imdb: Some(imdb),
            season,
            episode,
            managed_ref: None,
            addon: None,
            languages: LanguagePreferences::default(),
            receiver: None,
            start_at: None,
            playable: None,
            max_bitrate: None,
            delivery_mode: None,
            native_player: false,
        });
    }
    let addon = open_addon_content_ref(&hearth.playback, owner, sources.scope_config, value)?;
    Some(Content {
        imdb: None,
        season: None,
        episode: None,
        managed_ref: None,
        addon: Some(addon),
        languages: LanguagePreferences::default(),
        receiver: None,
        start_at: None,
        playable: None,
        max_bitrate: None,
        delivery_mode: None,
        native_player: false,
    })
}

async fn retain_managed_identity(
    hearth: &Hearth,
    content: Content,
    selection: &Selection,
    _context: &RunContext,
) -> Content {
    if !hearth.jobs.scheduler_active() {
        return content;
    }
    let Some(addon) = content.addon.clone() else { return content };
    let languages = content.languages.clone();
    let receiver = content.receiver;
    let start_at = content.start_at;
    let playable = content.playable.clone();
    let max_bitrate = content.max_bitrate;
    let delivery_mode = content.delivery_mode;
    let native_player = content.native_player;
    let unresolved = || Content {
        imdb: None,
        season: None,
        episode: None,
        managed_ref: None,
        addon: Some(addon.clone()),
        languages: languages.clone(),
        receiver,
        start_at,
        playable: playable.clone(),
        max_bitrate,
        delivery_mode,
        native_player,
    };
    let Some(source) = crate::read::resolve_playback_source(
        hearth,
        &addon.config,
        &addon,
        selection.source_option_id.as_deref(),
        #[cfg(test)]
        _context.reader.as_ref(),
    )
    .await
    else {
        return unresolved();
    };
    let Some(reference) = source.stream["denSource"]["contentRef"].as_str() else { return unresolved() };
    let Some((imdb, season, episode)) =
        hearth.scout.as_ref().and_then(|scout| scout.open_content_ref(&addon.config, reference))
    else {
        return unresolved();
    };
    Content {
        imdb: Some(imdb),
        season,
        episode,
        managed_ref: Some(reference.to_owned()),
        addon: Some(addon),
        languages,
        receiver,
        start_at,
        playable,
        max_bitrate,
        delivery_mode,
        native_player,
    }
}

fn claim_playback_job(
    hearth: &Hearth,
    sources: Sources<'_>,
    content_ref: &str,
    content: &Content,
    owner: &str,
) -> Option<String> {
    let (config, content_ref) = match (content.addon.as_ref(), content.managed_ref.as_deref()) {
        (Some(addon), Some(reference)) => (addon.config.as_str(), reference),
        _ => (sources.direct_config?, content_ref),
    };
    let durable_content = (content.imdb.clone()?, content.season, content.episode);
    hearth.jobs.claim_playback(config, content_ref, &durable_content, owner, now_ms() as i64)
}

async fn transfer_managed_ownership(
    hearth: &Hearth,
    sources: Sources<'_>,
    handle: &str,
    content: &Content,
) -> Option<String> {
    content.managed_ref.as_ref()?;
    let (old_job, owners) = {
        let state = hearth.playback.neutral.lock().await;
        let preparation = state.preparations.get(handle)?;
        let mut owners = Vec::new();
        if preparation.standalone_owner {
            owners.push(format!("preparation:{handle}"));
        }
        owners.extend(
            state
                .sessions
                .values()
                .filter(|session| !session.closed && session.preparation == handle)
                .map(|session| format!("session:{}", session.id)),
        );
        (preparation.job_id.clone(), owners)
    };
    let first = owners.first()?;
    let new_job = claim_playback_job(hearth, sources, "", content, first)?;
    for owner in owners.iter().skip(1) {
        hearth.jobs.add_playback_owner(&new_job, owner);
    }
    if new_job != old_job {
        for owner in &owners {
            hearth.jobs.release_playback_owner(&old_job, owner, now_ms() as i64);
        }
    }
    let mut state = hearth.playback.neutral.lock().await;
    let preparation = state.preparations.get_mut(handle)?;
    preparation.job_id.clone_from(&new_job);
    preparation.content = content.clone();
    Some(new_job)
}

fn valid_locale(locale: &str) -> bool {
    let mut parts = locale.split('-');
    let Some(language) = parts.next() else { return false };
    (2..=8).contains(&language.len())
        && language.bytes().all(|byte| byte.is_ascii_alphabetic())
        && parts.all(|part| {
            (1..=8).contains(&part.len()) && part.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
}

async fn prepare(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    parts: &hyper::http::request::Parts,
    auth: &Auth,
    input: PrepareRequest,
    raw: Value,
) -> Response<Body> {
    let languages = LanguagePreferences {
        audio: input.audio,
        subtitle_languages: input.subtitle_languages,
        original_language: input.original_language,
    };
    if !valid_language_preferences(&languages) || !valid_start_at(input.start_at) {
        return error(StatusCode::BAD_REQUEST, "bad_request");
    }
    let Some(mut content) = open_content(hearth, sources, &auth.owner, &input.content_ref) else {
        return unavailable("not_found", "source");
    };
    content.languages = languages;
    content.start_at = input.start_at;
    let op = match begin(hearth, auth, "prepare", &input.request_id, &raw).await {
        Ok(op) => op,
        Err(response) => return *response,
    };
    let _one = op.lock().await;
    if let Some(response) = replay(hearth, auth, "prepare", &input.request_id).await {
        if let Some(response) =
            recheck_accepted_preparation(hearth, sources, parts, auth, &input.request_id).await
        {
            return response;
        }
        return response;
    }
    let selection = input.selection;
    let context = RunContext::new(parts);
    let content = retain_managed_identity(hearth, content, &selection, &context).await;
    let handle = id("prep");
    let job_id =
        claim_playback_job(hearth, sources, &input.content_ref, &content, &format!("preparation:{handle}"))
            .unwrap_or_else(|| id("job"));
    let preparation = Preparation {
        owner: auth.owner.clone(),
        handle: handle.clone(),
        job_id: job_id.clone(),
        content: content.clone(),
        selection: selection.clone(),
        degraded: false,
        result: Prepared::Preparing { percent: Some(0) },
        attempt: 1,
        accepted_rechecks: 0,
        running: true,
        standalone_owner: true,
        session_owners: 0,
        closed: false,
        can_convert: can_convert(hearth, sources),
    };
    let mut state = hearth.playback.neutral.lock().await;
    state.preparations.insert(handle.clone(), preparation);
    complete(&mut state, auth, "prepare", &input.request_id, Outcome::Preparation(handle.clone()));
    let response = preparation_response(&state, auth, &handle);
    drop(state);

    let hearth = hearth.clone();
    let sources = OwnedSources::new(sources);
    let request_id = input.request_id;
    tokio::spawn(async move {
        let result =
            run(&hearth, sources.borrowed(), &context, &request_id, &content, &selection, None, None, false)
                .await;
        hearth.jobs.settle_playback(&job_id, durable_job_outcome(&result), now_ms() as i64);
        let degraded = result_degraded(&result);
        let mut state = hearth.playback.neutral.lock().await;
        let Some(preparation) = state.preparations.get_mut(&handle) else { return };
        if preparation.closed && preparation.session_owners == 0 {
            preparation.running = false;
            drop(state);
            end_underlying(&hearth, &result);
            return;
        }
        if matches!(preparation.result, Prepared::Preparing { .. }) && preparation.attempt == 1 {
            preparation.degraded = degraded;
            preparation.result = result;
        }
        preparation.running = false;
    });
    response
}

async fn recheck_accepted_preparation(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    parts: &hyper::http::request::Parts,
    auth: &Auth,
    request_id: &str,
) -> Option<Response<Body>> {
    let recheck = {
        let mut state = hearth.playback.neutral.lock().await;
        reserve_accepted_recheck(&mut state, auth, request_id)?
    };

    // A successful legacy response without delivery has no status URL. Recheck its idempotent facade once with the
    // same key, so this cannot duplicate a session/job: if it has become ready we retain that delivery; if it is
    // still only accepted, expose a retryable neutral failure rather than leaving the handle `preparing` forever.
    let context = RunContext::new(parts);
    let content = retain_managed_identity(hearth, recheck.content, &recheck.selection, &context).await;
    let job_id = match transfer_managed_ownership(hearth, sources, &recheck.handle, &content).await {
        Some(job_id) => Some(job_id),
        None => hearth
            .playback
            .neutral
            .lock()
            .await
            .preparations
            .get(&recheck.handle)
            .map(|preparation| preparation.job_id.clone()),
    };
    let result = accepted_recheck_result(
        run(hearth, sources, &context, request_id, &content, &recheck.selection, None, None, false).await,
    );
    if let Some(job_id) = job_id {
        hearth.jobs.settle_playback(&job_id, durable_job_outcome(&result), now_ms() as i64);
    }
    let degraded = result_degraded(&result);
    let mut state = hearth.playback.neutral.lock().await;
    let preparation = state.preparations.get_mut(&recheck.handle)?;
    preparation.running = false;
    if preparation.closed && preparation.session_owners == 0 {
        drop(state);
        end_underlying(hearth, &result);
        return Some(error(StatusCode::GONE, "preparation_closed"));
    }
    if preparation.attempt == recheck.attempt && matches!(preparation.result, Prepared::Preparing { .. }) {
        preparation.degraded = degraded;
        preparation.result = result;
    }
    Some(preparation_response(&state, auth, &recheck.handle))
}

struct AcceptedRecheck {
    handle: String,
    content: Content,
    selection: Selection,
    attempt: u64,
}

fn reserve_accepted_recheck(state: &mut State, auth: &Auth, request_id: &str) -> Option<AcceptedRecheck> {
    let handle = match state
        .mutations
        .get(&(auth.owner.clone(), "prepare".into(), request_id.into()))
        .and_then(|mutation| mutation.completed.as_ref())
    {
        Some(Outcome::Preparation(handle)) => handle.clone(),
        _ => return None,
    };
    let preparation = state.preparations.get_mut(&handle)?;
    if preparation.owner != auth.owner
        || preparation.closed
        || preparation.running
        || preparation.accepted_rechecks != 0
        || !matches!(preparation.result, Prepared::Preparing { .. })
    {
        return None;
    }
    preparation.accepted_rechecks = 1;
    preparation.running = true;
    Some(AcceptedRecheck {
        handle,
        content: preparation.content.clone(),
        selection: preparation.selection.clone(),
        attempt: preparation.attempt,
    })
}

fn accepted_recheck_result(result: Prepared) -> Prepared {
    if matches!(result, Prepared::Preparing { .. }) {
        Prepared::Failed(Failure {
            code: "temporarily_unavailable",
            scope: "source",
            display: "This source is still preparing.",
            retry_at: Some(now_ms()),
        })
    } else {
        result
    }
}

async fn start(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    parts: &hyper::http::request::Parts,
    auth: &Auth,
    input: StartRequest,
    raw: Value,
) -> Response<Body> {
    if !valid_id(&input.request_id)
        || !matches!(input.delivery.as_str(), "lan" | "remote")
        || !auth.grant("start")
        || !auth.grant(if input.delivery == "lan" { "deliver_lan" } else { "deliver_remote" })
    {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    let languages = LanguagePreferences {
        audio: input.audio,
        subtitle_languages: input.subtitle_languages,
        original_language: input.original_language,
    };
    let Some(parsed_delivery_mode) = DeliveryMode::parse(input.delivery_mode.as_deref()) else {
        return error(StatusCode::BAD_REQUEST, "bad_request");
    };
    if !valid_language_preferences(&languages)
        || !valid_start_at(input.start_at)
        || !valid_playable(input.playable.as_ref())
        || !valid_max_bitrate(input.max_bitrate)
    {
        return error(StatusCode::BAD_REQUEST, "bad_request");
    }
    let allow_convert = can_convert(hearth, sources);
    let requested_delivery_mode = match parsed_delivery_mode {
        Some(DeliveryMode::Converted) if !allow_convert => Some(DeliveryMode::Auto),
        other => other,
    };
    let receiver = Receiver::from_member(input.player.as_ref());
    let native_player = input.player.as_ref().and_then(Value::as_str) == Some("native");
    if input.continuity_id.as_deref().is_some_and(|id| !valid_id(id))
        || (input.preparation_handle.is_some() && (input.content_ref.is_some() || input.selection.is_some()))
        || (input.preparation_handle.is_none() && (input.content_ref.is_none() || input.selection.is_none()))
    {
        return error(StatusCode::BAD_REQUEST, "bad_request");
    }
    let op = match begin(hearth, auth, "start", &input.request_id, &raw).await {
        Ok(op) => op,
        Err(response) => return *response,
    };
    let _one = op.lock().await;
    if let Some(response) = replay(hearth, auth, "start", &input.request_id).await {
        return response;
    }

    let session_id = id("session");
    let (prep_handle, prep_job_id, owner_already_added) = if let Some(handle) =
        input.preparation_handle.as_deref()
    {
        let receiver_reprepare = {
            let mut state = hearth.playback.neutral.lock().await;
            let Some(prep) = state.preparations.get_mut(handle) else {
                return error(StatusCode::NOT_FOUND, "not_found");
            };
            if prep.owner != auth.owner || prep.closed {
                return error(StatusCode::GONE, "preparation_closed");
            }
            if receiver.is_some() && is_direct_native(&prep.result) {
                let mut content = prep.content.clone();
                content.receiver = receiver;
                if input.playable.is_some() {
                    content.playable = input.playable.clone();
                }
                if input.max_bitrate.is_some() {
                    content.max_bitrate = input.max_bitrate;
                }
                if requested_delivery_mode.is_some() {
                    content.delivery_mode = requested_delivery_mode;
                }
                Some((content, prep.selection.clone(), prep.job_id.clone()))
            } else {
                prep.session_owners += 1;
                None
            }
        };
        if let Some((content, selection, job_id)) = receiver_reprepare {
            // An AirPlay/Cast receiver cannot play a raw MKV/MP4 direct-native preparation; re-run
            // with receiver intent so it receives an HLS delivery while leaving the original prep intact.
            let context = RunContext::new(parts);
            let result = Box::pin(run_accepted_attempt(
                hearth,
                sources,
                &context,
                &input.request_id,
                &content,
                &selection,
                None,
                Some(input.delivery.as_str()),
                false,
            ))
            .await;
            hearth.jobs.settle_playback(&job_id, durable_job_outcome(&result), now_ms() as i64);
            let new_handle = id("prep");
            let mut stored_content = content;
            if stored_content.delivery_mode == Some(DeliveryMode::Direct) {
                stored_content.delivery_mode = None;
            }
            let prep = Preparation {
                owner: auth.owner.clone(),
                handle: new_handle.clone(),
                job_id: job_id.clone(),
                content: stored_content,
                selection,
                degraded: result_degraded(&result),
                result,
                attempt: 1,
                accepted_rechecks: 0,
                running: false,
                standalone_owner: false,
                session_owners: 1,
                closed: false,
                can_convert: allow_convert,
            };
            hearth.playback.neutral.lock().await.preparations.insert(new_handle.clone(), prep);
            (new_handle, job_id, false)
        } else {
            let job_id = hearth
                .playback
                .neutral
                .lock()
                .await
                .preparations
                .get(handle)
                .expect("preparation checked above")
                .job_id
                .clone();
            (handle.to_string(), job_id, false)
        }
    } else {
        let (Some(content_ref), Some(selection)) = (input.content_ref.as_deref(), input.selection.as_ref())
        else {
            return error(StatusCode::BAD_REQUEST, "bad_request");
        };
        if !valid_selection(selection) {
            return error(StatusCode::BAD_REQUEST, "bad_request");
        }
        let Some(mut content) = open_content(hearth, sources, &auth.owner, content_ref) else {
            return unavailable("not_found", "source");
        };
        content.languages = languages;
        content.receiver = receiver;
        content.start_at = input.start_at;
        content.playable = input.playable;
        content.max_bitrate = input.max_bitrate;
        content.delivery_mode = requested_delivery_mode;
        content.native_player = native_player;
        let context = RunContext::new(parts);
        let content = retain_managed_identity(hearth, content, selection, &context).await;
        let job_id =
            claim_playback_job(hearth, sources, content_ref, &content, &format!("session:{session_id}"))
                .unwrap_or_else(|| id("job"));
        let result = run_accepted_attempt(
            hearth,
            sources,
            &context,
            &input.request_id,
            &content,
            selection,
            None,
            Some(input.delivery.as_str()),
            false,
        )
        .await;
        hearth.jobs.settle_playback(&job_id, durable_job_outcome(&result), now_ms() as i64);
        let handle = id("prep");
        let mut stored_content = content;
        if stored_content.delivery_mode == Some(DeliveryMode::Direct) {
            stored_content.delivery_mode = None;
        }
        let prep = Preparation {
            owner: auth.owner.clone(),
            handle: handle.clone(),
            job_id: job_id.clone(),
            content: stored_content,
            selection: selection.clone(),
            degraded: result_degraded(&result),
            result,
            attempt: 1,
            accepted_rechecks: 0,
            running: false,
            standalone_owner: false,
            session_owners: 1,
            closed: false,
            can_convert: allow_convert,
        };
        hearth.playback.neutral.lock().await.preparations.insert(handle.clone(), prep);
        (handle, job_id, true)
    };

    if !owner_already_added {
        hearth.jobs.add_playback_owner(&prep_job_id, &format!("session:{session_id}"));
    }

    let source_continuity = {
        let state = hearth.playback.neutral.lock().await;
        state.preparations.get(&prep_handle).and_then(|prep| match &prep.result {
            Prepared::Ready(value) => value["_neutralBingeGroup"].as_str().map(addon_continuity_id),
            _ => None,
        })
    };
    let session = Session {
        owner: auth.owner.clone(),
        id: session_id.clone(),
        preparation: prep_handle.clone(),
        continuity_id: input.continuity_id.or(source_continuity).unwrap_or_else(|| id("continuity")),
        receipt_id: parts
            .headers
            .get("x-den-receipt-id")
            .and_then(|value| value.to_str().ok())
            .filter(|id| valid_id(id))
            .map(str::to_owned)
            .unwrap_or_else(|| id("receipt")),
        delivery: input.delivery,
        requested_audio: "automatic".into(),
        requested_subtitle: "off".into(),
        receiver,
        closed: false,
    };
    let mut state = hearth.playback.neutral.lock().await;
    state.sessions.insert(session_id.clone(), session);
    complete(&mut state, auth, "start", &input.request_id, Outcome::Session(session_id.clone()));
    session_response(&state, auth, &session_id)
}

async fn retry_preparation(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    parts: &hyper::http::request::Parts,
    auth: &Auth,
    handle: &str,
    input: RequestId,
    raw: Value,
) -> Response<Body> {
    if !auth.grant("retry") || !valid_id(&input.request_id) {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    let op = match begin(hearth, auth, "preparation_retry", &input.request_id, &raw).await {
        Ok(op) => op,
        Err(response) => return *response,
    };
    let _one = op.lock().await;
    if let Some(response) = replay(hearth, auth, "preparation_retry", &input.request_id).await {
        return response;
    }
    let (prep, too_early) = {
        let state = hearth.playback.neutral.lock().await;
        let Some(prep) = state.preparations.get(handle) else {
            return error(StatusCode::NOT_FOUND, "not_found");
        };
        if prep.owner != auth.owner || prep.closed {
            return error(StatusCode::GONE, "preparation_closed");
        }
        let too_early = failure_of(&prep.result)
            .and_then(|failure| failure.retry_at)
            .filter(|retry_at| now_ms() < *retry_at);
        if failure_of(&prep.result).is_none() {
            return error(StatusCode::CONFLICT, "retry_not_available");
        }
        (prep.clone(), too_early)
    };
    if let Some(retry_at) = too_early {
        let value = json!({"error":"retry_too_early","retryAt":retry_at,"v":1});
        let mut state = hearth.playback.neutral.lock().await;
        complete(
            &mut state,
            auth,
            "preparation_retry",
            &input.request_id,
            Outcome::Value(StatusCode::CONFLICT, value.clone()),
        );
        return reply(StatusCode::CONFLICT, value);
    }
    let context = RunContext::new(parts);
    let content = retain_managed_identity(hearth, prep.content.clone(), &prep.selection, &context).await;
    let job_id = transfer_managed_ownership(hearth, sources, handle, &content)
        .await
        .unwrap_or_else(|| prep.job_id.clone());
    let result = run_accepted_attempt(
        hearth,
        sources,
        &context,
        &input.request_id,
        &content,
        &prep.selection,
        None,
        None,
        false,
    )
    .await;
    hearth.jobs.settle_playback(&job_id, durable_job_outcome(&result), now_ms() as i64);
    let mut state = hearth.playback.neutral.lock().await;
    let prep = state.preparations.get_mut(handle).expect("preparation retained while its operation runs");
    prep.content = content;
    prep.degraded = result_degraded(&result);
    prep.result = result;
    prep.attempt += 1;
    complete(&mut state, auth, "preparation_retry", &input.request_id, Outcome::Preparation(handle.into()));
    preparation_response(&state, auth, handle)
}

async fn retry_session(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    parts: &hyper::http::request::Parts,
    auth: &Auth,
    session_id: &str,
    input: RequestId,
    raw: Value,
) -> Response<Body> {
    if !auth.grant("retry") || !valid_id(&input.request_id) {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    let op = match begin(hearth, auth, "session_retry", &input.request_id, &raw).await {
        Ok(op) => op,
        Err(response) => return *response,
    };
    let _one = op.lock().await;
    if let Some(response) = replay(hearth, auth, "session_retry", &input.request_id).await {
        return response;
    }
    let (session, prep) = match owned_session_and_preparation(hearth, auth, session_id).await {
        Ok(value) => value,
        Err(response) => return *response,
    };
    if let Some(retry_at) =
        failure_of(&prep.result).and_then(|failure| failure.retry_at).filter(|retry_at| now_ms() < *retry_at)
    {
        let value = json!({"error":"retry_too_early","retryAt":retry_at,"v":1});
        let mut state = hearth.playback.neutral.lock().await;
        complete(
            &mut state,
            auth,
            "session_retry",
            &input.request_id,
            Outcome::Value(StatusCode::CONFLICT, value.clone()),
        );
        return reply(StatusCode::CONFLICT, value);
    }
    if failure_of(&prep.result).is_none() {
        return error(StatusCode::CONFLICT, "retry_not_available");
    }
    let context = RunContext::new(parts);
    let content =
        retain_managed_identity(hearth, session_content(&prep, &session), &prep.selection, &context).await;
    let job_id = transfer_managed_ownership(hearth, sources, &session.preparation, &content)
        .await
        .unwrap_or_else(|| prep.job_id.clone());
    let result = run_accepted_attempt(
        hearth,
        sources,
        &context,
        &input.request_id,
        &content,
        &prep.selection,
        underlying_sid(&prep.result).as_deref(),
        Some(session.delivery.as_str()),
        false,
    )
    .await;
    hearth.jobs.settle_playback(&job_id, durable_job_outcome(&result), now_ms() as i64);
    let mut state = hearth.playback.neutral.lock().await;
    let current = state.preparations.get_mut(&session.preparation).expect("session owns its preparation");
    current.content = content;
    current.degraded = result_degraded(&result);
    current.result = result;
    current.attempt += 1;
    complete(&mut state, auth, "session_retry", &input.request_id, Outcome::Session(session_id.into()));
    session_response(&state, auth, session_id)
}

async fn renew(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    parts: &hyper::http::request::Parts,
    auth: &Auth,
    session_id: &str,
    input: RenewRequest,
    raw: Value,
) -> Response<Body> {
    if !auth.grant("renew") || !valid_id(&input.request_id) {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    if !valid_start_at(input.start_at) {
        return error(StatusCode::BAD_REQUEST, "bad_request");
    }
    let op = match begin(hearth, auth, "renew", &input.request_id, &raw).await {
        Ok(op) => op,
        Err(response) => return *response,
    };
    let _one = op.lock().await;
    if let Some(response) = replay(hearth, auth, "renew", &input.request_id).await {
        return response;
    }
    let (session, prep) = match owned_session_and_preparation(hearth, auth, session_id).await {
        Ok(value) => value,
        Err(response) => return *response,
    };
    if !matches!(prep.result, Prepared::Ready(_)) {
        return error(StatusCode::CONFLICT, "renew_not_available");
    }
    let context = RunContext::new(parts);
    let mut base_content = session_content(&prep, &session);
    base_content.start_at = input.start_at;
    let content = retain_managed_identity(hearth, base_content, &prep.selection, &context).await;
    let job_id = transfer_managed_ownership(hearth, sources, &session.preparation, &content)
        .await
        .unwrap_or_else(|| prep.job_id.clone());
    let result = run_accepted_attempt(
        hearth,
        sources,
        &context,
        &input.request_id,
        &content,
        &prep.selection,
        underlying_sid(&prep.result).as_deref(),
        Some(session.delivery.as_str()),
        true,
    )
    .await;
    hearth.jobs.settle_playback(&job_id, durable_job_outcome(&result), now_ms() as i64);
    let end_old = (underlying_sid(&prep.result).is_some() && underlying_sid(&result).is_none())
        .then(|| prep.result.clone());
    let mut state = hearth.playback.neutral.lock().await;
    let current = state.preparations.get_mut(&session.preparation).expect("session owns its preparation");
    current.content = content;
    current.degraded = result_degraded(&result);
    current.result = result;
    complete(&mut state, auth, "renew", &input.request_id, Outcome::Session(session_id.into()));
    let response = session_response(&state, auth, session_id);
    drop(state);
    if let Some(old) = end_old {
        end_underlying(hearth, &old);
    }
    response
}

async fn replace(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    parts: &hyper::http::request::Parts,
    auth: &Auth,
    session_id: &str,
    input: ReplaceRequest,
    raw: Value,
) -> Response<Body> {
    if !auth.grant("replace")
        || !matches!(input.delivery.as_str(), "lan" | "remote")
        || !auth.grant(if input.delivery == "lan" { "deliver_lan" } else { "deliver_remote" })
        || !valid_selection(&input.selection)
        || !valid_id(&input.request_id)
    {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    let languages = LanguagePreferences {
        audio: input.audio,
        subtitle_languages: input.subtitle_languages,
        original_language: input.original_language,
    };
    let Some(parsed_delivery_mode) = DeliveryMode::parse(input.delivery_mode.as_deref()) else {
        return error(StatusCode::BAD_REQUEST, "bad_request");
    };
    if !valid_language_preferences(&languages)
        || !valid_start_at(input.start_at)
        || !valid_playable(input.playable.as_ref())
        || !valid_max_bitrate(input.max_bitrate)
    {
        return error(StatusCode::BAD_REQUEST, "bad_request");
    }
    let allow_convert = can_convert(hearth, sources);
    let requested_delivery_mode = match parsed_delivery_mode {
        Some(DeliveryMode::Converted) if !allow_convert => Some(DeliveryMode::Auto),
        other => other,
    };
    let op = match begin(hearth, auth, "replace", &input.request_id, &raw).await {
        Ok(op) => op,
        Err(response) => return *response,
    };
    let _one = op.lock().await;
    if let Some(response) = replay(hearth, auth, "replace", &input.request_id).await {
        return response;
    }
    let (session, old) = match owned_session_and_preparation(hearth, auth, session_id).await {
        Ok(value) => value,
        Err(response) => return *response,
    };
    if !matches!(old.result, Prepared::Ready(_))
        && failure_of(&old.result).is_none_or(|failure| failure.scope != "source")
    {
        return error(StatusCode::CONFLICT, "replace_not_available");
    }
    let context = RunContext::new(parts);
    let receiver = Receiver::from_member(input.player.as_ref()).or(session.receiver);
    let mut base_content = old.content.clone();
    base_content.languages.merge_from(languages);
    base_content.receiver = receiver;
    if let Some(player) = input.player.as_ref().and_then(Value::as_str) {
        base_content.native_player = player == "native";
    }
    if input.playable.is_some() {
        base_content.playable = input.playable;
    }
    if input.max_bitrate.is_some() {
        base_content.max_bitrate = input.max_bitrate;
    }
    if requested_delivery_mode.is_some() {
        base_content.delivery_mode = requested_delivery_mode;
    }
    base_content.start_at = if input.start_at.is_some() {
        input.start_at
    } else if matches!(old.result, Prepared::Ready(_)) {
        None
    } else {
        old.content.start_at
    };
    let content = retain_managed_identity(hearth, base_content, &input.selection, &context).await;
    let claimed = content
        .managed_ref
        .as_ref()
        .and_then(|_| claim_playback_job(hearth, sources, "", &content, &format!("session:{session_id}")));
    if content.managed_ref.is_some() && claimed.is_none() {
        let mut state = hearth.playback.neutral.lock().await;
        complete(&mut state, auth, "replace", &input.request_id, Outcome::Session(session_id.into()));
        return session_response(&state, auth, session_id);
    }
    let job_id = claimed.unwrap_or_else(|| old.job_id.clone());
    let direct_adoption = old.content.managed_ref.is_some() && content.managed_ref.is_none();
    let result = run(
        hearth,
        sources,
        &context,
        &input.request_id,
        &content,
        &input.selection,
        underlying_sid(&old.result).as_deref(),
        Some(input.delivery.as_str()),
        false,
    )
    .await;
    if !matches!(result, Prepared::Ready(_) | Prepared::External(_)) {
        if job_id != old.job_id {
            hearth.jobs.settle_playback(&job_id, durable_job_outcome(&result), now_ms() as i64);
            hearth.jobs.release_playback_owner(&job_id, &format!("session:{session_id}"), now_ms() as i64);
        }
        let mut state = hearth.playback.neutral.lock().await;
        complete(&mut state, auth, "replace", &input.request_id, Outcome::Session(session_id.into()));
        return session_response(&state, auth, session_id);
    }
    hearth.jobs.settle_playback(&job_id, durable_job_outcome(&result), now_ms() as i64);
    let end_old_remux =
        direct_adoption || (underlying_sid(&old.result).is_some() && underlying_sid(&result).is_none());
    let mut stored_content = content;
    if stored_content.delivery_mode == Some(DeliveryMode::Direct) {
        stored_content.delivery_mode = None;
    }
    let new = Preparation {
        owner: auth.owner.clone(),
        handle: id("prep"),
        job_id: job_id.clone(),
        content: stored_content,
        selection: input.selection,
        degraded: result_degraded(&result),
        result,
        attempt: 1,
        accepted_rechecks: 0,
        running: false,
        standalone_owner: false,
        session_owners: 1,
        closed: false,
        can_convert: allow_convert,
    };
    let new_handle = new.handle.clone();
    let mut state = hearth.playback.neutral.lock().await;
    let end_old = state.preparations.get_mut(&session.preparation).and_then(|old| {
        old.session_owners = old.session_owners.saturating_sub(1);
        (end_old_remux && !old.standalone_owner && old.session_owners == 0).then(|| old.result.clone())
    });
    state.preparations.insert(new_handle.clone(), new);
    let current = state.sessions.get_mut(session_id).expect("session retained while replacement runs");
    current.preparation = new_handle;
    current.delivery = input.delivery;
    current.receiver = receiver;
    complete(&mut state, auth, "replace", &input.request_id, Outcome::Session(session_id.into()));
    let response = session_response(&state, auth, session_id);
    drop(state);
    if let Some(old) = end_old {
        end_underlying(hearth, &old);
    }
    if job_id != old.job_id {
        hearth.jobs.release_playback_owner(&old.job_id, &format!("session:{session_id}"), now_ms() as i64);
    }
    response
}

async fn tracks(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    parts: &hyper::http::request::Parts,
    auth: &Auth,
    session_id: &str,
    input: TrackRequest,
    raw: Value,
) -> Response<Body> {
    if !auth.grant("select_tracks") || !valid_id(&input.request_id) {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    if !valid_start_at(input.start_at) {
        return error(StatusCode::BAD_REQUEST, "bad_request");
    }
    let op = match begin(hearth, auth, "tracks", &input.request_id, &raw).await {
        Ok(op) => op,
        Err(response) => return *response,
    };
    let _one = op.lock().await;
    if let Some(response) = replay(hearth, auth, "tracks", &input.request_id).await {
        return response;
    }
    let (session, prep) = match owned_session_and_preparation(hearth, auth, session_id).await {
        Ok(value) => value,
        Err(response) => return *response,
    };
    if !matches!(prep.result, Prepared::Ready(_)) || is_direct_native(&prep.result) {
        return error(StatusCode::CONFLICT, "tracks_not_available");
    }
    let audio = input.audio.as_deref().unwrap_or(&session.requested_audio);
    let subtitle = input.subtitle.as_deref().unwrap_or(&session.requested_subtitle);
    if !track_exists(&prep.result, "audio", audio) || !track_exists(&prep.result, "subtitle", subtitle) {
        return error(StatusCode::BAD_REQUEST, "bad_request");
    }
    let audio_changed = audio_selection_changed(&prep.result, &session, audio);
    let subtitle_changed = subtitle != session.requested_subtitle;
    let managed = underlying_sid(&prep.result).is_none();
    if audio_changed || (subtitle_changed && managed) {
        let context = RunContext::new(parts);
        let mut base_content = session_content(&prep, &session);
        base_content.start_at = input.start_at;
        let content = retain_managed_identity(hearth, base_content, &prep.selection, &context).await;
        let job_id = transfer_managed_ownership(hearth, sources, &session.preparation, &content)
            .await
            .unwrap_or_else(|| prep.job_id.clone());
        let mut execution = prep.clone();
        execution.content = content.clone();
        execution.job_id = job_id.clone();
        let audio_index = track_index(&prep.result, "audio", audio).and_then(|index| index.try_into().ok());
        let subtitle_index = track_index(&prep.result, "subtitle", subtitle);
        let result = run_with_tracks(
            hearth,
            sources,
            &context,
            &input.request_id,
            &execution,
            TrackChange {
                audio: audio_index,
                subtitle: subtitle_index,
                replaces: underlying_sid(&prep.result).as_deref(),
                filename: release_filename_of(&prep.result),
            },
        )
        .await;
        hearth.jobs.settle_playback(&job_id, durable_job_outcome(&result), now_ms() as i64);
        if matches!(result, Prepared::Ready(_)) {
            let mut state = hearth.playback.neutral.lock().await;
            let current =
                state.preparations.get_mut(&session.preparation).expect("session owns its preparation");
            current.content = content;
            current.degraded = result_degraded(&result);
            current.result = result;
        } else {
            let mut state = hearth.playback.neutral.lock().await;
            complete(&mut state, auth, "tracks", &input.request_id, Outcome::Session(session_id.into()));
            return session_response(&state, auth, session_id);
        }
    }
    let mut state = hearth.playback.neutral.lock().await;
    let current = state.sessions.get_mut(session_id).expect("session retained while tracks change");
    current.requested_audio = audio.to_string();
    current.requested_subtitle = subtitle.to_string();
    complete(&mut state, auth, "tracks", &input.request_id, Outcome::Session(session_id.into()));
    session_response(&state, auth, session_id)
}

async fn heartbeat(hearth: &Arc<Hearth>, auth: &Auth, session_id: &str) -> Response<Body> {
    if !auth.grant("start") && !auth.grant("renew") {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    let (_session, prep) = match owned_session_and_preparation(hearth, auth, session_id).await {
        Ok(value) => value,
        Err(response) => return *response,
    };
    let Some(url) = heartbeat_url_of(&prep.result) else {
        return reply(StatusCode::OK, json!({"alive":true,"v":1}));
    };
    let Some(remux) = hearth.remux.clone() else {
        return reply(StatusCode::OK, json!({"alive":true,"v":1}));
    };
    let Ok(request) = Request::builder().method(Method::POST).uri(&url).body(http_body_util::Empty::new())
    else {
        return error(StatusCode::BAD_GATEWAY, "temporarily_unavailable");
    };
    let response = den_remux::handle_request(remux, request).await;
    if response.status().is_success() {
        reply(StatusCode::OK, json!({"alive":true,"v":1}))
    } else if matches!(response.status(), StatusCode::GONE | StatusCode::NOT_FOUND) {
        error(StatusCode::GONE, "session_expired")
    } else {
        error(StatusCode::BAD_GATEWAY, "temporarily_unavailable")
    }
}

async fn close_preparation(
    hearth: &Arc<Hearth>,
    auth: &Auth,
    handle: &str,
    input: RequestId,
    raw: Value,
) -> Response<Body> {
    if !auth.grant("close") || !valid_id(&input.request_id) {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    let op = match begin(hearth, auth, "close_preparation", &input.request_id, &raw).await {
        Ok(op) => op,
        Err(response) => return *response,
    };
    let _one = op.lock().await;
    if let Some(response) = replay(hearth, auth, "close_preparation", &input.request_id).await {
        return response;
    }
    let mut state = hearth.playback.neutral.lock().await;
    let Some(prep) = state.preparations.get_mut(handle) else {
        return error(StatusCode::NOT_FOUND, "not_found");
    };
    if prep.owner != auth.owner {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    if prep.closed {
        return error(StatusCode::GONE, "preparation_closed");
    }
    prep.closed = true;
    prep.standalone_owner = false;
    if prep.session_owners == 0 {
        end_underlying(hearth, &prep.result);
    }
    let value = json!({"closed":true,"preparationHandle":handle,"v":1});
    let job_id = prep.job_id.clone();
    complete(
        &mut state,
        auth,
        "close_preparation",
        &input.request_id,
        Outcome::Value(StatusCode::OK, value.clone()),
    );
    drop(state);
    hearth.jobs.release_playback_owner(&job_id, &format!("preparation:{handle}"), now_ms() as i64);
    reply(StatusCode::OK, value)
}

async fn close_session(
    hearth: &Arc<Hearth>,
    auth: &Auth,
    session_id: &str,
    input: RequestId,
    raw: Value,
) -> Response<Body> {
    if !auth.grant("close") || !valid_id(&input.request_id) {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    let op = match begin(hearth, auth, "close_session", &input.request_id, &raw).await {
        Ok(op) => op,
        Err(response) => return *response,
    };
    let _one = op.lock().await;
    if let Some(response) = replay(hearth, auth, "close_session", &input.request_id).await {
        return response;
    }
    let mut state = hearth.playback.neutral.lock().await;
    let Some(session) = state.sessions.get_mut(session_id) else {
        return error(StatusCode::NOT_FOUND, "not_found");
    };
    if session.owner != auth.owner {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    if session.closed {
        return error(StatusCode::GONE, "session_closed");
    }
    let prep_handle = session.preparation.clone();
    session.closed = true;
    let job_id = state.preparations.get(&prep_handle).map(|preparation| preparation.job_id.clone());
    if let Some(prep) = state.preparations.get_mut(&prep_handle) {
        prep.session_owners = prep.session_owners.saturating_sub(1);
        if !prep.standalone_owner && prep.session_owners == 0 {
            end_underlying(hearth, &prep.result);
        }
    }
    let value = json!({"closed":true,"sessionId":session_id,"v":1});
    complete(
        &mut state,
        auth,
        "close_session",
        &input.request_id,
        Outcome::Value(StatusCode::OK, value.clone()),
    );
    drop(state);
    if let Some(job_id) = job_id {
        hearth.jobs.release_playback_owner(&job_id, &format!("session:{session_id}"), now_ms() as i64);
    }
    reply(StatusCode::OK, value)
}

#[allow(clippy::too_many_arguments)]
async fn run(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    context: &RunContext,
    request_id: &str,
    content: &Content,
    selection: &Selection,
    replaces: Option<&str>,
    delivery: Option<&str>,
    fresh: bool,
) -> Prepared {
    Box::pin(run_inner(
        hearth,
        sources,
        context,
        RunOptions {
            request_id,
            content,
            selection,
            replaces,
            audio_track: None,
            subtitle_track: None,
            pinned_filename: None,
            delivery,
            fresh,
            allow_direct_native: true,
        },
    ))
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_accepted_attempt(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    context: &RunContext,
    request_id: &str,
    content: &Content,
    selection: &Selection,
    replaces: Option<&str>,
    delivery: Option<&str>,
    fresh: bool,
) -> Prepared {
    let result =
        run(hearth, sources, context, request_id, content, selection, replaces, delivery, fresh).await;
    if !matches!(result, Prepared::Preparing { .. }) {
        return result;
    }

    // The legacy facade has no status URL. Its idempotency key is the only safe way to recheck an accepted
    // operation without creating another job or session. Bound that recheck to one call; a second accepted answer
    // becomes an immediately retryable neutral failure instead of leaving this attempt permanently preparing.
    accepted_recheck_result(
        run(hearth, sources, context, request_id, content, selection, replaces, delivery, false).await,
    )
}

struct TrackChange<'a> {
    audio: Option<u64>,
    subtitle: Option<i64>,
    replaces: Option<&'a str>,
    filename: Option<&'a str>,
}

async fn run_with_tracks(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    context: &RunContext,
    request_id: &str,
    prep: &Preparation,
    change: TrackChange<'_>,
) -> Prepared {
    run_inner(
        hearth,
        sources,
        context,
        RunOptions {
            request_id,
            content: &prep.content,
            selection: &prep.selection,
            replaces: change.replaces,
            audio_track: change.audio,
            subtitle_track: change.subtitle,
            pinned_filename: change.filename,
            delivery: None,
            fresh: false,
            allow_direct_native: false,
        },
    )
    .await
}

struct RunOptions<'a> {
    request_id: &'a str,
    content: &'a Content,
    selection: &'a Selection,
    replaces: Option<&'a str>,
    audio_track: Option<u64>,
    subtitle_track: Option<i64>,
    pinned_filename: Option<&'a str>,
    delivery: Option<&'a str>,
    fresh: bool,
    allow_direct_native: bool,
}

async fn run_inner(
    hearth: &Arc<Hearth>,
    sources: Sources<'_>,
    context: &RunContext,
    options: RunOptions<'_>,
) -> Prepared {
    let RunOptions {
        request_id,
        content,
        selection,
        replaces,
        audio_track,
        subtitle_track,
        pinned_filename,
        delivery,
        fresh,
        allow_direct_native,
    } = options;
    let resolved;
    let content = if let Some(addon) = content.addon.as_ref() {
        let source = crate::read::resolve_playback_source(
            hearth,
            &addon.config,
            addon,
            selection.source_option_id.as_deref(),
            #[cfg(test)]
            context.reader.as_ref(),
        )
        .await;
        let Some(source) = source else {
            return unavailable_result("not_found", "This source is no longer available.");
        };
        if let Some(reference) = source.stream["denSource"]["contentRef"].as_str() {
            let Some((imdb, season, episode)) =
                hearth.scout.as_ref().and_then(|scout| scout.open_content_ref(&addon.config, reference))
            else {
                return unavailable_result("not_found", "This managed source is no longer available.");
            };
            if hearth.jobs.scheduler_active()
                && (content.imdb.as_deref() != Some(imdb.as_str())
                    || content.season != season
                    || content.episode != episode
                    || content.managed_ref.is_none())
            {
                return unavailable_result("not_found", "This managed source is no longer available.");
            }
            resolved = Content {
                imdb: Some(imdb),
                season,
                episode,
                managed_ref: None,
                addon: None,
                languages: content.languages.clone(),
                receiver: content.receiver,
                start_at: content.start_at,
                playable: content.playable.clone(),
                max_bitrate: content.max_bitrate,
                delivery_mode: content.delivery_mode,
                native_player: content.native_player,
            };
            &resolved
        } else {
            return addon_prepared(hearth, source);
        }
    } else {
        content
    };
    let Some(imdb) = content.imdb.as_deref() else {
        return unavailable_result("not_found", "This source is unavailable.");
    };
    let allow_convert = can_convert(hearth, sources);
    if allow_direct_native
        && audio_track.is_none()
        && subtitle_track.is_none()
        && content.receiver.is_none()
        && content.delivery_mode != Some(DeliveryMode::Converted)
        && supports_direct_native(&context.headers)
    {
        if let (Some(direct_config), Some(scout)) = (sources.direct_config, hearth.scout.as_ref()) {
            let delivery_kind = delivery.unwrap_or("remote");
            let request = den_scout::direct_native::DirectNativeRequest {
                imdb: imdb.to_owned(),
                season: content.season,
                episode: content.episode,
                source_option_id: (selection.mode == "explicit")
                    .then(|| selection.source_option_id.clone())
                    .flatten(),
                audio: content.languages.audio.clone().unwrap_or_default(),
                delivery: delivery_kind.to_owned(),
                fresh,
            };
            let outcome = scout.direct_native(direct_config, &request).await;
            let guest_has_host_fallback = sources.guest && sources.remux_scout.is_some();
            if let Some(direct) = direct_native_prepared(outcome) {
                let is_failure = matches!(direct, Prepared::Failed(_) | Prepared::Unavailable(_));
                if !(is_failure && guest_has_host_fallback) {
                    let client =
                        context.headers.get("x-den-client").and_then(|v| v.to_str().ok()).unwrap_or("apple");
                    eprintln!(
                        "playback route: native direct file client={client} delivery={delivery_kind} fresh={fresh} outcome={}",
                        direct_outcome_label(&direct)
                    );
                    return direct;
                }
            }
            let client = context.headers.get("x-den-client").and_then(|v| v.to_str().ok()).unwrap_or("apple");
            eprintln!(
                "playback route: native direct file fallback=remux client={client} delivery={delivery_kind}"
            );
        }
    }
    let effective_replaces =
        if content.delivery_mode == Some(DeliveryMode::Direct) { None } else { replaces };
    let mut body = legacy_playback_body(
        &context.headers,
        imdb,
        content,
        selection,
        effective_replaces,
        audio_track,
        subtitle_track,
        sources.remux_subtitles.is_some(),
        allow_convert,
    );
    pin_release_filename(&mut body, selection, pinned_filename);
    let bytes = Bytes::from(serde_json::to_vec(&body).expect("legacy playback request serializes"));
    let mut request =
        Request::builder().method(Method::POST).uri("/playback").body(Full::new(bytes)).unwrap();
    *request.headers_mut() = context.headers.clone();
    request.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    request.headers_mut().remove(CONTENT_LENGTH);
    let key = format!("n-{:016x}", den_http::stable_hash(request_id.as_bytes()));
    request.headers_mut().insert("idempotency-key", key.parse().expect("short idempotency key"));
    if let Some(peer) = context.peer {
        request.extensions_mut().insert(peer);
    }
    let response = super::handle_with_sources(
        hearth,
        sources.direct_config,
        sources.scope_config,
        sources.remux_scout,
        sources.remux_subtitles,
        request,
    )
    .await;
    let saved = snapshot(response).await;
    prepared(saved)
}

#[allow(clippy::too_many_arguments)]
fn legacy_playback_body(
    headers: &hyper::HeaderMap,
    imdb: &str,
    content: &Content,
    selection: &Selection,
    replaces: Option<&str>,
    audio_track: Option<u64>,
    subtitle_track: Option<i64>,
    has_subtitles: bool,
    allow_convert: bool,
) -> Value {
    let mut body = json!({"imdb": imdb});
    if let Some(season) = content.season {
        body["season"] = json!(season);
    }
    if let Some(episode) = content.episode {
        body["episode"] = json!(episode);
    }
    if selection.mode == "explicit" {
        body["sourceOptionId"] = json!(selection.source_option_id);
    }
    if let Some(replaces) = replaces {
        body["replaces"] = json!(replaces);
    }
    if let Some(audio_track) = audio_track {
        body["audioTrack"] = json!(audio_track);
    }
    if let Some(subtitle_track) = subtitle_track {
        body["subtitleTrack"] = json!(subtitle_track);
    }
    if let Some(start_at) = content.start_at.filter(|seconds| seconds.is_finite() && *seconds > 0.0) {
        body["startAt"] = json!(start_at);
    }
    if let Some(max_bitrate) = content.max_bitrate.filter(|rate| *rate > 0) {
        body["maxBitrate"] = json!(max_bitrate);
    }
    match content.delivery_mode {
        Some(DeliveryMode::Converted) if allow_convert => {
            body["directFailed"] = json!(true);
        }
        Some(DeliveryMode::Direct) => {
            body["directOnly"] = json!(true);
        }
        _ => {}
    }
    if let Some(audio) = content.languages.audio.as_ref() {
        let filtered: Vec<&str> = audio.iter().map(String::as_str).filter(|tag| !tag.is_empty()).collect();
        if !filtered.is_empty() {
            body["audio"] = json!(filtered);
        }
    }
    if let Some(original) = content.languages.original_language.as_deref().filter(|tag| !tag.is_empty()) {
        body["originalLanguage"] = json!(original);
    }
    let subtitle_languages: Vec<String> = match content.languages.subtitle_languages.as_ref() {
        Some(languages) => languages.iter().filter(|tag| !tag.is_empty()).cloned().collect(),
        None if has_subtitles => default_subtitle_languages(headers),
        None => Vec::new(),
    };
    if !subtitle_languages.is_empty() {
        body["subtitleLanguages"] = json!(subtitle_languages);
    }
    let native = matches!(
        headers.get("x-den-client").and_then(|value| value.to_str().ok()),
        Some("apple-tv" | "apple-mobile")
    );
    // A receiver fetches the delivery itself: naming it lets the managed path keep to what that device plays (Scout's
    // receiver-safe selection), or leave the release to Remux. Native HLS web clients (iOS Safari/Brave) also pass
    // `player: "native"` so Remux pre-generates `init.mp4` before returning the playlist.
    if let Some(receiver) = content.receiver {
        body["player"] = json!(receiver.as_str());
    } else if native || content.native_player {
        body["player"] = json!("native");
    }
    if let Some(playable) = content.playable.as_ref() {
        body["playable"] = playable.clone();
    } else if native {
        body["playable"] = json!({
            "h264": 51,
            "hevcMain": 153,
            "hevcMain10": 153,
            "hevcHighTier": 153,
            "hdr": true,
            "eac3": true,
            "aacMultichannel": true,
            "aac71": true,
            "flac": true,
            "dolbyVision": { "p5": true, "p8": true }
        });
    } else if content.receiver == Some(Receiver::Cast) {
        // An older client that asks for Cast without a capability report still must not receive raw 4K 10-bit HEVC HDR.
        body["playable"] = json!({ "h264": 42 });
    }
    body
}

pub(crate) fn youtube_available(hearth: &Hearth) -> bool {
    youtube_base(hearth).is_some()
}

fn youtube_base(hearth: &Hearth) -> Option<&str> {
    let reel = hearth.reel.as_ref().filter(|reel| reel.cfg.play_secret.is_none())?;
    [reel.cfg.public_base_url.as_deref(), hearth.den.reel.public_base.as_deref()]
        .into_iter()
        .flatten()
        .find(|base| base.starts_with("https://"))
}

fn addon_prepared(hearth: &Hearth, source: crate::read::PlaybackSource) -> Prepared {
    let crate::read::PlaybackSource { stream, direct } = source;
    if let Some(readiness) = stream["denSource"]["readiness"].as_str() {
        let playable = stream["denSource"]["actions"]
            .as_array()
            .is_some_and(|actions| actions.iter().any(|action| action == "play"));
        if readiness != "ready" || !playable {
            return match readiness {
                "preparing" => Prepared::Preparing { percent: None },
                _ => unavailable_result("temporarily_unavailable", "This source is not ready to play."),
            };
        }
    }
    // A direct link arrives already judged playable by Scout's pipeline (`read::playable_links`).
    let url = if let Some(url) = direct {
        url
    } else if let Some(yt_id) = stream["ytId"].as_str() {
        if yt_id.len() != 11
            || !yt_id.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return unavailable_result("not_found", "YouTube playback is not available on this Hearth.");
        }
        let Some(base) = youtube_base(hearth) else {
            return unavailable_result("not_found", "YouTube playback is not available on this Hearth.");
        };
        format!("{}/play/{yt_id}.mp4", base.trim_end_matches('/'))
    } else {
        return unavailable_result("not_found", "This source type is recognized but cannot be played here.");
    };
    let subtitles = stream["subtitles"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|track| {
            let url = track.get("url")?.as_str()?;
            Some(json!({
                "id":track.get("id")?.as_str()?,
                "language":track.get("lang")?.as_str()?,
                "name":track.get("label").and_then(Value::as_str).unwrap_or(track["lang"].as_str()?),
                "format":sidecar_format(url),
                "url":url,
            }))
        })
        .collect::<Vec<_>>();
    let expires = now_ms().saturating_add(ADDON_DELIVERY_FOR.as_millis().min(u128::from(u64::MAX)) as u64);
    let mut value = json!({"url":url,"subtitles":subtitles,"_neutralExpiresAt":expires});
    if let Some(filename) = stream["behaviorHints"]["filename"].as_str() {
        value["release"] = json!({"filename":filename});
    }
    if let Some(group) = stream["behaviorHints"].get("bingeGroup") {
        value["_neutralBingeGroup"] = group.clone();
    }
    Prepared::Ready(value)
}

fn unavailable_result(code: &'static str, display: &'static str) -> Prepared {
    Prepared::Unavailable(Failure { code, scope: "source", display, retry_at: None })
}

fn prepared(snapshot: Snapshot) -> Prepared {
    let mut value = serde_json::from_slice::<Value>(&snapshot.body).unwrap_or_else(|_| json!({}));
    if snapshot.headers.contains_key(super::DEGRADED_HEADER) {
        value["_neutralDegraded"] = Value::Bool(true);
    }
    if snapshot.status.is_success() {
        if value.get("session").and_then(|session| session.get("expiresAt")).and_then(Value::as_u64).is_none()
        {
            value["_neutralExpiresAt"] = json!(
                now_ms().saturating_add(super::SIDECAR_FOR.as_millis().min(u128::from(u64::MAX)) as u64)
            );
        }
        if value.get("externalUrl").and_then(Value::as_str).is_some() {
            return Prepared::External(value);
        }
        if value.get("url").and_then(Value::as_str).is_some_and(|url| !url.is_empty()) {
            return Prepared::Ready(value);
        }
        let percent = value
            .get("progress")
            .and_then(|progress| progress.get("percent"))
            .and_then(Value::as_u64)
            .filter(|percent| *percent <= 100);
        return Prepared::Preparing { percent };
    }
    let retry = snapshot
        .headers
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map(|seconds| now_ms().saturating_add(seconds.saturating_mul(1000)));
    let error = value.get("error").and_then(Value::as_str).unwrap_or("failed");
    let failure = match error {
        "no_release" => Failure {
            code: "not_found",
            scope: "source",
            display: "This source is unavailable.",
            retry_at: None,
        },
        "source_unavailable" | "direct_unavailable" | "replacement_pending" => Failure {
            code: "temporarily_unavailable",
            scope: "source",
            display: "This source is temporarily unavailable.",
            retry_at: retry.or_else(|| Some(now_ms() + 5_000)),
        },
        "debrid_down" | "playback_unavailable" | "playback_busy" => Failure {
            code: "service_unavailable",
            scope: "service",
            display: "Playback is temporarily unavailable.",
            retry_at: retry.or_else(|| Some(now_ms() + 5_000)),
        },
        _ => Failure {
            code: "failed",
            scope: "session",
            display: "Playback stopped before it was ready.",
            retry_at: retry.or_else(|| Some(now_ms())),
        },
    };
    if snapshot.status == StatusCode::NOT_FOUND {
        Prepared::Unavailable(failure)
    } else {
        Prepared::Failed(failure)
    }
}

fn result_degraded(result: &Prepared) -> bool {
    match result {
        Prepared::Preparing { .. } => false,
        Prepared::Ready(value) | Prepared::External(value) => {
            value.get("_neutralDegraded").and_then(Value::as_bool) == Some(true)
        }
        Prepared::Failed(failure) | Prepared::Unavailable(failure) => failure.scope == "service",
    }
}

async fn begin(
    hearth: &Hearth,
    auth: &Auth,
    kind: &str,
    request_id: &str,
    value: &Value,
) -> Result<Arc<Mutex<()>>, Box<Response<Body>>> {
    if !valid_id(request_id) {
        return Err(Box::new(error(StatusCode::BAD_REQUEST, "bad_request")));
    }
    let input = Bytes::from(serde_json::to_vec(value).expect("a JSON value serializes"));
    let key = (auth.owner.clone(), kind.to_string(), request_id.to_string());
    let mut state = hearth.playback.neutral.lock().await;
    retain_mutations(&mut state, Instant::now());
    if let Some(record) = state.mutations.get(&key) {
        return if record.input == input {
            Ok(record.gate.clone())
        } else {
            Err(Box::new(error(StatusCode::CONFLICT, "idempotency_conflict")))
        };
    }
    if state.mutations.len() >= MAX_MUTATIONS {
        return Err(Box::new(error(StatusCode::SERVICE_UNAVAILABLE, "service_unavailable")));
    }
    let gate = Arc::new(Mutex::new(()));
    state.mutations.insert(key, Mutation { input, gate: gate.clone(), completed: None, completed_at: None });
    Ok(gate)
}

fn complete(state: &mut State, auth: &Auth, kind: &str, request_id: &str, outcome: Outcome) {
    if let Some(record) = state.mutations.get_mut(&(auth.owner.clone(), kind.into(), request_id.into())) {
        record.completed = Some(outcome);
        record.completed_at = Some(Instant::now());
    }
}

fn retain_mutations(state: &mut State, now: Instant) {
    let preparations = &state.preparations;
    let sessions = &state.sessions;
    state.mutations.retain(|_, mutation| {
        let Some(outcome) = mutation.completed.as_ref() else {
            // The table itself owns one gate Arc. With no handler executing or waiting, a cancelled reservation is
            // safe to reclaim; otherwise it remains the single-flight lock for the in-progress mutation.
            return Arc::strong_count(&mutation.gate) > 1;
        };
        if mutation.completed_at.is_some_and(|at| now.duration_since(at) <= MUTATION_REPLAY_FOR) {
            return true;
        }
        match outcome {
            Outcome::Preparation(handle) => preparations
                .get(handle)
                .is_some_and(|preparation| !preparation.closed || preparation.session_owners != 0),
            Outcome::Session(id) => sessions.get(id).is_some_and(|session| !session.closed),
            Outcome::Value(_, _) => false,
        }
    });
}

async fn replay(hearth: &Hearth, auth: &Auth, kind: &str, request_id: &str) -> Option<Response<Body>> {
    let state = hearth.playback.neutral.lock().await;
    match state
        .mutations
        .get(&(auth.owner.clone(), kind.into(), request_id.into()))
        .and_then(|record| record.completed.clone())?
    {
        Outcome::Preparation(handle) => Some(preparation_response(&state, auth, &handle)),
        Outcome::Session(session) => Some(session_response(&state, auth, &session)),
        Outcome::Value(status, value) => Some(reply(status, value)),
    }
}

async fn owned_session_and_preparation(
    hearth: &Hearth,
    auth: &Auth,
    session_id: &str,
) -> Result<(Session, Preparation), Box<Response<Body>>> {
    let state = hearth.playback.neutral.lock().await;
    let Some(session) = state.sessions.get(session_id) else {
        return Err(Box::new(error(StatusCode::NOT_FOUND, "not_found")));
    };
    if session.owner != auth.owner {
        return Err(Box::new(error(StatusCode::FORBIDDEN, "not_allowed")));
    }
    if session.closed {
        return Err(Box::new(error(StatusCode::GONE, "session_closed")));
    }
    let prep = state.preparations.get(&session.preparation).expect("a session owns a preparation");
    Ok((session.clone(), prep.clone()))
}

/// What a session operation prepares: its preparation's content under the session's own receiver intent. A session
/// that adopted a durable preparation may name a receiver the preparation was made without.
fn session_content(prep: &Preparation, session: &Session) -> Content {
    Content { receiver: session.receiver, ..prep.content.clone() }
}

fn preparation_response(state: &State, auth: &Auth, handle: &str) -> Response<Body> {
    let Some(prep) = state.preparations.get(handle) else { return error(StatusCode::NOT_FOUND, "not_found") };
    if prep.owner != auth.owner {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    let mut value = representation(prep, auth, None);
    value["preparationHandle"] = json!(prep.handle);
    value["jobId"] = json!(prep.job_id);
    reply(StatusCode::OK, value)
}

fn session_response(state: &State, auth: &Auth, session_id: &str) -> Response<Body> {
    let Some(session) = state.sessions.get(session_id) else {
        return error(StatusCode::NOT_FOUND, "not_found");
    };
    if session.owner != auth.owner {
        return error(StatusCode::FORBIDDEN, "not_allowed");
    }
    if session.closed {
        return error(StatusCode::GONE, "session_closed");
    }
    let prep = state.preparations.get(&session.preparation).expect("a session owns a preparation");
    let mut value = representation(prep, auth, Some(session));
    value["preparationHandle"] = json!(prep.handle);
    value["jobId"] = json!(prep.job_id);
    value["sessionId"] = json!(session.id);
    value["continuityId"] = json!(session.continuity_id);
    value["receiptId"] = json!(session.receipt_id);
    reply(StatusCode::OK, value)
}

fn representation(prep: &Preparation, auth: &Auth, session: Option<&Session>) -> Value {
    let handle_closed = prep.closed && session.is_none();
    let (availability, failure) = if handle_closed {
        ("closed", None)
    } else {
        match &prep.result {
            Prepared::Preparing { .. } => ("preparing", None),
            Prepared::Ready(_) | Prepared::External(_) => ("ready", None),
            Prepared::Failed(failure) => ("failed", Some(failure)),
            Prepared::Unavailable(failure) => ("unavailable", Some(failure)),
        }
    };
    let mut actions = if handle_closed { Vec::new() } else { vec!["close"] };
    if session.is_some() && matches!(prep.result, Prepared::Ready(_)) {
        actions.extend(["renew", "replace"]);
        if !is_direct_native(&prep.result) {
            actions.push("select_tracks");
        }
    }
    if let Some(failure) = failure {
        if failure.scope == "source" && session.is_some() {
            actions.push("replace");
        }
        if failure.code != "not_found" && failure.retry_at.is_none_or(|at| at <= now_ms()) {
            actions.push("retry");
        }
    }
    actions.retain(|action| auth.grant(action));
    actions.sort_unstable();
    actions.dedup();
    let mut value = json!({
        "allowedActions": actions,
        "attempt": prep.attempt,
        "availability": availability,
        "progress": match &prep.result {
            Prepared::Preparing { percent: Some(percent) } => json!({"percent":percent}),
            Prepared::Ready(_) | Prepared::External(_) => json!({"percent":100}),
            _ => Value::Null,
        },
        "selection": {"mode":prep.selection.mode,"sourceOptionId":prep.selection.source_option_id},
        "v": 1,
    });
    if let Some(failure) = failure {
        value["failure"] = json!({
            "code":failure.code,
            "displayText":failure.display,
            "retryAt":failure.retry_at,
            "scope":failure.scope,
        });
    }
    if let Some(session) = session {
        if let Some((url, expires)) = delivery_of(&prep.result) {
            let converted = underlying_sid(&prep.result).is_some();
            let managed_hls = is_managed_hls(&prep.result);
            let can_switch_to_converted =
                prep.can_convert && (converted || managed_hls || is_direct_native(&prep.result));
            let mut delivery = json!({
                "canConvert": can_switch_to_converted,
                "expiresAt": expires,
                "kind": session.delivery,
                "mode": if converted { "converted" } else { "direct" },
                "url": url,
            });
            if converted {
                delivery["segmentFormat"] = json!("fmp4");
            } else if managed_hls {
                delivery["segmentFormat"] = json!("ts");
            }
            value["delivery"] = delivery;
        }
        value["tracks"] = tracks_of(&prep.result, session);
        if let Some(release) = release_of(&prep.result) {
            value["release"] = release;
        }
    }
    if let Prepared::External(external) = &prep.result {
        value["externalAction"] = json!({"url":external.get("externalUrl")});
    }
    if prep.degraded {
        value["healthNotices"] = json!([{"code":"service_degraded","displayText":"Playback is degraded."}]);
    }
    value.as_object_mut().expect("representation is an object").retain(|_, value| !value.is_null());
    value
}

fn tracks_of(result: &Prepared, session: &Session) -> Value {
    let Prepared::Ready(value) = result else { return empty_tracks(session) };
    let expires = delivery_of(result).and_then(|delivery| delivery.1);
    let audio = value
        .get("session")
        .and_then(|session| session.get("audioTracks"))
        .or_else(|| value.get("audioTracks"))
        .and_then(Value::as_array)
        .map(|tracks| {
            tracks
                .iter()
                .enumerate()
                .map(|(index, track)| {
                    let language = track.get("language").and_then(Value::as_str).unwrap_or("und");
                    let label = track.get("name").and_then(Value::as_str).unwrap_or(language);
                    json!({"handle":track_handle("audio", tracks, index),"label":label,"language":language})
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let subtitles = value
        .get("session")
        .and_then(|session| session.get("subtitles"))
        .or_else(|| value.get("subtitles"))
        .and_then(Value::as_array)
        .map(|tracks| {
            tracks
                .iter()
                .enumerate()
                .map(|(index, track)| {
                    let language = track.get("language").and_then(Value::as_str).unwrap_or("und");
                    let label = track.get("name").and_then(Value::as_str).unwrap_or(language);
                    let delivery = track.get("url").and_then(Value::as_str).map_or_else(
                        || json!({"kind":"embedded"}),
                        |url| json!({
                            "expiresAt":expires,
                            "format":track.get("format").and_then(Value::as_str).map_or_else(
                                || sidecar_format(url),
                                str::to_owned,
                            ),
                            "kind":"sidecar",
                            "url":url,
                        }),
                    );
                    json!({"delivery":delivery,"handle":track_handle("subtitle", tracks, index),"label":label,"language":language})
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let selected_audio_index = value
        .get("session")
        .and_then(|session| session.get("audioTrack"))
        .or_else(|| value.get("audioTrack"))
        .and_then(Value::as_u64)
        .and_then(|index| usize::try_from(index).ok());
    let active_audio = active_audio_handle(&audio, &session.requested_audio, selected_audio_index);
    let active_subtitle = active_handle(&subtitles, &session.requested_subtitle, "off");
    json!({
        "audio":audio,
        "selection":{
            "audio":{"active":active_audio,"fallback":session.requested_audio != "automatic" && active_audio.as_deref() != Some(&session.requested_audio),"requested":session.requested_audio},
            "subtitle":{"active":active_subtitle,"fallback":!matches!(session.requested_subtitle.as_str(), "automatic" | "off") && active_subtitle.as_deref() != Some(&session.requested_subtitle),"requested":session.requested_subtitle},
        },
        "subtitles":subtitles,
    })
}

fn empty_tracks(session: &Session) -> Value {
    json!({"audio":[],"selection":{"audio":{"active":null,"fallback":false,"requested":session.requested_audio},"subtitle":{"active":null,"fallback":false,"requested":session.requested_subtitle}},"subtitles":[]})
}

fn active_audio_handle(tracks: &[Value], requested: &str, selected_index: Option<usize>) -> Option<String> {
    if requested != "automatic"
        && tracks.iter().any(|track| track.get("handle").and_then(Value::as_str) == Some(requested))
    {
        return Some(requested.to_string());
    }
    selected_index
        .and_then(|index| tracks.get(index))
        .or_else(|| tracks.first())
        .and_then(|track| track.get("handle"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn active_handle(tracks: &[Value], requested: &str, automatic: &str) -> Option<String> {
    if requested == "off" {
        return None;
    }
    if requested != automatic
        && tracks.iter().any(|track| track.get("handle").and_then(Value::as_str) == Some(requested))
    {
        return Some(requested.to_string());
    }
    tracks.first().and_then(|track| track.get("handle")).and_then(Value::as_str).map(str::to_owned)
}

fn track_exists(result: &Prepared, kind: &str, handle: &str) -> bool {
    if matches!((kind, handle), ("audio", "automatic") | ("subtitle", "automatic" | "off")) {
        return true;
    }
    let dummy = Session {
        owner: String::new(),
        id: String::new(),
        preparation: String::new(),
        continuity_id: String::new(),
        receipt_id: String::new(),
        delivery: "lan".into(),
        requested_audio: "automatic".into(),
        requested_subtitle: "off".into(),
        receiver: None,
        closed: false,
    };
    let tracks = tracks_of(result, &dummy);
    let list = if kind == "audio" { "audio" } else { "subtitles" };
    tracks[list].as_array().is_some_and(|tracks| {
        tracks.iter().any(|track| track.get("handle").and_then(Value::as_str) == Some(handle))
    })
}

fn source_tracks<'a>(result: &'a Prepared, kind: &str) -> Option<&'a [Value]> {
    let Prepared::Ready(value) = result else { return None };
    let name = if kind == "audio" { "audioTracks" } else { "subtitles" };
    value
        .get("session")
        .and_then(|session| session.get(name))
        .or_else(|| value.get(name))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
}

fn track_handle(kind: &str, tracks: &[Value], index: usize) -> String {
    let identity = |track: &Value| {
        let language = track.get("language").and_then(Value::as_str).unwrap_or("und");
        let label = track.get("name").and_then(Value::as_str).unwrap_or(language);
        let codec = track.get("codec").and_then(Value::as_str).unwrap_or("");
        format!("{language}\0{label}\0{codec}")
    };
    let key = identity(&tracks[index]);
    let ordinal = tracks[..index].iter().filter(|track| identity(track) == key).count();
    let stable = format!("{kind}\0{key}\0{ordinal}");
    format!("{kind}_{:016x}", den_http::stable_hash(stable.as_bytes()))
}

fn track_index(result: &Prepared, kind: &str, handle: &str) -> Option<i64> {
    if matches!(handle, "automatic" | "off") {
        return None;
    }
    let tracks = source_tracks(result, kind)?;
    let (index, track) =
        tracks.iter().enumerate().find(|(index, _)| track_handle(kind, tracks, *index) == handle)?;
    if kind == "audio" {
        return index.try_into().ok();
    }
    track
        .get("torboxTrack")
        .or_else(|| track.get("fallbackTorboxTrack"))
        .or_else(|| track.get("rendition"))
        .and_then(Value::as_i64)
}

fn delivery_of(result: &Prepared) -> Option<(String, Option<u64>)> {
    let Prepared::Ready(value) = result else { return None };
    let url = value.get("url")?.as_str()?.to_owned();
    let expires = value
        .get("session")
        .and_then(|session| session.get("expiresAt"))
        .and_then(Value::as_u64)
        .map(|seconds| seconds.saturating_mul(1000))
        .or_else(|| value.get("_neutralExpiresAt").and_then(Value::as_u64));
    Some((url, expires))
}

fn sidecar_format(url: &str) -> String {
    url.split(['?', '#'])
        .next()
        .and_then(|path| path.rsplit('/').next())
        .and_then(|file| file.rsplit_once('.').map(|(_, extension)| extension))
        .filter(|extension| {
            !extension.is_empty()
                && extension.len() <= 16
                && extension.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
        .map(str::to_ascii_lowercase)
        .unwrap_or_else(|| "unknown".to_owned())
}

fn heartbeat_url_of(result: &Prepared) -> Option<String> {
    let Prepared::Ready(value) = result else { return None };
    value.get("session")?.get("heartbeatUrl")?.as_str().map(str::to_owned)
}

fn valid_language_preferences(prefs: &LanguagePreferences) -> bool {
    let short_tags = |values: Option<&Vec<String>>| {
        values.is_none_or(|values| values.len() <= 8 && values.iter().all(|value| value.len() <= 35))
    };
    short_tags(prefs.audio.as_ref())
        && short_tags(prefs.subtitle_languages.as_ref())
        && prefs.original_language.as_ref().is_none_or(|value| value.len() <= 35)
}

fn valid_start_at(value: Option<f64>) -> bool {
    value.is_none_or(|seconds| seconds.is_finite() && seconds >= 0.0)
}

fn valid_playable(value: Option<&Value>) -> bool {
    value.is_none_or(|raw| {
        raw.is_object()
            && serde_json::from_value::<den_remux::PlaybackRequest>(json!({
                "imdb": "tt0000001",
                "playable": raw,
            }))
            .is_ok()
    })
}

fn valid_max_bitrate(value: Option<u64>) -> bool {
    value.is_none_or(|rate| rate > 0)
}

fn can_convert(hearth: &Hearth, sources: Sources<'_>) -> bool {
    !sources.guest && sources.remux_scout.is_some() && hearth.remux.is_some()
}

fn is_managed_hls(result: &Prepared) -> bool {
    match result {
        Prepared::Ready(value) => {
            value.get("subtitleResync").and_then(|resync| resync.get("reason")).and_then(Value::as_str)
                == Some("managed_delivery")
        }
        _ => false,
    }
}

fn release_filename_of(result: &Prepared) -> Option<&str> {
    let Prepared::Ready(value) = result else { return None };
    value
        .get("release")
        .or_else(|| value.get("session").and_then(|session| session.get("release")))
        .and_then(|release| release.get("filename"))
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
}

fn pin_release_filename(body: &mut Value, selection: &Selection, filename: Option<&str>) {
    if selection.mode != "explicit" {
        if let Some(filename) = filename.filter(|name| !name.is_empty()) {
            body["filename"] = json!(filename);
        }
    }
}

fn audio_selection_changed(result: &Prepared, session: &Session, requested: &str) -> bool {
    if requested == session.requested_audio {
        return false;
    }
    let active = tracks_of(result, session)
        .get("selection")
        .and_then(|selection| selection.get("audio"))
        .and_then(|audio| audio.get("active"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    active.as_deref() != Some(requested)
}

fn release_of(result: &Prepared) -> Option<Value> {
    let Prepared::Ready(value) = result else { return None };
    let release = value
        .get("release")
        .or_else(|| value.get("session").and_then(|session| session.get("release")))?
        .as_object()?;
    let filename = release.get("filename")?.as_str().filter(|name| !name.is_empty())?;
    let mut out = serde_json::Map::new();
    out.insert("filename".into(), json!(filename));
    if let Some(label) = release.get("label").and_then(Value::as_str).filter(|label| !label.is_empty()) {
        out.insert("label".into(), json!(label));
    }
    if let Some(size) = release.get("size").and_then(Value::as_u64) {
        out.insert("size".into(), json!(size));
    }
    Some(Value::Object(out))
}

fn supports_direct_native(headers: &hyper::HeaderMap) -> bool {
    let client = headers.get("x-den-client").and_then(|value| value.to_str().ok());
    let version = headers
        .get("x-den-client-version")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    matches!(client, Some("apple-tv" | "apple-mobile"))
        && version.is_some_and(|v| v >= DIRECT_NATIVE_MIN_APPLE_VERSION)
}

fn is_direct_native(result: &Prepared) -> bool {
    match result {
        Prepared::Ready(value) => value.get("_neutralDirectNative").and_then(Value::as_bool) == Some(true),
        _ => false,
    }
}

fn direct_outcome_label(result: &Prepared) -> &'static str {
    match result {
        Prepared::Ready(_) => "ready",
        Prepared::Preparing { .. } => "preparing",
        Prepared::Unavailable(_) => "unavailable",
        Prepared::Failed(_) => "failed",
        Prepared::External(_) => "external",
    }
}

fn direct_native_prepared(outcome: den_scout::direct_native::DirectNativeOutcome) -> Option<Prepared> {
    use den_scout::direct_native::DirectNativeOutcome;

    match outcome {
        DirectNativeOutcome::Ready(result) => {
            let expires = now_ms()
                .saturating_add(DIRECT_NATIVE_DELIVERY_FOR.as_millis().min(u128::from(u64::MAX)) as u64);
            let mut release = json!({"filename": result.filename});
            if let Some(size) = result.size {
                release["size"] = json!(size);
            }
            let mut value = json!({
                "url": result.url,
                "audioTracks": [],
                "subtitles": [],
                "_neutralExpiresAt": expires,
                "_neutralDirectNative": true,
                "release": release,
            });
            if let Some(group) = result.binge_group {
                value["_neutralBingeGroup"] = json!(group);
            }
            Some(Prepared::Ready(value))
        }
        DirectNativeOutcome::Preparing { percent } => Some(Prepared::Preparing { percent }),
        DirectNativeOutcome::NotFound => Some(unavailable_result("not_found", "This source is unavailable.")),
        DirectNativeOutcome::SourceUnavailable { retry_after } => Some(Prepared::Failed(Failure {
            code: "temporarily_unavailable",
            scope: "source",
            display: "This source is temporarily unavailable.",
            retry_at: Some(now_ms().saturating_add(
                retry_after.map_or(5_000, |d| d.as_millis().min(u128::from(u64::MAX)) as u64),
            )),
        })),
        DirectNativeOutcome::ServiceUnavailable { retry_after } => Some(Prepared::Failed(Failure {
            code: "service_unavailable",
            scope: "service",
            display: "Playback is temporarily unavailable.",
            retry_at: Some(now_ms().saturating_add(
                retry_after.map_or(5_000, |d| d.as_millis().min(u128::from(u64::MAX)) as u64),
            )),
        })),
        DirectNativeOutcome::FallbackToRemux => None,
    }
}

fn default_subtitle_languages(headers: &hyper::HeaderMap) -> Vec<String> {
    let mut languages = Vec::new();
    if let Some(primary) = headers
        .get("x-den-interface-locale")
        .and_then(|value| value.to_str().ok())
        .and_then(|locale| locale.split(['-', '_']).next())
        .filter(|tag| !tag.is_empty())
    {
        languages.push(primary.to_ascii_lowercase());
    }
    if !languages.iter().any(|tag| tag == "en") {
        languages.push("en".to_string());
    }
    languages
}

fn underlying_sid(result: &Prepared) -> Option<String> {
    let Prepared::Ready(value) = result else { return None };
    value.get("session")?.get("id")?.as_str().map(str::to_owned)
}

fn failure_of(result: &Prepared) -> Option<&Failure> {
    match result {
        Prepared::Failed(failure) | Prepared::Unavailable(failure) => Some(failure),
        _ => None,
    }
}

fn durable_job_outcome(result: &Prepared) -> &'static str {
    match result {
        Prepared::Ready(_) | Prepared::External(_) => "completed",
        Prepared::Failed(_) | Prepared::Unavailable(_) => "failed",
        Prepared::Preparing { .. } => "active",
    }
}

fn end_underlying(hearth: &Arc<Hearth>, result: &Prepared) {
    let Prepared::Ready(value) = result else { return };
    let Some(end) = value.get("session").and_then(|session| session.get("endUrl")).and_then(Value::as_str)
    else {
        return;
    };
    let end = end.to_string();
    let hearth = hearth.clone();
    tokio::spawn(async move {
        let Ok(request) =
            Request::builder().method(Method::DELETE).uri(&end).body(http_body_util::Empty::new())
        else {
            return;
        };
        if let Some(token) = end.strip_prefix("/den/_receipt/") {
            let _ = super::receipt(&hearth, token, request).await;
        } else if let Some(remux) = hearth.remux.clone() {
            let _ = den_remux::handle_request(remux, request).await;
        }
    });
}

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b':' | b'.'))
}

fn valid_selection(selection: &Selection) -> bool {
    match selection.mode.as_str() {
        "automatic" => selection.source_option_id.is_none(),
        "explicit" => selection.source_option_id.as_deref().is_some_and(valid_id),
        _ => false,
    }
}

fn id(prefix: &str) -> String {
    let mut bytes = [0u8; 18];
    getrandom::fill(&mut bytes).expect("the OS random source is unavailable");
    format!("{prefix}_{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |duration| duration.as_millis() as u64)
}

fn reply(status: StatusCode, value: Value) -> Response<Body> {
    let mut response = den_http::json(status, &value, &[("cache-control", "no-store")]);
    stamp(&mut response);
    response
}

fn error(status: StatusCode, code: &str) -> Response<Body> {
    reply(status, json!({"error":code,"v":1}))
}

fn unavailable(code: &'static str, scope: &'static str) -> Response<Body> {
    reply(
        StatusCode::OK,
        json!({"allowedActions":[],"availability":"unavailable","failure":{"code":code,"displayText":"This source is unavailable.","scope":scope},"v":1}),
    )
}

fn method_not_allowed(allow: &'static str) -> Response<Body> {
    let mut response = error(StatusCode::METHOD_NOT_ALLOWED, "bad_request");
    response.headers_mut().insert("allow", HeaderValue::from_static(allow));
    response
}

fn preflight() -> Response<Body> {
    let mut response = Response::builder()
        .status(StatusCode::NO_CONTENT)
        .header("access-control-allow-methods", "GET, POST, PUT, OPTIONS")
        .header(
            "access-control-allow-headers",
            "content-type, x-den-playback-sessions, x-den-client, x-den-client-version, x-den-interface-locale",
        )
        .header("cache-control", "no-store")
        .body(den_http::full(""))
        .expect("static response");
    stamp(&mut response);
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn auth() -> Auth {
        Auth {
            owner: "household".into(),
            grants: PREPARE | START | RETRY | RENEW | REPLACE | SELECT_TRACKS | CLOSE | DELIVER_LAN,
            minimum: 1,
        }
    }

    fn sources(guest: bool) -> Sources<'static> {
        Sources {
            direct_config: Some("direct"),
            scope_config: "scope",
            remux_scout: Some("scout"),
            remux_subtitles: None,
            guest,
        }
    }

    fn preparation(result: Prepared) -> Preparation {
        Preparation {
            owner: "household".into(),
            handle: "prep-one".into(),
            job_id: "job-one".into(),
            content: Content {
                imdb: Some("tt0000001".into()),
                season: None,
                episode: None,
                managed_ref: None,
                addon: None,
                languages: LanguagePreferences::default(),
                receiver: None,
                start_at: None,
                playable: None,
                max_bitrate: None,
                delivery_mode: None,
                native_player: false,
            },
            selection: Selection { mode: "explicit".into(), source_option_id: Some("src_one".into()) },
            result,
            attempt: 2,
            accepted_rechecks: 0,
            running: false,
            standalone_owner: false,
            session_owners: 1,
            closed: false,
            degraded: false,
            can_convert: true,
        }
    }

    fn session() -> Session {
        Session {
            owner: "household".into(),
            id: "session-one".into(),
            preparation: "prep-one".into(),
            continuity_id: "binge-one".into(),
            receipt_id: "receipt-one".into(),
            delivery: "lan".into(),
            requested_audio: "automatic".into(),
            requested_subtitle: "off".into(),
            receiver: None,
            closed: false,
        }
    }

    #[test]
    fn explicit_selection_is_closed_and_never_automatic() {
        assert!(valid_selection(&Selection { mode: "automatic".into(), source_option_id: None }));
        assert!(valid_selection(&Selection {
            mode: "explicit".into(),
            source_option_id: Some("src_one".into())
        }));
        assert!(!valid_selection(&Selection { mode: "explicit".into(), source_option_id: None }));
        assert!(!valid_selection(&Selection {
            mode: "automatic".into(),
            source_option_id: Some("src_one".into())
        }));
    }

    #[test]
    fn exact_issued_grant_subsets_control_operations_and_actions() {
        let issued = |value: &'static str| {
            let mut headers = hyper::HeaderMap::new();
            headers.insert(GRANTS_HEADER, HeaderValue::from_static(value));
            headers
        };
        let principal = |owner: &str, value: &'static str, guest| Auth {
            owner: owner.into(),
            grants: grants_for(&issued(value), sources(guest), true).expect("valid issued grants"),
            minimum: 1,
        };

        let guest = principal("grant:guest", "close,deliver_lan,start", true);
        assert!(guest.grant("start") && guest.grant("deliver_lan"));
        assert!(!guest.grant("renew") && !guest.grant("deliver_remote"));
        assert_eq!(
            representation(&preparation(Prepared::Ready(json!({"url":"/media"}))), &guest, Some(&session()))
                ["allowedActions"],
            json!(["close"])
        );

        let receiver =
            principal("receiver:living-room", "close,deliver_lan,renew,select_tracks,start", false);
        assert!(!receiver.grant("replace"));
        assert_eq!(
            representation(
                &preparation(Prepared::Ready(json!({"url":"/media"}))),
                &receiver,
                Some(&session())
            )["allowedActions"],
            json!(["close", "renew", "select_tracks"])
        );

        let member = principal("member:remote", "close,deliver_remote,renew,start", false);
        assert!(member.grant("deliver_remote") && !member.grant("deliver_lan"));
        assert_eq!(
            representation(&preparation(Prepared::Ready(json!({"url":"/media"}))), &member, Some(&session()))
                ["allowedActions"],
            json!(["close", "renew"])
        );

        let local = Auth {
            owner: "local".into(),
            grants: grants_for(&hyper::HeaderMap::new(), sources(false), false).expect("install grants"),
            minimum: 1,
        };
        assert!(local.grant("prepare") && local.grant("replace") && local.grant("deliver_lan"));
        assert!(!local.grant("deliver_remote"));

        assert!(grants_for(&issued("close,close"), sources(false), true).is_none());
        assert!(grants_for(&issued("close,unknown"), sources(false), true).is_none());
        assert_ne!(authority_owner("member:a", "install-a"), authority_owner("member:b", "install-a"));
        assert_ne!(authority_owner("member:a", "install-a"), authority_owner("member:a", "install-b"));
    }

    #[test]
    fn a_success_without_delivery_is_still_preparing() {
        let result = prepared(Snapshot {
            status: StatusCode::OK,
            headers: hyper::HeaderMap::new(),
            body: Bytes::from_static(br#"{"progress":{"percent":42}}"#),
        });
        assert!(matches!(result, Prepared::Preparing { percent: Some(42) }));
        let value = representation(&preparation(result), &auth(), None);
        assert_eq!(value["availability"], "preparing");
        assert_eq!(value["progress"], json!({"percent":42}));
        assert_eq!(value["allowedActions"], json!(["close"]));

        let mut adopted = preparation(Prepared::Ready(json!({"url":"/media"})));
        adopted.closed = true;
        assert_eq!(representation(&adopted, &auth(), None)["availability"], "closed");
        assert_eq!(representation(&adopted, &auth(), Some(&session()))["availability"], "ready");
    }

    #[test]
    fn a_retained_accepted_preparation_rechecks_once_and_becomes_ready_or_retryable() {
        let accepted = prepared(Snapshot {
            status: StatusCode::ACCEPTED,
            headers: hyper::HeaderMap::new(),
            body: Bytes::from_static(br#"{"progress":{"percent":42}}"#),
        });
        assert!(matches!(accepted, Prepared::Preparing { percent: Some(42) }));

        let mut retained = preparation(accepted.clone());
        retained.running = false;
        retained.accepted_rechecks = 0;
        let mut state = State::default();
        state.preparations.insert(retained.handle.clone(), retained);
        state.mutations.insert(
            (auth().owner, "prepare".into(), "request-one".into()),
            Mutation {
                input: Bytes::new(),
                gate: Arc::new(Mutex::new(())),
                completed: Some(Outcome::Preparation("prep-one".into())),
                completed_at: Some(Instant::now()),
            },
        );
        let recheck = reserve_accepted_recheck(&mut state, &auth(), "request-one")
            .expect("the retained accepted result is rechecked");
        assert_eq!(recheck.handle, "prep-one");
        assert!(reserve_accepted_recheck(&mut state, &auth(), "request-one").is_none());

        let ready = accepted_recheck_result(prepared(Snapshot {
            status: StatusCode::OK,
            headers: hyper::HeaderMap::new(),
            body: Bytes::from_static(br#"{"url":"https://media.invalid/ready"}"#),
        }));
        assert!(matches!(ready, Prepared::Ready(_)));
        state.preparations.get_mut(&recheck.handle).unwrap().result = ready;
        assert!(matches!(state.preparations[&recheck.handle].result, Prepared::Ready(_)));

        let still_accepted = accepted_recheck_result(accepted);
        let failure = failure_of(&still_accepted).expect("a one-shot recheck cannot remain preparing");
        assert_eq!((failure.code, failure.scope), ("temporarily_unavailable", "source"));
        assert!(failure.retry_at.is_some());
    }

    #[test]
    fn mutation_retention_is_bounded_but_sticky_during_the_replay_window() {
        let now = Instant::now();
        let old = now - MUTATION_REPLAY_FOR - Duration::from_secs(1);
        let mut state = State::default();
        for index in 0..MAX_MUTATIONS + 64 {
            retain_mutations(&mut state, now);
            let gate = Arc::new(Mutex::new(()));
            state.mutations.insert(
                ("owner".into(), "close".into(), format!("request-{index}")),
                Mutation {
                    input: Bytes::new(),
                    gate,
                    completed: Some(Outcome::Value(StatusCode::OK, json!({"closed":true}))),
                    completed_at: Some(old),
                },
            );
            assert!(state.mutations.len() <= MAX_MUTATIONS);
        }

        let gate = Arc::new(Mutex::new(()));
        state.mutations.insert(
            ("owner".into(), "close".into(), "fresh".into()),
            Mutation {
                input: Bytes::new(),
                gate,
                completed: Some(Outcome::Value(StatusCode::OK, json!({"closed":true}))),
                completed_at: Some(now),
            },
        );
        retain_mutations(&mut state, now + MUTATION_REPLAY_FOR);
        assert!(state.mutations.keys().any(|key| key.2 == "fresh"));
    }

    #[test]
    fn failure_actions_follow_scope_and_retry_time() {
        let session = session();
        let source = preparation(Prepared::Failed(Failure {
            code: "temporarily_unavailable",
            scope: "source",
            display: "This source is temporarily unavailable.",
            retry_at: Some(now_ms() + 60_000),
        }));
        assert_eq!(
            representation(&source, &auth(), Some(&session))["allowedActions"],
            json!(["close", "replace"])
        );

        let service = preparation(Prepared::Failed(Failure {
            code: "service_unavailable",
            scope: "service",
            display: "Playback is temporarily unavailable.",
            retry_at: Some(now_ms() + 60_000),
        }));
        assert_eq!(representation(&service, &auth(), Some(&session))["allowedActions"], json!(["close"]));
    }

    #[test]
    fn logical_track_handles_survive_url_refresh_and_reordering() {
        let one = Prepared::Ready(json!({
            "url":"/media/old",
            "_neutralExpiresAt":1000,
            "audioTracks":[{"language":"en","name":"English"},{"language":"es","name":"Spanish"}],
            "subtitles":[{"language":"es","name":"Spanish","url":"/sidecar/old"}]
        }));
        let first = tracks_of(&one, &session());
        let audio = first["audio"][0]["handle"].as_str().unwrap().to_string();
        let subtitle = first["subtitles"][0]["handle"].as_str().unwrap().to_string();

        let mut selected = session();
        selected.requested_audio = audio.clone();
        selected.requested_subtitle = subtitle.clone();
        let two = Prepared::Ready(json!({
            "url":"/media/new",
            "_neutralExpiresAt":2000,
            "audioTracks":[{"language":"es","name":"Spanish"},{"language":"en","name":"English"}],
            "subtitles":[{"language":"es","name":"Spanish","url":"/sidecar/new"}]
        }));
        let renewed = tracks_of(&two, &selected);
        assert_eq!(renewed["selection"]["audio"]["requested"], audio);
        assert_eq!(renewed["selection"]["audio"]["active"], audio);
        assert_eq!(renewed["selection"]["subtitle"]["requested"], subtitle);
        assert_eq!(renewed["selection"]["subtitle"]["active"], subtitle);
        assert_eq!(renewed["subtitles"][0]["delivery"]["url"], "/sidecar/new");
        assert_eq!(renewed["subtitles"][0]["delivery"]["expiresAt"], 2000);
    }

    #[test]
    fn representation_keeps_attempt_selection_and_external_action_neutral() {
        let external = preparation(Prepared::External(json!({
            "externalUrl":"https://example.invalid/open"
        })));
        let value = representation(&external, &auth(), Some(&session()));
        assert_eq!(value["attempt"], 2);
        assert_eq!(value["selection"], json!({"mode":"explicit","sourceOptionId":"src_one"}));
        assert_eq!(value["externalAction"]["url"], "https://example.invalid/open");
        assert!(!value.to_string().contains("provider"));
    }

    #[test]
    fn native_apple_clients_supply_avplayer_capabilities_and_native_player() {
        let content = Content {
            imdb: Some("tt13875494".into()),
            season: Some(3),
            episode: Some(15),
            managed_ref: None,
            addon: None,
            languages: LanguagePreferences::default(),
            receiver: None,
            start_at: None,
            playable: None,
            max_bitrate: None,
            delivery_mode: None,
            native_player: false,
        };
        let selection = Selection { mode: "explicit".into(), source_option_id: Some("opt-1".into()) };

        for product in ["apple-tv", "apple-mobile"] {
            let mut headers = hyper::HeaderMap::new();
            headers.insert("x-den-client", HeaderValue::from_static(product));
            let body = legacy_playback_body(
                &headers,
                "tt13875494",
                &content,
                &selection,
                None,
                None,
                None,
                false,
                true,
            );
            assert_eq!(body["player"], "native");
            assert_eq!(body["playable"]["hevcMain10"], 153);
            assert_eq!(body["playable"]["hdr"], true);
            assert_eq!(body["playable"]["eac3"], true);
            assert_eq!(body["playable"]["aacMultichannel"], true);
            assert_eq!(body["playable"]["dolbyVision"], json!({"p5": true, "p8": true}));

            let (validated, _, _, _, _) = crate::playback::validate_request(body)
                .expect("native playback body passes Remux validation");
            let managed = crate::playback::managed_request(&validated, None)
                .expect("native playback body parses for Scout managed HLS");
            let playable = managed.playable.expect("managed request keeps native playable");
            assert!(playable.eac3 && playable.hdr && playable.hevc_main10 == 153);
            assert!(!managed.receiver);
        }

        let mut web_headers = hyper::HeaderMap::new();
        web_headers.insert("x-den-client", HeaderValue::from_static("web"));
        let web_body = legacy_playback_body(
            &web_headers,
            "tt13875494",
            &content,
            &selection,
            None,
            None,
            None,
            false,
            true,
        );
        assert!(web_body.get("player").is_none());
        assert!(web_body.get("playable").is_none());
    }

    #[test]
    fn a_receiver_intent_marks_the_managed_request_for_every_client_kind() {
        let selection = Selection { mode: "explicit".into(), source_option_id: Some("opt-1".into()) };
        for (member, player) in [(json!("airplay"), "airplay"), (json!("cast"), "cast")] {
            let content = Content {
                imdb: Some("tt13875494".into()),
                season: None,
                episode: None,
                managed_ref: None,
                addon: None,
                languages: LanguagePreferences::default(),
                receiver: Receiver::from_member(Some(&member)),
                start_at: None,
                playable: None,
                max_bitrate: None,
                delivery_mode: None,
                native_player: false,
            };
            for product in ["web", "apple-tv", "apple-mobile"] {
                let mut headers = hyper::HeaderMap::new();
                headers.insert("x-den-client", HeaderValue::from_str(product).unwrap());
                let body = legacy_playback_body(
                    &headers,
                    "tt13875494",
                    &content,
                    &selection,
                    None,
                    None,
                    None,
                    false,
                    true,
                );
                assert_eq!(body["player"], player, "{product}");
                let expect_playable = product != "web" || player == "cast";
                assert_eq!(body.get("playable").is_some(), expect_playable, "{product} {player}");
                if product == "web" && player == "cast" {
                    assert_eq!(body["playable"], json!({ "h264": 42 }));
                }
                let (validated, _, _, _, _) =
                    crate::playback::validate_request(body).expect("receiver body passes Remux validation");
                let managed = crate::playback::managed_request(&validated, None)
                    .expect("receiver body is a managed request");
                assert!(managed.receiver, "{product} {player}");
            }
        }
        for unknown in [json!("native"), json!("hls.js"), json!(7), Value::Null] {
            assert_eq!(Receiver::from_member(Some(&unknown)), None, "{unknown}");
        }
    }

    #[test]
    fn language_preferences_forward_to_legacy_body_and_fallback_to_locale() {
        let selection = Selection { mode: "explicit".into(), source_option_id: Some("opt-1".into()) };
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-den-client", HeaderValue::from_static("apple-tv"));
        headers.insert("x-den-interface-locale", HeaderValue::from_static("sv-SE"));

        // Omitted subtitleLanguages falls back to interface locale + English so older clients still get subtitles.
        let omitted = Content {
            imdb: Some("tt6773088".into()),
            season: Some(1),
            episode: Some(6),
            managed_ref: None,
            addon: None,
            languages: LanguagePreferences::default(),
            receiver: None,
            start_at: None,
            playable: None,
            max_bitrate: None,
            delivery_mode: None,
            native_player: false,
        };
        let body =
            legacy_playback_body(&headers, "tt6773088", &omitted, &selection, None, None, None, true, true);
        assert_eq!(body["subtitleLanguages"], json!(["sv", "en"]));
        assert!(body.get("audio").is_none());
        assert!(body.get("originalLanguage").is_none());
        assert!(crate::playback::validate_request(body).is_ok());

        let no_subs_body =
            legacy_playback_body(&headers, "tt6773088", &omitted, &selection, None, None, None, false, true);
        assert!(no_subs_body.get("subtitleLanguages").is_none());

        // Explicit preferences pass through untouched and pass Remux validation.
        let explicit = Content {
            languages: LanguagePreferences {
                audio: Some(vec!["en".into(), "sv".into()]),
                subtitle_languages: Some(vec!["sv".into(), "en".into()]),
                original_language: Some("en".into()),
            },
            ..omitted.clone()
        };
        let body =
            legacy_playback_body(&headers, "tt6773088", &explicit, &selection, None, None, None, true, true);
        assert_eq!(body["audio"], json!(["en", "sv"]));
        assert_eq!(body["subtitleLanguages"], json!(["sv", "en"]));
        assert_eq!(body["originalLanguage"], json!("en"));
        assert!(crate::playback::validate_request(body).is_ok());

        // Explicit empty subtitleLanguages disables external subtitle lookup instead of falling back.
        let disabled = Content {
            languages: LanguagePreferences {
                audio: None,
                subtitle_languages: Some(Vec::new()),
                original_language: None,
            },
            ..omitted
        };
        let body =
            legacy_playback_body(&headers, "tt6773088", &disabled, &selection, None, None, None, true, true);
        assert!(body.get("subtitleLanguages").is_none());
        assert!(crate::playback::validate_request(body).is_ok());

        // Partial replace overrides preserve omitted language preferences instead of clobbering them.
        let mut merged = LanguagePreferences {
            audio: Some(vec!["en".into()]),
            subtitle_languages: Some(Vec::new()),
            original_language: Some("ja".into()),
        };
        merged.merge_from(LanguagePreferences {
            audio: Some(vec!["sv".into()]),
            subtitle_languages: None,
            original_language: None,
        });
        assert_eq!(
            merged,
            LanguagePreferences {
                audio: Some(vec!["sv".into()]),
                subtitle_languages: Some(Vec::new()),
                original_language: Some("ja".into()),
            }
        );
    }

    #[test]
    fn language_preferences_validation_enforces_remux_bounds() {
        assert!(valid_language_preferences(&LanguagePreferences {
            audio: Some(vec!["en".into(); 8]),
            subtitle_languages: Some(vec!["sv".into(); 8]),
            original_language: Some("en".into()),
        }));
        assert!(!valid_language_preferences(&LanguagePreferences {
            audio: Some(vec!["en".into(); 9]),
            subtitle_languages: None,
            original_language: None,
        }));
        assert!(!valid_language_preferences(&LanguagePreferences {
            audio: None,
            subtitle_languages: Some(vec!["x".repeat(36)]),
            original_language: None,
        }));
        assert!(!valid_language_preferences(&LanguagePreferences {
            audio: None,
            subtitle_languages: None,
            original_language: Some("x".repeat(36)),
        }));
    }

    #[tokio::test]
    async fn heartbeat_checks_ownership_grants_and_session_liveness() {
        let den = crate::den::Den::from_env(|_| String::new(), "", "");
        let hearth =
            Hearth::new(None, None, None, None, den, crate::Limits::default(), crate::Options::default());
        {
            let mut state = hearth.playback.neutral.lock().await;
            state.preparations.insert(
                "prep-one".into(),
                preparation(Prepared::Ready(json!({
                    "url": "/remux/s/abc/sig/master.m3u8",
                    "session": {
                        "id": "abc",
                        "heartbeatUrl": "/remux/s/abc/sig/heartbeat"
                    }
                }))),
            );
            state.sessions.insert("session-one".into(), session());
            let mut closed = session();
            closed.id = "session-closed".into();
            closed.closed = true;
            state.sessions.insert("session-closed".into(), closed);
        }

        assert_eq!(
            heartbeat_url_of(&Prepared::Ready(json!({
                "session": {"heartbeatUrl": "/remux/s/abc/sig/heartbeat"}
            }))),
            Some("/remux/s/abc/sig/heartbeat".to_string())
        );

        let ok = heartbeat(&hearth, &auth(), "session-one").await;
        assert_eq!(ok.status(), StatusCode::OK);
        let ok_body = snapshot(ok).await;
        assert_eq!(serde_json::from_slice::<Value>(&ok_body.body).unwrap(), json!({"alive":true,"v":1}));

        let closed = heartbeat(&hearth, &auth(), "session-closed").await;
        assert_eq!(closed.status(), StatusCode::GONE);

        let missing = heartbeat(&hearth, &auth(), "session-missing").await;
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);

        let other_owner = Auth { owner: "someone-else".into(), ..auth() };
        assert_eq!(heartbeat(&hearth, &other_owner, "session-one").await.status(), StatusCode::FORBIDDEN);

        let no_grant = Auth { grants: CLOSE, ..auth() };
        assert_eq!(heartbeat(&hearth, &no_grant, "session-one").await.status(), StatusCode::FORBIDDEN);
    }

    #[test]
    fn start_at_validates_and_forwards_positive_resume_seconds() {
        assert!(valid_start_at(None));
        assert!(valid_start_at(Some(0.0)));
        assert!(valid_start_at(Some(417.5)));
        assert!(!valid_start_at(Some(-1.0)));
        assert!(!valid_start_at(Some(f64::NAN)));
        assert!(!valid_start_at(Some(f64::INFINITY)));

        let selection = Selection { mode: "explicit".into(), source_option_id: Some("opt-1".into()) };
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-den-client", HeaderValue::from_static("apple-tv"));
        let base = Content {
            imdb: Some("tt33043892".into()),
            season: Some(2),
            episode: Some(7),
            managed_ref: None,
            addon: None,
            languages: LanguagePreferences::default(),
            receiver: None,
            start_at: Some(0.0),
            playable: None,
            max_bitrate: None,
            delivery_mode: None,
            native_player: false,
        };
        let zero =
            legacy_playback_body(&headers, "tt33043892", &base, &selection, None, None, None, false, true);
        assert!(zero.get("startAt").is_none());

        let resumed = Content { start_at: Some(417.0), ..base };
        let body =
            legacy_playback_body(&headers, "tt33043892", &resumed, &selection, None, None, None, false, true);
        assert_eq!(body["startAt"], json!(417.0));
        assert!(crate::playback::validate_request(body).is_ok());
    }

    #[test]
    fn not_found_source_failure_offers_replace_without_retry() {
        let session = session();
        let dead = preparation(Prepared::Unavailable(Failure {
            code: "not_found",
            scope: "source",
            display: "This source is unavailable.",
            retry_at: None,
        }));
        assert_eq!(
            representation(&dead, &auth(), Some(&session))["allowedActions"],
            json!(["close", "replace"])
        );
        assert_eq!(representation(&dead, &auth(), None)["allowedActions"], json!(["close"]));

        let transient = preparation(Prepared::Failed(Failure {
            code: "temporarily_unavailable",
            scope: "source",
            display: "This source is temporarily unavailable.",
            retry_at: None,
        }));
        assert_eq!(
            representation(&transient, &auth(), Some(&session))["allowedActions"],
            json!(["close", "replace", "retry"])
        );
    }

    #[test]
    fn direct_native_gate_and_representation() {
        let headers = |client: &str, version: &str| {
            let mut map = hyper::HeaderMap::new();
            map.insert("x-den-client", HeaderValue::from_str(client).unwrap());
            map.insert("x-den-client-version", HeaderValue::from_str(version).unwrap());
            map
        };
        assert!(!supports_direct_native(&headers("apple-tv", "1533")));
        assert!(!supports_direct_native(&headers("apple-mobile", "1533")));
        assert!(!supports_direct_native(&headers("web", "9999")));
        assert!(supports_direct_native(&headers("apple-tv", "1534")));
        assert!(supports_direct_native(&headers("apple-mobile", "1534")));

        let ready = direct_native_prepared(den_scout::direct_native::DirectNativeOutcome::Ready(
            den_scout::direct_native::DirectNativeResult {
                url: "https://cdn.example/video.mkv".into(),
                filename: "Show.S02E07.1080p.H.264.mkv".into(),
                size: Some(1_500_000_000),
                binge_group: Some("1080p-web-sdr-k83".into()),
            },
        ))
        .expect("ready direct native");
        assert!(is_direct_native(&ready));
        let prep = preparation(ready);
        let value = representation(&prep, &auth(), Some(&session()));
        assert_eq!(value["availability"], "ready");
        assert_eq!(value["delivery"]["url"], "https://cdn.example/video.mkv");
        assert_eq!(value["allowedActions"], json!(["close", "renew", "replace"]));
        assert_eq!(value["tracks"]["audio"], json!([]));
        assert_eq!(value["tracks"]["subtitles"], json!([]));

        let dead = direct_native_prepared(den_scout::direct_native::DirectNativeOutcome::NotFound)
            .expect("not found");
        let dead_rep = representation(&preparation(dead), &auth(), Some(&session()));
        assert_eq!(dead_rep["allowedActions"], json!(["close", "replace"]));
        assert_eq!(dead_rep["failure"]["code"], "not_found");
        assert!(
            direct_native_prepared(den_scout::direct_native::DirectNativeOutcome::FallbackToRemux).is_none()
        );
    }

    #[test]
    fn web_playable_max_bitrate_and_delivery_mode_forward_and_gate_conversion() {
        let selection = Selection { mode: "automatic".into(), source_option_id: None };
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-den-client", HeaderValue::from_static("web"));

        let web_playable = json!({ "h264": 42, "hevcMain": 0, "hdr": false });
        assert!(valid_playable(Some(&web_playable)));
        assert!(!valid_playable(Some(&json!("not-an-object"))));
        assert!(valid_max_bitrate(Some(8_000_000)));
        assert!(!valid_max_bitrate(Some(0)));
        assert_eq!(DeliveryMode::parse(None), Some(None));
        assert_eq!(DeliveryMode::parse(Some("converted")), Some(Some(DeliveryMode::Converted)));
        assert_eq!(DeliveryMode::parse(Some("direct")), Some(Some(DeliveryMode::Direct)));
        assert_eq!(DeliveryMode::parse(Some("auto")), Some(Some(DeliveryMode::Auto)));
        assert_eq!(DeliveryMode::parse(Some("other")), None);

        let converted = Content {
            imdb: Some("tt33043892".into()),
            season: Some(2),
            episode: Some(8),
            managed_ref: None,
            addon: None,
            languages: LanguagePreferences::default(),
            receiver: Some(Receiver::Cast),
            start_at: None,
            playable: Some(web_playable.clone()),
            max_bitrate: Some(8_000_000),
            delivery_mode: Some(DeliveryMode::Converted),
            native_player: false,
        };
        let member_body = legacy_playback_body(
            &headers,
            "tt33043892",
            &converted,
            &selection,
            None,
            None,
            None,
            true,
            true,
        );
        assert_eq!(member_body["playable"], web_playable);
        assert_eq!(member_body["maxBitrate"], json!(8_000_000));
        assert_eq!(member_body["directFailed"], json!(true));
        let (validated, direct_failed, direct_only, _, _) =
            crate::playback::validate_request(member_body).expect("converted web body passes validation");
        assert!(direct_failed && !direct_only);
        assert_eq!(validated["maxBitrate"], json!(8_000_000));

        // Guests (allow_convert = false) cannot force directFailed.
        let guest_body = legacy_playback_body(
            &headers,
            "tt33043892",
            &converted,
            &selection,
            None,
            None,
            None,
            true,
            false,
        );
        assert!(guest_body.get("directFailed").is_none());

        let direct = Content { delivery_mode: Some(DeliveryMode::Direct), ..converted };
        let direct_body =
            legacy_playback_body(&headers, "tt33043892", &direct, &selection, None, None, None, true, true);
        let (_, direct_failed, direct_only, _, _) =
            crate::playback::validate_request(direct_body).expect("direct web body passes validation");
        assert!(!direct_failed && direct_only);

        let ios_native = Content { receiver: None, native_player: true, ..direct };
        let ios_body = legacy_playback_body(
            &headers,
            "tt33043892",
            &ios_native,
            &selection,
            None,
            None,
            None,
            true,
            true,
        );
        assert_eq!(ios_body["player"], json!("native"));
        let (validated, _, _, _, _) =
            crate::playback::validate_request(ios_body).expect("ios native web body passes validation");
        let managed = crate::playback::managed_request(&validated, None).expect("managed request");
        assert!(!managed.receiver, "native web HLS must not be misclassified as a remote receiver");
    }

    #[test]
    fn representation_exposes_delivery_mode_segment_format_can_convert_and_active_audio_index() {
        let session = session();
        let remux = preparation(Prepared::Ready(json!({
            "url": "/remux/s/abc/sig/master.m3u8",
            "session": {
                "id": "abc",
                "expiresAt": 123,
                "audioTrack": 1,
                "audioTracks": [
                    { "language": "pt-BR", "name": "Portuguese" },
                    { "language": "en", "name": "English" }
                ],
                "subtitles": []
            }
        })));
        let remux_rep = representation(&remux, &auth(), Some(&session));
        assert_eq!(remux_rep["delivery"]["mode"], "converted");
        assert_eq!(remux_rep["delivery"]["canConvert"], true);
        assert_eq!(remux_rep["delivery"]["segmentFormat"], "fmp4");
        assert_eq!(
            remux_rep["tracks"]["selection"]["audio"]["active"], remux_rep["tracks"]["audio"][1]["handle"],
            "automatic selection reports the track index Remux actually picked, not audio[0]"
        );

        let managed = preparation(Prepared::Ready(json!({
            "url": "https://cdn.example/stream.m3u8",
            "release": {
                "filename": "Show.S01E02.MULTi.2160p.WEB.H265-SUPPLY.mkv",
                "label": "4K • WEB • 6.0 GB",
                "size": 6_396_402_813u64
            },
            "subtitleResync": { "supported": false, "reason": "managed_delivery" },
            "audioTrack": 0,
            "audioTracks": [{ "language": "en" }],
            "subtitles": []
        })));
        let managed_rep = representation(&managed, &auth(), Some(&session));
        assert_eq!(managed_rep["delivery"]["mode"], "direct");
        assert_eq!(managed_rep["delivery"]["canConvert"], true);
        assert_eq!(managed_rep["delivery"]["segmentFormat"], "ts");
        assert_eq!(
            managed_rep["release"],
            json!({
                "filename": "Show.S01E02.MULTi.2160p.WEB.H265-SUPPLY.mkv",
                "label": "4K • WEB • 6.0 GB",
                "size": 6_396_402_813u64
            })
        );

        let guest_managed = Preparation { can_convert: false, ..managed };
        let guest_rep = representation(&guest_managed, &auth(), Some(&session));
        assert_eq!(guest_rep["delivery"]["canConvert"], false);

        let addon = preparation(Prepared::Ready(json!({
            "url": "https://addon.example/video.mp4",
            "subtitles": []
        })));
        let addon_rep = representation(&addon, &auth(), Some(&session));
        assert_eq!(addon_rep["delivery"]["mode"], "direct");
        assert_eq!(addon_rep["delivery"]["canConvert"], false);
        assert!(addon_rep["delivery"].get("segmentFormat").is_none());
    }

    #[test]
    fn subtitle_toggle_with_active_audio_does_not_mark_audio_changed_and_track_changes_pin_filename() {
        let ready = Prepared::Ready(json!({
            "url": "/remux/s/session1/sig/master.m3u8",
            "release": { "filename": "Crystal.Lake.S01E04.2160p.WEB-DL.mkv", "label": "4K • WEB-DL", "size": 3_300_000_000u64 },
            "session": {
                "sid": "session1",
                "audioTrack": 1,
                "audioTracks": [{ "language": "it" }, { "language": "en" }],
                "subtitles": [{ "language": "en", "name": "English" }]
            }
        }));
        let session = session();
        let tracks = tracks_of(&ready, &session);
        let active_audio = tracks["selection"]["audio"]["active"].as_str().expect("active audio handle");
        let other_audio = tracks["audio"][0]["handle"].as_str().expect("italian audio handle");

        assert!(
            !audio_selection_changed(&ready, &session, active_audio),
            "sending the already-active audio handle during a subtitle toggle must not rebuild the session"
        );
        assert!(
            audio_selection_changed(&ready, &session, other_audio),
            "explicitly picking a different audio track must still trigger a track change"
        );

        let mut body = json!({ "imdb": "tt23148340", "audioTrack": 1 });
        let auto = Selection { mode: "automatic".into(), source_option_id: None };
        pin_release_filename(&mut body, &auto, release_filename_of(&ready));
        assert_eq!(body["filename"], json!("Crystal.Lake.S01E04.2160p.WEB-DL.mkv"));

        let mut explicit_body = json!({ "imdb": "tt23148340", "sourceOptionId": "src_1", "audioTrack": 1 });
        let explicit = Selection { mode: "explicit".into(), source_option_id: Some("src_1".into()) };
        pin_release_filename(&mut explicit_body, &explicit, release_filename_of(&ready));
        assert!(explicit_body.get("filename").is_none());
    }
}
