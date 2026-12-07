//! Opt-in Stremio `player` and `library` activity forwarding (`den-spec` activity-events-v1).
//!
//! Hearth is a bounded, durable delivery service here: clients capture neutral events for profiles
//! that explicitly enabled activity sharing, and Hearth validates consent, deduplicates repeated
//! uploads per `(household, profileId, addon, eventId)`, checks the current addon manifest, maps the
//! event to Stremio's `player`/`library` route without leaking Den identity, and retries transient
//! failures within the Spec bounds.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use blake2::{Blake2s256, Digest};
use bytes::Bytes;
use den_scout::sources::{ActivityDelivery, ManifestDelivery};
use http_body_util::{BodyExt, Limited};
use hyper::{Method, Request, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::application::{json as response_json, Hearth};
use crate::den::{Install, ReadAddon};
use crate::read::ProjectionContext;
use crate::Body;

const CONTRACT: i64 = 1;
const MIN_LIBRARY_WIRE: i64 = 6;
const MIN_APPLE_VERSION: i64 = 1535;
const MIN_WEB_VERSION: i64 = 412;
const MAX_BODY: usize = 64 << 10;
const MAXIMUM_EVENTS: usize = 256;
const MAXIMUM_AGE_MS: u64 = 86_400_000;
const MAX_SAFE_INT: u64 = 9_007_199_254_740_991;
const RETRY_DELAYS_MS: [u64; 6] = [0, 60_000, 300_000, 1_800_000, 7_200_000, 43_200_000];
const MAX_ATTEMPTS: usize = RETRY_DELAYS_MS.len();
const MAX_DEDUPE_IDS: usize = 2048;
#[cfg(test)]
const OFFLINE_RECHECK_MS: u64 = 5_000;

/// Durable activity-forwarding state held by Hearth.
pub(crate) struct Activity {
    state: Mutex<State>,
    file: Option<PathBuf>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
    #[serde(default = "version_one")]
    v: u32,
    #[serde(default)]
    consents: BTreeMap<String, ConsentRecord>,
    #[serde(default)]
    queues: BTreeMap<String, VecDeque<QueuedEvent>>,
    #[serde(default)]
    seen: BTreeMap<String, VecDeque<SeenEvent>>,
    #[serde(skip)]
    running: HashSet<String>,
}

fn version_one() -> u32 {
    1
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScopeConsent {
    pub(crate) enabled: bool,
    pub(crate) generation: u64,
    pub(crate) enabled_at: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ActivityScope {
    Player,
    Library,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConsentRecord {
    household: String,
    profile_id: String,
    addon: String,
    config_digest: String,
    #[serde(default)]
    player: ScopeConsent,
    #[serde(default)]
    library: ScopeConsent,
}

impl ConsentRecord {
    fn scope(&self, scope: ActivityScope) -> ScopeConsent {
        match scope {
            ActivityScope::Player => self.player,
            ActivityScope::Library => self.library,
        }
    }

    fn scope_mut(&mut self, scope: ActivityScope) -> &mut ScopeConsent {
        match scope {
            ActivityScope::Player => &mut self.player,
            ActivityScope::Library => &mut self.library,
        }
    }

    fn is_eligible(&self, event: &ActivityEvent, config_digest: &str) -> bool {
        if self.config_digest != config_digest {
            return false;
        }
        let scope = self.scope(event.kind.scope());
        scope.enabled
            && scope.generation > 0
            && event.consent_generation == scope.generation
            && event.occurred_at >= scope.enabled_at
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SeenEvent {
    event_id: String,
    seen_at: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueuedEvent {
    event: ActivityEvent,
    /// Sealed `/den/<config>` segment (only persisted when sealing is enabled).
    sealed_config: String,
    /// Digest of the configured addon URL at capture time; detects reconfiguration without storing URLs.
    config_digest: String,
    attempts: usize,
    next_attempt_at: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum EventKind {
    Play,
    Progress,
    Watched,
    Unwatched,
    Save,
    Remove,
}

impl EventKind {
    fn scope(self) -> ActivityScope {
        match self {
            Self::Play | Self::Progress => ActivityScope::Player,
            Self::Watched | Self::Unwatched | Self::Save | Self::Remove => ActivityScope::Library,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ProgressState {
    Playing,
    Paused,
    Stopped,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ContentIdentity {
    pub(crate) namespace: String,
    #[serde(rename = "type")]
    pub(crate) kind_type: String,
    pub(crate) id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VideoIdentity {
    pub(crate) content: ContentIdentity,
    pub(crate) id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ActivityLocator {
    #[serde(rename = "type")]
    pub(crate) kind_type: String,
    pub(crate) content_id: String,
    #[serde(default)]
    pub(crate) video_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ActivityEvent {
    pub(crate) v: u32,
    pub(crate) event_id: String,
    pub(crate) profile_id: String,
    pub(crate) addon: String,
    pub(crate) kind: EventKind,
    pub(crate) occurred_at: u64,
    pub(crate) content: ContentIdentity,
    #[serde(default)]
    pub(crate) video: Option<VideoIdentity>,
    pub(crate) locator: ActivityLocator,
    #[serde(default)]
    pub(crate) state: Option<ProgressState>,
    #[serde(default)]
    pub(crate) position_millis: Option<u64>,
    #[serde(default)]
    pub(crate) duration_millis: Option<u64>,
    pub(crate) consent_generation: u64,
    #[serde(default)]
    pub(crate) policy_allowed: Option<bool>,
}

/// Mapped Stremio `player` or `library` request before URL assembly.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StremioRequest {
    pub(crate) resource: &'static str,
    pub(crate) kind_type: String,
    pub(crate) id: String,
    pub(crate) extra: Vec<(String, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DispatchOutcome {
    Delivered,
    #[cfg(test)]
    Offline,
    Retryable,
    Terminal,
}

#[async_trait]
pub(crate) trait Sender: Send + Sync {
    async fn fetch_manifest(&self, addon: &ReadAddon) -> ManifestDelivery;
    async fn send(&self, addon: &ReadAddon, url: reqwest::Url) -> DispatchOutcome;
}

struct NetworkSender;

#[async_trait]
impl Sender for NetworkSender {
    async fn fetch_manifest(&self, addon: &ReadAddon) -> ManifestDelivery {
        let Some(url) = crate::read::resource_url(addon, &["manifest.json"], &[]) else {
            return ManifestDelivery::Terminal;
        };
        den_scout::sources::new_source_client().fetch_manifest(url).await
    }

    async fn send(&self, _addon: &ReadAddon, url: reqwest::Url) -> DispatchOutcome {
        match den_scout::sources::new_source_client().deliver_activity(url).await {
            ActivityDelivery::Delivered => DispatchOutcome::Delivered,
            ActivityDelivery::Retryable => DispatchOutcome::Retryable,
            ActivityDelivery::Terminal => DispatchOutcome::Terminal,
        }
    }
}

#[cfg(test)]
#[derive(Clone)]
pub(crate) struct TestSender(pub(crate) Arc<dyn Sender>);

impl Activity {
    pub(crate) fn new(file: Option<PathBuf>) -> Self {
        let mut state = file.as_deref().map(load).unwrap_or_default();
        state.running.clear();
        Self { state: Mutex::new(state), file }
    }

    pub(crate) fn summary(&self) -> String {
        let state = self.lock();
        let queued: usize = state.queues.values().map(VecDeque::len).sum();
        let persisted = self
            .file
            .as_ref()
            .map_or_else(|| "ram only".to_owned(), |path| path.display().to_string());
        format!("activity: {} consent(s), {} queued ({persisted})", state.consents.len(), queued)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    /// Serialize every in-place state update and its atomic disk write under the mutex so
    /// concurrent events, settings changes, and delivery completions can never clobber one another
    /// or leave a queue stuck in `running`.
    fn mutate<R>(&self, f: impl FnOnce(&mut State) -> (R, bool)) -> R {
        let mut state = self.lock();
        let (result, persist) = f(&mut state);
        if persist {
            self.persist_locked(&state);
        }
        result
    }

    fn persist_locked(&self, state: &State) {
        if let Some(file) = &self.file {
            if let Ok(bytes) = serde_json::to_vec(state) {
                if let Err(error) = write_private(file, &bytes) {
                    eprintln!("activity: couldn't persist {}: {error}", file.display());
                }
            }
        }
    }
}

pub(crate) fn start(hearth: Arc<Hearth>) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(15));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            tick(&hearth, now_ms()).await;
        }
    });
}

pub(crate) fn capabilities(method: &Method, headers: &hyper::HeaderMap) -> Response<Body> {
    if *method == Method::OPTIONS {
        return stamped(preflight());
    }
    if !matches!(*method, Method::GET | Method::HEAD) {
        return stamped(den_http::json(
            StatusCode::METHOD_NOT_ALLOWED,
            &json!({"error":"method_not_allowed"}),
            &[("allow", "GET, HEAD, OPTIONS"), ("cache-control", "no-store")],
        ));
    }
    stamped(gate(headers))
}

pub(crate) async fn handle<B>(
    hearth: &Arc<Hearth>,
    config: &str,
    operation: &str,
    req: Request<B>,
) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    #[cfg(test)]
    let sender: Option<Arc<dyn Sender>> = req.extensions().get::<TestSender>().map(|s| s.0.clone());
    #[cfg(not(test))]
    let sender: Option<Arc<dyn Sender>> = None;

    stamped(handle_inner(hearth, config, operation, req, sender).await)
}

async fn handle_inner<B>(
    hearth: &Arc<Hearth>,
    config: &str,
    operation: &str,
    req: Request<B>,
    sender: Option<Arc<dyn Sender>>,
) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    if req.method() == Method::OPTIONS {
        return preflight();
    }
    if operation == "capabilities" {
        if matches!(*req.method(), Method::GET | Method::HEAD) {
            return gate(req.headers());
        }
        return den_http::json(
            StatusCode::METHOD_NOT_ALLOWED,
            &json!({"error":"method_not_allowed"}),
            &[("allow", "GET, HEAD, OPTIONS"), ("cache-control", "no-store")],
        );
    }
    if !matches!(operation, "settings" | "events") {
        return response_json(StatusCode::NOT_FOUND, &json!({"error":"not_found"}));
    }
    if req.method() != Method::POST {
        return den_http::json(
            StatusCode::METHOD_NOT_ALLOWED,
            &json!({"error":"method_not_allowed"}),
            &[("allow", "POST, OPTIONS"), ("cache-control", "no-store")],
        );
    }
    let gated = gate(req.headers());
    if !gated.status().is_success() {
        return gated;
    }
    let install = match hearth.den.open(config) {
        Ok(install) => install,
        Err(_) => return response_json(StatusCode::BAD_REQUEST, &json!({"error":"bad_config"})),
    };
    let context = req.extensions().get::<ProjectionContext>().cloned();
    let bytes = match Limited::new(req.into_body(), MAX_BODY).collect().await {
        Ok(body) => body.to_bytes(),
        Err(_) => return response_json(StatusCode::PAYLOAD_TOO_LARGE, &json!({"error":"body_too_large"})),
    };
    let now = now_ms();
    match operation {
        "settings" => handle_settings(hearth, config, &install, context.as_ref(), &bytes, now),
        "events" => handle_event(hearth, config, &install, context.as_ref(), &bytes, now, sender).await,
        _ => response_json(StatusCode::NOT_FOUND, &json!({"error":"not_found"})),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SettingsRequest {
    profile_id: String,
    #[serde(default)]
    addon: Option<String>,
    #[serde(default)]
    scope: Option<ActivityScope>,
    #[serde(default)]
    enabled: Option<bool>,
}

fn handle_settings(
    hearth: &Arc<Hearth>,
    config: &str,
    install: &Install,
    context: Option<&ProjectionContext>,
    bytes: &[u8],
    now: u64,
) -> Response<Body> {
    let Ok(request) = serde_json::from_slice::<SettingsRequest>(bytes) else {
        return response_json(StatusCode::BAD_REQUEST, &json!({"error":"bad_request"}));
    };
    if !valid_profile_id(&request.profile_id) {
        return response_json(StatusCode::BAD_REQUEST, &json!({"error":"bad_profile_id"}));
    }
    if is_visitor(&request.profile_id) {
        return response_json(StatusCode::FORBIDDEN, &json!({"error":"visitor_disallowed"}));
    }
    let is_mutation = request.addon.is_some() || request.scope.is_some() || request.enabled.is_some();
    if let Some(ctx) = context {
        if ctx.role.as_deref() == Some("visitor") || is_visitor(&ctx.profile_id) {
            return response_json(StatusCode::FORBIDDEN, &json!({"error":"visitor_disallowed"}));
        }
        let cross_profile = request.profile_id != ctx.profile_id;
        let allowed = match ctx.role.as_deref() {
            Some("owner") => true,
            Some("adult") => !cross_profile,
            Some("kid") => !is_mutation && !cross_profile,
            Some(_) => false,
            None => {
                // Backward-compatible fallback when an older Edge caller omits `role`.
                let restricted = ctx.content_policy.maximum_age.is_some()
                    || ctx.content_policy.unknown_ratings == "block";
                !restricted || (!is_mutation && !cross_profile)
            }
        };
        if !allowed {
            return response_json(StatusCode::FORBIDDEN, &json!({"error":"profile_forbidden"}));
        }
    }

    let household = household_key(config, install);
    if !is_mutation {
        let settings = hearth.activity.mutate(|state| {
            let changed = reconcile_install_locked(state, &household, &install.addons);
            let settings: Vec<Value> = install
                .addons
                .iter()
                .map(|addon| {
                    let key = queue_key(&household, &request.profile_id, &addon.authority);
                    let digest = url_digest(&addon.url);
                    let (player, library) = match state.consents.get(&key) {
                        Some(record) if record.config_digest == digest => (record.player, record.library),
                        Some(record) => (
                            ScopeConsent { enabled: false, ..record.player },
                            ScopeConsent { enabled: false, ..record.library },
                        ),
                        None => (ScopeConsent::default(), ScopeConsent::default()),
                    };
                    json!({
                        "addon": addon.authority,
                        "player": player,
                        "library": library,
                    })
                })
                .collect();
            (settings, changed)
        });
        return response_json(
            StatusCode::OK,
            &json!({"v":1,"profileId":request.profile_id,"settings":settings}),
        );
    }

    let (Some(addon_id), Some(scope), Some(enabled)) = (request.addon, request.scope, request.enabled) else {
        return response_json(StatusCode::BAD_REQUEST, &json!({"error":"bad_request"}));
    };
    if !valid_addon_authority(&addon_id) {
        return response_json(StatusCode::BAD_REQUEST, &json!({"error":"bad_addon"}));
    }
    let Some(addon) = install.addons.iter().find(|addon| addon.authority == addon_id) else {
        hearth.activity.mutate(|state| ((), reconcile_install_locked(state, &household, &install.addons)));
        return response_json(StatusCode::NOT_FOUND, &json!({"error":"addon_not_found"}));
    };
    let digest = url_digest(&addon.url);
    let key = queue_key(&household, &request.profile_id, &addon.authority);

    let updated = hearth.activity.mutate(|state| {
        let mut changed = reconcile_install_locked(state, &household, &install.addons);
        let record = state.consents.entry(key.clone()).or_insert_with(|| ConsentRecord {
            household: household.clone(),
            profile_id: request.profile_id.clone(),
            addon: addon.authority.clone(),
            config_digest: digest.clone(),
            player: ScopeConsent::default(),
            library: ScopeConsent::default(),
        });
        let mut reconfigured = false;
        if record.config_digest != digest {
            // Reconfigured addon: disable both scopes before applying the new explicit setting.
            record.config_digest = digest.clone();
            if record.player.enabled {
                record.player.generation = record.player.generation.saturating_add(1);
                record.player.enabled = false;
            }
            if record.library.enabled {
                record.library.generation = record.library.generation.saturating_add(1);
                record.library.enabled = false;
            }
            reconfigured = true;
            changed = true;
        }
        let target = record.scope_mut(scope);
        // Repeat of an identical enabled/disabled state on the same config is idempotent so retries
        // cannot advance generation or invalidate in-flight events.
        if reconfigured || target.enabled != enabled || (enabled && target.generation == 0) {
            target.generation = target.generation.saturating_add(1);
            target.enabled = enabled;
            if enabled {
                target.enabled_at = now;
            }
            changed = true;
        }
        let updated = record.clone();

        if changed {
            drain_ineligible_locked(state, &key, &updated);
        }
        (updated, changed)
    });

    response_json(
        StatusCode::OK,
        &json!({
            "v": 1,
            "profileId": updated.profile_id,
            "addon": updated.addon,
            "player": updated.player,
            "library": updated.library,
        }),
    )
}

async fn handle_event(
    hearth: &Arc<Hearth>,
    config: &str,
    install: &Install,
    context: Option<&ProjectionContext>,
    bytes: &[u8],
    now: u64,
    sender: Option<Arc<dyn Sender>>,
) -> Response<Body> {
    let Ok(event) = serde_json::from_slice::<ActivityEvent>(bytes) else {
        return response_json(StatusCode::BAD_REQUEST, &json!({"error":"bad_event"}));
    };
    if let Err((status, code)) = validate_event(&event) {
        return response_json(status, &json!({"error":code}));
    }
    if let Some(ctx) = context {
        if ctx.role.as_deref() == Some("visitor") || is_visitor(&ctx.profile_id) {
            return response_json(StatusCode::FORBIDDEN, &json!({"error":"visitor_disallowed"}));
        }
        if event.profile_id != ctx.profile_id {
            return response_json(StatusCode::FORBIDDEN, &json!({"error":"profile_mismatch"}));
        }
    }
    let household = household_key(config, install);
    if event.policy_allowed == Some(false) {
        hearth.activity.mutate(|state| ((), reconcile_install_locked(state, &household, &install.addons)));
        return response_json(
            StatusCode::OK,
            &json!({"v":1,"eventId":event.event_id,"status":"settled","reason":"policy_disallowed"}),
        );
    }
    let Some(addon) = install.addons.iter().find(|addon| addon.authority == event.addon) else {
        hearth.activity.mutate(|state| ((), reconcile_install_locked(state, &household, &install.addons)));
        return response_json(
            StatusCode::OK,
            &json!({"v":1,"eventId":event.event_id,"status":"settled","reason":"addon_removed"}),
        );
    };

    let digest = url_digest(&addon.url);
    let key = queue_key(&household, &event.profile_id, &event.addon);
    let event_id = event.event_id.clone();

    enum EnqueueResult {
        Duplicate,
        Settled(&'static str),
        Queued,
    }

    let result = hearth.activity.mutate(|state| {
        let mut changed = reconcile_install_locked(state, &household, &install.addons);
        if state
            .seen
            .get(&key)
            .is_some_and(|seen| seen.iter().any(|entry| entry.event_id == event.event_id))
        {
            return (EnqueueResult::Duplicate, changed);
        }
        if now > event.occurred_at.saturating_add(MAXIMUM_AGE_MS) {
            record_seen(&mut state.seen, &key, &event.event_id, now);
            return (EnqueueResult::Settled("expired"), true);
        }
        let eligible = state
            .consents
            .get(&key)
            .is_some_and(|consent| consent.is_eligible(&event, &digest));
        if !eligible {
            return (EnqueueResult::Settled("ineligible"), changed);
        }

        record_seen(&mut state.seen, &key, &event.event_id, now);
        let is_running = state.running.contains(&key);
        let queue = state.queues.entry(key.clone()).or_default();
        while queue.len() >= MAXIMUM_EVENTS {
            if is_running && queue.len() > 1 {
                queue.remove(1);
            } else {
                queue.pop_front();
            }
        }
        queue.push_back(QueuedEvent {
            event,
            sealed_config: config.to_owned(),
            config_digest: digest,
            attempts: 0,
            next_attempt_at: now,
        });
        changed = true;
        (EnqueueResult::Queued, changed)
    });

    match result {
        EnqueueResult::Duplicate => {
            response_json(StatusCode::OK, &json!({"v":1,"eventId":event_id,"status":"duplicate"}))
        }
        EnqueueResult::Settled(reason) => response_json(
            StatusCode::OK,
            &json!({"v":1,"eventId":event_id,"status":"settled","reason":reason}),
        ),
        EnqueueResult::Queued => {
            if let Some(sender) = sender {
                tick_queue_with(sender.as_ref(), hearth, &key, now).await;
            } else {
                let hearth = hearth.clone();
                let key = key.clone();
                tokio::spawn(async move {
                    tick_queue_with(&NetworkSender, &hearth, &key, now).await;
                });
            }
            response_json(StatusCode::ACCEPTED, &json!({"v":1,"eventId":event_id,"status":"queued"}))
        }
    }
}

/// Pure Stremio adapter mapping (`spec/wire/activity-events-v1.md` §4).
/// Preserves original opaque locator IDs and millisecond units; adds no Den identity or profile fields.
pub(crate) fn map_stremio_request(event: &ActivityEvent) -> Option<StremioRequest> {
    match event.kind {
        EventKind::Play => {
            let video_id = event.locator.video_id.as_ref()?;
            let position = event.position_millis?;
            let duration = event.duration_millis?;
            Some(StremioRequest {
                resource: "player",
                kind_type: event.locator.kind_type.clone(),
                id: video_id.clone(),
                extra: vec![
                    ("action".to_owned(), "start".to_owned()),
                    ("currentTime".to_owned(), position.to_string()),
                    ("duration".to_owned(), duration.to_string()),
                ],
            })
        }
        EventKind::Progress => {
            let video_id = event.locator.video_id.as_ref()?;
            let position = event.position_millis?;
            let duration = event.duration_millis?;
            let action = match event.state? {
                ProgressState::Playing => "start",
                ProgressState::Paused => "pause",
                ProgressState::Stopped => "stop",
            };
            Some(StremioRequest {
                resource: "player",
                kind_type: event.locator.kind_type.clone(),
                id: video_id.clone(),
                extra: vec![
                    ("action".to_owned(), action.to_owned()),
                    ("currentTime".to_owned(), position.to_string()),
                    ("duration".to_owned(), duration.to_string()),
                ],
            })
        }
        EventKind::Watched | EventKind::Unwatched => {
            let action = if event.kind == EventKind::Watched { "watched" } else { "unwatched" };
            let mut extra = vec![("action".to_owned(), action.to_owned())];
            if let Some(video_id) = &event.locator.video_id {
                extra.push(("videoId".to_owned(), video_id.clone()));
            }
            Some(StremioRequest {
                resource: "library",
                kind_type: event.locator.kind_type.clone(),
                id: event.locator.content_id.clone(),
                extra,
            })
        }
        EventKind::Save | EventKind::Remove => {
            let action = if event.kind == EventKind::Save { "libraryAdd" } else { "libraryRemove" };
            Some(StremioRequest {
                resource: "library",
                kind_type: event.locator.kind_type.clone(),
                id: event.locator.content_id.clone(),
                extra: vec![("action".to_owned(), action.to_owned())],
            })
        }
    }
}

pub(crate) async fn tick(hearth: &Arc<Hearth>, now: u64) {
    tick_with(&NetworkSender, hearth, now).await;
}

pub(crate) async fn tick_with(sender: &dyn Sender, hearth: &Arc<Hearth>, now: u64) {
    let keys: Vec<String> = {
        let state = hearth.activity.lock();
        state.queues.keys().cloned().collect()
    };
    for key in keys {
        tick_queue_with(sender, hearth, &key, now).await;
    }
}

async fn tick_queue_with(sender: &dyn Sender, hearth: &Arc<Hearth>, key: &str, now: u64) {
    loop {
        let work = claim_head(hearth, key, now);
        let Some((queued, addon)) = work else {
            return;
        };
        let outcome = deliver_one(sender, &addon, &queued.event).await;
        let advance = finish_head(hearth, key, &queued.event.event_id, outcome, now);
        if !advance {
            return;
        }
    }
}

fn claim_head(hearth: &Arc<Hearth>, key: &str, now: u64) -> Option<(QueuedEvent, ReadAddon)> {
    hearth.activity.mutate(|state| {
        if state.running.contains(key) {
            return (None, false);
        }
        let mut changed = false;
        loop {
            let Some(front) = state.queues.get(key).and_then(VecDeque::front).cloned() else {
                if state.queues.get(key).is_some_and(VecDeque::is_empty) {
                    state.queues.remove(key);
                    changed = true;
                }
                return (None, changed);
            };
            if now > front.event.occurred_at.saturating_add(MAXIMUM_AGE_MS) {
                if let Some(queue) = state.queues.get_mut(key) {
                    queue.pop_front();
                }
                changed = true;
                continue;
            }
            let consent_ok = state
                .consents
                .get(key)
                .is_some_and(|consent| consent.is_eligible(&front.event, &front.config_digest));
            if !consent_ok {
                if let Some(queue) = state.queues.get_mut(key) {
                    queue.pop_front();
                }
                changed = true;
                continue;
            }
            let addon = hearth
                .den
                .open(&front.sealed_config)
                .ok()
                .and_then(|install| install.addons.into_iter().find(|a| a.authority == front.event.addon))
                .filter(|addon| url_digest(&addon.url) == front.config_digest);
            let Some(addon) = addon else {
                if let Some(queue) = state.queues.get_mut(key) {
                    queue.pop_front();
                }
                changed = true;
                continue;
            };
            if front.next_attempt_at > now {
                return (None, changed);
            }
            state.running.insert(key.to_owned());
            return (Some((front, addon)), changed);
        }
    })
}

async fn deliver_one(sender: &dyn Sender, addon: &ReadAddon, event: &ActivityEvent) -> DispatchOutcome {
    let Some(mapped) = map_stremio_request(event) else {
        return DispatchOutcome::Terminal;
    };
    let manifest = match sender.fetch_manifest(addon).await {
        ManifestDelivery::Loaded(manifest) => manifest,
        ManifestDelivery::Retryable => return DispatchOutcome::Retryable,
        ManifestDelivery::Terminal => return DispatchOutcome::Terminal,
    };
    if crate::read::resource_allowed(&manifest, mapped.resource, &mapped.kind_type, Some(&mapped.id)).is_err()
    {
        return DispatchOutcome::Terminal;
    }
    let Some(url) = crate::read::resource_url(
        addon,
        &[mapped.resource, &mapped.kind_type, &mapped.id],
        &mapped.extra,
    ) else {
        return DispatchOutcome::Terminal;
    };
    sender.send(addon, url).await
}

/// Settles or reschedules the head of `key`. Returns `true` when the head settled and the next
/// queued event may be attempted immediately.
fn finish_head(
    hearth: &Arc<Hearth>,
    key: &str,
    event_id: &str,
    outcome: DispatchOutcome,
    now: u64,
) -> bool {
    hearth.activity.mutate(|state| {
        state.running.remove(key);
        let mut advance = false;
        let mut changed = false;
        if let Some(queue) = state.queues.get_mut(key) {
            if queue.front().is_some_and(|head| head.event.event_id == event_id) {
                changed = true;
                match outcome {
                    DispatchOutcome::Delivered | DispatchOutcome::Terminal => {
                        queue.pop_front();
                        advance = true;
                    }
                    #[cfg(test)]
                    DispatchOutcome::Offline => {
                        // Offline detection does not consume an HTTP attempt.
                        if let Some(head) = queue.front_mut() {
                            head.next_attempt_at = now.saturating_add(OFFLINE_RECHECK_MS);
                        }
                    }
                    DispatchOutcome::Retryable => {
                        if let Some(head) = queue.front_mut() {
                            head.attempts += 1;
                            let expires_at = head.event.occurred_at.saturating_add(MAXIMUM_AGE_MS);
                            if head.attempts < MAX_ATTEMPTS {
                                let next = now.saturating_add(RETRY_DELAYS_MS[head.attempts]);
                                if next <= expires_at {
                                    head.next_attempt_at = next;
                                } else {
                                    queue.pop_front();
                                    advance = true;
                                }
                            } else {
                                queue.pop_front();
                                advance = true;
                            }
                        }
                    }
                }
            }
            if queue.is_empty() {
                state.queues.remove(key);
                changed = true;
            }
        }
        (advance, changed)
    })
}

/// Whenever Hearth observes a household's current `install.addons`, disable consent and drop queued
/// non-running retries for any addon in that household that was removed or reconfigured to a new URL.
fn reconcile_install_locked(state: &mut State, household: &str, addons: &[ReadAddon]) -> bool {
    let mut changed = false;
    let affected_keys: Vec<(String, Option<String>)> = state
        .consents
        .iter()
        .filter(|(_, record)| record.household == household)
        .filter_map(|(key, record)| {
            match addons.iter().find(|addon| addon.authority == record.addon) {
                Some(addon) => {
                    let current = url_digest(&addon.url);
                    (record.config_digest != current).then(|| (key.clone(), Some(current)))
                }
                None => (!record.config_digest.is_empty()
                    || record.player.enabled
                    || record.library.enabled
                    || state.queues.contains_key(key))
                .then(|| (key.clone(), None)),
            }
        })
        .collect();

    for (key, next_digest) in affected_keys {
        if let Some(record) = state.consents.get_mut(&key) {
            if record.player.enabled {
                record.player.generation = record.player.generation.saturating_add(1);
                record.player.enabled = false;
            }
            if record.library.enabled {
                record.library.generation = record.library.generation.saturating_add(1);
                record.library.enabled = false;
            }
            record.config_digest = next_digest.unwrap_or_default();
            let snapshot = record.clone();
            drain_ineligible_locked(state, &key, &snapshot);
            changed = true;
        }
    }
    changed
}

fn drain_ineligible_locked(state: &mut State, key: &str, consent: &ConsentRecord) {
    let is_running = state.running.contains(key);
    if let Some(queue) = state.queues.get_mut(key) {
        let mut retained = VecDeque::with_capacity(queue.len());
        for (index, item) in queue.drain(..).enumerate() {
            if (is_running && index == 0) || consent.is_eligible(&item.event, &item.config_digest) {
                retained.push_back(item);
            }
        }
        if retained.is_empty() {
            state.queues.remove(key);
        } else {
            *queue = retained;
        }
    }
}

fn validate_event(event: &ActivityEvent) -> Result<(), (StatusCode, &'static str)> {
    if event.v != 1
        || event.event_id.is_empty()
        || event.event_id.len() > 128
        || !valid_profile_id(&event.profile_id)
        || !valid_addon_authority(&event.addon)
        || event.occurred_at > MAX_SAFE_INT
        || event.consent_generation == 0
        || !valid_content(&event.content)
        || event.locator.kind_type.is_empty()
        || event.locator.kind_type.len() > 128
        || event.locator.content_id.is_empty()
        || event.locator.content_id.len() > 4096
    {
        return Err((StatusCode::BAD_REQUEST, "bad_event"));
    }
    if is_visitor(&event.profile_id) {
        return Err((StatusCode::FORBIDDEN, "visitor_disallowed"));
    }
    if let Some(video) = &event.video {
        if video.content != event.content || video.id.is_empty() || video.id.len() > 4096 {
            return Err((StatusCode::BAD_REQUEST, "bad_event"));
        }
    }
    let has_video = event.video.is_some();
    let has_locator_video = event
        .locator
        .video_id
        .as_ref()
        .is_some_and(|value| !value.is_empty() && value.len() <= 4096);
    if event.locator.video_id.is_some() != has_locator_video || has_video != has_locator_video {
        return Err((StatusCode::BAD_REQUEST, "bad_event"));
    }
    match event.kind {
        EventKind::Play => {
            if !has_video
                || event.state.is_some()
                || event.position_millis.is_none_or(|value| value > MAX_SAFE_INT)
                || event.duration_millis.is_none_or(|value| value > MAX_SAFE_INT)
            {
                return Err((StatusCode::BAD_REQUEST, "bad_event"));
            }
        }
        EventKind::Progress => {
            if !has_video
                || event.state.is_none()
                || event.position_millis.is_none_or(|value| value > MAX_SAFE_INT)
                || event.duration_millis.is_none_or(|value| value > MAX_SAFE_INT)
            {
                return Err((StatusCode::BAD_REQUEST, "bad_event"));
            }
        }
        EventKind::Watched | EventKind::Unwatched => {
            if event.state.is_some() || event.position_millis.is_some() || event.duration_millis.is_some() {
                return Err((StatusCode::BAD_REQUEST, "bad_event"));
            }
        }
        EventKind::Save | EventKind::Remove => {
            if has_video
                || event.state.is_some()
                || event.position_millis.is_some()
                || event.duration_millis.is_some()
            {
                return Err((StatusCode::BAD_REQUEST, "bad_event"));
            }
        }
    }
    Ok(())
}

fn valid_content(content: &ContentIdentity) -> bool {
    let valid_ns = content.namespace == "tmdb" || valid_addon_authority(&content.namespace);
    valid_ns
        && !content.kind_type.is_empty()
        && content.kind_type.len() <= 128
        && !content.id.is_empty()
        && content.id.len() <= 4096
}

fn valid_profile_id(profile_id: &str) -> bool {
    !profile_id.is_empty()
        && profile_id.len() <= 128
        && profile_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
}

fn is_visitor(profile_id: &str) -> bool {
    let lower = profile_id.to_ascii_lowercase();
    lower == "visitor" || lower.starts_with("visitor-") || lower.starts_with("visitor:")
}

fn valid_addon_authority(authority: &str) -> bool {
    authority.strip_prefix("addon:").is_some_and(|hex| {
        hex.len() == 32 && hex.bytes().all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    })
}

fn household_key(config: &str, install: &Install) -> String {
    if let Some(iid) = install.iid.as_deref().filter(|value| !value.is_empty()) {
        format!("iid:{iid}")
    } else {
        format!("cfg:{}", hex_digest(b"den-activity-household-v1\0", config.as_bytes()))
    }
}

fn url_digest(url: &str) -> String {
    hex_digest(b"den-activity-addon-url-v1\0", url.as_bytes())
}

fn hex_digest(domain: &[u8], payload: &[u8]) -> String {
    let mut hasher = Blake2s256::new();
    hasher.update(domain);
    hasher.update(payload);
    let mut out = String::with_capacity(64);
    for byte in hasher.finalize() {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn queue_key(household: &str, profile_id: &str, addon: &str) -> String {
    format!("{household}|{profile_id}|{addon}")
}

fn record_seen(seen_map: &mut BTreeMap<String, VecDeque<SeenEvent>>, key: &str, event_id: &str, now: u64) {
    let entries = seen_map.entry(key.to_owned()).or_default();
    entries.push_back(SeenEvent { event_id: event_id.to_owned(), seen_at: now });
    while entries.len() > MAX_DEDUPE_IDS {
        entries.pop_front();
    }
}

fn stamped(mut response: Response<Body>) -> Response<Body> {
    den_http::cors_stamp(response.headers_mut(), "Content-Type, Retry-After");
    response
}

fn preflight() -> Response<Body> {
    Response::builder()
        .status(StatusCode::NO_CONTENT)
        .header("access-control-allow-methods", "GET, HEAD, POST, OPTIONS")
        .header(
            "access-control-allow-headers",
            "content-type, x-den-addon-activity, x-den-client, x-den-client-version, x-den-library-wire, x-den-interface-locale",
        )
        .header("access-control-max-age", "86400")
        .header("cache-control", "public, max-age=86400")
        .body(den_http::full(""))
        .expect("static activity preflight")
}

fn gate(headers: &hyper::HeaderMap) -> Response<Body> {
    let product = header(headers, "x-den-client").unwrap_or("");
    let minimum = match product {
        "apple-tv" | "apple-mobile" => MIN_APPLE_VERSION,
        "web" => MIN_WEB_VERSION,
        _ => 0,
    };
    let body = json!({
        "v": 1,
        "addonActivity": 1,
        "minimumClientVersion": minimum,
        "minimumLibraryWire": MIN_LIBRARY_WIRE,
    });
    let accepted = minimum > 0
        && integer_header(headers, "x-den-client-version").is_some_and(|value| value >= minimum)
        && integer_header(headers, "x-den-addon-activity") == Some(CONTRACT)
        && integer_header(headers, "x-den-library-wire").is_some_and(|value| value >= MIN_LIBRARY_WIRE);
    if accepted {
        response_json(StatusCode::OK, &body)
    } else {
        let mut body = body;
        body["error"] = json!("update_required");
        response_json(StatusCode::UPGRADE_REQUIRED, &body)
    }
}

fn header<'a>(headers: &'a hyper::HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

fn integer_header(headers: &hyper::HeaderMap, name: &str) -> Option<i64> {
    header(headers, name)?.parse::<i64>().ok().filter(|value| *value >= 0)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
}

fn load(file: &Path) -> State {
    match std::fs::read(file) {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
            eprintln!("activity: {} is unreadable ({error}); starting empty", file.display());
            State::default()
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => State::default(),
        Err(error) => {
            eprintln!("activity: couldn't read {} ({error}); starting empty", file.display());
            State::default()
        }
    }
}

fn write_private(file: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let temporary = file.with_extension("json.tmp");
    let mut output =
        std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&temporary)?;
    output.write_all(bytes)?;
    output.sync_all()?;
    std::fs::rename(temporary, file)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use http_body_util::Full;

    use crate::application::{Limits, Options};
    use crate::den::Den;
    use crate::read::{ContentPolicy, ProjectionContext};

    const ADDON_A: &str = "addon:11111111111111111111111111111111";
    const ADDON_B: &str = "addon:22222222222222222222222222222222";
    const HEX_A: &str = "11111111111111111111111111111111";
    const HEX_B: &str = "22222222222222222222222222222222";

    const IID_A: &str = "s6fLT-p0FJKZgbkp3iEs2w";
    const IID_B: &str = "AAAAAAAAAAAAAAAAAAAAAA";

    fn plain_config(iid: &str, addons: &[(&str, &str)]) -> String {
        let entries: Vec<Value> =
            addons.iter().map(|(hex, url)| json!({"authority":hex,"url":url})).collect();
        let body = json!({"iid":iid,"ep":0,"addons":entries});
        URL_SAFE_NO_PAD.encode(body.to_string().as_bytes())
    }

    fn test_hearth(file: Option<PathBuf>) -> Arc<Hearth> {
        let den = Den::from_env(|_| String::new(), "", "");
        Hearth::new(None, None, None, None, den, Limits::default(), Options { activity_file: file, ..Options::default() })
    }

    fn activity_headers(
        product: &str,
        client_version: i64,
        contract: i64,
        wire: i64,
    ) -> hyper::HeaderMap {
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-den-client", product.parse().unwrap());
        headers.insert("x-den-client-version", client_version.to_string().parse().unwrap());
        headers.insert("x-den-addon-activity", contract.to_string().parse().unwrap());
        headers.insert("x-den-library-wire", wire.to_string().parse().unwrap());
        headers.insert("content-type", "application/json".parse().unwrap());
        headers
    }

    fn post_request(
        body: &Value,
        sender: Option<Arc<dyn Sender>>,
        context: Option<ProjectionContext>,
    ) -> Request<Full<Bytes>> {
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri("/den/cfg/activity/events")
            .header("x-den-client", "apple-tv")
            .header("x-den-client-version", "1535")
            .header("x-den-addon-activity", "1")
            .header("x-den-library-wire", "6")
            .header("content-type", "application/json");
        if let Some(ctx) = context {
            builder = builder.extension(ctx);
        }
        if let Some(sender) = sender {
            builder = builder.extension(TestSender(sender));
        }
        builder.body(Full::new(Bytes::from(serde_json::to_vec(body).unwrap()))).unwrap()
    }

    async fn read_json(response: Response<Body>) -> (StatusCode, Value) {
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    struct MockSender {
        manifest: Mutex<Value>,
        outcomes: Mutex<VecDeque<DispatchOutcome>>,
        calls: Mutex<Vec<String>>,
    }

    impl MockSender {
        fn new(manifest: Value, outcomes: impl IntoIterator<Item = DispatchOutcome>) -> Arc<Self> {
            Arc::new(Self {
                manifest: Mutex::new(manifest),
                outcomes: Mutex::new(outcomes.into_iter().collect()),
                calls: Mutex::new(Vec::new()),
            })
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl Sender for MockSender {
        async fn fetch_manifest(&self, _addon: &ReadAddon) -> ManifestDelivery {
            ManifestDelivery::Loaded(self.manifest.lock().unwrap().clone())
        }

        async fn send(&self, _addon: &ReadAddon, url: reqwest::Url) -> DispatchOutcome {
            let outcome = self.outcomes.lock().unwrap().pop_front().unwrap_or(DispatchOutcome::Delivered);
            if outcome != DispatchOutcome::Offline {
                self.calls.lock().unwrap().push(url.to_string());
            }
            outcome
        }
    }

    fn full_manifest() -> Value {
        json!({
            "id": "org.example.tracker",
            "types": ["series", "movie"],
            "idPrefixes": ["stock:"],
            "resources": ["player", "library"]
        })
    }

    fn sample_content() -> ContentIdentity {
        ContentIdentity {
            namespace: ADDON_A.to_owned(),
            kind_type: "series".to_owned(),
            id: "stock:shared".to_owned(),
        }
    }

    fn sample_video() -> VideoIdentity {
        VideoIdentity { content: sample_content(), id: "stock:shared:s1e2".to_owned() }
    }

    #[test]
    fn spec_cutover_cases() {
        let cases = [
            ("apple-tv", 1535, 1, 6, StatusCode::OK),
            ("apple-mobile", 1535, 1, 6, StatusCode::OK),
            ("web", 412, 1, 6, StatusCode::OK),
            ("web", 411, 1, 6, StatusCode::UPGRADE_REQUIRED),
            ("apple-mobile", 1535, 0, 6, StatusCode::UPGRADE_REQUIRED),
            ("web", 412, 1, 5, StatusCode::UPGRADE_REQUIRED),
        ];
        for (product, version, contract, wire, expected) in cases {
            let headers = activity_headers(product, version, contract, wire);
            let response = capabilities(&Method::GET, &headers);
            assert_eq!(response.status(), expected, "{product} v={version} c={contract} w={wire}");
        }
    }

    #[test]
    fn spec_mapping_cases_preserve_ids_and_milliseconds() {
        let base_video = Some(sample_video());
        let video_locator = ActivityLocator {
            kind_type: "series".to_owned(),
            content_id: "stock:shared".to_owned(),
            video_id: Some("stock:shared:s1e2".to_owned()),
        };
        let content_locator = ActivityLocator {
            kind_type: "series".to_owned(),
            content_id: "stock:shared".to_owned(),
            video_id: None,
        };

        let play = ActivityEvent {
            v: 1,
            event_id: "e1".into(),
            profile_id: "owner".into(),
            addon: ADDON_A.into(),
            kind: EventKind::Play,
            occurred_at: 1000,
            content: sample_content(),
            video: base_video.clone(),
            locator: video_locator.clone(),
            state: None,
            position_millis: Some(1200),
            duration_millis: Some(2_400_000),
            consent_generation: 1,
            policy_allowed: None,
        };
        assert_eq!(
            map_stremio_request(&play),
            Some(StremioRequest {
                resource: "player",
                kind_type: "series".into(),
                id: "stock:shared:s1e2".into(),
                extra: vec![
                    ("action".into(), "start".into()),
                    ("currentTime".into(), "1200".into()),
                    ("duration".into(), "2400000".into()),
                ],
            })
        );

        let paused = ActivityEvent {
            kind: EventKind::Progress,
            state: Some(ProgressState::Paused),
            position_millis: Some(420_000),
            ..play.clone()
        };
        assert_eq!(
            map_stremio_request(&paused).unwrap().extra,
            vec![
                ("action".into(), "pause".into()),
                ("currentTime".into(), "420000".into()),
                ("duration".into(), "2400000".into()),
            ]
        );

        let stopped = ActivityEvent {
            kind: EventKind::Progress,
            state: Some(ProgressState::Stopped),
            position_millis: Some(2_400_000),
            ..play.clone()
        };
        assert_eq!(map_stremio_request(&stopped).unwrap().extra[0].1, "stop");

        let video_watched = ActivityEvent {
            kind: EventKind::Watched,
            state: None,
            position_millis: None,
            duration_millis: None,
            ..play.clone()
        };
        assert_eq!(
            map_stremio_request(&video_watched),
            Some(StremioRequest {
                resource: "library",
                kind_type: "series".into(),
                id: "stock:shared".into(),
                extra: vec![
                    ("action".into(), "watched".into()),
                    ("videoId".into(), "stock:shared:s1e2".into()),
                ],
            })
        );

        let video_unwatched = ActivityEvent { kind: EventKind::Unwatched, ..video_watched.clone() };
        assert_eq!(
            map_stremio_request(&video_unwatched).unwrap().extra,
            vec![
                ("action".into(), "unwatched".into()),
                ("videoId".into(), "stock:shared:s1e2".into()),
            ]
        );

        let content_watched = ActivityEvent {
            video: None,
            locator: content_locator.clone(),
            ..video_watched.clone()
        };
        assert_eq!(
            map_stremio_request(&content_watched).unwrap().extra,
            vec![("action".into(), "watched".into())]
        );

        let save = ActivityEvent { kind: EventKind::Save, ..content_watched.clone() };
        assert_eq!(
            map_stremio_request(&save).unwrap().extra,
            vec![("action".into(), "libraryAdd".into())]
        );

        let remove = ActivityEvent { kind: EventKind::Remove, ..content_watched };
        assert_eq!(
            map_stremio_request(&remove).unwrap().extra,
            vec![("action".into(), "libraryRemove".into())]
        );
    }

    #[tokio::test]
    async fn consent_scopes_are_independent_and_disabled_addons_receive_nothing() {
        let hearth = test_hearth(None);
        let config = plain_config(IID_A, &[(HEX_A, "https://addon-a.example")]);
        let sender = MockSender::new(full_manifest(), [DispatchOutcome::Delivered]);

        // Disabled by default: event settles without forwarding.
        let now = now_ms();
        let disabled_event = json!({
            "v":1,"eventId":"save-disabled","profileId":"owner","addon":ADDON_A,"kind":"save",
            "occurredAt":now,"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},
            "locator":{"type":"series","contentId":"stock:shared"},"consentGeneration":1
        });
        let (status, body) = read_json(
            handle(&hearth, &config, "events", post_request(&disabled_event, Some(sender.clone()), None))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["reason"], "ineligible");
        assert!(sender.calls().is_empty());

        // Enable library scope only (generation 1).
        let (_, lib_on) = read_json(
            handle(
                &hearth,
                &config,
                "settings",
                post_request(
                    &json!({"profileId":"owner","addon":ADDON_A,"scope":"library","enabled":true}),
                    None,
                    None,
                ),
            )
            .await,
        )
        .await;
        assert_eq!(lib_on["library"]["enabled"], true);
        assert_eq!(lib_on["library"]["generation"], 1);
        assert_eq!(lib_on["player"]["enabled"], false);
        assert_eq!(lib_on["player"]["generation"], 0);
        let enabled_at = lib_on["library"]["enabledAt"].as_u64().unwrap();

        // Pre-enable library event is never queued or forwarded.
        let pre_enable = json!({
            "v":1,"eventId":"save-before","profileId":"owner","addon":ADDON_A,"kind":"save",
            "occurredAt":enabled_at.saturating_sub(100),"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},
            "locator":{"type":"series","contentId":"stock:shared"},"consentGeneration":1
        });
        let (_, pre_body) = read_json(
            handle(&hearth, &config, "events", post_request(&pre_enable, Some(sender.clone()), None)).await,
        )
        .await;
        assert_eq!(pre_body["reason"], "ineligible");

        // Enable player scope (generation 1), then queue a player event that retries offline, then toggle library.
        let _ = handle(
            &hearth,
            &config,
            "settings",
            post_request(
                &json!({"profileId":"owner","addon":ADDON_A,"scope":"player","enabled":true}),
                None,
                None,
            ),
        )
        .await;
        let retry_sender =
            MockSender::new(full_manifest(), [DispatchOutcome::Offline, DispatchOutcome::Delivered]);
        let player_event = json!({
            "v":1,"eventId":"play-pending","profileId":"owner","addon":ADDON_A,"kind":"play",
            "occurredAt":now_ms().saturating_add(10),"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},
            "video":{"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},"id":"stock:shared:s1e2"},
            "locator":{"type":"series","contentId":"stock:shared","videoId":"stock:shared:s1e2"},
            "positionMillis":1200,"durationMillis":2400000,"consentGeneration":1
        });
        let (st, _) = read_json(
            handle(
                &hearth,
                &config,
                "events",
                post_request(&player_event, Some(retry_sender.clone()), None),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::ACCEPTED);
        assert!(retry_sender.calls().is_empty(), "offline does not fire HTTP");

        // Changing library consent advances library generation only; pending player event stays eligible!
        let (_, lib_off) = read_json(
            handle(
                &hearth,
                &config,
                "settings",
                post_request(
                    &json!({"profileId":"owner","addon":ADDON_A,"scope":"library","enabled":false}),
                    None,
                    None,
                ),
            )
            .await,
        )
        .await;
        assert_eq!(lib_off["library"]["generation"], 2);
        assert_eq!(lib_off["player"]["generation"], 1);

        tick_with(retry_sender.as_ref(), &hearth, now_ms().saturating_add(10_000)).await;
        assert_eq!(retry_sender.calls().len(), 1);
        assert_eq!(
            retry_sender.calls()[0],
            "https://addon-a.example/player/series/stock:shared:s1e2/action=start&currentTime=1200&duration=2400000.json"
        );
    }

    #[tokio::test]
    async fn offline_retry_preserves_fifo_order_and_deduplicates_uploads() {
        let hearth = test_hearth(None);
        let config = plain_config(IID_A, &[(HEX_A, "https://addon-a.example")]);
        let _ = handle(
            &hearth,
            &config,
            "settings",
            post_request(
                &json!({"profileId":"owner","addon":ADDON_A,"scope":"library","enabled":true}),
                None,
                None,
            ),
        )
        .await;

        let sender = MockSender::new(
            full_manifest(),
            [
                DispatchOutcome::Offline,
                DispatchOutcome::Retryable,
                DispatchOutcome::Delivered,
                DispatchOutcome::Delivered,
            ],
        );
        let t0 = now_ms().saturating_add(5);
        let save = json!({
            "v":1,"eventId":"save-1","profileId":"owner","addon":ADDON_A,"kind":"save",
            "occurredAt":t0,"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},
            "locator":{"type":"series","contentId":"stock:shared"},"consentGeneration":1
        });
        let remove = json!({
            "v":1,"eventId":"remove-1","profileId":"owner","addon":ADDON_A,"kind":"remove",
            "occurredAt":t0 + 100,"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},
            "locator":{"type":"series","contentId":"stock:shared"},"consentGeneration":1
        });
        let (st1, _) =
            read_json(handle(&hearth, &config, "events", post_request(&save, Some(sender.clone()), None)).await)
                .await;
        assert_eq!(st1, StatusCode::ACCEPTED);
        // Duplicate upload of save-1 is idempotently accepted without enqueueing a second copy.
        let (st_dup, dup_body) =
            read_json(handle(&hearth, &config, "events", post_request(&save, Some(sender.clone()), None)).await)
                .await;
        assert_eq!(st_dup, StatusCode::OK);
        assert_eq!(dup_body["status"], "duplicate");

        let (st2, _) = read_json(
            handle(&hearth, &config, "events", post_request(&remove, Some(sender.clone()), None)).await,
        )
        .await;
        assert_eq!(st2, StatusCode::ACCEPTED);

        // First real attempt (after offline recheck) gets Retryable -> remove-1 MUST wait behind save-1.
        tick_with(sender.as_ref(), &hearth, t0 + OFFLINE_RECHECK_MS + 1).await;
        assert_eq!(sender.calls().len(), 1);
        assert!(sender.calls()[0].contains("action=libraryAdd"));

        // After retry delay[1] = 60_000ms, save-1 succeeds and FIFO immediately advances to remove-1.
        tick_with(sender.as_ref(), &hearth, t0 + OFFLINE_RECHECK_MS + 1 + 60_000).await;
        let calls = sender.calls();
        assert_eq!(calls.len(), 3);
        assert!(calls[0].contains("action=libraryAdd"));
        assert!(calls[1].contains("action=libraryAdd"));
        assert!(calls[2].contains("action=libraryRemove"));
    }

    #[tokio::test]
    async fn household_profile_visitor_and_reconfigured_addon_boundaries_hold() {
        let hearth = test_hearth(None);
        let cfg_a1 = plain_config(IID_A, &[(HEX_A, "https://addon-a.example"), (HEX_B, "https://addon-b.example")]);
        let cfg_a_reconfigured = plain_config(IID_A, &[(HEX_A, "https://addon-a-new.example")]);
        let cfg_b = plain_config(IID_B, &[(HEX_A, "https://addon-a.example"), (HEX_B, "https://addon-b.example")]);
        let sender = MockSender::new(full_manifest(), []);

        // Visitor is always refused.
        let (vis_status, _) = read_json(
            handle(
                &hearth,
                &cfg_a1,
                "settings",
                post_request(
                    &json!({"profileId":"visitor-1","addon":ADDON_A,"scope":"library","enabled":true}),
                    None,
                    None,
                ),
            )
            .await,
        )
        .await;
        assert_eq!(vis_status, StatusCode::FORBIDDEN);

        // Enable library for owner in hh-A only.
        let _ = handle(
            &hearth,
            &cfg_a1,
            "settings",
            post_request(
                &json!({"profileId":"owner","addon":ADDON_A,"scope":"library","enabled":true}),
                None,
                None,
            ),
        )
        .await;

        // Different household hh-B cannot use hh-A's consent.
        let ev = json!({
            "v":1,"eventId":"cross-hh","profileId":"owner","addon":ADDON_A,"kind":"save",
            "occurredAt":now_ms().saturating_add(5),"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},
            "locator":{"type":"series","contentId":"stock:shared"},"consentGeneration":1
        });
        let (_, b_body) =
            read_json(handle(&hearth, &cfg_b, "events", post_request(&ev, Some(sender.clone()), None)).await)
                .await;
        assert_eq!(b_body["reason"], "ineligible");

        // Reconfigured addon URL in hh-A receives nothing further until re-enabled.
        let (_, reconf_body) = read_json(
            handle(&hearth, &cfg_a_reconfigured, "events", post_request(&ev, Some(sender.clone()), None)).await,
        )
        .await;
        assert_eq!(reconf_body["reason"], "ineligible");

        // Other addon (ADDON_B) in same household remains disabled even when ADDON_A is enabled.
        let other_addon_ev = json!({
            "v":1,"eventId":"other-addon","profileId":"owner","addon":ADDON_B,"kind":"save",
            "occurredAt":now_ms().saturating_add(5),"content":{"namespace":ADDON_B,"type":"series","id":"stock:shared"},
            "locator":{"type":"series","contentId":"stock:shared"},"consentGeneration":1
        });
        let (_, other_body) = read_json(
            handle(&hearth, &cfg_a1, "events", post_request(&other_addon_ev, Some(sender.clone()), None))
                .await,
        )
        .await;
        assert_eq!(other_body["reason"], "ineligible");

        // ProjectionContext profile mismatch is forbidden.
        let kid_ctx = ProjectionContext {
            interface_locale: "en".into(),
            profile_id: "kid-1".into(),
            role: Some("kid".into()),
            content_policy: ContentPolicy {
                maximum_age: Some(12),
                unknown_ratings: "block".into(),
                revision: "r1".into(),
            },
            kid_approvals: HashSet::new(),
        };
        let (mismatch_status, _) = read_json(
            handle(
                &hearth,
                &cfg_a1,
                "events",
                post_request(&ev, Some(sender.clone()), Some(kid_ctx)),
            )
            .await,
        )
        .await;
        assert_eq!(mismatch_status, StatusCode::FORBIDDEN);
        assert!(sender.calls().is_empty());
    }

    #[tokio::test]
    async fn queue_bounds_overflow_and_manifest_prefix_filtering() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("hearth-activity.json");
        let hearth = test_hearth(Some(file.clone()));
        let config = plain_config(IID_A, &[(HEX_A, "https://addon-a.example")]);
        let _ = handle(
            &hearth,
            &config,
            "settings",
            post_request(
                &json!({"profileId":"owner","addon":ADDON_A,"scope":"library","enabled":true}),
                None,
                None,
            ),
        )
        .await;

        // 257 queued events drop the oldest so at most 256 remain.
        let offline = MockSender::new(full_manifest(), std::iter::repeat_n(DispatchOutcome::Offline, 300));
        let base_t = now_ms().saturating_add(5);
        for index in 0..257u64 {
            let ev = json!({
                "v":1,"eventId":format!("ev-{index}"),"profileId":"owner","addon":ADDON_A,"kind":"save",
                "occurredAt":base_t + index,"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},
                "locator":{"type":"series","contentId":"stock:shared"},"consentGeneration":1
            });
            let _ =
                handle(&hearth, &config, "events", post_request(&ev, Some(offline.clone()), None)).await;
        }
        // Reload from disk to verify persistence and exact 256-event FIFO bound.
        let reloaded = test_hearth(Some(file));
        let key = queue_key(&format!("iid:{IID_A}"), "owner", ADDON_A);
        let queue_ids: Vec<String> = reloaded.activity.lock().queues[&key]
            .iter()
            .map(|item| item.event.event_id.clone())
            .collect();
        assert_eq!(queue_ids.len(), MAXIMUM_EVENTS);
        assert_eq!(queue_ids.first().map(String::as_str), Some("ev-1"));
        assert_eq!(queue_ids.last().map(String::as_str), Some("ev-256"));

        // Manifest without matching idPrefix settles without sending any HTTP request.
        let wrong_prefix = MockSender::new(
            json!({"id":"x","types":["series"],"idPrefixes":["other:"],"resources":["library"]}),
            [],
        );
        tick_with(wrong_prefix.as_ref(), &reloaded, now_ms().saturating_add(OFFLINE_RECHECK_MS + 1000)).await;
        assert!(wrong_prefix.calls().is_empty());
        assert!(!reloaded.activity.lock().queues.contains_key(&key));
    }

    #[tokio::test]
    async fn retry_bounds_stop_after_six_attempts_and_terminal_settles_immediately() {
        let hearth = test_hearth(None);
        let config = plain_config(IID_A, &[(HEX_A, "https://addon-a.example")]);
        let _ = handle(
            &hearth,
            &config,
            "settings",
            post_request(
                &json!({"profileId":"owner","addon":ADDON_A,"scope":"library","enabled":true}),
                None,
                None,
            ),
        )
        .await;

        let retry_sender =
            MockSender::new(full_manifest(), std::iter::repeat_n(DispatchOutcome::Retryable, 10));
        let t0 = now_ms().saturating_add(5);
        let ev = json!({
            "v":1,"eventId":"retry-6","profileId":"owner","addon":ADDON_A,"kind":"save",
            "occurredAt":t0,"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},
            "locator":{"type":"series","contentId":"stock:shared"},"consentGeneration":1
        });
        let (st, _) = read_json(
            handle(&hearth, &config, "events", post_request(&ev, Some(retry_sender.clone()), None)).await,
        )
        .await;
        assert_eq!(st, StatusCode::ACCEPTED);
        assert_eq!(retry_sender.calls().len(), 1, "first attempt runs immediately (delay 0)");

        let mut cursor = now_ms();
        for delay in &RETRY_DELAYS_MS[1..] {
            // One millisecond before the scheduled retry must not fire.
            tick_with(retry_sender.as_ref(), &hearth, cursor + delay - 1).await;
            cursor += delay;
            tick_with(retry_sender.as_ref(), &hearth, cursor).await;
        }
        assert_eq!(retry_sender.calls().len(), MAX_ATTEMPTS);
        let key = queue_key(&format!("iid:{IID_A}"), "owner", ADDON_A);
        assert!(!hearth.activity.lock().queues.contains_key(&key), "settled after 6 attempts");

        // Terminal response settles immediately without retry.
        let terminal_sender =
            MockSender::new(full_manifest(), [DispatchOutcome::Terminal, DispatchOutcome::Delivered]);
        let ev2 = json!({
            "v":1,"eventId":"term-1","profileId":"owner","addon":ADDON_A,"kind":"remove",
            "occurredAt":now_ms().saturating_add(5),"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},
            "locator":{"type":"series","contentId":"stock:shared"},"consentGeneration":1
        });
        let _ =
            handle(&hearth, &config, "events", post_request(&ev2, Some(terminal_sender.clone()), None)).await;
        assert_eq!(terminal_sender.calls().len(), 1);
        assert!(!hearth.activity.lock().queues.contains_key(&key));
    }

    #[tokio::test]
    async fn reconfigured_addon_drains_queued_retries_and_owner_role_overrides_age_ceiling() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("hearth-activity.json");
        let hearth = test_hearth(Some(file.clone()));
        let cfg_v1 = plain_config(IID_A, &[(HEX_A, "https://addon-a.example")]);
        let cfg_v2 = plain_config(IID_A, &[(HEX_A, "https://addon-a-new.example")]);
        let key = queue_key(&format!("iid:{IID_A}"), "owner", ADDON_A);

        // Owner with a maturity ceiling can still manage own and Kid activity settings via role="owner".
        let owner_with_ceiling = ProjectionContext {
            interface_locale: "en".into(),
            profile_id: "owner".into(),
            role: Some("owner".into()),
            content_policy: ContentPolicy {
                maximum_age: Some(13),
                unknown_ratings: "block".into(),
                revision: "r1".into(),
            },
            kid_approvals: HashSet::new(),
        };
        let (st, first) = read_json(
            handle(
                &hearth,
                &cfg_v1,
                "settings",
                post_request(
                    &json!({"profileId":"owner","addon":ADDON_A,"scope":"library","enabled":true}),
                    None,
                    Some(owner_with_ceiling.clone()),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(first["library"]["generation"], 1);

        // Repeating the identical enabled setting is idempotent (no spurious generation bump).
        let (_, repeat) = read_json(
            handle(
                &hearth,
                &cfg_v1,
                "settings",
                post_request(
                    &json!({"profileId":"owner","addon":ADDON_A,"scope":"library","enabled":true}),
                    None,
                    Some(owner_with_ceiling.clone()),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(repeat["library"]["generation"], 1);

        // Owner with maturity ceiling can also manage Kid's settings; Kid with loosened policy cannot mutate.
        let (kid_managed_st, _) = read_json(
            handle(
                &hearth,
                &cfg_v1,
                "settings",
                post_request(
                    &json!({"profileId":"kid-1","addon":ADDON_A,"scope":"library","enabled":true}),
                    None,
                    Some(owner_with_ceiling),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(kid_managed_st, StatusCode::OK);

        let loosened_kid = ProjectionContext {
            interface_locale: "en".into(),
            profile_id: "kid-1".into(),
            role: Some("kid".into()),
            content_policy: ContentPolicy {
                maximum_age: None,
                unknown_ratings: "allow".into(),
                revision: "r2".into(),
            },
            kid_approvals: HashSet::new(),
        };
        let (kid_mut_st, _) = read_json(
            handle(
                &hearth,
                &cfg_v1,
                "settings",
                post_request(
                    &json!({"profileId":"owner","addon":ADDON_A,"scope":"library","enabled":false}),
                    None,
                    Some(loosened_kid),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(kid_mut_st, StatusCode::FORBIDDEN);

        // Queue a pending retry under cfg_v1, then observe cfg_v2 (reconfigured URL): queued item must drain
        // so ticks never fire to the old addon URL.
        let offline = MockSender::new(full_manifest(), [DispatchOutcome::Offline, DispatchOutcome::Delivered]);
        let ev = json!({
            "v":1,"eventId":"pending-before-reconfig","profileId":"owner","addon":ADDON_A,"kind":"save",
            "occurredAt":now_ms().saturating_add(5),"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},
            "locator":{"type":"series","contentId":"stock:shared"},"consentGeneration":1
        });
        let (enq_st, _) =
            read_json(handle(&hearth, &cfg_v1, "events", post_request(&ev, Some(offline.clone()), None)).await)
                .await;
        assert_eq!(enq_st, StatusCode::ACCEPTED);
        assert_eq!(hearth.activity.lock().queues[&key].len(), 1);

        // Reading settings with cfg_v2 reconciles the household: disables old consent and drains queued retries.
        let (_, listed) = read_json(
            handle(&hearth, &cfg_v2, "settings", post_request(&json!({"profileId":"owner"}), None, None)).await,
        )
        .await;
        assert_eq!(listed["settings"][0]["library"]["enabled"], false);
        assert!(!hearth.activity.lock().queues.contains_key(&key));

        tick_with(offline.as_ref(), &hearth, now_ms().saturating_add(60_000)).await;
        assert!(offline.calls().is_empty(), "reconfigured addon must never receive queued retries for old URL");

        // Re-enable on cfg_v2, queue an event, then advance past 24h expiry: claim_head must persist empty queue.
        let (_, reenabled) = read_json(
            handle(
                &hearth,
                &cfg_v2,
                "settings",
                post_request(
                    &json!({"profileId":"owner","addon":ADDON_A,"scope":"library","enabled":true}),
                    None,
                    None,
                ),
            )
            .await,
        )
        .await;
        let gen = reenabled["library"]["generation"].as_u64().unwrap();
        let t_expire = now_ms().saturating_add(5);
        let ev_expire = json!({
            "v":1,"eventId":"will-expire","profileId":"owner","addon":ADDON_A,"kind":"save",
            "occurredAt":t_expire,"content":{"namespace":ADDON_A,"type":"series","id":"stock:shared"},
            "locator":{"type":"series","contentId":"stock:shared"},"consentGeneration":gen
        });
        let _ = handle(&hearth, &cfg_v2, "events", post_request(&ev_expire, Some(offline.clone()), None)).await;
        tick_with(offline.as_ref(), &hearth, t_expire + MAXIMUM_AGE_MS + 1).await;
        let reloaded = test_hearth(Some(file));
        assert!(
            !reloaded.activity.lock().queues.contains_key(&key),
            "expired empty queue must be persisted as removed"
        );
    }
}
