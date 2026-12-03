//! Durable Hearth-owned preparation jobs and the one-way legacy queue cutover.
//!
//! The client surface contains only den-spec's neutral request/reference/job graph. Provider execution data,
//! migration receipts, work ownership and adoption state stay in the private durable store.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt, Limited};
use hyper::header::CONTENT_TYPE;
use hyper::{Method, Request, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{playback, wanted, Body, Hearth};

const MAX_COMMAND: usize = 256 << 10;
const MAX_CUTOVER: usize = 64 << 20;
const MAX_TARGET_REF: usize = 512;
const READ_TIMEOUT: Duration = Duration::from_secs(30);
const MINIMUM_CLIENT_GENERATION: u64 = 1;

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct State {
    marker: Option<Value>,
    requests: Vec<Value>,
    references: Vec<Value>,
    jobs: Vec<Value>,
    works: Vec<Value>,
    work_references: Vec<Value>,
    adoptions: Vec<Value>,
    migration_receipts: Vec<Value>,
    commands: HashMap<String, StoredCommand>,
    execution: HashMap<String, Execution>,
    content_associations: HashMap<String, ContentAssociation>,
    scheduler_cursor: Option<String>,
    playback_owners: HashMap<String, Vec<String>>,
    target_keys: HashMap<String, String>,
    targets: HashMap<String, TargetRegistration>,
    season_catalogs: HashMap<String, SeasonCatalog>,
    season_catalog_replays: HashMap<String, StoredCatalogUpdate>,
}

#[derive(Clone, Serialize, Deserialize)]
struct StoredCommand {
    payload: Value,
    status: u16,
    result: Value,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Execution {
    config: String,
    item: wanted::Item,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    release_identity: Option<String>,
    #[serde(default)]
    cancel_pending: bool,
    #[serde(default)]
    running: bool,
    #[serde(default)]
    adoption: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    operation_id: Option<String>,
    #[serde(default)]
    retry_at: i64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ContentAssociation {
    config: String,
    imdb: String,
    season: Option<u32>,
    episode: Option<u32>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TargetRegistration {
    authority: String,
    config: String,
    kind: String,
    content: Value,
    identity: Value,
    presentations: HashMap<String, Value>,
    presentation: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    content_ref: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SeasonCatalog {
    revision: String,
    config: String,
    #[serde(default)]
    authority: String,
    episodes: Vec<SeasonEpisode>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SeasonEpisode {
    target_ref: String,
    availability: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct StoredCatalogUpdate {
    payload: Value,
    result: Value,
}

pub struct Jobs {
    state: Mutex<State>,
    file: Option<PathBuf>,
}

impl Jobs {
    pub fn new(file: Option<PathBuf>) -> Self {
        let mut state = file.as_deref().map(load).unwrap_or_default();
        // A process-local runner did not survive the restart. The durable job remains and gets one normal
        // reconciliation pass with the same identity instead of being stranded by a transient running bit.
        for execution in state.execution.values_mut() {
            execution.running = false;
        }
        // Neutral playback sessions are process-local and intentionally start empty. Their durable job ownership
        // cannot be recovered after a restart, so retaining it would leave a request impossible to cancel.
        let lost_playback_jobs: Vec<String> = state
            .playback_owners
            .iter()
            .filter(|(_, owners)| !owners.is_empty())
            .map(|(job_id, _)| job_id.clone())
            .collect();
        state.playback_owners.clear();
        let orphaned: Vec<String> = state
            .jobs
            .iter()
            .filter_map(|job| {
                let job_id = job["jobId"].as_str()?;
                let references: Vec<&Value> =
                    state.references.iter().filter(|reference| reference["jobId"] == job_id).collect();
                let cancelled_request = !references.is_empty()
                    && references.iter().all(|reference| reference["status"] == "cancelled");
                let lost_playback_only = references.is_empty()
                    && lost_playback_jobs.iter().any(|lost_job_id| lost_job_id == job_id);
                (cancelled_request || lost_playback_only).then(|| job_id.to_owned())
            })
            .collect();
        let reconciled_at = now_ms();
        for job_id in orphaned {
            cancel_if_unowned(&mut state, &job_id, reconciled_at);
        }
        Self { state: Mutex::new(state), file }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn phase(&self) -> &'static str {
        match phase(&self.lock()) {
            "freezing" => "freezing",
            "active" => "active",
            _ => "legacy",
        }
    }

    pub fn scheduler_active(&self) -> bool {
        self.phase() == "active"
    }

    pub fn summary(&self) -> String {
        let state = self.lock();
        format!(
            "preparation jobs: phase={} jobs={} requests={}; kept across restarts: {}",
            phase(&state),
            state.jobs.len(),
            state.requests.len(),
            if self.file.is_some() { "yes" } else { "no (RAM only)" }
        )
    }

    #[cfg(test)]
    pub(crate) fn set_phase_for_test(&self, value: &str) {
        self.lock().marker = Some(json!({
            "cutoverId":"test-cutover","phase":value,"minimumClientGeneration":1
        }));
    }

    #[cfg(test)]
    pub(crate) fn register_target_for_test(
        &self,
        authority: &str,
        config: &str,
        kind: &str,
        target_ref: &str,
    ) {
        let mut state = self.lock().clone();
        let content = json!({"namespace":"test","type":kind,"id":target_ref});
        let identity = json!({"content":content,"id":target_ref});
        state.targets.entry(target_ref.to_owned()).or_insert(TargetRegistration {
            authority: authority.to_owned(),
            config: config.to_owned(),
            kind: kind.to_owned(),
            content,
            identity,
            presentations: HashMap::from([(
                "und".to_owned(),
                json!({"name":"Saved title","displayLocale":"und"}),
            )]),
            presentation: json!({"name":"Saved title","displayLocale":"und"}),
            content_ref: (kind != "season").then(|| target_ref.to_owned()),
        });
        if let Some(catalog) = state.season_catalogs.get_mut(target_ref) {
            catalog.authority = authority.to_owned();
        }
        *self.lock() = state;
    }

    #[cfg(test)]
    pub(crate) fn enqueue_for_test(&self, config: &str, item: wanted::Item, now: i64) -> String {
        let mut state = self.lock().clone();
        let request_id = opaque_id("req");
        let reference_id = opaque_id("ref");
        let job_id = opaque_id("job");
        let kind = if item.season.is_some() { "episode" } else { "film" };
        state.requests.push(json!({
            "requestId":request_id,"kind":kind,"target":{"kind":kind,"ref":item.key},
            "status":"active","requestedAt":now,
        }));
        state.references.push(json!({
            "referenceId":reference_id,"requestId":request_id,"jobId":job_id,"status":"active",
        }));
        state.jobs.push(job_record(&job_id, kind, &item.key, "queued", 1, now));
        state.execution.insert(
            job_id.clone(),
            Execution {
                config: config.to_owned(),
                item,
                source_option_id: None,
                release_identity: None,
                cancel_pending: false,
                running: false,
                adoption: false,
                operation_id: Some(format!("job:{job_id}:attempt:1")),
                retry_at: 0,
            },
        );
        self.commit(state).unwrap();
        job_id
    }

    #[cfg(test)]
    pub(crate) fn state_for_test(&self, job_id: &str) -> Option<String> {
        self.lock()
            .jobs
            .iter()
            .find(|job| job["jobId"] == job_id)
            .and_then(|job| job["state"].as_str())
            .map(str::to_owned)
    }

    #[cfg(test)]
    pub(crate) fn cancel_for_test(&self, job_id: &str, now: i64) {
        let mut state = self.lock().clone();
        let request_ids: Vec<String> = state
            .references
            .iter_mut()
            .filter(|reference| reference["jobId"] == job_id && reference["status"] == "active")
            .filter_map(|reference| {
                reference["status"] = json!("cancelled");
                reference["requestId"].as_str().map(str::to_owned)
            })
            .collect();
        for request_id in request_ids {
            if let Some(request) =
                state.requests.iter_mut().find(|request| request["requestId"] == request_id)
            {
                request["status"] = json!("cancelled");
            }
        }
        cancel_if_unowned(&mut state, job_id, now);
        self.commit(state).unwrap();
    }

    #[cfg(test)]
    pub(crate) fn has_execution_for_test(&self, job_id: &str) -> bool {
        self.lock().execution.contains_key(job_id)
    }

    #[cfg(test)]
    pub(crate) fn playback_owners_for_test(&self, job_id: &str) -> Vec<String> {
        self.lock().playback_owners.get(job_id).cloned().unwrap_or_default()
    }

    #[cfg(test)]
    pub(crate) fn select_release_for_test(&self, job_id: &str, identity: &str) {
        let mut state = self.lock().clone();
        let execution = state.execution.get_mut(job_id).expect("test job execution");
        execution.release_identity = Some(identity.to_owned());
        execution.item.in_flight = vec![identity.to_owned()];
        self.commit(state).unwrap();
    }

    #[cfg(test)]
    pub(crate) fn convert_for_test(&self, mut input: Value) -> HashMap<String, String> {
        let mut state = State::default();
        begin_cutover(&mut state, &json!({"action":"begin","minimumClientGeneration":1})).unwrap();
        let cutover_id = state.marker.as_ref().unwrap()["cutoverId"].as_str().unwrap().to_owned();
        acknowledge(&mut state, &cutover_id, &json!({"fence":"edge","at":150})).unwrap();
        acknowledge(&mut state, &cutover_id, &json!({"fence":"legacyScheduler","at":160})).unwrap();
        input["cutoverId"] = json!(cutover_id);
        commit_cutover(&mut state, &cutover_id, &input).unwrap();
        let converted = state
            .migration_receipts
            .iter()
            .filter_map(|receipt| {
                Some((receipt["sourceName"].as_str()?.to_owned(), receipt["jobId"].as_str()?.to_owned()))
            })
            .collect();
        self.commit(state).unwrap();
        converted
    }

    fn commit(&self, candidate: State) -> Result<(), ()> {
        if let Some(file) = &self.file {
            let bytes = serde_json::to_vec(&candidate).map_err(|_| ())?;
            write_private(file, &bytes).map_err(|error| {
                eprintln!("jobs: couldn't commit durable state at {}: {error}", file.display());
            })?;
        }
        *self.lock() = candidate;
        Ok(())
    }

    fn graph(state: &State) -> Value {
        json!({"requests":state.requests,"references":state.references,"jobs":state.jobs})
    }

    /// Register a playback preparation as an owner of the same durable job graph. Before cutover there is no job
    /// graph to adopt, so playback keeps its process-local compatibility identity.
    pub fn claim_playback(
        &self,
        config: &str,
        content_ref: &str,
        content: &(String, Option<i64>, Option<i64>),
        owner: &str,
        now: i64,
    ) -> Option<String> {
        let mut state = self.lock().clone();
        if phase(&state) != "active" {
            return None;
        }
        let target_kind = if content.1.is_some() { "episode" } else { "film" };
        let existing = reusable_job(&state, target_kind, content_ref, config, content);
        let job_id = if let Some(index) = existing {
            let job_id = state.jobs[index]["jobId"].as_str()?.to_owned();
            if let Some(execution) = state.execution.get_mut(&job_id) {
                execution.running = true;
            }
            job_id
        } else {
            let job_id = opaque_id("job");
            state.jobs.push(job_record(&job_id, target_kind, content_ref, "active", 1, now));
            let mut execution = execution(config, content, content_ref, now);
            execution.running = true;
            state.execution.insert(job_id.clone(), execution);
            job_id
        };
        let owners = state.playback_owners.entry(job_id.clone()).or_default();
        if !owners.iter().any(|known| known == owner) {
            owners.push(owner.to_owned());
        }
        state.targets.entry(content_ref.to_owned()).or_insert_with(|| {
            let kind = if content.1.is_some() { "episode" } else { "film" };
            let content_identity = json!({
                "namespace":"imdb",
                "type":if content.1.is_some() { "series" } else { "movie" },
                "id":content.0,
            });
            let video_id = match (content.1, content.2) {
                (Some(season), Some(episode)) => format!("episode:{season}:{episode}"),
                _ => "movie".to_owned(),
            };
            TargetRegistration {
                authority: config.to_owned(),
                config: config.to_owned(),
                kind: kind.to_owned(),
                content: content_identity.clone(),
                identity: json!({"content":content_identity,"id":video_id}),
                presentations: HashMap::from([(
                    "und".to_owned(),
                    json!({"name":"Saved title","displayLocale":"und"}),
                )]),
                presentation: json!({"name":"Saved title","displayLocale":"und"}),
                content_ref: Some(content_ref.to_owned()),
            }
        });
        self.commit(state).ok()?;
        Some(job_id)
    }

    pub fn settle_playback(&self, job_id: &str, outcome: &str, now: i64) {
        let mut state = self.lock().clone();
        let Some(index) = state.jobs.iter().position(|job| job["jobId"] == job_id) else { return };
        if let Some(execution) = state.execution.get_mut(job_id) {
            execution.running = false;
        }
        if state.jobs[index]["state"] == "completed" && outcome != "completed" {
            let _ = self.commit(state);
            return;
        }
        match outcome {
            "completed" => {
                set_job_state(&mut state.jobs[index], "completed", now);
                complete_references(&mut state, job_id);
            }
            "failed" => set_job_state(&mut state.jobs[index], "failed", now),
            _ => set_job_state(&mut state.jobs[index], "active", now),
        }
        let _ = self.commit(state);
    }

    pub fn add_playback_owner(&self, job_id: &str, owner: &str) {
        let mut state = self.lock().clone();
        if phase(&state) != "active" || !state.jobs.iter().any(|job| job["jobId"] == job_id) {
            return;
        }
        let owners = state.playback_owners.entry(job_id.to_owned()).or_default();
        if !owners.iter().any(|known| known == owner) {
            owners.push(owner.to_owned());
            let _ = self.commit(state);
        }
    }

    pub fn release_playback_owner(&self, job_id: &str, owner: &str, now: i64) {
        let mut state = self.lock().clone();
        if let Some(owners) = state.playback_owners.get_mut(job_id) {
            owners.retain(|known| known != owner);
        }
        cancel_if_unowned(&mut state, job_id, now);
        let _ = self.commit(state);
    }
}

fn phase(state: &State) -> &str {
    state.marker.as_ref().and_then(|marker| marker["phase"].as_str()).unwrap_or("legacy")
}

fn advertisement(state: &State) -> Value {
    let marker = state.marker.as_ref();
    json!({
        "version":1,
        "targetResolution":1,
        "minimumClientGeneration":marker.and_then(|m| m["minimumClientGeneration"].as_u64()).unwrap_or(MINIMUM_CLIENT_GENERATION),
        "cutoverId":marker.and_then(|m| m["cutoverId"].as_str()),
        "phase":phase(state),
    })
}

impl TargetRegistration {
    fn descriptor(&self, locale: Option<&str>) -> Value {
        let mut presentation = locale
            .and_then(|locale| self.presentations.get(locale))
            .unwrap_or(&self.presentation)
            .clone();
        if let Some(locale) = locale {
            presentation["displayLocale"] = json!(locale);
        }
        let mut descriptor = json!({
            "target":{"kind":self.kind,"ref":Value::Null},
            "content":self.content,
        });
        let identity_key = if self.kind == "season" { "group" } else { "video" };
        descriptor[identity_key] = self.identity.clone();
        if let Some(object) = presentation.as_object() {
            descriptor.as_object_mut().expect("descriptor object").extend(object.clone());
        }
        descriptor
    }
}

fn descriptor(state: &State, target_ref: &str, locale: Option<&str>) -> Option<Value> {
    let registration = state.targets.get(target_ref)?;
    let mut descriptor = registration.descriptor(locale);
    descriptor["target"]["ref"] = json!(target_ref);
    Some(descriptor)
}

fn target_key(authority: &str, request: &Value) -> String {
    format!(
        "{authority}\n{}",
        serde_json::to_string(request).expect("validated target request serializes")
    )
}

fn actions(state: &str) -> Value {
    match state {
        "queued" | "wanted" | "active" => json!(["cancel"]),
        "failed" => json!(["retry", "cancel"]),
        _ => json!([]),
    }
}

fn job_record(id: &str, kind: &str, target: &str, state: &str, attempt: u64, now: i64) -> Value {
    json!({
        "jobId":id,"target":{"kind":kind,"ref":target},"state":state,"attempt":attempt,
        "actions":actions(state),"createdAt":now,"updatedAt":now,
    })
}

fn execution(
    config: &str,
    content: &(String, Option<i64>, Option<i64>),
    target: &str,
    now: i64,
) -> Execution {
    Execution {
        config: config.to_owned(),
        item: wanted::Item {
            key: target.to_owned(),
            imdb: content.0.clone(),
            season: content.1.and_then(|value| u32::try_from(value).ok()),
            episode: content.2.and_then(|value| u32::try_from(value).ok()),
            air_date: None,
            tried: Vec::new(),
            retries: 0,
            since: now,
            queued_at: Some(now),
            in_flight: Vec::new(),
            original_language: None,
            preferred_language: None,
        },
        source_option_id: None,
        release_identity: None,
        cancel_pending: false,
        running: false,
        adoption: false,
        operation_id: None,
        retry_at: 0,
    }
}

fn reusable_job(
    state: &State,
    target_kind: &str,
    target_ref: &str,
    config: &str,
    content: &(String, Option<i64>, Option<i64>),
) -> Option<usize> {
    state
        .jobs
        .iter()
        .position(|job| {
            job["target"] == json!({"kind":target_kind,"ref":target_ref}) && job["state"] != "cancelled"
        })
        .or_else(|| {
            state
                .jobs
                .iter()
                .position(|job| reusable_job_matches(state, job, target_kind, target_ref, config, content))
        })
}

fn reusable_job_matches(
    state: &State,
    job: &Value,
    target_kind: &str,
    target_ref: &str,
    config: &str,
    content: &(String, Option<i64>, Option<i64>),
) -> bool {
    job["state"] != "cancelled" && job_matches_content(state, job, target_kind, target_ref, config, content)
}

fn job_matches_content(
    state: &State,
    job: &Value,
    target_kind: &str,
    target_ref: &str,
    config: &str,
    content: &(String, Option<i64>, Option<i64>),
) -> bool {
    if job["target"]["kind"] != target_kind {
        return false;
    }
    if job["target"]["ref"] == target_ref {
        return true;
    }
    let Some(job_id) = job["jobId"].as_str() else { return false };
    let season = content.1.and_then(|value| u32::try_from(value).ok());
    let episode = content.2.and_then(|value| u32::try_from(value).ok());
    state.content_associations.get(job_id).is_some_and(|association| {
        association.config == config
            && association.imdb == content.0
            && association.season == season
            && association.episode == episode
    }) || state.execution.get(job_id).is_some_and(|execution| {
        execution.config == config
            && execution.item.imdb == content.0
            && execution.item.season == season
            && execution.item.episode == episode
    })
}

fn opaque_id(prefix: &str) -> String {
    let mut random = [0u8; 16];
    getrandom::fill(&mut random).expect("operating system randomness");
    format!("{prefix}_{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(random))
}

fn valid_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && value.bytes().all(|byte| byte.is_ascii_graphic())
}

fn valid_target_ref(value: &str) -> bool {
    !value.is_empty() && value.len() <= MAX_TARGET_REF && value.bytes().all(|byte| byte.is_ascii_graphic())
}

fn valid_identity(value: &Value, content: Option<&Value>) -> bool {
    let Some(object) = value.as_object() else { return false };
    if let Some(content) = content {
        object.len() == 2
            && object.get("content") == Some(content)
            && object.get("id").and_then(Value::as_str).is_some_and(|id| !id.is_empty() && id.len() <= 512)
    } else {
        object.len() == 3
            && object
                .get("namespace")
                .and_then(Value::as_str)
                .is_some_and(|value| !value.is_empty() && value.len() <= 64)
            && object
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|value| !value.is_empty() && value.len() <= 64)
            && object
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|value| !value.is_empty() && value.len() <= 512)
    }
}

fn valid_resolution(value: &Value) -> bool {
    let Some(object) = value.as_object() else { return false };
    let Some(kind @ ("film" | "episode" | "season")) = object.get("kind").and_then(Value::as_str)
    else {
        return false;
    };
    let Some(content) = object.get("content") else { return false };
    let identity = if kind == "season" { "group" } else { "video" };
    object.len() == 3
        && object.contains_key(identity)
        && valid_identity(content, None)
        && valid_identity(&object[identity], Some(content))
}

fn valid_presentation(value: &Value) -> bool {
    const FIELDS: [&str; 6] = ["name", "videoTitle", "season", "episode", "artwork", "displayLocale"];
    let Some(object) = value.as_object() else { return false };
    if !object.contains_key("name")
        || !object.contains_key("displayLocale")
        || object.keys().any(|key| !FIELDS.contains(&key.as_str()))
    {
        return false;
    }
    if ["name", "videoTitle", "displayLocale"].into_iter().any(|key| {
        object
            .get(key)
            .is_some_and(|value| value.as_str().is_none_or(|text| text.is_empty() || text.len() > 4096))
    }) {
        return false;
    }
    if ["season", "episode"]
        .into_iter()
        .any(|key| object.get(key).is_some_and(|value| value.as_u64().is_none()))
    {
        return false;
    }
    object.get("artwork").is_none_or(|artwork| {
        artwork.as_object().is_some_and(|artwork| {
            !artwork.is_empty()
                && artwork.iter().all(|(key, value)| {
                    !key.is_empty()
                        && value.as_str().is_some_and(|text| !text.is_empty() && text.len() <= 4096)
                })
        })
    })
}

fn now_ms() -> i64 {
    wanted::now_ms()
}

fn json_response(status: StatusCode, value: Value) -> Response<Body> {
    let mut response = den_http::json(status, &value, &[("cache-control", "no-store")]);
    den_http::cors_stamp(response.headers_mut(), "");
    response
}

fn error(status: StatusCode, code: &str) -> Response<Body> {
    json_response(status, json!({"error":code}))
}

fn json_content_type(headers: &hyper::HeaderMap) -> bool {
    headers.get(CONTENT_TYPE).and_then(|value| value.to_str().ok()).is_some_and(|value| {
        value.split(';').next().is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json"))
    })
}

async fn body<B>(body: B, max: usize) -> Option<Bytes>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    tokio::time::timeout(READ_TIMEOUT, Limited::new(body, max).collect())
        .await
        .ok()?
        .ok()
        .map(|body| body.to_bytes())
}

fn gate(
    state: &State,
    headers: &hyper::HeaderMap,
    mutation: bool,
    route: &str,
) -> Result<(), Box<Response<Body>>> {
    let kind = headers.get("x-den-client").and_then(|value| value.to_str().ok());
    let generation = headers
        .get("x-den-client-generation")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    let (Some(kind @ ("web" | "native")), Some(generation)) = (kind, generation) else {
        return Err(Box::new(error(StatusCode::BAD_REQUEST, "bad_client")));
    };
    let input = json!({
        "client":{"kind":kind,"generation":generation},"mutation":mutation,"route":route,
        "phase":phase(state),
        "minimumClientGeneration":state.marker.as_ref().and_then(|m| m["minimumClientGeneration"].as_u64()).unwrap_or(MINIMUM_CLIENT_GENERATION),
    });
    let answer = den_sync::hearth_jobs_gate(&input)
        .map_err(|_| Box::new(error(StatusCode::BAD_REQUEST, "bad_client")))?;
    let status = answer["status"].as_u64().and_then(|value| u16::try_from(value).ok()).unwrap_or(500);
    if status == 200 {
        Ok(())
    } else {
        Err(Box::new(json_response(
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            answer["body"].clone(),
        )))
    }
}

pub async fn handle<B>(hearth: &Arc<Hearth>, config: &str, path: &str, req: Request<B>) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    if req.method() == Method::OPTIONS {
        let mut response = den_http::preflight();
        response.headers_mut().insert(
            "access-control-allow-methods",
            hyper::header::HeaderValue::from_static("GET, POST, OPTIONS"),
        );
        response.headers_mut().insert(
            "access-control-allow-headers",
            hyper::header::HeaderValue::from_static(
                "content-type, x-den-client, x-den-client-generation, x-den-interface-locale",
            ),
        );
        return response;
    }
    let install = match hearth.den.open(config) {
        Ok(install) if install.members.contains(&"scout") => install,
        _ => return error(StatusCode::BAD_REQUEST, "bad_config"),
    };
    let mutation = req.method() == Method::POST;
    let route = if path == "/targets/resolve" { "target_resolve" } else { "jobs" };
    let snapshot = hearth.jobs.lock().clone();
    if let Err(response) = gate(&snapshot, req.headers(), mutation, route) {
        return *response;
    }
    if phase(&snapshot) == "legacy" {
        return den_http::not_found();
    }
    let context = req.extensions().get::<crate::read::ProjectionContext>().cloned();
    #[cfg(test)]
    let reader = req.extensions().get::<crate::read::TestReader>().cloned();
    match *req.method() {
        Method::GET | Method::HEAD => read(
            &snapshot,
            path,
            context.as_ref().map(|context| context.interface_locale.as_str()),
            phase(&snapshot) == "freezing",
        ),
        Method::POST if path == "/targets/resolve" => {
            let Some(context) = context else {
                return error(StatusCode::BAD_REQUEST, "projection_context_required");
            };
            let Some(authority) = install.iid.as_deref() else {
                return error(StatusCode::BAD_REQUEST, "bad_config");
            };
            if !json_content_type(req.headers()) {
                return error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported_media_type");
            }
            let Some(bytes) = body(req.into_body(), MAX_COMMAND).await else {
                return error(StatusCode::BAD_REQUEST, "bad_target_resolution");
            };
            let Ok(payload) = serde_json::from_slice::<Value>(&bytes) else {
                return error(StatusCode::BAD_REQUEST, "bad_target_resolution");
            };
            resolve_target(
                hearth,
                config,
                authority,
                &context,
                payload,
                #[cfg(test)]
                reader.as_ref(),
            )
            .await
        }
        Method::POST if path == "/" => {
            if !json_content_type(req.headers()) {
                return error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported_media_type");
            }
            let Some(bytes) = body(req.into_body(), MAX_COMMAND).await else {
                return error(StatusCode::BAD_REQUEST, "bad_command");
            };
            let Ok(payload) = serde_json::from_slice::<Value>(&bytes) else {
                return error(StatusCode::BAD_REQUEST, "bad_command");
            };
            command(hearth, config, install.iid.as_deref(), payload).await
        }
        _ => den_http::not_found(),
    }
}

fn read(state: &State, path: &str, locale: Option<&str>, freezing: bool) -> Response<Body> {
    let segments: Vec<&str> = path.trim_matches('/').split('/').filter(|part| !part.is_empty()).collect();
    let selected = match segments.as_slice() {
        [] => Some((json!({}), Jobs::graph(state))),
        ["commands", id] => state.commands.get(*id).map(|stored| {
            let records = command_records(state, &stored.result);
            (stored.result.clone(), records)
        }),
        ["requests", id] => request_records(state, id).map(|records| (json!({}), records)),
        ["jobs", id] => job_records(state, id).map(|records| (json!({}), records)),
        _ => return den_http::not_found(),
    };
    match selected {
        Some((mut value, records)) => {
            let Ok(mut projected) = den_sync::jobs_project(&records) else {
                return error(StatusCode::INTERNAL_SERVER_ERROR, "invalid_job_store");
            };
            if freezing {
                projected["jobs"]
                    .as_array_mut()
                    .into_iter()
                    .flatten()
                    .for_each(|job| job["actions"] = json!([]));
            }
            value["records"] = projected;
            value["targets"] = Value::Array(read_targets(state, &value["records"], locale));
            value["denJobs"] = advertisement(state);
            json_response(StatusCode::OK, value)
        }
        None => error(StatusCode::NOT_FOUND, "not_found"),
    }
}

fn request_records(state: &State, request_id: &str) -> Option<Value> {
    let request = state.requests.iter().find(|record| record["requestId"] == request_id)?.clone();
    let references = state
        .references
        .iter()
        .filter(|record| record["requestId"] == request_id)
        .cloned()
        .collect::<Vec<_>>();
    let mut jobs = Vec::new();
    for reference in &references {
        if let Some(job) = (|| {
            let id = reference["jobId"].as_str()?;
            state.jobs.iter().find(|job| job["jobId"] == id).cloned()
        })() {
            if !jobs.iter().any(|known: &Value| known["jobId"] == job["jobId"]) {
                jobs.push(job);
            }
        }
    }
    Some(json!({"requests":[request],"references":references,"jobs":jobs}))
}

fn job_records(state: &State, job_id: &str) -> Option<Value> {
    let job = state.jobs.iter().find(|record| record["jobId"] == job_id)?.clone();
    let references = state
        .references
        .iter()
        .filter(|record| record["jobId"] == job_id)
        .cloned()
        .collect::<Vec<_>>();
    let mut requests = Vec::new();
    for reference in &references {
        if let Some(request) = (|| {
            let id = reference["requestId"].as_str()?;
            state.requests.iter().find(|request| request["requestId"] == id).cloned()
        })() {
            if !requests.iter().any(|known: &Value| known["requestId"] == request["requestId"]) {
                requests.push(request);
            }
        }
    }
    Some(json!({"requests":requests,"references":references,"jobs":[job]}))
}

fn command_records(state: &State, result: &Value) -> Value {
    if let Some(request_id) = result.get("requestId").and_then(Value::as_str) {
        return request_records(state, request_id).unwrap_or_else(|| json!({"requests":[],"references":[],"jobs":[]}));
    }
    if let Some(job_id) = result.get("jobId").and_then(Value::as_str) {
        return job_records(state, job_id).unwrap_or_else(|| json!({"requests":[],"references":[],"jobs":[]}));
    }
    if let Some(job_id) = result.get("job").and_then(|job| job.get("jobId")).and_then(Value::as_str) {
        return job_records(state, job_id).unwrap_or_else(|| json!({"requests":[],"references":[],"jobs":[]}));
    }
    let mut reference_ids = Vec::new();
    for key in ["referenceIds", "cancelledReferenceIds"] {
        reference_ids.extend(result[key].as_array().into_iter().flatten().filter_map(Value::as_str));
    }
    let references = state
        .references
        .iter()
        .filter(|reference| {
            reference["referenceId"].as_str().is_some_and(|id| reference_ids.contains(&id))
        })
        .cloned()
        .collect::<Vec<_>>();
    let mut requests = Vec::new();
    let mut jobs = Vec::new();
    for reference in &references {
        if let Some(id) = reference["requestId"].as_str() {
            if !requests.iter().any(|request: &Value| request["requestId"] == id) {
                if let Some(request) = state.requests.iter().find(|request| request["requestId"] == id) {
                    requests.push(request.clone());
                }
            }
        }
        if let Some(id) = reference["jobId"].as_str() {
            if !jobs.iter().any(|job: &Value| job["jobId"] == id) {
                if let Some(job) = state.jobs.iter().find(|job| job["jobId"] == id) {
                    jobs.push(job.clone());
                }
            }
        }
    }
    json!({"requests":requests,"references":references,"jobs":jobs})
}

fn read_targets(state: &State, records: &Value, locale: Option<&str>) -> Vec<Value> {
    let mut refs = Vec::new();
    for key in ["requests", "jobs"] {
        for record in records[key].as_array().into_iter().flatten() {
            let Some(target_ref) = record["target"]["ref"].as_str() else { continue };
            if !refs.iter().any(|known| known == target_ref) {
                refs.push(target_ref.to_owned());
            }
        }
    }
    refs.into_iter().filter_map(|target_ref| descriptor(state, &target_ref, locale)).collect()
}

async fn resolve_target(
    hearth: &Arc<Hearth>,
    config: &str,
    authority: &str,
    context: &crate::read::ProjectionContext,
    request: Value,
    #[cfg(test)] reader: Option<&crate::read::TestReader>,
) -> Response<Body> {
    if !valid_resolution(&request) {
        return error(StatusCode::BAD_REQUEST, "bad_target_resolution");
    }
    let discovery = match crate::read::resolve_job_target(
        hearth,
        config,
        &request,
        context,
        #[cfg(test)]
        reader,
    )
    .await
    {
        Ok(discovery) => discovery,
        Err((status, code)) => return error(status, code),
    };
    let kind = request["kind"].as_str().expect("validated kind");
    let locale = context.interface_locale.as_str();
    let key = target_key(authority, &request);
    let mut state = hearth.jobs.lock().clone();
    let target_ref = state
        .target_keys
        .get(&key)
        .cloned()
        .unwrap_or_else(|| opaque_id("target"));
    state.target_keys.insert(key, target_ref.clone());
    let identity_key = if kind == "season" { "group" } else { "video" };
    let presentation = if kind == "season" {
        discovery.presentation.clone()
    } else {
        discovery
            .videos
            .first()
            .map(|video| video.presentation.clone())
            .unwrap_or_else(|| discovery.presentation.clone())
    };
    if !valid_presentation(&presentation) {
        return error(StatusCode::BAD_GATEWAY, "bad_addon_response");
    }
    upsert_target(
        &mut state,
        &target_ref,
        TargetRegistration {
            authority: authority.to_owned(),
            config: config.to_owned(),
            kind: kind.to_owned(),
            content: request["content"].clone(),
            identity: request[identity_key].clone(),
            presentations: HashMap::from([(locale.to_owned(), presentation.clone())]),
            presentation,
            content_ref: (kind != "season")
                .then(|| discovery.videos.first().and_then(|video| video.content_ref.clone()))
                .flatten(),
        },
    );
    reconcile_registered_target(hearth, &mut state, &target_ref, now_ms());
    if kind == "season" {
        let mut episodes = Vec::with_capacity(discovery.videos.len());
        for video in discovery.videos {
            if !valid_presentation(&video.presentation) {
                return error(StatusCode::BAD_GATEWAY, "bad_addon_response");
            }
            let child_request = json!({
                "kind":"episode",
                "content":request["content"],
                "video":video.video,
            });
            let child_key = target_key(authority, &child_request);
            let child_ref = state
                .target_keys
                .get(&child_key)
                .cloned()
                .unwrap_or_else(|| opaque_id("target"));
            state.target_keys.insert(child_key, child_ref.clone());
            let available = video.content_ref.is_some();
            upsert_target(
                &mut state,
                &child_ref,
                TargetRegistration {
                    authority: authority.to_owned(),
                    config: config.to_owned(),
                    kind: "episode".to_owned(),
                    content: request["content"].clone(),
                    identity: video.video,
                    presentations: HashMap::from([(locale.to_owned(), video.presentation.clone())]),
                    presentation: video.presentation,
                    content_ref: video.content_ref,
                },
            );
            reconcile_registered_target(hearth, &mut state, &child_ref, now_ms());
            episodes.push(SeasonEpisode {
                target_ref: child_ref,
                availability: if available { "executable" } else { "wanted" }.to_owned(),
            });
        }
        install_resolved_catalog(
            hearth,
            &mut state,
            &target_ref,
            authority,
            config,
            discovery.revision,
            episodes,
        );
    }
    let response_descriptor = descriptor(&state, &target_ref, Some(locale)).expect("registered descriptor");
    if hearth.jobs.commit(state).is_err() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "jobs_not_durable");
    }
    json_response(
        StatusCode::OK,
        json!({"target":{"kind":kind,"ref":target_ref},"descriptor":response_descriptor}),
    )
}

fn upsert_target(state: &mut State, target_ref: &str, mut candidate: TargetRegistration) {
    if let Some(current) = state.targets.get(target_ref) {
        let mut presentations = current.presentations.clone();
        presentations.extend(candidate.presentations.clone());
        candidate.presentations = presentations;
    }
    state.targets.insert(target_ref.to_owned(), candidate);
}

/// A repeated authoritative resolve is also the durable reconciliation pass for prior wanted intent. When a
/// managed source appears later, the existing job adopts it in place; the client does not allocate another request
/// or start command and season references keep pointing at the same job.
fn reconcile_registered_target(hearth: &Hearth, state: &mut State, target_ref: &str, at: i64) {
    let Some(registration) = state.targets.get(target_ref).cloned() else { return };
    let Some(content_ref) = registration.content_ref.as_deref() else { return };
    let Some(content) = hearth.scout.as_ref().and_then(|scout| {
        scout.open_content_ref(&registration.config, content_ref)
    }) else {
        return;
    };
    let jobs = state
        .jobs
        .iter_mut()
        .filter(|job| job["target"]["ref"] == target_ref && job["state"] == "wanted")
        .filter_map(|job| {
            set_job_state(job, "queued", at);
            Some((job["jobId"].as_str()?.to_owned(), job["attempt"].as_u64().unwrap_or(1)))
        })
        .collect::<Vec<_>>();
    for (job_id, attempt) in jobs {
        state.execution.entry(job_id.clone()).or_insert_with(|| {
            let mut run = execution(&registration.config, &content, content_ref, at);
            run.operation_id = Some(format!("job:{job_id}:attempt:{attempt}"));
            run
        });
    }
}

fn install_resolved_catalog(
    hearth: &Hearth,
    state: &mut State,
    target_ref: &str,
    authority: &str,
    config: &str,
    revision: String,
    episodes: Vec<SeasonEpisode>,
) {
    let unchanged = state.season_catalogs.get(target_ref).is_some_and(|catalog| {
        catalog.revision == revision
            && catalog.authority == authority
            && catalog.episodes.iter().map(|episode| (&episode.target_ref, &episode.availability)).eq(
                episodes.iter().map(|episode| (&episode.target_ref, &episode.availability)),
            )
    });
    if unchanged {
        return;
    }
    state.season_catalogs.insert(
        target_ref.to_owned(),
        SeasonCatalog {
            revision,
            config: config.to_owned(),
            authority: authority.to_owned(),
            episodes: episodes.clone(),
        },
    );
    let request_ids = state
        .requests
        .iter()
        .filter(|request| {
            request["kind"] == "season"
                && request["target"] == json!({"kind":"season","ref":target_ref})
                && request["status"] != "cancelled"
        })
        .filter_map(|request| request["requestId"].as_str().map(str::to_owned))
        .collect::<Vec<_>>();
    let at = now_ms();
    for request_id in request_ids {
        expand_registered_season(hearth, state, &request_id, config, &episodes, at);
    }
}

async fn command(
    hearth: &Arc<Hearth>,
    config: &str,
    install: Option<&str>,
    command: Value,
) -> Response<Body> {
    let Some(object) = command.as_object() else { return error(StatusCode::BAD_REQUEST, "bad_command") };
    let Some(command_id) = object.get("commandId").and_then(Value::as_str).filter(|id| valid_id(id)) else {
        return error(StatusCode::BAD_REQUEST, "bad_command");
    };
    let mut state = hearth.jobs.lock().clone();
    if let Some(stored) = state.commands.get(command_id) {
        return if stored.payload == command {
            json_response(
                StatusCode::from_u16(stored.status).unwrap_or(StatusCode::OK),
                stored.result.clone(),
            )
        } else {
            error(StatusCode::CONFLICT, "command_id_conflict")
        };
    }
    if object.get("cutoverId") != state.marker.as_ref().and_then(|marker| marker.get("cutoverId")) {
        return error(StatusCode::CONFLICT, "cutover_changed");
    }
    let outcome = match object.get("type").and_then(Value::as_str) {
        Some("start") => start_command(hearth, &mut state, config, install, object.get("arguments")),
        Some("retry") => retry_command(&mut state, object.get("arguments")),
        Some("cancel") => cancel_command(&mut state, object.get("arguments")),
        _ => Err((StatusCode::BAD_REQUEST, json!({"error":"bad_command"}))),
    };
    let (status, mut result) = match outcome {
        Ok(result) => (StatusCode::OK, result),
        Err(outcome) => outcome,
    };
    result["commandId"] = json!(command_id);
    result["denJobs"] = advertisement(&state);
    if status == StatusCode::SERVICE_UNAVAILABLE && result["error"] == "season_catalog_unavailable" {
        return json_response(status, result);
    }
    state.commands.insert(
        command_id.to_owned(),
        StoredCommand { payload: command, status: status.as_u16(), result: result.clone() },
    );
    if hearth.jobs.commit(state).is_err() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "jobs_not_durable");
    }
    json_response(status, result)
}

type CommandResult = Result<Value, (StatusCode, Value)>;

fn start_command(
    hearth: &Hearth,
    state: &mut State,
    config: &str,
    authority: Option<&str>,
    arguments: Option<&Value>,
) -> CommandResult {
    let arguments = arguments.and_then(Value::as_object).ok_or_else(bad_command)?;
    let kind = arguments.get("kind").and_then(Value::as_str).ok_or_else(bad_command)?;
    let target = arguments.get("target").and_then(Value::as_object).ok_or_else(bad_command)?;
    let target_kind = target.get("kind").and_then(Value::as_str).ok_or_else(bad_command)?;
    let target_ref = target
        .get("ref")
        .and_then(Value::as_str)
        .filter(|value| valid_target_ref(value))
        .ok_or_else(bad_command)?;
    if kind != target_kind || !matches!(kind, "film" | "episode" | "season") {
        return Err(bad_command());
    }
    let registration = state.targets.get(target_ref).filter(|registration| {
        registration.kind == kind
            && registration.config == config
            && authority.is_some_and(|authority| registration.authority == authority)
    });
    if registration.is_none() {
        return Err((StatusCode::CONFLICT, json!({"error":"target_not_registered"})));
    }
    let requested_at = command_time(arguments.get("requestedAt"))?;
    let children: Vec<(String, String)> = if kind == "season" {
        let catalog =
            state.season_catalogs.get(target_ref).filter(|catalog| {
                catalog.config == config && authority.is_some_and(|authority| catalog.authority == authority)
            }).ok_or_else(|| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error":"season_catalog_unavailable","retryable":true}),
                )
            })?;
        catalog
            .episodes
            .iter()
            .map(|episode| (episode.target_ref.clone(), episode.availability.clone()))
            .collect()
    } else {
        let availability = if registration.and_then(|registration| registration.content_ref.as_ref()).is_some() {
            "executable"
        } else {
            "wanted"
        };
        vec![(target_ref.to_owned(), availability.to_owned())]
    };
    let request_id = opaque_id("req");
    state.requests.push(json!({
        "requestId":request_id,"kind":kind,"target":{"kind":kind,"ref":target_ref},
        "status":"active","requestedAt":requested_at,
    }));
    let mut reference_ids = Vec::new();
    let mut job_ids = Vec::new();
    for (child_ref, availability) in children {
        let job_id = create_registered_job(hearth, state, config, &child_ref, &availability, requested_at)?;
        let reference_id = opaque_id("ref");
        let reference_status =
            if state.jobs.iter().any(|job| job["jobId"] == job_id && job["state"] == "completed") {
                "completed"
            } else {
                "active"
            };
        state.references.push(json!({
            "referenceId":reference_id,"requestId":request_id,"jobId":job_id,"status":reference_status,
        }));
        reference_ids.push(Value::String(reference_id));
        job_ids.push(Value::String(job_id));
    }
    refresh_request_status(state, &request_id);
    Ok(json!({"requestId":request_id,"referenceIds":reference_ids,"jobIds":job_ids}))
}

fn create_registered_job(
    hearth: &Hearth,
    state: &mut State,
    config: &str,
    target_ref: &str,
    availability: &str,
    at: i64,
) -> Result<String, (StatusCode, Value)> {
    let registration = state
        .targets
        .get(target_ref)
        .filter(|registration| registration.kind != "season" && registration.config == config)
        .cloned()
        .ok_or_else(|| (StatusCode::CONFLICT, json!({"error":"target_not_registered"})))?;
    let content = registration
        .content_ref
        .as_deref()
        .and_then(|reference| hearth.scout.as_ref()?.open_content_ref(config, reference));
    let executable = availability == "executable" && content.is_some();
    let existing = state.jobs.iter().position(|job| {
        job["target"] == json!({"kind":registration.kind,"ref":target_ref}) && job["state"] != "cancelled"
    });
    let job_id = if let Some(index) = existing {
        let job_id = state.jobs[index]["jobId"].as_str().expect("stored job id").to_owned();
        if executable && state.jobs[index]["state"] == "wanted" {
            set_job_state(&mut state.jobs[index], "queued", at);
        }
        if let Some(content) = content {
            state.execution.entry(job_id.clone()).or_insert_with(|| {
                let mut execution = execution(config, &content, registration.content_ref.as_deref().unwrap(), at);
                execution.operation_id = Some(format!(
                    "job:{job_id}:attempt:{}",
                    state.jobs[index]["attempt"].as_u64().unwrap_or(1)
                ));
                execution
            });
        }
        job_id
    } else {
        let job_id = opaque_id("job");
        let job_state = if executable { "queued" } else { "wanted" };
        state.jobs.push(job_record(&job_id, &registration.kind, target_ref, job_state, 1, at));
        if let Some(content) = content {
            let mut execution = execution(config, &content, registration.content_ref.as_deref().unwrap(), at);
            execution.operation_id = Some(format!("job:{job_id}:attempt:1"));
            state.execution.insert(job_id.clone(), execution);
        }
        job_id
    };
    Ok(job_id)
}

fn expand_registered_season(
    hearth: &Hearth,
    state: &mut State,
    request_id: &str,
    config: &str,
    episodes: &[SeasonEpisode],
    at: i64,
) {
    for episode in episodes {
        let already_referenced = state
            .references
            .iter()
            .filter(|reference| reference["requestId"] == request_id)
            .filter_map(|reference| {
                let job_id = reference["jobId"].as_str()?;
                state.jobs.iter().find(|job| job["jobId"] == job_id)
            })
            .any(|job| job["target"]["ref"] == episode.target_ref);
        if already_referenced {
            continue;
        }
        let Ok(job_id) = create_registered_job(
            hearth,
            state,
            config,
            &episode.target_ref,
            &episode.availability,
            at,
        ) else {
            continue;
        };
        let reference_id = opaque_id("ref");
        let reference_status =
            if state.jobs.iter().any(|job| job["jobId"] == job_id && job["state"] == "completed") {
                "completed"
            } else {
                "active"
            };
        state.references.push(json!({
            "referenceId":reference_id,"requestId":request_id,"jobId":job_id,"status":reference_status,
        }));
    }
    refresh_request_status(state, request_id);
}

fn retry_command(state: &mut State, arguments: Option<&Value>) -> CommandResult {
    let arguments = arguments.and_then(Value::as_object).ok_or_else(bad_command)?;
    let now = command_time(arguments.get("at"))?;
    let job_id = arguments.get("jobId").and_then(Value::as_str).ok_or_else(bad_command)?;
    let reference_id = arguments.get("referenceId").and_then(Value::as_str).ok_or_else(bad_command)?;
    if !state.references.iter().any(|reference| {
        reference["referenceId"] == reference_id
            && reference["jobId"] == job_id
            && reference["status"] == "active"
    }) {
        return Err(action_not_allowed(state, job_id));
    }
    let Some(job) = state.jobs.iter_mut().find(|job| job["jobId"] == job_id) else {
        return Err(action_not_allowed(state, job_id));
    };
    if job["state"] != "failed" {
        return Err(action_not_allowed(state, job_id));
    }
    let attempt = job["attempt"].as_u64().unwrap_or(1) + 1;
    job["state"] = json!("queued");
    job["attempt"] = json!(attempt);
    job["actions"] = actions("queued");
    job["updatedAt"] = json!(now);
    job.as_object_mut().expect("job object").remove("progress");
    release_work_reference(state, job_id);
    if let Some(execution) = state.execution.get_mut(job_id) {
        execution.source_option_id = None;
        execution.release_identity = None;
        execution.item.in_flight.clear();
        execution.operation_id = Some(format!("job:{job_id}:attempt:{attempt}"));
    }
    Ok(json!({"jobId":job_id,"attempt":attempt}))
}

fn cancel_command(state: &mut State, arguments: Option<&Value>) -> CommandResult {
    let arguments = arguments.and_then(Value::as_object).ok_or_else(bad_command)?;
    let now = command_time(arguments.get("at"))?;
    let request_id = arguments.get("requestId").and_then(Value::as_str);
    let reference_id = arguments.get("referenceId").and_then(Value::as_str);
    if request_id.is_some() == reference_id.is_some() {
        return Err(bad_command());
    }
    let mut jobs = Vec::new();
    let mut cancelled_references = Vec::new();
    if let Some(request_id) = request_id {
        let Some(request) = state.requests.iter_mut().find(|request| request["requestId"] == request_id)
        else {
            return Err((StatusCode::NOT_FOUND, json!({"error":"not_found"})));
        };
        if request["status"] == "active" {
            request["status"] = json!("cancelled");
        }
        for reference in state.references.iter_mut().filter(|reference| reference["requestId"] == request_id)
        {
            if reference["status"] == "active" {
                reference["status"] = json!("cancelled");
                if let Some(reference_id) = reference["referenceId"].as_str() {
                    cancelled_references.push(reference_id.to_owned());
                }
                if let Some(job) = reference["jobId"].as_str() {
                    jobs.push(job.to_owned());
                }
            }
        }
    } else if let Some(reference_id) = reference_id {
        let Some(reference) =
            state.references.iter_mut().find(|reference| reference["referenceId"] == reference_id)
        else {
            return Err((StatusCode::NOT_FOUND, json!({"error":"not_found"})));
        };
        if reference["status"] == "active" {
            reference["status"] = json!("cancelled");
            cancelled_references.push(reference_id.to_owned());
            jobs.push(reference["jobId"].as_str().unwrap_or_default().to_owned());
        }
        let request_id = reference["requestId"].as_str().unwrap_or_default().to_owned();
        if !state
            .references
            .iter()
            .any(|reference| reference["requestId"] == request_id && reference["status"] == "active")
        {
            if let Some(request) =
                state.requests.iter_mut().find(|request| request["requestId"] == request_id)
            {
                if request["status"] == "active" {
                    request["status"] = json!("cancelled");
                }
            }
        }
    }
    let mut cancelled_jobs = Vec::new();
    for job_id in &jobs {
        let before = state
            .jobs
            .iter()
            .find(|job| job["jobId"] == *job_id)
            .and_then(|job| job["state"].as_str())
            .map(str::to_owned);
        cancel_if_unowned(state, job_id, now);
        if before.as_deref() != Some("cancelled")
            && state.jobs.iter().any(|job| job["jobId"] == *job_id && job["state"] == "cancelled")
        {
            cancelled_jobs.push(job_id.clone());
        }
    }
    Ok(json!({"cancelledReferenceIds":cancelled_references,"cancelledJobIds":cancelled_jobs}))
}

fn command_time(value: Option<&Value>) -> Result<i64, (StatusCode, Value)> {
    value
        .and_then(Value::as_i64)
        .filter(|value| (0..=9_007_199_254_740_991).contains(value))
        .ok_or_else(bad_command)
}

fn cancel_if_unowned(state: &mut State, job_id: &str, now: i64) {
    let request_owner = state
        .references
        .iter()
        .any(|reference| reference["jobId"] == job_id && reference["status"] == "active");
    let playback_owner = state.playback_owners.get(job_id).is_some_and(|owners| !owners.is_empty());
    if request_owner || playback_owner {
        return;
    }
    let Some(job) = state.jobs.iter_mut().find(|job| job["jobId"] == job_id) else { return };
    if matches!(job["state"].as_str(), Some("completed" | "cancelled")) {
        return;
    }
    job["state"] = json!("cancelled");
    job["actions"] = json!([]);
    job["updatedAt"] = json!(now);
    job.as_object_mut().expect("job object").remove("progress");
    if let Some(execution) = state.execution.get(job_id) {
        state.content_associations.insert(
            job_id.to_owned(),
            ContentAssociation {
                config: execution.config.clone(),
                imdb: execution.item.imdb.clone(),
                season: execution.item.season,
                episode: execution.item.episode,
            },
        );
    }
    if let Some(cancel_provider_work) = release_work_reference(state, job_id) {
        if cancel_provider_work {
            if let Some(execution) = state.execution.get_mut(job_id) {
                execution.cancel_pending = true;
            }
        } else {
            state.execution.remove(job_id);
        }
    } else if let Some(execution) = state.execution.get_mut(job_id) {
        execution.cancel_pending = true;
    }
}

/// Release this job's selected provider work without discarding the job's durable wanted intent. The caller
/// decides whether the last-owner result means a provider cancellation is still necessary.
fn release_work_reference(state: &mut State, job_id: &str) -> Option<bool> {
    let work_id = state
        .work_references
        .iter()
        .find(|reference| reference["jobId"] == job_id && reference["status"] == "active")?["workId"]
        .as_str()?
        .to_owned();
    let released = den_sync::hearth_jobs_release(&json!({
        "jobId":job_id,"workReferences":state.work_references,
    }))
    .ok()?;
    state.work_references = released["workReferences"].as_array().cloned().unwrap_or_default();
    let cancel_provider_work = released["result"]["cancelProviderWork"] == true;
    if cancel_provider_work {
        if let Some(work) = state.works.iter_mut().find(|work| work["workId"] == work_id) {
            work["state"] = json!("cancelled");
        }
    }
    Some(cancel_provider_work)
}

fn bad_command() -> (StatusCode, Value) {
    (StatusCode::BAD_REQUEST, json!({"error":"bad_command"}))
}

fn action_not_allowed(state: &State, job_id: &str) -> (StatusCode, Value) {
    let job = state.jobs.iter().find(|job| job["jobId"] == job_id).cloned();
    (StatusCode::CONFLICT, json!({"error":"action_not_allowed","job":job}))
}

/// Trusted Edge drives the durable `legacy -> freezing -> active` barrier. This endpoint never accepts client job
/// commands or caller-allocated conversion ids; Core calculates the complete candidate graph.
pub async fn cutover<B>(hearth: &Arc<Hearth>, req: Request<B>) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let (parts, request_body) = req.into_parts();
    let owner = parts.headers.get("x-den-owner").and_then(|value| value.to_str().ok());
    if !playback::trusted_edge(hearth, &parts) || !owner.is_some_and(den_remux::is_grant_owner) {
        return den_http::not_found();
    }
    if hearth.jobs.file.is_none() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "jobs_storage_unavailable");
    }
    if parts.method == Method::GET {
        let state = hearth.jobs.lock();
        return json_response(StatusCode::OK, json!({"denJobs":advertisement(&state),"marker":state.marker}));
    }
    if parts.method != Method::POST || !json_content_type(&parts.headers) {
        return error(StatusCode::BAD_REQUEST, "bad_cutover");
    }
    let Some(bytes) = body(request_body, MAX_CUTOVER).await else {
        return error(StatusCode::BAD_REQUEST, "bad_cutover");
    };
    let Ok(input) = serde_json::from_slice::<Value>(&bytes) else {
        return error(StatusCode::BAD_REQUEST, "bad_cutover");
    };
    let Some(action) = input["action"].as_str() else { return error(StatusCode::BAD_REQUEST, "bad_cutover") };
    let mut state = hearth.jobs.lock().clone();
    if action == "acknowledge" && input["fence"] == "legacyScheduler" && !hearth.wanted.scheduler_idle() {
        return error(StatusCode::CONFLICT, "legacy_scheduler_draining");
    }
    let response = match action {
        "begin" if input.get("cutoverId").is_none() => begin_cutover(&mut state, &input),
        "acknowledge" | "commit" => {
            let Some(cutover_id) = input["cutoverId"].as_str().filter(|value| valid_id(value)) else {
                return error(StatusCode::BAD_REQUEST, "bad_cutover");
            };
            if action == "acknowledge" {
                acknowledge(&mut state, cutover_id, &input)
            } else {
                commit_cutover(&mut state, cutover_id, &input)
            }
        }
        _ => Err((StatusCode::BAD_REQUEST, "bad_cutover")),
    };
    let value = match response {
        Ok(value) => value,
        Err((status, code)) => return error(status, code),
    };
    if action == "commit"
        && state.execution.values().any(|execution| {
            hearth.den.open(&execution.config).ok().is_none_or(|install| !install.members.contains(&"scout"))
        })
    {
        return error(StatusCode::BAD_REQUEST, "bad_provider_handoff");
    }
    if hearth.jobs.commit(state).is_err() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "jobs_not_durable");
    }
    json_response(StatusCode::OK, value)
}

/// Trusted household control registers the ordered episode knowledge that a contract-only season command reads.
/// The public command can therefore remain exactly hearth-jobs-v1 while later catalog revisions expand only
/// requests whose original kind was `season`.
pub async fn season_catalog<B>(hearth: &Arc<Hearth>, req: Request<B>) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let (parts, request_body) = req.into_parts();
    let owner = parts.headers.get("x-den-owner").and_then(|value| value.to_str().ok());
    if !playback::trusted_edge(hearth, &parts) || !owner.is_some_and(den_remux::is_grant_owner) {
        return den_http::not_found();
    }
    if parts.method != Method::POST || !json_content_type(&parts.headers) {
        return error(StatusCode::BAD_REQUEST, "bad_season_catalog");
    }
    let Some(bytes) = body(request_body, MAX_COMMAND).await else {
        return error(StatusCode::BAD_REQUEST, "bad_season_catalog");
    };
    let Ok(input) = serde_json::from_slice::<Value>(&bytes) else {
        return error(StatusCode::BAD_REQUEST, "bad_season_catalog");
    };
    let mut state = hearth.jobs.lock().clone();
    let response = apply_season_catalog(&mut state, &input, |config, target| {
        hearth.scout.as_ref().and_then(|scout| scout.open_content_ref(config, target))
    });
    let value = match response {
        Ok(value) => value,
        Err((status, code)) => return error(status, code),
    };
    if hearth.jobs.commit(state).is_err() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "jobs_not_durable");
    }
    json_response(StatusCode::OK, value)
}

fn apply_season_catalog<F>(
    state: &mut State,
    input: &Value,
    mut open: F,
) -> Result<Value, (StatusCode, &'static str)>
where
    F: FnMut(&str, &str) -> Option<(String, Option<i64>, Option<i64>)>,
{
    let object = input.as_object().ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
    let exact = ["target", "revision", "previousRevision", "config", "episodes", "at"];
    if object.len() != exact.len() || exact.iter().any(|key| !object.contains_key(*key)) {
        return Err((StatusCode::BAD_REQUEST, "bad_season_catalog"));
    }
    let target = object["target"].as_object().ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
    if target.len() != 2 || target["kind"] != "season" {
        return Err((StatusCode::BAD_REQUEST, "bad_season_catalog"));
    }
    let target_ref = target["ref"]
        .as_str()
        .filter(|value| valid_target_ref(value))
        .ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
    let revision = object["revision"]
        .as_str()
        .filter(|value| valid_id(value))
        .ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
    let previous = match &object["previousRevision"] {
        Value::Null => None,
        Value::String(value) if valid_id(value) => Some(value.as_str()),
        _ => return Err((StatusCode::BAD_REQUEST, "bad_season_catalog")),
    };
    let config = object["config"]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
    let at = object["at"]
        .as_i64()
        .filter(|value| (0..=9_007_199_254_740_991).contains(value))
        .ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
    let replay_key = format!("{target_ref}\n{revision}");
    if let Some(stored) = state.season_catalog_replays.get(&replay_key) {
        return if stored.payload == *input {
            Ok(stored.result.clone())
        } else {
            Err((StatusCode::CONFLICT, "season_catalog_revision_conflict"))
        };
    }
    let current = state.season_catalogs.get(target_ref).map(|catalog| catalog.revision.as_str());
    if current != previous {
        return Err((StatusCode::CONFLICT, "season_catalog_changed"));
    }
    let episodes = object["episodes"].as_array().ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
    if episodes.is_empty() || episodes.len() > wanted::MAX_ITEMS {
        return Err((StatusCode::BAD_REQUEST, "bad_season_catalog"));
    }
    let mut catalog_episodes = Vec::with_capacity(episodes.len());
    let mut opened = HashMap::new();
    for episode in episodes {
        let episode = episode.as_object().ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
        if episode.len() != 2 || !episode.contains_key("target") || !episode.contains_key("availability") {
            return Err((StatusCode::BAD_REQUEST, "bad_season_catalog"));
        }
        let episode_target = episode["target"]
            .as_object()
            .filter(|target| target.len() == 2 && target["kind"] == "episode")
            .ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
        let episode_ref = episode_target["ref"]
            .as_str()
            .filter(|value| valid_target_ref(value))
            .ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
        let availability = episode["availability"]
            .as_str()
            .filter(|value| matches!(*value, "executable" | "wanted"))
            .ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
        if opened.contains_key(episode_ref) {
            return Err((StatusCode::BAD_REQUEST, "bad_season_catalog"));
        }
        let content = open(config, episode_ref)
            .filter(|(_, season, episode)| season.is_some() && episode.is_some())
            .ok_or((StatusCode::BAD_REQUEST, "bad_season_catalog"))?;
        opened.insert(episode_ref.to_owned(), content);
        catalog_episodes.push(SeasonEpisode {
            target_ref: episode_ref.to_owned(),
            availability: availability.to_owned(),
        });
    }
    state.season_catalogs.insert(
        target_ref.to_owned(),
        SeasonCatalog {
            revision: revision.to_owned(),
            config: config.to_owned(),
            authority: String::new(),
            episodes: catalog_episodes.clone(),
        },
    );

    let request_ids: Vec<String> = state
        .requests
        .iter()
        .filter(|request| {
            request["kind"] == "season"
                && request["target"] == json!({"kind":"season","ref":target_ref})
                && request["status"] != "cancelled"
        })
        .filter_map(|request| request["requestId"].as_str().map(str::to_owned))
        .collect();
    let mut appended_reference_ids = Vec::new();
    let mut appended_job_ids = Vec::new();
    for request_id in request_ids {
        let appended = expand_season_request(state, &request_id, config, &catalog_episodes, &opened, at);
        appended_reference_ids.extend(appended.0);
        appended_job_ids.extend(appended.1);
    }
    let result = json!({
        "target":{"kind":"season","ref":target_ref},
        "revision":revision,
        "appendedReferenceIds":appended_reference_ids,
        "appendedJobIds":appended_job_ids,
    });
    state
        .season_catalog_replays
        .insert(replay_key, StoredCatalogUpdate { payload: input.clone(), result: result.clone() });
    Ok(result)
}

fn expand_season_request(
    state: &mut State,
    request_id: &str,
    config: &str,
    episodes: &[SeasonEpisode],
    opened: &HashMap<String, (String, Option<i64>, Option<i64>)>,
    at: i64,
) -> (Vec<String>, Vec<String>) {
    let mut reference_ids = Vec::new();
    let mut job_ids = Vec::new();
    for episode in episodes {
        let Some(content) = opened.get(&episode.target_ref) else { continue };
        let already_referenced = state
            .references
            .iter()
            .filter(|reference| reference["requestId"] == request_id)
            .filter_map(|reference| {
                let job_id = reference["jobId"].as_str()?;
                state.jobs.iter().find(|job| job["jobId"] == job_id)
            })
            .any(|job| job_matches_content(state, job, "episode", &episode.target_ref, config, content));
        if already_referenced {
            continue;
        }
        let existing = reusable_job(state, "episode", &episode.target_ref, config, content);
        let job_id = if let Some(index) = existing {
            let job_id = state.jobs[index]["jobId"].as_str().expect("stored job id").to_owned();
            if episode.availability == "executable" && state.jobs[index]["state"] == "wanted" {
                set_job_state(&mut state.jobs[index], "queued", at);
            }
            if !state.execution.contains_key(&job_id) {
                let mut run = execution(config, content, &episode.target_ref, at);
                let attempt = state.jobs[index]["attempt"].as_u64().unwrap_or(1);
                run.operation_id = Some(format!("job:{job_id}:attempt:{attempt}"));
                state.execution.insert(job_id.clone(), run);
            }
            job_id
        } else {
            let job_id = opaque_id("job");
            let job_state = if episode.availability == "wanted" { "wanted" } else { "queued" };
            state.jobs.push(job_record(&job_id, "episode", &episode.target_ref, job_state, 1, at));
            let mut run = execution(config, content, &episode.target_ref, at);
            run.operation_id = Some(format!("job:{job_id}:attempt:1"));
            state.execution.insert(job_id.clone(), run);
            job_id
        };
        let reference_id = opaque_id("ref");
        let reference_status =
            if state.jobs.iter().any(|job| job["jobId"] == job_id && job["state"] == "completed") {
                "completed"
            } else {
                "active"
            };
        state.references.push(json!({
            "referenceId":reference_id,"requestId":request_id,"jobId":job_id,"status":reference_status,
        }));
        reference_ids.push(reference_id);
        job_ids.push(job_id);
    }
    if !reference_ids.is_empty() {
        refresh_request_status(state, request_id);
    }
    (reference_ids, job_ids)
}

fn begin_cutover(state: &mut State, input: &Value) -> Result<Value, (StatusCode, &'static str)> {
    let minimum = input["minimumClientGeneration"]
        .as_u64()
        .filter(|value| *value > 0)
        .ok_or((StatusCode::BAD_REQUEST, "bad_cutover"))?;
    if let Some(marker) = &state.marker {
        return if marker["minimumClientGeneration"] == minimum {
            Ok(json!({"marker":marker}))
        } else {
            Err((StatusCode::CONFLICT, "cutover_changed"))
        };
    }
    let cutover_id = opaque_id("cut");
    state.marker = Some(json!({
        "cutoverId":cutover_id,"phase":"freezing","minimumClientGeneration":minimum,
        "fences":{"edge":{"state":"pending"},"legacyScheduler":{"state":"pending"}},
        "conversion":{"state":"pending"},
    }));
    Ok(json!({"marker":state.marker}))
}

fn acknowledge(
    state: &mut State,
    cutover_id: &str,
    input: &Value,
) -> Result<Value, (StatusCode, &'static str)> {
    let marker = state.marker.as_mut().ok_or((StatusCode::CONFLICT, "cutover_changed"))?;
    if marker["cutoverId"] != cutover_id || marker["phase"] != "freezing" {
        return Err((StatusCode::CONFLICT, "cutover_changed"));
    }
    let fence = input["fence"]
        .as_str()
        .filter(|fence| matches!(*fence, "edge" | "legacyScheduler"))
        .ok_or((StatusCode::BAD_REQUEST, "bad_cutover"))?;
    let at = input["at"].as_u64().ok_or((StatusCode::BAD_REQUEST, "bad_cutover"))?;
    let current = &marker["fences"][fence];
    if current["state"] == "acknowledged" {
        if current["at"] != at {
            return Err((StatusCode::CONFLICT, "fence_conflict"));
        }
    } else {
        marker["fences"][fence] = json!({"state":"acknowledged","at":at});
    }
    Ok(json!({"marker":marker}))
}

fn commit_cutover(
    state: &mut State,
    cutover_id: &str,
    input: &Value,
) -> Result<Value, (StatusCode, &'static str)> {
    let marker = state.marker.as_ref().ok_or((StatusCode::CONFLICT, "cutover_changed"))?;
    if marker["cutoverId"] != cutover_id {
        return Err((StatusCode::CONFLICT, "cutover_changed"));
    }
    if marker["phase"] == "active" {
        return if marker["legacySnapshotRevision"] == input["legacySnapshotRevision"] {
            Ok(json!({"marker":marker,"migrationReceipts":state.migration_receipts}))
        } else {
            Err((StatusCode::CONFLICT, "conversion_conflict"))
        };
    }
    let conversion = json!({
        "marker":marker,
        "legacySnapshotRevision":input["legacySnapshotRevision"],
        "legacyLeaseRow":input["legacyLeaseRow"],
        "legacyRows":input["legacyRows"],
        "probeReceipts":input["probeReceipts"],
        "discardedStoredFields":input["discardedStoredFields"],
        "activatedAt":input["activatedAt"],
    });
    let converted = den_sync::hearth_jobs_convert(&conversion).map_err(|code| match code.as_str() {
        "legacy_fence_not_acknowledged" => (StatusCode::CONFLICT, "legacy_fence_not_acknowledged"),
        _ => (StatusCode::BAD_REQUEST, "bad_conversion"),
    })?;
    let mut candidate = state.clone();
    candidate.marker = Some(converted["marker"].clone());
    candidate.requests = array(&converted, "requests")?;
    candidate.references = array(&converted, "references")?;
    candidate.jobs = array(&converted, "jobs")?;
    candidate.works = array(&converted, "works")?;
    candidate.work_references = array(&converted, "workReferences")?;
    candidate.adoptions = array(&converted, "adoptions")?;
    candidate.migration_receipts = array(&converted, "migrationReceipts")?;
    install_migration_targets(&mut candidate, input)?;
    install_migration_execution(&mut candidate, input)?;
    *state = candidate;
    Ok(json!({"marker":state.marker,"migrationReceipts":state.migration_receipts}))
}

fn array(value: &Value, key: &str) -> Result<Vec<Value>, (StatusCode, &'static str)> {
    value[key].as_array().cloned().ok_or((StatusCode::BAD_REQUEST, "bad_conversion"))
}

/// Install display companions for every frozen row in the same candidate state as the converted graph. Edge may
/// fill presentation gaps, but only for the exact row and frozen revision; it never supplies identities or targets.
fn install_migration_targets(
    state: &mut State,
    input: &Value,
) -> Result<(), (StatusCode, &'static str)> {
    let revision = input["legacySnapshotRevision"]
        .as_str()
        .filter(|value| valid_id(value))
        .ok_or((StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?;
    let rows = input["legacyRows"]
        .as_array()
        .ok_or((StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?;
    let mut handoffs = HashMap::new();
    let edge_presentation = input.get("edgePresentation").unwrap_or(&Value::Null);
    if !edge_presentation.is_null() && !edge_presentation.is_array() {
        return Err((StatusCode::BAD_REQUEST, "bad_conversion_presentation"));
    }
    for handoff in edge_presentation.as_array().into_iter().flatten() {
        let object = handoff
            .as_object()
            .ok_or((StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?;
        if object.len() != 3
            || !object.contains_key("sourceName")
            || !object.contains_key("sourceRevision")
            || !object.contains_key("presentation")
            || object["sourceRevision"] != revision
            || !valid_presentation(&object["presentation"])
        {
            return Err((StatusCode::BAD_REQUEST, "bad_conversion_presentation"));
        }
        let source = object["sourceName"]
            .as_str()
            .filter(|value| valid_id(value))
            .ok_or((StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?;
        if handoffs.insert(source.to_owned(), object["presentation"].clone()).is_some() {
            return Err((StatusCode::BAD_REQUEST, "bad_conversion_presentation"));
        }
    }
    for receipt in state.migration_receipts.clone() {
        let source = receipt["sourceName"]
            .as_str()
            .ok_or((StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?;
        let row = rows
            .iter()
            .find(|row| row["name"] == source)
            .ok_or((StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?;
        let job_id = receipt["jobId"]
            .as_str()
            .ok_or((StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?;
        let target = state
            .jobs
            .iter()
            .find(|job| job["jobId"] == job_id)
            .and_then(|job| job.get("target"))
            .ok_or((StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?;
        let target_ref = target["ref"]
            .as_str()
            .ok_or((StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?;
        let (kind, content, video, season, episode) = legacy_target_identity(source)?;
        let derived = legacy_row_presentation(row, source, season, episode)?;
        let mut presentation = handoffs.remove(source).unwrap_or(derived);
        if let Some(season) = season {
            match presentation.get("season").and_then(Value::as_u64) {
                Some(value) if value == u64::from(season) => {}
                None => presentation["season"] = json!(season),
                _ => return Err((StatusCode::BAD_REQUEST, "bad_conversion_presentation")),
            }
        }
        if let Some(episode) = episode {
            match presentation.get("episode").and_then(Value::as_u64) {
                Some(value) if value == u64::from(episode) => {}
                None => presentation["episode"] = json!(episode),
                _ => return Err((StatusCode::BAD_REQUEST, "bad_conversion_presentation")),
            }
        }
        if !valid_presentation(&presentation) {
            return Err((StatusCode::BAD_REQUEST, "bad_conversion_presentation"));
        }
        let locale = presentation["displayLocale"].as_str().expect("validated locale").to_owned();
        state.targets.insert(
            target_ref.to_owned(),
            TargetRegistration {
                authority: "legacy".to_owned(),
                config: String::new(),
                kind: kind.to_owned(),
                content,
                identity: video,
                presentations: HashMap::from([(locale, presentation.clone())]),
                presentation,
                content_ref: None,
            },
        );
    }
    if !handoffs.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "bad_conversion_presentation"));
    }
    Ok(())
}

fn legacy_target_identity(
    source: &str,
) -> Result<(&'static str, Value, Value, Option<u32>, Option<u32>), (StatusCode, &'static str)> {
    let parts = source.split(':').collect::<Vec<_>>();
    match parts.as_slice() {
        ["download", "movie", id, "-1", "-1"] if !id.is_empty() => {
            let content = json!({"namespace":"tmdb","type":"movie","id":id});
            Ok(("film", content.clone(), json!({"content":content,"id":"movie"}), None, None))
        }
        ["download", "tv", id, season, episode] if !id.is_empty() => {
            let season = season
                .parse::<u32>()
                .map_err(|_| (StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?;
            let episode = episode
                .parse::<u32>()
                .map_err(|_| (StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?;
            let content = json!({"namespace":"tmdb","type":"tv","id":id});
            Ok((
                "episode",
                content.clone(),
                json!({"content":content,"id":format!("episode:{season}:{episode}")}),
                Some(season),
                Some(episode),
            ))
        }
        _ => Err((StatusCode::BAD_REQUEST, "bad_conversion_presentation")),
    }
}

fn legacy_row_presentation(
    row: &Value,
    source: &str,
    season: Option<u32>,
    episode: Option<u32>,
) -> Result<Value, (StatusCode, &'static str)> {
    let parts = source.split(':').collect::<Vec<_>>();
    let title = match migration_stamped(row, "title") {
        None => None,
        Some(value) => Some(
            value
                .as_str()
                .and_then(|title| serde_json::from_str::<Value>(title).ok())
                .filter(Value::is_object)
                .ok_or((StatusCode::BAD_REQUEST, "bad_conversion_presentation"))?,
        ),
    };
    if let Some(title) = &title {
        let media_id = parts.get(2).and_then(|id| id.parse::<u64>().ok());
        let valid = title["mediaId"].as_u64() == media_id
            && if let (Some(season), Some(episode)) = (season, episode) {
                title["mediaType"] == "tv"
                    && title["season"].as_u64() == Some(u64::from(season))
                    && title["episode"].as_u64() == Some(u64::from(episode))
            } else {
                title["mediaType"] == "movie"
            };
        if !valid {
            return Err((StatusCode::BAD_REQUEST, "bad_conversion_presentation"));
        }
    }
    let name = title
        .as_ref()
        .and_then(|title| title["title"].as_str())
        .filter(|title| !title.is_empty())
        .unwrap_or("Saved title");
    let mut presentation = json!({"name":name,"displayLocale":"und"});
    if let Some(season) = season {
        presentation["season"] = json!(season);
    }
    if let Some(episode) = episode {
        presentation["episode"] = json!(episode);
    }
    Ok(presentation)
}

/// The trusted handoff supplies the private install capability and the provider's stable search coordinates. Every
/// classification, work join and operation id is rebuilt from Core's converted receipt plus the exact frozen row;
/// the handoff item must name that same row and target. Every live converted job must have one handoff before
/// activation.
fn install_migration_execution(state: &mut State, input: &Value) -> Result<(), (StatusCode, &'static str)> {
    let handoffs =
        input["providerHandoffs"].as_array().ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
    let mut handoffs_by_source = HashMap::new();
    for handoff in handoffs {
        let object = handoff.as_object().ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
        if object.len() != 3
            || !object.contains_key("sourceName")
            || !object.contains_key("config")
            || !object.contains_key("item")
        {
            return Err((StatusCode::BAD_REQUEST, "bad_provider_handoff"));
        }
        let source = object["sourceName"]
            .as_str()
            .filter(|value| valid_id(value))
            .ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
        let config = object["config"]
            .as_str()
            .filter(|value| !value.is_empty())
            .ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
        let item = serde_json::from_value::<wanted::Item>(object["item"].clone())
            .map_err(|_| (StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
        if handoffs_by_source.insert(source.to_owned(), (config.to_owned(), item)).is_some() {
            return Err((StatusCode::BAD_REQUEST, "bad_provider_handoff"));
        }
    }
    let rows = input["legacyRows"].as_array().ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
    let activated_at =
        input["activatedAt"].as_i64().ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
    for receipt in state.migration_receipts.clone() {
        let classification = receipt["classification"].as_str().unwrap_or_default();
        if !matches!(classification, "queued" | "active" | "wanted") {
            continue;
        }
        let source =
            receipt["sourceName"].as_str().ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
        let (config, item) =
            handoffs_by_source.remove(source).ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
        let row = rows
            .iter()
            .find(|row| row["name"] == source)
            .ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
        let mut item = migration_item(row, item, activated_at)?;
        let release_identity = if matches!(classification, "queued" | "active") {
            Some(migration_release_identity(row)?)
        } else {
            None
        };
        if let Some(identity) = &release_identity {
            item.in_flight = vec![identity.clone()];
        }
        let job_id =
            receipt["jobId"].as_str().ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?.to_owned();
        let adoption = classification == "active";
        let operation_id = if adoption {
            let work_id =
                receipt["workId"].as_str().ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
            state
                .adoptions
                .iter()
                .find(|adoption| adoption["workId"] == work_id)
                .and_then(|adoption| adoption["operationId"].as_str())
                .map(str::to_owned)
                .ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?
        } else if let Some(work_id) = receipt["workId"].as_str() {
            format!("start:{work_id}")
        } else {
            format!("job:{job_id}:attempt:1")
        };
        state.execution.insert(
            job_id,
            Execution {
                config,
                item,
                source_option_id: None,
                release_identity,
                cancel_pending: false,
                running: false,
                adoption,
                operation_id: Some(operation_id),
                retry_at: 0,
            },
        );
    }
    if !handoffs_by_source.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "bad_provider_handoff"));
    }
    Ok(())
}

fn migration_stamped<'a>(row: &'a Value, name: &str) -> Option<&'a Value> {
    row["values"][name]["value"].as_object()?.values().next()
}

fn migration_item(
    row: &Value,
    mut item: wanted::Item,
    activated_at: i64,
) -> Result<wanted::Item, (StatusCode, &'static str)> {
    let source = row["name"]
        .as_str()
        .and_then(|name| name.strip_prefix("download:"))
        .ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
    let title = migration_stamped(row, "title")
        .and_then(Value::as_str)
        .and_then(|title| serde_json::from_str::<Value>(title).ok())
        .ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
    let parts: Vec<&str> = source.split(':').collect();
    let (season, episode) = match parts.as_slice() {
        ["movie", _, "-1", "-1"] => (None, None),
        ["tv", _, season, episode] => (
            Some(season.parse().map_err(|_| (StatusCode::BAD_REQUEST, "bad_provider_handoff"))?),
            Some(episode.parse().map_err(|_| (StatusCode::BAD_REQUEST, "bad_provider_handoff"))?),
        ),
        _ => return Err((StatusCode::BAD_REQUEST, "bad_provider_handoff")),
    };
    let expected_media_type = if season.is_some() { "tv" } else { "movie" };
    if item.key != source
        || item.season != season
        || item.episode != episode
        || title["mediaType"] != expected_media_type
        || (season.is_some()
            && (title["season"].as_u64() != season.map(u64::from)
                || title["episode"].as_u64() != episode.map(u64::from)))
    {
        return Err((StatusCode::BAD_REQUEST, "bad_provider_handoff"));
    }
    let queued_at = migration_stamped(row, "queuedAt")
        .and_then(Value::as_i64)
        .ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))?;
    item.air_date = title["airDate"].as_i64().or(item.air_date);
    item.tried.clear();
    item.retries = 0;
    item.since = activated_at;
    item.queued_at = Some(queued_at);
    item.in_flight.clear();
    item.valid().then_some(item).ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))
}

fn migration_release_identity(row: &Value) -> Result<String, (StatusCode, &'static str)> {
    migration_stamped(row, "release")
        .and_then(Value::as_str)
        .and_then(|release| serde_json::from_str::<Value>(release).ok())
        .and_then(|release| release["identity"].as_str().map(str::to_owned))
        .filter(|identity| !identity.is_empty())
        .ok_or((StatusCode::BAD_REQUEST, "bad_provider_handoff"))
}

/// One bounded scheduler pass. Work is reserved durably before any provider call, and every outcome commits before
/// the next pass. A restart may repeat an in-flight provider call, but Scout/provider adds are keyed by the same
/// release and conversion adoptions keep their stable operation record.
pub async fn tick(hearth: &Arc<Hearth>, now: i64) {
    if !hearth.jobs.scheduler_active() {
        return;
    }
    let selected = {
        let mut state = hearth.jobs.lock().clone();
        let mut selected = None;
        let start = state
            .scheduler_cursor
            .as_deref()
            .and_then(|cursor| state.jobs.iter().position(|job| job["jobId"] == cursor))
            .map_or(0, |index| (index + 1) % state.jobs.len().max(1));
        for offset in 0..state.jobs.len() {
            let job = &state.jobs[(start + offset) % state.jobs.len()];
            let Some(job_id) = job["jobId"].as_str() else { continue };
            let Some(execution) = state.execution.get(job_id) else { continue };
            let schedulable = match job["state"].as_str() {
                Some("wanted") => wanted::preparation_due(&execution.item, now),
                Some("queued" | "active") => true,
                _ => false,
            };
            if !execution.running && execution.retry_at <= now && (execution.cancel_pending || schedulable) {
                selected = Some(job_id.to_owned());
                break;
            }
        }
        let selected = selected.map(|job_id| {
            state.scheduler_cursor = Some(job_id.clone());
            let adoption = if let Some(execution) = state.execution.get_mut(&job_id) {
                execution.running = true;
                execution.adoption
            } else {
                false
            };
            let adoption_run = if adoption {
                state
                    .work_references
                    .iter()
                    .find(|reference| reference["jobId"] == job_id)
                    .and_then(|reference| reference["workId"].as_str())
                    .and_then(|work_id| {
                        state.adoptions.iter_mut().find(|adoption| adoption["workId"] == work_id)
                    })
                    .map(|adoption| {
                        if adoption["state"] == "consumed" {
                            AdoptionRun::Reconcile(adoption["response"].clone())
                        } else {
                            adoption["state"] = json!("in_flight");
                            AdoptionRun::Perform(
                                adoption["operationId"].as_str().unwrap_or_default().to_owned(),
                            )
                        }
                    })
                    .unwrap_or(AdoptionRun::None)
            } else {
                AdoptionRun::None
            };
            Selected { job_id, adoption: adoption_run }
        });
        if selected.is_some() && hearth.jobs.commit(state).is_err() {
            None
        } else {
            selected
        }
    };
    let Some(selected) = selected else { return };
    let job_id = selected.job_id;
    let execution = hearth.jobs.lock().execution.get(&job_id).cloned();
    let Some(execution) = execution else { return };
    let outcome = if execution.cancel_pending {
        wanted::cancel_preparation(
            hearth,
            &execution.config,
            &execution.item,
            execution.source_option_id.as_deref(),
        )
        .await;
        ScheduleOutcome::Cancelled
    } else if let Some(source) = execution.source_option_id.as_deref() {
        match wanted::observe_preparation(hearth, &execution.config, &execution.item, source).await {
            wanted::PreparationObservation::Ready => ScheduleOutcome::Completed,
            wanted::PreparationObservation::Preparing => ScheduleOutcome::Active,
            wanted::PreparationObservation::Unavailable => ScheduleOutcome::Search,
            wanted::PreparationObservation::Unanswered => ScheduleOutcome::Unanswered,
        }
    } else {
        ScheduleOutcome::Search
    };
    let mut adoption_response = None;
    let outcome = if matches!(outcome, ScheduleOutcome::Search) {
        let operation_id = execution.operation_id.as_deref().unwrap_or(&job_id);
        let started = if let Some(identity) = execution.release_identity.as_deref() {
            match &selected.adoption {
                AdoptionRun::Reconcile(response) if response["decision"] == "unavailable" => {
                    adoption_response = Some(response.clone());
                    wanted::PreparationStart::Rejected { identity: identity.to_owned() }
                }
                adoption => {
                    let (operation_id, add) = match adoption {
                        AdoptionRun::Perform(operation_id) => (operation_id.as_str(), true),
                        AdoptionRun::Reconcile(response) => {
                            adoption_response = Some(response.clone());
                            (operation_id, false)
                        }
                        AdoptionRun::None => (operation_id, true),
                    };
                    wanted::start_converted_preparation(
                        hearth,
                        &execution.config,
                        &execution.item,
                        identity,
                        operation_id,
                        add,
                    )
                    .await
                }
            }
        } else {
            wanted::start_preparation(hearth, &execution.config, &execution.item, operation_id).await
        };
        match started {
            wanted::PreparationStart::Started { identity, source_option_id } => {
                if let AdoptionRun::Perform(operation_id) = &selected.adoption {
                    adoption_response = Some(json!({
                        "decision":"adopted","providerOperationId":operation_id,
                    }));
                }
                ScheduleOutcome::Started { identity, source_option_id }
            }
            wanted::PreparationStart::Nothing => {
                if matches!(selected.adoption, AdoptionRun::Perform(_)) {
                    adoption_response = Some(json!({"decision":"unavailable"}));
                }
                ScheduleOutcome::Wanted
            }
            wanted::PreparationStart::Rejected { identity } => {
                // A converted queued owner has no adoption run of its own, but it can still own the same work as
                // an active converted sibling. Persist the definitive provider rejection on that shared adoption
                // so every sibling replays it instead of reconciling the dead release with add=false.
                adoption_response = Some(json!({"decision":"unavailable"}));
                ScheduleOutcome::Rejected { identity }
            }
            wanted::PreparationStart::Unanswered => ScheduleOutcome::Unanswered,
        }
    } else {
        outcome
    };
    settle_schedule(hearth, &job_id, outcome, adoption_response, now);
}

struct Selected {
    job_id: String,
    adoption: AdoptionRun,
}

enum AdoptionRun {
    None,
    Perform(String),
    Reconcile(Value),
}

enum ScheduleOutcome {
    Search,
    Started { identity: String, source_option_id: String },
    Active,
    Completed,
    Wanted,
    Rejected { identity: String },
    Unanswered,
    Cancelled,
}

fn settle_schedule(
    hearth: &Hearth,
    job_id: &str,
    outcome: ScheduleOutcome,
    adoption_response: Option<Value>,
    now: i64,
) {
    let mut state = hearth.jobs.lock().clone();
    if matches!(&outcome, ScheduleOutcome::Wanted | ScheduleOutcome::Rejected { .. }) {
        // The selected release disappeared or was definitively rejected. Relinquish that work partition now,
        // while retaining the job's wanted intent so a later release can join the correct shared partition.
        release_work_reference(&mut state, job_id);
    }
    let mut attach_work_identity = None;
    let Some(execution) = state.execution.get_mut(job_id) else { return };
    execution.running = false;
    let Some(job) = state.jobs.iter_mut().find(|job| job["jobId"] == job_id) else { return };
    match outcome {
        ScheduleOutcome::Started { identity, source_option_id } => {
            execution.retry_at = 0;
            for previous in std::mem::take(&mut execution.item.in_flight) {
                if previous != identity && !execution.item.tried.contains(&previous) {
                    execution.item.tried.push(previous);
                }
            }
            execution.release_identity = Some(identity.clone());
            attach_work_identity = Some(identity.clone());
            execution.source_option_id = Some(source_option_id);
            execution.item.in_flight = vec![identity];
            set_job_state(job, "active", now);
            consume_adoption(&mut state, job_id, adoption_response.as_ref());
        }
        ScheduleOutcome::Active => {
            execution.retry_at = now.saturating_add(15_000);
            set_job_state(job, "active", now);
        }
        ScheduleOutcome::Completed => {
            set_job_state(job, "completed", now);
            complete_references(&mut state, job_id);
            consume_adoption(&mut state, job_id, adoption_response.as_ref());
        }
        ScheduleOutcome::Wanted => {
            execution.retry_at = 0;
            execution.item.retries += 1;
            execution.item.since = now;
            execution.source_option_id = None;
            execution.release_identity = None;
            execution.adoption = false;
            let attempt = job["attempt"].as_u64().unwrap_or(1);
            execution.operation_id =
                Some(format!("job:{job_id}:attempt:{attempt}:search:{}", execution.item.retries));
            set_job_state(job, "wanted", now);
            consume_adoption(&mut state, job_id, adoption_response.as_ref());
        }
        ScheduleOutcome::Rejected { identity } => {
            for rejected in
                std::mem::take(&mut execution.item.in_flight).into_iter().chain(std::iter::once(identity))
            {
                if !execution.item.tried.contains(&rejected) {
                    execution.item.tried.push(rejected);
                }
            }
            execution.retry_at = 0;
            execution.source_option_id = None;
            execution.release_identity = None;
            execution.adoption = false;
            let attempt = job["attempt"].as_u64().unwrap_or(1);
            execution.operation_id =
                Some(format!("job:{job_id}:attempt:{attempt}:alternative:{}", execution.item.tried.len()));
            set_job_state(job, "queued", now);
            consume_adoption(&mut state, job_id, adoption_response.as_ref());
        }
        ScheduleOutcome::Unanswered => {
            // Keep the neutral state; the next bounded pass retries. No provider polling answer is persisted.
            execution.retry_at = now.saturating_add(wanted::UNANSWERED_WAIT_MS);
        }
        ScheduleOutcome::Cancelled => {
            state.execution.remove(job_id);
        }
        ScheduleOutcome::Search => unreachable!(),
    }
    if let Some(identity) = attach_work_identity {
        attach_work(&mut state, job_id, &identity);
    }
    let _ = hearth.jobs.commit(state);
}

fn attach_work(state: &mut State, job_id: &str, identity: &str) {
    if state
        .work_references
        .iter()
        .any(|reference| reference["jobId"] == job_id && reference["status"] == "active")
    {
        return;
    }
    let shared = state.execution.iter().find_map(|(other_job, execution)| {
        if other_job == job_id || execution.release_identity.as_deref() != Some(identity) {
            return None;
        }
        state
            .work_references
            .iter()
            .find(|reference| reference["jobId"] == other_job.as_str() && reference["status"] == "active")
            .and_then(|reference| reference["workId"].as_str())
            .map(str::to_owned)
    });
    let work_id = shared.unwrap_or_else(|| {
        let work_id = opaque_id("work");
        state.works.push(json!({"workId":work_id,"state":"active"}));
        work_id
    });
    state.work_references.push(json!({
        "workReferenceId":opaque_id("wref"),"workId":work_id,"jobId":job_id,"status":"active",
    }));
}

fn set_job_state(job: &mut Value, state: &str, now: i64) {
    job["state"] = json!(state);
    job["actions"] = actions(state);
    job["updatedAt"] = json!(now);
}

fn complete_references(state: &mut State, job_id: &str) {
    let mut requests = Vec::new();
    for reference in state.references.iter_mut().filter(|reference| reference["jobId"] == job_id) {
        if reference["status"] == "active" {
            reference["status"] = json!("completed");
            if let Some(request) = reference["requestId"].as_str() {
                requests.push(request.to_owned());
            }
        }
    }
    for request_id in requests {
        if !state
            .references
            .iter()
            .any(|reference| reference["requestId"] == request_id && reference["status"] == "active")
        {
            if let Some(request) =
                state.requests.iter_mut().find(|request| request["requestId"] == request_id)
            {
                request["status"] = json!("completed");
            }
        }
    }
}

fn refresh_request_status(state: &mut State, request_id: &str) {
    let status = if state
        .references
        .iter()
        .any(|reference| reference["requestId"] == request_id && reference["status"] == "active")
    {
        "active"
    } else {
        "completed"
    };
    if let Some(request) = state.requests.iter_mut().find(|request| request["requestId"] == request_id) {
        if request["status"] != "cancelled" {
            request["status"] = json!(status);
        }
    }
}

fn consume_adoption(state: &mut State, job_id: &str, response: Option<&Value>) {
    let work = state
        .work_references
        .iter()
        .find(|reference| reference["jobId"] == job_id)
        .and_then(|reference| reference["workId"].as_str());
    let Some(work) = work else { return };
    if let Some(adoption) = state.adoptions.iter_mut().find(|adoption| adoption["workId"] == work) {
        adoption["state"] = json!("consumed");
        if let Some(response) = response {
            adoption["response"] = response.clone();
        }
    }
}

pub fn start(hearth: Arc<Hearth>) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(15));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            tick(&hearth, now_ms()).await;
        }
    });
}

pub fn legacy_provider_mutation(method: &Method, uri: &hyper::Uri) -> bool {
    if *method == Method::DELETE {
        return true;
    }
    let query = uri.query().unwrap_or_default();
    uri.path().contains("/p/")
        && query.split('&').any(|field| matches!(field, "prefetch=1" | "op=reannounce"))
}

pub fn legacy_retired(phase: &str) -> Option<Response<Body>> {
    match phase {
        "freezing" => Some(error(StatusCode::SERVICE_UNAVAILABLE, "jobs_cutover_in_progress")),
        "active" => Some(error(StatusCode::GONE, "legacy_jobs_retired")),
        _ => None,
    }
}

fn load(file: &Path) -> State {
    match std::fs::read(file) {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
            eprintln!("jobs: {} is unreadable ({error}); refusing to infer a cutover", file.display());
            State::default()
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => State::default(),
        Err(error) => {
            eprintln!("jobs: couldn't read {} ({error}); refusing to infer a cutover", file.display());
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

    fn lease() -> Value {
        json!({
            "kind":"set","schema":2,"name":"download-lease","values":{
                "lease":{"value":{"strings":["apple-tv","8"]},"at":[100,0,"device"]}
            }
        })
    }

    fn wanted_row() -> Value {
        json!({
            "kind":"set","schema":2,"name":"download:tv:1399:2:2","values":{
                "title":{"value":{"string":"{\"episode\":2,\"mediaId\":1399,\"mediaType\":\"tv\",\"season\":2}"},"at":[100,0,"device"]},
                "queuedAt":{"value":{"int":100},"at":[100,0,"device"]},
                "exhausted":{"value":{"bool":true},"at":[100,0,"device"]}
            }
        })
    }

    fn live_row(name: &str, identity: &str) -> Value {
        let episode = name.rsplit(':').next().unwrap();
        json!({
            "kind":"set","schema":2,"name":name,"values":{
                "title":{"value":{"string":format!("{{\"episode\":{episode},\"mediaId\":1399,\"mediaType\":\"tv\",\"season\":2}}")},"at":[100,0,"device"]},
                "queuedAt":{"value":{"int":100},"at":[100,0,"device"]},
                "release":{"value":{"string":format!("{{\"identity\":\"{identity}\",\"label\":\"pack\",\"url\":\"/p/ticket\"}}")},"at":[100,0,"device"]}
            }
        })
    }

    fn provider_handoff(source_name: &str, episode: u32) -> Value {
        let key = source_name.strip_prefix("download:").unwrap();
        json!({
            "sourceName":source_name,
            "config":"config",
            "item":{"key":key,"imdb":"tt0001399","season":2,"episode":episode,"since":0}
        })
    }

    fn begin_input() -> Value {
        json!({"action":"begin","minimumClientGeneration":1})
    }

    fn commit_input(cutover_id: &str) -> Value {
        json!({
            "action":"commit","cutoverId":cutover_id,"legacySnapshotRevision":"revision-one",
            "legacyLeaseRow":lease(),"legacyRows":[wanted_row()],"probeReceipts":[],
            "discardedStoredFields":["lease","retries"],"activatedAt":200,
            "providerHandoffs":[provider_handoff("download:tv:1399:2:2", 2)],
        })
    }

    fn frozen() -> State {
        let mut state = State::default();
        begin_cutover(&mut state, &begin_input()).unwrap();
        let cutover_id = state.marker.as_ref().unwrap()["cutoverId"].as_str().unwrap().to_owned();
        acknowledge(&mut state, &cutover_id, &json!({"fence":"edge","at":150})).unwrap();
        acknowledge(&mut state, &cutover_id, &json!({"fence":"legacyScheduler","at":160})).unwrap();
        state
    }

    #[test]
    fn conversion_commits_once_and_restart_recovers_the_same_graph_and_command() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("hearth-jobs.json");
        let jobs = Jobs::new(Some(file.clone()));
        let mut state = frozen();
        let cutover_id = state.marker.as_ref().unwrap()["cutoverId"].as_str().unwrap().to_owned();
        let first = commit_cutover(&mut state, &cutover_id, &commit_input(&cutover_id)).unwrap();
        let job_id = state.jobs[0]["jobId"].as_str().unwrap().to_owned();
        state.commands.insert(
            "cmd-lost".into(),
            StoredCommand {
                payload: json!({"commandId":"cmd-lost","cutoverId":cutover_id.clone(),"type":"cancel","arguments":{"jobId":job_id}}),
                status: 200,
                result: json!({"jobId":job_id}),
            },
        );
        jobs.commit(state).unwrap();

        let restarted = Jobs::new(Some(file));
        let mut state = restarted.lock().clone();
        assert_eq!(phase(&state), "active");
        assert_eq!(state.jobs[0]["state"], "wanted");
        assert_eq!(state.targets.len(), 1, "the converted descriptor survives the same restart");
        let target_ref = state.jobs[0]["target"]["ref"].as_str().unwrap();
        assert_eq!(descriptor(&state, target_ref, None).unwrap()["name"], "Saved title");
        assert_eq!(state.commands["cmd-lost"].result["jobId"], job_id);
        let replay = commit_cutover(&mut state, &cutover_id, &commit_input(&cutover_id)).unwrap();
        assert_eq!(replay, first);
        assert_eq!(state.jobs[0]["jobId"], job_id);
    }

    #[test]
    fn conversion_atomically_describes_completed_and_cancelled_history() {
        let mut state = frozen();
        let cutover_id = state.marker.as_ref().unwrap()["cutoverId"].as_str().unwrap().to_owned();
        let completed = json!({
            "kind":"set","schema":2,"name":"download:movie:553:-1:-1","values":{
                "title":{"value":{"string":"{\"mediaId\":553,\"mediaType\":\"movie\",\"title\":\"Film Done\"}"},"at":[100,0,"device"]},
                "queuedAt":{"value":{"int":100},"at":[100,0,"device"]},
                "release":{"value":{"string":"{\"identity\":\"done\"}"},"at":[100,0,"device"]},
                "announced":{"value":{"bool":true},"at":[101,0,"device"]}
            }
        });
        let cancelled = json!({
            "kind":"set","schema":2,"name":"download:movie:552:-1:-1","values":{
                "removed":{"value":{"bool":true},"at":[102,0,"device"]}
            }
        });
        let input = json!({
            "action":"commit","cutoverId":cutover_id,"legacySnapshotRevision":"revision-history",
            "legacyLeaseRow":lease(),"legacyRows":[completed,cancelled],"probeReceipts":[],
            "discardedStoredFields":[],"activatedAt":200,"providerHandoffs":[],
            "edgePresentation":[{
                "sourceName":"download:movie:553:-1:-1","sourceRevision":"revision-history",
                "presentation":{"name":"Film Done","artwork":{"poster":"https://images.invalid/done.jpg"},"displayLocale":"en-US"}
            }]
        });
        commit_cutover(&mut state, &cutover_id, &input).unwrap();
        assert_eq!(state.targets.len(), 2);
        let completed_target = state
            .jobs
            .iter()
            .find(|job| job["state"] == "completed")
            .unwrap()["target"]["ref"]
            .as_str()
            .unwrap();
        let cancelled_target = state
            .jobs
            .iter()
            .find(|job| job["state"] == "cancelled")
            .unwrap()["target"]["ref"]
            .as_str()
            .unwrap();
        assert_eq!(descriptor(&state, completed_target, None).unwrap()["name"], "Film Done");
        assert_eq!(descriptor(&state, cancelled_target, None).unwrap()["name"], "Saved title");
        assert_eq!(state.migration_receipts.len(), 2, "private receipts remain in durable state");
    }

    #[test]
    fn frozen_conversion_requires_and_derives_every_live_execution_handoff() {
        let mut state = frozen();
        let cutover_id = state.marker.as_ref().unwrap()["cutoverId"].as_str().unwrap().to_owned();
        let queued = live_row("download:tv:1399:2:1", "shared-pack");
        let active = live_row("download:tv:1399:2:3", "shared-pack");
        let wanted = wanted_row();
        let mut input = json!({
            "action":"commit","cutoverId":cutover_id,"legacySnapshotRevision":"revision-live",
            "legacyLeaseRow":lease(),"legacyRows":[queued,active,wanted],
            "probeReceipts":[{"rowName":"download:tv:1399:2:3","operationId":"probe-one","observedAt":150,"answer":{"kind":"preparing"}}],
            "discardedStoredFields":["lease"],"activatedAt":200,
            "providerHandoffs":[
                provider_handoff("download:tv:1399:2:1", 1),
                provider_handoff("download:tv:1399:2:2", 2),
                provider_handoff("download:tv:1399:2:3", 3)
            ]
        });
        let mut rejected = state.clone();
        commit_cutover(&mut state, &cutover_id, &input).unwrap();
        assert_eq!(state.execution.len(), 3);
        let by_source = |source: &str| {
            state
                .migration_receipts
                .iter()
                .find(|receipt| receipt["sourceName"] == source)
                .and_then(|receipt| receipt["jobId"].as_str())
                .unwrap()
        };
        let queued = &state.execution[by_source("download:tv:1399:2:1")];
        assert_eq!(queued.release_identity.as_deref(), Some("shared-pack"));
        assert_eq!(queued.item.imdb, "tt0001399");
        assert!(queued.operation_id.as_deref().is_some_and(|id| id.starts_with("start:work_")));
        let active_job = by_source("download:tv:1399:2:3").to_owned();
        let active = &state.execution[&active_job];
        assert!(active.adoption);
        let adoption = state.adoptions.first().unwrap();
        assert_eq!(active.operation_id.as_deref(), adoption["operationId"].as_str());
        assert!(state.execution[by_source("download:tv:1399:2:2")].release_identity.is_none());

        input["providerHandoffs"].as_array_mut().unwrap().pop();
        assert_eq!(
            commit_cutover(&mut rejected, &cutover_id, &input),
            Err((StatusCode::BAD_REQUEST, "bad_provider_handoff"))
        );
        assert_eq!(phase(&rejected), "freezing");

        adoption_recovery_round_trip(state, &active_job);
    }

    fn adoption_recovery_round_trip(mut state: State, job_id: &str) {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("jobs.json");
        let jobs = Jobs::new(Some(file.clone()));
        let operation = state.adoptions[0]["operationId"].clone();
        state.adoptions[0]["state"] = json!("in_flight");
        state.execution.get_mut(job_id).unwrap().running = true;
        jobs.commit(state).unwrap();

        let restarted = Jobs::new(Some(file.clone()));
        let mut state = restarted.lock().clone();
        assert_eq!(state.adoptions[0]["state"], "in_flight");
        assert_eq!(state.adoptions[0]["operationId"], operation);
        assert!(!state.execution[job_id].running);
        let response = json!({"decision":"adopted","providerOperationId":"provider-pack"});
        consume_adoption(&mut state, job_id, Some(&response));
        restarted.commit(state).unwrap();

        let replay = Jobs::new(Some(file));
        assert_eq!(replay.lock().adoptions[0]["response"], response);
        assert_eq!(replay.lock().adoptions[0]["state"], "consumed");
    }

    #[test]
    fn retry_and_shared_cancel_match_the_normative_command_results() {
        let mut state = State {
            requests: vec![
                json!({"requestId":"req-a","kind":"episode","target":{"kind":"episode","ref":"content-shared"},"status":"active","requestedAt":1}),
                json!({"requestId":"req-b","kind":"episode","target":{"kind":"episode","ref":"content-shared"},"status":"active","requestedAt":2}),
            ],
            references: vec![
                json!({"referenceId":"ref-a","requestId":"req-a","jobId":"job-shared","status":"active"}),
                json!({"referenceId":"ref-b","requestId":"req-b","jobId":"job-shared","status":"active"}),
            ],
            jobs: vec![job_record("job-shared", "episode", "content-shared", "failed", 1, 1)],
            execution: HashMap::from([(
                "job-shared".into(),
                execution("config", &("tt0000001".into(), Some(1), Some(1)), "content-shared", 1),
            )]),
            ..State::default()
        };
        assert_eq!(
            retry_command(&mut state, Some(&json!({"jobId":"job-shared","referenceId":"ref-a","at":20}))),
            Ok(json!({"jobId":"job-shared","attempt":2}))
        );
        set_job_state(&mut state.jobs[0], "active", 21);
        assert_eq!(
            cancel_command(&mut state, Some(&json!({"referenceId":"ref-a","at":30}))),
            Ok(json!({"cancelledReferenceIds":["ref-a"],"cancelledJobIds":[]}))
        );
        assert_eq!(state.jobs[0]["state"], "active");
        assert_eq!(
            cancel_command(&mut state, Some(&json!({"referenceId":"ref-b","at":40}))),
            Ok(json!({"cancelledReferenceIds":["ref-b"],"cancelledJobIds":["job-shared"]}))
        );
    }

    #[tokio::test]
    async fn generation_gate_distinguishes_native_update_from_web_reload() {
        let mut state = frozen();
        let cutover_id = state.marker.as_ref().unwrap()["cutoverId"].as_str().unwrap().to_owned();
        commit_cutover(&mut state, &cutover_id, &commit_input(&cutover_id)).unwrap();
        for (kind, error_code) in [("native", "client_update_required"), ("web", "client_reload_required")] {
            let mut headers = hyper::HeaderMap::new();
            headers.insert("x-den-client", hyper::header::HeaderValue::from_str(kind).unwrap());
            headers.insert("x-den-client-generation", hyper::header::HeaderValue::from_static("0"));
            let response = gate(&state, &headers, true, "target_resolve").unwrap_err();
            assert_eq!(response.status(), StatusCode::UPGRADE_REQUIRED);
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["error"], error_code);
            assert_eq!(body["minimumClientGeneration"], 1);
        }
        state.marker.as_mut().unwrap()["phase"] = json!("freezing");
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-den-client", hyper::header::HeaderValue::from_static("native"));
        headers.insert("x-den-client-generation", hyper::header::HeaderValue::from_static("1"));
        let response = gate(&state, &headers, true, "target_resolve").unwrap_err();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["error"], "jobs_cutover_in_progress");
    }

    #[tokio::test]
    async fn shared_work_is_cancelled_only_after_its_last_job_owner() {
        let mut state = State {
            marker: Some(json!({"phase":"active"})),
            jobs: vec![
                job_record("job-one", "episode", "content-one", "active", 1, 1),
                job_record("job-two", "episode", "content-two", "active", 1, 1),
            ],
            works: vec![json!({"workId":"work-shared","state":"active"})],
            work_references: vec![
                json!({"workReferenceId":"wref-one","workId":"work-shared","jobId":"job-one","status":"active"}),
                json!({"workReferenceId":"wref-two","workId":"work-shared","jobId":"job-two","status":"active"}),
            ],
            execution: HashMap::from([
                ("job-one".into(), execution("config", &("tt1".into(), Some(1), Some(1)), "content-one", 1)),
                ("job-two".into(), execution("config", &("tt1".into(), Some(1), Some(2)), "content-two", 1)),
            ]),
            ..State::default()
        };
        cancel_if_unowned(&mut state, "job-one", 2);
        assert_eq!(state.work_references[0]["status"], "released");
        assert_eq!(state.works[0]["state"], "active");
        assert!(!state.execution.contains_key("job-one"));

        cancel_if_unowned(&mut state, "job-two", 3);
        assert_eq!(state.work_references[1]["status"], "released");
        assert_eq!(state.works[0]["state"], "cancelled");
        assert!(state.execution["job-two"].cancel_pending);
    }

    #[test]
    fn changing_release_rebinds_shared_work_before_cancellation() {
        let mut first = execution("config", &("tt1".into(), Some(1), Some(1)), "content-one", 1);
        first.release_identity = Some("release-a".into());
        let mut second = execution("config", &("tt1".into(), Some(1), Some(2)), "content-two", 1);
        second.release_identity = Some("release-b".into());
        let mut state = State {
            marker: Some(json!({"phase":"active"})),
            jobs: vec![
                job_record("job-one", "episode", "content-one", "active", 1, 1),
                job_record("job-two", "episode", "content-two", "active", 1, 1),
            ],
            works: vec![
                json!({"workId":"work-a","state":"active"}),
                json!({"workId":"work-b","state":"active"}),
            ],
            work_references: vec![
                json!({"workReferenceId":"wref-one-a","workId":"work-a","jobId":"job-one","status":"active"}),
                json!({"workReferenceId":"wref-two-b","workId":"work-b","jobId":"job-two","status":"active"}),
            ],
            execution: HashMap::from([("job-one".into(), first), ("job-two".into(), second)]),
            ..State::default()
        };

        assert_eq!(release_work_reference(&mut state, "job-one"), Some(true));
        assert!(state.execution.contains_key("job-one"), "releasing a vanished release lost wanted intent");
        state.execution.get_mut("job-one").unwrap().release_identity = Some("release-b".into());
        attach_work(&mut state, "job-one", "release-b");

        let rebound = state
            .work_references
            .iter()
            .find(|reference| reference["jobId"] == "job-one" && reference["status"] == "active")
            .unwrap();
        assert_eq!(rebound["workId"], "work-b");
        cancel_if_unowned(&mut state, "job-one", 2);
        assert_eq!(state.works[1]["state"], "active");
        assert!(!state.execution.contains_key("job-one"), "cancelling the rebound job scheduled provider B");
        assert!(state.execution.contains_key("job-two"));
        assert!(state.work_references.iter().any(|reference| {
            reference["jobId"] == "job-two"
                && reference["workId"] == "work-b"
                && reference["status"] == "active"
        }));
    }

    #[test]
    fn playback_owner_keeps_a_job_alive_after_its_request_is_cancelled() {
        let mut state = State {
            marker: Some(json!({"phase":"active"})),
            jobs: vec![job_record("job-one", "film", "content-one", "active", 1, 1)],
            references: vec![json!({
                "referenceId":"ref-one","requestId":"req-one","jobId":"job-one","status":"cancelled"
            })],
            playback_owners: HashMap::from([("job-one".into(), vec!["session:one".into()])]),
            ..State::default()
        };
        cancel_if_unowned(&mut state, "job-one", 2);
        assert_eq!(state.jobs[0]["state"], "active");
        state.playback_owners.clear();
        cancel_if_unowned(&mut state, "job-one", 3);
        assert_eq!(state.jobs[0]["state"], "cancelled");
    }

    #[test]
    fn restart_drops_dead_playback_owners_so_the_request_can_cancel() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("hearth-jobs.json");
        let jobs = Jobs::new(Some(file.clone()));
        jobs.commit(State {
            marker: Some(json!({"phase":"active"})),
            requests: vec![json!({
                "requestId":"req-one","kind":"film","target":{"kind":"film","ref":"content-one"},
                "status":"active","requestedAt":1
            })],
            references: vec![json!({
                "referenceId":"ref-one","requestId":"req-one","jobId":"job-one","status":"active"
            })],
            jobs: vec![job_record("job-one", "film", "content-one", "failed", 1, 1)],
            execution: HashMap::from([(
                "job-one".into(),
                execution("config", &("tt0000001".into(), None, None), "content-one", 1),
            )]),
            playback_owners: HashMap::from([("job-one".into(), vec!["session:lost".into()])]),
            ..State::default()
        })
        .unwrap();

        let restarted = Jobs::new(Some(file));
        let mut state = restarted.lock().clone();
        assert!(state.playback_owners.is_empty());
        assert_eq!(
            cancel_command(&mut state, Some(&json!({"referenceId":"ref-one","at":2}))),
            Ok(json!({"cancelledReferenceIds":["ref-one"],"cancelledJobIds":["job-one"]}))
        );
        assert_eq!(state.jobs[0]["state"], "cancelled");
        assert!(!matches!(state.jobs[0]["state"].as_str(), Some("active" | "failed")));
    }

    #[test]
    fn restart_cancels_only_the_job_orphaned_by_a_dead_playback_session() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("hearth-jobs.json");
        let jobs = Jobs::new(Some(file.clone()));
        jobs.commit(State {
            marker: Some(json!({"phase":"active"})),
            requests: vec![
                json!({
                    "requestId":"req-orphaned","kind":"film",
                    "target":{"kind":"film","ref":"content-orphaned"},
                    "status":"cancelled","requestedAt":1
                }),
                json!({
                    "requestId":"req-live","kind":"film","target":{"kind":"film","ref":"content-live"},
                    "status":"active","requestedAt":1
                }),
            ],
            references: vec![
                json!({
                    "referenceId":"ref-orphaned","requestId":"req-orphaned",
                    "jobId":"job-orphaned","status":"cancelled"
                }),
                json!({
                    "referenceId":"ref-live","requestId":"req-live","jobId":"job-live","status":"active"
                }),
            ],
            jobs: vec![
                job_record("job-orphaned", "film", "content-orphaned", "active", 1, 1),
                job_record("job-live", "film", "content-live", "active", 1, 1),
            ],
            execution: HashMap::from([
                (
                    "job-orphaned".into(),
                    execution("config", &("tt0000001".into(), None, None), "content-orphaned", 1),
                ),
                (
                    "job-live".into(),
                    execution("config", &("tt0000002".into(), None, None), "content-live", 1),
                ),
            ]),
            playback_owners: HashMap::from([("job-orphaned".into(), vec!["session:lost".into()])]),
            ..State::default()
        })
        .unwrap();

        let restarted = Jobs::new(Some(file));
        let state = restarted.lock();
        assert!(state.playback_owners.is_empty());
        assert_eq!(
            state.jobs.iter().find(|job| job["jobId"] == "job-orphaned").unwrap()["state"],
            "cancelled"
        );
        assert_eq!(state.jobs.iter().find(|job| job["jobId"] == "job-live").unwrap()["state"], "active");
        assert!(state.execution["job-orphaned"].cancel_pending);
        assert!(!state.execution["job-live"].cancel_pending);
    }

    #[test]
    fn restart_cancels_a_failed_playback_only_job_with_no_request_reference() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("hearth-jobs.json");
        let jobs = Jobs::new(Some(file.clone()));
        jobs.commit(State { marker: Some(json!({"phase":"active"})), ..State::default() }).unwrap();

        let job_id = jobs
            .claim_playback(
                "config",
                "content-playback-only",
                &("tt0000003".into(), None, None),
                "session:lost",
                1,
            )
            .unwrap();
        jobs.settle_playback(&job_id, "failed", 2);
        {
            let state = jobs.lock();
            assert!(state.requests.is_empty());
            assert!(state.references.is_empty());
            assert_eq!(state.jobs[0]["state"], "failed");
            assert_ne!(state.jobs[0]["actions"], json!([]));
        }

        let restarted = Jobs::new(Some(file));
        let state = restarted.lock();
        assert!(state.playback_owners.is_empty());
        assert!(state.requests.is_empty());
        assert!(state.references.is_empty());
        assert_eq!(state.jobs[0]["state"], "cancelled");
        assert_eq!(state.jobs[0]["actions"], json!([]));
    }

    #[test]
    fn playback_joins_a_converted_content_owner_before_cancellation() {
        let mut converted = execution("config", &("tt0001399".into(), Some(2), Some(2)), "tv:1399:2:2", 1);
        converted.release_identity = Some("shared-pack".into());
        let jobs = Jobs::new(None);
        jobs.commit(State {
            marker: Some(json!({"phase":"active"})),
            requests: vec![json!({
                "requestId":"req-converted","kind":"episode",
                "target":{"kind":"episode","ref":"legacy-content:tv:1399:2:2"},
                "status":"active","requestedAt":1
            })],
            references: vec![json!({
                "referenceId":"ref-converted","requestId":"req-converted",
                "jobId":"job-converted","status":"active"
            })],
            jobs: vec![job_record("job-converted", "episode", "legacy-content:tv:1399:2:2", "active", 1, 1)],
            works: vec![json!({"workId":"work-converted","state":"active"})],
            work_references: vec![json!({
                "workReferenceId":"wref-converted","workId":"work-converted",
                "jobId":"job-converted","status":"active"
            })],
            execution: HashMap::from([("job-converted".into(), converted)]),
            ..State::default()
        })
        .unwrap();

        let claimed = jobs.claim_playback(
            "config",
            "content_current_scout_ref",
            &("tt0001399".into(), Some(2), Some(2)),
            "session:playback",
            2,
        );
        assert_eq!(claimed.as_deref(), Some("job-converted"));

        let mut state = jobs.lock().clone();
        assert_eq!(
            cancel_command(&mut state, Some(&json!({"referenceId":"ref-converted","at":3}))),
            Ok(json!({"cancelledReferenceIds":["ref-converted"],"cancelledJobIds":[]}))
        );
        assert_eq!(state.jobs[0]["state"], "active");
        assert_eq!(state.works[0]["state"], "active");
        assert!(state
            .work_references
            .iter()
            .any(|reference| { reference["jobId"] == "job-converted" && reference["status"] == "active" }));
        assert_eq!(state.playback_owners["job-converted"], ["session:playback"]);
    }

    #[test]
    fn successful_playback_retry_settles_the_same_failed_durable_job() {
        let jobs = Jobs::new(None);
        let state = State {
            requests: vec![json!({
                "requestId":"req-one","kind":"film","target":{"kind":"film","ref":"content-one"},
                "status":"active","requestedAt":1
            })],
            references: vec![json!({
                "referenceId":"ref-one","requestId":"req-one","jobId":"job-one","status":"active"
            })],
            jobs: vec![job_record("job-one", "film", "content-one", "failed", 1, 1)],
            ..State::default()
        };
        jobs.commit(state).unwrap();
        jobs.settle_playback("job-one", "completed", 2);
        let settled = jobs.lock();
        assert_eq!(settled.jobs[0]["state"], "completed");
        assert_eq!(settled.references[0]["status"], "completed");
        assert_eq!(settled.requests[0]["status"], "completed");
    }
}
