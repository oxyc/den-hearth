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
    playback_owners: HashMap<String, Vec<String>>,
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
    #[serde(default)]
    retry_at: i64,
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
        let existing = state.jobs.iter().position(|job| {
            job["target"] == json!({"kind":target_kind,"ref":content_ref}) && job["state"] != "cancelled"
        });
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
        self.commit(state).ok()?;
        Some(job_id)
    }

    pub fn settle_playback(&self, job_id: &str, outcome: &str, now: i64) {
        let mut state = self.lock().clone();
        let Some(job) = state.jobs.iter_mut().find(|job| job["jobId"] == job_id) else { return };
        if let Some(execution) = state.execution.get_mut(job_id) {
            execution.running = false;
        }
        match outcome {
            "completed" => {
                set_job_state(job, "completed", now);
                complete_references(&mut state, job_id);
            }
            "failed" => set_job_state(job, "failed", now),
            _ => set_job_state(job, "active", now),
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
        "minimumClientGeneration":marker.and_then(|m| m["minimumClientGeneration"].as_u64()).unwrap_or(MINIMUM_CLIENT_GENERATION),
        "cutoverId":marker.and_then(|m| m["cutoverId"].as_str()),
        "phase":phase(state),
    })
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
        retry_at: 0,
    }
}

fn opaque_id(prefix: &str) -> String {
    let mut random = [0u8; 16];
    getrandom::fill(&mut random).expect("operating system randomness");
    format!("{prefix}_{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(random))
}

fn valid_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && value.bytes().all(|byte| byte.is_ascii_graphic())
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
            hyper::header::HeaderValue::from_static("content-type, x-den-client, x-den-client-generation"),
        );
        return response;
    }
    let install = match hearth.den.open(config) {
        Ok(install) if install.members.contains(&"scout") => install,
        _ => return error(StatusCode::BAD_REQUEST, "bad_config"),
    };
    let mutation = req.method() == Method::POST;
    let snapshot = hearth.jobs.lock().clone();
    if let Err(response) = gate(&snapshot, req.headers(), mutation, "jobs") {
        return *response;
    }
    if phase(&snapshot) == "legacy" {
        return den_http::not_found();
    }
    if phase(&snapshot) == "freezing" {
        let mut graph = Jobs::graph(&snapshot);
        graph["jobs"].as_array_mut().into_iter().flatten().for_each(|job| job["actions"] = json!([]));
        return json_response(StatusCode::OK, json!({"denJobs":advertisement(&snapshot),"records":graph}));
    }
    match *req.method() {
        Method::GET | Method::HEAD => read(&snapshot, path),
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

fn read(state: &State, path: &str) -> Response<Body> {
    let segments: Vec<&str> = path.trim_matches('/').split('/').filter(|part| !part.is_empty()).collect();
    let selected = match segments.as_slice() {
        [] => Some(json!({"records":Jobs::graph(state)})),
        ["commands", id] => state.commands.get(*id).map(|stored| stored.result.clone()),
        ["requests", id] => state.requests.iter().find(|record| record["requestId"] == **id).cloned(),
        ["jobs", id] => state.jobs.iter().find(|record| record["jobId"] == **id).cloned(),
        _ => return den_http::not_found(),
    };
    match selected {
        Some(mut value) => {
            if segments.is_empty() {
                let Ok(projected) = den_sync::jobs_project(&value["records"]) else {
                    return error(StatusCode::INTERNAL_SERVER_ERROR, "invalid_job_store");
                };
                value["records"] = projected;
            }
            value["denJobs"] = advertisement(state);
            json_response(StatusCode::OK, value)
        }
        None => error(StatusCode::NOT_FOUND, "not_found"),
    }
}

async fn command(
    hearth: &Arc<Hearth>,
    config: &str,
    _install: Option<&str>,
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
    let now = now_ms();
    let outcome = match object.get("type").and_then(Value::as_str) {
        Some("start") => start_command(hearth, &mut state, config, object.get("arguments"), now),
        Some("retry") => retry_command(&mut state, object.get("arguments"), now),
        Some("cancel") => cancel_command(&mut state, object.get("arguments"), now),
        _ => Err((StatusCode::BAD_REQUEST, json!({"error":"bad_command"}))),
    };
    let (status, mut result) = match outcome {
        Ok(result) => (StatusCode::OK, result),
        Err(outcome) => outcome,
    };
    result["commandId"] = json!(command_id);
    result["denJobs"] = advertisement(&state);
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
    arguments: Option<&Value>,
    now: i64,
) -> CommandResult {
    let arguments = arguments.and_then(Value::as_object).ok_or_else(bad_command)?;
    let kind = arguments.get("kind").and_then(Value::as_str).ok_or_else(bad_command)?;
    let target = arguments.get("target").and_then(Value::as_object).ok_or_else(bad_command)?;
    let target_kind = target.get("kind").and_then(Value::as_str).ok_or_else(bad_command)?;
    let target_ref =
        target.get("ref").and_then(Value::as_str).filter(|value| valid_id(value)).ok_or_else(bad_command)?;
    if kind != target_kind || !matches!(kind, "film" | "episode" | "season") {
        return Err(bad_command());
    }
    let children: Vec<(String, String)> = if kind == "season" {
        arguments
            .get("episodes")
            .and_then(Value::as_array)
            .map(|episodes| {
                episodes
                    .iter()
                    .filter_map(|episode| {
                        let target = episode.as_object()?;
                        if target.get("kind")?.as_str()? != "episode" {
                            return None;
                        }
                        Some(("episode".to_owned(), target.get("ref")?.as_str()?.to_owned()))
                    })
                    .collect()
            })
            .unwrap_or_default()
    } else {
        vec![(kind.to_owned(), target_ref.to_owned())]
    };
    let mut opened = Vec::new();
    for (child_kind, child_ref) in &children {
        let content = hearth.scout.as_ref().and_then(|scout| scout.open_content_ref(config, child_ref));
        let valid_kind = content.as_ref().is_some_and(|(_, season, episode)| {
            (*child_kind == "film" && season.is_none() && episode.is_none())
                || (*child_kind == "episode" && season.is_some() && episode.is_some())
        });
        if !valid_kind {
            return Err(bad_command());
        }
        opened.push(content.expect("validated content"));
    }
    let request_id = opaque_id("req");
    state.requests.push(json!({
        "requestId":request_id,"kind":kind,"target":{"kind":kind,"ref":target_ref},
        "status":"active","requestedAt":now,
    }));
    let mut reference_ids = Vec::new();
    let mut job_ids = Vec::new();
    for ((child_kind, child_ref), content) in children.into_iter().zip(opened) {
        let existing = state.jobs.iter().position(|job| {
            job["target"] == json!({"kind":child_kind,"ref":child_ref}) && job["state"] != "cancelled"
        });
        let job_id = if let Some(index) = existing {
            state.jobs[index]["jobId"].as_str().expect("stored job id").to_owned()
        } else {
            let id = opaque_id("job");
            state.jobs.push(job_record(&id, &child_kind, &child_ref, "queued", 1, now));
            state.execution.insert(id.clone(), execution(config, &content, &child_ref, now));
            id
        };
        let reference_id = opaque_id("ref");
        state.references.push(json!({
            "referenceId":reference_id,"requestId":request_id,"jobId":job_id,"status":"active",
        }));
        reference_ids.push(Value::String(reference_id));
        job_ids.push(Value::String(job_id));
    }
    Ok(json!({"requestId":request_id,"referenceIds":reference_ids,"jobIds":job_ids}))
}

fn retry_command(state: &mut State, arguments: Option<&Value>, now: i64) -> CommandResult {
    let arguments = arguments.and_then(Value::as_object).ok_or_else(bad_command)?;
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
    if let Some(execution) = state.execution.get_mut(job_id) {
        execution.source_option_id = None;
        execution.release_identity = None;
        execution.item.in_flight.clear();
    }
    Ok(json!({"job":job,"referenceId":reference_id}))
}

fn cancel_command(state: &mut State, arguments: Option<&Value>, now: i64) -> CommandResult {
    let arguments = arguments.and_then(Value::as_object).ok_or_else(bad_command)?;
    let request_id = arguments.get("requestId").and_then(Value::as_str);
    let reference_id = arguments.get("referenceId").and_then(Value::as_str);
    if request_id.is_some() == reference_id.is_some() {
        return Err(bad_command());
    }
    let mut jobs = Vec::new();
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
    for job_id in &jobs {
        cancel_if_unowned(state, job_id, now);
    }
    Ok(json!({"requestId":request_id,"referenceId":reference_id,"jobIds":jobs}))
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
    if state
        .work_references
        .iter()
        .any(|reference| reference["jobId"] == job_id && reference["status"] == "active")
    {
        if let Ok(released) = den_sync::hearth_jobs_release(&json!({
            "jobId":job_id,"workReferences":state.work_references,
        })) {
            state.work_references = released["workReferences"].as_array().cloned().unwrap_or_default();
            if released["result"]["cancelProviderWork"] == true {
                let work_id = state
                    .work_references
                    .iter()
                    .find(|reference| reference["jobId"] == job_id)
                    .and_then(|reference| reference["workId"].as_str())
                    .map(str::to_owned);
                if let Some(work_id) = work_id {
                    if let Some(work) = state.works.iter_mut().find(|work| work["workId"] == work_id) {
                        work["state"] = json!("cancelled");
                    }
                }
                if let Some(execution) = state.execution.get_mut(job_id) {
                    execution.cancel_pending = true;
                }
            } else {
                state.execution.remove(job_id);
            }
        }
    } else if let Some(execution) = state.execution.get_mut(job_id) {
        execution.cancel_pending = true;
    }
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
    if hearth.jobs.commit(state).is_err() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "jobs_not_durable");
    }
    json_response(StatusCode::OK, value)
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
    state.marker = Some(converted["marker"].clone());
    state.requests = array(&converted, "requests")?;
    state.references = array(&converted, "references")?;
    state.jobs = array(&converted, "jobs")?;
    state.works = array(&converted, "works")?;
    state.work_references = array(&converted, "workReferences")?;
    state.adoptions = array(&converted, "adoptions")?;
    state.migration_receipts = array(&converted, "migrationReceipts")?;
    install_migration_execution(state, input);
    Ok(json!({"marker":state.marker,"migrationReceipts":state.migration_receipts}))
}

fn array(value: &Value, key: &str) -> Result<Vec<Value>, (StatusCode, &'static str)> {
    value[key].as_array().cloned().ok_or((StatusCode::BAD_REQUEST, "bad_conversion"))
}

/// Optional private execution hints accompany the exact frozen snapshot. They are never passed to Core or exposed
/// in migration receipts. Each hint names an existing legacy row and carries the old durable `/wanted` search
/// input, which has no temporary URL or provider polling state.
fn install_migration_execution(state: &mut State, input: &Value) {
    let Some(hints) = input["wantedItems"].as_array() else { return };
    for hint in hints {
        let (Some(source), Some(config), Ok(item)) = (
            hint["sourceName"].as_str(),
            hint["config"].as_str(),
            serde_json::from_value::<wanted::Item>(hint["item"].clone()),
        ) else {
            continue;
        };
        let Some(job_id) = state
            .migration_receipts
            .iter()
            .find(|receipt| receipt["sourceName"] == source)
            .and_then(|receipt| receipt["jobId"].as_str())
            .map(str::to_owned)
        else {
            continue;
        };
        let adoption = state
            .migration_receipts
            .iter()
            .any(|receipt| receipt["sourceName"] == source && !receipt["adoptionId"].is_null());
        state.execution.insert(
            job_id,
            Execution {
                config: config.to_owned(),
                item,
                source_option_id: None,
                release_identity: None,
                cancel_pending: false,
                running: false,
                adoption,
                retry_at: 0,
            },
        );
    }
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
        for job in &state.jobs {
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
        if let Some(job_id) = &selected {
            let adoption = if let Some(execution) = state.execution.get_mut(job_id) {
                execution.running = true;
                execution.adoption
            } else {
                false
            };
            if adoption {
                if let Some(work_id) = state
                    .work_references
                    .iter()
                    .find(|reference| reference["jobId"] == *job_id)
                    .and_then(|reference| reference["workId"].as_str())
                    .map(str::to_owned)
                {
                    if let Some(adoption) = state
                        .adoptions
                        .iter_mut()
                        .find(|adoption| adoption["workId"] == work_id && adoption["state"] != "consumed")
                    {
                        adoption["state"] = json!("in_flight");
                    }
                }
            }
            let _ = hearth.jobs.commit(state);
        }
        selected
    };
    let Some(job_id) = selected else { return };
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
    let outcome = if matches!(outcome, ScheduleOutcome::Search) {
        match wanted::start_preparation(hearth, &execution.config, &execution.item).await {
            wanted::PreparationStart::Started { identity, source_option_id } => {
                ScheduleOutcome::Started { identity, source_option_id }
            }
            wanted::PreparationStart::Nothing => ScheduleOutcome::Wanted,
            wanted::PreparationStart::Unanswered => ScheduleOutcome::Unanswered,
        }
    } else {
        outcome
    };
    settle_schedule(hearth, &job_id, outcome, now);
}

enum ScheduleOutcome {
    Search,
    Started { identity: String, source_option_id: String },
    Active,
    Completed,
    Wanted,
    Unanswered,
    Cancelled,
}

fn settle_schedule(hearth: &Hearth, job_id: &str, outcome: ScheduleOutcome, now: i64) {
    let mut state = hearth.jobs.lock().clone();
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
            consume_adoption(&mut state, job_id);
        }
        ScheduleOutcome::Active => {
            execution.retry_at = now.saturating_add(15_000);
            set_job_state(job, "active", now);
        }
        ScheduleOutcome::Completed => {
            set_job_state(job, "completed", now);
            complete_references(&mut state, job_id);
            consume_adoption(&mut state, job_id);
        }
        ScheduleOutcome::Wanted => {
            execution.retry_at = 0;
            execution.item.retries += 1;
            execution.item.since = now;
            set_job_state(job, "wanted", now);
            consume_adoption(&mut state, job_id);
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

fn consume_adoption(state: &mut State, job_id: &str) {
    let work = state
        .work_references
        .iter()
        .find(|reference| reference["jobId"] == job_id)
        .and_then(|reference| reference["workId"].as_str());
    let Some(work) = work else { return };
    if let Some(adoption) = state.adoptions.iter_mut().find(|adoption| adoption["workId"] == work) {
        adoption["state"] = json!("consumed");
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

    fn begin_input() -> Value {
        json!({"action":"begin","minimumClientGeneration":1})
    }

    fn commit_input(cutover_id: &str) -> Value {
        json!({
            "action":"commit","cutoverId":cutover_id,"legacySnapshotRevision":"revision-one",
            "legacyLeaseRow":lease(),"legacyRows":[wanted_row()],"probeReceipts":[],
            "discardedStoredFields":["lease","retries"],"activatedAt":200,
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
        assert_eq!(state.commands["cmd-lost"].result["jobId"], job_id);
        let replay = commit_cutover(&mut state, &cutover_id, &commit_input(&cutover_id)).unwrap();
        assert_eq!(replay, first);
        assert_eq!(state.jobs[0]["jobId"], job_id);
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
            let response = gate(&state, &headers, true, "jobs").unwrap_err();
            assert_eq!(response.status(), StatusCode::UPGRADE_REQUIRED);
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["error"], error_code);
            assert_eq!(body["minimumClientGeneration"], 1);
        }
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
}
