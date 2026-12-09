//! Downloads that keep looking while no Den client is open.
//!
//! A Den client searches a wanted download again only while it is open and holds the download lease (den-spec
//! library-v4 §17 *Searching again*), and neither an Apple TV in the background nor a closed tab is. So the lease
//! holder hands Hearth a "look for these" list on `POST /den/<config>/wanted`: per wanted (exhausted) row, only the
//! content's IMDb id, season and episode, its air date, the releases already tried, the row's search count and when
//! it ran out, and the two languages the ranking's dub rule reads. No library key, no title, no history. A POST
//! replaces the install's list (an empty one clears it); `GET` reads it back. Both answer each item's state.
//!
//! Hearth searches each item through the install's own Scout on den-core's `download_retry` schedule, from the row's
//! own count and time, so it searches when the row would; picks with den-core's `rank_releases`, as the clients do;
//! and makes the add a client makes (`/p/<ticket>?prefetch=1`). A started item is answered with the stream Scout
//! listed, which the client adopts into its row as if it had picked it, and its next list leaves the item out.
//!
//! Bounded: `MAX_ITEMS` per install, `MAX_INSTALLS` installs, `SEARCHES_PER_TICK` searches a minute across all of
//! them, and an install untouched for 30 days is forgotten.
//!
//! Held in RAM. With sealing on, the lists — with the sealed config each was sent under, which Hearth needs to search
//! later — are also kept in one small JSON file beside Scout's disk cache, so a redeploy (several a week) doesn't
//! forget them until a client next opens. It is written when a list changes or an item starts, else at most every 15
//! minutes. Without sealing nothing is written: a plaintext config segment is a debrid token.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Method, Request, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{Body, Hearth};

/// Items one install may list.
pub const MAX_ITEMS: usize = 200;
/// Installs held at once.
pub const MAX_INSTALLS: usize = 32;
/// Searches made each tick, across every install: Hearth's share of the indexers and the debrid, beside the clients'.
pub const SEARCHES_PER_TICK: usize = 4;
pub const TICK: Duration = Duration::from_secs(60);
/// An install whose list was neither sent nor read for this long is forgotten.
pub const EXPIRY_MS: i64 = 30 * 86_400_000;
/// A search whose answer couldn't settle anything is asked again after this, as a client asks again.
pub const UNANSWERED_WAIT_MS: i64 = 5 * 60_000;
const FLUSH_EVERY_MS: i64 = 15 * 60_000;
const MAX_TRIED: usize = 64;
const MAX_BODY: usize = 256 << 10;
const MAX_LISTING: usize = 4 << 20;
const MAX_SAFE: i64 = 9_007_199_254_740_991;

/// One wanted download, as the client sends it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Item {
    /// The row's content key, `<movie|tv>:<tmdb id>:<season or -1>:<episode or -1>`; the answer names it by this.
    pub key: String,
    pub imdb: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub season: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub episode: Option<u32>,
    /// When the content airs (ms): nothing is searched before it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub air_date: Option<i64>,
    #[serde(default)]
    pub tried: Vec<String>,
    /// The row's `retries`, and the wall time (ms) its `exhausted` was last written: `download_retry`'s inputs.
    #[serde(default)]
    pub retries: i64,
    pub since: i64,
    /// When the download was asked for (the row's `queuedAt`, ms): the stage the pick's time-to-watchable counts from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<i64>,
    /// Releases still being fetched for this content (a row that is not merely wanted): the pick weighs them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub in_flight: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_language: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_language: Option<String>,
}

impl Item {
    pub(crate) fn valid(&self) -> bool {
        let short = |s: &str, max: usize| !s.is_empty() && s.len() <= max;
        let language = |l: &Option<String>| l.as_deref().is_none_or(|l| short(l, 16));
        short(&self.key, 64)
            && self.imdb.len() <= 16
            && self
                .imdb
                .strip_prefix("tt")
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            && self.season.is_some() == self.episode.is_some()
            && self.air_date.is_none_or(|at| (0..=MAX_SAFE).contains(&at))
            && (0..=MAX_SAFE).contains(&self.since)
            && (0..=64).contains(&self.retries)
            && self.tried.len() <= MAX_TRIED
            && self.tried.iter().all(|t| short(t, 512))
            && self.queued_at.is_none_or(|at| (0..=MAX_SAFE).contains(&at))
            && self.in_flight.len() <= MAX_TRIED
            && self.in_flight.iter().all(|t| short(t, 512))
            && language(&self.original_language)
            && language(&self.preferred_language)
    }

    /// The id Scout lists it under.
    fn stream_id(&self) -> String {
        match (self.season, self.episode) {
            (Some(season), Some(episode)) => format!("{}:{season}:{episode}", self.imdb),
            _ => self.imdb.clone(),
        }
    }
}

/// A release Hearth started for an item.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Started {
    at: i64,
    identity: String,
    /// Viable releases the search offered, for the row's `candidates`.
    candidates: usize,
    /// The stream as Scout listed it, which the client reads as it reads its own list.
    stream: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Tracked {
    item: Item,
    /// The search count and the time the schedule counts from, the client's until Hearth searches itself.
    retries: i64,
    since: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    started: Option<Started>,
    #[serde(skip)]
    unanswered_until: i64,
}

#[derive(Serialize, Deserialize)]
struct Install {
    config: String,
    touched: i64,
    items: Vec<Tracked>,
}

#[derive(Default)]
struct State {
    installs: HashMap<String, Install>,
    generation: u64,
    persisted: u64,
    attempted: i64,
    persistence_error: bool,
}

impl State {
    fn changed(&mut self) {
        self.generation = self.generation.wrapping_add(1);
    }
}

trait Store: Send + Sync {
    fn write(&self, file: &Path, bytes: &[u8]) -> std::io::Result<()>;
}

struct PrivateFile;

impl Store for PrivateFile {
    fn write(&self, file: &Path, bytes: &[u8]) -> std::io::Result<()> {
        write_private(file, bytes)
    }
}

type Fut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Where Hearth asks for a listing and makes an add: Scout in process, or a fake in tests.
pub trait Finder: Send + Sync {
    /// Scout's answer to `/<config>/stream/<movie|series>/<id>.json`, or None when it gave none.
    fn streams<'a>(
        &'a self,
        hearth: &'a Hearth,
        config: &'a str,
        id: &'a str,
        series: bool,
    ) -> Fut<'a, Option<Value>>;
    /// The status Scout answered the add of the release at `url` with.
    fn add<'a>(
        &'a self,
        hearth: &'a Hearth,
        url: &'a str,
        operation_id: Option<&'a str>,
    ) -> Fut<'a, StatusCode>;
}

/// Scout, through the combined addon's handler: the lists and tickets a client gets.
pub struct InProcess;

impl Finder for InProcess {
    fn streams<'a>(
        &'a self,
        hearth: &'a Hearth,
        config: &'a str,
        id: &'a str,
        series: bool,
    ) -> Fut<'a, Option<Value>> {
        Box::pin(async move {
            let scout = hearth.scout.as_ref()?;
            let kind = if series { "series" } else { "movie" };
            // Hearth consumes the same provider-neutral source identity/readiness that clients do. The retained
            // legacy ranking fields remain server-only inputs to `download_next` below.
            let req = Request::get(format!(
                "/{config}/stream/{kind}/{id}.json?denInterfaceLocale=en&denSourcePresentationClient=1"
            ))
            .body(Empty::<Bytes>::new())
            .ok()?;
            let resp = scout.serve_den(req).await;
            if !resp.status().is_success() {
                return None;
            }
            let body = Limited::new(resp.into_body(), MAX_LISTING).collect().await.ok()?.to_bytes();
            serde_json::from_slice(&body).ok()
        })
    }

    fn add<'a>(
        &'a self,
        hearth: &'a Hearth,
        url: &'a str,
        operation_id: Option<&'a str>,
    ) -> Fut<'a, StatusCode> {
        Box::pin(async move {
            let (Some(scout), Some(path)) = (hearth.scout.as_ref(), ticket_path(url)) else {
                return StatusCode::BAD_REQUEST;
            };
            let mut request = Request::get(format!("{path}?prefetch=1"));
            if let Some(operation_id) = operation_id {
                request = request.header("idempotency-key", operation_id);
            }
            match request.body(Empty::<Bytes>::new()) {
                Ok(req) => scout.serve_den(req).await.status(),
                Err(_) => StatusCode::BAD_REQUEST,
            }
        })
    }
}

/// `/p/<ticket>` from a play URL Scout's Den handler listed, absolute or not, under whatever public base it names.
fn ticket_path(url: &str) -> Option<&str> {
    let path = match url.split_once("://") {
        Some((_, rest)) => &rest[rest.find('/')?..],
        None => url,
    };
    let path = &path[path.rfind("/p/")?..];
    let ticket = &path["/p/".len()..];
    (!ticket.is_empty() && ticket.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.~%".contains(&b)))
        .then_some(path)
}

pub struct Wanted {
    state: Mutex<State>,
    writer: Mutex<()>,
    finder: Box<dyn Finder>,
    /// Where the lists are kept across a restart; None keeps them in RAM only.
    file: Option<PathBuf>,
    store: Arc<dyn Store>,
    scheduler_running: AtomicBool,
}

/// A due search, taken out of the state so the lock is not held across Scout.
struct Job {
    install: String,
    config: String,
    item: Item,
    attempt: i64,
    /// The row it stands for, as `download_retry` read it.
    row: Value,
}

enum Outcome {
    /// Nothing settled: a source didn't answer, or the add wasn't accepted. Asked again shortly.
    Unanswered,
    /// A complete answer with nothing to fetch: the next search waits longer.
    Nothing,
    Started(Started),
}

/// Bounded scheduler telemetry. `Job` contains the install/config capability, a stable content key, episode
/// coordinates and tried release identities; accepting the whole job here makes the sink-boundary invariant
/// explicit while deliberately reading only its bounded attempt counter.
#[derive(Clone, Copy)]
enum SearchDiagnostic {
    AddRefused(StatusCode),
    Incomplete,
    Empty,
    Started { candidates: usize },
}

struct SearchDiagnosticLine {
    attempt: i64,
    event: SearchDiagnostic,
}

impl std::fmt::Display for SearchDiagnosticLine {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let attempt = self.attempt;
        match self.event {
            SearchDiagnostic::AddRefused(status) => {
                write!(output, "wanted: search attempt={attempt} add_refused status={}", status.as_u16())
            }
            SearchDiagnostic::Incomplete => write!(
                output,
                "wanted: search attempt={attempt} incomplete retry_minutes={}",
                UNANSWERED_WAIT_MS / 60_000
            ),
            SearchDiagnostic::Empty => write!(output, "wanted: search attempt={attempt} empty"),
            SearchDiagnostic::Started { candidates } => {
                write!(output, "wanted: search attempt={attempt} release_started candidates={candidates}")
            }
        }
    }
}

fn search_diagnostic(job: &Job, event: SearchDiagnostic) -> SearchDiagnosticLine {
    SearchDiagnosticLine { attempt: job.attempt + 1, event }
}

impl Wanted {
    pub fn new(finder: Box<dyn Finder>, file: Option<PathBuf>) -> Wanted {
        let installs = file.as_ref().map(|path| load(path)).unwrap_or_default();
        Wanted {
            state: Mutex::new(State { installs, ..State::default() }),
            writer: Mutex::new(()),
            finder,
            file,
            store: Arc::new(PrivateFile),
            scheduler_running: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    fn with_store(finder: Box<dyn Finder>, file: PathBuf, store: Arc<dyn Store>) -> Wanted {
        Wanted {
            state: Mutex::new(State::default()),
            writer: Mutex::new(()),
            finder,
            file: Some(file),
            store,
            scheduler_running: AtomicBool::new(false),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn scheduler_idle(&self) -> bool {
        !self.scheduler_running.load(Ordering::Acquire)
    }

    /// Hearth's startup line.
    pub fn summary(&self) -> String {
        let state = self.lock();
        let items: usize = state.installs.values().map(|i| i.items.len()).sum();
        format!(
            "wanted downloads: {} install(s), {items} item(s); kept across restarts: {}",
            state.installs.len(),
            if self.file.is_some() { "yes" } else { "no (RAM only)" }
        )
    }

    /// Replace an install's list, keeping what Hearth learned of each item still on it.
    fn replace(
        &self,
        key: &str,
        config: &str,
        items: Vec<Item>,
        now: i64,
    ) -> Result<Value, (StatusCode, &'static str)> {
        let mut state = self.lock();
        if items.is_empty() {
            if state.installs.remove(key).is_some() {
                state.changed();
            }
            drop(state);
            let mut answer = json!({"items": []});
            let persistence = self.flush(now, true);
            if self.file.is_some() {
                answer["persistence"] = json!(persistence);
            }
            return Ok(answer);
        }
        if !state.installs.contains_key(key) && state.installs.len() >= MAX_INSTALLS {
            return Err((StatusCode::SERVICE_UNAVAILABLE, "wanted_full"));
        }
        let mut list: Vec<Item> = Vec::with_capacity(items.len());
        for item in items {
            list.retain(|other| other.key != item.key);
            list.push(item);
        }
        let install = state.installs.entry(key.to_owned()).or_insert_with(|| Install {
            config: config.to_owned(),
            touched: now,
            items: Vec::new(),
        });
        let before = serde_json::to_vec(&(&install.config, &install.items)).unwrap_or_default();
        let mut kept = std::mem::take(&mut install.items);
        install.items = list
            .into_iter()
            .map(|item| match kept.iter().position(|t| t.item.key == item.key) {
                Some(at) => {
                    let mut tracked = kept.swap_remove(at);
                    // The row moved on (its holder searched): its schedule wins over Hearth's.
                    if (item.retries, item.since) > (tracked.retries, tracked.since) {
                        tracked.retries = item.retries;
                        tracked.since = item.since;
                        tracked.unanswered_until = 0;
                    }
                    // A start the client tried and gave up on is no start.
                    if tracked.started.as_ref().is_some_and(|s| item.tried.contains(&s.identity)) {
                        tracked.started = None;
                    }
                    tracked.item = item;
                    tracked
                }
                None => Tracked {
                    retries: item.retries,
                    since: item.since,
                    item,
                    started: None,
                    unanswered_until: 0,
                },
            })
            .collect();
        install.config = config.to_owned();
        let touched = install.touched != now;
        install.touched = now;
        let changed = before != serde_json::to_vec(&(&install.config, &install.items)).unwrap_or_default();
        let answer = statuses(install, now);
        if changed || touched {
            state.changed();
        }
        drop(state);
        let mut answer = answer;
        let persistence = self.flush(now, changed);
        if self.file.is_some() {
            answer["persistence"] = json!(persistence);
        }
        Ok(answer)
    }

    fn read(&self, key: &str, now: i64) -> Value {
        let mut state = self.lock();
        let (answer, touched) = match state.installs.get_mut(key) {
            Some(install) => {
                let touched = install.touched != now;
                install.touched = now;
                (statuses(install, now), touched)
            }
            None => (json!({"items": []}), false),
        };
        if touched {
            state.changed();
        }
        drop(state);
        answer
    }

    /// The searches due now, the earliest first, at most `SEARCHES_PER_TICK`; installs past their expiry dropped.
    fn due(&self, now: i64) -> Vec<Job> {
        let mut state = self.lock();
        let before = state.installs.len();
        state.installs.retain(|_, install| now - install.touched < EXPIRY_MS);
        if state.installs.len() != before {
            state.changed();
        }
        let mut due: Vec<(i64, Job)> = Vec::new();
        for (key, install) in &state.installs {
            for tracked in &install.items {
                if tracked.started.is_some() || tracked.unanswered_until > now {
                    continue;
                }
                let Some((is_due, at, attempt)) = retry(tracked, now) else { continue };
                if is_due {
                    let job = Job {
                        install: key.clone(),
                        config: install.config.clone(),
                        item: tracked.item.clone(),
                        attempt,
                        row: row(tracked),
                    };
                    due.push((at, job));
                }
            }
        }
        due.sort_by_key(|(at, _)| *at);
        due.into_iter().take(SEARCHES_PER_TICK).map(|(_, job)| job).collect()
    }

    async fn search(&self, hearth: &Hearth, job: &Job) -> Outcome {
        let item = &job.item;
        let answer = self.finder.streams(hearth, &job.config, &item.stream_id(), item.season.is_some()).await;
        let Some((stream, identity, candidates)) = decide(answer.as_ref(), &job.row) else {
            return if answer.as_ref().is_some_and(complete) {
                Outcome::Nothing
            } else {
                Outcome::Unanswered
            };
        };
        let url = stream["url"].as_str().unwrap_or_default();
        let status = self.finder.add(hearth, url, None).await;
        if status.is_success() || status.is_redirection() {
            Outcome::Started(Started { at: 0, identity, candidates, stream })
        } else {
            eprintln!("{}", search_diagnostic(job, SearchDiagnostic::AddRefused(status)));
            Outcome::Unanswered
        }
    }

    fn settle(&self, job: &Job, outcome: Outcome, now: i64) {
        let mut state = self.lock();
        let Some(tracked) = state
            .installs
            .get_mut(&job.install)
            .and_then(|install| install.items.iter_mut().find(|t| t.item == job.item))
        else {
            // The list changed while Scout was asked: the next tick decides against what it says now.
            return;
        };
        let urgent = match outcome {
            Outcome::Unanswered => {
                tracked.unanswered_until = now + UNANSWERED_WAIT_MS;
                eprintln!("{}", search_diagnostic(job, SearchDiagnostic::Incomplete));
                return;
            }
            Outcome::Nothing => {
                tracked.retries = job.attempt + 1;
                tracked.since = now;
                eprintln!("{}", search_diagnostic(job, SearchDiagnostic::Empty));
                false
            }
            Outcome::Started(started) => {
                eprintln!(
                    "{}",
                    search_diagnostic(job, SearchDiagnostic::Started { candidates: started.candidates })
                );
                tracked.retries = job.attempt + 1;
                tracked.started = Some(Started { at: now, ..started });
                true
            }
        };
        state.changed();
        drop(state);
        self.flush(now, urgent);
    }

    /// Write the newest generation down. The writer lock orders snapshots without holding the state lock over
    /// disk I/O, so mutations continue but an older snapshot cannot replace a newer one. Failed generations
    /// remain pending; non-urgent retries and activity renewals are bounded to one attempt per `FLUSH_EVERY_MS`.
    pub fn flush(&self, now: i64, urgent: bool) -> &'static str {
        let Some(file) = &self.file else { return "memory" };
        let _writer = self.writer.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let (generation, bytes) = {
            let mut state = self.lock();
            if state.generation == state.persisted {
                return "durable";
            }
            // Substantive changes normally write at once. Once storage has refused a write, however, even an
            // urgent caller observes pending until the retry bound: a busy client must not turn an outage into
            // an unbounded stream of filesystem attempts and logs.
            if (!urgent || state.persistence_error) && now - state.attempted < FLUSH_EVERY_MS {
                return "pending";
            }
            state.attempted = now;
            (state.generation, serde_json::to_vec(&state.installs).unwrap_or_default())
        };
        let result = self.store.write(file, &bytes);
        let mut state = self.lock();
        match result {
            Ok(()) => {
                state.persisted = generation;
                state.persistence_error = false;
                "durable"
            }
            Err(e) => {
                state.persistence_error = true;
                eprintln!("wanted: couldn't keep the lists at {}: {e}", file.display());
                "pending"
            }
        }
    }

    /// Persistence is part of aggregate health: a normal coalesced renewal is pending, not degraded; a write
    /// failure remains degraded until a later retry commits the pending generation.
    pub fn persistence_health(&self) -> Value {
        let state = self.lock();
        json!({
            "status": if state.persistence_error { "degraded" } else { "ok" },
            "mode": if self.file.is_some() { "disk" } else { "memory" },
            "pending": self.file.is_some() && state.generation != state.persisted,
        })
    }
}

/// `download_retry` on the row an item stands for: whether it is due, when, and which search it is.
fn retry(tracked: &Tracked, now: i64) -> Option<(bool, i64, i64)> {
    let answer = core(json!({"op": "download_retry", "row": row(tracked), "now": now}))?;
    Some((answer["due"].as_bool()?, answer["at"].as_i64()?, answer["attempt"].as_i64()?))
}

/// The download row an item stands for, as den-core's rules read it: exhausted when `since` says, its search count,
/// what was tried (a release still in flight counts too: it is never added twice), and the title facts they read.
fn row(tracked: &Tracked) -> Value {
    let item = &tracked.item;
    let at = json!([tracked.since, 0, "hearth"]);
    let mut title = serde_json::Map::new();
    for (key, value) in [
        ("airDate", item.air_date.map(Value::from)),
        ("originalLanguage", item.original_language.clone().map(Value::from)),
        ("preferredLanguage", item.preferred_language.clone().map(Value::from)),
    ] {
        if let Some(value) = value {
            title.insert(key.into(), value);
        }
    }
    let tried: Vec<&String> = item.tried.iter().chain(&item.in_flight).collect();
    let values = json!({
        "queuedAt": {"value": {"int": item.queued_at.unwrap_or(tracked.since)}, "at": at},
        "exhausted": {"value": {"bool": true}, "at": at},
        "retries": {"value": {"int": tracked.retries}, "at": at},
        "tried": {"value": {"strings": tried}, "at": at},
        "title": {"value": {"string": Value::Object(title).to_string()}, "at": at},
    });
    json!({"kind": "set", "schema": 2, "name": format!("download:{}", item.key), "values": values})
}

/// One den-core provider-policy op through its JSON contract.
fn core(request: Value) -> Option<Value> {
    let mut answer: Value =
        serde_json::from_str(&den_provider_policy::evaluate(&request.to_string())).ok()?;
    match answer.get_mut("ok") {
        Some(ok) => Some(ok.take()),
        None => {
            eprintln!("wanted: den-core operation refused");
            None
        }
    }
}

/// Whether Scout's answer settles anything, as the clients read it: every source answered, and the list is not one
/// held through an outage.
fn complete(answer: &Value) -> bool {
    let den = &answer["den"];
    if !answer["streams"].is_array() {
        return false;
    }
    if matches!(den["answerKind"].as_str(), Some("partial" | "unknown" | "stale"))
        || den["degraded"] == "stale_list"
    {
        return false;
    }
    let settled = ["answered", "skipped_misconfigured", "quarantined"];
    den["coverage"]["sources"].as_array().is_none_or(|sources| {
        sources.iter().all(|s| s["outcome"].as_str().is_some_and(|o| settled.contains(&o)))
    })
}

/// What makes a release this release across resolves (the clients' `releaseIdentity`): an info-hash as a whole path
/// segment, then the release's file name, then the URL.
fn identity(url: &str, filename: Option<&str>) -> String {
    let path = url.split_once("://").map_or(url, |(_, rest)| rest.find('/').map_or("", |at| &rest[at..]));
    let path = path.split(['?', '#']).next().unwrap_or_default();
    if let Some(hash) = path.split('/').find(|s| s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())) {
        return hash.to_ascii_lowercase();
    }
    match filename.filter(|f| !f.is_empty()) {
        Some(name) => name.to_lowercase(),
        None => url.to_owned(),
    }
}

/// The release a complete answer starts, or None when there is nothing to start or nothing is settled.
///
/// Which release, and whether any, is den-core's alone: Hearth hands it every release Scout listed, as the clients
/// hand them (`{...attributes, identity}`), with the row the item stands for, and starts what it names. That call is
/// `download_next`, the rule a client moves a download on with, so the releases tried (and any still in flight) are
/// never started again and a dead swarm never is. When den-core's time-to-watchable pick lands (candidates, the
/// in-flight set, stage times, `now`), it replaces this one call; the item already carries what it takes.
fn decide(answer: Option<&Value>, row: &Value) -> Option<(Value, String, usize)> {
    let answer = answer.filter(|a| complete(a))?;
    let mut listed: Vec<(Value, String)> = Vec::new();
    let mut releases: Vec<Value> = Vec::new();
    for stream in answer["streams"].as_array()? {
        let Some(url) = stream["url"].as_str().filter(|u| ticket_path(u).is_some()) else { continue };
        let identity = identity(url, stream["behaviorHints"]["filename"].as_str());
        let mut facts = stream["attributes"].as_object().cloned().unwrap_or_default();
        facts.insert("identity".into(), json!(identity));
        releases.push(Value::Object(facts));
        listed.push((stream.clone(), identity));
    }
    let resolution = if releases.is_empty() { "none" } else { "streams" };
    let next = core(json!({
        "op": "download_next", "row": row, "releases": releases, "resolution": resolution, "complete": true,
    }))?;
    if next["decision"] != "next" {
        return None;
    }
    let candidates = next["candidates"].as_u64().unwrap_or(0) as usize;
    let (stream, identity) = listed.into_iter().nth(next["index"].as_u64()? as usize)?;
    Some((stream, identity, candidates))
}

/// One Hearth-owned preparation start. The stable source-option identity is kept instead of the temporary play
/// URL; later observations rediscover a fresh URL from the install's source list.
pub(crate) enum PreparationStart {
    Unanswered,
    Nothing,
    Rejected { identity: String },
    Started { identity: String, source_option_id: String },
}

pub(crate) enum PreparationObservation {
    Ready,
    Preparing,
    Unavailable,
    Unanswered,
}

pub(crate) fn preparation_due(item: &Item, now: i64) -> bool {
    let tracked = Tracked {
        item: item.clone(),
        retries: item.retries,
        since: item.since,
        started: None,
        unanswered_until: 0,
    };
    retry(&tracked, now).is_some_and(|(due, _, _)| due)
}

fn preparation_start(status: StatusCode, identity: String, source_option_id: String) -> PreparationStart {
    if status.is_success() || status.is_redirection() {
        PreparationStart::Started { identity, source_option_id }
    } else if status == StatusCode::NOT_FOUND {
        // Scout's play-ticket contract uses 404 dead_link only when this release is definitively unusable.
        // Capacity, provider and transport failures are 5xx and remain unanswered so the same release retries.
        PreparationStart::Rejected { identity }
    } else {
        PreparationStart::Unanswered
    }
}

pub(crate) async fn start_preparation(
    hearth: &Hearth,
    config: &str,
    item: &Item,
    operation_id: &str,
) -> PreparationStart {
    let finder = hearth.wanted.finder.as_ref();
    let tracked = Tracked {
        item: item.clone(),
        retries: item.retries,
        since: item.since,
        started: None,
        unanswered_until: 0,
    };
    let row = row(&tracked);
    let answer = finder.streams(hearth, config, &item.stream_id(), item.season.is_some()).await;
    let Some((stream, identity, _)) = decide(answer.as_ref(), &row) else {
        return if answer.as_ref().is_some_and(complete) {
            PreparationStart::Nothing
        } else {
            PreparationStart::Unanswered
        };
    };
    let Some(source_option_id) = stream["denSource"]["sourceOptionId"].as_str().map(str::to_owned) else {
        return PreparationStart::Unanswered;
    };
    let Some(url) = stream["url"].as_str() else { return PreparationStart::Unanswered };
    let status = finder.add(hearth, url, Some(operation_id)).await;
    preparation_start(status, identity, source_option_id)
}

/// Reconcile or start the exact release frozen into a converted work partition. The stable operation id reaches
/// Scout on every transport retry, so provider de-duplication and Hearth's durable adoption record name one call.
pub(crate) async fn start_converted_preparation(
    hearth: &Hearth,
    config: &str,
    item: &Item,
    release_identity: &str,
    operation_id: &str,
    add: bool,
) -> PreparationStart {
    let finder = hearth.wanted.finder.as_ref();
    let Some(answer) = finder.streams(hearth, config, &item.stream_id(), item.season.is_some()).await else {
        return PreparationStart::Unanswered;
    };
    if !complete(&answer) {
        return PreparationStart::Unanswered;
    }
    let Some(stream) = answer["streams"].as_array().and_then(|streams| {
        streams.iter().find(|stream| {
            let Some(url) = stream["url"].as_str() else { return false };
            identity(url, stream["behaviorHints"]["filename"].as_str()) == release_identity
        })
    }) else {
        return PreparationStart::Nothing;
    };
    let Some(source_option_id) = stream["denSource"]["sourceOptionId"].as_str().map(str::to_owned) else {
        return PreparationStart::Unanswered;
    };
    if !add {
        return PreparationStart::Started { identity: release_identity.to_owned(), source_option_id };
    }
    let Some(url) = stream["url"].as_str() else { return PreparationStart::Unanswered };
    let status = finder.add(hearth, url, Some(operation_id)).await;
    preparation_start(status, release_identity.to_owned(), source_option_id)
}

pub(crate) async fn observe_preparation(
    hearth: &Hearth,
    config: &str,
    item: &Item,
    source_option_id: &str,
) -> PreparationObservation {
    let finder = hearth.wanted.finder.as_ref();
    let Some(answer) = finder.streams(hearth, config, &item.stream_id(), item.season.is_some()).await else {
        return PreparationObservation::Unanswered;
    };
    if !complete(&answer) {
        return PreparationObservation::Unanswered;
    }
    let Some(stream) = answer["streams"].as_array().and_then(|streams| {
        streams.iter().find(|stream| stream["denSource"]["sourceOptionId"] == source_option_id)
    }) else {
        return PreparationObservation::Unavailable;
    };
    match stream["denSource"]["readiness"].as_str() {
        Some("ready") => PreparationObservation::Ready,
        Some("preparing" | "unknown") => PreparationObservation::Preparing,
        Some("unavailable") => PreparationObservation::Unavailable,
        _ => PreparationObservation::Unanswered,
    }
}

pub(crate) async fn cancel_preparation(
    hearth: &Hearth,
    config: &str,
    item: &Item,
    source_option_id: Option<&str>,
) {
    let (Some(scout), Some(source_option_id)) = (hearth.scout.as_ref(), source_option_id) else { return };
    let finder = hearth.wanted.finder.as_ref();
    let Some(answer) = finder.streams(hearth, config, &item.stream_id(), item.season.is_some()).await else {
        return;
    };
    let Some(url) = answer["streams"]
        .as_array()
        .and_then(|streams| {
            streams.iter().find(|stream| stream["denSource"]["sourceOptionId"] == source_option_id)
        })
        .and_then(|stream| stream["url"].as_str())
    else {
        return;
    };
    let Some(path) = ticket_path(url) else { return };
    if let Ok(request) = Request::delete(path).body(Empty::<Bytes>::new()) {
        let _ = scout.serve_den(request).await;
    }
}

/// Each item's state, as both routes answer it.
fn statuses(install: &Install, now: i64) -> Value {
    let items: Vec<Value> = install
        .items
        .iter()
        .map(|tracked| match &tracked.started {
            Some(started) => json!({
                "key": tracked.item.key,
                "state": "started",
                "startedAt": started.at,
                "identity": started.identity,
                "candidates": started.candidates,
                "retries": tracked.retries,
                "stream": started.stream,
            }),
            None => {
                let next = retry(tracked, now).map(|(_, at, _)| at.max(tracked.unanswered_until));
                json!({"key": tracked.item.key, "state": "searching", "retries": tracked.retries, "nextAt": next})
            }
        })
        .collect();
    json!({ "items": items })
}

fn load(file: &Path) -> HashMap<String, Install> {
    match std::fs::read(file) {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|e| {
            eprintln!("wanted: {} is unreadable ({e}); starting with no lists", file.display());
            HashMap::new()
        }),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
        Err(e) => {
            eprintln!("wanted: couldn't read {} ({e}); starting with no lists", file.display());
            HashMap::new()
        }
    }
}

/// Write `bytes` to `file` whole or not at all, readable by this user alone: it holds sealed config segments.
fn write_private(file: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let tmp = file.with_extension("json.tmp");
    let mut out =
        std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&tmp)?;
    out.write_all(bytes)?;
    out.sync_all()?;
    std::fs::rename(&tmp, file)
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

/// One pass of the scheduler: the due searches, then the lists written down if they changed.
pub async fn tick(hearth: &Hearth, now: i64) {
    hearth.wanted.scheduler_running.store(true, Ordering::Release);
    struct Running<'a>(&'a AtomicBool);
    impl Drop for Running<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    let _running = Running(&hearth.wanted.scheduler_running);
    // The cutover fence removes the old scheduler's authority before conversion begins. It is never re-enabled.
    if hearth.jobs.phase() != "legacy" {
        return;
    }
    let wanted = &hearth.wanted;
    for job in wanted.due(now) {
        let outcome = wanted.search(hearth, &job).await;
        wanted.settle(&job, outcome, now);
    }
    wanted.flush(now, false);
}

/// Search on every `TICK` for as long as the process runs.
pub fn start(hearth: Arc<Hearth>) {
    tokio::spawn(async move {
        let mut every = tokio::time::interval(TICK);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            every.tick().await;
            tick(&hearth, now_ms()).await;
        }
    });
}

fn answer(status: StatusCode, value: &Value) -> Response<Body> {
    let mut resp = den_http::json(status, value, &[("cache-control", "no-store")]);
    den_http::cors_stamp(resp.headers_mut(), "");
    resp
}

/// Serve `/den/<config>/wanted`: `POST {"items": [...]}` replaces the install's list, `GET` reads it; both answer
/// `{"items": [{key, state: searching|started, …}]}`. The config is opened and admitted as every resource's is.
pub async fn handle<B>(hearth: &Arc<Hearth>, config: &str, req: Request<B>) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    if req.method() == Method::OPTIONS {
        let mut resp = den_http::preflight();
        let headers = resp.headers_mut();
        headers.insert(
            "access-control-allow-methods",
            hyper::header::HeaderValue::from_static("GET, POST, OPTIONS"),
        );
        headers
            .insert("access-control-allow-headers", hyper::header::HeaderValue::from_static("content-type"));
        return resp;
    }
    let install = match hearth.den.open(config) {
        Ok(install) if install.members.contains(&"scout") => install,
        _ => return answer(StatusCode::BAD_REQUEST, &json!({"error": "bad_config"})),
    };
    let key = install.iid.unwrap_or_else(|| config.to_owned());
    let now = now_ms();
    if req.method() == Method::POST {
        match hearth.jobs.phase() {
            "freezing" => {
                return answer(StatusCode::SERVICE_UNAVAILABLE, &json!({"error":"jobs_cutover_in_progress"}))
            }
            "active" => return answer(StatusCode::GONE, &json!({"error":"legacy_jobs_retired"})),
            _ => {}
        }
    }
    match *req.method() {
        Method::GET | Method::HEAD => answer(StatusCode::OK, &hearth.wanted.read(&key, now)),
        Method::POST => {
            let read = tokio::time::timeout(
                Duration::from_secs(10),
                Limited::new(req.into_body(), MAX_BODY).collect(),
            );
            let Ok(Ok(body)) = read.await else {
                return answer(StatusCode::PAYLOAD_TOO_LARGE, &json!({"error": "body_too_large"}));
            };
            #[derive(Deserialize)]
            struct List {
                items: Vec<Item>,
            }
            let Ok(list) = serde_json::from_slice::<List>(&body.to_bytes()) else {
                return answer(StatusCode::BAD_REQUEST, &json!({"error": "bad_list"}));
            };
            if list.items.len() > MAX_ITEMS {
                return answer(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    &json!({"error": "too_many_items", "max": MAX_ITEMS}),
                );
            }
            if !list.items.iter().all(Item::valid) {
                return answer(StatusCode::BAD_REQUEST, &json!({"error": "bad_item"}));
            }
            match hearth.wanted.replace(&key, config, list.items, now) {
                Ok(value) => answer(StatusCode::OK, &value),
                Err((status, error)) => answer(status, &json!({ "error": error })),
            }
        }
        _ => {
            let mut resp = answer(StatusCode::METHOD_NOT_ALLOWED, &json!({"error": "method_not_allowed"}));
            resp.headers_mut().insert("allow", hyper::header::HeaderValue::from_static("GET, POST, OPTIONS"));
            resp
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Condvar;

    fn item(key: &str) -> Item {
        Item {
            key: key.into(),
            imdb: "tt6189176".into(),
            season: Some(2),
            episode: Some(3),
            air_date: None,
            tried: vec!["a.mkv".into()],
            retries: 1,
            since: 1_000,
            queued_at: Some(900),
            in_flight: Vec::new(),
            original_language: Some("sv".into()),
            preferred_language: None,
        }
    }

    #[test]
    fn scheduler_diagnostics_exclude_content_release_and_install_values() {
        let private =
            ["PRIVATE_INSTALL", "PRIVATE_CONFIG", "tv:987654:2:3", "tt7654321", "PRIVATE_RELEASE_S02E03.mkv"];
        let mut listed = item(private[2]);
        listed.imdb = private[3].into();
        listed.tried = vec![private[4].into()];
        let job = Job {
            install: private[0].into(),
            config: private[1].into(),
            item: listed,
            attempt: 4,
            row: json!({"name": private[2], "release": private[4]}),
        };
        let lines = [
            search_diagnostic(&job, SearchDiagnostic::AddRefused(StatusCode::TOO_MANY_REQUESTS)),
            search_diagnostic(&job, SearchDiagnostic::Incomplete),
            search_diagnostic(&job, SearchDiagnostic::Empty),
            search_diagnostic(&job, SearchDiagnostic::Started { candidates: 7 }),
        ]
        .map(|line| line.to_string());
        assert_eq!(
            lines,
            [
                "wanted: search attempt=5 add_refused status=429",
                "wanted: search attempt=5 incomplete retry_minutes=5",
                "wanted: search attempt=5 empty",
                "wanted: search attempt=5 release_started candidates=7",
            ]
        );
        for line in lines {
            for value in private {
                assert!(!line.contains(value), "leaked {value} in {line}");
            }
        }
    }

    #[derive(Default)]
    struct RecordingStore {
        writes: Mutex<Vec<Vec<u8>>>,
    }

    impl Store for RecordingStore {
        fn write(&self, _file: &Path, bytes: &[u8]) -> std::io::Result<()> {
            self.writes.lock().unwrap().push(bytes.to_vec());
            Ok(())
        }
    }

    #[derive(Default)]
    struct HeldFirstStore {
        writes: Mutex<Vec<Vec<u8>>>,
        entered: (Mutex<bool>, Condvar),
        release: (Mutex<bool>, Condvar),
    }

    impl Store for HeldFirstStore {
        fn write(&self, _file: &Path, bytes: &[u8]) -> std::io::Result<()> {
            let first = self.writes.lock().unwrap().is_empty();
            if first {
                let (entered, wake) = &self.entered;
                *entered.lock().unwrap() = true;
                wake.notify_all();
                let (release, wake) = &self.release;
                let mut released = release.lock().unwrap();
                while !*released {
                    released = wake.wait(released).unwrap();
                }
            }
            self.writes.lock().unwrap().push(bytes.to_vec());
            Ok(())
        }
    }

    #[test]
    fn the_lists_outlive_a_restart_in_a_file_only_this_user_reads() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("hearth-wanted.json");
        let item = item("tv:70742:2:3");
        let before = Wanted::new(Box::new(InProcess), Some(file.clone()));
        before.replace("iid", "SEALED", vec![item.clone()], 2_000).unwrap();
        // Written at once: a list change is not left to the next 15-minute flush.
        assert_eq!(std::fs::metadata(&file).unwrap().permissions().mode() & 0o777, 0o600);

        let after = Wanted::new(Box::new(InProcess), Some(file.clone()));
        let read = after.read("iid", 3_000);
        assert_eq!(read["items"][0]["key"], "tv:70742:2:3");
        assert_eq!(read["items"][0]["retries"], 1);
        assert_eq!(after.due(3_000 + 2 * EXPIRY_MS).len(), 0, "an expired install came back");

        // An empty list clears the file's copy too.
        after.replace("iid", "SEALED", Vec::new(), 4_000).unwrap();
        assert_eq!(Wanted::new(Box::new(InProcess), Some(file)).read("iid", 5_000), json!({"items": []}));
    }

    #[test]
    fn a_failed_write_remains_pending_and_an_urgent_retry_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().join("temporarily-unavailable");
        let file = parent.join("hearth-wanted.json");
        let wanted = Wanted::new(Box::new(InProcess), Some(file.clone()));

        let answer = wanted.replace("iid", "SEALED", vec![item("movie:42:-1:-1")], 2_000).unwrap();
        assert_eq!(answer["persistence"], "pending");
        assert_eq!(wanted.persistence_health()["status"], "degraded");
        assert!(!file.exists());

        std::fs::create_dir(&parent).unwrap();
        assert_eq!(wanted.flush(2_001, true), "pending");
        assert!(!file.exists(), "an urgent retry ignored the failure backoff");
        assert_eq!(wanted.flush(2_000 + FLUSH_EVERY_MS, true), "durable");
        assert_eq!(wanted.persistence_health(), json!({"status": "ok", "mode": "disk", "pending": false}));
        let restarted = Wanted::new(Box::new(InProcess), Some(file));
        assert_eq!(restarted.read("iid", 3_000)["items"][0]["key"], "movie:42:-1:-1");
    }

    #[test]
    fn reads_and_identical_replacements_renew_durably_with_bounded_writes() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("hearth-wanted.json");
        let wanted = Wanted::new(Box::new(InProcess), Some(file.clone()));
        let listed = item("movie:42:-1:-1");
        wanted.replace("iid", "SEALED", vec![listed.clone()], 2_000).unwrap();

        for now in 2_001..2_101 {
            wanted.read("iid", now);
            wanted.replace("iid", "SEALED", vec![listed.clone()], now).unwrap();
        }
        let renewed = 2_000 + EXPIRY_MS - 60_000;
        wanted.read("iid", renewed);
        assert_eq!(wanted.flush(renewed, false), "durable");

        let restarted = Wanted::new(Box::new(InProcess), Some(file));
        let after_old_expiry = 2_000 + EXPIRY_MS + 60_000;
        assert_eq!(restarted.due(after_old_expiry).len(), 1);
        assert_eq!(restarted.read("iid", after_old_expiry)["items"][0]["key"], "movie:42:-1:-1");

        let store = Arc::new(RecordingStore::default());
        let counted = Wanted::with_store(Box::new(InProcess), PathBuf::from("unused"), store.clone());
        counted.replace("iid", "SEALED", vec![listed.clone()], 1_000).unwrap();
        for now in 1_001..1_101 {
            counted.read("iid", now);
            counted.replace("iid", "SEALED", vec![listed.clone()], now).unwrap();
        }
        assert_eq!(store.writes.lock().unwrap().len(), 1, "polling before the bound wrote more than once");
        counted.replace("iid", "SEALED", vec![listed], 1_000 + FLUSH_EVERY_MS).unwrap();
        assert_eq!(store.writes.lock().unwrap().len(), 2, "the bounded renewal was not written");
    }

    #[test]
    fn a_cancelled_caller_and_concurrent_update_cannot_commit_an_older_snapshot_last() {
        let store = Arc::new(HeldFirstStore::default());
        let wanted =
            Arc::new(Wanted::with_store(Box::new(InProcess), PathBuf::from("unused"), store.clone()));
        let first = wanted.clone();
        let abandoned = std::thread::spawn(move || {
            first.replace("iid", "SEALED", vec![item("movie:1:-1:-1")], 1_000).unwrap();
        });
        let (entered, wake) = &store.entered;
        let mut has_entered = entered.lock().unwrap();
        while !*has_entered {
            has_entered = wake.wait(has_entered).unwrap();
        }
        drop(has_entered);
        drop(abandoned); // The request task's caller is gone while its durable write is still held.

        let second = wanted.clone();
        let newest = std::thread::spawn(move || {
            second.replace("iid", "SEALED", vec![item("movie:2:-1:-1")], 2_000).unwrap();
        });
        let mut updated_while_old_write_was_held = false;
        for _ in 0..10_000 {
            if wanted.read("iid", 2_000)["items"][0]["key"] == "movie:2:-1:-1" {
                updated_while_old_write_was_held = true;
                break;
            }
            std::thread::yield_now();
        }
        assert!(updated_while_old_write_was_held, "the newer mutation was blocked on old disk I/O");
        let (release, wake) = &store.release;
        *release.lock().unwrap() = true;
        wake.notify_all();
        newest.join().unwrap();

        let writes = store.writes.lock().unwrap();
        assert_eq!(writes.len(), 2);
        let durable: HashMap<String, Install> = serde_json::from_slice(writes.last().unwrap()).unwrap();
        assert_eq!(durable["iid"].items[0].item.key, "movie:2:-1:-1");
        assert_eq!(wanted.read("iid", 3_000)["items"][0]["key"], "movie:2:-1:-1");
    }

    #[test]
    fn a_ticket_is_read_from_the_url_scout_listed() {
        assert_eq!(ticket_path("http://node.test/den/p/abc-1_2"), Some("/p/abc-1_2"));
        assert_eq!(ticket_path("/den/p/abc"), Some("/p/abc"));
        assert_eq!(ticket_path("/p/abc"), Some("/p/abc"));
        assert_eq!(ticket_path("https://node.test/hearth/den/p/abc"), Some("/p/abc"));
        for not in ["http://node.test/den/play/abc", "http://node.test/den/p/", "/p/a/b", "/p/a?x=1"] {
            assert_eq!(ticket_path(not), None, "{not}");
        }
    }

    #[test]
    fn identity_is_the_hash_then_the_file_name() {
        let hash = "0123456789abcdef0123456789ABCDEF01234567";
        assert_eq!(identity(&format!("http://x/{hash}/1"), Some("A.mkv")), hash.to_ascii_lowercase());
        assert_eq!(identity("http://x/den/p/t", Some("Some.Show.S02E03.mkv")), "some.show.s02e03.mkv");
        assert_eq!(identity("http://x/den/p/t", None), "http://x/den/p/t");
    }
}
