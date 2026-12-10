//! Shared application state: the configuration, the one HTTP client, the live sessions and the
//! counters `/health` and `/metrics` read.

use std::collections::HashMap;
use std::io::Read;
use std::net::IpAddr;
use std::path::Path;
use std::sync::atomic::{
    AtomicBool, AtomicU64, AtomicUsize,
    Ordering::{AcqRel, Acquire, Relaxed, Release},
};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use den_upstream::{ClientProfile, Redirect};

use crate::config::Config;
use crate::probe::MediaInfo;
use crate::scout::Resolved;
use crate::session::Session;

pub fn unix_now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// How many ended sessions are remembered, so their URLs answer 410 rather than 404.
const TOMBSTONES_MAX: usize = 1024;

/// Logins and new sessions one visitor may start a minute: far above a person trying titles, far below
/// what it takes to keep every slot churning or to guess at a browser key.
pub const STARTS_PER_MINUTE: u32 = 10;

/// Releases remembered as opened. Each is a link, a subtitle-hash's worth of head and a keyframe index: a few
/// hundred KB at most.
const OPENED_MAX: usize = 8;
/// How long an opened release is remembered: well inside a debrid link's life, which is hours. A link that
/// stops working anyway is fetched again by the session's expired-link refetch, which also forgets it here.
const OPENED_TTL: Duration = Duration::from_secs(10 * 60);

/// Releases opened lately, so opening one again — another of its audio tracks, or the same title a second
/// time — neither fetches a fresh debrid link through scout nor probes the file again. Keyed by
/// `session::opened_key`: the install that listed it, and the release.
#[derive(Default)]
pub struct OpenedCache {
    entries: Vec<Opened>,
}

struct Opened {
    key: String,
    at: Instant,
    resolved: Resolved,
    info: MediaInfo,
}

impl OpenedCache {
    /// The release opened under `key`, if it was within `OPENED_TTL` of `now`.
    pub fn get(&mut self, key: &str, now: Instant) -> Option<(Resolved, MediaInfo)> {
        self.entries.retain(|e| now.duration_since(e.at) < OPENED_TTL);
        self.entries.iter().find(|e| e.key == key).map(|e| (e.resolved.clone(), e.info.clone()))
    }

    /// Remember an opened release, the oldest giving way past `OPENED_MAX`. Of the head only what a subtitle's
    /// hash reads is kept; the probe that needed the rest is done.
    pub fn put(&mut self, key: String, resolved: &Resolved, info: &MediaInfo, now: Instant) {
        self.entries.retain(|e| e.key != key && now.duration_since(e.at) < OPENED_TTL);
        if self.entries.len() >= OPENED_MAX {
            self.entries.remove(0);
        }
        let head = resolved.head[..resolved.head.len().min(crate::subs::HASH_CHUNK as usize)].to_vec();
        let resolved = Resolved {
            url: resolved.url.clone(),
            head,
            size: resolved.size,
            client: resolved.client.clone(),
        };
        self.entries.push(Opened { key, at: now, resolved, info: info.clone() });
    }

    /// Drop a release whose link stopped working, so the next session fetches a fresh one.
    pub fn forget(&mut self, key: &str) {
        self.entries.retain(|e| e.key != key);
    }
}

/// Releases whose probe is remembered for a verdict, oldest out first.
const KNOWN_MAX: usize = 512;

/// What opening a release showed of its video, kept without a link or a TTL — a release's file does not change — so
/// `POST /remux/releases` can say a release once opened and ruled out for a player is `no` before anything is opened
/// again. The facts, not a verdict: whether a profile 5 is refused, or an HEVC converted, depends on the player asking.
/// Keyed by `session::known_key`: the title and the release.
#[derive(Default)]
pub struct KnownReleases {
    entries: std::collections::VecDeque<(String, MediaInfo)>,
}

impl KnownReleases {
    pub fn put(&mut self, key: String, info: &MediaInfo) {
        self.entries.retain(|(k, _)| *k != key);
        if self.entries.len() >= KNOWN_MAX {
            self.entries.pop_front();
        }
        // Only what a verdict reads: the keyframe and byte indexes, the audio and the subtitles are the bulk.
        self.entries.push_back((
            key,
            MediaInfo {
                keyframes: Vec::new(),
                byte_index: Vec::new(),
                audio: Vec::new(),
                subtitles: Vec::new(),
                ..info.clone()
            },
        ));
    }

    pub fn get(&self, key: &str) -> Option<MediaInfo> {
        self.entries.iter().find(|(k, _)| k == key).map(|(_, i)| i.clone())
    }
}

/// Full, credential-free probe results survive restarts. The schema number is deliberately part of the file rather
/// than inferred from serde: a parser fix must never silently reuse facts produced under older rules.
const PROBE_SCHEMA: u32 = 1;
const PROBE_FILE: &str = "probe-metadata.json";
const PROBE_MAX: usize = 256;
/// A corrupt persistent file cannot make restart allocate in proportion to arbitrary disk contents.
const PROBE_FILE_MAX_BYTES: usize = 4 * 1024 * 1024;
const PROBE_ENTRY_MAX_BYTES: usize = 1024 * 1024;
const PROBE_KEYFRAMES_MAX: usize = 65_536;
const PROBE_TRACKS_MAX: usize = 128;
const PROBE_STRING_MAX: usize = 256;

/// Also what a session's restart record carries of its release (`resume`).
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct StoredMediaInfo {
    container: String,
    duration: f64,
    video: crate::probe::VideoCodec,
    codecs: Option<String>,
    width: u32,
    height: u32,
    hdr: bool,
    hlg: bool,
    frame_rate: Option<f64>,
    dolby_vision: Option<crate::probe::DolbyVision>,
    dolby_vision_record_mismatch: bool,
    dolby_vision_recordless: bool,
    audio: Vec<crate::probe::AudioTrack>,
    subtitles: Vec<crate::probe::SubtitleTrack>,
    keyframes: Vec<f64>,
    closed_gops: bool,
    byte_index: Vec<(f64, u64)>,
    video_bytes: Option<u64>,
}

impl From<&MediaInfo> for StoredMediaInfo {
    fn from(i: &MediaInfo) -> Self {
        Self {
            container: i.container.to_string(),
            duration: i.duration,
            video: i.video.clone(),
            codecs: i.codecs.clone(),
            width: i.width,
            height: i.height,
            hdr: i.hdr,
            hlg: i.hlg,
            frame_rate: i.frame_rate,
            dolby_vision: i.dolby_vision,
            dolby_vision_record_mismatch: i.dolby_vision_record_mismatch,
            dolby_vision_recordless: i.dolby_vision_recordless,
            audio: i.audio.clone(),
            subtitles: i.subtitles.clone(),
            keyframes: i.keyframes.clone(),
            closed_gops: i.closed_gops,
            byte_index: i.byte_index.clone(),
            video_bytes: i.video_bytes,
        }
    }
}

impl StoredMediaInfo {
    pub(crate) fn valid(&self) -> bool {
        let short = |s: &str| s.len() <= PROBE_STRING_MAX;
        let finite_time = |n: f64| n.is_finite() && n >= 0.0 && n <= self.duration + 1.0;
        let ordered_times =
            |times: &[f64]| times.iter().copied().all(finite_time) && times.windows(2).all(|w| w[0] <= w[1]);
        let video = match &self.video {
            crate::probe::VideoCodec::Other(codec) => short(codec),
            _ => true,
        };
        let dolby_vision =
            self.dolby_vision.is_none_or(|dv| dv.profile <= 10 && dv.compat <= 7 && dv.level <= 13);
        let audio = self.audio.len() <= PROBE_TRACKS_MAX
            && self.audio.iter().all(|t| {
                short(&t.codec)
                    && t.language.as_deref().is_none_or(short)
                    && t.name.as_deref().is_none_or(short)
                    && t.channels <= 64
            });
        let subtitles = self.subtitles.len() <= PROBE_TRACKS_MAX
            && self.subtitles.iter().all(|t| short(&t.codec) && t.language.as_deref().is_none_or(short));
        let byte_index = self.byte_index.len() <= PROBE_KEYFRAMES_MAX
            && self.byte_index.iter().all(|(time, _)| finite_time(*time))
            && self.byte_index.windows(2).all(|w| w[0].0 <= w[1].0 && w[0].1 <= w[1].1);
        matches!(self.container.as_str(), "matroska" | "mp4" | "mpegts" | "avi")
            && self.duration.is_finite()
            && (0.0..=7.0 * 24.0 * 60.0 * 60.0).contains(&self.duration)
            && self.width <= 65_535
            && self.height <= 65_535
            && self.codecs.as_deref().is_none_or(short)
            && self.frame_rate.is_none_or(|n| n.is_finite() && (0.0..=1000.0).contains(&n))
            && video
            && dolby_vision
            && audio
            && subtitles
            && self.keyframes.len() <= PROBE_KEYFRAMES_MAX
            && ordered_times(&self.keyframes)
            && byte_index
    }

    pub(crate) fn into_media(self) -> Option<MediaInfo> {
        let container = match self.container.as_str() {
            "matroska" => "matroska",
            "mp4" => "mp4",
            "mpegts" => "mpegts",
            "avi" => "avi",
            _ => return None,
        };
        Some(MediaInfo {
            container,
            duration: self.duration,
            video: self.video,
            codecs: self.codecs,
            width: self.width,
            height: self.height,
            hdr: self.hdr,
            hlg: self.hlg,
            frame_rate: self.frame_rate,
            dolby_vision: self.dolby_vision,
            dolby_vision_record_mismatch: self.dolby_vision_record_mismatch,
            dolby_vision_recordless: self.dolby_vision_recordless,
            audio: self.audio,
            subtitles: self.subtitles,
            keyframes: self.keyframes,
            closed_gops: self.closed_gops,
            byte_index: self.byte_index,
            video_bytes: self.video_bytes,
        })
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct StoredProbeFile {
    schema: u32,
    entries: Vec<(String, StoredMediaInfo)>,
}

#[derive(Default)]
pub struct ProbeCache {
    entries: std::collections::VecDeque<(String, MediaInfo)>,
    generation: u64,
}

impl ProbeCache {
    pub fn get(&mut self, key: &str) -> Option<MediaInfo> {
        let at = self.entries.iter().position(|(k, _)| k == key)?;
        let found = self.entries.remove(at)?;
        let answer = found.1.clone();
        self.entries.push_back(found);
        Some(answer)
    }

    pub fn put(&mut self, key: String, info: &MediaInfo) {
        self.entries.retain(|(k, _)| *k != key);
        let stored = StoredMediaInfo::from(info);
        if !valid_probe_key(&key)
            || !stored.valid()
            || serde_json::to_vec(&(key.as_str(), &stored))
                .map_or(true, |json| json.len() > PROBE_ENTRY_MAX_BYTES)
        {
            return;
        }
        if self.entries.len() >= PROBE_MAX {
            self.entries.pop_front();
        }
        self.entries.push_back((key, info.clone()));
        while self.entries.len() > 1 && self.to_json().len() > PROBE_FILE_MAX_BYTES {
            self.entries.pop_front();
        }
        self.generation += 1;
    }

    /// The duration and video bytes of the one remembered file of exactly `size` bytes; `None` where there is none, or
    /// more than one.
    pub fn of_size(&self, size: u64) -> Option<(f64, Option<u64>)> {
        let prefix = format!("{size}:");
        let mut matching = self.entries.iter().filter(|(k, _)| k.starts_with(&prefix));
        let (_, info) = matching.next()?;
        matching.next().is_none().then_some((info.duration, info.video_bytes))
    }

    fn to_json(&self) -> Vec<u8> {
        let file = StoredProbeFile {
            schema: PROBE_SCHEMA,
            entries: self.entries.iter().map(|(k, i)| (k.clone(), StoredMediaInfo::from(i))).collect(),
        };
        serde_json::to_vec(&file).unwrap_or_default()
    }

    fn from_json(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() > PROBE_FILE_MAX_BYTES {
            return Err(format!("{} bytes exceeds {PROBE_FILE_MAX_BYTES}", bytes.len()));
        }
        let file: StoredProbeFile = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        if file.schema != PROBE_SCHEMA {
            return Err(format!("schema {} is not {PROBE_SCHEMA}", file.schema));
        }
        if file.entries.len() > PROBE_MAX {
            return Err(format!("{} entries exceeds {PROBE_MAX}", file.entries.len()));
        }
        let mut entries = std::collections::VecDeque::new();
        let mut keys = std::collections::HashSet::new();
        for (key, stored) in file.entries {
            let encoded = serde_json::to_vec(&(key.as_str(), &stored)).map_err(|e| e.to_string())?;
            if !valid_probe_key(&key)
                || !keys.insert(key.clone())
                || encoded.len() > PROBE_ENTRY_MAX_BYTES
                || !stored.valid()
            {
                return Err("invalid or oversized probe entry".into());
            }
            entries.push_back((key, stored.into_media().ok_or("invalid probe container")?));
        }
        Ok(Self { entries, generation: 0 })
    }
}

fn valid_probe_key(key: &str) -> bool {
    let Some((size, digest)) = key.split_once(':') else { return false };
    size.parse::<u64>().is_ok_and(|n| n > 0)
        && digest.len() == 64
        && digest.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn read_bounded(path: &Path, max: usize) -> std::io::Result<Vec<u8>> {
    let file = std::fs::File::open(path)?;
    if file.metadata()?.len() > max as u64 {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "file exceeds size limit"));
    }
    read_bounded_from(file, max)
}

fn read_bounded_from(reader: impl Read, max: usize) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader.take(max as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > max {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "file grew past size limit"));
    }
    Ok(bytes)
}

/// A stable file identity with no URL, ticket or install secret: exact size and SHA-256 of the head already fetched
/// from the fresh debrid URL. `None` without a trustworthy size; a head digest alone could alias truncated responses.
pub fn probe_key(size: Option<u64>, head: &[u8]) -> Option<String> {
    use sha2::{Digest, Sha256};
    let size = size.filter(|n| *n > 0)?;
    let digest = Sha256::digest(head);
    Some(format!("{size}:{}", digest.iter().map(|b| format!("{b:02x}")).collect::<String>()))
}

/// Releases remembered as playing nowhere.
const UNPLAYABLE_MAX: usize = 10_000;
/// Enough for every admitted verdict at its maximum encoded size, while keeping a corrupt file from allocating in
/// proportion to arbitrary disk contents. Reads take one byte past this cap, so growth after `metadata` is noticed.
const UNPLAYABLE_FILE_MAX_BYTES: usize = 24 * 1024 * 1024;
/// Both strings originate in bounded request/probe data, but persisted input is an untrusted restart boundary.
const UNPLAYABLE_STRING_MAX: usize = 1024;
/// Keeps even heavily JSON-escaped strings inside the whole-file cap at `UNPLAYABLE_MAX` entries.
const UNPLAYABLE_ENTRY_MAX_BYTES: usize = 2048;
/// How long such a verdict holds. The file does not change; this only lets a wrong verdict — a probe fixed since, a
/// debrid that served something else under a release's name — heal on its own.
pub const UNPLAYABLE_TTL_SECS: u64 = 7 * 24 * 60 * 60;
/// Where the verdicts are kept across restarts, in `SCRATCH_DIR`.
pub const UNPLAYABLE_FILE: &str = "unplayable.json";

#[derive(serde::Serialize, serde::Deserialize)]
struct UnplayableEntry {
    key: String,
    /// Unix seconds when it was found.
    at: u64,
    why: String,
}

/// Releases whose opening showed they play in no browser — their container isn't Matroska or MP4, their video is
/// something nothing here copies or converts, they have no audio — so a session skips them without opening them
/// again. Only what the file itself decides: whatever depends on the moment or the player is never kept. Keyed by
/// `session::unplayable_key`: the title, the release's size and its name.
#[derive(Default)]
pub struct Unplayable {
    entries: HashMap<String, (u64, String)>,
    /// Counts changes, so a write of an older state never replaces a newer one on disk.
    generation: u64,
}

impl Unplayable {
    fn valid_entry(key: &str, at: u64, why: &str) -> bool {
        key.len() <= UNPLAYABLE_STRING_MAX
            && why.len() <= UNPLAYABLE_STRING_MAX
            && serde_json::to_vec(&UnplayableEntry { key: key.into(), at, why: why.into() })
                .is_ok_and(|json| json.len() <= UNPLAYABLE_ENTRY_MAX_BYTES)
    }

    /// Why the release under `key` plays nowhere, when that was found within `UNPLAYABLE_TTL_SECS` of `now`.
    pub fn get(&self, key: &str, now: u64) -> Option<String> {
        self.entries
            .get(key)
            .filter(|(at, _)| now.saturating_sub(*at) < UNPLAYABLE_TTL_SECS)
            .map(|(_, why)| why.clone())
    }

    /// Remember a release that plays nowhere; past `UNPLAYABLE_MAX` the oldest verdict gives way.
    pub fn put(&mut self, key: String, why: String, now: u64) {
        if !Self::valid_entry(&key, now, &why) {
            return;
        }
        if !self.entries.contains_key(&key) && self.entries.len() >= UNPLAYABLE_MAX {
            self.entries.retain(|_, (at, _)| now.saturating_sub(*at) < UNPLAYABLE_TTL_SECS);
        }
        if !self.entries.contains_key(&key) && self.entries.len() >= UNPLAYABLE_MAX {
            let oldest = self.entries.iter().min_by_key(|(_, (at, _))| *at).map(|(k, _)| k.clone());
            if let Some(k) = oldest {
                self.entries.remove(&k);
            }
        }
        self.entries.insert(key, (now, why));
        self.generation += 1;
    }

    fn to_json(&self) -> Vec<u8> {
        let list: Vec<UnplayableEntry> = self
            .entries
            .iter()
            .map(|(key, (at, why))| UnplayableEntry { key: key.clone(), at: *at, why: why.clone() })
            .collect();
        serde_json::to_vec(&list).unwrap_or_default()
    }

    /// What `to_json` wrote, less what has expired by `now`, the newest `UNPLAYABLE_MAX` of it.
    fn from_json(bytes: &[u8], now: u64) -> Result<Unplayable, String> {
        if bytes.len() > UNPLAYABLE_FILE_MAX_BYTES {
            return Err(format!("{} bytes exceeds {UNPLAYABLE_FILE_MAX_BYTES}", bytes.len()));
        }
        let mut list: Vec<UnplayableEntry> = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        if list.len() > UNPLAYABLE_MAX || list.iter().any(|e| !Self::valid_entry(&e.key, e.at, &e.why)) {
            return Err("too many or oversized unplayable entries".into());
        }
        list.retain(|e| now.saturating_sub(e.at) < UNPLAYABLE_TTL_SECS);
        list.sort_by_key(|e| std::cmp::Reverse(e.at));
        list.truncate(UNPLAYABLE_MAX);
        Ok(Unplayable { entries: list.into_iter().map(|e| (e.key, (e.at, e.why))).collect(), generation: 0 })
    }
}

/// One blocking persistence worker per state kind. Mutations only change their generation while this is scheduled;
/// the worker takes another snapshot until it catches up. The condition variable is solely for orderly shutdown.
struct PersistenceWrite {
    written: Mutex<u64>,
    scheduled: AtomicBool,
    idle: Condvar,
    #[cfg(test)]
    spawned: AtomicUsize,
    #[cfg(test)]
    gate: Mutex<Option<Arc<TestWriteGate>>>,
}

impl PersistenceWrite {
    fn new() -> Self {
        Self {
            written: Mutex::new(0),
            scheduled: AtomicBool::new(false),
            idle: Condvar::new(),
            #[cfg(test)]
            spawned: AtomicUsize::new(0),
            #[cfg(test)]
            gate: Mutex::new(None),
        }
    }

    fn schedule(&self) -> bool {
        self.scheduled.compare_exchange(false, true, AcqRel, Acquire).is_ok()
    }

    fn caught_up_or_keep_running(&self, generation: u64) -> bool {
        let written = *self.written.lock().unwrap_or_else(|e| e.into_inner());
        if generation > written {
            return false;
        }
        self.scheduled.store(false, Release);
        self.idle.notify_all();
        true
    }

    fn wait_idle(&self) {
        let mut written = self.written.lock().unwrap_or_else(|e| e.into_inner());
        while self.scheduled.load(Acquire) {
            written = self.idle.wait(written).unwrap_or_else(|e| e.into_inner());
        }
    }

    #[cfg(test)]
    fn before_write(&self) {
        if let Some(gate) = self.gate.lock().unwrap_or_else(|e| e.into_inner()).clone() {
            gate.block_once();
        }
    }
}

#[cfg(test)]
pub(crate) struct TestWriteGate {
    entered: AtomicBool,
    released: Mutex<bool>,
    ready: Condvar,
}

#[cfg(test)]
impl TestWriteGate {
    fn new() -> Arc<Self> {
        Arc::new(Self { entered: AtomicBool::new(false), released: Mutex::new(false), ready: Condvar::new() })
    }

    fn block_once(&self) {
        if self.entered.swap(true, AcqRel) {
            return;
        }
        self.ready.notify_all();
        let mut released = self.released.lock().unwrap_or_else(|e| e.into_inner());
        while !*released {
            released = self.ready.wait(released).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub(crate) async fn wait_entered(&self) {
        while !self.entered.load(Acquire) {
            tokio::task::yield_now().await;
        }
    }

    pub(crate) fn release(&self) {
        *self.released.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.ready.notify_all();
    }
}

/// How long a read from a release's host may sit with no byte arriving, while it is being read.
pub(crate) const SOURCE_READ_IDLE: Duration = Duration::from_secs(30);

/// How long a connection to a release's host, or to scout, may take to open.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The profile of the client that reads releases: the probe's ranged reads, and a session's ffmpeg through its door
/// (`source`), on one pool, so ffmpeg's reads go over the connection the probe opened. No total timeout: a read of the
/// film runs as long as ffmpeg takes it, paused whenever the player is far enough ahead, so only a connection that
/// won't open and a read that stops arriving — timed only while it is being read — end one.
///
/// It follows no redirect. `scout::resolve` walks the play URL's redirects itself and checks every hop (`SourceGuard`);
/// the URL it ends on answers ranges directly. A redirect on a later read is an upstream sending the link somewhere
/// new, which nothing has checked, so it is a failed read like an expired link, never a hop followed.
pub fn source_profile(connect: Duration, read_idle: Duration) -> ClientProfile {
    ClientProfile::new()
        .redirect(Redirect::Never)
        .connect(connect)
        .read_idle(read_idle)
        .user_agent(crate::user_agent())
}

pub fn source_client(connect: Duration, read_idle: Duration) -> reqwest::Client {
    source_profile(connect, read_idle).build().expect("reqwest client")
}

/// The profile of the client for requests to Remux's own neighbours. Scout may spend its whole scrape timeout on a
/// slow indexer before it answers a list, so the total bound is generous.
fn service_profile() -> ClientProfile {
    ClientProfile::new()
        .connect(CONNECT_TIMEOUT)
        .total(crate::scout::SCOUT_TOTAL)
        .user_agent(crate::user_agent())
}

/// The general client (the grant usage report to den-edge): redirects are reqwest's default.
pub fn http_profile() -> ClientProfile {
    service_profile()
}

/// Requests to scout: follows no redirect, so the service key cannot be carried off scout's origin
/// (`scout::resolve` follows them by hand).
pub fn scout_profile() -> ClientProfile {
    service_profile().redirect(Redirect::Never)
}

pub struct AppState {
    pub cfg: Config,
    pub http: reqwest::Client,
    /// Reads of the releases themselves (`source_client`).
    pub source_http: reqwest::Client,
    /// For requests to scout: follows no redirect, so the service key cannot be carried off scout's
    /// origin (`scout::resolve` follows them by hand).
    pub scout_http: reqwest::Client,
    /// Which hosts a play URL may lead to off scout's origin (`scout::resolve`).
    pub source_guard: crate::scout::SourceGuard,
    /// The scout bases this process serves itself, set once by den-hearth when Scout runs beside this service.
    /// A request to scout at one of them is a call, not a connection (`scout::Via`). Unset when Remux runs alone.
    pub local_scout: std::sync::OnceLock<den_http::Local>,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
    /// Ended sessions and the expiry their URLs were signed with.
    tombstones: Mutex<HashMap<String, u64>>,
    /// Sessions being set up: they hold a slot against `MAX_SESSIONS` while their release is probed.
    creating: Mutex<HashMap<String, usize>>,
    /// The replacement each owner has under way, if any (`reserve`): at most one, so an owner holds at most one
    /// session past its share.
    replacements: Mutex<HashMap<String, Replacement>>,
    /// Starts per visitor in the current minute: `(minute, count)`.
    starts: Mutex<HashMap<IpAddr, (u64, u32)>>,
    /// Releases opened lately: their debrid links and probes.
    opened: Mutex<OpenedCache>,
    /// What opened releases showed of their video, for `POST /remux/releases`.
    known: Mutex<KnownReleases>,
    probe_cache: Mutex<ProbeCache>,
    probe_cache_write: PersistenceWrite,
    /// Releases that play in no browser, and the generation of them last written to disk.
    unplayable: Mutex<Unplayable>,
    unplayable_write: PersistenceWrite,
    pub scratch_bytes: AtomicU64,
    pub sessions_started: AtomicU64,
    pub jobs_started: AtomicU64,
    pub ffmpeg_ok: AtomicBool,
    pub scratch_ok: AtomicBool,
    /// Can this ffmpeg transcode on the GPU (`check_transcode`), with `MAX_TRANSCODES` above 0?
    pub transcode_ok: AtomicBool,
    /// The GPU is here and ffmpeg lists the encoder, but a real test encode failed (`probe_encode`).
    pub transcode_broken: AtomicBool,
    producer_slots: Arc<tokio::sync::Semaphore>,
    transcode_slots: Arc<tokio::sync::Semaphore>,
    /// Producers holding an active-remux slot now.
    pub active_producers: Arc<AtomicUsize>,
    /// Requests queued fairly for a producer slot.
    pub producer_waiters: AtomicUsize,
    /// Producers transcoding now, against `MAX_TRANSCODES`.
    pub transcodes: Arc<AtomicUsize>,
    /// Each session's loopback door to its release, which its ffmpeg reads through (`source`).
    pub doors: crate::source::Doors,
    /// Intro/credits scans: their queue and daily budget (`segments`). Shared, so Scout can tell it of plays.
    pub segments: Arc<crate::segments::Segments>,
    /// Can this ffmpeg write PCM to a pipe (`segments::check_ffmpeg`)? Scanning is off without it.
    pub segments_ffmpeg: AtomicBool,
    /// One rebuild of a session from its restart record at a time (`session::revive`).
    pub(crate) revive_lock: tokio::sync::Mutex<()>,
    /// The sessions an earlier process suspended that may still be resumed (`take_up_scratch`): only these are ever
    /// rebuilt, so a session this process started and ended can't come back however its URL is asked for.
    resumable: Mutex<HashMap<String, crate::resume::Kept>>,
}

/// A session replacing another of the same owner mid-film, which plays on until this one has started.
struct Replacement {
    /// The session being replaced.
    old: String,
    /// The replacing session, once it is set up.
    new: Option<String>,
}

/// Why `reserve` gave no slot.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    /// The owner already has `share` sessions being set up right now — none of them live yet, so there is
    /// nothing of this owner's own to evict. Waiting the moment for one of those to finish opening (succeed
    /// or fail) is the only way to a free slot, which is a different wait from the server's being full.
    StartingAlready,
    /// The owner's share or the server is full.
    Full,
    /// The session named to be replaced is another owner's.
    NotYours,
    /// The owner already has a replacement under way.
    Pending,
}

/// A held slot against `MAX_SESSIONS`; released when dropped.
pub struct Slot<'a> {
    creating: &'a Mutex<HashMap<String, usize>>,
    replacements: &'a Mutex<HashMap<String, Replacement>>,
    owner: String,
    /// The session the one set up in this slot replaces, where it is a replacement.
    pub replaces: Option<String>,
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        let mut creating = self.creating.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = creating.get_mut(&self.owner) {
            *count -= 1;
            if *count == 0 {
                creating.remove(&self.owner);
            }
        }
        drop(creating);
        // A replacement that was never set up is no longer under way.
        if let Some(old) = &self.replaces {
            let mut replacements = self.replacements.lock().unwrap_or_else(|e| e.into_inner());
            if replacements.get(&self.owner).is_some_and(|r| &r.old == old && r.new.is_none()) {
                replacements.remove(&self.owner);
            }
        }
    }
}

/// The resources held only while one ffmpeg process exists. Tokio semaphores queue acquisitions FIFO; dropping a
/// cancelled future or this value releases everything without a side channel.
pub struct ProducerPermit {
    _producer: tokio::sync::OwnedSemaphorePermit,
    _transcode: Option<tokio::sync::OwnedSemaphorePermit>,
    active: Arc<AtomicUsize>,
    transcodes: Option<Arc<AtomicUsize>>,
}

impl Drop for ProducerPermit {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Relaxed);
        if let Some(count) = &self.transcodes {
            count.fetch_sub(1, Relaxed);
        }
    }
}

impl AppState {
    pub fn new(cfg: Config) -> Arc<AppState> {
        let producer_slots = Arc::new(tokio::sync::Semaphore::new(cfg.max_active_remuxes));
        let transcode_slots = Arc::new(tokio::sync::Semaphore::new(cfg.max_transcodes));
        Arc::new(AppState {
            cfg,
            http: http_profile().build().expect("reqwest client"),
            source_http: source_client(CONNECT_TIMEOUT, SOURCE_READ_IDLE),
            scout_http: scout_profile().build().expect("reqwest client"),
            source_guard: crate::scout::SourceGuard::for_build(),
            local_scout: std::sync::OnceLock::new(),
            sessions: Mutex::new(HashMap::new()),
            tombstones: Mutex::new(HashMap::new()),
            creating: Mutex::new(HashMap::new()),
            replacements: Mutex::new(HashMap::new()),
            starts: Mutex::new(HashMap::new()),
            opened: Mutex::new(OpenedCache::default()),
            known: Mutex::new(KnownReleases::default()),
            probe_cache: Mutex::new(ProbeCache::default()),
            probe_cache_write: PersistenceWrite::new(),
            unplayable: Mutex::new(Unplayable::default()),
            unplayable_write: PersistenceWrite::new(),
            scratch_bytes: AtomicU64::new(0),
            sessions_started: AtomicU64::new(0),
            jobs_started: AtomicU64::new(0),
            ffmpeg_ok: AtomicBool::new(false),
            scratch_ok: AtomicBool::new(false),
            transcode_ok: AtomicBool::new(false),
            transcode_broken: AtomicBool::new(false),
            producer_slots,
            transcode_slots,
            active_producers: Arc::new(AtomicUsize::new(0)),
            producer_waiters: AtomicUsize::new(0),
            transcodes: Arc::new(AtomicUsize::new(0)),
            doors: Default::default(),
            segments: Default::default(),
            segments_ffmpeg: AtomicBool::new(false),
            revive_lock: tokio::sync::Mutex::new(()),
            resumable: Mutex::new(HashMap::new()),
        })
    }

    /// How scout is reached: in process for a URL hearth serves itself (`local_scout`), over `scout_http` otherwise.
    pub fn scout_via(&self) -> crate::scout::Via<'_> {
        crate::scout::Via { http: &self.scout_http, local: self.local_scout.get() }
    }

    /// Is scanning on: an ffmpeg that can do it.
    pub fn segments_ok(&self) -> bool {
        self.segments_ffmpeg.load(Relaxed)
    }

    pub fn can_transcode(&self) -> bool {
        self.transcode_ok.load(Relaxed) && self.cfg.max_transcodes > 0
    }

    /// Wait fairly for a process slot, and for a GPU slot first where this is a transcode. No session owns either
    /// resource before media is requested. Acquiring the scarcer GPU first prevents a GPU waiter from occupying a copy
    /// slot while it cannot run.
    pub async fn acquire_producer(self: &Arc<Self>, transcode: bool) -> Option<ProducerPermit> {
        if transcode && !self.can_transcode() {
            return None;
        }
        self.producer_waiters.fetch_add(1, Relaxed);
        struct Waiting<'a>(&'a AtomicUsize);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Relaxed);
            }
        }
        let waiting = Waiting(&self.producer_waiters);
        let gpu = match transcode {
            true => Some(self.transcode_slots.clone().acquire_owned().await.ok()?),
            false => None,
        };
        let producer = self.producer_slots.clone().acquire_owned().await.ok()?;
        drop(waiting);
        self.active_producers.fetch_add(1, Relaxed);
        let transcodes = transcode.then(|| {
            self.transcodes.fetch_add(1, Relaxed);
            self.transcodes.clone()
        });
        Some(ProducerPermit {
            _producer: producer,
            _transcode: gpu,
            active: self.active_producers.clone(),
            transcodes,
        })
    }

    /// Whether a `producer_slots` permit is available right now — cheap and synchronous, so a session about to
    /// wait for one can first ask whether reaping a passing victim (`Session::reap_for_contention`) would even
    /// help, rather than always walking every other session's state for nothing.
    pub fn producer_slots_busy(&self) -> bool {
        self.producer_slots.available_permits() == 0
    }

    /// The same permit `acquire_producer` waits for, but only if one is free right now — never waits, and never
    /// counts toward `producer_waiters`, since nothing is actually queuing. For `Session::gate`'s resume: it
    /// runs from inside a session's own lock, so it cannot await, and it would rather leave a job paused a
    /// moment longer than block there — the session's own next request falls back to the fair, async
    /// `acquire_producer` path (`Session::start_producer`) regardless.
    pub fn try_acquire_producer_slot(&self, transcode: bool) -> Option<ProducerPermit> {
        if transcode && !self.can_transcode() {
            return None;
        }
        let gpu = match transcode {
            true => Some(self.transcode_slots.clone().try_acquire_owned().ok()?),
            false => None,
        };
        let producer = self.producer_slots.clone().try_acquire_owned().ok()?;
        self.active_producers.fetch_add(1, Relaxed);
        let transcodes = transcode.then(|| {
            self.transcodes.fetch_add(1, Relaxed);
            self.transcodes.clone()
        });
        Some(ProducerPermit {
            _producer: producer,
            _transcode: gpu,
            active: self.active_producers.clone(),
            transcodes,
        })
    }

    pub fn known(&self) -> MutexGuard<'_, KnownReleases> {
        self.known.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn opened(&self) -> MutexGuard<'_, OpenedCache> {
        self.opened.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn probe(&self, key: &str) -> Option<MediaInfo> {
        self.probe_cache.lock().unwrap_or_else(|e| e.into_inner()).get(key)
    }

    /// `ProbeCache::of_size`: what a remembered probe says of the file of exactly `size` bytes, before it is opened.
    pub fn probe_of_size(&self, size: u64) -> Option<(f64, Option<u64>)> {
        self.probe_cache.lock().unwrap_or_else(|e| e.into_inner()).of_size(size)
    }

    pub fn remember_probe(self: &Arc<Self>, key: String, info: &MediaInfo) {
        let changed = {
            let mut cache = self.probe_cache.lock().unwrap_or_else(|e| e.into_inner());
            let before = cache.generation;
            cache.put(key, info);
            cache.generation != before
        };
        if changed && self.probe_cache_write.schedule() {
            #[cfg(test)]
            self.probe_cache_write.spawned.fetch_add(1, Relaxed);
            let st = self.clone();
            tokio::task::spawn_blocking(move || st.drain_probe_cache());
        }
    }

    pub fn load_probe_cache(&self) {
        let path = self.cfg.scratch_dir.join(PROBE_FILE);
        let loaded = match read_bounded(&path, PROBE_FILE_MAX_BYTES) {
            Ok(bytes) => ProbeCache::from_json(&bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(e) => Err(e.to_string()),
        };
        match loaded {
            Ok(cache) => {
                eprintln!("probe cache: {} file(s) remembered", cache.entries.len());
                *self.probe_cache.lock().unwrap_or_else(|e| e.into_inner()) = cache;
            }
            Err(e) => eprintln!("probe cache: {} could not be read: {e}", path.display()),
        }
    }

    fn write_probe_cache(&self) -> Result<(), u64> {
        let mut written = self.probe_cache_write.written.lock().unwrap_or_else(|e| e.into_inner());
        let (generation, json) = {
            let cache = self.probe_cache.lock().unwrap_or_else(|e| e.into_inner());
            (cache.generation, cache.to_json())
        };
        if generation <= *written {
            return Ok(());
        }
        #[cfg(test)]
        self.probe_cache_write.before_write();
        let path = self.cfg.scratch_dir.join(PROBE_FILE);
        let tmp = path.with_extension("json.tmp");
        match std::fs::write(&tmp, json).and_then(|()| std::fs::rename(&tmp, &path)) {
            Ok(()) => {
                *written = generation;
                Ok(())
            }
            Err(e) => {
                crate::log_limited("probe_cache_write", || {
                    format!("probe cache: {} could not be written: {e}", path.display())
                });
                Err(generation)
            }
        }
    }

    fn drain_probe_cache(self: &Arc<Self>) {
        loop {
            if let Err(attempted) = self.write_probe_cache() {
                self.probe_cache_write.scheduled.store(false, Release);
                self.probe_cache_write.idle.notify_all();
                let latest = self.probe_cache.lock().unwrap_or_else(|e| e.into_inner()).generation;
                if latest <= attempted || !self.probe_cache_write.schedule() {
                    return;
                }
                continue;
            }
            let generation = self.probe_cache.lock().unwrap_or_else(|e| e.into_inner()).generation;
            if self.probe_cache_write.caught_up_or_keep_running(generation) {
                // Close the store(false) / mutation race: either this worker takes ownership again, or the mutation
                // already scheduled its successor. In the latter case this worker must leave it alone.
                let latest = self.probe_cache.lock().unwrap_or_else(|e| e.into_inner()).generation;
                let written = *self.probe_cache_write.written.lock().unwrap_or_else(|e| e.into_inner());
                if latest <= written || !self.probe_cache_write.schedule() {
                    return;
                }
            }
        }
    }

    pub fn unplayable(&self) -> MutexGuard<'_, Unplayable> {
        self.unplayable.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Take up the verdicts an earlier process kept in scratch. A missing file is a first start; an unreadable one
    /// is said, and replaced by the next verdict.
    pub fn load_unplayable(&self) {
        let path = self.cfg.scratch_dir.join(UNPLAYABLE_FILE);
        let loaded = match read_bounded(&path, UNPLAYABLE_FILE_MAX_BYTES) {
            Ok(bytes) => Unplayable::from_json(&bytes, unix_now()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(e) => Err(e.to_string()),
        };
        match loaded {
            Ok(u) => {
                eprintln!("unplayable: {} release(s) remembered from the previous process", u.entries.len());
                *self.unplayable() = u;
            }
            Err(e) => eprintln!("unplayable: {} could not be read: {e}", path.display()),
        }
    }

    /// Remember that the release under `key` plays nowhere, and keep that in scratch, off the runtime's threads.
    pub fn remember_unplayable(self: &Arc<Self>, key: String, why: String) {
        let changed = {
            let mut unplayable = self.unplayable();
            let before = unplayable.generation;
            unplayable.put(key, why, unix_now());
            unplayable.generation != before
        };
        if changed && self.unplayable_write.schedule() {
            #[cfg(test)]
            self.unplayable_write.spawned.fetch_add(1, Relaxed);
            let st = self.clone();
            tokio::task::spawn_blocking(move || st.drain_unplayable());
        }
    }

    /// Write the verdicts to scratch, whole, through a rename — unless a newer state is already there.
    fn write_unplayable(&self) -> Result<(), u64> {
        let mut written = self.unplayable_write.written.lock().unwrap_or_else(|e| e.into_inner());
        let (generation, json) = {
            let u = self.unplayable();
            (u.generation, u.to_json())
        };
        if generation <= *written {
            return Ok(());
        }
        #[cfg(test)]
        self.unplayable_write.before_write();
        let path = self.cfg.scratch_dir.join(UNPLAYABLE_FILE);
        let tmp = path.with_extension("json.tmp");
        match std::fs::write(&tmp, json).and_then(|()| std::fs::rename(&tmp, &path)) {
            Ok(()) => {
                *written = generation;
                Ok(())
            }
            Err(e) => {
                crate::log_limited("unplayable_write", || {
                    format!("unplayable: {} could not be written: {e}", path.display())
                });
                Err(generation)
            }
        }
    }

    fn drain_unplayable(self: &Arc<Self>) {
        loop {
            if let Err(attempted) = self.write_unplayable() {
                self.unplayable_write.scheduled.store(false, Release);
                self.unplayable_write.idle.notify_all();
                let latest = self.unplayable().generation;
                if latest <= attempted || !self.unplayable_write.schedule() {
                    return;
                }
                continue;
            }
            let generation = self.unplayable().generation;
            if self.unplayable_write.caught_up_or_keep_running(generation) {
                let latest = self.unplayable().generation;
                let written = *self.unplayable_write.written.lock().unwrap_or_else(|e| e.into_inner());
                if latest <= written || !self.unplayable_write.schedule() {
                    return;
                }
            }
        }
    }

    /// Wait for the finite, single-flight disk writes before the Tokio runtime is torn down.
    pub async fn flush_persistence(self: &Arc<Self>) {
        let st = self.clone();
        let _ = tokio::task::spawn_blocking(move || {
            st.probe_cache_write.wait_idle();
            st.unplayable_write.wait_idle();
        })
        .await;
    }

    #[cfg(test)]
    pub(crate) fn block_probe_write(&self) -> Arc<TestWriteGate> {
        let gate = TestWriteGate::new();
        *self.probe_cache_write.gate.lock().unwrap_or_else(|e| e.into_inner()) = Some(gate.clone());
        gate
    }

    #[cfg(test)]
    pub(crate) fn block_unplayable_write(&self) -> Arc<TestWriteGate> {
        let gate = TestWriteGate::new();
        *self.unplayable_write.gate.lock().unwrap_or_else(|e| e.into_inner()) = Some(gate.clone());
        gate
    }

    #[cfg(test)]
    pub(crate) fn persistence_spawn_counts(&self) -> (usize, usize) {
        (self.probe_cache_write.spawned.load(Relaxed), self.unplayable_write.spawned.load(Relaxed))
    }

    pub fn sessions(&self) -> MutexGuard<'_, HashMap<String, Arc<Session>>> {
        self.sessions.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn session(&self, sid: &str) -> Option<Arc<Session>> {
        self.sessions().get(sid).cloned()
    }

    /// Reserve both the owner's share and the global cap before any upstream work. Published sessions
    /// may be replaced; another request's reservation cannot. Detaching replacements and counting the
    /// reservation happen under the same locks, so concurrent starts cannot spend the same free slot.
    ///
    /// `replaces` names the owner's session a player is replacing mid-film (another track, another release). Past
    /// the share that one would be ended here, before its replacement is even probed — a gap in the picture, and
    /// nothing left to play on when no replacement can be made. So it is kept, one session past the share, until the
    /// replacement has served a segment (`replacement_played`) or `REPLACE_GRACE_SECS` pass without it. One replacement
    /// under way per owner; `MAX_SESSIONS` still counts the kept session, and where it leaves no room for both, the
    /// replaced one gives way at once, as it did before.
    pub async fn reserve(
        self: &Arc<Self>,
        owner: &str,
        share: usize,
        replaces: Option<&str>,
    ) -> Result<Slot<'_>, Refused> {
        let (slot, replaced) = {
            let mut map = self.sessions();
            let mut creating = self.creating.lock().unwrap_or_else(|e| e.into_inner());
            let mut replacements = self.replacements.lock().unwrap_or_else(|e| e.into_inner());
            let pending = creating.get(owner).copied().unwrap_or(0);
            if pending >= share {
                return Err(Refused::StartingAlready);
            }
            // A session already gone leaves nothing to keep: an ordinary start.
            let replaces = match replaces.and_then(|sid| map.get(sid)) {
                None => None,
                Some(s) if s.owner != owner => return Err(Refused::NotYours),
                Some(_) if replacements.contains_key(owner) => return Err(Refused::Pending),
                Some(s) => Some(s.sid.clone()),
            };
            let mut mine: Vec<_> =
                map.values().filter(|s| s.owner == owner).map(|s| (s.started, s.sid.clone())).collect();
            mine.sort();
            let others = creating.values().sum::<usize>();
            let excess_at = |share: usize| (mine.len() + pending + 1).saturating_sub(share);
            let fits = |excess: usize| map.len() - excess + others < self.cfg.max_sessions;
            let (excess, replaces) = match replaces {
                Some(old) if fits(excess_at(share + 1)) => (excess_at(share + 1), Some(old)),
                _ => (excess_at(share), None),
            };
            if !fits(excess) {
                return Err(Refused::Full);
            }
            let replaced: Vec<_> =
                mine.into_iter().take(excess).filter_map(|(_, sid)| map.remove(&sid)).collect();
            *creating.entry(owner.to_string()).or_default() += 1;
            if let Some(old) = &replaces {
                replacements.insert(owner.to_string(), Replacement { old: old.clone(), new: None });
            }
            let slot = Slot {
                creating: &self.creating,
                replacements: &self.replacements,
                owner: owner.to_string(),
                replaces,
            };
            (slot, replaced)
        };
        if !replaced.is_empty() {
            let state = self.clone();
            // Cancellation of the new request must not strand a detached old session or its ffmpeg.
            let cleanup = tokio::spawn(async move {
                for old in replaced {
                    state.end_removed(old, "replaced").await;
                }
            });
            let _ = cleanup.await;
        }
        Ok(slot)
    }

    /// The replacement set up in `slot` is `new`: it takes over once it serves a segment, and is ended as abandoned if
    /// it has not within `replace_grace`, leaving the session it would have replaced playing.
    pub fn replacement_started(self: &Arc<Self>, slot: &Slot<'_>, new: &str) {
        let Some(old) = &slot.replaces else { return };
        {
            let mut replacements = self.replacements.lock().unwrap_or_else(|e| e.into_inner());
            match replacements.get_mut(&slot.owner) {
                Some(r) if &r.old == old => r.new = Some(new.to_string()),
                // The replaced session ended while this one was set up: nothing is left to take over from.
                _ => return,
            }
        }
        let (st, owner, new) = (self.clone(), slot.owner.clone(), new.to_string());
        tokio::spawn(async move {
            tokio::time::sleep(st.cfg.replace_grace).await;
            let abandoned = {
                let mut replacements = st.replacements.lock().unwrap_or_else(|e| e.into_inner());
                let mine = replacements.get(&owner).is_some_and(|r| r.new.as_deref() == Some(new.as_str()));
                mine && replacements.remove(&owner).is_some()
            };
            if abandoned {
                st.end_session(&new, "replacement never played").await;
            }
        });
    }

    /// `s` served a segment: where it is a replacement under way, the session it replaces ends now.
    pub async fn replacement_played(&self, s: &Session) {
        let old = {
            let mut replacements = self.replacements.lock().unwrap_or_else(|e| e.into_inner());
            match replacements.get(&s.owner) {
                Some(r) if r.new.as_deref() == Some(s.sid.as_str()) => {
                    replacements.remove(&s.owner).map(|r| r.old)
                }
                _ => None,
            }
        };
        if let Some(old) = old {
            self.end_session(&old, "replaced").await;
        }
    }

    /// Count a login or a new session for `visitor`: false once it has had `STARTS_PER_MINUTE` this
    /// minute. No address means no limit — only a test's request comes without one.
    pub fn admit(&self, visitor: Option<IpAddr>) -> bool {
        let Some(ip) = visitor else { return true };
        let minute = unix_now() / 60;
        let mut starts = self.starts.lock().unwrap_or_else(|e| e.into_inner());
        starts.retain(|_, (m, _)| *m == minute);
        let (_, count) = starts.entry(ip).or_insert((minute, 0));
        *count += 1;
        *count <= STARTS_PER_MINUTE
    }

    pub fn insert_session(&self, s: Arc<Session>) {
        self.sessions().insert(s.sid.clone(), s);
    }

    /// Publish a session rebuilt after a restart, if its owner's share and `MAX_SESSIONS` have room for it — counting
    /// what is being set up as `reserve` does. A rebuild never evicts: the owner may have started another session
    /// since, which is the one it wants now.
    pub fn insert_revived(&self, s: Arc<Session>) -> bool {
        let share = match s.owner.as_str() {
            o if crate::auth::is_grant_owner(o) => self.cfg.guest_max_sessions,
            o if o.starts_with("install:") => self.cfg.max_sessions_per_install,
            _ => 1,
        };
        let mut map = self.sessions();
        let creating = self.creating.lock().unwrap_or_else(|e| e.into_inner());
        let mine = map.values().filter(|o| o.owner == s.owner).count()
            + creating.get(&s.owner).copied().unwrap_or(0);
        if mine >= share || map.len() + creating.values().sum::<usize>() >= self.cfg.max_sessions {
            return false;
        }
        map.insert(s.sid.clone(), s);
        true
    }

    /// For a shutdown: stop every session's ffmpeg and keep its scratch, so the next process resumes it
    /// (`session::revive`). Nothing is ended and no tombstone is written.
    pub async fn suspend_all(&self) {
        let all: Vec<Arc<Session>> = self.sessions().drain().map(|(_, s)| s).collect();
        for s in &all {
            s.suspend(self).await;
        }
        if !all.is_empty() {
            eprintln!("shutdown: suspended {} session(s); their scratch is kept to resume them", all.len());
        }
    }

    /// At startup: take up the sessions an earlier process suspended (`resume::sweep`), whose scratch counts against
    /// `SCRATCH_MAX_BYTES` from now on, and forget those no player comes back for within `SESSION_IDLE_SECS`.
    pub fn take_up_scratch(self: &Arc<Self>) {
        let kept = crate::resume::sweep(&self.cfg.scratch_dir, &self.cfg.url_key, self.cfg.session_idle);
        self.scratch_bytes.fetch_add(kept.values().map(|k| k.bytes).sum(), Relaxed);
        let any = !kept.is_empty();
        *self.resumable() = kept;
        if any {
            let st = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(st.cfg.session_idle).await;
                st.forget_unresumed().await;
            });
        }
    }

    fn resumable(&self) -> MutexGuard<'_, HashMap<String, crate::resume::Kept>> {
        self.resumable.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The suspended session `sid`, if it is still to be resumed.
    pub(crate) fn kept(&self, sid: &str) -> Option<crate::resume::Kept> {
        self.resumable().get(sid).cloned()
    }

    /// No longer to be resumed: rebuilt, or gone. Its scratch is no longer counted here.
    pub(crate) fn unkeep(&self, sid: &str) -> Option<crate::resume::Kept> {
        let k = self.resumable().remove(sid)?;
        self.scratch_bytes.fetch_sub(k.bytes.min(self.scratch_bytes.load(Relaxed)), Relaxed);
        Some(k)
    }

    /// The scratch of sessions an earlier process left that no player has come back for within `SESSION_IDLE_SECS`
    /// of the start: idle that long, they would have ended anyway.
    pub async fn forget_unresumed(&self) {
        let _one = self.revive_lock.lock().await;
        let sids: Vec<String> = self.resumable().keys().cloned().collect();
        let gone: Vec<_> = sids
            .iter()
            .filter(|sid| self.unkeep(sid).is_some())
            .map(|sid| self.cfg.scratch_dir.join(format!("s-{sid}")))
            .collect();
        let n = gone.len();
        let _ = tokio::task::spawn_blocking(move || gone.iter().for_each(|d| crate::resume::remove(d))).await;
        if n > 0 {
            eprintln!("scratch: removed {n} session dir(s) no player came back for after the restart");
        }
    }

    fn bury(&self, sid: &str, exp: u64) {
        let mut t = self.tombstones.lock().unwrap_or_else(|e| e.into_inner());
        let now = unix_now();
        t.retain(|_, exp| *exp > now);
        if t.len() < TOMBSTONES_MAX {
            t.insert(sid.to_string(), exp);
        }
    }

    /// The expiry an ended session's URLs were signed with.
    pub fn tombstone(&self, sid: &str) -> Option<u64> {
        self.tombstones.lock().unwrap_or_else(|e| e.into_inner()).get(sid).copied()
    }

    pub async fn end_session(&self, sid: &str, why: &str) {
        let Some(s) = self.sessions().remove(sid) else { return };
        self.end_removed(s, why).await;
    }

    async fn end_removed(&self, s: Arc<Session>, why: &str) {
        let sid = &s.sid;
        // Either end of a replacement going means it is no longer under way.
        self.replacements
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, r| r.old != *sid && r.new.as_deref() != Some(sid.as_str()));
        self.bury(sid, s.exp);
        // `Session::end` writes the one summary line for this, naming `why`: nothing more to log here.
        s.end(self, why).await;
    }

    /// End every session `owner` has — published, or suspended by an earlier process and not yet resumed — as a
    /// client's DELETE does; how many there were.
    pub async fn end_owner(&self, owner: &str, why: &str) -> usize {
        // Held across the in-memory sweep too, so a rebuild under way finishes first and is ended below.
        let _one = self.revive_lock.lock().await;
        let kept: Vec<(String, u64)> = self
            .resumable()
            .iter()
            .filter(|(_, k)| k.owner == owner)
            .map(|(sid, k)| (sid.clone(), k.exp))
            .collect();
        let mut ended = 0;
        for (sid, exp) in kept {
            self.unkeep(&sid);
            self.bury(&sid, exp);
            let dir = self.cfg.scratch_dir.join(format!("s-{sid}"));
            let _ = tokio::task::spawn_blocking(move || crate::resume::remove(&dir)).await;
            eprintln!("session {}: suspended by the previous process, ended: {why}", &sid[..6]);
            ended += 1;
        }
        let sids: Vec<String> =
            self.sessions().values().filter(|s| s.owner == owner).map(|s| s.sid.clone()).collect();
        for sid in sids {
            let Some(s) = self.sessions().remove(&sid) else { continue };
            self.end_removed(s, why).await;
            ended += 1;
        }
        ended
    }

    #[cfg(test)]
    pub async fn end_all(&self, why: &str) {
        let sids: Vec<String> = self.sessions().keys().cloned().collect();
        for sid in sids {
            self.end_session(&sid, why).await;
        }
    }
}

/// Can we write to scratch? Creates it if missing.
pub fn check_scratch(dir: &Path) -> bool {
    let probe = dir.join(".probe");
    std::fs::create_dir_all(dir).is_ok()
        && std::fs::write(&probe, b"ok").is_ok()
        && std::fs::remove_file(&probe).is_ok()
}

/// Does this ffmpeg have what a session needs? The image carries a minimal build, and a component
/// dropped from its configure line would otherwise surface as every session failing.
pub async fn check_ffmpeg(ffmpeg: &str) -> bool {
    reports_all(
        ffmpeg,
        &[
            (&["-hide_banner", "-h", "demuxer=matroska"], "Demuxer matroska"),
            (&["-hide_banner", "-h", "demuxer=mov"], "Demuxer mov"),
            (&["-hide_banner", "-h", "muxer=hls"], "Muxer hls"),
            (&["-hide_banner", "-h", "encoder=aac"], "Encoder aac"),
            (&["-hide_banner", "-protocols"], "https"),
        ],
    )
    .await
}

/// Can sessions transcode: the GPU's device node is here, and this ffmpeg has the VAAPI encoder and
/// filters? Off is normal — a host without the device, or a local ffmpeg.
pub async fn check_transcode(ffmpeg: &str, device: &Path) -> bool {
    if !device.exists() {
        return false;
    }
    reports_all(
        ffmpeg,
        &[
            (&["-hide_banner", "-h", "encoder=h264_vaapi"], "Encoder h264_vaapi"),
            (&["-hide_banner", "-h", "filter=scale_vaapi"], "Filter scale_vaapi"),
            (&["-hide_banner", "-h", "filter=tonemap_vaapi"], "Filter tonemap_vaapi"),
        ],
    )
    .await
}

/// Six frames of 320x180 H.264 (Matroska, 6 KB), fed to `probe_encode` on stdin.
const ENCODE_PROBE_CLIP: &[u8] = include_bytes!("../testdata/gpu-probe.mkv");

/// The arguments of a session's GPU encode (`job::args`) on `ENCODE_PROBE_CLIP`: the same decode, scale,
/// profile and rate control, for a few frames, written as fragmented MP4 to stdout.
fn encode_probe_args(device: &str) -> Vec<String> {
    let s = |a: &[&str]| a.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    let mut a = s(&["-nostdin", "-hide_banner", "-loglevel", "error", "-threads", "1"]);
    a.extend(s(&["-hwaccel", "vaapi", "-hwaccel_device", device, "-hwaccel_output_format", "vaapi"]));
    a.extend(s(&["-f", "matroska", "-i", "pipe:0", "-map", "0:V:0"]));
    a.extend(s(&["-vf", "scale_vaapi=w=256:h=144:format=nv12"]));
    a.extend(s(&["-c:v", "h264_vaapi", "-profile:v", "high", "-level:v", "4.1"]));
    a.extend(s(&["-b:v", "4000000", "-maxrate", "6000000", "-bufsize", "8000000"]));
    a.extend(s(&["-frames:v", "6", "-f", "mp4", "-movflags", "frag_keyframe+empty_moov", "pipe:1"]));
    a
}

const PROBE_OUTPUT_MAX: usize = 64 * 1024;
const PROBE_POST_KILL_DRAIN: Duration = Duration::from_millis(500);

#[derive(Default)]
struct ProbeCapture {
    bytes: Vec<u8>,
    overflow: bool,
}

/// Read a probe pipe to EOF, keeping at most [`PROBE_OUTPUT_MAX`] bytes. `stop` ends the read early
/// with what it has so far: a late EOF (a loaded box tearing the group down slowly, or an escaped
/// process still holding the pipe) is stopped rather than aborted, because aborting the task
/// discards output that was already read.
async fn capture_probe<R: tokio::io::AsyncRead + Unpin>(
    mut pipe: R,
    stream: &'static str,
    overflow: tokio::sync::mpsc::Sender<&'static str>,
    mut stop: tokio::sync::oneshot::Receiver<()>,
) -> ProbeCapture {
    use tokio::io::AsyncReadExt;
    let mut captured = ProbeCapture { bytes: Vec::with_capacity(PROBE_OUTPUT_MAX), overflow: false };
    let mut chunk = [0u8; 4096];
    loop {
        let n = tokio::select! {
            biased;
            _ = &mut stop => break,
            read = pipe.read(&mut chunk) => match read {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            },
        };
        if captured.bytes.len().saturating_add(n) > PROBE_OUTPUT_MAX {
            captured.overflow = true;
            let _ = overflow.try_send(stream);
        }
        let room = PROBE_OUTPUT_MAX.saturating_sub(captured.bytes.len());
        captured.bytes.extend_from_slice(&chunk[..n.min(room)]);
    }
    captured
}

struct ProbeGroup {
    pid: Option<u32>,
    signalled: bool,
    tasks: Vec<tokio::task::AbortHandle>,
}

impl ProbeGroup {
    fn kill(&mut self) {
        if self.signalled {
            return;
        }
        self.signalled = true;
        if let Some(pid) = self.pid {
            den_process::kill_group(pid);
        }
    }

    fn reaped(&mut self) {
        self.kill();
        if let Some(pid) = self.pid.take() {
            crate::job::unregister_group(pid);
        }
    }
}

impl Drop for ProbeGroup {
    fn drop(&mut self) {
        self.kill();
        if let Some(pid) = self.pid.take() {
            crate::job::unregister_group(pid);
        }
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}

/// A spawned [`capture_probe`] and the signal that stops it. Dropping it stops the read too.
struct ProbeDrain {
    task: tokio::task::JoinHandle<ProbeCapture>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

fn spawn_probe_capture<R: tokio::io::AsyncRead + Unpin + Send + 'static>(
    pipe: R,
    stream: &'static str,
    overflow: tokio::sync::mpsc::Sender<&'static str>,
) -> ProbeDrain {
    let (stop, stopped) = tokio::sync::oneshot::channel();
    ProbeDrain { task: tokio::spawn(capture_probe(pipe, stream, overflow, stopped)), stop: Some(stop) }
}

/// Wait a bounded time for EOF, then stop the read and keep whatever it had already captured.
async fn finish_probe_capture(drain: &mut ProbeDrain) -> ProbeCapture {
    if let Ok(result) = tokio::time::timeout(PROBE_POST_KILL_DRAIN, &mut drain.task).await {
        return result.unwrap_or_default();
    }
    if let Some(stop) = drain.stop.take() {
        let _ = stop.send(());
    }
    (&mut drain.task).await.unwrap_or_default()
}

/// Small startup commands get the same ownership rule as session ffmpeg: one process group,
/// registered until its leader is reaped, with bounded pipe memory and bounded post-kill drains.
async fn grouped_probe(
    mut cmd: tokio::process::Command,
    input: Option<Vec<u8>>,
    budget: Duration,
) -> Result<std::process::Output, String> {
    use tokio::io::AsyncWriteExt;
    cmd.stdin(if input.is_some() { std::process::Stdio::piped() } else { std::process::Stdio::null() })
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    let mut child = cmd.spawn().map_err(|e| format!("cannot start: {e}"))?;
    let pid = child.id().unwrap_or(0);
    crate::job::register_group(pid);
    let (overflow_tx, mut overflow_rx) = tokio::sync::mpsc::channel(2);
    let mut stdout =
        spawn_probe_capture(child.stdout.take().expect("stdout was piped"), "stdout", overflow_tx.clone());
    let mut stderr =
        spawn_probe_capture(child.stderr.take().expect("stderr was piped"), "stderr", overflow_tx);
    let mut writer = input.map(|input| {
        let mut stdin = child.stdin.take().expect("stdin was piped");
        tokio::spawn(async move {
            let _ = stdin.write_all(&input).await;
        })
    });
    let mut group = ProbeGroup {
        pid: Some(pid),
        signalled: false,
        tasks: [
            Some(stdout.task.abort_handle()),
            Some(stderr.task.abort_handle()),
            writer.as_ref().map(|w| w.abort_handle()),
        ]
        .into_iter()
        .flatten()
        .collect(),
    };
    let deadline = tokio::time::Instant::now() + budget;
    let mut why = None;
    let status = tokio::select! {
        status = child.wait() => status.map_err(|e| e.to_string())?,
        Some(stream) = overflow_rx.recv() => {
            why = Some(format!("{stream} exceeded {PROBE_OUTPUT_MAX} bytes"));
            group.kill();
            tokio::time::timeout(Duration::from_secs(2), child.wait()).await
                .map_err(|_| "child did not reap after output overflow".to_owned())?
                .map_err(|e| e.to_string())?
        }
        () = tokio::time::sleep_until(deadline) => {
            why = Some(format!("timed out after {}s", budget.as_secs()));
            group.kill();
            tokio::time::timeout(Duration::from_secs(2), child.wait()).await
                .map_err(|_| "child did not reap after timeout".to_owned())?
                .map_err(|e| e.to_string())?
        }
    };
    // The leader is gone; kill helpers that retained its group or pipes before draining them.
    group.reaped();
    if let Some(writer) = writer.as_mut() {
        writer.abort();
        let _ = writer.await;
    }
    let stdout = finish_probe_capture(&mut stdout).await;
    let stderr = finish_probe_capture(&mut stderr).await;
    group.tasks.clear();
    if let Some(why) = why {
        return Err(why);
    }
    if stdout.overflow || stderr.overflow {
        return Err(format!("startup probe output exceeded {PROBE_OUTPUT_MAX} bytes"));
    }
    Ok(std::process::Output { status, stdout: stdout.bytes, stderr: stderr.bytes })
}

#[cfg(test)]
pub fn probe_args_for_test() -> Vec<String> {
    encode_probe_args("/dev/dri/renderD128")
}

/// Can this GPU actually run a session's encode? `check_transcode` only reads ffmpeg's help, which says
/// nothing about the driver: Debian's free `intel-media-va-driver` lists `h264_vaapi` and then refuses every
/// bitrate-controlled encode ("Driver does not support any RC mode"). This runs the real thing, once, on a
/// few frames. `Err` is ffmpeg's own last words.
pub async fn probe_encode(ffmpeg: &str, device: &Path) -> Result<(), String> {
    let mut cmd = tokio::process::Command::new(ffmpeg);
    cmd.args(encode_probe_args(&device.to_string_lossy()));
    match grouped_probe(cmd, Some(ENCODE_PROBE_CLIP.to_vec()), Duration::from_secs(20)).await {
        Err(e) if e.contains("timed out") => Err("the test encode did not finish in 20 s".to_string()),
        Err(e) => Err(format!("the test encode could not be awaited: {e}")),
        Ok(o) if o.status.success() => Ok(()),
        Ok(o) => {
            let err = String::from_utf8_lossy(&o.stderr);
            let said = err.lines().map(str::trim).filter(|l| !l.is_empty()).collect::<Vec<_>>().join(" | ");
            let said: String = said.chars().take(400).collect();
            Err(format!("{} — {}", o.status, if said.is_empty() { "no output" } else { &said }))
        }
    }
}

/// Does `ffmpeg <args>` print `want`, for every pair? Says the first that does not.
pub(crate) async fn reports_all(ffmpeg: &str, checks: &[(&[&str], &str)]) -> bool {
    for (args, want) in checks {
        let mut cmd = tokio::process::Command::new(ffmpeg);
        cmd.args(*args);
        let out = grouped_probe(cmd, None, Duration::from_secs(10)).await;
        let ok = matches!(&out, Ok(o) if String::from_utf8_lossy(&o.stdout).contains(want));
        if !ok {
            eprintln!("ffmpeg check: `{ffmpeg} {}` does not report {want}", args.join(" "));
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    fn executable_script(body: &str) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;
        static N: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "den-remux-probe-{}-{}",
            std::process::id(),
            N.fetch_add(1, Relaxed)
        ));
        std::fs::write(&path, body).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn startup_probe_overflow_kills_the_group_and_the_next_probe_recovers() {
        let noisy =
            executable_script(&format!("#!/bin/sh\nhead -c {} /dev/zero\nsleep 30\n", PROBE_OUTPUT_MAX + 1));
        let mut cmd = tokio::process::Command::new(&noisy);
        let began = Instant::now();
        // The outer deadline is far past the script's cold-exec cost, so only the overflow can end this early.
        let err = grouped_probe(cmd, None, Duration::from_secs(60)).await.unwrap_err();
        assert!(err.contains("exceeded"), "{err}");
        assert!(began.elapsed() < Duration::from_secs(30), "overflow waited for the outer deadline");

        let recovered_pid =
            std::env::temp_dir().join(format!("den-remux-recovered-probe-{}.pid", std::process::id()));
        let _ = std::fs::remove_file(&recovered_pid);
        let recovered = executable_script(&format!(
            "#!/bin/sh\necho $$ > '{}'\nprintf recovered\n",
            recovered_pid.display()
        ));
        cmd = tokio::process::Command::new(&recovered);
        let out = grouped_probe(cmd, None, Duration::from_secs(60)).await.unwrap();
        assert_eq!(out.stdout, b"recovered");
        let pid: u32 = std::fs::read_to_string(recovered_pid).unwrap().trim().parse().unwrap();
        assert!(!crate::job::is_group_live(pid), "reaped startup probe stayed registered");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancelling_a_startup_probe_kills_its_descendant_group() {
        let pid_file = std::env::temp_dir().join(format!("den-remux-descendant-{}.pid", std::process::id()));
        let _ = std::fs::remove_file(&pid_file);
        let script = executable_script("#!/bin/sh\nsleep 30 &\necho $! > \"$1\"\nwait\n");
        let mut cmd = tokio::process::Command::new(&script);
        cmd.arg(&pid_file);
        let task = tokio::spawn(async move { grouped_probe(cmd, None, Duration::from_secs(30)).await });
        let descendant = crate::job::reported_pid(&pid_file, &task).await;
        task.abort();
        let _ = task.await;
        crate::job::wait_gone(descendant, "a cancelled startup probe left its descendant alive").await;
    }

    /// The post-kill drain waits only a short grace for EOF. When EOF is late (an escaped process still
    /// holds the pipes, or a loaded box tears the group down slowly) the output already read must survive
    /// the drain being cut off: `reports_all` reads stdout and `probe_encode` reports stderr.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_startup_probe_keeps_its_output_when_eof_never_arrives() {
        let pid_file = std::env::temp_dir().join(format!("den-remux-escaped-{}.pid", std::process::id()));
        let _ = std::fs::remove_file(&pid_file);
        // The holder reports its pid only after it has left the group, and the probe waits for that, so
        // the group kill on exit can never take the holder with it.
        let script = executable_script(&format!(
            "#!/bin/sh\npid='{}'\n\
             python3 -c 'import os,sys,time; os.setsid(); f=open(sys.argv[1],\"w\"); f.write(str(os.getpid())); f.close(); time.sleep(30)' \"$pid\" &\n\
             while [ ! -s \"$pid\" ]; do sleep 0.05; done\n\
             printf 'h264_vaapi'\nprintf 'said on stderr' >&2\n",
            pid_file.display()
        ));
        let began = Instant::now();
        let out = grouped_probe(tokio::process::Command::new(&script), None, Duration::from_secs(10)).await;
        let pid: i32 = std::fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
        let held = unsafe { libc::kill(pid, 0) } == 0;
        let _ = unsafe { libc::kill(pid, libc::SIGKILL) };
        assert!(held, "the supposed escaped holder never survived its old group");

        let out = out.expect("the probe exited 0");
        // Far short of the holder's 30 s, with room for interpreter start-up on a loaded runner.
        assert!(began.elapsed() < Duration::from_secs(8), "the escaped pipe holder pinned the drain");
        assert_eq!(out.stdout, b"h264_vaapi", "output read before the drain was cut off was lost");
        assert_eq!(out.stderr, b"said on stderr", "output read before the drain was cut off was lost");
    }

    fn persistence_state() -> Arc<AppState> {
        static N: AtomicUsize = AtomicUsize::new(0);
        let mut cfg = Config::from_env();
        cfg.scratch_dir = std::env::temp_dir().join(format!(
            "den-remux-persistence-{}-{}",
            std::process::id(),
            N.fetch_add(1, Relaxed)
        ));
        std::fs::create_dir_all(&cfg.scratch_dir).unwrap();
        AppState::new(cfg)
    }

    /// Each client keeps the settings it was fixed with. The source client has no total timeout, only a connect
    /// bound and a read-idle one, and follows no redirect (#20): a redirect on a later read is a failed read. The
    /// scout client follows none either, so the service key cannot leave scout's origin. Only the general client
    /// follows redirects. All carry Remux's user agent.
    #[test]
    fn the_client_profiles_keep_their_timeouts_redirects_and_agent() {
        let source = source_profile(CONNECT_TIMEOUT, SOURCE_READ_IDLE);
        assert_eq!(source.connect_timeout(), Some(Duration::from_secs(10)));
        assert_eq!(source.read_idle_timeout(), Some(Duration::from_secs(30)));
        assert_eq!(source.total_timeout(), None, "a total timeout would cut a film read that ffmpeg paces");
        assert!(matches!(source.redirect_policy(), Redirect::Never));

        let scout = scout_profile();
        assert_eq!(scout.connect_timeout(), Some(Duration::from_secs(10)));
        assert_eq!(scout.total_timeout(), Some(Duration::from_secs(60)));
        assert_eq!(scout.read_idle_timeout(), None);
        assert!(matches!(scout.redirect_policy(), Redirect::Never));

        let http = http_profile();
        assert_eq!(http.connect_timeout(), Some(Duration::from_secs(10)));
        assert_eq!(http.total_timeout(), Some(Duration::from_secs(60)));
        assert_eq!(http.read_idle_timeout(), None);
        assert!(matches!(http.redirect_policy(), Redirect::Default));

        for profile in [&source, &scout, &http] {
            assert_eq!(profile.user_agent_str(), Some(crate::user_agent()));
            assert_eq!(profile.address_guard(), &den_upstream::Guard::None);
        }
    }

    fn opened(url: &str) -> (Resolved, MediaInfo) {
        let info = MediaInfo {
            container: "matroska",
            duration: 1.0,
            video: crate::probe::VideoCodec::H264,
            codecs: None,
            width: 0,
            height: 0,
            hdr: false,
            hlg: false,
            frame_rate: None,
            dolby_vision: None,
            dolby_vision_record_mismatch: false,
            dolby_vision_recordless: false,
            audio: Vec::new(),
            subtitles: Vec::new(),
            keyframes: vec![0.0],
            closed_gops: true,
            byte_index: Vec::new(),
            video_bytes: None,
        };
        (
            Resolved {
                url: url.into(),
                head: vec![7; 200_000],
                size: Some(1),
                client: source_client(Duration::from_secs(1), Duration::from_secs(1)),
            },
            info,
        )
    }

    #[test]
    fn an_opened_release_is_remembered_briefly_and_boundedly() {
        let mut cache = OpenedCache::default();
        let t0 = Instant::now();
        let (r, info) = opened("https://debrid/a");
        cache.put("a".into(), &r, &info, t0);
        let (hit, _) = cache.get("a", t0 + Duration::from_secs(60)).expect("remembered");
        assert_eq!(hit.url, "https://debrid/a");
        let hash_part = crate::subs::HASH_CHUNK as usize;
        assert_eq!(hit.head.len(), hash_part, "only the subtitle hash's part of the head");
        assert!(cache.get("b", t0).is_none());
        assert!(cache.get("a", t0 + OPENED_TTL).is_none(), "a link that old is fetched again");

        for i in 0..=OPENED_MAX {
            cache.put(format!("r{i}"), &r, &info, t0);
        }
        assert!(cache.get("r0", t0).is_none(), "the oldest gave way");
        assert!(cache.get(&format!("r{OPENED_MAX}"), t0).is_some());
        cache.forget("r1");
        assert!(cache.get("r1", t0).is_none(), "a dead link is forgotten");
    }

    #[test]
    fn probe_metadata_round_trips_without_a_url_or_credential() {
        let (resolved, mut info) = opened("https://secret.example/file?token=private");
        info.duration = 6.0;
        info.keyframes = vec![0.0, 2.5, 5.0];
        info.audio.push(crate::probe::AudioTrack {
            codec: "A_AAC".into(),
            language: Some("eng".into()),
            channels: 2,
            name: None,
            default: true,
            commentary: false,
            bytes: Some(123),
        });
        let key = probe_key(resolved.size, &resolved.head).unwrap();
        let mut cache = ProbeCache::default();
        cache.put(key.clone(), &info);
        let json = cache.to_json();
        let text = String::from_utf8(json.clone()).unwrap();
        assert!(!text.contains("secret.example") && !text.contains("private"));
        let mut restored = ProbeCache::from_json(&json).unwrap();
        let hit = restored.get(&key).unwrap();
        assert_eq!(hit.container, "matroska");
        assert_eq!(hit.keyframes, info.keyframes);
        assert_eq!(hit.audio, info.audio);
        assert!(restored.get("another-size-or-head").is_none());
    }

    #[test]
    fn a_remembered_probe_is_found_by_its_size_only_where_one_file_has_it() {
        let (_, mut info) = opened("https://debrid/sized");
        info.duration = 6.0;
        info.video_bytes = Some(900);
        let mut cache = ProbeCache::default();
        cache.put(probe_key(Some(1000), b"one").unwrap(), &info);
        cache.put(probe_key(Some(10_000), b"other").unwrap(), &info);
        assert_eq!(cache.of_size(1000), Some((6.0, Some(900))));
        assert_eq!(cache.of_size(100), None, "1000 starts with 100: the size is matched whole");
        cache.put(probe_key(Some(1000), b"another file of that size").unwrap(), &info);
        assert_eq!(cache.of_size(1000), None, "two files of one size: neither is taken for it");
    }

    #[test]
    fn probe_metadata_rejects_another_schema_and_requires_a_size() {
        let bytes = br#"{"schema":999,"entries":[]}"#;
        assert!(ProbeCache::from_json(bytes).is_err());
        assert!(probe_key(None, b"head").is_none());
        assert_ne!(probe_key(Some(4), b"head"), probe_key(Some(5), b"head"));
        assert_ne!(probe_key(Some(4), b"head"), probe_key(Some(4), b"changed"));
    }

    #[test]
    fn probe_metadata_accepts_a_long_legitimate_index_inside_its_bounds() {
        let (_, mut info) = opened("https://debrid/large");
        info.duration = 40_000.0;
        info.keyframes = (0..20_000).map(|n| n as f64 * 2.0).collect();
        info.byte_index = info.keyframes.iter().map(|time| (*time, (*time * 1_000_000.0) as u64)).collect();
        let key = probe_key(Some(40_000_000_000), b"large-head").unwrap();
        let mut cache = ProbeCache::default();
        cache.put(key.clone(), &info);
        let json = cache.to_json();
        assert!(json.len() <= PROBE_FILE_MAX_BYTES);
        assert_eq!(ProbeCache::from_json(&json).unwrap().get(&key).unwrap().keyframes.len(), 20_000);
    }

    #[test]
    fn hostile_probe_metadata_is_rejected_at_every_persistent_bound() {
        let (resolved, info) = opened("https://debrid/file");
        let key = probe_key(resolved.size, &resolved.head).unwrap();
        let stored = StoredMediaInfo::from(&info);

        assert!(ProbeCache::from_json(&vec![b' '; PROBE_FILE_MAX_BYTES + 1]).is_err());
        let too_many = StoredProbeFile {
            schema: PROBE_SCHEMA,
            entries: vec![(key.clone(), stored.clone()); PROBE_MAX + 1],
        };
        assert!(ProbeCache::from_json(&serde_json::to_vec(&too_many).unwrap()).is_err());

        let mut oversized_shape = stored.clone();
        oversized_shape.keyframes = vec![0.0; PROBE_KEYFRAMES_MAX + 1];
        let hostile = StoredProbeFile { schema: PROBE_SCHEMA, entries: vec![(key.clone(), oversized_shape)] };
        assert!(ProbeCache::from_json(&serde_json::to_vec(&hostile).unwrap()).is_err());

        let mut oversized_string = stored;
        oversized_string.codecs = Some("x".repeat(PROBE_STRING_MAX + 1));
        let hostile = StoredProbeFile { schema: PROBE_SCHEMA, entries: vec![(key, oversized_string)] };
        assert!(ProbeCache::from_json(&serde_json::to_vec(&hostile).unwrap()).is_err());
    }

    #[test]
    fn an_oversized_probe_file_is_refused_before_it_is_read() {
        let path = std::env::temp_dir().join(format!("den-remux-probe-bound-{}", std::process::id()));
        std::fs::write(&path, vec![0; PROBE_FILE_MAX_BYTES + 1]).unwrap();
        let result = read_bounded(&path, PROBE_FILE_MAX_BYTES);
        let _ = std::fs::remove_file(path);
        assert!(result.is_err());
    }

    #[test]
    fn a_file_that_grows_after_metadata_is_still_bounded() {
        let bytes = vec![b'x'; 129];
        let result = read_bounded_from(std::io::Cursor::new(bytes), 128);
        assert!(result.is_err());
    }

    #[test]
    fn unplayable_startup_preserves_valid_state_and_rejects_oversized_or_corrupt_files() {
        let state = persistence_state();
        let path = state.cfg.scratch_dir.join(UNPLAYABLE_FILE);
        let now = unix_now();
        let valid = vec![UnplayableEntry { key: "release".into(), at: now, why: "unsupported video".into() }];
        std::fs::write(&path, serde_json::to_vec(&valid).unwrap()).unwrap();
        state.load_unplayable();
        assert_eq!(state.unplayable().get("release", now).as_deref(), Some("unsupported video"));

        *state.unplayable() = Unplayable::default();
        std::fs::File::create(&path).unwrap().set_len(UNPLAYABLE_FILE_MAX_BYTES as u64 + 1).unwrap();
        state.load_unplayable();
        assert!(state.unplayable().entries.is_empty());

        std::fs::write(&path, b"not json").unwrap();
        state.load_unplayable();
        assert!(state.unplayable().entries.is_empty());

        let oversized =
            vec![UnplayableEntry { key: "k".repeat(UNPLAYABLE_STRING_MAX + 1), at: now, why: "why".into() }];
        assert!(Unplayable::from_json(&serde_json::to_vec(&oversized).unwrap(), now).is_err());
    }

    #[tokio::test]
    async fn probe_write_bursts_coalesce_behind_a_blocked_first_write() {
        let state = persistence_state();
        let gate = state.block_probe_write();
        let (_, info) = opened("https://debrid/probe");
        state.remember_probe(probe_key(Some(1), b"first").unwrap(), &info);
        tokio::time::timeout(Duration::from_secs(2), gate.wait_entered())
            .await
            .expect("the first probe-cache write did not reach the test gate");

        for size in 2..=200 {
            state.remember_probe(probe_key(Some(size), b"burst").unwrap(), &info);
        }
        assert_eq!(state.persistence_spawn_counts().0, 1, "the burst queued more blocking writers");
        gate.release();
        state.flush_persistence().await;

        let bytes = read_bounded(&state.cfg.scratch_dir.join(PROBE_FILE), PROBE_FILE_MAX_BYTES).unwrap();
        let mut restored = ProbeCache::from_json(&bytes).unwrap();
        assert!(
            restored.get(&probe_key(Some(200), b"burst").unwrap()).is_some(),
            "the newest snapshot was lost"
        );
    }

    #[tokio::test]
    async fn unplayable_write_bursts_coalesce_behind_a_blocked_first_write() {
        let state = persistence_state();
        let gate = state.block_unplayable_write();
        state.remember_unplayable("release-1".into(), "first".into());
        tokio::time::timeout(Duration::from_secs(2), gate.wait_entered())
            .await
            .expect("the first unplayable write did not reach the test gate");

        for n in 2..=200 {
            state.remember_unplayable(format!("release-{n}"), format!("reason-{n}"));
        }
        assert_eq!(state.persistence_spawn_counts().1, 1, "the burst queued more blocking writers");
        gate.release();
        state.flush_persistence().await;

        let bytes =
            read_bounded(&state.cfg.scratch_dir.join(UNPLAYABLE_FILE), UNPLAYABLE_FILE_MAX_BYTES).unwrap();
        let restored = Unplayable::from_json(&bytes, unix_now()).unwrap();
        assert_eq!(restored.get("release-200", unix_now()).as_deref(), Some("reason-200"));
    }

    #[test]
    fn an_unplayable_release_is_remembered_for_a_week_and_boundedly() {
        let mut u = Unplayable::default();
        let t0 = 1_000_000;
        u.put("tt1/11/a.mkv".into(), "video is ap4h".into(), t0);
        assert_eq!(u.get("tt1/11/a.mkv", t0 + UNPLAYABLE_TTL_SECS - 1).as_deref(), Some("video is ap4h"));
        assert!(u.get("tt1/11/a.mkv", t0 + UNPLAYABLE_TTL_SECS).is_none(), "a week on it is tried again");
        assert!(u.get("tt1/12/a.mkv", t0).is_none(), "another size is another release");

        for i in 0..UNPLAYABLE_MAX as u64 {
            u.put(format!("r{i}"), "x".into(), t0 + 1 + i);
        }
        assert_eq!(u.entries.len(), UNPLAYABLE_MAX);
        assert!(u.get("tt1/11/a.mkv", t0 + 2).is_none(), "the oldest gave way");
        assert!(u.get("r0", t0 + 2).is_some());
    }

    #[test]
    fn unplayable_verdicts_survive_a_restart_less_what_expired() {
        let mut u = Unplayable::default();
        u.put("old".into(), "neither".into(), 100);
        u.put("new".into(), "video is ap4h".into(), 100 + UNPLAYABLE_TTL_SECS / 2);
        let back = Unplayable::from_json(&u.to_json(), 100 + UNPLAYABLE_TTL_SECS).expect("reads back");
        assert!(back.get("old", 100 + UNPLAYABLE_TTL_SECS).is_none());
        assert_eq!(back.get("new", 100 + UNPLAYABLE_TTL_SECS).as_deref(), Some("video is ap4h"));
        assert!(Unplayable::from_json(b"not json", 0).is_err());
    }
}
