//! Intro and credits detection for series episodes: Jellyfin Intro Skipper's audio-fingerprint
//! method, on the box, for the shows SkipDB has no times for.
//!
//!   POST /remux/segments/scan {imdb, season, episode, scout?}   X-Den-Segments-Key, or a valid `scout` install
//!        → 202 {status: queued|running|done|none} | 503 {status: busy} | 422 {status: no_install}
//!   GET  /remux/segments/<tt>/<season>/<episode>                X-Den-Segments-Read (`SEGMENTS_READ_REQUIRE_AUTH`)
//!        → 200 {duration, intro, credits, method} | 202 {status: pending} | 404 {status: unknown}
//!        | 401 {status: unauthorized}
//!
//! Which episodes this household asked about, and whether and when they were scanned, is viewing history, so neither
//! a read nor a log line gives it away. A read without the credential is refused before the episode is looked at;
//! every log line here says what happened and roughly what it cost, never which episode, release or file.
//!
//! A scan resolves the episode through the scout install the request brought (held in memory, never stored or
//! logged), else this service's own (`SCOUT_INSTALL_URL`), takes the smallest
//! cached release, and has ffmpeg decode only the two windows it needs — the intro window from the start and the
//! credits window at the end — to 11025 Hz mono PCM on a pipe. An input seek (`-ss` before `-i`) reads just those
//! byte ranges, through the session door (`source`), so the link never reaches ffmpeg's command line. The PCM is
//! fingerprinted as it arrives (rusty-chromaprint, the same algorithm as `fpcalc`), never held whole and never
//! written to disk.
//!
//! Two episodes of a season share their intro and their end credits, so the longest stretch of matching
//! fingerprint points between their windows is the segment in both. Scanning episode N therefore also scans N+1
//! (N−1 where there is no N+1) and stores both. Once a season has a match, the matched points are kept as the
//! season's fingerprint, and every later episode is matched against that alone: one episode, one scan.
//!
//! One scan runs at a time, never while a transcode is running, on a bounded queue with a daily budget.
//!
//! Nor does a scan read an episode while a viewer plays it. A scan's two windows are ~1 GB of the release (all of
//! its bytes there, video included), read as fast as the debrid sends them, and the player reading the same
//! episode over the same link starved beside it (Jordskott S1E3, 2026-10-20: the scan read 1118 MB in 148 s while
//! the TV's connection crawled at ~4 Mbit/s and froze twice). A player reads the release straight from the debrid,
//! so the one sign of a play this process gets is Scout's play redirect (`note_play`); the play is taken to last
//! the release's runtime after its last redirect, plus `PLAY_TAIL`. A Remux session of the episode holds a scan
//! for as long as it lives. A held scan waits in the queue while others run, and runs once the play is over.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use hyper::{Response, StatusCode};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;

use crate::httputil::{self, Body};
use crate::state::{unix_now, AppState};

// ---- matching -------------------------------------------------------------------------------------------------
//
// Thresholds are Intro Skipper's (github.com/intro-skipper/intro-skipper, IntroSkipper/Analyzers/
// ChromaprintAnalyzer.cs, Configuration/PluginConfiguration.cs and Data/ChromaprintConstants.cs, read 2026-10):
//   MaximumFingerprintPointDifferences = 6   two points match when at most 6 of their 32 bits differ
//   MaximumTimeSkip = 3.5 s                   a run survives a gap of non-matching points up to this long
//   InvertedIndexShift = 2                    candidate offsets come from points equal to another's ±2
//   MinimumIntroDuration = 15, MaximumIntroDuration = 120
//   MinimumCreditsDuration = 15; credits at most the window less 1 s ("don't allow perfect matches")
//   a region starting within 5 s of the start snaps to 0 (SelectSharedRegion); an end within EndSnapThreshold
//   (2 s) of the file's end snaps to it (TimeAdjustmentHelper)
//   SampleDuration = 4096 / 11025 / 3 s       one point per a third of a 4096-sample frame at 11025 Hz
// The windows differ by request: the intro window is 25 % of the runtime capped at 6 min (Intro Skipper's cap is
// 10), and the credits window is the last 8 min (its default is 450 s).

/// Seconds of audio per fingerprint point.
pub const POINT_SECS: f64 = 4096.0 / 11025.0 / 3.0;
/// The sample rate the fingerprint is computed at; ffmpeg resamples to it so the fingerprinter does not.
const SAMPLE_RATE: u32 = 11025;
const MAX_BIT_DIFF: u32 = 6;
const MAX_GAP_SECS: f64 = 3.5;
const INDEX_SHIFT: i32 = 2;
const INTRO_MIN_SECS: f64 = 15.0;
const INTRO_MAX_SECS: f64 = 120.0;
/// Once a strict intro match establishes an alignment, follow a differently mixed or fading copy of the same
/// music a little farther. Random 32-bit fingerprints differ in 16 bits on average; an average of 12 across a
/// one-second block is deliberately too loose to discover a match, but selective enough to refine its tail.
const INTRO_TAIL_MAX_SECS: f64 = 12.0;
const INTRO_TAIL_BLOCK_SECS: f64 = 1.0;
const INTRO_TAIL_MAX_AVG_BIT_DIFF: u32 = 12;
const FINGERPRINT_METHOD: &str = "fingerprint-v3";
const CREDITS_MIN_SECS: f64 = 15.0;
const CREDITS_MAX_SECS: f64 = 480.0;
const INTRO_WINDOW_SHARE: f64 = 0.25;
const INTRO_WINDOW_MAX_SECS: f64 = 360.0;
const CREDITS_WINDOW_SECS: f64 = 480.0;
const START_SNAP_SECS: f64 = 5.0;
/// Chromaprint's filters need roughly this much following audio before they emit a point. The final matching
/// point consequently describes audio through this far beyond its timestamp; without restoring that coverage,
/// every detected intro ends a little early (Springfloden S2E6 measured 276.8–297.1 and resumed in its tail).
const FINGERPRINT_END_LAG_SECS: f64 = 2.6;
/// Intro Skipper's 2 s, plus the chromaprint filter lag above: the last points of a window are absent, so a
/// stretch that runs to the end of the file is seen to end that much early.
const END_SNAP_SECS: f64 = 5.0;

/// The longest stretch two fingerprints share: inclusive point indices into each.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shared {
    pub a: (usize, usize),
    pub b: (usize, usize),
}

impl Shared {
    pub fn secs(&self) -> f64 {
        (self.a.1 - self.a.0) as f64 * POINT_SECS
    }
}

/// Each point's last position: Intro Skipper's inverted index, as one sorted run of `(point << 32) | position`
/// with a single entry per point.
fn inverted(fp: &[u32]) -> Vec<u64> {
    let mut index: Vec<u64> = fp.iter().enumerate().map(|(i, &p)| (u64::from(p) << 32) | i as u64).collect();
    // Sorted by point and then position, so the last of a point's entries is its last position.
    index.sort_unstable();
    let mut keep = 0;
    for k in 0..index.len() {
        if index.get(k + 1).is_none_or(|next| next >> 32 != index[k] >> 32) {
            index[keep] = index[k];
            keep += 1;
        }
    }
    index.truncate(keep);
    index
}

/// The position of `point` in an `inverted` index.
fn position(index: &[u64], point: u32) -> Option<usize> {
    let at = index.partition_point(|&e| e < u64::from(point) << 32);
    index.get(at).filter(|&&e| e >> 32 == u64::from(point)).map(|&e| (e & 0xffff_ffff) as usize)
}

/// Every alignment (position in `b` minus position in `a`) at which a point of `a` meets a point of `b` within
/// `INDEX_SHIFT` of it, sorted and without repeats.
fn candidate_shifts(a: &[u32], b: &[u32]) -> Vec<isize> {
    let (ia, ib) = (inverted(a), inverted(b));
    let mut shifts: Vec<isize> = Vec::new();
    for &e in &ia {
        let (point, pa) = ((e >> 32) as u32, (e & 0xffff_ffff) as usize);
        for d in -INDEX_SHIFT..=INDEX_SHIFT {
            if let Some(pb) = position(&ib, point.wrapping_add_signed(d)) {
                shifts.push(pb as isize - pa as isize);
            }
        }
    }
    shifts.sort_unstable();
    shifts.dedup();
    shifts
}

/// The longest run of matching points between `a` and `b` at least `min_secs` long, over every alignment an
/// (almost) identical point suggests — an inverted index on the hashes, not every offset.
pub fn longest_shared(a: &[u32], b: &[u32], min_secs: f64) -> Option<Shared> {
    let mut best: Option<Shared> = None;
    for shift in candidate_shifts(a, b) {
        if let Some((s, e)) = contiguous(a, b, shift, min_secs) {
            if best.is_none_or(|b| e - s > b.a.1 - b.a.0) {
                let at = |i: usize| (i as isize + shift) as usize;
                best = Some(Shared { a: (s, e), b: (at(s), at(e)) });
            }
        }
    }
    best
}

/// The longest run in `a` (inclusive indices) whose points match `b`'s `shift` further on, tolerating gaps up to
/// `MAX_GAP_SECS`, if it is at least `min_secs` long. Intro Skipper's `FindContiguous`.
fn contiguous(a: &[u32], b: &[u32], shift: isize, min_secs: f64) -> Option<(usize, usize)> {
    type Run = Option<(usize, usize)>;
    let lo = (-shift).max(0) as usize;
    let hi = (a.len() as isize).min(b.len() as isize - shift).max(0) as usize;
    if lo >= hi {
        return None;
    }
    let longer = |x: Run, y: Run| match (x, y) {
        (Some(x), Some(y)) if y.1 - y.0 > x.1 - x.0 => Some(y),
        (None, y) => y,
        (x, _) => x,
    };
    let (mut best, mut run): (Run, Run) = (None, None);
    let aligned = &b[(lo as isize + shift) as usize..];
    for (k, (x, y)) in a[lo..hi].iter().zip(aligned).enumerate() {
        let i = lo + k;
        if (x ^ y).count_ones() > MAX_BIT_DIFF {
            continue;
        }
        run = match run {
            Some((s, e)) if (i - e) as f64 * POINT_SECS <= MAX_GAP_SECS => Some((s, i)),
            _ => {
                best = longer(best, run);
                Some((i, i))
            }
        };
    }
    longer(best, run).filter(|(s, e)| (e - s) as f64 * POINT_SECS >= min_secs)
}

/// Extend the end of an already established intro match along exactly the same alignment. This deliberately
/// cannot find a match of its own: it only recovers the tail where a fade, voice-over or mastering difference
/// makes corresponding Chromaprint points slightly less alike than the strict discovery threshold permits.
fn refine_intro_tail(a: &[u32], b: &[u32], mut shared: Shared) -> Shared {
    let block = (INTRO_TAIL_BLOCK_SECS / POINT_SECS).ceil() as usize;
    let max_points = (INTRO_TAIL_MAX_SECS / POINT_SECS).floor() as usize;
    let available = (a.len() - shared.a.1 - 1).min(b.len() - shared.b.1 - 1).min(max_points);
    let mut extended = 0;

    while extended + block <= available {
        let a_start = shared.a.1 + 1 + extended;
        let b_start = shared.b.1 + 1 + extended;
        let difference: u32 = a[a_start..a_start + block]
            .iter()
            .zip(&b[b_start..b_start + block])
            .map(|(x, y)| (x ^ y).count_ones())
            .sum();
        if difference > INTRO_TAIL_MAX_AVG_BIT_DIFF * block as u32 {
            break;
        }
        extended += block;
    }

    shared.a.1 += extended;
    shared.b.1 += extended;
    shared
}

/// A segment in seconds into the file.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Span {
    pub start: f64,
    pub end: f64,
}

/// What one episode's two windows fingerprinted to.
#[derive(Clone, Debug, Default)]
pub struct Prints {
    pub duration: f64,
    pub intro: Vec<u32>,
    pub credits: Vec<u32>,
    /// Where the credits window starts in the file.
    pub credits_start: f64,
}

/// The intro window's length: a quarter of the runtime, at most 6 min.
pub fn intro_window(duration: f64) -> f64 {
    (duration * INTRO_WINDOW_SHARE).min(INTRO_WINDOW_MAX_SECS)
}

/// Where the credits window starts: 8 min before the end, never inside the intro window (a short file).
pub fn credits_start(duration: f64) -> f64 {
    (duration - CREDITS_WINDOW_SECS).max(intro_window(duration))
}

fn round3(x: f64) -> f64 {
    (x * 1000.0).round() / 1000.0
}

fn intro_span((s, e): (usize, usize)) -> Span {
    let start = s as f64 * POINT_SECS;
    Span {
        start: if start <= START_SNAP_SECS { 0.0 } else { round3(start) },
        end: round3(e as f64 * POINT_SECS + FINGERPRINT_END_LAG_SECS),
    }
}

fn credits_span(p: &Prints, (s, e): (usize, usize)) -> Span {
    let end = p.credits_start + e as f64 * POINT_SECS + FINGERPRINT_END_LAG_SECS;
    Span {
        start: round3(p.credits_start + s as f64 * POINT_SECS),
        end: if end >= p.duration - END_SNAP_SECS { round3(p.duration) } else { round3(end) },
    }
}

/// The intro two episodes share.
fn pair_intro(a: &Prints, b: &Prints) -> Option<Shared> {
    longest_shared(&a.intro, &b.intro, INTRO_MIN_SECS)
        .map(|s| refine_intro_tail(&a.intro, &b.intro, s))
        .filter(|s| s.secs() <= INTRO_MAX_SECS)
}

/// The longest credits a window of this episode can hold: under the whole window, as Intro Skipper allows.
fn credits_max(p: &Prints) -> f64 {
    CREDITS_MAX_SECS.min(p.duration - p.credits_start - 1.0)
}

/// The credits two episodes share.
fn pair_credits(a: &Prints, b: &Prints) -> Option<Shared> {
    let max = credits_max(a).min(credits_max(b));
    longest_shared(&a.credits, &b.credits, CREDITS_MIN_SECS).filter(|s| s.secs() <= max)
}

/// The intro an episode shares with its season's kept fingerprint.
fn intro_alone(p: &Prints, kept: &[u32]) -> Option<Span> {
    longest_shared(&p.intro, kept, INTRO_MIN_SECS)
        .map(|s| refine_intro_tail(&p.intro, kept, s))
        .filter(|s| s.secs() <= INTRO_MAX_SECS)
        .map(|s| intro_span(s.a))
}

/// The credits an episode shares with its season's kept fingerprint.
fn credits_alone(p: &Prints, kept: &[u32]) -> Option<Span> {
    longest_shared(&p.credits, kept, CREDITS_MIN_SECS)
        .filter(|s| s.secs() <= credits_max(p))
        .map(|s| credits_span(p, s.a))
}

/// What a scan found for one episode.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Found {
    pub intro: Option<Span>,
    pub credits: Option<Span>,
}

/// A season's kept fingerprints: the points of the intro and the credits a pair of its episodes shared.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Season {
    pub intro: Option<Vec<u32>>,
    pub credits: Option<Vec<u32>>,
    /// Missing on caches written before tail refinement; those truncated intro fingerprints must be rebuilt.
    #[serde(default)]
    pub intro_method: String,
}

/// Match `a` (and `b`, the sibling scanned beside it, if any) against the season's fingerprints, or against each
/// other where the season has none yet; a new pair match becomes the season's. Returns what each episode got.
pub fn match_episodes(season: &mut Season, a: &Prints, b: Option<&Prints>) -> (Found, Found) {
    let (mut fa, mut fb) = (Found::default(), Found::default());
    match season.intro.as_deref() {
        Some(kept) => {
            fa.intro = intro_alone(a, kept);
            fb.intro = b.and_then(|b| intro_alone(b, kept));
        }
        None => {
            if let Some(s) = b.and_then(|b| pair_intro(a, b)) {
                fa.intro = Some(intro_span(s.a));
                fb.intro = Some(intro_span(s.b));
                season.intro = Some(a.intro[s.a.0..=s.a.1].to_vec());
                season.intro_method = FINGERPRINT_METHOD.into();
            }
        }
    }
    match season.credits.as_deref() {
        Some(kept) => {
            fa.credits = credits_alone(a, kept);
            fb.credits = b.and_then(|b| credits_alone(b, kept));
        }
        None => {
            if let Some((b, s)) = b.and_then(|b| pair_credits(a, b).map(|s| (b, s))) {
                fa.credits = Some(credits_span(a, s.a));
                fb.credits = Some(credits_span(b, s.b));
                season.credits = Some(a.credits[s.a.0..=s.a.1].to_vec());
            }
        }
    }
    (fa, fb)
}

// ---- storage --------------------------------------------------------------------------------------------------

/// One episode's stored result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Stored {
    pub imdb: String,
    pub season: u32,
    pub episode: u32,
    pub duration: f64,
    pub intro: Option<Span>,
    pub credits: Option<Span>,
    pub method: String,
    pub scanned_at: u64,
}

fn upgrade_stored(stored: &mut Stored) {
    if stored.method != "fingerprint" {
        return;
    }
    let duration = stored.duration;
    let restore = |span: &mut Option<Span>| {
        if let Some(span) = span {
            span.end = round3((span.end + FINGERPRINT_END_LAG_SECS).min(duration));
        }
    };
    restore(&mut stored.intro);
    restore(&mut stored.credits);
    stored.method = "fingerprint-v2".into();
}

fn current(stored: &Stored) -> bool {
    stored.method == FINGERPRINT_METHOD
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Episode {
    pub imdb: String,
    pub season: u32,
    pub episode: u32,
}

impl Episode {
    fn id(&self) -> String {
        crate::scout::title_id(&self.imdb, Some((self.season, self.episode)))
    }

    fn next(&self, episode: u32) -> Episode {
        Episode { episode, ..self.clone() }
    }
}

/// `SCRATCH_DIR/segments`: a JSON file per episode and one per season. Not an `s-*` directory, so the start-up
/// sweep leaves it alone.
fn dir(scratch: &Path) -> PathBuf {
    scratch.join("segments")
}

fn episode_path(scratch: &Path, ep: &Episode) -> PathBuf {
    dir(scratch).join(format!("{}-{}-{}.json", ep.imdb, ep.season, ep.episode))
}

fn season_path(scratch: &Path, ep: &Episode) -> PathBuf {
    dir(scratch).join(format!("{}-{}.season.json", ep.imdb, ep.season))
}

async fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Option<T> {
    let bytes = tokio::fs::read(path).await.ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Written whole through a rename, so a reader never sees half a file.
async fn write_json<T: Serialize>(path: &Path, value: &T) {
    let tmp = path.with_extension("json.tmp");
    let json = serde_json::to_vec(value).expect("a result serialises");
    let written = async {
        tokio::fs::create_dir_all(path.parent().expect("a file in the segments directory")).await?;
        tokio::fs::write(&tmp, json).await?;
        tokio::fs::rename(&tmp, path).await
    };
    if let Err(e) = written.await {
        // The path names the episode; the error's kind is enough to act on.
        crate::log_limited("segments_write", || {
            logged(format!("segments: event=write outcome=failed reason={:?}", e.kind()))
        });
    }
}

pub async fn stored(scratch: &Path, ep: &Episode) -> Option<Stored> {
    let mut stored: Stored = read_json(&episode_path(scratch, ep)).await?;
    // v1 wrote the timestamp of Chromaprint's final emitted point as the end. Its filters need another ~2.6 s
    // of audio to emit that point, so every boundary was correspondingly early. Upgrade in memory so existing
    // scans improve immediately after rollout; v2 results already include the restored coverage.
    upgrade_stored(&mut stored);
    Some(stored)
}

// ---- queue ----------------------------------------------------------------------------------------------------

/// Episodes waiting at most; past it a request is answered `busy`.
const QUEUE_MAX: usize = 32;
/// One episode's fingerprinting (list, resolve, probe, both windows) at most.
const SCAN_TIMEOUT: Duration = Duration::from_secs(180);
/// How often a scan waiting for a transcode to finish looks again.
const TRANSCODE_WAIT: Duration = Duration::from_secs(5);
/// How long past its runtime a play is still taken to be reading: pauses, rewinds and the start-up nothing shows.
const PLAY_TAIL: Duration = Duration::from_secs(10 * 60);
/// How often a scan held by a live Remux session of its episode looks again.
const SESSION_WAIT: Duration = Duration::from_secs(60);
/// Plays older than this are forgotten: past any runtime and its tail.
const PLAY_MEMORY: Duration = Duration::from_secs(6 * 60 * 60);

/// Why a scan is put off: a viewer is playing `playing`, the episode itself or the sibling it would read.
#[derive(Clone, Debug, PartialEq)]
pub struct Hold {
    pub playing: Episode,
    /// That episode's runtime: its play ends this long (plus `PLAY_TAIL`) after its last play request.
    pub runtime: Duration,
    /// Not before this, whatever the plays say; how a scan held by a live Remux session looks again.
    pub not_before: tokio::time::Instant,
}

/// A scan put off by a play.
struct Held {
    ep: Episode,
    hold: Hold,
}

#[derive(Default)]
struct Inner {
    queue: VecDeque<Episode>,
    /// Scans put off while what they would read is played.
    held: Vec<Held>,
    /// When a viewer last started each episode playing (Scout's play redirect).
    plays: HashMap<Episode, tokio::time::Instant>,
    /// The scout install a queued episode was asked with, where the request named one. Memory only: an install is
    /// a credential, so it is never written to a result or a log.
    installs: HashMap<Episode, String>,
    running: HashSet<Episode>,
    /// The UTC day `used` counts, and the episodes fingerprinted on it.
    day: u64,
    used: u32,
}

impl Inner {
    fn is_held(&self, ep: &Episode) -> bool {
        self.held.iter().any(|h| &h.ep == ep)
    }

    /// When the last play of `ep` stops reading, if it took `runtime`.
    fn play_ends(&self, ep: &Episode, runtime: Duration) -> Option<tokio::time::Instant> {
        self.plays.get(ep).map(|at| *at + runtime + PLAY_TAIL)
    }

    /// When a held scan may run.
    fn ready_at(&self, hold: &Hold) -> tokio::time::Instant {
        let ends = self.play_ends(&hold.playing, hold.runtime);
        ends.map_or(hold.not_before, |ends| ends.max(hold.not_before))
    }
}

/// The scan queue: one worker takes from it, requests add to it.
#[derive(Default)]
pub struct Segments {
    inner: Mutex<Inner>,
    wake: tokio::sync::Notify,
}

/// Where an episode stands in memory.
#[derive(Debug, PartialEq, Eq)]
pub enum Pending {
    Queued,
    Running,
}

impl Segments {
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn pending(&self, ep: &Episode) -> Option<Pending> {
        let inner = self.lock();
        if inner.running.contains(ep) {
            Some(Pending::Running)
        } else if inner.queue.contains(ep) || inner.is_held(ep) {
            Some(Pending::Queued)
        } else {
            None
        }
    }

    /// Queue `ep` unless it is already waiting or running; `None` when the queue is full or today's budget spent.
    /// `install` is the scout install to resolve it through; an episode already waiting keeps the one it has.
    pub fn enqueue(&self, ep: Episode, cap: u32, install: Option<String>) -> Option<Pending> {
        let mut inner = self.lock();
        if inner.running.contains(&ep) {
            return Some(Pending::Running);
        }
        if inner.queue.contains(&ep) || inner.is_held(&ep) {
            return Some(Pending::Queued);
        }
        let today = unix_now() / 86_400;
        let spent = inner.day == today && inner.used >= cap;
        if inner.queue.len() + inner.held.len() >= QUEUE_MAX || spent {
            return None;
        }
        if let Some(install) = install {
            inner.installs.insert(ep.clone(), install);
        }
        inner.queue.push_back(ep);
        drop(inner);
        self.wake.notify_one();
        Some(Pending::Queued)
    }

    /// One unit of today's budget, if any is left.
    fn spend(&self, cap: u32) -> bool {
        let mut inner = self.lock();
        let today = unix_now() / 86_400;
        if inner.day != today {
            inner.day = today;
            inner.used = 0;
        }
        if inner.used >= cap {
            // Nothing queued can run today: let those requests come again tomorrow.
            inner.queue.clear();
            inner.held.clear();
            inner.installs.clear();
            return false;
        }
        inner.used += 1;
        true
    }

    /// Give back the unit `spend` took for a scan that was put off before it read anything.
    fn refund(&self) {
        let mut inner = self.lock();
        inner.used = inner.used.saturating_sub(1);
    }

    /// A viewer has started `imdb` S`season`E`episode` playing (Scout's play redirect for it).
    pub fn note_play(&self, imdb: &str, season: u32, episode: u32) {
        let now = tokio::time::Instant::now();
        let mut inner = self.lock();
        inner.plays.retain(|_, at| now.saturating_duration_since(*at) < PLAY_MEMORY);
        inner.plays.insert(Episode { imdb: imdb.to_string(), season, episode }, now);
    }

    /// Why `ep`, which runs `runtime`, may not be read now by a play noted here; `None` when it may.
    fn play_hold(&self, ep: &Episode, runtime: Duration) -> Option<Hold> {
        let now = tokio::time::Instant::now();
        let ends = self.lock().play_ends(ep, runtime)?;
        (ends > now).then(|| Hold { playing: ep.clone(), runtime, not_before: now })
    }

    /// Put `ep` off until `hold` is over; it keeps the install it was asked with.
    fn defer(&self, ep: Episode, install: Option<String>, hold: Hold) {
        let mut inner = self.lock();
        inner.running.remove(&ep);
        if let Some(install) = install {
            inner.installs.insert(ep.clone(), install);
        }
        inner.held.push(Held { ep, hold });
        drop(inner);
        self.wake.notify_one();
    }

    /// The next scan to run: a held one whose play is over, else the oldest queued; waits for either.
    async fn next(&self) -> (Episode, Option<String>) {
        loop {
            let wait = {
                let mut inner = self.lock();
                let now = tokio::time::Instant::now();
                let ready = inner.held.iter().position(|h| inner.ready_at(&h.hold) <= now);
                let ep = match ready {
                    Some(i) => Some(inner.held.remove(i).ep),
                    None => inner.queue.pop_front(),
                };
                if let Some(ep) = ep {
                    inner.running.insert(ep.clone());
                    let install = inner.installs.remove(&ep);
                    return (ep, install);
                }
                inner.held.iter().map(|h| inner.ready_at(&h.hold)).min()
            };
            match wait {
                Some(at) => {
                    tokio::select! {
                        _ = self.wake.notified() => {}
                        _ = tokio::time::sleep_until(at) => {}
                    }
                }
                None => self.wake.notified().await,
            }
        }
    }

    #[cfg(test)]
    pub fn held_for_test(&self) -> Vec<(Episode, Hold)> {
        self.lock().held.iter().map(|h| (h.ep.clone(), h.hold.clone())).collect()
    }

    /// The play of `ep` is over: as if its last play request were long past.
    #[cfg(test)]
    pub fn end_play_for_test(&self, ep: &Episode) {
        self.lock().plays.remove(ep);
        self.wake.notify_one();
    }

    #[cfg(test)]
    pub async fn take_for_test(&self) -> (Episode, Option<String>) {
        self.next().await
    }

    fn hold(&self, ep: &Episode) {
        self.lock().running.insert(ep.clone());
    }

    fn release(&self, ep: &Episode) {
        self.lock().running.remove(ep);
    }
}

/// Runs scans one at a time, for the life of the process. Idle it waits on the queue and does nothing.
pub async fn worker(st: Arc<AppState>) {
    loop {
        let (ep, install) = st.segments.next().await;
        // A transcode is the box's heaviest work and a viewer is waiting on it; a scan can wait.
        while st.transcodes.load(Relaxed) > 0 {
            tokio::time::sleep(TRANSCODE_WAIT).await;
        }
        let base = install.clone().or_else(|| st.cfg.scout_install_url.clone());
        match scan(&st, &ep, base).await {
            Some(hold) => {
                // Neither episode, nor how long the play has left (the played episode's runtime).
                log("segments: event=scan outcome=held reason=playing".into());
                st.segments.defer(ep, install, hold);
            }
            None => st.segments.release(&ep),
        }
    }
}

/// A live Remux session of `ep`: the scan looks again in `SESSION_WAIT`. Checked before anything is asked of Scout:
/// listing and opening a release for a scan that is then put off resolved a play link and read the release's head
/// from the debrid every `SESSION_WAIT` for as long as the episode played.
fn in_session(st: &AppState, ep: &Episode) -> Option<Hold> {
    let id = ep.id();
    let runtime = st.sessions().values().find(|s| s.imdb == id).map(|s| s.info.duration)?;
    let not_before = tokio::time::Instant::now() + SESSION_WAIT;
    Some(Hold { playing: ep.clone(), runtime: Duration::from_secs_f64(runtime.max(0.0)), not_before })
}

/// Why `ep`, which runs `runtime` seconds, may not be read now: a viewer's play of it, or a live Remux session.
fn playing(st: &AppState, ep: &Episode, runtime: f64) -> Option<Hold> {
    in_session(st, ep).or_else(|| st.segments.play_hold(ep, Duration::from_secs_f64(runtime)))
}

// ---- a scan ---------------------------------------------------------------------------------------------------

/// Why an episode was not fingerprinted.
enum Failure {
    /// Scout lists no cached release of it: maybe there is no such episode.
    NoRelease,
    /// Today's budget is spent.
    Budget,
    /// A viewer is playing it: nothing was read past the release's head.
    Held(Hold),
    /// One of a fixed set of reasons, for the log: a free-form error (scout's, ffmpeg's) can name the title, the
    /// release or a URL.
    Failed(&'static str),
}

/// What one episode's fingerprinting cost, for its log line.
struct Cost {
    bytes: u64,
    wall: Duration,
}

/// Scan `ep` and its sibling through the scout install `base`, which is never logged. `Some` when it was put off
/// because a viewer is playing one of the two.
async fn scan(st: &Arc<AppState>, ep: &Episode, base: Option<String>) -> Option<Hold> {
    let scratch = &st.cfg.scratch_dir;
    if stored(scratch, ep).await.as_ref().is_some_and(current) {
        return None;
    }
    let Some(base) = base else {
        log("segments: event=scan outcome=failed reason=no_install".into());
        return None;
    };
    let base = base.as_str();
    let mut season: Season = read_json(&season_path(scratch, ep)).await.unwrap_or_default();
    if season.intro_method != FINGERPRINT_METHOD {
        season.intro = None;
        season.intro_method.clear();
    }
    let (a, cost_a) = match fingerprint_logged(st, ep, base).await {
        Ok(got) => got,
        Err(Failure::Held(hold)) => return Some(hold),
        Err(_) => return None,
    };
    // A sibling is needed only for what the season has no fingerprint of yet. One being played is passed over for
    // the other; when that leaves none, the scan waits for the play to end rather than store what one episode
    // alone shows.
    let mut b: Option<(Episode, Prints, Cost)> = None;
    let mut sibling_held = None;
    if season.intro.is_none() || season.credits.is_none() {
        for n in [ep.episode + 1, ep.episode - 1] {
            if n == 0 {
                continue;
            }
            let sib = ep.next(n);
            st.segments.hold(&sib);
            let got = fingerprint_logged(st, &sib, base).await;
            st.segments.release(&sib);
            match got {
                Ok((p, c)) => {
                    b = Some((sib.clone(), p, c));
                    break;
                }
                Err(Failure::Held(hold)) => sibling_held = Some(hold),
                Err(Failure::NoRelease) => {}
                Err(_) => break,
            }
        }
    }
    if b.is_none() {
        if let Some(hold) = sibling_held {
            return Some(hold);
        }
    }
    let before = season.clone();
    let (fa, fb) = match_episodes(&mut season, &a, b.as_ref().map(|(_, p, _)| p));
    if season != before {
        write_json(&season_path(scratch, ep), &season).await;
    }
    save(st, ep, &a, fa, &cost_a).await;
    if let Some((sib, p, c)) = &b {
        st.segments.hold(sib);
        save(st, sib, p, fb, c).await;
        st.segments.release(sib);
    }
    None
}

/// Fingerprint `ep`; a failure is logged. A hold is not a failure: the worker logs it.
async fn fingerprint_logged(st: &Arc<AppState>, ep: &Episode, base: &str) -> Result<(Prints, Cost), Failure> {
    let started = Instant::now();
    let got = match tokio::time::timeout(SCAN_TIMEOUT, fingerprint(st, ep, base)).await {
        Ok(got) => got,
        Err(_) => Err(Failure::Failed("timeout")),
    };
    if let Err(f) = &got {
        let reason = match f {
            Failure::Held(_) => return got,
            Failure::NoRelease => "no_release",
            Failure::Budget => "budget",
            Failure::Failed(reason) => reason,
        };
        log(format!(
            "segments: event=scan outcome=failed reason={reason} wall={}",
            wall_bucket(started.elapsed())
        ));
    }
    got
}

/// One segment log line, to stderr. Every line here is built from fixed words and coarse buckets only — no episode,
/// release, file, time inside the episode or upstream error text, whatever `LOG_IDENTITY` says: which episodes a
/// household scans is its viewing history, and the scan needs only its outcome and cost on record.
fn log(line: String) {
    eprintln!("{}", logged(line));
}

/// `line`, noted for the tests that read what this module logs.
fn logged(line: String) -> String {
    #[cfg(test)]
    tests::LOGGED.with(|l| l.borrow_mut().push(line.clone()));
    line
}

/// Bytes read, to the nearest bucket: enough to see what a scan costs the debrid, not which release it read.
fn read_bucket(bytes: u64) -> &'static str {
    match bytes / 1_000_000 {
        0..100 => "<100MB",
        100..500 => "<500MB",
        500..1000 => "<1GB",
        1000..2000 => "<2GB",
        _ => ">=2GB",
    }
}

/// Wall time, to the nearest bucket.
fn wall_bucket(wall: Duration) -> &'static str {
    match wall.as_secs() {
        0..10 => "<10s",
        10..30 => "<30s",
        30..60 => "<60s",
        60..120 => "<120s",
        _ => ">=120s",
    }
}

/// Store what was found for `ep` — merged into an earlier result, a found segment never replaced by none — and log
/// its line.
async fn save(st: &AppState, ep: &Episode, p: &Prints, found: Found, cost: &Cost) {
    let scratch = &st.cfg.scratch_dir;
    let old = stored(scratch, ep).await;
    let old_current = old.as_ref().filter(|o| current(o));
    let result = Stored {
        imdb: ep.imdb.clone(),
        season: ep.season,
        episode: ep.episode,
        duration: round3(p.duration),
        intro: found.intro.or(old_current.and_then(|o| o.intro)),
        credits: found.credits.or(old_current.and_then(|o| o.credits)),
        method: FINGERPRINT_METHOD.into(),
        scanned_at: unix_now(),
    };
    if old.as_ref().is_none_or(|o| !current(o) || o.intro != result.intro || o.credits != result.credits) {
        write_json(&episode_path(scratch, ep), &result).await;
    }
    let found = |s: Option<Span>| if s.is_some() { "found" } else { "none" };
    log(format!(
        "segments: event=scan outcome=done intro={} credits={} read={} wall={}",
        found(result.intro),
        found(result.credits),
        read_bucket(cost.bytes),
        wall_bucket(cost.wall),
    ));
}

/// The releases to read, cheapest first: cached, in a container the probe opens with an index of its own — Matroska or
/// MP4, not an MPEG-TS or AVI — not 3D; anything up to 1080p before a 4K copy, then by size.
fn cheapest(list: &[crate::scout::Stream]) -> Vec<&crate::scout::Stream> {
    let mut out: Vec<_> = list
        .iter()
        .filter(|s| {
            s.attributes.cached == Some(true)
                && crate::scout::left_out_by_name(s).is_none()
                && !crate::scout::grid_by_name(s)
                && !s.attributes.three_d
        })
        .collect();
    let uhd = |s: &crate::scout::Stream| {
        s.attributes.resolution.as_deref().is_some_and(|r| {
            let r = r.to_ascii_lowercase();
            r.contains("2160") || r.contains("4k")
        })
    };
    out.sort_by_key(|s| (uhd(s), s.attributes.size_bytes.unwrap_or(u64::MAX)));
    out
}

/// How many releases one episode's fingerprinting may open before giving up.
const OPEN_MAX: usize = 3;

async fn fingerprint(st: &Arc<AppState>, ep: &Episode, base: &str) -> Result<(Prints, Cost), Failure> {
    let started = Instant::now();
    if let Some(hold) = in_session(st, ep) {
        return Err(Failure::Held(hold));
    }
    let src = crate::scout::ScoutSource { base: base.to_string(), key: st.cfg.scout_key.clone() };
    let list = crate::scout::list(st.scout_via(), &src, &ep.id(), None, false, false, false)
        .await
        .map_err(|_| Failure::Failed("scout"))?;
    let picks = cheapest(&list);
    if picks.is_empty() {
        return Err(Failure::NoRelease);
    }
    if !st.segments.spend(st.cfg.segments_daily_cap) {
        return Err(Failure::Budget);
    }
    // The last release's reason, as the log said before; the text of the error is not kept (see `Failure`).
    let mut reason = "open";
    for s in picks.into_iter().take(OPEN_MAX) {
        let opened = open(st, &src, s).await;
        let (resolved, duration, size) = match opened {
            Ok(o) => o,
            Err(_) => {
                reason = "open";
                continue;
            }
        };
        // Checked once the runtime is known, which the play's length is taken from: before either window is read.
        if let Some(hold) = playing(st, ep, duration) {
            st.segments.refund();
            return Err(Failure::Held(hold));
        }
        let door = st.doors.open(resolved.client.clone(), &resolved.url, &resolved.head, size);
        let Some(input) = st.doors.url(&door) else {
            return Err(Failure::Failed("no_door"));
        };
        let start = credits_start(duration);
        let windows = async {
            let intro = decode(&st.cfg.ffmpeg, &input, 0.0, intro_window(duration)).await?;
            Ok::<_, String>((intro, decode(&st.cfg.ffmpeg, &input, start, duration - start).await?))
        };
        let (intro, credits) = match windows.await {
            Ok(w) => w,
            Err(_) => {
                reason = "decode";
                continue;
            }
        };
        let cost = Cost { bytes: resolved.head.len() as u64 + door.bytes_read(), wall: started.elapsed() };
        return Ok((Prints { duration, intro, credits, credits_start: start }, cost));
    }
    Err(Failure::Failed(reason))
}

/// Follow a release's play URL and learn its duration, from the probe cache when a session already probed it.
async fn open(
    st: &Arc<AppState>,
    src: &crate::scout::ScoutSource,
    s: &crate::scout::Stream,
) -> Result<(crate::scout::Resolved, f64, u64), String> {
    let play = crate::config::local(&s.url, &st.cfg.origin_aliases);
    let r = crate::scout::resolve(st.scout_via(), &play, src, st.source_guard).await?;
    let size = r.size.ok_or("the release has no size")?;
    let key = crate::state::probe_key(r.size, &r.head);
    let info = match key.as_deref().and_then(|k| st.probe(k)) {
        Some(info) => info,
        None => {
            let source = crate::probe::Source::Http { client: &r.client, url: &r.url, size: r.size };
            let info = crate::probe::probe(&source, &r.head).await.map_err(|e| e.to_string())?;
            if let Some(k) = key {
                st.remember_probe(k, &info);
            }
            info
        }
    };
    if info.audio.is_empty() {
        return Err("no audio track".into());
    }
    if !(info.duration.is_finite() && info.duration > 0.0) {
        return Err("no duration".into());
    }
    Ok((r, info.duration, size))
}

/// Most of ffmpeg's stderr kept, for the reason a failed run gives.
const STDERR_TAIL: usize = 2048;
/// PCM read from ffmpeg at a time: 16 k samples, about 1.5 s of audio.
const READ_CHUNK: usize = 32 * 1024;

/// The ffmpeg arguments for one window: an input seek to `start` (only the byte ranges from there are read), the
/// first audio stream alone, `len` seconds of it as 11025 Hz mono s16le on stdout. One decoder thread.
pub fn decode_args(input: &str, start: f64, len: f64) -> Vec<String> {
    let mut args: Vec<String> =
        ["-nostdin", "-hide_banner", "-loglevel", "error", "-threads", "1"].map(String::from).to_vec();
    if start > 0.0 {
        args.extend(["-ss".into(), format!("{start:.3}")]);
    }
    args.extend(["-i".into(), input.into(), "-t".into(), format!("{len:.3}")]);
    args.extend(
        [
            "-map",
            "0:a:0",
            "-vn",
            "-sn",
            "-dn",
            "-ac",
            "1",
            "-ar",
            "11025",
            "-c:a",
            "pcm_s16le",
            "-f",
            "s16le",
        ]
        .map(String::from),
    );
    args.push("pipe:1".into());
    args
}

/// Decode one window and fingerprint it as the PCM arrives. The process runs at the lowest CPU priority in its own
/// group, and is killed if this future is dropped (a timeout).
async fn decode(ffmpeg: &str, input: &str, start: f64, len: f64) -> Result<Vec<u32>, String> {
    use rusty_chromaprint::{Configuration, Fingerprinter};
    let mut cmd = tokio::process::Command::new(ffmpeg);
    cmd.args(decode_args(input, start, len))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    {
        cmd.process_group(0);
        // SAFETY: setpriority is async-signal-safe, and nothing else runs between fork and exec.
        unsafe {
            cmd.pre_exec(|| {
                libc::setpriority(libc::PRIO_PROCESS, 0, 19);
                Ok(())
            });
        }
    }
    let mut child = cmd.spawn().map_err(|e| format!("ffmpeg: {e}"))?;
    let pid = child.id().unwrap_or(0);
    crate::job::register_group(pid);
    struct Registered {
        pid: Option<u32>,
        stderr: Option<tokio::task::AbortHandle>,
    }
    impl Registered {
        fn finish_group(&mut self) {
            let Some(pid) = self.pid.take() else { return };
            den_process::kill_group(pid);
            crate::job::unregister_group(pid);
        }
    }
    impl Drop for Registered {
        fn drop(&mut self) {
            // `kill_on_drop` reaches only ffmpeg itself. The process-group signal also reaches any
            // helper it forked, and aborting the bounded tail reader prevents an escaped descendant
            // that inherited stderr from pinning a task after cancellation.
            self.finish_group();
            if let Some(stderr) = self.stderr.take() {
                stderr.abort();
            }
        }
    }
    let mut registered = Registered { pid: Some(pid), stderr: None };
    let mut stderr = child.stderr.take().map(|mut pipe| {
        tokio::spawn(async move {
            let mut tail = Vec::new();
            let mut buf = [0u8; 1024];
            while let Ok(n) = pipe.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                tail.extend_from_slice(&buf[..n]);
                if tail.len() > STDERR_TAIL {
                    tail.drain(..tail.len() - STDERR_TAIL);
                }
            }
            String::from_utf8_lossy(&tail).into_owned()
        })
    });
    registered.stderr = stderr.as_ref().map(tokio::task::JoinHandle::abort_handle);
    // The fingerprinter lives on a blocking thread, off the one runtime thread, fed a few chunks at a time: a slow
    // fingerprint holds ffmpeg back through the pipe rather than PCM piling up in memory.
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<i16>>(4);
    let printer = tokio::task::spawn_blocking(move || {
        let mut fp = Fingerprinter::new(&Configuration::preset_test2());
        fp.start(SAMPLE_RATE, 1).map_err(|e| format!("fingerprinter: {e}"))?;
        while let Some(samples) = rx.blocking_recv() {
            fp.consume(&samples);
        }
        fp.finish();
        Ok::<_, String>(fp.fingerprint().to_vec())
    });
    let mut out = child.stdout.take().ok_or("ffmpeg has no stdout")?;
    let mut buf = vec![0u8; READ_CHUNK];
    let mut carry: Option<u8> = None;
    let mut status = None;
    loop {
        let n = if status.is_none() {
            tokio::select! {
                read = out.read(&mut buf) => read.map_err(|e| format!("reading ffmpeg: {e}"))?,
                waited = child.wait() => {
                    status = Some(waited.map_err(|e| format!("ffmpeg: {e}"))?);
                    // A helper may retain stdout after the leader exits. Kill it and disarm the
                    // registry now, then drain only the PCM already buffered in the pipe.
                    registered.finish_group();
                    continue;
                }
            }
        } else {
            out.read(&mut buf).await.map_err(|e| format!("reading ffmpeg: {e}"))?
        };
        if n == 0 {
            break;
        }
        let mut bytes = &buf[..n];
        let mut samples: Vec<i16> = Vec::with_capacity(n / 2 + 1);
        if let Some(lo) = carry.take() {
            samples.push(i16::from_le_bytes([lo, bytes[0]]));
            bytes = &bytes[1..];
        }
        let (pairs, rest) = bytes.as_chunks::<2>();
        carry = rest.first().copied();
        samples.extend(pairs.iter().map(|p| i16::from_le_bytes(*p)));
        if tx.send(samples).await.is_err() {
            break;
        }
    }
    drop(tx);
    let status = match status {
        Some(status) => status,
        None => {
            let status = child.wait().await.map_err(|e| format!("ffmpeg: {e}"))?;
            // The leader is reaped. Stop any descendant that retained the group/pipes, then give the
            // bounded tail reader a short chance to observe EOF before aborting it. Disarm first: after
            // reap the numeric pid may be reused while the tail reader or fingerprinter is still awaited.
            registered.finish_group();
            status
        }
    };
    let tail = match stderr.as_mut() {
        Some(handle) => match tokio::time::timeout(Duration::from_millis(500), &mut *handle).await {
            Ok(result) => result.unwrap_or_default(),
            Err(_) => {
                handle.abort();
                let _ = handle.await;
                String::new()
            }
        },
        None => String::new(),
    };
    registered.stderr = None;
    if !status.success() {
        let last = tail.lines().rev().find(|l| !l.trim().is_empty()).unwrap_or("no message");
        return Err(format!("ffmpeg failed: {last}"));
    }
    printer.await.map_err(|e| format!("fingerprinter: {e}"))?
}

/// Can this ffmpeg write PCM to a pipe? The image's build has exactly what a scan uses; a local one usually has it.
pub async fn check_ffmpeg(ffmpeg: &str) -> bool {
    crate::state::reports_all(
        ffmpeg,
        &[
            (&["-hide_banner", "-h", "muxer=s16le"], "Muxer s16le"),
            (&["-hide_banner", "-h", "encoder=pcm_s16le"], "Encoder pcm_s16le"),
            (&["-hide_banner", "-protocols"], "pipe"),
        ],
    )
    .await
}

// ---- routes ---------------------------------------------------------------------------------------------------

fn status(code: StatusCode, status: &str) -> Response<Body> {
    httputil::json(code, &serde_json::json!({ "status": status }), &[])
}

/// `POST /segments/scan`: queue an episode (and so its sibling) for a scan. Off (404) while ffmpeg can't do PCM.
/// The caller is either keyed (`X-Den-Segments-Key` = `SEGMENTS_KEY`) or brings a scout install of its own in the
/// body, validated as a session's is; the scan resolves its releases through that install.
pub async fn scan_route(
    st: &Arc<AppState>,
    headers: &hyper::HeaderMap,
    body: Option<Bytes>,
) -> Response<Body> {
    use subtle::ConstantTimeEq;
    if !st.segments_ok() {
        return httputil::not_found();
    }
    #[derive(Deserialize)]
    struct Scan {
        imdb: String,
        season: u32,
        episode: u32,
        scout: Option<String>,
    }
    let req = body.and_then(|b| serde_json::from_slice::<Scan>(&b).ok());
    let presented = headers.get("x-den-segments-key").map(|v| v.as_bytes()).unwrap_or_default();
    let keyed = st.cfg.segments_key.as_deref().is_some_and(|k| bool::from(presented.ct_eq(k.as_bytes())));
    let scout = req.as_ref().and_then(|r| r.scout.as_deref());
    if !keyed && scout.is_none() {
        return httputil::error(
            StatusCode::UNAUTHORIZED,
            "bad_key",
            "Send X-Den-Segments-Key, or a scout install URL as \"scout\".",
        );
    }
    let install = match scout {
        Some(url) => match crate::scout::validate_scoped(url, &st.cfg.scout_origins) {
            Ok(valid) => Some(crate::config::local(&valid, &st.cfg.origin_aliases)),
            Err(why) => {
                return httputil::error(
                    StatusCode::BAD_REQUEST,
                    "bad_scout",
                    &format!("The scout URL was refused: {why}."),
                )
            }
        },
        None => None,
    };
    // A keyed caller with no install of its own scans through this service's, if it has one.
    if install.is_none() && st.cfg.scout_install_url.is_none() {
        return status(StatusCode::UNPROCESSABLE_ENTITY, "no_install");
    }
    let Some(req) = req.filter(|r| crate::scout::is_imdb(&r.imdb) && r.episode >= 1) else {
        return httputil::error(
            StatusCode::BAD_REQUEST,
            "bad_request",
            "Expected {\"imdb\": \"tt…\", \"season\": n, \"episode\": n (1 or more)}.",
        );
    };
    let ep = Episode { imdb: req.imdb, season: req.season, episode: req.episode };
    let answer = match st.segments.pending(&ep) {
        Some(Pending::Running) => "running",
        Some(Pending::Queued) => "queued",
        None => match stored(&st.cfg.scratch_dir, &ep).await {
            Some(s) if current(&s) && (s.intro.is_some() || s.credits.is_some()) => "done",
            Some(s) if current(&s) => "none",
            _ => match st.segments.enqueue(ep, st.cfg.segments_daily_cap, install) {
                Some(Pending::Running) => "running",
                Some(Pending::Queued) => "queued",
                None => {
                    return httputil::json(
                        StatusCode::SERVICE_UNAVAILABLE,
                        &serde_json::json!({"status": "busy"}),
                        &[("retry-after", "60")],
                    )
                }
            },
        },
    };
    status(StatusCode::ACCEPTED, answer)
}

/// `GET /segments/<tt>/<season>/<episode>`: what a scan found. The times are no secret, but which episodes have
/// an answer, or one on the way, is what this household watches: with `SEGMENTS_READ_REQUIRE_AUTH` on, only den-edge
/// (`X-Den-Segments-Read`) is answered.
///
/// Every other read gets one 401, decided before the path is parsed or memory or disk is looked at, so its status,
/// body and timing are the same for every episode, real or not: nothing to enumerate. It is not the 404 an unknown
/// episode gets because den-edge asks for a scan of an unknown episode; a refusal it can tell apart is one it can
/// treat as "unavailable" instead, and an operator sees a key mismatch as one rather than as endless misses.
pub async fn get_route(st: &AppState, headers: &hyper::HeaderMap, rest: &str) -> Response<Body> {
    if st.cfg.segments_read_require_auth
        && !crate::auth::segments_read_ok(
            st.cfg.segments_key.as_deref(),
            headers.get("x-den-segments-read").map(|v| v.as_bytes()),
        )
    {
        return status(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let mut it = rest.split('/');
    let parsed =
        match (it.next(), it.next().map(str::parse::<u32>), it.next().map(str::parse::<u32>), it.next()) {
            (Some(imdb), Some(Ok(season)), Some(Ok(episode)), None) if crate::scout::is_imdb(imdb) => {
                Some(Episode { imdb: imdb.to_string(), season, episode })
            }
            _ => None,
        };
    let Some(ep) = parsed else { return status(StatusCode::NOT_FOUND, "unknown") };
    if st.segments.pending(&ep).is_some() {
        return status(StatusCode::ACCEPTED, "pending");
    }
    match stored(&st.cfg.scratch_dir, &ep).await {
        Some(s) if current(&s) => httputil::json(
            StatusCode::OK,
            &serde_json::json!({
                "duration": s.duration,
                "intro": s.intro,
                "credits": s.credits,
                "method": s.method,
            }),
            &[],
        ),
        _ => status(StatusCode::NOT_FOUND, "unknown"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        /// Every line `log` wrote on this thread; each `#[tokio::test]` runs on a thread of its own.
        pub(super) static LOGGED: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    }

    fn take_logged() -> Vec<String> {
        LOGGED.with(|l| std::mem::take(&mut *l.borrow_mut()))
    }

    /// What must never reach a segment log line: the episode (its id, its number), the release, the install, the
    /// file a result is kept in, and the exact times and costs a scan saw.
    const SENTINELS: &[&str] = &[
        "tt7777777",
        "7777777",
        ":13:42",
        "SENTINEL",
        "segments/",
        "1234.5",
        "1299.2",
        "2345.6",
        "777",
        "77.0",
    ];

    fn sentinel_state(scratch: &Path, identity: Option<&str>) -> Arc<AppState> {
        let scratch = scratch.to_string_lossy().into_owned();
        let identity = identity.map(str::to_owned);
        AppState::new(crate::config::Config::from_lookup(move |key| match key {
            "SCRATCH_DIR" => Some(scratch.clone()),
            "LOG_IDENTITY" => identity.clone(),
            "REMUX_URL_KEY" => Some("test-url-key".into()),
            _ => None,
        }))
    }

    fn assert_clean(lines: &[String], want: &[&str]) {
        assert_eq!(lines.len(), want.len(), "{lines:#?}");
        for (line, want) in lines.iter().zip(want) {
            assert!(line.starts_with(want), "{line:?} is not {want:?}…");
            for s in SENTINELS {
                assert!(!line.contains(s), "{s:?} reached the log: {line}");
            }
        }
    }

    /// The scan's failure, completion and write-failure lines, through the real paths, with every identifying value a
    /// sentinel: none of them is logged, with `LOG_IDENTITY` at its default (on) or off.
    #[tokio::test]
    async fn segment_log_lines_name_no_episode_release_file_or_exact_time() {
        for identity in [None, Some("1"), Some("0")] {
            let tag = identity.unwrap_or("unset");
            let scratch = std::env::temp_dir().join(format!("den-remux-seglog-{}-{tag}", std::process::id()));
            let _ = std::fs::remove_dir_all(&scratch);
            std::fs::create_dir_all(&scratch).unwrap();
            let st = sentinel_state(&scratch, identity);
            let ep = Episode { imdb: "tt7777777".into(), season: 13, episode: 42 };
            take_logged();

            assert!(scan(&st, &ep, None).await.is_none());
            // Scout cannot be reached: its error (which names the install URL) stays out of the line.
            assert!(scan(&st, &ep, Some("http://127.0.0.1:9/SENTINEL-install".into())).await.is_none());
            let prints = Prints { duration: 2345.678, ..Prints::default() };
            let found = Found { intro: Some(Span { start: 1234.567, end: 1299.25 }), credits: None };
            let cost = Cost { bytes: 777_000_000, wall: Duration::from_secs_f64(77.0) };
            save(&st, &ep, &prints, found, &cost).await;
            assert_clean(
                &take_logged(),
                &[
                    "segments: event=scan outcome=failed reason=no_install",
                    "segments: event=scan outcome=failed reason=scout wall=<10s",
                    "segments: event=scan outcome=done intro=found credits=none read=<1GB wall=<120s",
                ],
            );
            // The result is still kept whole: the log lost the identity, not the store.
            let kept = stored(&scratch, &ep).await.expect("the result was written");
            assert_eq!(kept.intro, found.intro);
            std::fs::remove_dir_all(&scratch).unwrap();
        }

        // A result that cannot be written: the path (named for the episode) is not in the line, the error's kind is.
        let blocked =
            std::env::temp_dir().join(format!("den-remux-seglog-{}-SENTINEL-file", std::process::id()));
        std::fs::write(&blocked, b"not a directory").unwrap();
        let st = sentinel_state(&blocked, Some("1"));
        let ep = Episode { imdb: "tt7777777".into(), season: 13, episode: 42 };
        take_logged();
        let cost = Cost { bytes: 1, wall: Duration::ZERO };
        save(&st, &ep, &Prints { duration: 2345.678, ..Prints::default() }, Found::default(), &cost).await;
        let lines = take_logged();
        assert!(lines[0].starts_with("segments: event=write outcome=failed reason="), "{lines:#?}");
        assert_clean(
            &lines,
            &[
                "segments: event=write outcome=failed reason=",
                "segments: event=scan outcome=done intro=none credits=none read=<100MB wall=<10s",
            ],
        );
        std::fs::remove_file(&blocked).unwrap();
    }

    #[test]
    fn cost_buckets_are_coarse() {
        assert_eq!(read_bucket(0), "<100MB");
        assert_eq!(read_bucket(1_118_000_000), "<2GB");
        assert_eq!(read_bucket(5_000_000_000), ">=2GB");
        assert_eq!(wall_bucket(Duration::from_secs(148)), ">=120s");
        assert_eq!(wall_bucket(Duration::from_millis(9_999)), "<10s");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancelling_a_fingerprint_decode_kills_its_descendant_group() {
        use std::os::unix::fs::PermissionsExt;
        let base = std::env::temp_dir().join(format!("den-remux-decode-{}", std::process::id()));
        let script = base.with_extension("sh");
        let pid_file = base.with_extension("pid");
        let _ = std::fs::remove_file(&pid_file);
        std::fs::write(&script, format!("#!/bin/sh\nsleep 30 &\necho $! > '{}'\nwait\n", pid_file.display()))
            .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let script_for_task = script.to_string_lossy().into_owned();
        let task = tokio::spawn(async move { decode(&script_for_task, "unused", 0.0, 1.0).await });
        let descendant = crate::job::reported_pid(&pid_file, &task).await;
        task.abort();
        let _ = task.await;
        crate::job::wait_gone(descendant, "a cancelled fingerprint decode left its descendant alive").await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn completed_fingerprint_decode_disarms_its_registry_entry_and_descendants() {
        use std::os::unix::fs::PermissionsExt;
        let base = std::env::temp_dir().join(format!("den-remux-decode-complete-{}", std::process::id()));
        let script = base.with_extension("sh");
        let leader_file = base.with_extension("leader");
        let descendant_file = base.with_extension("descendant");
        let _ = std::fs::remove_file(&leader_file);
        let _ = std::fs::remove_file(&descendant_file);
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho $$ > '{}'\nsleep 30 &\necho $! > '{}'\nprintf '\\0\\0\\0\\0'\nexit 0\n",
                leader_file.display(),
                descendant_file.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let _got = decode(&script.to_string_lossy(), "unused", 0.0, 1.0)
            .await
            .expect("successful fake decoder failed");
        let leader: u32 = std::fs::read_to_string(&leader_file).unwrap().trim().parse().unwrap();
        assert!(!crate::job::is_group_live(leader), "reaped decoder stayed registered");
        let descendant: i32 = std::fs::read_to_string(&descendant_file).unwrap().trim().parse().unwrap();
        crate::job::wait_gone(
            descendant,
            "a normally completed fingerprint decode left its descendant alive",
        )
        .await;
    }

    fn ep(n: u32) -> Episode {
        Episode { imdb: "tt2309405".into(), season: 1, episode: n }
    }

    /// The Jordskott S1E3 shape: a 3540 s episode played from its redirect holds a scan of it for its runtime and
    /// tail, and holds no other episode at all.
    #[tokio::test(start_paused = true)]
    async fn a_play_holds_only_its_episode_for_its_runtime_and_tail() {
        let segments = Segments::default();
        let runtime = Duration::from_secs(3540);
        assert_eq!(segments.play_hold(&ep(3), runtime), None, "nothing played yet");
        segments.note_play("tt2309405", 1, 3);
        let hold = segments.play_hold(&ep(3), runtime).expect("the episode being played is held");
        assert_eq!(hold.playing, ep(3));
        assert_eq!(segments.play_hold(&ep(4), runtime), None, "another episode scans while this one plays");
        tokio::time::advance(runtime + PLAY_TAIL - Duration::from_secs(1)).await;
        assert!(segments.play_hold(&ep(3), runtime).is_some(), "still within the play");
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(segments.play_hold(&ep(3), runtime), None, "the play is over");
    }

    /// A held scan stays queued (and is reported so) while a later request for another episode runs, and is handed
    /// out again with its install once the play is over, by its own deadline or as soon as the play ends.
    #[tokio::test(start_paused = true)]
    async fn a_held_scan_lets_others_run_and_runs_when_the_play_is_over() {
        let segments = Arc::new(Segments::default());
        segments.enqueue(ep(3), 300, Some("install-3".into()));
        let (first, install) = segments.next().await;
        assert_eq!(first, ep(3));
        segments.note_play("tt2309405", 1, 3);
        let runtime = Duration::from_secs(100);
        let hold = segments.play_hold(&ep(3), runtime).unwrap();
        segments.defer(ep(3), install, hold);
        assert_eq!(segments.pending(&ep(3)), Some(Pending::Queued));
        assert_eq!(segments.enqueue(ep(3), 300, None), Some(Pending::Queued), "not queued twice");

        segments.enqueue(ep(4), 300, None);
        let began = tokio::time::Instant::now();
        let (next, _) = segments.next().await;
        assert_eq!((next, began.elapsed()), (ep(4), Duration::ZERO), "the next episode does not wait");
        segments.release(&ep(4));

        let (again, install) = segments.next().await;
        assert_eq!(again, ep(3));
        assert_eq!(install.as_deref(), Some("install-3"), "the install it was asked with is kept");
        assert_eq!(
            began.elapsed(),
            runtime + PLAY_TAIL,
            "handed out when the play's runtime and tail are over"
        );

        // Held again, and the play ends early: it is handed out then, not at the deadline.
        segments.note_play("tt2309405", 1, 3);
        segments.defer(ep(3), None, segments.play_hold(&ep(3), runtime).unwrap());
        let waiter = {
            let segments = segments.clone();
            tokio::spawn(async move {
                let began = tokio::time::Instant::now();
                (segments.next().await.0, began.elapsed())
            })
        };
        tokio::time::sleep(Duration::from_secs(5)).await;
        segments.end_play_for_test(&ep(3));
        assert_eq!(waiter.await.unwrap(), (ep(3), Duration::from_secs(5)));
    }

    /// A deterministic stream of fingerprint points: xorshift.
    fn noise(seed: u32, n: usize) -> Vec<u32> {
        let mut x = seed.max(1);
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                x
            })
            .collect()
    }

    fn secs(n: f64) -> usize {
        (n / POINT_SECS).round() as usize
    }

    /// `pre` points of noise, `shared`, then `post` points of noise.
    fn episode(seed: u32, pre: usize, shared: &[u32], post: usize) -> Vec<u32> {
        let mut v = noise(seed, pre);
        v.extend_from_slice(shared);
        v.extend(noise(seed.wrapping_mul(7919), post));
        v
    }

    /// The hash-map index this replaced, kept to hold the sorted one to the same alignments.
    fn candidate_shifts_hashed(a: &[u32], b: &[u32]) -> Vec<isize> {
        let inv =
            |fp: &[u32]| -> HashMap<u32, usize> { fp.iter().enumerate().map(|(i, &p)| (p, i)).collect() };
        let (ia, ib) = (inv(a), inv(b));
        let mut shifts: Vec<isize> = Vec::new();
        for (&point, &pa) in &ia {
            for d in -INDEX_SHIFT..=INDEX_SHIFT {
                if let Some(&pb) = ib.get(&point.wrapping_add_signed(d)) {
                    shifts.push(pb as isize - pa as isize);
                }
            }
        }
        shifts.sort_unstable();
        shifts.dedup();
        shifts
    }

    /// Two episodes' intro windows as the matcher sees them: the 360 s window of points, a shared intro with a few
    /// bits off per point, runs of silence (one repeated point), a few repeated sounds, and the extreme values.
    fn windows(seed: u32) -> (Vec<u32>, Vec<u32>) {
        let n = secs(INTRO_WINDOW_MAX_SECS);
        let intro: Vec<u32> = noise(seed, secs(45.0))
            .into_iter()
            .enumerate()
            .map(|(i, p)| p ^ [0, 1, 0b110, 1 << 31][i % 4])
            .collect();
        let silence = vec![0u32; secs(3.0)];
        let mut a = noise(seed + 1, secs(20.0));
        a.extend(&silence);
        a.extend(&intro);
        a.extend([u32::MAX, 0, u32::MAX - 1, 1]);
        a.extend(noise(seed + 2, n));
        a.truncate(n);
        let mut b = noise(seed + 3, secs(61.0));
        b.extend(intro.iter().map(|p| p ^ 0b1));
        b.extend(&silence);
        b.extend(noise(seed + 4, n));
        b.truncate(n);
        (a, b)
    }

    #[test]
    fn the_sorted_index_finds_the_alignments_the_hash_map_did() {
        for seed in [3, 11, 29, 1013] {
            let (a, b) = windows(seed);
            assert_eq!(candidate_shifts(&a, &b), candidate_shifts_hashed(&a, &b), "seed {seed}");
            assert_eq!(candidate_shifts(&b, &a), candidate_shifts_hashed(&b, &a), "seed {seed} reversed");
        }
        // A point's last position is the one kept.
        assert_eq!(position(&inverted(&[5, 9, 5, 7, 5]), 5), Some(4));
        assert_eq!(position(&inverted(&[5, 9]), 6), None);
        assert_eq!(position(&inverted(&[u32::MAX]), u32::MAX), Some(0));
    }

    /// `cargo test --release inverted_index_timing -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn inverted_index_timing() {
        let (a, b) = windows(7);
        let time = |f: &dyn Fn() -> Vec<isize>| {
            let t = std::time::Instant::now();
            let mut out = Vec::new();
            for _ in 0..50 {
                out = std::hint::black_box(f());
            }
            (t.elapsed() / 50, out.len())
        };
        let hashed = time(&|| candidate_shifts_hashed(&a, &b));
        let sorted = time(&|| candidate_shifts(&a, &b));
        eprintln!("hash map: {hashed:?}  sorted vec: {sorted:?}  ({} points)", a.len());
    }

    #[test]
    fn a_shared_run_is_found_at_different_offsets() {
        let intro = noise(42, secs(50.0));
        let a = episode(1, secs(10.0), &intro, secs(100.0));
        let b = episode(2, secs(73.0), &intro, secs(30.0));
        let s = longest_shared(&a, &b, INTRO_MIN_SECS).expect("the shared stretch");
        assert_eq!(s.a, (secs(10.0), secs(10.0) + intro.len() - 1));
        assert_eq!(s.b, (secs(73.0), secs(73.0) + intro.len() - 1));
    }

    #[test]
    fn a_few_flipped_bits_and_short_gaps_still_match() {
        let intro = noise(7, secs(40.0));
        let mut noisy = intro.clone();
        for (i, p) in noisy.iter_mut().enumerate() {
            // Up to 6 bits off on every point, as two encodes of one song differ.
            *p ^= [0b1, 0b11_0000, 0b111111 << 20, 0][i % 4];
        }
        // A 2 s dropout (a different sound mixed over it) in the middle.
        let gap = noise(99, secs(2.0));
        noisy.splice(secs(20.0)..secs(20.0) + gap.len(), gap);
        let a = episode(3, secs(5.0), &intro, secs(60.0));
        let b = episode(4, secs(31.0), &noisy, secs(60.0));
        let s = longest_shared(&a, &b, INTRO_MIN_SECS).expect("one run across the gap");
        assert_eq!(s.a.0, secs(5.0));
        assert_eq!(s.b.0, secs(31.0));
        assert!(s.secs() > 39.0, "{}", s.secs());
    }

    #[test]
    fn seven_differing_bits_are_no_match() {
        let intro = noise(8, secs(40.0));
        let far: Vec<u32> = intro.iter().map(|p| p ^ 0b111_1111).collect();
        let a = episode(5, secs(5.0), &intro, secs(60.0));
        let b = episode(6, secs(5.0), &far, secs(60.0));
        assert_eq!(longest_shared(&a, &b, INTRO_MIN_SECS), None);
    }

    #[test]
    fn a_softer_match_refines_an_established_intro_tail_only() {
        let core = noise(80, secs(35.0));
        let tail = noise(81, secs(8.0));
        // Model the same music under a fade or episode-specific mix: each corresponding point is farther apart
        // than the strict six-bit discovery threshold, but the one-second blocks remain strongly correlated.
        let mixed_tail: Vec<u32> = tail.iter().map(|p| p ^ 0b1_1111_1111).collect();
        let mut shared_a = core.clone();
        shared_a.extend_from_slice(&tail);
        let mut shared_b = core.clone();
        shared_b.extend_from_slice(&mixed_tail);
        let a = episode(82, secs(10.0), &shared_a, secs(40.0));
        let b = episode(83, secs(30.0), &shared_b, secs(40.0));

        let strict = longest_shared(&a, &b, INTRO_MIN_SECS).expect("the strict core");
        assert_eq!(strict.a.1, secs(10.0) + core.len() - 1);
        let refined = refine_intro_tail(&a, &b, strict);

        let recovered = (refined.a.1 - strict.a.1) as f64 * POINT_SECS;
        assert!(recovered >= 7.0, "recovered only {recovered:.3} s");
        assert!(recovered <= 8.0, "extended into unrelated audio by {recovered:.3} s");
    }

    #[test]
    fn unrelated_audio_and_a_short_shared_bit_are_no_match() {
        assert_eq!(longest_shared(&noise(10, 3000), &noise(11, 3000), INTRO_MIN_SECS), None);
        let sting = noise(12, secs(10.0));
        let a = episode(13, secs(30.0), &sting, secs(100.0));
        let b = episode(14, secs(60.0), &sting, secs(100.0));
        assert_eq!(longest_shared(&a, &b, INTRO_MIN_SECS), None, "10 s is under the 15 s minimum");
    }

    fn prints(intro: Vec<u32>, credits: Vec<u32>, duration: f64) -> Prints {
        Prints { duration, intro, credits, credits_start: credits_start(duration) }
    }

    #[test]
    fn a_pair_gives_both_episodes_their_times_and_the_season_its_fingerprint() {
        let duration = 2700.0;
        let theme = noise(20, secs(45.0));
        let end = noise(21, secs(60.0));
        let window = secs(CREDITS_WINDOW_SECS);
        // Episode A's intro starts 3 s in (snapped to 0), B's after a 70 s cold open; both credits run to the end.
        let a = prints(
            episode(22, secs(3.0), &theme, secs(200.0)),
            episode(23, window - end.len(), &end, 0),
            duration,
        );
        let b = prints(
            episode(24, secs(70.0), &theme, secs(200.0)),
            episode(25, window - end.len(), &end, 0),
            duration,
        );
        let mut season = Season::default();
        let (fa, fb) = match_episodes(&mut season, &a, Some(&b));
        let intro_a = fa.intro.unwrap();
        assert_eq!(intro_a.start, 0.0, "a start within 5 s snaps to 0");
        assert!((intro_a.end - 50.6).abs() < 0.3, "{intro_a:?}");
        let intro_b = fb.intro.unwrap();
        assert!((intro_b.start - 70.0).abs() < 0.2 && (intro_b.end - 117.6).abs() < 0.3, "{intro_b:?}");
        let credits_a = fa.credits.unwrap();
        assert!((credits_a.start - 2640.0).abs() < 0.5, "{credits_a:?}");
        assert_eq!(credits_a.end, duration, "an end at the file's end snaps to it");
        assert_eq!(season.intro.as_ref().unwrap().len(), theme.len());
        assert_eq!(season.credits.as_ref().unwrap().len(), end.len());

        // A later episode needs no sibling: the season's fingerprints find it alone.
        let c = prints(
            episode(26, secs(20.0), &theme, secs(200.0)),
            episode(27, window - end.len() - secs(30.0), &end, secs(30.0)),
            duration,
        );
        let kept = season.clone();
        let (fc, none) = match_episodes(&mut season, &c, None);
        assert_eq!(none, Found::default());
        assert_eq!(season, kept, "the season's fingerprints are kept as they were");
        assert!((fc.intro.unwrap().start - 20.0).abs() < 0.2);
        let credits_c = fc.credits.unwrap();
        assert!((credits_c.end - (duration - 30.0 + FINGERPRINT_END_LAG_SECS)).abs() < 0.5, "{credits_c:?}");
    }

    #[test]
    fn an_intro_longer_than_two_minutes_is_not_an_intro() {
        let long = noise(30, secs(150.0));
        let a = prints(episode(31, 0, &long, secs(100.0)), noise(32, 100), 2700.0);
        let b = prints(episode(33, secs(10.0), &long, secs(100.0)), noise(34, 100), 2700.0);
        let mut season = Season::default();
        assert_eq!(match_episodes(&mut season, &a, Some(&b)), (Found::default(), Found::default()));
        assert_eq!(season, Season::default());
    }

    #[test]
    fn the_windows_follow_the_runtime() {
        assert_eq!(intro_window(2700.0), 360.0, "6 min at most");
        assert_eq!(intro_window(1200.0), 300.0, "a quarter of a short episode");
        assert_eq!(credits_start(2700.0), 2220.0, "the last 8 min");
        assert_eq!(credits_start(600.0), 150.0, "never inside the intro window");
    }

    #[test]
    fn a_stored_v1_boundary_gains_the_fingerprint_tail_once() {
        let mut old = Stored {
            imdb: "tt5194410".into(),
            season: 2,
            episode: 6,
            duration: 2700.0,
            intro: Some(Span { start: 276.8, end: 297.1 }),
            credits: Some(Span { start: 2690.0, end: 2699.0 }),
            method: "fingerprint".into(),
            scanned_at: 0,
        };
        upgrade_stored(&mut old);
        assert_eq!(old.intro.unwrap().end, 299.7);
        assert_eq!(old.credits.unwrap().end, 2700.0, "the restored tail is clamped to the file");
        assert_eq!(old.method, "fingerprint-v2");
        upgrade_stored(&mut old);
        assert_eq!(old.intro.unwrap().end, 299.7, "v2 must not be extended again on every read");
    }

    #[test]
    fn the_decode_reads_only_its_window_of_the_first_audio_track() {
        let args = decode_args("http://127.0.0.1:1/door", 2220.0, 480.0).join(" ");
        assert_eq!(
            args,
            "-nostdin -hide_banner -loglevel error -threads 1 -ss 2220.000 -i http://127.0.0.1:1/door -t 480.000 \
             -map 0:a:0 -vn -sn -dn -ac 1 -ar 11025 -c:a pcm_s16le -f s16le pipe:1"
        );
        assert!(!decode_args("x", 0.0, 360.0).contains(&"-ss".to_string()), "the intro window starts at 0");
    }

    /// The cost of one window, for `/usr/bin/time -l`: `SEGMENTS_BENCH_FILE` (a local release) from 0 for
    /// `SEGMENTS_BENCH_SECS` (600).
    #[tokio::test]
    #[ignore = "needs ffmpeg and a SEGMENTS_BENCH_FILE"]
    async fn bench_one_window() {
        let Ok(file) = std::env::var("SEGMENTS_BENCH_FILE") else { return };
        let secs: f64 =
            std::env::var("SEGMENTS_BENCH_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(600.0);
        let ffmpeg = std::env::var("FFMPEG_PATH").unwrap_or_else(|_| "ffmpeg".into());
        let began = Instant::now();
        let fp = decode(&ffmpeg, &file, 0.0, secs).await.unwrap();
        eprintln!("{} points for {secs} s in {:?}", fp.len(), began.elapsed());
    }

    #[test]
    fn the_cheapest_cached_release_comes_first_and_4k_last() {
        let stream = |name: &str, res: &str, size: u64, cached: bool| crate::scout::Stream {
            title: name.into(),
            url: String::new(),
            attributes: crate::scout::Attributes {
                cached: Some(cached),
                size_bytes: Some(size),
                resolution: Some(res.into()),
                ..Default::default()
            },
            hints: Default::default(),
            den_source: None,
        };
        let list = [
            stream("a.mkv", "2160p", 1_000_000_000, true),
            stream("b.mkv", "1080p", 3_000_000_000, true),
            stream("c.mkv", "720p", 900_000_000, false),
            stream("d.mkv", "720p", 1_200_000_000, true),
            stream("e.avi", "480p", 100_000_000, true),
        ];
        let order: Vec<&str> = cheapest(&list).iter().map(|s| s.filename()).collect();
        assert_eq!(order, ["d.mkv", "b.mkv", "a.mkv"]);
    }
}
