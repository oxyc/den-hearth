//! Port of `internal/scout/probe_fanout.go`.
//!
//! The pure half: what a probe's facts change about a stream, which releases are worth probing, and the cache key a
//! probed file lives under. Go also hangs `hydrateKnownSizes`, `probeTop` and `probeBehind` on the handler (they read
//! its singleflight, link memo and store factory); those belong to handler.rs, and take these as their parts.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::attributes::cost_attributes;
use crate::cache::Cache;
use crate::client::ClientPlayable;
use crate::config::{Config, DebridService};
use crate::id::StreamId;
use crate::metrics::metrics;
use crate::probe::ProbeFact;
use crate::rank::{
    quality_score_ref, rank_streams_debug, ranked_resolution, RankFilters, RawStream, GIB, PREFERENCE_SINK,
};
use crate::stores::{CacheTruth, ResolveTarget};

/// Go `probeTopN`: how many of the ranked releases get probed. The list is already in the order the client will show,
/// so the ones a viewer actually considers are at the top — probing all twenty would spend a debrid resolve
/// apiece to describe releases nobody scrolls to.
pub(crate) const PROBE_TOP_N: usize = 6;
/// Go `browserProbeFrontier`: how many candidates a browser's probe pass may resolve.
pub(crate) const BROWSER_PROBE_FRONTIER: usize = 3;

/// Go `probeBudget`: how long the whole fan-out may take. It runs BEHIND the response now, so this bounds the
/// background work rather than the client's wait.
pub(crate) const PROBE_BUDGET: Duration = Duration::from_secs(12);

/// Go `probeTTL`: probe results never change for a given file, so they are cached hard. The tier is disk-backed,
/// which is what makes a redeploy cheap.
pub(crate) const PROBE_TTL: Duration = Duration::from_secs(183 * 24 * 60 * 60);

/// How long a size-only fact is kept. The size never changes, but the tracks might become readable to a later
/// parser (an MP4 whose `moov` lies past the head, a container none of the three parsers know), so the file is
/// read again after a week rather than six months. Until then it is not probed on every rebuild.
pub(crate) const SIZE_ONLY_PROBE_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// Go `packSizeRatio` is how much bigger the indexer's number has to be than the probe's before it is worth
/// naming as a pack. A movie's title size and its probed size routinely differ by a rounding byte or two;
/// a season pack's differs by the other ninety percent of the torrent.
pub(crate) const PACK_SIZE_RATIO: f64 = 1.3;

/// Go `(*handler).hydrateProbeFacts`: attaches the track details already known for these releases. Only the CACHE is
/// consulted on the request path — a map lookup, no network.
pub(crate) fn hydrate_probe_facts(
    cache: Option<&dyn Cache>,
    streams: &mut [RawStream],
    sid: Option<&StreamId>,
) {
    let Some(cache) = cache else { return };
    for s in streams.iter_mut() {
        // Probe facts are read from a torrent's file through a debrid link; nothing probes a direct link yet.
        if s.locator.info_hash().is_none() {
            continue;
        }
        let Some(raw) = cache.get(&probe_cache_key(s, sid)) else { continue };
        match ProbeFact::from_cache(&raw) {
            Some(ProbeFact::Tracks(probe)) => {
                s.probe = Some(*probe);
                apply_probed_size(s, sid);
            }
            // The size only: the tracks stay unknown (`probe` is `None`), as for a file nobody probed.
            Some(ProbeFact::SizeOnly(size)) => {
                s.size_only_probe = true;
                apply_measured_size(s, size, sid);
            }
            None => continue,
        }
        metrics().probe_cache_hit.fetch_add(1, Ordering::Relaxed);
    }
}

/// Go `applyProbedSize` promotes the probe's own reading of the resolved file over whatever the indexer's title
/// or behaviorHints claimed. For an episode picked out of a season pack, that claim named the whole
/// torrent — Outpost's "💾 68 GB" was the season, not the 1.1 GB episode den-remux actually streamed — so
/// every size-based decision downstream (the label, ranking's size bonus, a MaxSizeGB budget filter) would
/// otherwise judge an episode by its pack's weight. The indexer's number survives as PackSizeBytes, purely
/// as label context, and only for an episode request whose pack is actually bigger than the file by enough
/// to matter; a movie is never given one, since there is no pack for its title size to have been
/// confused with.
pub(crate) fn apply_probed_size(s: &mut RawStream, sid: Option<&StreamId>) {
    let Some(probed) = s.probe.as_ref().map(|p| p.size_bytes).filter(|&n| n > 0) else { return };
    apply_measured_size(s, probed, sid);
}

/// `apply_probed_size` for a size a probe read, whether or not it read the tracks too.
fn apply_measured_size(s: &mut RawStream, probed: i64, sid: Option<&StreamId>) {
    if sid.is_some_and(|sid| sid.has_ep)
        && s.size_bytes.is_some_and(|n| n as f64 >= probed as f64 * PACK_SIZE_RATIO)
    {
        s.pack_size_bytes = s.size_bytes;
    }
    s.size_bytes = Some(probed);
}

/// Go `applyKnownSize` is applyProbedSize's twin for a size a store's own file list already gave, rather than
/// one read off a ranged GET: the same gap-check, so the two paths agree on when a number is worth naming
/// as a pack rather than a rounding difference.
pub(crate) fn apply_known_size(s: &mut RawStream, known: i64) {
    if known <= 0 {
        return;
    }
    if s.size_bytes.is_some_and(|n| n as f64 >= known as f64 * PACK_SIZE_RATIO) {
        s.pack_size_bytes = s.size_bytes;
    }
    s.size_bytes = Some(known);
}

/// Go `hydratePackOnlySizes` runs last of the three size passes, for whatever hydrateProbeFacts and
/// hydrateKnownSizes left untouched: a release whose declared size has NOT been shown to be the episode's
/// own by either a probe or a store's file list. Most such releases are a genuine single-episode file and
/// the indexer's number for them is correct, as it always was. It acts first on the ones whose own
/// title says otherwise (unresolvedSeasonPack, season.go): a season named with no episode at all, or a
/// multi-episode range that merely spans this one. For those, the number is demonstrably the PACK's, not
/// the episode's, and showing it as a plain "68 GB" states something false. SizeBytes becomes unknown
/// (None) — which rank.go already treats as "don't know", earning no size bonus and never tripping a
/// MaxSizeGB budget — rather than wrong, and PackSizeBytes keeps the number as what it actually is.
///
/// A title that names exactly this episode does not make the number the episode's either: some indexers and debrid
/// addons name a stream by the file it plays and still send the whole torrent's byte count as
/// `behaviorHints.videoSize`. Two facts catch that without a guess. When the same release (the same file name)
/// was measured elsewhere in the list and this number is a pack's multiple of it, the measured size is this file's
/// too and the number is the pack's. Otherwise a direct link whose number is big enough to be a pack's
/// (`CACHED_FILES_MIN_BYTES`) keeps no size: nothing can measure a link before it is played (it has no hash to list
/// files for and is never probed), so its source's number is all there is, and that number has been the torrent's.
pub(crate) fn hydrate_pack_only_sizes(
    streams: &mut [RawStream],
    sid: Option<&StreamId>,
    known: &HashSet<usize>,
) {
    let Some(sid) = sid.filter(|sid| sid.has_ep) else { return };
    let is_measured = |i: usize, s: &RawStream| {
        s.probe.as_ref().is_some_and(|p| p.size_bytes > 0) || s.size_only_probe || known.contains(&i)
    };
    let mut measured_by_name: HashMap<String, i64> = HashMap::new();
    for (i, s) in streams.iter().enumerate() {
        if let Some(size) = s.size_bytes.filter(|_| is_measured(i, s)) {
            measured_by_name.entry(release_name_key(&s.title)).or_insert(size);
        }
    }
    for (i, s) in streams.iter_mut().enumerate() {
        let Some(size) = s.size_bytes else { continue };
        if s.pack_size_bytes.is_some() || is_measured(i, s) {
            // already named a pack by an earlier pass, or a probe or a store's file list read this file's own
            // size, whatever the title names
            continue;
        }
        if crate::season::unresolved_season_pack(&s.title, sid.season, sid.episode) {
            s.pack_size_bytes = s.size_bytes.take();
        } else if let Some(&file) = measured_by_name
            .get(&release_name_key(&s.title))
            .filter(|&&file| size as f64 >= file as f64 * PACK_SIZE_RATIO)
        {
            s.pack_size_bytes = Some(size);
            s.size_bytes = Some(file);
        } else if s.locator.direct().is_some() && size >= CACHED_FILES_MIN_BYTES {
            s.size_bytes = None;
        }
    }
}

/// A release's file name with its spelling folded away: `Show.S01E01.H.265-GRP.mkv` and `Show S01E01 H 265-GRP.mkv`
/// name the same file. Lowercased alphanumeric runs, and no trailing video extension.
fn release_name_key(title: &str) -> String {
    let lower = title.to_lowercase();
    let mut words: Vec<&str> =
        lower.split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty()).collect();
    if words
        .last()
        .is_some_and(|w| matches!(*w, "mkv" | "mp4" | "m4v" | "avi" | "ts" | "m2ts" | "webm" | "mov"))
    {
        words.pop();
    }
    words.join(" ")
}

/// How many releases one list build may ask TorBox's cache check to list the files of: the ones a viewer is
/// shown first. They go out in a single call.
pub(crate) const CACHED_FILES_TOP_N: usize = PROBE_TOP_N;

/// The size below which a listed number is not worth a file listing: one episode of a 1080p release rarely
/// weighs more, while a pack of two or more episodes almost always does. A release under it keeps the
/// indexer's number as it always did.
pub(crate) const CACHED_FILES_MIN_BYTES: i64 = 4 * GIB;

/// How long a list build waits for that one call. The list does not depend on it: what is not learned in time is
/// asked again by the next build.
pub(crate) const CACHED_FILES_BUDGET: Duration = Duration::from_millis(1500);

/// The info hashes of the episode releases whose listed size nothing has confirmed and whose file list is worth
/// asking TorBox for, best first, at most `CACHED_FILES_TOP_N`.
///
/// A release is one when TorBox holds it cached but this account does not (so no resolve entry, and no probe
/// that is allowed to add it), its size is big enough to be a pack's (`CACHED_FILES_MIN_BYTES`), and nothing
/// has confirmed it: no probe, no pack already named, and no store knowing the file's own size
/// (`confirmed`). They are ranked with the list's own filters, so a release another filter drops is not asked
/// about. A movie has no pack for its size to be confused with and gets none.
pub(crate) fn cached_file_candidates(
    seeds: &[RawStream],
    filters: &RankFilters,
    confirmed: &dyn Fn(&RawStream) -> bool,
) -> Vec<String> {
    if filters.episode.is_none() {
        return Vec::new();
    }
    let eligible: Vec<RawStream> = seeds
        .iter()
        .filter(|s| {
            s.cached
                && !s.held
                && s.locator.info_hash().is_some()
                && s.size_bytes.is_some_and(|n| n >= CACHED_FILES_MIN_BYTES)
                && s.pack_size_bytes.is_none()
                && !s.probe_settled()
                && !confirmed(s)
        })
        .cloned()
        .collect();
    if eligible.is_empty() {
        return Vec::new();
    }
    let mut filters = filters.clone();
    filters.result_cap = CACHED_FILES_TOP_N as i64;
    let mut hashes: Vec<String> = Vec::new();
    for s in rank_streams_debug(&eligible, filters, None) {
        if let Some(hash) = s.locator.info_hash().map(str::to_owned).filter(|h| !hashes.contains(h)) {
            hashes.push(hash);
        }
    }
    hashes
}

/// How many releases one list build may probe because MaxSizeGB dropped them on a size nothing has confirmed.
/// They join the same fan-out as the frontier's probes (its three slots and its deadline), after them.
pub(crate) const SIZE_RECOVERY_PROBES: usize = 2;

/// What a size-recovery probe judges once it lands: the budget its release was dropped by, and the cached list
/// that was built without it.
#[derive(Debug, Clone)]
pub(crate) struct SizeRecovery {
    pub(crate) max_bytes: i64,
    /// The list's cache key and when its entry stops being held. `None` when the list was not cached.
    pub(crate) list: Option<(String, std::time::SystemTime)>,
}

/// Go `probeJob` is a copy, deliberately: the background work must not reach into the response's slice, which
/// the caller is free to marshal and hand to the client the moment probeTop returns.
#[derive(Debug, Clone)]
pub(crate) struct ProbeJob {
    pub(crate) key: String,
    /// The services confirmed to hold this release. The probe resolves against these ONLY — anything else
    /// would fetch rather than read, which is an add against the quota.
    pub(crate) holders: Vec<DebridService>,
    pub(crate) target: ResolveTarget,
    /// Set when the probe is for a release the size budget dropped (see `size_recovery_candidates`).
    pub(crate) recovery: Option<SizeRecovery>,
}

/// The episode releases MaxSizeGB dropped on the indexer's number alone, best first, at most
/// `SIZE_RECOVERY_PROBES` of them.
///
/// An indexer can attach a season pack's total to a release whose title names exactly this episode (Outpost S1E3:
/// 68 GB listed, 1.1 GB served), and `hydrate_pack_only_sizes` rightly trusts such a title. Dropped before the
/// probe, that release could never be probed, so the fact that corrects its size never arrived and the budget
/// excluded it for good. A release qualifies only while its size is still that unconfirmed number: no probe fact
/// and no size from a store's file list (`known`, the indices `hydrate_known_sizes` corrected). Only releases a
/// store holds qualify, under the same rule as every probe. Each is ranked with the list's own filters as though
/// its size were unknown, so a release another filter drops is not probed for nothing. A movie has no pack for
/// its size to be confused with and gets none.
pub(crate) fn size_recovery_candidates(
    seeds: &[RawStream],
    known: &HashSet<usize>,
    filters: &RankFilters,
) -> Vec<RawStream> {
    let Some(max_bytes) = filters.max_size_gb.map(|max| max.wrapping_mul(GIB)) else { return Vec::new() };
    if filters.episode.is_none() {
        return Vec::new();
    }
    let hinted: Vec<RawStream> = seeds
        .iter()
        .enumerate()
        .filter(|(i, s)| {
            s.size_bytes.is_some_and(|n| n > max_bytes)
                && !s.probe_settled()
                && s.pack_size_bytes.is_none()
                && !known.contains(i)
                && s.cached
                && s.locator.info_hash().is_some()
        })
        .map(|(_, s)| RawStream { size_bytes: None, ..s.clone() })
        .collect();
    if hinted.is_empty() {
        return Vec::new();
    }
    let mut filters = filters.clone();
    filters.result_cap = SIZE_RECOVERY_PROBES as i64;
    rank_streams_debug(&hinted, filters, None)
}

/// The probe jobs for `size_recovery_candidates`, each carrying what to judge it against.
pub(crate) fn select_size_recovery_jobs(
    candidates: &[RawStream],
    sid: Option<&StreamId>,
    truth: &CacheTruth,
    recovery: &SizeRecovery,
) -> Vec<ProbeJob> {
    let jobs: Vec<ProbeJob> = candidates
        .iter()
        .filter_map(|s| held_probe_job(s, sid, truth))
        .map(|job| ProbeJob { recovery: Some(recovery.clone()), ..job })
        .collect();
    metrics().size_recovery("queued", jobs.len() as i64);
    jobs
}

/// The probe job for `s` when a store is confirmed to hold it, `None` otherwise.
pub(crate) fn held_probe_job(s: &RawStream, sid: Option<&StreamId>, truth: &CacheTruth) -> Option<ProbeJob> {
    // Only probe what the store ALREADY holds. Probing resolves, and resolving a release the account
    // does not hold ADDS it — so this read path was queueing up to six torrents per newly-viewed
    // title, against a sixty-an-hour ceiling. Browsing did it; opening a ten-episode season did it
    // sixty times. That is where the quota went, and the refusals it produced were then read as dead
    // releases and blamed on the releases.
    //
    // Nothing is lost: probe facts are keyed by infohash and kept for a month, so a release is probed
    // for free the first time it is listed after it becomes cached. It also self-heals during a
    // cache-check outage — everything reads as not-held, so nothing is probed, which is precisely
    // when touching the debrid is least wise.
    let info_hash = s.locator.info_hash().filter(|_| s.cached)?;
    // WHICH services hold it, not just that one does. `s.Cached` is the union across accounts, so on a
    // two-account install a release only the second holds still reads as cached here — and resolving
    // it through the pool would reach the first account, which adds it. Carrying the holders lets the
    // probe resolve read-only.
    let key = probe_cache_key(s, sid);
    metrics().probe_cache_miss.fetch_add(1, Ordering::Relaxed);
    let holders = truth.held_by(info_hash);
    if holders.is_empty() {
        return None;
    }
    Some(ProbeJob {
        key,
        holders,
        target: ResolveTarget {
            info_hash: info_hash.to_owned(),
            file_idx: s.locator.file_idx(),
            season: season_of(sid),
            episode: episode_of(sid),
            // Enforced by the store, not promised by this caller. Picking only held releases was not
            // enough: TorBox's cache check says what TORBOX has, not what this ACCOUNT has, so a
            // "held" release with no warm resolve entry still went to createtorrent.
            no_add: true,
            ..Default::default()
        },
        recovery: None,
    })
}

/// The part of Go `probeTopForClient` that decides what gets probed: the frontier, then which of its releases are
/// worth a resolve. `client` is the browser the list is ranked for, `None` for the TV.
pub(crate) fn select_probe_jobs(
    streams: &[RawStream],
    config: &Config,
    sid: Option<&StreamId>,
    truth: &CacheTruth,
    client: Option<&ClientPlayable>,
) -> Vec<ProbeJob> {
    // For a browser, probes exist to settle the compatibility decision at the head of the ranked list,
    // not to annotate everything below it. Only an unresolved release whose optimistic (zero conversion
    // cost) score can displace the current winner belongs to that decision. Three contenders bound the
    // cold fan-out at half the former six calls; cached facts for every candidate were already hydrated
    // before ranking. The TV keeps the six-release validation window because it provides no client
    // capability report from which to define a narrower frontier.
    let frontier: HashSet<usize> = match client {
        Some(_) => browser_probe_candidates(streams, config, client),
        None => (0..streams.len().min(PROBE_TOP_N)).collect(),
    };
    let mut pending = Vec::new();
    for (i, s) in streams.iter().enumerate() {
        if !frontier.contains(&i) {
            if s.cached && s.locator.direct().is_none() && !s.probe_settled() {
                metrics().torbox_avoid("probe_frontier");
            }
            continue;
        }
        if s.probe_settled() {
            continue;
        }
        pending.extend(held_probe_job(s, sid, truth));
    }
    pending
}

/// Go `browserProbeCandidates`: the indices of the streams a browser's probe pass should resolve, decided by
/// what could displace the current winner, bounded by `BROWSER_PROBE_FRONTIER`.
pub(crate) fn browser_probe_candidates(
    streams: &[RawStream],
    cfg: &Config,
    client: Option<&ClientPlayable>,
) -> HashSet<usize> {
    let mut frontier = HashSet::with_capacity(BROWSER_PROBE_FRONTIER);
    if streams.is_empty() {
        return frontier;
    }
    let score = |stream: &RawStream, include_client: bool| -> i64 {
        let mut out = quality_score_ref(stream);
        let prefer = &cfg.filters.prefer_resolution;
        if !prefer.is_empty() {
            let resolution = ranked_resolution(stream.traits(), stream);
            if !resolution.is_empty() && resolution != prefer {
                out -= PREFERENCE_SINK;
            }
        }
        if include_client {
            if let Some(client) = client {
                out -= client.cost_ref(stream, cost_attributes(stream));
            }
        }
        out
    };
    let winner = score(&streams[0], true);
    // (index, optimistic score)
    let mut candidates: Vec<(usize, i64)> = Vec::new();
    for (i, stream) in streams.iter().enumerate() {
        // A size-only fact is still scored above as unprobed; it is left out only because reading its head again
        // would not settle anything.
        if stream.probe_settled() {
            continue;
        }
        if i == 0 {
            frontier.insert(0);
            continue;
        }
        let optimistic = score(stream, false);
        if optimistic > winner {
            candidates.push((i, optimistic));
        }
    }
    candidates.sort_by_key(|c| std::cmp::Reverse(c.1)); // stable, as sort.SliceStable
    let remaining = BROWSER_PROBE_FRONTIER.saturating_sub(frontier.len());
    frontier.extend(candidates.into_iter().take(remaining).map(|(i, _)| i));
    frontier
}

/// Go `probeCacheKey` identifies the FILE, not the request: the same release serves every user of this instance
/// and every episode request that maps onto it. The key carries the locator (a torrent's info hash and file index) and
/// the episode the file was picked for.
pub(crate) fn probe_cache_key(s: &RawStream, sid: Option<&StreamId>) -> String {
    let mut key = format!("probe:v1:{}", s.locator.cache_key());
    if let Some(sid) = sid.filter(|sid| sid.has_ep) {
        key.push_str(&format!(":{}:{}", sid.season, sid.episode));
    }
    key
}

/// Go `seasonOf`.
pub(crate) fn season_of(sid: Option<&StreamId>) -> Option<i64> {
    sid.filter(|sid| sid.has_ep).map(|sid| sid.season)
}

/// Go `episodeOf`.
pub(crate) fn episode_of(sid: Option<&StreamId>) -> Option<i64> {
    sid.filter(|sid| sid.has_ep).map(|sid| sid.episode)
}
