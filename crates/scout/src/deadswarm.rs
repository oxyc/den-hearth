//! When a viewer's play ticket should stop waiting on a download that cannot finish.
//!
//! A release nobody seeds is added to the debrid and then sits at 0% with no peers for as long as the client keeps
//! asking; every source in a list that ends that way costs the viewer a full wait. A play ticket answers the
//! ordinary `404 dead_link` instead, so the client moves to the next source. The debrid's download is left alone.
//! Only the viewer's play asks: a probe, a prefetch and a library download keep the 202 and their own stall clock.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::stores::{StoreStatus, FETCH_FAILED, FETCH_STALLED};

/// How long a download with no progress and no seeds is given before it is called dead. A healthy torrent
/// reports 0 seeds for its first moments while the debrid finds its swarm.
pub(crate) const EMPTY_SWARM_GRACE: Duration = Duration::from_secs(15);

/// A wait not asked about for this long is a different one: the release was cancelled or finished and added again.
const WAIT_LAPSES_AFTER: Duration = Duration::from_secs(120);

/// Releases remembered at once. A viewer waits on one release at a time, so this is slack, not a working set.
const REMEMBERED: usize = 1024;

/// Why a download cannot finish: `failed` when the debrid says so, `empty_swarm` for a swarm with nothing in it.
pub(crate) fn dead_reason(
    status: &StoreStatus,
    listed_seeders: Option<i64>,
    waited: Duration,
) -> Option<&'static str> {
    if status.state == FETCH_FAILED {
        return Some("failed");
    }
    let empty = status.seeds == Some(0) && status.peers == Some(0);
    if status.state == FETCH_STALLED && empty {
        return Some("empty_swarm");
    }
    let no_progress = status.progress <= 0.0 && status.bytes_per_second.unwrap_or(0) <= 0;
    if no_progress && status.seeds == Some(0) && (listed_seeders == Some(0) || waited >= EMPTY_SWARM_GRACE) {
        return Some("empty_swarm");
    }
    None
}

/// When each release was first waited on by a viewer, in memory only: the age a debrid's status does not carry.
#[derive(Default)]
pub(crate) struct PlayWaits {
    /// Key to (first asked, last asked).
    asked: Mutex<HashMap<String, (Instant, Instant)>>,
}

impl PlayWaits {
    /// How long the release behind `key` has been waited on, counting this ask.
    pub(crate) fn waited(&self, key: &str, now: Instant) -> Duration {
        let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        if asked.len() >= REMEMBERED && !asked.contains_key(key) {
            asked.retain(|_, (_, last)| now.saturating_duration_since(*last) < WAIT_LAPSES_AFTER);
            if asked.len() >= REMEMBERED {
                asked.clear();
            }
        }
        let entry = asked.entry(key.to_owned()).or_insert((now, now));
        if now.saturating_duration_since(entry.1) >= WAIT_LAPSES_AFTER {
            entry.0 = now;
        }
        entry.1 = now;
        now.saturating_duration_since(entry.0)
    }

    /// Makes every wait `by` older, so a test can stand at any point of one without sleeping.
    #[cfg(test)]
    pub(crate) fn age_all(&self, by: Duration) {
        for (first, _) in self.asked.lock().unwrap_or_else(PoisonError::into_inner).values_mut() {
            *first -= by;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(
        state: &str,
        progress: f64,
        rate: Option<i64>,
        seeds: Option<i64>,
        peers: Option<i64>,
    ) -> StoreStatus {
        StoreStatus {
            state: state.to_owned(),
            progress,
            bytes_per_second: rate,
            seeds,
            peers,
            ..Default::default()
        }
    }

    const FRESH: Duration = Duration::from_secs(3);
    const LATE: Duration = Duration::from_secs(16);

    #[test]
    fn a_new_download_with_no_seeds_yet_keeps_waiting() {
        let s = status("fetching", 0.0, Some(0), Some(0), Some(0));
        assert_eq!(dead_reason(&s, None, FRESH), None);
        assert_eq!(dead_reason(&s, Some(12), FRESH), None);
    }

    #[test]
    fn no_seeds_and_no_progress_is_dead_after_the_grace() {
        let s = status("fetching", 0.0, None, Some(0), Some(1));
        assert_eq!(dead_reason(&s, None, LATE), Some("empty_swarm"));
        assert_eq!(dead_reason(&s, None, EMPTY_SWARM_GRACE), Some("empty_swarm"));
    }

    #[test]
    fn an_indexer_that_listed_no_seeders_is_dead_at_once() {
        let s = status("fetching", 0.0, None, Some(0), Some(0));
        assert_eq!(dead_reason(&s, Some(0), Duration::ZERO), Some("empty_swarm"));
    }

    #[test]
    fn stalled_with_an_empty_swarm_is_dead_at_once() {
        let s = status("stalled", 0.2, Some(0), Some(0), Some(0));
        assert_eq!(dead_reason(&s, Some(30), Duration::ZERO), Some("empty_swarm"));
    }

    #[test]
    fn stalled_with_peers_is_not_dead_before_the_grace() {
        let s = status("stalled", 0.2, Some(0), Some(0), Some(2));
        assert_eq!(dead_reason(&s, None, LATE), None, "progress above zero is still a download");
    }

    #[test]
    fn failed_is_dead_at_once() {
        let s = status("failed", 0.0, None, None, None);
        assert_eq!(dead_reason(&s, None, Duration::ZERO), Some("failed"));
    }

    #[test]
    fn progress_or_rate_or_seeds_keep_waiting() {
        assert_eq!(dead_reason(&status("fetching", 0.01, Some(0), Some(0), Some(0)), Some(0), LATE), None);
        assert_eq!(
            dead_reason(&status("fetching", 0.0, Some(500_000), Some(0), Some(0)), Some(0), LATE),
            None
        );
        assert_eq!(dead_reason(&status("fetching", 0.0, Some(0), Some(4), Some(2)), Some(0), LATE), None);
        assert_eq!(dead_reason(&status("fetching", 0.0, Some(0), None, None), Some(0), LATE), None);
    }

    #[test]
    fn a_wait_counts_from_its_first_ask_and_starts_over_once_it_lapses() {
        let waits = PlayWaits::default();
        let t0 = Instant::now();
        assert_eq!(waits.waited("k", t0), Duration::ZERO);
        assert_eq!(waits.waited("k", t0 + Duration::from_secs(10)), Duration::from_secs(10));
        assert_eq!(waits.waited("other", t0 + Duration::from_secs(10)), Duration::ZERO);
        let later = t0 + Duration::from_secs(10) + WAIT_LAPSES_AFTER;
        assert_eq!(waits.waited("k", later), Duration::ZERO, "an add long after the last ask is a new wait");
    }
}
