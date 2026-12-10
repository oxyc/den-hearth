//! `tmdb:` ids on Scout's `stream` and Subtitles' `subtitles` resources.
//!
//! A catalog that names titles by TMDB id (den-atlas's `tmdb:` metas, for one) has a stock Stremio player ask for
//! `stream/movie/tmdb:550.json` or `stream/series/tmdb:1399:1:2.json`. Scout and Subtitles key everything on the
//! IMDb id, so the id is mapped here, before routing, and the request goes on as the `tt` request it stands for:
//! the same handler, the same list cache entry, the same build singleflight. Nothing is cached twice under two id
//! forms. A `tt` request never reaches the lookup: `find` tells it apart by the id segment's first bytes, before
//! anything is awaited or allocated.
//!
//! The mapping is TMDB's own `external_ids`, asked on Reel's client: of den-edge's shared TMDB cache when Reel's
//! `EDGE_URL` names one, so the answer is the record every device and Den Web already share, and of TMDB itself with
//! the install's TMDB key, else the server's, when it does not or den-edge gives no answer. Reel's client-taught id
//! pairs are not used: any caller can teach one, and a wrong pair here would put another title's streams on the
//! screen. Answers are kept in memory only, bounded by count:
//!  * a mapping for `MAPPED_FOR` — ids do not change; six months is as long as TMDB's terms let its data be kept;
//!  * TMDB's "no such title, or no IMDb id for it" for `UNKNOWN_FOR`, since a title can be added at any time;
//!  * no answer at all (no key, TMDB down or throttling) is not kept. Concurrent asks for one title share one
//!    lookup (`resolve`), and Reel's pause holds off a key TMDB told to wait.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hyper::{Response, StatusCode};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::Body;

/// How long a mapping is kept.
const MAPPED_FOR: Duration = Duration::from_secs(180 * 24 * 3600);
/// How long TMDB's "not there" is believed, and what a client is told to keep the empty answer for.
const UNKNOWN_FOR: Duration = Duration::from_secs(600);
const UNKNOWN_CACHE: &str = "public, max-age=600";
/// Titles kept at once. An entry is a few dozen bytes, so this is well under a megabyte.
const CAPACITY: usize = 16_384;
/// The longest id segment taken, as Scout bounds its own (`MAX_STREAM_ID_LEN`): one past it is passed on as it
/// came, to be refused there exactly as before.
const MAX_ID_LEN: usize = 64;

/// A title by its TMDB id. Films and series are numbered apart at TMDB, so the kind is part of the key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Title {
    pub series: bool,
    pub id: u32,
}

/// What a lookup came to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Mapped {
    Imdb(Arc<str>),
    /// TMDB answered: no such title, or no IMDb id for it.
    Unknown,
    /// Nothing could be asked, or nothing answered.
    Unavailable,
}

/// One lookup, owned so it can outlive the request that started it.
pub(crate) type Ask = Pin<Box<dyn Future<Output = Result<Option<String>, ()>> + Send>>;

#[derive(Clone)]
struct Kept {
    mapped: Mapped,
    until: Instant,
}

pub(crate) struct TmdbIds {
    kept: quick_cache::sync::Cache<Title, Kept>,
    flights: Mutex<HashMap<Title, watch::Receiver<Option<Mapped>>>>,
}

impl TmdbIds {
    pub(crate) fn new() -> Arc<TmdbIds> {
        Arc::new(TmdbIds { kept: quick_cache::sync::Cache::new(CAPACITY), flights: Mutex::default() })
    }

    /// The IMDb id `title` names. A kept answer is served at once; otherwise the lookup in flight for it is
    /// joined, or `ask` makes one. `ask` is called only when there is neither, and `None` from it (no key to
    /// ask with) is `Unavailable` without a lookup. The lookup runs on a task of its own, so a player that drops
    /// the request (Stremio races and cancels addon requests) neither cancels it nor leaves the others waiting.
    pub(crate) async fn resolve(self: &Arc<Self>, title: Title, ask: impl FnOnce() -> Option<Ask>) -> Mapped {
        if let Some(kept) = self.kept.get(&title) {
            if Instant::now() < kept.until {
                return kept.mapped;
            }
            self.kept.remove(&title);
        }
        let joined = lock(&self.flights).get(&title).cloned();
        let mut rx = match joined {
            Some(rx) => rx,
            // Built outside the lock: opening an install's config to find its key is not free.
            None => match ask() {
                None => return Mapped::Unavailable,
                Some(ask) => self.lead(title, ask),
            },
        };
        loop {
            if let Some(mapped) = rx.borrow().clone() {
                return mapped;
            }
            if rx.changed().await.is_err() {
                return rx.borrow().clone().unwrap_or(Mapped::Unavailable);
            }
        }
    }

    /// Start `ask` as `title`'s lookup, or join the one another request started while `ask` was being built.
    fn lead(self: &Arc<Self>, title: Title, ask: Ask) -> watch::Receiver<Option<Mapped>> {
        let mut flights = lock(&self.flights);
        if let Some(rx) = flights.get(&title) {
            return rx.clone();
        }
        let (tx, rx) = watch::channel(None);
        flights.insert(title, rx.clone());
        let done = FlightDone { ids: self.clone(), title };
        tokio::spawn(async move {
            let mapped = match ask.await {
                Ok(Some(imdb)) => Mapped::Imdb(imdb.into()),
                Ok(None) => Mapped::Unknown,
                Err(()) => Mapped::Unavailable,
            };
            let keep_for = match mapped {
                Mapped::Imdb(_) => Some(MAPPED_FOR),
                Mapped::Unknown => Some(UNKNOWN_FOR),
                Mapped::Unavailable => None,
            };
            // Kept before the flight is cleared, so a request arriving in between finds one or the other.
            if let Some(keep_for) = keep_for {
                done.ids
                    .kept
                    .insert(title, Kept { mapped: mapped.clone(), until: Instant::now() + keep_for });
            }
            drop(done);
            let _ = tx.send(Some(mapped));
        });
        rx
    }
}

/// Clears a title's flight however its task ends, a panic included: a flight left behind would hand every later
/// request for the title a channel nobody will ever send on.
struct FlightDone {
    ids: Arc<TmdbIds>,
    title: Title,
}

impl Drop for FlightDone {
    fn drop(&mut self) {
        lock(&self.ids.flights).remove(&self.title);
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// A Den addon resource path (`/<config>/stream/<type>/<id>…`) that names a title by TMDB id on the `stream` or
/// `subtitles` resource.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Named<'a> {
    pub title: Title,
    /// `stream` or `subtitles`.
    pub resource: &'a str,
    /// The path up to the id segment.
    before: &'a str,
    /// What follows the number in the id: `:<season>:<episode>` for an episode, else nothing.
    episode: String,
    /// The id segment's `.json`, if it carried one, and every segment after it (Subtitles' extras).
    after: String,
}

/// The `tmdb:` id `path` names, or `None` for any other path — every `tt` request included, which is told apart by
/// the id segment's first bytes. An id that is not `tmdb:<1–9 digits>` is `None` too, and goes on as it came to be
/// refused by the service as it was before.
pub(crate) fn find(path: &str) -> Option<Named<'_>> {
    let (_config, rest) = path.strip_prefix('/')?.split_once('/')?;
    let (resource, rest) = rest.split_once('/')?;
    if !matches!(resource, "stream" | "subtitles") {
        return None;
    }
    let (kind, id_and_tail) = rest.split_once('/')?;
    let (id_segment, tail) = match id_and_tail.split_once('/') {
        Some((id, tail)) => (id, Some(tail)),
        None => (id_and_tail, None),
    };
    // The whole cost of this module to a `tt` request: these bytes.
    if !id_segment.starts_with("tmdb") || id_segment.len() > MAX_ID_LEN * 3 {
        return None;
    }
    let series = match kind {
        "movie" => false,
        "series" => true,
        _ => return None,
    };
    let decoded = den_http::percent_decode_path(id_segment);
    if decoded.len() > MAX_ID_LEN {
        return None;
    }
    let (id, json) = match decoded.strip_suffix(".json") {
        Some(id) => (id, true),
        None => (decoded.as_str(), false),
    };
    let number = id.strip_prefix("tmdb:")?;
    let (number, episode) = match number.find(':') {
        Some(at) => (&number[..at], &number[at..]),
        None => (number, ""),
    };
    if !(1..=9).contains(&number.len()) || !number.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut after = String::from(if json { ".json" } else { "" });
    if let Some(tail) = tail {
        after.push('/');
        after.push_str(tail);
    }
    let before = &path[..path.len() - id_and_tail.len()];
    Some(Named {
        title: Title { series, id: number.parse().ok()? },
        resource,
        before,
        episode: episode.to_owned(),
        after,
    })
}

impl Named<'_> {
    /// The path with the IMDb id in place of the TMDB one: the request the `tt` form of the id makes.
    pub(crate) fn with_imdb(&self, imdb: &str) -> String {
        format!("{}{imdb}{}{}", self.before, self.episode, self.after)
    }

    /// The answer when there is no IMDb id to ask the service with: the empty list a `tt` id no source knows gets,
    /// kept by the client as long as TMDB's "not there" is believed here, or not at all, and marked degraded, when
    /// TMDB could not be asked.
    pub(crate) fn empty(&self, mapped: &Mapped) -> Response<Body> {
        let body = match self.resource {
            "stream" => serde_json::json!({"streams": []}),
            _ => serde_json::json!({"subtitles": []}),
        };
        let cache = if *mapped == Mapped::Unknown { UNKNOWN_CACHE } else { "no-store" };
        let mut resp = den_http::json(StatusCode::OK, &body, &[("cache-control", cache)]);
        if *mapped == Mapped::Unavailable {
            resp = den_http::degraded(resp, "tmdb_lookup");
        }
        den_http::cors_stamp(resp.headers_mut(), "X-Den-Degraded, ETag");
        resp
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    const FIGHT_CLUB: Title = Title { series: false, id: 550 };

    /// An `ask` that counts its lookups and answers `answer` once `gate` opens.
    fn asking(
        calls: &Arc<AtomicUsize>,
        gate: &Arc<tokio::sync::Semaphore>,
        answer: Result<Option<&'static str>, ()>,
    ) -> impl FnOnce() -> Option<Ask> {
        let (calls, gate) = (calls.clone(), gate.clone());
        move || {
            Some(Box::pin(async move {
                calls.fetch_add(1, SeqCst);
                let _open = gate.acquire().await;
                answer.map(|id| id.map(str::to_owned))
            }) as Ask)
        }
    }

    fn open() -> Arc<tokio::sync::Semaphore> {
        Arc::new(tokio::sync::Semaphore::new(1))
    }

    #[tokio::test(start_paused = true)]
    async fn a_mapping_is_kept_and_served_without_asking_again() {
        let ids = TmdbIds::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let first = ids.resolve(FIGHT_CLUB, asking(&calls, &open(), Ok(Some("tt0137523")))).await;
        assert_eq!(first, Mapped::Imdb("tt0137523".into()));
        tokio::time::advance(MAPPED_FOR - Duration::from_secs(1)).await;
        let again = ids.resolve(FIGHT_CLUB, || panic!("a kept mapping asked again")).await;
        assert_eq!(again, first);
        assert_eq!(calls.load(SeqCst), 1);
        // A series with the same number is another title.
        let series = Title { series: true, id: 550 };
        assert_eq!(ids.resolve(series, asking(&calls, &open(), Ok(None))).await, Mapped::Unknown);
        assert_eq!(calls.load(SeqCst), 2);
    }

    #[tokio::test]
    async fn concurrent_requests_for_one_title_share_one_lookup() {
        let ids = TmdbIds::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let waiting: Vec<_> = (0..8)
            .map(|_| {
                let (ids, ask) = (ids.clone(), asking(&calls, &gate, Ok(Some("tt0137523"))));
                tokio::spawn(async move { ids.resolve(FIGHT_CLUB, ask).await })
            })
            .collect();
        // Every request is parked on the one lookup before it answers.
        while calls.load(SeqCst) == 0 || lock(&ids.flights).is_empty() {
            tokio::task::yield_now().await;
        }
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        gate.add_permits(1);
        for task in waiting {
            assert_eq!(task.await.unwrap(), Mapped::Imdb("tt0137523".into()));
        }
        assert_eq!(calls.load(SeqCst), 1, "one lookup for eight requests");
        assert!(lock(&ids.flights).is_empty(), "the flight is cleared once it answers");
    }

    #[tokio::test]
    async fn a_dropped_request_does_not_cancel_the_lookup_others_wait_on() {
        let ids = TmdbIds::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let leader = {
            let (ids, ask) = (ids.clone(), asking(&calls, &gate, Ok(Some("tt0137523"))));
            tokio::spawn(async move { ids.resolve(FIGHT_CLUB, ask).await })
        };
        while calls.load(SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        leader.abort();
        let follower = {
            let ids = ids.clone();
            tokio::spawn(async move { ids.resolve(FIGHT_CLUB, || panic!("a second lookup started")).await })
        };
        gate.add_permits(1);
        assert_eq!(follower.await.unwrap(), Mapped::Imdb("tt0137523".into()));
        assert_eq!(calls.load(SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn tmdb_s_not_there_is_believed_briefly_and_no_answer_not_at_all() {
        let ids = TmdbIds::new();
        let calls = Arc::new(AtomicUsize::new(0));
        assert_eq!(ids.resolve(FIGHT_CLUB, asking(&calls, &open(), Ok(None))).await, Mapped::Unknown);
        tokio::time::advance(UNKNOWN_FOR - Duration::from_secs(1)).await;
        assert_eq!(ids.resolve(FIGHT_CLUB, || panic!("asked inside the window")).await, Mapped::Unknown);
        tokio::time::advance(Duration::from_secs(2)).await;
        let found = ids.resolve(FIGHT_CLUB, asking(&calls, &open(), Ok(Some("tt0137523")))).await;
        assert_eq!(found, Mapped::Imdb("tt0137523".into()), "asked again once the window passed");
        assert_eq!(calls.load(SeqCst), 2);

        let other = Title { series: false, id: 551 };
        assert_eq!(ids.resolve(other, asking(&calls, &open(), Err(()))).await, Mapped::Unavailable);
        assert_eq!(
            ids.resolve(other, asking(&calls, &open(), Ok(Some("tt1")))).await,
            Mapped::Imdb("tt1".into())
        );
        assert_eq!(calls.load(SeqCst), 4, "a lookup that got no answer is not kept");
        // No key to ask with: no lookup at all.
        let third = Title { series: false, id: 552 };
        assert_eq!(ids.resolve(third, || None).await, Mapped::Unavailable);
    }

    #[test]
    fn a_tmdb_id_is_found_in_every_path_shape_and_mapped_to_the_tt_request() {
        let cases = [
            ("/CFG/stream/movie/tmdb:550.json", false, 550, "/CFG/stream/movie/tt0137523.json"),
            ("/CFG/stream/series/tmdb:1399:1:2.json", true, 1399, "/CFG/stream/series/tt0137523:1:2.json"),
            (
                "/CFG/stream/series/tmdb%3A1399%3A1%3A2.json",
                true,
                1399,
                "/CFG/stream/series/tt0137523:1:2.json",
            ),
            ("/CFG/subtitles/movie/tmdb:550.json", false, 550, "/CFG/subtitles/movie/tt0137523.json"),
            (
                "/CFG/subtitles/series/tmdb:1399:1:2/filename=a.mkv&videoSize=1.json",
                true,
                1399,
                "/CFG/subtitles/series/tt0137523:1:2/filename=a.mkv&videoSize=1.json",
            ),
        ];
        for (path, series, id, mapped) in cases {
            let named = find(path).unwrap_or_else(|| panic!("not found: {path}"));
            assert_eq!(named.title, Title { series, id }, "{path}");
            assert_eq!(named.with_imdb("tt0137523"), mapped, "{path}");
        }
        assert_eq!(find("/CFG/subtitles/movie/tmdb:550.json").unwrap().resource, "subtitles");
    }

    #[test]
    fn every_other_path_goes_on_as_it_came() {
        for path in [
            "/CFG/stream/movie/tt0137523.json",
            "/CFG/stream/series/tt0944947:1:2.json",
            "/CFG/subtitles/movie/tt0137523/videoHash=ab.json",
            "/CFG/meta/movie/tmdb:550.json",
            "/CFG/play/movie/tmdb:550.json",
            "/CFG/stream/anime/tmdb:550.json",
            "/CFG/stream/movie/tmdb:.json",
            "/CFG/stream/movie/tmdb:abc.json",
            "/CFG/stream/movie/tmdb:1234567890.json",
            "/CFG/stream/movie/tmdb550.json",
            "/a/b/stream/movie/tmdb:550.json",
            "/stream/movie/tmdb:550.json",
            "/subtitles/movie/tmdb:550/videoHash=ab.json",
            "/p/ticket",
            "/",
            "",
        ] {
            assert_eq!(find(path), None, "{path}");
        }
        let long = format!("/CFG/stream/series/tmdb:1:{}1:1.json", "0".repeat(60));
        assert_eq!(find(&long), None, "an id past Scout's own length cap is Scout's to refuse");
    }

    #[tokio::test]
    async fn the_empty_answer_says_how_long_it_holds() {
        use http_body_util::BodyExt;
        let named = find("/CFG/stream/movie/tmdb:550.json").unwrap();
        let unknown = named.empty(&Mapped::Unknown);
        assert_eq!(unknown.headers()["cache-control"], UNKNOWN_CACHE);
        assert!(unknown.headers().get("x-den-degraded").is_none());
        assert_eq!(unknown.headers()["access-control-allow-origin"], "*");
        assert_eq!(&unknown.into_body().collect().await.unwrap().to_bytes()[..], br#"{"streams":[]}"#);
        let unavailable = named.empty(&Mapped::Unavailable);
        assert_eq!(unavailable.headers()["cache-control"], "no-store");
        assert_eq!(unavailable.headers()["x-den-degraded"], "tmdb_lookup");
        let subs = find("/CFG/subtitles/movie/tmdb:550.json").unwrap().empty(&Mapped::Unknown);
        assert_eq!(&subs.into_body().collect().await.unwrap().to_bytes()[..], br#"{"subtitles":[]}"#);
    }
}
