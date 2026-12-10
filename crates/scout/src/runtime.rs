//! Mutable state shared by every Scout handler hosted in one Hearth process.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use crate::addbudget::{AddBudget, ADD_BUDGET_LIMIT, ADD_BUDGET_WINDOW};
use crate::indexer_health::IndexerHealth;
use crate::metrics::{new_metric_set, MetricSet};
use crate::publication::{Authority, Publication, PublicationFence};
#[cfg(feature = "debrid")]
use crate::scrape::Doer;
#[cfg(feature = "debrid")]
use crate::stores::torbox::TorboxRuntime;

/// Maximum number of distinct stream-list builds admitted across one hosted Scout runtime.
///
/// A list build fans out to indexers and debrid cache checks, retains the decoded config and result set, and
/// deliberately survives the request that started it. Sixteen leaves room for an ordinary household burst while
/// putting a hard ceiling under hostile unique-key cancellation traffic. Duplicate keys do not consume another
/// slot: the handler checks its flight map before asking this gate.
pub(crate) const MAX_CONCURRENT_LIST_BUILDS: usize = 16;

/// Maximum number of scraper response bodies buffered across every Scout handler in this process.
///
/// Hearth admits at most 48 bulk requests and Scout admits at most 16 distinct list builds. A build normally fans
/// out to seven sources, each allowed a 2 MiB body, so bounding builds alone still permits roughly 224 MiB of raw
/// scraper responses. Twenty-four requests cap that part of the working set near 48 MiB while retaining more
/// parallelism than the list-build limit. Tokio's semaphore wakes waiters in FIFO order; the outer Hearth and list
/// admission bounds keep its waiter set finite.
pub(crate) const MAX_CONCURRENT_SCRAPER_REQUESTS: usize = 24;

/// One origin may use at most half of the process-wide response-body ceiling. The per-origin permit is acquired
/// first, so requests queued behind one blackholed origin hold no global capacity and another origin retains twelve
/// slots. Twelve also keeps a healthy 24-episode season to two waves rather than imposing three under one deadline.
pub(crate) const MAX_CONCURRENT_SCRAPER_REQUESTS_PER_ORIGIN: usize = 12;
const MAX_TRACKED_SCRAPER_ORIGINS: usize = 256;

/// Maximum number of post-response late-source diagnostics retained by one hosted Scout runtime.
///
/// These tasks are observation only: they await sources the viewer did not wait for, cache-check the bounded
/// candidate set, and report whether its leader would have changed. They must never compete with a foreground
/// list for admission or make a viewer wait. Eight preserves useful samples across an ordinary burst while
/// bounding retained candidates to `8 * MAX_SEEDS`; excess diagnostics are skipped rather than queued.
pub(crate) const MAX_CONCURRENT_LATE_DIAGNOSTICS: usize = 8;

/// Told of each episode a viewer starts playing through a play route: its IMDb id, season and episode.
pub type PlayObserver = Arc<dyn Fn(&str, u32, u32) + Send + Sync>;

/// Explicit owner for budgets, counters, and provider coordination.
pub struct ScoutRuntime {
    id: u64,
    add_budget: Mutex<Arc<AddBudget>>,
    metrics: Arc<MetricSet>,
    list_builds: Arc<Semaphore>,
    scraper_requests: Arc<Semaphore>,
    scraper_origins: Mutex<HashMap<String, Arc<Semaphore>>>,
    pub(crate) indexer_health: IndexerHealth,
    publications: Arc<PublicationFence>,
    late_diagnostics: Arc<Semaphore>,
    #[cfg(feature = "debrid")]
    pub(crate) torbox: TorboxRuntime,
    play_observer: std::sync::OnceLock<PlayObserver>,
    /// Consecutive fully-degraded list builds (every indexer failed), reset by any build in which one answered.
    /// Surfaced on /health so a scrape outage, which otherwise looks like empty stream lists, is visible to a
    /// monitor. Held here rather than per handler: every handler of one process asks the same upstreams, and
    /// Hearth's `/health` reads one of them while clients list through another (`/den`).
    pub(crate) scrape_fails: AtomicI32,
    /// Consecutive builds a source missed (coverage incomplete), total failures included. Surfaced on /health as a
    /// state, never a count: a count that rises per build is a timeline of when the household browses.
    pub(crate) partial_builds: AtomicI32,
    /// `handler::REBUILD_COOLOFF`, in milliseconds; only a dependant's test shortens it.
    rebuild_cooloff_ms: AtomicU64,
}

/// One admitted list build. Dropping it returns the slot even when the detached task panics or is aborted.
pub(crate) struct ListBuildAdmission {
    _permit: OwnedSemaphorePermit,
    metrics: Arc<MetricSet>,
}

/// One scraper request admitted process-wide. It covers the response read and decode performed by `scrape`.
pub(crate) struct ScraperRequestAdmission {
    _permit: OwnedSemaphorePermit,
    _origin_permit: Option<OwnedSemaphorePermit>,
    metrics: Arc<MetricSet>,
}

/// One admitted post-response late-source diagnostic. Dropping it returns the slot on completion, timeout,
/// cancellation, panic, or runtime shutdown.
pub(crate) struct LateDiagnosticAdmission {
    _permit: OwnedSemaphorePermit,
    metrics: Arc<MetricSet>,
}

impl Drop for ScraperRequestAdmission {
    fn drop(&mut self) {
        self.metrics.scraper_request_active.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Drop for ListBuildAdmission {
    fn drop(&mut self) {
        self.metrics.list_build_active.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Drop for LateDiagnosticAdmission {
    fn drop(&mut self) {
        self.metrics.late_diagnostic_active.fetch_sub(1, Ordering::Relaxed);
    }
}

impl ScoutRuntime {
    pub fn new() -> Arc<Self> {
        Self::build_with_limits(MAX_CONCURRENT_LIST_BUILDS, MAX_CONCURRENT_SCRAPER_REQUESTS)
    }

    #[cfg(test)]
    fn with_list_build_limit(list_build_limit: usize) -> Arc<Self> {
        Self::build_with_limits(list_build_limit, MAX_CONCURRENT_SCRAPER_REQUESTS)
    }

    fn build_with_limits(list_build_limit: usize, scraper_request_limit: usize) -> Arc<Self> {
        Self::with_components(
            list_build_limit,
            scraper_request_limit,
            MAX_CONCURRENT_LATE_DIAGNOSTICS,
            #[cfg(feature = "debrid")]
            TorboxRuntime::new(),
        )
    }

    fn with_components(
        list_build_limit: usize,
        scraper_request_limit: usize,
        late_diagnostic_limit: usize,
        #[cfg(feature = "debrid")] torbox: TorboxRuntime,
    ) -> Arc<Self> {
        Arc::new(Self {
            id: NEXT_RUNTIME_ID
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
                .expect("ScoutRuntime id space exhausted"),
            add_budget: Mutex::new(Arc::new(AddBudget::new(ADD_BUDGET_WINDOW, ADD_BUDGET_LIMIT))),
            metrics: Arc::new(new_metric_set()),
            list_builds: Arc::new(Semaphore::new(list_build_limit)),
            scraper_requests: Arc::new(Semaphore::new(scraper_request_limit)),
            scraper_origins: Mutex::new(HashMap::new()),
            indexer_health: IndexerHealth::default(),
            publications: Arc::new(PublicationFence::default()),
            late_diagnostics: Arc::new(Semaphore::new(late_diagnostic_limit)),
            #[cfg(feature = "debrid")]
            torbox,
            play_observer: std::sync::OnceLock::new(),
            scrape_fails: AtomicI32::new(0),
            partial_builds: AtomicI32::new(0),
            rebuild_cooloff_ms: AtomicU64::new(crate::handler::REBUILD_COOLOFF.as_millis() as u64),
        })
    }

    /// How long a list key waits after a build in which no indexer answered before it is rebuilt again.
    pub(crate) fn rebuild_cooloff(&self) -> Duration {
        Duration::from_millis(self.rebuild_cooloff_ms.load(Ordering::Relaxed))
    }

    /// Shortens the cool-off after a degraded build and both recovery-probe windows, so a dependant's outage test
    /// can watch recovery in seconds instead of waiting out the production minute and half-minute.
    #[cfg(feature = "test-support")]
    pub fn shorten_recovery_for_test(&self, rebuild_cooloff: Duration, torbox_probe_every: Duration) {
        self.rebuild_cooloff_ms.store(rebuild_cooloff.as_millis() as u64, Ordering::Relaxed);
        #[cfg(feature = "debrid")]
        self.torbox.health.set_probe_every(torbox_probe_every);
        self.indexer_health.set_probe_every(torbox_probe_every);
    }

    /// Report every episode play this runtime's handlers serve to `observer`. Set once; a later call is ignored.
    pub fn observe_plays(&self, observer: PlayObserver) {
        let _ = self.play_observer.set(observer);
    }

    /// Start the one low-rate TorBox public-status refresh for this process. It is deliberately separate from
    /// every play, probe, and list build: status.torbox.app being slow or unavailable must never slow playback.
    #[cfg(feature = "debrid")]
    pub fn start_torbox_public_status(&self, client: Arc<dyn Doer>) {
        self.torbox.public_status.start(client);
    }

    /// Leaves TorBox's health as Scout's own calls would: `down` fails enough calls in a row to call it down, else
    /// one answer arrives slowly. For a dependant's tests, which cannot make TorBox's real API fail.
    #[cfg(all(feature = "test-support", feature = "debrid"))]
    pub fn torbox_health_for_test(&self, down: bool) {
        use crate::stores::torbox::health::{CallOutcome, DOWN_AFTER, SLOW_ANSWER};
        let health = &self.torbox.health;
        if down {
            for _ in 0..DOWN_AFTER {
                health.record(CallOutcome::Failed("timeout"), Instant::now());
            }
        } else {
            health.record(CallOutcome::Answered(SLOW_ANSWER), Instant::now());
        }
    }

    /// Put the cached TorBox public page into one of its controlled states for a dependent's health tests.
    #[cfg(all(feature = "test-support", feature = "debrid"))]
    pub fn torbox_public_status_for_test(&self, state: &str) {
        self.torbox.public_status.record_for_test(state);
    }

    pub(crate) fn played(&self, imdb: &str, season: u32, episode: u32) {
        if let Some(observer) = self.play_observer.get() {
            observer(imdb, season, episode);
        }
    }

    /// Fair, cancellation-safe admission for one real scraper request. The caller's absolute list-build deadline
    /// bounds both this wait and the request made under the returned guard. Dropping the wait future removes it
    /// from Tokio's FIFO queue; dropping the guard returns the permit on success, error, timeout, panic, or abort.
    pub(crate) async fn admit_scraper_request_until(
        &self,
        origin: &str,
        deadline: Instant,
    ) -> Option<ScraperRequestAdmission> {
        let origin_slots = {
            let mut origins = self.scraper_origins.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(slots) = origins.get(origin) {
                Some(Arc::clone(slots))
            } else {
                // Only evict an idle semaphore: owned permits and queued acquisitions retain another Arc. If all
                // tracked origins are live, the uncommon overflow falls back to the global ceiling rather than
                // growing memory or creating two independent semaphores for one origin.
                if origins.len() >= MAX_TRACKED_SCRAPER_ORIGINS {
                    if let Some(idle) = origins
                        .iter()
                        .find(|(_, slots)| Arc::strong_count(slots) == 1)
                        .map(|(key, _)| key.clone())
                    {
                        origins.remove(&idle);
                    }
                }
                if origins.len() < MAX_TRACKED_SCRAPER_ORIGINS {
                    let slots = Arc::new(Semaphore::new(MAX_CONCURRENT_SCRAPER_REQUESTS_PER_ORIGIN));
                    origins.insert(origin.to_owned(), Arc::clone(&slots));
                    Some(slots)
                } else {
                    None
                }
            }
        };
        let origin_permit = match origin_slots {
            Some(slots) => Some(
                tokio::time::timeout_at(deadline, slots.acquire_owned())
                    .await
                    .ok()?
                    .expect("the scraper origin semaphore is never closed"),
            ),
            None => None,
        };
        let permit = tokio::time::timeout_at(deadline, Arc::clone(&self.scraper_requests).acquire_owned())
            .await
            .ok()?
            .expect("the scraper request semaphore is never closed");
        self.metrics.scraper_request_admitted.fetch_add(1, Ordering::Relaxed);
        self.metrics.scraper_request_active.fetch_add(1, Ordering::Relaxed);
        Some(ScraperRequestAdmission {
            _permit: permit,
            _origin_permit: origin_permit,
            metrics: Arc::clone(&self.metrics),
        })
    }

    /// Nonblocking admission for a new, distinct list build. The caller must first check whether its key already
    /// has a flight to join, and must keep the returned guard in the detached task for the build's whole lifetime.
    pub(crate) fn try_admit_list_build(&self) -> Option<ListBuildAdmission> {
        match Arc::clone(&self.list_builds).try_acquire_owned() {
            Ok(permit) => {
                self.metrics.list_build_admitted.fetch_add(1, Ordering::Relaxed);
                self.metrics.list_build_active.fetch_add(1, Ordering::Relaxed);
                Some(ListBuildAdmission { _permit: permit, metrics: Arc::clone(&self.metrics) })
            }
            Err(_) => {
                self.metrics.list_build_refused.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Orders eventual cache writes for overlapping work by freshness authority, then admission generation. The
    /// namespace distinguishes list entries from provider answers; the runtime scopes hosted Scout instances.
    pub(crate) fn begin_publication(&self, namespace: &str, key: &str, fresh: bool) -> Publication {
        let authority = if fresh { Authority::Fresh } else { Authority::Ordinary };
        self.publications.begin(format!("{namespace}:{key}"), authority)
    }

    /// Nonblocking admission for diagnostic-only work after an early response. Refusal deliberately creates no
    /// waiter and cannot affect foreground list admission or response latency.
    pub(crate) fn try_admit_late_diagnostic(&self) -> Option<LateDiagnosticAdmission> {
        match Arc::clone(&self.late_diagnostics).try_acquire_owned() {
            Ok(permit) => {
                self.metrics.late_diagnostic_admitted.fetch_add(1, Ordering::Relaxed);
                self.metrics.late_diagnostic_active.fetch_add(1, Ordering::Relaxed);
                Some(LateDiagnosticAdmission { _permit: permit, metrics: Arc::clone(&self.metrics) })
            }
            Err(_) => {
                self.metrics.late_diagnostic_refused.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn new_with_list_build_limit(list_build_limit: usize) -> Arc<Self> {
        Self::with_list_build_limit(list_build_limit)
    }

    #[cfg(test)]
    pub(crate) fn new_with_limits(list_build_limit: usize, scraper_request_limit: usize) -> Arc<Self> {
        Self::build_with_limits(list_build_limit, scraper_request_limit)
    }

    #[cfg(test)]
    pub(crate) fn new_with_late_diagnostic_limit(late_diagnostic_limit: usize) -> Arc<Self> {
        Self::with_components(
            MAX_CONCURRENT_LIST_BUILDS,
            MAX_CONCURRENT_SCRAPER_REQUESTS,
            late_diagnostic_limit,
            #[cfg(feature = "debrid")]
            TorboxRuntime::new(),
        )
    }

    #[cfg(all(test, feature = "debrid"))]
    pub(crate) fn new_with_account_listing_limit(account_listing_limit: usize) -> Arc<Self> {
        Self::with_components(
            MAX_CONCURRENT_LIST_BUILDS,
            MAX_CONCURRENT_SCRAPER_REQUESTS,
            MAX_CONCURRENT_LATE_DIAGNOSTICS,
            TorboxRuntime::new_with_listing_limit(account_listing_limit),
        )
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) fn add_budget(&self) -> Arc<AddBudget> {
        Arc::clone(&self.add_budget.lock().unwrap_or_else(PoisonError::into_inner))
    }

    pub(crate) fn metrics(&self) -> Arc<MetricSet> {
        Arc::clone(&self.metrics)
    }

    pub(crate) fn set_play_reserve(&self, reserve: i64) {
        self.add_budget().reserve.store(reserve, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn replace_add_budget(&self, budget: Arc<AddBudget>) -> Arc<AddBudget> {
        std::mem::replace(&mut *self.add_budget.lock().unwrap_or_else(PoisonError::into_inner), budget)
    }
}

// A runtime id is also a namespace for process-wide flights and batchers. Do not derive it from the Arc's
// address: after the last owner drops, the allocator may reuse that address while an old detached call is still
// removing its key. Exhausting this counter is preferable to ever reusing a namespace.
static NEXT_RUNTIME_ID: AtomicU64 = AtomicU64::new(1);

static SHARED_RUNTIME: LazyLock<Arc<ScoutRuntime>> = LazyLock::new(ScoutRuntime::new);

tokio::task_local! {
    static ACTIVE_RUNTIME: Arc<ScoutRuntime>;
}

pub(crate) fn current_runtime() -> Arc<ScoutRuntime> {
    ACTIVE_RUNTIME.try_with(Arc::clone).unwrap_or_else(|_| Arc::clone(&SHARED_RUNTIME))
}

pub(crate) async fn scope<T>(runtime: Arc<ScoutRuntime>, future: impl Future<Output = T>) -> T {
    ACTIVE_RUNTIME.scope(runtime, future).await
}

/// Compatibility default for callers that have not adopted `build_deps_with_runtime` yet.
pub fn shared_runtime() -> Arc<ScoutRuntime> {
    Arc::clone(&SHARED_RUNTIME)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::DetachedFlight;
    use std::time::Duration;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn detached_flights_are_namespaced_by_owner_and_preserve_the_owner() {
        let first = ScoutRuntime::new();
        let second = ScoutRuntime::new();
        let flight = Arc::new(DetachedFlight::new("runtime owner test"));
        let rendezvous = Arc::new(tokio::sync::Barrier::new(3));

        let run = |runtime: Arc<ScoutRuntime>| {
            let flight = flight.clone();
            let rendezvous = rendezvous.clone();
            tokio::spawn(scope(runtime, async move {
                flight
                    .run("same key", || async move {
                        rendezvous.wait().await;
                        current_runtime().id()
                    })
                    .await
            }))
        };
        let first_flight = run(first.clone());
        let second_flight = run(second.clone());

        tokio::time::timeout(Duration::from_secs(1), rendezvous.wait())
            .await
            .expect("both owners must start independent work for the same flight key");
        let (first_answer, second_answer) = tokio::join!(first_flight, second_flight);
        assert_eq!(first_answer.unwrap(), (Some(first.id()), false));
        assert_eq!(second_answer.unwrap(), (Some(second.id()), false));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn runtime_clones_share_a_flight_and_budget() {
        let runtime = ScoutRuntime::new();
        let runtime_clone = runtime.clone();
        assert!(Arc::ptr_eq(&runtime.add_budget(), &runtime_clone.add_budget()));
        runtime.add_budget().take("clone-account", false);
        assert_eq!(runtime.add_budget().remaining("clone-account"), ADD_BUDGET_LIMIT - 1);
        assert_eq!(runtime_clone.add_budget().remaining("clone-account"), ADD_BUDGET_LIMIT - 1);

        let flight = Arc::new(DetachedFlight::new("runtime clone test"));
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let executions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let run = |owner: Arc<ScoutRuntime>| {
            let flight = flight.clone();
            let release = release.clone();
            let executions = executions.clone();
            tokio::spawn(scope(owner, async move {
                flight
                    .run("same key", || async move {
                        executions.fetch_add(1, Ordering::SeqCst);
                        release.acquire().await.unwrap().forget();
                        current_runtime().id()
                    })
                    .await
            }))
        };
        let first = run(runtime.clone());

        tokio::time::timeout(Duration::from_secs(1), async {
            while executions.load(Ordering::SeqCst) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the leader must start");
        let second = run(runtime_clone);
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let joined = scope(runtime.clone(), async { flight.joiners("same key") }).await;
                if joined == Some(1) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the runtime clone must join the owner's existing flight");

        release.add_permits(1);
        let (first_answer, second_answer) = tokio::join!(first, second);
        assert_eq!(executions.load(Ordering::SeqCst), 1);
        assert_eq!(first_answer.unwrap(), (Some(runtime.id()), true));
        assert_eq!(second_answer.unwrap(), (Some(runtime.id()), true));
    }

    #[tokio::test]
    async fn admitted_detached_flight_returns_slot_after_timed_work() {
        let runtime = ScoutRuntime::new();
        let flight = DetachedFlight::new("timed admission test");
        let slots = Arc::new(Semaphore::new(1));
        let answer = scope(runtime, async {
            flight
                .run_admitted("timed", &slots, || async {
                    tokio::time::timeout(Duration::from_millis(10), std::future::pending::<()>())
                        .await
                        .is_err()
                })
                .await
        })
        .await;
        assert_eq!(answer, Some((Some(true), false)));
        assert_eq!(flight.active(), 0, "timed work leaked its flight key");
        assert_eq!(slots.available_permits(), 1, "timed work leaked its admission permit");
    }

    #[tokio::test]
    async fn late_diagnostic_admission_never_queues_and_recovers_after_cancellation() {
        let runtime = ScoutRuntime::new_with_late_diagnostic_limit(1);
        let first = runtime.try_admit_late_diagnostic().expect("the first diagnostic is admitted");
        assert!(runtime.try_admit_late_diagnostic().is_none(), "a second diagnostic queued past the bound");
        assert_eq!(runtime.metrics().late_diagnostic_active.load(Ordering::SeqCst), 1);
        drop(first);
        assert_eq!(runtime.metrics().late_diagnostic_active.load(Ordering::SeqCst), 0);

        let entered = Arc::new(tokio::sync::Barrier::new(2));
        let owner = tokio::spawn({
            let runtime = runtime.clone();
            let entered = entered.clone();
            async move {
                let _admission = runtime.try_admit_late_diagnostic().expect("the replacement is admitted");
                entered.wait().await;
                std::future::pending::<()>().await;
            }
        });
        entered.wait().await;
        assert_eq!(runtime.metrics().late_diagnostic_active.load(Ordering::SeqCst), 1);
        owner.abort();
        assert!(owner.await.unwrap_err().is_cancelled());
        assert_eq!(runtime.metrics().late_diagnostic_active.load(Ordering::SeqCst), 0);
        drop(runtime.try_admit_late_diagnostic().expect("cancellation leaked the only diagnostic permit"));
    }

    #[tokio::test]
    async fn scraper_admission_recovers_after_wait_timeout_and_owner_cancellation() {
        let runtime = ScoutRuntime::new_with_limits(MAX_CONCURRENT_LIST_BUILDS, 1);
        let held = runtime
            .admit_scraper_request_until("one.example", Instant::now() + Duration::from_secs(1))
            .await
            .expect("the first scraper request is admitted");

        assert!(
            runtime
                .admit_scraper_request_until("one.example", Instant::now() + Duration::from_millis(10))
                .await
                .is_none(),
            "a queued scraper request outlived its deadline"
        );
        assert_eq!(runtime.metrics().scraper_request_active.load(Ordering::SeqCst), 1);

        drop(held);
        let recovered = runtime
            .admit_scraper_request_until("one.example", Instant::now() + Duration::from_secs(1))
            .await
            .expect("the timed-out waiter leaked or stole the only permit");
        assert_eq!(runtime.metrics().scraper_request_active.load(Ordering::SeqCst), 1);
        drop(recovered);
        assert_eq!(runtime.metrics().scraper_request_active.load(Ordering::SeqCst), 0);

        let entered = Arc::new(tokio::sync::Barrier::new(2));
        let owner = tokio::spawn({
            let runtime = runtime.clone();
            let entered = entered.clone();
            async move {
                let _permit = runtime
                    .admit_scraper_request_until("one.example", Instant::now() + Duration::from_secs(1))
                    .await
                    .expect("the cancellable owner is admitted");
                entered.wait().await;
                std::future::pending::<()>().await;
            }
        });
        entered.wait().await;
        assert_eq!(runtime.metrics().scraper_request_active.load(Ordering::SeqCst), 1);
        owner.abort();
        assert!(owner.await.unwrap_err().is_cancelled());
        assert_eq!(
            runtime.metrics().scraper_request_active.load(Ordering::SeqCst),
            0,
            "canceling admitted work leaked its permit"
        );
        let final_request = runtime
            .admit_scraper_request_until("one.example", Instant::now() + Duration::from_secs(1))
            .await
            .expect("the canceled owner leaked the only permit");
        drop(final_request);
    }

    #[tokio::test]
    async fn one_origin_cannot_occupy_the_global_scraper_ceiling() {
        let runtime =
            ScoutRuntime::new_with_limits(MAX_CONCURRENT_LIST_BUILDS, MAX_CONCURRENT_SCRAPER_REQUESTS);
        let deadline = || Instant::now() + Duration::from_secs(2);
        let mut held = Vec::new();
        for _ in 0..MAX_CONCURRENT_SCRAPER_REQUESTS_PER_ORIGIN {
            held.push(
                runtime
                    .admit_scraper_request_until("dead.example", deadline())
                    .await
                    .expect("the per-origin allowance was not admitted"),
            );
        }

        let queued = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.admit_scraper_request_until("dead.example", deadline()).await }
        });
        tokio::task::yield_now().await;
        assert!(!queued.is_finished(), "the dead origin exceeded its own ceiling");

        let mut healthy = Vec::new();
        for _ in 0..MAX_CONCURRENT_SCRAPER_REQUESTS_PER_ORIGIN {
            healthy.push(
                runtime
                    .admit_scraper_request_until("healthy.example", deadline())
                    .await
                    .expect("the dead origin consumed a healthy origin's reserved half"),
            );
        }
        assert_eq!(
            runtime.metrics().scraper_request_active.load(Ordering::SeqCst),
            MAX_CONCURRENT_SCRAPER_REQUESTS as i64
        );
        drop(healthy);
        queued.abort();
        assert!(matches!(queued.await, Err(error) if error.is_cancelled()));
        drop(held);
        assert_eq!(runtime.metrics().scraper_request_active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn two_blackholed_origins_can_transiently_fill_the_global_pool() {
        let runtime =
            ScoutRuntime::new_with_limits(MAX_CONCURRENT_LIST_BUILDS, MAX_CONCURRENT_SCRAPER_REQUESTS);
        let deadline = || Instant::now() + Duration::from_secs(2);
        let mut held = Vec::new();
        for origin in ["dead-one.example", "dead-two.example"] {
            for _ in 0..MAX_CONCURRENT_SCRAPER_REQUESTS_PER_ORIGIN {
                held.push(
                    runtime
                        .admit_scraper_request_until(origin, deadline())
                        .await
                        .expect("the per-origin allowance was not admitted"),
                );
            }
        }

        assert_eq!(runtime.metrics().scraper_request_active.load(Ordering::SeqCst), 24);
        let healthy = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.admit_scraper_request_until("healthy.example", deadline()).await }
        });
        tokio::task::yield_now().await;
        assert!(!healthy.is_finished(), "two saturated origins unexpectedly left a global permit");

        drop(held.pop());
        let healthy =
            healthy.await.expect("healthy admission task panicked").expect("healthy admission timed out");
        drop(healthy);
        drop(held);
        assert_eq!(runtime.metrics().scraper_request_active.load(Ordering::SeqCst), 0);
    }
}
