//! Go: `internal/scout/indexerconfig_test.go`, less its minting tests: scout no longer mints indexer configs.

use std::time::Duration;

use async_trait::async_trait;

use crate::config::Indexer;
use crate::indexerconfig::UnaskableScraper;
use crate::rank::RawStream;
use crate::scrape::{scrape_all, DoError, ScrapeQuery, Scraper};

struct Answered;

#[async_trait]
impl Scraper for Answered {
    fn id(&self) -> Indexer {
        Indexer("torrentio".into())
    }
    async fn scrape(&self, _q: &ScrapeQuery) -> Result<Vec<RawStream>, DoError> {
        Ok(vec![])
    }
}

// A transient failure to address an indexer COUNTS as an indexer that did not answer, so an empty list stays
// non-authoritative. Only a permanently unconfigured one is excused from the quorum.
#[tokio::test]
async fn unaskable_scraper_transient_still_counts_in_the_quorum() {
    let budget = Duration::from_millis(50);
    let answered: std::sync::Arc<dyn Scraper> = std::sync::Arc::new(Answered);

    let unconfigured: Vec<std::sync::Arc<dyn Scraper>> = vec![
        std::sync::Arc::clone(&answered),
        std::sync::Arc::new(UnaskableScraper { indexer: Indexer("mediafusion".into()), transient: false }),
    ];
    let (_, ok, _) = scrape_all(&unconfigured, &ScrapeQuery::default(), budget).await;
    assert!(ok, "an unconfigured indexer must not make an empty result look like an outage");

    let outage: Vec<std::sync::Arc<dyn Scraper>> = vec![
        std::sync::Arc::clone(&answered),
        std::sync::Arc::new(UnaskableScraper { indexer: Indexer("mediafusion".into()), transient: true }),
    ];
    let (_, ok, _) = scrape_all(&outage, &ScrapeQuery::default(), budget).await;
    assert!(!ok, "an indexer that could not be reached must leave the empty result non-authoritative");

    // Asking NOBODY is not an answer either, and this is the case the excuse above can reach on its own.
    // Every unaskable indexer is excused from the quorum, so a list of nothing but unaskable indexers
    // excuses everyone and the empty result comes back authoritative — a confident "nobody has this",
    // cached for five minutes on the device and up to a day on any later error, from an install that
    // made no request at all.
    let nobody: Vec<std::sync::Arc<dyn Scraper>> = vec![
        std::sync::Arc::new(UnaskableScraper { indexer: Indexer("comet".into()), transient: false }),
        std::sync::Arc::new(UnaskableScraper { indexer: Indexer("mediafusion".into()), transient: false }),
    ];
    let (_, ok, _) = scrape_all(&nobody, &ScrapeQuery::default(), budget).await;
    assert!(
        !ok,
        "every indexer unaskable: an empty result must not be authoritative — nothing was asked, so nothing answered"
    );
}

// Not in the Go suite, which relies on `singleflight.Group`. `Flight` is the port of it, and these pin what the
// callers rely on: concurrent callers share one run and its result, and nothing outlives the flight, an error
// included.
#[tokio::test(start_paused = true)]
async fn flight_shares_concurrent_calls_and_does_not_keep_an_error() {
    use crate::indexerconfig::Flight;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let flight: Arc<Flight<Result<u32, String>>> = Arc::new(Flight::new());
    let runs = Arc::new(AtomicUsize::new(0));
    let callers: Vec<_> = (0..8)
        .map(|_| {
            let (flight, runs) = (Arc::clone(&flight), Arc::clone(&runs));
            tokio::spawn(async move {
                flight
                    .run("k", async {
                        runs.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        Err::<u32, String>("boom".into())
                    })
                    .await
            })
        })
        .collect();
    for c in callers {
        assert_eq!(
            c.await.expect("caller"),
            Err("boom".to_owned()),
            "a caller did not get the shared result"
        );
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1, "concurrent callers ran the call more than once");
    assert_eq!(flight.in_flight(), 0, "a finished flight was kept");

    // The error was not cached: the next caller runs the call again, and can succeed.
    let again = flight.run("k", async { Ok(7) }).await;
    assert_eq!(again, Ok(7), "a later caller was handed the earlier error");
    assert_eq!(flight.in_flight(), 0);
}

// A caller that goes away mid-flight must not strand the callers waiting on it, or leave its key behind.
#[tokio::test(start_paused = true)]
async fn flight_survives_a_caller_that_goes_away() {
    use crate::indexerconfig::Flight;
    use std::sync::Arc;

    let flight: Arc<Flight<u32>> = Arc::new(Flight::new());
    let leader = {
        let flight = Arc::clone(&flight);
        tokio::spawn(async move {
            flight
                .run("k", async {
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                    1
                })
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    let waiter = {
        let flight = Arc::clone(&flight);
        tokio::spawn(async move { flight.run("k", async { 2 }).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    leader.abort();
    let got = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("the waiter was stranded")
        .expect("waiter");
    assert_eq!(got, 2, "the waiter should run its own call once the leader is gone");
    assert_eq!(flight.in_flight(), 0, "a finished flight was kept");

    // A lone caller that goes away leaves nothing behind either.
    let lone = {
        let flight = Arc::clone(&flight);
        tokio::spawn(async move { flight.run("other", std::future::pending::<u32>()).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(flight.in_flight(), 1);
    lone.abort();
    let _ = lone.await;
    assert_eq!(flight.in_flight(), 0, "an abandoned flight was kept");
}
