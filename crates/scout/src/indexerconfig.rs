//! Port of the helpers `internal/scout/indexerconfig.go` shared with the rest of scout: a singleflight group, two
//! decoding helpers, and the scraper that stands in for an indexer that could not be asked.
//!
//! Scout no longer mints per-install config segments for indexers from the household's debrid account: that sent
//! the account's token to a third-party host. An indexer that needs a config segment is configured with one
//! (`<NAME>_URL`), or a household adds its own addon link as a source.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

#[cfg(test)]
use async_trait::async_trait;
use serde::{Deserialize, Deserializer};
use tokio::sync::OnceCell;

#[cfg(test)]
use crate::config::Indexer;
#[cfg(test)]
use crate::rank::RawStream;
#[cfg(test)]
use crate::scrape::{DoError, ScrapeQuery, Scraper, UnaskableError};

/// Go `singleflight.Group`: concurrent callers of one key share one run of the call and its result.
pub(crate) struct Flight<T>(Mutex<BTreeMap<String, Arc<OnceCell<T>>>>);

impl<T: Clone> Flight<T> {
    pub(crate) const fn new() -> Self {
        Flight(Mutex::new(BTreeMap::new()))
    }

    /// Runs `call` for the first caller of `key`; a caller that arrives while it is in flight waits for it and
    /// takes the same answer. The key is forgotten the moment the call has finished, so a caller that arrives
    /// after it (an error included) runs the call again: nothing is cached, as in Go.
    ///
    /// A caller that is dropped mid-flight (the request went away) does not fail the others: one of the
    /// callers still waiting runs its own `call` instead, where Go's waiters would share the leader's
    /// cancelled error.
    pub(crate) async fn run<F: Future<Output = T>>(&self, key: &str, call: F) -> T {
        let cell = Arc::clone(lock(&self.0).entry(key.to_owned()).or_default());
        let _forget = Forget { calls: &self.0, key, cell: &cell };
        let in_flight = &cell;
        cell.get_or_init(|| async move {
            let value = call.await;
            self.forget(key, in_flight);
            value
        })
        .await
        .clone()
    }

    /// How many keys are in flight, for the tests.
    #[cfg(test)]
    pub(crate) fn in_flight(&self) -> usize {
        lock(&self.0).len()
    }

    /// Removes `key` if it still names `cell`, so a flight started since is left alone.
    fn forget(&self, key: &str, cell: &Arc<OnceCell<T>>) {
        let mut calls = lock(&self.0);
        if calls.get(key).is_some_and(|c| Arc::ptr_eq(c, cell)) {
            calls.remove(key);
        }
    }
}

/// Drops a flight nobody is waiting on. A caller dropped before the call finished would otherwise leave an
/// empty entry behind for every distinct key it ever started.
struct Forget<'a, T> {
    calls: &'a Mutex<BTreeMap<String, Arc<OnceCell<T>>>>,
    key: &'a str,
    cell: &'a Arc<OnceCell<T>>,
}

impl<T> Drop for Forget<'_, T> {
    fn drop(&mut self) {
        let mut calls = lock(self.calls);
        // The map holds one reference and this guard's caller another: any more is a waiter still to be served.
        if Arc::strong_count(self.cell) <= 2 && calls.get(self.key).is_some_and(|c| Arc::ptr_eq(c, self.cell))
        {
            calls.remove(self.key);
        }
    }
}

/// Reads a JSON `null` as the type's default, which is what Go's `encoding/json` does to a plain field.
pub(crate) fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// Reads at most `limit` bytes of a response body. None when the body cannot be read.
pub(crate) async fn read_capped(mut resp: reqwest::Response, limit: usize) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    while buf.len() < limit {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                let room = limit - buf.len();
                buf.extend_from_slice(&chunk[..chunk.len().min(room)]);
            }
            Ok(None) => break,
            Err(_) => return None,
        }
    }
    Some(buf)
}

/// Go `unaskableScraper` stands in for an indexer that could not be asked at all. `transient` says whether
/// that is an outage (counts against the quorum) or a permanent lack of configuration (excused from it). Only the
/// tests build one now that scout mints no indexer configs: it is how they put each outcome in front of the quorum.
#[cfg(test)]
pub(crate) struct UnaskableScraper {
    pub(crate) indexer: Indexer,
    pub(crate) transient: bool,
}

#[cfg(test)]
#[async_trait]
impl Scraper for UnaskableScraper {
    fn id(&self) -> Indexer {
        self.indexer.clone()
    }

    async fn scrape(&self, _q: &ScrapeQuery) -> Result<Vec<RawStream>, DoError> {
        // Typed, so coverage can tell a misconfigured indexer from an outage: Go reads the scraper's type for that.
        Err(Box::new(UnaskableError { indexer: self.indexer.0.clone(), transient: self.transient }))
    }
}

/// Locks a module-level map. A poisoned lock still holds a valid map, so it is used as it is.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
