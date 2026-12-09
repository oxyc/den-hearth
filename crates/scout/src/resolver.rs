//! Which resolver turns a release's locator into a playable link, for one config.
//!
//! Two exist. The debrid resolver is the store pool (`stores/`): it checks which torrents an account holds, adds
//! the ones it does not under the add budget, and answers a play with a link the account minted. The pass-through
//! resolver plays a direct link as the source served it: nothing to check, nothing to add, no account. A config
//! with no debrid account has only the second, so its torrents are not listed at all.

use crate::config::Config;
use crate::locator::SourceLocator;
use crate::rank::RawStream;
use crate::scrape::{dedupe, hash_in_path};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Resolver {
    Debrid,
    PassThrough,
}

impl Resolver {
    /// The resolver that plays `locator` for `config`, `None` when nothing configured can.
    pub(crate) fn for_locator(config: &Config, locator: &SourceLocator) -> Option<Resolver> {
        match locator {
            SourceLocator::DirectUrl { .. } => Some(Resolver::PassThrough),
            SourceLocator::InfoHash { .. } if locator.info_hash().is_some() && !config.debrid.is_empty() => {
                Some(Resolver::Debrid)
            }
            SourceLocator::InfoHash { .. } => None,
        }
    }
}

/// Hands each scraped release to the resolver that will play it, dropping what none can, and merges releases that
/// became the same torrent. A direct link whose path names an info hash is an addon resolving through its own debrid
/// account; with a debrid account of our own the hash is played through ours, as it always was, and without one the
/// link is played as the addon served it. A pass-through release plays at once, so it is marked ready (`cached`,
/// known) and no cache check is asked about it.
pub(crate) fn claim(config: &Config, seeds: Vec<RawStream>) -> Vec<RawStream> {
    let mut claimed = Vec::with_capacity(seeds.len());
    for mut s in seeds {
        if let SourceLocator::DirectUrl { url, .. } = &s.locator {
            if !config.debrid.is_empty() {
                if let Some(hash) = hash_in_path(url) {
                    s.locator = SourceLocator::torrent(hash, None);
                }
            }
        }
        match Resolver::for_locator(config, &s.locator) {
            Some(Resolver::PassThrough) => {
                s.cached = true;
                s.cache_known = true;
                claimed.push(s);
            }
            Some(Resolver::Debrid) => claimed.push(s),
            None => {}
        }
    }
    dedupe(claimed)
}
