//! den-scout: Hearth's stream-list and play service. den-hearth serves it (`crates/hearth`):
//! `handler::new_handler` over `deps::build_deps`.
//!
//! The `debrid` feature (on by default) holds the debrid services. Without it, the test-only helpers that only the
//! debrid tests call go unused.
#![cfg_attr(all(test, not(feature = "debrid")), allow(dead_code))]

pub mod addbudget;
pub mod attributes;
pub mod availability;
pub mod cache;
mod calltrace;
pub mod cinemeta;
pub mod client;
pub mod client_names;
pub mod config;
mod continuity;
pub mod coverage;
pub mod decisionlog;
pub mod deps;
pub mod diskcache;
pub mod handler;
pub mod hostlimit;
pub mod id;
mod indexer_health;
pub mod indexerconfig;
pub mod label;
pub mod linkcheck;
pub mod linkmemo;
pub mod locator;
pub mod loglimit;
pub mod managed_hls;
#[cfg(feature = "debrid")]
mod managed_subtitles;
pub mod manifest;
pub mod metrics;
pub mod play;
pub mod playwarm;
pub mod probe;
pub mod probe_avi;
pub mod probe_fanout;
pub mod probe_mp4;
mod publication;
pub mod rank;
pub mod releaselog;
pub mod reqlog;
mod resolver;
pub mod runtime;
pub mod scrape;
pub mod seal;
pub mod season;
pub mod sources;
pub mod store;
pub mod stores;
pub mod ticket;
mod traits;
pub mod upstreampause;
pub mod util;
#[cfg(feature = "debrid")]
pub mod validate;

/// The release this process reports (manifest, startup line, `/metrics`).
pub fn release_version() -> &'static str {
    manifest::manifest_version()
}

#[cfg(feature = "bench")]
pub mod bench_api;

#[cfg(test)]
mod tests;
