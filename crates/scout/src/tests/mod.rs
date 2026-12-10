//! Scout's tests, most of them one module per Go test file of `internal/scout` with a header naming it. They live
//! inside the crate (not under `tests/`) because they reach crate-private items.
//!
//! Two lints are off for tests only: the Go table tests port as tuple arrays, which `type_complexity`
//! flags, and tests that share process-wide state (log limiter, minted-config map) serialise on a std
//! mutex held across awaits, which is the intent on a single-threaded test runtime.
#![allow(clippy::type_complexity, clippy::await_holding_lock)]

#[cfg(feature = "debrid")]
mod account;
#[cfg(feature = "debrid")]
mod addbudget;
mod answercache;
mod attributes_web;
#[cfg(feature = "debrid")]
mod availability;
#[cfg(feature = "debrid")]
mod cancel;
#[cfg(feature = "debrid")]
mod client;
#[cfg(feature = "debrid")]
mod core;
#[cfg(feature = "debrid")]
mod coverage;
#[cfg(feature = "debrid")]
mod dead_swarm;
#[cfg(feature = "debrid")]
mod debrid_health;
#[cfg(feature = "debrid")]
mod decisionlog;
mod deps;
mod diskcache;
#[cfg(feature = "debrid")]
mod early_answer;
#[cfg(feature = "debrid")]
mod extra;
#[cfg(feature = "debrid")]
mod freshlist;
#[cfg(feature = "debrid")]
mod go_wire_vectors;
#[cfg(feature = "debrid")]
mod golden;
#[cfg(feature = "debrid")]
mod handler;
mod hostlimit;
mod indexerconfig;
#[cfg(feature = "debrid")]
mod linkcheck;
#[cfg(feature = "debrid")]
mod linkmemo;
#[cfg(feature = "debrid")]
mod locator;
#[cfg(feature = "debrid")]
mod log_privacy;
#[cfg(feature = "debrid")]
mod loglimit;
#[cfg(feature = "debrid")]
mod metrics;
mod mock;
#[cfg(feature = "debrid")]
mod play_latency;
#[cfg(feature = "debrid")]
mod playreserve;
#[cfg(feature = "debrid")]
mod playwarm;
mod probe;
mod probe_containers;
#[cfg(feature = "debrid")]
mod probe_fanout;
mod probe_golden;
mod probe_mp4;
#[cfg(feature = "debrid")]
mod queued;
mod rank;
mod rank_show;
#[cfg(feature = "debrid")]
mod redirect;
#[cfg(feature = "debrid")]
mod refusal;
#[cfg(feature = "debrid")]
mod releaselog;
#[cfg(feature = "debrid")]
mod remux;
#[cfg(feature = "debrid")]
mod reqlog;
#[cfg(feature = "debrid")]
mod rust_wire_vectors;
mod scrape;
#[cfg(feature = "debrid")]
mod seal;
mod season_bench;
#[cfg(feature = "debrid")]
mod shape;
#[cfg(feature = "debrid")]
mod source_presentation;
mod sources;
#[cfg(not(feature = "debrid"))]
mod stock;
#[cfg(feature = "debrid")]
mod stores;
#[cfg(feature = "debrid")]
mod stores_failure;
#[cfg(feature = "debrid")]
mod stores_fidelity;
#[cfg(feature = "debrid")]
mod stores_pick;
mod stores_preference;
#[cfg(feature = "debrid")]
mod ticket;
#[cfg(feature = "debrid")]
mod token_leak;
mod traits_parity;
mod upstreampause;
#[cfg(feature = "debrid")]
mod validate;
mod version;
mod webready;
