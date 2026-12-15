//! Direct native file resolution for Apple AetherEngine clients through neutral playback sessions.
//!
//! Returns a verified direct HTTPS media URL (via Scout's `resolve_play` pipeline: `LinkMemo`, TorBox health
//! fast-fail, held-torrent fast path, status checks, `verify_link`, `relist_movie`, and `relink`). AetherEngine
//! handles every media container and codec natively (hardware VideoToolbox or software decode), so Scout does
//! not filter by codec or container here; [`DirectNativeOutcome::FallbackToRemux`] is reserved for policy and
//! delivery boundaries (such as remote non-TorBox accounts or when no direct candidate resolves).

use std::time::Duration;

/// Request for direct native file delivery from Hearth's neutral playback layer.
#[derive(Debug, Clone)]
pub struct DirectNativeRequest {
    pub imdb: String,
    pub season: Option<i64>,
    pub episode: Option<i64>,
    pub source_option_id: Option<String>,
    pub audio: Vec<String>,
    /// `"lan"` or `"remote"`. Non-LAN requests require TorBox-only accounts so single-IP debrids are never
    /// handed out to a remote IP.
    pub delivery: String,
    /// When true (e.g. `POST /sessions/:id/renew`), drops Scout's `LinkMemo` entry and mints a fresh CDN URL.
    pub fresh: bool,
}

/// Verified direct file delivery ready for AetherEngine playback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectNativeResult {
    pub url: String,
    pub filename: String,
    pub size: Option<i64>,
    pub binge_group: Option<String>,
}

/// Outcome of attempting direct native file delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirectNativeOutcome {
    Ready(DirectNativeResult),
    Preparing { percent: Option<u64> },
    NotFound,
    SourceUnavailable { retry_after: Option<Duration> },
    ServiceUnavailable { retry_after: Option<Duration> },
    FallbackToRemux,
}
