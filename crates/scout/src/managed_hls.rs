//! Managed HLS: a direct HLS result a debrid service prepares, and the seam Handler resolves it through.
//!
//! This module only prepares a direct HLS result. Hearth owns whether it is eligible, candidate ordering,
//! and fallback to Remux. It is deliberately not wired into Scout's existing play route. TorBox's adapter is
//! in `torbox.rs`; a build without the debrid services has no resolver, and every request is `Unavailable`.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;

use crate::client::ClientPlayable;
use crate::config::Config;
use crate::store::ResolveTarget;

#[cfg(feature = "debrid")]
mod torbox;
#[cfg(feature = "debrid")]
pub use torbox::TorBoxManagedHls;

/// The only distinctions Hearth needs while trying candidates and deciding whether to fall back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagedHlsError {
    /// The selected TorBox item or file does not exist. Another candidate may still work.
    NotFound,
    /// Every listed release asked for is Dolby Vision, whose managed rendition is known to be damaged. Remux plays it.
    DolbyVision,
    /// A receiver would need every listed release asked for converted (its `playable` says so). Remux can.
    ReceiverUnsupported,
    /// The account was not authorized to create the stream.
    Refused,
    /// TorBox rejected the API credential. Kept separate so the caller can tell the user to fix their key.
    Authentication,
    /// The account is valid but its plan does not permit managed streaming.
    Entitlement,
    /// TorBox asked this credential to wait. The shared transport also remembers and enforces the pause.
    RateLimited { retry_after: Option<Duration> },
    /// The request failed before TorBox returned an HTTP response.
    Transport,
    /// TorBox returned a response that did not match the documented/observed JSON contract.
    MalformedResponse,
    /// TorBox returned a URL outside the deliberately narrow HTTPS CDN allow-list.
    UnsafeResponse,
    /// The signed playlist could not be verified without following redirects or exceeding its strict bounds.
    PlaylistUnavailable,
    /// TorBox, its answer, or the returned playlist was temporarily unusable.
    Unavailable,
    /// TorBox is known down (Scout's play route answers `debrid_down` now too), so it was not asked. Asking again
    /// can help after `retry_after`, when the next recovery probe is let through.
    DebridDown { retry_after: Duration },
}

impl ManagedHlsError {
    /// Stable, non-secret detail suitable for an error response, metric label, or log line.
    pub fn code(self) -> &'static str {
        match self {
            Self::NotFound => "torbox_item_not_found",
            Self::DolbyVision => "torbox_dolby_vision_unsupported",
            Self::ReceiverUnsupported => "torbox_receiver_unsupported",
            Self::Refused => "torbox_refused",
            Self::Authentication => "torbox_authentication_failed",
            Self::Entitlement => "torbox_managed_streaming_unavailable_for_plan",
            Self::RateLimited { .. } => "torbox_rate_limited",
            Self::Transport => "torbox_unreachable",
            Self::MalformedResponse => "torbox_malformed_response",
            Self::UnsafeResponse => "torbox_unsafe_stream_url",
            Self::PlaylistUnavailable => "torbox_playlist_unavailable",
            Self::Unavailable => "torbox_unavailable",
            Self::DebridDown { .. } => "torbox_down",
        }
    }

    pub fn retry_after(self) -> Option<Duration> {
        match self {
            Self::RateLimited { retry_after } => retry_after,
            Self::DebridDown { retry_after } => Some(retry_after),
            _ => None,
        }
    }
}

/// Hearth's title-level managed-playback question. Provider identifiers deliberately do not appear here.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ManagedHlsRequest {
    pub imdb: String,
    pub season: Option<i64>,
    pub episode: Option<i64>,
    /// Preferred audio languages, most wanted first. Managed HLS must not discard the same choice Remux honours.
    pub audio: Vec<String>,
    /// A concrete track chosen from a previous managed answer. Unlike a preference, this must be preserved.
    pub audio_track: Option<i64>,
    /// When present, keep the user's explicit release selection instead of choosing the first ranked release.
    pub filename: Option<String>,
    /// Exact neutral source choice. A miss is never permission to rank another release.
    pub source_option_id: Option<String>,
    /// The same browser capability report Scout already uses for stream-list ranking.
    pub playable: Option<ClientPlayable>,
    /// Asked for a receiver, which plays TorBox's stream as it is: a release `playable` says its video would have to
    /// be converted for is left to Remux, rather than handed over to fail on the TV.
    pub receiver: bool,
    /// The packaged TV platform, where one has identified itself. Browser-native HLS remains unspecified.
    pub platform: Option<String>,
    /// TorBox's zero-based position in `metadata.subtitles`. None keeps subtitles out of the managed playlist.
    pub subtitle: Option<i64>,
    /// A viewer pressed Play and is waiting (`X-Den-Early-Answer`): the release list may go out before the slowest
    /// indexer (`LATE_GRACE`). Not for a release named by `filename`, which only a complete list is sure to hold.
    pub early_answer: bool,
    /// The viewer chose Play anyway on a title with only cinema recordings (`allowCinema=1` on the stream list).
    pub allow_cinema_recordings: bool,
}

/// Non-secret release metadata returned beside a managed URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedHlsRelease {
    pub label: String,
    pub filename: String,
    pub size: Option<i64>,
}

/// A verified direct result. The URL's `Debug` output remains redacted through `ManagedHlsUrl`.
#[derive(Clone, PartialEq, Eq)]
pub struct ManagedHlsResult {
    pub url: ManagedHlsUrl,
    pub release: ManagedHlsRelease,
    pub subtitles: Vec<ManagedHlsSubtitle>,
    pub selected_subtitle: Option<i64>,
    /// Container-order languages when the probe accounted for every audio track.
    pub audio_tracks: Vec<String>,
    pub audio_track: i64,
}

/// One embedded track TorBox found in the selected file. All strings are display metadata, never capabilities.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedHlsSubtitle {
    pub index: i64,
    pub language: Option<String>,
    pub name: Option<String>,
    pub codec: Option<String>,
    /// Complete, formatting-neutral WebVTT extracted through Matroska's index. Never an upstream capability.
    pub sidecar: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedHlsPrepared {
    pub url: ManagedHlsUrl,
    pub subtitles: Vec<ManagedHlsSubtitle>,
    pub selected_subtitle: Option<i64>,
}

/// The internal seam Handler uses, so title selection and provider resolution stay separate responsibilities.
#[async_trait]
pub trait ManagedHlsResolver: Send + Sync {
    async fn resolve(
        &self,
        config: &Config,
        target: &ResolveTarget,
        subtitle: Option<i64>,
    ) -> Result<ManagedHlsPrepared, ManagedHlsError>;
}

impl fmt::Debug for ManagedHlsResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManagedHlsResult")
            .field("url", &self.url)
            .field("release", &self.release)
            .field("audio_tracks", &self.audio_tracks)
            .field("audio_track", &self.audio_track)
            .finish()
    }
}

/// A validated TorBox CDN URL. Its `Debug` representation is intentionally redacted because the query is a
/// bearer credential.
#[derive(Clone, PartialEq, Eq)]
pub struct ManagedHlsUrl(reqwest::Url);

impl ManagedHlsUrl {
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    pub fn into_string(self) -> String {
        self.0.into()
    }

    #[cfg(all(test, feature = "debrid"))]
    pub(crate) fn fixture(raw: &str) -> Self {
        Self(torbox::validate_hls_url(raw).expect("a valid managed-HLS fixture URL"))
    }
}

impl fmt::Debug for ManagedHlsUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ManagedHlsUrl([redacted])")
    }
}
