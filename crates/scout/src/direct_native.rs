//! Direct native file resolution for Apple AetherEngine clients through neutral playback sessions.
//!
//! Returns a verified direct HTTPS media URL (via Scout's `resolve_play` pipeline: `LinkMemo`, TorBox health
//! fast-fail, held-torrent fast path, status checks, `verify_link`, `relist_movie`, and `relink`) when the
//! release is directly hardware-decodable by Apple TV / iPhone AetherEngine. Releases that require software
//! decode or exotic container demuxing (AV1, VP9, MPEG-4 Part 2 / DivX / XviD, 10-bit H.264, AVI, MPEG-TS,
//! WebM, 3D) return [`DirectNativeOutcome::FallbackToRemux`] so Hearth serves them through `den-remux` HLS.

use std::time::Duration;

use crate::attributes::{container_of_ref, cost_attributes};
use crate::rank::RawStream;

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

/// File extensions that should stay on `den-remux` HLS instead of direct native file delivery.
const UNSUPPORTED_EXTENSIONS: [&str; 12] =
    [".avi", ".ts", ".m2ts", ".iso", ".wmv", ".mpg", ".mpeg", ".vob", ".webm", ".flv", ".divx", ".m3u8"];

/// Case-insensitive title/filename tokens indicating codecs or formats without Apple hardware decode.
/// Bare `sbs` is intentionally excluded (Korean/Australian SBS broadcasts); `attrs.three_d` catches
/// `halfsbs` / `hsbs` / `sbs 3d`.
const UNSUPPORTED_TOKENS: [&str; 20] = [
    "av1",
    "vp9",
    "vp8",
    "xvid",
    "divx",
    "divx5",
    "dx50",
    "mpeg4",
    "msmpeg4",
    "mpeg2",
    "mpeg2video",
    "h262",
    "vc1",
    "wvc1",
    "hi10",
    "hi10p",
    "3d",
    "hsbs",
    "hou",
    "mvc",
];

/// Whether `stream` is directly playable on Apple TV / iPhone hardware decode (VideoToolbox H.264 8-bit or
/// HEVC 8/10-bit SDR/HDR/Dolby Vision inside MKV/MP4). Anything else falls back to `den-remux` HLS so the
/// viewer keeps native AVKit transport and scrubber previews.
pub fn is_native_hardware_playable(stream: &RawStream) -> bool {
    let container = container_of_ref(stream);
    if !matches!(container, "" | "matroska" | "mkv" | "mp4" | "m4v" | "mov") {
        return false;
    }
    let lower = stream.title.to_ascii_lowercase();
    if UNSUPPORTED_EXTENSIONS.iter().any(|ext| lower.ends_with(ext)) {
        return false;
    }
    let attrs = cost_attributes(stream);
    if attrs.three_d {
        return false;
    }
    if let Some(codec) = attrs.codec.as_deref() {
        if matches!(codec, "av1" | "vp9" | "vp8" | "mpeg4" | "mpeg2" | "vc1") {
            return false;
        }
        if codec == "h264" && attrs.bit_depth >= 10 {
            return false;
        }
    }
    if lower.contains("vc-1")
        || lower.contains("mpeg-2")
        || lower.contains("h.262")
        || (lower.contains("mpeg-4") && attrs.codec.as_deref() != Some("h264"))
    {
        return false;
    }
    for token in lower.split(|c: char| !c.is_ascii_alphanumeric()) {
        if !token.is_empty() && UNSUPPORTED_TOKENS.contains(&token) {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::locator::SourceLocator;
    use crate::probe::Probe;

    fn stream(title: &str, probe: Option<Probe>) -> RawStream {
        RawStream {
            locator: SourceLocator::InfoHash {
                hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
                file_idx: None,
            },
            title: title.to_owned(),
            probe,
            ..Default::default()
        }
    }

    #[test]
    fn allows_hardware_h264_hevc_hdr_and_dv_in_mkv_and_mp4() {
        assert!(is_native_hardware_playable(&stream("Show.S02E07.1080p.WEB-DL.DDP5.1.H.264-K83.mkv", None)));
        assert!(is_native_hardware_playable(&stream("Film.2025.2160p.WEB-DL.DV.HDR10.HEVC.mkv", None)));
        assert!(is_native_hardware_playable(&stream(
            "Film.2025.2160p.BluRay.REMUX.DV.P7.HEVC.TrueHD.mkv",
            None
        )));
        assert!(is_native_hardware_playable(&stream("Film.2025.1080p.WEB.x265.mp4", None)));
        assert!(is_native_hardware_playable(&stream("Show.S01E01.1080p.SBS.WEB-DL.H.264.mkv", None)));
        assert!(is_native_hardware_playable(&stream("Film.2025.1080p.MPEG-4.AVC.mkv", None)));
    }

    #[test]
    fn rejects_software_decode_codecs_and_exotic_containers() {
        assert!(!is_native_hardware_playable(&stream("Film.2025.1080p.AV1.mkv", None)));
        assert!(!is_native_hardware_playable(&stream("Film.2025.1080p.VP9.mkv", None)));
        assert!(!is_native_hardware_playable(&stream("Film.2025.1080p.VP8.mkv", None)));
        assert!(!is_native_hardware_playable(&stream("Film.2004.DVDRip.XviD-GRP.avi", None)));
        assert!(!is_native_hardware_playable(&stream("Film.2004.DivX.mkv", None)));
        assert!(!is_native_hardware_playable(&stream("Film.2005.MPEG-4.mkv", None)));
        assert!(!is_native_hardware_playable(&stream("Film.2004.DX50.mkv", None)));
        assert!(!is_native_hardware_playable(&stream("Anime.01.1080p.Hi10P.x264.mkv", None)));
        assert!(!is_native_hardware_playable(&stream("Film.2008.1080p.VC-1.BluRay.mkv", None)));
        assert!(!is_native_hardware_playable(&stream("Film.2008.MPEG-2.mkv", None)));
        assert!(!is_native_hardware_playable(&stream("Film.2008.H.262.mkv", None)));
        assert!(!is_native_hardware_playable(&stream("Clip.2025.1080p.webm", None)));
        assert!(!is_native_hardware_playable(&stream("Broadcast.1080p.ts", None)));
        assert!(!is_native_hardware_playable(&stream("Film.2025.3D.HSBS.1080p.mkv", None)));
        assert!(!is_native_hardware_playable(&stream("Film.2025.HalfSBS.1080p.mkv", None)));

        let probed_vp9 =
            Probe { container: "matroska".into(), video_codec: "vp9".into(), ..Default::default() };
        assert!(!is_native_hardware_playable(&stream("Untagged.Release.mkv", Some(probed_vp9))));

        let probed_hi10 = Probe {
            container: "matroska".into(),
            video_codec: "h264".into(),
            bit_depth: 10,
            ..Default::default()
        };
        assert!(!is_native_hardware_playable(&stream("Untagged.Release.mkv", Some(probed_hi10))));

        let probed_avi = Probe { container: "avi".into(), video_codec: "h264".into(), ..Default::default() };
        assert!(!is_native_hardware_playable(&stream("Untagged.Release", Some(probed_avi))));
    }
}
