//! One ffmpeg run: a release, from one keyframe onward, remuxed into one fMP4 file per GOP.
//!
//! # Why one file per GOP
//!
//! The playlist is fixed before any segment exists, with boundaries on the file's real keyframes. With
//! the video copied, ffmpeg's hls muxer cuts at the first keyframe at least `-hls_time` past the
//! START OF THE RUN — so a run started at a seek point cuts at different keyframes than one started at
//! zero, and the playlist would describe segments no restarted run produces. `-hls_time 0` makes it cut
//! at every keyframe instead, which no start point can shift. The session joins consecutive GOP files
//! into the playlist's segments (several moof/mdat pairs in one segment is valid fMP4 HLS).
//!
//! # Why these flags
//!
//! Each was settled by running ffmpeg 9 against the fixtures (README, "Segment alignment"):
//! - `-copyts -start_at_zero`: timestamps stay on the source's timeline, so a GOP's position does not
//!   depend on where its run started.
//! - `-hls_segment_options movflags=+frag_discont+skip_sidx`, `-avoid_negative_ts disabled`: without
//!   them the mp4 muxer rebases each run to zero and records the offset in that run's `init.mp4` edit
//!   list, so GOPs from two runs cannot share one init. With them `tfdt` is absolute and every run
//!   writes a byte-identical init. `skip_sidx` also keeps a per-GOP `sidx` out of the joined segment.
//! - `-ss K+0.135 -noaccurate_seek`: see [`seek_for`]. A file with no index (MPEG-TS, AVI) is transcoded and read
//!   from `-ss K-12` instead, cut back to K: see [`grid_seek`].
//! - `-hls_flags temp_file`: a GOP file appears under its final name only once it is complete.
//! - `-bsf:v setts=…` on a copy: see [`CLAMP_DURATION`].

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use den_process::{kill_group, signal_group};
use tokio::io::AsyncReadExt;
use tokio::process::{Child, Command};

/// How far past a keyframe to aim `-ss`. ffmpeg backs an input seek off by `3/23` s (0.1304) for
/// formats that seek by decode time when a stream has B-frames — Matroska does, MP4 does not — so an
/// exact `-ss K` lands on the keyframe BEFORE K. That is not a harmless extra GOP: a first fragment
/// with no audio in it makes the mp4 muxer rebase the audio to zero, desyncing it by K seconds.
/// Aiming 0.135 s past K lands on K whether or not ffmpeg backs off.
pub const SEEK_PAST: f64 = 0.135;
/// A keyframe with another one closer than this cannot be landed on reliably by the aim above; the
/// session restarts from an earlier one instead.
pub const MIN_SEEK_GAP: f64 = 0.15;

/// `-ss` for a run that must start exactly on the keyframe at `k`, or `None` for the start of the file.
pub fn seek_for(k: f64) -> Option<f64> {
    (k > 0.0).then_some(k + SEEK_PAST)
}

/// How far before a grid keyframe a run's `-ss` aims (`grid_seek`). An MPEG-TS has no index, so ffmpeg's seek into
/// one lands on the next keyframe AT OR AFTER the time asked: a plain `-ss 36` into a stream with 10 s GOPs gave
/// pictures only from 40.04. Aimed this far back, the decoder has a keyframe of the source at or before the grid's
/// in hand for any GOP up to this long, and the run is then cut to the grid's (`Keyframes::Grid`).
pub const GRID_SEEK_PAD: f64 = 12.0;
/// How far before a grid time its keyframe is forced and its run cut. A picture's time is rounded to its frame rate's
/// ticks (`GRID_TICKS`), up to half a frame either way, so the picture at a grid time can come out a little before it:
/// it still starts the GOP, and at 24 or 25 fps the one before it never does.
const GRID_EARLY: f64 = 0.02;
/// Each picture's time rounded to a tick of its frame rate, as the encoder's time base rounds it anyway, before the
/// cut: the cut and the forced keyframes then compare the same times, in every run. Left alone where no frame rate is
/// known.
const GRID_TICKS: &str = "setpts='if(gt(FR,0),round(PTS*TB*FR)/(FR*TB),PTS)'";

/// `-ss` for a run starting on the grid keyframe at `k`: `GRID_SEEK_PAD` before it, or `None` to read from the start.
pub fn grid_seek(k: f64) -> Option<f64> {
    (k > GRID_SEEK_PAD).then_some(k - GRID_SEEK_PAD)
}

/// A copied video packet's duration, cut to the step to the next packet's decode time. The mp4 muxer checks the first
/// packet of each GOP file against where the file before it ended, its last packet's DTS plus duration. When that
/// duration reaches past the keyframe's DTS, the muxer logs "Packet duration … out of range" (a warning, under the
/// run's `-loglevel error`) and drops the keyframe's PTS, writing it at its DTS. A duration does that when Matroska's
/// millisecond rounding makes it 42 ms over a 41 ms step, or when the file declares a frame rate its timestamps don't
/// keep (HandBrake's 23.333 fps over 23.976 fps pictures). An open-GOP CRA written at its DTS sorts into the GOP
/// before it, and Chrome's VideoToolbox decoder then fails on its leading pictures with -17694
/// (kVTVideoDecoderReferenceMissingErr). `pts` and `dts` are named because `setts` otherwise writes its `ts`, the DTS,
/// to both. A packet with no later one, or no step to it, keeps its own duration.
pub const CLAMP_DURATION: &str = r"setts=pts=PTS:dts=DTS:duration=if(gt(NEXT_DTS-DTS\,0)*lt(NEXT_DTS-DTS\,DURATION)\,NEXT_DTS-DTS\,DURATION)";

const CA_BUNDLE: &str = "/etc/ssl/certs/ca-certificates.crt";
const STDERR_TAIL: usize = 2048;

/// What happens to the video.
pub enum Video {
    Copy {
        /// The sample entry to write: `hvc1` for HEVC (Safari plays HEVC in fMP4 only under it, not `hev1`), `dvh1`
        /// for Dolby Vision profile 5 kept as it is; `None` leaves the muxer's own: `avc1` for H.264, `av01` for AV1,
        /// `vp09` for VP9.
        tag: Option<&'static str>,
        dovi: Dovi,
    },
    /// Decoded, scaled (and tone-mapped, for HDR) on the GPU and encoded to H.264 there, over VAAPI — for
    /// a player that cannot take the release's HEVC, and for every MPEG-TS and AVI. Its keyframes are `keyframes`.
    Transcode {
        device: String,
        /// The output size, inside the preset's; 0 × 0 when the source's is unknown, which leaves ffmpeg to scale it
        /// to the preset's lines.
        width: u32,
        height: u32,
        tonemap: bool,
        preset: Preset,
        /// Decoded by ffmpeg on the CPU and uploaded to the GPU for the scaler and encoder: MPEG-4 Part 2 (XviD, DivX)
        /// and MPEG-2, which the GPU's decoder isn't asked for.
        software_decode: bool,
        keyframes: Keyframes,
    },
}

/// Where a transcode puts its keyframes.
pub enum Keyframes {
    /// On every source keyframe (`-force_key_frames source`), so the GOPs, and the playlist cut on them, are the ones
    /// a copy would make.
    Source,
    /// On the probe's grid (`probe::grid`) of a file with no index: forced at each time after the run's start keyframe
    /// `start`, so every run cuts at the same pictures whatever its start. A run that begins past the first is read
    /// from `grid_seek`'s padded point and cut back to `start` (`trim`/`atrim`); its first picture, the grid's
    /// keyframe there, is a keyframe as every encode's first is.
    Grid { times: Vec<f64>, start: f64 },
}

impl Keyframes {
    /// Where a grid run is cut to: its start, where that is past the grid's first keyframe.
    fn trim(&self) -> Option<f64> {
        match self {
            Keyframes::Grid { times, start } if times.first().is_some_and(|f| *start > f + 1e-6) => {
                Some(start - GRID_EARLY)
            }
            _ => None,
        }
    }
}

/// What a copy does with the video's Dolby Vision.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Dovi {
    /// The video carries none.
    Absent,
    /// Drop it — its RPU and enhancement-layer units, and its configuration record, so no `dvcC` is written —
    /// leaving the base layer: HDR10 (or SDR, HLG), which a browser plays where a profile 7 or 8 stream it would
    /// refuse is not.
    Strip,
    /// Keep it, RPU and configuration record, for a player that shows it. The mp4 muxer writes the `dvcC`/`dvvC`
    /// box only below its default strictness, hence `-strict unofficial`.
    Keep,
}

/// A transcode's H.264: High, level 4.1 — what every H.264 player takes, up to 1920 × 1080.
pub const TRANSCODE_CODECS: &str = "avc1.640029";

/// A transcode's size and rate: the picture fitted inside `width` × `height`, `bitrate` on average, `peak` at most —
/// as the master playlist's BANDWIDTH counts it and as ffmpeg is told it — over a `buffer` of rate control.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Preset {
    pub width: u32,
    pub height: u32,
    pub bitrate: u64,
    pub peak: u64,
    pub buffer: u64,
}

/// What every transcode was before a player could name its link: 1080p at 8 Mbit/s.
pub const HD1080: Preset =
    Preset { width: 1920, height: 1080, bitrate: 8_000_000, peak: 12_000_000, buffer: 16_000_000 };
/// For a link that can't carry that: 720p at 3 Mbit/s, about what streaming services give 720p.
pub const HD720: Preset =
    Preset { width: 1280, height: 720, bitrate: 3_000_000, peak: 4_500_000, buffer: 6_000_000 };
/// 540p at 1.5 Mbit/s, for a link that can't carry 720p.
pub const SD540: Preset =
    Preset { width: 960, height: 540, bitrate: 1_500_000, peak: 2_250_000, buffer: 3_000_000 };

/// The most audio a session adds to its video: AAC 5.1.
const AUDIO_MAX: u64 = 384_000;
/// A transcode's peak over its average, which `h264_vaapi`'s rate control holds it to (`-maxrate`), over a buffer of
/// twice the average (`-bufsize`).
const PEAK_RATIO: f64 = 1.5;

/// The transcode for a player's `maxBitrate` (bits a second): as sharp as the link allows, resolution kept before
/// bitrate. Each size's rate comes down, to the most whose peak fits the link with the most audio beside it — a link
/// that carries only a transcode's average starves in every scene that asks for its peak — until it reaches that
/// size's floor: 1080p down to 4 Mbit/s, about what streaming services give 1080p; then 720p down to 2; then 540p down
/// to 1. 1080p at 8 Mbit/s where nothing is said. `None` for a link below the last floor: no transcode fits it.
pub fn preset_for(max_bitrate: Option<u64>) -> Option<Preset> {
    let Some(max) = max_bitrate else { return Some(HD1080) };
    let fits = (max.saturating_sub(AUDIO_MAX) as f64 / PEAK_RATIO) as u64;
    [(HD1080, 4_000_000), (HD720, 2_000_000), (SD540, 1_000_000)].into_iter().find_map(|(size, floor)| {
        let bitrate = size.bitrate.min(fits);
        (bitrate >= floor).then(|| Preset {
            bitrate,
            peak: (bitrate as f64 * PEAK_RATIO) as u64,
            buffer: bitrate * 2,
            ..size
        })
    })
}

impl Preset {
    /// Seconds a player on a link of `rate` bits a second buffers before this plays through: its rate control's
    /// buffer, the most it can run ahead of `peak`, delivered at the link's rate.
    pub fn head_start(&self, rate: u64) -> f64 {
        self.buffer as f64 / rate.max(1) as f64
    }
}

/// What happens to the audio track.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum AudioOut {
    /// Copied as it is — E-AC-3, AC-3 or FLAC, for a player that plays them in fMP4 HLS.
    Copy,
    /// Re-encoded to AAC-LC stereo, which every player takes.
    Stereo,
    /// Re-encoded to AAC-LC 5.1, for a player that plays multichannel AAC, from a track of six channels or more.
    /// `-ac 6` hands the encoder 5.1 whatever the source's layout: swresample folds 7.1 down to it.
    Surround,
    /// Re-encoded to AAC-LC 7.1, for a player that plays 8-channel AAC, from a track of eight channels or more.
    Surround71,
}

impl AudioOut {
    /// The AAC encoder's bits a second: 64 kbit/s a channel. `None` for a copy, whose rate is the track's own.
    pub fn aac_bitrate(self) -> Option<u64> {
        match self {
            AudioOut::Copy => None,
            AudioOut::Stereo => Some(192_000),
            AudioOut::Surround => Some(384_000),
            AudioOut::Surround71 => Some(512_000),
        }
    }

    /// The channels the session's audio carries, from the source track's.
    pub fn channels(self, source: u32) -> u32 {
        match self {
            AudioOut::Copy => source,
            AudioOut::Stereo => 2,
            AudioOut::Surround => 6,
            AudioOut::Surround71 => 8,
        }
    }
}

pub struct Spec<'a> {
    pub input: &'a str,
    pub seek: Option<f64>,
    pub video: Video,
    /// Which audio track, counting audio tracks only.
    pub audio: usize,
    pub audio_out: AudioOut,
    /// The release's own text subtitle tracks to write as WebVTT beside the video, counting subtitle tracks of every
    /// kind: each is a second output of the same run (see [`text_file`]).
    pub text: &'a [usize],
    pub dir: &'a Path,
}

/// Where a run writes subtitle track `n` as WebVTT. ffmpeg's webvtt muxer appends a cue as each packet is read, so the
/// file grows while the run does, and `-copyts` keeps its cue times on the source's timeline, whatever the run's start.
pub fn text_file(dir: &Path, n: usize) -> PathBuf {
    dir.join(format!("t{n}.vtt"))
}

/// The ffmpeg command line. Pure, so the flags the alignment depends on are pinned by a test.
pub fn args(spec: &Spec<'_>, ca_file: Option<&str>) -> Vec<String> {
    let mut a: Vec<String> =
        ["-nostdin", "-hide_banner", "-nostats", "-loglevel", "error"].map(String::from).to_vec();
    let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    if spec.input.starts_with("http://") || spec.input.starts_with("https://") {
        // A debrid CDN drops a connection that has sat idle while the run was paused; reconnect
        // resumes it with a Range request at the offset ffmpeg had reached.
        a.extend(s(&["-reconnect", "1", "-reconnect_on_network_error", "1", "-reconnect_delay_max", "5"]));
        a.extend(s(&["-rw_timeout", "30000000", "-user_agent", crate::user_agent()]));
    }
    if spec.input.starts_with("https://") {
        // ffmpeg does not verify TLS peers unless asked.
        a.extend(s(&["-tls_verify", "1"]));
        if let Some(ca) = ca_file {
            a.extend(s(&["-ca_file", ca]));
        }
    }
    // One thread for the audio decoder, the filter graph and the AAC encoder: the video is copied, and
    // AAC — stereo or 5.1 — keeps one core far from busy.
    a.extend(s(&["-threads", "1", "-copyts", "-start_at_zero", "-noaccurate_seek"]));
    let trim = match &spec.video {
        Video::Transcode { keyframes, .. } => keyframes.trim(),
        Video::Copy { .. } => None,
    };
    match &spec.video {
        // Decoded frames stay on the GPU for the scaler and encoder.
        Video::Transcode { device, software_decode: false, .. } => {
            a.extend(s(&["-hwaccel", "vaapi", "-hwaccel_device", device, "-hwaccel_output_format", "vaapi"]));
        }
        // Decoded on the CPU, then uploaded (`hwupload`) to the device the filter graph is given.
        Video::Transcode { device, software_decode: true, .. } => {
            a.extend(s(&["-init_hw_device", &format!("vaapi=va:{device}"), "-filter_hw_device", "va"]));
        }
        Video::Copy { .. } => {}
    }
    if let Some(ss) = spec.seek {
        a.extend(["-ss".to_string(), format!("{ss:.6}")]);
    }
    a.extend(s(&["-i", spec.input, "-map", "0:V:0"]));
    a.push("-map".into());
    a.push(format!("0:a:{}", spec.audio));
    match &spec.video {
        Video::Copy { tag, dovi } => {
            a.extend(s(&["-c:v", "copy"]));
            if let Some(tag) = tag {
                a.extend(s(&["-tag:v", tag]));
            }
            let bsf = match dovi {
                // dovi_rpu drops the configuration record (and a frame's last RPU); filter_units every Dolby
                // Vision unit — 62 the RPU, 63 the enhancement layer, several of which a profile 7 frame carries.
                Dovi::Strip => format!("dovi_rpu=strip=1,filter_units=remove_types=62|63,{CLAMP_DURATION}"),
                Dovi::Keep => {
                    a.extend(s(&["-strict", "unofficial"]));
                    CLAMP_DURATION.to_string()
                }
                Dovi::Absent => CLAMP_DURATION.to_string(),
            };
            a.extend(["-bsf:v".to_string(), bsf]);
        }
        Video::Transcode { width, height, tonemap, preset, software_decode, keyframes, .. } => {
            let size = match width {
                0 => format!("w=-2:h={}", preset.height),
                w => format!("w={w}:h={height}"),
            };
            let mut vf: Vec<String> = Vec::new();
            if let Keyframes::Grid { .. } = keyframes {
                vf.push(GRID_TICKS.into());
            }
            vf.extend(trim.map(|t| format!("trim=start={t:.6}")));
            if *software_decode {
                vf.push("format=nv12,hwupload".into());
            }
            if *tonemap {
                vf.push("tonemap_vaapi=format=nv12:t=bt709:m=bt709:p=bt709".into());
            }
            vf.push(format!("scale_vaapi={size}:format=nv12"));
            a.extend(["-vf".to_string(), vf.join(",")]);
            // The output says it is SDR because `tonemap_vaapi` says so on every frame it makes. Naming the
            // colours here as well (`-colorspace bt709` and its two) instead breaks the graph — "Error
            // reinitializing filters!", and the encoder never opens.
            a.extend(s(&["-c:v", "h264_vaapi", "-profile:v", "high", "-level:v", "4.1"]));
            let [rate, peak, buffer] = [preset.bitrate, preset.peak, preset.buffer].map(|b| b.to_string());
            a.extend(s(&["-b:v", &rate, "-maxrate", &peak, "-bufsize", &buffer]));
            // Keyframes where the source has them, or on the grid, and no others the encoder would add on its own.
            let forced = match keyframes {
                Keyframes::Source => "source".to_string(),
                Keyframes::Grid { times, start } => times
                    .iter()
                    .filter(|t| **t > start + 1e-6)
                    .map(|t| format!("{:.3}", t - GRID_EARLY))
                    .collect::<Vec<_>>()
                    .join(","),
            };
            // A run from the grid's last keyframe has none to force: its first picture is one.
            if !forced.is_empty() {
                a.extend(s(&["-force_key_frames", &forced]));
            }
            a.extend(s(&["-g", "1000"]));
        }
    }
    // No encoder priming to account for with a copy: the packets keep the source's timestamps, as the copied video's do.
    let channels = match spec.audio_out {
        AudioOut::Copy => None,
        AudioOut::Stereo => Some("2"),
        AudioOut::Surround => Some("6"),
        AudioOut::Surround71 => Some("8"),
    };
    match (channels, spec.audio_out.aac_bitrate()) {
        (Some(ac), Some(rate)) => {
            match trim {
                // Cut where the pictures are: the padded seek read the audio from as far back.
                Some(t) => a.extend(["-af".to_string(), format!("atrim=start={t:.6}")]),
                // The AAC encoder primes itself with one frame, 1024 samples, which it timestamps that far before the
                // first sample it is given. From the start of the file that is before 0: a negative tfdt, which the
                // unsigned field cannot hold and a browser reads as 0, landing the first fragment's audio a frame late
                // over the next one's. Handing the encoder the audio from its 1025th sample puts the priming frame
                // where the audio starts instead. Every sample after it keeps its own timestamp, so the audio is
                // where it was against the pictures; the first 21 ms (at 48 kHz) are the priming frame's silence.
                // A run from a seek starts past 0 and is left as it is.
                None if spec.seek.is_none() => a.extend(s(&["-af", "atrim=start_sample=1024"])),
                None => {}
            }
            a.extend(s(&["-c:a", "aac", "-ac", ac, "-b:a", &format!("{}k", rate / 1000)]));
        }
        _ => a.extend(s(&["-c:a", "copy"])),
    }
    a.extend(s(&["-threads", "1", "-filter_threads", "1"]));
    a.extend(s(&["-max_muxing_queue_size", "1024", "-avoid_negative_ts", "disabled"]));
    a.extend(s(&["-f", "hls", "-hls_time", "0", "-hls_segment_type", "fmp4"]));
    a.extend(s(&["-hls_segment_options", "movflags=+frag_discont+skip_sidx"]));
    a.extend(s(&["-hls_fmp4_init_filename", "init.mp4", "-hls_flags", "temp_file"]));
    a.extend(s(&["-hls_playlist_type", "event", "-hls_list_size", "0", "-start_number", "0"]));
    a.push("-hls_segment_filename".into());
    a.push(spec.dir.join("g%d.m4s").to_string_lossy().into_owned());
    a.push(spec.dir.join("gops.m3u8").to_string_lossy().into_owned());
    // One more output per subtitle track, in the same run: the demuxer reads every subtitle block already, interleaved
    // with the video it copies, so the text costs no read of its own. Written packet by packet (`-flush_packets`),
    // not at the end, so a cue is readable as soon as its block is.
    for n in spec.text {
        a.extend(s(&["-map", &format!("0:s:{n}"), "-c:s", "webvtt", "-flush_packets", "1"]));
        a.extend(s(&["-avoid_negative_ts", "disabled", "-f", "webvtt"]));
        a.push(text_file(spec.dir, *n).to_string_lossy().into_owned());
    }
    a
}

/// The GOP files ffmpeg's own playlist lists as finished, with their durations. It rewrites that file
/// by rename after each GOP, so a read never sees half of it.
pub fn parse_gops(text: &str) -> Vec<(String, f64)> {
    parse_gops_tail(text).0
}

/// `parse_gops` over the part of the playlist not yet taken, plus how many bytes of `text` it consumed. The
/// entries only ever grow at the end (an event playlist, unlimited list size), though the header ahead of them
/// may change length, so `text` should start at the entries. The offset stops after the last whole entry: a `#EXTINF` still waiting
/// for its file name, or a line without its newline, is left for the next read.
pub fn parse_gops_tail(text: &str) -> (Vec<(String, f64)>, usize) {
    let mut out = Vec::new();
    let mut dur = None;
    let mut consumed = 0;
    let mut at = 0;
    for raw in text.split_inclusive('\n') {
        at += raw.len();
        if !raw.ends_with('\n') {
            break;
        }
        let line = raw.trim();
        if let Some(v) = line.strip_prefix("#EXTINF:") {
            dur = v.split(',').next().and_then(|d| d.trim().parse::<f64>().ok());
        } else if !line.is_empty() && !line.starts_with('#') {
            // Our own ffmpeg's names, but they become paths: nothing that could leave the directory.
            if let Some(d) =
                dur.take().filter(|_| line.starts_with('g') && line.ends_with(".m4s") && !line.contains('/'))
            {
                out.push((line.to_string(), d));
            }
        }
        if dur.is_none() {
            consumed = at;
        }
    }
    (out, consumed)
}

/// How much of the playlist's start is read to find where its entries begin: the header is a few short lines.
const HEAD_PROBE: usize = 1024;

/// The GOPs ffmpeg's playlist at `path` lists beyond the first `read` of them, and the offset to resume at.
/// `at` is measured from the first `#EXTINF`, not from the file's start: ffmpeg rewrites the whole file for each
/// GOP, and its header changes length (`#EXT-X-TARGETDURATION` goes from 9 to 10), so only the entries keep
/// their place. Reads the head and the new tail, so the cost of a look does not grow with the length of the run.
/// A resume point that does not land just after a newline, or a tail whose first file is not GOP number `read`
/// (they are numbered from 0, in order), is not trusted: the whole file is parsed instead.
/// A playlist not there yet is no GOPs.
pub fn read_gops(path: &Path, at: u64, read: usize) -> (Vec<(String, f64)>, u64) {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(mut f) = std::fs::File::open(path) else { return (Vec::new(), at) };
    let mut head = Vec::new();
    if f.by_ref().take(HEAD_PROBE as u64).read_to_end(&mut head).is_err() {
        return (Vec::new(), at);
    }
    let marker = b"#EXTINF";
    let body = head.windows(marker.len()).position(|w| w == marker);
    if body.is_none() && head.len() < HEAD_PROBE {
        // Header only, so far.
        return (Vec::new(), at);
    }
    if let Some(body) = body {
        // One byte back from the resume point, which has to be the newline that ended the last entry taken.
        let (from, skip) = if at == 0 { (body as u64, 0) } else { (body as u64 + at - 1, 1) };
        let mut tail = Vec::new();
        if f.seek(SeekFrom::Start(from)).and_then(|_| f.read_to_end(&mut tail)).is_ok()
            && (skip == 0 || tail.first() == Some(&b'\n'))
        {
            let (gops, used) = parse_gops_tail(&String::from_utf8_lossy(&tail[skip..]));
            let in_order =
                gops.iter().enumerate().all(|(i, (name, _))| *name == format!("g{}.m4s", read + i));
            if in_order {
                return (gops, at + used as u64);
            }
        }
    }
    // The old way: all of it, and skip what was taken.
    let mut all = String::new();
    let whole = std::fs::File::open(path).and_then(|mut f| f.read_to_string(&mut all));
    if whole.is_err() {
        return (Vec::new(), at);
    }
    let body = all.find("#EXTINF").unwrap_or(all.len());
    let (gops, used) = parse_gops_tail(&all[body..]);
    (gops.into_iter().skip(read).collect(), used as u64)
}

/// The init segment of a Dolby Vision copy whose source names no Dolby Vision, with the sample entry a real
/// profile 5 file has: `dvh1` over the `hvcC`, then a `dvcC` (rpu_present, no enhancement layer, base layer present,
/// no base-layer compatibility). ffmpeg's mp4 muxer writes that box only from the source's side data, so it is added
/// here — inside stsd, growing each box above it. Nothing points at bytes that move only in a fragmented init, whose
/// sample tables are empty; any other layout is refused rather than left with wrong offsets.
pub fn add_dovi_record(init: &[u8], profile: u8, level: u8) -> Result<Vec<u8>, String> {
    let mut record = Vec::with_capacity(24);
    record.extend_from_slice(&24u32.to_be_bytes());
    record.extend_from_slice(b"dvcC");
    // dv_version_major 1, minor 0; profile (7 bits) and level (6 bits); rpu, no el, bl; compatibility id 0.
    record.extend_from_slice(&[1, 0, profile << 1 | level >> 5, (level & 0x1f) << 3 | 0b101, 0]);
    record.resize(24, 0);
    let path = [*b"moov", *b"trak", *b"mdia", *b"minf", *b"stbl", *b"stsd"];
    walk_boxes(init, &path, &record)?.ok_or_else(|| "no HEVC sample entry in the init segment".to_string())
}

/// The init segment of a 7.1 AAC session with its AudioSpecificConfig naming channel configuration 7 where ffmpeg
/// wrote 12.
///
/// FFmpeg 9 signals 7.1 as configuration 12, and FFmpeg 8 signalled the same audio as 7: both encode one SCE, three
/// CPEs and an LFE in the same order (`aac_chan_configs` and `aac_chan_maps` in libavcodec/aacenctab.h), so only the
/// number differs. Chrome's MediaSource refuses 12 at the first segment (hls.js: `mediaSourceRequiresReset`) and takes
/// 7, and its decoder plays both (Chrome 156 on macOS, measured on this encoder's own output). A decoder that follows
/// the standard to the letter places 7's third pair at the front rather than the sides: the samples are the ones
/// every FFmpeg before 9 sent. One four-bit field changes, so nothing in the init moves; an init that names any other
/// configuration, or has no AAC entry, is returned as it is.
pub fn aac_config_7(init: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = init.to_vec();
    for at in asc_offsets(init)? {
        let asc = u16::from_be_bytes([init[at], init[at + 1]]);
        // An explicit 24-bit sample rate (index 15) moves the channel configuration; ffmpeg writes none at 48 kHz.
        if (asc >> 7) & 0xf != 0xf && (asc >> 3) & 0xf == 12 {
            out[at..at + 2].copy_from_slice(&((asc & !(0xf << 3)) | (7 << 3)).to_be_bytes());
        }
    }
    Ok(out)
}

/// The channel configuration each AAC entry in `init` names, for the tests that check what a session serves.
#[cfg(test)]
pub(crate) fn aac_channel_configs(init: &[u8]) -> Vec<u16> {
    asc_offsets(init)
        .unwrap()
        .into_iter()
        .map(|at| (u16::from_be_bytes([init[at], init[at + 1]]) >> 3) & 0xf)
        .collect()
}

/// The boxes directly inside `data[base..base + len]`: each one's code, and where its body starts and how long it is.
fn children(data: &[u8], base: usize, len: usize) -> Result<Vec<([u8; 4], usize, usize)>, String> {
    let (mut found, mut at) = (Vec::new(), base);
    while at < base + len {
        let (kind, body, size) = box_at(&data[at..base + len])?;
        found.push((kind, at + 8, body.len()));
        at += size;
    }
    Ok(found)
}

/// Where each AudioSpecificConfig of an `mp4a` entry in `init` starts: moov › trak › … › stsd › mp4a › esds.
fn asc_offsets(init: &[u8]) -> Result<Vec<usize>, String> {
    const PATH: [[u8; 4]; 8] =
        [*b"moov", *b"trak", *b"mdia", *b"minf", *b"stbl", *b"stsd", *b"mp4a", *b"esds"];
    let mut level = vec![(0, init.len())];
    for kind in PATH {
        let mut next = Vec::new();
        for (base, len) in level {
            for (found, body, size) in children(init, base, len)? {
                // A sample description's entries follow its version, flags and count; an AudioSampleEntry's boxes
                // follow its 28 bytes of fields.
                let skip = match &found {
                    b"stsd" => 8,
                    b"mp4a" => 28,
                    _ => 0,
                };
                if found == kind && size >= skip {
                    next.push((body + skip, size - skip));
                }
            }
        }
        level = next;
    }
    Ok(level.into_iter().filter_map(|(base, len)| dsi(&init[base..base + len]).map(|at| base + at)).collect())
}

/// Where the AudioSpecificConfig starts in an `esds` body: version and flags, then ES_Descriptor › DecoderConfig
/// Descriptor › DecoderSpecificInfo (ISO/IEC 14496-1 §7.2.6). `None` for a layout this does not read.
fn dsi(esds: &[u8]) -> Option<usize> {
    // A tag, then a length of up to four bytes of 7 bits each: where the descriptor's body starts.
    let body = |at: usize, tag: u8| -> Option<usize> {
        (*esds.get(at)? == tag).then_some(())?;
        (1..=4).find_map(|n| (*esds.get(at + n)? & 0x80 == 0).then_some(at + n + 1))
    };
    let es = body(4, 0x03)?;
    let flags = *esds.get(es + 2)?;
    let mut at = es + 3;
    if flags & 0x80 != 0 {
        at += 2; // dependsOn_ES_ID
    }
    if flags & 0x40 != 0 {
        at += 1 + *esds.get(at)? as usize; // URL
    }
    if flags & 0x20 != 0 {
        at += 2; // OCR_ES_Id
    }
    let config = body(at, 0x04)?;
    let specific = body(config + 13, 0x05)?;
    (specific + 2 <= esds.len()).then_some(specific)
}

/// One box at the start of `b`: its four-character code, its body, and the whole box's length. 32-bit sizes only: a
/// zero (to the end) or a 64-bit size is not something ffmpeg writes for an init.
fn box_at(b: &[u8]) -> Result<([u8; 4], &[u8], usize), String> {
    let size = u32::from_be_bytes(b.get(..4).ok_or("truncated box")?.try_into().unwrap()) as usize;
    let kind: [u8; 4] = b.get(4..8).ok_or("truncated box")?.try_into().unwrap();
    if size < 8 || size > b.len() {
        return Err(format!("box {} of {size} bytes in {}", String::from_utf8_lossy(&kind), b.len()));
    }
    Ok((kind, &b[8..size], size))
}

fn boxed(kind: [u8; 4], body: &[u8]) -> Vec<u8> {
    let mut out = ((body.len() + 8) as u32).to_be_bytes().to_vec();
    out.extend_from_slice(&kind);
    out.extend_from_slice(body);
    out
}

/// `data`'s boxes with the ones along `path` rewritten: `None` when nothing in it reached an HEVC sample entry.
fn walk_boxes(data: &[u8], path: &[[u8; 4]], record: &[u8]) -> Result<Option<Vec<u8>>, String> {
    let (mut out, mut at, mut changed) = (Vec::with_capacity(data.len() + record.len()), 0, false);
    while at < data.len() {
        let (kind, body, size) = box_at(&data[at..])?;
        let whole = &data[at..at + size];
        if kind == path[0] {
            let inner = if path.len() == 1 {
                patch_stsd(body, record)?
            } else {
                if path[0] == *b"stbl" {
                    no_chunk_offsets(body)?;
                }
                walk_boxes(body, &path[1..], record)?
            };
            if let Some(inner) = inner {
                out.extend(boxed(kind, &inner));
                (at, changed) = (at + size, true);
                continue;
            }
        }
        out.extend_from_slice(whole);
        at += size;
    }
    Ok(changed.then_some(out))
}

/// A sample table with no chunk offsets to fix: what a fragmented init has.
fn no_chunk_offsets(stbl: &[u8]) -> Result<(), String> {
    let mut at = 0;
    while at < stbl.len() {
        let (kind, body, size) = box_at(&stbl[at..])?;
        if matches!(&kind, b"stco" | b"co64") && body.get(4..8) != Some(&[0, 0, 0, 0]) {
            return Err("the init segment has chunk offsets".into());
        }
        at += size;
    }
    Ok(())
}

/// The body of `stsd` with its HEVC entry renamed `dvh1` and given `record`; `None` for a sample description with
/// no HEVC entry (the audio track's).
fn patch_stsd(stsd: &[u8], record: &[u8]) -> Result<Option<Vec<u8>>, String> {
    // Version and flags, entry count; then the entries, each a VisualSampleEntry's 78 bytes before its child boxes.
    const ENTRY_HEADER: usize = 78;
    let mut out = stsd.get(..8).ok_or("truncated stsd")?.to_vec();
    let (mut at, mut changed) = (8, false);
    while at < stsd.len() {
        let (kind, body, size) = box_at(&stsd[at..])?;
        if matches!(&kind, b"hvc1" | b"hev1" | b"dvh1" | b"dvhe") {
            let mut has_record = false;
            let mut child = ENTRY_HEADER;
            while child < body.len() {
                let (k, _, s) = box_at(body.get(child..).ok_or("truncated sample entry")?)?;
                has_record |= matches!(&k, b"dvcC" | b"dvvC");
                child += s;
            }
            let mut entry = body.to_vec();
            if !has_record {
                entry.extend_from_slice(record);
            }
            out.extend(boxed(*b"dvh1", &entry));
            changed = true;
        } else {
            out.extend_from_slice(&stsd[at..at + size]);
        }
        at += size;
    }
    Ok(changed.then_some(out))
}

pub struct Job {
    pub id: u32,
    pub dir: PathBuf,
    /// The keyframe this run started on.
    pub start: f64,
    /// Where the next GOP starts: `start` plus every duration read so far.
    pub next_start: f64,
    /// GOPs already taken from ffmpeg's playlist.
    pub read: usize,
    /// How far into its playlist's entries (counted from the first `#EXTINF`) those GOPs reach, in bytes.
    pub list_at: u64,
    /// The subtitle tracks this run writes (`Spec::text`).
    pub text: Vec<usize>,
    pub stopped: bool,
    /// `Some(true)` once ffmpeg has exited cleanly (it reached the end), `Some(false)` on a failure.
    pub exit: Option<bool>,
    pub pid: u32,
    /// The bytes of the GOPs it has written, counted as the session takes them.
    pub bytes: u64,
    began: Instant,
    /// Since when it has been stopped, and how long it was stopped before that: time paused is no time pulling.
    paused_since: Option<Instant>,
    paused: Duration,
    child: Child,
    stderr: Option<tokio::task::JoinHandle<String>>,
    permit: Option<crate::state::ProducerPermit>,
}

/// A run's pull, as one log line: how much of the film it made, how fast while it ran, and why it is over.
/// `running` and `paused` are seconds; `bytes` is what it wrote, which for a copy is about what it read — the video
/// is copied as it is, and only the audio is re-encoded.
fn pull_summary(id: u32, start: f64, media: f64, bytes: u64, running: f64, paused: f64, why: &str) -> String {
    let mb = bytes as f64 / 1e6;
    let rate = match running > 0.0 {
        true => format!("{:.1}x realtime, {:.1} Mbit/s", media / running, bytes as f64 * 8.0 / 1e6 / running),
        false => "not run".to_string(),
    };
    format!(
        "job {id} from {start:.1}s: {media:.1}s of media, {mb:.1} MB in {running:.1}s running ({rate}), \
         paused {paused:.0}s, {why}"
    )
}

impl Job {
    pub fn spawn(
        ffmpeg: &str,
        id: u32,
        start: f64,
        spec: &Spec<'_>,
        permit: crate::state::ProducerPermit,
    ) -> std::io::Result<Job> {
        std::fs::create_dir_all(spec.dir)?;
        let ca = Path::new(CA_BUNDLE).exists().then_some(CA_BUNDLE);
        let mut cmd = Command::new(ffmpeg);
        cmd.args(args(spec, ca))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        // Its own process group, so pausing and killing reach everything it runs.
        #[cfg(unix)]
        cmd.process_group(0);
        let mut child = cmd.spawn()?;
        let pid = child.id().unwrap_or(0);
        register_group(pid);
        // Drained concurrently so a chatty failure cannot block ffmpeg on a full pipe; only the tail
        // is kept, for the one line logged if the run fails.
        let stderr = child.stderr.take().map(|mut pipe| {
            tokio::spawn(async move {
                let mut tail = Vec::new();
                let mut buf = [0u8; 1024];
                while let Ok(n) = pipe.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    tail.extend_from_slice(&buf[..n]);
                    if tail.len() > STDERR_TAIL {
                        tail.drain(..tail.len() - STDERR_TAIL);
                    }
                }
                String::from_utf8_lossy(&tail).into_owned()
            })
        });
        Ok(Job {
            id,
            dir: spec.dir.to_path_buf(),
            start,
            next_start: start,
            read: 0,
            list_at: 0,
            text: spec.text.to_vec(),
            stopped: false,
            exit: None,
            pid,
            bytes: 0,
            began: Instant::now(),
            paused_since: None,
            paused: Duration::ZERO,
            child,
            stderr,
            permit: Some(permit),
        })
    }

    /// The run's pull so far (`pull_summary`), ending for `why`.
    pub fn pull_line(&self, why: &str) -> String {
        let paused = self.paused + self.paused_since.map_or(Duration::ZERO, |t| t.elapsed());
        let running = self.began.elapsed().saturating_sub(paused);
        let media = self.next_start - self.start;
        pull_summary(self.id, self.start, media, self.bytes, running.as_secs_f64(), paused.as_secs_f64(), why)
    }

    /// Whether the run is still starting: under `within` old, still running, and not one GOP taken from it yet.
    /// Replacing such a run wastes its seek into the source and the new one's too.
    pub fn starting(&self, within: Duration) -> bool {
        self.read == 0 && self.exit.is_none() && !self.stopped && self.began.elapsed() < within
    }

    /// Has ffmpeg exited? Reaps it if so.
    pub fn poll_exit(&mut self) -> Option<bool> {
        if self.exit.is_none() {
            if let Ok(Some(status)) = self.child.try_wait() {
                self.exit = Some(status.success());
                self.permit = None;
                // The leader is reaped, but an ffmpeg helper may still share its process group.
                // Stop those descendants before surrendering the numeric id: after this point the
                // pid is eligible for reuse and must never be signalled again.
                kill_group(self.pid);
                unregister_group(self.pid);
            }
        }
        self.exit
    }

    /// Stop ffmpeg where it is: no CPU, no reads. The window ahead of the player is full.
    ///
    /// Gives its `MAX_ACTIVE_REMUXES` permit back too: a SIGSTOPped process costs no CPU and little memory, so
    /// the cap only needs to bound what is actually RUNNING at once, not every session merely holding a
    /// paused one a few segments ahead of its player. `resume` has to be handed a fresh permit for exactly
    /// this reason — one has to be had again from the same pool before this can run any more.
    pub fn pause(&mut self) {
        if self.exit.is_none() && !self.stopped {
            signal_group(self.pid, den_process::signal::STOP);
            self.stopped = true;
            self.paused_since = Some(Instant::now());
            self.permit = None;
        }
    }

    /// Whether this job is paused and could run again given a permit — never true once it has exited.
    pub fn resumable(&self) -> bool {
        self.exit.is_none() && self.stopped
    }

    pub fn resume(&mut self, permit: crate::state::ProducerPermit) {
        if self.resumable() {
            signal_group(self.pid, den_process::signal::CONTINUE);
            self.stopped = false;
            self.permit = Some(permit);
            if let Some(since) = self.paused_since.take() {
                self.paused += since.elapsed();
            }
        }
    }

    pub fn parked_for(&self) -> Option<Duration> {
        (self.exit.is_none() && self.stopped)
            .then(|| self.paused_since.map_or(Duration::ZERO, |at| at.elapsed()))
    }

    /// The tail of ffmpeg's stderr, once it has exited.
    pub fn take_stderr(&mut self) -> Option<tokio::task::JoinHandle<String>> {
        self.stderr.take()
    }

    /// Kill the run, reap it, and drop the partial GOP it was writing.
    pub async fn stop(mut self) {
        if self.exit.is_none() {
            // A stopped process dies of SIGKILL as readily as a running one.
            kill_group(self.pid);
            let _ = tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await;
            self.exit = Some(false);
            unregister_group(self.pid);
        }
        if let Ok(rd) = std::fs::read_dir(&self.dir) {
            for e in rd.flatten() {
                if e.file_name().to_string_lossy().ends_with(".tmp") {
                    let _ = std::fs::remove_file(e.path());
                }
            }
        }
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        // Only while it has not been reaped: once it has, the pid can belong to someone else.
        if self.exit.is_none() {
            kill_group(self.pid);
            unregister_group(self.pid);
        }
    }
}

/// Every live ffmpeg's process group, so shutdown can kill them without depending on drop order —
/// den-reel's registry, for the same reason.
static LIVE_GROUPS: den_process::Registry = den_process::Registry::new();

pub(crate) fn register_group(pgid: u32) {
    LIVE_GROUPS.register(Some(pgid));
}

pub(crate) fn unregister_group(pgid: u32) {
    LIVE_GROUPS.unregister(Some(pgid));
}

/// SIGKILL every ffmpeg still running. Returns how many groups it signalled.
pub fn kill_live_groups() -> usize {
    LIVE_GROUPS.kill_all()
}

pub fn live_groups() -> usize {
    LIVE_GROUPS.len()
}

#[cfg(test)]
pub(crate) fn is_group_live(pgid: u32) -> bool {
    LIVE_GROUPS.contains(pgid)
}

/// How long a test waits on a real event (a script reporting its pid, a process dying) before it calls the
/// event lost. Not a pace: the first exec of a freshly written script is assessed by the OS (macOS spends
/// 0.5 to 0.75 s on it, longer under load), so a tight deadline fails on the first run after a compile. The
/// waits return the moment the event happens; this only bounds a hang.
#[cfg(all(test, unix))]
const TEST_EVENT_BOUND: std::time::Duration = std::time::Duration::from_secs(60);

/// Wait for a spawned fake tool to write its descendant's pid into `file`. Fails at once, with the task's
/// outcome, if the task ends first: the tool never started, and no pid is coming.
#[cfg(all(test, unix))]
pub(crate) async fn reported_pid<T>(file: &std::path::Path, task: &tokio::task::JoinHandle<T>) -> i32 {
    let began = std::time::Instant::now();
    loop {
        if let Some(pid) = std::fs::read_to_string(file).ok().and_then(|s| s.trim().parse().ok()) {
            return pid;
        }
        assert!(!task.is_finished(), "the task ended before its tool reported a pid");
        assert!(began.elapsed() < TEST_EVENT_BOUND, "the tool did not report a pid");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// Wait for process `pid` to be gone.
#[cfg(all(test, unix))]
pub(crate) async fn wait_gone(pid: i32, what: &str) {
    tokio::time::timeout(TEST_EVENT_BOUND, async {
        while unsafe { libc::kill(pid, 0) } == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn a_normally_exiting_job_disarms_its_group_and_stops_descendants() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

        static N: AtomicUsize = AtomicUsize::new(0);
        let base = std::env::temp_dir().join(format!(
            "den-remux-job-group-{}-{}",
            std::process::id(),
            N.fetch_add(1, Relaxed)
        ));
        std::fs::create_dir_all(&base).unwrap();
        let descendant_file = base.join("descendant.pid");
        let script = base.join("fake-ffmpeg");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\nsleep 30 & child=$!\necho $child > '{}'\nexit 0\n",
                descendant_file.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut cfg = crate::config::Config::from_env();
        cfg.max_active_remuxes = 1;
        let state = crate::state::AppState::new(cfg);
        let permit = state.try_acquire_producer_slot(false).unwrap();
        let output = base.join("output");
        let spec = Spec {
            input: "/ignored",
            seek: None,
            video: Video::Copy { tag: None, dovi: Dovi::Absent },
            audio: 0,
            audio_out: AudioOut::Copy,
            text: &[],
            dir: &output,
        };
        let mut job = Job::spawn(script.to_str().unwrap(), 1, 0.0, &spec, permit).unwrap();
        let pgid = job.pid;
        // The fake is a freshly written script, so its first exec waits on the OS's assessment
        // (see TEST_EVENT_BOUND): bound the wait for its exit by that, not by how long it runs.
        tokio::time::timeout(TEST_EVENT_BOUND, async {
            while !descendant_file.exists() || job.poll_exit().is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("fake job did not exit");
        assert!(!is_group_live(pgid), "reaped job stayed registered");

        let descendant: u32 = std::fs::read_to_string(&descendant_file).unwrap().trim().parse().unwrap();
        tokio::time::timeout(TEST_EVENT_BOUND, async {
            loop {
                let output = std::process::Command::new("ps")
                    .args(["-o", "stat=", "-p", &descendant.to_string()])
                    .output()
                    .unwrap();
                let running = output.status.success()
                    && output
                        .stdout
                        .iter()
                        .copied()
                        .find(|byte| !byte.is_ascii_whitespace())
                        .is_some_and(|byte| byte != b'Z');
                if !running {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("normal job exit left its descendant alive");
        std::fs::remove_dir_all(base).ok();
    }

    #[test]
    fn a_runs_pull_line_says_how_fast_it_made_the_film_while_it_ran() {
        assert_eq!(
            pull_summary(2, 75.3, 41.2, 23_100_000, 5.0, 60.4, "replaced"),
            "job 2 from 75.3s: 41.2s of media, 23.1 MB in 5.0s running (8.2x realtime, 37.0 Mbit/s), \
             paused 60s, replaced"
        );
        assert_eq!(
            pull_summary(0, 0.0, 0.0, 0, 0.0, 0.0, "session ended"),
            "job 0 from 0.0s: 0.0s of media, 0.0 MB in 0.0s running (not run), paused 0s, session ended"
        );
    }

    #[test]
    fn the_alignment_flags_are_all_there() {
        let dir = Path::new("/scratch/s-x/j1");
        let spec = Spec {
            input: "https://cdn.example/f.mkv",
            seek: seek_for(13.0),
            video: Video::Copy { tag: Some("hvc1"), dovi: Dovi::Absent },
            audio: 1,
            audio_out: AudioOut::Stereo,
            text: &[],
            dir,
        };
        let a = args(&spec, Some(CA_BUNDLE));
        let joined = a.join(" ");
        assert_eq!(joined.matches("-bsf").count(), 1, "{joined}");
        let dovi = Spec { video: Video::Copy { tag: Some("hvc1"), dovi: Dovi::Strip }, ..spec };
        let d = args(&dovi, None).join(" ");
        assert!(
            d.contains(&format!(
                "-tag:v hvc1 -bsf:v dovi_rpu=strip=1,filter_units=remove_types=62|63,{CLAMP_DURATION} "
            )),
            "the base layer alone, with no dvcC, its durations clamped: {d}"
        );
        assert_eq!(d.matches("-bsf").count(), 1, "one chain, or the last -bsf:v replaces the others: {d}");
        let copy = format!(
            "-map 0:V:0 -map 0:a:1 -c:v copy -tag:v hvc1 -bsf:v {CLAMP_DURATION} -c:a aac -ac 2 -b:a 192k"
        );
        for want in [
            "-copyts -start_at_zero -noaccurate_seek -ss 13.135000 -i https://cdn.example/f.mkv",
            copy.as_str(),
            "-avoid_negative_ts disabled",
            "-f hls -hls_time 0 -hls_segment_type fmp4",
            "-hls_segment_options movflags=+frag_discont+skip_sidx",
            "-hls_flags temp_file",
            "-tls_verify 1 -ca_file /etc/ssl/certs/ca-certificates.crt",
            "-hls_segment_filename /scratch/s-x/j1/g%d.m4s /scratch/s-x/j1/gops.m3u8",
        ] {
            assert!(joined.contains(want), "missing `{want}` in: {joined}");
        }
        assert!(a.iter().position(|x| x == "-ss") < a.iter().position(|x| x == "-i"), "-ss is an input seek");
    }

    #[test]
    fn a_transcode_stays_on_the_gpu_and_keeps_the_source_keyframes() {
        let spec = Spec {
            input: "/f.mkv",
            seek: seek_for(13.0),
            video: Video::Transcode {
                device: "/dev/dri/renderD128".into(),
                width: 1920,
                height: 800,
                tonemap: true,
                preset: HD1080,
                software_decode: false,
                keyframes: Keyframes::Source,
            },
            audio: 0,
            audio_out: AudioOut::Stereo,
            text: &[],
            dir: Path::new("/d"),
        };
        let a = args(&spec, None);
        let joined = a.join(" ");
        for want in [
            "-hwaccel vaapi -hwaccel_device /dev/dri/renderD128 -hwaccel_output_format vaapi -ss 13.135000 -i /f.mkv",
            "-vf tonemap_vaapi=format=nv12:t=bt709:m=bt709:p=bt709,scale_vaapi=w=1920:h=800:format=nv12",
            "-c:v h264_vaapi -profile:v high -level:v 4.1 -b:v 8000000 -maxrate 12000000 -bufsize 16000000",
            "-force_key_frames source",
            "-f hls -hls_time 0",
        ] {
            assert!(joined.contains(want), "missing `{want}` in: {joined}");
        }
        assert!(!joined.contains("-tag:v") && !joined.contains("-c:v copy"));
        let sdr = Spec {
            video: Video::Transcode {
                device: "/d".into(),
                width: 1280,
                height: 720,
                tonemap: false,
                preset: HD720,
                software_decode: false,
                keyframes: Keyframes::Source,
            },
            ..spec
        };
        let sdr_args = args(&sdr, None).join(" ");
        assert!(sdr_args.contains("-vf scale_vaapi=w=1280:h=720:format=nv12 "));
        assert!(sdr_args.contains("-b:v 3000000 -maxrate 4500000 -bufsize 6000000"), "{sdr_args}");
        let unknown = Spec {
            video: Video::Transcode {
                device: "/d".into(),
                width: 0,
                height: 0,
                tonemap: false,
                preset: HD1080,
                software_decode: false,
                keyframes: Keyframes::Source,
            },
            ..sdr
        };
        assert!(args(&unknown, None).join(" ").contains("-vf scale_vaapi=w=-2:h=1080:format=nv12 "));
    }

    /// An MPEG-TS's or AVI's grid: keyframes forced at its times from the run's start on, the run read from 12 s before
    /// its start and cut back to it, picture and sound alike — and MPEG-4 Part 2 decoded on the CPU and uploaded.
    #[test]
    fn a_grid_transcode_forces_the_grid_and_cuts_a_padded_seek_back_to_its_start() {
        let grid = |start: f64| Keyframes::Grid { times: vec![0.021, 6.021, 12.021, 18.021, 24.021], start };
        let video = |software_decode, start| Video::Transcode {
            device: "/dev/dri/renderD128".into(),
            width: 320,
            height: 180,
            tonemap: false,
            preset: HD1080,
            software_decode,
            keyframes: grid(start),
        };
        let spec = Spec {
            input: "/f.ts",
            seek: grid_seek(18.021),
            video: video(false, 18.021),
            audio: 0,
            audio_out: AudioOut::Stereo,
            text: &[],
            dir: Path::new("/d"),
        };
        let joined = args(&spec, None).join(" ");
        let ticks = "setpts='if(gt(FR,0),round(PTS*TB*FR)/(FR*TB),PTS)'";
        for want in [
            "-hwaccel vaapi -hwaccel_device /dev/dri/renderD128 -hwaccel_output_format vaapi -ss 6.021000 -i /f.ts",
            &format!("-vf {ticks},trim=start=18.001000,scale_vaapi=w=320:h=180:format=nv12 -c:v h264_vaapi"),
            "-force_key_frames 24.001 -g 1000",
            "-af atrim=start=18.001000 -c:a aac -ac 2",
        ] {
            assert!(joined.contains(want), "missing `{want}` in: {joined}");
        }
        assert!(!joined.contains("source") && !joined.contains("init_hw_device"), "{joined}");

        // Within the pad of the start, it reads from the start of the file, and is still cut back.
        assert_eq!(grid_seek(6.021), None);
        let near = Spec { seek: grid_seek(6.021), video: video(false, 6.021), ..spec };
        let joined = args(&near, None).join(" ");
        assert!(!joined.contains("-ss "), "{joined}");
        assert!(
            joined.contains(",trim=start=6.001000,")
                && joined.contains("-force_key_frames 12.001,18.001,24.001 ")
        );

        // From the first keyframe there is nothing to cut, and the encode's first picture is a keyframe of its own.
        let first = Spec { seek: None, video: video(false, 0.021), ..near };
        let joined = args(&first, None).join(" ");
        assert!(
            !joined.contains("trim=start=")
                && joined.contains("-force_key_frames 6.001,12.001,18.001,24.001 ")
        );
        // Only the encoder's priming is cut from its audio.
        assert!(joined.contains("-af atrim=start_sample=1024 -c:a aac"), "{joined}");
        // From the last, there is none to force.
        let last = Spec { seek: grid_seek(24.021), video: video(false, 24.021), ..first };
        assert!(!args(&last, None).join(" ").contains("-force_key_frames"));

        // XviD: decoded in software, uploaded to the device the filter graph is given.
        let xvid = Spec { input: "/f.avi", seek: grid_seek(18.021), video: video(true, 18.021), ..last };
        let joined = args(&xvid, None).join(" ");
        for want in [
            "-init_hw_device vaapi=va:/dev/dri/renderD128 -filter_hw_device va -ss 6.021000 -i /f.avi",
            &format!("-vf {ticks},trim=start=18.001000,format=nv12,hwupload,scale_vaapi=w=320:h=180:format=nv12 -c:v"),
        ] {
            assert!(joined.contains(want), "missing `{want}` in: {joined}");
        }
        assert!(!joined.contains("-hwaccel"), "{joined}");
    }

    /// A fragmented init as ffmpeg writes it, cut down: ftyp, then moov with a video and an audio trak.
    fn init_with(entry: &[u8; 4], stco_count: u32) -> Vec<u8> {
        let mut visual = vec![0u8; 78];
        visual[7] = 1; // data_reference_index
        visual.extend(boxed(*b"hvcC", &[1, 2, 3, 4, 5]));
        let video_entry = boxed(*entry, &visual);
        let audio_entry = boxed(*b"mp4a", &[0u8; 28]);
        let trak = |entry: Vec<u8>| {
            let mut stsd = vec![0, 0, 0, 0, 0, 0, 0, 1];
            stsd.extend(entry);
            let mut stbl = boxed(*b"stsd", &stsd);
            let mut stco = vec![0, 0, 0, 0];
            stco.extend(stco_count.to_be_bytes());
            stbl.extend(boxed(*b"stco", &stco));
            let minf = boxed(*b"minf", &boxed(*b"stbl", &stbl));
            boxed(*b"trak", &boxed(*b"mdia", &minf))
        };
        let mut moov = trak(video_entry);
        moov.extend(trak(audio_entry));
        moov.extend(boxed(*b"mvex", &[0u8; 8]));
        let mut file = boxed(*b"ftyp", b"iso5\0\0\0\0iso5");
        file.extend(boxed(*b"moov", &moov));
        file
    }

    /// FFmpeg 9's own 7.1 AAC (`testdata/aac71.mp4`, configuration 12) names configuration 7 afterwards: that field
    /// changes and no other byte, and a second pass changes nothing.
    #[test]
    fn a_7_1_aac_init_names_channel_configuration_7() {
        let init = std::fs::read(concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/aac71.mp4")).unwrap();
        assert_eq!(aac_channel_configs(&init), [12], "the fixture is what FFmpeg 9 writes");
        let fixed = aac_config_7(&init).unwrap();
        assert_eq!(aac_channel_configs(&fixed), [7]);
        assert_eq!(fixed.len(), init.len());
        let changed = (0..init.len()).filter(|&i| init[i] != fixed[i]).count();
        assert_eq!(changed, 1, "one byte of the AudioSpecificConfig");
        assert_eq!(aac_config_7(&fixed).unwrap(), fixed);
    }

    /// Any other configuration, and an init whose audio entry carries no AAC config, is left as it is.
    #[test]
    fn only_channel_configuration_12_is_rewritten() {
        let init = std::fs::read(concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/aac71.mp4")).unwrap();
        let at = asc_offsets(&init).unwrap()[0];
        for other in [0u16, 2, 6, 7, 11, 13] {
            let mut named = init.clone();
            let asc = u16::from_be_bytes([named[at], named[at + 1]]);
            named[at..at + 2].copy_from_slice(&((asc & !(0xf << 3)) | (other << 3)).to_be_bytes());
            assert_eq!(aac_config_7(&named).unwrap(), named, "configuration {other}");
        }
        let no_config = init_with(b"hvc1", 0);
        assert_eq!(aac_config_7(&no_config).unwrap(), no_config);
    }

    /// Every box in `b` walked to the end, recursing into `into`: the sizes all add up or this panics.
    fn walk_clean(b: &[u8], into: &[&[u8; 4]], seen: &mut Vec<String>) {
        let mut at = 0;
        while at < b.len() {
            let (kind, body, size) = box_at(&b[at..]).unwrap();
            seen.push(String::from_utf8_lossy(&kind).into_owned());
            if into.iter().any(|k| **k == kind) {
                walk_clean(body, into, seen);
            } else if &kind == b"stsd" {
                walk_clean(&body[8..], &[], seen);
            } else if &kind == b"dvh1" {
                walk_clean(&body[78..], &[], seen);
            }
            at += size;
        }
        assert_eq!(at, b.len());
    }

    #[test]
    fn a_recordless_profile5_init_gets_dvh1_and_a_dvcc_with_every_size_above_it_fixed() {
        for entry in [b"hvc1", b"dvh1"] {
            let init = init_with(entry, 0);
            let patched = add_dovi_record(&init, 5, 6).unwrap();
            assert_eq!(patched.len(), init.len() + 24);
            let mut seen = Vec::new();
            walk_clean(&patched, &[b"moov", b"trak", b"mdia", b"minf", b"stbl"], &mut seen);
            assert_eq!(seen.iter().filter(|k| *k == "dvh1").count(), 1);
            assert!(!seen.contains(&"hvc1".to_string()));
            let dvcc = patched.windows(4).position(|w| w == b"dvcC").unwrap() - 4;
            assert_eq!(
                &patched[dvcc..dvcc + 24],
                &[
                    0,
                    0,
                    0,
                    24,
                    b'd',
                    b'v',
                    b'c',
                    b'C',
                    1,
                    0,
                    5 << 1,
                    6 << 3 | 0b101,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0
                ]
            );
            assert_eq!(
                crate::probe::dovi_config(&patched[dvcc + 8..dvcc + 24]),
                Some(crate::probe::DolbyVision { profile: 5, compat: 0, level: 6 })
            );
            assert!(seen.contains(&"hvcC".to_string()) && seen.contains(&"mp4a".to_string()));
            assert_eq!(
                add_dovi_record(&patched, 5, 6).unwrap(),
                patched,
                "a record already there stays as it is"
            );
        }
    }

    /// ffmpeg's own init for a kept profile 5 copy of a source with no Dolby Vision record: patched, it is still one
    /// walkable file, with `dvh1`, the `hvcC` ffmpeg wrote and the `dvcC` added (`DOVI_INIT_OUT` keeps the file, to
    /// hand to ffprobe or a player).
    #[test]
    #[ignore = "needs ffmpeg"]
    fn ffmpegs_init_takes_the_dovi_record() {
        let dir = std::env::temp_dir().join(format!("den-remux-dovi-{}", std::process::id()));
        let input = concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/hevc.mkv");
        let spec = Spec {
            input,
            seek: None,
            video: Video::Copy { tag: Some("dvh1"), dovi: Dovi::Keep },
            audio: 0,
            audio_out: AudioOut::Stereo,
            text: &[],
            dir: &dir,
        };
        std::fs::create_dir_all(&dir).unwrap();
        let status = std::process::Command::new("ffmpeg").args(args(&spec, None)).status().unwrap();
        assert!(status.success());
        let init = std::fs::read(dir.join("init.mp4")).unwrap();
        let patched = add_dovi_record(&init, 5, 6).unwrap();
        let mut seen = Vec::new();
        walk_clean(&patched, &[b"moov", b"trak", b"mdia", b"minf", b"stbl"], &mut seen);
        for want in ["dvh1", "hvcC", "dvcC"] {
            assert!(seen.contains(&want.to_string()), "{want} in {seen:?}");
        }
        if let Ok(out) = std::env::var("DOVI_INIT_OUT") {
            std::fs::write(out, &patched).unwrap();
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn an_init_this_cannot_patch_safely_is_refused() {
        assert!(add_dovi_record(&init_with(b"hvc1", 3), 5, 6).unwrap_err().contains("chunk offsets"));
        assert!(add_dovi_record(&boxed(*b"ftyp", b"iso5"), 5, 6).is_err(), "no moov");
        let mut cut = init_with(b"hvc1", 0);
        cut.truncate(cut.len() - 5);
        assert!(add_dovi_record(&cut, 5, 6).is_err());
    }

    #[test]
    fn a_transcode_keeps_1080p_and_brings_its_rate_down_to_fit_the_link() {
        assert_eq!(preset_for(None), Some(HD1080), "nothing said: as before");
        assert_eq!(preset_for(Some(50_000_000)), Some(HD1080));
        assert_eq!(preset_for(Some(12_384_000)), Some(HD1080), "a 12 Mbit/s peak and 5.1 AAC");
        // The link a remote viewer on 6.6 Mbit/s measured: still 1080p, at about 4.1 Mbit/s, its peak inside the link.
        let remote = preset_for(Some(6_600_000)).unwrap();
        assert_eq!((remote.width, remote.height), (1920, 1080));
        assert!(remote.bitrate <= 4_500_000 && remote.bitrate >= 4_000_000, "{remote:?}");
        assert!(remote.peak + 384_000 <= 6_600_000, "{remote:?}");
        assert!(remote.head_start(6_600_000) <= 30.0, "its head start fits the cap");
        // Below 1080p's 4 Mbit/s floor, 720p; below 720p's 2, 540p; below 540p's 1, nothing.
        assert_eq!(preset_for(Some(6_383_999)).map(|p| p.height), Some(720));
        assert_eq!(preset_for(Some(6_384_000)).map(|p| p.height), Some(1080));
        assert_eq!(preset_for(Some(3_383_999)).map(|p| p.height), Some(540));
        assert_eq!(preset_for(Some(1_884_000)).map(|p| (p.height, p.bitrate)), Some((540, 1_000_000)));
        assert_eq!(preset_for(Some(1_883_999)), None, "below the floor no transcode fits");
    }

    #[test]
    fn the_start_of_the_file_is_not_a_seek_and_file_inputs_get_no_http_flags() {
        assert_eq!(seek_for(0.0), None);
        let spec = Spec {
            input: "/tmp/f.mkv",
            seek: None,
            video: Video::Copy { tag: None, dovi: Dovi::Absent },
            audio: 0,
            audio_out: AudioOut::Stereo,
            text: &[],
            dir: Path::new("/d"),
        };
        let a = args(&spec, None);
        assert!(!a.iter().any(|x| x == "-ss" || x == "-reconnect" || x == "-tls_verify" || x == "-tag:v"));
        // The encoder's priming frame goes where the audio starts, not before 0; a run from a seek needs no cut.
        assert!(a.join(" ").contains("-af atrim=start_sample=1024 -c:a aac"), "{a:?}");
        let seeking = args(&Spec { seek: seek_for(12.0), ..spec }, None);
        assert!(!seeking.iter().any(|x| x == "-af"), "{seeking:?}");
    }

    #[test]
    fn the_releases_own_subtitles_are_more_outputs_of_the_same_run() {
        let dir = Path::new("/scratch/s-x/j1");
        let spec = Spec {
            input: "/f.mkv",
            seek: seek_for(13.0),
            video: Video::Copy { tag: None, dovi: Dovi::Absent },
            audio: 0,
            audio_out: AudioOut::Stereo,
            text: &[3, 1],
            dir,
        };
        let a = args(&spec, None);
        let joined = a.join(" ");
        // Counting subtitle tracks of every kind, each written as WebVTT as its packets are read, after the HLS output
        // that is the run's own.
        let hls = "-hls_segment_filename /scratch/s-x/j1/g%d.m4s /scratch/s-x/j1/gops.m3u8";
        let first = "-map 0:s:3 -c:s webvtt -flush_packets 1 -avoid_negative_ts disabled -f webvtt /scratch/s-x/j1/t3.vtt";
        let second = "-map 0:s:1 -c:s webvtt -flush_packets 1 -avoid_negative_ts disabled -f webvtt /scratch/s-x/j1/t1.vtt";
        assert!(joined.ends_with(&format!("{hls} {first} {second}")), "{joined}");
        assert_eq!(text_file(dir, 3), Path::new("/scratch/s-x/j1/t3.vtt"));
        assert_eq!(a.iter().filter(|x| *x == "-copyts").count(), 1, "one timeline for every output");
        let none = Spec { text: &[], ..spec };
        assert!(!args(&none, None).join(" ").contains("webvtt"));
    }

    #[test]
    fn kept_dolby_vision_keeps_its_configuration_record() {
        let spec = Spec {
            input: "/f.mkv",
            seek: None,
            video: Video::Copy { tag: Some("dvh1"), dovi: Dovi::Keep },
            audio: 0,
            audio_out: AudioOut::Stereo,
            text: &[],
            dir: Path::new("/d"),
        };
        let joined = args(&spec, None).join(" ");
        let want = format!(
            "-c:v copy -tag:v dvh1 -strict unofficial -bsf:v {CLAMP_DURATION} -af atrim=start_sample=1024"
        );
        assert!(joined.contains(&want), "{joined}");
        assert!(!joined.contains("dovi_rpu") && !joined.contains("filter_units"), "the RPU stays: {joined}");
    }

    #[test]
    fn dolby_audio_for_a_player_that_plays_it_is_copied() {
        let spec = Spec {
            input: "/f.mkv",
            seek: seek_for(13.0),
            video: Video::Copy { tag: Some("hvc1"), dovi: Dovi::Absent },
            audio: 2,
            audio_out: AudioOut::Copy,
            text: &[],
            dir: Path::new("/d"),
        };
        let joined = args(&spec, None).join(" ");
        let want = format!("-map 0:a:2 -c:v copy -tag:v hvc1 -bsf:v {CLAMP_DURATION} -c:a copy -threads 1");
        assert!(joined.contains(&want), "{joined}");
        assert!(!joined.contains("aac") && !joined.contains("-ac 2"), "{joined}");
        let alignment = "-copyts -start_at_zero -noaccurate_seek -ss 13.135000";
        assert!(joined.contains(alignment), "the same alignment: {joined}");
    }

    #[test]
    fn surround_for_a_player_that_plays_it_is_aac_5_1() {
        let spec = Spec {
            input: "/f.mkv",
            seek: seek_for(13.0),
            video: Video::Copy { tag: Some("hvc1"), dovi: Dovi::Absent },
            audio: 1,
            audio_out: AudioOut::Surround,
            text: &[],
            dir: Path::new("/d"),
        };
        let joined = args(&spec, None).join(" ");
        let want = format!(
            "-map 0:a:1 -c:v copy -tag:v hvc1 -bsf:v {CLAMP_DURATION} -c:a aac -ac 6 -b:a 384k -threads 1"
        );
        assert!(joined.contains(&want), "{joined}");
        let alignment = "-copyts -start_at_zero -noaccurate_seek -ss 13.135000";
        assert!(joined.contains(alignment), "the same alignment: {joined}");
        assert_eq!(
            [AudioOut::Copy, AudioOut::Stereo, AudioOut::Surround, AudioOut::Surround71]
                .map(|o| o.channels(8)),
            [8, 2, 6, 8],
            "7.1 copied or kept 7.1 keeps its eight, converted otherwise comes down to two or six"
        );
    }

    /// A 2 h job's playlist as ffmpeg grows it: the header, then one `#EXTINF` and file name per GOP.
    fn playlist_of(gops: usize) -> String {
        let mut text =
            String::from("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:6\n#EXT-X-MAP:URI=\"init.mp4\"\n");
        for i in 0..gops {
            text.push_str(&format!("#EXTINF:{:.6},\ng{i}.m4s\n", 4.0 + (i % 7) as f64 * 0.25));
        }
        text
    }

    #[test]
    fn reading_the_playlist_in_tails_yields_every_gop_once_and_reads_little() {
        let dir = std::env::temp_dir().join(format!("den-remux-gops-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("gops.m3u8");
        let (total, late) = (1800, 1700);
        let (mut at, mut seen) = (0, Vec::new());
        let mut full_time = Duration::ZERO;
        let mut late_bytes = 0;
        let all = playlist_of(total);
        let header = all.find("#EXTINF").unwrap();
        let mut file = std::fs::File::create(&path).unwrap();
        std::io::Write::write_all(&mut file, &all.as_bytes()[..header]).unwrap();
        let mut written = header;
        let mut ends = all[header..].match_indices("m4s\n").map(|(i, _)| header + i + 4);
        for n in 1..=total {
            let end = ends.next().unwrap();
            std::io::Write::write_all(&mut file, &all.as_bytes()[written..end]).unwrap();
            written = end;
            let text = &all[..end];
            if n == late {
                // What a refresh costs this far in: the whole file before, the new GOP's lines now.
                let t = Instant::now();
                let old = parse_gops(&std::fs::read_to_string(&path).unwrap());
                full_time = t.elapsed();
                assert_eq!(old.len(), n);
                late_bytes = text.len();
            }
            let t = Instant::now();
            let (new, next) = read_gops(&path, at, seen.len());
            if n == late {
                eprintln!(
                    "refresh at GOP {n}: full re-read {late_bytes} B in {full_time:?}; tail {} B in {:?}",
                    next - at,
                    t.elapsed()
                );
                assert!(((next - at) as usize) < 64, "one GOP's two lines");
            }
            assert_eq!(new.len(), 1, "GOP {n}");
            at = next;
            seen.extend(new);
        }
        assert_eq!(seen, parse_gops(&playlist_of(total)));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_header_that_grows_a_byte_mid_run_loses_no_gop() {
        let dir = std::env::temp_dir().join(format!("den-remux-gops-hdr-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("gops.m3u8");
        // ffmpeg rewrites the whole file per GOP, with TARGETDURATION the longest GOP so far, rounded.
        let durs: Vec<f64> =
            (0..40).map(|i| if i == 20 { 9.6 } else { 4.0 + (i % 5) as f64 * 0.5 }).collect();
        let write = |n: usize| {
            let target = durs[..n].iter().cloned().fold(0.0, f64::max).round() as u64;
            let mut text = format!(
                "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:{target}\n#EXT-X-MAP:URI=\"init.mp4\"\n"
            );
            for (i, d) in durs[..n].iter().enumerate() {
                text.push_str(&format!("#EXTINF:{d:.6},\ng{i}.m4s\n"));
            }
            std::fs::write(&path, text).unwrap();
        };
        let (mut at, mut seen) = (0, Vec::new());
        for n in 1..=durs.len() {
            write(n);
            let (new, next) = read_gops(&path, at, seen.len());
            at = next;
            seen.extend(new);
        }
        let want: Vec<(String, f64)> =
            durs.iter().enumerate().map(|(i, d)| (format!("g{i}.m4s"), *d)).collect();
        assert_eq!(seen, want);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_resume_point_that_is_not_after_a_newline_falls_back_to_the_whole_file() {
        let dir = std::env::temp_dir().join(format!("den-remux-gops-fb-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("gops.m3u8");
        std::fs::write(&path, playlist_of(10)).unwrap();
        // Three taken, but an offset that lands mid-line.
        let (gops, _) = read_gops(&path, 5, 3);
        assert_eq!(
            gops.iter().map(|g| g.0.as_str()).collect::<Vec<_>>(),
            ["g3.m4s", "g4.m4s", "g5.m4s", "g6.m4s", "g7.m4s", "g8.m4s", "g9.m4s"]
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_tail_stops_before_an_extinf_without_its_name_and_a_line_without_its_newline() {
        let head = "#EXTM3U\n#EXTINF:2.5,\ng0.m4s\n";
        let (gops, used) = parse_gops_tail(&format!("{head}#EXTINF:3.0,\n"));
        assert_eq!((gops.len(), used), (1, head.len()));
        let (gops, used) = parse_gops_tail(&format!("{head}#EXTINF:3.0,\ng1.m4s"));
        assert_eq!((gops.len(), used), (1, head.len()), "the EXTINF is read again with its name");
        let (gops, used) = parse_gops_tail(&format!("{head}#EXTINF:3.0,\ng1.m4s\n#EXT-X-ENDLIST\n"));
        assert_eq!(gops.len(), 2);
        assert_eq!(used, head.len() + "#EXTINF:3.0,\ng1.m4s\n#EXT-X-ENDLIST\n".len());
    }

    #[test]
    fn seven_one_for_a_player_that_plays_it_is_aac_7_1() {
        let spec = Spec {
            input: "/f.mkv",
            seek: seek_for(13.0),
            video: Video::Copy { tag: None, dovi: Dovi::Absent },
            audio: 1,
            audio_out: AudioOut::Surround71,
            text: &[],
            dir: Path::new("/d"),
        };
        let joined = args(&spec, None).join(" ");
        let want =
            format!("-map 0:a:1 -c:v copy -bsf:v {CLAMP_DURATION} -c:a aac -ac 8 -b:a 512k -threads 1");
        assert!(joined.contains(&want), "{joined}");
    }

    #[test]
    fn ffmpegs_playlist_yields_finished_gops_only() {
        let text = "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:4\n#EXT-X-MAP:URI=\"init.mp4\"\n\
                    #EXTINF:2.500000,\ng0.m4s\n#EXTINF:3.000000,\ng1.m4s\n#EXTINF:1.0,\n../escape.m4s\n";
        assert_eq!(parse_gops(text), vec![("g0.m4s".to_string(), 2.5), ("g1.m4s".to_string(), 3.0)]);
        assert!(parse_gops("").is_empty());
    }
}
