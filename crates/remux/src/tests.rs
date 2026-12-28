//! Tests that need the fixtures in testdata/ or a whole AppState.
//!
//! The probe tests run everywhere. The `#[ignore]`d ones run real ffmpeg against a local origin that
//! plays scout (a stream list, a 302 play URL, Range-served files). The image's ffmpeg is held to exact
//! segment timing; ffmpeg 8's known one-GOP seek rewind is bounded separately for local runs.

use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, StatusCode};

use crate::config::Config;
use crate::probe::{self, Source, VideoCodec};
use crate::state::{AppState, Refused};

struct NeverBody;

impl hyper::body::Body for NeverBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        std::task::Poll::Pending
    }
}

#[tokio::test(start_paused = true)]
async fn an_incomplete_request_body_has_a_deadline() {
    assert!(crate::read_body(NeverBody).await.is_none());
}

fn testdata(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata").join(name)
}

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(testdata(name)).unwrap_or_else(|e| panic!("{name}: {e}"))
}

/// ffprobe's keyframe lists for the fixtures (testdata/README.md records the command).
const H264_MKV_KF: [f64; 11] = [0.0, 2.5, 5.0, 8.0, 10.5, 13.0, 16.0, 19.5, 22.0, 24.0, 27.5];
const HEVC_MKV_KF: [f64; 10] = [0.0, 3.0, 6.5, 9.0, 12.0, 15.5, 18.0, 21.0, 24.5, 27.0];
const H264_MP4_KF: [f64; 10] = [0.0, 3.5, 6.0, 9.0, 11.5, 15.0, 18.0, 20.5, 24.0, 27.0];
const MOOV_END_KF: [f64; 3] = [0.0, 2.0, 5.0];
const AV1_KF: [f64; 10] = [0.0, 2.5, 6.0, 8.5, 12.0, 14.0, 18.5, 21.0, 24.0, 27.5];

fn assert_keyframes(got: &[f64], want: &[f64]) {
    assert_eq!(got.len(), want.len(), "keyframes: got {got:?}, want {want:?}");
    for (g, w) in got.iter().zip(want) {
        assert!((g - w).abs() < 1e-3, "keyframes: got {got:?}, want {want:?}");
    }
}

async fn probe_with_head(bytes: &[u8], head: usize) -> probe::MediaInfo {
    probe::probe(&Source::Mem(bytes), &bytes[..head.min(bytes.len())]).await.expect("probes")
}

#[tokio::test]
async fn matroska_cues_match_ffprobes_keyframes() {
    let bytes = fixture("h264.mkv");
    // The whole head, and a head too short to hold even Tracks — everything then comes through the
    // SeekHead, which is the path a real 60 GB file takes for its Cues.
    for head in [crate::scout::HEAD_BYTES as usize, 200] {
        let info = probe_with_head(&bytes, head).await;
        assert_keyframes(&info.keyframes, &H264_MKV_KF);
        assert_eq!(info.video, VideoCodec::H264);
        assert!(info.codecs.as_deref().is_some_and(|c| c.starts_with("avc1.64")), "{:?}", info.codecs);
        assert!((info.duration - 30.021).abs() < 1e-3, "{}", info.duration);
        assert_eq!((info.width, info.height), (320, 180));
        let langs: Vec<_> = info.audio.iter().map(|a| a.language.as_deref()).collect();
        assert_eq!(langs, [Some("eng"), Some("swe")]);
        assert_eq!(info.audio[0].codec, "A_AC3");
        assert_eq!(info.audio[1].channels, 1);
        assert_byte_index(&info, bytes.len());
    }
}

/// A byte index with an entry for every keyframe, going forward through the file as its keyframes do.
fn assert_byte_index(info: &probe::MediaInfo, file: usize) {
    let times: Vec<f64> = info.byte_index.iter().map(|(t, _)| *t).collect();
    assert_eq!(times, info.keyframes);
    assert!(info.byte_index.windows(2).all(|w| w[0].1 < w[1].1), "{:?}", info.byte_index);
    assert!(info.byte_index.last().unwrap().1 < file as u64);
}

#[tokio::test]
async fn an_hdr10_release_reads_as_hdr_and_is_tone_mapped() {
    let info = probe_with_head(&fixture("hdr10.mkv"), crate::scout::HEAD_BYTES as usize).await;
    assert_keyframes(&info.keyframes, &HEVC_MKV_KF);
    assert_eq!(info.video, VideoCodec::Hevc);
    assert!(
        info.codecs.as_deref().is_some_and(|c| c.starts_with("hvc1.2.4.L")),
        "Main 10: {:?}",
        info.codecs
    );
    assert!(info.hdr, "the PQ transfer");
    assert_eq!(info.frame_rate.map(|f| (f * 1000.0).round()), Some(24_000.0), "Matroska's DefaultDuration");
    assert!(info.dolby_vision.is_none());
    assert!(crate::session::tonemaps(&info), "a conversion of it has to tone-map, or it plays nowhere");
}

#[tokio::test]
async fn surround_matroska_reads_each_tracks_channels() {
    let info = probe_with_head(&fixture("surround.mkv"), crate::scout::HEAD_BYTES as usize).await;
    assert_keyframes(&info.keyframes, &H264_MKV_KF);
    let tracks: Vec<_> = info.audio.iter().map(|a| (a.codec.as_str(), a.channels)).collect();
    assert_eq!(tracks, [("A_AAC", 6), ("A_AAC", 8)]);
}

/// `subs.mkv` carries SRT English, ASS Finnish and a forced SRT Swedish; `h264.mkv` has none.
#[tokio::test]
async fn matroska_subtitle_tracks_are_listed_with_their_kind_and_flags() {
    let info = probe_with_head(&fixture("subs.mkv"), crate::scout::HEAD_BYTES as usize).await;
    let tracks: Vec<_> =
        info.subtitles.iter().map(|t| (t.codec.as_str(), t.language.as_deref(), t.text, t.forced)).collect();
    assert_eq!(
        tracks,
        [
            ("S_TEXT/UTF8", Some("eng"), true, false),
            ("S_TEXT/ASS", Some("fin"), true, false),
            ("S_TEXT/UTF8", Some("swe"), true, true),
        ]
    );
    assert!(probe_with_head(&fixture("h264.mkv"), crate::scout::HEAD_BYTES as usize)
        .await
        .subtitles
        .is_empty());
}

#[tokio::test]
async fn hevc_matroska_gives_an_hvc1_codec_string() {
    let info = probe_with_head(&fixture("hevc.mkv"), crate::scout::HEAD_BYTES as usize).await;
    assert_keyframes(&info.keyframes, &HEVC_MKV_KF);
    assert_eq!(info.video, VideoCodec::Hevc);
    assert!(info.codecs.as_deref().is_some_and(|c| c.starts_with("hvc1.1.6.L")), "{:?}", info.codecs);
    assert_eq!(info.audio[0].codec, "A_EAC3");
    assert!(!info.hdr, "the fixture is SDR");
}

#[tokio::test]
async fn av1_matroska_and_mp4_give_the_same_av01_codec_string() {
    let mkv = probe_with_head(&fixture("av1.mkv"), crate::scout::HEAD_BYTES as usize).await;
    assert_keyframes(&mkv.keyframes, &AV1_KF);
    assert_eq!(mkv.video, VideoCodec::Av1);
    let codecs = mkv.codecs.clone().unwrap();
    assert!(codecs.starts_with("av01.0.") && codecs.ends_with("M.10.0.110.09.16.09.0"), "HDR10: {codecs}");
    assert!(mkv.hdr, "the PQ transfer");
    assert_eq!((mkv.width, mkv.height), (320, 180));
    assert_eq!(mkv.audio[0].codec, "A_OPUS");
    let mp4 = probe_with_head(&fixture("av1.mp4"), crate::scout::HEAD_BYTES as usize).await;
    assert_keyframes(&mp4.keyframes, &AV1_KF);
    assert_eq!(mp4.video, VideoCodec::Av1);
    assert_eq!(mp4.codecs, mkv.codecs, "the av01 sample entry's av1C and colr");
    assert!(mp4.hdr);
    assert_eq!(
        mp4.frame_rate.map(|f| format!("{f:.2}")).as_deref(),
        Some("24.00"),
        "the samples over stts's time"
    );
}

#[tokio::test]
async fn mp4_sample_tables_match_ffprobes_keyframes() {
    let bytes = fixture("h264.mp4");
    let info = probe_with_head(&bytes, crate::scout::HEAD_BYTES as usize).await;
    assert_keyframes(&info.keyframes, &H264_MP4_KF);
    assert_byte_index(&info, bytes.len());
    assert_eq!(info.byte_index[0].1, 0, "an MP4's index counts the video samples before each keyframe");
    // Its tracks' sample sizes: all but the file's own boxes.
    let (video, audio) = (info.video_bytes.unwrap(), info.audio[0].bytes.unwrap());
    assert!(video > audio && audio > 0, "{video} {audio}");
    assert!(video + audio < bytes.len() as u64 && video + audio > bytes.len() as u64 * 9 / 10);
    assert_eq!(info.container, "mp4");
    assert!((info.duration - 30.0).abs() < 0.05, "{}", info.duration);
    assert_eq!(info.audio[0].language.as_deref(), Some("fra"));
    assert_eq!(info.audio[0].codec, "mp4a");
    assert_eq!(info.audio[0].channels, 2);
}

#[tokio::test]
async fn a_moov_after_the_media_is_found_by_walking_box_headers() {
    let bytes = fixture("moov-at-end.mp4");
    let info = probe_with_head(&bytes, 4096).await;
    assert_keyframes(&info.keyframes, &MOOV_END_KF);
    assert!((info.duration - 8.0).abs() < 0.05);
}

/// `open-gop.mkv` and `open-gop.mp4` open every GOP past the first on a CRA whose leading pictures reference the GOP
/// before; every other fixture's GOPs are closed. Only the closed are named independent segments.
#[tokio::test]
async fn open_gops_are_told_from_closed_ones() {
    for name in ["open-gop.mkv", "open-gop.mp4"] {
        let info = probe_with_head(&fixture(name), crate::scout::HEAD_BYTES as usize).await;
        assert_keyframes(&info.keyframes, &[0.0, 3.0, 6.0, 9.0]);
        assert_eq!(info.video, VideoCodec::Hevc, "{name}");
        assert!(!info.closed_gops, "{name}");
    }
    let h264 = probe_with_head(&fixture("open-gop-h264.mkv"), crate::scout::HEAD_BYTES as usize).await;
    assert_keyframes(&h264.keyframes, &[0.0, 3.0, 6.0, 9.0]);
    assert!(h264.video == VideoCodec::H264 && !h264.closed_gops);
    let closed = ["h264.mkv", "hevc.mkv", "hdr10.mkv", "h264.mp4", "moov-at-end.mp4", "av1.mkv", "av1.mp4"];
    for name in closed {
        let info = probe_with_head(&fixture(name), crate::scout::HEAD_BYTES as usize).await;
        assert!(info.closed_gops, "{name}");
    }
}

#[tokio::test]
async fn neither_container_is_refused() {
    let err =
        probe::probe(&Source::Mem(b"OggS\0\x02\0\0\0\0\0\0"), b"OggS\0\x02\0\0\0\0\0\0").await.unwrap_err();
    assert!(matches!(err, probe::ProbeError::Unsupported(_)), "{err}");
}

/// MPEG-TS and AVI keep no index a copy could be cut on: their keyframes are a 6 s grid from the first picture, which
/// a transcode forces, and the rest is what ffprobe reads of them (testdata/README.md): the codec, the picture's size,
/// the duration within 0.1 s, and each audio track's codec, channels and language. The TS's timeline starts at its
/// first timestamp — the audio's, 1.462 s and 1.436 s into the 90 kHz clock — as ffmpeg's does under `-start_at_zero`.
#[tokio::test]
async fn mpegts_and_avi_read_as_ffprobe_reads_them() {
    let mpeg2 = VideoCodec::Other("mpeg2video".into());
    let mpeg4 = VideoCodec::Other("mpeg4".into());
    #[rustfmt::skip]
    let cases = [
        // (file, head, container, video, size, duration, first picture, audio codec, channels, language)
        ("h264.ts", crate::scout::HEAD_BYTES as usize, "mpegts", VideoCodec::H264, (320, 180), 30.021, 1.483_333 - 1.462, "aac", 2, Some("eng")),
        ("mpeg2.ts", crate::scout::HEAD_BYTES as usize, "mpegts", mpeg2, (160, 90), 30.005, 1.441_667 - 1.436_333, "ac3", 6, Some("fin")),
        ("xvid.avi", crate::scout::HEAD_BYTES as usize, "avi", mpeg4.clone(), (320, 180), 30.042, 0.0, "mp3", 2, None),
        // A head short of the AVI's header list: the probe reads the rest of it.
        ("xvid.avi", 4096, "avi", mpeg4, (320, 180), 30.042, 0.0, "mp3", 2, None),
    ];
    for (name, head, container, video, size, duration, first, audio, channels, language) in cases {
        let info = probe_with_head(&fixture(name), head).await;
        assert_eq!(
            (info.container, &info.video, (info.width, info.height)),
            (container, &video, size),
            "{name}"
        );
        assert!((info.duration - duration).abs() < 0.1, "{name}: {} vs ffprobe's {duration}", info.duration);
        assert!(info.grid() && info.closed_gops && info.byte_index.is_empty(), "{name}");
        let grid: Vec<f64> = (0..5).map(|n| first + 6.0 * n as f64).collect();
        assert_keyframes(&info.keyframes, &grid);
        let tracks: Vec<_> =
            info.audio.iter().map(|a| (a.codec.as_str(), a.channels, a.language.as_deref())).collect();
        assert_eq!(tracks, [(audio, channels, language)], "{name}");
        // The tracks' names are ffmpeg's, never Matroska's or MP4's: a session re-encodes them, cut to the grid.
        let eac3 = crate::session::Playable { eac3: true, flac: true, ..Default::default() };
        let plan = crate::session::audio_plan(&info.audio[0].codec, channels, Some(&eac3));
        assert_eq!(plan.0, None, "{name}: copied as {:?}", plan.0);
    }
    let h264 = probe_with_head(&fixture("h264.ts"), crate::scout::HEAD_BYTES as usize).await;
    assert!(h264.codecs.as_deref().is_some_and(|c| c.starts_with("avc1.64")), "{:?}", h264.codecs);
    assert_eq!(h264.frame_rate.map(|f| f.round()), Some(24.0));
}

/// An AVI with no index — here a download cut off before its `idx1` — is refused rather than handed to ffmpeg, which
/// would read the whole file to index it before it could seek.
#[tokio::test]
async fn an_avi_with_no_index_is_refused() {
    let bytes = fixture("noindex.avi");
    let err = probe::probe(&Source::Mem(&bytes), &bytes).await.unwrap_err();
    assert!(matches!(&err, probe::ProbeError::Unsupported(w) if w == probe::avi::NO_INDEX), "{err}");
}

#[tokio::test]
async fn a_report_takes_the_old_shape_and_stats_and_refuses_what_is_neither_or_too_big() {
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    let post = |body: String| crate::report(&state, "abcdef", "abcdef", Full::new(Bytes::from(body)));
    assert_eq!(post(r#"{"code":3,"message":"DECODE"}"#.into()).await.status(), StatusCode::NO_CONTENT);
    let stats = r#"{"stats":{"engine":"hls.js","fragments":{"count":3},"stalls":[{"at":1,"ms":900}]}}"#;
    assert_eq!(post(stats.into()).await.status(), StatusCode::NO_CONTENT);
    let den_web = r#"{"code":0,"message":"playback stats (stall)","stats":{"event":"stall","stallCount":1,
        "stalls":[{"at":3,"kind":"frozen","ms":null}]}}"#;
    assert_eq!(post(den_web.into()).await.status(), StatusCode::NO_CONTENT);
    for garbage in ["{}", "nonsense", r#"{"stats":7}"#] {
        assert_eq!(post(garbage.into()).await.status(), StatusCode::BAD_REQUEST, "{garbage}");
    }
    // Past the 16 KiB other requests get, within the report's own cap.
    let errors = |n: usize| vec![r#"{"details":"bufferStalledError","fatal":false}"#; n].join(",");
    let big = format!(r#"{{"stats":{{"errors":[{}]}}}}"#, errors(500));
    assert!(big.len() > 16 * 1024 && big.len() < crate::report::MAX_BODY);
    assert_eq!(post(big).await.status(), StatusCode::NO_CONTENT);
    let oversized = format!(r#"{{"stats":{{"errors":[{}]}}}}"#, errors(2000));
    assert!(oversized.len() > crate::report::MAX_BODY);
    assert_eq!(post(oversized).await.status(), StatusCode::BAD_REQUEST);
}

// ---- integration: real ffmpeg ------------------------------------------------------------------

fn tool(env: &str, default: &str) -> String {
    std::env::var(env).unwrap_or_else(|_| default.to_string())
}

fn temp_dir() -> PathBuf {
    static N: AtomicU32 = AtomicU32::new(0);
    let d = std::env::temp_dir().join(format!(
        "den-remux-test-{}-{}",
        std::process::id(),
        N.fetch_add(1, Relaxed)
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// A local origin standing in for scout and the debrid: `/<config>/stream/movie/<imdb>.json` lists an
/// uncached decoy and then the fixture; `/p/<name>` 302s to `/f/<name>` on a second port — another
/// origin, as a debrid always is — which serves the fixture with Range. `/p/slow/<name>` leads to a copy
/// that trickles out, for a job that is still running when the test wants it to be. Config `cfg` is an
/// ordinary install; config `SCOPED` behaves as den-scout's scope=availability config.
async fn origin() -> String {
    origin_counting().await.url
}

/// The fake scout and its file host, and how many connections the scout's port has accepted.
struct FakeScout {
    url: String,
    scout: std::net::SocketAddr,
    files: std::net::SocketAddr,
    connections: Arc<AtomicU32>,
}

impl FakeScout {
    /// Serve this scout in process to `state`, as den-hearth does with its own Scout: at the fake's origin, so a
    /// request to that origin is a call and never a connection.
    fn serve_in_process(&self, state: &AppState) {
        let (sa, fa) = (self.scout, self.files);
        let mut local = den_http::Local::default();
        local
            .add(
                &self.url,
                Arc::new(move |req: Request<Bytes>| {
                    Box::pin(async move {
                        origin_handle(sa, fa, req)
                            .await
                            .map(|body| body.map_err(|never: Infallible| match never {}).boxed())
                    })
                }),
            )
            .unwrap();
        assert!(state.local_scout.set(local).is_ok(), "the in-process scout is set once");
    }
}

async fn origin_counting() -> FakeScout {
    let scout = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let files = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (sa, fa) = (scout.local_addr().unwrap(), files.local_addr().unwrap());
    let connections = Arc::new(AtomicU32::new(0));
    for (listener, counted) in [(scout, Some(connections.clone())), (files, None)] {
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { continue };
                if let Some(counted) = &counted {
                    counted.fetch_add(1, Relaxed);
                }
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |req| async move {
                        Ok::<_, Infallible>(origin_handle(sa, fa, req).await)
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                        .await;
                });
            }
        });
    }
    FakeScout { url: format!("http://{sa}"), scout: sa, files: fa, connections }
}

type OriginBody = http_body_util::combinators::BoxBody<Bytes, Infallible>;

/// Play URLs the fake scout was asked to follow for a release its attributes rule out.
static NEVER_OPENED: AtomicU32 = AtomicU32::new(0);
/// Play URLs the fake scout was asked to follow under `/p/counted/`.
static COUNTED_PLAYS: AtomicU32 = AtomicU32::new(0);
/// Play URLs the fake scout was asked to follow under `/p/av1/`.
static AV1_PLAYS: AtomicU32 = AtomicU32::new(0);
/// Play URLs the fake scout was asked to follow under `/p/unplayable/`, `/p/errorpage/`.
static UNPLAYABLE_PLAYS: AtomicU32 = AtomicU32::new(0);
static ERROR_PAGE_PLAYS: AtomicU32 = AtomicU32::new(0);
/// Lists and subtitles the `flaky` den-subtitles install was asked for.
static FLAKY_LISTS: AtomicU32 = AtomicU32::new(0);
static FLAKY_SUBTITLES: AtomicU32 = AtomicU32::new(0);
/// Whether the `/p/hold/` copy of a fixture may be read past `HELD_FROM_TENTHS` of its length. Closed until a test
/// opens it: a job reading that copy cannot reach the end of the film, so it cannot exit before the test says so.
static HELD_COPY_OPEN: AtomicBool = AtomicBool::new(false);
/// Bytes the file host has sent of the `metered/` copies (`tt0000021`), the whole response counted as it is sent.
static METERED_BYTES: AtomicU64 = AtomicU64::new(0);
/// The part of a `hold` copy, in tenths of its length, that is served at once.
const HELD_FROM_TENTHS: usize = 9;

/// Whether each list of `tt0000031` / `tt0000032` was asked for early (`x-den-early-answer: 1`).
static EARLY_LISTS: std::sync::Mutex<Vec<bool>> = std::sync::Mutex::new(Vec::new());
static EARLY_LISTS_32: std::sync::Mutex<Vec<bool>> = std::sync::Mutex::new(Vec::new());
/// Real list and play requests made by the complete-list selection regressions (`tt000006N`).
static SELECTION_RETRY_CALLS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
/// The cancellation regression holds the complete list until its client has abandoned the session attempt.
static SELECTION_RETRY_STARTED: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);
static SELECTION_RETRY_RELEASE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);

/// What the restart tests' titles (`tt000004N`) asked of the fake scout: `list 4N` and `play 4N`.
static RESUME_CALLS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Armed by the cancelled-fetch regression: the next play URL of `tt0000046` is answered by never answering, after
/// signalling `RESUME_HELD`, so the test cancels a fetch it knows is in flight.
static RESUME_HOLD_46: AtomicBool = AtomicBool::new(false);
static RESUME_HELD: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);

fn resume_calls(tag: &str) -> usize {
    RESUME_CALLS.lock().unwrap().iter().filter(|c| c.ends_with(tag)).count()
}

fn selection_retry_calls(call: &str) -> usize {
    SELECTION_RETRY_CALLS.lock().unwrap().iter().filter(|candidate| candidate.as_str() == call).count()
}

/// The fake scout's scope=availability config segment ("scoped", base64url) and the service key it
/// asks for.
const SCOPED: &str = "c2NvcGVk";
const SCOUT_KEY: &str = "test-scout-key";
const EDGE_SECRET: &str = "test-edge-secret";

fn origin_full(status: u16, body: impl Into<Bytes>) -> Response<OriginBody> {
    Response::builder().status(status).body(Full::new(body.into()).boxed()).unwrap()
}

/// den-subtitles' own refusal shape: a non-2xx naming its reason in `X-Den-Degraded` — the one header
/// den-remux reads to tell a `sparse` refusal (worth a `?sparse=1` retry) apart from any other.
fn origin_degraded(status: u16, reason: &str) -> Response<OriginBody> {
    Response::builder()
        .status(status)
        .header("x-den-degraded", reason)
        .body(Full::new(Bytes::new()).boxed())
        .unwrap()
}

/// The fake scout. A stream list asked for with source presentation answers as scout does then: each stream's
/// readiness, codec and size in `denSource`, and none of the three left in `attributes`, so every test that lists
/// through den-remux proves it decides on `denSource`. A list asked for without it is refused.
async fn origin_handle<B>(
    addr: std::net::SocketAddr,
    files: std::net::SocketAddr,
    req: Request<B>,
) -> Response<OriginBody> {
    let listing = req.uri().path().contains("/stream/");
    if listing && !req.uri().query().is_some_and(|q| q.contains("denSourcePresentationClient=1")) {
        return origin_full(400, "den-remux listed without asking for source presentation");
    }
    let resp = origin_scout(addr, files, req).await;
    if !listing || resp.status() != StatusCode::OK {
        return resp;
    }
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let mut list: serde_json::Value = serde_json::from_slice(&body).unwrap();
    for (i, stream) in list["streams"].as_array_mut().unwrap().iter_mut().enumerate() {
        let attributes = stream["attributes"].as_object_mut().unwrap();
        let (readiness, actions) = match attributes.remove("cached") {
            Some(serde_json::Value::Bool(true)) => ("ready", serde_json::json!(["play"])),
            Some(serde_json::Value::Bool(false)) => ("unavailable", serde_json::json!(["prepare"])),
            _ => ("unknown", serde_json::json!([])),
        };
        let mut media = serde_json::Map::new();
        if let Some(codec) = attributes.remove("codec") {
            media.insert("videoCodec".into(), codec);
        }
        if let Some(size) = attributes.remove("sizeBytes") {
            media.insert("sizeBytes".into(), size);
        }
        stream["denSource"] = serde_json::json!({
            "sourceOptionId": format!("src_{i}"),
            "readiness": readiness,
            "actions": actions,
            "media": media,
        });
    }
    list["denSourcePresentation"] =
        serde_json::json!({"version": 1, "minimumClientVersion": 1, "interfaceLocale": "en-US"});
    origin_full(200, list.to_string())
}

async fn origin_scout<B>(
    addr: std::net::SocketAddr,
    files: std::net::SocketAddr,
    req: Request<B>,
) -> Response<OriginBody> {
    let path = req.uri().path().to_string();
    let query = req.uri().query().map(str::to_string);
    let keyed = req.headers().get("x-den-remux-key").and_then(|v| v.to_str().ok()) == Some(SCOUT_KEY);
    // The key is for scout alone: the file host — the debrid, here — must never be sent it.
    if path.starts_with("/f/") && req.headers().contains_key("x-den-remux-key") {
        return origin_full(400, "the service key reached the file host");
    }
    // den-subtitles, install `subs`: an English subtitle, listed only with the file's hash and size; a
    // Finnish one on an origin den-remux must refuse.
    if let Some(extras) = path.strip_prefix("/subs/subtitles/movie/tt0000001/") {
        if !(extras.contains("videoHash=")
            && extras.contains("videoSize=")
            && extras.contains("filename=h264.mkv"))
        {
            return origin_full(200, r#"{"subtitles":[]}"#);
        }
        let body = serde_json::json!({"subtitles": [
            {"id": "1", "url": format!("http://{addr}/subs/subtitle/1.srt?lang=eng"), "lang": "eng"},
            {"id": "2", "url": "http://169.254.169.254/subs/subtitle/2.srt", "lang": "fin"}
        ]});
        return origin_full(200, body.to_string());
    }
    // The same install for the releases that carry their own subtitles: it has English and nothing else.
    if path.starts_with("/subs/subtitles/movie/tt0000015/")
        || path.starts_with("/subs/subtitles/movie/tt0000019/")
    {
        let body = serde_json::json!({"subtitles": [
            {"id": "1", "url": format!("http://{addr}/subs/subtitle/1.srt?lang=eng"), "lang": "eng"}
        ]});
        return origin_full(200, body.to_string());
    }
    if path == "/subs/subtitle/1.vtt" {
        return origin_full(200, "WEBVTT\n\n00:00:01.000 --> 00:00:02.500\nHello\n");
    }
    // den-subtitles, install `sparse`: the Outpost S1E3 shape — every English candidate is a real but
    // too-sparse-for-its-span track, which den-subtitles refuses on a plain request (naming `sparse`
    // in `X-Den-Degraded`) and serves only for the caller's own last-resort flag (`?sparse=1`). File
    // 21 is additionally a genuinely dead upload — refused either way, with NO `X-Den-Degraded:
    // sparse` — so this also proves den-remux only retries the candidate that one actually names.
    if path.starts_with("/sparse/subtitles/movie/tt0000001/") {
        let body = serde_json::json!({"subtitles": [
            {"id": "21", "url": format!("http://{addr}/sparse/subtitle/21.srt"), "lang": "eng"},
            {"id": "20", "url": format!("http://{addr}/sparse/subtitle/20.srt"), "lang": "eng"}
        ]});
        return origin_full(200, body.to_string());
    }
    if path == "/sparse/subtitle/21.vtt" {
        return origin_degraded(502, "no_cues");
    }
    if path == "/sparse/subtitle/20.vtt" {
        return match query.as_deref() {
            Some("sparse=1") => {
                origin_full(200, "WEBVTT\n\n00:00:01.000 --> 00:00:02.500\nSparse but real\n")
            }
            _ => origin_degraded(502, "sparse"),
        };
    }
    // den-subtitles, install `flaky`: its list fails the SECOND time it's asked, and its subtitle fails
    // the first time it's asked. The list's first call is `session::create`'s own pre-session check
    // (whether to promise a den-only rendition at all) — that one must succeed, or no rendition is ever
    // created for the player to retry against; the one it's testing for retry is the lazy fetch a played
    // rendition makes on its own.
    if path.starts_with("/flaky/subtitles/movie/tt0000001/") {
        if FLAKY_LISTS.fetch_add(1, Relaxed) == 1 {
            return origin_full(500, "");
        }
        let url = format!("http://{addr}/flaky/subtitle/1.srt?lang=eng");
        return origin_full(
            200,
            serde_json::json!({"subtitles": [{"id": "1", "url": url, "lang": "eng"}]}).to_string(),
        );
    }
    if path == "/flaky/subtitle/1.vtt" {
        if FLAKY_SUBTITLES.fetch_add(1, Relaxed) == 0 {
            return origin_full(502, "");
        }
        return origin_full(200, "WEBVTT\n\n00:00:01.000 --> 00:00:02.500\nHello\n");
    }
    let listing = path
        .strip_suffix(".json")
        .and_then(|p| p.strip_prefix('/'))
        .and_then(|p| p.split_once("/stream/movie/").or_else(|| p.split_once("/stream/series/")));
    if let Some((config, imdb)) = listing {
        // den-scout's contract for a scope=availability config: it lists only for the service key.
        let scoped = config == SCOPED;
        if scoped && !keyed {
            return origin_full(403, r#"{"error":"key_required"}"#);
        }
        if !scoped && config != "cfg" {
            return origin_full(400, r#"{"error":"bad_config"}"#);
        }
        let p = if scoped { "p/s" } else { "p" };
        if imdb.starts_with("tt000004") {
            RESUME_CALLS.lock().unwrap().push(format!("list {}", &imdb[7..]));
        }
        if let Some(tag) = match imdb {
            "tt0000060" => Some("name"),
            "tt0000061" => Some("capability"),
            "tt0000062" => Some("remembered"),
            "tt0000063" => Some("excluded"),
            "tt0000064" => Some("failed-open"),
            "tt0000065" => Some("fit"),
            "tt0000066" => Some("conversion"),
            "tt0000067" => Some("complete-failure"),
            "tt0000068" => Some("early-success"),
            "tt0000069" => Some("cancelled"),
            _ => None,
        } {
            let early = req.headers().get("x-den-early-answer").is_some_and(|v| v == "1");
            SELECTION_RETRY_CALLS
                .lock()
                .unwrap()
                .push(format!("list:{tag}:{}", if early { "early" } else { "complete" }));
            if tag == "cancelled" && !early {
                SELECTION_RETRY_STARTED.add_permits(1);
                SELECTION_RETRY_RELEASE.acquire().await.unwrap().forget();
            }
            let release = |phase: &str, file: &str, filename: &str, codec: Option<&str>| {
                let mut attributes = serde_json::json!({
                    "cached": true,
                    "label": filename,
                });
                if let Some(codec) = codec {
                    attributes["codec"] = codec.into();
                }
                serde_json::json!({
                    "url": format!("http://{addr}/{p}/retry/{tag}/{phase}/{file}"),
                    "attributes": attributes,
                    "behaviorHints": {"filename": filename},
                })
            };
            let early_release = match tag {
                "name" | "complete-failure" | "cancelled" => {
                    release("early", "h264.mkv", &format!("early-{tag}.iso"), Some("h264"))
                }
                "capability" => release("early", "av1.mkv", "early-capability.mkv", None),
                "remembered" => {
                    let mut stream = release("early", "h264.mkv", "early-remembered.mkv", Some("h264"));
                    stream["attributes"]["sizeBytes"] = 816_178.into();
                    stream
                }
                "excluded" => release("early", "h264.mkv", "early-excluded.mkv", Some("h264")),
                "failed-open" => release("early", "errorpage", "early-failed-open.mkv", Some("h264")),
                "fit" => release("early", "h264.mkv", "early-fit.mkv", Some("h264")),
                "conversion" => release("early", "hevc.mkv", "early-conversion.mkv", Some("hevc")),
                "early-success" => release("early", "h264.mkv", "early-success.mkv", Some("h264")),
                _ => unreachable!(),
            };
            let mut streams = vec![early_release];
            if !early && !matches!(tag, "complete-failure" | "cancelled") {
                // The complete answer mints a new ticket for the same early release. Selection must not reopen it
                // after a conclusive rejection; the passing failed-open case is the deliberate exception.
                streams[0]["url"] = format!(
                    "http://{addr}/{p}/retry/{tag}/complete/{}",
                    if tag == "capability" {
                        "av1.mkv"
                    } else if tag == "failed-open" {
                        "errorpage"
                    } else if tag == "conversion" {
                        "hevc.mkv"
                    } else {
                        "h264.mkv"
                    }
                )
                .into();
                let late = if tag == "fit" {
                    release("late", "hevc.mkv", "late-fit.mkv", Some("hevc"))
                } else {
                    release("late", "h264.mkv", &format!("late-{tag}.mkv"), Some("h264"))
                };
                streams.push(late);
            }
            return origin_full(200, serde_json::json!({"streams": streams}).to_string());
        }
        if imdb == "tt0000031" {
            // An early list (`x-den-early-answer: 1`) went out before the indexer with the cached copy: it lists
            // an uncached release only. The list that waited for every indexer has the cached one.
            let early = req.headers().get("x-den-early-answer").is_some_and(|v| v == "1");
            EARLY_LISTS.lock().unwrap().push(early);
            let body = if early {
                serde_json::json!({"streams": [
                    {"url": format!("http://{addr}/{p}/h264.mkv"),
                     "attributes": {"cached": false, "codec": "h264", "label": "H.264"},
                     "behaviorHints": {"filename": "uncached.mkv"}}
                ]})
            } else {
                serde_json::json!({"streams": [
                    {"url": format!("http://{addr}/{p}/h264.mkv"),
                     "attributes": {"cached": true, "codec": "h264", "label": "H.264"},
                     "behaviorHints": {"filename": "h264.mkv"}}
                ]})
            };
            return origin_full(200, body.to_string());
        }
        if imdb == "tt0000032" {
            // Lists the same either way, recording whether the list was asked for early.
            EARLY_LISTS_32
                .lock()
                .unwrap()
                .push(req.headers().get("x-den-early-answer").is_some_and(|v| v == "1"));
            let body = serde_json::json!({"streams": [
                {"url": format!("http://{addr}/{p}/h264.mkv"),
                 "attributes": {"cached": true, "codec": "h264", "label": "H.264"},
                 "behaviorHints": {"filename": "h264.mkv"}}
            ]});
            return origin_full(200, body.to_string());
        }
        if imdb == "tt0000005" {
            return origin_full(
                200,
                serde_json::json!({"streams": [
                    {"url": format!("http://{addr}/{p}/hevc.mkv"),
                     "attributes": {"cached": true, "codec": "hevc", "label": "HEVC"},
                     "behaviorHints": {"filename": "hevc.mkv"}},
                    {"url": format!("http://{addr}/{p}/h264.mkv"),
                     "attributes": {"cached": true, "codec": "h264", "label": "H.264"},
                     "behaviorHints": {"filename": "h264.mkv"}}
                ]})
                .to_string(),
            );
        }
        if imdb == "tt0000006" {
            // Scout's probe read Dolby Vision profile 5 off the first release: it must not be opened.
            let body = serde_json::json!({"streams": [
                {"url": format!("http://{addr}/{p}/never/hevc.mkv"),
                 "attributes": {"cached": true, "codec": "hevc", "dvProfile": 5, "dolbyVision": true, "probed": true,
                                "label": "DV5"},
                 "behaviorHints": {"filename": "dv5.mkv"}},
                {"url": format!("http://{addr}/{p}/h264.mkv"),
                 "attributes": {"cached": true, "codec": "h264", "label": "H.264"},
                 "behaviorHints": {"filename": "h264.mkv"}}
            ]});
            return origin_full(200, body.to_string());
        }
        if imdb == "tt0000014" {
            // One title in two releases: h264.mkv, ranked first, needs 217 kbit/s; hevc.mkv needs 165.
            let body = serde_json::json!({"streams": [
                {"url": format!("http://{addr}/{p}/h264.mkv"),
                 "attributes": {"cached": true, "codec": "h264", "label": "H.264"},
                 "behaviorHints": {"filename": "h264.mkv"}},
                {"url": format!("http://{addr}/{p}/hevc.mkv"),
                 "attributes": {"cached": true, "codec": "hevc", "label": "HEVC"},
                 "behaviorHints": {"filename": "hevc.mkv"}}
            ]});
            return origin_full(200, body.to_string());
        }
        if let Some(list) = sized_title(imdb) {
            // Releases of h264.mkv's head, each claiming its own size (`/f/sized/`); their probes are seeded by the
            // test (`seed_sized`). A release named `unlisted-…` is listed with no size.
            let streams: Vec<_> = list
                .iter()
                .map(|(name, label, size)| {
                    let mut attributes = serde_json::json!({"cached": true, "codec": "h264", "label": label});
                    if !name.starts_with("unlisted-") {
                        attributes["sizeBytes"] = (*size).into();
                    }
                    serde_json::json!({"url": format!("http://{addr}/{p}/sized/{size}/h264.mkv"),
                                       "attributes": attributes,
                                       "behaviorHints": {"filename": name}})
                })
                .collect();
            return origin_full(200, serde_json::json!({"streams": streams}).to_string());
        }
        if imdb == "tt0000010" {
            let body = serde_json::json!({"streams": [
                {"url": format!("http://{addr}/{p}/counted/h264.mkv"),
                 "attributes": {"cached": true, "codec": "h264", "label": "H.264"},
                 "behaviorHints": {"filename": "h264.mkv"}}
            ]});
            return origin_full(200, body.to_string());
        }
        if imdb == "tt0000012" {
            // Scout names the first release AV1: opened only for a player that decodes it.
            let body = serde_json::json!({"streams": [
                {"url": format!("http://{addr}/{p}/av1/av1.mkv"),
                 "attributes": {"cached": true, "codec": "av1", "hdr": true, "bitDepth": 10, "label": "AV1"},
                 "behaviorHints": {"filename": "av1-named.mkv"}},
                {"url": format!("http://{addr}/{p}/h264.mkv"),
                 "attributes": {"cached": true, "codec": "h264", "label": "H.264"},
                 "behaviorHints": {"filename": "h264.mkv"}}
            ]});
            return origin_full(200, body.to_string());
        }
        if imdb == "tt0000016" {
            // Ahead of one that plays: a release named .m2ts, one whose bytes are MPEG-TS sync bytes with no program
            // in them, and one whose debrid answers with an error page.
            let release = |path: &str, filename: &str| {
                serde_json::json!({"url": format!("http://{addr}/{p}/{path}"),
                                   "attributes": {"cached": true, "codec": "h264", "sizeBytes": 307_200,
                                                  "label": filename},
                                   "behaviorHints": {"filename": filename}})
            };
            let body = serde_json::json!({"streams": [
                release("unplayable/mpegts", "Film.BluRay.m2ts"),
                release("unplayable/mpegts", "Film.mkv"),
                release("errorpage/errorpage", "Film.WEB.mkv"),
                release("h264.mkv", "h264.mkv"),
            ]});
            return origin_full(200, body.to_string());
        }
        if imdb == "tt0000017" {
            // Only containers left out by name: a Blu-ray's .m2ts twice and a .wmv.
            let release = |filename: &str| {
                serde_json::json!({"url": format!("http://{addr}/{p}/never/{filename}"),
                                   "attributes": {"cached": true, "label": filename},
                                   "behaviorHints": {"filename": filename}})
            };
            let body = serde_json::json!({"streams": [
                release("Film.2026.BluRay.m2ts"),
                release("Film.2026.BluRay.Part2.m2ts"),
                release("Film.2005.DVDRip.wmv"),
            ]});
            return origin_full(200, body.to_string());
        }
        if imdb == "tt0000008" {
            // Four releases that won't open, ahead of one that does.
            let release = |url: String, filename: String| {
                serde_json::json!({"url": url, "attributes": {"cached": true, "codec": "h264", "label": "x"},
                                   "behaviorHints": {"filename": filename}})
            };
            let gone = |i| release(format!("http://{addr}/{p}/missing{i}.mkv"), format!("gone{i}.mkv"));
            let mut streams: Vec<_> = (0..4).map(gone).collect();
            streams.push(release(format!("http://{addr}/{p}/h264.mkv"), "h264.mkv".into()));
            return origin_full(200, serde_json::json!({ "streams": streams }).to_string());
        }
        let file = match imdb {
            "tt0000001" => "h264.mkv",
            "tt0000002" => "hevc.mkv",
            "tt0000003" => "h264.mp4",
            "tt0000009" => "slow/h264.mkv",
            "tt0000030" => "hold/h264.mkv",
            "tt0000011" => "av1.mkv",
            "tt0000018" => "av1-sdr.mkv",
            "tt0000013" => "surround.mkv",
            "tt0000015" => "subs.mkv",
            "tt0000019" => "forced-first.mkv",
            "tt0000040" => "resume40/h264.mkv",
            "tt0000041" => "resume41/h264.mkv",
            "tt0000042" => "resume42/hevc.mkv",
            "tt0000043" => "resume43/h264.mkv",
            "tt0000044" => "resume44/slow/h264.mkv",
            "tt0000045" => "resume45/h264.mkv",
            "tt0000046" => "resume46/h264.mkv",
            "tt0000050" => "h264.ts",
            "tt0000051" => "xvid.avi",
            "tt0000052" => "mpeg2.ts",
            "tt0000004:1:2" if path.contains("/stream/series/") => "h264.mkv",
            // Two episodes sharing an intro and end credits (testdata/README.md); there is no episode 3.
            "tt0000020:1:1" if path.contains("/stream/series/") => "segments-a.mkv",
            "tt0000020:1:2" if path.contains("/stream/series/") => "segments-b.mkv",
            // The same two, with every byte the file host sends of them counted (`METERED_BYTES`).
            "tt0000021:1:1" if path.contains("/stream/series/") => "metered/segments-a.mkv",
            "tt0000021:1:2" if path.contains("/stream/series/") => "metered/segments-b.mkv",
            _ => return origin_full(200, r#"{"streams":[]}"#),
        };
        let body = serde_json::json!({"streams": [
            {"title": "decoy.mkv", "url": format!("http://{addr}/{p}/missing.mkv"),
             "attributes": {"codec": "h264", "cached": false, "label": "uncached"}, "behaviorHints": {"filename": "decoy.mkv"}},
            {"title": file, "url": format!("http://{addr}/{p}/{file}"),
             "attributes": {"cached": true, "label": format!("fixture {file}")}, "behaviorHints": {"filename": file}}
        ]});
        return origin_full(200, body.to_string());
    }
    if let Some(rest) = path.strip_prefix("/p/") {
        // A scoped config's ticket plays only for the service key, too.
        let rest = match rest.strip_prefix("s/") {
            Some(_) if !keyed => return origin_full(403, r#"{"error":"key_required"}"#),
            Some(r) => r,
            None => rest,
        };
        if rest.starts_with("never/") {
            NEVER_OPENED.fetch_add(1, Relaxed);
        }
        let rest = match rest.strip_prefix("retry/") {
            Some(retry) => {
                let mut parts = retry.splitn(3, '/');
                let (tag, phase, file) =
                    (parts.next().unwrap(), parts.next().unwrap(), parts.next().unwrap());
                SELECTION_RETRY_CALLS.lock().unwrap().push(format!("play:{tag}:{phase}"));
                file
            }
            None => rest,
        };
        let rest = match rest.strip_prefix("resume").and_then(|r| r.split_once('/')) {
            Some((n, file)) => {
                RESUME_CALLS.lock().unwrap().push(format!("play {n}"));
                if n == "46" && RESUME_HOLD_46.swap(false, Relaxed) {
                    RESUME_HELD.add_permits(1);
                    std::future::pending::<()>().await;
                }
                file
            }
            None => rest,
        };
        let rest = match rest.strip_prefix("counted/") {
            Some(r) => {
                COUNTED_PLAYS.fetch_add(1, Relaxed);
                r
            }
            None => rest,
        };
        let rest = match rest.strip_prefix("av1/") {
            Some(r) => {
                AV1_PLAYS.fetch_add(1, Relaxed);
                r
            }
            None => rest,
        };
        if rest.starts_with("unplayable/") {
            UNPLAYABLE_PLAYS.fetch_add(1, Relaxed);
        }
        if rest.starts_with("errorpage/") {
            ERROR_PAGE_PLAYS.fetch_add(1, Relaxed);
        }
        let rest = rest.trim_start_matches("unplayable/").trim_start_matches("errorpage/");
        return Response::builder()
            .status(302)
            .header("location", format!("http://{files}/f/{rest}"))
            .body(Full::new(Bytes::new()).boxed())
            .unwrap();
    }
    let Some(rest) = path.strip_prefix("/f/") else { return origin_full(404, "") };
    // `sized/<bytes>/<fixture>`: the fixture's head as the head of a file of `<bytes>`, which is all a resolve reads.
    if let Some((size, name)) = rest.strip_prefix("sized/").and_then(|r| r.split_once('/')) {
        let (Ok(size), Ok(data)) = (size.parse::<u64>(), std::fs::read(testdata(name))) else {
            return origin_full(404, "");
        };
        let head = crate::scout::HEAD_BYTES as usize;
        return Response::builder()
            .status(206)
            .header("content-type", "video/x-matroska")
            .header("content-range", format!("bytes 0-{}/{size}", head - 1))
            .header("content-length", head)
            .body(Full::new(Bytes::copy_from_slice(&data[..head])).boxed())
            .unwrap();
    }
    let (metered, rest) = match rest.strip_prefix("metered/") {
        Some(n) => (true, n),
        None => (false, rest),
    };
    let (held, rest) = match rest.strip_prefix("hold/") {
        Some(n) => (true, n),
        None => (false, rest),
    };
    let (slow, name) = match rest.strip_prefix("slow/") {
        Some(n) => (true, n),
        None => (false, rest),
    };
    if name == "errorpage" {
        return origin_full(200, "<html><body>Service temporarily unavailable</body></html>");
    }
    // MPEG-TS sync bytes and nothing else: no program a probe could read.
    let data = match name {
        "mpegts" => vec![0x47; 300 * 1024],
        _ => match std::fs::read(testdata(name)) {
            Ok(data) => data,
            Err(_) => return origin_full(404, ""),
        },
    };
    let size = data.len();
    let range =
        req.headers().get("range").and_then(|v| v.to_str().ok()).and_then(|r| r.strip_prefix("bytes=")).map(
            |r| {
                let (a, b) = r.split_once('-').unwrap();
                let a: usize = a.parse().unwrap();
                let b: usize = b.parse().map(|b: usize| b.min(size - 1)).unwrap_or(size - 1);
                (a, b)
            },
        );
    let (status, start, end) = match range {
        Some((a, _)) if a >= size => return origin_full(416, ""),
        Some((a, b)) => (206, a, b),
        None => (200, 0, size - 1),
    };
    let slice = Bytes::copy_from_slice(&data[start..=end]);
    if metered {
        METERED_BYTES.fetch_add(slice.len() as u64, Relaxed);
    }
    let mut b = Response::builder()
        .status(status)
        .header("content-type", "video/x-matroska")
        .header("accept-ranges", "bytes")
        .header("content-length", slice.len());
    if status == 206 {
        b = b.header("content-range", format!("bytes {start}-{end}/{size}"));
    }
    if held && slice.len() >= 64 * 1024 {
        // Everything up to the held point at once, then nothing until a test opens the copy.
        let held_from = size / 10 * HELD_FROM_TENTHS;
        let chunks: Vec<(usize, Bytes)> = slice
            .chunks(32 * 1024)
            .enumerate()
            .map(|(i, c)| (start + i * 32 * 1024 + c.len(), Bytes::copy_from_slice(c)))
            .collect();
        let stream = futures_util::stream::unfold(chunks.into_iter(), move |mut it| async move {
            let (end, c) = it.next()?;
            while end > held_from && !HELD_COPY_OPEN.load(Relaxed) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Some((Ok::<_, Infallible>(hyper::body::Frame::data(c)), it))
        });
        return b.body(http_body_util::StreamBody::new(stream).boxed()).unwrap();
    }
    if !slow || slice.len() < 64 * 1024 {
        return b.body(Full::new(slice).boxed()).unwrap();
    }
    // 32 KiB every 100 ms: the fixture takes a couple of seconds to read.
    let chunks: Vec<Bytes> = slice.chunks(32 * 1024).map(Bytes::copy_from_slice).collect();
    let stream = futures_util::stream::unfold(chunks.into_iter(), |mut it| async move {
        let c = it.next()?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        Some((Ok::<_, Infallible>(hyper::body::Frame::data(c)), it))
    });
    b.body(http_body_util::StreamBody::new(stream).boxed()).unwrap()
}

fn test_state(origin: &str, max_sessions: usize, idle: Duration) -> Arc<AppState> {
    state_with(origin, max_sessions, idle, Some(SCOUT_KEY))
}

fn state_with(origin: &str, max_sessions: usize, idle: Duration, scout_key: Option<&str>) -> Arc<AppState> {
    state_from(test_config(origin, max_sessions, idle, scout_key))
}

fn state_from(cfg: Config) -> Arc<AppState> {
    let dir = cfg.scratch_dir.clone();
    let state = AppState::new(cfg);
    state.scratch_ok.store(crate::state::check_scratch(&dir), Relaxed);
    state.ffmpeg_ok.store(true, Relaxed);
    state
}

fn test_config(origin: &str, max_sessions: usize, idle: Duration, scout_key: Option<&str>) -> Config {
    let dir = temp_dir();
    Config {
        port: 0,
        scout_origins: vec![origin.to_string()],
        scout_key: scout_key.map(String::from),
        scout_install_url: Some(format!("{origin}/cfg")),
        subtitle_origins: vec![origin.to_string()],
        origin_aliases: Vec::new(),
        browser_key_hashes: vec![crate::auth::sha256(b"phone-key"), crate::auth::sha256(b"laptop-key")],
        url_key: b"integration-test-key".to_vec(),
        url_key_ephemeral: false,
        max_sessions,
        max_sessions_per_install: 2,
        // Fixed here rather than taken from the production default, which these fixtures do not otherwise
        // track: several tests hold exactly this many producer permits by hand to drive contention, and a
        // later change to the shipped default must not silently change what they are testing.
        max_active_remuxes: 2,
        producer_idle: Duration::from_secs(10),
        uplink_bps: None,
        session_idle: idle,
        replace_grace: Duration::from_secs(crate::config::REPLACE_GRACE_SECS),
        scratch_dir: dir,
        scratch_max_bytes: 1 << 30,
        ffmpeg: tool("FFMPEG_PATH", "ffmpeg"),
        max_transcodes: 1,
        vaapi_device: PathBuf::from("/dev/dri/renderD128"),
        trusted_proxies: vec!["192.0.2.2".parse().unwrap()],
        public_session_proxy: Some("10.89.0.10".parse().unwrap()),
        web_origins: vec!["https://d.example".into()],
        metrics_token: None,
        log_requests: false,
        log_identity: true,
        edge_secret: Some(EDGE_SECRET.into()),
        guest_max_sessions: 2,
        edge_report_url: None,
        segments_key: None,
        segments_read_require_auth: false,
        segments_daily_cap: 300,
    }
}

#[tokio::test]
async fn metrics_head_is_empty_and_unsupported_methods_are_concealed_then_405() {
    let mut cfg = test_config("http://127.0.0.1:9", 2, Duration::from_secs(600), None);
    cfg.metrics_token = Some("scrape-me".into());
    let state = state_from(cfg);
    let auth = [("authorization", "Bearer scrape-me")];

    let head = call_with(&state, "HEAD", "/metrics", None, &auth, "").await;
    assert_eq!(head.status, StatusCode::OK);
    assert!(head.body.is_empty(), "HEAD rendered or sent the exposition");
    assert_eq!(head.headers["content-type"], "text/plain; version=0.0.4; charset=utf-8");

    for method in ["POST", "PUT", "DELETE", "OPTIONS"] {
        assert_eq!(call(&state, method, "/metrics", None, "").await.status, StatusCode::NOT_FOUND);
        let refused = call_with(&state, method, "/metrics", None, &auth, "").await;
        assert_eq!(refused.status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        assert_eq!(refused.headers["allow"], "GET, HEAD", "{method}");
    }
}

#[test]
fn only_the_dedicated_edge_peer_can_mark_a_session_public() {
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    let request = |peer: &str| {
        let (mut parts, _) =
            Request::builder().header("x-den-public-session", "1").body(()).unwrap().into_parts();
        parts.extensions.insert(crate::Peer(peer.parse().unwrap()));
        parts
    };
    assert!(crate::public_session_request(&state, &request("10.89.0.10")));
    assert!(!crate::public_session_request(&state, &request("192.0.2.2")));
    assert!(!crate::public_session_request(&state, &request("10.89.0.11")));
}

struct Reply {
    status: StatusCode,
    headers: hyper::HeaderMap,
    body: Bytes,
}

impl Reply {
    fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|_| panic!("not JSON: {:?}", self.body))
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

async fn call(state: &Arc<AppState>, method: &str, path: &str, cookie: Option<&str>, body: &str) -> Reply {
    call_with(state, method, path, cookie, &[], body).await
}

async fn call_with(
    state: &Arc<AppState>,
    method: &str,
    path: &str,
    cookie: Option<&str>,
    headers: &[(&str, &str)],
    body: &str,
) -> Reply {
    let mut b = Request::builder().method(method).uri(path);
    if let Some(c) = cookie {
        b = b.header("cookie", c);
    }
    for (name, value) in headers {
        b = b.header(*name, *value);
    }
    let resp =
        crate::handle_request(state.clone(), b.body(Full::new(Bytes::from(body.to_string()))).unwrap()).await;
    let (parts, body) = resp.into_parts();
    Reply { status: parts.status, headers: parts.headers, body: body.collect().await.unwrap().to_bytes() }
}

async fn login(state: &Arc<AppState>, key: &str) -> String {
    let r = call(state, "POST", "/remux/login", None, &format!(r#"{{"key":"{key}"}}"#)).await;
    assert_eq!(r.status, StatusCode::NO_CONTENT, "login: {}", r.text());
    let set = r.headers.get("set-cookie").unwrap().to_str().unwrap();
    set.split(';').next().unwrap().to_string()
}

fn ffprobe(args: &[&str], file: &Path) -> String {
    let out = std::process::Command::new(tool("FFPROBE_PATH", "ffprobe"))
        .args(["-v", "error"])
        .args(args)
        .arg(file)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "ffprobe {args:?} {}: {}",
        file.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn ffmpeg_major() -> Option<u32> {
    let out = std::process::Command::new(tool("FFMPEG_PATH", "ffmpeg")).arg("-version").output().ok()?;
    let first = String::from_utf8_lossy(&out.stdout).lines().next()?.to_string();
    first.split_whitespace().nth(2)?.split('.').next()?.parse().ok()
}

/// `(pts, is_keyframe)` of every video packet.
fn video_packets(file: &Path) -> Vec<(f64, bool)> {
    ffprobe(&["-select_streams", "v:0", "-show_entries", "packet=pts_time,flags", "-of", "csv=p=0"], file)
        .lines()
        .filter_map(|l| {
            let (pts, flags) = l.split_once(',')?;
            Some((pts.parse().ok()?, flags.contains('K')))
        })
        .collect()
}

/// `(pts, dts)` of every video packet.
fn video_packet_timestamps(file: &Path) -> Vec<(f64, f64)> {
    ffprobe(&["-select_streams", "v:0", "-show_entries", "packet=pts_time,dts_time", "-of", "csv=p=0"], file)
        .lines()
        .filter_map(|line| {
            let (pts, dts) = line.split_once(',')?;
            Some((pts.parse().ok()?, dts.parse().ok()?))
        })
        .collect()
}

/// The boxes directly inside `b`, as `(type, body)`.
fn mp4_boxes(b: &[u8]) -> Vec<([u8; 4], &[u8])> {
    let mut out = Vec::new();
    let mut at = 0;
    while at + 8 <= b.len() {
        let size = u32::from_be_bytes(b[at..at + 4].try_into().unwrap()) as usize;
        let (header, size) = match size {
            1 => (16, u64::from_be_bytes(b[at + 8..at + 16].try_into().unwrap()) as usize),
            0 => (8, b.len() - at),
            n => (8, n),
        };
        out.push((b[at + 4..at + 8].try_into().unwrap(), &b[at + header..at + size]));
        at += size;
    }
    out
}

/// The first box of type `kind` inside `b`, by path.
fn mp4_find<'a>(b: &'a [u8], path: &[&[u8; 4]]) -> Option<&'a [u8]> {
    let (head, rest) = path.split_first()?;
    let body = mp4_boxes(b).into_iter().find(|(t, _)| t == *head)?.1;
    if rest.is_empty() {
        Some(body)
    } else {
        mp4_find(body, rest)
    }
}

fn be32(b: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(b[at..at + 4].try_into().unwrap())
}

/// Every audio fragment the segments carry, in order, as a browser's MSE reads them: `(tfdt, duration)` in the audio
/// track's timescale. The tfdt is read as signed, so a negative one written into the unsigned field shows as such.
fn audio_fragments(init: &[u8], segs: &[Bytes]) -> Vec<(i64, u64)> {
    let moov = mp4_find(init, &[b"moov"]).unwrap();
    let audio_id = mp4_boxes(moov)
        .into_iter()
        .filter(|(t, _)| t == b"trak")
        .find(|(_, trak)| mp4_find(trak, &[b"mdia", b"hdlr"]).is_some_and(|h| &h[8..12] == b"soun"))
        .map(|(_, trak)| {
            let tkhd = mp4_find(trak, &[b"tkhd"]).unwrap();
            be32(tkhd, if tkhd[0] == 1 { 20 } else { 12 })
        })
        .expect("an audio track in the init");
    let trex_duration = mp4_boxes(mp4_find(moov, &[b"mvex"]).unwrap())
        .into_iter()
        .find(|(t, trex)| t == b"trex" && be32(trex, 4) == audio_id)
        .map(|(_, trex)| be32(trex, 12));
    let mut out = Vec::new();
    for seg in segs {
        for (_, moof) in mp4_boxes(seg).into_iter().filter(|(t, _)| t == b"moof") {
            for (_, traf) in mp4_boxes(moof).into_iter().filter(|(t, _)| t == b"traf") {
                let tfhd = mp4_find(traf, &[b"tfhd"]).unwrap();
                if be32(tfhd, 4) != audio_id {
                    continue;
                }
                let flags = be32(tfhd, 0) & 0xff_ffff;
                // tfhd: base-data-offset and sample-description-index come before the default duration.
                let at = 8 + if flags & 0x1 != 0 { 8 } else { 0 } + if flags & 0x2 != 0 { 4 } else { 0 };
                let default = if flags & 0x8 != 0 { Some(be32(tfhd, at)) } else { trex_duration };
                let tfdt = mp4_find(traf, &[b"tfdt"]).unwrap();
                let start = match tfdt[0] {
                    1 => i64::from_be_bytes(tfdt[4..12].try_into().unwrap()),
                    _ => be32(tfdt, 4) as i64,
                };
                let mut duration = 0u64;
                for (_, trun) in mp4_boxes(traf).into_iter().filter(|(t, _)| t == b"trun") {
                    let tflags = be32(trun, 0) & 0xff_ffff;
                    let mut p =
                        8 + if tflags & 0x1 != 0 { 4 } else { 0 } + if tflags & 0x4 != 0 { 4 } else { 0 };
                    for _ in 0..be32(trun, 4) {
                        duration += if tflags & 0x100 != 0 {
                            let d = be32(trun, p);
                            p += 4;
                            d
                        } else {
                            default.expect("a sample duration")
                        } as u64;
                        p += [0x200, 0x400, 0x800].iter().filter(|f| tflags & **f != 0).count() * 4;
                    }
                }
                out.push((start, duration));
            }
        }
    }
    out
}

fn extinfs(media: &str) -> Vec<f64> {
    media
        .lines()
        .filter_map(|l| l.strip_prefix("#EXTINF:"))
        .map(|v| v.trim_end_matches(',').parse().unwrap())
        .collect()
}

/// With `REMUX_E2E_DUMP` set to a directory, a session's master, media playlist, init and segments are written into
/// `<dir>/<fixture stem>/` exactly as the session served them, so a browser test can play Remux's own output
/// (den-edge's `web/e2e/remux-av1.spec.mjs`). The playlists name everything relatively, so the files play as they are.
fn dump_session(fixture_name: &str, master: &str, media: &str, init: &[u8], segs: &[Bytes]) {
    let Some(root) = std::env::var_os("REMUX_E2E_DUMP") else { return };
    let dir = Path::new(&root).join(Path::new(fixture_name).file_stem().unwrap());
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("master.m3u8"), master).unwrap();
    std::fs::write(dir.join("media.m3u8"), media).unwrap();
    std::fs::write(dir.join("init.mp4"), init).unwrap();
    for (i, seg) in segs.iter().enumerate() {
        std::fs::write(dir.join(format!("seg{i}.m4s")), seg).unwrap();
    }
}

/// The whole path for one fixture: log in, create a session against the fake scout, fetch the
/// playlists, then fetch segments out of order so the job has to restart — first mid-file, then
/// behind itself, then at zero — and check every segment with ffprobe. `extra` goes into the request
/// (`,"playable":{…}`); the master playlist, the init and the joined file come back for codec-specific checks.
async fn end_to_end(
    imdb: &str,
    fixture_name: &str,
    codec_prefix: &str,
    scoped: bool,
    extra: &str,
) -> (String, Bytes, PathBuf) {
    end_to_end_via(imdb, fixture_name, codec_prefix, scoped, extra, false).await
}

/// `end_to_end`, with scout served over HTTP or, `in_process`, as den-hearth serves it beside Remux: then the
/// session must play without a single connection to scout's port.
async fn end_to_end_via(
    imdb: &str,
    fixture_name: &str,
    codec_prefix: &str,
    scoped: bool,
    extra: &str,
    in_process: bool,
) -> (String, Bytes, PathBuf) {
    end_to_end_with(imdb, fixture_name, codec_prefix, scoped, extra, in_process, None).await
}

/// `end_to_end_via`, transcoding: with `transcode`'s ffmpeg and VAAPI device (`grid_transcoder`), and transcoding on.
async fn end_to_end_with(
    imdb: &str,
    fixture_name: &str,
    codec_prefix: &str,
    scoped: bool,
    extra: &str,
    in_process: bool,
    transcode: Option<(String, PathBuf)>,
) -> (String, Bytes, PathBuf) {
    let ffmpeg8 = ffmpeg_major() == Some(8);
    let fake = origin_counting().await;
    let origin = fake.url.clone();
    let grid = transcode.is_some();
    let state = match transcode {
        Some((ffmpeg, vaapi_device)) => {
            let state = state_from(Config {
                ffmpeg,
                vaapi_device,
                ..test_config(&origin, 2, Duration::from_secs(600), Some(SCOUT_KEY))
            });
            state.transcode_ok.store(true, Relaxed);
            state
        }
        None => test_state(&origin, 2, Duration::from_secs(600)),
    };
    if in_process {
        fake.serve_in_process(&state);
    }
    let cookie = login(&state, "phone-key").await;
    // The scoped scout URL is the primary path; without one the server's own install is the fallback.
    let body = match scoped {
        true => format!(r#"{{"imdb":"{imdb}","scout":"{origin}/{SCOPED}"{extra}}}"#),
        false => format!(r#"{{"imdb":"{imdb}"{extra}}}"#),
    };
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    // den-edge#234's step 0: resolve and open, timed, so a slow start can be read back from a real session.
    let timing = r.headers["server-timing"].to_str().unwrap().to_string();
    assert!(timing.contains("resolve;dur="), "{timing}");
    assert!(timing.contains("open;dur=") && timing.contains("tried\""), "{timing}");
    let created = r.json();
    let playlist = created["playlist"].as_str().unwrap().to_string();
    let base = playlist.trim_end_matches("master.m3u8").to_string();
    let duration = created["duration"].as_f64().unwrap();
    assert_eq!(created["release"]["filename"], fixture_name, "the uncached decoy must be skipped");

    let master = call(&state, "GET", &playlist, None, "").await;
    assert_eq!(master.status, StatusCode::OK);
    assert_eq!(master.headers["content-type"], "application/vnd.apple.mpegurl");
    assert_eq!(master.headers["access-control-allow-origin"], "*");
    assert_eq!(
        master.headers["access-control-allow-headers"],
        "Content-Type, Accept-Encoding, Range, If-Range, X-Request-Id"
    );
    assert_eq!(
        master.headers["access-control-expose-headers"],
        "Accept-Ranges, Content-Range, Content-Length, ETag"
    );
    assert!(master.text().contains(codec_prefix) && master.text().contains("mp4a.40.2"), "{}", master.text());

    let media = call(&state, "GET", &format!("{base}media.m3u8"), None, "").await.text();
    let durs = extinfs(&media);
    assert!((durs.iter().sum::<f64>() - duration).abs() < 1e-4, "EXTINF sum vs {duration}");
    let n = durs.len();
    assert!(n >= 4, "the fixture should cut into several segments: {media}");
    let starts: Vec<f64> = durs
        .iter()
        .scan(0.0, |t, d| {
            let s = *t;
            *t += d;
            Some(s)
        })
        .collect();

    // Out of order on purpose: 3 starts mid-file, then segments before 2 are evicted (the 30 s fixture fits inside
    // `BEHIND_SEGMENTS`) so 1 and 0 still exercise backward restarts, and the rest ride the last job.
    let mut order = vec![3, 1, 0];
    order.extend((0..n).filter(|i| ![3, 1, 0].contains(i)));
    let out = temp_dir();
    let init = call(&state, "GET", &format!("{base}init.mp4"), None, "").await;
    assert_eq!(init.status, StatusCode::OK);
    let jobs_before_segments = state.jobs_started.load(Relaxed);
    let session = state.session(created["sid"].as_str().unwrap()).unwrap();
    let mut segs = vec![Bytes::new(); n];
    for i in order {
        let r = call(&state, "GET", &format!("{base}seg{i}.m4s"), None, "").await;
        assert_eq!(r.status, StatusCode::OK, "seg{i}: {}", r.text());
        assert_eq!(r.headers["content-type"], "video/mp4");
        assert!(r.headers["cache-control"].to_str().unwrap().ends_with(", immutable"), "seg{i}");
        assert_eq!(r.headers["accept-ranges"], "bytes");
        segs[i] = r.body;
        if i == 3 {
            session.evict_before_for_test(2, &state);
        }
    }
    // A connection that broke partway through a finished segment asks for the rest: exactly those bytes, as a 206,
    // open-ended or bounded, and only while the ETag it holds still names what is on disk.
    let last = n - 1;
    let seg = format!("{base}seg{last}.m4s");
    let whole_seg = call(&state, "GET", &seg, None, "").await;
    let (len, etag) = (whole_seg.body.len(), whole_seg.headers["etag"].to_str().unwrap().to_string());
    assert_eq!(whole_seg.body, segs[last], "a segment still in the window is served from the same run");
    let half = len / 2;
    let rest = call_with(
        &state,
        "GET",
        &seg,
        None,
        &[("range", &format!("bytes={half}-")), ("if-range", &etag)],
        "",
    )
    .await;
    assert_eq!(rest.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(rest.headers["content-range"], format!("bytes {half}-{}/{len}", len - 1).as_str());
    assert_eq!(rest.headers["content-length"], (len - half).to_string().as_str());
    assert_eq!(rest.body, whole_seg.body.slice(half..), "the open-ended range is the segment's tail");
    let mid = call_with(&state, "GET", &seg, None, &[("range", "bytes=10-19")], "").await;
    assert_eq!(mid.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(mid.body, whole_seg.body.slice(10..20));
    let stale =
        call_with(&state, "GET", &seg, None, &[("range", "bytes=10-"), ("if-range", "\"0\"")], "").await;
    assert_eq!(stale.status, StatusCode::OK, "another run's validator gets the whole segment");
    assert_eq!(stale.body.len(), len);
    let past = call_with(&state, "GET", &seg, None, &[("range", &format!("bytes={len}-"))], "").await;
    assert_eq!(past.status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(past.headers["content-range"], format!("bytes */{len}").as_str());
    assert!(
        state.jobs_started.load(Relaxed) > jobs_before_segments,
        "an out-of-order fetch should have restarted the job"
    );
    dump_session(fixture_name, &master.text(), &media, &init.body, &segs);

    // The first audio fragment, as a browser's MSE reads its tfdt, starts at or after 0. A tfdt is unsigned: WebKit
    // reads a negative one as 0, so that fragment's audio lands late, over the start of the next one, and stalls
    // replacing what it already queued. (The joins between runs are held to at most one frame below.)
    let fragments = audio_fragments(&init.body, &segs);
    assert!(fragments[0].0 >= 0, "the first audio fragment starts at {} ticks", fragments[0].0);

    let frame = 1.0 / 24.0 + 0.002;
    let mut shifted = vec![false; n];
    let mut packet_counts = vec![0usize; n];
    for (i, seg) in segs.iter().enumerate() {
        let f = out.join(format!("seg{i}.mp4"));
        std::fs::write(&f, [init.body.as_ref(), seg.as_ref()].concat()).unwrap();
        let pkts = video_packets(&f);
        packet_counts[i] = pkts.len();
        let (first_pts, first_key) = pkts[0];
        assert!(first_key, "seg{i} must start with a keyframe");
        // ffmpeg 8 may include and timestamp the preceding GOP after an input seek. Keep that local
        // toolchain exception to one preceding playlist segment; the image's ffmpeg stays exact.
        let at_playlist_start = (first_pts - starts[i]).abs() <= frame;
        let at_previous_keyframe = ffmpeg8 && i > 0 && (first_pts - starts[i - 1]).abs() <= frame;
        shifted[i] = !at_playlist_start && at_previous_keyframe;
        assert!(
            at_playlist_start || at_previous_keyframe,
            "seg{i} starts at {first_pts}, expected {} or the preceding keyframe",
            starts[i]
        );
        let last = pkts.iter().map(|p| p.0).fold(f64::MIN, f64::max);
        assert!(last < starts[i] + durs[i], "seg{i} runs to {last}, past its end {}", starts[i] + durs[i]);
        let audio = ffprobe(
            &[
                "-select_streams",
                "a:0",
                "-count_packets",
                "-show_entries",
                "stream=nb_read_packets",
                "-of",
                "csv=p=0",
            ],
            &f,
        );
        assert!(audio.trim().parse::<u32>().unwrap() > 0, "seg{i} has no audio");
    }

    // All of it, back to back: every source frame exactly once, and the whole duration.
    let whole = out.join("whole.mp4");
    let mut all = init.body.to_vec();
    for s in &segs {
        all.extend_from_slice(s);
    }
    std::fs::write(&whole, all).unwrap();
    let count = |f: &Path| {
        ffprobe(
            &[
                "-select_streams",
                "v:0",
                "-count_packets",
                "-show_entries",
                "stream=nb_read_packets",
                "-of",
                "csv=p=0",
            ],
            f,
        )
    };
    let got_count: usize = count(&whole).trim().parse().unwrap();
    // An MPEG-TS's stream is listed twice, under its program and on its own, each line ending in a comma.
    let source_count: usize =
        count(&testdata(fixture_name)).lines().next().unwrap().trim_end_matches(',').parse().unwrap();
    if grid {
        // A transcode is constant-rate: a picture every 1/24 s from the first to the last, none twice and none
        // missing — an AVI's drop frame (a chunk with no picture) shown as the one before it, as a player would.
        let mut pts: Vec<f64> = video_packets(&whole).iter().map(|p| p.0).collect();
        pts.sort_by(f64::total_cmp);
        let uneven: Vec<_> = pts.windows(2).filter(|w| (w[1] - w[0] - 1.0 / 24.0).abs() > 0.002).collect();
        assert!(uneven.is_empty(), "{got_count} pictures, not one every frame: {uneven:?}");
        assert!(got_count >= source_count, "{got_count} pictures of {source_count}");
    } else if ffmpeg8 && shifted.iter().any(|shifted| *shifted) {
        let duplicate_bound: usize = shifted
            .iter()
            .enumerate()
            .filter(|(_, shifted)| **shifted)
            .map(|(i, _)| packet_counts[i - 1])
            .sum();
        assert!(
            got_count >= source_count && got_count <= source_count + duplicate_bound,
            "ffmpeg 8 repeated more than the one preceding GOP: {got_count} frames vs {source_count}"
        );
    } else {
        assert_eq!(got_count, source_count, "every video frame, once");
    }
    let pkts = video_packets(&whole);
    let backwards: Vec<_> = pkts.windows(2).filter(|w| w[1].1 && w[1].0 <= w[0].0 - 0.2).collect();
    if ffmpeg8 {
        let largest_shift = shifted
            .iter()
            .enumerate()
            .filter(|(_, shifted)| **shifted)
            .map(|(i, _)| starts[i] - starts[i - 1])
            .fold(0.0, f64::max);
        assert!(backwards.len() <= shifted.iter().filter(|shifted| **shifted).count(), "{backwards:?}");
        assert!(
            backwards.iter().all(|w| w[0].0 - w[1].0 <= largest_shift + frame),
            "timestamps jump farther than the preceding GOP: {backwards:?}"
        );
    } else {
        assert!(backwards.is_empty(), "timestamps jump backwards at a segment join: {backwards:?}");
    }
    let dur: f64 =
        ffprobe(&["-show_entries", "format=duration", "-of", "csv=p=0"], &whole).trim().parse().unwrap();
    assert!((dur - duration).abs() < 0.2, "joined duration {dur} vs {duration}");
    // The audio has no hole at any join, those between two runs included: each packet starts where the one before it
    // ended, give or take a few samples of the encoder's priming. A run restarted at a keyframe reads its audio from the
    // demuxer's position a little before it (`-noaccurate_seek`), so where it joins the run before, one packet may
    // overlap the last one that run made — at most one frame, which a player drops.
    let audio: Vec<(f64, f64)> = ffprobe(
        &["-select_streams", "a:0", "-show_entries", "packet=pts_time,duration_time", "-of", "csv=p=0"],
        &whole,
    )
    .lines()
    .filter_map(|l| {
        let (pts, d) = l.split_once(',')?;
        Some((pts.parse().ok()?, d.parse().ok()?))
    })
    .collect();
    let mut large_overlaps = 0;
    for w in audio.windows(2) {
        let gap = w[1].0 - (w[0].0 + w[0].1);
        assert!(gap < 0.005, "the audio has a {gap:.4}s hole at {:.3}", w[1].0);
        if gap <= -(w[0].1 + 0.005) {
            large_overlaps += 1;
            assert!(ffmpeg8, "the audio jumps {gap:.4}s at {:.3}", w[1].0);
        }
    }
    assert!(large_overlaps <= shifted.iter().filter(|shifted| **shifted).count());

    // A report that isn't one is refused, before any fatal one gets a chance to end the session.
    let sid = created["sid"].as_str().unwrap();
    let dir = state.cfg.scratch_dir.join(format!("s-{sid}"));
    assert!(dir.exists());
    assert_eq!(
        call(&state, "POST", &format!("{base}report"), None, "{}").await.status,
        StatusCode::BAD_REQUEST
    );

    let signed_speed = call(&state, "GET", &format!("{base}speed?bytes=1024"), None, "").await;
    assert_eq!(signed_speed.status, StatusCode::OK);
    assert_eq!(signed_speed.body.len(), 1024);
    assert_eq!(signed_speed.headers["access-control-allow-origin"], "*");
    assert_eq!(
        call(&state, "GET", &format!("{base}speed?bytes=1024"), None, "").await.status,
        StatusCode::OK,
        "one interrupted measurement may retry"
    );
    assert_eq!(
        call(&state, "GET", &format!("{base}speed?bytes=1024"), None, "").await.status,
        StatusCode::TOO_MANY_REQUESTS,
        "a signed session has a bounded speed-probe budget"
    );

    // A non-fatal report (stats alone) is taken and leaves the session exactly as it was — the report
    // route's own three-strike budget (fatal or not, well-formed or not) is exercised in full, with its
    // fourth refused outright, by `a_signed_sessions_report_route_is_rate_limited`.
    assert_eq!(
        call(&state, "POST", &format!("{base}report"), None, r#"{"stats":{"engine":"native"}}"#).await.status,
        StatusCode::NO_CONTENT
    );
    assert!(state.session(sid).is_some(), "a non-fatal report does not end it");

    // A player that can't play it says why, into the log, and ends the session at once: 204, then 410 for
    // anything under its URL, and its scratch is gone.
    let report =
        call(&state, "POST", &format!("{base}report"), None, r#"{"code":3,"message":"DECODE"}"#).await;
    assert_eq!(report.status, StatusCode::NO_CONTENT);
    assert_eq!(call(&state, "GET", &format!("{base}seg0.m4s"), None, "").await.status, StatusCode::GONE);
    assert_eq!(call(&state, "GET", &playlist, None, "").await.status, StatusCode::GONE);
    // Tombstones reveal only that a holder's session is gone; they never retain a reporting endpoint.
    let late = call(&state, "POST", &format!("{base}report"), None, r#"{"code":3,"message":"DECODE"}"#).await;
    assert_eq!(late.status, StatusCode::GONE, "a report after the end is refused");
    assert!(!dir.exists(), "scratch left behind");
    assert_eq!(state.scratch_bytes.load(Relaxed), 0);
    if in_process {
        assert_eq!(fake.connections.load(Relaxed), 0, "a session with scout in process connected to scout");
    } else {
        assert!(fake.connections.load(Relaxed) > 0, "the HTTP path never reached scout");
    }
    (master.text(), init.body, whole)
}

#[tokio::test]
async fn the_releases_list_names_and_labels_never_a_url() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(60));
    let body = format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#);
    let r = call(&state, "POST", "/remux/releases", None, &body).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let releases = r.json()["releases"].as_array().unwrap().clone();
    assert_eq!(releases.len(), 1, "the uncached decoy is not one: {}", r.text());
    assert_eq!(releases[0]["filename"], "h264.mkv");
    assert!(!r.text().contains("http"), "no URL reaches the browser: {}", r.text());
    let anonymous = call(&state, "POST", "/remux/releases", None, r#"{"imdb":"tt0000001"}"#).await;
    assert_eq!(anonymous.status, StatusCode::UNAUTHORIZED, "no cookie and no install");
}

/// Each release says whether it plays for the player that reported what it decodes, and stays a plain `yes` for one
/// that reported nothing.
#[tokio::test]
async fn the_releases_list_says_how_each_plays_for_the_player_that_asked() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(60));
    // tt0000006: a release scout says is Dolby Vision profile 5, and an H.264 one.
    let ask = |extra: &'static str| {
        let (state, body) =
            (state.clone(), format!(r#"{{"imdb":"tt0000006","scout":"{origin}/cfg"{extra}}}"#));
        async move {
            let r = call(&state, "POST", "/remux/releases", None, &body).await;
            let list = r.json()["releases"].as_array().unwrap().clone();
            let by = |name: &str| list.iter().find(|r| r["filename"] == name).unwrap().clone();
            (by("dv5.mkv"), by("h264.mkv"))
        }
    };
    let (dv5, h264) = ask("").await;
    assert_eq!((dv5["plays"].as_str(), h264["plays"].as_str()), (Some("yes"), Some("yes")), "no report");
    assert!(dv5["why"].is_null() && h264["label"] == "H.264", "the existing fields stay: {h264}");
    let chrome = r#","playable":{"h264":51,"hevcMain10":153,"hdr":true}"#;
    let (dv5, h264) = ask(chrome).await;
    assert_eq!(h264["plays"], "yes", "{h264}");
    assert_ne!(dv5["plays"], "yes", "{dv5}");
    assert!(dv5["why"].as_str().is_some_and(|w| w.contains("Dolby Vision profile 5")), "{dv5}");
    let safari = r#","playable":{"h264":51,"hevcMain10":153,"hdr":true,"dolbyVision":{"p5":true}}"#;
    assert_eq!(ask(safari).await.0["plays"], "yes");
    // A release opened and ruled out is `no` for a browser that can't show it, `yes` for one that can.
    let recordless = probe::MediaInfo {
        container: "matroska",
        duration: 1.0,
        video: probe::VideoCodec::Hevc,
        codecs: Some("hvc1.2.4.L153.B0".into()),
        width: 3840,
        height: 2160,
        hdr: false,
        hlg: false,
        frame_rate: None,
        dolby_vision: Some(probe::DolbyVision { profile: 5, compat: 0, level: 6 }),
        dolby_vision_record_mismatch: false,
        dolby_vision_recordless: true,
        audio: Vec::new(),
        subtitles: Vec::new(),
        keyframes: Vec::new(),
        closed_gops: true,
        byte_index: Vec::new(),
        video_bytes: None,
    };
    state.known().put("tt0000006/dv5.mkv".into(), &recordless);
    let (dv5, _) = ask(chrome).await;
    assert_eq!(dv5["plays"], "no", "{dv5}");
    assert_eq!(dv5["why"], "Dolby Vision profile 5 (no record in the file) — this browser can't show it");
    assert_eq!(ask(safari).await.0["plays"], "yes");
}

#[tokio::test]
#[ignore]
async fn h264_matroska_end_to_end() {
    end_to_end("tt0000001", "h264.mkv", "avc1.64", true, "").await;
}

/// The same session, with scout in process as in den-hearth: it lists, resolves (scout's 302 answered in process,
/// the file host's hop over HTTP) and plays exactly as over HTTP, without one connection to scout's port.
#[tokio::test]
#[ignore]
async fn h264_matroska_end_to_end_with_scout_in_process() {
    end_to_end_via("tt0000001", "h264.mkv", "avc1.64", true, "", true).await;
}

#[tokio::test]
#[ignore]
async fn hevc_matroska_end_to_end() {
    end_to_end("tt0000002", "hevc.mkv", "hvc1.1.6.L", false, "").await;
}

#[tokio::test]
#[ignore]
async fn mp4_end_to_end() {
    end_to_end("tt0000003", "h264.mp4", "avc1.64", true, "").await;
}

/// AV1 copied: an `av01` sample entry with its `av1C` and HDR10's colours in the init, the same keyframe cuts and
/// continuous timestamps as H.264 and HEVC, and a master naming the long codec string and PQ.
#[tokio::test]
#[ignore]
async fn av1_matroska_end_to_end() {
    let playable = r#","playable":{"h264":51,"av1":13,"av1Main10":13,"av1Hdr":true}"#;
    let (master, init, _) = end_to_end("tt0000011", "av1.mkv", "av01.0.", true, playable).await;
    assert!(master.contains("M.10.0.110.09.16.09.0,mp4a.40.2\",VIDEO-RANGE=PQ,"), "{master}");
    let has = |fourcc: &[u8]| init.windows(4).any(|w| w == fourcc);
    assert!(has(b"av01") && has(b"av1C") && has(b"colr"), "the av01 sample entry, its av1C and colr");
    assert!(!has(b"hvc1") && !has(b"dvcC"));
    let file = temp_dir().join("init.mp4");
    std::fs::write(&file, &init).unwrap();
    let stream = ffprobe(
        &["-select_streams", "v:0", "-show_entries", "stream=codec_name,color_transfer", "-of", "csv=p=0"],
        &file,
    );
    assert_eq!(stream.trim(), "av1,smpte2084", "the init alone describes AV1 in PQ");
}

/// 8-bit SDR AV1 copied for a player that decodes only 8-bit AV1: the short Main 8 codec string and no VIDEO-RANGE,
/// which a player reads as SDR.
#[tokio::test]
#[ignore]
async fn av1_sdr_matroska_end_to_end() {
    let playable = r#","playable":{"h264":51,"av1":13}"#;
    let (master, init, _) = end_to_end("tt0000018", "av1-sdr.mkv", "av01.0.", true, playable).await;
    assert!(master.contains("CODECS=\"av01.0.") && master.contains("M.08"), "{master}");
    assert!(!master.contains("VIDEO-RANGE"), "{master}");
    let file = temp_dir().join("init.mp4");
    std::fs::write(&file, &init).unwrap();
    let stream = ffprobe(
        &["-select_streams", "v:0", "-show_entries", "stream=codec_name,color_transfer", "-of", "csv=p=0"],
        &file,
    );
    assert_eq!(stream.trim(), "av1,bt709", "the init alone describes AV1 in BT.709");
}

/// Matroska stores PTS but not DTS. At an x265 open-GOP CRA, the first packets are the CRA followed in decode order
/// by its leading RASL pictures. A copy started directly on that CRA therefore gives ffmpeg no preceding reorder
/// history: it writes the CRA late and clamps the RASLs to nearly identical DTS. Starting one GOP earlier must make
/// the wanted (second) GOP's decode timestamps identical to a continuous run's. This is the job seam Chrome's
/// VideoToolbox decoder reported as kVTVideoDecoderReferenceMissingErr (-17694).
#[tokio::test]
#[ignore = "needs ffmpeg"]
async fn an_open_hevc_matroska_restart_preserves_the_wanted_gops_decode_timestamps() {
    open_gop_matroska_restart_preserves_decode_timestamps("open-gop.mkv", Some("hvc1")).await;
}

/// The same seam for open-GOP H.264 (x264 `open-gop=1`: a recovery-point I picture with B pictures before it in
/// display order that reference the GOP before). Matroska stores no DTS for it either, so a copy started directly on
/// that picture gets its leading pictures' DTS clamped just the same; whether the session primes such a restart is
/// `session::open_gop_preroll`'s decision on the probed file, which this follows.
#[tokio::test]
#[ignore = "needs ffmpeg"]
async fn an_open_h264_matroska_restart_preserves_the_wanted_gops_decode_timestamps() {
    open_gop_matroska_restart_preserves_decode_timestamps("open-gop-h264.mkv", None).await;
}

async fn open_gop_matroska_restart_preserves_decode_timestamps(name: &str, tag: Option<&'static str>) {
    let source = testdata(name);
    let input = source.to_str().unwrap();
    let info = probe_with_head(&fixture(name), crate::scout::HEAD_BYTES as usize).await;
    assert!(!info.closed_gops, "{name} must be open-GOP");
    let preroll = crate::session::open_gop_preroll(&info, false);
    let run = |seek: Option<f64>| {
        let dir = temp_dir();
        let spec = crate::job::Spec {
            input,
            seek,
            video: crate::job::Video::Copy { tag, dovi: crate::job::Dovi::Absent },
            audio: 0,
            audio_out: crate::job::AudioOut::Stereo,
            text: &[],
            dir: &dir,
        };
        let out = std::process::Command::new(tool("FFMPEG_PATH", "ffmpeg"))
            .args(crate::job::args(&spec, None))
            .output()
            .unwrap();
        assert!(out.status.success(), "ffmpeg: {}", String::from_utf8_lossy(&out.stderr));
        dir
    };
    let packet_times = |dir: &Path, gop: usize| {
        let file = dir.join(format!("joined-{gop}.mp4"));
        let init = std::fs::read(dir.join("init.mp4")).unwrap();
        let media = std::fs::read(dir.join(format!("g{gop}.m4s"))).unwrap();
        std::fs::write(&file, [init, media].concat()).unwrap();
        video_packet_timestamps(&file)
    };

    let keyframes = [0.0, 3.0, 6.0, 9.0];
    let segments = crate::playlist::segments(&keyframes, 12.0, crate::playlist::TARGET_SECS);
    let (_, direct_seek) = crate::session::restart_point(&segments, &keyframes, 12.0, false, false, 1);
    let (primed_start, primed_seek) =
        crate::session::restart_point(&segments, &keyframes, 12.0, false, preroll, 1);
    let continuous = packet_times(&run(None), 2);
    let direct = packet_times(&run(direct_seek), 0);
    let primed = packet_times(&run(primed_seek), ((6.0 - primed_start) / 3.0) as usize);

    assert!(preroll, "{name}: the session must start an open-GOP restart one GOP early");
    assert_eq!(primed, continuous, "the wanted GOP must retain the source run's PTS and DTS");
    assert_ne!(direct, continuous, "the fixture must expose the direct seek's damaged DTS");
    let direct_steps: Vec<f64> = direct[..4].windows(2).map(|w| w[1].1 - w[0].1).collect();
    assert!(
        direct_steps.iter().any(|step| *step < 0.001),
        "ffmpeg should have clamped the leading pictures' DTS closely enough to reproduce the defect: {direct_steps:?}"
    );
}

/// `open-gop-overlong.mkv` has the shape of the HandBrake x265 encodes Chrome failed on: open-GOP CRAs at 23.976 fps
/// under a Matroska default duration of 23.333 fps, so every packet claims 42 ms over 41 and 42 ms steps. Without
/// `job::CLAMP_DURATION` the mp4 muxer writes every CRA after the first at its DTS, which puts it among the previous
/// GOP's pictures, and Chrome's VideoToolbox decoder fails such a stream with -17694. Every copied picture must keep
/// its source presentation time, keyframes included, across the GOP files of one run.
#[test]
#[ignore = "needs ffmpeg"]
fn copied_pictures_keep_their_presentation_times_when_matroska_durations_overrun() {
    let source = testdata("open-gop-overlong.mkv");
    let input = source.to_str().unwrap();
    let run = |clamp: bool| {
        let dir = temp_dir();
        let spec = crate::job::Spec {
            input,
            seek: None,
            video: crate::job::Video::Copy { tag: Some("hvc1"), dovi: crate::job::Dovi::Absent },
            audio: 0,
            audio_out: crate::job::AudioOut::Stereo,
            text: &[],
            dir: &dir,
        };
        let mut args = crate::job::args(&spec, None);
        if !clamp {
            let at = args.iter().position(|a| a == crate::job::CLAMP_DURATION).expect("the clamp");
            args.drain(at - 1..=at);
        }
        let out = std::process::Command::new(tool("FFMPEG_PATH", "ffmpeg")).args(args).output().unwrap();
        assert!(out.status.success(), "ffmpeg: {}", String::from_utf8_lossy(&out.stderr));
        let list = std::fs::read_to_string(dir.join("gops.m3u8")).unwrap();
        let gops = crate::job::parse_gops(&list);
        assert!(gops.len() > 2, "{list}");
        let mut joined = std::fs::read(dir.join("init.mp4")).unwrap();
        for (gop, _) in &gops {
            joined.extend(std::fs::read(dir.join(gop)).unwrap());
        }
        let file = dir.join("joined.mp4");
        std::fs::write(&file, joined).unwrap();
        video_packets(&file)
    };
    // Presentation times in decode order, from the first picture's, so the run's own offset drops out.
    let relative = |packets: &[(f64, bool)]| -> Vec<(f64, bool)> {
        let first = packets[0].0;
        packets.iter().map(|(pts, key)| (pts - first, *key)).collect()
    };
    let differs = |got: &[(f64, bool)], want: &[(f64, bool)]| -> Vec<(usize, f64, f64)> {
        assert_eq!(got.len(), want.len(), "picture count");
        got.iter()
            .zip(want)
            .enumerate()
            .filter(|(_, (g, w))| (g.0 - w.0).abs() > 0.0015 || g.1 != w.1)
            .map(|(i, (g, w))| (i, g.0, w.0))
            .collect()
    };
    let want = relative(&video_packets(&source));
    assert!(want.iter().filter(|(_, key)| *key).count() > 2, "the fixture has GOPs to cut");

    let unclamped = differs(&relative(&run(false)), &want);
    assert!(!unclamped.is_empty(), "the fixture must expose the muxer dropping a keyframe's PTS");
    let clamped = differs(&relative(&run(true)), &want);
    assert!(clamped.is_empty(), "pictures moved (index, got, want): {clamped:?}");
}

/// A run from the start of the file re-encoding the audio to AAC, as `job::args` has it: its audio begins at or after
/// 0 and runs on without a gap or an overlap from one GOP file to the next; it writes the init a run from a seek does,
/// so the first run's serves both; and against the same run without the priming cut, only the first packet differs —
/// every later one keeps its timestamp, so the audio is where it was against the pictures.
#[test]
#[ignore = "needs ffmpeg"]
fn an_aac_run_from_the_start_writes_the_seeks_init_and_no_audio_before_zero() {
    const PRIMING: i64 = 1024;
    for name in ["av1-sdr.mkv", "h264.mkv"] {
        let source = testdata(name);
        let input = source.to_str().unwrap();
        let run = |seek: Option<f64>, cut: bool| {
            let dir = temp_dir();
            std::fs::create_dir_all(&dir).unwrap();
            let spec = crate::job::Spec {
                input,
                seek,
                video: crate::job::Video::Copy { tag: None, dovi: crate::job::Dovi::Absent },
                audio: 0,
                audio_out: crate::job::AudioOut::Stereo,
                text: &[],
                dir: &dir,
            };
            let mut args = crate::job::args(&spec, None);
            if !cut {
                let at = args.iter().position(|a| a == "atrim=start_sample=1024").expect("the priming cut");
                args.drain(at - 1..=at);
            }
            let out = std::process::Command::new(tool("FFMPEG_PATH", "ffmpeg")).args(args).output().unwrap();
            assert!(out.status.success(), "ffmpeg: {}", String::from_utf8_lossy(&out.stderr));
            let init = std::fs::read(dir.join("init.mp4")).unwrap();
            let list = std::fs::read_to_string(dir.join("gops.m3u8")).unwrap();
            let gops: Vec<Bytes> = crate::job::parse_gops(&list)
                .iter()
                .map(|(gop, _)| Bytes::from(std::fs::read(dir.join(gop)).unwrap()))
                .collect();
            (init, gops)
        };
        let (init, gops) = run(None, true);
        let (seek_init, _) = run(crate::job::seek_for(12.0), true);
        assert!(init == seek_init, "{name}: a start-of-file run wrote a different init.mp4 from a seek's");
        let cut = audio_fragments(&init, &gops);
        assert!(cut.len() > 1, "{name}: {cut:?}");
        assert!(cut[0].0 >= 0, "{name}: the first audio fragment starts at {} ticks", cut[0].0);
        for (i, w) in cut.windows(2).enumerate() {
            assert_eq!(
                w[1].0,
                w[0].0 + w[0].1 as i64,
                "{name}: audio fragment {} starts off {i}'s end",
                i + 1
            );
        }
        // The same run as it was: its priming frame one frame before the cut run's, and nothing else moved.
        let (old_init, old_gops) = run(None, false);
        let old = audio_fragments(&old_init, &old_gops);
        assert_eq!(
            cut[0].0,
            old[0].0 + PRIMING,
            "{name}: the first packet is not the old one's priming moved"
        );
        assert_eq!(
            cut[0].0 + cut[0].1 as i64,
            old[0].0 + old[0].1 as i64,
            "{name}: the first fragment's end moved"
        );
        assert_eq!(cut[1..], old[1..], "{name}: audio after the first fragment moved");
    }
}

/// 5.1 for a player that plays multichannel AAC: surround.mkv's 5.1 track, and its 7.1 one folded down, come out as
/// six-channel AAC-LC in 5.1 — in the init, so every run's segments share it — named in the master with CHANNELS="6",
/// and cut, restarted and joined as the stereo remuxes are.
#[tokio::test]
#[ignore]
async fn surround_matroska_end_to_end() {
    for track in [0, 1] {
        let extra = format!(r#","audioTrack":{track},"playable":{{"h264":51,"aacMultichannel":true}}"#);
        let (master, init, whole) = end_to_end("tt0000013", "surround.mkv", "avc1.64", true, &extra).await;
        assert!(master.contains("CHANNELS=\"6\"") && master.contains(",AUDIO=\"audio\""), "{master}");
        let file = temp_dir().join("init.mp4");
        std::fs::write(&file, &init).unwrap();
        let entries =
            ["-select_streams", "a:0", "-show_entries", "stream=codec_name,channels,channel_layout"];
        let stream = ffprobe(&[&entries[..], &["-of", "csv=p=0"]].concat(), &file);
        assert_eq!(stream.trim(), "aac,6,5.1", "track {track}: the init alone describes 5.1 AAC");
        let profile =
            ffprobe(&["-select_streams", "a:0", "-show_entries", "stream=profile", "-of", "csv=p=0"], &whole);
        // A full ffprobe names the profile; the image's restricted build, with no profile names compiled in, prints
        // its number, and AAC-LC is profile 1 (`AV_PROFILE_AAC_LOW`). Either says the same thing.
        assert!(matches!(profile.trim(), "LC" | "1"), "track {track}: AAC-LC, got {profile}");
    }
}

/// 7.1 for a player that plays 8-channel AAC: surround.mkv's 7.1 track comes out as eight-channel AAC, named in the
/// master with CHANNELS="8", and the init the session serves names channel configuration 7 — what Chrome's
/// MediaSource takes — where the image's FFmpeg 9 writes 12 (`job::aac_config_7`).
#[tokio::test]
#[ignore]
async fn surround_7_1_end_to_end_names_channel_configuration_7() {
    let extra = r#","audioTrack":1,"playable":{"h264":51,"aacMultichannel":true,"aac71":true}"#;
    let (master, init, _) = end_to_end("tt0000013", "surround.mkv", "avc1.64", true, extra).await;
    assert!(master.contains("CHANNELS=\"8\""), "{master}");
    assert_eq!(crate::job::aac_channel_configs(&init), [7]);
    let file = temp_dir().join("init.mp4");
    std::fs::write(&file, &init).unwrap();
    let stream = ffprobe(
        &["-select_streams", "a:0", "-show_entries", "stream=codec_name,channels", "-of", "csv=p=0"],
        &file,
    );
    assert_eq!(stream.trim(), "aac,8", "the init alone describes eight-channel AAC");
}

/// The ffmpeg and render node a grid session's transcode runs on: where there is a GPU (`VAAPI_DEVICE`, default
/// renderD128), `FFMPEG_PATH`'s own VAAPI; else, where that ffmpeg has libx264, a stand-in that runs it with the VAAPI
/// flags swapped for libx264's and the software scaler's — the same seek, cuts, forced keyframes and audio, encoded on
/// the CPU. `None` where neither is here: the image's e2e stage, whose ffmpeg encodes H.264 only over VAAPI, on a
/// runner with no GPU.
fn grid_transcoder() -> Option<(String, PathBuf)> {
    let ffmpeg = tool("FFMPEG_PATH", "ffmpeg");
    let device = PathBuf::from(tool("VAAPI_DEVICE", "/dev/dri/renderD128"));
    if device.exists() {
        return Some((ffmpeg, device));
    }
    let encoders = std::process::Command::new(&ffmpeg).args(["-hide_banner", "-encoders"]).output().ok()?;
    if !String::from_utf8_lossy(&encoders.stdout).contains("libx264") {
        return None;
    }
    // `for a do … set -- "$@" "$a"` rebuilds the arguments one by one, dropping each VAAPI device flag with its value.
    let shim = fake_ffmpeg(&format!(
        r#"skip=0
for a do
  shift
  if [ "$skip" = 1 ]; then skip=0; continue; fi
  case "$a" in
    -hwaccel|-hwaccel_device|-hwaccel_output_format|-init_hw_device|-filter_hw_device) skip=1; continue ;;
    h264_vaapi) a=libx264 ;;
    *scale_vaapi=*) a=$(printf '%s' "$a" | sed -e 's/,hwupload//' -e 's/scale_vaapi=\([^:]*\):\([^:]*\):format=nv12/scale=\1:\2,format=yuv420p/') ;;
  esac
  set -- "$@" "$a"
done
exec '{ffmpeg}' "$@""#
    ));
    Some((shim, device))
}

/// An MPEG-TS or AVI release, the title's only one, played through the harness above: transcoded with its keyframes
/// forced onto the probe's 6 s grid, every segment fetched — 3, then 1 and 0 behind it, each a restart — and each
/// starting on a keyframe at its playlist time with audio in it, the whole joined back with every picture once.
async fn grid_end_to_end(imdb: &str, fixture_name: &str) {
    let Some(transcoder) = grid_transcoder() else {
        eprintln!("skipped: no GPU here, and no libx264 to stand in for it");
        return;
    };
    let (master, _, whole) =
        end_to_end_with(imdb, fixture_name, "avc1.640029", true, "", false, Some(transcoder.clone())).await;
    assert!(master.contains("CODECS=\"avc1.640029,mp4a.40.2\""), "{master}");
    let video =
        ffprobe(&["-select_streams", "v:0", "-show_entries", "stream=codec_name", "-of", "csv=p=0"], &whole);
    assert_eq!(video.trim(), "h264");
    // Every segment is one GOP of the grid: a keyframe every 6 s and none between.
    let keys: Vec<f64> = video_packets(&whole).into_iter().filter(|p| p.1).map(|p| p.0).collect();
    assert!(keys.windows(2).all(|w| (w[1] - w[0] - 6.0).abs() < 0.05), "{keys:?}");

    // A fresh session asked for its last segment first — a run from that keyframe, read from 12 s before it — then
    // its first, then the one before the last: each is the same 6 s of pictures, from a keyframe at its playlist time,
    // that a run from the start makes there.
    let fake = origin_counting().await;
    let (ffmpeg, vaapi_device) = transcoder;
    let state = state_from(Config {
        ffmpeg,
        vaapi_device,
        ..test_config(&fake.url, 2, Duration::from_secs(600), Some(SCOUT_KEY))
    });
    state.transcode_ok.store(true, Relaxed);
    let body = format!(r#"{{"imdb":"{imdb}","scout":"{}/{SCOPED}"}}"#, fake.url);
    let r = call(&state, "POST", "/remux/session", Some(&login(&state, "phone-key").await), &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let base = r.json()["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    let durs = extinfs(&call(&state, "GET", &format!("{base}media.m3u8"), None, "").await.text());
    let last = durs.len() - 1;
    let out = temp_dir();
    let mut init = None;
    for n in [last, 0, last - 1] {
        let seg = call(&state, "GET", &format!("{base}seg{n}.m4s"), None, "").await;
        assert_eq!(seg.status, StatusCode::OK, "seg{n}: {}", seg.text());
        // Asked for after the first segment, so the session's first run is that segment's.
        if init.is_none() {
            init = Some(call(&state, "GET", &format!("{base}init.mp4"), None, "").await.body);
        }
        let init = init.as_ref().unwrap();
        let f = out.join(format!("seg{n}.mp4"));
        std::fs::write(&f, [init.as_ref(), seg.body.as_ref()].concat()).unwrap();
        let pkts = video_packets(&f);
        let start: f64 = durs[..n].iter().sum();
        assert!(pkts.first().is_some_and(|p| p.1), "seg{n} starts on a keyframe: {pkts:?}");
        assert!(
            (pkts[0].0 - start).abs() <= 1.0 / 24.0 + 0.002,
            "seg{n} starts at {}, not {start}",
            pkts[0].0
        );
        assert_eq!(pkts.iter().filter(|p| p.1).count(), 1, "seg{n} is one GOP");
        let from_zero =
            video_packets(&whole).into_iter().filter(|p| p.0 >= start - 0.01 && p.0 < start + durs[n] - 0.01);
        assert_eq!(
            pkts.len(),
            from_zero.count(),
            "seg{n} holds the pictures a run from the start puts there"
        );
        let audio = ffprobe(
            &[
                "-select_streams",
                "a:0",
                "-count_packets",
                "-show_entries",
                "stream=nb_read_packets",
                "-of",
                "csv=p=0",
            ],
            &f,
        );
        assert!(audio.trim().parse::<u32>().unwrap() > 0, "seg{n} has no audio");
    }
    assert!(state.jobs_started.load(Relaxed) >= 2, "the first segment asked for after the last is a restart");
    state.end_all("test").await;
}

/// H.264 and AAC in an MPEG-TS with 10 s GOPs, so a restart at 18 s has no keyframe of the source there: it reads
/// from 6 s and is cut back. Its timeline starts 1.46 s into the stream's clock.
#[tokio::test]
#[ignore = "needs ffmpeg with libx264, or VAAPI and a GPU"]
async fn mpegts_end_to_end() {
    grid_end_to_end("tt0000050", "h264.ts").await;
}

/// MPEG-2 and AC-3 5.1 in an MPEG-TS: the MPEG-2 decoded on the CPU, the AC-3 converted to AAC stereo.
#[tokio::test]
#[ignore = "needs ffmpeg with libx264, or VAAPI and a GPU"]
async fn mpeg2_mpegts_end_to_end() {
    grid_end_to_end("tt0000052", "mpeg2.ts").await;
}

/// XviD and MP3 in an AVI with its `idx1`: the MPEG-4 Part 2 decoded on the CPU and uploaded for the encode.
#[tokio::test]
#[ignore = "needs ffmpeg with libx264, or VAAPI and a GPU"]
async fn avi_end_to_end() {
    grid_end_to_end("tt0000051", "xvid.avi").await;
}

/// A title whose only cached releases are in containers left out by name answers `no_release` naming those
/// containers once each, so a player can say why; a plain empty answer names none.
#[tokio::test]
async fn nothing_to_play_names_the_containers_it_left_out() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let body = |imdb: &str| format!(r#"{{"imdb":"{imdb}","scout":"{origin}/cfg"}}"#);
    let r = call(&state, "POST", "/remux/session", None, &body("tt0000017")).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND, "{}", r.text());
    let j = r.json();
    assert_eq!(
        (j["error"].as_str(), j["formats"].clone()),
        (Some("no_release"), serde_json::json!([".m2ts", ".wmv"]))
    );

    let r = call(&state, "POST", "/remux/session", None, &body("tt0000099")).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND, "{}", r.text());
    assert!(r.json().get("formats").is_none(), "{}", r.text());
}

/// An AV1 release plays for a player whose report says it decodes it — its level, its 10 bits, its PQ — named so in
/// the master; for any other player it's passed over, never converted, and one scout names AV1 isn't even opened.
/// Creating a session starts no ffmpeg.
#[tokio::test]
async fn av1_plays_only_for_a_player_that_reports_it() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    state.transcode_ok.store(true, Relaxed);
    let body =
        |imdb: &str, playable: &str| format!(r#"{{"imdb":"{imdb}","scout":"{origin}/cfg"{playable}}}"#);
    let chrome = r#","playable":{"h264":51,"av1":13,"av1Main10":13,"av1Hdr":true}"#;
    let r = call(&state, "POST", "/remux/session", None, &body("tt0000011", chrome)).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    let copied = serde_json::json!({
        "codec": "av1", "transcoded": false, "width": 320, "height": 180, "tonemapped": false
    });
    assert_eq!(j["video"], copied);
    let master = call(&state, "GET", j["playlist"].as_str().unwrap(), None, "").await.text();
    assert!(
        master.contains("CODECS=\"av01.0.")
            && master.contains(",VIDEO-RANGE=PQ,RESOLUTION=320x180,FRAME-RATE=24.000\n"),
        "{master}"
    );
    state.end_all("test").await;

    // Found by the probe alone — scout names no codec — and beyond the player: nothing plays.
    for refused in [
        r#","playable":{"h264":51,"av1":13,"av1Main10":13}"#,
        r#","playable":{"h264":51,"av1":13,"av1Hdr":true}"#,
        r#","playable":{"h264":51,"hevcMain10":153,"hdr":true}"#,
        "",
    ] {
        let r = call(&state, "POST", "/remux/session", None, &body("tt0000011", refused)).await;
        assert_eq!(r.status, StatusCode::NOT_FOUND, "{refused}: {}", r.text());
        assert_eq!(r.json()["error"], "no_playable_release", "{refused}");
    }

    // Named AV1 by scout: unopened for a player without AV1, which gets the H.264 release; first for one with it.
    let r =
        call(&state, "POST", "/remux/session", None, &body("tt0000012", r#","playable":{"h264":51}"#)).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(r.json()["release"]["filename"], "h264.mkv");
    assert_eq!(AV1_PLAYS.load(Relaxed), 0, "the AV1 release was opened for a player without AV1");
    state.end_all("test").await;
    let r = call(&state, "POST", "/remux/session", None, &body("tt0000012", chrome)).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    // Its own name: the release tt0000011 opened above is remembered, and would be taken without following /p/av1/.
    assert_eq!(r.json()["release"]["filename"], "av1-named.mkv");
    assert_eq!(AV1_PLAYS.load(Relaxed), 1);
    state.end_all("test").await;
}

#[tokio::test]
#[ignore]
async fn sessions_are_capped_but_a_browser_may_switch_titles() {
    let origin = origin().await;
    let state = test_state(&origin, 1, Duration::from_secs(600));
    let phone = login(&state, "phone-key").await;
    let laptop = login(&state, "laptop-key").await;
    let body = r#"{"imdb":"tt0000001"}"#;
    assert_eq!(call(&state, "POST", "/remux/session", Some(&phone), body).await.status, StatusCode::CREATED);
    let full = call(&state, "POST", "/remux/session", Some(&laptop), body).await;
    assert_eq!(full.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(full.json()["error"], "too_many_sessions");
    // The phone starting something else replaces its own session instead of hitting the cap.
    let again = call(&state, "POST", "/remux/session", Some(&phone), r#"{"imdb":"tt0000003"}"#).await;
    assert_eq!(again.status, StatusCode::CREATED, "{}", again.text());
    assert_eq!(state.sessions().len(), 1);
    state.end_all("test").await;
}

/// A browser's session with its signed base URL.
async fn start(state: &Arc<AppState>, cookie: &str, body: &str) -> (String, String) {
    let r = call(state, "POST", "/remux/session", Some(cookie), body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let created = r.json();
    let base = created["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    (created["sid"].as_str().unwrap().to_string(), base)
}

fn replacing(sid: &str) -> String {
    format!(r#"{{"imdb":"tt0000001","audioTrack":0,"transcode":"never","replaces":"{sid}"}}"#)
}

/// A change mid-film — another track, another release — is a new session. A browser plays one, so without more the
/// old one ended as soon as the new was asked for: the picture stopped while the new one was probed, and stayed
/// stopped where none could be made. Named as a replacement, the old plays on until the new one serves media.
#[tokio::test]
#[ignore = "needs ffmpeg"]
async fn a_replacement_plays_beside_its_session_until_it_serves_media() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let phone = login(&state, "phone-key").await;
    let (old, old_base) = start(&state, &phone, r#"{"imdb":"tt0000001"}"#).await;
    let (new, new_base) = start(&state, &phone, &replacing(&old)).await;
    assert!(state.session(&old).is_some(), "the session replaced ended before its replacement played");
    assert_eq!(call(&state, "GET", &format!("{old_base}seg0.m4s"), None, "").await.status, StatusCode::OK);
    assert_eq!(state.sessions().len(), 2, "one past the browser's share, while the replacement starts");

    assert_eq!(call(&state, "GET", &format!("{new_base}seg0.m4s"), None, "").await.status, StatusCode::OK);
    assert!(state.session(&old).is_none(), "the replacement served media and the old session played on");
    assert!(state.session(&new).is_some());
    assert_eq!(call(&state, "GET", &format!("{old_base}seg1.m4s"), None, "").await.status, StatusCode::GONE);
    state.end_all("test").await;
}

/// Without naming what it replaces, a browser still never holds two sessions: its old one ends at once. Nor does a
/// replacement get past `MAX_SESSIONS`: where the box has no room for both, the old one gives way as before.
#[tokio::test]
async fn only_a_named_replacement_with_room_for_both_keeps_the_old_session() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let phone = login(&state, "phone-key").await;
    let (first, _) = start(&state, &phone, r#"{"imdb":"tt0000001"}"#).await;
    let (second, _) = start(&state, &phone, r#"{"imdb":"tt0000001","audioTrack":0}"#).await;
    assert!(state.session(&first).is_none(), "an unnamed replacement left the browser two sessions");
    assert_eq!(state.sessions().len(), 1);

    let laptop = login(&state, "laptop-key").await;
    start(&state, &laptop, r#"{"imdb":"tt0000001"}"#).await;
    let (third, _) = start(&state, &phone, &replacing(&second)).await;
    assert!(state.session(&second).is_none(), "a full box kept a session past MAX_SESSIONS");
    assert!(state.session(&third).is_some());
    assert_eq!(state.sessions().len(), 2);
    state.end_all("test").await;
}

#[tokio::test]
async fn a_replacement_names_only_the_callers_own_session() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let phone = login(&state, "phone-key").await;
    let laptop = login(&state, "laptop-key").await;
    let (theirs, _) = start(&state, &phone, r#"{"imdb":"tt0000001"}"#).await;
    let r = call(&state, "POST", "/remux/session", Some(&laptop), &replacing(&theirs)).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert_eq!(r.json()["error"], "not_your_session");
    assert!(state.session(&theirs).is_some());
    assert_eq!(state.sessions().len(), 1);
    let r = call(&state, "POST", "/remux/session", Some(&phone), &replacing("not an id")).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.text());
    state.end_all("test").await;
}

/// One replacement under way at a time, and none of a replacement still starting: a browser holds at most one
/// session past its share. Ending the one under way frees the next.
#[tokio::test]
async fn one_replacement_is_under_way_at_a_time() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let phone = login(&state, "phone-key").await;
    let (old, _) = start(&state, &phone, r#"{"imdb":"tt0000001"}"#).await;
    let (new, new_base) = start(&state, &phone, &replacing(&old)).await;
    for named in [&old, &new] {
        let r = call(&state, "POST", "/remux/session", Some(&phone), &replacing(named)).await;
        assert_eq!(r.status, StatusCode::CONFLICT, "{}", r.text());
        assert_eq!(r.json()["error"], "replacement_pending");
    }
    assert_eq!(state.sessions().len(), 2);
    assert_eq!(call(&state, "DELETE", &new_base, None, "").await.status, StatusCode::NO_CONTENT);
    let (_, _) = start(&state, &phone, &replacing(&old)).await;
    assert!(state.session(&old).is_some());
    assert_eq!(state.sessions().len(), 2);
    state.end_all("test").await;
}

/// A replacement that serves nothing within the grace window was given up on: it ends, and the session it was to
/// replace plays on, free to be replaced again.
#[tokio::test]
async fn an_abandoned_replacement_is_ended_after_the_grace_window() {
    let origin = origin().await;
    let state = state_from(Config {
        replace_grace: Duration::from_millis(300),
        ..test_config(&origin, 4, Duration::from_secs(600), Some(SCOUT_KEY))
    });
    let phone = login(&state, "phone-key").await;
    let (old, _) = start(&state, &phone, r#"{"imdb":"tt0000001"}"#).await;
    let (new, _) = start(&state, &phone, &replacing(&old)).await;
    let mut ended = false;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if state.session(&new).is_none() {
            ended = true;
            break;
        }
    }
    assert!(ended, "a replacement that never played outlived the grace window");
    assert!(state.session(&old).is_some(), "the session still playing was ended");
    start(&state, &phone, &replacing(&old)).await;
    state.end_all("test").await;
}

/// A player that loses its connection for five minutes comes back to its session, which still serves the next segment;
/// only past the idle window does it end. Pinned so a shorter window can't creep in by accident.
#[tokio::test]
#[ignore = "needs ffmpeg"]
async fn a_session_outlives_five_minutes_of_silence() {
    const { assert!(crate::config::SESSION_IDLE_SECS >= 5 * 60 + 60, "room past a five-minute silence") };
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(crate::config::SESSION_IDLE_SECS));
    let cookie = login(&state, "phone-key").await;
    let created =
        call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000001"}"#).await.json();
    let sid = created["sid"].as_str().unwrap().to_string();
    let base = created["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    assert_eq!(call(&state, "GET", &format!("{base}seg0.m4s"), None, "").await.status, StatusCode::OK);

    state.session(&sid).unwrap().silent_for(Duration::from_secs(5 * 60));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(state.session(&sid).is_some(), "five minutes of silence ended the session");
    assert_eq!(call(&state, "GET", &format!("{base}seg1.m4s"), None, "").await.status, StatusCode::OK);

    state.session(&sid).unwrap().silent_for(Duration::from_secs(crate::config::SESSION_IDLE_SECS + 1));
    let mut ended = false;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if state.session(&sid).is_none() {
            ended = true;
            break;
        }
    }
    assert!(ended, "past the idle window it ends");
    assert_eq!(call(&state, "GET", &format!("{base}seg2.m4s"), None, "").await.status, StatusCode::GONE);
}

#[tokio::test]
#[ignore = "needs ffmpeg"]
async fn a_paused_session_releases_its_producer_and_resumes_on_demand() {
    // The release is a `hold` copy: its last tenth is withheld until the test opens it, so the first producer can
    // fill its ahead window and be paused, but can never run to the end of the film first. On a copy that simply
    // trickles, a loaded runner's supervisor (it looks at a running job every `TICK`) could miss the window between
    // "four segments ahead" and "finished", leaving every segment on disk and nothing to resume.
    HELD_COPY_OPEN.store(false, Relaxed);
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let created =
        call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000030"}"#).await.json();
    let sid = created["sid"].as_str().unwrap().to_string();
    let base = created["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    assert_eq!(call(&state, "GET", &format!("{base}seg0.m4s"), None, "").await.status, StatusCode::OK);

    for _ in 0..200 {
        if state.active_producers.load(Relaxed) == 0
            && state.session(&sid).is_some_and(|s| s.job_pid().is_none())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(state.active_producers.load(Relaxed), 0, "a paused producer kept its slot");
    assert!(state.session(&sid).is_some(), "parking the producer ended the logical session");
    assert!(state.session(&sid).is_some_and(|s| s.job_pid().is_none()), "the producer was not parked");
    assert_eq!(state.jobs_started.load(Relaxed), 1, "the first producer ended some other way than parked");

    HELD_COPY_OPEN.store(true, Relaxed);
    let began = Instant::now();
    assert_eq!(call(&state, "GET", &format!("{base}seg5.m4s"), None, "").await.status, StatusCode::OK);
    assert!(began.elapsed() < Duration::from_secs(20), "resume exceeded the segment deadline");
    assert_eq!(state.jobs_started.load(Relaxed), 2, "resume did not start a fresh bounded producer");
    state.end_all("test").await;
}

/// After a live session's producer is parked, serving a cached segment within `AHEAD_SEGMENTS` of the first
/// uncached segment pre-warms the replacement producer in the background before the player reaches the gap.
#[tokio::test]
#[ignore = "needs ffmpeg"]
async fn serving_cached_segment_from_parked_session_prewarms_next_producer() {
    HELD_COPY_OPEN.store(false, Relaxed);
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let created =
        call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000030"}"#).await.json();
    let sid = created["sid"].as_str().unwrap().to_string();
    let base = created["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    assert_eq!(call(&state, "GET", &format!("{base}seg0.m4s"), None, "").await.status, StatusCode::OK);

    for _ in 0..200 {
        if state.active_producers.load(Relaxed) == 0
            && state.session(&sid).is_some_and(|s| s.job_pid().is_none())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(state.session(&sid).is_some_and(|s| s.job_pid().is_none()), "the producer was not parked");
    assert_eq!(state.jobs_started.load(Relaxed), 1);

    HELD_COPY_OPEN.store(true, Relaxed);
    // Serving cached seg1 (within AHEAD_SEGMENTS of missing seg5) must start job 2 in the background.
    assert_eq!(call(&state, "GET", &format!("{base}seg1.m4s"), None, "").await.status, StatusCode::OK);
    let deadline = Instant::now() + Duration::from_secs(10);
    while state.jobs_started.load(Relaxed) < 2 {
        assert!(Instant::now() < deadline, "serving a cached segment from a parked session did not pre-warm");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    state.end_all("test").await;
}

#[tokio::test]
#[ignore = "needs ffmpeg"]
async fn one_two_four_and_eight_sessions_stay_inside_the_active_cap() {
    // Rolled out on the box (render-env, den master) before this default followed — raise it again only once
    // the next value is live there too.
    const { assert!(crate::config::DEFAULT_MAX_SESSIONS == 4, "raise logical sessions only after rollout") };
    for count in [1usize, 2, 4, 8] {
        let origin = origin().await;
        let state = test_state(&origin, 8, Duration::from_secs(600));
        let mut segments = Vec::new();
        for n in 0..count {
            let owner = format!("grant:{n:08x}");
            let created = call_with(
                &state,
                "POST",
                "/remux/session",
                None,
                &edge(&owner),
                &format!(r#"{{"imdb":"tt0000009","scout":"{origin}/cfg"}}"#),
            )
            .await;
            assert_eq!(created.status, StatusCode::CREATED, "{}", created.text());
            segments.push(created.json()["playlist"].as_str().unwrap().replace("master.m3u8", "seg0.m4s"));
        }
        let began = Instant::now();
        let requests = segments.iter().map(|url| async {
            let response = call(&state, "GET", url, None, "").await;
            (response, began.elapsed())
        });
        let batch = futures_util::future::join_all(requests);
        tokio::pin!(batch);
        let mut peak = 0;
        let responses = loop {
            tokio::select! {
                responses = &mut batch => break responses,
                _ = tokio::time::sleep(Duration::from_millis(5)) => {
                    peak = peak.max(state.active_producers.load(Relaxed));
                }
            }
        };
        peak = peak.max(state.active_producers.load(Relaxed));
        assert!(
            responses.iter().all(|(response, _)| response.status == StatusCode::OK),
            "{count} sessions did not all start: {:?}",
            responses.iter().map(|(r, elapsed)| (r.status, elapsed)).collect::<Vec<_>>()
        );
        assert!(peak <= state.cfg.max_active_remuxes, "{count} sessions ran {peak} producers");
        assert!(began.elapsed() < Duration::from_secs(20), "{count} sessions missed the bounded wait");
        let mut starts: Vec<_> = responses.iter().map(|(_, elapsed)| *elapsed).collect();
        starts.sort();
        let p95 = starts[((starts.len() as f64 * 0.95).ceil() as usize).saturating_sub(1)];
        eprintln!(
            "producer load: sessions={count} peak_processes={peak} startup_p95={p95:?} batch={:?}",
            began.elapsed()
        );
        state.end_all("test").await;
    }
}

#[tokio::test]
#[ignore]
async fn an_idle_session_is_ended_and_its_ffmpeg_does_not_outlive_it() {
    let origin = origin().await;
    // One second of idleness, far below the env floor: only a test can ask for it.
    let state = test_state(&origin, 2, Duration::from_secs(1));
    let cookie = login(&state, "phone-key").await;
    // Repeat the lifecycle: this used to fail only when the supervisor yielded after removing the session but
    // before `Session::end` had finished `Job::stop`'s bounded kill-and-wait.
    for _ in 0..3 {
        let created =
            call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000009"}"#).await.json();
        let sid = created["sid"].as_str().unwrap().to_string();
        let base = created["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
        // Segment 0 arrives while the trickling source keeps ffmpeg busy with the rest.
        assert_eq!(call(&state, "GET", &format!("{base}seg0.m4s"), None, "").await.status, StatusCode::OK);
        let pid = state
            .session(&sid)
            .and_then(|s| s.job_pid())
            .expect("ffmpeg should still be reading the slow source");
        assert_eq!(unsafe { libc::kill(pid as i32, 0) }, 0, "the premise: ffmpeg is alive");

        let mut gone = false;
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if state.session(&sid).is_none() {
                gone = true;
                break;
            }
        }
        assert!(gone, "the session outlived its idle window");
        // Map removal makes the URLs gone immediately; cleanup intentionally continues asynchronously. The
        // process itself is the authoritative producer-lifetime signal. This bounded wait still fails on a real
        // leak, while allowing `Session::end` to finish `wait()`-reaping the killed child.
        crate::job::wait_gone(pid as i32, &format!("ffmpeg {pid} outlived its session")).await;
        assert_eq!(call(&state, "GET", &format!("{base}seg1.m4s"), None, "").await.status, StatusCode::GONE);
        // Its directory goes after the producer is reaped, off the runtime thread.
        let dir = state.cfg.scratch_dir.join(format!("s-{sid}"));
        for _ in 0..50 {
            if !dir.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(!dir.exists(), "the session's scratch outlived it");
    }
}

/// den-scout's contract for a scope=availability config: it lists and plays only for the service key.
/// den-remux must present the key to scout — and only to scout: the fake file host fails any request
/// that carries it, so a session that probes at all proves the key stayed behind at the redirect. No
/// ffmpeg needed: creating a session resolves and probes, and starts nothing.
#[tokio::test]
async fn a_scoped_scout_gets_the_service_key_and_nothing_else_does() {
    let origin = origin().await;
    let scoped = |scout: &str| format!(r#"{{"imdb":"tt0000001","scout":"{scout}"}}"#);
    let good = format!("{origin}/{SCOPED}");

    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &scoped(&good)).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(r.json()["release"]["filename"], "h264.mkv");
    // Anything but an allowed origin and one config segment is refused before a request is made.
    let refused =
        ["http://169.254.169.254/latest".to_string(), format!("{good}/stream"), format!("{good}?x=1")];
    for bad in &refused {
        let r = call(&state, "POST", "/remux/session", Some(&cookie), &scoped(bad)).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{bad}");
        assert_eq!(r.json()["error"], "bad_scout");
    }
    state.end_all("test").await;

    // Without the key the scoped config will not list: scout refuses it, and den-remux says so.
    let keyless = state_with(&origin, 2, Duration::from_secs(600), None);
    let cookie = login(&keyless, "phone-key").await;
    let r = call(&keyless, "POST", "/remux/session", Some(&cookie), &scoped(&good)).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert_eq!(r.json()["error"], "scout_refused");
}

/// With no cookie the install URL is the credential: a full install plays; an availability-only one needs
/// a logged-in browser, since den-remux's key is sent for nobody else; and one scout won't open (revoked,
/// or not its own) is refused as such. No ffmpeg needed.
#[tokio::test]
async fn a_full_install_url_is_its_own_credential() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let with = |config: &str| format!(r#"{{"imdb":"tt0000001","scout":"{origin}/{config}"}}"#);
    let r = call(&state, "POST", "/remux/session", None, &with("cfg")).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(r.json()["release"]["filename"], "h264.mkv");
    let r = call(&state, "POST", "/remux/session", None, &with(SCOPED)).await;
    assert_eq!(r.status, StatusCode::UNAUTHORIZED, "{}", r.text());
    assert_eq!(r.json()["error"], "not_logged_in");
    let r = call(&state, "POST", "/remux/session", None, &with("cmV2b2tlZA")).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert_eq!(r.json()["error"], "scout_refused");
    state.end_all("test").await;
}

/// The two tests above with scout in process, as den-hearth runs it: every answer and refusal is the same — the
/// scoped config lists only with the key, an availability-only install needs a login, a refused install is
/// refused — and scout's port never sees a connection. The key still never reaches the file host, which fails
/// any request carrying it.
#[tokio::test]
async fn scout_in_process_answers_and_refuses_as_over_http() {
    let fake = origin_counting().await;
    let origin = fake.url.clone();
    let scoped = |scout: &str| format!(r#"{{"imdb":"tt0000001","scout":"{scout}"}}"#);
    let good = format!("{origin}/{SCOPED}");

    let state = test_state(&origin, 4, Duration::from_secs(600));
    fake.serve_in_process(&state);
    let cookie = login(&state, "phone-key").await;
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &scoped(&good)).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(r.json()["release"]["filename"], "h264.mkv");
    state.end_all("test").await;
    let with = |config: &str| format!(r#"{{"imdb":"tt0000001","scout":"{origin}/{config}"}}"#);
    let r = call(&state, "POST", "/remux/session", None, &with("cfg")).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let r = call(&state, "POST", "/remux/session", None, &with(SCOPED)).await;
    assert_eq!((r.status, r.json()["error"].clone()), (StatusCode::UNAUTHORIZED, "not_logged_in".into()));
    let r = call(&state, "POST", "/remux/session", None, &with("cmV2b2tlZA")).await;
    assert_eq!((r.status, r.json()["error"].clone()), (StatusCode::FORBIDDEN, "scout_refused".into()));
    state.end_all("test").await;

    let keyless = state_with(&origin, 2, Duration::from_secs(600), None);
    fake.serve_in_process(&keyless);
    let cookie = login(&keyless, "phone-key").await;
    let r = call(&keyless, "POST", "/remux/session", Some(&cookie), &scoped(&good)).await;
    assert_eq!((r.status, r.json()["error"].clone()), (StatusCode::FORBIDDEN, "scout_refused".into()));

    assert_eq!(fake.connections.load(Relaxed), 0, "scout in process was reached over a socket");
}

/// A viewer's Play (`x-den-early-answer: 1`) asks scout early; a session named by filename, or one created
/// without the header, waits for every indexer.
#[tokio::test]
async fn only_a_viewers_unnamed_play_asks_scout_early() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let play = |body: &str, early: bool| {
        let (state, cookie, body) = (state.clone(), cookie.clone(), body.to_owned());
        async move {
            let headers: &[(&str, &str)] = if early { &[("x-den-early-answer", "1")] } else { &[] };
            call_with(&state, "POST", "/remux/session", Some(&cookie), headers, &body).await
        }
    };
    let title = format!(r#"{{"imdb":"tt0000032","scout":"{origin}/cfg"}}"#);
    let named = format!(r#"{{"imdb":"tt0000032","scout":"{origin}/cfg","filename":"h264.mkv"}}"#);
    for (body, early) in [(&title, true), (&title, false), (&named, true)] {
        let r = play(body, early).await;
        assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
        state.end_all("test").await;
    }
    assert_eq!(*EARLY_LISTS_32.lock().unwrap(), [true, false, false]);
}

/// An early list with nothing to open is no verdict that nothing plays: the session asks again, waiting for every
/// indexer, and plays the cached release the early list went without.
#[tokio::test]
async fn an_early_list_with_nothing_to_open_is_asked_again_in_full() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let body = format!(r#"{{"imdb":"tt0000031","scout":"{origin}/cfg"}}"#);
    let r = call_with(&state, "POST", "/remux/session", Some(&cookie), &[("x-den-early-answer", "1")], &body)
        .await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(r.json()["release"]["filename"], "h264.mkv");
    assert_eq!(*EARLY_LISTS.lock().unwrap(), [true, false]);
    state.end_all("test").await;
}

/// Every terminal decision in real session selection gets one chance to see the intentionally omitted indexer. The
/// opening count stays shared across the two batches, and a conclusive early rejection is not repeated merely because
/// Scout minted another ticket for it. A passing open failure is retried once because the complete answer is a fresh
/// ticket; the late candidate is still opened within the same bounded search.
#[tokio::test]
async fn every_early_selection_refusal_gets_one_bounded_complete_list() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    state.remember_unplayable(
        "tt0000062/816178/early-remembered.mkv".into(),
        "the file was conclusively unplayable".into(),
    );
    let cases = [
        ("tt0000060", "name", "", 1usize, 0usize),
        ("tt0000061", "capability", r#", "playable":{"h264":51}"#, 2, 1),
        ("tt0000062", "remembered", "", 1, 0),
        ("tt0000063", "excluded", r#", "exclude":["early-excluded.mkv"]"#, 1, 0),
        ("tt0000064", "failed-open", "", 3, 1),
        (
            "tt0000065",
            "fit",
            r#", "playable":{"h264":51,"hevcMain":153},"maxBitrate":160000,"fitsOnly":true"#,
            2,
            1,
        ),
        ("tt0000066", "conversion", r#", "playable":{"h264":51}"#, 2, 1),
    ];
    for (imdb, tag, extra, tried, early_plays) in cases {
        let body = format!(r#"{{"imdb":"{imdb}","scout":"{origin}/cfg"{extra}}}"#);
        let r =
            call_with(&state, "POST", "/remux/session", Some(&cookie), &[("x-den-early-answer", "1")], &body)
                .await;
        assert_eq!(r.status, StatusCode::CREATED, "{tag}: {}", r.text());
        assert_eq!(r.json()["release"]["filename"], format!("late-{tag}.mkv"), "{tag}");
        let timing = r.headers["server-timing"].to_str().unwrap();
        assert!(timing.contains(&format!("desc=\"{tried} tried\"")), "{tag}: {timing}");
        assert_eq!(selection_retry_calls(&format!("list:{tag}:early")), 1, "{tag}");
        assert_eq!(selection_retry_calls(&format!("list:{tag}:complete")), 1, "{tag}");
        assert_eq!(selection_retry_calls(&format!("play:{tag}:early")), early_plays, "{tag}");
        assert_eq!(
            selection_retry_calls(&format!("play:{tag}:complete")),
            usize::from(tag == "failed-open"),
            "{tag}: only a passing open failure may be repeated"
        );
        assert_eq!(selection_retry_calls(&format!("play:{tag}:late")), 1, "{tag}");
        state.end_all("test").await;
    }

    // A complete answer that adds no evidence is the accurate terminal refusal after exactly two lists.
    let body = format!(r#"{{"imdb":"tt0000067","scout":"{origin}/cfg"}}"#);
    let r = call_with(&state, "POST", "/remux/session", Some(&cookie), &[("x-den-early-answer", "1")], &body)
        .await;
    assert_eq!((r.status, r.json()["error"].clone()), (StatusCode::NOT_FOUND, "no_release".into()));
    assert_eq!(selection_retry_calls("list:complete-failure:early"), 1);
    assert_eq!(selection_retry_calls("list:complete-failure:complete"), 1);
    assert_eq!(selection_retry_calls("play:complete-failure:early"), 0);

    // The success path remains one list and one open: no complete request is issued speculatively.
    let body = format!(r#"{{"imdb":"tt0000068","scout":"{origin}/cfg"}}"#);
    let r = call_with(&state, "POST", "/remux/session", Some(&cookie), &[("x-den-early-answer", "1")], &body)
        .await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert!(r.headers["server-timing"].to_str().unwrap().contains("desc=\"1 tried\""));
    assert_eq!(selection_retry_calls("list:early-success:early"), 1);
    assert_eq!(selection_retry_calls("list:early-success:complete"), 0);
    assert_eq!(selection_retry_calls("play:early-success:early"), 1);
    state.end_all("test").await;
}

/// A request abandoned while its complete list is in flight owns neither a session nor a stuck replacement/admission
/// reservation. The old session remains authoritative, and another replacement may start immediately.
#[tokio::test]
async fn cancelling_the_complete_list_retry_releases_replacement_admission() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let old_body = format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#);
    let old = call(&state, "POST", "/remux/session", Some(&cookie), &old_body).await;
    assert_eq!(old.status, StatusCode::CREATED, "{}", old.text());
    let old_sid = old.json()["sid"].as_str().unwrap().to_string();

    let retry_body = format!(r#"{{"imdb":"tt0000069","scout":"{origin}/cfg","replaces":"{old_sid}"}}"#);
    let (task_state, task_cookie) = (state.clone(), cookie.clone());
    let attempt = tokio::spawn(async move {
        call_with(
            &task_state,
            "POST",
            "/remux/session",
            Some(&task_cookie),
            &[("x-den-early-answer", "1")],
            &retry_body,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), SELECTION_RETRY_STARTED.acquire())
        .await
        .expect("the complete retry was requested")
        .unwrap()
        .forget();
    attempt.abort();
    match attempt.await {
        Err(error) => assert!(error.is_cancelled()),
        Ok(_) => panic!("the abandoned retry completed"),
    }
    SELECTION_RETRY_RELEASE.add_permits(1);
    assert_eq!(state.sessions().len(), 1, "the abandoned retry created no session");
    assert!(state.session(&old_sid).is_some(), "the session being replaced remains authoritative");

    let replacement_body = format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg","replaces":"{old_sid}"}}"#);
    let replacement = call(&state, "POST", "/remux/session", Some(&cookie), &replacement_body).await;
    assert_eq!(replacement.status, StatusCode::CREATED, "{}", replacement.text());
    assert_eq!(state.sessions().len(), 2, "the released replacement admission can be used immediately");
    assert_eq!(selection_retry_calls("list:cancelled:early"), 1);
    assert_eq!(selection_retry_calls("list:cancelled:complete"), 1);
    assert_eq!(selection_retry_calls("play:cancelled:early"), 0);
    state.end_all("test").await;
}

/// The same fixture through both paths gives the same list and the same resolved release: in process, a stream
/// list and a play URL's head, link and size are what HTTP gives, and only HTTP touches scout's port.
#[tokio::test]
async fn a_list_and_a_resolve_are_the_same_in_process_and_over_http() {
    use crate::scout::{list, resolve, ScoutSource, SourceGuard};
    let fake = origin_counting().await;
    let over_http = test_state(&fake.url, 2, Duration::from_secs(600));
    let in_process = test_state(&fake.url, 2, Duration::from_secs(600));
    fake.serve_in_process(&in_process);
    let source =
        |config: &str| ScoutSource { base: format!("{}/{config}", fake.url), key: Some(SCOUT_KEY.into()) };
    for (config, id) in
        [("cfg", "tt0000001"), (SCOPED, "tt0000005"), ("cfg", "tt0000004:1:2"), ("cfg", "tt9")]
    {
        let a = list(over_http.scout_via(), &source(config), id, None, false, false).await.ok().unwrap();
        let b = list(in_process.scout_via(), &source(config), id, None, false, false).await.ok().unwrap();
        let names = |l: &[crate::scout::Stream]| {
            l.iter().map(|s| (s.url.clone(), s.filename().to_string())).collect::<Vec<_>>()
        };
        assert_eq!(names(&a), names(&b), "{config} {id}");
        for s in &a {
            let a = resolve(over_http.scout_via(), &s.url, &source(config), SourceGuard::for_build()).await;
            let b = resolve(in_process.scout_via(), &s.url, &source(config), SourceGuard::for_build()).await;
            match (a, b) {
                (Ok(a), Ok(b)) => assert_eq!((a.url, a.head, a.size), (b.url, b.head, b.size), "{}", s.url),
                (Err(a), Err(b)) => assert_eq!(a, b, "{}", s.url),
                (a, b) => panic!("{}: over HTTP {:?}, in process {:?}", s.url, a.err(), b.err()),
            }
        }
    }
    // Refusals carry the same status both ways: a scoped config without the key, and a config scout won't open.
    for (config, key) in [(SCOPED, None), ("bad", Some(SCOUT_KEY))] {
        let src = ScoutSource { base: format!("{}/{config}", fake.url), key: key.map(String::from) };
        let a = list(over_http.scout_via(), &src, "tt0000001", None, false, false).await.err().unwrap();
        let b = list(in_process.scout_via(), &src, "tt0000001", None, false, false).await.err().unwrap();
        assert_eq!((a.status, a.detail), (b.status, b.detail), "{config}");
    }
    let http_connections = fake.connections.load(Relaxed);
    assert!(http_connections > 0);

    // Only the in-process side again: not one more connection.
    list(in_process.scout_via(), &source("cfg"), "tt0000001", None, false, false).await.ok().unwrap();
    assert_eq!(fake.connections.load(Relaxed), http_connections);
}

/// In process or not, the hop scout's play URL redirects to is fetched over HTTP behind the guard: a redirect to
/// a private address is refused before a byte is sent, and the key never goes with it.
#[tokio::test]
async fn a_redirect_from_scout_in_process_to_a_private_address_is_refused() {
    use crate::scout::{resolve, ScoutSource, SourceGuard, Via};
    let mut local = den_http::Local::default();
    local
        .add(
            "http://scout.invalid",
            Arc::new(|req: Request<Bytes>| {
                let to = match req.uri().path() {
                    "/p/meta" => "http://169.254.169.254/latest/meta-data",
                    "/p/lan" => "http://192.0.2.20:8090/scout/p/x",
                    _ => "http://127.0.0.1:9/x",
                };
                Box::pin(async move {
                    Response::builder().status(302).header("location", to).body(den_http::full("")).unwrap()
                })
            }),
        )
        .unwrap();
    // An address the process also serves, off scout's origin: a hop there is still a guarded HTTP hop.
    local
        .add(
            "http://192.0.2.20:8090/scout",
            Arc::new(|_| Box::pin(async { Response::new(den_http::full("served in process")) })),
        )
        .unwrap();
    let client = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let via = Via { http: &client, local: Some(&local) };
    let src = ScoutSource { base: "http://scout.invalid/cfg".into(), key: Some(SCOUT_KEY.into()) };
    for ticket in ["meta", "lan", "loop"] {
        let err = resolve(via, &format!("http://scout.invalid/p/{ticket}"), &src, SourceGuard::strict())
            .await
            .err()
            .expect(ticket);
        assert!(err.contains("not on the public internet"), "{ticket}: {err}");
    }
}

/// An install plays `MAX_SESSIONS_PER_INSTALL` (2 here) at once and its oldest gives way to a new one, so
/// one household — or one leaked URL — cannot hold every slot; `MAX_SESSIONS` still caps the whole box.
#[tokio::test]
async fn an_install_plays_its_share_and_its_oldest_gives_way() {
    let origin = origin().await;
    let state = test_state(&origin, 3, Duration::from_secs(600));
    let full = format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#);
    let mut sids = Vec::new();
    for _ in 0..3 {
        let r = call(&state, "POST", "/remux/session", None, &full).await;
        assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
        sids.push(r.json()["sid"].as_str().unwrap().to_string());
    }
    assert!(state.session(&sids[0]).is_none(), "the install's oldest gave way");
    assert!(state.session(&sids[1]).is_some() && state.session(&sids[2]).is_some());
    // The third slot goes to a browser; then the box is full for anyone else.
    let phone = login(&state, "phone-key").await;
    let r = call(&state, "POST", "/remux/session", Some(&phone), r#"{"imdb":"tt0000001"}"#).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let laptop = login(&state, "laptop-key").await;
    let r = call(&state, "POST", "/remux/session", Some(&laptop), r#"{"imdb":"tt0000001"}"#).await;
    assert_eq!(r.json()["error"], "too_many_sessions");
    state.end_all("test").await;
}

#[tokio::test]
async fn concurrent_starts_count_against_the_install_and_browser_shares() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let body = format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#);
    let (a, b, c) = tokio::join!(
        call(&state, "POST", "/remux/session", None, &body),
        call(&state, "POST", "/remux/session", None, &body),
        call(&state, "POST", "/remux/session", None, &body),
    );
    let statuses = [a.status, b.status, c.status];
    assert_eq!(statuses.iter().filter(|s| **s == StatusCode::CREATED).count(), 2);
    assert_eq!(statuses.iter().filter(|s| **s == StatusCode::TOO_MANY_REQUESTS).count(), 1);
    assert_eq!(state.sessions().len(), 2);
    state.end_all("test").await;

    let cookie = login(&state, "phone-key").await;
    let (a, b) = tokio::join!(
        call(&state, "POST", "/remux/session", Some(&cookie), &body),
        call(&state, "POST", "/remux/session", Some(&cookie), &body),
    );
    assert_eq!([a.status, b.status].iter().filter(|s| **s == StatusCode::CREATED).count(), 1);
    assert_eq!(state.sessions().len(), 1);
    state.end_all("test").await;
    // A failed setup drops its reservation as well, so a correction can start immediately.
    assert_eq!(
        call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt9999999"}"#).await.status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(&state, "POST", "/remux/session", Some(&cookie), &body).await.status,
        StatusCode::CREATED
    );
    state.end_all("test").await;
}

/// A title is tried past the first three releases that won't open. No ffmpeg needed.
#[tokio::test]
async fn the_search_goes_past_three_releases_that_wont_open() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let with = |imdb: &str| format!(r#"{{"imdb":"{imdb}","scout":"{origin}/cfg"}}"#);
    let r = call(&state, "POST", "/remux/session", None, &with("tt0000008")).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(r.json()["release"]["filename"], "h264.mkv", "the fifth release");
    state.end_all("test").await;
}

/// A release whose file is in no container the probe reads is opened once: the next session skips it unopened, and so does the
/// next process, which reads the verdict back from scratch. A release named .m2ts is never opened, and one whose
/// debrid sent an error page in its place is tried again. No ffmpeg needed.
#[tokio::test]
async fn a_release_that_plays_nowhere_is_opened_once() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let body = format!(r#"{{"imdb":"tt0000016","scout":"{origin}/cfg"}}"#);
    for _ in 0..2 {
        let r = call(&state, "POST", "/remux/session", None, &body).await;
        assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
        assert_eq!(r.json()["release"]["filename"], "h264.mkv");
        state.end_all("test").await;
    }
    assert_eq!(UNPLAYABLE_PLAYS.load(Relaxed), 1, "the MPEG-TS file was opened again, or the .m2ts at all");
    assert_eq!(ERROR_PAGE_PLAYS.load(Relaxed), 2, "an error page is the moment's, not the file's");

    let key = "tt0000016/307200/Film.mkv";
    let now = crate::state::unix_now();
    let why = state.unplayable().get(key, now).expect("remembered");
    assert!(why.contains(probe::NEITHER), "{why}");
    let path = state.cfg.scratch_dir.join(crate::state::UNPLAYABLE_FILE);
    for _ in 0..50 {
        if path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let restarted = state_from(Config {
        scratch_dir: state.cfg.scratch_dir.clone(),
        ..test_config(&origin, 4, Duration::ZERO, None)
    });
    restarted.load_unplayable();
    assert_eq!(restarted.unplayable().get(key, now), Some(why));
    assert!(restarted.unplayable().get("tt0000016/307200/Film.WEB.mkv", now).is_none());
}

/// Another audio track of the release playing — a second session naming it — opens from what den-remux
/// remembers of the first: scout's play URL is followed once, and the file isn't probed again.
#[tokio::test]
async fn reopening_a_release_takes_its_link_and_probe_from_the_first_open() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let body = |extra: &str| format!(r#"{{"imdb":"tt0000010","scout":"{origin}/cfg"{extra}}}"#);
    for (extra, track) in [("", 0), (r#","filename":"h264.mkv","audioTrack":1"#, 1)] {
        let r = call(&state, "POST", "/remux/session", None, &body(extra)).await;
        assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
        assert_eq!(r.json()["audioTrack"], track);
    }
    assert_eq!(COUNTED_PLAYS.load(Relaxed), 1, "the second session followed scout's play URL again");
    state.end_all("test").await;
}

#[tokio::test]
async fn stable_probe_metadata_survives_a_state_restart() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let response = call(
        &state,
        "POST",
        "/remux/session",
        None,
        &format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#),
    )
    .await;
    assert_eq!(response.status, StatusCode::CREATED, "{}", response.text());
    let bytes = fixture("h264.mkv");
    let head = &bytes[..bytes.len().min(crate::scout::HEAD_BYTES as usize)];
    let key = crate::state::probe_key(Some(bytes.len() as u64), head).unwrap();
    let path = state.cfg.scratch_dir.join("probe-metadata.json");
    for _ in 0..100 {
        if path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(path.exists(), "probe metadata was not persisted");

    let mut cfg = test_config(&origin, 2, Duration::from_secs(600), None);
    cfg.scratch_dir = state.cfg.scratch_dir.clone();
    let restarted = state_from(cfg);
    restarted.load_probe_cache();
    let restored = restarted.probe(&key).expect("stable probe restored");
    assert_eq!(
        restored.keyframes,
        state.session(response.json()["sid"].as_str().unwrap()).unwrap().info.keyframes
    );
    state.end_all("test").await;
}

fn edge(owner: &str) -> [(&str, &str); 2] {
    [("x-den-edge-secret", EDGE_SECRET), ("x-den-owner", owner)]
}

/// `POST /remux/session` for the scout install at `{origin}/cfg`, with `headers`.
async fn start_with(
    state: &Arc<AppState>,
    origin: &str,
    cookie: Option<&str>,
    headers: &[(&str, &str)],
) -> Reply {
    let body = format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#);
    call_with(state, "POST", "/remux/session", cookie, headers, &body).await
}

/// How many published sessions each owner has, by owner.
fn owned(state: &Arc<AppState>) -> std::collections::BTreeMap<String, usize> {
    let mut by = std::collections::BTreeMap::new();
    for s in state.sessions().values() {
        *by.entry(s.owner.clone()).or_default() += 1;
    }
    by
}

/// A guest's owner is honoured only with the shared secret and a `grant:<8 hex>` name; anything else plays as
/// the install the request names, as if the headers were not there.
#[tokio::test]
async fn a_guest_owner_is_honoured_only_with_the_edge_secret() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let r = start_with(&state, &origin, None, &edge("grant:0a1b2c3d")).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(owned(&state), [("grant:0a1b2c3d".to_string(), 1)].into());
    state.end_all("test").await;

    let ignored = [
        vec![("x-den-owner", "grant:0a1b2c3d")],
        vec![("x-den-edge-secret", "wrong"), ("x-den-owner", "grant:0a1b2c3d")],
        vec![("x-den-edge-secret", EDGE_SECRET)],
        vec![("x-den-edge-secret", EDGE_SECRET), ("x-den-owner", "grant:0A1B2C3D")],
        vec![("x-den-edge-secret", EDGE_SECRET), ("x-den-owner", "grant:0a1b2c3")],
        vec![("x-den-edge-secret", EDGE_SECRET), ("x-den-owner", "install:0a1b2c3d0a1b2c3d")],
    ];
    for headers in ignored {
        let r = start_with(&state, &origin, None, &headers).await;
        assert_eq!(r.status, StatusCode::CREATED, "{headers:?}: {}", r.text());
        let owners = owned(&state);
        assert!(
            owners.keys().all(|o| o.starts_with("install:") && o != "install:0a1b2c3d0a1b2c3d"),
            "{headers:?}: {owners:?}"
        );
        state.end_all("test").await;
    }

    let off =
        state_from(Config { edge_secret: None, ..test_config(&origin, 4, Duration::from_secs(600), None) });
    let r = start_with(&off, &origin, None, &edge("grant:0a1b2c3d")).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert!(owned(&off).keys().all(|o| o.starts_with("install:")), "{:?}", owned(&off));
    off.end_all("test").await;

    let body = format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#);
    let r = call_with(&state, "POST", "/remux/releases", None, &edge("grant:0a1b2c3d"), &body).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
}

/// A one-shot stand-in for den-edge's `/grant/usage`: captures the path, the
/// `x-den-edge-secret` header and the body of the one request it answers, then 204s.
async fn mock_edge_usage() -> (String, tokio::sync::oneshot::Receiver<(String, Option<String>, String)>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let tx = Arc::new(std::sync::Mutex::new(Some(tx)));
    tokio::spawn(async move {
        let Ok((stream, _)) = listener.accept().await else { return };
        let service = hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
            let tx = Arc::clone(&tx);
            async move {
                let secret =
                    req.headers().get("x-den-edge-secret").and_then(|v| v.to_str().ok()).map(String::from);
                let path = req.uri().path().to_string();
                let body = req.into_body().collect().await.map(|c| c.to_bytes()).unwrap_or_default();
                if let Some(tx) = tx.lock().unwrap().take() {
                    let _ = tx.send((path, secret, String::from_utf8_lossy(&body).into_owned()));
                }
                Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())))
            }
        });
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
            .await;
    });
    (format!("http://{addr}"), rx)
}

/// den-remux's smallest piece for the host's "your guests" counts: a grant's session, ending, names only itself
/// and how long it played — never a title, a release or an address. The secret is the one the two already share.
#[tokio::test]
async fn a_guests_session_reports_only_the_grant_and_the_seconds() {
    let (edge_url, rx) = mock_edge_usage().await;
    let state = state_from(Config {
        edge_report_url: Some(edge_url),
        ..test_config("http://127.0.0.1:1", 2, Duration::from_secs(600), None)
    });
    crate::session::report_usage(&state, "0a1b2c3d", 42);
    let (path, secret, body) = tokio::time::timeout(Duration::from_secs(2), rx).await.unwrap().unwrap();
    assert_eq!(path, "/grant/usage");
    assert_eq!(secret.as_deref(), Some(EDGE_SECRET));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({ "gid": "0a1b2c3d", "seconds": 42 })
    );
}

/// Nothing is sent for a session that played no time, nor when the box isn't told where den-edge is: a lost
/// report must never be the reason a session fails to end.
#[tokio::test]
async fn a_guests_session_report_is_skipped_without_a_url_or_without_any_time_played() {
    let (edge_url, rx) = mock_edge_usage().await;
    let no_time = state_from(Config {
        edge_report_url: Some(edge_url),
        ..test_config("http://127.0.0.1:1", 2, Duration::from_secs(600), None)
    });
    crate::session::report_usage(&no_time, "0a1b2c3d", 0);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), rx).await.is_err(),
        "zero seconds: nothing sent"
    );

    let (_unused, rx2) = mock_edge_usage().await;
    let no_url = state_from(Config {
        edge_report_url: None,
        ..test_config("http://127.0.0.1:1", 2, Duration::from_secs(600), None)
    });
    crate::session::report_usage(&no_url, "0a1b2c3d", 42);
    assert!(tokio::time::timeout(Duration::from_millis(200), rx2).await.is_err(), "no URL: nothing sent");
}

/// A grant plays `GUEST_MAX_SESSIONS` at once and its oldest gives way; that never touches a host's sessions,
/// and a host starting more never touches a grant's.
#[tokio::test]
async fn a_guest_has_its_own_cap_and_never_evicts_a_host() {
    let origin = origin().await;
    let state = test_state(&origin, 10, Duration::from_secs(600));
    let phone = login(&state, "phone-key").await;
    let host = start_with(&state, &origin, Some(&phone), &[]).await;
    assert_eq!(host.status, StatusCode::CREATED, "{}", host.text());
    let host_sid = host.json()["sid"].as_str().unwrap().to_string();

    let mut guest_sids = Vec::new();
    for _ in 0..3 {
        let r = start_with(&state, &origin, None, &edge("grant:0a1b2c3d")).await;
        assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
        guest_sids.push(r.json()["sid"].as_str().unwrap().to_string());
    }
    assert!(state.session(&guest_sids[0]).is_none(), "the grant's oldest gave way");
    assert!(state.session(&guest_sids[1]).is_some() && state.session(&guest_sids[2]).is_some());
    assert!(state.session(&host_sid).is_some(), "a guest evicted a host");

    // The host's own limits move without the grant: its browser replaces its own session, its installs fill theirs.
    for _ in 0..3 {
        let r = start_with(&state, &origin, Some(&phone), &[]).await;
        assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    }
    for _ in 0..3 {
        let r = start_with(&state, &origin, None, &[]).await;
        assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    }
    assert!(guest_sids[1..].iter().all(|s| state.session(s).is_some()), "a host evicted a guest");
    let owners = owned(&state);
    assert_eq!(owners["grant:0a1b2c3d"], 2);
    assert_eq!(owners.iter().filter(|(o, _)| o.starts_with("install:")).map(|(_, n)| n).sum::<usize>(), 2);

    // Another grant has a cap of its own.
    for _ in 0..2 {
        let r = start_with(&state, &origin, None, &edge("grant:deadbeef")).await;
        assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    }
    assert_eq!(owned(&state)["grant:0a1b2c3d"], 2);
    assert_eq!(owned(&state)["grant:deadbeef"], 2);
    state.end_all("test").await;
}

/// A guest is converted for as a host is. Logical sessions do not reserve the GPU: the active producers queue only
/// when media is requested, so idle guest and host sessions can coexist without consuming a process slot.
#[tokio::test]
async fn a_guest_is_converted_for_when_the_slot_is_free() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    state.transcode_ok.store(true, Relaxed);
    let body = format!(r#"{{"imdb":"tt0000002","scout":"{origin}/cfg","videoCodecs":["h264"]}}"#);
    let r = call_with(&state, "POST", "/remux/session", None, &edge("grant:0a1b2c3d"), &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let guest = r.json();
    assert_eq!(guest["video"]["transcoded"], true);
    assert_eq!(state.transcodes.load(Relaxed), 0, "creating a session starts no producer");
    let master = call(&state, "GET", guest["playlist"].as_str().unwrap(), None, "").await;
    assert_eq!(master.status, StatusCode::OK);
    assert!(master.text().contains("CODECS=\"avc1.640029,"), "{}", master.text());

    // Another logical transcode is admitted; the GPU limit is enforced only while its producer runs.
    let r = call(&state, "POST", "/remux/session", None, &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(r.json()["video"]["transcoded"], true);
    assert_eq!(state.transcodes.load(Relaxed), 0);
    state.end_session(guest["sid"].as_str().unwrap(), "test").await;
    let r = call_with(&state, "POST", "/remux/session", None, &edge("grant:deadbeef"), &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    state.end_all("test").await;
}

/// `/remux/admin/kill` ends one grant's sessions as a DELETE does and no one else's.
#[tokio::test]
async fn kill_ends_the_sessions_of_one_grant_only() {
    let origin = origin().await;
    let state = test_state(&origin, 6, Duration::from_secs(600));
    let phone = login(&state, "phone-key").await;
    let mut sids = Vec::new();
    for (cookie, owner) in [
        (None, "grant:0a1b2c3d"),
        (None, "grant:0a1b2c3d"),
        (None, "grant:deadbeef"),
        (Some(phone.as_str()), ""),
    ] {
        let headers = if owner.is_empty() { Vec::new() } else { edge(owner).to_vec() };
        let r = start_with(&state, &origin, cookie, &headers).await;
        assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
        sids.push((
            r.json()["sid"].as_str().unwrap().to_string(),
            r.json()["playlist"].as_str().unwrap().to_string(),
        ));
    }
    let scratch = |sid: &str| state.cfg.scratch_dir.join(format!("s-{sid}"));
    assert!(sids.iter().all(|(sid, _)| scratch(sid).exists()));

    let kill = |owner: &str| {
        let body = format!(r#"{{"owner":"{owner}"}}"#);
        let state = state.clone();
        async move {
            call_with(&state, "POST", "/remux/admin/kill", None, &[("x-den-edge-secret", EDGE_SECRET)], &body)
                .await
        }
    };
    let r = kill("grant:0a1b2c3d").await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json(), serde_json::json!({"ended": 2}));
    for (sid, playlist) in &sids[..2] {
        assert!(state.session(sid).is_none() && !scratch(sid).exists(), "scratch left behind");
        assert_eq!(call(&state, "GET", playlist, None, "").await.status, StatusCode::GONE);
    }
    for (sid, _) in &sids[2..] {
        assert!(state.session(sid).is_some() && scratch(sid).exists(), "another owner's session was ended");
    }
    assert_eq!(kill("grant:0a1b2c3d").await.json(), serde_json::json!({"ended": 0}));
    // Only a grant's owner can be named: never a host's browser or install.
    assert_eq!(kill("install:0a1b2c3d0a1b2c3d").await.status, StatusCode::BAD_REQUEST);
    assert_eq!(state.sessions().len(), 2);
    state.end_all("test").await;
}

/// Without the secret — wrong, missing, or the feature off — the admin route answers exactly as a route that
/// does not exist, CORS and allow headers included.
#[tokio::test]
async fn kill_without_the_secret_looks_like_an_unknown_route() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let off =
        state_from(Config { edge_secret: None, ..test_config(&origin, 2, Duration::from_secs(600), None) });
    let body = r#"{"owner":"grant:0a1b2c3d"}"#;
    let unknown = call(&state, "POST", "/remux/admin/nothing", None, body).await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    for (label, st, method, headers) in [
        ("wrong", &state, "POST", vec![("x-den-edge-secret", "wrong")]),
        ("empty", &state, "POST", vec![("x-den-edge-secret", "")]),
        ("missing", &state, "POST", vec![]),
        ("get with the secret", &state, "GET", vec![("x-den-edge-secret", EDGE_SECRET)]),
        ("feature off", &off, "POST", vec![("x-den-edge-secret", EDGE_SECRET)]),
        ("feature off, empty", &off, "POST", vec![("x-den-edge-secret", "")]),
        ("with an origin", &state, "POST", vec![("origin", "https://d.example")]),
    ] {
        let r = call_with(st, method, "/remux/admin/kill", None, &headers, body).await;
        assert_eq!(r.status, unknown.status, "{label}");
        assert_eq!(r.headers, unknown.headers, "{label}");
        assert_eq!(r.body, unknown.body, "{label}");
    }
    assert!(!unknown.headers.keys().any(|k| k.as_str().starts_with("access-control") || k == "allow"));
}

#[tokio::test]
async fn cancelling_a_reservation_gives_back_both_limits() {
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    let first = state.reserve("phone", 1, None).await.unwrap();
    // Nothing of "phone"'s own is live to evict yet — its first reservation hasn't opened — so this is a
    // different refusal from the server genuinely having no room, told apart in the API error too.
    assert_eq!(state.reserve("phone", 1, None).await.err(), Some(Refused::StartingAlready));
    let second = state.reserve("laptop", 1, None).await.unwrap();
    assert_eq!(state.reserve("other", 1, None).await.err(), Some(Refused::Full));
    drop(first);
    let replacement = state.reserve("phone", 1, None).await.unwrap();
    drop((second, replacement));
    assert!(state.reserve("other", 1, None).await.is_ok());
}

#[tokio::test]
async fn producer_slots_queue_fifo_and_cancel_cleanly() {
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    let first = state.acquire_producer(false).await.unwrap();
    let second = state.acquire_producer(false).await.unwrap();
    assert_eq!(state.active_producers.load(Relaxed), 2);

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let queue = |number, state: Arc<AppState>, tx: tokio::sync::mpsc::UnboundedSender<_>| {
        tokio::spawn(async move {
            let permit = state.acquire_producer(false).await.unwrap();
            tx.send((number, permit)).unwrap();
        })
    };
    let third = queue(3, state.clone(), tx.clone());
    while state.producer_waiters.load(Relaxed) != 1 {
        tokio::task::yield_now().await;
    }
    let fourth = queue(4, state.clone(), tx);
    while state.producer_waiters.load(Relaxed) != 2 {
        tokio::task::yield_now().await;
    }
    drop(first);
    let (number, third_permit) = rx.recv().await.unwrap();
    assert_eq!(number, 3, "the oldest waiter resumed first");
    drop(third_permit);
    let (number, fourth_permit) = rx.recv().await.unwrap();
    assert_eq!(number, 4);
    drop((second, fourth_permit));
    third.await.unwrap();
    fourth.await.unwrap();
    assert_eq!(state.active_producers.load(Relaxed), 0);
    assert_eq!(state.producer_waiters.load(Relaxed), 0);

    state.transcode_ok.store(true, Relaxed);
    let gpu = state.acquire_producer(true).await.unwrap();
    let waiting_state = state.clone();
    let waiting = tokio::spawn(async move { waiting_state.acquire_producer(true).await });
    while state.producer_waiters.load(Relaxed) != 1 {
        tokio::task::yield_now().await;
    }
    let copy = tokio::time::timeout(Duration::from_millis(100), state.acquire_producer(false))
        .await
        .expect("a GPU waiter must not leave a copy slot idle")
        .unwrap();
    assert_eq!(state.active_producers.load(Relaxed), 2);
    drop(copy);
    waiting.abort();
    match waiting.await {
        Err(error) => assert!(error.is_cancelled()),
        Ok(_) => panic!("cancelled producer waiter completed"),
    }
    while state.producer_waiters.load(Relaxed) != 0 {
        tokio::task::yield_now().await;
    }
    drop(gpu);
    assert_eq!(state.active_producers.load(Relaxed), 0);
    assert_eq!(state.transcodes.load(Relaxed), 0);
}

#[tokio::test]
async fn eight_logical_sessions_start_no_producers() {
    let origin = origin().await;
    let state = test_state(&origin, 8, Duration::from_secs(600));
    for n in 0..8 {
        let owner = format!("grant:{n:08x}");
        let response = call_with(
            &state,
            "POST",
            "/remux/session",
            None,
            &edge(&owner),
            &format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#),
        )
        .await;
        assert_eq!(response.status, StatusCode::CREATED, "{}", response.text());
    }
    assert_eq!(state.sessions().len(), 8);
    assert_eq!(state.active_producers.load(Relaxed), 0);
    state.end_all("test").await;
}

#[tokio::test]
async fn ending_a_session_while_it_waits_cannot_start_a_producer() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let held_a = state.acquire_producer(false).await.unwrap();
    let held_b = state.acquire_producer(false).await.unwrap();
    let created = call(
        &state,
        "POST",
        "/remux/session",
        None,
        &format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.text());
    let sid = created.json()["sid"].as_str().unwrap().to_string();
    let segment = created.json()["playlist"].as_str().unwrap().replace("master.m3u8", "seg0.m4s");
    let requesting = {
        let state = state.clone();
        tokio::spawn(async move { call(&state, "GET", &segment, None, "").await })
    };
    while state.producer_waiters.load(Relaxed) != 1 {
        tokio::task::yield_now().await;
    }
    state.end_session(&sid, "test").await;
    drop(held_a);
    assert_eq!(requesting.await.unwrap().status, StatusCode::GONE);
    assert_eq!(state.jobs_started.load(Relaxed), 0);
    drop(held_b);
    assert_eq!(state.active_producers.load(Relaxed), 0);
}

#[tokio::test]
async fn an_explicit_release_survives_the_players_codec_preference() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    state.transcode_ok.store(true, Relaxed); // creation records the decision; it does not reserve the GPU
    let body = format!(
        r#"{{"imdb":"tt0000005","scout":"{origin}/cfg","filename":"hevc.mkv","audioTrack":0,"videoCodecs":["h264"]}}"#
    );
    let response = call(&state, "POST", "/remux/session", None, &body).await;
    assert_eq!(response.status, StatusCode::CREATED, "{}", response.text());
    assert_eq!(response.json()["release"]["filename"], "hevc.mkv");
    assert_eq!(response.json()["video"]["transcoded"], true);
    state.end_all("test").await;
    let body = format!(r#"{{"imdb":"tt0000005","scout":"{origin}/cfg","videoCodecs":["h264"]}}"#);
    let response = call(&state, "POST", "/remux/session", None, &body).await;
    assert_eq!(response.status, StatusCode::CREATED, "{}", response.text());
    assert_eq!(response.json()["release"]["filename"], "h264.mkv");
    assert_eq!(response.json()["video"]["transcoded"], false);
    state.end_all("test").await;
}

#[tokio::test]
async fn a_cross_origin_login_admits_sessions_without_cookies() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let login_request = Request::builder()
        .method("POST")
        .uri("/remux/login")
        .header("origin", "https://d.example")
        .body(Full::new(Bytes::from_static(br#"{"key":"phone-key"}"#)))
        .unwrap();
    let response = crate::handle_request(state.clone(), login_request).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(response.headers()["access-control-expose-headers"], crate::auth::BROWSER_TOKEN_HEADER);
    assert!(response.headers()["set-cookie"].to_str().unwrap().contains("HttpOnly"));
    let token = response.headers()[crate::auth::BROWSER_TOKEN_HEADER].to_str().unwrap();
    let body = format!(r#"{{"imdb":"tt0000001","scout":"{origin}/{SCOPED}"}}"#);
    for path in ["/remux/releases", "/remux/session"] {
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("origin", "https://d.example")
            .header("authorization", format!("Bearer {token}"))
            .body(Full::new(Bytes::from(body.clone())))
            .unwrap();
        let response = crate::handle_request(state.clone(), request).await;
        assert!(response.status().is_success(), "{path}: {}", response.status());
        assert_eq!(response.headers()["access-control-allow-origin"], "https://d.example");
    }
    let request = Request::builder()
        .method("POST")
        .uri("/remux/session")
        .header("authorization", "Bearer invalid")
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    assert_eq!(crate::handle_request(state.clone(), request).await.status(), StatusCode::UNAUTHORIZED);
    state.end_all("test").await;
}

/// The web app on its public name plays from this service's tailnet address, so it logs in and starts sessions
/// cross-origin: those two routes answer its CORS, and no other origin's.
#[tokio::test]
async fn the_web_app_on_another_origin_may_start_sessions() {
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    let send = |method: &str, origin: &str| {
        let req = Request::builder()
            .method(method)
            .uri("/remux/session")
            .header("origin", origin)
            .header("access-control-request-method", "POST")
            .body(Full::new(Bytes::new()))
            .unwrap();
        crate::handle_request(state.clone(), req)
    };
    let preflight = send("OPTIONS", "https://d.example").await;
    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    assert_eq!(preflight.headers()["access-control-allow-origin"], "https://d.example");
    assert_eq!(preflight.headers()["access-control-allow-headers"], "content-type, authorization");
    let elsewhere = send("OPTIONS", "https://elsewhere.example").await;
    assert!(elsewhere.headers().get("access-control-allow-origin").is_none());
    // The answer itself is readable too — here a refusal of the empty body.
    let post = send("POST", "https://d.example").await;
    assert_eq!(post.status(), StatusCode::BAD_REQUEST);
    assert_eq!(post.headers()["access-control-allow-origin"], "https://d.example");
    // Its health under the mount path, which the web app probes to find this service (den-spec routes-v1).
    let health = crate::handle_request(
        state.clone(),
        Request::builder()
            .uri("/remux/health")
            .header("origin", "https://d.example")
            .body(Full::new(Bytes::new()))
            .unwrap(),
    )
    .await;
    assert_eq!(health.status(), StatusCode::OK);
    assert_eq!(health.headers()["access-control-allow-origin"], "https://d.example");
}

#[tokio::test]
async fn a_visitor_gets_a_few_starts_a_minute() {
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    let ip = Some("100.64.0.7".parse().unwrap());
    for _ in 0..crate::state::STARTS_PER_MINUTE {
        assert!(state.admit(ip));
    }
    assert!(!state.admit(ip));
    assert!(state.admit(Some("100.64.0.8".parse().unwrap())), "another visitor has their own");
    assert!(state.admit(None), "no address, no limit: only a test's request comes without one");
}

/// Through a trusted proxy the visitor is the last address it forwarded; anyone else is their own address.
#[tokio::test]
async fn the_visitor_is_the_address_a_trusted_proxy_saw() {
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    let parts = |peer: &str, forwarded: Option<&str>| {
        let mut b = Request::builder().extension(crate::Peer(peer.parse().unwrap()));
        if let Some(f) = forwarded {
            b = b.header("x-forwarded-for", f);
        }
        b.body(()).unwrap().into_parts().0
    };
    let ip = |s: &str| Some(s.parse().unwrap());
    let visitor = |p| crate::visitor(&state, &p);
    assert_eq!(visitor(parts("192.0.2.2", Some("100.64.0.7"))), ip("100.64.0.7"));
    assert_eq!(visitor(parts("192.0.2.2", Some("6.6.6.6, 100.64.0.7"))), ip("100.64.0.7"), "the last hop");
    assert_eq!(visitor(parts("192.0.2.2", None)), ip("192.0.2.2"));
    assert_eq!(visitor(parts("192.0.2.50", Some("100.64.0.7"))), ip("192.0.2.50"), "not a proxy");
    assert_eq!(crate::visitor(&state, &Request::builder().body(()).unwrap().into_parts().0), None);
}

/// The fixture carries English then Swedish: a preference picks the track, `audioTrack` overrides it,
/// and an index past the release's tracks is refused. Creating a session starts no ffmpeg.
#[tokio::test]
async fn the_audio_track_follows_the_browsers_languages() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let create = |extra: &str| format!(r#"{{"imdb":"tt0000001"{extra}}}"#);
    for (extra, want) in [
        ("", 0),
        (r#","audio":["sv-SE","en"]"#, 1),
        (r#","audio":["fi","en"]"#, 0),
        (r#","audioTrack":1"#, 1),
    ] {
        let r = call(&state, "POST", "/remux/session", Some(&cookie), &create(extra)).await;
        assert_eq!(r.status, StatusCode::CREATED, "{extra}: {}", r.text());
        let j = r.json();
        assert_eq!(j["audioTrack"], want, "{extra}");
        assert_eq!(j["audioTracks"][1]["language"], "swe");
    }
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &create(r#","audioTrack":2"#)).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert_eq!(r.json()["error"], "bad_audio_track");
    state.end_all("test").await;
}

/// A resume names its point: the media playlist starts a native player there, and the session's first job heads
/// for the segment it plays (h264.mkv's 13 → 19.5 for 14.5, less the slack of a second). Past the end, or
/// without `startAt`, it starts from zero; a negative point is refused. Creating a session starts no ffmpeg.
#[tokio::test]
async fn a_resume_starts_where_the_player_does() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let cases = [(Some(14.5), Some("14.500"), 2), (Some(90.0), None, 0), (None, None, 0)];
    for (start, offset, segment) in cases {
        let extra = start.map(|s| format!(r#","startAt":{s}"#)).unwrap_or_default();
        let body = format!(r#"{{"imdb":"tt0000001"{extra}}}"#);
        let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
        assert_eq!(r.status, StatusCode::CREATED, "{extra}: {}", r.text());
        let j = r.json();
        let base = j["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
        let media = call(&state, "GET", &format!("{base}media.m3u8"), None, "").await.text();
        let named = offset.map(|o| format!("#EXT-X-START:TIME-OFFSET={o},PRECISE=YES\n"));
        match named {
            Some(tag) => assert!(media.contains(&tag), "{media}"),
            None => assert!(!media.contains("EXT-X-START"), "{extra}: {media}"),
        }
        assert_eq!(state.session(j["sid"].as_str().unwrap()).unwrap().wanted(), segment, "{extra}");
    }
    let negative = r#"{"imdb":"tt0000001","startAt":-3}"#;
    let r = call(&state, "POST", "/remux/session", Some(&cookie), negative).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    state.end_all("test").await;
}

/// Safari and Apple's other native players give up on an init.mp4 that takes more than about five seconds, so a
/// native player's session is answered only once its init is written; hls.js's is answered at once, with no ffmpeg.
#[tokio::test]
#[ignore]
async fn a_native_players_session_answers_with_its_init_ready() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let before = state.jobs_started.load(Relaxed);
    let r =
        call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000001","player":"hls.js"}"#)
            .await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(state.jobs_started.load(Relaxed), before, "hls.js waits for init.mp4 itself");
    assert!(!state.session(r.json()["sid"].as_str().unwrap()).unwrap().init_ready());

    let r =
        call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000001","player":"native"}"#)
            .await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    assert!(
        state.session(j["sid"].as_str().unwrap()).unwrap().init_ready(),
        "the init is written before the answer"
    );
    let base = j["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    let started = std::time::Instant::now();
    let init = call(&state, "GET", &format!("{base}init.mp4"), None, "").await;
    assert_eq!(init.status, StatusCode::OK);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "served from what was prepared: {:?}",
        started.elapsed()
    );
    state.end_all("test").await;
}

/// A player that plays Dolby audio in fMP4 HLS gets an E-AC-3 (hevc.mkv) or AC-3 (h264.mkv's first track) track
/// copied, named in the master with an audio rendition giving its channels. Another track, or a player that
/// doesn't say so, gets AAC stereo. Creating a session starts no ffmpeg.
#[tokio::test]
async fn dolby_audio_is_copied_for_a_player_that_plays_it() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let apple = r#""playable":{"h264":51,"hevcMain":153,"hevcMain10":153,"eac3":true}"#;
    let cases = [
        (format!(r#"{{"imdb":"tt0000002",{apple}}}"#), "ec-3"),
        (format!(r#"{{"imdb":"tt0000001",{apple}}}"#), "ac-3"),
        (format!(r#"{{"imdb":"tt0000001","audioTrack":1,{apple}}}"#), "mp4a.40.2"),
        (r#"{"imdb":"tt0000002","playable":{"hevcMain":153}}"#.to_string(), "mp4a.40.2"),
    ];
    for (body, audio) in cases {
        let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
        assert_eq!(r.status, StatusCode::CREATED, "{body}: {}", r.text());
        let master = call(&state, "GET", r.json()["playlist"].as_str().unwrap(), None, "").await.text();
        assert!(master.contains(&format!(",{audio}\"")), "{body}: {master}");
        let named = master.contains("TYPE=AUDIO") && master.contains("CHANNELS=\"2\"");
        assert_eq!(named, audio != "mp4a.40.2", "{body}: {master}");
    }
    state.end_all("test").await;
}

/// Converted audio stays 5.1 for a player that plays multichannel AAC, from surround.mkv's 5.1 track and its 7.1 one.
/// A player that doesn't say so gets stereo, as does a mono track (h264.mkv's second); a copied Dolby track keeps its
/// own channels. The answer names what the session carries beside each track's own. Creating a session starts no ffmpeg.
#[tokio::test]
async fn converted_audio_stays_5_1_for_a_player_that_plays_it() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let chrome = r#""playable":{"h264":51,"aacMultichannel":true}"#;
    let apple = r#""playable":{"h264":51,"hevcMain":153,"eac3":true,"aacMultichannel":true}"#;
    let cases = [
        (format!(r#"{{"imdb":"tt0000013",{chrome}}}"#), 6, 6),
        (format!(r#"{{"imdb":"tt0000013","audioTrack":1,{chrome}}}"#), 8, 6),
        (r#"{"imdb":"tt0000013","playable":{"h264":51}}"#.to_string(), 6, 2),
        (format!(r#"{{"imdb":"tt0000001","audioTrack":1,{chrome}}}"#), 1, 2),
        (format!(r#"{{"imdb":"tt0000002",{apple}}}"#), 2, 2),
    ];
    for (body, source, carried) in cases {
        let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
        assert_eq!(r.status, StatusCode::CREATED, "{body}: {}", r.text());
        let j = r.json();
        let track = j["audioTrack"].as_u64().unwrap() as usize;
        assert_eq!(j["audioTracks"][track]["channels"], source, "{body}");
        assert_eq!(j["audioChannels"], carried, "{body}");
        let master = call(&state, "GET", j["playlist"].as_str().unwrap(), None, "").await.text();
        assert_eq!(master.contains("CHANNELS=\"6\""), carried == 6, "{body}: {master}");
    }
    state.end_all("test").await;
}

/// Subtitle renditions: named in the master, one WebVTT segment each, fetched from den-subtitles with the
/// release's hash; a language whose subtitle is on another origin serves an empty document, and an install
/// off `SUBTITLE_ORIGINS` is refused up front.
#[tokio::test]
async fn subtitles_are_webvtt_renditions_from_den_subtitles() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let body = format!(
        r#"{{"imdb":"tt0000001","subtitles":"{origin}/subs","subtitleLanguages":["en-GB","fi","en"]}}"#
    );
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    assert_eq!(
        subtitle_labels(&j),
        serde_json::json!([
            {"language": "en", "name": "English · OpenSubtitles"},
            {"language": "fi", "name": "Finnish · OpenSubtitles"}
        ])
    );
    let base = j["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();

    let master = call(&state, "GET", &format!("{base}master.m3u8"), None, "").await.text();
    assert!(master.contains("LANGUAGE=\"fi\"") && master.contains("SUBTITLES=\"subs\""), "{master}");
    assert!(master.contains("LANGUAGE=\"en\",DEFAULT=NO,AUTOSELECT=YES"), "the first preference: {master}");
    let pl = call(&state, "GET", &format!("{base}sub0.m3u8"), None, "").await;
    assert_eq!(pl.status, StatusCode::OK);
    assert!(pl.text().contains("sub0.vtt"), "{}", pl.text());
    let en = call(&state, "GET", &format!("{base}sub0.vtt"), None, "").await;
    assert_eq!(en.headers["content-type"], "text/vtt; charset=utf-8");
    assert_eq!(en.headers["access-control-allow-origin"], "*");
    assert!(en.text().contains("X-TIMESTAMP-MAP=MPEGTS:0") && en.text().contains("Hello"), "{}", en.text());
    // Fixed for the session, so kept for as long as it lives and no longer.
    let expires = j["expiresAt"].as_u64().unwrap();
    for file in ["master.m3u8", "media.m3u8", "sub0.m3u8", "sub0.vtt"] {
        let r = call(&state, "GET", &format!("{base}{file}"), None, "").await;
        assert_kept_for_session(&r, expires, file);
    }
    let fi = call(&state, "GET", &format!("{base}sub1.vtt"), None, "").await;
    assert_eq!(fi.text(), crate::subs::EMPTY, "the Finnish subtitle is on a refused origin");
    assert_eq!(fi.headers["cache-control"], "no-store", "an empty subtitle is not kept");
    assert_eq!(call(&state, "GET", &format!("{base}sub2.vtt"), None, "").await.status, StatusCode::NOT_FOUND);
    state.end_all("test").await;

    let off = r#"{"imdb":"tt0000001","subtitles":"http://169.254.169.254/subs","subtitleLanguages":["en"]}"#;
    let r = call(&state, "POST", "/remux/session", Some(&cookie), off).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert_eq!(r.json()["error"], "bad_subtitles");
}

/// `Cache-Control: private, max-age=<n>` with n the session's remaining life.
fn assert_kept_for_session(r: &Reply, expires: u64, what: &str) {
    assert_eq!(r.status, StatusCode::OK, "{what}: {}", r.text());
    let cc = r.headers["cache-control"].to_str().unwrap();
    let age: u64 = cc
        .strip_prefix("private, max-age=")
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("{what}: {cc}"));
    let left = expires - crate::state::unix_now();
    assert!(age > 0 && age <= left + 1 && age + 2 >= left, "{what}: {cc}, the session has {left}s left");
}

/// A den-subtitles list or subtitle that fails is asked for again on the player's next request, and served empty
/// and unkept meanwhile; once found, the subtitle is kept for the session and not fetched again. The session's
/// own pre-creation list check (whether to promise the `en` rendition at all) succeeds — see the `flaky` fixture
/// — so this exercises only the lazy, per-rendition retry a played subtitle makes on its own.
#[tokio::test]
async fn a_subtitle_that_failed_once_is_tried_again() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let body = format!(r#"{{"imdb":"tt0000001","subtitles":"{origin}/flaky","subtitleLanguages":["en"]}}"#);
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    let vtt = format!("{}sub0.vtt", j["playlist"].as_str().unwrap().trim_end_matches("master.m3u8"));
    for why in ["the list failed", "the subtitle failed"] {
        let r = call(&state, "GET", &vtt, None, "").await;
        assert_eq!(r.text(), crate::subs::EMPTY, "{why}");
        assert_eq!(r.headers["cache-control"], "no-store", "{why}");
    }
    let found = call(&state, "GET", &vtt, None, "").await;
    assert!(found.text().contains("Hello"), "{}", found.text());
    assert_kept_for_session(&found, j["expiresAt"].as_u64().unwrap(), "sub0.vtt");
    assert!(call(&state, "GET", &vtt, None, "").await.text().contains("Hello"));
    // 3 list calls: `create`'s own pre-session check (succeeds), the lazy fetch's first try (fails), its
    // retry (succeeds). 2 subtitle calls: the first try (fails), the retry (succeeds).
    assert_eq!((FLAKY_LISTS.load(Relaxed), FLAKY_SUBTITLES.load(Relaxed)), (3, 2), "kept once found");
    state.end_all("test").await;
}

/// The exact case that lost Outpost S1E3's English subtitles: every candidate den-subtitles lists for
/// a language is a real but too-sparse-for-its-span track (a dubbed release's captions), refused on a
/// plain request and served only for the caller's own last-resort flag. Before this fix, den-remux
/// never asked again with `sparse=1`, so the rendition stayed an empty document forever — not merely
/// on a first try, the way a transient failure does. The fixture also includes a genuinely dead file
/// (always 502, with or without the flag) ranked ahead of the sparse one, so this also proves the
/// fallback pass moves past a candidate that still refuses rather than stopping at the first one.
#[tokio::test]
async fn an_all_sparse_language_is_served_by_the_last_resort_retry() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let body = format!(r#"{{"imdb":"tt0000001","subtitles":"{origin}/sparse","subtitleLanguages":["en"]}}"#);
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    let vtt = format!("{}sub0.vtt", j["playlist"].as_str().unwrap().trim_end_matches("master.m3u8"));
    let resp = call(&state, "GET", &vtt, None, "").await;
    assert!(
        resp.text().contains("Sparse but real"),
        "the last-resort retry must serve the sparse candidate rather than an empty document: {}",
        resp.text()
    );
    assert_kept_for_session(&resp, j["expiresAt"].as_u64().unwrap(), "sub0.vtt");
    // And once found, it is not fetched again.
    assert!(call(&state, "GET", &vtt, None, "").await.text().contains("Sparse but real"));
    state.end_all("test").await;
}

/// A release that carries its own text subtitles offers them: a language den-subtitles has nothing in is the
/// release's track, cut per video segment, and so is English — the release's own English track wins its tie with
/// den-subtitles' (the session's audio is English too, but den's listed file is a plain, unflagged one, so there
/// is no forced/foreign-parts reason to prefer it; own costs no download and is already in sync). Swedish's only
/// own track is forced, and the session's audio is not a Swedish dub, so it is no rendition at all: offered plain
/// it would caption only the foreign-language parts of an all-English film, reading as "barely any subtitles".
#[tokio::test]
async fn a_release_offers_its_own_subtitles_where_den_subtitles_has_none() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let body =
        format!(r#"{{"imdb":"tt0000015","subtitles":"{origin}/subs","subtitleLanguages":["en","fi"]}}"#);
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    assert_eq!(j["release"]["filename"], "subs.mkv");
    assert_eq!(
        subtitle_labels(&j),
        serde_json::json!([
            {"language": "en", "name": "English (in file)"},
            {"language": "fi", "name": "Finnish (in file)"}
        ]),
        "the forced Swedish track is no rendition outside a Swedish dub context"
    );
    let base = j["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    let master = call(&state, "GET", &format!("{base}master.m3u8"), None, "").await.text();
    assert!(master.contains("URI=\"sub0.m3u8\"") && master.contains("URI=\"sub1.m3u8\""), "{master}");
    assert!(!master.contains("URI=\"sub2.m3u8\""), "{master}");
    let en = call(&state, "GET", &format!("{base}sub0.m3u8"), None, "").await;
    assert_kept_for_session(&en, j["expiresAt"].as_u64().unwrap(), "sub0.m3u8");
    let media = call(&state, "GET", &format!("{base}media.m3u8"), None, "").await.text();
    let en = en.text();
    for i in 0..extinfs(&media).len() {
        assert!(en.contains(&format!("\nsub0_{i}.vtt\n")), "the own track wins its tie with den: {en}");
    }
    assert!(!en.contains("sub0.vtt"), "{en}");
    let fi = call(&state, "GET", &format!("{base}sub1.m3u8"), None, "").await;
    assert_kept_for_session(&fi, j["expiresAt"].as_u64().unwrap(), "sub1.m3u8");
    let fi = fi.text();
    for i in 0..extinfs(&media).len() {
        assert!(fi.contains(&format!("\nsub1_{i}.vtt\n")), "a segment for video segment {i}: {fi}");
    }
    assert!(!fi.contains("sub1.vtt"), "{fi}");
    state.end_all("test").await;

    // Nothing asked for, nothing to ask of: the release's own languages, in its order.
    let r = call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000015"}"#).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(
        subtitle_labels(&r.json()),
        serde_json::json!([
            {"language": "en", "name": "English (in file)"},
            {"language": "fi", "name": "Finnish (in file)"}
        ])
    );
    let base = r.json()["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    let en = call(&state, "GET", &format!("{base}sub0.m3u8"), None, "").await.text();
    assert!(en.contains("\nsub0_0.vtt\n"), "{en}");
    // No den-subtitles behind it: the whole-film document is empty, as any language's with nothing to offer.
    assert_eq!(call(&state, "GET", &format!("{base}sub0.vtt"), None, "").await.text(), crate::subs::EMPTY);
    // A segment past the playlist's, and a rendition past the last, are not there.
    let past = extinfs(&call(&state, "GET", &format!("{base}media.m3u8"), None, "").await.text()).len();
    assert_eq!(
        call(&state, "GET", &format!("{base}sub0_{past}.vtt"), None, "").await.status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(&state, "GET", &format!("{base}sub2_0.vtt"), None, "").await.status,
        StatusCode::NOT_FOUND
    );
    state.end_all("test").await;

    // A release with no text tracks, and a player that names none: no renditions, as before.
    let r = call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000001"}"#).await;
    assert_eq!(subtitle_labels(&r.json()), serde_json::json!([]));
    state.end_all("test").await;
}

/// Concurrent embedded subtitle window requests and supervisor wakeups must never deadlock.
#[tokio::test]
async fn concurrent_embedded_subtitle_windows_never_deadlock_with_supervisor() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let r = call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000015"}"#).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    let base = j["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    let session = state.sessions().values().next().cloned().expect("session");
    let track = session.renditions[0].own.expect("embedded track");
    let vtt = session.dir.join("seeded.vtt");
    std::fs::write(&vtt, "WEBVTT\n\n00:00:00.500 --> 00:00:02.000\nHello concurrent\n").unwrap();
    session.seed_own_cues_for_test(0, track, &vtt, 0.0, 60.0);

    tokio::time::timeout(Duration::from_secs(5), async {
        let mut tasks = Vec::new();
        for _ in 0..4 {
            let state = state.clone();
            let path = format!("{base}sub0_0.vtt");
            tasks.push(tokio::spawn(async move {
                for _ in 0..40 {
                    let resp = call(&state, "GET", &path, None, "").await;
                    assert_eq!(resp.status, StatusCode::OK, "{}", resp.text());
                    assert!(resp.text().contains("Hello concurrent"), "{}", resp.text());
                }
            }));
        }
        let s = session.clone();
        let vtt_thread = vtt.clone();
        let waker = std::thread::spawn(move || {
            for _ in 0..80 {
                s.seed_own_cues_for_test(0, track, &vtt_thread, 0.0, 60.0);
                s.wake_for_test();
                std::thread::yield_now();
            }
        });
        for task in tasks {
            task.await.unwrap();
        }
        waker.join().unwrap();
    })
    .await
    .expect("concurrent embedded subtitle windows timed out (possible deadlock)");
    state.end_all("test").await;
}

/// Resuming mid-stream and probing `sub0_0.vtt` (as AirPlay does to read `X-TIMESTAMP-MAP`) without requesting
/// `seg0.m4s` must return an empty `no-store` WebVTT promptly rather than hanging for `SEGMENT_WAIT`. Once a real
/// run later covers segment 0, `sub0_0.vtt` serves the real cues with normal session caching.
#[tokio::test]
async fn behind_subtitle_window_probe_returns_empty_instead_of_stalling() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let body = r#"{"imdb":"tt0000015","startAt":20}"#;
    let r = call(&state, "POST", "/remux/session", Some(&cookie), body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    let base = j["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    let session = state.sessions().values().next().cloned().expect("session");
    assert!(session.wanted() > 0, "mid-stream startAt should start past segment 0");

    let probe = tokio::time::timeout(
        Duration::from_secs(3),
        call(&state, "GET", &format!("{base}sub0_0.vtt"), None, ""),
    )
    .await
    .expect("behind-window sub0_0.vtt probe must not stall for SEGMENT_WAIT");
    assert_eq!(probe.status, StatusCode::OK, "{}", probe.text());
    assert_eq!(probe.headers["content-type"], "text/vtt; charset=utf-8");
    assert_eq!(probe.headers["cache-control"], "no-store");
    assert_eq!(probe.text(), crate::subs::EMPTY);

    let track = session.renditions[0].own.expect("embedded track");
    let vtt = session.dir.join("seeded-zero.vtt");
    std::fs::write(&vtt, "WEBVTT\n\n00:00:00.500 --> 00:00:02.000\nOpening cue\n").unwrap();
    session.seed_own_cues_for_test(0, track, &vtt, 0.0, 60.0);

    let real = call(&state, "GET", &format!("{base}sub0_0.vtt"), None, "").await;
    assert_eq!(real.status, StatusCode::OK, "{}", real.text());
    assert!(real.text().contains("Opening cue"), "{}", real.text());
    assert_kept_for_session(&real, j["expiresAt"].as_u64().unwrap(), "sub0_0.vtt");
    state.end_all("test").await;
}

/// When a live session's producer is parked right after finishing segment K, `i.own` stops `subs::TRAIL` short of
/// segment K's end. Serving an earlier cached segment must pre-warm from segment K (not K+1) to close the gap, and
/// once K is covered it pre-warms K+1 as soon as it enters `AHEAD_SEGMENTS`.
#[tokio::test]
async fn parked_session_prewarms_ahead_and_bridges_subtitle_trail_gap() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let r = call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000015"}"#).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let session = state.sessions().values().next().cloned().expect("session");
    assert!(session.resolved() && session.job_pid().is_none());
    assert!(session.segments.len() > 5, "fixture needs at least 6 segments");

    for n in 0..=4 {
        session.cache_segment_for_test(n);
    }
    let tracks: Vec<usize> = session.renditions.iter().filter_map(|r| r.own).collect();
    assert!(!tracks.is_empty(), "fixture needs at least one embedded subtitle track");
    let vtt = session.dir.join("seeded-trail.vtt");
    std::fs::write(&vtt, "WEBVTT\n\n00:00:00.500 --> 00:00:02.000\nCue\n").unwrap();
    let seg4_end = session.segments[4].end;
    // Simulate a producer parked right at seg4.end (so own coverage stops TRAIL short of seg4.end).
    for &track in &tracks {
        session.seed_own_cues_for_test(0, track, &vtt, 0.0, seg4_end - crate::subs::TRAIL);
    }
    assert_eq!(
        session.prewarm_target_for_test(0),
        Some(4),
        "pre-warm must step back to seg4 to close the subtitle TRAIL gap"
    );

    // Once seg4 is fully covered, seg5 is outside AHEAD_SEGMENTS (4) from seg0, and inside from seg1.
    for &track in &tracks {
        session.seed_own_cues_for_test(0, track, &vtt, 0.0, seg4_end);
    }
    assert_eq!(session.prewarm_target_for_test(0), None);
    assert_eq!(session.prewarm_target_for_test(1), Some(5));
    state.end_all("test").await;
}

/// Requesting the subtitle window for the current video segment (`w == i.want`) when `i.own` does not yet cover it
/// (e.g. a producer was parked at `seg[want].end`, leaving `i.own` short of `subs::TRAIL`) must still trigger a run
/// rather than falling into the gap between `subtitle_run_for` and `behind`.
#[tokio::test]
async fn subtitle_window_at_current_segment_starts_producer_when_uncovered() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let r =
        call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000015","startAt":20}"#).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let session = state.sessions().values().next().cloned().expect("session");
    let want = session.wanted();
    assert!(want > 0 && want + 1 < session.segments.len());
    let track = session.renditions[0].own.expect("embedded track");
    let vtt = session.dir.join("seeded-current.vtt");
    std::fs::write(&vtt, "WEBVTT\n\n00:00:00.500 --> 00:00:02.000\nCue\n").unwrap();
    let want_end = session.segments[want].end;

    session.seed_own_cues_for_test(0, track, &vtt, 0.0, want_end - crate::subs::TRAIL);
    assert_eq!(session.subtitle_run_for_test(track, want), Some(want));
    assert_eq!(session.subtitle_run_for_test(track, want + 1), Some(want));
    assert_eq!(session.subtitle_run_for_test(track, want - 1), None);

    session.seed_own_cues_for_test(0, track, &vtt, 0.0, want_end);
    assert_eq!(session.subtitle_run_for_test(track, want), None);
    assert_eq!(session.subtitle_run_for_test(track, want + 1), Some(want + 1));
    state.end_all("test").await;
}

/// Which subtitle a rendition is, for every audio/original/download situation, is den-core's `subtitle_pick` — the rule
/// the Apple TV, the iPhone and Den Web pick with. The lists are the shapes releases come in: `forced-first.mkv`
/// as probed (The Evening Programme), the same release with its SDH track, a Blu-ray with a commentary, a release whose
/// muxer left default on a later full track, and a Swedish/English release with a forced Swedish track. Each answer
/// is checked against a request written in the rule's own vocabulary, so a drift in `subs::pick`'s mapping of the
/// facts shows up here, not in a viewer's menu.
#[tokio::test]
async fn subtitle_renditions_follow_den_cores_subtitle_pick_on_real_shaped_lists() {
    use crate::probe::SubtitleTrack;
    use crate::subs::{plan, Entry, Rendition};
    let track = |lang: &str, forced: bool, sdh: bool, default: bool, name: &str| SubtitleTrack {
        codec: "S_TEXT/UTF8".into(),
        language: Some(lang.into()),
        text: true,
        forced,
        default,
        hearing_impaired: sdh,
        name: (!name.is_empty()).then(|| name.into()),
    };
    let download = |lang: &str, partial: bool| Entry {
        hash_match: false,
        url: "http://subs.test/subtitle/1.srt".into(),
        lang: lang.into(),
        foreign_parts_only: partial,
        looks_dubbed: false,
    };
    let forced_first =
        probe_with_head(&fixture("forced-first.mkv"), crate::scout::HEAD_BYTES as usize).await.subtitles;
    assert_eq!(forced_first.len(), 2, "{forced_first:?}");
    let lists = [
        forced_first,
        vec![
            track("eng", true, false, true, "Forced"),
            track("eng", false, true, false, "English [SDH]"),
            track("eng", false, false, false, "English"),
            track("ara", false, false, false, ""),
        ],
        vec![
            track("eng", false, false, true, "Director's Commentary"),
            track("eng", false, false, false, "English"),
            track("swe", false, false, false, ""),
        ],
        vec![track("eng", false, false, false, ""), track("eng", false, false, true, "")],
        vec![
            track("swe", true, false, false, "Forced"),
            track("swe", false, false, false, ""),
            track("eng", false, false, false, ""),
        ],
    ];
    let downloads =
        [vec![], vec![download("en", false)], vec![download("en", true)], vec![download("sv", false)]];
    let requested = ["en".to_string(), "sv".to_string()];
    for tracks in &lists {
        for (audio, original) in [
            (None, None),
            (Some("en"), None),
            (Some("en"), Some("en")),
            (Some("en"), Some("sv")),
            (Some("sv"), Some("en")),
        ] {
            for offered in &downloads {
                let renditions = plan(&requested, true, tracks, audio, original, offered);
                let wanted: Vec<&str> = ["en", "sv"]
                    .into_iter()
                    .chain(audio)
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect();
                for lang in &wanted {
                    let language = crate::lang::canonical(lang);
                    let request = serde_json::json!({
                        "explicit": true,
                        "language": language,
                        "audio": audio,
                        "original": original,
                        "embedded": tracks.iter().map(|t| serde_json::json!({
                            "language": t.language.as_deref().map(crate::lang::canonical),
                            "forced": t.forced,
                            "hearing_impaired": t.hearing_impaired,
                            "commentary": t.name.as_deref().is_some_and(|n| n.to_lowercase().contains("commentary")),
                            "default": t.default,
                        })).collect::<Vec<_>>(),
                        "external": offered.iter().map(|e| serde_json::json!({
                            "language": e.lang,
                            "partial": e.foreign_parts_only,
                            "hash_match": e.hash_match,
                        })).collect::<Vec<_>>(),
                        "settled": true,
                    });
                    let answer = den_sync::subtitle_pick(request.as_object().unwrap()).unwrap();
                    let got = renditions.iter().find(|r| r.lang == language);
                    let want = match (answer["outcome"].as_str(), answer["source"].as_str()) {
                        (Some("pick"), Some("embedded")) => Some(Rendition {
                            lang: language.clone(),
                            den: false,
                            own: answer["index"].as_u64().map(|i| i as usize),
                        }),
                        (Some("pick"), Some("external")) => {
                            Some(Rendition { lang: language.clone(), den: true, own: None })
                        }
                        _ => None,
                    };
                    assert_eq!(got, want.as_ref(), "{lang} over audio {audio:?} of a title originally {original:?}, tracks {tracks:?}, downloads {offered:?}");
                }
            }
        }
    }

    // What changed against the rule Remux had of its own, on the shapes above.
    let english = ["en".to_string()];
    let own = |tracks: &[SubtitleTrack]| plan(&english, true, tracks, Some("en"), None, &[])[0].own;
    // A commentary is the last resort of its language, however it is listed.
    assert_eq!(own(&lists[2]), Some(1));
    // Of two full tracks, the one the container marks default.
    assert_eq!(own(&lists[3]), Some(1));
    // A download that covers only part of the dialogue is no candidate over original audio, where it was promised.
    let release = [track("pol", false, false, false, "")];
    assert_eq!(
        plan(&english, true, &release, Some("pl"), None, &[download("en", true)]),
        [Rendition { lang: "pl".into(), den: false, own: Some(0) }]
    );
    assert_eq!(
        plan(&english, true, &release, Some("pl"), None, &[download("en", false)]),
        [
            Rendition { lang: "en".into(), den: true, own: None },
            Rendition { lang: "pl".into(), den: false, own: Some(0) }
        ]
    );
}

/// The Evening Programme S1E1's shape (`forced-first.mkv`): English audio, an English track titled "Forced", flagged
/// forced and default and listed first, then the full English one. Over original English audio — the title's
/// original language named English, or not named at all — English is the release's full track: it ties
/// den-subtitles' plain English file and needs no download. Only a title originally in another language makes the
/// English audio a dub, and the forced track its English. The name says where the cues come from, in the answer and
/// in the master playlist a native player builds its own menu from.
#[tokio::test]
async fn english_over_original_english_audio_is_the_releases_full_track() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    for (original, track) in [("", 1), (r#","originalLanguage":"en""#, 1), (r#","originalLanguage":"sv""#, 0)]
    {
        let body = format!(
            r#"{{"imdb":"tt0000019","subtitles":"{origin}/subs","subtitleLanguages":["en"]{original}}}"#
        );
        let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
        assert_eq!(r.status, StatusCode::CREATED, "{body}: {}", r.text());
        let j = r.json();
        assert_eq!(
            subtitle_labels(&j)[0],
            serde_json::json!({"language": "en", "name": "English (in file)"}),
            "{body}"
        );
        let session = state.session(j["sid"].as_str().unwrap()).unwrap();
        assert_eq!(session.renditions[0].own, Some(track), "{body}");
        let base = j["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
        let master = call(&state, "GET", &format!("{base}master.m3u8"), None, "").await.text();
        assert!(master.contains("NAME=\"English (in file)\",LANGUAGE=\"en\""), "{master}");
        let en = call(&state, "GET", &format!("{base}sub0.m3u8"), None, "").await.text();
        assert!(en.contains("\nsub0_0.vtt\n"), "the release's own track, cut per segment: {en}");
        state.end_all("test").await;
    }
}

/// `forced-first.mkv` played: the English rendition's first segment carries the full track's opening cue, and none
/// of the forced track's. Real ffmpeg, so `#[ignore]`d.
#[tokio::test]
#[ignore]
async fn english_over_original_english_audio_shows_the_full_tracks_cues() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let body = format!(r#"{{"imdb":"tt0000019","subtitles":"{origin}/subs","subtitleLanguages":["en"]}}"#);
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let base = r.json()["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    let get = |file: &str| {
        let (state, url) = (state.clone(), format!("{base}{file}"));
        async move { call(&state, "GET", &url, None, "").await }
    };
    assert_eq!(get("init.mp4").await.status, StatusCode::OK);
    assert_eq!(get("seg0.m4s").await.status, StatusCode::OK);
    let first = get("sub0_0.vtt").await;
    assert_eq!(first.status, StatusCode::OK, "{}", first.text());
    assert!(first.text().contains("Hello there"), "{}", first.text());
    let media = get("media.m3u8").await.text();
    let mut all = String::new();
    for i in 0..extinfs(&media).len() {
        assert_eq!(get(&format!("seg{i}.m4s")).await.status, StatusCode::OK, "seg{i}");
        all.push_str(&get(&format!("sub0_{i}.vtt")).await.text());
    }
    assert!(all.contains("The end") && !all.contains("främmande"), "{all}");
    state.end_all("test").await;
}

/// The release's own subtitles come out of the same ffmpeg runs that copy its video, whatever order the player asks
/// in: the first segment asked for starts a run mid-file, one behind it another from zero, and every subtitle segment
/// then holds the cues showing in its video segment, over a cut included. Real ffmpeg, so `#[ignore]`d.
#[tokio::test]
#[ignore]
async fn a_releases_own_subtitles_arrive_with_its_video() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let r = call(
        &state,
        "POST",
        "/remux/session",
        Some(&cookie),
        r#"{"imdb":"tt0000015","subtitleLanguages":["fi"]}"#,
    )
    .await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    assert_eq!(
        subtitle_labels(&j),
        serde_json::json!([
            {"language": "fi", "name": "Finnish (in file)"},
            {"language": "en", "name": "English (in file)"}
        ])
    );
    let base = j["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    let media = call(&state, "GET", &format!("{base}media.m3u8"), None, "").await.text();
    let durs = extinfs(&media);
    let n = durs.len();
    assert!(n >= 5, "{media}");
    let starts: Vec<f64> = durs
        .iter()
        .scan(0.0, |at, duration| {
            let start = *at;
            *at += duration;
            Some(start)
        })
        .collect();
    let get = |file: String| {
        let (state, base) = (state.clone(), base.clone());
        async move { call(&state, "GET", &format!("{base}{file}"), None, "").await }
    };
    // Finnish is rendition 0, English 1. A window is the cues showing in it, on the film's timeline.
    let window = |r: Reply| {
        assert_eq!(r.status, StatusCode::OK, "{}", r.text());
        assert_eq!(r.headers["content-type"], "text/vtt; charset=utf-8");
        assert!(
            r.text().starts_with("WEBVTT\nX-TIMESTAMP-MAP=MPEGTS:0,LOCAL:00:00:00.000\n"),
            "{}",
            r.text()
        );
        r.text()
    };

    // A seek: the run starts at the segment covering 20 s, and its Finnish cue there arrives. Fetch the sought
    // segment before init.mp4 so the first run genuinely starts at 20 s rather than at 0.0.
    let seek = starts
        .iter()
        .zip(&durs)
        .position(|(start, duration)| *start <= 20.0 && 20.0 < start + duration)
        .unwrap();
    assert_eq!(get(format!("seg{seek}.m4s")).await.status, StatusCode::OK);
    assert_eq!(get("init.mp4".into()).await.status, StatusCode::OK);
    let sought = window(get(format!("sub0_{seek}.vtt")).await);
    assert!(sought.contains("Hyvää yötä") && !sought.contains("Moi"), "{sought}");
    // Behind it: another run, from zero, brings the start of the film.
    assert_eq!(get("seg0.m4s".into()).await.status, StatusCode::OK);
    let (fi0, en0) = (window(get("sub0_0.vtt".into()).await), window(get("sub1_0.vtt".into()).await));
    assert!(fi0.contains("Moi") && fi0.contains("kaikille"), "an ASS event, as WebVTT text: {fi0}");
    assert!(en0.contains("Hello there") && !en0.contains("Inside"), "{en0}");
    assert!(state.jobs_started.load(Relaxed) >= 2, "the seek restarted the run");

    // The rest of the film, in order, on the last run: every segment's subtitles come with its video.
    let mut all = Vec::new();
    for i in 0..n {
        assert_eq!(get(format!("seg{i}.m4s")).await.status, StatusCode::OK, "seg{i}");
        all.push(window(get(format!("sub1_{i}.vtt")).await));
        window(get(format!("sub0_{i}.vtt")).await);
    }
    // The bootstrap split adds 0–2.5 before the ordinary 2.5–8, 8–13, 13–19.5, 19.5–24, 24–30 windows.
    assert!(
        all[2].contains("Inside the second segment") && all[2].contains("Over the cut at thirteen"),
        "{}",
        all[2]
    );
    assert!(all[3].contains("Over the cut at thirteen") && all[3].contains("After the seek"), "{}", all[3]);
    assert!(all[5].contains("The end") && !all[5].contains("After the seek"), "{}", all[5]);
    assert!(!all.concat().contains("främmande"), "a forced track is not offered");
    let kept = get("sub1_2.vtt".into()).await;
    assert_kept_for_session(&kept, j["expiresAt"].as_u64().unwrap(), "sub1_2.vtt");
    state.end_all("test").await;
}

/// A player without HEVC gets an HEVC-only title through the GPU alone: refused up front while transcoding is off —
/// "can't be played here right now", not a wait a player would retry. Once available, several logical transcode
/// sessions may coexist; `MAX_TRANSCODES` limits their active producers rather than their session records.
#[tokio::test]
async fn hevc_for_a_player_without_it_takes_the_one_transcode() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let h264_only = r#"{"imdb":"tt0000002","videoCodecs":["h264"]}"#;
    let phone = login(&state, "phone-key").await;
    let r = call(&state, "POST", "/remux/session", Some(&phone), h264_only).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND, "{}", r.text());
    assert_eq!(r.json()["error"], "no_copy");
    assert!(r.headers.get("retry-after").is_none(), "nothing to wait for");

    state.transcode_ok.store(true, Relaxed);
    let r = call(&state, "POST", "/remux/session", Some(&phone), h264_only).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    // A fixture too small to come down any further, and SDR, so it plays at its own size untouched in colour.
    let played = serde_json::json!({
        "codec": "h264", "transcoded": true, "width": 320, "height": 180, "tonemapped": false
    });
    assert_eq!(j["video"], played);
    let master = call(&state, "GET", j["playlist"].as_str().unwrap(), None, "").await.text();
    assert!(master.contains("CODECS=\"avc1.640029,mp4a.40.2\""), "{master}");

    let laptop = login(&state, "laptop-key").await;
    let r = call(&state, "POST", "/remux/session", Some(&laptop), h264_only).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(r.json()["video"]["transcoded"], true);
    assert_eq!(state.transcodes.load(Relaxed), 0, "neither idle session owns the GPU");

    state.end_session(j["sid"].as_str().unwrap(), "test").await;
    // A tombstone does not keep its report endpoint alive.
    let ended = j["playlist"].as_str().unwrap();
    let late =
        call(&state, "POST", &ended.replace("master.m3u8", "report"), None, r#"{"code":3,"message":"x"}"#)
            .await;
    assert_eq!(late.status, StatusCode::GONE, "a report after the end is refused");
    assert_eq!(call(&state, "GET", ended, None, "").await.status, StatusCode::GONE);
    state.end_all("test").await;
}

/// Two readers of one session asking for segments far apart at once — a second tab, Cast beside the browser — each
/// used to replace the run the other had just started, before either produced a GOP: 748 runs in a minute, none with
/// a picture in it. A run still starting is waited for (`STARTING_JOB_GRACE`), so the restarts stay a handful.
#[tokio::test]
async fn two_readers_far_apart_do_not_replace_each_others_starting_run() {
    let origin = origin().await;
    let state = test_state(&origin, 1, Duration::from_secs(600));
    let body = format!(r#"{{"imdb":"tt0000009","scout":"{origin}/cfg"}}"#);
    let r = call(&state, "POST", "/remux/session", None, &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let base = r.json()["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    let last = extinfs(&call(&state, "GET", &format!("{base}media.m3u8"), None, "").await.text()).len() - 1;
    assert!(last > 3, "the fixture needs segments far enough apart to restart for: {last}");
    let before = state.jobs_started.load(Relaxed);
    let get = |n: usize| {
        let (state, base) = (state.clone(), base.clone());
        async move { call(&state, "GET", &format!("{base}seg{n}.m4s"), None, "").await.status }
    };
    let both = futures_util::future::join(get(0), get(last));
    let _ = tokio::time::timeout(Duration::from_secs(8), both).await;
    let started = state.jobs_started.load(Relaxed) - before;
    assert!(started <= 4, "{started} runs started in 8 s for two readers");
    state.end_all("test").await;
}

/// A player's fatal report — `error 3 "Media failed to decode"` and its like — frees the session's slot at
/// once rather than waiting SESSION_IDLE_SECS for a tab that already gave up on it: the box's own cap is
/// just one session here, so only ending the first on its report leaves room for the second.
#[tokio::test]
async fn a_fatal_report_ends_the_session_at_once() {
    let origin = origin().await;
    let state = test_state(&origin, 1, Duration::from_secs(600));
    let body = format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#);
    let r = call(&state, "POST", "/remux/session", None, &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    let sid = j["sid"].as_str().unwrap().to_string();
    let playlist = j["playlist"].as_str().unwrap().to_string();

    // Not yet ended: a non-fatal report (stats alone) leaves it exactly as it was.
    let stats = r#"{"stats":{"engine":"native"}}"#;
    assert_eq!(
        call(&state, "POST", &playlist.replace("master.m3u8", "report"), None, stats).await.status,
        StatusCode::NO_CONTENT
    );
    assert!(state.session(&sid).is_some(), "stats alone are not a failure");

    // A fatal report ends it: gone from the live map, its URL now answers 410, and the slot a lone
    // MAX_SESSIONS=1 server was holding is free for the very next request.
    let fatal = r#"{"code":3,"message":"Media failed to decode"}"#;
    assert_eq!(
        call(&state, "POST", &playlist.replace("master.m3u8", "report"), None, fatal).await.status,
        StatusCode::NO_CONTENT
    );
    assert!(state.session(&sid).is_none(), "the dead session is gone, not merely marked");
    assert_eq!(call(&state, "GET", &playlist, None, "").await.status, StatusCode::GONE);
    let again = call(&state, "POST", "/remux/session", None, &body).await;
    assert_eq!(again.status, StatusCode::CREATED, "the freed slot admits a new session at once");
    state.end_all("test").await;
}

/// A signed URL cannot turn `/report` into an unbounded log writer: at most three are taken per session —
/// fatal or not, well-formed or not — before a fourth is refused outright, never read at all. So a fourth
/// that happens to be fatal does not end a session whose three strikes are already spent either; the guard
/// runs ahead of anything this fix (`a_fatal_report_ends_the_session_at_once`) does with the body.
#[tokio::test]
async fn a_signed_sessions_report_route_is_rate_limited() {
    let origin = origin().await;
    let state = test_state(&origin, 1, Duration::from_secs(600));
    let body = format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#);
    let r = call(&state, "POST", "/remux/session", None, &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    let sid = j["sid"].as_str().unwrap().to_string();
    let report_path = j["playlist"].as_str().unwrap().replace("master.m3u8", "report");
    let stats = r#"{"stats":{"engine":"native"}}"#;

    assert_eq!(call(&state, "POST", &report_path, None, stats).await.status, StatusCode::NO_CONTENT);
    assert_eq!(
        call(&state, "POST", &report_path, None, "{}").await.status,
        StatusCode::BAD_REQUEST,
        "malformed still counts as one of the three"
    );
    assert_eq!(call(&state, "POST", &report_path, None, stats).await.status, StatusCode::NO_CONTENT);
    assert_eq!(
        call(&state, "POST", &report_path, None, stats).await.status,
        StatusCode::TOO_MANY_REQUESTS,
        "a fourth, after three well-formed or not, is refused outright"
    );
    assert!(state.session(&sid).is_some(), "none of these were fatal, so nothing ended the session");

    let fatal = r#"{"code":3,"message":"too late"}"#;
    assert_eq!(call(&state, "POST", &report_path, None, fatal).await.status, StatusCode::TOO_MANY_REQUESTS);
    assert!(state.session(&sid).is_some(), "the budget blocks even a fatal one once it is spent");
    state.end_all("test").await;
}

/// `POST …/end` is the same as `DELETE`, for `navigator.sendBeacon` — which sends only POST — to call as a
/// page goes away.
#[tokio::test]
async fn a_post_to_end_ends_the_session_like_a_delete() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let body = format!(r#"{{"imdb":"tt0000001","scout":"{origin}/cfg"}}"#);
    let r = call(&state, "POST", "/remux/session", None, &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    let sid = j["sid"].as_str().unwrap().to_string();
    let base = j["playlist"].as_str().unwrap().trim_end_matches("master.m3u8").to_string();
    let ended = call(&state, "POST", &format!("{base}end"), None, "").await;
    assert_eq!(ended.status, StatusCode::NO_CONTENT, "{}", ended.text());
    assert!(state.session(&sid).is_none());
    assert_eq!(call(&state, "GET", &format!("{base}master.m3u8"), None, "").await.status, StatusCode::GONE);
    state.end_all("test").await;
}

/// With `maxBitrate` a release is copied only where what it needs of the link fits (`session::need`): h264.mkv
/// (217 kbit/s on average, ranked first) gives way to hevc.mkv (165). With nothing that fits, what plays only converted
/// is transcoded at the preset whose peak the link carries; a link below the smallest's peak takes the copy that
/// starves least instead, as does one with the GPU off. Without `maxBitrate` nothing changes. Creating a session starts
/// no ffmpeg.
#[tokio::test]
async fn a_player_naming_its_link_gets_a_release_that_fits_it() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let hevc = r#""playable":{"h264":51,"hevcMain":153}"#;
    let h264 = r#""playable":{"h264":51}"#;
    let start = |extra: String| {
        let (state, origin) = (state.clone(), origin.clone());
        async move {
            let body = format!(r#"{{"imdb":"tt0000014","scout":"{origin}/cfg",{extra}}}"#);
            let r = call(&state, "POST", "/remux/session", None, &body).await;
            assert_eq!(r.status, StatusCode::CREATED, "{body}: {}", r.text());
            let j = r.json();
            let master = call(&state, "GET", j["playlist"].as_str().unwrap(), None, "").await.text();
            state.end_all("test").await;
            (j, master)
        }
    };
    let cases = [
        (hevc.to_string(), "h264.mkv"),
        (format!(r#"{hevc},"maxBitrate":160000"#), "hevc.mkv"),
        (format!(r#"{hevc},"maxBitrate":100000"#), "hevc.mkv"),
        (format!(r#"{h264},"maxBitrate":100000"#), "h264.mkv"),
    ];
    for (extra, filename) in cases {
        let (j, _) = start(extra.clone()).await;
        assert_eq!(j["release"]["filename"], filename, "{extra}");
        assert_eq!(j["video"]["transcoded"], false, "{extra}");
    }

    state.transcode_ok.store(true, Relaxed);
    // 100 kbit/s carries not even 540p's peak: a conversion would starve worse than the copy that needs least.
    let (j, _) = start(format!(r#"{h264},"maxBitrate":100000"#)).await;
    assert_eq!(
        (j["release"]["filename"].as_str(), j["video"]["transcoded"].as_bool()),
        (Some("h264.mkv"), Some(false))
    );
    // The HEVC-only title for an H.264-only player on a 6.6 Mbit/s link: converted, 1080p at 4.1 Mbit/s, its 6.2 Mbit/s
    // peak inside the link.
    let body = format!(r#"{{"imdb":"tt0000002","scout":"{origin}/cfg",{h264},"maxBitrate":6600000}}"#);
    let r = call(&state, "POST", "/remux/session", None, &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    assert_eq!(j["video"]["transcoded"], true);
    assert!(j["prebuffer"].as_f64().is_some_and(|p| p <= 30.0), "{j}");
    let master = call(&state, "GET", j["playlist"].as_str().unwrap(), None, "").await.text();
    assert!(master.contains("BANDWIDTH=6408000,AVERAGE-BANDWIDTH=4144000,"), "{master}");
    state.end_all("test").await;
    let (j, master) = start(h264.to_string()).await;
    assert_eq!(
        (j["release"]["filename"].as_str(), j["video"]["transcoded"].as_bool()),
        (Some("h264.mkv"), Some(false))
    );
    assert!(!master.contains("BANDWIDTH=6408000"), "{master}");

    let body = format!(r#"{{"imdb":"tt0000014","scout":"{origin}/cfg","maxBitrate":0}}"#);
    assert_eq!(call(&state, "POST", "/remux/session", None, &body).await.status, StatusCode::BAD_REQUEST);
}

/// Selection's order once nothing fits within twenty seconds' head start: a copy that asks at most sixty, then a
/// transcode sized to the link, then the copy that starves least — a transcode that would starve too ranks below it.
/// h264.mkv, the one copy an H.264-only player takes of tt0000014, is made ten minutes long with a heavy first minute by
/// seeding what its opening found; hevc.mkv plays for it only converted.
#[tokio::test]
async fn a_copy_within_sixty_seconds_then_a_transcode_then_the_least_starving_copy() {
    let origin = origin().await;
    let bytes = fixture("h264.mkv");
    let probed = probe_with_head(&bytes, crate::scout::HEAD_BYTES as usize).await;
    // A minute at `heavy` bits a second, then nine at 1 Mbit/s; a keyframe every 2 s.
    let seeded = |heavy: f64| {
        let keyframes: Vec<f64> = (0..300).map(|i| i as f64 * 2.0).collect();
        let (mut at, mut index) = (0u64, Vec::new());
        for &t in &keyframes {
            index.push((t, at));
            at += ((if t < 60.0 { heavy } else { 1e6 }) * 2.0 / 8.0) as u64;
        }
        let info = probe::MediaInfo { duration: 600.0, keyframes, byte_index: index, ..probed.clone() };
        (
            crate::scout::Resolved {
                url: "http://127.0.0.1:9/h264.mkv".into(),
                head: bytes.clone(),
                size: Some(at),
                client: crate::state::source_client(Duration::from_secs(1), Duration::from_secs(1)),
            },
            info,
        )
    };
    let state = test_state(&origin, 4, Duration::from_secs(600));
    state.transcode_ok.store(true, Relaxed);
    let key = format!("{}/0/h264.mkv", crate::auth::install_id(&format!("{origin}/cfg")));
    let start_as = |heavy: f64, link: u64, player: &'static str| {
        let (state, origin, key) = (state.clone(), origin.clone(), key.clone());
        let (resolved, info) = seeded(heavy);
        async move {
            state.opened().put(key, &resolved, &info, std::time::Instant::now());
            let body = format!(
                r#"{{"imdb":"tt0000014","scout":"{origin}/cfg","playable":{{"h264":51}},"maxBitrate":{link}{player}}}"#
            );
            let r = call(&state, "POST", "/remux/session", None, &body).await;
            assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
            state.end_all("test").await;
            r.json()
        }
    };
    let start = |heavy: f64, link: u64| start_as(heavy, link, "");
    let picked = |j: &serde_json::Value| {
        (j["release"]["filename"].as_str().map(String::from), j["video"]["transcoded"].as_bool())
    };
    // 11 Mbit/s for a minute on a 10 Mbit/s link, 8 of it with headroom: about 29 s of head start, which the copy is
    // given over a conversion.
    let j = start(11e6, 10_000_000).await;
    assert_eq!(picked(&j), (Some("h264.mkv".into()), Some(false)), "{j}");
    assert!(j["prebuffer"].as_f64().is_some_and(|p| (20.0..=60.0).contains(&p)), "{j}");
    // A Cast receiver shows no countdown: the same 29 s is past what it covers, so the conversion plays there.
    let j = start_as(11e6, 10_000_000, r#","player":"cast""#).await;
    assert_eq!(picked(&j), (Some("hevc.mkv".into()), Some(true)), "{j}");
    // 12 Mbit/s: no head start carries it, and a 1080p conversion at the link's rate does.
    let j = start(12e6, 6_600_000).await;
    assert_eq!(picked(&j), (Some("hevc.mkv".into()), Some(true)), "{j}");
    // On 1.5 Mbit/s not even 540p fits: a conversion would starve as well, so the copy that starves least plays.
    let j = start(12e6, 1_500_000).await;
    assert_eq!(picked(&j), (Some("h264.mkv".into()), Some(false)), "{j}");
    assert!(j["prebuffer"].is_null(), "no head start carries it: {j}");
}

/// A light opening before a heavy scene: half a minute at 1 Mbit/s, then a minute at 15, on a 10 Mbit/s link (8 of it
/// with headroom) in hls.js. The wait, `prebuffer`, buffers more media than its own seconds, so a player that held for
/// `prebuffer` seconds of media would start short of what the heavy minute needs and stall in it. `prebufferLead` is
/// the fewest whole segments held from which `needed_rate`, at the link, plays through — worked out here again from
/// the answer's own `segments`.
#[tokio::test]
async fn a_light_opening_holds_for_the_media_a_heavy_scene_later_needs() {
    use crate::playlist::{needed_rate, Buffer, Segment};
    let origin = origin().await;
    let bytes = fixture("h264.mkv");
    let probed = probe_with_head(&bytes, crate::scout::HEAD_BYTES as usize).await;
    let keyframes: Vec<f64> = (0..300).map(|i| i as f64 * 2.0).collect();
    let (mut at, mut index) = (0u64, Vec::new());
    for &t in &keyframes {
        index.push((t, at));
        at += ((if (30.0..90.0).contains(&t) { 15e6 } else { 1e6 }) * 2.0 / 8.0) as u64;
    }
    let info = probe::MediaInfo { duration: 600.0, keyframes, byte_index: index, ..probed };
    let resolved = crate::scout::Resolved {
        url: "http://127.0.0.1:9/h264.mkv".into(),
        head: bytes,
        size: Some(at),
        client: crate::state::source_client(Duration::from_secs(1), Duration::from_secs(1)),
    };
    let state = test_state(&origin, 4, Duration::from_secs(600));
    let key = format!("{}/0/h264.mkv", crate::auth::install_id(&format!("{origin}/cfg")));
    state.opened().put(key, &resolved, &info, Instant::now());
    let body = format!(
        r#"{{"imdb":"tt0000014","scout":"{origin}/cfg","playable":{{"h264":51}},"maxBitrate":10000000,"player":"hls.js"}}"#
    );
    let r = call(&state, "POST", "/remux/session", None, &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    state.end_all("test").await;
    let j = r.json();
    assert_eq!(
        (j["release"]["filename"].as_str(), j["video"]["transcoded"].as_bool()),
        (Some("h264.mkv"), Some(false))
    );
    let (wait, lead) = (j["prebuffer"].as_f64().unwrap(), j["prebufferLead"].as_f64().unwrap());

    let demand: Vec<(f64, f64)> = j["segments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| (s[0].as_f64().unwrap(), s[1].as_f64().unwrap()))
        .collect();
    let segs: Vec<Segment> = demand
        .iter()
        .enumerate()
        .map(|(i, (start, _))| Segment { start: *start, end: demand.get(i + 1).map_or(600.0, |d| d.0) })
        .collect();
    let seg_bytes: Vec<f64> = demand.iter().map(|d| d.1).collect();
    // `LINK_HEADROOM` of the link, and hls.js's buffer as `buffer_of` names it.
    let rate = 10e6 * 0.8;
    let buffer = Buffer { secs: 120.0, bytes: Some(150_000_000) };
    let plays_through =
        |m: usize| needed_rate(&segs, &seg_bytes, m + 1, segs[m].end - segs[0].start, buffer) <= rate;
    let fewest = (0..segs.len()).find(|&m| plays_through(m)).unwrap();
    assert!((lead - segs[fewest].end).abs() < 0.11, "lead {lead}, needed_rate's {}: {j}", segs[fewest].end);
    assert!(lead > wait + 5.0, "a light opening buffers more media than the wait: {wait} s against {lead} s");
    // Held for the wait's seconds of media instead, the player starts short and runs dry in the heavy minute.
    let early = (0..segs.len()).find(|&m| segs[m].end >= wait).unwrap();
    assert!(!plays_through(early), "{wait} s of media buffered would play through");
}

/// A conversion reads its whole source in real time, so the source it is made from is the cheapest to read that
/// is within `TRANSCODE_SOURCE_MARGIN` of the link — never a release far above it. The case behind it: a 3818 s episode
/// on a 30 Mbit/s link, whose first-ranked 4K Dolby Vision WEB-DL (105 GB, 220 Mbit/s on average) was converted from
/// ahead of a 1080p WEB (25 GB, 52 Mbit/s). h264.mkv stands in for the 1080p, hevc.mkv for the 4K release; both are
/// over the link, a player that takes HEVC copies either.
#[tokio::test]
async fn a_conversion_is_not_made_from_a_release_far_above_the_link() {
    let origin = origin().await;
    let h264_bytes = fixture("h264.mkv");
    let hevc_bytes = fixture("hevc.mkv");
    let h264 = probe_with_head(&h264_bytes, crate::scout::HEAD_BYTES as usize).await;
    let hevc = probe_with_head(&hevc_bytes, crate::scout::HEAD_BYTES as usize).await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    state.transcode_ok.store(true, Relaxed);
    let install = crate::auth::install_id(&format!("{origin}/cfg"));
    // `size` bytes over `duration` seconds at an even rate, a keyframe every 2 s; no index at all where the runtime
    // is unknown (0).
    let seed = |name: &str, probed: &probe::MediaInfo, bytes: &[u8], size: u64, duration: f64| {
        let keyframes: Vec<f64> = (0..(duration / 2.0) as usize).map(|i| i as f64 * 2.0).collect();
        let byte_index: Vec<(f64, u64)> =
            keyframes.iter().map(|&t| (t, (size as f64 * t / duration) as u64)).collect();
        let info = probe::MediaInfo { duration, keyframes, byte_index, video_bytes: None, ..probed.clone() };
        let resolved = crate::scout::Resolved {
            url: format!("http://127.0.0.1:9/{name}"),
            head: bytes.to_vec(),
            size: Some(size),
            client: crate::state::source_client(Duration::from_secs(1), Duration::from_secs(1)),
        };
        state.opened().put(format!("{install}/0/{name}"), &resolved, &info, std::time::Instant::now());
    };
    let start_title = |imdb: &'static str, link: Option<u64>| {
        let (state, origin) = (state.clone(), origin.clone());
        async move {
            let link = link.map_or_else(String::new, |l| format!(r#","maxBitrate":{l}"#));
            let body = format!(
                r#"{{"imdb":"{imdb}","scout":"{origin}/cfg","playable":{{"h264":51,"hevcMain":153}}{link}}}"#
            );
            let r = call(&state, "POST", "/remux/session", None, &body).await;
            assert_eq!(r.status, StatusCode::CREATED, "{body}: {}", r.text());
            state.end_all("test").await;
            let j = r.json();
            (j["release"]["filename"].as_str().map(String::from), j["video"]["transcoded"].as_bool())
        }
    };
    let start = |link: Option<u64>| start_title("tt0000014", link);
    let (gb, runtime) = (1_000_000_000u64, 3818.0);
    seed("h264.mkv", &h264, &h264_bytes, 25 * gb, runtime);

    // 220 Mbit/s against a 30 Mbit/s link: not converted from; the copy that needs least plays.
    seed("hevc.mkv", &hevc, &hevc_bytes, 105 * gb, runtime);
    assert_eq!(start(Some(30_000_000)).await, (Some("h264.mkv".into()), Some(false)));
    // 75 Mbit/s is under four times the link: the conversion is still the way to play it.
    seed("hevc.mkv", &hevc, &hevc_bytes, 36 * gb, runtime);
    assert_eq!(start(Some(30_000_000)).await, (Some("hevc.mkv".into()), Some(true)));
    // No link named: nothing is demoted, and the first ranked plays as it always did.
    seed("hevc.mkv", &hevc, &hevc_bytes, 105 * gb, runtime);
    assert_eq!(start(None).await, (Some("h264.mkv".into()), Some(false)));
    // A runtime nobody knows says nothing of a bitrate: nothing is demoted for it.
    seed("h264.mkv", &h264, &h264_bytes, 25 * gb, 0.0);
    seed("hevc.mkv", &hevc, &hevc_bytes, 105 * gb, 0.0);
    assert_eq!(start(Some(30_000_000)).await, (Some("h264.mkv".into()), Some(false)));

    // The incident: tt0000002's only release, a 12 GB episode (25.3 Mbit/s over 3818 s) on a 30 Mbit/s link. The whole
    // link would carry it after a 5 s wait; with the headroom it does not, so it is converted where it can be...
    seed("hevc.mkv", &hevc, &hevc_bytes, 12_081_049_022, runtime);
    assert_eq!(start_title("tt0000002", Some(30_000_000)).await, (Some("hevc.mkv".into()), Some(true)));
    // ...and plays as it is where it can't.
    state.transcode_ok.store(false, Relaxed);
    assert_eq!(start_title("tt0000002", Some(30_000_000)).await, (Some("hevc.mkv".into()), Some(false)));
}

const GIB: u64 = 1 << 30;

/// The fake scout's titles of `/f/sized/` releases (`seed_sized`), in scout's rank order: name, label, bytes. Sizes are
/// all different, a size being what a probe is remembered under. `tt0000070` is shaped like a real list for a 4K film
/// away from home: ten releases far past a 22 Mbit/s link, a 14 GB one whose heavy opening the link doesn't carry,
/// then a 12 GB one it does.
fn sized_title(imdb: &str) -> Option<Vec<(&'static str, &'static str, u64)>> {
    let film = [
        ("remux-59.mkv", "4K • REMUX • Dolby Vision • Atmos • 59 GB", 59 * GIB),
        ("remux-53.mkv", "4K • REMUX • Dolby Vision • Atmos • 53 GB", 53 * GIB),
        ("remux-69.mkv", "4K • REMUX • Dolby Vision • 69 GB", 69 * GIB),
        ("remux-51.mkv", "4K • REMUX • HDR • Atmos • 51 GB", 51 * GIB),
        ("remux-61.mkv", "4K • REMUX • Atmos • 61 GB", 61 * GIB),
        ("remux-62.mkv", "4K • REMUX • Atmos • 62 GB", 62 * GIB),
        ("peaky-14.mkv", "4K • BluRay • HDR • 14 GB", 14 * GIB),
        ("bluray-24.mkv", "4K • BluRay • 24 GB", 24 * GIB),
        ("bluray-23.mkv", "4K • BluRay • Dolby Vision • Atmos • 23 GB", 23 * GIB),
        ("bluray-32.mkv", "4K • BluRay • HDR • Atmos • 32 GB", 32 * GIB),
        ("web-24.mkv", "4K • WEB-DL • Dolby Vision • Atmos • 24 GB", 24 * GIB + 7_000_000),
        ("fits-12.mkv", "4K • BluRay • HDR • Atmos • 12 GB", 12 * GIB),
    ];
    match imdb {
        "tt0000070" => Some(film.to_vec()),
        // No release the link carries within twenty seconds: the 14 GB one plays after a longer head start.
        "tt0000071" => Some(vec![film[0], film[6], film[7]]),
        // The first two listed with no size, and so with no probe of that size to say what they are.
        "tt0000072" => Some(
            film.iter()
                .enumerate()
                .map(|(i, r)| match i {
                    0 => ("unlisted-remux-59.mkv", r.1, r.2),
                    1 => ("unlisted-remux-53.mkv", r.1, r.2),
                    _ => *r,
                })
                .collect(),
        ),
        _ => None,
    }
}

const SIZED_RUNTIME: f64 = 8179.0;

/// Remember a probe of each of `imdb`'s `/f/sized/` releases, as an earlier opening would have: an 8179 s film, a
/// keyframe every 2 s, at an even rate — or, for `peaky-…`, its first 42 s at 25.5 Mbit/s, which a 22.44 Mbit/s link
/// (17.95 of it with headroom) takes about 24 s of head start for while its 14.7 Mbit/s average fits.
async fn seed_sized(state: &Arc<AppState>, imdb: &str) {
    let bytes = fixture("h264.mkv");
    let head = &bytes[..crate::scout::HEAD_BYTES as usize];
    let probed = probe_with_head(&bytes, crate::scout::HEAD_BYTES as usize).await;
    for (name, _, size) in sized_title(imdb).unwrap() {
        let keyframes: Vec<f64> = (0..(SIZED_RUNTIME / 2.0) as usize).map(|i| i as f64 * 2.0).collect();
        let heavy = 25.5e6 * 42.0 / 8.0;
        let rest = (size as f64 - heavy) / (SIZED_RUNTIME - 42.0);
        let byte_index: Vec<(f64, u64)> = keyframes
            .iter()
            .map(|&t| match name.starts_with("peaky-") {
                true if t <= 42.0 => (t, (heavy * t / 42.0) as u64),
                true => (t, (heavy + rest * (t - 42.0)) as u64),
                false => (t, (size as f64 * t / SIZED_RUNTIME) as u64),
            })
            .collect();
        let info = probe::MediaInfo {
            duration: SIZED_RUNTIME,
            keyframes,
            byte_index,
            video_bytes: Some(size),
            ..probed.clone()
        };
        state.remember_probe(crate::state::probe_key(Some(size), head).unwrap(), &info);
    }
}

/// A session for `imdb` on a `link`: the release it plays, whether converted, its head start, and how many releases
/// it opened (`Server-Timing`'s `tried`).
async fn start_sized(
    state: &Arc<AppState>,
    origin: &str,
    imdb: &str,
    link: u64,
) -> (String, Option<bool>, Option<f64>, usize) {
    let body = format!(
        r#"{{"imdb":"{imdb}","scout":"{origin}/cfg","playable":{{"h264":51}},"maxBitrate":{link},"player":"native"}}"#
    );
    let r = call(state, "POST", "/remux/session", None, &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{body}: {}", r.text());
    let timing = r.headers["server-timing"].to_str().unwrap().to_string();
    let tried = timing.split("desc=\"").nth(1).and_then(|d| d.split(' ').next()).unwrap().parse().unwrap();
    state.end_all("test").await;
    let j = r.json();
    (
        j["release"]["filename"].as_str().unwrap().to_string(),
        j["video"]["transcoded"].as_bool(),
        j["prebuffer"].as_f64(),
        tried,
    )
}

/// Releases whose size alone says they can't play on the link aren't opened. Away from home on 22.44 Mbit/s, the ten
/// 23–69 GB releases of an 8179 s film average 24–72 Mbit/s: none starts within a minute on 17.95 of it. Opened, they
/// were twelve opens for the 12 GB release ranked last; now two (the 14 GB one, then it). Where nothing fits the link
/// at all, every release is opened after all — the copy that needs least is still the one played.
#[tokio::test]
async fn releases_too_big_for_the_link_by_size_are_not_opened() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    seed_sized(&state, "tt0000070").await;
    let (filename, transcoded, _, tried) = start_sized(&state, &origin, "tt0000070", 22_440_000).await;
    assert_eq!((filename.as_str(), transcoded), ("fits-12.mkv", Some(false)), "the same release as before");
    assert_eq!(tried, 2, "only the 14 GB and 12 GB releases are opened");

    // 5 Mbit/s: every release is past it by size, so all twelve are opened for the copy that starves least.
    let (filename, transcoded, _, tried) = start_sized(&state, &origin, "tt0000070", 5_000_000).await;
    assert_eq!((filename.as_str(), transcoded), ("fits-12.mkv", Some(false)));
    assert_eq!(tried, 12);
}

/// A release whose average fits the link but whose heavy opening doesn't is opened and judged by its byte index: the
/// size rule never decides it. Here it is the copy taken, after a head start of more than twenty seconds; the two
/// releases past the link by size beside it aren't opened.
#[tokio::test]
async fn a_release_whose_average_fits_is_judged_by_its_peaks() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    seed_sized(&state, "tt0000071").await;
    let (filename, transcoded, prebuffer, tried) =
        start_sized(&state, &origin, "tt0000071", 22_440_000).await;
    assert_eq!((filename.as_str(), transcoded), ("peaky-14.mkv", Some(false)));
    assert!(prebuffer.is_some_and(|p| (20.0..=60.0).contains(&p)), "{prebuffer:?}");
    assert_eq!(tried, 1, "the 59 GB and 24 GB releases are not opened");
}

/// A release with no size listed has no remembered probe to say how long it runs, so it is opened as it always was —
/// and once opened, its own probe says so for the next session, which doesn't open it again.
#[tokio::test]
async fn a_release_of_unknown_size_is_opened_until_its_probe_is_known() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    seed_sized(&state, "tt0000072").await;
    let (filename, _, _, tried) = start_sized(&state, &origin, "tt0000072", 22_440_000).await;
    assert_eq!(filename, "fits-12.mkv");
    assert_eq!(tried, 4, "the two unlisted releases, the 14 GB and the 12 GB");
    let (filename, _, _, tried) = start_sized(&state, &origin, "tt0000072", 22_440_000).await;
    assert_eq!(filename, "fits-12.mkv");
    assert_eq!(tried, 2, "the unlisted two are known from their own probes now");
}

/// A transcode is chosen at selection or not at all: a player replacing a session mid-film says `never` and gets a
/// copy or a clear no. A player switching away from a release names it (`exclude`), and with `fitsOnly` takes only a
/// copy its link carries. The session answer carries each segment's bytes as sent.
#[tokio::test]
async fn a_switch_takes_another_copy_or_nothing() {
    let origin = origin().await;
    let state = test_state(&origin, 4, Duration::from_secs(600));
    state.transcode_ok.store(true, Relaxed);
    let hevc_only = r#""playable":{"h264":51}"#;
    let body =
        |imdb: &str, extra: &str| format!(r#"{{"imdb":"{imdb}","scout":"{origin}/cfg",{hevc_only}{extra}}}"#);
    let r = call(&state, "POST", "/remux/session", None, &body("tt0000002", r#","transcode":"never""#)).await;
    assert_eq!(
        (r.status, r.json()["error"].as_str()),
        (StatusCode::NOT_FOUND, Some("no_copy")),
        "{}",
        r.text()
    );
    assert_eq!(state.transcodes.load(Relaxed), 0);
    let r = call(&state, "POST", "/remux/session", None, &body("tt0000002", r#","transcode":"ask""#)).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "no ask: selection decides");

    let both = r#""playable":{"h264":51,"hevcMain":153}"#;
    let both = |extra: &str| format!(r#"{{"imdb":"tt0000014","scout":"{origin}/cfg",{both}{extra}}}"#);
    let r =
        call(&state, "POST", "/remux/session", None, &both(r#","exclude":["h264.mkv"],"transcode":"never""#))
            .await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(r.json()["release"]["filename"], "hevc.mkv", "the one switched away from is not opened");
    let segments = r.json()["segments"].as_array().cloned().unwrap_or_default();
    assert!(segments.len() > 1 && r.json()["need"].as_u64().is_some_and(|n| n > 0), "{}", r.text());
    state.end_all("test").await;
    let fits = r#","fitsOnly":true,"exclude":["h264.mkv"],"maxBitrate":100000"#;
    let r = call(&state, "POST", "/remux/session", None, &both(fits)).await;
    assert_eq!((r.status, r.json()["error"].as_str()), (StatusCode::NOT_FOUND, Some("no_fitting_copy")));
    let r = call(&state, "POST", "/remux/session", None, &both(r#","fitsOnly":true,"maxBitrate":50000000"#))
        .await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(state.transcodes.load(Relaxed), 0);
    state.end_all("test").await;
}

/// `/remux/speed` sends the bytes asked for — 2 MiB unasked, 8 MiB at most — random and never stored, to anyone, as
/// `/health` answers anyone; the web app's origin may read it, and a visitor gets a few a minute.
#[tokio::test]
async fn the_speed_probe_sends_what_it_is_asked_for_and_no_more() {
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    let r = call(&state, "GET", "/remux/speed?bytes=100000", None, "").await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!((r.body.len(), &r.headers["content-length"]), (100_000, &"100000".parse().unwrap()));
    assert_eq!(r.headers["cache-control"], "no-store");
    let again = call(&state, "GET", "/remux/speed?bytes=100000", None, "").await;
    assert_ne!(r.body, again.body, "random, so nothing on the way can compress it");
    assert_eq!(call(&state, "GET", "/remux/speed", None, "").await.body.len(), 2 * 1024 * 1024);
    assert_eq!(
        call(&state, "GET", "/remux/speed?bytes=99999999", None, "").await.body.len(),
        8 * 1024 * 1024
    );
    assert_eq!(
        call(&state, "GET", "/remux/speed?bytes=lots", None, "").await.status,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(call(&state, "POST", "/remux/speed", None, "").await.status, StatusCode::METHOD_NOT_ALLOWED);
    let head = call(&state, "HEAD", "/remux/speed?bytes=5", None, "").await;
    assert!(head.body.is_empty() && head.headers["content-length"] == "5");

    let from = |ip: &str| {
        Request::builder()
            .uri("/remux/speed?bytes=1")
            .header("origin", "https://d.example")
            .extension(crate::Peer(ip.parse().unwrap()))
            .body(Full::new(Bytes::new()))
            .unwrap()
    };
    let r = crate::handle_request(state.clone(), from("100.64.0.7")).await;
    assert_eq!(r.headers()["access-control-allow-origin"], "https://d.example");
    for _ in 1..crate::state::STARTS_PER_MINUTE {
        assert_eq!(crate::handle_request(state.clone(), from("100.64.0.7")).await.status(), StatusCode::OK);
    }
    let limited = crate::handle_request(state.clone(), from("100.64.0.7")).await;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
}

/// An install URL on a public name (`ORIGIN_ALIASES`) is fetched at scout's LAN address: the session is
/// made, though the public name here resolves nowhere at all.
#[tokio::test]
async fn a_public_install_url_is_fetched_at_its_lan_address() {
    let origin = origin().await;
    let mut state = test_state(&origin, 2, Duration::from_secs(600));
    let cfg = &mut Arc::get_mut(&mut state).expect("only this test holds the state").cfg;
    cfg.scout_origins.push("https://d-scout.invalid".into());
    cfg.origin_aliases = vec![("https://d-scout.invalid".into(), origin.clone())];
    let cookie = login(&state, "phone-key").await;
    let body = r#"{"imdb":"tt0000001","scout":"https://d-scout.invalid/cfg"}"#;
    let r = call(&state, "POST", "/remux/session", Some(&cookie), body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    state.end_all("test").await;
}

/// An episode lists from scout's series route, through the full install URL a library holds (no key
/// needed); half an episode is refused before scout is asked.
#[tokio::test]
async fn an_episode_plays_through_the_librarys_install_url() {
    let origin = origin().await;
    let state = state_with(&origin, 2, Duration::from_secs(600), None);
    let cookie = login(&state, "phone-key").await;
    let body = format!(r#"{{"imdb":"tt0000004","season":1,"episode":2,"scout":"{origin}/cfg"}}"#);
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(r.json()["release"]["filename"], "h264.mkv");
    state.end_all("test").await;

    let half = format!(r#"{{"imdb":"tt0000004","season":1,"scout":"{origin}/cfg"}}"#);
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &half).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.text());
}

#[tokio::test]
async fn session_routes_refuse_without_the_right_credentials() {
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    assert!(crate::metrics_body(&state).contains("remux_public_sessions 0\n"));
    // No cookie, a forged one, a bad key.
    assert_eq!(
        call(&state, "POST", "/remux/session", None, r#"{"imdb":"tt1"}"#).await.status,
        StatusCode::UNAUTHORIZED
    );
    let forged = "den_remux=0011223344556677.9999999999.AAAAAAAAAAAAAAAAAAAAAA";
    assert_eq!(
        call(&state, "POST", "/remux/session", Some(forged), r#"{"imdb":"tt1"}"#).await.status,
        StatusCode::UNAUTHORIZED
    );
    let bad = call(&state, "POST", "/remux/login", None, r#"{"key":"guess"}"#).await;
    assert_eq!(bad.status, StatusCode::UNAUTHORIZED);
    assert!(bad.headers.get("set-cookie").is_none());
    // A logged-in browser still has to name a movie.
    let cookie = login(&state, "laptop-key").await;
    assert_eq!(
        call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt1:1:2"}"#).await.status,
        StatusCode::BAD_REQUEST
    );
    // An unknown session is a plain 404. Only a verified signed path gets receiver CORS.
    let r =
        call(&state, "GET", "/remux/s/AAAAAAAAAAAAAAAAAAAAAA/AAAAAAAAAAAAAAAAAAAAAA/master.m3u8", None, "")
            .await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    assert!(r.body.is_empty(), "unknown signed paths are bare 404s");
    assert!(r.headers.get("access-control-allow-origin").is_none());
    assert!(bad.headers.get("access-control-allow-origin").is_none());
    assert_eq!(call(&state, "GET", "/remux/login", None, "").await.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(call(&state, "GET", "/nope", None, "").await.json()["error"], "not_found");
    // /metrics without a token configured is the same 404.
    assert_eq!(call(&state, "GET", "/metrics", None, "").await.status, StatusCode::NOT_FOUND);
    assert_eq!(call(&state, "GET", "/health", None, "").await.json()["status"], "ok");
}

/// An executable that stands in for ffmpeg: it runs `body` as a shell script.
fn fake_ffmpeg(body: &str) -> String {
    use std::os::unix::fs::PermissionsExt;
    let path = temp_dir().join("ffmpeg");
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path.to_string_lossy().into_owned()
}

/// The start-up encode check passes what ffmpeg accepts and says why when ffmpeg refuses, and it hands the
/// encoder a session's own flags.
#[tokio::test]
async fn the_start_up_test_encode_reports_what_ffmpeg_says() {
    let device = Path::new("/dev/dri/renderD128");
    let args = crate::state::probe_args_for_test();
    let joined = args.join(" ");
    assert!(
        joined.contains("-hwaccel vaapi -hwaccel_device /dev/dri/renderD128 -hwaccel_output_format vaapi")
    );
    assert!(joined.contains("-vf scale_vaapi=w=256:h=144:format=nv12 -c:v h264_vaapi -profile:v high"));
    assert!(joined.contains("-b:v 4000000 -maxrate 6000000 -bufsize 8000000"), "{joined}");

    let ok = fake_ffmpeg("cat >/dev/null");
    assert_eq!(crate::state::probe_encode(&ok, device).await, Ok(()));

    let cqp = fake_ffmpeg(
        "cat >/dev/null\necho 'Driver does not support any RC mode compatible with selected options (supported modes: CQP).' >&2\necho 'Error while opening encoder' >&2\nexit 234",
    );
    let err = crate::state::probe_encode(&cqp, device).await.unwrap_err();
    assert!(err.contains("supported modes: CQP") && err.contains("Error while opening encoder"), "{err}");

    // ffmpeg that dies without reading its input (a device that will not open) is that failure, not a broken pipe.
    let dead = fake_ffmpeg("echo 'cannot open the device' >&2\nexit 1");
    assert!(crate::state::probe_encode(&dead, device).await.unwrap_err().contains("cannot open the device"));

    assert!(crate::state::probe_encode("/nonexistent/ffmpeg", device)
        .await
        .unwrap_err()
        .contains("cannot start"));
}

/// A GPU whose test encode failed degrades /health with its own reason; transcoding being merely off does not.
#[tokio::test]
async fn a_failed_test_encode_degrades_health() {
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    assert_eq!(call(&state, "GET", "/health", None, "").await.json()["status"], "ok");
    state.transcode_broken.store(true, Relaxed);
    let body = call(&state, "GET", "/health", None, "").await.json();
    assert_eq!(body["status"], "degraded");
    assert_eq!(body["reason"], "transcode_unavailable");
}

/// The real thing, on a box with a GPU: `VAAPI_DEVICE` (default renderD128) and `FFMPEG_PATH` (an ffmpeg with
/// VAAPI) must pass the same test encode a session's start-up runs.
#[tokio::test]
#[ignore = "needs ffmpeg with VAAPI and a GPU"]
async fn the_gpu_passes_the_start_up_test_encode() {
    let device = tool("VAAPI_DEVICE", "/dev/dri/renderD128");
    // The e2e image runs ignored tests too, on runners with no GPU: no device is a skip, not a failure.
    if !Path::new(&device).exists() {
        eprintln!("skipped: no {device} on this host");
        return;
    }
    let result = crate::state::probe_encode(&tool("FFMPEG_PATH", "ffmpeg"), Path::new(&device)).await;
    assert_eq!(result, Ok(()));
}

/// How long a job takes to its `init.mp4` and first GOP reading the release directly and through its door, against
/// a Matroska file at `DOOR_BENCH_URL` (a server that answers ranges, as far away as the case in hand) from the
/// keyframe at `DOOR_BENCH_SEEK` seconds. The door is opened the way a session opens it: after reading the head and
/// the file's last 64 KiB — where the probe finds the Cues — over the same client.
#[tokio::test]
#[ignore = "needs ffmpeg and a DOOR_BENCH_URL"]
async fn a_job_starts_sooner_through_the_door() {
    let Ok(url) = std::env::var("DOOR_BENCH_URL") else { return };
    let seek: f64 = std::env::var("DOOR_BENCH_SEEK").ok().and_then(|s| s.parse().ok()).unwrap_or(0.0);
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    let get = |range: String| state.source_http.get(&url).header("range", range).send();
    let head = get(format!("bytes=0-{}", crate::scout::HEAD_BYTES - 1)).await.unwrap();
    let size: u64 =
        head.headers()["content-range"].to_str().unwrap().rsplit('/').next().unwrap().parse().unwrap();
    let head = head.bytes().await.unwrap();
    get(format!("bytes={}-", size - 64 * 1024)).await.unwrap().bytes().await.unwrap();
    let door = state.doors.open(state.source_http.clone(), &url, &head, size);
    let through = state.doors.url(&door).unwrap();
    for (label, input) in [("direct", url.clone()), ("door", through)] {
        let dir = temp_dir();
        let spec = crate::job::Spec {
            input: &input,
            seek: crate::job::seek_for(seek),
            video: crate::job::Video::Copy { tag: None, dovi: crate::job::Dovi::Absent },
            audio: 0,
            audio_out: crate::job::AudioOut::Copy,
            text: &[],
            dir: &dir,
        };
        std::fs::create_dir_all(&dir).unwrap();
        let began = std::time::Instant::now();
        let mut child =
            tokio::process::Command::new("ffmpeg").args(crate::job::args(&spec, None)).spawn().unwrap();
        let (mut init, mut gop) = (None, None);
        while gop.is_none() && began.elapsed() < Duration::from_secs(60) {
            if init.is_none() && dir.join("init.mp4").exists() {
                init = Some(began.elapsed());
            }
            let list = std::fs::read_to_string(dir.join("gops.m3u8")).unwrap_or_default();
            if !crate::job::parse_gops(&list).is_empty() {
                gop = Some(began.elapsed());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = child.kill().await;
        eprintln!("{label}: init.mp4 after {init:?}, first GOP after {gop:?}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

// ---- intro/credits scans ---------------------------------------------------------------------------------------

const SEGMENTS_KEY: &str = "test-segments-key";

fn segments_state(origin: &str) -> Arc<AppState> {
    let mut cfg = test_config(origin, 2, Duration::from_secs(600), Some(SCOUT_KEY));
    cfg.segments_key = Some(SEGMENTS_KEY.into());
    let state = state_from(cfg);
    state.segments_ffmpeg.store(true, Relaxed);
    state
}

async fn scan(state: &Arc<AppState>, key: &str, body: &str) -> Reply {
    call_with(state, "POST", "/remux/segments/scan", None, &[("x-den-segments-key", key)], body).await
}

/// A title request refused with a 400 says what it could not read: a player shows every refusal as "unreachable", and
/// a body it got wrong was indistinguishable from a server it could not reach.
#[tokio::test]
async fn a_refused_title_request_says_what_was_wrong_with_it() {
    let state = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    let cases = [
        ("/remux/session", r#"{"imdb":"tt0000001","playable":{"h264":"high"}}"#, "expected u16"),
        ("/remux/session", r#"{"imdb":"tt0000001","title":{"type":"tv"}}"#, "unknown field `title`"),
        ("/remux/releases", r#"{"imdb":"tt0000001","playable":{"hevcMain":-1}}"#, "expected u16"),
    ];
    for (path, body, said) in cases {
        let r = call(&state, "POST", path, None, body).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{path} {body}");
        let detail = r.json()["detail"].as_str().unwrap().to_string();
        assert!(detail.contains(said), "{path} {body}: {detail}");
    }
}

#[tokio::test]
async fn the_scan_route_wants_its_key_and_a_whole_episode() {
    let off = test_state("http://127.0.0.1:9", 2, Duration::from_secs(600));
    let r = scan(&off, SEGMENTS_KEY, r#"{"imdb":"tt0000020","season":1,"episode":1}"#).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND, "no PCM-capable ffmpeg, no route");

    let state = segments_state("http://127.0.0.1:9");
    let ep1 = r#"{"imdb":"tt0000020","season":1,"episode":1}"#;
    assert_eq!(scan(&state, "wrong", ep1).await.status, StatusCode::UNAUTHORIZED);
    let r = call(&state, "POST", "/remux/segments/scan", None, ep1).await;
    assert_eq!(r.status, StatusCode::UNAUTHORIZED, "no key at all");
    for bad in [r#"{"imdb":"tt0000020","season":1}"#, r#"{"imdb":"x","season":1,"episode":1}"#, "{"] {
        assert_eq!(scan(&state, SEGMENTS_KEY, bad).await.status, StatusCode::BAD_REQUEST, "{bad}");
    }

    let get = |path: &'static str| {
        let state = state.clone();
        async move { call(&state, "GET", path, None, "").await }
    };
    let r = get("/remux/segments/tt0000020/1/1").await;
    assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::NOT_FOUND, "unknown".into()));
    assert_eq!(get("/remux/segments/../1/1").await.status, StatusCode::NOT_FOUND);

    // Nothing runs the queue here, so a scan stays queued.
    let r = scan(&state, SEGMENTS_KEY, ep1).await;
    assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::ACCEPTED, "queued".into()));
    assert_eq!(scan(&state, SEGMENTS_KEY, ep1).await.json()["status"], "queued", "de-duplicated");
    let r = get("/remux/segments/tt0000020/1/1").await;
    assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::ACCEPTED, "pending".into()));
    for e in 2..=32 {
        let body = format!(r#"{{"imdb":"tt0000020","season":1,"episode":{e}}}"#);
        assert_eq!(scan(&state, SEGMENTS_KEY, &body).await.status, StatusCode::ACCEPTED);
    }
    let r = scan(&state, SEGMENTS_KEY, r#"{"imdb":"tt0000020","season":1,"episode":33}"#).await;
    assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::SERVICE_UNAVAILABLE, "busy".into()));
}

/// The read credential is HMAC-SHA256(SEGMENTS_KEY, "den-remux/segments-read") in hex; den-edge's skipdb tests pin
/// the same vector, so the two cannot drift apart unnoticed.
#[test]
fn the_segment_read_token_is_the_one_den_edge_sends() {
    assert_eq!(
        crate::auth::segments_read_token("test-segments-key"),
        "c656ffe8a477c793b0dd5308f2aaf68aab202c2773a3c587d5fc42c478b205c3"
    );
}

/// A state with one stored result (`tt0000030` S1E1), one pending scan (S1E2) and nothing for S1E3.
async fn segments_with_results(require_auth: bool, key: Option<&str>) -> Arc<AppState> {
    let mut cfg = test_config("http://127.0.0.1:9", 2, Duration::from_secs(600), Some(SCOUT_KEY));
    cfg.segments_key = key.map(String::from);
    cfg.segments_read_require_auth = require_auth;
    let state = state_from(cfg);
    state.segments_ffmpeg.store(true, Relaxed);
    let stored = crate::segments::Stored {
        imdb: "tt0000030".into(),
        season: 1,
        episode: 1,
        duration: 2700.0,
        intro: Some(crate::segments::Span { start: 60.0, end: 150.5 }),
        credits: None,
        method: "fingerprint-v3".into(),
        scanned_at: 1_700_000_000,
    };
    let dir = state.cfg.scratch_dir.join("segments");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("tt0000030-1-1.json"), serde_json::to_vec(&stored).unwrap()).unwrap();
    let ep2 = crate::segments::Episode { imdb: "tt0000030".into(), season: 1, episode: 2 };
    assert!(state.segments.enqueue(ep2, 300, None).is_some());
    state
}

async fn read_segments(state: &Arc<AppState>, path: &str, credential: Option<&str>) -> Reply {
    let headers: Vec<(&str, &str)> = credential.map(|c| ("x-den-segments-read", c)).into_iter().collect();
    call_with(state, "GET", path, None, &headers, "").await
}

const STORED: &str = "/remux/segments/tt0000030/1/1";
const PENDING: &str = "/remux/segments/tt0000030/1/2";
const UNKNOWN: &str = "/remux/segments/tt0000030/1/3";

/// With `SEGMENTS_READ_REQUIRE_AUTH` on, a read without den-edge's credential — none, a wrong one, the scan key itself,
/// a token one character off — is the same 401 for a stored, a pending, an unknown and a malformed episode: status,
/// headers and body alike, so nothing about which episodes this household asked for can be read off it.
#[tokio::test]
async fn a_required_segment_read_refuses_every_episode_alike_without_the_credential() {
    let state = segments_with_results(true, Some(SEGMENTS_KEY)).await;
    let token = crate::auth::segments_read_token(SEGMENTS_KEY);
    let mut off_by_one = token.clone();
    off_by_one.replace_range(..1, if token.starts_with('0') { "1" } else { "0" });
    let mut refusals = Vec::new();
    for path in [STORED, PENDING, UNKNOWN, "/remux/segments/../1/1", "/remux/segments/x"] {
        for credential in [None, Some("wrong"), Some(SEGMENTS_KEY), Some(off_by_one.as_str()), Some("")] {
            let r = read_segments(&state, path, credential).await;
            assert_eq!(r.status, StatusCode::UNAUTHORIZED, "{path} {credential:?}");
            assert_eq!(r.json(), serde_json::json!({"status": "unauthorized"}), "{path} {credential:?}");
            refusals.push((r.headers, r.body));
        }
    }
    // The scan route's header is not a read credential either.
    let r = call_with(&state, "GET", STORED, None, &[("x-den-segments-key", SEGMENTS_KEY)], "").await;
    refusals.push((r.headers, r.body));
    assert!(refusals.windows(2).all(|w| w[0] == w[1]), "every refusal is byte-for-byte the same");

    // The credential: each answer as it was, less `scanned_at`.
    let r = read_segments(&state, STORED, Some(&token)).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(
        r.json(),
        serde_json::json!({
            "duration": 2700.0, "intro": {"start": 60.0, "end": 150.5}, "credits": null, "method": "fingerprint-v3"
        })
    );
    let r = read_segments(&state, PENDING, Some(&token)).await;
    assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::ACCEPTED, "pending".into()));
    let r = read_segments(&state, UNKNOWN, Some(&token)).await;
    assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::NOT_FOUND, "unknown".into()));

    // Required with no SEGMENTS_KEY configured: no credential can be right.
    let keyless = segments_with_results(true, None).await;
    assert_eq!(read_segments(&keyless, STORED, Some(&token)).await.status, StatusCode::UNAUTHORIZED);
    assert_eq!(read_segments(&keyless, STORED, Some("")).await.status, StatusCode::UNAUTHORIZED);
}

/// Off (the default, while older den-edge releases send no credential), reads answer as they did whatever is sent —
/// only `scanned_at` is gone.
#[tokio::test]
async fn an_unrequired_segment_read_answers_with_or_without_a_credential() {
    let state = segments_with_results(false, Some(SEGMENTS_KEY)).await;
    let token = crate::auth::segments_read_token(SEGMENTS_KEY);
    for credential in [None, Some("wrong"), Some(token.as_str())] {
        let r = read_segments(&state, STORED, credential).await;
        assert_eq!(r.status, StatusCode::OK, "{credential:?}");
        assert!(r.json().get("scanned_at").is_none(), "{}", r.text());
        assert_eq!(r.json()["intro"]["start"], 60.0);
        let r = read_segments(&state, PENDING, credential).await;
        assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::ACCEPTED, "pending".into()));
        let r = read_segments(&state, UNKNOWN, credential).await;
        assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::NOT_FOUND, "unknown".into()));
    }
    assert!(!crate::startup_line(&state).contains("segments_read=auth"));
    let required = segments_with_results(true, Some(SEGMENTS_KEY)).await;
    assert!(
        crate::startup_line(&required).contains(" segments_read=auth"),
        "{}",
        crate::startup_line(&required)
    );
}

#[test]
fn segment_reads_are_required_only_when_the_flag_is_set() {
    let cfg = |v: Option<&str>| {
        let v = v.map(str::to_owned);
        crate::config::Config::from_lookup(move |k| {
            (k == "SEGMENTS_READ_REQUIRE_AUTH").then(|| v.clone()).flatten()
        })
        .segments_read_require_auth
    };
    assert!(!cfg(None));
    assert!(!cfg(Some("")));
    assert!(!cfg(Some("0")));
    assert!(cfg(Some("1")));
}

#[tokio::test]
async fn a_scan_is_accepted_with_a_valid_scout_install_and_no_key() {
    let origin = "http://127.0.0.1:9";
    let mut cfg = test_config(origin, 2, Duration::from_secs(600), Some(SCOUT_KEY));
    cfg.scout_install_url = None;
    let state = state_from(cfg);
    state.segments_ffmpeg.store(true, Relaxed);
    let secret = format!("{origin}/sealed-install-config");
    let body = |scout: &str| format!(r#"{{"imdb":"tt0000020","season":1,"episode":1,"scout":"{scout}"}}"#);

    let r = call(&state, "POST", "/remux/segments/scan", None, &body(&secret)).await;
    assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::ACCEPTED, "queued".into()));
    assert!(!r.text().contains("sealed-install-config"), "the install is not echoed");

    // A second install for the same episode does not replace the first.
    let other = body(&format!("{origin}/another-install"));
    let r = call(&state, "POST", "/remux/segments/scan", None, &other).await;
    assert_eq!(r.json()["status"], "queued", "de-duplicated by episode");
    let (ep, install) = state.segments.take_for_test().await;
    assert_eq!(ep.episode, 1);
    assert_eq!(install.as_deref(), Some(secret.as_str()), "first install kept");

    // Nothing the scan wrote can hold it: results are written only by a finished scan, from Stored's fields.
    let dir = state.cfg.scratch_dir.join("segments");
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            let text = std::fs::read_to_string(e.path()).unwrap_or_default();
            assert!(!text.contains("sealed-install-config"), "{:?}", e.path());
        }
    }

    // Outside SCOUT_ORIGINS: refused, and nothing queued.
    let foreign = body("http://10.9.9.9:8080/cfg").replace(r#""episode":1"#, r#""episode":5"#);
    let r = call(&state, "POST", "/remux/segments/scan", None, &foreign).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert_eq!(r.json()["error"], "bad_scout");
    let ep5 = crate::segments::Episode { imdb: "tt0000020".into(), season: 1, episode: 5 };
    assert!(state.segments.pending(&ep5).is_none());

    // Neither a key nor a scout.
    let none = r#"{"imdb":"tt0000020","season":1,"episode":1}"#;
    assert_eq!(
        call(&state, "POST", "/remux/segments/scan", None, none).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(scan(&state, "wrong", none).await.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_keyed_scan_without_any_install_is_refused_before_it_queues() {
    let mut cfg = test_config("http://127.0.0.1:9", 2, Duration::from_secs(600), Some(SCOUT_KEY));
    cfg.segments_key = Some(SEGMENTS_KEY.into());
    cfg.scout_install_url = None;
    cfg.segments_daily_cap = 1;
    let state = state_from(cfg);
    state.segments_ffmpeg.store(true, Relaxed);
    for e in 1..=3 {
        let body = format!(r#"{{"imdb":"tt0000020","season":1,"episode":{e}}}"#);
        let r = scan(&state, SEGMENTS_KEY, &body).await;
        assert_eq!(
            (r.status, r.json()["status"].clone()),
            (StatusCode::UNPROCESSABLE_ENTITY, "no_install".into())
        );
    }
    let ep = crate::segments::Episode { imdb: "tt0000020".into(), season: 1, episode: 1 };
    assert!(state.segments.pending(&ep).is_none(), "never queued");
}

/// Real ffmpeg: episode 1 is scanned with episode 2 as its sibling (there is no 3), the shared theme found at each
/// one's own offset, the shared end music anchored to the end of each file, and both results stored.
#[tokio::test]
#[ignore = "needs ffmpeg"]
async fn a_scan_finds_the_intro_and_credits_two_episodes_share() {
    let origin = origin().await;
    let state = segments_state(&origin);
    assert!(crate::segments::check_ffmpeg(&state.cfg.ffmpeg).await, "this ffmpeg can't write PCM to a pipe");
    tokio::spawn(crate::segments::worker(state.clone()));
    let r = scan(&state, SEGMENTS_KEY, r#"{"imdb":"tt0000020","season":1,"episode":1}"#).await;
    assert_eq!(r.status, StatusCode::ACCEPTED);
    let began = Instant::now();
    let found = loop {
        let r = call(&state, "GET", "/remux/segments/tt0000020/1/1", None, "").await;
        if r.status == StatusCode::OK {
            break r.json();
        }
        assert_eq!(r.status, StatusCode::ACCEPTED, "{}", r.text());
        assert!(began.elapsed() < Duration::from_secs(60), "the scan never finished");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let near = |v: &serde_json::Value, want: f64| {
        let got = v.as_f64().unwrap();
        assert!((got - want).abs() < 1.5, "{got} is not about {want}");
    };
    // segments-a.mkv: theme at 6–31 s; segments-b.mkv: at 14–39 s. Chromaprint omits its 2.6 s
    // analysis tail, which the current fingerprint format restores before exposing the endpoints.
    assert_eq!(found["method"], "fingerprint-v3");
    near(&found["duration"], 200.0);
    near(&found["intro"]["start"], 6.0);
    near(&found["intro"]["end"], 33.6);
    near(&found["credits"]["start"], 165.0);
    assert_eq!(found["credits"]["end"], found["duration"], "credits to the end of the file end there");
    let r = call(&state, "GET", "/remux/segments/tt0000020/1/2", None, "").await;
    assert_eq!(r.status, StatusCode::OK, "the sibling is stored too: {}", r.text());
    let sibling = r.json();
    near(&sibling["intro"]["start"], 14.0);
    near(&sibling["intro"]["end"], 41.6);
    near(&sibling["credits"]["start"], 165.0);
    let r = scan(&state, SEGMENTS_KEY, r#"{"imdb":"tt0000020","season":1,"episode":2}"#).await;
    assert_eq!(r.json()["status"], "done");
    assert!(state.cfg.scratch_dir.join("segments/tt0000020-1.season.json").exists());
}

/// Real ffmpeg: a scan asked while a viewer plays its episode (Scout saw the play redirect) reads nothing of it past
/// the head its play URL was opened with until the play is over, while it waits in the queue; then it scans as any
/// other.
#[tokio::test]
#[ignore = "needs ffmpeg"]
async fn a_scan_does_not_read_an_episode_while_it_is_played() {
    let origin = origin().await;
    let state = segments_state(&origin);
    assert!(crate::segments::check_ffmpeg(&state.cfg.ffmpeg).await, "this ffmpeg can't write PCM to a pipe");
    tokio::spawn(crate::segments::worker(state.clone()));
    let played = crate::segments::Episode { imdb: "tt0000021".into(), season: 1, episode: 1 };
    state.segments.note_play("tt0000021", 1, 1);
    let r = scan(&state, SEGMENTS_KEY, r#"{"imdb":"tt0000021","season":1,"episode":1}"#).await;
    assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::ACCEPTED, "queued".into()));

    let began = Instant::now();
    let held = loop {
        if let Some(held) = state.segments.held_for_test().pop() {
            break held;
        }
        assert!(began.elapsed() < Duration::from_secs(30), "the scan was never held");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!((&held.0, &held.1.playing), (&played, &played));
    assert!((held.1.runtime.as_secs_f64() - 200.0).abs() < 1.5, "the play lasts the release's runtime");
    let read_while_held = METERED_BYTES.load(Relaxed);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(METERED_BYTES.load(Relaxed), read_while_held, "a held scan reads nothing more");
    assert!(
        read_while_held <= crate::scout::HEAD_BYTES + 128 * 1024,
        "only the head and the probe were read while the episode is played: {read_while_held} bytes"
    );
    let r = call(&state, "GET", "/remux/segments/tt0000021/1/1", None, "").await;
    assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::ACCEPTED, "pending".into()));

    state.segments.end_play_for_test(&played);
    let began = Instant::now();
    let found = loop {
        let r = call(&state, "GET", "/remux/segments/tt0000021/1/1", None, "").await;
        if r.status == StatusCode::OK {
            break r.json();
        }
        assert_eq!(r.status, StatusCode::ACCEPTED, "{}", r.text());
        assert!(began.elapsed() < Duration::from_secs(60), "the scan never ran once the play was over");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!((found["intro"]["start"].as_f64().unwrap() - 6.0).abs() < 1.5, "{found}");
    assert!(
        METERED_BYTES.load(Relaxed) > 1_000_000,
        "both episodes' windows were read once the play was over"
    );
}

/// A scan of an episode a Remux session is playing is put off before Scout is asked anything. Listing and opening a
/// release first resolved a play link and read the release's head from the debrid once a minute for as long as the
/// episode played, beside the session reading the same release.
#[tokio::test]
async fn a_scan_held_by_a_remux_session_asks_scout_nothing() {
    let origin = origin().await;
    // The scan's install: a listener no one has connected to, so any request the scan makes is a connection.
    let install = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = test_config(&origin, 2, Duration::from_secs(600), None);
    cfg.segments_key = Some(SEGMENTS_KEY.into());
    cfg.scout_install_url = Some(format!("http://{}/cfg", install.local_addr().unwrap()));
    let state = state_from(cfg);
    state.segments_ffmpeg.store(true, Relaxed);
    let cookie = login(&state, "phone-key").await;
    let body = format!(r#"{{"imdb":"tt0000004","season":1,"episode":2,"scout":"{origin}/cfg"}}"#);
    let r = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());

    let asked = Arc::new(AtomicU32::new(0));
    let counted = asked.clone();
    tokio::spawn(async move {
        while install.accept().await.is_ok() {
            counted.fetch_add(1, Relaxed);
        }
    });
    tokio::spawn(crate::segments::worker(state.clone()));
    let r = scan(&state, SEGMENTS_KEY, r#"{"imdb":"tt0000004","season":1,"episode":2}"#).await;
    assert_eq!((r.status, r.json()["status"].clone()), (StatusCode::ACCEPTED, "queued".into()));

    let began = Instant::now();
    let held = loop {
        if let Some(held) = state.segments.held_for_test().pop() {
            break held;
        }
        assert!(began.elapsed() < Duration::from_secs(10), "the scan was never held");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(held.0.episode, 2);
    assert!(held.1.runtime > Duration::ZERO, "the hold lasts the session's runtime");
    assert_eq!(asked.load(Relaxed), 0, "Scout was asked for a scan the session holds");
    state.end_all("test").await;
}

// ---- an expired source ------------------------------------------------------------------------------

async fn failed_source_session() -> (FakeScout, Arc<AppState>, Arc<crate::session::Session>) {
    let origin = origin_counting().await;
    let state = test_state(&origin.url, 2, Duration::from_secs(600));
    let (sid, _) = resumable(&state, &origin.url, "tt0000001", "").await;
    let session = state.session(&sid).unwrap();
    session.fail_source_for_test();
    (origin, state, session)
}

fn local_origin_response(response: Response<OriginBody>) -> Response<crate::httputil::Body> {
    response.map(|body| body.map_err(|never: Infallible| match never {}).boxed())
}

async fn held_renewal_response(init: bool) {
    let (origin, state, session) = failed_source_session().await;
    let calls = Arc::new(AtomicU32::new(0));
    let observed = calls.clone();
    let mut local = den_http::Local::default();
    local
        .add(
            &origin.url,
            Arc::new(move |_| {
                let observed = observed.clone();
                Box::pin(async move {
                    observed.fetch_add(1, Relaxed);
                    std::future::pending().await
                })
            }),
        )
        .unwrap();
    assert!(state.local_scout.set(local).is_ok());

    tokio::time::pause();
    let request = {
        let (state, session) = (state.clone(), session.clone());
        tokio::spawn(async move {
            if init {
                session.serve_init(&state, false, &hyper::HeaderMap::new()).await
            } else {
                session.serve_segment(&state, 0, false, &hyper::HeaderMap::new()).await
            }
        })
    };
    while calls.load(Relaxed) == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_secs(21)).await;
    let response = request.await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers().get("retry-after").unwrap(), "2");
    assert!(!session.source_renewed_for_test(), "a timed-out fetch published no replacement");
    tokio::time::resume();
    state.end_all("test").await;
}

#[tokio::test]
async fn segment_and_init_share_their_twenty_second_budget_with_source_renewal() {
    held_renewal_response(false).await;
    held_renewal_response(true).await;
}

#[tokio::test]
async fn cancelling_a_source_renewal_leaves_the_next_waiter_able_to_publish_it() {
    let (origin, state, session) = failed_source_session().await;
    let calls = Arc::new(AtomicU32::new(0));
    let observed = calls.clone();
    let (scout, files) = (origin.scout, origin.files);
    let mut local = den_http::Local::default();
    local
        .add(
            &origin.url,
            Arc::new(move |request| {
                let observed = observed.clone();
                Box::pin(async move {
                    if observed.fetch_add(1, Relaxed) == 0 {
                        return std::future::pending().await;
                    }
                    local_origin_response(origin_handle(scout, files, request).await)
                })
            }),
        )
        .unwrap();
    assert!(state.local_scout.set(local).is_ok());

    let first = {
        let (state, session) = (state.clone(), session.clone());
        tokio::spawn(async move {
            session.renew_source_for_test(&state, Instant::now() + Duration::from_secs(20)).await
        })
    };
    while calls.load(Relaxed) == 0 {
        tokio::task::yield_now().await;
    }
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    assert!(!session.source_renewed_for_test());

    assert!(session.renew_source_for_test(&state, Instant::now() + Duration::from_secs(20)).await);
    assert!(session.source_renewed_for_test());
    assert_eq!(calls.load(Relaxed), 2, "the cancelled attempt was retried exactly once");
    state.end_all("test").await;
}

#[tokio::test]
async fn a_failed_ticket_replans_through_the_provider_listing_before_publication() {
    let (origin, state, session) = failed_source_session().await;
    let plays = Arc::new(AtomicU32::new(0));
    let lists = Arc::new(AtomicU32::new(0));
    let (seen_plays, seen_lists) = (plays.clone(), lists.clone());
    let (scout, files) = (origin.scout, origin.files);
    let mut local = den_http::Local::default();
    local
        .add(
            &origin.url,
            Arc::new(move |request| {
                let path = request.uri().path().to_owned();
                let (seen_plays, seen_lists) = (seen_plays.clone(), seen_lists.clone());
                Box::pin(async move {
                    if path.starts_with("/p/") && seen_plays.fetch_add(1, Relaxed) == 0 {
                        return local_origin_response(origin_full(502, "expired"));
                    }
                    if path.contains("/stream/movie/") {
                        seen_lists.fetch_add(1, Relaxed);
                    }
                    local_origin_response(origin_handle(scout, files, request).await)
                })
            }),
        )
        .unwrap();
    assert!(state.local_scout.set(local).is_ok());

    assert!(session.renew_source_for_test(&state, Instant::now() + Duration::from_secs(20)).await);
    assert!(session.source_renewed_for_test());
    assert_eq!(plays.load(Relaxed), 2, "expired ticket then the relisted ticket");
    assert_eq!(lists.load(Relaxed), 1, "one bounded provider fallback");
    state.end_all("test").await;
}

#[tokio::test]
async fn source_failure_stays_retryable_and_only_a_usable_replacement_marks_success() {
    let (origin, state, session) = failed_source_session().await;
    let fail = Arc::new(AtomicBool::new(true));
    let failing = fail.clone();
    let (scout, files) = (origin.scout, origin.files);
    let mut local = den_http::Local::default();
    local
        .add(
            &origin.url,
            Arc::new(move |request| {
                let failing = failing.clone();
                Box::pin(async move {
                    if failing.load(Relaxed) {
                        local_origin_response(origin_full(502, "unavailable"))
                    } else {
                        local_origin_response(origin_handle(scout, files, request).await)
                    }
                })
            }),
        )
        .unwrap();
    assert!(state.local_scout.set(local).is_ok());

    assert!(!session.renew_source_for_test(&state, Instant::now() + Duration::from_secs(20)).await);
    assert!(!session.source_renewed_for_test());
    fail.store(false, Relaxed);
    assert!(session.renew_source_for_test(&state, Instant::now() + Duration::from_secs(20)).await);
    assert!(session.source_renewed_for_test());
    state.end_all("test").await;
}

#[tokio::test]
async fn renewal_to_a_different_file_ends_the_session_and_its_durable_record() {
    let (origin, state, session) = failed_source_session().await;
    let sid = session.sid.clone();
    let record = session.dir.join(crate::resume::RECORD_FILE);
    assert!(record.exists());
    let files = origin.files;
    let mut local = den_http::Local::default();
    local
        .add(
            &origin.url,
            Arc::new(move |_| {
                Box::pin(async move {
                    let mut response = origin_full(302, "");
                    response.headers_mut().insert(
                        hyper::header::LOCATION,
                        format!("http://{files}/f/hevc.mkv").parse().unwrap(),
                    );
                    local_origin_response(response)
                })
            }),
        )
        .unwrap();
    assert!(state.local_scout.set(local).is_ok());

    let response = session.serve_segment(&state, 0, false, &hyper::HeaderMap::new()).await;
    assert_eq!(response.status(), StatusCode::GONE);
    assert!(state.session(&sid).is_none());
    assert!(!record.exists(), "an unsafe session cannot be revived after restart");
}

#[tokio::test]
async fn a_cached_segment_does_not_wait_for_an_unrelated_source_renewal() {
    let (origin, state, session) = failed_source_session().await;
    session.cache_segment_for_test(0);
    let calls = Arc::new(AtomicU32::new(0));
    let observed = calls.clone();
    let mut local = den_http::Local::default();
    local
        .add(
            &origin.url,
            Arc::new(move |_| {
                let observed = observed.clone();
                Box::pin(async move {
                    observed.fetch_add(1, Relaxed);
                    std::future::pending().await
                })
            }),
        )
        .unwrap();
    assert!(state.local_scout.set(local).is_ok());

    let response = session.serve_segment(&state, 0, false, &hyper::HeaderMap::new()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), "cached segment");
    assert_eq!(calls.load(Relaxed), 0, "usable bytes need no renewal");
    state.end_all("test").await;
}

/// Serving a segment several windows ahead must keep the recent tail on disk so an AirPlay handoff at the
/// actual playhead (behind the phone's read-ahead buffer) serves from scratch instead of restarting ffmpeg.
#[tokio::test]
async fn pruning_keeps_recent_segments_behind_read_ahead_for_airplay_handoff() {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let cookie = login(&state, "phone-key").await;
    let r = call(&state, "POST", "/remux/session", Some(&cookie), r#"{"imdb":"tt0000015"}"#).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let session = state.sessions().values().next().cloned().expect("session");
    assert!(session.segments.len() >= 5, "fixture needs at least 5 segments");
    for seg in 0..5 {
        session.cache_segment_for_test(seg);
    }

    let ahead = session.serve_segment(&state, 4, false, &hyper::HeaderMap::new()).await;
    assert_eq!(ahead.status(), StatusCode::OK);
    let handoff = session.serve_segment(&state, 0, false, &hyper::HeaderMap::new()).await;
    assert_eq!(handoff.status(), StatusCode::OK);
    assert_eq!(state.jobs_started.load(Relaxed), 0, "segment 0 stayed cached behind seg 4");
    state.end_all("test").await;
}

// ---- a restart --------------------------------------------------------------------------------------

/// A second process over `old`'s scratch, after `old` has shut down as `finish` does and the new one has started as
/// `init` does.
async fn restarted(old: &Arc<AppState>, origin: &str) -> Arc<AppState> {
    old.suspend_all().await;
    let mut cfg = test_config(origin, 2, Duration::from_secs(600), Some(SCOUT_KEY));
    let _ = std::fs::remove_dir_all(&cfg.scratch_dir);
    cfg.scratch_dir = old.cfg.scratch_dir.clone();
    let new = state_from(cfg);
    new.take_up_scratch();
    new
}

/// An install's session of `imdb`: its sid and its master playlist's path.
async fn resumable(state: &Arc<AppState>, origin: &str, imdb: &str, extra: &str) -> (String, String) {
    let body = format!(r#"{{"imdb":"{imdb}","scout":"{origin}/cfg"{extra}}}"#);
    let r = call(state, "POST", "/remux/session", None, &body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    (j["sid"].as_str().unwrap().to_string(), j["playlist"].as_str().unwrap().to_string())
}

/// What a player holds — the playlists, cut for where it resumed — is what the next process serves, from the session's
/// record alone: many requests arriving at once rebuild it once, and nothing is asked of scout. A forged signature
/// finds nothing to rebuild.
#[tokio::test]
async fn a_session_is_rebuilt_after_a_restart_with_the_playlists_its_player_holds() {
    let origin = origin().await;
    let a = test_state(&origin, 2, Duration::from_secs(600));
    let (sid, master_url) = resumable(&a, &origin, "tt0000040", r#","startAt":9"#).await;
    let media_url = master_url.replace("master.m3u8", "media.m3u8");
    let master = call(&a, "GET", &master_url, None, "").await.text();
    let media = call(&a, "GET", &media_url, None, "").await.text();
    assert!(media.contains("#EXT-X-START:TIME-OFFSET=9"), "{media}");
    let asked = resume_calls("40");

    let b = restarted(&a, &origin).await;
    assert!(b.session(&sid).is_none());
    let replies: Vec<_> = (0..8)
        .map(|k| {
            let (b, url) = (b.clone(), if k % 2 == 0 { master_url.clone() } else { media_url.clone() });
            tokio::spawn(async move { call(&b, "GET", &url, None, "").await })
        })
        .collect();
    for (k, reply) in replies.into_iter().enumerate() {
        let r = reply.await.unwrap();
        assert_eq!(r.status, StatusCode::OK, "{}", r.text());
        assert_eq!(&r.text(), if k % 2 == 0 { &master } else { &media }, "the playlist the player holds");
    }
    assert_eq!(b.sessions().len(), 1, "built once");
    assert!(!b.session(&sid).unwrap().resolved(), "serving playlists needs no release");
    assert_eq!(resume_calls("40"), asked, "nothing was asked of scout");

    let c = restarted(&b, &origin).await;
    let sig = master_url.split('/').nth(4).unwrap();
    let forged = master_url.replace(sig, "AAAAAAAAAAAAAAAAAAAAAA");
    assert_eq!(call(&c, "GET", &forged, None, "").await.status, StatusCode::NOT_FOUND);
    assert!(c.sessions().is_empty(), "a forged signature rebuilds nothing");
    let unknown = master_url.replace(&sid, "BBBBBBBBBBBBBBBBBBBBBB");
    assert_eq!(call(&c, "GET", &unknown, None, "").await.status, StatusCode::NOT_FOUND);
    assert_eq!(call(&c, "GET", &master_url, None, "").await.text(), master);
    c.end_all("test").await;
}

/// Ending a session deletes its record with its scratch, so the next process has nothing to bring back; and a record
/// whose expiry has passed is refused, and deleted, even under the signature it was made for.
#[tokio::test]
async fn an_ended_or_expired_session_is_not_brought_back() {
    let origin = origin().await;
    let a = test_state(&origin, 2, Duration::from_secs(600));
    let (_, ended) = resumable(&a, &origin, "tt0000043", "").await;
    let (sid, expiring) = resumable(&a, &origin, "tt0000043", "").await;
    assert_eq!(
        call(&a, "DELETE", &ended.replace("/master.m3u8", ""), None, "").await.status,
        StatusCode::NO_CONTENT
    );

    let b = restarted(&a, &origin).await;
    assert_eq!(call(&b, "GET", &ended, None, "").await.status, StatusCode::NOT_FOUND, "nothing to rebuild");

    let dir = b.cfg.scratch_dir.join(format!("s-{sid}"));
    let mut rec = crate::resume::read(&dir, &b.cfg.url_key, &sid).expect("its record");
    rec.exp = crate::state::unix_now() - 1;
    crate::resume::write(&dir, &b.cfg.url_key, &rec).unwrap();
    let sig = crate::auth::url_sig(&b.cfg.url_key, &sid, rec.exp);
    let expired = format!("/remux/s/{sid}/{sig}/master.m3u8");
    assert_eq!(call(&b, "GET", &expired, None, "").await.status, StatusCode::GONE);
    assert!(!dir.exists(), "an expired record is deleted");
    assert_eq!(call(&b, "GET", &expiring, None, "").await.status, StatusCode::NOT_FOUND);
    assert!(b.sessions().is_empty());
}

/// A transcode comes back as the transcode it was — the same playlists, still counted against the one GPU when it
/// runs — and, on a process without a GPU, not at all: it would never make a segment.
#[tokio::test]
async fn a_transcode_comes_back_only_where_the_gpu_does() {
    let origin = origin().await;
    let a = test_state(&origin, 2, Duration::from_secs(600));
    a.transcode_ok.store(true, Relaxed);
    let (sid, master_url) = resumable(&a, &origin, "tt0000042", r#","videoCodecs":["h264"]"#).await;
    let master = call(&a, "GET", &master_url, None, "").await.text();
    assert!(master.contains("avc1.640029"), "{master}");

    let b = restarted(&a, &origin).await;
    b.transcode_ok.store(true, Relaxed);
    assert_eq!(call(&b, "GET", &master_url, None, "").await.text(), master);
    let s = b.session(&sid).unwrap();
    assert!(s.transcoded && s.preset == crate::job::HD1080);

    let c = restarted(&b, &origin).await;
    assert_eq!(call(&c, "GET", &master_url, None, "").await.status, StatusCode::GONE);
    assert!(c.sessions().is_empty());
}

/// Revoking a guest's grant reaches the sessions an earlier process suspended, which are not in memory until a
/// player comes back for them: they end then and there, and their scratch with them, rather than coming back to play
/// on to their expiry. Another grant's suspended session is untouched. What they hold counts against
/// `SCRATCH_MAX_BYTES` from the start.
#[tokio::test]
async fn a_revoked_guest_is_not_resumed() {
    let origin = origin().await;
    let a = test_state(&origin, 6, Duration::from_secs(600));
    let mut started = Vec::new();
    for owner in ["grant:0a1b2c3d", "grant:deadbeef"] {
        let r = start_with(&a, &origin, None, &edge(owner)).await;
        assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
        let j = r.json();
        started.push((j["sid"].as_str().unwrap().to_string(), j["playlist"].as_str().unwrap().to_string()));
    }
    let b = restarted(&a, &origin).await;
    assert!(b.scratch_bytes.load(Relaxed) > 0, "the suspended sessions' scratch is counted");

    let body = r#"{"owner":"grant:0a1b2c3d"}"#;
    let r =
        call_with(&b, "POST", "/remux/admin/kill", None, &[("x-den-edge-secret", EDGE_SECRET)], body).await;
    assert_eq!(r.json(), serde_json::json!({"ended": 1}), "the suspended session counts as one ended");
    let (revoked, playlist) = &started[0];
    assert_eq!(call(&b, "GET", playlist, None, "").await.status, StatusCode::GONE);
    assert!(b.session(revoked).is_none(), "not rebuilt");
    assert!(!b.cfg.scratch_dir.join(format!("s-{revoked}")).exists(), "its scratch is gone");
    assert_eq!(
        call(&b, "GET", &started[1].1, None, "").await.status,
        StatusCode::OK,
        "another grant's resumes"
    );
    b.end_all("test").await;
}

/// A rebuilt session whose ticket no longer plays finds its release in a fresh listing by name and size. Where the
/// release named no size when it was opened, nothing proves the one found is the same file, so the session ends
/// rather than serving segments of another file under the playlist the player holds.
#[tokio::test]
async fn a_release_relisted_without_a_file_identity_ends_the_session() {
    let origin = origin().await;
    let a = test_state(&origin, 2, Duration::from_secs(600));
    let (sid, master_url) = resumable(&a, &origin, "tt0000045", "").await;
    let b = restarted(&a, &origin).await;
    let dir = b.cfg.scratch_dir.join(format!("s-{sid}"));
    let mut rec = crate::resume::read(&dir, &b.cfg.url_key, &sid).unwrap();
    rec.file_key = None;
    rec.play_url = format!("{origin}/expired-ticket");
    crate::resume::write(&dir, &b.cfg.url_key, &rec).unwrap();
    let listed = resume_calls("list 45");

    let r = call(&b, "GET", &master_url.replace("master.m3u8", "seg0.m4s"), None, "").await;
    assert_eq!(r.status, StatusCode::GONE, "{}", r.text());
    assert!(b.session(&sid).is_none(), "ended");
    assert!(!dir.join(crate::resume::RECORD_FILE).exists(), "and not to be rebuilt again");
    assert_eq!(resume_calls("list 45"), listed + 1, "the title was listed again to find it");
}

/// A fetch of a rebuilt session's release cut short — a request's deadline, a dropped connection — still counts as a
/// try: the next request within `RESOLVE_RETRY` doesn't go straight back to scout.
#[tokio::test]
async fn a_cancelled_fetch_backs_off_like_a_failed_one() {
    let origin = origin().await;
    let a = test_state(&origin, 2, Duration::from_secs(600));
    let (sid, master_url) = resumable(&a, &origin, "tt0000046", "").await;
    let b = restarted(&a, &origin).await;
    assert_eq!(call(&b, "GET", &master_url, None, "").await.status, StatusCode::OK);
    let s = b.session(&sid).unwrap();
    RESUME_HOLD_46.store(true, Relaxed);
    {
        let mut fetch = std::pin::pin!(s.resolve_again(&b));
        tokio::select! {
            done = &mut fetch => panic!("the fetch finished ({done}) though scout was holding its answer"),
            held = RESUME_HELD.acquire() => held.unwrap().forget(),
        }
    }
    let asked = resume_calls("46");
    assert!(!s.resolve_again(&b).await, "backing off");
    assert_eq!(resume_calls("46"), asked, "nothing asked of scout");
    assert!(!s.resolved());
    b.end_all("test").await;
}

/// An end cut short — a DELETE whose connection drops, a shutdown's drain running out — still leaves nothing the next
/// process could rebuild the session from: its record goes before the first thing the end waits for.
#[tokio::test]
#[ignore = "needs ffmpeg"]
async fn an_end_cut_short_never_comes_back() {
    use futures_util::FutureExt;
    let origin = origin().await;
    let a = test_state(&origin, 2, Duration::from_secs(600));
    let (sid, master_url) = resumable(&a, &origin, "tt0000044", "").await;
    let r = call(&a, "GET", &master_url.replace("master.m3u8", "init.mp4"), None, "").await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert!(a.session(&sid).unwrap().job_pid().is_some(), "its run is still reading the slow release");
    assert!(
        a.end_session(&sid, "deleted").now_or_never().is_none(),
        "the end waits on ffmpeg, and is dropped there"
    );

    let b = restarted(&a, &origin).await;
    assert_eq!(call(&b, "GET", &master_url, None, "").await.status, StatusCode::NOT_FOUND);
    assert!(b.sessions().is_empty());
}

/// The restart the owner asked for: after it, what scratch holds — `init.mp4` and every finished segment — is served
/// at once and byte for byte, with nothing asked of scout. Once the player comes within `RESUME_LEAD` segments of the
/// first one that isn't there, the release is fetched again and a run started there in the background, before the
/// player asks for it; then that segment arrives like any other.
#[tokio::test]
#[ignore = "needs ffmpeg"]
async fn after_a_restart_scratch_is_served_at_once_and_the_rest_is_made_ahead_of_need() {
    let origin = origin().await;
    let a = test_state(&origin, 2, Duration::from_secs(600));
    let (sid, master_url) = resumable(&a, &origin, "tt0000041", "").await;
    let file = |name: &str| master_url.replace("master.m3u8", name);
    let get = |state: &Arc<AppState>, name: &str| {
        let (state, url) = (state.clone(), file(name));
        async move {
            let r = call(&state, "GET", &url, None, "").await;
            assert_eq!(r.status, StatusCode::OK, "{url}: {}", r.text());
            r.body
        }
    };
    let master = get(&a, "master.m3u8").await;
    let init = get(&a, "init.mp4").await;
    let seg0 = get(&a, "seg0.m4s").await;
    let seg1 = get(&a, "seg1.m4s").await;
    let s = a.session(&sid).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while s.job_pid().is_some() {
        assert!(Instant::now() < deadline, "the run never reached the end");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let keyframes = s.info.keyframes.clone();
    drop(s);

    let b = restarted(&a, &origin).await;
    // The run had not reached 19.5 s yet: the segments from there on are not on disk.
    let dir = b.cfg.scratch_dir.join(format!("s-{sid}"));
    for g in crate::resume::adopt(&dir, &keyframes, 30.021).gops.iter().filter(|g| g.start >= 19.4) {
        std::fs::remove_file(&g.path).unwrap();
    }
    let asked = resume_calls("41");
    assert_eq!(get(&b, "master.m3u8").await, master);
    assert_eq!(get(&b, "init.mp4").await, init, "the init the player holds");
    assert_eq!(get(&b, "seg0.m4s").await, seg0, "served from scratch");
    let s = b.session(&sid).unwrap();
    assert_eq!(resume_calls("41"), asked, "nothing asked of scout for what scratch holds");
    assert!(!s.resolved() && s.job_pid().is_none(), "no release and no ffmpeg yet");

    assert_eq!(get(&b, "seg1.m4s").await, seg1);
    let missing = s.segments.iter().position(|g| g.start >= 19.4).unwrap();
    for n in 2..missing - 2 {
        get(&b, &format!("seg{n}.m4s")).await;
    }
    assert!(!s.resolved(), "nothing fetched while the first missing segment is further off");
    get(&b, &format!("seg{}.m4s", missing - 2)).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while !(s.resolved() && b.jobs_started.load(Relaxed) == 1) {
        assert!(
            Instant::now() < deadline,
            "a run for the first missing segment starts before it is asked for"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(resume_calls("41"), asked + 1, "one play URL followed, the ticket the session was made with");

    let made = get(&b, &format!("seg{missing}.m4s")).await;
    let joined = b.cfg.scratch_dir.join("resumed.mp4");
    std::fs::write(&joined, [init.as_ref(), made.as_ref()].concat()).unwrap();
    let packets = video_packets(&joined);
    let first = packets.iter().map(|(pts, _)| *pts).fold(f64::INFINITY, f64::min);
    let seg = s.segments[missing];
    // ffmpeg 8's one-GOP seek rewind, as `end_to_end` allows it locally; the image's ffmpeg lands exactly.
    let before = keyframes.iter().copied().filter(|k| *k < seg.start - 0.05).fold(0.0, f64::max);
    let rewound = ffmpeg_major() == Some(8) && (first - before).abs() < 0.05;
    assert!((first - seg.start).abs() < 0.05 || rewound, "it starts on its keyframe, {}: {first}", seg.start);
    assert!(packets.iter().all(|(pts, _)| *pts < seg.end - 0.01), "and ends where the next begins");
    b.end_all("test").await;
}

fn subtitle_labels(value: &serde_json::Value) -> serde_json::Value {
    serde_json::Value::Array(
        value["subtitles"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| serde_json::json!({"language":t["language"],"name":t["name"]}))
            .collect(),
    )
}

struct ResyncFixture {
    state: Arc<AppState>,
    control: String,
    created: serde_json::Value,
    requests: Arc<std::sync::Mutex<Vec<String>>>,
    started: Arc<tokio::sync::Notify>,
    dropped: Arc<AtomicBool>,
}
struct Dropped(Arc<AtomicBool>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Relaxed);
    }
}

// A real Remux session, original source probe and signed HTTP router, with only the integrated
// subtitle service substituted. Its first candidate fails, proving resync uses the selected fallback.
async fn resync_fixture(mode: u8) -> ResyncFixture {
    let origin = origin().await;
    let state = test_state(&origin, 2, Duration::from_secs(600));
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let started = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let mut local = den_http::Local::default();
    let (record, signal, flag, base) = (requests.clone(), started.clone(), dropped.clone(), origin.clone());
    local.add(&format!("{origin}/align"), Arc::new(move |req| {
        let (record, signal, flag, base) = (record.clone(), signal.clone(), flag.clone(), base.clone());
        Box::pin(async move {
            let path = req.uri().path();
            if path.starts_with("/subtitles/") {
                return crate::httputil::json(StatusCode::OK, &serde_json::json!({"subtitles":[
                    {"url":format!("{base}/align/subtitle/0.srt"),"lang":"eng"},
                    {"url":format!("{base}/align/subtitle/1.srt"),"lang":"eng","hashMatch":mode==5}
                ]}), &[]);
            }
            if path == "/subtitle/0.vtt" { return crate::httputil::not_found(); }
            let query = req.uri().query().unwrap_or("");
            if !query.contains("resync=") {
                return crate::httputil::text("text/vtt", "no-store", "WEBVTT\n\n00:00:10.000 --> 00:00:11.000\nChosen fallback\n".into());
            }
            assert_eq!(path, "/subtitle/1.vtt");
            record.lock().unwrap().push(req.uri().to_string());
            if mode == 3 {
                let _drop = Dropped(flag);
                signal.notify_one();
                std::future::pending::<()>().await;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            let sparse = mode == 1 && !query.contains("sparse=1");
            let mut response = crate::httputil::text("text/vtt", "no-store", "WEBVTT\n\n00:00:01.000 --> 00:00:02.000\nChosen fallback\n".into());
            if sparse { *response.status_mut() = StatusCode::UNPROCESSABLE_ENTITY; }
            if sparse || mode == 2 { response.headers_mut().insert("x-den-degraded", "sparse".parse().unwrap()); }
            if mode != 4 { response.headers_mut().insert("x-den-subtitle-offset-ms", "-9000".parse().unwrap()); }
            response
        })
    })).unwrap();
    assert!(state.local_scout.set(local).is_ok());
    let cookie = login(&state, "phone-key").await;
    let body = serde_json::json!({"imdb":"tt0000001","audioTrack":1,"subtitles":format!("{origin}/align"),"subtitleLanguages":["en"]}).to_string();
    let response = call(&state, "POST", "/remux/session", Some(&cookie), &body).await;
    assert_eq!(response.status, StatusCode::CREATED, "{}", response.text());
    let created = response.json();
    let control = created["subtitleResync"]["url"].as_str().unwrap().to_owned();
    ResyncFixture { state, control, created, requests, started, dropped }
}

#[tokio::test]
async fn subtitle_resync_keeps_the_session_and_chosen_candidate_coalesces_and_stages_only_vtt() {
    let f = resync_fixture(0).await;
    assert_eq!(f.created["subtitles"][0]["source"], "opensubtitles");
    assert_eq!(f.created["subtitles"][0]["resyncSupported"], true);
    let check =
        call(&f.state, "POST", &f.control, None, r#"{"rendition":0,"audioTrack":1,"checkOnly":true}"#).await;
    assert_eq!(
        check.json(),
        serde_json::json!({"supported":true,"hashMatch":false,"source":"opensubtitles"})
    );
    assert!(f.requests.lock().unwrap().is_empty(), "capability check must not align");
    let body = r#"{"rendition":0,"audioTrack":1}"#;
    let (a, b) = tokio::join!(
        call(&f.state, "POST", &f.control, None, body),
        call(&f.state, "POST", &f.control, None, body)
    );
    assert_eq!(a.status, StatusCode::OK, "{}", a.text());
    assert_eq!(a.json(), b.json());
    assert_eq!(a.json()["offsetMs"], -9000);
    assert_eq!(a.json()["viaSparse"], false);
    let requests = f.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 1);
    let url = reqwest::Url::parse(&format!("http://internal{}", requests[0])).unwrap();
    let params: std::collections::HashMap<_, _> = url.query_pairs().collect();
    assert_eq!(params.get("resync_audio").unwrap(), "a:1");
    assert!(
        params.get("resync").unwrap().contains("/play/") || params.get("resync").unwrap().contains("/p/")
    );
    assert!(!a.text().contains("resync=") && !a.text().contains("/align/") && !a.text().contains("play/"));
    let aligned = call(&f.state, "GET", a.json()["url"].as_str().unwrap(), None, "").await;
    assert_eq!(aligned.status, StatusCode::OK);
    assert_eq!(aligned.headers["x-den-subtitle-offset-ms"], "-9000");
    assert!(aligned.text().contains("00:00:01.000"));
    let original = call(&f.state, "GET", &f.control.replace("subtitle-resync", "sub0.vtt"), None, "").await;
    assert!(original.text().contains("00:00:10.000"), "failure/stale UI may retain original sidecar");
    assert!(f.state.session(f.created["sid"].as_str().unwrap()).is_some());
    f.state.end_all("test").await;
    assert_eq!(
        call(&f.state, "GET", a.json()["url"].as_str().unwrap(), None, "").await.status,
        StatusCode::GONE
    );
}

#[tokio::test]
async fn subtitle_resync_retries_only_explicit_sparse_failure_and_refuses_degraded_or_unmeasured_success() {
    for mode in [1, 2, 4, 5] {
        let f = resync_fixture(mode).await;
        let result = call(&f.state, "POST", &f.control, None, r#"{"rendition":0,"audioTrack":1}"#).await;
        if mode == 1 {
            assert_eq!(result.status, StatusCode::OK, "{}", result.text());
            assert_eq!(result.json()["viaSparse"], true);
            assert_eq!(f.requests.lock().unwrap().len(), 2);
        } else {
            assert_eq!(result.status, if mode == 5 { StatusCode::CONFLICT } else { StatusCode::BAD_GATEWAY });
            assert_eq!(f.requests.lock().unwrap().len(), if mode == 5 { 0 } else { 1 });
            let retry = call(&f.state, "POST", &f.control, None, r#"{"rendition":0,"audioTrack":1}"#).await;
            assert_eq!(retry.status, result.status);
            assert_eq!(
                f.requests.lock().unwrap().len(),
                if mode == 5 { 0 } else { 1 },
                "failed operation cooldown"
            );
        }
        f.state.end_all("test").await;
    }
}

#[tokio::test]
async fn subtitle_resync_rejects_arbitrary_sources_wrong_audio_and_unsigned_sessions() {
    let f = resync_fixture(0).await;
    for body in [
        r#"{"rendition":0,"audioTrack":0}"#,
        r#"{"rendition":8,"audioTrack":1}"#,
        r#"{"rendition":0,"audioTrack":1,"source":"http://169.254.169.254/"}"#,
        r#"{"rendition":0,"audioTrack":1,"checkOnly":"true"}"#,
    ] {
        assert_eq!(call(&f.state, "POST", &f.control, None, body).await.status, StatusCode::BAD_REQUEST);
    }
    assert_eq!(
        call(
            &f.state,
            "POST",
            &format!("{}?source=secret", f.control),
            None,
            r#"{"rendition":0,"audioTrack":1}"#
        )
        .await
        .status,
        StatusCode::BAD_REQUEST
    );
    let wrong = f.control.replace(f.created["sid"].as_str().unwrap(), "aaaaaaaaaaaaaaaaaaaaaa");
    assert_eq!(
        call(&f.state, "POST", &wrong, None, r#"{"rendition":0,"audioTrack":1}"#).await.status,
        StatusCode::NOT_FOUND
    );
    assert!(f.requests.lock().unwrap().is_empty());
    f.state.end_all("test").await;
}

#[tokio::test]
async fn ending_session_cancels_inprocess_alignment_and_never_publishes_a_sidecar() {
    let f = resync_fixture(3).await;
    let state = f.state.clone();
    let control = f.control.clone();
    let task = tokio::spawn(async move {
        call(&state, "POST", &control, None, r#"{"rendition":0,"audioTrack":1}"#).await
    });
    tokio::time::timeout(Duration::from_secs(5), f.started.notified()).await.unwrap();
    f.state.end_all("test").await;
    let result = tokio::time::timeout(Duration::from_secs(2), task).await.unwrap().unwrap();
    assert_eq!(result.status, StatusCode::GONE);
    assert!(f.dropped.load(Relaxed), "dropping integrated alignment also drops its subprocess guards");
    assert_eq!(
        call(&f.state, "GET", &f.control.replace("subtitle-resync", "sub0.aligned.vtt"), None, "")
            .await
            .status,
        StatusCode::GONE
    );
}

#[tokio::test]
async fn subtitle_resync_deadline_drops_pending_alignment_without_ending_playback() {
    let f = resync_fixture(3).await;
    let state = f.state.clone();
    let control = f.control.clone();
    let task = tokio::spawn(async move {
        call(&state, "POST", &control, None, r#"{"rendition":0,"audioTrack":1}"#).await
    });
    tokio::time::timeout(Duration::from_secs(5), f.started.notified()).await.unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(121)).await;
    let result = task.await.unwrap();
    tokio::time::resume();
    assert_eq!(result.status, StatusCode::BAD_GATEWAY);
    assert!(f.dropped.load(Relaxed));
    let retry = tokio::time::timeout(
        Duration::from_secs(2),
        call(&f.state, "POST", &f.control, None, r#"{"rendition":0,"audioTrack":1}"#),
    )
    .await
    .unwrap();
    assert_eq!(retry.status, StatusCode::BAD_GATEWAY);
    assert_eq!(f.requests.lock().unwrap().len(), 1, "timed out owner retains failure cooldown");
    assert!(f.state.session(f.created["sid"].as_str().unwrap()).is_some());
    assert_eq!(
        call(&f.state, "GET", &f.control.replace("subtitle-resync", "sub0.aligned.vtt"), None, "")
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    f.state.end_all("test").await;
}
