//! `tmdb:` ids end to end, through `handle`: a stream request by TMDB id is answered from the very list the `tt`
//! request built, TMDB is asked once per title, and a `tt` request never asks it at all.

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use base64::Engine;
use hyper::HeaderMap;

use super::*;

/// What the stub was asked: indexer stream lists, and TMDB `external_ids`.
#[derive(Default)]
struct Asked {
    lists: AtomicUsize,
    tmdb: AtomicUsize,
}

/// The one release the indexer stub lists, as Torrentio would.
const RELEASE: &str = r#"{"streams":[{"name":"Torrentio\n1080p","title":"Film.1994.2160p.BluRay.REMUX.HEVC\n👤 50 💾 58 GB","infoHash":"0123456789abcdef0123456789abcdef01234567","fileIdx":0,"behaviorHints":{"filename":"Film.1994.2160p.BluRay.REMUX.HEVC.mkv"}}]}"#;

/// An indexer, Cinemeta and TMDB in one loopback server, counting what it is asked. TMDB knows film 550 and series
/// 1399, and has no film 999.
async fn upstream(asked: Arc<Asked>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let asked = asked.clone();
            let service = hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                let path = req.uri().path().to_owned();
                let (status, body) = if path.contains("/external_ids") {
                    asked.tmdb.fetch_add(1, SeqCst);
                    match path.as_str() {
                        "/movie/550/external_ids" => (200, r#"{"id":550,"imdb_id":"tt0137523"}"#),
                        "/tv/1399/external_ids" => (200, r#"{"id":1399,"imdb_id":"tt0944947"}"#),
                        _ => (404, r#"{"status_code":34}"#),
                    }
                } else if path.contains("/stream/") {
                    asked.lists.fetch_add(1, SeqCst);
                    (200, RELEASE)
                } else {
                    (200, "{}")
                };
                async move {
                    let resp = Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(http_body_util::Full::new(Bytes::from_static(body.as_bytes())))
                        .unwrap();
                    Ok::<_, std::convert::Infallible>(resp)
                }
            });
            tokio::spawn(
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service),
            );
        }
    });
    format!("http://{addr}")
}

/// A hearth whose Scout asks the stub's indexer and whose Reel asks the stub's TMDB, with `server_key` as Reel's
/// own `TMDB_KEY`.
fn node(upstream: &str, server_key: Option<&str>) -> Arc<Hearth> {
    let settings = || {
        let mut s = den_scout::deps::settings_from_env(|name| match name {
            "TORRENTIO_URL" | "CINEMETA_URL" => upstream.to_owned(),
            _ => String::new(),
        });
        s.cache_dir = String::new();
        s
    };
    let mut reel = den_reel::Config::from_env();
    reel.tmdb_base = upstream.to_owned();
    reel.tmdb_key = server_key.map(str::to_owned);
    let den = den::Den::new(None, false, Default::default(), None, "none");
    Hearth::new(
        Some(den_reel::AppState::new(reel)),
        Some(den_subtitles::AppState::new(den_subtitles::Config::from_env())),
        Some(den_remux::AppState::new(den_remux::Config::from_env())),
        Some(scout::Scout::new(settings(), settings(), &den.scout)),
        den,
        Limits::default(),
        Options::default(),
    )
}

const SCOUT_MEMBER: &str = r#"{"debrid":[{"service":"realdebrid","token":"t"}],"indexers":["torrentio"]}"#;

fn segment(json: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json)
}

/// A Den client's request (`x-request-id`), so the list is served whole rather than filtered for a stock player.
async fn fetch(hearth: &Arc<Hearth>, path: &str) -> (StatusCode, HeaderMap, Bytes) {
    let req = Request::get(path).header("x-request-id", "t").body(Empty::<Bytes>::new()).unwrap();
    let resp = handle(hearth.clone(), None, false, req).await;
    let (parts, body) = resp.into_parts();
    (parts.status, parts.headers, body.collect().await.unwrap().to_bytes())
}

#[tokio::test]
async fn a_tmdb_stream_request_is_the_tt_request_and_shares_its_list() {
    let asked = Arc::new(Asked::default());
    let hearth = node(&upstream(asked.clone()).await, None);
    // The install's own TMDB key, in its Reel member: the server has none.
    let cfg = segment(&format!(r#"{{"scout":{SCOUT_MEMBER},"reel":{{"tmdbKey":"tm"}}}}"#));

    let (status, _, by_imdb) = fetch(&hearth, &format!("/den/{cfg}/stream/movie/tt0137523.json")).await;
    assert_eq!(status, StatusCode::OK);
    let streams: serde_json::Value = serde_json::from_slice(&by_imdb).unwrap();
    assert_eq!(streams["streams"].as_array().map(Vec::len), Some(1), "{streams}");
    assert_eq!(asked.tmdb.load(SeqCst), 0, "a tt request never asks TMDB");
    assert_eq!(asked.lists.load(SeqCst), 1);

    let (status, _, by_tmdb) = fetch(&hearth, &format!("/den/{cfg}/stream/movie/tmdb:550.json")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(by_tmdb, by_imdb, "the tmdb request is answered with the tt request's list, byte for byte");
    assert_eq!(asked.lists.load(SeqCst), 1, "from the list cache the tt request filled, not a second scrape");
    assert_eq!(asked.tmdb.load(SeqCst), 1);

    let (_, _, again) = fetch(&hearth, &format!("/den/{cfg}/stream/movie/tmdb%3A550.json")).await;
    assert_eq!(again, by_imdb);
    assert_eq!(asked.tmdb.load(SeqCst), 1, "the mapping is kept");

    // The other way round, for an episode: the tmdb request builds the list, the tt one is served it.
    let (_, _, episode_by_tmdb) =
        fetch(&hearth, &format!("/den/{cfg}/stream/series/tmdb:1399:1:2.json")).await;
    let (_, _, episode_by_imdb) =
        fetch(&hearth, &format!("/den/{cfg}/stream/series/tt0944947:1:2.json")).await;
    assert_eq!(episode_by_tmdb, episode_by_imdb);
    assert_eq!((asked.lists.load(SeqCst), asked.tmdb.load(SeqCst)), (2, 2));
}

#[tokio::test]
async fn an_unknown_tmdb_id_is_an_empty_list_kept_briefly() {
    let asked = Arc::new(Asked::default());
    let hearth = node(&upstream(asked.clone()).await, None);
    let cfg = segment(&format!(r#"{{"scout":{SCOUT_MEMBER},"reel":{{"tmdbKey":"tm"}}}}"#));
    for _ in 0..2 {
        let (status, headers, body) = fetch(&hearth, &format!("/den/{cfg}/stream/movie/tmdb:999.json")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(&body[..], br#"{"streams":[]}"#);
        assert_eq!(headers["cache-control"], "public, max-age=600");
        assert_eq!(headers["access-control-allow-origin"], "*");
    }
    assert_eq!(asked.tmdb.load(SeqCst), 1, "TMDB's not-there is kept");
    assert_eq!(asked.lists.load(SeqCst), 0, "no indexer is asked for an id with no IMDb id");
    let (_, _, body) = fetch(&hearth, &format!("/den/{cfg}/subtitles/movie/tmdb:999.json")).await;
    assert_eq!(&body[..], br#"{"subtitles":[]}"#);
}

#[tokio::test]
async fn a_lookup_takes_the_server_key_and_with_none_says_it_could_not_ask() {
    let asked = Arc::new(Asked::default());
    let base = upstream(asked.clone()).await;
    // An install with no Reel member has no key of its own: with no server key either, nothing is asked.
    let cfg = segment(&format!(r#"{{"scout":{SCOUT_MEMBER}}}"#));
    let path = format!("/den/{cfg}/stream/movie/tmdb:550.json");
    let keyless = node(&base, None);
    let (status, headers, body) = fetch(&keyless, &path).await;
    assert_eq!((status, &body[..]), (StatusCode::OK, &br#"{"streams":[]}"#[..]));
    assert_eq!(headers["x-den-degraded"], "tmdb_lookup");
    assert_eq!(headers["cache-control"], "no-store");
    assert_eq!((asked.tmdb.load(SeqCst), asked.lists.load(SeqCst)), (0, 0));

    let keyed = node(&base, Some("server"));
    let (_, _, by_tmdb) = fetch(&keyed, &path).await;
    let (_, _, by_imdb) = fetch(&keyed, &format!("/den/{cfg}/stream/movie/tt0137523.json")).await;
    assert_eq!(by_tmdb, by_imdb);
    assert_eq!((asked.tmdb.load(SeqCst), asked.lists.load(SeqCst)), (1, 1));

    // Scout's own mount does not declare `tmdb:` and does not map it: the request reaches Scout as it came.
    let standalone = format!("/scout/{}/stream/movie/tmdb:551.json", segment(SCOUT_MEMBER));
    fetch(&keyed, &standalone).await;
    assert_eq!(asked.tmdb.load(SeqCst), 1);
}
