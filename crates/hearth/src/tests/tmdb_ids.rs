//! `tmdb:` ids end to end, through `handle`: a stream request by TMDB id is answered from the very list the `tt`
//! request built, TMDB is asked once per title, and a `tt` request never asks it at all.

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use base64::Engine;
use hyper::HeaderMap;

use super::*;

/// What the stub was asked: indexer stream lists, TMDB `external_ids`, den-edge's `/tmdb` records (and whether any
/// of those carried a key), and the broken den-edge.
#[derive(Default)]
struct Asked {
    lists: AtomicUsize,
    tmdb: AtomicUsize,
    edge: AtomicUsize,
    edge_keyed: AtomicUsize,
    broken: AtomicUsize,
}

/// The one release the indexer stub lists, as Torrentio would.
const RELEASE: &str = r#"{"streams":[{"name":"Torrentio\n1080p","title":"Film.1994.2160p.BluRay.REMUX.HEVC\n👤 50 💾 58 GB","infoHash":"0123456789abcdef0123456789abcdef01234567","fileIdx":0,"behaviorHints":{"filename":"Film.1994.2160p.BluRay.REMUX.HEVC.mkv"}}]}"#;

/// An indexer, Cinemeta, TMDB and den-edge in one loopback server, counting what it is asked. TMDB knows film 550 and
/// series 1399, and has no film 999; den-edge (`/tmdb/3/…`) holds the same records, and `/broken` is a den-edge
/// that answers every question with a 502.
async fn upstream(asked: Arc<Asked>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let asked = asked.clone();
            let service = hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                let path = req.uri().path().to_owned();
                let query = req.uri().query().unwrap_or_default().to_owned();
                let (status, body) = if path.starts_with("/broken/") {
                    asked.broken.fetch_add(1, SeqCst);
                    (502, r#"{"status":"tmdb_unreachable"}"#)
                } else if path.starts_with("/tmdb/3/") {
                    asked.edge.fetch_add(1, SeqCst);
                    if query.contains("api_key") {
                        asked.edge_keyed.fetch_add(1, SeqCst);
                    }
                    match (path.as_str(), query.as_str()) {
                        ("/tmdb/3/movie/550", "append_to_response=external_ids") => (
                            200,
                            r#"{"id":550,"imdb_id":"tt0137523","title":"Fight Club","external_ids":{"imdb_id":"tt0137523"}}"#,
                        ),
                        ("/tmdb/3/tv/1399", "append_to_response=external_ids") => {
                            (200, r#"{"id":1399,"name":"x","external_ids":{"imdb_id":"tt0944947"}}"#)
                        }
                        _ => (404, r#"{"status":"not_found"}"#),
                    }
                } else if path.contains("/external_ids") {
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
    node_with_edge(upstream, server_key, None)
}

/// `node`, with Reel's `EDGE_URL` set to `edge`.
fn node_with_edge(upstream: &str, server_key: Option<&str>, edge: Option<String>) -> Arc<Hearth> {
    let settings = || {
        let mut s = den_scout::deps::settings_from_env(|name| match name {
            "INDEXERS" => "torrentio".to_owned(),
            "TORRENTIO_URL" | "CINEMETA_URL" => upstream.to_owned(),
            _ => String::new(),
        });
        s.cache_dir = String::new();
        s
    };
    let mut reel = den_reel::Config::from_env();
    reel.tmdb_base = upstream.to_owned();
    reel.tmdb_key = server_key.map(str::to_owned);
    reel.edge_url = edge;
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
    assert_eq!(asked.edge.load(SeqCst), 0, "with no EDGE_URL only TMDB is asked");
}

#[tokio::test]
async fn with_edge_url_the_lookup_is_den_edge_s_shared_record_and_carries_no_key() {
    let asked = Arc::new(Asked::default());
    let base = upstream(asked.clone()).await;
    // A server key and an install key both exist; neither is sent to den-edge, and TMDB is not asked.
    let hearth = node_with_edge(&base, Some("server"), Some(base.clone()));
    let cfg = segment(&format!(r#"{{"scout":{SCOUT_MEMBER},"reel":{{"tmdbKey":"tm"}}}}"#));

    let (_, _, by_imdb) = fetch(&hearth, &format!("/den/{cfg}/stream/movie/tt0137523.json")).await;
    let (status, _, by_tmdb) = fetch(&hearth, &format!("/den/{cfg}/stream/movie/tmdb:550.json")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(by_tmdb, by_imdb);
    let (_, _, episode_by_tmdb) =
        fetch(&hearth, &format!("/den/{cfg}/stream/series/tmdb:1399:1:2.json")).await;
    let (_, _, episode_by_imdb) =
        fetch(&hearth, &format!("/den/{cfg}/stream/series/tt0944947:1:2.json")).await;
    assert_eq!(episode_by_tmdb, episode_by_imdb);
    assert_eq!((asked.edge.load(SeqCst), asked.tmdb.load(SeqCst)), (2, 0));
    assert_eq!(asked.edge_keyed.load(SeqCst), 0, "no TMDB key is ever sent to den-edge");
    assert_eq!(asked.lists.load(SeqCst), 2, "one list per title, shared by both id forms");

    // An install with no key and a server with none: den-edge asks with its own, so the lookup still runs.
    let keyless = node_with_edge(&base, None, Some(base.clone()));
    let bare = segment(&format!(r#"{{"scout":{SCOUT_MEMBER}}}"#));
    let (_, _, bare_by_tmdb) = fetch(&keyless, &format!("/den/{bare}/stream/movie/tmdb:550.json")).await;
    let (_, _, bare_by_imdb) = fetch(&keyless, &format!("/den/{bare}/stream/movie/tt0137523.json")).await;
    assert_eq!(bare_by_tmdb, bare_by_imdb);
    assert_eq!((asked.edge.load(SeqCst), asked.tmdb.load(SeqCst)), (3, 0));
}

#[tokio::test]
async fn a_failing_den_edge_falls_back_to_tmdb() {
    let asked = Arc::new(Asked::default());
    let base = upstream(asked.clone()).await;
    let hearth = node_with_edge(&base, Some("server"), Some(format!("{base}/broken")));
    let cfg = segment(&format!(r#"{{"scout":{SCOUT_MEMBER}}}"#));

    let (_, _, by_tmdb) = fetch(&hearth, &format!("/den/{cfg}/stream/movie/tmdb:550.json")).await;
    let (_, _, by_imdb) = fetch(&hearth, &format!("/den/{cfg}/stream/movie/tt0137523.json")).await;
    assert_eq!(by_tmdb, by_imdb);
    assert_eq!((asked.broken.load(SeqCst), asked.tmdb.load(SeqCst)), (1, 1));

    // A den-edge that does not know the title (a 404 may also be its proxy turned off) is not believed either.
    let unknown = node_with_edge(&base, Some("server"), Some(base.clone()));
    let (_, _, body) = fetch(&unknown, &format!("/den/{cfg}/stream/movie/tmdb:999.json")).await;
    assert_eq!(&body[..], br#"{"streams":[]}"#);
    assert_eq!((asked.edge.load(SeqCst), asked.tmdb.load(SeqCst)), (1, 2), "TMDB had the last word");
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
