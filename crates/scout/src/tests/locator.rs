//! Source locators and the resolver each is played through: a torrent through a debrid account, a direct link as
//! the source served it. Not in the Go suite.

use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;

use crate::config::{decode_config, Config, DebridAccount, DebridService};
use crate::handler::new_handler;
use crate::locator::SourceLocator;
use crate::rank::{rank_streams, RankFilters, RawStream, GIB};
use crate::resolver::{claim, Resolver};
use crate::scrape::parse_stremio_streams;
use crate::tests::core::blob;
use crate::tests::handler::{body_str, fake_scraper, get, sealed_config, test_deps, ticket_keyring};

const H1: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const H2: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn debrid() -> Config {
    Config {
        debrid: vec![DebridAccount { service: DebridService::TorBox, token: "t".into() }],
        ..Default::default()
    }
}

fn sources_only() -> Config {
    Config { sources: vec!["https://addon.example/cfg".into()], ..Default::default() }
}

#[test]
fn a_stream_is_located_by_its_hash_its_link_or_its_hash_when_it_names_both() {
    let body = format!(
        r#"{{"streams":[
{{"name":"hash only","title":"Movie.2024.1080p.WEB-DL","infoHash":"{H1}","fileIdx":2}},
{{"name":"link only","title":"Movie.2024.2160p.WEB-DL","url":"https://cdn.example/movie.mkv","behaviorHints":{{"notWebReady":true}}}},
{{"name":"both","title":"Movie.2024.720p","infoHash":"{H2}","url":"https://cdn.example/other.mkv"}}
]}}"#
    );
    let got: Vec<SourceLocator> =
        parse_stremio_streams(body.as_bytes(), "own").into_iter().map(|s| s.locator).collect();
    assert_eq!(
        got,
        [
            SourceLocator::torrent(H1.to_owned(), Some(2)),
            SourceLocator::DirectUrl { url: "https://cdn.example/movie.mkv".into(), not_web_ready: true },
            SourceLocator::torrent(H2.to_owned(), None),
        ]
    );
}

// A link Den cannot hand a player is not a direct source: a scheme other than https, credentials, a literal
// non-public address, localhost, or a link that only plays with the source's own request headers.
#[test]
fn only_a_plain_public_https_link_is_a_direct_source() {
    let kept = ["https://cdn.example/a.mkv", "HTTPS://cdn.example/a.mkv", "https://8.8.8.8/a.mkv"];
    for url in kept {
        assert!(SourceLocator::direct_url(url, false, false).is_some(), "{url} was refused");
    }
    let refused = [
        "http://cdn.example/a.mkv",
        "magnet:?xt=urn:btih:aaaa",
        "https://user:pw@cdn.example/a.mkv",
        "https://@cdn.example/a.mkv",
        "https://127.0.0.1/a.mkv",
        "https://[::1]/a.mkv",
        "https://192.168.1.20/a.mkv",
        "https://100.101.102.103/a.mkv",
        "https://2130706433/a.mkv",
        "https://localhost/a.mkv",
        "https://den.localhost/a.mkv",
        "https:///a.mkv",
    ];
    for url in refused {
        assert!(SourceLocator::direct_url(url, false, false).is_none(), "{url} was kept");
    }
    assert!(
        SourceLocator::direct_url("https://cdn.example/a.mkv", true, false).is_none(),
        "proxyHeaders kept"
    );

    let body = r#"{"streams":[
{"name":"headers","url":"https://cdn.example/a.mkv","behaviorHints":{"proxyHeaders":{"request":{"Cookie":"x"}}}},
{"name":"plain http","url":"http://cdn.example/b.mkv"}
]}"#;
    assert!(parse_stremio_streams(body.as_bytes(), "own").is_empty(), "an unplayable link was kept");
}

// With no debrid account a torrent has nobody to play it, and a direct link plays as it is. With one, a link whose
// path names a torrent is that torrent, played through our own account as it always was.
#[test]
fn each_release_is_claimed_by_the_resolver_that_plays_it() {
    let body = format!(
        r#"{{"streams":[
{{"name":"torrent","title":"Movie.2024.1080p","infoHash":"{H1}"}},
{{"name":"playback link","title":"Movie.2024.2160p","url":"https://mf.example/playback/torbox/{H2}"}},
{{"name":"direct","title":"Movie.2024.720p","url":"https://cdn.example/movie.mp4"}}
]}}"#
    );
    let seeds = parse_stremio_streams(body.as_bytes(), "own");

    let stock = claim(&sources_only(), seeds.clone());
    let got: Vec<&str> = stock.iter().map(|s| s.locator.dedupe_key()).collect();
    assert_eq!(
        got,
        [format!("https://mf.example/playback/torbox/{H2}").as_str(), "https://cdn.example/movie.mp4"]
    );
    assert!(stock.iter().all(|s| s.cached && s.cache_known), "a direct link plays at once: {stock:?}");

    let with_account = claim(&debrid(), seeds);
    let got: Vec<&SourceLocator> = with_account.iter().map(|s| &s.locator).collect();
    assert_eq!(
        got,
        [
            &SourceLocator::torrent(H1.to_owned(), None),
            &SourceLocator::torrent(H2.to_owned(), None),
            &SourceLocator::DirectUrl { url: "https://cdn.example/movie.mp4".into(), not_web_ready: false },
        ]
    );
    assert!(
        !with_account[0].cache_known && !with_account[1].cache_known,
        "a torrent is left to the cache check"
    );

    let direct = SourceLocator::DirectUrl { url: "https://cdn.example/a.mkv".into(), not_web_ready: false };
    assert_eq!(Resolver::for_locator(&sources_only(), &direct), Some(Resolver::PassThrough));
    assert_eq!(Resolver::for_locator(&debrid(), &direct), Some(Resolver::PassThrough));
    assert_eq!(
        Resolver::for_locator(&debrid(), &SourceLocator::torrent(H1.into(), None)),
        Some(Resolver::Debrid)
    );
    assert_eq!(Resolver::for_locator(&sources_only(), &SourceLocator::torrent(H1.into(), None)), None);
}

// A config is usable with sources and no debrid account; it asks no indexer, since indexers answer only with
// torrents. A config with neither still has nothing to play from.
#[test]
fn a_config_with_sources_and_no_debrid_is_valid() {
    let c = decode_config(None, &blob(r#"{"sources":["https://addon.example/cfg/manifest.json"]}"#))
        .expect("a sources-only config decodes");
    assert!(c.debrid.is_empty(), "debrid = {:?}", c.debrid);
    assert_eq!(c.sources, ["https://addon.example/cfg"]);
    assert!(c.indexers.is_empty(), "indexers = {:?}", c.indexers);

    assert!(decode_config(None, &blob(r#"{"indexers":["torrentio"]}"#)).is_none(), "nothing to play from");
}

// Indexers are the household's choice. A config that lists them, an empty list included, asks exactly those; only a
// link built before that, which carries no `indexers` field at all, asks the operator's defaults, and the token is
// never minted into a config for an indexer it only defaulted to.
#[test]
fn a_config_asks_only_the_indexers_it_chose() {
    use crate::config::Indexer;
    use crate::scrape::mint_allowed;
    use crate::tests::handler::test_indexers;

    let indexers = |c: &Config| c.indexers.iter().map(|i| i.0.clone()).collect::<Vec<_>>();
    let account = r#""debrid":[{"service":"torbox","token":"t"}]"#;

    let fresh = decode_config(None, &blob(&format!(r#"{{{account},"indexers":[]}}"#))).expect("decodes");
    assert!(fresh.indexers.is_empty(), "an empty choice asks no indexer: {:?}", fresh.indexers);
    assert!(!fresh.indexers_defaulted);

    let chosen =
        decode_config(None, &blob(&format!(r#"{{{account},"indexers":["torrentio"]}}"#))).expect("decodes");
    assert_eq!(indexers(&chosen), ["torrentio"]);
    assert!(!chosen.indexers_defaulted && mint_allowed(true, &chosen), "a named indexer may be minted for");

    let legacy = decode_config(None, &blob(&format!("{{{account}}}"))).expect("a pre-change link decodes");
    assert!(legacy.indexers.is_empty() && legacy.indexers_defaulted, "the defaults are the operator's");
    let legacy = test_indexers().resolve(legacy);
    assert_eq!(
        indexers(&legacy),
        ["torrentio", "mediafusion"],
        "a link with no indexers field keeps working"
    );
    assert!(legacy.indexers_defaulted);
    assert!(
        !mint_allowed(true, &legacy),
        "the token is never minted for an indexer the household did not name"
    );
    assert!(!mint_allowed(false, &chosen), "and never without the operator's MINT_INDEXER_CONFIGS");

    // A sealed link that names its indexers opens with exactly those, as it always did.
    let kr = ticket_keyring();
    let sealed = sealed_config(&kr, &format!(r#"{{{account},"indexers":["torrentio","comet"]}}"#));
    let opened = decode_config(Some(&kr), &sealed).expect("a sealed config naming indexers opens");
    assert_eq!(opened.indexers, [Indexer("torrentio".into()), Indexer("comet".into())]);
    assert!(!opened.indexers_defaulted);
}

// Direct links and torrents rank on the same media facts. A swarm says nothing about a direct link, so the seeder
// floor never drops one.
#[test]
fn a_mixed_list_ranks_on_media_facts() {
    let direct = |title: &str, size: i64| RawStream {
        locator: SourceLocator::DirectUrl {
            url: format!("https://cdn.example/{title}"),
            not_web_ready: false,
        },
        title: title.into(),
        size_bytes: Some(size),
        cached: true,
        cache_known: true,
        ..Default::default()
    };
    let torrent = |hash: &str, title: &str, size: i64, seeders: i64| RawStream {
        locator: SourceLocator::torrent(hash.into(), None),
        title: title.into(),
        size_bytes: Some(size),
        seeders: Some(seeders),
        cached: true,
        cache_known: true,
        ..Default::default()
    };
    let list = vec![
        torrent(H1, "Movie.2024.1080p.WEB-DL.x264", 6 * GIB, 900),
        direct("Movie.2024.2160p.WEB-DL.DV.HDR.x265.mkv", 20 * GIB),
        torrent(H2, "Movie.2024.720p.WEB-DL.x264", 2 * GIB, 2),
        direct("Movie.2024.HDCAM.mkv", GIB),
    ];
    let ranked = rank_streams(
        &list,
        RankFilters { exclude_cam: true, min_seeders: Some(10), result_cap: 10, ..Default::default() },
    );
    let got: Vec<&str> = ranked.iter().map(|s| s.title.as_str()).collect();
    assert_eq!(got, ["Movie.2024.2160p.WEB-DL.DV.HDR.x265.mkv", "Movie.2024.1080p.WEB-DL.x264"]);
}

// A direct link rides sealed in its ticket and needs no account; a torrent's ticket still needs one.
#[test]
fn a_direct_link_ticket_opens_without_a_debrid_account() {
    use std::time::{Duration, SystemTime};

    use crate::play::PlayTarget;
    use crate::tests::ticket::ticket_keys;

    let tk = ticket_keys(&ticket_keyring());
    let exp = SystemTime::now() + Duration::from_secs(3600);
    let direct = PlayTarget {
        locator: SourceLocator::DirectUrl {
            url: "https://cdn.example/a.mkv?sig=1".into(),
            not_web_ready: false,
        },
        imdb: "tt1234567".into(),
        ..Default::default()
    };
    let ticket = tk.mint(&sources_only(), &direct, exp);
    assert!(!ticket.contains("cdn.example"), "the link is sealed: {ticket}");
    let (config, target) = tk.open(&ticket, SystemTime::now()).expect("a direct ticket opens");
    assert!(config.debrid.is_empty());
    assert_eq!(target, direct);

    let torrent = PlayTarget { locator: SourceLocator::torrent(H1.to_owned(), None), ..Default::default() };
    let ticket = tk.mint(&sources_only(), &torrent, exp);
    assert!(tk.open(&ticket, SystemTime::now()).is_err(), "a torrent ticket with no account opened");
}

// A stock install: one source answering direct links, no debrid account. The list carries the links as play
// tickets, and each ticket redirects to its link without asking any store.
#[tokio::test]
async fn a_sources_only_install_lists_and_plays_direct_links() {
    let kr = ticket_keyring();
    let stores_made = Arc::new(AtomicI32::new(0));
    let made = stores_made.clone();
    let h = new_handler(test_deps(move |d| {
        d.seal_keyring = Some(Arc::new(ticket_keyring()));
        d.make_scrapers = Arc::new(|_| {
            vec![fake_scraper("own", || {
                Box::pin(async {
                    let body = r#"{"streams":[
{"name":"Addon","title":"Movie.2024.1080p.WEB-DL.x264.mp4","url":"https://cdn.example/1080.mp4"},
{"name":"Addon","title":"Movie.2024.2160p.WEB-DL.HDR.x265.mkv","url":"https://cdn.example/2160.mkv?sig=abc"},
{"name":"Addon","title":"Movie.2024.720p","infoHash":"cccccccccccccccccccccccccccccccccccccccc"}
]}"#;
                    Ok(parse_stremio_streams(body.as_bytes(), "own"))
                })
            })]
        });
        d.make_stores = Arc::new(move |c: &Config| {
            if !c.debrid.is_empty() {
                made.fetch_add(1, Ordering::SeqCst);
            }
            Vec::new()
        });
    }));
    let seg = sealed_config(&kr, r#"{"sources":["https://addon.example/cfg"]}"#);
    let rr = get(&h, &format!("/{seg}/stream/movie/tt1234567.json"), &[]).await;
    assert_eq!(rr.status(), 200, "stream: {}", body_str(&rr));
    let body: serde_json::Value = serde_json::from_slice(rr.body()).expect("json");
    let streams = body["streams"].as_array().expect("streams");
    assert_eq!(streams.len(), 2, "the torrent has nobody to play it: {}", body_str(&rr));
    for s in streams {
        let url = s["url"].as_str().expect("a play url");
        assert!(url.contains("/p/") && !url.contains("cdn.example"), "a direct link rides sealed: {url}");
    }

    let mut played = Vec::new();
    for s in streams {
        let path = s["url"].as_str().unwrap().split_once("/p/").map(|(_, t)| format!("/p/{t}")).unwrap();
        let probe = get(&h, &format!("{path}?probe=1"), &[]).await;
        assert_eq!(probe.status(), 200, "probe: {}", body_str(&probe));
        let rr = get(&h, &path, &[]).await;
        assert_eq!(rr.status(), 302, "play: {}", body_str(&rr));
        played.push(rr.headers()["location"].to_str().unwrap().to_owned());
    }
    assert_eq!(played, ["https://cdn.example/2160.mkv?sig=abc", "https://cdn.example/1080.mp4"]);
    assert_eq!(stores_made.load(Ordering::SeqCst), 0, "a debrid store was built for a sources-only install");
}
