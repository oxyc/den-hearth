//! The ranked stream list, pinned whole for a fixed set of synthetic upstream answers: which releases are listed, in
//! what order, what each says about itself (`name`, `description`, the `denSource` projection), and what its play
//! ticket opens to (the locator, its dedupe and cache keys, and the file or episode it plays). The read path's entry
//! point (`rank_addon_streams`) is pinned over the same answers, so the two pipelines can be compared line by line.
//!
//! The answers cover cached, uncached and unchecked torrents, a season pack beside single episodes and a wrong
//! episode, HDR10 / Dolby Vision / HEVC / AV1 / H.264 / XviD, multi-language releases, the same torrent from two
//! indexers and once more as an addon playback link, CAM, and direct links (plain, `notWebReady`, refused ones).
//!
//! Random values are checked, then written as what they were derived from: a ticket is opened and its target written;
//! a `sourceOptionId` is recomputed from the config segment, the title and the ticket's locator and must match; a
//! `contentRef` is opened.
//!
//! `SCOUT_GOLDEN_WRITE=1 cargo test -p den-scout ranked_golden` rewrites `ranked_golden.txt`.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use serde_json::Value;

use crate::config::{decode_config, Config, DebridService, Indexer};
use crate::handler::{new_handler, Handler};
use crate::rank::RawStream;
use crate::scrape::{parse_stremio_streams, DoError, ScrapeQuery, Scraper};
use crate::sources::rank_addon_streams;
use crate::stores::Store;
use crate::tests::handler::{body_str, get, sealed_config, test_deps, ticket_keyring, FakeStore};
use crate::tests::ticket::ticket_keys;
use crate::util::key_hash;

const GOLDEN: &str = include_str!("ranked_golden.txt");

const MOVIE: &str = "tt1234567";
const SHOW: &str = "tt7654321";

fn hash(c: char) -> String {
    c.to_string().repeat(40)
}

/// The first indexer, in the style of an addon that puts seeders and size behind emoji on a second line.
fn indexer_one(series: bool) -> String {
    let s = |title: &str, h: char, file: Option<i64>| {
        let file = file.map_or_else(String::new, |f| format!(r#","fileIdx":{f}"#));
        format!(r#"{{"name":"One\n4k","title":{},"infoHash":"{}"{file}}}"#, Value::from(title), hash(h))
    };
    let streams = if series {
        vec![
            s("Synthetic.Show.S01.1080p.WEB-DL.x265-GRP\nSynthetic.Show.S01E02.1080p.WEB-DL.x265-GRP.mkv\n👤 210 💾 1.9 GB", 'a', Some(1)),
            s("Synthetic.Show.S01E02.2160p.WEB-DL.HDR10.HEVC.DDP5.1-GRP\n👤 90 💾 6.2 GB", 'b', Some(0)),
            s("Synthetic.Show.S01E02.1080p.WEB-DL.H.264.AAC-GRP\n👤 400 💾 1.4 GB", 'c', Some(0)),
            s("Synthetic.Show.S01E03.1080p.WEB-DL.H.264-GRP\n👤 500 💾 1.4 GB", 'd', Some(0)),
            s("Synthetic.Show.S01-S03.COMPLETE.720p.WEBRip.x264-GRP\nSynthetic.Show.S01E02.720p.mkv\n👤 60 💾 700 MB", 'e', Some(4)),
            s("Synthetic.Show.S01E02.1080p.WEB-DL.MULTI.ENG.SWE.GER.AV1-GRP\n👤 12 💾 900 MB 🇬🇧 / 🇸🇪 / 🇩🇪", 'f', Some(0)),
        ]
    } else {
        vec![
            s("Synthetic.Movie.2024.2160p.UHD.BluRay.REMUX.DV.HDR10.HEVC.TrueHD.Atmos.7.1-GRP\n👤 340 💾 58.1 GB", '1', Some(0)),
            s("Synthetic.Movie.2024.2160p.WEB-DL.HDR10.HEVC.DDP5.1-GRP\n👤 120 💾 18 GB", '2', None),
            s("Synthetic.Movie.2024.1080p.BluRay.x264.DTS-GRP\n👤 800 💾 12.4 GB", '3', Some(0)),
            s("Synthetic.Movie.2024.1080p.WEB-DL.MULTI.AV1.Opus-GRP\n👤 45 💾 3.1 GB 🇬🇧 / 🇸🇪 / 🇩🇪", '4', Some(0)),
            s("Synthetic.Movie.2024.720p.WEBRip.x264.AAC-GRP\n👤 15 💾 1.4 GB", '5', None),
            s("Synthetic.Movie.2024.1080p.HDCAM.x264-GRP\n👤 2000 💾 2.2 GB", '6', None),
            s("Synthetic.Movie.2024.DVDRip.XviD.MP3-GRP\n👤 30 💾 700 MB", '7', Some(0)),
            s("Synthetic.Movie.2024.1080p.WEB-DL.HDR10+.HEVC.NORDIC.SWE.ENG-GRP\n👤 25 💾 4.4 GB 🇸🇪 / 🇬🇧", '8', Some(0)),
        ]
    };
    format!(r#"{{"streams":[{}]}}"#, streams.join(","))
}

/// The second indexer, naming some of the same torrents under other titles (and once another file), with the release
/// in `description` and the size as words.
fn indexer_two(series: bool) -> String {
    let s = |desc: &str, h: char, file: i64| {
        format!(
            r#"{{"name":"[TB] Two","description":{},"infoHash":"{}","fileIdx":{file}}}"#,
            Value::from(desc),
            hash(h)
        )
    };
    let streams = if series {
        vec![
            s("Synthetic Show S01E02 1080p WEB-DL H264\nSeeders: 380 Size 1.4 GB", 'c', 0),
            s("Synthetic Show S01 1080p WEB-DL x265 pack\nSeeders: 190 Size 1.9 GB", 'a', 1),
        ]
    } else {
        vec![
            s("Synthetic Movie 2024 UHD BluRay REMUX DV HEVC\nSeeders: 300 Size 58.1 GB", '1', 1),
            s("Synthetic Movie 2024 1080p BluRay x264\nSeeders: 700 Size 12.4 GB", '3', 0),
            s("Synthetic Movie 2024 1080p WEB-DL H264 SWESUB\nSeeders: 70 Size 5 GB", '9', 0),
        ]
    };
    format!(r#"{{"streams":[{}]}}"#, streams.join(","))
}

/// The household's own source: direct links, a debrid playback link naming one of the indexers' torrents, and links
/// no player can be handed (plain http, one needing request headers).
fn own_source(series: bool) -> String {
    if series {
        format!(
            r#"{{"streams":[
{{"name":"Own","title":"Synthetic.Show.S01E02.1080p.WEB-DL.H.264.mp4","url":"https://cdn.example/show/s01e02.mp4","behaviorHints":{{"videoSize":1503238553}}}},
{{"name":"Own","title":"Synthetic.Show.S01E03.1080p.WEB-DL.H.264.mp4","url":"https://cdn.example/show/s01e03.mp4"}},
{{"name":"Own","title":"Synthetic.Show.S01E02.2160p.WEB-DL.HDR10.HEVC","url":"https://addon.example/resolve/torbox/key/{}/s01e02.mkv"}}
]}}"#,
            hash('b')
        )
    } else {
        format!(
            r#"{{"streams":[
{{"name":"Own","title":"Synthetic.Movie.2024.2160p.WEB-DL.DV.HEVC.EAC3.mkv","url":"https://cdn.example/movie/2160p.mkv?sig=abc","behaviorHints":{{"videoSize":16106127360}}}},
{{"name":"Own","title":"Synthetic.Movie.2024.1080p.WEB-DL.H.264.AAC.mp4","url":"https://cdn.example/movie/1080p.mp4","behaviorHints":{{"notWebReady":true,"filename":"Synthetic.Movie.2024.1080p.WEB-DL.H.264.AAC.mp4"}}}},
{{"name":"Own","title":"Synthetic.Movie.2024.1080p.BluRay.x264.DTS","url":"https://addon.example/resolve/torbox/key/{}/movie.mkv"}},
{{"name":"Own","title":"Synthetic.Movie.2024.720p.mp4","url":"http://plain.example/movie/720p.mp4"}},
{{"name":"Own","title":"Synthetic.Movie.2024.1080p.Proxied.mp4","url":"https://cdn.example/movie/proxied.mp4","behaviorHints":{{"proxyHeaders":{{"request":{{"Referer":"https://addon.example"}}}}}}}}
]}}"#,
            hash('3')
        )
    }
}

/// TorBox's cache-check answer: `true` cached, `false` checked and not cached, absent never checked.
fn cache_answer() -> HashMap<String, bool> {
    [('1', true), ('2', false), ('3', true), ('4', true), ('6', true), ('7', true), ('8', true), ('9', false)]
        .into_iter()
        .chain([('a', true), ('b', false), ('c', true), ('d', true), ('e', true), ('f', true)])
        .map(|(c, cached)| (hash(c), cached))
        .collect()
}

/// An upstream that answers a movie or a series request with its fixture, parsed the way a real answer is.
struct Upstream {
    id: &'static str,
    answer: fn(bool) -> String,
}

#[async_trait]
impl Scraper for Upstream {
    fn id(&self) -> Indexer {
        Indexer(self.id.to_owned())
    }

    async fn scrape(&self, q: &ScrapeQuery) -> Result<Vec<RawStream>, DoError> {
        Ok(parse_stremio_streams((self.answer)(q.kind == "series").as_bytes(), self.id))
    }
}

fn handler() -> Handler {
    new_handler(test_deps(|d| {
        d.seal_keyring = Some(Arc::new(ticket_keyring()));
        // Which upstreams are asked is decided by the config, as in production.
        d.make_scrapers = Arc::new(|c: &Config| {
            let mut scrapers: Vec<Box<dyn Scraper>> = Vec::new();
            for (id, answer) in [("torrentio", indexer_one as fn(bool) -> String), ("comet", indexer_two)] {
                if c.indexers.iter().any(|i| i.0 == id) {
                    scrapers.push(Box::new(Upstream { id, answer }));
                }
            }
            if !c.sources.is_empty() {
                scrapers.push(Box::new(Upstream { id: "own", answer: own_source }));
            }
            scrapers
        });
        d.make_stores = Arc::new(|c: &Config| {
            if c.debrid.is_empty() {
                return Vec::new();
            }
            vec![Box::new(FakeStore {
                svc: DebridService::TorBox,
                check: cache_answer(),
                check_err: None,
                resolve: Arc::new(|| Ok("https://cdn.torbox.example/file.mkv".to_owned())),
                status: None,
                status_blocks: false,
            }) as Box<dyn Store>]
        });
    }))
}

const CONFIGS: [(&str, &str); 3] = [
    (
        "debrid + indexers + source",
        r#"{"debrid":[{"service":"torbox","token":"tb-secret"}],"indexers":["torrentio","comet"],"sources":["https://addon.example/cfg"]}"#,
    ),
    ("source only", r#"{"sources":["https://addon.example/cfg"]}"#),
    (
        "debrid, cached only, prefer 1080p",
        r#"{"debrid":[{"service":"torbox","token":"tb-secret"}],"indexers":["torrentio","comet"],"sources":["https://addon.example/cfg"],"cachedOnly":true,"filters":{"preferResolution":"1080p"}}"#,
    ),
];

/// The same identity `sourceOptionId` is derived from, written independently so a change to what it keys on shows.
fn expected_source_option_id(
    seg: &str,
    imdb: &str,
    season: i64,
    episode: i64,
    key: &str,
    file: Option<i64>,
) -> String {
    let file = file.map_or_else(String::new, |f| f.to_string());
    format!("src_{}", key_hash(&format!("{}\0{imdb}\0{season}\0{episode}\0{key}\0{file}", key_hash(seg))))
}

async fn render_list(out: &mut String, h: &Handler, seg: &str, kind: &str, id: &str, presented: bool) {
    let query = if presented { "?denInterfaceLocale=en-US&denSourcePresentationClient=1" } else { "" };
    let rr = get(h, &format!("/{seg}/stream/{kind}/{id}.json{query}"), &[]).await;
    assert_eq!(rr.status(), 200, "{}", body_str(&rr));
    let body: Value = serde_json::from_slice(rr.body()).expect("a stream list");
    let tk = ticket_keys(&ticket_keyring());
    let (imdb, season, episode) = match id.split(':').collect::<Vec<_>>()[..] {
        [imdb, s, e] => (imdb, s.parse().unwrap(), e.parse().unwrap()),
        _ => (id, 0, 0),
    };
    for (rank, s) in body["streams"].as_array().expect("streams").iter().enumerate() {
        let _ = writeln!(out, "#{} {}", rank + 1, s["title"].as_str().unwrap_or("<no title>"));
        let _ = writeln!(out, "   name: {}", s["name"]);
        let _ = writeln!(out, "   description: {}", s["description"]);
        let _ = writeln!(out, "   bingeGroup: {}", s["behaviorHints"]["bingeGroup"]);
        let url = s["url"].as_str().expect("a play url");
        let ticket = url.split_once("/p/").map(|(_, t)| t).expect("a ticket url");
        let (cfg, target) = tk.open(ticket, SystemTime::now()).expect("the ticket opens");
        let services: Vec<&str> = cfg.debrid.iter().map(|d| d.service.as_str()).collect();
        let _ = writeln!(
            out,
            "   ticket: dedupe={} cache={} file={:?} s={:?} e={:?} size={} accounts={services:?}",
            target.locator.dedupe_key(),
            target.locator.cache_key(),
            target.locator.file_idx(),
            target.season,
            target.episode,
            target.release_size,
        );
        if let Some(den) = s.get("denSource") {
            let mut den = den.clone();
            let id = den["sourceOptionId"].as_str().expect("a source id").to_owned();
            let want = expected_source_option_id(
                seg,
                imdb,
                season,
                episode,
                target.locator.dedupe_key(),
                target.locator.file_idx(),
            );
            assert_eq!(id, want, "sourceOptionId keys on the config, the title and the locator");
            den["sourceOptionId"] = Value::from("<config+title+locator>");
            let content = den["contentRef"].as_str().expect("a content ref").to_owned();
            let opened = h.open_content_ref(seg, &content).expect("the content ref opens");
            den["contentRef"] = Value::from(format!("<{opened:?}>"));
            let _ = writeln!(out, "   denSource: {den}");
        }
    }
    if let Some(coverage) = body.get("coverage") {
        let _ = writeln!(out, "   coverage: {coverage}");
    }
}

fn render_read_path(out: &mut String, config: &Config, answer: &str, episode: Option<[i64; 2]>) {
    let doc: Value = serde_json::from_str(answer).expect("an answer");
    let streams = doc["streams"].as_array().expect("streams");
    for (rank, s) in rank_addon_streams(config, streams, episode).iter().enumerate() {
        let _ = writeln!(
            out,
            "#{} element {} dedupe={} cache={} {}",
            rank + 1,
            s.index,
            s.locator.dedupe_key(),
            s.locator.cache_key(),
            s.den_source
        );
    }
}

async fn render() -> String {
    let mut out = String::new();
    let kr = ticket_keyring();
    for (name, json) in CONFIGS {
        let h = handler();
        let seg = sealed_config(&kr, json);
        let config = decode_config(Some(&kr), &seg).expect("the config opens");
        for (kind, id) in [("movie", MOVIE.to_owned()), ("series", format!("{SHOW}:1:2"))] {
            let _ = writeln!(out, "== {name}: {kind} {id}, presented");
            render_list(&mut out, &h, &seg, kind, &id, true).await;
            out.push('\n');
        }
        let _ = writeln!(out, "== {name}: movie {MOVIE}, stock Stremio list");
        render_list(&mut out, &h, &seg, "movie", MOVIE, false).await;
        out.push('\n');
        for (upstream, answer) in [
            ("indexer one", indexer_one as fn(bool) -> String),
            ("indexer two", indexer_two),
            ("own source", own_source),
        ] {
            for (series, episode) in [(false, None), (true, Some([1, 2]))] {
                let _ = writeln!(
                    out,
                    "== {name}: read path, {upstream}, {}",
                    if series { "series S01E02" } else { "movie" }
                );
                render_read_path(&mut out, &config, &answer(series), episode);
                out.push('\n');
            }
        }
    }
    out
}

#[tokio::test]
async fn the_ranked_list_is_what_it_was() {
    let got = render().await;
    // Twice, on fresh handlers: a list that changes between runs would make the golden meaningless.
    assert_eq!(got, render().await, "the ranked list is not deterministic");
    if std::env::var_os("SCOUT_GOLDEN_WRITE").is_some() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/src/tests/ranked_golden.txt");
        std::fs::write(path, &got).expect("write the golden file");
        return;
    }
    if got != GOLDEN {
        let first = got.lines().zip(GOLDEN.lines()).position(|(a, b)| a != b).unwrap_or(0);
        let context =
            |s: &str| s.lines().skip(first.saturating_sub(8)).take(16).collect::<Vec<_>>().join("\n");
        panic!(
            "the ranked list changed at line {}:\n--- golden\n{}\n--- now\n{}",
            first + 1,
            context(GOLDEN),
            context(&got)
        );
    }
}
