//! Go: `internal/scout/deps_test.go` (128 lines).

use std::collections::HashMap;
use std::time::Duration;

use crate::config::{Indexer, IndexerSet};
use crate::deps;
use crate::handler::{DEFAULT_LIST_TTL, DEFAULT_TIMEOUT};

/// Go `cinemetaBase` (cinemeta.go:44, package 5). Copied here until `cinemeta.rs` exports it.
const CINEMETA_BASE: &str = "https://v3-cinemeta.strem.io";

fn indexer(s: &str) -> Indexer {
    Indexer(s.to_owned())
}

#[test]
fn log_identity_is_on_only_for_an_explicit_opt_in() {
    for on in ["1", "true", "TRUE", " On ", "yes"] {
        assert!(deps::opt_in_env(on), "{on:?} should turn identity logging on");
    }
    for off in ["", "  ", "0", "false", "off", "no", "anything"] {
        assert!(!deps::opt_in_env(off), "{off:?} should leave identity logging off");
    }
    assert!(!deps::settings_from_env(|_| String::new()).log_identity, "off by default");
}

#[test]
fn settings_from_env() {
    // defaults when unset
    let s = deps::settings_from_env(|_| String::new());
    assert!(
        s.port == "8080"
            && s.scrape_timeout == DEFAULT_TIMEOUT
            && s.list_ttl == DEFAULT_LIST_TTL
            && s.cache_bytes == 48 << 20
            && s.disk_cache_bytes == 256 << 20
            && s.indexers == IndexerSet::default(),
        "defaults: {s:?}"
    );

    let env: HashMap<&str, &str> = HashMap::from([
        ("PORT", "9000"),
        ("SCRAPE_TIMEOUT_SECS", "5"),
        ("LIST_TTL_SECS", "60"),
        ("PUBLIC_BASE_URL", "https://scout.example"),
        ("INDEXERS", "mediafusion"),
        ("MEDIAFUSION_URL", "https://mf.self/CONFIG/manifest.json"),
        ("MEMORY_CACHE_BYTES", "1048576"),
        ("DISK_CACHE_BYTES", "2097152"),
        ("CACHE_DIR", "/cache"),
        ("CINEMETA_URL", "https://cinemeta.self"),
        ("CONFIG_KEY", "current-key"),
        ("CONFIG_KEYS_PREV", "old-a,old-b"),
        ("METRICS_TOKEN", "metrics-secret"),
        ("MINT_INDEXER_CONFIGS", "1"),
    ]);
    let s = deps::settings_from_env(|k| env.get(k).map(|v| (*v).to_owned()).unwrap_or_default());
    assert!(
        s.port == "9000"
            && s.scrape_timeout == Duration::from_secs(5)
            && s.list_ttl == Duration::from_secs(60)
            && s.public_url == "https://scout.example"
            && s.indexers.urls.get(&indexer("mediafusion")).map(String::as_str)
                == Some("https://mf.self/CONFIG")
            && s.cache_bytes == 1 << 20
            && s.disk_cache_bytes == 2 << 20,
        "from env: {s:?}"
    );
    assert!(
        s.cache_dir == "/cache"
            && s.config_key == "current-key"
            && s.config_keys_prev == "old-a,old-b"
            && s.metrics_token == "metrics-secret"
            && s.cinemeta_url == "https://cinemeta.self"
            && s.mint_indexer_configs,
        "unprefixed names from env: {s:?}"
    );

    // No variable carries the addon's name — the container is the namespace — and the SCOUT_-prefixed
    // spellings they replaced are not read at all: a stale env file must show up as an unset key, not keep
    // working by accident.
    let old: HashMap<&str, &str> = HashMap::from([
        ("SCOUT_PUBLIC_URL", "https://old.example"),
        ("SCOUT_CACHE_DIR", "/old"),
        ("SCOUT_CONFIG_KEY", "old"),
        ("SCOUT_CONFIG_KEYS_PREV", "old"),
        ("SCOUT_METRICS_TOKEN", "old"),
        ("SCOUT_SCRAPE_TIMEOUT_MS", "5000"),
        ("SCRAPE_TIMEOUT_MS", "5000"),
        ("SCOUT_LIST_TTL_SECONDS", "60"),
        ("SCOUT_CACHE_BYTES", "1048576"),
        ("SCOUT_CINEMETA_URL", "https://old.example"),
        ("SCOUT_MINT_INDEXER_CONFIGS", "true"),
        ("SCOUT_TORRENTIO_URL", "https://old.example"),
        ("SCOUT_COMET_URL", "https://old.example"),
        ("SCOUT_MEDIAFUSION_URL", "https://old.example"),
        ("SCOUT_TORZ_URL", "https://old.example"),
    ]);
    let s = deps::settings_from_env(|k| old.get(k).map(|v| (*v).to_owned()).unwrap_or_default());
    assert!(
        s.public_url.is_empty()
            && s.cache_dir != "/old"
            && s.config_key.is_empty()
            && s.config_keys_prev.is_empty()
            && s.metrics_token.is_empty()
            && s.scrape_timeout == DEFAULT_TIMEOUT
            && s.list_ttl == DEFAULT_LIST_TTL
            && s.cache_bytes == 48 << 20
            && s.cinemeta_url == CINEMETA_BASE
            && !s.mint_indexer_configs
            && s.indexers == IndexerSet::default(),
        "a retired SCOUT_ name was still read: {s:?}"
    );

    // non-numeric / non-positive fall back to defaults
    let s = deps::settings_from_env(|k| match k {
        "SCRAPE_TIMEOUT_SECS" => "-1".to_owned(),
        "LIST_TTL_SECS" => "abc".to_owned(),
        _ => String::new(),
    });
    assert!(
        s.scrape_timeout == DEFAULT_TIMEOUT && s.list_ttl == DEFAULT_LIST_TTL,
        "bad values should fall back: {s:?}"
    );
}

#[tokio::test]
async fn build_deps() {
    use std::sync::Arc;

    use crate::cache::MemoryCache;
    use crate::config::{Config, DebridAccount, DebridService, Filters};

    let settings = deps::settings_from_env(|_| String::new());
    let built = deps::build_deps(&settings, reqwest::Client::new(), Arc::new(MemoryCache::new(1 << 20)));
    let cfg = Config {
        indexers: vec![indexer("torrentio"), indexer("comet")],
        filters: Filters { exclude_cam: true, ..Filters::default() },
        debrid: vec![DebridAccount { service: DebridService::TorBox, token: "t".to_owned() }],
        ..Config::default()
    };
    // The code knows no indexer's address, so with none in the environment a config naming two asks neither:
    // both are read as quarantined (listed in coverage, never asked) rather than sent to a host scout chose.
    let sc = (built.make_scrapers)(&cfg);
    assert!(sc.is_empty(), "makeScrapers with no indexers configured: {} scrapers", sc.len());
    let opened = built.indexers.resolve(cfg.clone());
    assert!(
        opened.indexers.is_empty() && opened.quarantined == [indexer("torrentio"), indexer("comet")],
        "resolved: {opened:?}"
    );
    // Given addresses, both are asked there.
    let with_urls = deps::settings_from_env(|k| {
        match k {
            "INDEXERS" => "torrentio,comet",
            "TORRENTIO_URL" => "https://a.example",
            "COMET_URL" => "https://b.example/CONFIG",
            _ => "",
        }
        .to_owned()
    });
    let with_urls = deps::build_deps(&with_urls, reqwest::Client::new(), Arc::new(MemoryCache::new(1 << 20)));
    let sc = (with_urls.make_scrapers)(&with_urls.indexers.resolve(cfg.clone()));
    assert!(
        sc.len() == 2 && sc[0].id() == indexer("torrentio") && sc[1].id() == indexer("comet"),
        "makeScrapers with both addresses: {} scrapers",
        sc.len()
    );
    let st = (built.make_stores)(&cfg);
    assert!(st.len() == 1 && st[0].service() == DebridService::TorBox, "makeStores: {} stores", st.len());
}

// DEFAULT_SOURCES is read as a config's own `sources` are: each link normalised, repeats and links that can never
// work dropped, at most MAX_SOURCES kept.
#[test]
fn default_sources_are_normalised_like_a_configs_own() {
    let s = deps::settings_from_env(|k| {
        if k == "DEFAULT_SOURCES" {
            "https://a.example/x/manifest.json, stremio://b.example/y\nhttps://a.example/x \
             http://plain.example https://127.0.0.1/z https://c.example https://d.example"
                .to_owned()
        } else {
            String::new()
        }
    });
    assert_eq!(
        s.indexers.default_sources,
        ["https://a.example/x", "https://b.example/y", "https://c.example"],
        "{s:?}"
    );
}

// An install that names no addon and asks no indexer is given the operator's default sources; one that names its own
// addons, or asks indexers, keeps what it has.
#[tokio::test]
async fn an_install_naming_nothing_is_scraped_through_the_default_sources() {
    use std::sync::{Arc, Mutex};

    use crate::handler::new_handler;
    use crate::tests::handler::{blob, get, test_deps, test_indexers};

    let seen: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&seen);
    let h = new_handler(test_deps(move |d| {
        d.indexers = Arc::new(IndexerSet {
            default_sources: vec!["https://default.example".into()],
            ..test_indexers()
        });
        d.make_scrapers = Arc::new(move |c| {
            record
                .lock()
                .unwrap()
                .push(c.sources.iter().cloned().chain(c.indexers.iter().map(|i| i.0.clone())).collect());
            Vec::new()
        });
    }));
    let account = r#""debrid":[{"service":"torbox","token":"t"}]"#;
    for (n, config) in [
        format!(r#"{{{account},"indexers":[]}}"#),
        format!(r#"{{{account},"indexers":[],"sources":["https://own.example"]}}"#),
        format!(r#"{{{account},"indexers":["torrentio"]}}"#),
    ]
    .iter()
    .enumerate()
    {
        get(&h, &format!("/{}/stream/movie/tt{n}.json", blob(config)), &[]).await;
    }
    assert_eq!(
        *seen.lock().unwrap(),
        [vec!["https://default.example"], vec!["https://own.example"], vec!["torrentio"]]
    );
}
