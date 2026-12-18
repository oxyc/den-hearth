//! den-spec #116 source-presentation v1 fixtures and the stream-route cutover.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;

use async_trait::async_trait;

use crate::config::DebridService;
use crate::handler::new_handler;
use crate::rank::RawStream;
use crate::stores::{ProviderStatus, ResolveTarget, Store, StoreError};
use crate::tests::handler::{
    body_str, get, sealed_config, test_deps, ticket_keyring, valid_blob, TICKET_CFG,
};

#[derive(Default)]
struct ReadOnlyCounters {
    cache_checks: AtomicI32,
    resolves: AtomicI32,
    statuses: AtomicI32,
}

#[derive(Clone)]
struct ObservedStore {
    counters: Arc<ReadOnlyCounters>,
}

#[async_trait]
impl Store for ObservedStore {
    fn service(&self) -> DebridService {
        DebridService::TorBox
    }

    async fn cache_check(&self, hashes: &[String]) -> Result<HashMap<String, bool>, StoreError> {
        self.counters.cache_checks.fetch_add(1, Ordering::SeqCst);
        Ok(hashes.iter().map(|hash| (hash.clone(), true)).collect())
    }

    async fn resolve(&self, _target: &ResolveTarget) -> Result<String, StoreError> {
        self.counters.resolves.fetch_add(1, Ordering::SeqCst);
        panic!("a source listing must not resolve or create provider work")
    }

    async fn provider_status(&self, _target: &ResolveTarget) -> ProviderStatus {
        self.counters.statuses.fetch_add(1, Ordering::SeqCst);
        ProviderStatus::Unknown
    }
}

fn den_path(config: &str, locale: &str, client: i64) -> String {
    format!(
        "/{config}/stream/movie/tt1234567.json?denInterfaceLocale={locale}&denSourcePresentationClient={client}"
    )
}

#[tokio::test]
async fn den_source_list_is_localized_stable_additive_and_read_only() {
    let counters = Arc::new(ReadOnlyCounters::default());
    let observed = counters.clone();
    let keyring = ticket_keyring();
    let config = sealed_config(&keyring, &format!("{TICKET_CFG}}}"));
    let h = new_handler(test_deps(move |deps| {
        deps.seal_keyring = Some(Arc::new(keyring));
        let observed = observed.clone();
        deps.make_stores =
            Arc::new(move |_| vec![Box::new(ObservedStore { counters: observed.clone() }) as Box<dyn Store>]);
    }));

    let english = get(&h, &den_path(&config, "en-US", 1), &[]).await;
    assert_eq!(english.status(), 200);
    let english: serde_json::Value = serde_json::from_str(&body_str(&english)).expect("English source list");
    assert_eq!(
        english["denSourcePresentation"],
        serde_json::json!({"version": 1, "minimumClientVersion": 1, "interfaceLocale": "en-US"})
    );
    let first = &english["streams"][0];
    assert_eq!(first["name"], "4K • WEB-DL • HDR • 18 GB");
    assert_eq!(first["description"], "TorBox · Ready");
    assert_eq!(first["denSource"]["readiness"], "ready");
    assert_eq!(first["denSource"]["availability"], "instant");
    assert_eq!(first["denSource"]["actions"], serde_json::json!(["play"]));
    assert_eq!(first["denSource"]["media"]["sizeBytes"], 18 * (1_i64 << 30));
    assert_eq!(first["title"], "Movie 2160p WEB-DL HDR", "standard Stremio title");
    assert!(first["url"].as_str().is_some(), "standard direct HTTP URL");
    assert_eq!(first["attributes"]["seeders"], 100, "existing structured facts remain");
    assert_eq!(
        first["behaviorHints"]["bingeGroup"], "den-scout|2160p|webdl|hdr|",
        "binge grouping remains structured"
    );
    let source_id = first["denSource"]["sourceOptionId"].as_str().expect("opaque source id").to_owned();
    let content_ref = first["denSource"]["contentRef"].as_str().expect("opaque content ref").to_owned();
    assert_ne!(content_ref, source_id);
    assert_eq!(h.open_content_ref(&config, &content_ref), Some(("tt1234567".into(), None, None)));
    let first_url = first["url"].as_str().expect("play URL").to_owned();

    let refreshed = get(&h, &format!("{}&fresh=1", den_path(&config, "en-US", 1)), &[]).await;
    let refreshed: serde_json::Value =
        serde_json::from_str(&body_str(&refreshed)).expect("refreshed source list");
    assert_eq!(refreshed["streams"][0]["denSource"]["sourceOptionId"], source_id);
    assert_ne!(refreshed["streams"][0]["url"], first_url, "the opaque id is not the expiring ticket URL");

    let swedish = get(&h, &den_path(&config, "sv-SE", 1), &[]).await;
    let swedish: serde_json::Value = serde_json::from_str(&body_str(&swedish)).expect("Swedish source list");
    assert_eq!(swedish["denSourcePresentation"]["interfaceLocale"], "sv-SE");
    assert_eq!(swedish["streams"][0]["description"], "TorBox · Klar");
    assert_eq!(swedish["streams"][0]["denSource"]["sourceOptionId"], source_id);

    assert!(counters.cache_checks.load(Ordering::SeqCst) >= 3, "the existing read-only cache check ran");
    assert_eq!(counters.resolves.load(Ordering::SeqCst), 0, "listing created no provider work");
    assert_eq!(counters.statuses.load(Ordering::SeqCst), 0, "listing created no preparation/status job");
}

#[tokio::test]
async fn legacy_and_upgrade_fallbacks_stay_explicit() {
    let h = new_handler(test_deps(|_| {}));
    let legacy = get(&h, &format!("/{}/stream/movie/tt1234567.json", valid_blob()), &[]).await;
    let legacy: serde_json::Value = serde_json::from_str(&body_str(&legacy)).expect("legacy list");
    assert!(legacy.get("denSourcePresentation").is_none());
    assert!(legacy["streams"][0].get("denSource").is_none());
    assert_eq!(legacy["streams"][0]["name"], "Den Scout");

    let old = get(&h, &den_path(&valid_blob(), "en-US", 0), &[]).await;
    assert_eq!(old.status(), 426);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body_str(&old)).unwrap(),
        serde_json::json!({"error":"client_update_required","version":1,"minimumClientVersion":1})
    );
    for malformed in [
        format!("/{}/stream/movie/tt1234567.json?denInterfaceLocale=en-US", valid_blob()),
        format!("/{}/stream/movie/tt1234567.json?denSourcePresentationClient=1", valid_blob()),
        den_path(&valid_blob(), "not_a_locale", 1),
    ] {
        assert_eq!(get(&h, &malformed, &[]).await.status(), 400, "{malformed}");
    }
}

fn torrent_facts(cached: bool, held: bool, cache_known: bool, seeders: Option<i64>) -> serde_json::Value {
    crate::handler::presentation::den_source_facts(&RawStream {
        locator: crate::locator::SourceLocator::torrent("a".repeat(40), None),
        title: "Movie 1080p WEB-DL".to_owned(),
        seeders,
        cached,
        held,
        cache_known,
        ..RawStream::default()
    })
}

#[test]
fn a_release_that_needs_preparing_is_tiered_by_its_listed_seeders() {
    use serde_json::json;
    for (seeders, tier, actions) in [
        (0, json!("unavailable"), json!([])),
        (1, json!("weak"), json!(["prepare"])),
        (9, json!("weak"), json!(["prepare"])),
        (10, json!("fair"), json!(["prepare"])),
        (49, json!("fair"), json!(["prepare"])),
        (50, json!("strong"), json!(["prepare"])),
    ] {
        let facts = torrent_facts(false, false, true, Some(seeders));
        assert_eq!(facts["readiness"], "unavailable", "{seeders}");
        assert_eq!(facts["availability"], tier, "{seeders}");
        assert_eq!(facts["actions"], actions, "{seeders}");
    }

    let unreported = torrent_facts(false, false, true, None);
    assert!(unreported.get("availability").is_none(), "unreported seeders give no tier: {unreported}");
    assert_eq!(unreported["actions"], json!(["prepare"]));

    let preparing = torrent_facts(false, true, true, Some(50));
    assert_eq!(
        (&preparing["readiness"], &preparing["availability"]),
        (&json!("preparing"), &json!("strong"))
    );
    let stuck = torrent_facts(false, true, true, Some(0));
    assert_eq!((&stuck["readiness"], &stuck["availability"]), (&json!("preparing"), &json!("unavailable")));

    let unchecked = torrent_facts(false, false, false, Some(100));
    assert_eq!(unchecked["readiness"], "unknown");
    assert!(unchecked.get("availability").is_none(), "unchecked readiness gives no tier: {unchecked}");
}

#[test]
fn a_cached_release_or_a_direct_link_is_instant() {
    for seeders in [None, Some(0), Some(3)] {
        let cached = torrent_facts(true, false, true, seeders);
        assert_eq!(cached["readiness"], "ready", "{seeders:?}");
        assert_eq!(cached["availability"], "instant", "{seeders:?}");
    }

    let config =
        crate::config::Config { sources: vec!["https://addon.example/cfg".into()], ..Default::default() };
    let body =
        r#"{"streams":[{"name":"direct","title":"Movie.2024.720p","url":"https://cdn.example/movie.mp4"}]}"#;
    let claimed =
        crate::resolver::claim(&config, crate::scrape::parse_stremio_streams(body.as_bytes(), "own"));
    assert_eq!(claimed.len(), 1);
    assert!(claimed[0].seeders.is_none(), "a direct link lists no seeders");
    let facts = crate::handler::presentation::den_source_facts(&claimed[0]);
    assert_eq!(facts["readiness"], "ready");
    assert_eq!(facts["availability"], "instant");
    assert_eq!(facts["actions"], serde_json::json!(["play"]));
}

#[test]
fn source_presentation_contract_fixture_covers_all_readiness_states() {
    use crate::attributes::stream_attributes_ref;
    use crate::handler::presentation::{source_presentation_fields, SourcePresentationRequest};
    use crate::probe::Probe;
    use crate::stores::CacheTruth;

    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../../testdata/source-presentation-v1.json"))
            .expect("fixture JSON");
    let mut source_ids = Vec::new();
    for case in fixture["cases"].as_array().expect("fixture cases") {
        let input = &case["stream"];
        let stream = RawStream {
            locator: crate::locator::SourceLocator::torrent("a".repeat(40), None),
            title: "Movie 2160p WEB-DL HDR EAC3.mkv".to_owned(),
            size_bytes: Some(12 * (1_i64 << 30)),
            seeders: input["seeders"].as_i64(),
            cached: input["cached"].as_bool().unwrap(),
            held: input["held"].as_bool().unwrap(),
            cache_known: input["cacheKnown"].as_bool().unwrap(),
            probe: Some(Probe {
                container: "mkv".to_owned(),
                video_codec: "hevc".to_owned(),
                frame_rate: 23.976,
                audio: ["en", "sv"].map(str::to_owned).to_vec(),
                subtitles: vec!["en".to_owned()],
                size_bytes: 12 * (1_i64 << 30),
                ..Probe::default()
            }),
            ..RawStream::default()
        };
        let mut truth = CacheTruth::default();
        if case["holder"] == "torbox" {
            truth.holders.insert(stream.locator.dedupe_key().to_owned(), vec![DebridService::TorBox]);
        }
        let request =
            SourcePresentationRequest { interface_locale: case["locale"].as_str().unwrap().to_owned() };
        let attributes = stream_attributes_ref(&stream);
        let presented = source_presentation_fields(
            &request,
            &stream,
            &attributes,
            &truth,
            "src_fixture".to_owned(),
            "content_fixture".to_owned(),
        );
        assert_eq!(presented.name, case["expected"]["name"], "{}", case["name"]);
        assert_eq!(presented.description, case["expected"]["description"], "{}", case["name"]);
        let extension = serde_json::to_value(&presented.den_source).expect("denSource serializes");
        assert_eq!(extension["readiness"], case["expected"]["readiness"], "{}", case["name"]);
        assert_eq!(extension["actions"], case["expected"]["actions"], "{}", case["name"]);
        assert_eq!(extension.get("availability"), case["expected"].get("availability"), "{}", case["name"]);
        assert_eq!(extension["media"], fixture["structuredMedia"], "{}", case["name"]);
        assert_eq!(extension["contentRef"], "content_fixture", "{}", case["name"]);
        assert_eq!(
            serde_json::to_value(&attributes.subtitle_languages).unwrap(),
            fixture["subtitleHints"],
            "{}",
            case["name"]
        );
        source_ids.push(extension["sourceOptionId"].clone());
    }
    assert!(fixture["cases"].as_array().unwrap().iter().any(|case| case["locale"] == "en-US"));
    assert!(fixture["cases"].as_array().unwrap().iter().any(|case| case["locale"] == "sv-SE"));
    assert!(source_ids.iter().all(|id| id == "src_fixture"));
}
