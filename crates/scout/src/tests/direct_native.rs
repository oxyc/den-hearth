use std::collections::HashMap;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;

use super::handler::{blob, dead_link, fake_scraper, test_deps, valid_blob};
use super::linkmemo::TallyStore;
use crate::config::DebridService;
use crate::direct_native::{DirectNativeOutcome, DirectNativeRequest};
use crate::handler::new_handler;
use crate::handler::presentation::source_option_id;
use crate::id::parse_stream_id;
use crate::locator::SourceLocator;
use crate::rank::RawStream;
use crate::stores::StoreError;
use crate::tests::mock::{resp, MockDoer};

fn mock_stream(hash_char: &str, title: &str) -> RawStream {
    RawStream {
        locator: SourceLocator::InfoHash { hash: hash_char.repeat(40), file_idx: None },
        title: title.to_owned(),
        size_bytes: Some(2_000_000_000),
        cached: true,
        cache_known: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn direct_native_resolves_caches_renews_and_delivers_all_aether_formats() {
    let good = mock_stream("a", "Show.S02E07.1080p.WEB-DL.H.264-K83.mkv");
    let avi = mock_stream("b", "Show.S02E07.DVDRip.XviD-GRP.avi");
    let av1 = mock_stream("c", "Show.S02E07.1080p.WEB-DL.AV1-GRP.mkv");
    let streams = vec![good.clone(), avi.clone(), av1.clone()];

    let store = Arc::new(TallyStore {
        svc: DebridService::TorBox,
        resolve: Box::new(|n| Ok(format!("https://cdn.example/minted-{n}.mkv"))),
        resolves: AtomicI32::new(0),
        statuses: AtomicI32::new(0),
        checks: AtomicI32::new(0),
    });
    let s_for_factory = store.clone();
    let cfg = valid_blob();
    let sid = parse_stream_id("series", "tt33043892:2:7.json").unwrap();
    let good_id = source_option_id(&cfg, &sid, &good);
    let avi_id = source_option_id(&cfg, &sid, &avi);
    let av1_id = source_option_id(&cfg, &sid, &av1);

    let doer = Arc::new(MockDoer(|_| Ok(resp(206, "x"))));
    let h = new_handler(test_deps(|d| {
        d.probe_doer = Some(doer);
        d.make_scrapers = Arc::new(move |_| {
            let list = streams.clone();
            vec![fake_scraper("torrentio", move || {
                let list = list.clone();
                Box::pin(async move { Ok(list) })
            })]
        });
        d.make_stores = Arc::new(move |_| {
            let inner = s_for_factory.clone();
            vec![Box::new(SharedTally {
                inner,
                cached: HashMap::from([
                    ("a".repeat(40), true),
                    ("b".repeat(40), true),
                    ("c".repeat(40), true),
                ]),
            })]
        });
    }));

    let req = DirectNativeRequest {
        imdb: "tt33043892".into(),
        season: Some(2),
        episode: Some(7),
        source_option_id: Some(good_id.clone()),
        audio: vec!["en".into()],
        delivery: "lan".into(),
        fresh: false,
    };

    // First play mints link 1; second play hits LinkMemo with zero additional resolves.
    let first = h.direct_native(&cfg, &req).await;
    let DirectNativeOutcome::Ready(first_res) = first else { panic!("expected Ready, got {first:?}") };
    assert_eq!(first_res.url, "https://cdn.example/minted-1.mkv");
    assert_eq!(store.resolves.load(Ordering::SeqCst), 1);

    let second = h.direct_native(&cfg, &req).await;
    let DirectNativeOutcome::Ready(second_res) = second else { panic!("expected Ready, got {second:?}") };
    assert_eq!(second_res.url, "https://cdn.example/minted-1.mkv");
    assert_eq!(store.resolves.load(Ordering::SeqCst), 1);

    // Renewal (`fresh: true`) drops LinkMemo and mints link 2.
    let renewed = h.direct_native(&cfg, &DirectNativeRequest { fresh: true, ..req.clone() }).await;
    let DirectNativeOutcome::Ready(renewed_res) = renewed else {
        panic!("expected Ready on renew, got {renewed:?}")
    };
    assert_eq!(renewed_res.url, "https://cdn.example/minted-2.mkv");
    assert_eq!(store.resolves.load(Ordering::SeqCst), 2);

    // AVI and AV1 releases deliver directly to AetherEngine instead of failing on Remux.
    let avi_out =
        h.direct_native(&cfg, &DirectNativeRequest { source_option_id: Some(avi_id), ..req.clone() }).await;
    let DirectNativeOutcome::Ready(avi_res) = avi_out else {
        panic!("expected Ready for AVI, got {avi_out:?}")
    };
    assert_eq!(avi_res.filename, "Show.S02E07.DVDRip.XviD-GRP.avi");

    let av1_out =
        h.direct_native(&cfg, &DirectNativeRequest { source_option_id: Some(av1_id), ..req.clone() }).await;
    let DirectNativeOutcome::Ready(av1_res) = av1_out else {
        panic!("expected Ready for AV1, got {av1_out:?}")
    };
    assert_eq!(av1_res.filename, "Show.S02E07.1080p.WEB-DL.AV1-GRP.mkv");
}

#[tokio::test]
async fn direct_native_keeps_remote_real_debrid_on_remux_and_maps_dead_link_to_not_found() {
    let good = mock_stream("a", "Film.2025.2160p.DV.HEVC.mkv");
    let rd_cfg = blob(
        r#"{"debrid":[{"service":"realdebrid","token":"rd-secret"}],"indexers":["torrentio"],"cachedOnly":true}"#,
    );
    let tb_cfg = valid_blob();
    let sid = parse_stream_id("movie", "tt0000123.json").unwrap();
    let opt_id = source_option_id(&tb_cfg, &sid, &good);

    let h = new_handler(test_deps(|d| {
        let list = vec![good.clone()];
        d.make_scrapers = Arc::new(move |_| {
            let list = list.clone();
            vec![fake_scraper("torrentio", move || {
                let list = list.clone();
                Box::pin(async move { Ok(list) })
            })]
        });
        d.make_stores = Arc::new(|_| {
            let store = Arc::new(TallyStore {
                svc: DebridService::TorBox,
                resolve: Box::new(|_| Err(dead_link("gone"))),
                resolves: AtomicI32::new(0),
                statuses: AtomicI32::new(0),
                checks: AtomicI32::new(0),
            });
            vec![Box::new(SharedTally { inner: store, cached: HashMap::from([("a".repeat(40), true)]) })]
        });
    }));

    // Remote Real-Debrid must stay on Remux to avoid multi-IP bans.
    let remote_rd = h
        .direct_native(
            &rd_cfg,
            &DirectNativeRequest {
                imdb: "tt0000123".into(),
                season: None,
                episode: None,
                source_option_id: None,
                audio: vec![],
                delivery: "remote".into(),
                fresh: false,
            },
        )
        .await;
    assert_eq!(remote_rd, DirectNativeOutcome::FallbackToRemux);

    // Explicit dead TorBox source maps to NotFound (so Hearth omits retry and client fast-falls-back).
    let dead = h
        .direct_native(
            &tb_cfg,
            &DirectNativeRequest {
                imdb: "tt0000123".into(),
                season: None,
                episode: None,
                source_option_id: Some(opt_id),
                audio: vec![],
                delivery: "lan".into(),
                fresh: false,
            },
        )
        .await;
    assert_eq!(dead, DirectNativeOutcome::NotFound);
}

struct SharedTally {
    inner: Arc<TallyStore>,
    cached: HashMap<String, bool>,
}

#[async_trait::async_trait]
impl crate::stores::Store for SharedTally {
    fn service(&self) -> DebridService {
        self.inner.svc
    }

    async fn cache_check(&self, _hashes: &[String]) -> Result<HashMap<String, bool>, StoreError> {
        self.inner.checks.fetch_add(1, Ordering::SeqCst);
        Ok(self.cached.clone())
    }

    async fn resolve(&self, t: &crate::stores::ResolveTarget) -> Result<String, StoreError> {
        self.inner.resolve(t).await
    }

    async fn provider_status(&self, t: &crate::stores::ResolveTarget) -> crate::stores::ProviderStatus {
        self.inner.provider_status(t).await
    }
}
