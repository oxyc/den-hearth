//! A build without the `debrid` feature: Scout plays only the direct links household sources serve. A config naming a
//! debrid account is refused, the debrid-only route is gone, and nothing reports on a debrid service.

use std::sync::Arc;

use http_body_util::BodyExt;

use crate::cache::MemoryCache;
use crate::config::decode_config;
use crate::deps::{build_deps, settings_from_env};
use crate::handler::{new_handler, Handler};
use crate::managed_hls::{ManagedHlsError, ManagedHlsRequest};
use crate::util::b64url_encode;

const SOURCES_ONLY: &str = r#"{"sources":["https://mf.example/cfg/manifest.json"]}"#;
const WITH_DEBRID: &str = r#"{"debrid":[{"service":"torbox","token":"tb-secret"}],"sources":["https://mf.example/cfg/manifest.json"]}"#;

fn blob(json: &str) -> String {
    b64url_encode(json.as_bytes())
}

fn handler() -> Handler {
    let settings = settings_from_env(|_| String::new());
    new_handler(build_deps(&settings, reqwest::Client::new(), Arc::new(MemoryCache::new(1 << 20))))
}

async fn send(h: &Handler, method: http::Method, path: &str) -> (http::StatusCode, Vec<u8>) {
    let req = http::Request::builder()
        .method(method)
        .uri(format!("https://scout.example{path}"))
        .body(Vec::new())
        .expect("a valid request");
    let (parts, body) = h.serve(req).await.into_parts();
    (parts.status, body.collect().await.expect("a whole body never fails").to_bytes().to_vec())
}

#[test]
fn a_config_naming_a_debrid_account_is_refused_and_a_sources_only_one_opens() {
    assert!(
        decode_config(None, &blob(WITH_DEBRID)).is_none(),
        "a debrid account must refuse the whole config"
    );
    let config = decode_config(None, &blob(SOURCES_ONLY)).expect("a sources-only config opens");
    assert!(config.debrid.is_empty());
    assert_eq!(config.sources, ["https://mf.example/cfg"]);
}

#[tokio::test]
async fn the_token_check_route_does_not_exist() {
    let (status, _) = send(&handler(), http::Method::POST, "/validate").await;
    assert_eq!(status, http::StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn health_reports_no_debrid_service() {
    let (status, body) = send(&handler(), http::Method::GET, "/health").await;
    assert_eq!(status, http::StatusCode::OK);
    let health: serde_json::Value = serde_json::from_slice(&body).expect("health is JSON");
    assert!(health.get("debrid").is_none(), "{health}");
}

#[tokio::test]
async fn managed_hls_is_unavailable_and_no_install_has_a_debrid_signal() {
    let h = handler();
    let request = ManagedHlsRequest { imdb: "tt0111161".into(), ..Default::default() };
    assert_eq!(h.managed_hls(&blob(SOURCES_ONLY), &request).await.unwrap_err(), ManagedHlsError::Unavailable);
    assert_eq!(h.managed_hls(&blob(WITH_DEBRID), &request).await.unwrap_err(), ManagedHlsError::Refused);
    assert!(h.debrid_signal(&blob(SOURCES_ONLY)).is_none());
}
