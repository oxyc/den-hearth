//! The combined Den addon end to end, through `handle`: its manifest, its admission, each resource reaching its
//! service with that service's member of the config, and every per-service route answering as before.

use base64::Engine;
use hyper::{HeaderMap, Method};

use super::*;
use crate::den::Den;

/// The libsodium vector key the services' own seal tests use.
const VEC_PRIV: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
/// Bytes 0..16 as an install id.
const IID: &str = "AAECAwQFBgcICQoLDA0ODw";

fn keyring(private: &str) -> den_seal::Keyring {
    den_seal::Keyring::from_env(private, "").unwrap().unwrap()
}

/// The Den addon sealed to `key` (or plaintext with none), refusing `revoked`, epochs below `epoch`, and with
/// `require_iid` configs without an install id.
fn den_with(key: Option<&str>, revoked: &str, epoch: &str, require_iid: bool) -> Den {
    let revocation = den_seal::Revocation::from_env(revoked, Some(epoch)).requiring_install_id(require_iid);
    Den::new(key.map(keyring), false, revocation, Some("http://node.test/den".into()), "own")
}

fn plain(json: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json)
}

fn sealed(key: &str, json: &str) -> String {
    let mut framed = vec![den_seal::SEALED_VERSION];
    framed.extend(den_seal::seal(&keyring(key).keys[0].pub_key, json.as_bytes()).unwrap());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(framed)
}

const SCOUT: &str = r#""scout":{"debrid":[{"service":"torbox","token":"tb"}]}"#;
const SUBS: &str = r#""subs":{"osKey":"os"}"#;
const SUBS_AI: &str = r#""subs":{"osKey":"os","provider":"openai","apiKey":"sk"}"#;
const REEL: &str = r#""reel":{"tmdbKey":"tm"}"#;

/// A combined config: the install `IID` at epoch `ep`, and `members`.
fn config(ep: u64, members: &[&str]) -> String {
    format!(r#"{{"iid":"{IID}","ep":{ep},{}}}"#, members.join(","))
}

async fn get_from(hearth: &Arc<Hearth>, path: &str) -> (StatusCode, serde_json::Value) {
    let resp = send(hearth, path).await;
    (resp.status(), json_of(resp).await)
}

fn playback_hearth() -> Arc<Hearth> {
    hearth_den_with_options(
        Limits::default(),
        den_with(None, "", "0", false),
        Options { managed_playback: true, ..Default::default() },
    )
}

async fn playback_request(
    hearth: &Arc<Hearth>,
    method: Method,
    segment: &str,
    key: Option<&str>,
    content_type: Option<&str>,
    body: &str,
) -> Response<Body> {
    let mut request = Request::builder().method(method).uri(format!("/den/{segment}/playback"));
    if let Some(key) = key {
        request = request.header("idempotency-key", key);
    }
    if let Some(content_type) = content_type {
        request = request.header("content-type", content_type);
    }
    handle(
        hearth.clone(),
        None,
        false,
        request.body(http_body_util::Full::new(Bytes::copy_from_slice(body.as_bytes()))).unwrap(),
    )
    .await
}

async fn response_bytes(response: Response<Body>) -> (StatusCode, HeaderMap, Bytes) {
    let (parts, body) = response.into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    (parts.status, parts.headers, bytes)
}

fn neutral_content_ref(segment: &str, imdb: &str) -> String {
    let body = serde_json::json!({
        "v": 1,
        "c": den_scout::util::key_hash(segment),
        "k": "movie",
        "i": imdb,
    });
    format!(
        "content_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(&body).unwrap())
    )
}

fn neutral_episode_ref(segment: &str, imdb: &str, season: i64, episode: i64) -> String {
    let body = serde_json::json!({
        "v": 1,
        "c": den_scout::util::key_hash(segment),
        "k": "series",
        "i": imdb,
        "s": season,
        "e": episode,
    });
    format!(
        "content_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(&body).unwrap())
    )
}

fn sealed_content_ref(
    segment: &str,
    imdb: &str,
    kind: &str,
    season: Option<i64>,
    episode: Option<i64>,
) -> String {
    let mut body = serde_json::json!({
        "v": 1,
        "c": den_scout::util::key_hash(segment),
        "k": kind,
        "i": imdb,
    });
    if let Some(season) = season {
        body["s"] = serde_json::json!(season);
    }
    if let Some(episode) = episode {
        body["e"] = serde_json::json!(episode);
    }
    let mut framed = vec![den_seal::SEALED_VERSION];
    framed.extend(
        den_seal::seal(&keyring(VEC_PRIV).keys[0].pub_key, &serde_json::to_vec(&body).unwrap()).unwrap(),
    );
    format!("content_{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(framed))
}

async fn neutral_request(
    hearth: &Arc<Hearth>,
    method: Method,
    segment: &str,
    path: &str,
    version: u64,
    body: Option<serde_json::Value>,
) -> Response<Body> {
    let mut request = Request::builder()
        .method(method)
        .uri(format!("/den/{segment}/playback{path}"))
        .header("x-den-playback-sessions", "1")
        .header("x-den-client", "web")
        .header("x-den-client-version", version.to_string())
        .header("x-den-interface-locale", "en-US");
    let bytes = match body {
        Some(body) => {
            request = request.header("content-type", "application/json");
            Bytes::from(serde_json::to_vec(&body).unwrap())
        }
        None => Bytes::new(),
    };
    handle(hearth.clone(), None, false, request.body(http_body_util::Full::new(bytes)).unwrap()).await
}

#[tokio::test]
async fn neutral_playback_capability_enforces_the_coordinated_minimum() {
    let hearth = playback_hearth();
    let segment = plain(&config(0, &[SCOUT]));
    let supported = neutral_request(&hearth, Method::GET, &segment, "/capabilities", 411, None).await;
    assert_eq!(
        json_of(supported).await,
        serde_json::json!({"minimumClientVersion":411,"playbackSessions":1,"v":1})
    );
    let old = neutral_request(&hearth, Method::GET, &segment, "/capabilities", 410, None).await;
    assert_eq!(old.status(), StatusCode::UPGRADE_REQUIRED);
    let old = json_of(old).await;
    assert_eq!(
        (old["action"].as_str(), old["error"].as_str()),
        (Some("reload"), Some("minimum_client_version"))
    );
}

#[tokio::test]
async fn an_admitted_install_registers_its_tv_over_the_private_controller_socket() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let temp = tempfile::tempdir().unwrap();
    let socket = temp.path().join("controller.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        stream.read_to_end(&mut request).await.unwrap();
        let value: Value = serde_json::from_slice(&request).unwrap();
        assert_eq!(value["op"], "upsert");
        assert_eq!(value["target"]["deviceId"], "0011223344556677");
        assert_eq!(value["target"]["householdInbox"], "ab".repeat(32));
        stream.write_all(b"{\"ok\":true,\"target\":\"00112233445566778899aabbccddeeff\"}\n").await.unwrap();
    });
    let hearth = hearth_den_with_options(
        Limits::default(),
        den_with(None, "", "0", false),
        Options { controller_socket: Some(socket), ..Default::default() },
    );
    let segment = plain(&config(0, &[SCOUT, SUBS, REEL]));
    let body = serde_json::json!({
        "v": 1,
        "deviceId": "0011223344556677",
        "name": "Living Room",
        "householdInbox": "ab".repeat(32),
        "assistantLane": "cd".repeat(16),
        "bundleId": "fi.oxy.den.TEAM"
    });
    let request = Request::put(format!("/den/{segment}/wake/target"))
        .header("content-type", "application/json")
        .body(http_body_util::Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();
    let response = handle(hearth, None, false, request).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    server.await.unwrap();
}

#[tokio::test]
async fn wake_registration_refuses_bad_install_and_bad_or_unreachable_targets() {
    let hearth = hearth_den_with_options(
        Limits::default(),
        den_with(None, "", "0", false),
        Options { controller_socket: Some("/not/a/socket".into()), ..Default::default() },
    );
    let target = serde_json::json!({
        "v": 1,
        "deviceId": "0011223344556677",
        "name": "Living Room",
        "householdInbox": "ab".repeat(32),
        "assistantLane": "cd".repeat(16),
        "bundleId": "fi.oxy.den.TEAM"
    });
    let send_target = |segment: String, target: Value| {
        let hearth = hearth.clone();
        async move {
            let request = Request::put(format!("/den/{segment}/wake/target"))
                .body(http_body_util::Full::new(Bytes::from(serde_json::to_vec(&target).unwrap())))
                .unwrap();
            handle(hearth, None, false, request).await
        }
    };
    assert_eq!(send_target("bad-config".into(), target.clone()).await.status(), StatusCode::BAD_REQUEST);
    let segment = plain(&config(0, &[SCOUT, SUBS, REEL]));
    assert_eq!(
        send_target(segment.clone(), serde_json::json!({"v": 1, "extra": true})).await.status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(send_target(segment, target).await.status(), StatusCode::SERVICE_UNAVAILABLE);
}

fn guest_hearth(den: Den) -> Arc<Hearth> {
    let mut hearth = hearth_den_with_options(
        Limits::default(),
        den,
        Options { managed_playback: true, ..Default::default() },
    );
    let state = Arc::get_mut(&mut hearth).unwrap();
    let remux = Arc::get_mut(state.remux.as_mut().unwrap()).unwrap();
    remux.cfg.public_session_proxy = Some("10.0.0.2".parse().unwrap());
    remux.cfg.edge_secret = Some("edge-secret".into());
    hearth
}

fn guest_request(body: Value, peer: &str, secret: &str) -> Request<http_body_util::Full<Bytes>> {
    Request::post("/den/_guest")
        .header("content-type", "application/json")
        .header("idempotency-key", "guest-attempt")
        .header("x-den-edge-secret", secret)
        .header("x-den-owner", "grant:deadbeef")
        .extension(den_remux::Peer(peer.parse().unwrap()))
        .body(http_body_util::Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap()
}

async fn guest_overlay(hearth: &Arc<Hearth>, body: Value, peer: &str, secret: &str) -> Response<Body> {
    handle(hearth.clone(), None, false, guest_request(body, peer, secret)).await
}

fn resource_names(manifest: &serde_json::Value) -> Vec<&str> {
    manifest["resources"].as_array().unwrap().iter().map(|r| r["name"].as_str().unwrap()).collect()
}

#[tokio::test]
async fn the_manifest_declares_only_what_the_install_configured() {
    let hearth = hearth_den(Limits::default(), None, den_with(None, "", "0", false));
    for (members, want) in [
        (vec![SCOUT], vec!["stream"]),
        (vec![SUBS], vec!["subtitles"]),
        (vec![REEL], vec!["meta"]),
        (vec![SCOUT, SUBS], vec!["stream", "subtitles"]),
        (vec![SCOUT, REEL], vec!["stream", "meta"]),
        (vec![SUBS, REEL], vec!["subtitles", "meta"]),
        (vec![REEL, SUBS, SCOUT], vec!["stream", "subtitles", "meta"]),
    ] {
        let (status, manifest) =
            get_from(&hearth, &format!("/den/{}/manifest.json", plain(&config(0, &members)))).await;
        assert_eq!(status, StatusCode::OK, "{members:?}");
        assert_eq!(resource_names(&manifest), want, "{members:?}");
        assert_eq!(manifest["id"], "com.den.hearth");
        assert_eq!(manifest["name"], "Den Hearth");
        assert_eq!(manifest["denInstallId"], IID);
        assert_eq!(manifest["behaviorHints"]["configurationRequired"], false);
        // Every member takes tmdb ids: trailers natively, streams and subtitles mapped to the IMDb id in hearth.
        assert_eq!(manifest["idPrefixes"], serde_json::json!(["tt", "tmdb:"]), "{members:?}");
        for resource in manifest["resources"].as_array().unwrap() {
            assert_eq!(resource["idPrefixes"], serde_json::json!(["tt", "tmdb:"]), "{members:?}");
        }
        // Credits travel with the resource they belong to.
        let credits = manifest["denAttribution"].to_string();
        assert_eq!(credits.contains("OpenSubtitles"), members.contains(&SUBS), "{members:?}");
        assert_eq!(credits.contains("KinoCheck"), members.contains(&REEL), "{members:?}");
        assert_eq!(manifest["denCapabilities"], hearth_capabilities(), "{members:?}");
    }
    let (status, manifest) = get_from(&hearth, "/den/manifest.json").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(resource_names(&manifest), ["stream", "subtitles", "meta"]);
    assert_eq!(manifest["behaviorHints"]["configurationRequired"], true);
    assert!(manifest.get("denInstallId").is_none());
    assert_eq!(manifest["denCapabilities"], hearth_capabilities());
}

/// den-spec capabilities-v1 §5: every name clients used to infer from the `com.den.hearth` id, whatever the members.
fn hearth_capabilities() -> Value {
    serde_json::json!([
        "playbackSessions",
        "readResources",
        "jobs",
        "activity",
        "trailers",
        "wakeController",
        "segmentScan"
    ])
}

/// The capabilities field is the only addition: every key a client from before it reads is still there, unchanged.
#[tokio::test]
async fn the_manifest_adds_capabilities_and_keeps_every_existing_key() {
    let hearth = hearth_den(Limits::default(), None, den_with(None, "", "0", false));
    let (_, manifest) =
        get_from(&hearth, &format!("/den/{}/manifest.json", plain(&config(0, &[SCOUT, SUBS, REEL])))).await;
    let mut keys: Vec<&str> = manifest.as_object().unwrap().keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "behaviorHints",
            "catalogs",
            "denAttribution",
            "denCapabilities",
            "denInstallId",
            "description",
            "id",
            "idPrefixes",
            "name",
            "resources",
            "types",
            "version"
        ]
    );
}

#[tokio::test]
async fn guest_overlay_manifest_is_the_effective_union_and_never_names_an_install() {
    let hearth = guest_hearth(den_with(None, "", "0", false));
    let personal = plain(&config(0, &[SCOUT]));
    let host_scout =
        plain(r#"{"debrid":[{"service":"torbox","token":"host"}],"iid":"AAECAwQFBgcICQoLDA0ODw"}"#);
    let host_subs = plain(r#"{"osKey":"host-os","iid":"AAECAwQFBgcICQoLDA0ODw"}"#);
    let host_reel = plain(r#"{"tmdbKey":"host-tmdb","iid":"AAECAwQFBgcICQoLDA0ODw"}"#);
    let response = guest_overlay(
        &hearth,
        serde_json::json!({
            "personal": personal,
            "host": {"scout": host_scout, "subs": host_subs, "reel": host_reel},
            "request": {"method": "GET", "path": "/manifest.json"}
        }),
        "10.0.0.2",
        "edge-secret",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let manifest = json_of(response).await;
    assert_eq!(resource_names(&manifest), vec!["stream", "subtitles", "meta"]);
    assert!(manifest.get("denInstallId").is_none(), "{manifest}");
}

#[tokio::test]
async fn guest_overlay_is_concealed_from_everyone_but_the_configured_edge_peer() {
    let hearth = guest_hearth(den_with(None, "", "0", false));
    let body = serde_json::json!({
        "host": {},
        "request": {"method": "GET", "path": "/manifest.json"}
    });
    for (peer, secret) in [("10.0.0.3", "edge-secret"), ("10.0.0.2", "wrong")] {
        let response = guest_overlay(&hearth, body.clone(), peer, secret).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{peer} {secret}");
    }
}

#[tokio::test]
async fn guest_overlay_revalidates_personal_revocation_before_answering() {
    let hearth = guest_hearth(den_with(None, IID, "0", false));
    let response = guest_overlay(
        &hearth,
        serde_json::json!({
            "personal": plain(&config(0, &[SCOUT])),
            "host": {},
            "request": {"method": "GET", "path": "/manifest.json"}
        }),
        "10.0.0.2",
        "edge-secret",
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(json_of(response).await["error"], "guest_overlay_refused");
}

#[tokio::test]
async fn guest_overlay_opens_a_combined_host_hearth_without_returning_its_bearer() {
    let hearth = guest_hearth(den_with(None, "", "0", false));
    let host = plain(&config(0, &[SCOUT, SUBS, REEL]));
    let response = guest_overlay(
        &hearth,
        serde_json::json!({
            "host": {"den": host},
            "request": {"method": "GET", "path": "/manifest.json"}
        }),
        "10.0.0.2",
        "edge-secret",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(!text.contains(&host), "the host bearer left the overlay: {text}");
    let manifest: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(resource_names(&manifest), vec!["stream", "subtitles", "meta"]);
}

#[tokio::test]
async fn guest_overlay_revalidates_a_revoked_host_hearth_before_answering() {
    let host = sealed(VEC_PRIV, &config(0, &[SCOUT]));
    let hearth = guest_hearth(den_with(Some(VEC_PRIV), IID, "0", false));
    let response = guest_overlay(
        &hearth,
        serde_json::json!({
            "host": {"den": host},
            "request": {"method": "GET", "path": "/manifest.json"}
        }),
        "10.0.0.2",
        "edge-secret",
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(json_of(response).await["error"], "guest_overlay_refused");
}

#[tokio::test]
async fn guest_overlay_refuses_host_hearth_members_missing_from_this_runtime() {
    for missing in ["scout", "subs", "reel"] {
        let mut hearth = guest_hearth(den_with(None, "", "0", false));
        let state = Arc::get_mut(&mut hearth).unwrap();
        match missing {
            "scout" => state.scout = None,
            "subs" => state.subs = None,
            "reel" => state.reel = None,
            _ => unreachable!(),
        }
        let host = plain(&config(0, &[SCOUT, SUBS, REEL]));
        let body = serde_json::json!({
            "host": {"den": host},
            "request": {"method": "GET", "path": "/manifest.json"}
        });
        // The router already unmounts /den without every component; the overlay must refuse on its own too.
        let routed = guest_overlay(&hearth, body.clone(), "10.0.0.2", "edge-secret").await;
        assert_eq!(routed.status(), StatusCode::NOT_FOUND, "missing {missing}");
        let response = crate::guest::handle(&hearth, guest_request(body, "10.0.0.2", "edge-secret")).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "missing {missing}");
        assert_eq!(json_of(response).await["error"], "guest_overlay_refused", "missing {missing}");
    }
}

#[tokio::test]
async fn a_personal_only_guest_has_no_hidden_host_fallback() {
    let hearth = guest_hearth(den_with(None, "", "0", false));
    let response = guest_overlay(
        &hearth,
        serde_json::json!({
            "personal": plain(&config(0, &[SCOUT])),
            "host": {},
            "request": {
                "method": "POST",
                "path": "/playback",
                "body": {"imdb": "tt1", "directFailed": true}
            }
        }),
        "10.0.0.2",
        "edge-secret",
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert_eq!(json_of(response).await["error"], "playback_unavailable");
}

/// A guest's request through the overlay, as Edge sends it for grant `deadbeef`.
async fn guest_operation(
    hearth: &Arc<Hearth>,
    personal: Option<&str>,
    host: Value,
    request: Value,
) -> Response<Body> {
    let mut body = serde_json::json!({"host": host, "request": request});
    if let Some(personal) = personal {
        body["personal"] = serde_json::json!(personal);
    }
    guest_overlay(hearth, body, "10.0.0.2", "edge-secret").await
}

/// The host's debrid account reaches a guest only through Remux: the guest's play is a Remux session whose bytes
/// Hearth fetches from the host's Scout itself, no managed (direct TorBox) preparation runs on the host's
/// credentials, and nothing in the answer is a play ticket a player of the guest's could open. The guest cannot
/// list the host's streams or present one of its tickets either.
#[tokio::test]
async fn a_guest_plays_the_hosts_debrid_only_through_remux() {
    let host = plain(&config(0, &[SCOUT]));
    let calls = Arc::new(FacadeScoutCalls::default());
    let (hearth, _scratch) = facade_early_answer_hearth(&host, calls.clone()).await;
    let shared = serde_json::json!({"den": host});

    let play = serde_json::json!({"method": "POST", "path": "/playback", "body": {"imdb": "tt0000081"}});
    let (status, _, bytes) = response_bytes(guest_operation(&hearth, None, shared.clone(), play).await).await;
    let text = std::str::from_utf8(&bytes).unwrap();
    assert_eq!(status, StatusCode::OK, "{text}");
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(value["url"].as_str().unwrap().starts_with("/remux/s/"), "not a Remux session: {text}");
    assert!(!text.contains("/p/") && !text.contains(&host), "a ticket or the host install left: {text}");
    assert_eq!(managed_attempts(&hearth), 0, "a direct preparation ran on the host's debrid");
    assert!(
        calls.plays.lock().unwrap().iter().any(|imdb| imdb == "tt0000081"),
        "Remux never opened the release"
    );

    let list = serde_json::json!({"method": "GET", "path": "/stream/movie/tt0000081.json"});
    let response = guest_operation(&hearth, None, shared.clone(), list).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND, "the host's stream list reached a guest");
    let ticket = serde_json::json!({"method": "GET", "path": "/p/tt0000081"});
    let response = guest_operation(&hearth, None, shared, ticket).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST, "a guest presented a play ticket");
    assert_eq!(json_of(response).await["error"], "guest_overlay_refused");
}

/// A guest who brings their own debrid account plays with it as any install does: the managed (direct) preparation
/// runs on the guest's own config, and on the host's only through Remux.
#[tokio::test]
async fn a_guests_own_debrid_is_prepared_directly_and_the_hosts_never_is() {
    let hearth = trusted_offline_playback_hearth();
    let host = plain(&config(0, &[SCOUT]));
    let own = plain(
        r#"{"iid":"BAECAwQFBgcICQoLDA0ODw","ep":0,"scout":{"debrid":[{"service":"torbox","token":"guest"}]}}"#,
    );
    // An audio track keeps a request on the managed path when one is open to it.
    let play = serde_json::json!({"method": "POST", "path": "/playback", "body": {"imdb": "tt0111161", "audioTrack": 1}});
    let _ = guest_operation(&hearth, None, serde_json::json!({"den": host}), play.clone()).await;
    assert_eq!(managed_attempts(&hearth), 0, "the host's debrid was prepared for a guest");
    let _ = guest_operation(&hearth, Some(&own), serde_json::json!({"den": host}), play).await;
    assert_eq!(managed_attempts(&hearth), 1, "the guest's own debrid was not tried directly");
}

#[tokio::test]
async fn playback_route_pins_its_http_contract_end_to_end() {
    let hearth = playback_hearth();
    let segment = plain(&config(0, &[SCOUT]));

    let preflight = playback_request(&hearth, Method::OPTIONS, &segment, None, None, "").await;
    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    assert_eq!(preflight.headers()["access-control-allow-methods"], "POST, OPTIONS");
    assert_eq!(preflight.headers()["access-control-allow-headers"], "content-type, idempotency-key");
    assert_eq!(preflight.headers()["cache-control"], "no-store");

    for (name, response, status, error) in [
        (
            "wrong method",
            playback_request(&hearth, Method::GET, &segment, None, None, "").await,
            StatusCode::METHOD_NOT_ALLOWED,
            "bad_request",
        ),
        (
            "wrong media type",
            playback_request(&hearth, Method::POST, &segment, Some("attempt-1"), Some("text/plain"), "{}")
                .await,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
        ),
        (
            "missing idempotency key",
            playback_request(&hearth, Method::POST, &segment, None, Some("application/json"), "{}").await,
            StatusCode::BAD_REQUEST,
            "bad_request",
        ),
        (
            "unknown request field",
            playback_request(
                &hearth,
                Method::POST,
                &segment,
                Some("attempt-2"),
                Some("application/json"),
                r#"{"imdb":"tt1","provider":"torbox"}"#,
            )
            .await,
            StatusCode::BAD_REQUEST,
            "bad_request",
        ),
    ] {
        let (got, headers, body) = response_bytes(response).await;
        assert_eq!(got, status, "{name}");
        assert_eq!(headers["content-type"], "application/json", "{name}");
        assert_eq!(headers["cache-control"], "no-store", "{name}");
        assert!(!headers.contains_key("etag"), "{name}");
        assert!(!headers.contains_key("last-modified"), "{name}");
        assert!(!headers.contains_key("content-location"), "{name}");
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"], error, "{name}");
    }

    let oversized = format!(r#"{{"imdb":"tt1","filename":"{}"}}"#, "x".repeat(16 * 1024));
    let response = playback_request(
        &hearth,
        Method::POST,
        &segment,
        Some("attempt-large"),
        Some("application/json"),
        &oversized,
    )
    .await;
    let (status, headers, body) = response_bytes(response).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(headers["cache-control"], "no-store");
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"], "bad_request");
}

#[tokio::test]
async fn playback_idempotency_replays_one_result_and_conflicts_on_another_intent() {
    let hearth = playback_hearth();
    let segment = plain(&config(0, &[SCOUT]));
    // A well-formed but unknown replacement is refused by Remux before it asks Scout, making the complete
    // facade path deterministic and hermetic while still exercising a side-effecting operation's replay record.
    let original = r#"{"imdb":"tt1","replaces":"AAAAAAAAAAAAAAAAAAAAAA"}"#;
    let first = response_bytes(
        playback_request(
            &hearth,
            Method::POST,
            &segment,
            Some("same-attempt"),
            Some("application/json"),
            original,
        )
        .await,
    )
    .await;
    assert_eq!(first.0, StatusCode::BAD_REQUEST);

    let replay = response_bytes(
        playback_request(
            &hearth,
            Method::POST,
            &segment,
            Some("same-attempt"),
            Some("application/json"),
            original,
        )
        .await,
    )
    .await;
    assert_eq!((replay.0, &replay.1, &replay.2), (first.0, &first.1, &first.2));

    let conflict = playback_request(
        &hearth,
        Method::POST,
        &segment,
        Some("same-attempt"),
        Some("application/json"),
        r#"{"imdb":"tt2","replaces":"AAAAAAAAAAAAAAAAAAAAAA"}"#,
    )
    .await;
    let (status, headers, body) = response_bytes(conflict).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(headers["cache-control"], "no-store");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({"error": "idempotency_conflict"})
    );
}

#[tokio::test]
async fn revoked_install_admission_wins_over_a_saved_playback_answer() {
    let den = den_with(None, IID, "0", false);
    let hearth = hearth_den_with_options(
        Limits::default(),
        den,
        Options { managed_playback: true, ..Default::default() },
    );
    let segment = plain(&config(0, &[SCOUT]));
    hearth.playback.seed_completed_for_test("local", &segment, "revoked-attempt").await;

    let response = playback_request(
        &hearth,
        Method::POST,
        &segment,
        Some("revoked-attempt"),
        Some("application/json"),
        r#"{"imdb":"tt1"}"#,
    )
    .await;
    let (status, headers, body) = response_bytes(response).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(headers["cache-control"], "no-store");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({"error": "bad_request"})
    );
    assert!(!String::from_utf8_lossy(&body).contains("should-not-replay"));
}

/// The managed-playback Hearth as Den Edge reaches it (the trusted relay and its secret), whose Scout reaches no real
/// indexer or Cinemeta: every upstream URL is a closed local port, so a title has no releases and asks nothing more.
fn trusted_offline_playback_hearth() -> Arc<Hearth> {
    trusted_offline_playback_hearth_with_key(None)
}

fn trusted_offline_playback_hearth_with_key(key: Option<&str>) -> Arc<Hearth> {
    let settings = || {
        let mut s = den_scout::deps::settings_from_env(|name| {
            if name.ends_with("_URL") && name != "PUBLIC_BASE_URL" {
                "http://127.0.0.1:9".to_string()
            } else {
                String::new()
            }
        });
        s.cache_dir = String::new();
        s
    };
    let den = den_with(key, "", "0", false);
    let mut hearth = Hearth::new(
        Some(den_reel::AppState::new(den_reel::Config::from_env())),
        Some(den_subtitles::AppState::new(den_subtitles::Config::from_env())),
        Some(den_remux::AppState::new(den_remux::Config::from_env())),
        Some(scout::Scout::new(settings(), settings(), &den.scout)),
        den,
        Limits::default(),
        Options { managed_playback: true, ..Default::default() },
    );
    let state = Arc::get_mut(&mut hearth).unwrap();
    let remux = Arc::get_mut(state.remux.as_mut().unwrap()).unwrap();
    remux.cfg.public_session_proxy = Some("10.0.0.2".parse().unwrap());
    remux.cfg.edge_secret = Some("edge-secret".into());
    hearth
}

async fn cutover_request(hearth: &Arc<Hearth>, value: Value) -> Response<Body> {
    let request = Request::post("/den/_internal/jobs/cutover")
        .header("content-type", "application/json")
        .header("x-den-edge-secret", "edge-secret")
        .header("x-den-owner", "grant:deadbeef")
        .extension(den_remux::Peer("10.0.0.2".parse().unwrap()))
        .body(http_body_util::Full::new(Bytes::from(serde_json::to_vec(&value).unwrap())))
        .unwrap();
    handle(hearth.clone(), None, false, request).await
}

async fn season_catalog_request(hearth: &Arc<Hearth>, value: Value) -> Response<Body> {
    if let (Some(config), Some(target_ref)) = (value["config"].as_str(), value["target"]["ref"].as_str()) {
        hearth.jobs.register_target_for_test(IID, config, "season", target_ref);
        for episode in value["episodes"].as_array().into_iter().flatten() {
            if let Some(target_ref) = episode["target"]["ref"].as_str() {
                hearth.jobs.register_target_for_test(IID, config, "episode", target_ref);
            }
        }
    }
    let request = Request::post("/den/_internal/jobs/season-catalog")
        .header("content-type", "application/json")
        .header("x-den-edge-secret", "edge-secret")
        .header("x-den-owner", "grant:deadbeef")
        .extension(den_remux::Peer("10.0.0.2".parse().unwrap()))
        .body(http_body_util::Full::new(Bytes::from(serde_json::to_vec(&value).unwrap())))
        .unwrap();
    handle(hearth.clone(), None, false, request).await
}

async fn job_command(hearth: &Arc<Hearth>, segment: &str, value: Value) -> Response<Body> {
    if value["type"] == "start" {
        if let (Some(kind), Some(target_ref)) =
            (value["arguments"]["kind"].as_str(), value["arguments"]["target"]["ref"].as_str())
        {
            hearth.jobs.register_target_for_test(IID, segment, kind, target_ref);
        }
    }
    let request = Request::post(format!("/den/{segment}/jobs"))
        .header("content-type", "application/json")
        .header("x-den-client", "native")
        .header("x-den-client-generation", "1")
        .body(http_body_util::Full::new(Bytes::from(serde_json::to_vec(&value).unwrap())))
        .unwrap();
    handle(hearth.clone(), None, false, request).await
}

async fn job_graph(hearth: &Arc<Hearth>, segment: &str) -> Value {
    let request = Request::get(format!("/den/{segment}/jobs"))
        .header("x-den-client", "native")
        .header("x-den-client-generation", "1")
        .body(http_body_util::Empty::<Bytes>::new())
        .unwrap();
    json_of(handle(hearth.clone(), None, false, request).await).await
}

#[tokio::test]
async fn production_sealed_content_refs_start_films_and_seasons() {
    let hearth = trusted_offline_playback_hearth_with_key(Some(VEC_PRIV));
    hearth.jobs.set_phase_for_test("active");
    let segment = sealed(VEC_PRIV, &config(0, &[SCOUT]));
    let film_ref = sealed_content_ref(&segment, "tt0000300", "movie", None, None);
    let season_ref = sealed_content_ref(&segment, "tt0000400", "series", Some(4), Some(1));
    let episode_ref = sealed_content_ref(&segment, "tt0000400", "series", Some(4), Some(2));
    for target in [&film_ref, &season_ref, &episode_ref] {
        assert!(target.len() > 128, "the regression must exercise a production-sized sealed ref");
    }

    let film = job_command(
        &hearth,
        &segment,
        serde_json::json!({
            "commandId":"cmd-sealed-film","cutoverId":"test-cutover","type":"start",
            "arguments":{"kind":"film","target":{"kind":"film","ref":film_ref},"requestedAt":1}
        }),
    )
    .await;
    let status = film.status();
    let film = json_of(film).await;
    assert_eq!(status, StatusCode::OK, "{film}");

    let catalog = season_catalog_request(
        &hearth,
        serde_json::json!({
            "target":{"kind":"season","ref":season_ref},"revision":"sealed-catalog-1",
            "previousRevision":null,"config":segment,"at":2,
            "episodes":[{"target":{"kind":"episode","ref":episode_ref},"availability":"executable"}]
        }),
    )
    .await;
    let status = catalog.status();
    let catalog = json_of(catalog).await;
    assert_eq!(status, StatusCode::OK, "{catalog}");

    let season = job_command(
        &hearth,
        &segment,
        serde_json::json!({
            "commandId":"cmd-sealed-season","cutoverId":"test-cutover","type":"start",
            "arguments":{"kind":"season","target":{"kind":"season","ref":season_ref},"requestedAt":3}
        }),
    )
    .await;
    let status = season.status();
    let season = json_of(season).await;
    assert_eq!(status, StatusCode::OK, "{season}");
    assert_eq!(season["jobIds"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn resealed_completed_season_episode_is_not_duplicated_or_reopened() {
    let hearth = trusted_offline_playback_hearth_with_key(Some(VEC_PRIV));
    hearth.jobs.set_phase_for_test("active");
    let segment = sealed(VEC_PRIV, &config(0, &[SCOUT]));
    let season_ref = sealed_content_ref(&segment, "tt0000450", "series", Some(4), Some(1));
    let first_episode = sealed_content_ref(&segment, "tt0000450", "series", Some(4), Some(2));
    let resealed_episode = sealed_content_ref(&segment, "tt0000450", "series", Some(4), Some(2));
    assert_ne!(first_episode, resealed_episode, "the regression needs a freshly sealed content ref");

    let first_catalog = season_catalog_request(
        &hearth,
        serde_json::json!({
            "target":{"kind":"season","ref":season_ref.clone()},"revision":"resealed-1",
            "previousRevision":null,"config":segment.clone(),"at":1,
            "episodes":[{
                "target":{"kind":"episode","ref":first_episode},"availability":"executable"
            }]
        }),
    )
    .await;
    assert_eq!(first_catalog.status(), StatusCode::OK, "{}", json_of(first_catalog).await);
    let started = json_of(
        job_command(
            &hearth,
            &segment,
            serde_json::json!({
                "commandId":"resealed-start","cutoverId":"test-cutover","type":"start",
                "arguments":{
                    "kind":"season","target":{"kind":"season","ref":season_ref.clone()},"requestedAt":2
                }
            }),
        )
        .await,
    )
    .await;
    let request_id = started["requestId"].clone();
    let reference_id = started["referenceIds"][0].clone();
    let job_id = started["jobIds"][0].as_str().unwrap().to_owned();
    hearth.jobs.settle_playback(&job_id, "completed", 3);

    let refreshed = json_of(
        season_catalog_request(
            &hearth,
            serde_json::json!({
                "target":{"kind":"season","ref":season_ref},"revision":"resealed-2",
                "previousRevision":"resealed-1","config":segment.clone(),"at":4,
                "episodes":[{
                    "target":{"kind":"episode","ref":resealed_episode},"availability":"executable"
                }]
            }),
        )
        .await,
    )
    .await;
    assert_eq!(refreshed["appendedJobIds"], serde_json::json!([]), "{refreshed}");
    assert_eq!(refreshed["appendedReferenceIds"], serde_json::json!([]), "{refreshed}");

    let graph = job_graph(&hearth, &segment).await;
    assert_eq!(graph["records"]["jobs"].as_array().unwrap().len(), 1, "{graph}");
    assert_eq!(graph["records"]["references"].as_array().unwrap().len(), 1, "{graph}");
    assert!(graph["records"]["requests"]
        .as_array()
        .unwrap()
        .iter()
        .any(|request| { request["requestId"] == request_id && request["status"] == "completed" }));
    assert!(graph["records"]["references"]
        .as_array()
        .unwrap()
        .iter()
        .any(|reference| { reference["referenceId"] == reference_id && reference["status"] == "completed" }));
}

#[tokio::test]
async fn resealed_catalog_refresh_does_not_recreate_a_cancelled_season_child() {
    let hearth = trusted_offline_playback_hearth_with_key(Some(VEC_PRIV));
    hearth.jobs.set_phase_for_test("active");
    let segment = sealed(VEC_PRIV, &config(0, &[SCOUT]));
    let season_ref = sealed_content_ref(&segment, "tt0000451", "series", Some(4), Some(1));
    let first_refs = [
        sealed_content_ref(&segment, "tt0000451", "series", Some(4), Some(2)),
        sealed_content_ref(&segment, "tt0000451", "series", Some(4), Some(3)),
    ];
    let refreshed_refs = [
        sealed_content_ref(&segment, "tt0000451", "series", Some(4), Some(2)),
        sealed_content_ref(&segment, "tt0000451", "series", Some(4), Some(3)),
    ];
    for (first, refreshed) in first_refs.iter().zip(&refreshed_refs) {
        assert!(first.len() > 128);
        assert_ne!(first, refreshed, "the regression needs freshly sealed episode refs");
    }

    let catalog = |revision: &str, previous: Value, refs: &[String; 2], at: i64| {
        serde_json::json!({
            "target":{"kind":"season","ref":season_ref},"revision":revision,
            "previousRevision":previous,"config":segment,"at":at,
            "episodes":refs.iter().map(|target| serde_json::json!({
                "target":{"kind":"episode","ref":target},"availability":"executable"
            })).collect::<Vec<_>>()
        })
    };
    let registered =
        season_catalog_request(&hearth, catalog("cancelled-child-1", Value::Null, &first_refs, 1)).await;
    assert_eq!(registered.status(), StatusCode::OK, "{}", json_of(registered).await);
    let started = json_of(
        job_command(
            &hearth,
            &segment,
            serde_json::json!({
                "commandId":"cancelled-child-start","cutoverId":"test-cutover","type":"start",
                "arguments":{
                    "kind":"season","target":{"kind":"season","ref":season_ref},"requestedAt":2
                }
            }),
        )
        .await,
    )
    .await;
    let request_id = started["requestId"].clone();
    let cancelled_reference = started["referenceIds"][0].clone();
    let active_reference = started["referenceIds"][1].clone();
    let cancelled_job = started["jobIds"][0].as_str().unwrap().to_owned();
    let active_job = started["jobIds"][1].clone();
    let cancelled = json_of(
        job_command(
            &hearth,
            &segment,
            serde_json::json!({
                "commandId":"cancelled-child-cancel","cutoverId":"test-cutover","type":"cancel",
                "arguments":{"referenceId":cancelled_reference,"at":3}
            }),
        )
        .await,
    )
    .await;
    assert_eq!(cancelled["cancelledJobIds"], serde_json::json!([cancelled_job]));

    crate::jobs::tick(&hearth, 4).await;
    assert!(
        !hearth.jobs.has_execution_for_test(&cancelled_job),
        "the regression must refresh after scheduler cancellation cleanup removed execution"
    );

    let refreshed = json_of(
        season_catalog_request(
            &hearth,
            catalog("cancelled-child-2", serde_json::json!("cancelled-child-1"), &refreshed_refs, 5),
        )
        .await,
    )
    .await;
    assert_eq!(refreshed["appendedJobIds"], serde_json::json!([]), "{refreshed}");
    assert_eq!(refreshed["appendedReferenceIds"], serde_json::json!([]), "{refreshed}");

    let graph = job_graph(&hearth, &segment).await;
    assert_eq!(graph["records"]["jobs"].as_array().unwrap().len(), 2, "{graph}");
    assert_eq!(graph["records"]["references"].as_array().unwrap().len(), 2, "{graph}");
    assert!(graph["records"]["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .any(|job| { job["jobId"] == cancelled_job && job["state"] == "cancelled" }));
    assert!(graph["records"]["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .any(|job| { job["jobId"] == active_job && job["state"] == "queued" }));
    assert!(graph["records"]["references"].as_array().unwrap().iter().any(|reference| {
        reference["referenceId"] == cancelled_reference && reference["status"] == "cancelled"
    }));
    assert!(graph["records"]["references"].as_array().unwrap().iter().any(|reference| {
        reference["referenceId"] == active_reference && reference["status"] == "active"
    }));
    assert!(graph["records"]["requests"]
        .as_array()
        .unwrap()
        .iter()
        .any(|request| { request["requestId"] == request_id && request["status"] == "active" }));
}

#[tokio::test]
async fn completed_film_and_season_jobs_settle_reused_starts_and_expansion() {
    let hearth = trusted_offline_playback_hearth();
    hearth.jobs.set_phase_for_test("active");
    let segment = plain(&config(0, &[SCOUT]));
    let film_ref = neutral_content_ref(&segment, "tt0000500");
    let start = |command_id: &str, kind: &str, target: &str, at: i64| {
        serde_json::json!({
            "commandId":command_id,"cutoverId":"test-cutover","type":"start",
            "arguments":{"kind":kind,"target":{"kind":kind,"ref":target},"requestedAt":at}
        })
    };

    let first_film =
        json_of(job_command(&hearth, &segment, start("film-one", "film", &film_ref, 1)).await).await;
    let film_job = first_film["jobIds"][0].as_str().unwrap();
    hearth.jobs.settle_playback(film_job, "completed", 2);
    let reused_film =
        json_of(job_command(&hearth, &segment, start("film-two", "film", &film_ref, 3)).await).await;
    assert_eq!(reused_film["jobIds"][0], film_job);

    let season_ref = "content_completed_season";
    let first_episode = neutral_episode_ref(&segment, "tt0000600", 6, 1);
    let second_episode = neutral_episode_ref(&segment, "tt0000600", 6, 2);
    let catalog = |revision: &str, previous: Value, episodes: &[&String], at: i64| {
        serde_json::json!({
            "target":{"kind":"season","ref":season_ref},"revision":revision,
            "previousRevision":previous,"config":segment,"at":at,
            "episodes":episodes.iter().map(|target| serde_json::json!({
                "target":{"kind":"episode","ref":target},"availability":"executable"
            })).collect::<Vec<_>>()
        })
    };
    let registered =
        season_catalog_request(&hearth, catalog("completed-1", Value::Null, &[&first_episode], 4)).await;
    assert_eq!(registered.status(), StatusCode::OK, "{}", json_of(registered).await);
    let first_season =
        json_of(job_command(&hearth, &segment, start("season-one", "season", season_ref, 5)).await).await;
    let season_job = first_season["jobIds"][0].as_str().unwrap();
    hearth.jobs.settle_playback(season_job, "completed", 6);

    let direct =
        json_of(job_command(&hearth, &segment, start("episode-two", "episode", &second_episode, 7)).await)
            .await;
    let second_job = direct["jobIds"][0].as_str().unwrap();
    hearth.jobs.settle_playback(second_job, "completed", 8);
    let expanded = json_of(
        season_catalog_request(
            &hearth,
            catalog("completed-2", serde_json::json!("completed-1"), &[&first_episode, &second_episode], 9),
        )
        .await,
    )
    .await;
    let expanded_reference = expanded["appendedReferenceIds"][0].as_str().unwrap();

    let reused_season =
        json_of(job_command(&hearth, &segment, start("season-two", "season", season_ref, 10)).await).await;
    assert_eq!(reused_season["jobIds"].as_array().unwrap().len(), 2);
    let graph = job_graph(&hearth, &segment).await;
    let requests = graph["records"]["requests"].as_array().unwrap();
    let references = graph["records"]["references"].as_array().unwrap();
    for request_id in [
        reused_film["requestId"].as_str().unwrap(),
        first_season["requestId"].as_str().unwrap(),
        reused_season["requestId"].as_str().unwrap(),
    ] {
        assert!(requests
            .iter()
            .any(|request| { request["requestId"] == request_id && request["status"] == "completed" }));
    }
    assert!(references.iter().any(|reference| {
        reference["referenceId"] == reused_film["referenceIds"][0] && reference["status"] == "completed"
    }));
    assert!(references.iter().any(|reference| {
        reference["referenceId"] == expanded_reference && reference["status"] == "completed"
    }));
    for reference_id in reused_season["referenceIds"].as_array().unwrap() {
        assert!(references.iter().any(|reference| {
            reference["referenceId"] == *reference_id && reference["status"] == "completed"
        }));
    }
}

#[tokio::test]
async fn durable_job_cutover_fences_converts_and_exposes_only_the_neutral_graph() {
    let directory = tempfile::tempdir().unwrap();
    let mut hearth = trusted_offline_playback_hearth();
    Arc::get_mut(&mut hearth).unwrap().jobs =
        crate::jobs::Jobs::new(Some(directory.path().join("hearth-jobs.json")));
    let segment = plain(&config(0, &[SCOUT]));

    let begin =
        cutover_request(&hearth, serde_json::json!({"action":"begin","minimumClientGeneration":1})).await;
    let status = begin.status();
    let begin = json_of(begin).await;
    assert_eq!(status, StatusCode::OK, "{begin}");
    let cutover_id = begin["marker"]["cutoverId"].as_str().unwrap().to_owned();
    for command in [
        serde_json::json!({"action":"acknowledge","cutoverId":cutover_id.clone(),"fence":"edge","at":150}),
        serde_json::json!({"action":"acknowledge","cutoverId":cutover_id.clone(),"fence":"legacyScheduler","at":160}),
    ] {
        let response = cutover_request(&hearth, command).await;
        let status = response.status();
        let body = json_of(response).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let row = serde_json::json!({
        "kind":"set","schema":2,"name":"download:tv:1399:2:2","values":{
            "title":{"value":{"string":"{\"episode\":2,\"mediaId\":1399,\"mediaType\":\"tv\",\"season\":2}"},"at":[100,0,"device"]},
            "queuedAt":{"value":{"int":100},"at":[100,0,"device"]},
            "exhausted":{"value":{"bool":true},"at":[100,0,"device"]}
        }
    });
    let response = cutover_request(
        &hearth,
        serde_json::json!({
            "action":"commit","cutoverId":cutover_id.clone(),"legacySnapshotRevision":"revision-e2e",
            "legacyLeaseRow":{"kind":"set","schema":2,"name":"download-lease","values":{
                "lease":{"value":{"strings":["apple-tv","8"]},"at":[100,0,"device"]}
            }},
            "legacyRows":[row],"probeReceipts":[],"discardedStoredFields":["lease","retries"],
            "activatedAt":200,
            "providerHandoffs":[{
                "sourceName":"download:tv:1399:2:2","config":segment.clone(),
                "item":{"key":"tv:1399:2:2","imdb":"tt0001399","season":2,"episode":2,"since":0}
            }]
        }),
    )
    .await;
    let status = response.status();
    let body = json_of(response).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let request = |generation: u64| {
        Request::get(format!("/den/{segment}/jobs"))
            .header("x-den-client", "native")
            .header("x-den-client-generation", generation)
            .body(http_body_util::Empty::<Bytes>::new())
            .unwrap()
    };
    let outdated = handle(hearth.clone(), None, false, request(0)).await;
    assert_eq!(outdated.status(), StatusCode::UPGRADE_REQUIRED);
    assert_eq!(json_of(outdated).await["error"], "client_update_required");

    let current = handle(hearth.clone(), None, false, request(1)).await;
    assert_eq!(current.status(), StatusCode::OK);
    let current = json_of(current).await;
    assert_eq!(current["denJobs"]["phase"], "active");
    assert_eq!(current["records"]["jobs"][0]["state"], "wanted");
    let encoded = current.to_string();
    for forbidden in ["release", "identity", "url", "retries", "lease"] {
        assert!(!encoded.contains(forbidden), "leaked {forbidden}: {current}");
    }

    let content_ref = neutral_content_ref(&segment, "tt0000099");
    let start = serde_json::json!({
        "commandId":"cmd-start","cutoverId":cutover_id.clone(),"type":"start",
        "arguments":{"kind":"film","target":{"kind":"film","ref":content_ref},"requestedAt":300}
    });
    let first = job_command(&hearth, &segment, start.clone()).await;
    assert_eq!(first.status(), StatusCode::OK);
    let first = json_of(first).await;
    let replay = job_command(&hearth, &segment, start).await;
    assert_eq!(replay.status(), StatusCode::OK);
    let replay = json_of(replay).await;
    assert_eq!(replay["requestId"], first["requestId"]);
    assert_eq!(replay["referenceIds"], first["referenceIds"]);
    assert_eq!(replay["jobIds"], first["jobIds"]);

    let conflict = job_command(
        &hearth,
        &segment,
        serde_json::json!({
            "commandId":"cmd-start","cutoverId":cutover_id.clone(),"type":"start",
            "arguments":{"kind":"film","target":{"kind":"film","ref":neutral_content_ref(&segment, "tt0000100")},"requestedAt":300}
        }),
    )
    .await;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert_eq!(json_of(conflict).await["error"], "command_id_conflict");

    let season_target = "content-season-four";
    let season_start = serde_json::json!({
        "commandId":"cmd-season","cutoverId":cutover_id.clone(),"type":"start",
        "arguments":{"kind":"season","target":{"kind":"season","ref":season_target},"requestedAt":400}
    });
    let unavailable = job_command(&hearth, &segment, season_start.clone()).await;
    assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json_of(unavailable).await["error"], "season_catalog_unavailable");

    let episode_refs: Vec<String> =
        (1..=4).map(|episode| neutral_episode_ref(&segment, "tt0000400", 4, episode)).collect();
    let catalog = |revision: &str, previous: Value, count: usize| {
        serde_json::json!({
            "target":{"kind":"season","ref":season_target},"revision":revision,
            "previousRevision":previous,"config":segment.clone(),"at":450,
            "episodes":episode_refs[..count].iter().enumerate().map(|(index, target)| serde_json::json!({
                "target":{"kind":"episode","ref":target},
                "availability":if index == 1 || index == 3 { "wanted" } else { "executable" },
            })).collect::<Vec<_>>()
        })
    };
    let first_catalog = catalog("catalog-1", Value::Null, 3);
    let registered = season_catalog_request(&hearth, first_catalog.clone()).await;
    assert_eq!(registered.status(), StatusCode::OK, "{}", json_of(registered).await);

    let started = job_command(&hearth, &segment, season_start.clone()).await;
    assert_eq!(started.status(), StatusCode::OK);
    let started = json_of(started).await;
    assert_eq!(started["referenceIds"].as_array().unwrap().len(), 3);
    assert_eq!(started["jobIds"].as_array().unwrap().len(), 3);
    let replay = json_of(job_command(&hearth, &segment, season_start).await).await;
    assert_eq!(replay["referenceIds"], started["referenceIds"]);
    assert_eq!(replay["jobIds"], started["jobIds"]);

    let graph = json_of(handle(hearth.clone(), None, false, request(1)).await).await;
    let season_jobs = started["jobIds"].as_array().unwrap();
    let states: Vec<&str> = season_jobs
        .iter()
        .map(|id| {
            graph["records"]["jobs"].as_array().unwrap().iter().find(|job| job["jobId"] == *id).unwrap()
                ["state"]
                .as_str()
                .unwrap()
        })
        .collect();
    assert_eq!(states, ["queued", "wanted", "queued"]);

    let direct = json_of(
        job_command(
            &hearth,
            &segment,
            serde_json::json!({
                "commandId":"cmd-direct","cutoverId":cutover_id.clone(),"type":"start",
                "arguments":{"kind":"episode","target":{"kind":"episode","ref":episode_refs[0]},"requestedAt":425}
            }),
        )
        .await,
    )
    .await;
    let second_catalog = catalog("catalog-2", serde_json::json!("catalog-1"), 4);
    let expanded = json_of(season_catalog_request(&hearth, second_catalog.clone()).await).await;
    assert_eq!(expanded["appendedReferenceIds"].as_array().unwrap().len(), 1);
    assert_eq!(expanded["appendedJobIds"].as_array().unwrap().len(), 1);
    assert_eq!(json_of(season_catalog_request(&hearth, second_catalog).await).await, expanded);

    let graph = json_of(handle(hearth.clone(), None, false, request(1)).await).await;
    let references = graph["records"]["references"].as_array().unwrap();
    assert_eq!(
        references.iter().filter(|reference| reference["requestId"] == started["requestId"]).count(),
        4
    );
    assert_eq!(
        references.iter().filter(|reference| reference["requestId"] == direct["requestId"]).count(),
        1,
        "a direct episode request must not expand with its season"
    );

    let shared_reference = direct["referenceIds"][0].clone();
    let shared_job = direct["jobIds"][0].clone();
    let cancelled = json_of(
        job_command(
            &hearth,
            &segment,
            serde_json::json!({
                "commandId":"cmd-cancel-direct","cutoverId":cutover_id.clone(),"type":"cancel",
                "arguments":{"referenceId":shared_reference,"at":500}
            }),
        )
        .await,
    )
    .await;
    assert_eq!(cancelled["cancelledReferenceIds"], serde_json::json!([shared_reference]));
    assert_eq!(cancelled["cancelledJobIds"], serde_json::json!([]));
    assert_ne!(hearth.jobs.state_for_test(shared_job.as_str().unwrap()).as_deref(), Some("cancelled"));

    let retry_job = started["jobIds"][2].as_str().unwrap();
    let retry_reference = started["referenceIds"][2].as_str().unwrap();
    hearth.jobs.settle_playback(retry_job, "failed", 510);
    let retried = json_of(
        job_command(
            &hearth,
            &segment,
            serde_json::json!({
                "commandId":"cmd-retry-child","cutoverId":cutover_id,"type":"retry",
                "arguments":{"jobId":retry_job,"referenceId":retry_reference,"at":520}
            }),
        )
        .await,
    )
    .await;
    assert_eq!(retried["jobId"], retry_job);
    assert_eq!(retried["attempt"], 2);
}

/// `trusted_offline_playback_hearth` with Remux reaching Scout in process, as bootstrap wires it, so a play gets as
/// far as Scout's stream list (empty: no indexer answers) and ends in Remux's own refusal.
fn wired_offline_playback_hearth() -> Arc<Hearth> {
    let mut hearth = trusted_offline_playback_hearth();
    let state = Arc::get_mut(&mut hearth).unwrap();
    let remux = Arc::get_mut(state.remux.as_mut().unwrap()).unwrap();
    remux.cfg.scout_origins.push(crate::playback::DEN_SCOUT_ORIGIN.to_string());
    crate::inproc::install(&hearth, &[], &[]);
    hearth
}

/// How many managed (TorBox) preparations Hearth attempted, whatever came of them.
fn managed_attempts(hearth: &Hearth) -> u64 {
    let mut metrics = String::new();
    hearth.playback.render(&mut metrics);
    metrics
        .lines()
        .filter(|line| line.starts_with("den_hearth_playback_managed_prepare_total{"))
        .map(|line| line.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
        .sum()
}

async fn edge_playback(hearth: &Arc<Hearth>, segment: &str, key: &str, body: Value) -> Response<Body> {
    let request = Request::post(format!("/den/{segment}/playback"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .header("x-den-edge-secret", "edge-secret")
        .header("x-den-managed-playback", "1")
        .header("x-den-early-answer", "1")
        .extension(den_remux::Peer("10.0.0.2".parse().unwrap()))
        .body(http_body_util::Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();
    handle(hearth.clone(), None, false, request).await
}

pub(crate) struct FacadeScoutCalls {
    lists: std::sync::Mutex<Vec<(String, Option<String>)>>,
    plays: std::sync::Mutex<Vec<String>>,
    cancelled_list_started: tokio::sync::Semaphore,
    cancelled_list_release: tokio::sync::Semaphore,
    /// The `denSource.sourceOptionId` the fake list gives its one release.
    source_option: std::sync::Mutex<String>,
}

impl Default for FacadeScoutCalls {
    fn default() -> Self {
        Self {
            lists: std::sync::Mutex::new(Vec::new()),
            plays: std::sync::Mutex::new(Vec::new()),
            cancelled_list_started: tokio::sync::Semaphore::new(0),
            cancelled_list_release: tokio::sync::Semaphore::new(0),
            source_option: std::sync::Mutex::new("src_exact".into()),
        }
    }
}

/// A production-shaped `/playback` fixture: the facade rewrites into the real Remux handler, while only Scout's
/// list/play boundary is replaced. The fake records what Remux asked, rather than reading the facade request itself,
/// so losing or changing the viewer header before `Want::early_answer` makes the assertion fail.
pub(crate) async fn facade_early_answer_hearth(
    segment: &str,
    calls: Arc<FacadeScoutCalls>,
) -> (Arc<Hearth>, tempfile::TempDir) {
    let scratch = tempfile::tempdir().unwrap();
    let media = Arc::new(Bytes::from(
        std::fs::read(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../remux/testdata/h264.mkv"))
            .unwrap(),
    ));
    let segment = segment.to_string();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let calls = calls.clone();
            let media = media.clone();
            let segment = segment.clone();
            tokio::spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |req: Request<Incoming>| {
                            let calls = calls.clone();
                            let media = media.clone();
                            let segment = segment.clone();
                            async move {
                                let path = req.uri().path();
                                if let Some(imdb) = path
                                    .strip_prefix(&format!("/den/{segment}/stream/movie/"))
                                    .and_then(|path| path.strip_suffix(".json"))
                                {
                                    let early = req
                                        .headers()
                                        .get("x-den-early-answer")
                                        .and_then(|value| value.to_str().ok())
                                        .map(str::to_string);
                                    let first_cancelled = {
                                        let mut lists = calls.lists.lock().unwrap();
                                        let first =
                                            imdb == "tt0000071" && !lists.iter().any(|(id, _)| id == imdb);
                                        lists.push((imdb.to_string(), early));
                                        first
                                    };
                                    if first_cancelled {
                                        calls.cancelled_list_started.add_permits(1);
                                        calls.cancelled_list_release.acquire().await.unwrap().forget();
                                    }
                                    let option = calls.source_option.lock().unwrap().clone();
                                    let body = serde_json::json!({"streams": [{
                                        "url": format!("{}/{segment}/p/{imdb}", crate::playback::DEN_ADDON_BASE),
                                        "attributes": {"cached": true, "codec": "h264", "label": "facade early success"},
                                        "behaviorHints": {"filename": format!("facade-{imdb}.mkv")},
                                        "denSource": {"sourceOptionId":option}
                                    }]});
                                    return Ok::<_, std::convert::Infallible>(
                                        Response::builder()
                                            .header("content-type", "application/json")
                                            .body(http_body_util::Full::new(Bytes::from(
                                                serde_json::to_vec(&body).unwrap(),
                                            )))
                                            .unwrap(),
                                    );
                                }
                                if let Some(imdb) = path.strip_prefix(&format!("/den/{segment}/p/")) {
                                    if req
                                        .headers()
                                        .get(den_http::X_DEN_SERVICE_READ)
                                        .is_some_and(|value| value == "1")
                                    {
                                        calls.plays.lock().unwrap().push(imdb.to_string());
                                    }
                                    let size = media.len();
                                    let range = req
                                        .headers()
                                        .get("range")
                                        .and_then(|value| value.to_str().ok())
                                        .and_then(|value| value.strip_prefix("bytes="))
                                        .and_then(|value| value.split_once('-'))
                                        .and_then(|(start, end)| {
                                            let start = start.parse::<usize>().ok()?;
                                            let end = end
                                                .parse::<usize>()
                                                .ok()
                                                .unwrap_or(size.saturating_sub(1))
                                                .min(size.saturating_sub(1));
                                            (start <= end).then_some((start, end))
                                        });
                                    let (status, start, end) =
                                        range.map_or((StatusCode::OK, 0, size - 1), |(start, end)| {
                                            (StatusCode::PARTIAL_CONTENT, start, end)
                                        });
                                    let bytes = Bytes::copy_from_slice(&media[start..=end]);
                                    let mut response = Response::builder()
                                        .status(status)
                                        .header("content-type", "video/x-matroska")
                                        .header("accept-ranges", "bytes")
                                        .header("content-length", bytes.len());
                                    if status == StatusCode::PARTIAL_CONTENT {
                                        response = response
                                            .header("content-range", format!("bytes {start}-{end}/{size}"));
                                    }
                                    return Ok(response.body(http_body_util::Full::new(bytes)).unwrap());
                                }
                                Ok(Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(http_body_util::Full::new(Bytes::new()))
                                    .unwrap())
                            }
                        }),
                    )
                    .await;
            });
        }
    });

    let mut hearth = playback_hearth();
    let state = Arc::get_mut(&mut hearth).unwrap();
    let remux = Arc::get_mut(state.remux.as_mut().unwrap()).unwrap();
    remux.cfg.public_session_proxy = Some("10.0.0.2".parse().unwrap());
    remux.cfg.edge_secret = Some("edge-secret".into());
    remux.cfg.scout_origins.push(crate::playback::DEN_SCOUT_ORIGIN.to_string());
    remux.cfg.origin_aliases = vec![(crate::playback::DEN_SCOUT_ORIGIN.to_string(), origin)];
    remux.cfg.scratch_dir = scratch.path().to_path_buf();
    (hearth, scratch)
}

#[tokio::test]
async fn neutral_session_reuses_one_remux_owner_and_keeps_its_control_identities() {
    let segment = plain(&config(0, &[SCOUT]));
    let calls = Arc::new(FacadeScoutCalls::default());
    let (hearth, _scratch) = facade_early_answer_hearth(&segment, calls.clone()).await;
    let content_ref = neutral_content_ref(&segment, "tt0000072");
    let start = serde_json::json!({
        "contentRef":content_ref,
        "continuityId":"binge-one",
        "delivery":"lan",
        "requestId":"start-one",
        "selection":{"mode":"explicit","sourceOptionId":"src_exact"},
        "v":1
    });
    let first = neutral_request(&hearth, Method::POST, &segment, "/sessions", 411, Some(start.clone())).await;
    assert_eq!(first.status(), StatusCode::OK);
    let first = json_of(first).await;
    assert_eq!(first["availability"], "ready", "{first}");
    assert_eq!(first["continuityId"], "binge-one");
    for identity in ["sessionId", "preparationHandle", "jobId", "receiptId"] {
        assert!(first[identity].as_str().is_some_and(|value| !value.is_empty()), "{identity}: {first}");
    }
    assert_eq!(calls.lists.lock().unwrap().len(), 1, "one underlying preparation");

    let replay = neutral_request(&hearth, Method::POST, &segment, "/sessions", 411, Some(start)).await;
    let replay = json_of(replay).await;
    for identity in ["sessionId", "preparationHandle", "jobId", "receiptId", "continuityId"] {
        assert_eq!(replay[identity], first[identity], "{identity}");
    }
    assert_eq!(calls.lists.lock().unwrap().len(), 1, "replay created no session or job");

    let session = first["sessionId"].as_str().unwrap();
    let renewed = neutral_request(
        &hearth,
        Method::POST,
        &segment,
        &format!("/sessions/{session}/renew"),
        411,
        Some(serde_json::json!({"requestId":"renew-one","v":1})),
    )
    .await;
    let renewed = json_of(renewed).await;
    for identity in ["sessionId", "preparationHandle", "jobId", "receiptId", "continuityId"] {
        assert_eq!(renewed[identity], first[identity], "{identity}");
    }

    let closed = neutral_request(
        &hearth,
        Method::POST,
        &segment,
        &format!("/sessions/{session}/close"),
        411,
        Some(serde_json::json!({"requestId":"close-one","v":1})),
    )
    .await;
    assert_eq!(json_of(closed).await, serde_json::json!({"closed":true,"sessionId":session,"v":1}));
    let closed_replay = neutral_request(
        &hearth,
        Method::POST,
        &segment,
        &format!("/sessions/{session}/close"),
        411,
        Some(serde_json::json!({"requestId":"close-one","v":1})),
    )
    .await;
    assert_eq!(json_of(closed_replay).await, serde_json::json!({"closed":true,"sessionId":session,"v":1}));
}

#[tokio::test]
async fn neutral_immediate_start_bounds_a_legacy_accepted_result() {
    let hearth = playback_hearth();
    let segment = plain(&config(0, &[SCOUT]));
    let request_id = "start-accepted";
    let legacy_key = format!("n-{:016x}", den_http::stable_hash(request_id.as_bytes()));
    hearth
        .playback
        .seed_playback_response_for_test(
            "local",
            &segment,
            &legacy_key,
            serde_json::json!({"imdb":"tt0000074","sourceOptionId":"src_exact"}),
            (StatusCode::ACCEPTED, serde_json::json!({"progress":{"percent":42}})),
        )
        .await;

    let response = neutral_request(
        &hearth,
        Method::POST,
        &segment,
        "/sessions",
        411,
        Some(serde_json::json!({
            "contentRef":neutral_content_ref(&segment, "tt0000074"),
            "delivery":"lan",
            "requestId":request_id,
            "selection":{"mode":"explicit","sourceOptionId":"src_exact"},
            "v":1
        })),
    )
    .await;
    let response = json_of(response).await;
    assert_eq!(response["availability"], "failed", "{response}");
    assert_eq!(response["attempt"], 1);
    assert_eq!(response["failure"]["code"], "temporarily_unavailable");
    assert!(response["allowedActions"].as_array().unwrap().iter().any(|action| action == "retry"));
}

#[tokio::test]
async fn neutral_session_retry_bounds_a_legacy_accepted_result() {
    let hearth = playback_hearth();
    let segment = plain(&config(0, &[SCOUT]));
    let legacy_request = serde_json::json!({"imdb":"tt0000075","sourceOptionId":"src_exact"});
    for (request_id, status, body) in [
        ("start-failed", StatusCode::NOT_FOUND, serde_json::json!({"error":"no_release"})),
        ("retry-accepted", StatusCode::ACCEPTED, serde_json::json!({"progress":{"percent":67}})),
    ] {
        let legacy_key = format!("n-{:016x}", den_http::stable_hash(request_id.as_bytes()));
        hearth
            .playback
            .seed_playback_response_for_test(
                "local",
                &segment,
                &legacy_key,
                legacy_request.clone(),
                (status, body),
            )
            .await;
    }

    let started = neutral_request(
        &hearth,
        Method::POST,
        &segment,
        "/sessions",
        411,
        Some(serde_json::json!({
            "contentRef":neutral_content_ref(&segment, "tt0000075"),
            "delivery":"lan",
            "requestId":"start-failed",
            "selection":{"mode":"explicit","sourceOptionId":"src_exact"},
            "v":1
        })),
    )
    .await;
    let started = json_of(started).await;
    assert_eq!(started["availability"], "unavailable", "{started}");
    let session = started["sessionId"].as_str().unwrap();

    let retried = neutral_request(
        &hearth,
        Method::POST,
        &segment,
        &format!("/sessions/{session}/retry"),
        411,
        Some(serde_json::json!({"requestId":"retry-accepted","v":1})),
    )
    .await;
    let retried = json_of(retried).await;
    assert_eq!(retried["availability"], "failed", "{retried}");
    assert_eq!(retried["attempt"], 2);
    assert_eq!(retried["failure"]["code"], "temporarily_unavailable");
    assert!(retried["allowedActions"].as_array().unwrap().iter().any(|action| action == "retry"));
}

#[tokio::test]
async fn neutral_preparation_is_recheckable_while_the_legacy_job_runs() {
    let segment = plain(&config(0, &[SCOUT]));
    let calls = Arc::new(FacadeScoutCalls::default());
    let (hearth, _scratch) = facade_early_answer_hearth(&segment, calls.clone()).await;
    let prepare = serde_json::json!({
        "contentRef":neutral_content_ref(&segment, "tt0000071"),
        "requestId":"prepare-one",
        "selection":{"mode":"explicit","sourceOptionId":"src_exact"},
        "v":1
    });

    let first =
        neutral_request(&hearth, Method::POST, &segment, "/preparations", 411, Some(prepare.clone())).await;
    let first = json_of(first).await;
    assert_eq!(first["availability"], "preparing", "{first}");
    assert_eq!(first["progress"], serde_json::json!({"percent":0}));
    assert_eq!(first["allowedActions"], serde_json::json!(["close"]));
    let handle = first["preparationHandle"].clone();
    let job = first["jobId"].clone();

    tokio::time::timeout(std::time::Duration::from_secs(1), calls.cancelled_list_started.acquire())
        .await
        .expect("the retained legacy route started")
        .unwrap()
        .forget();
    let replay =
        neutral_request(&hearth, Method::POST, &segment, "/preparations", 411, Some(prepare.clone())).await;
    let replay = json_of(replay).await;
    assert_eq!(replay["availability"], "preparing", "{replay}");
    assert_eq!(replay["preparationHandle"], handle);
    assert_eq!(replay["jobId"], job);
    assert_eq!(calls.lists.lock().unwrap().len(), 1, "a recheck did not restart preparation");

    calls.cancelled_list_release.add_permits(1);
    let ready = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let response =
                neutral_request(&hearth, Method::POST, &segment, "/preparations", 411, Some(prepare.clone()))
                    .await;
            let response = json_of(response).await;
            if response["availability"] != "preparing" {
                break response;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the retained legacy route completed");
    assert_eq!(ready["availability"], "ready", "{ready}");
    assert_eq!(ready["selection"], serde_json::json!({"mode":"explicit","sourceOptionId":"src_exact"}));
    assert_eq!(calls.lists.lock().unwrap().len(), 1);
    assert_eq!(*calls.plays.lock().unwrap(), ["tt0000071"]);
}

#[tokio::test]
async fn neutral_explicit_source_miss_is_not_replaced_by_automatic_ranking() {
    let segment = plain(&config(0, &[SCOUT]));
    let calls = Arc::new(FacadeScoutCalls::default());
    let (hearth, _scratch) = facade_early_answer_hearth(&segment, calls).await;
    let start = serde_json::json!({
        "contentRef":neutral_content_ref(&segment, "tt0000073"),
        "delivery":"lan",
        "requestId":"start-missing",
        "selection":{"mode":"explicit","sourceOptionId":"src_missing"},
        "v":1
    });
    let response = neutral_request(&hearth, Method::POST, &segment, "/sessions", 411, Some(start)).await;
    let response = json_of(response).await;
    assert_ne!(response["availability"], "ready", "{response}");
    assert_eq!(response["failure"]["scope"], "source", "{response}");
}

/// The legacy facade's answer for one neutral operation, under the key the neutral layer derives from its request id.
/// It replays only for exactly `request`: a neutral body that drops or adds a member is an idempotency conflict, so
/// a ready answer proves what the neutral layer asked the facade for.
async fn seed_legacy(
    hearth: &Arc<Hearth>,
    segment: &str,
    request_id: &str,
    request: Value,
    answer: (StatusCode, Value),
) {
    let key = format!("n-{:016x}", den_http::stable_hash(request_id.as_bytes()));
    hearth.playback.seed_playback_response_for_test("local", segment, &key, request, answer).await;
}

// playback-sessions-v1 `player`: a start that names a receiver asks the facade as a receiver, and the session keeps
// that intent through retry, renew, a track change and a replacement that does not name another.
#[tokio::test]
async fn neutral_receiver_intent_reaches_the_facade_and_stays_with_the_session() {
    let hearth = playback_hearth();
    let segment = plain(&config(0, &[SCOUT]));
    let airplay = |extra: Value| {
        let mut request =
            serde_json::json!({"imdb":"tt0000081","sourceOptionId":"src_exact","player":"airplay"});
        request.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        request
    };
    let ready = serde_json::json!({
        "url":"https://media.invalid/receiver.m3u8",
        "audioTracks":[{"language":"en","name":"English"},{"language":"es","name":"Spanish"}]
    });
    let empty = serde_json::json!({});
    seed_legacy(
        &hearth,
        &segment,
        "receiver-start",
        airplay(empty.clone()),
        (StatusCode::NOT_FOUND, serde_json::json!({"error":"no_release"})),
    )
    .await;
    seed_legacy(&hearth, &segment, "receiver-retry", airplay(empty.clone()), (StatusCode::OK, ready.clone()))
        .await;
    seed_legacy(&hearth, &segment, "receiver-renew", airplay(empty.clone()), (StatusCode::OK, ready.clone()))
        .await;
    seed_legacy(
        &hearth,
        &segment,
        "receiver-tracks",
        airplay(serde_json::json!({"audioTrack":1})),
        (StatusCode::OK, ready.clone()),
    )
    .await;
    seed_legacy(
        &hearth,
        &segment,
        "receiver-replace",
        airplay(serde_json::json!({"sourceOptionId":"src_other"})),
        (StatusCode::OK, ready.clone()),
    )
    .await;

    let started = json_of(
        neutral_request(
            &hearth,
            Method::POST,
            &segment,
            "/sessions",
            411,
            Some(serde_json::json!({
                "contentRef":neutral_content_ref(&segment, "tt0000081"),"delivery":"lan","player":"airplay",
                "requestId":"receiver-start","selection":{"mode":"explicit","sourceOptionId":"src_exact"},"v":1
            })),
        )
        .await,
    )
    .await;
    // The seeded no_release, not an idempotency conflict: the facade was asked as a receiver.
    assert_eq!(started["availability"], "unavailable", "{started}");
    assert_eq!(started["failure"]["code"], "not_found", "{started}");
    let session = started["sessionId"].as_str().unwrap().to_string();
    let control = |path: &str, body: Value| {
        let hearth = hearth.clone();
        let segment = segment.clone();
        let path = format!("/sessions/{session}/{path}");
        async move {
            json_of(neutral_request(&hearth, Method::POST, &segment, &path, 411, Some(body)).await).await
        }
    };

    let retried = control("retry", serde_json::json!({"requestId":"receiver-retry","v":1})).await;
    assert_eq!(retried["availability"], "ready", "{retried}");
    let renewed = control("renew", serde_json::json!({"requestId":"receiver-renew","v":1})).await;
    assert_eq!(renewed["availability"], "ready", "{renewed}");

    let spanish = renewed["tracks"]["audio"][1]["handle"].as_str().unwrap().to_string();
    let tracks = json_of(
        neutral_request(
            &hearth,
            Method::PUT,
            &segment,
            &format!("/sessions/{session}/tracks"),
            411,
            Some(serde_json::json!({"audio":spanish,"requestId":"receiver-tracks","v":1})),
        )
        .await,
    )
    .await;
    assert_eq!(tracks["tracks"]["selection"]["audio"]["requested"], spanish, "{tracks}");

    let replaced = control(
        "replace",
        serde_json::json!({
            "delivery":"lan","requestId":"receiver-replace",
            "selection":{"mode":"explicit","sourceOptionId":"src_other"},"v":1
        }),
    )
    .await;
    assert_eq!(replaced["availability"], "ready", "{replaced}");
    assert_eq!(replaced["selection"]["sourceOptionId"], "src_other", "{replaced}");
    assert_eq!(replaced["sessionId"], started["sessionId"]);

    // A web start that names no receiver asks the facade exactly as before.
    seed_legacy(
        &hearth,
        &segment,
        "page-start",
        serde_json::json!({"imdb":"tt0000082","sourceOptionId":"src_exact"}),
        (StatusCode::OK, ready),
    )
    .await;
    let page = json_of(
        neutral_request(
            &hearth,
            Method::POST,
            &segment,
            "/sessions",
            411,
            Some(serde_json::json!({
                "contentRef":neutral_content_ref(&segment, "tt0000082"),"delivery":"lan",
                "requestId":"page-start","selection":{"mode":"explicit","sourceOptionId":"src_exact"},"v":1
            })),
        )
        .await,
    )
    .await;
    assert_eq!(page["availability"], "ready", "{page}");
}

/// A neutral request as Den Edge relays a household member's: the trusted relay, its issued grants, and the managed
/// (TorBox-first) path.
async fn edge_neutral(hearth: &Arc<Hearth>, segment: &str, path: &str, body: Value) -> Value {
    let request = Request::post(format!("/den/{segment}/playback{path}"))
        .header("content-type", "application/json")
        .header("x-den-playback-sessions", "1")
        .header("x-den-client", "web")
        .header("x-den-client-version", "411")
        .header("x-den-interface-locale", "en-US")
        .header("x-den-edge-secret", "edge-secret")
        .header("x-den-owner", "member-receiver")
        .header("x-den-playback-grants", "close,deliver_lan,renew,replace,retry,select_tracks,start")
        .header("x-den-managed-playback", "1")
        .extension(den_remux::Peer("10.0.0.2".parse().unwrap()))
        .body(http_body_util::Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();
    json_of(handle(hearth.clone(), None, false, request).await).await
}

/// A fake upstream's answer to the path with its query and the request body.
type FakeReply = Arc<dyn Fn(&str, &[u8]) -> (StatusCode, String) + Send + Sync>;

/// One local HTTP fake answering every request with `reply`.
async fn fake_upstream(reply: FakeReply) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let reply = reply.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<Incoming>| {
                    let reply = reply.clone();
                    async move {
                        let target = req.uri().path_and_query().map(ToString::to_string).unwrap_or_default();
                        let body =
                            req.into_body().collect().await.map(|body| body.to_bytes()).unwrap_or_default();
                        let (status, text) = (*reply)(&target, &body);
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(status)
                                .header("content-type", "application/json")
                                .body(http_body_util::Full::new(Bytes::from(text)))
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    base
}

/// The infohash of the fixture's HEVC (`a…`) or H.264 (`b…`) release of `imdb`.
fn receiver_release_hash(imdb: &str, hevc: bool) -> String {
    format!("{}{:0>39}", if hevc { 'a' } else { 'b' }, &imdb[2..])
}

/// `facade_early_answer_hearth` (Remux lists and plays from its local fake) whose managed path is real Scout over
/// local fakes: one indexer listing an HEVC 2160p and an H.264 1080p release of every title, and a TorBox that holds
/// both cached but makes no stream. Returns the createtorrent bodies TorBox received, in order: the release the
/// managed path chose to prepare first.
async fn receiver_hearth(
    segment: &str,
    calls: Arc<FacadeScoutCalls>,
) -> (Arc<Hearth>, tempfile::TempDir, Arc<std::sync::Mutex<Vec<String>>>) {
    use den_scout::deps::{settings_from_env, shared_profile, GuardedClient};

    let (mut hearth, scratch) = facade_early_answer_hearth(segment, calls).await;
    let indexer = fake_upstream(Arc::new(|path: &str, _: &[u8]| {
        let Some(imdb) = path.rsplit('/').next().and_then(|file| file.strip_suffix(".json")) else {
            return (StatusCode::NOT_FOUND, String::new());
        };
        let streams = serde_json::json!({"streams": [
            {"name":"Torrentio\n4k","title":"Receiver Film 2024 2160p WEB-DL HDR10 HEVC x265\n💾 12 GB 👤 90",
             "infoHash":receiver_release_hash(imdb, true),"fileIdx":0},
            {"name":"Torrentio\n1080p","title":"Receiver Film 2024 1080p WEB-DL x264\n💾 4 GB 👤 40",
             "infoHash":receiver_release_hash(imdb, false),"fileIdx":0},
        ]});
        (StatusCode::OK, streams.to_string())
    }))
    .await;
    let created = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = created.clone();
    let torbox = fake_upstream(Arc::new(move |path: &str, body: &[u8]| {
        if path.contains("/torrents/checkcached") {
            let hashes = path.split("hash=").nth(1).unwrap_or_default().split('&').next().unwrap_or_default();
            let data: serde_json::Map<String, Value> = hashes
                .split(',')
                .map(|hash| (hash.to_string(), serde_json::json!({"name":"Receiver Film","size":1})))
                .collect();
            return (StatusCode::OK, serde_json::json!({"success":true,"data":data}).to_string());
        }
        if path.contains("/torrents/mylist") {
            return (StatusCode::OK, r#"{"success":true,"data":[]}"#.to_string());
        }
        if path.contains("/torrents/createtorrent") {
            log.lock().unwrap().push(String::from_utf8_lossy(body).into_owned());
        }
        (StatusCode::NOT_FOUND, r#"{"success":false,"error":"DOWNLOAD_NOT_FOUND"}"#.to_string())
    }))
    .await;
    let settings = || {
        let mut settings = settings_from_env(|name| match name {
            "DEFAULT_INDEXERS" => "torrentio".to_string(),
            "TORRENTIO_URL" => indexer.clone(),
            name if name.ends_with("_URL") && name != "PUBLIC_BASE_URL" => "http://127.0.0.1:9".to_string(),
            _ => String::new(),
        });
        settings.cache_dir = String::new();
        settings
    };
    let client = crate::stub::ToFakeTorbox {
        inner: Arc::new(GuardedClient::from_profile(&shared_profile()).unwrap()),
        base: torbox,
    };
    let scout = crate::scout::Scout::with_client(
        settings(),
        settings(),
        &hearth.den.scout,
        Arc::new(den_scout::upstreampause::pause_on_refusal(client)),
    );
    Arc::get_mut(&mut hearth).unwrap().scout = Some(scout);
    (hearth, scratch, created)
}

/// The `denSource.sourceOptionId` Scout's own list gives the fixture's HEVC release of `imdb`.
async fn hevc_source_option(hearth: &Arc<Hearth>, segment: &str, imdb: &str) -> String {
    let path = format!(
        "/den/{segment}/stream/movie/{imdb}.json?denInterfaceLocale=en&denSourcePresentationClient=1"
    );
    let (status, list) = get_from(hearth, &path).await;
    assert_eq!(status, StatusCode::OK, "{list}");
    list["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|stream| stream.to_string().contains("2160p"))
        .and_then(|stream| stream["denSource"]["sourceOptionId"].as_str())
        .unwrap_or_else(|| panic!("no HEVC option in {list}"))
        .to_string()
}

// An AirPlay 2 TV takes no HEVC from TorBox's MPEG-TS. With `player: "airplay"` the managed path refuses the explicitly
// chosen HEVC release before TorBox is asked, and the same release is played through a Remux session instead. Without
// it, the managed path asks TorBox for that release.
#[tokio::test]
async fn an_airplay_session_leaves_an_explicit_hevc_release_to_remux() {
    let segment = plain(&config(0, &[SCOUT]));
    let calls = Arc::new(FacadeScoutCalls::default());
    let (hearth, _scratch, created) = receiver_hearth(&segment, calls.clone()).await;
    let imdb = "tt0000091";
    let option = hevc_source_option(&hearth, &segment, imdb).await;
    *calls.source_option.lock().unwrap() = option.clone();
    let start = |request_id: &str, player: Option<&str>| {
        let mut body = serde_json::json!({
            "contentRef":neutral_content_ref(&segment, imdb),"delivery":"lan","requestId":request_id,
            "selection":{"mode":"explicit","sourceOptionId":option},"v":1
        });
        if let Some(player) = player {
            body["player"] = serde_json::json!(player);
        }
        edge_neutral(&hearth, &segment, "/sessions", body)
    };

    let airplay = start("airplay-explicit-hevc", Some("airplay")).await;
    assert_eq!(airplay["availability"], "ready", "{airplay}");
    assert_eq!(managed_attempts(&hearth), 1, "the managed path was tried first");
    assert!(created.lock().unwrap().is_empty(), "TorBox was asked to prepare HEVC for a receiver");
    assert_eq!(hearth.remux.as_ref().unwrap().sessions().len(), 1, "the release plays through Remux");
    assert_eq!(airplay["selection"]["sourceOptionId"], option.as_str(), "the explicit choice is kept");

    let page = start("page-explicit-hevc", None).await;
    assert_eq!(managed_attempts(&hearth), 2, "{page}");
    let hevc = receiver_release_hash(imdb, true);
    assert!(
        created.lock().unwrap().first().is_some_and(|body| body.contains(&hevc)),
        "the page's own player is offered the HEVC release from TorBox: {:?}",
        created.lock().unwrap()
    );
}

// An automatic AirPlay session prefers a release the TV plays from TorBox as it is: the managed path prepares the
// H.264 release, not the higher-ranked HEVC one it prepares for the page's own player.
#[tokio::test]
async fn an_automatic_airplay_session_prefers_a_non_hevc_torbox_release() {
    let segment = plain(&config(0, &[SCOUT]));
    let calls = Arc::new(FacadeScoutCalls::default());
    let (hearth, _scratch, created) = receiver_hearth(&segment, calls).await;
    let start = |imdb: &'static str, request_id: &'static str, player: Option<&str>| {
        let mut body = serde_json::json!({
            "contentRef":neutral_content_ref(&segment, imdb),"delivery":"lan","requestId":request_id,
            "selection":{"mode":"automatic"},"v":1
        });
        if let Some(player) = player {
            body["player"] = serde_json::json!(player);
        }
        edge_neutral(&hearth, &segment, "/sessions", body)
    };
    let prepared = |imdb: &str| -> Vec<bool> {
        created
            .lock()
            .unwrap()
            .iter()
            .filter_map(|body| {
                if body.contains(&receiver_release_hash(imdb, true)) {
                    Some(true)
                } else if body.contains(&receiver_release_hash(imdb, false)) {
                    Some(false)
                } else {
                    None
                }
            })
            .collect()
    };

    let page = start("tt0000093", "page-automatic", None).await;
    assert_eq!(prepared("tt0000093").first(), Some(&true), "the page is offered HEVC first: {page}");

    let airplay = start("tt0000094", "airplay-automatic", Some("airplay")).await;
    let airplay_prepared = prepared("tt0000094");
    assert_eq!(airplay_prepared.first(), Some(&false), "AirPlay is offered H.264 first: {airplay}");
    assert!(!airplay_prepared.contains(&true), "TorBox was asked to prepare HEVC for a receiver");
}

#[tokio::test]
async fn failed_playback_does_not_downgrade_completed_durable_history() {
    let segment = plain(&config(0, &[SCOUT]));
    let calls = Arc::new(FacadeScoutCalls::default());
    let (hearth, _scratch) = facade_early_answer_hearth(&segment, calls).await;
    hearth.jobs.set_phase_for_test("active");
    let content_ref = neutral_content_ref(&segment, "tt0000077");
    let scheduled = json_of(
        job_command(
            &hearth,
            &segment,
            serde_json::json!({
                "commandId":"completed-playback-job","cutoverId":"test-cutover","type":"start",
                "arguments":{"kind":"film","target":{"kind":"film","ref":content_ref},"requestedAt":1}
            }),
        )
        .await,
    )
    .await;
    let job_id = scheduled["jobIds"][0].clone();
    let reference_id = scheduled["referenceIds"][0].clone();
    let request_id = scheduled["requestId"].clone();
    hearth.jobs.settle_playback(job_id.as_str().unwrap(), "completed", 2);

    let failed = json_of(
        neutral_request(
            &hearth,
            Method::POST,
            &segment,
            "/sessions",
            411,
            Some(serde_json::json!({
                "contentRef":content_ref,"delivery":"lan","requestId":"completed-playback-failure",
                "selection":{"mode":"explicit","sourceOptionId":"src_missing"},"v":1
            })),
        )
        .await,
    )
    .await;
    assert_eq!(failed["failure"]["scope"], "source", "{failed}");
    assert_eq!(failed["jobId"], job_id);

    let graph = job_graph(&hearth, &segment).await;
    assert!(graph["records"]["jobs"].as_array().unwrap().iter().any(|job| {
        job["jobId"] == job_id && job["state"] == "completed" && job["actions"] == serde_json::json!([])
    }));
    assert!(graph["records"]["references"]
        .as_array()
        .unwrap()
        .iter()
        .any(|reference| { reference["referenceId"] == reference_id && reference["status"] == "completed" }));
    assert!(graph["records"]["requests"]
        .as_array()
        .unwrap()
        .iter()
        .any(|request| { request["requestId"] == request_id && request["status"] == "completed" }));
}

#[tokio::test]
async fn successful_replacement_completes_the_retained_job_reference_and_request() {
    let segment = plain(&config(0, &[SCOUT]));
    let calls = Arc::new(FacadeScoutCalls::default());
    let (hearth, _scratch) = facade_early_answer_hearth(&segment, calls).await;
    hearth.jobs.set_phase_for_test("active");
    let content_ref = neutral_content_ref(&segment, "tt0000076");
    let scheduled = json_of(
        job_command(
            &hearth,
            &segment,
            serde_json::json!({
                "commandId":"replace-lifecycle-job","cutoverId":"test-cutover","type":"start",
                "arguments":{"kind":"film","target":{"kind":"film","ref":content_ref},"requestedAt":1}
            }),
        )
        .await,
    )
    .await;
    let job_id = scheduled["jobIds"][0].clone();
    let reference_id = scheduled["referenceIds"][0].clone();
    let request_id = scheduled["requestId"].clone();

    let started = json_of(
        neutral_request(
            &hearth,
            Method::POST,
            &segment,
            "/sessions",
            411,
            Some(serde_json::json!({
                "contentRef":content_ref,"delivery":"lan","requestId":"replace-lifecycle-start",
                "selection":{"mode":"explicit","sourceOptionId":"src_missing"},"v":1
            })),
        )
        .await,
    )
    .await;
    assert_eq!(started["failure"]["scope"], "source", "{started}");
    assert_eq!(started["jobId"], job_id);
    let session_id = started["sessionId"].as_str().unwrap();
    let failed = job_graph(&hearth, &segment).await;
    assert!(failed["records"]["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .any(|job| job["jobId"] == job_id && job["state"] == "failed"));

    let replaced = json_of(
        neutral_request(
            &hearth,
            Method::POST,
            &segment,
            &format!("/sessions/{session_id}/replace"),
            411,
            Some(serde_json::json!({
                "delivery":"lan","requestId":"replace-lifecycle-success",
                "selection":{"mode":"explicit","sourceOptionId":"src_exact"},"v":1
            })),
        )
        .await,
    )
    .await;
    assert_eq!(replaced["availability"], "ready", "{replaced}");
    assert_eq!(replaced["jobId"], job_id);

    let completed = job_graph(&hearth, &segment).await;
    assert!(completed["records"]["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .any(|job| job["jobId"] == job_id && job["state"] == "completed"));
    assert!(completed["records"]["references"]
        .as_array()
        .unwrap()
        .iter()
        .any(|reference| reference["referenceId"] == reference_id && reference["status"] == "completed"));
    assert!(completed["records"]["requests"]
        .as_array()
        .unwrap()
        .iter()
        .any(|request| request["requestId"] == request_id && request["status"] == "completed"));
}

#[tokio::test]
async fn playback_facade_preserves_early_answer_replay_and_cancellation_ownership() {
    let segment = plain(&config(0, &[SCOUT]));
    let calls = Arc::new(FacadeScoutCalls::default());
    let (hearth, scratch) = facade_early_answer_hearth(&segment, calls.clone()).await;
    let success = serde_json::json!({"imdb": "tt0000070", "directFailed": true});

    let first =
        response_bytes(edge_playback(&hearth, &segment, "facade-success", success.clone()).await).await;
    assert_eq!(
        first.0,
        StatusCode::OK,
        "{}; lists={:?}; plays={:?}",
        String::from_utf8_lossy(&first.2),
        calls.lists.lock().unwrap(),
        calls.plays.lock().unwrap()
    );
    assert!(serde_json::from_slice::<Value>(&first.2).unwrap()["session"]["id"].is_string());
    assert_eq!(*calls.lists.lock().unwrap(), [("tt0000070".into(), Some("1".into()))]);
    assert_eq!(*calls.plays.lock().unwrap(), ["tt0000070"]);
    assert_eq!(hearth.remux.as_ref().unwrap().sessions().len(), 1);

    // The same browser operation is Hearth's replay, not another Remux selection or session.
    let replay = response_bytes(edge_playback(&hearth, &segment, "facade-success", success).await).await;
    assert_eq!((replay.0, &replay.2), (first.0, &first.2));
    assert_eq!(calls.lists.lock().unwrap().len(), 1);
    assert_eq!(calls.plays.lock().unwrap().len(), 1);
    assert_eq!(hearth.remux.as_ref().unwrap().sessions().len(), 1);

    // Cancellation while Remux awaits the early list publishes no session and releases both the facade's
    // idempotency reservation and Remux admission. Retrying that same operation owns the one successful session.
    let cancel_body = serde_json::json!({"imdb": "tt0000071", "directFailed": true});
    let (task_hearth, task_segment, task_body) = (hearth.clone(), segment.clone(), cancel_body.clone());
    let attempt =
        tokio::spawn(
            async move { edge_playback(&task_hearth, &task_segment, "facade-cancel", task_body).await },
        );
    tokio::time::timeout(std::time::Duration::from_secs(2), calls.cancelled_list_started.acquire())
        .await
        .expect("the facade reached Remux's early Scout list")
        .unwrap()
        .forget();
    attempt.abort();
    assert!(attempt.await.unwrap_err().is_cancelled());
    calls.cancelled_list_release.add_permits(1);
    assert_eq!(hearth.remux.as_ref().unwrap().sessions().len(), 1, "the cancelled attempt made no session");

    let recovered =
        response_bytes(edge_playback(&hearth, &segment, "facade-cancel", cancel_body).await).await;
    assert_eq!(recovered.0, StatusCode::OK, "{}", String::from_utf8_lossy(&recovered.2));
    assert_eq!(
        *calls.lists.lock().unwrap(),
        [
            ("tt0000070".into(), Some("1".into())),
            ("tt0000071".into(), Some("1".into())),
            ("tt0000071".into(), Some("1".into())),
        ]
    );
    assert_eq!(*calls.plays.lock().unwrap(), ["tt0000070", "tt0000071"]);
    assert_eq!(hearth.remux.as_ref().unwrap().sessions().len(), 2);
    drop(hearth);
    drop(scratch);
}

// Den Web asks again with `player: "cast"` and `transcode: "never"` when a title playing from TorBox is cast (every
// change made mid-film carries `transcode: "never"`). Hearth sent every such request straight to Remux, so casting a
// TorBox stream always swapped it for a Remux session — of another release, for a conservative receiver.
#[tokio::test]
async fn a_mid_film_cast_request_still_tries_the_managed_stream_first() {
    let hearth = trusted_offline_playback_hearth();
    let segment = plain(&config(0, &[SCOUT]));

    // A concrete TorBox audio track stays on the managed path instead of replacing the stream with Remux.
    let track = serde_json::json!({"imdb": "tt0111161", "audioTrack": 1});
    let _ = edge_playback(&hearth, &segment, "track", track).await;
    assert_eq!(managed_attempts(&hearth), 1);

    let cast = serde_json::json!({
        "imdb": "tt0111161", "player": "cast", "transcode": "never", "filename": "Movie 2160p.mkv",
    });
    let _ = edge_playback(&hearth, &segment, "cast", cast).await;
    assert_eq!(managed_attempts(&hearth), 2, "the cast request tried TorBox before Remux");
}

// Den Web's switch from a playing Remux session to TorBox asks with `directOnly`: a Remux session started in TorBox's
// place would take the playing one's slot, so Hearth refuses rather than fall back.
#[tokio::test]
async fn a_direct_only_request_is_refused_rather_than_given_remux() {
    let hearth = trusted_offline_playback_hearth();
    let segment = plain(&config(0, &[SCOUT]));

    // TorBox is tried and has nothing: the refusal names why, and no Remux answer (no_release here) comes back.
    let body = serde_json::json!({"imdb": "tt0111161", "transcode": "never", "directOnly": true});
    let (status, _, bytes) = response_bytes(edge_playback(&hearth, &segment, "only", body).await).await;
    assert_eq!(managed_attempts(&hearth), 1);
    assert_eq!(status, StatusCode::CONFLICT);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"], "direct_unavailable");
    assert!(value["cause"].is_string(), "the managed reason is named: {value}");

    // An explicit TorBox audio-track switch is also attempted and remains direct-only when it cannot be prepared.
    let body = serde_json::json!({"imdb": "tt0111161", "audioTrack": 1, "directOnly": true});
    let (status, _, bytes) = response_bytes(edge_playback(&hearth, &segment, "track", body).await).await;
    assert_eq!(managed_attempts(&hearth), 2);
    assert_eq!(status, StatusCode::CONFLICT);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"], "direct_unavailable");
    assert!(value["cause"].is_string(), "the managed reason is named: {value}");
}

// While TorBox is down Scout's play route refuses at once with `debrid_down`, but `/playback` put every failure in its
// own closed codes, so Den Web could not tell the viewer TorBox was the cause, and the managed attempt still waited on
// TorBox. Both paths, Edge's managed one and a plain one straight to Remux, answer Scout's refusal without starting.
#[tokio::test]
async fn while_torbox_is_down_playback_answers_debrid_down_at_once() {
    let hearth = wired_offline_playback_hearth();
    let segment = plain(&config(0, &[SCOUT]));
    hearth.scout.as_ref().unwrap().runtime().torbox_health_for_test(true);

    let started = std::time::Instant::now();
    let managed = edge_playback(&hearth, &segment, "down", serde_json::json!({"imdb": "tt0111161"})).await;
    let plain_request = playback_request(
        &hearth,
        Method::POST,
        &segment,
        Some("down-plain"),
        Some("application/json"),
        r#"{"imdb":"tt0111161"}"#,
    )
    .await;
    let took = started.elapsed();
    assert!(took < std::time::Duration::from_secs(1), "two plays while TorBox is down took {took:?}");
    assert_eq!(managed_attempts(&hearth), 0, "TorBox was asked for a managed stream while down");

    for (name, response) in [("managed", managed), ("plain", plain_request)] {
        let (status, headers, bytes) = response_bytes(response).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{name}");
        assert_eq!(headers["x-den-degraded"], "debrid_down", "{name}");
        let retry: u64 = headers["retry-after"].to_str().unwrap().parse().unwrap();
        assert!((1..=30).contains(&retry), "{name}: Retry-After {retry}");
        assert!(
            headers["access-control-expose-headers"].to_str().unwrap().contains("X-Den-Degraded"),
            "{name}: a browser can read the header"
        );
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "error": "debrid_down",
                "errorNeutral": "source_service_down",
                "service": "torbox",
                "serviceName": "TorBox",
                "reason": "timeout"
            }),
            "{name}"
        );
    }
}

// TorBox answering slowly is not a refusal: the facade's own answer and closed code stay as they were, and
// `X-Den-Degraded: debrid_slow` beside them says why the play may have failed.
#[tokio::test]
async fn while_torbox_is_slow_a_failed_play_keeps_its_code_and_names_the_debrid() {
    let hearth = wired_offline_playback_hearth();
    let segment = plain(&config(0, &[SCOUT]));
    let play =
        |key: &'static str| edge_playback(&hearth, &segment, key, serde_json::json!({"imdb": "tt0111161"}));

    let (status, headers, bytes) = response_bytes(play("well").await).await;
    let well: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!((status, &well["error"]), (StatusCode::NOT_FOUND, &serde_json::json!("no_release")));
    assert!(!headers.contains_key("x-den-degraded"), "{headers:?}");

    hearth.scout.as_ref().unwrap().runtime().torbox_health_for_test(false);
    let (slow_status, headers, bytes) = response_bytes(play("slow").await).await;
    assert_eq!(slow_status, status);
    assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap()["error"], well["error"]);
    assert_eq!(headers["x-den-degraded"], "debrid_slow");
}

#[tokio::test]
async fn a_config_with_no_member_or_one_its_service_refuses_is_no_config() {
    let hearth = hearth_den(Limits::default(), None, den_with(None, "", "0", false));
    for json in [
        config(0, &[]).replace(",}", "}"),
        config(0, &[r#""reel":{}"#]),
        config(0, &[SCOUT, r#""subs":{"apiKey":"sk"}"#]),
        config(0, &[r#""scout":{"debrid":[]}"#]),
        config(0, &[r#""reel":"tm""#]),
        format!(r#"{{"iid":"short",{REEL}}}"#),
        format!(r#"{{"ep":-1,{REEL}}}"#),
        format!(r#"{{"ep":1.5,{REEL}}}"#),
        // A service's own config is not a combined one.
        r#"{"tmdbKey":"tm"}"#.to_string(),
        "[]".to_string(),
    ] {
        let (status, body) = get_from(&hearth, &format!("/den/{}/manifest.json", plain(&json))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert_eq!(body, serde_json::json!({"error": "bad_config"}), "{json}");
    }
}

/// Each resource reaches its service with that service's member: an install without the member is refused
/// there, and one with it gets past the config to the service's own answer.
#[tokio::test]
async fn each_resource_reaches_its_service_with_its_member() {
    let hearth = hearth_den(Limits::default(), None, den_with(Some(VEC_PRIV), "", "0", false));
    let without = |member: &str| {
        let others: Vec<&str> =
            [SCOUT, SUBS_AI, REEL].into_iter().filter(|m| !m.starts_with(member)).collect();
        sealed(VEC_PRIV, &config(0, &others))
    };

    // Subtitles: a translation's progress is answered from the config alone, with no upstream.
    let status = "/translate/movie/tt0111161/Swedish.status";
    let seg = sealed(VEC_PRIV, &config(0, &[SUBS_AI]));
    assert_eq!(get_from(&hearth, &format!("/den/{seg}{status}")).await.0, StatusCode::OK);
    let seg = sealed(VEC_PRIV, &config(0, &[SUBS]));
    assert_eq!(get_from(&hearth, &format!("/den/{seg}{status}")).await.1["error"], "no_llm");
    let (code, body) = get_from(&hearth, &format!("/den/{}{status}", without("\"subs\""))).await;
    assert_eq!((code, body["error"].as_str()), (StatusCode::BAD_REQUEST, Some("bad_config")));

    // Reel: an id it does not take is answered with no links, and no upstream asked.
    let meta = "/meta/movie/not-an-id.json";
    let seg = sealed(VEC_PRIV, &config(0, &[REEL]));
    let (code, body) = get_from(&hearth, &format!("/den/{seg}{meta}")).await;
    assert_eq!((code, &body["meta"]["links"]), (StatusCode::OK, &serde_json::json!([])));
    let (code, body) = get_from(&hearth, &format!("/den/{}{meta}", without("\"reel\""))).await;
    assert_eq!((code, body["error"].as_str()), (StatusCode::BAD_REQUEST, Some("bad_config")));

    // Scout: a member scoped to availability opens, and is then refused a stream list for its scope, before any
    // indexer is asked.
    let stream = "/stream/movie/tt0111161.json";
    let scoped = r#""scout":{"debrid":[{"service":"torbox","token":"tb"}],"scope":"availability"}"#;
    let seg = sealed(VEC_PRIV, &config(0, &[scoped]));
    let (code, body) = get_from(&hearth, &format!("/den/{seg}{stream}")).await;
    assert_eq!((code, body["error"].as_str()), (StatusCode::FORBIDDEN, Some("out_of_scope")));
    let (code, body) = get_from(&hearth, &format!("/den/{}{stream}", without("\"scout\""))).await;
    assert_eq!((code, body["error"].as_str()), (StatusCode::BAD_REQUEST, Some("bad_config")));
    // The same segment on Scout's own mount is not a config Scout has a key for.
    assert_eq!(get_from(&hearth, &format!("/scout/{seg}{stream}")).await.0, StatusCode::BAD_REQUEST);
}

/// Sealed, plaintext, revoked, epoch and missing id, judged once by the Den addon's terms on its own routes and
/// on a service's.
#[tokio::test]
async fn the_den_addon_s_admission_holds_on_every_route() {
    let ok = StatusCode::OK;
    let bad = StatusCode::BAD_REQUEST;
    let check = |den: Den, seg: String, want: StatusCode, why: &'static str| async move {
        let hearth = hearth_den(Limits::default(), None, den);
        let manifest = send(&hearth, &format!("/den/{seg}/manifest.json")).await.status();
        let service = send(&hearth, &format!("/den/{seg}/translate/movie/tt1/Swedish.status")).await.status();
        assert_eq!((manifest, service), (want, want), "{why}");
    };
    let all = config(2, &[SUBS_AI]);
    check(den_with(Some(VEC_PRIV), "", "0", false), sealed(VEC_PRIV, &all), ok, "sealed").await;
    check(den_with(Some(VEC_PRIV), "", "0", false), plain(&all), bad, "plaintext while sealing is on").await;
    check(den_with(None, "", "0", false), plain(&all), ok, "plaintext with sealing off").await;
    check(den_with(None, "", "0", false), sealed(VEC_PRIV, &all), bad, "sealed with no key").await;
    let other = base64::engine::general_purpose::STANDARD.encode([7u8; 32]);
    check(den_with(Some(&other), "", "0", false), sealed(VEC_PRIV, &all), bad, "sealed to another key").await;
    check(den_with(Some(VEC_PRIV), IID, "0", false), sealed(VEC_PRIV, &all), bad, "revoked").await;
    check(den_with(Some(VEC_PRIV), "", "3", false), sealed(VEC_PRIV, &all), bad, "below the epoch").await;
    check(den_with(Some(VEC_PRIV), "", "2", false), sealed(VEC_PRIV, &all), ok, "at the epoch").await;
    let no_iid = format!(r#"{{"ep":2,{SUBS_AI}}}"#);
    check(den_with(Some(VEC_PRIV), "", "0", true), sealed(VEC_PRIV, &no_iid), bad, "no install id").await;
    check(den_with(Some(VEC_PRIV), "", "0", false), sealed(VEC_PRIV, &no_iid), ok, "no id, not required")
        .await;
}

/// A link `den_configure.html` built: its own script, run in node with every section filled in (debrid token
/// `tb-js`, OpenSubtitles key `os-js` with an OpenAI key `sk-js`, TMDB key `tm-js`) and the vector key served
/// at `/config-key` with epoch 2, so sealed by the page's DenSeal bundle. Regenerate it the same way if the
/// page's config shape ever changes.
const PAGE_SEGMENT: &str = "AZRnksKjNqWvDE1VILvHtNDxyZzlP06Ewl7AsOsq17FVUmvxKnl9a54ZyuXtpCdppXjq1iR_TF9qe7K0tTauxnZ6WfgJaqnBQn-DJW8KZbVJemFcEy3qMQBTbJKeMFGEQ5EBn1HjgNyqIv5Vnf6L_2k1FANkdeZ7hT84T3mH5htuJ1yKMkO2erGLQgfgPMzt53pRsG85BcCF59q8St7ycxXqY7SIOXNG5dg8k-N8BBBNdNFT_GHPO46x0V_QBj19KAXKPUdWp86kxiiXff1RBdNcIeNDn0SuXgs9k4bHH3na1OkiqzselTnB14NfSnD8OjjzI2OSrivhPdUn0HxB9xuaALkAZcmqxiEFCPcLXyGA";

#[tokio::test]
async fn a_link_the_configure_page_built_installs_and_every_resource_opens_it() {
    let hearth = hearth_den(Limits::default(), None, den_with(Some(VEC_PRIV), "", "2", true));
    let (status, manifest) = get_from(&hearth, &format!("/den/{PAGE_SEGMENT}/manifest.json")).await;
    assert_eq!(status, StatusCode::OK, "{manifest}");
    assert_eq!(resource_names(&manifest), ["stream", "subtitles", "meta"]);
    assert_eq!(manifest["denInstallId"], "s6fLT-p0FJKZgbkp3iEs2w");
    let status = format!("/den/{PAGE_SEGMENT}/translate/movie/tt0111161/Swedish.status");
    assert_eq!(get_from(&hearth, &status).await.0, StatusCode::OK, "the subtitles member has its AI key");
    let meta = format!("/den/{PAGE_SEGMENT}/meta/movie/not-an-id.json");
    assert_eq!(get_from(&hearth, &meta).await.0, StatusCode::OK);
    // Built under epoch 2: refused once the addon's epoch passes it.
    let bumped = hearth_den(Limits::default(), None, den_with(Some(VEC_PRIV), "", "3", false));
    assert_eq!(
        get_from(&bumped, &format!("/den/{PAGE_SEGMENT}/manifest.json")).await.0,
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn a_malformed_den_key_refuses_every_den_config_and_nothing_else() {
    let den = Den::new(None, true, Default::default(), None, "own, invalid");
    let hearth = hearth_den(Limits::default(), None, den);
    let seg = plain(&config(0, &[SCOUT, SUBS_AI, REEL]));
    for path in [
        "/den/config-key".to_string(),
        format!("/den/{seg}/manifest.json"),
        format!("/den/{seg}/stream/movie/tt0111161.json"),
        format!("/den/{seg}/translate/movie/tt1/Swedish.status"),
        format!("/den/{seg}/meta/movie/not-an-id.json"),
    ] {
        let (status, body) = get_from(&hearth, &path).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(body["error"], "config_key_invalid", "{path}");
    }
    // The page and the unconfigured combined manifest need no key; individual install routes stay gone.
    assert_eq!(send(&hearth, "/den/configure").await.status(), StatusCode::OK);
    assert_eq!(send(&hearth, "/den/manifest.json").await.status(), StatusCode::OK);
    let own = plain(r#"{"osKey":"os"}"#);
    assert_eq!(send(&hearth, &format!("/subs/{own}/manifest.json")).await.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_page_seals_to_the_key_it_is_served_with() {
    let hearth = hearth_den(Limits::default(), None, den_with(Some(VEC_PRIV), "", "4", false));
    let (status, body) = get_from(&hearth, "/den/config-key").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!({"key": keyring(VEC_PRIV).current_pub_base64(), "epoch": 4}));
    let plaintext = hearth_den(Limits::default(), None, den_with(None, "", "4", false));
    assert_eq!(
        get_from(&plaintext, "/den/config-key").await,
        (StatusCode::NOT_FOUND, serde_json::json!({"error": "no_key", "epoch": 4}))
    );
    for path in ["/den", "/den/", "/den/configure", "/den/configure/"] {
        let resp = send(&hearth, path).await;
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        assert_eq!(resp.headers()["content-type"], "text/html; charset=utf-8");
        assert_eq!(resp.headers()["x-frame-options"], "DENY");
        assert_eq!(resp.headers()["x-content-type-options"], "nosniff");
        assert_eq!(resp.headers()["referrer-policy"], "no-referrer");
        assert!(resp.headers()["content-security-policy"]
            .to_str()
            .unwrap()
            .contains("frame-ancestors 'none'"));
        let page = String::from_utf8(resp.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
        assert!(page.contains("function denSeal(") && page.contains("collectScout"), "{path}");
    }
}

/// A stock Stremio client opens an installed addon's configure page at its manifest URL with `manifest.json`
/// replaced by `configure`. Whoever the manifest admits gets the page there, and whoever it refuses gets the same
/// refusal.
#[tokio::test]
async fn the_installed_configure_url_serves_the_page_where_the_manifest_is_admitted() {
    let ok = StatusCode::OK;
    let bad = StatusCode::BAD_REQUEST;
    let check = |den: Den, seg: String, want: StatusCode, why: &'static str| async move {
        let hearth = hearth_den(Limits::default(), None, den);
        let manifest = send(&hearth, &format!("/den/{seg}/manifest.json")).await;
        let configure = send(&hearth, &format!("/den/{seg}/configure")).await;
        assert_eq!((manifest.status(), configure.status()), (want, want), "{why}");
        let headers = configure.headers().clone();
        let body = configure.into_body().collect().await.unwrap().to_bytes();
        if want == ok {
            assert_eq!(headers["content-type"], "text/html; charset=utf-8", "{why}");
            assert_eq!(headers["x-frame-options"], "DENY", "{why}");
            assert!(headers["cache-control"].to_str().unwrap().starts_with("private,"), "{why}: {headers:?}");
            let page = String::from_utf8(body.to_vec()).unwrap();
            assert!(page.contains("function denSeal(") && page.contains("collectScout"), "{why}");
            // The install's own config is never written into the page: it holds the account tokens.
            assert!(!page.contains(&seg), "{why}");
        } else {
            let refusal = serde_json::from_slice::<Value>(&body).unwrap();
            assert_eq!(refusal, serde_json::json!({"error": "bad_config"}), "{why}");
            assert_eq!(headers["cache-control"], "no-store", "{why}");
        }
    };
    let all = config(2, &[SCOUT, SUBS_AI]);
    check(den_with(Some(VEC_PRIV), "", "0", false), sealed(VEC_PRIV, &all), ok, "sealed").await;
    check(den_with(Some(VEC_PRIV), "", "0", false), plain(&all), bad, "plaintext while sealing is on").await;
    check(den_with(None, "", "0", false), plain(&all), ok, "plaintext with sealing off").await;
    check(den_with(Some(VEC_PRIV), "", "0", false), "not-a-config".into(), bad, "undecodable").await;
    check(den_with(Some(VEC_PRIV), IID, "0", false), sealed(VEC_PRIV, &all), bad, "revoked").await;
    check(den_with(Some(VEC_PRIV), "", "3", false), sealed(VEC_PRIV, &all), bad, "below the epoch").await;
    let no_iid = format!(r#"{{"ep":2,{SUBS_AI}}}"#);
    check(den_with(Some(VEC_PRIV), "", "0", true), sealed(VEC_PRIV, &no_iid), bad, "no install id").await;

    // A malformed key is the manifest's 503 here too, and a path with more after `configure` is not the page.
    let hearth =
        hearth_den(Limits::default(), None, Den::new(None, true, Default::default(), None, "own, invalid"));
    let seg = plain(&all);
    let (status, body) = get_from(&hearth, &format!("/den/{seg}/configure")).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (StatusCode::SERVICE_UNAVAILABLE, Some("config_key_invalid"))
    );
    let hearth = hearth_den(Limits::default(), None, den_with(None, "", "0", false));
    assert_eq!(send(&hearth, &format!("/den/{seg}/configure/more")).await.status(), StatusCode::NOT_FOUND);
    assert_eq!(send(&hearth, &format!("/den/{seg}/configure/")).await.status(), StatusCode::OK);
}

/// Without a key of its own the Den addon seals under one derived from Scout's: sealing follows Scout's, and
/// neither opens what was sealed to the other.
#[test]
fn the_den_key_is_its_own_or_derived_from_scout_s() {
    let env = |pairs: &'static [(&'static str, &'static str)]| {
        move |name: &str| {
            pairs.iter().find(|(k, _)| *k == name).map(|(_, v)| v.to_string()).unwrap_or_default()
        }
    };
    let scout = keyring(VEC_PRIV);

    let derived = Den::from_env(env(&[]), VEC_PRIV, "");
    let ring = derived.scout.keyring.as_ref().expect("Scout seals, so the Den addon does");
    assert_ne!(ring.current_pub_base64(), scout.current_pub_base64());
    assert!(ring.open(&den_seal::seal(&scout.keys[0].pub_key, b"x").unwrap()).is_none());
    assert!(scout.open(&den_seal::seal(&ring.keys[0].pub_key, b"x").unwrap()).is_none());
    assert!(derived.summary().contains("sealed=on key=derived from scout"), "{}", derived.summary());

    let own = Den::from_env(
        env(&[("HEARTH_CONFIG_KEY", "QEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEA=")]),
        VEC_PRIV,
        "",
    );
    assert_eq!(own.scout.keyring.unwrap().keys[0].priv_key, [0x40u8; 32]);

    assert!(Den::from_env(env(&[]), "", "").scout.keyring.is_none(), "nothing seals: plaintext");
    for invalid in [
        Den::from_env(env(&[("HEARTH_CONFIG_KEY", "not-a-key")]), VEC_PRIV, ""),
        Den::from_env(env(&[]), "not-a-key", ""),
    ] {
        assert!(invalid.scout.key_invalid && invalid.scout.keyring.is_none(), "fails closed");
    }

    let terms = Den::from_env(
        env(&[
            ("HEARTH_REVOKED_INSTALLS", IID),
            ("HEARTH_CONFIG_EPOCH", "3"),
            ("HEARTH_REQUIRE_INSTALL_ID", "1"),
            ("HEARTH_PUBLIC_BASE_URL", "https://node.example/"),
        ]),
        "",
        "",
    );
    for member in [&terms.scout, &*terms.subs, &*terms.reel] {
        assert!(member.revocation.is_revoked(IID));
        assert_eq!(member.revocation.epoch(), 3);
        assert!(member.revocation.requires_install_id());
        assert_eq!(member.public_base.as_deref(), Some("https://node.example/den"));
    }
    assert_eq!((terms.scout.slice, terms.subs.slice, terms.reel.slice), ("scout", "subs", "reel"));
}

// --- The services on their own keys -------------------------------------------------------------------------

/// Scout's, Reel's and Subtitles' own sealing keys, each its own, and none of them the Den addon's.
const SCOUT_PRIV: &str = "ERERERERERERERERERERERERERERERERERERERERERE=";
const REEL_PRIV: &str = "IiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiI=";
const SUBS_PRIV: &str = "MzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzM=";
/// An install every service's own revocation names.
const REVOKED: &str = "_-_-_-_-_-_-_-_-_-_-_w";
/// Reel's `PLAY_SECRET` in these tests.
const PLAY_SECRET: &str = "s3cret";
const VID: &str = "dQw4w9WgXcQ";

/// A loopback OpenSubtitles answering every search with one English subtitle, file 4242.
async fn opensubtitles_stub() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let service = service_fn(|_req: Request<Incoming>| async {
                let body = r#"{"data":[{"attributes":{"language":"en","download_count":1,"release":"Film.2020.1080p","files":[{"file_id":4242}]}}]}"#;
                let resp = Response::builder()
                    .header("content-type", "application/json")
                    .body(http_body_util::Full::new(Bytes::from_static(body.as_bytes())))
                    .unwrap();
                Ok::<_, Infallible>(resp)
            });
            tokio::spawn(
                hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), service),
            );
        }
    });
    format!("http://{addr}")
}

/// A hearth whose Scout, Reel and Subtitles seal with their own keys, Reel signs its links, and each revokes
/// `REVOKED`; with `den` as the Den addon.
fn configured_hearth(den: Den, opensubtitles: &str) -> Arc<Hearth> {
    let revocation = || den_seal::Revocation::from_env(REVOKED, Some("0"));
    let settings = || {
        let mut s = den_scout::deps::settings_from_env(|_| String::new());
        s.cache_dir = String::new();
        s.config_key = SCOUT_PRIV.into();
        s.revocation = revocation();
        s
    };
    let mut reel = den_reel::Config::from_env();
    reel.config_key = REEL_PRIV.into();
    reel.play_secret = Some(PLAY_SECRET.into());
    reel.revocation = revocation();
    let mut subs = den_subtitles::Config::from_env();
    subs.config_key = SUBS_PRIV.into();
    subs.revocation = revocation();
    subs.os_api_base = opensubtitles.into();
    subs.public_base_url = Some("http://node.test/subs".into());
    Hearth::new(
        Some(den_reel::AppState::new(reel)),
        Some(den_subtitles::AppState::new(subs)),
        Some(den_remux::AppState::new(den_remux::Config::from_env())),
        Some(scout::Scout::new(settings(), settings(), &den.scout)),
        den,
        Limits::default(),
        Options::default(),
    )
}

/// Reel's link tag for `message` under `PLAY_SECRET`: keyed BLAKE2b-96 over the message, its key the first half
/// of BLAKE2b-512 of the secret — computed here apart from Reel, so the wire format is what is pinned.
fn reel_tag(message: &str) -> String {
    use blake2::digest::{consts::U12, Mac};
    use blake2::{Blake2b512, Blake2bMac, Digest};
    let key = Blake2b512::digest(PLAY_SECRET.as_bytes());
    let mut mac = <Blake2bMac<U12> as Mac>::new_from_slice(&key[..32]).unwrap();
    mac.update(message.as_bytes());
    mac.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect()
}

/// A Reel install-bound play link for `iid`: Reel's own kind, or the Den addon's.
fn play_link(iid: &str, den: bool) -> String {
    let kind = if den { "den" } else { "v2" };
    let ep = 0;
    let tag = reel_tag(&format!("{kind}\0{VID}\0{iid}\0{ep}"));
    format!("/play/{VID}.mp4?s={tag}&i={iid}&e=0")
}

/// A Reel media capability for `iid`, in a form no handler plays: one that passes every check answers 404
/// without fetching anything.
fn media_link(iid: &str, den: bool) -> String {
    let flag = if den { r#","den":true"# } else { "" };
    let blob = plain(&format!(r#"{{"v":"{VID}","f":"none","i":"{iid}","e":0,"x":4000000000{flag}}}"#));
    format!("/m/s/{blob}?s={}", reel_tag(&format!("m\0{blob}")))
}

/// A Scout play ticket for install `iid` under `ring`, with ticket keys of `info`, good until `exp`.
fn ticket(ring: &den_seal::Keyring, info: &str, iid: &str, exp: std::time::SystemTime) -> String {
    use den_scout::config::{Config, DebridAccount, DebridService};
    let config = Config {
        debrid: vec![DebridAccount { service: DebridService::TorBox, token: "tb".into() }],
        iid: iid.into(),
        ..Default::default()
    };
    let target = den_scout::play::PlayTarget {
        locator: den_scout::locator::SourceLocator::torrent("a".repeat(40), None),
        ..Default::default()
    };
    den_scout::ticket::TicketKeys::with_info(Some(ring), info).unwrap().mint(&config, &target, exp)
}

/// A while ago: a ticket that opens answers 410 for it, one that does not 400, and neither reaches a debrid.
fn expired() -> std::time::SystemTime {
    std::time::UNIX_EPOCH + std::time::Duration::from_secs(1)
}

fn later() -> std::time::SystemTime {
    std::time::SystemTime::now() + std::time::Duration::from_secs(3600)
}

/// Every retained per-service route answers byte for byte whatever the Den addon is configured with; obsolete
/// standalone installation routes remain 404 on both sides.
#[tokio::test]
async fn the_services_own_routes_are_untouched_by_the_den_addon() {
    let opensubtitles = opensubtitles_stub().await;
    let before = configured_hearth(Den::new(None, false, Default::default(), None, "none"), &opensubtitles);
    let after = configured_hearth(den_with(Some(VEC_PRIV), IID, "7", true), &opensubtitles);
    let scout =
        sealed(SCOUT_PRIV, &format!(r#"{{"debrid":[{{"service":"torbox","token":"tb"}}],"iid":"{IID}"}}"#));
    let scoped = sealed(
        SCOUT_PRIV,
        &format!(
            r#"{{"debrid":[{{"service":"torbox","token":"tb"}}],"scope":"availability","iid":"{IID}"}}"#
        ),
    );
    let scout_revoked = sealed(
        SCOUT_PRIV,
        &format!(r#"{{"debrid":[{{"service":"torbox","token":"tb"}}],"iid":"{REVOKED}"}}"#),
    );
    let subs = sealed(SUBS_PRIV, &format!(r#"{{"osKey":"os","iid":"{IID}"}}"#));
    let reel = sealed(REEL_PRIV, &format!(r#"{{"tmdbKey":"tm","iid":"{IID}"}}"#));
    let scout_ring = keyring(SCOUT_PRIV);
    let scout_info = den_scout::ticket::PLAY_TICKET_INFO;
    let den_info = den_scout::ticket::DEN_PLAY_TICKET_INFO;
    let stream = "stream/movie/tt0111161.json";
    // Each request, and what it answers: a refusal must be the refusal it was, not a 404 both happen to give.
    let requests = [
        ("/scout/manifest.json".to_string(), 404),
        ("/scout/configure".to_string(), 404),
        ("/scout/config-key".to_string(), 404),
        (format!("/scout/{scout}/manifest.json"), 404),
        (format!("/scout/{scoped}/{stream}"), 403),
        (format!("/scout/{scout_revoked}/{stream}"), 400),
        (format!("/scout/p/{}", ticket(&scout_ring, scout_info, IID, expired())), 410),
        (format!("/scout/p/{}", ticket(&scout_ring, scout_info, REVOKED, later())), 400),
        (format!("/scout/p/{}", ticket(&scout_ring, den_info, IID, expired())), 400),
        ("/reel/manifest.json".to_string(), 404),
        ("/reel/configure".to_string(), 404),
        ("/reel/config-key".to_string(), 404),
        (format!("/reel/{reel}/manifest.json"), 404),
        (format!("/reel/{reel}/meta/movie/not-an-id.json"), 200),
        (format!("/reel{}", play_link(REVOKED, false)), 403),
        (format!("/reel{}", play_link(IID, true)), 403),
        (format!("/reel/play/{VID}.mp4?s=deadbeefdeadbeefdeadbeef"), 403),
        (format!("/reel{}", media_link(IID, false)), 404),
        (format!("/reel{}", media_link(REVOKED, false)), 403),
        (format!("/reel{}", media_link(IID, true)), 403),
        ("/subs/manifest.json".to_string(), 404),
        ("/subs/configure".to_string(), 404),
        ("/subs/config-key".to_string(), 404),
        (format!("/subs/{subs}/manifest.json"), 404),
        (format!("/subs/{subs}/subtitles/movie/tt0111161.json"), 200),
        (format!("/subs/{subs}/translate/movie/tt1/Swedish.status"), 400),
        ("/remux/health".to_string(), 200),
        ("/nope".to_string(), 404),
    ];
    let answer = |hearth: Arc<Hearth>, own: Option<Service>, path: String| async move {
        let resp = send_on(&hearth, own, &path).await;
        let status = resp.status();
        let mut headers: Vec<(String, String)> = resp
            .headers()
            .iter()
            .filter(|(name, _)| *name != "server-timing")
            .map(|(name, value)| (name.to_string(), value.to_str().unwrap_or("").to_string()))
            .collect();
        headers.sort();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, headers, body)
    };
    for (path, status) in &requests {
        let was = answer(before.clone(), None, path.clone()).await;
        assert_eq!(was.0.as_u16(), *status, "{path}: {:?}", was.2);
        assert_eq!(answer(after.clone(), None, path.clone()).await, was, "{path}");
    }
    // The subtitle list's URLs are built from the service's own base, as they always were.
    let (_, list) = get_from(&after, &format!("/subs/{subs}/subtitles/movie/tt0111161.json")).await;
    let url = list["subtitles"][0]["url"].as_str().expect("a subtitle url");
    assert!(url.starts_with(&format!("http://node.test/subs/{subs}/subtitle/4242.srt")), "{url}");
    // The services' own listeners too, at the root.
    for (service, mount) in [(Service::Scout, "/scout"), (Service::Reel, "/reel"), (Service::Subs, "/subs")] {
        for path in requests.iter().filter_map(|(p, _)| p.strip_prefix(mount)) {
            let was = answer(before.clone(), Some(service), path.to_string()).await;
            assert_eq!(
                answer(after.clone(), Some(service), path.to_string()).await,
                was,
                "{service:?} {path}"
            );
        }
    }
}

/// A play ticket opens only on the routes of the addon that minted it, and the Den addon's revocation reaches
/// its own: with the Den key derived from Scout's, and with the very same key, where only the ticket keys'
/// own HKDF info keeps the two apart. (An expired ticket that opens answers 410, one that does not 400; neither
/// reaches a debrid.)
#[tokio::test]
async fn a_ticket_opens_only_where_it_was_minted() {
    let opensubtitles = opensubtitles_stub().await;
    let scout_ring = keyring(SCOUT_PRIV);
    let derived = Den::from_env(
        |name| if name == "HEARTH_REVOKED_INSTALLS" { REVOKED.into() } else { String::new() },
        SCOUT_PRIV,
        "",
    );
    let same_key = Den::new(
        Some(keyring(SCOUT_PRIV)),
        false,
        den_seal::Revocation::from_env(REVOKED, Some("0")),
        None,
        "own",
    );
    for (what, den) in [("derived", derived), ("the same key", same_key)] {
        let den_ring = den.scout.keyring.clone().unwrap();
        let hearth = configured_hearth(den, &opensubtitles);
        let status = |path: String| {
            let hearth = hearth.clone();
            async move { send(&hearth, &path).await.status().as_u16() }
        };
        let den_ticket = ticket(&den_ring, den_scout::ticket::DEN_PLAY_TICKET_INFO, IID, expired());
        let scout_ticket = ticket(&scout_ring, den_scout::ticket::PLAY_TICKET_INFO, IID, expired());
        assert_eq!(
            status(format!("/den/p/{den_ticket}")).await,
            410,
            "{what}: a Den ticket on the Den addon"
        );
        assert_eq!(status(format!("/scout/p/{scout_ticket}")).await, 410, "{what}: Scout's on Scout's");
        assert_eq!(
            status(format!("/scout/p/{den_ticket}")).await,
            400,
            "{what}: a Den ticket opened on /scout"
        );
        assert_eq!(
            status(format!("/den/p/{scout_ticket}")).await,
            400,
            "{what}: a Scout ticket opened on /den"
        );
        // Revoked by the Den addon: refused before any debrid is asked.
        let revoked = ticket(&den_ring, den_scout::ticket::DEN_PLAY_TICKET_INFO, REVOKED, later());
        assert_eq!(status(format!("/den/p/{revoked}")).await, 400, "{what}: a revoked Den ticket");
    }
}

/// den-edge's LAN relay can check a Den media capability at `/den/_internal/validate`, as it checks Reel's at
/// Reel's; each validates only its own kind.
#[tokio::test]
async fn the_den_validate_route_checks_den_capabilities_only() {
    let hearth = configured_hearth(den_with(Some(VEC_PRIV), "", "0", false), "http://127.0.0.1:1");
    let capability = |den: bool| {
        let flag = if den { r#","den":true"# } else { "" };
        let blob =
            plain(&format!(r#"{{"v":"{VID}","f":"p","h":720,"i":"{IID}","e":0,"x":4000000000{flag}}}"#));
        format!("/_internal/validate/m/s/{blob}?s={}", reel_tag(&format!("m\0{blob}")))
    };
    let status = |path: String| {
        let hearth = hearth.clone();
        async move { send(&hearth, &path).await.status().as_u16() }
    };
    assert_eq!(status(format!("/den{}", capability(true))).await, 204);
    assert_eq!(status(format!("/reel{}", capability(false))).await, 204);
    assert_eq!(status(format!("/den{}", capability(false))).await, 403);
    assert_eq!(status(format!("/reel{}", capability(true))).await, 403);
}

/// A node that moves from the key derived from Scout's to one of its own names `scout` among its prior keys,
/// and every install sealed under the derived key keeps opening; without it they stop, as any rotated-out key's.
#[test]
fn moving_to_an_own_key_keeps_the_derived_one_by_name() {
    let env = |prev: &str| {
        let prev = prev.to_string();
        move |name: &str| match name {
            "HEARTH_CONFIG_KEY" => VEC_PRIV.to_string(),
            "HEARTH_CONFIG_KEYS_PREV" => prev.clone(),
            _ => String::new(),
        }
    };
    let derived = Den::from_env(|_| String::new(), SCOUT_PRIV, "").scout.keyring.unwrap();
    let to_derived = den_seal::seal(&derived.keys[0].pub_key, b"x").unwrap();
    let kept = Den::from_env(env("scout"), SCOUT_PRIV, "").scout.keyring.unwrap();
    assert_eq!(kept.keys[0].priv_key, keyring(VEC_PRIV).keys[0].priv_key, "the own key is current");
    assert_eq!(kept.open(&to_derived).as_deref(), Some(&b"x"[..]));
    let dropped = Den::from_env(env(""), SCOUT_PRIV, "").scout.keyring.unwrap();
    assert!(dropped.open(&to_derived).is_none());
    // Alongside other prior keys, and with no Scout key to derive from it is skipped, not fatal.
    let mixed = Den::from_env(env(&format!("{SUBS_PRIV}, scout")), SCOUT_PRIV, "");
    assert_eq!(mixed.scout.keyring.unwrap().keys.len(), 3);
    let none = Den::from_env(env("scout"), "", "");
    assert_eq!(none.scout.keyring.unwrap().keys.len(), 1);
}

#[tokio::test]
async fn retired_config_exchange_is_not_a_route() {
    let hearth =
        hearth_den_with_options(Limits::default(), den_with(None, "", "0", false), Options::default());
    for method in [Method::GET, Method::POST, Method::OPTIONS] {
        let request = Request::builder()
            .method(method.clone())
            .uri("/den/migrate")
            .header("content-type", "application/json")
            .header("x-den-migration-owner", "1")
            .body(http_body_util::Full::new(Bytes::from_static(br#"{"scout":"old-install"}"#)))
            .unwrap();
        let response = handle(hearth.clone(), None, false, request).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method}");
    }
    assert_eq!(get_from(&hearth, "/den/manifest.json").await.0, StatusCode::OK);
}
