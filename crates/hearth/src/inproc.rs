//! Scout in process for Remux and Subtitles.
//!
//! Remux lists a title's releases and resolves a play URL at scout, and Subtitles follows a resync target through
//! scout's play redirect. Both used to do it over HTTP at the address they were configured with, the LAN one after
//! `ORIGIN_ALIASES`/`SCOUT_ALIASES`. Inside hearth that address is this process, so a URL at one of hearth's own
//! Scout bases is served by calling hearth's request path — `handle`, the same admission lanes, Scout handler,
//! revocation and scope checks, request log and metrics as a request on the socket — and never by connecting to it.
//!
//! The bases are what hearth knows to be itself, nothing guessed:
//!   * Scout's own listener (`HEARTH_SCOUT_PORT`), at the loopback names, at `SCOUT_PUBLIC_BASE_URL` (the origin
//!     Scout writes into every play URL it hands out), and at the host of `HEARTH_PUBLIC_BASE_URL` when that names
//!     this process directly (`http://<host>:<PORT>`, no path), which is how the LAN address is known.
//!   * The main listener's `/scout`, at the loopback names and under `HEARTH_PUBLIC_BASE_URL`.
//!   * The combined addon's `/den`, at the loopback names and under `HEARTH_PUBLIC_BASE_URL` (`den_bases`): the
//!     install URL a browser saves from this node's own configure page. Only its Scout and Subtitles resources are
//!     served there (`call_den`), so the Remux key a call carries never reaches Reel.
//!
//! Any other scout URL — someone else's scout, or a name hearth was not told is its own — is fetched over HTTP as it
//! was, and every hop after scout (the debrid's CDN) always is.

use std::sync::{Arc, Weak};

use bytes::Bytes;
use http_body_util::Full;
use hyper::{Request, StatusCode, Uri};

use crate::route::Service;
use crate::Hearth;

/// A base URL served in process, and which listener's view of hearth it is served as.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Base {
    pub url: String,
    /// Scout's own listener (paths as they come), or the main one (paths under `/scout`).
    pub own: bool,
}

const LOOPBACK: [&str; 3] = ["127.0.0.1", "localhost", "[::1]"];

/// Hearth's own Scout bases (see the module comment). `port` is hearth's main port, `scout_port` Scout's own
/// listener if it has one, `hearth_public` `HEARTH_PUBLIC_BASE_URL`, `scout_public` Scout's `PUBLIC_BASE_URL` on its
/// own listener.
pub fn scout_bases(
    port: u16,
    scout_port: Option<u16>,
    hearth_public: Option<&str>,
    scout_public: &str,
) -> Vec<Base> {
    let mut bases = Vec::new();
    let hearth_public = hearth_public.map(|b| b.trim().trim_end_matches('/')).filter(|b| !b.is_empty());
    if let Some(p) = scout_port {
        let own = |url: String| Base { url, own: true };
        bases.extend(LOOPBACK.iter().map(|host| own(format!("http://{host}:{p}"))));
        let scout_public = scout_public.trim().trim_end_matches('/');
        if !scout_public.is_empty() {
            bases.push(own(scout_public.to_string()));
        }
        // This process's own address, when `HEARTH_PUBLIC_BASE_URL` is it: plain HTTP, hearth's port, no path.
        let direct = hearth_public.and_then(|b| b.parse::<Uri>().ok()).filter(|u| {
            u.scheme_str() == Some("http") && u.port_u16() == Some(port) && matches!(u.path(), "" | "/")
        });
        if let Some(host) = direct.as_ref().and_then(Uri::host) {
            bases.push(own(format!("http://{host}:{p}")));
        }
    }
    let main = |url: String| Base { url, own: false };
    bases.extend(LOOPBACK.iter().map(|host| main(format!("http://{host}:{port}/scout"))));
    if let Some(b) = hearth_public {
        bases.push(main(format!("{b}/scout")));
    }
    // `/den` (the combined addon) is not a Scout base: it also routes to Subtitles and Reel. `den_bases` serves it
    // through `call_den`, which admits only the resources Remux and Subtitles ask for.
    let mut seen = std::collections::HashSet::new();
    bases.retain(|b| seen.insert(b.url.clone()));
    bases
}

/// The origin of `HEARTH_PUBLIC_BASE_URL` when it is a bare http(s) origin, lower-cased as Remux compares origins.
/// A base with a path (a node behind a path-prefix proxy) has none: a Den install URL under it is not
/// `<origin>/den/<config>`, the only shape Remux accepts.
pub fn own_den_origin(hearth_public: Option<&str>) -> Option<String> {
    let base = hearth_public?.trim().trim_end_matches('/');
    let uri: Uri = base.parse().ok()?;
    let scheme = uri.scheme_str().filter(|s| matches!(*s, "http" | "https"))?;
    let authority = uri.authority().filter(|a| !a.as_str().contains('@'))?;
    if !matches!(uri.path(), "" | "/") || uri.query().is_some() {
        return None;
    }
    Some(format!("{scheme}://{}", authority.as_str().to_ascii_lowercase()))
}

/// Where the combined addon is this process: `/den` on the main listener's loopback names, and under the public
/// origin (`own_den_origin`) a browser saves this node's installs at.
pub fn den_bases(port: u16, hearth_public: Option<&str>) -> Vec<String> {
    let mut bases: Vec<String> = LOOPBACK.iter().map(|host| format!("http://{host}:{port}/den")).collect();
    if let Some(origin) = own_den_origin(hearth_public) {
        let public = format!("{origin}/den");
        if !bases.contains(&public) {
            bases.push(public);
        }
    }
    bases
}

/// Serve Scout's `bases` and the combined addon's `den_bases` in process to Remux and Subtitles. Returns the bases
/// that were taken, for the startup line.
pub fn install(hearth: &Arc<Hearth>, bases: &[Base], den_bases: &[String]) -> Vec<String> {
    if hearth.remux.is_none() && hearth.subs.is_none() {
        return Vec::new();
    }
    let mut local = den_http::Local::default();
    for base in bases {
        let weak = Arc::downgrade(hearth);
        let own = base.own;
        let serve: den_http::local::Serve = Arc::new(move |req| Box::pin(call(weak.clone(), own, req)));
        if let Err(e) = local.add(&base.url, serve) {
            eprintln!("scout in process: skipping a base: {e}");
        }
    }
    // The playback facade gives Remux a combined install. This base is deliberately narrower than routing a
    // request through `/den`: only Scout and Subtitles resource paths are reachable. The Scout service key is
    // stripped before Subtitles, so it can never reach another member of the combined addon.
    if hearth.scout.is_some() && hearth.remux.is_some() {
        let weak = Arc::downgrade(hearth);
        let serve: den_http::local::Serve = Arc::new(move |req| Box::pin(call_den_scout(weak.clone(), req)));
        if let Err(e) = local.add(crate::playback::DEN_ADDON_BASE, serve) {
            eprintln!("scout in process: skipping playback facade base: {e}");
        }
        let weak = Arc::downgrade(hearth);
        let serve: den_http::local::Serve = Arc::new(move |req| Box::pin(call(weak.clone(), false, req)));
        if let Err(e) = local.add(crate::playback::LEGACY_SCOUT_BASE, serve) {
            eprintln!("scout in process: skipping guest fallback Scout base: {e}");
        }
    }
    if hearth.scout.is_some() && hearth.remux.is_some() {
        for base in den_bases {
            let weak = Arc::downgrade(hearth);
            let serve: den_http::local::Serve = Arc::new(move |req| Box::pin(call_den(weak.clone(), req)));
            if let Err(e) = local.add(base, serve) {
                eprintln!("scout in process: skipping a den base: {e}");
            }
        }
    }
    if hearth.subs.is_some() && hearth.remux.is_some() {
        let weak = Arc::downgrade(hearth);
        let serve: den_http::local::Serve =
            Arc::new(move |req| Box::pin(call_legacy_subs(weak.clone(), req)));
        if let Err(e) = local.add(crate::playback::LEGACY_SUBS_BASE, serve) {
            eprintln!("scout in process: skipping guest fallback Subtitles base: {e}");
        }
    }
    let taken = local.bases().into_iter().map(str::to_string).collect();
    if let Some(remux) = &hearth.remux {
        let _ = remux.local_scout.set(local.clone());
    }
    if let Some(subs) = &hearth.subs {
        let _ = subs.local_scout.set(local);
    }
    taken
}

async fn call_legacy_subs(hearth: Weak<Hearth>, req: Request<Bytes>) -> hyper::Response<crate::Body> {
    let Some(hearth) = hearth.upgrade() else {
        return crate::json(StatusCode::SERVICE_UNAVAILABLE, &serde_json::json!({"error": "shutting_down"}));
    };
    let Some(subs) = &hearth.subs else { return den_http::not_found() };
    let (mut parts, body) = req.into_parts();
    parts.headers.remove("x-den-remux-key");
    den_subtitles::handle_request(subs.clone(), Request::from_parts(parts, Full::new(body))).await
}

async fn call_den_scout(hearth: Weak<Hearth>, req: Request<Bytes>) -> hyper::Response<crate::Body> {
    let Some(hearth) = hearth.upgrade() else {
        return crate::json(StatusCode::SERVICE_UNAVAILABLE, &serde_json::json!({"error": "shutting_down"}));
    };
    let resource = req.uri().path().trim_start_matches('/').split('/').nth(1);
    if matches!(resource, Some("subtitles" | "subtitle" | "translate")) {
        let (mut parts, body) = req.into_parts();
        parts.headers.remove("x-den-remux-key");
        parts.extensions.insert(hearth.den.subs.clone());
        return match &hearth.subs {
            Some(subs) => {
                den_subtitles::handle_request(subs.clone(), Request::from_parts(parts, Full::new(body))).await
            }
            None => den_http::not_found(),
        };
    }
    // `/p/<ticket>`: the play URL the stream list just named on this same base.
    let ticket = req.uri().path().starts_with("/p/");
    if ticket || matches!(resource, Some("stream" | "play" | "account" | "availability")) {
        let mut req = req.map(Full::new);
        req.extensions_mut().insert(den_scout::handler::InProcessCaller);
        return match &hearth.scout {
            Some(scout) => scout.serve_den_local(req).await,
            None => den_http::not_found(),
        };
    }
    den_http::not_found()
}

/// One request to the combined addon at one of `den_bases`, through hearth's own request path under `/den`: the same
/// admission, revocation, request log and metrics as on the socket, and play URLs written on the public base, which
/// this same `Local` serves. Only Scout's resources and Subtitles' are reachable, and the Remux key is stripped
/// before Subtitles; every other path, Reel's included, is a 404 that never reaches the router.
async fn call_den(hearth: Weak<Hearth>, req: Request<Bytes>) -> hyper::Response<crate::Body> {
    let Some(hearth) = hearth.upgrade() else {
        return crate::json(StatusCode::SERVICE_UNAVAILABLE, &serde_json::json!({"error": "shutting_down"}));
    };
    let (mut parts, body) = req.into_parts();
    let ticket = parts.uri.path().starts_with("/p/");
    match parts.uri.path().trim_start_matches('/').split('/').nth(1) {
        _ if ticket => {}
        Some("stream" | "play" | "account" | "availability") => {}
        Some("subtitles" | "subtitle" | "translate") => {
            parts.headers.remove("x-den-remux-key");
        }
        _ => return den_http::not_found(),
    }
    parts.extensions.insert(den_scout::handler::InProcessCaller);
    let rooted = format!("/den{}", parts.uri.path_and_query().map_or("/", |p| p.as_str()));
    match rooted.parse() {
        Ok(uri) => parts.uri = uri,
        Err(_) => return crate::bad_path(),
    }
    crate::handle(hearth, None, false, Request::from_parts(parts, Full::new(body))).await
}

/// One request through hearth's own request path, as if it had arrived on Scout's listener (`own`) or on the main
/// one under `/scout`.
async fn call(hearth: Weak<Hearth>, own: bool, req: Request<Bytes>) -> hyper::Response<crate::Body> {
    let Some(hearth) = hearth.upgrade() else {
        return crate::json(StatusCode::SERVICE_UNAVAILABLE, &serde_json::json!({"error": "shutting_down"}));
    };
    let (mut parts, body) = req.into_parts();
    parts.extensions.insert(den_scout::handler::InProcessCaller);
    if !own {
        let rooted = format!("/scout{}", parts.uri.path_and_query().map_or("/", |p| p.as_str()));
        match rooted.parse() {
            Ok(uri) => parts.uri = uri,
            Err(_) => return crate::bad_path(),
        }
    }
    let service = own.then_some(Service::Scout);
    crate::handle(hearth, service, false, Request::from_parts(parts, Full::new(body))).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::time::{Duration, Instant};

    use hyper::HeaderMap;

    /// An install id (16 bytes, base64url) that the test Scout has revoked.
    const REVOKED: &str = "AAECAwQFBgcICQoLDA0ODw";
    const REMUX_KEY: &str = "remux-secret";

    /// A port that counts the connections it accepts and answers none: claimed as Scout's own port, so any request
    /// that reached a socket there would show.
    async fn counting_port() -> (u16, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = accepted.clone();
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                counter.fetch_add(1, Relaxed);
                drop(sock);
            }
        });
        (port, accepted)
    }

    /// An indexer and Cinemeta in one: every stream list is one release and every lookup finds nothing, so a request
    /// Scout admits makes no call off this machine (the test configs are Real-Debrid only, which has no cache check
    /// to ask at list time, and an uncached release is never probed).
    async fn upstream_stub() -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    while let Ok(n) = sock.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        let body = match buf[..n].windows(8).any(|w| w == b"/stream/") {
                            true => RELEASE,
                            false => "{}",
                        };
                        let head = format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
                            body.len()
                        );
                        if sock.write_all(format!("{head}{body}").as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        base
    }

    /// The one release the indexer stub lists, as Torrentio would.
    const RELEASE: &str = r#"{"streams":[{"name":"Torrentio\n1080p","title":"Film.1994.2160p.BluRay.REMUX.HEVC\n👤 50 💾 58 GB","infoHash":"0123456789abcdef0123456789abcdef01234567","fileIdx":0,"behaviorHints":{"filename":"Film.1994.2160p.BluRay.REMUX.HEVC.mkv"}}]}"#;

    fn hearth_with(admission: crate::admit::Limits, upstream: &str) -> Arc<Hearth> {
        hearth_with_den(
            admission,
            upstream,
            crate::den::Den::new(None, false, Default::default(), None, "none"),
        )
    }

    fn hearth_with_den(admission: crate::admit::Limits, upstream: &str, den: crate::den::Den) -> Arc<Hearth> {
        let upstream = upstream.to_string();
        let settings = || {
            let mut s = den_scout::deps::settings_from_env(|name| match name {
                "CONFIG_KEY" => den_scout::util::b64url_encode(&CONFIG_KEY),
                "REMUX_KEY" => REMUX_KEY.into(),
                "REVOKED_INSTALLS" => REVOKED.into(),
                // Absolute URLs from a fixed origin, so they do not depend on the port a request came to.
                "PUBLIC_BASE_URL" => "http://scout.test".into(),
                "TORRENTIO_URL" | "CINEMETA_URL" => upstream.clone(),
                _ => String::new(),
            });
            s.cache_dir = String::new();
            s
        };
        Hearth::new(
            Some(den_reel::AppState::new(den_reel::Config::from_env())),
            Some(den_subtitles::AppState::new(den_subtitles::Config::from_env())),
            Some(den_remux::AppState::new(den_remux::Config::from_env())),
            Some(crate::scout::Scout::new(settings(), settings(), &den.scout)),
            den,
            crate::Limits { admission, media: crate::media::Limits::default() },
            crate::Options::default(),
        )
    }

    /// The test Scout's `CONFIG_KEY`: a scoped config is honoured only sealed.
    const CONFIG_KEY: [u8; 32] = [7; 32];

    fn config(json: &str) -> String {
        let public = den_seal::KeyPair::new(CONFIG_KEY).pub_key;
        let mut framed = vec![den_seal::SEALED_VERSION];
        framed.extend(den_seal::seal(&public, json.as_bytes()).unwrap());
        den_scout::util::b64url_encode(&framed)
    }

    /// Scout's own answers to the requests Remux makes, for each of the admission cases: a scoped config with and
    /// without the key, a revoked install, a ticket that is not one.
    fn cases() -> Vec<(&'static str, String, Option<&'static str>)> {
        let debrid = r#""debrid":[{"service":"realdebrid","token":"t"}],"indexers":["torrentio"]"#;
        let scoped = config(&format!(r#"{{{debrid},"scope":"availability"}}"#));
        let revoked = config(&format!(r#"{{{debrid},"iid":"{REVOKED}"}}"#));
        vec![
            ("scoped without the key", format!("/{scoped}/stream/movie/tt0111161.json"), None),
            ("scoped with the key", format!("/{scoped}/stream/movie/tt0111161.json"), Some(REMUX_KEY)),
            ("scoped with a wrong key", format!("/{scoped}/stream/movie/tt0111161.json"), Some("wrong")),
            ("revoked install", format!("/{revoked}/stream/movie/tt0111161.json"), Some(REMUX_KEY)),
            ("not a ticket", "/p/not-a-ticket".to_string(), Some(REMUX_KEY)),
        ]
    }

    fn headers(key: Option<&str>) -> HeaderMap {
        let mut h = HeaderMap::new();
        if let Some(k) = key {
            h.insert("x-den-remux-key", k.parse().unwrap());
        }
        h
    }

    /// An answer: status, the headers that do not vary by the moment it was sent, body.
    type Answer = (u16, Vec<(String, String)>, Bytes);

    fn steady(headers: &HeaderMap) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = headers
            .iter()
            .filter(|(name, _)| !matches!(name.as_str(), "date" | "server-timing"))
            .map(|(name, value)| (name.to_string(), String::from_utf8_lossy(value.as_bytes()).into_owned()))
            .collect();
        out.sort();
        out
    }

    async fn in_process(hearth: &Arc<Hearth>, url: &str, key: Option<&str>) -> Answer {
        let local = hearth.remux.as_ref().unwrap().local_scout.get().expect("installed");
        let resp = local.get(url, headers(key), 1 << 20).expect("served in process").await.unwrap();
        (resp.status().as_u16(), steady(resp.headers()), resp.into_body())
    }

    async fn over_http(url: &str, key: Option<&str>) -> Answer {
        let resp = reqwest::Client::new().get(url).headers(headers(key)).send().await.unwrap();
        let mut steady = steady(resp.headers());
        // Hyper's own framing of a body it already holds; an in-process answer has no wire to frame it on.
        steady.retain(|(name, _)| name != "content-length");
        (resp.status().as_u16(), steady, resp.bytes().await.unwrap())
    }

    /// An answer's JSON less what is new on every answer: each play ticket is sealed with a fresh nonce, and `den`
    /// carries the build's timestamps and whether the scrape behind it was cached. Everything else must match.
    fn comparable(body: &[u8]) -> serde_json::Value {
        let mut json: serde_json::Value = serde_json::from_slice(body).unwrap();
        if let Some(o) = json.as_object_mut() {
            o.remove("den");
        }
        for s in json["streams"].as_array_mut().into_iter().flatten() {
            let url = s["url"].as_str().unwrap_or_default();
            let ticketless =
                url.split_once("/p/").map_or(url.to_string(), |(origin, _)| format!("{origin}/p/<ticket>"));
            s["url"] = ticketless.into();
        }
        json
    }

    #[cfg(feature = "debrid")]
    /// Every admission case answers the same in process as over Scout's own port — the scoped config lists only
    /// with the service key, the revoked install is refused — and the port claimed as Scout's sees no connection.
    #[tokio::test]
    async fn scout_in_process_admits_and_refuses_exactly_as_over_its_port() {
        let upstream = upstream_stub().await;
        let hearth = hearth_with(crate::admit::Limits::default(), &upstream);
        let (claimed, accepted) = counting_port().await;
        install(&hearth, &scout_bases(1, Some(claimed), None, ""), &[]);
        // The same hearth, really listening on Scout's own port elsewhere, for the HTTP side.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let real = listener.local_addr().unwrap().port();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        tokio::spawn(crate::serve_until(
            listener,
            Some(Service::Scout),
            hearth.clone(),
            stopped,
            Duration::from_millis(200),
        ));

        let mut statuses = Vec::new();
        for (case, path, key) in cases() {
            let local_url = format!("http://127.0.0.1:{claimed}{path}");
            // Scraped once first, so both sides list from the same scrape rather than two a moment apart.
            in_process(&hearth, &local_url, key).await;
            let (status, mut headers, body) = in_process(&hearth, &local_url, key).await;
            let (http_status, http_headers, http_body) =
                over_http(&format!("http://127.0.0.1:{real}{path}"), key).await;
            headers.retain(|(name, _)| name != "content-length");
            let (body, http_body) = (comparable(&body), comparable(&http_body));
            // The ETag hashes the body, which differs only in what `comparable` sets aside.
            let no_etag =
                |h: Vec<(String, String)>| -> Vec<_> { h.into_iter().filter(|(n, _)| n != "etag").collect() };
            assert_eq!(
                (status, no_etag(headers), &body),
                (http_status, no_etag(http_headers), &http_body),
                "{case}"
            );
            statuses.push((case, status, body["streams"].as_array().map_or(0, Vec::len)));
        }
        assert_eq!(
            statuses,
            [
                ("scoped without the key", 403, 0),
                ("scoped with the key", 200, 1),
                ("scoped with a wrong key", 403, 0),
                ("revoked install", 400, 0),
                ("not a ticket", 400, 0),
            ]
        );
        assert_eq!(accepted.load(Relaxed), 0, "a request served in process reached Scout's port");
    }

    #[cfg(feature = "debrid")]
    /// Remux lists a combined install through the playback base, then follows each release's play URL. Those URLs
    /// must name that same base, so the ticket is served in process on scout's origin: on the addon's public base
    /// (a LAN name in production) Remux's guard refused every release.
    #[tokio::test]
    async fn the_playback_base_lists_play_urls_it_serves_itself() {
        const DEN_PRIV: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
        let keyring = || den_seal::Keyring::from_env(DEN_PRIV, "").unwrap().unwrap();
        let upstream = upstream_stub().await;
        let den = crate::den::Den::new(
            Some(keyring()),
            false,
            Default::default(),
            Some("http://hearth.lan:8090/den".into()),
            "env",
        );
        let hearth = hearth_with_den(crate::admit::Limits::default(), &upstream, den);
        install(&hearth, &[], &[]);

        let member =
            r#"{"scout":{"debrid":[{"service":"realdebrid","token":"t"}],"indexers":["torrentio"]}}"#;
        let mut framed = vec![den_seal::SEALED_VERSION];
        framed.extend(den_seal::seal(&keyring().keys[0].pub_key, member.as_bytes()).unwrap());
        let segment = den_scout::util::b64url_encode(&framed);

        let base = crate::playback::DEN_ADDON_BASE;
        let (status, _, body) =
            in_process(&hearth, &format!("{base}/{segment}/stream/movie/tt0111161.json"), Some(REMUX_KEY))
                .await;
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
        let list: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let play = list["streams"][0]["url"].as_str().expect("a release with a play URL").to_string();
        assert!(play.starts_with(&format!("{base}/p/")), "{play}");

        let local = hearth.remux.as_ref().unwrap().local_scout.get().expect("installed");
        let ticket =
            local.get(&play, headers(Some(REMUX_KEY)), 1 << 20).expect("the ticket is served in process");
        assert_ne!(ticket.await.unwrap().status(), StatusCode::NOT_FOUND, "the facade routes the ticket");
    }

    /// The install a browser saves from this node's own configure page, `<HEARTH_PUBLIC_BASE_URL>/den/<config>`.
    /// The public host does not resolve, so only an in-process answer can list it.
    const NODE: &str = "http://hearth.lan:8090";

    fn node_hearth(trusted: bool, upstream: &str) -> (Arc<Hearth>, String) {
        const DEN_PRIV: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
        let keyring = || den_seal::Keyring::from_env(DEN_PRIV, "").unwrap().unwrap();
        let den = crate::den::Den::new(
            Some(keyring()),
            false,
            Default::default(),
            Some(format!("{NODE}/den")),
            "own",
        );
        let mut hearth = hearth_with_den(crate::admit::Limits::default(), upstream, den);
        let state = Arc::get_mut(&mut hearth).unwrap();
        let remux = Arc::get_mut(state.remux.as_mut().unwrap()).unwrap();
        remux.cfg.scout_origins.clear();
        remux.cfg.scout_key = Some(REMUX_KEY.into());
        if trusted {
            let origin = own_den_origin(Some(&format!("{NODE}/"))).expect("a bare origin");
            crate::bootstrap::trust_own_origin(&mut remux.cfg, None, &origin);
        }
        install(&hearth, &[], &den_bases(8090, Some(NODE)));

        let member =
            r#"{"scout":{"debrid":[{"service":"realdebrid","token":"t"}],"indexers":["torrentio"]}}"#;
        let mut framed = vec![den_seal::SEALED_VERSION];
        framed.extend(den_seal::seal(&keyring().keys[0].pub_key, member.as_bytes()).unwrap());
        (hearth, den_scout::util::b64url_encode(&framed))
    }

    async fn releases(hearth: &Arc<Hearth>, install: &str) -> (StatusCode, serde_json::Value) {
        let body = serde_json::json!({"imdb": "tt0111161", "scout": install}).to_string();
        let request = Request::post("/remux/releases")
            .header("content-type", "application/json")
            .extension(den_remux::Peer("127.0.0.1".parse().unwrap()))
            .body(Full::new(Bytes::from(body)))
            .unwrap();
        let resp = crate::handle(hearth.clone(), None, false, request).await;
        let status = resp.status();
        let bytes = http_body_util::BodyExt::collect(resp.into_body()).await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null))
    }

    #[cfg(feature = "debrid")]
    /// A browser on a self-hosted node plays the install it saved from that node's configure page with no operator
    /// setting: Remux takes `<HEARTH_PUBLIC_BASE_URL>/den/<config>` and lists it in process. The same node without
    /// the trust is the control, refused by Remux's origin guard, as every such node was before.
    #[tokio::test]
    async fn a_node_plays_its_own_public_den_install_with_no_setting() {
        let upstream = upstream_stub().await;
        let (hearth, segment) = node_hearth(true, &upstream);
        let (status, body) = releases(&hearth, &format!("{NODE}/den/{segment}")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body["releases"].is_array(), "{body}");

        let (untrusted, segment) = node_hearth(false, &upstream);
        let (status, body) = releases(&untrusted, &format!("{NODE}/den/{segment}")).await;
        assert_eq!((status, &body["error"]), (StatusCode::BAD_REQUEST, &serde_json::json!("bad_scout")));
    }

    #[cfg(feature = "debrid")]
    /// At the public `/den` base, the stream list Remux asks for, and the play ticket it names on that same base, are
    /// both answered in process; Reel, also under `/den`, is not reachable there with the Remux key.
    #[tokio::test]
    async fn the_public_den_base_serves_scout_and_its_tickets_but_never_reel() {
        let upstream = upstream_stub().await;
        let (hearth, segment) = node_hearth(true, &upstream);
        let base = format!("{NODE}/den");
        let local = hearth.remux.as_ref().unwrap().local_scout.get().expect("installed");
        assert!(local.serves(&format!("http://127.0.0.1:8090/den/{segment}/stream/movie/tt0111161.json")));

        let list = local
            .get(&format!("{base}/{segment}/stream/movie/tt0111161.json"), headers(Some(REMUX_KEY)), 1 << 20)
            .expect("the public den base is served in process")
            .await
            .unwrap();
        assert_eq!(list.status(), StatusCode::OK, "{}", String::from_utf8_lossy(list.body()));
        let list: serde_json::Value = serde_json::from_slice(list.body()).unwrap();
        let play = list["streams"][0]["url"].as_str().expect("a release with a play URL").to_string();
        assert!(play.starts_with(&format!("{base}/p/")), "{play}");
        let ticket =
            local.get(&play, headers(Some(REMUX_KEY)), 1 << 20).expect("the ticket is served in process");
        assert_ne!(ticket.await.unwrap().status(), StatusCode::NOT_FOUND, "the den base routes the ticket");

        let reel = local
            .get(&format!("{base}/{segment}/meta/movie/tt0111161.json"), headers(Some(REMUX_KEY)), 1 << 20)
            .expect("under the base")
            .await
            .unwrap();
        assert_eq!(reel.status(), StatusCode::NOT_FOUND, "Reel is not reachable at the den base");
    }

    #[test]
    fn only_a_bare_public_origin_is_this_nodes_den_origin() {
        assert_eq!(
            own_den_origin(Some("http://Hearth.LAN:8090/")).as_deref(),
            Some("http://hearth.lan:8090")
        );
        assert_eq!(own_den_origin(Some(" https://node.example ")).as_deref(), Some("https://node.example"));
        for not in [
            "",
            "hearth.lan:8090",
            "ftp://node.example",
            "https://node.example/hearth",
            "https://u@node.example",
        ] {
            assert_eq!(own_den_origin(Some(not)), None, "{not:?}");
        }
        assert_eq!(own_den_origin(None), None);
        assert_eq!(
            den_bases(8090, Some("http://127.0.0.1:8090")),
            ["http://127.0.0.1:8090/den", "http://localhost:8090/den", "http://[::1]:8090/den"],
            "a public base that is a loopback name is listed once"
        );
    }

    /// The in-process call is admitted like a request on the socket: with the bulk lane full it is refused in the
    /// stable shape, and Scout's control routes still answer.
    #[tokio::test]
    async fn scout_in_process_takes_the_same_admission_lanes() {
        let tiny = crate::admit::Limits {
            connections: 2,
            probation: 1,
            requests: 2,
            bulk_requests: 1,
            wait: Duration::from_millis(5),
            body_idle: Duration::from_secs(30),
        };
        let hearth = hearth_with(tiny, "http://127.0.0.1:9");
        install(&hearth, &scout_bases(8090, Some(8080), None, ""), &[]);
        let _bulk = hearth.admission.admit(crate::route::Lane::Bulk).await.unwrap();
        let (status, _, body) =
            in_process(&hearth, "http://127.0.0.1:8080/cfg/stream/movie/tt1.json", None).await;
        assert_eq!(status, 503);
        assert!(String::from_utf8_lossy(&body).contains("server_busy"), "{body:?}");
        let (status, _, _) = in_process(&hearth, "http://localhost:8090/scout/health", None).await;
        assert_eq!(status, 200, "the control lane still answers, through the main listener's /scout");
    }

    /// How long Remux's scout hop takes, in process and over Scout's own port on loopback: a keyed stream list (the
    /// first call of a session start) and a play URL (the second). `cargo test -p den-hearth --release -- --ignored
    /// --nocapture scout_hop_timing`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "a measurement, not a check"]
    async fn scout_hop_timing() {
        let upstream = upstream_stub().await;
        let hearth = hearth_with(crate::admit::Limits::default(), &upstream);
        let (claimed, _) = counting_port().await;
        install(&hearth, &scout_bases(1, Some(claimed), None, ""), &[]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let real = listener.local_addr().unwrap().port();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        tokio::spawn(crate::serve_until(
            listener,
            Some(Service::Scout),
            hearth.clone(),
            stopped,
            Duration::ZERO,
        ));
        // Remux's own client: pooled, so the HTTP side pays a request on a kept-alive connection, its best case.
        let client = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
        let cases = cases();
        for (case, path, key) in [&cases[1], &cases[4]] {
            const N: u32 = 2000;
            let http_url = format!("http://127.0.0.1:{real}{path}");
            let local_url = format!("http://127.0.0.1:{claimed}{path}");
            for _ in 0..50 {
                client.get(&http_url).headers(headers(*key)).send().await.unwrap().bytes().await.unwrap();
                in_process(&hearth, &local_url, *key).await;
            }
            let t = Instant::now();
            for _ in 0..N {
                client.get(&http_url).headers(headers(*key)).send().await.unwrap().bytes().await.unwrap();
            }
            let http = t.elapsed() / N;
            let t = Instant::now();
            for _ in 0..N {
                in_process(&hearth, &local_url, *key).await;
            }
            let local = t.elapsed() / N;
            println!("{case}: over HTTP {http:?} per call, in process {local:?} per call");
        }
    }

    fn urls(bases: &[Base]) -> Vec<(&str, bool)> {
        bases.iter().map(|b| (b.url.as_str(), b.own)).collect()
    }

    #[test]
    fn the_bases_are_what_hearth_knows_to_be_itself() {
        let bases =
            scout_bases(8090, Some(8080), Some("http://192.168.1.20:8090/"), "https://d-play.example");
        assert_eq!(
            urls(&bases),
            [
                ("http://127.0.0.1:8080", true),
                ("http://localhost:8080", true),
                ("http://[::1]:8080", true),
                ("https://d-play.example", true),
                ("http://192.168.1.20:8080", true),
                ("http://127.0.0.1:8090/scout", false),
                ("http://localhost:8090/scout", false),
                ("http://[::1]:8090/scout", false),
                ("http://192.168.1.20:8090/scout", false),
            ]
        );
    }

    #[test]
    fn a_public_base_that_is_not_this_process_names_no_lan_address() {
        // Behind a proxy (https, another port, or a path), the host is not where Scout's own port listens.
        for public in ["https://hearth.example", "http://hearth.example:9000", "http://hearth.example:8090/x"]
        {
            let bases = scout_bases(8090, Some(8080), Some(public), "");
            assert!(!bases.iter().any(|b| b.url.starts_with("http://hearth.example:8080")), "{public}");
        }
        // No own listener: only the main one's /scout.
        let bases = scout_bases(8090, None, None, "https://d-play.example");
        assert!(bases.iter().all(|b| !b.own && b.url.ends_with(":8090/scout")), "{bases:?}");
    }

    /// A base named twice, however far apart, is listed once.
    #[test]
    fn a_base_named_twice_is_listed_once() {
        // Scout's public URL is also its loopback address, and the LAN address is loopback too.
        let bases = scout_bases(8090, Some(8080), Some("http://127.0.0.1:8090"), "http://127.0.0.1:8080/");
        let mut urls: Vec<&str> = bases.iter().map(|b| b.url.as_str()).collect();
        let listed = urls.len();
        urls.sort();
        urls.dedup();
        assert_eq!(urls.len(), listed, "{bases:?}");
        assert_eq!(listed, 6, "{bases:?}");
    }
}
