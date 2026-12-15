//! Selection seam between the shared discovery/ranking pipeline and internal managed playback.

use super::*;

pub(super) fn managed_candidates<'a>(
    list: &'a RankedList,
    request: &ManagedHlsRequest,
    config_blob: &str,
    sid: &StreamId,
) -> Result<Vec<&'a RawStream>, ManagedHlsError> {
    // Managed HLS is a TorBox rendition of a torrent; a direct link is not one TorBox can make.
    let mut candidates: Vec<&RawStream> =
        list.ranked.iter().filter(|s| s.locator.direct().is_none()).collect();
    if let Some(wanted) = request.source_option_id.as_deref() {
        candidates.retain(|candidate| source_option_id(config_blob, sid, candidate) == wanted);
    }
    if let Some(filename) = request.filename.as_deref().filter(|name| !name.is_empty()) {
        candidates.retain(|candidate| candidate.title == filename);
    }
    // LG's webOS player has now shown materially wrong pictures from TorBox's managed rendition for both Dolby
    // Vision and ordinary HDR10 sources. Keep those releases selectable: a remote viewer may have no reachable
    // Remux, and an explicit choice must remain their choice. For automatic playback on webOS only, prefer every
    // SDR candidate before trying an HDR/DV one. The stable sort preserves Scout's ranking inside both groups.
    if request.filename.is_none()
        && request.source_option_id.is_none()
        && request.platform.as_deref() == Some("webos")
    {
        candidates.sort_by_key(|candidate| {
            let attributes = cost_attributes(candidate);
            attributes.hdr || attributes.dolby_vision
        });
    }
    // TorBox managed HLS has produced materially wrong Dolby Vision pictures on both LG webOS and iOS, while the
    // same releases through Remux play correctly. This is therefore a property of the managed rendition, not one
    // renderer: never silently trade correctness for the direct path. An automatic choice can take the next
    // non-DV release, and an explicitly selected DV release falls through to Remux unchanged. Atmos alone remains
    // eligible; it cannot account for damaged picture.
    // A release that is listed but left out by one of these rules is not one TorBox lacks: the answer names the rule,
    // so a viewer is not told "TorBox no longer has this release" about one it holds perfectly well.
    let listed = !candidates.is_empty();
    candidates.retain(|candidate| !cost_attributes(candidate).dolby_vision);
    if listed && candidates.is_empty() {
        return Err(ManagedHlsError::DolbyVision);
    }
    if request.receiver {
        // TorBox's managed HLS is MPEG-TS. Cast receivers play no HEVC from a Transport Stream, and Apple's AirPlay
        // 2 TV contract requires HEVC in fMP4. The sender/browser decoding HEVC cannot make that rendition safe for
        // either receiver path.
        candidates.retain(|candidate| cost_attributes(candidate).codec.as_deref() != Some("hevc"));
        if let Some(client) = request.playable.as_ref() {
            candidates.retain(|candidate| {
                client.cost_ref(candidate, cost_attributes(candidate)) < crate::client::VIDEO_CONVERTED_COST
            });
        }
        if listed && candidates.is_empty() {
            return Err(ManagedHlsError::ReceiverUnsupported);
        }
    }
    // An explicit choice is an instruction, not a hint. For automatic playback, however, a release whose probe
    // names one of the viewer's wanted languages is safer than an unknown file, and an unknown file is safer than a
    // known mismatch. Rutracker is a deliberately narrow last-resort hint for files that have not been probed yet:
    // it catches the real Russian-localised release that prompted this without guessing from broad tokens such as
    // `ru`, which occur in ordinary release names.
    if request.filename.as_deref().filter(|name| !name.is_empty()).is_none()
        && request.source_option_id.is_none()
        && !request.audio.is_empty()
    {
        candidates.sort_by_key(|candidate| managed_audio_rank(candidate, &request.audio));
    }
    if candidates.is_empty() {
        return Err(if list.degraded.is_empty() {
            ManagedHlsError::NotFound
        } else {
            ManagedHlsError::Unavailable
        });
    }
    Ok(candidates)
}

fn wanted_language(language: &str, wanted: &[String]) -> bool {
    let language = crate::probe::clean_lang(language.as_bytes());
    !language.is_empty()
        && wanted.iter().any(|wanted| crate::probe::clean_lang(wanted.as_bytes()) == language)
}

pub(super) fn managed_audio_rank(stream: &RawStream, wanted: &[String]) -> u8 {
    if let Some(probe) = &stream.probe {
        if probe.audio.iter().any(|language| wanted_language(language, wanted)) {
            return 0;
        }
        if !probe.audio.is_empty() {
            return 3;
        }
    }
    let wants_russian = wanted.iter().any(|language| crate::probe::clean_lang(language.as_bytes()) == "ru");
    if !wants_russian && stream.title.to_ascii_lowercase().contains("rutracker") {
        2
    } else {
        1
    }
}

/// The probe keeps audio languages in container-track order. It is safe to turn that position into TorBox's index
/// only when every preceding track was tagged; otherwise its `audio` vector is shorter than the actual track list.
///
/// The probe's `audio` is a de-duplicated set of languages, so its positions are the track indices only when every
/// track is tagged and no language repeats. `audio_order` lists every track in container order and is what a track
/// is chosen from whenever the probe has it; a probe cached before that field is trusted only as before.
/// The reason is what the `event=audio_track` line says.
pub(super) fn managed_audio_choice(
    stream: &RawStream,
    wanted: &[String],
    selected: Option<i64>,
) -> (Option<i64>, &'static str) {
    let Some(probe) = stream.probe.as_ref() else {
        return (None, "no probe for this release");
    };
    let exact = !probe.audio_order.is_empty();
    let tracks = if exact { &probe.audio_order } else { &probe.audio };
    if !exact && probe.untagged_audio != 0 {
        return (None, "untagged tracks in an old probe");
    }
    if let Some(selected) = selected.filter(|index| *index >= 0 && (*index as usize) < tracks.len()) {
        return (Some(selected), "explicit track");
    }
    // den-core's `audio_pick`, the rule Remux picks with. The probe keeps no default, commentary or channel facts, so
    // only the languages count (`""` when the file gave none): a wanted one, else an untagged track over one tagged
    // with a language nobody asked for (den-hearth#286). With neither, TorBox's own default track plays, as it did
    // before a pick existed.
    let probed: Vec<den_sync::AudioTrack> = tracks
        .iter()
        .map(|language| den_sync::AudioTrack { language: Some(language.clone()), ..Default::default() })
        .collect();
    use den_sync::AudioReason as Why;
    match den_sync::audio_pick(&probed, None, wanted).map(|pick| (pick.index as i64, pick.reason)) {
        Some((index, Why::Kept | Why::Wanted)) => (Some(index), "preferred language"),
        Some((index, Why::Unlabelled)) => (Some(index), "unlabelled over an unwanted language"),
        _ => (None, "no wanted language in the probe"),
    }
}

/// The headers a Den caller is told apart by (`den_client`), named on a stock player's list when releases were held
/// back from it, so a cache that kept it never hands it to a Den caller asking the same URL.
const STOCK_LIST_VARY: &str =
    "X-Request-Id, X-Den-Library-Member, X-Den-Grant, X-Den-Remux-Key, X-Den-Early-Answer";

/// A stream list as a player that did not identify as a Den client (`den_client`) is served it: only the releases that
/// play now. Such a player shows a play URL's 202 (the debrid is still fetching) or 503 as an error and has no way to
/// wait for the release, so a release it cannot play at once is one it should not be offered. The list is the one a
/// Den client is served, built and cached once for both, in the same order, less every release whose
/// `attributes.cached` is not `true`; a direct link is marked so when it is claimed (`resolver::claim`).
///
/// Only a 200 is filtered. A body that is not the list shape (`streams`, `den`) a request without the
/// source-presentation parameters is answered with is served as it came.
pub(super) async fn stream_list_for_stock_player(resp: Resp) -> Resp {
    use http_body_util::BodyExt;
    use serde_json::value::RawValue;

    #[derive(Deserialize)]
    struct ListIn<'a> {
        #[serde(borrow)]
        streams: Vec<&'a RawValue>,
        #[serde(borrow, default)]
        den: Option<&'a RawValue>,
    }
    #[derive(Serialize)]
    struct ListOut<'a> {
        streams: Vec<&'a RawValue>,
        #[serde(skip_serializing_if = "Option::is_none")]
        den: Option<&'a RawValue>,
    }
    #[derive(Deserialize)]
    struct Release {
        #[serde(default)]
        attributes: Option<Facts>,
    }
    #[derive(Deserialize)]
    struct Facts {
        #[serde(default)]
        cached: Option<bool>,
    }

    if resp.status() != StatusCode::OK {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let Ok(body) = body.collect().await.map(|b| b.to_bytes()) else {
        return error(StatusCode::INTERNAL_SERVER_ERROR, "internal");
    };
    let Ok(list) = serde_json::from_slice::<ListIn<'_>>(&body) else {
        return Response::from_parts(parts, full(body));
    };
    let ready = |raw: &&RawValue| {
        serde_json::from_str::<Release>(raw.get())
            .is_ok_and(|r| r.attributes.and_then(|a| a.cached) == Some(true))
    };
    let total = list.streams.len();
    let streams: Vec<_> = list.streams.into_iter().filter(ready).collect();
    // Nothing held back: the answer is the Den client's byte for byte, so it is served as it came.
    if streams.len() == total {
        return Response::from_parts(parts, full(body));
    }
    let filtered = to_json(&ListOut { streams, den: list.den });
    parts
        .headers
        .insert(ETAG, HeaderValue::from_str(&etag_for(&filtered)).expect("an ETag is a header value"));
    parts.headers.append(VARY, HeaderValue::from_static(STOCK_LIST_VARY));
    Response::from_parts(parts, full(filtered))
}

impl Inner {
    // --- stream lists -----------------------------------------------------------------------------------

    pub(super) async fn handle_stream(
        self: &Arc<Self>,
        req: &Request<Bytes>,
        config_blob: &str,
        parts: &[&str],
    ) -> Resp {
        let Some(sid) = parse_stream_id(at(parts, 2), at(parts, 3)) else {
            return error(StatusCode::BAD_REQUEST, "bad_id");
        };
        let mut limited = false;
        let mut resp = self.handle_stream_for(req, config_blob, &sid, &mut limited).await;
        resp.headers_mut().append(VARY, HeaderValue::from_static(PLAYABLE_HEADER));
        if limited {
            resp.headers_mut().insert(X_DEN_FRESH, HeaderValue::from_static("limited"));
        }
        if !den_client(req) {
            return stream_list_for_stock_player(resp).await;
        }
        resp
    }

    /// `fresh_limited` is set when `?fresh=1` was refused its rebuild and the request is answered as a plain one.
    pub(super) async fn handle_stream_for(
        self: &Arc<Self>,
        req: &Request<Bytes>,
        config_blob: &str,
        sid: &StreamId,
        fresh_limited: &mut bool,
    ) -> Resp {
        let start = Instant::now();
        let source_presentation = match parse_source_presentation(req) {
            Ok(request) => request,
            Err(error) => return error.response(),
        };
        let origin = self.public_origin(req);
        // audit #7 (collision-resistant key) + #8 (origin part) + #16 (key off the raw blob, decode later).
        let mut cache_key =
            format!("list:{}:{}:{}", key_hash(config_blob), key_hash(&origin), stream_cache_id(sid));
        // A warm hit serves the list without opening the config, so a list den-remux built for a scoped config
        // must never be what a request without its key hits. Its own key keeps the two apart.
        if self.remux_authorized(req) {
            cache_key.push_str(":remux");
        }
        // A list ranked for a browser's report is another list: cached apart, and the response says it varies.
        let (client, client_key) = client_playable(req);
        if !client_key.is_empty() {
            cache_key.push_str(":playable:");
            cache_key.push_str(&client_key);
        }
        let allow_cinema_recordings = query_is(req, "allowCinema", "1");
        if allow_cinema_recordings {
            // Never let a recovery list hit or replace the strict list. The recovery response can contain a
            // camera recording; every ordinary request must continue to see the configured exclusion.
            cache_key.push_str(":allow-cinema");
        }
        if let Some(request) = &source_presentation {
            // Display text is locale-specific. Key the exact requested locale even when this build falls back to
            // English, as the presentation contract requires; client generations at or above v1 share the shape.
            cache_key.push_str(":source-presentation-v1:");
            cache_key.push_str(&key_hash(&request.interface_locale));
        }
        let list_key =
            ListKey { config_blob, sid, origin: &origin, cache_key: &cache_key, allow_cinema_recordings };

        // ?debug=1 — "where did this list go", answered exactly instead of guessed from a log line.
        //
        // Bypasses the CACHE deliberately: a cached entry carries no accounting, so answering from one would
        // return a body with nothing in it, and the result is not written back either — a hand-run diagnostic
        // should pay for itself rather than displace a good entry.
        //
        // It does NOT bypass singleflight; it uses a key of its own. Sharing the normal key would hand a
        // debug request whatever an in-flight plain build produced (no accounting), while having no key at
        // all meant every concurrent debug request ran its own scrape AND its own debrid cache-check fan-out.
        //
        // And it is PACED, because collapsing concurrent requests does nothing about sequential ones — a
        // single-connection `while true; do curl …?debug=1; done` was still an unbounded stream of scrapes
        // and cache-check batches. The host limiter in scrape.go paces the INDEXERS and there is no
        // equivalent anywhere on the debrid side, so a debug loop puts unpaced repeated checkcached batches
        // on a debrid account, and a throttled debrid reads back to a viewer as "this release does not exist".
        //
        // The limiter is consulted AFTER the config is validated, and under one shared key. Both matter: an
        // undecodable blob must not be able to mint limiter state or spend the allowance, and a per-cache-key
        // bucket gave an attacker a fresh full burst for every distinct blob or episode number — so the
        // ceiling this exists to impose measured exactly zero, while the never-evicted bucket map grew for
        // free. Sharing one bucket means debugging two titles at once contends, which is the right trade for
        // something a person runs by hand.
        //
        // Not a general answer to /stream traffic with a varying config blob, which misses the list cache in
        // the same way. That is pre-existing, is bounded by the indexer limiter, and is a separate question
        // from this branch.
        if query_is(req, "debug", "1") {
            let Some(config) = self.open_config(config_blob) else {
                return error(StatusCode::BAD_REQUEST, "bad_config");
            };
            if let Some(refused) = self.refuse_scoped(req, &config) {
                return refused;
            }
            let limiter = lock(&self.debug_limiter).clone();
            if !limiter.allow(DEBUG_LIMITER_KEY) {
                let mut resp = error(StatusCode::TOO_MANY_REQUESTS, "debug_rate_limited");
                resp.headers_mut().insert(RETRY_AFTER, HeaderValue::from_static("10"));
                return resp;
            }
            let key = format!("{cache_key}:debug");
            let job = ListJob::new(config, list_key, client, source_presentation.clone(), rid(req));
            let res = match self.shared(key, self.clone().build_task(job, true)).await {
                SharedBuild::Ready(res) => res,
                SharedBuild::Busy => return list_build_busy(),
                SharedBuild::Panicked => return error(StatusCode::INTERNAL_SERVER_ERROR, "internal"),
            };
            let (_, _, _, body) = split_cached(&res.value);
            let mut resp = Response::builder()
                .header(CONTENT_TYPE, JSON_TYPE)
                .header(CACHE_CONTROL, NO_STORE)
                .body(full(body.to_owned()))
                .expect("a static response");
            mark_degraded(&mut resp, &res.degraded);
            return with_timing(resp, &res.timing, start);
        }

        // ?fresh=1 — a viewer asking to look again (an episode out before its date, a list that came back empty
        // a minute ago): rebuilt past the held list and every indexer's kept answer, then cached like any other
        // build, so the plain request that follows is served the rebuilt list. At most one per list key per
        // FRESH_INTERVAL; inside it, or for a config that does not open, the request is served as a plain one.
        // The ledger is only touched once the config opens, so an undecodable blob mints no state.
        if query_is(req, "fresh", "1") {
            if let Some(config) = self.open_config(config_blob) {
                if let Some(refused) = self.refuse_scoped(req, &config) {
                    return refused;
                }
                if !lock(&self.fresh).claim(&cache_key, Instant::now()) {
                    *fresh_limited = true;
                } else {
                    metrics().list_cache_miss.fetch_add(1, Ordering::Relaxed);
                    // Its own flight: joining a plain build already running would hand back answers this
                    // request asked to skip.
                    let key = format!("{cache_key}:fresh");
                    let job =
                        ListJob::new(config, list_key, client, source_presentation.clone(), rid(req)).fresh();
                    let res = match self.shared(key, self.clone().build_task(job, false)).await {
                        SharedBuild::Ready(res) => res,
                        SharedBuild::Busy => return list_build_busy(),
                        SharedBuild::Panicked => return error(StatusCode::INTERNAL_SERVER_ERROR, "internal"),
                    };
                    let mut res = BuildResult::clone(&res);
                    res.timing = format!("fresh;desc=rebuilt, {}", res.timing);
                    let mut resp = self.write_built(start, &res);
                    resp.headers_mut().insert(X_DEN_FRESH, HeaderValue::from_static("rebuilt"));
                    return resp;
                }
            }
        }

        if let Some(hit) = self.deps.cache.get(&cache_key) {
            // The completeness rides WITH the entry. Shortening the header only on the build meant the very
            // next requester — Stremio races and cancels addon requests, so that happens routinely — was told
            // to hold a knowingly-short list for five minutes and a day on stale-if-error, which is the harm
            // the shortening exists to prevent, defeated one branch over.
            let (complete, fresh_until, etag, body) = split_cached(&hit);
            // Past the stale window a complete list is held only as a last resort: rebuild in the foreground, as on
            // a miss, and fall back to it only if no indexer answers.
            if complete
                && fresh_until > 0
                && now_unix() >= fresh_until + stale_window_for(self.deps.list_ttl).as_secs() as i64
            {
                // A useful complete list stays immediately usable throughout its ticket-safe hold. Refresh it
                // behind the response exactly like ordinary SWR; an empty answer still rebuilds in front because
                // stale emptiness is not useful and may hide a newly released title.
                if cached_list_nonempty(body) && SystemTime::now() < unix_time(fresh_until) + self.outage_hold
                {
                    metrics().list_cache_hit.fetch_add(1, Ordering::Relaxed);
                    metrics().list_cache_stale.fetch_add(1, Ordering::Relaxed);
                    self.rebuild_behind(req, list_key);
                    let (mut body, mut etag) = (Cow::Borrowed(body), Cow::Borrowed(etag));
                    if let Some(relabelled) = stale_body(&body, "stale_list") {
                        etag = Cow::Owned(etag_for(&relabelled));
                        body = Cow::Owned(relabelled);
                    }
                    let body = entry_body(&hit, body);
                    let mut resp = cacheable(body, &etag, JSON_TYPE, &self.stale_list_cache);
                    mark_degraded(&mut resp, "stale_list");
                    return with_timing(resp, "cache;desc=stale_list", start);
                }
                metrics().list_cache_miss.fetch_add(1, Ordering::Relaxed);
                return self.last_resort(req, start, list_key, Held { fresh_until, etag, body }).await;
            }
            let mut header = self.list_cache.as_str();
            let mut served = "cache;desc=hit";
            metrics().list_cache_hit.fetch_add(1, Ordering::Relaxed);
            let (mut body, mut etag) = (Cow::Borrowed(body), Cow::Borrowed(etag));
            if !complete {
                header = &self.partial_list_cache;
            } else if fresh_until > 0 && now_unix() >= fresh_until {
                metrics().list_cache_stale.fetch_add(1, Ordering::Relaxed);
                // Stale but complete: answer now from what we have and refresh behind the reply. Only
                // COMPLETE lists get this — serving a knowingly-short one past its own expiry is the harm
                // the branch above exists to prevent, and a longer life is the last thing it should get.
                header = &self.stale_list_cache;
                served = "cache;desc=stale";
                self.rebuild_behind(req, list_key);
                if let Some(relabelled) = stale_body(&body, "") {
                    etag = Cow::Owned(etag_for(&relabelled));
                    body = Cow::Owned(relabelled);
                }
            }
            let body = entry_body(&hit, body);
            return with_timing(cacheable(body, &etag, JSON_TYPE, header), served, start);
        }

        // Miss: decode now (#16 — a warm hit never pays decode/validate).
        metrics().list_cache_miss.fetch_add(1, Ordering::Relaxed);
        let Some(config) = self.open_config(config_blob) else {
            return error(StatusCode::BAD_REQUEST, "bad_config");
        };
        // Only the miss path needs this: a warm hit is keyed on the blob, and nothing builds a list for a
        // scoped blob to hit.
        if let Some(refused) = self.refuse_scoped(req, &config) {
            return refused;
        }

        // Detach the shared build from the request: a client disconnect (Stremio routinely races and cancels
        // addon requests) must not cancel the scrape mid-flight and let an empty list get cached and served
        // to every follower. The build runs on a task of its own, which a dropped request does not abort.
        //
        // An early-answer build is its own flight: a request that waits for every indexer must never be handed a
        // list that went out without one.
        let job = ListJob::new(config, list_key, client, source_presentation.clone(), rid(req));
        let (job, flight) = if req.headers().get(X_DEN_EARLY_ANSWER).is_some_and(|v| v == "1") {
            (job.early(), format!("{cache_key}:early"))
        } else {
            (job, cache_key.clone())
        };
        match self.shared(flight, self.clone().build_task(job, false)).await {
            SharedBuild::Ready(res) => self.write_built(start, &res),
            SharedBuild::Busy => list_build_busy(),
            SharedBuild::Panicked => error(StatusCode::INTERNAL_SERVER_ERROR, "internal"),
        }
    }

    /// The future of one shared build: everything it needs is owned, so it can outlive the request that started it.
    pub(super) async fn build_task(self: Arc<Self>, job: ListJob, debug: bool) -> BuildResult {
        let deadline = Self::deadline_in(self.deps.scrape_timeout + LIST_BUILD_SLACK);
        // Acquired by the detached task, not by callers that merely join its flight. Separate ordinary/fresh
        // flights may overlap: a successful fresh build outranks an overlapping ordinary one in either start
        // order, while later admission orders two builds with the same authority.
        let publication =
            (!debug).then(|| self.deps.runtime.begin_publication("list", &job.cache_key, job.fresh));
        // Stream-list read-through also seeds availability. Give that separate cache key the same admission-time
        // authority as the list: a stale ordinary completion must not overwrite a fresh episode verdict merely
        // because its list publication is fenced later.
        let availability_publication =
            (!debug && job.client.is_none() && !job.allow_cinema_recordings).then(|| {
                let key =
                    format!("{}{}", verdict_prefix(&job.config), crate::availability::verdict_id(&job.sid));
                let publication = self.deps.runtime.begin_publication("availability", &key, job.fresh);
                (key, publication)
            });
        self.build_stream_list(deadline, &job, debug, publication, availability_publication).await
    }

    /// Go `sf.Do`: concurrent callers of one key share one run of the build and its result. The build runs on a task
    /// of its own, so a caller that goes away leaves it running for the others. A panicked build is answered as a
    /// 500, where Go's singleflight re-raises it into the request's recover; admission refusal is a retryable 503.
    pub(super) async fn shared<F>(self: &Arc<Self>, key: String, build: F) -> SharedBuild
    where
        F: Future<Output = BuildResult> + Send + 'static,
    {
        let mut rx = {
            let mut flights = lock(&self.flights);
            match flights.get(&key) {
                Some(rx) => rx.clone(),
                None => {
                    // Admission is intentionally inside the flight-map critical section and after the join
                    // check. Therefore two callers for one key cannot both spend slots, and a refused key is
                    // never visible in the map. Across handlers, all gates point at the same ScoutRuntime.
                    let Some(admission) = self.deps.runtime.try_admit_list_build() else {
                        return SharedBuild::Busy;
                    };
                    let (tx, rx) = watch::channel(None);
                    flights.insert(key.clone(), rx.clone());
                    let done = FlightDone { inner: self.clone(), key };
                    let runtime = self.deps.runtime.clone();
                    tokio::spawn(crate::runtime::scope(runtime, async move {
                        let _admission = admission;
                        let _done = done;
                        let res = build.await;
                        let _ = tx.send(Some(Arc::new(res)));
                    }));
                    rx
                }
            }
        };
        loop {
            if let Some(res) = rx.borrow().clone() {
                return SharedBuild::Ready(res);
            }
            if rx.changed().await.is_err() {
                return rx.borrow().clone().map_or(SharedBuild::Panicked, SharedBuild::Ready);
            }
        }
    }

    /// lastResort answers a request for a complete list that is past its stale window: a foreground build, as on
    /// a miss, unless no indexer answers it — then the held list, marked X-Den-Degraded: stale_list and kept by
    /// the client for a minute. An empty list in an outage reads as "nothing to play"; the last good one plays.
    ///
    /// Only within outageHold of the list's freshness, which keeps every ticket in it alive for a viewing. After
    /// such a build the key cools off for rebuildCooloff, during which the held list is served without scraping.
    pub(super) async fn last_resort(
        self: &Arc<Self>,
        req: &Request<Bytes>,
        start: Instant,
        key: ListKey<'_>,
        held: Held<'_>,
    ) -> Resp {
        let ListKey { config_blob, sid, cache_key, .. } = key;
        let Held { fresh_until, etag, body } = held;
        let Some(config) = self.open_config(config_blob) else {
            return error(StatusCode::BAD_REQUEST, "bad_config");
        };
        if let Some(refused) = self.refuse_scoped(req, &config) {
            return refused;
        }
        let now = Instant::now();
        let usable = SystemTime::now() < unix_time(fresh_until) + self.outage_hold;
        let serve_held = |phases: &str| -> Resp {
            let ago = SystemTime::now().duration_since(unix_time(fresh_until)).unwrap_or_default();
            log_limited(
                "stale-list",
                &format!(
                    "{} {}: no indexer answered; serving the last complete list, {} past its freshness",
                    sid.kind,
                    sid.imdb,
                    go_duration(Duration::from_secs(ago.as_secs()))
                ),
            );
            // The held body says what it was when built; served now, it is stale, and says so. A new body is a new
            // ETag, so a client revalidating the fresh list is not told its copy still stands.
            let (mut held, mut held_etag) = (Cow::Borrowed(body), Cow::Borrowed(etag));
            if let Some(relabelled) = stale_body(body, "stale_list") {
                held_etag = Cow::Owned(etag_for(&relabelled));
                held = Cow::Owned(relabelled);
            }
            let mut resp = cacheable(held.into_owned(), &held_etag, JSON_TYPE, &self.stale_list_cache);
            mark_degraded(&mut resp, "stale_list");
            with_timing(resp, phases, start)
        };
        if usable && lock(&self.rebuilds).in_outage(cache_key, now) {
            return serve_held("cache;desc=stale_list");
        }
        let source_presentation = match parse_source_presentation(req) {
            Ok(request) => request,
            Err(error) => return error.response(),
        };
        let (client, _) = client_playable(req);
        let job = ListJob::new(config, key, client, source_presentation.clone(), rid(req));
        let res = match self.shared(cache_key.to_owned(), self.clone().build_task(job, false)).await {
            SharedBuild::Ready(res) => res,
            SharedBuild::Busy => return list_build_busy(),
            SharedBuild::Panicked => return error(StatusCode::INTERNAL_SERVER_ERROR, "internal"),
        };
        if res.degraded == "indexers" && usable {
            lock(&self.rebuilds).mark_outage(cache_key, now, now + self.deps.runtime.rebuild_cooloff());
            return serve_held(&format!("{}, cache;desc=stale_list", res.timing));
        }
        self.write_built(start, &res)
    }

    /// writeBuilt answers with a list built for this request (or for the build it joined).
    pub(super) fn write_built(&self, start: Instant, res: &BuildResult) -> Resp {
        // A follower of a shared build reports the build it was handed — which is the work its answer cost.
        let (_, _, etag, body) = split_cached(&res.value);
        // A degraded build is deliberately not cached server-side, "so the next request retries instead of
        // serving the blip for the whole TTL" — and then the same body went out with `max-age=300,
        // stale-if-error=86400`, which URLSession's shared cache honours. The guard was defeated one layer
        // down, on the only client that matters: an outage's empty list stuck on the device for five minutes,
        // and up to a day on any later error.
        // An early answer is for the request that asked for it: a client cache keyed on the URL alone would hand it
        // to a later request that waits for every indexer.
        let cache_header = if !res.degraded.is_empty() || res.answered_early {
            NO_STORE
        } else if !res.complete {
            // The SAME lesson one line up, for the partial case: the server held this list for a minute and
            // then told the client to keep it for five, with stale-if-error for a day. A list knowingly
            // missing an indexer's releases must not outlive its short server-side life on the device.
            &self.partial_list_cache
        } else {
            &self.list_cache
        };
        let mut resp = cacheable(body.to_owned(), etag, JSON_TYPE, cache_header);
        // Signal a degraded build so the app can say "sources temporarily unavailable" rather than treating
        // an empty list as "no results" (a total indexer/cache-check outage otherwise looks identical).
        mark_degraded(&mut resp, &res.degraded);
        with_timing(resp, &res.timing, start)
    }

    /// rebuildBehind refreshes an expired list alongside the stale answer, which is written by the caller the
    /// moment this returns.
    ///
    /// Deduped through the same singleflight key the foreground build uses, so a burst of viewers arriving on
    /// an expired title produces one scrape — and a foreground build already in flight absorbs this one rather
    /// than racing it.
    ///
    /// The work runs detached from the request, on a task of its own: the request is over by the time it
    /// matters. The config is decoded on this path rather than on the hit path, because a warm hit must keep
    /// paying nothing for decode/validate — this runs only on the rare stale hit.
    pub(super) fn rebuild_behind(self: &Arc<Self>, req: &Request<Bytes>, key: ListKey<'_>) {
        let ListKey { config_blob, cache_key, .. } = key;
        let budget = self.deps.scrape_timeout + LIST_BUILD_SLACK;
        let now = Instant::now();
        // Booked BEFORE the task exists, and before the config is decoded, so a flood of stale hits costs
        // one map lookup each instead of a task each.
        let (gen, booked) = lock(&self.rebuilds).book_rebuild(cache_key, now, now + budget);
        if !booked {
            return;
        }
        // Until the task exists and owns the release, THIS function owns it — including if something
        // between here and the spawn panics. A slot lost here is lost for the life of the process, reported by
        // nothing; eight of those and no title ever refreshes in the background again.
        let mut release =
            RebuildRelease { inner: self.clone(), key: cache_key.to_owned(), gen, cooloff: None };
        let Some(config) = self.open_config(config_blob) else {
            // It decoded when the entry was built. If it no longer does, or the install has since been revoked,
            // serving stale is all we can do — and a revoked install's play URLs in it are refused anyway.
            return;
        };
        let (client, _) = client_playable(req);
        // The request was validated before the stale hit reached this path. Parsing again only carries the
        // already-accepted presentation parameters into the detached refresh.
        let source_presentation = parse_source_presentation(req).ok().flatten();
        let this = self.clone();
        let job = ListJob::new(config, key, client, source_presentation, rid(req));
        let flight_key = cache_key.to_owned();
        spawn_background(self.deps.runtime.clone(), "stale list rebuild", async move {
            // The booking is released from the guard, so a panic cannot strand the key permanently.
            let build = this.clone().build_task(job, false);
            let res = this.shared(flight_key, build).await;
            // A degraded build caches nothing, so the entry is still stale and the next request would book
            // another rebuild at once. Hold the key until there is some prospect of a different answer.
            if matches!(res, SharedBuild::Ready(ref r) if !r.degraded.is_empty()) {
                release.cooloff = Some(Instant::now() + this.deps.runtime.rebuild_cooloff());
            }
            drop(release);
        });
        // The guard moved into the task; nothing is left to release here.
    }

    // --- building a list --------------------------------------------------------------------------------

    /// buildStreamList scrapes → cache-checks → ranks → serializes, caches the framed entry (see joinCached).
    ///
    /// `debug` is false on every normal request. When it is set, the accounting rides along in the response body and
    /// the result is NOT cached — a debug build is a diagnostic, not an entry other viewers should be served.
    pub(super) async fn build_stream_list(
        self: &Arc<Self>,
        deadline: TokioInstant,
        job: &ListJob,
        debug: bool,
        publication: Option<crate::publication::Publication>,
        availability_publication: Option<(String, crate::publication::Publication)>,
    ) -> BuildResult {
        let mut dbg = debug.then(RankDebug::default);
        let opts = RankOpts {
            client: job.client.as_ref(),
            check_cache: true,
            rid: &job.rid,
            audio: &[],
            fresh: job.fresh,
            // A debug build is a diagnostic of the whole scrape.
            answer_early: job.early && !debug,
            allow_cinema_recordings: job.allow_cinema_recordings,
        };
        let list = self.rank_list(deadline, &job.config, &job.sid, dbg.as_mut(), opts).await;
        // A movie or resolved episode list answers the availability route's exact question too, so a title someone
        // opened needs no check of its own there. Not from a degraded build, which knows nothing either way, nor a
        // debug one, nor one ranked for a browser, whose cap may have kept different releases. Its own publication
        // fence keeps an overlapping stale ordinary list from replacing a fresh verdict.
        if list.degraded.is_empty() {
            if let Some((key, publication)) = availability_publication {
                publication.publish(|| self.record_list_verdict(&key, &list));
            }
        }
        self.finish_stream_list(job, dbg, list, publication).await
    }

    /// rankList scrapes, cache-checks and ranks — for client, when a browser reported what it plays. Nothing here
    /// changes anything on the debrid: the cache check is a read. Both answers are cached on their own (each
    /// indexer's in scrapeAllCached, each held release in the stores), so ranking the same title another way asks
    /// nobody again.
    pub(crate) async fn rank_list(
        self: &Arc<Self>,
        deadline: TokioInstant,
        config: &Config,
        sid: &StreamId,
        dbg: Option<&mut RankDebug>,
        opts: RankOpts<'_>,
    ) -> RankedList {
        let RankOpts { client, check_cache, rid, audio, fresh, answer_early, allow_cinema_recordings } = opts;
        let q = ScrapeQuery {
            kind: sid.kind.clone(),
            imdb: sid.imdb.clone(),
            season: sid.season,
            episode: sid.episode,
            has_ep: sid.has_ep,
            rid: rid.to_owned(),
            fresh,
        };
        let mut phase = Instant::now();
        let scrapers: Vec<Arc<dyn Scraper>> =
            (self.deps.make_scrapers)(config).into_iter().map(Arc::from).collect();
        // The title's own facts depend only on its id, so they are read while the indexers answer rather than after
        // them. The lookup keeps the build's deadline, and a failed one still means no year/title filter.
        let meta_lookup = async {
            let meta = self.deps.meta.as_ref()?;
            match timeout_at(deadline, meta.lookup(&sid.kind, &sid.imdb)).await {
                Ok((m, true)) => Some(m),
                _ => None,
            }
        };
        let (scraped, meta) = tokio::join!(
            scrape_covered_until(
                &scrapers,
                &q,
                self.deps.scrape_timeout,
                deadline,
                Some(self.deps.cache.clone()),
                self.deps.list_ttl,
                answer_early.then_some(LATE_GRACE),
            ),
            meta_lookup
        );
        let late = scraped.late;
        let answered_early = late.is_some();
        let (mut seeds, scrape_ok, scrape_complete) = (scraped.seeds, scraped.any_ok, scraped.complete);
        // Restored before the claim, which drops a restored torrent no configured resolver can play.
        let restored = crate::continuity::restore(&*self.deps.cache, config, sid, &mut seeds);
        if restored > 0 {
            log_limited(
                "continuity-restored",
                &format!(
                    "series {} S{}E{}: restored {restored} proven release(s)",
                    sid.imdb, sid.season, sid.episode
                ),
            );
        }
        let mut seeds = crate::resolver::claim(config, seeds);
        let mut sources = scraped.sources;
        sources.extend(quarantined_reports(config));
        let cov = Coverage { complete: scrape_complete, sources };
        metrics().coverage(&cov.sources);
        // A source the list went out without is still answering, not missing: it does not count towards /health's
        // "coverage partial", which is about sources that fail.
        let late_ids: &[String] = late.as_ref().map_or(&[], |l| &l.ids);
        let sources_missed = cov.sources.iter().any(|r| {
            r.outcome != OUTCOME_ANSWERED && !excused_from_quorum(&r.outcome) && !late_ids.contains(&r.id)
        });
        let mut timing = den_http::timing("scrape", phase.elapsed());

        // The accounting object the rank decision line reads. When the request asked for ?debug=1 it is the SAME
        // object, so ?debug=1's accounting is unchanged; otherwise this is the only place the rank decision line
        // gets its drop reasons and picks from, and nothing is serialised to a client.
        let has_dbg = dbg.is_some();
        let mut own_dbg = RankDebug::default();
        let log_dbg: &mut RankDebug = match dbg {
            Some(d) => d,
            None => &mut own_dbg,
        };
        // Recorded HERE, before anything trims it. Taken after the two filters below instead, the count read
        // as "this is all the indexers had" while both of them had already removed releases that appear in no
        // drop tally either — on an RD-only install that is most of the list, which is exactly the confusion
        // this route exists to end.
        if has_dbg {
            log_dbg.deduped = seeds.len() as i64;
        }

        // Cap the seed set before the cache-check fan-out: a misbehaving/hostile indexer returning thousands
        // of tiny stream objects would otherwise mean hundreds of concurrent outbound debrid requests. The
        // cap is well above any real title's stream count, so it rarely bites — but when it does it now keeps
        // the most promising releases rather than the first ones the scrape happened to return.
        if seeds.len() > MAX_SEEDS {
            log_limited(
                "seed-cap",
                &format!(
                    "{} {}: {} seeds capped to {} (best-scored kept)",
                    sid.kind,
                    sid.imdb,
                    seeds.len(),
                    MAX_SEEDS
                ),
            );
            if has_dbg {
                *log_dbg.dropped_by.entry("seedCap".to_owned()).or_insert(0) +=
                    (seeds.len() - MAX_SEEDS) as i64;
            }
            seeds = cap_seeds(&seeds, MAX_SEEDS as i64);
        }

        let mut truth = CacheTruth { holders: HashMap::new(), known: HashMap::new(), complete: true };
        let mut truth_ok = true;
        if check_cache {
            let pool = StorePool { stores: (self.deps.make_stores)(config) };
            // Only torrents are asked about: a direct link was marked ready when it was claimed.
            let hashes: Vec<String> = seeds
                .iter()
                .filter(|s| s.locator.direct().is_none())
                .map(|s| s.locator.dedupe_key().to_owned())
                .collect();
            phase = Instant::now();
            let unasked =
                || (CacheTruth { holders: HashMap::new(), known: HashMap::new(), complete: false }, false);
            // TorBox known down: the list is served at once as "could not check" (degraded `cache-check`), which is
            // exactly what waiting out the clock would have produced. Not asked with nothing to check: the gate hands
            // out TorBox's one recovery probe per window, and a build with no releases would spend it asking nobody.
            (truth, truth_ok) = if !hashes.is_empty() && self.debrid_down(&pool).is_some() {
                unasked()
            } else if hashes.is_empty() && config.debrid.is_empty() {
                // No account, so no torrent was claimed and there is nobody to ask: the list is fully known.
                (CacheTruth { holders: HashMap::new(), known: HashMap::new(), complete: true }, true)
            } else {
                match timeout_at(deadline, pool.cache_check(&hashes)).await {
                    Ok(answer) => answer,
                    // The build's own clock ran out: every store would have failed, so nobody could be asked.
                    Err(_) => unasked(),
                }
            };
            // A list with releases is what a play is chosen from, and the read the first play of a release would
            // wait on (TorBox's account listing, seconds on a large account) can run while the viewer chooses. In
            // the background, so the list does not wait for it, and only once the debrid has answered the cache
            // check: a debrid that is failing it is not given a larger read on top.
            if truth_ok && !hashes.is_empty() {
                pool.warm_for_play();
            }
            timing.push_str(", ");
            timing.push_str(&den_http::timing("cache-check", phase.elapsed()));
            for s in seeds.iter_mut() {
                let SourceLocator::InfoHash { hash, .. } = &s.locator else { continue };
                let hash = hash.clone();
                s.cached = truth.cached(&hash);
                // Whether that false means "not held" or "nobody could ask" is decided here, once, and carried —
                // rather than being re-guessed by every consumer from a header they may not have. Per HASH, not
                // per request: the checks are batched, so one failed batch leaves 100 releases unknown while the
                // rest of the list is perfectly well known. Stamping the request-wide `truthOK` on all of them
                // asserted the answer for exactly the hashes nobody had an answer for.
                s.cache_known = truth.known(&hash);
                // A cache read per store (a remembered torrent id), never a request.
                let target = ResolveTarget { info_hash: hash, ..Default::default() };
                s.held = !pool.holding_services(&target).is_empty();
            }
        }
        // A degraded upstream (every indexer failed, or every cache-truth store's check failed) yields a
        // misleading empty/partial list; return it for this request but don't cache it, so the next request
        // retries instead of serving the blip for the whole TTL.
        // Track consecutive total-scrape failures for /health (reset on any successful scrape). The log marks
        // the moment /health changes its answer, once each way, rather than every build that failed: the
        // crossing is exactly one Add landing on the threshold, and the recovery the one Swap that finds the
        // count at or past it.
        let runtime = &self.deps.runtime;
        if scrape_ok {
            if runtime.scrape_fails.swap(0, Ordering::Relaxed) >= SCRAPE_FAIL_THRESHOLD {
                emit("health: degraded → ok, an indexer answered again");
            }
        } else if runtime.scrape_fails.fetch_add(1, Ordering::Relaxed) + 1 == SCRAPE_FAIL_THRESHOLD {
            emit(&format!("health: ok → degraded (indexers): {INDEXERS_DOWN_DETAIL}"));
        }
        if !sources_missed {
            if runtime.partial_builds.swap(0, Ordering::Relaxed) >= SCRAPE_FAIL_THRESHOLD {
                emit("health: coverage partial → complete, every source answered again");
            }
        } else if runtime.partial_builds.fetch_add(1, Ordering::Relaxed) + 1 == SCRAPE_FAIL_THRESHOLD {
            emit(&format!("health: coverage complete → partial: {SOURCES_MISSING_DETAIL}"));
        }

        // TOTAL failure and PARTIAL failure are different states and drive different decisions, so they get
        // different variables. Folding them into one turned off the cached-only filter for the whole request
        // on any partial failure — which handed a viewer who asked for "only what plays now" releases the
        // store had definitively said it does not hold. The coarse gate silently won over the per-hash filter
        // that was added in the same commit to make exactly this case work.
        //
        // A cache-truth store being entirely OUT is an outage too, even when the others answer normally:
        // their replies cannot rule anything out on its behalf. Treating that as an ordinary answer let a
        // cachedOnly request return an empty list, with no degraded header, cached for the full TTL.
        let truth_out = check_cache && has_cache_truth(config) && (!truth_ok || !truth.complete());
        // audit #4: with no cache-truth store (RD-only), the cached-only filter would drop everything. Also
        // skip it when the cache-truth stores are unreachable ENTIRELY (don't drop everything on a blip). A
        // partial failure keeps the filter on — the per-hash CacheKnown check inside it drops only what is
        // known not to be held, and keeps what nobody could ask about.
        let eff_cached_only = check_cache && config.cached_only && has_cache_truth(config) && !truth_out;
        // RD-only: drop releases RD blocks by filename (they'd 404 at resolve).
        if rd_only(config) {
            let before = seeds.len();
            seeds.retain(|s| s.locator.direct().is_some() || !real_debrid_blocked(&s.title));
            // The biggest dropper on an RD-only install by far — realDebridBlocked matches web-dl, webrip,
            // bdrip, hdrip and dvdrip as substrings, which is most of what indexers return. Attributed, or
            // ?debug=1 reports a list that shrank for no stated reason.
            if has_dbg && before > seeds.len() {
                *log_dbg.dropped_by.entry("realDebridBlocked".to_owned()).or_insert(0) +=
                    (before - seeds.len()) as i64;
            }
        }

        // Expected title, plus a release year for movies → drop torrents mistagged with another title's id.
        // A series' title and run only sink a release naming another show (cinemeta.go says why it never drops).
        // Best-effort: a lookup failure just means no year/title filter.
        let mut expected_year: Option<i64> = None;
        let mut expected_title_tokens = HashSet::new();
        let mut show_tokens = HashSet::new();
        let mut show_run = None;
        let mut languages = HashSet::new();
        if let Some(m) = meta {
            languages = m.original_languages();
            if sid.kind == "series" {
                if !m.title.is_empty() {
                    show_tokens = title_tokens(&m.title);
                }
                if m.year != 0 {
                    show_run = Some((m.year, (m.end_year != 0).then_some(m.end_year)));
                }
            } else {
                if m.year != 0 {
                    expected_year = Some(m.year);
                }
                if !m.title.is_empty() {
                    expected_title_tokens = title_tokens(&m.title);
                }
            }
        }
        // The viewer's preferred audio widens what is not a dub, but only beside a known original: on its own it
        // would sink an Italian film's own ITA releases for an English-speaking viewer.
        if !languages.is_empty() {
            languages.extend(
                audio.iter().map(|l| crate::probe::clean_lang(l.as_bytes())).filter(|l| !l.is_empty()),
            );
        }

        // Probe facts are ranking inputs, not decorations. Hydrate every locally-known fact before the
        // client compatibility cost is computed; the old order ranked first and discovered the fact only
        // afterward, so a warm probe could not affect the list it was attached to.
        self.hydrate_probe_facts(&mut seeds, Some(sid));
        let episode = sid.has_ep.then_some([sid.season, sid.episode]);
        // Cinemeta can give a foreign film its US release year; the releases' own year then corrects it.
        let agreed_year = expected_year.and_then(|y| releases_agreed_year(&seeds, y, &expected_title_tokens));
        let candidates = seeds.len() as i64;
        let filters = RankFilters {
            exclude_cam: config.filters.exclude_cam,
            allow_cinema_recordings: false,
            resolutions: config.filters.resolutions.clone(),
            prefer_resolution: config.filters.prefer_resolution.clone(),
            hdr_only: config.filters.hdr_only,
            min_seeders: config.filters.min_seeders,
            max_size_gb: config.filters.max_size_gb,
            exclude_regex: config.filters.exclude_regex.clone(),
            cached_only: eff_cached_only,
            result_cap: config.result_cap,
            expected_year,
            agreed_year,
            expected_title_tokens,
            episode,
            show_tokens,
            show_run,
            client: client.cloned(),
            languages,
        };
        // A release TorBox holds cached but this account does not is never probed or resolved, so the only way to
        // learn an episode's own size from a pack is to ask the cache check for the pack's files. Only the top
        // releases still on an unconfirmed size are asked, in one call, and every answer is remembered.
        self.learn_cached_pack_files(config, &seeds, Some(sid), &filters).await;
        // A store's own file list, cached from an earlier resolve attempt or just learned above, corrects a
        // pack-sized episode for free — and does not depend on the probe fan-out's own resolve succeeding (see
        // hydrateKnownSizes).
        let known_sizes = self.hydrate_known_sizes(config, &mut seeds, Some(sid));
        // Whatever neither pass above corrected keeps the indexer's number only where the title itself backs
        // it as this episode's; otherwise it becomes a labelled pack rather than a wrong plain size.
        hydrate_pack_only_sizes(&mut seeds, Some(sid), &known_sizes);
        let rank_start = Instant::now();
        let seed_count = seeds.len();
        let size_recovery = size_recovery_candidates(&seeds, &known_sizes, &filters);
        let late_check = late.map(|late| (late, filters.clone()));
        let cinema_before: i64 = ["cam", "telesync", "telecine"]
            .iter()
            .map(|key| log_dbg.dropped_by.get(*key).copied().unwrap_or_default())
            .sum();
        let pre_rank_dbg = log_dbg.clone();
        let strict_ranked = rank_streams_debug(&seeds, filters.clone(), Some(&mut *log_dbg));
        let cinema_after: i64 = ["cam", "telesync", "telecine"]
            .iter()
            .map(|key| log_dbg.dropped_by.get(*key).copied().unwrap_or_default())
            .sum();
        let cinema_only = strict_ranked.is_empty()
            && candidates > 0
            && cinema_after.saturating_sub(cinema_before) == candidates;
        let ranked = if allow_cinema_recordings && cinema_only {
            let mut recovery_filters = filters;
            recovery_filters.allow_cinema_recordings = true;
            // The strict pass above exists only as the safety gate. Re-account the list that is actually served.
            // Non-debug requests still use this accounting for the decision log.
            let mut recovery_dbg = pre_rank_dbg;
            let ranked = rank_streams_debug(&seeds, recovery_filters, Some(&mut recovery_dbg));
            *log_dbg = recovery_dbg;
            ranked
        } else {
            strict_ranked
        };
        log_rank_decision(sid, candidates, &ranked, log_dbg, rank_start.elapsed(), rid);
        if let Some((late, filters)) = late_check {
            let top = ranked.first().map(|s| s.locator.dedupe_key().to_owned());
            self.judge_late_answers(config, sid, rid, late, seeds, filters, top);
        }

        // Degraded is judged on what is actually SERVED, not on what was scraped.
        //
        // A partial cache-check failure is only a problem if it touched a release the viewer will see. Counted
        // over all 500 seeds instead, a failed batch covering releases that every filter would have dropped
        // still marked the response degraded — which means not cached, which means the next /stream re-runs
        // the whole eight-second scrape. That is a user-visible cost paid for a fact about nothing.
        let unchecked = if check_cache && has_cache_truth(config) {
            ranked.iter().filter(|s| !s.cache_known).count()
        } else {
            0
        };
        let degraded_reason = if !scrape_ok {
            "indexers"
        } else if truth_out || unchecked > 0 {
            "cache-check"
        } else {
            ""
        };
        if unchecked > 0 {
            log_limited(
                "cache-check-partial",
                &format!(
                    "{} {}: {} of {} served releases could not be cache-checked",
                    sid.kind,
                    sid.imdb,
                    unchecked,
                    ranked.len()
                ),
            );
        }

        // Where a list is lost. An empty answer has half a dozen possible authors — no indexer had it, a
        // filter removed everything, the cache-only gate dropped an uncached set — and they are
        // indistinguishable in the reply. This is the line that separates them, and the one that ended the
        // guessing about an episode torrentio was serving 50 results for.
        //
        // EMPTY only. The condition used to also fire on `len(ranked) < len(seeds)`, which is true whenever
        // the result cap trims — twenty of them, by default, on any popular title — so a line written for
        // the case worth investigating printed on very nearly every request and buried itself. "Some were
        // dropped" is now a counter on /metrics and an exact answer on ?debug=1; this stays for the one
        // outcome that is genuinely worth a line in the log.
        if ranked.is_empty() {
            let year = expected_year.map_or_else(|| "<nil>".to_owned(), |y| y.to_string());
            log_limited(
                "empty-list",
                &format!(
                    "{} {}: scraped {} → ranked {} (cachedOnly={} year={} filters: res={:?} minSeed={} maxGB={} cam={} hdr={})",
                    sid.kind,
                    sid.imdb,
                    seed_count,
                    ranked.len(),
                    eff_cached_only,
                    year,
                    config.filters.resolutions,
                    config.filters.min_seeders.unwrap_or(0),
                    config.filters.max_size_gb.map_or_else(|| "<nil>".to_owned(), |n| n.to_string()),
                    config.filters.exclude_cam,
                    config.filters.hdr_only
                ),
            );
        }
        RankedList {
            ranked,
            truth,
            client: client.cloned(),
            degraded: degraded_reason.to_owned(),
            complete: scrape_complete,
            coverage: cov,
            timing,
            answered_early,
            size_recovery,
            unavailability_reason: (cinema_only && !allow_cinema_recordings)
                .then_some("only_cinema_recordings"),
        }
    }

    /// Once the sources a list went out without have answered, says whether waiting for them would have changed
    /// the release the list led with: their new releases are cache-checked (a read, as the list's own check is),
    /// ranked with the list's own filters beside what it had, and the two leaders compared. One line per such
    /// list, `event=scrape outcome=late … new=<n> top_changed=<bool>`, so the cost of answering early is counted
    /// rather than assumed.
    #[allow(clippy::too_many_arguments)]
    fn judge_late_answers(
        self: &Arc<Self>,
        config: &Config,
        sid: &StreamId,
        rid: &str,
        late: LateAnswers,
        seeds: Vec<RawStream>,
        filters: RankFilters,
        served_top: Option<String>,
    ) {
        let Some(admission) = self.deps.runtime.try_admit_late_diagnostic() else {
            log_limited(
                "late-diagnostic-cap",
                &format!(
                    "{} {}: late-source diagnostic skipped; {} task ceiling reached",
                    sid.kind,
                    sid.imdb,
                    crate::runtime::MAX_CONCURRENT_LATE_DIAGNOSTICS
                ),
            );
            return;
        };
        let (this, config, sid, rid) = (self.clone(), config.clone(), sid.clone(), rid.to_owned());
        spawn_background(self.deps.runtime.clone(), "late indexer check", async move {
            let _admission = admission;
            let LateAnswers { ids, waited, answers } = late;
            let Ok(answers) = answers.await else { return };

            let answered: Vec<String> = answers
                .iter()
                .map(|a| {
                    let state = if a.streams.is_some() { "answered" } else { "failed" };
                    format!("{}:{state}:{}ms", a.id, a.latency_ms)
                })
                .collect();
            let longest = answers.iter().map(|a| a.latency_ms).max().unwrap_or(0);

            // Move the upstream answers into one compact candidate set: cloning every late title/hash used to
            // retain a second unbounded copy beside `answers`. `order` is the exact old first-seen order, used
            // both for duplicate ownership and the foreground cap's stable final tie.
            struct Candidate {
                order: usize,
                late: bool,
                stream: RawStream,
            }
            let mut candidates = Vec::with_capacity(seeds.len());
            for (order, stream) in seeds.into_iter().enumerate() {
                candidates.push(Candidate { order, late: false, stream });
            }
            let mut order = candidates.len();
            for answer in answers {
                if let Some(streams) = answer.streams {
                    for stream in crate::resolver::claim(&config, streams) {
                        candidates.push(Candidate { order, late: true, stream });
                        order += 1;
                    }
                }
            }

            // The old path kept the first appearance of a hash. Sorting by hash then original order makes that
            // rule deterministic without retaining an unbounded second hash set; the following quality sort
            // restores the exact cap order used by the foreground path.
            candidates.sort_by(|a, b| {
                a.stream.locator.dedupe_key().cmp(b.stream.locator.dedupe_key()).then(a.order.cmp(&b.order))
            });
            candidates.dedup_by(|a, b| a.stream.locator.dedupe_key() == b.stream.locator.dedupe_key());
            let new = candidates.iter().filter(|candidate| candidate.late).count();
            let before_cap = candidates.len();
            candidates.sort_by(|a, b| seed_cap_order(&a.stream, &b.stream).then(a.order.cmp(&b.order)));
            candidates.truncate(MAX_SEEDS);
            let retained = candidates.len();
            let truncated = before_cap - retained;
            let late_retained = candidates.iter().filter(|candidate| candidate.late).count();
            let metric = metrics();
            metric.late_diagnostic_retained.fetch_add(retained as i64, Ordering::Relaxed);
            metric.late_diagnostic_dropped.fetch_add(truncated as i64, Ordering::Relaxed);
            metric.late_diagnostic_cache_checked.fetch_add(late_retained as i64, Ordering::Relaxed);

            // A late direct link was marked ready when it was claimed; only late torrents are asked about.
            let late_torrent =
                |candidate: &&mut Candidate| candidate.late && candidate.stream.locator.direct().is_none();
            if late_retained > 0 {
                let pool = StorePool { stores: (this.deps.make_stores)(&config) };
                let hashes: Vec<String> = candidates
                    .iter_mut()
                    .filter(late_torrent)
                    .map(|candidate| candidate.stream.locator.dedupe_key().to_owned())
                    .collect();
                if let Ok((truth, _)) = timeout(this.status_budget(), pool.cache_check(&hashes)).await {
                    for candidate in candidates.iter_mut().filter(late_torrent) {
                        candidate.stream.cached = truth.cached(candidate.stream.locator.dedupe_key());
                        candidate.stream.cache_known = truth.known(candidate.stream.locator.dedupe_key());
                    }
                }
                for candidate in candidates.iter_mut().filter(late_torrent) {
                    let info_hash = candidate.stream.locator.dedupe_key().to_owned();
                    let target = ResolveTarget { info_hash, ..Default::default() };
                    candidate.stream.held = !pool.holding_services(&target).is_empty();
                }
            }
            let seeds: Vec<RawStream> = candidates.into_iter().map(|candidate| candidate.stream).collect();
            let top =
                rank_streams_debug(&seeds, filters, None).first().map(|s| s.locator.dedupe_key().to_owned());
            let changed = new > 0 && top != served_top;
            let identity = title_identity(&sid.imdb, sid.has_ep, sid.season, sid.episode);
            let mut line = decision_line(
                "scrape",
                "late",
                &format!("answered after the list went out at {}ms", waited.as_millis()),
                &ids.join(","),
                Duration::from_millis(u64::try_from(longest).unwrap_or(0)),
                &rid,
                (&title_class(&sid.kind), &identity),
            );
            line.push_str(&format!(
                " sources={} new={new} top_changed={changed} retained={retained} \
                 late_retained={late_retained} truncated={truncated} cache_checked={late_retained}",
                answered.join(",")
            ));
            emit(&line);
        });
    }

    /// finishStreamList probes the top of a ranked list, serialises it and caches it — the half of a build only a
    /// stream list needs.
    pub(super) async fn finish_stream_list(
        self: &Arc<Self>,
        job: &ListJob,
        dbg: Option<RankDebug>,
        list: RankedList,
        publication: Option<crate::publication::Publication>,
    ) -> BuildResult {
        let ListJob { config, config_blob, sid, origin, cache_key, source_presentation, .. } = job;
        let RankedList {
            ranked,
            truth,
            client,
            degraded: degraded_reason,
            complete: scrape_complete,
            coverage,
            mut timing,
            answered_early,
            size_recovery,
            unavailability_reason,
        } = list;
        let degraded = !degraded_reason.is_empty();

        let play_url = self.play_urls(config, config_blob, origin);
        let content_ref = content_ref(self.deps.seal_keyring.as_deref(), config_blob, sid);
        let out: Vec<StreamOut> = ranked
            .iter()
            .map(|s| {
                to_stremio_stream(
                    s,
                    sid,
                    config_blob,
                    &truth,
                    source_presentation.as_ref(),
                    &content_ref,
                    &*play_url,
                )
            })
            .collect();
        // A list missing one indexer's releases is worth serving and worth caching — just not for as long
        // as a complete one. Refusing to cache it at all put the full scrape and a fresh debrid fan-out on
        // every single request whenever one upstream was flaky, which is a worse answer than the slightly
        // short list it was protecting against.
        let mut ttl = self.deps.list_ttl;
        if !scrape_complete {
            // Capped by the configured freshness for the same reason the header is: a knowingly-short list
            // must not outlive a complete one, which the flat 60s did whenever the TTL was set below it.
            ttl = PARTIAL_LIST_TTL.min(self.deps.list_ttl);
        }
        // The entry outlives its freshness so the hit path can answer from it while a rebuild runs, and fall back
        // to it through an indexer outage (lastResort) — but only when it is COMPLETE. A partial list expires
        // exactly when it says it does: it is already knowingly short, and the one thing it must not get is a
        // longer life.
        let now = SystemTime::now();
        let mut fresh_until = 0;
        let mut hold = ttl;
        if scrape_complete {
            fresh_until = (now + ttl).duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64);
            hold = ttl + stale_window_for(ttl).max(self.outage_hold);
        }
        // Nor a list that went out without a late source: it answers the request that asked for it, and every
        // other request (one that judges a list complete included) is served a list that waited for all of them.
        let cached = !degraded && dbg.is_none() && !answered_early;
        let whole_seconds = |t: SystemTime| {
            UNIX_EPOCH + Duration::from_secs(t.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs()))
        };
        let env = AnswerEnvelope {
            v: ANSWER_ENVELOPE_VERSION,
            answer_kind: decide_answer_kind(out.len() as i64, scrape_complete, &degraded_reason).to_owned(),
            degraded: degraded_reason.clone(),
            unavailability_reason: unavailability_reason.map(str::to_owned),
            generated_at: Some(whole_seconds(now)),
            expires_at: cached.then(|| whole_seconds(now + ttl)),
            coverage,
        };
        let body = to_json(&StreamsResponse {
            streams: out,
            source_presentation: source_presentation_advertisement(source_presentation.as_ref()),
            debug: dbg,
            den: env,
        });
        let etag = etag_for(&body);
        let value = join_cached(scrape_complete, fresh_until, &etag, &body);
        if degraded {
            metrics().build_degraded.fetch_add(1, Ordering::Relaxed);
        } else if !scrape_complete {
            metrics().build_partial.fetch_add(1, Ordering::Relaxed);
        } else {
            metrics().build_ok.fetch_add(1, Ordering::Relaxed);
        }
        // A debug build carries accounting in its body and must not become the entry every other viewer is
        // served — nor displace a good one.
        if cached {
            if !scrape_complete {
                log_limited(
                    "partial-list",
                    &format!(
                        "{} {}: an indexer did not answer; caching this list for {} only",
                        sid.kind,
                        sid.imdb,
                        go_duration(ttl)
                    ),
                );
            }
            if let Some(publication) = publication {
                publication.publish(|| self.deps.cache.put(cache_key, &value, hold));
            }
        }
        // Ask the top few releases what they actually contain, after ranking, so the probe follows the order the
        // viewer will see. A release the size budget dropped on an unconfirmed size is asked too; if its own file
        // fits, the list just cached is marked stale so its refresh includes it. After the cache write, so that
        // mark is ordered after this list's publication.
        let recovery = SizeRecovery {
            max_bytes: config.filters.max_size_gb.unwrap_or(0).wrapping_mul(GIB),
            list: (cached && scrape_complete).then(|| (cache_key.clone(), now + hold)),
        };
        let recovery = Some((size_recovery.as_slice(), recovery));
        let phase = Instant::now();
        if self.probe_top_for_client(config, &ranked, Some(sid), &truth, client.as_ref(), recovery) {
            timing.push_str(", ");
            timing.push_str(&den_http::timing("probe", phase.elapsed()));
        }
        BuildResult { value, degraded: degraded_reason, complete: scrape_complete, timing, answered_early }
    }

    /// playURLs is how one stream list names its play URLs: a ticket per release while tickets are on, all
    /// expiring together, else the legacy config segment plus token.
    ///
    /// Only a list build calls this, and a scoped config is refused before any list is built, so the read-only
    /// config a browser holds never mints a ticket.
    pub(super) fn play_urls(
        self: &Arc<Self>,
        config: &Config,
        config_blob: &str,
        origin: &str,
    ) -> Box<dyn Fn(&PlayTarget) -> String + Send> {
        let origin = origin.to_owned();
        let Some(_) = &self.tickets else {
            // Keyless, the config rides in the clear in every play URL, so a direct link has nothing a ticket would
            // hide and is handed out as the source served it; a legacy token names only a torrent.
            let blob = config_blob.to_owned();
            return Box::new(move |t| match t.locator.direct() {
                Some(url) => url.to_owned(),
                None => format!("{origin}/{blob}/play/{}", encode_play_token(t)),
            });
        };
        let exp = SystemTime::now() + self.deps.play_ticket_ttl;
        let (this, config) = (self.clone(), config.clone());
        Box::new(move |t| match &this.tickets {
            Some(tickets) => format!("{origin}/{TICKET_ROUTE}/{}", tickets.mint(&config, t, exp)),
            None => String::new(),
        })
    }
}

#[cfg(test)]
mod managed_audio_tests {
    use super::*;
    use crate::probe::Probe;

    fn stream(title: &str, audio: &[&str], untagged_audio: i32) -> RawStream {
        RawStream {
            title: title.to_owned(),
            probe: (!audio.is_empty() || untagged_audio > 0).then(|| Probe {
                audio: audio.iter().map(|language| (*language).to_owned()).collect(),
                untagged_audio,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn list(ranked: Vec<RawStream>) -> RankedList {
        RankedList {
            ranked,
            truth: Default::default(),
            client: None,
            degraded: String::new(),
            complete: true,
            coverage: Coverage { complete: true, sources: vec![] },
            timing: String::new(),
            answered_early: false,
            size_recovery: vec![],
            unavailability_reason: None,
        }
    }

    #[test]
    fn automatic_managed_playback_prefers_known_wanted_audio_and_sinks_known_mismatches() {
        let wanted = vec!["en-US".to_owned(), "sv".to_owned()];
        let list = list(vec![
            stream("known Russian", &["ru"], 0),
            stream("ordinary unknown", &[], 0),
            stream("known English", &["ru", "eng"], 0),
            stream("Unknown.RGzsRutracker.mkv", &[], 0),
        ]);
        let request = ManagedHlsRequest { audio: wanted, ..Default::default() };

        let sid = parse_stream_id("movie", "tt1.json").unwrap();
        let candidates = managed_candidates(&list, &request, "config", &sid).expect("candidates");
        assert_eq!(
            candidates.iter().map(|stream| stream.title.as_str()).collect::<Vec<_>>(),
            ["known English", "ordinary unknown", "Unknown.RGzsRutracker.mkv", "known Russian"]
        );
    }

    #[test]
    fn explicit_release_is_never_replaced_for_its_language() {
        let list = list(vec![stream("Russian choice", &["ru"], 0), stream("English", &["en"], 0)]);
        let request = ManagedHlsRequest {
            audio: vec!["en".to_owned()],
            filename: Some("Russian choice".to_owned()),
            ..Default::default()
        };

        let sid = parse_stream_id("movie", "tt1.json").unwrap();
        let candidates = managed_candidates(&list, &request, "config", &sid).expect("explicit candidate");
        assert_eq!(
            candidates.iter().map(|stream| stream.title.as_str()).collect::<Vec<_>>(),
            ["Russian choice"]
        );
    }

    #[test]
    fn audio_track_uses_preference_order_only_when_probe_indices_are_exact() {
        let track = |stream: &RawStream, wanted: &[&str], selected| {
            let wanted: Vec<String> = wanted.iter().map(|language| (*language).to_owned()).collect();
            managed_audio_choice(stream, &wanted, selected).0
        };
        let english_second = stream("release", &["ru", "eng", "sv"], 0);
        assert_eq!(track(&english_second, &["en-GB", "sv"], None), Some(1));
        assert_eq!(track(&english_second, &["en"], Some(2)), Some(2));

        let shifted = stream("release", &["ru", "en"], 1);
        assert_eq!(track(&shifted, &["en"], None), None);
    }

    fn ordered(order: &[&str]) -> RawStream {
        let mut stream = stream("release", &[], 0);
        let audio_order: Vec<String> = order.iter().map(|language| (*language).to_owned()).collect();
        let mut audio: Vec<String> = Vec::new();
        for language in order.iter().filter(|language| !language.is_empty()) {
            if !audio.iter().any(|seen| seen == language) {
                audio.push((*language).to_owned());
            }
        }
        stream.probe = Some(Probe {
            untagged_audio: order.iter().filter(|language| language.is_empty()).count() as i32,
            audio,
            audio_order,
            ..Default::default()
        });
        stream
    }

    // The Show S02E12 release: Russian first, English second. An untagged track, or a repeated language, made
    // the probe's de-duplicated set a wrong list of indices, and the choice fell back to TorBox's track 0 (Russian).
    #[test]
    fn a_wanted_language_is_found_by_track_position_despite_untagged_or_repeated_tracks() {
        let wanted = ["en".to_owned()];
        let untagged = ordered(&["ru", "", "en"]);
        assert_eq!(managed_audio_choice(&untagged, &wanted, None), (Some(2), "preferred language"));
        let repeated = ordered(&["ru", "ru", "en"]);
        assert_eq!(managed_audio_choice(&repeated, &wanted, None), (Some(2), "preferred language"));
        let plain = ordered(&["ru", "en"]);
        assert_eq!(managed_audio_choice(&plain, &wanted, None), (Some(1), "preferred language"));
        assert_eq!(managed_audio_choice(&plain, &wanted, Some(0)), (Some(0), "explicit track"));
        let tagged = ordered(&["ru", "it"]);
        assert_eq!(managed_audio_choice(&tagged, &wanted, None).0, None, "TorBox's default track plays");
    }

    // den-hearth#286: Italian tagged first, the English track untagged. With nothing tagged English, the untagged track
    // plays rather than TorBox's track 0.
    #[test]
    fn an_untagged_track_beats_one_tagged_with_an_unwanted_language() {
        let wanted = ["en".to_owned()];
        let release = ordered(&["it", ""]);
        assert_eq!(
            managed_audio_choice(&release, &wanted, None),
            (Some(1), "unlabelled over an unwanted language")
        );
        assert_eq!(managed_audio_choice(&release, &["it".to_owned()], None), (Some(0), "preferred language"));
    }
}
