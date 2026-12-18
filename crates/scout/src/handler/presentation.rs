//! Stable HTTP presentation for source lists and queued playback answers.

use super::*;

use base64::Engine as _;
use serde::Deserialize;

const SOURCE_PRESENTATION_VERSION: i64 = 1;
const MINIMUM_SOURCE_PRESENTATION_CLIENT: i64 = 1;
const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
/// Listed seeders from which a release that needs preparing is `strong`: it fetches quickly and reliably.
const STRONG_SEEDERS: i64 = 50;
/// Listed seeders from which it is `fair`. Fewer than this, but at least one, is `weak`; none is `unavailable`.
const FAIR_SEEDERS: i64 = 10;

#[derive(Clone, Debug)]
pub(crate) struct SourcePresentationRequest {
    pub(crate) interface_locale: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SourcePresentationAdvertisement {
    version: i64,
    minimum_client_version: i64,
    interface_locale: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DenSource {
    source_option_id: String,
    content_ref: String,
    readiness: Readiness,
    #[serde(skip_serializing_if = "Option::is_none")]
    availability: Option<Availability>,
    actions: Vec<Action>,
    #[serde(skip_serializing_if = "Option::is_none")]
    media: Option<SourceMedia>,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
enum Readiness {
    Ready,
    Preparing,
    Unavailable,
    Unknown,
}

/// How readily a source plays (den-spec source-presentation-v1): the client's neutral tier, which says nothing of
/// how Scout knows.
#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Availability {
    Instant,
    Strong,
    Fair,
    Weak,
    Unavailable,
}

#[derive(Serialize)]
#[serde(rename_all = "lowercase")]
enum Action {
    Play,
    Prepare,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SourceMedia {
    #[serde(skip_serializing_if = "Option::is_none")]
    container: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    video_codec: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    audio_codecs: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    frame_rate: Option<FrameRate>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    languages: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    size_bytes: Option<i64>,
}

#[derive(Serialize)]
struct FrameRate {
    numerator: i64,
    denominator: i64,
}

pub(crate) struct PresentedSource {
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) den_source: DenSource,
}

#[derive(Serialize, Deserialize)]
struct ContentRef {
    v: u8,
    c: String,
    k: String,
    i: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    s: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    e: Option<i64>,
}

/// The title locator clients echo to playback. It contains no release, provider, account, URL, or source option.
/// With configured Den keys it is sealed to the same rotating keyring as the install; plaintext installs retain
/// their existing no-key development mode. The config digest prevents moving a locator between authorities.
pub(crate) fn content_ref(
    keys: Option<&crate::seal::SealKeyring>,
    config_blob: &str,
    sid: &StreamId,
) -> String {
    let wire = ContentRef {
        v: 1,
        c: key_hash(config_blob),
        k: sid.kind.clone(),
        i: sid.imdb.clone(),
        s: sid.has_ep.then_some(sid.season),
        e: sid.has_ep.then_some(sid.episode),
    };
    let json = serde_json::to_vec(&wire).expect("a content locator serializes");
    let framed = match keys {
        Some(keys) => {
            let mut framed = vec![crate::seal::SEALED_VERSION];
            framed.extend(crate::seal::seal(&keys.keys[0].pub_key, &json).expect("content locator seals"));
            framed
        }
        None => json,
    };
    format!("content_{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(framed))
}

pub(crate) fn open_content_ref(
    keys: Option<&crate::seal::SealKeyring>,
    config_blob: &str,
    value: &str,
) -> Option<(String, Option<i64>, Option<i64>)> {
    let encoded = value.strip_prefix("content_")?;
    let opened = den_seal::open_segment(keys, encoded).ok()?;
    let wire: ContentRef = serde_json::from_slice(&opened.json).ok()?;
    let episode = wire.s.is_some() && wire.e.is_some();
    if wire.v != 1
        || wire.c != key_hash(config_blob)
        || wire.i.len() < 3
        || wire.i.len() > 12
        || !wire.i.starts_with("tt")
        || !wire.i[2..].bytes().all(|byte| byte.is_ascii_digit())
        || !matches!((wire.k.as_str(), episode), ("movie", false) | ("series", true))
    {
        return None;
    }
    Some((wire.i, wire.s, wire.e))
}

pub(super) enum SourcePresentationError {
    BadRequest,
    UpgradeRequired,
}

impl SourcePresentationError {
    pub(super) fn response(self) -> Resp {
        match self {
            SourcePresentationError::BadRequest => error(StatusCode::BAD_REQUEST, "bad_source_presentation"),
            SourcePresentationError::UpgradeRequired => json_response(
                StatusCode::UPGRADE_REQUIRED,
                &json!({
                    "error": "client_update_required",
                    "version": SOURCE_PRESENTATION_VERSION,
                    "minimumClientVersion": MINIMUM_SOURCE_PRESENTATION_CLIENT,
                }),
            ),
        }
    }
}

pub(super) fn parse_source_presentation(
    req: &Request<Bytes>,
) -> Result<Option<SourcePresentationRequest>, SourcePresentationError> {
    let mut locale = None;
    let mut client = None;
    for (key, value) in
        req.uri().query().into_iter().flat_map(|query| url::form_urlencoded::parse(query.as_bytes()))
    {
        match key.as_ref() {
            "denInterfaceLocale" if locale.is_none() => locale = Some(value.into_owned()),
            "denSourcePresentationClient" if client.is_none() => client = Some(value.into_owned()),
            _ => {}
        }
    }
    match (locale, client) {
        (None, None) => Ok(None),
        (Some(locale), Some(client)) if valid_locale(&locale) => {
            let Ok(client) = client.parse::<i64>() else {
                return Err(SourcePresentationError::BadRequest);
            };
            if !(0..=MAX_SAFE_INTEGER).contains(&client) {
                return Err(SourcePresentationError::BadRequest);
            }
            if client < MINIMUM_SOURCE_PRESENTATION_CLIENT {
                return Err(SourcePresentationError::UpgradeRequired);
            }
            Ok(Some(SourcePresentationRequest { interface_locale: locale }))
        }
        _ => Err(SourcePresentationError::BadRequest),
    }
}

fn valid_locale(locale: &str) -> bool {
    let mut parts = locale.split('-');
    let Some(language) = parts.next() else { return false };
    (2..=8).contains(&language.len())
        && language.bytes().all(|byte| byte.is_ascii_alphabetic())
        && parts.all(|part| {
            (1..=8).contains(&part.len()) && part.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
}

pub(super) fn source_presentation_advertisement(
    request: Option<&SourcePresentationRequest>,
) -> Option<SourcePresentationAdvertisement> {
    request.map(|request| SourcePresentationAdvertisement {
        version: SOURCE_PRESENTATION_VERSION,
        minimum_client_version: MINIMUM_SOURCE_PRESENTATION_CLIENT,
        interface_locale: request.interface_locale.clone(),
    })
}

pub(crate) fn source_option_id(config_blob: &str, sid: &StreamId, stream: &RawStream) -> String {
    // The config digest scopes the identifier to this source authority. The release and file identity make it
    // stable across list refreshes without using the freshly minted play URL or creating stored session state. A
    // direct link is its own identity; a source that re-signs its links on every answer gets a new option each time.
    let identity = format!(
        "{}\0{}\0{}\0{}\0{}\0{}",
        key_hash(config_blob),
        sid.imdb,
        sid.season,
        sid.episode,
        stream.locator.dedupe_key(),
        stream.locator.file_idx().map_or_else(String::new, |index| index.to_string()),
    );
    format!("src_{}", key_hash(&identity))
}

pub(crate) fn source_presentation_fields(
    request: &SourcePresentationRequest,
    stream: &RawStream,
    attributes: &crate::attributes::StreamAttributes,
    truth: &CacheTruth,
    source_option_id: String,
    content_ref: String,
) -> PresentedSource {
    let readiness = readiness(stream);
    let availability = availability(readiness, stream);
    let swedish =
        request.interface_locale.split('-').next().is_some_and(|tag| tag.eq_ignore_ascii_case("sv"));
    let name = if attributes.label == "Stream" {
        if swedish { "Källa" } else { "Source" }.to_owned()
    } else {
        attributes.label.clone()
    };
    let mut description = Vec::new();
    if let Some(service) = truth.held_by(stream.locator.dedupe_key()).first().copied() {
        description.push(service.display_name().to_owned());
    }
    description.push(readiness_text(readiness, swedish).to_owned());

    PresentedSource {
        name,
        description: description.join(" · "),
        den_source: DenSource {
            source_option_id,
            content_ref,
            readiness,
            availability,
            actions: actions(readiness, availability),
            media: source_media(stream, attributes),
        },
    }
}

/// The `denSource` facts Scout states about a release listed outside its own stream list: `readiness`, the
/// `actions` it allows and, when known, `availability` and `media`. No `sourceOptionId` or `contentRef`: those name
/// a place in Scout's own lists, and the caller's list names its own.
pub(crate) fn den_source_facts(stream: &RawStream) -> serde_json::Value {
    let readiness = readiness(stream);
    let availability = availability(readiness, stream);
    let mut facts = json!({"readiness": readiness, "actions": actions(readiness, availability)});
    if let Some(availability) = availability {
        facts["availability"] = json!(availability);
    }
    if let Some(media) = source_media(stream, &crate::attributes::stream_attributes_ref(stream)) {
        facts["media"] = json!(media);
    }
    facts
}

/// A release that cannot be fetched (`Availability::Unavailable`) stays `unavailable` but is not offered `prepare`:
/// the preparation could never finish. Unreported seeders keep `prepare`.
fn actions(readiness: Readiness, availability: Option<Availability>) -> Vec<Action> {
    match readiness {
        Readiness::Ready => vec![Action::Play],
        Readiness::Unavailable if availability == Some(Availability::Unavailable) => Vec::new(),
        Readiness::Unavailable => vec![Action::Prepare],
        Readiness::Preparing | Readiness::Unknown => Vec::new(),
    }
}

/// The one place a source's tier is decided. A ready source (a debrid cache hit, or a direct link, which `claim`
/// always marks ready) is `instant`. A release that needs preparing is tiered by the seeders its indexer listed:
/// none means nothing can fetch it. Unreported seeders, or readiness nobody could check, give no tier.
fn availability(readiness: Readiness, stream: &RawStream) -> Option<Availability> {
    match readiness {
        Readiness::Ready => Some(Availability::Instant),
        Readiness::Unknown => None,
        Readiness::Preparing | Readiness::Unavailable => Some(match stream.seeders? {
            seeders if seeders >= STRONG_SEEDERS => Availability::Strong,
            seeders if seeders >= FAIR_SEEDERS => Availability::Fair,
            seeders if seeders >= 1 => Availability::Weak,
            _ => Availability::Unavailable,
        }),
    }
}

fn readiness(stream: &RawStream) -> Readiness {
    if stream.cached {
        Readiness::Ready
    } else if stream.held {
        Readiness::Preparing
    } else if stream.cache_known {
        Readiness::Unavailable
    } else {
        Readiness::Unknown
    }
}

fn readiness_text(readiness: Readiness, swedish: bool) -> &'static str {
    match (readiness, swedish) {
        (Readiness::Ready, false) => "Ready",
        (Readiness::Preparing, false) => "Preparing source",
        (Readiness::Unavailable, false) => "Not available yet",
        (Readiness::Unknown, false) => "Availability unknown",
        (Readiness::Ready, true) => "Klar",
        (Readiness::Preparing, true) => "Förbereder källan",
        (Readiness::Unavailable, true) => "Inte tillgänglig ännu",
        (Readiness::Unknown, true) => "Tillgänglighet okänd",
    }
}

fn source_media(stream: &RawStream, attributes: &crate::attributes::StreamAttributes) -> Option<SourceMedia> {
    let container = crate::attributes::container_of_ref(stream);
    let media = SourceMedia {
        container: (!container.is_empty()).then(|| container.to_owned()),
        video_codec: attributes.codec.clone(),
        audio_codecs: attributes.audio_codec.iter().cloned().collect(),
        frame_rate: rational_frame_rate(attributes.frame_rate),
        languages: attributes.audio_languages.clone(),
        size_bytes: attributes.size_bytes.filter(|size| *size >= 0),
    };
    (media.container.is_some()
        || media.video_codec.is_some()
        || !media.audio_codecs.is_empty()
        || media.frame_rate.is_some()
        || !media.languages.is_empty()
        || media.size_bytes.is_some())
    .then_some(media)
}

fn rational_frame_rate(rate: f64) -> Option<FrameRate> {
    if !rate.is_finite() || rate <= 0.0 {
        return None;
    }
    for (value, numerator, denominator) in
        [(24000.0 / 1001.0, 24000, 1001), (30000.0 / 1001.0, 30000, 1001), (60000.0 / 1001.0, 60000, 1001)]
    {
        if (rate - value).abs() < 0.001 {
            return Some(FrameRate { numerator, denominator });
        }
    }
    let rounded = rate.round();
    if (rate - rounded).abs() < 0.001 && rounded <= MAX_SAFE_INTEGER as f64 {
        return Some(FrameRate { numerator: rounded as i64, denominator: 1 });
    }
    let numerator = (rate * 1000.0).round() as i64;
    let denominator = 1000;
    let divisor = gcd(numerator, denominator);
    Some(FrameRate { numerator: numerator / divisor, denominator: denominator / divisor })
}

fn gcd(mut left: i64, mut right: i64) -> i64 {
    while right != 0 {
        (left, right) = (right, left % right);
    }
    left.max(1)
}

pub(crate) fn write_queued(
    target: &ResolveTarget,
    request_id: &str,
    duration: Duration,
    status: &StoreStatus,
) -> Resp {
    let rate = status
        .bytes_per_second
        .map_or_else(|| "unknown".to_owned(), |bytes| format!("{:.1} Mbps", bytes as f64 * 8.0 / 1e6));
    let eta = status.eta_seconds.map_or_else(|| "none".to_owned(), |seconds| format!("{seconds}s"));
    let swarm = if status.seeds.is_some() || status.peers.is_some() {
        format!(", seeds {}, peers {}", optional_count(status.seeds), optional_count(status.peers))
    } else {
        String::new()
    };
    let reason =
        format!("{} {:.1}% at {rate}, eta {eta}{swarm}", queued_state(status), status.progress * 100.0);
    log_limited(
        "downloading",
        &play_decision(
            "play",
            "fallback",
            &reason,
            status.service.map_or("", |service| service.as_str()),
            duration,
            request_id,
            target,
        ),
    );
    let mut response = write_queued_body(status);
    response.extensions_mut().insert(ReleaseAnswer::new(
        queued_state(status),
        status.service.map_or("", |service| service.as_str()),
    ));
    response
}

fn optional_count(value: Option<i64>) -> String {
    value.map_or_else(|| "?".to_owned(), |value| value.to_string())
}

fn queued_state(status: &StoreStatus) -> &str {
    if status.state.is_empty() {
        FETCH_DOWNLOADING
    } else {
        &status.state
    }
}

pub(crate) fn write_queued_body(status: &StoreStatus) -> Resp {
    json_response(StatusCode::ACCEPTED, &queued_body(status))
}

pub(crate) fn queued_body(status: &StoreStatus) -> serde_json::Value {
    let mut body = serde_json::Map::new();
    body.insert("state".to_owned(), json!(queued_state(status)));
    body.insert("progress".to_owned(), progress_number(status.progress));
    if let Some(service) = status.service {
        body.insert("service".to_owned(), json!(service.as_str()));
        body.insert("serviceName".to_owned(), json!(service.display_name()));
    }
    if let Some(seeds) = status.seeds {
        body.insert("seeds".to_owned(), json!(seeds));
    }
    if let Some(peers) = status.peers {
        body.insert("peers".to_owned(), json!(peers));
    }
    if let Some(eta) = status.eta_seconds {
        body.insert("etaSeconds".to_owned(), json!(eta));
    }
    if let Some(bytes_per_second) = status.bytes_per_second {
        body.insert("bytesPerSecond".to_owned(), json!(bytes_per_second));
    }
    serde_json::Value::Object(body)
}
