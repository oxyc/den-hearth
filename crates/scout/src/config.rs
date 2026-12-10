//! Port of `internal/scout/config.go`: the per-install config carried in the URL path segment, and its
//! validation. The types here are shared by almost every other module.

use std::collections::{HashMap, HashSet};

use crate::loglimit::log_limited;
use crate::play::non_neg_int;
use crate::seal::SealKeyring;
use crate::sources::normalize_sources;
use crate::util::{fold_json_keys, Shape, LEAF};
use den_seal::{open_segment, InstallId, Rejected, MAX_EPOCH};

/// Go `DebridService` (a string type); the three services, in resolve priority order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DebridService {
    /// "torbox"
    TorBox,
    /// "realdebrid"
    RealDebrid,
    /// "premiumize"
    Premiumize,
}

impl DebridService {
    /// The wire spelling: "torbox", "realdebrid", "premiumize".
    pub fn as_str(&self) -> &'static str {
        match self {
            DebridService::TorBox => "torbox",
            DebridService::RealDebrid => "realdebrid",
            DebridService::Premiumize => "premiumize",
        }
    }

    /// The name a client shows for the provider, owned by its store module. Sent beside the id so a client never
    /// keeps its own table of provider names.
    pub fn display_name(&self) -> &'static str {
        match self {
            DebridService::TorBox => crate::stores::torbox::DISPLAY_NAME,
            DebridService::RealDebrid => crate::stores::realdebrid::DISPLAY_NAME,
            DebridService::Premiumize => crate::stores::premiumize::DISPLAY_NAME,
        }
    }

    /// Go `isDebridService` for a single value: `None` for anything not one of the three.
    pub fn parse(s: &str) -> Option<DebridService> {
        DEBRID_SERVICES.into_iter().find(|d| d.as_str() == s)
    }
}

/// Go `debridServices`: the resolve/priority order (TorBox first, it has the real cache API).
pub const DEBRID_SERVICES: [DebridService; 3] =
    [DebridService::TorBox, DebridService::RealDebrid, DebridService::Premiumize];

/// Go `Indexer` (a string type): the name an operator gives a Stremio stream addon in the environment
/// (`INDEXERS`, `<NAME>_URL`, see `IndexerSet`). A config names indexers by these names; the code knows none.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Indexer(pub String);

/// Ceiling on the indexer names one config carries. A name the server does not configure is listed in the
/// config's coverage, so the list is bounded like everything else a config can make a response hold.
pub const MAX_NAMED_INDEXERS: usize = 8;
/// Longest indexer name.
pub const MAX_INDEXER_NAME: usize = 32;

/// The indexers this server asks, from the operator's environment (`deps::settings_from_env`). An install config
/// names indexers; this decides what each name means here. A name with no address is never asked, so an old link
/// naming an indexer this server does not configure asks nothing for it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexerSet {
    /// Every configured name, in the order the environment gives them: the metric labels and the startup line.
    pub names: Vec<Indexer>,
    /// `<NAME>_URL`: the indexer's Stremio base, its config segment included.
    pub urls: HashMap<Indexer, String>,
    /// `<NAME>_MINT_URL`: the origin a config segment is minted against when `MINT_INDEXER_CONFIGS` is on and no
    /// `<NAME>_URL` is set (indexerconfig.rs). Only a name whose segment shape scout knows can be minted.
    pub mint_urls: HashMap<Indexer, String>,
    /// `DEFAULT_INDEXERS`, the configured ones: what a debrid config with no `indexers` field asks. Nothing current
    /// sends one (the configure page writes the list a link carries, an empty one included), so these serve the
    /// links built before indexers were named, decided by the operator rather than per install.
    pub defaults: Vec<Indexer>,
    /// `DEFAULT_SOURCES`: the Stremio addons an install that names no sources and asks no indexer is given.
    pub default_sources: Vec<String>,
    /// Names the environment lists with no address. Never asked; said once, in the startup line.
    pub unconfigured: Vec<String>,
}

impl IndexerSet {
    /// Whether `id` can be asked here: it has an address, or one to mint a config segment against.
    pub fn serves(&self, id: &Indexer) -> bool {
        self.urls.contains_key(id) || self.mint_urls.contains_key(id)
    }

    /// Reads a validated config against this server's indexers: a named indexer the server does not configure moves
    /// to `quarantined` (never asked, listed in coverage), a debrid config left asking none it named itself gets
    /// `defaults`, and a config that then has no sources and no indexers gets `default_sources`.
    pub fn resolve(&self, mut config: Config) -> Config {
        let (kept, missing): (Vec<Indexer>, Vec<Indexer>) =
            std::mem::take(&mut config.indexers).into_iter().partition(|i| self.serves(i));
        // A list naming only indexers this server does not configure is read as absent, as a list naming only
        // removed ones always was: the link goes on working with what this server does ask.
        if !config.debrid.is_empty() && kept.is_empty() && (config.indexers_defaulted || !missing.is_empty())
        {
            config.indexers = self.defaults.clone();
            config.indexers_defaulted = true;
        } else {
            config.indexers = kept;
        }
        config.quarantined = missing;
        if config.sources.is_empty() && config.indexers.is_empty() {
            config.sources = self.default_sources.clone();
        }
        config
    }
}

/// Whether `s` can name an indexer: lower-case ASCII letters, digits and `_`, so `<NAME>_URL` is an env name.
pub fn is_indexer_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_INDEXER_NAME
        && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// Go `validResolutions`.
pub const VALID_RESOLUTIONS: [&str; 4] = ["2160p", "1080p", "720p", "480p"];

/// Ceiling on the base64 config path segment. See `decode_config`.
pub const MAX_CONFIG_BLOB: usize = 16 << 10;
/// Defensive ceiling on accounts in one config. Validation also permits only one account for each of the
/// three services; the larger historical ceiling remains for compatibility with code sizing encoded forms.
pub const MAX_DEBRID_ACCOUNTS: usize = 8;
/// Ceiling on results in one response, down from 200.
///
/// This is the OTHER half of what one request can retain, and the larger half. Every stream in the
/// reply embeds a full copy of the config segment in its /play URL, so the response body is
/// len(blob) x resultCap — measured at 1,756,303 bytes for a full 8 KiB blob at a 200 cap, roughly 215
/// times the blob itself. Capping the blob alone left 150 concurrent requests, every value inside its
/// own limit, pinning 311 MiB against a 230 MiB GOMEMLIMIT.
///
/// The blob ceiling cannot come down to fix it: the largest config the field caps admit measures 6,563
/// bytes sealed, i.e. 80% of the 8 KiB already. So the multiplier is what gives. Fifty is well past
/// what anybody scrolls — the default is twenty, and the ranking exists precisely so the answer is
/// near the top — and it cuts the worst body fourfold.
///
/// The segment ceiling has since doubled to hold household sources, which puts the worst keyless body at
/// 16 KiB x 50, still under half of that measurement. With CONFIG_KEY set a list carries play tickets,
/// which hold no sources, rather than the segment.
pub const MAX_RESULT_CAP: i64 = 50;

/// Go `scopeAvailability`: the read-only scope a browser holds.
pub const SCOPE_AVAILABILITY: &str = "availability";

/// Ceiling on an epoch, so it always fits an int and a config cannot carry an absurd one (`den_seal`'s,
/// as an `i64` for `Config::epoch`).
pub const MAX_CONFIG_EPOCH: i64 = MAX_EPOCH as i64;

/// Go `DebridAccount`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DebridAccount {
    pub service: DebridService,
    pub token: String,
}

/// Go `Filters`. Go's `*int` is `Option<i64>`; `""` for a string means unset, as in Go.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filters {
    pub exclude_cam: bool,
    /// Empty means all.
    pub resolutions: Vec<String>,
    /// PreferResolution sinks every OTHER resolution below this one instead of dropping it — "1080p
    /// please, but show me the 4K rather than nothing". Every other knob here is a hard drop, which is
    /// the wrong shape for a taste: a viewer who filters to 1080p to save bandwidth would rather see a
    /// 4K remux than an empty list when that is all anybody has. "" → no preference.
    pub prefer_resolution: String,
    pub hdr_only: bool,
    /// None means no filter.
    pub min_seeders: Option<i64>,
    /// None means no filter.
    pub max_size_gb: Option<i64>,
    pub exclude_regex: String,
}

/// Go `Config`: a validated install config.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Config {
    pub debrid: Vec<DebridAccount>,
    pub indexers: Vec<Indexer>,
    /// The household's own stream addons (sources.go), as base URLs, scraped beside `indexers`.
    pub sources: Vec<String>,
    pub filters: Filters,
    pub cached_only: bool,
    pub result_cap: i64,
    /// Scope limits what the config may be used for. "" is the full config. `SCOPE_AVAILABILITY` is the
    /// read-only one a browser holds: it answers the availability batch and the manifest, and every route
    /// that lists or plays streams refuses it. It carries the same debrid token — the availability check
    /// needs the account — so the scope, and the seal around it, are what keep that token from resolving
    /// anything.
    pub scope: String,
    /// IID names the install the config was minted for, so REVOKED_INSTALLS can refuse that one install. ""
    /// for a config minted before installs had ids, which can only be refused by epoch.
    pub iid: String,
    /// Epoch is the CONFIG_EPOCH the config was minted under (0 when absent). Bumping CONFIG_EPOCH past it
    /// refuses the config, which is how every install is revoked at once without rotating CONFIG_KEY.
    pub epoch: i64,
    /// Quarantined are the indexers the config names that this server does not configure (`IndexerSet::resolve`).
    /// They are never asked, and are listed in a stream list's coverage so the config's own choice does not
    /// silently vanish. Not serialised in Go (`json:"-"`): verdictPrefix hashes the config, and a verdict does not
    /// depend on what was not asked.
    pub quarantined: Vec<Indexer>,
    /// The config chose no indexer: validation sets it for a debrid config with no `indexers` field, and
    /// `IndexerSet::resolve` fills `indexers` with the operator's defaults for it. Such an indexer is asked as it
    /// always was, but never has the account's token minted into a config for it (`MINT_INDEXER_CONFIGS`): the token
    /// goes only to an indexer the household named.
    pub indexers_defaulted: bool,
}

/// Go `hasCountedRepeat` reports whether a user-supplied pattern contains a counted repetition — the one regex
/// construct whose COMPILED size is not bounded by the pattern's length.
///
/// Scanned with real escape state rather than the one-character lookbehind this first used. `[^\\]\{`
/// asks "is the character before the brace a backslash", which is not the same question: in `a\\{1000}`
/// the `\\` is an ESCAPED BACKSLASH and the `{1000}` after it is a live quantifier, so the lookbehind saw
/// a backslash, called the brace escaped, and let it through. The residual was small — one escaped
/// character repeated, ~0.1 MiB against the 53 MiB the guard was written for — but a guard that answers a
/// different question than its comment claims is worth exactly nothing the next time someone edits it.
///
/// WHAT THIS ALSO DROPS, stated in full because the previous version of this comment claimed a narrower
/// reach than the code has, which is the exact fault it was written to complain about:
///
///   - Any counted repetition, however small — `[0-9]{2}`, `\b\d{4}\b`, `S\d{2}E\d{2}`. A four-digit year
///     is an ordinary thing to filter on, and `\d\d\d\d` is the workaround. Dropped rather than
///     count-capped on purpose: a cap has to reason about NESTED counts, which multiply, and that is a
///     lot of machinery to keep a brace.
///   - `\x{...}` hex escapes whose payload happens to be all digits (`\x{1000}`), which expand nothing.
///     `\x{1F600}` survives, since it has a hex letter in it. Obscure in a release-name filter.
///   - A brace inside a character class (`[a{2}]`), where it is a literal.
///
/// All of that is over-rejection, which is the safe direction: the filter goes away, the list does not.
pub fn has_counted_repeat(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            // Whatever follows a backslash is escaped, including a backslash or a brace.
            b'\\' => i += 1,
            b'{' if counted_repeat_at(&b[i..]) => return true,
            _ => {}
        }
        i += 1;
    }
    false
}

/// Go `countedRepeatAt`: `^\{\d+(,\d*)?\}` matched against the start of `b`.
fn counted_repeat_at(b: &[u8]) -> bool {
    let skip_digits = |mut j: usize| {
        while j < b.len() && b[j].is_ascii_digit() {
            j += 1;
        }
        j
    };
    // b[0] is the opening brace.
    let min_end = skip_digits(1);
    if min_end == 1 {
        return false;
    }
    let mut j = min_end;
    if j < b.len() && b[j] == b',' {
        j = skip_digits(j + 1);
    }
    j < b.len() && b[j] == b'}'
}

/// Go `decodeConfig` decodes the config path segment into a validated config, or `None` (→ 400). The segment
/// is base64url; the decoded bytes are either a SEALED blob (first byte == `SEALED_VERSION` → decrypt with the
/// keyring) or a legacy plaintext JSON config (first byte '{'). Sealed with no keyring, or a decrypt
/// failure, fails CLOSED — never falls through to an empty/partial config. See docs/SEALED-CONFIG.md.
pub fn decode_config(kr: Option<&SealKeyring>, blob: &str) -> Option<Config> {
    decode_config_slice(kr, blob, None)
}

/// `decode_config`, reading either Scout's own config (`slice` None) or Scout's member of a combined Den addon
/// config (`den_seal::addon::open_slice`). Everything after the opening is the same.
pub fn decode_config_slice(kr: Option<&SealKeyring>, blob: &str, slice: Option<&str>) -> Option<Config> {
    // Refuse an absurd segment before decoding it. Nothing bounded this, and net/http accepts a request
    // line up to its 1 MiB default — measured: a real server hands the handler a 1,054,721-character
    // path, and 716,770 characters of it decode to a VALID config with 16,289 debrid accounts. The build
    // then retains the blob and the parsed config for the length of a scrape, so ~1.4 MiB of live heap per
    // in-flight request, with distinct blobs defeating both the cache and the singleflight: 150 concurrent
    // misses measured 207 MiB inside a 230 MiB GOMEMLIMIT.
    //
    // 16 KiB, and the margin is thinner than it looks: the largest config the FIELD caps admit —
    // one account for each provider, each with a 512-character token, MAX_NAMED_INDEXERS full-length indexer
    // names, MAX_SOURCES household sources at MAX_SOURCE_URL, every filter and a 256-character regex. The exact sizes are computed by the test
    // rather than trusted here. It was 8 KiB until household sources, whose links carry their own config segments. It
    // cannot come down without lowering those caps too, which is why the response-side multiplier is bounded
    // by MAX_RESULT_CAP instead. A Scout member from /den/configure is ~1 KB, and ~2 KB with one source.
    //
    // This bounds the segment, NOT what a request retains: the reply embeds a copy of the segment per
    // stream, so see MAX_RESULT_CAP for the other half.
    if blob.len() > MAX_CONFIG_BLOB {
        return None;
    }
    let opened = match slice {
        None => open_segment(kr, blob),
        Some(slice) => den_seal::addon::open_slice(kr, blob, slice),
    };
    let opened = match opened {
        Ok(opened) => opened,
        Err(Rejected::Plaintext) => {
            // With a key configured, every install /den/configure issues is sealed, so a plaintext one was not
            // issued here: /den/config-key is public, and anyone could otherwise base64 their own debrid token
            // into a working install. Sealing hides the token; this refusal is what makes an install one we
            // issued. Without a key (local development) plaintext stays the only form there is.
            log_limited("plaintext-refused", "config refused: plaintext config while sealing is on");
            return None;
        }
        Err(_) => return None, // undecodable, empty, or sealed with no key that opens it
    };
    let raw = parse_raw(&opened.json)?;
    // A scope only means something sealed. A plaintext segment IS the debrid token in the clear, so a
    // "scoped" plaintext URL would hand its holder the very thing the scope exists to keep from them —
    // refusing it makes that mistake loud instead of quietly shipping the token to a browser.
    if raw.scope.is_some() && !opened.sealed {
        return None;
    }
    validate(raw)
}

/// Go `validateConfig`, taking the decoded JSON text. The wire shape is `RawConfig`, parsed here.
pub fn validate_config(raw_json: &[u8]) -> Option<Config> {
    validate(parse_raw(raw_json)?)
}

/// Go `json.Unmarshal(data, &raw)`: keys are matched to fields case-insensitively, as Go does.
fn parse_raw(data: &[u8]) -> Option<RawConfig> {
    static ACCOUNT: Shape = Shape::Object(&[("service", &LEAF), ("token", &LEAF)]);
    static ACCOUNTS: Shape = Shape::Array(&ACCOUNT);
    static FILTERS: Shape = Shape::Object(&[
        ("excludeCam", &LEAF),
        ("resolutions", &LEAF),
        ("preferResolution", &LEAF),
        ("hdrOnly", &LEAF),
        ("minSeeders", &LEAF),
        ("maxSizeGB", &LEAF),
        ("excludeRegex", &LEAF),
    ]);
    static CONFIG: Shape = Shape::Object(&[
        ("debrid", &ACCOUNTS),
        ("indexers", &LEAF),
        ("sources", &LEAF),
        ("filters", &FILTERS),
        ("cachedOnly", &LEAF),
        ("resultCap", &LEAF),
        ("scope", &LEAF),
        ("iid", &LEAF),
        ("ep", &LEAF),
    ]);
    let mut value: serde_json::Value = serde_json::from_slice(data).ok()?;
    fold_json_keys(&mut value, &CONFIG);
    serde_json::from_value(value).ok()
}

/// Go `dedupeIndexers`.
pub fn dedupe_indexers(indexers: Vec<Indexer>) -> Vec<Indexer> {
    let mut seen = HashSet::with_capacity(indexers.len());
    indexers.into_iter().filter(|i| seen.insert(i.clone())).collect()
}

/// Go `clampInt`.
pub fn clamp_int(v: i64, lo: i64, hi: i64) -> i64 {
    v.max(lo).min(hi)
}

/// Go `clampPosInt`: rounds `v`; `None` if absent, non-finite or <= 0, else clamped to [1, max].
///
/// A value <= 0 is a no-op filter, so it is treated as unset (audit #12).
pub fn clamp_pos_int(v: Option<f64>, max: i64) -> Option<i64> {
    let n = v.filter(|v| is_finite(*v))?.round() as i64;
    (n > 0).then_some(n.min(max))
}

/// Go `isFinite`.
pub fn is_finite(f: f64) -> bool {
    f.is_finite()
}

/// Go `containsString`. A linear scan, which is right here: the slice it guards holds at most the four
/// valid resolutions, so a map would cost an allocation to save nothing.
pub fn contains_string(xs: &[String], want: &str) -> bool {
    xs.iter().any(|x| x.as_str() == want)
}

/// Go `rawConfig` mirrors the untrusted wire JSON before validation/clamping. Every field is an `Option`
/// because Go's pointer fields distinguish an absent value from a zero one, and a JSON `null` is absent.
///
/// Go's slices of non-pointer elements read a JSON `null` element as the zero value (`""`, or a zero
/// account), which validation then skips; `Option` elements here do the same.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawConfig {
    debrid: Option<Vec<Option<RawAccount>>>,
    indexers: Option<Vec<Option<String>>>,
    sources: Option<Vec<Option<String>>>,
    filters: Option<RawFilters>,
    cached_only: Option<bool>,
    result_cap: Option<f64>,
    scope: Option<String>,
    iid: Option<String>,
    #[serde(rename = "ep")]
    epoch: Option<f64>,
}

/// One entry of `RawConfig::debrid`. A missing or `null` field reads as "", which validation then skips, as Go does.
#[derive(serde::Deserialize)]
struct RawAccount {
    service: Option<String>,
    token: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawFilters {
    exclude_cam: Option<bool>,
    resolutions: Option<Vec<Option<String>>>,
    prefer_resolution: Option<String>,
    hdr_only: Option<bool>,
    min_seeders: Option<f64>,
    #[serde(rename = "maxSizeGB")]
    max_size_gb: Option<f64>,
    exclude_regex: Option<String>,
}

/// Go `validateConfig`: strict-whitelists and clamps an untrusted config (mirrors src/config.ts).
fn validate(raw: RawConfig) -> Option<Config> {
    let mut debrid = Vec::new();
    let mut debrid_services = HashSet::new();
    for d in raw.debrid.unwrap_or_default() {
        let d = d.unwrap_or(RawAccount { service: None, token: None });
        let Some(service) = DebridService::parse(&d.service.unwrap_or_default()) else {
            continue;
        };
        let token = d.token.unwrap_or_default();
        if token.is_empty() || token.len() > 512 {
            continue;
        }
        // A config has one account per provider. Store construction historically put these in a map and
        // silently kept the last token, so the URL appeared valid while which account it used depended on
        // ordering. Keep the Vec wire shape (and its preference order), but reject the ambiguous config.
        if !debrid_services.insert(service) {
            return None;
        }
        debrid.push(DebridAccount { service, token });
        // Stop at the ceiling rather than keeping every account named. With the blob capped this can no
        // longer be large, but it is the slice a whole build carries, and a bound here is one line.
        if debrid.len() == MAX_DEBRID_ACCOUNTS {
            break;
        }
    }
    let sources: Vec<String> =
        raw.sources.unwrap_or_default().into_iter().map(Option::unwrap_or_default).collect();
    let sources = normalize_sources(&sources);
    // A config needs something to play from: a debrid account for the indexers' torrents, or sources whose direct
    // links play as they are (`resolver.rs`).
    if debrid.is_empty() && sources.is_empty() {
        return None;
    }

    // An absent field is a link built before indexers were opt-in; a present one, even empty, is the household's
    // choice. Which names this server asks is the operator's, so they are kept as named (well-formed, deduped and
    // bounded) and read against the environment by `IndexerSet::resolve`. A list naming nothing well-formed is read
    // as absent, as a list naming nothing known always was.
    let named = raw.indexers.as_ref().map(Vec::len);
    let idx: Vec<Indexer> = raw
        .indexers
        .unwrap_or_default()
        .into_iter()
        .map(Option::unwrap_or_default)
        .filter(|i| is_indexer_name(i))
        .map(Indexer)
        .collect();
    let mut idx = dedupe_indexers(idx); // audit #10
    idx.truncate(MAX_NAMED_INDEXERS);
    // Indexers answer only with torrents, so a config with no debrid account asks none of them.
    let indexers_defaulted = !debrid.is_empty() && idx.is_empty() && named != Some(0);
    if debrid.is_empty() {
        idx.clear();
    }

    let mut f = Filters { exclude_cam: true, ..Default::default() }; // default on
    if let Some(rf) = raw.filters {
        if let Some(v) = rf.exclude_cam {
            f.exclude_cam = v;
        }
        // Deduped as well as whitelisted. There are four valid values, so a repeated one carries no
        // information, and a config naming "1080p" ten thousand times retained ten thousand strings for the
        // length of the build. (Not a per-release scan: rankStreams turns this into a set once per call, so
        // the cost was ten thousand map inserts per build plus the retention — the retention is the reason.)
        for r in rf.resolutions.unwrap_or_default().into_iter().map(Option::unwrap_or_default) {
            if VALID_RESOLUTIONS.contains(&r.as_str()) && !contains_string(&f.resolutions, &r) {
                f.resolutions.push(r);
            }
        }
        // Whitelisted like every other resolution field; an unknown value is dropped, not carried, so it
        // becomes "no preference" rather than a preference nothing can ever satisfy.
        if let Some(p) = rf.prefer_resolution.filter(|p| VALID_RESOLUTIONS.contains(&p.as_str())) {
            f.prefer_resolution = p;
        }
        if let Some(v) = rf.hdr_only {
            f.hdr_only = v;
        }
        // audit #12: minSeeders/maxSizeGB <= 0 is a no-op filter, so treat it as unset (nil).
        f.min_seeders = clamp_pos_int(rf.min_seeders, 100_000);
        f.max_size_gb = clamp_pos_int(rf.max_size_gb, 1_000);
        if let Some(mut s) = rf.exclude_regex {
            if s.len() > 256 {
                // Go cuts at byte 256 (`s[:256]`). When that falls inside a multi-byte character Go's string is
                // invalid UTF-8, which a Rust `String` cannot hold, and which `regexp.Compile` rejects with
                // ErrInvalidUTF8 ("malformed/incompatible → nil → ignored" in rank.go). The filter therefore
                // never applied in Go, so it is dropped here; cutting at the previous character boundary would
                // instead apply a filter Go never did.
                s = if s.is_char_boundary(256) { s[..256].to_owned() } else { String::new() };
            }
            // Counted repetition is dropped, and the length cap is not enough on its own. RE2 is linear at
            // MATCH time, but nothing bounded it at COMPILE time: `{n}` is expanded into the program, so 250
            // characters inside the cap, from an unauthenticated caller, compile to 53 MiB of live heap.
            // Dropped, not count-capped: this filter excludes words a viewer does not want in a release name,
            // and none of that needs counted repetition. Dropped, not rejected, to match the existing tolerance
            // for a malformed pattern.
            if has_counted_repeat(&s) {
                s.clear();
            }
            f.exclude_regex = s;
        }
    }

    // Default OFF. A config that omits this is deferring to the server, and hiding everything the debrid
    // hasn't already fetched is too strong a default to inherit silently: it can leave a title with one
    // scrap of a release, or nothing at all, while several good ones sit a download away. An explicit
    // `cachedOnly: true` still pins it for anyone who wants only instant playback.
    let cached_only = raw.cached_only.unwrap_or(false);
    let mut result_cap = 20;
    if let Some(rc) = raw.result_cap.filter(|v| is_finite(*v)) {
        result_cap = clamp_int(rc.round() as i64, 1, MAX_RESULT_CAP);
    }

    // An unknown scope fails closed: read as the full config, a typo would grant everything.
    let scope = match raw.scope {
        None => String::new(),
        Some(s) if s == SCOPE_AVAILABILITY => s,
        Some(_) => return None,
    };

    // Both fail closed, like the scope: an id that does not validate cannot be matched against the revoked
    // list, and an epoch that does not parse cannot be compared with CONFIG_EPOCH.
    let iid = match raw.iid {
        None => String::new(),
        Some(s) if InstallId::parse(&s).is_some() => s,
        Some(_) => return None,
    };
    let epoch = match raw.epoch {
        None => 0,
        Some(e) => {
            let n = non_neg_int(Some(e))?;
            if e > MAX_CONFIG_EPOCH as f64 {
                return None;
            }
            n
        }
    };

    Some(Config {
        debrid,
        indexers: idx,
        sources,
        filters: f,
        cached_only,
        result_cap,
        scope,
        iid,
        epoch,
        quarantined: Vec::new(),
        indexers_defaulted,
    })
}
