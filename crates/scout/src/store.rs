//! The interface every resolver of a torrent answers through: the `Store` trait, the target it resolves, and the
//! status, cancel and error types it reports, plus `CacheTruth`, what a batch cache check learned. The debrid
//! implementations of it live in `stores/`.

use std::fmt;

use async_trait::async_trait;

use crate::config::DebridService;

/// Go `errScoutSide`: a refusal scout made itself (its own add allowance, an add already in flight), not
/// one the service made. `recordRefusal` must never remember it.
pub(crate) const ERR_SCOUT_SIDE: &str = "refused by scout, not by the service";

/// Go `ResolveTarget`: an infohash + either the exact file, or the series episode to pick from a pack.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolveTarget {
    pub info_hash: String,
    pub file_idx: Option<i64>,
    pub season: Option<i64>,
    pub episode: Option<i64>,
    /// Audio-track index for a managed stream. Ordinary store resolution ignores it.
    pub audio_track: Option<i64>,
    /// NoAdd forbids queueing the torrent: resolve it from what the account already has, or fail.
    ///
    /// A background caller cannot promise this by choosing carefully, because whether a Resolve adds is
    /// decided deep inside each store. The probe path DID choose carefully — it only resolves releases a
    /// cache check reported as held — and still POSTed createtorrent, because TorBox's checkcached reports
    /// what TORBOX has, not what this ACCOUNT has. "Held" was never the same as "already added". Only the
    /// store can enforce this, so the caller states the requirement and the store obeys it.
    pub no_add: bool,
    /// Prefetch marks an add nobody is waiting on (/play?prefetch=1: the binge read-ahead, a queued
    /// download). The budget keeps its last few adds from it for a viewer pressing Play — see
    /// defaultPlayReserve. Unset is a viewer waiting, which is what every older client sends.
    pub prefetch: bool,
    /// ReleaseSize is the indexer's size for the release, 0 when unknown. Stores do not read it; the link
    /// check does, for a movie whose file size no store knows.
    pub release_size: i64,
    /// ListFiles asks TorBox to list the torrent's files even for a movie, so the indexer's fileIdx — a
    /// position in the torrent — is mapped through the list rather than sent raw as TorBox's file id. /play
    /// sets it only after a movie link served a file far smaller than the release. Real-Debrid and
    /// Premiumize always pick from a list already and ignore it.
    pub list_files: bool,
    /// Title and IMDb are carried from the PlayTarget that named this resolve, diagnostic only — a store
    /// never reads them. They are what lets a play/probe/cancel decision line (decisionlog.go) name the
    /// release it is about instead of keying on shortHash(InfoHash) alone.
    pub title: String,
    pub imdb: String,
}

/// The complete answer to a store status enquiry.
///
/// This is deliberately one value rather than the old `status` plus optional `provider_status` pair.  With
/// two methods a transport failure could become `None` in the first method and the pool had no way to tell
/// it from an authoritative absence.  Only `NotFetching` permits a caller to add the release.
#[derive(Debug, Clone, PartialEq)]
pub enum ProviderStatus {
    Downloading(StoreStatus),
    NotFetching,
    Unknown,
}

impl ProviderStatus {
    pub fn is_downloading(&self) -> bool {
        matches!(self, Self::Downloading(_))
    }

    #[cfg(test)]
    pub(crate) fn expect_downloading(self, message: &str) -> StoreStatus {
        match self {
            Self::Downloading(status) => status,
            other => panic!("{message}: {other:?}"),
        }
    }
}

impl From<Option<StoreStatus>> for ProviderStatus {
    fn from(status: Option<StoreStatus>) -> Self {
        status.map_or(Self::NotFetching, Self::Downloading)
    }
}

/// Go `StoreStatus` — how far along a queued release is. Progress is 0…1; ETASeconds is nil unless the
/// store reports a real one (a made-up countdown is worse than none).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StoreStatus {
    /// 0..=1
    pub progress: f64,
    /// None unless the store reports a real one.
    pub eta_seconds: Option<i64>,
    /// Bytes per second the service reports for this fetch. A percentage that moves slowly and one that has
    /// stopped look identical for minutes; the rate says which immediately, and zero says "stalled" while
    /// there is still time to pick something else.
    pub bytes_per_second: Option<i64>,
    /// One of the `FETCH_*` states, mapped from the service's own vocabulary; empty means the service named
    /// none, and is answered as "downloading" — the only value clients before it knew.
    pub state: String,
    /// The swarm as the service reports it: zero seeds is what tells a dead swarm from a slow one.
    pub seeds: Option<i64>,
    pub peers: Option<i64>,
    /// Service is the store that answered, set by the pool; the 503 body names a store the same way.
    pub service: Option<DebridService>,
}

/// The stable fetch states the 202 body carries.
pub const FETCH_QUEUED: &str = "queued";
pub const FETCH_FETCHING: &str = "fetching";
pub const FETCH_DOWNLOADING: &str = "downloading";
pub const FETCH_STALLED: &str = "stalled";
pub const FETCH_FAILED: &str = "failed";

/// Go `CancelOutcome` is what a cancel (or reannounce) attempt found. Done is true for a successful
/// delete or reannounce; otherwise Reason says why nothing was done — "not_queued" (nothing of ours to cancel),
/// "finished" (it already completed, so it is kept), or "not_ours" (the account held this before scout ever
/// asked for it). Status carries the current wait, for a reannounce's 202 answer.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CancelOutcome {
    pub done: bool,
    pub reannounced: bool,
    /// "not_queued", "finished" or "not_ours" when nothing was done.
    pub reason: String,
    pub status: StoreStatus,
}

/// Go `DeadLinkError`: nothing could deliver the file, so the route answers 404.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLinkError {
    pub reason: String,
}

impl fmt::Display for DeadLinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "dead_link: {}", self.reason)
    }
}

/// The reasons of Go's sentinel `DeadLinkError` values (`errWouldAdd`, `errTorrentGone`, `errCheckFailed`),
/// which callers compare by identity in Go and by reason here.
///
/// errWouldAdd — a NoAdd target could only be resolved by queueing the torrent, so it was not resolved.
pub const ERR_WOULD_ADD: &str = "not held by this account (add not permitted)";
/// errTorrentGone — the service answered, and said it has no such torrent. The ONLY evidence that a
/// remembered torrent id is stale.
///
/// It has to be positive evidence, because the alternative was measured: treating any failure of the held path
/// as "the torrent is gone" meant a cancelled poll erased a perfectly good id and re-bought the torrent — ten
/// polls of one already-downloaded release cost ten adds against a sixty-an-hour ceiling. A cancellation, a
/// throttle, a timeout, and a pack that lacks the requested episode say nothing at all about whether the
/// account still holds the file.
pub const ERR_TORRENT_GONE: &str = "torbox no longer has this torrent";
/// errCheckFailed marks a cache check that could not reach the store at all.
pub const ERR_CHECK_FAILED: &str = "cache check failed";

/// Go `StoreUnavailableError` — the SERVICE refused us, which says nothing about the release. A rate
/// limit or a 5xx answered as 404 told the client "this release is dead" and it fell through every remaining
/// source getting the same answer, then sat on a wait for a download nobody had started. Distinct so the route
/// can answer 503 and the app can say the debrid is the problem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreUnavailableError {
    pub service: DebridService,
    pub reason: String,
    /// Status — the HTTP status the service answered with, when there was one (0 when none). Carried rather
    /// than parsed back out of Reason: that string embeds the service's own words, including up to 200 bytes
    /// of a non-JSON body, so matching "401"/"403" in it classified a rate-limit detail ("retry in 403 ms")
    /// and a Cloudflare Ray ID as a rejected key and silenced a healthy account. Deriving a fact from prose
    /// when the fact itself is available at the call site is the same mistake isPermanentFailure was deleted
    /// for.
    pub status: u16,
}

impl fmt::Display for StoreUnavailableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "store_unavailable: {} {}", self.service.as_str(), self.reason)
    }
}

/// What a store call can fail with: Go returns `error` and callers branch on the concrete type
/// (`*DeadLinkError`, `*StoreUnavailableError`, `errAddInFlight`, `errAddQueued`, context cancellation).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    DeadLink(DeadLinkError),
    Unavailable(StoreUnavailableError),
    /// Go `errScoutSide` wrapping a `StoreUnavailableError`: a refusal scout made itself (its own add
    /// allowance), not the service. `recordRefusal` never remembers it.
    ScoutSide(StoreUnavailableError),
    /// Scout kept the remaining hourly allowance for an interactive Play request.  This used to be
    /// recognized by comparing `StoreUnavailableError::reason` with an English sentence.
    PlayReserve(StoreUnavailableError),
    /// The provider positively answered that its remembered torrent no longer exists.  Transport failures
    /// and malformed answers must never produce this variant.
    TorrentGone,
    /// Go `errAddInFlight` — an add for this release is already out and unanswered, so the release IS being
    /// fetched. Distinct from the hourly budget: this is per hash and per service, says nothing about the
    /// account, and its honest answer is "coming", not "refused". Reported as a 503 naming the store, the tvOS
    /// client told the viewer their debrid was refusing and stopped trying other sources — for a release scout
    /// had itself queued moments earlier.
    AddInFlight,
    /// Go `errAddQueued` — createtorrent answered with a queued_id rather than a torrent_id: TorBox accepted
    /// the add but parked it behind the account's slot limit (`queued` setting on). The release IS being
    /// fetched, eventually, same as errAddInFlight — the two are told apart only so callers can log which
    /// happened. The route maps this to the same 202 "coming" a client already knows how to wait on.
    AddQueued,
    /// The caller's deadline or cancellation.
    Cancelled,
    /// Anything else, with its message.
    Other(String),
}

/// Go's `err.Error()` for the errors a store call returns, which is what a log line and a remembered refusal
/// reason print. Go's `fmt.Errorf("%w: %w", errAddInFlight, &StoreUnavailableError{...})` also names the
/// wrapped refusal; `AddInFlight` here carries no payload, so only its own sentence is printed.
impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::DeadLink(d) => d.fmt(f),
            StoreError::Unavailable(u) => u.fmt(f),
            StoreError::ScoutSide(u) => write!(f, "{}: {u}", ERR_SCOUT_SIDE),
            StoreError::PlayReserve(u) => write!(f, "{}: {u}", ERR_SCOUT_SIDE),
            StoreError::TorrentGone => write!(f, "dead_link: {ERR_TORRENT_GONE}"),
            StoreError::AddInFlight => f.write_str("an add for this release is already in flight"),
            StoreError::AddQueued => f.write_str("torbox queued this add behind the account's slot limit"),
            StoreError::Cancelled => f.write_str("context canceled"),
            StoreError::Other(text) => f.write_str(text),
        }
    }
}

/// Go `Store`: a debrid backend.
///
/// `cache_check` returns ONLY what it learned: a hash it could not check is ABSENT from the map, which
/// the pool reads as unknown. Do not pre-seed the map with false. The error is `Err` only when NOTHING
/// could be checked.
///
/// Go's optional interfaces (`statusAnswerer`, `storeCanceller`, `refusalReporter`, `addInFlightReporter`,
/// `heldTorrentReporter`, `scoutBudgetReporter`, `accountRefusalReporter`) are type assertions on the
/// store; here each is a defaulted method that a store overrides, returning `None` when it does not
/// implement it. The context argument is dropped: cancellation is dropping the future and a deadline is
/// `tokio::time::timeout` around it.
#[async_trait]
pub trait Store: Send + Sync {
    fn service(&self) -> DebridService;

    async fn cache_check(
        &self,
        hashes: &[String],
    ) -> Result<std::collections::HashMap<String, bool>, StoreError>;

    /// Infohash to a playable https link.
    async fn resolve(&self, t: &ResolveTarget) -> Result<String, StoreError>;

    /// Status reports on a release the store has been ASKED for but could not deliver yet: it is
    /// downloading, not dead. Without this the two are the same 404 to the client, which then blacklists a
    /// perfectly good release.
    ///
    /// One typed status answer. `NotFetching` is the only result that permits an add; a transport or decode
    /// failure must be `Unknown` so it cannot be mistaken for authoritative absence.
    async fn provider_status(&self, _t: &ResolveTarget) -> ProviderStatus {
        ProviderStatus::NotFetching
    }

    /// Go `storeCanceller.Cancel`: the optional half of Store that can cancel (or reannounce) a release it is
    /// fetching. Only TorBox implements it — Real-Debrid's delete exists but is unbuilt until someone uses RD
    /// and Premiumize has no equivalent at all — so the route answers 501 "unsupported" for
    /// either. `None` when the store cannot cancel.
    async fn cancel(&self, _info_hash: &str, _reannounce: bool) -> Option<Result<CancelOutcome, StoreError>> {
        None
    }

    /// Go `refusalReporter.RecentRefusal` — a store that can say it was recently refused for a hash, with the
    /// reason. Optional, because only a store with a cache can remember one; a store that doesn't implement it
    /// simply never reports a refusal.
    fn recent_refusal(&self, _info_hash: &str) -> Option<String> {
        None
    }

    /// Go `addInFlightReporter.AddInFlight` — a store that can say whether an add of OURS is out and
    /// unanswered for a hash.
    fn add_in_flight(&self, _info_hash: &str) -> Option<bool> {
        None
    }

    /// Go `heldTorrentReporter.HoldsTorrent` — a store that already has an id for this release, so it can be
    /// resolved without buying anything. A pure cache read in every implementation.
    fn holds_torrent(&self, _t: &ResolveTarget) -> Option<bool> {
        None
    }

    /// Go `scoutBudgetReporter.ScoutBudgetSpent` — a store that can say whether SCOUT's own hourly allowance
    /// for its account is gone, without asking the service anything.
    fn scout_budget_spent(&self) -> Option<bool> {
        None
    }

    /// Go `accountRefusalReporter.AccountRefused` — a store whose ACCOUNT the service rejected a moment ago.
    fn account_refused(&self) -> Option<String> {
        None
    }

    /// Go's `interface{ budgetAccount() string }`: the key this store's account is charged under in the add
    /// budget (`addbudget::budget_account`). `None` for a store that does not spend adds.
    fn budget_account(&self) -> Option<String> {
        None
    }

    /// Go `fileSizer.KnownFileSize` (linkcheck.go): the size of the target file from what the store already
    /// holds, cache-only. `None` when it is not known.
    fn known_file_size(&self, _t: &ResolveTarget) -> Option<i64> {
        None
    }

    /// Starts, in the background, whatever this store reads on a first play and can read ahead of it: the stream
    /// list calls it so a play chosen from the list does not wait for that read. Returns at once; a store with
    /// nothing worth reading ahead does nothing.
    fn warm_for_play(&self) {}

    /// Go's `accountSummarizer` (handler.go `accountBody` asserts `*torBoxStore` and calls `AccountSummary`):
    /// the account-wide facts /<config>/account reports. `None` when the store publishes none (Real-Debrid,
    /// Premiumize); `Some(Err)` is a read that failed, which the route degrades on.
    async fn account_summary(&self) -> Option<Result<AccountSummary, StoreError>> {
        None
    }
}

/// What /<config>/account reports for an account that publishes facts: Go's `torboxAccountSummary`, with the two
/// times already printed as RFC 3339 in the zone TorBox wrote them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountSummary {
    pub plan: i64,
    pub cooldown_until: Option<String>,
    pub premium_expires_at: Option<String>,
    pub active: i64,
    pub queued: i64,
}

/// Go `CacheTruth`: what the pool actually learned about a batch of hashes. Not a bare map of
/// yes/no, because "no" and "could not find out" have opposite costs.
#[derive(Debug, Clone, Default)]
pub struct CacheTruth {
    pub(crate) holders: std::collections::HashMap<String, Vec<DebridService>>,
    pub(crate) known: std::collections::HashMap<String, bool>,
    /// Every configured cache-truth store answered for something.
    pub(crate) complete: bool,
}

impl CacheTruth {
    /// At least one store confirmed it holds this.
    pub fn cached(&self, hash: &str) -> bool {
        self.holders.get(hash).is_some_and(|h| !h.is_empty())
    }

    /// At least one cache-truth store gave an answer for this hash, either way.
    pub fn known(&self, hash: &str) -> bool {
        self.known.get(hash).copied().unwrap_or(false)
    }

    /// Every cache-truth store answered.
    pub fn complete(&self) -> bool {
        self.complete
    }

    /// The services that confirmed they hold it, in configured priority order.
    pub fn held_by(&self, hash: &str) -> Vec<DebridService> {
        self.holders.get(hash).cloned().unwrap_or_default()
    }
}

/// A `DeadLinkError` as the error a store call returns.
pub(crate) fn dead_link(reason: impl Into<String>) -> StoreError {
    StoreError::DeadLink(DeadLinkError { reason: reason.into() })
}

/// A `StoreUnavailableError` as the error a store call returns.
#[cfg(feature = "debrid")]
pub(crate) fn unavailable(service: DebridService, reason: impl Into<String>, status: u16) -> StoreError {
    StoreError::Unavailable(StoreUnavailableError { service, reason: reason.into(), status })
}
