//! What a release is played from, as the source named it: a torrent's info hash or a link the source serves
//! itself. Which resolver turns a locator into a playable link is decided per config (`resolver.rs`); the scrape,
//! the ranker, the stream list and the play ticket only carry the locator.

use crate::util::key_hash;

/// One release's locator. Room for more kinds (an NZB, an archive) as variants beside these two.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceLocator {
    /// A torrent, and the file inside it when the source named one. Only a debrid account can play it.
    InfoHash { hash: String, file_idx: Option<i64> },
    /// An https link the source serves itself, played as it is. `not_web_ready` is the source's own
    /// `behaviorHints.notWebReady`: a browser cannot play the link as served, whatever its container.
    DirectUrl { url: String, not_web_ready: bool },
}

/// An unset locator: an info hash of nothing, which no resolver plays.
impl Default for SourceLocator {
    fn default() -> Self {
        SourceLocator::InfoHash { hash: String::new(), file_idx: None }
    }
}

impl SourceLocator {
    /// A torrent locator.
    pub fn torrent(hash: String, file_idx: Option<i64>) -> SourceLocator {
        SourceLocator::InfoHash { hash, file_idx }
    }

    /// A direct-link locator for `url`, or `None` when it is not a link Den can hand to a player: anything but a
    /// plain https URL, one carrying credentials, one whose host is literally a non-public address or localhost,
    /// and any link the source says needs request headers (`behaviorHints.proxyHeaders`), which a redirect cannot
    /// carry. A name is not resolved here: whoever fetches the link guards its address when it connects, as Remux
    /// does on every hop.
    pub fn direct_url(url: &str, proxy_headers: bool, not_web_ready: bool) -> Option<SourceLocator> {
        if proxy_headers || !url.get(..8).is_some_and(|p| p.eq_ignore_ascii_case("https://")) {
            return None;
        }
        let parsed = url::Url::parse(url).ok()?;
        let host = den_upstream::guard::bare_host(&parsed).filter(|h| !h.is_empty())?;
        let authority = url[8..].split(['/', '?', '#']).next().unwrap_or_default();
        // An empty authority (`https:///x`) is read by the url crate as the path's first segment for a host.
        if parsed.scheme() != "https"
            || authority.is_empty()
            || authority.contains(['@', '\\'])
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || host.eq_ignore_ascii_case("localhost")
            || host.to_ascii_lowercase().ends_with(".localhost")
            || den_upstream::guard::literal_refused(&parsed)
        {
            return None;
        }
        Some(SourceLocator::DirectUrl { url: url.to_owned(), not_web_ready })
    }

    /// The info hash, when this is a torrent that names one.
    pub fn info_hash(&self) -> Option<&str> {
        match self {
            SourceLocator::InfoHash { hash, .. } if !hash.is_empty() => Some(hash),
            _ => None,
        }
    }

    /// The file inside a torrent, when the source named one.
    pub fn file_idx(&self) -> Option<i64> {
        match self {
            SourceLocator::InfoHash { file_idx, .. } => *file_idx,
            SourceLocator::DirectUrl { .. } => None,
        }
    }

    /// The direct link, when this is one.
    pub fn direct(&self) -> Option<&str> {
        match self {
            SourceLocator::DirectUrl { url, .. } => Some(url),
            SourceLocator::InfoHash { .. } => None,
        }
    }

    /// What two answers naming the same release share: a torrent's hash (two sources may name different files of
    /// it, and the scrape merges those), or the link itself.
    pub fn dedupe_key(&self) -> &str {
        match self {
            SourceLocator::InfoHash { hash, .. } => hash,
            SourceLocator::DirectUrl { url, .. } => url,
        }
    }

    /// The file this locator plays, as a cache key segment: `<hash>` or `<hash>:<file>` for a torrent (the form
    /// every probe fact was written under), and a digest of a link, which may carry a source's credentials.
    pub fn cache_key(&self) -> String {
        match self {
            SourceLocator::InfoHash { hash, file_idx: Some(idx) } => format!("{hash}:{idx}"),
            SourceLocator::InfoHash { hash, file_idx: None } => hash.clone(),
            SourceLocator::DirectUrl { url, .. } => format!("url:{}", key_hash(url)),
        }
    }
}
