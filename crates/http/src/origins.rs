//! Origin allowlists read from the environment (`SCOUT_ORIGINS`, `SUBTITLE_ORIGINS`, `WEB_ORIGINS`, …): a
//! comma-separated list of bare `scheme://host[:port]` origins. An entry with a path, query, fragment or credentials
//! is said once and skipped, never widened into one that would match more than the operator wrote.
//!
//! Two readings, kept apart on purpose because their callers compare differently:
//! - [`parse_list`] normalises through a URL parser into an [`Origin`], the scheme's default port filled in, so
//!   `http://h` and `http://h:80` are one origin.
//! - [`parse_exact_list`] keeps each entry as written, lower-cased and without trailing slashes, for a caller that
//!   compares it against `scheme://authority` text, where `http://h` and `http://h:80` stay different.

use url::Url;

/// A plain http(s) origin: scheme, lower-cased host, and explicit port.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Origin {
    pub scheme: String,
    pub host: String,
    pub port: u16,
}

impl std::fmt::Display for Origin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}://{}:{}", self.scheme, self.host, self.port)
    }
}

/// The origin of a plain http(s) URL. A URL carrying credentials has none: `http://ok-host@evil/` is a request to
/// `evil`, and nothing here should ever read it otherwise.
pub fn of(url: &Url) -> Option<Origin> {
    if !matches!(url.scheme(), "http" | "https") || !url.username().is_empty() || url.password().is_some() {
        return None;
    }
    Some(Origin {
        scheme: url.scheme().to_string(),
        host: url.host_str()?.to_ascii_lowercase(),
        port: url.port_or_known_default()?,
    })
}

/// One bare origin, URL-normalised: no path but `/`, no query, no fragment, no credentials.
pub fn parse(s: &str) -> Option<Origin> {
    Url::parse(s)
        .ok()
        .filter(|u| u.path() == "/" && u.query().is_none() && u.fragment().is_none())
        .and_then(|u| of(&u))
}

/// The list in `raw` (the value of `var`), each entry URL-normalised (`parse`).
pub fn parse_list(var: &str, raw: &str) -> Vec<Origin> {
    entries(var, raw, parse)
}

/// The list in `raw` (the value of `var`), each entry kept as written: lower-cased, trailing slashes dropped, and
/// admitted only as `http(s)://<authority>` with no path, query, fragment or credentials.
pub fn parse_exact_list(var: &str, raw: &str) -> Vec<String> {
    entries(var, raw, parse_exact)
}

fn parse_exact(s: &str) -> Option<String> {
    let o = s.trim_end_matches('/').to_ascii_lowercase();
    let ok = o.split_once("://").is_some_and(|(scheme, host)| {
        matches!(scheme, "http" | "https") && !host.is_empty() && !host.contains(['/', '?', '#', '@'])
    });
    ok.then_some(o)
}

fn entries<T>(var: &str, raw: &str, parse: impl Fn(&str) -> Option<T>) -> Vec<T> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter_map(|s| {
            let parsed = parse(s);
            if parsed.is_none() {
                eprintln!(
                    "warning: {var} entry {s:?} is not an http(s) origin (scheme://host[:port]); skipping it"
                );
            }
            parsed
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_readings_admit_only_bare_http_origins_and_differ_only_in_normalisation() {
        let raw = " http://192.0.2.20:8080/ , HTTPS://Scout.Example.com, http://h:80, http://h,\
                   http://x/path, http://x/?q=1, http://x#f, http://u@x, ftp://y, h:8080, not a url,, ";
        assert_eq!(
            parse_list("T", raw).iter().map(ToString::to_string).collect::<Vec<_>>(),
            ["http://192.0.2.20:8080", "https://scout.example.com:443", "http://h:80", "http://h:80"],
        );
        assert_eq!(
            parse_exact_list("T", raw),
            ["http://192.0.2.20:8080", "https://scout.example.com", "http://h:80", "http://h"],
        );
        let with_credentials = Url::parse("http://ok-host@evil/").unwrap();
        assert_eq!(of(&with_credentials), None);
    }
}
