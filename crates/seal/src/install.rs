use std::borrow::Borrow;
use std::collections::HashSet;

use base64::Engine;
use crypto_box::aead::{rand_core::RngCore, OsRng};

/// An install id as /den/configure mints it: 16 random bytes, base64url, unpadded, 22 characters. Decoding is
/// strict (no padding, no non-zero trailing bits), so each id has exactly one spelling and a
/// `REVOKED_INSTALLS` entry cannot be dodged by re-encoding the same bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InstallId(String);

impl InstallId {
    pub const BYTES: usize = 16;
    pub const LEN: usize = 22;

    /// A fresh id for a server-minted install (the configure page uses the browser RNG for the same 16 bytes).
    pub fn random() -> InstallId {
        let mut bytes = [0u8; Self::BYTES];
        OsRng.fill_bytes(&mut bytes);
        InstallId(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
    }

    pub fn parse(s: &str) -> Option<InstallId> {
        let ok = s.len() == Self::LEN
            && base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(s)
                .is_ok_and(|b| b.len() == Self::BYTES);
        ok.then(|| InstallId(s.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for InstallId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

/// Ceiling on an epoch (`CONFIG_EPOCH` and a config's `ep`), so it always fits an `int` in the Go addon and
/// a config cannot carry an absurd one.
pub const MAX_EPOCH: u64 = i32::MAX as u64;

/// A config's install identity as its wire fields gave them (`iid`, `ep`), validated: `Some((iid, ep))` with an
/// absent `ep` read as 0, or `None` when either is malformed, which makes the whole config malformed. A
/// malformed id is refused rather than dropped: admitting it would leave an install no `REVOKED_INSTALLS` entry
/// can ever name.
pub fn install_identity(iid: Option<String>, ep: Option<u64>) -> Option<(Option<String>, u64)> {
    if iid.as_deref().is_some_and(|iid| InstallId::parse(iid).is_none()) {
        return None;
    }
    let ep = ep.unwrap_or(0);
    (ep <= MAX_EPOCH).then_some((iid, ep))
}

/// The warning sink `Revocation::from_env` uses: a `warning: ` line on stderr.
pub fn warn_on_stderr(m: &str) {
    eprintln!("warning: {m}");
}

/// Which installs are refused (see `docs/SEALED-CONFIG.md`). Naming an install id kills one leaked link; raising the
/// epoch kills every link stamped before it. Neither touches the sealing key, and rotating that key would
/// not do this: `CONFIG_KEYS_PREV` keeps links sealed to the old key opening on purpose.
#[derive(Debug, Clone, Default)]
pub struct Revocation {
    revoked: HashSet<InstallId>,
    epoch: u64,
    /// `REQUIRE_INSTALL_ID`: refuse a config with no install id, which is every link built before ids
    /// existed. Those can't be named, and raising the epoch would also refuse the links minted since,
    /// which carry the same epoch.
    require_iid: bool,
}

impl Revocation {
    /// `parse`, with a warning printed on stderr.
    pub fn from_env(revoked: &str, epoch: Option<&str>) -> Revocation {
        Revocation::parse(revoked, epoch, &warn_on_stderr)
    }

    /// From a service's variables: `<prefix>REVOKED_INSTALLS` and `<prefix>CONFIG_EPOCH` through `parse`, and
    /// `<prefix>REQUIRE_INSTALL_ID`, on for any value but empty or exactly `0`. `get` is the service's own
    /// lookup, and whatever it does to a value (trimming, say) carries through: `None` and `""` both read as
    /// unset.
    pub fn from_vars(prefix: &str, get: impl Fn(&str) -> Option<String>, warn: &dyn Fn(&str)) -> Revocation {
        let var = |name: &str| get(&format!("{prefix}{name}"));
        let revocation = Revocation::parse(
            &var("REVOKED_INSTALLS").unwrap_or_default(),
            var("CONFIG_EPOCH").as_deref(),
            warn,
        );
        revocation.requiring_install_id(var("REQUIRE_INSTALL_ID").is_some_and(|v| !v.is_empty() && v != "0"))
    }

    /// From `REVOKED_INSTALLS` (comma-separated install ids) and `CONFIG_EPOCH` (default 0). A malformed
    /// entry is skipped with a warning: no config that decodes can carry it, so it could never match. An
    /// epoch that is not an integer from 0 to `MAX_EPOCH` is said loudly and enforced as 0 (refusing every
    /// install over a typo would take the addon down); the startup line's `epoch=` shows the value in force.
    pub fn parse(revoked: &str, epoch: Option<&str>, warn: &dyn Fn(&str)) -> Revocation {
        let mut ids = HashSet::new();
        for entry in revoked.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            match InstallId::parse(entry) {
                Some(id) => {
                    ids.insert(id);
                }
                None => warn(&format!(
                    "skipping a malformed REVOKED_INSTALLS entry (want a {}-character install id)",
                    InstallId::LEN
                )),
            }
        }
        let epoch = match epoch.map(str::trim).filter(|e| !e.is_empty()) {
            None => 0,
            Some(raw) => match raw.parse::<u64>() {
                Ok(n) if n <= MAX_EPOCH => n,
                _ => {
                    warn(&format!(
                        "CONFIG_EPOCH={raw:?} is not an integer from 0 to {MAX_EPOCH} — enforcing epoch 0, so \
                         no config is refused by epoch"
                    ));
                    0
                }
            },
        };
        Revocation { revoked: ids, epoch, require_iid: false }
    }

    /// Also refuse configs that carry no install id (`REQUIRE_INSTALL_ID`).
    pub fn requiring_install_id(mut self, on: bool) -> Revocation {
        self.require_iid = on;
        self
    }

    pub fn revoked_count(&self) -> usize {
        self.revoked.len()
    }

    pub fn is_revoked(&self, iid: &str) -> bool {
        self.revoked.contains(iid)
    }

    pub fn requires_install_id(&self) -> bool {
        self.require_iid
    }

    /// The oldest epoch still admitted — what /den/configure stamps into a new link.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Whether the install with this id and epoch is still admitted — asked of a config, and of a signed
    /// play link bound to one. In this order: the id (the more specific answer), the epoch, then the
    /// missing id.
    pub fn check(&self, iid: Option<&str>, ep: u64) -> Result<(), Rejected> {
        self.check_with(iid, ep, false)
    }

    /// `check` for a SCOPED config, which is minted separately from the install and may carry no id:
    /// `REQUIRE_INSTALL_ID` does not apply, named revocation and the epoch still do.
    pub fn check_scoped(&self, iid: Option<&str>, ep: u64) -> Result<(), Rejected> {
        self.check_with(iid, ep, true)
    }

    fn check_with(&self, iid: Option<&str>, ep: u64, scoped: bool) -> Result<(), Rejected> {
        if let Some(iid) = iid.filter(|iid| self.revoked.contains(*iid)) {
            return Err(Rejected::Revoked { iid_prefix: iid.chars().take(6).collect() });
        }
        if ep < self.epoch {
            return Err(Rejected::EpochTooOld { ep, epoch: self.epoch });
        }
        if self.require_iid && iid.is_none() && !scoped {
            return Err(Rejected::NoInstallId);
        }
        Ok(())
    }
}

/// Why a config segment was not accepted. Every variant gets the same answer on the wire; the difference
/// is for the log only, and nothing here is a credential: a revoked id is kept to its first six
/// characters, and an admitted install's id never gets this far.
#[derive(Debug, PartialEq, Eq)]
pub enum Rejected {
    Undecodable,
    /// A plaintext config while sealing is on: every install `/den/configure` issues is sealed then.
    Plaintext,
    Revoked {
        iid_prefix: String,
    },
    EpochTooOld {
        ep: u64,
        epoch: u64,
    },
    NoInstallId,
}

impl std::fmt::Display for Rejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Rejected::Undecodable => f.write_str("config does not decode"),
            Rejected::Plaintext => f.write_str("plaintext config while sealing is on"),
            Rejected::Revoked { iid_prefix } => write!(f, "install revoked (iid={iid_prefix}…)"),
            Rejected::EpochTooOld { ep, epoch } => {
                write!(f, "install epoch too old (ep={ep} < CONFIG_EPOCH={epoch})")
            }
            Rejected::NoInstallId => f.write_str("no install id (REQUIRE_INSTALL_ID is on)"),
        }
    }
}
