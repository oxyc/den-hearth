# Security policy

## Reporting a vulnerability

Report it privately through GitHub's security advisories: on this repository, open **Security › Report a
vulnerability** (<https://github.com/oxyc/den-hearth/security/advisories/new>). Please do not open a public issue,
pull request or discussion for it.

Say what an attacker can do, through which route or setting, and how to reproduce it. A proof of concept against
a node of your own (`cargo run -p den-hearth`, or the image) is ideal; do not test against anyone else's node. Den
is maintained by one person, so allow a few days for a first reply. Fixes land on `main` and ship in the next
release; only the latest release is supported.

## Threat model

A node is run by one household for its own members, usually on a home network with selected routes published
over HTTPS. The household is trusted; anyone else who can reach the node is not. [docs/SEALED-CONFIG.md](docs/SEALED-CONFIG.md)
is the full design. In short:

- **Install configs are sealed.** An install's configuration (account tokens, addon URLs, provider keys) lives in
  its install URL, sealed in the browser to the node's X25519 public key. Only the node's private key
  (`CONFIG_KEY`, or `HEARTH_CONFIG_KEY` for the combined `/den` addon) opens it. With a key set, a plaintext config
  is refused, so every working install is one the configure page issued.
- **A leaked install link** is a bearer credential for that install. Whoever holds it can list and play streams,
  check availability, read the account line and use the subtitle and trailer members, all through that install's
  accounts. They cannot read the tokens or keys inside, change the config, or reach another install.
- **A leaked `/p/<ticket>`** grants one release through one install's account: starting that resolve and
  cancelling it, until the ticket expires (24 hours by default, `PLAY_TICKET_TTL_SECS`) or its install is revoked.
  No listing, no other release, no token.
- **Revocation is per install, not per ticket.** Put the install id (shown on the configure page and as
  `denInstallId` in the install's manifest) in `REVOKED_INSTALLS` (`HEARTH_REVOKED_INSTALLS` for `/den`), or raise
  `CONFIG_EPOCH` to refuse every install stamped below it. Both apply to that install's tickets too. Rotating the
  sealing key is not revocation: `CONFIG_KEYS_PREV` keeps old links opening on purpose. For a few minutes after a
  revocation a warm stream-list cache entry can still be read, but every play URL in it is refused.
- **A leaked sealing private key** opens every install sealed to it. Rotate the account tokens themselves, not
  only the key.
- **Without a sealing key** an install URL is its account token in plain base64url. That mode is for local
  development only.

## Scope

In scope is anything that lets someone without a valid install link or ticket act through a node, or lets a link
or ticket do more than the threat model above says. In particular:

- **Sealed install configs**: opening, forging or altering a sealed config; getting a node to accept a plaintext
  or scoped config it should refuse; getting an account token or provider key out of a node, its logs or its
  answers.
- **Play tickets**: forging one, using one for another release, or using one after it expired or its install was
  revoked.
- **Revocation**: a revoked install, one below `CONFIG_EPOCH`, or one with no install id under
  `REQUIRE_INSTALL_ID` still being served, beyond the cached-list window described above.
- **SSRF guards**: making a node fetch a loopback or private address, or a host outside its allowlist. Scout fetches
  the addon URLs an install names through a dial-time public-address guard (`crates/upstream`,
  `crates/scout/src/sources.rs`); Remux fetches stream lists only from `SCOUT_ORIGINS`; Subtitles checks its resync
  targets the same way.
- **Logs**: a token, key, source URL or info hash reaching a log line. Request and decision lines are meant to
  carry none of them.
- **Bounds**: holding a node past the fixed limits in the README's "Bounds" section with a handful of requests.
- **Release images**: a published image that is not the one its tag's CI built and signed.

## Out of scope

- What an install link or ticket is documented to grant, including the cached-list window after a revocation.
- A node run without a sealing key, without HTTPS, or exposed to the internet without access controls.
- Flaws in upstream addons, debrid services, yt-dlp or ffmpeg themselves; report those upstream. A way to make a
  node hand them attacker-controlled input unsafely is in scope.
- Volumetric denial of service.
