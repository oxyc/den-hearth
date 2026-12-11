# Sealed config, install ids, revocation and play tickets

How an installed addon URL carries its configuration, what keeps account tokens out of it, how one install is
refused, and what a leaked URL grants. Everything here is read from the code: `crates/seal` (segment, keys,
install id, revocation), `crates/hearth/src/den.rs` (the Den addon), `crates/scout/src/ticket.rs`,
`crates/scout/src/play.rs` and `crates/scout/src/config.rs`.

Environment variable names are given as the service reads them (`CONFIG_KEY`). In Hearth's shared environment
(`selfhost/.env`) each service's variables carry its prefix: `SCOUT_CONFIG_KEY`, `REEL_CONFIG_KEY`,
`SUBS_CONFIG_KEY`. The combined Den addon has its own `HEARTH_*` variables, below.

## The config segment

An installed addon URL is `<base>/<segment>/manifest.json`, and every resource path follows the same segment
(`/den/<segment>/stream/...`). The segment is the install's configuration, base64url-encoded without padding:

```text
segment = base64url( 0x01 || crypto_box_seal(config_json) )     sealing on
segment = base64url( config_json )                              no key: plaintext
```

`crypto_box_seal` is libsodium's anonymous sealed box to an X25519 public key: `ephemeral_pub(32) || box`. The
first byte of the decoded segment tells the two apart (`0x01` is sealed; plaintext JSON starts with `{`, 0x7b).
The browser seals with the bundle in `crates/hearth/src/den_seal.js`; the server opens with the private key.
A segment longer than 16 KiB (`MAX_CONFIG_BLOB` in Scout) is refused before it is decoded.

Opening fails closed (`den_seal::open_segment`):

| Segment | Keyring | Result |
|---|---|---|
| sealed | none | refused |
| sealed | none of the keys opens it | refused |
| sealed | a key opens it | read |
| plaintext | set | refused (`plaintext config while sealing is on`) |
| plaintext | none | read |

With a key set, a plaintext config is never accepted. The public key is public (below), so a plaintext config
could be minted by anyone; refusing it is what makes every working install one the configure page issued.

A refused segment answers `400 {"error":"bad_config"}` on the manifest and on every resource. The log line, not the
wire, says why (undecodable, plaintext, revoked, epoch too old, no install id).

### What the JSON holds

The combined Den addon's config is one object with the install's identity at the top and a member per service:

```json
{"iid": "<22 chars>", "ep": 0, "scout": {...}, "subs": {...}, "reel": {...}, "addons": [...]}
```

- `scout`: the debrid account token(s) (`debrid: [{service, token}]`), indexers, household stream-addon URLs
  (`sources`), filters and the result cap.
- `subs`, `reel`: each service's own settings and provider keys.
- `addons`: generic addons the install reads, each `{authority, url}`; the URL is whatever the user pasted, which
  may itself carry that addon's own credentials.

A service reads its member as though it were its own config, with the top-level `iid` and `ep` copied in. A member
cannot name an install of its own: any `iid`/`ep` inside it (in any letter case) is dropped. An install must have at
least one member or one addon, and each member must be a config its service accepts, or the whole config is refused.

The config also carries an optional `scope`. `availability` is the read-only scope a browser holds: it answers the
availability batch and the manifest, and every route that lists or plays streams answers `403 out_of_scope` for
it, unless the request carries Remux's service key (`X-Den-Remux-Key`, compared in constant time; never accepted
while Remux's key is unset). A scope is honoured only on a sealed config: a plaintext config with a scope is
refused, because the plaintext would hand its holder the token the scope exists to withhold.

## The sealing key

`CONFIG_KEY` is a base64 32-byte X25519 private key (std or URL-safe base64, padding optional). Generate one with
`head -c 32 /dev/urandom | base64`. Back it up: with it lost, every sealed install fails to open.

- `CONFIG_KEYS_PREV` is a comma-separated list of prior private keys, tried in order after the current one.
  Installs sealed to an old key keep opening, so the key can be rotated. A malformed prior entry is skipped with a
  warning; a malformed current key refuses every config (`503 config_key_invalid`, `/health` degraded).
- No `CONFIG_KEY`: sealing is off and plaintext is the only form there is. Fine for local development, never for
  an install that holds a debrid token.

### The Den addon's key and `/den/config-key`

Hearth's combined addon has its own ring: `HEARTH_CONFIG_KEY` and `HEARTH_CONFIG_KEYS_PREV`. When
`HEARTH_CONFIG_KEY` is unset, the ring is derived from Scout's: HKDF-SHA256 over each of Scout's private keys, with
info `den-hearth/den-addon/config-key/v1`, one for one and in order. The derived keys differ from Scout's, so
neither addon opens the other's configs, and the Den key rotates with Scout's.

`selfhost/init.sh` generates `HEARTH_CONFIG_KEY` together with `SCOUT_CONFIG_KEY`, `REEL_CONFIG_KEY` and
`SUBS_CONFIG_KEY`, so a new node seals its Den installs with a key of its own. A node whose `.env` was written by an
older `init.sh` has no `HEARTH_CONFIG_KEY` and seals them with the key derived from `SCOUT_CONFIG_KEY`: losing or
changing that key breaks installed Den URLs too. Setting `HEARTH_CONFIG_KEY` on such a node
moves the addon to a key of its own, which orphans every install sealed under the derived ring unless
`HEARTH_CONFIG_KEYS_PREV=scout` is set: `scout` names the derived ring (its private half is written nowhere, so it
cannot be copied). `HEARTH_CONFIG_KEY` equal to Scout's key is allowed but warned about at startup, as each key
would open the other's configs.

`GET /den/config-key` returns what the configure page seals to:

```json
{"key": "<standard base64 of the current X25519 public key>", "epoch": 0}
```

It is public (`Cache-Control: public, max-age=300`). With sealing off it is `404 {"error":"no_key","epoch":N}`;
with a malformed key `503 config_key_invalid`. The startup line `den addon at /den — sealed=… key=…` shows what is in
force; `key` is `own`, `derived from scout`, `none`, or an `invalid` variant, never key material.

## Install id and epoch

The configure page mints, per install, a 22-character install id (`iid`): 16 random bytes, base64url, unpadded.
Decoding is strict, so each id has exactly one spelling and a revocation entry cannot be dodged by re-encoding.
It stamps the epoch (`ep`) it read from `/den/config-key`, so a link is not born revoked. The install id is shown
on the page, appears as `denInstallId` in the manifest of a configured install, and is never logged for an admitted
install (a revoked one is logged cut to six characters).

## Revocation

Two independent checks, applied to every config segment and to every play ticket (a ticket carries its install's
`iid` and `ep`):

| Variable | Effect |
|---|---|
| `REVOKED_INSTALLS` | Comma-separated install ids refused outright. Kills one leaked link. A malformed entry is skipped with a warning. |
| `CONFIG_EPOCH` | Refuses every config whose `ep` is below it (default 0, maximum 2147483647). A value that is not an integer in range is warned about and enforced as 0, never as "refuse everything". New installs stamp the current epoch. |
| `REQUIRE_INSTALL_ID` | Any value but empty or `0`: refuses a config with no `iid`, which is every link built before ids existed (those cannot be named, and raising the epoch would also refuse links minted since). Does not apply to scoped configs, which are minted separately and may carry no id. |

For the Den addon the same three are `HEARTH_REVOKED_INSTALLS`, `HEARTH_CONFIG_EPOCH` and
`HEARTH_REQUIRE_INSTALL_ID`; they replace each service's own for requests under `/den`.

Order of checks: named id, then epoch, then missing id. A revoked install gets the same answer as an undecodable
config. Rotating the sealing key is not revocation: `CONFIG_KEYS_PREV` keeps old links opening on purpose.

One gap to know about: a warm stream-list cache hit opens no config, so for a few minutes after a revocation an
install can still read a list it already had cached. Every play URL in that list is refused.

## Play tickets

With a key set, a stream list names its play URLs `/p/<ticket>` instead of repeating the config segment in every
entry. A ticket stands in for both the config segment and the legacy play token, and is minted for one release:

```text
ticket = base64url( nonce(24) || XChaCha20-Poly1305(K_play, payload) )
K_play = HKDF-SHA256(ikm = the sealing private key, info = "den-scout/play/v1")
```

The Den addon's handler uses its own info string, `den-hearth/den-addon/play/v1`, so a Den ticket never opens on
Scout's routes and the reverse, even when the two keys are equal. One AEAD key is derived per ring key; tickets are
minted with the current key and opened with any. Without a key, tickets are off and play URLs use the legacy
`/<config>/play/<token>` form, where the token is `base64url({"h": infohash, "f": file, "s": season, "e": episode})`
with the debrid token riding in the config segment.

The encrypted payload holds what one resolve needs and nothing else of the config (no filters, no indexers):

| Key | Content |
|---|---|
| `h`, `f`, `s`, `e` | the release's info-hash (32 to 40 lowercase letters or digits), optional file index, season, episode |
| `d` | the debrid accounts as `[service, token]`, in config order |
| `x` | expiry, unix seconds |
| `i`, `p` | install id and epoch, so revocation applies to tickets |
| `scope` | `availability` or absent, carried over from the config |
| `z` | the release size the indexer reported, if any |
| `rt`, `tt` | release title and title id, for decision log lines only |

**A ticket is a bearer credential.** The debrid token inside is encrypted, so the holder cannot read it, but nobody
else needs to prove anything: `GET /p/<ticket>` resolves the release through that account for whoever sends it,
until the ticket expires or its install is revoked.

- Lifetime: `PLAY_TICKET_TTL_SECS`, default 86400 (24 hours). It has to outlast a stream list a client may keep
  using for up to three times `LIST_TTL_SECS` plus the longest viewing session; startup warns when it does not.
- An expired ticket answers `410 ticket_expired` (an old stream list: fetch the list again). A ticket that does not
  open, or whose install is revoked, answers `400 bad_ticket`.
- `DELETE /p/<ticket>` cancels (or, with `?op=reannounce`, reannounces) the release the ticket names, on stores
  that support it.
- The legacy `/<config>/play/<token>` route closes at `LEGACY_PLAY_UNTIL` (RFC 3339) while tickets are on.

Tickets cannot be revoked one by one. Revoke the install (`REVOKED_INSTALLS`), raise the epoch, or rotate the
sealing key and drop the old one from `CONFIG_KEYS_PREV` (which also invalidates every install sealed to it).

## What a leaked URL or ticket grants

**A leaked config URL** (`<base>/<segment>/manifest.json` or any path under the segment) is a bearer credential for
that install. The holder cannot read the sealed contents, since only the server's private key opens them, but can
make the server act on them:

- list streams, resolve and play releases, and check availability through the install's debrid account (spending
  its add slots and allowance), unless the config is `availability`-scoped;
- read the account line (`/<config>/account`) and cancel or reannounce adds;
- use the install's subtitle and trailer members with its provider keys (searching, translating, resolving);
- see the install id in the manifest.

It does not reveal the debrid token or provider keys to the holder, does not change the config, and does not reach
other installs. It stays valid until the install is revoked, its epoch falls below `CONFIG_EPOCH`, or every key
that opens it is removed.

**A leaked play ticket** grants one release, through one install's account, until it expires (24 hours by default)
or the install is revoked: the holder can start that resolve and be redirected to the debrid direct link, and can
cancel that add. It grants no listing, no other release, and no access to the account's token.

**A plaintext config URL** (sealing off) is the account token in clear text, base64url-encoded: whoever sees the
URL, including in logs, proxies and browser history, has the debrid account. Treat any URL as a bearer credential
and do not expose a node to the internet without HTTPS and access controls.

**A leaked sealing private key** opens every config and derives every ticket key for installs sealed to it: rotate
the debrid tokens themselves, not just the key. Moving to a new key (with the old in `CONFIG_KEYS_PREV`) does not
protect installs already exposed.

The server never logs the account token: request lines are redacted, and a debrid request error carries no URL
(a debrid request's URL carries the account key).
