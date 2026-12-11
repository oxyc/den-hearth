# den-hearth

Den is a film and series app for Apple TV, iPhone, iPad, the browser and smart TVs. It is a client for your own
Stremio-compatible sources: Den ships no content and no sources, and plays only from the addons you configure.
**den-hearth is the node you run at home**: it reads the Stremio addons you name, ranks and plays their streams,
and adds trailers, subtitles and a remux for browsers. Den installs it as a single Stremio addon, `/den`.

| Repository | What it is |
|---|---|
| [den-edge](https://github.com/oxyc/den-edge) | Den Web (browser and smart-TV app) and the relay that syncs a household's encrypted library |
| **den-hearth** (this one) | the self-hosted media node: streams from your addons, trailers, subtitles, remux |
| [den-atlas](https://github.com/oxyc/den-atlas) | the dataset addon: search, browse rows and "more like this" |
| [den-dataset](https://github.com/oxyc/den-dataset) | builds the discovery dataset den-atlas serves |
| [den-core](https://github.com/oxyc/den-core) | the shared library and sync rules, in Rust, for the Apple apps and Den Web |
| [den-spec](https://github.com/oxyc/den-spec) | the wire formats and test vectors the others are held to |
| [den-mcp](https://github.com/oxyc/den-mcp) | the MCP server that lets an assistant search Den and, with consent, queue library changes |

## What it does

den-hearth is one container that runs four services behind a single Stremio addon, `/den`:

- **Scout** lists and ranks streams from the Stremio-compatible addons you name, and plays the one you pick. If
  you add a debrid account, torrent sources play through it; direct-link sources need none.
- **Reel** finds trailers and serves them so they play inline.
- **Subtitles** searches, translates and re-times subtitles.
- **Remux** repackages a release as HLS (with optional GPU transcoding) so a browser can play it.

**Bring your own Stremio addons.** den-hearth ships no content and no sources. You paste the addon links you
already use into its configure page, and it reads only those. Your configuration (addon links, account tokens,
provider keys) is sealed in the browser to the node's public key and carried in the addon URL; see
[docs/SEALED-CONFIG.md](docs/SEALED-CONFIG.md).

## Quickstart

You need Docker Compose (or Podman Compose) on an always-on machine. From a checkout of this repository:

```sh
# Replace the address with the stable address of the machine that runs den-hearth.
HEARTH_PUBLIC_BASE_URL=http://192.0.2.20:8090 sh selfhost/init.sh
docker compose --env-file selfhost/.env -f selfhost/compose.yaml up -d
curl http://localhost:8090/health
```

`init.sh` writes `selfhost/.env` with fresh keys; back that file up, because losing the keys invalidates every
installed addon URL. Then open `http://<host>:8090/den/configure`, paste your addon links (and, optionally, a
debrid account, subtitle and trailer keys), and copy the addon URL it gives you. Storage, HTTPS, Chromecast and
GPU notes are in [Self-host den-hearth](selfhost/README.md).

## Install in Stremio

Paste the addon URL (`<your node>/den/<config>/manifest.json`) into the addon search box of Stremio, or open it in
Den. The Configure button of an installed addon opens the same configure page.

- A Stremio client must be able to reach the node at the address in the URL, so `localhost` only works on the
  machine that runs it.
- **Stremio Web needs HTTPS.** A page served over HTTPS does not load addons over plain HTTP, so put a TLS reverse
  proxy in front of the node (the self-hosting guide has a Caddy example) and set `HEARTH_PUBLIC_BASE_URL` to the
  `https://` origin before you generate the URL. Stremio's apps and Den accept plain HTTP on a trusted home
  network.
- Do not expose the port to the internet without HTTPS and access controls: an addon URL is a bearer credential
  even though its contents are sealed.

To work on it, see [CONTRIBUTING.md](CONTRIBUTING.md); to report a vulnerability, [SECURITY.md](SECURITY.md). How
the code got here is in [docs/HISTORY.md](docs/HISTORY.md).

## What is inside

Scout (stream addon), Reel (trailers, yt-dlp + ffmpeg), Subtitles and Remux (HLS remux and transcode) in one
process and one runtime.

The optional Apple TV wake/launch sidecar is documented in [`controller/README.md`](controller/README.md). It is a
separate Python/pyatv process because Companion discovery must reach the physical LAN; it never handles media.

```
crates/
  scout/      den-scout      library
  reel/       den-reel       library
  subtitles/  den-subtitles  library
  remux/      den-remux      library
  hearth/     den-hearth     the combined binary
```

Each service is a library; hearth is every service's server.

## Scout behaviour

- **`?fresh=1` on a stream list** is a viewer asking to look again: an episode out earlier than TMDB says, a list
  that came back empty a minute ago. `GET /<config>/stream/...?fresh=1` skips the held list and every indexer's kept
  answer, asks each indexer, and caches the result as any other build, so the next plain request is served the
  rebuilt list; the response carries the normal `Cache-Control`. One such rebuild per list (title, config, origin
  and variant) per 30 seconds, from a ledger of at most 4096 lists filled only once the config opens: inside that
  window the request is answered like a plain one. `X-Den-Fresh` (exposed to browsers) says which, `rebuilt` or
  `limited`, and `Server-Timing` leads with `fresh;desc=rebuilt` on a rebuild. A client must not cache a fresh
  request's answer in front of Scout; a Scout without this ignores the parameter. On `/play`, `?fresh=1` is a
  different thing: it drops a minted link the client could not open.
- **A play answered `503 {"error":"store_unavailable","service":…}` names what is refused in `scope`**, on `/p/<ticket>`,
  its `?probe=1` and the cancel route alike. `"release"` is positively about this one release (the store created
  the torrent and then denied holding it, or answered a 4xx other than 401, 403 and 429): another release may play
  at once, so a client moves to the next cached one instead of waiting. `"account"` is everything else: a rejected
  key (401, 403, fresh or remembered), the add rate limit (429, applied per account) and a service outage (5xx), so
  every release fails the same way and moving on gains nothing. A refusal whose cause cannot be recovered is
  `"account"`, the safe side; a remembered per-release backoff keeps no status, so only the denied-holding one reads
  `"release"` once remembered. `Retry-After` is the same either way (the backoff window), and a client that
  predates `scope` reads `error` and the status as before.

## Run

For a ready-to-use Docker Compose deployment, selective services, persistent cache defaults, LAN HTTP Chromecast
setup, HTTPS options, and Mac/Raspberry Pi notes, see **[Self-host den-hearth](selfhost/README.md)**.

```
cargo run -p den-hearth        # listens on :8090, and on the four ports below
```

You need `ffmpeg` (Reel, Subtitles, Remux), `yt-dlp` (Reel) and `alass` (Subtitles) on the path, as for the
standalone services. Scout needs nothing outside the binary.

## Container image

One image, `den-hearth`, holds all four services. It is
Debian trixie-slim (Reel's yt-dlp needs Python, while deno and MP4Box are glibc builds) with:

| Tool | For | Source |
|---|---|---|
| `den-hearth` | the binary, built with cargo-chef so dependencies are a cached layer | this workspace |
| `ffmpeg` | Reel (mux, cropdetect) and Subtitles (audio decode for sync): broad software input support, only the output/filter/protocol surface they use | checksummed source, `FFMPEG_VERSION` / `FFMPEG_SHA256` |
| `ffmpeg-remux` | Remux: minimal source build, VAAPI, checksummed tarball | `FFMPEG_VERSION` / `FFMPEG_SHA256` |
| `intel-media-va-driver-non-free` | Remux's GPU transcode (UHD 630, driver `iHD`), amd64 only. The free package has no bitrate-controlled encode (CQP only) and no `scale_vaapi` kernels, so the non-free component is enabled for this one install | apt |
| `yt-dlp` zipapp, `deno`, `python3` | Reel's extractor and its resident resolver | pinned versions, SHA-256 checked |
| `MP4Box` + `libgpac` | Reel's `clap` box | GPAC pinned to a commit |
| `alass` | Subtitles' aligner | `cargo install --locked`, pinned |

Both ffmpegs are built from the same pinned source and updated by changing one version/checksum pair. Do not narrow
the software build's decoders or parsers from a sample of current releases: Subtitles may meet any audio codec a
guest's release carries. Its container list covers normal video releases while deliberately excluding playlist and
network-aware demuxers; only Reel/Subtitles' required muxers, encoders, filters and protocols are enabled. The e2e
target is the compatibility gate for changes to that line, including alass's otherwise easy-to-miss raw `s16le`
subprocess call.

It runs as uid/gid 65532 (`nonroot`) with `/cache/{scout,reel,subs,remux}` owned by it and `VOLUME /cache`. It
exposes 8090 (`PORT`) and the four legacy ports 8080, 8092, 8093 and 8095 (see Listeners). `HEALTHCHECK` polls `/health` every 5 minutes. The release number is `VERSION`, passed
as `DEN_VERSION` (the services report it); it is deliberately not in any `Cargo.toml`.

```
docker build --platform linux/amd64 --build-arg DEN_VERSION="$(cat VERSION)" -t den-hearth:local .
docker run --rm -p 8090:8090 -p 8080:8080 -p 8092:8092 -p 8093:8093 -p 8095:8095 den-hearth:local
curl localhost:8090/health
curl localhost:8090/den/manifest.json
curl localhost:8090/den/configure
curl localhost:8090/remux/health
curl localhost:8095/remux/health       # Remux
docker run --rm --entrypoint ffmpeg-remux den-hearth:local -hwaccels
```

`docker buildx bake` builds the same image from `docker-bake.hcl`; `docker buildx bake e2e` runs Remux's `#[ignore]`d
end-to-end tests against the image's own `ffmpeg-remux`, plus Reel/Subtitles' crop, merge, HTTP relay, raw-sync and
14-codec decode matrix against the image's own software `ffmpeg`. A transcode needs the GPU: pass `--device /dev/dri` and add
the host's `render` gid with `--group-add` (the old `den-remux` quadlet did the same).

On a host with a GPU, `scripts/probe-image.sh` also runs Remux's real encode (`h264_vaapi` with `-b:v/-maxrate/-bufsize`,
after `scale_vaapi`) on a six-frame clip, and by hand it is:

```
docker run --rm -i --device /dev/dri/renderD128 --group-add "$(stat -c %g /dev/dri/renderD128)" \
  --entrypoint ffmpeg-remux den-hearth:local -hide_banner -loglevel error \
  -hwaccel vaapi -hwaccel_device /dev/dri/renderD128 -hwaccel_output_format vaapi -f matroska -i pipe:0 -map 0:V:0 \
  -vf scale_vaapi=w=256:h=144:format=nv12 -c:v h264_vaapi -profile:v high -level:v 4.1 \
  -b:v 4000000 -maxrate 6000000 -bufsize 8000000 -frames:v 6 -f mp4 -movflags frag_keyframe+empty_moov pipe:1 \
  < crates/remux/testdata/gpu-probe.mkv > /dev/null
```

Remux runs the same encode once at start-up; if it fails, transcoding is off and `/remux/health` says
`transcode_unavailable` with ffmpeg's reason in the startup log. `ffmpeg -h encoder=h264_vaapi` listing the encoder
proves nothing: the free `intel-media-va-driver` lists it and then fails with "Driver does not support any RC mode".

**Licences.** ffmpeg (GPL build), alass (GPL-3.0), `ffmpeg-remux` (LGPL-3.0) and GPAC (LGPL-2.1) are not MIT.
`THIRD-PARTY-NOTICES/` holds their licence texts, the exact upstream versions and sources, and a written source
offer; the image carries it at `/usr/share/doc/den-hearth/THIRD-PARTY-NOTICES/`. Bumping `FFMPEG_VERSION`,
`ALASS_VERSION`, `GPAC_VERSION` or `GPAC_COMMIT` in the `Dockerfile` means updating the table there too.

CI (`.github/workflows/`): `ci.yml` formats, lints and tests the workspace, runs the e2e stage, and on `main` builds,
probes (`scripts/probe-image.sh`) and scans an immutable candidate. `docker-publish.yml` promotes that digest on a
`v*` tag (cosign keyless signature, `:latest` last) and rebuilds the newest tag weekly without cache for Debian
security fixes. `ytdlp-update.yml` and `deno-update.yml` bump the checksummed downloads. `scripts/release.sh X.Y.Z`
publishes an already-merged version commit: it waits for that exact `main` commit's CI and only then tags it. When
`VERSION` needs to change, first run `scripts/release.sh --prepare X.Y.Z`; it opens the required version-only pull
request and stops. After that PR merges, update the checkout to `main` and run the publish command. Preparation never
tags or publishes a release, and publishing never writes or pushes directly to protected `main`.

## Routing

| Path | Goes to | The service sees |
|---|---|---|
| `/scout/...` | Scout transport/operations | `/...` (prefix removed; standalone install routes are 404) |
| `/reel/...` | Reel transport/operations | `/...` (prefix removed; standalone install routes are 404) |
| `/subs/...` | Subtitles transport/operations | `/...` (prefix removed; standalone install routes are 404) |
| `/remux/...` | Remux | unchanged (Remux already serves everything under `/remux`) |
| `/remux/metrics` | Remux | `/metrics` (its one route outside `/remux`) |
| `/den/...` | the Den addon: hearth, or the service a resource belongs to | see "The Den addon" |
| `/health` | hearth | all four side by side, below |
| `/metrics` | hearth | its own admission counters (see Bounds); needs `HEARTH_METRICS_TOKEN` (or `METRICS_TOKEN`), else 404 |
| anything else | hearth | 404 |

`/health` answers 200 with `{"status": "ok"|"degraded", "services": {"scout": {...}, "reel": {...}, "subs": {...},
"remux": {...}}}`, each entry being that service's own `/health` body. It is `degraded` when any service
says anything but `ok`. Each service's own `/health` and `/metrics` stay reachable under its prefix.

Scout's `debrid` block is also copied to the top level for `/den/health` clients. Its `state` is Scout's local
TorBox observation whenever one exists (`source: "local"`). A background observer reads TorBox's public status
page at most once every five minutes, outside every playback request, with a two-second deadline and a bounded
body. Its fixed-vocabulary result appears under `statusPage`; it is only the top-level state while no local call
has been observed (`source: "status_page"`). A failed refresh retains that snapshot for at most 30 minutes and
marks it stale after 10. Public green never clears a local failure, public red never refuses a play, and a
public-only outage does not make Hearth's own liveness `degraded`.

## The Den addon

One Stremio addon for what were three installs: one
manifest, one `/den/configure` and one sealed config holding a member per service — `scout` (streams), `subs`
(subtitles), `reel` (trailers) — with one install
id (`iid`) and epoch (`ep`) at the top. The manifest at `/den/<config>/manifest.json` declares only the members the
install has. Hearth answers the page, `/den/config-key` and both manifests; each resource goes to its service in
process (`crates/hearth/src/den.rs`), which reads its member with the code that reads its own config and mints its
links under `/den`, so they come back there and answer to the addon's revocation. The former service configure,
config-key, unconfigured manifest, and configured manifest routes are 404; descriptor and resource APIs remain for
the combined addon and internal transport.

An installed addon's `/den/<config>/configure` (its manifest URL with `manifest.json` replaced by `configure`, which
is where a stock Stremio client's Configure button goes) serves the same page as `/den/configure`, to whoever the
manifest admits; a config the manifest refuses gets the same `400 bad_config`. The page is not prefilled from the
opened config: it seals in the browser, and filling it would mean sending the account tokens back into the page in
clear. A form that opens empty has Scout's `DEFAULT_SOURCES` in its addon box, as a suggestion. The page offers no
indexers: a scout member it reopens from the browser's own storage is written back with the `indexers` it carried.

| Env | |
|---|---|
| `HEARTH_CONFIG_KEY`, `HEARTH_CONFIG_KEYS_PREV` | The addon's sealing key and prior keys. Unset: a ring derived from Scout's `CONFIG_KEY`/`CONFIG_KEYS_PREV` (HKDF), so a node that seals Scout seals this too and neither opens the other's configs or play tickets. Neither set: plaintext configs. A malformed key refuses every Den config (503 `config_key_invalid`). Play tickets are keyed with the addon's own HKDF info, so they stay apart from Scout's even if both keys are equal (hearth warns at startup when they are). |
| `HEARTH_REVOKED_INSTALLS`, `HEARTH_CONFIG_EPOCH`, `HEARTH_REQUIRE_INSTALL_ID` | The addon's revocation, as each service's `*_REVOKED_INSTALLS` etc. |
| `HEARTH_PUBLIC_BASE_URL` | The addon's links go under `<it>/den`; unset, under the request's origin and `/den`. |
| `HEARTH_MANAGED_PLAYBACK` | Enables the new `POST /den/<config>/playback` coordinator. It is off by default (the route is a concealed 404) so the full Edge and Web path can ship and be validated before activation. |

The startup line `den addon at /den — sealed=… key=…` shows what is in force.

**Moving from the derived key to one of its own breaks every Den install** unless the derived ring is kept: its
private half is never written anywhere, so it cannot be copied into `HEARTH_CONFIG_KEYS_PREV`. Name it instead —
`HEARTH_CONFIG_KEYS_PREV=scout` (beside any other prior keys) keeps installs sealed under the ring derived from
Scout's current and prior keys opening, for as long as Scout keeps those keys. Changing Scout's `CONFIG_KEY`
while the Den addon derives from it rotates the Den key with it: put Scout's old key in Scout's
`CONFIG_KEYS_PREV`, as for Scout's own installs.

`/den/_internal/validate/m/s/<blob>` is Reel's capability check for den-edge's LAN relay, on the Den addon's terms:
it validates only capabilities Reel minted for a Den install, as Reel's own route validates only Reel's.

When enabled, `/den/<config>/playback` accepts the current Remux play fields plus an `Idempotency-Key`. Hearth
derives Scout and Subtitles from that same combined config, chooses direct managed HLS only for a trusted Edge
request, and otherwise translates the existing Remux session into a response whose one required field is `url`.
A `"player": "cast"` request takes managed HLS only for a release its `playable` plays without converting the
video, since a Cast receiver plays TorBox's stream as it is; anything else goes to Remux.
It does not create an outer session. Responses are JSON with `Cache-Control: no-store`; completed retries are
held briefly in bounded memory so a lost response cannot create another Remux session. The 16 KiB command body
must arrive within 15 seconds, before Hearth creates any idempotency or finalization record. While TorBox is known
down for the install, the play is answered at once as Scout's play route answers it: 503
`{"error":"debrid_down","service":"torbox","reason":…}` with `X-Den-Degraded: debrid_down` and `Retry-After` to the
next recovery probe. While TorBox is slow, a failed play keeps its code and carries `X-Den-Degraded: debrid_slow`.

The same switch exposes the neutral playback-sessions v1 facade under
`/den/<config>/playback/capabilities`, `/playback/preparations` and `/playback/sessions`. Den-aware source
presentation includes an opaque, config-scoped `contentRef` beside each stable `sourceOptionId`; clients echo
those values and never receive provider, account, torrent or transport control fields. Every neutral request
carries the four version/client/locale headers from
[den-spec playback sessions v1](https://github.com/oxyc/den-spec/blob/main/wire/playback-sessions-v1.md).
Hearth keeps preparation, job, session, continuity, receipt and expiring delivery identities separate while the
existing managed-playback and Remux paths continue to own the actual work. The original exact
`POST /den/<config>/playback` contract remains available during the coordinated client rollout.

Hearth also owns the durable preparation-job graph at `/den/<config>/jobs`. Reads and commands carry
`X-Den-Client: native|web` and `X-Den-Client-Generation`; an incompatible native build receives Update Required
and a stale hosted build receives the one-shot reload response. Commands are durable and idempotent by `commandId`,
and expose only neutral request, reference and job records. Provider work, shared-work ownership and the stable
source-option selected for observation stay private; a ready job remains history rather than becoming a media URL
or playback capability.

The trusted Edge peer drives the one-way barrier at `/den/_internal/jobs/cutover`: `begin` fences the legacy
scheduler, the `edge` and `legacyScheduler` acknowledgements are persisted, and `commit` gives Hearth the named
final library-v4 revision plus its lease, rows and probe receipts. Hearth uses den-core's server-only conversion and
atomically installs the active marker and graph in `hearth-jobs.json` beside Scout's cache. Restarts roll a freezing
cutover forward and resume active/adopted work with the same job and operation records. Once freezing begins the
old scheduler cannot run; once active, `/wanted` replacement and public legacy provider-control mutations return
their permanent retired response.

For a trusted Edge request carrying a playback-receipt capability, a successful direct or Remux answer replaces
its end URL with a process-local `/den/_receipt/<capability>`. The player posts terminal position, duration and
completion evidence there; Hearth timestamps and seals it to the household's published assistant dropbox key,
then sends only the ciphertext to Edge. An empty POST or DELETE remains a plain session release and emits no
receipt. Receipt sessions are bounded, expire after seven days and survive neither a restart nor redeploy; see
[den-spec playback receipts v1](https://github.com/oxyc/den-spec/blob/main/wire/playback-receipts-v1.md).

Before the job cutover, `/den/<config>/wanted` keeps a season download looking for releases while no Den client is open
(`crates/hearth/src/wanted.rs`). The client holding the download lease `POST`s `{"items": [...]}`, one per wanted
row: its content key, IMDb id, season and episode, air date, the releases already tried, the row's search count and
when it ran out, and the two languages the ranking reads; no library key, title or history. A POST replaces the
install's list (empty clears it) and `GET` reads it; both answer each item as `searching` (with `nextAt`) or
`started` (with the stream Scout listed, which the client adopts into its row). Hearth searches through the
install's Scout on den-core's `download_retry` schedule, never before the air date, leaves which release (if any)
to den-core's `download_next` — nothing tried or still in flight (`inFlight`) is added again — and makes the client's
add (`/p/<ticket>?prefetch=1`). Items also carry `queuedAt`, for den-core's time-to-watchable pick to replace that one
call when it lands. Bounds: 200 items an install, 32 installs, 4
searches a minute in all; an install unread and unsent for 30 days is forgotten. The lists are in RAM, and with
sealing on also in `hearth-wanted.json` in Scout's cache dir (mode 0600), written when a list changes or an item
starts and otherwise at most every 15 minutes, so a redeploy keeps them. Without sealing nothing is written: a
plaintext config segment is a debrid token. The startup line `wanted downloads: …` shows what is held.

## Listeners

Besides `PORT` (8090, the table above), each service can have a listener of its own on the port its old standalone
container used. Requests reach the same service with the path unchanged, but install routes are deliberately gone;
these listeners now preserve health, metrics, media, and internal transport compatibility only.

| Env | Default | Service | Reached by |
|---|---|---|---|
| `HEARTH_SCOUT_PORT` | 8080 | Scout | `/<config>/stream/...`, `/<config>/play/...`, `/p/<ticket>`, `/health`, `/validate`, `/metrics` |
| `HEARTH_REEL_PORT` | 8092 | Reel | `/play/...`, `/meta/...`, `/prepare/...`, `/health`, `/metrics` |
| `HEARTH_SUBS_PORT` | 8093 | Subtitles | `/<config>/subtitles/...`, `/<config>/subtitle/...`, `/health`, `/metrics` |
| `HEARTH_REMUX_PORT` | 8095 | Remux | `/remux/...` (it already serves under `/remux`, so this is a pass-through) |

Unset takes the default; empty or `0` turns that listener off. A value that is not a port, or a port already used by
another listener (`PORT` included), stops hearth at startup. On these listeners `/health` is the service's own, not
hearth's combined one.

Absolute URLs. On its own listener a service builds them exactly as its old container did: from its own
`PUBLIC_BASE_URL` (`<SERVICE>_PUBLIC_BASE_URL`) as-is, else from the request's forwarded headers or `Host`. Under
`/scout`, `/reel` and `/subs` on :8090 the prefix must survive, which is what `HEARTH_PUBLIC_BASE_URL` is for (below).
Scout's mounted, legacy, combined-addon, and in-process playback handlers share one explicit runtime, outbound
client, and cache; only their public origins and addon scopes differ. Reel and Subtitles are one instance each, so
while one has its own listener `HEARTH_PUBLIC_BASE_URL` is not applied to it (the prefixed paths on :8090 then
follow its own `PUBLIC_BASE_URL`, or the request's `Host`, without the prefix).

## Scout in process

Remux (stream lists, play URLs) and Subtitles (a resync target's play redirect) reach Scout by calling hearth's own
request path when the scout URL is one of hearth's own Scout bases, and over HTTP otherwise (`crates/hearth/src/inproc.rs`).
A call goes through everything a request on the socket does: admission lanes, Scout's handler with its scope and
revocation checks and `X-Den-Remux-Key`, the request log and metrics; the caller's timeouts still bound it. Only the
Scout hop moves: the debrid's redirect is still fetched over HTTP behind the address guard. The bases, listed on the
startup line `scout in process for remux and subs at: ...`, are only what hearth knows to be itself: Scout's own port
on the loopback names, Scout's `PUBLIC_BASE_URL`, `http://<host>:<HEARTH_SCOUT_PORT>` when `HEARTH_PUBLIC_BASE_URL` is
`http://<host>:<PORT>`, and `/scout` on the main port (loopback and `HEARTH_PUBLIC_BASE_URL`). A scout on another
machine, or a name hearth was not told is its own, stays HTTP. `ORIGIN_ALIASES`/`SCOUT_ALIASES` still map a public
name to the LAN address first, and that address is then one of the bases.

The LAN base is inferred from `HEARTH_PUBLIC_BASE_URL`, so when that is `http://<host>:<PORT>` the host must be hearth
itself: a request to that host on Scout's port is answered in process and never sent.

## Configuration

`HEARTH_SERVICES` is a comma-separated subset of `scout`, `reel`, `subs`, and `remux` (or `all`). It defaults to
`all` for compatibility. Unselected services are not initialised or exposed and are omitted from `/health`.
The combined `/den` addon requires Scout, Reel, and Subtitles; managed playback additionally requires Remux.

The allocator is jemalloc with its purge tuning compiled in (`crates/hearth/src/alloc.rs`; the startup line
`allocator: ...` shows what is in force); `_RJEM_MALLOC_CONF` (jemalloc's `MALLOC_CONF`, prefixed) overrides it.

`PORT` (default 8090) and `HEARTH_WORKER_THREADS` (default 2) are hearth's own. Each service keeps the
environment it has today, but several share names (`CACHE_DIR`, `CACHE_MAX_BYTES`, `CONFIG_KEY`,
`METRICS_TOKEN`, `LOG_REQUESTS`, `SCOUT_ORIGINS`, `PUBLIC_BASE_URL`, ...), so a service can be given a
prefixed copy that wins over the bare name for that service alone:

```
SCOUT_CACHE_DIR=/cache/scout REEL_CACHE_DIR=/cache/reel   SUBS_CACHE_DIR=/cache/subs   REMUX_SCRATCH_DIR=/cache/remux
SCOUT_METRICS_TOKEN=...      REEL_METRICS_TOKEN=...       SUBS_METRICS_TOKEN=...
```

The prefixes are `SCOUT_*`, `REEL_*`, `SUBS_*` and `REMUX_*`; `HEARTH_*` (`HEARTH_SERVICES`,
`HEARTH_WORKER_THREADS`, `HEARTH_PUBLIC_BASE_URL`, `HEARTH_<SERVICE>_PORT`) is hearth's own, and `PORT` is hearth's alone. The image sets these,
which a deploy overrides as needed:

```
SCOUT_CACHE_DIR=/cache/scout  SCOUT_MEMORY_CACHE_BYTES=50331648  SCOUT_DISK_CACHE_BYTES=268435456
REEL_CACHE_DIR=/cache/reel      REEL_FFMPEG_PATH=/usr/local/bin/ffmpeg  REEL_YTDLP_PATH=/usr/local/bin/yt-dlp
REEL_YTDLP_WORKER=/app/resolve.py   REEL_MAX_HEIGHT=1080
REEL_YOUTUBEI_WORKER=/app/youtubei/main.mjs   REEL_DENO_PATH=/usr/local/bin/deno
SUBS_CACHE_DIR=/cache/subs      SUBS_FFMPEG_PATH=/usr/local/bin/ffmpeg  SUBS_ALASS_PATH=/usr/local/bin/alass
REMUX_SCRATCH_DIR=/cache/remux  REMUX_FFMPEG_PATH=/usr/local/bin/ffmpeg-remux
LIBVA_DRIVER_NAME=iHD           DEN_VERSION=<VERSION>
```

A setting from a service's old env file takes that service's prefix: Reel's `TMDB_KEY` becomes `REEL_TMDB_KEY`,
Subtitles' `CONFIG_KEY` becomes `SUBS_CONFIG_KEY`, Remux's `EDGE_SECRET` becomes `REMUX_EDGE_SECRET`. Remux's own
variables that already begin with `REMUX_` (`REMUX_URL_KEY`, `REMUX_SCOUT_KEY`) keep their names: the prefix is added
as a second name, not stripped from the first.

Scout's decision lines (`event=rank|scrape|play|probe|cancel|download`) carry the outcome, reason, upstream, timing,
`rid=` and a class (`type=movie|series`, `kind=episode`, `top_drops=`, `picked_cached=`), and name no title or release
by default. `LOG_IDENTITY=1` (an explicit opt-in: only `1`, `true`, `on` or `yes`; set it as `SCOUT_LOG_IDENTITY` to
leave the other services' own default alone) is a short-lived diagnostic that adds the IMDb id, season/episode and
release names to those lines. The info hash, file index, source URLs and account tokens are never logged.

Scout ships with no indexer and no stream addon of its own; the operator names them (each with its `SCOUT_` prefix):

| Env | |
|---|---|
| `INDEXERS` | Indexer names this server asks (comma- or space-separated; lower-case letters, digits, `_`). A config names indexers by these names. |
| `<NAME>_URL` | Where indexer `<name>` is asked: its Stremio base, config segment included (a pasted `…/manifest.json` is trimmed). |
| `<NAME>_MINT_URL` | With `MINT_INDEXER_CONFIGS=1` and no `<NAME>_URL`: the origin a per-install config segment is minted against from the install's debrid account. Only the two segment shapes Scout knows, named `comet` and `mediafusion`, can be minted. **This sends the debrid token to that host.** |
| `DEFAULT_INDEXERS` | What a debrid config with no `indexers` field asks (links made before indexers were named in the config). Default none. |
| `DEFAULT_SOURCES` | Stremio addon links (comma, space or newline separated, up to 3) given to an install that names no addon and no indexer, and offered in the configure page's addon box for a new install. Default none. |

A name listed in `INDEXERS` or `DEFAULT_INDEXERS` with no address is never asked, and the startup line says so once
(`unconfigured=`). An installed link naming an indexer this server does not configure keeps working without it:
that indexer is listed in the list's coverage as quarantined and never asked. The startup line shows
`indexers=`, `default_indexers=`, `unconfigured=` and `default_sources=<count>`, never an address; `/metrics` has one
`indexer` label per configured name, plus `own` for every install's own addons together.

A bare name with no prefixed twin reaches every service (right for `FFMPEG_PATH`, wrong for `CACHE_DIR`). The
services' defaults differ (`den-scout-cache`, `den-reel-cache` and `den-subtitles-cache` under the temp dir,
Remux's scratch at `/cache`), so unset they do not collide.

Scout, Reel and Subtitles put absolute URLs in what they return, built from `PUBLIC_BASE_URL` or, when unset,
from the request's `Host`, which would drop the prefix. Set `HEARTH_PUBLIC_BASE_URL=https://node.example`
and hearth gives Scout `https://node.example/scout`, Reel `https://node.example/reel` and Subtitles
`https://node.example/subs` (an explicit `SCOUT_PUBLIC_BASE_URL`, `REEL_PUBLIC_BASE_URL` or `SUBS_PUBLIC_BASE_URL`
wins; see Listeners for what a service's own listener does). `SCOUT_ORIGINS`, which Subtitles reads, begins with the
Scout prefix and so also reaches Scout as `ORIGINS`, a name Scout does not read.

## Bounds

What the node may hold is fixed, so memory follows these limits rather than offered load (design and
numbers: [oxyc/den-edge#120](https://github.com/oxyc/den-edge/issues/120)).
They are constants (`admit.rs`, `media.rs`, `sock.rs`), not settings. **Every listener draws on the same
budget**: the main port and the four service ports (Scout 8080, Reel 8092, Subtitles 8093, Remux 8095) share one
connection cap, one pair of request lanes and one set of media permits, so opening a port adds no capacity.

| Bound | Limit | When it is hit |
|---|---|---|
| Connections | 256 in all, taken before `accept`; 64 more on probation | past 256 the peer is accepted on probation: control routes only, one answer, then closed (`Connection: close`, 1 s head timeout); anything else gets `503 server_busy`. With no probation slot either, the peer waits in the kernel's listen backlog |
| Hyper read buffer | 32 KiB on :8090 and Scout's port, 16 KiB on the others | an oversized request head is refused |
| Requests | 64 live, 48 of them bulk | waits 25 ms, then `503 {"error":"server_busy"}` with `Retry-After: 1` |
| Media bodies | 24 total; Remux 16, Reel 12 | no wait: `503 {"error":"media_busy"}` with `Retry-After: 1` |
| Media idle / lifetime | Remux 10 s, Reel 30 s without a byte moved to the client / 15 min | the body ends with an error and its permit returns |
| Idle non-media body | 30 s without a frame | the request position returns, and the body errors if it is polled again |
| Socket queues | send 256 KiB (`HEARTH_SNDBUF`, bytes), receive 32 KiB requested | verified after `accept`; a connection the platform cannot bound is closed |

A connection can have about its send queue in flight, so the send queue caps its throughput at roughly
`queue / round-trip time`: 256 KiB allows ~42 Mbit/s at 50 ms and ~21 Mbit/s at 100 ms; LAN clients (about 1 ms) are
nowhere near it. The default favours distant clients without letting a stalled reader hold much (the kernel counts
twice the requested size, 512 KiB, against the cgroup; at most 24 media bodies stream at once). A node that serves
4K remuxes over a long path can raise it with `HEARTH_SNDBUF` (and `net.core.wmem_max`, which clamps the request,
208 KiB by default); a value below 16 KiB is refused with a log line and the default is used.

The service's own 503s (Remux's `scratch_unavailable` and `scout_unconfigured`, Subtitles' `service_unavailable` and
`translation_unavailable`) get `Retry-After: 5` from hearth when the service sent none.

The 16 positions bulk cannot take are the control lane: `/health`, GET/HEAD `/metrics`, the combined `/den` manifest,
configuration and revocation routes, Remux's bare `/health` on its own port, Remux's session keep-alive and end,
and CORS preflights. It is
an allowlist (`route::classify`); any route not named is bulk, which includes everything of Scout's that asks an
indexer or a debrid service (`/<config>/stream`, `/play`, `/p/<ticket>`, `/account`, `/validate`). A media permit
belongs to the response body and returns when the body finishes, the client goes away, the upstream fails or a
deadline passes. Media is GET only: Reel's `/play` (also the bare `/play?v=<id>`), `/progressive`, `/hls/seg` and `/m/...`, and Remux's segments,
`init.mp4` and `/speed`. Scout streams nothing (a play is a 302, a stream list a buffered JSON body), so it owns no
media permit; its own deadlines are the 15 s request read and its upstream timeouts. Internal service requests
still carry the combined addon's sealed configuration in the URL, which is why :8090 and Scout's port keep a
32 KiB head.

The idle clock runs only while the client is not reading, so a slow reader that keeps moving bytes holds its permit
until it finishes (or the 15 min lifetime). Remux's is short because a player fetches a segment whole and pauses
between segments; Reel's stays 30 s because a paused player stops reading a progressive file mid-body and asks again
with a Range when it resumes.

`/metrics` on :8090 (low cardinality: two lanes, two media classes) carries `den_hearth_request_admission_*` by
`lane`, `den_hearth_connection_admission_*`, and `den_hearth_media_*` by `class`; on a service's own port `/metrics`
is the service's. Across Hearth, Scout, Reel, Subtitles and Remux, an authorized GET renders the Prometheus body,
HEAD returns its status and representation headers without rendering or sending that body, and every other method
gets 405 with `Allow: GET, HEAD`. A missing or wrong bearer token (including on an unsupported method) remains the
indistinguishable 404. Unsupported metrics methods use the bulk lane, so their path cannot reserve control capacity.
`bench/http/run.py` has an `overload` case that holds the node past these limits on every port and
reports the cgroup's memory and `/health`'s latency (see [BENCHMARKS.md](BENCHMARKS.md)).

## Per-crate tools

The image, CI, versioning and releases are the root's alone. What the crates still carry beyond their code:

- `crates/reel/worker/resolve.py`: the yt-dlp worker the root `Dockerfile` copies into the image.
- `crates/remux/testdata/`, `crates/scout/testdata/`: fixtures for the tests and the e2e target.
- `crates/subtitles/scripts/tier1-corpus.py`: the sync parity and memory gate (alass against ffsubsync); run it
  anywhere with `alass`, `ffsubsync` and `ffmpeg`. No CI job runs it yet.
- `crates/subtitles/scripts/smoke.sh`: a live OpenSubtitles smoke test against the standalone `den-subtitles` binary.

## Develop

```
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check        # each crate keeps its own rustfmt.toml
```

Benchmarks, the load and soak harness, and the baseline tables: [BENCHMARKS.md](BENCHMARKS.md).
