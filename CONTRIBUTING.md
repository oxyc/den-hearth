# Contributing to den-hearth

den-hearth is Den's self-hosted media node: Scout (streams), Reel (trailers), Subtitles and Remux in one Rust
binary, plus the optional Apple TV controller in `controller/`. The [README](README.md) documents routes,
configuration and bounds; [docs/SEALED-CONFIG.md](docs/SEALED-CONFIG.md) documents install links, tickets and
revocation. Read the relevant part before changing behavior.

## Build and test

You need stable Rust. Reel, Subtitles and Remux also need `ffmpeg`, `yt-dlp` and `alass` on the path to run (see
the README's "Run"); the unit tests do not.

CI (`.github/workflows/ci.yml`) runs these; run the ones your change touches before opening a pull request:

```sh
cargo fmt --all --check
cargo clippy --workspace --locked --all-targets -- -D warnings
cargo nextest run --workspace --locked --profile ci     # or: cargo test --workspace --locked
cargo test --workspace --locked --doc
scripts/release-test.sh
python3 bench/http/test.py
python3 crates/reel/worker/test_resolve.py
bench/micro.sh --test                                    # each benchmark once
```

Reel's youtubei.js worker (needs the deno version the `Dockerfile` pins):

```sh
cd crates/reel/worker/youtubei && deno test --frozen --config=deno.json --lock=deno.lock .
```

The Apple TV controller (Python, version in `controller/.python-version`):

```sh
uv sync --directory controller --locked --all-groups
uv run --directory controller python -m unittest discover -s tests -v
```

The image and Remux's end-to-end tests, which run against the image's own ffmpeg:

```sh
docker buildx bake                 # the image
docker buildx bake e2e             # Remux, Reel and Subtitles end-to-end tests
```

A pull request that touches playback (`crates/hearth/src/playback.rs` and its neighbours, `crates/remux/`,
`crates/subtitles/`, parts of `crates/scout/`) also runs a cross-repository playback suite against
[den-edge](https://github.com/oxyc/den-edge)'s latest release in CI. Its runner is `web/e2e-stack/ci.sh` in
den-edge.

## Conventions

- **Never log a credential.** Install URLs, play tickets, account tokens, provider keys, info hashes and source
  URLs stay out of log lines and error messages. A test should prove it on the failing path, not only the happy
  one.
- **Outbound fetches go through the guards.** A request to a URL that came from an install or a client goes
  through `crates/upstream`'s address guard or an origin allowlist (`SCOUT_ORIGINS`), never a bare client.
- **Each crate keeps its own `rustfmt.toml`.** Run `cargo fmt --all`; do not wrap by hand.
- **Shared formats come from [den-spec](https://github.com/oxyc/den-spec).** A change to a wire format starts there,
  as a new version file, never an edit to a released one.
- **Do not change `VERSION`.** Releases set it in a version-only pull request (`scripts/release.sh --prepare`).

## Pull requests

- One change per pull request, with a test that fails without it. Integration or end-to-end tests are preferred
  over unit tests for behavior a client sees.
- For anything large (a new route, a new service, a change across several crates), open an issue first.
- Comments say what the code does and why, not the history of the change.
- Do not commit secrets, real install URLs or real release names; fixtures use synthetic ones.
- Security problems go through [SECURITY.md](SECURITY.md), not an issue.
