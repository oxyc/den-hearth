# History

How den-hearth came to be one repository, and what is left of the Go service it replaced. This is background for
maintainers; nothing here is needed to run a node.

## One repository

Reel, Subtitles and Remux began as separate repositories, each with its own binary and container. They were
imported with their full history (`git subtree`), and each was turned into a library: its old `main.rs` became
`lib.rs`. They no longer have a binary or a serve loop of their own; hearth is every service's server. Scout began as a Go service
(`den-scout`) and was ported to Rust.

## Scout, and the Go den-scout as the rollback

Scout replaced the Go `den-scout` container. The Go container can remain stopped as an operational rollback, but
new installs use Hearth's combined `/den` addon rather than Scout's former standalone manifest.

- **Wire compatibility runs both ways.** `crates/scout/src/tests/go_wire_vectors.rs` holds what the live Go code
  minted (config segments, play tickets, play tokens), which Rust must open. `rust_wire_vectors.rs` is the reverse
  and is what makes the rollback safe: what Rust minted, Go's own code opened to the same fields. A ticket or an
  installed link made while Rust ran keeps working after a rollback, and the other way round, as long as
  `SCOUT_CONFIG_KEY` / `SCOUT_CONFIG_KEYS_PREV` are the keys the Go service had.
- **Scout's cache is its own**, `/cache/scout` (`SCOUT_CACHE_DIR`), never the Go service's directory: the two disk
  formats are not proven compatible, so Go keeps its own volume and a rollback starts from the Go cache it left.
- **Environment.** Scout reads the Go service's variables unchanged, with the `SCOUT_` prefix (see the README's
  Configuration): the Go `CONFIG_KEY` becomes `SCOUT_CONFIG_KEY`, `METRICS_TOKEN` becomes `SCOUT_METRICS_TOKEN`,
  `REMUX_KEY` becomes `SCOUT_REMUX_KEY`, `PUBLIC_BASE_URL` becomes `SCOUT_PUBLIC_BASE_URL`, and so on.
- **It runs inside hearth's runtime, supervised the way the others are.** A panic in a request is a 500 for that
  request; the hourly cache sweep is a supervised task; Scout is part of the combined `/health` and the startup
  line; and SIGTERM drains its requests with the rest.
