# Repository agent instructions

den-hearth is a self-hosted media node for one household: Scout (streams), Reel (trailers), Subtitles and Remux
in one Rust binary. Build, test and style rules are in [CONTRIBUTING.md](CONTRIBUTING.md); the design of install
links, tickets and revocation is in [docs/SEALED-CONFIG.md](docs/SEALED-CONFIG.md); vulnerabilities go through
[SECURITY.md](SECURITY.md). Read the part you are changing before you change it.

## What deserves fixing

The household is trusted; anyone else who can reach the node is not. Judge every finding against that.

**Worth fixing (and filing, if you can't fix it now):**
- A person can hit it in normal use and sees something wrong, missing or stuck: wrong audio language, a missing
  subtitle track, no next episode, an empty stream list, a stalled play.
- A security hole reachable by someone who holds no valid install link or ticket (see SECURITY.md's scope).
- Slowness a person can feel, with a measurement or a trace showing it.
- A failing or flaky test or CI job.

**Not worth an issue, a PR or a comment** — don't file these, don't fix them in passing:
- Hypothetical failures of local storage: the filesystem refusing a write, "verify by readback", "fail closed when
  unreadable", rollback-of-a-failed-rollback.
- Numeric edge cases nobody hits: overflow, saturation, non-finite values, exhausted clocks or epochs.
- Races without a reproduced user-visible symptom.
- Removing identifiers from diagnostics that already pass the redaction rules.
- Performance "opportunities" without a measurement of a felt problem.
- Bundle-size or benchmark bookkeeping. Don't write size records into this file or into PRs.

## How to work

- Do the task you were given, then stop. Don't audit neighbouring code looking for more.
- Note anything else you noticed in one line in your final report. File an issue only if it meets the bar above,
  after searching for an existing one. Never file batches.
- Smallest fix for the reported symptom, one PR per issue. A PR over about 400 changed lines, or one that spans
  several services, needs the maintainer's go-ahead first.
- Don't leave draft PRs behind: finish it to mergeable or close it.
- Tests prove the symptom is fixed (integration or end-to-end preferred). Don't add tests for the cases in the
  "not worth it" list.
- Fixtures use synthetic release names, documentation addresses (`192.0.2.0/24`) and `*.example` hosts. Never put a
  real host, LAN address, install URL, token or release name in code, tests, docs or a PR description.
