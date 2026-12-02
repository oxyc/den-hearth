#!/usr/bin/env bash
# Publish a release without rebuilding or retesting it.
#
#   scripts/release.sh --prepare 0.2.0  # open the VERSION pull request
#   scripts/release.sh 0.2.0            # after that pull request is merged
#
# Main CI has already built, behavior-probed and scanned an immutable candidate image for its exact SHA, and the
# vX.Y.Z workflow only verifies and promotes that digest. Protected main means the VERSION commit must pass through
# a pull request. Preparation creates that version-only PR; publishing waits for its merged commit's main CI and
# tags only once it is green. That CI includes playback through this commit and den-edge's latest release
# (`stack-e2e`, den-edge's web/e2e-stack/), so a release that breaks playback across the two is never tagged.
#
# That ordering is the point. A tag on a red commit produces NO image, and `den-update` then reports "already at
# <digest>" — which means "the registry is unchanged" and reads as "nothing to deploy". The tag exists, the deploy
# command exits 0, and the box keeps serving the old binary. A tag is therefore never made before CI has passed.
#
# Do not bump any Cargo.toml: the image supplies the version at run time (one DEN_VERSION for all three services),
# so a release changes no dependency layer.
set -euo pipefail

mode=publish
if [ "${1:-}" = --prepare ]; then
    mode=prepare
    shift
fi
version="${1:-}"
[ -n "$version" ] && [ "$#" -eq 1 ] || {
    echo "usage: scripts/release.sh [--prepare] <version>   e.g. 0.2.0" >&2
    exit 1
}
case "$version" in
    v*) echo "error: give the version without the leading v ($version -> ${version#v})" >&2; exit 1 ;;
    *.*.*) ;;
    *) echo "error: '$version' is not a semver version" >&2; exit 1 ;;
esac
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] \
    || { echo "error: '$version' is not X.Y.Z" >&2; exit 1; }

cd "$(dirname "$0")/.."
# From the remote, so nothing here names a repo.
slug="$(git remote get-url origin | sed -e 's#.*[:/]\([^/]*/[^/]*\)$#\1#' -e 's/\.git$//')"
# Against HEAD, so a STAGED change counts too.
git diff --quiet HEAD || { echo "error: working tree has uncommitted changes" >&2; exit 1; }
git fetch --quiet origin
main="$(git symbolic-ref --quiet --short refs/remotes/origin/HEAD | sed 's#^origin/##' || echo main)"
# These repos are worked on by several sessions at once; releasing on top of a stale main is how a push gets
# rejected halfway through.
[ "$(git rev-parse HEAD)" = "$(git rev-parse "origin/$main")" ] \
    || { echo "error: checkout is not the latest origin/$main — update it before releasing" >&2; exit 1; }
git rev-parse "v$version" >/dev/null 2>&1 && { echo "error: tag v$version already exists" >&2; exit 1; }
command -v gh >/dev/null 2>&1 || {
    echo "error: gh is required to prove exact-main CI before tagging" >&2; exit 1; }

current="$(cat VERSION)"
if [ "$mode" = publish ] && [ "$current" != "$version" ]; then
    echo "error: VERSION is $current; protected $main requires a version pull request first" >&2
    echo "       run: scripts/release.sh --prepare $version" >&2
    echo "       after it merges, update $main and rerun: scripts/release.sh $version" >&2
    exit 1
fi

if [ "$mode" = prepare ]; then
    [ "$current" != "$version" ] || {
        echo "error: VERSION is already $version; update $main after the version PR merges, then run:" >&2
        echo "       scripts/release.sh $version" >&2
        exit 1
    }
    branch="release/$version"
    existing_pr="$(gh pr list --repo "$slug" --head "$branch" --state open --limit 1 --json url --jq '.[0].url // empty')"
    if [ -n "$existing_pr" ]; then
        echo "release preparation already exists: $existing_pr"
        exit 0
    fi
    git show-ref --verify --quiet "refs/heads/$branch" && {
        echo "error: local branch $branch already exists; inspect or remove it before retrying" >&2
        exit 1
    }
    git show-ref --verify --quiet "refs/remotes/origin/$branch" && {
        echo "error: origin/$branch exists without an open PR; inspect it before retrying" >&2
        exit 1
    }
fi

# The checks CI runs on this exact commit, so a failure is found here rather than after the push. Formatting
# goes through nix when this machine has no rustfmt: `cargo fmt` failing with "no such command" reads as "not
# applicable", and that reading is what cost earlier releases.
run_rustfmt() {
    if cargo fmt --all --check 2>/dev/null; then return 0; fi
    command -v nix >/dev/null 2>&1 \
        || { echo "error: no rustfmt, and no nix to borrow one" >&2; return 1; }
    # shellcheck disable=SC2046
    nix run nixpkgs#rustfmt -- --edition 2021 --check $(git ls-files '*.rs')
}
echo "==> formatting";  run_rustfmt
echo "==> tests";       cargo test --workspace --quiet

if [ "$mode" = prepare ]; then
    echo "==> version $current -> $version"
    git switch --quiet -c "$branch"
    printf '%s\n' "$version" > VERSION
    [ "$(cat VERSION)" = "$version" ] || { echo "error: the version bump did not apply" >&2; exit 1; }
    git add VERSION
    git commit --quiet -m "${slug#*/} $version"
    git push --quiet --set-upstream origin "$branch"
    body="$(printf '%s\n\n%s\n' \
        "Prepare ${slug#*/} $version." \
        "After this merges and exact-main CI passes, publish it with \`scripts/release.sh $version\`.")"
    if ! pr_url="$(gh pr create --repo "$slug" --base "$main" --head "$branch" \
        --title "Release $version" --body "$body")"; then
        echo "error: $branch was pushed, but its pull request could not be created" >&2
        echo "       retry: gh pr create --repo $slug --base $main --head $branch" >&2
        exit 1
    fi
    echo "release preparation opened: $pr_url"
    echo "after it merges, update $main and run: scripts/release.sh $version"
    exit 0
fi
sha="$(git rev-parse HEAD)"

echo "==> waiting for exact-main candidate $sha"
status=""; conclusion=""
for _ in $(seq 1 120); do
    read -r status conclusion <<<"$(gh run list --repo "$slug" --workflow ci.yml --limit 50 \
        --json status,conclusion,headSha,event \
        --jq "map(select(.headSha == \"$sha\" and .event == \"push\"))[0] | \"\(.status // \"-\") \(.conclusion // \"-\")\"")"
    [ "$status" = completed ] && break
    sleep 15
done
if [ "$status" != completed ]; then
    echo "error: exact-main CI did not finish within 30 minutes" >&2
    exit 1
fi
if [ "$conclusion" != success ]; then
    echo "error: exact-main CI for $sha finished $conclusion; no release tag was created" >&2
    echo "       logs: gh run list --repo $slug --workflow ci.yml" >&2
    exit 1
fi

# Do not quietly release an older generation when another session merged while CI ran. Rerunning against the new
# head needs no second version commit: VERSION already carries the intended release and its own candidate will win.
git fetch --quiet origin
[ "$sha" = "$(git rev-parse "origin/$main")" ] || {
    echo "error: origin/$main moved while CI ran — update this checkout and rerun; nothing was tagged" >&2
    exit 1
}

git tag -a "v$version" -m "${slug#*/} $version"
git push --quiet origin "v$version"

echo "==> promoting the tested candidate"
status=""; conclusion=""
for _ in $(seq 1 80); do
    # This tag's own promotion run. The newest run of ANY workflow is whatever started last, and reading that one
    # reported an image built while the build was still running. Until the tag's run exists `.[0]` is null,
    # which reads as not completed, so the loop waits for it.
    read -r status conclusion <<<"$(gh run list --repo "$slug" --workflow docker-publish.yml --limit 50 \
        --json status,conclusion,headBranch,event \
        --jq "map(select(.headBranch == \"v$version\" and .event == \"push\"))[0] | \"\(.status // \"-\") \(.conclusion // \"-\")\"")"
    [ "$status" = completed ] && break
    sleep 15
done
if [ "$status" != completed ]; then
    echo "note: promotion is still running after 20 minutes — gh run list --repo $slug"; exit 0
fi
[ "$conclusion" = success ] || {
    echo "error: v$version promotion failed ($conclusion); :latest was not moved" >&2
    echo "       logs: gh run view --repo $slug --log-failed" >&2
    exit 1
}
echo "v$version is signed and published. Deploy with:"
echo "  ssh root@pve 'incus exec den -- env TUF_ROOT=/var/lib/den/sigstore den-update ${slug#*/}'"
