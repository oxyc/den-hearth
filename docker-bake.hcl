# The builds CI runs from the Dockerfiles. Durable cache scopes (`release-image`, `controller-release-image`,
# `e2e-deps`) are exported only on main (`candidate` in ci.yml) so PRs read warm caches without writing
# per-PR or ephemeral test-run layers to the shared GitHub Actions cache quota.
group "default" {
  targets = ["hearth"]
}

target "controller" {
  context    = "."
  dockerfile = "Dockerfile.controller"
  platforms  = ["linux/amd64", "linux/arm64"]
  pull       = true
  cache-from = ["type=gha,scope=controller-release-image"]
  attest = [
    "type=provenance,mode=max",
    "type=sbom",
  ]
}

target "common" {
  context    = "."
  dockerfile = "Dockerfile"
  platforms  = ["linux/amd64"]
}

# The runtime image. DEN_VERSION and GIT_REVISION come from the workflow (`*.args.…`).
target "hearth" {
  inherits = ["common"]
  target   = "runtime"
  # Re-pull every FROM: a base image served from the build cache is how a release inherits last month's libc.
  pull       = true
  cache-from = ["type=gha,scope=release-image"]
  # SLSA provenance and an SBOM, attached to the image index and so covered by its signature.
  attest = [
    "type=provenance,mode=max",
    "type=sbom",
  ]
}

# Remux's ffmpeg alone, for the cross-repo playback e2e. The workflow names where it is pushed (`*.output`).
# Reads the ffmpeg stage directly from main's `release-image` cache; no cache-to needed for a single COPY layer.
target "stack-ffmpeg" {
  inherits   = ["common"]
  target     = "stack-ffmpeg"
  cache-from = ["type=gha,scope=release-image"]
}

# Pre-cooked dev/test dependencies for Remux's e2e stage. Exported only on main (ci.yml) so PRs read
# main's warm dependency cache without writing per-PR or ephemeral test-run layers to the GHA cache.
target "e2e-deps" {
  inherits   = ["common"]
  target     = "e2e-deps"
  cache-from = ["type=gha,scope=e2e-deps", "type=gha,scope=release-image"]
  output     = ["type=cacheonly"]
}

# Remux's #[ignore]d end-to-end tests against the image's own ffmpeg. Reads cached deps and ffmpeg;
# never exports ephemeral test-run layers to the GitHub Actions cache.
target "e2e" {
  inherits   = ["common"]
  target     = "e2e"
  cache-from = ["type=gha,scope=e2e-deps", "type=gha,scope=release-image"]
  output     = ["type=cacheonly"]
}
