# Build kache directly by default. CI may opt into using a released kache as
# the wrapper; independent bare-build lanes still validate the current source.
export RUSTC_WRAPPER := if env_var_or_default("KACHE_SELF_HOST", "") == "1" {
  env_var_or_default("RUSTC_WRAPPER", "")
} else {
  ""
}

# On Windows, `just` runs each recipe line via `sh`, which Git for Windows
# provides but does not put on PATH — so recipes (e.g. `just bench`) fail with
# "could not find the shell". Point it at Git bash at its default install path.
# Unix is unaffected: `windows-shell` only applies on Windows. If Git is
# installed elsewhere, override this path (or put Git's `usr\bin` on PATH).
set windows-shell := ["C:/Program Files/Git/usr/bin/sh.exe", "-cu"]

default:
  @just --list

# Run all local quality checks.
[group('dev')]
check: fmt-check lint client-crates-check test-resource-guard-check test

# What a PR must survive before `gh pr create`: `just check`, then the
# same changed-line mutants job CI runs. Docs-only diffs skip mutants.
# BASE is the merge base, default `origin/main`.
[group('dev')]
pr BASE="origin/main": check
  #!/usr/bin/env bash
  set -euo pipefail
  mkdir -p tmp/mutants
  python3 scripts/mutation-diff.py "$(git merge-base "{{BASE}}" HEAD)" HEAD > tmp/mutants/pr.diff
  if [ ! -s tmp/mutants/pr.diff ]; then
    echo "no Rust diff against {{BASE}}; skipping mutants-diff"
    exit 0
  fi
  just mutants-diff tmp/mutants/pr.diff

# Mirror the repo CI verification flow.
[group('dev')]
ci: fmt-check lint client-crates-check image-service-print helm-lint test-resource-guard-check coverage

# Workspace builds enable the daemon's async feature. Check the client-only
# dependency graph separately so feature unification cannot hide a dependency.
[group('dev')]
client-crates-check:
  cargo check --locked -p kache-client -p kache-config -p kache-protocol -p kache-ipc --no-default-features
  cargo test --locked -p kache-ipc --no-default-features

# Auto-fix formatting and clippy warnings.
[group('dev')]
fix:
  cargo fmt --all
  cargo fmt --manifest-path fuzz/Cargo.toml
  cargo clippy --fix --allow-dirty --allow-staged --workspace --all-targets -- -D warnings

# Install kache to ~/.cargo/bin and register the daemon service.
[group('dev')]
install:
  cargo install --path .
  kache daemon install

# Build the release binary.
[group('build')]
build:
  cargo build --release

# Build the remote service binary.
[group('build')]
build-service:
  cargo build --release -p kache-service

# Build the service container image locally.
[group('docker')]
image-service:
  docker buildx bake -f packaging/docker-bake.hcl service

# Print the resolved service image bake plan.
[group('docker')]
image-service-print:
  docker buildx bake -f packaging/docker-bake.hcl --print service

# Build and push the release service image.
[group('docker')]
image-service-release:
  docker buildx bake -f packaging/docker-bake.hcl release

# Run the full workspace test suite.
[group('dev')]
test:
  ./scripts/with-test-resources.sh cargo test --workspace

# Verify both the raised-limit and bounded-thread fallback paths without
# changing the invoking shell's resource limits.
[group('dev')]
test-resource-guard-check:
  ./scripts/test-with-test-resources.sh

# Model-check the bounded planner and artifact-range invariants. Install with:
# cargo install --locked kani-verifier --version 0.67.0 && cargo kani setup
[group('dev')]
kani *ARGS:
  cargo kani --package kache-core --package kache-proofs --all-features --output-format terse {{ARGS}}

# Compile every libFuzzer target with the pinned nightly used by fuzz CI.
# Install it with: rustup toolchain install nightly-2026-05-16 --profile minimal --component rust-src
[group('dev')]
fuzz-check:
  cargo metadata --manifest-path fuzz/Cargo.toml --locked --no-deps --format-version 1 >/dev/null
  cargo +nightly-2026-05-16 fuzz check

# Replay every committed minimized fuzz failure under ordinary stable tests.
[group('dev')]
fuzz-replay:
  cargo test --locked --lib native_archive::tests::fuzz_regression_corpus_is_total_and_deterministic -- --exact

# Generate deep valid seeds, then fuzz with explicit resource bounds.
[group('dev')]
fuzz-native-archive SECONDS="600":
  cargo metadata --manifest-path fuzz/Cargo.toml --locked --no-deps --format-version 1 >/dev/null
  mkdir -p {{justfile_directory()}}/tmp/fuzz/native-archive-seeds
  KACHE_FUZZ_SEED_DIR="{{justfile_directory()}}/tmp/fuzz/native-archive-seeds" cargo test --locked --lib native_archive::tests::emit_fuzz_seed_corpus -- --ignored --exact
  cargo +nightly-2026-05-16 fuzz run native_archive "{{justfile_directory()}}/tmp/fuzz/native-archive-seeds" -- -max_total_time={{SECONDS}} -max_len=1048576 -rss_limit_mb=2048 -timeout=5

# Mutation-test the complete hermetic planner crate. Install the pinned local
# tool with: cargo install --locked cargo-mutants --version 27.1.0
[group('dev')]
mutants-core *ARGS:
  cargo mutants --package kache-core --all-features --baseline run --timeout 300 --build-timeout 600 --output tmp/mutants/core {{ARGS}}

# Mutation-test the complete remote service crate.
[group('dev')]
mutants-service *ARGS:
  cargo mutants --package kache-service --all-features --baseline run --caught --timeout 300 --build-timeout 600 --output tmp/mutants/service {{ARGS}}

# Mutation-test changed Rust lines outside the crates covered completely by
# mutants-core and mutants-service. The proof-only crate runs under Kani, not
# ordinary tests, so it is deliberately outside mutation discovery. DIFF must
# describe the current working tree.
[group('dev')]
mutants-diff DIFF *ARGS:
  ./scripts/with-test-resources.sh cargo mutants --workspace --all-features --in-diff "{{DIFF}}" --exclude 'crates/kache-core/**' --exclude 'crates/kache-service/**' --exclude 'crates/kache-proofs/**' --baseline run --timeout 450 --build-timeout 600 --output tmp/mutants/diff {{ARGS}}

# Audit dependencies with cargo-deny (advisories + licenses + bans +
# sources; config and documented exceptions in `deny.toml`). Runs once
# per workspace MEMBER on purpose: cargo-deny graphs from the current
# package, so a root-only run would cover only the `kache` bin (+
# kache-core) and silently skip everything reachable solely through
# `kache-service` — e.g. the rsa RUSTSEC-2023-0071 advisory and
# surrealdb's BUSL-1.1 license.
[group('dev')]
audit:
  #!/usr/bin/env bash
  set -euo pipefail
  # `--config` is a global option in cargo-deny 0.20 (it no longer parses
  # after the `check` subcommand).
  # Every workspace member, plus `fuzz`, which is a separate workspace.
  members=()
  while IFS= read -r member; do members+=("$member"); done \
    < <("{{justfile_directory()}}/scripts/workspace-members.sh" dirs)
  for member in "${members[@]}" fuzz; do
    echo "── cargo deny check ($member) ──"
    ( cd "{{justfile_directory()}}/$member" \
        && cargo deny --config "{{justfile_directory()}}/deny.toml" check )
  done

# Pin every GitHub Actions `uses:` to a full 40-char commit SHA (supply-chain
# hardening — a mutable `@vN` tag can be repointed at malicious code). Runs
# pinact, which rewrites `uses: owner/repo@vN` to `@<sha> # vN` in place across
# .github/. Run it after adding or bumping any action, then commit the result.
# Everything is SHA-pinned, including `dtolnay/rust-toolchain` (hand-managed —
# it has no semver tags, see `.pinact.yaml`). Needs a GitHub token to resolve
# tags → SHAs; falls back to `gh auth token` if GITHUB_TOKEN is unset.
[group('dev')]
pin-actions:
  GITHUB_TOKEN="${GITHUB_TOKEN:-$(gh auth token)}" pinact run

# Verify every action is already SHA-pinned (and the `# vN` comment matches the
# SHA) WITHOUT editing files — exits non-zero if anything is unpinned or drifted.
# Use in CI or before a release to guard the pinning.
[group('dev')]
pin-actions-check:
  GITHUB_TOKEN="${GITHUB_TOKEN:-$(gh auth token)}" pinact run --check --verify

# Run the end-to-end harness against every e2e scenario in scenarios/.
# Builds kache + harness in release mode, drives each fixture through
# cold → warm → noop, asserts per-fixture contracts against
# `kache report --format json`. `suite:e2e` picks fixture scenarios;
# `tier:gate` selects the fast checked-in fixture scenarios.
# Writes tmp/e2e/results.json.
[group('dev')]
e2e:
  cargo build --release -p kache
  cargo build --release -p kache-e2e
  ./target/release/kache-scenario \
    --kache ./target/release/kache \
    --scenarios ./scenarios \
    --select suite:e2e \
    --select tier:gate \
    --out tmp/e2e/results.json

# Run the S3 remote tests against a throwaway local RustFS.
[group('dev')]
e2e-s3 *ARGS:
  scripts/e2e-s3.sh {{ARGS}}

# Run the same gate e2e harness inside a Linux container — CI-equivalent
# results from a non-Linux host (e.g. macOS), where the host clang behaves
# differently from CI's Linux clang. Useful to validate quick compile-cache
# "cases" (e.g. the issue-#411 Firefox-flag fixture) on both OSes without
# the slow full benchmarks.
#
# Runs against a copy of the tree on a CONTAINER-NATIVE named volume, not a
# bind mount: kache restores hits via hardlink and the harness relocates
# source trees, both of which break on Docker Desktop's macOS bind-mount fs
# (cross-device hardlinks; virtiofs copy perms). The volume also keeps the
# multi-GB cargo target OFF the host — only results.json is copied back to
# tmp/e2e/. The work volume persists, so rebuilds are incremental; reset it
# with `docker volume rm kache-e2e-work`. Extra ARGS pass through to
# kache-scenario (e.g. `just e2e-docker --select name:e2e-cc-cl-xclang-deps`).
[group('dev')]
e2e-docker *ARGS:
  docker build -f packaging/docker/e2e.Dockerfile -t kache-e2e:local .
  mkdir -p {{justfile_directory()}}/tmp/e2e
  docker run --rm \
    -v {{justfile_directory()}}:/src:ro \
    -v kache-e2e-work:/work \
    -v {{justfile_directory()}}/tmp/e2e:/out \
    -v kache-e2e-cargo-registry:/usr/local/cargo/registry \
    kache-e2e:local \
    bash -euo pipefail -c '\
      rsync -a --delete --exclude=.git --exclude=/target --exclude=/tmp /src/ /work/ && \
      cd /work && \
      cargo build --release -p kache && \
      cargo build --release -p kache-e2e && \
      ./target/release/kache-scenario \
        --kache ./target/release/kache \
        --scenarios ./scenarios \
        --select suite:e2e \
        --select tier:gate \
        --out /out/results.json {{ARGS}}'

# Verify the `KACHE_FALLBACK` wrapper delegates to — and is cached by —
# a real sccache. Builds an excluded rlib through kache twice and
# asserts the rebuild is an sccache cache hit. Skips if sccache is not
# installed.
[group('dev')]
sccache-check:
  cargo build --release -p kache
  ./scripts/sccache-fallback-check.sh ./target/release/kache

# Builds a benchmark scenario (see scenarios/) twice against one shared kache
# cache — cold (empty cache) then warm (cache populated by cold) — and
# reports cold/warm wall-clock, speedup, hit rate, and a correctness verdict.
# Runs in the nightly Bench workflow. Flags pass through
# (`just bench firefox --skip-clone`). See scenarios/README.md.
# Omit PROFILE to list the matching benchmark profiles.
# PROFILE is a name filter — e.g. `firefox` matches `bench-firefox`.
# Scratch lives under ./tmp/bench/<scenario> (per-scenario; override with --work-dir).
[group('bench')]
bench PROFILE="" *ARGS:
  @if [ -z "{{PROFILE}}" ]; then \
    cargo build -q --release -p kache-e2e --bin kache-scenario; \
    ./target/release/kache-scenario --list --select suite:bench --select backend:kache; \
  else \
    cargo build --release -p kache; \
    cargo build --release -p kache-e2e --bin kache-scenario; \
    ./target/release/kache-scenario --kache ./target/release/kache --select suite:bench --select backend:kache --profile "{{PROFILE}}" {{ARGS}}; \
  fi

# Retry the warm phase only — restores the cold-state cache snapshot
# saved by the previous full run and re-measures warm against it. Skips
# the cold rebuild. Requires a prior successful run for the same scenario.
[group('bench')]
bench-retry PROFILE="" *ARGS:
  @if [ -z "{{PROFILE}}" ]; then \
    cargo build -q --release -p kache-e2e --bin kache-scenario; \
    ./target/release/kache-scenario --list --select suite:bench --select backend:kache; \
  else \
    cargo build --release -p kache; \
    cargo build --release -p kache-e2e --bin kache-scenario; \
    ./target/release/kache-scenario --kache ./target/release/kache --select suite:bench --select backend:kache --profile "{{PROFILE}}" --retry {{ARGS}}; \
  fi

# Full bench with `kache::cache_key=trace` enabled in both phases. After
# warm, the bench diffs the two phases' key-input traces per crate and
# writes `key-diff.{json,md}` listing what diverged across clones — the
# actionable signal when key stability drops below 100%. Trace logs grow
# by ~50–100 MB per phase.
[group('bench')]
bench-trace PROFILE="" *ARGS:
  @if [ -z "{{PROFILE}}" ]; then \
    cargo build -q --release -p kache-e2e --bin kache-scenario; \
    ./target/release/kache-scenario --list --select suite:bench --select backend:kache; \
  else \
    cargo build --release -p kache; \
    cargo build --release -p kache-e2e --bin kache-scenario; \
    ./target/release/kache-scenario --kache ./target/release/kache --select suite:bench --select backend:kache --profile "{{PROFILE}}" --trace-keys {{ARGS}}; \
  fi

# Run six overlapping Cargo jobs on Linux; pass --output with a fresh directory.
[group('bench')]
bench-contention *ARGS:
  cargo build --release -p kache
  python3 scripts/bench-contention.py --arm kache=./target/release/kache,1 {{ARGS}}

[group('test')]
test-bench-contention:
  python3 scripts/test-bench-contention.py

# Two kache builds and one instrument from the default branch, then the gate's
# own verdict over cold, warm and warm-same-tree. Run this before believing a
# performance change: a change measured only on the phase it targets can be
# paying for that phase out of another one.
#
#   just perf-gate-local                                  # both subjects
#   just perf-gate-local --projects eza --cold-every 1    # a cold-aimed change
#
# Measure HEAD against its merge base the way the perf gate does, without a PR.
[group('bench')]
perf-gate-local *ARGS:
  python3 scripts/perf-gate-local.py {{ARGS}}

#   KACHE_PHASE_TRACE_DIR=/tmp/tr cargo build
#   just trace-phases /tmp/tr --phase dep-info
#
# Roll up a build's phase traces: self time per phase, summed over processes.
[group('bench')]
trace-phases DIR *ARGS:
  python3 scripts/trace-phases.py "{{DIR}}" {{ARGS}}

# Run isolated builds (2 cold / 6 warm) and contention (2 cold / 6 warm) with kache.
# Add `--mbx mbx` or `--sccache sccache` to measure those tools as well.
[group('bench')]
bench-short PROJECT SAMPLES="6" *ARGS:
  cargo build --release -p kache -p kache-e2e --bin kache --bin kache-engine --bin kache-scenario
  python3 scripts/bench-short.py --project "{{PROJECT}}" --samples "{{SAMPLES}}" \
    --engine target/release/kache-scenario --kache target/release/kache \
    --output "tmp/bench/bench-{{PROJECT}}" {{ARGS}}

# Replay a Cargo project's last COMMITS lockfile changes with plain Cargo and
# with kache plus `kache clean --units --yes`, recording target size per step.
# Fails when the kache side compiled a unit plain Cargo found fresh.
# Example: `just bench-target-growth https://github.com/sharkdp/fd 20`.
[group('bench')]
bench-target-growth REPO COMMITS="20" *ARGS:
  cargo build --release -p kache --bin kache --bin kache-engine
  python3 scripts/bench-target-growth.py "{{REPO}}" --commits "{{COMMITS}}" \
    --kache target/release/kache {{ARGS}}

# One Kache side of the PR subjects; use a separate checkout for each version.
[group('bench')]
bench-pr:
  just bench hk --warm-same-tree
  just bench eza --warm-same-tree
  just bench aube --warm-same-tree

# Validate sample isolation, result admission and paired comparisons.
[group('bench')]
test-bench-short:
  @python3 -m unittest discover -s scripts/bench/tests -t scripts

# Same cold/warm clone benchmark, but with sccache as the compiler cache.
# Omit PROFILE to list sccache-backed profiles.
# Use `just bench-sccache firefox` for the Firefox comparison.
[group('bench')]
bench-sccache PROFILE="" *ARGS:
  @if [ -z "{{PROFILE}}" ]; then \
    cargo build -q --release -p kache-e2e --bin kache-scenario; \
    ./target/release/kache-scenario --list --cache-backend sccache --select suite:bench --select backend:sccache; \
  else \
    cargo build --release -p kache-e2e --bin kache-scenario; \
    ./target/release/kache-scenario --cache-backend sccache --select suite:bench --select backend:sccache --profile "{{PROFILE}}" {{ARGS}}; \
  fi

# Same shape through mbx (`mbx` on PATH, e.g. from mise `mr-boxington`):
# `just bench-mbx hk` runs scenarios/bench-hk-mbx.
[group('bench')]
bench-mbx PROFILE="" *ARGS:
  @if [ -z "{{PROFILE}}" ]; then \
    cargo build -q --release -p kache-e2e --bin kache-scenario; \
    ./target/release/kache-scenario --list --cache-backend mbx --select suite:bench --select backend:mbx; \
  else \
    cargo build --release -p kache-e2e --bin kache-scenario; \
    ./target/release/kache-scenario --cache-backend mbx --select suite:bench --select backend:mbx --profile "{{PROFILE}}" {{ARGS}}; \
  fi

# Run clippy with deny warnings.
[group('dev')]
lint:
  cargo clippy --workspace --all-targets -- -D warnings

# Format the workspace.
[group('dev')]
fmt:
  cargo fmt --all
  rustfmt crates/kache-client/src/commands.rs
  cargo fmt --manifest-path fuzz/Cargo.toml

# Check formatting without changing files.
[group('dev')]
fmt-check:
  cargo fmt --all -- --check
  rustfmt --check crates/kache-client/src/commands.rs
  cargo fmt --manifest-path fuzz/Cargo.toml -- --check

# Format flake.nix and packaging/nix/ with nixfmt. Deliberately not part of `check`
# or `ci`: nix isn't in mise.toml, so requiring it would break contributors
# who only have the mise toolchain. CI gates it in the `nix-package` job.
[group('dev')]
fmt-nix:
  nix fmt

# Check Nix formatting without changing files. Deliberately NOT
# `nix fmt -- --fail-on-change`: treefmt formats in place and only then
# reports a nonzero exit, so it rewrites the working tree. Building the
# flake check runs nixfmt --check in the sandbox and touches nothing.
[group('dev')]
fmt-nix-check:
  nix build --no-link ".#checks.$(nix eval --impure --raw --expr builtins.currentSystem).formatting"

# Lint the deployable Helm chart, then render it with every optional pod
# metadata value set and parse the result strictly. `helm lint` accepts a
# manifest with a duplicated key; Kubernetes and Flux reject it.
[group('deploy')]
helm-lint:
  helm lint packaging/charts/kache-service
  helm template kache packaging/charts/kache-service \
    --set podAnnotations.example/annotation=set \
    --set podLabels.example/label=set \
    | kubeconform -strict -ignore-missing-schemas -summary

# Run cargo-llvm-cov and emit JSON + HTML reports under tmp/llvm-cov/.
# JSON drives the CI threshold check; HTML is uploaded as a CI artifact
# (and opened locally by `coverage-open`). `--no-report` collects
# coverage once; the two `report` invocations then emit the formats
# from that single test run. Unlike the collection command, the `report`
# subcommand has no `--workspace` flag, so every workspace package is selected
# explicitly, read from `cargo metadata` so a new crate is never left out.
# Kani-only packages currently add no runtime lines, but selecting them
# ensures any future ordinary code enters the percentage automatically.
# Collect and report coverage for the complete Cargo workspace.
[group('coverage')]
coverage:
  #!/usr/bin/env bash
  set -euo pipefail
  ./scripts/with-test-resources.sh cargo llvm-cov --all-features --workspace --no-report
  packages=()
  while IFS= read -r package; do packages+=(--package "$package"); done \
    < <(./scripts/workspace-members.sh packages)
  cargo llvm-cov report "${packages[@]}" --html --output-dir tmp/llvm-cov
  cargo llvm-cov report "${packages[@]}" --json --output-path tmp/llvm-cov/coverage.json
  just coverage-scope-check

# Fail closed if a report omits any runtime-coverage-owned Cargo workspace
# member. This is separate from the percentage threshold: an excellent
# percentage over an incomplete package set is not workspace coverage.
# Verify that coverage JSON contains every runtime-coverage-owned member.
[group('coverage')]
coverage-scope-check COVERAGE_JSON="tmp/llvm-cov/coverage.json":
  ./scripts/check-coverage-scope.sh "{{COVERAGE_JSON}}"

# Run cargo-llvm-cov and open the HTML report locally.
[group('coverage')]
coverage-open:
  ./scripts/with-test-resources.sh cargo llvm-cov --all-features --workspace --html --output-dir tmp/llvm-cov
  open tmp/llvm-cov/html/index.html || \
    xdg-open tmp/llvm-cov/html/index.html || true

# Show kache CI cache metrics from GitHub Actions.
[group('ops')]
monitor *ARGS:
  ./scripts/ci-monitor.sh {{ARGS}}

# Bump the workspace version everywhere in one shot — every publishable
# workspace crate, local path-dep pins, and Cargo.lock — via `cargo set-version` (NOT a broad
# `cargo update`, so the pinned kunobi-* git deps and the hand-maintained nix
# `outputHashes` stay valid; the flake derives `version` from Cargo.toml, so no
# hash change is needed). The VERSION is the full version, prerelease included:
# `just bump 0.5.0` for a final, `just bump 0.5.0-rc.4` for a candidate — both
# publish to crates.io (a prerelease is only served on an explicit --version).
# Then commit, open a PR, and merge; cut the tag from the merged commit with
# `just release` (never re-typed). Auto-installs `cargo-edit` on first use — it
# is not pinned in mise.toml because that compiles it in every CI run.
#
# Use a DOTTED-numeric prerelease (`-rc.4`, not `-rc4`): crates.io is permanent
# and semver orders the no-dot form lexically (`rc.2` would sort after `rc.10`).
# And don't bump back into an `-rc` for a version whose final already shipped
# (e.g. a `0.5.0-rc.5` after `0.5.0` is published) — the version gate checks
# tag==manifest, not crates.io monotonicity, so that would publish a permanent
# "prerelease of an already-released version".
# Usage: `just bump 0.5.0`  /  `just bump 0.5.0-rc.4`
[group('release')]
bump VERSION:
  #!/usr/bin/env bash
  set -euo pipefail
  # Reject the no-dot prerelease form (-rc4): it sorts lexically on crates.io,
  # which is permanent. Require -rc.4 / -alpha.2 / -beta.1 (dotted numeric).
  case "{{VERSION}}" in
    *-rc[0-9]*|*-alpha[0-9]*|*-beta[0-9]*)
      echo "use a dotted prerelease (e.g. 0.5.0-rc.4), not the no-dot form — semver sorts no-dot lexically on crates.io" >&2
      exit 1 ;;
  esac
  if ! command -v cargo-set-version >/dev/null 2>&1; then
    echo "cargo-edit (cargo set-version) not found — installing it…"
    if command -v cargo-binstall >/dev/null 2>&1; then
      cargo binstall -y cargo-edit   # prebuilt, fast
    else
      cargo install cargo-edit       # source build (one-time)
    fi
  fi
  cargo set-version --workspace {{VERSION}}
  # Mirror into the chart. Both fields track the release tag: `appVersion` names
  # the app the chart deploys, `version` is the chart's own identity in the OCI
  # registry, and publish-chart ships it from the same `v*` tag. A chart-only
  # fix is therefore a patch release of the whole thing.
  perl -i -pe 's/^version:.*$/version: {{VERSION}}/' packaging/charts/kache-service/Chart.yaml
  perl -i -pe 's/^appVersion:.*$/appVersion: "{{VERSION}}"/' packaging/charts/kache-service/Chart.yaml
  # NO --locked: set-version rewrites the lock's version entries, so --locked
  # would error "lock file needs updating". Plain check settles the lock for the
  # local crates only (it does not advance kunobi-* / registry deps).
  cargo check --workspace
  # Fail here rather than at the release floor if anything did not line up.
  ./scripts/check-version-consistency.sh
  echo "Bumped to {{VERSION}}. Commit + open a PR; after merge, cut the tag with 'just release'."

# Deliberately read-only: the value is only correct once HEAD is the tagged
# release commit, so package-publish computes it at publish time rather than
# committing it here. Run from a full clone — it refuses a shallow one.
# Show the pkgver the -git AUR package will be published with
[group('release')]
aur-pkgver:
  @./scripts/aur/vcs-pkgver.sh .

# Runs in CI on every change: the value it guards is only ever seen as AUR
# metadata, so a wrong one publishes cleanly and no build fails.
# Test the -git pkgver computation
[group('release')]
test-aur-pkgver:
  @./scripts/aur/test-vcs-pkgver.sh

# Refuses unless the tree is releasable (clean, on `main`, in sync with
# origin/main, so a tag is never cut from a dirty / off-main / un-pulled
# commit), runs the consistency gate, then pushes the tag → gated pipeline →
# crates.io. The version (final OR prerelease, e.g. 0.5.0-rc.4) comes from the
# merged manifest — never re-typed.
# Cut the release tag for the merged manifest version. Usage: `just release`
[group('release')]
release:
  #!/usr/bin/env bash
  set -euo pipefail
  [ -z "$(git status --porcelain)" ] || { echo "working tree is dirty — commit or stash first" >&2; exit 1; }
  branch="$(git rev-parse --abbrev-ref HEAD)"
  [ "$branch" = "main" ] || { echo "not on main (on '$branch') — releases are cut from main" >&2; exit 1; }
  git fetch --quiet origin main
  [ "$(git rev-parse HEAD)" = "$(git rev-parse origin/main)" ] || { echo "local main is not in sync with origin/main — pull/push first" >&2; exit 1; }
  version="$(cargo metadata --no-deps --format-version 1 \
    | python3 -c 'import json,sys; print(next(p["version"] for p in json.load(sys.stdin)["packages"] if p["name"]=="kache"))')"
  tag="v${version}"
  ./scripts/check-version-consistency.sh "$tag"
  git rev-parse -q --verify "refs/tags/$tag" >/dev/null && { echo "tag $tag already exists" >&2; exit 1; } || true
  git tag -a "$tag" -m "$tag"
  git push origin "$tag"
  echo "pushed $tag — the gated release pipeline will run; watch CI."

# Compare publishable workspace crates to crates.io (existence, max version,
# Trusted Publishing). Token optional: without one, Trusted Publishing shows
# as unknown.
# Usage: `just crates-status`
[group('release')]
crates-status *ARGS:
  python3 scripts/crates-io.py status {{ARGS}}

# One-time first publish of crates that do not exist yet, then attach Trusted
# Publishing for `publish-crates.yaml` (no GitHub Environment) and enable
# trustpub_only. Later versions are published by CI via OIDC — this recipe
# exists because Trusted Publishing cannot create a crate.
#
# Run from a clean worktree at tag v<workspace-version>. Needs
# CARGO_REGISTRY_TOKEN or `cargo login`, with scopes `publish-new` and
# `trusted-publishing`. `--allow-untagged` skips the tag check;
# `--no-trustpub-only` leaves API-token publishes enabled.
# Preview with `just crates-bootstrap-plan` (just's own `--dry-run` flag
# prints the recipe instead of reaching the script).
# Usage: `just crates-bootstrap`
[group('release')]
crates-bootstrap *ARGS:
  python3 scripts/crates-io.py bootstrap {{ARGS}}

# Print the first-publish / Trusted Publishing plan without writing.
# Usage: `just crates-bootstrap-plan`
[group('release')]
crates-bootstrap-plan:
  python3 scripts/crates-io.py bootstrap --dry-run

# Remove build artifacts.
clean:
  cargo clean
