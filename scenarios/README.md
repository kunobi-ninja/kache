# Scenarios

Every runnable e2e or benchmark case lives under one scenario directory:

```text
scenarios/
  e2e-c-hello/
    scenario.toml
    source/

  bench-firefox/
    scenario.toml
    patches/
```

The scenario name must match its directory name. Use prefixes for readability
(`e2e-*`, `bench-*`) and tags for automation (`suite:e2e`, `suite:bench`,
`tier:gate`, `tier:nightly`, `lang:rust`, `project:firefox`).

## Selection

Selectors are ANDed.

```sh
kache-scenario --select suite:e2e --select tier:gate
kache-scenario --select suite:e2e --select lang:rust --select tier:gate
kache-scenario --list --select suite:bench --select backend:kache
kache-scenario --select suite:bench --select backend:kache --profile firefox
kache-scenario --cache-backend sccache --select suite:bench --select backend:sccache --profile firefox
kache-scenario --select suite:bench --select project:firefox
```

`--profile firefox` is shorthand for `--select name:firefox`; it does not add
`suite:bench`. Automation should pass suite tags explicitly.

## Fixture Scenario

Fixture scenarios use checked-in source under `source/`.

```toml
name = "e2e-c-hello"
tags = ["suite:e2e", "lang:cc"]

[source]
kind = "fixture"
path = "source"

[env]
CC = "$KACHE cc"

[commands]
build = "make"
clean = "make clean"

[checks.measure.warm]
min_hit_rate_pct = 90.0
```

Existing fixture `[assertions.<phase>]` tables remain the blocking e2e
correctness contract. `[checks.measure.<phase>]` is advisory only and never
fails the run.

Fixtures may declare `requires = ["tool"]` and `os = ["linux", "macos",
"windows"]`. Missing tools skip by default for local portability; CI passes
`--deny-missing-tools`, so a supported fixture cannot silently disappear.

## Clone Benchmark Scenario

Clone scenarios describe an external repository and optional file injections.

```toml
name = "bench-firefox"
tags = ["suite:bench", "project:firefox", "backend:kache", "lang:cc", "lang:cpp", "lang:rust"]

setup = ["./mach bootstrap --application-choice browser"]
setup_marker = "~/.mozbuild"
build = "./mach build"

[source]
kind = "clone"
repo = "https://github.com/mozilla-firefox/firefox.git"
ref = "FIREFOX_151_0_RELEASE"
objdir = "obj-kache-bench"

[[file]]
path = "mozconfig"
content = "mk_add_options \"export RUSTC_WRAPPER={cache}\"\n"

[checks.assert.warm]
min_key_stability_pct = 50.0
max_passthrough_pct = 40.0
max_errors = 0
```

`checks.assert` drives the bench verdict and exit code; omitted assertion
fields are not evaluated. The fields are `min_key_stability_pct`,
`max_passthrough_pct`, `max_errors`, `min_hits`, and `min_restored_bytes`. The
last two are validity floors: a phase that recompiled everything reports no hits
and restores no bytes, and without them its wall-clock reads as a flatteringly
fast build. `max_passthrough_pct` divides by real compiles: probes and
queries such as `rustc -vV` are left out of both sides of the ratio.
`checks.measure` warnings are advisory only.

`checks.measure.<phase>` can also list `known_passthrough`: the reasons the
scenario still passes real compiles through for, as prefixes of the label the
bench exports (`category|detail`, with paths shown as `<path>`). Any other
reason warns, so a newly unsupported flag or file shows up the first night it
appears. Probes (`not-a-compile`) are never checked. The goal is an empty list:
delete an entry once kache caches that case.

```toml
[checks.measure.warm]
known_passthrough = [
  "unsupported|rustc build-script probe",
  "unsupported|cc unsupported flag(s): -Ofast — not yet",
]
```

`{cache}` expands to the selected compiler-cache binary (`kache` by default,
`sccache` with `--cache-backend sccache`); `{kache}` remains supported for
older scenarios.

### The same-worktree warm phase

`--warm-same-tree` adds a third phase between `cold` and the cross-clone `warm`:
clone-a is rebuilt in place with its objdir wiped and the store left warm. Same
absolute path, so it measures restore cost with the path-portability question
held constant — the everyday "I cleaned my `target/`" case. Its own gate is
`[checks.assert.warm-same-tree]`, evaluated separately from `[checks.assert.warm]`
and folded into the same exit code.

hk, eza and aube run all three phases through Kache, sccache, and mbx. See the
per-PR perf gate in `.github/workflows/perf-gate.yml`, and `just bench-pr`
to run one Kache side locally. Both warm phases start from the cold snapshot.

### The fresh-runner phase

`--fresh-runner` adds a phase after the cross-clone `warm` that measures a new
CI machine which kept only the kache store, the way a CI action restores it
from a tarball. Before the timed build:

- clone-a is removed and checked out again at the same absolute path, so
  every file has a new modification time;
- the run's own home directory (`runner-home/` in the work dir, used as `HOME`
  and `CARGO_HOME` by every phase of the run) is emptied, and the untimed
  `prepare` runs again, so the registry is unpacked with new directory times;
- the daemon of the earlier phases is stopped and a new one is started;
- the store is replaced by the cold snapshot, without the event log, daemon
  socket and session files.

`RUSTUP_HOME` keeps pointing at the toolchain the harness found, and the
scenario's `setup` does not run again: the toolchain belongs to the runner
image. A scenario that keeps tools under the home directory needs them on
`PATH` or in its `[env]` to use this phase.

The phase reports its wall clock, wrapper calls, hits and misses, build-script
runs replayed and run again, restored bytes and the mean wrapper time per hit.
Its gates are `[checks.assert.fresh-runner]` and
`[checks.measure.fresh-runner]`. It is kache-only, cannot be combined with a
pull scenario, and no CI workflow passes it yet. Run it with:

```sh
just bench hk --fresh-runner
```

Every benchmark keeps root-level `report-*`, `build-*`, `wrapper-*`, and result
JSON files as the latest run for `--retry`, and also archives those artifacts to
`runs/<YYYYMMDDTHHMMSSZ>-<backend>-<pid>/` so repeated runs are preserved.
Kache benchmark runs also write `trace-cold.json` and `trace-warm.json` in
Perfetto/Chrome trace format. mbx runs write the same filenames by pointing
the store at the scratch cache dir and running `mbx cache trace` on the
session JSONL that phase created. sccache benchmark runs write
`report-*.sccache.json` plus `report-*.sccache-adv.txt` from sccache's own
stats commands. `--trace-keys` is kache-only and adds `key-diff.{json,md}` for
cache-key divergence analysis.

### Untimed preparation

`prepare = "cargo fetch --locked"` runs once in each clone after the file
injections and before the first phase that builds there, outside the timer.
Use it for work the first timed build would otherwise absorb: dependency
downloads and toolchain installs. It sees the scenario `[env]` but not the
cache wrapper, so it must fetch, not compile. Its output goes to
`prepare-<phase>.log`, and the result JSON records the command and its
`wall_ms` under that phase's `prepare` key, separate from the phase's own
wall clock.

Backend-specific benchmark scenarios should keep their source patches under the
scenario's own `patches/` directory so kache and sccache requirements remain
auditable if they diverge.

## File Injection

Clone scenarios can modify a fresh checkout before each build:

| `mode` | Behavior |
|---|---|
| `write` | create or replace a file; default |
| `append` | append to an existing repo-owned file |
| `patch` | apply a unified diff with `git apply` |

Use `content_file` for larger payloads, relative to the scenario directory:

```toml
[[file]]
path = "gfx/wr/webrender/build.rs"
mode = "patch"
content_file = "patches/firefox-generated-source-relative.patch"
```

Prefer `[env]` first, then `write`, then `append`, then `patch`. Patches are
ref-fragile and usually need regeneration when `source.ref` changes.
