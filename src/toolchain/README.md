# Toolchains

A language or build tool plugs into kache through one registry. Read this before you change code that names a tool.

## Two kinds of integration

A cached compiler implements `Compiler` and registers in `COMPILER_ADAPTERS` (`src/compiler/mod.rs`). Everything else a language or build tool brings registers a row in `TOOLCHAINS`. The two lists stay apart because `Compiler` is built around a cache key.

## Two halves

Names live in `crates/kache-shims/src/toolchain/`, the lexical half. Of the two halves, the frontend can link only `kache-shims`. It routes by name before the engine starts, so the names are const data and pure functions.

Behaviour lives in this folder, the engine half. The test `the_two_halves_pair_up` keeps each toolchain's two rows together.

## What a row carries

| Capability | Generic part | What a toolchain supplies |
| --- | --- | --- |
| Driver shim | Real-tool lookup, loop guard, loop message (`driver.rs`) | Names, the two variables, the words of the message, an optional selector, the run function |
| Driver test under a lease | The gate, the floor, the wait and the run without a lease (`test_lease.rs`) | Whether the run is eligible, its weight key, what it asks for and its arguments |
| Step hook | Help, usage, the direct or paced run of a step, its event (`step.rs`) | The command name, its help line, a `classify` function, the unit a step builds |
| Hidden hook command | Routing by argv[1], log mode (`src/toolchain.rs`) | The command name and its run function |
| Optional shim offer | The decision in `kache init`, `--with`, the lines init prints (`offer.rs`) | The title, the pitch and the note of the offer |
| Shim probe | One loop over all rows (`src/shim_diagnostics.rs`) | The tool, the label, the arguments and variables, the fix text, what a missing tool and an unlinked shim report |
| Harness variables | `under_test_harness` | The variables its test harness sets |

## The kit

Toolchains share these files and name none of themselves in them.

- `driver.rs`: the real tool, the loop guard, the message.
- `offer.rs`: the optional shims of `kache init`, from the decision to the lines it prints.
- `step.rs`: one step of a build, run as it is or under a permit.
- `test_lease.rs`: the test lease, the lease marker, signal forwarding, peak RSS.
- `src/process.rs`: exec or wait, exit codes and signals.
- `src/scheduler/step.rs`: step scopes and the keyless permit.
- `crates/kache-client/src/replace.rs`: replacing the process in the client.
- `crates/kache-client/src/frontend.rs`: sending a call under a driver's name to the engine.

## Members

`rust.rs` holds the rows of Rust. It points at `cargo_proxy` and `test_runner`, which stay where they are. `go.rs` holds the rows of Go.

## The rule

A kit file names no toolchain. Four files may name two: the two `registry.rs` list files, `tests/toolchain_interop_test.rs` and the fixture lists in `tests/common/mod.rs`. No other Rust file under `src/`, `tests/`, `crates/kache-shims/src/` or `crates/kache-client/src/` names a second toolchain. The guard tests in `src/toolchain.rs` fail when this breaks.

## More

- [Adding a toolchain](adding-a-toolchain.md)
- [Kinds not built yet](future-kinds.md)
