# Adding a toolchain

1. Add the lexical row in `crates/kache-shims/src/toolchain/<id>.rs` and one line in `crates/kache-shims/src/toolchain/registry.rs`.
   - A step hook also needs a `classify` function there. It decides from a step's tool and arguments whether the step waits for a slot.
2. Add the engine row in `src/toolchain/<id>.rs` and one line in `src/toolchain/registry.rs`.
   - An optional driver also needs an `Offer` in its row: the words `kache init` offers its shim with.
3. For a driver shim that is not optional, add its name to `farm::SHIM_NAMES` in `crates/kache-shims/src/farm.rs` and to the link loops under `packaging/`. The farm does not read the registry yet. The test `the_farm_links_every_registered_driver` fails when the name is missing.
4. For a step hook or an optional driver, add its fixture in `tests/common/<id>.rs` and one line in `step_fixtures` or `optional_shim_fixtures` in `tests/common/mod.rs`. The tests `every_registered_step_hook_has_a_fixture` and `every_optional_driver_has_a_fixture` fail when the line is missing.
5. Keep the tool's own flag knowledge in its own module, not in the kit.
6. For each hidden command, add a row to the hidden-commands table in `docs/commands/reference.mdx` and a ``## `kache <command>` `` section.
7. Add a row to the "Current support" table in `docs/index.mdx`.

## The allowed-files rule

Four files may name two toolchains: `src/toolchain/registry.rs`, `crates/kache-shims/src/toolchain/registry.rs`, `tests/toolchain_interop_test.rs` and the fixture lists in `tests/common/mod.rs`. User docs may name any.

A kit file is every `.rs` file under `src/toolchain/` and `crates/kache-shims/src/toolchain/` that is not `registry.rs` and not a registered toolchain's `<id>.rs` or `<id>/`, plus the generic files listed in `src/toolchain.rs`. A kit file names no toolchain.

A file names a toolchain when it contains one of that toolchain's tokens: `toolchain::<id>`, either variable of one of its drivers, or one of its hidden commands in quotes. A driver name alone is not a token.

Three tests guard this:

- `only_listed_files_name_two_toolchains` fails when a file names two toolchains and is not listed, or when a kit file names one.
- `the_two_halves_pair_up` fails when a toolchain has a row in one half only, or registers a name twice.
- `every_hidden_command_is_in_the_command_reference` fails when `docs/commands/reference.mdx` has no ``## `kache <command>` `` heading for a hidden command.

If the kit lacks something, extend the kit. Do not copy it, and do not branch on a tool's name.
