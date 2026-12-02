# Kinds not built yet

Each kind below gets its slot in the registry with its first user.

- Step hook: a hidden command that runs once per step of another tool's build. It takes an `Entry` variant and a lexical row.
- Optional shim offer: a shim that `kache init` offers instead of linking by default. It takes a field on `DriverShim`.
- Build lease: a lease held for a whole build, not a test run. It takes a kit file beside `test_lease.rs`.
- Setup step: work `kache init` does for one toolchain. It takes a field on `Toolchain`.
- Wrapped command: a command kache runs on behalf of a tool. It takes an `Entry` variant.
