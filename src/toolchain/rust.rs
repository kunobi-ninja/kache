//! Rust's rows in the engine half of the toolchain registry.

use super::{DriverShim, HookCommand, LoopWords, Toolchain};
use crate::LogMode;

/// The `cargo` shim.
pub(crate) const CARGO_SHIM: DriverShim = DriverShim {
    names: &kache_shims::toolchain::rust::CARGO,
    words: LoopWords {
        tool: "Cargo",
        manages: "Rust",
        example: Some("$HOME/.cargo/bin/cargo"),
    },
    // When Blaze calls the shim back, the shim runs the Cargo it found before
    // it started Blaze.
    select: Some(crate::blaze::returning_cargo),
    run: crate::cargo_proxy::run_shim,
};

pub(super) const TOOLCHAIN: Toolchain = Toolchain {
    names: &kache_shims::toolchain::rust::TOOLCHAIN,
    drivers: &[CARGO_SHIM],
    // Cargo's target runner.
    commands: &[HookCommand {
        command: "test-runner",
        log: Some(LogMode::Wrapper),
        run: crate::test_runner::run,
    }],
    // Set by nextest in every test binary it runs.
    harness_env: &["NEXTEST_EXECUTION_MODE"],
};

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::Path;

    use super::super::driver::loop_message;
    use super::super::{Entry, driver_shim, entry, entry_in, toolchains, under_test_harness};
    use super::CARGO_SHIM;
    use crate::LogMode;

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    #[test]
    fn the_rust_rows_route_cargo_and_the_test_runner() {
        assert_eq!(
            driver_shim("cargo").map(|shim| shim.names.real_env),
            Some("KACHE_REAL_CARGO")
        );
        assert!(driver_shim("rustdoc").is_none());
        let argv = os(&["cargo", "build"]);
        assert!(matches!(
            entry_in(toolchains(), &argv, false, |_| false),
            Some(Entry::Driver(shim)) if shim.names.name == "cargo"
        ));
        let argv = os(&["kache", "test-runner", "/t/p"]);
        match entry_in(toolchains(), &argv, false, |_| false) {
            Some(Entry::Command(command, args)) => {
                assert_eq!(command.command, "test-runner");
                assert_eq!(command.log, Some(LogMode::Wrapper));
                assert_eq!(args, &argv[2..]);
            }
            _ => panic!("kache test-runner is a hidden command"),
        }
        assert!(under_test_harness(|name| {
            (name == "NEXTEST_EXECUTION_MODE").then(OsString::new)
        }));
    }

    #[test]
    fn the_cargo_row_renders_the_pinned_loop_message() {
        assert_eq!(
            loop_message(
                &CARGO_SHIM,
                Path::new("/opt/other-tool/shims-1834/cargo"),
                8
            ),
            "the Cargo program kache found, `/opt/other-tool/shims-1834/cargo`, started kache's \
             Cargo shim again, and the chain is now 8 levels deep. That program is probably \
             another tool's shim, mise for example, that runs the first `cargo` on PATH when \
             the tool does not manage Rust. Set KACHE_REAL_CARGO to the real Cargo, for \
             example $HOME/.cargo/bin/cargo."
        );
    }

    #[test]
    fn test_runner_args_take_everything_after_the_subcommand() {
        let args = |argv: &[OsString]| match entry(argv, false) {
            Some(Entry::Command(_, args)) => Some(args.to_vec()),
            _ => None,
        };
        let argv = os(&[
            "kache",
            "test-runner",
            "/t/probe-0123456789abcdef",
            "--exact",
        ]);
        assert_eq!(
            args(&argv),
            Some(argv[2..].to_vec()),
            "the binary and its arguments"
        );
        assert_eq!(args(&os(&["kache", "test-runner"])), Some(Vec::new()));
        assert_eq!(args(&os(&["kache", "rustc", "test-runner"])), None);
        assert_eq!(args(&os(&["kache"])), None);
        // A compile through a shim whose first input is named `test-runner`.
        assert_eq!(
            args(&os(&["/x/shims/cc", "test-runner", "-o", "app"])),
            None
        );
    }
}
