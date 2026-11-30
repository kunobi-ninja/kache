//! `go test` under a test lease: one wait for test slots, then `-p` from the
//! slots held, so the run neither starves compiles nor starts a process per
//! CPU. Go's own test result cache is untouched: `-exec` is never used.

use std::ffi::OsString;
use std::path::Path;

use kache_config::InvocationEnv;

use super::GO_LABEL;
use super::flags::{GoEnv, UserFlags, injected};
use crate::scheduler::{self, TestWant};
use crate::test_runner::{LeasedRun, TestEnv, run_failed_as, run_leased, wait_budget, want_for};

/// The weight key of a `go test` run: the working directory and a digest of its
/// package arguments, so each package set keeps its own memory history.
fn go_test_key(cwd: &Path, packages: &[OsString]) -> String {
    let mut joined = Vec::new();
    for (index, package) in packages.iter().enumerate() {
        if index > 0 {
            joined.push(0);
        }
        joined.extend_from_slice(package.as_encoded_bytes());
    }
    let digest = blake3::hash(&joined).to_hex();
    format!("test:go:{}:{}", cwd.display(), &digest[..16])
}

/// What the run asks for, `w` being the slots of the largest process in the
/// last run with this key (go, a compile or link step, or a test binary).
/// Without a user `-p` it is elastic from one process. With one it holds that
/// many processes' worth; an invalid one holds one process's worth, and go
/// reports the error itself.
fn go_test_want(user_p: Option<Option<u32>>, w: u32) -> TestWant {
    match user_p {
        None => TestWant::Elastic(w),
        Some(Some(n)) => want_for(Some(n.saturating_mul(w)), w),
        Some(None) => TestWant::Fixed(w),
    }
}

/// How many spare slots an elastic run keeps: half of those above the compile
/// reserve, so it leaves the rest to compiles and other tests. A user `-p`
/// is a fixed ask and keeps all of it.
fn spare_cap(user_p: Option<Option<u32>>, pool: u32) -> Option<u32> {
    user_p
        .is_none()
        .then(|| pool.saturating_sub(scheduler::reserve_for(pool)) / 2)
}

/// The `-p` that fits the `held` slots when a test process takes `w`.
fn go_test_parallelism(held: u32, w: u32) -> u32 {
    (held / w.max(1)).max(1)
}

/// Whether this `go test` takes a lease: not when it only compiles or lists,
/// runs inside a test that already holds slots, or has no scheduler.
fn leases(flags: &UserFlags, covered: bool, scheduler_on: bool) -> bool {
    scheduler_on && !covered && !flags.compile_only && !flags.list
}

/// Run `go test` with `args` (already carrying `-toolexec` when it was
/// injected) and return its exit code. A run that takes no lease execs go as
/// the other subcommands do.
pub(super) fn run_go_test(
    env: &InvocationEnv,
    go: &Path,
    args: Vec<OsString>,
    flags: &UserFlags,
    go_env: &GoEnv,
    depth: &str,
) -> i32 {
    let mut command = match env.command(go) {
        Ok(command) => command,
        Err(error) => return run_failed_as(GO_LABEL, go.as_os_str(), &error),
    };
    // Like `kache test-runner`: a load error, a disabled kache or no scheduler
    // means no lease.
    let config = crate::config::Config::load_for(env)
        .ok()
        .filter(|config| config.scheduler && !config.disabled);
    let covered = config.as_ref().is_some_and(|config| {
        scheduler::lease_covers(
            go_env.lease.as_deref(),
            &scheduler::scheduler_root(&config.cache_dir),
        )
    });
    let scheduler_on = config.is_some();
    let Some(config) = config.filter(|_| leases(flags, covered, scheduler_on)) else {
        command
            .args(&args)
            .env(kache_shims::GO_SHIM.depth_env, depth);
        return crate::go_toolexec::exec_unchanged(command, go.as_os_str(), GO_LABEL);
    };
    let test_env = TestEnv {
        nextest_mode: go_env.nextest_mode.clone(),
        rust_test_threads: None,
        lease: go_env.lease.clone(),
        pkg_name: None,
    };
    let cwd = env.cwd().map(Path::to_path_buf).unwrap_or_default();
    let key = go_test_key(&cwd, &flags.packages);
    let w = scheduler::test_floor(&config.cache_dir, &key).max(1);
    run_leased(
        LeasedRun {
            cache_dir: &config.cache_dir,
            key: &key,
            want: go_test_want(flags.p, w),
            wait: wait_budget(&test_env),
            label: GO_LABEL,
            shrink: false,
            spare_cap: spare_cap(flags.p, scheduler::default_pool_size()),
        },
        |lease| {
            let args = match lease.filter(|_| flags.p.is_none()) {
                Some(lease) => injected(
                    &args,
                    &[format!("-p={}", go_test_parallelism(lease.held(), w)).into()],
                ),
                None => args,
            };
            command
                .args(&args)
                .env(kache_shims::GO_SHIM.depth_env, depth);
            if let Some(lease) = lease {
                command.env(scheduler::TEST_LEASE_ENV, lease.marker_path());
            }
            command
        },
    )
}

#[cfg(test)]
mod tests {
    use super::super::flags::{Subcommand, scan_command_line};
    use super::*;

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    #[test]
    fn the_key_digests_packages_and_ignores_flags() {
        let key = go_test_key(Path::new("/w"), &os(&["./a", "./b"]));
        assert!(key.starts_with("test:go:/w:"));
        assert_eq!(key.rsplit(':').next().unwrap().len(), 16);
        let scanned = scan_command_line(
            Subcommand::Test,
            &os(&["test", "-run", "X", "./a", "./b", "-v"]),
        );
        assert_eq!(key, go_test_key(Path::new("/w"), &scanned.packages));
        // blake3("./a\0./b"), first 16 hex digits.
        assert_eq!(key, "test:go:/w:65e016b03b83ae71");
        assert_ne!(key, go_test_key(Path::new("/w"), &os(&["./a./b"])));
        assert_ne!(key, go_test_key(Path::new("/w"), &os(&["./a"])));
        assert_ne!(key, go_test_key(Path::new("/v"), &os(&["./a", "./b"])));
    }

    #[test]
    fn sizing_follows_processes() {
        assert_eq!(go_test_want(None, 2), TestWant::Elastic(2));
        assert_eq!(go_test_want(Some(Some(3)), 2), TestWant::Fixed(6));
        assert_eq!(
            go_test_want(Some(Some(u32::MAX)), 2),
            TestWant::Fixed(u32::MAX)
        );
        assert_eq!(spare_cap(None, 8), Some(3));
        assert_eq!(spare_cap(None, 1), Some(0));
        assert_eq!(spare_cap(Some(Some(2)), 8), None);
        assert_eq!(go_test_parallelism(6, 2), 3);
        assert_eq!(go_test_parallelism(1, 2), 1);
        assert_eq!(go_test_parallelism(5, 0), 5);
    }

    #[test]
    fn an_invalid_user_p_asks_for_one_process_worth_of_slots() {
        assert_eq!(go_test_want(Some(None), 3), TestWant::Fixed(3));
        assert_eq!(spare_cap(Some(None), 8), None);
    }

    #[test]
    fn compile_only_listing_covered_or_off_take_no_lease() {
        let flags = |c, l| UserFlags {
            compile_only: c,
            list: l,
            ..UserFlags::default()
        };
        assert!(leases(&flags(false, false), false, true));
        assert!(!leases(&flags(true, false), false, true));
        assert!(!leases(&flags(false, true), false, true));
        assert!(!leases(&flags(false, false), true, true));
        assert!(!leases(&flags(false, false), false, false));
    }
}
