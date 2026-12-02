//! How `go test` uses a test lease: the slots it asks for and the `-p` that
//! fits the slots it got. Go's own test result cache is untouched: `-exec` is
//! never used.

use std::ffi::OsString;
use std::path::Path;

use super::super::test_lease::{Held, test_slots, want_for, weight_key};
use super::flags::{UserFlags, injected};
use crate::scheduler::TestWant;

/// The weight key of a `go test` run: the working directory and a digest of its
/// package arguments, so each package set keeps its own memory history.
pub(super) fn key(cwd: &Path, packages: &[OsString]) -> String {
    let mut joined = Vec::new();
    for (index, package) in packages.iter().enumerate() {
        if index > 0 {
            joined.push(0);
        }
        joined.extend_from_slice(package.as_encoded_bytes());
    }
    let digest = blake3::hash(&joined).to_hex();
    weight_key(
        kache_shims::toolchain::go::TOOLCHAIN.id,
        &[&cwd.to_string_lossy(), &digest[..16]],
    )
}

/// What the run asks for, `floor` being the slots of the largest process in the
/// last run with this key (go, a compile or link step, or a test binary).
/// Without a user `-p` it is elastic from one process. With one it holds that
/// many processes' worth. An invalid one holds one process's worth, and go
/// reports the error itself.
pub(super) fn want(user_p: Option<Option<u32>>, floor: u32) -> TestWant {
    let declared = user_p.map(|p| p.unwrap_or(1).saturating_mul(floor));
    want_for(declared, floor)
}

/// How many spare slots an elastic run keeps: half of those tests can take, so
/// it leaves the rest to compiles and other tests. A user `-p` is a fixed ask
/// and keeps all of it.
pub(super) fn spare_cap(user_p: Option<Option<u32>>, pool: u32) -> Option<u32> {
    user_p.is_none().then(|| test_slots(pool) / 2)
}

/// `args` with the `-p` that fits the slots held. A user `-p` stays, and a run
/// without a lease gets none.
pub(super) fn args_with_p(
    args: Vec<OsString>,
    user_p: Option<Option<u32>>,
    held: Option<Held>,
) -> Vec<OsString> {
    match held {
        Some(held) if user_p.is_none() => {
            let processes = (held.slots / held.floor).max(1);
            injected(&args, &[format!("-p={processes}").into()])
        }
        _ => args,
    }
}

/// Whether this `go test` can take a lease: not when it only compiles or lists.
pub(super) fn eligible(flags: &UserFlags) -> bool {
    !flags.compile_only && !flags.list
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
        let key_of = |cwd: &str, packages: &[&str]| key(Path::new(cwd), &os(packages));
        // blake3("./a\0./b"), first 16 hex digits.
        let both = key_of("/w", &["./a", "./b"]);
        assert_eq!(both, "test:go:/w:65e016b03b83ae71");
        let scanned = scan_command_line(
            Subcommand::Test,
            &os(&["test", "-run", "X", "./a", "./b", "-v"]),
        );
        assert_eq!(key(Path::new("/w"), &scanned.packages), both);
        assert_ne!(key_of("/w", &["./a./b"]), both);
        assert_ne!(key_of("/w", &["./a"]), both);
        assert_ne!(key_of("/v", &["./a", "./b"]), both);
    }

    #[test]
    fn the_want_follows_the_processes_go_starts() {
        assert_eq!(want(None, 2), TestWant::Elastic(2));
        assert_eq!(want(Some(Some(3)), 2), TestWant::Fixed(6));
        assert_eq!(want(Some(Some(u32::MAX)), 2), TestWant::Fixed(u32::MAX));
    }

    #[test]
    fn an_invalid_user_p_holds_one_process_worth() {
        assert_eq!(want(Some(None), 3), TestWant::Fixed(3));
        assert_eq!(spare_cap(Some(None), 8), None);
    }

    #[test]
    fn an_elastic_run_keeps_half_of_the_test_slots_as_spare() {
        assert_eq!(spare_cap(None, 8), Some(3));
        assert_eq!(spare_cap(None, 1), Some(0));
        assert_eq!(spare_cap(Some(Some(2)), 8), None);
    }

    #[test]
    fn p_is_the_processes_that_fit_the_slots_held() {
        let with = |slots, floor| {
            args_with_p(
                os(&["test", "-C", "d", "./..."]),
                None,
                Some(Held { slots, floor }),
            )
        };
        assert_eq!(with(6, 2), os(&["test", "-C", "d", "-p=3", "./..."]));
        assert_eq!(with(5, 2), os(&["test", "-C", "d", "-p=2", "./..."]));
        assert_eq!(with(1, 2), os(&["test", "-C", "d", "-p=1", "./..."]));
    }

    #[test]
    fn a_user_p_is_kept() {
        for user_p in [Some(Some(4)), Some(None)] {
            let args = os(&["test", "-p=4", "./..."]);
            let held = Some(Held { slots: 6, floor: 2 });
            assert_eq!(args_with_p(args.clone(), user_p, held), args);
        }
    }

    #[test]
    fn no_lease_means_no_injected_p() {
        let args = os(&["test", "./..."]);
        assert_eq!(args_with_p(args.clone(), None, None), args);
    }

    #[test]
    fn compile_only_and_listing_runs_are_not_eligible() {
        let eligible = |compile_only, list| {
            eligible(&UserFlags {
                compile_only,
                list,
                ..UserFlags::default()
            })
        };
        assert!(eligible(false, false));
        assert!(!eligible(true, false));
        assert!(!eligible(false, true));
    }
}
