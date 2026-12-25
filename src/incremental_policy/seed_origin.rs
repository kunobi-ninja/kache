//! Which seed a unit's private state was imported from.
//!
//! A damaged seed fails every checkout that imports it, and resetting one
//! checkout only makes its next build import the seed again. The unit
//! therefore remembers its seed for as long as it keeps state derived from
//! it, and a crash over that state retires the seed for every checkout.
//!
//! A failed archive or link step retires it too, but only until the state has
//! built once here. From then on the imported objects are known to link, and
//! the edit is at fault.

use super::worktree_seed::{MARKER, canonical_spelling, holds_seed_key, replace_empty_dir};
use super::*;
use std::time::Duration;

const ORIGIN: &str = "imported-seed.json";
/// How long to wait for the builds still copying a seed. They hold its lock
/// for one copy.
const RETIRE_WAIT: Duration = Duration::from_secs(5);
const RETIRE_RETRY: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum SeedHome {
    /// Another checkout's unit, guarded by that unit's lock.
    Checkout,
    /// The cache directory's seed store, guarded by its key locks.
    Store,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct SeedOrigin {
    home: SeedHome,
    /// The directory that holds the seed's marker.
    dir: PathBuf,
    key: String,
    /// When the marker was written, in seconds and nanoseconds. A seed
    /// published again for the same key is a different one.
    published: (i64, u32),
    /// Whether a compile over this state has succeeded here.
    built: bool,
}

impl SeedOrigin {
    /// Identify the seed in `dir`. The caller holds the seed's lock.
    pub(super) fn of(home: SeedHome, dir: &Path, key: &str) -> Option<Self> {
        Some(Self {
            home,
            dir: dir.to_path_buf(),
            key: key.to_owned(),
            published: published_at(dir)?,
            built: false,
        })
    }

    pub(super) fn load(unit: &AdaptiveUnit) -> Option<Self> {
        serde_json::from_slice(&fs::read(unit.unit_dir.join(ORIGIN)).ok()?).ok()
    }

    /// Move an imported session from `stage` into the unit's empty graph.
    /// The origin is recorded first, so no imported state is ever used
    /// without it, and forgotten if the session stays out.
    pub(super) fn install(&self, unit: &AdaptiveUnit, stage: &Path) -> bool {
        if self.store(unit) && replace_empty_dir(stage, &unit.rustc_dir) {
            return true;
        }
        Self::forget(unit);
        false
    }

    pub(super) fn store(&self, unit: &AdaptiveUnit) -> bool {
        use std::io::Write;
        let Ok(bytes) = serde_json::to_vec(self) else {
            return false;
        };
        let Ok(mut file) = tempfile::NamedTempFile::new_in(&unit.unit_dir) else {
            return false;
        };
        file.write_all(&bytes).is_ok() && file.persist(unit.unit_dir.join(ORIGIN)).is_ok()
    }

    pub(super) fn built(&self) -> bool {
        self.built
    }

    pub(super) fn mark_built(mut self, unit: &AdaptiveUnit) {
        if !self.built {
            self.built = true;
            self.store(unit);
        }
    }

    pub(super) fn forget(unit: &AdaptiveUnit) -> bool {
        remove_path_safely(&unit.unit_dir.join(ORIGIN))
    }

    /// Whether `dir` still holds the seed that was imported.
    pub(super) fn current(&self) -> bool {
        holds_seed_key(&self.dir, &self.key) && published_at(&self.dir) == Some(self.published)
    }

    /// Stop every checkout from importing this seed. A seed published in its
    /// place since the import stays. `store` is the seed store this build
    /// uses. Returns whether the seed is gone.
    pub(super) fn retire(&self, store: Option<&Path>) -> bool {
        self.retire_within(store, RETIRE_WAIT)
    }

    fn retire_within(&self, store: Option<&Path>, wait: Duration) -> bool {
        if !self.names_a_seed(store) {
            tracing::debug!(seed = %self.dir.display(), "not a seed of this store or a checkout");
            return false;
        }
        let gone = retry_within(wait, || {
            !self.current()
                || match (self.home, store) {
                    (SeedHome::Checkout, _) => self.retire_checkout(),
                    (SeedHome::Store, Some(store)) => {
                        seed_store::retire_seed(self, store, &self.key)
                    }
                    (SeedHome::Store, None) => false,
                }
        });
        let outcome = if gone { "retired" } else { "busy, not retired" };
        tracing::debug!(seed = %self.dir.display(), "incremental seed: {outcome}");
        gone
    }

    /// The record is a file that may be wrong, so its path is only believed
    /// where a seed can be: this key's place in `store`, or a unit directory
    /// under a Cargo profile.
    fn names_a_seed(&self, store: Option<&Path>) -> bool {
        match self.home {
            SeedHome::Store => {
                valid_hex_digest(&self.key)
                    && store.is_some_and(|store| {
                        self.dir == seed_store::seed_root(store).join(&self.key)
                    })
            }
            SeedHome::Checkout => {
                let unit = self.dir.file_name().and_then(|name| name.to_str());
                let profile = self.dir.ancestors().nth(3);
                unit.is_some_and(valid_hex_digest)
                    && profile.is_some_and(|profile| {
                        self.dir.parent() == Some(&profile.join(AUTO_ROOT).join(POLICY_VERSION))
                            && safe_absolute_path(profile)
                            && canonical_spelling(profile)
                    })
            }
        }
    }

    /// Withdraw the donor's marker only: its state is its own to judge.
    fn retire_checkout(&self) -> bool {
        let lock_path = self.dir.join("unit.lock");
        if unsafe_file(&lock_path) {
            return false;
        }
        let Ok(file) = OpenOptions::new().read(true).write(true).open(lock_path) else {
            return false;
        };
        if file.try_lock().is_err() {
            return false;
        }
        let _lock = UnitLock(file);
        !self.current() || remove_path_safely(&self.dir.join(MARKER))
    }
}

/// Try until `done`, for about `wait`. Slow tries count by the clock, and each
/// turn also uses up some of `wait`, so this ends whatever the clock says.
fn retry_within(wait: Duration, mut done: impl FnMut() -> bool) -> bool {
    let started = std::time::Instant::now();
    let mut left = wait;
    while !done() {
        let Some(rest) = left.checked_sub(RETIRE_RETRY) else {
            return false;
        };
        if started.elapsed() >= wait {
            return false;
        }
        left = rest;
        std::thread::sleep(RETIRE_RETRY);
    }
    true
}

fn published_at(dir: &Path) -> Option<(i64, u32)> {
    let meta = fs::symlink_metadata(dir.join(MARKER)).ok()?;
    let at = filetime::FileTime::from_last_modification_time(&meta);
    Some((at.unix_seconds(), at.nanoseconds()))
}

#[cfg(test)]
mod tests {
    use super::super::seed_store::tests::{
        SMALL, hex_key, reading, session, set_published, store_in, stored, unit_at,
    };
    use super::super::{seed_store, worktree_seed};
    use super::*;
    use std::time::SystemTime;

    const BUDGET: u64 = 1 << 20;

    struct Scenario {
        _temp: tempfile::TempDir,
        root: PathBuf,
        profile: PathBuf,
        key: String,
    }

    impl Scenario {
        /// A cache directory that holds one seed.
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let (root, profile) = store_in(&temp);
            let scenario = Self {
                _temp: temp,
                root,
                profile,
                key: hex_key("a", 'a'),
            };
            assert!(scenario.publish("donor", SystemTime::now()));
            scenario
        }

        fn publish(&self, checkout: &str, now: SystemTime) -> bool {
            let unit = session(&self.root.join(checkout), checkout.as_bytes());
            seed_store::publish_with(&unit, &self.key, &self.profile, SMALL, now)
        }

        /// A lease in a new checkout, over the store's seed if it has one.
        fn importing(&self, checkout: &str) -> (AdaptiveUnit, Lease, bool) {
            let unit = unit_at(&self.root.join(checkout));
            let mut lease = unit.try_immediate().unwrap();
            let store = reading(&self.profile);
            lease.seed_store = Some(store.clone());
            let imported = seed_store::import(&unit, &store, &self.key, BUDGET);
            (unit, lease, imported)
        }
    }

    #[test]
    fn a_crash_over_an_imported_seed_retires_it_for_every_checkout() {
        let seeds = Scenario::new();
        let (unit, lease, imported) = seeds.importing("first");
        assert!(imported);
        assert!(!lease.finish(CompileOutcome::Crash));
        assert!(stored(&seeds.profile, &seeds.key).is_none());
        assert_eq!(SeedOrigin::load(&unit), None);

        let (_, lease, imported) = seeds.importing("second");
        assert!(!imported, "nobody imports a retired seed");
        let _ = lease.finish(CompileOutcome::Crash);
        assert!(
            seeds.publish("fresh", SystemTime::now()),
            "a retired seed is replaced at once"
        );
        assert!(seeds.importing("third").2);
    }

    #[test]
    fn only_a_crash_retires_a_seed() {
        for outcome in [
            CompileOutcome::Success,
            CompileOutcome::CompileError,
            CompileOutcome::Abnormal,
        ] {
            let seeds = Scenario::new();
            let (unit, lease, imported) = seeds.importing("first");
            assert!(imported);
            let kept = lease.finish(outcome);
            assert!(stored(&seeds.profile, &seeds.key).is_some(), "{outcome:?}");
            assert_eq!(SeedOrigin::load(&unit).is_some(), kept, "{outcome:?}");
        }
    }

    /// The state outlives the build that imported it, and so does the blame.
    #[test]
    fn a_later_crash_over_kept_state_retires_the_seed() {
        for first in [CompileOutcome::Success, CompileOutcome::CompileError] {
            let seeds = Scenario::new();
            let (unit, lease, _) = seeds.importing("first");
            assert!(lease.finish(first));
            let mut lease = unit.try_immediate().unwrap();
            lease.seed_store = Some(reading(&seeds.profile));
            assert!(!lease.finish(CompileOutcome::Crash));
            assert!(stored(&seeds.profile, &seeds.key).is_none(), "{first:?}");
        }
    }

    #[test]
    fn a_crash_over_fresh_state_retires_nothing() {
        let seeds = Scenario::new();
        let (unit, lease, _) = seeds.importing("first");
        assert!(lease.finish(CompileOutcome::Success));
        assert!(unit.reset());
        let lease = unit.try_immediate().unwrap();
        assert!(!lease.finish(CompileOutcome::Crash));
        assert!(stored(&seeds.profile, &seeds.key).is_some());

        let (_, mut lease, imported) = seeds.importing("second");
        assert!(imported);
        assert!(lease.decline_worktree_bootstrap());
        assert!(!lease.finish(CompileOutcome::Crash));
        assert!(stored(&seeds.profile, &seeds.key).is_some());
    }

    #[test]
    fn a_seed_published_since_the_import_stays() {
        let seeds = Scenario::new();
        let now = SystemTime::now();
        let (unit, lease, imported) = seeds.importing("first");
        assert!(imported);
        set_published(&seeds.profile, &seeds.key, now - Duration::from_secs(7200));
        assert!(seeds.publish("newer", now));
        let origin = SeedOrigin::load(&unit).unwrap();
        // The seed can change hands while a build waits for its lock.
        assert!(seed_store::retire_seed(&origin, &seeds.profile, &seeds.key));
        assert_eq!(stored(&seeds.profile, &seeds.key).unwrap(), b"newer");
        assert!(!lease.finish(CompileOutcome::Crash));
        assert_eq!(stored(&seeds.profile, &seeds.key).unwrap(), b"newer");
    }

    #[test]
    fn retiring_waits_for_builds_still_copying_the_seed() {
        let seeds = Scenario::new();
        let (unit, _lease, _) = seeds.importing("first");
        let origin = SeedOrigin::load(&unit).unwrap();
        let reader = seed_store::lock_for_import(&seeds.profile, &seeds.key).unwrap();
        let store = Some(seeds.profile.as_path());
        assert!(!origin.retire_within(store, Duration::from_millis(30)));
        assert!(stored(&seeds.profile, &seeds.key).is_some());
        let copying = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            drop(reader);
        });
        assert!(origin.retire(store));
        copying.join().unwrap();
        assert!(stored(&seeds.profile, &seeds.key).is_none());
        assert!(origin.retire(store), "another build already retired it");
    }

    /// Counting the pauses alone would allow eleven tries here.
    #[test]
    fn slow_tries_use_up_the_wait() {
        let mut tries = 0;
        assert!(!retry_within(RETIRE_RETRY * 10, || {
            tries += 1;
            std::thread::sleep(RETIRE_RETRY * 4);
            false
        }));
        assert!((1..=3).contains(&tries), "{tries}");
        let mut tries = 0;
        assert!(retry_within(RETIRE_WAIT, || {
            tries += 1;
            tries == 3
        }));
        assert_eq!(tries, 3);
    }

    /// Each wrong record differs from a right one in a single part.
    #[test]
    fn a_record_names_a_seed_only_when_every_part_is_right() {
        let temp = tempfile::tempdir().unwrap();
        let (root, store) = store_in(&temp);
        let key = hex_key("a", 'a');
        let names = |home, dir: PathBuf, key: &str| {
            let origin = SeedOrigin {
                home,
                dir,
                key: key.to_owned(),
                published: (0, 0),
                built: false,
            };
            origin.names_a_seed(Some(&store))
        };
        let below = |profile: PathBuf, unit: &str| {
            let units = profile.join(AUTO_ROOT).join(POLICY_VERSION);
            units.join(unit)
        };
        let profile = root.join("target/debug");
        fs::create_dir_all(&profile).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&profile, root.join("link")).unwrap();
        for (right, dir) in [
            (true, below(profile.clone(), &key)),
            (false, below(profile.clone(), "unit")),
            (false, profile.join("other").join(POLICY_VERSION).join(&key)),
            (false, below(root.join("link"), &key)),
            // `join` resolves `..` in the `\\?\` paths Windows gives here.
            (
                cfg!(windows),
                below(root.join("target/../target/debug"), &key),
            ),
        ] {
            assert_eq!(
                names(SeedHome::Checkout, dir.clone(), &key),
                right,
                "{dir:?}"
            );
        }
        for (right, dir, key) in [
            (true, below(store.clone(), &key), key.as_str()),
            (false, below(store.clone(), "unit"), "unit"),
            (false, below(store.clone(), &hex_key("b", 'b')), &key),
            (false, below(profile.clone(), &key), &key),
        ] {
            assert_eq!(names(SeedHome::Store, dir.clone(), key), right, "{dir:?}");
        }
    }

    /// A record is only a file: whatever it names, a crash deletes nothing
    /// but the store's own seed and a donor unit's marker.
    #[test]
    fn a_wrong_record_deletes_nothing_outside_the_store() {
        let seeds = Scenario::new();
        let other = session(&seeds.root.join("other"), b"graph");
        worktree_seed::publish(&other, Some(&seeds.key));
        let elsewhere = seeds.root.join("elsewhere");
        fs::create_dir(&elsewhere).unwrap();
        fs::write(elsewhere.join("unit.lock"), b"").unwrap();
        fs::write(elsewhere.join(MARKER), &seeds.key).unwrap();
        // Laid out like a store, but not this cache directory's.
        let lookalike = seeds
            .root
            .join("lookalike")
            .join(AUTO_ROOT)
            .join(POLICY_VERSION)
            .join(&seeds.key);
        fs::create_dir_all(&lookalike).unwrap();
        fs::write(lookalike.join(MARKER), &seeds.key).unwrap();
        for (index, (home, dir)) in [
            (SeedHome::Store, &other.unit_dir),
            (SeedHome::Store, &elsewhere),
            (SeedHome::Store, &lookalike),
            (SeedHome::Checkout, &elsewhere),
        ]
        .into_iter()
        .enumerate()
        {
            let (unit, lease, _) = seeds.importing(&format!("receiver-{index}"));
            let origin = SeedOrigin::of(home, dir, &seeds.key).unwrap();
            assert!(origin.store(&unit));
            assert!(!lease.finish(CompileOutcome::Crash));
            assert!(dir.join(MARKER).is_file(), "{home:?} {dir:?}");
        }
        assert!(nonempty_real_directory(&other.rustc_dir));
        assert!(stored(&seeds.profile, &seeds.key).is_some());
    }

    /// State the import could not replace is not the seed's.
    #[test]
    fn a_failed_install_leaves_no_origin() {
        let seeds = Scenario::new();
        let donor = session(&seeds.root.join("other"), b"graph");
        worktree_seed::publish(&donor, Some(&seeds.key));
        let profile = seeds.root.join("other/target/debug");
        for from_store in [true, false] {
            let unit = unit_at(&seeds.root.join(format!("receiver-{from_store}")));
            let mut lease = unit.try_immediate().unwrap();
            let store = reading(&seeds.profile);
            fs::write(unit.rustc_dir.join("own"), b"state").unwrap();
            assert!(!if from_store {
                seed_store::import(&unit, &store, &seeds.key, BUDGET)
            } else {
                worktree_seed::import(&unit, &profile, &seeds.key, BUDGET)
            });
            assert_eq!(SeedOrigin::load(&unit), None, "store: {from_store}");
            lease.seed_store = Some(store);
            assert!(!lease.finish(CompileOutcome::Crash));
            assert!(stored(&seeds.profile, &seeds.key).is_some());
            assert!(donor.unit_dir.join(MARKER).is_file());
        }
    }

    #[test]
    fn a_link_failure_over_objects_that_never_built_here_retires_the_seed() {
        // Also after a compile error, which proves nothing about the objects.
        for compile_error_first in [false, true] {
            let seeds = Scenario::new();
            let (unit, mut lease, imported) = seeds.importing("first");
            assert!(imported);
            if compile_error_first {
                assert!(lease.finish(CompileOutcome::CompileError));
                assert!(stored(&seeds.profile, &seeds.key).is_some());
                lease = unit.try_immediate().unwrap();
                lease.seed_store = Some(reading(&seeds.profile));
            }
            assert!(!lease.finish(CompileOutcome::LinkError));
            assert!(!path_exists(&unit.rustc_dir));
            assert!(stored(&seeds.profile, &seeds.key).is_none());
        }
    }

    #[test]
    fn a_link_failure_over_objects_that_built_here_keeps_state_and_seed() {
        let seeds = Scenario::new();
        let (unit, lease, _) = seeds.importing("first");
        assert!(lease.finish(CompileOutcome::Success));
        let lease = unit.try_immediate().unwrap();
        assert!(lease.finish(CompileOutcome::LinkError));
        assert!(nonempty_real_directory(&unit.rustc_dir));
        assert!(stored(&seeds.profile, &seeds.key).is_some());

        // State no seed contributed to stays as well.
        let own = session(&seeds.root.join("own"), b"graph");
        let lease = own.try_immediate().unwrap();
        assert!(lease.finish(CompileOutcome::LinkError));
        assert!(nonempty_real_directory(&own.rustc_dir));
    }

    /// A checkout donor keeps its own state and offers its next session.
    #[test]
    fn a_crash_withdraws_a_checkout_donor_without_touching_its_state() {
        let seeds = Scenario::new();
        let donor = session(&seeds.root.join("other"), b"graph");
        let profile = seeds.root.join("other/target/debug");
        worktree_seed::publish(&donor, Some(&seeds.key));
        let from_donor = |checkout: &str| {
            let unit = unit_at(&seeds.root.join(checkout));
            let lease = unit.try_immediate().unwrap();
            let imported = worktree_seed::import(&unit, &profile, &seeds.key, BUDGET);
            (unit, lease, imported)
        };
        let (unit, lease, imported) = from_donor("first");
        assert!(imported);
        let origin = SeedOrigin::load(&unit).unwrap();
        let copying = File::open(&donor.lock_path).unwrap();
        copying.try_lock_shared().unwrap();
        assert!(!origin.retire_within(None, Duration::ZERO));
        assert!(worktree_seed::holds_seed_key(&donor.unit_dir, &seeds.key));
        drop(copying);

        assert!(!lease.finish(CompileOutcome::Crash));
        assert!(!path_exists(&donor.unit_dir.join(MARKER)));
        assert!(nonempty_real_directory(&donor.rustc_dir));
        assert!(!from_donor("second").2);

        worktree_seed::publish(&donor, Some(&seeds.key));
        let newer = filetime::FileTime::from_unix_time(2_000_000_000, 0);
        filetime::set_file_mtime(donor.unit_dir.join(MARKER), newer).unwrap();
        assert!(origin.retire(None), "the imported seed is gone");
        assert!(origin.retire_checkout(), "also once it has the lock");
        assert!(from_donor("third").2, "the newer one stays");
    }
}
