//! The cache directory as a donor of incremental state.
//!
//! A donor checkout is found through the target directories the store
//! tracks, by path. That misses a checkout in another mount namespace or
//! container, where the recorded path names the receiver's own target, and a
//! checkout that has been deleted. After a successful portable compile, the
//! newest finalized session is therefore also kept under the cache directory,
//! laid out like a Cargo profile. A receiver with no donor of its own imports
//! it through the ordinary donor checks (see [`super::worktree_seed`]): the
//! same key, the same lock and the same independent copies.

use super::worktree_seed::{CopyBudget, MARKER, MAX_COPY_FILES, copy_tree};
use super::*;
use std::io;
use std::time::Duration;

/// The seed store's directory under the cache directory.
const SEED_STORE_DIR: &str = "incremental-seeds";
/// Prefix of a seed still being written. Never a valid seed name, so the
/// donor import skips it.
const SCRATCH_PREFIX: &str = "seed-";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Limits {
    /// Smaller sessions are cheap to rebuild and are not kept.
    min_bytes: u64,
    /// Largest session one seed holds: the import budget.
    max_bytes: u64,
    /// Bytes all seeds may hold together.
    store_bytes: u64,
    /// Seeds kept, well below the 256 entries a donor scan reads.
    seeds: usize,
    /// A key's seed is replaced at most this often.
    republish_after: Duration,
}

/// The store's limits around the import budget, `max_bytes`.
fn limits(max_bytes: u64) -> Limits {
    Limits {
        min_bytes: 32 << 20,
        max_bytes,
        store_bytes: 8 << 30,
        seeds: 128,
        republish_after: Duration::from_secs(30 * 60),
    }
}

/// Where a lease keeps its finalized session after a successful compile.
#[derive(Clone, Debug)]
pub(super) struct SeedStore {
    profile: PathBuf,
    limits: Limits,
}

/// The seed store, as the donor profile path the import reads. The import
/// accepts only a canonical path, so the cache directory is resolved first.
pub(crate) fn seed_store_profile(cache_dir: &Path) -> Option<PathBuf> {
    Some(fs::canonicalize(cache_dir).ok()?.join(SEED_STORE_DIR))
}

/// Remove every kept seed. An import copying one fails and its compile
/// starts without a seed.
pub(crate) fn clear_seed_store(cache_dir: &Path) -> io::Result<()> {
    match fs::remove_dir_all(cache_dir.join(SEED_STORE_DIR)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

impl Lease {
    /// Keep this lease's finalized session in the seed store at `profile`
    /// once a portable compile succeeds. A seed holds at most `max_bytes`,
    /// the import budget.
    pub(crate) fn keep_seed_in(&mut self, profile: PathBuf, max_bytes: u64) {
        self.seed_store = Some(SeedStore {
            profile,
            limits: limits(max_bytes),
        });
    }
}

/// Keep the unit's newest finalized session as the seed for `key`. The
/// caller holds the unit's lock, so the session cannot change underneath.
pub(super) fn publish(unit: &AdaptiveUnit, key: Option<&str>, store: Option<&SeedStore>) {
    if let (Some(key), Some(store)) = (key, store) {
        publish_with(unit, key, &store.profile, store.limits, SystemTime::now());
    }
}

/// Returns whether a seed was installed for `key`.
fn publish_with(
    unit: &AdaptiveUnit,
    key: &str,
    profile: &Path,
    limits: Limits,
    now: SystemTime,
) -> bool {
    let root = profile.join(AUTO_ROOT).join(POLICY_VERSION);
    let dest = root.join(key);
    if !valid_hex_digest(key) || published_since(&dest, now, limits.republish_after) {
        return false;
    }
    if fs::create_dir_all(&root).is_err() {
        return false;
    }
    let Ok(stage) = tempfile::Builder::new()
        .prefix(SCRATCH_PREFIX)
        .tempdir_in(&root)
    else {
        return false;
    };
    let rustc = stage.path().join("rustc");
    let mut budget = CopyBudget {
        files: MAX_COPY_FILES,
        bytes: limits.max_bytes,
    };
    if fs::create_dir(&rustc).is_err()
        || copy_tree(&unit.rustc_dir, &rustc, &mut budget, 0).is_err()
        || limits.max_bytes - budget.bytes < limits.min_bytes
        || File::create(stage.path().join("unit.lock")).is_err()
        || fs::write(stage.path().join(MARKER), key).is_err()
    {
        return false;
    }
    let installed = install(stage.path(), &dest);
    evict(&root, key, limits, now);
    installed
}

/// Whether the seed at `dest` was published less than `window` before `now`.
fn published_since(dest: &Path, now: SystemTime, window: Duration) -> bool {
    fs::symlink_metadata(dest.join(MARKER))
        .and_then(|meta| meta.modified())
        .is_ok_and(|at| now.duration_since(at).is_ok_and(|age| age < window))
}

/// Move the staged seed to `dest`. An existing seed is replaced in place
/// under its own lock, marker last, so an import never sees a mixture; a seed
/// an import holds stays as it is.
fn install(stage: &Path, dest: &Path) -> bool {
    if !real_directory(dest) {
        return fs::rename(stage, dest).is_ok();
    }
    let Some(_lock) = lock_seed(dest) else {
        return false;
    };
    remove_path_safely(&dest.join(MARKER))
        && remove_path_safely(&dest.join("rustc"))
        && fs::rename(stage.join("rustc"), dest.join("rustc")).is_ok()
        && fs::rename(stage.join(MARKER), dest.join(MARKER)).is_ok()
}

/// The seed's lock, when no import holds it.
fn lock_seed(seed: &Path) -> Option<UnitLock> {
    let path = seed.join("unit.lock");
    if unsafe_file(&path) {
        return None;
    }
    let file = OpenOptions::new().read(true).write(true).open(path).ok()?;
    file.try_lock().ok()?;
    Some(UnitLock(file))
}

/// Keep the most recently published seeds within the store's limits, and
/// sweep scratch an interrupted publish left behind. `keep` always stays.
fn evict(root: &Path, keep: &str, limits: Limits, now: SystemTime) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    let mut seeds = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with(SCRATCH_PREFIX) {
            let stale = fs::symlink_metadata(&path)
                .and_then(|meta| meta.modified())
                .is_ok_and(|at| {
                    now.duration_since(at)
                        .is_ok_and(|age| age >= limits.republish_after)
                });
            if stale {
                let _ = fs::remove_dir_all(&path);
            }
        } else if valid_hex_digest(&name) && real_directory(&path) {
            let published = fs::symlink_metadata(path.join(MARKER))
                .and_then(|meta| meta.modified())
                .unwrap_or(UNIX_EPOCH);
            seeds.push((published, name, path));
        }
    }
    seeds.sort_by_key(|seed| std::cmp::Reverse(seed.0));
    let (mut kept, mut total) = (0usize, 0u64);
    for (_, name, path) in seeds {
        let bytes = tree_bytes(&path, 0);
        let fits = kept < limits.seeds && total.saturating_add(bytes) <= limits.store_bytes;
        if fits || name == keep || !remove_seed(&path) {
            kept += 1;
            total = total.saturating_add(bytes);
        }
    }
}

/// Remove a seed no import holds. Its marker goes first, so a partial removal
/// is never imported.
fn remove_seed(seed: &Path) -> bool {
    let Some(_lock) = lock_seed(seed) else {
        return false;
    };
    let removed = remove_path_safely(&seed.join(MARKER));
    // The open lock file can outlive the directory on Windows; it is empty.
    let _ = fs::remove_dir_all(seed);
    removed
}

/// Bytes of the regular files under `path`, to the depth a seed can have.
fn tree_bytes(path: &Path, depth: usize) -> u64 {
    if depth > 10 {
        return 0;
    }
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| match entry.file_type() {
            Ok(kind) if kind.is_dir() => tree_bytes(&entry.path(), depth + 1),
            Ok(kind) if kind.is_file() => entry.metadata().map_or(0, |meta| meta.len()),
            _ => 0,
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::super::worktree_seed::import;
    use super::*;

    const SMALL: Limits = Limits {
        min_bytes: 1,
        max_bytes: 1 << 20,
        store_bytes: 1 << 20,
        seeds: 8,
        republish_after: Duration::from_secs(30 * 60),
    };

    fn unit_at(root: &Path) -> AdaptiveUnit {
        let profile = root.join("target/debug");
        fs::create_dir_all(profile.join("deps")).unwrap();
        let args = RustcArgs::parse(&[
            "/toolchain/bin/rustc".into(),
            "--crate-name".into(),
            "sample".into(),
            "src/lib.rs".into(),
            "--out-dir".into(),
            profile.join("deps").display().to_string(),
            "-Cincremental=".to_owned() + profile.join("incremental").to_str().unwrap(),
            "-Cextra-filename=-1234abcd".into(),
            "-Zremap-cwd-prefix=/src".into(),
        ])
        .unwrap();
        AdaptiveUnit::eligible(&args, b"guard").unwrap()
    }

    /// A unit whose newest finalized session holds `graph`.
    fn session(root: &Path, graph: &[u8]) -> AdaptiveUnit {
        let unit = unit_at(root);
        let lease = unit.try_immediate().unwrap();
        let dir = unit.rustc_dir.join("crate/s-123-finished");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("dep-graph.bin"), graph).unwrap();
        assert!(lease.finish(CompileOutcome::Success));
        unit
    }

    fn seed_root(profile: &Path) -> PathBuf {
        profile.join(AUTO_ROOT).join(POLICY_VERSION)
    }

    fn stored(profile: &Path, key: &str) -> Option<Vec<u8>> {
        fs::read(
            seed_root(profile)
                .join(key)
                .join("rustc/crate/s-123-finished/dep-graph.bin"),
        )
        .ok()
    }

    fn set_published(profile: &Path, key: &str, at: SystemTime) {
        filetime::set_file_mtime(
            seed_root(profile).join(key).join(MARKER),
            filetime::FileTime::from_system_time(at),
        )
        .unwrap();
    }

    fn store_in(temp: &tempfile::TempDir) -> (PathBuf, PathBuf) {
        let root = fs::canonicalize(temp.path()).unwrap();
        let cache = root.join("cache");
        fs::create_dir_all(&cache).unwrap();
        (root, seed_store_profile(&cache).unwrap())
    }

    #[test]
    fn the_store_profile_is_canonical_and_under_the_cache_directory() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        fs::create_dir(root.join("cache")).unwrap();
        assert_eq!(
            seed_store_profile(&root.join("cache/../cache")),
            Some(root.join("cache/incremental-seeds"))
        );
        assert_eq!(seed_store_profile(&root.join("missing")), None);
    }

    #[cfg(unix)]
    #[test]
    fn a_successful_portable_lease_publishes_a_seed_another_checkout_imports() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let donor = unit_at(&root.join("donor"));
        let key = "a".repeat(64);

        let mut lease = donor.try_immediate().unwrap();
        lease.keep_seed_in(profile.clone(), 3 << 30);
        let kept = lease.seed_store.clone().unwrap();
        assert_eq!(
            (kept.profile.as_path(), kept.limits),
            (profile.as_path(), limits(3 << 30))
        );
        lease.seed_store = Some(SeedStore {
            profile: profile.clone(),
            limits: SMALL,
        });
        lease.worktree_seed_key = Some(key.clone());
        let dir = donor.rustc_dir.join("crate/s-123-finished");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("dep-graph.bin"), b"complete").unwrap();
        assert!(lease.finish(CompileOutcome::Success));
        assert_eq!(
            fs::read_to_string(seed_root(&profile).join(&key).join(MARKER)).unwrap(),
            key
        );

        let receiver = unit_at(&root.join("receiver"));
        let _receiver_lease = receiver.try_immediate().unwrap();
        assert!(!import(&receiver, &profile, &"b".repeat(64), 1 << 20));
        assert!(import(&receiver, &profile, &key, 1 << 20));
        let copied = receiver
            .rustc_dir
            .join("crate/s-123-finished/dep-graph.bin");
        assert_eq!(fs::read(&copied).unwrap(), b"complete");
        fs::write(&copied, b"changed").unwrap();
        assert_eq!(stored(&profile, &key).unwrap(), b"complete");
    }

    #[test]
    fn failed_unportable_or_unstored_leases_publish_nothing() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = unit_at(&root.join("unit"));
        let store = SeedStore {
            profile: profile.clone(),
            limits: SMALL,
        };
        let graph = || {
            let dir = unit.rustc_dir.join("crate/s-123-finished");
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("dep-graph.bin"), b"complete").unwrap();
        };
        for (key, store, outcome) in [
            (None, Some(store.clone()), CompileOutcome::Success),
            (Some("b".repeat(64)), None, CompileOutcome::Success),
            (
                Some("c".repeat(64)),
                Some(store.clone()),
                CompileOutcome::CompileError,
            ),
            (Some("d".repeat(64)), Some(store), CompileOutcome::Abnormal),
        ] {
            let mut lease = unit.try_immediate().unwrap();
            graph();
            lease.worktree_seed_key = key;
            lease.seed_store = store;
            let _ = lease.finish(outcome);
        }
        assert!(!seed_root(&profile).exists());
    }

    #[test]
    fn a_session_outside_the_size_limits_is_not_kept() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"12345678");
        let now = SystemTime::now();
        let with = |min_bytes, max_bytes| Limits {
            min_bytes,
            max_bytes,
            ..SMALL
        };
        assert!(!publish_with(
            &unit,
            &"a".repeat(64),
            &profile,
            with(9, 64),
            now
        ));
        assert!(!publish_with(
            &unit,
            &"b".repeat(64),
            &profile,
            with(1, 7),
            now
        ));
        assert!(publish_with(
            &unit,
            &"c".repeat(64),
            &profile,
            with(8, 8),
            now
        ));
        assert_eq!(stored(&profile, &"c".repeat(64)).unwrap(), b"12345678");
        assert!(stored(&profile, &"a".repeat(64)).is_none());
        assert!(stored(&profile, &"b".repeat(64)).is_none());
        assert!(!publish_with(&unit, "not-a-key", &profile, SMALL, now));
    }

    #[test]
    fn a_seed_is_replaced_only_after_the_republish_window() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"first");
        let key = "a".repeat(64);
        let now = SystemTime::now();
        assert!(publish_with(&unit, &key, &profile, SMALL, now));
        let published = now - Duration::from_secs(3600);
        set_published(&profile, &key, published);
        fs::write(
            unit.rustc_dir.join("crate/s-123-finished/dep-graph.bin"),
            b"second",
        )
        .unwrap();
        let window = SMALL.republish_after;
        let just_inside = published + window - Duration::from_secs(1);
        assert!(!publish_with(&unit, &key, &profile, SMALL, just_inside));
        assert_eq!(stored(&profile, &key).unwrap(), b"first");
        assert!(publish_with(
            &unit,
            &key,
            &profile,
            SMALL,
            published + window
        ));
        assert_eq!(stored(&profile, &key).unwrap(), b"second");
        let entries = fs::read_dir(seed_root(&profile)).unwrap().count();
        assert_eq!(entries, 1, "no scratch is left behind");
    }

    #[test]
    fn a_seed_an_import_holds_is_neither_replaced_nor_evicted() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"first");
        let key = "a".repeat(64);
        let now = SystemTime::now();
        assert!(publish_with(&unit, &key, &profile, SMALL, now));
        let held = lock_seed(&seed_root(&profile).join(&key)).unwrap();
        fs::write(
            unit.rustc_dir.join("crate/s-123-finished/dep-graph.bin"),
            b"second",
        )
        .unwrap();
        let later = now + 2 * SMALL.republish_after;
        assert!(!publish_with(&unit, &key, &profile, SMALL, later));
        assert_eq!(stored(&profile, &key).unwrap(), b"first");
        assert!(!remove_seed(&seed_root(&profile).join(&key)));
        assert_eq!(stored(&profile, &key).unwrap(), b"first");
        drop(held);
        assert!(publish_with(&unit, &key, &profile, SMALL, later));
        assert_eq!(stored(&profile, &key).unwrap(), b"second");
    }

    #[test]
    fn eviction_keeps_the_newest_seeds_within_count_and_bytes() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"12345678");
        let now = SystemTime::now();
        let keys: Vec<_> = ["a", "b", "c", "d"].map(|c| c.repeat(64)).into();
        for (age, key) in keys.iter().enumerate() {
            assert!(publish_with(&unit, key, &profile, SMALL, now));
            let hours = Duration::from_secs(3600 * (4 - age as u64));
            set_published(&profile, key, now - hours);
        }
        let present = || {
            keys.iter()
                .filter(|key| stored(&profile, key).is_some())
                .count()
        };
        let seed_bytes = tree_bytes(&seed_root(&profile).join(&keys[3]), 0);
        // 8 graph bytes and the 64-byte marker.
        assert_eq!(seed_bytes, 72);

        evict(
            &seed_root(&profile),
            &keys[0],
            Limits { seeds: 3, ..SMALL },
            now,
        );
        assert_eq!(present(), 4, "the seed being published always stays");
        evict(
            &seed_root(&profile),
            &keys[3],
            Limits { seeds: 3, ..SMALL },
            now,
        );
        assert!(
            stored(&profile, &keys[0]).is_none(),
            "the oldest goes first"
        );
        assert_eq!(present(), 3);
        let bytes = Limits {
            store_bytes: 2 * seed_bytes,
            ..SMALL
        };
        evict(&seed_root(&profile), &keys[3], bytes, now);
        assert!(stored(&profile, &keys[1]).is_none());
        assert_eq!(present(), 2);
        evict(&seed_root(&profile), &keys[3], bytes, now);
        assert_eq!(present(), 2, "exactly the budget fits");
    }

    #[test]
    fn a_removed_seed_frees_its_bytes_for_older_ones() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let small = session(&root.join("small"), b"12345678");
        let large = session(&root.join("large"), &[0; 1000]);
        let now = SystemTime::now();
        for (age, (unit, key)) in [(&small, "a"), (&large, "b"), (&small, "c")]
            .into_iter()
            .enumerate()
        {
            let key = key.repeat(64);
            assert!(publish_with(unit, &key, &profile, SMALL, now));
            set_published(
                &profile,
                &key,
                now - Duration::from_secs(60 * (3 - age as u64)),
            );
        }
        let budget = Limits {
            store_bytes: 150,
            ..SMALL
        };
        evict(&seed_root(&profile), &"c".repeat(64), budget, now);
        assert!(stored(&profile, &"b".repeat(64)).is_none());
        assert!(stored(&profile, &"a".repeat(64)).is_some());
        assert!(stored(&profile, &"c".repeat(64)).is_some());
    }

    #[test]
    fn seed_size_counts_files_to_ten_levels() {
        let temp = tempfile::tempdir().unwrap();
        let mut dir = temp.path().to_path_buf();
        for _ in 0..12 {
            fs::write(dir.join("file"), b"x").unwrap();
            dir = dir.join("d");
            fs::create_dir(&dir).unwrap();
        }
        assert_eq!(tree_bytes(temp.path(), 0), 11);
    }

    #[test]
    fn interrupted_publishes_are_swept_once_stale() {
        let temp = tempfile::tempdir().unwrap();
        let (_, profile) = store_in(&temp);
        let root = seed_root(&profile);
        fs::create_dir_all(root.join("seed-old")).unwrap();
        fs::create_dir_all(root.join("seed-new")).unwrap();
        let now = SystemTime::now();
        let stale = now - SMALL.republish_after;
        filetime::set_file_mtime(
            root.join("seed-old"),
            filetime::FileTime::from_system_time(stale),
        )
        .unwrap();
        evict(&root, &"a".repeat(64), SMALL, now);
        assert!(!root.join("seed-old").exists());
        assert!(root.join("seed-new").exists());
    }

    #[test]
    fn clearing_the_store_removes_every_seed() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"graph");
        assert!(publish_with(
            &unit,
            &"a".repeat(64),
            &profile,
            SMALL,
            SystemTime::now()
        ));
        clear_seed_store(&root.join("cache")).unwrap();
        assert!(!profile.exists());
        clear_seed_store(&root.join("cache")).unwrap();
    }
}
