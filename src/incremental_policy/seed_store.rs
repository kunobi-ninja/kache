//! The cache directory as a donor of incremental state.
//!
//! A donor checkout is found through the target directories the store
//! tracks, by path. That misses a checkout in another mount namespace or
//! container, where the recorded path names the receiver's own target, and a
//! checkout that has been deleted. After a successful portable compile, the
//! newest finalized session is therefore also kept under the cache directory,
//! laid out like a Cargo profile. A receiver whose donor checkouts hold no
//! seed for its key looks that key up here, with the same marker and the same
//! independent copies as a checkout donor (see [`super::worktree_seed`]).
//!
//! A seed directory can be replaced or removed, so it carries no lock of its
//! own: a lock opened inside it could belong to a directory already gone.
//! Every import, publish, eviction and cleanup of a key takes one of 256
//! lock files under `locks/` instead, chosen by the key's first two hex
//! digits. Those files are never removed.
//!
//! rustc trusts the files it finds in a session, and links an object with
//! changed bytes without a word. A seed therefore keeps a digest of its files
//! from when it was stored, and an import checks its own copy against it. A
//! seed without one, from an older Kache, is never imported and is replaced by
//! the next publish.

use super::seed_origin::{SeedHome, SeedOrigin};
use super::worktree_seed::{
    CopyBudget, MARKER, MAX_COPY_FILES, copy_tree, empty_directory, holds_seed_key, measure_tree,
};
use super::*;
use std::io;
use std::time::{Duration, Instant};

/// The seed store's directory under the cache directory.
const SEED_STORE_DIR: &str = "incremental-seeds";
/// Lock files, one per two-digit key prefix, beside the seeds.
const LOCKS_DIR: &str = "locks";
/// Prefix of a seed still being written or already retired. Never a valid
/// seed name, so no lookup finds it.
const SCRATCH_PREFIX: &str = "seed-";
/// The file beside a seed's marker that holds the digest of its session.
const DIGEST: &str = "session-digest-v1";
/// Threads that hash one session, the caller's included. A session has one or
/// two files that hold half its bytes, so more threads only wait for those.
const HASH_WORKERS: usize = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Limits {
    /// Smaller sessions are cheap to rebuild and are not kept.
    min_bytes: u64,
    /// Largest session one seed holds: the import budget.
    max_bytes: u64,
    /// Bytes all seeds may hold together.
    store_bytes: u64,
    /// Seeds kept.
    seeds: usize,
    /// A key's seed is replaced at most this often.
    republish_after: Duration,
}

/// The sizes a build configures for the seed store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SeedStoreSizes {
    /// Largest session one seed holds: the import budget,
    /// `cache.incremental_seed_max_size`.
    pub(crate) seed_bytes: u64,
    /// Bytes all seeds may hold together,
    /// `cache.incremental_seed_store_max_size`.
    pub(crate) store_bytes: u64,
    /// Seeds kept, `cache.incremental_seed_store_max_seeds`.
    pub(crate) seeds: u32,
}

/// The store's limits around the configured `sizes`.
fn limits(sizes: SeedStoreSizes) -> Limits {
    Limits {
        min_bytes: 32 << 20,
        max_bytes: sizes.seed_bytes,
        store_bytes: sizes.store_bytes,
        seeds: usize::try_from(sizes.seeds).unwrap_or(usize::MAX),
        // Each republish copies the session while the compile waits, unless
        // the filesystem clones files. A few hours' drift costs a receiver
        // little reuse.
        republish_after: Duration::from_secs(6 * 60 * 60),
    }
}

/// Where a lease keeps its finalized session after a successful compile, and
/// whether it may import one from there.
#[derive(Clone, Debug)]
pub(super) struct SeedStore {
    profile: PathBuf,
    limits: Limits,
    read: bool,
}

impl SeedStore {
    pub(super) fn profile(&self) -> &Path {
        &self.profile
    }

    /// Whether a receiver with no checkout donor looks its key up here.
    pub(super) fn reads(&self) -> bool {
        self.read
    }
}

/// The seed store, as a donor profile path. The cache directory is resolved
/// first, so the path names no symlinked ancestor.
pub(crate) fn seed_store_profile(cache_dir: &Path) -> Option<PathBuf> {
    Some(fs::canonicalize(cache_dir).ok()?.join(SEED_STORE_DIR))
}

pub(super) fn seed_root(profile: &Path) -> PathBuf {
    profile.join(AUTO_ROOT).join(POLICY_VERSION)
}

/// Bytes of the kept seeds and scratch that [`clear_seed_store`] removes.
/// `None` when there are none.
pub(crate) fn seed_store_bytes(cache_dir: &Path) -> Option<u64> {
    let profile = cache_dir.join(SEED_STORE_DIR);
    let root = seed_root(&profile);
    if ![&profile, &profile.join(AUTO_ROOT), &root]
        .into_iter()
        .all(|dir| real_directory(dir))
    {
        return None;
    }
    let bytes: u64 = fs::read_dir(&root)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .map(|entry| tree_bytes(&entry.path(), 0))
        .sum();
    Some(bytes).filter(|bytes| *bytes > 0)
}

/// Remove every kept seed and interrupted publish. A seed an import or a
/// publish holds stays; returns how many did. The lock files stay too.
pub(crate) fn clear_seed_store(cache_dir: &Path) -> io::Result<usize> {
    let profile = cache_dir.join(SEED_STORE_DIR);
    let root = seed_root(&profile);
    let entries = match fs::read_dir(&root) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        result => result?,
    };
    let mut held = 0;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if valid_hex_digest(&name) {
            if !remove_seed(&profile, &name) {
                held += 1;
            }
        } else if name.starts_with(SCRATCH_PREFIX) {
            // A publish still staging here fails to install and keeps nothing.
            remove_path_safely(&entry.path());
        }
    }
    Ok(held)
}

impl Lease {
    /// Keep this lease's finalized session in the seed store at `profile`
    /// once a portable compile succeeds, within the configured `sizes`. With
    /// `read`, a receiver whose donor checkouts hold no seed imports the
    /// store's.
    pub(crate) fn keep_seed_in(&mut self, profile: PathBuf, sizes: SeedStoreSizes, read: bool) {
        self.seed_store = Some(SeedStore {
            profile,
            limits: limits(sizes),
            read,
        });
    }
}

/// The lock for every seed whose key starts with the same two hex digits.
/// Never waits: a busy key is skipped.
fn key_lock_file(profile: &Path, key: &str) -> Option<File> {
    let prefix = key.get(..2).filter(|_| valid_hex_digest(key))?;
    let dir = profile.join(LOCKS_DIR);
    if fs::create_dir_all(&dir).is_err() || !real_directory(profile) || !real_directory(&dir) {
        return None;
    }
    let path = dir.join(format!("{prefix}.lock"));
    if unsafe_file(&path) {
        return None;
    }
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .ok()
}

fn lock_key(profile: &Path, key: &str) -> Option<UnitLock> {
    let file = key_lock_file(profile, key)?;
    file.try_lock().ok()?;
    Some(UnitLock(file))
}

pub(super) fn lock_for_import(profile: &Path, key: &str) -> Option<UnitLock> {
    let file = key_lock_file(profile, key)?;
    file.try_lock_shared().ok()?;
    Some(UnitLock(file))
}

/// Copy the store's seed for `key` into the receiver's empty graph. The
/// receiver's unit lock is held; the key's lock is held for the copy, so no
/// publish, eviction or cleanup changes the seed underneath. A copy that does
/// not match the seed's digest is dropped and its seed retired.
pub(super) fn import(
    receiver: &AdaptiveUnit,
    store: &SeedStore,
    key: &str,
    max_bytes: u64,
) -> bool {
    let Some(lock) = lock_for_import(&store.profile, key) else {
        return false;
    };
    let seed = seed_root(&store.profile).join(key);
    let rustc = seed.join("rustc");
    if !holds_seed_key(&seed, key) || !real_directory(&rustc) {
        return false;
    }
    let Ok(stage) = tempfile::Builder::new()
        .prefix("worktree-seed-")
        .tempdir_in(&receiver.unit_dir)
    else {
        return false;
    };
    let mut budget = CopyBudget {
        files: MAX_COPY_FILES,
        bytes: max_bytes,
    };
    let Some(digest) = stored_digest(&seed) else {
        return false;
    };
    let Some(origin) = SeedOrigin::of(SeedHome::Store, &seed, key) else {
        return false;
    };
    if copy_tree(&rustc, stage.path(), &mut budget, 0).is_err() || empty_directory(stage.path()) {
        return false;
    }
    // The copy is private, so other builds need not wait for its check.
    drop(lock);
    match session_digest(stage.path()) {
        Ok(found) if found == digest => {}
        Ok(_) => {
            tracing::debug!(seed = %seed.display(), "incremental seed does not match its digest");
            origin.retire(Some(&store.profile));
            return false;
        }
        Err(_) => return false,
    }
    origin.install(receiver, stage.path())
}

/// The digest a publish recorded for the seed, if it recorded one.
fn stored_digest(seed: &Path) -> Option<String> {
    let path = seed.join(DIGEST);
    fs::symlink_metadata(&path)
        .ok()
        .filter(|meta| meta.is_file() && meta.len() == 64)?;
    fs::read_to_string(path)
        .ok()
        .filter(|digest| valid_hex_digest(digest))
}

/// One digest over the name and content of every file under `root`.
fn session_digest(root: &Path) -> io::Result<String> {
    session_digest_with(root, |worker| worker)
}

/// The calling thread hashes too, so a system that refuses more threads only
/// makes this slower.
fn session_digest_with(
    root: &Path,
    configure: impl Fn(std::thread::Builder) -> std::thread::Builder,
) -> io::Result<String> {
    let mut files = Vec::new();
    list_files(root, &mut files, 0)?;
    // Largest first, so no worker starts the longest file last.
    files.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let next = std::sync::atomic::AtomicUsize::new(0);
    let worker = || -> io::Result<Vec<(&Path, blake3::Hash)>> {
        let mut hashed = Vec::new();
        while let Some((_, path)) =
            files.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
        {
            let mut hasher = blake3::Hasher::new();
            hasher.update_reader(File::open(path)?)?;
            let name = path.strip_prefix(root).map_err(io::Error::other)?;
            hashed.push((name, hasher.finalize()));
        }
        Ok(hashed)
    };
    let mut hashed = Vec::with_capacity(files.len());
    std::thread::scope(|scope| {
        let workers: Vec<_> = (1..HASH_WORKERS.min(files.len()))
            .map_while(|_| {
                configure(std::thread::Builder::new())
                    .spawn_scoped(scope, worker)
                    .ok()
            })
            .collect();
        hashed.extend(worker()?);
        for worker in workers {
            hashed.extend(
                worker
                    .join()
                    .map_err(|_| io::Error::other("hash worker panicked"))??,
            );
        }
        io::Result::Ok(())
    })?;
    hashed.sort_by_key(|(name, _)| *name);
    let mut digest = blake3::Hasher::new();
    for (name, content) in hashed {
        fold(&mut digest, name.as_os_str().as_encoded_bytes());
        fold(&mut digest, content.as_bytes());
    }
    Ok(digest.finalize().to_hex().to_string())
}

/// Every regular file under `dir` with its size, to the depth a session can
/// have.
fn list_files(dir: &Path, files: &mut Vec<(u64, PathBuf)>, depth: usize) -> io::Result<()> {
    if depth > 8 {
        return Err(io::Error::other("incremental tree too deep"));
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let meta = fs::symlink_metadata(entry.path())?;
        if meta.is_dir() {
            list_files(&entry.path(), files, depth + 1)?;
        } else {
            files.push((meta.len(), entry.path()));
        }
    }
    Ok(())
}

/// Keep the unit's newest finalized session as the seed for `key`. The
/// caller holds the unit's lock, so the session cannot change underneath.
pub(super) fn publish(unit: &AdaptiveUnit, key: Option<&str>, store: Option<&SeedStore>) {
    if let (Some(key), Some(store)) = (key, store) {
        publish_with(unit, key, &store.profile, store.limits, SystemTime::now());
    }
}

/// Returns whether a seed was installed for `key`. The key's lock is held
/// from the age check to the install, so two publishers never both replace
/// a seed inside one window.
pub(super) fn publish_with(
    unit: &AdaptiveUnit,
    key: &str,
    profile: &Path,
    limits: Limits,
    now: SystemTime,
) -> bool {
    let root = seed_root(profile);
    let dest = root.join(key);
    let started = Instant::now();
    let (installed, retired) = {
        let Some(_lock) = lock_key(profile, key) else {
            return false;
        };
        if stored_digest(&dest).is_some() && published_since(&dest, now, limits.republish_after) {
            return false;
        }
        let Some((stage, bytes)) = stage_seed(unit, key, &root, limits) else {
            return false;
        };
        let (installed, retired) = install(stage.path(), &root, &dest);
        tracing::debug!(
            bytes,
            elapsed_ms = started.elapsed().as_millis() as u64,
            installed,
            "kept incremental seed in the cache directory"
        );
        (installed, retired)
    };
    if let Some(retired) = retired {
        remove_path_safely(&retired);
    }
    evict(profile, key, limits, now);
    installed
}

/// Copy the unit's newest finalized session, its digest and the key's marker
/// into scratch under `root`, within the store's size limits. Returns the scratch
/// and the bytes copied. A session outside the limits is measured, never
/// copied.
fn stage_seed(
    unit: &AdaptiveUnit,
    key: &str,
    root: &Path,
    limits: Limits,
) -> Option<(tempfile::TempDir, u64)> {
    if !within_limits(&unit.rustc_dir, limits)
        || fs::create_dir_all(root).is_err()
        || !real_directory(root)
    {
        return None;
    }
    let stage = tempfile::Builder::new()
        .prefix(SCRATCH_PREFIX)
        .tempdir_in(root)
        .ok()?;
    let rustc = stage.path().join("rustc");
    let mut budget = CopyBudget {
        files: MAX_COPY_FILES,
        bytes: limits.max_bytes,
    };
    if fs::create_dir(&rustc).is_err()
        || copy_tree(&unit.rustc_dir, &rustc, &mut budget, 0).is_err()
        || limits.max_bytes - budget.bytes < limits.min_bytes
    {
        return None;
    }
    let digest = session_digest(&rustc).ok()?;
    if fs::write(stage.path().join(DIGEST), digest).is_err()
        || fs::write(stage.path().join(MARKER), key).is_err()
    {
        return None;
    }
    Some((stage, limits.max_bytes - budget.bytes))
}

/// Whether the session a publish would copy from `rustc` holds between the
/// store's minimum and the seed budget.
fn within_limits(rustc: &Path, limits: Limits) -> bool {
    let mut budget = CopyBudget {
        files: MAX_COPY_FILES,
        bytes: limits.max_bytes,
    };
    measure_tree(rustc, &mut budget).is_ok() && limits.max_bytes - budget.bytes >= limits.min_bytes
}

/// Whether the seed at `dest` was published less than `window` before `now`,
/// or after it.
fn published_since(dest: &Path, now: SystemTime, window: Duration) -> bool {
    fs::symlink_metadata(dest.join(MARKER))
        .and_then(|meta| meta.modified())
        .is_ok_and(|at| !now.duration_since(at).is_ok_and(|age| age >= window))
}

/// Under the key's lock, move the current seed aside and the staged one into
/// its place. Returns whether it was installed and the retired seed to delete.
fn install(stage: &Path, root: &Path, dest: &Path) -> (bool, Option<PathBuf>) {
    let retired = if path_exists(dest) {
        match retire(root, dest) {
            Some(retired) => Some(retired),
            None => return (false, None),
        }
    } else {
        None
    };
    (fs::rename(stage, dest).is_ok(), retired)
}

/// Rename a seed to a scratch name no lookup matches. An interrupted delete
/// leaves only scratch, which a later eviction sweeps.
fn retire(root: &Path, seed: &Path) -> Option<PathBuf> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let retired = root.join(format!(
        "{SCRATCH_PREFIX}retired-{}-{nanos}",
        std::process::id()
    ));
    fs::rename(seed, &retired).ok()?;
    Some(retired)
}

/// Keep the most recently published seeds within the store's limits, and
/// sweep scratch an interrupted publish or removal left behind. `keep` always
/// stays.
fn evict(profile: &Path, keep: &str, limits: Limits, now: SystemTime) {
    let Ok(entries) = fs::read_dir(seed_root(profile)) else {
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
                remove_path_safely(&path);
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
        if fits || name == keep || !remove_seed(profile, &name) {
            kept += 1;
            total = total.saturating_add(bytes);
        }
    }
}

/// Remove the seed for `key` if it is still the one an import copied.
/// Returns `false` while another build holds its lock.
pub(super) fn retire_seed(origin: &SeedOrigin, profile: &Path, key: &str) -> bool {
    let root = seed_root(profile);
    let retired = {
        let Some(_lock) = lock_key(profile, key) else {
            return false;
        };
        if !origin.current() {
            return true;
        }
        let Some(retired) = retire(&root, &root.join(key)) else {
            return false;
        };
        retired
    };
    remove_path_safely(&retired);
    true
}

/// Remove the seed for `key` unless an import or a publish holds its lock.
fn remove_seed(profile: &Path, key: &str) -> bool {
    let root = seed_root(profile);
    let retired = {
        let Some(_lock) = lock_key(profile, key) else {
            return false;
        };
        let Some(retired) = retire(&root, &root.join(key)) else {
            return false;
        };
        retired
    };
    remove_path_safely(&retired);
    true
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
pub(super) mod tests {
    use super::*;

    pub(in crate::incremental_policy) const SMALL: Limits = Limits {
        min_bytes: 1,
        max_bytes: 1 << 20,
        store_bytes: 1 << 20,
        seeds: 8,
        republish_after: Duration::from_secs(30 * 60),
    };

    pub(in crate::incremental_policy) fn unit_at(root: &Path) -> AdaptiveUnit {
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
    pub(in crate::incremental_policy) fn session(root: &Path, graph: &[u8]) -> AdaptiveUnit {
        let unit = unit_at(root);
        let lease = unit.try_immediate().unwrap();
        let dir = unit.rustc_dir.join("crate/s-123-finished");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("dep-graph.bin"), graph).unwrap();
        assert!(lease.finish(CompileOutcome::Success));
        unit
    }

    const GRAPH: &str = "crate/s-123-finished/dep-graph.bin";

    pub(in crate::incremental_policy) fn stored(profile: &Path, key: &str) -> Option<Vec<u8>> {
        fs::read(seed_root(profile).join(key).join("rustc").join(GRAPH)).ok()
    }

    fn received(unit: &AdaptiveUnit) -> Option<Vec<u8>> {
        fs::read(unit.rustc_dir.join(GRAPH)).ok()
    }

    pub(in crate::incremental_policy) fn set_published(profile: &Path, key: &str, at: SystemTime) {
        filetime::set_file_mtime(
            seed_root(profile).join(key).join(MARKER),
            filetime::FileTime::from_system_time(at),
        )
        .unwrap();
    }

    pub(in crate::incremental_policy) fn store_in(temp: &tempfile::TempDir) -> (PathBuf, PathBuf) {
        let root = fs::canonicalize(temp.path()).unwrap();
        let cache = root.join("cache");
        fs::create_dir_all(&cache).unwrap();
        (root, seed_store_profile(&cache).unwrap())
    }

    pub(in crate::incremental_policy) fn reading(profile: &Path) -> SeedStore {
        SeedStore {
            profile: profile.to_path_buf(),
            limits: SMALL,
            read: true,
        }
    }

    pub(in crate::incremental_policy) fn hex_key(prefix: &str, fill: char) -> String {
        let mut key = prefix.to_owned();
        while key.len() < 64 {
            key.push(fill);
        }
        key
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

    #[test]
    fn a_lease_keeps_its_seed_within_the_store_limits_and_reads_only_when_asked() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = unit_at(&root.join("unit"));
        let mut lease = unit.try_immediate().unwrap();
        let sizes = SeedStoreSizes {
            seed_bytes: 3 << 30,
            store_bytes: 5 << 30,
            seeds: 7,
        };
        lease.keep_seed_in(profile.clone(), sizes, true);
        let kept = lease.seed_store.clone().unwrap();
        assert_eq!(kept.profile(), profile.as_path());
        assert!(kept.reads());
        assert_eq!(
            kept.limits,
            Limits {
                min_bytes: 32 << 20,
                max_bytes: 3_221_225_472,
                store_bytes: 5_368_709_120,
                seeds: 7,
                republish_after: Duration::from_secs(6 * 60 * 60),
            }
        );
        lease.keep_seed_in(profile, sizes, false);
        assert!(!lease.seed_store.as_ref().unwrap().reads());
    }

    /// Runs on Windows too: the import replaces the receiver's empty graph
    /// directory, which a plain rename onto it may not.
    #[test]
    fn a_successful_portable_lease_publishes_a_seed_another_checkout_imports() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let donor = unit_at(&root.join("donor"));
        let key = hex_key("a", 'a');

        let mut lease = donor.try_immediate().unwrap();
        lease.seed_store = Some(reading(&profile));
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
        assert!(!import(
            &receiver,
            &reading(&profile),
            &hex_key("b", 'b'),
            1 << 20
        ));
        assert!(import(&receiver, &reading(&profile), &key, 1 << 20));
        assert_eq!(received(&receiver).unwrap(), b"complete");
        fs::write(receiver.rustc_dir.join(GRAPH), b"changed").unwrap();
        assert_eq!(stored(&profile, &key).unwrap(), b"complete");
    }

    #[test]
    fn failed_unportable_or_unstored_leases_publish_nothing() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = unit_at(&root.join("unit"));
        let graph = || {
            let dir = unit.rustc_dir.join("crate/s-123-finished");
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("dep-graph.bin"), b"complete").unwrap();
        };
        for (key, store, outcome) in [
            (None, Some(reading(&profile)), CompileOutcome::Success),
            (Some(hex_key("b", 'b')), None, CompileOutcome::Success),
            (
                Some(hex_key("c", 'c')),
                Some(reading(&profile)),
                CompileOutcome::CompileError,
            ),
            (
                Some(hex_key("d", 'd')),
                Some(reading(&profile)),
                CompileOutcome::Abnormal,
            ),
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
            &hex_key("a", 'a'),
            &profile,
            with(9, 64),
            now
        ));
        assert!(!publish_with(
            &unit,
            &hex_key("b", 'b'),
            &profile,
            with(1, 7),
            now
        ));
        assert!(publish_with(
            &unit,
            &hex_key("c", 'c'),
            &profile,
            with(8, 8),
            now
        ));
        assert_eq!(stored(&profile, &hex_key("c", 'c')).unwrap(), b"12345678");
        assert!(stored(&profile, &hex_key("a", 'a')).is_none());
        assert!(stored(&profile, &hex_key("b", 'b')).is_none());
        assert!(!publish_with(&unit, "not-a-key", &profile, SMALL, now));
    }

    /// The size check runs before any copy, and a staged seed reports what
    /// it copied.
    #[test]
    fn a_session_is_measured_before_it_is_copied() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"12345678");
        let with = |min_bytes, max_bytes| Limits {
            min_bytes,
            max_bytes,
            ..SMALL
        };
        assert!(!within_limits(&unit.rustc_dir, with(9, 64)));
        assert!(!within_limits(&unit.rustc_dir, with(1, 7)));
        assert!(within_limits(&unit.rustc_dir, with(8, 8)));
        let seeds = seed_root(&profile);
        assert!(stage_seed(&unit, &hex_key("a", 'a'), &seeds, with(9, 64)).is_none());
        assert!(stage_seed(&unit, &hex_key("a", 'a'), &seeds, with(1, 7)).is_none());
        assert!(!seeds.exists(), "nothing staged for a rejected session");
        let (stage, bytes) = stage_seed(&unit, &hex_key("a", 'a'), &seeds, with(1, 64)).unwrap();
        assert_eq!(bytes, 8);
        assert_eq!(
            fs::read(stage.path().join("rustc").join(GRAPH)).unwrap(),
            b"12345678"
        );
    }

    #[test]
    fn the_store_reports_the_bytes_it_holds() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let cache = root.join("cache");
        assert_eq!(seed_store_bytes(&cache), None);
        fs::create_dir_all(seed_root(&profile)).unwrap();
        assert_eq!(seed_store_bytes(&cache), None, "an empty store");
        let unit = session(&root.join("unit"), b"12345678");
        assert!(publish_with(
            &unit,
            &hex_key("a", 'a'),
            &profile,
            SMALL,
            SystemTime::now()
        ));
        // The graph, the 64-byte marker and the 64-byte digest.
        assert_eq!(seed_store_bytes(&cache), Some(136));
        let scratch = seed_root(&profile).join(format!("{SCRATCH_PREFIX}interrupted"));
        fs::create_dir(&scratch).unwrap();
        fs::write(scratch.join("partial"), b"12345").unwrap();
        assert_eq!(seed_store_bytes(&cache), Some(141));
        // Only what a clean removes: not the locks, an older layout or a stray file.
        fs::write(profile.join(LOCKS_DIR).join("aa.lock"), b"held").unwrap();
        fs::create_dir_all(profile.join(AUTO_ROOT).join("v1/old")).unwrap();
        fs::write(profile.join(AUTO_ROOT).join("v1/old/graph"), b"old").unwrap();
        fs::write(seed_root(&profile).join("stray"), b"stray").unwrap();
        assert_eq!(seed_store_bytes(&cache), Some(141));
    }

    #[cfg(unix)]
    #[test]
    fn seed_bytes_never_follow_a_symlinked_store() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let elsewhere = root.join("elsewhere");
        let seed = seed_root(&elsewhere).join(hex_key("a", 'a'));
        fs::create_dir_all(&seed).unwrap();
        fs::write(seed.join(MARKER), b"marker").unwrap();
        std::os::unix::fs::symlink(&elsewhere, &profile).unwrap();
        assert_eq!(seed_store_bytes(&root.join("cache")), None);
    }

    #[test]
    fn a_seed_is_replaced_only_after_the_republish_window() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"first");
        let key = hex_key("a", 'a');
        let now = SystemTime::now();
        assert!(publish_with(&unit, &key, &profile, SMALL, now));
        let published = now - Duration::from_secs(3600);
        set_published(&profile, &key, published);
        fs::write(unit.rustc_dir.join(GRAPH), b"second").unwrap();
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
        assert_eq!(entries, 1, "no scratch or retired seed is left behind");

        // A seed published after this publisher read the clock is recent.
        set_published(&profile, &key, now + Duration::from_secs(60));
        fs::write(unit.rustc_dir.join(GRAPH), b"third").unwrap();
        assert!(!publish_with(&unit, &key, &profile, SMALL, now));
        assert_eq!(stored(&profile, &key).unwrap(), b"second");
    }

    #[test]
    fn concurrent_seed_readers_exclude_publish_and_cleanup() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"first");
        let key = hex_key("a", 'a');
        let now = SystemTime::now();
        assert!(publish_with(&unit, &key, &profile, SMALL, now));
        let receiver = unit_at(&root.join("receiver"));
        let _receiver_lease = receiver.try_immediate().unwrap();
        let reader = lock_for_import(&profile, &key).unwrap();
        assert!(import(&receiver, &reading(&profile), &key, 1 << 20));
        assert_eq!(received(&receiver).unwrap(), b"first");
        let later = now + 2 * SMALL.republish_after;
        assert!(!publish_with(&unit, &key, &profile, SMALL, later));
        assert!(!remove_seed(&profile, &key));
        assert_eq!(clear_seed_store(&root.join("cache")).unwrap(), 1);
        assert_eq!(stored(&profile, &key).unwrap(), b"first");
        drop(reader);
        assert!(remove_seed(&profile, &key));
    }

    /// The lock covers every key with the same two leading digits, for import,
    /// publish, removal and cleanup alike.
    #[cfg(unix)]
    #[test]
    fn a_held_key_lock_stops_import_publish_removal_and_cleanup() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"first");
        let key = hex_key("a", 'a');
        let neighbour = hex_key("aa", 'b');
        let other = hex_key("b", 'b');
        let now = SystemTime::now();
        assert!(publish_with(&unit, &key, &profile, SMALL, now));
        let receiver = unit_at(&root.join("receiver"));
        let _receiver_lease = receiver.try_immediate().unwrap();

        let held = lock_key(&profile, &key).unwrap();
        assert!(lock_key(&profile, &neighbour).is_none());
        fs::write(unit.rustc_dir.join(GRAPH), b"second").unwrap();
        let later = now + 2 * SMALL.republish_after;
        assert!(!publish_with(&unit, &key, &profile, SMALL, later));
        assert!(!publish_with(&unit, &neighbour, &profile, SMALL, later));
        assert!(publish_with(&unit, &other, &profile, SMALL, later));
        assert!(!import(&receiver, &reading(&profile), &key, 1 << 20));
        assert!(!remove_seed(&profile, &key));
        assert_eq!(clear_seed_store(&root.join("cache")).unwrap(), 1);
        assert_eq!(stored(&profile, &key).unwrap(), b"first");
        assert!(stored(&profile, &other).is_none());

        drop(held);
        assert!(import(&receiver, &reading(&profile), &key, 1 << 20));
        assert_eq!(received(&receiver).unwrap(), b"first");
        assert!(publish_with(&unit, &key, &profile, SMALL, later));
        assert_eq!(stored(&profile, &key).unwrap(), b"second");
    }

    /// A lock file is never removed, so a lock opened by path is the one every
    /// other process takes.
    #[test]
    fn lock_files_outlive_the_seeds_they_guard() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"graph");
        let key = hex_key("c7", '0');
        assert!(publish_with(
            &unit,
            &key,
            &profile,
            SMALL,
            SystemTime::now()
        ));
        let lock = profile.join("locks/c7.lock");
        assert!(lock.is_file());
        assert!(remove_seed(&profile, &key));
        assert!(stored(&profile, &key).is_none());
        assert!(!remove_seed(&profile, &key), "nothing left to remove");
        assert!(lock.is_file());
        assert!(publish_with(
            &unit,
            &key,
            &profile,
            SMALL,
            SystemTime::now()
        ));
        assert_eq!(clear_seed_store(&root.join("cache")).unwrap(), 0);
        assert!(lock.is_file());
        assert_eq!(fs::read_dir(profile.join("locks")).unwrap().count(), 1);
    }

    #[test]
    fn a_lock_needs_a_hex_key_and_creates_the_store() {
        let temp = tempfile::tempdir().unwrap();
        let (_, profile) = store_in(&temp);
        assert!(lock_key(&profile, "not-a-key").is_none());
        assert!(!profile.exists());
        assert!(lock_key(&profile, &hex_key("0f", '1')).is_some());
        assert!(profile.join("locks/0f.lock").is_file());
    }

    #[cfg(unix)]
    #[test]
    fn a_lock_is_refused_through_a_symlink() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let key = hex_key("1", '2');
        let elsewhere = root.join("elsewhere");
        fs::create_dir_all(elsewhere.join("locks")).unwrap();

        symlink(&elsewhere, &profile).unwrap();
        assert!(lock_key(&profile, &key).is_none(), "symlinked store");
        fs::remove_file(&profile).unwrap();

        fs::create_dir(&profile).unwrap();
        symlink(elsewhere.join("locks"), profile.join("locks")).unwrap();
        assert!(
            lock_key(&profile, &key).is_none(),
            "symlinked lock directory"
        );
        fs::remove_file(profile.join("locks")).unwrap();

        fs::create_dir(profile.join("locks")).unwrap();
        fs::write(elsewhere.join("target"), b"").unwrap();
        symlink(elsewhere.join("target"), profile.join("locks/12.lock")).unwrap();
        assert!(lock_key(&profile, &key).is_none(), "symlinked lock file");
        fs::remove_file(profile.join("locks/12.lock")).unwrap();
        assert!(lock_key(&profile, &key).is_some());
    }

    #[cfg(unix)]
    #[test]
    fn an_import_needs_the_key_marker_a_graph_and_room_for_it() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"12345678");
        let key = hex_key("d", 'd');
        assert!(publish_with(
            &unit,
            &key,
            &profile,
            SMALL,
            SystemTime::now()
        ));
        let seed = seed_root(&profile).join(&key);
        let receiver = unit_at(&root.join("receiver"));
        let _receiver_lease = receiver.try_immediate().unwrap();

        assert!(
            !import(&receiver, &reading(&profile), &key, 7),
            "over budget"
        );
        assert!(received(&receiver).is_none());

        fs::write(seed.join(MARKER), hex_key("e", 'e')).unwrap();
        assert!(
            !import(&receiver, &reading(&profile), &key, 1 << 20),
            "wrong marker"
        );
        fs::write(seed.join(MARKER), &key).unwrap();

        fs::rename(seed.join("rustc"), root.join("graph")).unwrap();
        assert!(
            !import(&receiver, &reading(&profile), &key, 1 << 20),
            "no graph"
        );
        fs::create_dir(seed.join("rustc")).unwrap();
        assert!(
            !import(&receiver, &reading(&profile), &key, 1 << 20),
            "empty graph"
        );
        assert!(empty_directory(&receiver.rustc_dir));

        fs::remove_dir(seed.join("rustc")).unwrap();
        fs::rename(root.join("graph"), seed.join("rustc")).unwrap();
        assert!(import(&receiver, &reading(&profile), &key, 8));
        assert_eq!(received(&receiver).unwrap(), b"12345678");
    }

    #[cfg(unix)]
    #[test]
    fn an_import_refuses_a_symlinked_graph() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"graph");
        let key = hex_key("e", 'e');
        assert!(publish_with(
            &unit,
            &key,
            &profile,
            SMALL,
            SystemTime::now()
        ));
        let seed = seed_root(&profile).join(&key);
        fs::rename(seed.join("rustc"), root.join("graph")).unwrap();
        std::os::unix::fs::symlink(root.join("graph"), seed.join("rustc")).unwrap();
        let receiver = unit_at(&root.join("receiver"));
        let _receiver_lease = receiver.try_immediate().unwrap();
        assert!(!import(&receiver, &reading(&profile), &key, 1 << 20));
        assert!(received(&receiver).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn a_seed_is_staged_only_under_a_real_directory() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"graph");
        fs::create_dir_all(seed_root(&profile).parent().unwrap()).unwrap();
        fs::create_dir(root.join("elsewhere")).unwrap();
        std::os::unix::fs::symlink(root.join("elsewhere"), seed_root(&profile)).unwrap();
        assert!(!publish_with(
            &unit,
            &hex_key("f", 'f'),
            &profile,
            SMALL,
            SystemTime::now()
        ));
        assert_eq!(fs::read_dir(root.join("elsewhere")).unwrap().count(), 0);
    }

    /// The object rustc would link as it is, a truncated one, a lost one and
    /// one that was never there.
    #[test]
    fn a_damaged_seed_is_never_imported_and_is_retired() {
        type Damage = fn(&Path);
        let damages: [(&str, Damage); 4] = [
            ("changed", |dir| {
                fs::write(dir.join("unit.o"), b"objecT").unwrap()
            }),
            ("truncated", |dir| {
                fs::write(dir.join("unit.o"), b"").unwrap()
            }),
            ("lost", |dir| fs::remove_file(dir.join("unit.o")).unwrap()),
            ("renamed", |dir| {
                fs::rename(dir.join("unit.o"), dir.join("tinu.o")).unwrap()
            }),
        ];
        for (name, damage) in damages {
            let temp = tempfile::tempdir().unwrap();
            let (root, profile) = store_in(&temp);
            let unit = session(&root.join("unit"), b"graph");
            let finished = "crate/s-123-finished";
            fs::write(unit.rustc_dir.join(finished).join("unit.o"), b"object").unwrap();
            let key = hex_key("a", 'a');
            let now = SystemTime::now();
            assert!(publish_with(&unit, &key, &profile, SMALL, now));
            let first = unit_at(&root.join("first"));
            let _first_lease = first.try_immediate().unwrap();
            assert!(import(&first, &reading(&profile), &key, 1 << 20));

            damage(&seed_root(&profile).join(&key).join("rustc").join(finished));
            let second = unit_at(&root.join("second"));
            let _second_lease = second.try_immediate().unwrap();
            assert!(
                !import(&second, &reading(&profile), &key, 1 << 20),
                "{name}"
            );
            assert!(empty_directory(&second.rustc_dir), "{name}");
            assert_eq!(SeedOrigin::load(&second), None, "{name}");
            assert!(!seed_root(&profile).join(&key).exists(), "{name}");
            assert!(publish_with(&unit, &key, &profile, SMALL, now), "{name}");
            assert!(import(&second, &reading(&profile), &key, 1 << 20), "{name}");
        }
    }

    #[test]
    fn a_seed_without_a_usable_digest_is_ignored_and_replaced() {
        for digest in [None, Some("short".to_owned()), Some("z".repeat(64))] {
            let temp = tempfile::tempdir().unwrap();
            let (root, profile) = store_in(&temp);
            let unit = session(&root.join("unit"), b"graph");
            let key = hex_key("a", 'a');
            let now = SystemTime::now();
            assert!(publish_with(&unit, &key, &profile, SMALL, now));
            let path = seed_root(&profile).join(&key).join(DIGEST);
            match &digest {
                None => fs::remove_file(&path).unwrap(),
                Some(text) => fs::write(&path, text).unwrap(),
            }
            let receiver = unit_at(&root.join("receiver"));
            let _lease = receiver.try_immediate().unwrap();
            assert!(!import(&receiver, &reading(&profile), &key, 1 << 20));
            assert!(
                stored(&profile, &key).is_some(),
                "an older Kache may use it"
            );
            // Inside the window that keeps a complete seed.
            assert!(publish_with(&unit, &key, &profile, SMALL, now));
            assert!(import(&receiver, &reading(&profile), &key, 1 << 20));
        }
    }

    /// Its target is as long as a digest, so the length alone would pass.
    #[cfg(unix)]
    #[test]
    fn a_linked_digest_is_not_read() {
        let seed = tempfile::tempdir().unwrap();
        let digest = hex_key("d", 'd');
        let (path, elsewhere) = (seed.path().join(DIGEST), hex_key("e", 'e'));
        fs::write(&path, &digest).unwrap();
        assert_eq!(stored_digest(seed.path()), Some(digest));
        fs::rename(&path, seed.path().join(&elsewhere)).unwrap();
        std::os::unix::fs::symlink(&elsewhere, &path).unwrap();
        assert_eq!(stored_digest(seed.path()), None);
    }

    #[test]
    fn a_session_digest_covers_every_name_and_byte() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("rustc");
        let dir = root.join("crate/s-1-a-b");
        fs::create_dir_all(&dir).unwrap();
        for index in 0..2 * HASH_WORKERS {
            fs::write(dir.join(format!("{index}.o")), [index as u8]).unwrap();
        }
        let whole = session_digest(&root).unwrap();
        assert_eq!(session_digest(&root).unwrap(), whole);
        for index in 0..2 * HASH_WORKERS {
            let path = dir.join(format!("{index}.o"));
            fs::write(&path, b"?").unwrap();
            assert_ne!(session_digest(&root).unwrap(), whole, "{index}");
            fs::write(&path, [index as u8]).unwrap();
        }
        assert_eq!(session_digest(&root).unwrap(), whole);
        assert!(session_digest(&temp.path().join("missing")).is_err());
        // No system grants a stack this large.
        let refused = |worker: std::thread::Builder| worker.stack_size(1 << 60);
        assert!(refused(std::thread::Builder::new()).spawn(|| ()).is_err());
        assert_eq!(session_digest_with(&root, refused).unwrap(), whole);

        let deep = |levels: usize| {
            let root = temp.path().join(format!("deep-{levels}"));
            let dir = (0..levels).fold(root.clone(), |dir, _| dir.join("d"));
            fs::create_dir_all(dir).unwrap();
            session_digest(&root).is_ok()
        };
        assert!(deep(8));
        assert!(!deep(9));
    }

    #[test]
    fn eviction_keeps_the_newest_seeds_within_count_and_bytes() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"12345678");
        let now = SystemTime::now();
        let keys: Vec<_> = ["a", "b", "c", "d"]
            .map(|c| hex_key(c, c.chars().next().unwrap()))
            .into();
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
        // 8 graph bytes, the 64-byte marker and the 64-byte digest.
        assert_eq!(seed_bytes, 136);

        evict(&profile, &keys[0], Limits { seeds: 3, ..SMALL }, now);
        assert_eq!(present(), 4, "the seed being published always stays");
        evict(&profile, &keys[3], Limits { seeds: 3, ..SMALL }, now);
        assert!(
            stored(&profile, &keys[0]).is_none(),
            "the oldest goes first"
        );
        assert_eq!(present(), 3);
        let bytes = Limits {
            store_bytes: 2 * seed_bytes,
            ..SMALL
        };
        evict(&profile, &keys[3], bytes, now);
        assert!(stored(&profile, &keys[1]).is_none());
        assert_eq!(present(), 2);
        evict(&profile, &keys[3], bytes, now);
        assert_eq!(present(), 2, "exactly the budget fits");
    }

    /// The limits a lease gets for `sizes`, as the store applies them.
    fn configured(sizes: SeedStoreSizes) -> Limits {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let mut lease = unit_at(&root.join("unit")).try_immediate().unwrap();
        lease.keep_seed_in(profile, sizes, false);
        lease.seed_store.as_ref().unwrap().limits
    }

    #[test]
    fn the_store_keeps_the_configured_number_of_seeds_and_bytes() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let unit = session(&root.join("unit"), b"12345678");
        let now = SystemTime::now();
        // What an unconfigured build passes: 1 GiB a seed, 128 seeds in 8 GiB.
        let defaults = SeedStoreSizes {
            seed_bytes: 1_073_741_824,
            store_bytes: 8_589_934_592,
            seeds: 128,
        };
        let roomy = Limits {
            seeds: 1000,
            ..SMALL
        };
        // 130 seeds, the first the least recently kept.
        let keys: Vec<_> = (0..130u64)
            .map(|n| hex_key(&format!("{n:02x}"), 'e'))
            .collect();
        for (n, key) in keys.iter().enumerate() {
            assert!(publish_with(&unit, key, &profile, roomy, now));
            set_published(
                &profile,
                key,
                now - Duration::from_secs(60 * (200 - n as u64)),
            );
        }
        let kept = |range: std::ops::Range<usize>| {
            keys[range]
                .iter()
                .filter(|key| stored(&profile, key).is_some())
                .count()
        };
        let newest = &keys[129];
        let seed_bytes = tree_bytes(&seed_root(&profile).join(newest), 0);
        assert_eq!(seed_bytes, 136);

        let more_seeds = SeedStoreSizes {
            seeds: 130,
            ..defaults
        };
        evict(&profile, newest, configured(more_seeds), now);
        assert_eq!(kept(0..130), 130, "a higher limit keeps them all");

        evict(&profile, newest, configured(defaults), now);
        assert_eq!(kept(0..2), 0, "the least recently kept go first");
        assert_eq!(kept(2..130), 128, "128 seeds by default");

        let fewer_seeds = SeedStoreSizes {
            seeds: 5,
            ..defaults
        };
        evict(&profile, newest, configured(fewer_seeds), now);
        assert_eq!(kept(0..125), 0);
        assert_eq!(kept(125..130), 5, "the configured number of seeds");

        let more_bytes = SeedStoreSizes {
            store_bytes: 5 * seed_bytes,
            ..defaults
        };
        evict(&profile, newest, configured(more_bytes), now);
        assert_eq!(kept(125..130), 5, "exactly the configured bytes fit");
        let fewer_bytes = SeedStoreSizes {
            store_bytes: 4 * seed_bytes - 1,
            ..defaults
        };
        evict(&profile, newest, configured(fewer_bytes), now);
        assert_eq!(kept(125..127), 0);
        assert_eq!(kept(127..130), 3, "a seed over the configured bytes goes");
        let one = SeedStoreSizes {
            seeds: 1,
            ..defaults
        };
        evict(&profile, newest, configured(one), now);
        assert_eq!(kept(0..130), 1);
        assert!(stored(&profile, newest).is_some());
    }

    #[test]
    fn eviction_leaves_entries_that_are_not_seed_directories() {
        let temp = tempfile::tempdir().unwrap();
        let (_, profile) = store_in(&temp);
        let root = seed_root(&profile);
        fs::create_dir_all(root.join("notes")).unwrap();
        fs::write(root.join(hex_key("b", 'b')), b"not a seed").unwrap();
        let none = Limits { seeds: 0, ..SMALL };
        evict(&profile, &hex_key("a", 'a'), none, SystemTime::now());
        assert!(root.join("notes").is_dir());
        assert!(root.join(hex_key("b", 'b')).is_file());
    }

    #[test]
    fn a_removed_seed_frees_its_bytes_for_older_ones() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let small = session(&root.join("small"), b"12345678");
        let large = session(&root.join("large"), &[0; 1000]);
        let now = SystemTime::now();
        for (age, (unit, fill)) in [(&small, 'a'), (&large, 'b'), (&small, 'c')]
            .into_iter()
            .enumerate()
        {
            let key = hex_key("", fill);
            assert!(publish_with(unit, &key, &profile, SMALL, now));
            set_published(
                &profile,
                &key,
                now - Duration::from_secs(60 * (3 - age as u64)),
            );
        }
        let budget = Limits {
            store_bytes: 300,
            ..SMALL
        };
        evict(&profile, &hex_key("", 'c'), budget, now);
        assert!(stored(&profile, &hex_key("", 'b')).is_none());
        assert!(stored(&profile, &hex_key("", 'a')).is_some());
        assert!(stored(&profile, &hex_key("", 'c')).is_some());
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

    #[cfg(unix)]
    #[test]
    fn seed_size_counts_no_symlink() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("file"), b"x").unwrap();
        std::os::unix::fs::symlink(temp.path().join("file"), temp.path().join("link")).unwrap();
        assert_eq!(tree_bytes(temp.path(), 0), 1);
    }

    #[test]
    fn interrupted_publishes_and_removals_are_swept_once_stale() {
        let temp = tempfile::tempdir().unwrap();
        let (_, profile) = store_in(&temp);
        let root = seed_root(&profile);
        let now = SystemTime::now();
        let stale = now - SMALL.republish_after;
        for name in ["seed-old", "seed-retired-1-2", "seed-new"] {
            fs::create_dir_all(root.join(name).join("rustc")).unwrap();
        }
        for name in ["seed-old", "seed-retired-1-2"] {
            filetime::set_file_mtime(root.join(name), filetime::FileTime::from_system_time(stale))
                .unwrap();
        }
        evict(&profile, &hex_key("a", 'a'), SMALL, now);
        assert!(!root.join("seed-old").exists());
        assert!(!root.join("seed-retired-1-2").exists());
        assert!(root.join("seed-new").exists());
    }

    #[test]
    fn clearing_removes_seeds_and_scratch_but_not_other_entries() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        let cache = root.join("cache");
        assert_eq!(clear_seed_store(&cache).unwrap(), 0, "no store yet");
        let unit = session(&root.join("unit"), b"graph");
        assert!(publish_with(
            &unit,
            &hex_key("a", 'a'),
            &profile,
            SMALL,
            SystemTime::now()
        ));
        let seeds = seed_root(&profile);
        fs::create_dir(seeds.join("seed-staging")).unwrap();
        fs::write(seeds.join("notes"), b"kept").unwrap();
        assert_eq!(clear_seed_store(&cache).unwrap(), 0);
        assert!(stored(&profile, &hex_key("a", 'a')).is_none());
        assert!(!seeds.join("seed-staging").exists());
        assert!(seeds.join("notes").is_file());
        assert_eq!(clear_seed_store(&cache).unwrap(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn clearing_an_unreadable_store_is_an_error() {
        let temp = tempfile::tempdir().unwrap();
        let (root, profile) = store_in(&temp);
        fs::create_dir_all(seed_root(&profile).parent().unwrap()).unwrap();
        fs::write(seed_root(&profile), b"not a directory").unwrap();
        assert!(clear_seed_store(&root.join("cache")).is_err());
    }
}
