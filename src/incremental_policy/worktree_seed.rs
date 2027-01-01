//! Import compatible local rustc state without sharing a writable session.

use super::seed_origin::{SeedHome, SeedOrigin};
use super::*;
use std::io;

pub(super) const MARKER: &str = "worktree-seed-v1";
/// The fixed directory a private compile's cwd is remapped to, the same in
/// every worktree. It must be an absolute path on the host: on Windows
/// `/src` has no drive, so no invocation would ever qualify there.
const REMAP_PREFIX: &str = if cfg!(windows) { r"C:\src" } else { "/src" };
const MAX_DONORS: usize = 256;
pub(super) const MAX_COPY_FILES: usize = 65_536;
/// A key prefix for a path operand under the unit's target directory. No
/// argument can hold a NUL byte, so no literal operand spells it.
const TARGET_TOKEN: &str = "\0kache-target";

/// The directory a private compile reports its cwd as, which any compile that
/// reads its metadata can then show. `None` when the caller remaps paths there
/// itself, as plain Cargo's output would show. Also `None` for an absolute
/// source: Cargo passes one to a package outside the workspace root, and runs
/// it from another cwd than the private compiles.
pub(crate) fn private_cwd(args: &RustcArgs) -> Option<&'static str> {
    let runs_at_root = args.source_file.as_deref().is_some_and(Path::is_relative);
    let remaps_cwd = args
        .unstable_flags
        .iter()
        .any(|flag| flag.starts_with("remap-cwd-prefix="));
    let prefix = Path::new(REMAP_PREFIX);
    let remaps_there = args.remap_path_prefixes.iter().any(|remap| {
        remap
            .rsplit_once('=')
            .map(|(_, to)| Path::new(to))
            .is_some_and(|to| to.has_root() && (to.starts_with(prefix) || prefix.starts_with(to)))
    });
    (runs_at_root && !remaps_cwd && !remaps_there).then_some(REMAP_PREFIX)
}

/// Whether `text`, plain or JSON, may show a path under [`REMAP_PREFIX`].
pub(crate) fn may_show_private_cwd(text: &str) -> bool {
    text.contains(if cfg!(windows) { r"\src" } else { "/src/" })
}

impl Lease {
    /// Say what a portable compile may do about paths outside its checkout,
    /// before the compiler arguments are prepared: the remap options that are
    /// the same in every checkout, and whether the unit reads a source that
    /// only one of the checkout's own rules maps ([`SourcePaths`]).
    ///
    /// Such a unit keeps Kache's own path remap. A portable compile would name
    /// the source where it is, and a stored copy would carry that into every
    /// checkout that restores it. No remap option helps: rustc compares each
    /// one with the previous session's, so a rule that differs per checkout
    /// costs a unit every donor.
    pub(crate) fn map_paths(&mut self, machine_remaps: Vec<String>, leaves_checkout: bool) {
        self.machine_remaps = machine_remaps;
        self.leaves_checkout = leaves_checkout;
    }

    /// Normalize only modeled path operands. An unsupported invocation keeps
    /// its ordinary target-local behavior. The donor is a Cargo profile path,
    /// for example `/work/previous/target/debug`, never a shared live graph.
    pub(crate) fn worktree_compiler_args(
        &mut self,
        args: &RustcArgs,
        donor_profile: Option<&Path>,
        enabled: bool,
        max_bytes: u64,
    ) -> Vec<String> {
        let donors: Vec<_> = donor_profile.into_iter().map(Path::to_path_buf).collect();
        self.worktree_compiler_args_from(args, &donors, enabled, max_bytes)
    }

    pub(crate) fn worktree_compiler_args_from(
        &mut self,
        args: &RustcArgs,
        donor_profiles: &[PathBuf],
        enabled: bool,
        max_bytes: u64,
    ) -> Vec<String> {
        self.worktree_seed_key = None;
        // An import stays this lease's, through a later preparation that
        // finds the state already there.
        self.worktree_bootstrap = false;
        let isolated = self.compiler_args(args);
        // Clippy is the one wrapper whose inputs beyond its arguments are known.
        if !enabled
            || (args.inner_rustc.is_some() && !args.is_clippy_chain())
            || path_exists(&self.bootstrap_env_marker())
        {
            return isolated;
        }
        let Some(cwd) = args.invocation_env().cwd().map(Path::to_owned) else {
            return isolated;
        };
        if self.leaves_checkout {
            return isolated;
        }
        let Some(crate_name) = args.crate_name.as_deref() else {
            return isolated;
        };
        let prefix = args
            .unstable_flags
            .iter()
            .find_map(|flag| flag.strip_prefix("remap-cwd-prefix="));
        // Coverage maps and trybuild snapshots name real paths, so such a
        // compile gets no cwd remap it did not ask for.
        if prefix.is_none() && args.skip_path_remap() {
            return isolated;
        }
        let mut candidate = isolated.clone();
        if prefix.is_none() {
            candidate.push(format!("-Zremap-cwd-prefix={REMAP_PREFIX}"));
        }
        let prefix = prefix.unwrap_or(REMAP_PREFIX);
        let Some(mut normalized) =
            portable_args(&candidate, args.source_file.as_deref(), &cwd, None)
        else {
            return isolated;
        };
        // The target directory can have another name in every checkout
        // (`target/b`), or lie outside it (`build.build-dir`). Key its
        // operands relative to it; rustc still receives them as they are.
        let target = args.target_dir();
        let mut keyed = if let Some(anchor) = seed_target_anchor(target.as_deref(), &cwd) {
            let Some(values) =
                portable_args(&candidate, args.source_file.as_deref(), &cwd, Some(anchor))
            else {
                return isolated;
            };
            Some(values)
        } else {
            None
        };
        // A mismatched invocation had incremental stripped by compiler_args.
        if strip_incremental_refs(&normalized).len() == normalized.len() {
            return isolated;
        }
        let current_bootstrap = args.invocation_env().var_os("RUSTC_BOOTSTRAP");
        let probe = |bootstrap, restrict| {
            crate::cache_key::rustc_accepts_cwd_remap_for(
                &args.rustc,
                crate_name,
                prefix,
                bootstrap,
                restrict,
                args.invocation_env(),
            )
        };
        let inject_bootstrap = match probe(current_bootstrap.as_deref(), false) {
            Some(true) => false,
            Some(false)
                if bootstrap_override_allowed(
                    current_bootstrap.as_deref(),
                    &args.unstable_flags,
                ) && probe(Some(std::ffi::OsStr::new("1")), true) == Some(true) =>
            {
                true
            }
            _ => return isolated,
        };
        let bootstrap = if inject_bootstrap {
            Some(std::ffi::OsStr::new("1"))
        } else {
            current_bootstrap.as_deref()
        };
        // The same text in every checkout, so a donor's state stays usable.
        normalized.extend(self.machine_remaps.iter().cloned());
        if let Some(values) = &mut keyed {
            values.extend(self.machine_remaps.iter().cloned());
        }
        if inject_bootstrap {
            // Bootstrap permits cwd remapping, not unstable source features.
            normalized.push("-Zallow-features=".into());
            if let Some(values) = &mut keyed {
                values.push("-Zallow-features=".into());
            }
        }
        let compiler = args.inner_rustc.as_deref().unwrap_or(&args.rustc);
        let Some(mut identity) =
            crate::cache_key::rustc_version_text_for(compiler, args.invocation_env())
                .filter(|text| !text.is_empty())
        else {
            return isolated;
        };
        if args.is_clippy_chain() {
            let Ok(clippy) =
                crate::cache_key::clippy_seed_identity(&args.rustc, args.invocation_env())
            else {
                return isolated;
            };
            identity.push('\0');
            identity.push_str(&clippy);
        }
        let key = portable_key(
            args,
            keyed.as_deref().unwrap_or(&normalized),
            &self.unit.policy_guard,
            bootstrap,
            &identity,
        );
        if empty_directory(&self.unit.rustc_dir) {
            // Keep the original eight full profiles’ worth of directory entries
            // across all profiles, even when most directories are sparse.
            let mut remaining = 0..2048;
            let mut imported = false;
            for donor_profile in donor_profiles {
                if remaining.is_empty() {
                    break;
                }
                if import_with_budget(&self.unit, donor_profile, &key, max_bytes, &mut remaining) {
                    tracing::debug!(donor = %donor_profile.display(), "imported worktree incremental seed");
                    self.worktree_seed_donor = Some(donor_profile.clone());
                    imported = true;
                    break;
                }
            }
            // The seed store is the last resort, looked up by key outside the
            // checkout scan's budget: a checkout donor is fresher.
            if !imported
                && let Some(store) = self.seed_store.as_ref().filter(|store| store.reads())
                && super::seed_store::import(&self.unit, store, &key, max_bytes)
            {
                tracing::debug!(donor = %store.profile().display(), "imported incremental seed from the cache directory");
                self.worktree_seed_donor = Some(store.profile().to_path_buf());
            }
        }
        self.worktree_seed_key = Some(key);
        self.worktree_bootstrap = inject_bootstrap;
        normalized
    }

    pub(crate) fn worktree_bootstrap(&self) -> bool {
        self.worktree_bootstrap
    }

    /// The other checkout's profile whose incremental state was imported.
    pub(crate) fn worktree_seed_donor(&self) -> Option<&Path> {
        self.worktree_seed_donor.as_deref()
    }

    pub(crate) fn worktree_portable(&self) -> bool {
        self.worktree_seed_key.is_some()
    }

    pub(crate) fn needs_worktree_donor(&self) -> bool {
        !path_exists(&self.bootstrap_env_marker()) && empty_directory(&self.unit.rustc_dir)
    }

    fn bootstrap_env_marker(&self) -> PathBuf {
        self.unit.unit_dir.join("bootstrap-env-dep")
    }

    /// A source that reads bootstrap must see the caller's original value.
    /// Remember the refusal so later edits need no speculative attempt.
    pub(crate) fn decline_worktree_bootstrap(&mut self) -> bool {
        self.worktree_seed_key = None;
        self.worktree_seed_donor = None;
        self.worktree_bootstrap = false;
        let Ok(mut marker) = tempfile::NamedTempFile::new_in(&self.unit.unit_dir) else {
            return false;
        };
        use std::io::Write;
        marker.write_all(b"source reads RUSTC_BOOTSTRAP\n").is_ok()
            && marker.persist(self.bootstrap_env_marker()).is_ok()
            && remove_path_safely(&self.unit.rustc_dir)
            && SeedOrigin::forget(&self.unit)
            && ensure_real_directory(&self.unit.rustc_dir)
    }
}

pub(crate) fn compiler_supports_automatic_seed(version: &str) -> bool {
    let mut words = version.split_whitespace();
    if words.next() != Some("rustc") {
        return false;
    }
    let Some(release) = words.next() else {
        return false;
    };
    let mut parts = release.split('.');
    let (Some(major), Some(minor)) = (parts.next(), parts.next()) else {
        return false;
    };
    match (major.parse::<u64>(), minor.parse::<u64>()) {
        (Ok(major), Ok(minor)) => (major, minor) >= (1, 98),
        _ => false,
    }
}

fn bootstrap_override_allowed(current: Option<&std::ffi::OsStr>, flags: &[String]) -> bool {
    current.is_none()
        && flags
            .iter()
            .all(|flag| flag.starts_with("remap-cwd-prefix=") || flag == "incremental-info")
}

pub(super) fn publish(unit: &AdaptiveUnit, key: Option<&str>) {
    let Some(key) = key else { return };
    let Ok(mut file) = tempfile::NamedTempFile::new_in(&unit.unit_dir) else {
        return;
    };
    use std::io::Write;
    if file.write_all(key.as_bytes()).is_ok() {
        let _ = file.persist(unit.unit_dir.join(MARKER));
    }
}

fn portable_key(
    args: &RustcArgs,
    normalized: &[String],
    guard: &[u8],
    bootstrap: Option<&std::ffi::OsStr>,
    identity: &str,
) -> String {
    let mut hasher = blake3::Hasher::new();
    fold(&mut hasher, b"kache-worktree-incremental-v2");
    fold(&mut hasher, guard);
    fold(&mut hasher, identity.as_bytes());
    match bootstrap {
        Some(value) => {
            fold(&mut hasher, b"bootstrap");
            fold(&mut hasher, value.as_encoded_bytes());
        }
        None => fold(&mut hasher, b"no-bootstrap"),
    }
    fold(&mut hasher, args.rustc.as_os_str().as_encoded_bytes());
    fold_compiler_stamp(&mut hasher, &args.rustc);
    for arg in strip_incremental_refs(normalized) {
        fold(&mut hasher, arg.as_bytes());
    }
    hasher.finalize().to_hex().to_string()
}

/// The target directory whose operands a seed key may name relative to it:
/// absolute, without `..`, never a filesystem root, and never `cwd` or an
/// ancestor of it. A target inside `cwd` such as `target/b` is anchored too
/// so it matches a donor or receiver using `target/`.
fn seed_target_anchor<'a>(target: Option<&'a Path>, cwd: &Path) -> Option<&'a Path> {
    target.filter(|target| {
        target.is_absolute()
            && target.parent().is_some()
            && !target
                .components()
                .any(|part| part == std::path::Component::ParentDir)
            && !cwd.starts_with(target)
    })
}

/// The spelling of a path operand in a seed key: relative to `target` under
/// [`TARGET_TOKEN`], else relative to `cwd`, else as it is. A path that climbs
/// with `..` may leave the target directory, so it never gets the token. Under
/// a target inside `cwd` it is spelled relative to `cwd`, which names the same
/// place in every checkout and holds no NUL byte to be taken for the token.
/// Under one outside, it has no portable spelling: `None` declines the seed.
fn relative(value: &str, cwd: &Path, target: Option<&Path>) -> Option<String> {
    let path = Path::new(value);
    if let Some(target) = target {
        let inner = target.strip_prefix(cwd).ok();
        let tail = path
            .strip_prefix(target)
            .ok()
            .or_else(|| path.strip_prefix(inner?).ok());
        if let Some(tail) = tail {
            let climbs = tail
                .components()
                .any(|part| part == std::path::Component::ParentDir);
            if !climbs {
                return Some(format!("{TARGET_TOKEN}/{}", tail.to_str()?));
            }
            inner?;
        }
    }
    match path.strip_prefix(cwd) {
        Ok(tail) if !tail.as_os_str().is_empty() => Some(tail.to_str()?.to_owned()),
        Ok(_) => Some(".".into()),
        Err(_) => Some(value.to_owned()),
    }
}

fn path_operand(flag: &str, value: &str, cwd: &Path, target: Option<&Path>) -> Option<String> {
    if matches!(flag, "--extern" | "-L") {
        if let Some((name, path)) = value.split_once('=') {
            return Some(format!("{name}={}", relative(path, cwd, target)?));
        }
        if flag == "--extern" {
            return Some(value.into());
        }
    }
    relative(value, cwd, target)
}

/// A lint attached to its short flag, `-Adead_code` or `-Wclippy::all`.
/// Only a lint name: a value that could be a path or another option is left
/// to decline the seed.
fn attached_lint(arg: &str) -> bool {
    let Some(lint) = ["-A", "-W", "-D", "-F"]
        .into_iter()
        .find_map(|flag| arg.strip_prefix(flag))
    else {
        return false;
    };
    !lint.is_empty()
        && lint
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b':'))
}

/// An allowlist prevents treating a cfg string or an unknown flag's operand
/// as a filesystem path. Unmodeled flags decline portable seeding. With
/// `target`, a path operand under it is spelled relative to it, for the key.
fn portable_args(
    args: &[String],
    source: Option<&Path>,
    cwd: &Path,
    target: Option<&Path>,
) -> Option<Vec<String>> {
    let source = source?;
    // Absolute and relative source operands produce different file!() values
    // even with remap-cwd-prefix. Keep that caller-visible choice intact.
    if source.is_absolute() {
        return None;
    }
    let source = source.to_str()?;
    let mut result = Vec::with_capacity(args.len());
    let mut remap_count = 0;
    let mut saw_source = false;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let (flag, attached) = arg
            .split_once('=')
            .map_or((arg.as_str(), None), |(k, v)| (k, Some(v)));
        if matches!(flag, "--out-dir" | "-o" | "--extern" | "-L") {
            let value = attached.or_else(|| iter.next().map(String::as_str))?;
            let rewritten = path_operand(flag, value, cwd, target)?;
            if attached.is_some() {
                result.push(format!("{flag}={rewritten}"));
            } else {
                result.extend([flag.into(), rewritten]);
            }
        } else if matches!(flag, "-C" | "--codegen" | "-Z") {
            let value = attached.or_else(|| iter.next().map(String::as_str))?;
            if flag == "-Z" && value.starts_with("remap-cwd-prefix=") {
                let prefix = value.strip_prefix("remap-cwd-prefix=")?;
                if !Path::new(prefix).is_absolute() {
                    return None;
                }
                remap_count += 1;
            }
            result.push(arg.clone());
            if attached.is_none() {
                result.push(value.into());
            }
        } else if let Some(value) = arg.strip_prefix("-Z") {
            if let Some(prefix) = value.strip_prefix("remap-cwd-prefix=") {
                if !Path::new(prefix).is_absolute() {
                    return None;
                }
                remap_count += 1;
            }
            result.push(arg.clone());
        } else if arg.starts_with("-C") || arg.starts_with("--codegen=") {
            result.push(arg.clone());
        } else if let Some(value) = arg.strip_prefix("-L").filter(|value| !value.is_empty()) {
            result.push(format!("-L{}", path_operand("-L", value, cwd, target)?));
        } else if matches!(
            flag,
            "--crate-name"
                | "--crate-type"
                | "--edition"
                | "--emit"
                | "--cfg"
                | "--check-cfg"
                | "--cap-lints"
                | "--force-warn"
                | "--error-format"
                | "--json"
                | "--color"
                | "--diagnostic-width"
                | "--sysroot"
                | "--target"
                | "-l"
                | "-A"
                | "-W"
                | "-D"
                | "-F"
                | "--allow"
                | "--warn"
                | "--deny"
                | "--forbid"
        ) {
            result.push(arg.clone());
            if attached.is_none() {
                result.push(iter.next()?.clone());
            }
        } else if matches!(arg.as_str(), "--test" | "-O" | "-g") || attached_lint(arg) {
            result.push(arg.clone());
        } else if !arg.starts_with('-') && arg == source && !saw_source {
            result.push(arg.clone());
            saw_source = true;
        } else {
            return None;
        }
    }
    (remap_count == 1 && saw_source).then_some(result)
}

/// Whether `profile` is its own canonical path: no symlinked ancestor.
pub(super) fn canonical_spelling(profile: &Path) -> bool {
    fs::canonicalize(profile).is_ok_and(|canonical| same_spelling(&canonical, profile))
}

/// Whether `canonical` spells `profile`. On Windows `canonicalize` answers
/// the verbatim `\\?\C:\...` spelling of a plain `C:\...` path, which names
/// the same file; a canonical path on Unix never has that prefix.
fn same_spelling(canonical: &Path, profile: &Path) -> bool {
    if canonical == profile {
        return true;
    }
    canonical
        .to_str()
        .is_some_and(|text| Path::new(&*kache_fs::paths::strip_verbatim_prefix(text)) == profile)
}

pub(super) fn empty_directory(path: &Path) -> bool {
    real_directory(path) && fs::read_dir(path).is_ok_and(|mut entries| entries.next().is_none())
}

#[cfg(test)]
pub(super) fn import(receiver: &AdaptiveUnit, profile: &Path, key: &str, max_bytes: u64) -> bool {
    import_with_budget(receiver, profile, key, max_bytes, &mut (0..MAX_DONORS))
}

fn import_with_budget(
    receiver: &AdaptiveUnit,
    profile: &Path,
    key: &str,
    max_bytes: u64,
    remaining: &mut std::ops::Range<usize>,
) -> bool {
    // Require canonical input to exclude symlinked ancestors in a supplied
    // donor path. No directories or locks are created in the donor tree.
    if !safe_absolute_path(profile) || !canonical_spelling(profile) {
        return false;
    }
    let root = profile.join(AUTO_ROOT).join(POLICY_VERSION);
    if !real_directory(&profile.join(AUTO_ROOT)) || !real_directory(&root) {
        return false;
    }
    let Ok(entries) = fs::read_dir(root) else {
        return false;
    };
    for (entry, _) in entries.take(MAX_DONORS).zip(remaining) {
        let Ok(entry) = entry else {
            continue;
        };
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if !valid_hex_digest(&name)
            || !real_directory(&entry.path())
            || entry.path() == receiver.unit_dir
        {
            continue;
        }
        // Match the key before touching the donor's lock: most units in a
        // build directory belong to other crates or flags.
        if !holds_seed_key(&entry.path(), key) {
            continue;
        }
        let donor = AdaptiveUnit {
            source_file: None,
            dep_info: None,
            invocation_cwd: None,
            original_incremental: profile.join("incremental"),
            unit_key: name,
            unit_dir: entry.path(),
            state_path: entry.path().join("state.json"),
            lock_path: entry.path().join("unit.lock"),
            rustc_dir: entry.path().join("rustc"),
            policy_guard: receiver.policy_guard.clone(),
        };
        // Open only an existing regular lock; the owner always creates it
        // before writing a marker. Never wait on a busy donor.
        if unsafe_file(&donor.lock_path) {
            continue;
        }
        let Ok(file) = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&donor.lock_path)
        else {
            continue;
        };
        if file.try_lock_shared().is_err() {
            continue;
        }
        let _lock = UnitLock(file);
        // Again under the lock: the owner may have replaced it since.
        if !holds_seed_key(&donor.unit_dir, key)
            || match donor.load_state() {
                LoadedState::Missing => false,
                LoadedState::Valid(state) => state.in_flight,
                LoadedState::Corrupt | LoadedState::Unavailable => true,
            }
            || !real_directory(&donor.rustc_dir)
        {
            continue;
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
        if copy_tree(&donor.rustc_dir, stage.path(), &mut budget, 0).is_err()
            || empty_directory(stage.path())
        {
            continue;
        }
        // The receiver's unit lock has been held since before this method.
        // Rename replaces only its empty graph, never partially imports one.
        if SeedOrigin::of(SeedHome::Checkout, &donor.unit_dir, key)
            .is_some_and(|origin| origin.install(receiver, stage.path()))
        {
            return true;
        }
    }
    false
}

/// Whether a unit directory published `key` as its seed marker.
pub(super) fn holds_seed_key(unit_dir: &Path, key: &str) -> bool {
    let marker = unit_dir.join(MARKER);
    fs::symlink_metadata(&marker).is_ok_and(|meta| meta.is_file() && meta.len() == 64)
        && fs::read_to_string(marker).ok().as_deref() == Some(key)
}

pub(super) struct CopyBudget {
    pub(super) files: usize,
    pub(super) bytes: u64,
}

fn finalized_session(path: &Path, depth: usize) -> bool {
    if depth != 2 {
        return false;
    }
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    let parts: Vec<_> = name.split('-').collect();
    matches!(parts.as_slice(), ["s", time, random, hash]
    if *hash != "working"
        && [time, random, hash].into_iter().all(|part| {
            !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_alphanumeric())
        }))
}

fn session_timestamp(path: &Path, depth: usize) -> Option<u64> {
    if !finalized_session(path, depth) {
        return None;
    }
    u64::from_str_radix(path.file_name()?.to_str()?.split('-').nth(1)?, 36).ok()
}

/// rustc selects the greatest base-36 timestamp in the session name. Keep
/// unfamiliar layouts intact, and retain ties rather than choosing between them.
fn newest_session(entries: &[fs::DirEntry], depth: usize) -> Option<u64> {
    if depth != 1 {
        return None;
    }
    let mut newest = None;
    for entry in entries {
        if entry.file_type().ok()?.is_dir() {
            let timestamp = session_timestamp(&entry.path(), depth + 1)?;
            newest = Some(newest.map_or(timestamp, |current: u64| current.max(timestamp)));
        }
    }
    newest
}

/// Move a staged graph onto the receiver's empty graph directory. A
/// directory that is not empty is never replaced.
pub(super) fn replace_empty_dir(stage: &Path, dest: &Path) -> bool {
    // Windows can refuse to rename onto an existing directory. Elsewhere the
    // rename replaces it in one step.
    replace_empty_dir_with(stage, dest, cfg!(windows))
}

/// With `remove_first`, the empty directory is removed before the rename and
/// recreated if the rename fails.
fn replace_empty_dir_with(stage: &Path, dest: &Path, remove_first: bool) -> bool {
    let removed = remove_first && fs::remove_dir(dest).is_ok();
    if fs::rename(stage, dest).is_ok() {
        return true;
    }
    if removed {
        let _ = fs::create_dir(dest);
    }
    false
}

/// Copy the files an import or a publish keeps from `source` into `dest`,
/// within `budget`.
pub(super) fn copy_tree(
    source: &Path,
    dest: &Path,
    budget: &mut CopyBudget,
    depth: usize,
) -> io::Result<()> {
    walk_tree(source, Some(dest), budget, depth)
}

/// Charge `budget` for what [`copy_tree`] would copy from `source`, without
/// copying it.
pub(super) fn measure_tree(source: &Path, budget: &mut CopyBudget) -> io::Result<()> {
    walk_tree(source, None, budget, 0)
}

fn walk_tree(
    source: &Path,
    dest: Option<&Path>,
    budget: &mut CopyBudget,
    depth: usize,
) -> io::Result<()> {
    if depth > 8 {
        return Err(io::Error::other("incremental tree too deep"));
    }
    let entries = fs::read_dir(source)?
        .take(budget.files.saturating_add(1))
        .collect::<io::Result<Vec<_>>>()?;
    let newest = newest_session(&entries, depth);
    for entry in entries {
        let meta = fs::symlink_metadata(entry.path())?;
        let name = entry.file_name();
        if name.to_string_lossy().ends_with("-working") {
            return Err(io::Error::other("unfinished incremental session"));
        }
        budget.files = budget
            .files
            .checked_sub(1)
            .ok_or_else(|| io::Error::other("too many incremental files"))?;
        let target = dest.map(|dest| dest.join(name));
        if meta.is_dir() {
            if let Some(newest) = newest
                && session_timestamp(&entry.path(), depth + 1)
                    .is_some_and(|timestamp| timestamp < newest)
            {
                continue;
            }
            if let Some(target) = &target {
                fs::create_dir(target)?;
            }
            walk_tree(&entry.path(), target.as_deref(), budget, depth + 1)?;
        } else if meta.is_file() {
            budget.bytes = budget
                .bytes
                .checked_sub(meta.len())
                .ok_or_else(|| io::Error::other("incremental state too large"))?;
            let Some(target) = target else {
                continue;
            };
            let path = entry.path();
            // Codegen can rewrite inherited ThinLTO bitcode in place. Share
            // filesystem blocks where possible, never the donor's inode.
            if kache_fs::try_reflink(&path, &target).is_err() {
                // Never overwrite a stage file that might already link to a donor.
                let mut input = File::open(path)?;
                let mut output = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&target)?;
                io::copy(&mut input, &mut output)?;
            }
            filetime::set_file_mtime(
                &target,
                filetime::FileTime::from_last_modification_time(&meta),
            )?;
            fs::set_permissions(&target, meta.permissions())?;
        } else {
            return Err(io::Error::other("non-regular incremental entry"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const VIRTUAL_PREFIX: &str = REMAP_PREFIX;
    const SEED_BUDGET: u64 = 1 << 30;

    /// The remap target names an absolute path on the host, or no Windows
    /// invocation qualifies for a seed (`/src` has no drive there).
    #[test]
    fn the_remap_prefix_is_absolute_on_this_host() {
        assert!(Path::new(REMAP_PREFIX).is_absolute(), "{REMAP_PREFIX}");
    }

    #[test]
    fn measuring_charges_what_a_copy_would_without_copying() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("rustc");
        for (session, bytes) in [
            ("s-1-aaa-old", &b"old"[..]),
            ("s-2-bbb-new", &b"newest"[..]),
        ] {
            let dir = source.join("crate").join(session);
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("dep-graph.bin"), bytes).unwrap();
        }
        let budget = || CopyBudget {
            files: MAX_COPY_FILES,
            bytes: 100,
        };
        let mut measured = budget();
        measure_tree(&source, &mut measured).unwrap();
        let dest = temp.path().join("copy");
        fs::create_dir(&dest).unwrap();
        let mut copied = budget();
        copy_tree(&source, &dest, &mut copied, 0).unwrap();
        assert_eq!(measured.bytes, 94, "only the newest session");
        assert_eq!(
            (measured.bytes, measured.files),
            (copied.bytes, copied.files)
        );
        let mut small = CopyBudget {
            files: MAX_COPY_FILES,
            bytes: 5,
        };
        assert!(measure_tree(&source, &mut small).is_err());
        fs::create_dir(source.join("crate/s-3-ccc-working")).unwrap();
        assert!(measure_tree(&source, &mut budget()).is_err());
    }

    #[test]
    fn only_an_empty_graph_directory_is_replaced() {
        for remove_first in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let stage = temp.path().join("stage");
            let dest = temp.path().join("rustc");
            let staged = || {
                fs::create_dir_all(&stage).unwrap();
                fs::write(stage.join("graph"), b"seed").unwrap();
            };
            let replace = |stage: &Path| replace_empty_dir_with(stage, &dest, remove_first);

            staged();
            fs::create_dir(&dest).unwrap();
            assert!(replace(&stage), "{remove_first}");
            assert_eq!(fs::read(dest.join("graph")).unwrap(), b"seed");
            assert!(!stage.exists());

            staged();
            assert!(!replace(&stage), "a graph already there");
            assert_eq!(fs::read(dest.join("graph")).unwrap(), b"seed");
            assert!(stage.join("graph").exists());

            fs::remove_dir_all(&dest).unwrap();
            assert!(replace(&stage), "no graph directory yet");

            fs::remove_dir_all(&dest).unwrap();
            fs::create_dir(&dest).unwrap();
            let past = filetime::FileTime::from_unix_time(1_000_000, 0);
            filetime::set_file_mtime(&dest, past).unwrap();
            assert!(!replace(&temp.path().join("missing")));
            assert!(dest.is_dir(), "the empty graph directory stays");
            // Without removal first, the directory is never recreated.
            let mtime =
                filetime::FileTime::from_last_modification_time(&fs::metadata(&dest).unwrap());
            assert_eq!(mtime == past, !remove_first);
        }
        let temp = tempfile::tempdir().unwrap();
        let stage = temp.path().join("stage");
        fs::create_dir(&stage).unwrap();
        fs::write(stage.join("graph"), b"seed").unwrap();
        fs::create_dir(temp.path().join("rustc")).unwrap();
        assert!(replace_empty_dir(&stage, &temp.path().join("rustc")));
    }

    #[test]
    fn a_caller_that_remaps_paths_itself_keeps_them() {
        let private = |source: &str, flag: &str| {
            let argv = ["rustc", source, flag].map(str::to_string);
            private_cwd(&RustcArgs::parse(&argv).unwrap())
        };
        let prefix = Path::new(REMAP_PREFIX);
        let below = prefix.join("app");
        let root = prefix.ancestors().last().unwrap();
        for (to, kept) in [
            (prefix, true),
            (below.as_path(), true),
            (root, true),
            (Path::new("/elsewhere"), false),
            (Path::new("src"), false),
            (Path::new(""), false),
        ] {
            let flag = format!("--remap-path-prefix=/work={}", to.display());
            let expected = (!kept).then_some(REMAP_PREFIX);
            assert_eq!(private("src/lib.rs", &flag), expected, "{flag}");
        }
        for (flag, expected) in [
            ("-Zremap-cwd-prefix=/other", None),
            ("-Zincremental-info", Some(REMAP_PREFIX)),
        ] {
            assert_eq!(private("src/lib.rs", flag), expected, "{flag}");
        }
        let absolute = prefix.join("lib.rs");
        assert_eq!(private(absolute.to_str().unwrap(), "--test"), None);
        assert_eq!(private("src/lib.rs", "--test"), Some(REMAP_PREFIX));
    }

    #[test]
    fn a_private_path_is_noticed_in_plain_and_json_text() {
        let path = Path::new(REMAP_PREFIX).join("gen.rs");
        let path = path.to_str().unwrap();
        assert!(may_show_private_cwd(&format!(" --> {path}:1:2")));
        assert!(may_show_private_cwd(&serde_json::json!(path).to_string()));
        assert!(!may_show_private_cwd(" --> src/lib.rs:1:2"));
    }

    /// A donor profile is accepted under its own canonical spelling; on
    /// Windows `canonicalize` adds the verbatim prefix, which names the same
    /// directory.
    #[test]
    fn a_canonical_profile_is_accepted_and_a_symlinked_one_is_not() {
        let temp = tempfile::tempdir().unwrap();
        let canonical = fs::canonicalize(temp.path()).unwrap();
        let plain = match canonical.to_str() {
            Some(text) => PathBuf::from(kache_fs::paths::strip_verbatim_prefix(text).into_owned()),
            None => canonical.clone(),
        };
        assert!(canonical_spelling(&canonical), "{}", canonical.display());
        assert!(canonical_spelling(&plain), "{}", plain.display());
        assert!(!canonical_spelling(&plain.join("missing")));
        #[cfg(unix)]
        {
            let link = plain.join("link");
            std::os::unix::fs::symlink(&plain, &link).unwrap();
            assert!(!canonical_spelling(&link));
        }
    }

    #[test]
    fn the_verbatim_prefix_spells_the_same_path() {
        assert!(same_spelling(Path::new("/work/a"), Path::new("/work/a")));
        assert!(!same_spelling(Path::new("/work/a"), Path::new("/work/b")));
        assert!(same_spelling(
            Path::new(r"\\?\C:\work\a"),
            Path::new(r"\\?\C:\work\a")
        ));
        assert!(same_spelling(
            Path::new(r"\\?\C:\work\a"),
            Path::new(r"C:\work\a")
        ));
        assert!(!same_spelling(
            Path::new(r"\\?\C:\work\a"),
            Path::new(r"C:\work\b")
        ));
        assert!(same_spelling(
            Path::new(r"\\?\UNC\host\share\a"),
            Path::new(r"\\?\UNC\host\share\a")
        ));
        assert!(same_spelling(
            Path::new(r"\\?\UNC\host\share\a"),
            Path::new(r"\\host\share\a")
        ));
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            let raw = Path::new(std::ffi::OsStr::from_bytes(b"/work/\xff"));
            assert!(same_spelling(raw, raw));
            assert!(!same_spelling(raw, Path::new("/work/a")));
        }
    }

    #[test]
    fn imports_newest_session_by_numeric_name_and_retains_ties() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        let dest = temp.path().join("dest");
        fs::create_dir(&dest).unwrap();
        let krate = source.join("crate");
        for name in ["s-z-abc-old", "s-10-abc-new", "s-10-other-tied"] {
            let session = krate.join(name);
            fs::create_dir_all(&session).unwrap();
            fs::write(session.join("dep-graph.bin"), name).unwrap();
        }
        fs::write(krate.join("s-z-abc.lock"), b"private lock").unwrap();
        let entries = fs::read_dir(&krate)
            .unwrap()
            .collect::<io::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(newest_session(&entries, 1), Some(36));
        assert_eq!(newest_session(&entries, 0), None);
        assert_eq!(newest_session(&entries, 2), None);
        let mut budget = CopyBudget {
            files: 16,
            bytes: 1024,
        };
        copy_tree(&source, &dest, &mut budget, 0).unwrap();
        assert!(!dest.join("crate/s-z-abc-old").exists());
        for name in ["s-10-abc-new", "s-10-other-tied"] {
            assert_eq!(
                fs::read(dest.join("crate").join(name).join("dep-graph.bin")).unwrap(),
                name.as_bytes()
            );
        }
        assert_eq!(
            fs::read(dest.join("crate/s-z-abc.lock")).unwrap(),
            b"private lock"
        );
        assert!(krate.join("s-z-abc-old/dep-graph.bin").exists());
    }

    #[test]
    fn unknown_session_layouts_keep_all_state_and_working_sessions_still_decline() {
        for unknown in [
            "unfamiliar",
            "s-zzzzzzzzzzzzzzzzzzzz-abc-hash",
            "s-20-abc-working",
        ] {
            let temp = tempfile::tempdir().unwrap();
            let source = temp.path().join("source");
            let dest = temp.path().join("dest");
            fs::create_dir(&dest).unwrap();
            for name in ["s-z-abc-old", "s-10-abc-new", unknown] {
                let session = source.join("crate").join(name);
                fs::create_dir_all(&session).unwrap();
                fs::write(session.join("dep-graph.bin"), name).unwrap();
            }
            let mut budget = CopyBudget {
                files: 16,
                bytes: 1024,
            };
            let result = copy_tree(&source, &dest, &mut budget, 0);
            if unknown.ends_with("-working") {
                assert!(result.is_err());
            } else {
                result.unwrap();
                for name in ["s-z-abc-old", "s-10-abc-new", unknown] {
                    assert_eq!(
                        fs::read(dest.join("crate").join(name).join("dep-graph.bin")).unwrap(),
                        name.as_bytes()
                    );
                }
            }
        }
    }

    #[test]
    fn entry_budget_cannot_silently_truncate_a_wide_directory() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        fs::create_dir(&source).unwrap();
        fs::write(source.join("one"), b"1").unwrap();
        fs::write(source.join("two"), b"2").unwrap();
        for files in [0, 1] {
            let dest = temp.path().join(format!("dest-{files}"));
            fs::create_dir(&dest).unwrap();
            let mut budget = CopyBudget { files, bytes: 8 };
            assert!(copy_tree(&source, &dest, &mut budget, 0).is_err());
        }
    }

    fn fixture(root: &Path) -> (RustcArgs, AdaptiveUnit) {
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
            format!("-Zremap-cwd-prefix={VIRTUAL_PREFIX}"),
        ])
        .unwrap();
        let unit = AdaptiveUnit::eligible(&args, b"guard").unwrap();
        (args, unit)
    }

    #[test]
    fn path_operands_are_portable_but_cfg_and_linker_literals_are_unchanged() {
        let temp = tempfile::tempdir().unwrap();
        let cwd = temp.path().join("one");
        let deps = cwd.join("target").join("debug").join("deps");
        let literal = cwd.join("src").join("lib.rs").display().to_string();
        let linker = format!("-Clink-arg=-Wl,-rpath,{}", cwd.join("lib").display());
        let remap = format!("-Zremap-cwd-prefix={VIRTUAL_PREFIX}");
        let args = vec![
            "--crate-name".into(),
            "sample".into(),
            "src/lib.rs".into(),
            format!("--out-dir={}", deps.display()),
            "--extern".into(),
            format!("dep={}", deps.join("libdep.rlib").display()),
            format!("-Ldependency={}", deps.display()),
            "--cfg".into(),
            literal.clone(),
            linker.clone(),
            remap.clone(),
        ];
        let normalized = portable_args(&args, Some(Path::new("src/lib.rs")), &cwd, None).unwrap();
        let relative = PathBuf::from("target").join("debug").join("deps");
        assert_eq!(
            normalized,
            vec![
                "--crate-name".into(),
                "sample".into(),
                "src/lib.rs".into(),
                format!("--out-dir={}", relative.display()),
                "--extern".into(),
                format!("dep={}", relative.join("libdep.rlib").display()),
                format!("-Ldependency={}", relative.display()),
                "--cfg".into(),
                literal,
                linker,
                remap,
            ]
        );
        let mut unsupported = args.to_vec();
        unsupported.push(format!(
            "--future-path-option={}",
            cwd.join("input").display()
        ));
        assert!(portable_args(&unsupported, Some(Path::new("src/lib.rs")), &cwd, None).is_none());
        let without_remap = &args[..args.len() - 1];
        assert!(portable_args(without_remap, Some(Path::new("src/lib.rs")), &cwd, None).is_none());
        let mut twice = args.to_vec();
        twice.extend([
            "-Z".into(),
            format!("remap-cwd-prefix={}", cwd.join("other").display()),
        ]);
        assert!(portable_args(&twice, Some(Path::new("src/lib.rs")), &cwd, None).is_none());
    }

    #[test]
    fn source_operand_must_occur_once_and_match_the_declared_input() {
        let cwd = tempfile::tempdir().unwrap();
        let remap = format!("-Zremap-cwd-prefix={VIRTUAL_PREFIX}");
        let args = vec!["src/lib.rs".into(), remap.clone()];
        assert_eq!(
            portable_args(&args, Some(Path::new("src/lib.rs")), cwd.path(), None),
            Some(args.clone())
        );
        for invalid in [
            vec!["src/lib.rs".into(), "src/lib.rs".into(), remap.clone()],
            vec!["other.rs".into(), remap.clone()],
            vec![remap.clone()],
        ] {
            assert!(
                portable_args(&invalid, Some(Path::new("src/lib.rs")), cwd.path(), None).is_none(),
                "{invalid:?}"
            );
        }
        assert!(
            portable_args(
                &["-source.rs".into(), remap],
                Some(Path::new("-source.rs")),
                cwd.path(),
                None
            )
            .is_none()
        );
    }

    /// Cargo passes a `[lints]` table as long-form lint flags
    /// (`--warn=unexpected_cfgs`); they are lint names, not paths, and seed
    /// like their short forms, attached or as a separate operand.
    #[test]
    fn long_form_lint_flags_seed_like_their_short_forms() {
        let cwd = tempfile::tempdir().unwrap();
        let remap = format!("-Zremap-cwd-prefix={VIRTUAL_PREFIX}");
        for flag in ["--warn", "--allow", "--deny", "--forbid", "--force-warn"] {
            for lint in [
                vec![format!("{flag}=unexpected_cfgs")],
                vec![flag.to_string(), "unexpected_cfgs".to_string()],
            ] {
                let mut args: Vec<String> = vec!["src/lib.rs".into()];
                args.extend(lint);
                args.push(remap.clone());
                assert_eq!(
                    portable_args(&args, Some(Path::new("src/lib.rs")), cwd.path(), None),
                    Some(args.clone()),
                    "{args:?}"
                );
            }
            let dangling = vec!["src/lib.rs".into(), remap.clone(), flag.to_string()];
            assert!(
                portable_args(&dangling, Some(Path::new("src/lib.rs")), cwd.path(), None).is_none(),
                "{dangling:?}"
            );
        }
    }

    /// Cargo can attach a lint to its short flag (`-Adead_code_pub_in_binary`).
    #[test]
    fn short_lint_flags_seed_attached_and_only_with_a_lint_name() {
        let cwd = tempfile::tempdir().unwrap();
        let remap = format!("-Zremap-cwd-prefix={VIRTUAL_PREFIX}");
        let portable = |flag: &str| {
            let args: Vec<String> = vec!["src/lib.rs".into(), flag.into(), remap.clone()];
            let result = portable_args(&args, Some(Path::new("src/lib.rs")), cwd.path(), None);
            assert!(result.as_ref().is_none_or(|result| *result == args));
            result.is_some()
        };
        for flag in ["-A", "-W", "-D", "-F"] {
            for lint in ["dead_code", "rust-2018-idioms", "clippy::all", "Warnings"] {
                assert!(portable(&format!("{flag}{lint}")), "{flag}{lint}");
            }
            for other in ["/work/lints.toml", "a=b", "a,b", "a.b", "C:\\lints", "a b"] {
                assert!(!portable(&format!("{flag}{other}")), "{flag}{other}");
            }
        }
        assert!(!portable("-Xdead_code"));
        assert!(!portable("-dead_code"));
    }

    #[test]
    fn target_anchor_accepts_inner_and_outside_targets_and_refuses_cwd() {
        let root = if cfg!(windows) { r"C:\" } else { "/" };
        let work = Path::new(root).join("work").join("one");
        let outside = Path::new(root).join("build").join("one");
        let default_inner = work.join("target");
        let nested_inner = default_inner.join("b");
        for accepted in [&outside, &default_inner, &nested_inner] {
            assert_eq!(
                seed_target_anchor(Some(accepted), &work),
                Some(accepted.as_path()),
                "{accepted:?}"
            );
        }
        for refused in [
            work.clone(),
            Path::new(root).join("work"),
            PathBuf::from(root),
            PathBuf::from("build/one"),
            outside.join("../escaped"),
        ] {
            assert_eq!(
                seed_target_anchor(Some(&refused), &work),
                None,
                "{refused:?}"
            );
        }
        assert_eq!(seed_target_anchor(None, &work), None);
    }

    /// A non-default target inside the checkout (`target/b`) matches the
    /// default `target/` and an outside target directory for both relative
    /// and absolute operands.
    #[test]
    fn operands_under_inner_targets_share_a_seed_key_with_default_and_outside_targets() {
        let temp = tempfile::tempdir().unwrap();
        let remap = format!("-Zremap-cwd-prefix={VIRTUAL_PREFIX}");
        let source = Some(Path::new("src/lib.rs"));
        let keyed = |checkout: &str, rel_target: Option<&str>, rlib: &str| {
            let cwd = temp.path().join(checkout);
            let target =
                rel_target.map_or_else(|| temp.path().join("outside-build"), |rel| cwd.join(rel));
            let rel_deps = rel_target.map_or_else(
                || target.join("release").join("deps"),
                |rel| Path::new(rel).join("release").join("deps"),
            );
            let abs_deps = target.join("release").join("deps");
            let args: Vec<String> = vec![
                "src/lib.rs".into(),
                format!("--out-dir={}", rel_deps.display()),
                "--extern".into(),
                format!("dep={}", abs_deps.join(rlib).display()),
                format!("-Ldependency={}", rel_deps.display()),
                "-L".into(),
                format!("native={}", target.display()),
                remap.clone(),
            ];
            portable_args(&args, source, &cwd, Some(&target)).unwrap()
        };
        let default = keyed("one", Some("target"), "libdep.rlib");
        let nested = keyed("two", Some("target/b"), "libdep.rlib");
        let outside = keyed("three", None, "libdep.rlib");
        assert_eq!(default, nested);
        assert_eq!(default, outside);
        assert_eq!(
            nested[1],
            format!(
                "--out-dir={TARGET_TOKEN}/{}",
                Path::new("release").join("deps").display()
            )
        );
        // Component-wise matching does not rewrite a sibling prefix.
        let cwd = temp.path().join("two");
        let nested_target = cwd.join("target/b");
        assert_eq!(
            relative("target/build/foo.rlib", &cwd, Some(&nested_target)),
            Some("target/build/foo.rlib".into())
        );
        assert_eq!(
            relative("src/lib.rs", &cwd, Some(&nested_target)),
            Some("src/lib.rs".into())
        );
    }

    /// A build script can print `$OUT_DIR/../lib`. Under a target inside the
    /// checkout such an operand keys by its place in the checkout, never as a
    /// place under the target directory, which it may leave.
    #[test]
    fn a_climbing_operand_under_an_inner_target_keys_relative_to_the_checkout() {
        let temp = tempfile::tempdir().unwrap();
        let spelled = |checkout: &str, target: &str, operand: &str| {
            let cwd = temp.path().join(checkout);
            let target = cwd.join(target);
            let absolute = cwd.join(operand);
            let spelling = relative(operand, &cwd, Some(&target));
            assert_eq!(
                spelling,
                relative(absolute.to_str().unwrap(), &cwd, Some(&target)),
                "{operand}: relative and absolute operands agree"
            );
            spelling.unwrap()
        };
        let climbing = "target/debug/build/dep-1/out/../lib";
        let one = spelled("one", "target", climbing);
        assert_eq!(one, climbing);
        assert_eq!(one, spelled("two", "target", climbing));
        // The same place under another target directory is another place in
        // the checkout, and so another key.
        let nested = spelled("two", "target/b", "target/b/debug/build/dep-1/out/../lib");
        assert_ne!(one, nested);
        // One that leaves the target directory names what it leads to, not a
        // directory under the target.
        assert_eq!(
            spelled("two", "target/b", "target/b/../lib"),
            "target/b/../lib"
        );
        assert_ne!(
            spelled("two", "target/b", "target/b/../lib"),
            spelled("one", "target", "target/lib")
        );
    }

    /// One climbing operand does not cost a unit its seed: it matches a
    /// checkout with the same layout, and none whose target has another name.
    #[test]
    fn a_unit_with_a_climbing_search_path_still_has_a_seed_key() {
        let temp = tempfile::tempdir().unwrap();
        let keyed = |checkout: &str, target: &str| {
            let cwd = temp.path().join(checkout);
            let target = cwd.join(target);
            let args: Vec<String> = vec![
                "src/lib.rs".into(),
                format!("--out-dir={}", target.join("debug/deps").display()),
                "-L".into(),
                format!(
                    "native={}",
                    target.join("debug/build/dep-1/out/../lib").display()
                ),
                format!("-Zremap-cwd-prefix={VIRTUAL_PREFIX}"),
            ];
            portable_args(&args, Some(Path::new("src/lib.rs")), &cwd, Some(&target)).unwrap()
        };
        let one = keyed("one", "target");
        assert_eq!(one, keyed("two/deeper", "target"));
        let nested = keyed("three", "target/b");
        assert_eq!(one[1], nested[1]);
        assert_ne!(one[3], nested[3]);
    }

    /// A build directory outside the checkout keys as the same operands in
    /// every checkout; what rustc receives keeps the real paths.
    #[test]
    fn operands_under_an_outside_target_key_relative_to_it() {
        let temp = tempfile::tempdir().unwrap();
        let remap = format!("-Zremap-cwd-prefix={VIRTUAL_PREFIX}");
        let keyed = |checkout: &str, build: &str, rlib: &str| {
            let cwd = temp.path().join(checkout);
            let target = temp.path().join(build);
            let deps = target.join("debug").join("deps");
            let elsewhere = temp.path().join("elsewhere").join(rlib);
            let args: Vec<String> = vec![
                "src/lib.rs".into(),
                format!("--out-dir={}", deps.display()),
                "--extern".into(),
                format!("dep={}", deps.join(rlib).display()),
                format!("-Ldependency={}", deps.display()),
                "-L".into(),
                format!("native={}", target.display()),
                "--extern".into(),
                format!("other={}", elsewhere.display()),
                remap.clone(),
            ];
            let source = Some(Path::new("src/lib.rs"));
            let plain = portable_args(&args, source, &cwd, None).unwrap();
            assert_eq!(plain, args, "rustc receives the real operands");
            portable_args(&args, source, &cwd, Some(&target)).unwrap()
        };
        let one = keyed("one", "build-one", "libdep.rlib");

        assert_eq!(
            one[1],
            format!(
                "--out-dir={TARGET_TOKEN}/{}",
                Path::new("debug").join("deps").display()
            )
        );
        assert!(one[3].starts_with("dep=\0kache-target/"), "{}", one[3]);
        assert_eq!(one[6], format!("native={TARGET_TOKEN}/"));
        assert!(!one[8].contains(TARGET_TOKEN), "{}", one[8]);
        let escaped = temp.path().join("build/../lib.rlib");
        assert_eq!(
            relative(
                escaped.to_str().unwrap(),
                &temp.path().join("checkout"),
                Some(&temp.path().join("build"))
            ),
            None
        );
        assert_eq!(one, keyed("two/deeper", "x/build-two", "libdep.rlib"));
        assert_ne!(one, keyed("two", "build-two", "libdep-other.rlib"));
    }

    #[test]
    fn split_remap_flags_and_bare_search_paths_keep_their_meaning() {
        let temp = tempfile::tempdir().unwrap();
        let cwd = temp.path();
        let args = vec![
            "src/lib.rs".into(),
            "-L".into(),
            cwd.display().to_string(),
            "--extern".into(),
            "dep".into(),
            "-Z".into(),
            format!("remap-cwd-prefix={VIRTUAL_PREFIX}"),
            "-Z".into(),
            "incremental-info".into(),
        ];
        let mut expected = args.clone();
        expected[2] = ".".into();
        assert_eq!(
            portable_args(&args, Some(Path::new("src/lib.rs")), cwd, None),
            Some(expected)
        );
    }

    #[test]
    fn portable_identity_changes_with_compiler_flags_and_policy() {
        let temp = tempfile::tempdir().unwrap();
        let (args_a, _) = fixture(&temp.path().join("one"));
        let (mut args_b, _) = fixture(&temp.path().join("two/deeper"));
        let a = portable_args(
            &args_a.all_args,
            args_a.source_file.as_deref(),
            &temp.path().join("one"),
            None,
        )
        .unwrap();
        let b = portable_args(
            &args_b.all_args,
            args_b.source_file.as_deref(),
            &temp.path().join("two/deeper"),
            None,
        )
        .unwrap();
        let key = portable_key(&args_a, &a, b"guard", None, "compiler-v1");
        assert_ne!(
            key,
            portable_key(
                &args_a,
                &a,
                b"guard",
                Some(std::ffi::OsStr::new("1")),
                "compiler-v1"
            )
        );
        assert_ne!(
            key,
            portable_key(&args_a, &a, b"guard", None, "compiler-v2")
        );
        assert_eq!(
            key,
            portable_key(&args_b, &b, b"guard", None, "compiler-v1")
        );
        assert_ne!(
            key,
            portable_key(&args_b, &b, b"other", None, "compiler-v1")
        );
        args_b.rustc = "/different/rustc".into();
        assert_ne!(
            key,
            portable_key(&args_b, &b, b"guard", None, "compiler-v1")
        );
        let mut flags = a.clone();
        flags.push("-Copt-level=2".into());
        assert_ne!(
            key,
            portable_key(&args_a, &flags, b"guard", None, "compiler-v1")
        );
        let mut remap = a.clone();
        *remap.last_mut().unwrap() = "-Zremap-cwd-prefix=/different".into();
        assert_ne!(
            key,
            portable_key(&args_a, &remap, b"guard", None, "compiler-v1")
        );
    }

    #[cfg(unix)]
    #[test]
    fn donor_import_skips_busy_incomplete_and_incompatible_units() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let (_, donor) = fixture(&root.join("donor"));
        let (_, receiver) = fixture(&root.join("receiver"));
        let donor_lease = donor.try_immediate().unwrap();
        let _receiver_lease = receiver.try_immediate().unwrap();
        let graph = donor.rustc_dir.join("crate/s-123-finished");
        fs::create_dir_all(&graph).unwrap();
        fs::write(graph.join("dep-graph.bin"), b"complete").unwrap();
        let key = "a".repeat(64);
        publish(&donor, Some(&key));
        let profile = root.join("donor/target/debug");
        assert!(
            !import(&receiver, &profile, &key, SEED_BUDGET),
            "busy donor must not be copied"
        );
        assert!(donor_lease.finish(CompileOutcome::Success));
        let alias = root.join("donor-profile-alias");
        std::os::unix::fs::symlink(&profile, &alias).unwrap();
        assert!(!import(&receiver, &alias, &key, SEED_BUDGET));
        assert!(empty_directory(&receiver.rustc_dir));
        assert!(!import(&receiver, &profile, &"b".repeat(64), SEED_BUDGET));
        fs::create_dir(donor.rustc_dir.join("s-123-working")).unwrap();
        assert!(!import(&receiver, &profile, &key, SEED_BUDGET));
        assert!(empty_directory(&receiver.rustc_dir));
        fs::remove_dir(donor.rustc_dir.join("s-123-working")).unwrap();
        let mut remaining = 0..1;
        assert!(!import_with_budget(
            &receiver,
            &profile,
            &"d".repeat(64),
            SEED_BUDGET,
            &mut remaining
        ));
        assert!(remaining.is_empty());
        assert!(!import_with_budget(
            &receiver,
            &profile,
            &key,
            SEED_BUDGET,
            &mut remaining
        ));
        let reader = File::open(&donor.lock_path).unwrap();
        reader.try_lock_shared().unwrap();
        assert!(donor.try_immediate().is_none());
        assert!(import(&receiver, &profile, &key, SEED_BUDGET));
        let copied = receiver
            .rustc_dir
            .join("crate/s-123-finished/dep-graph.bin");
        assert_eq!(fs::read(&copied).unwrap(), b"complete");
        fs::write(&copied, b"changed").unwrap();
        assert_eq!(fs::read(graph.join("dep-graph.bin")).unwrap(), b"complete");
    }

    /// A session larger than the configured budget is not imported, and a
    /// budget that covers it is.
    #[cfg(unix)]
    #[test]
    fn donor_import_honours_the_configured_size_budget() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let (_, donor) = fixture(&root.join("donor"));
        let (_, receiver) = fixture(&root.join("receiver"));
        let donor_lease = donor.try_immediate().unwrap();
        let _receiver_lease = receiver.try_immediate().unwrap();
        let graph = donor.rustc_dir.join("crate/s-123-finished");
        fs::create_dir_all(&graph).unwrap();
        fs::write(graph.join("dep-graph.bin"), b"12345678").unwrap();
        let key = "a".repeat(64);
        publish(&donor, Some(&key));
        assert!(donor_lease.finish(CompileOutcome::Success));
        let profile = root.join("donor/target/debug");
        assert!(!import(&receiver, &profile, &key, 7));
        assert!(empty_directory(&receiver.rustc_dir));
        assert!(import(&receiver, &profile, &key, 8));
        assert_eq!(
            fs::read(
                receiver
                    .rustc_dir
                    .join("crate/s-123-finished/dep-graph.bin")
            )
            .unwrap(),
            b"12345678"
        );
    }

    #[test]
    fn old_shared_state_is_neither_reused_nor_imported() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let (args, donor) = fixture(&root.join("donor"));
        let (_, receiver) = fixture(&root.join("receiver"));
        let lease = donor.try_immediate().unwrap();
        let _receiver_lease = receiver.try_immediate().unwrap();
        fs::write(donor.rustc_dir.join("unit.pre-lto.bc"), b"old shared state").unwrap();
        let key = "a".repeat(64);
        publish(&donor, Some(&key));
        assert!(lease.finish(CompileOutcome::Success));

        let profile = root.join("donor/target/debug");
        let current = profile.join("incremental.kache-auto/v2");
        assert_eq!(donor.unit_dir.parent(), Some(current.as_path()));
        let legacy = profile.join("incremental.kache-auto/v1");
        fs::rename(&current, &legacy).unwrap();
        assert!(!import(&receiver, &profile, &key, SEED_BUDGET));
        assert!(empty_directory(&receiver.rustc_dir));

        let fresh = AdaptiveUnit::eligible(&args, b"guard").unwrap();
        let lease = fresh.try_immediate().unwrap();
        assert!(empty_directory(&fresh.rustc_dir));
        fs::write(
            fresh.rustc_dir.join("unit.pre-lto.bc"),
            b"new private state",
        )
        .unwrap();
        assert!(lease.finish(CompileOutcome::Success));
        assert_eq!(
            fs::read(legacy.join(&donor.unit_key).join("rustc/unit.pre-lto.bc")).unwrap(),
            b"old shared state"
        );
    }

    #[cfg(unix)]
    #[test]
    fn donor_import_rejects_linked_or_invalid_metadata_and_abandoned_state() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let (_, donor) = fixture(&root.join("donor"));
        let (_, receiver) = fixture(&root.join("receiver"));
        let lease = donor.try_immediate().unwrap();
        let _receiver_lease = receiver.try_immediate().unwrap();
        fs::write(donor.rustc_dir.join("graph"), b"complete").unwrap();
        let key = "a".repeat(64);
        publish(&donor, Some(&key));
        assert!(lease.finish(CompileOutcome::Success));
        let profile = root.join("donor/target/debug");

        let linked_profile = root.join("linked-profile");
        fs::create_dir(&linked_profile).unwrap();
        std::os::unix::fs::symlink(profile.join(AUTO_ROOT), linked_profile.join(AUTO_ROOT))
            .unwrap();
        assert!(!import(&receiver, &linked_profile, &key, SEED_BUDGET));

        let invalid = donor.unit_dir.with_file_name("not-a-unit-digest");
        fs::rename(&donor.unit_dir, &invalid).unwrap();
        assert!(!import(&receiver, &profile, &key, SEED_BUDGET));
        fs::rename(&invalid, &donor.unit_dir).unwrap();

        let saved_unit = root.join("saved-unit");
        fs::rename(&donor.unit_dir, &saved_unit).unwrap();
        std::os::unix::fs::symlink(&saved_unit, &donor.unit_dir).unwrap();
        assert!(!import(&receiver, &profile, &key, SEED_BUDGET));
        fs::remove_file(&donor.unit_dir).unwrap();
        fs::rename(&saved_unit, &donor.unit_dir).unwrap();

        let marker = donor.unit_dir.join(MARKER);
        let target_name = "x".repeat(64);
        let saved_marker = donor.unit_dir.join(&target_name);
        fs::rename(&marker, &saved_marker).unwrap();
        std::os::unix::fs::symlink(&target_name, &marker).unwrap();
        assert_eq!(fs::symlink_metadata(&marker).unwrap().len(), 64);
        assert!(!import(&receiver, &profile, &key, SEED_BUDGET));
        fs::remove_file(&marker).unwrap();
        fs::rename(&saved_marker, &marker).unwrap();

        let abandoned = donor.try_immediate().unwrap();
        publish(&donor, Some(&key));
        drop(abandoned);
        assert!(!import(&receiver, &profile, &key, SEED_BUDGET));
        crate::atomic::atomic_replace_deferrable(&donor.state_path, b"invalid state", false)
            .unwrap();
        assert!(!import(&receiver, &profile, &key, SEED_BUDGET));
        fs::remove_file(&donor.state_path).unwrap();

        let saved_graph = donor.unit_dir.join("saved-graph");
        fs::rename(&donor.rustc_dir, &saved_graph).unwrap();
        std::os::unix::fs::symlink(&saved_graph, &donor.rustc_dir).unwrap();
        assert!(!import(&receiver, &profile, &key, SEED_BUDGET));
        fs::remove_file(&donor.rustc_dir).unwrap();
        fs::rename(&saved_graph, &donor.rustc_dir).unwrap();

        let broken = donor.rustc_dir.join("broken-session");
        fs::create_dir(&broken).unwrap();
        std::os::unix::fs::symlink(donor.rustc_dir.join("graph"), broken.join("linked-graph"))
            .unwrap();
        assert!(!import(&receiver, &profile, &key, SEED_BUDGET));
        assert!(empty_directory(&receiver.rustc_dir));
        fs::remove_dir_all(&broken).unwrap();

        let saved_file = donor.unit_dir.join("saved-file");
        fs::rename(donor.rustc_dir.join("graph"), &saved_file).unwrap();
        assert!(!import(&receiver, &profile, &key, SEED_BUDGET));
        fs::rename(&saved_file, donor.rustc_dir.join("graph")).unwrap();

        assert!(empty_directory(&receiver.rustc_dir));
        assert!(import(&receiver, &profile, &key, SEED_BUDGET));
        assert_eq!(
            fs::read(receiver.rustc_dir.join("graph")).unwrap(),
            b"complete"
        );
    }

    #[test]
    fn bootstrap_opt_in_never_overrides_an_existing_selection() {
        use std::ffi::OsStr;
        assert!(bootstrap_override_allowed(None, &[]));
        for value in ["", "-1", "0", "other_crate", "1"] {
            assert!(!bootstrap_override_allowed(Some(OsStr::new(value)), &[]));
        }
        for flag in ["remap-cwd-prefix=/src", "incremental-info"] {
            assert!(bootstrap_override_allowed(None, &[flag.into()]));
        }
        for flag in ["allow-features=test", "unstable-options", "future-option"] {
            assert!(!bootstrap_override_allowed(None, &[flag.into()]));
            assert!(!bootstrap_override_allowed(
                None,
                &["incremental-info".into(), flag.into()]
            ));
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_cfg_literal_cannot_authorize_a_mismatched_incremental_lease() {
        let _lock = crate::test_support::process_state_test_lock();
        let temp = tempfile::tempdir().unwrap();
        let _cache = crate::config::tests::set_env_for_test(
            "KACHE_CACHE_DIR",
            Some(temp.path().as_os_str()),
        );
        let (mut args, _) = fixture(temp.path());
        let compiler = temp.path().join("rustc-mock");
        kache_fs::testutil::write_executable(
            &compiler,
            "#!/bin/sh\nprintf 'rustc test compiler\\n'\n",
        );
        args.rustc = compiler;
        args.all_args
            .extend(["--cfg".into(), "mode=\"incremental=literal\"".into()]);
        let unit = AdaptiveUnit::eligible(&args, b"guard").unwrap();
        let mut lease = unit.try_immediate().unwrap();
        args.all_args.push("-Copt-level=2".into());
        let profile = temp.path().join("target/debug");
        let rewritten = lease.worktree_compiler_args(&args, Some(&profile), true, SEED_BUDGET);
        assert_eq!(rewritten, strip_incremental(&args.all_args));
        assert!(lease.worktree_seed_key.is_none());
        assert!(!lease.worktree_bootstrap());
    }

    #[cfg(unix)]
    #[test]
    fn inner_wrappers_decline_but_adaptive_leases_prepare_portable_state() {
        let _lock = crate::test_support::process_state_test_lock();
        let temp = tempfile::tempdir().unwrap();
        let _cache = crate::config::tests::set_env_for_test(
            "KACHE_CACHE_DIR",
            Some(temp.path().as_os_str()),
        );
        let compiler = temp.path().join("rustc-mock");
        kache_fs::testutil::write_executable(
            &compiler,
            "#!/bin/sh\nprintf 'rustc test compiler\\n'\n",
        );
        for (index, kind) in [LeaseKind::Immediate, LeaseKind::Active, LeaseKind::Seed]
            .into_iter()
            .enumerate()
        {
            let (mut args, _) = fixture(&temp.path().join(index.to_string()));
            args.rustc = compiler.clone();
            if kind == LeaseKind::Immediate {
                args.inner_rustc = Some(compiler.clone());
            }
            let unit = AdaptiveUnit::eligible(&args, b"guard").unwrap();
            let mut lease = unit.try_immediate().unwrap();
            lease.kind = kind;
            let isolated = lease.compiler_args(&args);
            let portable = lease.worktree_compiler_args(&args, None, true, SEED_BUDGET);
            if kind == LeaseKind::Immediate {
                assert_eq!(portable, isolated);
                assert!(!lease.worktree_portable());
            } else {
                assert_eq!(portable, isolated);
                assert!(lease.worktree_portable());
            }
            assert!(!lease.worktree_bootstrap());
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_clippy_chain_prepares_portable_state_keyed_by_its_configuration() {
        let _lock = crate::test_support::process_state_test_lock();
        let temp = tempfile::tempdir().unwrap();
        let _cache = crate::config::tests::set_env_for_test(
            "KACHE_CACHE_DIR",
            Some(temp.path().as_os_str()),
        );
        let conf = temp.path().join("conf");
        fs::create_dir(&conf).unwrap();
        let _conf =
            crate::config::tests::set_env_for_test("CLIPPY_CONF_DIR", Some(conf.as_os_str()));
        let rustc = temp.path().join("rustc-mock");
        let driver = temp.path().join("clippy-driver");
        for (path, version) in [(&rustc, "rustc test compiler"), (&driver, "clippy 0.1.98")] {
            kache_fs::testutil::write_executable(
                path,
                format!("#!/bin/sh\nprintf '{version}\\n'\n"),
            );
        }
        let key = |checkout: &str, config: &str| {
            fs::write(conf.join("clippy.toml"), config).unwrap();
            let (mut args, _) = fixture(&temp.path().join(checkout));
            args.rustc = driver.clone();
            args.inner_rustc = Some(rustc.clone());
            let unit = AdaptiveUnit::eligible(&args, b"guard").unwrap();
            let mut lease = unit.try_immediate().unwrap();
            let _ = lease.worktree_compiler_args(&args, None, true, SEED_BUDGET);
            lease.worktree_seed_key.clone().expect("a portable lease")
        };
        let plain = key("one", "");
        assert_eq!(plain, key("two", ""), "another checkout, same lints");
        assert_ne!(plain, key("three", "too-many-arguments-threshold = 3\n"));
    }

    #[cfg(unix)]
    #[test]
    fn a_compile_that_keeps_real_paths_gets_no_cwd_remap_of_its_own() {
        let _lock = crate::test_support::process_state_test_lock();
        let temp = tempfile::tempdir().unwrap();
        let _cache = crate::config::tests::set_env_for_test(
            "KACHE_CACHE_DIR",
            Some(temp.path().as_os_str()),
        );
        let compiler = temp.path().join("rustc-mock");
        kache_fs::testutil::write_executable(
            &compiler,
            "#!/bin/sh\nprintf 'rustc test compiler\\n'\n",
        );
        let remap = format!("-Zremap-cwd-prefix={VIRTUAL_PREFIX}");
        for (index, (coverage, own_remap, private)) in [
            (false, false, true),
            (true, false, false),
            (true, true, true),
        ]
        .into_iter()
        .enumerate()
        {
            let (fixture, _) = fixture(&temp.path().join(index.to_string()));
            let mut argv = fixture.all_args.clone();
            argv.insert(0, compiler.display().to_string());
            if !own_remap {
                argv.retain(|arg| arg != &remap);
            }
            if coverage {
                argv.push("-Cinstrument-coverage".into());
            }
            let args = RustcArgs::parse(&argv).unwrap();
            let unit = AdaptiveUnit::eligible(&args, b"guard").unwrap();
            let mut lease = unit.try_immediate().unwrap();
            lease.kind = LeaseKind::Active;
            let isolated = lease.compiler_args(&args);
            let prepared = lease.worktree_compiler_args(&args, None, true, SEED_BUDGET);
            let case = format!("coverage {coverage}, own remap {own_remap}");
            assert_eq!(lease.worktree_portable(), private, "{case}");
            assert_eq!(prepared.contains(&remap), private, "{case}");
            assert_eq!(prepared == isolated, own_remap || !private, "{case}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_unit_that_reads_outside_its_checkout_is_not_portable() {
        let _lock = crate::test_support::process_state_test_lock();
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let _cache =
            crate::config::tests::set_env_for_test("KACHE_CACHE_DIR", Some(root.as_os_str()));
        let compiler = root.join("rustc-mock");
        kache_fs::testutil::write_executable(
            &compiler,
            "#!/bin/sh\nprintf 'rustc test compiler\\n'\n",
        );
        let (mut args, _) = fixture(&root.join("checkout"));
        args.rustc = compiler;
        let unit = AdaptiveUnit::eligible(&args, b"guard").unwrap();
        let mut lease = unit.try_immediate().unwrap();
        lease.kind = LeaseKind::Seed;
        let isolated = lease.compiler_args(&args);
        let rule = "--remap-path-prefix=/home/u/.cargo=/kache/.cargo".to_string();

        lease.map_paths(vec![rule.clone()], true);
        assert_eq!(
            lease.worktree_compiler_args(&args, None, true, u64::MAX),
            isolated
        );
        assert!(!lease.worktree_portable());

        lease.map_paths(vec![rule.clone()], false);
        assert!(
            lease
                .worktree_compiler_args(&args, None, true, u64::MAX)
                .contains(&rule)
        );
        let key = lease.worktree_seed_key.clone().unwrap();
        // State made under other rules is not a donor.
        lease.map_paths(Vec::new(), false);
        lease.worktree_compiler_args(&args, None, true, u64::MAX);
        assert_ne!(lease.worktree_seed_key, Some(key));
    }

    #[cfg(unix)]
    #[test]
    fn a_lease_names_the_checkout_it_imported_state_from() {
        let _lock = crate::test_support::process_state_test_lock();
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let _cache =
            crate::config::tests::set_env_for_test("KACHE_CACHE_DIR", Some(root.as_os_str()));
        let compiler = root.join("rustc-mock");
        kache_fs::testutil::write_executable(
            &compiler,
            "#!/bin/sh\nprintf 'rustc test compiler\\n'\n",
        );
        let (mut args, _) = fixture(&root.join("receiver"));
        args.rustc = compiler.clone();
        let receiver = AdaptiveUnit::eligible(&args, b"guard").unwrap();
        let mut lease = receiver.try_immediate().unwrap();
        lease.kind = LeaseKind::Seed;
        lease.worktree_compiler_args_from(&args, &[], true, SEED_BUDGET);
        let key = lease
            .worktree_seed_key
            .clone()
            .expect("a portable invocation");
        assert_eq!(lease.worktree_seed_donor(), None);

        let (mut donor_args, _) = fixture(&root.join("donor"));
        donor_args.rustc = compiler;
        let donor = AdaptiveUnit::eligible(&donor_args, b"guard").unwrap();
        let donor_lease = donor.try_immediate().unwrap();
        fs::write(donor.rustc_dir.join("graph"), b"complete").unwrap();
        publish(&donor, Some(&key));
        assert!(donor_lease.finish(CompileOutcome::Success));
        let profile = root.join("donor/target/debug");
        let missing = root.join("gone/target/debug");
        lease.worktree_compiler_args_from(&args, &[missing, profile.clone()], true, SEED_BUDGET);
        assert_eq!(lease.worktree_seed_donor(), Some(profile.as_path()));

        // Preparing the lease again imports nothing and keeps its donor.
        lease.worktree_compiler_args_from(&args, &[], true, SEED_BUDGET);
        assert_eq!(lease.worktree_seed_donor(), Some(profile.as_path()));
    }

    /// A receiver whose checkouts hold no seed imports the one the cache
    /// directory keeps, and only when its lease reads the store.
    #[cfg(unix)]
    #[test]
    fn a_receiver_with_no_checkout_donor_imports_the_cache_directory_seed() {
        let _lock = crate::test_support::process_state_test_lock();
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let _cache =
            crate::config::tests::set_env_for_test("KACHE_CACHE_DIR", Some(root.as_os_str()));
        let compiler = root.join("rustc-mock");
        kache_fs::testutil::write_executable(
            &compiler,
            "#!/bin/sh\nprintf 'rustc test compiler\\n'\n",
        );
        fs::create_dir(root.join("cache")).unwrap();
        let store = crate::incremental_policy::seed_store_profile(&root.join("cache")).unwrap();

        let (mut args, _) = fixture(&root.join("receiver"));
        args.rustc = compiler.clone();
        let receiver = AdaptiveUnit::eligible(&args, b"guard").unwrap();
        let mut lease = receiver.try_immediate().unwrap();
        lease.kind = LeaseKind::Seed;
        lease.keep_seed_in(store.clone(), SEED_BUDGET, true);
        lease.worktree_compiler_args_from(&args, &[], true, SEED_BUDGET);
        let key = lease
            .worktree_seed_key
            .clone()
            .expect("a portable invocation");
        assert_eq!(lease.worktree_seed_donor(), None, "an empty store");

        // Another checkout keeps its session in the store, at the minimum size.
        let (_, donor) = fixture(&root.join("donor"));
        let mut donor_lease = donor.try_immediate().unwrap();
        donor_lease.keep_seed_in(store.clone(), SEED_BUDGET, false);
        donor_lease.worktree_seed_key = Some(key);
        let session = donor.rustc_dir.join("crate/s-123-finished");
        fs::create_dir_all(&session).unwrap();
        fs::write(session.join("dep-graph.bin"), vec![7; 32 << 20]).unwrap();
        assert!(donor_lease.finish(CompileOutcome::Success));

        let missing = root.join("gone/target/debug");
        lease.keep_seed_in(store.clone(), SEED_BUDGET, false);
        lease.worktree_compiler_args_from(&args, std::slice::from_ref(&missing), true, SEED_BUDGET);
        assert_eq!(lease.worktree_seed_donor(), None, "the store is not read");

        lease.keep_seed_in(store.clone(), SEED_BUDGET, true);
        lease.worktree_compiler_args_from(&args, &[missing], true, SEED_BUDGET);
        assert_eq!(lease.worktree_seed_donor(), Some(store.as_path()));
        let imported = fs::read(
            receiver
                .rustc_dir
                .join("crate/s-123-finished/dep-graph.bin"),
        );
        assert_eq!(imported.unwrap().len(), 32 << 20);
    }

    #[test]
    fn bootstrap_observation_disables_portable_state_for_later_attempts() {
        let temp = tempfile::tempdir().unwrap();
        let (args, unit) = fixture(temp.path());
        let mut lease = unit.try_immediate().unwrap();
        fs::write(unit.rustc_dir.join("graph.bin"), b"override").unwrap();
        lease.worktree_bootstrap = true;
        lease.worktree_seed_key = Some("a".repeat(64));
        assert!(lease.decline_worktree_bootstrap());
        assert!(empty_directory(&unit.rustc_dir));
        assert!(!lease.worktree_bootstrap());
        assert!(!lease.worktree_portable());
        assert!(!lease.needs_worktree_donor());
        let isolated = lease.compiler_args(&args);
        assert_eq!(
            lease.worktree_compiler_args(&args, None, true, SEED_BUDGET),
            isolated
        );
        assert!(lease.bootstrap_env_marker().is_file());
    }

    #[test]
    fn copy_tree_accepts_eight_directory_levels_and_rejects_a_ninth() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        let dest = temp.path().join("dest");
        let mut leaf = source.clone();
        let mut copied = dest.clone();
        for _ in 0..8 {
            leaf.push("level");
            copied.push("level");
        }
        fs::create_dir_all(&leaf).unwrap();
        fs::create_dir(&dest).unwrap();
        fs::write(leaf.join("graph"), b"complete").unwrap();
        let mut budget = CopyBudget { files: 9, bytes: 8 };
        copy_tree(&source, &dest, &mut budget, 0).unwrap();
        assert_eq!(fs::read(copied.join("graph")).unwrap(), b"complete");
        assert_eq!(budget.files, 0);
        assert_eq!(budget.bytes, 0);

        fs::create_dir(leaf.join("ninth")).unwrap();
        let refused = temp.path().join("refused");
        fs::create_dir(&refused).unwrap();
        let mut budget = CopyBudget {
            files: 32,
            bytes: 32,
        };
        assert!(copy_tree(&source, &refused, &mut budget, 0).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn seed_files_never_share_writable_state_with_the_donor() {
        use std::os::unix::fs::MetadataExt;

        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        let dest = temp.path().join("dest");
        fs::create_dir(&dest).unwrap();
        let cases = [
            "crate/s-123-456-abcdef/dep-graph.bin",
            "crate/s-123-456-abcdef/unit.o",
            "crate/s-123-456-abcdef/unit.obj",
            "crate/s-123-456-abcdef/unit.bc",
            "crate/s-123-456-abcdef/session.lock",
            "crate/s-123-456-abcdef/unknown.txt",
            "s-123-456-abcdef/dep-graph.bin",
            "crate/s-123-finished/dep-graph.bin",
            "crate/unknown/dep-graph.bin",
            "crate/s-123-456-bad_name/dep-graph.bin",
            "crate/s--456-abcdef/dep-graph.bin",
        ];
        let modified = filetime::FileTime::from_unix_time(100, 123_456_789);
        for name in cases {
            let input = source.join(name);
            fs::create_dir_all(input.parent().unwrap()).unwrap();
            fs::write(&input, b"original").unwrap();
            filetime::set_file_mtime(&input, modified).unwrap();
        }
        let mut budget = CopyBudget {
            files: 128,
            bytes: 4096,
        };
        copy_tree(&source, &dest, &mut budget, 0).unwrap();
        for name in cases {
            let input = source.join(name);
            let output = dest.join(name);
            assert_eq!(fs::read(&output).unwrap(), b"original");
            assert_ne!(
                fs::metadata(&input).unwrap().ino(),
                fs::metadata(&output).unwrap().ino(),
                "{name}"
            );
            assert_eq!(
                filetime::FileTime::from_last_modification_time(&fs::metadata(&output).unwrap()),
                filetime::FileTime::from_last_modification_time(&fs::metadata(&input).unwrap()),
                "{name}"
            );
            fs::write(&output, b"receiver").unwrap();
            assert_eq!(fs::read(&input).unwrap(), b"original", "{name}");
        }
        assert!(!finalized_session(Path::new("s-123-456-working"), 2));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn seed_copy_fallback_keeps_the_donor_private() {
        use std::os::unix::fs::MetadataExt;

        let temp = tempfile::tempdir().unwrap();
        let Ok(other) = tempfile::tempdir_in("/dev/shm") else {
            return;
        };
        if fs::metadata(temp.path()).unwrap().dev() == fs::metadata(other.path()).unwrap().dev() {
            return;
        }
        let source = temp.path().join("s-123-456-abcdef");
        fs::create_dir(&source).unwrap();
        fs::write(source.join("dep-graph.bin"), b"original").unwrap();
        let mut budget = CopyBudget { files: 1, bytes: 8 };
        copy_tree(&source, other.path(), &mut budget, 2).unwrap();
        fs::write(other.path().join("dep-graph.bin"), b"receiver").unwrap();
        assert_eq!(fs::read(source.join("dep-graph.bin")).unwrap(), b"original");
    }

    #[cfg(unix)]
    #[test]
    fn private_seed_copies_preserve_read_only_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        let dest = temp.path().join("receiver");
        fs::create_dir(&source).unwrap();
        fs::create_dir(&dest).unwrap();
        let input = source.join("session.lock");
        fs::write(&input, b"private").unwrap();
        fs::set_permissions(&input, fs::Permissions::from_mode(0o400)).unwrap();
        let mut budget = CopyBudget { files: 1, bytes: 7 };
        copy_tree(&source, &dest, &mut budget, 0).unwrap();
        let output = dest.join("session.lock");
        assert_eq!(fs::read(&output).unwrap(), b"private");
        assert_eq!(
            fs::metadata(output).unwrap().permissions().mode() & 0o777,
            0o400
        );
    }

    #[test]
    fn an_existing_stage_file_cannot_overwrite_a_linked_donor() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("s-123-456-abcdef");
        let dest = temp.path().join("receiver");
        fs::create_dir(&source).unwrap();
        fs::create_dir(&dest).unwrap();
        fs::write(source.join("dep-graph.bin"), b"receiver").unwrap();
        let donor = temp.path().join("donor.bin");
        fs::write(&donor, b"original").unwrap();
        fs::hard_link(&donor, dest.join("dep-graph.bin")).unwrap();
        let mut budget = CopyBudget { files: 1, bytes: 8 };
        assert_eq!(
            copy_tree(&source, &dest, &mut budget, 2)
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(donor).unwrap(), b"original");
    }

    #[cfg(unix)]
    #[test]
    fn symlink_and_copy_budget_fail_without_installing_partial_state() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        let dest = temp.path().join("dest");
        fs::create_dir(&source).unwrap();
        fs::create_dir(&dest).unwrap();
        fs::write(source.join("graph"), b"1234").unwrap();
        let mut budget = CopyBudget { files: 5, bytes: 3 };
        assert!(copy_tree(&source, &dest, &mut budget, 0).is_err());
        assert!(empty_directory(&dest));
        fs::remove_file(source.join("graph")).unwrap();
        std::os::unix::fs::symlink(temp.path(), source.join("link")).unwrap();
        let mut budget = CopyBudget {
            files: 5,
            bytes: 100,
        };
        assert!(copy_tree(&source, &dest, &mut budget, 0).is_err());
        assert!(empty_directory(&dest));
    }

    #[test]
    fn ordinary_or_failed_compile_cannot_leave_a_donor_marker() {
        let temp = tempfile::tempdir().unwrap();
        let (args, unit) = fixture(temp.path());
        let lease = unit.try_immediate().unwrap();
        publish(&unit, Some(&"a".repeat(64)));
        lease.compiler_args(&args);
        assert!(!unit.unit_dir.join(MARKER).exists());
        fs::write(unit.rustc_dir.join("graph"), b"graph").unwrap();
        assert!(lease.finish(CompileOutcome::Success));
        assert!(!unit.unit_dir.join(MARKER).exists());
        let mut lease = unit.try_immediate().unwrap();
        lease.worktree_seed_key = Some("b".repeat(64));
        assert!(lease.finish(CompileOutcome::CompileError));
        assert!(!unit.unit_dir.join(MARKER).exists());
        let mut lease = unit.try_immediate().unwrap();
        lease.worktree_seed_key = Some("c".repeat(64));
        assert!(lease.finish(CompileOutcome::Success));
        assert_eq!(
            fs::read_to_string(unit.unit_dir.join(MARKER)).unwrap(),
            "c".repeat(64)
        );
        assert!(unit.reset());
        assert!(!unit.unit_dir.join(MARKER).exists());
    }
}
