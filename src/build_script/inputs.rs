//! The state of a declared build-script input: a file's content, a
//! directory's listing, a symlink's target and referent, or its absence.
//! Run-cache keys also include modification times; compiler keys do not.
//! Large directories are digested once per stamp of their entries' metadata.
//!
//! The run cache walks a tree leaving out only the paths it names, and
//! fails on anything it cannot read. The rustc key's walks (see
//! [`crate::build_script_inputs`]) also leave out VCS metadata and Cargo's
//! own directories, digest what rustc could not read either instead of
//! failing, and keep their memo apart.

use super::{Environment, fold};
use crate::tree_stamp::{
    StampRules, Stamper, TreeStamp, WalkOutcome, memoised_digest, record_digest, unsearchable,
};
use anyhow::Result;
use std::cell::RefCell;
use std::path::{Path, PathBuf};

/// Names left out of a tree by a walk with [`Walk::skip_metadata`], whether
/// a directory or a file (`.git` is a file in a worktree).
pub(super) const VCS_METADATA: [&str; 4] = [".git", ".hg", ".jj", ".svn"];

/// A digest ran out of budget.
#[derive(Debug)]
pub(crate) struct TooManyInputs;

impl std::fmt::Display for TooManyInputs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("declared build-script inputs are too many to digest")
    }
}

impl std::error::Error for TooManyInputs {}

/// The script watches a path Cargo cannot stat, so Cargo reruns it on every
/// build and no recorded run may stand in for one.
#[derive(Debug)]
pub(crate) struct RerunsEveryBuild(pub(super) PathBuf);

impl std::fmt::Display for RerunsEveryBuild {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Cargo reruns this script on every build: it watches {}, which cannot be read",
            self.0.display()
        )
    }
}

impl std::error::Error for RerunsEveryBuild {}

/// Metadata included in a run key. Cargo's implicit package input is a file
/// list, so creating an excluded build directory must not change its key.
#[derive(Clone, Copy, Default)]
pub(crate) enum InputTimes {
    #[default]
    ContentOnly,
    Files,
    FilesAndDirectories,
}

/// How a digest walks a tree: what it leaves out, what it makes of an entry
/// it cannot digest, and where it memoises. The default keys contents only.
#[derive(Clone, Copy, Default)]
pub(crate) struct Walk<'a> {
    /// Build-script runs can observe modification times. Rust compilation
    /// inputs keep their content-only policy.
    pub(crate) input_times: InputTimes,
    /// A declared Cargo source tree omits its own directory times. A link
    /// may leave that tree, so its referent keeps full timestamp tracking.
    pub(crate) strict_symlink_times: bool,
    /// Paths left out wherever they appear.
    pub(crate) excluded: &'a [PathBuf],
    /// Also leave out VCS metadata and directories holding Cargo's
    /// `CACHEDIR.TAG`.
    pub(crate) skip_metadata: bool,
    /// Also leave out `*.rs` files, and sub-packages: directories below the
    /// walked one that hold a `Cargo.toml`.
    pub(crate) skip_rust_and_packages: bool,
    /// Digest a socket, FIFO or device as `other` instead of failing.
    pub(crate) other_entries: bool,
    /// Digest what rustc, running as the same user, cannot reach either,
    /// instead of failing: a path through a file as `missing`, an entry the
    /// user may not search as `unreadable`, and a symlink to a directory the
    /// walk is inside as a `cycle`. Cargo's own walks recover the same way.
    pub(crate) unreachable_entries: bool,
    /// Fail when a tree's stamp walk runs past the budget, before hashing
    /// any of it.
    pub(crate) stop_when_too_large: bool,
    /// Memoise tree digests in this cache directory, named apart from the
    /// run cache's by this namespace.
    pub(crate) memo: Option<(&'a Path, &'a str)>,
    /// Receives the path and stamp of the tree at the top of the walk.
    pub(crate) stamps: Option<&'a RefCell<Vec<(PathBuf, String)>>>,
    /// Names the absolute target of a symlink. Without it the digest holds
    /// the target as written, which can name the checkout.
    pub(crate) link_target: Option<&'a LinkTarget<'a>>,
}

type LinkTarget<'a> = dyn Fn(&Path) -> Result<Vec<u8>> + 'a;

impl Walk<'_> {
    /// Whether the walk leaves out `child`, the path of `entry`.
    fn skips(&self, child: &Path, entry: &std::fs::DirEntry) -> bool {
        self.excluded
            .iter()
            .any(|excluded| excluded.as_path() == child)
            || self.skip_metadata && is_metadata(child, entry)
            || self.skip_rust_and_packages && is_rust_or_package(child, entry)
    }
}

/// VCS metadata, or a directory Cargo tagged as its own.
fn is_metadata(child: &Path, entry: &std::fs::DirEntry) -> bool {
    entry
        .file_name()
        .to_str()
        .is_some_and(|name| VCS_METADATA.contains(&name))
        || is_dir(entry) && crate::tree_stamp::is_cargo_build_tag(&child.join("CACHEDIR.TAG"))
}

/// A Rust source, or a directory holding another package.
fn is_rust_or_package(child: &Path, entry: &std::fs::DirEntry) -> bool {
    if is_dir(entry) {
        child.join("Cargo.toml").exists()
    } else {
        entry.file_name().as_encoded_bytes().ends_with(b".rs")
    }
}

/// Whether `entry` is a directory itself, not a link to one.
fn is_dir(entry: &std::fs::DirEntry) -> bool {
    entry.file_type().is_ok_and(|kind| kind.is_dir())
}

/// Content-only input state, including normalized dependency text.
#[cfg(test)]
pub(super) fn input_state(
    path: &Path,
    excluded: &[PathBuf],
    file_hasher: &crate::cache_key::FileHasher<'_>,
    budget: &mut usize,
    symlink_depth: usize,
) -> Result<String> {
    input_state_as(path, excluded, file_hasher, budget, symlink_depth, None)
}

/// Read dependency text with the environment's roots as placeholders, so
/// pkg-config files naming OUT_DIR can match in another target directory.
pub(super) fn input_state_as(
    path: &Path,
    excluded: &[PathBuf],
    file_hasher: &crate::cache_key::FileHasher<'_>,
    budget: &mut usize,
    symlink_depth: usize,
    text: Option<&Environment>,
) -> Result<String> {
    let walk = Walk {
        excluded,
        ..Walk::default()
    };
    input_state_with_walk(path, &walk, file_hasher, budget, symlink_depth, text)
}

/// The modification times a run key leaves out, as configured.
#[derive(Clone, Copy)]
pub(super) struct OmittedTimes {
    /// Directory times in Cargo's source caches.
    pub(super) cargo_source_dirs: bool,
    /// Every time in the checkout that builds the package.
    pub(super) checkout: bool,
}

impl OmittedTimes {
    pub(super) fn from_config(config: &crate::config::Config) -> Self {
        Self {
            cargo_source_dirs: config.build_script_omit_cargo_source_dir_mtime,
            checkout: config.build_script_omit_checkout_mtime,
        }
    }

    /// The times kept for an input that resolves to `path`.
    fn at(self, path: &Path, environment: &Environment) -> RunTimes {
        if self.checkout && environment.in_checkout(path) {
            RunTimes::ContentOnly
        } else if self.cargo_source_dirs && environment.in_cargo_source_cache(path) {
            RunTimes::NoCargoSourceDirs
        } else {
            RunTimes::Declared
        }
    }
}

/// The times a run key keeps for one input.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RunTimes {
    /// File and directory times; file times only for the implicit package.
    Declared,
    /// File times only; symlink referents keep directory times.
    NoCargoSourceDirs,
    /// None. The state is marked so it never equals a timed one.
    ContentOnly,
}

/// [`run_input_state`] of an input a prediction declares. One in a Git
/// directory is read where Git keeps it, and also keyed with the commit HEAD
/// names (see [`super::git`]).
pub(super) fn declared_input_state(
    path: &Path,
    excluded: &[PathBuf],
    file_hasher: &crate::cache_key::FileHasher<'_>,
    budget: &mut usize,
    default_package: bool,
    environment: &Environment,
    omitted: OmittedTimes,
) -> Result<String> {
    let git = if default_package {
        None
    } else {
        super::git::resolve(path)?
    };
    let Some(git) = git else {
        // Cargo follows links and counts any failure as missing.
        if std::fs::metadata(path).is_err() && !environment.cargo_never_checks(path) {
            return Err(RerunsEveryBuild(path.to_path_buf()).into());
        }
        return run_input_state(
            path,
            excluded,
            file_hasher,
            budget,
            0,
            default_package,
            omitted.at(path, environment),
        );
    };
    let state = run_input_state(
        &git.path,
        excluded,
        file_hasher,
        budget,
        0,
        false,
        omitted.at(&git.path, environment),
    )?;
    // What the script sees at the declared path itself: `.git` turning from
    // a directory into a file changes what reading `.git/HEAD` returns.
    let declared = path_kind(path);
    Ok(format!("{state}\ngit:{}\ndeclared:{declared}", git.head))
}

/// What `path` itself is, without following a final symlink.
fn path_kind(path: &Path) -> &'static str {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => "dir",
        Ok(metadata) if metadata.is_file() => "file",
        Ok(_) => "other",
        Err(_) => "unreadable",
    }
}

/// The files whose writes during a run would change a declared input's
/// state: the path itself, or for one in a Git directory, where Git keeps it
/// and the files HEAD resolves through.
pub(super) fn declared_input_files(path: &Path, default_package: bool) -> Result<Vec<PathBuf>> {
    let git = if default_package {
        None
    } else {
        super::git::resolve(path)?
    };
    Ok(match git {
        Some(git) => {
            let mut files = git.read;
            files.push(git.path);
            files
        }
        None => vec![path.to_path_buf()],
    })
}

/// Declared inputs also carry observable modification times. The implicit
/// package dependency follows Cargo's file list and omits directory times.
/// The source-cache policy, on by default, omits directory times too: Cargo
/// stamps unpacked directories with the time of the unpack. Files and their
/// times remain keyed, and symlink referents retain directory times. The
/// opt-in checkout policy keeps no times at all.
pub(super) fn run_input_state(
    path: &Path,
    excluded: &[PathBuf],
    file_hasher: &crate::cache_key::FileHasher<'_>,
    budget: &mut usize,
    symlink_depth: usize,
    default_package: bool,
    times: RunTimes,
) -> Result<String> {
    let walk = Walk {
        excluded,
        input_times: match times {
            RunTimes::ContentOnly => InputTimes::ContentOnly,
            RunTimes::NoCargoSourceDirs => InputTimes::Files,
            RunTimes::Declared if default_package => InputTimes::Files,
            RunTimes::Declared => InputTimes::FilesAndDirectories,
        },
        strict_symlink_times: times == RunTimes::NoCargoSourceDirs,
        ..Walk::default()
    };
    let state = input_state_with_walk(path, &walk, file_hasher, budget, symlink_depth, None)?;
    Ok(match times {
        RunTimes::ContentOnly => format!("content-only:{state}"),
        _ => state,
    })
}

fn input_state_with_walk(
    path: &Path,
    walk: &Walk<'_>,
    file_hasher: &crate::cache_key::FileHasher<'_>,
    budget: &mut usize,
    symlink_depth: usize,
    text: Option<&Environment>,
) -> Result<String> {
    walked_state(
        path,
        walk,
        file_hasher,
        budget,
        symlink_depth,
        text,
        &mut Within::default(),
    )
}

/// Digest a declared input under `walk`, starting at its root.
pub(crate) fn state_in(
    path: &Path,
    walk: &Walk<'_>,
    file_hasher: &crate::cache_key::FileHasher<'_>,
    budget: &mut usize,
) -> Result<String> {
    let within = &mut Within::default();
    walked_state(path, walk, file_hasher, budget, 0, None, within)
}

/// The directories a walk is inside, outermost first, to tell a symlink that
/// leads back into one of them. Their real paths are looked up only when a
/// symlink needs them.
#[derive(Default)]
struct Within(Vec<(PathBuf, std::cell::OnceCell<Option<PathBuf>>)>);

impl Within {
    /// Whether `referent` is a directory the walk is inside, so following a
    /// symlink to it would walk the same tree again without end.
    fn holds(&self, referent: &Path) -> bool {
        let Ok(referent) = std::fs::canonicalize(referent) else {
            return false;
        };
        self.0.iter().any(|(dir, real)| {
            real.get_or_init(|| std::fs::canonicalize(dir).ok())
                .as_ref()
                == Some(&referent)
        })
    }
}

/// Whether hashing a file failed because the user may not read it.
fn read_denied(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|error| error.kind() == std::io::ErrorKind::PermissionDenied)
    })
}

/// Input state under `walk`. Each entry costs one from `budget`.
fn walked_state(
    path: &Path,
    walk: &Walk<'_>,
    file_hasher: &crate::cache_key::FileHasher<'_>,
    budget: &mut usize,
    symlink_depth: usize,
    text: Option<&Environment>,
    within: &mut Within,
) -> Result<String> {
    anyhow::ensure!(*budget > 0, TooManyInputs);
    *budget -= 1;
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok("missing".to_string());
        }
        // Cargo counts any path it cannot stat as missing. A component that
        // is a file (`.git` in a worktree) means there is nothing there; a
        // directory on the way the user may not search hides what is.
        Err(error)
            if walk.unreachable_entries && error.kind() == std::io::ErrorKind::NotADirectory =>
        {
            return Ok("missing".to_string());
        }
        Err(error)
            if walk.unreachable_entries && error.kind() == std::io::ErrorKind::PermissionDenied =>
        {
            return Ok("unreadable".to_string());
        }
        Err(error) => return Err(error.into()),
    };
    if metadata.file_type().is_symlink() {
        anyhow::ensure!(
            symlink_depth < 64,
            "declared build-script input is a symlink cycle"
        );
        let target = std::fs::read_link(path)?;
        let resolved = if target.is_absolute() {
            target.clone()
        } else {
            path.parent().unwrap_or(Path::new("")).join(&target)
        };
        let followed = Walk {
            input_times: if walk.strict_symlink_times {
                InputTimes::FilesAndDirectories
            } else {
                walk.input_times
            },
            ..*walk
        };
        let referent = if walk.unreachable_entries && within.holds(&resolved) {
            "cycle".to_string()
        } else {
            walked_state(
                &resolved,
                &followed,
                file_hasher,
                budget,
                symlink_depth + 1,
                text,
                within,
            )?
        };
        let link = match walk.link_target {
            Some(name) if target.is_absolute() => {
                format!("named-symlink:{}", blake3::hash(&name(&target)?).to_hex())
            }
            _ => format!("symlink:{}", target.to_string_lossy()),
        };
        return with_input_mtime(path, &metadata, walk, format!("{link}:{referent}"));
    }
    if metadata.is_file() {
        if let Some(environment) = text
            && let Some(normalized) = read_text(path)?
                .as_deref()
                .and_then(|contents| environment.rewrite_text(contents))
        {
            return with_input_mtime(
                path,
                &metadata,
                walk,
                format!("text:{}", blake3::hash(&normalized).to_hex()),
            );
        }
        return match file_hasher.hash(path) {
            Ok(hash) => with_input_mtime(path, &metadata, walk, format!("file:{hash}")),
            Err(error) if walk.unreachable_entries && read_denied(&error) => {
                Ok("unreadable".to_string())
            }
            Err(error) => Err(error),
        };
    }
    if metadata.is_dir() {
        // A declared directory (a vendored C library, the package itself) can
        // hold thousands of files; hashing each through the per-file memo
        // costs a database read per file. One stat walk yields a stamp of
        // every entry's identity, size and times, and the digest of a tree
        // whose stamp is unchanged is the memoised one.
        let started = std::time::SystemTime::now();
        let stamp_budget = *budget;
        let stamp = if symlink_depth == 0 {
            match tree_stamp_in(path, walk, stamp_budget) {
                Err(Unstamped::TooLarge) if walk.stop_when_too_large => {
                    return Err(TooManyInputs.into());
                }
                stamp => stamp.ok(),
            }
        } else {
            None
        };
        if let (Some(stamp), Some(stamps)) = (&stamp, walk.stamps) {
            stamps
                .borrow_mut()
                .push((path.to_path_buf(), stamp.digest.clone()));
        }
        if let Some(stamp) = &stamp
            && let Some(digest) = tree_digest_memo_in(path, walk, text, &stamp.digest)
        {
            return with_input_mtime(path, &metadata, walk, digest);
        }
        // Only the top of the walk reports its stamp.
        let below = Walk {
            stamps: None,
            ..*walk
        };
        let digest = hash_directory(
            path,
            &below,
            file_hasher,
            budget,
            symlink_depth,
            text,
            within,
        )?;
        // Filesystem timestamps are coarse (a kernel tick on Linux), so a
        // same-size rewrite within the tick of the last write would keep the
        // stamp. A tree touched in the last seconds is hashed again next time
        // rather than memoised; the following run finds it settled.
        if let Some(stamp) = &stamp
            && memoisable(path, walk, stamp, stamp_budget, started)
        {
            record_tree_digest_memo(path, walk, text, &stamp.digest, &digest);
        }
        return with_input_mtime(path, &metadata, walk, digest);
    }
    if walk.other_entries {
        return Ok("other".to_string());
    }
    anyhow::bail!(
        "declared build-script input is neither a file nor a directory: {}",
        path.display()
    )
}

/// Keep distinct results for equal bytes with different observable times.
/// Recheck after hashing so a timestamp changed during the read cannot select
/// an entry for the earlier time.
fn with_input_mtime(
    path: &Path,
    metadata: &std::fs::Metadata,
    walk: &Walk<'_>,
    state: String,
) -> Result<String> {
    let include_time = match walk.input_times {
        InputTimes::ContentOnly => false,
        InputTimes::Files => !metadata.is_dir(),
        InputTimes::FilesAndDirectories => !metadata.is_dir() || !walk.skip_rust_and_packages,
    };
    if !include_time {
        return Ok(state);
    }
    let before = filetime::FileTime::from_last_modification_time(metadata);
    let after = filetime::FileTime::from_last_modification_time(&std::fs::symlink_metadata(path)?);
    anyhow::ensure!(
        before == after,
        "build-script input modification time changed while hashing: {}",
        path.display()
    );
    Ok(format!(
        "mtime:{}:{}:{state}",
        before.unix_seconds(),
        before.nanoseconds()
    ))
}

/// Whether the digest of the tree at `path`, read after `stamp` was taken
/// with `budget` to spend, may be memoised under that stamp.
///
/// A walk with its own memo needs the tree to have settled before the walk
/// began (`started`) and to give the same stamp once read, as the tree
/// guard's memo does. A tree that settled only while a long read ran could
/// have been rewritten after the read within the tick of its newest write,
/// keeping its stamp. The run cache keeps its 1.0 rule, settled once read:
/// a 1.0 binary sharing the cache directory writes the same memo files by
/// it.
fn memoisable(
    path: &Path,
    walk: &Walk<'_>,
    stamp: &TreeStamp,
    budget: usize,
    started: std::time::SystemTime,
) -> bool {
    if walk.memo.is_none() {
        return stamp.settled_at(std::time::SystemTime::now());
    }
    stamp.settled_at(started)
        && tree_stamp_in(path, walk, budget).is_ok_and(|again| again.digest == stamp.digest)
}

fn hash_directory(
    path: &Path,
    walk: &Walk<'_>,
    file_hasher: &crate::cache_key::FileHasher<'_>,
    budget: &mut usize,
    symlink_depth: usize,
    text: Option<&Environment>,
    within: &mut Within,
) -> Result<String> {
    let listing = match std::fs::read_dir(path) {
        Ok(listing) => listing,
        Err(error) if walk.unreachable_entries && unsearchable(path, &error) => {
            return Ok("unreadable".to_string());
        }
        Err(error) => return Err(error.into()),
    };
    let mut entries: Vec<_> = listing.collect::<std::io::Result<_>>()?;
    entries.sort_by_key(std::fs::DirEntry::file_name);
    within
        .0
        .push((path.to_path_buf(), std::cell::OnceCell::new()));
    let digest = hash_entries(
        &entries,
        walk,
        file_hasher,
        budget,
        symlink_depth,
        text,
        within,
    );
    within.0.pop();
    digest
}

/// The digest of a directory's `entries`, sorted by name.
fn hash_entries(
    entries: &[std::fs::DirEntry],
    walk: &Walk<'_>,
    file_hasher: &crate::cache_key::FileHasher<'_>,
    budget: &mut usize,
    symlink_depth: usize,
    text: Option<&Environment>,
    within: &mut Within,
) -> Result<String> {
    let mut hasher = blake3::Hasher::new();
    for entry in entries {
        let child = entry.path();
        if walk.skips(&child, entry) {
            continue;
        }
        let state = walked_state(
            &child,
            walk,
            file_hasher,
            budget,
            symlink_depth,
            text,
            within,
        )?;
        // Like Cargo's list of a package's files, the package digest counts a
        // directory only through what is left in it: adding `tests/` with
        // Rust files alone changes nothing.
        if walk.skip_rust_and_packages && state == empty_directory() {
            continue;
        }
        fold(&mut hasher, "name", entry.file_name().as_encoded_bytes());
        fold(&mut hasher, "state", state.as_bytes());
    }
    Ok(format!("dir:{}", hasher.finalize().to_hex()))
}

/// What a directory with nothing to digest in it digests as.
fn empty_directory() -> String {
    format!("dir:{}", blake3::Hasher::new().finalize().to_hex())
}

/// Why a tree has no stamp.
#[derive(Debug, PartialEq, Eq)]
enum Unstamped {
    /// More entries than the budget.
    TooLarge,
    /// A symlink, or an entry that could not be read.
    Unstampable,
}

#[cfg(all(test, unix))]
pub(super) fn tree_stamp(path: &Path, excluded: &[PathBuf], budget: usize) -> Option<TreeStamp> {
    let walk = Walk {
        excluded,
        ..Walk::default()
    };
    tree_stamp_in(path, &walk, budget).ok()
}

/// The stamp of the tree at `path` as `walk` leaves it out: one stat walk
/// that refuses a symlink, since the digest reads through links.
fn tree_stamp_in(path: &Path, walk: &Walk<'_>, budget: usize) -> Result<TreeStamp, Unstamped> {
    let mut stamper = Stamper::new();
    let mut remaining = budget;
    // What a directory below the top hides from the user, it hides from
    // rustc too; its own metadata is in the stamp already.
    let rules = StampRules {
        unsearchable_dirs: walk.unreachable_entries,
        ..StampRules::default()
    };
    match stamper.walk_skipping(
        path,
        &|child, entry| walk.skips(child, entry),
        rules,
        &mut remaining,
    ) {
        WalkOutcome::Fits => Ok(stamper.finish()),
        WalkOutcome::TooLarge => Err(Unstamped::TooLarge),
        WalkOutcome::Unreadable => Err(Unstamped::Unstampable),
    }
}

/// Where tree digests are memoised: under the configured cache directory
/// once a run has loaded its configuration, else the environment's or the
/// default one.
pub(super) static TREE_MEMO_DIR: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();

/// A file's bytes when it may be text: `None` once its first block holds a
/// NUL, so object files and archives are not read in full.
fn read_text(path: &Path) -> Result<Option<Vec<u8>>> {
    use std::io::Read as _;
    let mut file = std::fs::File::open(path)?;
    let mut contents = Vec::new();
    (&mut file).take(8192).read_to_end(&mut contents)?;
    if contents.contains(&0) {
        return Ok(None);
    }
    file.read_to_end(&mut contents)?;
    Ok(Some(contents))
}

/// A digest read with roots as placeholders depends on the roots, so it is
/// memoised apart from the raw one and per set of roots. A walk with its own
/// rules memoises apart from the run cache, which must never read a digest
/// those rules produced.
fn tree_memo_path(path: &Path, walk: &Walk<'_>, text: Option<&Environment>) -> PathBuf {
    let mut hasher = blake3::Hasher::new();
    hasher.update(path.as_os_str().as_encoded_bytes());
    match walk.input_times {
        InputTimes::ContentOnly => {}
        InputTimes::Files => fold(&mut hasher, "input_times", b"files-v1"),
        InputTimes::FilesAndDirectories => fold(&mut hasher, "input_times", b"all-v1"),
    }
    if walk.strict_symlink_times {
        fold(&mut hasher, "symlink_times", b"all-v1");
    }
    if let Some(environment) = text {
        for (root, placeholder) in environment.roots() {
            fold(
                &mut hasher,
                placeholder,
                root.as_os_str().as_encoded_bytes(),
            );
        }
    }
    if let Some((_, namespace)) = walk.memo {
        fold(&mut hasher, "namespace", namespace.as_bytes());
    }
    let name = hasher.finalize().to_hex();
    match walk.memo {
        Some((cache_dir, _)) => cache_dir.join("probes"),
        None => TREE_MEMO_DIR
            .get()
            .map(|cache_dir| cache_dir.join("probes"))
            .unwrap_or_else(crate::config::probe_memo_dir),
    }
    .join(format!("tree-{}.txt", &name[..24]))
}

#[cfg(all(test, unix))]
pub(super) fn tree_digest_memo(
    path: &Path,
    text: Option<&Environment>,
    stamp: &str,
) -> Option<String> {
    tree_digest_memo_in(path, &Walk::default(), text, stamp)
}

fn tree_digest_memo_in(
    path: &Path,
    walk: &Walk<'_>,
    text: Option<&Environment>,
    stamp: &str,
) -> Option<String> {
    memoised_digest(&tree_memo_path(path, walk, text), stamp)
        .filter(|digest| digest.starts_with("dir:"))
}

fn record_tree_digest_memo(
    path: &Path,
    walk: &Walk<'_>,
    text: Option<&Environment>,
    stamp: &str,
    digest: &str,
) {
    record_digest(&tree_memo_path(path, walk, text), stamp, digest);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_keys_track_seconds_and_nanoseconds_without_changing_content_keys() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("input");
        write(&file, "unchanged bytes");
        let hasher = crate::cache_key::FileHasher::new();
        let stamp = |seconds, nanos| {
            filetime::set_file_mtime(&file, filetime::FileTime::from_unix_time(seconds, nanos))
                .unwrap();
        };
        let content = || input_state(&file, &[], &hasher, &mut 10, 0).unwrap();
        let run =
            || run_input_state(&file, &[], &hasher, &mut 10, 0, false, RunTimes::Declared).unwrap();
        stamp(1_700_000_000, 100);
        let original = run();
        let content_key = content();
        stamp(1_700_000_001, 100);
        assert_ne!(run(), original);
        assert_eq!(content(), content_key);
        stamp(1_700_000_000, 200);
        assert_ne!(run(), original);
        stamp(1_700_000_000, 100);
        assert_eq!(run(), original);
    }

    #[cfg(unix)]
    #[test]
    fn only_absolute_link_targets_are_named() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("file");
        write(&file, "bytes");
        let absolute = temp.path().join("absolute");
        let relative = temp.path().join("relative");
        std::os::unix::fs::symlink(&file, &absolute).unwrap();
        std::os::unix::fs::symlink("file", &relative).unwrap();
        let name = |target: &Path| {
            assert_eq!(target, file);
            Ok(b"place".to_vec())
        };
        let written = Walk::default();
        let named = Walk {
            link_target: Some(&name),
            ..written
        };
        let hasher = crate::cache_key::FileHasher::new();
        let state = |path: &Path, walk| state_in(path, walk, &hasher, &mut 10).unwrap();
        let content = state(&file, &named);
        assert_eq!(
            state(&absolute, &named),
            format!(
                "named-symlink:{}:{content}",
                blake3::hash(b"place").to_hex()
            )
        );
        assert_eq!(
            state(&absolute, &written),
            format!("symlink:{}:{content}", file.display())
        );
        for walk in [&named, &written] {
            assert_eq!(state(&relative, walk), format!("symlink:file:{content}"));
        }
    }

    #[test]
    fn timestamped_tree_memos_do_not_read_content_only_digests() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("tree");
        let cache = temp.path().join("cache");
        write(&root.join("input"), "same");
        let old = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        filetime::set_file_mtime(root.join("input"), old).unwrap();
        filetime::set_file_mtime(&root, old).unwrap();
        let content = Walk {
            memo: Some((&cache, "shared")),
            ..Walk::default()
        };
        let timestamped = Walk {
            input_times: InputTimes::FilesAndDirectories,
            ..content
        };
        let uncached = Walk {
            memo: Some((&cache, "fresh")),
            ..timestamped
        };
        let hasher = crate::cache_key::FileHasher::new();
        let digest = |walk| state_in(&root, walk, &hasher, &mut 10).unwrap();
        let original_content = digest(&content);
        let stamp = tree_stamp_in(&root, &content, 10).unwrap();
        assert_eq!(
            tree_digest_memo_in(&root, &content, None, &stamp.digest),
            Some(original_content.clone()),
            "the legacy content memo must exist before testing isolation"
        );
        assert_eq!(digest(&timestamped), digest(&uncached));
        assert_eq!(digest(&content), original_content);
        let before = digest(&timestamped);
        filetime::set_file_mtime(
            root.join("input"),
            filetime::FileTime::from_unix_time(1_700_000_001, 0),
        )
        .unwrap();
        assert_ne!(digest(&timestamped), before);
        assert_eq!(digest(&content), original_content);
        let before = digest(&timestamped);
        filetime::set_file_mtime(&root, filetime::FileTime::from_unix_time(1_700_000_002, 0))
            .unwrap();
        assert_ne!(digest(&timestamped), before);
    }

    #[test]
    fn source_cache_walks_do_not_reuse_the_implicit_package_memo() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("tree");
        let cache = temp.path().join("cache");
        write(&root.join("input"), "same");
        let legacy = Walk {
            input_times: InputTimes::Files,
            memo: Some((&cache, "shared")),
            ..Walk::default()
        };
        let opt_in = Walk {
            strict_symlink_times: true,
            ..legacy
        };
        let hasher = crate::cache_key::FileHasher::new();
        let digest = state_in(&root, &legacy, &hasher, &mut 10).unwrap();
        let stamp = tree_stamp_in(&root, &legacy, 10).unwrap();
        record_tree_digest_memo(&root, &legacy, None, &stamp.digest, &digest);
        assert_eq!(
            tree_digest_memo_in(&root, &legacy, None, &stamp.digest),
            Some(digest),
        );
        assert_eq!(
            tree_digest_memo_in(&root, &opt_in, None, &stamp.digest),
            None
        );
    }

    #[test]
    fn implicit_package_times_ignore_directories_and_excluded_children() {
        let temp = tempfile::tempdir().unwrap();
        let package = temp.path().join("package");
        let input = package.join("input");
        write(&input, "same");
        let old = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        let newer = filetime::FileTime::from_unix_time(1_700_000_001, 0);
        filetime::set_file_mtime(&input, old).unwrap();
        filetime::set_file_mtime(&package, old).unwrap();
        let excluded = [package.join("target"), package.join(".git")];
        let hasher = crate::cache_key::FileHasher::new();
        let implicit = || {
            run_input_state(
                &package,
                &excluded,
                &hasher,
                &mut 20,
                0,
                true,
                RunTimes::Declared,
            )
            .unwrap()
        };
        let explicit = || {
            run_input_state(
                &package,
                &[],
                &hasher,
                &mut 20,
                0,
                false,
                RunTimes::Declared,
            )
            .unwrap()
        };
        let before = implicit();
        let explicit_before = explicit();
        filetime::set_file_mtime(&package, newer).unwrap();
        assert_eq!(implicit(), before);
        assert_ne!(explicit(), explicit_before);
        write(&excluded[0].join("artifact"), "ignored");
        write(&excluded[1].join("index"), "ignored");
        assert_eq!(implicit(), before);
        std::fs::remove_dir_all(&excluded[0]).unwrap();
        assert_eq!(implicit(), before);
        filetime::set_file_mtime(&input, newer).unwrap();
        assert_ne!(implicit(), before);
    }

    /// Cargo stamps the directories it unpacks into its source caches with
    /// the time of the unpack; a declared directory there keeps only the
    /// contents and times of its files.
    #[test]
    fn declared_inputs_in_cargo_source_caches_ignore_directory_times() {
        let temp = tempfile::tempdir().unwrap();
        let declared = temp.path().join("c");
        let nested = declared.join("include");
        let input = nested.join("blake3.h");
        write(&input, "same");
        let old = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        let newer = filetime::FileTime::from_unix_time(1_700_000_001, 0);
        for path in [&input, &nested, &declared] {
            filetime::set_file_mtime(path, old).unwrap();
        }
        let hasher = crate::cache_key::FileHasher::new();
        let key = || {
            run_input_state(
                &declared,
                &[],
                &hasher,
                &mut 20,
                0,
                false,
                RunTimes::NoCargoSourceDirs,
            )
            .unwrap()
        };
        let before = key();
        filetime::set_file_mtime(&declared, newer).unwrap();
        filetime::set_file_mtime(&nested, newer).unwrap();
        assert_eq!(key(), before, "directory times are left out");
        filetime::set_file_mtime(&input, newer).unwrap();
        assert_ne!(key(), before, "a file's time is keyed");
        filetime::set_file_mtime(&input, old).unwrap();
        assert_eq!(key(), before);
        // Another length: detecting a same-size rewrite with a restored time
        // relies on the change time, which only the Unix tests cover.
        write(&input, "changed");
        filetime::set_file_mtime(&input, old).unwrap();
        assert_ne!(key(), before, "a file's content is keyed");
    }

    /// A fresh clone gives every file and directory in a checkout a new
    /// time; content-only states see only the bytes and the listing.
    #[test]
    fn content_only_run_states_ignore_every_time_and_never_match_timed_ones() {
        let temp = tempfile::tempdir().unwrap();
        let declared = temp.path().join("data");
        let input = declared.join("input");
        write(&input, "same");
        let stamp = |seconds| {
            let time = filetime::FileTime::from_unix_time(seconds, 0);
            filetime::set_file_mtime(&input, time).unwrap();
            filetime::set_file_mtime(&declared, time).unwrap();
        };
        let hasher = crate::cache_key::FileHasher::new();
        let key = |path: &Path, times| {
            run_input_state(path, &[], &hasher, &mut 20, 0, false, times).unwrap()
        };
        stamp(1_700_000_000);
        let before = key(&declared, RunTimes::ContentOnly);
        for times in [RunTimes::Declared, RunTimes::NoCargoSourceDirs] {
            assert_ne!(key(&declared, times), before);
        }
        let missing = temp.path().join("missing");
        assert_ne!(
            key(&missing, RunTimes::ContentOnly),
            key(&missing, RunTimes::Declared),
            "a state without times is marked too"
        );
        stamp(1_700_000_060);
        assert_eq!(key(&declared, RunTimes::ContentOnly), before);
        write(&input, "changed");
        stamp(1_700_000_000);
        assert_ne!(key(&declared, RunTimes::ContentOnly), before);
    }

    #[test]
    fn filtered_timestamp_walks_ignore_rust_only_and_empty_directories() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("tree");
        write(&root.join("config"), "same");
        let hasher = crate::cache_key::FileHasher::new();
        let walk = Walk {
            input_times: InputTimes::FilesAndDirectories,
            skip_rust_and_packages: true,
            ..Walk::default()
        };
        let key = || state_in(&root, &walk, &hasher, &mut 20).unwrap();
        let before = key();
        write(&root.join("tests/test.rs"), "ignored");
        std::fs::create_dir(root.join("empty")).unwrap();
        assert_eq!(key(), before);
        filetime::set_file_mtime(
            root.join("config"),
            filetime::FileTime::from_unix_time(1_700_000_000, 0),
        )
        .unwrap();
        assert_ne!(key(), before);
    }

    #[test]
    fn run_tree_memos_answer_without_reading_and_keep_each_time_policy_apart() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("tree");
        let cache = temp.path().join("cache");
        write(&root.join("input"), "same");
        let old = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        filetime::set_file_mtime(root.join("input"), old).unwrap();
        filetime::set_file_mtime(&root, old).unwrap();
        let hasher = crate::cache_key::FileHasher::new();
        let mut fresh = crate::cache_key::FileHasher::new();
        fresh.arm_too_new_guard(1, 0);
        for (input_times, control_namespace) in [
            (InputTimes::ContentOnly, "content-control"),
            (InputTimes::Files, "file-control"),
            (InputTimes::FilesAndDirectories, "all-control"),
        ] {
            let walk = Walk {
                input_times,
                memo: Some((&cache, "test")),
                ..Walk::default()
            };
            let before = state_in(&root, &walk, &hasher, &mut 20).unwrap();
            let control = Walk {
                memo: Some((&cache, control_namespace)),
                ..walk
            };
            assert_eq!(
                before,
                state_in(&root, &control, &hasher, &mut 20).unwrap(),
                "each time policy has its own memo"
            );
            let reads = std::rc::Rc::new(std::cell::Cell::new(0));
            let counted = reads.clone();
            crate::cache_key::set_before_read(Some(Box::new(move |_| {
                counted.set(counted.get() + 1)
            })));
            let cached = state_in(&root, &walk, &fresh, &mut 20);
            crate::cache_key::set_before_read(None);
            assert_eq!(cached.unwrap(), before);
            assert_eq!(reads.get(), 0, "a settled run tree must use its memo");
        }
    }

    #[cfg(unix)]
    #[test]
    fn run_keys_track_both_symlinks_and_their_referents() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("input");
        let link = temp.path().join("link");
        write(&file, "same");
        std::os::unix::fs::symlink("input", &link).unwrap();
        let old = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        let newer = filetime::FileTime::from_unix_time(1_700_000_001, 0);
        filetime::set_file_mtime(&file, old).unwrap();
        filetime::set_symlink_file_times(&link, old, old).unwrap();
        let hasher = crate::cache_key::FileHasher::new();
        let key =
            || run_input_state(&link, &[], &hasher, &mut 10, 0, false, RunTimes::Declared).unwrap();
        let before = key();
        filetime::set_file_mtime(&file, newer).unwrap();
        assert_ne!(key(), before);
        filetime::set_file_mtime(&file, old).unwrap();
        assert_eq!(key(), before);
        filetime::set_symlink_file_times(&link, old, newer).unwrap();
        assert_ne!(key(), before);
    }

    #[test]
    fn a_timestamp_change_during_hashing_refuses_the_run_key() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("input");
        write(&file, "same bytes");
        filetime::set_file_mtime(&file, filetime::FileTime::from_unix_time(1_700_000_000, 0))
            .unwrap();
        let mut hasher = crate::cache_key::FileHasher::new();
        hasher.arm_too_new_guard(1, 0);
        crate::cache_key::set_before_read(Some(Box::new(|path| {
            filetime::set_file_mtime(path, filetime::FileTime::from_unix_time(1_700_000_001, 0))
                .unwrap();
        })));
        let result = run_input_state(&file, &[], &hasher, &mut 10, 0, false, RunTimes::Declared);
        crate::cache_key::set_before_read(None);
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("modification time changed")
        );
    }

    fn write(path: &Path, contents: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    fn skipped(root: &Path, walk: &Walk<'_>) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(root)
            .unwrap()
            .map(Result::unwrap)
            .filter(|entry| walk.skips(&entry.path(), entry))
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_walk_leaves_out_only_what_its_rules_name() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(&root.join("a.txt"), "a");
        write(&root.join("b.rs"), "b");
        write(&root.join(".git"), "gitdir: elsewhere\n");
        for vcs in [".hg", ".jj", ".svn"] {
            write(&root.join(vcs).join("x"), "x");
        }
        write(
            &root.join("target/CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n# created by cargo\n",
        );
        write(
            &root.join("tool-cache/CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n# created by a tool\n",
        );
        write(&root.join("sub/Cargo.toml"), "[package]\n");
        write(&root.join("plain/x.rs"), "x");
        write(&root.join("excluded/x"), "x");
        let excluded = [root.join("excluded")];

        let run_cache = Walk {
            excluded: &excluded,
            ..Walk::default()
        };
        assert_eq!(skipped(root, &run_cache), ["excluded"]);
        let metadata = Walk {
            skip_metadata: true,
            ..run_cache
        };
        assert_eq!(
            skipped(root, &metadata),
            [".git", ".hg", ".jj", ".svn", "excluded", "target"]
        );
        let package = Walk {
            skip_rust_and_packages: true,
            ..run_cache
        };
        assert_eq!(skipped(root, &package), ["b.rs", "excluded", "sub"]);
    }

    #[test]
    fn the_package_digest_counts_a_directory_only_through_its_files() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("pkg");
        write(&root.join("a.txt"), "a");
        let hasher = crate::cache_key::FileHasher::new();
        let digest = |walk: &Walk<'_>| state_in(&root, walk, &hasher, &mut 100).unwrap();
        let package = Walk {
            skip_rust_and_packages: true,
            ..Walk::default()
        };
        let (run_cache, packaged) = (digest(&Walk::default()), digest(&package));
        write(&root.join("tests/t.rs"), "");
        std::fs::create_dir(root.join("empty")).unwrap();
        assert_eq!(digest(&package), packaged);
        assert_ne!(
            digest(&Walk::default()),
            run_cache,
            "the run cache counts every directory"
        );
        write(&root.join("tests/data.txt"), "d");
        assert_ne!(
            digest(&package),
            packaged,
            "a file in a new directory counts"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_special_file_digests_as_other_only_when_the_walk_allows_it() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("tree");
        std::fs::create_dir(&root).unwrap();
        let _socket = std::os::unix::net::UnixListener::bind(root.join("sock")).unwrap();
        let hasher = crate::cache_key::FileHasher::new();
        let mut budget = 10;
        let error = input_state(&root.join("sock"), &[], &hasher, &mut budget, 0).unwrap_err();
        assert!(
            error.to_string().contains("neither a file nor a directory"),
            "{error:#}"
        );
        assert!(input_state(&root, &[], &hasher, &mut budget, 0).is_err());
        let walk = Walk {
            other_entries: true,
            ..Walk::default()
        };
        assert_eq!(
            state_in(&root.join("sock"), &walk, &hasher, &mut budget).unwrap(),
            "other"
        );
        assert!(state_in(&root, &walk, &hasher, &mut budget).is_ok());
    }

    #[test]
    fn a_walk_that_stops_when_too_large_hashes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        for index in 0..5 {
            write(&dir.path().join(format!("{index}.txt")), "x");
        }
        let hashed = |walk: &Walk<'_>| {
            let mut hasher = crate::cache_key::FileHasher::new();
            hasher.arm_too_new_guard(1, 0);
            let mut budget = 4;
            let error = state_in(dir.path(), walk, &hasher, &mut budget).unwrap_err();
            assert!(error.is::<TooManyInputs>(), "{error:#}");
            hasher.take_guarded_inputs().len()
        };
        assert!(hashed(&Walk::default()) > 0, "the run cache hashes first");
        assert_eq!(
            hashed(&Walk {
                stop_when_too_large: true,
                ..Walk::default()
            }),
            0
        );
    }

    #[test]
    fn a_walk_with_its_own_memo_never_shares_the_run_caches() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let root = dir.path().join("tree");
        let named = |namespace| {
            tree_memo_path(
                &root,
                &Walk {
                    memo: Some((&cache, namespace)),
                    ..Walk::default()
                },
                None,
            )
        };
        assert_eq!(named("a").parent(), Some(cache.join("probes").as_path()));
        assert_ne!(named("a"), named("b"));
        assert_ne!(
            named("a").file_name(),
            tree_memo_path(&root, &Walk::default(), None).file_name()
        );

        write(&root.join("a.txt"), "a");
        let old = filetime::FileTime::from_unix_time(1_000_000_000, 0);
        filetime::set_file_mtime(root.join("a.txt"), old).unwrap();
        let walk = Walk {
            memo: Some((&cache, "a")),
            ..Walk::default()
        };
        let hasher = crate::cache_key::FileHasher::new();
        let digest = state_in(&root, &walk, &hasher, &mut 10).unwrap();
        let stamp = tree_stamp_in(&root, &walk, 10).unwrap();
        assert_eq!(
            tree_digest_memo_in(&root, &walk, None, &stamp.digest),
            Some(digest),
            "a settled tree is memoised in its namespace"
        );
    }

    /// A walk with its own memo records a digest only for a tree that had
    /// settled before the walk began and still has its stamp once read. A
    /// read that ends past the settle window cannot vouch for a same-size
    /// rewrite within the tick of the newest write, which keeps the stamp.
    #[test]
    fn a_walk_with_its_own_memo_records_only_a_tree_that_held_still() {
        use std::time::{Duration, SystemTime};
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let root = dir.path().join("tree");
        let file = root.join("a.txt");
        write(&file, "a");
        let walk = Walk {
            memo: Some((&cache, "a")),
            ..Walk::default()
        };
        let mut hasher = crate::cache_key::FileHasher::new();
        // Armed, the hasher reads each file through the hook.
        hasher.arm_too_new_guard(1, 0);
        let memoised = |stamp: &TreeStamp| tree_digest_memo_in(&root, &walk, None, &stamp.digest);
        let read = |hook: crate::cache_key::BeforeRead| {
            crate::cache_key::set_before_read(Some(hook));
            let digest = state_in(&root, &walk, &hasher, &mut 10);
            crate::cache_key::set_before_read(None);
            digest.unwrap()
        };

        // Written a little inside the settle window, and held up in the read
        // until the window has passed.
        let written = SystemTime::now() - TreeStamp::SETTLE + Duration::from_millis(400);
        filetime::set_file_mtime(&file, filetime::FileTime::from_system_time(written)).unwrap();
        let newest = std::fs::metadata(&file).unwrap().modified().unwrap();
        let began_inside = std::rc::Rc::new(std::cell::Cell::new(false));
        let seen = began_inside.clone();
        read(Box::new(move |_| {
            let age = SystemTime::now().duration_since(newest).unwrap_or_default();
            seen.set(age < TreeStamp::SETTLE);
            std::thread::sleep(
                (TreeStamp::SETTLE + Duration::from_millis(100)).saturating_sub(age),
            );
        }));
        let stamp = tree_stamp_in(&root, &walk, 10).unwrap();
        if began_inside.get() {
            assert_eq!(memoised(&stamp), None, "it settled only while it was read");
        } else {
            eprintln!("skipped a check: the read began past the settle window");
        }

        // Settled long before, and rewritten while it was read.
        let old = filetime::FileTime::from_unix_time(1_000_000_000, 0);
        filetime::set_file_mtime(&file, old).unwrap();
        let stamp = tree_stamp_in(&root, &walk, 10).unwrap();
        let mut rewrite = true;
        read(Box::new(move |path| {
            if std::mem::take(&mut rewrite) {
                std::fs::write(path, "bb").unwrap();
            }
        }));
        assert_eq!(memoised(&stamp), None, "it moved while it was read");

        filetime::set_file_mtime(&file, old).unwrap();
        let digest = read(Box::new(|_| {}));
        let stamp = tree_stamp_in(&root, &walk, 10).unwrap();
        assert_eq!(memoised(&stamp), Some(digest), "a tree that held still");
    }

    /// Sets the mode of `path` and restores it when dropped, so the scratch
    /// directory can be removed.
    #[cfg(unix)]
    struct Mode(PathBuf);

    #[cfg(unix)]
    impl Mode {
        fn set(path: &Path, mode: u32) -> Self {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
            Self(path.to_path_buf())
        }
    }

    #[cfg(unix)]
    impl Drop for Mode {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    /// Whether file modes bind this process. Root reads anything.
    #[cfg(unix)]
    fn modes_bind(dir: &Path) -> bool {
        let probe = dir.join("probe");
        std::fs::create_dir(&probe).unwrap();
        let _mode = Mode::set(&probe, 0o000);
        std::fs::read_dir(&probe).is_err()
    }

    /// A walk that recovers, with its memo kept in `cache`.
    #[cfg(unix)]
    fn recovering(cache: &Path) -> Walk<'_> {
        Walk {
            unreachable_entries: true,
            memo: Some((cache, "test")),
            ..Walk::default()
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_recovering_walk_reads_what_rustc_cannot_reach_either() {
        let dir = tempfile::tempdir().unwrap();
        if !modes_bind(dir.path()) {
            return;
        }
        let cache = dir.path().join("cache");
        let root = dir.path().join("tree");
        write(&root.join("file"), "x");
        write(&root.join("locked/inner.txt"), "inner");
        write(&root.join("sealed.txt"), "sealed");
        let hasher = crate::cache_key::FileHasher::new();
        let walk = recovering(&cache);
        let run_cache = Walk::default();
        let state = |path: &Path, walk: &Walk<'_>| state_in(path, walk, &hasher, &mut 100);

        assert_eq!(state(&root.join("file/child"), &walk).unwrap(), "missing");
        let readable = state(&root, &walk).unwrap();
        {
            let _locked = Mode::set(&root.join("locked"), 0o000);
            let _sealed = Mode::set(&root.join("sealed.txt"), 0o000);
            for (path, why) in [
                (root.join("locked"), "a directory the user may not search"),
                (root.join("locked/inner.txt"), "a path below it"),
                (root.join("sealed.txt"), "a file the user may not read"),
            ] {
                assert_eq!(state(&path, &walk).unwrap(), "unreadable", "{why}");
            }
            assert_ne!(state(&root, &walk).unwrap(), readable);
            for path in [
                root.join("locked"),
                root.join("locked/inner.txt"),
                root.join("sealed.txt"),
            ] {
                assert!(
                    state(&path, &run_cache).is_err(),
                    "the run cache refuses {}",
                    path.display()
                );
            }
        }
        assert!(
            state(&root.join("file/child"), &run_cache).is_err(),
            "the run cache refuses a path through a file"
        );
        let _searchable = Mode::set(&root.join("locked"), 0o100);
        assert!(
            state(&root.join("locked"), &walk).is_err(),
            "rustc can reach what is in a directory it may search but not list"
        );
    }

    #[test]
    fn only_a_permission_error_reads_a_file_as_unreadable() {
        let error = |kind| anyhow::Error::from(std::io::Error::from(kind)).context("hashing");
        assert!(read_denied(&error(std::io::ErrorKind::PermissionDenied)));
        assert!(!read_denied(&error(std::io::ErrorKind::Other)));
        assert!(!read_denied(&anyhow::anyhow!("permission denied")));
    }

    #[cfg(unix)]
    #[test]
    fn a_stamp_passes_over_a_directory_below_its_top_that_no_one_can_search() {
        let dir = tempfile::tempdir().unwrap();
        if !modes_bind(dir.path()) {
            return;
        }
        let cache = dir.path().join("cache");
        let root = dir.path().join("tree");
        write(&root.join("a.txt"), "a");
        std::fs::create_dir(root.join("locked")).unwrap();
        let walk = recovering(&cache);
        {
            let _locked = Mode::set(&root.join("locked"), 0o000);
            assert!(tree_stamp_in(&root, &walk, 100).is_ok());
            assert_eq!(
                tree_stamp_in(&root, &Walk::default(), 100).err(),
                Some(Unstamped::Unstampable),
                "the run cache's walk"
            );
            assert_eq!(
                tree_stamp_in(&root.join("locked"), &walk, 100).err(),
                Some(Unstamped::Unstampable),
                "the top of the walk"
            );
        }
        let _searchable = Mode::set(&root.join("locked"), 0o100);
        assert_eq!(
            tree_stamp_in(&root, &walk, 100).err(),
            Some(Unstamped::Unstampable),
            "a directory that can be searched but not listed"
        );
    }

    /// An empty directory and a locked one would stamp alike, so a locked
    /// top has no stamp and never finds the memo of its empty past.
    #[cfg(unix)]
    #[test]
    fn a_locked_directory_does_not_read_the_memo_of_its_empty_past() {
        let dir = tempfile::tempdir().unwrap();
        if !modes_bind(dir.path()) {
            return;
        }
        let cache = dir.path().join("cache");
        let empty = dir.path().join("empty");
        std::fs::create_dir(&empty).unwrap();
        let walk = recovering(&cache);
        let hasher = crate::cache_key::FileHasher::new();
        let open = state_in(&empty, &walk, &hasher, &mut 10).unwrap();
        assert_eq!(open, empty_directory());
        let _locked = Mode::set(&empty, 0o000);
        assert_eq!(
            state_in(&empty, &walk, &hasher, &mut 10).unwrap(),
            "unreadable"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_to_a_directory_the_walk_is_in_is_a_cycle() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let tree = dir.path().join("tree");
        let shared = dir.path().join("shared");
        write(&tree.join("a.txt"), "a");
        write(&shared.join("data/d.txt"), "d");
        write(&shared.join("other.txt"), "1");
        std::os::unix::fs::symlink(".", tree.join("self")).unwrap();
        std::os::unix::fs::symlink(shared.join("data"), tree.join("data")).unwrap();
        std::os::unix::fs::symlink("..", shared.join("data/up")).unwrap();
        let hasher = crate::cache_key::FileHasher::new();
        let walk = recovering(&cache);
        let state = |path: &Path| state_in(path, &walk, &hasher, &mut 1000).unwrap();

        let before = state(&tree);
        // `tree/data/up` leads to `shared`, which the walk is not inside, so
        // what is there counts even though `shared/data` is reached twice.
        write(&shared.join("other.txt"), "2");
        assert_ne!(state(&tree), before, "a file reached through two links");
        // A link at the top is followed once: it is not inside its target yet.
        let linked = state(&tree.join("self"));
        write(&tree.join("a.txt"), "b");
        assert_ne!(state(&tree.join("self")), linked);
        assert!(
            state_in(&tree, &Walk::default(), &hasher, &mut 1000).is_err(),
            "the run cache refuses a cycle"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_beside_a_walked_directory_walks_it_again() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let tree = dir.path().join("tree");
        write(&tree.join("a/f.txt"), "f");
        std::os::unix::fs::symlink("a", tree.join("b")).unwrap();
        let hasher = crate::cache_key::FileHasher::new();
        let mut budget = 100;
        state_in(&tree, &recovering(&cache), &hasher, &mut budget).unwrap();
        // The tree, `a`, `a/f.txt`, `b`, and `a` with `f.txt` again through
        // `b`: a walk is inside `a` only while it walks `a`.
        assert_eq!(100 - budget, 6);
    }

    #[test]
    fn path_kind_tells_directories_files_and_the_rest_apart() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("f");
        std::fs::write(&file, "").unwrap();
        assert_eq!(path_kind(dir.path()), "dir");
        assert_eq!(path_kind(&file), "file");
        assert_eq!(path_kind(&dir.path().join("missing")), "unreadable");
        #[cfg(unix)]
        {
            let link = dir.path().join("link");
            std::os::unix::fs::symlink(dir.path(), &link).unwrap();
            assert_eq!(path_kind(&link), "other");
        }
    }
}
