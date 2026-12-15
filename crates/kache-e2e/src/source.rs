//! Shared source materialization helpers.
//!
//! The e2e harness materializes a fixture by copying it to a different
//! absolute path. The bench harness materializes a clone source as two git
//! worktrees at different absolute paths. Both are the same cross-path
//! operation at different scales.

use anyhow::{Context, Result, bail};
use std::path::{Path, PathBuf};
use std::process::Command;
#[cfg(unix)]
use std::process::Stdio;
use tempfile::TempDir;

/// A relocated fixture copy. Owns the [`TempDir`] for RAII cleanup but exposes
/// a long-form root path via [`path`](Self::path).
pub struct RelocatedDir {
    _temp: TempDir,
    root: PathBuf,
}

impl RelocatedDir {
    pub fn path(&self) -> &Path {
        &self.root
    }
}

/// Copy `src` into a fresh tempdir for a relocate-style phase to build in.
pub fn prepare_relocated_dir(src: &Path) -> Result<RelocatedDir> {
    let dst = TempDir::new().context("creating relocated tempdir")?;
    copy_dir_recursive(src, dst.path())
        .with_context(|| format!("copying relocated fixture {}", src.display()))?;
    copy_toolchain_pin(src, dst.path());
    let root = if cfg!(windows) {
        std::fs::canonicalize(dst.path())
            .map(|c| crate::portable_path(&c))
            .unwrap_or_else(|_| dst.path().to_path_buf())
    } else {
        dst.path().to_path_buf()
    };
    Ok(RelocatedDir { _temp: dst, root })
}

/// Carry the active Rust toolchain pin into the relocated tree.
pub fn copy_toolchain_pin(src: &Path, dst: &Path) {
    for dir in src.ancestors() {
        for name in ["rust-toolchain.toml", "rust-toolchain"] {
            let pin = dir.join(name);
            if pin.is_file() {
                let _ = std::fs::copy(&pin, dst.join(name));
                return;
            }
        }
    }
}

/// Derive the persistent reference-clone path for a given work dir.
pub fn clone_ref_path(work_dir: &Path) -> PathBuf {
    let parent = work_dir.parent().unwrap_or(Path::new("."));
    let name = work_dir
        .file_name()
        .map(|n| format!("{}-clone-ref", n.to_string_lossy()))
        .unwrap_or_else(|| "bench-clone-ref".to_string());
    parent.join(name)
}

/// Materialize `clone_a` and `clone_b` at `git_ref` as git worktrees off a
/// locally-cached shallow reference clone.
///
/// `git_ref` is normally a tag or branch, materialized by a `--depth 1
/// --branch` clone. A full 40-char commit SHA takes the fetch-by-SHA path
/// instead (`git init` + `fetch --depth 1 origin <sha>`, the same mechanism
/// [`clone_worktrees_pull`] uses) because `git clone --branch` does not accept
/// a commit. Short SHAs are not fetchable-by-SHA and are treated as a ref name,
/// which fails loudly at clone time.
pub fn clone_worktrees(
    repo: &str,
    git_ref: &str,
    clone_ref: &Path,
    clone_a: &Path,
    clone_b: &Path,
) -> Result<()> {
    if is_full_commit_sha(git_ref) {
        fetch_commit_into_clone_ref(repo, git_ref, clone_ref)?;
    } else if clone_ref_at_ref(clone_ref, git_ref)? {
        eprintln!("\n[bench] reusing clone-ref at {git_ref} (no network)");
    } else {
        if clone_ref.exists() {
            eprintln!("\n[bench] clone-ref is at the wrong ref — wiping and re-cloning");
            std::fs::remove_dir_all(clone_ref)
                .with_context(|| format!("removing stale {}", clone_ref.display()))?;
        } else {
            eprintln!("\n[bench] no clone-ref yet — fetching {repo} @ {git_ref} (one-time cost)");
        }
        if let Some(parent) = clone_ref.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating {}", parent.display()))?;
        }
        run(Command::new("git")
            .args([
                "-c",
                "core.longpaths=true",
                "clone",
                "--depth",
                "1",
                "--branch",
            ])
            .arg(git_ref)
            .arg(repo)
            .arg(clone_ref))?;
    }

    for d in [clone_a, clone_b] {
        if d.exists() {
            eprintln!(
                "[bench] removing previous worktree {} (can take a few minutes, no progress output)...",
                d.display()
            );
        }
        reset_worktree_path(clone_ref, d)?;
    }
    let _ = Command::new("git")
        .arg("-C")
        .arg(clone_ref)
        .args(["worktree", "prune"])
        .status();

    for d in [clone_a, clone_b] {
        eprintln!("[bench] creating worktree {}", d.display());
        run(Command::new("git")
            .args(["-c", "core.longpaths=true"])
            .arg("-C")
            .arg(clone_ref)
            .args(["worktree", "add", "--detach"])
            .arg(d)
            .arg(git_ref))?;
    }
    Ok(())
}

/// Is this a full 40-character hex commit SHA — the only form GitHub will
/// serve to a fetch-by-SHA request?
fn is_full_commit_sha(git_ref: &str) -> bool {
    git_ref.len() == 40 && git_ref.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Make `sha` available in `clone_ref` without a checkout, creating the
/// reference repo if it does not exist yet.
///
/// Unlike the tag/branch path this never wipes `clone_ref`: an existing one
/// already holds the objects, and re-fetching a commit that is already present
/// is a cheap negotiation rather than a re-download.
fn fetch_commit_into_clone_ref(repo: &str, sha: &str, clone_ref: &Path) -> Result<()> {
    if !clone_ref.join(".git").exists() {
        eprintln!("\n[bench] no clone-ref yet — fetching {repo} @ {sha} (one-time cost)");
        if let Some(parent) = clone_ref.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating {}", parent.display()))?;
        }
        run(Command::new("git").args(["init", "-q"]).arg(clone_ref))?;
        run(Command::new("git")
            .arg("-C")
            .arg(clone_ref)
            .args(["remote", "add", "origin", repo]))?;
    } else {
        eprintln!("\n[bench] clone-ref present — refreshing {sha}");
        // The pinned repo can change between scenario edits; keep the remote
        // authoritative rather than trusting whatever a previous run set.
        run(Command::new("git")
            .arg("-C")
            .arg(clone_ref)
            .args(["remote", "set-url", "origin", repo]))?;
    }
    run(Command::new("git")
        .args(["-c", "core.longpaths=true"])
        .arg("-C")
        .arg(clone_ref)
        .args(["fetch", "--depth", "1", "origin", sha]))?;
    Ok(())
}

/// Materialize a single detached worktree at `ref_a` in `clone_a`, with BOTH
/// `ref_a` and `ref_next` fetched into `clone_ref` so a later
/// `git checkout <ref_next>` in `clone_a` succeeds offline.
///
/// Unlike [`clone_worktrees`] (a `--depth 1 --branch` single-branch clone that
/// can reach only one tag/branch), the temporal "daily pull" bench needs two
/// arbitrary commits reachable, so it fetches both by SHA. GitHub honours
/// fetch-by-SHA; the caller MUST pin full 40-char SHAs (short SHAs are not
/// fetchable-by-SHA).
pub fn clone_worktrees_pull(
    repo: &str,
    ref_a: &str,
    ref_next: &str,
    clone_ref: &Path,
    clone_a: &Path,
) -> Result<()> {
    if !clone_ref.join(".git").exists() {
        if let Some(parent) = clone_ref.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating {}", parent.display()))?;
        }
        run(Command::new("git").args(["init", "-q"]).arg(clone_ref))?;
        run(Command::new("git")
            .arg("-C")
            .arg(clone_ref)
            .args(["remote", "add", "origin", repo]))?;
    }
    // Fetch both commits shallow. Re-running is cheap once present, but a
    // plain re-fetch is harmless, so keep it simple and always fetch.
    run(Command::new("git")
        .args(["-c", "core.longpaths=true"])
        .arg("-C")
        .arg(clone_ref)
        .args(["fetch", "--depth", "1", "origin", ref_a, ref_next]))?;

    reset_worktree_path(clone_ref, clone_a)?;
    let _ = Command::new("git")
        .arg("-C")
        .arg(clone_ref)
        .args(["worktree", "prune"])
        .status();
    run(Command::new("git")
        .args(["-c", "core.longpaths=true"])
        .arg("-C")
        .arg(clone_ref)
        .args(["worktree", "add", "--detach"])
        .arg(clone_a)
        .arg(ref_a))?;
    Ok(())
}

/// True when `clone_ref` is a valid git repository whose HEAD is the commit
/// named by `git_ref`.
pub fn clone_ref_at_ref(clone_ref: &Path, git_ref: &str) -> Result<bool> {
    if !clone_ref.join(".git").exists() {
        return Ok(false);
    }
    let head = Command::new("git")
        .arg("-C")
        .arg(clone_ref)
        .args(["rev-parse", "HEAD"])
        .output();
    let tagged = Command::new("git")
        .arg("-C")
        .arg(clone_ref)
        .args(["rev-parse"])
        .arg(format!("{git_ref}^{{commit}}"))
        .output();
    Ok(matches!(
        (head, tagged),
        (Ok(h), Ok(t)) if h.status.success() && t.status.success() && h.stdout == t.stdout
    ))
}

/// Check `git_ref` out again at `target` as a new worktree of `clone_ref`.
/// Everything at `target` is removed first, so every file is written anew
/// with a new modification time, as on a CI checkout.
pub fn recreate_worktree(clone_ref: &Path, target: &Path, git_ref: &str) -> Result<()> {
    reset_worktree_path(clone_ref, target)?;
    let _ = Command::new("git")
        .arg("-C")
        .arg(clone_ref)
        .args(["worktree", "prune"])
        .status();
    run(Command::new("git")
        .args(["-c", "core.longpaths=true"])
        .arg("-C")
        .arg(clone_ref)
        .args(["worktree", "add", "--detach"])
        .arg(target)
        .arg(git_ref))
}

/// Best-effort cleanup of a previous worktree at `target`.
pub fn reset_worktree_path(clone_ref: &Path, target: &Path) -> Result<()> {
    if !target.exists() {
        return Ok(());
    }
    let _ = Command::new("git")
        .arg("-C")
        .arg(clone_ref)
        .args(["worktree", "remove", "--force"])
        .arg(target)
        .status();
    if target.exists() {
        std::fs::remove_dir_all(target)
            .with_context(|| format!("removing {}", target.display()))?;
    }
    Ok(())
}

/// Run a command with inherited stdio, failing on a non-zero exit.
pub(crate) fn run(cmd: &mut Command) -> Result<()> {
    let status = cmd.status().with_context(|| format!("spawning {cmd:?}"))?;
    if !status.success() {
        bail!("command failed ({status}): {cmd:?}");
    }
    Ok(())
}

/// Clone a directory tree via the filesystem's CoW reflink mechanism when
/// supported; fall back to a plain recursive copy.
pub fn snapshot_dir(src: &Path, dst: &Path) -> Result<()> {
    remove_tree(dst).with_context(|| format!("clearing {} for a snapshot", dst.display()))?;
    #[cfg(unix)]
    {
        let try_cp = |args: &[&str]| -> bool {
            if remove_tree(dst).is_err() {
                return false;
            }
            Command::new("cp")
                .args(args)
                .arg(src)
                .arg(dst)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .map(|s| s.success())
                .unwrap_or(false)
        };
        if try_cp(&["-cR"]) || try_cp(&["-R", "--reflink=auto"]) || try_cp(&["-R"]) {
            return Ok(());
        }
        remove_tree(dst).with_context(|| format!("clearing {} for a snapshot", dst.display()))?;
    }
    copy_dir_recursive(src, dst)
        .with_context(|| format!("snapshotting {} -> {}", src.display(), dst.display()))
}

/// Remove `path` and everything under it, if it exists.
///
/// A cache can leave read-only files in read-only directories (mbx marks
/// what it stores read-only), and a directory without write permission
/// refuses to have its entries removed. Such a tree is made writable first.
/// A removal that still fails is an error: the copy that follows would
/// otherwise land on the leftovers.
pub fn remove_tree(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
        Ok(_) => {}
    }
    if std::fs::remove_dir_all(path).is_ok() {
        return Ok(());
    }
    make_writable(path)?;
    std::fs::remove_dir_all(path)
}

/// Give the owner write permission on `path` and, for a directory, on
/// everything below it. Symlinks are left alone.
fn make_writable(path: &Path) -> std::io::Result<()> {
    let meta = std::fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        return Ok(());
    }
    let mut permissions = meta.permissions();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        permissions.set_mode(permissions.mode() | 0o200);
    }
    #[cfg(not(unix))]
    #[allow(clippy::permissions_set_readonly_false)]
    permissions.set_readonly(false);
    std::fs::set_permissions(path, permissions)?;
    if meta.is_dir() {
        for entry in std::fs::read_dir(path)? {
            make_writable(&entry?.path())?;
        }
    }
    Ok(())
}

/// Recursively copy `src` into `dst`, preserving symlinks and modification
/// times. Relocation changes paths while keeping observable inputs equal.
pub fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    let modified = filetime::FileTime::from_last_modification_time(&std::fs::metadata(src)?);
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let from = entry.path();
        let to = dst.join(entry.file_name());
        let file_type = entry.file_type()?;
        if file_type.is_symlink() {
            copy_symlink(&from, &to)?;
            let metadata = std::fs::symlink_metadata(&from)?;
            filetime::set_symlink_file_times(
                &to,
                filetime::FileTime::from_last_access_time(&metadata),
                filetime::FileTime::from_last_modification_time(&metadata),
            )?;
        } else if file_type.is_dir() {
            copy_dir_recursive(&from, &to)?;
        } else {
            copy_file_with_mtime(&from, &to)?;
        }
    }
    filetime::set_file_mtime(dst, modified)
}

fn copy_file_with_mtime(from: &Path, to: &Path) -> std::io::Result<()> {
    let metadata = std::fs::metadata(from)?;
    std::fs::copy(from, to)?;
    #[cfg(windows)]
    if metadata.permissions().readonly() {
        make_writable(to)?;
    }
    let result = filetime::set_file_mtime(
        to,
        filetime::FileTime::from_last_modification_time(&metadata),
    );
    #[cfg(windows)]
    if metadata.permissions().readonly() {
        std::fs::set_permissions(to, metadata.permissions())?;
    }
    result
}

#[cfg(unix)]
fn copy_symlink(from: &Path, to: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(std::fs::read_link(from)?, to)
}

#[cfg(windows)]
fn copy_symlink(from: &Path, to: &Path) -> std::io::Result<()> {
    let target = std::fs::read_link(from)?;
    if std::fs::metadata(from)?.is_dir() {
        std::os::windows::fs::symlink_dir(target, to)
    } else {
        std::os::windows::fs::symlink_file(target, to)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The nightly bench restores the mbx cache dir from a snapshot on every
    /// sample. mbx stores read-only files in read-only directories, the old
    /// copy could not be removed, and the restore failed with EACCES.
    #[test]
    fn a_snapshot_replaces_a_read_only_tree() {
        let base = TempDir::new().unwrap();
        let src = base.path().join("src");
        std::fs::create_dir_all(src.join("blobs")).unwrap();
        std::fs::write(src.join("blobs").join("fresh"), b"fresh").unwrap();

        let dst = base.path().join("dst");
        let locked = dst.join("blobs");
        std::fs::create_dir_all(&locked).unwrap();
        std::fs::write(locked.join("stale"), b"stale").unwrap();
        for path in [locked.join("stale"), locked.clone()] {
            let mut permissions = std::fs::metadata(&path).unwrap().permissions();
            permissions.set_readonly(true);
            std::fs::set_permissions(&path, permissions).unwrap();
        }

        snapshot_dir(&src, &dst).unwrap();
        assert_eq!(
            std::fs::read(dst.join("blobs").join("fresh")).unwrap(),
            b"fresh"
        );
        assert!(!dst.join("blobs").join("stale").exists());
    }

    #[test]
    fn remove_tree_accepts_a_missing_path() {
        let base = TempDir::new().unwrap();
        remove_tree(&base.path().join("absent")).unwrap();
    }

    /// Only a missing path counts as removed; any other lookup failure is
    /// reported rather than taken for success.
    #[cfg(unix)]
    #[test]
    fn remove_tree_reports_a_path_it_cannot_look_up() {
        let base = TempDir::new().unwrap();
        let file = base.path().join("file");
        std::fs::write(&file, b"").unwrap();
        assert!(remove_tree(&file.join("below")).is_err());
    }

    #[test]
    fn clone_ref_path_is_a_sibling_not_a_child_of_work_dir() {
        assert_eq!(
            clone_ref_path(Path::new("./tmp/bench/firefox")),
            PathBuf::from("./tmp/bench/firefox-clone-ref")
        );
        assert_eq!(
            clone_ref_path(Path::new("/scratch/foo")),
            PathBuf::from("/scratch/foo-clone-ref")
        );
    }

    #[test]
    fn prepare_relocated_dir_copies_fixture_contents() {
        let base = TempDir::new().unwrap();
        let src = base.path().join("src");
        std::fs::create_dir_all(src.join("nested")).unwrap();
        std::fs::write(src.join("top.txt"), b"top").unwrap();
        std::fs::write(src.join("nested").join("deep.txt"), b"deep").unwrap();

        let relocated = prepare_relocated_dir(&src).unwrap();

        assert_eq!(
            std::fs::read(relocated.path().join("top.txt")).unwrap(),
            b"top"
        );
        assert_eq!(
            std::fs::read(relocated.path().join("nested").join("deep.txt")).unwrap(),
            b"deep"
        );
    }

    #[test]
    fn copy_dir_recursive_round_trips_a_tree() {
        let base = std::env::temp_dir().join(format!("kb-copytree-{}", std::process::id()));
        let src = base.join("src");
        let dst = base.join("dst");
        std::fs::create_dir_all(src.join("nested")).unwrap();
        std::fs::write(src.join("top.txt"), b"top").unwrap();
        std::fs::write(src.join("nested").join("deep.txt"), b"deep").unwrap();

        copy_dir_recursive(&src, &dst).unwrap();

        assert_eq!(std::fs::read(dst.join("top.txt")).unwrap(), b"top");
        assert_eq!(
            std::fs::read(dst.join("nested").join("deep.txt")).unwrap(),
            b"deep"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn relocation_preserves_file_and_directory_modification_times() {
        let temp = TempDir::new().unwrap();
        let source = temp.path().join("source");
        std::fs::create_dir_all(source.join("empty")).unwrap();
        std::fs::write(source.join("input"), "same").unwrap();
        let old = filetime::FileTime::from_unix_time(1_600_000_000, 123_456_700);
        for name in ["input", "empty", ""] {
            filetime::set_file_mtime(source.join(name), old).unwrap();
        }
        let destination = temp.path().join("destination");
        copy_dir_recursive(&source, &destination).unwrap();
        for name in ["input", "empty", ""] {
            assert_eq!(
                std::fs::metadata(destination.join(name))
                    .unwrap()
                    .modified()
                    .unwrap(),
                std::fs::metadata(source.join(name))
                    .unwrap()
                    .modified()
                    .unwrap(),
                "{name}"
            );
        }
    }

    #[test]
    fn relocation_keeps_a_read_only_files_time_and_permissions() {
        let temp = TempDir::new().unwrap();
        let source = temp.path().join("source");
        std::fs::create_dir(&source).unwrap();
        let file = source.join("input");
        std::fs::write(&file, "same").unwrap();
        filetime::set_file_mtime(&file, filetime::FileTime::from_unix_time(1_600_000_000, 0))
            .unwrap();
        let mut permissions = std::fs::metadata(&file).unwrap().permissions();
        permissions.set_readonly(true);
        std::fs::set_permissions(&file, permissions).unwrap();
        let destination = temp.path().join("destination");
        copy_dir_recursive(&source, &destination).unwrap();
        let copied = std::fs::metadata(destination.join("input")).unwrap();
        assert!(copied.permissions().readonly());
        assert_eq!(
            copied.modified().unwrap(),
            std::fs::metadata(&file).unwrap().modified().unwrap()
        );
        remove_tree(temp.path()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn copy_dir_recursive_preserves_symlinks() {
        let base = std::env::temp_dir().join(format!("kb-copylink-{}", std::process::id()));
        let src = base.join("src");
        let dst = base.join("dst");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("real.txt"), b"real").unwrap();
        std::os::unix::fs::symlink("real.txt", src.join("link.txt")).unwrap();
        let old = filetime::FileTime::from_unix_time(1_600_000_000, 123_456_700);
        filetime::set_symlink_file_times(src.join("link.txt"), old, old).unwrap();

        copy_dir_recursive(&src, &dst).unwrap();
        assert_eq!(
            filetime::FileTime::from_last_modification_time(
                &std::fs::symlink_metadata(dst.join("link.txt")).unwrap()
            ),
            old
        );

        let copied = dst.join("link.txt");
        assert!(
            std::fs::symlink_metadata(&copied)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            std::fs::read_link(copied).unwrap(),
            PathBuf::from("real.txt")
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn clone_worktrees_pull_makes_both_commits_checkoutable() {
        use std::process::Command;
        let tmp = tempfile::tempdir().unwrap();
        let upstream = tmp.path().join("upstream");
        std::fs::create_dir_all(&upstream).unwrap();
        let git = |args: &[&str], cwd: &std::path::Path| {
            let ok = Command::new("git")
                .args(args)
                .current_dir(cwd)
                .status()
                .unwrap()
                .success();
            assert!(ok, "git {:?} failed", args);
        };
        git(&["init", "-q"], &upstream);
        git(&["config", "user.email", "t@t"], &upstream);
        git(&["config", "user.name", "t"], &upstream);
        git(&["config", "--local", "commit.gpgSign", "false"], &upstream);
        std::fs::write(upstream.join("f"), "a").unwrap();
        git(&["add", "."], &upstream);
        git(&["commit", "-qm", "a"], &upstream);
        let sha_a = rev_parse(&upstream, "HEAD");
        std::fs::write(upstream.join("f"), "b").unwrap();
        git(&["commit", "-aqm", "b"], &upstream);
        let sha_b = rev_parse(&upstream, "HEAD");

        let clone_ref = tmp.path().join("ref");
        let clone_a = tmp.path().join("clone-a");
        clone_worktrees_pull(
            upstream.to_str().unwrap(),
            &sha_a,
            &sha_b,
            &clone_ref,
            &clone_a,
        )
        .unwrap();

        // clone-a starts at ref A ...
        assert_eq!(std::fs::read_to_string(clone_a.join("f")).unwrap(), "a");
        // ... and ref B is fetched, so a same-worktree checkout to it works offline.
        let ok = Command::new("git")
            .args([
                "-C",
                clone_a.to_str().unwrap(),
                "checkout",
                "--detach",
                &sha_b,
            ])
            .status()
            .unwrap()
            .success();
        assert!(ok);
        assert_eq!(std::fs::read_to_string(clone_a.join("f")).unwrap(), "b");
    }

    #[test]
    fn clone_worktrees_accepts_a_full_commit_sha() {
        use std::process::Command;
        let tmp = tempfile::tempdir().unwrap();
        let upstream = tmp.path().join("upstream");
        std::fs::create_dir_all(&upstream).unwrap();
        let git = |args: &[&str], cwd: &std::path::Path| {
            let ok = Command::new("git")
                .args(args)
                .current_dir(cwd)
                .status()
                .unwrap()
                .success();
            assert!(ok, "git {args:?} failed");
        };
        git(&["init", "-q"], &upstream);
        git(&["config", "user.email", "t@t"], &upstream);
        git(&["config", "user.name", "t"], &upstream);
        git(&["config", "--local", "commit.gpgSign", "false"], &upstream);
        std::fs::write(upstream.join("f"), "pinned").unwrap();
        git(&["add", "."], &upstream);
        git(&["commit", "-qm", "pinned"], &upstream);
        let sha = rev_parse(&upstream, "HEAD");
        // A later commit exists on the branch tip: checking out the pinned SHA
        // (not the tip) is the whole point of pinning by commit.
        std::fs::write(upstream.join("f"), "moved on").unwrap();
        git(&["commit", "-aqm", "moved on"], &upstream);

        let clone_ref = tmp.path().join("ref");
        let clone_a = tmp.path().join("clone-a");
        let clone_b = tmp.path().join("clone-b");
        clone_worktrees(
            upstream.to_str().unwrap(),
            &sha,
            &clone_ref,
            &clone_a,
            &clone_b,
        )
        .unwrap();

        for clone in [&clone_a, &clone_b] {
            assert_eq!(
                std::fs::read_to_string(clone.join("f")).unwrap(),
                "pinned",
                "{} must be at the pinned commit, not the branch tip",
                clone.display()
            );
        }
    }

    #[test]
    fn full_commit_sha_is_told_apart_from_a_tag() {
        assert!(is_full_commit_sha(
            "797e8a9bca276c1c9f9f738d2a20f484fa4eea9d"
        ));
        // Short SHAs are not fetchable-by-SHA, so they must NOT take that path.
        assert!(!is_full_commit_sha("797e8a9"));
        assert!(!is_full_commit_sha("0.99.0"));
        assert!(!is_full_commit_sha("FIREFOX_151_0_RELEASE"));
        // 40 chars, but not hex.
        assert!(!is_full_commit_sha(&"z".repeat(40)));
    }

    fn rev_parse(dir: &std::path::Path, r: &str) -> String {
        let out = std::process::Command::new("git")
            .args(["-C", dir.to_str().unwrap(), "rev-parse", r])
            .output()
            .unwrap();
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    }
}
