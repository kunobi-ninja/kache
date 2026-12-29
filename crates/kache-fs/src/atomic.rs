//! Atomic replacement using a temporary file beside the destination.

use std::fs;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

static ATOMIC_TMP_NONCE: AtomicU64 = AtomicU64::new(0);

/// Flush directory entries so a rename survives a crash.
#[cfg(unix)]
pub fn fsync_dir(dir: &Path) -> io::Result<()> {
    fs::File::open(dir)?.sync_all()
}
/// Directory flushing is a no-op outside Unix.
#[cfg(not(unix))]
pub fn fsync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

/// Flush the file contents to disk.
/// On Windows, FlushFileBuffers requires write access.
pub fn fsync_file(path: &Path) -> io::Result<()> {
    #[cfg(windows)]
    let file = fs::OpenOptions::new().write(true).open(path)?;
    #[cfg(not(windows))]
    let file = fs::File::open(path)?;
    file.sync_all()
}

/// Return whether Windows reported access denied or a sharing violation.
pub fn is_transient_rename_error(e: &io::Error) -> bool {
    #[cfg(windows)]
    {
        matches!(e.raw_os_error(), Some(5) | Some(32))
    }
    #[cfg(not(windows))]
    {
        let _ = e;
        false
    }
}

/// Backoff before the next rename retry: 1, 2, 4, … ms capped at 64 ms
/// (≈0.3 s total across the retry budget), bounding how long a wedged Windows
/// destination can delay a write.
fn rename_backoff_ms(attempt: u32) -> u64 {
    (1u64 << attempt.min(6)).min(64)
}

/// Maximum number of attempts, including the first call.
pub const TRANSIENT_ATTEMPTS: u32 = 10;

/// Whether this error should be slept out and tried again. Split from the
/// loop so a `true` match-guard mutant cannot hang: the `for` bound below
/// still stops, and tests of this helper reject `true` / `||` directly.
fn should_retry_transient(transient: bool, attempt: u32) -> bool {
    transient && attempt + 1 < TRANSIENT_ATTEMPTS
}

/// Retry transient failures with capped exponential backoff.
/// Use [`is_transient_rename_error`] for Windows sharing conflicts.
pub fn retry_transient<T>(
    mut op: impl FnMut() -> io::Result<T>,
    is_transient: impl Fn(&io::Error) -> bool,
) -> io::Result<T> {
    let mut last_err = None;
    for attempt in 0..TRANSIENT_ATTEMPTS {
        match op() {
            Ok(value) => return Ok(value),
            Err(e) if should_retry_transient(is_transient(&e), attempt) => {
                std::thread::sleep(std::time::Duration::from_millis(rename_backoff_ms(attempt)));
                last_err = Some(e);
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err.expect("retry_transient records an error before the budget is spent"))
}

/// Remove a file, clearing its read-only flag if needed outside Unix.
/// Unix leaves permissions intact for other hard links.
pub fn remove_file_robust(path: &Path) -> io::Result<()> {
    #[cfg(not(unix))]
    if let Ok(meta) = fs::metadata(path) {
        let mut perms = meta.permissions();
        if perms.readonly() {
            // Not compiled on Unix, where this would make the file world writable.
            #[allow(clippy::permissions_set_readonly_false)]
            perms.set_readonly(false);
            let _ = fs::set_permissions(path, perms);
        }
    }
    fs::remove_file(path)
}

/// The step that failed during replacement, with the original error.
#[derive(Debug)]
pub enum ReplaceError<E> {
    /// The writer failed to populate the temporary file.
    Write(E),
    /// The temporary file could not be flushed.
    Flush(io::Error),
    /// The caller's hook failed before publication.
    AfterFsync(E),
    /// The rename failed with a permanent error.
    Rename(io::Error),
    /// The final rename attempt failed.
    RenameAfterRetries(io::Error),
    /// The parent directory could not be flushed after publication.
    DirectoryFlush(io::Error),
}

/// Replace a file with these bytes and flush the file and its parent directory.
/// A directory flush failure leaves the new file in place.
pub fn atomic_replace(dest: &Path, bytes: &[u8]) -> Result<(), ReplaceError<io::Error>> {
    replace_with(
        dest,
        false,
        |temp| fs::write(temp, bytes),
        |_| Ok(()),
        true,
        |parent| fsync_dir(named_dir(parent)),
    )?;
    Ok(())
}

/// The parent of a bare file name is empty, which cannot be opened.
fn named_dir(parent: &Path) -> &Path {
    if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    }
}

/// Write a sibling file, run `after_fsync` before rename, and return false for an allowed concurrent winner.
/// With `durable` set, flush before the hook and call `sync_dir` after either writer wins.
pub fn replace_with<E>(
    dest_path: &Path,
    allow_concurrent_winner: bool,
    write_fn: impl FnOnce(&Path) -> Result<(), E>,
    after_fsync: impl FnOnce(&Path) -> Result<(), E>,
    durable: bool,
    sync_dir: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<bool, ReplaceError<E>> {
    let nonce = ATOMIC_TMP_NONCE.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let file_name = dest_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("file");
    let temp_path = dest_path.with_file_name(format!(".{file_name}.{pid}.{nonce}.tmp"));

    let res = (|| {
        write_fn(&temp_path).map_err(ReplaceError::Write)?;
        if durable {
            fsync_file(&temp_path).map_err(ReplaceError::Flush)?;
        }
        after_fsync(&temp_path).map_err(ReplaceError::AfterFsync)
    })();

    if let Err(e) = res {
        let _ = remove_file_robust(&temp_path);
        return Err(e);
    }

    // Preserve the destination's permissions so atomic replacement does not widen them.
    // Setting permissions is best-effort (e.g. read-only mounts or filesystem limitations).
    if let Ok(meta) = fs::metadata(dest_path) {
        let _ = fs::set_permissions(&temp_path, meta.permissions());
    }

    let replaced = publish(
        &temp_path,
        dest_path,
        allow_concurrent_winner,
        is_transient_rename_error,
        std::thread::sleep,
    )?;
    if durable && let Some(parent) = dest_path.parent() {
        sync_dir(parent).map_err(ReplaceError::DirectoryFlush)?;
    }
    Ok(replaced)
}

fn publish<E>(
    temp: &Path,
    dest: &Path,
    allow_concurrent_winner: bool,
    is_transient: impl Fn(&io::Error) -> bool,
    sleep: impl Fn(std::time::Duration),
) -> Result<bool, ReplaceError<E>> {
    let winner = || allow_concurrent_winner && dest.is_file();
    let mut last_err = None;
    for attempt in 0..TRANSIENT_ATTEMPTS {
        let Err(e) = fs::rename(temp, dest) else {
            return Ok(true);
        };
        if winner() {
            let _ = remove_file_robust(temp);
            return Ok(false);
        }
        if dest.is_dir() || !is_transient(&e) {
            let _ = remove_file_robust(temp);
            return Err(ReplaceError::Rename(e));
        }
        last_err = Some(e);
        sleep(std::time::Duration::from_millis(rename_backoff_ms(attempt)));
    }

    let _ = remove_file_robust(temp);
    if winner() {
        return Ok(false);
    }
    Err(ReplaceError::RenameAfterRetries(
        last_err.expect("each failed rename records an error"),
    ))
}

/// Try to remove temporary files matching `.{prefix}.*.tmp` older than `min_age`.
pub fn cleanup_temp_files(dir: &Path, prefix: &str, min_age: std::time::Duration) {
    if let Ok(entries) = fs::read_dir(dir) {
        let now = std::time::SystemTime::now();
        let expected_prefix = format!(".{prefix}.");
        for entry in entries.flatten() {
            let path = entry.path();
            if let Some(name) = path.file_name().and_then(|n| n.to_str())
                && name.starts_with(&expected_prefix)
                && name.ends_with(".tmp")
                && let Ok(meta) = entry.metadata()
                && let Ok(modified) = meta.modified()
                && let Ok(age) = now.duration_since(modified)
                && is_stale(age, min_age)
            {
                let _ = remove_file_robust(&path);
            }
        }
    }
}

fn is_stale(age: std::time::Duration, min_age: std::time::Duration) -> bool {
    age > min_age
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;

    #[test]
    fn rename_backoff_ms_caps_at_64() {
        assert_eq!(rename_backoff_ms(0), 1);
        assert_eq!(rename_backoff_ms(1), 2);
        assert_eq!(rename_backoff_ms(5), 32);
        assert_eq!(rename_backoff_ms(6), 64);
        assert_eq!(rename_backoff_ms(9), 64);
        assert_eq!(rename_backoff_ms(u32::MAX), 64);
    }

    #[test]
    fn is_transient_rename_error_only_flags_windows_race_codes() {
        use std::io::Error;
        let access_denied = Error::from_raw_os_error(5);
        let sharing_violation = Error::from_raw_os_error(32);
        let other = Error::from_raw_os_error(2);
        #[cfg(windows)]
        {
            assert!(is_transient_rename_error(&access_denied));
            assert!(is_transient_rename_error(&sharing_violation));
            assert!(!is_transient_rename_error(&other));
        }
        #[cfg(not(windows))]
        {
            assert!(!is_transient_rename_error(&access_denied));
            assert!(!is_transient_rename_error(&sharing_violation));
            assert!(!is_transient_rename_error(&other));
        }
    }

    /// A success and a non-transient failure both settle on the first call.
    ///
    /// Off Windows this is the whole behaviour, since no error classifies as
    /// transient there: the retry must never turn a real fault into a delay.
    #[test]
    fn retry_transient_does_not_retry_a_settled_outcome() {
        let mut calls = 0;
        let value = retry_transient(
            || {
                calls += 1;
                Ok::<_, std::io::Error>(7)
            },
            is_transient_rename_error,
        )
        .unwrap();
        assert_eq!((value, calls), (7, 1));

        let mut calls = 0;
        let err = retry_transient(
            || {
                calls += 1;
                Err::<(), _>(std::io::Error::from_raw_os_error(2))
            },
            is_transient_rename_error,
        )
        .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(2));
        assert_eq!(calls, 1, "a non-transient error must not be retried");
    }

    /// A delete-pending destination clears on its own, so the retry has to
    /// outlast it and then return the eventual success.
    ///
    /// Drives [`retry_transient`] with an always-transient classifier: the
    /// real one is a compile-time `false` off Windows, which would
    /// leave this asserting nothing on most runners.
    #[test]
    fn retry_transient_waits_out_a_transient_failure() {
        let mut calls = 0;
        let value = retry_transient(
            || {
                calls += 1;
                if calls < 3 {
                    return Err(std::io::Error::from_raw_os_error(5));
                }
                Ok(calls)
            },
            |_| true,
        )
        .unwrap();
        assert_eq!((value, calls), (3, 3));
    }

    /// A state that never clears is a real failure, and the budget is what
    /// keeps it from hanging: the last attempt's error surfaces, after exactly
    /// the budgeted number of tries. The exact count is the assertion that
    /// pins the bound, off by one either way and this fails.
    #[test]
    fn retry_transient_gives_up_after_exactly_its_budget() {
        let mut calls: u32 = 0;
        let err = retry_transient(
            || {
                calls += 1;
                Err::<(), _>(std::io::Error::from_raw_os_error(32))
            },
            |_| true,
        )
        .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(32));
        assert_eq!(calls, 10);
    }

    #[test]
    fn should_retry_transient_requires_a_transient_error_inside_the_budget() {
        assert!(should_retry_transient(true, 0));
        assert!(should_retry_transient(true, TRANSIENT_ATTEMPTS - 2));
        assert!(!should_retry_transient(true, TRANSIENT_ATTEMPTS - 1));
        assert!(!should_retry_transient(false, 0));
        assert!(!should_retry_transient(false, TRANSIENT_ATTEMPTS - 2));
    }

    /// A classifier that rejects the error settles on the first call even when
    /// the error carries a Windows race code. This is the whole behaviour off
    /// Windows, where nothing classifies as transient.
    #[test]
    fn retry_transient_respects_a_rejecting_classifier() {
        let mut calls = 0;
        let err = retry_transient(
            || {
                calls += 1;
                Err::<(), _>(std::io::Error::from_raw_os_error(5))
            },
            |_| false,
        )
        .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(5));
        assert_eq!(calls, 1);
    }

    /// With the real classifier it retries a Windows race code there and
    /// settles at once everywhere else.
    #[test]
    fn retry_transient_with_the_real_classifier_retries_only_on_windows() {
        let mut calls: u32 = 0;
        let err = retry_transient(
            || {
                calls += 1;
                Err::<(), _>(std::io::Error::from_raw_os_error(5))
            },
            is_transient_rename_error,
        )
        .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(5));
        #[cfg(windows)]
        assert_eq!(calls, 10);
        #[cfg(not(windows))]
        assert_eq!(calls, 1);
    }

    #[test]
    fn test_atomic_replace_writes_content_and_syncs() {
        let dir = TempDir::new("atomic");
        let dest = dir.path().join("dest.txt");

        atomic_replace(&dest, b"hello world").unwrap();
        assert_eq!(fs::read(&dest).unwrap(), b"hello world");
    }

    #[test]
    fn durable_replace_syncs_parent_after_publication() {
        let dir = TempDir::new("atomic");
        let dest = dir.path().join("intent.json");
        let observed = std::cell::Cell::new(false);

        replace_with(
            &dest,
            false,
            |temp| fs::write(temp, b"intent"),
            |_| Ok(()),
            true,
            |parent| {
                assert_eq!(parent, dir.path());
                assert_eq!(fs::read(&dest).unwrap(), b"intent");
                observed.set(true);
                Ok(())
            },
        )
        .unwrap();

        assert!(observed.get(), "directory sync must follow the rename");
    }

    #[test]
    fn durable_replace_propagates_directory_sync_failure() {
        let dir = TempDir::new("atomic");
        let dest = dir.path().join("intent.json");

        let error = replace_with(
            &dest,
            false,
            |temp| fs::write(temp, b"intent"),
            |_| Ok(()),
            true,
            |_| Err(io::Error::from_raw_os_error(13)),
        )
        .unwrap_err();

        assert!(matches!(error, ReplaceError::DirectoryFlush(e) if e.raw_os_error() == Some(13)));
        assert_eq!(
            fs::read(&dest).unwrap(),
            b"intent",
            "rename happens before the injected durability failure"
        );
    }

    #[test]
    #[cfg(unix)]
    fn test_atomic_replace_preserves_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new("atomic");
        let dest = dir.path().join("dest.txt");

        // Write initial file and set permissions to 0o600
        fs::write(&dest, b"initial").unwrap();
        fs::set_permissions(&dest, fs::Permissions::from_mode(0o600)).unwrap();

        // Do atomic replacement
        atomic_replace(&dest, b"new content").unwrap();

        // Verify content and that mode 0o600 was preserved
        assert_eq!(fs::read(&dest).unwrap(), b"new content");
        let meta = fs::metadata(&dest).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
    }

    #[test]
    fn test_cleanup_temp_files_only_removes_matching_stale_temps() {
        let dir = TempDir::new("atomic");

        // Pattern: .<prefix>.<pid>.<nonce>.tmp
        let temp_live = dir.path().join(".testfile.1234.0.tmp");
        let temp_stale = dir.path().join(".testfile.5678.1.tmp");
        let other_file = dir.path().join(".otherfile.1234.0.tmp");
        let unrelated = dir.path().join("unrelated.txt");

        fs::write(&temp_live, b"live temp").unwrap();
        fs::write(&temp_stale, b"stale temp").unwrap();
        fs::write(&other_file, b"other temp").unwrap();
        fs::write(&unrelated, b"unrelated").unwrap();

        // Adjust mtimes so only temp_stale and other_file are older than 5 minutes
        let stale_time = std::time::SystemTime::now() - std::time::Duration::from_secs(400);
        let wrong_suffix = dir.path().join(".testfile.1234.0.other");
        fs::write(&wrong_suffix, b"other").unwrap();
        for path in [&temp_stale, &other_file, &wrong_suffix] {
            fs::File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(stale_time)
                .unwrap();
        }

        let limit = std::time::Duration::from_secs(300);
        assert!(!is_stale(limit, limit));
        cleanup_temp_files(dir.path(), "testfile", limit);
        assert!(wrong_suffix.exists());

        // stale temp must be deleted
        assert!(!temp_stale.exists());
        // live temp must still exist (not old enough)
        assert!(temp_live.exists());
        // other temp must still exist (prefix is different)
        assert!(other_file.exists());
        // unrelated file must still exist
        assert!(unrelated.exists());
    }

    // Regression guard for #196: `fsync_file` must durably flush a freshly
    // written (writable) file. The bug was a read-only handle, fine for Unix
    // `fsync(2)`, but Windows `FlushFileBuffers` rejects it with
    // ERROR_ACCESS_DENIED, so every blob store failed ("flushing blob to disk").
    // Passes on Unix before and after; the real failing→passing signal is on
    // Windows, where the old read-only-handle form errored here.
    #[test]
    fn fsync_file_flushes_a_writable_blob() {
        let dir = TempDir::new("atomic");
        let blob = dir.path().join("blob.bin");
        fs::write(&blob, b"some bytes").unwrap();
        fsync_file(&blob).expect("fsync of a writable file must succeed on all platforms");
    }

    #[test]
    fn fsync_dir_succeeds_on_a_real_directory() {
        #[cfg(unix)]
        assert!(fsync_dir(Path::new("")).is_err());
        // On Unix this exercises the open+sync_all path; elsewhere it's a no-op.
        let dir = TempDir::new("atomic");
        fsync_dir(dir.path()).expect("fsync of a directory must not error");
    }

    #[test]
    fn the_parent_of_a_bare_file_name_is_the_current_directory() {
        assert_eq!(
            named_dir(Path::new("name").parent().unwrap()),
            Path::new(".")
        );
        assert_eq!(named_dir(Path::new("dir")), Path::new("dir"));
    }

    #[test]
    fn callbacks_fail_before_publication_and_leave_no_temp() {
        let dir = TempDir::new("atomic");
        let dest = dir.path().join("target");
        let mut names = Vec::new();
        for fail_write in [true, false] {
            let result = replace_with(
                &dest,
                false,
                |temp| {
                    assert_eq!(temp.parent(), Some(dir.path()));
                    let name = temp.file_name().unwrap().to_str().unwrap();
                    let prefix = format!(".target.{}.", std::process::id());
                    let nonce = name
                        .strip_prefix(&prefix)
                        .unwrap()
                        .strip_suffix(".tmp")
                        .unwrap();
                    names.push(nonce.parse::<u64>().unwrap());
                    fs::write(temp, b"partial").unwrap();
                    if fail_write { Err(1) } else { Ok(()) }
                },
                |_| Err(2),
                true,
                |_| panic!("unpublished"),
            );
            if fail_write {
                assert!(matches!(result, Err(ReplaceError::Write(1))));
            } else {
                assert!(matches!(result, Err(ReplaceError::AfterFsync(2))));
            }
            assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
        }
        assert_ne!(names[0], names[1]);
    }

    #[test]
    fn deferred_write_skips_both_flushes() {
        let dir = TempDir::new("atomic");
        let dest = dir.path().join("target");
        assert!(
            replace_with(
                &dest,
                false,
                |_| Ok(()),
                |temp| fs::write(temp, b"hook"),
                false,
                |_| panic!("deferred"),
            )
            .unwrap()
        );
        assert_eq!(fs::read(&dest).unwrap(), b"hook");
    }

    #[test]
    fn missing_temp_distinguishes_flush_from_rename_and_lost_race() {
        let dir = TempDir::new("atomic");
        let dest = dir.path().join("target");
        fs::write(&dest, b"winner").unwrap();
        let error = replace_with(
            &dest,
            true,
            |_| Ok::<_, ()>(()),
            |_| panic!("flush must fail first"),
            true,
            fsync_dir,
        )
        .unwrap_err();
        assert!(matches!(error, ReplaceError::Flush(e) if e.kind() == io::ErrorKind::NotFound));

        let attempt = |allow| {
            replace_with(
                &dest,
                allow,
                |temp| fs::write(temp, b"loser"),
                |temp| fs::remove_file(temp),
                true,
                |_| Err(io::Error::from_raw_os_error(13)),
            )
        };
        assert!(matches!(attempt(false), Err(ReplaceError::Rename(_))));
        assert!(matches!(
            attempt(true),
            Err(ReplaceError::DirectoryFlush(_))
        ));
        assert_eq!(fs::read(&dest).unwrap(), b"winner");
        fs::remove_file(&dest).unwrap();
        assert!(matches!(attempt(true), Err(ReplaceError::Rename(_))));
    }

    #[test]
    fn directory_obstruction_stops_retries_and_removes_temp() {
        let dir = TempDir::new("atomic");
        let dest = dir.path().join("target");
        fs::create_dir(&dest).unwrap();
        let temp = dir.path().join("temp");
        fs::write(&temp, b"data").unwrap();
        let result = publish::<()>(&temp, &dest, true, |_| true, |_| panic!("directory"));
        assert!(matches!(result, Err(ReplaceError::Rename(_))));
        assert!(!temp.exists());
    }

    #[test]
    fn publish_waits_after_the_last_attempt_then_checks_for_a_winner() {
        use std::cell::RefCell;
        let dir = TempDir::new("atomic");
        for winner in [false, true] {
            let temp = dir.path().join("temp");
            let dest = dir.path().join("target");
            let waits = RefCell::new(Vec::new());
            let result = publish::<()>(
                &temp,
                &dest,
                true,
                |_| true,
                |delay| {
                    let mut waits = waits.borrow_mut();
                    waits.push(delay.as_millis());
                    if waits.len() == 10 {
                        fs::write(&temp, b"leftover").unwrap();
                        if winner {
                            fs::write(&dest, b"winner").unwrap();
                        }
                    }
                },
            );
            assert_eq!(*waits.borrow(), [1, 2, 4, 8, 16, 32, 64, 64, 64, 64]);
            assert!(!temp.exists());
            if winner {
                assert!(!result.unwrap());
            } else {
                assert!(
                    matches!(result, Err(ReplaceError::RenameAfterRetries(e)) if e.raw_os_error().is_some())
                );
            }
        }
    }
}
