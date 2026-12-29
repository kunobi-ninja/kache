use anyhow::Result;
use kache_fs::atomic::{self, ReplaceError};
use std::path::Path;

pub(crate) use atomic::TRANSIENT_ATTEMPTS;
pub use atomic::{fsync_dir, fsync_file};
pub(crate) use atomic::{is_transient_rename_error, remove_file_robust, retry_transient};

// Keep the store's retry budget stable across filesystem crate updates.
const _: () = assert!(TRANSIENT_ATTEMPTS == 10);

fn into_store_error(error: ReplaceError<anyhow::Error>) -> anyhow::Error {
    match error {
        ReplaceError::Write(e) | ReplaceError::AfterFsync(e) => e,
        ReplaceError::Flush(e) => anyhow::Error::new(e).context("flushing temp file"),
        ReplaceError::Rename(e) => anyhow::Error::new(e).context("atomic rename"),
        ReplaceError::RenameAfterRetries(e) => {
            anyhow::Error::new(e).context("atomic rename failed after retries")
        }
        ReplaceError::DirectoryFlush(e) => e.into(),
    }
}

/// Publish the writer's file and return false if an allowed concurrent writer wins.
pub fn atomic_write_and_replace<F>(
    dest_path: &Path,
    allow_concurrent_winner: bool,
    write_fn: F,
) -> Result<bool>
where
    F: FnOnce(&Path) -> Result<()>,
{
    atomic_write_and_replace_with(dest_path, allow_concurrent_winner, write_fn, |_| Ok(()))
}

/// Run the hook after flushing the file and before renaming it.
pub fn atomic_write_and_replace_with<F, A>(
    dest_path: &Path,
    allow_concurrent_winner: bool,
    write_fn: F,
    after_fsync: A,
) -> Result<bool>
where
    F: FnOnce(&Path) -> Result<()>,
    A: FnOnce(&Path) -> Result<()>,
{
    atomic_write_and_replace_deferrable(
        dest_path,
        allow_concurrent_winner,
        write_fn,
        after_fsync,
        true,
    )
}

/// Skip both flushes when durability is deferred. The hook still runs before rename.
pub fn atomic_write_and_replace_deferrable<F, A>(
    dest_path: &Path,
    allow_concurrent_winner: bool,
    write_fn: F,
    after_fsync: A,
    durable: bool,
) -> Result<bool>
where
    F: FnOnce(&Path) -> Result<()>,
    A: FnOnce(&Path) -> Result<()>,
{
    atomic::replace_with(
        dest_path,
        allow_concurrent_winner,
        write_fn,
        after_fsync,
        durable,
        |parent| {
            let _ = fsync_dir(parent);
            Ok(())
        },
    )
    .map_err(into_store_error)
}

/// Replace the destination with these bytes, optionally deferring both flushes.
pub fn atomic_replace_deferrable(dest_path: &Path, bytes: &[u8], durable: bool) -> Result<()> {
    atomic_write_and_replace_deferrable(
        dest_path,
        false,
        |temp| Ok(std::fs::write(temp, bytes)?),
        |_| Ok(()),
        durable,
    )?;
    Ok(())
}

/// Replace the destination with these bytes and try to flush its directory.
pub fn atomic_replace(dest_path: &Path, bytes: &[u8]) -> Result<()> {
    atomic_replace_deferrable(dest_path, bytes, true)
}

/// Try to remove stale temporary files for this destination.
pub fn cleanup_temp_files(dir: &Path, prefix: &str, min_age: std::time::Duration) -> Result<()> {
    atomic::cleanup_temp_files(dir, prefix, min_age);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    #[test]
    fn contexts_keep_the_original_io_error() {
        let os_error = || io::Error::from_raw_os_error(32);
        for (error, context) in [
            (ReplaceError::Flush(os_error()), "flushing temp file"),
            (ReplaceError::Rename(os_error()), "atomic rename"),
            (
                ReplaceError::RenameAfterRetries(os_error()),
                "atomic rename failed after retries",
            ),
            (
                ReplaceError::Write(anyhow::Error::new(os_error()).context("writer")),
                "writer",
            ),
            (
                ReplaceError::AfterFsync(anyhow::Error::new(os_error()).context("hook")),
                "hook",
            ),
        ] {
            let err = into_store_error(error);
            assert_eq!(err.to_string(), context);
            assert_eq!(
                err.downcast_ref::<io::Error>().unwrap().raw_os_error(),
                Some(32)
            );
        }
        let err = into_store_error(ReplaceError::DirectoryFlush(os_error()));
        assert_eq!(
            err.downcast_ref::<io::Error>().unwrap().raw_os_error(),
            Some(32)
        );
    }

    #[test]
    fn byte_and_cleanup_adapters_forward_their_arguments() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("target");
        atomic_replace(&dest, b"first").unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"first");
        atomic_replace_deferrable(&dest, b"second", false).unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"second");
        let temp = dir.path().join(".target.1.2.tmp");
        std::fs::File::create(&temp)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH)
            .unwrap();
        cleanup_temp_files(dir.path(), "target", std::time::Duration::ZERO).unwrap();
        assert!(!temp.exists());
    }

    #[test]
    fn adapter_returns_publication_outcome_and_step_errors() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("target");
        let err = atomic_write_and_replace(&dest, false, |_| Ok(())).unwrap_err();
        assert_eq!(err.to_string(), "flushing temp file");
        assert_eq!(
            err.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::NotFound
        );
        let attempt = |allow| {
            atomic_write_and_replace_deferrable(&dest, allow, |_| Ok(()), |_| Ok(()), false)
        };
        assert_eq!(attempt(true).unwrap_err().to_string(), "atomic rename");
        assert!(atomic_write_and_replace(&dest, false, |p| Ok(std::fs::write(p, b"ok")?)).unwrap());
        assert!(!attempt(true).unwrap());
        assert_eq!(attempt(false).unwrap_err().to_string(), "atomic rename");
    }
}
