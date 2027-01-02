//! One locked receipt per rename. Cargo's markers may already be gone.
use std::fs::{self, File, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

const DIRECTORY: &str = "pending-target-removals";

#[derive(serde::Serialize, serde::Deserialize)]
struct Receipt {
    target: PathBuf,
    started: i64,
    inode: u64,
    created: Option<SystemTime>,
}

impl Receipt {
    fn aside(&self, token: &str) -> io::Result<PathBuf> {
        if !self.target.is_absolute() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let name = self.target.file_name().ok_or(io::ErrorKind::InvalidData)?;
        Ok(self.target.with_file_name(format!(
            ".{}.kache-removing-{}-{token}",
            name.to_string_lossy(),
            self.started
        )))
    }
}

pub(super) struct Pending {
    pub aside: PathBuf,
    receipt: Option<(PathBuf, File)>,
}

impl Pending {
    pub fn begin(
        cache: &Path,
        target: &Path,
        expected: crate::machine::PathIdentity,
        now: i64,
    ) -> Self {
        Self::record(cache, target, expected, now).unwrap_or_else(|error| {
            tracing::warn!("cannot record removal of {}: {error}", target.display());
            let name = target.file_name().unwrap_or_default().to_string_lossy();
            Self {
                aside: target.with_file_name(format!(
                    ".{name}.kache-removing-{}-{now}",
                    std::process::id()
                )),
                receipt: None,
            }
        })
    }

    fn record(
        cache: &Path,
        target: &Path,
        expected: crate::machine::PathIdentity,
        now: i64,
    ) -> io::Result<Self> {
        let dir = cache.join(DIRECTORY);
        fs::create_dir_all(&dir)?;
        check_owner(&fs::symlink_metadata(&dir)?)?;
        let receipt = Receipt {
            target: std::path::absolute(target)?,
            started: now,
            inode: expected.inode,
            created: fs::symlink_metadata(target)?.created().ok(),
        };
        let mut random = [0; 16];
        getrandom::fill(&mut random).map_err(io::Error::other)?;
        let token = hex::encode(random);
        let aside = receipt.aside(&token)?;
        let path = dir.join(token);
        let file = tempfile::NamedTempFile::new_in(&dir)?;
        serde_json::to_writer(&file, &receipt)?;
        file.as_file().sync_all()?;
        // Publish only after locking, so recovery cannot race the rename.
        file.as_file().try_lock()?;
        let lock = file.persist_noclobber(&path)?;
        if let Err(error) =
            kache_fs::atomic::fsync_dir(&dir).and_then(|_| kache_fs::atomic::fsync_dir(cache))
        {
            let _ = fs::remove_file(&path);
            return Err(error);
        }
        Ok(Self {
            aside,
            receipt: Some((path, lock)),
        })
    }

    pub fn forget(self) {
        if let Some((path, _lock)) = self.receipt
            && let Err(error) = fs::remove_file(&path)
        {
            tracing::warn!("cannot forget removal {}: {error}", path.display());
        }
    }
}

fn check_owner(meta: &fs::Metadata) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: geteuid takes no arguments.
        if meta.uid() != unsafe { libc::geteuid() } {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    if meta.is_symlink() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(())
}

fn recover(entry: fs::DirEntry, preview: bool) -> io::Result<Option<PathBuf>> {
    let path = entry.path();
    let token = entry.file_name();
    let token = token.to_string_lossy();
    if hex::decode_to_slice(token.as_bytes(), &mut [0; 16]).is_err()
        || !entry.file_type()?.is_file()
    {
        return Ok(None);
    }
    let file = File::options().read(true).write(true).open(&path)?;
    check_owner(&file.metadata()?)?;
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(None),
        Err(TryLockError::Error(error)) => return Err(error),
    }
    let receipt: Receipt = serde_json::from_reader(&file)?;
    let aside = receipt.aside(&token)?;
    if !aside.try_exists()? {
        if !preview {
            fs::remove_file(path)?;
        }
        return Ok(None);
    }
    let meta = fs::symlink_metadata(&aside)?;
    check_owner(&meta)?;
    let id = kache_fs::directory_identity(&aside)?;
    if (id.ino, meta.created().ok()) != (receipt.inode, receipt.created) {
        return Err(io::Error::other("renamed directory changed"));
    }
    if super::keep_renamed_target(&aside) {
        return Ok(None);
    }
    if !preview {
        // The process check can take time. Recheck the path before deleting.
        if kache_fs::directory_identity(&aside)? != id {
            return Err(io::Error::other("renamed directory changed during cleanup"));
        }
        fs::remove_dir_all(&aside)?;
        if let Err(error) = fs::remove_file(path) {
            tracing::warn!("cannot forget removal of {}: {error}", aside.display());
        }
        tracing::info!("finished removing {}", aside.display());
    }
    Ok(Some(aside))
}

pub(crate) fn finish(cache: &Path, preview: bool) -> Vec<PathBuf> {
    finish_until(cache, preview, None)
}

pub(crate) fn finish_until(
    cache: &Path,
    preview: bool,
    deadline: Option<std::time::Instant>,
) -> Vec<PathBuf> {
    let dir = cache.join(DIRECTORY);
    if matches!(dir.try_exists(), Ok(false)) {
        return Vec::new();
    }
    let entries = match fs::symlink_metadata(&dir)
        .and_then(|meta| check_owner(&meta))
        .and_then(|_| fs::read_dir(&dir))
    {
        Ok(entries) => entries,
        Err(error) => {
            tracing::warn!("cannot read {}: {error}", dir.display());
            return Vec::new();
        }
    };
    let mut finished = Vec::new();
    for entry in entries {
        if super::past_deadline(deadline) {
            break;
        }
        match entry.and_then(|entry| recover(entry, preview)) {
            Ok(Some(path)) => finished.push(path),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!("cannot finish target removal in {}: {error}", dir.display());
            }
        }
    }
    finished
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn check_owner_refuses_a_symlink() {
        let root = tempfile::tempdir().unwrap();
        let link = root.path().join("link");
        std::os::unix::fs::symlink(root.path(), &link).unwrap();
        let meta = fs::symlink_metadata(link).unwrap();
        assert_eq!(
            check_owner(&meta).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn check_owner_refuses_a_root_owned_directory() {
        // SAFETY: geteuid takes no arguments.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let meta = fs::metadata("/").unwrap();
        assert_eq!(
            check_owner(&meta).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}
