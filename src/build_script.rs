//! Build-script execution cache.
//!
//! Cargo runs a package's build script whenever its target directory has no
//! fresh result for it, which on a CI runner is every build. Compiling the
//! script is already cached like any other unit, but *running* it is not, and
//! a `cc`-driven script pays the `cc` crate's polling overhead per object
//! whether or not the compile behind it was a cache hit. This module caches
//! the run itself.
//!
//! The rustc wrapper, after producing a `build_script_*` binary, moves it aside
//! and installs a launcher at Cargo's expected path. Cargo runs the launcher;
//! it starts kache in build-script mode with the preserved binary beside it.
//! On Windows this happens only with executable caching enabled.
//! The launcher is a native program (`launcher/build_script.rs`, compiled by
//! kache's build script), not a shell script: a shell drops environment
//! variables whose names are not shell identifiers, and Cargo's `DEP_*`
//! metadata variables can be spelled that way.
//! kache then restores `OUT_DIR`, the files the script named under the target
//! directory outside `OUT_DIR`, and the script's stdout/stderr when the run's
//! inputs match a recorded run. Otherwise it runs the real script and records
//! the result.
//!
//! The inputs include the ones Cargo uses to decide whether a script must
//! rerun: the script binary, the environment Cargo provides, and the
//! `rerun-if-changed` / `rerun-if-env-changed` declarations the script made on
//! its previous run. A script that declares nothing depends on its whole
//! package directory, exactly as in Cargo. Named link inputs outside target
//! also key the run: a fresh home can lack libraries the previous run found
//! or downloaded. Runs stay local unless the operator configures an immutable build image
//! and syncs eligible runs to a remote. A local miss is restored from
//! `readonly_store` when that store has the run; the read-only store is not
//! written.
//!
//! The named files are the link search paths and `-L` flags in the script's
//! stdout. A directory Cargo fills itself (`deps`, `incremental`, `build`,
//! `.fingerprint`, `examples`) is not part of the run, and a path outside the
//! target directory is left where it is and its contents key the run. Those
//! stored files share `OUT_DIR`'s size
//! cap. When they do not fit, the run is not recorded and a later checkout
//! runs the script.

use crate::args::RustcArgs;
use crate::cache_key::FileHashStats;
use crate::compiler_store::StoreHashExt as _;
use crate::config::Config;
use crate::events::EventResult;
use crate::store::{EntryMeta, Store, StorePutResult};
use crate::wrapper::EventInputs;
use anyhow::{Context, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;

pub(crate) mod declarations;
mod external;
mod git;
mod hermetic;
pub(crate) mod image;
pub(crate) mod inputs;
pub(crate) mod leftovers;
pub(crate) mod macro_deps;
mod outside;
#[cfg(unix)]
pub(crate) mod repair;
mod restore;
mod rooted_links;

pub(crate) use hermetic::ConsumerOutDir;
use rooted_links::RootedSymlink;

use declarations::parse_declarations;
#[cfg(test)]
use inputs::input_state;
use inputs::{TREE_MEMO_DIR, declared_input_files, declared_input_state, input_state_as};
#[cfg(all(test, unix))]
use inputs::{tree_digest_memo, tree_stamp};

/// Set by the launcher to the path Cargo invoked, which is where the preserved
/// binary lives beside.
pub const SHIM_PATH_ENV: &str = "KACHE_BUILD_SCRIPT_PATH";
/// `KACHE_BUILD_SCRIPT_CACHE=0` leaves build scripts uncached and installs no
/// launcher.
const ENABLE_ENV: &str = "KACHE_BUILD_SCRIPT_CACHE";
const REAL_SUFFIX: &str = ".kache-real";
const ACTION_SUFFIX: &str = ".kache-real.action";
/// Beside the launcher: the preserved script's file name, the pinned kache
/// relative to the profile directory, and the launcher's own directory's way
/// up to the profile directory (`../../`, or `../../../../` in Cargo's
/// per-unit layout), each NUL-terminated. The launcher reads it instead of
/// listing the directory.
pub(crate) const LAUNCH_RECORD: &str = ".kache-launch";
/// Beside the launcher: held while one install runs, so two wrappers that
/// restore the same build script at once install its launcher one at a time.
const INSTALL_LOCK: &str = ".kache-launch.lock";
pub(crate) const SHIM_DIR: &str = ".kache-build-script-shims";
/// The pinned kache's file name in its directory under [`SHIM_DIR`].
#[cfg(windows)]
pub(crate) const PINNED_KACHE: &str = "kache.exe";
#[cfg(not(windows))]
pub(crate) const PINNED_KACHE: &str = "kache";
/// The launcher binary for this target, built from `launcher/build_script.rs`
/// or, for Windows, `launcher/build_script_windows.rs`.
const LAUNCHER: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/build-script-launcher"));
// Version 1 could omit whitespace-padded Cargo declarations. Version 2 could
// call a run portable whose output named the checkout beside the package, or
// a root with its separators escaped.
const PREDICTION_SCHEMA: u32 = 3;
const PREDICTION_PREFIX: &str = "build-script:";
/// A v2 key could replay a search path in a sibling Cargo build unit without
/// restoring its library. Version 3 refuses those runs unless a dependency
/// handed down the path and keys the dependency contents. Version 4 keys
/// modification times of declared inputs too. Version 5 keys external native
/// link inputs, which a fresh container may not have.
const ACTION_KIND: &[u8] = b"kache-build-script-action-v5";
/// Marks a script binary that writes into its inputs on every run.
const UNSETTLED_PREFIX: &str = "unsettled:";
const MANIFEST_NAME: &str = "kache-build-script.json";
const OUT_PREFIX: &str = "out/";
pub(crate) const CRATE_NAME: &str = "build_script_run";
/// Non-empty files and symlinks together: each costs a manifest entry and a
/// restore.
const MAX_OUT_DIR_FILES: usize = 50_000;
const MAX_INPUT_FILES: usize = 100_000;

pub fn enabled() -> bool {
    !std::env::var_os(ENABLE_ENV).is_some_and(|value| value == "0" || value == "false")
}

pub fn is_shim_invocation() -> bool {
    std::env::var_os(SHIM_PATH_ENV).is_some()
}

/// The binary a build-script compilation produced, when `args` compiled one.
///
/// Cargo compiles `build.rs` as `--crate-name build_script_build --crate-type
/// bin`. Before 1.100 it writes `<profile>/build/<pkg>-<hash>/build_script_build-<hash>`,
/// then hardlinks that to `build-script-build` and runs it. From 1.100 it
/// writes and runs `<profile>/build/<pkg>/<hash>/out/build_script_build`.
pub fn compiled_build_script(args: &RustcArgs) -> Option<PathBuf> {
    build_script_output(args).filter(|path| path.is_file())
}

/// Where a build-script compilation writes its binary, decided from `args`
/// and Cargo's environment. `None` for every other compilation.
pub fn build_script_output(args: &RustcArgs) -> Option<PathBuf> {
    build_script_output_for(args, std::env::var_os("CARGO_BIN_NAME").is_some())
}

/// Build-script outputs that can receive a native launcher on this host.
/// Recognition uses the invocation snapshot and does not require an output yet.
pub(crate) fn is_launcher_compilation(args: &RustcArgs) -> bool {
    // With executable caching off, Windows link jobs bypass keying and storage.
    cfg!(any(unix, windows))
        && (!cfg!(windows) || args.emits_link())
        && build_script_output_for(
            args,
            args.invocation_env().var_os("CARGO_BIN_NAME").is_some(),
        )
        .is_some()
}

/// [`build_script_output`] with whether Cargo set `CARGO_BIN_NAME`. Cargo
/// sets it for a `[[bin]]` and never for a build script, and from 1.100 a
/// bin named `build-script-build` compiles under the same crate name into
/// the same kind of per-unit `out` directory as a build script.
fn build_script_output_for(args: &RustcArgs, cargo_bin: bool) -> Option<PathBuf> {
    let crate_name = args.crate_name.as_deref()?;
    if cargo_bin || !crate_name.starts_with("build_script_") || args.crate_types != ["bin"] {
        return None;
    }
    let out_dir = args.out_dir.as_deref()?;
    if !crate::cargo_layout::is_build_script_dir(out_dir) {
        return None;
    }
    let stem = crate::args::format_crate_output_stem(
        crate_name,
        args.extra_filename.as_deref().unwrap_or(""),
    );
    Some(out_dir.join(format!("{stem}{}", std::env::consts::EXE_SUFFIX)))
}

fn launcher_allowed(unix: bool, windows: bool, cache_executables: bool) -> bool {
    unix || (windows && cache_executables)
}

/// Install the launcher on Unix regardless of executable caching.
/// Windows requires executable caching.
///
/// Best-effort: any failure leaves the real binary where Cargo expects it and
/// the script simply runs uncached.
pub fn install_shim(args: &RustcArgs, cache_executables: bool, cache_dir: &Path) {
    if !enabled() || !launcher_allowed(cfg!(unix), cfg!(windows), cache_executables) {
        return;
    }
    let Some(executable) = compiled_build_script(args) else {
        return;
    };
    if let Err(error) = install(&executable, Some(&shared_engines(cache_dir))) {
        log_bypass(&error.context("installing the build-script launcher"));
    }
}

/// `engines` is [`shared_engines`] for the cache, where a profile that cannot
/// clone links its pinned kache (see [`stage_pin`]); `None` copies.
pub(crate) fn install(executable: &Path, engines: Option<&Path>) -> Result<()> {
    let directory = executable
        .parent()
        .context("build script has no parent directory")?;
    let _guard =
        lock_unit_directory(directory).context("locking the build-script launcher installation")?;
    // An earlier install already put the launcher here and preserved the
    // script. Preserving the launcher in its place would lose the script.
    if is_launcher(executable) {
        return Ok(());
    }
    let metadata = std::fs::metadata(executable)?;
    let modified = metadata.modified()?;
    let real = with_suffix(executable, REAL_SUFFIX);
    let action = with_suffix(executable, ACTION_SUFFIX);
    let record = executable
        .parent()
        .context("build script has no parent directory")?
        .join(LAUNCH_RECORD);
    let binary_hash = kache_store::file_hash::hash_file(executable)?;

    // The profile directory is what the launcher can reach relatively when
    // the target directory moves.
    let directory = executable
        .parent()
        .context("build script has no parent directory")?;
    let profile = crate::cargo_layout::build_script_dir_profile(directory)
        .context("build script is not under a Cargo profile directory")?;
    let to_profile = relative_to_ancestor(directory, profile)
        .context("build script is not below its profile directory")?;
    let kache = std::env::current_exe().context("locating the kache executable")?;
    let pinned = pin_kache(&kache, profile, engines)?;
    let relative = pinned
        .strip_prefix(profile)
        .context("pinned kache is outside the profile directory")?;

    std::fs::rename(executable, &real).context("preserving the build script")?;
    let installed = (|| -> Result<()> {
        std::fs::write(&action, &binary_hash)?;
        let real_name = real.file_name().context("preserved script has no name")?;
        std::fs::write(
            &record,
            [
                launch_record_field(real_name)?,
                b"\0",
                launch_record_field(relative.as_os_str())?,
                b"\0",
                to_profile.as_bytes(),
                b"\0",
            ]
            .concat(),
        )?;
        let temporary = with_suffix(executable, ".kache-launcher");
        std::fs::write(&temporary, LAUNCHER)?;
        kache_fs::set_writable_permissions(&temporary, true)?;
        // Cargo compares this path's mtime with its inputs when deciding
        // whether the compilation is fresh; keep the binary's.
        std::fs::OpenOptions::new()
            .write(true)
            .open(&temporary)?
            .set_times(std::fs::FileTimes::new().set_modified(modified))?;
        wait_for_no_writers(&temporary);
        std::fs::rename(&temporary, executable)?;
        Ok(())
    })();
    if let Err(error) = installed {
        let _ = std::fs::remove_file(&action);
        let _ = std::fs::remove_file(&record);
        let _ = std::fs::rename(&real, executable);
        return Err(error);
    }
    Ok(())
}

/// A name or path as the launcher reads it from its record. The Unix launcher
/// takes any bytes; the Windows one reads text.
fn launch_record_field(field: &OsStr) -> Result<&[u8]> {
    #[cfg(unix)]
    return Ok(std::os::unix::ffi::OsStrExt::as_bytes(field));
    #[cfg(not(unix))]
    field
        .to_str()
        .map(str::as_bytes)
        .context("the build-script launcher cannot read a path that is not Unicode")
}

/// Serialize installs before reading or replacing either executable.
/// An unavailable lock leaves the compiler's output untouched.
fn lock_unit_directory(directory: &Path) -> std::io::Result<std::fs::File> {
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(directory.join(INSTALL_LOCK))?;
    file.lock()?;
    Ok(file)
}

/// Freeze a build-script executable before a concurrent install can replace
/// its path with a launcher. Only these private bytes may enter the store.
pub(crate) fn stage_compiled_script(
    executable: &Path,
    temporary_directory: &Path,
) -> Result<tempfile::TempPath> {
    let mut staged = tempfile::Builder::new()
        .prefix("kache-build-script-artifact-")
        .tempfile_in(temporary_directory)
        .context("creating a private build-script artifact")?;
    if kache_fs::try_clone_extents_into(executable, staged.as_file()).is_err() {
        // Copy bytes without copying source permissions into the temporary directory.
        let mut input = std::fs::File::open(executable)
            .context("opening the compiled build script for its snapshot")?;
        let copied = std::io::copy(&mut input, staged.as_file_mut())
            .context("snapshotting the compiled build script")?;
        staged
            .as_file()
            .set_len(copied)
            .context("setting the compiled build-script snapshot length")?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        staged
            .as_file()
            .set_permissions(std::fs::Permissions::from_mode(0o700))
            .context("setting the private build-script snapshot mode")?;
    }
    anyhow::ensure!(
        !is_launcher(staged.path()),
        "the compiled build-script output is a launcher; refusing to cache it"
    );
    Ok(staged.into_temp_path())
}

/// Whether `path` holds this kache's launcher. The length is checked first,
/// so a build script, usually far larger, is never read.
fn is_launcher(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|metadata| metadata.len() == LAUNCHER.len() as u64)
        && std::fs::read(path).is_ok_and(|bytes| bytes == LAUNCHER)
}

/// `../` once for each level `ancestor` sits above `directory`.
fn relative_to_ancestor(directory: &Path, ancestor: &Path) -> Option<String> {
    let depth = directory.strip_prefix(ancestor).ok()?.components().count();
    Some("../".repeat(depth))
}

/// One copy of the running kache per profile directory, addressed by the
/// binary's identity so an upgrade pins a new copy and old launchers keep
/// working until the target directory is cleaned. Each profile owns its inode,
/// except that a filesystem without clones on Linux links the one copy in
/// `engines` (see [`stage_pin`]).
fn pin_kache(kache: &Path, profile: &Path, engines: Option<&Path>) -> Result<PathBuf> {
    // macOS current_exe can name a relative symlink. Copy its target.
    let kache = kache
        .canonicalize()
        .context("resolving the kache executable")?;
    let metadata = std::fs::metadata(&kache)?;
    let modified = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |time| time.as_nanos());
    let mut identity = blake3::Hasher::new();
    identity.update(kache.as_os_str().as_encoded_bytes());
    identity.update(&metadata.len().to_le_bytes());
    identity.update(&modified.to_le_bytes());
    let hex = identity.finalize().to_hex();
    let identity = &hex[..32];
    let directory = profile.join(SHIM_DIR).join(identity);
    let pinned = directory.join(PINNED_KACHE);
    let engine = engines.map(|engines| engines.join(identity).join(PINNED_KACHE));
    if pin_in_place(&pinned, engine.as_deref()) {
        return Ok(pinned);
    }
    std::fs::create_dir_all(&directory)?;
    let temporary = tempfile::TempDir::new_in(&directory)?;
    let staged = temporary.path().join(PINNED_KACHE);
    stage_pin(&kache, &staged, engine.as_deref(), true)?;
    wait_for_no_writers(&staged);
    // Replace old symlink pins atomically. Concurrent installers pin the same bytes.
    publish_pin(&staged, &pinned)?;
    Ok(pinned)
}

/// Move a staged pin into place.
#[cfg(not(windows))]
pub(crate) fn publish_pin(staged: &Path, pinned: &Path) -> std::io::Result<()> {
    std::fs::rename(staged, pinned)
}

/// Move a staged pin into place. Windows refuses to replace an executable
/// that is running, which is the pin of an installer that got here first.
#[cfg(windows)]
#[mutants::skip] // Compiled for Windows only; the mutation lane runs on Linux.
pub(crate) fn publish_pin(staged: &Path, pinned: &Path) -> std::io::Result<()> {
    std::fs::rename(staged, pinned).or_else(|error| accept_existing_pin(staged, pinned, error))
}

#[cfg(any(windows, test))]
fn accept_existing_pin(staged: &Path, pinned: &Path, error: std::io::Error) -> std::io::Result<()> {
    if independent_file(pinned)
        && std::fs::read(staged)
            .is_ok_and(|expected| std::fs::read(pinned).is_ok_and(|actual| actual == expected))
    {
        Ok(())
    } else {
        Err(error)
    }
}

/// A regular file that is no other name's hardlink.
pub(crate) fn independent_file(path: &Path) -> bool {
    let Ok(metadata) = std::fs::symlink_metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    let links = Some(std::os::unix::fs::MetadataExt::nlink(&metadata));
    #[cfg(not(unix))]
    let links = kache_fs::measure_file(path).ok().map(|file| file.nlink);
    metadata.is_file() && links == Some(1)
}

/// Where build-script pins on a filesystem without clones share one copy of
/// each kache engine: `<engines>/<identity>/kache`.
pub(crate) fn shared_engines(cache_dir: &Path) -> PathBuf {
    cache_dir.join("build-script-engines")
}

/// Whether the pin at `pinned` may stay: a regular file with its own inode,
/// or a link to `engine`, the shared copy for its identity.
pub(crate) fn pin_in_place(pinned: &Path, engine: Option<&Path>) -> bool {
    independent_file(pinned)
        || engine.is_some_and(|engine| {
            std::fs::symlink_metadata(pinned).is_ok_and(|metadata| metadata.is_file())
                && kache_fs::file_identity(engine)
                    .is_ok_and(|shared| kache_fs::file_identity(pinned).ok() == Some(shared))
        })
}

/// Put a runnable copy of `source` at `staged`, a new name in a private
/// directory. A clone gives the profile its own inode and shares the blocks.
/// Without clones, on Linux, link `engine`, the read-only copy every profile
/// of this identity shares, when it holds the bytes of `source`; with
/// `make_engine`, make it from `source` first if it is missing. Linux reports
/// the path a program was started from, so a build script running from one
/// target does not show another as in use (#1602). Otherwise copy.
pub(crate) fn stage_pin(
    source: &Path,
    staged: &Path,
    engine: Option<&Path>,
    make_engine: bool,
) -> std::io::Result<()> {
    #[cfg(not(target_os = "linux"))]
    let _ = (engine, make_engine);
    if kache_fs::try_reflink(source, staged).is_err() {
        #[cfg(target_os = "linux")]
        if let Some(engine) = engine
            && (!make_engine || shared_engine(source, engine).is_ok())
            && link_engine(source, engine, staged)
        {
            return Ok(());
        }
        kache_fs::copy_writable(source, staged, true)?;
    }
    kache_fs::set_writable_permissions(staged, true)
}

/// Link `staged` to `engine` and keep the link only if it is a regular file
/// with the bytes of `source`. The check reads the new link, so `engine`
/// replaced in the meantime, or a symbolic link, cannot slip through.
/// Whether it linked.
#[cfg(target_os = "linux")]
fn link_engine(source: &Path, engine: &Path, staged: &Path) -> bool {
    use kache_store::file_hash::hash_file;

    if std::fs::hard_link(engine, staged).is_err() {
        return false;
    }
    let same = std::fs::symlink_metadata(staged).is_ok_and(|metadata| metadata.is_file())
        && hash_file(staged).is_ok_and(|linked| hash_file(source).is_ok_and(|own| own == linked));
    if !same {
        let _ = std::fs::remove_file(staged);
    }
    same
}

/// Make sure `engine` holds a read-only, runnable copy of `source`. Creating
/// it removes the copies of other identities that no pin links any more.
#[cfg(target_os = "linux")]
fn shared_engine(source: &Path, engine: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    if std::fs::symlink_metadata(engine).is_ok_and(|metadata| metadata.is_file()) {
        return Ok(());
    }
    let directory = engine.parent().ok_or(std::io::ErrorKind::InvalidInput)?;
    std::fs::create_dir_all(directory)?;
    let temporary = tempfile::TempDir::new_in(directory)?;
    let staged = temporary.path().join(PINNED_KACHE);
    kache_fs::copy_writable(source, &staged, true)?;
    std::fs::set_permissions(&staged, std::fs::Permissions::from_mode(0o555))?;
    wait_for_no_writers(&staged);
    std::fs::rename(&staged, engine)?;
    let others = directory
        .parent()
        .and_then(|engines| std::fs::read_dir(engines).ok());
    for other in others.into_iter().flatten().flatten() {
        let path = other.path();
        if path != directory
            && other.file_type().is_ok_and(|kind| kind.is_dir())
            && std::fs::symlink_metadata(path.join(PINNED_KACHE))
                .is_ok_and(|metadata| metadata.is_file() && metadata.nlink() == 1)
        {
            let _ = std::fs::remove_file(path.join(PINNED_KACHE));
            let _ = std::fs::remove_dir(path);
        }
    }
    Ok(())
}

/// Longest [`wait_for_no_writers`] waits for children to drop a file.
#[cfg(target_os = "linux")]
const NO_WRITERS_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// Wait, at most [`NO_WRITERS_WAIT`], until no process holds `path` open for
/// writing; whether that was seen.
///
/// This process writes the launcher and the pinned kache and closes them, but
/// a child another thread forks meanwhile inherits each descriptor until it
/// execs, and Linux refuses to exec a file open for writing (ETXTBSY). The
/// daemon compiles for many builds at once and spawns compilers all the time,
/// so Cargo's run of a build script right after its compile could fail with
/// "Text file busy". A read lease is granted only while nobody has the file
/// open for writing: once one is, those children have exec'd or exited, and
/// with our own descriptors closed no new writer can come from here. Best
/// effort: a file system without leases, or the deadline, returns false.
#[cfg(target_os = "linux")]
fn wait_for_no_writers(path: &Path) -> bool {
    wait_for_no_writers_with(path, NO_WRITERS_WAIT, || {
        std::thread::sleep(std::time::Duration::from_micros(500));
    })
}

#[cfg(target_os = "linux")]
fn wait_for_no_writers_with(
    path: &Path,
    timeout: std::time::Duration,
    retry: impl FnMut(),
) -> bool {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;
    // Another process's write lease must not block before our retry deadline.
    let Ok(file) = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
    else {
        return false;
    };
    let fd = file.as_raw_fd();
    // <fcntl.h>'s F_SETSIG, the same on every Linux architecture; the libc
    // crate does not name it.
    const F_SETSIG: libc::c_int = 10;
    // A lease break signals the holder. SIGURG is ignored by default, unlike
    // SIGIO, and applies only to this descriptor; no process handler changes.
    // SAFETY: fcntl on a descriptor this function owns, with integer args.
    if unsafe { libc::fcntl(fd, F_SETSIG, libc::SIGURG) } != 0 {
        return false;
    }
    wait_for_read_lease(
        std::time::Instant::now() + timeout,
        || {
            // SAFETY: as above. A granted read lease excludes open writers.
            if unsafe { libc::fcntl(fd, libc::F_SETLEASE, libc::F_RDLCK) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            // Release before publishing; a fork may have inherited this fd.
            // SAFETY: as above.
            if unsafe { libc::fcntl(fd, libc::F_SETLEASE, libc::F_UNLCK) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        },
        retry,
    )
}

#[cfg(target_os = "linux")]
fn wait_for_read_lease(
    deadline: std::time::Instant,
    mut acquire: impl FnMut() -> std::io::Result<()>,
    mut retry: impl FnMut(),
) -> bool {
    loop {
        match acquire() {
            Ok(()) => return true,
            Err(error) => {
                let busy = error.raw_os_error() == Some(libc::EAGAIN);
                if !busy || std::time::Instant::now() >= deadline {
                    return false;
                }
                retry();
            }
        }
    }
}

/// No leases outside Linux; macOS has no ETXTBSY for these files.
#[cfg(not(target_os = "linux"))]
fn wait_for_no_writers(_path: &Path) {}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

/// The preserved binary for the path Cargo invoked. Before 1.100 Cargo runs
/// the un-hashed `build-script-build` hardlink and the wrapper preserved the
/// hashed original; from 1.100 it runs the compiled binary itself.
///
/// Never a launcher: a launcher preserved as the script, or started as a
/// preserved script, would start kache again for the same path, without end
/// (kunobi-ninja/kache#1808).
fn find_real(invoked: &Path) -> Option<PathBuf> {
    if invoked
        .as_os_str()
        .as_encoded_bytes()
        .ends_with(REAL_SUFFIX.as_bytes())
    {
        return None;
    }
    find_preserved(invoked).filter(|real| !is_launcher(real))
}

/// Any preserved binary beside `invoked`, launcher or not.
fn find_preserved(invoked: &Path) -> Option<PathBuf> {
    let direct = with_suffix(invoked, REAL_SUFFIX);
    if direct.is_file() {
        return Some(direct);
    }
    let parent = invoked.parent()?;
    let mut candidates: Vec<PathBuf> = std::fs::read_dir(parent)
        .ok()?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.is_file()
                && path
                    .file_name()
                    .and_then(OsStr::to_str)
                    .is_some_and(|name| name.ends_with(REAL_SUFFIX))
        })
        .collect();
    candidates.sort();
    // Exactly one preserved binary lives in a build-script directory; more
    // than one means the layout is not the one this module understands.
    (candidates.len() == 1).then(|| candidates.remove(0))
}

/// Entry point for the launcher: restore or run, then exit like the script.
pub fn run_shim() -> i32 {
    let Some(invoked) = std::env::var_os(SHIM_PATH_ENV).map(PathBuf::from) else {
        eprintln!("kache: build-script launcher invoked without {SHIM_PATH_ENV}");
        return 1;
    };
    let Some(real) = find_real(&invoked) else {
        eprintln!(
            "kache: the preserved build script beside {} is missing or invalid; run `cargo clean`",
            invoked.display()
        );
        return 1;
    };
    let argv: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
    let cached = if enabled() {
        match run_cached(&real, &argv) {
            Ok(code) => Some(code),
            Err(error) => {
                log_bypass(&error);
                cache_bypass_exit_code(&error)
            }
        }
    } else {
        None
    };
    cached.unwrap_or_else(|| run_real(&real, &argv))
}

/// A run the cache gave up on before it ran or recorded anything: it runs
/// uncached, and without this nothing in a report says so. The next build
/// misses the unit with no earlier event to explain it.
fn log_bypass(error: &anyhow::Error) {
    tracing::warn!("build-script cache bypassed: {error:#}");
    let Ok(config) = Config::load() else {
        return;
    };
    let out_dir = std::env::var_os("OUT_DIR")
        .map(PathBuf::from)
        .unwrap_or_default();
    let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR")
        .map(PathBuf::from)
        .unwrap_or_default();
    let root = crate::wrapper::build_script_event_root(&out_dir, &manifest_dir);
    crate::wrapper::log_event(
        &config,
        EventInputs::new(&root, CRATE_NAME, EventResult::Passthrough, 0)
            .package(package_name())
            .passthrough_reason(bypass_reason(error)),
    );
}

/// The passthrough reason for a bypassed run: the outermost context only, so
/// one cause groups as one reason instead of one per path in its chain.
fn bypass_reason(error: &anyhow::Error) -> String {
    format!("refused|build-script cache bypassed: {error}")
}

fn real_command(real: &Path, argv: &[std::ffi::OsString]) -> Command {
    let mut command = Command::new(real);
    command.args(argv);
    command.env_remove(SHIM_PATH_ENV);
    if let Some(value) = zero_ar_date(
        std::env::var_os(ZERO_AR_DATE_ENV),
        cfg!(target_os = "macos"),
    ) {
        command.env(ZERO_AR_DATE_ENV, value);
    }
    command
}

/// Apple `ar` and `libtool` write each member's mtime into the archive unless
/// `ZERO_AR_DATE` is set. The `cc` crate sets it for its own archives, but a
/// script driving `make` or CMake does not, so every rerun gives the archive
/// new bytes and re-keys the crate that bundles it.
const ZERO_AR_DATE_ENV: &str = "ZERO_AR_DATE";

/// The `ZERO_AR_DATE` a build script runs with: whatever the user set, else
/// `1` on an Apple host. Elsewhere the variable has no effect and is left
/// alone.
fn zero_ar_date(
    inherited: Option<std::ffi::OsString>,
    apple_host: bool,
) -> Option<std::ffi::OsString> {
    match inherited {
        Some(value) => Some(value),
        None if apple_host => Some("1".into()),
        None => None,
    }
}

fn run_real(real: &Path, argv: &[std::ffi::OsString]) -> i32 {
    if let Some(out_dir) = std::env::var_os("OUT_DIR")
        && let Err(error) = detach_out_dir(Path::new(&out_dir))
    {
        eprintln!("kache: cannot give the build script its own OUT_DIR: {error}");
        return 1;
    }
    match real_command(real, argv).status() {
        Ok(status) => status.code().unwrap_or(1),
        Err(error) => {
            eprintln!("kache: failed to run {}: {error}", real.display());
            1
        }
    }
}

struct Run {
    config: Config,
    store: Store,
    binary_hash: String,
    environment: Environment,
    start: std::time::Instant,
}

fn run_cached(real: &Path, argv: &[std::ffi::OsString]) -> Result<i32> {
    let start = std::time::Instant::now();
    let config = Config::load()?;
    let _ = TREE_MEMO_DIR.set(config.cache_dir.clone());
    if config.disabled {
        anyhow::bail!("kache is disabled");
    }
    let environment = Environment::capture()?;
    let options = crate::store::StoreOptions::from_env(|name| std::env::var(name).ok());
    let store = Store::open_with_options(&config, options.clone())?;
    // Same directory as the local store, or unset: no second store, and the
    // lookup below is the local one this function has always done.
    let readonly = crate::wrapper::open_readonly_store(&config, options);
    let binary_hash = stored_binary_hash(real)?;
    let run = Run {
        config,
        store,
        binary_hash,
        environment,
        start,
    };

    // Check dependent inputs before changing this unit's existing output.
    let handed: Vec<PathBuf> = leftovers::handed_paths(std::env::vars_os())
        .into_iter()
        .flat_map(|path| outside::path_aliases(&path).into_iter().chain([path]))
        .collect();
    if let Err(error) =
        leftovers::observe(&run.config.cache_dir, handed.iter().map(PathBuf::as_path))
    {
        eprintln!("kache: {error:#}");
        return Ok(1);
    }
    let local_prediction = readable_prediction(&run, &run.store);
    if let Some(prediction) = &local_prediction
        && run.config.build_script_hermetic
        && let Some(code) = hermetic::run(&run, real, argv, prediction)?
    {
        leftovers::forget(&run.environment.out_dir)?;
        return Ok(code);
    }
    let predictions = declaration_sets(
        local_prediction,
        readonly
            .as_ref()
            .and_then(|store| readable_prediction(&run, store)),
    );
    tracing::debug!(
        "[build-script] {} declaration set(s) to look up (read-only store: {})",
        predictions.len(),
        readonly.is_some()
    );
    // Everything below writes into `OUT_DIR` itself.
    detach_out_dir(&run.environment.out_dir)?;
    leftovers::prepare_rerun(&run.environment.out_dir)?;
    // Read before any key: a mark made meanwhile leaves a restore labelled
    // as relocated, never the other way round.
    let leftover_readers = run.leftover_readers();
    for prediction in &predictions {
        let key_start = std::time::Instant::now();
        // A stored run Cargo would now rerun is a miss, so running the script
        // records its current declarations.
        let Some(key) = unless_rerun_every_build(run.action_key_for(prediction, leftover_readers))?
        else {
            continue;
        };
        let key_ms = key_start.elapsed().as_millis() as u64;
        let lookup_start = std::time::Instant::now();
        let found = lookup_recorded_run(&run.store, readonly.as_ref(), &key)?;
        let lookup_ms = lookup_start.elapsed().as_millis() as u64;
        if let Some((blobs, meta)) = found {
            let restore_start = std::time::Instant::now();
            match run.restore_from(blobs, &meta, leftover_readers) {
                Ok(size) => {
                    let restore_ms = restore_start.elapsed().as_millis() as u64;
                    run.log(
                        EventResult::LocalHit,
                        &key,
                        key_ms,
                        lookup_ms,
                        restore_ms,
                        0,
                        StorePutResult::default(),
                        size,
                        meta.compile_time_ms,
                        blobs.is_read_only(),
                    );
                    return Ok(0);
                }
                Err(error) => {
                    // A rejected restore runs the real script; the next
                    // declarations would only find another run to reject.
                    continue_after_restore_failure(error)?;
                    break;
                }
            }
        }
        tracing::debug!("[build-script] no store holds build-script run {key}");
    }

    // Only a run that starts from an empty OUT_DIR produces a state worth
    // recording: a rerun over leftovers would snapshot the leftovers too.
    let out_dir_was_empty = directory_is_empty(&run.environment.out_dir);
    let first = ScriptRun::start(real, argv, &run)?;
    if !first.succeeded() || !out_dir_was_empty {
        first.replay();
        if first.succeeded() {
            run.log_unrecorded("it ran over an existing OUT_DIR", first.compile_ms);
        }
        return Ok(first.exit_code());
    }
    let error = match run.record_run(&first) {
        Ok(()) => {
            first.replay();
            return Ok(0);
        }
        Err(error) => error,
    };
    if !error.is::<InputsChanged>() || !run.reruns_settle() {
        first.replay();
        run.log_unrecorded(&format!("{error:#}"), first.compile_ms);
        return Ok(0);
    }
    // The script wrote into its own inputs, as a generator creating its data
    // directory does. A second run starts from the tree the first one left;
    // when it leaves that tree alone, it is an ordinary run to record. Cargo
    // gets the second run's output, which matches what is in OUT_DIR.
    clear_directory(&run.environment.out_dir)?;
    // The first run's writes must fall before the second run's floor.
    std::thread::sleep(FS_CLOCK_TICK * 2);
    let second = ScriptRun::start(real, argv, &run)?;
    second.replay();
    if !second.succeeded() {
        return Ok(second.exit_code());
    }
    if let Err(error) = run.record_run(&second) {
        if error.is::<InputsChanged>() {
            run.mark_unsettled();
        }
        run.log_unrecorded(&format!("{error:#}"), second.compile_ms);
    }
    Ok(0)
}

/// One execution of the real build script, its output held back from Cargo
/// until kache knows whether it is the run Cargo should see.
struct ScriptRun {
    output: std::process::Output,
    compile_ms: u64,
    started: std::time::SystemTime,
    tools: ToolSnapshot,
}

impl ScriptRun {
    fn start(real: &Path, argv: &[std::ffi::OsString], run: &Run) -> Result<Self> {
        let tools = run.tool_snapshot()?;
        let started = write_floor(std::time::SystemTime::now());
        let compile_start = std::time::Instant::now();
        let output = real_command(real, argv)
            .output()
            .with_context(|| format!("running {}", real.display()))?;
        Ok(Self {
            output,
            compile_ms: compile_start.elapsed().as_millis() as u64,
            started,
            tools,
        })
    }

    fn succeeded(&self) -> bool {
        self.output.status.success()
    }

    fn exit_code(&self) -> i32 {
        self.output.status.code().unwrap_or(1)
    }

    fn replay(&self) {
        replay(&self.output.stdout, &self.output.stderr);
    }
}

/// [`Run::record`] refused the run because a declared input changed while it
/// ran.
#[derive(Debug)]
struct InputsChanged;

impl std::fmt::Display for InputsChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a declared input changed while the script ran")
    }
}

impl std::error::Error for InputsChanged {}

#[derive(Debug)]
struct RestoreCleanupFailed;

impl std::fmt::Display for RestoreCleanupFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("cannot remove outputs from a rejected build-script restore")
    }
}

impl std::error::Error for RestoreCleanupFailed {}

/// Clear a rejected restore before a real script may use OUT_DIR. A successful
/// restore needs no cleanup; a successful cleanup preserves the restore error.
fn finish_restore<T>(restored: Result<T>, cleanup: impl FnOnce() -> Result<()>) -> Result<T> {
    if restored.is_err() {
        cleanup().context(RestoreCleanupFailed)?;
    }
    restored
}

fn continue_after_restore_failure(error: anyhow::Error) -> Result<()> {
    if cache_bypass_exit_code(&error).is_some() {
        return Err(error);
    }
    tracing::debug!("build-script result not restored, running it: {error:#}");
    Ok(())
}

/// The local store answers first. The read-only store is only a miss there,
/// and it is never the store a new run is recorded into.
fn lookup_recorded_run<'a>(
    local: &'a Store,
    readonly: Option<&'a Store>,
    key: &str,
) -> Result<Option<(&'a Store, EntryMeta)>> {
    if let Some(meta) = local.get(key)? {
        return Ok(Some((local, meta)));
    }
    let Some(readonly) = readonly else {
        return Ok(None);
    };
    Ok(readonly.get(key)?.map(|meta| (readonly, meta)))
}

/// The declarations to look a recorded run up under, local first. The action
/// key folds the declarations stored with the run, so a run is found only
/// under those of the store that recorded it, and a script whose declarations
/// depend on the tree declares differently in a reader's tree than in the
/// writer's: the local set must not hide the read-only store's.
fn declaration_sets(local: Option<Prediction>, readonly: Option<Prediction>) -> Vec<Prediction> {
    let mut sets = Vec::from_iter(local);
    if let Some(readonly) = readonly
        && !sets.contains(&readonly)
    {
        sets.push(readonly);
    }
    sets
}

/// [`Run::prediction_in`], with a record `store` cannot hand back (a busy
/// index, an undecodable row) taken as none: the other store's declarations
/// are still tried, and one bad record never bypasses the cache.
fn readable_prediction(run: &Run, store: &Store) -> Option<Prediction> {
    run.prediction_in(store).unwrap_or_else(|error| {
        tracing::debug!(
            "[build-script] declarations unreadable in {}: {error:#}",
            store.cache_dir().display()
        );
        None
    })
}

fn stored_prediction(store: &Store, identity: &str) -> Result<Option<Prediction>> {
    let Some((schema, json)) = store.file_hash_cache().get_input_prediction(identity)? else {
        return Ok(None);
    };
    if schema != PREDICTION_SCHEMA {
        return Ok(None);
    }
    let prediction: Prediction = serde_json::from_str(&json)?;
    Ok((prediction.version == PREDICTION_SCHEMA).then_some(prediction))
}

/// A rejected restore whose outputs could not be removed cannot fall back to
/// the real script. The marker survives extra context at either caller.
/// `key`, or `None` when the script watches a path Cargo cannot stat.
fn unless_rerun_every_build(key: Result<String>) -> Result<Option<String>> {
    match key {
        Err(error) if error.is::<inputs::RerunsEveryBuild>() => Ok(None),
        key => key.map(Some),
    }
}

fn cache_bypass_exit_code(error: &anyhow::Error) -> Option<i32> {
    error.is::<RestoreCleanupFailed>().then_some(1)
}

/// File systems stamp writes from a clock that advances in ticks (a jiffy on
/// Linux, 15.6 ms by default on Windows), so a write just after `now` can
/// carry an mtime just before it. The floor covers those ticks; HFS+, with
/// one-second timestamps, is coarser than any floor worth paying for.
const FS_CLOCK_TICK: std::time::Duration = std::time::Duration::from_millis(50);

fn write_floor(now: std::time::SystemTime) -> std::time::SystemTime {
    now - FS_CLOCK_TICK
}

fn stored_binary_hash(real: &Path) -> Result<String> {
    let action = with_suffix(
        Path::new(
            real.as_os_str()
                .to_str()
                .and_then(|path| path.strip_suffix(REAL_SUFFIX))
                .context("preserved build script has an unexpected name")?,
        ),
        ACTION_SUFFIX,
    );
    if let Ok(recorded) = std::fs::read_to_string(&action)
        && kache_format::is_blob_hash(recorded.trim())
    {
        return Ok(recorded.trim().to_string());
    }
    kache_store::file_hash::hash_file(real)
}

fn replay(stdout: &[u8], stderr: &[u8]) {
    use std::io::Write;
    let _ = std::io::stdout().write_all(stdout);
    let _ = std::io::stdout().flush();
    let _ = std::io::stderr().write_all(stderr);
    let _ = std::io::stderr().flush();
}

/// What a previous run declared it depends on, so this run can decide from
/// the tree alone whether the recorded result still applies.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Prediction {
    version: u32,
    /// Declared `rerun-if-changed` paths, spelled with the roots mapped.
    inputs: Vec<String>,
    /// Declared `rerun-if-env-changed` names.
    env: Vec<String>,
    /// Named link inputs outside target are not restored; their contents must
    /// still match before the script's output can be replayed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    external_link_inputs: Vec<String>,
    /// No declarations: the package directory is the input, as in Cargo.
    default_package: bool,
    /// Nothing under `OUT_DIR` spelled a machine-local root, so the result
    /// can be restored under another `OUT_DIR`.
    portable_out_dir: bool,
    /// The roots, as placeholders, that recorded outputs spell and that could
    /// not be rewritten. The result is restored only where each has the value
    /// it had. `None` in a prediction written before this field: such a
    /// result is keyed on its `OUT_DIR` unless `portable_out_dir`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    embedded_roots: Option<Vec<String>>,
    /// Some recorded text files were stored with their roots as placeholders
    /// and are written back with this run's roots.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    rewrites_text: bool,
    /// The roots, as placeholders, that only leftovers spell (see
    /// [`leftovers`]). They bind the result once something reads them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    leftover_roots: Vec<String>,
}

impl Prediction {
    /// Whether it declares a path no root maps, which can name the checkout
    /// that recorded it, such as a linked worktree's Git directory. Its key
    /// binds to that package, so it can replay a run only there.
    fn names_its_checkout(&self) -> bool {
        self.inputs
            .iter()
            .chain(&self.external_link_inputs)
            .any(|path| Path::new(path).is_absolute())
    }
}

/// The prediction a run records, given where its outputs name roots.
fn recorded_prediction(
    inputs: Vec<String>,
    env: Vec<String>,
    default_package: bool,
    embedded: Vec<String>,
    rewrites_text: bool,
) -> Prediction {
    Prediction {
        version: PREDICTION_SCHEMA,
        inputs,
        env,
        external_link_inputs: Vec::new(),
        default_package,
        // Read by kache versions that predate `embedded_roots`: they bind
        // anything but a result they could restore anywhere.
        portable_out_dir: embedded.is_empty() && !rewrites_text,
        embedded_roots: Some(embedded),
        rewrites_text,
        leftover_roots: Vec::new(),
    }
}

/// Where the recorded outputs name machine-local roots. See
/// [`Environment::classify_outputs`].
struct OutputRoots {
    /// What to store: the files as they are, or a rewritten copy.
    files: Vec<(PathBuf, String)>,
    /// Names of the files stored rewritten.
    rewritten: Vec<String>,
    /// Placeholders of the roots left in stored files, sorted.
    embedded: Vec<String>,
    /// Names of the rewritten files that are leftovers.
    leftovers: Vec<String>,
    /// Placeholders of the roots the leftovers spelled, sorted.
    leftover_roots: Vec<String>,
}

/// Text with the roots it spells as placeholders.
#[derive(Debug, PartialEq, Eq)]
enum RootedText {
    /// Every path in it starts at a root: it reads the same wherever those
    /// roots are written back.
    Exact(Vec<u8>),
    /// It names other paths too, which may or may not follow the checkout.
    Mixed(Vec<u8>),
}

/// Roots that appear in paths and outputs and differ between checkouts.
#[derive(Debug, Clone)]
struct Environment {
    out_dir: PathBuf,
    manifest_dir: PathBuf,
    /// Cargo's target name, captured with the roots before execution.
    target: Option<std::ffi::OsString>,
    /// Target views derived from canonical OUT_DIR. These constrain ownership
    /// without substituting text: symlinked profiles can change prefix shape.
    ownership_roots: Vec<PathBuf>,
    /// Longest first, so nested roots map before their parents.
    mappings: Vec<(PathBuf, &'static str)>,
    /// Each root as Cargo spelled it, without the canonical spellings
    /// `mappings` adds: what a placeholder is written back as. Longest first.
    spellings: Vec<(PathBuf, &'static str)>,
    /// `KACHE_BASE_DIR`, in both spellings when it is reached through a
    /// symlink. See [`remap_flag_base_dirs`].
    base_dirs: Vec<PathBuf>,
    /// Absolute DEP_* paths captured before the script runs, with canonical
    /// aliases. They are inputs, not outputs owned by this script.
    dependency_roots: Vec<PathBuf>,
}

impl Environment {
    fn capture() -> Result<Self> {
        let out_dir = PathBuf::from(std::env::var_os("OUT_DIR").context("no OUT_DIR")?);
        let manifest_dir =
            PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").context("no CARGO_MANIFEST_DIR")?);
        anyhow::ensure!(
            out_dir.is_absolute() && manifest_dir.is_absolute(),
            "build-script roots must be absolute"
        );
        let target = std::env::var_os("TARGET");
        let ownership_roots = ownership_target_roots(&out_dir, target.as_deref());
        let mut mappings = vec![
            (out_dir.clone(), "${KACHE_OUT_DIR}"),
            (manifest_dir.clone(), "${KACHE_MANIFEST_DIR}"),
        ];
        if let Some(target_dir) = target_dir_for(&out_dir, target.as_deref()) {
            mappings.push((target_dir, TARGET_DIR_PLACEHOLDER));
        }
        let cargo_home = std::env::var_os("CARGO_HOME")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cargo")));
        if let Some(cargo_home) = cargo_home {
            mappings.push((cargo_home, "${KACHE_CARGO_HOME}"));
        }
        let mut spellings = mappings.clone();
        // Longest first, so a root inside another is replaced before it.
        spellings.sort_by_key(|(root, _)| std::cmp::Reverse(root.as_os_str().len()));
        // A checkout reached through a symlink is spelled both ways by tools
        // that canonicalize; both spellings map to the same placeholder.
        let canonical: Vec<(PathBuf, &'static str)> = mappings
            .iter()
            .filter_map(|(root, placeholder)| {
                let canonical = std::fs::canonicalize(root).ok()?;
                (canonical != *root).then_some((canonical, *placeholder))
            })
            .collect();
        mappings.extend(canonical);
        mappings.sort_by_key(|(root, _)| std::cmp::Reverse(root.as_os_str().len()));
        let mut base_dirs: Vec<PathBuf> = base_dir_root(std::env::var_os("KACHE_BASE_DIR"))
            .into_iter()
            .collect();
        if let Some(canonical) = base_dirs
            .first()
            .and_then(|base| std::fs::canonicalize(base).ok())
            .filter(|canonical| !base_dirs.contains(canonical))
        {
            base_dirs.push(canonical);
        }
        Ok(Self {
            out_dir,
            manifest_dir,
            target,
            ownership_roots,
            mappings,
            spellings,
            base_dirs,
            dependency_roots: outside::dependency_roots(std::env::vars_os()),
        })
    }

    /// Normalize a variable's value for the key: the mapped roots, plus the
    /// base dir where a path-remapping flag names it.
    fn normalize_value(&self, text: &[u8]) -> Vec<u8> {
        self.normalize(&remap_flag_base_dirs(text, &self.base_dirs))
    }

    fn normalize(&self, text: &[u8]) -> Vec<u8> {
        let mut text = text.to_vec();
        for (root, placeholder) in &self.mappings {
            text = replace_all(
                &text,
                root.as_os_str().as_encoded_bytes(),
                placeholder.as_bytes(),
            );
        }
        text
    }

    fn denormalize(&self, text: &[u8]) -> Vec<u8> {
        let mut text = text.to_vec();
        for (root, placeholder) in &self.spellings {
            text = replace_all(
                &text,
                placeholder.as_bytes(),
                root.as_os_str().as_encoded_bytes(),
            );
        }
        text
    }

    fn normalize_str(&self, text: &str) -> String {
        String::from_utf8_lossy(&self.normalize(text.as_bytes())).into_owned()
    }

    fn denormalize_str(&self, text: &str) -> String {
        String::from_utf8_lossy(&self.denormalize(text.as_bytes())).into_owned()
    }

    /// Whether `path` is inside this run's target directory, in any spelling.
    fn within_target_dir(&self, path: &Path) -> bool {
        self.mappings.iter().any(|(root, placeholder)| {
            *placeholder == TARGET_DIR_PLACEHOLDER && path.starts_with(root)
        })
    }

    /// Whether Cargo skips `path` as a watched input: it never checks one
    /// below its home's `git` or `registry` directory, and compares the
    /// spelling only.
    fn cargo_never_checks(&self, path: &Path) -> bool {
        self.spellings.iter().any(|(root, placeholder)| {
            *placeholder == "${KACHE_CARGO_HOME}"
                && (path.starts_with(root.join("git")) || path.starts_with(root.join("registry")))
        })
    }

    /// Whether `path` is in the registry sources or Git checkouts of this
    /// run's Cargo home. Resolve both the input and the source roots so a
    /// lexical prefix, parent traversal or link into a workspace grants no
    /// directory-time exemption.
    fn in_cargo_source_cache(&self, path: &Path) -> bool {
        let Ok(path) = path.canonicalize() else {
            return false;
        };
        self.mappings.iter().any(|(root, placeholder)| {
            *placeholder == "${KACHE_CARGO_HOME}"
                && ["registry/src", "git/checkouts"].iter().any(|suffix| {
                    root.join(suffix)
                        .canonicalize()
                        .is_ok_and(|source| path.starts_with(source))
                })
        })
    }

    /// Whether `path` is in the checkout that builds this package, outside
    /// the Cargo home and the target directory. Paths are resolved first, as
    /// in [`Self::in_cargo_source_cache`].
    fn in_checkout(&self, path: &Path) -> bool {
        let (Some(checkout), Ok(path)) = (self.checkout(), path.canonicalize()) else {
            return false;
        };
        path.starts_with(checkout)
            && !self
                .canonical_roots("${KACHE_CARGO_HOME}")
                .chain(self.canonical_roots(TARGET_DIR_PLACEHOLDER))
                .any(|root| path.starts_with(root))
    }

    /// The checkout of a package outside the Cargo home: the nearest
    /// directory at or above the package holding VCS metadata, else the
    /// package directory.
    fn checkout(&self) -> Option<PathBuf> {
        let package = self.manifest_dir.canonicalize().ok()?;
        if self
            .canonical_roots("${KACHE_CARGO_HOME}")
            .any(|home| package.starts_with(home))
        {
            return None;
        }
        let root = package.ancestors().find(|dir| {
            inputs::VCS_METADATA
                .iter()
                .any(|name| std::fs::symlink_metadata(dir.join(name)).is_ok())
        });
        Some(root.unwrap_or(&package).to_path_buf())
    }

    /// The roots mapped to `placeholder`, resolved.
    fn canonical_roots(&self, placeholder: &str) -> impl Iterator<Item = PathBuf> {
        self.mappings
            .iter()
            .filter(move |(_, candidate)| *candidate == placeholder)
            .filter_map(|(root, _)| root.canonicalize().ok())
    }

    /// All Cargo target views used by ownership guards. Derived canonical
    /// views need not share the spelling layout used for text substitution.
    fn target_roots(&self) -> impl Iterator<Item = &Path> {
        self.mappings
            .iter()
            .filter_map(|(root, placeholder)| {
                (*placeholder == TARGET_DIR_PLACEHOLDER).then_some(root.as_path())
            })
            .chain(self.ownership_roots.iter().map(PathBuf::as_path))
    }

    /// Every root with its placeholder, `KACHE_BASE_DIR` included.
    fn roots(&self) -> impl Iterator<Item = (&Path, &'static str)> {
        self.mappings
            .iter()
            .map(|(root, placeholder)| (root.as_path(), *placeholder))
            .chain(
                self.base_dirs
                    .iter()
                    .map(|base| (base.as_path(), BASE_DIR_PLACEHOLDER)),
            )
    }

    /// The directories a path beside the package can start at: the package's
    /// checkout, its Cargo workspace and the directory that holds the target
    /// directory, in every spelling. They differ between checkouts but have
    /// no placeholder a file could be written back with.
    fn checkout_dirs(&self) -> Vec<PathBuf> {
        let mut dirs: Vec<PathBuf> = self
            .target_roots()
            .filter_map(Path::parent)
            .map(Path::to_path_buf)
            .collect();
        if let Some(checkout) = self.checkout() {
            // The same directory as Cargo spelled it, when the package is
            // reached through a symlink.
            dirs.extend(
                self.manifest_dir
                    .ancestors()
                    .find(|dir| dir.canonicalize().is_ok_and(|dir| dir == checkout))
                    .map(Path::to_path_buf),
            );
            dirs.push(checkout);
            if let Some(workspace) = crate::cli::cargo_workspace_root(&self.manifest_dir) {
                dirs.extend(outside::path_aliases(&workspace));
            }
        }
        // The file system root would match every path.
        dirs.retain(|dir| dir.parent().is_some());
        dirs.sort();
        // A directory inside another is found with it. Leaving it out keeps
        // the value the same for `target` and `target/other` in one checkout.
        dirs.dedup_by(|inner, outer| inner.starts_with(outer));
        dirs
    }

    /// What [`RootScan`] looks for, resolved once per run.
    fn root_scan(&self) -> RootScan {
        let spellings =
            |path: &Path| path_spellings(path.as_os_str().as_encoded_bytes(), cfg!(windows));
        RootScan {
            roots: self
                .roots()
                .map(|(root, placeholder)| (spellings(root), placeholder))
                .collect(),
            checkouts: self
                .checkout_dirs()
                .iter()
                .flat_map(|dir| spellings(dir))
                .collect(),
        }
    }

    /// `contents` with the roots as placeholders, when it is text that spells
    /// one of them. Binary formats hold offsets and lengths a rewrite would
    /// break, so only UTF-8 without NUL qualifies. Text that already holds a
    /// placeholder is left alone: writing it back would change it. A root is
    /// replaced only as a whole path (`/t/out` is not replaced inside
    /// `/t/out2`), and only as Cargo spelled it. Any path left that does not
    /// start at a placeholder (`/usr/include`, a sibling of the checkout)
    /// would come back unchanged in another checkout, so such text is
    /// [`RootedText::Mixed`]. A web or Git URL is not such a path (see
    /// [`only_placeholder_paths`]).
    fn rooted_text(&self, contents: &[u8]) -> Option<RootedText> {
        if contents.contains(&0)
            || std::str::from_utf8(contents).is_err()
            || find_bytes(contents, PLACEHOLDER_PREFIX).is_some()
        {
            return None;
        }
        // Most text (a C header under a `links` dependency's OUT_DIR) names
        // no root; finding that out costs one search per root.
        if !self
            .spellings
            .iter()
            .any(|(root, _)| find_bytes(contents, root.as_os_str().as_encoded_bytes()).is_some())
        {
            return None;
        }
        let mut normalized = contents.to_vec();
        for (root, placeholder) in &self.spellings {
            normalized = replace_whole_paths(
                &normalized,
                root.as_os_str().as_encoded_bytes(),
                placeholder.as_bytes(),
            );
        }
        // A root that is not a whole path (inside a URL) was not replaced.
        let unreplaced = self.spellings.iter().any(|(root, _)| {
            find_bytes(&normalized, root.as_os_str().as_encoded_bytes()).is_some()
        });
        if normalized == contents || unreplaced {
            return None;
        }
        Some(if only_placeholder_paths(&normalized) {
            RootedText::Exact(normalized)
        } else {
            RootedText::Mixed(normalized)
        })
    }

    /// Whether `normalized` text, its roots already placeholders, still
    /// names the directory that holds the target directory, the checkout in
    /// Cargo's default layout: a sibling of the package such as a vendored
    /// tree, which another checkout has elsewhere.
    fn names_checkout(&self, normalized: &[u8], workspace_aliases: &[PathBuf]) -> bool {
        self.spellings
            .iter()
            .filter(|(_, placeholder)| *placeholder == TARGET_DIR_PLACEHOLDER)
            .filter_map(|(target, _)| target.parent())
            .chain(workspace_aliases.iter().map(PathBuf::as_path))
            .any(|checkout| {
                find_bytes(normalized, checkout.as_os_str().as_encoded_bytes()).is_some()
            })
    }

    /// [`Self::rooted_text`] when the text names no path outside the roots,
    /// so it can be written back under any of them.
    fn rewrite_text(&self, contents: &[u8]) -> Option<Vec<u8>> {
        match self.rooted_text(contents)? {
            RootedText::Exact(normalized) => Some(normalized),
            RootedText::Mixed(_) => None,
        }
    }

    /// Sort the recorded files by how they name machine-local roots. A text
    /// file that names one (a pkg-config file's `prefix=`) is stored with
    /// placeholders and written back with the restoring run's roots. So is
    /// one under `OUT_DIR` that names other paths too, a leftover, and the
    /// roots it spelled are recorded apart (see [`leftovers`]). Any other
    /// file keeps its bytes, and the roots it spells are recorded: a
    /// result whose objects name `~/.cargo/registry` sources restores in any
    /// checkout that shares that Cargo home, and one that names its own
    /// `OUT_DIR` only where the `OUT_DIR` is the same.
    fn classify_outputs(
        &self,
        files: Vec<(PathBuf, String)>,
        staging: &Path,
    ) -> Result<OutputRoots> {
        let mut stored = Vec::with_capacity(files.len());
        let mut rewritten = Vec::new();
        let mut embedded = BTreeSet::new();
        let mut leftovers = Vec::new();
        let mut leftover_roots = BTreeSet::new();
        let workspace_aliases = std::cell::OnceCell::new();
        let scan = self.root_scan();
        for (index, (path, name)) in files.into_iter().enumerate() {
            let contents = std::fs::read(&path)?;
            let spelled = scan.spelled(&contents);
            if spelled.is_empty() {
                stored.push((path, name));
                continue;
            }
            let normalized = match self.rooted_text(&contents) {
                Some(RootedText::Exact(normalized)) => normalized,
                // A file named outside OUT_DIR is a link input: it is read.
                // A path left in the checkout would name the recording one
                // to a reader kache does not see.
                Some(RootedText::Mixed(normalized))
                    if name.starts_with(OUT_PREFIX)
                        && !self.names_checkout(
                            &normalized,
                            workspace_aliases.get_or_init(|| {
                                crate::cli::cargo_workspace_root(&self.manifest_dir)
                                    .map(|root| outside::path_aliases(&root))
                                    .unwrap_or_default()
                            }),
                        ) =>
                {
                    leftovers.push(name.clone());
                    leftover_roots.extend(&spelled);
                    normalized
                }
                _ => {
                    embedded.extend(spelled);
                    stored.push((path, name));
                    continue;
                }
            };
            // What the mappings do not cover (a base dir outside them)
            // still binds the result.
            embedded.extend(scan.spelled(&normalized));
            let copy = staging.join(format!("rewritten-{index}"));
            std::fs::write(&copy, &normalized)?;
            std::fs::set_permissions(&copy, std::fs::metadata(&path)?.permissions())?;
            rewritten.push(name.clone());
            stored.push((copy, name));
        }
        let placeholders =
            |roots: BTreeSet<&str>| roots.into_iter().map(str::to_string).collect::<Vec<_>>();
        Ok(OutputRoots {
            files: stored,
            rewritten,
            leftover_roots: placeholders(
                leftover_roots
                    .into_iter()
                    .filter(|root| !embedded.contains(root))
                    .collect(),
            ),
            embedded: placeholders(embedded),
            leftovers,
        })
    }

    /// The values of a root, every spelling, in a stable order.
    fn root_values(&self, placeholder: &str) -> Vec<Vec<u8>> {
        let bytes = |path: &Path| path.as_os_str().as_encoded_bytes().to_vec();
        if placeholder == CHECKOUT_PLACEHOLDER {
            return self.checkout_dirs().iter().map(|dir| bytes(dir)).collect();
        }
        let mut values: Vec<Vec<u8>> = self
            .roots()
            .filter(|(_, candidate)| *candidate == placeholder)
            .map(|(root, _)| bytes(root))
            .collect();
        values.sort_unstable();
        values
    }
}

/// Finds the roots an output spells, whatever separators it writes them with.
struct RootScan {
    roots: Vec<(Vec<Vec<u8>>, &'static str)>,
    checkouts: Vec<Vec<u8>>,
}

impl RootScan {
    /// The placeholders of the roots `contents` spells.
    fn spelled(&self, contents: &[u8]) -> BTreeSet<&'static str> {
        let mut spelled: BTreeSet<&'static str> = self
            .roots
            .iter()
            .filter(|(root, _)| root.iter().any(|path| find_bytes(contents, path).is_some()))
            .map(|(_, placeholder)| *placeholder)
            .collect();
        if self.names_checkout_beside_roots(contents) {
            spelled.insert(CHECKOUT_PLACEHOLDER);
        }
        spelled
    }

    /// Whether `contents` names a checkout other than as a root, or as the
    /// start of one inside it. Those bind by themselves: an object that names
    /// registry sources is shared by every checkout, also when the Cargo home
    /// is below this one. A longer name (`/ws` in `/ws2`) counts: strings in a
    /// binary run into each other, so the next byte proves nothing.
    fn names_checkout_beside_roots(&self, contents: &[u8]) -> bool {
        self.checkouts.iter().any(|checkout| {
            memchr::memmem::find_iter(contents, checkout).any(|at| {
                !self
                    .roots
                    .iter()
                    .flat_map(|(root, _)| root)
                    .any(|root| root.len() >= checkout.len() && contents[at..].starts_with(root))
            })
        })
    }
}

/// Detection only. Files may double backslashes or use forward slashes.
/// On Windows, look for each spelling in UTF-16LE too.
fn path_spellings(native: &[u8], windows: bool) -> Vec<Vec<u8>> {
    let mut spellings = vec![native.to_vec()];
    if native.contains(&b'\\') {
        spellings.push(replace_all(native, br"\", br"\\"));
        spellings.push(replace_all(native, br"\", b"/"));
    }
    if windows {
        for index in 0..spellings.len() {
            if let Ok(text) = std::str::from_utf8(&spellings[index]) {
                let wide = text.encode_utf16().flat_map(u16::to_le_bytes).collect();
                spellings.push(wide);
            }
        }
    }
    spellings
}

const BASE_DIR_PLACEHOLDER: &str = "${KACHE_BASE_DIR}";
const TARGET_DIR_PLACEHOLDER: &str = "${KACHE_TARGET_DIR}";
/// Names [`Environment::checkout_dirs`] in a prediction. Never written into a
/// file.
const CHECKOUT_PLACEHOLDER: &str = "${KACHE_CHECKOUT}";

/// Every placeholder starts with this.
const PLACEHOLDER_PREFIX: &[u8] = b"${KACHE_";

/// The checkout root declared relocatable with `KACHE_BASE_DIR`. A relative
/// value or `/` is ignored: neither names a checkout.
fn base_dir_root(value: Option<std::ffi::OsString>) -> Option<PathBuf> {
    let base = PathBuf::from(value?);
    (base.is_absolute() && base.parent().is_some()).then_some(base)
}

/// Flags that only change how paths are written into the output. The source
/// side of each names a prefix to rewrite; nothing is read from it.
const PATH_REMAP_FLAGS: &[&str] = &[
    "-ffile-prefix-map=",
    "-fdebug-prefix-map=",
    "-fmacro-prefix-map=",
    "-fprofile-prefix-map=",
    "--remap-path-prefix=",
    "--remap-path-prefix ",
    "--remap-path-prefix\x1f",
];

/// Replace a base dir with `${KACHE_BASE_DIR}` where it is the source of a
/// path-remapping flag, so `CFLAGS=-ffile-prefix-map=<checkout>=.` keys the
/// same in every checkout.
///
/// Only those flags. A build script cannot report which files it reads
/// through a path in a variable, so `-I<checkout>/include` must keep the
/// checkout in the key: two checkouts at different commits would otherwise
/// share a key and restore output built against the other's headers.
fn remap_flag_base_dirs(text: &[u8], base_dirs: &[PathBuf]) -> Vec<u8> {
    let mut text = text.to_vec();
    for base in base_dirs {
        for flag in PATH_REMAP_FLAGS {
            let mut from = flag.as_bytes().to_vec();
            from.extend_from_slice(base.as_os_str().as_encoded_bytes());
            from.push(b'=');
            let mut to = flag.as_bytes().to_vec();
            to.extend_from_slice(b"${KACHE_BASE_DIR}=");
            text = replace_all(&text, &from, &to);
        }
    }
    text
}

/// `<target>/[<triple>/]<profile>/build/<pkg>-<hash>/out`, or
/// `.../build/<pkg>/<hash>/out`, back to `<target>`.
pub(crate) fn target_dir(out_dir: &Path) -> Option<PathBuf> {
    target_dir_for(out_dir, std::env::var_os("TARGET").as_deref())
}

/// The target root using the target name captured for this run.
fn target_dir_for(out_dir: &Path, target_name: Option<&OsStr>) -> Option<PathBuf> {
    let profile = crate::cargo_layout::out_dir_profile(out_dir)?;
    let mut target = profile.parent()?;
    if target_name.is_some_and(|name| target.file_name() == Some(name))
        && let Some(parent) = target.parent()
    {
        target = parent;
    }
    Some(target.to_path_buf())
}

/// A symlink below the lexical target root may move the profile or triple
/// into another tree. Guard canonical siblings there without treating this
/// possibly different prefix layout as a text-replacement alias.
fn ownership_target_roots(out_dir: &Path, target_name: Option<&OsStr>) -> Vec<PathBuf> {
    let mut roots: Vec<_> = target_dir_for(out_dir, target_name).into_iter().collect();
    if let Ok(canonical) = out_dir.canonicalize()
        && let Some(root) = target_dir_for(&canonical, target_name)
    {
        roots.push(root);
    }
    roots.sort();
    roots.dedup();
    roots
}

pub(crate) fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() {
        return None;
    }
    // A build script's outputs run to tens of megabytes (aws-lc-sys, libgit2)
    // and are searched once per root: a byte-by-byte window scan put seconds
    // on the build.
    memchr::memmem::find(haystack, needle)
}

/// A byte that can continue a file name, so a root followed or preceded by
/// one is part of a longer path.
fn is_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b'+' | b'~' | b'@')
}

/// [`replace_all`], only where `needle` is a whole path: not preceded by a
/// name byte or `/`, and not followed by a name byte.
fn replace_whole_paths(haystack: &[u8], needle: &[u8], replacement: &[u8]) -> Vec<u8> {
    if needle.is_empty() {
        return haystack.to_vec();
    }
    let finder = memchr::memmem::Finder::new(needle);
    let mut out = Vec::with_capacity(haystack.len());
    let mut copied = 0;
    let mut from = 0;
    while let Some(offset) = finder.find(&haystack[from..]) {
        let start = from + offset;
        let end = start + needle.len();
        let before = start.checked_sub(1).map(|at| haystack[at]);
        let after = haystack.get(end).copied();
        let next = if !before.is_some_and(|byte| is_name_byte(byte) || byte == b'/')
            && !after.is_some_and(is_name_byte)
        {
            out.extend_from_slice(&haystack[copied..start]);
            out.extend_from_slice(replacement);
            copied = end;
            end
        } else {
            start + 1
        };
        // A search that stopped advancing would never end.
        debug_assert!(next > from, "replace_whole_paths must advance");
        from = next;
    }
    out.extend_from_slice(&haystack[copied..]);
    out
}

/// Whether every path in `text` starts at a placeholder or a `${var}`
/// reference: each `/` belongs to a word that begins with `${`, or to a web
/// or Git URL (a pkg-config `URL:` line), which names no local path.
fn only_placeholder_paths(text: &[u8]) -> bool {
    let mut word_start = 0;
    let mut url_end = 0;
    for (index, &byte) in text.iter().enumerate() {
        if index < url_end {
            continue;
        }
        if ends_word(byte) {
            word_start = index + 1;
        } else if byte == b'/' && is_url_authority(text, index) {
            url_end = end_of_url(text, index);
        } else if byte == b'/' && !text[word_start..].starts_with(b"${") {
            return false;
        }
    }
    true
}

/// A byte that ends a word of a path list or a pkg-config line.
fn ends_word(byte: u8) -> bool {
    byte.is_ascii_whitespace() || b"\"'`=:;,()<>[]|".contains(&byte)
}

/// Schemes whose URLs name no local path. `git+` may precede any of them.
const URL_SCHEMES: [&[u8]; 5] = [b"http", b"https", b"ftp", b"git", b"ssh"];

/// Whether `text[at..]` is the `//authority` of a URL: it follows `scheme:`,
/// and the scheme is one of [`URL_SCHEMES`]. A drive letter (`C://`) and a
/// filesystem scheme (`file:`, `nfs:`) name local paths.
fn is_url_authority(text: &[u8], at: usize) -> bool {
    let Some(colon) = at.checked_sub(1) else {
        return false;
    };
    if text[colon] != b':' || !text[at..].starts_with(b"//") {
        return false;
    }
    let scheme_start = text[..colon]
        .iter()
        .rposition(|&byte| !(byte.is_ascii_alphanumeric() || b"+-.".contains(&byte)))
        .map_or(0, |before| before + 1);
    let scheme = text[scheme_start..colon].to_ascii_lowercase();
    let scheme = scheme.strip_prefix(b"git+").unwrap_or(&scheme[..]);
    URL_SCHEMES.contains(&scheme)
}

/// Where the URL whose `//authority` starts at `at` ends: at the first byte
/// that ends a word, except a `:` in the authority (`host:8080`).
fn end_of_url(text: &[u8], at: usize) -> usize {
    let mut slashes = 0;
    for (index, &byte) in text.iter().enumerate().skip(at) {
        if byte == b'/' {
            slashes += 1;
        } else if ends_word(byte) && (byte != b':' || slashes > 2) {
            return index;
        }
    }
    text.len()
}

pub(crate) fn replace_all(haystack: &[u8], needle: &[u8], replacement: &[u8]) -> Vec<u8> {
    if needle.is_empty() {
        return haystack.to_vec();
    }
    let mut out = Vec::with_capacity(haystack.len());
    let mut rest = haystack;
    while let Some(index) = find_bytes(rest, needle) {
        let (before, found) = rest.split_at(index);
        let (_, after) = found.split_at(needle.len());
        out.extend_from_slice(before);
        out.extend_from_slice(replacement);
        rest = after;
    }
    out.extend_from_slice(rest);
    out
}

/// Cargo-provided environment that shapes a run and is not otherwise keyed.
/// `NUM_JOBS` and the jobserver variables describe the machine, not the run.
fn cargo_environment(environment: &Environment) -> BTreeMap<String, Option<Vec<u8>>> {
    cargo_environment_names()
        .into_iter()
        .map(|name| {
            let value = std::env::var_os(&name)
                .map(|value| environment.normalize_value(value.as_encoded_bytes()));
            (name, value)
        })
        .collect()
}

/// An explicit path-only tool assertion permits checkout-root normalization.
/// The tool's bytes still distinguish wrappers with different behavior. Other
/// variables and tools outside the configured root retain their normal key.
fn path_only_tool(
    name: &str,
    value: &str,
    environment: &Environment,
    allowlist: &[String],
    file_hasher: &crate::cache_key::FileHasher<'_>,
) -> Result<Option<(String, String)>> {
    if !matches!(name, "RUSTC_LINKER" | "RUSTC" | "RUSTDOC")
        || !allowlist.iter().any(|entry| entry == name)
    {
        return Ok(None);
    }
    let path = Path::new(value);
    let Some(relative) = environment
        .base_dirs
        .iter()
        .find_map(|root| path.strip_prefix(root).ok())
    else {
        return Ok(None);
    };
    let digest = file_hasher
        .hash(path)
        .with_context(|| format!("hashing build-script tool {name} at {}", path.display()))?;
    Ok(Some((
        format!("${{KACHE_BASE_DIR}}/{}", relative.display()),
        digest,
    )))
}

/// Portable key material and the local identity captured before execution.
/// The fingerprint's resolved path also detects retargeted intermediate links.
#[derive(Debug, PartialEq, Eq)]
struct ToolState {
    normalized: String,
    digest: String,
    identity: kache_store::file_hash::FileFingerprint,
}

type ToolSnapshot = BTreeMap<String, ToolState>;

/// The variables Cargo gives a build script that decide whether it reruns.
fn cargo_environment_names() -> std::collections::BTreeSet<String> {
    const FIXED: &[&str] = &[
        "CARGO_ENCODED_RUSTFLAGS",
        "CARGO_MANIFEST_DIR",
        "CARGO_MANIFEST_LINKS",
        "CARGO_MANIFEST_PATH",
        "DEBUG",
        "HOST",
        "OPT_LEVEL",
        "PKG_CONFIG_ALLOW_CROSS",
        "PKG_CONFIG_LIBDIR",
        "PKG_CONFIG_PATH",
        "PKG_CONFIG_SYSROOT_DIR",
        "PROFILE",
        "RUSTC",
        "RUSTC_LINKER",
        "RUSTDOC",
        "TARGET",
    ];
    let mut names: std::collections::BTreeSet<String> =
        FIXED.iter().map(|name| (*name).to_string()).collect();
    names.extend(std::env::vars_os().filter_map(|(name, _)| {
        let name = name.into_string().ok()?;
        ["CARGO_CFG_", "CARGO_FEATURE_", "CARGO_PKG_", "DEP_"]
            .iter()
            .any(|prefix| name.starts_with(prefix))
            .then_some(name)
    }));
    names
}

pub(crate) fn fold(hasher: &mut blake3::Hasher, label: &str, value: &[u8]) {
    hasher.update(&(label.len() as u64).to_le_bytes());
    hasher.update(label.as_bytes());
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

/// Key the same captured dependency inputs that the ownership guard permits.
/// Regular runs map checkout roots; hermetic runs retain the paths they read.
fn fold_dependency_inputs(
    hasher: &mut blake3::Hasher,
    environment: &Environment,
    file_hasher: &crate::cache_key::FileHasher<'_>,
    budget: &mut usize,
    normalize: bool,
) -> Result<()> {
    // The input's own symlink text is observable even when two link chains
    // resolve to the same physical tree. Key it without walking that tree twice.
    for path in &environment.dependency_roots {
        if let Ok(target) = std::fs::read_link(path) {
            for (label, value) in [
                ("cargo_env_path_link", path),
                ("cargo_env_link_target", &target),
            ] {
                let value = value.as_os_str().as_encoded_bytes();
                let value = if normalize {
                    environment.normalize(value)
                } else {
                    value.to_vec()
                };
                fold(hasher, label, &value);
            }
        }
    }
    for path in outside::dependency_inputs(&environment.dependency_roots) {
        let identity = path.as_os_str().as_encoded_bytes();
        let identity = if normalize {
            environment.normalize(identity)
        } else {
            identity.to_vec()
        };
        fold(hasher, "cargo_env_path", &identity);
        let text = (normalize && environment.within_target_dir(&path)).then_some(environment);
        let state = input_state_as(&path, &[], file_hasher, budget, 0, text)?;
        fold(hasher, "cargo_env_path_state", state.as_bytes());
    }
    Ok(())
}

impl Run {
    fn identity(&self) -> String {
        let image = self.config.build_script_image.as_deref();
        let identity = image::identity(&self.binary_hash, image);
        match image {
            Some(_) => image::scope_to_target(identity, self.environment.target.as_deref()),
            // Without an image nothing is imported, and a new slot would run
            // every recorded script once more.
            None => identity,
        }
    }

    /// Where this package's own prediction goes when it names the checkout
    /// that recorded it ([`Prediction::names_its_checkout`]).
    fn checkout_identity(&self) -> String {
        let mut hasher = blake3::Hasher::new();
        fold(&mut hasher, "prediction", self.identity().as_bytes());
        fold(
            &mut hasher,
            "manifest_dir",
            self.environment.manifest_dir.as_os_str().as_encoded_bytes(),
        );
        format!("{PREDICTION_PREFIX}{}", hasher.finalize().to_hex())
    }

    /// This package's own prediction, else the one every checkout shares.
    #[cfg(test)]
    fn prediction(&self) -> Result<Option<Prediction>> {
        self.prediction_in(&self.store)
    }

    /// [`Self::prediction`] as `store` holds it.
    fn prediction_in(&self, store: &Store) -> Result<Option<Prediction>> {
        match stored_prediction(store, &self.checkout_identity())? {
            Some(prediction) => Ok(Some(prediction)),
            None => {
                let identity = self.identity();
                let local = stored_prediction(store, &identity)?;
                if local.is_none() && self.config.build_script_image.is_some() {
                    image::imported_prediction(store, &identity)
                } else {
                    Ok(local)
                }
            }
        }
    }

    /// Record `prediction` where the next run looks. One that names this
    /// checkout keys only here, so it goes to this package's own slot:
    /// written to the shared one, two worktrees would replace each other's
    /// and miss in turn.
    fn record_prediction(&self, prediction: &Prediction) -> Result<()> {
        let json = serde_json::to_string(prediction)?;
        let checkout = self.checkout_identity();
        if prediction.names_its_checkout() {
            self.store.record_input_prediction(
                None,
                &checkout,
                PREDICTION_SCHEMA,
                Some(CRATE_NAME),
                &json,
            )
        } else {
            // An older one of this package's own would win the next lookup.
            self.store.record_input_prediction(
                Some(&checkout),
                &self.identity(),
                PREDICTION_SCHEMA,
                Some(CRATE_NAME),
                &json,
            )
        }
    }

    /// Cargo's name for the unit this run fills, when `OUT_DIR` is Cargo's.
    fn unit_name(&self) -> Option<String> {
        crate::cargo_layout::out_dir_unit_name(&self.environment.out_dir, &package_name())
    }

    /// Whether this unit's leftovers bind its runs. They do where no reader
    /// could be noticed: a unit Cargo's layout does not name has no mark, and
    /// a run shared within a build image is restored by workers whose marks
    /// this one cannot see.
    fn leftover_readers(&self) -> leftovers::Readers {
        match self.unit_name() {
            Some(unit) if self.config.build_script_image.is_none() => {
                leftovers::readers(&self.config.cache_dir, &unit)
            }
            _ => leftovers::Readers::Seen,
        }
    }

    /// Note the leftovers `manifest` holds as this `OUT_DIR`'s, for the
    /// readers [`leftovers::observe`] watches.
    fn note_leftovers(&self, manifest: &Manifest, origin: leftovers::Origin) -> Result<()> {
        let files: Vec<String> = manifest
            .leftovers
            .iter()
            .filter_map(|name| name.strip_prefix(OUT_PREFIX))
            .map(str::to_string)
            .collect();
        match self.unit_name() {
            Some(unit) => leftovers::note(
                &self.environment.out_dir,
                &unit,
                &package_name(),
                origin,
                files,
            ),
            None => Ok(()),
        }
    }

    /// The key a recorded run is stored under: everything Cargo would compare
    /// before deciding the script need not rerun, plus the host it ran on.
    fn action_key(&self, prediction: &Prediction) -> Result<String> {
        self.action_key_for(prediction, self.leftover_readers())
    }

    fn action_key_for(
        &self,
        prediction: &Prediction,
        readers: leftovers::Readers,
    ) -> Result<String> {
        self.action_key_as(
            ACTION_KIND,
            prediction,
            std::env::var_os(ZERO_AR_DATE_ENV),
            &self.tool_snapshot()?,
            readers,
        )
    }

    /// [`Self::action_key`], given the `ZERO_AR_DATE` the script inherits.
    fn action_key_with(
        &self,
        prediction: &Prediction,
        inherited_zero_ar_date: Option<std::ffi::OsString>,
        tools: &ToolSnapshot,
    ) -> Result<String> {
        self.action_key_as(
            ACTION_KIND,
            prediction,
            inherited_zero_ar_date,
            tools,
            self.leftover_readers(),
        )
    }

    /// [`Self::action_key_with`] under `kind` in place of [`ACTION_KIND`].
    fn action_key_as(
        &self,
        kind: &[u8],
        prediction: &Prediction,
        inherited_zero_ar_date: Option<std::ffi::OsString>,
        tools: &ToolSnapshot,
        readers: leftovers::Readers,
    ) -> Result<String> {
        let mut hasher = blake3::Hasher::new();
        fold(&mut hasher, "kind", kind);
        // If sealing fails, the script sees Cargo's real paths. It can
        // derive values from them without spelling them in any output.
        // Bind both the first recording and every fallback lookup, even
        // when the prediction came from a non-hermetic run.
        if self.config.build_script_hermetic {
            for (root, placeholder) in self.environment.roots() {
                fold(
                    &mut hasher,
                    placeholder,
                    root.as_os_str().as_encoded_bytes(),
                );
            }
        }
        image::fold_image(&mut hasher, self.config.build_script_image.as_deref());
        fold(
            &mut hasher,
            "key_version",
            kache_format::CACHE_KEY_VERSION.to_string().as_bytes(),
        );
        fold(&mut hasher, "binary", self.binary_hash.as_bytes());
        fold(&mut hasher, "os", std::env::consts::OS.as_bytes());
        fold(&mut hasher, "arch", std::env::consts::ARCH.as_bytes());
        let file_hasher = self.store.file_hasher();
        let mut budget = MAX_INPUT_FILES;
        for (name, value) in cargo_environment(&self.environment) {
            fold(&mut hasher, "cargo_env_name", name.as_bytes());
            if let Some(tool) = tools.get(&name) {
                fold(&mut hasher, "cargo_env_value", tool.normalized.as_bytes());
                fold(&mut hasher, "cargo_env_tool_digest", tool.digest.as_bytes());
                continue;
            }
            match value {
                Some(value) => fold(&mut hasher, "cargo_env_value", &value),
                None => fold(&mut hasher, "cargo_env_absent", b""),
            }
        }
        fold_dependency_inputs(
            &mut hasher,
            &self.environment,
            &file_hasher,
            &mut budget,
            true,
        )?;
        for name in &prediction.env {
            fold(&mut hasher, "env_name", name.as_bytes());
            match std::env::var_os(name) {
                Some(value) => {
                    if let Some(tool) = tools.get(name) {
                        fold(&mut hasher, "env_value", tool.normalized.as_bytes());
                        fold(&mut hasher, "env_tool_digest", tool.digest.as_bytes());
                    } else {
                        fold(
                            &mut hasher,
                            "env_value",
                            &self.environment.normalize_value(value.as_encoded_bytes()),
                        );
                    }
                }
                None => fold(&mut hasher, "env_absent", b""),
            }
        }
        for declared in &prediction.inputs {
            // An unmapped absolute input may name the recording checkout.
            // Bind it to this package so a prediction from another checkout
            // cannot replay a run keyed on that checkout's unchanged files.
            // This extra field also stops entries written before the binding
            // from matching, without discarding safely mapped recordings.
            if Path::new(declared).is_absolute() {
                fold(
                    &mut hasher,
                    "absolute_input_manifest_dir",
                    self.environment.manifest_dir.as_os_str().as_encoded_bytes(),
                );
            }
            let path = PathBuf::from(self.environment.denormalize_str(declared));
            fold(&mut hasher, "input", declared.as_bytes());
            let excluded = if prediction.default_package {
                package_exclusions(&path, &self.environment)
            } else {
                Vec::new()
            };
            let state = declared_input_state(
                &path,
                &excluded,
                &file_hasher,
                &mut budget,
                prediction.default_package,
                &self.environment,
                inputs::OmittedTimes::from_config(&self.config),
            )?;
            fold(&mut hasher, "state", state.as_bytes());
        }
        external::fold_inputs(
            &mut hasher,
            &prediction.external_link_inputs,
            &self.environment,
            &file_hasher,
        )?;
        // It changes the archives the script writes, so it is keyed where it
        // is set. Other hosts keep their existing keys.
        if cfg!(target_os = "macos")
            && let Some(value) = zero_ar_date(inherited_zero_ar_date, true)
        {
            fold(&mut hasher, "zero_ar_date", value.as_encoded_bytes());
        }
        match &prediction.embedded_roots {
            // A prediction recorded before the roots were: its non-portable
            // results bind to their `OUT_DIR`, as they always did.
            None => {
                if !prediction.portable_out_dir {
                    fold(
                        &mut hasher,
                        "out_dir",
                        self.environment.out_dir.as_os_str().as_encoded_bytes(),
                    );
                }
            }
            Some(embedded) => {
                for placeholder in embedded {
                    fold(&mut hasher, "embedded_root", placeholder.as_bytes());
                    for value in self.environment.root_values(placeholder) {
                        fold(&mut hasher, "embedded_root_value", &value);
                    }
                }
                // Kache versions that cannot write the files back never
                // compute this key.
                if prediction.rewrites_text {
                    fold(&mut hasher, "rewrites_text", b"");
                }
            }
        }
        // Kache versions that restore a leftover without watching for its
        // readers never compute this key.
        for placeholder in &prediction.leftover_roots {
            fold(&mut hasher, "leftover_root", placeholder.as_bytes());
            if readers == leftovers::Readers::Seen {
                for value in self.environment.root_values(placeholder) {
                    fold(&mut hasher, "leftover_root_value", &value);
                }
            }
        }
        if let Some(salt) = &self.config.key_salt {
            fold(&mut hasher, "salt", salt.as_bytes());
        }
        Ok(hasher.finalize().to_hex().to_string())
    }

    #[cfg(test)]
    fn restore(&self, meta: &EntryMeta) -> Result<u64> {
        self.restore_from(&self.store, meta, self.leftover_readers())
    }

    /// Restore `meta` using blobs from `blobs`. Hash memos are written to this
    /// run's own store, so a read-only source is left unchanged. `readers` is
    /// what the key that found `meta` was computed with.
    fn restore_from(
        &self,
        blobs: &Store,
        meta: &EntryMeta,
        readers: leftovers::Readers,
    ) -> Result<u64> {
        let logical;
        let (manifest, meta) = if image::reserved(&meta.crate_name) {
            let (manifest, translated) = image::restore(self, blobs, meta)?;
            logical = translated;
            (manifest, &logical)
        } else {
            let manifest = meta
                .files
                .iter()
                .find(|file| file.name == MANIFEST_NAME)
                .context("recorded run has no manifest")?;
            let manifest: Manifest =
                serde_json::from_slice(&std::fs::read(blobs.blob_path(&manifest.hash))?)?;
            (manifest, meta)
        };
        anyhow::ensure!(
            matches!(manifest.version, 1..=rooted_links::MANIFEST_VERSION),
            "unsupported build-script manifest"
        );
        // Also guard legacy entries before touching the current output tree.
        outside::validate_named_paths(
            &self.environment.denormalize_str(&manifest.stdout),
            &self.environment,
        )?;
        rooted_links::validate_manifest(&manifest)?;
        // The recorded run started from an empty OUT_DIR (see `record`), so
        // the restored state is exact only if this one does too.
        clear_directory(&self.environment.out_dir)?;
        let restored = self
            .restore_outputs(blobs, meta, &manifest)
            .and_then(|size| {
                self.note_leftovers(&manifest, leftovers::Origin::restored(readers))?;
                Ok(size)
            });
        let size = finish_restore(restored, || clear_directory(&self.environment.out_dir))?;
        replay(
            &self.environment.denormalize(manifest.stdout.as_bytes()),
            &self.environment.denormalize(manifest.stderr.as_bytes()),
        );
        Ok(size)
    }

    fn restore_outputs(&self, blobs: &Store, meta: &EntryMeta, manifest: &Manifest) -> Result<u64> {
        let rewritten: BTreeSet<&str> = manifest.rewritten.iter().map(String::as_str).collect();
        let out_dir = &self.environment.out_dir;
        for directory in &manifest.directories {
            std::fs::create_dir_all(out_dir.join(checked_relative(directory)?))?;
        }
        let mut files = Vec::new();
        let mut attributes = Vec::new();
        let mut texts = Vec::new();
        let mut size = 0;
        for cached in &meta.files {
            let Some(relative) = cached.name.strip_prefix(OUT_PREFIX) else {
                continue;
            };
            let target = out_dir.join(checked_relative(relative)?);
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let blob = blobs.blob_path(&cached.hash);
            anyhow::ensure!(
                blob.is_file(),
                "blob for {} was evicted before restore",
                cached.name
            );
            size += cached.size;
            if rewritten.contains(cached.name.as_str()) {
                texts.push((blob, target, cached.executable));
                continue;
            }
            files.push((blob, target));
            attributes.push((cached.executable, cached.hash.as_str(), cached.size));
        }
        // Each file published here is a verbatim copy of its blob, so the
        // blob's name is its hash: memoised at the stamp the file has once
        // its mode is set, the units that read it next (a static library a
        // crate links) take the hash from the memo instead of reading it.
        let mut restored = Vec::new();
        for (artifact, (executable, hash, size)) in
            restore::prepare(&files)?.into_iter().zip(attributes)
        {
            let target = artifact.target().to_path_buf();
            artifact.publish_replacing()?;
            set_executable(&target, executable)?;
            // APFS clones retain the blob's old time. Native consumers must
            // see a restored header as newly written.
            kache_store::link::touch_mtime_write_clock(&target)?;
            if size >= kache_store::file_hash::MIN_PERSISTED_HASH_BYTES as u64
                && let Ok(fingerprint) = kache_store::file_hash::FileFingerprint::from_path(&target)
            {
                restored.push((fingerprint, hash));
            }
        }
        self.store.record_verified_file_hashes(&restored);
        for (blob, target, executable) in texts {
            std::fs::write(
                &target,
                self.environment.denormalize(&std::fs::read(&blob)?),
            )?;
            set_executable(&target, executable)?;
        }
        for empty in &manifest.empty_files {
            let target = out_dir.join(checked_relative(&empty.name)?);
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(&target, b"")?;
            set_executable(&target, empty.executable)?;
        }
        for symlink in &manifest.symlinks {
            restore_symlink(out_dir, symlink)?;
        }
        for symlink in &manifest.rooted_symlinks {
            rooted_links::restore(&self.environment, symlink)?;
        }
        rooted_links::validate_restored_relative(&self.environment, &manifest.symlinks)?;
        size += outside::restore(blobs, &self.environment, meta, manifest, &rewritten)?;
        Ok(size)
    }

    fn tool_snapshot(&self) -> Result<ToolSnapshot> {
        let mut tools = ToolSnapshot::new();
        let file_hasher = self.store.file_hasher();
        for name in ["RUSTC_LINKER", "RUSTC", "RUSTDOC"] {
            let Ok(value) = std::env::var(name) else {
                continue;
            };
            if let Some((normalized, digest)) = path_only_tool(
                name,
                &value,
                &self.environment,
                &self.config.path_only_env_vars,
                &file_hasher,
            )? {
                let resolved = std::fs::canonicalize(&value)?;
                tools.insert(
                    name.to_string(),
                    ToolState {
                        normalized,
                        digest,
                        identity: kache_store::file_hash::FileFingerprint::from_path(&resolved)?,
                    },
                );
            }
        }
        Ok(tools)
    }

    fn record_run(&self, script: &ScriptRun) -> Result<()> {
        self.record_with_tools(
            &script.output.stdout,
            &script.output.stderr,
            script.compile_ms,
            script.started,
            &script.tools,
        )
    }

    /// Whether a script that wrote into its inputs is worth a second run: not
    /// when one already did so again on its second run.
    fn reruns_settle(&self) -> bool {
        !matches!(
            self.store
                .file_hash_cache()
                .get_input_prediction(&self.unsettled_identity()),
            Ok(Some(_))
        )
    }

    fn mark_unsettled(&self) {
        let _ = self.store.file_hash_cache().put_input_prediction(
            &self.unsettled_identity(),
            PREDICTION_SCHEMA,
            Some(CRATE_NAME),
            "{}",
        );
    }

    fn unsettled_identity(&self) -> String {
        format!("{UNSETTLED_PREFIX}{}", self.identity())
    }

    #[cfg(test)]
    fn record(
        &self,
        stdout: &[u8],
        stderr: &[u8],
        compile_ms: u64,
        started: std::time::SystemTime,
    ) -> Result<()> {
        self.record_with_tools(stdout, stderr, compile_ms, started, &self.tool_snapshot()?)
    }

    fn record_with_tools(
        &self,
        stdout: &[u8],
        stderr: &[u8],
        compile_ms: u64,
        started: std::time::SystemTime,
        tools: &ToolSnapshot,
    ) -> Result<()> {
        let stdout_text =
            std::str::from_utf8(stdout).context("build-script stdout is not UTF-8")?;
        let Some((inputs, env, default_package)) =
            parse_declarations(stdout_text, &self.environment)
        else {
            anyhow::bail!("it asks to rerun every time");
        };
        // An input written while the script ran is either an edit racing the
        // build or the script writing into its own inputs; the key computed
        // now would describe neither the bytes the run read nor a run that
        // can be replayed.
        for declared in &inputs {
            let path = PathBuf::from(self.environment.denormalize_str(declared));
            let excluded = if default_package {
                package_exclusions(&path, &self.environment)
            } else {
                Vec::new()
            };
            for file in declared_input_files(&path, default_package)? {
                if modified_since(&file, &excluded, started)? {
                    return Err(InputsChanged.into());
                }
            }
        }
        let OutDirContents {
            files,
            directories: manifest_dirs,
            empty_files,
            symlinks,
            rooted_symlinks,
        } = collect_out_dir_with_environment(
            &self.environment,
            self.config.build_script_out_dir_max_size,
            MAX_OUT_DIR_FILES,
        )?;
        let (used_bytes, used_entries) =
            outside::out_dir_share(&files, &symlinks, rooted_symlinks.len())?;
        let mut outside_outputs = outside::collect(
            stdout_text,
            &self.environment,
            self.config.build_script_out_dir_max_size,
            used_bytes,
            used_entries,
        )?;
        let has_outside = !outside_outputs.is_empty();
        let mut files = files;
        files.extend(std::mem::take(&mut outside_outputs.files));
        let staging = tempfile::Builder::new()
            .prefix("kache-build-script-")
            .tempdir()?;
        let OutputRoots {
            files,
            rewritten,
            mut embedded,
            leftovers,
            leftover_roots,
        } = self.environment.classify_outputs(files, staging.path())?;
        // Directives are replayed with this run's roots. One that names a
        // root in a spelling the replacement misses, or the checkout beside
        // the package (`cargo:rustc-env=PROTO=<workspace>/proto`), would
        // reach another checkout as it is.
        let normalized_stdout = self.environment.normalize(stdout);
        let scan = self.environment.root_scan();
        // cc echoes CFLAGS as plain text and aws-lc-sys as a Cargo warning.
        // Both can name a prefix map's source without affecting compilation.
        // Keep unknown directives since they can supply dependency metadata.
        let directives = stdout_text
            .lines()
            .map(str::trim_start)
            .filter(|line| line.starts_with("cargo:"))
            .filter(|line| !line.starts_with("cargo:warning="))
            .filter(|line| !line.starts_with("cargo::warning="))
            .collect::<Vec<_>>()
            .join("\n");
        let mut named = scan.spelled(&self.environment.normalize(directives.as_bytes()));
        // Before the replacement, which can put a placeholder in the middle
        // of the checkout's path.
        if scan.names_checkout_beside_roots(directives.as_bytes()) {
            named.insert(CHECKOUT_PLACEHOLDER);
        }
        embedded.extend(named.into_iter().map(str::to_string));
        embedded.sort();
        embedded.dedup();
        let mut prediction = recorded_prediction(
            inputs,
            env,
            default_package,
            embedded,
            !rewritten.is_empty(),
        );
        prediction.external_link_inputs = external::paths(stdout_text, &self.environment);
        prediction.leftover_roots = leftover_roots;
        let key_start = std::time::Instant::now();
        // Use the pre-execution tool bytes for the key. Recheck after output
        // staging so an edit or link retarget cannot label old outputs with a
        // new tool's digest, even when it preserves the target's old mtime.
        let key = self.action_key_with(&prediction, std::env::var_os(ZERO_AR_DATE_ENV), tools)?;
        if self.tool_snapshot()? != *tools {
            return Err(InputsChanged.into());
        }
        let key_ms = key_start.elapsed().as_millis() as u64;
        let manifest = Manifest {
            // Version 1 would restore placeholders verbatim, version 2 would
            // leave symlinks out, and version 3 would replay a link search
            // without the files it names outside OUT_DIR.
            version: if rooted_symlinks.is_empty() {
                outside::manifest_version(!symlinks.is_empty(), !rewritten.is_empty(), has_outside)
            } else {
                rooted_links::MANIFEST_VERSION
            },
            directories: manifest_dirs,
            empty_files,
            symlinks,
            rooted_symlinks,
            stdout: String::from_utf8_lossy(&normalized_stdout).into_owned(),
            stderr: String::from_utf8_lossy(&self.environment.normalize(stderr)).into_owned(),
            rewritten,
            leftovers,
            outside_directories: outside_outputs.directories,
            outside_empty_files: outside_outputs.empty_files,
            outside_symlinks: outside_outputs.symlinks,
        };
        let manifest_path = staging.path().join(MANIFEST_NAME);
        std::fs::write(&manifest_path, serde_json::to_vec(&manifest)?)?;
        // Before the run can be found: a reader of this OUT_DIR must already
        // be watched when another checkout restores it.
        self.note_leftovers(&manifest, leftovers::Origin::Own)?;
        let mut output_files = files;
        let image_namespace = image::encode(
            self,
            &key,
            &prediction,
            &manifest,
            &mut output_files,
            staging.path(),
        )?;
        output_files.push((manifest_path, MANIFEST_NAME.to_string()));
        let size: u64 = output_files
            .iter()
            .filter_map(|(path, _)| std::fs::metadata(path).ok())
            .map(|meta| meta.len())
            .sum();
        let store_start = std::time::Instant::now();
        let put = self.store.put_with_compile_time_independent(
            &key,
            image_namespace.as_deref().unwrap_or(CRATE_NAME),
            &["build-script".to_string()],
            &[],
            &std::env::var("TARGET").unwrap_or_default(),
            &std::env::var("PROFILE").unwrap_or_default(),
            &output_files,
            "",
            "",
            compile_ms,
            crate::store::PutSource::HeldWhileWaiting,
        )?;
        let store_ms = store_start.elapsed().as_millis() as u64;
        self.record_prediction(&prediction)?;
        self.log(
            EventResult::Miss,
            &key,
            key_ms,
            0,
            0,
            store_ms,
            put,
            size,
            compile_ms,
            false,
        );
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn log(
        &self,
        result: EventResult,
        key: &str,
        key_ms: u64,
        lookup_ms: u64,
        restore_ms: u64,
        store_ms: u64,
        put: StorePutResult,
        size: u64,
        compile_ms: u64,
        readonly_store: bool,
    ) {
        let root = crate::wrapper::build_script_event_root(
            &self.environment.out_dir,
            &self.environment.manifest_dir,
        );
        let elapsed_ms = self.start.elapsed().as_millis() as u64;
        crate::wrapper::log_event(
            &self.config,
            EventInputs::new(&root, CRATE_NAME, result, elapsed_ms)
                .package(package_name())
                .compile_time_ms(compile_ms)
                .size(size)
                .keyed(key, key_ms, FileHashStats::default())
                .lookup_ms(lookup_ms)
                .restore_ms(restore_ms)
                .store_ms(store_ms)
                .store_put(put)
                .readonly_store(readonly_store),
        );
    }

    /// A run that executed but was not stored is a passthrough, so reports
    /// count it as uncached rather than losing it.
    fn log_unrecorded(&self, why: &str, compile_ms: u64) {
        tracing::debug!("build-script result not recorded: {why}");
        let root = crate::wrapper::build_script_event_root(
            &self.environment.out_dir,
            &self.environment.manifest_dir,
        );
        let elapsed_ms = self.start.elapsed().as_millis() as u64;
        crate::wrapper::log_event(
            &self.config,
            EventInputs::new(&root, CRATE_NAME, EventResult::Passthrough, elapsed_ms)
                .compile_time_ms(compile_ms)
                .package(package_name())
                .passthrough_reason(unrecorded_reason(why)),
        );
    }
}

fn package_name() -> String {
    std::env::var("CARGO_PKG_NAME").unwrap_or_default()
}

fn unrecorded_reason(why: &str) -> String {
    format!("refused|build-script run not recorded: {why}")
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct Manifest {
    version: u32,
    /// Every directory under `OUT_DIR`, so empty ones come back too.
    directories: Vec<String>,
    empty_files: Vec<EmptyFile>,
    stdout: String,
    stderr: String,
    /// Files stored with their roots as placeholders (version 2).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    rewritten: Vec<String>,
    /// The rewritten files that are leftovers (see [`leftovers`]). Only a
    /// key that older readers never compute leads to a manifest with any.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    leftovers: Vec<String>,
    /// Symlinks that stay inside `OUT_DIR` (version 3).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    symlinks: Vec<Symlink>,
    /// Links whose targets are checked suffixes of the run's allowed roots.
    /// Version 5 keeps older readers from silently omitting these links.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    rooted_symlinks: Vec<RootedSymlink>,
    /// Directories under the target directory, outside `OUT_DIR`, that the
    /// script named. Version 4. Absent on a manifest written before that.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    outside_directories: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    outside_empty_files: Vec<EmptyFile>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    outside_symlinks: Vec<Symlink>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct EmptyFile {
    name: String,
    executable: bool,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct Symlink {
    name: String,
    target: String,
}

/// Whether a symlink at `link`, relative to the root of a tree, resolves to
/// `target` inside the tree whatever the other links in it point at:
/// `target` is relative, climbs with leading `..` no higher than the root,
/// and then only descends. A `..` after a name could climb out of a
/// directory that is itself a link. The root itself is not inside.
pub(crate) fn link_stays_inside(link: &Path, target: &Path) -> bool {
    let Some(parent) = link.parent() else {
        return false;
    };
    let depth = parent.components().count();
    let mut climbed = 0;
    let mut descended = false;
    for component in target.components() {
        match component {
            std::path::Component::ParentDir if !descended => climbed += 1,
            std::path::Component::Normal(_) => descended = true,
            std::path::Component::CurDir => {}
            _ => return false,
        }
    }
    climbed <= depth
}

/// Create a recorded symlink under `out_dir`. `link_stays_inside` holds only
/// when every directory above the link is a real directory, so a link whose
/// path passes through an already restored link is refused.
fn restore_symlink(out_dir: &Path, symlink: &Symlink) -> Result<()> {
    let link = checked_relative(&symlink.name)?;
    anyhow::ensure!(
        link_stays_inside(link, Path::new(&symlink.target)),
        "recorded build-script symlink leaves OUT_DIR: {} -> {}",
        symlink.name,
        symlink.target
    );
    let mut directory = out_dir.to_path_buf();
    for component in link.parent().into_iter().flat_map(Path::components) {
        directory.push(component);
        anyhow::ensure!(
            std::fs::symlink_metadata(&directory).is_ok_and(|metadata| metadata.is_dir()),
            "recorded build-script symlink is not under a real directory of OUT_DIR: {} -> {}",
            symlink.name,
            symlink.target
        );
    }
    let path = out_dir.join(link);
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&symlink.target, &path)?;
        Ok(())
    }
    #[cfg(not(unix))]
    anyhow::bail!(
        "build-script symlinks are only restored on Unix: {}",
        path.display()
    )
}

/// Reject a recorded name that would escape `OUT_DIR`.
fn checked_relative(name: &str) -> Result<&Path> {
    let path = Path::new(name);
    anyhow::ensure!(
        !name.is_empty()
            && path.is_relative()
            && path
                .components()
                .all(|component| matches!(component, std::path::Component::Normal(_))),
        "recorded build-script output has an unsafe name: {name}"
    );
    Ok(path)
}

fn set_executable(path: &Path, executable: bool) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = if executable { 0o755 } else { 0o644 };
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    let _ = (path, executable);
    Ok(())
}

/// Every regular file under `OUT_DIR` as `(path, "out/<relative>")`, plus the
/// directory list, the zero-byte files the store will not take as blobs, and
/// the symlinks.
struct OutDirContents {
    files: Vec<(PathBuf, String)>,
    directories: Vec<String>,
    empty_files: Vec<EmptyFile>,
    symlinks: Vec<Symlink>,
    rooted_symlinks: Vec<RootedSymlink>,
}

#[cfg(test)]
fn collect_out_dir(out_dir: &Path) -> Result<OutDirContents> {
    collect_out_dir_capped(out_dir, MAX_OUT_DIR_FILES)
}

/// [`collect_out_dir`] with `max_entries` for its file and symlink cap.
#[cfg(test)]
fn collect_out_dir_capped(out_dir: &Path, max_entries: usize) -> Result<OutDirContents> {
    collect_out_dir_inner(
        out_dir,
        kache_config::config::DEFAULT_BUILD_SCRIPT_OUT_DIR_MAX_SIZE,
        max_entries,
        None,
    )
}

fn collect_out_dir_with_environment(
    environment: &Environment,
    max_bytes: u64,
    max_entries: usize,
) -> Result<OutDirContents> {
    collect_out_dir_inner(
        &environment.out_dir,
        max_bytes,
        max_entries,
        Some(environment),
    )
}

/// Fails when the regular files pass `max_bytes` or the files and symlinks
/// pass `max_entries`: such a run is left uncached.
fn collect_out_dir_inner(
    out_dir: &Path,
    max_bytes: u64,
    max_entries: usize,
    environment: Option<&Environment>,
) -> Result<OutDirContents> {
    let mut files = Vec::new();
    let mut directories = Vec::new();
    let mut empty = Vec::new();
    let mut symlinks = Vec::new();
    let mut rooted_symlinks = Vec::new();
    let mut total = 0u64;
    let mut pending = vec![out_dir.to_path_buf()];
    while let Some(directory) = pending.pop() {
        let mut entries: Vec<_> = std::fs::read_dir(&directory)?.collect::<std::io::Result<_>>()?;
        entries.sort_by_key(std::fs::DirEntry::file_name);
        for entry in entries {
            let path = entry.path();
            let relative = path
                .strip_prefix(out_dir)?
                .to_str()
                .context("OUT_DIR entry name is not UTF-8")?
                .replace(std::path::MAIN_SEPARATOR, "/");
            let metadata = std::fs::symlink_metadata(&path)?;
            if metadata.file_type().is_symlink() {
                let target = std::fs::read_link(&path)?;
                anyhow::ensure!(
                    files.len() + symlinks.len() + rooted_symlinks.len() < max_entries,
                    "OUT_DIR is too large to record"
                );
                if link_stays_inside(Path::new(&relative), &target)
                    && match environment {
                        Some(environment) => {
                            rooted_links::relative_target_is_internal(environment, &path, &target)?
                        }
                        None => true,
                    }
                {
                    symlinks.push(Symlink {
                        target: target
                            .to_str()
                            .context("OUT_DIR symlink target is not UTF-8")?
                            .to_string(),
                        name: relative,
                    });
                } else if let Some(environment) = environment {
                    rooted_symlinks.push(rooted_links::record(environment, &path, relative)?);
                } else {
                    anyhow::bail!(
                        "OUT_DIR contains a symlink that is absolute or leaves it: {relative} -> {}",
                        target.display()
                    );
                }
            } else if metadata.is_dir() {
                directories.push(relative);
                pending.push(path);
            } else if metadata.is_file() {
                if metadata.len() == 0 {
                    empty.push(EmptyFile {
                        name: relative,
                        executable: kache_store::filesystem::is_executable(&metadata),
                    });
                    continue;
                }
                total = total.saturating_add(metadata.len());
                anyhow::ensure!(
                    total <= max_bytes
                        && files.len() + symlinks.len() + rooted_symlinks.len() < max_entries,
                    "OUT_DIR is too large to record"
                );
                files.push((path, format!("{OUT_PREFIX}{relative}")));
            } else {
                anyhow::bail!("OUT_DIR contains an unsupported entry");
            }
        }
    }
    Ok(OutDirContents {
        files,
        directories,
        empty_files: empty,
        symlinks,
        rooted_symlinks,
    })
}

/// How long a hermetic run no target directory links to stays for the next
/// worktree that needs it.
pub(crate) const HERMETIC_UNLINKED_RETENTION: std::time::Duration =
    std::time::Duration::from_secs(604_800);

/// Remove hermetic runs no target directory links to that have gone
/// unlinked for `keep_unlinked`. See [`hermetic::sweep`].
pub(crate) fn sweep_hermetic_out_dirs(
    cache_dir: &Path,
    keep_unlinked: std::time::Duration,
) -> Result<hermetic::Sweep> {
    hermetic::sweep(cache_dir, std::time::SystemTime::now(), keep_unlinked)
}

/// [`sweep_hermetic_out_dirs`] with the standing retention, for the GC
/// drivers. A failed sweep leaves the runs in place for the next one.
pub(crate) fn sweep_hermetic_out_dirs_for_gc(cache_dir: &Path) {
    match sweep_hermetic_out_dirs(cache_dir, HERMETIC_UNLINKED_RETENTION) {
        Ok(sweep) => tracing::debug!("build-script run sweep: {sweep:?}"),
        Err(error) => tracing::warn!("build-script run sweep failed: {error:#}"),
    }
}

/// Whether `path` lies in a sealed hermetic build-script `OUT_DIR`.
pub(crate) fn in_sealed_out_dir(path: &Path) -> bool {
    hermetic::in_sealed_out_dir(path)
}

/// Link `link`, to be renamed to the Cargo `OUT_DIR` at `cargo_out_dir`, to
/// the sealed hermetic run `shared` in `cache_dir`, and record it for the
/// sweep. See [`hermetic::link_sealed_out_dir`].
#[cfg(unix)]
pub(crate) fn link_sealed_out_dir(
    cache_dir: &Path,
    shared: &Path,
    cargo_out_dir: &Path,
    link: &Path,
) -> Result<Option<HeldRun>> {
    hermetic::link_sealed_out_dir(cache_dir, shared, cargo_out_dir, link)
}

#[cfg(unix)]
pub(crate) use hermetic::HeldRun;

#[cfg(all(test, unix))]
pub(crate) use hermetic::test_support as hermetic_test_support;

/// Turn an `OUT_DIR` that a hermetic run left as a symlink to its shared,
/// read-only directory back into an empty directory of this target's own, so
/// nothing writes through the link.
fn detach_out_dir(out_dir: &Path) -> Result<()> {
    if std::fs::symlink_metadata(out_dir).is_ok_and(|meta| meta.file_type().is_symlink()) {
        std::fs::remove_file(out_dir)?;
        std::fs::create_dir(out_dir)?;
    }
    Ok(())
}

fn directory_is_empty(directory: &Path) -> bool {
    std::fs::read_dir(directory).is_ok_and(|mut entries| entries.next().is_none())
}

fn clear_directory(directory: &Path) -> Result<()> {
    std::fs::create_dir_all(directory)?;
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        if std::fs::symlink_metadata(&path)?.is_dir() {
            std::fs::remove_dir_all(&path)?;
        } else {
            std::fs::remove_file(&path)?;
        }
    }
    Ok(())
}

/// Whether anything under `path` (a file or a tree) was modified at or after
/// `since`.
fn modified_since(path: &Path, excluded: &[PathBuf], since: std::time::SystemTime) -> Result<bool> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    if metadata.modified()? >= since {
        return Ok(true);
    }
    if metadata.is_dir() {
        for entry in std::fs::read_dir(path)? {
            let child = entry?.path();
            if excluded.contains(&child) {
                continue;
            }
            if modified_since(&child, excluded, since)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn package_exclusions(package: &Path, environment: &Environment) -> Vec<PathBuf> {
    // Cargo's extraction markers are not source inputs (cargo package --list).
    let mut excluded = vec![
        package.join(".git"),
        package.join("target"),
        package.join(".cargo-ok"),
        package.join(".cargo-checksum.json"),
    ];
    for (root, placeholder) in &environment.mappings {
        if *placeholder == TARGET_DIR_PLACEHOLDER && root.starts_with(package) {
            excluded.push(root.clone());
        }
    }
    excluded
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    fn read_leases_supported(path: &Path) -> bool {
        use std::os::fd::AsRawFd;
        let file = std::fs::File::open(path).unwrap();
        let fd = file.as_raw_fd();
        // Probe independently of the helper under test. Restrict the fallback
        // to documented unsupported/permission errors, not an arbitrary failure.
        // SAFETY: fcntl on a descriptor owned by this fixture, with integer args.
        let configured = unsafe { libc::fcntl(fd, 10, libc::SIGURG) } == 0;
        // SAFETY: as above; no other thread has this private fixture open.
        if configured && unsafe { libc::fcntl(fd, libc::F_SETLEASE, libc::F_RDLCK) } == 0 {
            // SAFETY: as above.
            assert_eq!(
                unsafe { libc::fcntl(fd, libc::F_SETLEASE, libc::F_UNLCK) },
                0
            );
            return true;
        }
        let error = std::io::Error::last_os_error();
        assert!(
            matches!(
                error.raw_os_error(),
                Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ENOSYS | libc::EPERM | libc::EACCES)
            ),
            "unexpected uncontended lease failure: {error}"
        );
        false
    }

    #[cfg(target_os = "linux")]
    struct HeldWriter {
        release: Option<std::sync::mpsc::Sender<()>>,
        worker: Option<std::thread::JoinHandle<()>>,
    }

    #[cfg(target_os = "linux")]
    impl HeldWriter {
        fn new(path: &Path) -> Self {
            let path = path.to_path_buf();
            let (release, released) = std::sync::mpsc::channel();
            let (ready, writer_ready) = std::sync::mpsc::channel();
            let worker = std::thread::spawn(move || {
                let writer = std::fs::OpenOptions::new().write(true).open(path).unwrap();
                ready.send(()).unwrap();
                let _ = released.recv();
                drop(writer);
            });
            let held = Self {
                release: Some(release),
                worker: Some(worker),
            };
            writer_ready
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("writer opens the file");
            held
        }

        fn release(&mut self) {
            drop(self.release.take());
            self.worker.take().unwrap().join().unwrap();
        }
    }

    #[cfg(target_os = "linux")]
    impl Drop for HeldWriter {
        fn drop(&mut self) {
            // Disconnect before joining, including when an assertion unwinds.
            drop(self.release.take());
            if let Some(worker) = self.worker.take() {
                let _ = worker.join();
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_written_executable_waits_for_a_known_writer_before_running() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script");
        kache_fs::testutil::write_executable(&script, "#!/bin/sh\nexit 0\n");
        if !read_leases_supported(&script) {
            assert!(!wait_for_no_writers(&script));
            return;
        }

        let mut writer = HeldWriter::new(&script);
        let error = std::process::Command::new(&script).status().unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::ETXTBSY));
        let mut observed_busy = false;
        assert!(wait_for_no_writers_with(&script, NO_WRITERS_WAIT, || {
            if !observed_busy {
                observed_busy = true;
                writer.release();
            } else {
                // Another test's child may also have inherited the writer.
                std::thread::sleep(std::time::Duration::from_micros(500));
            }
        }));
        assert!(observed_busy, "success must follow an observed busy lease");
        assert!(
            std::process::Command::new(&script)
                .status()
                .unwrap()
                .success()
        );
        assert!(wait_for_no_writers(&script), "an idle file needs no retry");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn read_lease_retry_distinguishes_busy_deadline_and_unavailable_leases() {
        use std::cell::Cell;
        use std::time::{Duration, Instant};

        let released = Cell::new(false);
        assert!(wait_for_read_lease(
            Instant::now() + NO_WRITERS_WAIT,
            || {
                if released.get() {
                    Ok(())
                } else {
                    Err(std::io::Error::from_raw_os_error(libc::EAGAIN))
                }
            },
            || released.set(true),
        ));
        assert!(released.get());

        assert!(!wait_for_read_lease(
            Instant::now() - Duration::from_secs(1),
            || Err(std::io::Error::from_raw_os_error(libc::EAGAIN)),
            || panic!("an expired wait must not retry"),
        ));
        for code in [
            libc::EINVAL,
            libc::EOPNOTSUPP,
            libc::ENOSYS,
            libc::EPERM,
            libc::EACCES,
            libc::EINTR,
        ] {
            assert!(
                !wait_for_read_lease(
                    Instant::now() + NO_WRITERS_WAIT,
                    || Err(std::io::Error::from_raw_os_error(code)),
                    || panic!("a terminal error must not retry"),
                ),
                "errno {code}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_held_writer_obeys_an_expired_deadline_and_missing_paths_fail_open() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        assert!(!wait_for_no_writers(&dir.path().join("missing")));
        let path = dir.path().join("held");
        kache_fs::testutil::write_executable(&path, "#!/bin/sh\nexit 0\n");
        if !read_leases_supported(&path) {
            assert!(!wait_for_no_writers(&path));
            return;
        }
        let _writer = HeldWriter::new(&path);
        assert!(!wait_for_no_writers_with(
            &path,
            std::time::Duration::ZERO,
            || panic!("an expired lease must not sleep"),
        ));
    }

    fn environment(out_dir: &Path, manifest_dir: &Path) -> Environment {
        let mut mappings = vec![
            (out_dir.to_path_buf(), "${KACHE_OUT_DIR}"),
            (manifest_dir.to_path_buf(), "${KACHE_MANIFEST_DIR}"),
        ];
        mappings.sort_by_key(|(root, _)| std::cmp::Reverse(root.as_os_str().len()));
        Environment {
            out_dir: out_dir.to_path_buf(),
            manifest_dir: manifest_dir.to_path_buf(),
            spellings: mappings.clone(),
            mappings,
            base_dirs: Vec::new(),
            dependency_roots: Vec::new(),
            target: None,
            ownership_roots: Vec::new(),
        }
    }

    #[test]
    fn find_bytes_handles_bounds_and_repeated_first_bytes() {
        assert_eq!(find_bytes(b"abcabc", b"bc"), Some(1));
        assert_eq!(find_bytes(b"xxab", b"ab"), Some(2));
        assert_eq!(
            find_bytes(b"aab", b"ab"),
            Some(1),
            "a false first-byte match moves on"
        );
        assert_eq!(
            find_bytes(b"abc", b"abc"),
            Some(0),
            "a needle the size of the haystack"
        );
        assert_eq!(find_bytes(b"ab", b"abc"), None);
        assert_eq!(find_bytes(b"abc", b""), None);
        assert_eq!(find_bytes(b"", b"a"), None);
        assert_eq!(
            replace_all(b"/t/out/x /t/out/y", b"/t/out", b"${O}"),
            b"${O}/x ${O}/y"
        );
        assert_eq!(replace_all(b"keep", b"", b"x"), b"keep");
    }

    #[test]
    fn package_exclusions_cover_vcs_target_and_mapped_target_roots_inside_the_package() {
        let package = Path::new("/src/pkg");
        let environment = Environment {
            out_dir: PathBuf::from("/src/pkg/target/debug/build/pkg-1/out"),
            manifest_dir: package.to_path_buf(),
            mappings: vec![
                (
                    PathBuf::from("/src/pkg/target/debug"),
                    "${KACHE_TARGET_DIR}",
                ),
                (PathBuf::from("/src/pkg"), "${KACHE_MANIFEST_DIR}"),
                (
                    PathBuf::from("/elsewhere/target/debug"),
                    "${KACHE_TARGET_DIR}",
                ),
            ],
            spellings: Vec::new(),
            base_dirs: Vec::new(),
            dependency_roots: Vec::new(),
            target: None,
            ownership_roots: Vec::new(),
        };
        let excluded = package_exclusions(package, &environment);
        assert_eq!(
            excluded,
            vec![
                PathBuf::from("/src/pkg/.git"),
                PathBuf::from("/src/pkg/target"),
                PathBuf::from("/src/pkg/.cargo-ok"),
                PathBuf::from("/src/pkg/.cargo-checksum.json"),
                PathBuf::from("/src/pkg/target/debug"),
            ],
            "only target roots under the package are excluded, never the manifest root"
        );
    }

    #[test]
    fn target_dir_strips_the_unit_profile_and_captured_target() {
        assert_eq!(
            target_dir_for(Path::new("/t/debug/build/pkg-1/out"), None),
            Some(PathBuf::from("/t"))
        );
        for target in [
            "x86_64-unknown-linux-gnu",
            "wasm32-wasip1",
            "wasm32-wasip2",
            "wasm32v1-none",
            "board",
        ] {
            for unit in ["pkg-0123456789abcdef", "pkg/0123456789abcdef"] {
                let path = PathBuf::from(format!("/t/{target}/debug/build/{unit}/out"));
                assert_eq!(
                    target_dir_for(&path, None),
                    Some(PathBuf::from(format!("/t/{target}"))),
                    "without a target name the triple prefix stays"
                );
                assert_eq!(
                    target_dir_for(&path, Some(OsStr::new(target))),
                    Some(PathBuf::from("/t"))
                );
                assert_eq!(
                    target_dir_for(&path, Some(OsStr::new("another-target"))),
                    Some(PathBuf::from(format!("/t/{target}"))),
                    "a different captured target must not strip this prefix"
                );
            }
        }
        assert_eq!(
            target_dir_for(
                Path::new("/t/debug/build/pkg-1/out"),
                Some(OsStr::new("board"))
            ),
            Some(PathBuf::from("/t"))
        );
        assert_eq!(
            target_dir_for(Path::new("/t/debug/other/pkg-1/out"), None),
            None
        );
        assert_eq!(target_dir_for(Path::new("out"), None), None);
    }

    #[test]
    fn zero_ar_date_defaults_on_apple_hosts_and_keeps_user_values() {
        assert_eq!(zero_ar_date(None, true), Some("1".into()));
        assert_eq!(zero_ar_date(None, false), None);
        assert_eq!(zero_ar_date(Some("0".into()), true), Some("0".into()));
        assert_eq!(zero_ar_date(Some("0".into()), false), Some("0".into()));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn real_command_zeroes_archive_dates_on_macos() {
        let command = real_command(Path::new("/bin/true"), &[]);
        let value = command
            .get_envs()
            .find(|(name, _)| *name == ZERO_AR_DATE_ENV)
            .and_then(|(_, value)| value);
        assert!(value.is_some(), "build scripts must run with ZERO_AR_DATE");
    }

    #[test]
    fn cargo_environment_lists_fixed_and_prefixed_variables_with_normalized_values() {
        let _lock = crate::test_support::process_state_test_lock();
        let env = environment(Path::new("/t/debug/build/pkg-1/out"), Path::new("/src/pkg"));
        let saved: Vec<(&str, Option<std::ffi::OsString>)> = ["CARGO_PKG_NAME", "PKG_CONFIG_PATH"]
            .into_iter()
            .map(|name| (name, std::env::var_os(name)))
            .collect();
        // SAFETY: the process-state lock serialises environment edits.
        unsafe {
            std::env::set_var("CARGO_PKG_NAME", "kt");
            std::env::set_var("DEP_Z_INCLUDE", "/t/debug/build/z-1/out/include");
            std::env::set_var("CARGO_CFG_UNIX", "");
            std::env::set_var("KACHE_TEST_UNRELATED_VAR", "no");
            std::env::remove_var("PKG_CONFIG_PATH");
        }
        let vars = cargo_environment(&env);
        unsafe {
            std::env::remove_var("DEP_Z_INCLUDE");
            std::env::remove_var("CARGO_CFG_UNIX");
            std::env::remove_var("KACHE_TEST_UNRELATED_VAR");
            for (name, value) in saved {
                match value {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }
        assert_eq!(vars["CARGO_PKG_NAME"].as_deref(), Some(b"kt".as_slice()));
        assert_eq!(
            vars["DEP_Z_INCLUDE"].as_deref(),
            Some(b"/t/debug/build/z-1/out/include".as_slice()),
            "values outside a mapped root stay verbatim"
        );
        assert_eq!(vars["CARGO_CFG_UNIX"].as_deref(), Some(b"".as_slice()));
        assert!(
            vars.contains_key("TARGET"),
            "fixed names are listed even when unset"
        );
        assert_eq!(vars["PKG_CONFIG_PATH"], None);
        assert!(!vars.contains_key("KACHE_TEST_UNRELATED_VAR"));
        assert!(vars.len() >= 16);
    }

    #[test]
    fn path_only_tools_require_an_assertion_and_key_their_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let store = Store::open(&config).unwrap();
        let hasher = store.file_hasher();
        let roots = [dir.path().join("a"), dir.path().join("b")];
        let mut environments = Vec::new();
        for root in &roots {
            std::fs::create_dir_all(root.join("build")).unwrap();
            std::fs::write(root.join("build/linker"), b"exec cc \"$@\"\n").unwrap();
            let mut env = environment(&root.join("target/out"), &root.join("crate"));
            env.base_dirs.push(root.clone());
            environments.push(env);
        }
        let states = |name: &str, allowlist: &[String]| {
            environments
                .iter()
                .zip(&roots)
                .map(|(env, root)| {
                    path_only_tool(
                        name,
                        root.join("build/linker").to_str().unwrap(),
                        env,
                        allowlist,
                        &hasher,
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>()
        };
        let allowlist = vec!["RUSTC_LINKER".to_string()];
        assert_eq!(states("RUSTC_LINKER", &[]), vec![None, None]);
        assert_eq!(
            states("DEP_LINKER", &["DEP_LINKER".into()]),
            vec![None, None]
        );
        assert_eq!(
            states("RUSTC_LINKER", &["other:RUSTC_LINKER".into()]),
            vec![None, None]
        );
        let identical = states("RUSTC_LINKER", &allowlist);
        assert!(identical[0].is_some());
        assert_eq!(identical[0], identical[1]);
        assert_eq!(
            identical[0].as_ref().unwrap().0,
            "${KACHE_BASE_DIR}/build/linker"
        );
        std::fs::write(roots[1].join("build/linker"), b"exec ld \"$@\"\n").unwrap();
        let changed = states("RUSTC_LINKER", &allowlist);
        assert_ne!(
            changed[0], changed[1],
            "different tool bytes cannot share a run"
        );
        for name in ["RUSTC", "RUSTDOC"] {
            assert!(states(name, &[name.into()])[0].is_some());
            assert_eq!(states(name, &allowlist), vec![None, None]);
        }
        assert!(
            path_only_tool(
                "RUSTC_LINKER",
                "/outside/linker",
                &environments[0],
                &allowlist,
                &hasher
            )
            .unwrap()
            .is_none()
        );
        assert!(
            path_only_tool(
                "RUSTC_LINKER",
                roots[0].join("missing").to_str().unwrap(),
                &environments[0],
                &allowlist,
                &hasher
            )
            .is_err()
        );
        assert!(
            path_only_tool(
                "RUSTC_LINKER",
                roots[0]
                    .with_extension("other")
                    .join("linker")
                    .to_str()
                    .unwrap(),
                &environments[0],
                &allowlist,
                &hasher
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn a_path_only_linker_shares_build_script_keys_without_ignoring_tool_changes() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let original = std::env::var_os("RUSTC_LINKER");
        let roots = [dir.path().join("a"), dir.path().join("b")];
        for root in &roots {
            std::fs::create_dir_all(root.join("build")).unwrap();
            std::fs::write(root.join("build/linker"), b"exec cc \"$@\"\n").unwrap();
        }
        let mut prediction = prediction_with(Some(Vec::new()), true);
        prediction.env.push("RUSTC_LINKER".into());
        let key = |root: &Path, allow: bool| {
            let mut config = crate::test_support::test_config(dir.path().join("cache"));
            if allow {
                config.path_only_env_vars.push("RUSTC_LINKER".into());
            }
            let mut env = environment(&root.join("target/out"), &root.join("crate"));
            env.base_dirs.push(root.to_path_buf());
            let run = Run {
                store: Store::open(&config).unwrap(),
                config,
                binary_hash: "aaaa".into(),
                environment: env,
                start: std::time::Instant::now(),
            };
            // SAFETY: the process-state lock serializes environment edits.
            unsafe {
                std::env::set_var("RUSTC_LINKER", root.join("build/linker"));
            }
            run.action_key(&prediction).unwrap()
        };
        assert_ne!(key(&roots[0], false), key(&roots[1], false));
        assert_eq!(key(&roots[0], true), key(&roots[1], true));
        std::fs::write(roots[1].join("build/linker"), b"exec ld \"$@\"\n").unwrap();
        assert_ne!(key(&roots[0], true), key(&roots[1], true));
        // SAFETY: the process-state lock is still held.
        unsafe {
            match original {
                Some(value) => std::env::set_var("RUSTC_LINKER", value),
                None => std::env::remove_var("RUSTC_LINKER"),
            }
        }
    }

    fn run_with_path_only_linker(dir: &Path) -> Run {
        let root = dir.join("checkout");
        std::fs::create_dir_all(root.join("build")).unwrap();
        std::fs::create_dir_all(root.join("crate")).unwrap();
        std::fs::write(root.join("crate/build.rs"), b"fn main() {}").unwrap();
        let mut config = crate::test_support::test_config(dir.join("cache"));
        config.path_only_env_vars.push("RUSTC_LINKER".into());
        let mut env = environment(&root.join("target/out"), &root.join("crate"));
        env.base_dirs.push(root);
        std::fs::create_dir_all(&env.out_dir).unwrap();
        std::fs::write(env.out_dir.join("result"), b"old-tool-result").unwrap();
        Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".into(),
            environment: env,
            start: std::time::Instant::now(),
        }
    }

    const TOOL_STDOUT: &[u8] =
        b"cargo:rerun-if-changed=build.rs\ncargo:rerun-if-env-changed=RUSTC_LINKER\n";

    #[test]
    fn tool_keys_use_the_execution_snapshot_and_refuse_edits_before_recording() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let run = run_with_path_only_linker(dir.path());
        let tool = run.environment.base_dirs[0].join("build/linker");
        std::fs::write(&tool, b"old-tool").unwrap();
        let saved = std::env::var_os("RUSTC_LINKER");
        // SAFETY: environment edits are serialized by the process-state lock.
        unsafe { std::env::set_var("RUSTC_LINKER", &tool) };
        let tools = run.tool_snapshot().unwrap();
        let mut prediction = prediction_with(Some(Vec::new()), true);
        prediction.env.push("RUSTC_LINKER".into());
        let key_before = run.action_key_with(&prediction, None, &tools).unwrap();
        let old = filetime::FileTime::from_unix_time(1, 0);
        // This can happen during execution or while its outputs are staged.
        // Preserving mtime cannot hide the new digest and local fingerprint.
        std::fs::write(&tool, b"new-tool").unwrap();
        filetime::set_file_mtime(&tool, old).unwrap();
        assert_eq!(
            run.action_key_with(&prediction, None, &tools).unwrap(),
            key_before
        );
        let current = run.tool_snapshot().unwrap();
        assert_ne!(
            run.action_key_with(&prediction, None, &current).unwrap(),
            key_before
        );
        let settled = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        assert!(
            run.record_with_tools(TOOL_STDOUT, b"", 1, settled, &tools)
                .unwrap_err()
                .is::<InputsChanged>()
        );
        assert!(run.prediction().unwrap().is_none());
        assert_eq!(run.store.entry_count().unwrap(), 0);
        run.record_with_tools(TOOL_STDOUT, b"", 1, settled, &current)
            .unwrap();
        let prediction = run.prediction().unwrap().unwrap();
        assert!(
            run.store
                .get(&run.action_key(&prediction).unwrap())
                .unwrap()
                .is_some()
        );
        // SAFETY: the process-state lock is still held.
        unsafe {
            match saved {
                Some(value) => std::env::set_var("RUSTC_LINKER", value),
                None => std::env::remove_var("RUSTC_LINKER"),
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn retargeted_tool_links_and_ancestor_links_invalidate_recording_even_with_identical_bytes() {
        let _lock = crate::test_support::process_state_test_lock();
        let saved = std::env::var_os("RUSTC_LINKER");
        for ancestor in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let run = run_with_path_only_linker(dir.path());
            let build = run.environment.base_dirs[0].join("build");
            let old_dir = build.join("old");
            let new_dir = build.join("new");
            let old = filetime::FileTime::from_unix_time(1, 0);
            for root in [&old_dir, &new_dir] {
                std::fs::create_dir(root).unwrap();
                std::fs::write(root.join("linker"), b"same-tool").unwrap();
                filetime::set_file_mtime(root.join("linker"), old).unwrap();
            }
            let middle = build.join("middle");
            let tool = if ancestor {
                std::os::unix::fs::symlink(&old_dir, &middle).unwrap();
                middle.join("linker")
            } else {
                std::os::unix::fs::symlink(old_dir.join("linker"), &middle).unwrap();
                let outer = build.join("linker");
                std::os::unix::fs::symlink(&middle, &outer).unwrap();
                filetime::set_symlink_file_times(&outer, old, old).unwrap();
                outer
            };
            // SAFETY: the process-state lock is held.
            unsafe { std::env::set_var("RUSTC_LINKER", &tool) };
            let tools = run.tool_snapshot().unwrap();
            std::fs::remove_file(&middle).unwrap();
            let target = if ancestor {
                new_dir
            } else {
                new_dir.join("linker")
            };
            std::os::unix::fs::symlink(target, &middle).unwrap();
            let current = run.tool_snapshot().unwrap();
            assert_eq!(tools["RUSTC_LINKER"].digest, current["RUSTC_LINKER"].digest);
            assert_ne!(tools, current, "local identity must detect a link retarget");
            let settled = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
            assert!(
                run.record_with_tools(TOOL_STDOUT, b"", 1, settled, &tools)
                    .unwrap_err()
                    .is::<InputsChanged>()
            );
            assert_eq!(run.store.entry_count().unwrap(), 0);
            assert!(run.prediction().unwrap().is_none());
        }
        // SAFETY: the process-state lock is still held.
        unsafe {
            match saved {
                Some(value) => std::env::set_var("RUSTC_LINKER", value),
                None => std::env::remove_var("RUSTC_LINKER"),
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn script_execution_captures_tools_before_the_script_can_edit_them() {
        use std::os::unix::fs::PermissionsExt;
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let run = run_with_path_only_linker(dir.path());
        let tool = run.environment.base_dirs[0].join("build/linker");
        std::fs::write(&tool, b"old-tool").unwrap();
        let saved = std::env::var_os("RUSTC_LINKER");
        // SAFETY: the process-state lock serializes environment edits.
        unsafe { std::env::set_var("RUSTC_LINKER", &tool) };
        let script = dir.path().join("script");
        std::fs::write(&script, b"#!/bin/sh\nprintf 'new-tool' > \"$RUSTC_LINKER\"\nprintf 'cargo:rerun-if-changed=build.rs\\ncargo:rerun-if-env-changed=RUSTC_LINKER\\n'\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let first = ScriptRun::start(&script, &[], &run).unwrap();
        assert!(first.succeeded());
        assert_ne!(first.tools, run.tool_snapshot().unwrap());
        assert!(run.record_run(&first).unwrap_err().is::<InputsChanged>());
        assert_eq!(run.store.entry_count().unwrap(), 0);
        // SAFETY: the process-state lock is still held.
        unsafe {
            match saved {
                Some(value) => std::env::set_var("RUSTC_LINKER", value),
                None => std::env::remove_var("RUSTC_LINKER"),
            }
        }
    }

    #[test]
    fn the_switch_only_turns_off_on_zero_or_false() {
        let _lock = crate::test_support::process_state_test_lock();
        // SAFETY: the process-state lock serialises environment edits.
        unsafe { std::env::remove_var(ENABLE_ENV) };
        assert!(enabled());
        for (value, expected) in [
            ("0", false),
            ("false", false),
            ("1", true),
            ("yes", true),
            ("", true),
        ] {
            unsafe { std::env::set_var(ENABLE_ENV, value) };
            assert_eq!(enabled(), expected, "{value:?}");
        }
        unsafe { std::env::remove_var(ENABLE_ENV) };
    }

    #[test]
    fn only_a_build_script_bin_in_a_build_unit_directory_is_a_compiled_build_script() {
        let parse = |argv: &[&str]| {
            RustcArgs::parse(&argv.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug").join("build").join("pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        let unit_str = unit.to_str().unwrap();
        let good = parse(&[
            "rustc",
            "--crate-name",
            "build_script_build",
            "--crate-type",
            "bin",
            "build.rs",
            "--out-dir",
            unit_str,
            "-C",
            "extra-filename=-1",
        ]);
        assert_eq!(
            compiled_build_script(&good),
            None,
            "the binary has to exist before it can be shimmed"
        );
        let binary = unit.join(if cfg!(windows) {
            "build_script_build-1.exe"
        } else {
            "build_script_build-1"
        });
        std::fs::write(&binary, "elf").unwrap();
        assert_eq!(compiled_build_script(&good), Some(binary));
        let deps = dir.path().join("debug").join("deps");
        std::fs::create_dir_all(&deps).unwrap();
        let deps_str = deps.to_str().unwrap();
        for (stem, at) in [("pkg-1", &unit), ("build_script_build-1", &deps)] {
            std::fs::write(at.join(stem), "elf").unwrap();
        }
        for (label, argv) in [
            (
                "not a build script",
                vec![
                    "rustc",
                    "--crate-name",
                    "pkg",
                    "--crate-type",
                    "bin",
                    "src/main.rs",
                    "--out-dir",
                    unit_str,
                    "-C",
                    "extra-filename=-1",
                ],
            ),
            (
                "not a bin",
                vec![
                    "rustc",
                    "--crate-name",
                    "build_script_build",
                    "--crate-type",
                    "lib",
                    "build.rs",
                    "--out-dir",
                    unit_str,
                    "-C",
                    "extra-filename=-1",
                ],
            ),
            (
                "not under build/",
                vec![
                    "rustc",
                    "--crate-name",
                    "build_script_build",
                    "--crate-type",
                    "bin",
                    "build.rs",
                    "--out-dir",
                    deps_str,
                    "-C",
                    "extra-filename=-1",
                ],
            ),
        ] {
            assert!(compiled_build_script(&parse(&argv)).is_none(), "{label}");
        }
    }

    /// A restore decides from the arguments before the binary exists.
    #[test]
    fn build_script_output_needs_no_binary_on_disk() {
        let parse = |argv: &[&str]| {
            RustcArgs::parse(&argv.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
        };
        let unit = Path::new("/nowhere/debug/build/pkg-1");
        let args = parse(&[
            "rustc",
            "--crate-name",
            "build_script_build",
            "--crate-type",
            "bin",
            "build.rs",
            "--out-dir",
            unit.to_str().unwrap(),
            "-C",
            "extra-filename=-1",
        ]);
        assert_eq!(
            build_script_output(&args),
            Some(unit.join(if cfg!(windows) {
                "build_script_build-1.exe"
            } else {
                "build_script_build-1"
            }))
        );
        assert_eq!(compiled_build_script(&args), None);

        // Cargo 1.100 passes no extra filename and writes into the unit's `out`.
        let out = Path::new("/nowhere/debug/build/pkg/0123456789abcdef/out");
        let args = parse(&[
            "rustc",
            "--crate-name",
            "build_script_build",
            "--crate-type",
            "bin",
            "build.rs",
            "--out-dir",
            out.to_str().unwrap(),
        ]);
        assert_eq!(
            build_script_output_for(&args, false),
            Some(out.join(if cfg!(windows) {
                "build_script_build.exe"
            } else {
                "build_script_build"
            }))
        );
        assert_eq!(
            build_script_output_for(&args, true),
            None,
            "a [[bin]] named build-script-build is not a build script"
        );
    }

    #[test]
    fn padded_rerun_declarations_keep_exact_paths_and_environment_names() {
        let dir = tempfile::tempdir().unwrap();
        let env = environment(&dir.path().join("out"), &dir.path().join("pkg"));
        for prefix in ["cargo:", "cargo::"] {
            for (leading, trailing) in [("", ""), (" \t", " \t\r")] {
                let stdout = format!(
                    "{leading}{prefix}rerun-if-changed=input{trailing}\n\
                     {leading}{prefix}rerun-if-env-changed=APP_MODE{trailing}\n"
                );
                let (inputs, names, default) = parse_declarations(&stdout, &env).unwrap();
                assert_eq!(names, ["APP_MODE"], "environment declaration: {stdout:?}");
                assert_eq!(
                    inputs,
                    [format!(
                        "${{KACHE_MANIFEST_DIR}}{}input",
                        std::path::MAIN_SEPARATOR
                    )],
                    "file declaration: {stdout:?}"
                );
                assert!(
                    !default,
                    "explicit declarations must not use the package default"
                );
            }
        }
    }

    #[test]
    fn an_empty_rerun_if_env_changed_name_is_not_a_declaration() {
        let env = environment(Path::new("/t/build/pkg-1/out"), Path::new("/src/pkg"));
        let (inputs, names, default) =
            parse_declarations("cargo:rerun-if-env-changed=\n", &env).unwrap();
        assert!(names.is_empty());
        assert!(default, "nothing declared means the package is the input");
        assert_eq!(inputs, ["${KACHE_MANIFEST_DIR}"]);

        let (inputs, names, default) =
            parse_declarations("cargo:rerun-if-env-changed=FOO\n", &env).unwrap();
        assert_eq!(names, ["FOO"]);
        assert!(!default, "a declared variable is a declaration");
        assert!(inputs.is_empty());

        let (inputs, names, default) =
            parse_declarations("cargo:rerun-if-changed=build.rs\n", &env).unwrap();
        assert!(names.is_empty());
        assert!(!default, "a declared path is a declaration");
        assert_eq!(
            inputs,
            [format!(
                "${{KACHE_MANIFEST_DIR}}{}build.rs",
                std::path::MAIN_SEPARATOR
            )]
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_root_maps_both_spellings_and_a_plain_root_maps_once() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir_all(real.join("out")).unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        // SAFETY: the process-state lock serialises environment edits.
        unsafe {
            std::env::set_var("OUT_DIR", link.join("out"));
            std::env::set_var("CARGO_MANIFEST_DIR", &real);
            std::env::remove_var("CARGO_TARGET_DIR");
            std::env::remove_var("CARGO_HOME");
        }
        let environment = Environment::capture();
        unsafe {
            std::env::remove_var("OUT_DIR");
            std::env::remove_var("CARGO_MANIFEST_DIR");
        }
        let environment = environment.unwrap();
        let canonical_out = std::fs::canonicalize(link.join("out")).unwrap();
        let out_roots: Vec<_> = environment
            .mappings
            .iter()
            .filter(|(_, placeholder)| *placeholder == "${KACHE_OUT_DIR}")
            .map(|(root, _)| root.clone())
            .collect();
        assert!(out_roots.contains(&link.join("out")), "{out_roots:?}");
        assert!(out_roots.contains(&canonical_out), "{out_roots:?}");
        let manifest_roots = environment
            .mappings
            .iter()
            .filter(|(_, placeholder)| *placeholder == "${KACHE_MANIFEST_DIR}")
            .count();
        assert_eq!(
            manifest_roots,
            usize::from(std::fs::canonicalize(&real).unwrap() != real) + 1,
            "a root that is already canonical is mapped once"
        );
    }

    #[test]
    fn base_dir_root_accepts_only_an_absolute_checkout() {
        let root = if cfg!(windows) { r"C:\\" } else { "/" };
        let checkout = if cfg!(windows) {
            r"C:\\work\\app"
        } else {
            "/work/app"
        };
        assert_eq!(
            base_dir_root(Some(checkout.into())),
            Some(PathBuf::from(checkout))
        );
        assert_eq!(base_dir_root(Some("work/app".into())), None);
        assert_eq!(base_dir_root(Some(root.into())), None);
        assert_eq!(base_dir_root(Some("".into())), None);
        assert_eq!(base_dir_root(None), None);
    }

    #[test]
    fn remap_flag_base_dirs_rewrites_only_path_remapping_sources() {
        let base = PathBuf::from("/work/app");
        let bases = [base.clone()];
        let remap =
            |text: &str| String::from_utf8(remap_flag_base_dirs(text.as_bytes(), &bases)).unwrap();

        // Every remapping flag, in both rustc spellings.
        for flag in [
            "-ffile-prefix-map=",
            "-fdebug-prefix-map=",
            "-fmacro-prefix-map=",
            "-fprofile-prefix-map=",
            "--remap-path-prefix=",
            "--remap-path-prefix ",
            "--remap-path-prefix\x1f",
        ] {
            assert_eq!(
                remap(&format!("{flag}/work/app=.")),
                format!("{flag}${{KACHE_BASE_DIR}}=."),
                "{flag:?}"
            );
        }
        // A flag through which the compiler reads files keeps the checkout.
        assert_eq!(remap("-I/work/app/include"), "-I/work/app/include");
        // Only the whole root, never a longer sibling or a nested path.
        assert_eq!(
            remap("-ffile-prefix-map=/work/apps=."),
            "-ffile-prefix-map=/work/apps=."
        );
        assert_eq!(
            remap("-ffile-prefix-map=/work/app/src=."),
            "-ffile-prefix-map=/work/app/src=."
        );
        // Every occurrence, with and without a declared base.
        assert_eq!(
            remap("-ffile-prefix-map=/work/app=. -fdebug-prefix-map=/work/app=."),
            "-ffile-prefix-map=${KACHE_BASE_DIR}=. -fdebug-prefix-map=${KACHE_BASE_DIR}=."
        );
        assert_eq!(
            String::from_utf8(remap_flag_base_dirs(b"-ffile-prefix-map=/work/app=.", &[])).unwrap(),
            "-ffile-prefix-map=/work/app=."
        );
    }

    #[test]
    fn a_base_dir_keys_the_same_across_checkouts_only_in_remapping_flags() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let mut remapped = Vec::new();
        let mut included = Vec::new();
        for checkout in ["clone-a", "clone-b"] {
            let checkout = dir.path().join(checkout);
            let out = checkout.join("target/release/build/libz-sys-1234/out");
            std::fs::create_dir_all(&out).unwrap();
            let manifest = dir.path().join("registry/libz-sys");
            std::fs::create_dir_all(&manifest).unwrap();
            // SAFETY: the process-state lock serialises environment edits.
            unsafe {
                std::env::set_var("OUT_DIR", &out);
                std::env::set_var("CARGO_MANIFEST_DIR", &manifest);
                std::env::set_var("KACHE_BASE_DIR", &checkout);
                std::env::remove_var("CARGO_HOME");
            }
            let environment = Environment::capture();
            unsafe {
                std::env::remove_var("OUT_DIR");
                std::env::remove_var("CARGO_MANIFEST_DIR");
                std::env::remove_var("KACHE_BASE_DIR");
            }
            let environment = environment.unwrap();
            // Both spellings of a symlinked checkout, each once.
            let canonical = std::fs::canonicalize(&checkout).unwrap();
            assert!(environment.base_dirs.contains(&checkout));
            assert!(environment.base_dirs.contains(&canonical));
            assert_eq!(
                environment.base_dirs.len(),
                1 + usize::from(canonical != checkout)
            );
            let value = |text: String| {
                String::from_utf8(environment.normalize_value(text.as_bytes())).unwrap()
            };
            remapped.push(value(format!("-ffile-prefix-map={}=.", checkout.display())));
            included.push(value(format!("-I{}/include", checkout.display())));
            // An output that spells the checkout cannot move to another one.
            let spelled = out.join("paths.txt");
            std::fs::write(&spelled, format!("src={}/vendor", checkout.display())).unwrap();
            let staging = tempfile::tempdir().unwrap();
            let roots = environment
                .classify_outputs(vec![(spelled, "paths.txt".into())], staging.path())
                .unwrap();
            assert_eq!(roots.embedded, vec![BASE_DIR_PLACEHOLDER.to_string()]);
            assert!(roots.rewritten.is_empty(), "no mapped root to rewrite");
        }
        assert_eq!(remapped[0], "-ffile-prefix-map=${KACHE_BASE_DIR}=.");
        assert_eq!(remapped[0], remapped[1]);
        assert_ne!(
            included[0], included[1],
            "headers read from a checkout stay in the key"
        );
    }

    /// One output of a run, sorted by how it names the run's roots.
    fn classify_one(env: &Environment, name: &str, contents: &[u8]) -> (OutputRoots, Vec<u8>) {
        let file = env.out_dir.join(name);
        std::fs::write(&file, contents).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let roots = env
            .classify_outputs(vec![(file, name.into())], staging.path())
            .unwrap();
        let stored = std::fs::read(&roots.files[0].0).unwrap();
        (roots, stored)
    }

    /// `{:?}`, JSON and string literals double each `\`, and CMake writes `/`:
    /// such a file names the recording checkout as much as a plain path does.
    #[test]
    fn a_root_binds_however_its_separators_are_written() {
        let dir = tempfile::tempdir().unwrap();
        let env = environment(dir.path(), Path::new(r"C:\ws\pkg"));
        for text in [
            r#"include_str!("C:\\ws\\pkg\\data\\a.txt")"#,
            r#"set(SRC "C:/ws/pkg/data")"#,
            "\0C:\\ws\\pkg\\data",
        ] {
            let (roots, stored) = classify_one(&env, "gen.rs", text.as_bytes());
            assert_eq!(roots.embedded, ["${KACHE_MANIFEST_DIR}"], "{text}");
            assert!(roots.rewritten.is_empty(), "{text}");
            assert_eq!(stored, text.as_bytes());
        }
        assert_eq!(
            path_spellings(b"/ws/pkg", false),
            [b"/ws/pkg".to_vec()],
            "one search per root where separators have one spelling"
        );
    }

    #[test]
    fn wide_paths_bind_binary_outputs_without_rewriting_them() {
        assert_eq!(
            path_spellings(b"C:/a", true),
            [b"C:/a".to_vec(), b"C\0:\0/\0a\0".to_vec()]
        );
        let package = r"C:\café\pkg";
        let scan = RootScan {
            roots: vec![(path_spellings(package.as_bytes(), true), "package")],
            checkouts: path_spellings(r"C:\café".as_bytes(), true),
        };
        let wide = |path: &str| {
            let mut bytes = vec![0];
            bytes.extend(path.encode_utf16().flat_map(u16::to_le_bytes));
            bytes
        };
        let dir = tempfile::tempdir().unwrap();
        let env = environment(dir.path(), Path::new(package));
        for path in [package, r"C:\\café\\pkg", "C:/café/pkg"] {
            let bytes = wide(path);
            assert_eq!(scan.spelled(path.as_bytes()), BTreeSet::from(["package"]));
            assert_eq!(scan.spelled(&bytes), BTreeSet::from(["package"]));
            assert_eq!(env.normalize(&bytes), bytes);
            assert!(env.rooted_text(&bytes).is_none());
            let (roots, stored) = classify_one(&env, "gen.o", &bytes);
            assert_eq!(stored, bytes);
            assert!(roots.rewritten.is_empty());
            assert_eq!(roots.embedded.is_empty(), !cfg!(windows));
        }
        for path in [r"C:\café\other", r"C:\\café\\other", "C:/café/other"] {
            assert_eq!(
                scan.spelled(&wide(path)),
                BTreeSet::from([CHECKOUT_PLACEHOLDER])
            );
        }
        assert!(scan.spelled(&wide("c:/café/pkg")).is_empty());
        assert_eq!(path_spellings(b"\xff", true), [vec![0xff]]);
    }

    /// A path beside the package differs between checkouts although it starts
    /// at no root a placeholder stands for.
    #[test]
    fn a_path_beside_the_package_binds_the_run_to_its_checkout() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let ws = base.join("ws");
        std::fs::create_dir_all(ws.join(".git")).unwrap();
        // The target directory is elsewhere: only the checkout names `ws`.
        let env = package_environment(&base.join("t/target"), &ws.join("cargo"), &ws.join("pkg"));
        let shared = ws.join("shared/a.txt");
        let (roots, _) = classify_one(&env, "gen.txt", shared.as_os_str().as_encoded_bytes());
        assert_eq!(roots.embedded, [CHECKOUT_PLACEHOLDER]);

        // Registry sources are the same for every checkout that shares this
        // Cargo home, also one below the checkout.
        let registry = ws.join("cargo/registry/src/y-1/y.c");
        let object = [b"\0".as_slice(), registry.as_os_str().as_encoded_bytes()].concat();
        let (roots, _) = classify_one(&env, "y.o", &object);
        assert_eq!(roots.embedded, ["${KACHE_CARGO_HOME}"]);
        // Both in one file: the second is still found.
        let both = [
            object,
            b"\0".to_vec(),
            shared.into_os_string().into_encoded_bytes(),
        ]
        .concat();
        let (roots, _) = classify_one(&env, "both.o", &both);
        assert_eq!(
            roots.embedded,
            ["${KACHE_CARGO_HOME}", CHECKOUT_PLACEHOLDER]
        );

        // The directory that holds the target directory counts too, as it
        // does for a registry package that looks for the workspace there.
        let env = checkout_environment(&base.join("t/target"), &base.join("cargo"));
        let beside = base.join("t/schema.json");
        let (roots, _) = classify_one(&env, "gen.txt", beside.as_os_str().as_encoded_bytes());
        assert_eq!(roots.embedded, [CHECKOUT_PLACEHOLDER]);
        let (roots, _) = classify_one(&env, "gen.txt", b"/usr/include/zlib.h");
        assert!(roots.embedded.is_empty());
    }

    #[test]
    fn checkout_dirs_cover_the_workspace_and_leave_out_the_file_system_root() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let ws = base.join("ws");
        std::fs::create_dir_all(ws.join("pkg")).unwrap();
        // No VCS metadata: the workspace manifest is what marks the checkout.
        std::fs::write(ws.join("Cargo.toml"), "[workspace]\nmembers = [\"pkg\"]\n").unwrap();
        std::fs::write(ws.join("pkg/Cargo.toml"), "[package]\nname = \"x\"\n").unwrap();
        let mut env =
            package_environment(&base.join("t/target"), &base.join("cargo"), &ws.join("pkg"));
        assert_eq!(env.checkout_dirs(), [base.join("t"), ws.clone()]);
        env.mappings = vec![(PathBuf::from("/target"), TARGET_DIR_PLACEHOLDER)];
        assert_eq!(env.checkout_dirs(), std::slice::from_ref(&ws));
        env.mappings = vec![(ws.join("target/other"), TARGET_DIR_PLACEHOLDER)];
        assert_eq!(env.checkout_dirs(), [ws], "whichever target directory");
    }

    #[cfg(unix)]
    #[test]
    fn a_checkout_reached_through_a_symlink_is_found_in_both_spellings() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let (real, link) = (base.join("real"), base.join("link"));
        std::fs::create_dir_all(real.join(".git")).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let env = package_environment(
            &base.join("t/target"),
            &base.join("cargo"),
            &link.join("pkg"),
        );
        for checkout in [real, link] {
            let shared = checkout.join("shared/a.txt");
            let (roots, _) = classify_one(&env, "gen.txt", shared.as_os_str().as_encoded_bytes());
            assert_eq!(roots.embedded, [CHECKOUT_PLACEHOLDER], "{shared:?}");
        }
    }

    /// The recorded run is found again in its own checkout, and in another
    /// one only when neither its files nor its directives name the first.
    #[test]
    fn a_run_that_names_its_checkout_is_not_found_from_another() {
        let _lock = crate::test_support::process_state_test_lock();
        for (what, shared) in [
            ("portable", true),
            ("cc diagnostic", true),
            ("aws warning", true),
            ("double colon warning", true),
            ("metadata", false),
            ("padded directive", false),
            ("file", false),
            ("wide file", !cfg!(windows)),
            ("stdout", false),
            ("stdout, hidden by a shorter root", false),
            ("both, and a root in the file", false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let base = dir.path().canonicalize().unwrap();
            let config = crate::test_support::test_config(base.join("cache"));
            let run = |checkout: &str| {
                let ws = base.join(checkout);
                std::fs::create_dir_all(ws.join(".git")).unwrap();
                Run {
                    store: Store::open(&config).unwrap(),
                    config: config.clone(),
                    binary_hash: "aaaa".to_string(),
                    environment: package_environment(
                        &ws.join("target"),
                        &base.join("cargo"),
                        &ws.join("pkg"),
                    ),
                    start: std::time::Instant::now(),
                }
            };
            let (mut a, mut b) = (run("a"), run("b"));
            let named = base.join("a/shared");
            let mut stdout = "cargo:rerun-if-env-changed=KACHE_TEST_UNSET\n".to_string();
            let mut file = "pub const X: u8 = 1;".to_string();
            match what {
                "cc diagnostic" | "aws warning" | "double colon warning" => {
                    let ws = base.join("a");
                    a.environment.base_dirs.push(ws.clone());
                    b.environment.base_dirs.push(base.join("b"));
                    let flags = format!("-ffile-prefix-map={}=.", ws.display());
                    stdout += &match what {
                        "aws warning" => format!(
                            "cargo:warning=Environment Variable found 'CFLAGS': '{flags}'\n"
                        ),
                        "double colon warning" => format!("cargo::warning={flags}\n"),
                        _ => format!("CFLAGS = Some({flags})\n"),
                    };
                }
                "metadata" => {
                    stdout += &format!("cargo:include={}\n", named.display());
                }
                "padded directive" => {
                    stdout += &format!("  cargo::rustc-env=SHARED={}\n", named.display());
                }
                "file" => file = format!("include!({named:?});"),
                "stdout, hidden by a shorter root" => {
                    for run in [&mut a, &mut b] {
                        let mapping = (PathBuf::from("/a"), "${KACHE_CARGO_HOME}");
                        run.environment.mappings.push(mapping);
                    }
                    stdout += &format!("cargo:rustc-env=SHARED={}\n", named.display());
                }
                "both, and a root in the file" => {
                    let cargo_home = base.join("cargo/registry/src/y-1/y.c");
                    file = format!("\0{}\0{}", named.display(), cargo_home.display());
                    stdout += &format!("cargo:rustc-env=SHARED={}\n", named.display());
                }
                "stdout" => stdout += &format!("cargo:rustc-env=SHARED={}\n", named.display()),
                _ => {}
            }
            let contents = if what == "wide file" {
                named
                    .to_str()
                    .unwrap()
                    .encode_utf16()
                    .flat_map(u16::to_le_bytes)
                    .collect()
            } else {
                file.into_bytes()
            };
            std::fs::write(a.environment.out_dir.join("gen.rs"), contents).unwrap();
            let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
            a.record(stdout.as_bytes(), b"", 5, after).unwrap();
            let prediction = a.prediction().unwrap().unwrap();
            let expected: &[&str] = match what {
                "wide file" if !cfg!(windows) => &[],
                "portable" | "cc diagnostic" | "aws warning" | "double colon warning" => &[],
                "both, and a root in the file" => &["${KACHE_CARGO_HOME}", CHECKOUT_PLACEHOLDER],
                _ => &[CHECKOUT_PLACEHOLDER],
            };
            let embedded = prediction.embedded_roots.as_deref().unwrap();
            assert_eq!(embedded, expected, "{what}: each root once");
            let key = a.action_key(&prediction).unwrap();
            assert!(a.store.get(&key).unwrap().is_some(), "{what}");
            assert_eq!(key == b.action_key(&prediction).unwrap(), shared, "{what}");
        }
    }

    /// Older kache reads `portable_out_dir` alone: it must be true only for
    /// a result it could restore verbatim anywhere.
    #[test]
    fn a_recorded_prediction_tells_older_readers_what_they_can_restore() {
        let recorded = |embedded: &[&str], rewrites_text: bool| {
            let embedded = embedded.iter().map(|root| root.to_string()).collect();
            recorded_prediction(Vec::new(), Vec::new(), true, embedded, rewrites_text)
        };
        let plain = recorded(&[], false);
        assert!(plain.portable_out_dir && !plain.rewrites_text);
        assert_eq!(plain.embedded_roots, Some(Vec::new()));
        let rewritten = recorded(&[], true);
        assert!(!rewritten.portable_out_dir && rewritten.rewrites_text);
        let bound = recorded(&["${KACHE_CARGO_HOME}"], false);
        assert!(!bound.portable_out_dir && !bound.rewrites_text);
        assert_eq!(
            bound.embedded_roots,
            Some(vec!["${KACHE_CARGO_HOME}".to_string()])
        );
    }

    #[test]
    fn whole_paths_and_placeholder_paths() {
        assert_eq!(
            replace_whole_paths(b"/t/out /t/out2 /t/out/x", b"/t/out", b"$"),
            b"$ /t/out2 $/x"
        );
        assert_eq!(replace_whole_paths(b"/usr/src", b"/src", b"$"), b"/usr/src");
        assert_eq!(
            replace_whole_paths(b"/usr//src", b"/src", b"$"),
            b"/usr//src"
        );
        assert_eq!(replace_whole_paths(b"a=/src\n", b"/src", b"$"), b"a=$\n");
        assert_eq!(replace_whole_paths(b"x", b"", b"$"), b"x");
        assert!(only_placeholder_paths(
            b"prefix=${KACHE_OUT_DIR}\nlibdir=${prefix}/lib\n"
        ));
        assert!(only_placeholder_paths(b"Cflags: -I${includedir}"));
        assert!(!only_placeholder_paths(b"Cflags: -I/usr/include"));
        assert!(!only_placeholder_paths(b"${KACHE_OUT_DIR} /opt"));
    }

    #[test]
    fn a_url_is_not_a_path() {
        assert!(only_placeholder_paths(b"URL: https://libssh2.org/"));
        assert!(only_placeholder_paths(b"url https://example.com:8080/a/b"));
        assert!(only_placeholder_paths(b"see <git+ssh://h/r.git>, ${p}/x"));
        assert!(only_placeholder_paths(
            b"URL: HTTPS://h/a\nlibdir=${prefix}/lib"
        ));
        assert!(only_placeholder_paths(b"https://h/a ${p}/x"));
        assert!(only_placeholder_paths(b"URL: git://h/r.git"));
        assert!(only_placeholder_paths(b"URL: ftp://h/a"));
        assert!(only_placeholder_paths(b"URL: http://h/a"));
        assert!(only_placeholder_paths(b"URL: GIT+HTTPS://h/r.git"));
        assert!(!only_placeholder_paths(b"/opt"));
        assert!(!only_placeholder_paths(b"URL: https://h/a /opt"));
        assert!(!only_placeholder_paths(b"URL: https://h/a\n/opt"));
        // A byte that ends a word ends the URL, so a path after it is seen.
        assert!(!only_placeholder_paths(b"see <https://h/a>/opt"));
        assert!(!only_placeholder_paths(b"\"https://h/a\"/opt"));
        assert!(!only_placeholder_paths(
            b"prefix=${KACHE_OUT_DIR}\nURL: https://example.com/a,/opt/include\n"
        ));
        for end in [";", ")", "(", "]", "[", "|", "="] {
            let text = format!("URL: https://example.com/a{end}/opt");
            assert!(!only_placeholder_paths(text.as_bytes()), "{text}");
        }
        // Only a port's `:` stays in the URL, and only in the authority.
        assert!(!only_placeholder_paths(b"URL: https://h/a:/opt"));
        assert!(!only_placeholder_paths(b"URL: https://h,/opt"));
        // A drive letter or a filesystem scheme names a local path.
        for local in [
            "C://Users/foo/out",
            "nfs://server/export/lib",
            "prefix://usr/local",
        ] {
            assert!(!only_placeholder_paths(local.as_bytes()), "{local}");
        }
        assert!(!only_placeholder_paths(b"git+file://h/r.git"));
        assert!(!only_placeholder_paths(b"file:///usr/lib"));
        assert!(!only_placeholder_paths(b"FILE://h/usr/lib"));
        assert!(!only_placeholder_paths(b"x=//h/a"));
        assert!(!only_placeholder_paths(b"://h/a"));
        assert!(!only_placeholder_paths(b" 1x://h/a"));
        assert!(!only_placeholder_paths(b"https:/usr/lib"));
    }

    #[test]
    fn outputs_are_rewritten_as_text_or_bound_to_the_roots_they_spell() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        std::fs::create_dir(&out).unwrap();
        let env = environment(&out, Path::new("/src/pkg"));

        let (roots, stored) = classify_one(&env, "plain.h", b"#define X 1");
        assert!(roots.embedded.is_empty() && roots.rewritten.is_empty());
        assert_eq!(stored, b"#define X 1");

        // A pkg-config file names its own OUT_DIR: stored with placeholders.
        let pc = format!("prefix={}\nlibdir=${{prefix}}/lib\n", out.display());
        let (roots, stored) = classify_one(&env, "z.pc", pc.as_bytes());
        assert!(roots.embedded.is_empty());
        assert_eq!(roots.rewritten, vec!["z.pc".to_string()]);
        assert_eq!(stored, b"prefix=${KACHE_OUT_DIR}\nlibdir=${prefix}/lib\n");
        assert_eq!(
            env.denormalize(&stored),
            pc.as_bytes(),
            "written back as it was"
        );

        let (roots, _) = classify_one(&env, "manifest.txt", b"at /src/pkg/src");
        assert_eq!(roots.rewritten, vec!["manifest.txt".to_string()]);

        // An object names its roots in binary: kept, and bound to each root.
        let object = [b"\x7fELF\0".as_slice(), b"/src/pkg/src/a.c\0"].concat();
        let (roots, stored) = classify_one(&env, "a.o", &object);
        assert_eq!(roots.embedded, vec!["${KACHE_MANIFEST_DIR}".to_string()]);
        assert!(roots.rewritten.is_empty());
        assert_eq!(stored, object);
        let object = [b"\0".as_slice(), out.as_os_str().as_encoded_bytes()].concat();
        let (roots, _) = classify_one(&env, "b.o", &object);
        assert_eq!(roots.embedded, vec!["${KACHE_OUT_DIR}".to_string()]);

        // A root inside a longer path is not that root.
        let sibling = format!("prefix={}2/lib\n", out.display());
        let (roots, stored) = classify_one(&env, "sibling.pc", sibling.as_bytes());
        assert!(
            roots.rewritten.is_empty(),
            "{}",
            String::from_utf8_lossy(&stored)
        );
        assert_eq!(roots.embedded, vec!["${KACHE_OUT_DIR}".to_string()]);
        let (roots, _) = classify_one(&env, "usr.txt", b"see /usr/src/pkg/x.h");
        assert!(roots.rewritten.is_empty());

        // A path no placeholder covers would come back unchanged elsewhere.
        let mixed = format!("prefix={}\nextra=/opt/vendor/include\n", out.display());
        let (roots, stored) = classify_one(&env, "mixed.pc", mixed.as_bytes());
        assert!(roots.rewritten.is_empty());
        assert_eq!(roots.embedded, vec!["${KACHE_OUT_DIR}".to_string()]);
        assert_eq!(stored, mixed.as_bytes());

        // A URL names no local path; one that embeds a root still binds.
        let pc = format!("prefix={}\nURL: https://libssh2.org/\n", out.display());
        let (roots, stored) = classify_one(&env, "libssh2.pc", pc.as_bytes());
        assert_eq!(roots.rewritten, vec!["libssh2.pc".to_string()]);
        assert_eq!(
            stored,
            b"prefix=${KACHE_OUT_DIR}\nURL: https://libssh2.org/\n"
        );
        let pc = format!(
            "prefix={}\nURL: https://h{}/x\n",
            out.display(),
            out.display()
        );
        let (roots, stored) = classify_one(&env, "url-root.pc", pc.as_bytes());
        assert!(roots.rewritten.is_empty());
        assert_eq!(roots.embedded, vec!["${KACHE_OUT_DIR}".to_string()]);
        assert_eq!(stored, pc.as_bytes());

        // Text already holding a placeholder would change on the way back.
        let text = format!("{} and ${{KACHE_OUT_DIR}}", out.display());
        let (roots, stored) = classify_one(&env, "odd.txt", text.as_bytes());
        assert_eq!(roots.embedded, vec!["${KACHE_OUT_DIR}".to_string()]);
        assert_eq!(stored, text.as_bytes());
    }

    /// A write in the clock tick the run started in can be stamped before
    /// the start; it still happened during the run.
    #[test]
    fn a_write_stamped_up_to_a_tick_early_counts_as_during_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("f");
        std::fs::write(&file, "x").unwrap();
        let now = std::time::SystemTime::now();
        let written_before = |ms: u64| {
            let mtime = now - std::time::Duration::from_millis(ms);
            filetime::set_file_mtime(&file, filetime::FileTime::from_system_time(mtime)).unwrap();
            modified_since(&file, &[], write_floor(now)).unwrap()
        };
        assert!(written_before(1));
        assert!(written_before(16), "a default Windows tick");
        assert!(!written_before(1_000));
    }

    #[test]
    fn an_unrecorded_run_is_a_refusal_that_says_why() {
        let reason = unrecorded_reason("a declared input changed while the script ran");
        assert_eq!(
            crate::events::MissReason::classify(&reason),
            crate::events::MissReason::Refused
        );
        assert!(reason.ends_with("a declared input changed while the script ran"));
    }

    #[test]
    fn modified_since_distinguishes_absent_from_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("f");
        std::fs::write(&file, "x").unwrap();
        let later = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        assert!(!modified_since(&dir.path().join("absent"), &[], later).unwrap());
        // Windows reports a path through a file as not found; Unix as ENOTDIR.
        #[cfg(unix)]
        assert!(
            modified_since(&file.join("child"), &[], later).is_err(),
            "a path through a file is an error, not an absence"
        );
        let hasher = crate::cache_key::FileHasher::new();
        let mut budget = 10;
        #[cfg(unix)]
        assert!(
            input_state(&file.join("child"), &[], &hasher, &mut budget, 0).is_err(),
            "an unreadable declared input is an error, not a missing one"
        );
        assert_eq!(
            input_state(&dir.path().join("absent"), &[], &hasher, &mut budget, 0).unwrap(),
            "missing"
        );
    }

    #[test]
    fn an_out_dir_past_the_byte_cap_is_not_recorded() {
        const CAP: u64 = 1 << 20;
        let collect = |out: &Path, cap| collect_out_dir_inner(out, cap, MAX_OUT_DIR_FILES, None);
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        std::fs::create_dir(&out).unwrap();
        // Sparse: the cap is judged on the size the metadata reports.
        let big = std::fs::File::create(out.join("big.bin")).unwrap();
        big.set_len(CAP + 1).unwrap();
        assert!(collect(&out, CAP).is_err());
        assert!(
            collect(&out, CAP + 1).is_ok(),
            "the cap is the configured one"
        );
        big.set_len(CAP / 2).unwrap();
        let second = std::fs::File::create(out.join("second.bin")).unwrap();
        second.set_len(CAP / 2 + 1).unwrap();
        assert!(collect(&out, CAP).is_err(), "sizes add up across files");
        second.set_len(CAP / 2).unwrap();
        assert_eq!(
            collect(&out, CAP).unwrap().files.len(),
            2,
            "the cap is inclusive"
        );
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_count_toward_the_out_dir_entry_cap() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        std::fs::create_dir(&out).unwrap();
        // Entries are visited by name, so the file `z` comes after the links.
        for name in ["a", "b", "c"] {
            std::os::unix::fs::symlink("z", out.join(name)).unwrap();
        }
        assert_eq!(collect_out_dir_capped(&out, 3).unwrap().symlinks.len(), 3);
        assert!(
            collect_out_dir_capped(&out, 2).is_err(),
            "links alone reach the cap"
        );
        std::fs::write(out.join("z"), "z").unwrap();
        assert_eq!(collect_out_dir_capped(&out, 4).unwrap().files.len(), 1);
        assert!(
            collect_out_dir_capped(&out, 3).is_err(),
            "a file after the links is over the cap"
        );
    }

    #[cfg(unix)]
    #[test]
    fn run_real_reports_the_script_status_or_one_when_it_cannot_start() {
        // run_real reads OUT_DIR, which other tests set under this lock.
        let _lock = crate::test_support::process_state_test_lock();
        let saved = std::env::var_os("OUT_DIR");
        // SAFETY: the process-state lock serialises environment edits.
        unsafe { std::env::remove_var("OUT_DIR") };
        let dir = tempfile::tempdir().unwrap();
        let script = |name: &str, body: &str| {
            let path = dir.path().join(name);
            kache_fs::testutil::write_executable(&path, body);
            path
        };
        assert_eq!(run_real(&script("three", "#!/bin/sh\nexit 3\n"), &[]), 3);
        assert_eq!(run_real(&script("zero", "#!/bin/sh\nexit 0\n"), &[]), 0);
        assert_eq!(
            run_real(
                &script("arg", "#!/bin/sh\ntest \"$1\" = arg\n"),
                &["arg".into()]
            ),
            0,
            "arguments reach the script"
        );
        let absent = run_real(&dir.path().join("absent"), &[]);
        if let Some(value) = saved {
            unsafe { std::env::set_var("OUT_DIR", value) };
        }
        assert_eq!(absent, 1);
    }

    #[cfg(unix)]
    #[test]
    fn set_executable_sets_and_clears_the_execute_bits() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("f");
        std::fs::write(&file, "x").unwrap();
        set_executable(&file, true).unwrap();
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o755
        );
        set_executable(&file, false).unwrap();
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o644
        );
        assert!(set_executable(&dir.path().join("absent"), true).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn pinned_kache_resolves_a_relative_executable_symlink() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let cell = dir.path().join("Cellar/kache/1/bin");
        let bin = dir.path().join("bin");
        std::fs::create_dir_all(&cell).unwrap();
        std::fs::create_dir(&bin).unwrap();
        let executable = cell.join("kache");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho pinned\n");
        let symlink = bin.join("kache");
        std::os::unix::fs::symlink("../Cellar/kache/1/bin/kache", &symlink).unwrap();
        let profile = dir.path().join("target/debug");
        let pinned = pin_kache(&symlink, &profile, None).unwrap();
        assert!(std::fs::symlink_metadata(&pinned).unwrap().is_file());
        assert_eq!(
            std::fs::metadata(&pinned).unwrap().permissions().mode() & 0o777,
            0o755
        );
        let identity = kache_fs::file_identity(&pinned).unwrap();
        assert_ne!(identity, kache_fs::file_identity(&executable).unwrap());
        let output =
            crate::test_support::output_retrying_etxtbsy(&mut Command::new(&pinned)).unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"pinned\n");
        assert_eq!(pin_kache(&executable, &profile, None).unwrap(), pinned);
        assert_eq!(kache_fs::file_identity(&pinned).unwrap(), identity);
    }

    #[cfg(unix)]
    #[test]
    fn pinned_kache_detaches_legacy_hardlinks() {
        let dir = tempfile::tempdir().unwrap();
        let executable = dir.path().join("kache");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho pinned\n");
        let profile = dir.path().join("target/debug");
        let pinned = pin_kache(&executable, &profile, None).unwrap();
        std::fs::remove_file(&pinned).unwrap();
        std::fs::hard_link(&executable, &pinned).unwrap();
        let original = kache_fs::file_identity(&executable).unwrap();
        assert_eq!(kache_fs::file_identity(&pinned).unwrap(), original);

        assert_eq!(pin_kache(&executable, &profile, None).unwrap(), pinned);
        assert_ne!(kache_fs::file_identity(&pinned).unwrap(), original);
        assert_eq!(kache_fs::file_identity(&executable).unwrap(), original);
        let output =
            crate::test_support::output_retrying_etxtbsy(&mut Command::new(&pinned)).unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"pinned\n");
    }

    #[test]
    fn a_refused_rename_requires_an_identical_regular_pin() {
        let dir = tempfile::tempdir().unwrap();
        let staged = dir.path().join("staged");
        let pin = dir.path().join("pin");
        let accept = || accept_existing_pin(&staged, &pin, std::io::Error::from_raw_os_error(42));
        let refused = || assert_eq!(accept().unwrap_err().raw_os_error(), Some(42));

        assert!(!independent_file(dir.path()));
        assert!(!independent_file(&pin));
        refused();
        std::fs::write(&pin, b"same").unwrap();
        refused();
        std::fs::write(&staged, b"diff").unwrap();
        refused();
        std::fs::write(&staged, b"same").unwrap();
        accept().unwrap();
        std::fs::remove_file(&pin).unwrap();
        std::fs::hard_link(&staged, &pin).unwrap();
        refused();
        #[cfg(unix)]
        {
            std::fs::remove_file(&pin).unwrap();
            std::os::unix::fs::symlink(&staged, &pin).unwrap();
            refused();
        }
    }

    #[test]
    fn pinned_kache_detaches_a_pin_shared_with_another_profile() {
        let dir = tempfile::tempdir().unwrap();
        let executable = dir.path().join("kache");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho pinned\n");
        let first_profile = dir.path().join("first/debug");
        let second_profile = dir.path().join("second/debug");
        let first = pin_kache(&executable, &first_profile, None).unwrap();
        let second = pin_kache(&executable, &second_profile, None).unwrap();
        std::fs::remove_file(&second).unwrap();
        std::fs::hard_link(&first, &second).unwrap();
        let shared = kache_fs::file_identity(&first).unwrap();
        let source = kache_fs::file_identity(&executable).unwrap();
        assert_ne!(shared, source);

        assert_eq!(pin_kache(&executable, &first_profile, None).unwrap(), first);
        let detached = kache_fs::file_identity(&first).unwrap();
        assert_ne!(detached, shared);
        assert_ne!(detached, source);
        assert_eq!(kache_fs::file_identity(&second).unwrap(), shared);
        assert_eq!(kache_fs::file_identity(&executable).unwrap(), source);
        assert_eq!(
            std::fs::read(&first).unwrap(),
            std::fs::read(&second).unwrap()
        );
        assert_eq!(pin_kache(&executable, &first_profile, None).unwrap(), first);
        assert_eq!(kache_fs::file_identity(&first).unwrap(), detached);
    }

    #[test]
    fn shared_engines_live_in_the_cache_dir() {
        assert_eq!(
            shared_engines(Path::new("/cache")),
            Path::new("/cache/build-script-engines")
        );
    }

    #[cfg(unix)]
    #[test]
    fn only_a_private_pin_or_a_link_to_its_engine_stays_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let engine = dir.path().join("engine");
        let private = dir.path().join("private");
        let linked = dir.path().join("linked");
        let aliased = dir.path().join("aliased");
        let alias = dir.path().join("alias");
        let symlink = dir.path().join("symlink");
        for path in [&engine, &private, &aliased] {
            kache_fs::testutil::write_executable(path, "#!/bin/sh\n");
        }
        std::fs::hard_link(&engine, &linked).unwrap();
        std::fs::hard_link(&aliased, &alias).unwrap();
        std::os::unix::fs::symlink(&private, &symlink).unwrap();
        let to_engine = dir.path().join("to-engine");
        std::os::unix::fs::symlink(&engine, &to_engine).unwrap();

        assert!(pin_in_place(&private, None));
        assert!(pin_in_place(&private, Some(&engine)));
        assert!(pin_in_place(&linked, Some(&engine)));
        assert!(!pin_in_place(&linked, None));
        assert!(!pin_in_place(&aliased, Some(&engine)));
        assert!(!pin_in_place(&aliased, Some(&dir.path().join("missing"))));
        assert!(!pin_in_place(&symlink, Some(&engine)));
        assert!(
            !pin_in_place(&to_engine, Some(&engine)),
            "a symlink to the engine"
        );
        assert!(!pin_in_place(&dir.path().join("absent"), Some(&engine)));
    }

    /// Without clones, a pin links the shared engine only when it is a
    /// regular file with the pin's bytes, and makes the engine only when told
    /// to; anything else is a private copy of the source.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_pin_links_only_an_engine_holding_its_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("kache");
        kache_fs::testutil::write_executable(&source, "#!/bin/sh\necho pinned\n");
        if kache_fs::try_reflink(&source, &dir.path().join("probe")).is_ok() {
            eprintln!("reflink available; pins are clones here");
            return;
        }
        let identity = |path: &Path| kache_fs::file_identity(path).unwrap();
        let stage = |name: &str, engine: &Path, make_engine: bool| {
            let staged = dir.path().join(name);
            stage_pin(&source, &staged, Some(engine), make_engine).unwrap();
            assert!(
                std::fs::symlink_metadata(&staged).unwrap().is_file(),
                "{name}"
            );
            assert_eq!(
                std::fs::read(&staged).unwrap(),
                b"#!/bin/sh\necho pinned\n",
                "{name}"
            );
            staged
        };

        let same = dir.path().join("same");
        kache_fs::testutil::write_executable(&same, "#!/bin/sh\necho pinned\n");
        assert_eq!(identity(&stage("linked", &same, false)), identity(&same));

        let other = dir.path().join("other");
        kache_fs::testutil::write_executable(&other, "#!/bin/sh\necho other\n");
        assert_ne!(
            identity(&stage("not-other", &other, true)),
            identity(&other)
        );
        assert_eq!(std::fs::read(&other).unwrap(), b"#!/bin/sh\necho other\n");

        let symlink = dir.path().join("symlink");
        std::os::unix::fs::symlink(&same, &symlink).unwrap();
        assert_ne!(
            identity(&stage("not-symlink", &symlink, true)),
            identity(&same)
        );

        let missing = dir.path().join("missing/kache");
        stage("not-made", &missing, false);
        assert!(!missing.exists(), "only the installer makes an engine");
        let made = stage("made", &missing, true);
        assert_eq!(identity(&made), identity(&missing));
        assert_ne!(identity(&made), identity(&source));
    }

    /// Without clones, every profile links one read-only engine for the
    /// running kache instead of holding its own copy, and making that engine
    /// removes the engines no pin links any more.
    #[cfg(target_os = "linux")]
    #[test]
    fn pins_without_clones_share_one_engine_and_retire_unlinked_ones() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let executable = dir.path().join("kache");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho pinned\n");
        if kache_fs::try_reflink(&executable, &dir.path().join("probe")).is_ok() {
            eprintln!("reflink available; pins are clones here");
            return;
        }
        let engines = dir.path().join("engines");
        let write = |path: &Path| {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            kache_fs::testutil::write_executable(path, "#!/bin/sh\necho old\n");
        };
        let unlinked = engines.join("unlinked/kache");
        let still_linked = engines.join("linked/kache");
        let outside = dir.path().join("outside/kache");
        write(&unlinked);
        write(&still_linked);
        write(&outside);
        std::fs::hard_link(&still_linked, dir.path().join("old-pin")).unwrap();
        std::os::unix::fs::symlink(outside.parent().unwrap(), engines.join("symlink")).unwrap();

        let first = pin_kache(&executable, &dir.path().join("a/debug"), Some(&engines)).unwrap();
        let second = pin_kache(&executable, &dir.path().join("b/debug"), Some(&engines)).unwrap();

        let identity = kache_fs::file_identity(&first).unwrap();
        assert_eq!(kache_fs::file_identity(&second).unwrap(), identity);
        let engine = engines
            .join(first.parent().unwrap().file_name().unwrap())
            .join("kache");
        assert_eq!(kache_fs::file_identity(&engine).unwrap(), identity);
        assert_ne!(kache_fs::file_identity(&executable).unwrap(), identity);
        assert_eq!(
            std::fs::metadata(&first).unwrap().permissions().mode() & 0o777,
            0o555
        );
        let output =
            crate::test_support::output_retrying_etxtbsy(&mut Command::new(&second)).unwrap();
        assert_eq!(output.stdout, b"pinned\n");
        assert_eq!(
            pin_kache(&executable, &dir.path().join("a/debug"), Some(&engines)).unwrap(),
            first
        );
        assert_eq!(kache_fs::file_identity(&first).unwrap(), identity);

        assert!(!unlinked.exists(), "an engine no pin links is removed");
        assert!(!unlinked.parent().unwrap().exists());
        assert!(still_linked.is_file(), "a linked engine is kept");
        assert!(
            outside.is_file(),
            "a link out of the engines is not followed"
        );
    }

    #[cfg(unix)]
    #[test]
    fn pinned_kache_replaces_live_and_dangling_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let executable = dir.path().join("kache");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho pinned\n");
        let profile = dir.path().join("target/debug");
        let pinned = pin_kache(&executable, &profile, None).unwrap();
        for target in [&dir.path().join("missing"), &executable] {
            std::fs::remove_file(&pinned).unwrap();
            std::os::unix::fs::symlink(target, &pinned).unwrap();
            assert_eq!(pin_kache(&executable, &profile, None).unwrap(), pinned);
            assert!(std::fs::symlink_metadata(&pinned).unwrap().is_file());
            let output =
                crate::test_support::output_retrying_etxtbsy(&mut Command::new(&pinned)).unwrap();
            assert!(output.status.success());
            assert_eq!(output.stdout, b"pinned\n");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pinned_kache_copies_an_executable_from_another_filesystem() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let Ok(source) = tempfile::tempdir_in("/dev/shm") else {
            return;
        };
        let target = tempfile::tempdir().unwrap();
        if std::fs::metadata(source.path()).unwrap().dev()
            == std::fs::metadata(target.path()).unwrap().dev()
        {
            return;
        }
        let executable = source.path().join("kache");
        std::fs::write(&executable, "#!/bin/sh\necho pinned\n").unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let pinned = pin_kache(&executable, &target.path().join("debug"), None).unwrap();
        let metadata = std::fs::symlink_metadata(&pinned).unwrap();
        assert!(metadata.is_file());
        assert_eq!(metadata.permissions().mode() & 0o777, 0o755);
        let output =
            crate::test_support::output_retrying_etxtbsy(&mut Command::new(&pinned)).unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"pinned\n");
    }

    #[test]
    fn launcher_policy_requires_executable_caching_only_on_windows() {
        assert!(launcher_allowed(true, false, false));
        assert!(launcher_allowed(true, false, true));
        assert!(!launcher_allowed(false, true, false));
        assert!(launcher_allowed(false, true, true));
        assert!(!launcher_allowed(false, false, true));
    }

    #[test]
    fn launcher_install_respects_the_run_switch_and_platform_policy() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        let executable = unit.join(if cfg!(windows) {
            "build_script_build-1.exe"
        } else {
            "build_script_build-1"
        });
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho real\n");
        let args = RustcArgs::parse(
            &[
                "rustc",
                "--crate-name",
                "build_script_build",
                "--crate-type",
                "bin",
                "build.rs",
                "--out-dir",
                unit.to_str().unwrap(),
                "-C",
                "extra-filename=-1",
            ]
            .map(String::from),
        )
        .unwrap();
        // SAFETY: the process-state lock serialises environment edits.
        unsafe { std::env::set_var(ENABLE_ENV, "0") };
        install_shim(&args, true, &dir.path().join("cache"));
        unsafe { std::env::remove_var(ENABLE_ENV) };
        assert_eq!(
            std::fs::read_to_string(&executable).unwrap(),
            "#!/bin/sh\necho real\n",
            "the binary is left alone"
        );
        assert!(!with_suffix(&executable, REAL_SUFFIX).exists());
        install_shim(&args, false, &dir.path().join("cache"));
        assert_eq!(with_suffix(&executable, REAL_SUFFIX).exists(), cfg!(unix));
        install_shim(&args, true, &dir.path().join("cache"));
        assert!(
            with_suffix(&executable, REAL_SUFFIX).is_file(),
            "the same invocation installs once the switch is back on"
        );
    }

    /// The prediction row is addressed by the script binary: two scripts
    /// never share declarations, and the same binary always finds its own.
    #[test]
    fn a_run_identity_names_the_binary() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let run = |binary_hash: &str| Run {
            store: Store::open(&config).unwrap(),
            config: config.clone(),
            binary_hash: binary_hash.to_string(),
            environment: environment(&dir.path().join("out"), &dir.path().join("pkg")),
            start: std::time::Instant::now(),
        };
        let a = run("aaaa");
        let identity = a.identity();
        assert!(identity.starts_with(PREDICTION_PREFIX), "{identity}");
        assert!(identity.len() > PREDICTION_PREFIX.len() + 32);
        assert_eq!(identity, a.identity(), "stable across calls");
        assert_ne!(identity, run("bbbb").identity());
        // The unsettled marker is its own row, per binary.
        assert_eq!(
            a.unsettled_identity(),
            format!("{UNSETTLED_PREFIX}{identity}")
        );
        assert!(a.reruns_settle(), "no marker yet");
        a.mark_unsettled();
        assert!(!a.reruns_settle());
        assert!(run("bbbb").reruns_settle());
        assert!(
            a.prediction().unwrap().is_none(),
            "the marker is no prediction"
        );
    }

    #[test]
    fn legacy_rerun_predictions_are_rejected_before_reuse() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "padded-declarations".to_string(),
            environment: environment(&dir.path().join("out"), &dir.path().join("pkg")),
            start: std::time::Instant::now(),
        };
        // Version 1 could omit whitespace-padded Cargo declarations.
        let legacy = Prediction {
            version: 1,
            inputs: vec!["${KACHE_MANIFEST_DIR}".to_string()],
            env: Vec::new(),
            external_link_inputs: Vec::new(),
            default_package: true,
            portable_out_dir: true,
            embedded_roots: None,
            rewrites_text: false,
            leftover_roots: Vec::new(),
        };
        run.store
            .file_hash_cache()
            .put_input_prediction(
                &run.identity(),
                1,
                Some(CRATE_NAME),
                &serde_json::to_string(&legacy).unwrap(),
            )
            .unwrap();
        assert!(
            run.prediction().unwrap().is_none(),
            "legacy predictions may have omitted a declared environment input"
        );

        let current = recorded_prediction(
            Vec::new(),
            vec!["APP_MODE".to_string()],
            false,
            Vec::new(),
            false,
        );
        run.record_prediction(&current).unwrap();
        assert_eq!(run.prediction().unwrap(), Some(current));
    }

    /// Each distinct declaration set is looked up once, the local one first.
    #[test]
    fn declaration_sets_try_the_readonly_store_s_set_only_when_it_differs() {
        let set = |input: &str| prediction_with(Some(vec![input.to_string()]), false);
        assert!(declaration_sets(None, None).is_empty());
        assert_eq!(declaration_sets(Some(set("a")), None), [set("a")]);
        assert_eq!(declaration_sets(None, Some(set("b"))), [set("b")]);
        assert_eq!(
            declaration_sets(Some(set("a")), Some(set("a"))),
            [set("a")],
            "the same set is looked up once"
        );
        assert_eq!(
            declaration_sets(Some(set("a")), Some(set("b"))),
            [set("a"), set("b")]
        );
    }

    /// A stored prediction that cannot be decoded is no prediction, so the
    /// run still looks the other store up instead of bypassing the cache.
    #[test]
    fn an_unreadable_prediction_reads_as_none() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "unreadable-declarations".to_string(),
            environment: environment(&dir.path().join("out"), &dir.path().join("pkg")),
            start: std::time::Instant::now(),
        };
        run.store
            .file_hash_cache()
            .put_input_prediction(
                &run.identity(),
                PREDICTION_SCHEMA,
                Some(CRATE_NAME),
                "{broken JSON",
            )
            .unwrap();
        assert!(run.prediction().is_err());
        assert_eq!(readable_prediction(&run, &run.store), None);

        let current =
            recorded_prediction(Vec::new(), vec!["MODE".into()], false, Vec::new(), false);
        run.record_prediction(&current).unwrap();
        assert_eq!(readable_prediction(&run, &run.store), Some(current));
    }

    /// A dependency path captured before execution keys its current contents,
    /// including the transition from an absent file to a present one.
    #[test]
    fn captured_dependency_paths_are_keyed_by_content_and_presence() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let absolute = dir.path().join("include.h");
        let mut environment = environment(&dir.path().join("out"), &dir.path().join("pkg"));
        environment.dependency_roots = outside::dependency_roots([
            ("DEP_KT_INCLUDE".into(), absolute.clone().into_os_string()),
            ("DEP_RELATIVE".into(), "relative.h".into()),
        ]);
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment,
            start: std::time::Instant::now(),
        };
        let prediction = prediction_with(Some(Vec::new()), true);
        let keys = || {
            [
                run.action_key_with(&prediction, None, &ToolSnapshot::new())
                    .unwrap(),
                hermetic::key(&run, &prediction, Path::new("debug/build/x-1/out")).unwrap(),
            ]
        };
        let absent = keys();
        std::fs::write(&absolute, "one").unwrap();
        let before = keys();
        for (absent, before) in absent.iter().zip(&before) {
            assert_ne!(absent, before, "an absent dependency path becomes present");
        }
        std::fs::write(&absolute, "two").unwrap();
        let after = keys();
        for (before, after) in before.iter().zip(&after) {
            assert_ne!(
                before, after,
                "the file behind an absolute DEP_ path is keyed"
            );
        }
        std::fs::write(dir.path().join("relative.h"), "unrelated").unwrap();
        assert_eq!(after, keys());
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_dependency_values_are_distinct_in_both_action_keys() {
        use std::os::unix::ffi::OsStringExt;

        let _lock = crate::test_support::process_state_test_lock();
        let directory = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(directory.path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "script".into(),
            environment: environment(
                &directory.path().join("out"),
                &directory.path().join("package"),
            ),
            start: std::time::Instant::now(),
        };
        let prediction = prediction_with(Some(Vec::new()), true);
        let saved = std::env::var_os("DEP_KT_BINARY_METADATA");
        let keys = [0xfe, 0xff].map(|byte| {
            let mut value = b"metadata-".to_vec();
            value.push(byte);
            // SAFETY: the process-state lock serialises environment edits.
            unsafe {
                std::env::set_var(
                    "DEP_KT_BINARY_METADATA",
                    std::ffi::OsString::from_vec(value),
                );
            }
            [
                run.action_key_with(&prediction, None, &ToolSnapshot::new())
                    .unwrap(),
                hermetic::key(&run, &prediction, Path::new("debug/build/x-1/out")).unwrap(),
            ]
        });
        unsafe {
            match saved {
                Some(value) => std::env::set_var("DEP_KT_BINARY_METADATA", value),
                None => std::env::remove_var("DEP_KT_BINARY_METADATA"),
            }
        }
        for (a, b) in keys[0].iter().zip(&keys[1]) {
            assert_ne!(
                a, b,
                "non-UTF-8 dependency metadata is an environment input"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn dependency_aliases_share_one_digest_and_budget_but_retargeting_changes_it() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(directory.path().join("cache"));
        let store = Store::open(&config).unwrap();
        let mut env = checkout_environment(
            &directory.path().join("target"),
            &directory.path().join("cargo"),
        );
        let provider = directory.path().join("target/debug/build/z-1/out");
        std::fs::create_dir_all(&provider).unwrap();
        std::fs::write(provider.join("header.h"), "header").unwrap();
        let alias = directory.path().join("alias");
        symlink(&provider, &alias).unwrap();
        env.dependency_roots =
            outside::dependency_roots([("DEP_Z_ROOT".into(), alias.clone().into_os_string())]);
        assert_eq!(
            env.dependency_roots.len(),
            2,
            "keep aliases for ownership checks"
        );
        let digest = |env: &Environment, normalize, mut budget| {
            let mut hasher = blake3::Hasher::new();
            fold_dependency_inputs(
                &mut hasher,
                env,
                &store.file_hasher(),
                &mut budget,
                normalize,
            )?;
            Ok::<_, anyhow::Error>((hasher.finalize(), budget))
        };
        let mut canonical = env.clone();
        canonical.dependency_roots = vec![provider.canonicalize().unwrap()];
        for normalize in [true, false] {
            let (with_alias, remaining) = digest(&env, normalize, 2).unwrap();
            assert_eq!(remaining, 0, "one directory and one file");
            assert_ne!(
                with_alias,
                digest(&canonical, normalize, 2).unwrap().0,
                "a dependency symlink's own text is an input"
            );
            let bridge = directory.path().join(format!("bridge-{normalize}"));
            symlink(&provider, &bridge).unwrap();
            std::fs::remove_file(&alias).unwrap();
            symlink(&bridge, &alias).unwrap();
            assert_ne!(
                with_alias,
                digest(&env, normalize, 2).unwrap().0,
                "another link chain to the same bytes can change readlink outputs"
            );
            std::fs::remove_file(&alias).unwrap();
            symlink(&provider, &alias).unwrap();
            assert!(
                digest(&env, normalize, 1).is_err(),
                "the input still uses its budget"
            );
            let other = directory.path().join(format!("other-{normalize}"));
            std::fs::create_dir(&other).unwrap();
            std::fs::write(other.join("header.h"), "header").unwrap();
            let mut moved = env.clone();
            moved.dependency_roots = vec![other.clone()];
            assert_ne!(
                with_alias,
                digest(&moved, normalize, 2).unwrap().0,
                "equal bytes at a different input root can change realpath outputs"
            );
            std::fs::remove_file(&alias).unwrap();
            symlink(&other, &alias).unwrap();
            assert_ne!(with_alias, digest(&env, normalize, 4).unwrap().0);
            std::fs::remove_file(&alias).unwrap();
            symlink(&provider, &alias).unwrap();
        }
        assert_ne!(
            digest(&env, true, 2).unwrap().0,
            digest(&env, false, 2).unwrap().0,
            "hermetic runs retain the input root they see"
        );
    }

    /// A run's roots in one target directory: `<target>/debug/build/x/out`,
    /// a registry package under `cargo_home`.
    fn checkout_environment(target: &Path, cargo_home: &Path) -> Environment {
        package_environment(target, cargo_home, &cargo_home.join("registry/src/x-1.0.0"))
    }

    /// [`checkout_environment`] for the package at `manifest_dir`.
    fn package_environment(target: &Path, cargo_home: &Path, manifest_dir: &Path) -> Environment {
        environment_with_unit(target, cargo_home, manifest_dir, "x-1")
    }

    /// [`checkout_environment`] for the build unit `unit` of package `x`.
    fn unit_environment(target: &Path, cargo_home: &Path, unit: &str) -> Environment {
        environment_with_unit(
            target,
            cargo_home,
            &cargo_home.join("registry/src/x-1.0.0"),
            unit,
        )
    }

    fn environment_with_unit(
        target: &Path,
        cargo_home: &Path,
        manifest_dir: &Path,
        unit: &str,
    ) -> Environment {
        let out_dir = target.join("debug/build").join(unit).join("out");
        let manifest_dir = manifest_dir.to_path_buf();
        std::fs::create_dir_all(&out_dir).unwrap();
        // Cargo creates source roots before the run captures their aliases.
        std::fs::create_dir_all(&manifest_dir).unwrap();
        let mut mappings = vec![
            (out_dir.clone(), "${KACHE_OUT_DIR}"),
            (manifest_dir.clone(), "${KACHE_MANIFEST_DIR}"),
            (target.to_path_buf(), "${KACHE_TARGET_DIR}"),
            (cargo_home.to_path_buf(), "${KACHE_CARGO_HOME}"),
        ];
        mappings.sort_by_key(|(root, _)| std::cmp::Reverse(root.as_os_str().len()));
        let spellings = mappings.clone();
        let aliases: Vec<_> = mappings
            .iter()
            .filter_map(|(root, placeholder)| {
                let canonical = root.canonicalize().ok()?;
                (canonical != *root).then_some((canonical, *placeholder))
            })
            .collect();
        mappings.extend(aliases);
        mappings.sort_by_key(|(root, _)| std::cmp::Reverse(root.as_os_str().len()));
        Environment {
            out_dir,
            manifest_dir,
            spellings,
            mappings,
            base_dirs: Vec::new(),
            dependency_roots: Vec::new(),
            target: None,
            ownership_roots: Vec::new(),
        }
    }

    fn prediction_with(embedded_roots: Option<Vec<String>>, portable_out_dir: bool) -> Prediction {
        Prediction {
            version: PREDICTION_SCHEMA,
            inputs: Vec::new(),
            env: Vec::new(),
            external_link_inputs: Vec::new(),
            default_package: false,
            portable_out_dir,
            embedded_roots,
            rewrites_text: false,
            leftover_roots: Vec::new(),
        }
    }

    #[test]
    fn unmapped_absolute_inputs_bind_to_the_package_but_not_the_target_dir() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let run_in = |package: &str, target: &str| {
            let package = dir.as_path().join(package);
            std::fs::create_dir_all(&package).unwrap();
            std::fs::write(package.join("input.h"), "same input").unwrap();
            filetime::set_file_mtime(
                package.join("input.h"),
                filetime::FileTime::from_unix_time(1_700_000_000, 0),
            )
            .unwrap();
            Run {
                store: Store::open(&config).unwrap(),
                config: config.clone(),
                binary_hash: "aaaa".to_string(),
                environment: environment(&dir.as_path().join(target), &package),
                start: std::time::Instant::now(),
            }
        };
        let a = run_in("a", "t1");
        let a_other_target = run_in("a", "t2");
        let b = run_in("b", "t3");
        let mut prediction = prediction_with(Some(Vec::new()), true);
        // A declaration stored verbatim in an old prediction. Its path and
        // contents still name A even when B reads that prediction.
        prediction.inputs = vec![
            a.environment
                .manifest_dir
                .join("input.h")
                .to_str()
                .unwrap()
                .to_string(),
        ];
        let key = a.action_key(&prediction).unwrap();
        assert_eq!(key, a_other_target.action_key(&prediction).unwrap());
        assert_ne!(key, b.action_key(&prediction).unwrap());

        // Mapped declarations follow the current package and retain sharing.
        prediction.inputs = vec!["${KACHE_MANIFEST_DIR}/input.h".to_string()];
        let key = a.action_key(&prediction).unwrap();
        assert_eq!(key, b.action_key(&prediction).unwrap());
        std::fs::write(b.environment.manifest_dir.join("input.h"), "changed input").unwrap();
        assert_ne!(key, b.action_key(&prediction).unwrap());
    }

    /// Two worktrees of one package whose script declares its checkout's own
    /// Git directory: each keeps its own prediction, so neither replaces the
    /// other's and both hit on their next build.
    #[test]
    fn checkouts_keep_their_own_prediction_when_it_names_them() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let run_in = |package: &str| {
            let package = dir.as_path().join(package);
            std::fs::create_dir_all(&package).unwrap();
            Run {
                store: Store::open(&config).unwrap(),
                config: config.clone(),
                binary_hash: "aaaa".to_string(),
                environment: environment(&dir.as_path().join(format!("{package:?}-out")), &package),
                start: std::time::Instant::now(),
            }
        };
        let a = run_in("a");
        let b = run_in("b");
        let declaring = |run: &Run| {
            let mut prediction = prediction_with(Some(Vec::new()), true);
            prediction.inputs = vec![
                run.environment
                    .manifest_dir
                    .join("gitdir/HEAD")
                    .to_str()
                    .unwrap()
                    .to_string(),
            ];
            prediction
        };
        a.record_prediction(&declaring(&a)).unwrap();
        b.record_prediction(&declaring(&b)).unwrap();
        assert_eq!(a.prediction().unwrap(), Some(declaring(&a)));
        assert_eq!(b.prediction().unwrap(), Some(declaring(&b)));

        // A portable prediction is shared, so a new checkout starts with it.
        let mut portable = prediction_with(Some(Vec::new()), true);
        portable.inputs = vec!["${KACHE_MANIFEST_DIR}/build.rs".to_string()];
        assert!(!portable.names_its_checkout());
        assert!(declaring(&a).names_its_checkout());
        a.record_prediction(&portable).unwrap();
        assert_eq!(run_in("c").prediction().unwrap(), Some(portable.clone()));
        assert_eq!(a.prediction().unwrap(), Some(portable), "its own goes");
        assert_eq!(b.prediction().unwrap(), Some(declaring(&b)));
    }

    /// A script that watches `.git/HEAD` and embeds the commit. The ref file
    /// holding the commit is not declared, and a commit leaves HEAD as it was.
    #[test]
    fn a_new_commit_on_the_same_branch_changes_a_git_input_key() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let package = dir.as_path().join("pkg");
        std::fs::create_dir_all(package.join(".git/refs/heads")).unwrap();
        std::fs::write(package.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::write(package.join(".git/refs/heads/main"), "1111\n").unwrap();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment: environment(&dir.as_path().join("out"), &package),
            start: std::time::Instant::now(),
        };
        let mut prediction = prediction_with(Some(Vec::new()), true);
        prediction.inputs = vec!["${KACHE_MANIFEST_DIR}/.git/HEAD".to_string()];
        let key = run.action_key(&prediction).unwrap();
        std::fs::write(package.join(".git/refs/heads/main"), "2222\n").unwrap();
        let committed = run.action_key(&prediction).unwrap();
        assert_ne!(key, committed);

        // `git init --separate-git-dir`: HEAD keeps its bytes and time, but
        // the script reading `.git/HEAD` now gets "not a directory".
        let separate = dir.as_path().join("separate.git");
        std::fs::rename(package.join(".git"), &separate).unwrap();
        std::fs::write(
            package.join(".git"),
            format!("gitdir: {}\n", separate.display()),
        )
        .unwrap();
        assert_ne!(committed, run.action_key(&prediction).unwrap());
    }

    /// In a linked worktree `.git` is a file naming the worktree's Git
    /// directory. Cargo sees `.git/HEAD` as missing and reruns the script on
    /// every build; kache records the run and keys it on the commit there.
    #[test]
    fn a_linked_worktree_records_a_git_input_keyed_on_its_commit() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let common = dir.as_path().join("main/.git");
        let own = common.join("worktrees/wt");
        std::fs::create_dir_all(common.join("refs/heads")).unwrap();
        std::fs::create_dir_all(&own).unwrap();
        std::fs::write(common.join("refs/heads/topic"), "1111\n").unwrap();
        std::fs::write(own.join("HEAD"), "ref: refs/heads/topic\n").unwrap();
        std::fs::write(own.join("commondir"), "../..\n").unwrap();
        let package = dir.as_path().join("wt");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(package.join(".git"), format!("gitdir: {}\n", own.display())).unwrap();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment: environment(&dir.as_path().join("out"), &package),
            start: std::time::Instant::now(),
        };
        std::fs::create_dir_all(&run.environment.out_dir).unwrap();
        let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        run.record(b"cargo:rerun-if-changed=.git/HEAD\n", b"", 5, after)
            .unwrap();
        let prediction = run.prediction().unwrap().unwrap();
        let key = run.action_key(&prediction).unwrap();
        assert!(run.store.get(&key).unwrap().is_some());
        std::fs::write(common.join("refs/heads/topic"), "2222\n").unwrap();
        assert_ne!(key, run.action_key(&prediction).unwrap());
    }

    /// A run is recorded only while its output fits the configured limit.
    #[test]
    fn a_run_is_recorded_only_within_the_configured_output_limit() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let package = dir.as_path().join("pkg");
        std::fs::create_dir_all(&package).unwrap();
        let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        for (limit, recorded) in [(15, false), (16, true)] {
            let mut config =
                crate::test_support::test_config(dir.as_path().join(format!("cache-{limit}")));
            config.build_script_out_dir_max_size = limit;
            let run = Run {
                store: Store::open(&config).unwrap(),
                config,
                binary_hash: "aaaa".to_string(),
                environment: environment(&dir.as_path().join(format!("out-{limit}")), &package),
                start: std::time::Instant::now(),
            };
            std::fs::create_dir_all(&run.environment.out_dir).unwrap();
            std::fs::write(run.environment.out_dir.join("generated.rs"), [b'x'; 16]).unwrap();
            let result = run.record(b"", b"", 5, after);
            assert_eq!(result.is_ok(), recorded, "{limit}: {result:?}");
            if !recorded {
                assert!(format!("{:#}", result.unwrap_err()).contains("too large to record"));
            }
        }
    }

    /// Cargo reruns a path package's script on every build while a path it
    /// watches cannot be read, so such a run is neither recorded nor
    /// replayed. A watched file that exists records as before.
    #[test]
    fn a_path_package_watching_a_missing_path_is_never_replayed() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let package = dir.as_path().join("pkg");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(package.join("file"), "x").unwrap();
        // `git` and `registry` are exempt only below the Cargo home.
        #[cfg(unix)]
        std::os::unix::fs::symlink(package.join("gone"), package.join("dangling")).unwrap();
        let watched = ["absent", "file/below", "git/absent", "registry/absent"]
            .into_iter()
            .chain(cfg!(unix).then_some("dangling"));
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment: environment(&dir.as_path().join("out"), &package),
            start: std::time::Instant::now(),
        };
        std::fs::create_dir_all(&run.environment.out_dir).unwrap();
        let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        for path in watched {
            let stdout = format!("cargo:rerun-if-changed={path}\n");
            let error = run.record(stdout.as_bytes(), b"", 5, after).unwrap_err();
            // Reading a path through a file already fails before the key.
            assert!(
                path == "file/below"
                    || error.is::<inputs::RerunsEveryBuild>()
                        && format!("{error:#}").contains("reruns this script on every build"),
                "{path}: {error:#}"
            );
            assert!(run.prediction().unwrap().is_none(), "{path}");
            // Nor does a run an earlier kache recorded.
            let (inputs, env, default_package) =
                parse_declarations(&stdout, &run.environment).unwrap();
            let prediction = recorded_prediction(inputs, env, default_package, Vec::new(), false);
            let error = run.action_key(&prediction).unwrap_err();
            assert!(error.is::<inputs::RerunsEveryBuild>(), "{path}: {error:#}");
        }
        run.record(b"cargo:rerun-if-changed=file\n", b"", 5, after)
            .unwrap();
        let prediction = run.prediction().unwrap().unwrap();
        assert!(
            run.store
                .get(&run.action_key(&prediction).unwrap())
                .unwrap()
                .is_some()
        );
    }

    /// Cargo never checks a watched path below its home's `git` or
    /// `registry` directory, whichever package watches it, so a missing one
    /// there is keyed as missing. Elsewhere it reruns the script every build.
    #[test]
    fn only_missing_paths_below_cargo_home_sources_are_recorded() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let cargo_home = dir.as_path().join("cargo");
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment: checkout_environment(&dir.as_path().join("target"), &cargo_home),
            start: std::time::Instant::now(),
        };
        let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        for (watched, recorded) in [
            (PathBuf::from("absent"), true),
            (cargo_home.join("git/checkouts/y/absent"), true),
            (cargo_home.join("config-absent"), false),
            (dir.as_path().join("elsewhere/absent"), false),
        ] {
            let stdout = format!("cargo:rerun-if-changed={}\n", watched.display());
            let result = run.record(stdout.as_bytes(), b"", 5, after);
            assert_eq!(
                result.is_ok(),
                recorded,
                "{}: {result:?}",
                watched.display()
            );
        }
        let prediction = run.prediction().unwrap().unwrap();
        let key = run.action_key(&prediction).unwrap();
        assert!(run.store.get(&key).unwrap().is_some());
        std::fs::create_dir_all(cargo_home.join("git/checkouts/y")).unwrap();
        std::fs::write(cargo_home.join("git/checkouts/y/absent"), "now").unwrap();
        assert_ne!(key, run.action_key(&prediction).unwrap());
    }

    #[test]
    fn only_a_rerun_every_build_key_is_a_miss() {
        let rerun = inputs::RerunsEveryBuild(PathBuf::from("x"));
        assert_eq!(unless_rerun_every_build(Err(rerun.into())).unwrap(), None);
        assert_eq!(
            unless_rerun_every_build(Ok("k".to_string())).unwrap(),
            Some("k".to_string())
        );
        assert!(unless_rerun_every_build(Err(anyhow::anyhow!("other"))).is_err());
    }

    /// A result whose objects name registry sources restores in another
    /// target directory that shares the Cargo home, and only there. One that
    /// names its `OUT_DIR`, or was recorded before the roots were, stays put.
    #[test]
    fn a_result_is_bound_to_the_roots_its_outputs_spell() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let run = |target: &str, cargo_home: &str| Run {
            store: Store::open(&config).unwrap(),
            config: config.clone(),
            binary_hash: "aaaa".to_string(),
            environment: checkout_environment(
                &dir.path().join(target),
                &dir.path().join(cargo_home),
            ),
            start: std::time::Instant::now(),
        };
        let key = |run: &Run, prediction: &Prediction| run.action_key(prediction).unwrap();
        let (a, b, elsewhere) = (
            run("a/target", "cargo"),
            run("b/target", "cargo"),
            run("b/target", "other-cargo"),
        );

        let cargo_home = prediction_with(Some(vec!["${KACHE_CARGO_HOME}".into()]), false);
        assert_eq!(key(&a, &cargo_home), key(&b, &cargo_home));
        assert_ne!(key(&b, &cargo_home), key(&elsewhere, &cargo_home));

        let out_dir = prediction_with(Some(vec!["${KACHE_OUT_DIR}".into()]), false);
        assert_ne!(key(&a, &out_dir), key(&b, &out_dir));

        let recorded_before = prediction_with(None, false);
        assert_ne!(key(&a, &recorded_before), key(&b, &recorded_before));

        // Nothing spelled: the key an older kache computes for the same run.
        assert_eq!(
            key(&a, &prediction_with(Some(Vec::new()), true)),
            key(&a, &prediction_with(None, true))
        );
        let mut rewritten = prediction_with(Some(Vec::new()), false);
        rewritten.rewrites_text = true;
        assert_ne!(
            key(&a, &rewritten),
            key(&a, &prediction_with(None, true)),
            "a result older kache would restore verbatim is out of its reach"
        );
    }

    #[test]
    fn hermetic_fallback_separates_regular_entries_even_without_visible_paths() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let key = |hermetic, target: &str, package: &str| {
            let mut run = Run {
                store: Store::open(&config).unwrap(),
                config: config.clone(),
                binary_hash: "aaaa".to_string(),
                environment: package_environment(
                    &dir.path().join(target),
                    &dir.path().join("cargo"),
                    &dir.path().join(package),
                ),
                start: std::time::Instant::now(),
            };
            run.config.build_script_hermetic = hermetic;
            run.action_key(&prediction_with(Some(Vec::new()), true))
                .unwrap()
        };
        let regular = key(false, "target-a", "pkg");
        assert_eq!(regular, key(false, "target-b", "pkg"));
        let fallback = key(true, "target-a", "pkg");
        assert_ne!(fallback, regular);
        assert_ne!(fallback, key(true, "target-b", "pkg"));
        assert_ne!(fallback, key(true, "target-a", "other"));
    }

    /// A hermetic key sees values as the script does: two target directories
    /// agree except where a value the script reads spells its own target
    /// directory, which the regular key maps away. `OUT_DIR` itself is left
    /// out, and where it sits below the target directory is in.
    #[test]
    fn a_hermetic_key_leaves_out_only_the_out_dir() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let run = |target: &str, cargo_home: &str| Run {
            store: Store::open(&config).unwrap(),
            config: config.clone(),
            binary_hash: "aaaa".to_string(),
            environment: checkout_environment(
                &dir.path().join(target),
                &dir.path().join(cargo_home),
            ),
            start: std::time::Instant::now(),
        };
        let prediction = prediction_with(Some(Vec::new()), true);
        let below = Path::new("debug/build/x-1/out");
        let saved = std::env::var_os("CARGO_MANIFEST_DIR");
        let key = |run: &Run, below: &Path| {
            // SAFETY: the process-state lock serialises environment edits.
            unsafe { std::env::set_var("CARGO_MANIFEST_DIR", &run.environment.manifest_dir) };
            hermetic::key(run, &prediction, below).unwrap()
        };
        let (a, b, elsewhere) = (
            run("a/target", "cargo"),
            run("b/target", "cargo"),
            run("b/target", "other-cargo"),
        );
        assert_eq!(key(&a, below), key(&b, below), "OUT_DIR is not keyed");
        assert_ne!(key(&a, below), key(&a, Path::new("release/build/x-1/out")));
        assert_ne!(
            key(&b, below),
            key(&elsewhere, below),
            "the manifest directory is keyed as the script sees it"
        );

        let spelled = |run: &Run, target: &str| {
            let value = dir.path().join(target).join("debug/build/y-1/out");
            // SAFETY: the process-state lock serialises environment edits.
            unsafe { std::env::set_var("DEP_Y_ROOT", &value) };
            let keys = (key(run, below), run.action_key(&prediction).unwrap());
            unsafe { std::env::remove_var("DEP_Y_ROOT") };
            keys
        };
        let (hermetic_a, regular_a) = spelled(&a, "a/target");
        let (hermetic_b, regular_b) = spelled(&b, "b/target");

        // What the script declared: an env var's value, an input's content,
        // and what sits behind a `DEP_*` path.
        let input = dir.path().join("input.txt");
        std::fs::write(&input, b"one").unwrap();
        let input_mtime =
            filetime::FileTime::from_last_modification_time(&std::fs::metadata(&input).unwrap());
        let mut declared = prediction.clone();
        declared.env = vec!["KACHE_TEST_HERMETIC_VAR".into()];
        declared.inputs = vec![input.to_string_lossy().into_owned()];
        let declared_key = || {
            unsafe { std::env::set_var("CARGO_MANIFEST_DIR", &a.environment.manifest_dir) };
            hermetic::key(&a, &declared, below).unwrap()
        };
        unsafe { std::env::set_var("KACHE_TEST_HERMETIC_VAR", "x") };
        let base = declared_key();
        unsafe { std::env::set_var("KACHE_TEST_HERMETIC_VAR", "y") };
        assert_ne!(declared_key(), base, "a declared variable's value");
        unsafe { std::env::set_var("KACHE_TEST_HERMETIC_VAR", "x") };
        std::fs::write(&input, b"two").unwrap();
        assert_ne!(declared_key(), base, "a declared input's content");
        std::fs::write(&input, b"one").unwrap();
        filetime::set_file_mtime(&input, input_mtime).unwrap();
        assert_eq!(declared_key(), base);
        let dep = dir.path().join("dep-out");
        std::fs::create_dir(&dep).unwrap();
        std::fs::write(dep.join("z.h"), b"1").unwrap();
        unsafe { std::env::set_var("DEP_Y_ROOT", &dep) };
        let mut dependent = run("a/target", "cargo");
        dependent.environment.dependency_roots =
            outside::dependency_roots([("DEP_Y_ROOT".into(), dep.clone().into_os_string())]);
        let with_dep = hermetic::key(&dependent, &declared, below).unwrap();
        std::fs::write(dep.join("z.h"), b"2").unwrap();
        assert_ne!(
            hermetic::key(&dependent, &declared, below).unwrap(),
            with_dep,
            "what a captured DEP_ path holds"
        );
        unsafe {
            std::env::remove_var("DEP_Y_ROOT");
            std::env::remove_var("KACHE_TEST_HERMETIC_VAR");
        }

        match saved {
            Some(value) => unsafe { std::env::set_var("CARGO_MANIFEST_DIR", value) },
            None => unsafe { std::env::remove_var("CARGO_MANIFEST_DIR") },
        }
        assert_eq!(regular_a, regular_b, "the regular key maps the target away");
        assert_ne!(hermetic_a, hermetic_b, "the script reads each spelling");
    }

    /// Only the registry sources and Git checkouts of the Cargo home count,
    /// in either spelling of the home, and the same names below another root
    /// do not.
    #[test]
    fn cargo_source_caches_are_the_registry_sources_and_git_checkouts_of_the_cargo_home() {
        let dir = tempfile::tempdir().unwrap();
        let (target, cargo_home) = (dir.path().join("target"), dir.path().join("cargo"));
        let environment = checkout_environment(&target, &cargo_home);
        for path in [
            cargo_home.join("registry/src/index/x-1.0.0/c"),
            cargo_home.join("git/checkouts/x-1/0123abc/c"),
            cargo_home.join("registry/index/index/x"),
            cargo_home.join("registry/cache/index/x.crate"),
            cargo_home.join("git/db/x-1"),
            cargo_home.join("config-dir"),
            cargo_home.join("outside"),
            target.join("registry/src/x"),
            target.join("git/checkouts/x"),
        ] {
            std::fs::create_dir_all(path).unwrap();
        }
        let cached = |path: PathBuf| environment.in_cargo_source_cache(&path);
        assert!(cached(cargo_home.join("registry/src/index/x-1.0.0/c")));
        assert!(cached(cargo_home.join("git/checkouts/x-1/0123abc/c")));
        // The temporary directory on macOS is below `/var`, which resolves
        // to `/private/var`; Cargo can spell a package either way.
        let canonical = cargo_home.canonicalize().unwrap();
        assert!(cached(canonical.join("registry/src/index/x-1.0.0/c")));
        assert!(cached(canonical.join("git/checkouts/x-1/0123abc/c")));
        assert!(!cached(cargo_home.join("registry/index/index/x")));
        assert!(!cached(cargo_home.join("registry/cache/index/x.crate")));
        assert!(!cached(cargo_home.join("git/db/x-1")));
        assert!(!cached(cargo_home.join("config-dir")));
        assert!(!cached(target.join("debug/build/x-1/out")));
        assert!(!cached(target.join("registry/src/x")));
        assert!(!cached(target.join("git/checkouts/x")));
        assert!(!cached(cargo_home.join("registry/src/../../outside")));
        assert!(!cached(cargo_home.join("registry/src/missing")));
    }

    #[cfg(unix)]
    #[test]
    fn cargo_source_cache_classification_follows_the_actual_directory() {
        let dir = tempfile::tempdir().unwrap();
        let cargo_home = dir.path().join("cargo");
        let environment = checkout_environment(&dir.path().join("target"), &cargo_home);
        let workspace = dir.path().join("workspace");
        std::fs::create_dir_all(workspace.join("include")).unwrap();
        let escape = environment.manifest_dir.join("escape");
        std::os::unix::fs::symlink(&workspace, &escape).unwrap();
        assert!(!environment.in_cargo_source_cache(&escape));
        assert!(!environment.in_cargo_source_cache(&escape.join("include")));
        let alias = dir.path().join("source-alias");
        std::os::unix::fs::symlink(&environment.manifest_dir, &alias).unwrap();
        assert!(environment.in_cargo_source_cache(&alias));
    }

    /// Cargo stamps each directory it unpacks into its registry sources with
    /// the time of the unpack. `key` must leave the time of a directory
    /// declared there out and keep its files' contents and times, and keep
    /// the time of a directory declared outside the Cargo home.
    fn assert_cargo_source_cache_directory_times(key: &dyn Fn(&Run, &Prediction) -> String) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::test_support::test_config(dir.path().join("cache"));
        config.build_script_omit_cargo_source_dir_mtime = true;
        let run = Run {
            store: Store::open(&config).unwrap(),
            config: config.clone(),
            binary_hash: "aaaa".to_string(),
            environment: checkout_environment(
                &dir.path().join("target"),
                &dir.path().join("cargo"),
            ),
            start: std::time::Instant::now(),
        };
        let stamp = |path: &Path, seconds| {
            filetime::set_file_mtime(path, filetime::FileTime::from_unix_time(seconds, 0)).unwrap();
        };
        let registry = run.environment.manifest_dir.join("c");
        let workspace = dir.path().join("workspace/c");
        for declared in [&registry, &workspace] {
            std::fs::create_dir_all(declared).unwrap();
            std::fs::write(declared.join("blake3.c"), "same").unwrap();
            stamp(&declared.join("blake3.c"), 1_700_000_000);
            stamp(declared, 1_700_000_000);
        }
        let declaring = |input: String| {
            let mut prediction = prediction_with(Some(Vec::new()), true);
            prediction.inputs = vec![input];
            prediction
        };
        let in_registry = declaring("${KACHE_MANIFEST_DIR}/c".to_string());
        let in_workspace = declaring(workspace.to_string_lossy().into_owned());

        let before = key(&run, &in_registry);
        stamp(&registry, 1_700_000_060);
        assert_eq!(key(&run, &in_registry), before, "the time of the unpack");
        stamp(&registry.join("blake3.c"), 1_700_000_060);
        assert_ne!(key(&run, &in_registry), before, "a file's time");
        stamp(&registry.join("blake3.c"), 1_700_000_000);
        assert_eq!(key(&run, &in_registry), before);
        // Another length: detecting a same-size rewrite with a restored time
        // relies on the change time, which only the Unix tests cover.
        std::fs::write(registry.join("blake3.c"), "changed").unwrap();
        stamp(&registry.join("blake3.c"), 1_700_000_000);
        assert_ne!(key(&run, &in_registry), before, "a file's content");

        let before = key(&run, &in_workspace);
        stamp(&workspace, 1_700_000_060);
        assert_ne!(
            key(&run, &in_workspace),
            before,
            "a workspace directory's time"
        );
    }

    #[test]
    fn a_declared_directory_in_a_cargo_source_cache_is_keyed_without_its_time() {
        let _lock = crate::test_support::process_state_test_lock();
        assert_cargo_source_cache_directory_times(&|run, prediction| {
            run.action_key(prediction).unwrap()
        });
    }

    #[test]
    fn a_hermetic_key_leaves_out_directory_times_in_cargo_source_caches() {
        let _lock = crate::test_support::process_state_test_lock();
        assert_cargo_source_cache_directory_times(&|run, prediction| {
            hermetic::key(run, prediction, Path::new("debug/build/x-1/out")).unwrap()
        });
    }

    #[cfg(unix)]
    fn assert_cargo_source_symlink_times(key: &dyn Fn(&Run, &Prediction) -> String) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::test_support::test_config(dir.path().join("cache"));
        config.build_script_omit_cargo_source_dir_mtime = true;
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment: checkout_environment(
                &dir.path().join("target"),
                &dir.path().join("cargo"),
            ),
            start: std::time::Instant::now(),
        };
        let data = run.environment.manifest_dir.join("data");
        let workspace = dir.path().join("workspace");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::write(workspace.join("input.h"), "same").unwrap();
        std::os::unix::fs::symlink(&workspace, data.join("include")).unwrap();
        let old = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        let newer = filetime::FileTime::from_unix_time(1_700_000_060, 0);
        for path in [&data, &workspace, &workspace.join("input.h")] {
            filetime::set_file_mtime(path, old).unwrap();
        }
        let mut prediction = prediction_with(Some(Vec::new()), true);
        prediction.inputs = vec!["${KACHE_MANIFEST_DIR}/data".to_string()];
        let before = key(&run, &prediction);
        filetime::set_file_mtime(&data, newer).unwrap();
        assert_eq!(
            key(&run, &prediction),
            before,
            "the source directory's time"
        );
        filetime::set_file_mtime(&workspace, newer).unwrap();
        assert_ne!(
            key(&run, &prediction),
            before,
            "the linked directory's time"
        );
        filetime::set_file_mtime(&workspace, old).unwrap();
        assert_eq!(key(&run, &prediction), before);
        std::fs::write(workspace.join("input.h"), "changed bytes").unwrap();
        filetime::set_file_mtime(workspace.join("input.h"), old).unwrap();
        assert_ne!(key(&run, &prediction), before, "the linked file's contents");
    }

    #[cfg(unix)]
    #[test]
    fn cargo_source_cache_keys_track_linked_directory_times() {
        let _lock = crate::test_support::process_state_test_lock();
        assert_cargo_source_symlink_times(&|run, prediction| run.action_key(prediction).unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn hermetic_cargo_source_cache_keys_track_linked_directory_times() {
        let _lock = crate::test_support::process_state_test_lock();
        assert_cargo_source_symlink_times(&|run, prediction| {
            hermetic::key(run, prediction, Path::new("debug/build/x-1/out")).unwrap()
        });
    }

    fn assert_resolved_git_directory_times(key: &dyn Fn(&Run, &Prediction) -> String) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::test_support::test_config(dir.path().join("cache"));
        config.build_script_omit_cargo_source_dir_mtime = true;
        let cargo_home = dir.path().join("cargo");
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment: checkout_environment(&dir.path().join("target"), &cargo_home),
            start: std::time::Instant::now(),
        };
        let mut prediction = prediction_with(Some(Vec::new()), true);
        prediction.inputs = vec!["${KACHE_MANIFEST_DIR}/.git".to_string()];
        for (git_dir, cached) in [
            (dir.path().join("external-git"), false),
            (cargo_home.join("git/checkouts/x-1/revision/.git"), true),
        ] {
            std::fs::create_dir_all(git_dir.join("refs/heads")).unwrap();
            std::fs::write(git_dir.join("HEAD"), "ref: refs/heads/main\n").unwrap();
            std::fs::write(git_dir.join("refs/heads/main"), "a".repeat(40)).unwrap();
            std::fs::write(
                run.environment.manifest_dir.join(".git"),
                format!("gitdir: {}\n", git_dir.display()),
            )
            .unwrap();
            filetime::set_file_mtime(
                &git_dir,
                filetime::FileTime::from_unix_time(1_700_000_000, 0),
            )
            .unwrap();
            let before = key(&run, &prediction);
            filetime::set_file_mtime(
                &git_dir,
                filetime::FileTime::from_unix_time(1_700_000_060, 0),
            )
            .unwrap();
            assert_eq!(
                key(&run, &prediction) == before,
                cached,
                "{}",
                git_dir.display()
            );
        }
    }

    #[test]
    fn git_input_directory_times_follow_the_resolved_cargo_source_location() {
        let _lock = crate::test_support::process_state_test_lock();
        assert_resolved_git_directory_times(&|run, prediction| run.action_key(prediction).unwrap());
    }

    #[test]
    fn hermetic_git_input_directory_times_follow_the_resolved_cargo_source_location() {
        let _lock = crate::test_support::process_state_test_lock();
        assert_resolved_git_directory_times(&|run, prediction| {
            hermetic::key(run, prediction, Path::new("debug/build/x-1/out")).unwrap()
        });
    }

    fn assert_cargo_source_time_policy_switching(key: &dyn Fn(&Run, &Prediction) -> String) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::test_support::test_config(dir.path().join("cache"));
        // The default.
        config.build_script_omit_cargo_source_dir_mtime = true;
        let mut run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment: checkout_environment(
                &dir.path().join("target"),
                &dir.path().join("cargo"),
            ),
            start: std::time::Instant::now(),
        };
        let data = run.environment.manifest_dir.join("data");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::write(data.join("input"), "same").unwrap();
        let old = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        let newer = filetime::FileTime::from_unix_time(1_700_000_060, 0);
        filetime::set_file_mtime(&data, old).unwrap();
        let mut prediction = prediction_with(Some(Vec::new()), true);
        prediction.inputs = vec!["${KACHE_MANIFEST_DIR}/data".to_string()];
        let omitted = key(&run, &prediction);
        filetime::set_file_mtime(&data, newer).unwrap();
        assert_eq!(
            key(&run, &prediction),
            omitted,
            "the default reuses the run after a fresh unpack"
        );
        run.config.build_script_omit_cargo_source_dir_mtime = false;
        let strict = key(&run, &prediction);
        assert_ne!(strict, omitted, "turning it off cannot select the run");
        filetime::set_file_mtime(&data, old).unwrap();
        assert_ne!(
            key(&run, &prediction),
            strict,
            "turned off, the directory's time is keyed"
        );
        run.config.build_script_omit_cargo_source_dir_mtime = true;
        assert_eq!(key(&run, &prediction), omitted);
    }

    #[test]
    fn cargo_source_directory_time_omission_is_the_default_and_keeps_keys_separate() {
        let _lock = crate::test_support::process_state_test_lock();
        assert_cargo_source_time_policy_switching(&|run, prediction| {
            run.action_key(prediction).unwrap()
        });
    }

    #[test]
    fn hermetic_cargo_source_directory_time_omission_follows_the_same_setting() {
        let _lock = crate::test_support::process_state_test_lock();
        assert_cargo_source_time_policy_switching(&|run, prediction| {
            hermetic::key(run, prediction, Path::new("debug/build/x-1/out")).unwrap()
        });
    }

    /// A fresh clone gives every file in the checkout a new time. With
    /// `build_script_omit_checkout_mtime`, `key` must reuse the run over the
    /// same contents, and keep runs keyed with and without it apart.
    fn assert_checkout_content_keys(key: &dyn Fn(&Run, &Prediction) -> String) {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let checkout = dir.path().join("checkout");
        let package = checkout.join("crates/x");
        std::fs::create_dir_all(checkout.join(".git")).unwrap();
        let mut run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment: package_environment(
                &checkout.join("target"),
                &dir.path().join("cargo"),
                &package,
            ),
            start: std::time::Instant::now(),
        };
        let shared = checkout.join("proto/x.proto");
        let input = package.join("data/input");
        for (path, text) in [(&shared, "message X {}"), (&input, "same")] {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
        let stamp = |seconds| {
            let time = filetime::FileTime::from_unix_time(seconds, 0);
            for path in [&shared, &input, &package.join("data"), &package] {
                filetime::set_file_mtime(path, time).unwrap();
            }
        };
        stamp(1_700_000_000);
        let mut declared = prediction_with(Some(Vec::new()), true);
        declared.inputs = vec![
            "${KACHE_MANIFEST_DIR}/data".to_string(),
            shared.to_string_lossy().into_owned(),
        ];
        let mut implicit = prediction_with(Some(Vec::new()), true);
        implicit.default_package = true;
        implicit.inputs = vec!["${KACHE_MANIFEST_DIR}".to_string()];
        for prediction in [&declared, &implicit] {
            run.config.build_script_omit_checkout_mtime = false;
            stamp(1_700_000_000);
            let timed = key(&run, prediction);
            run.config.build_script_omit_checkout_mtime = true;
            let content = key(&run, prediction);
            assert_ne!(content, timed, "the setting cannot select a timed run");
            stamp(1_700_000_060);
            assert_eq!(key(&run, prediction), content, "a fresh clone's times");
            run.config.build_script_omit_checkout_mtime = false;
            assert_ne!(key(&run, prediction), timed, "times are keyed when off");
            run.config.build_script_omit_checkout_mtime = true;
            // Another length, so no platform needs the change time to see it.
            std::fs::write(&input, "changed").unwrap();
            stamp(1_700_000_000);
            assert_ne!(key(&run, prediction), content, "a changed content");
            std::fs::write(&input, "same").unwrap();
            stamp(1_700_000_000);
            assert_eq!(key(&run, prediction), content);
        }
    }

    #[test]
    fn checkout_inputs_are_keyed_by_content_when_asked() {
        let _lock = crate::test_support::process_state_test_lock();
        assert_checkout_content_keys(&|run, prediction| run.action_key(prediction).unwrap());
    }

    #[test]
    fn hermetic_checkout_inputs_are_keyed_by_content_when_asked() {
        let _lock = crate::test_support::process_state_test_lock();
        assert_checkout_content_keys(&|run, prediction| {
            hermetic::key(run, prediction, Path::new("debug/build/x-1/out")).unwrap()
        });
    }

    /// Only the building checkout is keyed by content: not the Cargo home, the
    /// target directory, a path outside, or a registry package's own tree.
    #[cfg(unix)]
    #[test]
    fn the_checkout_is_the_nearest_vcs_root_above_a_package_outside_the_cargo_home() {
        let dir = tempfile::tempdir().unwrap();
        let checkout = dir.path().join("checkout");
        let cargo_home = checkout.join(".cargo");
        let target = checkout.join("target");
        std::fs::create_dir_all(checkout.join(".git")).unwrap();
        for path in [
            checkout.join("crates/x/data"),
            checkout.join("proto"),
            cargo_home.join("registry/src/index/y-1.0.0"),
            dir.path().join("outside"),
        ] {
            std::fs::create_dir_all(path).unwrap();
        }
        let package = checkout.join("crates/x");
        let environment = package_environment(&target, &cargo_home, &package);
        let outside = dir.path().join("outside");
        std::os::unix::fs::symlink(&outside, package.join("escape")).unwrap();
        assert!(environment.in_checkout(&package.join("data")));
        assert!(environment.in_checkout(&checkout.join("proto")));
        assert!(environment.in_checkout(&checkout));
        assert!(!environment.in_checkout(&outside));
        assert!(!environment.in_checkout(&package.join("escape")));
        assert!(!environment.in_checkout(&target.join("debug")));
        assert!(!environment.in_checkout(&cargo_home.join("registry/src/index/y-1.0.0")));
        assert!(!environment.in_checkout(&package.join("missing")));

        // Without VCS metadata, the checkout is the package.
        std::fs::remove_dir(checkout.join(".git")).unwrap();
        assert!(environment.in_checkout(&package.join("data")));
        assert!(!environment.in_checkout(&checkout.join("proto")));

        // A registry package has no checkout, whatever holds the Cargo home.
        std::fs::create_dir_all(checkout.join(".git")).unwrap();
        let registry = package_environment(
            &target,
            &cargo_home,
            &cargo_home.join("registry/src/index/y-1.0.0"),
        );
        assert!(!registry.in_checkout(&cargo_home.join("registry/src/index/y-1.0.0")));
        assert!(!registry.in_checkout(&checkout.join("proto")));
    }

    /// libgit2-sys reads libz-sys's `OUT_DIR` through `DEP_Z_ROOT`, and
    /// zlib's pkg-config file there names that directory. The same file in
    /// two target directories keys the dependent the same; other content
    /// does not.
    #[test]
    fn a_links_dependency_is_keyed_by_its_text_with_the_roots_mapped() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let prediction = prediction_with(Some(Vec::new()), true);
        let key_in = |target: &str, content: &dyn Fn(&Path) -> String| {
            let target = dir.as_path().join(target);
            let root = target.join("debug/build/z-1/out");
            std::fs::create_dir_all(root.join("lib")).unwrap();
            std::fs::write(root.join("lib/z.pc"), content(&root)).unwrap();
            std::fs::write(root.join("lib/libz.a"), b"!<arch>\n\0object").unwrap();
            let run = Run {
                store: Store::open(&config).unwrap(),
                config: config.clone(),
                binary_hash: "aaaa".to_string(),
                environment: checkout_environment(&target, &dir.as_path().join("cargo")),
                start: std::time::Instant::now(),
            };
            let mut run = run;
            run.environment.dependency_roots =
                outside::dependency_roots([("DEP_KT_ROOT".into(), root.clone().into_os_string())]);
            // SAFETY: the process-state lock serialises environment edits.
            unsafe { std::env::set_var("DEP_KT_ROOT", &root) };
            let key = run.action_key(&prediction).unwrap();
            unsafe { std::env::remove_var("DEP_KT_ROOT") };
            key
        };
        let pc = |root: &Path| format!("prefix={}\n", root.display());
        let a = key_in("a/target", &pc);
        assert_eq!(a, key_in("b/target", &pc));
        let other = |root: &Path| format!("prefix={}\nextra=1\n", root.display());
        assert_ne!(a, key_in("c/target", &other));
    }

    /// A run recorded in one target directory restores in another that
    /// shares the Cargo home: its pkg-config file names the new `OUT_DIR`,
    /// and its object keeps the bytes that name registry sources.
    #[test]
    fn a_recorded_run_restores_under_another_out_dir() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let run_in = |target: &str| {
            let environment =
                checkout_environment(&dir.as_path().join(target), &dir.as_path().join("cargo"));
            std::fs::create_dir_all(&environment.manifest_dir).unwrap();
            std::fs::write(environment.manifest_dir.join("build.rs"), "fn main() {}").unwrap();
            filetime::set_file_mtime(
                environment.manifest_dir.join("build.rs"),
                filetime::FileTime::from_unix_time(1_700_000_000, 0),
            )
            .unwrap();
            Run {
                store: Store::open(&config).unwrap(),
                config: config.clone(),
                binary_hash: "aaaa".to_string(),
                environment,
                start: std::time::Instant::now(),
            }
        };
        let pc = |out: &Path| {
            format!(
                "prefix={}\nlibdir=${{prefix}}/lib\n{}",
                out.display(),
                "padding=x\n".repeat(8 * 1024)
            )
        };
        let mut object = [
            b"\x7fELF\0".as_slice(),
            dir.as_path()
                .join("cargo/registry/src/z-1.0.0/adler32.c")
                .as_os_str()
                .as_encoded_bytes(),
        ]
        .concat();
        object.resize(64 * 1024, 0);
        let small = vec![b's'; 65_535];

        let mut a = run_in("a/target");
        a.start = std::time::Instant::now() - std::time::Duration::from_secs(2);
        let out = &a.environment.out_dir;
        std::fs::create_dir_all(out.join("lib/pkgconfig")).unwrap();
        std::fs::write(out.join("lib/pkgconfig/z.pc"), pc(out)).unwrap();
        std::fs::write(out.join("lib/adler32.o"), &object).unwrap();
        set_executable(&out.join("lib/adler32.o"), true).unwrap();
        std::fs::write(out.join("lib/small.a"), &small).unwrap();
        let after_the_run = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        a.record(
            b"cargo:rerun-if-changed=build.rs\n",
            b"",
            1_300,
            after_the_run,
        )
        .unwrap();

        let events = crate::events::read_events(&config.event_log_path()).unwrap();
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(event.crate_name, CRATE_NAME);
        assert_eq!(event.result, EventResult::Miss);
        assert_eq!(event.compile_time_ms, 1_300);
        assert!(event.elapsed_ms >= 2_000);
        assert_eq!(event.overhead_ms(), event.elapsed_ms - 1_300);

        let b = run_in("b/target");
        let prediction = b
            .prediction()
            .unwrap()
            .expect("the run recorded its declarations");
        assert!(prediction.rewrites_text);
        assert_eq!(
            prediction.embedded_roots,
            Some(vec!["${KACHE_CARGO_HOME}".to_string()])
        );
        let meta = b
            .store
            .get(&b.action_key(&prediction).unwrap())
            .unwrap()
            .expect("the same key in another target directory");
        assert_eq!(event.cache_key, meta.cache_key);
        assert_eq!(meta.compile_time_ms, 1_300);
        assert_eq!(stored_manifest(&b, &meta).version, 2);
        b.restore(&meta).unwrap();
        let out = &b.environment.out_dir;
        assert_eq!(
            std::fs::read_to_string(out.join("lib/pkgconfig/z.pc")).unwrap(),
            pc(out)
        );
        assert_eq!(std::fs::read(out.join("lib/adler32.o")).unwrap(), object);
        assert_eq!(std::fs::read(out.join("lib/small.a")).unwrap(), small);

        let file_hasher = b.store.file_hasher();
        assert_eq!(
            file_hasher.hash(&out.join("lib/adler32.o")).unwrap(),
            kache_store::file_hash::hash_file(&out.join("lib/adler32.o")).unwrap()
        );
        assert_eq!(
            file_hasher.stats().bytes_hashed,
            0,
            "an exact copy at the persistence floor is memoised after its mode is set"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(out.join("lib/adler32.o"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o755
            );
        }

        let rewritten = out.join("lib/pkgconfig/z.pc");
        let fingerprint = kache_store::file_hash::FileFingerprint::from_path(&rewritten).unwrap();
        assert!(
            b.store
                .file_hash_cache()
                .get(&fingerprint)
                .unwrap()
                .is_none()
        );
        let source_hash = &meta
            .files
            .iter()
            .find(|file| file.name == "out/lib/pkgconfig/z.pc")
            .unwrap()
            .hash;
        let file_hasher = b.store.file_hasher();
        let restored_hash = file_hasher.hash(&rewritten).unwrap();
        assert_eq!(
            restored_hash,
            kache_store::file_hash::hash_file(&rewritten).unwrap()
        );
        assert_ne!(&restored_hash, source_hash);
        assert_eq!(
            file_hasher.stats().bytes_hashed,
            std::fs::metadata(&rewritten).unwrap().len(),
            "rewritten text is hashed instead of inheriting its stored blob's digest"
        );

        let file_hasher = b.store.file_hasher();
        assert_eq!(
            file_hasher.hash(&out.join("lib/small.a")).unwrap(),
            kache_store::file_hash::hash_file(&out.join("lib/small.a")).unwrap()
        );
        assert_eq!(file_hasher.stats().bytes_hashed, 65_535);
    }

    /// A restored `OUT_DIR` file is a copy of its blob, so its hash is known:
    /// the unit that reads it next (a crate linking the static library)
    /// takes it from the memo. A file changed after the restore is read.
    #[test]
    fn restored_out_dir_files_are_memoised_at_their_stamp() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let run_in = |target: &str| {
            let environment =
                checkout_environment(&dir.as_path().join(target), &dir.as_path().join("cargo"));
            std::fs::create_dir_all(&environment.manifest_dir).unwrap();
            std::fs::write(environment.manifest_dir.join("build.rs"), "fn main() {}").unwrap();
            filetime::set_file_mtime(
                environment.manifest_dir.join("build.rs"),
                filetime::FileTime::from_unix_time(1_700_000_000, 0),
            )
            .unwrap();
            Run {
                store: Store::open(&config).unwrap(),
                config: config.clone(),
                binary_hash: "aaaa".to_string(),
                environment,
                start: std::time::Instant::now(),
            }
        };
        let archive = vec![b'a'; 128 * 1024];
        let mut a = run_in("a/target");
        a.start = std::time::Instant::now() - std::time::Duration::from_secs(2);
        std::fs::create_dir_all(a.environment.out_dir.join("lib")).unwrap();
        std::fs::write(a.environment.out_dir.join("lib/libz.a"), &archive).unwrap();
        let after_the_run = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        a.record(
            b"cargo:rerun-if-changed=build.rs\n",
            b"",
            1_300,
            after_the_run,
        )
        .unwrap();

        let b = run_in("b/target");
        let prediction = b.prediction().unwrap().unwrap();
        let meta = b
            .store
            .get(&b.action_key(&prediction).unwrap())
            .unwrap()
            .unwrap();
        let archive_blob = b.store.blob_path(
            &meta
                .files
                .iter()
                .find(|file| file.name == "out/lib/libz.a")
                .unwrap()
                .hash,
        );
        let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
        #[cfg(windows)]
        let blob_permissions = std::fs::metadata(&archive_blob).unwrap().permissions();
        #[cfg(windows)]
        kache_fs::set_writable_permissions(&archive_blob, false).unwrap();
        filetime::set_file_mtime(&archive_blob, old).unwrap();
        #[cfg(windows)]
        std::fs::set_permissions(&archive_blob, blob_permissions).unwrap();
        b.restore(&meta).unwrap();
        let restored = b.environment.out_dir.join("lib/libz.a");
        assert_eq!(std::fs::read(&restored).unwrap(), archive);
        assert!(
            filetime::FileTime::from_last_modification_time(&std::fs::metadata(&restored).unwrap())
                > old
        );
        assert_eq!(
            filetime::FileTime::from_last_modification_time(
                &std::fs::metadata(&archive_blob).unwrap()
            ),
            old
        );

        let hasher = b.store.file_hasher();
        assert_eq!(
            hasher.hash(&restored).unwrap(),
            kache_store::file_hash::hash_file(&restored).unwrap()
        );
        assert_eq!(
            hasher.stats().bytes_hashed,
            0,
            "the restored file's hash comes from the memo"
        );

        #[cfg(unix)]
        {
            let before = std::fs::metadata(&restored).unwrap();
            let fingerprint =
                kache_store::file_hash::FileFingerprint::from_metadata(&restored, &before);
            let give_up = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while kache_store::file_hash::stamp_written_since(
                &fingerprint,
                kache_store::file_hash::stamp_clock_ns(),
            ) {
                assert!(
                    std::time::Instant::now() < give_up,
                    "the stamp clock never passed {fingerprint:?}"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .open(&restored)
                .unwrap();
            std::io::Write::write_all(&mut file, &vec![b'w'; archive.len()]).unwrap();
            drop(file);
            filetime::set_file_mtime(
                &restored,
                filetime::FileTime::from_last_modification_time(&before),
            )
            .unwrap();
            let hasher = b.store.file_hasher();
            assert_eq!(
                hasher.hash(&restored).unwrap(),
                kache_store::file_hash::hash_file(&restored).unwrap(),
                "a write that kept size and mtime is read, not served"
            );
            assert_eq!(hasher.stats().bytes_hashed, archive.len() as u64);
        }
    }

    fn stored_manifest(run: &Run, meta: &EntryMeta) -> Manifest {
        let manifest = meta
            .files
            .iter()
            .find(|file| file.name == MANIFEST_NAME)
            .unwrap();
        serde_json::from_slice(&std::fs::read(run.store.blob_path(&manifest.hash)).unwrap())
            .unwrap()
    }

    #[cfg(unix)]
    #[test]
    fn cxx_source_links_restore_in_a_new_checkout_and_cargo_home() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let make_run = |name: &str| {
            let environment = checkout_environment(
                &dir.as_path().join(name).join("target"),
                &dir.as_path().join(name).join("cargo"),
            );
            std::fs::create_dir_all(environment.manifest_dir.join("src")).unwrap();
            std::fs::write(environment.manifest_dir.join("build.rs"), "fn main() {}").unwrap();
            filetime::set_file_mtime(
                environment.manifest_dir.join("build.rs"),
                filetime::FileTime::from_unix_time(1_700_000_000, 0),
            )
            .unwrap();
            std::fs::write(environment.manifest_dir.join("src/main.rs"), "source").unwrap();
            let header = dir
                .as_path()
                .join(name)
                .join("cargo/registry/src/cxx/include/cxx.h");
            std::fs::create_dir_all(header.parent().unwrap()).unwrap();
            std::fs::write(header, "cxx header").unwrap();
            Run {
                store: Store::open(&config).unwrap(),
                config: config.clone(),
                binary_hash: "same-script".into(),
                environment,
                start: std::time::Instant::now(),
            }
        };
        let a = make_run("a");
        let out = &a.environment.out_dir;
        for path in [
            "cxxbridge/crate",
            "cxxbridge/include/rust",
            "cxxbridge/include/demo/src",
        ] {
            std::fs::create_dir_all(out.join(path)).unwrap();
        }
        std::fs::write(
            out.join("cxxbridge/include/demo/src/main.rs.h"),
            "generated header",
        )
        .unwrap();
        std::os::unix::fs::symlink(
            &a.environment.manifest_dir,
            out.join("cxxbridge/crate/demo"),
        )
        .unwrap();
        std::os::unix::fs::symlink(
            dir.as_path().join("a/cargo/registry/src/cxx/include/cxx.h"),
            out.join("cxxbridge/include/rust/cxx.h"),
        )
        .unwrap();
        std::os::unix::fs::symlink(
            out.join("cxxbridge/include/demo/src/main.rs.h"),
            out.join("absolute-internal.h"),
        )
        .unwrap();
        std::os::unix::fs::symlink("main.rs.h", out.join("cxxbridge/include/demo/src/main.rs"))
            .unwrap();
        // A relative link which climbs out to the package is rooted too.
        let mut relative = relative_to_ancestor(out, &dir.as_path().join("a")).unwrap();
        relative.push_str("cargo/registry/src/x-1.0.0");
        std::os::unix::fs::symlink(relative, out.join("relative-package")).unwrap();
        let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        a.record(b"cargo:rerun-if-changed=build.rs\n", b"", 5, after)
            .unwrap();
        let prediction = a.prediction().unwrap().unwrap();
        let meta = a
            .store
            .get(&a.action_key(&prediction).unwrap())
            .unwrap()
            .unwrap();
        let manifest = stored_manifest(&a, &meta);
        assert_eq!(manifest.version, 5);
        assert_eq!(manifest.rooted_symlinks.len(), 4);
        assert_eq!(manifest.symlinks.len(), 1);
        let b = make_run("b");
        assert_eq!(
            a.action_key(&prediction).unwrap(),
            b.action_key(&prediction).unwrap()
        );
        std::fs::remove_dir_all(dir.as_path().join("a")).unwrap();
        b.restore(&meta).unwrap();
        let out = &b.environment.out_dir;
        assert_eq!(
            std::fs::read(out.join("cxxbridge/crate/demo/src/main.rs")).unwrap(),
            b"source"
        );
        assert_eq!(
            std::fs::read(out.join("relative-package/src/main.rs")).unwrap(),
            b"source"
        );
        assert_eq!(
            std::fs::read(out.join("cxxbridge/include/rust/cxx.h")).unwrap(),
            b"cxx header"
        );
        assert_eq!(
            std::fs::read(out.join("absolute-internal.h")).unwrap(),
            b"generated header"
        );
        assert_eq!(
            std::fs::read_link(out.join("cxxbridge/include/demo/src/main.rs")).unwrap(),
            Path::new("main.rs.h")
        );
    }

    #[test]
    fn captured_targets_refuse_legacy_link_paths_and_owned_artifact_restore() {
        for target_name in ["wasm32-wasip2", "board"] {
            for unit in ["dep-0123456789abcdef", "dep/0123456789abcdef"] {
                let directory = tempfile::tempdir().unwrap();
                let (mut a, mut b) = two_targets(directory.path());
                a.environment.target = Some(target_name.into());
                b.environment.target = Some(target_name.into());
                let relative = format!("{target_name}/debug/build/{unit}/out/libdemo.a");
                let json = serde_json::json!({"version":4, "directories":[], "empty_files":[], "stdout":format!("cargo:rustc-link-search=${{KACHE_TARGET_DIR}}/{relative}\n"), "stderr":""});
                let meta = put_manifest(&a, "target-owned-search", &json.to_string());
                std::fs::write(b.environment.out_dir.join("untouched"), "keep").unwrap();
                let error = b.restore(&meta).unwrap_err().to_string();
                assert!(error.contains("not provided by DEP_*"), "{error}");
                assert_eq!(
                    std::fs::read(b.environment.out_dir.join("untouched")).unwrap(),
                    b"keep",
                    "link-path refusal must precede output cleanup"
                );

                // A cached outside artifact must pass the same captured-target
                // ownership check even if its stdout names no search path.
                let manifest_path = directory.path().join(MANIFEST_NAME);
                std::fs::write(
                    &manifest_path,
                    r#"{"version":4,"directories":[],"empty_files":[],"stdout":"","stderr":""}"#,
                )
                .unwrap();
                let library = directory.path().join("library.a");
                std::fs::write(&library, "archive").unwrap();
                a.store
                    .put_with_compile_time_independent(
                        "target-owned-artifact",
                        CRATE_NAME,
                        &["build-script".into()],
                        &[],
                        "",
                        "",
                        &[
                            (manifest_path, MANIFEST_NAME.into()),
                            (library, format!("outside/{relative}")),
                        ],
                        "",
                        "",
                        0,
                        crate::store::PutSource::Snapshot,
                    )
                    .unwrap();
                let meta = a.store.get("target-owned-artifact").unwrap().unwrap();
                let error = b.restore(&meta).unwrap_err().to_string();
                assert!(error.contains("cargo directory"), "{error}");
                assert!(
                    !directory.path().join("b/target").join(relative).exists(),
                    "a refused artifact must not overwrite a Cargo unit"
                );
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn canonical_profile_and_triple_link_paths_are_refused_before_restore_writes() {
        for alias in ["profile", "triple"] {
            let directory = tempfile::tempdir().unwrap();
            let target = directory.path().join("target");
            let physical = directory.path().join("physical/renamed-target");
            let physical_profile = physical.join("debug");
            let lexical_triple = target.join("board");
            std::fs::create_dir_all(&physical_profile).unwrap();
            std::fs::create_dir_all(&target).unwrap();
            if alias == "profile" {
                std::fs::create_dir(&lexical_triple).unwrap();
                std::os::unix::fs::symlink(&physical_profile, lexical_triple.join("debug"))
                    .unwrap();
            } else {
                std::os::unix::fs::symlink(&physical, &lexical_triple).unwrap();
            }
            let out = lexical_triple.join("debug/build/own-0123456789abcdef/out");
            std::fs::create_dir_all(&out).unwrap();
            let mut environment = environment(&out, &directory.path().join("package"));
            environment.target = Some("board".into());
            environment.ownership_roots =
                ownership_target_roots(&out, environment.target.as_deref());
            environment
                .mappings
                .push((target.clone(), TARGET_DIR_PLACEHOLDER));
            environment.spellings.push((target, TARGET_DIR_PLACEHOLDER));
            let config = crate::test_support::test_config(directory.path().join("cache"));
            let run = Run {
                store: Store::open(&config).unwrap(),
                config,
                binary_hash: "script".into(),
                environment,
                start: std::time::Instant::now(),
            };
            let sibling = physical_profile.join("build/dep/0123456789abcdef/out/lib");
            std::fs::create_dir_all(&sibling).unwrap();
            let json = serde_json::json!({"version":4, "directories":[], "empty_files":[], "stdout":format!("cargo:rustc-link-search={}\n", sibling.canonicalize().unwrap().display()), "stderr":""});
            let meta = put_manifest(&run, "canonical-owned-search", &json.to_string());
            std::fs::write(out.join("untouched"), "keep").unwrap();
            let error = run.restore(&meta).unwrap_err().to_string();
            assert!(error.contains("not provided by DEP_*"), "{alias}: {error}");
            assert_eq!(std::fs::read(out.join("untouched")).unwrap(), b"keep");
        }
    }

    #[test]
    fn sibling_unit_paths_are_refused_before_record_or_legacy_restore() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (a, b) = two_targets(dir.as_path());
        let sibling = dir.as_path().join("a/target/debug/build/scratch-1/out/lib");
        std::fs::create_dir_all(&sibling).unwrap();
        std::fs::write(sibling.join("libdemo.a"), "archive").unwrap();
        let stdout = format!(
            "cargo:rerun-if-changed=build.rs\ncargo:rustc-link-search={}\n",
            sibling.display()
        );
        let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        assert!(
            a.record(stdout.as_bytes(), b"", 5, after)
                .unwrap_err()
                .to_string()
                .contains("not provided by DEP_*")
        );
        for version in 1..=5 {
            let json = serde_json::json!({"version":version, "directories":[], "empty_files":[], "stdout":"cargo:rustc-link-search=${KACHE_TARGET_DIR}/debug/build/scratch-1/out/lib\n", "stderr":""});
            let meta = put_manifest(&a, &format!("unsafe-v{version}"), &json.to_string());
            std::fs::write(b.environment.out_dir.join("untouched"), "keep").unwrap();
            let error = b.restore(&meta).unwrap_err().to_string();
            assert!(error.contains("not provided by DEP_*"), "{error}");
            assert_eq!(
                std::fs::read(b.environment.out_dir.join("untouched")).unwrap(),
                b"keep"
            );
        }
        let prediction = prediction_with(Some(Vec::new()), true);
        let tools = ToolSnapshot::new();
        assert_ne!(
            a.action_key_as(
                b"kache-build-script-action-v2",
                &prediction,
                None,
                &tools,
                a.leftover_readers()
            )
            .unwrap(),
            a.action_key_with(&prediction, None, &tools).unwrap()
        );
    }

    #[test]
    fn completed_restore_keeps_outputs_without_running_cleanup() {
        let directory = tempfile::tempdir().unwrap();
        let artifact = directory.path().join("generated.h");
        std::fs::write(&artifact, "valid output").unwrap();
        let value = finish_restore(Ok(12_u64), || {
            std::fs::remove_file(&artifact)?;
            anyhow::bail!("cleanup must not run after a successful restore")
        })
        .unwrap();
        assert_eq!(value, 12);
        assert_eq!(std::fs::read(&artifact).unwrap(), b"valid output");
    }

    #[test]
    fn rejected_restore_cleans_outputs_and_preserves_its_error_for_fallback() {
        let directory = tempfile::tempdir().unwrap();
        let artifact = directory.path().join("rejected-output");
        std::fs::write(&artifact, "unsafe leftover").unwrap();
        let calls = std::cell::Cell::new(0);
        let failed: Result<u64> = Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid cached output",
        )
        .into());
        let error = finish_restore(failed.context("restore rejected"), || {
            calls.set(calls.get() + 1);
            clear_directory(directory.path())
        })
        .unwrap_err();
        assert_eq!(calls.get(), 1);
        assert!(!artifact.exists());
        assert_eq!(
            format!("{error:#}"),
            "restore rejected: invalid cached output"
        );
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::InvalidData
        );
        let mut ran_script = false;
        let code = cache_bypass_exit_code(&error).unwrap_or_else(|| {
            ran_script = true;
            23
        });
        assert!(ran_script, "clean output permits the ordinary fallback");
        assert_eq!(code, 23);
        continue_after_restore_failure(error).unwrap();
    }

    #[test]
    fn failed_restore_cleanup_stays_fatal_through_cache_bypass_context() {
        let calls = std::cell::Cell::new(0);
        let failed: Result<u64> = Err(anyhow::anyhow!("restore rejected"));
        let error = finish_restore(failed, || {
            calls.set(calls.get() + 1);
            Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "cleanup denied").into())
        })
        .context("restoring cached build script")
        .unwrap_err();
        assert_eq!(calls.get(), 1);
        assert!(error.is::<RestoreCleanupFailed>());
        assert_eq!(
            format!("{error:#}"),
            "restoring cached build script: cannot remove outputs from a rejected build-script restore: cleanup denied"
        );
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        let error = continue_after_restore_failure(error)
            .context("cache bypass")
            .unwrap_err();
        assert!(error.is::<RestoreCleanupFailed>());
        let mut ran_script = false;
        let code = cache_bypass_exit_code(&error).unwrap_or_else(|| {
            ran_script = true;
            23
        });
        assert_eq!(code, 1);
        assert!(
            !ran_script,
            "the real script must not see rejected leftovers"
        );
    }

    #[cfg(unix)]
    #[test]
    fn rejected_mixed_link_graphs_leave_no_outputs_for_the_real_script() {
        let directory = tempfile::tempdir().unwrap();
        let package = directory.path().join("package");
        let target = package.join("target");
        let out = target.join("debug/build/pkg-1/out");
        std::fs::create_dir_all(&out).unwrap();
        let mut environment = environment(&out, &package);
        environment
            .mappings
            .push((target.clone(), TARGET_DIR_PLACEHOLDER));
        environment.spellings.push((target, TARGET_DIR_PLACEHOLDER));
        let config = crate::test_support::test_config(directory.path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "script".into(),
            environment,
            start: std::time::Instant::now(),
        };
        std::fs::write(package.join("target/existing"), "untouched").unwrap();
        for (index, suffix) in [
            "target/existing",
            "target/missing",
            "target/nested/missing",
            "not-created/nested/header",
        ]
        .into_iter()
        .enumerate()
        {
            let json = serde_json::json!({
                "version":5, "directories":[], "empty_files":[], "stdout":"", "stderr":"",
                "symlinks":[{"name":"through", "target":format!("crate/{suffix}")}],
                "rooted_symlinks":[{"name":"crate", "root":"package", "suffix":""}]
            });
            let meta = put_manifest(&run, &format!("mixed-{index}"), &json.to_string());
            assert!(run.restore(&meta).is_err(), "{suffix}");
            assert!(
                directory_is_empty(&out),
                "rejected links must not reach the fallback script"
            );
            assert_eq!(
                std::fs::read(package.join("target/existing")).unwrap(),
                b"untouched"
            );
        }
    }

    /// rdkafka-sys's `make libs` leaves `librdkafka.so -> librdkafka.so.1`
    /// beside the library. The link is recorded, comes back as the same link
    /// in another `OUT_DIR`, and the manifest is version 3, so a kache that
    /// cannot restore links refuses it.
    #[cfg(unix)]
    #[test]
    fn a_recorded_run_restores_its_symlinks_under_another_out_dir() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let run_in = |target: &str| {
            let environment =
                checkout_environment(&dir.as_path().join(target), &dir.as_path().join("cargo"));
            std::fs::create_dir_all(&environment.manifest_dir).unwrap();
            std::fs::write(environment.manifest_dir.join("build.rs"), "fn main() {}").unwrap();
            filetime::set_file_mtime(
                environment.manifest_dir.join("build.rs"),
                filetime::FileTime::from_unix_time(1_700_000_000, 0),
            )
            .unwrap();
            Run {
                store: Store::open(&config).unwrap(),
                config: config.clone(),
                binary_hash: "aaaa".to_string(),
                environment,
                start: std::time::Instant::now(),
            }
        };
        let a = run_in("a/target");
        let out = &a.environment.out_dir;
        std::fs::create_dir_all(out.join("src")).unwrap();
        std::fs::write(out.join("src/librdkafka.so.1"), b"\x7fELF\0").unwrap();
        std::os::unix::fs::symlink("librdkafka.so.1", out.join("src/librdkafka.so")).unwrap();
        let after_the_run = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        a.record(b"cargo:rerun-if-changed=build.rs\n", b"", 5, after_the_run)
            .unwrap();

        let b = run_in("b/target");
        let prediction = b.prediction().unwrap().expect("the run was recorded");
        let meta = b
            .store
            .get(&b.action_key(&prediction).unwrap())
            .unwrap()
            .expect("the same key in another target directory");
        assert_eq!(
            stored_manifest(&b, &meta).version,
            3,
            "older kache refuses what it would drop"
        );
        b.restore(&meta).unwrap();
        let link = b.environment.out_dir.join("src/librdkafka.so");
        assert!(
            std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            std::fs::read_link(&link).unwrap(),
            Path::new("librdkafka.so.1")
        );
        assert_eq!(std::fs::read(&link).unwrap(), b"\x7fELF\0");
    }

    fn two_targets(dir: &Path) -> (Run, Run) {
        let config = crate::test_support::test_config(dir.join("cache"));
        let make = |name: &str| {
            let environment = checkout_environment(&dir.join(name), &dir.join("cargo"));
            std::fs::create_dir_all(&environment.manifest_dir).unwrap();
            std::fs::write(environment.manifest_dir.join("build.rs"), "fn main() {}").unwrap();
            Run {
                store: Store::open(&config).unwrap(),
                config: config.clone(),
                binary_hash: "aaaa".to_string(),
                environment,
                start: std::time::Instant::now(),
            }
        };
        (make("a/target"), make("b/target"))
    }

    #[test]
    fn regular_and_hermetic_run_keys_both_include_the_selected_image() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (mut run, _) = two_targets(dir.as_path());
        let prediction = recorded_prediction(Vec::new(), Vec::new(), false, Vec::new(), false);
        let below = Path::new("debug/build/test-1/out");
        let mut regular = BTreeSet::new();
        let mut sealed = BTreeSet::new();
        for image in [
            None,
            Some("sha256:a".to_string()),
            Some("sha256:b".to_string()),
        ] {
            run.config.build_script_image = image;
            assert!(regular.insert(run.action_key(&prediction).unwrap()));
            assert!(sealed.insert(hermetic::key(&run, &prediction, below).unwrap()));
        }
    }

    #[test]
    fn a_local_image_prediction_is_available_without_sync() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (mut run, _) = two_targets(dir.as_path());
        run.config.build_script_image = Some(format!("sha256:{}", "a".repeat(64)));
        let p = recorded_prediction(
            vec!["${KACHE_MANIFEST_DIR}/build.rs".into()],
            vec![],
            false,
            vec![],
            false,
        );
        assert!(run.prediction().unwrap().is_none());
        run.record_prediction(&p).unwrap();
        assert_eq!(run.prediction().unwrap(), Some(p));
    }

    #[cfg(unix)]
    #[test]
    fn runs_ineligible_for_image_sync_keep_their_local_artifact_names() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (mut run, _) = two_targets(dir.as_path());
        let mut vars = EnvRestore::new();
        run.config.build_script_image = Some(format!("sha256:{}", "a".repeat(64)));
        for case in [
            "package",
            "prediction",
            "output",
            "declarations",
            "large-descriptor",
            "large-manifest",
            "eligible",
        ] {
            let package = if case == "package" {
                "bad/name"
            } else {
                "producer"
            };
            vars.set("CARGO_PKG_NAME", package.as_ref());
            let mut p = recorded_prediction(
                vec!["${KACHE_MANIFEST_DIR}".into()],
                vec![],
                true,
                vec![],
                false,
            );
            if case == "prediction" {
                p.embedded_roots = None;
            }
            let mut m: Manifest = serde_json::from_value(serde_json::json!({
                "version": if case == "output" { 0 } else { 1 },
                "directories":[], "empty_files":[], "stderr":"",
                "stdout": if case == "declarations" { "cargo:rerun-if-changed=input\n" } else { "" }
            }))
            .unwrap();
            if case == "large-manifest" {
                m.stderr = "x".repeat(4_194_304);
            }
            let staging = tempfile::tempdir().unwrap();
            let local = (dir.as_path().join("payload"), "out/file".to_string());
            let original = if case == "large-descriptor" {
                let suffix = "x".repeat(220);
                (0..20_000)
                    .map(|i| (local.0.clone(), format!("out/file-{i}-{suffix}")))
                    .collect()
            } else {
                vec![local]
            };
            let mut files = original.clone();
            let namespace =
                image::encode(&run, &"b".repeat(64), &p, &m, &mut files, staging.path()).unwrap();
            if case == "eligible" {
                assert_eq!(
                    namespace,
                    Some(image::package_namespace(
                        run.config.build_script_image.as_deref().unwrap(),
                        package
                    ))
                );
                assert_eq!(files[0].1, "output-0");
            } else {
                assert!(namespace.is_none(), "{case}");
                assert!(files == original, "{case}");
                assert_eq!(std::fs::read_dir(staging.path()).unwrap().count(), 0);
            }
        }
    }

    /// A library the script names under the target directory, beside `OUT_DIR`,
    /// is restored in the next checkout at that checkout's path. Cargo's `deps`
    /// directory and a system directory named in the same stdout are not.
    #[test]
    fn a_named_library_outside_out_dir_is_restored_in_another_target() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (a, b) = two_targets(dir.as_path());
        let obj = dir.as_path().join("a/target/debug/gn_out/obj");
        let deps = dir.as_path().join("a/target/debug/deps");
        std::fs::create_dir_all(&obj).unwrap();
        std::fs::create_dir_all(&deps).unwrap();
        let archive = b"!<arch>\nlib";
        std::fs::write(obj.join("librusty_v8.a"), archive).unwrap();
        std::fs::write(obj.join("note.txt"), format!("search={}\n", obj.display())).unwrap();
        std::fs::write(deps.join("libcargo.a"), b"not-ours").unwrap();
        let system = dir.as_path().join("system/lib");
        std::fs::create_dir_all(&system).unwrap();
        std::fs::write(system.join("libsystem.a"), b"machine-local").unwrap();
        std::fs::write(a.environment.out_dir.join("marker.txt"), "marker").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(
                obj.join("librusty_v8.a"),
                std::fs::Permissions::from_mode(0o755),
            )
            .unwrap();
        }
        let stdout = format!(
            "cargo:rerun-if-changed=build.rs\n\
             cargo:rustc-link-search=native={}\n\
             cargo:rustc-link-search=native={}\n\
             cargo:rustc-link-search={}\n",
            obj.display(),
            deps.display(),
            system.display(),
        );
        let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        a.record(stdout.as_bytes(), b"", 5, after).unwrap();

        let prediction = b.prediction().unwrap().expect("the run was recorded");
        let meta = b
            .store
            .get(&b.action_key(&prediction).unwrap())
            .unwrap()
            .expect("the same key in another target directory");
        let manifest = stored_manifest(&b, &meta);
        assert_eq!(
            manifest.version, 4,
            "older kache reruns instead of dangling"
        );
        assert!(
            manifest
                .stdout
                .contains("${KACHE_TARGET_DIR}/debug/gn_out/obj")
        );
        assert!(!manifest.stdout.contains(obj.to_str().unwrap()));
        assert!(
            meta.files
                .iter()
                .any(|file| file.name == "outside/debug/gn_out/obj/librusty_v8.a"),
            "the archive is stored"
        );
        assert!(
            meta.files.iter().all(|file| !file.name.contains("/deps/")),
            "deps is not stored"
        );
        let restored_bytes = b.restore(&meta).unwrap();
        assert_eq!(
            restored_bytes,
            meta.files
                .iter()
                .filter(|file| file.name.starts_with(OUT_PREFIX)
                    || file.name.starts_with(outside::PREFIX))
                .map(|file| file.size)
                .sum::<u64>(),
            "the outside files count toward the restored size"
        );
        let restored = dir.as_path().join("b/target/debug/gn_out/obj");
        assert_eq!(
            std::fs::read(restored.join("librusty_v8.a")).unwrap(),
            archive
        );
        assert_eq!(
            std::fs::read_to_string(restored.join("note.txt")).unwrap(),
            format!("search={}\n", restored.display())
        );
        assert_eq!(
            std::fs::read_to_string(b.environment.out_dir.join("marker.txt")).unwrap(),
            "marker"
        );
        assert!(
            !dir.as_path()
                .join("b/target/debug/deps/libcargo.a")
                .exists()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(restored.join("librusty_v8.a"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o111, 0o111, "the executable bit comes back");
        }
    }

    #[test]
    fn external_link_inputs_must_still_exist_with_the_recorded_contents() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (a, b) = two_targets(dir.as_path());
        let external = dir.as_path().join("home/.cache/ort/native");
        std::fs::create_dir_all(&external).unwrap();
        let library = external.join("libonnxruntime.a");
        std::fs::write(&library, b"old").unwrap();
        let stdout = format!(
            "cargo:rerun-if-changed=build.rs\ncargo:rustc-link-search=native={}\ncargo:rustc-link-lib=static=onnxruntime\n",
            external.display()
        );
        a.record(
            stdout.as_bytes(),
            b"",
            5,
            std::time::SystemTime::now() + std::time::Duration::from_secs(60),
        )
        .unwrap();
        let prediction = b.prediction().unwrap().unwrap();
        assert_eq!(
            prediction.external_link_inputs,
            vec![external.to_string_lossy()]
        );
        let key = b.action_key(&prediction).unwrap();
        let meta = b
            .store
            .get(&key)
            .unwrap()
            .expect("unchanged native inputs can reuse the run");
        assert!(
            meta.files
                .iter()
                .all(|file| !file.name.contains("onnxruntime")),
            "external libraries are not copied to the store"
        );
        b.restore(&meta).unwrap();
        assert_eq!(std::fs::read(&library).unwrap(), b"old");
        let miss = |why: &str| {
            let next = b.action_key(&prediction).unwrap();
            assert_ne!(next, key, "{why}");
            assert!(
                b.store.get(&next).unwrap().is_none(),
                "{why}: the real script must run"
            );
            next
        };
        std::fs::remove_file(&library).unwrap();
        let empty = miss("existing but empty search directory");
        std::fs::remove_dir(&external).unwrap();
        let absent = miss("fresh home without the external cache");
        assert_ne!(empty, absent);
        std::fs::create_dir_all(&external).unwrap();
        std::fs::write(&library, b"new").unwrap();
        miss("changed library bytes");
        std::fs::write(&library, b"old").unwrap();
        assert_eq!(b.action_key(&prediction).unwrap(), key);
    }

    #[test]
    fn external_link_inputs_include_relative_searches_and_absolute_link_args() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (run, _) = two_targets(dir.as_path());
        let library = dir.as_path().join("native/lib.a");
        let local = run.environment.manifest_dir.join("local/lib");
        let target = run.environment.out_dir.join("native");
        let stdout = format!(
            "cargo::rustc-link-search=native=local/lib\ncargo:rustc-link-arg={}\ncargo:rustc-flags=-Lnative={}\ncargo:rustc-link-search={}\ncargo:rustc-env=ORDINARY_TEXT=/not/a/link/input\n",
            library.display(),
            local.display(),
            target.display()
        );
        let mut expected = vec![
            run.environment.normalize_str(&library.to_string_lossy()),
            run.environment.normalize_str(&local.to_string_lossy()),
        ];
        expected.sort();
        assert_eq!(external::paths(&stdout, &run.environment), expected);
    }

    #[test]
    fn older_external_link_runs_do_not_match_the_new_action_namespace() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (run, _) = two_targets(dir.as_path());
        let prediction = prediction_with(Some(Vec::new()), true);
        let tools = ToolSnapshot::new();
        let old = run
            .action_key_as(
                b"kache-build-script-action-v4",
                &prediction,
                None,
                &tools,
                run.leftover_readers(),
            )
            .unwrap();
        let json = serde_json::json!({"version": 1, "directories": [], "empty_files": [], "stdout": "cargo:rustc-link-search=/missing/native\n", "stderr": ""});
        put_manifest(&run, &old, &json.to_string());
        let current = run.action_key_with(&prediction, None, &tools).unwrap();
        assert_ne!(current, old);
        assert!(run.store.get(&old).unwrap().is_some());
        assert!(run.store.get(&current).unwrap().is_none());
    }

    #[cfg(unix)]
    #[test]
    fn a_named_path_below_a_target_alias_is_keyed_when_it_resolves_outside_target() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (run, _) = two_targets(dir.as_path());
        let external = dir.as_path().join("native/lib");
        std::fs::create_dir_all(&external).unwrap();
        std::fs::write(external.join("native.a"), b"old").unwrap();
        let target = run.environment.target_roots().next().unwrap();
        let alias = target.join("external");
        std::os::unix::fs::symlink(&external, &alias).unwrap();
        let stdout = format!("cargo:rustc-link-search={}\n", alias.display());
        let mut prediction = prediction_with(Some(Vec::new()), true);
        prediction.external_link_inputs = external::paths(&stdout, &run.environment);
        assert_eq!(
            prediction.external_link_inputs,
            vec![run.environment.normalize_str(&alias.to_string_lossy())]
        );
        let first = run.action_key(&prediction).unwrap();
        std::fs::write(external.join("native.a"), b"new").unwrap();
        assert_ne!(run.action_key(&prediction).unwrap(), first);
    }

    #[test]
    fn a_cargo_directory_or_a_stderr_path_is_not_part_of_the_recorded_run() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (a, b) = two_targets(dir.as_path());
        let deps = dir.as_path().join("a/target/debug/deps");
        std::fs::create_dir_all(&deps).unwrap();
        std::fs::write(deps.join("libcargo.a"), b"not-ours").unwrap();
        let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        let stdout = format!(
            "cargo:rerun-if-changed=build.rs\ncargo:rustc-link-search=native={}\n",
            deps.display()
        );
        a.record(stdout.as_bytes(), b"", 5, after).unwrap();
        let prediction = b.prediction().unwrap().expect("naming deps still records");
        let meta = b
            .store
            .get(&b.action_key(&prediction).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(stored_manifest(&b, &meta).version, 1);
        b.restore(&meta).unwrap();
        assert!(
            !dir.as_path()
                .join("b/target/debug/deps/libcargo.a")
                .exists()
        );

        let (c, d) = two_targets(&dir.as_path().join("stderr"));
        let obj = dir.as_path().join("stderr/a/target/debug/gn_out/obj");
        std::fs::create_dir_all(&obj).unwrap();
        std::fs::write(obj.join("librusty_v8.a"), b"arch").unwrap();
        let stderr = format!("cargo:rustc-link-search={}\n", obj.display());
        c.record(
            b"cargo:rerun-if-changed=build.rs\n",
            stderr.as_bytes(),
            5,
            after,
        )
        .unwrap();
        let prediction = d.prediction().unwrap().unwrap();
        let meta = d
            .store
            .get(&d.action_key(&prediction).unwrap())
            .unwrap()
            .unwrap();
        assert!(
            meta.files
                .iter()
                .all(|file| !file.name.starts_with("outside/")),
            "stderr is not an instruction stream"
        );
        d.restore(&meta).unwrap();
        assert!(
            !dir.as_path()
                .join("stderr/b/target/debug/gn_out/obj/librusty_v8.a")
                .exists()
        );
    }

    fn put_manifest(run: &Run, key: &str, json: &str) -> EntryMeta {
        let path = run.environment.out_dir.join(MANIFEST_NAME);
        std::fs::write(&path, json).unwrap();
        run.store
            .put_with_compile_time_independent(
                key,
                CRATE_NAME,
                &["build-script".to_string()],
                &[],
                "",
                "",
                &[(path, MANIFEST_NAME.to_string())],
                "",
                "",
                0,
                crate::store::PutSource::Snapshot,
            )
            .unwrap();
        run.store.get(key).unwrap().unwrap()
    }

    /// Before 1.0, kache stored a script's link search into a directory
    /// beside `OUT_DIR` but not the files there (manifest versions 1 to 3).
    /// After `cargo clean` or in a new worktree, restoring that run made
    /// rustc search an empty directory. Today's key does not find such a
    /// run, so the script runs and is recorded with its files.
    #[test]
    fn a_run_recorded_without_its_outside_files_is_not_found() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (a, b) = two_targets(dir.as_path());
        let prediction = recorded_prediction(
            vec!["${KACHE_MANIFEST_DIR}/build.rs".to_string()],
            Vec::new(),
            false,
            Vec::new(),
            false,
        );
        let tools = a.tool_snapshot().unwrap();
        let before = a
            .action_key_as(
                b"kache-build-script-action-v1",
                &prediction,
                None,
                &tools,
                a.leftover_readers(),
            )
            .unwrap();
        put_manifest(
            &a,
            &before,
            r#"{"version":1,"directories":[],"empty_files":[],"stdout":"cargo:rustc-link-search=native=${KACHE_TARGET_DIR}/debug/gn_out/obj\n","stderr":""}"#,
        );
        assert!(
            b.store.get(&before).unwrap().is_some(),
            "the old run is stored"
        );
        let key = b.action_key_with(&prediction, None, &tools).unwrap();
        assert!(b.store.get(&key).unwrap().is_none());
    }

    /// A run with nothing outside `OUT_DIR`, no symlink and no rewritten text
    /// still records version 1, without the fields later versions added.
    #[test]
    fn a_version_one_manifest_restores_without_outside_fields_or_a_target_directory() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let out = dir.as_path().join("out");
        std::fs::create_dir(&out).unwrap();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment: environment(&out, &dir.as_path().join("pkg")),
            start: std::time::Instant::now(),
        };
        let meta = put_manifest(
            &run,
            "old",
            r#"{"version":1,"directories":["gen"],"empty_files":[],"stdout":"cargo:rustc-cfg=x\n","stderr":""}"#,
        );
        run.restore(&meta).unwrap();
        assert!(out.join("gen").is_dir());
    }

    #[test]
    fn a_manifest_version_outside_the_known_range_is_refused() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment: checkout_environment(
                &dir.as_path().join("target"),
                &dir.as_path().join("cargo"),
            ),
            start: std::time::Instant::now(),
        };
        for version in [0, 6] {
            let meta = put_manifest(
                &run,
                &format!("v{version}"),
                &format!(
                    r#"{{"version":{version},"directories":[],"empty_files":[],"stdout":"","stderr":""}}"#
                ),
            );
            let error = run.restore(&meta).unwrap_err().to_string();
            assert!(error.contains("unsupported"), "{error}");
        }
    }

    #[test]
    fn a_missing_outside_blob_is_not_replayed() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (a, b) = two_targets(dir.as_path());
        let obj = dir.as_path().join("a/target/debug/gn_out/obj");
        std::fs::create_dir_all(&obj).unwrap();
        std::fs::write(obj.join("librusty_v8.a"), b"arch").unwrap();
        let stdout = format!(
            "cargo:rerun-if-changed=build.rs\ncargo:rustc-link-search={}\n",
            obj.display()
        );
        let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        a.record(stdout.as_bytes(), b"", 5, after).unwrap();
        let prediction = b.prediction().unwrap().unwrap();
        let meta = b
            .store
            .get(&b.action_key(&prediction).unwrap())
            .unwrap()
            .unwrap();
        let archive = meta
            .files
            .iter()
            .find(|file| file.name == "outside/debug/gn_out/obj/librusty_v8.a")
            .unwrap();
        std::fs::remove_file(b.store.blob_path(&archive.hash)).unwrap();
        let error = b.restore(&meta).unwrap_err().to_string();
        assert!(error.contains("evicted"), "{error}");
        assert!(
            !dir.as_path()
                .join("b/target/debug/gn_out/obj/librusty_v8.a")
                .exists()
        );
    }

    #[test]
    fn an_outside_path_in_a_cargo_directory_or_above_the_target_is_not_restored() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config,
            binary_hash: "aaaa".to_string(),
            environment: checkout_environment(
                &dir.as_path().join("target"),
                &dir.as_path().join("cargo"),
            ),
            start: std::time::Instant::now(),
        };
        let manifest = |directories: &str| {
            format!(
                r#"{{"version":4,"directories":[],"empty_files":[],"stdout":"","stderr":"","outside_directories":[{directories}]}}"#
            )
        };
        let deps = put_manifest(&run, "deps", &manifest(r#""debug/deps/smuggled""#));
        let error = run.restore(&deps).unwrap_err().to_string();
        assert!(error.contains("debug/deps/smuggled"), "{error}");
        assert!(!dir.as_path().join("target/debug/deps/smuggled").exists());

        let escape = put_manifest(&run, "escape", &manifest(r#""../escape""#));
        let error = run.restore(&escape).unwrap_err().to_string();
        assert!(error.contains("../escape"), "{error}");
        assert!(!dir.as_path().join("escape").exists());
    }

    #[cfg(unix)]
    #[test]
    fn an_outside_symlink_that_leaves_its_tree_is_not_recorded() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (a, _) = two_targets(dir.as_path());
        let obj = dir.as_path().join("a/target/debug/gn_out/obj");
        std::fs::create_dir_all(&obj).unwrap();
        std::fs::write(obj.join("librusty_v8.so.1"), b"so").unwrap();
        std::os::unix::fs::symlink("/usr/lib/libz.so", obj.join("escape")).unwrap();
        let stdout = format!(
            "cargo:rerun-if-changed=build.rs\ncargo:rustc-link-search={}\n",
            obj.display()
        );
        let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        let error = a
            .record(stdout.as_bytes(), b"", 5, after)
            .unwrap_err()
            .to_string();
        assert!(error.contains("escape"), "{error}");
        assert!(a.prediction().unwrap().is_none(), "the run was not stored");
    }

    #[cfg(unix)]
    #[test]
    fn an_outside_symlink_inside_its_tree_is_restored() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let (a, b) = two_targets(dir.as_path());
        let obj = dir.as_path().join("a/target/debug/gn_out/obj");
        std::fs::create_dir_all(&obj).unwrap();
        std::fs::write(obj.join("librusty_v8.so.1"), b"so").unwrap();
        std::os::unix::fs::symlink("librusty_v8.so.1", obj.join("librusty_v8.so")).unwrap();
        let stdout = format!(
            "cargo:rerun-if-changed=build.rs\ncargo:rustc-link-search={}\n",
            obj.display()
        );
        let after = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        a.record(stdout.as_bytes(), b"", 5, after).unwrap();
        let prediction = b.prediction().unwrap().unwrap();
        let meta = b
            .store
            .get(&b.action_key(&prediction).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(stored_manifest(&b, &meta).version, 4);
        b.restore(&meta).unwrap();
        let link = dir
            .as_path()
            .join("b/target/debug/gn_out/obj/librusty_v8.so");
        assert_eq!(
            std::fs::read_link(&link).unwrap(),
            Path::new("librusty_v8.so.1")
        );
        assert_eq!(std::fs::read(&link).unwrap(), b"so");
    }

    /// `d/a -> ..` and `d/a/c -> ../x` each stay inside when every directory
    /// above them is real, but the second, created through the first, is
    /// `out/c -> ../x`. Recording never descends through a link, so only a
    /// tampered manifest holds such a pair.
    #[cfg(unix)]
    #[test]
    fn a_link_under_a_restored_link_is_refused() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let environment =
            checkout_environment(&dir.as_path().join("target"), &dir.as_path().join("cargo"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config: config.clone(),
            binary_hash: "aaaa".to_string(),
            environment,
            start: std::time::Instant::now(),
        };
        let link = |name: &str, target: &str| Symlink {
            name: name.into(),
            target: target.into(),
        };
        let manifest = Manifest {
            version: 3,
            directories: vec!["d".into()],
            empty_files: Vec::new(),
            stdout: String::new(),
            stderr: String::new(),
            rewritten: Vec::new(),
            leftovers: Vec::new(),
            symlinks: vec![link("d/a", ".."), link("d/a/c", "../x")],
            rooted_symlinks: Vec::new(),
            outside_directories: Vec::new(),
            outside_empty_files: Vec::new(),
            outside_symlinks: Vec::new(),
        };
        let manifest_path = dir.as_path().join(MANIFEST_NAME);
        std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        run.store
            .put_with_compile_time_independent(
                "tampered",
                CRATE_NAME,
                &["build-script".to_string()],
                &[],
                "",
                "",
                &[(manifest_path, MANIFEST_NAME.to_string())],
                "",
                "",
                0,
                crate::store::PutSource::Snapshot,
            )
            .unwrap();
        let meta = run.store.get("tampered").unwrap().unwrap();

        let error = run.restore(&meta).unwrap_err().to_string();
        assert!(error.contains("d/a/c"), "{error}");
        let out = &run.environment.out_dir;
        assert!(std::fs::symlink_metadata(out.join("c")).is_err());
        assert!(std::fs::symlink_metadata(out.parent().unwrap().join("x")).is_err());
    }

    #[test]
    fn a_link_stays_inside_only_by_leading_climbs_within_its_depth() {
        let inside =
            |link: &str, target: &str| link_stays_inside(Path::new(link), Path::new(target));
        assert!(inside("libz.so", "libz.so.1"));
        assert!(inside("libz.so", "./libz.so.1"));
        assert!(inside("lib/libz.so", "../include/z.h"));
        assert!(inside("lib/libz.so", "libz.so.1"));
        assert!(inside("a/b/l", "../c"));
        assert!(inside("a/b/l", "../../c"));
        assert!(!inside("libz.so", "../libz.so.1"), "above the root");
        assert!(!inside("lib/libz.so", "../../libz.so.1"));
        assert!(!inside("lib/libz.so", "/usr/lib/libz.so.1"), "absolute");
        assert!(
            !inside("lib/libz.so", "sub/../x"),
            "a climb after a name could leave through a linked directory"
        );
        assert!(!inside("", "x"), "the root itself");
    }

    #[cfg(unix)]
    #[test]
    fn out_dir_symlinks_that_leave_it_are_not_recorded_or_restored() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        std::fs::create_dir_all(out.join("lib")).unwrap();
        std::fs::write(out.join("lib/libz.so.1"), "so").unwrap();
        std::os::unix::fs::symlink("libz.so.1", out.join("lib/libz.so")).unwrap();
        let contents = collect_out_dir(&out).unwrap();
        assert_eq!(contents.symlinks.len(), 1);
        assert_eq!(contents.symlinks[0].name, "lib/libz.so");
        assert_eq!(contents.symlinks[0].target, "libz.so.1");

        for target in ["/usr/lib/libz.so.1", "../../libz.so.1"] {
            let link = out.join("lib/escape");
            std::os::unix::fs::symlink(target, &link).unwrap();
            let error = collect_out_dir(&out).err().expect(target).to_string();
            assert!(error.contains("lib/escape"), "{error}");
            std::fs::remove_file(&link).unwrap();
        }

        let restored = dir.path().join("restored");
        std::fs::create_dir(&restored).unwrap();
        let symlink = |name: &str, target: &str| Symlink {
            name: name.into(),
            target: target.into(),
        };
        assert!(restore_symlink(&restored, &symlink("up", "../x")).is_err());
        assert!(restore_symlink(&restored, &symlink("../up", "x")).is_err());
        assert!(std::fs::symlink_metadata(restored.join("up")).is_err());
        restore_symlink(&restored, &symlink("libz.so", "libz.so.1")).unwrap();
        assert_eq!(
            std::fs::read_link(restored.join("libz.so")).unwrap(),
            Path::new("libz.so.1")
        );
    }

    /// A `links` dependency that exports a directory outside the target
    /// (libz-sys with the system zlib hands down `/usr/include`) is hashed
    /// as bytes, as before #1238: its path-keyed memo then serves every
    /// checkout, where a memo salted by the target directory would miss and
    /// re-read the whole tree.
    #[test]
    fn a_links_dependency_outside_the_target_is_keyed_by_its_bytes() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        let prediction = prediction_with(Some(Vec::new()), true);
        let system = dir.as_path().join("usr/include");
        std::fs::create_dir_all(&system).unwrap();
        let a_target = dir.as_path().join("a/target");
        std::fs::write(
            system.join("zlib.pc"),
            format!("prefix={}/debug\n", a_target.display()),
        )
        .unwrap();
        let key_in = |target: &Path| {
            let run = Run {
                store: Store::open(&config).unwrap(),
                config: config.clone(),
                binary_hash: "aaaa".to_string(),
                environment: checkout_environment(target, &dir.as_path().join("cargo")),
                start: std::time::Instant::now(),
            };
            assert!(!run.environment.within_target_dir(&system));
            assert!(
                run.environment
                    .within_target_dir(&target.join("debug/build/z-1/out"))
            );
            let mut run = run;
            run.environment.dependency_roots = outside::dependency_roots([(
                "DEP_KT_INCLUDE".into(),
                system.clone().into_os_string(),
            )]);
            // SAFETY: the process-state lock serialises environment edits.
            unsafe { std::env::set_var("DEP_KT_INCLUDE", &system) };
            let key = run.action_key(&prediction).unwrap();
            unsafe { std::env::remove_var("DEP_KT_INCLUDE") };
            key
        };
        assert_eq!(
            key_in(&a_target),
            key_in(&dir.as_path().join("b/target")),
            "the same bytes key the same from any checkout"
        );
    }

    /// 0.23.0 started kache through a `/bin/sh` launcher, and dash drops a
    /// variable such as `DEP_TAURI_CORE:WINDOW__…_PATH`. A run recorded
    /// without it must stay out of reach of a run that sees it, so a store
    /// written by 0.23.0 needs no migration: those entries miss and age out.
    #[test]
    fn a_run_that_could_not_see_a_links_key_is_never_restored_for_one_that_can() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config: config.clone(),
            binary_hash: "aaaa".to_string(),
            environment: environment(&dir.path().join("out"), &dir.path().join("pkg")),
            start: std::time::Instant::now(),
        };
        let prediction = Prediction {
            version: PREDICTION_SCHEMA,
            inputs: Vec::new(),
            env: Vec::new(),
            external_link_inputs: Vec::new(),
            default_package: false,
            portable_out_dir: true,
            embedded_roots: None,
            rewrites_text: false,
            leftover_roots: Vec::new(),
        };
        const NAME: &str = "DEP_KT_CORE:WINDOW__CORE_PLUGIN___PERMISSION_FILES_PATH";
        // SAFETY: the process-state lock serialises environment edits.
        unsafe { std::env::remove_var(NAME) };
        let stripped = run.action_key(&prediction).unwrap();
        let files = dir.path().join("permission-files");
        std::fs::write(&files, "[]").unwrap();
        unsafe { std::env::set_var(NAME, &files) };
        let complete = run.action_key(&prediction).unwrap();
        unsafe { std::env::remove_var(NAME) };
        assert_ne!(
            stripped, complete,
            "a DEP_ key that is not a shell identifier is part of the action key"
        );
    }

    /// The action keys of one run for each inherited `ZERO_AR_DATE`.
    fn zero_ar_date_keys<const N: usize>(values: [Option<&str>; N]) -> [String; N] {
        // The key still reads Cargo's variables, which other tests edit
        // under this lock.
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let run = Run {
            store: Store::open(&config).unwrap(),
            config: config.clone(),
            binary_hash: "aaaa".to_string(),
            environment: environment(&dir.path().join("out"), &dir.path().join("pkg")),
            start: std::time::Instant::now(),
        };
        let prediction = Prediction {
            version: PREDICTION_SCHEMA,
            inputs: Vec::new(),
            env: Vec::new(),
            external_link_inputs: Vec::new(),
            default_package: false,
            portable_out_dir: true,
            embedded_roots: None,
            rewrites_text: false,
            leftover_roots: Vec::new(),
        };
        values.map(|value| {
            run.action_key_with(
                &prediction,
                value.map(Into::into),
                &run.tool_snapshot().unwrap(),
            )
            .unwrap()
        })
    }

    /// Apple `ar` stamps member dates unless `ZERO_AR_DATE` is set, so on
    /// macOS the value a script runs with keys its run. Unset runs as `1`,
    /// and a run under a user's `0` is not restored for the default.
    #[cfg(target_os = "macos")]
    #[test]
    fn zero_ar_date_keys_build_script_runs_on_macos() {
        let [unset, one, zero] = zero_ar_date_keys([None, Some("1"), Some("0")]);
        assert_eq!(unset, one, "an unset ZERO_AR_DATE runs as 1");
        assert_ne!(unset, zero, "a different ZERO_AR_DATE is a different run");
    }

    /// Elsewhere the variable changes nothing a script writes, so it leaves
    /// the keys as they were.
    #[cfg(not(target_os = "macos"))]
    #[test]
    fn zero_ar_date_leaves_build_script_keys_alone_off_macos() {
        let [unset, one, zero] = zero_ar_date_keys([None, Some("1"), Some("0")]);
        assert_eq!(unset, one);
        assert_eq!(unset, zero);
    }

    #[test]
    fn input_digests_are_bounded_and_refuse_symlink_cycles() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("src");
        std::fs::create_dir(&root).unwrap();
        for i in 0..5 {
            std::fs::write(root.join(format!("{i}.c")), "int x;").unwrap();
        }
        let hasher = crate::cache_key::FileHasher::new();
        let mut budget = 3;
        assert!(
            input_state(&root, &[], &hasher, &mut budget, 0).is_err(),
            "six entries exceed a budget of three"
        );
        let mut budget = 100;
        assert!(input_state(&root, &[], &hasher, &mut budget, 0).is_ok());
        assert_eq!(budget, 94, "every entry costs one");
        #[cfg(unix)]
        {
            let a = dir.path().join("a");
            let b = dir.path().join("b");
            std::os::unix::fs::symlink(&b, &a).unwrap();
            std::os::unix::fs::symlink(&a, &b).unwrap();
            let mut budget = 1000;
            let error = input_state(&a, &[], &hasher, &mut budget, 0).unwrap_err();
            assert!(
                error.to_string().contains("symlink cycle"),
                "the cycle is named before the budget runs out: {error:#}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn declarations_follow_cargo_rerun_rules() {
        let env = environment(Path::new("/t/build/pkg-1/out"), Path::new("/src/pkg"));
        let (inputs, names, default) = parse_declarations(
            "cargo:rerun-if-changed=build.rs\ncargo::rerun-if-env-changed=FOO\ncargo:rustc-link-lib=z\n",
            &env,
        )
        .unwrap();
        assert_eq!(inputs, ["${KACHE_MANIFEST_DIR}/build.rs"]);
        assert_eq!(names, ["FOO"]);
        assert!(!default);

        let (inputs, names, default) = parse_declarations("cargo:rustc-cfg=x\n", &env).unwrap();
        assert_eq!(inputs, ["${KACHE_MANIFEST_DIR}"]);
        assert!(names.is_empty());
        assert!(default);

        assert!(parse_declarations("cargo:rerun-if-changed=\n", &env).is_none());
        assert!(
            parse_declarations("cargo:rerun-if-changed=/t/build/pkg-1/out/gen.rs\n", &env)
                .is_none()
        );
    }

    /// The unit name Cargo gives package `x`, which a leftover mark needs.
    const LEFTOVER_UNIT: &str = "x-0123456789abcdef";

    /// A run of package `x` in Cargo's unit [`LEFTOVER_UNIT`] under `target`.
    fn leftover_run(dir: &Path, config: &Config, target: &str) -> Run {
        let environment = unit_environment(&dir.join(target), &dir.join("cargo"), LEFTOVER_UNIT);
        std::fs::write(environment.manifest_dir.join("build.rs"), "fn main() {}").unwrap();
        filetime::set_file_mtime(
            environment.manifest_dir.join("build.rs"),
            filetime::FileTime::from_unix_time(1_700_000_000, 0),
        )
        .unwrap();
        Run {
            store: Store::open(config).unwrap(),
            config: config.clone(),
            binary_hash: "aaaa".to_string(),
            environment,
            start: std::time::Instant::now(),
        }
    }

    /// What a configure step leaves: its own directory beside a system tool.
    fn makefile(out: &Path) -> String {
        format!(
            "abs_objroot := {}/build\nCC := /usr/bin/cc\n",
            out.display()
        )
    }

    /// Record the run of a script that left a `Makefile` in `run`'s OUT_DIR.
    fn record_with_makefile(run: &Run) {
        let out = &run.environment.out_dir;
        std::fs::create_dir_all(out.join("build")).unwrap();
        std::fs::write(out.join("build/Makefile"), makefile(out)).unwrap();
        std::fs::write(out.join("build/libx.a"), b"!<arch>\n\0object").unwrap();
        let after_the_run = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        run.record(b"cargo:rerun-if-changed=build.rs\n", b"", 9, after_the_run)
            .unwrap();
    }

    #[test]
    fn text_that_names_other_paths_is_rooted_but_not_exact() {
        let env = environment(Path::new("/t/build/pkg-1/out"), Path::new("/src/pkg"));
        assert_eq!(
            env.rooted_text(b"prefix=/t/build/pkg-1/out\n"),
            Some(RootedText::Exact(b"prefix=${KACHE_OUT_DIR}\n".to_vec()))
        );
        let mixed = b"prefix=/t/build/pkg-1/out\nCC=/usr/bin/cc\n";
        assert_eq!(
            env.rooted_text(mixed),
            Some(RootedText::Mixed(
                b"prefix=${KACHE_OUT_DIR}\nCC=/usr/bin/cc\n".to_vec()
            ))
        );
        assert_eq!(env.rewrite_text(mixed), None);
        // No root, a root that is not a whole path, binary, and text that
        // already holds a placeholder: none of them can be written back.
        for unrooted in [
            b"CC=/usr/bin/cc\n".as_slice(),
            b"see /t/build/pkg-1/out2 and /usr/bin/cc\n",
            b"prefix=/t/build/pkg-1/out\0/usr/bin/cc",
            b"prefix=/t/build/pkg-1/out ${KACHE_OUT_DIR} /usr/bin/cc\n",
        ] {
            assert_eq!(env.rooted_text(unrooted), None);
        }
    }

    /// A leftover is stored rewritten and its roots are kept apart from the
    /// ones that bind the result. Outside `OUT_DIR`, where every recorded
    /// file is a link input, the same text binds.
    #[test]
    fn a_leftover_is_rewritten_and_its_roots_are_recorded_apart() {
        let dir = tempfile::tempdir().unwrap();
        let env = unit_environment(
            &dir.path().join("target"),
            &dir.path().join("cargo"),
            LEFTOVER_UNIT,
        );
        let out = env.out_dir.clone();
        let classify = |name: &str, contents: &[u8]| {
            let file = out.join("file");
            std::fs::write(&file, contents).unwrap();
            let staging = tempfile::tempdir().unwrap();
            let roots = env
                .classify_outputs(vec![(file, name.into())], staging.path())
                .unwrap();
            let stored = std::fs::read(&roots.files[0].0).unwrap();
            (roots, stored)
        };

        let (roots, stored) = classify("out/build/Makefile", makefile(&out).as_bytes());
        assert_eq!(
            String::from_utf8(stored).unwrap(),
            "abs_objroot := ${KACHE_OUT_DIR}/build\nCC := /usr/bin/cc\n"
        );
        assert_eq!(roots.rewritten, ["out/build/Makefile"]);
        assert_eq!(roots.leftovers, ["out/build/Makefile"]);
        assert_eq!(
            roots.leftover_roots,
            ["${KACHE_OUT_DIR}", "${KACHE_TARGET_DIR}"]
        );
        assert!(roots.embedded.is_empty());

        let (roots, stored) = classify("debug/gn_out/Makefile", makefile(&out).as_bytes());
        assert_eq!(String::from_utf8(stored).unwrap(), makefile(&out));
        assert!(roots.rewritten.is_empty() && roots.leftovers.is_empty());
        assert!(roots.leftover_roots.is_empty());
        assert_eq!(roots.embedded, ["${KACHE_OUT_DIR}", "${KACHE_TARGET_DIR}"]);

        // A path in the checkout beside the target directory binds the run.
        let checkout = dir.path().join("vendor/x.c");
        let sibling = format!("{}CFLAGS := -I{}\n", makefile(&out), checkout.display());
        let (roots, stored) = classify("out/build/Makefile", sibling.as_bytes());
        assert_eq!(String::from_utf8(stored).unwrap(), sibling);
        assert!(roots.leftovers.is_empty() && roots.rewritten.is_empty());
        assert_eq!(
            roots.embedded,
            [
                CHECKOUT_PLACEHOLDER,
                "${KACHE_OUT_DIR}",
                "${KACHE_TARGET_DIR}"
            ]
        );

        // Text every path of which starts at a root is no leftover.
        let exact = format!("prefix={}\n", out.display());
        let (roots, _) = classify("out/x.pc", exact.as_bytes());
        assert_eq!(roots.rewritten, ["out/x.pc"]);
        assert!(roots.leftovers.is_empty() && roots.leftover_roots.is_empty());
    }

    #[test]
    fn a_checkout_path_stays_bound_when_cargo_uses_an_external_target_dir() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("checkout");
        let package = workspace.join("pkg");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(
            workspace.join("Cargo.toml"),
            "[workspace]\nmembers = [\"pkg\"]\n",
        )
        .unwrap();
        let mut environment = unit_environment(
            &dir.path().join("vol/target"),
            &dir.path().join("cargo"),
            LEFTOVER_UNIT,
        );
        environment.manifest_dir = package;
        let output = environment.out_dir.join("Makefile");
        std::fs::write(
            &output,
            format!(
                "{}CFLAGS := -I{}\n",
                makefile(&environment.out_dir),
                workspace.join("vendor/include").display()
            ),
        )
        .unwrap();
        let staging = tempfile::tempdir().unwrap();
        let roots = environment
            .classify_outputs(vec![(output, "out/Makefile".into())], staging.path())
            .unwrap();
        assert!(roots.leftovers.is_empty());
        assert!(roots.embedded.iter().any(|root| root == "${KACHE_OUT_DIR}"));
    }

    #[test]
    fn a_target_parent_is_known_without_a_workspace_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("checkout/target");
        let cargo_home = dir.path().join("shared/cargo");
        let environment = unit_environment(&target, &cargo_home, LEFTOVER_UNIT);
        let checkout_input = dir.path().join("checkout/vendor/include");
        let shared_input = dir.path().join("shared/sdk/include");
        assert!(environment.names_checkout(checkout_input.as_os_str().as_encoded_bytes(), &[]));
        assert!(!environment.names_checkout(shared_input.as_os_str().as_encoded_bytes(), &[]));
    }

    /// A root that another recorded file binds the result to is not listed
    /// again for the leftovers.
    #[test]
    fn a_root_a_bound_file_spells_is_not_a_leftover_root() {
        let dir = tempfile::tempdir().unwrap();
        let env = unit_environment(
            &dir.path().join("target"),
            &dir.path().join("cargo"),
            LEFTOVER_UNIT,
        );
        let out = env.out_dir.clone();
        std::fs::write(out.join("Makefile"), makefile(&out)).unwrap();
        let object = [b"\x7fELF\0".as_slice(), out.as_os_str().as_encoded_bytes()].concat();
        std::fs::write(out.join("x.o"), object).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let roots = env
            .classify_outputs(
                vec![
                    (out.join("Makefile"), "out/Makefile".into()),
                    (out.join("x.o"), "out/x.o".into()),
                ],
                staging.path(),
            )
            .unwrap();
        assert_eq!(roots.leftovers, ["out/Makefile"]);
        assert_eq!(roots.embedded, ["${KACHE_OUT_DIR}", "${KACHE_TARGET_DIR}"]);
        assert!(roots.leftover_roots.is_empty());
    }

    /// The case the leftovers exist for: a configure step's `Makefile` does
    /// not keep a run from restoring in another target directory, where it
    /// names that directory.
    #[test]
    fn a_run_with_an_unread_leftover_restores_under_another_out_dir() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        // SAFETY: the process-state lock serialises environment edits.
        unsafe { std::env::set_var("CARGO_PKG_NAME", "x") };
        let a = leftover_run(dir.as_path(), &config, "a/target");
        record_with_makefile(&a);
        let noted = |run: &Run| {
            let note = run
                .environment
                .out_dir
                .parent()
                .unwrap()
                .join(".kache-leftovers");
            std::fs::read_to_string(note).unwrap()
        };
        assert!(noted(&a).contains("\"origin\":\"own\""), "{}", noted(&a));
        assert!(noted(&a).contains("\"files\":[\"build/Makefile\"]"));
        assert!(noted(&a).contains(&format!("\"unit\":\"{LEFTOVER_UNIT}\"")));

        let b = leftover_run(dir.as_path(), &config, "b/target");
        let prediction = b.prediction().unwrap().expect("recorded declarations");
        assert_eq!(prediction.embedded_roots, Some(Vec::new()));
        assert_eq!(
            prediction.leftover_roots,
            ["${KACHE_OUT_DIR}", "${KACHE_TARGET_DIR}"]
        );
        assert!(!prediction.portable_out_dir && prediction.rewrites_text);
        let meta = b
            .store
            .get(&b.action_key(&prediction).unwrap())
            .unwrap()
            .expect("the same key in another target directory");
        assert_eq!(stored_manifest(&b, &meta).leftovers, ["out/build/Makefile"]);
        b.restore(&meta).unwrap();
        let out = &b.environment.out_dir;
        assert_eq!(
            std::fs::read_to_string(out.join("build/Makefile")).unwrap(),
            makefile(out)
        );
        assert!(
            noted(&b).contains("\"origin\":\"relocated\""),
            "{}",
            noted(&b)
        );

        // A kache that does not know leftovers computes another key.
        let mut older = prediction.clone();
        older.leftover_roots.clear();
        assert_ne!(
            b.action_key(&older).unwrap(),
            b.action_key(&prediction).unwrap()
        );
        unsafe { std::env::remove_var("CARGO_PKG_NAME") };
    }

    /// Once a later unit reads the leftover, the run is bound to its
    /// `OUT_DIR` again: another target directory misses and runs the script.
    /// A reader of the copy restored before that is stopped.
    #[test]
    fn a_leftover_something_reads_binds_the_run_to_its_out_dir() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        // SAFETY: the process-state lock serialises environment edits.
        unsafe { std::env::set_var("CARGO_PKG_NAME", "x") };
        let a = leftover_run(dir.as_path(), &config, "a/target");
        record_with_makefile(&a);
        let b = leftover_run(dir.as_path(), &config, "b/target");
        let prediction = b.prediction().unwrap().expect("recorded declarations");
        let unread = b.action_key(&prediction).unwrap();
        assert_eq!(a.action_key(&prediction).unwrap(), unread);
        b.restore(&b.store.get(&unread).unwrap().unwrap()).unwrap();

        // A dependent's build script is handed the restored tree.
        let error =
            leftovers::observe(&config.cache_dir, [b.environment.out_dir.as_path()]).unwrap_err();
        assert!(error.is::<leftovers::RelocatedLeftoverRead>());
        // One that reads the script's own leftover goes on.
        leftovers::observe(
            &config.cache_dir,
            [a.environment.out_dir.join("build/Makefile").as_path()],
        )
        .unwrap();

        let (key_a, key_b) = (
            a.action_key(&prediction).unwrap(),
            b.action_key(&prediction).unwrap(),
        );
        assert_ne!(key_a, key_b, "each OUT_DIR has its own key");
        for key in [&key_a, &key_b] {
            assert_ne!(*key, unread);
            assert!(b.store.get(key).unwrap().is_none(), "the script runs");
        }
        // The run recorded now restores where it was recorded, and only
        // there. Its leftovers are the script's own, so their reader goes on.
        std::fs::remove_dir_all(&b.environment.out_dir).unwrap();
        std::fs::create_dir_all(&b.environment.out_dir).unwrap();
        record_with_makefile(&b);
        let prediction = b.prediction().unwrap().unwrap();
        let bound = b
            .store
            .get(&b.action_key(&prediction).unwrap())
            .unwrap()
            .expect("the run restores under its own OUT_DIR");
        b.restore(&bound).unwrap();
        assert_eq!(
            std::fs::read_to_string(b.environment.out_dir.join("build/Makefile")).unwrap(),
            makefile(&b.environment.out_dir)
        );
        leftovers::observe(&config.cache_dir, [b.environment.out_dir.as_path()]).unwrap();
        assert!(
            a.store
                .get(&a.action_key(&prediction).unwrap())
                .unwrap()
                .is_none()
        );
        unsafe { std::env::remove_var("CARGO_PKG_NAME") };
    }

    #[test]
    fn a_new_reader_does_not_change_an_in_progress_lookup() {
        // The key folds Cargo's variables, which other tests change.
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let run = leftover_run(dir.path(), &config, "target");
        let mut prediction = prediction_with(Some(Vec::new()), false);
        prediction.leftover_roots = vec!["${KACHE_OUT_DIR}".to_string()];
        leftovers::note(
            &run.environment.out_dir,
            LEFTOVER_UNIT,
            "x",
            leftovers::Origin::Own,
            vec!["Makefile".into()],
        )
        .unwrap();
        let snapshot = leftovers::readers(&config.cache_dir, LEFTOVER_UNIT);
        let before = run.action_key_for(&prediction, snapshot).unwrap();

        leftovers::observe(&config.cache_dir, [run.environment.out_dir.as_path()]).unwrap();
        let current = leftovers::readers(&config.cache_dir, LEFTOVER_UNIT);
        assert_eq!(current, leftovers::Readers::Seen);
        assert_eq!(before, run.action_key_for(&prediction, snapshot).unwrap());
        assert_ne!(before, run.action_key_for(&prediction, current).unwrap());
    }

    /// Where no reader could be noticed, a leftover binds from the start: an
    /// `OUT_DIR` outside Cargo's layout has no mark, and a build image shares
    /// runs with workers whose marks this one cannot see.
    #[test]
    fn a_leftover_binds_where_its_readers_cannot_be_watched() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let mut config = crate::test_support::test_config(dir.as_path().join("cache"));
        // SAFETY: the process-state lock serialises environment edits.
        unsafe { std::env::set_var("CARGO_PKG_NAME", "x") };
        let mut prediction = prediction_with(Some(Vec::new()), false);
        prediction.leftover_roots = vec!["${KACHE_OUT_DIR}".to_string()];
        let keys = |config: &Config, unit: &str| {
            ["a/target", "b/target"].map(|target| {
                Run {
                    store: Store::open(config).unwrap(),
                    config: config.clone(),
                    binary_hash: "aaaa".to_string(),
                    environment: unit_environment(
                        &dir.as_path().join(target),
                        &dir.as_path().join("cargo"),
                        unit,
                    ),
                    start: std::time::Instant::now(),
                }
                .action_key(&prediction)
                .unwrap()
            })
        };
        let [a, b] = keys(&config, LEFTOVER_UNIT);
        assert_eq!(a, b, "a unit Cargo names shares its unread leftovers");
        let [a, b] = keys(&config, "x-1");
        assert_ne!(a, b, "no unit name, no mark");
        // Another package's unit is not this run's.
        let [a, b] = keys(&config, "y-0123456789abcdef");
        assert_ne!(a, b);
        config.build_script_image = Some("image".to_string());
        let [a, b] = keys(&config, LEFTOVER_UNIT);
        assert_ne!(a, b, "a shared image");
        unsafe { std::env::remove_var("CARGO_PKG_NAME") };
    }

    /// A run that leaves no leftover removes the note of one that did, and a
    /// note that cannot be written fails the restore it belongs to.
    #[test]
    fn a_note_follows_the_run_that_filled_the_out_dir() {
        let mut lock = crate::test_support::process_state_test_lock();
        let dir = lock.enter();
        let config = crate::test_support::test_config(dir.as_path().join("cache"));
        // SAFETY: the process-state lock serialises environment edits.
        unsafe { std::env::set_var("CARGO_PKG_NAME", "x") };
        let a = leftover_run(dir.as_path(), &config, "a/target");
        record_with_makefile(&a);
        let note = |run: &Run| {
            run.environment
                .out_dir
                .parent()
                .unwrap()
                .join(".kache-leftovers")
        };
        assert!(note(&a).is_file());

        let b = leftover_run(dir.as_path(), &config, "b/target");
        let prediction = b.prediction().unwrap().unwrap();
        let meta = b
            .store
            .get(&b.action_key(&prediction).unwrap())
            .unwrap()
            .unwrap();
        // The note's place is taken by a directory: it cannot be written.
        std::fs::create_dir_all(note(&b).join("taken")).unwrap();
        assert!(b.restore(&meta).is_err());
        assert!(
            directory_is_empty(&b.environment.out_dir),
            "a restore without its note is undone"
        );
        std::fs::remove_dir_all(note(&b)).unwrap();
        b.restore(&meta).unwrap();
        assert!(note(&b).is_file());

        // The next run in A leaves nothing behind.
        std::fs::remove_file(a.environment.out_dir.join("build/Makefile")).unwrap();
        std::fs::write(a.environment.manifest_dir.join("build.rs"), "fn main() { }").unwrap();
        let after_the_run = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        a.record(b"cargo:rerun-if-changed=build.rs\n", b"", 9, after_the_run)
            .unwrap();
        assert!(!note(&a).exists());
        unsafe { std::env::remove_var("CARGO_PKG_NAME") };
    }

    #[test]
    fn output_roots_round_trip_through_placeholders() {
        let env = environment(Path::new("/t/build/pkg-1/out"), Path::new("/t"));
        let text = "cargo:rustc-link-search=native=/t/build/pkg-1/out/build\ncargo:root=/t\n";
        let normalized = env.normalize_str(text);
        assert_eq!(
            normalized,
            "cargo:rustc-link-search=native=${KACHE_OUT_DIR}/build\ncargo:root=${KACHE_MANIFEST_DIR}\n"
        );
        assert_eq!(env.denormalize_str(&normalized), text);
    }

    #[test]
    fn target_dir_is_recovered_from_out_dir() {
        assert_eq!(
            target_dir(Path::new("/w/target/debug/build/pkg-1/out")),
            Some(PathBuf::from("/w/target"))
        );
        assert_eq!(
            target_dir(Path::new("/w/target/debug/build/pkg/0123456789abcdef/out")),
            Some(PathBuf::from("/w/target")),
            "Cargo 1.100's per-unit layout"
        );
        assert_eq!(target_dir(Path::new("/w/other/pkg-1/out")), None);
    }

    #[test]
    fn input_state_tracks_content_names_and_absence() {
        let dir = tempfile::tempdir().unwrap();
        let hasher = crate::cache_key::FileHasher::new();
        let mut budget = 100;
        let root = dir.path().join("src");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("a.c"), "int a;").unwrap();
        let first = input_state(&root, &[], &hasher, &mut budget, 0).unwrap();
        std::fs::write(root.join("a.c"), "int b;").unwrap();
        let changed = input_state(&root, &[], &hasher, &mut budget, 0).unwrap();
        assert_ne!(first, changed);
        std::fs::write(root.join("a.c"), "int a;").unwrap();
        assert_eq!(
            first,
            input_state(&root, &[], &hasher, &mut budget, 0).unwrap()
        );
        std::fs::write(root.join("b.c"), "").unwrap();
        assert_ne!(
            first,
            input_state(&root, &[], &hasher, &mut budget, 0).unwrap()
        );
        std::fs::remove_file(root.join("b.c")).unwrap();
        let excluded = vec![root.join("target")];
        std::fs::create_dir(root.join("target")).unwrap();
        std::fs::write(root.join("target/x"), "x").unwrap();
        assert_eq!(
            first,
            input_state(&root, &excluded, &hasher, &mut budget, 0).unwrap()
        );
        assert_eq!(
            input_state(&root.join("missing"), &[], &hasher, &mut budget, 0).unwrap(),
            "missing"
        );
    }

    #[test]
    fn out_dir_collection_separates_empty_files_and_directories() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        std::fs::create_dir_all(out.join("build/sub")).unwrap();
        std::fs::write(out.join("build/a.o"), "obj").unwrap();
        std::fs::write(out.join("empty"), "").unwrap();
        let contents = collect_out_dir(&out).unwrap();
        assert_eq!(
            contents
                .files
                .iter()
                .map(|(_, name)| name.as_str())
                .collect::<Vec<_>>(),
            ["out/build/a.o"]
        );
        assert_eq!(contents.directories, ["build", "build/sub"]);
        assert_eq!(contents.empty_files.len(), 1);
        assert_eq!(contents.empty_files[0].name, "empty");
        assert!(checked_relative("../x").is_err());
        assert!(checked_relative("/x").is_err());
        assert!(checked_relative("a/b").is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn a_tree_digest_is_memoised_by_its_stamp_and_forgets_on_change() {
        use crate::tree_stamp::TreeStamp;
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        // SAFETY: the process-state lock serialises environment edits.
        unsafe { std::env::set_var("KACHE_CACHE_DIR", &cache) };
        let root = dir.path().join("lib");
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(root.join("src/a.c"), "int a;").unwrap();
        let hasher = crate::cache_key::FileHasher::new();
        let mut budget = 100;

        // Just written: the tree has not settled, so nothing is memoised.
        let stamp = tree_stamp(&root, &[], 100).unwrap();
        let digest = input_state(&root, &[], &hasher, &mut budget, 0).unwrap();
        assert!(tree_digest_memo(&root, None, &stamp.digest).is_none());
        assert!(!stamp.settled_at(std::time::SystemTime::now()));
        assert!(stamp.settled_at(std::time::SystemTime::now() + TreeStamp::SETTLE));

        // Age the tree past the settle window, then the memo takes.
        let old = filetime::FileTime::from_unix_time(1_000_000_000, 0);
        for entry in [root.join("src/a.c"), root.join("src"), root.clone()] {
            filetime::set_file_mtime(&entry, old).unwrap();
        }
        let settled = tree_stamp(&root, &[], 100).unwrap();
        assert!(settled.settled_at(std::time::SystemTime::now()));
        assert_eq!(
            input_state(&root, &[], &hasher, &mut budget, 0).unwrap(),
            digest
        );
        assert_eq!(
            tree_digest_memo(&root, None, &settled.digest).as_deref(),
            Some(digest.as_str())
        );

        // A rewrite with the same bytes changes the stamp (mtime), so the
        // tree is hashed again and the digest is unchanged.
        std::fs::write(root.join("src/a.c"), "int a;").unwrap();
        let restamped = tree_stamp(&root, &[], 100).unwrap();
        assert_ne!(restamped.digest, settled.digest);
        assert!(tree_digest_memo(&root, None, &restamped.digest).is_none());
        assert_eq!(
            input_state(&root, &[], &hasher, &mut budget, 0).unwrap(),
            digest
        );
        // A content change changes the digest.
        std::fs::write(root.join("src/a.c"), "int b;").unwrap();
        assert_ne!(
            input_state(&root, &[], &hasher, &mut budget, 0).unwrap(),
            digest
        );
        // A symlink inside the tree disables the memo.
        std::os::unix::fs::symlink("a.c", root.join("src/link.c")).unwrap();
        assert!(tree_stamp(&root, &[], 100).is_none());
        unsafe { std::env::remove_var("KACHE_CACHE_DIR") };
    }

    /// The memo is recorded under the stamp of what the walk reads, without
    /// what it excludes: a write there keeps the stamp, and so the memo.
    #[cfg(unix)]
    #[test]
    fn a_tree_digest_memo_is_stamped_without_what_the_walk_excludes() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        // SAFETY: the process-state lock serialises environment edits.
        unsafe { std::env::set_var("KACHE_CACHE_DIR", dir.path().join("cache")) };
        let root = dir.path().join("lib");
        let out = root.join("out");
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::create_dir_all(&out).unwrap();
        std::fs::write(root.join("src/a.c"), "int a;").unwrap();
        std::fs::write(out.join("a.o"), "a").unwrap();
        let old = filetime::FileTime::from_unix_time(1_000_000_000, 0);
        for entry in [root.join("src/a.c"), root.join("src"), root.clone()] {
            filetime::set_file_mtime(&entry, old).unwrap();
        }
        let excluded = [out.clone()];
        let hasher = crate::cache_key::FileHasher::new();
        let mut budget = 100;

        let digest = input_state(&root, &excluded, &hasher, &mut budget, 0).unwrap();
        let stamp = tree_stamp(&root, &excluded, 100).unwrap();
        assert_eq!(
            tree_digest_memo(&root, None, &stamp.digest).as_deref(),
            Some(digest.as_str())
        );
        std::fs::write(out.join("b.o"), "b").unwrap();
        // Armed, a fresh hasher reads each file through the hook.
        let mut fresh = crate::cache_key::FileHasher::new();
        fresh.arm_too_new_guard(1, 0);
        let reads = std::rc::Rc::new(std::cell::Cell::new(0));
        let counted = reads.clone();
        crate::cache_key::set_before_read(Some(Box::new(move |_| counted.set(counted.get() + 1))));
        let again = input_state(&root, &excluded, &fresh, &mut budget, 0);
        crate::cache_key::set_before_read(None);
        assert_eq!(again.unwrap(), digest);
        assert_eq!(reads.get(), 0, "the memo answers without a read");
        unsafe { std::env::remove_var("KACHE_CACHE_DIR") };
    }

    /// A run the cache gave up on still leaves an event, so the next build's
    /// miss has a cause in the report. The reason keeps only the outermost
    /// context: one cause is one reason, whatever paths its chain names.
    #[test]
    fn a_bypassed_run_is_logged_as_a_passthrough_with_its_cause() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        // SAFETY: the process-state lock serialises environment edits.
        unsafe {
            std::env::set_var("KACHE_CACHE_DIR", dir.path().join("cache"));
            std::env::set_var("KACHE_RUNTIME_DIR", dir.path().join("run"));
        }
        std::fs::create_dir_all(dir.path().join("run")).unwrap();
        let error = anyhow::anyhow!("database is locked: /some/path/index.db")
            .context("looking up the build-script run");
        log_bypass(&error);

        let config = Config::load().unwrap();
        let events = crate::events::read_events(&config.event_log_path()).unwrap();
        unsafe {
            std::env::remove_var("KACHE_CACHE_DIR");
            std::env::remove_var("KACHE_RUNTIME_DIR");
        }
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].crate_name, CRATE_NAME);
        assert_eq!(events[0].result, EventResult::Passthrough);
        assert_eq!(
            events[0].passthrough_reason,
            "refused|build-script cache bypassed: looking up the build-script run"
        );
    }

    #[test]
    fn inputs_written_during_the_run_and_dirty_out_dirs_are_not_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        std::fs::create_dir(&out).unwrap();
        assert!(directory_is_empty(&out));
        std::fs::write(out.join("stale"), "x").unwrap();
        std::fs::create_dir(out.join("sub")).unwrap();
        assert!(!directory_is_empty(&out));
        clear_directory(&out).unwrap();
        assert!(directory_is_empty(&out));

        let src = dir.path().join("src");
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("a.c"), "int a;").unwrap();
        let later = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        assert!(!modified_since(&src, &[], later).unwrap());
        let earlier = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
        assert!(modified_since(&src, &[], earlier).unwrap());
        assert!(modified_since(&src.join("a.c"), &[], earlier).unwrap());
        assert!(!modified_since(&src.join("missing"), &[], earlier).unwrap());
        let excluded = vec![src.join("a.c")];
        // The directory itself was also modified after `earlier`; only the
        // excluded child is skipped, so this still reports the directory.
        assert!(modified_since(&src, &excluded, earlier).unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn a_launcher_without_kache_never_writes_through_a_linked_out_dir() {
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        let executable = unit.join("build_script_build-1");
        kache_fs::testutil::write_executable(
            &executable,
            "#!/bin/sh\necho written > \"$OUT_DIR/gen.rs\"\n",
        );
        install(&executable, None).unwrap();
        std::fs::remove_dir_all(dir.path().join("debug").join(SHIM_DIR)).unwrap();
        let shared = dir.path().join("shared");
        std::fs::create_dir(&shared).unwrap();
        let out_dir = unit.join("out");
        std::os::unix::fs::symlink(&shared, &out_dir).unwrap();

        let output = std::process::Command::new(&executable)
            .env("OUT_DIR", &out_dir)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(std::fs::symlink_metadata(&out_dir).unwrap().is_dir());
        assert_eq!(std::fs::read(out_dir.join("gen.rs")).unwrap(), b"written\n");
        assert!(
            !shared.join("gen.rs").exists(),
            "the shared directory is untouched"
        );
    }

    #[cfg(unix)]
    #[test]
    fn run_real_detaches_a_linked_out_dir_first() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let shared = dir.path().join("shared");
        std::fs::create_dir(&shared).unwrap();
        let out_dir = dir.path().join("out");
        std::os::unix::fs::symlink(&shared, &out_dir).unwrap();
        let script = dir.path().join("script");
        kache_fs::testutil::write_executable(&script, "#!/bin/sh\ntouch \"$OUT_DIR/gen.rs\"\n");
        let saved = std::env::var_os("OUT_DIR");
        // SAFETY: the process-state lock serialises environment edits.
        unsafe { std::env::set_var("OUT_DIR", &out_dir) };
        let code = run_real(&script, &[]);
        match saved {
            Some(value) => unsafe { std::env::set_var("OUT_DIR", value) },
            None => unsafe { std::env::remove_var("OUT_DIR") },
        }
        assert_eq!(code, 0);
        assert!(std::fs::symlink_metadata(&out_dir).unwrap().is_dir());
        assert!(out_dir.join("gen.rs").is_file());
        assert!(!shared.join("gen.rs").exists());
    }

    #[cfg(unix)]
    #[test]
    fn launcher_preserves_binary_and_finds_it_from_the_hardlink() {
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        let executable = unit.join("build_script_build-1");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho real\n");
        install(&executable, None).unwrap();
        let real = with_suffix(&executable, REAL_SUFFIX);
        assert_eq!(
            std::fs::read_to_string(&real).unwrap(),
            "#!/bin/sh\necho real\n"
        );
        assert_eq!(std::fs::read(&executable).unwrap(), LAUNCHER);
        let (real_name, pinned) = launch_record(&unit);
        assert_eq!(real_name, "build_script_build-1.kache-real");
        assert!(pinned.starts_with(dir.path().join("debug").join(SHIM_DIR)));
        assert!(pinned.is_file(), "the record names the pinned kache");
        // The launcher runs the preserved script when the pinned kache is gone.
        std::fs::remove_dir_all(dir.path().join("debug").join(SHIM_DIR)).unwrap();
        let output = std::process::Command::new(&executable).output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&output.stdout), "real\n");
        let hardlink = unit.join("build-script-build");
        std::fs::hard_link(&executable, &hardlink).unwrap();
        assert_eq!(find_real(&hardlink), Some(real.clone()));
        assert_eq!(find_real(&executable), Some(real.clone()));
        assert_eq!(
            stored_binary_hash(&real).unwrap(),
            kache_store::file_hash::hash_file(&real).unwrap()
        );
    }

    /// A build script restored as a link to a read-only store blob. Installing
    /// the launcher only renames that link aside, and a later install only
    /// unlinks it, so the blob keeps its bytes and mode and the launcher never
    /// shares its inode. This pins existing launcher behavior that shared
    /// build-script restores rely on.
    #[cfg(unix)]
    #[test]
    fn launcher_install_moves_a_shared_binary_without_writing_to_it() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        let blob = dir.path().join("blob");
        kache_fs::testutil::write_executable(&blob, "#!/bin/sh\necho real\n");
        std::fs::set_permissions(&blob, std::fs::Permissions::from_mode(0o555)).unwrap();
        let executable = unit.join("build_script_build-1");
        let real = with_suffix(&executable, REAL_SUFFIX);
        let ino = |path: &Path| std::fs::metadata(path).unwrap().ino();

        for _ in 0..2 {
            // A restore replaces whatever the path holds with a link.
            let _ = std::fs::remove_file(&executable);
            std::fs::hard_link(&blob, &executable).unwrap();
            install(&executable, None).unwrap();

            assert_eq!(ino(&real), ino(&blob));
            assert_ne!(ino(&executable), ino(&blob));
            assert_eq!(
                std::fs::read_to_string(&blob).unwrap(),
                "#!/bin/sh\necho real\n"
            );
            assert_eq!(
                std::fs::metadata(&blob).unwrap().permissions().mode() & 0o777,
                0o555
            );
        }
        assert_eq!(find_real(&executable), Some(real.clone()));
        // Run the shared inode itself, not the launcher. This process wrote
        // the launcher, so a fork on another test thread can still hold it
        // open for writing and the spawn would fail with ETXTBSY. A child
        // shell wrote the blob, so nothing here holds it open.
        let output = std::process::Command::new(&real).output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&output.stdout), "real\n");
    }

    /// The state two overlapping installs left behind in kunobi-ninja/kache#1808:
    /// the launcher preserved as the script. kache must not run it, from the
    /// compiled binary's path or from Cargo's `build-script-build` hardlink.
    #[test]
    fn find_real_never_returns_a_launcher_preserved_as_the_script() {
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        let executable = unit.join("build_script_build-1");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho real\n");
        install(&executable, None).unwrap();
        let real = with_suffix(&executable, REAL_SUFFIX);
        let hardlink = unit.join("build-script-build");
        std::fs::hard_link(&executable, &hardlink).unwrap();
        assert_eq!(find_real(&executable), Some(real.clone()));
        assert_eq!(find_real(&hardlink), Some(real.clone()));

        std::fs::remove_file(&real).unwrap();
        std::fs::write(&real, LAUNCHER).unwrap();
        assert_eq!(find_real(&executable), None);
        assert_eq!(find_real(&hardlink), None);
    }

    /// A launcher Cargo started through a preserved script's name, even one
    /// whose bytes are not this kache's launcher, names no script to run.
    #[test]
    fn find_real_refuses_a_path_that_is_itself_a_preserved_script() {
        let dir = tempfile::tempdir().unwrap();
        let invoked = dir.path().join("build_script_build-1.kache-real");
        kache_fs::testutil::write_executable(&invoked, "#!/bin/sh\necho real\n");
        assert_eq!(find_real(&invoked), None);
        // The scan alone would accept it: it is the one preserved script here.
        assert_eq!(find_preserved(&invoked), Some(invoked.clone()));
    }

    /// The second of two installs for one build script finds the launcher
    /// and keeps the script the first one preserved.
    #[test]
    fn installing_the_launcher_twice_keeps_the_preserved_script() {
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        let executable = unit.join("build_script_build-1");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho real\n");
        install(&executable, None).unwrap();
        install(&executable, None).unwrap();

        let real = with_suffix(&executable, REAL_SUFFIX);
        assert!(
            !is_launcher(&real),
            "the launcher was preserved as the script"
        );
        assert_eq!(
            String::from_utf8_lossy(&std::fs::read(&real).unwrap()),
            "#!/bin/sh\necho real\n"
        );
        assert!(is_launcher(&executable), "the launcher stays in place");
        assert_eq!(find_real(&executable), Some(real.clone()));
        assert_eq!(
            stored_binary_hash(&real).unwrap(),
            kache_store::file_hash::hash_file(&real).unwrap()
        );
    }

    #[test]
    fn is_launcher_compares_length_and_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let launcher = dir.path().join("launcher");
        std::fs::write(&launcher, LAUNCHER).unwrap();
        assert!(is_launcher(&launcher));

        let script = dir.path().join("script");
        kache_fs::testutil::write_executable(&script, "#!/bin/sh\necho real\n");
        assert_ne!(
            std::fs::metadata(&script).unwrap().len(),
            LAUNCHER.len() as u64
        );
        assert!(!is_launcher(&script));

        // Same length, different bytes.
        let mut bytes = LAUNCHER.to_vec();
        bytes[0] ^= 0xff;
        let same_length = dir.path().join("same-length");
        std::fs::write(&same_length, &bytes).unwrap();
        assert!(!is_launcher(&same_length));

        assert!(!is_launcher(&dir.path().join("missing")));
    }

    #[test]
    fn launcher_compilation_recognition_uses_the_invocation_before_outputs_exist() {
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        let mut env = crate::invocation::InvocationEnv::from_parts(
            Vec::<(std::ffi::OsString, std::ffi::OsString)>::new(),
            Some(dir.path().to_path_buf()),
            None,
            dir.path().to_path_buf(),
        );
        let parse = |name: &str, kind: &str, at: &Path, env: &crate::invocation::InvocationEnv| {
            RustcArgs::parse_for(
                &[
                    "rustc".into(),
                    "--crate-name".into(),
                    name.into(),
                    "--crate-type".into(),
                    kind.into(),
                    "build.rs".into(),
                    "--out-dir".into(),
                    at.to_string_lossy().into_owned(),
                ],
                env,
            )
            .unwrap()
        };
        let script = parse("build_script_build", "bin", &unit, &env);
        assert!(!unit.exists());
        assert!(is_launcher_compilation(&script));
        let mut metadata = script.clone();
        metadata.emit = vec!["metadata".into()];
        assert_eq!(is_launcher_compilation(&metadata), cfg!(unix));
        assert!(!is_launcher_compilation(&parse("app", "bin", &unit, &env)));
        assert!(!is_launcher_compilation(&parse(
            "build_script_build",
            "lib",
            &unit,
            &env
        )));
        // Nix can create the temp directory under /build, a Cargo unit shape.
        let ordinary_output = dir.path().join("ordinary-output");
        assert!(!is_launcher_compilation(&parse(
            "build_script_build",
            "bin",
            &ordinary_output,
            &env
        )));
        env.set("CARGO_BIN_NAME", "build-script-build");
        let app = parse("build_script_build", "bin", &unit, &env);
        assert!(!is_launcher_compilation(&app));
        assert!(
            is_launcher_compilation(&script),
            "the first invocation stays independent"
        );
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "child fixture for launcher_install_lock_is_released_for_another_process"]
    fn launcher_install_lock_probe_child() {
        let path = std::env::var_os("KACHE_TEST_LAUNCHER_LOCK").unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        if std::env::var_os("KACHE_TEST_LAUNCHER_LOCK_BLOCKED").is_some() {
            assert!(matches!(
                file.try_lock(),
                Err(std::fs::TryLockError::WouldBlock)
            ));
            return;
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            match file.try_lock() {
                Ok(()) => return,
                Err(std::fs::TryLockError::WouldBlock) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "the parent kept the install lock"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                Err(error) => panic!("{error}"),
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn launcher_install_lock_is_released_for_another_process() {
        let dir = tempfile::tempdir().unwrap();
        let held = lock_unit_directory(dir.path()).unwrap();
        let probe = |blocked: bool| {
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "build_script::tests::launcher_install_lock_probe_child",
                    "--ignored",
                    "--nocapture",
                ])
                .env("KACHE_TEST_LAUNCHER_LOCK", dir.path().join(INSTALL_LOCK));
            command.env_remove("KACHE_TEST_LAUNCHER_LOCK_BLOCKED");
            if blocked {
                command.env("KACHE_TEST_LAUNCHER_LOCK_BLOCKED", "1");
            }
            let output = command.output().unwrap();
            assert!(output.status.success(), "{output:?}");
            assert!(
                String::from_utf8_lossy(&output.stdout).contains("running 1 test"),
                "{output:?}"
            );
        };
        probe(true);
        drop(held);
        probe(false);
    }

    #[test]
    fn install_leaves_the_script_untouched_when_the_lock_cannot_open() {
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(unit.join(INSTALL_LOCK)).unwrap();
        let executable = unit.join("build_script_build-1");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho real\n");
        let error = install(&executable, None).unwrap_err();
        assert!(format!("{error:#}").contains("locking the build-script launcher"));
        assert_eq!(
            std::fs::read(&executable).unwrap(),
            b"#!/bin/sh\necho real\n"
        );
        assert!(!with_suffix(&executable, REAL_SUFFIX).exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_script_snapshot_survives_launcher_installation_and_rejects_launcher_bytes() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        let executable = unit.join("build_script_build-1");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho real\n");
        let snapshot = stage_compiled_script(&executable, dir.path()).unwrap();
        assert_ne!(&*snapshot, executable.as_path());
        assert_eq!(
            std::fs::metadata(&snapshot).unwrap().permissions().mode() & 0o777,
            0o700
        );
        install(&executable, None).unwrap();
        assert!(is_launcher(&executable));
        assert_eq!(std::fs::read(&snapshot).unwrap(), b"#!/bin/sh\necho real\n");
        let error = stage_compiled_script(&executable, dir.path()).unwrap_err();
        assert!(format!("{error:#}").contains("refusing to cache"));
        assert!(stage_compiled_script(&dir.path().join("missing"), dir.path()).is_err());
    }

    #[cfg(unix)]
    fn bounded_launcher_output(executable: &Path) -> std::process::Output {
        struct ChildGuard(Option<std::process::Child>);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                if let Some(child) = &mut self.0 {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
        }
        let mut child = ChildGuard(Some(
            Command::new(executable)
                .env_remove("OUT_DIR")
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap(),
        ));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while child.0.as_mut().unwrap().try_wait().unwrap().is_none() {
            assert!(
                std::time::Instant::now() < deadline,
                "launcher did not stop"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        child.0.take().unwrap().wait_with_output().unwrap()
    }

    #[cfg(unix)]
    #[test]
    fn a_launcher_without_kache_stops_when_the_preserved_script_is_a_launcher() {
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        let executable = unit.join("build_script_build-1");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho real\n");
        install(&executable, None).unwrap();
        std::fs::copy(&executable, with_suffix(&executable, REAL_SUFFIX)).unwrap();
        std::fs::remove_dir_all(dir.path().join("debug").join(SHIM_DIR)).unwrap();
        let output = bounded_launcher_output(&executable);
        assert_eq!(output.status.code(), Some(127));
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("preserved build script is invalid")
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_launcher_rejects_a_self_reference_or_path_in_its_record() {
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        let executable = unit.join("build_script_build-1");
        kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho real\n");
        install(&executable, None).unwrap();
        std::fs::remove_dir_all(dir.path().join("debug").join(SHIM_DIR)).unwrap();
        let record_path = unit.join(LAUNCH_RECORD);
        let record = std::fs::read(&record_path).unwrap();
        let tail = &record[record.iter().position(|byte| *byte == 0).unwrap()..];
        for invalid in [
            b"build_script_build-1".as_slice(),
            b"../elsewhere.kache-real",
        ] {
            std::fs::write(&record_path, [invalid, tail].concat()).unwrap();
            let output = bounded_launcher_output(&executable);
            assert_eq!(output.status.code(), Some(127));
            assert!(
                String::from_utf8_lossy(&output.stderr).contains("invalid preserved script name")
            );
        }
    }

    /// Two wrappers that restored the same build script install its launcher
    /// at the same moment, as in kunobi-ninja/kache#1808. Whichever goes
    /// second, the script stays preserved.
    #[test]
    fn overlapping_installs_keep_the_preserved_script() {
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        let executable = unit.join("build_script_build-1");
        let real = with_suffix(&executable, REAL_SUFFIX);
        for round in 0..50 {
            // Both restores land before either install.
            let _ = std::fs::remove_file(&executable);
            kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho real\n");
            let barrier = std::sync::Barrier::new(2);
            let results: Vec<String> = std::thread::scope(|scope| {
                let installs: Vec<_> = (0..2)
                    .map(|_| {
                        scope.spawn(|| {
                            barrier.wait();
                            install(&executable, None).map_err(|error| format!("{error:#}"))
                        })
                    })
                    .collect();
                installs
                    .into_iter()
                    .filter_map(|install| install.join().unwrap().err())
                    .collect()
            });
            assert_eq!(results, Vec::<String>::new(), "round {round}");
            assert_eq!(
                std::fs::read_to_string(&real).ok().as_deref(),
                Some("#!/bin/sh\necho real\n"),
                "round {round}"
            );
        }
    }

    /// While one install holds the directory's lock, another open of the lock
    /// file cannot take it; once the first lets go, it can.
    #[cfg(unix)]
    #[test]
    fn the_install_lock_excludes_a_second_holder_until_released() {
        let dir = tempfile::tempdir().unwrap();
        let held = lock_unit_directory(dir.path()).expect("the directory locks");
        let other = std::fs::File::open(dir.path().join(INSTALL_LOCK)).unwrap();
        assert!(matches!(
            other.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(held);
        // A child another test thread forks keeps the lock's file description
        // until it execs, so the lock can outlive `held` for a moment.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            match other.try_lock() {
                Ok(()) => break,
                Err(std::fs::TryLockError::WouldBlock) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "the lock was never released"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                Err(error) => panic!("{error}"),
            }
        }
    }

    /// Cargo spells a `links` dependency's metadata keys as the script printed
    /// them, so `DEP_*` names can hold `:`, `-` or `.`. A shell launcher drops
    /// those under dash; the launcher must hand every name on, to kache and to
    /// the preserved script alike.
    #[cfg(unix)]
    #[test]
    fn the_launcher_passes_every_variable_name_on() {
        const NAME: &str = "DEP_TAURI_CORE:WINDOW__CORE-PLUGIN.PERMISSION_FILES_PATH";
        let dir = tempfile::tempdir().unwrap();
        let unit = dir.path().join("debug/build/pkg-1");
        std::fs::create_dir_all(&unit).unwrap();
        // This test binary stands in for both the script and kache: run with
        // `ENV_PRINTER`, it prints the environment it was started with. Not
        // `env`: the Nix build sandbox has no /usr/bin/env, and other tests
        // rewrite PATH. A link, not a copy, to run whatever `current_exe` is.
        let printer = std::env::current_exe().unwrap();
        let executable = unit.join("build_script_build-1");
        std::os::unix::fs::symlink(&printer, &executable).unwrap();
        install(&executable, None).unwrap();
        let (_, pinned) = launch_record(&unit);
        std::fs::remove_file(&pinned).unwrap();
        std::os::unix::fs::symlink(&printer, &pinned).unwrap();
        let hardlink = unit.join("build-script-build");
        std::fs::hard_link(&executable, &hardlink).unwrap();
        let environment = |launcher: &Path, stale: Option<&str>| {
            let mut command = std::process::Command::new(launcher);
            match stale {
                Some(value) => command.env(SHIM_PATH_ENV, value),
                None => command.env_remove(SHIM_PATH_ENV),
            };
            command
                .args([ENV_PRINTER, "--exact", "--nocapture", "--test-threads=1"])
                .env(ENV_PRINTER, "1")
                .env(NAME, "kept");
            // `install` wrote the launcher from this process.
            let output = crate::test_support::output_retrying_etxtbsy(&mut command).unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap()
        };

        let to_kache = environment(&hardlink, Some("/stale"));
        assert!(
            to_kache.lines().any(|line| line == format!("{NAME}=kept")),
            "{to_kache}"
        );
        assert!(
            to_kache
                .lines()
                .filter(|line| line.starts_with(SHIM_PATH_ENV))
                .eq([format!("{SHIM_PATH_ENV}={}", hardlink.display()).as_str()]),
            "kache learns only the path Cargo invoked: {to_kache}"
        );

        std::fs::remove_file(&pinned).unwrap();
        let to_script = environment(&hardlink, None);
        assert!(
            to_script.lines().any(|line| line == format!("{NAME}=kept")),
            "{to_script}"
        );
        assert!(
            !to_script.contains(SHIM_PATH_ENV),
            "the preserved script runs as Cargo started it: {to_script}"
        );
    }

    /// The launcher reaches the pinned kache from a per-unit `out` four levels
    /// below the profile, and from a legacy record that does not say how far.
    #[cfg(unix)]
    #[test]
    fn the_launcher_finds_the_pinned_kache_in_either_layout() {
        let printer = std::env::current_exe().unwrap();
        let invoked_through_kache = |executable: &Path| {
            let output = std::process::Command::new(executable)
                .args([ENV_PRINTER, "--exact", "--nocapture", "--test-threads=1"])
                .env(ENV_PRINTER, "1")
                .env_remove(SHIM_PATH_ENV)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout)
                .unwrap()
                .lines()
                .any(|line| line == format!("{SHIM_PATH_ENV}={}", executable.display()))
        };
        let install_printer = |unit: &Path, name: &str| {
            std::fs::create_dir_all(unit).unwrap();
            let executable = unit.join(name);
            std::os::unix::fs::symlink(&printer, &executable).unwrap();
            install(&executable, None).unwrap();
            let (_, pinned) = launch_record(unit);
            std::fs::remove_file(&pinned).unwrap();
            std::os::unix::fs::symlink(&printer, &pinned).unwrap();
            executable
        };

        let dir = tempfile::tempdir().unwrap();
        let per_unit = dir.path().join("debug/build/pkg/0123456789abcdef/out");
        let executable = install_printer(&per_unit, "build_script_build");
        let record = std::fs::read_to_string(per_unit.join(LAUNCH_RECORD)).unwrap();
        assert!(record.ends_with("\0../../../../\0"), "{record:?}");
        assert!(
            launch_record(&per_unit)
                .1
                .starts_with(dir.path().join("debug").join(SHIM_DIR)),
            "one pinned kache per profile, not per package"
        );
        assert!(invoked_through_kache(&executable));

        let legacy = dir.path().join("release/build/pkg-1");
        let executable = install_printer(&legacy, "build_script_build-1");
        let record = std::fs::read_to_string(legacy.join(LAUNCH_RECORD)).unwrap();
        let old_record = record.strip_suffix("../../\0").unwrap();
        std::fs::write(legacy.join(LAUNCH_RECORD), old_record).unwrap();
        assert!(invoked_through_kache(&executable), "{old_record:?}");
    }

    #[test]
    fn relative_to_ancestor_climbs_one_level_per_component() {
        assert_eq!(
            relative_to_ancestor(Path::new("/t/debug/build/pkg-1"), Path::new("/t/debug")),
            Some("../../".to_string())
        );
        assert_eq!(
            relative_to_ancestor(Path::new("/t/debug"), Path::new("/t/debug")),
            Some(String::new())
        );
        assert_eq!(
            relative_to_ancestor(Path::new("/t/debug"), Path::new("/other")),
            None
        );
    }

    #[cfg(unix)]
    const ENV_PRINTER: &str = "build_script::tests::env_printer";

    /// Prints the process environment, one `NAME=value` per line, when
    /// `the_launcher_passes_every_variable_name_on` runs this binary through a
    /// launcher. A no-op in a normal test run.
    #[cfg(unix)]
    #[test]
    fn env_printer() {
        use std::io::Write as _;
        use std::os::unix::ffi::OsStrExt as _;
        if std::env::var_os(ENV_PRINTER).is_none() {
            return;
        }
        let mut stdout = std::io::stdout().lock();
        for (name, value) in std::env::vars_os() {
            stdout.write_all(name.as_bytes()).unwrap();
            stdout.write_all(b"=").unwrap();
            stdout.write_all(value.as_bytes()).unwrap();
            stdout.write_all(b"\n").unwrap();
        }
    }

    /// The preserved script's name and the pinned kache from `.kache-launch`,
    /// found the way the launcher finds it.
    #[cfg(unix)]
    fn launch_record(unit: &Path) -> (String, PathBuf) {
        let record = std::fs::read_to_string(unit.join(LAUNCH_RECORD)).unwrap();
        let fields: Vec<&str> = record.split('\0').collect();
        assert_eq!(fields.len(), 4, "three NUL-terminated fields: {record:?}");
        let profile = unit
            .ancestors()
            .nth(fields[2].matches("../").count())
            .unwrap();
        (fields[0].to_string(), profile.join(fields[1]))
    }

    /// Puts back the process environment this module's cache tests change.
    #[cfg(unix)]
    struct EnvRestore {
        saved: Vec<(&'static str, Option<std::ffi::OsString>)>,
    }

    #[cfg(unix)]
    impl EnvRestore {
        fn new() -> Self {
            Self { saved: Vec::new() }
        }

        fn set(&mut self, key: &'static str, value: &std::ffi::OsStr) {
            self.remember(key);
            // SAFETY: the caller holds the process-state lock.
            unsafe { std::env::set_var(key, value) };
        }

        fn unset(&mut self, key: &'static str) {
            self.remember(key);
            // SAFETY: the caller holds the process-state lock.
            unsafe { std::env::remove_var(key) };
        }

        fn remember(&mut self, key: &'static str) {
            if self.saved.iter().any(|(name, _)| *name == key) {
                return;
            }
            self.saved.push((key, std::env::var_os(key)));
        }
    }

    #[cfg(unix)]
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (key, value) in self.saved.drain(..).rev() {
                // SAFETY: the process-state lock is still held; this guard is
                // dropped before that lock.
                unsafe {
                    match value {
                        Some(value) => std::env::set_var(key, value),
                        None => std::env::remove_var(key),
                    }
                }
            }
        }
    }

    #[cfg(unix)]
    fn quote_path(path: &Path) -> String {
        toml::Value::String(path.display().to_string()).to_string()
    }

    /// `readonly` of `None` writes an empty value so a host config cannot
    /// fill one in. An empty value is the same as leaving it unset.
    #[cfg(unix)]
    fn write_reader_config(path: &Path, cache: &Path, readonly: Option<&Path>) {
        let readonly = match readonly {
            Some(dir) => format!("readonly_store = {}\n", quote_path(dir)),
            None => "readonly_store = \"\"\n".to_string(),
        };
        std::fs::write(
            path,
            format!(
                "[cache]\nignore_env = true\nbuild_script_hermetic = false\nlocal_store = {}\nruntime_dir = {}\n{readonly}",
                quote_path(cache),
                quote_path(cache),
            ),
        )
        .unwrap();
    }

    #[cfg(unix)]
    struct ScriptFixture {
        dir: tempfile::TempDir,
        script: PathBuf,
        package: PathBuf,
        sentinel: PathBuf,
    }

    #[cfg(unix)]
    fn script_fixture() -> ScriptFixture {
        let dir = tempfile::tempdir().unwrap();
        let package = dir.path().join("pkg");
        std::fs::create_dir(&package).unwrap();
        let build_rs = package.join("build.rs");
        std::fs::write(&build_rs, "fn main() {}\n").unwrap();
        filetime::set_file_mtime(
            &build_rs,
            filetime::FileTime::from_unix_time(1_000_000_000, 0),
        )
        .unwrap();
        let script = dir.path().join("build_script_build.kache-real");
        kache_fs::testutil::write_executable(
            &script,
            "#!/bin/sh\nset -e\nprintf 'from-script' > \"$OUT_DIR/marker\"\nprintf x >> \"$1\"\nprintf 'cargo:rerun-if-changed=build.rs\\n'\n",
        );
        let sentinel = dir.path().join("ran");
        ScriptFixture {
            dir,
            script,
            package,
            sentinel,
        }
    }

    #[cfg(unix)]
    fn prepare_out(path: &Path) {
        if path.exists() {
            std::fs::remove_dir_all(path).unwrap();
        }
        std::fs::create_dir_all(path).unwrap();
    }

    #[cfg(unix)]
    fn run_reader(
        env: &mut EnvRestore,
        config: &Path,
        out: &Path,
        package: &Path,
        script: &Path,
        sentinel: &Path,
    ) -> i32 {
        env.set("KACHE_CONFIG", config.as_os_str());
        env.set("OUT_DIR", out.as_os_str());
        env.set("CARGO_MANIFEST_DIR", package.as_os_str());
        env.unset("KACHE_DISABLED");
        env.unset("KACHE_TRUST_DOMAIN");
        run_cached(script, &[sentinel.as_os_str().to_os_string()])
            .unwrap_or_else(|error| panic!("{error:#}"))
    }

    #[cfg(unix)]
    /// Event results, with `+readonly` on a hit from the read-only store.
    fn event_results(cache: &Path) -> Vec<String> {
        let path = cache.join("events.jsonl");
        if !path.is_file() {
            return Vec::new();
        }
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter_map(|event| {
                let readonly = if event["readonly_store"] == true {
                    "+readonly"
                } else {
                    ""
                };
                event["result"]
                    .as_str()
                    .map(|result| result.to_string() + readonly)
            })
            .collect()
    }

    #[cfg(unix)]
    fn entry_metas(cache: &Path) -> Vec<(String, Vec<u8>)> {
        let store = cache.join("store");
        let mut found = Vec::new();
        if !store.is_dir() {
            return found;
        }
        let mut dirs: Vec<_> = std::fs::read_dir(&store)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        dirs.sort();
        for dir in dirs {
            let meta = dir.join("meta.json");
            if meta.is_file() {
                found.push((
                    dir.file_name().unwrap().to_string_lossy().into_owned(),
                    std::fs::read(meta).unwrap(),
                ));
            }
        }
        found
    }

    /// A stored run that now watches a missing path is a miss, not a bypass:
    /// the script runs and records what it watches now, which hits next time.
    #[cfg(unix)]
    #[test]
    fn a_stored_run_watching_a_now_missing_path_rerecords_the_script() {
        let _lock = crate::test_support::process_state_test_lock();
        let mut env = EnvRestore::new();
        let fixture = script_fixture();
        let root = fixture.dir.path();
        kache_fs::testutil::write_executable(
            &fixture.script,
            "#!/bin/sh\nset -e\nprintf x >> \"$1\"\nmode=$(cat \"$CARGO_MANIFEST_DIR/mode\")\nprintf \"$mode\" > \"$OUT_DIR/marker\"\necho cargo:rerun-if-changed=mode\nif [ \"$mode\" = a ]; then echo cargo:rerun-if-changed=optional; fi\n",
        );
        let set = |name: &str, contents: &str, at: i64| {
            let path = fixture.package.join(name);
            std::fs::write(&path, contents).unwrap();
            filetime::set_file_mtime(&path, filetime::FileTime::from_unix_time(at, 0)).unwrap();
        };
        let (cache, config, out) = (root.join("cache"), root.join("k.toml"), root.join("out"));
        write_reader_config(&config, &cache, None);
        let mut build = || {
            prepare_out(&out);
            let code = run_reader(
                &mut env,
                &config,
                &out,
                &fixture.package,
                &fixture.script,
                &fixture.sentinel,
            );
            assert_eq!(code, 0, "{}", event_results(&cache).join(","));
            (
                std::fs::read_to_string(out.join("marker")).unwrap(),
                std::fs::read_to_string(&fixture.sentinel).unwrap(),
            )
        };
        set("mode", "a", 1_000_000_000);
        set("optional", "o", 1_000_000_000);
        assert_eq!(build(), ("a".into(), "x".into()));
        set("mode", "b", 1_000_000_100);
        std::fs::remove_file(fixture.package.join("optional")).unwrap();
        assert_eq!(build(), ("b".into(), "xx".into()));
        assert_eq!(build(), ("b".into(), "xx".into()), "the new run hits");
    }

    /// The entry is only in the read-only store. The reader restores it and
    /// that store gains no entry.
    #[cfg(unix)]
    #[test]
    fn build_script_readonly_store_restores_and_gains_no_entry() {
        let _lock = crate::test_support::process_state_test_lock();
        let mut env = EnvRestore::new();
        let fixture = script_fixture();
        let root = fixture.dir.path();
        let host = root.join("host");
        let job = root.join("job");
        let host_out = root.join("host-out");
        let job_out = root.join("job-out");
        prepare_out(&host_out);
        prepare_out(&job_out);
        let host_config = root.join("host.toml");
        let job_config = root.join("job.toml");
        write_reader_config(&host_config, &host, None);
        write_reader_config(&job_config, &job, Some(&host));

        let code = run_reader(
            &mut env,
            &host_config,
            &host_out,
            &fixture.package,
            &fixture.script,
            &fixture.sentinel,
        );
        assert_eq!(code, 0, "{}", event_results(&host).join(","));
        assert_eq!(
            std::fs::read(host_out.join("marker")).unwrap(),
            b"from-script"
        );
        assert_eq!(std::fs::read(&fixture.sentinel).unwrap(), b"x");
        assert_eq!(event_results(&host), ["miss"]);

        let host_store = Store::open(&Config::load().unwrap()).unwrap();
        let entries = host_store.entry_count().unwrap();
        assert_eq!(entries, 1);
        let metas = entry_metas(&host);

        let code = run_reader(
            &mut env,
            &job_config,
            &job_out,
            &fixture.package,
            &fixture.script,
            &fixture.sentinel,
        );
        assert_eq!(
            code,
            0,
            "job {:?}; host {:?}",
            event_results(&job),
            event_results(&host)
        );
        assert_eq!(
            std::fs::read(job_out.join("marker")).unwrap(),
            b"from-script"
        );
        assert_eq!(
            std::fs::read(&fixture.sentinel).unwrap(),
            b"x",
            "the script ran instead of restoring from the read-only store"
        );
        assert_eq!(host_store.entry_count().unwrap(), entries);
        assert_eq!(entry_metas(&host), metas);
        assert_eq!(event_results(&job), ["local_hit+readonly"]);
    }

    /// The job recorded the script under other declarations than the host,
    /// whose tree then matched the job's again: the host's run is found under
    /// the host's declarations although the job has declarations of its own.
    #[cfg(unix)]
    #[test]
    fn build_script_readonly_store_restores_under_its_own_declarations() {
        let _lock = crate::test_support::process_state_test_lock();
        let mut env = EnvRestore::new();
        let fixture = script_fixture();
        let root = fixture.dir.path();
        kache_fs::testutil::write_executable(
            &fixture.script,
            "#!/bin/sh\nset -e\nprintf x >> \"$1\"\nmode=$(cat \"$CARGO_MANIFEST_DIR/mode\")\nprintf \"$mode\" > \"$OUT_DIR/marker\"\necho cargo:rerun-if-changed=mode\nif [ \"$mode\" = a ]; then echo cargo:rerun-if-changed=optional; fi\n",
        );
        let set = |name: &str, contents: &str, at: i64| {
            let path = fixture.package.join(name);
            std::fs::write(&path, contents).unwrap();
            filetime::set_file_mtime(&path, filetime::FileTime::from_unix_time(at, 0)).unwrap();
        };
        let (host, job) = (root.join("host"), root.join("job"));
        let (host_config, job_config) = (root.join("host.toml"), root.join("job.toml"));
        write_reader_config(&host_config, &host, None);
        write_reader_config(&job_config, &job, Some(&host));
        let out = root.join("out");
        let mut build = |config: &Path| {
            prepare_out(&out);
            let code = run_reader(
                &mut env,
                config,
                &out,
                &fixture.package,
                &fixture.script,
                &fixture.sentinel,
            );
            assert_eq!(code, 0, "job {:?}", event_results(&job));
            (
                std::fs::read_to_string(out.join("marker")).unwrap(),
                std::fs::read_to_string(&fixture.sentinel).unwrap(),
            )
        };
        set("mode", "a", 1_000_000_000);
        set("optional", "o", 1_000_000_000);
        assert_eq!(build(&job_config), ("a".into(), "x".into()));
        set("mode", "b", 1_000_000_100);
        assert_eq!(build(&host_config), ("b".into(), "xx".into()));
        assert_eq!(
            build(&job_config),
            ("b".into(), "xx".into()),
            "the job restores the host's run"
        );
        assert_eq!(event_results(&job), ["miss", "local_hit+readonly"]);
    }

    /// No read-only store is configured. A miss still records into the local
    /// store, and the next run restores that entry instead of running again.
    #[cfg(unix)]
    #[test]
    fn build_script_readonly_store_unset_still_records_locally() {
        let _lock = crate::test_support::process_state_test_lock();
        let mut env = EnvRestore::new();
        let fixture = script_fixture();
        let root = fixture.dir.path();
        let cache = root.join("cache");
        let out = root.join("out");
        prepare_out(&out);
        let config = root.join("kache.toml");
        write_reader_config(&config, &cache, None);

        let code = run_reader(
            &mut env,
            &config,
            &out,
            &fixture.package,
            &fixture.script,
            &fixture.sentinel,
        );
        assert_eq!(code, 0, "{}", event_results(&cache).join(","));
        assert_eq!(std::fs::read(out.join("marker")).unwrap(), b"from-script");
        assert_eq!(std::fs::read(&fixture.sentinel).unwrap(), b"x");
        let store = Store::open(&Config::load().unwrap()).unwrap();
        assert_eq!(
            store.entry_count().unwrap(),
            1,
            "{:?}",
            event_results(&cache)
        );
        assert_eq!(event_results(&cache), ["miss"]);

        std::fs::remove_file(out.join("marker")).unwrap();
        let code = run_reader(
            &mut env,
            &config,
            &out,
            &fixture.package,
            &fixture.script,
            &fixture.sentinel,
        );
        assert_eq!(code, 0, "{:?}", event_results(&cache));
        assert_eq!(std::fs::read(out.join("marker")).unwrap(), b"from-script");
        assert_eq!(
            std::fs::read(&fixture.sentinel).unwrap(),
            b"x",
            "the recorded run was executed again"
        );
        assert_eq!(store.entry_count().unwrap(), 1);
        assert_eq!(event_results(&cache), ["miss", "local_hit"]);
    }
}
