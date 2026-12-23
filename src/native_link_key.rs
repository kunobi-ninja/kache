//! Runtime identity for native rustc links that dep-info does not enumerate.
//!
//! A bin/dylib/cdylib/proc-macro on the host is linked against CRT objects,
//! libc, and (on macOS) an SDK that rustc never lists. Two hosts with the same
//! `cc --version` banner can still produce incompatible binaries. This module
//! resolves those inputs so the cache key can pin them, and fails closed when
//! the essentials cannot be placed — the wrapper then passes through rather
//! than sharing a binary neither host identified.
//!
//! # Windows MSVC
//!
//! A native `*-windows-msvc` link is keyed by the validated `link.exe` or
//! `lld-link` banner, the `cl.exe` banner, the selected architecture, the
//! MSVC/SDK/UCRT versions, the bytes of every CRT/vcruntime/UCRT library the
//! search path exposes, and the bytes of each `-l` library resolved through
//! `-L`, `/LIBPATH` and `LIB` in the order LINK would use.
//!
//! Everything else fails closed to passthrough: `LINK`/`_LINK_` option
//! variables, a linker other than `link.exe`/`lld-link` (a wrapper script is
//! admitted only when it names one of those two), an ambiguous or
//! missing `-l` library, cross-target and windows-gnu links, and any
//! `-C link-arg` that hands LINK a file the identity does not hash. That last
//! group is checked by [`windows_link_argument_input_files`]. Absolute `.res`
//! inputs with the standard binary resource header are hashed from their
//! validated bytes. Absolute `/MANIFESTINPUT` files are validated as a closed
//! application-metadata XML subset and hashed from those same bytes. Objects,
//! archives and other file-carrying options stay refused; their further inputs
//! or side outputs are not modeled.
//!
//! `NODEFAULTLIB` excludes libraries rather than introducing file inputs.
//! `DEFAULTLIB` is admitted only for the modeled CRT/vcruntime/UCRT names,
//! using their selected runtime hashes rather than rustc's `-l` lookup.
//! Explicit requests also require a closed embedded COFF archive: directive
//! and CodeView type sections, thin members and unsupported formats bypass.
//! Invalid runtime candidates (non-files, metadata errors other than absence,
//! or unreadable selected files) fail closed instead of falling back.

use crate::invocation::process::CommandExt as _;
use anyhow::{Context, Result, bail};
use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::invocation::InvocationEnv;
use crate::probe_memo::{self, Material};
#[cfg(test)]
use kache_store::file_hash::hash_file;

pub(crate) type WindowsRuntimePreparation<'a> = &'a dyn Fn(&[&Path]) -> Result<()>;

/// What the driver is asked to place, and which of it a key cannot do without.
///
/// Chosen with `cfg!` rather than `#[cfg]` so both tables compile everywhere;
/// a table only one platform builds is a table only that platform's CI can
/// catch a mistake in.
#[derive(Clone, Copy)]
pub(crate) struct FileProbes {
    /// The object that starts a program. One of these must resolve.
    startup: &'static [&'static str],
    /// Names a libc goes by. One must resolve too.
    libc: &'static [&'static str],
    /// Constructor/destructor objects. Individually optional.
    rest: &'static [&'static str],
}

const LINUX_PROBES: FileProbes = FileProbes {
    startup: &["Scrt1.o", "crt1.o", "rcrt1.o"],
    libc: &["libc.so.6", "libc.so", "libc.a"],
    rest: &[
        "crti.o",
        "crtn.o",
        "crtbegin.o",
        "crtbeginS.o",
        "crtbeginT.o",
        "crtend.o",
        "crtendS.o",
    ],
};

/// Resolve CRT/startup/libc objects through `cc -print-file-name=` and hash
/// each file that comes back as an absolute path. The memoised form below is
/// what the key uses; this is the reference the tests compare it against.
#[cfg(all(test, unix))]
pub(crate) fn probe_linux_crt_objects(
    driver: &Path,
    hash: impl Fn(&Path) -> Result<String>,
) -> Result<BTreeMap<String, String>> {
    let _trace = crate::phase_trace::phase("native_crt");
    probe_files_with_hash(LINUX_PROBES, |name| print_file_name(driver, name), hash)
}

/// [`probe_linux_crt_objects`] with the driver's placements remembered.
///
/// Placing thirteen names costs thirteen driver spawns per linked output,
/// which on a build-script-heavy warm build is most of what a hit spends.
/// The placements only depend on the driver, the variables that steer its
/// search, and what the searched directories contain, so they are memoised
/// under the first two and validated against the third: every directory the
/// driver searches, and every directory a placement came from, must still
/// look as it did when the memo was written ([`location_stamp`]). A file
/// added to or removed from any of them changes that stamp, so a name that
/// would now place differently is probed again. Content is still hashed
/// through `hash` on every call, as before.
///
/// Cargo runs each registry crate from that crate's own directory, so a memo
/// for one working directory serves one crate. See [`shared_crt_memo_digest`]
/// for how the others reuse it.
#[cfg(all(test, unix))]
pub(crate) fn probe_linux_crt_objects_memoized(
    memo_dir: &Path,
    driver: &Path,
    hash: impl Fn(&Path) -> Result<String>,
) -> Result<BTreeMap<String, String>> {
    let search = DriverSearch::default();
    probe_linux_crt_objects_memoized_for(memo_dir, driver, hash, &search, &InvocationEnv::capture())
}

pub(crate) fn probe_linux_crt_objects_memoized_for(
    memo_dir: &Path,
    driver: &Path,
    hash: impl Fn(&Path) -> Result<String>,
    search: &DriverSearch,
    env: &InvocationEnv,
) -> Result<BTreeMap<String, String>> {
    let _trace = crate::phase_trace::phase("native_crt");
    let driver = env
        .resolve_program(driver)
        .context("resolving native linker driver")?;
    let memo_dir = env
        .resolve(memo_dir)
        .context("resolving CRT memo directory")?;
    let placements = match crt_placement_memo_for(&memo_dir, &driver, search, env) {
        Some(placed) => placed,
        None => {
            let (placed, answered) = place_linux_crt_objects(&driver, env);
            // A call that failed says nothing about the file it asked for.
            if answered {
                record_crt_placement_memo(&memo_dir, &driver, &placed, search, env);
            }
            placed
        }
    };
    probe_files_with_hash(LINUX_PROBES, |name| placements.get(name).cloned(), hash)
}

/// The files the driver places, and whether it answered for every name.
fn place_linux_crt_objects(
    driver: &Path,
    env: &InvocationEnv,
) -> (BTreeMap<String, PathBuf>, bool) {
    let mut placed = BTreeMap::new();
    let mut answered = true;
    for name in LINUX_PROBES
        .startup
        .iter()
        .chain(LINUX_PROBES.libc)
        .chain(LINUX_PROBES.rest)
    {
        match print_file_name_for(driver, name, env) {
            Ok(Some(path)) => {
                placed.insert(name.to_string(), path);
            }
            Ok(None) => {}
            Err(error) => {
                tracing::debug!(driver = %driver.display(), name, %error, "link driver failed");
                answered = false;
            }
        }
    }
    (placed, answered)
}

#[derive(serde::Serialize, serde::Deserialize)]
struct CrtPlacementMemo {
    /// Name to absolute path, for the names the driver placed.
    placed: BTreeMap<String, PathBuf>,
    /// Directory to [`location_stamp`] for every directory that decides a
    /// placement: the driver's search directories and the parent of each
    /// placed file.
    stamps: BTreeMap<PathBuf, String>,
}

/// Variables that change where a GCC or Clang driver looks for files.
const CRT_SEARCH_ENV: &[&str] = &["LIBRARY_PATH", "GCC_EXEC_PREFIX", "COMPILER_PATH"];

/// Variables a forwarding driver reads to choose the compiler it runs. A link
/// driver that only swaps the linker answers `-print-file-name=` and
/// `-print-search-dirs` with the compiler `CC` names, so the same driver file
/// places differently, under the same `PATH`, when `CC` names another one.
const FORWARDING_DRIVER_ENV: &[&str] = &["CC"];

/// Everything a placement memo is keyed by except the working directory.
fn crt_memo_material(driver: &Path, env: &InvocationEnv) -> Option<Material> {
    let canonical = std::fs::canonicalize(driver).ok()?;
    let metadata = std::fs::metadata(&canonical).ok()?;
    let mut material = Material::new("linux-crt-placements-v4");
    // Both spellings: a driver that dispatches on its own name (`ccache`,
    // `clang` via `aarch64-linux-gnu-clang`) canonicalizes to one binary and
    // places differently under each name.
    material.push(driver.as_os_str().as_encoded_bytes());
    material.push(canonical.as_os_str().as_encoded_bytes());
    material.push(&metadata.len().to_le_bytes());
    material.push(&crate::cache_key::metadata_mtime_ns(&metadata).to_le_bytes());
    for name in CRT_SEARCH_ENV.iter().chain(FORWARDING_DRIVER_ENV) {
        material.push(name.as_bytes());
        material.push(
            &env.var_os(name)
                .map(|value| value.as_encoded_bytes().to_vec())
                .unwrap_or_default(),
        );
    }
    material.push(env.var_os("PATH").unwrap_or_default().as_encoded_bytes());
    Some(material)
}

/// The memo of one working directory, where relative search paths start.
fn crt_memo_digest(driver: &Path, env: &InvocationEnv) -> Option<String> {
    let mut material = crt_memo_material(driver, env)?;
    material.push(b"cwd");
    material.push(env.cwd()?.as_os_str().as_encoded_bytes());
    Some(material.digest())
}

/// The file every Linux libc installs, asked for in each working directory.
const SHARED_MEMO_PROBE: &str = "crt1.o";

/// A directory added to `-print-search-dirs` to see whether the driver reports
/// the ones it is given. Clang before 12 uses `-B` directories without listing
/// them, so a script that adds one per project would go unnoticed.
const ADDED_SEARCH_DIR: &str = "/kache-added-search-dir";

/// The memo any working directory may use in which the driver gives these two
/// answers: the directories it searches and where it finds `crt1.o`.
///
/// Both are asked because a driver can be a script that picks a toolchain by
/// directory. One that selects another compiler reports other directories;
/// one that only adds a search path to the calls it forwards finds another
/// file. `None`, and so no sharing, when a search path is relative or the
/// driver does not report [`ADDED_SEARCH_DIR`].
fn shared_crt_memo_digest(
    driver: &Path,
    search: &DriverSearch,
    crt1: &Path,
    env: &InvocationEnv,
) -> Option<String> {
    let relative = CRT_SEARCH_ENV
        .iter()
        .chain(&["PATH"])
        .filter_map(|name| env.var_os(name))
        .any(|value| std::env::split_paths(&value).any(|dir| dir.is_relative()));
    let answer = search.answer(driver, env)?;
    let listed: Vec<PathBuf> = ["programs:", "libraries:"]
        .into_iter()
        .flat_map(|line| listed_directories(answer, line))
        .collect();
    let reports_added = listed.iter().any(|dir| dir.starts_with(ADDED_SEARCH_DIR));
    if relative || !reports_added || listed.iter().any(|dir| dir.is_relative()) {
        return None;
    }
    let mut material = crt_memo_material(driver, env)?;
    material.push(b"shared");
    material.push(answer);
    material.push(crt1.as_os_str().as_encoded_bytes());
    Some(material.digest())
}

fn directory_stamp(directory: &Path) -> Option<String> {
    let metadata = std::fs::metadata(directory).ok()?;
    let stamp = format!(
        "{}:{}",
        crate::cache_key::metadata_mtime_ns(&metadata),
        crate::cache_key::metadata_ctime_ns(&metadata)
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(format!("{stamp}:{}", metadata.mode()))
    }
    #[cfg(not(unix))]
    Some(stamp)
}

#[cfg(all(test, unix))]
fn crt_placement_memo(memo_dir: &Path, driver: &Path) -> Option<BTreeMap<String, PathBuf>> {
    let search = DriverSearch::default();
    crt_placement_memo_for(memo_dir, driver, &search, &InvocationEnv::capture())
}

/// The placements remembered for this working directory, or else those another
/// one shares. The latter are copied to this directory's memo, so the next
/// link from here asks the driver nothing.
fn crt_placement_memo_for(
    memo_dir: &Path,
    driver: &Path,
    search: &DriverSearch,
    env: &InvocationEnv,
) -> Option<BTreeMap<String, PathBuf>> {
    let own = crt_memo_digest(driver, env)?;
    if let Some(memo) = read_crt_memo(memo_dir, &own) {
        return Some(memo.placed);
    }
    // The directories first: without them there is nothing to share.
    search.answer(driver, env)?;
    let crt1 = print_file_name_for(driver, SHARED_MEMO_PROBE, env).ok()??;
    let shared = shared_crt_memo_digest(driver, search, &crt1, env)?;
    let memo = read_crt_memo(memo_dir, &shared)?;
    write_crt_memo(memo_dir, &own, &memo);
    Some(memo.placed)
}

fn crt_memo_path(memo_dir: &Path, digest: &str) -> PathBuf {
    probe_memo::memo_path(memo_dir, "crt-placements", "json", digest)
}

fn read_crt_memo(memo_dir: &Path, digest: &str) -> Option<CrtPlacementMemo> {
    let body = probe_memo::read_verified(&crt_memo_path(memo_dir, digest), digest)?;
    let memo: CrtPlacementMemo = serde_json::from_str(&body).ok()?;
    if memo.stamps.is_empty() {
        return None;
    }
    for (directory, stamp) in &memo.stamps {
        if !location_matches(directory, stamp) {
            return None;
        }
    }
    memo.placed
        .values()
        .all(|path| path.is_file())
        .then_some(memo)
}

fn write_crt_memo(memo_dir: &Path, digest: &str, memo: &CrtPlacementMemo) {
    if let Ok(body) = serde_json::to_string(memo) {
        probe_memo::write_verified(&crt_memo_path(memo_dir, digest), digest, &body);
    }
}

fn record_crt_placement_memo(
    memo_dir: &Path,
    driver: &Path,
    placed: &BTreeMap<String, PathBuf>,
    search: &DriverSearch,
    env: &InvocationEnv,
) {
    let mut directories = search.directories(driver, "libraries:", env);
    // Clang looks for files in its program prefixes too.
    directories.extend(search.directories(driver, "programs:", env));
    directories.extend(
        placed
            .values()
            .filter_map(|path| path.parent().map(Path::to_path_buf)),
    );
    let mut stamps = BTreeMap::new();
    for directory in directories {
        let Some(stamp) = location_stamp(&directory) else {
            // A directory that cannot be described cannot validate a memo.
            return;
        };
        stamps.insert(directory, stamp);
    }
    if stamps.is_empty() {
        return;
    }
    let memo = CrtPlacementMemo {
        placed: placed.clone(),
        stamps,
    };
    let shared = placed
        .get(SHARED_MEMO_PROBE)
        .and_then(|crt1| shared_crt_memo_digest(driver, search, crt1, env));
    for digest in crt_memo_digest(driver, env).into_iter().chain(shared) {
        write_crt_memo(memo_dir, &digest, &memo);
    }
}

/// What one driver answers to `-print-search-dirs`, asked at most once while
/// a key is built. The CRT and linker placements of a link both need it.
#[derive(Default)]
pub(crate) struct DriverSearch(OnceCell<Option<Vec<u8>>>);

impl DriverSearch {
    fn answer(&self, driver: &Path, env: &InvocationEnv) -> Option<&[u8]> {
        self.0
            .get_or_init(|| print_search_dirs(driver, env))
            .as_deref()
    }

    /// The absolute directories on one line of the answer (`libraries:` or
    /// `programs:`), whether or not they exist yet.
    fn directories(&self, driver: &Path, line: &str, env: &InvocationEnv) -> Vec<PathBuf> {
        listed_directories(self.answer(driver, env).unwrap_or_default(), line)
            .into_iter()
            .filter(|directory| directory.is_absolute())
            .collect()
    }
}

fn listed_directories(answer: &[u8], line: &str) -> Vec<PathBuf> {
    let text = String::from_utf8_lossy(answer);
    let Some(list) = text.lines().find_map(|text| text.strip_prefix(line)) else {
        return Vec::new();
    };
    std::env::split_paths(list.trim().trim_start_matches('=')).collect()
}

fn print_search_dirs(driver: &Path, env: &InvocationEnv) -> Option<Vec<u8>> {
    let output = match env.command(driver).and_then(|mut command| {
        command
            .arg("-print-search-dirs")
            .arg(format!("-B{ADDED_SEARCH_DIR}"))
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .invocation_output()
    }) {
        Ok(output) => output,
        Err(error) => {
            tracing::debug!(
                driver = %driver.display(),
                %error,
                "could not run the driver for -print-search-dirs"
            );
            return None;
        }
    };
    output.status.success().then_some(output.stdout)
}

/// Resolve each probe, hash what came back, and insist on the ones a key
/// cannot describe a link without.
///
/// A probe that does not resolve is left out, so a host that resolves a
/// different set keys differently. That alone is not enough: two hosts
/// failing the *same* probe would agree on a key without ever pinning what
/// that probe stood for. Startup and libc therefore have to resolve.
#[cfg(test)]
fn probe_files(
    probes: FileProbes,
    place: impl Fn(&str) -> Option<PathBuf>,
) -> Result<BTreeMap<String, String>> {
    probe_files_with_hash(probes, place, hash_file)
}

fn probe_files_with_hash(
    probes: FileProbes,
    place: impl Fn(&str) -> Option<PathBuf>,
    hash: impl Fn(&Path) -> Result<String>,
) -> Result<BTreeMap<String, String>> {
    let mut resolved = BTreeMap::new();
    for name in probes
        .startup
        .iter()
        .chain(probes.libc)
        .chain(probes.rest)
        .copied()
    {
        let Some(path) = place(name) else {
            continue;
        };
        let _trace = crate::phase_trace::phase("native_crt_hash");
        let digest = hash(&path)
            .with_context(|| format!("hashing linker-placed {name} at {}", path.display()))?;
        resolved.insert(name.to_string(), digest);
    }
    for (required, what) in [(probes.startup, "startup object"), (probes.libc, "libc")] {
        if !required.is_empty() && !required.iter().any(|name| resolved.contains_key(*name)) {
            bail!("the linker driver resolved no {what}, so its links cannot be identified");
        }
    }
    Ok(resolved)
}

#[cfg(all(test, unix))]
fn print_file_name(driver: &Path, name: &str) -> Option<PathBuf> {
    print_file_name_for(driver, name, &InvocationEnv::capture()).ok()?
}

/// Where the driver places `name`, `None` when it finds no such file, and an
/// error when it did not answer.
fn print_file_name_for(driver: &Path, name: &str, env: &InvocationEnv) -> Result<Option<PathBuf>> {
    let _trace = crate::phase_trace::phase("native_crt_resolve");
    let output = env
        .command(driver)?
        .arg(format!("-print-file-name={name}"))
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .invocation_output()?;
    if !output.status.success() {
        bail!("the link driver exited with {}", output.status);
    }
    let reported = String::from_utf8_lossy(&output.stdout);
    let path = PathBuf::from(reported.trim());
    // The driver echoes the name back when it cannot place it.
    Ok((path.is_absolute() && path.is_file()).then_some(path))
}

/// The driver arguments of a link that choose which linker the driver runs.
///
/// Read from `-C link-arg` and `-C link-args` in the order the driver sees
/// them: the last `-fuse-ld=` and `--ld-path=` win, and `-B` directories are
/// searched in the order given. `cc --version` names the driver only, so
/// this is what tells two links through the same driver apart.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct LinkerSelection {
    /// `-B<dir>`, `-B <dir>`, `--prefix=<dir>` and `--prefix <dir>`, in order.
    search_dirs: Vec<String>,
    /// The last `-fuse-ld=` value.
    fuse_ld: Option<String>,
    /// The last `--ld-path=` value. Clang lets it override `-fuse-ld`.
    ld_path: Option<String>,
    /// rustc's own `gcc-ld` directory when rustc links through its bundled
    /// `rust-lld`. rustc then passes `-B<dir>` and `-fuse-ld=lld` ahead of the
    /// link arguments, so the directory is searched first and `lld` is what a
    /// link without its own `-fuse-ld` uses.
    bundled_lld: Option<PathBuf>,
}

/// What to ask the driver for: a linker it names, or one given by path.
#[derive(Debug, PartialEq, Eq)]
enum LinkerQuery {
    Named(String),
    Path(PathBuf),
}

impl LinkerSelection {
    pub(crate) fn of(args: &crate::args::RustcArgs) -> Result<Self> {
        let mut words = Vec::new();
        for (key, value) in &args.codegen_opts {
            let Some(value) = value.as_deref() else {
                continue;
            };
            match key.as_str() {
                "link-arg" => words.push(value.to_string()),
                "link-args" => words.extend(value.split_whitespace().map(str::to_string)),
                _ => {}
            }
        }
        Self::from_words(&words)
    }

    fn from_words(words: &[String]) -> Result<Self> {
        let mut selection = Self::default();
        let mut words = words.iter();
        while let Some(word) = words.next() {
            if let Some(value) = word.strip_prefix("-fuse-ld=") {
                selection.fuse_ld = Some(value.to_string());
            } else if let Some(value) = word.strip_prefix("--ld-path=") {
                selection.ld_path = Some(value.to_string());
            } else if word == "-B" || word == "--prefix" {
                let dir = words
                    .next()
                    .with_context(|| format!("`{word}` link argument has no directory"))?;
                selection.search_dirs.push(dir.clone());
            } else if let Some(dir) = word.strip_prefix("--prefix=") {
                selection.search_dirs.push(dir.to_string());
            } else if let Some(dir) = word.strip_prefix("-B") {
                selection.search_dirs.push(dir.to_string());
            }
        }
        Ok(selection)
    }

    /// The selection when rustc links through the `rust-lld` in `gcc_ld`.
    pub(crate) fn with_bundled_lld(mut self, gcc_ld: PathBuf) -> Self {
        self.bundled_lld = Some(gcc_ld);
        self
    }

    /// `-B` directories in the order the driver searches them.
    fn driver_search_dirs(&self) -> impl Iterator<Item = &str> {
        self.bundled_lld
            .iter()
            .filter_map(|dir| dir.to_str())
            .chain(self.search_dirs.iter().map(String::as_str))
    }

    /// Clang's rules, which GCC's `-fuse-ld=<name>` follows: a value with a
    /// directory is a path, a bare `--ld-path` name is searched like any
    /// program, and `-fuse-ld=<name>` means the program `ld.<name>`.
    fn query(&self) -> Result<LinkerQuery> {
        if let Some(value) = &self.ld_path {
            if value.is_empty() {
                bail!("an empty `--ld-path` names no linker");
            }
            return Ok(if Path::new(value).components().count() > 1 {
                LinkerQuery::Path(PathBuf::from(value))
            } else {
                LinkerQuery::Named(value.clone())
            });
        }
        match self.fuse_ld.as_deref() {
            Some("") => bail!("an empty `-fuse-ld` names no linker"),
            Some(value) if Path::new(value).components().count() > 1 => {
                Ok(LinkerQuery::Path(PathBuf::from(value)))
            }
            Some(name) => Ok(LinkerQuery::Named(format!("ld.{name}"))),
            None if self.bundled_lld.is_some() => Ok(LinkerQuery::Named("ld.lld".to_string())),
            None => Ok(LinkerQuery::Named("ld".to_string())),
        }
    }
}

/// The file a native link's driver runs as its linker.
///
/// A linker given by path is that file, relative to the client's working
/// directory. A named one is placed by the driver (`-print-prog-name`, with
/// the link's `-B` directories): a path it reports is used, relative ones
/// rooted at the working directory, and a bare name it echoes back is
/// searched on the client's PATH, as collect2 and Clang do. A linker that
/// cannot be placed is an error: the caller then treats the link as
/// uncacheable.
pub(crate) fn place_linker(
    driver: &Path,
    selection: &LinkerSelection,
    env: &InvocationEnv,
) -> Result<PathBuf> {
    let _trace = crate::phase_trace::phase("native_linker_resolve");
    let name = match selection.query()? {
        LinkerQuery::Path(path) => {
            return env
                .resolve(&path)
                .filter(|path| path.is_file())
                .with_context(|| format!("linker {} does not exist", path.display()));
        }
        LinkerQuery::Named(name) => name,
    };
    let mut command = env
        .command(driver)
        .context("running the native linker driver")?;
    for dir in selection.driver_search_dirs() {
        command.arg(format!("-B{dir}"));
    }
    let output = command
        .arg(format!("-print-prog-name={name}"))
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .invocation_output()
        .context("asking the native linker driver for its linker")?;
    if !output.status.success() {
        bail!("the native linker driver could not place `{name}`");
    }
    let reported = String::from_utf8_lossy(&output.stdout);
    let reported = Path::new(reported.trim());
    let placed = if reported.components().count() > 1 {
        env.resolve(reported)
    } else {
        env.resolve_program(Path::new(&name))
    };
    placed
        .filter(|path| path.is_file())
        .with_context(|| format!("the native linker driver runs `{name}`, which is not installed"))
}

/// First line of a placed linker's `--version`, for diagnostics only.
pub(crate) fn linker_banner(linker: &Path, env: &InvocationEnv) -> Option<String> {
    let output = env
        .command(linker)
        .ok()?
        .arg("--version")
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .invocation_output()
        .ok()?;
    let text = String::from_utf8_lossy(&output.stdout);
    let line = text.lines().next()?.trim();
    (!line.is_empty()).then(|| line.to_string())
}

/// [`place_linker`] with the placement remembered.
///
/// A placement depends on the driver, the selection, the variables that
/// steer the driver's search, and what the searched locations hold. The
/// memo is keyed by the first three and validated against the last: every
/// directory the search could look in (the driver's program directories,
/// each `-B` directory, every PATH entry, the placed linker's directory)
/// and the linker's name inside each of them must look as they did. See
/// [`location_stamp`]. The caller probes the placed linker's release
/// identity on every call. A linker given by path needs no driver and is not memoised.
pub(crate) fn place_linker_memoized_for(
    memo_dir: &Path,
    driver: &Path,
    selection: &LinkerSelection,
    search: &DriverSearch,
    env: &InvocationEnv,
) -> Result<PathBuf> {
    let driver = env
        .resolve_program(driver)
        .context("resolving native linker driver")?;
    let LinkerQuery::Named(name) = selection.query()? else {
        return place_linker(&driver, selection, env);
    };
    // On WSL, validating the memo probes every mounted PATH directory and
    // linker candidate across the VM boundary, even when -B wins immediately.
    if env.var_os("WSL_DISTRO_NAME").is_some()
        && env
            .var_os("PATH")
            .is_some_and(|path| std::env::split_paths(&path).any(|dir| {
                let drive = dir.strip_prefix("/mnt").ok().and_then(|p| p.iter().next());
                matches!(drive.map(std::ffi::OsStr::as_encoded_bytes), Some([letter]) if letter.is_ascii_alphabetic())
            }))
    {
        return place_linker(&driver, selection, env);
    }
    let memo_dir = env
        .resolve(memo_dir)
        .context("resolving linker memo directory")?;
    if let Some(placed) = linker_placement_memo_for(&memo_dir, &driver, selection, env) {
        return Ok(placed);
    }
    let placed = place_linker(&driver, selection, env)?;
    record_linker_placement_memo(&memo_dir, &driver, selection, &name, &placed, search, env);
    Ok(placed)
}

#[derive(serde::Serialize, serde::Deserialize)]
struct LinkerPlacementMemo {
    placed: PathBuf,
    /// Searched location to its [`location_stamp`] when the memo was written.
    locations: BTreeMap<PathBuf, String>,
}

/// What a search location looks like, so a memo can tell it changed.
///
/// An existing path is its canonical target with that target's modification
/// and change times: renaming a file in or out of a directory, retargeting a
/// symlink on the way, or changing a file's mode all change it. A missing
/// path is just absent, so creating it changes the stamp too.
fn location_stamp(path: &Path) -> Option<String> {
    match std::fs::canonicalize(path) {
        Ok(target) => Some(format!(
            "{}\n{}",
            target.display(),
            directory_stamp(&target)?
        )),
        Err(_) => Some("absent".to_string()),
    }
}

fn location_matches(path: &Path, stamp: &str) -> bool {
    // Missing search candidates are common. A negative stat follows the
    // driver's symlink lookup without canonicalizing each path component.
    if stamp == "absent" {
        // A regular file in PATH cannot contain the candidate either.
        // Other errors leave the search unresolved and force a driver probe.
        return std::fs::metadata(path).is_err_and(|error| {
            matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            )
        });
    }
    location_stamp(path).as_deref() == Some(stamp)
}

fn linker_memo_digest(
    driver: &Path,
    selection: &LinkerSelection,
    env: &InvocationEnv,
) -> Option<String> {
    let crt_digest = crt_memo_digest(driver, env)?;
    let mut material = Material::new("linux-linker-placement-v1");
    material.push(crt_digest.as_bytes());
    for dir in selection.driver_search_dirs() {
        material.push(b"-B");
        material.push(dir.as_bytes());
    }
    material.push(selection.fuse_ld.as_deref().unwrap_or("").as_bytes());
    material.push(selection.ld_path.as_deref().unwrap_or("").as_bytes());
    Some(material.digest())
}

fn linker_placement_memo_for(
    memo_dir: &Path,
    driver: &Path,
    selection: &LinkerSelection,
    env: &InvocationEnv,
) -> Option<PathBuf> {
    let digest = linker_memo_digest(driver, selection, env)?;
    let path = probe_memo::memo_path(memo_dir, "linker-placement", "json", &digest);
    let body = probe_memo::read_verified(&path, &digest)?;
    let memo: LinkerPlacementMemo = serde_json::from_str(&body).ok()?;
    if memo.locations.is_empty() {
        return None;
    }
    for (location, stamp) in &memo.locations {
        if !location_matches(location, stamp) {
            return None;
        }
    }
    memo.placed.is_file().then_some(memo.placed)
}

fn record_linker_placement_memo(
    memo_dir: &Path,
    driver: &Path,
    selection: &LinkerSelection,
    name: &str,
    placed: &Path,
    search: &DriverSearch,
    env: &InvocationEnv,
) {
    let Some(digest) = linker_memo_digest(driver, selection, env) else {
        return;
    };
    let mut directories = search.directories(driver, "programs:", env);
    directories.extend(
        selection
            .driver_search_dirs()
            .filter_map(|dir| env.resolve(Path::new(dir))),
    );
    if let Some(path) = env.var_os("PATH") {
        directories.extend(std::env::split_paths(&path).filter_map(|dir| env.resolve(&dir)));
    }
    directories.extend(placed.parent().map(Path::to_path_buf));
    let mut locations = BTreeMap::new();
    for directory in directories {
        for location in [directory.join(name), directory] {
            let Some(stamp) = location_stamp(&location) else {
                // A location that cannot be described cannot validate a memo.
                return;
            };
            locations.insert(location, stamp);
        }
    }
    let memo = LinkerPlacementMemo {
        placed: placed.to_path_buf(),
        locations,
    };
    if let Ok(body) = serde_json::to_string(&memo) {
        probe_memo::write_verified(
            &probe_memo::memo_path(memo_dir, "linker-placement", "json", &digest),
            &digest,
            &body,
        );
    }
}

/// Identity of the SDK a macOS link builds against.
///
/// Version + build version pin the libraries. The path is not folded: Command
/// Line Tools vs Xcode spell the same SDK differently and would over-key.
/// `SDKROOT`, when set, is the SDK that is queried — reporting the default
/// SDK's version beside another SDK's root would describe an SDK no link used.
///
/// An absolute SDKROOT supplies the SDK's metadata directly. For a named or
/// default SDK, ask xcrun for its identity, falling back to the metadata at
/// the path it selects if the version and build queries fail.
#[cfg(all(test, target_os = "macos"))]
pub(crate) fn sdk_identity_for(root: Option<String>) -> Result<Option<String>> {
    sdk_identity_for_invocation(root, &InvocationEnv::capture())
}

#[cfg(target_os = "macos")]
pub(crate) fn sdk_identity_for_invocation(
    root: Option<String>,
    env: &InvocationEnv,
) -> Result<Option<String>> {
    sdk_identity_with_queries(root.as_deref(), env, |arguments| xcrun(arguments, env)).map(Some)
}

#[cfg(any(test, target_os = "macos"))]
fn sdk_identity_with_queries(
    root: Option<&str>,
    env: &InvocationEnv,
    mut query: impl FnMut(&[&str]) -> Result<String>,
) -> Result<String> {
    // Some xcrun implementations reject absolute paths as SDK names.
    if let Some(path) = root.map(Path::new).filter(|path| path.is_absolute())
        && let Ok(identity) = identity_from_sdk_root(path)
    {
        return Ok(identity);
    }

    let sdk = root.unwrap_or("macosx");
    let metadata = (|| -> Result<String> {
        let version = query(&["--sdk", sdk, "--show-sdk-version"])?;
        let build = query(&["--sdk", sdk, "--show-sdk-build-version"])?;
        Ok(format!("{version} ({build})"))
    })();
    let probe_error = match metadata {
        Ok(identity) => return Ok(identity),
        Err(error) => error,
    };
    if let Some(root) = root {
        let path = env
            .resolve(Path::new(root))
            .context("resolving selected SDK root")?;
        if path.is_dir() {
            return identity_from_sdk_root(&path);
        }
    }
    let selected = query(&["--sdk", sdk, "--show-sdk-path"]).with_context(|| {
        format!("locating SDK {sdk} after metadata query failed: {probe_error:#}")
    })?;
    let path = env
        .resolve(Path::new(&selected))
        .context("resolving located SDK path")?;
    identity_from_sdk_root(&path)
}

/// `ProductVersion` / `ProductBuildVersion` as `xcrun --show-sdk-version` and
/// `--show-sdk-build-version` report them for this root.
///
/// Compiled in tests on every OS so the Linux mutation lane can kill mutants
/// in the plist fallback (`#[cfg(any(test, target_os = "macos"))]`).
#[cfg(any(test, target_os = "macos"))]
fn identity_from_sdk_root(root: &Path) -> Result<String> {
    let plist = root.join("System/Library/CoreServices/SystemVersion.plist");
    let body = std::fs::read_to_string(&plist)
        .with_context(|| format!("reading SDK identity from {}", plist.display()))?;
    let version = plist_string(&body, "ProductVersion").ok_or_else(|| {
        anyhow::anyhow!(
            "{} has no ProductVersion; not a usable macOS SDK",
            plist.display()
        )
    })?;
    let build = plist_string(&body, "ProductBuildVersion").ok_or_else(|| {
        anyhow::anyhow!(
            "{} has no ProductBuildVersion; not a usable macOS SDK",
            plist.display()
        )
    })?;
    Ok(format!("{version} ({build})"))
}

#[cfg(any(test, target_os = "macos"))]
fn plist_string(body: &str, key: &str) -> Option<String> {
    let needle = format!("<key>{key}</key>");
    let rest = body.split(&needle).nth(1)?;
    let rest = rest.trim_start().strip_prefix("<string>")?;
    let (value, _) = rest.split_once("</string>")?;
    let value = value.trim();
    (!value.is_empty()).then(|| value.to_string())
}

#[cfg(all(test, not(target_os = "macos")))]
pub(crate) fn sdk_identity_for(root: Option<String>) -> Result<Option<String>> {
    sdk_identity_for_invocation(root, &InvocationEnv::capture())
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn sdk_identity_for_invocation(
    _root: Option<String>,
    _env: &InvocationEnv,
) -> Result<Option<String>> {
    Ok(None)
}

#[cfg(target_os = "macos")]
fn xcrun(arguments: &[&str], env: &InvocationEnv) -> Result<String> {
    let description = format!("xcrun {}", arguments.join(" "));
    let output = env
        .command("xcrun")
        .with_context(|| format!("resolving {description}"))?
        .args(arguments)
        .invocation_output()
        .with_context(|| format!("running {description}"))?;
    anyhow::ensure!(
        output.status.success(),
        "{description} failed ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr).trim(),
    );
    let value = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    anyhow::ensure!(
        !value.is_empty(),
        "{description} returned an empty SDK identity"
    );
    Ok(value)
}

/// Encode resolved CRT objects as a stable `name=digest` list.
pub(crate) fn encode_crt_objects(objects: &BTreeMap<String, String>) -> String {
    let mut encoded = String::new();
    for (name, digest) in objects {
        if !encoded.is_empty() {
            encoded.push('\n');
        }
        encoded.push_str(name);
        encoded.push('=');
        encoded.push_str(digest);
    }
    encoded
}

/// The tools and SDK selected by a native MSVC link.
///
/// The values are intentionally banners and versions rather than paths. The
/// paths select the tools and libraries on this machine; absolute paths would
/// make a cache key differ for every Visual Studio installation. Library
/// contents are retained as hashes because a version directory can be
/// replaced in place by a servicing update. Explicit manifest inputs also
/// pin the selected external merger's path and original file bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WindowsMsvcIdentity {
    pub(crate) linker: String,
    pub(crate) compiler: String,
    pub(crate) toolset: String,
    pub(crate) sdk: String,
    pub(crate) ucrt: String,
    pub(crate) architecture: String,
    pub(crate) libraries: BTreeMap<String, String>,
    /// Wrapper script digest and extra flags it injects. Firefox's
    /// `cargo-host-linker.bat` supplies flags via `MOZ_CARGO_WRAP_*`. A
    /// script that names `link.exe` or `lld-link.exe` contributes its bytes
    /// and no flags. Empty when rustc invoked the linker directly.
    pub(crate) wrapper: Option<(String, Vec<String>)>,
    /// Only explicit manifest inputs need the external merger's selected
    /// path and original bytes. Ordinary link identities retain their format.
    pub(crate) manifest_tool: Option<(PathBuf, String)>,
}

impl WindowsMsvcIdentity {
    /// Keys explicit default libraries using the runtime's LINK search results.
    ///
    /// `default:index:name` entries record request presence and order even though
    /// the runtime map already contains the selected bytes for each name.
    /// Missing libraries fail closed even when NODEFAULTLIB might suppress them.
    pub(crate) fn with_default_libraries(
        mut self,
        libraries: &[WindowsDefaultLibrary],
    ) -> Result<Self> {
        for (index, WindowsDefaultLibrary(name)) in libraries.iter().enumerate() {
            let digest = self
                .libraries
                .get(*name)
                .with_context(|| format!("DEFAULTLIB:{name} has no selected runtime library"))?
                .clone();
            self.libraries
                .insert(format!("default:{index}:{name}"), digest);
        }
        Ok(self)
    }

    /// Stable, sorted representation suitable for a length-prefixed key field.
    pub(crate) fn encode(&self) -> String {
        let mut fields = vec![
            format!("architecture={}", self.architecture),
            format!("compiler={}", self.compiler),
            format!("linker={}", self.linker),
            format!("msvc={}", self.toolset),
            format!("sdk={}", self.sdk),
            format!("ucrt={}", self.ucrt),
        ];
        if let Some((digest, extra)) = &self.wrapper {
            fields.push(format!("wrapper={digest}"));
            for flag in extra {
                fields.push(format!("wrapper_flag={flag}"));
            }
        }
        if let Some((path, digest)) = &self.manifest_tool {
            let path = hex::encode(path.as_os_str().as_encoded_bytes());
            fields.push(format!(
                "manifest_tool.v1={}:{}={}:{}",
                path.len(),
                path,
                digest.len(),
                digest
            ));
        }
        fields.extend(
            self.libraries
                .iter()
                .map(|(name, digest)| format!("lib:{name}={digest}")),
        );
        fields.join("\n")
    }
}

/// A snapshot of the Windows toolchain environment. Keeping this as an input
/// makes discovery tests deterministic on non-Windows hosts and avoids tests
/// accidentally probing the developer's installed toolchain.
#[derive(Debug, Clone, Default)]
pub(crate) struct WindowsProbeEnvironment {
    pub(crate) variables: BTreeMap<String, String>,
    pub(crate) path: Vec<PathBuf>,
    pub(crate) cwd: Option<PathBuf>,
    /// Only explicit DEFAULTLIB requests opt into closed-container validation.
    pub(crate) requested_default_libraries: Vec<WindowsDefaultLibrary>,
    /// The tool directories of rustc's sysroots (see [`rustc_tool_dir`]).
    /// rustc puts them before `PATH` for the linker it runs, so a linker
    /// named without a directory is looked up there first.
    rustc_tool_dirs: Vec<PathBuf>,
    default_linker: Option<PathBuf>,
    compiler: Option<PathBuf>,
    linker_command_env: Vec<(OsString, OsString)>,
    compiler_command_env: Vec<(OsString, OsString)>,
}

fn collect_unicode_environment(
    variables: impl IntoIterator<Item = (OsString, OsString)>,
) -> Result<BTreeMap<String, String>> {
    variables
        .into_iter()
        .map(|(name, value)| {
            let name = name.into_string().map_err(|_| {
                anyhow::anyhow!("process environment contains a non-Unicode variable name")
            })?;
            let value = value.into_string().map_err(|_| {
                anyhow::anyhow!("process environment variable {name} has a non-Unicode value")
            })?;
            Ok((name, value))
        })
        .collect()
}

impl WindowsProbeEnvironment {
    #[cfg(test)]
    pub(crate) fn current() -> Result<Self> {
        Self::from_invocation(&InvocationEnv::capture())
    }

    pub(crate) fn from_invocation(env: &InvocationEnv) -> Result<Self> {
        let variables = collect_unicode_environment(env.vars_os())?;
        let path = env
            .var_os("PATH")
            .map(|value| std::env::split_paths(&value).collect())
            .unwrap_or_default();
        let cwd = env.cwd().map(Path::to_path_buf);
        Ok(Self {
            variables,
            path,
            cwd,
            ..Self::default()
        })
    }

    fn root_invocation_paths(&mut self, env: &InvocationEnv) -> Result<()> {
        self.path = self
            .path
            .iter()
            .map(|path| {
                env.resolve(path)
                    .context("resolving Windows tool search directory")
            })
            .collect::<Result<_>>()?;
        for name in [
            "VCToolsInstallDir",
            "WindowsSdkDir",
            "UniversalCRTSdkDir",
            "VCINSTALLDIR",
            "VSINSTALLDIR",
            "ProgramFiles",
            "ProgramFiles(x86)",
        ] {
            if let Some(value) = self.var(name) {
                let rooted = env
                    .resolve(Path::new(value))
                    .context("resolving Windows toolchain root")?;
                self.variables
                    .retain(|key, _| !key.eq_ignore_ascii_case(name));
                self.variables.insert(
                    name.to_string(),
                    rooted
                        .to_str()
                        .context("Windows toolchain root is not Unicode")?
                        .to_string(),
                );
            }
        }
        if let Some(value) = self.var("LIB") {
            let dirs = value
                .split(';')
                .filter(|value| !value.trim().is_empty())
                .map(|value| {
                    env.resolve(Path::new(value))
                        .context("resolving Windows LIB directory")
                        .and_then(|path| {
                            path.to_str()
                                .map(str::to_string)
                                .context("Windows LIB directory is not Unicode")
                        })
                })
                .collect::<Result<Vec<_>>>()?;
            self.variables
                .retain(|key, _| !key.eq_ignore_ascii_case("LIB"));
            self.variables.insert("LIB".to_string(), dirs.join(";"));
        }
        Ok(())
    }

    fn var(&self, name: &str) -> Option<&str> {
        self.variables
            .iter()
            .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
            .filter(|value| !value.trim().is_empty())
    }

    #[cfg(any(windows, test))]
    fn contains_var(&self, name: &str) -> bool {
        self.variables
            .keys()
            .any(|candidate| candidate.eq_ignore_ascii_case(name))
    }

    #[cfg(any(windows, test))]
    fn set_var(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        self.variables
            .retain(|candidate, _| !candidate.eq_ignore_ascii_case(&name));
        self.variables.insert(name, value.into());
    }

    /// `find-msvc-tools` may run `cl.exe` without arguments to infer the
    /// developer prompt's target architecture. `CL` and `_CL_` are implicit
    /// compiler arguments, so that probe could compile a caller-provided file.
    /// Refuse only the environment shape which reaches that fallback.
    #[cfg(any(windows, test))]
    fn validate_discovery_probe(&self) -> Result<()> {
        // find-msvc-tools treats even an empty marker as evidence that it is
        // running inside a developer environment.
        let developer_environment =
            self.contains_var("VCINSTALLDIR") || self.contains_var("VSTEL_MSBuildProjectFullPath");
        let target_requires_probe = self.var("VSCMD_ARG_TGT_ARCH").is_none();
        let compiler_inputs = self.var("CL").is_some() || self.var("_CL_").is_some();
        if developer_environment && target_requires_probe && compiler_inputs {
            bail!(
                "cannot discover MSVC safely: CL/_CL_ may be executed while the developer prompt target is unknown"
            );
        }
        Ok(())
    }

    #[cfg(any(windows, test))]
    fn set_var_if_missing(&mut self, name: &str, value: impl Into<String>) {
        if self.var(name).is_none() {
            self.set_var(name, value);
        }
    }

    #[cfg(any(windows, test))]
    fn refresh_path(&mut self) {
        if let Some(path) = self.var("PATH") {
            self.path = std::env::split_paths(path).collect();
        }
    }

    /// Installed-toolchain discovery. Not memoised: which toolset and SDK
    /// discovery selects depends on state only `find-msvc-tools` reads (the
    /// toolset default file, SDK registry roots, per-version eligibility),
    /// so a memo keyed on anything less would serve a stale selection.
    #[cfg(windows)]
    fn augment_from_installed_msvc(
        &mut self,
        architecture: &str,
        env: &InvocationEnv,
        hash_tool: &dyn Fn(&Path) -> Result<String>,
    ) -> Result<()> {
        let _trace = crate::phase_trace::phase("native_msvc_discovery");
        self.validate_discovery_probe()?;
        // find-msvc-tools' architecture fallback spawns cl.exe with inherited
        // process state. Supply the result of our own isolated banner probe.
        let needs_architecture = self.var("VSCMD_ARG_TGT_ARCH").is_none()
            && (self.contains_var("VCINSTALLDIR")
                || self.contains_var("VSTEL_MSBuildProjectFullPath"));
        if needs_architecture && let Some(compiler) = path_lookup(self, "cl.exe") {
            let banner = run_windows_tool_for(WindowsTool::Cl, &compiler, &[], env, hash_tool)?;
            let selected = banner
                .split(|character: char| !character.is_ascii_alphanumeric())
                .filter_map(architecture_alias)
                .next()
                .context("cl.exe banner does not identify its target architecture")?;
            self.set_var("VSCMD_ARG_TGT_ARCH", selected);
        }
        use kache_protocol::execution::{NativeString, windows::Discovery};
        let mut variables = self
            .variables
            .iter()
            .filter(|(name, _)| !name.eq_ignore_ascii_case("PATH"))
            .map(|(name, value)| {
                (
                    NativeString::capture(name.as_ref()),
                    NativeString::capture(value.as_ref()),
                )
            })
            .collect::<Vec<_>>();
        let path = std::env::join_paths(&self.path).context("encoding MSVC discovery PATH")?;
        variables.push((
            NativeString::capture("PATH".as_ref()),
            NativeString::capture(&path),
        ));
        let request = Discovery {
            architecture: architecture.to_owned(),
            env: variables,
        };
        let tools = if let Some(broker) = crate::invocation::io::current().broker() {
            broker.discover_msvc(request)?
        } else {
            kache_ipc::windows_msvc::discover(&request)?
        };
        let decode_tool = |tool: kache_protocol::execution::windows::Tool| -> Result<_> {
            let path = PathBuf::from(tool.path.decode()?);
            let environment = tool
                .env
                .into_iter()
                .map(|(name, value)| Ok((name.decode()?, value.decode()?)))
                .collect::<Result<Vec<_>>>()?;
            Ok((path, environment))
        };
        let linker = tools.linker.map(decode_tool).transpose()?;
        let compiler = tools.compiler.map(decode_tool).transpose()?;
        // rustc applies link.exe's discovered environment even for an explicit
        // linker. The compiler environment belongs only to its banner probe.
        if let Some((path, environment)) = linker.as_ref() {
            for (name, value) in environment {
                self.set_var(
                    name.to_str()
                        .context("MSVC discovery environment name is not Unicode")?,
                    value
                        .to_str()
                        .context("MSVC discovery environment value is not Unicode")?,
                );
            }
            self.refresh_path();
            if let Some(version) = path_version(&path.to_string_lossy(), "MSVC") {
                self.set_var_if_missing("VCToolsVersion", version);
            }
            if let Some(version) = tools.sdk_version {
                self.set_var_if_missing("WindowsSDKVersion", version);
            }
            if let Some(version) = tools.ucrt_version {
                self.set_var_if_missing("UCRTVersion", version);
            }
        }
        if let Some((path, environment)) = linker {
            self.default_linker = Some(path);
            self.linker_command_env = environment;
        }
        if let Some((path, environment)) = compiler {
            self.compiler = Some(path);
            self.compiler_command_env = environment;
        }
        Ok(())
    }

    #[cfg(not(windows))]
    fn augment_from_installed_msvc(
        &mut self,
        _architecture: &str,
        _env: &InvocationEnv,
        _hash_tool: &dyn Fn(&Path) -> Result<String>,
    ) -> Result<()> {
        Ok(())
    }

    fn command_environment(&self, tool: WindowsTool, path: &Path) -> &[(OsString, OsString)] {
        match tool {
            WindowsTool::Link | WindowsTool::LldLink => &self.linker_command_env,
            WindowsTool::Cl if self.compiler.as_deref() == Some(path) => &self.compiler_command_env,
            WindowsTool::Cl => &[],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WindowsTool {
    Link,
    LldLink,
    Cl,
}

impl WindowsTool {
    fn name(self) -> &'static str {
        match self {
            Self::Link => "link.exe",
            Self::LldLink => "lld-link.exe",
            Self::Cl => "cl.exe",
        }
    }
}

/// Return the canonical MSVC architecture spelling for a rustc target.
pub(crate) fn windows_msvc_architecture(target: &str) -> Option<&'static str> {
    let arch = target.split('-').next()?.to_ascii_lowercase();
    match arch.as_str() {
        "x86_64" | "amd64" => Some("x64"),
        "i686" | "i586" | "i386" | "x86" => Some("x86"),
        "aarch64" | "arm64" => Some("arm64"),
        "thumbv7a" | "arm" => Some("arm"),
        _ => None,
    }
}

/// Whether `target` is a native Windows MSVC target (as opposed to GNU or a
/// different OS). The caller separately checks that it equals rustc's host.
pub(crate) fn is_windows_msvc_target(target: &str) -> bool {
    target
        .split('-')
        .any(|component| component.eq_ignore_ascii_case("windows"))
        && target
            .split('-')
            .any(|component| component.eq_ignore_ascii_case("msvc"))
}

/// Whether a `-C link-arg`/`link-args` value hands the COFF linker an input
/// the native MSVC identity does not hash.
///
/// Argument text alone does not key the bytes a path names. The caller must
/// either identify and hash a supported input with
/// [`windows_link_argument_input_files`] or refuse the link. Two shapes are
/// recognised after splitting the commas and whitespace that `-Wl,` and
/// `link-args` use to carry several tokens:
///
/// - a token naming a linker input by extension (`.lib`, `.a`, `.obj`, `.o`,
///   `.res`, `.def`, `.exp`, `.manifest`), bare or as an option value;
/// - a `/OPTION:` or `-OPTION:` (also `=`) whose value is a file the linker
///   reads or writes beside the executable: `/DEF`, `/DEFAULTLIB`,
///   `/WHOLEARCHIVE:lib`, `/STUB`, `/KEYFILE`, `/PGD`, `/NATVIS`,
///   `/SOURCELINK`, `/MANIFESTINPUT`, the CLR `/ASSEMBLY*` inputs, and the
///   side outputs `/MANIFESTFILE`, `/PDBSTRIPPED`, `/PDB`, `/IMPLIB`, `/ILK`.
///
/// Both checks are ASCII case-insensitive because LINK is. `/LIBPATH` is not
/// listed: its directory is modeled by the caller. `/MAP`, `/ORDER:@file`
/// and `@response` files are refused earlier by the generic side-file check.
/// Libraries requested through `-l` never reach this function; they are
/// resolved and hashed by [`hash_windows_selected_libraries`].
/// `NODEFAULTLIB` names exclusions, not input files. Single DEFAULTLIB options
/// for modeled CRT names are parsed by [`windows_link_argument_input_files`]
/// before this conservative file-input check;
/// [`WindowsMsvcIdentity::with_default_libraries`] requires their selected hashes.
pub(crate) fn windows_link_argument_has_unmodeled_input(value: &str) -> bool {
    value
        .split([',', ' ', '\t', '\n', '\r'])
        .map(|token| token.trim_matches('"'))
        .any(|token| {
            if let Some(option) = token.strip_prefix(['/', '-']) {
                let name = option
                    .split_once([':', '='])
                    .map_or(option, |(name, _)| name);
                if name.eq_ignore_ascii_case("NODEFAULTLIB") {
                    return false;
                }
            }
            link_token_names_input_file(token) || windows_link_token_is_file_option(token)
        })
}

/// A bare or option-value token whose extension marks a linker input file.
pub(crate) fn link_token_names_input_file(token: &str) -> bool {
    ends_with_ignore_ascii_case(token, ".lib")
        || ends_with_ignore_ascii_case(token, ".a")
        || ends_with_ignore_ascii_case(token, ".obj")
        || ends_with_ignore_ascii_case(token, ".o")
        || ends_with_ignore_ascii_case(token, ".res")
        || ends_with_ignore_ascii_case(token, ".def")
        || ends_with_ignore_ascii_case(token, ".exp")
        || ends_with_ignore_ascii_case(token, ".manifest")
}

/// A `/NAME:value` or `-NAME=value` option that needs file handling beyond
/// its argument text. A bare `/WHOLEARCHIVE` applies to the inputs rustc
/// already passes and carries no file of its own.
fn windows_link_token_is_file_option(token: &str) -> bool {
    let Some(option) = token.strip_prefix(['/', '-']) else {
        return false;
    };
    let (name, value) = match option.split_once([':', '=']) {
        Some((name, value)) => (name, Some(value)),
        None => (option, None),
    };
    let named = |candidate: &str| name.eq_ignore_ascii_case(candidate);
    named("DEF")
        || named("DEFAULTLIB")
        || (named("WHOLEARCHIVE") && value.is_some())
        || named("STUB")
        || named("KEYFILE")
        || named("PGD")
        || named("NATVIS")
        || named("SOURCELINK")
        || named("MANIFESTINPUT")
        // This option can enable a side-by-side manifest output. Until the
        // effective EMBED context is modeled, no spelling is admitted.
        || named("MANIFESTDEPENDENCY")
        || named("ASSEMBLYMODULE")
        || named("ASSEMBLYRESOURCE")
        || named("ASSEMBLYLINKRESOURCE")
        || named("MANIFESTFILE")
        || named("PDBSTRIPPED")
        || named("PDB")
        || named("IMPLIB")
        || named("ILK")
        || (named("MANIFEST") && !manifest_value_writes_no_side_file(value))
}

/// Whether a `/MANIFEST` value keeps LINK from writing a side-by-side
/// `<output>.manifest` file, which the cache never captures: `NO`, or
/// `EMBED` (with or without `,ID=n`, whose comma splits it off before this).
fn manifest_value_writes_no_side_file(value: Option<&str>) -> bool {
    value.is_some_and(|value| {
        value.eq_ignore_ascii_case("NO") || value.eq_ignore_ascii_case("EMBED")
    })
}

/// Holds modeled inputs in Windows linker argument order.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum WindowsLinkInput {
    Resource(PathBuf),
    Manifest(PathBuf),
}

impl WindowsLinkInput {
    pub(crate) fn path(&self) -> &std::path::Path {
        match self {
            Self::Resource(path) | Self::Manifest(path) => path,
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct WindowsLinkArgumentInputs {
    pub files: Vec<WindowsLinkInput>,
    pub default_libraries: Vec<WindowsDefaultLibrary>,
}

/// Parses modeled inputs carried by one link-arg or link-args value.
///
/// Absolute compiled resources and `/MANIFESTINPUT` files carried by one
/// link-arg or whitespace-split link-args value. Their formats are checked by
/// the hasher. The manifest parser excludes elements that can name more files.
/// Objects and archives can name further inputs and stay refused.
///
/// A bare token is a possible input even without a recognized extension.
/// Embedded quotes, relative paths and C-driver spellings stay outside this
/// parser's accepted subset. Plain LINK options retain the existing guards.
/// DEFAULTLIB requests are limited to modeled CRT names and retain their order.
pub(crate) fn windows_link_argument_input_files(
    key: &str,
    value: &str,
) -> Option<WindowsLinkArgumentInputs> {
    let arguments: Vec<&str> = if key == "link-args" {
        value.split_whitespace().collect()
    } else {
        vec![value]
    };
    let mut inputs = WindowsLinkArgumentInputs::default();
    for argument in arguments {
        if let Some(library) = WindowsDefaultLibrary::parse(argument) {
            inputs.default_libraries.push(library);
        } else if windows_link_argument_has_unmodeled_input(argument) {
            inputs
                .files
                .push(windows_link_argument_input_file(argument)?);
        } else if !argument.starts_with(['/', '-']) {
            return None;
        }
    }
    Some(inputs)
}

fn windows_link_argument_input_file(argument: &str) -> Option<WindowsLinkInput> {
    if argument.contains('"') {
        return None;
    }
    if let Some((_, path)) = argument
        .strip_prefix(['/', '-'])
        .and_then(|option| option.split_once(':'))
        .filter(|(option, _)| option.eq_ignore_ascii_case("MANIFESTINPUT"))
    {
        return windows_absolute_path(path)
            .then(|| WindowsLinkInput::Manifest(PathBuf::from(path)));
    }
    (windows_absolute_path(argument) && ends_with_ignore_ascii_case(argument, ".res"))
        .then(|| WindowsLinkInput::Resource(PathBuf::from(argument)))
}

/// A Windows path that does not depend on a working directory or a current
/// drive: `C:\...` (or `C:/...`) or a UNC / device path (`\\server\share`,
/// `\\?\C:\...`). Spelled out rather than `Path::is_absolute` so the rule is
/// the same on every host that runs the tests.
pub(crate) fn windows_absolute_path(path: &str) -> bool {
    let bytes = path.as_bytes();
    let drive = bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'\\' | b'/');
    drive || (path.len() > 2 && path.starts_with(r"\\"))
}

pub(crate) fn ends_with_ignore_ascii_case(token: &str, suffix: &str) -> bool {
    token
        .len()
        .checked_sub(suffix.len())
        .and_then(|start| token.get(start..))
        .is_some_and(|tail| tail.eq_ignore_ascii_case(suffix))
}

/// What a `-C link-arg`/`link-args` value hands a Unix linker driver besides
/// flags: input files named by path, `-L` search directories and `-l`
/// libraries.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct LinkArgInputs {
    /// Linker inputs named by path, in argument order.
    pub files: Vec<PathBuf>,
    /// `-L` search directories, in argument order.
    pub dirs: Vec<PathBuf>,
    /// `-l` libraries as `(name, verbatim)`, in argument order. `-l:file`
    /// names the file itself.
    pub libs: Vec<(String, bool)>,
}

/// Parse one `link-arg` or `link-args` value (`key`) for a Unix link.
///
/// A `link-arg` is one driver argument and `link-args` splits on whitespace;
/// a `-Wl,` argument carries comma-separated linker tokens. A token that names
/// an input file by extension (see [`link_token_names_input_file`]), bare or
/// as the value of a `--option=value`, must be an absolute path, so the key
/// can hash the file the linker reads. The value of an option that names an
/// output or a pattern is skipped (see [`takes_non_input_value`]). `-L<dir>`
/// and `-L <dir>` add a search directory; any other search-path spelling
/// (`-L=`, `--library-path`, a dangling `-L`) is an error rather than a
/// directory we would not search. `-l<name>`, `-l <name>`, `--library=<name>`,
/// `--library <name>` and ld64's `-hidden-l<name>` and its kin (see
/// [`ld64_library_option`]) add a library for the caller to resolve.
pub(crate) fn unix_link_arg_inputs(key: &str, value: &str) -> Result<LinkArgInputs> {
    let arguments: Vec<&str> = if key == "link-args" {
        value.split_whitespace().collect()
    } else {
        vec![value]
    };
    let mut tokens = Vec::new();
    for argument in arguments {
        match argument.strip_prefix("-Wl,") {
            Some(payload) => tokens.extend(payload.split(',')),
            None => tokens.push(argument),
        }
    }
    let mut inputs = LinkArgInputs::default();
    let mut tokens = tokens.into_iter();
    let value_of = |option: &str, next: Option<&str>| {
        next.filter(|next| !next.is_empty())
            .map(str::to_string)
            .with_context(|| format!("`{option}` without a value in linker argument {value:?}"))
    };
    while let Some(token) = tokens.next() {
        if token == "-L" {
            inputs
                .dirs
                .push(PathBuf::from(value_of(token, tokens.next())?));
        } else if token.starts_with("-L=") || token.starts_with("--library-path") {
            bail!("unmodeled library search path {token:?} in linker argument {value:?}");
        } else if let Some(dir) = token.strip_prefix("-L") {
            inputs.dirs.push(PathBuf::from(dir));
        } else if token == "-l" || token == "--library" {
            inputs
                .libs
                .push(library_request(&value_of(token, tokens.next())?));
        } else if let Some(name) = token
            .strip_prefix("--library=")
            .or_else(|| token.strip_prefix("-l"))
            .or_else(|| ld64_library_option(token))
        {
            if name.is_empty() {
                bail!("`{token}` without a library in linker argument {value:?}");
            }
            inputs.libs.push(library_request(name));
        } else if takes_non_input_value(token) {
            if !token.contains('=') {
                tokens.next();
            }
        } else {
            let operand = match token.strip_prefix("--") {
                Some(_) => token.split_once('=').map_or(token, |(_, value)| value),
                None => token,
            };
            if link_token_names_input_file(operand) {
                if !Path::new(operand).is_absolute() {
                    bail!("linker input {operand:?} is not an absolute path");
                }
                inputs.files.push(PathBuf::from(operand));
            }
        }
    }
    Ok(inputs)
}

/// The name an ld64 `-<modifier>-l<name>` option asks for: `man ld` says each
/// of these looks the library up like `-l`, and `-hidden-l` and `-force-l`
/// take only an archive. `None` for any other token, `-rpath-link` included.
/// A token that starts with `-l` is a plain `-l`, as GNU ld reads it.
fn ld64_library_option(token: &str) -> Option<&str> {
    let (modifier, name) = token.strip_prefix('-')?.split_once("-l")?;
    matches!(
        modifier,
        "hidden"
            | "force"
            | "needed"
            | "reexport"
            | "upward"
            | "weak"
            | "assert-weak"
            | "delay"
            | "merge"
    )
    .then_some(name)
}

/// A `-l` name as `(name, verbatim)`: `:file` names the file itself.
fn library_request(name: &str) -> (String, bool) {
    match name.strip_prefix(':') {
        Some(file) => (file.to_string(), true),
        None => (name.to_string(), false),
    }
}

/// Whether `token` is a linker option whose value names an output or a
/// pattern, though it may end like an input: `--exclude-libs libssl.a`,
/// `--out-implib foo.dll.a`, `-object_path_lto lto.o`. Either dash count, with
/// the value after `=` or in the next token.
fn takes_non_input_value(token: &str) -> bool {
    let option = token.split_once('=').map_or(token, |(option, _)| option);
    option.strip_prefix('-').is_some_and(|option| {
        matches!(
            option.trim_start_matches('-'),
            "exclude-libs" | "out-implib" | "object_path_lto"
        )
    })
}

/// A tool's file name as Windows matches it: lowercase, without `.exe`.
fn windows_tool_stem(path: &Path) -> Option<String> {
    let name = path.file_name()?.to_string_lossy().to_ascii_lowercase();
    Some(match name.strip_suffix(".exe") {
        Some(stem) => stem.to_string(),
        None => name,
    })
}

fn windows_tool_from_name(path: &Path) -> Option<WindowsTool> {
    match windows_tool_stem(path)?.as_str() {
        "link" => Some(WindowsTool::Link),
        // rustc runs its own LLD, `rust-lld`, with `-flavor link` for an
        // MSVC target: that is lld-link.
        "lld-link" | "rust-lld" => Some(WindowsTool::LldLink),
        "cl" => Some(WindowsTool::Cl),
        _ => None,
    }
}

/// Whether `path` is rustc's LLD. It serves every LLD flavor and acts as
/// lld-link only when its arguments start with `-flavor link`.
pub(crate) fn is_rust_lld(path: &Path) -> bool {
    windows_tool_stem(path).is_some_and(|stem| stem == "rust-lld")
}

/// Whether `path` is the `rust-lld` in a sysroot's [`rustc_tool_dir`]. The
/// toolchain places the linker itself there, so its bytes determine its
/// banner. One found anywhere else may be a launcher.
fn is_bundled_rust_lld(path: &Path) -> bool {
    let bundled = || {
        let directory = path.parent()?;
        let host = directory.parent()?.file_name()?.to_str()?;
        Some(directory == rustc_tool_dir(directory.ancestors().nth(4)?, host))
    };
    is_rust_lld(path) && bundled().unwrap_or_default()
}

/// `<sysroot>/lib/rustlib/<host>/bin`, where rustc keeps the tools it
/// ships, `rust-lld` among them. rustc puts this directory before `PATH`
/// when it runs a linker.
pub(crate) fn rustc_tool_dir(sysroot: &Path, host: &str) -> PathBuf {
    sysroot.join("lib").join("rustlib").join(host).join("bin")
}

fn path_lookup(environment: &WindowsProbeEnvironment, name: &str) -> Option<PathBuf> {
    directory_lookup(&environment.path, name)
}

/// Where rustc finds a linker named without a directory: its sysroots'
/// tool directories, then `PATH`.
fn linker_lookup(environment: &WindowsProbeEnvironment, name: &str) -> Option<PathBuf> {
    directory_lookup(
        environment.rustc_tool_dirs.iter().chain(&environment.path),
        name,
    )
}

/// The first file named `name` in `directories`.
fn directory_lookup<'a>(
    directories: impl IntoIterator<Item = &'a PathBuf>,
    name: &str,
) -> Option<PathBuf> {
    let wanted = name.to_ascii_lowercase();
    let wanted = wanted.strip_suffix(".exe").unwrap_or(&wanted);
    directories.into_iter().find_map(|directory| {
        let candidate = directory.join(name);
        candidate.is_file().then_some(candidate).or_else(|| {
            // Tests and a few Unix-hosted Windows SDK shims omit `.exe` from
            // their fixture names; Windows itself is case-insensitive.
            std::fs::read_dir(directory)
                .ok()?
                .flatten()
                .find_map(|entry| {
                    let entry_name = entry.file_name().to_string_lossy().to_ascii_lowercase();
                    let entry_name = entry_name.strip_suffix(".exe").unwrap_or(&entry_name);
                    (entry_name == wanted)
                        .then_some(entry.path())
                        .filter(|path| path.is_file())
                })
        })
    })
}

/// Observe each directory before testing it, including absent directories.
/// The observer must guard its nearest existing ancestor when it is absent.
/// Record only the precise NotFound observations used by this selection.
pub(crate) fn select_windows_manifest_tool<Observe, RecordAbsence>(
    search_dirs: &[PathBuf],
    shadow_dirs: &[PathBuf],
    observe: Observe,
    record_absence: RecordAbsence,
) -> Result<PathBuf>
where
    Observe: Fn(&Path) -> Result<()>,
    RecordAbsence: Fn(&Path) -> Result<()>,
{
    for directory in shadow_dirs {
        observe(directory)?;
        let candidate = directory.join("mt.exe");
        match std::fs::symlink_metadata(&candidate) {
            Ok(_) => bail!(
                "manifest merger shadow {} is not modeled",
                candidate.display()
            ),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                record_absence(&candidate)?
            }
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("inspecting manifest merger shadow {}", candidate.display())
                });
            }
        }
    }
    for directory in search_dirs {
        observe(directory)?;
        let candidate = directory.join("mt.exe");
        match std::fs::symlink_metadata(&candidate) {
            Ok(metadata) if metadata.is_file() => return Ok(candidate),
            Ok(_) => bail!(
                "manifest merger {} is not a regular file",
                candidate.display()
            ),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                record_absence(&candidate)?
            }
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("inspecting manifest merger {}", candidate.display())
                });
            }
        }
    }
    bail!("mt.exe was not found in the effective native linker PATH")
}

/// Hashing and negative-lookup guards belong to the invocation's FileHasher.
pub(crate) struct WindowsManifestProbe<'a> {
    pub hash_tool: &'a dyn Fn(&Path) -> Result<String>,
    pub observe_directory: &'a dyn Fn(&Path) -> Result<()>,
    pub record_absence: &'a dyn Fn(&Path) -> Result<()>,
}

#[cfg(windows)]
fn windows_manifest_system_directories() -> Result<Vec<PathBuf>> {
    use std::os::windows::ffi::OsStringExt as _;
    use windows_sys::Win32::System::SystemInformation::{
        GetSystemDirectoryW, GetWindowsDirectoryW,
    };

    fn query_windows_manifest_directory(
        get: unsafe extern "system" fn(*mut u16, u32) -> u32,
    ) -> Result<PathBuf> {
        let mut buffer = vec![0u16; 32_768];
        // These APIs return the required size if the buffer is too short.
        // SAFETY: both callers provide a Windows directory query; the buffer
        // is writable for the advertised number of UTF-16 code units.
        let len = unsafe { get(buffer.as_mut_ptr(), buffer.len() as u32) } as usize;
        if len == 0 || len >= buffer.len() {
            bail!("cannot identify the Windows manifest-merger search directories");
        }
        Ok(PathBuf::from(OsString::from_wide(&buffer[..len])))
    }
    let system = query_windows_manifest_directory(GetSystemDirectoryW)?;
    let windows = query_windows_manifest_directory(GetWindowsDirectoryW)?;
    Ok(vec![system, windows.join("System"), windows])
}

#[cfg(not(windows))]
fn windows_manifest_system_directories() -> Result<Vec<PathBuf>> {
    bail!("native Windows manifest-merger discovery requires Windows")
}

fn key_windows_manifest_tool(
    identity: &mut WindowsMsvcIdentity,
    linker: &Path,
    environment: &WindowsProbeEnvironment,
    system_dirs: &[PathBuf],
    probe: WindowsManifestProbe<'_>,
) -> Result<()> {
    if identity.wrapper.is_some() {
        bail!("linker wrappers are not modeled for manifest inputs");
    }
    let mut shadows = vec![
        linker
            .parent()
            .context("selected linker has no parent directory")?
            .to_path_buf(),
        environment
            .cwd
            .clone()
            .context("manifest input requires the invocation working directory")?,
    ];
    shadows.extend_from_slice(system_dirs);
    let search_dirs = environment
        .rustc_tool_dirs
        .iter()
        .chain(&environment.path)
        .cloned()
        .collect::<Vec<_>>();
    let path = select_windows_manifest_tool(
        &search_dirs,
        &shadows,
        probe.observe_directory,
        probe.record_absence,
    )?;
    let digest = (probe.hash_tool)(&path)
        .with_context(|| format!("hashing manifest merger {}", path.display()))?;
    identity.manifest_tool = Some((path, digest));
    Ok(())
}

fn is_path_like(path: &Path) -> bool {
    path.to_string_lossy()
        .chars()
        .any(|character| matches!(character, '/' | '\\'))
}

fn architecture_alias(value: &str) -> Option<&'static str> {
    match value.trim().to_ascii_lowercase().as_str() {
        "x64" | "amd64" => Some("x64"),
        "x86" | "win32" => Some("x86"),
        "arm64" | "aarch64" => Some("arm64"),
        "arm" => Some("arm"),
        _ => None,
    }
}

fn selected_architecture(
    environment: &WindowsProbeEnvironment,
    target_architecture: &str,
) -> Result<String> {
    let expected = architecture_alias(target_architecture)
        .context("unsupported Windows MSVC target architecture")?;
    for variable in ["VSCMD_ARG_TGT_ARCH", "Platform", "TARGET_ARCH"] {
        if let Some(value) = environment.var(variable) {
            let selected = architecture_alias(value).with_context(|| {
                format!("{variable} contains an unknown MSVC architecture `{value}`")
            })?;
            if selected != expected {
                bail!("MSVC {variable} selects {selected}, but rustc target selects {expected}");
            }
        }
    }
    if let Some(value) = environment.var("VSCMD_ARG_HOST_ARCH") {
        architecture_alias(value).with_context(|| {
            format!("VSCMD_ARG_HOST_ARCH contains an unknown architecture `{value}`")
        })?;
    }
    Ok(expected.to_string())
}

fn selected_compiler(
    environment: &WindowsProbeEnvironment,
    target_architecture: &str,
) -> Result<PathBuf> {
    if let Some(compiler) = environment.compiler.as_ref() {
        return compiler
            .is_file()
            .then(|| compiler.clone())
            .context("installed MSVC discovery returned an unreadable cl.exe");
    }

    // VCToolsInstallDir is more reliable than PATH when a developer has both
    // x86 and x64 VS prompts open. It also gives us an architecture check.
    if let Some(root) = environment.var("VCToolsInstallDir") {
        let host_arch = match environment.var("VSCMD_ARG_HOST_ARCH") {
            Some(value) => architecture_alias(value).with_context(|| {
                format!("VSCMD_ARG_HOST_ARCH contains an unknown architecture `{value}`")
            })?,
            None => target_architecture,
        };
        let root = PathBuf::from(root);
        for candidate in [
            root.join("bin").join(format!("Host{host_arch}")),
            root.join("bin"),
        ] {
            let candidate = candidate.join(target_architecture).join("cl.exe");
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
        bail!(
            "VCToolsInstallDir has no cl.exe for host {host_arch} and target {target_architecture}"
        );
    }

    path_lookup(environment, "cl.exe")
        .context("selected cl.exe is not on PATH and installed MSVC discovery found none")
}

fn validate_tool_banner(tool: WindowsTool, output: &str) -> Result<String> {
    // Keep the version-bearing line. `/Bv` emits paths and other diagnostics
    // alongside the compiler banner; folding the first line would make the
    // key depend on those machine-local details.
    let version_line = output.lines().map(str::trim).find(|line| {
        let line = line.to_ascii_lowercase();
        match tool {
            WindowsTool::Link => {
                line.contains("microsoft")
                    && line.contains("incremental linker")
                    && line.contains("version")
            }
            WindowsTool::LldLink => {
                let mut words = line.split_ascii_whitespace();
                words.next() == Some("lld")
                    && words
                        .next()
                        .is_some_and(|word| word.bytes().any(|byte| byte.is_ascii_digit()))
            }
            // A localized Visual Studio translates the words around the
            // version (kunobi-ninja/kache#1979), and a console code page
            // other than UTF-8 turns them into replacement characters and
            // stray letters. `Microsoft`, `C/C++` and the version number
            // are left in ASCII, so the line is found by those alone.
            WindowsTool::Cl => {
                line.contains("microsoft")
                    && line.contains("c/c++")
                    && dotted_version(&line).is_some()
            }
        }
    });
    version_line
        .map(|line| match tool {
            WindowsTool::Cl => cl_banner_in_english(line),
            WindowsTool::Link | WindowsTool::LldLink => line.to_owned(),
        })
        .with_context(|| format!("{} returned an unrecognized version banner", tool.name()))
}

/// The `cl.exe` banner `line` as an English Visual Studio prints it. One
/// compiler must have one identity, and the bytes of a translated banner follow
/// the install's language and the console's code page. An ASCII line reads the
/// same in every code page and is left alone.
fn cl_banner_in_english(line: &str) -> String {
    let architecture = line
        .split(|character: char| !character.is_ascii_alphanumeric())
        .find(|word| architecture_alias(word).is_some());
    match (dotted_version(line), architecture) {
        (Some(version), Some(architecture)) if !line.is_ascii() => {
            format!("Microsoft (R) C/C++ Optimizing Compiler Version {version} for {architecture}")
        }
        _ => line.to_owned(),
    }
}

/// The first version number of at least three dotted parts in `line`, such as
/// `19.43.34809` or `19.44.35207.1`. The class is ASCII `[0-9]`: the version
/// prints in ASCII digits, and the lossy decode of a banner in another code
/// page leaves ASCII bytes as they are.
fn dotted_version(line: &str) -> Option<&str> {
    static DOTTED_VERSION: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"[0-9]+(?:\.[0-9]+){2,}").expect("the version pattern compiles")
    });
    DOTTED_VERSION.find(line).map(|version| version.as_str())
}

#[cfg(test)]
fn windows_tool_command(
    tool: WindowsTool,
    path: &Path,
    environment: &[(OsString, OsString)],
) -> Command {
    windows_tool_command_for(tool, path, environment, &InvocationEnv::capture())
        .expect("test tool command has a working directory")
}

/// The directory a tool prints its banner in: its own, whatever directory the
/// compiler was started in. Cargo starts rustc for each registry package in
/// that package's directory. Windows also searches the current directory for
/// DLLs, after the tool's own, so running there adds no place a DLL can come
/// from.
fn banner_probe_dir(path: &Path, env: &InvocationEnv) -> Option<PathBuf> {
    env.resolve(path)
        .and_then(|tool| tool.parent().map(Path::to_path_buf))
        .or_else(|| env.cwd().map(Path::to_path_buf))
}

fn windows_tool_command_for(
    tool: WindowsTool,
    path: &Path,
    environment: &[(OsString, OsString)],
    env: &InvocationEnv,
) -> Result<Command> {
    let arguments: &[&str] = match tool {
        // Without a flavor, `rust-lld` refuses to run and names the
        // flavored drivers instead.
        WindowsTool::LldLink if is_rust_lld(path) => &["-flavor", "link", "--version"],
        WindowsTool::LldLink => &["--version"],
        WindowsTool::Link => &["/?"],
        WindowsTool::Cl => &["/Bv"],
    };
    let mut command = env.command(path)?;
    if let Some(directory) = banner_probe_dir(path, env) {
        command.current_dir(directory);
    }
    command
        .args(arguments)
        .envs(environment.iter().cloned())
        .env_remove("CL")
        .env_remove("_CL_")
        .env_remove("LINK")
        .env_remove("_LINK_")
        .env("LC_ALL", "C")
        .env("LANG", "C");
    Ok(command)
}

/// Run a tool for its banner, served from the on-disk memo when the same
/// bytes were already probed under the same command environment.
///
/// The memo identifies the tool by a digest of its contents, not by path or
/// timestamps, so a binary replaced in place, even with its length and mtime
/// preserved, is a different key. The digest is taken again after the probe
/// and the banner is only published when the two agree, so a toolchain
/// swapped mid-probe can not file its banner under the other binary. Only a
/// validated banner is memoised; a tool that fails validation runs again.
/// The caller's file hasher may reuse a digest proved by the current file
/// identity. It must check that identity on each call, including after a probe.
///
/// The contract is "the banner is a function of the bytes and the command
/// environment", which includes the directory the tool runs in (see
/// [`banner_probe_dir`]). That holds for Microsoft's `link.exe` and `cl.exe`,
/// which the Visual Studio installer places as plain binaries, and for the
/// `rust-lld` in rustc's own tool directory. It does not hold
/// for a launcher whose target lives in a sidecar file: package managers
/// install `lld-link.exe` exactly that way (a scoop shim keeps its bytes
/// across `scoop update llvm`), so `lld-link`, and a `rust-lld` found
/// anywhere else, is always probed fresh.
fn run_windows_tool_for(
    tool: WindowsTool,
    path: &Path,
    environment: &[(OsString, OsString)],
    env: &InvocationEnv,
    hash_tool: &dyn Fn(&Path) -> Result<String>,
) -> Result<String> {
    let memo = crate::config::probe_memo_dir_for(env).ok();
    run_windows_tool_in_for(memo.as_deref(), tool, path, environment, env, hash_tool)
}

/// [`run_windows_tool_for`] with the memo directory chosen by the caller;
/// `None` never memoises.
#[cfg(test)]
fn run_windows_tool_in(
    memo_dir: Option<&Path>,
    tool: WindowsTool,
    path: &Path,
    environment: &[(OsString, OsString)],
) -> Result<String> {
    run_windows_tool_in_for(
        memo_dir,
        tool,
        path,
        environment,
        &InvocationEnv::capture(),
        &hash_file,
    )
}

fn run_windows_tool_in_for(
    memo_dir: Option<&Path>,
    tool: WindowsTool,
    path: &Path,
    environment: &[(OsString, OsString)],
    env: &InvocationEnv,
    hash_tool: &dyn Fn(&Path) -> Result<String>,
) -> Result<String> {
    let _trace = crate::phase_trace::phase("native_msvc_banner");
    let digest = || {
        let _trace = crate::phase_trace::phase("native_msvc_banner_hash");
        hash_tool(path).ok()
    };
    let before = (memo_dir.is_some() && (memoises_banner(tool) || is_bundled_rust_lld(path)))
        .then(digest)
        .flatten();
    let memo = memo_dir
        .zip(before.as_deref())
        .map(|(dir, digest)| banner_memo_for(dir, tool, path, digest, environment, env));
    if let Some(banner) = memo
        .as_ref()
        .and_then(|(memo_path, key)| probe_memo::read_verified(memo_path, key))
        .and_then(|text| validate_tool_banner(tool, &text).ok())
    {
        return Ok(banner);
    }
    let output = {
        let _trace = crate::phase_trace::phase("native_msvc_banner_run");
        windows_tool_command_for(tool, path, environment, env)?
            .invocation_output()
            .with_context(|| format!("running {} at {}", tool.name(), path.display()))?
    };
    let text = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let banner = validate_tool_banner(tool, &text)?;
    if let Some((memo_path, key)) = &memo
        && digest() == before
    {
        probe_memo::write_verified(memo_path, key, &text);
    }
    Ok(banner)
}

/// Whether a tool's banner may be served from the memo wherever the tool is
/// installed; see [`run_windows_tool_for`].
fn memoises_banner(tool: WindowsTool) -> bool {
    matches!(tool, WindowsTool::Link | WindowsTool::Cl)
}

/// `<memo_dir>/msvc-banner-<digest>.txt` plus the full key digest for one
/// tool's bytes under one command environment.
#[cfg(test)]
fn banner_memo(
    memo_dir: &Path,
    tool: WindowsTool,
    path: &Path,
    file_digest: &str,
    environment: &[(OsString, OsString)],
) -> (PathBuf, String) {
    banner_memo_for(
        memo_dir,
        tool,
        path,
        file_digest,
        environment,
        &InvocationEnv::capture(),
    )
}

fn banner_memo_for(
    memo_dir: &Path,
    tool: WindowsTool,
    path: &Path,
    file_digest: &str,
    environment: &[(OsString, OsString)],
    env: &InvocationEnv,
) -> (PathBuf, String) {
    let key = banner_memo_key_for(tool, path, file_digest, environment, env);
    (
        probe_memo::memo_path(memo_dir, "msvc-banner", "txt", &key),
        key,
    )
}

/// The banner's inputs: which tool, the exact bytes it runs, where they
/// live, the environment and directory the tool runs under, and the two
/// inherited variables that change a banner: `PATH` (which DLLs load) and
/// `VSLANG` (which language the banner prints in).
#[cfg(test)]
fn banner_memo_key(
    tool: WindowsTool,
    path: &Path,
    file_digest: &str,
    environment: &[(OsString, OsString)],
) -> String {
    banner_memo_key_for(
        tool,
        path,
        file_digest,
        environment,
        &InvocationEnv::capture(),
    )
}

fn banner_memo_key_for(
    tool: WindowsTool,
    path: &Path,
    file_digest: &str,
    environment: &[(OsString, OsString)],
    env: &InvocationEnv,
) -> String {
    let mut material = Material::new("msvc-banner.v2");
    material
        .push(tool.name().as_bytes())
        .push(file_digest.as_bytes())
        .push(path.as_os_str().as_encoded_bytes());
    for (name, value) in environment {
        material
            .push(name.as_encoded_bytes())
            .push(value.as_encoded_bytes());
    }
    for inherited in ["PATH", "VSLANG"] {
        material.push(env.var_os(inherited).unwrap_or_default().as_encoded_bytes());
    }
    material.push(
        banner_probe_dir(path, env)
            .unwrap_or_default()
            .as_os_str()
            .as_encoded_bytes(),
    );
    material.digest()
}

fn version_from_environment(
    environment: &WindowsProbeEnvironment,
    variables: &[&str],
    label: &str,
) -> Result<String> {
    let mut values = variables
        .iter()
        .filter_map(|name| environment.var(name).map(normalize_windows_version))
        .filter(|value| !value.is_empty())
        .collect::<Vec<_>>();
    if values.iter().any(|value| !is_windows_version(value)) {
        bail!("MSVC {label} version is malformed: {values:?}");
    }
    values.sort();
    values.dedup();
    match values.as_slice() {
        [value] => Ok(value.clone()),
        [] => bail!("MSVC {label} version is not present in the environment"),
        _ => bail!("MSVC {label} version variables disagree: {values:?}"),
    }
}

fn normalize_windows_version(value: &str) -> String {
    value
        .trim()
        .trim_matches(['\\', '/'])
        .trim_end_matches('.')
        .to_string()
}

fn is_windows_version(value: &str) -> bool {
    value.split('.').count() >= 2
        && value
            .split('.')
            .all(|component| !component.is_empty() && component.bytes().all(|b| b.is_ascii_digit()))
}

fn path_version(path: &str, marker: &str) -> Option<String> {
    let components = path.replace('\\', "/");
    let mut components = components.split('/');
    while let Some(component) = components.next() {
        if component.eq_ignore_ascii_case(marker) {
            let version = components.next()?.trim();
            if !version.is_empty() {
                return Some(version.trim_end_matches('.').to_string());
            }
        }
    }
    None
}

fn version_from_environment_or_path(
    environment: &WindowsProbeEnvironment,
    variables: &[&str],
    path_variable: &str,
    marker: &str,
    label: &str,
) -> Result<String> {
    match version_from_environment(environment, variables, label) {
        Ok(version) => Ok(version),
        Err(error) if error.to_string().contains("not present") => {
            version_from_sdk_root(environment, path_variable)
                .or_else(|| {
                    environment
                        .var(path_variable)
                        .and_then(|path| path_version(path, marker))
                })
                .map(|version| normalize_windows_version(&version))
                .filter(|version| is_windows_version(version))
                .with_context(|| format!("MSVC {label} version is not identifiable"))
        }
        Err(error) => Err(error),
    }
}

fn version_from_sdk_root(
    environment: &WindowsProbeEnvironment,
    root_variable: &str,
) -> Option<String> {
    let root = PathBuf::from(environment.var(root_variable)?);
    let include = root.join("Include");
    let mut versions = std::fs::read_dir(include)
        .ok()?
        .flatten()
        .filter(|entry| entry.path().is_dir())
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().to_string();
            let normalized = normalize_windows_version(&name);
            (!normalized.is_empty()
                && normalized.split('.').count() >= 2
                && normalized.chars().all(|c| c.is_ascii_digit() || c == '.'))
            .then_some(normalized)
        })
        .collect::<Vec<_>>();
    versions.sort();
    versions.dedup();
    (versions.len() == 1).then(|| versions.remove(0))
}

fn windows_library_dirs(
    environment: &WindowsProbeEnvironment,
    architecture: &str,
    sdk_version: &str,
    ucrt_version: &str,
    linker_dirs: &[PathBuf],
) -> Result<Vec<PathBuf>> {
    let cwd = environment
        .cwd
        .as_deref()
        .context("current directory is unavailable for native link")?;
    let rooted = |path: &Path| {
        if path.is_absolute() {
            path.to_path_buf()
        } else {
            cwd.join(path)
        }
    };
    let linker_dirs: Vec<_> = linker_dirs.iter().map(|path| rooted(path)).collect();
    if linker_dirs.iter().any(|path| !path.is_dir()) {
        bail!("a rustc/linker library search directory is unreadable");
    }
    let explicit = environment
        .var("LIB")
        .into_iter()
        .flat_map(|lib| lib.split(';'))
        .filter(|value| !value.trim().is_empty())
        .map(|value| rooted(Path::new(value)))
        .collect::<Vec<_>>();
    if explicit.iter().any(|path| !path.is_dir()) {
        bail!("LIB contains an unreadable directory for MSVC {architecture}");
    }
    // An unqualified library is resolved from LINK's working directory first,
    // then its ordered /LIBPATH arguments, and finally LIB.
    let cwd = environment
        .cwd
        .clone()
        .context("current directory is unavailable for native link")?;
    if !cwd.is_dir() {
        bail!("current directory is unreadable for native link");
    }
    let mut dirs = vec![cwd];
    dirs.extend(linker_dirs.iter().cloned());
    dirs.extend(explicit);
    if let Some(root) = environment.var("VCToolsInstallDir") {
        dirs.push(rooted(Path::new(root)).join("lib").join(architecture));
    }
    for (root_variable, version) in [
        ("WindowsSdkDir", sdk_version),
        ("UniversalCRTSdkDir", ucrt_version),
    ] {
        if let Some(root) = environment.var(root_variable) {
            let root = rooted(Path::new(root));
            dirs.push(
                root.join("Lib")
                    .join(version)
                    .join("ucrt")
                    .join(architecture),
            );
            dirs.push(root.join("Lib").join(version).join("um").join(architecture));
        }
    }
    dirs.retain(|path| path.is_dir());
    let mut ordered = Vec::with_capacity(dirs.len());
    for directory in dirs {
        if !ordered.contains(&directory) {
            ordered.push(directory);
        }
    }
    let dirs = ordered;
    if dirs.is_empty() {
        bail!("LIB contains no readable directories for MSVC {architecture}");
    }
    Ok(dirs)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WindowsLinkLibraryKind {
    Unspecified,
    Dynamic,
    Static,
    RawDylib,
}

#[derive(Debug, PartialEq, Eq)]
struct WindowsLinkLibraryFilenames {
    rustc_candidates: Vec<String>,
    ambiguous_dynamic_candidate: Option<String>,
    linker_fallback: String,
}

fn windows_link_library_filenames(
    specification: &str,
) -> Result<Option<WindowsLinkLibraryFilenames>> {
    let (kind_and_modifiers, name_and_rename) = specification
        .split_once('=')
        .unwrap_or(("unspecified", specification));
    let (kind, modifiers) = match kind_and_modifiers.split_once(':') {
        Some((_, "")) => {
            bail!("ambiguous native Windows MSVC library modifiers")
        }
        Some((kind, modifiers)) => (kind, Some(modifiers)),
        None => (kind_and_modifiers, None),
    };
    let kind = match kind {
        "unspecified" => WindowsLinkLibraryKind::Unspecified,
        "dylib" => WindowsLinkLibraryKind::Dynamic,
        "static" => WindowsLinkLibraryKind::Static,
        "raw-dylib" => WindowsLinkLibraryKind::RawDylib,
        kind => bail!("unmodeled native Windows MSVC library kind {kind:?}"),
    };

    let (name, rename) = match name_and_rename.split_once(':') {
        Some((name, rename)) if !rename.contains(':') => (name, Some(rename)),
        Some(_) => bail!("ambiguous native Windows MSVC library rename"),
        None => (name_and_rename, None),
    };
    let linked_name = rename.unwrap_or(name);
    if name.is_empty()
        || linked_name.is_empty()
        || [name, linked_name].into_iter().any(|value| {
            value
                .chars()
                .any(|character| matches!(character, '/' | '\\'))
        })
    {
        bail!("ambiguous native Windows MSVC library name {name_and_rename:?}");
    }

    let mut verbatim = None;
    let mut seen_modifiers = Vec::new();
    if let Some(modifiers) = modifiers {
        for modifier in modifiers.split(',') {
            if modifier.is_empty() || seen_modifiers.contains(&modifier) {
                bail!("ambiguous native Windows MSVC library modifiers");
            }
            seen_modifiers.push(modifier);
            match modifier {
                "+verbatim" => {
                    if verbatim.replace(true).is_some() {
                        bail!("ambiguous native Windows MSVC verbatim modifier");
                    }
                }
                "-verbatim" => {
                    if verbatim.replace(false).is_some() {
                        bail!("ambiguous native Windows MSVC verbatim modifier");
                    }
                }
                "+bundle" | "-bundle" | "+whole-archive" | "-whole-archive" | "+as-needed"
                | "-as-needed" => {}
                _ => bail!("unmodeled native Windows MSVC library modifier {modifier:?}"),
            }
        }
    }

    if kind == WindowsLinkLibraryKind::RawDylib {
        return Ok(None);
    }
    if verbatim == Some(true) {
        return Ok(Some(WindowsLinkLibraryFilenames {
            rustc_candidates: vec![linked_name.to_string()],
            ambiguous_dynamic_candidate: None,
            linker_fallback: linked_name.to_string(),
        }));
    }

    let linker_fallback = format!("{linked_name}.lib");
    let (rustc_candidates, ambiguous_dynamic_candidate) = match kind {
        WindowsLinkLibraryKind::Unspecified => (
            vec![linker_fallback.clone(), format!("lib{linked_name}.a")],
            Some(format!("lib{linked_name}.dll.a")),
        ),
        WindowsLinkLibraryKind::Dynamic => (
            vec![
                linker_fallback.clone(),
                format!("lib{linked_name}.dll.a"),
                format!("lib{linked_name}.a"),
            ],
            None,
        ),
        WindowsLinkLibraryKind::Static => (
            vec![linker_fallback.clone(), format!("lib{linked_name}.a")],
            None,
        ),
        WindowsLinkLibraryKind::RawDylib => unreachable!("handled above"),
    };
    Ok(Some(WindowsLinkLibraryFilenames {
        rustc_candidates,
        ambiguous_dynamic_candidate,
        linker_fallback,
    }))
}

fn existing_windows_library(path: &Path) -> Result<bool> {
    match std::fs::metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => bail!(
            "native Windows MSVC library {} is not a readable file",
            path.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error)
            .with_context(|| format!("inspecting native Windows library {}", path.display())),
    }
}

fn first_windows_library(directories: &[PathBuf], filenames: &[String]) -> Result<Option<PathBuf>> {
    for directory in directories {
        for filename in filenames {
            let candidate = directory.join(filename);
            if existing_windows_library(&candidate)? {
                return Ok(Some(candidate));
            }
        }
    }
    Ok(None)
}

fn first_rustc_windows_library(
    directories: &[PathBuf],
    filenames: &WindowsLinkLibraryFilenames,
) -> Result<Option<PathBuf>> {
    let Some(primary) = filenames.rustc_candidates.first() else {
        return Ok(None);
    };
    for directory in directories {
        let primary = directory.join(primary);
        if existing_windows_library(&primary)? {
            return Ok(Some(primary));
        }
        if let Some(ambiguous) = &filenames.ambiguous_dynamic_candidate {
            let ambiguous = directory.join(ambiguous);
            if existing_windows_library(&ambiguous)? {
                bail!(
                    "ambiguous unspecified native Windows MSVC library: {} may be selected \
                     only when the inherited library kind is dynamic",
                    ambiguous.display()
                );
            }
        }
        for candidate in filenames.rustc_candidates.iter().skip(1) {
            let candidate = directory.join(candidate);
            if existing_windows_library(&candidate)? {
                return Ok(Some(candidate));
            }
        }
    }
    Ok(None)
}

fn hash_windows_selected_libraries<HashLibrary>(
    rustc_directories: &[PathBuf],
    linker_directories: &[PathBuf],
    specifications: &[String],
    hash_library: HashLibrary,
) -> Result<BTreeMap<String, String>>
where
    HashLibrary: Fn(&Path) -> Result<String>,
{
    let mut selected = BTreeMap::new();
    for (index, specification) in specifications.iter().enumerate() {
        let Some(filenames) = windows_link_library_filenames(specification)? else {
            continue;
        };

        let path = match first_rustc_windows_library(rustc_directories, &filenames)? {
            Some(path) => Some(path),
            None => first_windows_library(
                linker_directories,
                std::slice::from_ref(&filenames.linker_fallback),
            )?,
        }
        .with_context(|| {
            format!(
                "native Windows MSVC library {specification:?} was not found as {}",
                filenames.linker_fallback
            )
        })?;
        let digest = hash_library(&path).with_context(|| {
            format!(
                "hashing selected native Windows MSVC library {}",
                path.display()
            )
        })?;
        selected.insert(format!("link:{index}"), digest);
    }
    Ok(selected)
}

const MSVC_RUNTIME: &[&str] = &["libcmt.lib", "libcmtd.lib", "msvcrt.lib", "msvcrtd.lib"];
const VCRUNTIME: &[&str] = &[
    "vcruntime.lib",
    "vcruntimed.lib",
    "libvcruntime.lib",
    "libvcruntimed.lib",
];
const UCRT: &[&str] = &["ucrt.lib", "ucrtd.lib", "libucrt.lib", "libucrtd.lib"];

/// An explicit default library covered by the runtime dependency model.
///
/// Arbitrary archives are excluded: hashing their bytes does not model further
/// inputs introduced by COFF directives. Paths and quoted or compound arguments
/// are excluded rather than borrowing Rust's different `-l` resolution rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WindowsDefaultLibrary(&'static str);

impl WindowsDefaultLibrary {
    pub(crate) fn canonical_name(self) -> &'static str {
        self.0
    }

    /// Parses a single LINK default-library option for an already modeled runtime.
    pub(crate) fn parse(argument: &str) -> Option<Self> {
        let (option, name) = argument.strip_prefix(['/', '-'])?.split_once(':')?;
        if !option.eq_ignore_ascii_case("DEFAULTLIB") {
            return None;
        }
        MSVC_RUNTIME
            .iter()
            .chain(VCRUNTIME)
            .chain(UCRT)
            .find_map(|candidate| {
                (name.eq_ignore_ascii_case(candidate)
                    || name.eq_ignore_ascii_case(candidate.strip_suffix(".lib")?))
                .then_some(Self(candidate))
            })
    }
}

#[cfg(test)]
fn hash_windows_runtime_libraries(
    environment: &WindowsProbeEnvironment,
    architecture: &str,
    sdk_version: &str,
    ucrt_version: &str,
    additional_dirs: &[PathBuf],
) -> Result<BTreeMap<String, String>> {
    hash_windows_runtime_libraries_with_hash(
        environment,
        architecture,
        sdk_version,
        ucrt_version,
        additional_dirs,
        hash_file,
        None,
    )
}

fn hash_windows_runtime_libraries_with_hash<HashRuntime>(
    environment: &WindowsProbeEnvironment,
    architecture: &str,
    sdk_version: &str,
    ucrt_version: &str,
    additional_dirs: &[PathBuf],
    hash_runtime: HashRuntime,
    prepare_runtime: Option<WindowsRuntimePreparation<'_>>,
) -> Result<BTreeMap<String, String>>
where
    HashRuntime: Fn(&Path) -> Result<String>,
{
    let _trace = crate::phase_trace::phase("native_msvc_runtime");
    let directories = windows_library_dirs(
        environment,
        architecture,
        sdk_version,
        ucrt_version,
        additional_dirs,
    )?;
    // One member from each group is selected by the CRT model (/MD vs /MT)
    // and must be present. Hash every candidate that is present so switching
    // debug/static CRT modes cannot accidentally retain one key.
    //
    // For each name the linker takes the first file along `directories`,
    // which is its own search order (working directory, /LIBPATH, LIB); a
    // copy further along is never read, so it does not enter the key. A
    // host with two toolsets, such as Firefox's mozbuild toolchain on LIB
    // beside the machine's Visual Studio, has several copies that differ.
    let mut selected = Vec::new();
    for name in MSVC_RUNTIME.iter().chain(VCRUNTIME).chain(UCRT) {
        if let Some(path) = first_windows_library(&directories, &[(*name).to_string()])? {
            let requested = environment
                .requested_default_libraries
                .contains(&WindowsDefaultLibrary(name));
            selected.push((*name, path, requested));
        }
    }
    let has = |name: &&str| selected.iter().any(|(selected, _, _)| selected == name);
    let has_crt = MSVC_RUNTIME.iter().any(has) && VCRUNTIME.iter().any(has);
    if !has_crt {
        bail!("selected MSVC runtime is incomplete (CRT and vcruntime are required)");
    }
    if !UCRT.iter().any(has) {
        bail!("no selected UCRT library was found in LIB");
    }
    if let Some(prepare) = prepare_runtime {
        let ordinary: Vec<_> = selected
            .iter()
            .filter(|(_, _, requested)| !*requested)
            .map(|(_, path, _)| path.as_path())
            .collect();
        prepare(&ordinary)?;
    }
    let mut libraries = BTreeMap::new();
    for (name, path, requested) in selected {
        // DEFAULTLIB retains a fresh format proof from the same read as its
        // digest. Only ordinary runtime files can use prepared memo hashes.
        let digest = if requested {
            hash_windows_default_library(&path)
        } else {
            hash_runtime(&path)
        }
        .with_context(|| format!("hashing MSVC runtime library {}", path.display()))?;
        libraries.insert(name.to_string(), digest);
    }
    Ok(libraries)
}

// Closed-runtime validation needs member contents. Cap its owned buffer; other
// runtime hashes retain the existing streaming path and its digest format.
const MAX_WINDOWS_DEFAULTLIB_BYTES: usize = 64 << 20;

fn hash_windows_default_library(path: &Path) -> Result<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)
        .with_context(|| format!("opening explicit DEFAULTLIB {}", path.display()))?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > MAX_WINDOWS_DEFAULTLIB_BYTES as u64 {
        bail!("explicit DEFAULTLIB is not a regular file of at most 64 MiB");
    }
    let mut bytes = vec![0; usize::try_from(metadata.len())?];
    file.read_exact(&mut bytes)
        .with_context(|| format!("reading explicit DEFAULTLIB {}", path.display()))?;
    if file.read(&mut [0_u8; 1])? != 0 {
        bail!("explicit DEFAULTLIB changed size while being read");
    }
    if crate::native_archive::validate_closed_windows_runtime_archive(&bytes).is_none() {
        bail!("explicit DEFAULTLIB is not a supported closed COFF archive");
    }
    // Validation and hashing consume this same read, never a reopened path.
    Ok(blake3::hash(&bytes).to_hex().to_string())
}

/// Discover a Windows MSVC identity while honoring rustc/linker search paths
/// that can shadow the environment's default CRT and direct `-l` libraries.
/// `rustc_tool_dirs` are the tool directories of rustc's sysroots, searched
/// before `PATH` for a linker named without a directory.
#[cfg(test)]
pub(crate) fn probe_windows_msvc_identity_with_library_dirs<HashLibrary>(
    linker: Option<&Path>,
    target_architecture: &str,
    rustc_tool_dirs: &[PathBuf],
    rustc_library_dirs: &[PathBuf],
    linker_library_dirs: &[PathBuf],
    link_libraries: &[String],
    hash_library: HashLibrary,
) -> Result<WindowsMsvcIdentity>
where
    HashLibrary: Fn(&Path) -> Result<String>,
{
    probe_windows_msvc_identity_with_library_dirs_for(
        linker,
        target_architecture,
        rustc_tool_dirs,
        rustc_library_dirs,
        linker_library_dirs,
        link_libraries,
        &[],
        hash_library,
        hash_file,
        &InvocationEnv::capture(),
        None,
        None,
    )
}

pub(crate) fn probe_windows_msvc_identity_with_library_dirs_for<HashLibrary, HashRuntime>(
    linker: Option<&Path>,
    target_architecture: &str,
    rustc_tool_dirs: &[PathBuf],
    rustc_library_dirs: &[PathBuf],
    linker_library_dirs: &[PathBuf],
    link_libraries: &[String],
    requested_default_libraries: &[WindowsDefaultLibrary],
    hash_library: HashLibrary,
    hash_runtime: HashRuntime,
    env: &InvocationEnv,
    manifest: Option<WindowsManifestProbe<'_>>,
    prepare_runtime: Option<WindowsRuntimePreparation<'_>>,
) -> Result<WindowsMsvcIdentity>
where
    HashLibrary: Fn(&Path) -> Result<String>,
    HashRuntime: Fn(&Path) -> Result<String>,
{
    let _trace = crate::phase_trace::phase("native_msvc");
    let resolve_paths = |paths: &[PathBuf]| {
        paths
            .iter()
            .map(|path| {
                env.resolve(path)
                    .context("resolving Windows native-link search directory")
            })
            .collect::<Result<Vec<_>>>()
    };
    let rustc_tool_dirs = resolve_paths(rustc_tool_dirs)?;
    let rustc_library_dirs = resolve_paths(rustc_library_dirs)?;
    let linker_library_dirs = resolve_paths(linker_library_dirs)?;
    let mut environment = WindowsProbeEnvironment::from_invocation(env)
        .context("capturing Windows MSVC environment")?;
    environment.root_invocation_paths(env)?;
    environment.rustc_tool_dirs = rustc_tool_dirs.to_vec();
    environment.requested_default_libraries = requested_default_libraries.to_vec();
    environment.augment_from_installed_msvc(target_architecture, env, &hash_runtime)?;
    environment.root_invocation_paths(env)?;
    let mut selected_linker = None;
    let mut identity = probe_windows_msvc_identity_with_runtime_hash(
        linker,
        target_architecture,
        &linker_library_dirs,
        &environment,
        |tool, path| {
            if matches!(tool, WindowsTool::Link | WindowsTool::LldLink) {
                selected_linker = Some(path.to_path_buf());
            }
            run_windows_tool_for(
                tool,
                path,
                environment.command_environment(tool, path),
                env,
                &hash_runtime,
            )
        },
        &hash_runtime,
        prepare_runtime,
    )?;
    if let Some(probe) = manifest {
        key_windows_manifest_tool(
            &mut identity,
            selected_linker
                .as_deref()
                .context("selected manifest linker is unavailable")?,
            &environment,
            &windows_manifest_system_directories()?,
            probe,
        )?;
    }
    let directories = windows_library_dirs(
        &environment,
        &identity.architecture,
        &identity.sdk,
        &identity.ucrt,
        &linker_library_dirs,
    )?;
    identity.libraries.extend(hash_windows_selected_libraries(
        &rustc_library_dirs,
        &directories,
        link_libraries,
        hash_library,
    )?);
    Ok(identity)
}

/// Test seam for [`probe_windows_msvc_identity_with_library_dirs`]. The callback supplies tool
/// output, so all selection, banner validation, version and library rules can
/// run on macOS/Linux without executing Windows binaries.
#[cfg(test)]
pub(crate) fn probe_windows_msvc_identity_with<F>(
    linker: Option<&Path>,
    target_architecture: &str,
    additional_library_dirs: &[PathBuf],
    environment: &WindowsProbeEnvironment,
    tool_output: F,
) -> Result<WindowsMsvcIdentity>
where
    F: FnMut(WindowsTool, &Path) -> Result<String>,
{
    probe_windows_msvc_identity_with_runtime_hash(
        linker,
        target_architecture,
        additional_library_dirs,
        environment,
        tool_output,
        hash_file,
        None,
    )
}

pub(crate) fn probe_windows_msvc_identity_with_runtime_hash<F, HashRuntime>(
    linker: Option<&Path>,
    target_architecture: &str,
    additional_library_dirs: &[PathBuf],
    environment: &WindowsProbeEnvironment,
    mut tool_output: F,
    hash_runtime: HashRuntime,
    prepare_runtime: Option<WindowsRuntimePreparation<'_>>,
) -> Result<WindowsMsvcIdentity>
where
    F: FnMut(WindowsTool, &Path) -> Result<String>,
    HashRuntime: Fn(&Path) -> Result<String>,
{
    for variable in ["LINK", "_LINK_"] {
        if environment.var(variable).is_some() {
            bail!("{variable} linker options are unmodeled for native MSVC links");
        }
    }
    let architecture = selected_architecture(environment, target_architecture)?;
    let linker = match linker {
        Some(path) if is_path_like(path) => {
            let cwd = environment
                .cwd
                .as_deref()
                .context("current directory is unavailable for selected linker")?;
            let resolved = cwd.join(path);
            if !resolved.is_file() {
                bail!(
                    "selected linker {} is not readable relative to {}",
                    path.display(),
                    cwd.display()
                );
            }
            resolved
        }
        Some(name) => linker_lookup(environment, &name.to_string_lossy()).with_context(|| {
            format!(
                "selected linker {} is neither in rustc's tool directories nor on PATH",
                name.display()
            )
        })?,
        None => environment
            .default_linker
            .clone()
            .or_else(|| path_lookup(environment, "link.exe"))
            .context("link.exe is not on PATH and installed MSVC discovery found none")?,
    };
    if !linker.is_file() {
        bail!(
            "selected linker {} is not a readable file",
            linker.display()
        );
    }
    let (linker, wrapper) = match windows_tool_from_name(&linker) {
        Some(WindowsTool::Link | WindowsTool::LldLink) => (linker, None),
        Some(WindowsTool::Cl) | None => unwrap_windows_linker_wrapper(&linker, environment)?,
    };
    let linker_tool = match windows_tool_from_name(&linker) {
        Some(tool @ (WindowsTool::Link | WindowsTool::LldLink)) => tool,
        Some(WindowsTool::Cl) | None => {
            bail!("selected Windows linker is neither link.exe nor lld-link.exe")
        }
    };
    let linker_banner = validate_tool_banner(linker_tool, &tool_output(linker_tool, &linker)?)?;

    let compiler = selected_compiler(environment, &architecture)?;
    let compiler_banner =
        validate_tool_banner(WindowsTool::Cl, &tool_output(WindowsTool::Cl, &compiler)?)?;
    let compiler_architecture = compiler_banner
        .split(|character: char| !character.is_ascii_alphanumeric())
        .filter_map(architecture_alias)
        .find(|candidate| *candidate == architecture);
    if compiler_architecture.is_none() {
        bail!("cl.exe banner does not identify the selected {architecture} architecture");
    }
    let toolset = version_from_environment_or_path(
        environment,
        &["VCToolsVersion", "VCToolsInstallVersion"],
        "VCToolsInstallDir",
        "MSVC",
        "toolset",
    )?;
    let sdk = version_from_environment_or_path(
        environment,
        &["WindowsSDKVersion", "WindowsSdkVersion", "WindowsSDKVer"],
        "WindowsSdkDir",
        "Include",
        "SDK",
    )?;
    let ucrt = version_from_environment_or_path(
        environment,
        &["UCRTVersion", "UCRT_VER"],
        "UniversalCRTSdkDir",
        "Include",
        "UCRT",
    )?;
    let libraries = hash_windows_runtime_libraries_with_hash(
        environment,
        &architecture,
        &sdk,
        &ucrt,
        additional_library_dirs,
        hash_runtime,
        prepare_runtime,
    )?;
    Ok(WindowsMsvcIdentity {
        linker: linker_banner,
        compiler: compiler_banner,
        toolset,
        sdk,
        ucrt,
        architecture,
        libraries,
        wrapper,
        manifest_tool: None,
    })
}

/// Effective linker path, plus wrapper digest and extra flags when rustc
/// invoked a script instead of `link.exe` / `lld-link.exe`.
type UnwrappedWindowsLinker = (PathBuf, Option<(String, Vec<String>)>);

/// Set when Firefox's clang is newer than rustc's LLVM. `build/cargo-linker`
/// then swaps rustc's sanitizer runtimes for clang's, which changes the link
/// line in a way the identity does not model.
const MOZ_SANITIZER_RUNTIME_SWAP: &str = "MOZ_CLANG_NEWER_THAN_RUSTC_LLVM";

/// Firefox's `build/cargo-host-linker.bat` runs
/// `%MOZ_CARGO_WRAP_HOST_LD% %* %MOZ_CARGO_WRAP_HOST_LDFLAGS%`, and
/// `build/cargo-linker.bat` runs `%PYTHON3% %~dpn0 %*`: the Python script
/// beside it, `build/cargo-linker`, links with `MOZ_CARGO_WRAP_LD` plus
/// `MOZ_CARGO_WRAP_LDFLAGS`. rustc only sees the `.bat`; the real `link.exe`
/// and extra flags live in those environment variables. Follow them so
/// identity still pins the tool. Where host and target are the same triple,
/// as on Windows, cargo links build scripts and proc-macros with the target
/// linker, so the Python route is the one Firefox's host units take.
///
/// Any other wrapper is cacheable when its text names `link.exe` or
/// `lld-link.exe`: the key is the wrapper bytes plus that linker's banner.
/// The script is not executed. A script that names neither, or names both,
/// keeps the passthrough.
fn unwrap_windows_linker_wrapper(
    wrapper: &Path,
    environment: &WindowsProbeEnvironment,
) -> Result<UnwrappedWindowsLinker> {
    let mut bytes = std::fs::read(wrapper).with_context(|| {
        format!(
            "selected Windows linker {} is not readable",
            wrapper.display()
        )
    })?;
    // `%~dpn0` is the script's own path without its extension.
    if String::from_utf8_lossy(&bytes)
        .to_ascii_lowercase()
        .contains("%~dpn0")
    {
        let delegate = wrapper.with_extension("");
        let script = std::fs::read(&delegate).with_context(|| {
            format!(
                "wrapper {} runs {}, which is not readable",
                wrapper.display(),
                delegate.display()
            )
        })?;
        if environment.var(MOZ_SANITIZER_RUNTIME_SWAP).is_some() {
            bail!(
                "{MOZ_SANITIZER_RUNTIME_SWAP} makes {} rewrite link arguments; unmodeled",
                delegate.display()
            );
        }
        bytes.extend_from_slice(b"\0");
        bytes.extend_from_slice(&script);
    }
    let digest = blake3::hash(&bytes).to_hex().to_string();
    let text = String::from_utf8_lossy(&bytes);
    let pairs = [
        ("MOZ_CARGO_WRAP_HOST_LD", "MOZ_CARGO_WRAP_HOST_LDFLAGS"),
        ("MOZ_CARGO_WRAP_LD", "MOZ_CARGO_WRAP_LDFLAGS"),
    ];
    for (ld_var, flags_var) in pairs {
        if !text.to_ascii_uppercase().contains(ld_var) {
            continue;
        }
        let ld = environment.var(ld_var).with_context(|| {
            format!(
                "{ld_var} is unset; wrapper {} cannot name the real linker",
                wrapper.display()
            )
        })?;
        let flags = environment.var(flags_var).unwrap_or("");
        // The scripts split on whitespace (`%VAR%`, `$VAR` unquoted) or with
        // shell quoting (`mozshellutil.split`); only unquoted values split
        // the same way in both.
        if flags.contains(['"', '\'']) {
            bail!("{flags_var} carries quotes; its split is unmodeled");
        }
        let extra = flags
            .split_whitespace()
            .map(str::to_string)
            .collect::<Vec<_>>();
        let named = Path::new(ld);
        let effective = if is_path_like(named) {
            if named.is_absolute() {
                named.to_path_buf()
            } else if let Some(cwd) = &environment.cwd {
                cwd.join(named)
            } else {
                named.to_path_buf()
            }
        } else {
            path_lookup(environment, ld).with_context(|| {
                format!(
                    "{ld_var}={ld} is not on PATH (wrapper {})",
                    wrapper.display()
                )
            })?
        };
        if windows_tool_from_name(&effective)
            .is_none_or(|tool| !matches!(tool, WindowsTool::Link | WindowsTool::LldLink))
        {
            bail!(
                "wrapper {} resolved {ld_var} to {}, which is neither link.exe nor lld-link.exe",
                wrapper.display(),
                effective.display()
            );
        }
        // The wrapper runs it without `-flavor link`, which rust-lld refuses.
        if is_rust_lld(&effective) {
            bail!(
                "wrapper {} runs {} without -flavor link",
                wrapper.display(),
                effective.display()
            );
        }
        return Ok((effective, Some((digest, extra))));
    }
    if let Some(named) = forwarded_windows_linker(&text)? {
        let effective = resolve_forwarded_windows_linker(&named, wrapper, environment)?;
        return Ok((effective, Some((digest, Vec::new()))));
    }
    bail!("selected Windows linker is neither link.exe nor lld-link.exe")
}

/// The linker command a wrapper script names, when that command's file name
/// is exactly `link.exe` or `lld-link.exe`. `custom-link.exe` does not count:
/// the script is not run, so a longer name is not a forward to `link.exe`.
/// Two different commands is unmodeled; the same command may be repeated.
fn forwarded_windows_linker(text: &str) -> Result<Option<String>> {
    let mut found: Option<String> = None;
    for line in text.lines() {
        for token in cmd_tokens(line) {
            if !token_names_windows_linker(&token) {
                continue;
            }
            if let Some(previous) = &found {
                if !same_linker_command(previous, &token) {
                    bail!(
                        "wrapper names both {previous} and {token}; which linker it runs is unmodeled"
                    );
                }
            } else {
                found = Some(token);
            }
        }
    }
    Ok(found)
}

fn token_names_windows_linker(token: &str) -> bool {
    let file_name = windows_script_file_name(token);
    file_name.eq_ignore_ascii_case("lld-link.exe") || file_name.eq_ignore_ascii_case("link.exe")
}

/// File name as `cmd` sees it. Separators are both `/` and `\`, including
/// when this process is not Windows.
fn windows_script_file_name(token: &str) -> &str {
    let bytes = token.as_bytes();
    let mut start = 0;
    for (index, byte) in bytes.iter().enumerate() {
        if *byte == b'/' || *byte == b'\\' {
            start = index + 1;
        }
    }
    &token[start..]
}

fn same_linker_command(left: &str, right: &str) -> bool {
    left.replace('\\', "/")
        .eq_ignore_ascii_case(&right.replace('\\', "/"))
}

/// Split one `cmd` line on whitespace, keeping a quoted path together.
/// Quotes are the script's syntax, not part of the command.
fn cmd_tokens(line: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    for character in line.chars() {
        if character == '"' {
            quoted = !quoted;
            continue;
        }
        if character.is_whitespace() && !quoted {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
            continue;
        }
        current.push(character);
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

fn resolve_forwarded_windows_linker(
    named: &str,
    wrapper: &Path,
    environment: &WindowsProbeEnvironment,
) -> Result<PathBuf> {
    let named = named.replace('\\', "/");
    let named_path = Path::new(&named);
    if !is_path_like(named_path) {
        return path_lookup(environment, &named).with_context(|| {
            format!(
                "wrapper {} names {named}, which is not on PATH",
                wrapper.display()
            )
        });
    }
    if named_path.is_absolute() {
        return Ok(named_path.to_path_buf());
    }
    let cwd = environment.cwd.as_deref().with_context(|| {
        format!(
            "current directory is unavailable to resolve {named} in {}",
            wrapper.display()
        )
    })?;
    Ok(cwd.join(named_path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::process_state_test_lock;

    fn words(words: &[&str]) -> Vec<String> {
        words.iter().map(|word| word.to_string()).collect()
    }

    #[test]
    fn cmd_tokens_keeps_a_quoted_path_and_drops_empty_spans() {
        assert_eq!(
            cmd_tokens(r#""C:\Program Files\link.exe" /libpath:a"#),
            ["C:\\Program Files\\link.exe", "/libpath:a"]
        );
        // A trailing separator leaves `current` empty. Pushing that empty
        // token is what `delete !` in the final check would do.
        assert_eq!(cmd_tokens("link.exe "), ["link.exe"]);
        assert_eq!(cmd_tokens("  link.exe"), ["link.exe"]);
        assert!(cmd_tokens(" \t ").is_empty());
    }

    #[test]
    fn linker_selection_reads_link_arguments_as_the_driver_does() {
        let selection = LinkerSelection::from_words(&words(&[
            "-fuse-ld=gold",
            "-Wl,--as-needed",
            "-B",
            "/a",
            "-B/b",
            "--prefix=/c",
            "--prefix",
            "/d",
            "-fuse-ld=mold",
        ]))
        .unwrap();
        assert_eq!(selection.fuse_ld.as_deref(), Some("mold"), "last one wins");
        assert_eq!(selection.search_dirs, ["/a", "/b", "/c", "/d"]);
        assert_eq!(selection.ld_path, None);
        assert!(LinkerSelection::from_words(&words(&["-B"])).is_err());
        assert!(LinkerSelection::from_words(&words(&["--prefix"])).is_err());

        let args = crate::args::RustcArgs::parse(&words(&[
            "rustc",
            "--crate-type",
            "bin",
            "main.rs",
            "-C",
            "link-args=-B/x -fuse-ld=lld",
            "-C",
            "link-arg=--ld-path=/opt/ld",
            "-C",
            "opt-level=1",
        ]))
        .unwrap();
        let selection = LinkerSelection::of(&args).unwrap();
        assert_eq!(selection.search_dirs, ["/x"]);
        assert_eq!(selection.fuse_ld.as_deref(), Some("lld"));
        assert_eq!(selection.ld_path.as_deref(), Some("/opt/ld"));

        // `link-arg` and `link-args` reach the driver in command-line order.
        let args = crate::args::RustcArgs::parse(&words(&[
            "rustc",
            "--crate-type",
            "bin",
            "main.rs",
            "-C",
            "link-arg=-fuse-ld=gold",
            "-C",
            "link-args=-fuse-ld=mold -B/y",
            "-C",
            "link-arg=-fuse-ld=lld",
        ]))
        .unwrap();
        assert_eq!(
            LinkerSelection::of(&args).unwrap().fuse_ld.as_deref(),
            Some("lld")
        );
    }

    #[test]
    fn linker_query_follows_the_drivers_rules() {
        let query = |given: &[&str]| LinkerSelection::from_words(&words(given)).unwrap().query();
        let named = |name: &str| LinkerQuery::Named(name.to_string());
        let path = |path: &str| LinkerQuery::Path(PathBuf::from(path));
        assert_eq!(query(&[]).unwrap(), named("ld"));
        assert_eq!(query(&["-fuse-ld=mold"]).unwrap(), named("ld.mold"));
        assert_eq!(
            query(&["-fuse-ld=/opt/mold/bin/mold"]).unwrap(),
            path("/opt/mold/bin/mold")
        );
        assert_eq!(query(&["-fuse-ld=bin/mold"]).unwrap(), path("bin/mold"));
        for given in [
            &["-fuse-ld=lld", "--ld-path=/opt/ld"][..],
            &["--ld-path=/opt/ld", "-fuse-ld=lld"][..],
        ] {
            assert_eq!(query(given).unwrap(), path("/opt/ld"), "{given:?}");
        }
        assert_eq!(query(&["--ld-path=tools/ld"]).unwrap(), path("tools/ld"));
        assert_eq!(
            query(&["--ld-path=ld.mold"]).unwrap(),
            named("ld.mold"),
            "a bare --ld-path name is searched like any program"
        );
        for given in ["--ld-path=", "-fuse-ld="] {
            assert!(query(&[given]).is_err(), "{given}");
        }

        // rustc's bundled lld is searched first and used unless the link
        // picks its own linker.
        let bundled = |given: &[&str]| {
            LinkerSelection::from_words(&words(given))
                .unwrap()
                .with_bundled_lld(PathBuf::from("/sysroot/gcc-ld"))
        };
        assert_eq!(bundled(&[]).query().unwrap(), named("ld.lld"));
        assert_eq!(
            bundled(&["-fuse-ld=mold"]).query().unwrap(),
            named("ld.mold")
        );
        assert_eq!(
            bundled(&["-B/user"])
                .driver_search_dirs()
                .collect::<Vec<_>>(),
            ["/sysroot/gcc-ld", "/user"]
        );
    }

    /// A driver that places `-print-prog-name` names in its `-B` directories,
    /// then its own program directory, among executable files only, echoes
    /// anything else back, and logs every call so a test can tell a memo hit
    /// from a probe. A relative `-B` gives a relative answer, as GCC's does.
    #[cfg(unix)]
    fn fake_linker_driver(root: &Path) -> (PathBuf, PathBuf) {
        let programs = root.join("libexec");
        let later = root.join("libexec-later");
        std::fs::create_dir_all(&programs).unwrap();
        let log = root.join("driver-calls");
        let driver = root.join("cc");
        kache_fs::testutil::write_executable(
            &driver,
            format!(
                r#"#!/bin/sh
echo "$*" >> "{log}"
dirs=""
for arg in "$@"; do
    case "$arg" in
        -B*) dirs="$dirs ${{arg#-B}}" ;;
        -print-search-dirs) echo "programs: ={programs}:{later}"; exit 0 ;;
        -print-prog-name=*)
            name=${{arg#-print-prog-name=}}
            for dir in $dirs {programs} {later}; do
                if [ -x "$dir/$name" ]; then echo "$dir/$name"; exit 0; fi
            done
            echo "$name"; exit 0 ;;
    esac
done
"#,
                log = log.display(),
                programs = programs.display(),
                later = later.display()
            ),
        );
        (driver, log)
    }

    #[cfg(unix)]
    fn driver_calls(log: &Path) -> usize {
        std::fs::read_to_string(log).map_or(0, |text| text.lines().count())
    }

    #[cfg(unix)]
    #[test]
    fn the_driver_places_the_linker_it_runs() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let (driver, _) = fake_linker_driver(&root);
        let bin = root.join("bin");
        let extra = root.join("extra");
        for dir in [&bin, &extra] {
            std::fs::create_dir_all(dir).unwrap();
        }
        kache_fs::testutil::write_executable(&root.join("libexec/ld"), "gnu ld");
        kache_fs::testutil::write_executable(&bin.join("ld.mold"), "mold on PATH");
        kache_fs::testutil::write_executable(&extra.join("ld.mold"), "mold under -B");
        let env =
            InvocationEnv::from_parts([("PATH", &bin)], Some(root.clone()), None, root.clone());
        let place = |given: &[&str]| {
            place_linker(
                &driver,
                &LinkerSelection::from_words(&words(given)).unwrap(),
                &env,
            )
        };

        assert_eq!(place(&[]).unwrap(), root.join("libexec/ld"));
        assert_eq!(place(&["-fuse-ld=mold"]).unwrap(), bin.join("ld.mold"));
        let extra_arg = format!("-B{}", extra.display());
        assert_eq!(
            place(&[&extra_arg, "-fuse-ld=mold"]).unwrap(),
            extra.join("ld.mold")
        );
        assert_eq!(
            place(&["-Bextra", "-fuse-ld=mold"]).unwrap(),
            extra.join("ld.mold"),
            "a relative placement is the one under the working directory, not PATH's"
        );
        let ld_path = format!("--ld-path={}", extra.join("ld.mold").display());
        assert_eq!(place(&[&ld_path]).unwrap(), extra.join("ld.mold"));
        assert_eq!(
            place(&["--ld-path=extra/ld.mold"]).unwrap(),
            extra.join("ld.mold")
        );
        assert_eq!(place(&["--ld-path=ld.mold"]).unwrap(), bin.join("ld.mold"));

        let missing = place(&["-fuse-ld=gold"]).unwrap_err();
        assert!(missing.to_string().contains("not installed"), "{missing:#}");
        let gone = format!("--ld-path={}", root.join("nowhere").display());
        assert!(place(&[&gone]).is_err());
    }

    /// The CRT and linker placement memos are keyed by the compiler a
    /// forwarding driver selects through `CC`: under the same `PATH` and the
    /// same driver file, another `CC` is another placement.
    #[cfg(unix)]
    #[test]
    fn placement_memos_are_keyed_by_the_compiler_cc_names() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let driver = root.join("link-driver");
        kache_fs::testutil::write_executable(&driver, "#!/bin/sh\nexit 0\n");
        let with_cc = |cc: &str| {
            InvocationEnv::from_parts(
                [("PATH", "/bin"), ("CC", cc)],
                Some(root.clone()),
                None,
                root.clone(),
            )
        };
        let digest = |cc: &str| crt_memo_digest(&driver, &with_cc(cc)).unwrap();
        assert_ne!(digest("gcc"), digest("clang"));
        assert_eq!(digest("gcc"), digest("gcc"));
        let selection = LinkerSelection::from_words(&words(&[])).unwrap();
        let linker = |cc: &str| linker_memo_digest(&driver, &selection, &with_cc(cc)).unwrap();
        assert_ne!(linker("gcc"), linker("clang"));
    }

    #[cfg(unix)]
    #[test]
    fn absent_search_candidates_follow_symlinks_and_reject_lookup_errors() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let candidate = dir.path().join("ld.lld");
        let target = dir.path().join("linker");
        let absent = location_stamp(&candidate).unwrap();
        assert!(location_matches(&candidate, &absent));
        symlink(&target, &candidate).unwrap();
        assert!(location_matches(&candidate, &absent));
        std::fs::write(&target, "linker").unwrap();
        assert!(!location_matches(&candidate, &absent));
        assert!(location_matches(&target.join("ld"), &absent));
        let present = location_stamp(&candidate).unwrap();
        assert!(location_matches(&candidate, &present));
        std::fs::remove_file(&target).unwrap();
        assert!(!location_matches(&candidate, &present));
        symlink(&candidate, &target).unwrap();
        assert!(!location_matches(&candidate, &absent));
    }

    #[cfg(unix)]
    #[test]
    fn location_stamps_include_the_candidates_unix_mode() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let candidate = directory.path().join("ld.mold");
        std::fs::write(&candidate, "linker").unwrap();
        std::fs::set_permissions(&candidate, std::fs::Permissions::from_mode(0o640)).unwrap();
        let metadata = std::fs::metadata(&candidate).unwrap();
        // Checking the mode independently of clock advancement catches a
        // chmod within one filesystem timestamp tick on every test run.
        assert_eq!(
            directory_stamp(&candidate),
            Some(format!(
                "{}:{}:{}",
                crate::cache_key::metadata_mtime_ns(&metadata),
                crate::cache_key::metadata_ctime_ns(&metadata),
                0o100640 // regular file with the permissions above
            ))
        );
    }

    #[cfg(unix)]
    #[test]
    fn wsl_probes_the_driver_directly_only_with_drive_mounts_on_path() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let (driver, log) = fake_linker_driver(&root);
        let linker = root.join("libexec/ld.mold");
        kache_fs::testutil::write_executable(&linker, "mold");
        let selection = LinkerSelection::from_words(&words(&["-fuse-ld=mold"])).unwrap();
        let search = DriverSearch::default();
        let memo = tempfile::tempdir().unwrap();
        for (wsl, path, expected_calls) in [
            (false, "/usr/bin:/mnt/c/bin", 0),
            (true, "/usr/bin:/mnt/c/bin", 1),
            (true, "/usr/bin:/mnt/data/bin", 0),
            (true, "/usr/bin:/mnt/1/bin", 0),
            (true, "/usr/bin", 0),
        ] {
            let mut vars = vec![("PATH", std::ffi::OsString::from(path))];
            if wsl {
                vars.push(("WSL_DISTRO_NAME", "Ubuntu".into()));
            }
            let env = InvocationEnv::from_parts(vars, Some(root.clone()), None, root.clone());
            let place = || {
                place_linker_memoized_for(memo.path(), &driver, &selection, &search, &env).unwrap()
            };
            assert_eq!(place(), linker);
            let before = driver_calls(&log);
            assert_eq!(place(), linker);
            assert_eq!(driver_calls(&log) - before, expected_calls, "{wsl} {path}");
        }
    }

    /// The placement is remembered, a linker replaced in place re-keys
    /// through its content, and anything that changes what the search finds
    /// invalidates the placement: a missing PATH or driver directory created
    /// later, a symlinked PATH directory retargeted, and an earlier candidate
    /// made executable.
    #[cfg(unix)]
    #[test]
    fn linker_placement_memo_follows_what_the_driver_would_run() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let (driver, log) = fake_linker_driver(&root);
        let missing = root.join("missing/bin");
        let linked = root.join("linked");
        let empty = root.join("empty");
        let other = root.join("other");
        let early = root.join("early");
        let late = root.join("late");
        for dir in [&empty, &other, &early, &late] {
            std::fs::create_dir_all(dir).unwrap();
        }
        std::os::unix::fs::symlink(&empty, &linked).unwrap();
        kache_fs::testutil::write_executable(&late.join("ld.mold"), "mold 2.42.1");
        let path = std::env::join_paths([&missing, &linked, &early, &late]).unwrap();
        let env =
            InvocationEnv::from_parts([("PATH", path)], Some(root.clone()), None, root.clone());
        // Outside `root`: `root` is the watched ancestor of the missing PATH
        // directory, and creating the memo directory there would change it.
        let memo_root = tempfile::tempdir().unwrap();
        let memo = memo_root.path().join("probes");
        let mold = LinkerSelection::from_words(&words(&["-fuse-ld=mold"])).unwrap();
        let identity = || {
            let search = DriverSearch::default();
            let placed = place_linker_memoized_for(&memo, &driver, &mold, &search, &env).unwrap();
            (placed.clone(), hash_file(&placed).unwrap())
        };
        let placed_from_memo = || {
            let calls = driver_calls(&log);
            let placed = identity().0;
            (placed, driver_calls(&log) == calls)
        };

        let (placed, old) = identity();
        assert_eq!(placed, late.join("ld.mold"));
        assert_eq!(
            placed_from_memo(),
            (late.join("ld.mold"), true),
            "a valid memo runs no driver"
        );

        // Same driver, same flags, same path, new linker: a new identity.
        kache_fs::testutil::write_executable(&late.join("ld.mold"), "mold 3.0.0");
        let (placed, new) = identity();
        assert_eq!(placed, late.join("ld.mold"));
        assert_ne!(new, old, "an upgraded linker must change the identity");

        // A candidate that is not executable is skipped, until it is.
        std::fs::write(early.join("ld.mold"), "not yet executable").unwrap();
        assert_eq!(identity().0, late.join("ld.mold"));
        assert_eq!(placed_from_memo(), (late.join("ld.mold"), true));
        let mut mode = std::fs::metadata(early.join("ld.mold"))
            .unwrap()
            .permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut mode, 0o755);
        std::fs::set_permissions(early.join("ld.mold"), mode).unwrap();
        assert_eq!(placed_from_memo(), (early.join("ld.mold"), false));

        // Retargeting a symlinked PATH directory changes the search.
        kache_fs::testutil::write_executable(&other.join("ld.mold"), "mold via symlink");
        assert_eq!(placed_from_memo(), (early.join("ld.mold"), true));
        std::fs::remove_file(&linked).unwrap();
        std::os::unix::fs::symlink(&other, &linked).unwrap();
        assert_eq!(placed_from_memo(), (linked.join("ld.mold"), false));

        // So does creating a PATH directory that did not exist.
        std::fs::create_dir_all(&missing).unwrap();
        kache_fs::testutil::write_executable(&missing.join("ld.mold"), "mold, new");
        assert_eq!(placed_from_memo(), (missing.join("ld.mold"), false));

        // And a driver program directory that did not exist yet.
        let later = root.join("libexec-later");
        std::fs::create_dir_all(&later).unwrap();
        kache_fs::testutil::write_executable(&later.join("ld.mold"), "mold, driver's");
        assert_eq!(placed_from_memo(), (later.join("ld.mold"), false));

        // The selection is part of the memo's identity.
        let lld = LinkerSelection::from_words(&words(&["-fuse-ld=lld"])).unwrap();
        let search = DriverSearch::default();
        assert!(place_linker_memoized_for(&memo, &driver, &lld, &search, &env).is_err());
    }

    /// A link driver that is a script, with two toolchains. `version` in the
    /// working directory picks the compiler that answers everything, as a
    /// version manager's shim does. `local` picks one for the links and the
    /// placements only, and the driver still reports the first one's search
    /// directories.
    #[cfg(unix)]
    fn project_driver(root: &Path) -> (PathBuf, PathBuf) {
        for version in ["1", "2"] {
            let toolchain = root.join(version);
            std::fs::create_dir(&toolchain).unwrap();
            for file in ["crt1.o", "libc.so"] {
                std::fs::write(toolchain.join(file), format!("{version}:{file}")).unwrap();
            }
            kache_fs::testutil::write_executable(&toolchain.join("ld"), version);
        }
        let log = root.join("driver-calls");
        let driver = root.join("cc");
        kache_fs::testutil::write_executable(
            &driver,
            format!(
                r#"#!/bin/sh
echo "$*" >> "{log}"
dir="{root}/$(cat version)"
case "$1" in
    -print-search-dirs) printf 'programs: =%s:%s\nlibraries: =%s\n' "${{2#-B}}" "$dir" "$dir" ;;
    -print-*)
        if [ -f local ]; then dir="{root}/$(cat local)"; fi
        name="${{1#*=}}"
        if [ -f "$dir/$name" ]; then echo "$dir/$name"; else echo "$name"; fi ;;
esac
"#,
                log = log.display(),
                root = root.display()
            ),
        );
        (driver, log)
    }

    /// Cargo links each registry crate from that crate's directory. The first
    /// one pays for every CRT placement, and the others ask enough to see
    /// whether the driver would place them the same way.
    #[cfg(unix)]
    #[test]
    fn working_directories_share_crt_placements_the_driver_confirms() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let (driver, log) = project_driver(&root);
        let memo = root.join("probes");
        // The shim uses cat. In a Nix build it lives in the store, outside /usr/bin.
        let cat = {
            let _lock = process_state_test_lock();
            InvocationEnv::capture()
                .resolve_program(Path::new("cat"))
                .unwrap()
        };
        let plain = LinkerSelection::default();
        // Links in the directory `name` and returns what the driver was asked.
        let link_in = |name: &str, picks: &[(&str, &str)]| {
            let cwd = root.join(name);
            std::fs::create_dir_all(&cwd).unwrap();
            for (file, version) in picks {
                std::fs::write(cwd.join(file), version).unwrap();
            }
            let expected = root.join(picks.last().unwrap().1);
            let env = InvocationEnv::from_parts(
                [("PATH", cat.parent().unwrap())],
                Some(cwd.clone()),
                None,
                cwd,
            );
            let before = driver_calls(&log);
            let search = DriverSearch::default();
            let objects =
                probe_linux_crt_objects_memoized_for(&memo, &driver, hash_file, &search, &env)
                    .unwrap();
            for file in ["crt1.o", "libc.so"] {
                let placed = hash_file(&expected.join(file)).unwrap();
                assert_eq!(objects[file], placed, "{name}: {file}");
            }
            let linker = place_linker_memoized_for(&memo, &driver, &plain, &search, &env).unwrap();
            assert_eq!(linker, expected.join("ld"), "{name}");
            let asked = std::fs::read_to_string(&log).unwrap();
            asked
                .lines()
                .skip(before)
                .map(str::to_string)
                .collect::<Vec<_>>()
        };
        let confirmed = [
            "-print-search-dirs -B/kache-added-search-dir",
            "-print-file-name=crt1.o",
            "-print-prog-name=ld",
        ];

        let first = link_in("first", &[("version", "1")]);
        assert!(first.contains(&"-print-file-name=libc.so".to_string()));
        assert_eq!(link_in("second", &[("version", "1")]), confirmed);
        assert!(
            link_in("second", &[("version", "1")]).is_empty(),
            "a directory that shared a memo remembers it"
        );
        // The same files in both: only the answers tell these apart.
        assert_eq!(link_in("shim", &[("version", "2")]).len(), first.len());
        assert_eq!(
            link_in("local", &[("version", "1"), ("local", "2")]).len(),
            first.len()
        );
    }

    /// A placement is only shared when no search path, given to the driver or
    /// reported by it, starts from the working directory.
    #[cfg(unix)]
    #[test]
    fn a_relative_search_path_keeps_crt_placements_in_their_directory() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let shared = |answer: &str, vars: &[(&str, &str)]| {
            let driver = root.join("cc");
            kache_fs::testutil::write_executable(&driver, format!("#!/bin/sh\n{answer}\n"));
            let env = InvocationEnv::from_parts(
                vars.iter().copied(),
                Some(root.clone()),
                None,
                root.clone(),
            );
            let search = DriverSearch::default();
            shared_crt_memo_digest(&driver, &search, Path::new("/c/crt1.o"), &env).is_some()
        };
        let path = ("PATH", "/usr/bin:/bin");
        // As Clang and GCC print the directory they are given with `-B`.
        let absolute = "echo \"programs: =${2#-B}:/b\"; echo 'libraries: =/c'";
        assert!(shared(absolute, &[path]));
        assert!(shared(
            "echo \"libraries: =${2#-B}/x86_64/12/:/c\"",
            &[path]
        ));
        assert!(!shared(absolute, &[("PATH", "/usr/bin:tools")]));
        for name in CRT_SEARCH_ENV {
            assert!(shared(absolute, &[path, (name, "/lib")]), "{name}");
            assert!(!shared(absolute, &[path, (name, "lib")]), "{name}");
        }
        for answer in [
            "echo \"programs: =${2#-B}:b\"; echo 'libraries: =/c'",
            "echo \"programs: =${2#-B}\"; echo 'libraries: =/c:./d'",
            "echo 'programs: =/a'; echo 'libraries: =/c'",
            "echo \"install: ${2#-B}\"",
            "echo \"libraries: =${2#-B}\"; exit 1",
        ] {
            assert!(!shared(answer, &[path]), "{answer}");
        }
    }

    /// The C compiler of a Linux machine reports what sharing needs to see.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_system_compiler_can_share_its_crt_placements() {
        let env = InvocationEnv::from_parts(
            [("PATH", "/usr/local/bin:/usr/bin:/bin")],
            Some(PathBuf::from("/")),
            None,
            PathBuf::from("/"),
        );
        let Some(cc) = env.resolve_program(Path::new("cc")) else {
            return;
        };
        let search = DriverSearch::default();
        let crt1 = print_file_name_for(&cc, SHARED_MEMO_PROBE, &env)
            .unwrap()
            .unwrap();
        let answer = search.answer(&cc, &env).map(String::from_utf8_lossy);
        assert!(
            shared_crt_memo_digest(&cc, &search, &crt1, &env).is_some(),
            "{answer:?}"
        );
    }

    /// A placement is an absolute path to a file that exists. Anything else a
    /// driver prints means it has no such file, and only a failure is an error.
    #[cfg(unix)]
    #[test]
    fn a_driver_answer_is_a_placement_only_when_the_file_exists() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let file = root.join("crt1.o");
        std::fs::write(&file, "").unwrap();
        let driver = root.join("cc");
        let env = InvocationEnv::from_parts(
            [("PATH", "/usr/bin:/bin")],
            Some(root.clone()),
            None,
            root.clone(),
        );
        let answer = |body: &str| {
            kache_fs::testutil::write_executable(&driver, format!("#!/bin/sh\n{body}\n"));
            print_file_name_for(&driver, "crt1.o", &env)
        };
        let placed = format!("echo '{}'", file.display());
        assert_eq!(answer(&placed).unwrap(), Some(file.clone()));
        assert_eq!(answer("echo \"${1#*=}\"").unwrap(), None, "echoed name");
        assert_eq!(answer("echo /nowhere/crt1.o").unwrap(), None, "no file");
        assert_eq!(answer("").unwrap(), None, "no answer");
        assert!(answer(&format!("{placed}; exit 1")).is_err());
    }

    /// A driver that could not answer once is asked again, not remembered as
    /// having no such file.
    #[cfg(unix)]
    #[test]
    fn crt_placements_are_not_remembered_after_a_failed_call() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        for file in ["crt1.o", "libc.so", "crti.o"] {
            std::fs::write(root.join(file), file).unwrap();
        }
        let driver = root.join("cc");
        kache_fs::testutil::write_executable(
            &driver,
            format!(
                r#"#!/bin/sh
name="${{1#*=}}"
case "$1" in
    -print-search-dirs) echo "libraries: ={root}" ;;
    -print-file-name=crti.o) [ -f busy ] && exit 1; echo "{root}/crti.o" ;;
    *) if [ -f "{root}/$name" ]; then echo "{root}/$name"; else echo "$name"; fi ;;
esac
"#,
                root = root.display()
            ),
        );
        let cwd = root.join("crate");
        std::fs::create_dir(&cwd).unwrap();
        std::fs::write(cwd.join("busy"), "").unwrap();
        let env = InvocationEnv::from_parts(
            [("PATH", "/usr/bin:/bin")],
            Some(cwd.clone()),
            None,
            cwd.clone(),
        );
        let memo = root.join("crate/probes");
        let probe = || {
            let search = DriverSearch::default();
            probe_linux_crt_objects_memoized_for(&memo, &driver, hash_file, &search, &env).unwrap()
        };
        assert!(!probe().contains_key("crti.o"));
        std::fs::remove_file(cwd.join("busy")).unwrap();
        assert!(probe().contains_key("crti.o"));
    }

    /// A driver that names no directory leaves nothing to check a memo by.
    #[cfg(unix)]
    #[test]
    fn crt_placements_without_searched_directories_are_not_remembered() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let driver = root.join("cc");
        kache_fs::testutil::write_executable(&driver, "#!/bin/sh\nexit 0\n");
        let env = InvocationEnv::from_parts(
            [("PATH", "/usr/bin:/bin")],
            Some(root.clone()),
            None,
            root.clone(),
        );
        let search = DriverSearch::default();
        let memo = root.join("probes");
        assert!(
            probe_linux_crt_objects_memoized_for(&memo, &driver, hash_file, &search, &env).is_err()
        );
        assert!(!memo.exists());
    }

    #[cfg(unix)]
    #[test]
    fn crt_probes_and_memos_keep_relative_search_paths_client_local() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let driver = root.join("driver-cc");
        kache_fs::testutil::write_executable(
            &driver,
            r#"#!/bin/sh
case "$1" in
    -print-search-dirs) printf 'libraries: =%s/%s\n' "$PWD" "$LIBRARY_PATH" ;;
    -print-file-name=*)
        name=${1#-print-file-name=}
        path=$PWD/$LIBRARY_PATH/$name
        if [ -f "$path" ]; then printf '%s\n' "$path"; else printf '%s\n' "$name"; fi ;;
esac
"#,
        );
        let snapshot = |name: &str| {
            let cwd = root.join(name);
            std::fs::create_dir_all(cwd.join("lib")).unwrap();
            for file in ["crt1.o", "libc.so", "crti.o"] {
                std::fs::write(cwd.join("lib").join(file), format!("{name}:{file}")).unwrap();
            }
            InvocationEnv::from_parts([("LIBRARY_PATH", "lib")], Some(cwd.clone()), None, cwd)
        };
        let first = snapshot("first");
        let second = snapshot("second");
        let memo = root.join("memo");
        let resolve = |env: &InvocationEnv| {
            let search = DriverSearch::default();
            let result =
                probe_linux_crt_objects_memoized_for(&memo, &driver, hash_file, &search, env)
                    .unwrap();
            for name in ["crt1.o", "libc.so", "crti.o"] {
                assert_eq!(
                    result[name],
                    hash_file(&env.cwd().unwrap().join("lib").join(name)).unwrap()
                );
            }
            result
        };
        let (left, right) = std::thread::scope(|scope| {
            let left = scope.spawn(|| resolve(&first));
            let right = scope.spawn(|| resolve(&second));
            (left.join().unwrap(), right.join().unwrap())
        });
        assert_ne!(left, right);
        assert_eq!(left, resolve(&first));
        assert_eq!(right, resolve(&second));
        for env in [&first, &second] {
            let search = DriverSearch::default();
            assert!(crt_placement_memo_for(&memo, &driver, &search, env).is_some());
        }
    }

    #[cfg(unix)]
    #[test]
    fn windows_probes_select_each_clients_relative_path_and_lib() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let snapshot = |name: &str| {
            let cwd = root.join(name);
            std::fs::create_dir_all(cwd.join("tools")).unwrap();
            std::fs::create_dir(cwd.join("libs")).unwrap();
            for library in ["libcmt.lib", "libvcruntime.lib", "ucrt.lib"] {
                std::fs::write(cwd.join("libs").join(library), format!("{name}:{library}"))
                    .unwrap();
            }
            let cl_banner = compiler_banner("x64");
            for (file, banner) in [("link.exe", LINK_BANNER), ("cl.exe", cl_banner.as_str())] {
                kache_fs::testutil::write_executable(
                    &cwd.join("tools").join(file),
                    format!(
                        "#!/bin/sh\nprintf '%s\\n' \"$CLIENT_NAME\" \"$PWD\" > {file}.context\nprintf '%s\\n' '{banner}'\n"
                    ),
                );
            }
            InvocationEnv::from_parts(
                [
                    ("PATH", "tools"),
                    ("LIB", "libs"),
                    ("CLIENT_NAME", name),
                    ("VCToolsVersion", "14.44.35207"),
                    ("WindowsSDKVersion", "10.0.26100.0"),
                    ("UCRTVersion", "10.0.26100.0"),
                    ("KACHE_CACHE_DIR", "cache"),
                ],
                Some(cwd.clone()),
                None,
                cwd,
            )
        };
        let first = snapshot("first");
        let second = snapshot("second");
        let probe = |env: &InvocationEnv| {
            let identity = probe_windows_msvc_identity_with_library_dirs_for(
                None,
                "x64",
                &[],
                &[],
                &[],
                &[],
                &[],
                hash_file,
                hash_file,
                env,
                None,
                None,
            )
            .unwrap();
            let cwd = env.cwd().unwrap();
            assert_eq!(
                identity.libraries["libcmt.lib"],
                hash_file(&cwd.join("libs/libcmt.lib")).unwrap()
            );
            let tools = cwd.join("tools");
            let expected = format!("{}\n{}\n", env.var("CLIENT_NAME").unwrap(), tools.display());
            for file in ["link.exe.context", "cl.exe.context"] {
                assert_eq!(std::fs::read_to_string(tools.join(file)).unwrap(), expected);
            }
            identity.encode()
        };
        let (left, right) = std::thread::scope(|scope| {
            let left = scope.spawn(|| probe(&first));
            let right = scope.spawn(|| probe(&second));
            (left.join().unwrap(), right.join().unwrap())
        });
        assert_ne!(
            left, right,
            "the selected runtime bytes belong to each client"
        );
    }

    #[test]
    fn windows_banner_memo_uses_snapshot_path_language_and_tool_directory() {
        let snapshot = |path: &str, language: &str, cwd: &str| {
            InvocationEnv::from_parts(
                [("PATH", path), ("VSLANG", language)],
                Some(cwd.into()),
                None,
                cwd.into(),
            )
        };
        let absolute = if cfg!(windows) {
            "C:\\msvc\\link.exe"
        } else {
            "/msvc/link.exe"
        };
        for tool in ["link.exe", absolute] {
            let key = |env: &InvocationEnv| {
                banner_memo_key_for(WindowsTool::Link, Path::new(tool), "bytes", &[], env)
            };
            let baseline = key(&snapshot("tools", "1033", "/first"));
            assert_eq!(baseline, key(&snapshot("tools", "1033", "/first")));
            assert_ne!(baseline, key(&snapshot("other-tools", "1033", "/first")));
            assert_ne!(baseline, key(&snapshot("tools", "1031", "/first")));
            // Only a relative tool moves with the invocation's directory,
            // also when that directory cannot resolve it.
            for (first, second) in [("/first", "/second"), ("first", "second")] {
                assert_eq!(
                    key(&snapshot("tools", "1033", first))
                        == key(&snapshot("tools", "1033", second)),
                    tool == absolute,
                    "{tool} from {first} and {second}"
                );
            }
        }
    }

    /// Cargo runs rustc for each registry package in that package's own
    /// directory. The banner probe runs in the tool's directory, so one memo
    /// serves every package. An LLD outside rustc's tool directory may be a
    /// launcher and runs each time, as does any `lld-link`.
    #[cfg(unix)]
    #[test]
    fn windows_banner_probes_run_once_for_all_package_directories() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let msvc = root.join("msvc");
        let bundled = rustc_tool_dir(&root, "x86_64-pc-windows-msvc");
        let packages = ["first", "second", "third"].map(|name| root.join(name));
        for path in packages.iter().chain([&msvc, &bundled]) {
            std::fs::create_dir_all(path).unwrap();
        }
        let cl_banner = compiler_banner("x64");
        for (tool, path, banner, runs) in [
            (WindowsTool::Link, msvc.join("link.exe"), LINK_BANNER, 1),
            (WindowsTool::Cl, msvc.join("cl.exe"), &cl_banner, 1),
            (
                WindowsTool::LldLink,
                bundled.join("rust-lld.exe"),
                LLD_LINK_BANNER,
                1,
            ),
            (
                WindowsTool::LldLink,
                msvc.join("rust-lld.exe"),
                LLD_LINK_BANNER,
                3,
            ),
            (
                WindowsTool::LldLink,
                bundled.join("lld-link.exe"),
                LLD_LINK_BANNER,
                3,
            ),
        ] {
            let log = path.with_extension("log");
            kache_fs::testutil::write_executable(
                &path,
                format!(
                    "#!/bin/sh\npwd -P >> '{}'\nprintf '%s\\n' '{banner}'\n",
                    log.display()
                ),
            );
            for cwd in &packages {
                let env = InvocationEnv::from_parts(
                    [("PATH", "/usr/bin:/bin")],
                    Some(cwd.clone()),
                    None,
                    cwd.clone(),
                );
                assert_eq!(
                    run_windows_tool_in_for(
                        Some(&root.join("memo")),
                        tool,
                        &path,
                        &[],
                        &env,
                        &hash_file,
                    )
                    .unwrap(),
                    banner
                );
            }
            assert_eq!(
                std::fs::read_to_string(&log).unwrap(),
                format!("{}\n", path.parent().unwrap().display()).repeat(runs),
                "{}",
                path.display()
            );
        }
    }

    const LINK_BANNER: &str = "Microsoft (R) Incremental Linker Version 14.44.35207.0";
    const LLD_LINK_BANNER: &str = "LLD 19.1.0 COFF Linker";

    fn placed(dir: &Path, name: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, name).unwrap();
        path
    }

    /// The name a tool reports in diagnostics is the name the parser
    /// recognises on disk; a drifting spelling would make an error message
    /// name a tool `windows_tool_from_name` cannot find.
    #[test]
    fn windows_tool_names_round_trip_through_the_parser() {
        for (tool, name) in [
            (WindowsTool::Link, "link.exe"),
            (WindowsTool::LldLink, "lld-link.exe"),
            (WindowsTool::Cl, "cl.exe"),
        ] {
            assert_eq!(tool.name(), name);
            assert_eq!(windows_tool_from_name(Path::new(tool.name())), Some(tool));
        }
    }

    fn compiler_banner(architecture: &str) -> String {
        format!("Microsoft (R) C/C++ Optimizing Compiler Version 19.44.35207 for {architecture}")
    }

    fn windows_environment(directory: &Path, architecture: &str) -> WindowsProbeEnvironment {
        for name in [
            "link.exe",
            "cl.exe",
            "libcmt.lib",
            "libvcruntime.lib",
            "ucrt.lib",
        ] {
            std::fs::write(directory.join(name), name).unwrap();
        }
        let variables = BTreeMap::from([
            ("Platform".into(), architecture.into()),
            ("VCToolsVersion".into(), "14.44.35207".into()),
            ("WindowsSDKVersion".into(), "10.0.26100.0".into()),
            ("UCRTVersion".into(), "10.0.26100.0".into()),
            ("LIB".into(), directory.to_string_lossy().into_owned()),
        ]);
        WindowsProbeEnvironment {
            variables,
            path: vec![directory.to_path_buf()],
            cwd: Some(directory.to_path_buf()),
            ..WindowsProbeEnvironment::default()
        }
    }

    #[test]
    fn windows_runtime_hash_memos_preserve_keys_and_revalidate_edits() {
        use crate::cache_key::{FileHasher, wall_clock_ns};
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let environment = windows_environment(root, "x64");
        for (name, byte) in [
            ("libcmt.lib", b'c'),
            ("libvcruntime.lib", b'v'),
            ("ucrt.lib", b'u'),
        ] {
            std::fs::write(root.join(name), vec![byte; 70_000]).unwrap();
        }
        let index = root.join("index.db");
        let run = |hasher: &FileHasher<'_>| {
            probe_windows_msvc_identity_with_runtime_hash(
                None,
                "x64",
                &[],
                &environment,
                |tool, _| {
                    Ok(match tool {
                        WindowsTool::Link => LINK_BANNER.to_owned(),
                        WindowsTool::Cl => compiler_banner("x64"),
                        WindowsTool::LldLink => panic!("fixture selected LINK"),
                    })
                },
                |path| hasher.hash(path),
                None,
            )
            .unwrap()
        };
        let cold = FileHasher::persistent(&index);
        let first = run(&cold);
        assert_eq!(cold.stats().cache_misses, 3);
        assert_eq!(cold.stats().bytes_hashed, 210_000);
        for (name, digest) in &first.libraries {
            assert_eq!(*digest, hash_file(&root.join(name)).unwrap());
        }
        cold.flush_memo_as_if_settled();
        drop(cold);

        let mut warm = FileHasher::persistent(&index);
        warm.arm_too_new_guard(wall_clock_ns().saturating_add(10_000_000_000), 0);
        assert_eq!(run(&warm).encode(), first.encode());
        assert_eq!(warm.stats().cache_hits, 3);
        assert_eq!(warm.stats().bytes_hashed, 0);
        assert!(!warm.inputs_changed_since_keyed());
        let path = root.join("ucrt.lib");
        let before = kache_store::file_hash::FileFingerprint::from_path(&path).unwrap();
        let mtime =
            filetime::FileTime::from_last_modification_time(&std::fs::metadata(&path).unwrap());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while kache_store::file_hash::stamp_clock_ns() <= before.ctime_ns.saturating_add(20_000_000)
        {
            assert!(std::time::Instant::now() < deadline, "stamp clock stalled");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        std::fs::write(&path, vec![b'n'; 70_000]).unwrap();
        filetime::set_file_mtime(&path, mtime).unwrap();
        assert!(warm.inputs_changed_since_keyed());
        assert!(!FileHasher::guarded_inputs_unchanged_since_hash(
            &warm.take_guarded_inputs()
        ));

        let changed = FileHasher::persistent(&index);
        let second = run(&changed);
        assert_ne!(second.encode(), first.encode());
        assert_eq!(
            second.libraries["ucrt.lib"],
            blake3::hash(&vec![b'n'; 70_000]).to_hex().to_string()
        );
        assert_eq!(changed.stats().cache_hits, 2);
        assert_eq!(changed.stats().cache_misses, 1);
        assert_eq!(changed.stats().bytes_hashed, 70_000);
    }

    #[test]
    fn windows_runtime_prepare_batches_selected_ordinary_files_before_hashing() {
        let root = tempfile::tempdir().unwrap();
        let mut environment = windows_environment(root.path(), "x64");
        environment.requested_default_libraries = vec![WindowsDefaultLibrary("ucrt.lib")];
        let closed = crate::native_archive::closed_coff_archive_for_tests(b"explicit default");
        std::fs::write(root.path().join("ucrt.lib"), &closed).unwrap();
        let prepared = std::cell::Cell::new(false);
        let calls = std::cell::Cell::new(0);
        let prepare = |paths: &[&Path]| {
            calls.set(calls.get() + 1);
            assert_eq!(
                paths,
                [
                    root.path().join("libcmt.lib").as_path(),
                    root.path().join("libvcruntime.lib").as_path()
                ]
            );
            prepared.set(true);
            Ok(())
        };
        let reads = std::cell::Cell::new(0);
        let libraries = hash_windows_runtime_libraries_with_hash(
            &environment,
            "x64",
            "10",
            "10",
            &[],
            |path| {
                assert!(prepared.get());
                reads.set(reads.get() + 1);
                hash_file(path)
            },
            Some(&prepare),
        )
        .unwrap();
        assert_eq!(calls.get(), 1);
        assert_eq!(reads.get(), 2);
        assert_eq!(
            libraries["ucrt.lib"],
            blake3::hash(&closed).to_hex().to_string()
        );
        std::fs::write(root.path().join("ucrt.lib"), b"invalid explicit archive").unwrap();
        let pending = |paths: &[&Path]| {
            assert_eq!(paths.len(), 2);
            Err(crate::cache_key::NativeRuntimeHashesWarming.into())
        };
        let error = hash_windows_runtime_libraries_with_hash(
            &environment,
            "x64",
            "10",
            "10",
            &[],
            |_| panic!("no scalar read while pending"),
            Some(&pending),
        )
        .unwrap_err();
        assert!(
            error
                .downcast_ref::<crate::cache_key::NativeRuntimeHashesWarming>()
                .is_some(),
            "DEFAULTLIB validation must wait too"
        );
    }

    #[test]
    fn windows_runtime_family_requirements_are_checked_before_prepare_or_reads() {
        for missing in ["libvcruntime.lib", "ucrt.lib"] {
            let root = tempfile::tempdir().unwrap();
            let environment = windows_environment(root.path(), "x64");
            std::fs::remove_file(root.path().join(missing)).unwrap();
            let prepare = |_: &[&Path]| -> Result<()> { panic!("incomplete family cannot warm") };
            assert!(
                hash_windows_runtime_libraries_with_hash(
                    &environment,
                    "x64",
                    "10",
                    "10",
                    &[],
                    |_| panic!("incomplete family cannot hash"),
                    Some(&prepare)
                )
                .is_err()
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_runtime_hashes_work_without_strong_filesystem_identity() {
        use crate::cache_key::FileHasher;
        let directory = tempfile::tempdir().unwrap();
        let environment = windows_environment(directory.path(), "x64");
        for name in ["libcmt.lib", "libvcruntime.lib", "ucrt.lib"] {
            std::fs::write(directory.path().join(name), vec![b'r'; 70_000]).unwrap();
        }
        let index = directory.path().join("index.db");
        kache_store::file_hash::with_weak_windows_fingerprints_for_tests(|| {
            let run = || {
                let hasher = FileHasher::persistent(&index);
                let libraries = hash_windows_runtime_libraries_with_hash(
                    &environment,
                    "x64",
                    "10",
                    "10",
                    &[],
                    |path| hasher.hash(path),
                    None,
                )
                .unwrap();
                hasher.flush_memo_as_if_settled();
                assert_eq!(hasher.stats().cache_hits, 0);
                assert_eq!(hasher.stats().cache_misses, 3);
                assert_eq!(hasher.stats().bytes_hashed, 210_000);
                libraries
            };
            let first = run();
            assert_eq!(run(), first);
            assert_eq!(
                first["ucrt.lib"],
                blake3::hash(&vec![b'r'; 70_000]).to_hex().to_string()
            );
        });
    }

    #[test]
    fn windows_environment_names_are_case_insensitive() {
        let mut environment = WindowsProbeEnvironment {
            variables: BTreeMap::from([
                ("lIb".into(), "first".into()),
                ("vScMd_ArG_TgT_aRcH".into(), "x64".into()),
            ]),
            ..WindowsProbeEnvironment::default()
        };
        assert_eq!(environment.var("LIB"), Some("first"));
        assert_eq!(environment.var("VSCMD_ARG_TGT_ARCH"), Some("x64"));

        environment.set_var("LIB", "second");
        assert_eq!(environment.var("lib"), Some("second"));
        assert_eq!(
            environment
                .variables
                .keys()
                .filter(|name| name.eq_ignore_ascii_case("LIB"))
                .count(),
            1
        );

        environment.set_var_if_missing("lib", "third");
        assert_eq!(environment.var("LIB"), Some("second"));
        environment.set_var_if_missing("INCLUDE", "headers");
        assert_eq!(environment.var("include"), Some("headers"));

        let joined = std::env::join_paths([Path::new("one"), Path::new("two")]).unwrap();
        environment.set_var("pAtH", joined.to_string_lossy());
        environment.refresh_path();
        assert_eq!(
            environment.path,
            [PathBuf::from("one"), PathBuf::from("two")]
        );
    }

    #[cfg(not(windows))]
    #[test]
    fn manifest_system_directory_queries_cannot_use_another_hosts_paths() {
        assert!(windows_manifest_system_directories().is_err());
    }

    #[test]
    fn manifest_tool_selection_observes_shadows_and_only_the_searched_path_prefix() {
        let root = tempfile::tempdir().unwrap();
        let dirs: Vec<_> = ["shadow", "rustc", "earlier", "sdk", "later"]
            .iter()
            .map(|name| root.path().join(name))
            .collect();
        for directory in &dirs {
            std::fs::create_dir(directory).unwrap();
        }
        let selected = dirs[3].join("mt.exe");
        std::fs::write(&selected, b"merger").unwrap();
        let observed = std::cell::RefCell::new(Vec::new());
        let absent = std::cell::RefCell::new(Vec::new());
        let result = select_windows_manifest_tool(
            &dirs[1..],
            &dirs[..1],
            |directory| {
                observed.borrow_mut().push(directory.to_path_buf());
                Ok(())
            },
            |path| {
                absent.borrow_mut().push(path.to_path_buf());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(result, selected);
        assert_eq!(*observed.borrow(), dirs[..4]);
        assert_eq!(
            *absent.borrow(),
            dirs[..3]
                .iter()
                .map(|dir| dir.join("mt.exe"))
                .collect::<Vec<_>>()
        );
        let earlier = dirs[1].join("mt.exe");
        std::fs::write(&earlier, b"rustc-prefix merger").unwrap();
        assert_eq!(
            select_windows_manifest_tool(&dirs[1..], &dirs[..1], |_| Ok(()), |_| Ok(())).unwrap(),
            earlier
        );
        std::fs::write(dirs[0].join("mt.exe"), b"shadow").unwrap();
        assert!(
            select_windows_manifest_tool(&dirs[1..], &dirs[..1], |_| Ok(()), |_| Ok(())).is_err()
        );
    }

    #[test]
    fn manifest_tool_selection_refuses_nonfiles_missing_tools_and_observation_errors() {
        let root = tempfile::tempdir().unwrap();
        let missing = root.path().join("missing");
        let early = root.path().join("early");
        let late = root.path().join("late");
        std::fs::create_dir(&early).unwrap();
        std::fs::create_dir(&late).unwrap();
        assert!(
            select_windows_manifest_tool(
                &[missing.clone(), early.clone()],
                &[],
                |_| Ok(()),
                |_| Ok(())
            )
            .is_err()
        );
        std::fs::write(late.join("mt.exe"), b"late").unwrap();
        assert!(
            select_windows_manifest_tool(
                &[early.clone(), late.clone()],
                &[],
                |_| Ok(()),
                |_| bail!("cannot retain absence evidence"),
            )
            .is_err()
        );
        assert!(
            select_windows_manifest_tool(
                std::slice::from_ref(&late),
                &[],
                |_| bail!("unreadable directory"),
                |_| Ok(())
            )
            .is_err()
        );
        std::fs::create_dir(early.join("mt.exe")).unwrap();
        assert!(
            select_windows_manifest_tool(
                &[early.clone(), late.clone()],
                &[],
                |_| Ok(()),
                |_| Ok(())
            )
            .is_err()
        );
        assert!(
            select_windows_manifest_tool(
                std::slice::from_ref(&late),
                &[early],
                |_| Ok(()),
                |_| Ok(())
            )
            .is_err()
        );
        std::fs::write(&missing, b"not a directory").unwrap();
        assert!(
            select_windows_manifest_tool(
                &[missing, late],
                &[],
                |directory| {
                    if std::fs::metadata(directory)?.is_dir() {
                        Ok(())
                    } else {
                        bail!("not a directory")
                    }
                },
                |_| Ok(())
            )
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn manifest_tool_symlinks_do_not_fall_through() {
        let root = tempfile::tempdir().unwrap();
        let early = root.path().join("early");
        let late = root.path().join("late");
        std::fs::create_dir(&early).unwrap();
        std::fs::create_dir(&late).unwrap();
        std::os::unix::fs::symlink("mt.exe", early.join("mt.exe")).unwrap();
        std::fs::write(late.join("mt.exe"), b"late").unwrap();
        assert!(
            select_windows_manifest_tool(
                &[early.clone(), late.clone()],
                &[],
                |_| Ok(()),
                |_| Ok(())
            )
            .is_err()
        );
        assert!(select_windows_manifest_tool(&[late], &[early], |_| Ok(()), |_| Ok(())).is_err());
    }

    #[test]
    fn manifest_merger_identity_keys_selected_path_and_bytes_and_refuses_wrappers() {
        let root = tempfile::tempdir().unwrap();
        let environment = windows_environment(root.path(), "x64");
        let mut base =
            probe_windows_msvc_identity_with(None, "x64", &[], &environment, |tool, _| {
                Ok(match tool {
                    WindowsTool::Link => LINK_BANNER.into(),
                    WindowsTool::Cl => compiler_banner("x64"),
                    WindowsTool::LldLink => unreachable!(),
                })
            })
            .unwrap();
        let ordinary = base.encode();
        assert!(!ordinary.contains("manifest_tool"));
        let rustc = root.path().join("rustc-tools");
        let sdk = root.path().join("sdk");
        std::fs::create_dir(&rustc).unwrap();
        std::fs::create_dir(&sdk).unwrap();
        let tool = sdk.join("mt.exe");
        std::fs::write(&tool, b"merger v1").unwrap();
        let mut environment = environment;
        environment.rustc_tool_dirs = vec![rustc.clone()];
        environment.path = vec![sdk.clone()];
        assert!(
            key_windows_manifest_tool(
                &mut base.clone(),
                &root.path().join("link.exe"),
                &environment,
                &[],
                WindowsManifestProbe {
                    hash_tool: &|_| bail!("unreadable merger bytes"),
                    observe_directory: &|_| Ok(()),
                    record_absence: &|_| Ok(()),
                },
            )
            .is_err()
        );
        let key = || {
            let mut identity = base.clone();
            key_windows_manifest_tool(
                &mut identity,
                &root.path().join("link.exe"),
                &environment,
                &[],
                WindowsManifestProbe {
                    hash_tool: &hash_file,
                    observe_directory: &|_| Ok(()),
                    record_absence: &|_| Ok(()),
                },
            )?;
            Ok::<_, anyhow::Error>(identity.encode())
        };
        let first = key().unwrap();
        assert_ne!(ordinary, first);
        assert!(first.contains(&blake3::hash(b"merger v1").to_hex().to_string()));
        assert_eq!(key().unwrap(), first);
        std::fs::write(&tool, b"merger v2").unwrap();
        assert_ne!(key().unwrap(), first);
        std::fs::write(&tool, b"merger v1").unwrap();
        assert_eq!(key().unwrap(), first);
        std::fs::write(rustc.join("mt.exe"), b"merger v1").unwrap();
        assert_ne!(
            key().unwrap(),
            first,
            "the selected path is part of the key even for equal bytes"
        );
        std::fs::remove_file(rustc.join("mt.exe")).unwrap();
        std::fs::remove_file(&tool).unwrap();
        assert!(key().is_err());
        base.wrapper = Some(("wrapper digest".into(), vec![]));
        assert!(
            key_windows_manifest_tool(
                &mut base,
                &root.path().join("link.exe"),
                &environment,
                &[],
                WindowsManifestProbe {
                    hash_tool: &|_| panic!("no wrapper tool hash"),
                    observe_directory: &|_| panic!("no wrapper search"),
                    record_absence: &|_| panic!("no wrapper absence")
                }
            )
            .is_err()
        );
    }

    #[test]
    fn windows_probe_roots_client_paths_without_removing_other_variables() {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().canonicalize().unwrap();
        let invocation = InvocationEnv::from_parts(
            Vec::<(OsString, OsString)>::new(),
            Some(cwd.clone()),
            None,
            cwd.clone(),
        );
        let names = [
            "VCToolsInstallDir",
            "WindowsSdkDir",
            "UniversalCRTSdkDir",
            "VCINSTALLDIR",
            "VSINSTALLDIR",
            "ProgramFiles",
            "ProgramFiles(x86)",
        ];
        let mut environment = WindowsProbeEnvironment {
            variables: names
                .iter()
                .enumerate()
                .map(|(i, name)| (name.to_ascii_lowercase(), format!("root-{i}")))
                .collect(),
            path: vec![PathBuf::from("tools"), PathBuf::from("fallback")],
            cwd: Some(cwd.clone()),
            ..WindowsProbeEnvironment::default()
        };
        environment
            .variables
            .insert("LIB".into(), "first;second".into());
        environment
            .variables
            .insert("CLIENT_MARKER".into(), "preserved".into());
        environment.root_invocation_paths(&invocation).unwrap();
        assert_eq!(environment.var("CLIENT_MARKER"), Some("preserved"));
        assert_eq!(environment.path, [cwd.join("tools"), cwd.join("fallback")]);
        for (i, name) in names.iter().enumerate() {
            assert_eq!(
                environment.var(name),
                cwd.join(format!("root-{i}")).to_str()
            );
        }
        assert_eq!(
            environment.var("LIB"),
            Some(
                format!(
                    "{};{}",
                    cwd.join("first").display(),
                    cwd.join("second").display()
                )
                .as_str()
            )
        );
        let rooted = environment.variables.clone();
        environment.root_invocation_paths(&invocation).unwrap();
        assert_eq!(environment.variables, rooted);
    }

    #[test]
    fn windows_discovery_refuses_implicit_compiler_inputs_only_when_it_must_run_cl() {
        for input in ["CL", "_CL_"] {
            for marker_value in ["C:\\Visual Studio\\VC", ""] {
                let environment = WindowsProbeEnvironment {
                    variables: BTreeMap::from([
                        ("VCINSTALLDIR".into(), marker_value.into()),
                        (input.into(), "FILE1.C /O2".into()),
                    ]),
                    ..WindowsProbeEnvironment::default()
                };
                assert!(
                    environment.validate_discovery_probe().is_err(),
                    "{input} can be executed by find-msvc-tools' architecture probe"
                );
            }
        }

        let known_target = WindowsProbeEnvironment {
            variables: BTreeMap::from([
                (
                    "VSTEL_MSBuildProjectFullPath".into(),
                    "project.vcxproj".into(),
                ),
                ("VSCMD_ARG_TGT_ARCH".into(), "x64".into()),
                ("CL".into(), "FILE1.C /O2".into()),
            ]),
            ..WindowsProbeEnvironment::default()
        };
        assert!(known_target.validate_discovery_probe().is_ok());

        let registry_discovery = WindowsProbeEnvironment {
            variables: BTreeMap::from([("CL".into(), "FILE1.C /O2".into())]),
            ..WindowsProbeEnvironment::default()
        };
        assert!(registry_discovery.validate_discovery_probe().is_ok());
    }

    #[test]
    fn windows_current_environment_captures_process_state() {
        let _lock = process_state_test_lock();
        let current = WindowsProbeEnvironment::current().unwrap();
        assert_eq!(current.cwd, std::env::current_dir().ok());
        assert_eq!(
            current.path,
            std::env::var_os("PATH")
                .map(|value| std::env::split_paths(&value).collect::<Vec<_>>())
                .unwrap_or_default()
        );
    }

    #[cfg(unix)]
    #[test]
    fn windows_environment_collection_rejects_non_unicode_without_panicking() {
        use std::os::unix::ffi::OsStringExt;

        let invalid = OsString::from_vec(vec![0xff]);
        let name_error =
            collect_unicode_environment([(invalid.clone(), OsString::from("ordinary value"))])
                .unwrap_err();
        assert!(name_error.to_string().contains("variable name"));

        let value_error =
            collect_unicode_environment([(OsString::from("KACHE_TEST_RAW"), invalid)]).unwrap_err();
        assert!(value_error.to_string().contains("non-Unicode value"));
    }

    #[cfg(unix)]
    #[test]
    fn windows_production_probe_uses_current_environment() {
        let _lock = process_state_test_lock();
        const CHILD: &str = "KACHE_TEST_WINDOWS_PRODUCTION_PROBE_CHILD";
        const RUST_LLD_TOOLS: &str = "KACHE_TEST_WINDOWS_PRODUCTION_PROBE_RUST_LLD_TOOLS";
        const RUST_LLD_BANNER: &str =
            "LLD 22.1.8 (https://github.com/rust-lang/llvm-project.git 52ed14fcd56a)";
        if std::env::var_os(CHILD).is_some() {
            let identity = probe_windows_msvc_identity_with_library_dirs(
                None,
                "x64",
                &[],
                &[],
                &[],
                &[],
                hash_file,
            )
            .expect("production Windows probe should resolve the isolated fixture");
            assert_eq!(identity.linker, LINK_BANNER);
            assert_eq!(identity.compiler, compiler_banner("x64"));
            assert_eq!(identity.toolset, "14.44.35207");
            assert_eq!(identity.sdk, "10.0.26100.0");
            assert_eq!(identity.ucrt, "10.0.26100.0");
            assert_eq!(identity.architecture, "x64");
            assert!(identity.libraries.contains_key("libcmt.lib"));
            assert!(identity.libraries.contains_key("vcruntime.lib"));
            assert!(identity.libraries.contains_key("ucrt.lib"));

            // rustc's LLD is found in rustc's tool directory and asked for
            // its lld-link banner with the flavor rustc gives it.
            let tools = PathBuf::from(std::env::var_os(RUST_LLD_TOOLS).unwrap());
            let rust_lld = |tool_dirs: &[PathBuf]| {
                probe_windows_msvc_identity_with_library_dirs(
                    Some(Path::new("rust-lld.exe")),
                    "x64",
                    tool_dirs,
                    &[],
                    &[],
                    &[],
                    hash_file,
                )
            };
            assert!(rust_lld(&[]).is_err(), "rust-lld is not on PATH");
            let identity = rust_lld(&[tools]).expect("rust-lld in rustc's tool directory");
            assert_eq!(identity.linker, RUST_LLD_BANNER);
            return;
        }

        let directory = tempfile::tempdir().unwrap();
        let script = format!(
            "#!/bin/sh\n\
             if [ \"${{CL+x}}\" = x ] || [ \"${{_CL_+x}}\" = x ] || \\
                [ \"${{LINK+x}}\" = x ] || [ \"${{_LINK_+x}}\" = x ]; then\n\
               echo poisoned-environment\n\
               exit 0\n\
             fi\n\
             case \"$1\" in\n\
               '/?') echo '{LINK_BANNER}' ;;\n\
               '/Bv') echo '{}' ;;\n\
               *) echo unexpected-argument ;;\n\
             esac\n",
            compiler_banner("x64")
        );
        for name in ["link.exe", "cl.exe"] {
            let path = directory.path().join(name);
            kache_fs::testutil::write_executable(&path, &script);
        }
        for (name, contents) in [
            ("libcmt.lib", b"crt".as_slice()),
            ("vcruntime.lib", b"vcruntime".as_slice()),
            ("ucrt.lib", b"ucrt".as_slice()),
        ] {
            std::fs::write(directory.path().join(name), contents).unwrap();
        }
        // Outside PATH, like the sysroot's tool directory.
        let tools = tempfile::tempdir().unwrap();
        kache_fs::testutil::write_executable(
            &tools.path().join("rust-lld.exe"),
            format!(
                "#!/bin/sh\n\
                 if [ \"$*\" = '-flavor link --version' ]; then\n\
                   echo '{RUST_LLD_BANNER}'\n\
                 else\n\
                   echo 'lld is a generic driver.'\n\
                 fi\n"
            ),
        );

        let output = Command::new(std::env::current_exe().unwrap())
            .arg("windows_production_probe_uses_current_environment")
            .arg("--nocapture")
            .env(CHILD, "1")
            .env(RUST_LLD_TOOLS, tools.path())
            .env("PATH", directory.path())
            .env("LIB", directory.path())
            .env("Platform", "x64")
            .env("VSCMD_ARG_TGT_ARCH", "x64")
            .env("VSCMD_ARG_HOST_ARCH", "x64")
            .env("VCToolsVersion", "14.44.35207")
            .env("WindowsSDKVersion", "10.0.26100.0")
            .env("UCRTVersion", "10.0.26100.0")
            .env("CL", "FILE1.C /O2")
            .env("_CL_", "FILE2.C")
            .env_remove("LINK")
            .env_remove("_LINK_")
            .invocation_output()
            .unwrap();
        assert!(
            output.status.success(),
            "child probe failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_installed_msvc_banner_reuses_the_native_file_identity() {
        let _lock = process_state_test_lock();
        let directory = tempfile::tempdir().unwrap();
        let mut env = InvocationEnv::capture();
        env.set("KACHE_CACHE_DIR", directory.path().join("cache"));
        let architecture = windows_msvc_architecture(std::env::consts::ARCH).unwrap();
        let mut environment = WindowsProbeEnvironment::from_invocation(&env).unwrap();
        environment.root_invocation_paths(&env).unwrap();
        environment
            .augment_from_installed_msvc(architecture, &env, &hash_file)
            .unwrap();
        let compiler = environment
            .compiler
            .clone()
            .or_else(|| path_lookup(&environment, "cl.exe"))
            .expect("installed MSVC compiler");
        let db = directory.path().join("index.db");
        let memo = directory.path().join("banners");
        let run = |hasher: &crate::cache_key::FileHasher<'_>, package: &str| {
            let cwd = directory.path().join(package);
            std::fs::create_dir(&cwd).unwrap();
            let env = InvocationEnv::from_parts(
                env.vars_os(),
                Some(cwd),
                None,
                env.temp_dir().to_path_buf(),
            );
            run_windows_tool_in_for(
                Some(&memo),
                WindowsTool::Cl,
                &compiler,
                environment.command_environment(WindowsTool::Cl, &compiler),
                &env,
                &|path| hasher.hash(path),
            )
            .unwrap()
        };
        let cold = crate::cache_key::FileHasher::persistent(&db);
        let banner = run(&cold, "first");
        assert!(cold.stats().bytes_hashed > 0);
        cold.flush_memo_as_if_settled();
        let warm = crate::cache_key::FileHasher::persistent(&db);
        assert_eq!(run(&warm, "second"), banner);
        assert_eq!(warm.stats().bytes_hashed, 0);
        assert_eq!(warm.stats().cache_hits, 1);
        assert_eq!(
            std::fs::read_dir(&memo).unwrap().count(),
            1,
            "both packages use one banner"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_installed_msvc_probe_resolves_without_vsdevcmd() {
        let _lock = process_state_test_lock();
        let architecture = windows_msvc_architecture(std::env::consts::ARCH)
            .expect("host architecture must be supported by the MSVC probe");
        let identity = probe_windows_msvc_identity_with_library_dirs(
            None,
            architecture,
            &[],
            &[],
            &[],
            &[],
            hash_file,
        )
        .expect("hosted Windows must expose an installed MSVC toolchain");
        assert!(!identity.linker.is_empty());
        assert!(!identity.compiler.is_empty());
        assert!(!identity.toolset.is_empty());
        assert!(!identity.sdk.is_empty());
        assert!(!identity.ucrt.is_empty());
        assert_eq!(identity.architecture, architecture);
        for family in [
            &["libcmt.lib", "libcmtd.lib", "msvcrt.lib", "msvcrtd.lib"][..],
            &[
                "vcruntime.lib",
                "vcruntimed.lib",
                "libvcruntime.lib",
                "libvcruntimed.lib",
            ][..],
            &["ucrt.lib", "ucrtd.lib", "libucrt.lib", "libucrtd.lib"][..],
        ] {
            assert!(
                family
                    .iter()
                    .any(|name| identity.libraries.contains_key(*name)),
                "missing runtime family {family:?}: {:?}",
                identity.libraries.keys().collect::<Vec<_>>()
            );
        }
    }

    /// The toolchain running these tests ships `rust-lld` in its tool
    /// directory. `-C linker=rust-lld.exe` resolves there, as for rustc,
    /// and the identity carries that binary's lld-link banner, which is
    /// memoised.
    #[cfg(windows)]
    #[test]
    fn windows_installed_msvc_probe_finds_the_toolchains_rust_lld() {
        let _lock = process_state_test_lock();
        let rustc = |arguments: &[&str]| {
            let output = Command::new("rustc")
                .args(arguments)
                .invocation_output()
                .unwrap();
            assert!(output.status.success(), "rustc {arguments:?}");
            String::from_utf8(output.stdout).unwrap()
        };
        let sysroot = PathBuf::from(rustc(&["--print", "sysroot"]).trim());
        let version = rustc(&["-vV"]);
        let host = version
            .lines()
            .find_map(|line| line.strip_prefix("host: "))
            .unwrap();
        let tools = rustc_tool_dir(&sysroot, host);
        let directory = tempfile::tempdir().unwrap();
        let memo = directory.path().join("banners");
        let banner = run_windows_tool_in(
            Some(&memo),
            WindowsTool::LldLink,
            &tools.join("rust-lld.exe"),
            &[],
        )
        .unwrap();
        assert!(banner.starts_with("LLD "), "{banner}");
        assert_eq!(std::fs::read_dir(&memo).unwrap().count(), 1);

        let identity = probe_windows_msvc_identity_with_library_dirs(
            Some(Path::new("rust-lld.exe")),
            windows_msvc_architecture(host).unwrap(),
            &[tools],
            &[],
            &[],
            &[],
            hash_file,
        )
        .expect("rust-lld in the toolchain's tool directory");
        assert_eq!(identity.linker, banner);
    }

    /// The placement memo answers from disk while the searched directories
    /// are unchanged, and forgets itself when one of them gains or loses a
    /// file or a placed file disappears.
    #[cfg(unix)]
    #[test]
    fn crt_placement_memo_follows_the_searched_directories() {
        let _lock = process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let lib = dir.path().join("lib");
        std::fs::create_dir(&lib).unwrap();
        for (name, bytes) in [("crt1.o", "start"), ("libc.so", "libc"), ("crti.o", "i")] {
            std::fs::write(lib.join(name), bytes).unwrap();
        }
        let late = dir.path().join("late");
        let driver = dir.path().join("cc");
        kache_fs::testutil::write_executable(
            &driver,
            format!(
                "#!/bin/sh\ncase \"$1\" in\n  -print-search-dirs) echo \"libraries: ={lib}:{late}\" ;;\n  -print-file-name=*) n=\"${{1#-print-file-name=}}\"; if [ -f \"{lib}/$n\" ]; then echo \"{lib}/$n\"; else echo \"$n\"; fi ;;\nesac\n",
                lib = lib.display(),
                late = late.display()
            ),
        );
        let memo_dir = dir.path().join("probes");
        for name in CRT_SEARCH_ENV {
            // SAFETY: the process-state lock serialises environment edits.
            unsafe { std::env::remove_var(name) };
        }

        let direct = probe_linux_crt_objects(&driver, hash_file).unwrap();
        let memoized = probe_linux_crt_objects_memoized(&memo_dir, &driver, hash_file).unwrap();
        assert_eq!(memoized, direct);
        assert_eq!(
            memoized.keys().collect::<Vec<_>>(),
            ["crt1.o", "crti.o", "libc.so"]
        );
        let placed = crt_placement_memo(&memo_dir, &driver).expect("memo written and valid");
        assert_eq!(placed["crt1.o"], lib.join("crt1.o"));

        // A file appearing in a searched directory changes what the driver
        // would place; the memo must step aside.
        std::fs::write(lib.join("crtn.o"), "n").unwrap();
        assert!(crt_placement_memo(&memo_dir, &driver).is_none());
        let refreshed = probe_linux_crt_objects_memoized(&memo_dir, &driver, hash_file).unwrap();
        assert!(refreshed.contains_key("crtn.o"));
        assert!(crt_placement_memo(&memo_dir, &driver).is_some());

        // So must a searched directory that did not exist before.
        std::fs::create_dir(&late).unwrap();
        assert!(crt_placement_memo(&memo_dir, &driver).is_none());
        let _ = probe_linux_crt_objects_memoized(&memo_dir, &driver, hash_file).unwrap();

        // A placed file that is gone is a miss, and then a failed probe: the
        // essentials must resolve.
        std::fs::remove_file(lib.join("libc.so")).unwrap();
        assert!(crt_placement_memo(&memo_dir, &driver).is_none());
        assert!(probe_linux_crt_objects_memoized(&memo_dir, &driver, hash_file).is_err());

        // The search variables are part of the identity.
        std::fs::write(lib.join("libc.so"), "libc").unwrap();
        let _ = probe_linux_crt_objects_memoized(&memo_dir, &driver, hash_file).unwrap();
        assert!(crt_placement_memo(&memo_dir, &driver).is_some());
        unsafe { std::env::set_var("LIBRARY_PATH", "/opt/other") };
        assert!(crt_placement_memo(&memo_dir, &driver).is_none());
        unsafe { std::env::remove_var("LIBRARY_PATH") };
    }

    #[test]
    fn a_link_is_only_identified_once_its_essentials_resolve() {
        let directory = tempfile::tempdir().unwrap();
        let probes = FileProbes {
            startup: &["Scrt1.o", "crt1.o"],
            libc: &["libc.so.6", "libc.a"],
            rest: &["crti.o"],
        };

        let resolved = probe_files(probes, |name| {
            matches!(name, "crt1.o" | "libc.a").then(|| placed(directory.path(), name))
        })
        .unwrap();
        assert_eq!(
            resolved.keys().collect::<Vec<_>>(),
            ["crt1.o", "libc.a"],
            "only what resolved belongs in the key"
        );

        assert!(
            probe_files(probes, |name| {
                (name == "crt1.o").then(|| placed(directory.path(), name))
            })
            .is_err(),
            "no libc should refuse"
        );
        assert!(
            probe_files(probes, |name| {
                (name == "libc.a").then(|| placed(directory.path(), name))
            })
            .is_err(),
            "no startup object should refuse"
        );
        assert!(
            probe_files(probes, |_| None).is_err(),
            "nothing should refuse"
        );

        let glibc = probe_files(probes, |name| {
            matches!(name, "crt1.o" | "libc.so.6").then(|| placed(directory.path(), name))
        })
        .unwrap();
        assert_ne!(glibc, resolved);
    }

    #[test]
    fn crt_hash_cache_preserves_resolution_and_detects_changed_objects() {
        use crate::cache_key::FileHasher;

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let probes = FileProbes {
            startup: &["startup"],
            libc: &["libc"],
            rest: &["optional"],
        };
        for name in ["startup", "libc"] {
            std::fs::write(root.join(name), vec![1u8; 131072]).unwrap();
        }
        let index = root.join("index.db");
        let run = || {
            let hasher = FileHasher::persistent(&index);
            let result = probe_files_with_hash(
                probes,
                |name| {
                    let path = root.join(name);
                    path.is_file().then_some(path)
                },
                |path| hasher.hash(path),
            );
            // The objects were written moments ago; persist their rows as a
            // later build would, once they have sat longer than the settle
            // window.
            hasher.flush_memo_as_if_settled();
            (result, hasher.stats())
        };
        let (first, cold) = run();
        let first = first.unwrap();
        assert_eq!(cold.bytes_hashed, 262144);
        let (second, warm) = run();
        assert_eq!(second.unwrap(), first);
        assert_eq!(warm.cache_hits, 2);
        assert_eq!(warm.bytes_hashed, 0);

        // A newly resolvable optional object must enter the identity even
        // though every existing object still has a cached content hash.
        std::fs::write(root.join("optional"), b"new CRT object").unwrap();
        let with_optional = run().0.unwrap();
        assert!(with_optional.contains_key("optional"));
        assert_ne!(with_optional, first);

        std::fs::write(root.join("libc"), vec![2u8; 131073]).unwrap();
        let changed = run().0.unwrap();
        assert_ne!(changed["libc"], first["libc"]);
        assert_eq!(changed["libc"], hash_file(&root.join("libc")).unwrap());
        std::fs::remove_file(root.join("startup")).unwrap();
        assert!(
            run().0.is_err(),
            "cached hashes cannot replace missing startup objects"
        );
    }

    #[test]
    fn crt_hash_failures_are_not_omitted_from_the_identity() {
        let probes = FileProbes {
            startup: &["startup"],
            libc: &[],
            rest: &[],
        };
        let result = probe_files_with_hash(
            probes,
            |_| Some(PathBuf::from("selected-object")),
            |_| anyhow::bail!("unreadable object"),
        );
        assert!(result.is_err());
    }

    #[test]
    fn a_platform_that_places_nothing_is_still_identified() {
        let probes = FileProbes {
            startup: &[],
            libc: &[],
            rest: &[],
        };
        assert!(probe_files(probes, |_| None).unwrap().is_empty());
    }

    #[test]
    fn encode_crt_objects_is_sorted_and_stable() {
        let mut objects = BTreeMap::new();
        objects.insert("libc.so.6".into(), "bbb".into());
        objects.insert("crt1.o".into(), "aaa".into());
        assert_eq!(encode_crt_objects(&objects), "crt1.o=aaa\nlibc.so.6=bbb");
    }

    #[test]
    fn linux_probes_require_startup_and_libc() {
        assert!(!LINUX_PROBES.startup.is_empty());
        assert!(!LINUX_PROBES.libc.is_empty());
        if cfg!(target_os = "linux") {
            assert_eq!(LINUX_PROBES.startup, ["Scrt1.o", "crt1.o", "rcrt1.o"]);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_probe_describes_this_host() {
        let _lock = process_state_test_lock();
        let Ok(driver) = which_cc() else {
            return;
        };
        let Ok(objects) = probe_linux_crt_objects(&driver, hash_file) else {
            return;
        };
        assert!(
            LINUX_PROBES
                .startup
                .iter()
                .any(|name| objects.contains_key(*name)),
            "resolved CRT must pin a startup object: {objects:?}"
        );
        assert!(
            LINUX_PROBES
                .libc
                .iter()
                .any(|name| objects.contains_key(*name)),
            "resolved CRT must pin a libc: {objects:?}"
        );
        assert!(objects.values().all(|d| d.len() == 64));
    }

    #[cfg(target_os = "linux")]
    fn which_cc() -> Result<PathBuf> {
        let path_var = std::env::var_os("PATH").context("PATH unset")?;
        std::env::split_paths(&path_var)
            .map(|dir| dir.join("cc"))
            .find(|p| p.is_file())
            .context("cc not on PATH")
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn the_sdk_identity_follows_sdkroot() {
        let _lock = process_state_test_lock();
        let Ok(Some(_)) = sdk_identity_for(None) else {
            return;
        };
        let overridden = sdk_identity_for(Some("/nonexistent.sdk".into()));
        assert!(
            overridden.is_err(),
            "an unusable SDKROOT must not report the default SDK: {overridden:?}"
        );
    }

    const SYSTEM_VERSION_PLIST: &str = "\
<?xml version=\"1.0\" encoding=\"UTF-8\"?>
<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \
\"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">
<plist version=\"1.0\">
<dict>
	<key>ProductBuildVersion</key>
	<string>23E208</string>
	<key>ProductVersion</key>
	<string>14.4</string>
</dict>
</plist>
";

    fn write_system_version_plist(root: &Path, body: &str) {
        let plist_dir = root.join("System/Library/CoreServices");
        std::fs::create_dir_all(&plist_dir).unwrap();
        std::fs::write(plist_dir.join("SystemVersion.plist"), body).unwrap();
    }

    fn sdk_invocation(root: &Path) -> InvocationEnv {
        InvocationEnv::from_parts(
            std::iter::empty::<(OsString, OsString)>(),
            Some(root.to_path_buf()),
            None,
            root.to_path_buf(),
        )
    }

    #[test]
    fn sdk_metadata_success_needs_no_filesystem_fallback() {
        let directory = tempfile::tempdir().unwrap();
        let env = sdk_invocation(directory.path());
        let identity = sdk_identity_with_queries(None, &env, |arguments| {
            assert_eq!(&arguments[..2], &["--sdk", "macosx"]);
            match arguments[2] {
                "--show-sdk-version" => Ok("14.4".into()),
                "--show-sdk-build-version" => Ok("23E208".into()),
                _ => panic!("successful metadata probe must not locate a fallback"),
            }
        })
        .unwrap();
        assert_eq!(identity, "14.4 (23E208)");
    }

    #[test]
    fn absolute_sdk_root_reads_current_metadata_without_querying_xcrun() {
        let directory = tempfile::tempdir().unwrap();
        let env = sdk_invocation(directory.path());
        let selected = directory.path().join("selected.sdk");
        let root = selected.to_str().unwrap();
        for version in ["14.4", "15.0"] {
            write_system_version_plist(&selected, &SYSTEM_VERSION_PLIST.replace("14.4", version));
            let identity = sdk_identity_with_queries(Some(root), &env, |_| {
                panic!("an identified absolute SDK root needs no xcrun query")
            })
            .unwrap();
            assert_eq!(identity, format!("{version} (23E208)"));
        }
    }

    #[test]
    fn absolute_sdk_root_without_metadata_still_queries_xcrun() {
        let directory = tempfile::tempdir().unwrap();
        let env = sdk_invocation(directory.path());
        let root = directory.path().to_str().unwrap();
        let identity = sdk_identity_with_queries(Some(root), &env, |arguments| {
            assert_eq!(&arguments[..2], &["--sdk", root]);
            match arguments[2] {
                "--show-sdk-version" => Ok("14.4".into()),
                "--show-sdk-build-version" => Ok("23E208".into()),
                _ => panic!("successful metadata probe needs no fallback"),
            }
        })
        .unwrap();
        assert_eq!(identity, "14.4 (23E208)");
    }

    #[test]
    fn sdk_fallback_locates_the_selected_default_or_named_sdk() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let selected = root.join("selected.sdk");
        write_system_version_plist(&selected, SYSTEM_VERSION_PLIST);
        write_system_version_plist(
            &root.join("macosx"),
            &SYSTEM_VERSION_PLIST.replace("14.4", "99.0"),
        );
        let env = sdk_invocation(root);
        for (given, expected, fail_version) in [
            (None, "macosx", true),
            (Some("macosx14.4"), "macosx14.4", false),
        ] {
            let identity = sdk_identity_with_queries(given, &env, |arguments| {
                assert_eq!(&arguments[..2], &["--sdk", expected]);
                match arguments[2] {
                    "--show-sdk-version" if !fail_version => Ok("14.4".into()),
                    "--show-sdk-path" => Ok("selected.sdk".into()),
                    _ => bail!("metadata unavailable"),
                }
            })
            .unwrap();
            assert_eq!(identity, "14.4 (23E208)");
        }
    }

    #[test]
    fn sdk_fallback_keeps_explicit_filesystem_roots() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let selected = root.join("selected.sdk");
        write_system_version_plist(&selected, SYSTEM_VERSION_PLIST);
        std::fs::create_dir(root.join("invalid.sdk")).unwrap();
        let env = sdk_invocation(root);
        for given in ["selected.sdk", "invalid.sdk"] {
            let result = sdk_identity_with_queries(Some(given), &env, |arguments| {
                assert_eq!(arguments, &["--sdk", given, "--show-sdk-version"]);
                bail!("metadata unavailable")
            });
            if given == "selected.sdk" {
                assert_eq!(result.unwrap(), "14.4 (23E208)");
            } else {
                assert!(
                    result.is_err(),
                    "an invalid explicit root must not use the default SDK"
                );
            }
        }
    }

    #[test]
    fn sdk_location_failures_preserve_metadata_errors_and_reject_non_sdks() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let env = sdk_invocation(root);
        let error = sdk_identity_with_queries(None, &env, |arguments| {
            if arguments[2] == "--show-sdk-path" {
                bail!("SDK path unavailable");
            }
            bail!("metadata unavailable")
        })
        .unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains("metadata unavailable"));
        assert!(message.contains("SDK path unavailable"));
        std::fs::create_dir(root.join("invalid.sdk")).unwrap();
        for given in ["invalid.sdk", "missing.sdk"] {
            assert!(
                sdk_identity_with_queries(None, &env, |arguments| {
                    if arguments[2] == "--show-sdk-path" {
                        return Ok(given.into());
                    }
                    bail!("metadata unavailable")
                })
                .is_err()
            );
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn default_sdk_identity_survives_failed_xcrun_metadata_queries() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let selected = root.join("selected.sdk");
        write_system_version_plist(&selected, SYSTEM_VERSION_PLIST);
        let tools = root.join("tools");
        std::fs::create_dir(&tools).unwrap();
        kache_fs::testutil::write_executable(
            &tools.join("xcrun"),
            "#!/bin/sh\ncase \"$3\" in\n--show-sdk-path) printf '%s\\n' \"$SELECTED_SDK\" ;;\n*) echo 'metadata query unavailable' >&2; exit 29 ;;\nesac\n",
        );
        let env = InvocationEnv::from_parts(
            [
                ("PATH", tools.into_os_string()),
                ("SELECTED_SDK", selected.into_os_string()),
            ],
            Some(root.clone()),
            None,
            root,
        );
        assert_eq!(
            sdk_identity_for_invocation(None, &env).unwrap(),
            Some("14.4 (23E208)".to_owned()),
        );
    }

    #[test]
    fn plist_string_reads_xml_string_values_and_rejects_empty() {
        assert_eq!(
            plist_string(SYSTEM_VERSION_PLIST, "ProductVersion").as_deref(),
            Some("14.4")
        );
        assert_eq!(
            plist_string(SYSTEM_VERSION_PLIST, "ProductBuildVersion").as_deref(),
            Some("23E208")
        );
        assert_eq!(plist_string(SYSTEM_VERSION_PLIST, "ProductName"), None);
        assert_eq!(
            plist_string(
                "<key>ProductVersion</key>\n<string>   </string>",
                "ProductVersion"
            ),
            None
        );
    }

    #[test]
    fn identity_from_sdk_root_reads_system_version_plist() {
        let dir = tempfile::tempdir().unwrap();
        write_system_version_plist(dir.path(), SYSTEM_VERSION_PLIST);
        assert_eq!(identity_from_sdk_root(dir.path()).unwrap(), "14.4 (23E208)");

        let empty = tempfile::tempdir().unwrap();
        assert!(identity_from_sdk_root(empty.path()).is_err());

        let missing_version = tempfile::tempdir().unwrap();
        write_system_version_plist(
            missing_version.path(),
            "<key>ProductBuildVersion</key><string>23E208</string>",
        );
        assert!(identity_from_sdk_root(missing_version.path()).is_err());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn sdk_fallback_resolves_relative_roots_in_each_clients_directory() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        for (client, version) in [("first", "14.4"), ("second", "15.0")] {
            let cwd = root.join(client);
            let sdk = cwd.join("selected.sdk");
            let plist = SYSTEM_VERSION_PLIST.replace("14.4", version);
            write_system_version_plist(&sdk, &plist);
            let env = InvocationEnv::from_parts(
                [("PATH", cwd.join("no-tools").into_os_string())],
                Some(cwd.clone()),
                None,
                cwd,
            );
            assert_eq!(
                sdk_identity_for_invocation(Some("selected.sdk".into()), &env).unwrap(),
                Some(format!("{version} (23E208)")),
            );
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn sdk_identity_reads_a_filesystem_sdkroot_when_xcrun_rejects_the_path() {
        let dir = tempfile::tempdir().unwrap();
        write_system_version_plist(dir.path(), SYSTEM_VERSION_PLIST);

        let identity = sdk_identity_for(Some(dir.path().display().to_string()))
            .unwrap()
            .expect("a real SDK directory must be identifiable without xcrun --sdk <path>");
        assert_eq!(identity, "14.4 (23E208)");

        let empty = tempfile::tempdir().unwrap();
        assert!(
            sdk_identity_for(Some(empty.path().display().to_string())).is_err(),
            "a directory that is not an SDK must not report the default SDK"
        );
    }

    #[cfg(not(target_os = "macos"))]
    #[test]
    fn sdk_identity_is_none_off_macos() {
        assert_eq!(sdk_identity_for(None).unwrap(), None);
        assert_eq!(
            sdk_identity_for(Some(
                "/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk".into()
            ))
            .unwrap(),
            None
        );
    }

    #[test]
    fn windows_target_and_architecture_are_strictly_classified() {
        assert!(is_windows_msvc_target("x86_64-pc-windows-msvc"));
        assert!(is_windows_msvc_target("aarch64-pc-windows-msvc"));
        assert!(!is_windows_msvc_target("x86_64-pc-windows-gnu"));
        assert!(!is_windows_msvc_target("x86_64-unknown-linux-gnu"));
        assert_eq!(
            windows_msvc_architecture("x86_64-pc-windows-msvc"),
            Some("x64")
        );
        assert_eq!(
            windows_msvc_architecture("aarch64-pc-windows-msvc"),
            Some("arm64")
        );
        assert_eq!(
            windows_msvc_architecture("i686-pc-windows-msvc"),
            Some("x86")
        );
        assert_eq!(windows_msvc_architecture("riscv64-pc-windows-msvc"), None);
    }

    #[test]
    fn windows_target_architecture_aliases_and_components_are_exact() {
        for (target, expected) in [
            ("AMD64-pc-windows-msvc", Some("x64")),
            ("i586-pc-windows-msvc", Some("x86")),
            ("i386-pc-windows-msvc", Some("x86")),
            ("x86-pc-windows-msvc", Some("x86")),
            ("ARM64-pc-windows-msvc", Some("arm64")),
            ("thumbv7a-pc-windows-msvc", Some("arm")),
            ("arm-pc-windows-msvc", Some("arm")),
            ("", None),
        ] {
            assert_eq!(windows_msvc_architecture(target), expected, "{target}");
        }
        assert!(is_windows_msvc_target("X86_64-PC-WINDOWS-MSVC"));
        assert!(!is_windows_msvc_target("x86_64-pc-notwindows-msvc"));
        assert!(!is_windows_msvc_target("x86_64-pc-windows-notmsvc"));
        for (alias, expected) in [
            (" AMD64 ", Some("x64")),
            ("win32", Some("x86")),
            ("AARCH64", Some("arm64")),
            ("ARM", Some("arm")),
            ("thumbv7a", None),
        ] {
            assert_eq!(architecture_alias(alias), expected, "{alias}");
        }
    }

    #[test]
    fn windows_path_lookup_accepts_case_and_optional_exe_suffix() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("LLD-LINK"), b"lld").unwrap();
        std::fs::write(directory.path().join("CL"), b"cl").unwrap();
        std::fs::create_dir(directory.path().join("LINK.EXE")).unwrap();
        let environment = WindowsProbeEnvironment {
            path: vec![directory.path().to_path_buf()],
            ..WindowsProbeEnvironment::default()
        };

        assert_eq!(
            path_lookup(&environment, "lld-link.exe")
                .unwrap()
                .file_name()
                .unwrap(),
            "LLD-LINK"
        );
        assert_eq!(
            path_lookup(&environment, "cl.exe")
                .unwrap()
                .file_name()
                .unwrap(),
            "CL"
        );
        assert_eq!(path_lookup(&environment, "link.exe"), None);
        assert_eq!(
            windows_tool_from_name(Path::new("LLD-LINK")),
            Some(WindowsTool::LldLink)
        );
        assert_eq!(
            windows_tool_from_name(Path::new("Cl")),
            Some(WindowsTool::Cl)
        );
        assert_eq!(windows_tool_from_name(Path::new("lld.exe")), None);
        // rustc's own LLD is lld-link for an MSVC target; only that name
        // takes the flavor argument.
        for name in [
            "rust-lld.exe",
            "RUST-LLD",
            "C:/toolchain/lib/rustlib/x86_64-pc-windows-msvc/bin/Rust-Lld.EXE",
        ] {
            assert_eq!(
                windows_tool_from_name(Path::new(name)),
                Some(WindowsTool::LldLink),
                "{name}"
            );
            assert!(is_rust_lld(Path::new(name)), "{name}");
        }
        for name in ["lld-link.exe", "rust-lld-wrapper.exe", "rust-lld.cmd", ""] {
            assert!(!is_rust_lld(Path::new(name)), "{name}");
        }
        assert!(is_path_like(Path::new(r"tools\link.exe")));
        assert!(is_path_like(Path::new("tools/link.exe")));
        assert!(!is_path_like(Path::new("link.exe")));
    }

    #[test]
    fn windows_selected_architecture_separates_host_and_target() {
        let mut environment = WindowsProbeEnvironment::default();
        environment
            .variables
            .insert("VSCMD_ARG_TGT_ARCH".into(), "aarch64".into());
        environment
            .variables
            .insert("Platform".into(), "ARM64".into());
        environment
            .variables
            .insert("TARGET_ARCH".into(), "arm64".into());
        environment
            .variables
            .insert("VSCMD_ARG_HOST_ARCH".into(), "AMD64".into());
        assert_eq!(
            selected_architecture(&environment, "arm64").unwrap(),
            "arm64"
        );

        for variable in ["VSCMD_ARG_TGT_ARCH", "Platform", "TARGET_ARCH"] {
            let mut mismatch = environment.clone();
            mismatch.variables.insert(variable.into(), "x64".into());
            let error = selected_architecture(&mismatch, "arm64").unwrap_err();
            assert!(error.to_string().contains(variable), "{error:#}");
            assert!(error.to_string().contains("x64"), "{error:#}");
            assert!(error.to_string().contains("arm64"), "{error:#}");
        }

        environment
            .variables
            .insert("VSCMD_ARG_HOST_ARCH".into(), "mystery".into());
        assert!(
            selected_architecture(&environment, "arm64")
                .unwrap_err()
                .to_string()
                .contains("VSCMD_ARG_HOST_ARCH")
        );

        environment.variables.insert("EMPTY".into(), "  ".into());
        assert_eq!(environment.var("EMPTY"), None);
        assert_eq!(environment.var("MISSING"), None);
    }

    #[test]
    fn windows_tool_banners_require_one_complete_version_line() {
        assert_eq!(
            validate_tool_banner(
                WindowsTool::Link,
                &format!("machine-local path\n  {LINK_BANNER}  \nmore diagnostics")
            )
            .unwrap(),
            LINK_BANNER
        );
        assert_eq!(
            validate_tool_banner(WindowsTool::LldLink, LLD_LINK_BANNER).unwrap(),
            LLD_LINK_BANNER
        );
        let cl = compiler_banner("ARM64");
        assert_eq!(validate_tool_banner(WindowsTool::Cl, &cl).unwrap(), cl);
        let four_part = "Microsoft (R) C/C++ Optimizing Compiler Version 19.44.35207.1 for x64";
        assert_eq!(
            validate_tool_banner(WindowsTool::Cl, four_part).unwrap(),
            four_part
        );

        for (tool, near_miss) in [
            (
                WindowsTool::Link,
                "Microsoft Incremental Linker\nVersion 14.44.35207",
            ),
            (WindowsTool::Link, "Incremental Linker Version 14.44.35207"),
            (WindowsTool::LldLink, "LLDB version 19.1.0"),
            (WindowsTool::LldLink, "LLD COFF Linker"),
            (
                WindowsTool::Cl,
                "Microsoft C/C++ Compiler\nVersion 19.44.35207",
            ),
            (
                WindowsTool::Cl,
                "C/C++ Compiler Version 19.44.35207 for x64",
            ),
            (WindowsTool::Cl, LINK_BANNER),
            (
                WindowsTool::Cl,
                "Microsoft (R) C/C++ Optimizing Compiler Version 19.43 for x64",
            ),
        ] {
            let error = validate_tool_banner(tool, near_miss).unwrap_err();
            assert!(
                error.to_string().contains(tool.name()),
                "{tool:?}: {error:#}"
            );
        }
    }

    /// A localized Visual Studio prints `cl.exe /Bv` in its own language
    /// (kunobi-ninja/kache#1979). These are the Simplified Chinese banner
    /// and copyright line in code page 936, the bytes a Chinese console
    /// hands back. Production decodes them with `String::from_utf8_lossy`,
    /// so the ASCII parts survive (`x64`, `Microsoft (R) C/C++` and
    /// `19.43.34809`) and the rest turns into replacement characters and
    /// stray letters. The same text from a UTF-8 console survives whole. Both
    /// are the compiler an English install names, and get its identity.
    /// `/Bv` also lists the compiler passes on stdout, which production
    /// reads before stderr. A pass line names Microsoft in its path and
    /// holds a version, so only the `C/C++` check keeps it out.
    #[test]
    fn windows_cl_banner_is_recognised_in_a_localized_install() {
        const CP936_BANNER: &[u8] = b"\xd3\xc3\xd3\xda x64 \xb5\xc4 Microsoft (R) C/C++ \
            \xd3\xc5\xbb\xaf\xb1\xe0\xd2\xeb\xc6\xf7 19.43.34809 \xb0\xe6";
        const CP936_COPYRIGHT: &[u8] = b"\xb0\xe6\xc8\xa8\xcb\xf9\xd3\xd0(C) Microsoft Corporation\
            \xa1\xa3\xb1\xa3\xc1\xf4\xcb\xf9\xd3\xd0\xc8\xa8\xc0\xfb\xa1\xa3";
        const ENGLISH_BANNER: &str =
            "Microsoft (R) C/C++ Optimizing Compiler Version 19.43.34809 for x64";
        const UTF8_BANNER: &str = "用于 x64 的 Microsoft (R) C/C++ 优化编译器 19.43.34809 版";
        const UTF8_COPYRIGHT: &str = "版权所有(C) Microsoft Corporation。保留所有权利。";
        const PASS_PATH: &str = concat!(
            r" C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Tools",
            r"\MSVC\14.43.34808\bin\HostX64\x64\c1xx.dll:"
        );
        // `版本` ("version") in code page 936, then in UTF-8.
        let cp936_pass = [PASS_PATH.as_bytes(), b" \xb0\xe6\xb1\xbe 19.43.34809.0"].concat();
        let utf8_pass = format!("{PASS_PATH} 版本 19.43.34809.0");
        // `run_windows_tool_in_for` decodes stdout and stderr and joins them
        // with a newline, so the pass line comes before the banner.
        let decoded = |stdout: &[&[u8]], stderr: &[&[u8]]| {
            format!(
                "{}\n{}",
                String::from_utf8_lossy(&stdout.join(&b"\r\n"[..])),
                String::from_utf8_lossy(&stderr.join(&b"\r\n"[..]))
            )
        };

        let directory = tempfile::tempdir().unwrap();
        for output in [
            decoded(
                &[cp936_pass.as_slice(), b""],
                &[CP936_BANNER, CP936_COPYRIGHT, b""],
            ),
            decoded(
                &[utf8_pass.as_bytes(), b""],
                &[UTF8_BANNER.as_bytes(), UTF8_COPYRIGHT.as_bytes(), b""],
            ),
            ENGLISH_BANNER.to_owned(),
        ] {
            assert_eq!(
                validate_tool_banner(WindowsTool::Cl, &output).unwrap(),
                ENGLISH_BANNER
            );

            // The architecture check reads the English line.
            let probe = |architecture: &str| {
                probe_windows_msvc_identity_with(
                    None,
                    architecture,
                    &[],
                    &windows_environment(directory.path(), architecture),
                    |tool, _| {
                        Ok(match tool {
                            WindowsTool::Link => LINK_BANNER.to_owned(),
                            WindowsTool::Cl => output.clone(),
                            WindowsTool::LldLink => unreachable!(),
                        })
                    },
                )
            };
            let identity = probe("x64").unwrap();
            assert_eq!(identity.compiler, ENGLISH_BANNER);
            assert_eq!(identity.architecture, "x64");
            let error = probe("arm64").unwrap_err();
            assert!(
                error.to_string().contains("selected arm64 architecture"),
                "{error:#}"
            );
        }
    }

    #[test]
    fn windows_translated_cl_banner_keeps_the_version_and_architecture() {
        for (line, identity) in [
            (
                "用于 ARM64 的 Microsoft (R) C/C++ 优化编译器 19.44.35207.1 版",
                "Microsoft (R) C/C++ Optimizing Compiler Version 19.44.35207.1 for ARM64",
            ),
            // Nothing says what this one targets, and the caller refuses it.
            (
                "Microsoft (R) C/C++ 优化编译器 19.44.35207 版",
                "Microsoft (R) C/C++ 优化编译器 19.44.35207 版",
            ),
            (
                "Microsoft (R) 32-bit C/C++ Compiler Version 19.44.35207 for x86",
                "Microsoft (R) 32-bit C/C++ Compiler Version 19.44.35207 for x86",
            ),
        ] {
            assert_eq!(
                validate_tool_banner(WindowsTool::Cl, line).unwrap(),
                identity
            );
        }
    }

    #[test]
    fn windows_compiler_selection_ignores_cl_options_and_files() {
        let directory = tempfile::tempdir().unwrap();
        let tools = directory.path().join("VC/Tools/MSVC/14.44.35207");
        let compiler = tools.join("bin/Hostx64/arm64/cl.exe");
        std::fs::create_dir_all(compiler.parent().unwrap()).unwrap();
        std::fs::write(&compiler, b"cl").unwrap();
        let mut environment = WindowsProbeEnvironment {
            variables: BTreeMap::from([
                (
                    "VCToolsInstallDir".into(),
                    tools.to_string_lossy().into_owned(),
                ),
                ("VSCMD_ARG_HOST_ARCH".into(), "amd64".into()),
                ("CL".into(), "/O2 /EHsc".into()),
            ]),
            ..WindowsProbeEnvironment::default()
        };
        assert_eq!(selected_compiler(&environment, "arm64").unwrap(), compiler);

        std::fs::write(directory.path().join("custom-cl.exe"), b"cl").unwrap();
        environment.path = vec![directory.path().to_path_buf()];
        environment
            .variables
            .insert("CL".into(), "FILE1.C custom-cl.exe /nologo".into());
        assert_eq!(
            selected_compiler(&environment, "arm64").unwrap(),
            compiler,
            "CL contains compiler options and files, never a tool override"
        );

        let fallback = directory.path().join("cl.exe");
        std::fs::write(&fallback, b"cl").unwrap();
        environment.variables.remove("VCToolsInstallDir");
        assert_eq!(selected_compiler(&environment, "arm64").unwrap(), fallback);
    }

    #[test]
    fn windows_tool_commands_clear_ambient_msvc_option_variables() {
        let directory = tempfile::tempdir().unwrap();
        let command = windows_tool_command(
            WindowsTool::Cl,
            &directory.path().join("cl.exe"),
            &[(OsString::from("LIB"), OsString::from("C:\\sdk\\lib"))],
        );
        let environment = command
            .get_envs()
            .map(|(name, value)| (name.to_string_lossy().into_owned(), value))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            environment.get("LIB").and_then(|value| *value),
            Some("C:\\sdk\\lib".as_ref())
        );
        for name in ["CL", "_CL_", "LINK", "_LINK_"] {
            assert!(
                environment.get(name).is_none_or(|value| value.is_none()),
                "{name}"
            );
        }
        assert_eq!(
            command.get_args().collect::<Vec<_>>(),
            vec![std::ffi::OsStr::new("/Bv")]
        );

        // `rust-lld` prints its lld-link banner only once told the flavor
        // rustc gives it; a real lld-link takes no flavor.
        for (tool, path, arguments) in [
            (
                WindowsTool::LldLink,
                "C:/toolchain/lib/rustlib/x86_64-pc-windows-msvc/bin/rust-lld.exe",
                &["-flavor", "link", "--version"][..],
            ),
            (
                WindowsTool::LldLink,
                "C:/LLVM/bin/lld-link.exe",
                &["--version"],
            ),
            (WindowsTool::Link, "link.exe", &["/?"]),
        ] {
            let command = windows_tool_command(tool, &directory.path().join(path), &[]);
            assert_eq!(
                command.get_args().collect::<Vec<_>>(),
                arguments
                    .iter()
                    .map(std::ffi::OsStr::new)
                    .collect::<Vec<_>>(),
                "{path}"
            );
        }
    }

    #[test]
    fn windows_probe_applies_rustcs_link_environment_to_explicit_linkers() {
        let compiler = PathBuf::from("C:\\toolchain\\cl.exe");
        let environment = WindowsProbeEnvironment {
            compiler: Some(compiler.clone()),
            linker_command_env: vec![(OsString::from("LIB"), OsString::from("link-libs"))],
            compiler_command_env: vec![(
                OsString::from("INCLUDE"),
                OsString::from("compiler-includes"),
            )],
            ..WindowsProbeEnvironment::default()
        };
        let link_environment = environment.linker_command_env.as_slice();
        assert_eq!(
            environment.command_environment(WindowsTool::Link, Path::new("custom-link.exe")),
            link_environment
        );
        assert_eq!(
            environment.command_environment(WindowsTool::LldLink, Path::new("custom-lld-link.exe")),
            link_environment
        );
        assert_eq!(
            environment.command_environment(WindowsTool::Cl, &compiler),
            environment.compiler_command_env.as_slice()
        );
        assert!(
            environment
                .command_environment(WindowsTool::Cl, Path::new("other-cl.exe"))
                .is_empty()
        );
    }

    #[test]
    fn windows_versions_reject_malformed_conflicting_and_ambiguous_sources() {
        let mut environment = WindowsProbeEnvironment::default();
        environment
            .variables
            .insert("VERSION_A".into(), "14.44.35207\\".into());
        environment
            .variables
            .insert("VERSION_B".into(), "14.44.35207.".into());
        assert_eq!(
            version_from_environment(&environment, &["VERSION_A", "VERSION_B"], "toolset").unwrap(),
            "14.44.35207"
        );

        environment
            .variables
            .insert("VERSION_B".into(), "14.45.1".into());
        assert!(
            version_from_environment(&environment, &["VERSION_A", "VERSION_B"], "toolset")
                .unwrap_err()
                .to_string()
                .contains("disagree")
        );
        environment
            .variables
            .insert("VERSION_B".into(), "14..45".into());
        assert!(
            version_from_environment(&environment, &["VERSION_B"], "toolset")
                .unwrap_err()
                .to_string()
                .contains("malformed")
        );
        assert!(is_windows_version("10.0"));
        for malformed in ["10", "10..0", ".10", "10.x", "10.0-"] {
            assert!(!is_windows_version(malformed), "{malformed}");
        }
        assert_eq!(
            path_version(r"C:\VS\VC\Tools\MSVC\14.44.35207\", "MSVC"),
            Some("14.44.35207".into())
        );
        assert_eq!(path_version(r"C:\VS\MSVCRT\14.44", "MSVC"), None);

        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("Include/10.0.22000.0")).unwrap();
        // Rejected as versions: no digits, one component, a non-numeric one.
        for stray in ["not-a-version", "10", "1.2.beta"] {
            std::fs::create_dir_all(root.path().join("Include").join(stray)).unwrap();
        }
        let mut sdk_environment = WindowsProbeEnvironment::default();
        sdk_environment.variables.insert(
            "WindowsSdkDir".into(),
            root.path().to_string_lossy().into_owned(),
        );
        assert_eq!(
            version_from_environment_or_path(
                &sdk_environment,
                &["WindowsSDKVersion"],
                "WindowsSdkDir",
                "Include",
                "SDK",
            )
            .unwrap(),
            "10.0.22000.0"
        );
        // A malformed environment value is an error in its own right; only an
        // absent one falls back to the SDK root.
        sdk_environment
            .variables
            .insert("WindowsSDKVersion".into(), "not-a-version".into());
        let malformed = version_from_environment_or_path(
            &sdk_environment,
            &["WindowsSDKVersion"],
            "WindowsSdkDir",
            "Include",
            "SDK",
        )
        .unwrap_err();
        assert!(malformed.to_string().contains("malformed"), "{malformed:#}");
        sdk_environment.variables.remove("WindowsSDKVersion");
        std::fs::create_dir_all(root.path().join("Include/10.0.26100.0")).unwrap();
        assert!(
            version_from_environment_or_path(
                &sdk_environment,
                &["WindowsSDKVersion"],
                "WindowsSdkDir",
                "Include",
                "SDK",
            )
            .is_err(),
            "two installed versions without an environment selection are ambiguous"
        );
    }

    /// A missing library is "absent"; anything else the filesystem says is an
    /// error, never a silent absence. A path through a regular file is the
    /// portable way to get a non-NotFound error on Unix.
    #[cfg(unix)]
    #[test]
    fn existing_windows_library_reports_absence_but_not_other_errors() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("foo.lib");
        std::fs::write(&file, b"lib").unwrap();
        assert!(existing_windows_library(&file).unwrap());
        assert!(!existing_windows_library(&root.path().join("missing.lib")).unwrap());
        assert!(
            existing_windows_library(root.path()).is_err(),
            "a directory is not a library"
        );
        assert!(
            existing_windows_library(&file.join("child.lib")).is_err(),
            "a stat error other than NotFound must not read as absent"
        );
    }

    #[cfg(unix)]
    #[test]
    fn manifest_merger_shadow_lookup_errors_are_not_recorded_as_absences() {
        let root = tempfile::tempdir().unwrap();
        let shadow = root.path().join("not-a-directory");
        let tools = root.path().join("tools");
        std::fs::write(&shadow, b"file").unwrap();
        std::fs::create_dir(&tools).unwrap();
        std::fs::write(tools.join("mt.exe"), b"later merger").unwrap();
        let absences = std::cell::RefCell::new(Vec::new());
        let result = select_windows_manifest_tool(
            &[tools],
            &[shadow],
            |_| Ok(()),
            |path| {
                absences.borrow_mut().push(path.to_owned());
                Ok(())
            },
        );
        assert!(result.is_err());
        assert!(absences.borrow().is_empty());
    }

    #[test]
    fn windows_runtime_libraries_reject_non_file_candidates_before_fallback() {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().join("cwd");
        let lib = root.path().join("lib");
        for directory in [&cwd, &lib] {
            std::fs::create_dir_all(directory).unwrap();
        }
        for name in ["msvcrt.lib", "vcruntime.lib", "ucrt.lib"] {
            std::fs::write(lib.join(name), name).unwrap();
        }
        let environment = WindowsProbeEnvironment {
            variables: BTreeMap::from([("LIB".into(), lib.to_string_lossy().into_owned())]),
            cwd: Some(cwd.clone()),
            ..WindowsProbeEnvironment::default()
        };
        assert!(hash_windows_runtime_libraries(&environment, "x64", "10", "10", &[]).is_ok());
        std::fs::create_dir(cwd.join("ucrt.lib")).unwrap();
        assert!(hash_windows_runtime_libraries(&environment, "x64", "10", "10", &[]).is_err());
    }

    #[test]
    fn windows_defaultlib_runtime_hashes_validate_the_selected_bytes_only() {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().join("cwd");
        let lib = root.path().join("lib");
        for directory in [&cwd, &lib] {
            std::fs::create_dir_all(directory).unwrap();
        }
        for name in ["msvcrt.lib", "vcruntime.lib"] {
            std::fs::write(lib.join(name), name).unwrap();
        }
        let valid = crate::native_archive::closed_coff_archive_for_tests(b"first");
        std::fs::write(lib.join("ucrt.lib"), &valid).unwrap();
        let mut environment = WindowsProbeEnvironment {
            variables: BTreeMap::from([("LIB".into(), lib.to_string_lossy().into_owned())]),
            cwd: Some(cwd.clone()),
            requested_default_libraries: vec![
                WindowsDefaultLibrary::parse("/DEFAULTLIB:ucrt").unwrap(),
            ],
            ..WindowsProbeEnvironment::default()
        };
        let hash = |environment: &WindowsProbeEnvironment| {
            hash_windows_runtime_libraries(environment, "x64", "10", "10", &[])
        };
        let first = hash(&environment).unwrap();
        assert_eq!(first["ucrt.lib"], hash_file(&lib.join("ucrt.lib")).unwrap());
        let changed = crate::native_archive::closed_coff_archive_for_tests(b"changed");
        std::fs::write(lib.join("ucrt.lib"), &changed).unwrap();
        assert_ne!(hash(&environment).unwrap()["ucrt.lib"], first["ucrt.lib"]);

        std::fs::write(cwd.join("ucrt.lib"), &valid).unwrap();
        let selected = hash(&environment).unwrap();
        std::fs::write(lib.join("ucrt.lib"), b"invalid but shadowed").unwrap();
        assert_eq!(hash(&environment).unwrap(), selected);
        std::fs::write(lib.join("ucrt.lib"), &valid).unwrap();
        for invalid in [
            b"!<thin>\nexternal.obj".to_vec(),
            b"unknown container".to_vec(),
            crate::native_archive::coff_archive_with_section_for_tests(
                b".drectve",
                b"/DEFAULTLIB:helper.lib",
            ),
            crate::native_archive::coff_archive_with_section_for_tests(
                b".debug$T",
                b"external PDB",
            ),
            crate::native_archive::coff_archive_with_section_for_tests(
                b".debug$P",
                b"external PCH",
            ),
        ] {
            std::fs::write(cwd.join("ucrt.lib"), &invalid).unwrap();
            assert!(
                hash(&environment).is_err(),
                "a later valid copy must not rescue the selected input"
            );
            environment.requested_default_libraries.clear();
            assert_eq!(
                hash(&environment).unwrap()["ucrt.lib"],
                blake3::hash(&invalid).to_hex().to_string(),
                "unrequested runtimes keep their existing raw digest/policy"
            );
            environment
                .requested_default_libraries
                .push(WindowsDefaultLibrary::parse("/DEFAULTLIB:ucrt").unwrap());
        }
    }

    #[test]
    fn windows_defaultlib_runtime_reads_reject_oversized_and_non_file_inputs() {
        assert_eq!(MAX_WINDOWS_DEFAULTLIB_BYTES, 67_108_864);
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("ucrt.lib");
        let file = std::fs::File::create(&path).unwrap();
        file.set_len(67_108_865).unwrap(); // One byte above the independent 64 MiB limit.
        drop(file);
        let error = hash_windows_default_library(&path).unwrap_err();
        assert!(error.to_string().contains("at most 64 MiB"), "{error:#}");
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(67_108_864)
            .unwrap();
        let error = hash_windows_default_library(&path).unwrap_err();
        assert!(
            error.to_string().contains("supported closed COFF archive"),
            "an exactly 64 MiB regular file reaches format validation: {error:#}"
        );
        assert!(hash_windows_default_library(root.path()).is_err());
    }

    #[test]
    fn windows_defaultlib_names_cover_each_modeled_runtime_family() {
        for name in [
            "libcmt",
            "libcmtd",
            "msvcrt",
            "msvcrtd",
            "vcruntime",
            "vcruntimed",
            "libvcruntime",
            "libvcruntimed",
            "ucrt",
            "ucrtd",
            "libucrt",
            "libucrtd",
        ] {
            let plain = WindowsDefaultLibrary::parse(&format!("/DEFAULTLIB:{name}")).unwrap();
            let suffixed = WindowsDefaultLibrary::parse(&format!(
                "-defaultlib:{}.LIB",
                name.to_ascii_uppercase()
            ))
            .unwrap();
            assert_eq!(plain, suffixed);
            assert_eq!(plain.0, format!("{name}.lib"));
        }
    }

    #[test]
    fn windows_runtime_libraries_require_each_family_and_take_the_first_copy() {
        let root = tempfile::tempdir().unwrap();
        let first = root.path().join("first");
        let second = root.path().join("second");
        let cwd = root.path().join("cwd");
        for directory in [&first, &second, &cwd] {
            std::fs::create_dir_all(directory).unwrap();
        }
        for directory in [&first, &second] {
            for (name, contents) in [
                ("libcmtd.lib", b"crt".as_slice()),
                ("vcruntimed.lib", b"vcrt".as_slice()),
                ("libucrtd.lib", b"ucrt".as_slice()),
            ] {
                std::fs::write(directory.join(name), contents).unwrap();
            }
        }
        let environment = WindowsProbeEnvironment {
            variables: BTreeMap::from([("LIB".into(), second.to_string_lossy().into_owned())]),
            cwd: Some(cwd),
            ..WindowsProbeEnvironment::default()
        };
        let libraries = hash_windows_runtime_libraries(
            &environment,
            "x64",
            "10.0.26100.0",
            "10.0.26100.0",
            std::slice::from_ref(&first),
        )
        .unwrap();
        assert_eq!(
            libraries.keys().map(String::as_str).collect::<Vec<_>>(),
            ["libcmtd.lib", "libucrtd.lib", "vcruntimed.lib"]
        );

        // The /LIBPATH copy comes first in the linker's search order, so a
        // different copy on LIB is never read and leaves the key alone...
        std::fs::write(second.join("vcruntimed.lib"), b"different").unwrap();
        let shadowed = hash_windows_runtime_libraries(
            &environment,
            "x64",
            "10.0.26100.0",
            "10.0.26100.0",
            std::slice::from_ref(&first),
        )
        .unwrap();
        assert_eq!(shadowed, libraries);
        // ...while the copy the linker does read changes it.
        std::fs::write(first.join("vcruntimed.lib"), b"rebuilt").unwrap();
        let rebuilt = hash_windows_runtime_libraries(
            &environment,
            "x64",
            "10.0.26100.0",
            "10.0.26100.0",
            std::slice::from_ref(&first),
        )
        .unwrap();
        assert_ne!(rebuilt["vcruntimed.lib"], libraries["vcruntimed.lib"]);

        for (names, expected) in [
            (
                &["libcmt.lib", "ucrt.lib"][..],
                "CRT and vcruntime are required",
            ),
            (
                &["vcruntime.lib", "ucrt.lib"][..],
                "CRT and vcruntime are required",
            ),
            (
                &["libcmt.lib", "vcruntime.lib"][..],
                "no selected UCRT library",
            ),
        ] {
            let directory = tempfile::tempdir().unwrap();
            for name in names {
                std::fs::write(directory.path().join(name), name).unwrap();
            }
            let incomplete = WindowsProbeEnvironment {
                variables: BTreeMap::from([(
                    "LIB".into(),
                    directory.path().to_string_lossy().into_owned(),
                )]),
                cwd: Some(directory.path().to_path_buf()),
                ..WindowsProbeEnvironment::default()
            };
            let error = hash_windows_runtime_libraries(
                &incomplete,
                "x64",
                "10.0.26100.0",
                "10.0.26100.0",
                &[],
            )
            .unwrap_err();
            assert!(error.to_string().contains(expected), "{error:#}");
        }
    }

    #[test]
    fn windows_library_directories_validate_each_search_source() {
        let root = tempfile::tempdir().unwrap();
        let additional = root.path().join("z-additional");
        let cwd = root.path().join("m-cwd");
        let lib = root.path().join("a-lib");
        for directory in [&additional, &cwd, &lib] {
            std::fs::create_dir_all(directory).unwrap();
        }
        let environment = WindowsProbeEnvironment {
            variables: BTreeMap::from([("LIB".into(), lib.to_string_lossy().into_owned())]),
            cwd: Some(cwd.clone()),
            ..WindowsProbeEnvironment::default()
        };
        let directories = windows_library_dirs(
            &environment,
            "x64",
            "10.0.26100.0",
            "10.0.26100.0",
            std::slice::from_ref(&additional),
        )
        .unwrap();
        assert_eq!(
            directories,
            vec![cwd.clone(), additional.clone(), lib.clone()]
        );

        let missing = root.path().join("missing");
        assert!(
            windows_library_dirs(
                &environment,
                "x64",
                "10.0.26100.0",
                "10.0.26100.0",
                &[missing],
            )
            .is_err()
        );
        let mut invalid_lib = environment.clone();
        invalid_lib.variables.insert(
            "LIB".into(),
            root.path().join("absent").display().to_string(),
        );
        assert!(
            windows_library_dirs(&invalid_lib, "x64", "10.0.26100.0", "10.0.26100.0", &[],)
                .is_err()
        );
        let mut no_cwd = environment;
        no_cwd.cwd = None;
        assert!(
            windows_library_dirs(&no_cwd, "x64", "10.0.26100.0", "10.0.26100.0", &[],).is_err()
        );
    }

    #[test]
    fn windows_selected_libraries_hash_bytes_in_effective_search_order() {
        let root = tempfile::tempdir().unwrap();
        let first = root.path().join("first");
        let second = root.path().join("second");
        std::fs::create_dir_all(&first).unwrap();
        std::fs::create_dir_all(&second).unwrap();
        let first_library = first.join("foo.lib");
        let second_library = second.join("foo.lib");
        std::fs::write(&first_library, b"first-v1").unwrap();
        std::fs::write(&second_library, b"second-v1").unwrap();
        let specifications = vec!["foo".to_string()];
        let file_hasher = crate::cache_key::FileHasher::new();

        let first_hash = hash_windows_selected_libraries(
            &[first.clone(), second.clone()],
            &[],
            &specifications,
            |path| file_hasher.hash_static_lib(path),
        )
        .unwrap();
        assert_eq!(
            first_hash["link:0"],
            file_hasher.hash_static_lib(&first_library).unwrap()
        );

        std::fs::write(&second_library, b"second-v2").unwrap();
        assert_eq!(
            hash_windows_selected_libraries(
                &[first.clone(), second.clone()],
                &[],
                &specifications,
                |path| file_hasher.hash_static_lib(path),
            )
            .unwrap(),
            first_hash,
            "a shadowed library must not affect the selected identity"
        );
        let reversed = hash_windows_selected_libraries(
            &[second.clone(), first.clone()],
            &[],
            &specifications,
            |path| file_hasher.hash_static_lib(path),
        )
        .unwrap();
        assert_eq!(
            reversed["link:0"],
            file_hasher.hash_static_lib(&second_library).unwrap()
        );
        assert_ne!(
            reversed, first_hash,
            "search order selects a different file"
        );

        std::fs::write(&first_library, b"first-v2").unwrap();
        let changed =
            hash_windows_selected_libraries(&[first, second], &[], &specifications, |path| {
                file_hasher.hash_static_lib(path)
            })
            .unwrap();
        assert_ne!(
            changed, first_hash,
            "changed bytes at the selected path must change the identity"
        );
    }

    #[test]
    fn windows_selected_libraries_follow_rustc_then_link_search_stages() {
        assert_eq!(
            windows_link_library_filenames("foo").unwrap(),
            Some(WindowsLinkLibraryFilenames {
                rustc_candidates: vec!["foo.lib".to_string(), "libfoo.a".to_string(),],
                ambiguous_dynamic_candidate: Some("libfoo.dll.a".to_string()),
                linker_fallback: "foo.lib".to_string(),
            })
        );
        assert_eq!(
            windows_link_library_filenames("static:+verbatim,+whole-archive=source:renamed.lib")
                .unwrap(),
            Some(WindowsLinkLibraryFilenames {
                rustc_candidates: vec!["renamed.lib".to_string()],
                ambiguous_dynamic_candidate: None,
                linker_fallback: "renamed.lib".to_string(),
            })
        );
        assert_eq!(
            windows_link_library_filenames("static=foo").unwrap(),
            Some(WindowsLinkLibraryFilenames {
                rustc_candidates: vec!["foo.lib".to_string(), "libfoo.a".to_string()],
                ambiguous_dynamic_candidate: None,
                linker_fallback: "foo.lib".to_string(),
            })
        );
        assert_eq!(
            windows_link_library_filenames("raw-dylib=foo").unwrap(),
            None
        );
        // `-verbatim` is a real modifier that restores the default lookup.
        assert_eq!(
            windows_link_library_filenames("static:-verbatim=foo").unwrap(),
            windows_link_library_filenames("static=foo").unwrap()
        );

        let root = tempfile::tempdir().unwrap();
        let rustc_first = root.path().join("rustc-first");
        let rustc_second = root.path().join("rustc-second");
        let cwd = root.path().join("cwd");
        let libpath = root.path().join("libpath");
        for directory in [&rustc_first, &rustc_second, &cwd, &libpath] {
            std::fs::create_dir_all(directory).unwrap();
        }
        std::fs::write(rustc_first.join("libfoo.a"), b"first alternate").unwrap();
        std::fs::write(rustc_second.join("foo.lib"), b"later primary").unwrap();
        std::fs::write(cwd.join("foo.lib"), b"cwd fallback").unwrap();
        std::fs::write(libpath.join("foo.lib"), b"libpath fallback").unwrap();
        let file_hasher = crate::cache_key::FileHasher::new();
        let specifications = vec!["static=foo".to_string()];

        let rustc_selected = hash_windows_selected_libraries(
            &[rustc_first, rustc_second],
            &[cwd.clone(), libpath.clone()],
            &specifications,
            |path| file_hasher.hash_static_lib(path),
        )
        .unwrap();
        assert_eq!(
            rustc_selected["link:0"],
            file_hasher
                .hash_static_lib(&root.path().join("rustc-first").join("libfoo.a"))
                .unwrap()
        );

        let linker_selected = hash_windows_selected_libraries(
            &[],
            &[cwd.clone(), libpath],
            &specifications,
            |path| file_hasher.hash_static_lib(path),
        )
        .unwrap();
        assert_eq!(
            linker_selected["link:0"],
            file_hasher.hash_static_lib(&cwd.join("foo.lib")).unwrap()
        );
    }

    #[test]
    fn windows_selected_libraries_fail_closed_on_ambiguous_or_missing_inputs() {
        for specification in [
            "framework=foo",
            "static:=foo",
            "static=foo:renamed:again",
            "dylib:+unknown=foo",
            "dylib:+verbatim,-verbatim=foo",
            // Each of these fails exactly one of the name checks.
            "static=:renamed",
            "static=foo:",
            "static=dir/foo",
            "static=dir\\foo",
            "static=foo:sub/renamed",
            "static=foo:sub\\renamed",
            // An empty modifier and a repeated one are each rejected on their own.
            "static:+verbatim,=foo",
            "static:+whole-archive,+whole-archive=foo",
        ] {
            assert!(
                windows_link_library_filenames(specification).is_err(),
                "{specification}"
            );
        }

        let root = tempfile::tempdir().unwrap();
        let file_hasher = crate::cache_key::FileHasher::new();

        std::fs::write(root.path().join("libunknown.dll.a"), b"import").unwrap();
        let unspecified = vec!["unknown".to_string()];
        let error = hash_windows_selected_libraries(
            &[root.path().to_path_buf()],
            &[root.path().to_path_buf()],
            &unspecified,
            |path| file_hasher.hash_static_lib(path),
        )
        .unwrap_err();
        assert!(error.to_string().contains("ambiguous"), "{error:#}");

        let missing = vec!["static=missing".to_string()];
        let error =
            hash_windows_selected_libraries(&[], &[root.path().to_path_buf()], &missing, |path| {
                file_hasher.hash_static_lib(path)
            })
            .unwrap_err();
        assert!(error.to_string().contains("was not found"), "{error:#}");

        std::fs::create_dir(root.path().join("directory.lib")).unwrap();
        let unreadable = vec!["static=directory".to_string()];
        let error = hash_windows_selected_libraries(
            &[],
            &[root.path().to_path_buf()],
            &unreadable,
            |path| file_hasher.hash_static_lib(path),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("not a readable file"),
            "{error:#}"
        );

        std::fs::write(root.path().join("thin.lib"), b"!<thin>\n").unwrap();
        let thin = vec!["static=thin".to_string()];
        let error =
            hash_windows_selected_libraries(&[], &[root.path().to_path_buf()], &thin, |path| {
                file_hasher.hash_static_lib(path)
            })
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("thin static archive"),
            "{error:#}"
        );
    }

    /// Firefox 151's `build/cargo-linker.bat` names no variable itself: it
    /// runs the Python script beside it, which links with
    /// `MOZ_CARGO_WRAP_LD`. On Windows cargo links build scripts and
    /// proc-macros through it too, and every one of them used to be refused.
    #[test]
    fn windows_identity_follows_firefox_python_cargo_linker() {
        let directory = tempfile::tempdir().unwrap();
        let mut environment = windows_environment(directory.path(), "x64");
        let lld = directory.path().join("lld-link.exe");
        std::fs::write(&lld, b"").unwrap();
        let wrapper = directory.path().join("cargo-linker.bat");
        std::fs::write(&wrapper, "@echo off\r\n%PYTHON3% %~dpn0 %*\r\n").unwrap();
        let script = directory.path().join("cargo-linker");
        std::fs::write(
            &script,
            "wrap_ld = os.environ[\"MOZ_CARGO_WRAP_LD\"]\n\
             args.extend(split(os.environ[\"MOZ_CARGO_WRAP_LDFLAGS\"]))\n",
        )
        .unwrap();
        environment.variables.insert(
            "MOZ_CARGO_WRAP_LD".into(),
            lld.to_string_lossy().into_owned(),
        );
        environment
            .variables
            .insert("MOZ_CARGO_WRAP_LDFLAGS".into(), "/DEBUG /OPT:REF".into());
        let probe = |environment: &WindowsProbeEnvironment| {
            probe_windows_msvc_identity_with(
                Some(&wrapper),
                "x64",
                &[],
                environment,
                |tool, path| {
                    if tool == WindowsTool::LldLink {
                        assert_eq!(path, lld);
                    }
                    Ok(match tool {
                        WindowsTool::LldLink => LLD_LINK_BANNER.into(),
                        WindowsTool::Cl => compiler_banner("x64"),
                        WindowsTool::Link => unreachable!(),
                    })
                },
            )
        };

        let identity = probe(&environment).unwrap();
        assert_eq!(identity.linker, LLD_LINK_BANNER);
        let (digest, extra) = identity.wrapper.clone().expect("wrapper identity");
        assert_eq!(extra, ["/DEBUG", "/OPT:REF"]);

        // The script is part of the wrapper's identity.
        std::fs::write(
            &script,
            "wrap_ld = os.environ[\"MOZ_CARGO_WRAP_LD\"] # v2\n",
        )
        .unwrap();
        let (changed, _) = probe(&environment).unwrap().wrapper.unwrap();
        assert_ne!(digest, changed);

        let mut quoted = environment.clone();
        quoted.variables.insert(
            "MOZ_CARGO_WRAP_LDFLAGS".into(),
            "\"/LIBPATH:C:/a b\"".into(),
        );
        assert!(format!("{:#}", probe(&quoted).unwrap_err()).contains("quotes"));

        let mut sanitizer = environment.clone();
        sanitizer
            .variables
            .insert(MOZ_SANITIZER_RUNTIME_SWAP.into(), "1".into());
        assert!(format!("{:#}", probe(&sanitizer).unwrap_err()).contains("unmodeled"));

        std::fs::remove_file(&script).unwrap();
        assert!(format!("{:#}", probe(&environment).unwrap_err()).contains("not readable"));
    }

    /// A `.cmd` that names `link.exe` or `lld-link.exe` is keyed by the
    /// wrapper bytes and that linker's banner. The script is not executed.
    /// A script that names something else, including a longer name that
    /// merely ends in `link.exe`, stays the old passthrough.
    #[test]
    fn windows_identity_keys_cmd_wrapper_that_forwards_to_link_exe() {
        let directory = tempfile::tempdir().unwrap();
        let mut environment = windows_environment(directory.path(), "x64");
        // The real linkers live on PATH, not in the working directory, so a
        // bare name has to be looked up rather than joined onto cwd.
        let bin = directory.path().join("bin");
        std::fs::create_dir(&bin).unwrap();
        let lld = bin.join("lld-link.exe");
        let link = bin.join("link.exe");
        std::fs::rename(directory.path().join("link.exe"), &link).unwrap();
        std::fs::rename(directory.path().join("cl.exe"), bin.join("cl.exe")).unwrap();
        std::fs::write(&lld, b"lld").unwrap();
        environment.path = vec![bin.clone()];

        let probe_at = |environment: &WindowsProbeEnvironment,
                        wrapper: &Path,
                        linker: &Path,
                        tool: WindowsTool,
                        banner: &str| {
            probe_windows_msvc_identity_with(
                Some(wrapper),
                "x64",
                &[],
                environment,
                |probed, path| {
                    if !matches!(probed, WindowsTool::Cl) {
                        assert_eq!(
                            path.canonicalize().unwrap(),
                            linker.canonicalize().unwrap(),
                            "wrapper must resolve to the named linker"
                        );
                    }
                    Ok(match probed {
                        WindowsTool::Cl => compiler_banner("x64"),
                        WindowsTool::LldLink if matches!(tool, WindowsTool::LldLink) => {
                            banner.into()
                        }
                        WindowsTool::Link if matches!(tool, WindowsTool::Link) => banner.into(),
                        WindowsTool::LldLink | WindowsTool::Link => {
                            unreachable!("wrapper resolved to the other linker")
                        }
                    })
                },
            )
        };

        let lld_wrapper = directory.path().join("forward-lld.cmd");
        std::fs::write(&lld_wrapper, "@echo off\r\nLLD-LINK.EXE %*\r\n").unwrap();
        let identity = probe_at(
            &environment,
            &lld_wrapper,
            &lld,
            WindowsTool::LldLink,
            LLD_LINK_BANNER,
        )
        .unwrap();
        assert_eq!(identity.linker, LLD_LINK_BANNER);
        let (digest, extra) = identity.wrapper.as_ref().expect("wrapper bytes");
        let digest = digest.clone();
        assert!(extra.is_empty(), "a cmd forward injects no extra flags");
        let wrapper_bytes = std::fs::read(&lld_wrapper).unwrap();
        assert_eq!(digest, blake3::hash(&wrapper_bytes).to_hex().to_string());
        assert!(identity.encode().contains(&format!("wrapper={digest}")));

        std::fs::write(
            &lld_wrapper,
            "@echo off\r\nlld-link.exe %*\r\nLLD-LINK.EXE %*\r\n",
        )
        .unwrap();
        let repeated = probe_at(
            &environment,
            &lld_wrapper,
            &lld,
            WindowsTool::LldLink,
            LLD_LINK_BANNER,
        )
        .unwrap();
        let (repeated_digest, _) = repeated.wrapper.expect("repeated command");
        assert_ne!(digest, repeated_digest, "wrapper bytes must change the key");
        assert_eq!(
            repeated_digest,
            blake3::hash(&std::fs::read(&lld_wrapper).unwrap())
                .to_hex()
                .to_string()
        );

        let link_wrapper = directory.path().join("forward-link.cmd");
        std::fs::write(&link_wrapper, "@echo off\r\nLink.EXE %*\r\n").unwrap();
        let identity = probe_at(
            &environment,
            &link_wrapper,
            &link,
            WindowsTool::Link,
            LINK_BANNER,
        )
        .unwrap();
        assert_eq!(identity.linker, LINK_BANNER);
        let (digest, extra) = identity.wrapper.expect("link.exe wrapper bytes");
        assert!(extra.is_empty());
        assert_eq!(
            digest,
            blake3::hash(&std::fs::read(&link_wrapper).unwrap())
                .to_hex()
                .to_string()
        );

        let spaced = directory.path().join("llvm bin");
        std::fs::create_dir(&spaced).unwrap();
        let spaced_lld = spaced.join("lld-link.exe");
        std::fs::write(&spaced_lld, b"spaced").unwrap();
        let quoted = directory.path().join("forward-quoted.cmd");
        std::fs::write(
            &quoted,
            format!("@echo off\r\n\"{}\" %*\r\n", spaced_lld.display()),
        )
        .unwrap();
        let identity = probe_at(
            &environment,
            &quoted,
            &spaced_lld,
            WindowsTool::LldLink,
            LLD_LINK_BANNER,
        )
        .unwrap();
        assert_eq!(identity.linker, LLD_LINK_BANNER);

        let tools = directory.path().join("tools");
        std::fs::create_dir(&tools).unwrap();
        let relative_lld = tools.join("lld-link.exe");
        std::fs::write(&relative_lld, b"relative").unwrap();
        let relative = directory.path().join("forward-relative.cmd");
        std::fs::write(&relative, "@echo off\r\ntools\\lld-link.exe %*\r\n").unwrap();
        let identity = probe_at(
            &environment,
            &relative,
            &relative_lld,
            WindowsTool::LldLink,
            LLD_LINK_BANNER,
        )
        .unwrap();
        assert_eq!(identity.linker, LLD_LINK_BANNER);

        let mut no_cwd = environment.clone();
        no_cwd.cwd = None;
        std::fs::write(bin.join("forward-no-cwd.cmd"), "tools/lld-link.exe %*\n").unwrap();
        let error = probe_windows_msvc_identity_with(
            Some(Path::new("forward-no-cwd.cmd")),
            "x64",
            &[],
            &no_cwd,
            |_, _| unreachable!("relative linker needs a current directory"),
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("current directory is unavailable"),
            "{error:#}"
        );

        let resolved = resolve_forwarded_windows_linker(
            &lld.to_string_lossy(),
            Path::new("forward-absolute.cmd"),
            &no_cwd,
        )
        .unwrap();
        assert_eq!(
            resolved.canonicalize().unwrap(),
            lld.canonicalize().unwrap(),
            "an absolute forward does not need the current directory"
        );

        let absent = directory.path().join("forward-absent.cmd");
        std::fs::write(&absent, "@echo off\r\nlld-link.exe %*\r\n").unwrap();
        let mut empty_path = environment.clone();
        empty_path.path.clear();
        let error =
            probe_windows_msvc_identity_with(Some(&absent), "x64", &[], &empty_path, |_, _| {
                unreachable!("lld-link.exe is not on PATH")
            })
            .unwrap_err();
        assert!(error.to_string().contains("not on PATH"), "{error:#}");

        let other = directory.path().join("forward-other.cmd");
        std::fs::write(&other, "@echo off\r\ncustom-link.exe %*\r\n").unwrap();
        let error =
            probe_at(&environment, &other, &link, WindowsTool::Link, LINK_BANNER).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("neither link.exe nor lld-link.exe"),
            "{error:#}"
        );

        let both = directory.path().join("forward-both.cmd");
        std::fs::write(&both, "@echo off\r\nlld-link.exe %*\r\nlink.exe %*\r\n").unwrap();
        let error = probe_at(
            &environment,
            &both,
            &lld,
            WindowsTool::LldLink,
            LLD_LINK_BANNER,
        )
        .unwrap_err();
        assert!(error.to_string().contains("unmodeled"), "{error:#}");
    }

    #[test]
    fn windows_identity_accepts_absolute_linker_and_rejects_unmodeled_selection() {
        let directory = tempfile::tempdir().unwrap();
        let environment = windows_environment(directory.path(), "x64");
        let link = directory.path().join("link.exe");
        let identity = probe_windows_msvc_identity_with(
            Some(&link),
            "x64",
            &[],
            &environment,
            |tool, path| {
                if tool == WindowsTool::Link {
                    assert_eq!(path, link);
                }
                Ok(match tool {
                    WindowsTool::Link => LINK_BANNER.into(),
                    WindowsTool::Cl => compiler_banner("x64"),
                    WindowsTool::LldLink => unreachable!(),
                })
            },
        )
        .unwrap();
        assert_eq!(identity.linker, LINK_BANNER);

        let relative_cwd = directory.path().join("relative-cwd");
        let relative_link = relative_cwd.join("tools/link.exe");
        std::fs::create_dir_all(relative_link.parent().unwrap()).unwrap();
        std::fs::write(&relative_link, b"link").unwrap();
        let mut relative_environment = environment.clone();
        relative_environment.cwd = Some(relative_cwd);
        let identity = probe_windows_msvc_identity_with(
            Some(Path::new("tools/link.exe")),
            "x64",
            &[],
            &relative_environment,
            |tool, path| {
                if tool == WindowsTool::Link {
                    assert_eq!(path, relative_link);
                }
                Ok(match tool {
                    WindowsTool::Link => LINK_BANNER.into(),
                    WindowsTool::Cl => compiler_banner("x64"),
                    WindowsTool::LldLink => unreachable!(),
                })
            },
        )
        .unwrap();
        assert_eq!(identity.linker, LINK_BANNER);

        assert!(
            probe_windows_msvc_identity_with(
                Some(&directory.path().join("cl.exe")),
                "x64",
                &[],
                &environment,
                |_, _| unreachable!(),
            )
            .unwrap_err()
            .to_string()
            .contains("neither link.exe nor lld-link.exe")
        );

        let wrapper = directory.path().join("cargo-host-linker.bat");
        std::fs::write(
            &wrapper,
            "%MOZ_CARGO_WRAP_HOST_LD% %* %MOZ_CARGO_WRAP_HOST_LDFLAGS%\r\n",
        )
        .unwrap();
        let mut wrapped = environment.clone();
        wrapped
            .variables
            .insert("MOZ_CARGO_WRAP_HOST_LD".into(), "link.exe".into());
        wrapped
            .variables
            .insert("MOZ_CARGO_WRAP_HOST_LDFLAGS".into(), "/DEBUG".into());
        let wrapped_identity =
            probe_windows_msvc_identity_with(Some(&wrapper), "x64", &[], &wrapped, |tool, path| {
                if tool == WindowsTool::Link {
                    assert_eq!(path.file_name().unwrap(), "link.exe");
                }
                Ok(match tool {
                    WindowsTool::Link => LINK_BANNER.into(),
                    WindowsTool::Cl => compiler_banner("x64"),
                    WindowsTool::LldLink => unreachable!(),
                })
            })
            .unwrap();
        assert_eq!(wrapped_identity.linker, LINK_BANNER);
        let (digest, extra) = wrapped_identity.wrapper.as_ref().expect("wrapper identity");
        assert!(!digest.is_empty());
        assert_eq!(extra, &["/DEBUG".to_string()]);
        assert!(wrapped_identity.encode().contains("wrapper="));
        assert!(wrapped_identity.encode().contains("wrapper_flag=/DEBUG"));

        wrapped.variables.insert(
            "MOZ_CARGO_WRAP_HOST_LDFLAGS".into(),
            "/INCREMENTAL:NO".into(),
        );
        let changed_flags =
            probe_windows_msvc_identity_with(Some(&wrapper), "x64", &[], &wrapped, |tool, _| {
                Ok(match tool {
                    WindowsTool::Link => LINK_BANNER.into(),
                    WindowsTool::Cl => compiler_banner("x64"),
                    WindowsTool::LldLink => unreachable!(),
                })
            })
            .unwrap();
        assert_ne!(
            wrapped_identity.encode(),
            changed_flags.encode(),
            "wrapper extra flags must change the identity"
        );
        placed(directory.path(), "rust-lld.exe");
        let mut to_rust_lld = wrapped.clone();
        to_rust_lld
            .variables
            .insert("MOZ_CARGO_WRAP_HOST_LD".into(), "rust-lld.exe".into());
        let error = probe_windows_msvc_identity_with(
            Some(&wrapper),
            "x64",
            &[],
            &to_rust_lld,
            |_, _| unreachable!(),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("without -flavor link"),
            "{error:#}"
        );
        for variable in ["LINK", "_LINK_"] {
            let mut with_options = environment.clone();
            with_options
                .variables
                .insert(variable.into(), "/DEBUG".into());
            let error = probe_windows_msvc_identity_with(
                Some(&link),
                "x64",
                &[],
                &with_options,
                |_, _| unreachable!(),
            )
            .unwrap_err();
            assert!(error.to_string().contains(variable), "{error:#}");
        }
    }

    #[test]
    fn windows_identity_uses_lld_link_and_matches_arm_exactly() {
        let directory = tempfile::tempdir().unwrap();
        let mut environment = windows_environment(directory.path(), "arm");
        std::fs::write(directory.path().join("LLD-LINK.EXE"), b"lld").unwrap();
        let cwd = directory.path().join("cwd-without-tools");
        std::fs::create_dir(&cwd).unwrap();
        environment.cwd = Some(cwd);
        environment
            .variables
            .insert("VSCMD_ARG_HOST_ARCH".into(), "x64".into());
        let identity = probe_windows_msvc_identity_with(
            Some(Path::new("lld-link.exe")),
            "arm",
            &[],
            &environment,
            |tool, _| {
                Ok(match tool {
                    WindowsTool::LldLink => LLD_LINK_BANNER.into(),
                    WindowsTool::Cl => compiler_banner("ARM"),
                    WindowsTool::Link => unreachable!(),
                })
            },
        )
        .unwrap();
        assert_eq!(identity.architecture, "arm");
        assert_eq!(identity.linker, LLD_LINK_BANNER);

        let error = probe_windows_msvc_identity_with(
            Some(Path::new("lld-link.exe")),
            "arm",
            &[],
            &environment,
            |tool, _| {
                Ok(match tool {
                    WindowsTool::LldLink => LLD_LINK_BANNER.into(),
                    WindowsTool::Cl => compiler_banner("ARM64"),
                    WindowsTool::Link => unreachable!(),
                })
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("selected arm architecture"));

        environment
            .variables
            .insert("Platform".into(), "arm64".into());
        let error = probe_windows_msvc_identity_with(
            Some(Path::new("lld-link.exe")),
            "arm64",
            &[],
            &environment,
            |tool, _| {
                Ok(match tool {
                    WindowsTool::LldLink => LLD_LINK_BANNER.into(),
                    WindowsTool::Cl => compiler_banner("ARM"),
                    WindowsTool::Link => unreachable!(),
                })
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("selected arm64 architecture"));
    }

    /// `-C linker=rust-lld.exe` names the LLD in rustc's sysroot, which
    /// rustc finds in its tool directory before `PATH` and runs as
    /// lld-link. The identity looks where rustc does and carries the banner
    /// of the binary it found, so another toolchain's LLD is another key.
    #[test]
    fn windows_identity_finds_rust_lld_where_rustc_does() {
        const STABLE_LLD: &str =
            "LLD 22.1.8 (https://github.com/rust-lang/llvm-project.git 52ed14fcd56a)";
        const NEXT_LLD: &str = "LLD 23.1.1 (https://github.com/rust-lang/llvm-project.git 9c0f3b)";
        let directory = tempfile::tempdir().unwrap();
        let mut environment = windows_environment(directory.path(), "x64");
        let toolchain = |name: &str| {
            let sysroot = directory.path().join("toolchains").join(name);
            let tools = rustc_tool_dir(&sysroot, "x86_64-pc-windows-msvc");
            assert_eq!(
                tools,
                sysroot.join("lib/rustlib/x86_64-pc-windows-msvc/bin")
            );
            std::fs::create_dir_all(&tools).unwrap();
            placed(&tools, "rust-lld.exe");
            tools
        };
        let stable = toolchain("stable");
        let next = toolchain("next");
        let on_path = directory.path().join("rust-lld.exe");
        let probe = |environment: &WindowsProbeEnvironment| {
            probe_windows_msvc_identity_with(
                Some(Path::new("rust-lld.exe")),
                "x64",
                &[],
                environment,
                |tool, path| {
                    Ok(match tool {
                        WindowsTool::LldLink if path == stable.join("rust-lld.exe") => {
                            STABLE_LLD.into()
                        }
                        WindowsTool::LldLink if path == next.join("rust-lld.exe") => {
                            NEXT_LLD.into()
                        }
                        WindowsTool::LldLink if path == on_path => LLD_LINK_BANNER.into(),
                        WindowsTool::LldLink => unreachable!("unexpected LLD {}", path.display()),
                        WindowsTool::Cl => compiler_banner("x64"),
                        WindowsTool::Link => unreachable!("rust-lld replaces link.exe"),
                    })
                },
            )
        };

        let error = probe(&environment).unwrap_err();
        assert!(
            error.to_string().contains("selected linker rust-lld.exe"),
            "{error:#}"
        );

        environment.rustc_tool_dirs = vec![stable.clone()];
        let identity = probe(&environment).unwrap();
        assert_eq!(identity.linker, STABLE_LLD);
        assert_eq!(identity.wrapper, None);

        // A copy on PATH does not shadow the sysroot's, as for rustc.
        placed(directory.path(), "rust-lld.exe");
        assert_eq!(probe(&environment).unwrap(), identity);

        // The first tool directory wins: an explicit `--sysroot`'s comes
        // before the toolchain's own.
        environment.rustc_tool_dirs = vec![next.clone(), stable.clone()];
        let other = probe(&environment).unwrap();
        assert_eq!(other.linker, NEXT_LLD);
        assert_ne!(
            other.encode(),
            identity.encode(),
            "another toolchain's LLD must change the identity"
        );

        // Without a sysroot to search, `PATH` still serves.
        environment.rustc_tool_dirs.clear();
        assert_eq!(probe(&environment).unwrap().linker, LLD_LINK_BANNER);
    }

    #[test]
    fn windows_identity_discovers_tools_versions_and_runtime_hashes() {
        let directory = tempfile::tempdir().unwrap();
        for name in ["link.exe", "cl.exe"] {
            std::fs::write(directory.path().join(name), name).unwrap();
        }
        for name in ["libcmt.lib", "libvcruntime.lib", "ucrt.lib"] {
            std::fs::write(directory.path().join(name), name).unwrap();
        }
        let mut variables = BTreeMap::new();
        variables.insert("Platform".into(), "x64".into());
        variables.insert("VCToolsVersion".into(), "14.44.35207".into());
        variables.insert("WindowsSDKVersion".into(), "10.0.26100.0".into());
        variables.insert("UCRTVersion".into(), "10.0.26100.0".into());
        variables.insert("LIB".into(), directory.path().to_string_lossy().into());
        let environment = WindowsProbeEnvironment {
            variables,
            path: vec![directory.path().to_path_buf()],
            cwd: Some(directory.path().to_path_buf()),
            ..WindowsProbeEnvironment::default()
        };
        let identity =
            probe_windows_msvc_identity_with(None, "x64", &[], &environment, |tool, _| {
                Ok(match tool {
                    WindowsTool::Link => {
                        "Microsoft (R) Incremental Linker Version 14.44.35207.0".into()
                    }
                    WindowsTool::Cl => {
                        "Microsoft (R) C/C++ Optimizing Compiler Version 19.44.35207 for x64".into()
                    }
                    WindowsTool::LldLink => "LLD 19.1.0 COFF Linker".into(),
                })
            })
            .unwrap();
        assert_eq!(identity.architecture, "x64");
        assert_eq!(identity.toolset, "14.44.35207");
        assert_eq!(identity.sdk, "10.0.26100.0");
        assert_eq!(identity.libraries.len(), 3);
        assert!(identity.encode().contains("lib:libvcruntime.lib="));
    }

    #[test]
    fn windows_identity_rejects_wrong_architecture_or_banner() {
        let directory = tempfile::tempdir().unwrap();
        for name in [
            "link.exe",
            "cl.exe",
            "libcmt.lib",
            "vcruntime.lib",
            "ucrt.lib",
        ] {
            std::fs::write(directory.path().join(name), name).unwrap();
        }
        let mut variables = BTreeMap::new();
        variables.insert("Platform".into(), "x86".into());
        variables.insert("VCToolsVersion".into(), "14.44.35207".into());
        variables.insert("WindowsSDKVersion".into(), "10.0.26100.0".into());
        variables.insert("UCRTVersion".into(), "10.0.26100.0".into());
        variables.insert("LIB".into(), directory.path().to_string_lossy().into());
        let environment = WindowsProbeEnvironment {
            variables,
            path: vec![directory.path().to_path_buf()],
            cwd: Some(directory.path().to_path_buf()),
            ..WindowsProbeEnvironment::default()
        };
        let mut mixed_case_link = environment.clone();
        mixed_case_link
            .variables
            .insert("lInK".into(), "/DEBUG".into());
        let error = probe_windows_msvc_identity_with(None, "x64", &[], &mixed_case_link, |_, _| {
            unreachable!("LINK must be rejected before a tool runs")
        })
        .unwrap_err();
        assert!(error.to_string().contains("LINK"));

        let output = |_: WindowsTool, _: &Path| Ok("untrusted tool".to_string());
        assert!(probe_windows_msvc_identity_with(None, "x64", &[], &environment, output).is_err());

        let mut malformed_host = environment.clone();
        malformed_host
            .variables
            .insert("Platform".into(), "x64".into());
        malformed_host
            .variables
            .insert("VSCMD_ARG_HOST_ARCH".into(), "mystery".into());
        let error =
            probe_windows_msvc_identity_with(None, "x64", &[], &malformed_host, |tool, _| {
                Ok(match tool {
                    WindowsTool::Link => {
                        "Microsoft (R) Incremental Linker Version 14.44.35207.0".into()
                    }
                    WindowsTool::Cl => {
                        "Microsoft (R) C/C++ Optimizing Compiler Version 19.44.35207 for x64".into()
                    }
                    WindowsTool::LldLink => unreachable!(),
                })
            })
            .unwrap_err();
        assert!(error.to_string().contains("VSCMD_ARG_HOST_ARCH"));
    }

    #[test]
    fn windows_identity_discovers_sdk_and_ucrt_roots_without_version_environment() {
        let directory = tempfile::tempdir().unwrap();
        let vc = directory.path().join("MSVC").join("14.44.35207");
        let sdk = directory.path().join("Windows Kits").join("10");
        let sdk_version = "10.0.26100.0";
        std::fs::create_dir_all(directory.path().join("tools")).unwrap();
        std::fs::create_dir_all(vc.join("bin/Hostx64/x64")).unwrap();
        std::fs::create_dir_all(vc.join("lib/x64")).unwrap();
        std::fs::create_dir_all(sdk.join("Include").join(sdk_version)).unwrap();
        std::fs::create_dir_all(sdk.join("Lib").join(sdk_version).join("ucrt/x64")).unwrap();
        std::fs::write(directory.path().join("tools/link.exe"), b"link").unwrap();
        std::fs::write(vc.join("bin/Hostx64/x64/cl.exe"), b"cl").unwrap();
        for (path, contents) in [
            (vc.join("lib/x64/libcmt.lib"), b"crt".as_slice()),
            (vc.join("lib/x64/libvcruntime.lib"), b"vcrt".as_slice()),
            (
                sdk.join("Lib").join(sdk_version).join("ucrt/x64/ucrt.lib"),
                b"ucrt".as_slice(),
            ),
        ] {
            std::fs::write(path, contents).unwrap();
        }
        let mut variables = BTreeMap::new();
        variables.insert("Platform".into(), "x64".into());
        variables.insert(
            "VCToolsInstallDir".into(),
            vc.to_string_lossy().into_owned(),
        );
        variables.insert("WindowsSdkDir".into(), sdk.to_string_lossy().into_owned());
        variables.insert(
            "UniversalCRTSdkDir".into(),
            sdk.to_string_lossy().into_owned(),
        );
        let environment = WindowsProbeEnvironment {
            variables,
            path: vec![directory.path().to_path_buf()],
            cwd: Some(directory.path().to_path_buf()),
            ..WindowsProbeEnvironment::default()
        };
        let identity = probe_windows_msvc_identity_with(
            Some(Path::new("tools/link.exe")),
            "x64",
            &[],
            &environment,
            |tool, path| {
                if tool == WindowsTool::Link {
                    assert_eq!(path, directory.path().join("tools/link.exe"));
                }
                Ok(match tool {
                    WindowsTool::Link => {
                        "Microsoft (R) Incremental Linker Version 14.44.35207.0".into()
                    }
                    WindowsTool::Cl => {
                        "Microsoft (R) C/C++ Optimizing Compiler Version 19.44.35207 for x64".into()
                    }
                    WindowsTool::LldLink => unreachable!(),
                })
            },
        )
        .unwrap();
        assert_eq!(identity.toolset, "14.44.35207");
        assert_eq!(identity.sdk, sdk_version);
        assert_eq!(identity.ucrt, sdk_version);
        assert_eq!(identity.libraries.len(), 3);
        assert!(identity.libraries.contains_key("libvcruntime.lib"));
    }

    #[test]
    fn windows_link_arguments_naming_input_files_fail_closed() {
        // One value per extension arm, spelt so that only that arm fires, in
        // both cases LINK accepts. Quoted, comma-joined (`-Wl,`) and
        // whitespace-joined (`link-args`) carriers are split first.
        for argument in [
            "foo.lib",
            "FOO.LIB",
            "libfoo.a",
            "LIBFOO.A",
            "extra.obj",
            "EXTRA.Obj",
            "extra.o",
            "EXTRA.O",
            "app.res",
            "APP.RES",
            "exports.def",
            "EXPORTS.DEF",
            "exports.exp",
            "EXPORTS.EXP",
            "app.manifest",
            "APP.Manifest",
            r#""C:\out dir\app.res""#,
            "-Wl,app.res",
            "/DEBUG app.res",
            "/OPT:REF\tapp.res",
        ] {
            assert!(
                windows_link_argument_has_unmodeled_input(argument),
                "{argument}"
            );
        }
    }

    #[test]
    fn windows_link_file_options_fail_closed_under_either_prefix_and_case() {
        // Values avoid every modeled extension so only the option arm fires.
        for argument in [
            "/DEF:exports",
            "-def:exports",
            "/DeF=exports",
            "-Wl,/DEF:exports",
            "/DEFAULTLIB:foo",
            "-defaultlib:foo",
            "/WHOLEARCHIVE:foo",
            "-wholearchive=foo",
            "/STUB:stub.bin",
            "-stub:stub.bin",
            "/KEYFILE:key.snk",
            "-KeyFile:key.snk",
            "/PGD:app.pgd",
            "-pgd:app.pgd",
            "/NATVIS:types.natvis",
            "-natvis:types.natvis",
            "/SOURCELINK:sl.json",
            "-sourcelink:sl.json",
            "/MANIFESTINPUT:extra.xml",
            "-manifestinput:extra.xml",
            "/ASSEMBLYMODULE:m.netmodule",
            "-assemblymodule:m.netmodule",
            "/ASSEMBLYRESOURCE:r.resources",
            "-assemblyresource:r.resources",
            "/ASSEMBLYLINKRESOURCE:r.bin",
            "-assemblylinkresource:r.bin",
            "/MANIFESTFILE:app.xml",
            "-manifestfile:app.xml",
            "/PDBSTRIPPED:public.pdb",
            "-PdbStripped:public.pdb",
            "/PDB:app.pdb",
            "-pdb:app.pdb",
            "/IMPLIB:app.imp",
            "-implib:app.imp",
            "/ILK:app.ilk",
            "-ilk:app.ilk",
            "/DEBUG /DEF:exports",
            r#"/DEF:"C:\out dir\exports""#,
        ] {
            assert!(
                windows_link_argument_has_unmodeled_input(argument),
                "{argument}"
            );
        }
    }

    #[test]
    fn windows_link_inputs_by_absolute_path_are_read_by_their_bytes() {
        for (key, value, expected) in [
            (
                "link-arg",
                r"C:\w\target\debug\build\app-1\out\resource.res",
                vec![r"C:\w\target\debug\build\app-1\out\resource.res"],
            ),
            (
                "link-arg",
                r"C:\Program Files\out dir\APP.RES",
                vec![r"C:\Program Files\out dir\APP.RES"],
            ),
            ("link-arg", "C:/w/a.res", vec!["C:/w/a.res"]),
            ("link-arg", r"\\?\C:\w\a.res", vec![r"\\?\C:\w\a.res"]),
            (
                "link-arg",
                r"\\server\share\a.res",
                vec![r"\\server\share\a.res"],
            ),
            (
                "link-args",
                r"/DEBUG C:\w\a.res /MANIFEST:EMBED,ID=2 C:\w\b.res",
                vec![r"C:\w\a.res", r"C:\w\b.res"],
            ),
            ("link-arg", "/MANIFEST:EMBED", vec![]),
            ("link-arg", "/WX", vec![]),
        ] {
            assert_eq!(
                windows_link_argument_input_files(key, value),
                Some(WindowsLinkArgumentInputs {
                    files: expected
                        .into_iter()
                        .map(|path| WindowsLinkInput::Resource(PathBuf::from(path)))
                        .collect(),
                    default_libraries: Vec::new(),
                }),
                "{key}={value}"
            );
        }
    }

    #[test]
    fn windows_link_inputs_that_cannot_be_read_by_their_bytes_stay_refused() {
        for (key, value) in [
            // Relative to LINK's working directory, or drive-relative.
            ("link-arg", "app.res"),
            ("link-arg", r"out\app.res"),
            ("link-arg", r"C:app.res"),
            ("link-arg", r"\w\app.res"),
            ("link-arg", "/MANIFESTINPUT:extra.manifest"),
            ("link-arg", r"/MANIFESTINPUT:C:app.xml"),
            ("link-arg", r"/MANIFESTINPUT:\app.xml"),
            ("link-arg", "/MANIFESTINPUT:"),
            ("link-arg", r"-Wl,/MANIFESTINPUT:C:\w\app.xml"),
            // Embedded quotes need parsing beyond this accepted subset.
            ("link-arg", r#""C:\out dir\app.res""#),
            ("link-arg", r#"/MANIFESTINPUT:"C:\w\Manifest.xml""#),
            // A C driver's spelling, not a LINK argument.
            ("link-arg", r"-Wl,C:\w\app.res"),
            // Spaces split `link-args` into pieces that are not paths.
            ("link-args", r"C:\out dir\app.res"),
            // An unrecognized bare input is still a file, including beside
            // an otherwise supported compiled resource.
            ("link-arg", r"C:\w\opaque.dat"),
            ("link-arg", r"C:\w\extensionless"),
            ("link-args", r"C:\w\a.res C:\w\opaque.dat"),
            // Objects/archives can name further inputs through directives or
            // thin members. Renamed containers are also checked by the hasher.
            ("link-arg", r"C:\w\extra.obj"),
            ("link-arg", r"C:\w\extra.o"),
            ("link-arg", r"C:\w\foo.lib"),
            ("link-arg", r"C:\w\foo.a"),
            ("link-args", r"C:\w\a.res C:\w\foo.lib"),
            // Inputs not merged as they are, or outputs beside the image.
            ("link-arg", r"C:\w\exports.def"),
            ("link-arg", r"C:\w\exports.exp"),
            ("link-arg", r"/DEF:C:\w\exports.def"),
            ("link-arg", r"/DEFAULTLIB:C:\w\foo.lib"),
            ("link-arg", r"/NATVIS:C:\w\types.natvis"),
            ("link-arg", r"/MANIFESTFILE:C:\w\app.exe.manifest"),
            ("link-arg", r"/PDB:C:\w\app.pdb"),
            ("link-arg", r"/IMPLIB:C:\w\app.lib"),
            ("link-arg", r"/MANIFESTINPUT=C:\w\Manifest.xml"),
            ("link-args", r"C:\w\a.res /PDBSTRIPPED:C:\w\p.pdb"),
        ] {
            assert_eq!(
                windows_link_argument_input_files(key, value),
                None,
                "{key}={value}"
            );
        }
    }

    #[test]
    fn windows_manifest_inputs_keep_their_kind_and_total_argument_order() {
        for option in ["/MANIFESTINPUT:", "-manifestinput:", "/MaNiFeStInPuT:"] {
            for path in [
                r"C:\w\app.xml",
                "C:/w/app",
                r"\\server\share\app.xml",
                r"C:\out dir\app.res",
            ] {
                assert_eq!(
                    windows_link_argument_input_files("link-arg", &format!("{option}{path}")),
                    Some(WindowsLinkArgumentInputs {
                        files: vec![WindowsLinkInput::Manifest(PathBuf::from(path))],
                        default_libraries: vec![],
                    })
                );
            }
        }
        assert_eq!(
            windows_link_argument_input_files(
                "link-args",
                r"/MANIFESTINPUT:C:\w\first.xml C:\w\app.res /DEBUG -manifestinput:C:\w\last.xml"
            ),
            Some(WindowsLinkArgumentInputs {
                files: vec![
                    WindowsLinkInput::Manifest(PathBuf::from(r"C:\w\first.xml")),
                    WindowsLinkInput::Resource(PathBuf::from(r"C:\w\app.res")),
                    WindowsLinkInput::Manifest(PathBuf::from(r"C:\w\last.xml")),
                ],
                default_libraries: vec![],
            })
        );
        assert!(
            windows_link_argument_input_files("link-args", r"/MANIFESTINPUT:C:\out dir\app.xml")
                .is_none()
        );
    }

    #[test]
    fn windows_manifest_dependency_options_stay_refused() {
        for argument in [
            "/MANIFESTDEPENDENCY:type='win32'",
            "-manifestdependency:type='win32'",
            "/MaNiFeStDePeNdEnCy=type='win32'",
            "-MANIFESTDEPENDENCY=dependency",
            "/MANIFESTDEPENDENCY",
            "-manifestdependency",
        ] {
            assert!(
                windows_link_argument_has_unmodeled_input(argument),
                "{argument}"
            );
            for carrier in ["link-arg", "link-args"] {
                assert!(
                    windows_link_argument_input_files(carrier, argument).is_none(),
                    "{carrier}={argument}"
                );
            }
            assert!(
                windows_link_argument_input_files(
                    "link-args",
                    &format!("/MANIFEST:EMBED {argument}")
                )
                .is_none(),
                "EMBED context remains unmodeled: {argument}"
            );
        }
    }

    /// LINK writes `<output>.manifest` beside the image for a side-by-side
    /// manifest; the cache stores only the image and its PDB.
    #[test]
    fn a_side_by_side_manifest_fails_closed() {
        for argument in [
            "/MANIFEST",
            "-manifest",
            "/MANIFEST:SIDEBYSIDE",
            "/manifest:",
            "/MANIFEST:EMBEDDED",
            "/MANIFEST:EMBEDjunk",
        ] {
            assert!(
                windows_link_argument_has_unmodeled_input(argument),
                "{argument}"
            );
        }
        for argument in [
            "/MANIFEST:NO",
            "/manifest:no",
            "/MANIFEST:EMBED",
            "-Manifest:Embed,ID=1",
        ] {
            assert!(
                !windows_link_argument_has_unmodeled_input(argument),
                "{argument}"
            );
        }
    }

    #[test]
    fn windows_nodefaultlib_exclusions_do_not_name_input_files() {
        for argument in [
            "/NODEFAULTLIB:libc++.lib",
            "/NODEFAULTLIB:libucrt.lib",
            "/NODEFAULTLIB:libcmt.lib",
            "-nodefaultlib:LIBCMT.LIB",
            "/NoDefaultLib=libcmt.lib",
        ] {
            assert_eq!(
                windows_link_argument_input_files("link-arg", argument),
                Some(WindowsLinkArgumentInputs::default()),
                "{argument}"
            );
            assert!(
                windows_link_argument_has_unmodeled_input(&format!("{argument} helper.lib")),
                "{argument}"
            );
        }
        for argument in [
            "NODEFAULTLIB:helper.lib",
            "/NODEFAULTLIBRARY:helper.lib",
            "/DEFAULTLIB:helper.lib",
        ] {
            assert_eq!(
                windows_link_argument_input_files("link-arg", argument),
                None,
                "{argument}"
            );
        }
    }

    #[test]
    fn windows_link_arguments_without_unhashed_files_stay_modeled() {
        // Plain options, the modeled `/LIBPATH` directory (its `.lib` name is a
        // directory, not an input), names that are not files, and a bare
        // `/WHOLEARCHIVE` that only re-scopes rustc's own inputs.
        for argument in [
            "",
            "/DEBUG",
            "/DEBUG:FULL",
            "/OPT:REF,ICF",
            "/SUBSYSTEM:WINDOWS,5.02",
            "/STACK:0x800000",
            "/INCLUDE:__foo",
            "/MANIFEST:NO",
            "/MANIFESTUAC:level='asInvoker'",
            "/NODEFAULTLIB",
            "/NODEFAULTLIB:libcmt",
            "/WHOLEARCHIVE",
            "-wholearchive",
            "/DELAYLOAD:foo.dll",
            "/PDBALTPATH:%_PDB%",
            r"/LIBPATH:C:\sdk\lib",
            r"-libpath:C:\vendor.lib\x64",
            "-Wl,/OPT:REF",
            "-fuse-ld=lld",
            "rlib",
        ] {
            assert!(
                !windows_link_argument_has_unmodeled_input(argument),
                "{argument}"
            );
        }

        // A `.lib` requested through `-l` is not a link argument at all: it is
        // resolved against the search directories and its bytes are hashed.
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("foo.lib"), b"!<arch>\nimport").unwrap();
        let hashed = hash_windows_selected_libraries(
            &[root.path().to_path_buf()],
            &[],
            &["static=foo".to_string()],
            hash_file,
        )
        .unwrap();
        assert_eq!(
            hashed.get("link:0").map(String::as_str),
            Some(hash_file(&root.path().join("foo.lib")).unwrap().as_str())
        );
    }

    #[cfg(unix)]
    #[test]
    fn unix_link_arg_inputs_find_files_and_search_dirs_in_each_shape() {
        let parse = |key: &str, value: &str| unix_link_arg_inputs(key, value).unwrap();
        let files = |key: &str, value: &str| parse(key, value).files;
        let dirs = |key: &str, value: &str| parse(key, value).dirs;
        let paths = |items: &[&str]| items.iter().map(PathBuf::from).collect::<Vec<_>>();

        assert_eq!(files("link-arg", "/b/libfoo.a"), paths(&["/b/libfoo.a"]));
        assert_eq!(
            files(
                "link-arg",
                "-Wl,--whole-archive,/b/libfoo.a,--no-whole-archive"
            ),
            paths(&["/b/libfoo.a"])
        );
        assert_eq!(
            files("link-args", "-force_load /b/libfoo.a  /b/extra.o"),
            paths(&["/b/libfoo.a", "/b/extra.o"])
        );
        assert_eq!(
            files("link-arg", "-Wl,--just-symbols=/b/syms.o"),
            paths(&["/b/syms.o"])
        );
        assert_eq!(files("link-arg", "/b/FOO.LIB"), paths(&["/b/FOO.LIB"]));
        // Plain flags carry no file.
        for value in ["-fuse-ld=lld", "--gc-sections"] {
            assert_eq!(
                parse("link-arg", value),
                LinkArgInputs::default(),
                "{value}"
            );
        }

        for (key, value) in [
            ("link-arg", "-L/d"),
            ("link-args", "-L /d"),
            ("link-arg", "-Wl,-L,/d"),
            ("link-arg", "-Wl,-L/d"),
        ] {
            assert_eq!(dirs(key, value), paths(&["/d"]), "{key}={value}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn unix_link_arg_inputs_refuse_what_they_cannot_place() {
        for (key, value) in [
            ("link-arg", "libfoo.a"),
            ("link-arg", "-Wl,-force_load,rel/libfoo.a"),
            ("link-arg", "--start-group=libfoo.a"),
            ("link-arg", "-force_load /b/libfoo.a"),
            ("link-arg", "-L"),
            ("link-arg", "-Wl,-L"),
            ("link-arg", "-Wl,-L,"),
            ("link-arg", "-L=/d"),
            ("link-arg", "-Wl,--library-path=/d"),
            ("link-args", "--library-path /d"),
            ("link-arg", "-l"),
            ("link-arg", "-Wl,-l,"),
            ("link-arg", "-Wl,--library"),
            ("link-arg", "-Wl,--library="),
            ("link-arg", "-Wl,-hidden-l"),
            ("link-arg", "-Wl,-needed-l,"),
        ] {
            assert!(
                unix_link_arg_inputs(key, value).is_err(),
                "{key}={value} must fail"
            );
        }
    }

    /// `-l` libraries a link argument names, in each spelling, for the
    /// caller to resolve.
    #[cfg(unix)]
    #[test]
    fn unix_link_arg_inputs_collect_libraries() {
        let libs = |key: &str, value: &str| unix_link_arg_inputs(key, value).unwrap().libs;
        let lib = |name: &str, verbatim| vec![(name.to_string(), verbatim)];
        assert_eq!(libs("link-arg", "-lfoo"), lib("foo", false));
        assert_eq!(libs("link-arg", "-l:libfoo.a"), lib("libfoo.a", true));
        assert_eq!(
            libs("link-arg", "-Wl,--whole-archive,-lfoo,--no-whole-archive"),
            lib("foo", false)
        );
        assert_eq!(libs("link-args", "-l foo"), lib("foo", false));
        assert_eq!(libs("link-arg", "-Wl,-l,:foo.a"), lib("foo.a", true));
        assert_eq!(libs("link-arg", "-Wl,--library=foo"), lib("foo", false));
        assert_eq!(libs("link-arg", "-Wl,--library,foo"), lib("foo", false));
        let inputs = unix_link_arg_inputs("link-args", "-lfoo /b/extra.o").unwrap();
        assert_eq!(inputs.files, [PathBuf::from("/b/extra.o")]);

        // ld64 looks the name after each of these modifiers up like `-l`.
        for modifier in [
            "hidden",
            "force",
            "needed",
            "reexport",
            "upward",
            "weak",
            "assert-weak",
            "delay",
            "merge",
        ] {
            assert_eq!(
                libs("link-arg", &format!("-Wl,-{modifier}-lfoo")),
                lib("foo", false),
                "{modifier}"
            );
        }
        assert_eq!(
            libs("link-args", "-Wl,-hidden-l:libfoo.a"),
            lib("libfoo.a", true)
        );
        assert!(libs("link-arg", "-Wl,-rpath-link,/d").is_empty());
    }

    /// The value of an option that names an output or a pattern is no input,
    /// whatever it ends in, and an input after it still counts.
    #[cfg(unix)]
    #[test]
    fn unix_link_arg_inputs_skip_output_and_pattern_values() {
        let files = |key: &str, value: &str| unix_link_arg_inputs(key, value).unwrap().files;
        for (key, value) in [
            ("link-arg", "-Wl,--exclude-libs,libssl.a"),
            ("link-arg", "-Wl,--exclude-libs=libssl.a:libcrypto.a"),
            ("link-arg", "-Wl,-exclude-libs,libssl.a"),
            ("link-arg", "-Wl,--out-implib,/abs/foo.dll.a"),
            ("link-arg", "-Wl,--out-implib=/abs/foo.dll.a"),
            ("link-arg", "-Wl,-object_path_lto,/abs/lto.o"),
            ("link-args", "-Wl,--exclude-libs libssl.a"),
            ("link-arg", "-Wl,--exclude-libs"),
        ] {
            assert!(files(key, value).is_empty(), "{key}={value}");
        }
        assert_eq!(
            files("link-arg", "-Wl,--exclude-libs=libssl.a,/b/libfoo.a"),
            [PathBuf::from("/b/libfoo.a")]
        );
        assert_eq!(
            files("link-arg", "-Wl,--exclude-libs,libssl.a,/b/libfoo.a"),
            [PathBuf::from("/b/libfoo.a")]
        );
        assert!(!takes_non_input_value("exclude-libs"), "an operand");
        assert!(!takes_non_input_value("--whole-archive"));
    }

    #[test]
    fn banner_memo_key_folds_tool_bytes_path_and_environment() {
        let dir = tempfile::tempdir().unwrap();
        let link = placed(dir.path(), "link.exe");
        let digest = probe_memo::file_digest(&link).unwrap();
        let environment: Vec<(OsString, OsString)> = vec![("LIB".into(), "C:\\libs".into())];

        let base = banner_memo_key(WindowsTool::Link, &link, &digest, &environment);
        assert_eq!(
            base,
            banner_memo_key(WindowsTool::Link, &link, &digest, &environment)
        );
        assert_ne!(
            base,
            banner_memo_key(WindowsTool::LldLink, &link, &digest, &environment)
        );
        assert_ne!(
            base,
            banner_memo_key(WindowsTool::Link, &link, "other-bytes", &environment)
        );
        assert_ne!(
            base,
            banner_memo_key(
                WindowsTool::Link,
                &dir.path().join("x.exe"),
                &digest,
                &environment
            )
        );
        assert_ne!(
            base,
            banner_memo_key(WindowsTool::Link, &link, &digest, &[])
        );
        let split: Vec<(OsString, OsString)> = vec![("LI".into(), "BC:\\libs".into())];
        assert_ne!(
            base,
            banner_memo_key(WindowsTool::Link, &link, &digest, &split),
            "field boundaries are part of the key"
        );

        let memo_dir = dir.path().join("memo");
        let (path, key) = banner_memo(&memo_dir, WindowsTool::Cl, &link, &digest, &[]);
        assert_eq!(key, banner_memo_key(WindowsTool::Cl, &link, &digest, &[]));
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        assert_eq!(name, format!("msvc-banner-{}.txt", &key[..16]));
        assert_eq!(path.parent(), Some(memo_dir.as_path()));
    }

    /// A memoised banner is served without running the tool; only a
    /// validated banner is written; the memo follows the tool's bytes.
    #[cfg(unix)]
    #[test]
    fn run_windows_tool_serves_and_fills_the_banner_memo() {
        let _lock = process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let memo_dir = dir.path().join("memo");
        let run = |tool: WindowsTool, path: &Path, environment: &[(OsString, OsString)]| {
            run_windows_tool_in(Some(&memo_dir), tool, path, environment)
        };
        let write_tool = |name: &str, banner: &str| {
            let path = dir.path().join(name);
            kache_fs::testutil::write_executable(&path, format!("#!/bin/sh\necho '{banner}'\n"));
            path
        };
        let environment: Vec<(OsString, OsString)> = vec![("KACHE_TEST_MEMO".into(), "1".into())];
        let memo_for = |path: &Path| {
            banner_memo(
                &memo_dir,
                WindowsTool::Link,
                path,
                &probe_memo::file_digest(path).unwrap(),
                &environment,
            )
        };

        // A tool whose banner never validates runs every time and leaves no memo.
        let broken = write_tool("broken-link.exe", "not a linker");
        let (broken_memo, _) = memo_for(&broken);
        let _ = std::fs::remove_file(&broken_memo);
        assert!(run(WindowsTool::Link, &broken, &environment).is_err());
        assert!(!broken_memo.exists(), "a failed probe must not be memoised");

        // A valid banner is memoised, and the memo answers while the bytes match.
        let link = write_tool("link.exe", LINK_BANNER);
        let (memo, key) = memo_for(&link);
        let _ = std::fs::remove_file(&memo);
        assert_eq!(
            run(WindowsTool::Link, &link, &environment).unwrap(),
            LINK_BANNER
        );
        assert!(
            memo.exists(),
            "a validated banner is written to {}",
            memo.display()
        );

        let served = "Microsoft (R) Incremental Linker Version 99.0.0.0";
        probe_memo::write_verified(&memo, &key, &format!("{served}\n"));
        assert_eq!(
            run(WindowsTool::Link, &link, &environment).unwrap(),
            served,
            "the memo answers instead of the tool"
        );

        // Replacing the tool's bytes (same length) is a different key: the
        // tool runs, and the old memo is left alone.
        let replaced = "Microsoft (R) Incremental Linker Version 14.44.35208.0";
        assert_eq!(replaced.len(), LINK_BANNER.len());
        write_tool("link.exe", replaced);
        let (memo_after, _) = memo_for(&link);
        assert_ne!(memo_after, memo);
        let _ = std::fs::remove_file(&memo_after);
        assert_eq!(
            run(WindowsTool::Link, &link, &environment).unwrap(),
            replaced
        );
        assert!(memo_after.exists());
        assert_eq!(
            probe_memo::read_verified(&memo, &key).unwrap().trim(),
            served,
            "the previous binary's memo is untouched"
        );

        // lld-link is probed fresh every time: a launcher's bytes do not
        // determine its banner.
        let lld = write_tool("lld-link.exe", LLD_LINK_BANNER);
        let (lld_memo, _) = banner_memo(
            &memo_dir,
            WindowsTool::LldLink,
            &lld,
            &probe_memo::file_digest(&lld).unwrap(),
            &environment,
        );
        let _ = std::fs::remove_file(&lld_memo);
        assert_eq!(
            run(WindowsTool::LldLink, &lld, &environment).unwrap(),
            LLD_LINK_BANNER
        );
        assert!(!lld_memo.exists(), "lld-link banners are never memoised");
        assert!(memoises_banner(WindowsTool::Link));
        assert!(memoises_banner(WindowsTool::Cl));
        assert!(!memoises_banner(WindowsTool::LldLink));

        // A memo that no longer validates is ignored and refilled from the tool.
        let (memo, key) = memo_for(&link);
        probe_memo::write_verified(&memo, &key, "garbage\n");
        assert_eq!(
            run(WindowsTool::Link, &link, &environment).unwrap(),
            replaced
        );
        assert_eq!(
            probe_memo::read_verified(&memo, &key).unwrap().trim(),
            replaced
        );
        // Without a memo directory nothing is read or written.
        let entries = || std::fs::read_dir(&memo_dir).unwrap().count();
        let before = entries();
        assert_eq!(
            run_windows_tool_in(None, WindowsTool::Link, &link, &environment).unwrap(),
            replaced
        );
        assert_eq!(entries(), before);
        let _ = (memo, memo_after);
    }

    #[cfg(unix)]
    #[test]
    fn warm_windows_banner_reuses_guarded_file_hashes() {
        let _lock = process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let memo = dir.path().join("memo");
        let db = dir.path().join("index.db");
        let env = InvocationEnv::capture();
        for (tool, name, banner) in [
            (WindowsTool::Link, "link.exe", LINK_BANNER.to_string()),
            (WindowsTool::Cl, "cl.exe", compiler_banner("x64")),
            (
                WindowsTool::LldLink,
                "lib/rustlib/x86_64-pc-windows-msvc/bin/rust-lld.exe",
                "LLD 19.1.35207".to_string(),
            ),
        ] {
            let path = dir.path().join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let script = |banner: &str| {
                // Exceed the persistent-hash threshold without starting a
                // real MSVC tool. A warm banner must not reread these bytes.
                format!(
                    "#!/bin/sh\nprintf '%s\\n' '{banner}'\n#{}\n",
                    "x".repeat(1 << 20)
                )
            };
            kache_fs::testutil::write_executable(&path, script(&banner));
            let cold = crate::cache_key::FileHasher::persistent(&db);
            let run = |hasher: &crate::cache_key::FileHasher<'_>| {
                run_windows_tool_in_for(Some(&memo), tool, &path, &[], &env, &|path| {
                    hasher.hash(path)
                })
                .unwrap()
            };
            assert_eq!(run(&cold), banner);
            assert!(cold.stats().bytes_hashed >= 1 << 20);
            cold.flush_memo_as_if_settled();

            let warm = crate::cache_key::FileHasher::persistent(&db);
            assert_eq!(run(&warm), banner);
            assert_eq!(warm.stats().bytes_hashed, 0);
            assert_eq!(warm.stats().cache_hits, 1);

            // A same-length replacement with the old mtime must still be
            // hashed and probed, using the changed inode/change-time proof.
            let previous_mtime =
                filetime::FileTime::from_last_modification_time(&std::fs::metadata(&path).unwrap());
            let replacement = banner.replace("35207", "35208");
            assert_ne!(replacement, banner);
            assert_eq!(replacement.len(), banner.len());
            kache_fs::testutil::write_executable(&path, script(&replacement));
            filetime::set_file_mtime(&path, previous_mtime).unwrap();
            let changed = crate::cache_key::FileHasher::persistent(&db);
            assert_eq!(run(&changed), replacement);
            assert!(changed.stats().bytes_hashed >= 1 << 20);
        }
    }

    #[cfg(unix)]
    #[test]
    fn windows_banner_does_not_memoise_a_tool_changed_by_its_probe() {
        let _lock = process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let memo = dir.path().join("memo");
        let path = dir.path().join("link.exe");
        kache_fs::testutil::write_executable(
            &path,
            format!(
                "#!/bin/sh\nprintf '%s\\n' '{LINK_BANNER}'\nprintf '\\n#changed\\n' >> \"$0\"\n#{}\n",
                "x".repeat(1 << 20)
            ),
        );
        let before = probe_memo::file_digest(&path).unwrap();
        let (memo_path, _) = banner_memo(&memo, WindowsTool::Link, &path, &before, &[]);
        let hasher = crate::cache_key::FileHasher::persistent(&dir.path().join("index.db"));
        assert_eq!(hasher.hash(&path).unwrap(), before);
        hasher.flush_memo_as_if_settled();
        assert_eq!(
            run_windows_tool_in_for(
                Some(&memo),
                WindowsTool::Link,
                &path,
                &[],
                &InvocationEnv::capture(),
                &|path| hasher.hash(path),
            )
            .unwrap(),
            LINK_BANNER
        );
        assert_eq!(
            hasher.stats().cache_hits,
            1,
            "the pre-probe digest was memoised"
        );
        assert_ne!(probe_memo::file_digest(&path).unwrap(), before);
        assert!(
            !memo_path.exists(),
            "a changed tool must not publish its banner"
        );
    }

    #[cfg(unix)]
    #[test]
    fn windows_banner_can_run_when_its_hash_is_unavailable() {
        let _lock = process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("link.exe");
        kache_fs::testutil::write_executable(
            &path,
            format!("#!/bin/sh\nprintf '%s\\n' '{LINK_BANNER}'\n"),
        );
        let memo = dir.path().join("memo");
        let hash_calls = std::cell::Cell::new(0);
        let failed_hash = |_: &Path| {
            hash_calls.set(hash_calls.get() + 1);
            anyhow::bail!("test hash unavailable")
        };
        for _ in 0..2 {
            assert_eq!(
                run_windows_tool_in_for(
                    Some(&memo),
                    WindowsTool::Link,
                    &path,
                    &[],
                    &InvocationEnv::capture(),
                    &failed_hash,
                )
                .unwrap(),
                LINK_BANNER
            );
        }
        assert_eq!(hash_calls.get(), 2);
        assert!(!memo.exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_driver_lists_its_absolute_search_directories_once() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("driver-calls");
        let driver = dir.path().join("cc");
        kache_fs::testutil::write_executable(
            &driver,
            format!(
                "#!/bin/sh\necho x >> '{}'\nprintf 'install: /x\\nprograms: =/p\\nlibraries: =/l:.:/m\\n'\n",
                log.display()
            ),
        );
        let env = InvocationEnv::capture();
        let search = DriverSearch::default();
        let listed = |line: &str| search.directories(&driver, line, &env);
        assert_eq!(listed("libraries:"), ["/l", "/m"].map(PathBuf::from));
        assert_eq!(listed("programs:"), ["/p"].map(PathBuf::from));
        assert_eq!(driver_calls(&log), 1);

        let failing = dir.path().join("failing");
        kache_fs::testutil::write_executable(&failing, "#!/bin/sh\necho 'libraries: =/'; exit 1\n");
        for driver in [&failing, &dir.path().join("absent")] {
            let search = DriverSearch::default();
            assert!(search.directories(driver, "libraries:", &env).is_empty());
        }
    }
}
