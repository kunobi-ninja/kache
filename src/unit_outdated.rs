//! Build units no build can use while the lockfile stays as it is.
//!
//! Bumping a dependency leaves the old version's units in the target
//! directory, and every unit built on them: each package that depends on it,
//! workspace crates included, gets a new unit hash too. Cargo uses the old
//! units again only if the old `Cargo.lock` comes back. [`prune`] removes
//! them once a build has run against the current lockfile, instead of
//! leaving them to unused-unit cleanup ([`crate::unit_prune`]).
//!
//! It reads what Cargo and rustc write:
//!
//! - A registry unit's version comes from its compiler dep-info, which names
//!   the package's sources under
//!   `<CARGO_HOME>/registry/src/<index>/<name>-<version>/`. A unit whose
//!   dep-info names no registry source (a path or git package, a build
//!   script's run) has no version, and is never outdated by itself.
//! - What each unit was built on: every fingerprint JSON lists the
//!   fingerprint hash of each dependency, and a unit's fingerprint directory
//!   holds its own hash in a file named after its JSON.
//!
//! A registry unit is outdated when no package in `Cargo.lock` has its name
//! and version, and so is every unit built on an outdated one. Nothing is
//! judged:
//!
//! - unless the target directory is `<workspace>/target` beside the
//!   lockfile: a directory several workspaces share can hold units another
//!   lockfile uses;
//! - when a unit that stays belongs to a package the lockfile does not name,
//!   which another lockfile built, or a workspace member since removed
//!   until unused-unit cleanup takes it;
//! - until a successful build has written a fingerprint since the lockfile
//!   last changed, so a short checkout of another branch removes nothing,
//!   and while the lockfile changes during the judgement;
//! - in a target directory that builds the standard library
//!   (`-Zbuild-std`), whose registry dependencies come from the toolchain's
//!   own lockfile;
//! - on a filesystem that is not local, where Cargo does not lock build
//!   directories;
//! - while a build holds the profile or a command through kache uses the
//!   target directory.
//!
//! A unit removed here that is needed again, once the old lockfile is back,
//! is restored from the cache or compiled again.

use std::collections::{BTreeSet, HashMap};
use std::path::{Component, Path, PathBuf};
use std::time::{Instant, SystemTime};

use crate::unit_prune::{self, Outputs, Pruned, Unit};

/// Bytes of a dep-info file read for its first rule.
const DEP_INFO_BYTES: u64 = 1 << 20;

/// Packages of the standard library's own workspace. A target directory
/// holding any of them builds it from source, and its host profile may hold
/// that build's registry dependencies too.
const STD_PACKAGES: [&str; 4] = ["core", "std", "alloc", "rustc-std-workspace-core"];

/// Remove the outdated units of `target_dir`, built for the workspace at
/// `workspace_root`; see the module documentation. `cache_dir` holds kache's
/// leases on target directories.
pub(crate) fn prune(cache_dir: &Path, target_dir: &Path, workspace_root: &Path) -> Pruned {
    let mut pruned = Pruned::default();
    let Some(lockfile) = own_lockfile(target_dir, workspace_root) else {
        return pruned;
    };
    if crate::target_processes::ActivePrograms::default().uses(target_dir) {
        return pruned;
    }
    // Cargo does not lock build directories on a network filesystem.
    let local = matches!(
        crate::cache_fs::classify(&crate::cache_fs::probe(target_dir)),
        crate::cache_fs::CacheFsVerdict::Local
    );
    if !local {
        return pruned;
    }
    let Ok(Some(_reservation)) = crate::target_use::try_exclusive(cache_dir, target_dir) else {
        return pruned;
    };
    let profiles = unit_prune::profiles(target_dir);
    // Judged only once every profile is held: a dependency edge can cross
    // profiles, as a cross build's units use host build scripts.
    let Some(_held) = hold(&profiles) else {
        return pruned;
    };
    let Some((judged_by, units)) = outdated(&profiles, &lockfile) else {
        return pruned;
    };
    // Cargo takes no profile lock to rewrite the lockfile: `cargo update`
    // or a checkout during the judgement makes it stale.
    if LockStamp::of(&lockfile) != Some(judged_by) {
        return pruned;
    }
    for (parts, bytes) in units {
        if unit_prune::remove(&parts).is_ok() {
            pruned.units += 1;
            pruned.bytes += bytes;
        }
    }
    pruned
}

/// Cargo's locks on every one of `profiles`, `None` while a build holds one.
fn hold(profiles: &[PathBuf]) -> Option<Vec<unit_prune::Held>> {
    profiles
        .iter()
        .map(|profile| unit_prune::hold(profile))
        .collect()
}

/// What [`prune`] would remove, which is nothing while a build holds a
/// profile. Removes nothing, but takes Cargo's locks as `prune` does:
/// [`read_unseen`] could undo a build's read otherwise.
pub(crate) fn preview(target_dir: &Path, workspace_root: &Path) -> Pruned {
    let mut pruned = Pruned::default();
    let Some(lockfile) = own_lockfile(target_dir, workspace_root) else {
        return pruned;
    };
    if crate::target_processes::ActivePrograms::default().uses(target_dir) {
        return pruned;
    }
    let profiles = unit_prune::profiles(target_dir);
    let Some(_held) = hold(&profiles) else {
        return pruned;
    };
    let units = outdated(&profiles, &lockfile).map(|(_, units)| units);
    for (_, bytes) in units.into_iter().flatten() {
        pruned.units += 1;
        pruned.bytes += bytes;
    }
    pruned
}

/// The `Cargo.lock` that decides `target_dir`: the one beside it, when it is
/// the `target` directory of the workspace at `workspace_root` or one of its
/// ancestors. `None` when part of `target_dir` is linked elsewhere, where
/// other lockfiles may build.
fn own_lockfile(target_dir: &Path, workspace_root: &Path) -> Option<PathBuf> {
    if unit_prune::links_elsewhere(target_dir) {
        return None;
    }
    let target = std::path::absolute(target_dir).ok()?;
    let workspace = std::path::absolute(workspace_root).ok()?;
    if target.file_name()? != "target" {
        return None;
    }
    let root = target.parent()?;
    let lockfile = root.join("Cargo.lock");
    (workspace.starts_with(root) && lockfile.is_file() && root.join("Cargo.toml").is_file())
        .then_some(lockfile)
}

/// Each package name and version a lockfile lists, `None` when it cannot be
/// read or lists none.
fn locked_packages(lockfile: &str) -> Option<BTreeSet<(String, String)>> {
    let lock = lockfile.parse::<toml::Table>().ok()?;
    let locked: BTreeSet<_> = lock
        .get("package")?
        .as_array()?
        .iter()
        .filter_map(|package| {
            let name = package.get("name")?.as_str()?;
            let version = package.get("version")?.as_str()?;
            Some((name.to_owned(), version.to_owned()))
        })
        .collect();
    (!locked.is_empty()).then_some(locked)
}

/// When and how large a lockfile was, to tell whether it changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LockStamp {
    modified: SystemTime,
    len: u64,
}

impl LockStamp {
    fn of(path: &Path) -> Option<LockStamp> {
        let metadata = std::fs::metadata(path).ok()?;
        Some(LockStamp {
            modified: metadata.modified().ok()?,
            len: metadata.len(),
        })
    }
}

/// A unit's parts, fingerprint first, and their bytes.
type Removal = (Vec<PathBuf>, u64);

/// One target a fingerprint directory records: a `<kind>-<name>.json` and
/// the hash file beside it.
struct Target {
    /// The hash its file holds, when readable.
    hash: Option<String>,
    /// The fingerprint hashes of what it was built on.
    deps: Vec<String>,
}

/// One unit, as far as the judgement needs it.
struct Judged {
    unit: Unit,
    targets: Vec<Target>,
    /// When Cargo last wrote one of its hash files, which it does only after
    /// a successful build.
    built: Option<SystemTime>,
}

/// The lockfile as judged, and the parts and bytes of every outdated unit of
/// `profiles` given that `lockfile`; `None` when a rule above keeps them all.
fn outdated(profiles: &[PathBuf], lockfile: &Path) -> Option<(LockStamp, Vec<Removal>)> {
    let stamp = LockStamp::of(lockfile)?;
    let text = std::fs::read_to_string(lockfile).ok()?;
    // A lockfile Cargo was rewriting while it was read may parse as a prefix
    // of itself.
    if LockStamp::of(lockfile) != Some(stamp) {
        return None;
    }
    let locked = locked_packages(&text)?;
    let mut judged = Vec::new();
    let mut outputs = Vec::new();
    for profile in profiles {
        let profile_outputs = unit_prune::outputs(profile);
        for unit in unit_prune::units(profile) {
            if STD_PACKAGES.contains(&package(&unit).as_str()) {
                return None;
            }
            judged.push((judge(unit), outputs.len()));
        }
        outputs.push(profile_outputs);
    }
    // A lockfile written after every fingerprint has not been built yet.
    let built_since = judged
        .iter()
        .filter_map(|(unit, _)| unit.built)
        .any(|built| built > stamp.modified);
    if !built_since {
        return None;
    }
    let stale = stale(&judged, &outputs, &locked, || Some(()))?;
    // A unit that stays but belongs to a package the lockfile does not name
    // came from another lockfile, as a crate with its own `Cargo.lock` built
    // into this directory does. Its registry units would look outdated here.
    let names: BTreeSet<&str> = locked.iter().map(|(name, _)| name.as_str()).collect();
    let foreign = judged
        .iter()
        .zip(&stale)
        .any(|((unit, _), stale)| !stale && !names.contains(package(&unit.unit).as_str()));
    if foreign {
        return None;
    }
    let units = judged
        .iter()
        .zip(stale)
        .filter(|(_, stale)| *stale)
        .map(|((unit, profile), _)| {
            let parts = unit.unit.parts(&outputs[*profile]);
            let bytes = parts.iter().map(|part| unit_prune::size(part)).sum();
            (parts, bytes)
        })
        .collect();
    Some((stamp, units))
}

/// For each of `judged`, whether no build against `locked` can use it: a
/// registry unit of a version `locked` does not list, or a unit built on one.
/// Stop without partial results if `check` returns `None`.
fn stale(
    judged: &[(Judged, usize)],
    outputs: &[Outputs],
    locked: &BTreeSet<(String, String)>,
    mut check: impl FnMut() -> Option<()>,
) -> Option<Vec<bool>> {
    let mut by_hash: HashMap<&str, Vec<usize>> = HashMap::new();
    for (at, (unit, _)) in judged.iter().enumerate() {
        check()?;
        for hash in unit
            .targets
            .iter()
            .filter_map(|target| target.hash.as_deref())
        {
            by_hash.entry(hash).or_default().push(at);
        }
    }
    let mut stale: Vec<bool> = judged
        .iter()
        .map(|(unit, profile)| {
            check()?;
            let name = package(&unit.unit);
            Some(
                registry_version(&unit.unit, &outputs[*profile], &name)
                    .is_some_and(|version| !locked.contains(&(name, version))),
            )
        })
        .collect::<Option<_>>()?;
    // Everything built on an outdated unit is outdated too: a unit goes when
    // each target it records was built on one. A hash several units hold is
    // outdated only when all of them are.
    // Each round that changes anything marks at least one more unit, so
    // there are at most as many rounds as units.
    for _ in 0..judged.len() {
        let mut changed = false;
        for (at, (unit, _)) in judged.iter().enumerate() {
            check()?;
            if stale[at] || unit.targets.is_empty() {
                continue;
            }
            let on_stale = unit.targets.iter().all(|target| {
                target.deps.iter().any(|dep| {
                    by_hash
                        .get(dep.as_str())
                        .is_some_and(|units| units.iter().all(|&built_on| stale[built_on]))
                })
            });
            if on_stale {
                stale[at] = true;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    Some(stale)
}

/// The units of `profile` that no build against `lockfile` can use, named by
/// package and unit hash; see [`stale`]. Nothing when the lockfile lists no
/// package, and `None` on timeout or cancellation. Removes nothing and takes no
/// lock: the caller keeps builds out of `profile`, as [`read_unseen`] needs.
pub(crate) fn unusable(
    profile: &Path,
    lockfile: &str,
    deadline: Instant,
) -> Option<BTreeSet<(String, String)>> {
    let check = || {
        let stop = Instant::now() >= deadline || crate::invocation::process::check().is_err();
        (!stop).then_some(())
    };
    check()?;
    let Some(locked) = locked_packages(lockfile) else {
        return Some(BTreeSet::new());
    };
    check()?;
    let outputs = [unit_prune::outputs(profile)];
    check()?;
    let units = unit_prune::units(profile);
    check()?;
    let mut judged = Vec::new();
    for unit in units {
        check()?;
        judged.push((judge(unit), 0));
    }
    let stale = stale(&judged, &outputs, &locked, check)?;
    Some(
        stale
            .into_iter()
            .zip(&judged)
            .filter(|(stale, _)| *stale)
            .map(|(_, (judged, _))| named(&judged.unit))
            .collect(),
    )
}

/// Read a fingerprint file and put its access time back: a moved one tells
/// [`crate::unit_prune`] that a build used the unit. Only for files whose
/// profile is held, so no build reads them meanwhile.
fn read_unseen(file: &Path) -> Option<String> {
    let metadata = std::fs::metadata(file).ok()?;
    let text = std::fs::read_to_string(file).ok();
    let accessed = filetime::FileTime::from_last_access_time(&metadata);
    let _ = filetime::set_file_atime(file, accessed);
    text
}

/// Read `unit`'s fingerprint: each target it records, and when Cargo last
/// wrote a hash file there. An unreadable file adds nothing.
fn judge(unit: Unit) -> Judged {
    let fingerprint = unit.fingerprint();
    let mut targets = Vec::new();
    let mut built = None;
    for file in unit_prune::entries(&fingerprint) {
        let name = file_name(&file);
        let Some(stem) = name.strip_suffix(".json") else {
            continue;
        };
        let hash_file = fingerprint.join(stem);
        let hash = read_unseen(&hash_file).and_then(|hash| {
            let hash = hash.trim();
            (hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
                .then(|| hash.to_ascii_lowercase())
        });
        if hash.is_some() {
            built = built.max(modified(&hash_file));
        }
        let deps = read_unseen(&file)
            .and_then(|json| serde_json::from_str::<serde_json::Value>(&json).ok())
            .map(|value| {
                value["deps"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|dep| dep.as_array()?.last()?.as_u64())
                    .map(fingerprint_hex)
                    .collect()
            })
            .unwrap_or_default();
        targets.push(Target { hash, deps });
    }
    Judged {
        unit,
        targets,
        built,
    }
}

/// A fingerprint hash as Cargo writes it to a fingerprint file: the bytes of
/// the number, least significant first, in hex.
fn fingerprint_hex(hash: u64) -> String {
    hash.to_le_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The registry version of `package` that `unit` was compiled from, read from
/// its compiler dep-info. `None` for a unit with no dep-info, or one naming
/// no registry source of `package`, or more than one version of it.
fn registry_version(unit: &Unit, outputs: &Outputs, package: &str) -> Option<String> {
    let mut versions = BTreeSet::new();
    for dep_info in dep_infos(unit, outputs) {
        let Some(rule) = first_rule(&dep_info) else {
            continue;
        };
        for path in rule.split_whitespace() {
            if let Some(version) = registry_source_version(Path::new(path), package) {
                versions.insert(version);
            }
        }
    }
    let mut versions = versions.into_iter();
    let version = versions.next()?;
    versions.next().is_none().then_some(version)
}

/// The compiler dep-info files of `unit`: rustc writes `<crate>-<hash>.d`
/// beside the unit's outputs, in `out/` in the per-unit layout, in `deps/`,
/// `examples/` or the build script's directory in the shared one.
fn dep_infos(unit: &Unit, outputs: &Outputs) -> Vec<PathBuf> {
    let candidates = match unit {
        // A build script's run keeps its `OUT_DIR` in `out/`, where native
        // compilers write depfiles of their own.
        Unit::PerUnit { dir } => {
            let suffix = format!("-{}.d", file_name(dir));
            unit_prune::entries(&dir.join("out"))
                .into_iter()
                .filter(|path| {
                    let name = file_name(path);
                    name.ends_with(&suffix) || name.starts_with("build_script_")
                })
                .collect()
        }
        Unit::Shared {
            profile,
            package,
            hash,
        } => {
            let mut files =
                unit_prune::entries(&profile.join("build").join(format!("{package}-{hash}")));
            files.extend(unit.parts(outputs));
            files
        }
    };
    candidates
        .into_iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "d") && path.is_file())
        .collect()
}

/// The first rule of a Make-style dep-info file: its first line, with any
/// escaped line breaks joined.
fn first_rule(path: &Path) -> Option<String> {
    use std::io::Read;
    let mut text = String::new();
    std::fs::File::open(path)
        .ok()?
        .take(DEP_INFO_BYTES)
        .read_to_string(&mut text)
        .ok()?;
    let mut rule = String::new();
    for line in text.lines() {
        match line.strip_suffix('\\') {
            Some(continued) => rule.push_str(continued),
            None => {
                rule.push_str(line);
                break;
            }
        }
    }
    Some(rule)
}

/// The version in a registry source path of `package`:
/// `…/registry/src/<index>/<package>-<version>/…` gives `<version>`.
fn registry_source_version(path: &Path, package: &str) -> Option<String> {
    let names: Vec<&str> = path
        .components()
        .filter_map(|component| match component {
            Component::Normal(name) => name.to_str(),
            _ => None,
        })
        .collect();
    names.windows(4).find_map(|window| {
        let [registry, src, _index, dir] = window else {
            return None;
        };
        if *registry != "registry" || *src != "src" {
            return None;
        }
        let version = dir.strip_prefix(package)?.strip_prefix('-')?;
        semver::Version::parse(version).ok()?;
        Some(version.to_owned())
    })
}

/// The package that built `unit` and its unit hash, as its directory names
/// them.
fn named(unit: &Unit) -> (String, String) {
    match unit {
        Unit::Shared { hash, .. } => (package(unit), hash.clone()),
        Unit::PerUnit { dir } => (package(unit), file_name(dir)),
    }
}

/// The package that built `unit`, as its directory names it.
fn package(unit: &Unit) -> String {
    match unit {
        Unit::Shared { package, .. } => package.clone(),
        Unit::PerUnit { dir } => dir.parent().map(file_name).unwrap_or_default(),
    }
}

fn modified(path: &Path) -> Option<SystemTime> {
    std::fs::metadata(path).and_then(|m| m.modified()).ok()
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

#[cfg(test)]
pub(crate) mod tests;
