//! Leftovers: text a build script wrote under `OUT_DIR` that names the
//! directory beside paths no root maps.
//!
//! A configure step leaves a `Makefile`, a `config.status` and a log that
//! spell `OUT_DIR` next to `/usr/bin/cc`. Kache cannot tell whether such a
//! path follows the checkout (a vendored tree beside it does), so it cannot
//! promise the file reads the same in another target directory, and a run is
//! bound to its `OUT_DIR` by every file like that. Most of them are never
//! opened again.
//!
//! A leftover is stored with its roots as placeholders and binds nothing
//! until something reads it. Later reads pass two places kache already keys:
//! the files a rustc key folded (the sources rustc reported and the native
//! archives it links) and the trees a `links` package hands to its
//! dependents' build scripts through `DEP_*`. [`observe`] is called at both.
//! The first read of a leftover marks its Cargo unit, and from then on the
//! unit's runs are keyed on the roots its leftovers spell, as they were
//! before leftovers existed. A reader that would open a leftover kache
//! relocated, restored from a run not keyed on those roots, is stopped:
//! only the script can say what that file holds in this directory.
//!
//! The list of a unit's leftovers lives beside its `OUT_DIR`, so `cargo
//! clean -p` removes it with the files it describes. The mark lives in the
//! cache directory, named by the unit, which is the same in every checkout.

use anyhow::{Context as _, Result};
use std::path::{Path, PathBuf};

/// Beside `OUT_DIR`: the leftovers in it and where they came from.
const RECORD: &str = ".kache-leftovers";
/// Under the cache directory: one empty file per unit whose leftovers are
/// read, beside the hermetic consumer marks.
const READ_DIR: &str = "out-dirs/read-leftovers";
const RECORD_VERSION: u32 = 1;

/// Whether the leftovers in an `OUT_DIR` are what the script writes there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Origin {
    /// The script ran here and wrote them, or kache restored a run that was
    /// keyed on the roots they name.
    Own,
    /// Kache restored a run that was not keyed on those roots, and wrote
    /// the leftovers back with this directory's.
    Relocated,
}

impl Origin {
    /// Of the leftovers a restore writes, given what its key was computed
    /// with: a key that saw readers holds the roots.
    pub(super) fn restored(readers: Readers) -> Self {
        match readers {
            Readers::Seen => Self::Own,
            Readers::Unseen => Self::Relocated,
        }
    }
}

/// Whether anything is known to read a unit's leftovers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Readers {
    Unseen,
    Seen,
}

#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Record {
    version: u32,
    /// Cargo's `<package>-<hash>` for the unit, which names its mark.
    unit: String,
    package: String,
    origin: Origin,
    /// Relative to `OUT_DIR`, with `/` separators.
    files: Vec<String>,
}

/// A reader was about to open a relocated leftover.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RelocatedLeftoverRead {
    file: PathBuf,
    package: String,
}

impl std::fmt::Display for RelocatedLeftoverRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} was restored from a build-script run of {} in another directory, and kache cannot tell that its paths hold here; run `cargo clean -p {}` and rebuild",
            self.file.display(),
            self.package,
            self.package
        )
    }
}

impl std::error::Error for RelocatedLeftoverRead {}

/// Context on every error of [`observe_key_inputs`]: the compile whose key
/// folded the leftover must not run, cached or not.
#[derive(Debug)]
pub(crate) struct CompileStopped;

impl std::fmt::Display for CompileStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("this compile reads a build-script leftover and cannot go on")
    }
}

impl std::error::Error for CompileStopped {}

fn record_path(out_dir: &Path) -> Option<PathBuf> {
    Some(out_dir.parent()?.join(RECORD))
}

fn origin(out_dir: &Path) -> Option<Origin> {
    read_record(&record_path(out_dir)?).map(|record| record.origin)
}

/// A script rerun may reuse its own files. Clear relocated files before
/// removing the record that identifies them.
pub(super) fn prepare_rerun(out_dir: &Path) -> Result<()> {
    if origin(out_dir) == Some(Origin::Relocated) {
        super::clear_directory(out_dir)?;
    }
    forget(out_dir).map(drop)
}

/// A compile using restored leftovers must check its inputs before it starts
/// a full speculative compile or announces metadata.
pub(crate) fn has_relocated_out_dir(env: &crate::invocation::InvocationEnv) -> bool {
    env.var_os("OUT_DIR")
        .and_then(|path| env.resolve(Path::new(&path)))
        .and_then(|path| origin(&path))
        == Some(Origin::Relocated)
}

fn mark_path(cache_dir: &Path, unit: &str) -> PathBuf {
    cache_dir.join(READ_DIR).join(unit)
}

/// Whether a reader of this unit's leftovers has been seen.
pub(super) fn readers(cache_dir: &Path, unit: &str) -> Readers {
    if mark_path(cache_dir, unit).is_file() {
        Readers::Seen
    } else {
        Readers::Unseen
    }
}

/// Note what `out_dir` holds after a run or a restore. With no leftovers the
/// note of an earlier run is removed.
pub(super) fn note(
    out_dir: &Path,
    unit: &str,
    package: &str,
    origin: Origin,
    files: Vec<String>,
) -> Result<()> {
    if files.is_empty() {
        return forget(out_dir).map(drop);
    }
    let path = record_path(out_dir).ok_or_else(|| anyhow::anyhow!("OUT_DIR has no parent"))?;
    let record = Record {
        version: RECORD_VERSION,
        unit: unit.to_string(),
        package: package.to_string(),
        origin,
        files,
    };
    kache_store::atomic::atomic_replace_deferrable(&path, &serde_json::to_vec(&record)?, false)?;
    Ok(())
}

/// Before anything writes into `out_dir`: what an earlier run noted no
/// longer describes it. Returns where the leftovers it noted came from.
pub(super) fn forget(out_dir: &Path) -> Result<Option<Origin>> {
    let Some(path) = record_path(out_dir) else {
        return Ok(None);
    };
    let origin = read_record(&path).map(|record| record.origin);
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
        _ => Ok(origin),
    }
}

fn read_record(path: &Path) -> Option<Record> {
    let record: Record = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
    let out_dir = path.parent()?.join("out");
    (record.version == RECORD_VERSION
        && crate::cargo_layout::out_dir_unit_name(&out_dir, &record.package).as_ref()
            == Some(&record.unit)
        && record
            .files
            .iter()
            .all(|name| super::checked_relative(name).is_ok()))
    .then_some(record)
}

/// The `OUT_DIR` at or above `path` that has a note, with the note.
fn noted(path: &Path) -> Option<(&Path, Record)> {
    path.ancestors()
        .filter(|ancestor| ancestor.file_name().is_some_and(|name| name == "out"))
        .find_map(|out_dir| Some((out_dir, read_record(&record_path(out_dir)?)?)))
}

fn mark(cache_dir: &Path, unit: &str) -> std::io::Result<()> {
    let mark = mark_path(cache_dir, unit);
    crate::out_dir_alias::create_private_dir_all(mark.parent().expect("a mark has a parent"))?;
    match std::fs::File::create_new(&mark) {
        Err(error) if !mark.is_file() => Err(error),
        _ => Ok(()),
    }
}

/// `paths` are about to be read: files, or trees handed to a build script.
/// Every unit whose leftover lies at or below one of them is marked as read.
/// An error names the first such leftover that is relocated; the caller
/// must then stop the reader. A mark that cannot be written stops it
/// too: the next run in another checkout would not know about this reader.
pub(crate) fn observe<'a>(
    cache_dir: &Path,
    paths: impl IntoIterator<Item = &'a Path>,
) -> Result<()> {
    let mut relocated = None;
    for path in paths {
        let Some((out_dir, record)) = noted(path) else {
            continue;
        };
        let Some(file) = record
            .files
            .iter()
            .map(|file| out_dir.join(file))
            .find(|file| file.starts_with(path))
        else {
            continue;
        };
        mark(cache_dir, &record.unit)?;
        if record.origin == Origin::Relocated {
            relocated.get_or_insert(RelocatedLeftoverRead {
                file,
                package: record.package,
            });
        }
    }
    match relocated {
        Some(read) => Err(read.into()),
        None => Ok(()),
    }
}

/// The paths a build script is handed in `DEP_*` variables: a value may be
/// one path, a list of them, or flags that name them (`-I<path>`). A piece
/// that is not an absolute path from some offset on hands over nothing.
pub(super) fn handed_paths(
    variables: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for (name, value) in variables {
        if !name.as_encoded_bytes().starts_with(b"DEP_") {
            continue;
        }
        let Some(value) = value.to_str() else {
            paths.push(PathBuf::from(value));
            continue;
        };
        for word in value.split_whitespace() {
            for piece in std::env::split_paths(word) {
                let piece = piece.to_string_lossy();
                if let Some(path) = piece
                    .char_indices()
                    .map(|(offset, _)| Path::new(&piece[offset..]))
                    .find(|path| path.is_absolute())
                {
                    paths.push(path.to_path_buf());
                }
            }
        }
    }
    paths
}

/// [`observe`] for the files a rustc key folded, which are the reads of a
/// compile that kache knows of: the sources rustc reported and the native
/// archives the unit links.
pub(crate) fn observe_key_inputs(
    cache_dir: &Path,
    env: &crate::invocation::InvocationEnv,
    outputs: &crate::cache_key::KeyOutputs,
) -> Result<()> {
    let sources = outputs
        .dep_info
        .iter()
        .flat_map(|dep_info| &dep_info.source_files);
    let archives = outputs
        .native_archives
        .iter()
        .flat_map(|native| &native.archives);
    let inputs: Vec<PathBuf> = sources
        .chain(archives)
        .filter_map(|path| env.resolve(path))
        .collect();
    match env.resolve(cache_dir) {
        Some(cache_dir) => {
            observe(&cache_dir, inputs.iter().map(PathBuf::as_path)).context(CompileStopped)
        }
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UNIT: &str = "jemalloc-sys-0123456789abcdef";

    fn out_dir(target: &Path) -> PathBuf {
        let out = target.join("debug/build").join(UNIT).join("out");
        std::fs::create_dir_all(out.join("build")).unwrap();
        out
    }

    fn files() -> Vec<String> {
        vec!["build/Makefile".to_string()]
    }

    #[test]
    fn a_restore_keyed_on_the_roots_writes_the_scripts_own_leftovers() {
        assert_eq!(Origin::restored(Readers::Seen), Origin::Own);
        assert_eq!(Origin::restored(Readers::Unseen), Origin::Relocated);
    }

    #[test]
    fn a_unit_is_unread_until_a_reader_opens_one_of_its_leftovers() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let out = out_dir(&dir.path().join("target"));
        note(&out, UNIT, "jemalloc-sys", Origin::Own, files()).unwrap();
        assert_eq!(readers(&cache, UNIT), Readers::Unseen);

        // A header and the library beside the leftover are not leftovers.
        observe(
            &cache,
            [out.join("include/jemalloc.h"), out.join("build/lib")]
                .iter()
                .map(PathBuf::as_path),
        )
        .unwrap();
        assert_eq!(readers(&cache, UNIT), Readers::Unseen);

        observe(&cache, [out.join("build/Makefile").as_path()]).unwrap();
        assert_eq!(readers(&cache, UNIT), Readers::Seen);
        assert_eq!(readers(&cache, "other-0123456789abcdef"), Readers::Unseen);
        // Marking again is not an error.
        observe(&cache, [out.join("build/Makefile").as_path()]).unwrap();
    }

    #[test]
    fn a_tree_handed_to_a_dependent_reads_the_leftovers_below_it() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let out = out_dir(&dir.path().join("target"));
        note(&out, UNIT, "jemalloc-sys", Origin::Own, files()).unwrap();
        observe(&cache, [out.join("include").as_path()]).unwrap();
        assert_eq!(readers(&cache, UNIT), Readers::Unseen);
        // `cargo:root=<OUT_DIR>` hands over everything.
        observe(&cache, [out.as_path()]).unwrap();
        assert_eq!(readers(&cache, UNIT), Readers::Seen);
    }

    #[test]
    fn a_reader_of_a_relocated_leftover_is_stopped_and_the_unit_marked() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let out = out_dir(&dir.path().join("target"));
        note(&out, UNIT, "jemalloc-sys", Origin::Relocated, files()).unwrap();

        observe(&cache, [out.join("build/lib").as_path()]).unwrap();
        let error = observe(&cache, [out.join("build").as_path()]).unwrap_err();
        assert_eq!(
            error.downcast_ref::<RelocatedLeftoverRead>(),
            Some(&RelocatedLeftoverRead {
                file: out.join("build/Makefile"),
                package: "jemalloc-sys".to_string(),
            })
        );
        let message = error.to_string();
        assert!(message.contains("cargo clean -p jemalloc-sys"), "{message}");
        assert!(message.contains("build/Makefile"), "{message}");
        assert_eq!(readers(&cache, UNIT), Readers::Seen);
    }

    #[test]
    fn the_first_relocated_leftover_is_named_and_every_unit_is_marked() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let target = dir.path().join("target");
        let restored = out_dir(&target);
        note(&restored, UNIT, "jemalloc-sys", Origin::Relocated, files()).unwrap();
        let other_unit = "zlib-sys-fedcba9876543210";
        let written = target.join("debug/build").join(other_unit).join("out");
        std::fs::create_dir_all(&written).unwrap();
        note(
            &written,
            other_unit,
            "zlib-sys",
            Origin::Own,
            vec!["CMakeCache.txt".to_string()],
        )
        .unwrap();

        let error = observe(&cache, [restored.as_path(), written.as_path()]).unwrap_err();
        assert!(error.to_string().contains("jemalloc-sys"));
        assert_eq!(readers(&cache, other_unit), Readers::Seen);
        // The script's own leftover is never the one named, wherever it comes.
        let error = observe(&cache, [written.as_path(), restored.as_path()]).unwrap_err();
        assert!(error.to_string().contains("jemalloc-sys"));
    }

    #[test]
    fn a_note_is_replaced_by_the_next_run_and_removed_with_its_leftovers() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let out = out_dir(&dir.path().join("target"));
        note(&out, UNIT, "jemalloc-sys", Origin::Relocated, files()).unwrap();
        note(&out, UNIT, "jemalloc-sys", Origin::Own, files()).unwrap();
        observe(&cache, [out.as_path()]).unwrap();

        note(&out, UNIT, "jemalloc-sys", Origin::Relocated, Vec::new()).unwrap();
        assert!(!out.parent().unwrap().join(RECORD).exists());
        forget(&out).unwrap();
        note(&out, UNIT, "jemalloc-sys", Origin::Relocated, files()).unwrap();
        forget(&out).unwrap();
        observe(&cache, [out.as_path()]).unwrap();
    }

    #[test]
    fn forgetting_a_note_says_where_its_leftovers_came_from() {
        let dir = tempfile::tempdir().unwrap();
        let out = out_dir(&dir.path().join("target"));
        assert_eq!(forget(&out).unwrap(), None);
        for origin in [Origin::Own, Origin::Relocated] {
            note(&out, UNIT, "jemalloc-sys", origin, files()).unwrap();
            assert_eq!(forget(&out).unwrap(), Some(origin));
            assert_eq!(forget(&out).unwrap(), None, "the note is gone");
        }
        // A damaged note says nothing and is removed all the same.
        let path = out.parent().unwrap().join(RECORD);
        std::fs::write(&path, "{").unwrap();
        assert_eq!(forget(&out).unwrap(), None);
        assert!(!path.exists());
        assert_eq!(forget(Path::new("/")).unwrap(), None);
    }

    #[test]
    fn forgetting_a_note_propagates_removal_errors() {
        let dir = tempfile::tempdir().unwrap();
        let out = out_dir(dir.path());
        let record = out.parent().unwrap().join(RECORD);
        std::fs::create_dir(&record).unwrap();

        assert!(forget(&out).is_err());
        assert!(record.is_dir());
    }

    #[test]
    fn a_rerun_clears_relocated_outputs_and_keeps_the_scripts_own_files() {
        let dir = tempfile::tempdir().unwrap();
        let out = out_dir(dir.path());
        let file = out.join("build/Makefile");
        let env = crate::invocation::InvocationEnv::from_parts(
            [("OUT_DIR", out.clone().into_os_string())],
            Some(dir.path().to_owned()),
            None,
            dir.path().to_owned(),
        );
        for (origin, remains) in [(Origin::Own, true), (Origin::Relocated, false)] {
            std::fs::write(&file, "generated").unwrap();
            note(&out, UNIT, "jemalloc-sys", origin, files()).unwrap();
            assert_eq!(has_relocated_out_dir(&env), !remains);

            prepare_rerun(&out).unwrap();

            assert_eq!(file.is_file(), remains);
            assert!(!out.parent().unwrap().join(RECORD).exists());
            assert!(!has_relocated_out_dir(&env));
        }
    }

    /// `DEP_*` values hand over a path, a list of them, or flags naming
    /// them; other variables and words that name no path hand nothing.
    #[cfg(unix)]
    #[test]
    fn the_paths_handed_to_a_build_script_are_every_absolute_piece_of_dep_values() {
        let handed = handed_paths([
            ("DEP_X_ROOT".into(), "/t/out".into()),
            ("DEP_X_INCLUDE".into(), "/t/out/include:/usr/include".into()),
            ("DEP_X_CFLAGS".into(), "-I/t/out/build -DX=1 -O2".into()),
            ("DEP_X_NAME".into(), "jemalloc".into()),
            ("OUT_DIR".into(), "/t/own".into()),
            ("NOT_DEP_X".into(), "/t/other".into()),
        ]);
        let expected =
            ["/t/out", "/t/out/include", "/usr/include", "/t/out/build"].map(PathBuf::from);
        assert_eq!(handed, expected);

        let raw: std::ffi::OsString =
            std::os::unix::ffi::OsStringExt::from_vec(b"/t/out/\xff".to_vec());
        assert_eq!(
            handed_paths([("DEP_X_ROOT".into(), raw.clone())]),
            [PathBuf::from(raw)]
        );
    }

    #[test]
    fn a_flag_that_names_a_leftover_directory_reads_it() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let out = out_dir(&dir.path().join("target"));
        note(&out, UNIT, "jemalloc-sys", Origin::Own, files()).unwrap();
        let flags = format!("-I{} -DX", out.join("build").display());
        let handed = handed_paths([("DEP_X_CFLAGS".into(), flags.into())]);
        observe(&cache, handed.iter().map(PathBuf::as_path)).unwrap();
        assert_eq!(readers(&cache, UNIT), Readers::Seen);
    }

    #[test]
    fn a_note_another_version_wrote_or_a_damaged_one_describes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let out = out_dir(&dir.path().join("target"));
        note(&out, UNIT, "jemalloc-sys", Origin::Relocated, files()).unwrap();
        let path = out.parent().unwrap().join(RECORD);
        let newer = String::from_utf8(std::fs::read(&path).unwrap())
            .unwrap()
            .replace("\"version\":1", "\"version\":2");
        std::fs::write(&path, newer).unwrap();
        observe(&cache, [out.as_path()]).unwrap();
        std::fs::write(&path, "{").unwrap();
        observe(&cache, [out.as_path()]).unwrap();
        assert_eq!(readers(&cache, UNIT), Readers::Unseen);
    }

    #[test]
    fn only_a_directory_named_out_is_looked_up() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let unit = dir.path().join("target/debug/build").join(UNIT);
        let scratch = unit.join("scratch");
        std::fs::create_dir_all(&scratch).unwrap();
        // A note beside a directory that is not an OUT_DIR is not consulted.
        let record = Record {
            version: RECORD_VERSION,
            unit: UNIT.to_string(),
            package: "jemalloc-sys".to_string(),
            origin: Origin::Relocated,
            files: vec!["Makefile".to_string()],
        };
        std::fs::write(unit.join(RECORD), serde_json::to_vec(&record).unwrap()).unwrap();
        observe(&cache, [scratch.join("Makefile").as_path()]).unwrap();
        assert_eq!(readers(&cache, UNIT), Readers::Unseen);
    }

    /// The sources and native archives a rustc key folded are its reads;
    /// a relative source is resolved against the compile's directory.
    #[test]
    fn the_inputs_of_a_rustc_key_are_observed() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let out = out_dir(&dir.path().join("target"));
        note(
            &out,
            UNIT,
            "jemalloc-sys",
            Origin::Own,
            vec!["gen.rs".to_string(), "build/libx.a".to_string()],
        )
        .unwrap();
        let env = crate::invocation::InvocationEnv::capture();
        let outputs = |sources: &[PathBuf], archives: &[PathBuf]| crate::cache_key::KeyOutputs {
            dep_info: Some(crate::cache_key::DepInfo {
                source_files: sources.to_vec(),
                env_deps: Vec::new(),
            }),
            native_archives: Some(crate::cache_key::KeyedNativeArchives {
                archives: archives.to_vec(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let unread = outputs(
            &[PathBuf::from("src/lib.rs"), out.join("bindings.rs")],
            &[out.join("build/libjemalloc.a")],
        );
        observe_key_inputs(&cache, &env, &unread).unwrap();
        observe_key_inputs(&cache, &env, &crate::cache_key::KeyOutputs::default()).unwrap();
        assert_eq!(readers(&cache, UNIT), Readers::Unseen);

        observe_key_inputs(&cache, &env, &outputs(&[out.join("gen.rs")], &[])).unwrap();
        assert_eq!(readers(&cache, UNIT), Readers::Seen);

        let other = dir.path().join("other-cache");
        observe_key_inputs(&other, &env, &outputs(&[], &[out.join("build/libx.a")])).unwrap();
        assert_eq!(readers(&other, UNIT), Readers::Seen);

        note(&out, UNIT, "jemalloc-sys", Origin::Relocated, files()).unwrap();
        let stopped = outputs(&[out.join("build/Makefile")], &[]);
        let error = observe_key_inputs(&cache, &env, &stopped).unwrap_err();
        assert!(error.is::<CompileStopped>() && error.is::<RelocatedLeftoverRead>());
        let message = format!("{error:#}");
        assert!(message.starts_with("this compile reads a build-script leftover"));
        assert!(message.contains("cargo clean -p jemalloc-sys"), "{message}");
    }

    #[cfg(unix)]
    #[test]
    fn a_mark_that_cannot_be_written_stops_the_reader() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let out = out_dir(&dir.path().join("target"));
        note(&out, UNIT, "jemalloc-sys", Origin::Own, files()).unwrap();
        // The marks' directory is a file: no mark can be made in it.
        std::fs::create_dir_all(cache.join("out-dirs")).unwrap();
        std::fs::write(cache.join(READ_DIR), b"").unwrap();
        assert!(observe(&cache, [out.as_path()]).is_err());
        assert_eq!(readers(&cache, UNIT), Readers::Unseen);
    }

    #[test]
    fn an_existing_directory_does_not_count_as_a_read_mark() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        std::fs::create_dir_all(mark_path(&cache, UNIT)).unwrap();
        assert!(mark(&cache, UNIT).is_err());
        assert_eq!(readers(&cache, UNIT), Readers::Unseen);
    }
}
