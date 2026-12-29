//! Outputs that name the checkout they were built in.
//!
//! A proc macro can read `CARGO_MANIFEST_DIR` through `std::env` while it
//! expands and write the path into the code it generates. rust-embed does this
//! in debug builds: the generated code reads assets from
//! `<CARGO_MANIFEST_DIR>/<folder>` at run time (kunobi-ninja/kache#1914).
//! Neither the source nor the dep-info shows that read, and the key normalizes
//! the workspace path, so another checkout of the same sources gets the same
//! key. Such outputs are stored only under a key bound to their checkout.
//!
//! The check looks for the checkout's paths as plain bytes. A path the macro
//! encodes, compresses or writes relative to something else is not found.
//! A short checkout path can also match inside an unrelated path, such as
//! `/src` inside `crates/a/src/lib.rs`; binding the key costs such a unit
//! only its sharing with other checkouts.

use std::io::Read;
use std::path::{Path, PathBuf};

use crate::args::RustcArgs;
use crate::compiler::{ArtifactKind, ArtifactSet};

/// Bytes read from an artifact at a time.
const CHUNK: usize = 1 << 20;
/// Bytes past a match the target-directory check may read.
const PATH_TAIL: usize = 512;
/// How much of a path [`outputs_name_path`] looks for. Optimized code can
/// compare a string with a constant in vector-sized pieces. The output then
/// holds the first 16 bytes together, but not the whole constant.
const CONSTANT_PIECE: usize = 16;
/// Whether this compile's outputs name its checkout.
///
/// `Ok(Some(checkout))` when one does: the entry may only be stored under a
/// key bound to that checkout, which a build in another checkout
/// never looks up. `Err` with the reason when an output cannot be read, and
/// the entry is not stored.
///
/// Any unit can run a proc macro: one its own dependency re-exports loads
/// through the library search path, not an `--extern` on its command line.
/// A key already bound to this checkout needs no scan: one that holds the
/// manifest dir by value (the unit's own source reads `CARGO_MANIFEST_DIR`,
/// #167), or one for a compile without path remapping, which folds the
/// local paths.
pub(crate) fn embedded_checkout(
    args: &RustcArgs,
    artifacts: &ArtifactSet,
    key_binds_manifest_dir: bool,
) -> Result<Option<Vec<u8>>, String> {
    if key_binds_manifest_dir {
        return Ok(None);
    }
    let Some(checkout) = Checkout::for_args(args) else {
        return Ok(None);
    };
    let target = args
        .target_dir()
        .map(|dir| searched(&spellings(&dir)))
        .unwrap_or_default();
    let Some(named_by) = first_output_naming(artifacts, &searched(&checkout.spellings), &target)
        .map_err(|error| format!("{error} to check for this checkout's directory"))?
    else {
        return Ok(None);
    };
    tracing::debug!(
        "`{named_by}` names this checkout's directory; storing it for this checkout only"
    );
    Ok(Some(checkout.identity))
}

/// Whether an output may name one of `paths`, wherever it is: unlike a
/// checkout path, one below the target directory counts too. `Err` with the
/// reason when an output cannot be read, and the entry is not stored.
///
/// Code that only compares, measures or hashes a path may leave no trace of
/// it. [`RustcArgs::may_pack_strings`] names the compiles this cannot check.
pub(crate) fn outputs_name_path(
    artifacts: &ArtifactSet,
    paths: &[PathBuf],
) -> Result<bool, String> {
    let needles: Vec<Vec<u8>> = paths
        .iter()
        .flat_map(|path| searched(&spellings(path)))
        .map(|mut spelling| {
            spelling.truncate(CONSTANT_PIECE);
            spelling
        })
        .collect();
    let named_by = first_output_naming(artifacts, &needles, &[])
        .map_err(|error| format!("{error} to check for a path a macro read"))?;
    if let Some(name) = named_by {
        tracing::debug!("`{name}` names a path a macro read; storing it for that path only");
    }
    Ok(named_by.is_some())
}

/// Whether an output names one of `paths` in full. For paths in the target
/// directory of an integration test, where the linker records other paths
/// that only start alike, so a first piece as in [`outputs_name_path`] would
/// match every test. A value derived from a path, such as its parent, its
/// length or a hash, is not found.
pub(crate) fn outputs_name_full_path(
    artifacts: &ArtifactSet,
    paths: &[PathBuf],
) -> Result<bool, String> {
    let needles: Vec<Vec<u8>> = paths
        .iter()
        .flat_map(|path| searched(&spellings(path)))
        .collect();
    let named_by = first_output_naming(artifacts, &needles, &[])
        .map_err(|error| format!("{error} to check for a path a macro read"))?;
    if let Some(name) = named_by {
        tracing::debug!("`{name}` names a path a macro read; storing it for that path only");
    }
    Ok(named_by.is_some())
}

/// The first output a program runs or links that names one of `needles`
/// outside `target`. Dep-info is rewritten on restore, and debug info and
/// linker side files (`.pdb`, `.exp`) record the build's own paths without the
/// program reading them.
fn first_output_naming<'a>(
    artifacts: &'a ArtifactSet,
    needles: &[Vec<u8>],
    target: &[Vec<u8>],
) -> Result<Option<&'a str>, String> {
    for artifact in artifacts.outputs() {
        if !matches!(
            artifact.kind,
            ArtifactKind::Library
                | ArtifactKind::Metadata
                | ArtifactKind::Object
                | ArtifactKind::Executable
                | ArtifactKind::DynamicLibrary
                | ArtifactKind::WasmModule
                // A Unix executable has no extension.
                | ArtifactKind::Other("extensionless")
        ) && !crate::cache_key::is_native_archive_path(&artifact.path)
        {
            continue;
        }
        match file_names_checkout(&artifact.path, needles, target) {
            Ok(false) => {}
            Ok(true) => return Ok(Some(&artifact.store_name)),
            Err(error) => {
                return Err(format!(
                    "`{}` could not be read ({error})",
                    artifact.store_name
                ));
            }
        }
    }
    Ok(None)
}

/// Why a managed incremental compile's metadata may not be stored: it names
/// this unit's build directory, or could not be read to check.
///
/// Only metadata is read: it is what dependents load and key, and it holds the
/// source file names. A linked output records its own build paths in places
/// the restore rewrites. A unit that skips path remapping is keyed to its
/// checkout already and is not checked.
/// A bare path may be embedded next to another literal without a separator.
pub(crate) fn incremental_output_names_build_dir(
    args: &RustcArgs,
    artifacts: &ArtifactSet,
) -> Option<String> {
    if args.skip_path_remap() {
        return None;
    }
    let Some(target) = args.target_dir() else {
        return Some("unknown incremental build directory".into());
    };
    let build_dir = searched(&spellings(&target));
    let metadata =
        |artifact: &&crate::compiler::Artifact| matches!(artifact.kind, ArtifactKind::Metadata);
    for artifact in artifacts.outputs().iter().filter(metadata) {
        match file_names_checkout(&artifact.path, &build_dir, &[]) {
            Ok(false) => {}
            Ok(true) => {
                return Some(format!(
                    "its incremental metadata `{}` names the build directory",
                    artifact.store_name
                ));
            }
            Err(error) => {
                return Some(format!(
                    "`{}` could not be read to check for the build directory: {error}",
                    artifact.store_name
                ));
            }
        }
    }
    None
}

/// Use the same snapshot of the checkout's paths for scanning and keying.
pub(crate) struct Checkout {
    pub(crate) identity: Vec<u8>,
    spellings: Vec<Vec<u8>>,
}

impl Checkout {
    pub(crate) fn for_args(args: &RustcArgs) -> Option<Self> {
        if args.skip_path_remap() {
            return None;
        }
        let manifest = args.invocation_env().var_os("CARGO_MANIFEST_DIR")?;
        let root = args.path_normalization_root();
        let spellings = checkout_spellings(Path::new(&manifest), root);
        // Keep the manifest and root distinct even when their normalized
        // spellings overlap. A retargeted symlink changes the canonical form.
        let mut identity = manifest.as_encoded_bytes().to_vec();
        identity.push(0);
        if let Some(root) = root {
            identity.extend_from_slice(root.as_os_str().as_encoded_bytes());
        }
        for spelling in &spellings {
            identity.push(0);
            identity.extend_from_slice(spelling);
        }
        Some(Self {
            identity,
            spellings,
        })
    }
}

/// The spellings of the manifest dir and, when it differs, the workspace
/// root, which a member's proc macro can embed without its manifest dir.
fn checkout_spellings(manifest_dir: &Path, workspace_root: Option<&Path>) -> Vec<Vec<u8>> {
    let mut checkout = spellings(manifest_dir);
    for spelling in workspace_root
        .filter(|root| root.as_os_str() != manifest_dir.as_os_str())
        .map(spellings)
        .unwrap_or_default()
    {
        if !checkout.contains(&spelling) {
            checkout.push(spelling);
        }
    }
    checkout
}

/// Whether the key holds `CARGO_MANIFEST_DIR` by value: rustc reported it as
/// an env dep, and the key never normalizes that one.
pub(crate) fn key_binds_manifest_dir(
    env_deps: Option<&std::collections::BTreeMap<String, String>>,
) -> bool {
    env_deps.is_some_and(|deps| {
        deps.keys()
            .any(|var| crate::cache_key::is_manifest_dir_var(var))
    })
}

/// The spellings a path can take in generated code: as given and canonical,
/// each with forward slashes and with either drive-letter case.
fn spellings(path: &Path) -> Vec<Vec<u8>> {
    let mut forms: Vec<PathBuf> = vec![path.to_path_buf()];
    if let Ok(canonical) = std::fs::canonicalize(path)
        && canonical != path
    {
        forms.push(canonical);
    }
    let mut out: Vec<Vec<u8>> = Vec::new();
    for form in forms {
        let Some(text) = form.to_str() else {
            continue;
        };
        // Windows canonicalizes to a verbatim `\\?\C:\...` path that
        // generated code rarely spells.
        let text = text.strip_prefix(r"\\?\").unwrap_or(text);
        let text = text.trim_end_matches(['/', '\\']);
        if text.is_empty() {
            continue;
        }
        for spelling in [text.to_string(), text.replace('\\', "/")] {
            let mut variants = vec![spelling.clone()];
            if let [drive, b':', ..] = spelling.as_bytes()
                && drive.is_ascii_alphabetic()
            {
                let mut other = spelling.into_bytes();
                other[0] ^= 0x20;
                variants.push(String::from_utf8(other).unwrap_or_default());
            }
            for variant in variants {
                if !variant.is_empty() && !out.contains(&variant.as_bytes().to_vec()) {
                    out.push(variant.into_bytes());
                }
            }
        }
    }
    out
}

/// `spellings`, and each with its `\` doubled, as JSON text writes it. Apart
/// from [`spellings`], which also identify a checkout in stored keys.
fn searched(spellings: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let doubled = spellings
        .iter()
        .filter(|spelling| spelling.contains(&b'\\'))
        .map(|spelling| {
            spelling
                .split(|byte| *byte == b'\\')
                .collect::<Vec<_>>()
                .join(&br"\\"[..])
        });
    spellings.iter().cloned().chain(doubled).collect()
}

/// Whether the file at `path` names the checkout, read in chunks.
fn file_names_checkout(
    path: &Path,
    checkout: &[Vec<u8>],
    target: &[Vec<u8>],
) -> std::io::Result<bool> {
    let longest = checkout.iter().map(Vec::len).max().unwrap_or(0);
    if longest == 0 {
        return Ok(false);
    }
    reader_names_checkout(
        std::fs::File::open(path)?,
        checkout,
        target,
        longest.saturating_add(PATH_TAIL),
    )
}

/// [`file_names_checkout`] over any reader, keeping `tail` bytes between
/// chunks.
fn reader_names_checkout(
    mut file: impl Read,
    checkout: &[Vec<u8>],
    target: &[Vec<u8>],
    tail: usize,
) -> std::io::Result<bool> {
    let mut window: Vec<u8> = Vec::with_capacity(CHUNK + tail);
    loop {
        // `read_to_end` retries an interrupted read.
        let read = (&mut file).take(CHUNK as u64).read_to_end(&mut window)?;
        let complete = read < CHUNK;
        debug_assert!(
            complete || read > 0,
            "a chunk that is not the last reads bytes"
        );
        if names_checkout(&window, checkout, target, complete, tail) {
            return Ok(true);
        }
        if complete {
            return Ok(false);
        }
        // Keep the bytes a match near the end still needs.
        let keep_from = window.len().saturating_sub(tail);
        window.drain(..keep_from);
    }
}

/// Whether `bytes` name the checkout. A match counts unless it is a path
/// inside the target directory, where a linker records object files. It
/// need not end at a path boundary: string literals sit side by side with
/// nothing between them. Unless the window is `complete`, a match within
/// `tail` bytes of its end is left for the next window, which keeps them.
fn names_checkout(
    bytes: &[u8],
    checkout: &[Vec<u8>],
    target: &[Vec<u8>],
    complete: bool,
    tail: usize,
) -> bool {
    checkout.iter().any(|needle| {
        memchr::memmem::find_iter(bytes, needle).any(|at| {
            let rest = &bytes[at..];
            if !complete && rest.len() < tail {
                return false;
            }
            !target.iter().any(|dir| inside_target(rest, dir, complete))
        })
    })
}

/// Whether `rest` is a path below `dir` that does not climb back out of it.
/// The path must end within `rest`, or at its end when the file ends there:
/// a path cut off by the window could still climb out past it.
fn inside_target(rest: &[u8], dir: &[u8], complete: bool) -> bool {
    let Some(after) = rest.strip_prefix(dir) else {
        return false;
    };
    let Some((b'/' | b'\\', path)) = after.split_first() else {
        return false;
    };
    let end = match path
        .iter()
        .position(|byte| *byte < 0x20 || matches!(byte, b'"' | b'\''))
    {
        Some(end) => end,
        None if complete => path.len(),
        None => return false,
    };
    !path[..end]
        .split(|byte| matches!(byte, b'/' | b'\\'))
        .any(|component| component == b"..")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn found(bytes: &[u8], checkout: &[&[u8]], target: &[&[u8]]) -> bool {
        let checkout: Vec<Vec<u8>> = checkout.iter().map(|path| path.to_vec()).collect();
        let target: Vec<Vec<u8>> = target.iter().map(|path| path.to_vec()).collect();
        names_checkout(bytes, &checkout, &target, true, 0)
    }

    #[test]
    fn adjacent_literals_after_a_remap_root_are_checkout_bound() {
        assert!(found(b"/kache/workspace/build/assets", &[b"/build"], &[]));
        assert!(found(b"/kache/profile/src/lib.rs", &[b"/src"], &[]));
    }

    #[test]
    fn a_checkout_path_outside_the_target_dir_is_found() {
        let checkout: &[&[u8]] = &[b"/work/a"];
        let target: &[&[u8]] = &[b"/work/a/target"];
        assert!(found(b"x\0/work/a/assets/\0y", checkout, target));
        assert!(found(b"x\0/work/a", checkout, target));
        assert!(!found(
            b"x\0/work/a/target/debug/deps/x.o\0",
            checkout,
            target
        ));
        assert!(found(
            b"/work/a/target/x.o\0/work/a/assets/",
            checkout,
            target
        ));
        assert!(!found(b"/kache/workspace/assets/", checkout, target));
        assert!(!found(b"", checkout, target));
    }

    #[test]
    fn a_target_lookalike_or_a_climb_out_still_counts() {
        let checkout: &[&[u8]] = &[b"/work/a"];
        let target: &[&[u8]] = &[b"/work/a/target"];
        assert!(found(b"/work/a/target/../assets\0", checkout, target));
        assert!(found(
            b"/work/a/target/debug/../../assets\0",
            checkout,
            target
        ));
        assert!(found(b"/work/a/target-old/assets\0", checkout, target));
        assert!(found(b"/work/a/target\0", checkout, target));
        assert!(!found(b"/work/a/target/debug/x..y.o\0", checkout, target));
        // A space is part of a path, so the climb after it still counts.
        assert!(found(
            b"/work/a/target/x y/../../assets\0",
            checkout,
            target
        ));
        assert!(!found(b"/work/a/target/x y/z.o\0", checkout, target));
    }

    #[test]
    fn a_match_counts_whatever_follows_it() {
        let checkout: &[&[u8]] = &[b"/work/a"];
        // Literals are packed without separators, so `/work/a` may run into
        // the next string. A sibling such as `/work/ab` only costs a store.
        assert!(found(b"/work/aabc", checkout, &[]));
        assert!(found(b"/work/ab/assets", checkout, &[]));
        assert!(found(b"/work/a\\assets", checkout, &[]));
        assert!(found(b"\"/work/a\"", checkout, &[]));
    }

    #[test]
    fn a_match_split_across_chunks_is_found() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("big.rlib");
        let mut bytes = vec![b'x'; CHUNK - 3];
        bytes.extend_from_slice(b"/work/a/assets\0");
        bytes.extend(std::iter::repeat_n(b'y', 100));
        std::fs::write(&file, &bytes).unwrap();
        let checkout = vec![b"/work/a".to_vec()];
        assert!(file_names_checkout(&file, &checkout, &[]).unwrap());
        let clean = dir.path().join("clean.rlib");
        std::fs::write(&clean, vec![b'z'; CHUNK * 2 + 7]).unwrap();
        assert!(!file_names_checkout(&clean, &checkout, &[]).unwrap());
        assert!(!file_names_checkout(&file, &[], &[]).unwrap());
        // A target exemption decided with the full path, past the chunk edge.
        let mut edge = vec![b'x'; CHUNK - 10];
        edge.extend_from_slice(b"/work/a/target/debug/x.o\0");
        let exempt = dir.path().join("exempt.rlib");
        std::fs::write(&exempt, &edge).unwrap();
        let target = vec![b"/work/a/target".to_vec()];
        assert!(!file_names_checkout(&exempt, &checkout, &target).unwrap());
    }

    #[test]
    fn spellings_cover_separators_and_drive_case() {
        let forms = spellings(Path::new(r"C:\work\a\"));
        for spelling in [r"C:\work\a", "C:/work/a", r"c:\work\a", "c:/work/a"] {
            assert!(forms.contains(&spelling.as_bytes().to_vec()), "{spelling}");
        }
        #[cfg(unix)]
        assert_eq!(spellings(Path::new("/")), Vec::<Vec<u8>>::new());
        let verbatim = spellings(Path::new(r"\\?\C:\work\a"));
        assert!(verbatim.contains(&b"C:/work/a".to_vec()), "{verbatim:?}");
        let dir = tempfile::tempdir().unwrap();
        let canonical = dir.path().canonicalize().unwrap();
        let canonical = canonical.to_str().unwrap();
        let canonical = canonical.strip_prefix(r"\\?\").unwrap_or(canonical);
        let forms = spellings(dir.path());
        assert!(forms.contains(&canonical.as_bytes().to_vec()), "{forms:?}");
    }

    #[test]
    fn a_path_in_json_text_is_searched_with_doubled_separators() {
        let forms = searched(&[br"C:\work\a".to_vec(), b"C:/work/a".to_vec()]);
        assert_eq!(
            forms,
            [&br"C:\work\a"[..], b"C:/work/a", br"C:\\work\\a"].map(<[u8]>::to_vec)
        );
        let target = searched(&[br"C:\work\a\target".to_vec()]);
        let named = |text: &[u8]| names_checkout(text, &forms, &target, true, 0);
        assert!(named(br#"{"dir":"C:\\work\\a\\assets"}"#));
        assert!(!named(br#"{"dir":"C:\\work\\a\\target\\debug\\x.o"}"#));
    }

    fn artifact(path: &Path, kind: ArtifactKind) -> crate::compiler::Artifact {
        crate::compiler::Artifact {
            path: path.to_path_buf(),
            store_name: path.file_name().unwrap().to_string_lossy().into_owned(),
            kind,
            required: true,
        }
    }

    #[test]
    fn outputs_naming_a_path_or_its_first_piece_are_found() {
        let dir = tempfile::tempdir().unwrap();
        let path = PathBuf::from("/work/checkout-one/target/debug/build/a/out");
        let write = |name: &str, bytes: &[u8]| {
            let file = dir.path().join(name);
            std::fs::write(&file, bytes).unwrap();
            file
        };
        let set = |file: &Path, kind| ArtifactSet::new(vec![artifact(file, kind)]);
        let named = |bytes: &[u8]| {
            let file = write("liba.rlib", bytes);
            outputs_name_path(
                &set(&file, ArtifactKind::Library),
                std::slice::from_ref(&path),
            )
        };
        assert_eq!(
            named(b"x\0/work/checkout-one/target/debug/build/a/out\0"),
            Ok(true)
        );
        assert_eq!(named(b"x\0/work/checkout-o\xff\0"), Ok(true), "split");
        assert_eq!(named(b"x\0/work/checkout-\xff\0"), Ok(false));
        assert_eq!(named(b"x\0/kache/profile/build/a/out\0"), Ok(false));

        let depinfo = write("a.d", b"/work/checkout-one/target/debug/build/a/out");
        assert_eq!(
            outputs_name_path(
                &set(&depinfo, ArtifactKind::DepInfo),
                std::slice::from_ref(&path)
            ),
            Ok(false)
        );
        let gone = set(&dir.path().join("gone.rlib"), ArtifactKind::Library);
        let reason = outputs_name_path(&gone, std::slice::from_ref(&path)).unwrap_err();
        assert!(reason.contains("could not be read"), "{reason}");
        assert_eq!(outputs_name_path(&gone, &[]), Ok(false), "nothing to find");
    }

    #[test]
    fn a_test_path_counts_only_in_full() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("named");
        let tool = [PathBuf::from("/work/checkout-one/target/debug/tool")];
        let named = |bytes: &[u8]| {
            std::fs::write(&file, bytes).unwrap();
            let set = ArtifactSet::new(vec![artifact(&file, ArtifactKind::Other("extensionless"))]);
            outputs_name_full_path(&set, &tool)
        };
        assert_eq!(
            named(b"x\0/work/checkout-one/target/debug/tool\0"),
            Ok(true)
        );
        assert_eq!(
            named(b"x\0/work/checkout-one/target/debug/deps/named.o\0"),
            Ok(false)
        );
        let gone = ArtifactSet::new(vec![artifact(
            &dir.path().join("gone.rlib"),
            ArtifactKind::Library,
        )]);
        let reason = outputs_name_full_path(&gone, &tool).unwrap_err();
        assert!(reason.contains("could not be read"), "{reason}");
    }

    #[test]
    fn outputs_naming_the_checkout_are_bound_to_it() {
        let dir = tempfile::tempdir().unwrap();
        let checkout = dir.path().canonicalize().unwrap().join("a");
        std::fs::create_dir_all(checkout.join("src")).unwrap();
        let invocation = kache_config::invocation::InvocationEnv::from_parts(
            [("CARGO_MANIFEST_DIR", checkout.as_os_str())],
            Some(checkout.clone()),
            None,
            dir.path().to_path_buf(),
        );
        let source = checkout.join("src/lib.rs");
        let args = RustcArgs::parse_for(
            &[
                "rustc".into(),
                source.to_str().unwrap().into(),
                "--crate-type=rlib".into(),
            ],
            &invocation,
        )
        .unwrap();
        let named = dir.path().join("libnamed.rlib");
        let mut bytes = b"code\0".to_vec();
        bytes.extend_from_slice(checkout.join("assets").to_str().unwrap().as_bytes());
        std::fs::write(&named, &bytes).unwrap();
        let clean = dir.path().join("libclean.rlib");
        std::fs::write(&clean, b"code\0/kache/workspace/assets").unwrap();
        let depinfo = dir.path().join("clean.d");
        std::fs::write(&depinfo, &bytes).unwrap();

        let pdb = dir.path().join("named.pdb");
        std::fs::write(&pdb, &bytes).unwrap();
        let clean_set = ArtifactSet::new(vec![
            artifact(&clean, ArtifactKind::Library),
            artifact(&depinfo, ArtifactKind::DepInfo),
            artifact(&pdb, ArtifactKind::DebugSidecar),
            artifact(&pdb, ArtifactKind::DebugBundle),
            artifact(&pdb, ArtifactKind::Other("exp")),
        ]);
        assert_eq!(embedded_checkout(&args, &clean_set, false), Ok(None));

        let named_set = ArtifactSet::new(vec![
            artifact(&clean, ArtifactKind::Library),
            artifact(&named, ArtifactKind::Library),
        ]);
        let named_exe = dir.path().join("named");
        std::fs::write(&named_exe, &bytes).unwrap();
        let exe_set = ArtifactSet::new(vec![artifact(
            &named_exe,
            ArtifactKind::Other("extensionless"),
        )]);
        let identity = Checkout::for_args(&args).unwrap().identity;
        assert_eq!(
            embedded_checkout(&args, &exe_set, false),
            Ok(Some(identity.clone()))
        );
        assert_eq!(
            embedded_checkout(&args, &named_set, false),
            Ok(Some(identity))
        );
        assert_eq!(embedded_checkout(&args, &named_set, true), Ok(None));
        let mut unremapped = args.clone();
        unremapped.path_normalize_disabled = true;
        assert_eq!(embedded_checkout(&unremapped, &named_set, false), Ok(None));
        assert!(Checkout::for_args(&unremapped).is_none());

        let missing = ArtifactSet::new(vec![artifact(
            &dir.path().join("gone.rlib"),
            ArtifactKind::Library,
        )]);
        let reason = embedded_checkout(&args, &missing, false).unwrap_err();
        assert!(reason.contains("could not be read"), "{reason}");
        assert!(reason.contains("gone.rlib"), "{reason}");
    }

    #[test]
    fn incremental_metadata_naming_the_build_dir_is_not_stored() {
        let dir = tempfile::tempdir().unwrap();
        let build = dir.path().join("build");
        let deps = build.join("debug").join("deps");
        std::fs::create_dir_all(&deps).unwrap();
        let invocation = kache_config::invocation::InvocationEnv::from_parts(
            [("CARGO_PRIMARY_PACKAGE", "1")],
            Some(dir.path().join("checkout")),
            None,
            dir.path().to_path_buf(),
        );
        let parse = |extra: &[&str]| {
            let mut argv: Vec<String> = vec!["rustc".into(), "src/lib.rs".into()];
            argv.extend(extra.iter().map(|arg| arg.to_string()));
            RustcArgs::parse_for(&argv, &invocation).unwrap()
        };
        let args = parse(&["--out-dir", deps.to_str().unwrap()]);
        assert_eq!(args.target_dir().as_deref(), Some(build.as_path()));
        let generated = build.join("debug/build/a-1/out/generated.rs");
        let generated = generated.to_str().unwrap();
        let write = |name: &str, path: &str| {
            let file = deps.join(name);
            std::fs::write(&file, [b"rust\0".as_slice(), path.as_bytes()].concat()).unwrap();
            file
        };
        let named = write("liba.rmeta", generated);
        let slashed = write("libb.rmeta", &generated.replace('\\', "/"));
        let clean = write(
            "libc.rmeta",
            "/kache/target/debug/build/a-1/out/generated.rs",
        );
        let rlib = write("liba.rlib", generated);
        let check = |artifacts: Vec<crate::compiler::Artifact>| {
            incremental_output_names_build_dir(&args, &ArtifactSet::new(artifacts))
        };

        // Linked outputs are stored with it, or alone, and are not read.
        for kind in [ArtifactKind::Library, ArtifactKind::Executable] {
            let linked = || artifact(&rlib, kind);
            assert_eq!(
                check(vec![artifact(&clean, ArtifactKind::Metadata), linked()]),
                None
            );
            assert_eq!(check(vec![linked()]), None);
        }
        assert_eq!(
            check(vec![
                artifact(&clean, ArtifactKind::Metadata),
                artifact(&named, ArtifactKind::DepInfo)
            ]),
            None
        );
        let bare = write("bare.rmeta", build.to_str().unwrap());
        for file in [&named, &slashed, &bare] {
            let reason = check(vec![
                artifact(&clean, ArtifactKind::Metadata),
                artifact(file, ArtifactKind::Metadata),
            ])
            .expect("metadata naming the build directory");
            assert!(reason.contains("names the build directory"), "{reason}");
            let name = file.file_name().unwrap().to_str().unwrap();
            assert!(reason.contains(name), "{reason}");
        }
        let reason = check(vec![artifact(
            &deps.join("gone.rmeta"),
            ArtifactKind::Metadata,
        )])
        .expect("an unreadable output");
        assert!(reason.contains("could not be read"), "{reason}");

        // A unit that skips path remapping is bound to its checkout already.
        let mut unremapped = args.clone();
        unremapped.path_normalize_disabled = true;
        assert_eq!(
            incremental_output_names_build_dir(
                &unremapped,
                &ArtifactSet::new(vec![artifact(&named, ArtifactKind::Metadata)])
            ),
            None
        );

        let loose = parse(&[]);
        assert!(
            incremental_output_names_build_dir(
                &loose,
                &ArtifactSet::new(vec![artifact(&named, ArtifactKind::Metadata)])
            )
            .unwrap()
            .contains("unknown incremental build directory")
        );
    }

    #[test]
    fn another_checkout_has_another_identity() {
        let identity = |manifest_dir: &str, cwd: &str| {
            let invocation = kache_config::invocation::InvocationEnv::from_parts(
                [("CARGO_MANIFEST_DIR", std::ffi::OsStr::new(manifest_dir))],
                Some(PathBuf::from(cwd)),
                None,
                PathBuf::from(cwd),
            );
            let args = RustcArgs::parse_for(
                &["rustc".into(), "src/lib.rs".into(), "--crate-name=a".into()],
                &invocation,
            )
            .unwrap();
            Checkout::for_args(&args).map(|checkout| checkout.identity)
        };
        let here = identity("/w/one/a", "/w/one");
        assert!(here.is_some());
        assert_eq!(here, identity("/w/one/a", "/w/one"));
        assert_ne!(here, identity("/w/two/a", "/w/two"));
        assert_ne!(here, identity("/w/one/a", "/w/two"));
        // The separator keeps a moved boundary from spelling the same bytes.
        assert_ne!(identity("/w/a", "/x/y"), identity("/w/a/x", "/y"));
    }

    #[cfg(unix)]
    #[test]
    fn retargeting_a_checkout_symlink_changes_the_bound_key() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("first");
        let second = dir.path().join("second");
        let alias = dir.path().join("current");
        std::fs::create_dir(&first).unwrap();
        std::fs::create_dir(&second).unwrap();
        std::os::unix::fs::symlink(&first, &alias).unwrap();
        let env = kache_config::InvocationEnv::from_parts(
            [("CARGO_MANIFEST_DIR", alias.as_os_str())],
            Some(alias.clone()),
            None,
            dir.path().into(),
        );
        let args = RustcArgs::parse_for(&["rustc".into(), "lib.rs".into()], &env).unwrap();
        let before = Checkout::for_args(&args).unwrap().identity;
        std::fs::remove_file(&alias).unwrap();
        std::os::unix::fs::symlink(second, alias).unwrap();
        assert_ne!(before, Checkout::for_args(&args).unwrap().identity);
    }

    #[test]
    fn a_staticlib_naming_the_checkout_is_found() {
        let dir = tempfile::tempdir().unwrap();
        let checkout = dir.path().canonicalize().unwrap().join("a");
        std::fs::create_dir_all(checkout.join("src")).unwrap();
        let invocation = kache_config::invocation::InvocationEnv::from_parts(
            [("CARGO_MANIFEST_DIR", checkout.as_os_str())],
            Some(checkout.clone()),
            None,
            dir.path().to_path_buf(),
        );
        let source = checkout.join("src/lib.rs");
        let args = RustcArgs::parse_for(
            &[
                "rustc".into(),
                source.to_str().unwrap().into(),
                "--crate-type=staticlib".into(),
            ],
            &invocation,
        )
        .unwrap();
        let mut bytes = b"!<arch>\n".to_vec();
        bytes.extend_from_slice(checkout.join("assets").to_str().unwrap().as_bytes());
        for name in ["libnamed.a", "named.lib", "libnamed.A", "named.LIB"] {
            let archive = dir.path().join(name);
            std::fs::write(&archive, &bytes).unwrap();
            let kind = crate::compiler::classify_by_filename(name);
            let set = ArtifactSet::new(vec![artifact(&archive, kind)]);
            let found = embedded_checkout(&args, &set, false);
            assert!(matches!(found, Ok(Some(_))), "{name}");
        }
    }

    #[test]
    fn only_a_reported_manifest_dir_binds_the_key() {
        use std::collections::BTreeMap;
        assert!(!key_binds_manifest_dir(None));
        let mut deps = BTreeMap::new();
        deps.insert("OUT_DIR".to_string(), "h".to_string());
        assert!(!key_binds_manifest_dir(Some(&deps)));
        deps.insert("CARGO_MANIFEST_DIR".to_string(), "h".to_string());
        assert!(key_binds_manifest_dir(Some(&deps)));
    }

    #[test]
    fn the_workspace_root_is_searched_once_beside_the_member() {
        let member = Path::new("/w/root/member");
        let root = Path::new("/w/root");
        let both = checkout_spellings(member, Some(root));
        assert!(both.contains(&b"/w/root/member".to_vec()));
        assert!(both.contains(&b"/w/root".to_vec()));
        assert_eq!(checkout_spellings(member, None), spellings(member));
        assert_eq!(checkout_spellings(member, Some(member)), spellings(member));
    }

    /// Yields one error, then `bytes`.
    struct FailOnce {
        error: Option<std::io::ErrorKind>,
        bytes: std::io::Cursor<Vec<u8>>,
    }

    impl Read for FailOnce {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            match self.error.take() {
                Some(kind) => Err(kind.into()),
                None => self.bytes.read(buf),
            }
        }
    }

    #[test]
    fn a_read_error_fails_the_scan_but_an_interruption_retries() {
        let checkout = vec![b"/work/a".to_vec()];
        let reader = |kind| FailOnce {
            error: Some(kind),
            bytes: std::io::Cursor::new(b"x\0/work/a/assets\0".to_vec()),
        };
        let interrupted = reader(std::io::ErrorKind::Interrupted);
        assert!(reader_names_checkout(interrupted, &checkout, &[], 64).unwrap());
        let failed = reader(std::io::ErrorKind::PermissionDenied);
        assert!(reader_names_checkout(failed, &checkout, &[], 64).is_err());
    }

    #[test]
    fn a_match_exactly_tail_bytes_from_an_open_end_is_decided_now() {
        let checkout = vec![b"/work/a".to_vec()];
        let bytes = b"/work/a/assets";
        assert!(names_checkout(bytes, &checkout, &[], false, bytes.len()));
        assert!(!names_checkout(
            bytes,
            &checkout,
            &[],
            false,
            bytes.len() + 1
        ));
        assert!(names_checkout(bytes, &checkout, &[], true, bytes.len() + 1));
    }

    #[test]
    fn a_nul_ends_a_path_in_the_target_check() {
        let checkout: &[&[u8]] = &[b"/work/a"];
        let target: &[&[u8]] = &[b"/work/a/target"];
        assert!(!found(b"/work/a/target/x.o\0../../y", checkout, target));
    }

    #[test]
    fn a_lowercase_drive_letter_gains_its_uppercase_spelling() {
        let forms = spellings(Path::new(r"c:\work\a"));
        assert!(forms.contains(&b"C:/work/a".to_vec()), "{forms:?}");
        assert!(forms.contains(&b"c:/work/a".to_vec()), "{forms:?}");
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_checkout_is_searched_in_both_spellings() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap().join("real");
        std::fs::create_dir(&real).unwrap();
        let link = dir.path().canonicalize().unwrap().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let forms = spellings(&link);
        assert!(forms.contains(&link.to_str().unwrap().as_bytes().to_vec()));
        assert!(forms.contains(&real.to_str().unwrap().as_bytes().to_vec()));
    }

    #[test]
    fn a_plain_path_has_one_spelling() {
        assert_eq!(
            spellings(Path::new("/no/such/work/a")),
            vec![b"/no/such/work/a".to_vec()]
        );
    }

    #[test]
    fn a_target_path_cut_off_by_the_window_is_not_exempt() {
        let checkout = vec![b"/work/a".to_vec()];
        let target = vec![b"/work/a/target".to_vec()];
        let cut = b"/work/a/target/debug/deps/x";
        assert!(names_checkout(cut, &checkout, &target, false, 0));
        assert!(!names_checkout(cut, &checkout, &target, true, 0));
        assert!(!names_checkout(
            b"/work/a/target/x.o\0",
            &checkout,
            &target,
            false,
            0
        ));
    }
}
