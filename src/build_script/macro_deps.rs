//! Rustc can execute a proc macro re-exported by an ordinary rlib. Identify
//! macro-free library chains from the artifacts Cargo actually passed to each
//! producer. The proof lives next to the artifact and expires when it changes.
use crate::args::RustcArgs;
use kache_store::file_hash::FileFingerprint;
use std::io::Read as _;
use std::path::{Path, PathBuf};

fn marker(artifact: &Path) -> Option<PathBuf> {
    let mut name = std::ffi::OsString::from(".kache-no-proc-macro-v1-");
    name.push(artifact.file_name()?);
    Some(artifact.with_file_name(name))
}

fn fingerprint(artifact: &Path) -> Option<[u8; 32]> {
    let stamp = FileFingerprint::from_path(artifact).ok()?;
    if stamp.inode == 0 {
        return None;
    }
    Some(*blake3::hash(&serde_json::to_vec(&stamp).ok()?).as_bytes())
}

fn proven_library(path: &Path) -> bool {
    if !matches!(
        path.extension().and_then(|v| v.to_str()),
        Some("rlib" | "rmeta")
    ) {
        return false;
    }
    let Some(file) = marker(path).and_then(|p| std::fs::File::open(p).ok()) else {
        return false;
    };
    let mut bytes = Vec::new();
    file.take(33).read_to_end(&mut bytes).is_ok()
        && fingerprint(path).is_some_and(|stamp| bytes == stamp)
}

pub(crate) fn proven(args: &RustcArgs) -> bool {
    // An argument file can hide an --extern. A crate search path can expose
    // undeclared extern crates outside Cargo's dependency-only search paths.
    if args.all_args.iter().any(|a| a.starts_with('@'))
        || args.link_search.iter().any(|p| {
            !p.starts_with("dependency=")
                && !p.starts_with("native=")
                && !p.starts_with("framework=")
        })
    {
        return false;
    }
    args.externs.iter().all(|dep| match &dep.path {
        None => matches!(
            dep.name.as_str(),
            "proc_macro" | "core" | "std" | "alloc" | "test"
        ),
        Some(path) => args
            .resolve_invocation_path(path)
            .is_some_and(|p| proven_library(&p)),
    })
}

fn output_base(args: &RustcArgs) -> Option<PathBuf> {
    if args.output.is_some()
        || args.explicit_emit_output
        || args.crate_types.is_empty()
        || !args
            .crate_types
            .iter()
            .all(|ty| matches!(ty.as_str(), "rlib" | "lib"))
    {
        return None;
    }
    let stem = args.output_stem()?;
    let dir = args.resolve_invocation_path(args.out_dir.as_deref()?)?;
    Some(dir.join(format!("lib{stem}")))
}

fn record_artifact(path: &Path) {
    if let (Some(stamp), Some(dest)) = (fingerprint(path), marker(path)) {
        let _ = kache_store::atomic::atomic_replace_deferrable(&dest, &stamp, false);
    }
}

/// Cargo can start downstream rustc as soon as it receives this notification.
/// Certify only this invocation's output, once rustc has finished writing it.
pub(crate) fn before_metadata(args: &RustcArgs, artifact: &str, emit: Option<&str>) {
    if emit != Some("metadata") {
        return;
    }
    let Some(expected) = metadata_path(args) else {
        return;
    };
    if args.resolve_invocation_path(Path::new(artifact)).as_ref() == Some(&expected) {
        record_artifact(&expected);
    }
}

pub(crate) fn metadata_path(args: &RustcArgs) -> Option<PathBuf> {
    if args.hermetic_macro_free && args.emit.iter().any(|kind| kind == "metadata") {
        return Some(output_base(args)?.with_added_extension("rmeta"));
    }
    None
}

/// Whether this compile's library outputs get a proof when it returns. The
/// proof stamps the output's inode, so nothing may link or unlink the output
/// after that, as a store handed to the daemon would.
pub(crate) fn certifies(args: &RustcArgs) -> bool {
    args.hermetic_macro_free && output_base(args).is_some()
}

pub(crate) fn record(args: &RustcArgs) {
    let Some(base) = output_base(args) else {
        return;
    };
    for (kind, ext) in [("metadata", "rmeta"), ("link", "rlib")] {
        if args.emit.iter().any(|e| e == kind) {
            record_artifact(&base.with_added_extension(ext));
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    fn args(dir: &Path) -> RustcArgs {
        RustcArgs::parse(
            &[
                "rustc",
                "--crate-name",
                "leaf",
                "--crate-type",
                "rlib",
                "--emit",
                "link",
                "--out-dir",
                dir.to_str().unwrap(),
                "leaf.rs",
            ]
            .map(str::to_owned),
        )
        .unwrap()
    }
    #[test]
    fn only_the_artifact_certified_by_its_producer_is_eligible() {
        let dir = tempfile::tempdir().unwrap();
        let mut args = args(dir.path());
        let lib = dir.path().join("libleaf.rlib");
        let meta = dir.path().join("libleaf.rmeta");
        std::fs::write(&lib, "original").unwrap();
        std::fs::write(&meta, "metadata").unwrap();
        assert!(proven(&args));
        assert!(!proven_library(&lib));
        record(&args);
        assert!(proven_library(&lib));
        assert!(!proven_library(&meta));
        args.emit = vec!["metadata".into()];
        record(&args);
        assert!(proven_library(&meta));
        let replacement = dir.path().join("replacement");
        std::fs::write(&replacement, "replaced").unwrap();
        std::fs::rename(&replacement, &lib).unwrap();
        assert!(!proven_library(&lib));
        for kind in ["proc-macro", "bin"] {
            args.crate_types = vec![kind.into()];
            args.emit = vec!["link".into()];
            record(&args);
            assert!(!proven_library(&lib));
        }
    }
    #[test]
    fn an_invocation_that_did_not_emit_the_default_library_cannot_certify_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut unit = args(dir.path());
        let previous = dir.path().join("libleaf.rlib");
        std::fs::write(&previous, "previous library").unwrap();

        unit.output = Some(dir.path().join("explicit.rlib"));
        record(&unit);
        assert!(!proven_library(&previous));

        unit.output = None;
        unit.crate_types.clear(); // rustc's default crate type is a binary.
        record(&unit);
        assert!(!proven_library(&previous));
    }

    #[test]
    fn only_a_macro_free_library_compile_certifies_its_outputs() {
        let dir = tempfile::tempdir().unwrap();
        let mut unit = args(dir.path());
        assert!(!certifies(&unit));
        unit.hermetic_macro_free = true;
        assert!(certifies(&unit));
        unit.crate_types = vec!["bin".into()];
        assert!(!certifies(&unit));
    }

    #[test]
    fn a_metadata_output_requires_a_macro_free_graph_and_a_metadata_emit() {
        let dir = tempfile::tempdir().unwrap();
        let mut unit = args(dir.path());
        unit.hermetic_macro_free = true;
        assert_eq!(metadata_path(&unit), None);

        unit.emit = vec!["metadata".into()];
        unit.hermetic_macro_free = false;
        assert_eq!(metadata_path(&unit), None);

        unit.hermetic_macro_free = true;
        assert_eq!(metadata_path(&unit), Some(dir.path().join("libleaf.rmeta")));
    }

    #[test]
    fn a_non_metadata_notification_does_not_certify_an_existing_metadata_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("libleaf.rmeta");
        std::fs::write(&path, "metadata").unwrap();
        let mut unit = args(dir.path());
        unit.hermetic_macro_free = true;
        unit.emit = vec!["metadata".into()];
        for emit in [None, Some("dep-info"), Some("link")] {
            before_metadata(&unit, path.to_str().unwrap(), emit);
            assert!(!proven_library(&path));
        }
        before_metadata(&unit, path.to_str().unwrap(), Some("metadata"));
        assert!(proven_library(&path));
    }

    #[test]
    fn hidden_crate_inputs_cannot_establish_a_macro_free_graph() {
        let dir = tempfile::tempdir().unwrap();
        let mut unit = args(dir.path());
        unit.link_search = vec![
            "native=/lib".into(),
            "dependency=target/deps".into(),
            "framework=/sdk".into(),
        ];
        assert!(proven(&unit));
        unit.link_search.push("crate=/third-party".into());
        assert!(!proven(&unit));
        unit.link_search.clear();
        unit.all_args.push("@args".into());
        assert!(!proven(&unit));
        unit.all_args.clear();
        unit.externs.push(crate::args::ExternDep {
            name: "proc_macro".into(),
            path: None,
        });
        assert!(proven(&unit));
        unit.externs[0].name = "some_macro".into();
        assert!(!proven(&unit));
    }
}
