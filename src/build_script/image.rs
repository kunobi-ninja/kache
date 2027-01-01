//! Build-script records exchanged explicitly by trusted workers of one image.
//! Remote entries use ordinary flat artifact names. Only this decoder maps
//! them back under OUT_DIR. Host-local run records are never imported.
use super::*;
use anyhow::ensure;
use kache_store::ImportedPrediction;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;

const PREFIX: &str = "kache.build-script.v1.";
const DESCRIPTOR: &str = "image-run-v1.json";
const MAX_DESCRIPTOR: u64 = 4 << 20;
const MAX_ENTRY_META: u64 = 16 << 20;

pub(crate) fn namespace(image: &str) -> String {
    format!("{PREFIX}{}.", image.trim_start_matches("sha256:"))
}

pub(crate) fn package_namespace(image: &str, package: &str) -> String {
    format!("{}{}", namespace(image), package.replace('-', "_"))
}

fn valid_package(package: &str) -> bool {
    !package.is_empty()
        && package.len() <= 255
        && package
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

pub(crate) fn reserved(name: &str) -> bool {
    name.starts_with("kache.build-script.")
}

pub(super) fn fold_image(hash: &mut blake3::Hasher, image: Option<&str>) {
    if let Some(image) = image {
        fold(hash, "build_script_image_v1", image.as_bytes());
    }
}

pub(super) fn identity(binary: &str, image: Option<&str>) -> String {
    let mut hash = blake3::Hasher::new();
    fold(&mut hash, "kind", b"kache-build-script-v1");
    fold(&mut hash, "binary", binary.as_bytes());
    fold_image(&mut hash, image);
    format!("{PREDICTION_PREFIX}{}", hash.finalize().to_hex())
}

/// One host build-script binary runs once per target, and each run declares
/// target-specific inputs, so the target scopes the prediction slot. A run
/// that names no target keeps the unscoped slot.
pub(super) fn scope_to_target(identity: String, target: Option<&OsStr>) -> String {
    let Some(target) = target.filter(|target| !target.is_empty()) else {
        return identity;
    };
    let mut hash = blake3::Hasher::new();
    fold(&mut hash, "slot", identity.as_bytes());
    fold(&mut hash, "target", target.as_encoded_bytes());
    format!("{PREDICTION_PREFIX}{}", hash.finalize().to_hex())
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Descriptor {
    image: String,
    package: String,
    binary: String,
    key: String,
    prediction: Prediction,
    outputs: Vec<String>,
}

fn portable_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 4096
        && path.split('/').count() <= 32
        && path.split('/').all(|part| {
            // Keep a single spelling on NTFS, APFS and case-sensitive volumes.
            let stem = part
                .split('.')
                .next()
                .unwrap_or("")
                .trim_end_matches(' ')
                .to_ascii_uppercase();
            let device = matches!(
                stem.as_str(),
                "CON" | "AUX" | "NUL" | "PRN" | "CLOCK$" | "CONIN$" | "CONOUT$"
            ) || (stem
                .strip_prefix("COM")
                .or_else(|| stem.strip_prefix("LPT")))
            .is_some_and(|n| n.len() == 1 && n.as_bytes()[0].is_ascii_digit());
            !part.is_empty()
                && part.len() <= 255
                && !part.ends_with(['.', ' '])
                && !device
                && part.bytes().all(|b| {
                    b.is_ascii_alphanumeric()
                        || matches!(b, b'_' | b'-' | b'.' | b' ' | b'+' | b'@')
                })
        })
}

fn portable_declared_path(path: &str) -> bool {
    portable_path(path.strip_suffix('/').unwrap_or(path))
}

fn valid_prediction(p: &Prediction) -> bool {
    p.version == PREDICTION_SCHEMA
        && p.embedded_roots.as_deref() == Some(&[])
        && p.portable_out_dir != p.rewrites_text
        && p.external_link_inputs.is_empty()
        && p.inputs.len() <= MAX_INPUT_FILES
        && p.env.len() <= MAX_INPUT_FILES
        && p.inputs.iter().all(|path| {
            path == "${KACHE_MANIFEST_DIR}"
                || path
                    .strip_prefix("${KACHE_MANIFEST_DIR}/")
                    .is_some_and(portable_declared_path)
        })
        && p.env.iter().all(|name| {
            !name.is_empty()
                && name.len() <= 256
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        })
}

// Raw linker arguments can name arbitrary files (including through response
// files). A portable run may name libraries and search its own OUT_DIR.
fn portable_link_directives(stdout: &str) -> bool {
    for directive in stdout.lines().filter_map(|line| {
        line.strip_prefix("cargo::")
            .or_else(|| line.strip_prefix("cargo:"))
    }) {
        let key = directive.split('=').next().unwrap_or(directive);
        if key == "rustc-flags"
            || key == "rustc-cdylib-link-arg"
            || key.starts_with("rustc-link-arg")
        {
            return false;
        }
    }
    outside::named_output_paths(stdout).iter().all(|path| {
        path == "${KACHE_OUT_DIR}"
            || path
                .strip_prefix("${KACHE_OUT_DIR}/")
                .is_some_and(portable_path)
    })
}

fn matches_declarations(p: &Prediction, m: &Manifest) -> bool {
    let declared = declarations::cargo_declarations(m.stdout.as_bytes(), None);
    let env = declared
        .env
        .into_iter()
        .filter(|v| !v.is_empty())
        .collect::<BTreeSet<_>>();
    let mut inputs = BTreeSet::new();
    for path in declared.paths {
        if path == "${KACHE_MANIFEST_DIR}" || path.starts_with("${KACHE_MANIFEST_DIR}/") {
            inputs.insert(path);
        } else if portable_declared_path(&path) {
            inputs.insert(format!("${{KACHE_MANIFEST_DIR}}/{path}"));
        } else {
            return false;
        }
    }
    let default = inputs.is_empty() && env.is_empty();
    if default {
        inputs.insert("${KACHE_MANIFEST_DIR}".into());
    }
    portable_link_directives(&m.stdout)
        && p.default_package == default
        && p.inputs.iter().eq(&inputs)
        && p.env.iter().eq(&env)
        && p.rewrites_text != m.rewritten.is_empty()
}

fn regular_outputs(m: &Manifest, outputs: &[String]) -> bool {
    if !(m.symlinks.is_empty()
        && m.rooted_symlinks.is_empty()
        && m.outside_directories.is_empty()
        && m.outside_empty_files.is_empty()
        && m.outside_symlinks.is_empty()
        && m.version <= rooted_links::MANIFEST_VERSION
        && m.version > 0
        && outputs.len() + m.directories.len() + m.empty_files.len() <= MAX_OUT_DIR_FILES)
    {
        return false;
    }
    let mut files = BTreeSet::new();
    for name in outputs {
        if !portable_path(name) || !files.insert(name.as_str()) {
            return false;
        }
    }
    let mut rewritten = BTreeSet::new();
    for name in &m.rewritten {
        if !name
            .strip_prefix(OUT_PREFIX)
            .is_some_and(|p| files.contains(p))
            || !rewritten.insert(name)
        {
            return false;
        }
    }
    for file in &m.empty_files {
        if !portable_path(&file.name) || !files.insert(&file.name) {
            return false;
        }
    }
    let mut dirs = BTreeSet::new();
    for dir in &m.directories {
        if !portable_path(dir) || files.contains(dir.as_str()) || !dirs.insert(dir.as_str()) {
            return false;
        }
    }
    let mut spellings = BTreeMap::new();
    for name in files.iter().chain(&dirs) {
        for parent in Path::new(name).ancestors().filter_map(Path::to_str) {
            if spellings
                .insert(parent.to_ascii_lowercase(), parent)
                .is_some_and(|old| old != parent)
            {
                return false;
            }
        }
        if Path::new(name)
            .ancestors()
            .skip(1)
            .filter_map(Path::to_str)
            .any(|parent| files.contains(parent))
        {
            return false;
        }
    }
    true
}

/// When a run can travel, map its logical outputs to flat transport names.
pub(super) fn encode(
    run: &Run,
    key: &str,
    prediction: &Prediction,
    manifest: &Manifest,
    files: &mut Vec<(PathBuf, String)>,
    staging: &Path,
) -> Result<Option<String>> {
    let Some(image) = run.config.build_script_image.as_deref() else {
        return Ok(None);
    };
    let package = package_name();
    if !valid_package(&package) || !valid_prediction(prediction) {
        return Ok(None);
    }
    let Some(outputs) = files
        .iter()
        .map(|(_, name)| name.strip_prefix(OUT_PREFIX).map(str::to_owned))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    if !regular_outputs(manifest, &outputs) || !matches_declarations(prediction, manifest) {
        return Ok(None);
    }
    let d = Descriptor {
        image: image.into(),
        package: package.clone(),
        binary: run.binary_hash.clone(),
        key: key.into(),
        prediction: prediction.clone(),
        outputs,
    };
    let Some(bytes) = transport_json(&d)? else {
        return Ok(None);
    };
    if transport_json(manifest)?.is_none() {
        return Ok(None);
    }
    let path = staging.join(DESCRIPTOR);
    std::fs::write(&path, bytes)?;
    for (i, (_, name)) in files.iter_mut().enumerate() {
        *name = format!("output-{i}");
    }
    files.push((path, DESCRIPTOR.into()));
    Ok(Some(package_namespace(image, &package)))
}

fn transport_json(value: &impl serde::Serialize) -> Result<Option<Vec<u8>>> {
    let bytes = serde_json::to_vec(value)?;
    Ok((bytes.len() as u64 <= MAX_DESCRIPTOR).then_some(bytes))
}

fn read_bounded(reader: impl std::io::Read, limit: u64) -> Result<Vec<u8>> {
    use std::io::Read as _;
    let mut bytes = Vec::new();
    reader.take(limit + 1).read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= limit,
        "image run metadata is too large"
    );
    Ok(bytes)
}

fn read_json<T: serde::de::DeserializeOwned>(
    store: &Store,
    meta: &EntryMeta,
    name: &str,
) -> Result<T> {
    let file = meta
        .files
        .iter()
        .find(|f| f.name == name)
        .context("missing image run metadata")?;
    ensure!(
        file.size <= MAX_DESCRIPTOR
            && kache_format::is_blob_hash(&file.hash)
            && kache_format::is_valid_cache_key(&meta.cache_key),
        "invalid image run metadata"
    );
    // A downloaded artifact stays beside meta.json until Store commits it.
    let source = match std::fs::File::open(store.blob_path(&file.hash)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::fs::File::open(store.entry_dir(&meta.cache_key).join(name))?
        }
        other => other?,
    };
    let bytes = read_bounded(source, file.size)?;
    ensure!(
        bytes.len() as u64 == file.size && blake3::hash(&bytes).to_hex().as_str() == file.hash,
        "invalid image run metadata size or checksum"
    );
    Ok(serde_json::from_slice(&bytes)?)
}

fn decode(
    store: &Store,
    meta: &EntryMeta,
    image: &str,
) -> Result<(Descriptor, Manifest, EntryMeta)> {
    let d: Descriptor = read_json(store, meta, DESCRIPTOR)?;
    ensure!(
        d.image == image
            && valid_package(&d.package)
            && meta.crate_name == package_namespace(image, &d.package)
            && kache_format::is_blob_hash(&d.binary)
            && d.key == meta.cache_key
            && kache_format::is_valid_cache_key(&d.key)
            && valid_prediction(&d.prediction),
        "invalid image run binding or declarations"
    );
    let m: Manifest = read_json(store, meta, MANIFEST_NAME)?;
    ensure!(
        matches_declarations(&d.prediction, &m)
            && regular_outputs(&m, &d.outputs)
            && meta.files.len() == d.outputs.len() + 2,
        "invalid image run output map"
    );
    let mut logical = meta.clone();
    let mut seen = BTreeSet::new();
    for f in &mut logical.files {
        ensure!(seen.insert(f.name.clone()), "duplicate image run artifact");
        if f.name == MANIFEST_NAME || f.name == DESCRIPTOR {
            continue;
        }
        let i: usize = f
            .name
            .strip_prefix("output-")
            .context("unrecognized image run artifact")?
            .parse()?;
        ensure!(f.name == format!("output-{i}"), "invalid image run ordinal");
        f.name = format!(
            "{OUT_PREFIX}{}",
            d.outputs.get(i).context("image run output out of range")?
        );
    }
    Ok((d, m, logical))
}

/// A fresh runner must know the script's declared inputs before its first
/// lookup. Sync installs these rows only inside this image's prediction slot.
pub(crate) fn import(store: &Store, key: &str, image: &str) -> Result<()> {
    let decoded = (|| -> Result<(Descriptor, String)> {
        let bytes = read_bounded(
            std::fs::File::open(store.entry_dir(key).join("meta.json"))?,
            MAX_ENTRY_META,
        )?;
        let meta: EntryMeta = serde_json::from_slice(&bytes)?;
        ensure!(meta.cache_key == key, "image run entry key mismatch");
        let (d, _, _) = decode(store, &meta, image)?;
        Ok((d, meta.target))
    })();
    let (d, target) = match decoded {
        Ok(decoded) => decoded,
        Err(error) => {
            store.discard_uncommitted_restored_entry(key)?;
            return Err(error);
        }
    };
    let prediction = ImportedPrediction {
        identity: &import_slot(&scope_to_target(
            identity(&d.binary, Some(image)),
            Some(OsStr::new(&target)),
        )),
        schema: PREDICTION_SCHEMA,
        crate_name: CRATE_NAME,
        json: &serde_json::to_string(&d.prediction)?,
    };
    if store.contains(key) {
        store.record_imported_prediction(&prediction)
    } else {
        store.import_restored_entry_with_prediction(key, Some(&prediction))
    }
}

fn import_slot(identity: &str) -> String {
    format!("imported-image-v1:{identity}")
}

pub(super) fn imported_prediction(store: &Store, identity: &str) -> Result<Option<Prediction>> {
    let Some((PREDICTION_SCHEMA, json)) = store
        .file_hash_cache()
        .get_input_prediction(&import_slot(identity))?
    else {
        return Ok(None);
    };
    Ok(serde_json::from_str::<Option<Prediction>>(&json)?.filter(valid_prediction))
}

pub(super) fn restore(run: &Run, store: &Store, meta: &EntryMeta) -> Result<(Manifest, EntryMeta)> {
    let image = run
        .config
        .build_script_image
        .as_deref()
        .context("sharing build-script runs requires an image")?;
    let (d, m, logical) = decode(store, meta, image)?;
    ensure!(
        logical
            .files
            .iter()
            .filter(|f| f.name.starts_with(OUT_PREFIX))
            .try_fold(0u64, |n, f| n.checked_add(f.size))
            .is_some_and(|n| n <= run.config.build_script_out_dir_max_size),
        "image run exceeds local output limit"
    );
    ensure!(
        d.binary == run.binary_hash && d.package == package_name(),
        "image run belongs to a different build script"
    );
    let (inputs, env, default) = parse_declarations(
        &run.environment.denormalize_str(&m.stdout),
        &run.environment,
    )
    .context("image run declares an unconditional rerun")?;
    ensure!(
        inputs == d.prediction.inputs
            && env == d.prediction.env
            && default == d.prediction.default_package,
        "image run's stdout disagrees with its input declarations"
    );
    ensure!(
        run.action_key(&d.prediction)? == d.key,
        "image run inputs changed"
    );
    Ok((m, logical))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_metadata_accepts_the_exact_limit_and_stops_after_the_first_extra_byte() {
        assert_eq!((MAX_DESCRIPTOR, MAX_ENTRY_META), (4_194_304, 16_777_216));
        assert_eq!(read_bounded(&b"abcd"[..], 4).unwrap(), b"abcd");
        let mut source = std::io::Cursor::new(b"abcdefgh");
        assert!(read_bounded(&mut source, 4).is_err());
        assert_eq!(source.position(), 5);
    }

    #[test]
    fn the_json_limit_includes_its_serialization_overhead() {
        let mut value = "x".repeat(4_194_304 - 2);
        assert_eq!(transport_json(&value).unwrap().unwrap().len(), 4_194_304);
        value.push('x');
        assert!(transport_json(&value).unwrap().is_none());
    }

    #[cfg(unix)]
    #[test]
    fn a_blob_open_error_does_not_fall_back_to_a_staged_descriptor() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().into());
        let store = Store::open(&config).unwrap();
        let bytes = b"{}";
        let hash = blake3::hash(bytes).to_hex().to_string();
        let key = "a".repeat(64);
        let meta: EntryMeta = serde_json::from_value(serde_json::json!({
            "cache_key": key, "crate_name":"test", "crate_types":[], "stdout":"", "stderr":"",
            "files":[{"name": DESCRIPTOR, "size":2, "hash":hash, "executable":false}]
        }))
        .unwrap();
        let staged = store.entry_dir(&key);
        std::fs::create_dir_all(&staged).unwrap();
        std::fs::write(staged.join(DESCRIPTOR), bytes).unwrap();
        let blob = store.blob_path(&hash);
        let prefix = blob.parent().unwrap();
        std::fs::create_dir_all(prefix.parent().unwrap()).unwrap();
        std::fs::write(prefix, b"not a directory").unwrap();
        let err = read_json::<serde_json::Value>(&store, &meta, DESCRIPTOR).unwrap_err();
        assert_eq!(
            err.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::NotADirectory
        );
    }

    #[test]
    fn declaration_validation_accepts_package_roots_and_relative_paths() {
        for spelling in [
            "${KACHE_MANIFEST_DIR}",
            "${KACHE_MANIFEST_DIR}/src",
            "${KACHE_MANIFEST_DIR}/builder/",
            "src",
            "builder/",
            "aws-lc/crypto/",
        ] {
            let input = if spelling.starts_with("${KACHE_MANIFEST_DIR}") {
                spelling.to_string()
            } else {
                format!("${{KACHE_MANIFEST_DIR}}/{spelling}")
            };
            let prediction =
                recorded_prediction(vec![input], vec!["FLAG".into()], false, vec![], false);
            let mut manifest: Manifest = serde_json::from_value(serde_json::json!({
                "version":1, "directories":[], "empty_files":[], "stderr":"",
                "stdout":format!("cargo:rerun-if-changed={spelling}\ncargo:rerun-if-env-changed=FLAG\n")
            })).unwrap();
            assert!(matches_declarations(&prediction, &manifest), "{spelling}");
            manifest
                .stdout
                .push_str("cargo:rerun-if-env-changed=EXTRA\n");
            assert!(!matches_declarations(&prediction, &manifest));
        }
        for bad in ["../outside", "builder//", "/", "/abs/path"] {
            let prediction = recorded_prediction(
                vec![format!("${{KACHE_MANIFEST_DIR}}/{bad}")],
                vec![],
                false,
                vec![],
                false,
            );
            let manifest: Manifest = serde_json::from_value(serde_json::json!({
                "version":1, "directories":[], "empty_files":[], "stderr":"",
                "stdout":format!("cargo:rerun-if-changed={bad}\n")
            }))
            .unwrap();
            assert!(!matches_declarations(&prediction, &manifest), "{bad}");
        }
    }

    #[test]
    fn portable_names_fit_the_transport_limits() {
        assert!(valid_package("crate-name_2"));
        assert!(valid_package(&"a".repeat(255)));
        for name in ["", "a.name", "a/child", &"a".repeat(256)] {
            assert!(!valid_package(name), "{name:?}");
        }
        for path in ["COM", "LPT10.dll", "COMx.txt", "a b+2@x"] {
            assert!(portable_path(path), "{path:?}");
        }
        assert!(portable_path(&vec!["a"; 32].join("/")));
        assert!(!portable_path(&vec!["a"; 33].join("/")));
        let segment = "s".repeat(255);
        assert!(portable_path(&segment));
        assert!(!portable_path(&"s".repeat(256)));
        let prefix = vec![segment.as_str(); 16].join("/");
        assert_eq!(prefix.len(), 4095);
        assert!(portable_path(&prefix));
        assert!(!portable_path(&format!("{prefix}/x")));
    }

    #[test]
    fn predictions_accept_only_declared_portable_inputs_and_environment_names() {
        let base = recorded_prediction(
            vec![
                "${KACHE_MANIFEST_DIR}".into(),
                "${KACHE_MANIFEST_DIR}/src".into(),
                "${KACHE_MANIFEST_DIR}/builder/".into(),
                "${KACHE_MANIFEST_DIR}/aws-lc/crypto/".into(),
            ],
            vec!["MY_FLAG-2".into()],
            false,
            vec![],
            false,
        );
        assert!(valid_prediction(&base));
        for bad in [
            Prediction {
                version: 0,
                ..base.clone()
            },
            Prediction {
                embedded_roots: None,
                ..base.clone()
            },
            Prediction {
                embedded_roots: Some(vec!["${KACHE_OUT_DIR}".into()]),
                ..base.clone()
            },
            Prediction {
                rewrites_text: true,
                ..base.clone()
            },
            Prediction {
                portable_out_dir: false,
                ..base.clone()
            },
            Prediction {
                external_link_inputs: vec!["/host/lib".into()],
                ..base.clone()
            },
            Prediction {
                inputs: vec!["/host/src".into()],
                ..base.clone()
            },
            Prediction {
                inputs: vec!["${KACHE_MANIFEST_DIR}/../src".into()],
                ..base.clone()
            },
            Prediction {
                inputs: vec!["${KACHE_MANIFEST_DIR}/".into()],
                ..base.clone()
            },
            Prediction {
                inputs: vec!["${KACHE_MANIFEST_DIR}/builder//".into()],
                ..base.clone()
            },
            Prediction {
                inputs: vec!["${KACHE_MANIFEST_DIR}/../builder/".into()],
                ..base.clone()
            },
            Prediction {
                env: vec![String::new()],
                ..base.clone()
            },
            Prediction {
                env: vec!["FLAG=VALUE".into()],
                ..base.clone()
            },
            Prediction {
                env: vec!["A".repeat(257)],
                ..base.clone()
            },
        ] {
            assert!(!valid_prediction(&bad), "{bad:?}");
        }
        assert!(valid_prediction(&Prediction {
            env: vec!["A".repeat(256)],
            ..base
        }));
    }

    #[test]
    fn portable_link_searches_stay_inside_the_output_tree() {
        for allowed in [
            "cargo:rustc-link-lib=static=zstd",
            "cargo:rustc-link-search=${KACHE_OUT_DIR}",
            "cargo::rustc-link-search=native=${KACHE_OUT_DIR}/lib",
        ] {
            assert!(portable_link_directives(allowed), "{allowed}");
        }
        for refused in [
            "cargo:rustc-flags=-L../lib",
            "cargo::rustc-cdylib-link-arg=other.o",
            "cargo:rustc-link-arg-bin=a=other.o",
            "cargo::rustc-link-search=/lib",
            "cargo:rustc-link-search=native=${KACHE_OUT_DIR}/../lib",
        ] {
            assert!(!portable_link_directives(refused), "{refused}");
        }
    }

    #[test]
    fn the_transport_manifest_describes_only_unique_regular_files_and_directories() {
        use serde_json::json;
        let base = json!({"version": 5, "stdout":"", "stderr":"", "directories":["dir"], "rewritten":["out/dir/data"], "empty_files":[{"name":"empty", "executable":false}]});
        let outputs = [String::from("dir/data")];
        let accepts = |value| regular_outputs(&serde_json::from_value(value).unwrap(), &outputs);
        assert!(accepts(base.clone()));
        for (field, value) in [
            ("version", json!(0)),
            ("version", json!(6)),
            ("directories", json!(["../outside"])),
            ("directories", json!(["empty"])),
            ("directories", json!(["dir", "dir"])),
            (
                "empty_files",
                json!([{"name":"dir/data", "executable":false}]),
            ),
            (
                "empty_files",
                json!([{"name":"../outside", "executable":false}]),
            ),
            ("rewritten", json!(["out/not-stored"])),
            ("rewritten", json!(["dir/data"])),
            ("rewritten", json!(["out/dir/data", "out/dir/data"])),
            ("symlinks", json!([{"name":"link", "target":"target"}])),
            (
                "rooted_symlinks",
                json!([{"name":"link", "root":"package", "suffix":"target"}]),
            ),
            ("outside_directories", json!(["dep"])),
            (
                "outside_empty_files",
                json!([{"name":"file", "executable":false}]),
            ),
            (
                "outside_symlinks",
                json!([{"name":"link", "target":"target"}]),
            ),
        ] {
            let mut manifest = base.clone();
            manifest[field] = value;
            assert!(!accepts(manifest), "{field}");
        }
    }

    #[test]
    fn the_output_limit_counts_files_empty_files_and_directories_together() {
        let m: Manifest = serde_json::from_value(serde_json::json!({
            "version": 1, "stdout":"", "stderr":"", "directories":["dir"],
            "empty_files":[{"name":"empty", "executable":false}]
        }))
        .unwrap();
        let mut files: Vec<_> = (0..49_998).map(|n| format!("file-{n}")).collect();
        assert!(regular_outputs(&m, &files));
        files.push("one-too-many".into());
        assert!(!regular_outputs(&m, &files));
    }

    #[test]
    fn image_output_paths_have_one_portable_spelling() {
        for path in [
            "../other", "x/../y", "/tmp/a", "x\\y", "x:y", "a\nlog", "a./b", "a /b", "prn.txt",
            "A/COM3.o", "CON .txt", "lpt9", "CONIN$", "x~1", "name*", "x//y", "x/./y", "builder/",
            "é",
        ] {
            assert!(!portable_path(path), "{path:?}");
        }
        assert!(portable_path("include/zstd-1.5.7.h"));
        let m: Manifest = serde_json::from_value(serde_json::json!({
            "version": 1,
            "directories": [],
            "empty_files": [],
            "stdout": "",
            "stderr": "",
        }))
        .unwrap();
        for names in [["Dir/x", "dir/y"], ["a", "a/b"], ["foo", "FOO"], ["x", "x"]] {
            assert!(!regular_outputs(&m, &names.map(String::from)), "{names:?}");
        }
        assert!(regular_outputs(&m, &["dir/a".into(), "dir/b".into()]));
    }

    #[test]
    fn inconsistent_remote_descriptors_never_become_visible() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().into());
        let store = Store::open(&config).unwrap();
        let image = format!("sha256:{}", "a".repeat(64));
        let key = "b".repeat(64);
        let binary = "c".repeat(64);
        let name = package_namespace(&image, "producer");
        let prediction = recorded_prediction(
            vec!["${KACHE_MANIFEST_DIR}/input".into()],
            vec![],
            false,
            Vec::new(),
            false,
        );
        let slot = identity(&binary, Some(&image));
        for change in [
            "image",
            "package",
            "key",
            "binary",
            "traversal",
            "declarations",
            "external-search",
            "link-arg",
            "parent-search",
            "link",
            "ordinal",
            "checksum",
            "oversized-entry-meta",
            "valid",
        ] {
            let staged = store.entry_dir(&key);
            std::fs::create_dir_all(&staged).unwrap();
            let mut descriptor = json!({"package":"producer", "image":image, "key":key, "binary":binary, "prediction":prediction, "outputs":["dir/file"]});
            let mut manifest = json!({
                "version": 1, "directories": ["dir"], "empty_files": [],
                "stdout": "cargo:rerun-if-changed=input\ncargo::rustc-link-search=native=${KACHE_OUT_DIR}/dir\n", "stderr": ""
            });
            let mut artifact = "output-0";
            match change {
                "image" | "package" | "key" | "binary" => descriptor[change] = json!("wrong"),
                "traversal" => descriptor["outputs"] = json!(["../outside"]),
                "declarations" => manifest["stdout"] = json!("cargo:rerun-if-changed=other"),
                "external-search" => {
                    manifest["stdout"] = json!(
                        "cargo:rerun-if-changed=input\ncargo:rustc-link-search=native=/host/lib"
                    )
                }
                "link-arg" => {
                    manifest["stdout"] =
                        json!("cargo:rerun-if-changed=input\ncargo::rustc-link-arg=@outside.rsp")
                }
                "parent-search" => {
                    manifest["stdout"] = json!(
                        "cargo:rerun-if-changed=input\ncargo::rustc-link-search=${KACHE_OUT_DIR}/../another"
                    )
                }

                "link" => {
                    manifest["symlinks"] = json!([{"name":"dir/link", "target":"../elsewhere"}])
                }
                "ordinal" => artifact = "output-01",
                "checksum" | "oversized-entry-meta" | "valid" => (),
                _ => unreachable!(),
            }
            let mut files = Vec::new();
            for (file, bytes) in [
                (DESCRIPTOR, descriptor.to_string().into_bytes()),
                (MANIFEST_NAME, manifest.to_string().into_bytes()),
                (artifact, b"compiled".to_vec()),
            ] {
                std::fs::write(staged.join(file), &bytes).unwrap();
                let hash = if change == "checksum" && file == DESCRIPTOR {
                    "f".repeat(64)
                } else {
                    blake3::hash(&bytes).to_hex().to_string()
                };
                files.push(json!({"name":file,"size":bytes.len(),"hash":hash,"executable":false}));
            }
            let meta = json!({"cache_key":key, "crate_name":name, "crate_types":["build-script"], "files":files,"stdout":"","stderr":""});
            let mut bytes = serde_json::to_vec(&meta).unwrap();
            match change {
                "oversized-entry-meta" => bytes.resize(16_777_217, b' '),
                "valid" => bytes.resize(16_777_216, b' '),
                _ => (),
            }
            std::fs::write(staged.join("meta.json"), bytes).unwrap();
            let result = import(&store, &key, &image);
            if change == "valid" {
                result.unwrap();
                assert!(store.contains(&key));
                assert_eq!(
                    imported_prediction(&store, &slot).unwrap(),
                    Some(prediction.clone())
                );
            } else {
                assert!(result.is_err(), "{change}");
                assert!(!store.contains(&key), "{change}");
                assert!(!staged.exists(), "{change}");
                assert!(
                    imported_prediction(&store, &slot).unwrap().is_none(),
                    "{change}"
                );
            }
        }
    }

    #[test]
    fn conflicting_remote_declarations_do_not_override_local_or_other_image_predictions() {
        let t = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(t.path().to_path_buf());
        let store = Store::open(&config).unwrap();
        let local = identity("compiler", Some("sha256:a"));
        let other = identity("compiler", Some("sha256:b"));
        let p = recorded_prediction(
            vec!["${KACHE_MANIFEST_DIR}/a".into()],
            vec![],
            false,
            vec![],
            false,
        );
        let q = Prediction {
            inputs: vec!["${KACHE_MANIFEST_DIR}/b".into()],
            ..p.clone()
        };
        let import = |id: &str, p: &Prediction| {
            store
                .record_imported_prediction(&ImportedPrediction {
                    identity: &import_slot(id),
                    schema: PREDICTION_SCHEMA,
                    crate_name: CRATE_NAME,
                    json: &serde_json::to_string(p).unwrap(),
                })
                .unwrap()
        };
        let json = serde_json::to_string(&p).unwrap();
        store
            .record_input_prediction(None, &local, PREDICTION_SCHEMA, Some(CRATE_NAME), &json)
            .unwrap();
        import(&local, &p);
        import(&other, &p);
        import(&local, &p);
        assert_eq!(
            imported_prediction(&store, &local).unwrap(),
            Some(p.clone())
        );
        import(&local, &q);
        import(&local, &p);
        assert!(imported_prediction(&store, &local).unwrap().is_none());
        assert_eq!(stored_prediction(&store, &local).unwrap(), Some(p.clone()));
        assert_eq!(imported_prediction(&store, &other).unwrap(), Some(p));
    }

    #[test]
    fn packs_of_one_binary_for_different_targets_keep_their_own_imported_predictions() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::test_support::test_config(dir.path().join("cache"));
        let image = format!("sha256:{}", "a".repeat(64));
        config.build_script_image = Some(image.clone());
        let store = Store::open(&config).unwrap();
        let binary = "c".repeat(64);
        let targets = ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"];
        let mut predictions = Vec::new();
        for (n, target) in targets.iter().enumerate() {
            let key = format!("{n}").repeat(64);
            let var = format!("CC_{target}");
            let prediction =
                recorded_prediction(vec![], vec![var.clone()], false, Vec::new(), false);
            let staged = store.entry_dir(&key);
            std::fs::create_dir_all(&staged).unwrap();
            let descriptor = json!({"package":"producer", "image":image, "key":key, "binary":binary, "prediction":prediction, "outputs":[]});
            let manifest = json!({
                "version": 1, "directories": [], "empty_files": [], "stderr": "",
                "stdout": format!("cargo:rerun-if-env-changed={var}\n")
            });
            let mut files = Vec::new();
            for (file, bytes) in [
                (DESCRIPTOR, descriptor.to_string().into_bytes()),
                (MANIFEST_NAME, manifest.to_string().into_bytes()),
            ] {
                std::fs::write(staged.join(file), &bytes).unwrap();
                let hash = blake3::hash(&bytes).to_hex().to_string();
                files.push(json!({"name":file,"size":bytes.len(),"hash":hash,"executable":false}));
            }
            let meta = json!({"cache_key":key, "crate_name":package_namespace(&image, "producer"), "crate_types":["build-script"], "target":target, "files":files,"stdout":"","stderr":""});
            std::fs::write(staged.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
            import(&store, &key, &image).unwrap();
            predictions.push(prediction);
        }
        for (target, expected) in targets.iter().zip(&predictions) {
            let environment = Environment {
                out_dir: dir.path().join("out"),
                manifest_dir: dir.path().join("pkg"),
                target: Some((*target).into()),
                ownership_roots: Vec::new(),
                mappings: Vec::new(),
                spellings: Vec::new(),
                base_dirs: Vec::new(),
                dependency_roots: Vec::new(),
            };
            let run = Run {
                store: Store::open(&config).unwrap(),
                config: config.clone(),
                binary_hash: binary.clone(),
                environment,
                start: std::time::Instant::now(),
            };
            assert_eq!(
                run.prediction_in(&run.store).unwrap().as_ref(),
                Some(expected),
                "{target}"
            );
        }
        let unscoped = identity(&binary, Some(&image));
        assert_eq!(imported_prediction(&store, &unscoped).unwrap(), None);
    }

    #[test]
    fn only_runs_shared_within_an_image_have_a_slot_per_target() {
        let dir = tempfile::tempdir().unwrap();
        let slot = |image: Option<&str>, binary: &str, target: Option<&str>| {
            let mut config = crate::test_support::test_config(dir.path().join("cache"));
            config.build_script_image = image.map(String::from);
            let environment = Environment {
                out_dir: dir.path().join("out"),
                manifest_dir: dir.path().join("pkg"),
                target: target.map(Into::into),
                ownership_roots: Vec::new(),
                mappings: Vec::new(),
                spellings: Vec::new(),
                base_dirs: Vec::new(),
                dependency_roots: Vec::new(),
            };
            Run {
                store: Store::open(&config).unwrap(),
                config,
                binary_hash: binary.to_string(),
                environment,
                start: std::time::Instant::now(),
            }
            .identity()
        };
        let (x86, arm) = (
            Some("x86_64-unknown-linux-gnu"),
            Some("aarch64-unknown-linux-gnu"),
        );
        assert_eq!(slot(None, "a", x86), identity("a", None));
        assert_eq!(slot(None, "a", x86), slot(None, "a", arm));

        let image = Some("image");
        assert_ne!(slot(image, "a", x86), slot(image, "a", arm));
        assert_ne!(slot(image, "a", x86), slot(image, "b", x86));
        assert_eq!(slot(image, "a", None), identity("a", image));
        assert_eq!(slot(image, "a", Some("")), identity("a", image));
    }
}
