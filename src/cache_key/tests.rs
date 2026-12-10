use super::*;
use crate::args::RustcArgs;
use crate::native_link_key::WindowsLinkInput;
use crate::test_support::process_state_test_lock;

const GNU_RUSTC_VERSION: &str = "rustc 1.90.0\nhost: x86_64-unknown-linux-gnu\nrelease: 1.90.0\n";
const DARWIN_RUSTC_VERSION: &str = "rustc 1.90.0\nhost: aarch64-apple-darwin\nrelease: 1.90.0\n";

#[test]
fn build_script_artifact_recipe_retires_only_launcher_compilations() {
    let legacy = blake3::Hasher::new().finalize();
    let mut script = blake3::Hasher::new();
    fold_build_script_artifact_recipe(&mut script, true);
    assert_ne!(script.finalize(), legacy);
    assert_eq!(
        script.finalize(),
        blake3::hash(b"build_script_artifact.v2\n")
    );
    let mut ordinary = blake3::Hasher::new();
    fold_build_script_artifact_recipe(&mut ordinary, false);
    assert_eq!(ordinary.finalize(), legacy);
}

#[test]
fn apple_deployment_targets_retire_old_keys_even_when_unset() {
    let legacy = blake3::Hasher::new().finalize();
    for (target, custom) in [
        (Some("aarch64-apple-darwin"), false),
        (Some("aarch64-apple-ios"), false),
        (Some("custom.json"), true),
        (None, false),
    ] {
        let mut hasher = blake3::Hasher::new();
        fold_apple_deployment_targets(&mut hasher, target, custom, &KeyEnv::default());
        assert_ne!(hasher.finalize(), legacy, "{target:?}");
    }
    for target in ["x86_64-unknown-linux-gnu", "apple-unknown-linux-gnu"] {
        let mut hasher = blake3::Hasher::new();
        fold_apple_deployment_targets(
            &mut hasher,
            Some(target),
            false,
            &KeyEnv::from_parts([("MACOSX_DEPLOYMENT_TARGET", "15.0")], None),
        );
        assert_eq!(hasher.finalize(), legacy, "{target}");
    }
}

#[test]
fn apple_library_keys_follow_every_deployment_target_variable() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let source = root.join("lib.rs");
    std::fs::write(&source, "pub fn value() {}\n").unwrap();
    let invocation = client_invocation(&root, &[("OUT_DIR", None)]);
    let hasher = FileHasher::new_for(&invocation);
    let normalizer = PathNormalizer::empty();
    for (name, target) in [
        ("MACOSX_DEPLOYMENT_TARGET", Some("aarch64-apple-darwin")),
        ("IPHONEOS_DEPLOYMENT_TARGET", Some("aarch64-apple-ios")),
        ("TVOS_DEPLOYMENT_TARGET", Some("aarch64-apple-tvos")),
        ("WATCHOS_DEPLOYMENT_TARGET", Some("aarch64-apple-watchos")),
        ("XROS_DEPLOYMENT_TARGET", Some("aarch64-apple-visionos")),
        ("MACOSX_DEPLOYMENT_TARGET", None),
    ] {
        let mut argv = vec![
            "rustc".into(),
            source.to_str().unwrap().into(),
            "--crate-type=rlib".into(),
        ];
        if let Some(target) = target {
            argv.push(format!("--target={target}"));
        }
        let args = RustcArgs::parse_for(&argv, &invocation).unwrap();
        let key = |value: Option<&str>| {
            provide_dep_info(
                DepInfo {
                    source_files: vec![source.clone()],
                    env_deps: vec![],
                },
                None,
            );
            let env = KeyEnv::from_parts(value.map(|value| (name, value)), Some(root.clone()));
            compute_cache_key(&args, &hasher, &normalizer, &env).unwrap()
        };
        let unset = key(None);
        let high = key(Some("26.0"));
        let low = key(Some("18.0"));
        if target.is_some() || cfg!(target_os = "macos") {
            assert_ne!(high, low, "{name}: lowering the target must miss");
            assert_ne!(unset, high, "{name}: setting the target must miss");
            assert_ne!(unset, key(Some("")), "{name}: preserve the exact input");
        } else {
            assert_eq!(unset, high, "non-Apple native keys must stay unchanged");
            assert_eq!(high, low, "non-Apple native keys must stay unchanged");
        }
        assert_eq!(low, key(Some("18.0")), "{name}: stable input must hit");
    }
}

#[test]
fn apple_deployment_targets_are_keyed_for_named_custom_targets() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let source = root.join("lib.rs");
    std::fs::write(&source, "pub fn value() {}\n").unwrap();
    let invocation = client_invocation(
        &root,
        &[
            ("OUT_DIR", None),
            ("RUST_TARGET_PATH", Some(root.as_os_str())),
        ],
    );
    let args = RustcArgs::parse_for(
        &[
            "rustc".into(),
            source.to_str().unwrap().into(),
            "--crate-type=rlib".into(),
            "--target=custom_ios".into(),
        ],
        &invocation,
    )
    .unwrap();
    let hasher = FileHasher::new_for(&invocation);
    let key = |value: Option<&str>| {
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone()],
                env_deps: vec![],
            },
            None,
        );
        let env = KeyEnv::from_parts(
            value.map(|value| ("IPHONEOS_DEPLOYMENT_TARGET", value)),
            Some(root.clone()),
        );
        compute_cache_key(&args, &hasher, &PathNormalizer::empty(), &env).unwrap()
    };
    assert_ne!(key(Some("26.0")), key(Some("18.0")));
    assert_ne!(key(None), key(Some("18.0")));
    assert_eq!(key(Some("18.0")), key(Some("18.0")));
}

fn client_invocation(cwd: &Path, overrides: &[(&str, Option<&std::ffi::OsStr>)]) -> InvocationEnv {
    let captured = InvocationEnv::capture();
    let vars = captured
        .vars_os()
        .filter(|(name, _)| {
            !overrides
                .iter()
                .any(|(key, _)| name.as_os_str() == std::ffi::OsStr::new(*key))
        })
        .chain(overrides.iter().filter_map(|(name, value)| {
            Some((std::ffi::OsString::from(*name), (*value)?.to_owned()))
        }));
    InvocationEnv::from_parts(
        vars,
        Some(cwd.to_path_buf()),
        captured.home_dir().map(Path::to_path_buf),
        captured.temp_dir().to_path_buf(),
    )
}

fn reparse_for_client(args: &RustcArgs, env: &InvocationEnv) -> RustcArgs {
    let mut argv = vec![args.rustc.to_string_lossy().into_owned()];
    if let Some(inner) = &args.inner_rustc {
        argv.push(inner.to_string_lossy().into_owned());
    }
    argv.extend_from_slice(args.raw_args());
    RustcArgs::parse_for(&argv, env).unwrap()
}

#[test]
fn source_identity_uses_a_stable_configured_root() {
    let dir = tempfile::tempdir().unwrap();
    let checkout = dir.path().join("checkout");
    let source = checkout.join("src/lib.rs");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::write(&source, "pub fn value() {}\n").unwrap();
    let normalizer =
        PathNormalizer::empty().with_base_dirs(&[checkout.to_string_lossy().into_owned()]);

    let mut expected = b"<BASE_DIR_0>/".to_vec();
    expected.extend_from_slice(
        source
            .strip_prefix(&checkout)
            .unwrap()
            .to_string_lossy()
            .as_bytes(),
    );
    assert_eq!(
        source_path_identity(&source, &normalizer).unwrap(),
        expected
    );
}

#[test]
fn source_identity_uses_a_configured_external_root_losslessly() {
    let dir = tempfile::tempdir().unwrap();
    let external = dir.path().join("external");
    let source = external.join("generated/value.rs");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::write(&source, "pub const VALUE: u8 = 1;\n").unwrap();
    let normalizer =
        PathNormalizer::empty().with_base_dirs(&[external.to_string_lossy().into_owned()]);

    let mut expected = b"<BASE_DIR_0>/".to_vec();
    expected.extend_from_slice(
        source
            .strip_prefix(&external)
            .unwrap()
            .to_string_lossy()
            .as_bytes(),
    );
    assert_eq!(
        source_path_identity(&source, &normalizer).unwrap(),
        expected
    );
}

#[cfg(unix)]
#[test]
fn source_identity_keeps_distinct_symlink_spellings_of_one_inode() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real.rs");
    let alias = dir.path().join("alias.rs");
    std::fs::write(&real, "pub const VALUE: u8 = 1;\n").unwrap();
    std::os::unix::fs::symlink(&real, &alias).unwrap();

    let real_identity = source_path_identity(&real, &PathNormalizer::empty()).unwrap();
    let alias_identity = source_path_identity(&alias, &PathNormalizer::empty()).unwrap();
    assert_ne!(real_identity, alias_identity);
    assert!(real_identity.starts_with(b"<OPAQUE_PATH>/"));
    assert!(alias_identity.starts_with(b"<OPAQUE_PATH>/"));
}

#[cfg(target_os = "linux")]
#[test]
fn source_identity_opaque_fallback_preserves_non_utf8_bytes() {
    use std::os::unix::ffi::OsStringExt;

    let dir = tempfile::tempdir().unwrap();
    let external = dir.path().join("external");
    std::fs::create_dir_all(&external).unwrap();
    let path_a = external.join(std::ffi::OsString::from_vec(vec![b'a', 0x80]));
    let path_b = external.join(std::ffi::OsString::from_vec(vec![b'a', 0x81]));
    std::fs::write(&path_a, b"same").unwrap();
    std::fs::write(&path_b, b"same").unwrap();
    let identity_a = source_path_identity(&path_a, &PathNormalizer::empty()).unwrap();
    let identity_b = source_path_identity(&path_b, &PathNormalizer::empty()).unwrap();
    assert_ne!(identity_a, identity_b);
    assert!(identity_a.starts_with(b"<OPAQUE_PATH>/"));
    assert!(identity_b.starts_with(b"<OPAQUE_PATH>/"));
}

/// #131 load-bearing invariant: the grouped tee must produce EXACTLY the
/// digest a plain blake3 hasher produces over the same update sequence —
/// per-field tracing can never change a cache key.
#[test]
fn grouped_hasher_main_digest_matches_plain_blake3() {
    let mut plain = blake3::Hasher::new();
    let mut grouped = GroupedHasher::new("compiler");
    for (group, chunk) in [
        ("compiler", b"rustc_version:1.90".as_slice()),
        ("args", b"emit:link\n"),
        ("sources", b"source:abc\n"),
        ("args", b"RUSTFLAGS:-Copt-level=3\n"),
        ("link", b"linker:ld64\n"),
    ] {
        plain.update(chunk);
        grouped.set_group(group);
        grouped.update(chunk);
    }
    let (hash, fields) = grouped.finalize_with_fields();
    assert_eq!(hash, plain.finalize(), "grouping must not perturb the key");
    assert_eq!(
        fields.keys().collect::<Vec<_>>(),
        ["args", "compiler", "link", "sources"],
        "only groups that received bytes appear",
    );
    assert!(fields.values().all(|v| v.len() == KEY_FIELD_HEX));
}

/// #131: bytes route to the CURRENT group, non-contiguous segments of the
/// same group accumulate, and only the touched group's digest changes.
#[test]
fn grouped_hasher_isolates_changes_to_their_group() {
    let build = |rustflags: &[u8]| {
        let mut h = GroupedHasher::new("compiler");
        h.update(b"rustc_version:1.90\n");
        h.set_group("sources");
        h.update(b"source:abc\n");
        h.set_group("args");
        h.update(b"emit:link\n");
        h.update(rustflags);
        h.finalize_with_fields()
    };
    let (key_a, fields_a) = build(b"RUSTFLAGS:-Copt-level=3\n");
    let (key_b, fields_b) = build(b"RUSTFLAGS:-Copt-level=2\n");
    assert_ne!(key_a, key_b);
    assert_ne!(fields_a["args"], fields_b["args"], "args group must differ");
    assert_eq!(fields_a["compiler"], fields_b["compiler"]);
    assert_eq!(fields_a["sources"], fields_b["sources"]);
}

fn parsed_crate_type(crate_type: &str, target: Option<&str>) -> RustcArgs {
    let mut argv = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "probe".to_string(),
        "--crate-type".to_string(),
        crate_type.to_string(),
        "src/lib.rs".to_string(),
    ];
    if let Some(target) = target {
        argv.push("--target".to_string());
        argv.push(target.to_string());
    }
    RustcArgs::parse(&argv).unwrap()
}

fn libc_fold_key(
    args: &RustcArgs,
    rustc_version: &str,
    running_on_linux: bool,
    signature: &str,
) -> Result<String> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"base-key");
    fold_native_host_libc_signature(&mut hasher, args, rustc_version, running_on_linux, |_| {
        Ok(signature.to_string())
    })?;
    Ok(hasher.finalize().to_hex().to_string())
}

#[test]
fn native_linux_linked_outputs_key_host_libc_version() {
    for crate_type in ["bin", "dylib", "cdylib", "proc-macro"] {
        let args = parsed_crate_type(crate_type, None);
        let old = libc_fold_key(&args, GNU_RUSTC_VERSION, true, "2.36").unwrap();
        let new = libc_fold_key(&args, GNU_RUSTC_VERSION, true, "2.39").unwrap();
        assert_ne!(old, new, "{crate_type} must re-key across libc versions");
    }
}

#[test]
fn rlibs_and_cross_targets_do_not_key_host_libc() {
    let rlib = parsed_crate_type("rlib", None);
    assert_eq!(
        libc_fold_key(&rlib, GNU_RUSTC_VERSION, true, "2.36").unwrap(),
        libc_fold_key(&rlib, GNU_RUSTC_VERSION, true, "2.39").unwrap(),
        "portable rlibs must not be tied to the host libc"
    );

    let cross = parsed_crate_type("bin", Some("aarch64-unknown-linux-gnu"));
    assert_eq!(
        libc_fold_key(&cross, GNU_RUSTC_VERSION, true, "2.36").unwrap(),
        libc_fold_key(&cross, GNU_RUSTC_VERSION, true, "2.39").unwrap(),
        "cross-target output must not be tied to the build host libc"
    );

    let explicit_native = parsed_crate_type("bin", Some("x86_64-unknown-linux-gnu"));
    assert_ne!(
        libc_fold_key(&explicit_native, GNU_RUSTC_VERSION, true, "2.36").unwrap(),
        libc_fold_key(&explicit_native, GNU_RUSTC_VERSION, true, "2.39").unwrap(),
        "an explicit rustc-host target is still a native output"
    );
}

#[test]
fn host_libc_probe_is_linux_only_and_fails_closed() {
    let bin = parsed_crate_type("bin", None);
    assert_eq!(
        libc_fold_key(&bin, GNU_RUSTC_VERSION, false, "2.36").unwrap(),
        libc_fold_key(&bin, GNU_RUSTC_VERSION, false, "2.39").unwrap(),
        "non-Linux hosts must not gain a Linux libc component"
    );

    let mut hasher = blake3::Hasher::new();
    let err = fold_native_host_libc_signature(&mut hasher, &bin, GNU_RUSTC_VERSION, true, |_| {
        anyhow::bail!("probe failed")
    })
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("determining native Linux gnu-libc")
    );

    let missing_host = "rustc 1.90.0\nrelease: 1.90.0\n";
    let err = libc_fold_key(&bin, missing_host, true, "2.39").unwrap_err();
    assert!(err.to_string().contains("no host triple"));
}

#[test]
fn metadata_only_outputs_do_not_probe_or_key_host_libc() {
    let mut metadata = parsed_crate_type("bin", None);
    metadata.emit = vec!["metadata".to_string()];
    let mut hasher = blake3::Hasher::new();
    fold_native_host_libc_signature(&mut hasher, &metadata, GNU_RUSTC_VERSION, true, |_| {
        panic!("metadata-only output must not probe libc")
    })
    .unwrap();

    let baseline = blake3::Hasher::new().finalize().to_hex().to_string();
    assert_eq!(hasher.finalize().to_hex().to_string(), baseline);
}

#[test]
fn double_wrapper_uses_inner_rustc_host_banner() {
    let mut bin = parsed_crate_type("bin", None);
    bin.inner_rustc = Some(PathBuf::from("/toolchain/bin/rustc"));
    let version = rustc_version_for_native_link(&bin, "clippy 0.1.90\n", |path| {
        assert_eq!(path, Path::new("/toolchain/bin/rustc"));
        Ok(GNU_RUSTC_VERSION.to_string())
    })
    .unwrap();

    assert_eq!(
        rustc_host_triple(&version),
        Some("x86_64-unknown-linux-gnu")
    );
}

fn dummy_absolute_linker() -> String {
    std::env::temp_dir()
        .join("kache-dummy-cc")
        .to_string_lossy()
        .into_owned()
}

fn parsed_linked_bin(target: Option<&str>) -> RustcArgs {
    let mut argv = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "probe".to_string(),
        "--crate-type".to_string(),
        "bin".to_string(),
        "src/lib.rs".to_string(),
        format!("-Clinker={}", dummy_absolute_linker()),
    ];
    if let Some(target) = target {
        argv.push("--target".to_string());
        argv.push(target.to_string());
    }
    RustcArgs::parse(&argv).unwrap()
}

fn crt_fold_key(
    args: &RustcArgs,
    rustc_version: &str,
    linux: bool,
    macos: bool,
    crt: &str,
    sdk: &str,
    deployment_target: Option<&str>,
) -> Result<String> {
    runtime_fold_key(
        args,
        rustc_version,
        linux,
        macos,
        crt,
        "ld",
        sdk,
        deployment_target,
    )
}

fn runtime_fold_key(
    args: &RustcArgs,
    rustc_version: &str,
    linux: bool,
    macos: bool,
    crt: &str,
    linker: &str,
    sdk: &str,
    deployment_target: Option<&str>,
) -> Result<String> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"base-key");
    fold_native_link_runtime_identity(
        &mut hasher,
        args,
        rustc_version,
        linux,
        macos,
        |_| {
            let mut objects = BTreeMap::new();
            for pair in crt.split(';').filter(|pair| !pair.is_empty()) {
                let (name, digest) = pair.split_once('=').unwrap();
                objects.insert(name.to_string(), digest.to_string());
            }
            Ok(objects)
        },
        |_, _| Ok(linker.to_string()),
        |_| Ok(sdk.to_string()),
        &KeyEnv::from_parts(
            deployment_target.map(|target| ("MACOSX_DEPLOYMENT_TARGET", target)),
            None,
        ),
    )?;
    Ok(hasher.finalize().to_hex().to_string())
}

/// The native-link fold of one linked output under `NIX_LDFLAGS` (unset with
/// `None`), every probe fixed.
fn nix_ldflags_fold_key(args: &RustcArgs, nix_ldflags: Option<&str>) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"base-key");
    fold_native_link_runtime_identity(
        &mut hasher,
        args,
        GNU_RUSTC_VERSION,
        true,
        false,
        |_| Ok(BTreeMap::from([("crt1.o".to_string(), "aaa".to_string())])),
        |_, _| Ok("ld: GNU ld 2.46".to_string()),
        |_| Ok(String::new()),
        &KeyEnv::from_parts(nix_ldflags.map(|flags| ("NIX_LDFLAGS", flags)), None),
    )
    .unwrap();
    hasher.finalize().to_hex().to_string()
}

#[test]
fn a_nix_shells_link_flags_key_the_native_link() {
    // A Nix shell's cc wrapper writes NIX_LDFLAGS' -rpath entries into the
    // RUNPATH of whatever it links; a link keyed without them served a binary
    // with another shell's (or no) library path.
    let bin = parsed_linked_bin(None);
    let unset = nix_ldflags_fold_key(&bin, None);
    let shell = nix_ldflags_fold_key(
        &bin,
        Some("-rpath /nix/store/a-libcxx/lib -L/nix/store/a-libcxx/lib"),
    );
    let other_rpath = nix_ldflags_fold_key(
        &bin,
        Some("-rpath /nix/store/b-libcxx/lib -L/nix/store/a-libcxx/lib"),
    );
    let other_dir = nix_ldflags_fold_key(
        &bin,
        Some("-rpath /nix/store/a-libcxx/lib -L/nix/store/b-libcxx/lib"),
    );
    assert_ne!(
        unset, shell,
        "a link inside a nix shell must not share the bare link's key"
    );
    assert_ne!(
        shell, other_rpath,
        "another -rpath entry is another RUNPATH"
    );
    assert_ne!(
        shell, other_dir,
        "another library directory links other libraries"
    );
}

#[test]
fn nix_flags_preserve_order_and_unpaired_operands() {
    let bin = parsed_linked_bin(None);
    let key = |flags| nix_ldflags_fold_key(&bin, Some(flags));
    assert_eq!(key(""), nix_ldflags_fold_key(&bin, None));
    assert_ne!(key("-L/a -L/b"), key("-L/b -L/a"));
    assert_ne!(key("-L/a -L"), key("-L/a"));
    assert_ne!(key("-L/a -L/a"), key("-L/a"));
}

#[test]
fn nix_ldflags_do_not_key_rlibs_or_cross_links() {
    let rlib = parsed_crate_type("rlib", None);
    assert_eq!(
        nix_ldflags_fold_key(&rlib, Some("-rpath /nix/store/a/lib")),
        nix_ldflags_fold_key(&rlib, None),
        "an rlib is linked by nobody here; its key must stay shared with every host"
    );
    let cross = parsed_linked_bin(Some("aarch64-unknown-linux-gnu"));
    assert_eq!(
        nix_ldflags_fold_key(&cross, Some("-rpath /nix/store/a/lib")),
        nix_ldflags_fold_key(&cross, None),
    );
}

#[test]
fn native_linux_linked_outputs_key_crt_object_hashes() {
    let args = parsed_linked_bin(None);
    let old = crt_fold_key(
        &args,
        GNU_RUSTC_VERSION,
        true,
        false,
        "crt1.o=aaa;libc.so.6=bbb",
        "",
        None,
    )
    .unwrap();
    let new = crt_fold_key(
        &args,
        GNU_RUSTC_VERSION,
        true,
        false,
        "crt1.o=aaa;libc.so.6=ccc",
        "",
        None,
    )
    .unwrap();
    assert_ne!(old, new, "libc object bytes must re-key the native link");
}

#[test]
fn rlibs_and_cross_targets_do_not_key_crt_or_sdk() {
    let rlib = parsed_crate_type("rlib", None);
    assert_eq!(
        crt_fold_key(
            &rlib,
            GNU_RUSTC_VERSION,
            true,
            true,
            "crt1.o=aaa;libc.so.6=bbb",
            "14.0 (a)",
            Some("11.0"),
        )
        .unwrap(),
        crt_fold_key(
            &rlib,
            GNU_RUSTC_VERSION,
            true,
            true,
            "crt1.o=zzz;libc.so.6=yyy",
            "15.0 (b)",
            Some("12.0"),
        )
        .unwrap(),
        "portable rlibs must not be tied to CRT/SDK identity"
    );

    let cross = parsed_linked_bin(Some("aarch64-unknown-linux-gnu"));
    assert_eq!(
        crt_fold_key(
            &cross,
            GNU_RUSTC_VERSION,
            true,
            false,
            "crt1.o=aaa;libc.so.6=bbb",
            "",
            None,
        )
        .unwrap(),
        crt_fold_key(
            &cross,
            GNU_RUSTC_VERSION,
            true,
            false,
            "crt1.o=zzz;libc.so.6=yyy",
            "",
            None,
        )
        .unwrap(),
        "cross-target output must not be tied to the build host CRT"
    );
}

#[test]
fn native_linux_crt_probe_fails_closed() {
    let bin = parsed_linked_bin(None);
    let mut hasher = blake3::Hasher::new();
    let err = fold_native_link_runtime_identity(
        &mut hasher,
        &bin,
        GNU_RUSTC_VERSION,
        true,
        false,
        |_| anyhow::bail!("no startup object"),
        |_, _| unreachable!("the linker is placed after the CRT objects"),
        |_| unreachable!("linux fold must not probe the macOS SDK"),
        &KeyEnv::default(),
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("determining native Linux CRT/libc identity")
    );
}

#[test]
fn native_linux_links_key_the_linker_their_driver_runs() {
    let args = parsed_linked_bin(None);
    let key = |linker: &str| {
        runtime_fold_key(
            &args,
            GNU_RUSTC_VERSION,
            true,
            false,
            "crt1.o=aaa;libc.so.6=bbb",
            linker,
            "",
            None,
        )
        .unwrap()
    };
    assert_ne!(
        key("mold-2.42.1-digest"),
        key("mold-3.0.0-digest"),
        "a new linker behind the same driver must re-key the link"
    );
}

#[test]
fn native_linux_linker_probe_fails_closed() {
    let bin = parsed_linked_bin(None);
    let err = fold_native_link_runtime_identity(
        &mut blake3::Hasher::new(),
        &bin,
        GNU_RUSTC_VERSION,
        true,
        false,
        |_| {
            Ok(BTreeMap::from([
                ("crt1.o".to_string(), "aaa".to_string()),
                ("libc.so.6".to_string(), "bbb".to_string()),
            ]))
        },
        |_, _| anyhow::bail!("ld.mold is not installed"),
        |_| unreachable!("linux fold must not probe the macOS SDK"),
        &KeyEnv::default(),
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("identifying the linker the native Linux link runs"),
        "{err:#}"
    );
}

#[test]
fn rustc_runs_bundled_lld_only_where_it_is_the_default() {
    let bin = |flags: &[&str], target: Option<&str>| {
        let mut argv: Vec<String> = [
            "rustc",
            "--crate-name",
            "probe",
            "--crate-type",
            "bin",
            "src/main.rs",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        argv.extend(flags.iter().map(|flag| flag.to_string()));
        if let Some(target) = target {
            argv.extend(["--target".to_string(), target.to_string()]);
        }
        RustcArgs::parse(&argv).unwrap()
    };
    let x86_64 = |release: &str| {
        format!("rustc {release}\nhost: x86_64-unknown-linux-gnu\nrelease: {release}\n")
    };
    assert!(rustc_defaults_to_bundled_lld(
        &bin(&[], None),
        &x86_64("1.90.0")
    ));
    assert!(rustc_defaults_to_bundled_lld(
        &bin(&[], None),
        &x86_64("1.99.1")
    ));
    assert!(rustc_defaults_to_bundled_lld(
        &bin(&[], None),
        &x86_64("1.100.0-nightly")
    ));
    assert!(!rustc_defaults_to_bundled_lld(
        &bin(&[], None),
        &x86_64("1.89.0")
    ));
    assert!(!rustc_defaults_to_bundled_lld(
        &bin(&[], None),
        DARWIN_RUSTC_VERSION
    ));
    assert!(!rustc_defaults_to_bundled_lld(
        &bin(&[], Some("aarch64-unknown-linux-gnu")),
        &x86_64("1.90.0")
    ));
    for flag in [
        "-Clinker-features=-lld",
        "-Clink-self-contained=-linker",
        "-Clinker-flavor=gnu-cc",
    ] {
        assert!(
            !rustc_defaults_to_bundled_lld(&bin(&[flag], None), &x86_64("1.90.0")),
            "{flag}"
        );
    }
}

/// With rustc's bundled lld in the default position, the link runs the
/// `ld.lld` in rustc's `gcc-ld`, not the system `ld` on PATH.
#[cfg(unix)]
#[test]
fn rustcs_bundled_lld_is_the_linker_when_rustc_defaults_to_it() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let bin = root.join("bin");
    let sysroot = root.join("sysroot");
    let gcc_ld = sysroot.join("lib/rustlib/x86_64-unknown-linux-gnu/bin/gcc-ld");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir_all(&gcc_ld).unwrap();
    let driver = root.join("cc");
    kache_fs::testutil::write_executable(
        &driver,
        "#!/bin/sh\ndirs=\"\"\nfor arg in \"$@\"; do case \"$arg\" in -B*) dirs=\"$dirs ${arg#-B}\" ;; -print-prog-name=*) name=${arg#-print-prog-name=}; for dir in $dirs; do if [ -x \"$dir/$name\" ]; then echo \"$dir/$name\"; exit 0; fi; done; echo \"$name\" ;; esac; done\n",
    );
    kache_fs::testutil::write_executable(&bin.join("ld"), "system ld");
    kache_fs::testutil::write_executable(&bin.join("ld.lld"), "system lld");
    kache_fs::testutil::write_executable(&gcc_ld.join("ld.lld"), "rustc's lld");
    let env = InvocationEnv::from_parts([("PATH", &bin)], Some(root.clone()), None, root.clone());
    let args = |flags: &[&str]| {
        let mut argv: Vec<String> = [
            "rustc",
            "--crate-name",
            "probe",
            "--crate-type",
            "bin",
            "src/main.rs",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        argv.extend(["--sysroot".to_string(), sysroot.display().to_string()]);
        argv.extend(flags.iter().map(|flag| flag.to_string()));
        RustcArgs::parse_for(&argv, &env).unwrap()
    };
    let x86_64 = "rustc 1.90.0\nhost: x86_64-unknown-linux-gnu\nrelease: 1.90.0\n";
    let linker = |flags: &[&str], version: &str| {
        native_linker_for(&args(flags), version, &driver, None, &env).unwrap()
    };

    assert_eq!(linker(&[], x86_64), gcc_ld.join("ld.lld"));
    assert_eq!(
        linker(&["-Clinker-features=-lld"], x86_64),
        bin.join("ld"),
        "opting out of rustc's lld links with the system ld"
    );
    assert_eq!(
        linker(
            &[],
            "rustc 1.89.0\nhost: x86_64-unknown-linux-gnu\nrelease: 1.89.0\n"
        ),
        bin.join("ld")
    );
    std::fs::remove_file(gcc_ld.join("ld.lld")).unwrap();
    assert_eq!(
        linker(&[], x86_64),
        bin.join("ld"),
        "a sysroot without rustc's lld leaves the system ld"
    );
}

/// Placement, the production file hasher and the fold together: the same
/// driver, flags and path with a new linker behind them give a new key.
#[cfg(unix)]
#[test]
fn a_new_linker_behind_the_same_driver_changes_the_native_link_key() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let bin = root.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let driver = root.join("cc");
    kache_fs::testutil::write_executable(
        &driver,
        "#!/bin/sh\nfor arg in \"$@\"; do case \"$arg\" in -print-prog-name=*) echo \"${arg#-print-prog-name=}\" ;; esac; done\n",
    );
    kache_fs::testutil::write_executable(&bin.join("ld.mold"), "mold 2.42.1");
    let env = InvocationEnv::from_parts([("PATH", &bin)], Some(root.clone()), None, root.clone());
    let args = RustcArgs::parse_for(
        &[
            "rustc".to_string(),
            "--crate-name".to_string(),
            "probe".to_string(),
            "--crate-type".to_string(),
            "bin".to_string(),
            "src/main.rs".to_string(),
            format!("-Clinker={}", driver.display()),
            "-Clink-arg=-fuse-ld=mold".to_string(),
        ],
        &env,
    )
    .unwrap();
    let memo = root.join("probes");
    let hasher = FileHasher::new_for(&env);
    let key = || {
        let mut fold = blake3::Hasher::new();
        fold_native_link_runtime_identity_for(
            &mut fold,
            &args,
            GNU_RUSTC_VERSION,
            true,
            false,
            |_| {
                Ok(BTreeMap::from([
                    ("crt1.o".to_string(), "aaa".to_string()),
                    ("libc.so.6".to_string(), "bbb".to_string()),
                ]))
            },
            |driver, rustc_version| {
                let search = Default::default();
                let memo = Some((memo.as_path(), &search));
                let linker = native_linker_for(&args, rustc_version, driver, memo, &env)?;
                hasher.hash(&linker)
            },
            |_| unreachable!("linux fold must not probe the macOS SDK"),
            &KeyEnv::default(),
            &env,
        )
        .unwrap();
        fold.finalize().to_hex().to_string()
    };
    let old = key();
    assert_eq!(key(), old);
    kache_fs::testutil::write_executable(&bin.join("ld.mold"), "mold 3.0.0");
    assert_ne!(key(), old, "an upgraded linker must re-key the link");
}

/// Two wrapper scripts that `-C linker` names answer `--version` and place
/// the CRT objects as the compiler they wrap does, but link differently (one
/// adds `-no-pie`, one asks for RELR relocations): their links key apart, by
/// the wrappers' bytes. A link through the `cc` on PATH folds no driver
/// bytes, so its key stays what it was.
#[cfg(unix)]
#[test]
fn a_wrapper_named_by_linker_keys_its_links_by_its_own_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let bin = root.join("bin");
    std::fs::create_dir_all(root.join("lib")).unwrap();
    std::fs::create_dir_all(&bin).unwrap();
    for file in ["crt1.o", "crti.o", "libc.so"] {
        std::fs::write(root.join("lib").join(file), file).unwrap();
    }
    let compiler = |extra: &str| {
        format!(
            r#"#!/bin/sh
# {extra}
case "$1" in
    --version) echo "cc (GCC) 15.2.0" ;;
    -print-search-dirs) printf 'libraries: =%s/lib\n' "$PWD" ;;
    -print-file-name=*)
        name=${{1#-print-file-name=}}
        if [ -f "$PWD/lib/$name" ]; then printf '%s\n' "$PWD/lib/$name"; else printf '%s\n' "$name"; fi ;;
esac
"#
        )
    };
    kache_fs::testutil::write_executable(&bin.join("cc"), compiler("the compiler"));
    let no_pie = root.join("cc-no-pie");
    let relr = root.join("cc-relr");
    kache_fs::testutil::write_executable(&no_pie, compiler("adds -no-pie"));
    kache_fs::testutil::write_executable(&relr, compiler("adds -Wl,-z,pack-relative-relocs"));
    let env = InvocationEnv::from_parts(
        [("PATH", bin.to_str().unwrap())],
        Some(root.clone()),
        None,
        root.clone(),
    );
    let memo = root.join("probes");
    let hash = |path: &Path| -> Result<String> {
        Ok(blake3::hash(&std::fs::read(path)?).to_hex().to_string())
    };
    let objects = |driver: &Path| {
        native_linux_link_objects_for(&memo, driver, hash, &Default::default(), &env).unwrap()
    };

    assert_eq!(objects(&no_pie)["crt1.o"], objects(&relr)["crt1.o"]);
    assert_ne!(
        objects(&no_pie),
        objects(&relr),
        "two wrappers with one banner must not share a link key"
    );
    let through_cc = objects(&bin.join("cc"));
    assert_eq!(
        through_cc,
        crate::native_link_key::probe_linux_crt_objects_memoized_for(
            &memo,
            &bin.join("cc"),
            hash,
            &Default::default(),
            &env
        )
        .unwrap(),
        "a link through the PATH's cc keeps its key"
    );
    let alias = root.join("gcc");
    std::os::unix::fs::symlink(bin.join("cc"), &alias).unwrap();
    assert_eq!(
        objects(&alias),
        through_cc,
        "a symlink to the PATH's cc is that cc"
    );
}

/// The SDK identity the macOS link tests start from.
#[cfg(unix)]
const MACOS_SDK_IDENTITY: &str = "15.0 (24A348)";

/// A temporary root whose `bin`, the snapshot PATH, holds a `cc`. Nothing
/// runs it: the key reads the drivers' bytes only.
#[cfg(unix)]
fn macos_link_fixture() -> (tempfile::TempDir, PathBuf, InvocationEnv) {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let bin = root.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    kache_fs::testutil::write_executable(
        &bin.join("cc"),
        "#!/bin/sh\necho 'Apple clang version 17.0.0'\n",
    );
    let env = InvocationEnv::from_parts(
        [("PATH", bin.to_str().unwrap())],
        Some(root.clone()),
        None,
        root.clone(),
    );
    (directory, root, env)
}

#[cfg(unix)]
fn content_hash(path: &Path) -> Result<String> {
    Ok(blake3::hash(&std::fs::read(path)?).to_hex().to_string())
}

/// What a native macOS link of a bin crate folds as its SDK identity, with
/// `-C linker` naming `linker` when given.
#[cfg(unix)]
fn macos_link_identity(linker: Option<&str>, env: &InvocationEnv) -> Result<String> {
    let mut argv = ["rustc", "--crate-name", "app", "--crate-type", "bin"]
        .map(String::from)
        .to_vec();
    argv.push("src/main.rs".to_string());
    if let Some(linker) = linker {
        argv.push(format!("-Clinker={linker}"));
    }
    let args = RustcArgs::parse_for(&argv, env).unwrap();
    native_macos_link_identity_for(MACOS_SDK_IDENTITY.to_string(), &args, content_hash, env)
}

/// The case in #1966: two wrappers that `-C linker` names answer `--version`
/// as the `cc` they run does and differ only in what they pass it, one making
/// clang run a linker that does not exist. Their links key apart from each
/// other and from a link through `cc`, by the wrappers' bytes.
#[cfg(unix)]
#[test]
fn a_wrapper_named_by_linker_keys_its_macos_links_by_its_own_bytes() {
    let (_directory, root, env) = macos_link_fixture();
    let bin = root.join("bin");
    kache_fs::testutil::write_executable(
        &bin.join("cc-bogus"),
        "#!/bin/sh\nexec cc --ld-path=/nonexistent/ld \"$@\"\n",
    );
    kache_fs::testutil::write_executable(&bin.join("cc-plain"), "#!/bin/sh\nexec cc \"$@\"\n");

    let bogus = macos_link_identity(Some("cc-bogus"), &env).unwrap();
    let plain = macos_link_identity(Some("cc-plain"), &env).unwrap();
    assert_eq!(
        bogus,
        format!(
            "{MACOS_SDK_IDENTITY}\nlink_driver={}",
            content_hash(&bin.join("cc-bogus")).unwrap()
        ),
        "the wrapper's bytes follow the SDK identity"
    );
    assert_ne!(
        bogus, plain,
        "two wrappers with one banner must not share a link key"
    );
    assert_ne!(
        plain, MACOS_SDK_IDENTITY,
        "a wrapper must not key as the cc it runs"
    );
}

/// A link without `-C linker` runs the `cc` on PATH and folds the SDK
/// identity alone, as it did before #1966, so no macOS link key changes.
#[cfg(unix)]
#[test]
fn a_macos_link_through_the_path_cc_keeps_its_sdk_identity() {
    let (_directory, _root, env) = macos_link_fixture();
    assert_eq!(macos_link_identity(None, &env).unwrap(), MACOS_SDK_IDENTITY);
}

#[cfg(unix)]
#[test]
fn a_symlink_to_the_path_cc_keeps_the_macos_sdk_identity() {
    let (_directory, root, env) = macos_link_fixture();
    let alias = root.join("clang");
    std::os::unix::fs::symlink(root.join("bin").join("cc"), &alias).unwrap();
    assert_eq!(
        macos_link_identity(Some(alias.to_str().unwrap()), &env).unwrap(),
        MACOS_SDK_IDENTITY,
        "a symlink to the PATH's cc is that cc"
    );
}

/// A driver the key cannot read passes the link through: a path that names
/// no file, or a name the client's PATH does not hold.
#[cfg(unix)]
#[test]
fn a_macos_link_through_a_missing_driver_is_not_keyed() {
    let (_directory, root, env) = macos_link_fixture();
    let missing = root.join("cc-missing");
    let error = macos_link_identity(Some(missing.to_str().unwrap()), &env).unwrap_err();
    assert!(
        format!("{error:#}").contains("hashing the native macOS link driver"),
        "{error:#}"
    );
    let error = macos_link_identity(Some("cc-missing"), &env).unwrap_err();
    assert!(
        format!("{error:#}").contains("no cc/linker driver"),
        "{error:#}"
    );
}

/// The whole key on a Mac, with the real SDK: `compute_key_into` hands the
/// SDK identity through `native_macos_link_identity_for`, so the #1966
/// wrapper keys apart from a link through `cc` and from another wrapper,
/// and naming the PATH's `cc` keys as a link without `-C linker` does.
#[cfg(target_os = "macos")]
#[test]
fn a_macos_bin_keys_a_linker_wrapper_by_its_bytes() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("main.rs");
    std::fs::write(&source, b"fn main() {}").unwrap();
    let bogus = dir.path().join("cc-bogus");
    let plain = dir.path().join("cc-plain");
    kache_fs::testutil::write_executable(
        &bogus,
        "#!/bin/sh\nexec cc --ld-path=/nonexistent/ld \"$@\"\n",
    );
    kache_fs::testutil::write_executable(&plain, "#!/bin/sh\nexec cc \"$@\"\n");
    let invocation = client_invocation(dir.path(), &[]);
    let fh = FileHasher::new_for(&invocation);
    let pn = PathNormalizer::empty();
    let key = |linker: Option<&str>| {
        let mut argv = vec![
            "rustc".to_string(),
            "--crate-name".to_string(),
            "app".to_string(),
            source.to_string_lossy().to_string(),
            "--crate-type".to_string(),
            "bin".to_string(),
        ];
        argv.extend(linker.map(|linker| format!("-Clinker={linker}")));
        let mut parsed = RustcArgs::parse_for(&argv, &invocation).unwrap();
        parsed.source_file = None;
        compute_cache_key(&parsed, &fh, &pn, &KeyEnv::default()).unwrap()
    };
    let through_cc = key(None);
    assert_eq!(
        key(Some("cc")),
        through_cc,
        "naming the PATH's cc keeps the key"
    );
    let bogus = key(Some(bogus.to_str().unwrap()));
    assert_ne!(
        bogus, through_cc,
        "a wrapper must not key as the cc it runs"
    );
    assert_ne!(
        bogus,
        key(Some(plain.to_str().unwrap())),
        "two wrappers with one banner must not share a link key"
    );
}

#[test]
fn cross_target_and_library_outputs_place_no_linker() {
    for args in [
        parsed_linked_bin(Some("aarch64-unknown-linux-gnu")),
        parsed_crate_type("rlib", None),
    ] {
        fold_native_link_runtime_identity(
            &mut blake3::Hasher::new(),
            &args,
            GNU_RUSTC_VERSION,
            true,
            false,
            |_| panic!("no CRT probe for {:?}", args.crate_types),
            |_, _| panic!("no linker probe for {:?}", args.crate_types),
            |_| panic!("no SDK probe for {:?}", args.crate_types),
            &KeyEnv::default(),
        )
        .unwrap();
    }
}

#[test]
fn native_macos_linked_outputs_key_sdk_identity() {
    let args = parsed_linked_bin(None);
    let old = crt_fold_key(
        &args,
        DARWIN_RUSTC_VERSION,
        false,
        true,
        "",
        "14.0 (23A344)",
        None,
    )
    .unwrap();
    let new = crt_fold_key(
        &args,
        DARWIN_RUSTC_VERSION,
        false,
        true,
        "",
        "15.0 (24A348)",
        None,
    )
    .unwrap();
    assert_ne!(old, new, "SDK identity must re-key the native macOS link");

    let with_dt = crt_fold_key(
        &args,
        DARWIN_RUSTC_VERSION,
        false,
        true,
        "",
        "14.0 (23A344)",
        Some("11.0"),
    )
    .unwrap();
    assert_ne!(
        old, with_dt,
        "MACOSX_DEPLOYMENT_TARGET must re-key when set"
    );
    let empty_dt = crt_fold_key(
        &args,
        DARWIN_RUSTC_VERSION,
        false,
        true,
        "",
        "14.0 (23A344)",
        Some(""),
    )
    .unwrap();
    assert_eq!(old, empty_dt, "an empty MACOSX_DEPLOYMENT_TARGET is unset");
}

const WINDOWS_RUSTC_VERSION: &str = "rustc 1.90.0\nhost: x86_64-pc-windows-msvc\nrelease: 1.90.0\n";
const WINDOWS_GNU_RUSTC_VERSION: &str =
    "rustc 1.90.0\nhost: x86_64-pc-windows-gnu\nrelease: 1.90.0\n";

fn windows_fold_key_on_host(
    args: &RustcArgs,
    version: &str,
    identity: &str,
    running_on_windows: bool,
) -> Result<String> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"base-key");
    fold_native_windows_msvc_identity(
        &mut hasher,
        args,
        version,
        running_on_windows,
        |_, _, _| Ok(identity.to_string()),
    )?;
    Ok(hasher.finalize().to_hex().to_string())
}

fn windows_fold_key(args: &RustcArgs, version: &str, identity: &str) -> Result<String> {
    windows_fold_key_on_host(args, version, identity, true)
}

#[test]
fn native_windows_msvc_identity_keys_only_native_link_outputs() {
    let bin = parsed_crate_type("bin", None);
    let old = windows_fold_key(&bin, WINDOWS_RUSTC_VERSION, "toolset=14.4").unwrap();
    let new = windows_fold_key(&bin, WINDOWS_RUSTC_VERSION, "toolset=14.5").unwrap();
    assert_ne!(old, new);

    let mut metadata = bin.clone();
    metadata.emit = vec!["metadata".into()];
    assert_eq!(
        windows_fold_key(&metadata, WINDOWS_RUSTC_VERSION, "probe must not run").unwrap(),
        windows_fold_key(&metadata, WINDOWS_RUSTC_VERSION, "anything").unwrap()
    );

    let cross = parsed_crate_type("bin", Some("aarch64-pc-windows-msvc"));
    assert!(
        windows_fold_key(&cross, WINDOWS_RUSTC_VERSION, "probe must not run").is_err(),
        "cross-target Windows MSVC links must pass through until target identity is modeled"
    );

    let gnu = parsed_crate_type("bin", Some("x86_64-pc-windows-gnu"));
    assert_eq!(
        windows_fold_key(&gnu, WINDOWS_RUSTC_VERSION, "probe must not run").unwrap(),
        windows_fold_key(&gnu, WINDOWS_RUSTC_VERSION, "anything").unwrap()
    );

    let rlib = parsed_crate_type("rlib", None);
    assert_eq!(
        windows_fold_key(&rlib, WINDOWS_RUSTC_VERSION, "probe must not run").unwrap(),
        windows_fold_key(&rlib, WINDOWS_RUSTC_VERSION, "anything").unwrap()
    );

    assert_eq!(
        windows_fold_key_on_host(&bin, WINDOWS_RUSTC_VERSION, "probe must not run", false).unwrap(),
        windows_fold_key_on_host(&bin, WINDOWS_RUSTC_VERSION, "anything", false).unwrap(),
        "a non-Windows host must not probe native MSVC inputs"
    );
}

#[test]
fn native_windows_msvc_detection_requires_a_windows_linked_executable() {
    let bin = parsed_crate_type("bin", None);
    let mut metadata = bin.clone();
    metadata.emit = vec!["metadata".into()];
    let rlib = parsed_crate_type("rlib", None);

    for (args, running_on_windows) in [(&bin, false), (&metadata, true), (&rlib, true)] {
        assert!(
            !is_native_windows_msvc_link(
                args,
                WINDOWS_RUSTC_VERSION,
                running_on_windows,
                |_| unreachable!("the supplied rustc version must be reused"),
            )
            .unwrap()
        );
    }

    // Both halves of the admission must hold: the target must be the host
    // and the host must be MSVC. A cross target on an MSVC host and a
    // native build on a GNU host each fail one half.
    let cross = parsed_crate_type("bin", Some("x86_64-unknown-linux-gnu"));
    for (args, version) in [
        (&cross, WINDOWS_RUSTC_VERSION),
        (&bin, WINDOWS_GNU_RUSTC_VERSION),
    ] {
        assert!(
            !is_native_windows_msvc_link(args, version, true, |_| unreachable!(
                "the supplied rustc version must be reused"
            ))
            .unwrap(),
            "{version:?} must not admit {:?}",
            args.target
        );
    }
}

#[test]
fn native_windows_msvc_ignores_unrelated_generic_cc_identity() {
    let bin = parsed_crate_type("bin", None);
    assert!(
        is_native_windows_msvc_link(&bin, WINDOWS_RUSTC_VERSION, true, |_| unreachable!(
            "non-nested rustc must use the supplied version"
        ),)
        .unwrap()
    );

    let fold = |identity: &str| {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"base-key");
        fold_generic_linker_identity(&mut hasher, &bin, true, |_| Some(identity.to_string()));
        hasher.finalize()
    };
    assert_eq!(
        fold("unrelated MinGW cc"),
        fold("no cc installed"),
        "native MSVC keys must not depend on an unrelated generic cc probe"
    );

    let mut generic = blake3::Hasher::new();
    generic.update(b"base-key");
    fold_generic_linker_identity(&mut generic, &bin, false, |_| {
        Some("actual generic linker".into())
    });
    assert_ne!(generic.finalize(), fold("anything"));
}

/// Run `f` under a subscriber that records every level, and return its
/// result with the log text.
fn with_key_trace<R>(f: impl FnOnce() -> R) -> (R, String) {
    // While the capture is the only live dispatcher, tracing registers a
    // callsite against the default of whichever thread reaches it first. A
    // parallel test thread with no subscriber then caches it as disabled,
    // and the capture loses its events. A second dispatcher, kept for the
    // whole run, makes registration ask every dispatcher, this one included.
    static PEER: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
    PEER.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
    struct Capture(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let output = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = std::sync::Arc::clone(&output);
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .without_time()
        .with_ansi(false)
        .with_writer(move || Capture(std::sync::Arc::clone(&writer)))
        .finish();
    let result = tracing::subscriber::with_default(subscriber, f);
    let log = String::from_utf8(output.lock().unwrap().clone()).unwrap();
    (result, log)
}

/// The key trace shows the linker banner a linked output folds, and no
/// banner for a native MSVC link, which does not fold it.
#[test]
fn generic_linker_identity_is_traced_as_folded() {
    let bin = parsed_crate_type("bin", None);
    let banner = "Apple clang version 17.0.0 (clang-1700.0.13.5)";
    let trace = |native_windows_msvc: bool| {
        with_key_trace(|| {
            fold_generic_linker_identity(
                &mut blake3::Hasher::new(),
                &bin,
                native_windows_msvc,
                |_| Some(banner.to_string()),
            )
        })
        .1
    };
    let log = trace(false);
    assert!(
        log.contains(&format!("[key:probe] linker={banner}")),
        "{log}"
    );
    let log = trace(true);
    assert!(!log.contains("linker="), "{log}");
}

/// The probe gets the linker `-C linker` names, the MSVC architecture and
/// rustc's host, whose tool directory rustc searches for that linker.
#[test]
fn native_windows_msvc_probe_gets_linker_architecture_and_host() {
    let bin = RustcArgs::parse(&[
        "rustc".into(),
        "--crate-type=bin".into(),
        "src/main.rs".into(),
        "-Clinker=rust-lld.exe".into(),
    ])
    .unwrap();
    let mut seen = None;
    fold_native_windows_msvc_identity(
        &mut blake3::Hasher::new(),
        &bin,
        WINDOWS_RUSTC_VERSION,
        true,
        |linker, architecture, host| {
            seen = Some((
                linker.map(Path::to_path_buf),
                architecture.to_string(),
                host.to_string(),
            ));
            Ok("identity".into())
        },
    )
    .unwrap();
    assert_eq!(
        seen,
        Some((
            Some(PathBuf::from("rust-lld.exe")),
            "x64".to_string(),
            "x86_64-pc-windows-msvc".to_string()
        ))
    );
}

#[test]
fn rust_lld_keys_only_with_a_flavor_that_runs_it_as_lld_link() {
    let fold = |flags: &[&str]| {
        let mut argv: Vec<String> = ["rustc", "--crate-type=bin", "src/main.rs"]
            .map(String::from)
            .to_vec();
        argv.extend(flags.iter().map(|flag| flag.to_string()));
        let args = RustcArgs::parse(&argv).unwrap();
        let mut probed = false;
        let result = fold_native_windows_msvc_identity(
            &mut blake3::Hasher::new(),
            &args,
            WINDOWS_RUSTC_VERSION,
            true,
            |_, _, _| {
                probed = true;
                Ok("identity".into())
            },
        );
        (result, probed)
    };
    for flags in [
        &["-Clinker=rust-lld.exe"][..],
        &["-Clinker=rust-lld"],
        &["-Clinker=rust-lld.exe", "-Clinker-flavor=lld-link"],
        &["-Clinker=rust-lld.exe", "-Clinker-flavor=msvc-lld"],
        &["-Clinker=RUST-LLD.EXE", "-Clinker-flavor=lld-link"],
        &["-Clinker-flavor=msvc"],
    ] {
        let (result, probed) = fold(flags);
        assert!(result.is_ok() && probed, "{flags:?}");
    }
    for flags in [
        &["-Clinker=rust-lld.exe", "-Clinker-flavor=msvc"][..],
        &["-Clinker=rust-lld.exe", "-Clinker-flavor=gcc"],
        // rustc infers the flavor from the stem case-sensitively.
        &["-Clinker=RUST-LLD.EXE"],
        &[
            "-Clinker=rust-lld.exe",
            "-Clinker-flavor=lld-link",
            "-Clinker-features=-lld",
        ],
    ] {
        let (result, probed) = fold(flags);
        let error = format!("{:#}", result.unwrap_err());
        assert!(error.contains("as lld-link"), "{flags:?}: {error}");
        assert!(!probed, "{flags:?}");
    }
}

#[test]
fn native_windows_msvc_identity_probe_failure_is_cache_failure() {
    let bin = parsed_crate_type("bin", None);
    let mut hasher = blake3::Hasher::new();
    let error = fold_native_windows_msvc_identity(
        &mut hasher,
        &bin,
        WINDOWS_RUSTC_VERSION,
        true,
        |_, _, _| anyhow::bail!("ambiguous toolchain"),
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("native Windows MSVC link identity")
    );
}

#[test]
fn windows_native_link_search_dirs_include_l_and_libpath_and_reject_ambiguity() {
    let dir = tempfile::tempdir().unwrap();
    let native = dir.path().join("native");
    let libpath = dir.path().join("libpath");
    std::fs::create_dir_all(&native).unwrap();
    std::fs::create_dir_all(&libpath).unwrap();
    // `-l static=foo` resolves to `foo.lib` through the modeled search
    // dirs and is hashed by the identity; only `-C link-arg` inputs are
    // classified.
    let args = RustcArgs::parse(&[
        "rustc".into(),
        "--crate-type=bin".into(),
        "-l".into(),
        "static=foo".into(),
        "-L".into(),
        format!("native={}", native.display()),
        format!("-Clink-arg=/LIBPATH:{}", libpath.display()),
    ])
    .unwrap();
    assert_eq!(args.link_libs, vec!["static=foo".to_string()]);
    assert_eq!(
        windows_native_link_search_dirs(&args).unwrap(),
        WindowsNativeLinkSearchDirs {
            rustc: vec![native.clone()],
            linker: vec![native, libpath],
            files: vec![],
            default_libraries: vec![],
        }
    );

    let ambiguous = RustcArgs::parse(&[
        "rustc".into(),
        "--crate-type=bin".into(),
        "-Clink-args=/DEFAULTLIB:foo /LIBPATH".into(),
    ])
    .unwrap();
    assert!(windows_native_link_search_dirs(&ambiguous).is_err());

    for linker_arg in [
        "foo.lib",
        "/DEFAULTLIB:foo",
        "-defaultlib:foo",
        "/DEFAULTLIB:foo.lib",
        "app.res",
        "APP.RES",
        r"C:\",
        "Z:/",
        r"\\",
        "extra.obj",
        "exports.exp",
        "/DEF:exports.def",
        "-def:exports.def",
        "-Wl,/def:exports.def",
        "/MANIFESTINPUT:extra.manifest",
        "/MANIFESTFILE:app.exe.manifest",
        "/PDBSTRIPPED:app.public.pdb",
    ] {
        let args = RustcArgs::parse(&[
            "rustc".into(),
            "--crate-type=bin".into(),
            format!("-Clink-arg={linker_arg}"),
        ])
        .unwrap();
        let error = windows_native_link_search_dirs(&args).unwrap_err();
        assert!(
            error.to_string().contains("not cacheable"),
            "unmodeled Windows link input must fail closed: {linker_arg}: {error:#}"
        );
    }
}

#[test]
fn windows_defaultlib_requests_are_not_rustc_libraries() {
    use crate::native_link_key::WindowsDefaultLibrary;

    for carrier in ["link-arg", "link-args"] {
        let args = RustcArgs::parse(&[
            "rustc".into(),
            "--crate-type=bin".into(),
            format!("-C{carrier}=/DEFAULTLIB:ucrt.lib"),
            "-Clink-args=/DEBUG -defaultlib:MSVCRT /NODEFAULTLIB:libucrt.lib".into(),
        ])
        .unwrap();
        let inputs = windows_native_link_search_dirs(&args).unwrap();
        assert_eq!(
            inputs.default_libraries,
            [
                WindowsDefaultLibrary::parse("/DEFAULTLIB:ucrt.lib").unwrap(),
                WindowsDefaultLibrary::parse("/DEFAULTLIB:msvcrt.lib").unwrap(),
            ]
        );
        assert!(args.link_libs.is_empty());
        assert!(inputs.files.is_empty());
    }
    for value in [
        "/DEFAULTLIB",
        "/DEFAULTLIB:",
        "/DEFAULTLIB=ucrt.lib",
        "/DEFAULTLIB:helper.lib",
        r"/DEFAULTLIB:C:\sdk\ucrt.lib",
        "/DEFAULTLIB:../ucrt.lib",
        "/DEFAULTLIB:ucrt.lib,helper.lib",
        "/DEFAULTLIB:ucrt.lib /DEBUG",
        r#"/DEFAULTLIB:"ucrt.lib""#,
        "-Wl,/DEFAULTLIB:ucrt.lib",
    ] {
        let args = RustcArgs::parse(&[
            "rustc".into(),
            "--crate-type=bin".into(),
            format!("-Clink-arg={value}"),
        ])
        .unwrap();
        assert!(windows_native_link_search_dirs(&args).is_err(), "{value}");
    }
}

#[test]
fn windows_defaultlib_requests_change_the_folded_identity_and_require_runtime() {
    assert_eq!(
        crate::native_link_key::WindowsDefaultLibrary::parse("-defaultlib:UCRT")
            .unwrap()
            .canonical_name(),
        "ucrt.lib"
    );
    let dir = tempfile::tempdir().unwrap();
    let invocation = client_invocation(dir.path(), &[]);
    let file_hasher = FileHasher::new_for(&invocation);
    let key = |arguments: &[&str]| -> Result<String> {
        let mut argv = vec!["rustc".into(), "--crate-type=bin".into()];
        argv.extend(arguments.iter().map(|argument| argument.to_string()));
        let args = RustcArgs::parse_for(&argv, &invocation).unwrap();
        let mut hasher = blake3::Hasher::new();
        fold_native_windows_msvc_identity_for(
            &mut hasher,
            &args,
            WINDOWS_RUSTC_VERSION,
            true,
            &file_hasher,
            |_, _, _, _| {
                Ok(crate::native_link_key::WindowsMsvcIdentity {
                    linker: "LINK 14".into(),
                    compiler: "cl".into(),
                    toolset: "14".into(),
                    sdk: "10".into(),
                    ucrt: "10".into(),
                    architecture: "x64".into(),
                    wrapper: None,
                    manifest_tool: None,
                    libraries: BTreeMap::from([
                        ("ucrt.lib".into(), "ucrt-digest".into()),
                        ("msvcrt.lib".into(), "msvcrt-digest".into()),
                    ]),
                })
            },
            &invocation,
        )?;
        Ok(hasher.finalize().to_hex().to_string())
    };
    let requested = key(&["-Clink-arg=/DEFAULTLIB:ucrt.lib"]).unwrap();
    assert_ne!(key(&[]).unwrap(), requested, "explicit request presence");
    assert_eq!(
        key(&["-Clink-args=-defaultlib:UCRT"]).unwrap(),
        requested,
        "both carriers use canonical runtime names"
    );
    assert_eq!(
        key(&["-Clink-arg=/DEFAULTLIB:ucrt.lib", "-Clink-args=/DEBUG"]).unwrap(),
        key(&["-Clink-args=-defaultlib:UCRT", "-Clink-args=/DEBUG"]).unwrap(),
        "canonical runtime names survive mixed options"
    );
    assert_ne!(
        key(&["-Clink-arg=/DEFAULTLIB:ucrt.lib", "-Clink-args=/DEBUG"]).unwrap(),
        key(&["-Clink-args=/DEBUG", "-Clink-arg=/DEFAULTLIB:ucrt.lib"]).unwrap(),
        "mixed option order remains keyed"
    );
    assert_ne!(
        key(&["-Clink-args=/DEFAULTLIB:ucrt /DEFAULTLIB:msvcrt"]).unwrap(),
        key(&["-Clink-args=/DEFAULTLIB:msvcrt /DEFAULTLIB:ucrt"]).unwrap(),
        "request order must survive identity encoding"
    );
    assert_ne!(
        key(&["-Clink-args=/DEFAULTLIB:ucrt /DEFAULTLIB:ucrt"]).unwrap(),
        requested,
        "repeated requests retain their indices"
    );
    let error = key(&[
        "-Clink-arg=/DEFAULTLIB:ucrtd",
        "-Clink-arg=/NODEFAULTLIB:ucrtd.lib",
    ])
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("DEFAULTLIB:ucrtd.lib has no selected runtime library"),
        "{error:#}"
    );
}

#[test]
fn windows_nodefaultlib_admission_does_not_hide_other_inputs() {
    let _lock = process_state_test_lock();
    let invocation = InvocationEnv::capture();
    let parse = |carrier: &str, value: &str| {
        RustcArgs::parse_for(
            &[
                "rustc".into(),
                "--crate-type=proc-macro".into(),
                "src/lib.rs".into(),
                format!("-C{carrier}={value}"),
            ],
            &invocation,
        )
        .unwrap()
    };
    for carrier in ["link-arg", "link-args"] {
        for value in [
            "/NODEFAULTLIB",
            "/NODEFAULTLIB:libcmt.lib",
            r#"/NODEFAULTLIB:"libcmt.lib""#,
        ] {
            let args = parse(carrier, value);
            let inputs = windows_native_link_search_dirs(&args).unwrap();
            assert!(inputs.files.is_empty(), "{carrier}={value}");
            assert!(args.link_libs.is_empty(), "{carrier}={value}");
        }
        for value in [
            "NODEFAULTLIB:helper.lib",
            "/NODEFAULTLIBRARY:helper.lib",
            r#""/NODEFAULTLIB:libcmt.lib""#,
            r#"/NODEFAULTLIB:"vendor lib\helper.lib""#,
            "/NODEFAULTLIB:libcmt.lib helper.lib",
            "/NODEFAULTLIB:libcmt.lib\t/DEF:exports",
            "/NODEFAULTLIB:libcmt.lib,/DEF:exports",
        ] {
            let error = windows_native_link_search_dirs(&parse(carrier, value)).unwrap_err();
            assert!(
                error.to_string().contains("not cacheable"),
                "{carrier}={value}: {error:#}"
            );
        }
    }
    let combined = parse("link-args", "/DEBUG /NODEFAULTLIB:libcmt.lib /OPT:REF");
    assert!(windows_native_link_search_dirs(&combined).is_ok());
}

#[test]
fn nodefaultlib_exclusion_values_remain_in_the_cache_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().canonicalize().unwrap();
    let source = workspace.join("lib.rs");
    std::fs::write(&source, "pub fn value() {}\n").unwrap();
    let invocation = client_invocation(&workspace, &[("OUT_DIR", None)]);
    let file_hasher = FileHasher::new_for(&invocation);
    let normalizer = PathNormalizer::from_invocation(Some(&workspace), &invocation);
    let env = KeyEnv::from_invocation(&invocation);
    // Admission is checked above. An rlib isolates ordinary argument keying
    // from the native linker/toolchain probes on every host.
    let key = |carrier: &str, value: Option<&str>| {
        let mut argv = vec![
            "rustc".into(),
            source.to_str().unwrap().into(),
            "--crate-name=exclusions".into(),
            "--crate-type=rlib".into(),
        ];
        if let Some(value) = value {
            argv.push(format!("-C{carrier}={value}"));
        }
        let args = RustcArgs::parse_for(&argv, &invocation).unwrap();
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone()],
                env_deps: vec![],
            },
            None,
        );
        compute_cache_key(&args, &file_hasher, &normalizer, &env).unwrap()
    };
    for carrier in ["link-arg", "link-args"] {
        let none = key(carrier, None);
        let all = key(carrier, Some("/NODEFAULTLIB"));
        let crt = key(carrier, Some("/NODEFAULTLIB:libcmt.lib"));
        let ucrt = key(carrier, Some("/NODEFAULTLIB:libucrt.lib"));
        assert_ne!(
            none, all,
            "{carrier}: ignoring all libraries changes identity"
        );
        assert_ne!(
            all, crt,
            "{carrier}: excluding one library differs from all"
        );
        assert_ne!(
            crt, ucrt,
            "{carrier}: the excluded library name stays keyed"
        );
    }
}

#[cfg(unix)]
#[test]
fn windows_defaultlib_fold_validates_the_selected_runtime_through_the_real_probe() {
    let _lock = key_test_lock();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let tools = root.join("tools");
    let priority = root.join("priority");
    let fallback = root.join("fallback");
    let cache = root.join("cache");
    for path in [&tools, &priority, &fallback, &cache] {
        std::fs::create_dir(path).unwrap();
    }
    for (file, banner) in [
        (
            "link.exe",
            "Microsoft (R) Incremental Linker Version 14.44.35207.0",
        ),
        (
            "cl.exe",
            "Microsoft (R) C/C++ Optimizing Compiler Version 19.44.35207 for x64",
        ),
    ] {
        kache_fs::testutil::write_executable(
            &tools.join(file),
            format!("#!/bin/sh\nprintf '%s\\n' '{banner}'\n"),
        );
    }
    let invocation = InvocationEnv::from_parts(
        [
            ("PATH", tools.as_os_str()),
            ("LIB", fallback.as_os_str()),
            ("KACHE_CACHE_DIR", cache.as_os_str()),
            ("VCToolsVersion", std::ffi::OsStr::new("14.44.35207")),
            ("WindowsSDKVersion", std::ffi::OsStr::new("10.0.26100.0")),
            ("UCRTVersion", std::ffi::OsStr::new("10.0.26100.0")),
        ],
        Some(root.clone()),
        None,
        root.clone(),
    );
    for library in ["libcmt.lib", "libvcruntime.lib"] {
        std::fs::write(fallback.join(library), vec![b'r'; 70_000]).unwrap();
    }
    let original = crate::native_archive::closed_coff_archive_for_tests(&vec![b'c'; 70_000]);
    let changed = crate::native_archive::closed_coff_archive_for_tests(b"\x90\xc3");
    let selected_path = priority.join("ucrt.lib");
    std::fs::write(&selected_path, &original).unwrap();
    std::fs::write(fallback.join("ucrt.lib"), &changed).unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let file_hasher = FileHasher::from_cache_for(FileHashCache::Borrowed(&db), &invocation);
    let fold = |extra: &[&str]| -> Result<(String, String)> {
        let mut argv = vec![
            "rustc".into(),
            "--crate-type=bin".into(),
            format!("-Lnative={}", priority.display()),
        ];
        argv.extend(extra.iter().map(|argument| argument.to_string()));
        let args = RustcArgs::parse_for(&argv, &invocation).unwrap();
        let mut hasher = blake3::Hasher::new();
        let mut selected_digest = None;
        fold_native_windows_msvc_identity_for(
            &mut hasher,
            &args,
            WINDOWS_RUSTC_VERSION,
            true,
            &file_hasher,
            |linker, architecture, _, search_dirs| {
                // Only tool banners are fixtures. This is the production
                // request forwarding, runtime selection/read and hash path.
                let identity = probe_native_windows_msvc_identity_for(
                    linker,
                    architecture,
                    &[],
                    search_dirs,
                    &args,
                    &file_hasher,
                    &invocation,
                )?;
                selected_digest = identity.libraries.get("ucrt.lib").cloned();
                Ok(identity)
            },
            &invocation,
        )?;
        Ok((
            hasher.finalize().to_hex().to_string(),
            selected_digest.unwrap(),
        ))
    };
    let request = ["-Clink-arg=/DEFAULTLIB:ucrt.lib"];
    let without_request = fold(&[]).unwrap();
    let cold = file_hasher.stats();
    let tool_bytes: u64 = ["cl.exe", "link.exe"]
        .iter()
        .map(|name| std::fs::metadata(tools.join(name)).unwrap().len())
        .sum();
    // Three runtime libraries plus each banner tool before/after its probe.
    assert_eq!(cold.cache_misses, 7);
    assert_eq!(
        cold.bytes_hashed,
        140_000 + original.len() as u64 + 2 * tool_bytes
    );
    file_hasher.flush_memo_as_if_settled();
    assert_eq!(fold(&[]).unwrap(), without_request);
    assert_eq!(file_hasher.stats().cache_hits, 3);
    // These tiny shell fixtures are below the persistent-hash threshold.
    assert_eq!(
        file_hasher.stats().bytes_hashed,
        cold.bytes_hashed + tool_bytes
    );
    let requested = fold(&request).unwrap();
    assert_eq!(requested.1, blake3::hash(&original).to_hex().to_string());
    assert_eq!(
        without_request.1, requested.1,
        "closed-runtime validation keeps the existing raw-byte digest"
    );
    assert_ne!(
        without_request.0, requested.0,
        "request presence stays folded"
    );
    std::fs::write(fallback.join("ucrt.lib"), &original).unwrap();
    assert_eq!(
        requested,
        fold(&request).unwrap(),
        "shadowed bytes are unused"
    );
    std::fs::write(&selected_path, &changed).unwrap();
    let rebuilt = fold(&request).unwrap();
    assert_eq!(rebuilt.1, blake3::hash(&changed).to_hex().to_string());
    assert_ne!(
        requested.0, rebuilt.0,
        "selected bytes change the final fold"
    );

    std::fs::write(&selected_path, b"!<thin>\n").unwrap();
    assert!(
        fold(&[]).is_ok(),
        "unrequested legacy hashing stays supported"
    );
    for extra in [
        &request[..],
        &["-Clink-args=/DEFAULTLIB:ucrt.lib /NODEFAULTLIB:ucrt.lib"][..],
    ] {
        let error = fold(extra).unwrap_err();
        assert!(
            format!("{error:#}").contains("supported closed COFF archive"),
            "an invalid selected runtime must not use the valid fallback: {error:#}"
        );
    }
}

/// Compile a resource entry in the documented .res layout. Build the null
/// header independently of the production format check.
fn windows_test_resource(payload: &[u8]) -> Vec<u8> {
    fn entry(bytes: &mut Vec<u8>, kind: u16, name: u16, data: &[u8]) {
        bytes.extend_from_slice(&(data.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&32_u32.to_le_bytes());
        for value in [u16::MAX, kind, u16::MAX, name] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        bytes.extend_from_slice(&[0; 16]);
        bytes.extend_from_slice(data);
        bytes.resize(bytes.len().next_multiple_of(4), 0);
    }
    let mut bytes = Vec::new();
    entry(&mut bytes, 0, 0, &[]);
    entry(&mut bytes, 10, 1, payload);
    bytes
}

#[test]
fn windows_absolute_paths_distinguish_roots_from_relative_names() {
    for (path, absolute) in [
        ("", false),
        (r"\", false),
        ("C:", false),
        (r"C:\", true),
        ("Z:/", true),
        (r"C:resource.res", false),
        (r"\resource.res", false),
        (r"\\", false),
        (r"\\server\share", true),
        (r"\\server\share\resource.res", true),
        (r"\\?\C:\resource.res", true),
        ("resource.res", false),
    ] {
        assert_eq!(
            crate::native_link_key::windows_absolute_path(path),
            absolute,
            "{path:?}"
        );
    }
}

#[test]
fn windows_native_link_search_dirs_key_absolute_merged_inputs() {
    let args = RustcArgs::parse(&[
        "rustc".into(),
        "--crate-type=bin".into(),
        r"-Clink-arg=C:\w\target\debug\build\app-1\out\resource.res".into(),
        r"-Clink-args=/MANIFESTINPUT:C:\w\first.xml".into(),
        "-Clink-arg=/MANIFEST:EMBED".into(),
        "-Clink-arg=/WX".into(),
        r"-Clink-args=/DEBUG C:\w\extra.res".into(),
        r"-Clink-arg=-manifestinput:C:\w\last.xml".into(),
        r"-Clink-arg=/LIBPATH:C:\shadow".into(),
    ])
    .unwrap();
    assert_eq!(
        windows_native_link_search_dirs(&args).unwrap(),
        WindowsNativeLinkSearchDirs {
            rustc: vec![],
            linker: vec![PathBuf::from(r"C:\shadow")],
            default_libraries: vec![],
            files: vec![
                WindowsLinkInput::Resource(PathBuf::from(
                    r"C:\w\target\debug\build\app-1\out\resource.res"
                )),
                WindowsLinkInput::Manifest(PathBuf::from(r"C:\w\first.xml")),
                WindowsLinkInput::Resource(PathBuf::from(r"C:\w\extra.res")),
                WindowsLinkInput::Manifest(PathBuf::from(r"C:\w\last.xml")),
            ],
        }
    );
}

#[test]
fn windows_resources_do_not_hide_mixed_search_paths_or_unsupported_files() {
    for value in [
        r"/LIBPATH:C:\shadow C:\w\a.res",
        r"C:\w\a.res /LIBPATH:C:\shadow",
        r"/debug C:\w\a.res -libpath=C:\shadow",
        r"/LIBPATH:C:\shadow /MANIFESTINPUT:C:\w\app.xml",
        r"C:\w\a.res /DEF:C:\w\exports.def",
        r"C:\w\a.res C:\w\extra.obj",
        r"C:\w\a.res C:\w\opaque.dat",
        r"C:\w\opaque.dat",
    ] {
        let args = RustcArgs::parse(&[
            "rustc".into(),
            "--crate-type=bin".into(),
            format!("-Clink-args={value}"),
        ])
        .unwrap();
        assert!(windows_native_link_search_dirs(&args).is_err(), "{value}");
    }
    let args = RustcArgs::parse(&[
        "rustc".into(),
        "--crate-type=bin".into(),
        r"-Clink-args=C:\w\a.res @C:\w\more.rsp".into(),
    ])
    .unwrap();
    assert!(native_linker_side_files_are_unmodeled(&args));
}

#[test]
fn windows_link_argument_files_change_the_folded_key_and_fail_closed_when_gone() {
    let dir = tempfile::tempdir().unwrap();
    // Unix treats C:/ as relative; resolve it within the invocation instead
    // of changing the process cwd. Windows uses real absolute fixture paths.
    let first_arg = if cfg!(windows) {
        dir.path().join("first.res")
    } else {
        PathBuf::from("C:/first.res")
    };
    let second_arg = if cfg!(windows) {
        dir.path().join("second.res")
    } else {
        PathBuf::from("C:/second.res")
    };
    let invocation = client_invocation(dir.path(), &[]);
    let file_hasher = FileHasher::new_for(&invocation);
    let first_res = file_hasher.resolve_path(&first_arg).unwrap();
    let second_res = file_hasher.resolve_path(&second_arg).unwrap();
    std::fs::create_dir_all(first_res.parent().unwrap()).unwrap();
    std::fs::write(&first_res, windows_test_resource(b"resource v1")).unwrap();
    std::fs::write(&second_res, windows_test_resource(b"other")).unwrap();
    let res = |path: &Path| WindowsLinkInput::Resource(path.to_path_buf());
    let key = |files: &[WindowsLinkInput], extra: Option<&str>| -> Result<String> {
        let manifest = files
            .iter()
            .any(|file| matches!(file, WindowsLinkInput::Manifest(_)));
        let mut argv = vec![
            "rustc".into(),
            "--crate-type=bin".into(),
            "-Lnative=native-libs".into(),
            "-lstatic=example".into(),
            "-Clink-arg=/LIBPATH:C:/sdk-libs".into(),
        ];
        if manifest {
            argv.push("-Clink-arg=/MANIFEST:EMBED".into());
        }
        argv.extend(files.iter().map(|file| match file {
            WindowsLinkInput::Resource(path) => format!("-Clink-arg={}", path.display()),
            WindowsLinkInput::Manifest(path) => {
                format!("-Clink-arg=/MANIFESTINPUT:{}", path.display())
            }
        }));
        argv.extend(extra.map(|argument| format!("-Clink-args={argument}")));
        let args = RustcArgs::parse_for(&argv, &invocation).unwrap();
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"base-key");
        fold_native_windows_msvc_identity_for(
            &mut hasher,
            &args,
            WINDOWS_RUSTC_VERSION,
            true,
            &file_hasher,
            |linker, architecture, host, search_dirs| {
                assert_eq!(linker, None);
                assert_eq!(architecture, "x64");
                assert_eq!(host, "x86_64-pc-windows-msvc");
                assert_eq!(args.link_libs, vec!["static=example".to_string()]);
                assert_eq!(search_dirs.rustc, [PathBuf::from("native-libs")]);
                assert_eq!(
                    search_dirs.linker,
                    [PathBuf::from("native-libs"), PathBuf::from("C:/sdk-libs")]
                );
                assert_eq!(search_dirs.files, files);
                Ok(crate::native_link_key::WindowsMsvcIdentity {
                    linker: "LINK 14".into(),
                    compiler: "cl".into(),
                    toolset: "14".into(),
                    sdk: "10".into(),
                    ucrt: "10".into(),
                    architecture: architecture.into(),
                    wrapper: None,
                    manifest_tool: manifest.then(|| (PathBuf::from("mt.exe"), "mt 10".into())),
                    libraries: BTreeMap::new(),
                })
            },
            &invocation,
        )?;
        Ok(hasher.finalize().to_hex().to_string())
    };
    let files = [res(&first_arg), res(&second_arg)];
    let first = key(&files, None).unwrap();
    assert_eq!(
        key(&files, None).unwrap(),
        first,
        "same bytes, same folded key"
    );
    assert_ne!(
        key(&[], None).unwrap(),
        first,
        "resources reach the folded key"
    );

    std::fs::write(&first_res, windows_test_resource(b"resource v2")).unwrap();
    assert_ne!(key(&files, None).unwrap(), first, "an edit reaches the key");
    std::fs::write(&first_res, windows_test_resource(b"resource v1")).unwrap();
    std::fs::write(&second_res, windows_test_resource(b"OTHER")).unwrap();
    assert_ne!(
        key(&files, None).unwrap(),
        first,
        "every resource reaches the key"
    );
    std::fs::write(&second_res, windows_test_resource(b"other")).unwrap();
    assert_ne!(
        key(&[res(&second_arg), res(&first_arg)], None).unwrap(),
        first,
        "argument order reaches the key"
    );
    assert_eq!(
        key(&files, None).unwrap(),
        first,
        "reverting recovers the old key"
    );
    // The same resource in another target directory (a new worktree's
    // `<OUT_DIR>/resource.res`): only its bytes and place are keyed.
    let moved_arg = if cfg!(windows) {
        dir.path().join("other-target").join("first.res")
    } else {
        PathBuf::from("C:/other-target/first.res")
    };
    let moved_res = file_hasher.resolve_path(&moved_arg).unwrap();
    std::fs::create_dir_all(moved_res.parent().unwrap()).unwrap();
    std::fs::copy(&first_res, &moved_res).unwrap();
    assert_eq!(
        key(&[res(&moved_arg), res(&second_arg)], None).unwrap(),
        first,
        "a resource keys by its bytes, not its directory"
    );
    std::fs::write(&moved_res, windows_test_resource(b"resource v3")).unwrap();
    assert_ne!(
        key(&[res(&moved_arg), res(&second_arg)], None).unwrap(),
        first,
        "the moved resource's bytes still reach the key"
    );
    // A manifest named alone keys the same way, so a build script's
    // `/MANIFESTINPUT:<package dir>/app.xml` keys alike in another checkout.
    let manifest_arg = |checkout: &str| {
        if cfg!(windows) {
            dir.path().join(checkout).join("app.xml")
        } else {
            PathBuf::from(format!("C:/{checkout}/app.xml"))
        }
    };
    let (manifest, moved_manifest) = (manifest_arg("a"), manifest_arg("b"));
    for path in [&manifest, &moved_manifest] {
        let path = file_hasher.resolve_path(path).unwrap();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, windows_test_manifest("app")).unwrap();
    }
    let with_manifest = |path: &Path| {
        [
            res(&first_arg),
            WindowsLinkInput::Manifest(path.to_path_buf()),
        ]
    };
    let manifest_key = key(&with_manifest(&manifest), None).unwrap();
    assert_eq!(
        key(&with_manifest(&moved_manifest), None).unwrap(),
        manifest_key,
        "a manifest keys by its bytes, not its directory"
    );
    std::fs::write(
        file_hasher.resolve_path(&moved_manifest).unwrap(),
        windows_test_manifest("edited"),
    )
    .unwrap();
    assert_ne!(
        key(&with_manifest(&moved_manifest), None).unwrap(),
        manifest_key,
        "the moved manifest's bytes still reach the key"
    );
    for argument in [
        "C:/extra.obj",
        "/MANIFESTINPUT:app.xml",
        "/LIBPATH:C:/other C:/extra.res",
    ] {
        assert!(key(&files, Some(argument)).is_err(), "{argument}");
    }

    std::fs::write(&second_res, b"!<arch>\nrenamed archive").unwrap();
    assert!(
        key(&files, None).is_err(),
        "format admission reaches the same folded-key path"
    );
    std::fs::remove_file(&second_res).unwrap();
    assert!(
        key(&files, None)
            .unwrap_err()
            .to_string()
            .contains("not a regular file")
    );
    std::fs::create_dir(&second_res).unwrap();
    assert!(
        key(&files, None).is_err(),
        "a directory cannot become a resource input"
    );
}

/// The generic codegen fields fold a Windows link input named alone as its
/// constant where its path is never read for the output: a native MSVC link
/// keys its bytes instead, and a compile that runs no linker reads no link
/// argument. Everything else keeps its spelling.
#[test]
fn codegen_link_argument_folds_inputs_only_where_their_path_is_unread() {
    let manifest = r"/MANIFESTINPUT:C:\w\a\app.xml";
    let moved = r"-manifestinput:C:\w\b\app.xml";
    let resource = r"C:\w\target\debug\build\app-1\out\resource.res";
    for (native_windows_msvc, links) in [(true, true), (false, false)] {
        for value in [manifest, moved] {
            assert_eq!(
                codegen_link_argument("link-arg", value, native_windows_msvc, links),
                WINDOWS_MANIFEST_ARGUMENT,
                "{value} msvc={native_windows_msvc} links={links}"
            );
        }
        assert_eq!(
            codegen_link_argument("link-arg", resource, native_windows_msvc, links),
            WINDOWS_RESOURCE_ARGUMENT
        );
    }
    // Another linker, or a link kache does not model, keeps the path.
    for value in [manifest, resource] {
        assert_eq!(codegen_link_argument("link-arg", value, false, true), value);
    }
    for (key, value) in [
        ("link-arg", "/MANIFESTINPUT:app.xml"),
        ("link-arg", "/MANIFEST:EMBED"),
        ("link-args", manifest),
        ("link-arg", r"/DEF:C:\w\exports.def"),
        ("link-arg", r"C:\w\extra.obj"),
        ("profile-use", r"C:\w\app.profdata"),
    ] {
        for (native_windows_msvc, links) in [(true, true), (false, false)] {
            assert_eq!(
                codegen_link_argument(key, value, native_windows_msvc, links),
                value,
                "{key}={value}"
            );
        }
    }
}

#[test]
fn windows_resource_hash_rejects_truncated_headers_and_renamed_containers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("renamed.res");
    let file_hasher = FileHasher::new();
    let identity = || {
        windows_link_identity_with_argument_files(
            "linker=LINK 14".into(),
            &[WindowsLinkInput::Resource(path.clone())],
            &file_hasher,
        )
    };
    let valid = windows_test_resource(b"data");
    assert_eq!(valid.len(), 68);
    for len in 0..32 {
        std::fs::write(&path, &valid[..len]).unwrap();
        assert!(identity().is_err(), "len={len}");
    }
    for offset in 0..32 {
        let mut invalid = valid.clone();
        invalid[offset] ^= 1;
        std::fs::write(&path, invalid).unwrap();
        assert!(identity().is_err(), "offset={offset}");
    }
    for bytes in [
        b"!<thin>\nexternal.obj".as_slice(),
        b"!<arch>\nopaque archive".as_slice(),
        b"\x64\x86COFF .drectve /DEFAULTLIB:helper.lib".as_slice(),
        b"BC\xc0\xdeLLVM bitcode".as_slice(),
        b"<assembly/>".as_slice(),
    ] {
        std::fs::write(&path, bytes).unwrap();
        assert!(identity().is_err(), "{bytes:?}");
    }
    std::fs::write(&path, &valid).unwrap();
    assert_eq!(
        file_hasher.hash_windows_resource(&path).unwrap(),
        blake3::hash(&valid).to_hex().to_string(),
        "accepted bytes are exactly the bytes hashed"
    );
}

#[test]
fn windows_resources_stream_all_bytes_without_trusting_a_whole_file_memo() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large.res");
    let bytes = windows_test_resource(&b"a".repeat(70_000));
    std::fs::write(&path, &bytes).unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let stamp = FileFingerprint::from_path(&path).unwrap();
    let stale = "0".repeat(64);
    FileHashCache::Borrowed(&db).put(&stamp, &stale).unwrap();
    let file_hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    assert_eq!(
        file_hasher.hash_windows_resource(&path).unwrap(),
        blake3::hash(&bytes).to_hex().to_string()
    );
    assert_eq!(file_hasher.stats().cache_hits, 0);
    assert_eq!(file_hasher.stats().bytes_hashed, bytes.len() as u64);
    assert!(file_hasher.pending_memo.borrow().is_empty());
}

#[test]
fn uncached_header_hash_reads_bytes_instead_of_supplied_memos() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let path = root.join("header.h");
    let bytes = vec![b'h'; 65_537];
    std::fs::write(&path, &bytes).unwrap();
    let invocation = InvocationEnv::from_parts(
        Vec::<(std::ffi::OsString, std::ffi::OsString)>::new(),
        Some(root.clone()),
        None,
        root,
    );
    let hasher = FileHasher::new_for(&invocation);
    let observed = ObservedFingerprint::from_path(&path).unwrap();
    let stale = "0".repeat(64);
    hasher.prefetched.borrow_mut().insert(
        observed.fingerprint.clone(),
        PrefetchedHash {
            hash: stale.clone(),
            cache_hit: true,
            bytes_hashed: 0,
        },
    );
    let supplied = HashMap::from([(observed.fingerprint.path.clone(), stale)]);
    let expected = blake3::hash(&bytes).to_hex().to_string();
    assert_eq!(
        hasher.header_hash(&path, &observed, &supplied).unwrap(),
        expected
    );
    hasher.prefetched.borrow_mut().clear();
    assert_eq!(
        hasher.header_hash(&path, &observed, &supplied).unwrap(),
        expected
    );
    assert_eq!(hasher.stats().cache_hits, 0);
    assert!(hasher.pending_memo.borrow().is_empty());
}

#[tokio::test]
async fn file_hash_prefetch_requests_only_eligible_files_and_reuses_the_reply() {
    use kache_ipc::prelude::*;
    use kache_protocol::{HashFileRequest, HashFileResult, Request, Response};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let large = root.join("large.rlib");
    let small = root.join("small.rs");
    // The daemon starts prefetching at exactly 64 KiB.
    let bytes = vec![b'l'; 65_536];
    std::fs::write(&large, &bytes).unwrap();
    std::fs::write(&small, vec![b's'; 65_535]).unwrap();
    let fingerprint = FileFingerprint::from_path(&large).unwrap();
    let expected_request = HashFileRequest {
        path: fingerprint.path.clone(),
        size: fingerprint.size,
        mtime_ns: fingerprint.mtime_ns,
        ctime_ns: fingerprint.ctime_ns,
        inode: fingerprint.inode,
        refs_id: fingerprint.refs_id,
    };
    let expected = blake3::hash(&bytes).to_hex().to_string();
    let reply = Response::ok_hash_results(vec![HashFileResult {
        path: fingerprint.path,
        size: fingerprint.size,
        mtime_ns: fingerprint.mtime_ns,
        ctime_ns: fingerprint.ctime_ns,
        inode: fingerprint.inode,
        refs_id: fingerprint.refs_id,
        hash: Some(expected.clone()),
        cache_hit: true,
        bytes_hashed: 0,
        error: None,
    }]);
    let socket = root.join("hash.sock");
    let listener = kache_ipc::ListenerOptions::new()
        .name(kache_ipc::socket_name(&socket).unwrap())
        .create_tokio()
        .unwrap();
    // Start the protocol deadline after the blocking worker and SQLite are
    // ready, so slow fixture preparation cannot expire the mock's listener.
    let (prepared_tx, prepared_rx) = tokio::sync::oneshot::channel();
    let (start_tx, start_rx) = std::sync::mpsc::channel();
    let invocation = InvocationEnv::from_parts(
        Vec::<(std::ffi::OsString, std::ffi::OsString)>::new(),
        Some(root.clone()),
        None,
        root.clone(),
    );
    let client = tokio::task::spawn_blocking(move || {
        let hasher = FileHasher::persistent(&root.join("index.db"))
            .with_invocation_env(&invocation)
            .with_daemon(socket);
        prepared_tx.send(()).expect("prepare file-hash client");
        start_rx.recv().expect("start file-hash request");
        hasher.prefetch(&[small.as_path(), large.as_path()]);
        let prefetched = hasher.prefetched.borrow().len();
        let hash = hasher.hash(&large).unwrap();
        (hash, prefetched, hasher.stats())
    });
    prepared_rx.await.expect("prepare file-hash client");
    let server = tokio::spawn(async move {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            start_tx.send(()).expect("release file-hash client");
            let stream = listener.accept().await.unwrap();
            let mut reader = tokio::io::BufReader::new(&stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let Request::HashFiles(request) = serde_json::from_str(&line).unwrap() else {
                panic!("expected a file-hash prefetch request");
            };
            assert_eq!(request.files, vec![expected_request]);
            let response = format!("{}\n", serde_json::to_string(&reply).unwrap());
            (&stream).write_all(response.as_bytes()).await.unwrap();
            (&stream).flush().await.unwrap();
        })
        .await
        .expect("file-hash prefetch did not complete its request");
    });
    let client = client.await.unwrap();
    server.await.unwrap();
    assert_eq!(client.0, expected);
    assert_eq!(client.1, 1);
    assert_eq!(client.2.cache_hits, 1);
    assert_eq!(client.2.cache_misses, 0);
    assert_eq!(client.2.bytes_hashed, 0);
}

#[cfg(windows)]
#[test]
fn weak_windows_inputs_read_fresh_without_hash_or_stamp_memos() {
    use kache_ipc::prelude::*;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("runtime.lib");
    let bytes = vec![b'r'; 70_000];
    std::fs::write(&path, &bytes).unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = kache_ipc::ListenerOptions::new()
        .name(kache_ipc::socket_name(&socket).unwrap())
        .nonblocking(interprocess::local_socket::ListenerNonblockingMode::Both)
        .create_sync()
        .unwrap();
    let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db)).with_daemon(socket);
    kache_store::file_hash::with_weak_windows_fingerprints_for_tests(|| {
        let observed = ObservedFingerprint::from_path(&path).unwrap();
        assert_eq!(observed.fingerprint.inode, 0);
        hasher.prefetch(&[path.as_path()]);
        assert!(
            listener
                .accept()
                .is_err_and(|error| error.kind() == std::io::ErrorKind::WouldBlock)
        );
        let stale = "0".repeat(64);
        hasher.prefetched.borrow_mut().insert(
            observed.fingerprint.clone(),
            PrefetchedHash {
                hash: stale.clone(),
                cache_hit: true,
                bytes_hashed: 0,
            },
        );
        let expected = blake3::hash(&bytes).to_hex().to_string();
        assert_eq!(hasher.hash(&path).unwrap(), expected);
        assert_eq!(
            hasher
                .header_hash(
                    &path,
                    &observed,
                    &HashMap::from([(observed.fingerprint.path.clone(), stale.clone()),])
                )
                .unwrap(),
            expected,
        );
        let input = CcPreprocessMemoInput {
            name: "runtime.lib".into(),
            fingerprint: observed.fingerprint,
            content: stale,
            mapped: String::new(),
            observed_ns: i64::MAX,
        };
        assert!(!input.stamp_settled());
        assert!(
            hasher
                .memo_input_is_unchanged(&input, std::slice::from_ref(&path), &|_| None)
                .is_none()
        );
        assert!(hasher.hash_static_lib(&path).is_ok());
        assert_eq!(hasher.stats().cache_hits, 0);
        assert_eq!(hasher.stats().bytes_hashed, 280_000);
        assert!(hasher.pending_memo.borrow().is_empty());
        hasher.flush_memo_as_if_settled();
        assert_eq!(
            db.query_row("SELECT count(*) FROM file_hashes", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    });
}

fn runtime_warmup_reply(
    request: crate::daemon::HashFileRequest,
    hash: Option<String>,
) -> crate::daemon::HashFileResult {
    crate::daemon::HashFileResult {
        path: request.path,
        size: request.size,
        mtime_ns: request.mtime_ns,
        ctime_ns: request.ctime_ns,
        inode: request.inode,
        refs_id: request.refs_id,
        cache_hit: hash.is_some(),
        hash,
        bytes_hashed: 0,
        error: None,
    }
}

#[test]
fn native_runtime_warmup_public_adapter_prepares_ready_memo_hashes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("runtime.lib");
    let bytes = vec![b'r'; 70_000];
    std::fs::write(&path, &bytes).unwrap();
    let fingerprint = FileFingerprint::from_path(&path).unwrap();
    let digest = blake3::hash(&bytes).to_hex().to_string();
    let hasher = FileHasher::persistent(&dir.path().join("index.db"))
        .with_daemon(dir.path().join("unused.sock"))
        .with_native_runtime_warmup(true);
    hasher
        .native_runtime_warmup_observed_at
        .set(Some(wall_clock_ns() + 5_000_000_000));
    hasher
        .cache
        .as_ref()
        .unwrap()
        .put(&fingerprint, &digest)
        .unwrap();
    hasher
        .prepare_windows_runtime_hashes(&[path.as_path()])
        .unwrap();
    let prefetched = hasher.prefetched.borrow();
    assert_eq!(prefetched.len(), 1);
    assert_eq!(prefetched[&fingerprint].hash, digest);
    assert!(prefetched[&fingerprint].cache_hit);
    assert_eq!(prefetched[&fingerprint].bytes_hashed, 0);
}

#[cfg(windows)]
#[test]
fn native_runtime_warmup_weak_large_files_keep_the_fresh_scalar_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("runtime.lib");
    let bytes = vec![b'r'; 70_000];
    std::fs::write(&path, &bytes).unwrap();
    kache_store::file_hash::with_weak_windows_fingerprints_for_tests(|| {
        let hasher = FileHasher::persistent(&dir.path().join("index.db"))
            .with_daemon(dir.path().join("unused.sock"))
            .with_native_runtime_warmup(true);
        hasher
            .prepare_windows_runtime_hashes_with(
                &[path.as_path()],
                wall_clock_ns() + 5_000_000_000,
                |_, _| panic!("weak identity cannot queue a memo hash"),
            )
            .unwrap();
        assert_eq!(
            hasher.hash(&path).unwrap(),
            blake3::hash(&bytes).to_hex().to_string()
        );
        assert_eq!(hasher.stats().cache_hits, 0);
        assert_eq!(hasher.stats().bytes_hashed, 70_000);
    });
}

#[test]
fn native_runtime_warmup_batches_large_misses_without_reading_any_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first.lib");
    let second = dir.path().join("second.lib");
    let small = dir.path().join("small.lib");
    std::fs::write(&first, vec![b'a'; 70_000]).unwrap();
    std::fs::write(&second, vec![b'b'; 80_000]).unwrap();
    std::fs::write(&small, b"small").unwrap();
    let hasher = FileHasher::persistent(&dir.path().join("index.db"))
        .with_daemon(dir.path().join("daemon.sock"))
        .with_native_runtime_warmup(true);
    set_before_read(Some(Box::new(|_| {
        panic!("warmup must not read runtime bytes")
    })));
    let result = hasher.prepare_windows_runtime_hashes_with(
        &[
            small.as_path(),
            first.as_path(),
            second.as_path(),
            first.as_path(),
        ],
        wall_clock_ns() + 5_000_000_000,
        |socket, mut requests| {
            assert_eq!(socket, dir.path().join("daemon.sock"));
            requests.sort_by(|a, b| a.path.cmp(&b.path));
            let mut expected = vec![first.display().to_string(), second.display().to_string()];
            expected.sort();
            assert_eq!(
                requests
                    .iter()
                    .map(|request| request.path.clone())
                    .collect::<Vec<_>>(),
                expected
            );
            for request in &requests {
                let stamp = FileFingerprint::from_path(Path::new(&request.path)).unwrap();
                assert_eq!(
                    (
                        request.size,
                        request.mtime_ns,
                        request.ctime_ns,
                        request.inode
                    ),
                    (stamp.size, stamp.mtime_ns, stamp.ctime_ns, stamp.inode)
                );
            }
            Ok(requests
                .into_iter()
                .map(|request| runtime_warmup_reply(request, None))
                .collect())
        },
    );
    set_before_read(None);
    assert!(
        result
            .unwrap_err()
            .downcast_ref::<NativeRuntimeHashesWarming>()
            .is_some()
    );
    assert_eq!(hasher.stats().bytes_hashed, 0);
    assert_eq!(hasher.stats().cache_misses, 0);
    assert!(hasher.prefetched.borrow().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn native_runtime_warmup_keeps_non_utf8_paths_on_the_fresh_read_path() {
    use std::os::unix::ffi::OsStringExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir
        .path()
        .join(std::ffi::OsString::from_vec(b"runtime-\xff.lib".to_vec()));
    let bytes = vec![b'r'; 70_000];
    std::fs::write(&path, &bytes).unwrap();
    let hasher = FileHasher::persistent(&dir.path().join("index.db"))
        .with_daemon(dir.path().join("daemon.sock"))
        .with_native_runtime_warmup(true);
    hasher
        .prepare_windows_runtime_hashes_with(
            &[path.as_path()],
            wall_clock_ns() + 5_000_000_000,
            |_, _| panic!("a lossy path cannot be queued for daemon hashing"),
        )
        .unwrap();
    assert!(hasher.prefetched.borrow().is_empty());
    assert_eq!(
        hasher.hash(&path).unwrap(),
        blake3::hash(&bytes).to_hex().to_string()
    );
    assert_eq!(hasher.stats().bytes_hashed, 70_000);
}

#[test]
fn native_runtime_warmup_reuses_memo_and_ready_replies_before_small_reads() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo.lib");
    let ready = dir.path().join("ready.lib");
    let small = dir.path().join("small.lib");
    let memo_bytes = vec![b'm'; 70_000];
    let ready_bytes = vec![b'r'; 65_536];
    std::fs::write(&memo, &memo_bytes).unwrap();
    std::fs::write(&ready, &ready_bytes).unwrap();
    std::fs::write(&small, b"small").unwrap();
    let hasher = FileHasher::persistent(&dir.path().join("index.db"))
        .with_daemon(dir.path().join("daemon.sock"))
        .with_native_runtime_warmup(true);
    let memo_hash = blake3::hash(&memo_bytes).to_hex().to_string();
    let ready_hash = blake3::hash(&ready_bytes).to_hex().to_string();
    hasher
        .cache
        .as_ref()
        .unwrap()
        .put(&FileFingerprint::from_path(&memo).unwrap(), &memo_hash)
        .unwrap();
    hasher
        .prepare_windows_runtime_hashes_with(
            &[memo.as_path(), ready.as_path(), small.as_path()],
            wall_clock_ns() + 5_000_000_000,
            |_, mut requests| {
                assert_eq!(requests.len(), 1);
                assert_eq!(requests[0].path, ready.display().to_string());
                Ok(vec![runtime_warmup_reply(
                    requests.remove(0),
                    Some(ready_hash.clone()),
                )])
            },
        )
        .unwrap();
    assert_eq!(hasher.stats().bytes_hashed, 0);
    set_before_read(Some(Box::new(|_| {
        panic!("ready runtime hashes must avoid reads")
    })));
    let memo_result = hasher.hash(&memo);
    let ready_result = hasher.hash(&ready);
    hasher
        .prepare_windows_runtime_hashes_with(
            &[memo.as_path(), ready.as_path()],
            wall_clock_ns() + 5_000_000_000,
            |_, _| panic!("all hashes are already ready"),
        )
        .unwrap();
    set_before_read(None);
    assert_eq!(memo_result.unwrap(), memo_hash);
    assert_eq!(ready_result.unwrap(), ready_hash);
    assert_eq!(hasher.stats().cache_hits, 2);
    assert_eq!(hasher.stats().cache_misses, 0);
    assert_eq!(hasher.stats().bytes_hashed, 0);
    assert_eq!(
        hasher.hash(&small).unwrap(),
        blake3::hash(b"small").to_hex().to_string()
    );
    assert_eq!(hasher.stats().bytes_hashed, 5);
}

#[test]
fn native_runtime_warmup_rejects_stale_unknown_or_invalid_ready_results() {
    for mode in [
        "path",
        "size",
        "mtime",
        "ctime",
        "inode",
        "cache-hit",
        "bytes",
        "digest",
        "duplicate",
        "changed",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runtime.lib");
        let bytes = vec![b'r'; 70_000];
        std::fs::write(&path, &bytes).unwrap();
        let hasher = FileHasher::persistent(&dir.path().join("index.db"))
            .with_daemon(dir.path().join("daemon.sock"))
            .with_native_runtime_warmup(true);
        let result = hasher.prepare_windows_runtime_hashes_with(
            &[path.as_path()],
            wall_clock_ns() + 5_000_000_000,
            |_, mut requests| {
                let mut reply = runtime_warmup_reply(
                    requests.remove(0),
                    Some(blake3::hash(&bytes).to_hex().to_string()),
                );
                match mode {
                    "path" => reply.path.push_str(".unknown"),
                    "size" => reply.size += 1,
                    "mtime" => reply.mtime_ns += 1,
                    "ctime" => reply.ctime_ns += 1,
                    "inode" => reply.inode += 1,
                    "cache-hit" => reply.cache_hit = false,
                    "bytes" => reply.bytes_hashed = 1,
                    "digest" => reply.hash = Some("invalid".into()),
                    "duplicate" => return Ok(vec![reply.clone(), reply]),
                    "changed" => std::fs::write(&path, vec![b'n'; 70_001]).unwrap(),
                    _ => unreachable!(),
                }
                Ok(vec![reply])
            },
        );
        assert!(
            result
                .unwrap_err()
                .downcast_ref::<NativeRuntimeHashesWarming>()
                .is_some(),
            "{mode}"
        );
        assert!(hasher.prefetched.borrow().is_empty(), "{mode}");
        assert_eq!(hasher.stats().bytes_hashed, 0, "{mode}");
    }
}

#[test]
fn native_runtime_warmup_admission_requires_strong_settled_fingerprints() {
    let file = FileFingerprint {
        path: "runtime.lib".into(),
        size: 70_000,
        mtime_ns: 1_234_567_007,
        ctime_ns: 1_234_567_007,
        inode: 5,
        refs_id: None,
    };
    assert!(native_runtime_fingerprints_can_warm(
        std::slice::from_ref(&file),
        3_234_567_007
    ));
    assert!(!native_runtime_fingerprints_can_warm(
        std::slice::from_ref(&file),
        3_234_567_006
    ));
    let mut weak = file.clone();
    weak.inode = 0;
    assert!(!native_runtime_fingerprints_can_warm(
        &[file.clone(), weak],
        5_000_000_007
    ));
    let mut future = file.clone();
    future.mtime_ns = 6_000_000_007;
    assert!(!native_runtime_fingerprints_can_warm(
        &[file, future],
        5_000_000_007
    ));
}

#[test]
fn native_runtime_warmup_does_not_promote_invalid_prefetched_metadata() {
    for mode in ["cache-hit", "bytes", "digest", "memo-digest"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runtime.lib");
        std::fs::write(&path, vec![b'r'; 70_000]).unwrap();
        let hasher = FileHasher::persistent(&dir.path().join("index.db"))
            .with_daemon(dir.path().join("daemon.sock"))
            .with_native_runtime_warmup(true);
        let fingerprint = FileFingerprint::from_path(&path).unwrap();
        let mut prefetched = PrefetchedHash {
            hash: "a".repeat(64),
            cache_hit: true,
            bytes_hashed: 0,
        };
        match mode {
            "cache-hit" => prefetched.cache_hit = false,
            "bytes" => prefetched.bytes_hashed = 1,
            "digest" => prefetched.hash = "invalid".into(),
            "memo-digest" => hasher
                .cache
                .as_ref()
                .unwrap()
                .put(&fingerprint, "invalid")
                .unwrap(),
            _ => unreachable!(),
        }
        if mode != "memo-digest" {
            hasher
                .prefetched
                .borrow_mut()
                .insert(fingerprint, prefetched);
        }
        let result = hasher.prepare_windows_runtime_hashes_with(
            &[path.as_path()],
            wall_clock_ns() + 5_000_000_000,
            |_, requests| {
                assert_eq!(requests.len(), 1, "{mode}");
                Ok(requests
                    .into_iter()
                    .map(|request| runtime_warmup_reply(request, None))
                    .collect())
            },
        );
        assert!(
            result
                .unwrap_err()
                .downcast_ref::<NativeRuntimeHashesWarming>()
                .is_some(),
            "{mode}"
        );
        assert_eq!(hasher.stats().bytes_hashed, 0);
    }
}

#[test]
fn native_runtime_warmup_disabled_unavailable_or_refused_keeps_blocking_hashes() {
    for mode in [
        "default",
        "disabled",
        "no-cache",
        "no-daemon",
        "old-daemon",
        "file-error",
        "memo-error",
        "unsettled",
        "small-only",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runtime.lib");
        let bytes = vec![b'r'; if mode == "small-only" { 65_535 } else { 70_000 }];
        std::fs::write(&path, &bytes).unwrap();
        let mut hasher = if mode == "no-cache" {
            FileHasher::new()
        } else {
            FileHasher::persistent(&dir.path().join("index.db"))
        };
        if mode != "no-daemon" {
            hasher = hasher.with_daemon(dir.path().join("daemon.sock"));
        }
        if mode != "default" {
            hasher = hasher.with_native_runtime_warmup(mode != "disabled");
        }
        if mode == "memo-error" {
            hasher
                .cache
                .as_ref()
                .unwrap()
                .db()
                .execute_batch("DROP TABLE file_hashes")
                .unwrap();
        }
        let now = if mode == "unsettled" {
            0
        } else {
            wall_clock_ns() + 5_000_000_000
        };
        let calls = std::cell::Cell::new(0);
        hasher
            .prepare_windows_runtime_hashes_with(&[path.as_path()], now, |_, mut requests| {
                calls.set(calls.get() + 1);
                if mode == "old-daemon" {
                    anyhow::bail!("unsupported request");
                }
                assert_eq!(mode, "file-error");
                let mut reply = runtime_warmup_reply(requests.remove(0), None);
                reply.error = Some("unreadable".into());
                Ok(vec![reply])
            })
            .unwrap();
        assert_eq!(
            calls.get(),
            usize::from(matches!(mode, "old-daemon" | "file-error")),
            "{mode}"
        );
        assert_eq!(
            hasher.hash(&path).unwrap(),
            blake3::hash(&bytes).to_hex().to_string()
        );
        let expected = if mode == "no-cache" {
            (0, 0)
        } else {
            (1, bytes.len() as u64)
        };
        assert_eq!(
            (hasher.stats().cache_misses, hasher.stats().bytes_hashed),
            expected,
            "{mode}"
        );
    }
}

#[test]
fn windows_resource_validation_reads_after_the_guarded_stat() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("resource.res");
    let original = windows_test_resource(b"original");
    std::fs::write(&path, &original).unwrap();
    let mut file_hasher = FileHasher::new();
    file_hasher.arm_too_new_guard(1, 0);
    set_before_read(Some(Box::new(|path| {
        let mut thin = b"!<thin>\n".to_vec();
        thin.resize(64, b'x');
        std::fs::write(path, thin).unwrap();
    })));
    let result = file_hasher.hash_windows_resource(&path);
    set_before_read(None);
    assert!(
        result.is_err(),
        "validate the bytes read, not an earlier path check"
    );

    std::fs::write(&path, &original).unwrap();
    set_before_read(Some(Box::new(|path| {
        std::fs::write(path, windows_test_resource(b"changed and longer")).unwrap();
    })));
    let changed = file_hasher.hash_windows_resource(&path);
    set_before_read(None);
    assert_eq!(changed.unwrap(), hash_file(&path).unwrap());
    assert!(file_hasher.too_new());
    assert!(file_hasher.inputs_changed_since_keyed());
    let guarded = file_hasher.take_guarded_inputs();
    assert!(
        guarded.len() >= 2,
        "both sides of a changed read must remain guarded"
    );
    assert!(
        guarded
            .iter()
            .any(|input| input.fingerprint.size == original.len() as i64)
    );
}

fn windows_test_manifest(description: &str) -> Vec<u8> {
    format!(r#"<assembly xmlns="urn:schemas-microsoft-com:asm.v1" manifestVersion="1.0"><description>{description}</description></assembly>"#).into_bytes()
}

#[test]
fn windows_manifest_bytes_order_and_removal_reach_the_identity() {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first.xml");
    let second = dir.path().join("second.xml");
    let resource = dir.path().join("resource.res");
    std::fs::write(&first, windows_test_manifest("first")).unwrap();
    std::fs::write(&second, windows_test_manifest("second")).unwrap();
    std::fs::write(&resource, windows_test_resource(b"resource")).unwrap();
    let file_hasher = FileHasher::new();
    let identity = |files: &[WindowsLinkInput]| {
        windows_link_identity_with_argument_files("LINK".into(), files, &file_hasher)
    };
    let inputs = || {
        vec![
            WindowsLinkInput::Manifest(first.clone()),
            WindowsLinkInput::Resource(resource.clone()),
            WindowsLinkInput::Manifest(second.clone()),
        ]
    };
    let original = identity(&inputs()).unwrap();
    assert_eq!(identity(&inputs()).unwrap(), original);
    assert!(original.contains("link_arg_input.v2=0=manifest="));
    assert!(original.contains("link_arg_input.v2=1=resource="));
    assert!(original.contains("link_arg_input.v2=2=manifest="));
    std::fs::write(&first, windows_test_manifest("edited first")).unwrap();
    assert_ne!(identity(&inputs()).unwrap(), original);
    std::fs::write(&first, windows_test_manifest("first")).unwrap();
    std::fs::write(&second, windows_test_manifest("edited second")).unwrap();
    assert_ne!(identity(&inputs()).unwrap(), original);
    std::fs::write(&second, windows_test_manifest("second")).unwrap();
    assert_eq!(identity(&inputs()).unwrap(), original);
    let mut reversed = inputs();
    reversed.reverse();
    assert_ne!(identity(&reversed).unwrap(), original);
    assert!(
        identity(&[WindowsLinkInput::Resource(first.clone())]).is_err(),
        "XML renamed to .res is not a compiled resource"
    );
    assert!(
        identity(&[WindowsLinkInput::Manifest(resource.clone())]).is_err(),
        "a resource is not manifest XML"
    );
    std::fs::remove_file(&first).unwrap();
    assert!(identity(&inputs()).is_err());
    std::fs::create_dir(&first).unwrap();
    assert!(identity(&inputs()).is_err());
}

#[test]
fn windows_manifest_tool_requirement_depends_on_input_kinds() {
    let resource = || WindowsLinkInput::Resource(PathBuf::from("resource.xml"));
    let manifest = || WindowsLinkInput::Manifest(PathBuf::from("manifest.res"));
    for (files, expected) in [
        (vec![], false),
        (vec![resource()], false),
        (vec![resource(), resource()], false),
        (vec![manifest()], true),
        (vec![manifest(), resource()], true),
        (vec![resource(), manifest()], true),
        (vec![resource(), manifest(), resource()], true),
    ] {
        assert_eq!(
            windows_link_inputs_need_manifest_tool(&files),
            expected,
            "{files:?}"
        );
    }
}

#[test]
fn windows_link_options_preserve_order_across_carrier_names() {
    let fold = |options: &[&str]| {
        let mut argv = vec!["rustc".into(), "--crate-type=bin".into()];
        argv.extend(options.iter().map(|option| (*option).into()));
        let args = RustcArgs::parse(&argv).unwrap();
        windows_fold_key(&args, WINDOWS_RUSTC_VERSION, "LINK").unwrap()
    };
    let embed_then_no = ["-Clink-arg=/MANIFEST:EMBED", "-Clink-args=/MANIFEST:NO"];
    let no_then_embed = ["-Clink-args=/MANIFEST:NO", "-Clink-arg=/MANIFEST:EMBED"];
    assert_ne!(fold(&embed_then_no), fold(&no_then_embed));
    assert_eq!(fold(&embed_then_no), fold(&embed_then_no));
    assert_ne!(fold(&["-Clink-arg=/DEBUG"]), fold(&["-Clink-args=/DEBUG"]));
    assert_ne!(fold(&["-Clink-arg=/DEBUG"]), fold(&["-Clink-arg=/WX"]));
    assert_ne!(
        fold(&["-Clink-arg=/DEBUG", "-Clink-arg=/WX"]),
        fold(&["-Clink-args=/DEBUG /WX"])
    );
}

#[test]
fn windows_manifest_admission_and_hash_ignore_misleading_memos() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.manifest");
    let bytes = windows_test_manifest("original &amp; &#65;");
    std::fs::write(&path, &bytes).unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let stamp = FileFingerprint::from_path(&path).unwrap();
    FileHashCache::Borrowed(&db)
        .put(&stamp, &"0".repeat(64))
        .unwrap();
    let file_hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    for _ in 0..2 {
        assert_eq!(
            file_hasher.hash_windows_manifest(&path).unwrap(),
            blake3::hash(&bytes).to_hex().to_string()
        );
    }
    assert_eq!(file_hasher.stats().cache_hits, 0);
    assert_eq!(file_hasher.stats().bytes_hashed, 2 * bytes.len() as u64);
    assert!(file_hasher.pending_memo.borrow().is_empty());
    let invalid = windows_test_manifest("&external;");
    std::fs::write(&path, &invalid).unwrap();
    let stamp = FileFingerprint::from_path(&path).unwrap();
    FileHashCache::Borrowed(&db)
        .put(&stamp, blake3::hash(&bytes).to_hex().as_ref())
        .unwrap();
    assert!(
        file_hasher.hash_windows_manifest(&path).is_err(),
        "no memo can substitute for validating current XML bytes"
    );
}

#[test]
fn windows_manifest_hash_preserves_encoding_bytes_and_bounds_the_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.manifest");
    let plain = windows_test_manifest("Unicode π");
    let text = std::str::from_utf8(&plain).unwrap();
    let file_hasher = FileHasher::new();
    let mut expected_hashes = std::collections::BTreeSet::new();
    for bytes in [
        plain.clone(),
        [b"\xef\xbb\xbf".as_slice(), plain.as_slice()].concat(),
        [
            b"\xff\xfe".as_slice(),
            text.encode_utf16()
                .flat_map(u16::to_le_bytes)
                .collect::<Vec<_>>()
                .as_slice(),
        ]
        .concat(),
        [
            b"\xfe\xff".as_slice(),
            text.encode_utf16()
                .flat_map(u16::to_be_bytes)
                .collect::<Vec<_>>()
                .as_slice(),
        ]
        .concat(),
    ] {
        std::fs::write(&path, &bytes).unwrap();
        let digest = file_hasher.hash_windows_manifest(&path).unwrap();
        assert_eq!(digest, blake3::hash(&bytes).to_hex().to_string());
        expected_hashes.insert(digest);
    }
    assert_eq!(
        expected_hashes.len(),
        4,
        "encoding changes retain distinct byte identities"
    );
    let mut oversized = plain;
    oversized.resize(1_048_577, b' ');
    std::fs::write(&path, oversized).unwrap();
    assert!(file_hasher.hash_windows_manifest(&path).is_err());
}

#[test]
fn windows_manifest_validation_hashes_the_guarded_read_and_tracks_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.manifest");
    let original = windows_test_manifest("original");
    std::fs::write(&path, &original).unwrap();
    let mut file_hasher = FileHasher::new();
    file_hasher.arm_too_new_guard(1, 0);
    set_before_read(Some(Box::new(|path| {
        std::fs::write(path, windows_test_manifest("&external;")).unwrap();
    })));
    let result = file_hasher.hash_windows_manifest(&path);
    set_before_read(None);
    assert!(result.is_err());
    std::fs::write(&path, &original).unwrap();
    set_before_read(Some(Box::new(|path| {
        std::fs::write(path, windows_test_manifest("changed and longer")).unwrap();
    })));
    let result = file_hasher.hash_windows_manifest(&path);
    set_before_read(None);
    assert_eq!(
        result.unwrap(),
        hash_file(&path).unwrap(),
        "hash exactly the validated bytes"
    );
    assert!(file_hasher.too_new());
    assert!(file_hasher.inputs_changed_since_keyed());
    let guarded = file_hasher.take_guarded_inputs();
    assert!(guarded.len() >= 2);
    assert!(
        guarded
            .iter()
            .any(|input| input.fingerprint.size == original.len() as i64)
    );
}

#[test]
fn windows_manifest_tools_stream_original_bytes_without_any_memo_trust() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mt.exe");
    let bytes = b"original merger bytes".repeat(5000);
    std::fs::write(&path, &bytes).unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let fingerprint = FileFingerprint::from_path(&path).unwrap();
    FileHashCache::Borrowed(&db)
        .put(&fingerprint, &"0".repeat(64))
        .unwrap();
    let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    for _ in 0..2 {
        assert_eq!(
            hasher.hash_windows_manifest_tool(&path).unwrap(),
            blake3::hash(&bytes).to_hex().to_string()
        );
    }
    assert_eq!(hasher.stats().cache_hits, 0);
    assert_eq!(hasher.stats().cache_misses, 2);
    assert_eq!(hasher.stats().bytes_hashed, 2 * bytes.len() as u64);
    assert!(hasher.pending_memo.borrow().is_empty());
    assert_eq!(
        hasher.recent_hashes.borrow()[&path].hash,
        blake3::hash(&bytes).to_hex().to_string()
    );
    std::fs::remove_file(&path).unwrap();
    assert!(hasher.hash_windows_manifest_tool(&path).is_err());
    std::fs::create_dir(&path).unwrap();
    assert!(hasher.hash_windows_manifest_tool(&path).is_err());
}

#[test]
fn windows_manifest_tool_read_changes_keep_both_input_observations() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mt.exe");
    std::fs::write(&path, b"old merger").unwrap();
    let mut hasher = FileHasher::new();
    hasher.arm_too_new_guard(wall_clock_ns() + 5_000_000_000, 0);
    set_before_read(Some(Box::new(|path| {
        std::fs::write(path, b"a replaced merger with different bytes").unwrap();
    })));
    let digest = hasher.hash_windows_manifest_tool(&path);
    set_before_read(None);
    assert_eq!(digest.unwrap(), hash_file(&path).unwrap());
    assert!(hasher.too_new());
    assert!(hasher.inputs_changed_since_keyed());
    let guarded = hasher.take_guarded_inputs();
    assert!(guarded.iter().any(|input| input.fingerprint.size == 10));
    assert!(guarded.iter().any(|input| input.fingerprint.size == 38));
}

#[test]
fn windows_manifest_tool_lookup_guards_earlier_absences_and_directory_replacements() {
    for change in [
        "earlier-file",
        "missing-directory",
        "replace-directory",
        "shadow",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let early = dir.path().join("early");
        let late = dir.path().join("late");
        let missing = dir.path().join("not-created/nested");
        let shadow = dir.path().join("shadow");
        for directory in [&early, &late, &shadow] {
            std::fs::create_dir(directory).unwrap();
        }
        std::fs::write(late.join("mt.exe"), b"original merger").unwrap();
        let mut hasher = FileHasher::new();
        hasher.arm_too_new_guard(wall_clock_ns() + 5_000_000_000, 0);
        let selected = crate::native_link_key::select_windows_manifest_tool(
            &[missing.clone(), early.clone(), late.clone()],
            std::slice::from_ref(&shadow),
            |directory| hasher.observe_windows_tool_directory(directory),
            |path| hasher.record_absent_tool_candidate(path),
        )
        .unwrap();
        assert_eq!(selected, late.join("mt.exe"));
        hasher.hash_windows_manifest_tool(&selected).unwrap();
        assert!(
            !hasher.inputs_changed_since_keyed(),
            "initial inputs: {change}"
        );
        let guarded = GuardedInputs {
            files: hasher.guard_inputs.borrow().clone(),
            absent_paths: hasher.guard_absent_paths.borrow().clone(),
            tool_directories: hasher.guard_tool_directories.borrow().clone(),
        };
        assert!(
            guarded
                .iter()
                .any(|input| Path::new(&input.fingerprint.path) == dir.path()),
            "nearest existing ancestor guards the absent directory"
        );
        assert!(
            guarded
                .iter()
                .any(|input| Path::new(&input.fingerprint.path) == selected)
        );
        match change {
            "earlier-file" => {
                std::fs::write(early.join("mt.exe"), b"earlier merger").unwrap();
            }
            "missing-directory" => {
                std::fs::create_dir_all(&missing).unwrap();
                std::fs::write(missing.join("mt.exe"), b"new directory merger").unwrap();
            }
            "replace-directory" => {
                std::fs::rename(&early, dir.path().join("old-early")).unwrap();
                std::fs::create_dir(&early).unwrap();
            }
            "shadow" => {
                std::fs::write(shadow.join("mt.exe"), b"shadow merger").unwrap();
            }
            _ => unreachable!(),
        }
        assert!(
            hasher.inputs_changed_since_keyed(),
            "changed lookup: {change}"
        );
        assert!(!FileHasher::guarded_inputs_unchanged_since_hash(&guarded));
        let next = crate::native_link_key::select_windows_manifest_tool(
            &[missing.clone(), early.clone(), late.clone()],
            std::slice::from_ref(&shadow),
            |directory| FileHasher::new().observe_windows_tool_directory(directory),
            |_| Ok(()),
        );
        match change {
            "earlier-file" => assert_eq!(next.unwrap(), early.join("mt.exe")),
            "missing-directory" => assert_eq!(next.unwrap(), missing.join("mt.exe")),
            "shadow" => assert!(next.is_err()),
            "replace-directory" => assert_eq!(next.unwrap(), selected),
            _ => unreachable!(),
        }
    }
}

#[test]
fn windows_manifest_tool_disappearing_after_directory_observation_retains_absence() {
    for missing_kind in ["shadow", "path"] {
        let dir = tempfile::tempdir().unwrap();
        let early = dir.path().join("early");
        let late = dir.path().join("late");
        let stable = dir.path().join("stable.rs");
        std::fs::create_dir(&early).unwrap();
        std::fs::create_dir(&late).unwrap();
        std::fs::write(&stable, b"stable file evidence").unwrap();
        let candidate = early.join("mt.exe");
        std::fs::write(&candidate, b"earlier original merger").unwrap();
        std::fs::write(late.join("mt.exe"), b"later selected merger").unwrap();
        let mut hasher = FileHasher::new();
        hasher.arm_too_new_guard(wall_clock_ns() + 5_000_000_000, 0);
        let search = if missing_kind == "path" {
            vec![early.clone(), late.clone()]
        } else {
            vec![late.clone()]
        };
        let shadows = if missing_kind == "shadow" {
            vec![early.clone()]
        } else {
            vec![]
        };
        let selected = crate::native_link_key::select_windows_manifest_tool(
            &search,
            &shadows,
            |directory| {
                hasher.observe_windows_tool_directory(directory)?;
                if directory == early.as_path() {
                    assert!(std::fs::symlink_metadata(&candidate).unwrap().is_file());
                    std::fs::remove_file(&candidate).unwrap();
                }
                Ok(())
            },
            |path| hasher.record_absent_tool_candidate(path),
        )
        .unwrap();
        assert_eq!(selected, late.join("mt.exe"));
        let mut guarded = hasher.take_guarded_inputs();
        assert_eq!(
            guarded.absent_paths,
            std::slice::from_ref(&candidate),
            "{missing_kind}"
        );
        // Hold supplied file observations stable to isolate negative evidence.
        let observed = ObservedFingerprint::from_path(&stable).unwrap();
        guarded.files = vec![observed.clone()];
        assert!(!FileHasher::guarded_inputs_moved_since_hash(&guarded));
        assert_eq!(
            FileHasher::guarded_inputs_unchanged_since_hash(&guarded),
            observed.fingerprint.inode != 0
        );
        let directory_time =
            filetime::FileTime::from_last_modification_time(&std::fs::metadata(&early).unwrap());
        std::fs::write(&candidate, b"reappeared earlier merger").unwrap();
        filetime::set_file_mtime(&early, directory_time).unwrap();
        assert!(
            FileHasher::guarded_inputs_moved_since_hash(&guarded),
            "{missing_kind}"
        );
        assert!(
            !FileHasher::guarded_inputs_unchanged_since_hash(&guarded),
            "{missing_kind}"
        );
    }
}

#[test]
fn windows_manifest_tool_file_only_drain_preserves_negative_candidate_veto() {
    let dir = tempfile::tempdir().unwrap();
    let early = dir.path().join("early");
    let late = dir.path().join("late");
    let stable = dir.path().join("stable.rs");
    std::fs::create_dir(&early).unwrap();
    std::fs::create_dir(&late).unwrap();
    std::fs::write(&stable, b"stable file evidence").unwrap();
    std::fs::write(late.join("mt.exe"), b"selected merger").unwrap();
    let mut hasher = FileHasher::new();
    hasher.arm_too_new_guard(wall_clock_ns() + 5_000_000_000, 0);
    hasher.hash(&stable).unwrap();
    crate::native_link_key::select_windows_manifest_tool(
        &[early.clone(), late],
        &[],
        |directory| hasher.observe_windows_tool_directory(directory),
        |path| hasher.record_absent_tool_candidate(path),
    )
    .unwrap();
    let files = hasher.take_guarded_file_observations();
    assert!(
        files
            .iter()
            .any(|input| Path::new(&input.fingerprint.path) == stable.as_path())
    );
    assert!(hasher.guard_inputs.borrow().is_empty());
    assert!(!hasher.inputs_changed_since_keyed());
    std::fs::write(early.join("mt.exe"), b"new earlier merger").unwrap();
    assert!(hasher.inputs_changed_since_keyed());
    let remaining = hasher.take_guarded_inputs();
    assert!(remaining.files.is_empty());
    assert!(
        !remaining.is_empty(),
        "negative evidence survives file-only serialization"
    );
    assert!(FileHasher::guarded_inputs_moved_since_hash(&remaining));
    assert!(!FileHasher::guarded_inputs_unchanged_since_hash(&remaining));
    assert!(hasher.take_guarded_inputs().is_empty());
}

#[test]
fn windows_manifest_tool_directory_guards_do_not_claim_unsettled_directories() {
    let dir = tempfile::tempdir().unwrap();
    let mut hasher = FileHasher::new();
    hasher.arm_too_new_guard(1, 0);
    hasher.observe_windows_tool_directory(dir.path()).unwrap();
    assert!(hasher.too_new());
    assert!(hasher.inputs_changed_since_keyed());
    assert_eq!(
        hasher.stats().cache_misses,
        0,
        "directory observations are not file hashes"
    );
    let file = dir.path().join("file");
    std::fs::write(&file, b"not a directory").unwrap();
    assert!(hasher.observe_windows_tool_directory(&file).is_err());
}

#[cfg(unix)]
#[test]
fn windows_manifest_tool_directory_guards_refuse_dangling_links() {
    let dir = tempfile::tempdir().unwrap();
    let link = dir.path().join("linked-tools");
    let target = dir.path().join("absent-tools");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    let mut hasher = FileHasher::new();
    hasher.arm_too_new_guard(wall_clock_ns() + 5_000_000_000, 0);
    assert!(hasher.observe_windows_tool_directory(&link).is_err());
    assert!(
        hasher
            .observe_windows_tool_directory(&link.join("nested"))
            .is_err()
    );
    std::fs::create_dir(&target).unwrap();
    hasher.observe_windows_tool_directory(&link).unwrap();
    assert!(!hasher.inputs_changed_since_keyed());
    let replacement = dir.path().join("other-tools");
    std::fs::create_dir(&replacement).unwrap();
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&replacement, &link).unwrap();
    assert!(hasher.inputs_changed_since_keyed());
}

#[cfg(unix)]
#[test]
fn windows_manifest_tool_search_permission_errors_fail_closed() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let early = dir.path().join("early");
    let late = dir.path().join("late");
    std::fs::create_dir(&early).unwrap();
    std::fs::create_dir(&late).unwrap();
    std::fs::write(late.join("mt.exe"), b"later merger").unwrap();
    std::fs::set_permissions(&early, std::fs::Permissions::from_mode(0o0)).unwrap();
    let metadata = std::fs::metadata(early.join("mt.exe"));
    let hasher = FileHasher::new();
    let result = crate::native_link_key::select_windows_manifest_tool(
        &[early.clone(), late],
        &[],
        |directory| hasher.observe_windows_tool_directory(directory),
        |path| hasher.record_absent_tool_candidate(path),
    );
    std::fs::set_permissions(&early, std::fs::Permissions::from_mode(0o700)).unwrap();
    if metadata.is_err_and(|error| error.kind() == std::io::ErrorKind::PermissionDenied) {
        assert!(
            result.is_err(),
            "an unreadable earlier candidate cannot select the later tool"
        );
    }
}

#[test]
fn missing_tool_directory_requires_both_observations_to_report_not_found() {
    use std::io::{Error, ErrorKind};
    for kind in [
        ErrorKind::PermissionDenied,
        ErrorKind::NotADirectory,
        ErrorKind::Other,
    ] {
        assert!(
            confirm_missing_tool_directory(Error::from(kind), || {
                panic!("a failed directory observation must stop before probing the link")
            })
            .is_err()
        );
        assert!(
            confirm_missing_tool_directory(Error::from(ErrorKind::NotFound), || {
                Err(Error::from(kind))
            })
            .is_err()
        );
    }
    confirm_missing_tool_directory(Error::from(ErrorKind::NotFound), || {
        Err(Error::from(ErrorKind::NotFound))
    })
    .unwrap();
    let root = tempfile::tempdir().unwrap();
    assert!(
        confirm_missing_tool_directory(Error::from(ErrorKind::NotFound), || {
            std::fs::metadata(root.path())
        })
        .is_err()
    );
}

#[test]
fn windows_libpath_parser_accepts_one_exact_argument() {
    for (argument, expected) in [
        (r"/LIBPATH:C:\sdk\lib", r"C:\sdk\lib"),
        (r"/libpath=C:\sdk\lib", r"C:\sdk\lib"),
        (r"-LIBPATH:C:\lld\lib", r"C:\lld\lib"),
        (r"-libpath=C:\lld\lib", r"C:\lld\lib"),
        (
            r#"/LIBPATH:"C:\Program Files\SDK\lib""#,
            r"C:\Program Files\SDK\lib",
        ),
        (
            r#"-Wl,/LIBPATH:"C:\Program Files\SDK\lib""#,
            r"C:\Program Files\SDK\lib",
        ),
        (
            r#"-Wl,-LiBpAtH:"C:\Program Files\LLVM\lib""#,
            r"C:\Program Files\LLVM\lib",
        ),
    ] {
        assert_eq!(
            windows_libpath_argument(argument).unwrap().as_deref(),
            Some(expected),
            "{argument}"
        );
    }
    assert_eq!(windows_libpath_argument("/DEBUG").unwrap(), None);

    for argument in [
        "/LIBPATH:",
        r#"/LIBPATH:"C:\unterminated"#,
        r#"/LIBPATH:"C:\sdk\lib" /DEBUG"#,
        r"/LIBPATH:C:\Program Files\SDK\lib",
        r"/DEBUG /LIBPATH:C:\sdk\lib",
        r"/DEBUG -LIBPATH:C:\lld\lib",
        r"-Wl,/DEBUG,-LIBPATH:C:\lld\lib",
    ] {
        assert!(
            windows_libpath_argument(argument).is_err(),
            "ambiguous or empty argument must fail closed: {argument}"
        );
    }
}

#[test]
fn windows_lld_libpath_preserves_shadowing_order() {
    let directory = tempfile::tempdir().unwrap();
    let first = directory.path().join("lld-first");
    let second = directory.path().join("link-second");
    std::fs::create_dir_all(&first).unwrap();
    std::fs::create_dir_all(&second).unwrap();
    std::fs::write(first.join("shadowed.lib"), b"first").unwrap();
    std::fs::write(second.join("shadowed.lib"), b"second").unwrap();
    let args = RustcArgs::parse(&[
        "rustc".into(),
        "--crate-type=bin".into(),
        format!("-Clink-arg=-LIBPATH:{}", first.display()),
        format!("-Clink-arg=/LIBPATH:{}", second.display()),
    ])
    .unwrap();

    assert_eq!(
        windows_native_link_search_dirs(&args).unwrap(),
        WindowsNativeLinkSearchDirs {
            rustc: Vec::new(),
            linker: vec![first, second],
            files: vec![],
            default_libraries: vec![],
        }
    );
}

#[test]
fn windows_native_link_search_dirs_honor_only_linker_visible_l_kinds() {
    let directory = tempfile::tempdir().unwrap();
    let native = directory.path().join("native");
    let all = directory.path().join("all");
    let bare = directory.path().join("bare");
    let libpath = directory.path().join("path with spaces");
    let unknown = format!("custom={}", directory.path().join("unknown").display());
    for path in [&native, &all, &bare, &libpath] {
        std::fs::create_dir_all(path).unwrap();
    }
    let args = RustcArgs::parse(&[
        "rustc".into(),
        "--crate-type=bin".into(),
        "-L".into(),
        format!("native={}", native.display()),
        format!("-Lall={}", all.display()),
        format!("-L{}", bare.display()),
        format!("-L{unknown}"),
        format!(
            "-Ldependency={}",
            directory.path().join("dependency").display()
        ),
        format!("-Lcrate={}", directory.path().join("crate").display()),
        format!(
            "-Lframework={}",
            directory.path().join("framework").display()
        ),
        format!(r#"-Clink-arg=/LIBPATH:"{}""#, libpath.display()),
        "-Clink-arg=/DEBUG".into(),
    ])
    .unwrap();
    assert_eq!(
        windows_native_link_search_dirs(&args).unwrap(),
        WindowsNativeLinkSearchDirs {
            rustc: vec![
                native.clone(),
                all.clone(),
                bare.clone(),
                PathBuf::from(unknown.clone())
            ],
            linker: vec![native, all, bare, PathBuf::from(unknown), libpath],
            files: vec![],
            default_libraries: vec![],
        }
    );
}

#[test]
fn native_macos_sdk_probe_fails_closed() {
    let bin = parsed_linked_bin(None);
    let mut hasher = blake3::Hasher::new();
    let err = fold_native_link_runtime_identity(
        &mut hasher,
        &bin,
        DARWIN_RUSTC_VERSION,
        false,
        true,
        |_| unreachable!("macOS fold must not probe Linux CRT"),
        |_, _| unreachable!("macOS fold must not place a Linux linker"),
        |_| anyhow::bail!("sdk missing"),
        &KeyEnv::default(),
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("determining macOS SDK identity for cache key")
    );
}

#[test]
fn the_sdk_probe_gets_sdkroot_from_the_snapshot() {
    let bin = parsed_linked_bin(None);
    let probed = |env: &KeyEnv| {
        let mut sdkroot = None;
        fold_native_link_runtime_identity(
            &mut blake3::Hasher::new(),
            &bin,
            DARWIN_RUSTC_VERSION,
            false,
            true,
            |_| unreachable!("macOS fold must not probe Linux CRT"),
            |_, _| unreachable!("macOS fold must not place a Linux linker"),
            |value| {
                sdkroot = Some(value);
                Ok("sdk".to_string())
            },
            env,
        )
        .unwrap();
        sdkroot.expect("the SDK was probed")
    };
    assert_eq!(
        probed(&env_with("SDKROOT", "/sdk")).as_deref(),
        Some("/sdk")
    );
    assert_eq!(probed(&KeyEnv::default()), None);
}

/// An unremapped build bakes its working directory into DWARF, so the
/// snapshot's cwd is part of its identity.
#[test]
fn unremapped_identity_folds_the_snapshot_cwd() {
    let args = RustcArgs::parse(&["rustc".to_string(), "lib.rs".to_string()]).unwrap();
    let fold = |cwd: Option<&str>| {
        let mut hasher = blake3::Hasher::new();
        let env = KeyEnv::from_parts([] as [(&str, &str); 0], cwd.map(PathBuf::from));
        fold_unremapped_path_identity(
            &mut hasher,
            &args,
            &PathNormalizer::empty(),
            &env,
            &[],
            false,
        );
        hasher.finalize()
    };
    assert_ne!(fold(Some("/work/a")), fold(Some("/work/b")));
    assert_ne!(fold(Some("/work/a")), fold(None));
    assert_eq!(fold(Some("/work/a")), fold(Some("/work/a")));
}

fn hash_unremapped(
    args: &RustcArgs,
    normalizer: &PathNormalizer,
    env: &KeyEnv,
    sources: &[PathBuf],
) -> blake3::Hash {
    let mut hasher = blake3::Hasher::new();
    fold_unremapped_path_identity(&mut hasher, args, normalizer, env, sources, false);
    hasher.finalize()
}

fn normalizer_for(target: &std::path::Path, base: &std::path::Path) -> PathNormalizer {
    PathNormalizer::empty()
        .with_target_dir(Some(target))
        .with_base_dirs(&[base.to_string_lossy().into_owned()])
}

/// A registry crate built by trybuild records its package directory, not the
/// per-worktree target directory. Two targets must share that key. `OUT_DIR`
/// is recorded when the crate includes it, and a coverage build still folds
/// a target nothing in the compile reaches.
#[test]
fn trybuild_folds_only_prefixes_the_artifact_reaches() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let registry = dir.path().join("registry/src/dep-hash");
    std::fs::create_dir_all(registry.join("src")).unwrap();
    let target_a = dir.path().join("wt-a/target");
    let target_b = dir.path().join("wt-b/target");
    std::fs::create_dir_all(&target_a).unwrap();
    std::fs::create_dir_all(&target_b).unwrap();
    let registry = registry.canonicalize().unwrap();
    let target_a = target_a.canonicalize().unwrap();
    let target_b = target_b.canonicalize().unwrap();
    let source = registry.join("src/lib.rs");

    let mut trybuild = RustcArgs::parse(&[
        "rustc".into(),
        "--cfg".into(),
        "trybuild".into(),
        source.display().to_string(),
    ])
    .unwrap();
    trybuild.path_normalize_disabled = false;
    assert!(trybuild.is_trybuild_unit());
    let env = KeyEnv::from_parts([] as [(&str, &str); 0], Some(registry.clone()));
    let sources = [source.clone()];
    let shared = |target: &std::path::Path| {
        hash_unremapped(
            &trybuild,
            &normalizer_for(target, &registry),
            &env,
            &sources,
        )
    };
    assert_eq!(
        shared(&target_a),
        shared(&target_b),
        "a target prefix the rmeta does not reach stays out of the key"
    );

    let out_a = target_a.join("debug/build/dep/out");
    let out_b = target_b.join("debug/build/dep/out");
    let with_out = |out: &std::path::Path, target: &std::path::Path| {
        let env = KeyEnv::from_parts([("OUT_DIR", out.to_str().unwrap())], Some(registry.clone()));
        let included = [source.clone(), out.join("generated.rs")];
        hash_unremapped(
            &trybuild,
            &normalizer_for(target, &registry),
            &env,
            &included,
        )
    };
    assert_ne!(
        with_out(&out_a, &target_a),
        with_out(&out_b, &target_b),
        "OUT_DIR is inside the rmeta, so its prefix stays"
    );

    let mut coverage = RustcArgs::parse(&[
        "rustc".into(),
        "-C".into(),
        "instrument-coverage".into(),
        source.display().to_string(),
    ])
    .unwrap();
    coverage.path_normalize_disabled = false;
    assert!(coverage.skip_path_remap());
    assert!(!coverage.is_trybuild_unit());
    let covered = |target: &std::path::Path| {
        hash_unremapped(
            &coverage,
            &normalizer_for(target, &registry),
            &env,
            &sources,
        )
    };
    assert_ne!(
        covered(&target_a),
        covered(&target_b),
        "coverage still folds a target prefix the compile does not reach"
    );

    let hash_for = |args: &RustcArgs, target: &Path| {
        hash_unremapped(args, &normalizer_for(target, &registry), &env, &sources)
    };
    coverage.cfgs.push("trybuild".into());
    assert_ne!(
        hash_for(&coverage, &target_a),
        hash_for(&coverage, &target_b),
        "trybuild does not relax coverage's path-local key"
    );
    trybuild.path_normalize_disabled = true;
    assert_ne!(
        hash_for(&trybuild, &target_a),
        hash_for(&trybuild, &target_b),
        "trybuild does not relax an explicit path-normalization opt-out"
    );
}

#[test]
fn trybuild_artifact_paths_join_a_relative_source_and_ignore_an_empty_out_dir() {
    let relative = RustcArgs::parse(&[
        "rustc".into(),
        "--cfg".into(),
        "trybuild".into(),
        "src/lib.rs".into(),
    ])
    .unwrap();
    let joined = trybuild_paths_in_the_artifact(
        &relative,
        &KeyEnv::from_parts(
            [] as [(&str, &str); 0],
            Some(std::path::PathBuf::from("/registry/dep")),
        ),
        &[],
        false,
    );
    assert!(
        joined
            .iter()
            .any(|path| path == std::path::Path::new("/registry/dep/src/lib.rs"))
    );
    assert!(path_is_under(
        std::path::Path::new("/registry/dep/src/lib.rs"),
        "/registry/dep"
    ));
    assert!(!path_is_under(
        std::path::Path::new("/registry/dep/src/lib.rs"),
        "/registry/depot"
    ));

    let absolute = RustcArgs::parse(&[
        "rustc".into(),
        "--cfg".into(),
        "trybuild".into(),
        "/registry/dep/src/lib.rs".into(),
    ])
    .unwrap();
    let kept = trybuild_paths_in_the_artifact(
        &absolute,
        &KeyEnv::from_parts(
            [("OUT_DIR", "")],
            Some(std::path::PathBuf::from("/somewhere/else")),
        ),
        &[],
        true,
    );
    assert!(
        kept.iter()
            .any(|path| path == std::path::Path::new("/registry/dep/src/lib.rs"))
    );
    assert_eq!(kept.len(), 2, "an empty OUT_DIR is not a path");
}

/// Cargo sets `OUT_DIR` for every crate with a build script, but a trybuild
/// rmeta records it only when the compile reads from it: a generated source
/// in dep-info, or an env dep that keeps an `OUT_DIR` path.
#[test]
fn trybuild_keys_out_dir_only_when_the_compile_reads_it() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let registry = dir.path().join("registry/src/dep-hash");
    std::fs::create_dir_all(registry.join("src")).unwrap();
    let registry = registry.canonicalize().unwrap();
    let source = registry.join("src/lib.rs");
    std::fs::write(&source, "pub fn f() {}").unwrap();
    let mut args = RustcArgs::parse(&[
        "rustc".into(),
        "--crate-name".into(),
        "dep".into(),
        "--cfg".into(),
        "trybuild".into(),
        source.display().to_string(),
    ])
    .unwrap();
    args.path_normalize_disabled = false;
    assert!(args.is_trybuild_unit());

    let target = |checkout: &str| {
        let target = dir.path().join(checkout).join("target");
        let out_dir = target.join("debug/build/dep-hash/out");
        std::fs::create_dir_all(&out_dir).unwrap();
        std::fs::write(out_dir.join("gen.rs"), "pub fn g() {}").unwrap();
        (
            target.canonicalize().unwrap(),
            out_dir.canonicalize().unwrap(),
        )
    };
    let (target_a, out_a) = target("wt-a");
    let (target_b, out_b) = target("wt-b");
    let key = |target: &Path, out_dir: &Path, generated: bool, env_deps: &[&str]| {
        let mut source_files = vec![source.clone()];
        if generated {
            source_files.push(out_dir.join("gen.rs"));
        }
        provide_dep_info(
            DepInfo {
                source_files,
                env_deps: env_deps
                    .iter()
                    .map(|var| (var.to_string(), Some(out_dir.to_str().unwrap().to_string())))
                    .collect(),
            },
            None,
        );
        let env = KeyEnv::from_parts([("OUT_DIR", out_dir)], Some(registry.clone()));
        let (key, outputs) = compute_cache_key_with_outputs(
            &args,
            &FileHasher::new(),
            &normalizer_for(target, &registry),
            &env,
        );
        (key.unwrap(), outputs.fields.unwrap()["remap"].clone())
    };

    let (key_a, remap_a) = key(&target_a, &out_a, false, &[]);
    let (key_b, remap_b) = key(&target_b, &out_b, false, &[]);
    assert_eq!(
        remap_a, remap_b,
        "an OUT_DIR the compile never reads stays out of the remap group"
    );
    assert_eq!(key_a, key_b, "two target dirs share the unit");

    assert_ne!(
        key(&target_a, &out_a, true, &[]).1,
        key(&target_b, &out_b, true, &[]).1,
        "an included file under OUT_DIR is recorded in the rmeta"
    );
    assert_ne!(
        key(&target_a, &out_a, false, &["OUT_DIR"]).1,
        key(&target_b, &out_b, false, &["OUT_DIR"]).1,
        "an OUT_DIR env dep kept as a value is recorded in the rmeta"
    );
}

#[test]
fn trybuild_out_dir_ownership_resolves_relative_dep_info_paths() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let cwd = root.join("registry/pkg");
    let out = root.join("work/target/build/dep/out");
    let relative_out = PathBuf::from("../../work/target/build/dep/out");
    // PathBuf::join removes parents after a Windows verbatim prefix.
    let join_spelled = |base: &Path, suffix: &Path| {
        let mut spelling = base.as_os_str().to_os_string();
        for component in suffix.components() {
            spelling.push(std::path::MAIN_SEPARATOR_STR);
            spelling.push(component.as_os_str());
        }
        PathBuf::from(spelling)
    };
    let spelled_out = join_spelled(&cwd, &relative_out);
    let spelled_source = join_spelled(&out, Path::new("../outside/gen.rs"));
    assert!(spelled_source.starts_with(&out));
    for path in [&spelled_out, &spelled_source] {
        assert!(
            path.components()
                .any(|component| component == std::path::Component::ParentDir)
        );
    }
    let args = RustcArgs::parse(&[
        "rustc".into(),
        "--cfg".into(),
        "trybuild".into(),
        "src/lib.rs".into(),
    ])
    .unwrap();
    for (label, cwd, out_dir, source, kept) in [
        (
            "relative source with parent components",
            Some(cwd.as_path()),
            out.clone(),
            relative_out.join("gen.rs"),
            true,
        ),
        (
            "relative OUT_DIR with parent components",
            Some(cwd.as_path()),
            relative_out.clone(),
            out.join("gen.rs"),
            true,
        ),
        (
            "absolute OUT_DIR with parent components",
            Some(cwd.as_path()),
            spelled_out,
            out.join("gen.rs"),
            true,
        ),
        (
            "relative source below the invocation cwd",
            Some(cwd.as_path()),
            cwd.join("generated"),
            PathBuf::from("generated/gen.rs"),
            true,
        ),
        (
            "sibling directory is not OUT_DIR",
            Some(cwd.as_path()),
            out.clone(),
            relative_out.with_file_name("out-other").join("gen.rs"),
            false,
        ),
        (
            "an emitted spelling still names OUT_DIR before a parent component",
            Some(cwd.as_path()),
            out.clone(),
            spelled_source,
            true,
        ),
        (
            "unknown cwd cannot disprove a relative source belongs to OUT_DIR",
            None,
            out.clone(),
            PathBuf::from("generated/gen.rs"),
            true,
        ),
        (
            "unknown cwd does not affect absolute unrelated sources",
            None,
            out.clone(),
            root.join("other/gen.rs"),
            false,
        ),
        (
            "unknown cwd cannot anchor a relative OUT_DIR",
            None,
            PathBuf::from("generated"),
            root.join("other/gen.rs"),
            true,
        ),
    ] {
        if let Some(cwd) = cwd {
            std::fs::create_dir_all(cwd).unwrap();
        }
        let resolved_out = collapse_lexical(&joined_under(cwd, &out_dir));
        if resolved_out.is_absolute() {
            std::fs::create_dir_all(&resolved_out).unwrap();
        }
        let resolved_source = collapse_lexical(&joined_under(cwd, &source));
        if resolved_source.is_absolute() {
            std::fs::create_dir_all(resolved_source.parent().unwrap()).unwrap();
            std::fs::write(&resolved_source, "pub fn generated() {}\n").unwrap();
        }
        let env = KeyEnv::from_parts(
            [("OUT_DIR", out_dir.as_os_str())],
            cwd.map(Path::to_path_buf),
        );
        let reached = trybuild_paths_in_the_artifact(&args, &env, &[source], false);
        assert_eq!(
            reached.contains(&joined_under(cwd, &out_dir)),
            kept,
            "{label}"
        );
    }
}

#[test]
fn trybuild_unknown_cwd_retains_existing_relative_path_guards() {
    let _lock = key_test_lock();
    let cwd = std::env::current_dir().unwrap();
    let dir = tempfile::tempdir_in(&cwd).unwrap();
    let relative_root = dir.path().strip_prefix(&cwd).unwrap();
    let out = dir.path().join("out");
    let source = dir.path().join("outside.rs");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::write(&source, "pub fn f() {}\n").unwrap();
    let args = RustcArgs::parse(&[
        "rustc".into(),
        "--cfg=trybuild".into(),
        source.display().to_string(),
    ])
    .unwrap();
    for (label, out_dir, source) in [
        ("relative OUT_DIR", relative_root.join("out"), source),
        ("relative source", out, relative_root.join("outside.rs")),
    ] {
        let canonical_out = std::fs::canonicalize(&out_dir).unwrap();
        let canonical_source = std::fs::canonicalize(&source).unwrap();
        assert!(
            !canonical_source.starts_with(&canonical_out),
            "{label}: filesystem containment must not mask the unknown anchor"
        );
        let env = KeyEnv::from_parts([("OUT_DIR", out_dir.as_os_str())], None);
        let reached = trybuild_paths_in_the_artifact(&args, &env, &[source], false);
        assert!(reached.contains(&out_dir), "{label}");
    }
}

#[cfg(unix)]
#[test]
fn trybuild_out_dir_ownership_preserves_native_path_components() {
    use std::os::unix::ffi::OsStringExt;

    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let cwd = root.join("registry/pkg");
    let args = RustcArgs::parse(&["rustc".into(), "src/lib.rs".into()]).unwrap();
    let non_utf8 = std::ffi::OsString::from_vec(b"out-\xff".to_vec());
    for (out, relative) in [
        (
            root.join("work/out"),
            PathBuf::from(r"../../work/out/..\literal/gen.rs"),
        ),
        (
            root.join("work").join(&non_utf8),
            PathBuf::from("../../work").join(non_utf8).join("gen.rs"),
        ),
    ] {
        let env = KeyEnv::from_parts([("OUT_DIR", out.as_os_str())], Some(cwd.clone()));
        let reached = trybuild_paths_in_the_artifact(&args, &env, &[relative], false);
        assert!(reached.contains(&out), "native path {}", out.display());
    }
}

#[cfg(unix)]
#[test]
fn trybuild_keys_keep_out_dir_when_dep_info_uses_a_canonical_alias() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let canonical = root.join("canonical");
    let alias = root.join("alias");
    std::fs::create_dir_all(&canonical).unwrap();
    std::os::unix::fs::symlink(&canonical, &alias).unwrap();
    let registry = root.join("registry/dep");
    std::fs::create_dir_all(registry.join("src")).unwrap();
    let source = registry.join("src/lib.rs");
    std::fs::write(
        &source,
        r#"include!(concat!(env!("OUT_DIR"), "/generated.rs"));"#,
    )
    .unwrap();
    let mut args = RustcArgs::parse(&[
        "rustc".into(),
        "--crate-name=dep".into(),
        "--crate-type=rlib".into(),
        "--emit=metadata".into(),
        "--cfg=trybuild".into(),
        source.display().to_string(),
    ])
    .unwrap();
    args.path_normalize_disabled = false;
    let key = |worktree: &str| {
        let target = alias.join(worktree).join("target");
        let out = target.join("debug/build/dep/out");
        std::fs::create_dir_all(&out).unwrap();
        std::fs::write(out.join("generated.rs"), "pub fn generated() {}\n").unwrap();
        let included = std::fs::canonicalize(&out).unwrap().join("generated.rs");
        assert!(!included.starts_with(&out), "the spellings must differ");
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone(), included],
                env_deps: vec![("OUT_DIR".into(), Some(out.display().to_string()))],
            },
            None,
        );
        let env = KeyEnv::from_parts([("OUT_DIR", out.as_os_str())], Some(registry.clone()));
        let (key, outputs) = compute_cache_key_with_outputs(
            &args,
            &FileHasher::new(),
            &normalizer_for(&target, &registry),
            &env,
        );
        assert!(!outputs.bakes_out_dir, "OUT_DIR only locates an include");
        (key.unwrap(), outputs.fields.unwrap())
    };
    let (key_a, fields_a) = key("wt-a");
    let (key_b, fields_b) = key("wt-b");
    assert_eq!(fields_a["sources"], fields_b["sources"]);
    assert_eq!(fields_a["env_deps"], fields_b["env_deps"]);
    assert_ne!(fields_a["remap"], fields_b["remap"]);
    assert_ne!(
        key_a, key_b,
        "canonical aliases must not erase the raw guard"
    );
}

#[test]
fn trybuild_out_dir_canonical_errors_keep_the_raw_prefix() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let registry = root.join("registry/dep");
    std::fs::create_dir_all(&registry).unwrap();
    let source = registry.join("lib.rs");
    std::fs::write(&source, "pub fn f() {}\n").unwrap();
    let mut args = RustcArgs::parse(&[
        "rustc".into(),
        "--cfg=trybuild".into(),
        source.display().to_string(),
    ])
    .unwrap();
    args.path_normalize_disabled = false;
    for missing_out in [true, false] {
        let identity = |worktree: &str| {
            let target = root.join(worktree).join("target");
            let out = target.join(if missing_out { "missing-out" } else { "out" });
            std::fs::create_dir_all(&target).unwrap();
            if !missing_out {
                std::fs::create_dir_all(&out).unwrap();
            }
            let input = if missing_out {
                source.clone()
            } else {
                registry.join("missing-source.rs")
            };
            let env = KeyEnv::from_parts([("OUT_DIR", out.as_os_str())], Some(registry.clone()));
            hash_unremapped(&args, &normalizer_for(&target, &registry), &env, &[input])
        };
        assert_ne!(
            identity("wt-a"),
            identity("wt-b"),
            "missing_out={missing_out}"
        );
    }
}

#[test]
fn metadata_only_outputs_do_not_probe_crt_or_sdk() {
    let mut metadata = parsed_linked_bin(None);
    metadata.emit = vec!["metadata".to_string()];
    let mut hasher = blake3::Hasher::new();
    fold_native_link_runtime_identity(
        &mut hasher,
        &metadata,
        GNU_RUSTC_VERSION,
        true,
        true,
        |_| panic!("metadata-only output must not probe CRT"),
        |_, _| panic!("metadata-only output must not place a linker"),
        |_| panic!("metadata-only output must not probe SDK"),
        &KeyEnv::default(),
    )
    .unwrap();
}

#[test]
fn crt_fold_requires_linux_os_and_linux_rustc_host() {
    let args = parsed_linked_bin(None);
    let a = crt_fold_key(
        &args,
        DARWIN_RUSTC_VERSION,
        true,
        false,
        "crt1.o=aaa;libc.so.6=bbb",
        "",
        None,
    )
    .unwrap();
    let b = crt_fold_key(
        &args,
        DARWIN_RUSTC_VERSION,
        true,
        false,
        "crt1.o=zzz;libc.so.6=yyy",
        "",
        None,
    )
    .unwrap();
    assert_eq!(
        a, b,
        "a Darwin rustc hosted on Linux must not fold Linux CRT objects"
    );
}

#[test]
fn sdk_fold_requires_macos_os_and_darwin_rustc_host() {
    let args = parsed_linked_bin(None);
    let a = crt_fold_key(&args, GNU_RUSTC_VERSION, false, true, "", "14.0 (a)", None).unwrap();
    let b = crt_fold_key(&args, GNU_RUSTC_VERSION, false, true, "", "15.0 (b)", None).unwrap();
    assert_eq!(
        a, b,
        "a GNU rustc hosted on macOS must not fold the Darwin SDK"
    );
}

#[test]
fn windows_hosts_do_not_key_linux_crt_or_macos_sdk() {
    let bin = parsed_linked_bin(None);
    assert_eq!(
        crt_fold_key(
            &bin,
            GNU_RUSTC_VERSION,
            false,
            false,
            "crt1.o=aaa;libc.so.6=bbb",
            "14.0 (a)",
            Some("11.0"),
        )
        .unwrap(),
        crt_fold_key(
            &bin,
            DARWIN_RUSTC_VERSION,
            false,
            false,
            "crt1.o=zzz;libc.so.6=yyy",
            "15.0 (b)",
            Some("12.0"),
        )
        .unwrap(),
        "Windows hosts keep the existing linker --version identity only"
    );
}

#[test]
fn libc_probe_output_parsing_is_strict_and_canonical() {
    assert_eq!(
        parse_getconf_gnu_libc("glibc 2.39\n").as_deref(),
        Some("2.39")
    );
    assert_eq!(parse_getconf_gnu_libc("musl 1.2.5\n"), None);
    assert_eq!(parse_getconf_gnu_libc("glibc unknown\n"), None);

    assert_eq!(
        parse_ldd_libc("ldd (Debian GLIBC 2.36-9) 2.36\nCopyright ..."),
        Some((LinuxLibcFamily::Gnu, "2.36".to_string()))
    );
    assert_eq!(
        parse_ldd_libc("musl libc (x86_64)\nVersion 1.2.5\nDynamic Program Loader"),
        Some((LinuxLibcFamily::Musl, "1.2.5".to_string()))
    );
    assert_eq!(parse_ldd_libc("BusyBox ldd\n"), None);
}

#[test]
fn is_valid_cache_key_accepts_real_blake3_hex() {
    // A real key is 64 lowercase hex chars (blake3 to_hex).
    let key = fold_labeled("seed".into(), "label", "value");
    assert_eq!(key.len(), 64);
    assert!(is_valid_cache_key(&key));
    assert!(is_valid_cache_key(&"a".repeat(64)));
    assert!(is_valid_cache_key(&"0123456789abcdef".repeat(4)));
}

#[test]
fn apply_key_salt_no_salt_is_identity() {
    let base = "deadbeef".to_string();
    // None and empty/whitespace are both treated as "unsalted" and
    // must return the base key byte-for-byte (no CACHE_KEY_VERSION
    // bump, no effect for projects that never set it).
    assert_eq!(apply_key_salt(base.clone(), None, "crate"), base);
    assert_eq!(apply_key_salt(base.clone(), Some(""), "crate"), base);
}

#[test]
fn apply_key_salt_changes_key_and_is_salt_specific() {
    let base = "deadbeef".to_string();
    let a = apply_key_salt(base.clone(), Some("toolchain-A"), "crate");
    let b = apply_key_salt(base.clone(), Some("toolchain-B"), "crate");
    // A salt re-keys, and distinct salts produce distinct keys.
    assert_ne!(a, base);
    assert_ne!(b, base);
    assert_ne!(a, b);
    // Deterministic: same (base, salt) → same key.
    assert_eq!(a, apply_key_salt(base, Some("toolchain-A"), "crate"));
}

/// Set `name` for the duration of the guard, restoring the previous value
/// (or absence) on drop. Callers must hold [`key_test_lock`]: the process
/// environment is global and `apply_key_env_vars` reads all of it.
struct ScopedEnv {
    name: &'static str,
    previous: Option<std::ffi::OsString>,
}

impl ScopedEnv {
    fn set(name: &'static str, value: &str) -> Self {
        let previous = std::env::var_os(name);
        // SAFETY: single-threaded test body under `key_test_lock`.
        unsafe { std::env::set_var(name, value) };
        Self { name, previous }
    }

    fn unset(name: &'static str) -> Self {
        let previous = std::env::var_os(name);
        // SAFETY: single-threaded test body under `key_test_lock`.
        unsafe { std::env::remove_var(name) };
        Self { name, previous }
    }
}

impl Drop for ScopedEnv {
    fn drop(&mut self) {
        // SAFETY: single-threaded test body under `key_test_lock`.
        unsafe {
            match self.previous.take() {
                Some(value) => std::env::set_var(self.name, value),
                None => std::env::remove_var(self.name),
            }
        }
    }
}

#[test]
fn key_env_var_matches_exact_prefix_and_case() {
    let patterns = vec!["BOLTFFI_*".to_string(), "MODE".to_string()];
    // Trailing `*` is a prefix glob, including the degenerate zero-suffix case.
    assert!(key_env_var_matches(&patterns, "BOLTFFI_BINDING_EXPANSION"));
    assert!(key_env_var_matches(&patterns, "BOLTFFI_"));
    // A bare name matches only itself, not names it is a prefix of.
    assert!(key_env_var_matches(&patterns, "MODE"));
    assert!(!key_env_var_matches(&patterns, "MODE_EXTRA"));
    assert!(!key_env_var_matches(&patterns, "BOLTFF"));
    assert!(!key_env_var_matches(&patterns, "UNRELATED"));
    // ASCII case-insensitive, so a Windows environment behaves like a Unix one.
    assert!(key_env_var_matches(&patterns, "mode"));
    assert!(key_env_var_matches(&patterns, "boltffi_root"));
}

#[test]
fn key_env_var_matches_treats_interior_star_literally() {
    // Only a trailing `*` globs; an interior one is a literal character that
    // no real env var name carries. `normalize_key_env_vars` warns about it.
    let patterns = vec!["A*B".to_string()];
    assert!(!key_env_var_matches(&patterns, "AXB"));
    assert!(!key_env_var_matches(&patterns, "AB"));
    assert!(key_env_var_matches(&patterns, "A*B"));
}

#[test]
fn apply_key_env_vars_no_patterns_is_identity() {
    let base = "deadbeef".to_string();
    // Feature off must leave the key byte-for-byte unchanged — that is what
    // lets this ship without a CACHE_KEY_VERSION bump.
    assert_eq!(apply_key_env_vars(base.clone(), &[], "crate"), base);
    assert_eq!(key_env_guard(&[]), None);
}

#[test]
fn adaptive_key_env_guard_changes_with_the_selected_value() {
    let _lock = key_test_lock();
    let patterns = vec!["KACHE_TEST_ADAPTIVE_ENV".to_string()];
    let first = {
        let _guard = ScopedEnv::set("KACHE_TEST_ADAPTIVE_ENV", "one");
        key_env_guard(&patterns).unwrap()
    };
    let second = {
        let _guard = ScopedEnv::set("KACHE_TEST_ADAPTIVE_ENV", "two");
        key_env_guard(&patterns).unwrap()
    };
    assert_ne!(first, second);
}

#[test]
fn apply_key_env_vars_separates_set_from_unset() {
    let _lock = key_test_lock();
    let base = "deadbeef".to_string();
    let patterns = vec!["KACHE_TEST_EXPANSION".to_string()];

    let unset = {
        let _guard = ScopedEnv::unset("KACHE_TEST_EXPANSION");
        apply_key_env_vars(base.clone(), &patterns, "crate")
    };
    let set_empty = {
        let _guard = ScopedEnv::set("KACHE_TEST_EXPANSION", "");
        apply_key_env_vars(base.clone(), &patterns, "crate")
    };
    let set_one = {
        let _guard = ScopedEnv::set("KACHE_TEST_EXPANSION", "1");
        apply_key_env_vars(base.clone(), &patterns, "crate")
    };
    let set_two = {
        let _guard = ScopedEnv::set("KACHE_TEST_EXPANSION", "2");
        apply_key_env_vars(base.clone(), &patterns, "crate")
    };

    // The #635 case: a proc macro branching on this var produces different
    // artifacts from a byte-identical rustc command line, so the two modes
    // must not share a key.
    assert_ne!(unset, set_one);
    assert_ne!(set_one, set_two);
    // `var("X")` distinguishes unset from set-to-empty, so the key must too.
    assert_ne!(unset, set_empty);
    // Declaring the var re-keys even when it is unset. Without this the
    // unset build would land back on the poisoned entry that motivated
    // the declaration in the first place.
    assert_ne!(unset, base);
}

#[test]
fn apply_key_env_vars_matches_by_prefix_glob() {
    let _lock = key_test_lock();
    let base = "deadbeef".to_string();
    let patterns = vec!["KACHE_TEST_PREFIX_*".to_string()];

    let none = {
        let _a = ScopedEnv::unset("KACHE_TEST_PREFIX_MODE");
        apply_key_env_vars(base.clone(), &patterns, "crate")
    };
    let one = {
        let _a = ScopedEnv::set("KACHE_TEST_PREFIX_MODE", "on");
        apply_key_env_vars(base.clone(), &patterns, "crate")
    };
    assert_ne!(none, one);
}

#[test]
fn apply_key_env_vars_is_declaration_order_and_case_independent() {
    use crate::config::normalize_key_env_vars;

    let _lock = key_test_lock();
    let base = "deadbeef".to_string();
    let _a = ScopedEnv::set("KACHE_TEST_ORDER_A", "1");
    let _b = ScopedEnv::set("KACHE_TEST_ORDER_B", "2");

    // The patterns are folded, so any two lists that SELECT the same
    // variables have to reduce to the same bytes — otherwise the feature
    // splits the cache between teammates instead of correcting it.
    // `normalize_key_env_vars` (applied by `Config::load`) does the
    // canonicalizing; this pins that the fold actually depends on it.
    let canonical = normalize_key_env_vars(
        [
            "KACHE_TEST_ORDER_A".to_string(),
            "KACHE_TEST_ORDER_B".to_string(),
        ],
        "test",
    );
    let expected = apply_key_env_vars(base.clone(), &canonical, "crate");
    for spelling in [
        // reordered
        vec![
            "KACHE_TEST_ORDER_B".to_string(),
            "KACHE_TEST_ORDER_A".to_string(),
        ],
        // differently cased (matching is case-insensitive)
        vec![
            "kache_test_order_a".to_string(),
            "Kache_Test_Order_B".to_string(),
        ],
        // duplicated, with stray whitespace
        vec![
            " KACHE_TEST_ORDER_A ".to_string(),
            "KACHE_TEST_ORDER_A".to_string(),
            "KACHE_TEST_ORDER_B".to_string(),
        ],
    ] {
        let normalized = normalize_key_env_vars(spelling.clone(), "test");
        assert_eq!(
            apply_key_env_vars(base.clone(), &normalized, "crate"),
            expected,
            "equivalent declaration {spelling:?} must fold identically"
        );
    }
}

/// `(name, value)` pair from string literals, for the digest tests.
fn pair(name: &str, value: &str) -> (Vec<u8>, Vec<u8>) {
    (name.as_bytes().to_vec(), value.as_bytes().to_vec())
}

#[test]
fn key_env_digest_ignores_environ_order() {
    let patterns = vec!["X*".to_string()];
    // `vars_os` order is platform-defined. Two machines listing the same
    // variables in a different order describe the same environment and must
    // land on the same entry, or the feature splits the cache by host.
    let forward = vec![pair("XA", "1"), pair("XB", "2"), pair("XC", "3")];
    let shuffled = vec![pair("XC", "3"), pair("XA", "1"), pair("XB", "2")];
    assert_eq!(
        key_env_digest(&patterns, forward),
        key_env_digest(&patterns, shuffled)
    );
}

#[test]
fn key_env_digest_preserves_order_when_a_name_repeats() {
    let patterns = vec!["X*".to_string()];
    // A duplicated name is only reachable through a hand-built `envp`, but
    // there `getenv` returns the FIRST occurrence — so the order is
    // semantically observable and sorting it away would be a wrong-hit.
    let first_wins = vec![pair("XA", "1"), pair("XA", "2")];
    let second_wins = vec![pair("XA", "2"), pair("XA", "1")];
    assert_ne!(
        key_env_digest(&patterns, first_wins),
        key_env_digest(&patterns, second_wins)
    );
}

#[test]
fn key_env_digest_separates_names_from_values() {
    let patterns = vec!["X*".to_string()];
    // Swapping which name holds which value is a different environment.
    // Folding the pairs (rather than a bag of values) is what pins that.
    assert_ne!(
        key_env_digest(&patterns, vec![pair("XA", "1"), pair("XB", "2")]),
        key_env_digest(&patterns, vec![pair("XA", "2"), pair("XB", "1")])
    );
}

#[test]
fn env_name_key_bytes_distinguishes_names() {
    use std::ffi::OsStr;
    let a = env_name_key_bytes(OsStr::new("KACHE_TEST_NAME_A"));
    let b = env_name_key_bytes(OsStr::new("KACHE_TEST_NAME_B"));
    // A name that folded to a constant would merge every declared variable
    // into one key component.
    assert!(!a.is_empty());
    assert_ne!(a, b);
}

#[test]
fn env_name_key_bytes_case_policy_follows_the_platform() {
    use std::ffi::OsStr;
    let upper = env_name_key_bytes(OsStr::new("KACHE_TEST_CASE"));
    let mixed = env_name_key_bytes(OsStr::new("Kache_Test_Case"));
    if cfg!(windows) {
        // One variable on Windows: folding the OS's reported casing would
        // split the cache between machines describing the same environment.
        assert_eq!(upper, mixed);
    } else {
        // Two genuinely different variables on Unix.
        assert_ne!(upper, mixed);
    }
}

#[test]
fn env_os_key_bytes_distinguishes_values() {
    use std::ffi::OsStr;
    assert_ne!(
        env_os_key_bytes(OsStr::new("expansion")),
        env_os_key_bytes(OsStr::new("normal"))
    );
    assert!(env_os_key_bytes(OsStr::new("")).is_empty());
}

/// Every rustup mechanism that can redirect an unchanged shim binary
/// must move the tool-version memo key: `RUSTUP_TOOLCHAIN`, the
/// nearest `rust-toolchain{,.toml}` up from the cwd, and the
/// `settings.toml` behind `rustup default`.
#[test]
fn toolchain_selector_fingerprint_tracks_every_selection_source() {
    use std::ffi::OsStr;
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("workspace").join("member");
    std::fs::create_dir_all(&project).unwrap();

    let base = toolchain_selector_fingerprint(None, Some(&project), None);
    assert_eq!(base, "", "no selection state folds to a stable empty");

    let pinned = toolchain_selector_fingerprint(Some(OsStr::new("1.93.0")), Some(&project), None);
    assert_ne!(pinned, base);
    assert_ne!(
        toolchain_selector_fingerprint(Some(OsStr::new("nightly")), Some(&project), None),
        pinned,
        "different overrides must fingerprint differently"
    );

    // The nearest directory with a toolchain file ends the ancestor
    // walk, and BOTH spellings fold so rustup's precedence between
    // them never matters: editing either one moves the fingerprint.
    std::fs::write(dir.path().join("workspace").join("rust-toolchain"), "1.88").unwrap();
    std::fs::write(
        dir.path().join("workspace").join("rust-toolchain.toml"),
        "[toolchain]\nchannel = \"1.90\"\n",
    )
    .unwrap();
    let with_files = toolchain_selector_fingerprint(None, Some(&project), None);
    assert_eq!(with_files.matches(";file:").count(), 2, "{with_files}");
    std::fs::write(dir.path().join("workspace").join("rust-toolchain"), "1.89").unwrap();
    let with_edited = toolchain_selector_fingerprint(None, Some(&project), None);
    assert_ne!(
        with_edited, with_files,
        "editing the bare file must move the fingerprint even though \
             the .toml sibling is untouched"
    );

    let settings = dir.path().join("settings.toml");
    std::fs::write(&settings, "default_toolchain = \"stable\"").unwrap();
    let with_default = toolchain_selector_fingerprint(None, Some(&project), Some(&settings));
    assert!(with_default.contains("default:"), "{with_default}");
    assert_ne!(with_default, base);
    std::fs::write(&settings, "default_toolchain = \"beta\"").unwrap();
    assert_ne!(
        toolchain_selector_fingerprint(None, Some(&project), Some(&settings)),
        with_default,
        "a rustup default switch must move the fingerprint"
    );
}

/// Both halves have to hold: a build that asked for predictions but has no
/// index DB (the daemon's store-free hasher) cannot read one.
#[test]
fn predictions_need_both_the_request_and_a_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    assert!(
        FileHasher::persistent(&db)
            .with_input_predictions(true)
            .uses_input_predictions()
    );
    assert!(
        !FileHasher::persistent(&db).uses_input_predictions(),
        "a hasher nobody asked must not read records"
    );
    assert!(
        !FileHasher::new()
            .with_input_predictions(true)
            .uses_input_predictions(),
        "asking is not enough without a table to read"
    );
    assert!(!FileHasher::new().uses_input_predictions());
}

/// Each refusal reaches a human only through the key trace, so the names
/// have to be distinct and stable enough to grep a build log for.
#[test]
fn every_rejection_names_itself_distinctly() {
    let all = [
        Rejection::Disabled,
        Rejection::NotEligible,
        Rejection::NoRecord,
        Rejection::Missing,
        Rejection::NotRegular,
        Rejection::EnvChanged,
        Rejection::Sibling,
    ];
    let mut names: Vec<&str> = all.iter().map(|r| r.as_str()).collect();
    assert!(
        names.iter().all(|name| !name.is_empty()),
        "a nameless refusal tells a reader nothing: {names:?}"
    );
    let before = names.len();
    names.sort_unstable();
    names.dedup();
    assert_eq!(before, names.len(), "two refusals share a name: {names:?}");
    assert_eq!(Rejection::Disabled.as_str(), "disabled");
    assert_eq!(Rejection::Sibling.as_str(), "sibling");
}

/// The verification switch comes from the snapshot. With it on, a
/// validated prediction is checked against the pre-pass, and the pass's
/// answer is used instead.
#[test]
fn prediction_verification_reads_the_snapshot() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    // Cargo and nextest set kache's own package and OUT_DIR on the test
    // process; this is a bare rustc unit.
    let _manifest = crate::config::tests::set_env_for_test("CARGO_MANIFEST_DIR", None);
    let _out = crate::config::tests::set_env_for_test("OUT_DIR", None);
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, "pub fn f() {}\n").unwrap();
    let args = RustcArgs::parse(&[
        "rustc".to_string(),
        "--crate-name".to_string(),
        "x".to_string(),
        source.to_str().unwrap().to_string(),
        "--edition=2021".to_string(),
        "--emit=dep-info,metadata".to_string(),
    ])
    .unwrap();
    let db = dir.path().join("index.db");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TABLE entries (cache_key TEXT PRIMARY KEY, crate_name TEXT NOT NULL);",
        )
        .unwrap();
    let hasher = FileHasher::persistent(&db).with_input_predictions(true);
    let closure = DepInfo {
        source_files: vec![source.clone()],
        env_deps: Vec::new(),
    };
    let identity = rustc_prediction_identity(&args).unwrap();
    hasher.record_input_prediction(&identity, Some("x"), &closure, None);
    let resolve = |env: &KeyEnv| {
        let mut out = KeyOutputs::default();
        let inputs = resolve_key_inputs(&args, &hasher, "x", env, &mut out).unwrap();
        (inputs, out.used_prediction)
    };

    assert_eq!(resolve(&KeyEnv::default()), (Some(closure), true));
    let (verified, predicted) = resolve(&env_with("KACHE_VERIFY_INPUT_PREDICTIONS", "always"));
    assert!(!predicted, "the pre-pass answered, not the record");
    assert!(verified.is_some());
}

/// With no record and deferral allowed, the key stops instead of running
/// the pre-pass; the closure the wrapper hands back afterwards is used as
/// is.
#[test]
fn discovery_defers_to_the_compile_and_takes_the_emitted_closure() {
    let _lock = key_test_lock();
    // Exercise a unit without generated inputs. Cargo and nextest set
    // kache's own OUT_DIR on the test process, so clear it for this unit.
    let out_dir = std::env::var_os("OUT_DIR");
    // SAFETY: the key-test lock serialises environment edits.
    unsafe { std::env::remove_var("OUT_DIR") };
    struct RestoreOutDir(Option<std::ffi::OsString>);
    impl Drop for RestoreOutDir {
        fn drop(&mut self) {
            if let Some(value) = self.0.take() {
                // SAFETY: still under the key-test lock, dropped first.
                unsafe { std::env::set_var("OUT_DIR", value) };
            }
        }
    }
    let _restore = RestoreOutDir(out_dir);
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    let out_dir = dir.path().join("target/debug/deps");
    let args = RustcArgs::parse(
        &[
            "rustc",
            "--crate-name",
            "x",
            "src/lib.rs",
            "--edition",
            "2021",
            "--emit=dep-info,metadata",
            "--out-dir",
            &out_dir.display().to_string(),
        ]
        .iter()
        .map(|a| (*a).to_string())
        .collect::<Vec<_>>(),
    )
    .unwrap();
    assert!(
        rustc_shared_prediction_identity(&args).is_some(),
        "a target directory gives the unit a shared record identity"
    );
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TABLE entries (cache_key TEXT PRIMARY KEY, crate_name TEXT NOT NULL);",
        )
        .unwrap();
    let on = FileHasher::persistent(&db)
        .with_input_predictions(true)
        .with_prediction_flights(Some(dir.path().join("cache")));

    set_defer_discovery(true);
    let deferred = resolve_key_inputs(
        &args,
        &on,
        "x",
        &KeyEnv::default(),
        &mut KeyOutputs::default(),
    );
    set_defer_discovery(false);
    let error = deferred.expect_err("no record and deferral allowed: no pre-pass");
    assert!(
        error.downcast_ref::<DeferredDiscovery>().is_some(),
        "{error:#}"
    );
    // A broken handoff must fail instead of waiting on our own flight.
    drop(on.take_discovery_flight());

    let emitted = dir.path().join("lib.d");
    std::fs::write(
        &emitted,
        "/w/target/debug/deps/lib.rmeta: /w/src/lib.rs /w/src/inner.rs\n\n\
             /w/src/lib.rs:\n/w/src/inner.rs:\n# env-dep:CARGO_PKG_NAME=lib\n",
    )
    .unwrap();
    let closure = dep_info_from_emitted(&emitted, Path::new("/w/src/lib.rs")).unwrap();
    assert_eq!(
        closure.source_files,
        vec![
            PathBuf::from("/w/src/inner.rs"),
            PathBuf::from("/w/src/lib.rs")
        ]
    );
    assert_eq!(
        closure.env_deps,
        vec![("CARGO_PKG_NAME".to_string(), Some("lib".to_string()))]
    );
    provide_dep_info(closure.clone(), None);
    let used = resolve_key_inputs(
        &args,
        &on,
        "x",
        &KeyEnv::default(),
        &mut KeyOutputs::default(),
    )
    .unwrap();
    assert_eq!(used, Some(closure));
}

/// The discovery flight names the unit whether or not predictions are on,
/// and stays off for a unit predictions cannot describe.
#[test]
fn discovery_flight_identity_names_the_unit_with_or_without_predictions() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    let env = client_invocation(
        dir.path(),
        &[
            ("CARGO_MANIFEST_DIR", Some(std::ffi::OsStr::new("/w/a"))),
            ("OUT_DIR", None),
        ],
    );
    let parse = |args: &[&str]| {
        RustcArgs::parse_for(
            &args.iter().map(|a| (*a).to_string()).collect::<Vec<_>>(),
            &env,
        )
        .unwrap()
    };
    let out_dir = dir.path().join("target/debug/deps").display().to_string();
    let a = parse(&[
        "rustc",
        "--crate-name",
        "a",
        "src/a.rs",
        "--out-dir",
        &out_dir,
    ]);
    let b = parse(&[
        "rustc",
        "--crate-name",
        "b",
        "src/b.rs",
        "--out-dir",
        &out_dir,
    ]);
    let with_macro = parse(&[
        "rustc",
        "--crate-name",
        "a",
        "src/a.rs",
        "--out-dir",
        &out_dir,
        "--extern",
        "my_macro=/t/debug/deps/libmy_macro-3.so",
    ]);

    let off = FileHasher::persistent(&db).with_invocation_env(&env);
    let a_off = discovery_flight_identity(&a, &off).expect("predictions off still names the unit");
    assert_eq!(
        a_off,
        rustc_shared_prediction_identity(&a).unwrap(),
        "the flight is the unit's shared identity"
    );
    assert_ne!(a_off, discovery_flight_identity(&b, &off).unwrap());
    assert!(rustc_shared_prediction_identity(&with_macro).is_none());
    assert_eq!(
        discovery_flight_identity(&with_macro, &off),
        rustc_prediction_identity(&with_macro),
        "a proc-macro dependent still gets a name: the flight is only a lock"
    );

    let on = FileHasher::persistent(&db)
        .with_invocation_env(&env)
        .with_input_predictions(true);
    assert_eq!(
        discovery_flight_identity(&a, &on),
        prediction_discovery_identity(&a, &on),
        "with predictions on the flight is the record identity"
    );
    assert!(prediction_discovery_identity(&with_macro, &on).is_none());
    assert_eq!(
        discovery_flight_identity(&with_macro, &on),
        rustc_prediction_identity(&with_macro),
        "no record identity, so the unit's name serves as the flight"
    );

    // In a registry package the same unit shares its record under the
    // tree guard, so it flies under the shared identity.
    let registry_env = client_invocation(
        dir.path(),
        &[
            (
                "CARGO_MANIFEST_DIR",
                Some(std::ffi::OsStr::new("/h/registry/src/index-1/a-1.0.0")),
            ),
            ("OUT_DIR", None),
        ],
    );
    let with_macro = reparse_for_client(&with_macro, &registry_env);
    let shared = rustc_shared_prediction_identity(&with_macro)
        .expect("a registry proc-macro dependent has a shared identity");
    assert_eq!(
        discovery_flight_identity(&with_macro, &off),
        Some(shared.clone())
    );
    assert_eq!(discovery_flight_identity(&with_macro, &on), Some(shared));
}

/// A crate the store has never held is a certain miss under any key, so
/// discovery defers even where no record can vouch for it: an OUT_DIR
/// unit, and a build with predictions off.
#[test]
fn a_crate_the_store_never_held_defers_discovery() {
    let _lock = key_test_lock();
    let out_dir = std::env::var_os("OUT_DIR");
    // SAFETY: the key-test lock serialises environment edits.
    unsafe { std::env::set_var("OUT_DIR", "/t/debug/build/x-1/out") };
    struct RestoreOutDir(Option<std::ffi::OsString>);
    impl Drop for RestoreOutDir {
        fn drop(&mut self) {
            // SAFETY: still under the key-test lock, dropped first.
            match self.0.take() {
                Some(value) => unsafe { std::env::set_var("OUT_DIR", value) },
                None => unsafe { std::env::remove_var("OUT_DIR") },
            }
        }
    }
    let _restore = RestoreOutDir(out_dir);
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TABLE entries (cache_key TEXT PRIMARY KEY, crate_name TEXT NOT NULL);",
        )
        .unwrap();
    let args = RustcArgs::parse(
        &[
            "rustc",
            "--crate-name",
            "x",
            "src/lib.rs",
            "--edition",
            "2021",
            "--emit=dep-info,metadata",
            "--out-dir",
            &dir.path().join("target/debug/deps").display().to_string(),
        ]
        .iter()
        .map(|a| (*a).to_string())
        .collect::<Vec<_>>(),
    )
    .unwrap();
    let deferred = |hasher: &FileHasher<'_>| {
        set_defer_discovery(true);
        let outcome = resolve_key_inputs(
            &args,
            hasher,
            "x",
            &KeyEnv::default(),
            &mut KeyOutputs::default(),
        );
        set_defer_discovery(false);
        outcome.is_err_and(|error| error.downcast_ref::<DeferredDiscovery>().is_some())
    };
    let flights = Some(dir.path().join("cache"));
    for predictions in [false, true] {
        let hasher = FileHasher::persistent(&db)
            .with_input_predictions(predictions)
            .with_prediction_flights(flights.clone());
        assert!(deferred(&hasher), "predictions={predictions}");
    }
    {
        // Scoped: the hasher holds the unit's discovery flight until it
        // is dropped, and the hashers below need to take it.
        let hasher = FileHasher::persistent(&db).with_prediction_flights(flights.clone());
        let not_allowed = resolve_key_inputs(
            &args,
            &hasher,
            "x",
            &KeyEnv::default(),
            &mut KeyOutputs::default(),
        );
        assert!(
            !not_allowed.is_err_and(|error| error.downcast_ref::<DeferredDiscovery>().is_some()),
            "the wrapper did not allow deferral"
        );
    }
    assert!(
        !deferred(&FileHasher::persistent(&db)),
        "without a flight nobody owns the unit, so nobody compiles first"
    );

    rusqlite::Connection::open(&db)
        .unwrap()
        .execute(
            "INSERT INTO entries (cache_key, crate_name) VALUES ('k', 'x')",
            [],
        )
        .unwrap();
    for predictions in [false, true] {
        let hasher = FileHasher::persistent(&db)
            .with_input_predictions(predictions)
            .with_prediction_flights(flights.clone());
        assert!(
            !deferred(&hasher),
            "an entry for the crate may match: predictions={predictions}"
        );
    }

    // Compiling while keying defers that case too, but not as a certain
    // miss: the wrapper still stops the compile if the emitted closure hits.
    let while_keying = |hasher: &FileHasher<'_>, defer: bool| {
        set_defer_discovery(defer);
        set_compile_while_keying(true);
        let outcome = resolve_key_inputs(
            &args,
            hasher,
            "x",
            &KeyEnv::default(),
            &mut KeyOutputs::default(),
        );
        set_compile_while_keying(false);
        set_defer_discovery(false);
        outcome.err().and_then(|error| {
            error
                .downcast_ref::<DeferredDiscovery>()
                .map(|d| d.miss_certain)
        })
    };
    {
        let hasher = FileHasher::persistent(&db).with_prediction_flights(flights.clone());
        assert_eq!(while_keying(&hasher, true), Some(false));
    }
    {
        let hasher = FileHasher::persistent(&db).with_prediction_flights(flights.clone());
        assert_eq!(
            while_keying(&hasher, false),
            None,
            "only with deferral allowed"
        );
    }
    assert_eq!(
        while_keying(&FileHasher::persistent(&db), true),
        None,
        "without a flight nobody owns the unit"
    );
}

/// Every build script is `build_script_build`; Cargo's `-C metadata` hash
/// is what tells them apart, and the presence probe must read it.
#[test]
fn a_unit_the_store_never_held_defers_even_when_its_name_is_taken() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TABLE entries (cache_key TEXT PRIMARY KEY, crate_name TEXT NOT NULL,
                                       unit_id TEXT NOT NULL DEFAULT '');
                 INSERT INTO entries VALUES ('k', 'build_script_build', 'unit-a');",
        )
        .unwrap();
    let parse = |unit: &str| {
        RustcArgs::parse(
            &[
                "rustc",
                "--crate-name",
                "build_script_build",
                "build.rs",
                "--edition",
                "2021",
                "--emit=dep-info,link",
                "-C",
                &format!("metadata={unit}"),
                "--out-dir",
                &dir.path().join("target/debug/build").display().to_string(),
            ]
            .iter()
            .map(|a| (*a).to_string())
            .collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let deferred = |args: &RustcArgs| {
        let hasher =
            FileHasher::persistent(&db).with_prediction_flights(Some(dir.path().join("cache")));
        set_defer_discovery(true);
        let outcome = resolve_key_inputs(
            args,
            &hasher,
            "build_script_build",
            &KeyEnv::default(),
            &mut KeyOutputs::default(),
        );
        set_defer_discovery(false);
        outcome.is_err_and(|error| error.downcast_ref::<DeferredDiscovery>().is_some())
    };
    assert!(
        deferred(&parse("unit-b")),
        "another unit of the same name is absent"
    );
    assert!(!deferred(&parse("unit-a")), "this unit was stored");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch("INSERT INTO entries VALUES ('k2', 'build_script_build', '');")
        .unwrap();
    assert!(
        !deferred(&parse("unit-b")),
        "a row that never learned its unit stands for every unit of the name"
    );
}

/// The two gates in front of a record lookup, each refusing for its own
/// reason so the trace can say which.
#[test]
fn a_record_is_only_consulted_for_an_eligible_invocation() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    let env = client_invocation(
        dir.path(),
        &[("CARGO_MANIFEST_DIR", None), ("OUT_DIR", None)],
    );
    let parse = |args: &[&str]| {
        RustcArgs::parse_for(
            &args.iter().map(|a| (*a).to_string()).collect::<Vec<_>>(),
            &env,
        )
        .unwrap()
    };
    let plain = parse(&["rustc", "src/lib.rs", "--edition", "2021"]);
    let with_macro = parse(&[
        "rustc",
        "src/lib.rs",
        "--edition",
        "2021",
        "--extern",
        "my_macro=/t/debug/deps/libmy_macro-3.so",
    ]);

    let off = FileHasher::persistent(&db).with_invocation_env(&env);
    assert_eq!(
        predicted_key_inputs(&plain, &off, &mut None),
        Err(Rejection::Disabled),
        "predictions off must not touch the table"
    );

    let on = FileHasher::persistent(&db)
        .with_invocation_env(&env)
        .with_input_predictions(true);
    assert_eq!(
        predicted_key_inputs(&with_macro, &on, &mut None),
        Err(Rejection::NotEligible),
        "a proc-macro dependency with no package to digest is refused before any lookup"
    );
    if get_rustc_version(Path::new("rustc")).is_ok() {
        let mut tree = Some(TreeGuard {
            digest: "earlier".to_string(),
            walks: Vec::new(),
        });
        assert_eq!(
            predicted_key_inputs(&plain, &on, &mut tree),
            Err(Rejection::NoRecord),
            "an eligible invocation with nothing recorded falls back"
        );
        assert!(tree.is_none(), "only a guard this lookup took comes back");
    }
    let elsewhere = dir.path().join("elsewhere");
    let path_env = client_invocation(
        dir.path(),
        &[
            ("CARGO_MANIFEST_DIR", Some(elsewhere.as_os_str())),
            ("OUT_DIR", None),
        ],
    );
    let plain = reparse_for_client(&plain, &path_env);
    let on = FileHasher::persistent(&db)
        .with_invocation_env(&path_env)
        .with_input_predictions(true);
    assert_eq!(
        predicted_key_inputs(&plain, &on, &mut None),
        Err(Rejection::NotEligible),
        "a path package with no workspace to digest is refused before any lookup"
    );
}

/// Cargo hands rustc each proc-macro dependency as a dynamic library. That
/// finds a unit's own macros, not one an rlib re-exports, so it decides only
/// whether a registry unit needs the tree guard ([`needs_tree_guard`]).
#[test]
fn a_dynamic_library_extern_is_how_cargo_hands_over_a_proc_macro() {
    let dep = |path: &str| crate::args::ExternDep {
        name: "dep".to_string(),
        path: Some(PathBuf::from(path)),
    };
    let plain = vec![
        dep("/t/debug/deps/libserde-1.rlib"),
        dep("/t/debug/deps/libcore-2.rmeta"),
    ];
    assert!(!has_dylib_extern(&plain), "rlib and rmeta dependencies");
    assert!(!has_dylib_extern(&[]), "no dependencies");

    for macro_lib in [
        "/t/debug/deps/libmy_macro-3.so",
        "/t/debug/deps/libmy_macro-3.dylib",
        "/t/debug/deps/my_macro-3.dll",
    ] {
        let mut with_macro = plain.clone();
        with_macro.push(dep(macro_lib));
        assert!(has_dylib_extern(&with_macro), "{macro_lib}");
    }

    // A dependency cargo passed without a path tells us nothing either way
    // and must not be read as a proc macro.
    assert!(!has_dylib_extern(&[crate::args::ExternDep {
        name: "std".to_string(),
        path: None,
    }]));
}

/// A macro an rlib re-exports (`sqlx::migrate!`, `include_dir!`) reaches
/// rustc through the rlib alone, so every workspace or path unit takes the
/// guard. A registry package is the same files wherever it is built.
#[test]
fn every_workspace_or_path_unit_takes_the_tree_guard() {
    let dep = |path: &str| crate::args::ExternDep {
        name: "dep".to_string(),
        path: Some(PathBuf::from(path)),
    };
    let rlib = [dep("/t/debug/deps/libfacade-1.rlib")];
    let proc_macro = [dep("/t/debug/deps/libscan-2.so")];
    let member = Path::new("/w/kt");
    let registry = Path::new("/h/registry/src/index-1/kt-1.0.0");
    for (externs, manifest_dir, guarded, why) in [
        (&rlib[..], Some(member), true, "a member that links an rlib"),
        (&[][..], Some(member), true, "a member with no dependency"),
        (
            &proc_macro[..],
            Some(member),
            true,
            "a member with a proc macro",
        ),
        (
            &rlib[..],
            Some(registry),
            false,
            "a registry unit that links an rlib",
        ),
        (
            &proc_macro[..],
            Some(registry),
            true,
            "a registry unit with a proc macro",
        ),
        (
            &rlib[..],
            None,
            false,
            "no package: the dynamic-library rule",
        ),
        (&proc_macro[..], None, true, "no package, with a proc macro"),
    ] {
        assert_eq!(needs_tree_guard(externs, manifest_dir), guarded, "{why}");
    }
}

/// `src/foo.rs` and `src/foo/mod.rs` both answer `mod foo;`, and rustc
/// refuses to choose. Only the two spellings of a module have a sibling;
/// a crate root is named by argv, so it has none.
#[test]
fn mod_sibling_is_the_other_spelling_of_the_same_module() {
    assert_eq!(
        mod_sibling_candidate(Path::new("src/foo.rs")),
        Some(PathBuf::from("src/foo/mod.rs"))
    );
    assert_eq!(
        mod_sibling_candidate(Path::new("src/foo/mod.rs")),
        Some(PathBuf::from("src/foo.rs"))
    );
    for root in ["src/lib.rs", "src/main.rs"] {
        assert_eq!(
            mod_sibling_candidate(Path::new(root)),
            None,
            "{root} is named by argv, not by a mod item"
        );
    }
    assert_eq!(
        mod_sibling_candidate(Path::new("assets/data.json")),
        None,
        "an included asset is not a module"
    );
}

/// The verification knob is the measurement of the soundness argument on
/// real code, so its parsing has to be exact about what turns it on.
#[test]
fn verify_predictions_parses_its_three_modes() {
    for on in ["always", "ALWAYS", "1", "true", "True"] {
        assert_eq!(
            parse_verify_predictions(Some(on)),
            VerifyPredictions::Always,
            "{on} must verify every prediction"
        );
    }
    for sampled in ["sampled", "SAMPLED"] {
        assert_eq!(
            parse_verify_predictions(Some(sampled)),
            VerifyPredictions::Sampled
        );
    }
    for off in [Some("off"), Some("0"), Some("false"), Some(""), None] {
        assert_eq!(
            parse_verify_predictions(off),
            VerifyPredictions::Off,
            "{off:?} must not cost a pre-pass"
        );
    }

    assert!(!should_verify_this_prediction(
        VerifyPredictions::Off,
        "unit"
    ));
    assert!(should_verify_this_prediction(
        VerifyPredictions::Always,
        "unit"
    ));

    // Sampling is decided by the identity, because the wrapper is a fresh
    // process per compile. A rolling counter would start at zero every
    // time and select every unit, which is how `sampled` silently became
    // `always` and made a nightly measure the cost of both paths.
    let identities: Vec<String> = (0..VERIFY_PREDICTION_RATE * 20)
        .map(|i| format!("identity-{i}"))
        .collect();
    let chosen = identities
        .iter()
        .filter(|id| should_verify_this_prediction(VerifyPredictions::Sampled, id))
        .count();
    assert!(
        (5..=40).contains(&chosen),
        "about 1 in {VERIFY_PREDICTION_RATE} of {} should be checked, got {chosen}",
        identities.len()
    );
    assert!(
        identities
            .iter()
            .any(|id| !should_verify_this_prediction(VerifyPredictions::Sampled, id)),
        "sampling that selects everything is not sampling"
    );

    // Stable: the same unit is checked on every build, so a disagreement
    // is reproducible instead of a one-off nobody can chase.
    let first = identities
        .iter()
        .find(|id| should_verify_this_prediction(VerifyPredictions::Sampled, id))
        .expect("some identity must be selected");
    for _ in 0..5 {
        assert!(should_verify_this_prediction(
            VerifyPredictions::Sampled,
            first
        ));
    }
}

/// Where a unit's package lives, which decides how Cargo runs rustc.
#[derive(Clone, Copy)]
enum SamplePlace {
    /// A workspace member: run from the workspace root, relative source.
    Member,
    /// A path dependency outside the workspace root: run from its package
    /// root, absolute source.
    OutsideWorkspace,
    /// A registry package under the Cargo home, run the same way.
    Registry,
}

/// One Cargo unit, placed in a checkout by [`SampleUnit::in_checkout`].
struct SampleUnit {
    package: String,
    version: &'static str,
    place: SamplePlace,
    crate_name: &'static str,
    source: &'static str,
    crate_type: &'static str,
    target: Option<&'static str>,
}

/// What the wrapper sees for one unit: argv, the working directory as
/// `getcwd` reports it, and the environment Cargo sets.
struct SampleCall {
    args: RustcArgs,
    cwd: PathBuf,
    env: HashMap<&'static str, std::ffi::OsString>,
}

impl SampleCall {
    fn identity(&self) -> String {
        prediction_sample_identity(&self.args, Some(&self.cwd), |var| {
            self.env.get(var).cloned()
        })
    }

    fn verified(&self) -> bool {
        verifies_prediction(
            VerifyPredictions::Sampled,
            &self.args,
            Some(&self.cwd),
            |var| self.env.get(var).cloned(),
        )
    }
}

/// `path` as macOS `getcwd` spells it: `/tmp` is a symlink there.
fn physical(path: &str) -> String {
    match path.strip_prefix("/tmp/") {
        Some(rest) => format!("/private/tmp/{rest}"),
        None => path.to_string(),
    }
}

impl SampleUnit {
    /// This unit in the checkout at `root`, whose workspace is `rust/`,
    /// with its registry under `cargo_home`.
    ///
    /// Cargo hashes a registry package id the same way everywhere, but a
    /// path dependency outside the workspace root by its absolute path,
    /// and every member depending on one inherits that in its
    /// `-C metadata`. The metadata here does the same. A target spec is
    /// passed as an absolute path, as Cargo does.
    fn in_checkout(&self, root: &str, cargo_home: &str) -> SampleCall {
        let workspace = format!("{root}/rust");
        let package_dir = match self.place {
            SamplePlace::Member => format!("{workspace}/{}", self.package),
            SamplePlace::OutsideWorkspace => format!("{root}/{}", self.package),
            SamplePlace::Registry => format!(
                "{cargo_home}/registry/src/index.crates.io-0000/{}-{}",
                self.package, self.version
            ),
        };
        let (cwd, source, hashed) = match self.place {
            SamplePlace::Member => (
                workspace.clone(),
                format!("{}/{}", self.package, self.source),
                package_dir.clone(),
            ),
            SamplePlace::OutsideWorkspace => (
                package_dir.clone(),
                format!("{package_dir}/{}", self.source),
                package_dir.clone(),
            ),
            SamplePlace::Registry => (
                package_dir.clone(),
                format!("{package_dir}/{}", self.source),
                format!("{}-{}", self.package, self.version),
            ),
        };
        let metadata = blake3::hash(hashed.as_bytes()).to_hex()[..16].to_string();
        let deps = format!("{workspace}/target/debug/deps");
        let mut argv = vec![
            "rustc".to_string(),
            "--crate-name".to_string(),
            self.crate_name.to_string(),
            "--edition=2021".to_string(),
            source,
            "--error-format=json".to_string(),
            "--crate-type".to_string(),
            self.crate_type.to_string(),
            "--emit=dep-info,metadata,link".to_string(),
            "--cfg".to_string(),
            "feature=\"default\"".to_string(),
            "-C".to_string(),
            format!("metadata={metadata}"),
            "-C".to_string(),
            format!("extra-filename=-{metadata}"),
            "--out-dir".to_string(),
            deps.clone(),
            "-L".to_string(),
            format!("dependency={deps}"),
            "--extern".to_string(),
            format!("dep={deps}/libdep-0123456789abcdef.rmeta"),
        ];
        if let Some(target) = self.target {
            argv.push("--target".to_string());
            argv.push(if target.ends_with(".json") {
                format!("{workspace}/{target}")
            } else {
                target.to_string()
            });
        }
        let env = HashMap::from([
            ("CARGO_MANIFEST_DIR", package_dir.into()),
            ("CARGO_PKG_NAME", self.package.clone().into()),
            ("CARGO_PKG_VERSION", self.version.into()),
        ]);
        SampleCall {
            args: RustcArgs::parse(&argv).unwrap(),
            cwd: PathBuf::from(physical(&cwd)),
            env,
        }
    }
}

/// The units `sampled` picks in one checkout.
fn sampled_units(units: &[SampleUnit], root: &str, cargo_home: &str) -> Vec<usize> {
    units
        .iter()
        .enumerate()
        .filter(|(_, unit)| unit.in_checkout(root, cargo_home).verified())
        .map(|(i, _)| i)
        .collect()
}

/// Two checkouts of one project, as a perf gate builds base and head. The
/// base Cargo home sits behind a symlink, as anything under `/tmp` does on
/// macOS.
const SAMPLE_BASE: (&str, &str) = ("/scratch/base/hk", "/tmp/cargo");
const SAMPLE_HEAD: (&str, &str) = ("/scratch/head/hk", "/home/ci/.cargo");

/// A perf gate builds base and head in separate checkouts. Sampling by
/// the prediction identity checked different units in each, because that
/// identity folds the working directory and absolute paths: hk counted 7
/// checks against 2, and eza showed a significant speedup that was only 3
/// checks against none. Both checkouts must check the same units.
#[test]
fn prediction_sample_is_the_same_in_every_checkout() {
    let units: Vec<SampleUnit> = (0..VERIFY_PREDICTION_RATE * 8)
        .map(|i| SampleUnit {
            package: format!("pkg{i}"),
            version: "1.0.0",
            place: [
                SamplePlace::Member,
                SamplePlace::OutsideWorkspace,
                SamplePlace::Registry,
            ][i % 3],
            crate_name: ["alpha", "beta", "build_script_build", "delta"][i % 4],
            source: ["src/lib.rs", "src/main.rs", "build.rs", "src/lib.rs"][i % 4],
            crate_type: ["lib", "bin", "bin", "lib"][i % 4],
            target: [
                None,
                Some("aarch64-apple-darwin"),
                Some("specs/os.json"),
                None,
                None,
            ][i % 5],
        })
        .collect();
    for (i, unit) in units.iter().enumerate() {
        assert_eq!(
            unit.in_checkout(SAMPLE_BASE.0, SAMPLE_BASE.1).identity(),
            unit.in_checkout(SAMPLE_HEAD.0, SAMPLE_HEAD.1).identity(),
            "unit {i} must be sampled the same way in both checkouts"
        );
    }
    let in_base = sampled_units(&units, SAMPLE_BASE.0, SAMPLE_BASE.1);
    assert!(!in_base.is_empty(), "some unit must be checked");
    assert_eq!(in_base, sampled_units(&units, SAMPLE_HEAD.0, SAMPLE_HEAD.1));
}

/// A path dependency outside the workspace root, such as `rust/`
/// depending on `../proto`, gets a `-C metadata` that names the checkout,
/// and so does every member that depends on it. The sample must not read
/// it.
#[test]
fn prediction_sample_ignores_metadata_that_names_the_checkout() {
    for place in [SamplePlace::OutsideWorkspace, SamplePlace::Member] {
        let unit = SampleUnit {
            package: "proto".to_string(),
            version: "0.1.0",
            place,
            crate_name: "proto",
            source: "src/lib.rs",
            crate_type: "lib",
            target: None,
        };
        let base = unit.in_checkout(SAMPLE_BASE.0, SAMPLE_BASE.1);
        let head = unit.in_checkout(SAMPLE_HEAD.0, SAMPLE_HEAD.1);
        assert_ne!(
            base.args.get_codegen_opt("metadata"),
            head.args.get_codegen_opt("metadata")
        );
        assert_eq!(base.identity(), head.identity());
    }
}

/// Cargo names a registry package's root and its source through the Cargo
/// home as given, but `getcwd` resolves symlinks. Stripping only the
/// working directory left the source absolute behind a symlinked Cargo
/// home, and every registry unit sampled differently.
#[test]
fn prediction_sample_strips_the_package_root_as_cargo_spells_it() {
    let unit = SampleUnit {
        package: "serde".to_string(),
        version: "1.0.0",
        place: SamplePlace::Registry,
        crate_name: "serde",
        source: "src/lib.rs",
        crate_type: "lib",
        target: None,
    };
    let base = unit.in_checkout(SAMPLE_BASE.0, SAMPLE_BASE.1);
    assert!(base.cwd.starts_with("/private/tmp"));
    assert!(base.args.source_file.as_ref().unwrap().starts_with("/tmp"));
    assert_eq!(
        base.identity(),
        unit.in_checkout(SAMPLE_HEAD.0, SAMPLE_HEAD.1).identity()
    );
}

/// The same in every checkout must not mean one decision for a whole
/// crate name: every registry build script is `build_script_build` from
/// `build.rs` in its package root, and only its package tells them apart.
#[test]
fn prediction_sample_spreads_across_units_that_share_a_name() {
    let build_scripts: Vec<SampleUnit> = (0..VERIFY_PREDICTION_RATE * 20)
        .map(|i| SampleUnit {
            package: format!("pkg{i}"),
            version: "1.0.0",
            place: SamplePlace::Registry,
            crate_name: "build_script_build",
            source: "build.rs",
            crate_type: "bin",
            target: None,
        })
        .collect();
    let chosen = sampled_units(&build_scripts, SAMPLE_BASE.0, SAMPLE_BASE.1);
    assert!(
        (5..=40).contains(&chosen.len()),
        "about 1 in {VERIFY_PREDICTION_RATE} of {} should be checked, got {}",
        build_scripts.len(),
        chosen.len()
    );
    assert_eq!(
        chosen,
        sampled_units(&build_scripts, SAMPLE_HEAD.0, SAMPLE_HEAD.1),
        "another checkout checks the same build scripts"
    );

    // Each part of the unit's name separates it from its neighbours.
    let sample = |argv: &str, package: [&str; 2]| {
        let argv: Vec<String> = argv.split(' ').map(str::to_string).collect();
        let env = |var: &str| match var {
            "CARGO_PKG_NAME" => Some(package[0].into()),
            "CARGO_PKG_VERSION" => Some(package[1].into()),
            _ => None,
        };
        prediction_sample_identity(
            &RustcArgs::parse(&argv).unwrap(),
            Some(Path::new("/w")),
            env,
        )
    };
    let unit = "rustc --crate-name a a.rs --crate-type lib";
    let package = ["a", "1.0.0"];
    let base = sample(unit, package);
    for (part, other) in [
        ("package name", sample(unit, ["b", "1.0.0"])),
        ("package version", sample(unit, ["a", "2.0.0"])),
        (
            "crate type",
            sample(&format!("{unit} --crate-type rlib"), package),
        ),
        ("test harness", sample(&format!("{unit} --test"), package)),
        (
            "target",
            sample(&format!("{unit} --target wasm32-wasip1"), package),
        ),
        (
            "cfg",
            sample(&format!("{unit} --cfg feature=\"std\""), package),
        ),
        (
            "crate name",
            sample("rustc --crate-name b a.rs --crate-type lib", package),
        ),
        (
            "source",
            sample("rustc --crate-name a b.rs --crate-type lib", package),
        ),
    ] {
        assert_ne!(other, base, "{part} must separate units");
    }
    assert_ne!(
        sample(&format!("{unit} --target /w/a.json"), package),
        sample(&format!("{unit} --target /w/b.json"), package),
        "target specs must separate units"
    );
}

/// Cargo passes a target spec as an absolute path; rustc names the target
/// by the file's stem.
#[test]
fn target_name_is_a_spec_file_stem() {
    assert_eq!(target_name("wasm32-wasip1"), "wasm32-wasip1");
    assert_eq!(target_name("/scratch/base/hk/specs/os.json"), "os");
    assert_eq!(target_name("os.json"), "os");
}

/// The source a unit is sampled by is the one every checkout spells the
/// same way.
#[test]
fn checkout_relative_drops_the_first_root_the_path_is_under() {
    let package = Path::new("/tmp/cargo/registry/src/index/serde-1.0.0");
    let resolved = Path::new("/private/tmp/cargo/registry/src/index/serde-1.0.0");
    let source = package.join("src/lib.rs");
    let relative = Path::new("src/lib.rs");
    assert_eq!(
        checkout_relative(&source, &[Some(package), Some(resolved)]),
        relative
    );
    assert_eq!(
        checkout_relative(&source, &[Some(resolved), Some(package)]),
        relative
    );
    assert_eq!(checkout_relative(&source, &[None, Some(resolved)]), source);
    assert_eq!(checkout_relative(&source, &[]), source);
    assert_eq!(checkout_relative(relative, &[Some(package)]), relative);
    assert_eq!(
        checkout_relative(Path::new("/elsewhere/src/lib.rs"), &[Some(package)]),
        Path::new("/elsewhere/src/lib.rs")
    );
}

/// Two closures naming the same files agree however they are ordered: the
/// key sorts both before folding, so order cannot change a key and must
/// not be reported as a disagreement.
#[test]
fn closures_agree_on_content_not_order() {
    let dep = |sources: &[&str], env: &[(&str, &str)]| DepInfo {
        source_files: sources.iter().map(PathBuf::from).collect(),
        env_deps: env
            .iter()
            .map(|(k, v)| ((*k).to_string(), Some((*v).to_string())))
            .collect(),
    };
    let a = dep(&["src/lib.rs", "src/helper.rs"], &[("OUT_DIR", "/t")]);
    let reordered = dep(&["src/helper.rs", "src/lib.rs"], &[("OUT_DIR", "/t")]);
    assert!(closures_agree(&a, &reordered));

    assert!(!closures_agree(
        &a,
        &dep(
            &["src/lib.rs", "src/helper.rs", "src/extra.rs"],
            &[("OUT_DIR", "/t")]
        )
    ));
    assert!(!closures_agree(
        &a,
        &dep(&["src/lib.rs"], &[("OUT_DIR", "/t")])
    ));
    assert!(!closures_agree(
        &a,
        &dep(&["src/lib.rs", "src/helper.rs"], &[])
    ));
    assert!(!closures_agree(
        &a,
        &dep(&["src/lib.rs", "src/helper.rs"], &[("OUT_DIR", "/other")])
    ));
}

/// The rules, one refusal at a time. Each is a claim that the recorded
/// closure no longer describes what rustc would read.
#[test]
fn a_prediction_is_validated_against_the_tree_as_it_is_now() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    let lib = src.join("lib.rs");
    let helper = src.join("helper.rs");
    std::fs::write(&lib, "mod helper;\n").unwrap();
    std::fs::write(&helper, "pub fn n() {}\n").unwrap();

    let record = InputPrediction {
        schema: PREDICTION_SCHEMA,
        sources: vec![lib.clone(), helper.clone()],
        env_deps: vec![("OUT_DIR".to_string(), Some("/t/build/out".to_string()))],
        tree: None,
    };
    let stat = |path: &Path| std::fs::metadata(path).ok();
    let exists = |path: &Path| path.exists();
    let env = |var: &str| (var == "OUT_DIR").then(|| std::ffi::OsString::from("/t/build/out"));

    let accepted = validate_prediction(&record, stat, exists, env)
        .expect("an unchanged tree must reuse the recorded closure");
    assert_eq!(accepted.source_files, record.sources);
    assert_eq!(accepted.env_deps, record.env_deps);

    // The value the key normalises to a sentinel still has to match raw:
    // a moved OUT_DIR is how an included generated file changes identity
    // without any recorded file changing.
    assert_eq!(
        validate_prediction(&record, stat, exists, |var| (var == "OUT_DIR")
            .then(|| std::ffi::OsString::from("/t/build/other"))),
        Err(Rejection::EnvChanged)
    );
    assert_eq!(
        validate_prediction(&record, stat, exists, |_| None),
        Err(Rejection::EnvChanged),
        "an unset variable is not the value that was recorded"
    );

    // A file that is gone: the pre-pass would fail too, and the build
    // passes through to rustc's own error.
    std::fs::remove_file(&helper).unwrap();
    assert_eq!(
        validate_prediction(&record, stat, exists, env),
        Err(Rejection::Missing)
    );

    // A path that is no longer a regular file.
    std::fs::create_dir(&helper).unwrap();
    assert_eq!(
        validate_prediction(&record, stat, exists, env),
        Err(Rejection::NotRegular)
    );
    std::fs::remove_dir(&helper).unwrap();
    std::fs::write(&helper, "pub fn n() {}\n").unwrap();

    // Both spellings of `mod helper;` present: rustc errors (E0761), so
    // replaying a recorded success would restore an artifact for a build
    // that should fail.
    std::fs::create_dir(src.join("helper")).unwrap();
    std::fs::write(src.join("helper/mod.rs"), "pub fn n() {}\n").unwrap();
    assert_eq!(
        validate_prediction(&record, stat, exists, env),
        Err(Rejection::Sibling)
    );
}

#[test]
fn a_present_empty_record_rejects_an_unset_variable() {
    let dir = tempfile::tempdir().unwrap();
    let lib = dir.path().join("lib.rs");
    std::fs::write(&lib, "pub fn f() {}\n").unwrap();
    let stat = |path: &Path| std::fs::metadata(path).ok();
    let exists = |path: &Path| path.exists();
    let empty = InputPrediction {
        schema: PREDICTION_SCHEMA,
        sources: vec![lib.clone()],
        env_deps: vec![("KACHE_PROBE_UNSET".to_string(), Some(String::new()))],
        tree: None,
    };
    assert_eq!(
        validate_prediction(&empty, stat, exists, |_| None),
        Err(Rejection::EnvChanged)
    );
    assert!(validate_prediction(&empty, stat, exists, |_| Some(std::ffi::OsString::new())).is_ok());
    let valued = InputPrediction {
        schema: PREDICTION_SCHEMA,
        sources: vec![lib],
        env_deps: vec![("KACHE_PROBE_UNSET".to_string(), Some("1".to_string()))],
        tree: None,
    };
    assert_eq!(
        validate_prediction(&valued, stat, exists, |_| None),
        Err(Rejection::EnvChanged)
    );
}

#[test]
fn predictions_reject_changes_in_environment_presence() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, "pub fn f() {}\n").unwrap();
    let states = [
        ("# env-dep:MODE\n", None),
        ("# env-dep:MODE=\n", Some("")),
        ("# env-dep:MODE=value\n", Some("value")),
    ];
    for (recorded, (_, current)) in states.iter().enumerate() {
        let dep_info = DepInfo {
            source_files: vec![source.clone()],
            env_deps: parse_env_dep_info(states[recorded].0),
        };
        let prediction = InputPrediction::from_dep_info(&dep_info, None);
        for (index, (_, value)) in states.iter().enumerate() {
            let result = validate_prediction(
                &prediction,
                |path| std::fs::metadata(path).ok(),
                |path| path.exists(),
                |_| value.map(std::ffi::OsString::from),
            );
            if recorded == index {
                assert_eq!(result, Ok(dep_info.clone()));
            } else {
                assert_eq!(
                    result,
                    Err(Rejection::EnvChanged),
                    "{current:?} -> {value:?} must invalidate the prediction"
                );
            }
        }
    }
}

#[cfg(unix)]
#[test]
fn predictions_reject_non_unicode_environment_values() {
    use std::os::unix::ffi::OsStringExt;

    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, "pub fn f() {}\n").unwrap();
    for recorded in [None, Some(""), Some("value")] {
        let prediction = InputPrediction {
            schema: PREDICTION_SCHEMA,
            sources: vec![source.clone()],
            env_deps: vec![("MODE".to_string(), recorded.map(str::to_string))],
            tree: None,
        };
        assert_eq!(
            validate_prediction(
                &prediction,
                |path| std::fs::metadata(path).ok(),
                |path| path.exists(),
                |_| Some(std::ffi::OsString::from_vec(vec![0xff])),
            ),
            Err(Rejection::EnvChanged),
            "a non-Unicode value must invalidate the recorded {recorded:?} state"
        );
    }
}

/// A prediction is only reusable by an invocation that would discover the
/// same files. Every part of the identity is one such "would discover the
/// same files" claim, so perturbing any of them has to produce a different
/// row rather than a wrong answer.
#[test]
fn prediction_identity_separates_every_part_it_folds() {
    let base_args: Vec<String> = ["--edition", "2021", "--crate-name", "demo"]
        .iter()
        .map(|a| (*a).to_string())
        .collect();
    let base_env = |extra: &[(&str, &str)]| -> Vec<(std::ffi::OsString, std::ffi::OsString)> {
        let mut env: Vec<(std::ffi::OsString, std::ffi::OsString)> = vec![(
            std::ffi::OsString::from("CARGO_CFG_TARGET_OS"),
            std::ffi::OsString::from("linux"),
        )];
        env.extend(
            extra
                .iter()
                .map(|(k, v)| (std::ffi::OsString::from(k), std::ffi::OsString::from(v))),
        );
        env
    };
    let base_parts = PredictionIdentityParts {
        rustc_version: "rustc 1.95.0",
        inner_rustc: None,
        current_dir: Some(Path::new("/w/one")),
        source_file: Path::new("src/lib.rs"),
        closure_args: &base_args,
        skip_path_remap: false,
    };
    let base = prediction_identity_in_env(&base_parts, base_env(&[]));

    assert_eq!(
        prediction_identity_in_env(&base_parts, base_env(&[])),
        base,
        "the same invocation twice is the same identity"
    );

    let other_args: Vec<String> = ["--edition", "2024", "--crate-name", "demo"]
        .iter()
        .map(|a| (*a).to_string())
        .collect();
    let perturbed: Vec<(&str, PredictionIdentityParts<'_>)> = vec![
        (
            "a different compiler build",
            PredictionIdentityParts {
                rustc_version: "rustc 1.96.0",
                ..base_parts
            },
        ),
        (
            "a wrapped inner compiler",
            PredictionIdentityParts {
                inner_rustc: Some(Path::new("/usr/bin/rustc")),
                ..base_parts
            },
        ),
        (
            "another working directory, which relative args resolve against",
            PredictionIdentityParts {
                current_dir: Some(Path::new("/w/two")),
                ..base_parts
            },
        ),
        (
            "another crate root",
            PredictionIdentityParts {
                source_file: Path::new("src/main.rs"),
                ..base_parts
            },
        ),
        (
            "an edition change, which changes what resolves",
            PredictionIdentityParts {
                closure_args: &other_args,
                ..base_parts
            },
        ),
        (
            "path remapping turned off",
            PredictionIdentityParts {
                skip_path_remap: true,
                ..base_parts
            },
        ),
    ];
    for (what, parts) in perturbed {
        assert_ne!(
            prediction_identity_in_env(&parts, base_env(&[])),
            base,
            "{what} must not reuse another invocation's record"
        );
    }

    // The environment the key already folds, one variable at a time.
    for var in PREDICTION_ENV {
        assert_ne!(
            prediction_identity_in_env(&base_parts, base_env(&[(var, "value")])),
            base,
            "{var} must separate identities"
        );
    }
    // Set-but-empty is not unset: `env!` can tell them apart.
    assert_ne!(
        prediction_identity_in_env(&base_parts, base_env(&[("RUSTFLAGS", "")])),
        base,
        "an empty RUSTFLAGS is not an absent one"
    );
    // A cfg change can add or remove whole modules.
    let mut other_cfg = base_env(&[]);
    other_cfg[0].1 = std::ffi::OsString::from("windows");
    assert_ne!(
        prediction_identity_in_env(&base_parts, other_cfg),
        base,
        "CARGO_CFG_* changes which modules compile"
    );
    // Unrelated environment must NOT separate identities: folding it
    // wholesale is what kept the cc preprocessor memo from ever hitting
    // (kunobi-ninja/kache#927).
    assert_eq!(
        prediction_identity_in_env(&base_parts, base_env(&[("PWD", "/somewhere/else")])),
        base,
        "variables that do not change what rustc reads must not be folded"
    );
}

/// An invocation with no crate root discovers no closure, so it has no
/// identity — and two invocations that read different files must not share
/// one.
///
/// The comparisons run against one environment snapshot rather than the
/// live process environment: other tests in this binary set and unset
/// variables concurrently, which would otherwise decide the result.
#[test]
fn rustc_prediction_identity_needs_a_crate_root_and_separates_units() {
    // The identity also reads cwd, which other tests change under this lock.
    let _lock = crate::test_support::process_state_test_lock();
    let parse = |args: &[&str]| {
        RustcArgs::parse(&args.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
    };
    assert_eq!(
        rustc_prediction_identity(&parse(&["rustc", "--version"])),
        None,
        "a query invocation compiles nothing and predicts nothing"
    );

    if get_rustc_version(Path::new("rustc")).is_err() {
        return; // no compiler on this host; nothing to identify against
    }
    let env: Vec<(std::ffi::OsString, std::ffi::OsString)> = vec![(
        std::ffi::OsString::from("CARGO_CFG_TARGET_OS"),
        std::ffi::OsString::from("linux"),
    )];
    let identity = |args: &[&str]| {
        rustc_prediction_identity_in_env(&parse(args), env.clone())
            .expect("a crate root gives an identity")
    };

    let lib = identity(&["rustc", "src/lib.rs", "--edition", "2021"]);
    assert!(!lib.is_empty());
    assert_ne!(
        lib,
        identity(&["rustc", "src/main.rs", "--edition", "2021"]),
        "different crate roots read different files"
    );
    assert_ne!(
        lib,
        identity(&["rustc", "src/lib.rs", "--edition", "2024"]),
        "a different edition resolves differently"
    );

    // Output naming is not identity: these two read the same files.
    assert_eq!(
        lib,
        identity(&[
            "rustc",
            "src/lib.rs",
            "--edition",
            "2021",
            "-C",
            "extra-filename=-abc123",
        ]),
        "two units of one crate share a record"
    );
}

/// The identity is the argv that shapes the closure, not the argv that
/// names the output. Two units of one crate differing only in where their
/// artifacts land read exactly the same files.
#[test]
fn prediction_identity_ignores_output_naming_flags() {
    let closure = |extra: &[&str]| -> Vec<String> {
        let mut args: Vec<String> = ["--edition", "2021"]
            .iter()
            .map(|a| (*a).to_string())
            .collect();
        args.extend(extra.iter().map(|a| (*a).to_string()));
        closure_shaping_args(Path::new("src/lib.rs"), &args)
    };
    let plain = closure(&[]);
    for naming in [
        vec!["-C", "extra-filename=-abc123"],
        vec!["--out-dir", "/target/debug/deps"],
        vec!["--emit=metadata,link"],
    ] {
        assert_eq!(
            closure(&naming),
            plain,
            "{naming:?} decides where output goes, not what rustc reads"
        );
    }
    assert_ne!(
        closure(&["--cfg", "feature=\"extra\""]),
        plain,
        "a cfg can add a module, so it stays in the identity"
    );
}

/// A build script's `OUT_DIR` identifies the unit, not the build
/// directory: the same unit in two target directories shares a record,
/// two feature sets keep their own, and a value outside the target
/// directory (or one that escapes it) is left exactly as it was.
#[test]
fn shared_predictions_place_out_dir_inside_its_target() {
    let vars = |target: &str, out_dir: &str| {
        let pairs = vec![
            (
                std::ffi::OsString::from("OUT_DIR"),
                std::ffi::OsString::from(out_dir),
            ),
            (
                std::ffi::OsString::from("CARGO_MANIFEST_DIR"),
                std::ffi::OsString::from("/registry/libc-0.2"),
            ),
        ];
        shared_prediction_vars(pairs.into_iter(), Path::new(target))
    };
    let value = |v: &[(std::ffi::OsString, std::ffi::OsString)], name: &str| {
        v.iter()
            .find(|(n, _)| n == name)
            .map(|(_, value)| value.to_string_lossy().into_owned())
            .unwrap()
    };

    let a = vars(
        "/a/target",
        "/a/target/debug/build/libc-abc123def4567890/out",
    );
    let b = vars(
        "/b/target",
        "/b/target/debug/build/libc-abc123def4567890/out",
    );
    assert_eq!(value(&a, "OUT_DIR"), value(&b, "OUT_DIR"));
    assert_eq!(
        value(&a, "OUT_DIR"),
        "kache-target-relative:debug/build/libc-abc123def4567890/out"
    );
    assert_eq!(
        value(&a, "CARGO_MANIFEST_DIR"),
        "/registry/libc-0.2",
        "only OUT_DIR is rewritten"
    );
    let other_features = vars(
        "/a/target",
        "/a/target/debug/build/libc-0123456789abcdef/out",
    );
    assert_ne!(
        value(&a, "OUT_DIR"),
        value(&other_features, "OUT_DIR"),
        "Cargo's metadata hash still separates two feature sets"
    );
    for outside in [
        "/elsewhere/build/libc-abc123def4567890/out",
        "/a/target/../sneaky/out",
    ] {
        assert_eq!(
            value(&vars("/a/target", outside), "OUT_DIR"),
            outside,
            "a value the target directory does not contain is left alone"
        );
    }
    assert!(
        target_relative_env_value(
            std::ffi::OsStr::new("/a/target/debug/build/x/out"),
            Path::new("/a/target")
        )
        .is_some()
    );
    assert!(
        target_relative_env_value(std::ffi::OsStr::new("/a/target"), Path::new("/a/target"))
            .is_some(),
        "the target directory itself is relative to itself"
    );
}

#[test]
fn shared_predictions_only_virtualize_dependency_paths() {
    let map = |target: &str, args: &[&str]| {
        shared_prediction_args(
            &args.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
            Path::new(target),
        )
    };
    for (left, right) in [
        (
            vec!["--extern", "dep=/a/target/debug/libdep.rlib"],
            vec!["--extern", "dep=/b/target/debug/libdep.rlib"],
        ),
        (
            vec!["--extern=dep=/a/target/debug/libdep.rmeta"],
            vec!["--extern=dep=/b/target/debug/libdep.rmeta"],
        ),
        (
            vec!["-L", "dependency=/a/target/debug/deps"],
            vec!["-L", "dependency=/b/target/debug/deps"],
        ),
        (
            vec!["-Lnative=/a/target/debug/build/out"],
            vec!["-Lnative=/b/target/debug/build/out"],
        ),
        (
            vec!["-L/a/target/debug/deps"],
            vec!["-L/b/target/debug/deps"],
        ),
    ] {
        assert_eq!(map("/a/target", &left), map("/b/target", &right));
    }
    for (left, right) in [
        (
            vec!["--cfg", "path=\"/a/target/value\""],
            vec!["--cfg", "path=\"/b/target/value\""],
        ),
        (
            vec!["/a/target/generated.rs"],
            vec!["/b/target/generated.rs"],
        ),
        (
            vec!["--extern", "a=/a/target/lib.rlib"],
            vec!["--extern", "b=/b/target/lib.rlib"],
        ),
        (
            vec!["--extern", "a=/a/target/lib.rlib"],
            vec!["--extern", "a=/b/target/other.rlib"],
        ),
        (
            vec!["-Lnative=/a/target/lib"],
            vec!["-Ldependency=/b/target/lib"],
        ),
        (
            vec!["--extern", "a=/a/target-extra/lib.rlib"],
            vec!["--extern", "a=/b/target-extra/lib.rlib"],
        ),
        (
            vec!["--extern", "a=/a/target/../lib.rlib"],
            vec!["--extern", "a=/b/target/../lib.rlib"],
        ),
    ] {
        assert_ne!(map("/a/target", &left), map("/b/target", &right));
    }
    let encoded = map("/a/target", &["-L/a/target/lib"]);
    assert_ne!(encoded, map("/a/target", &[&encoded[0]]));
}

#[test]
fn shared_predictions_reject_target_sources() {
    let _lock = crate::test_support::process_state_test_lock();
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("target");
    let args = RustcArgs::parse(&[
        "rustc".into(),
        "src/lib.rs".into(),
        "--out-dir".into(),
        target.join("debug/deps").to_string_lossy().into_owned(),
    ])
    .unwrap();
    let mut dep = DepInfo {
        source_files: vec![root.path().join("src/lib.rs")],
        env_deps: vec![],
    };
    // A workspace package, whatever package runs this test.
    let can_record = |args: &RustcArgs, dep: &DepInfo| {
        shared_prediction_can_record_in(args, dep, Some(root.path()))
    };
    assert!(can_record(&args, &dep));
    dep.source_files
        .push(target.join("debug/build/pkg/out/generated.rs"));
    assert!(!can_record(&args, &dep));
    let no_target = RustcArgs::parse(&["rustc".into(), "src/lib.rs".into()]).unwrap();
    assert!(!can_record(&no_target, &dep));
}

const REGISTRY_PACKAGE_DIR: &str = "/h/registry/src/index-1/kt-1.0.0";

fn os_vars(pairs: &[(&str, &str)]) -> Vec<(std::ffi::OsString, std::ffi::OsString)> {
    pairs
        .iter()
        .map(|(name, value)| (name.into(), value.into()))
        .collect()
}

/// An absolute target directory for checkout `name` on any platform.
fn checkout_target(name: &str) -> String {
    if cfg!(windows) {
        format!("C:/{name}/target")
    } else {
        format!("/{name}/target")
    }
}

fn registry_unit_args(checkout: &str, externs: &[&str]) -> RustcArgs {
    let target = checkout_target(checkout);
    let mut argv = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "kt".to_string(),
        format!("{REGISTRY_PACKAGE_DIR}/src/lib.rs"),
        "--out-dir".to_string(),
        format!("{target}/debug/deps"),
    ];
    for name in externs {
        argv.push("--extern".to_string());
        argv.push(format!("{name}={target}/debug/deps/lib{name}-1.so"));
    }
    RustcArgs::parse(&argv).unwrap()
}

fn unit_vars(checkout: &str, manifest_dir: &str) -> Vec<(std::ffi::OsString, std::ffi::OsString)> {
    let target = checkout_target(checkout);
    os_vars(&[
        ("CARGO_MANIFEST_DIR", manifest_dir),
        ("OUT_DIR", &format!("{target}/debug/build/kt-1/out")),
    ])
}

#[test]
fn shared_prediction_eligibility_takes_either_rule() {
    let dep = |path: &str| crate::args::ExternDep {
        name: "dep".to_string(),
        path: Some(PathBuf::from(path)),
    };
    let plain = [dep("/t/debug/deps/libserde-1.rlib")];
    let with_macro = [dep("/t/debug/deps/libpm-1.so")];
    let registry = Path::new(REGISTRY_PACKAGE_DIR);
    let workspace = Path::new("/w/kt");
    assert!(shared_prediction_eligible(&plain, Some(workspace)));
    assert!(shared_prediction_eligible(&plain, None));
    assert!(
        shared_prediction_eligible(&with_macro, Some(registry)),
        "a registry unit's record carries the tree guard"
    );
    assert!(!shared_prediction_eligible(&with_macro, Some(workspace)));
    assert!(!shared_prediction_eligible(&with_macro, None));
}

/// A proc-macro dependent in a registry package gets one shared identity
/// whichever target directory builds it; in a workspace it gets none.
#[test]
fn shared_identity_covers_tree_guarded_registry_units() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let identity = |checkout: &str, manifest_dir: &str| {
        rustc_shared_prediction_identity_in(
            &registry_unit_args(checkout, &["pm"]),
            unit_vars(checkout, manifest_dir),
        )
    };
    let a = identity("a", REGISTRY_PACKAGE_DIR);
    assert!(
        a.as_deref()
            .is_some_and(|a| a.starts_with("shared-target-v2:"))
    );
    assert_eq!(a, identity("b", REGISTRY_PACKAGE_DIR));
    assert_eq!(identity("a", "/w/kt"), None);
}

/// The relocated row is filed under the shared hash, the same for every
/// target directory, and only for a registry unit with an `OUT_DIR`.
#[test]
fn a_relocatable_identity_is_the_shared_hash_of_a_registry_unit_with_an_out_dir() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let args = registry_unit_args("a", &[]);
    let vars = unit_vars("a", REGISTRY_PACKAGE_DIR);
    let shared = rustc_shared_prediction_identity_in(&args, vars.clone()).unwrap();
    let relocatable = relocatable_prediction_identity(&args, vars).unwrap();
    assert_eq!(
        relocatable.strip_prefix("shared-out-dir-v1:"),
        shared.strip_prefix("shared-target-v2:")
    );
    assert_eq!(
        relocatable_prediction_identity(
            &registry_unit_args("b", &[]),
            unit_vars("b", REGISTRY_PACKAGE_DIR)
        ),
        Some(relocatable)
    );
    assert_eq!(
        relocatable_prediction_identity(
            &args,
            os_vars(&[("CARGO_MANIFEST_DIR", REGISTRY_PACKAGE_DIR)])
        ),
        None,
        "no OUT_DIR to relocate"
    );
    let workspace = unit_vars("a", "/w/kt");
    assert!(rustc_shared_prediction_identity_in(&args, workspace.clone()).is_some());
    assert_eq!(
        relocatable_prediction_identity(&args, workspace),
        None,
        "a workspace unit"
    );
}

#[test]
fn the_registry_src_root_is_two_levels_above_a_registry_package() {
    assert_eq!(
        registry_src_root(Path::new(REGISTRY_PACKAGE_DIR)),
        Some(Path::new("/h/registry/src"))
    );
    assert_eq!(registry_src_root(Path::new("/w/kt")), None);
}

#[test]
fn an_out_dir_suffix_is_the_bytes_after_the_directory() {
    let suffix =
        |value: &str, root: &str| out_dir_suffix(std::ffi::OsStr::new(value), Path::new(root));
    assert_eq!(
        suffix("/o", "/o").as_deref(),
        Some(""),
        "the directory itself"
    );
    assert_eq!(suffix("/o/x/y.rs", "/o").as_deref(), Some("/x/y.rs"));
    assert_eq!(suffix("/o\\x\\y.rs", "/o").as_deref(), Some("\\x\\y.rs"));
    assert_eq!(
        suffix("/o2/x", "/o"),
        None,
        "a longer name is another directory"
    );
    assert_eq!(suffix("/p/x", "/o"), None);
    assert_eq!(suffix("/o/../x", "/o"), None);
    assert_eq!(suffix("/o\\..\\x", "/o"), None);
    assert_eq!(suffix("/o/./x", "/o").as_deref(), Some("/./x"));
    assert_eq!(suffix("/o/./../x", "/o"), None);
    assert_eq!(suffix("/o//x", "/o"), None);
    assert_eq!(suffix("/o/", "/o"), None);
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        assert_eq!(
            out_dir_suffix(std::ffi::OsStr::from_bytes(b"/o/\xff"), Path::new("/o")),
            None,
            "a suffix that is not UTF-8"
        );
    }
    assert!(under_registry_src(
        Path::new("/r/src/i/p/lib.rs"),
        Path::new("/r/src")
    ));
    assert!(
        !under_registry_src(Path::new("/r/src"), Path::new("/r/src")),
        "the root is not a file under it"
    );
}

/// Every source of a registry unit's shared row is a registry file; the
/// rule for other units is unchanged.
#[test]
fn a_registry_unit_shares_only_sources_under_the_registry() {
    let target = Path::new("/w/target");
    let can = |sources: &[&str], manifest_dir: Option<&str>| {
        let sources: Vec<PathBuf> = sources.iter().map(PathBuf::from).collect();
        shared_sources_can_record(&sources, target, manifest_dir.map(Path::new))
    };
    let lib = "/h/registry/src/index-1/kt-1.0.0/src/lib.rs";
    let registry = Some(REGISTRY_PACKAGE_DIR);
    assert!(can(
        &[lib, "/h/registry/src/index-2/other-1.0.0/x.rs"],
        registry
    ));
    assert!(!can(&[lib, "/w/Cargo.lock"], registry), "a checkout file");
    assert!(!can(&["/h/registry/src/index-1/../../x.rs"], registry));
    assert!(can(&["/w/kt/src/lib.rs"], Some("/w/kt")));
    assert!(can(&["/w/kt/src/lib.rs"], None));
    assert!(
        !can(&["/w/target/debug/build/kt-1/out/gen.rs"], Some("/w/kt")),
        "no unit shares a target source"
    );
}

/// A `..` counts only from deeper than `floor`, and a walk that leaves
/// never comes back in.
#[test]
fn a_walk_stays_below_its_floor() {
    let walk = |path: &str, floor| stays_below(path.split('/'), floor);
    assert!(walk("a/../b", 0));
    assert!(!walk("../b", 0), "a `..` at the floor leaves it");
    assert!(!walk("a/../../a/b", 0), "leaving and coming back");
    assert!(walk("i/p/src/../README.md", 2));
    assert!(walk("i/p/src/a/b/../../x.rs", 2));
    assert!(!walk("i/p/src/../../q/x.rs", 2));
    assert!(!walk("i/../j/p/x.rs", 2), "below the floor too");
    assert!(walk("a/./b", 0), "a `.` stays where it is");
    assert!(walk("./a", 0));
    assert!(!walk("./../b", 0), "a `.` does not go down a level");
    assert!(!walk("i/p/./../q/x.rs", 2));
    assert!(!walk("a//b", 0));
}

/// rustc reports `include_str!("../README.md")` as `src/../README.md`
/// and never normalizes it. Refusing every `..` kept such a package's
/// record out of other checkouts; one that stays inside the directory is
/// as portable as a path without it.
#[test]
fn an_out_dir_suffix_keeps_a_parent_component_that_stays_inside() {
    let suffix =
        |value: &str, root: &str| out_dir_suffix(std::ffi::OsStr::new(value), Path::new(root));
    assert_eq!(
        suffix("/o/x/../y.rs", "/o").as_deref(),
        Some("/x/../y.rs"),
        "spelled as rustc spelled it"
    );
    assert_eq!(
        suffix("/o\\x\\..\\y.rs", "/o").as_deref(),
        Some("\\x\\..\\y.rs")
    );
    assert_eq!(suffix("/o/x/../../y.rs", "/o"), None);
    assert_eq!(
        suffix("/o/x\\y/../../z.rs", "/o").as_deref(),
        if cfg!(windows) {
            Some("/x\\y/../../z.rs")
        } else {
            None
        },
        "on Unix `x\\y` is one level, so this leaves `/o`; on Windows it is two"
    );
    assert_eq!(
        suffix("/o/x\\..\\..\\y.rs", "/o"),
        None,
        "on Windows this leaves `/o`"
    );
}

/// Path shapes rustc reported for registry dependencies, all refused
/// while any `..` or `.` was: the `..` ones from hk, `src/./init.js` from
/// `include_str!("./init.js")`. A `..` that leaves the package is still
/// refused, even into another registry package.
#[test]
fn a_registry_unit_shares_a_parent_path_that_stays_in_its_package() {
    let target = Path::new("/w/target");
    let can = |source: &str| {
        shared_sources_can_record(
            &[PathBuf::from(source)],
            target,
            Some(Path::new(REGISTRY_PACKAGE_DIR)),
        )
    };
    let index = "/h/registry/src/index-1";
    for inside in [
        "kt-1.0.0/src/../README.md",
        "kt-1.0.0/src/crypto/aws_lc_rs/../ring/hash.rs",
        "kt-1.0.0/src/new/glibc/sysdeps/nptl/bits/../../x86/mod.rs",
        "other-1.0.0/src/../data/mod.rs",
        "kt-1.0.0/src/./init.js",
    ] {
        assert!(can(&format!("{index}/{inside}")), "{inside}");
    }
    for outside in [
        "kt-1.0.0/src/../../other-1.0/lib.rs",
        "kt-1.0.0/../other-1.0/lib.rs",
        "kt-1.0.0/src/../../../../../w/src/lib.rs",
        "kt-1.0.0/./../other-1.0/lib.rs",
    ] {
        assert!(!can(&format!("{index}/{outside}")), "{outside}");
    }
}

fn portable_roots_for_test() -> PortableRoots {
    PortableRoots {
        out_dir: PathBuf::from("/t/debug/build/kt-1/out"),
        target: PathBuf::from("/t"),
        canonical_target: PathBuf::from("/private/t"),
        registry_src: PathBuf::from("/h/registry/src"),
    }
}

fn portable_test_record() -> PortablePrediction {
    PortablePrediction {
        schema: PORTABLE_PREDICTION_SCHEMA,
        sources: vec![
            Portable::Literal("/h/registry/src/index-1/kt-1.0.0/src/lib.rs".to_string()),
            Portable::OutDir("\\version.expr".to_string()),
            Portable::OutDir("/gen.rs".to_string()),
        ],
        env_deps: vec![
            ("OUT_DIR".to_string(), Some(Portable::OutDir(String::new()))),
            (
                "CARGO_PKG_NAME".to_string(),
                Some(Portable::Literal("kt".to_string())),
            ),
        ],
        tree: "tree-1".to_string(),
    }
}

/// A workspace at `/w`, reached through `/private/w` as macOS spells
/// temporary directories, with its target inside.
fn workspace_test_roots() -> WorkspaceRoots {
    WorkspaceRoots {
        root: PathBuf::from("/w"),
        cwd: String::new(),
        canonical_root: PathBuf::from("/private/w"),
        target: PathBuf::from("/w/target"),
        canonical_target: PathBuf::from("/private/w/target"),
        out_dir: Some(PathBuf::from("/w/target/debug/build/kt-1/out")),
        vendored_package: None,
        guard_excluded: Vec::new(),
        guard_max_entries: CRATE_TREE_MAX_ENTRIES,
    }
}

#[test]
fn a_workspace_row_keeps_its_guard_only_while_the_guard_covers_the_closure() {
    let tree = || Some("tree".to_string());
    assert_eq!(same_tree_guard(tree(), true, true), tree());
    assert_eq!(same_tree_guard(tree(), true, false), None);
    assert_eq!(
        same_tree_guard(tree(), false, false),
        tree(),
        "registry and other units"
    );
    assert_eq!(same_tree_guard(tree(), false, true), tree());
    assert_eq!(same_tree_guard(None, true, true), None);
}

/// A two-member-free workspace at `dir/<name>` with its target inside,
/// and the member invocation Cargo would run there.
fn workspace_invocation(dir: &Path, name: &str, crate_name: &str) -> (PathBuf, RustcArgs) {
    let root = dir.join(name);
    std::fs::create_dir_all(root.join("kt/src")).unwrap();
    std::fs::create_dir_all(root.join("target/debug/deps")).unwrap();
    std::fs::write(root.join("Cargo.toml"), "[workspace]\n").unwrap();
    let deps = root.join("target/debug/deps").display().to_string();
    let argv: Vec<String> = [
        "rustc",
        "--crate-name",
        crate_name,
        "--edition=2021",
        "kt/src/lib.rs",
        "--crate-type",
        "lib",
        "--out-dir",
        &deps,
        "-L",
        &format!("dependency={deps}"),
    ]
    .iter()
    .map(|arg| arg.to_string())
    .collect();
    (root, RustcArgs::parse(&argv).unwrap())
}

fn manifest_vars(manifest_dir: &Path) -> Vec<(std::ffi::OsString, std::ffi::OsString)> {
    vec![(
        "CARGO_MANIFEST_DIR".into(),
        manifest_dir.as_os_str().to_owned(),
    )]
}

/// The member `kt` of a workspace at `base/w`, linking only an rlib that may
/// re-export a proc macro, as Cargo runs it from the workspace root.
fn rlib_only_member(base: &Path) -> (PathBuf, RustcArgs) {
    let (root, args) = workspace_invocation(base, "w", "kt");
    let deps = root.join("target/debug/deps");
    let mut argv = args.all_args.clone();
    argv.insert(0, "rustc".to_string());
    argv.extend([
        "--extern".to_string(),
        format!(
            "facade={}",
            deps.join("libfacade-0123456789abcdef.rlib").display()
        ),
    ]);
    (root, RustcArgs::parse(&argv).unwrap())
}

/// A member that links only an rlib, which may re-export a macro that lists
/// a directory, is predicted only under the workspace guard. A row without
/// the digest or with another one is refused, and so is a row whose closure
/// the guard does not cover: this checkout's, the shared one, or one made in
/// another checkout.
#[test]
fn an_rlib_only_member_is_predicted_only_under_the_workspace_guard() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().to_path_buf();
    let (root, args) = rlib_only_member(&base);
    write_file(&root.join("kt/src/lib.rs"), "facade::scan!();\n");
    write_file(&root.join("kt/assets/a.txt"), "a");
    write_file(&root.join("stale/x.txt"), "x");
    write_file(&root.join("stale/CACHEDIR.TAG"), CARGO_BUILD_TAG);
    write_file(&base.join("outside.txt"), "o");
    let manifest_dir = root.join("kt");
    let env = client_invocation(
        &root,
        &[
            ("CARGO_MANIFEST_DIR", Some(manifest_dir.as_os_str())),
            ("OUT_DIR", None),
        ],
    );
    let args = reparse_for_client(&args, &env);
    let hasher = |name: &str| {
        FileHasher::persistent(&base.join(name))
            .with_invocation_env(&env)
            .with_input_predictions(true)
    };
    let closure = |sources: &[PathBuf]| DepInfo {
        source_files: sources.to_vec(),
        env_deps: Vec::new(),
    };
    let lib = PathBuf::from("kt/src/lib.rs");
    let inside = closure(&[lib.clone(), root.join("kt/assets/a.txt")]);

    let local = hasher("local.db");
    let mut tree = None;
    assert_eq!(
        predicted_key_inputs(&args, &local, &mut tree),
        Err(Rejection::NoRecord)
    );
    let guard = tree.expect("an rlib-only member is digested").digest;
    let identity = rustc_prediction_identity(&args).unwrap();
    local.record_input_prediction(&identity, Some("kt"), &inside, None);
    assert_eq!(
        predicted_key_inputs(&args, &local, &mut None),
        Err(Rejection::NoRecord),
        "a row without the digest"
    );
    local.record_input_prediction(&identity, Some("kt"), &inside, Some("other".into()));
    assert_eq!(
        predicted_key_inputs(&args, &local, &mut None),
        Err(Rejection::TreeChanged)
    );
    local.record_input_prediction(&identity, Some("kt"), &inside, Some(guard.clone()));
    assert_eq!(
        predicted_key_inputs(&args, &local, &mut None),
        Ok(inside.clone())
    );
    write_file(&root.join("kt/assets/b.txt"), "b");
    assert_eq!(
        predicted_key_inputs(&args, &local, &mut None),
        Err(Rejection::TreeChanged),
        "a file joins the directory a macro lists"
    );
    std::fs::remove_file(root.join("kt/assets/b.txt")).unwrap();
    for uncovered in [base.join("outside.txt"), root.join("stale/x.txt")] {
        let leaves = closure(&[lib.clone(), uncovered.clone()]);
        local.record_input_prediction(&identity, Some("kt"), &leaves, Some(guard.clone()));
        assert_eq!(
            predicted_key_inputs(&args, &local, &mut None),
            Err(Rejection::NoRecord),
            "{}",
            uncovered.display()
        );
    }

    // A shared row written before the coverage rule carries the digest
    // whatever its closure names.
    let shared_rows = hasher("shared.db");
    let shared = rustc_shared_prediction_identity(&args).unwrap();
    let leaves = closure(&[lib.clone(), base.join("outside.txt")]);
    shared_rows.record_input_prediction(&shared, Some("kt"), &leaves, Some(guard.clone()));
    assert_eq!(
        predicted_key_inputs(&args, &shared_rows, &mut None),
        Err(Rejection::NoRecord)
    );
    shared_rows.record_input_prediction(&shared, Some("kt"), &inside, Some(guard.clone()));
    assert_eq!(
        predicted_key_inputs(&args, &shared_rows, &mut None),
        Ok(inside.clone())
    );

    let portable_rows = hasher("portable.db");
    let vars: Vec<_> = env.vars_os().collect();
    let roots = workspace_roots(&args, &vars).unwrap();
    let portable = workspace_prediction_identity(&args, vars, &roots).unwrap();
    let record = |below: &str| PortablePrediction {
        schema: PORTABLE_PREDICTION_SCHEMA,
        sources: vec![
            Portable::Literal("kt/src/lib.rs".to_string()),
            Portable::Workspace(below.to_string()),
        ],
        env_deps: Vec::new(),
        tree: guard.clone(),
    };
    portable_rows.record_portable_prediction(&portable, Some("kt"), &record("/stale/x.txt"));
    assert_eq!(
        predicted_key_inputs(&args, &portable_rows, &mut None),
        Err(Rejection::NoRecord),
        "a row from another checkout naming a file in a Cargo build directory"
    );
    portable_rows.record_portable_prediction(&portable, Some("kt"), &record("/kt/assets/a.txt"));
    assert_eq!(
        predicted_key_inputs(&args, &portable_rows, &mut None),
        Ok(inside)
    );
}

/// A process that waited on a discovery flight digests the tree again. The
/// owner's record carries the digest from before its compile, and the tree
/// may have changed while the owner compiled.
#[test]
fn a_flight_waiter_digests_the_tree_again() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().to_path_buf();
    let (root, args) = rlib_only_member(&base);
    write_file(&root.join("kt/src/lib.rs"), "");
    let manifest_dir = root.join("kt");
    let env = client_invocation(
        &root,
        &[
            ("CARGO_MANIFEST_DIR", Some(manifest_dir.as_os_str())),
            ("OUT_DIR", None),
        ],
    );
    let args = reparse_for_client(&args, &env);
    let hasher = FileHasher::persistent(&base.join("index.db"))
        .with_invocation_env(&env)
        .with_input_predictions(true);
    let closure = DepInfo {
        source_files: vec![PathBuf::from("kt/src/lib.rs")],
        env_deps: Vec::new(),
    };
    let identity = rustc_prediction_identity(&args).unwrap();
    hasher.record_input_prediction(&identity, Some("kt"), &closure, Some("before".into()));
    let mut tree = Some(TreeGuard {
        digest: "before".to_string(),
        walks: Vec::new(),
    });
    assert_eq!(
        predicted_key_inputs(&args, &hasher, &mut tree),
        Err(Rejection::TreeChanged),
        "the guard from before the wait is not used again"
    );
    let now = tree.expect("the guard is taken again").digest;
    hasher.record_input_prediction(&identity, Some("kt"), &closure, Some(now.clone()));
    let mut tree = None;
    assert_eq!(predicted_key_inputs(&args, &hasher, &mut tree), Ok(closure));
    assert_eq!(tree.map(|guard| guard.digest), Some(now));
}

/// Checkouts of one workspace share a unit's discovery flight. A checkout
/// whose tree differs from the owner's cannot use the owner's record: it
/// neither waits for the owner's whole compile nor takes the flight, but
/// keys without it once the short grace for a small unit has passed. When
/// the owner releases within the grace, the other tree takes the flight,
/// finds the owner's record unusable and releases it rather than keeping it
/// through its own compile. A checkout with the owner's tree still waits for
/// the owner and uses its record.
#[test]
fn a_checkout_on_another_tree_keys_without_waiting_for_the_owner() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    another_tree_joins_the_flight(false);
    another_tree_joins_the_flight(true);
}

/// Checkout `base/<name>` of a workspace with the member `kt`, its
/// `lib.rs` holding `source`, and the member's invocation there. The kache
/// cache, with the discovery flights, is `base/cache`.
fn kt_checkout(base: &Path, name: &str, source: &str) -> (PathBuf, InvocationEnv, RustcArgs) {
    let (root, args) = workspace_invocation(base, name, "kt");
    write_file(&root.join("kt/src/lib.rs"), source);
    let manifest = root.join("kt");
    let cache = base.join("cache");
    let env = client_invocation(
        &root,
        &[
            ("CARGO_MANIFEST_DIR", Some(manifest.as_os_str())),
            ("OUT_DIR", None),
            ("KACHE_CACHE_DIR", Some(cache.as_os_str())),
        ],
    );
    let args = reparse_for_client(&args, &env);
    (root, env, args)
}

/// A hasher for a [`kt_checkout`] under `base` that predicts inputs and
/// shares the checkouts' discovery flights and index.
fn flight_hasher<'a>(base: &Path, env: &'a InvocationEnv) -> FileHasher<'a> {
    FileHasher::persistent(&base.join("index.db"))
        .with_invocation_env(env)
        .with_input_predictions(true)
        .with_prediction_flights(Some(base.join("cache")))
}

/// Keys `kt` as a unit that compiles before keying does: a holder of the
/// discovery flight leaves the discovery to its compile.
fn resolve_compiling_first(
    args: &RustcArgs,
    hasher: &FileHasher<'_>,
) -> (Result<Option<DepInfo>>, KeyOutputs) {
    set_defer_discovery(true);
    set_compile_while_keying(true);
    let mut outputs = KeyOutputs::default();
    let result = resolve_key_inputs(args, hasher, "kt", &KeyEnv::default(), &mut outputs);
    set_compile_while_keying(false);
    set_defer_discovery(false);
    (result, outputs)
}

fn another_tree_joins_the_flight(release_within_grace: bool) {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path();

    // The first checkout owns the flight and compiles before keying.
    let (root, env, args) = kt_checkout(base, "a", "pub fn value() -> u32 { 1 }\n");
    let owner = flight_hasher(base, &env);
    let (deferred, outputs) = resolve_compiling_first(&args, &owner);
    assert!(deferred.unwrap_err().is::<DeferredDiscovery>());
    // What its compile records, under its own tree.
    let tree = outputs
        .tree_guard
        .expect("a workspace unit is guarded")
        .digest;
    let vars: Vec<_> = env.vars_os().collect();
    let roots = workspace_roots(&args, &vars).unwrap();
    let identity = workspace_prediction_identity(&args, vars, &roots).unwrap();
    let closure = DepInfo {
        source_files: vec![root.join("kt/src/lib.rs")],
        env_deps: Vec::new(),
    };
    let record = workspace_portable_prediction(&closure, &roots, Some(&tree)).unwrap();

    let released = std::sync::atomic::AtomicBool::new(false);
    let (waiting, observed) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let wait = |name: &'static str, source: &'static str| {
            let waiting = waiting.clone();
            let released = &released;
            scope.spawn(move || {
                let (root, env, args) = kt_checkout(base, name, source);
                let hasher = flight_hasher(base, &env);
                crate::scheduler::observe_next_discovery_wait_for_test(waiting);
                let (result, outputs) = resolve_compiling_first(&args, &hasher);
                let before_release = !released.load(std::sync::atomic::Ordering::SeqCst);
                let deferred = result
                    .as_ref()
                    .is_err_and(|error| error.is::<DeferredDiscovery>());
                let held = hasher.take_discovery_flight().is_some();
                (
                    root,
                    result.ok().flatten(),
                    outputs.used_prediction,
                    deferred,
                    held,
                    before_release,
                )
            })
        };
        let other_tree = wait("b", "pub fn value() -> u32 { 2 }\n");
        // Within the grace, the owner releases as soon as the other tree
        // waits: a second checkout's set-up could outlast the grace.
        let same_tree = (!release_within_grace).then(|| wait("c", "pub fn value() -> u32 { 1 }\n"));
        // Publish only after each waiter has found no usable record and
        // failed its first lock attempt. Starting a thread proves neither.
        let waiters = if release_within_grace { 1 } else { 2 };
        let all_waiting = (0..waiters)
            .try_for_each(|_| observed.recv_timeout(std::time::Duration::from_secs(30)));
        // Another tree's wait ends after the grace. Bounded here: a waiter
        // that kept waiting would sit until the owner releases.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !release_within_grace
            && !other_tree.is_finished()
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        owner.record_portable_prediction(&identity, Some("kt"), &record);
        released.store(true, std::sync::atomic::Ordering::SeqCst);
        drop(owner.take_discovery_flight());
        // Release before asserting so a failed handshake cannot leave the
        // scoped workers blocked behind the owner's lock during unwinding.
        all_waiting.expect("each checkout must observe the held discovery flight");

        let (_, inputs, predicted, deferred, held, before_release) = other_tree.join().unwrap();
        assert_eq!(
            before_release, !release_within_grace,
            "another tree does not wait for the owner's whole compile, \
             and takes the flight when the owner releases within the grace"
        );
        assert!(
            !deferred && !held,
            "another tree keys without the flight instead of compiling under it \
             (released within the grace: {release_within_grace})"
        );
        assert!(!predicted);
        assert!(inputs.is_some(), "the pre-pass found the closure");

        let Some(same_tree) = same_tree else {
            return;
        };
        let (root, inputs, predicted, deferred, held, before_release) = same_tree.join().unwrap();
        assert!(!before_release, "the owner's tree waits for the owner");
        assert!(!deferred);
        assert!(predicted, "the owner's tree uses the owner's record");
        assert!(held, "and keeps the flight until it publishes");
        assert_eq!(
            inputs.map(|inputs| inputs.source_files),
            Some(vec![root.join("kt/src/lib.rs")])
        );
    });
}

/// A [`kt_checkout`] of a workspace past the guard's entry budget, as its
/// first unit to walk the tree leaves it, with its walked workspace root.
fn checkout_past_the_guard_budget(
    base: &Path,
    name: &str,
    source: &str,
) -> (PathBuf, InvocationEnv, RustcArgs) {
    let (_, env, args) = kt_checkout(base, name, source);
    let vars: Vec<_> = env.vars_os().collect();
    let walked = env
        .resolve(&workspace_roots(&args, &vars).unwrap().root)
        .unwrap();
    write_marker(&oversized_tree_marker(
        &crate::config::probe_memo_dir_for(&env).unwrap(),
        &walked,
        &[],
        CRATE_TREE_MAX_ENTRIES,
    ));
    (walked, env, args)
}

/// A workspace unit without a tree guard notes its workspace root alone
/// beside a discovery flight: another checkout is another tree, and the
/// same checkout is not. A guarded unit notes its guard, and any other unit
/// without one notes nothing.
#[test]
fn an_unguarded_workspace_unit_notes_its_workspace_root() {
    let _lock = key_test_lock();
    let base = tempfile::tempdir().unwrap();
    let note = |args: &RustcArgs, hasher: &FileHasher<'_>| {
        let mut guard = None;
        let prediction = predicted_key_inputs(args, hasher, &mut guard);
        assert_eq!(prediction, Err(Rejection::NotEligible));
        assert!(guard.is_none(), "no guard past the budget");
        discovery_flight_note(args, hasher, None, &prediction).expect("a workspace root to note")
    };
    let (walked, env, args) = checkout_past_the_guard_budget(base.path(), "a", "");
    let hasher = flight_hasher(base.path(), &env);
    let a = note(&args, &hasher);
    assert_eq!(a, format!("\n{}", walked.to_string_lossy()));
    let guard = TreeGuard::stamping("d", &walked);
    assert_eq!(
        discovery_flight_note(&args, &hasher, Some(&guard), &Err(Rejection::NotEligible)),
        Some(guard.flight_note()),
        "a guard notes itself"
    );
    assert_eq!(
        discovery_flight_note(&args, &hasher, None, &Err(Rejection::NoRecord)),
        None,
        "a unit that needs no guard notes nothing"
    );

    let (_, env_b, args_b) = checkout_past_the_guard_budget(base.path(), "b", "");
    let b = note(&args_b, &flight_hasher(base.path(), &env_b));
    assert!(
        crate::scheduler::is_another_tree(&a, &b),
        "another checkout"
    );
    let again = note(&args, &flight_hasher(base.path(), &env));
    assert!(
        !crate::scheduler::is_another_tree(&a, &again),
        "the same checkout"
    );
}

/// Checkouts of a workspace without a tree guard share a unit's discovery
/// flight, though its holder publishes nothing they can use. A unit in
/// another checkout keys without the flight once the grace has passed,
/// instead of waiting through the holder's whole compile. A unit in the
/// holder's checkout still waits, for the entry the holder stores, then keys
/// without the flight.
#[test]
fn an_unguarded_checkout_waits_only_for_its_own_checkout() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path();

    // The first checkout owns the flight and compiles before keying.
    let (_, env, args) = checkout_past_the_guard_budget(base, "a", "pub fn one() {}\n");
    let owner = flight_hasher(base, &env);
    let (deferred, _) = resolve_compiling_first(&args, &owner);
    assert!(deferred.unwrap_err().is::<DeferredDiscovery>());

    let released = std::sync::atomic::AtomicBool::new(false);
    let (waiting, observed) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let (finished, completion) = std::sync::mpsc::channel();
        let wait = |env: InvocationEnv, args: RustcArgs, other: bool| {
            let waiting = waiting.clone();
            let finished = finished.clone();
            let released = &released;
            scope.spawn(move || {
                let hasher = flight_hasher(base, &env);
                crate::scheduler::observe_next_discovery_wait_for_test(waiting);
                let (result, _) = resolve_compiling_first(&args, &hasher);
                let before_release = !released.load(std::sync::atomic::Ordering::SeqCst);
                let held = hasher.take_discovery_flight().is_some();
                if other {
                    let _ = finished.send(());
                }
                (result.ok().flatten(), held, before_release)
            })
        };
        let (_, other_env, other_args) =
            checkout_past_the_guard_budget(base, "b", "pub fn one() {}\n");
        let other_checkout = wait(other_env, other_args, true);
        let same_checkout = wait(env.clone(), args.clone(), false);
        let all_waiting =
            (0..2).try_for_each(|_| observed.recv_timeout(std::time::Duration::from_secs(30)));
        // Bounded here: a waiter that kept waiting would sit until the owner
        // releases.
        let completed = completion.recv_timeout(std::time::Duration::from_secs(30));
        released.store(true, std::sync::atomic::Ordering::SeqCst);
        drop(owner.take_discovery_flight());
        // Release before asserting so a failed handshake cannot leave the
        // scoped workers blocked behind the owner's lock during unwinding.
        all_waiting.expect("each checkout must observe the held discovery flight");

        completed.expect("the other checkout should finish while the owner holds the flight");
        let (inputs, held, before_release) = other_checkout.join().unwrap();
        assert!(
            before_release,
            "another checkout does not wait for the owner's whole compile"
        );
        assert!(!held, "and keys without the flight");
        assert!(inputs.is_some(), "the pre-pass found the closure");

        let (inputs, held, before_release) = same_checkout.join().unwrap();
        assert!(!before_release, "the owner's checkout waits for the owner");
        assert!(!held, "and keys without the flight it cannot use");
        assert!(inputs.is_some(), "the pre-pass found the closure");
    });
}

/// This checkout's rows keep the guard while it covers the closure. They are
/// never relocated, so a generated file naming the checkout costs nothing
/// here, though it keeps the row for other checkouts out.
#[test]
fn this_checkouts_rows_keep_the_guard_while_it_covers_the_closure() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().to_path_buf();
    let (root, args) = rlib_only_member(&base);
    write_file(&root.join("kt/src/lib.rs"), "");
    let out = root.join("target/debug/build/kt-1/out");
    write_file(
        &out.join("gen.rs"),
        &format!("// generated in {}\n", root.display()),
    );
    write_file(&base.join("outside.txt"), "o");
    let manifest_dir = root.join("kt");
    let env = client_invocation(
        &root,
        &[
            ("CARGO_MANIFEST_DIR", Some(manifest_dir.as_os_str())),
            ("OUT_DIR", Some(out.as_os_str())),
        ],
    );
    let args = reparse_for_client(&args, &env);
    let tree = || Some("tree".to_string());
    let closure = |extra: PathBuf| DepInfo {
        source_files: vec![PathBuf::from("kt/src/lib.rs"), extra],
        env_deps: Vec::new(),
    };
    let generated = closure(out.join("gen.rs"));
    assert_eq!(same_checkout_guard(&args, &generated, tree()), tree());
    assert!(workspace_record(&args, &generated, Some("tree")).is_none());
    let outside = closure(base.join("outside.txt"));
    assert_eq!(same_checkout_guard(&args, &outside, tree()), None);

    let registry = base.join("home/registry/src/index-1/kt-1.0.0");
    let registry_env = client_invocation(
        &root,
        &[
            ("CARGO_MANIFEST_DIR", Some(registry.as_os_str())),
            ("OUT_DIR", Some(out.as_os_str())),
        ],
    );
    let args = reparse_for_client(&args, &registry_env);
    assert_eq!(
        same_checkout_guard(&args, &outside, tree()),
        tree(),
        "a registry unit keeps its own guard"
    );
}

#[test]
fn only_a_package_inside_the_workspace_is_a_workspace_unit() {
    let dir = tempfile::tempdir().unwrap();
    let (root, args) = workspace_invocation(dir.path(), "a", "kt");
    let inside = workspace_roots_in(&args, &manifest_vars(&root.join("kt")), &root).unwrap();
    assert_eq!(inside.cwd, "");
    assert_eq!(inside.target, root.join("target"));
    let member_cwd = workspace_roots_in(&args, &manifest_vars(&root.join("kt")), &root.join("kt"));
    assert_eq!(
        member_cwd.map(|roots| roots.cwd),
        Some(format!("{}kt", std::path::MAIN_SEPARATOR))
    );
    assert!(
        workspace_roots_in(&args, &manifest_vars(&dir.path().join("elsewhere")), &root).is_none(),
        "a package outside the workspace"
    );
    let registry = dir.path().join("home/registry/src/index-1/kt-1.0.0");
    assert!(workspace_roots_in(&args, &manifest_vars(&registry), &root).is_none());
    assert!(
        workspace_roots_in(&args, &[], &root).is_none(),
        "no package at all"
    );
}

/// Cargo's legacy layout compiles a build script one level below where a
/// library goes. Its guard leaves out the same target directory as every
/// other unit's, and so shares their memo.
#[test]
fn a_build_script_compile_leaves_out_the_whole_target_directory() {
    let dir = tempfile::tempdir().unwrap();
    let (root, mut args) = workspace_invocation(dir.path(), "a", "build_script_build");
    let vars = manifest_vars(&root.join("kt"));
    let target_of =
        |args: &RustcArgs| workspace_roots_in(args, &vars, &root).map(|roots| roots.target);
    for out_dir in [
        "target/debug/build/kt-0123456789abcdef",
        "target/debug/build/kt/0123456789abcdef/out",
    ] {
        args.out_dir = Some(root.join(out_dir));
        assert_eq!(target_of(&args), Some(root.join("target")), "{out_dir}");
    }
    args.target = Some("x86_64-unknown-linux-gnu".to_string());
    args.out_dir =
        Some(root.join("target/x86_64-unknown-linux-gnu/debug/build/kt/0123456789abcdef/out"));
    assert_eq!(
        target_of(&args),
        Some(root.join("target")),
        "a cross-compiled library in the per-unit layout"
    );
}

#[test]
fn a_linker_link_argument_or_search_path_in_the_checkout_does_not_split_the_identity() {
    let dir = tempfile::tempdir().unwrap();
    let identity = |name: &str, extra: &[String]| {
        let (root, mut args) = workspace_invocation(dir.path(), name, "kt");
        args.all_args.extend(
            extra
                .iter()
                .map(|arg| arg.replace("ROOT", &root.display().to_string())),
        );
        let vars = manifest_vars(&root.join("kt"));
        let roots = workspace_roots_in(&args, &vars, &root).unwrap();
        workspace_prediction_identity(&args, vars, &roots).unwrap()
    };
    let strings = |args: &[&str]| args.iter().map(|arg| arg.to_string()).collect::<Vec<_>>();
    let linker = strings(&["-C", "linker=ROOT/build/cargo-linker"]);
    assert_eq!(identity("a", &linker), identity("b", &linker));
    let joined = strings(&["-Clinker=ROOT/build/cargo-linker"]);
    assert_eq!(identity("a", &joined), identity("b", &joined));
    let manifest = strings(&["-C", "link-arg=/MANIFESTINPUT:ROOT/kt/app.xml"]);
    assert_eq!(identity("a", &manifest), identity("b", &manifest));
    let other = strings(&["-C", "link-arg=/MANIFESTINPUT:ROOT/kt/other.xml"]);
    assert_ne!(
        identity("a", &manifest),
        identity("a", &other),
        "another manifest"
    );
    let search = strings(&["-L", "native=ROOT/lib"]);
    assert_ne!(
        identity("a", &search),
        identity("b", &search),
        "a search path can change which library resolves"
    );
    let external = strings(&["--extern", "x=ROOT/prebuilt/libx.rlib"]);
    assert_ne!(
        identity("a", &external),
        identity("b", &external),
        "a crate in the checkout can change what a macro expands to"
    );
}

#[test]
fn external_targets_keep_predictions_anchored_to_the_source_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let (root, mut args) = workspace_invocation(dir.path(), "source", "kt");
    let other = dir.path().join("shared-output");
    let target = other.join("target");
    std::fs::create_dir_all(target.join("debug/deps")).unwrap();
    std::fs::write(other.join("Cargo.toml"), "[workspace]\n").unwrap();
    args.out_dir = Some(target.join("debug/deps"));
    assert_eq!(args.verified_workspace_root(&root), None);

    let vars = manifest_vars(&root.join("kt"));
    let roots = workspace_roots_in(&args, &vars, &root).unwrap();
    assert_eq!(roots.root, root);
    assert_eq!(roots.target, target);
    assert_eq!(roots.cwd, "");
    assert!(workspace_roots_in(&args, &manifest_vars(&other), &root).is_none());
    assert!(workspace_roots_in(&args, &vars, &root.join("kt")).is_none());
    std::fs::remove_file(root.join("Cargo.toml")).unwrap();
    assert!(workspace_roots_in(&args, &vars, &root).is_none());
}

#[test]
fn external_target_predictions_guard_sources_and_generated_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let (root, mut args) = workspace_invocation(dir.path(), "source", "kt");
    let target = dir.path().join("output/target");
    let out = target.join("debug/build/kt-1/out");
    std::fs::create_dir_all(target.join("debug/deps")).unwrap();
    std::fs::create_dir_all(&out).unwrap();
    let source = root.join("kt/src/lib.rs");
    std::fs::write(&source, "pub fn value() {}\n").unwrap();
    let generated = out.join("generated.rs");
    std::fs::write(&generated, "pub const VALUE: u8 = 1;\n").unwrap();
    args.out_dir = Some(target.join("debug/deps"));
    let mut vars = manifest_vars(&root.join("kt"));
    vars.push(("OUT_DIR".into(), out.clone().into_os_string()));
    let roots = workspace_roots_in(&args, &vars, &root).unwrap();
    let hasher = FileHasher::new();
    let digest = || workspace_tree_digest(&roots, &hasher).unwrap();
    let original = digest();
    std::fs::write(target.join("debug/deps/unrelated.rlib"), "output").unwrap();
    assert_eq!(digest(), original);
    std::fs::create_dir_all(root.join("assets")).unwrap();
    std::fs::write(root.join("assets/new.txt"), "macro input").unwrap();
    assert_ne!(digest(), original);
    std::fs::remove_dir_all(root.join("assets")).unwrap();
    assert_eq!(digest(), original);
    std::fs::write(&generated, "pub const VALUE: u8 = 2;\n").unwrap();
    assert_ne!(digest(), original);

    let closure = DepInfo {
        source_files: vec![source.clone(), generated.clone()],
        env_deps: vec![],
    };
    assert!(workspace_portable_prediction(&closure, &roots, Some("tree")).is_some());
    for external in [
        target.join("debug/deps/unrelated.rlib"),
        dir.path().join("outside.rs"),
    ] {
        let closure = DepInfo {
            source_files: vec![source.clone(), external],
            env_deps: vec![],
        };
        assert!(workspace_portable_prediction(&closure, &roots, Some("tree")).is_none());
    }
}

#[cfg(windows)]
#[test]
fn external_target_predictions_accept_mixed_manifest_separators() {
    let dir = tempfile::tempdir().unwrap();
    let (root, mut args) = workspace_invocation(dir.path(), "source/checkout", "kt");
    let target = dir.path().join("output/target");
    std::fs::create_dir_all(target.join("debug/deps")).unwrap();
    args.out_dir = Some(target.join("debug/deps"));
    let vars = manifest_vars(&root.join("kt"));
    // GetCurrentDirectory uses backslashes without canonicalize's verbatim
    // prefix, while Cargo's manifest path may contain forward slashes.
    let cwd = PathBuf::from(root.to_str().unwrap().replace('/', "\\"));
    assert!(suffix_within(cwd.as_os_str(), &root, 0).is_none());
    let roots = workspace_roots_in(&args, &vars, &cwd).unwrap();
    assert_eq!(roots.root, root);
    assert_eq!(roots.cwd, "");
    assert_eq!(roots.canonical_root, std::fs::canonicalize(&cwd).unwrap());
}

#[cfg(unix)]
#[test]
fn external_target_predictions_keep_cargos_symlinked_source_spelling() {
    let dir = tempfile::tempdir().unwrap();
    let (root, mut args) = workspace_invocation(dir.path(), "source", "kt");
    let alias = dir.path().join("alias");
    std::os::unix::fs::symlink(&root, &alias).unwrap();
    let target = dir.path().join("output/target");
    std::fs::create_dir_all(target.join("debug/deps")).unwrap();
    std::fs::write(root.join("kt/src/lib.rs"), "pub fn value() {}\n").unwrap();
    args.out_dir = Some(target.join("debug/deps"));
    args.source_file = Some(alias.join("kt/src/lib.rs"));
    let vars = manifest_vars(&alias.join("kt"));
    let cwd = std::fs::canonicalize(&root).unwrap();
    let roots = workspace_roots_in(&args, &vars, &cwd).unwrap();
    assert_eq!(roots.root, alias);
    assert_eq!(roots.canonical_root, std::fs::canonicalize(&root).unwrap());
    assert_eq!(roots.cwd, "");
    let closure = DepInfo {
        source_files: vec![alias.join("kt/src/lib.rs")],
        env_deps: vec![],
    };
    assert!(workspace_portable_prediction(&closure, &roots, Some("tree")).is_some());
}

#[test]
fn only_linker_paths_under_the_root_are_made_neutral() {
    let roots = workspace_test_roots();
    let args = |args: &[&str]| args.iter().map(|arg| arg.to_string()).collect::<Vec<_>>();
    let some = |arg: &str| Some(arg.to_string());
    assert_eq!(
        workspace_neutral_link_args(
            &args(&[
                "-C",
                "linker=/w/build/cargo-linker",
                "-Clinker=/private/w/l",
                "--codegen=linker=/w/l",
                "--codegen",
                "linker=/w/m",
            ]),
            &roots
        ),
        vec![
            None,
            some("linker=kache-workspace:/build/cargo-linker"),
            some("-Clinker=kache-workspace:/l"),
            some("--codegen=linker=kache-workspace:/l"),
            None,
            some("linker=kache-workspace:/m"),
        ]
    );
    let kept = args(&[
        "-C",
        "linker=/usr/bin/cc",
        "-C",
        "opt-level=3",
        "-Clinker=/w2/l",
        "--extern",
        "x=/w/libx.rlib",
        "-L",
        "native=/w/lib",
        "-L/w/dir",
        "-C",
        "linker=/w/../outside",
        "linker=/w/l",
    ]);
    assert!(
        workspace_neutral_link_args(&kept, &roots)
            .iter()
            .all(Option::is_none)
    );
}

#[test]
fn link_argument_paths_under_the_root_are_made_neutral() {
    let roots = workspace_test_roots();
    let args = |args: &[&str]| args.iter().map(|arg| arg.to_string()).collect::<Vec<_>>();
    let some = |arg: &str| Some(arg.to_string());
    assert_eq!(
        workspace_neutral_link_args(
            &args(&[
                "-C",
                "link-arg=/MANIFESTINPUT:/w/app/app.xml",
                "-Clink-arg=/private/w/app.res",
                "--codegen=link-arg=-Wl,-rpath,/w/lib",
                "--codegen",
                "link-arg=-Wl,--version-script=/w/v.map",
            ]),
            &roots
        ),
        vec![
            None,
            some("link-arg=/MANIFESTINPUT:kache-workspace:/app/app.xml"),
            some("-Clink-arg=kache-workspace:/app.res"),
            some("--codegen=link-arg=-Wl,-rpath,kache-workspace:/lib"),
            None,
            some("link-arg=-Wl,--version-script=kache-workspace:/v.map"),
        ]
    );
    let kept = args(&[
        "-C",
        "link-arg=/MANIFESTINPUT:/w2/app.xml",
        "-C",
        "link-arg=/w/../outside.res",
        "-C",
        "link-args=/MANIFESTINPUT:/w/app.xml",
        "-C",
        "profile-use=/w/merged.profdata",
        "link-arg=/w/app.res",
    ]);
    assert!(
        workspace_neutral_link_args(&kept, &roots)
            .iter()
            .all(Option::is_none)
    );
}

#[test]
fn a_workspace_identity_is_the_same_in_every_checkout_and_per_unit() {
    let dir = tempfile::tempdir().unwrap();
    let identity = |name: &str, crate_name: &str| {
        let (root, args) = workspace_invocation(dir.path(), name, crate_name);
        let vars = manifest_vars(&root.join("kt"));
        let roots = workspace_roots_in(&args, &vars, &root).unwrap();
        workspace_prediction_identity(&args, vars, &roots).unwrap()
    };
    let a = identity("a", "kt");
    assert!(a.starts_with(WORKSPACE_PREDICTION_PREFIX), "{a}");
    assert_eq!(a, identity("b", "kt"), "another checkout of the same unit");
    assert_ne!(a, identity("c", "other"), "another unit");
}

#[test]
fn workspace_discovery_flights_follow_the_portable_record_identity() {
    let base = tempfile::tempdir().unwrap();
    let hasher = FileHasher::new();
    for with_macro in [false, true] {
        let identity = |name: &str, crate_name: &str| {
            let (root, args) = workspace_invocation(base.path(), name, crate_name);
            let args = if with_macro {
                let mut argv = vec!["rustc".to_string()];
                argv.extend(args.all_args);
                argv.extend([
                    "--extern".to_string(),
                    format!("pm={}", root.join("target/debug/deps/libpm.so").display()),
                ]);
                RustcArgs::parse(&argv).unwrap()
            } else {
                args
            };
            let manifest = root.join("kt");
            let env = client_invocation(
                &root,
                &[
                    ("CARGO_MANIFEST_DIR", Some(manifest.as_os_str())),
                    ("OUT_DIR", None),
                ],
            );
            let args = reparse_for_client(&args, &env);
            let vars: Vec<_> = env.vars_os().collect();
            let workspace = workspace_roots(&args, &vars).unwrap();
            let portable = workspace_prediction_identity(&args, vars, &workspace).unwrap();
            let flight = discovery_flight_identity(&args, &hasher).unwrap();
            assert_eq!(flight, portable, "a peer must wait for the row it can read");
            let on = FileHasher::new().with_input_predictions(true);
            assert_eq!(discovery_flight_identity(&args, &on), Some(flight.clone()));
            flight
        };
        let first = identity("first", "kt");
        assert_eq!(first, identity("second", "kt"));
        assert_ne!(first, identity("other", "other"));
    }
}

#[test]
fn a_remote_row_is_kept_only_once_it_checks_out() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    let hasher = FileHasher::persistent(&db);
    let args = RustcArgs::parse(&[
        "rustc".to_string(),
        "--crate-name".to_string(),
        "kt".to_string(),
        "src/lib.rs".to_string(),
    ])
    .unwrap();
    let record = InputPrediction {
        schema: PREDICTION_SCHEMA,
        sources: vec![PathBuf::from("/r/i/kt-1.0.0/src/lib.rs")],
        env_deps: vec![],
        tree: None,
    };
    let dep_info = DepInfo {
        source_files: record.sources.clone(),
        env_deps: vec![],
    };
    keep_remote_plain_row(&hasher, "refused", &args, &record, &Err(Rejection::Missing));
    assert_eq!(hasher.input_prediction("refused"), None);
    keep_remote_plain_row(&hasher, "kept", &args, &record, &Ok(dep_info));
    assert_eq!(
        hasher.input_prediction("kept").map(|kept| kept.sources),
        Some(record.sources.clone())
    );
}

#[test]
fn a_workspace_value_is_relocated_refused_or_kept() {
    let roots = workspace_test_roots();
    let value = |value: &str| workspace_portable_value(std::ffi::OsStr::new(value), &roots);
    assert_eq!(
        value("/w/target/debug/build/kt-1/out/gen.rs"),
        Some(Portable::OutDir("/gen.rs".to_string()))
    );
    assert_eq!(
        value("/w/target/debug/deps/libx.rlib"),
        None,
        "another unit's output"
    );
    assert_eq!(value("/private/w/target/debug/deps/libx.rlib"), None);
    assert_eq!(
        value("/w/kt/src/lib.rs"),
        Some(Portable::Workspace("/kt/src/lib.rs".to_string()))
    );
    assert_eq!(
        value("/private/w/assets/a.txt"),
        Some(Portable::Workspace("/assets/a.txt".to_string()))
    );
    assert_eq!(value("/w"), Some(Portable::Workspace(String::new())));
    assert_eq!(
        value("/w2/x"),
        Some(Portable::Literal("/w2/x".to_string())),
        "a sibling that merely starts the same is not the workspace"
    );
    assert_eq!(value("kt"), Some(Portable::Literal("kt".to_string())));
}

#[test]
fn a_relative_source_must_stay_in_the_workspace() {
    let mut roots = workspace_test_roots();
    let source = |spelled: &str, roots: &WorkspaceRoots| {
        workspace_relative_source(Path::new(spelled), roots)
    };
    let kept = |spelled: &str| Some(Portable::Literal(spelled.to_string()));
    assert_eq!(source("kt/src/lib.rs", &roots), kept("kt/src/lib.rs"));
    assert_eq!(
        source("kt/src/../../assets/a.txt", &roots),
        kept("kt/src/../../assets/a.txt")
    );
    assert_eq!(source("../outside.txt", &roots), None);
    assert_eq!(source("kt//lib.rs", &roots), None);
    assert_eq!(
        source("kt\\..\\..\\outside.txt", &roots),
        None,
        "a Windows walk that leaves, which a `/` split alone would miss"
    );
    // rustc on Windows spells an include in a module's subdirectory with
    // both separators. There `\` separates, so it stays inside; on Unix
    // `kt\src\media\..` is one name and the walk leaves.
    let mixed = "kt\\src\\media\\../../../assets/a.txt";
    assert_eq!(
        source(mixed, &roots),
        if cfg!(windows) { kept(mixed) } else { None },
        "a walk read the way this system reads it"
    );
    roots.cwd = "/kt".to_string();
    assert_eq!(source("../assets/a.txt", &roots), kept("../assets/a.txt"));
    assert_eq!(source("../../outside.txt", &roots), None);
}

#[test]
fn a_workspace_record_needs_the_guard_and_every_source_inside() {
    let roots = workspace_test_roots();
    let dep_info = |sources: &[&str]| DepInfo {
        source_files: sources.iter().map(PathBuf::from).collect(),
        env_deps: vec![("CARGO_MANIFEST_DIR".to_string(), Some("/w/kt".to_string()))],
    };
    let inside = dep_info(&["kt/src/lib.rs", "/w/target/debug/build/kt-1/out/gen.rs"]);
    assert_eq!(
        workspace_portable_prediction(&inside, &roots, Some("tree-1")),
        Some(PortablePrediction {
            schema: PORTABLE_PREDICTION_SCHEMA,
            sources: vec![
                Portable::Literal("kt/src/lib.rs".to_string()),
                Portable::OutDir("/gen.rs".to_string()),
            ],
            env_deps: vec![(
                "CARGO_MANIFEST_DIR".to_string(),
                Some(Portable::Workspace("/kt".to_string()))
            )],
            tree: "tree-1".to_string(),
        })
    );
    assert_eq!(workspace_portable_prediction(&inside, &roots, None), None);
    for outside in ["/elsewhere/x.rs", "../x.rs", "/w/target/debug/deps/x.rs"] {
        let closure = dep_info(&["kt/src/lib.rs", outside]);
        assert_eq!(
            workspace_portable_prediction(&closure, &roots, Some("t")),
            None,
            "{outside}"
        );
    }
    let mut env_in_target = dep_info(&["kt/src/lib.rs"]);
    env_in_target.env_deps = vec![("X".to_string(), Some("/w/target/debug/x".to_string()))];
    assert_eq!(
        workspace_portable_prediction(&env_in_target, &roots, Some("t")),
        None
    );
}

/// What Cargo writes into a target directory it creates.
const CARGO_BUILD_TAG: &str = "Signature: 8a477f597d28d172789f06886806bc55\n\
     # This file is a cache directory tag created by cargo.\n";

fn write_file(path: &Path, content: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

/// The guard sees a file only where its walk goes: not through a symlinked
/// directory, nor into a directory Cargo tagged as its build directory,
/// except below `OUT_DIR`, which the walk reads whole.
#[test]
fn the_guard_sees_only_the_files_its_walk_reaches() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    let out = dir.path().join("out");
    for file in ["kt/src/lib.rs", "assets/a.txt", "stale/x.rs"] {
        write_file(&root.join(file), "");
    }
    write_file(&root.join("stale/CACHEDIR.TAG"), CARGO_BUILD_TAG);
    write_file(&out.join("gen.rs"), "");
    write_file(&out.join("nested/y.rs"), "");
    write_file(&out.join("nested/CACHEDIR.TAG"), CARGO_BUILD_TAG);
    write_file(&dir.path().join("outside/o.txt"), "");
    let canonical_root = root.canonicalize().unwrap();
    let roots = WorkspaceRoots {
        root: root.clone(),
        cwd: String::new(),
        canonical_target: canonical_root.join("target"),
        canonical_root: canonical_root.clone(),
        target: root.join("target"),
        out_dir: Some(out.clone()),
        vendored_package: None,
        guard_excluded: Vec::new(),
        guard_max_entries: CRATE_TREE_MAX_ENTRIES,
    };
    let covers = |sources: &[PathBuf]| guard_covers(sources, &roots);
    let relative = PathBuf::from;
    assert!(covers(&[
        relative("kt/src/lib.rs"),
        relative("kt/src/../../assets/a.txt"),
        root.join("assets/a.txt"),
        canonical_root.join("assets/a.txt"),
        out.join("gen.rs"),
        out.join("nested/y.rs"),
    ]));
    for (source, why) in [
        (relative("../outside/o.txt"), "relative, leaving the root"),
        (dir.path().join("outside/o.txt"), "outside the workspace"),
        (
            root.join("target/debug/deps/libx.rlib"),
            "the target directory",
        ),
        (root.join("stale/x.rs"), "a Cargo build directory"),
        (
            relative("stale/x.rs"),
            "relative, into a Cargo build directory",
        ),
        (root.join("kt/missing/x.rs"), "no such directory"),
    ] {
        assert!(!covers(&[relative("kt/src/lib.rs"), source]), "{why}");
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(dir.path().join("outside"), root.join("linked")).unwrap();
        assert!(
            !covers(&[root.join("linked/o.txt")]),
            "through a symlinked directory"
        );
    }
    let mut entered = HashMap::new();
    assert!(walk_reaches(&root, "/top.txt", true, &[], &mut entered));
    assert!(walk_reaches(
        &root,
        "/kt/src/../src/lib.rs",
        true,
        &[],
        &mut entered
    ));
    assert!(!walk_reaches(
        &root,
        "/../w/kt/src/lib.rs",
        true,
        &[],
        &mut entered
    ));
}

/// A record for another checkout is only made when the guard sees every file
/// the closure names.
#[test]
fn a_workspace_record_needs_every_source_where_the_guard_walks() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().to_path_buf();
    let (root, args) = workspace_invocation(&base, "w", "kt");
    write_file(&root.join("kt/src/lib.rs"), "");
    write_file(&root.join("stale/x.rs"), "");
    write_file(&root.join("stale/CACHEDIR.TAG"), CARGO_BUILD_TAG);
    let manifest_dir = root.join("kt");
    let env = client_invocation(
        &root,
        &[
            ("CARGO_MANIFEST_DIR", Some(manifest_dir.as_os_str())),
            ("OUT_DIR", None),
        ],
    );
    let args = reparse_for_client(&args, &env);
    let closure = |sources: &[&str]| DepInfo {
        source_files: sources.iter().map(PathBuf::from).collect(),
        env_deps: Vec::new(),
    };
    assert!(workspace_record(&args, &closure(&["kt/src/lib.rs"]), Some("tree")).is_some());
    assert!(
        workspace_record(
            &args,
            &closure(&["kt/src/lib.rs", "stale/x.rs"]),
            Some("tree")
        )
        .is_none()
    );
}

#[test]
fn a_workspace_entry_resolves_only_where_this_invocation_has_a_workspace() {
    let record = PortablePrediction {
        schema: PORTABLE_PREDICTION_SCHEMA,
        sources: vec![Portable::Workspace("/kt/src/lib.rs".to_string())],
        env_deps: vec![],
        tree: "t".to_string(),
    };
    let places = |out_dir, workspace| Places {
        out_dir,
        workspace,
        registry: None,
    };
    assert_eq!(record.resolve(&places(Some("/o"), None)), None);
    assert_eq!(
        record
            .resolve(&places(None, Some("/v")))
            .map(|resolved| resolved.sources),
        Some(vec![PathBuf::from("/v/kt/src/lib.rs")])
    );
    assert_eq!(
        portable_test_record().resolve(&places(None, Some("/v"))),
        None,
        "an OUT_DIR entry needs an OUT_DIR"
    );
}

#[test]
fn the_workspace_guard_covers_everything_but_target_and_git() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    let write = |path: &str, content: &str| {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    };
    write("Cargo.toml", "[workspace]\n");
    write("kt/src/lib.rs", "pub fn a() {}\n");
    write("assets/a.txt", "a\n");
    write("target/debug/build/kt-1/out/gen.rs", "// gen\n");
    let roots = WorkspaceRoots {
        root: root.clone(),
        cwd: String::new(),
        canonical_root: root.canonicalize().unwrap(),
        target: root.join("target"),
        canonical_target: root.join("target").canonicalize().unwrap(),
        out_dir: Some(root.join("target/debug/build/kt-1/out")),
        vendored_package: None,
        guard_excluded: Vec::new(),
        guard_max_entries: CRATE_TREE_MAX_ENTRIES,
    };
    let hasher = FileHasher::new();
    let digest = || workspace_tree_digest(&roots, &hasher).unwrap();
    let baseline = digest();

    write("target/debug/deps/libx.rlib", "x");
    write(".git/HEAD", "ref");
    assert_eq!(
        digest(),
        baseline,
        "target and .git are not what a macro reads"
    );

    write("docs/new.md", "new");
    assert_ne!(digest(), baseline, "a new file anywhere in the workspace");
    std::fs::remove_file(root.join("docs/new.md")).unwrap();
    std::fs::remove_dir(root.join("docs")).unwrap();
    assert_eq!(digest(), baseline);

    write("assets/a.txt", "changed");
    assert_ne!(digest(), baseline, "content");
    write("assets/a.txt", "a\n");
    write("target/debug/build/kt-1/out/gen.rs", "// other\n");
    assert_ne!(digest(), baseline, "OUT_DIR, though it lies under target");
}

/// A directory Cargo tagged as its build directory, such as a stale `target`
/// left in the tree while the build writes elsewhere, counts by its tag
/// alone: its output neither changes the guard nor fills the budget.
/// `OUT_DIR` and a registry package are read whole.
#[test]
fn a_cargo_build_dir_in_the_workspace_counts_by_its_tag() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    let out = dir.path().join("out");
    for file in [
        "Cargo.toml",
        "kt/src/lib.rs",
        "stale/debug/a",
        "stale/debug/b",
    ] {
        write_file(&root.join(file), "");
    }
    write_file(&root.join("stale/CACHEDIR.TAG"), CARGO_BUILD_TAG);
    write_file(&out.join("gen.rs"), "");
    write_file(&out.join("nested/CACHEDIR.TAG"), CARGO_BUILD_TAG);
    let roots = WorkspaceRoots {
        root: root.clone(),
        cwd: String::new(),
        canonical_root: root.clone(),
        target: dir.path().join("target"),
        canonical_target: dir.path().join("target"),
        out_dir: Some(out.clone()),
        vendored_package: None,
        guard_excluded: Vec::new(),
        guard_max_entries: CRATE_TREE_MAX_ENTRIES,
    };
    let hasher = FileHasher::new();
    let digest = |budget| workspace_tree_digest_within(&roots, &hasher, budget);
    // `Cargo.toml`, `kt`, `kt/src`, `kt/src/lib.rs`, `stale` and its tag,
    // then `gen.rs`, `nested` and its tag.
    let baseline = digest(9).unwrap();
    assert_eq!(digest(8), None);
    write_file(&root.join("stale/debug/c"), "");
    assert_eq!(digest(9).as_ref(), Some(&baseline), "build output");
    write_file(&out.join("nested/x"), "");
    assert_eq!(digest(9), None, "OUT_DIR is read whole");
    assert!(digest(10).is_some_and(|changed| changed != baseline));

    let package = dir.path().join("registry/src/index-1/kt-1.0.0");
    write_file(&package.join("src/lib.rs"), "");
    write_file(&package.join("stale/CACHEDIR.TAG"), CARGO_BUILD_TAG);
    let registry = || crate_tree_digest_in(package.clone(), None, &hasher).unwrap();
    let before = registry();
    write_file(&package.join("stale/debug/a"), "");
    assert_ne!(registry(), before, "a registry package is read whole");
}

/// Untracked tool output, such as the state file pnpm writes into
/// `node_modules` with the checkout's path and a timestamp, keeps two
/// checkouts of one commit from sharing workspace records
/// (kunobi-ninja/kache#1912). Directories the project names in
/// `[workspace] guard_exclude` are left out at any depth.
#[test]
fn guard_exclude_leaves_named_directories_out_of_the_workspace_guard() {
    let dir = tempfile::tempdir().unwrap();
    let checkout = |name: &str, installed_at: Option<&str>| {
        let (root, _) = workspace_invocation(dir.path(), name, "kt");
        write_file(&root.join("kt/src/lib.rs"), "pub fn a() {}\n");
        write_file(&root.join("web/package.json"), "{}");
        if let Some(installed_at) = installed_at {
            let state = format!("{{\"root\":\"{}\",\"at\":{installed_at}}}", root.display());
            write_file(
                &root.join("node_modules/.pnpm-workspace-state-v1.json"),
                &state,
            );
            write_file(&root.join("web/node_modules/x/index.js"), installed_at);
        }
        root
    };
    let roots_of = |root: &Path| {
        let name = root.file_name().unwrap().to_str().unwrap();
        let (_, args) = workspace_invocation(dir.path(), name, "kt");
        workspace_roots_in(&args, &manifest_vars(&root.join("kt")), root).unwrap()
    };
    let hasher = FileHasher::new();
    let digest = |root: &Path| workspace_tree_digest(&roots_of(root), &hasher).unwrap();
    let [a, b, c] = [
        checkout("a", Some("1")),
        checkout("b", Some("2")),
        checkout("c", None),
    ];
    assert_ne!(digest(&a), digest(&b), "without the setting");

    for root in [&a, &b, &c] {
        write_file(
            &root.join(".kache.toml"),
            "[workspace]\nguard_exclude = [\"node_modules\"]\n",
        );
    }
    let shared = digest(&a);
    assert_eq!(digest(&b), shared, "another install");
    assert_eq!(digest(&c), shared, "no install");
    let mut plain = roots_of(&c);
    assert_eq!(plain.guard_excluded, ["node_modules"]);
    plain.guard_excluded.clear();
    assert_ne!(
        workspace_tree_digest(&plain, &hasher).unwrap(),
        shared,
        "the names are part of the digest"
    );

    let taken = tree_guard_of(&hasher, || workspace_tree_digest(&roots_of(&a), &hasher)).unwrap();
    write_file(&a.join("web/node_modules/x/index.js"), "reinstalled");
    assert!(taken.held(), "an install while the unit compiles");
    write_file(&a.join("assets/new.txt"), "macro input");
    assert!(!taken.held());
    assert_ne!(digest(&a), shared, "the rest of the tree still counts");
    std::fs::remove_dir_all(a.join("assets")).unwrap();
    write_file(&a.join("kt/node_modules"), "a file, not a directory");
    assert_ne!(digest(&a), shared, "only directories are left out");
    std::fs::remove_file(a.join("kt/node_modules")).unwrap();
    assert_eq!(digest(&a), shared);

    // On a case-sensitive filesystem a differently cased directory is
    // another directory; the guard leaves it out all the same.
    write_file(&a.join("tools/Node_Modules/y.js"), "1");
    let roots_a = roots_of(&a);
    let cased = tree_guard_of(&hasher, || workspace_tree_digest(&roots_a, &hasher)).unwrap();
    write_file(&a.join("tools/Node_Modules/y.js"), "2");
    write_file(&a.join("tools/Node_Modules/z.js"), "");
    assert!(cased.held(), "a differently cased name");
    assert_eq!(
        workspace_tree_digest(&roots_a, &hasher).unwrap(),
        cased.digest,
        "a differently cased name"
    );
}

/// A left-out directory made, replaced or renamed while a unit compiles
/// leaves the guard held, though its parent's own times move; any other
/// change still moves it.
#[test]
fn a_guard_holds_while_only_left_out_directories_come_and_go() {
    let dir = tempfile::tempdir().unwrap();
    let (root, args) = workspace_invocation(dir.path(), "w", "kt");
    write_file(&root.join("kt/src/lib.rs"), "pub fn a() {}\n");
    write_file(
        &root.join(".kache.toml"),
        "[workspace]\nguard_exclude = [\"test-results\", \"report\"]\n",
    );
    let roots = workspace_roots_in(&args, &manifest_vars(&root.join("kt")), &root).unwrap();
    let hasher = FileHasher::new();
    let held_across = |change: &dyn Fn()| {
        let taken = tree_guard_of(&hasher, || workspace_tree_digest(&roots, &hasher)).unwrap();
        change();
        taken.held()
    };
    let made = |path: &str| std::fs::create_dir_all(root.join(path)).unwrap();
    // A coarse directory clock could leave a change in the same tick as the
    // one before it.
    let aged = |path: &str| {
        let old = filetime::FileTime::from_unix_time(1_000_000_000, 0);
        filetime::set_file_mtime(root.join(path), old).unwrap();
    };
    let came_and_went = |path: &str| {
        write_file(&root.join(path), "");
        std::fs::remove_file(root.join(path)).unwrap();
    };

    aged("");
    assert!(held_across(&|| made("test-results")), "made at the root");
    aged("kt");
    assert!(
        held_across(&|| made("kt/test-results/run")),
        "made below it"
    );
    assert!(
        held_across(&|| made("test-results/again")),
        "made inside one"
    );
    // Keep the original outside the workspace until after the check. Deleting
    // it first can recycle its inode within the same creation-time tick.
    aged("kt");
    if cfg!(unix) || root.metadata().unwrap().created().is_ok() {
        #[cfg(windows)]
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            held_across(&|| {
                std::fs::rename(root.join("kt/test-results"), dir.path().join("previous")).unwrap();
                made("kt/test-results");
            }),
            "remade"
        );
    }
    let renamed = || std::fs::rename(root.join("test-results"), root.join("report")).unwrap();
    assert!(held_across(&renamed), "renamed");

    #[cfg(unix)]
    {
        made("kt/empty");
        let old = dir.path().join("old-parent");
        assert!(!held_across(&|| {
            std::fs::rename(root.join("kt/empty"), &old).unwrap();
            made("kt/empty/report");
        }));
    }

    assert!(!held_across(&|| made("kt/assets")), "a new directory");
    assert!(
        !held_across(&|| std::fs::remove_dir(root.join("kt/assets")).unwrap()),
        "a removed directory"
    );
    assert!(
        !held_across(&|| write_file(&root.join("kt/src/lib.rs"), "pub fn bb() {}\n")),
        "a rewritten source"
    );
    aged("");
    assert!(
        !held_across(&|| came_and_went("gone.txt")),
        "a name that came and went"
    );
    aged("kt");
    assert!(
        !held_across(&|| {
            made("kt/test-results/more");
            came_and_went("kt/gone.txt");
        }),
        "a write inside a left-out directory excuses nothing"
    );
}

/// The guard leaves out the target directory and `.git` at the workspace
/// root only. Entries with those names deeper in the tree still count, in
/// the digest and in the stat walk behind the guard.
#[test]
fn a_skipped_path_leaves_out_only_itself_not_its_name_elsewhere() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    write_file(&root.join("Cargo.toml"), "[workspace]\n");
    write_file(&root.join("target/debug/libx.rlib"), "");
    write_file(&root.join(".git/HEAD"), "ref");
    write_file(&root.join("assets/target/a.txt"), "");
    write_file(&root.join("vendor/.git/HEAD"), "");
    let canonical_root = root.canonicalize().unwrap();
    let roots = WorkspaceRoots {
        root: root.clone(),
        cwd: String::new(),
        canonical_target: canonical_root.join("target"),
        canonical_root,
        target: root.join("target"),
        out_dir: None,
        vendored_package: None,
        guard_excluded: Vec::new(),
        guard_max_entries: CRATE_TREE_MAX_ENTRIES,
    };
    let hasher = FileHasher::new();
    for nested in ["assets/target/b.txt", "vendor/.git/index"] {
        let taken = tree_guard_of(&hasher, || workspace_tree_digest(&roots, &hasher)).unwrap();
        write_file(&root.join(nested), "x");
        assert!(!taken.held(), "{nested}");
        assert_ne!(
            workspace_tree_digest(&roots, &hasher).unwrap(),
            taken.digest,
            "{nested}"
        );
    }
}

/// A closure that names a file in a left-out directory keeps no guard: a
/// macro listing that directory could find a new file the guard never sees.
#[test]
fn a_closure_reading_a_guard_excluded_directory_keeps_no_guard() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    for file in [
        "kt/src/lib.rs",
        "node_modules/x/a.js",
        "web/Node_Modules/y.js",
    ] {
        write_file(&root.join(file), "");
    }
    let canonical_root = root.canonicalize().unwrap();
    let mut roots = WorkspaceRoots {
        root: root.clone(),
        cwd: String::new(),
        canonical_target: canonical_root.join("target"),
        canonical_root,
        target: root.join("target"),
        out_dir: None,
        vendored_package: None,
        guard_excluded: Vec::new(),
        guard_max_entries: CRATE_TREE_MAX_ENTRIES,
    };
    let sources = |files: &[&str]| files.iter().map(|file| root.join(file)).collect::<Vec<_>>();
    let lib = sources(&["kt/src/lib.rs"]);
    let bundled = sources(&["kt/src/lib.rs", "node_modules/x/a.js"]);
    let other_case = sources(&["kt/src/lib.rs", "web/Node_Modules/y.js"]);
    assert!(guard_covers(&bundled, &roots));
    assert!(guard_covers(&other_case, &roots));
    roots.guard_excluded = vec!["node_modules".into()];
    assert!(guard_covers(&lib, &roots));
    assert!(!guard_covers(&bundled, &roots));
    assert!(
        !guard_covers(&other_case, &roots),
        "a case-insensitive filesystem"
    );
}

/// The setting is used only when every entry is one directory name; anything
/// else leaves the whole tree under the guard.
#[test]
fn guard_exclude_accepts_only_plain_directory_names() {
    let dir = tempfile::tempdir().unwrap();
    let excluded = |config: &str| {
        std::fs::write(dir.path().join(".kache.toml"), config).unwrap();
        workspace_guard_excluded(dir.path())
    };
    assert_eq!(
        excluded(
            "[cache]\nlocal_max_size = \"1GiB\"\n[workspace]\nguard_exclude = [\"node_modules\", \".vite-hooks\"]\n"
        ),
        vec![
            std::ffi::OsString::from("node_modules"),
            ".vite-hooks".into()
        ]
    );
    for config in [
        "[workspace]\nguard_exclude = [\"node_modules\", \"web/node_modules\"]\n",
        "[workspace]\nguard_exclude = [\"..\"]\n",
        "[workspace]\nguard_exclude = [\".\"]\n",
        "[workspace]\nguard_exclude = [\"\"]\n",
        "[workspace]\nguard_exclude = [\"a\\\\b\"]\n",
        "[workspace]\nguard_exclude = \"node_modules\"\n",
        "[workspace\n",
        "",
    ] {
        assert!(excluded(config).is_empty(), "{config}");
    }
    std::fs::remove_file(dir.path().join(".kache.toml")).unwrap();
    assert!(workspace_guard_excluded(dir.path()).is_empty());
}

/// A workspace past the guard's entry budget gets no guard, and
/// `[workspace] guard_max_entries` sets the budget.
#[test]
fn guard_max_entries_sets_the_workspace_guard_budget() {
    let dir = tempfile::tempdir().unwrap();
    let (root, args) = workspace_invocation(dir.path(), "w", "kt");
    for module in 0..8 {
        write_file(&root.join(format!("kt/src/m{module}.rs")), "");
    }
    let roots = || workspace_roots_in(&args, &manifest_vars(&root.join("kt")), &root).unwrap();
    let hasher = FileHasher::new();
    assert_eq!(roots().guard_max_entries, CRATE_TREE_MAX_ENTRIES);
    assert!(workspace_tree_digest(&roots(), &hasher).is_some());

    // Twelve entries: `Cargo.toml`, `.kache.toml`, `kt`, `kt/src` and the
    // eight modules. The target directory is left out.
    write_file(
        &root.join(".kache.toml"),
        "[workspace]\nguard_max_entries = 11\n",
    );
    assert_eq!(roots().guard_max_entries, 11);
    assert!(
        workspace_tree_digest(&roots(), &hasher).is_none(),
        "one entry past the budget"
    );
    write_file(
        &root.join(".kache.toml"),
        "[workspace]\nguard_max_entries = 12\n",
    );
    assert_eq!(roots().guard_max_entries, 12);
    assert!(workspace_tree_digest(&roots(), &hasher).is_some());
}

/// `guard_max_entries` is used only when it is a positive whole number;
/// anything else leaves the default. It does not depend on `guard_exclude`
/// being valid, nor the other way round.
#[test]
fn guard_max_entries_accepts_only_a_positive_whole_number() {
    let dir = tempfile::tempdir().unwrap();
    let budget = |config: &str| {
        std::fs::write(dir.path().join(".kache.toml"), config).unwrap();
        workspace_guard_max_entries(
            dir.path(),
            workspace_guard_settings(dir.path()).guard_max_entries,
        )
    };
    assert_eq!(
        budget("[workspace]\nguard_exclude = 1\nguard_max_entries = 37\n"),
        37
    );
    assert!(workspace_guard_excluded(dir.path()).is_empty());
    assert_eq!(
        budget("[workspace]\nguard_exclude = ['build']\nguard_max_entries = 42\n"),
        42
    );
    assert_eq!(workspace_guard_excluded(dir.path()), ["build"]);
    assert_eq!(budget("[workspace]\nguard_max_entries = 50000\n"), 50_000);
    assert_eq!(budget("[workspace]\nguard_max_entries = 1\n"), 1);
    for config in [
        "[workspace]\nguard_max_entries = 0\n",
        "[workspace]\nguard_max_entries = -1\n",
        "[workspace]\nguard_max_entries = 1.5\n",
        "[workspace]\nguard_max_entries = \"50000\"\n",
        "[workspace]\nguard_exclude = [\"node_modules\"]\n",
        "guard_max_entries = 50000\n",
        "workspace = 50000\n",
        "[workspace\n",
        "",
    ] {
        assert_eq!(budget(config), CRATE_TREE_MAX_ENTRIES, "{config}");
    }
    assert_eq!(
        budget("[workspace]\nguard_exclude = [\"web/node_modules\"]\nguard_max_entries = 50000\n"),
        50_000
    );
    assert_eq!(
        budget("[workspace]\nguard_exclude = [\"node_modules\"]\nguard_max_entries = \"many\"\n"),
        CRATE_TREE_MAX_ENTRIES
    );
    assert_eq!(workspace_guard_excluded(dir.path()), ["node_modules"]);
    std::fs::remove_file(dir.path().join(".kache.toml")).unwrap();
    assert_eq!(
        workspace_guard_max_entries(
            dir.path(),
            workspace_guard_settings(dir.path()).guard_max_entries
        ),
        CRATE_TREE_MAX_ENTRIES
    );
}

#[test]
fn a_vendored_package_is_guarded_by_itself_not_the_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    let write = |path: &str, content: &str| {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    };
    write("Cargo.toml", "[workspace]\n");
    write("third_party/rust/foo/.cargo-checksum.json", "{}");
    write("third_party/rust/foo/src/lib.rs", "pub fn a() {}\n");
    write("target/debug/build/foo-1/out/gen.rs", "// gen\n");
    let mut roots = WorkspaceRoots {
        root: root.clone(),
        cwd: String::new(),
        canonical_root: root.canonicalize().unwrap(),
        target: root.join("target"),
        canonical_target: root.join("target").canonicalize().unwrap(),
        out_dir: Some(root.join("target/debug/build/foo-1/out")),
        vendored_package: Some(root.join("third_party/rust/foo")),
        guard_excluded: Vec::new(),
        guard_max_entries: CRATE_TREE_MAX_ENTRIES,
    };
    let hasher = FileHasher::new();
    let digest = |roots: &WorkspaceRoots| workspace_tree_digest(roots, &hasher).unwrap();
    let baseline = digest(&roots);

    write("docs/new.md", "new");
    write("third_party/rust/bar/src/lib.rs", "other package");
    assert_eq!(
        digest(&roots),
        baseline,
        "sibling packages and the rest of the tree do not count"
    );
    write(".git", "gitdir: /elsewhere/.git/worktrees/w");
    assert_eq!(
        digest(&roots),
        baseline,
        "a worktree's .git file differs between checkouts"
    );
    std::fs::remove_file(root.join(".git")).unwrap();
    for found_on_the_way_up in [".env", ".sqlx/query.json", "third_party/.config/x"] {
        write(found_on_the_way_up, "x");
        assert_ne!(digest(&roots), baseline, "{found_on_the_way_up}");
        std::fs::remove_file(root.join(found_on_the_way_up)).unwrap();
    }
    std::fs::remove_dir_all(root.join(".sqlx")).unwrap();
    std::fs::remove_dir_all(root.join("third_party/.config")).unwrap();
    assert_eq!(digest(&roots), baseline);
    #[cfg(unix)]
    {
        write("elsewhere/env", "A=1");
        std::os::unix::fs::symlink(root.join("elsewhere/env"), root.join(".env")).unwrap();
        let linked = digest(&roots);
        assert_ne!(linked, baseline);
        write("elsewhere/env", "A=2");
        assert_ne!(digest(&roots), linked, "what a read through the link finds");
        std::fs::remove_file(root.join(".env")).unwrap();
        assert_eq!(digest(&roots), baseline);
    }
    write("third_party/rust/foo/src/lib.rs", "pub fn b() {}\n");
    assert_ne!(digest(&roots), baseline, "the package's content");
    write("third_party/rust/foo/src/lib.rs", "pub fn a() {}\n");
    assert_eq!(digest(&roots), baseline);
    write("target/debug/build/foo-1/out/gen.rs", "// other\n");
    assert_ne!(digest(&roots), baseline, "OUT_DIR");

    let vendored = digest(&roots);
    roots.vendored_package = None;
    assert_ne!(digest(&roots), vendored, "not the workspace digest");
}

/// A vendored unit's guard walks the files at the top of each directory
/// between the package and the workspace root, which its digest reads, and
/// each such directory's own times, but not what the directories beside the
/// package hold.
#[test]
fn a_vendored_guard_moves_with_a_file_at_the_top_of_an_ancestor() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    write_file(&root.join("Cargo.toml"), "[workspace]\n");
    write_file(&root.join(".env"), "A=1");
    write_file(&root.join("docs/a.md"), "");
    write_file(
        &root.join("third_party/rust/foo/.cargo-checksum.json"),
        "{}",
    );
    write_file(&root.join("third_party/rust/foo/src/lib.rs"), "");
    write_file(&root.join("third_party/rust/bar/src/lib.rs"), "");
    let roots = WorkspaceRoots {
        root: root.clone(),
        cwd: String::new(),
        canonical_root: root.canonicalize().unwrap(),
        target: root.join("target"),
        canonical_target: root.join("target"),
        out_dir: None,
        vendored_package: Some(root.join("third_party/rust/foo")),
        guard_excluded: Vec::new(),
        guard_max_entries: CRATE_TREE_MAX_ENTRIES,
    };
    // Old times, so a name added beside the package moves them on any clock.
    let old = filetime::FileTime::from_unix_time(1_000_000_000, 0);
    for directory in [
        root.clone(),
        root.join("third_party"),
        root.join("third_party/rust"),
    ] {
        filetime::set_file_mtime(directory, old).unwrap();
    }
    let hasher = FileHasher::new();
    let taken = tree_guard_of(&hasher, || workspace_tree_digest(&roots, &hasher)).unwrap();
    assert!(taken.held());
    write_file(&root.join("docs/b.md"), "");
    write_file(&root.join("third_party/rust/bar/src/more.rs"), "");
    assert!(taken.held(), "the rest of the tree");
    write_file(&root.join(".env"), "A=12");
    assert!(!taken.held(), "a file at the top of the workspace");
    let taken = tree_guard_of(&hasher, || workspace_tree_digest(&roots, &hasher)).unwrap();
    write_file(&root.join("third_party/rust/baz/src/lib.rs"), "");
    assert!(
        !taken.held(),
        "a directory added beside the package while the unit compiles"
    );
}

/// A workspace at `root` with `third_party/rust/foo` vendored into it, and
/// the roots of a unit of that package.
fn vendored_workspace(root: &Path) -> WorkspaceRoots {
    write_file(&root.join("Cargo.toml"), "[workspace]\n");
    write_file(
        &root.join("third_party/rust/foo/.cargo-checksum.json"),
        "{}",
    );
    write_file(&root.join("third_party/rust/foo/src/lib.rs"), "");
    WorkspaceRoots {
        root: root.to_path_buf(),
        cwd: String::new(),
        canonical_root: root.canonicalize().unwrap(),
        target: root.join("target"),
        canonical_target: root.join("target"),
        out_dir: None,
        vendored_package: Some(root.join("third_party/rust/foo")),
        guard_excluded: Vec::new(),
        guard_max_entries: CRATE_TREE_MAX_ENTRIES,
    }
}

/// A vendored unit's guard reads the dot-directories at the top of each
/// ancestor, but not Kache's own cache there: it changes while units build.
#[test]
fn a_vendored_guard_leaves_out_kaches_cache_at_an_ancestor() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    let roots = vendored_workspace(&root);
    let cache = root.join(".kache");
    write_file(&cache.join("index.db"), "a");
    let hasher = FileHasher::new().with_own_dirs([cache.clone()]);
    let taken = tree_guard_of(&hasher, || workspace_tree_digest(&roots, &hasher)).unwrap();
    write_file(&cache.join("index.db"), "ab");
    assert!(taken.held(), "the store moved");
    let again = tree_guard_of(&hasher, || workspace_tree_digest(&roots, &hasher)).unwrap();
    assert_eq!(again.digest, taken.digest);
    let counted = FileHasher::new();
    let before = workspace_tree_digest(&roots, &counted).unwrap();
    write_file(&cache.join("index.db"), "abc");
    assert_ne!(
        workspace_tree_digest(&roots, &counted).unwrap(),
        before,
        "another dot-directory there counts"
    );
}

/// A file or dot-directory that came and went at the top of an ancestor
/// while the unit compiled leaves the digest as it was, so a record could
/// pair that digest with output a macro made from it. The ancestor's own
/// times show it.
#[test]
fn a_vendored_guard_moves_with_a_name_that_came_and_went_at_an_ancestor() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    let roots = vendored_workspace(&root);
    let hasher = FileHasher::new();
    let old = filetime::FileTime::from_unix_time(1_000_000_000, 0);
    for (name, directory) in [(".env", None), (".sqlx/query.json", Some(".sqlx"))] {
        filetime::set_file_mtime(&root, old).unwrap();
        let taken = tree_guard_of(&hasher, || workspace_tree_digest(&roots, &hasher)).unwrap();
        write_file(&root.join(name), "x");
        std::fs::remove_file(root.join(name)).unwrap();
        if let Some(directory) = directory {
            std::fs::remove_dir(root.join(directory)).unwrap();
        }
        assert_eq!(
            workspace_tree_digest(&roots, &hasher).as_deref(),
            Some(taken.digest.as_str()),
            "{name} left nothing to digest"
        );
        assert!(!taken.held(), "{name} came and went");
    }
}

/// A vendored guard lists the top of an ancestor after stamping it. Listed
/// before, a name that appeared between the two would be in the stamp and
/// not in the digest, and once it was gone the digest would match again.
#[test]
fn a_vendored_guard_digests_what_its_ancestor_stamp_saw() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    let roots = vendored_workspace(&root);
    let hasher = FileHasher::new();
    let ancestor = root.clone();
    let mut pending = true;
    set_before_stamp(Some(Box::new(move |path: &Path| {
        if pending && path == ancestor {
            pending = false;
            std::fs::write(ancestor.join(".env"), "A=1").unwrap();
        }
    })));
    let taken = tree_guard_of(&hasher, || workspace_tree_digest(&roots, &hasher));
    set_before_stamp(None);
    let taken = taken.unwrap();
    assert!(
        root.join(".env").exists(),
        "the name appeared before the stamp"
    );
    assert!(taken.held());
    assert_eq!(
        workspace_tree_digest(&roots, &hasher).as_deref(),
        Some(taken.digest.as_str()),
        "the digest holds the name its stamp saw"
    );
}

/// A file at the top of an ancestor that the build cannot read counts as
/// unreadable in a vendored unit's guard, as it does in the workspace guard.
#[cfg(unix)]
#[test]
fn a_vendored_guard_counts_an_unreadable_ancestor_file_as_unreadable() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    write_file(&root.join("Cargo.toml"), "[workspace]\n");
    write_file(&root.join(".env"), "A=1");
    write_file(
        &root.join("third_party/rust/foo/.cargo-checksum.json"),
        "{}",
    );
    write_file(&root.join("third_party/rust/foo/src/lib.rs"), "");
    let roots = WorkspaceRoots {
        root: root.clone(),
        cwd: String::new(),
        canonical_root: root.canonicalize().unwrap(),
        target: root.join("target"),
        canonical_target: root.join("target"),
        out_dir: None,
        vendored_package: Some(root.join("third_party/rust/foo")),
        guard_excluded: Vec::new(),
        guard_max_entries: CRATE_TREE_MAX_ENTRIES,
    };
    let hasher = FileHasher::new();
    let readable = workspace_tree_digest(&roots, &hasher).unwrap();
    let env = root.join(".env");
    struct Readable(PathBuf);
    impl Drop for Readable {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o644));
        }
    }
    let _env = Readable(env.clone());
    std::fs::set_permissions(&env, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read(&env).is_ok() {
        eprintln!("skipped: this user reads past permissions");
        return;
    }
    let unreadable = workspace_tree_digest(&roots, &hasher).expect("a file it cannot read");
    assert_ne!(unreadable, readable);
}

#[test]
fn same_dir_is_equal_spelling_or_one_place() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    assert!(
        same_dir(&missing, &missing),
        "spelled the same, even if absent"
    );
    assert!(!same_dir(&missing, &dir.path().join("other")));
    let real = dir.path().join("real");
    std::fs::create_dir(&real).unwrap();
    #[cfg(unix)]
    {
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert!(same_dir(&link, &real), "the same place by another spelling");
    }
}

#[test]
fn a_vendored_source_is_what_cargo_says_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let (root, relative) = workspace_invocation(dir.path(), "a", "kt");
    let package = root.join("kt");
    let vars = manifest_vars(&package);
    std::fs::write(package.join(".cargo-checksum.json"), "{}").unwrap();
    // How Cargo invokes rustc for a vendored package: an absolute source,
    // run from the package, lints capped.
    let mut vendored = relative.clone();
    vendored.source_file = Some(package.join("src/lib.rs"));
    vendored.outcome_lint_flags = vec!["--cap-lints".into(), "allow".into()];
    let vendored_package = |args: &RustcArgs, cwd: &Path| {
        workspace_roots_in(args, &vars, cwd)
            .unwrap()
            .vendored_package
    };
    assert_eq!(vendored_package(&vendored, &package), Some(package.clone()));

    let mut member = vendored.clone();
    member.source_file = relative.source_file.clone();
    assert_eq!(
        vendored_package(&member, &root),
        None,
        "a path package inside the workspace, however its lints are capped"
    );
    assert_eq!(
        vendored_package(&vendored, &root),
        None,
        "run from the workspace root"
    );
    let mut uncapped = vendored.clone();
    uncapped.outcome_lint_flags = vec!["--cap-lints".into(), "warn".into()];
    assert_eq!(
        vendored_package(&uncapped, &package),
        None,
        "not capped by Cargo"
    );
    let mut escaping = vendored.clone();
    escaping.source_file = Some(dir.path().join("elsewhere/lib.rs"));
    assert_eq!(
        vendored_package(&escaping, &package),
        None,
        "a source outside the package, as a `[lib] path` can name"
    );
    std::fs::remove_file(package.join(".cargo-checksum.json")).unwrap();
    assert_eq!(
        vendored_package(&vendored, &package),
        None,
        "no checksum file"
    );
}

#[test]
fn the_workspace_guard_gives_up_past_its_entry_budget() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("w");
    std::fs::create_dir_all(root.join("target")).unwrap();
    for name in ["a", "b", "c"] {
        std::fs::write(root.join(name), name).unwrap();
    }
    let roots = WorkspaceRoots {
        root: root.clone(),
        cwd: String::new(),
        canonical_root: root.clone(),
        target: root.join("target"),
        canonical_target: root.join("target"),
        out_dir: None,
        vendored_package: None,
        guard_excluded: Vec::new(),
        guard_max_entries: CRATE_TREE_MAX_ENTRIES,
    };
    let hasher = FileHasher::new();
    // Three files; `target` is skipped before it is counted.
    assert!(workspace_tree_digest_within(&roots, &hasher, 3).is_some());
    assert!(workspace_tree_digest_within(&roots, &hasher, 2).is_none());
}

#[test]
fn a_portable_record_relocates_out_dir_and_keeps_registry_paths() {
    let dep_info = DepInfo {
        source_files: vec![
            PathBuf::from("/h/registry/src/index-1/kt-1.0.0/src/lib.rs"),
            PathBuf::from("/t/debug/build/kt-1/out\\version.expr"),
            PathBuf::from("/t/debug/build/kt-1/out/gen.rs"),
        ],
        env_deps: vec![
            (
                "OUT_DIR".to_string(),
                Some("/t/debug/build/kt-1/out".to_string()),
            ),
            ("CARGO_PKG_NAME".to_string(), Some("kt".to_string())),
        ],
    };
    assert_eq!(
        portable_prediction(&dep_info, &portable_roots_for_test(), Some("tree-1")),
        Some(portable_test_record())
    );
}

#[test]
fn a_portable_record_refuses_anything_that_could_name_another_file() {
    let roots = portable_roots_for_test();
    let lib = "/h/registry/src/index-1/kt-1.0.0/src/lib.rs";
    let generated = "/t/debug/build/kt-1/out/gen.rs";
    let portable = |sources: &[&str], env: &[(&str, &str)], tree: Option<&str>| {
        let dep_info = DepInfo {
            source_files: sources.iter().map(PathBuf::from).collect(),
            env_deps: env
                .iter()
                .map(|(name, value)| (name.to_string(), Some(value.to_string())))
                .collect(),
        };
        portable_prediction(&dep_info, &roots, tree)
    };
    assert!(portable(&[lib, generated], &[], Some("tree")).is_some());
    for (source, why) in [
        ("/t/debug/build/other-2/out/x.rs", "another unit's output"),
        (
            "/private/t/debug/build/kt-1/out/gen.rs",
            "a canonical spelling of the target",
        ),
        ("/w/src/lib.rs", "a checkout path"),
        ("src/lib.rs", "a relative path"),
        (
            "/t/debug/build/kt-1/out/../../other-2/out/x.rs",
            "a parent component that leaves OUT_DIR",
        ),
        (
            "/h/registry/src/../x.rs",
            "a parent component under the registry",
        ),
    ] {
        assert_eq!(
            portable(&[lib, generated, source], &[], Some("tree")),
            None,
            "{why}"
        );
    }
    assert_eq!(portable(&[lib, generated], &[], None), None, "no guard");
    assert_eq!(
        portable(&[lib], &[], Some("tree")),
        None,
        "nothing to relocate"
    );
    for value in ["/t/debug/deps", "/private/t/debug/build/kt-1/out"] {
        assert_eq!(
            portable(&[lib, generated], &[("X", value)], Some("tree")),
            None,
            "{value} spells the target"
        );
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let dep_info = DepInfo {
            source_files: vec![
                PathBuf::from(generated),
                PathBuf::from(std::ffi::OsStr::from_bytes(b"/h/registry/src/i/\xff.rs")),
            ],
            env_deps: Vec::new(),
        };
        assert_eq!(
            portable_prediction(&dep_info, &roots, Some("tree")),
            None,
            "a literal that is not UTF-8"
        );
    }
}

/// The relocated row follows the shared row's rule: a `..` inside the
/// package stays a literal, one inside `OUT_DIR` is relocated as spelled,
/// and one that leaves either refuses the row.
#[test]
fn a_portable_record_keeps_a_parent_path_inside_out_dir_or_the_package() {
    let roots = portable_roots_for_test();
    let readme = "/h/registry/src/index-1/kt-1.0.0/src/../README.md";
    let generated = "/t/debug/build/kt-1/out/sub/../gen.rs";
    let portable = |sources: &[&str]| {
        let dep_info = DepInfo {
            source_files: sources.iter().map(PathBuf::from).collect(),
            env_deps: Vec::new(),
        };
        portable_prediction(&dep_info, &roots, Some("tree"))
    };
    assert_eq!(
        portable(&[readme, generated]).map(|record| record.sources),
        Some(vec![
            Portable::Literal(readme.to_string()),
            Portable::OutDir("/sub/../gen.rs".to_string()),
        ])
    );
    for (source, why) in [
        (
            "/h/registry/src/index-1/kt-1.0.0/src/../../other-1.0/lib.rs",
            "leaves the package",
        ),
        ("/t/debug/build/kt-1/out/../out/gen.rs", "leaves OUT_DIR"),
    ] {
        assert_eq!(portable(&[generated, source]), None, "{why}");
    }
}

#[test]
fn a_portable_record_resolves_to_this_out_dir_byte_for_byte() {
    assert_eq!(
        portable_test_record().resolve(&Places {
            out_dir: Some("/u/debug/build/kt-1/out"),
            workspace: None,
            registry: None,
        }),
        Some(InputPrediction {
            schema: PREDICTION_SCHEMA,
            sources: vec![
                PathBuf::from("/h/registry/src/index-1/kt-1.0.0/src/lib.rs"),
                PathBuf::from("/u/debug/build/kt-1/out\\version.expr"),
                PathBuf::from("/u/debug/build/kt-1/out/gen.rs"),
            ],
            env_deps: vec![
                (
                    "OUT_DIR".to_string(),
                    Some("/u/debug/build/kt-1/out".to_string())
                ),
                ("CARGO_PKG_NAME".to_string(), Some("kt".to_string())),
            ],
            tree: Some("tree-1".to_string()),
        })
    );
}

/// Relocation replaces the prefix only; the raw env value still has to
/// agree, and the guard has to be the one the row was made with.
#[test]
fn a_relocated_record_is_checked_against_this_out_dir_and_guard() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let record = PortablePrediction {
        schema: PORTABLE_PREDICTION_SCHEMA,
        sources: vec![Portable::OutDir("/gen.rs".to_string())],
        env_deps: vec![("OUT_DIR".to_string(), Some(Portable::OutDir(String::new())))],
        tree: "tree-1".to_string(),
    };
    let check = |guard: &str, env_out_dir: &str| {
        validate_portable_prediction(
            &record,
            guard,
            &Places {
                out_dir: Some("/u/out"),
                workspace: None,
                registry: None,
            },
            |_| std::fs::metadata(file.path()).ok(),
            |_| false,
            |var| (var == "OUT_DIR").then(|| std::ffi::OsString::from(env_out_dir)),
        )
    };
    assert_eq!(
        check("tree-1", "/u/out"),
        Ok(DepInfo {
            source_files: vec![PathBuf::from("/u/out/gen.rs")],
            env_deps: vec![("OUT_DIR".to_string(), Some("/u/out".to_string()))],
        })
    );
    assert_eq!(check("tree-1", "/v/out"), Err(Rejection::EnvChanged));
    assert_eq!(check("tree-2", "/u/out"), Err(Rejection::TreeChanged));
}

/// `env_deps` as an input prediction holds them.
fn recorded_env_deps(env_deps: &[(String, Option<String>)]) -> Vec<(String, Option<String>)> {
    InputPrediction::from_dep_info(
        &DepInfo {
            source_files: vec![],
            env_deps: env_deps.to_vec(),
        },
        None,
    )
    .env_deps
}

#[test]
fn a_prediction_returns_the_current_env_values_only_when_they_match() {
    let env_deps = vec![
        ("ABSENT".to_string(), None),
        ("VALUE".to_string(), Some("hello".to_string())),
    ];
    let record = InputPrediction {
        schema: PREDICTION_SCHEMA,
        sources: vec![],
        env_deps: recorded_env_deps(&env_deps),
        tree: None,
    };
    let check = |absent: Option<&str>, value: Option<&str>| {
        validate_prediction(
            &record,
            |_| None,
            |_| false,
            |var| match var {
                "ABSENT" => absent.map(Into::into),
                _ => value.map(Into::into),
            },
        )
        .map(|dep_info| dep_info.env_deps)
    };
    assert_eq!(check(None, Some("hello")), Ok(env_deps));
    assert_eq!(check(None, Some("other")), Err(Rejection::EnvChanged));
    assert_eq!(check(None, None), Err(Rejection::EnvChanged));
    assert_eq!(check(Some(""), Some("hello")), Err(Rejection::EnvChanged));
}

#[test]
fn portable_predictions_preserve_absent_and_empty_env_values() {
    let roots = portable_roots_for_test();
    let dep_info = DepInfo {
        source_files: vec![roots.out_dir.join("gen.rs")],
        env_deps: parse_env_dep_info("# env-dep:ABSENT\n# env-dep:EMPTY=\n# env-dep:VALUE=hello\n"),
    };
    let portable = portable_prediction(&dep_info, &roots, Some("tree")).unwrap();
    let serialized = serde_json::to_string(&portable).unwrap();
    let decoded: PortablePrediction = serde_json::from_str(&serialized).unwrap();
    let resolved = decoded
        .resolve(&Places {
            out_dir: Some("/elsewhere/out"),
            workspace: None,
            registry: None,
        })
        .unwrap();
    assert_ne!(
        resolved.env_deps[0].1, resolved.env_deps[1].1,
        "a relocated record keeps ABSENT apart from EMPTY"
    );
    assert!(!serialized.contains("hello"));
    assert_eq!(resolved.env_deps, recorded_env_deps(&dep_info.env_deps));
}

#[test]
fn mentions_root_finds_raw_canonical_and_escaped_spellings() {
    let raw = Path::new("/t/target");
    let canonical = Path::new("/private/t/target");
    assert!(mentions_root(b"// built in /t/target/debug\n", &[raw]));
    assert!(
        mentions_root(
            b"x /private/t/target/y",
            &[Path::new("/nowhere"), canonical]
        ),
        "any root"
    );
    assert!(!mentions_root(b"pub fn generated() {}", &[raw, canonical]));
    let windows = Path::new("C:\\t\\target");
    assert!(mentions_root(b"C:\\t\\target\\x", &[windows]), "as-is");
    assert!(
        mentions_root(b"\"C:\\\\t\\\\target\\\\x.rs\"", &[windows]),
        "escaped in a string literal"
    );
    assert!(!mentions_root(b"C:/t/target", &[windows]));
}

#[test]
fn an_out_dir_is_relocatable_only_when_no_file_names_the_target() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target");
    let out = target.join("debug/build/kt-1/out");
    std::fs::create_dir_all(out.join("nested")).unwrap();
    std::fs::write(out.join("gen.rs"), "pub fn g() {}\n").unwrap();
    std::fs::write(out.join("nested/more.rs"), "pub fn h() {}\n").unwrap();
    let roots = [target.as_path()];
    assert!(out_dir_spells_no_root(&out, &roots));
    std::fs::write(
        out.join("nested/more.rs"),
        format!("// {}\n", target.display()),
    )
    .unwrap();
    assert!(!out_dir_spells_no_root(&out, &roots), "a nested file");
    std::fs::write(out.join("nested/more.rs"), "pub fn h() {}\n").unwrap();
    #[cfg(unix)]
    {
        let link = out.join("link.rs");
        std::os::unix::fs::symlink(target.join("elsewhere.rs"), &link).unwrap();
        assert!(!out_dir_spells_no_root(&out, &roots), "a symlink's text");
        std::fs::remove_file(link).unwrap();
    }
    assert!(out_dir_spells_no_root(&out, &roots));
    assert!(
        !out_dir_spells_no_root(&dir.path().join("absent"), &roots),
        "a directory that cannot be read"
    );
    // 3 entries so far; the cap counts every entry.
    for index in 3..OUT_DIR_TREE_MAX_ENTRIES {
        std::fs::write(out.join(format!("f{index}")), "x").unwrap();
    }
    assert!(out_dir_spells_no_root(&out, &roots), "exactly at the cap");
    std::fs::write(out.join("one-more"), "x").unwrap();
    assert!(!out_dir_spells_no_root(&out, &roots), "past the cap");
}

#[test]
fn the_out_dir_guard_follows_content_and_stops_at_its_cap() {
    let dir = tempfile::tempdir().unwrap();
    let hasher = FileHasher::new();
    let a = dir.path().join("a/out");
    let b = dir.path().join("b/out");
    for out in [&a, &b] {
        std::fs::create_dir_all(out).unwrap();
        std::fs::write(out.join("gen.rs"), "pub fn g() {}\n").unwrap();
    }
    let guard = out_dir_tree_digest(&a, &hasher).unwrap();
    assert_eq!(
        out_dir_tree_digest(&b, &hasher).as_deref(),
        Some(guard.as_str())
    );
    std::fs::write(b.join("extra.rs"), "").unwrap();
    assert_ne!(
        out_dir_tree_digest(&b, &hasher).unwrap(),
        guard,
        "a new file"
    );
    for index in 2..OUT_DIR_TREE_MAX_ENTRIES {
        std::fs::write(b.join(format!("f{index}")), "x").unwrap();
    }
    assert!(
        out_dir_tree_digest(&b, &hasher).is_some(),
        "exactly at the cap"
    );
    std::fs::write(b.join("one-more"), "x").unwrap();
    assert_eq!(out_dir_tree_digest(&b, &hasher), None, "past the cap");
}

/// A build script can put anything in `OUT_DIR`, a nested `target` or a
/// git checkout included, and a macro scanning `OUT_DIR` reads it all.
/// Both guards that cover `OUT_DIR` digest it all; only the crate
/// directory skips those names.
#[test]
fn the_out_dir_guards_cover_target_and_git_under_out_dir() {
    let dir = tempfile::tempdir().unwrap();
    let hasher = FileHasher::new();
    let package = dir.path().join("registry/src/index/kt-1.0.0");
    let out = dir.path().join("out");
    for directory in [&package, &out] {
        std::fs::create_dir_all(directory).unwrap();
        std::fs::write(directory.join("lib.rs"), "pub fn g() {}\n").unwrap();
    }
    let guards = || {
        (
            out_dir_tree_digest(&out, &hasher).unwrap(),
            crate_tree_digest_in(package.clone(), Some(out.clone()), &hasher).unwrap(),
        )
    };
    let before = guards();
    for name in ["target", ".git"] {
        std::fs::create_dir_all(package.join(name)).unwrap();
        std::fs::write(package.join(name).join("x"), "x").unwrap();
    }
    assert_eq!(guards().1, before.1, "the crate directory skips them");
    for name in ["target", ".git"] {
        let nested = out.join(name);
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(nested.join("x"), "x").unwrap();
        let after = guards();
        assert_ne!(after.0, before.0, "{name} under OUT_DIR, OUT_DIR guard");
        assert_ne!(after.1, before.1, "{name} under OUT_DIR, crate tree guard");
        std::fs::remove_dir_all(nested).unwrap();
    }
    assert_eq!(guards(), before);
}

/// A relocated row round-trips, and neither decoder accepts the other's
/// schema, whatever identity it is looked up under.
#[test]
fn a_portable_prediction_round_trips_and_no_other_decoder_reads_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    let hasher = FileHasher::persistent(&db);
    let record = portable_test_record();
    assert_eq!(hasher.portable_prediction("unit"), None);
    hasher.record_portable_prediction("unit", Some("kt"), &record);
    assert_eq!(
        FileHasher::persistent(&db).portable_prediction("unit"),
        Some(record)
    );
    assert_eq!(hasher.input_prediction("unit"), None);
    hasher.record_input_prediction(
        "plain",
        Some("kt"),
        &DepInfo {
            source_files: vec![PathBuf::from("/w/src/lib.rs")],
            env_deps: Vec::new(),
        },
        Some("tree".to_string()),
    );
    assert_eq!(hasher.portable_prediction("plain"), None);
    let cache = hasher.cache.as_ref().unwrap();
    cache
        .put_input_prediction("corrupt", PORTABLE_PREDICTION_SCHEMA, None, "not json")
        .unwrap();
    assert_eq!(hasher.portable_prediction("corrupt"), None);
    let stale = serde_json::to_string(&PortablePrediction {
        schema: PREDICTION_SCHEMA,
        ..portable_test_record()
    })
    .unwrap();
    cache
        .put_input_prediction("mismatched", PORTABLE_PREDICTION_SCHEMA, None, &stale)
        .unwrap();
    assert_eq!(hasher.portable_prediction("mismatched"), None);

    let no_db = FileHasher::new();
    no_db.record_portable_prediction("unit", None, &portable_test_record());
    assert_eq!(no_db.portable_prediction("unit"), None);
}

/// A tree the recorder wrote the relocated row from, in a temporary
/// registry: the package, and target `a` with its OUT_DIR.
fn relocatable_fixture() -> (tempfile::TempDir, PathBuf, PathBuf, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let package = dir.path().join("home/registry/src/index-1/kt-1.0.0");
    std::fs::create_dir_all(package.join("src")).unwrap();
    std::fs::write(package.join("src/lib.rs"), "include!(\"x\");\n").unwrap();
    let target = dir.path().join("a/target");
    let out = target.join("debug/build/kt-1/out");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(target.join("debug/deps")).unwrap();
    std::fs::write(out.join("gen.rs"), "pub fn g() {}\n").unwrap();
    (dir, package, target, out)
}

fn unit_args_in(package: &Path, target: &Path) -> RustcArgs {
    RustcArgs::parse(&[
        "rustc".to_string(),
        "--crate-name".to_string(),
        "kt".to_string(),
        package.join("src/lib.rs").display().to_string(),
        "--out-dir".to_string(),
        target.join("debug/deps").display().to_string(),
    ])
    .unwrap()
}

#[test]
fn a_relocatable_record_needs_a_registry_unit_and_a_clean_out_dir() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let (dir, package, target, out) = relocatable_fixture();
    let args = unit_args_in(&package, &target);
    let vars = |manifest_dir: &Path| {
        vec![
            ("CARGO_MANIFEST_DIR".into(), manifest_dir.into()),
            ("OUT_DIR".into(), out.clone().into()),
        ]
    };
    let dep_info = DepInfo {
        source_files: vec![package.join("src/lib.rs"), out.join("gen.rs")],
        env_deps: Vec::new(),
    };
    let (identity, record) =
        relocatable_record_in(&args, &dep_info, Some("tree"), vars(&package)).unwrap();
    assert_eq!(
        Some(identity),
        relocatable_prediction_identity(&args, vars(&package))
    );
    assert_eq!(
        record.sources,
        vec![
            Portable::Literal(package.join("src/lib.rs").display().to_string()),
            Portable::OutDir(format!("{}gen.rs", std::path::MAIN_SEPARATOR)),
        ]
    );
    assert_eq!(
        relocatable_record_in(
            &args,
            &dep_info,
            Some("tree"),
            vars(&dir.path().join("w/kt"))
        ),
        None,
        "a workspace unit"
    );
    let canonical = std::fs::canonicalize(&target).unwrap();
    for spelled in [&target, &canonical] {
        std::fs::write(out.join("gen.rs"), format!("// {}\n", spelled.display())).unwrap();
        assert_eq!(
            relocatable_record_in(&args, &dep_info, Some("tree"), vars(&package)),
            None,
            "{} is spelled in OUT_DIR",
            spelled.display()
        );
    }
}

/// Through a symlink, the canonical target shares nothing with the raw
/// spelling, so the scan has to look for it on its own.
#[cfg(unix)]
#[test]
fn an_out_dir_naming_only_the_canonical_target_is_not_relocated() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let (dir, package, _, _) = relocatable_fixture();
    let real = std::fs::canonicalize(dir.path()).unwrap().join("real");
    std::fs::create_dir_all(real.join("debug/build/kt-1/out")).unwrap();
    std::fs::create_dir_all(real.join("debug/deps")).unwrap();
    let target = dir.path().join("b/target");
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&real, &target).unwrap();
    let out = target.join("debug/build/kt-1/out");
    let args = unit_args_in(&package, &target);
    let vars = || {
        vec![
            ("CARGO_MANIFEST_DIR".into(), package.clone().into()),
            ("OUT_DIR".into(), out.clone().into()),
        ]
    };
    let dep_info = DepInfo {
        source_files: vec![package.join("src/lib.rs"), out.join("gen.rs")],
        env_deps: Vec::new(),
    };
    std::fs::write(out.join("gen.rs"), "pub fn g() {}\n").unwrap();
    assert!(relocatable_record_in(&args, &dep_info, Some("tree"), vars()).is_some());

    let content = format!("// {}\n", real.display());
    assert!(!mentions_root(content.as_bytes(), &[&target]));
    std::fs::write(out.join("gen.rs"), content).unwrap();
    assert_eq!(
        relocatable_record_in(&args, &dep_info, Some("tree"), vars()),
        None
    );
}

/// A workspace unit never reads a relocated row, even one filed under the
/// identity it would have: its package is not the same files in another
/// checkout.
#[test]
fn a_workspace_unit_never_reads_a_relocated_record() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let package = dir.path().join("w/kt");
    std::fs::create_dir_all(package.join("src")).unwrap();
    std::fs::write(package.join("src/lib.rs"), "include!(\"x\");\n").unwrap();
    // A path package built from its own directory, as Cargo builds one.
    std::fs::write(package.join("Cargo.toml"), "[package]\n").unwrap();
    std::env::set_current_dir(&package).unwrap();
    let target = dir.path().join("b/target");
    let out = target.join("debug/build/kt-1/out");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::write(out.join("gen.rs"), "pub fn g() {}\n").unwrap();
    let _manifest =
        crate::config::tests::set_env_for_test("CARGO_MANIFEST_DIR", Some(package.as_os_str()));
    let _out = crate::config::tests::set_env_for_test("OUT_DIR", Some(out.as_os_str()));
    let args = unit_args_in(&package, &target);
    let hasher = FileHasher::persistent(&dir.path().join("index.db")).with_input_predictions(true);
    let shared = rustc_shared_prediction_identity(&args).unwrap();
    let would_be = format!(
        "{RELOCATABLE_PREDICTION_PREFIX}{}",
        shared.strip_prefix(SHARED_PREDICTION_PREFIX).unwrap()
    );
    let record = PortablePrediction {
        schema: PORTABLE_PREDICTION_SCHEMA,
        sources: vec![
            Portable::Literal(package.join("src/lib.rs").display().to_string()),
            Portable::OutDir("/gen.rs".to_string()),
        ],
        env_deps: vec![("OUT_DIR".to_string(), Some(Portable::OutDir(String::new())))],
        tree: out_dir_tree_digest(&out, &hasher).unwrap(),
    };
    hasher.record_portable_prediction(&would_be, Some("kt"), &record);
    assert_eq!(
        predicted_key_inputs(&args, &hasher, &mut None),
        Err(Rejection::NoRecord)
    );
}

/// After this checkout's row and the shared one miss, a registry unit
/// reads the relocated row under its OUT_DIR guard, and reports that guard
/// before the lookup so the record it makes carries it.
#[test]
fn a_registry_unit_reads_a_relocated_record_under_its_out_dir_guard() {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let (dir, package, _, _) = relocatable_fixture();
    let target = dir.path().join("b/target");
    let out = target.join("debug/build/kt-1/out");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::write(out.join("gen.rs"), "pub fn g() {}\n").unwrap();
    let _manifest =
        crate::config::tests::set_env_for_test("CARGO_MANIFEST_DIR", Some(package.as_os_str()));
    let _out = crate::config::tests::set_env_for_test("OUT_DIR", Some(out.as_os_str()));
    let args = unit_args_in(&package, &target);
    let hasher = FileHasher::persistent(&dir.path().join("index.db")).with_input_predictions(true);
    let guard = out_dir_tree_digest(&out, &hasher).unwrap();

    let mut tree = None;
    assert_eq!(
        predicted_key_inputs(&args, &hasher, &mut tree),
        Err(Rejection::NoRecord)
    );
    assert_eq!(
        tree.map(|guard| guard.digest).as_deref(),
        Some(guard.as_str()),
        "a cold build records the guard it saw before compiling"
    );

    let identity = relocatable_prediction_identity(&args, std::env::vars_os().collect()).unwrap();
    let record = PortablePrediction {
        schema: PORTABLE_PREDICTION_SCHEMA,
        sources: vec![
            Portable::Literal(package.join("src/lib.rs").display().to_string()),
            Portable::OutDir("/gen.rs".to_string()),
        ],
        env_deps: vec![("OUT_DIR".to_string(), Some(Portable::OutDir(String::new())))],
        tree: guard.clone(),
    };
    hasher.record_portable_prediction(&identity, Some("kt"), &record);
    let mut tree = None;
    let dep_info = predicted_key_inputs(&args, &hasher, &mut tree).unwrap();
    assert_eq!(
        dep_info.source_files,
        vec![package.join("src/lib.rs"), out.join("gen.rs")]
    );
    assert_eq!(
        dep_info.env_deps,
        vec![("OUT_DIR".to_string(), Some(out.display().to_string()))]
    );
    assert_eq!(tree.map(|guard| guard.digest), Some(guard));

    std::fs::write(out.join("extra.rs"), "").unwrap();
    assert_eq!(
        predicted_key_inputs(&args, &hasher, &mut None),
        Err(Rejection::TreeChanged),
        "a file added under OUT_DIR changes the guard"
    );
}

/// An aliased `OUT_DIR` (see `out_dir_alias`) is one path outside every
/// target directory, so the shared identity keeps it as it is. Two target
/// directories that alias the unit read one shared row, and a build with
/// its own `OUT_DIR` never reads that row.
///
/// With `macro_dep` the unit links a proc macro, so the row is read under
/// the crate tree guard, and the guard digests the alias as the unit's
/// `OUT_DIR`.
fn an_aliased_out_dir_takes_the_shared_row(macro_dep: bool) {
    let _lock = key_test_lock();
    if get_rustc_version(Path::new("rustc")).is_err() {
        return;
    }
    let (dir, package, target_a, _) = relocatable_fixture();
    let target_b = dir.path().join("b/target");
    let own_out_dir = target_b.join("debug/build/kt-1/out");
    std::fs::create_dir_all(&own_out_dir).unwrap();
    std::fs::create_dir_all(target_b.join("debug/deps")).unwrap();
    let alias = dir
        .path()
        .join("cache/out-dirs/v1/d/kt-0123456789abcdef/out");
    std::fs::create_dir_all(&alias).unwrap();
    let vars = |out_dir: &Path| {
        vec![
            ("CARGO_MANIFEST_DIR".into(), package.clone().into()),
            ("OUT_DIR".into(), out_dir.into()),
        ]
    };
    let debug_dir = alias.join("debug");
    let alias_env = client_invocation(
        &package,
        &[
            ("CARGO_MANIFEST_DIR", Some(package.as_os_str())),
            ("OUT_DIR", Some(alias.as_os_str())),
            ("DEBUG_OUTPUT_DIR", Some(debug_dir.as_os_str())),
        ],
    );
    let args_in = |target: &Path| {
        let deps = target.join("debug/deps");
        let mut argv = vec![
            "rustc".to_string(),
            "--crate-name".to_string(),
            "kt".to_string(),
            package.join("src/lib.rs").display().to_string(),
            "--out-dir".to_string(),
            deps.display().to_string(),
        ];
        if macro_dep {
            argv.push("--extern".to_string());
            argv.push(format!("pm={}", deps.join("libpm-1.so").display()));
        }
        RustcArgs::parse_for(&argv, &alias_env).unwrap()
    };
    let args_a = args_in(&target_a);
    let args_b = args_in(&target_b);
    assert_eq!(has_dylib_extern(&args_a.externs), macro_dep);
    let shared = |args: &RustcArgs, out_dir: &Path| {
        rustc_shared_prediction_identity_in(args, vars(out_dir)).unwrap()
    };
    assert_eq!(shared(&args_a, &alias), shared(&args_b, &alias));
    assert_ne!(shared(&args_b, &alias), shared(&args_b, &own_out_dir));

    let dep_info = DepInfo {
        source_files: vec![package.join("src/lib.rs")],
        env_deps: vec![
            ("OUT_DIR".to_string(), Some(alias.display().to_string())),
            (
                "DEBUG_OUTPUT_DIR".to_string(),
                Some(debug_dir.display().to_string()),
            ),
        ],
    };
    for args in [&args_a, &args_b] {
        assert!(shared_prediction_can_record_in(
            args,
            &dep_info,
            Some(&package)
        ));
    }

    let hasher = FileHasher::persistent(&dir.path().join("index.db"))
        .with_invocation_env(&alias_env)
        .with_input_predictions(true);
    let tree = macro_dep.then(|| crate_tree_digest(&hasher).unwrap());
    let identity = rustc_shared_prediction_identity(&args_a).unwrap();
    hasher.record_input_prediction(&identity, Some("kt"), &dep_info, tree);
    assert_eq!(
        predicted_key_inputs(&args_b, &hasher, &mut None),
        Ok(dep_info)
    );

    if macro_dep {
        std::fs::write(alias.join("stray.rs"), "").unwrap();
        assert_eq!(
            predicted_key_inputs(&args_b, &hasher, &mut None),
            Err(Rejection::TreeChanged),
            "the tree guard reads the alias as OUT_DIR"
        );
        std::fs::remove_file(alias.join("stray.rs")).unwrap();
    }

    let own_env = client_invocation(
        &package,
        &[
            ("CARGO_MANIFEST_DIR", Some(package.as_os_str())),
            ("OUT_DIR", Some(own_out_dir.as_os_str())),
            ("DEBUG_OUTPUT_DIR", Some(debug_dir.as_os_str())),
        ],
    );
    let args_b = reparse_for_client(&args_b, &own_env);
    let hasher = FileHasher::persistent(&dir.path().join("index.db"))
        .with_invocation_env(&own_env)
        .with_input_predictions(true);
    assert_eq!(
        predicted_key_inputs(&args_b, &hasher, &mut None),
        Err(Rejection::NoRecord),
        "a build with its own OUT_DIR has another identity"
    );
}

#[test]
fn an_aliased_out_dir_takes_the_shared_row_without_a_macro_dependency() {
    an_aliased_out_dir_takes_the_shared_row(false);
}

#[test]
fn an_aliased_out_dir_takes_the_shared_row_under_the_tree_guard() {
    an_aliased_out_dir_takes_the_shared_row(true);
}

/// What is written has to be exactly what comes back, or a prediction
/// would reproduce a different `sources` group than the pre-pass did.
#[test]
fn input_prediction_round_trips_through_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    let dep_info = DepInfo {
        source_files: vec![
            PathBuf::from("/w/src/lib.rs"),
            PathBuf::from("/w/src/generated.rs"),
        ],
        env_deps: vec![("OUT_DIR".to_string(), Some("/target/build/out".to_string()))],
    };

    let hasher = FileHasher::persistent(&db);
    assert!(hasher.supports_input_predictions());
    assert_eq!(
        hasher.input_prediction("unit"),
        None,
        "an identity never recorded has no prediction"
    );
    hasher.record_input_prediction("unit", Some("demo"), &dep_info, None);

    let record = FileHasher::persistent(&db)
        .input_prediction("unit")
        .expect("the recorded closure must survive a new process");
    assert_eq!(record.schema, PREDICTION_SCHEMA);
    assert_eq!(record.sources, dep_info.source_files);
    assert_eq!(record.env_deps, dep_info.env_deps);

    // Re-recording replaces rather than accumulates.
    let narrower = DepInfo {
        source_files: vec![PathBuf::from("/w/src/lib.rs")],
        env_deps: Vec::new(),
    };
    FileHasher::persistent(&db).record_input_prediction(
        "unit",
        Some("demo"),
        &narrower,
        Some("tree-digest".to_string()),
    );
    let record = FileHasher::persistent(&db)
        .input_prediction("unit")
        .unwrap();
    assert_eq!(record.sources, narrower.source_files);
    assert!(record.env_deps.is_empty());
    assert_eq!(record.tree.as_deref(), Some("tree-digest"));
}

/// The tree guard: a record for a proc-macro-dependent unit is only usable
/// while the crate's files are exactly what they were, wherever the tree
/// lives.
#[test]
fn crate_tree_digest_tracks_content_names_and_exclusions() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("registry/src/index-abc/pkg-1.0.0");
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/lib.rs"), "pub fn a() {}\n").unwrap();
    std::fs::write(root.join("Cargo.toml"), "[package]\n").unwrap();
    let env = client_invocation(
        dir.path(),
        &[
            ("CARGO_MANIFEST_DIR", Some(root.as_os_str())),
            ("OUT_DIR", None),
        ],
    );
    let hasher = FileHasher::new().with_invocation_env(&env);
    let baseline = crate_tree_digest(&hasher).unwrap();

    std::fs::write(root.join("src/lib.rs"), "pub fn b() {}\n").unwrap();
    assert_ne!(crate_tree_digest(&hasher).unwrap(), baseline, "content");
    std::fs::write(root.join("src/lib.rs"), "pub fn a() {}\n").unwrap();
    assert_eq!(
        crate_tree_digest(&hasher).unwrap(),
        baseline,
        "restored content"
    );

    std::fs::write(root.join("src/extra.txt"), "x").unwrap();
    assert_ne!(crate_tree_digest(&hasher).unwrap(), baseline, "a new file");
    std::fs::remove_file(root.join("src/extra.txt")).unwrap();

    std::fs::create_dir_all(root.join("target/debug")).unwrap();
    std::fs::write(root.join("target/debug/x"), "x").unwrap();
    std::fs::create_dir_all(root.join(".git")).unwrap();
    std::fs::write(root.join(".git/HEAD"), "ref").unwrap();
    assert_eq!(
        crate_tree_digest(&hasher).unwrap(),
        baseline,
        "build and git dirs"
    );

    // The same tree elsewhere digests the same: the guard follows content.
    let copy = dir.path().join("other/registry/src/index-def/pkg-1.0.0");
    std::fs::create_dir_all(copy.join("src")).unwrap();
    std::fs::write(copy.join("src/lib.rs"), "pub fn a() {}\n").unwrap();
    std::fs::write(copy.join("Cargo.toml"), "[package]\n").unwrap();
    let copy_env = client_invocation(
        dir.path(),
        &[
            ("CARGO_MANIFEST_DIR", Some(copy.as_os_str())),
            ("OUT_DIR", None),
        ],
    );
    let hasher = FileHasher::new().with_invocation_env(&copy_env);
    assert_eq!(
        crate_tree_digest(&hasher).unwrap(),
        baseline,
        "relocated tree"
    );
    let workspace = dir.path().join("workspace/member");
    std::fs::create_dir_all(workspace.join("src")).unwrap();
    let workspace_env = client_invocation(
        dir.path(),
        &[
            ("CARGO_MANIFEST_DIR", Some(workspace.as_os_str())),
            ("OUT_DIR", None),
        ],
    );
    let hasher = FileHasher::new().with_invocation_env(&workspace_env);
    assert!(
        crate_tree_digest(&hasher).is_none(),
        "a workspace crate keeps the pre-pass"
    );
    let missing_env = client_invocation(
        dir.path(),
        &[("CARGO_MANIFEST_DIR", None), ("OUT_DIR", None)],
    );
    let hasher = FileHasher::new().with_invocation_env(&missing_env);
    assert!(
        crate_tree_digest(&hasher).is_none(),
        "no crate directory, no guard"
    );
}

#[test]
fn emitted_closure_keeps_the_precompile_tree_guard() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let package = dir.path().join("registry/src/index/guarded-1.0.0");
    std::fs::create_dir_all(package.join("src")).unwrap();
    let source = package.join("src/lib.rs");
    std::fs::write(&source, "pub fn v() {}\n").unwrap();
    let macro_path = dir.path().join("libmacro.so");
    std::fs::write(&macro_path, "macro artifact").unwrap();
    let out = dir.path().join("target/debug/deps");
    std::fs::create_dir_all(&out).unwrap();
    let _manifest =
        crate::config::tests::set_env_for_test("CARGO_MANIFEST_DIR", Some(package.as_os_str()));
    let _out = crate::config::tests::set_env_for_test("OUT_DIR", None);
    let args = RustcArgs::parse(&[
        "rustc".to_string(),
        "--crate-name".to_string(),
        "guarded".to_string(),
        "--crate-type=lib".to_string(),
        "--emit=dep-info,metadata".to_string(),
        source.display().to_string(),
        "--out-dir".to_string(),
        out.display().to_string(),
        "--extern".to_string(),
        format!("my_macro={}", macro_path.display()),
    ])
    .unwrap();
    let db = dir.path().join("index.db");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TABLE entries (cache_key TEXT PRIMARY KEY, crate_name TEXT NOT NULL);",
        )
        .unwrap();
    let hasher = FileHasher::persistent(&db)
        .with_input_predictions(true)
        .with_prediction_flights(Some(dir.path().join("cache")));
    let original_tree = crate_tree_digest(&hasher).unwrap();
    set_defer_discovery(true);
    let (deferred, deferred_outputs) = compute_cache_key_with_outputs(
        &args,
        &hasher,
        &PathNormalizer::empty(),
        &KeyEnv::default(),
    );
    set_defer_discovery(false);
    assert!(deferred.unwrap_err().is::<DeferredDiscovery>());
    // Let a broken handoff reach the pre-pass and fail, not self-deadlock.
    drop(hasher.take_discovery_flight());

    let closure = DepInfo {
        source_files: vec![source],
        env_deps: Vec::new(),
    };
    // A macro input changed during compilation. Recording the newer tree
    // would make the old emitted closure appear valid for those new files.
    std::fs::write(package.join("macro-input.txt"), "changed").unwrap();
    provide_dep_info(closure.clone(), deferred_outputs.tree_guard);
    let (key, outputs) = compute_cache_key_with_outputs(
        &args,
        &hasher,
        &PathNormalizer::empty(),
        &KeyEnv::default(),
    );
    key.unwrap();
    let tree = outputs.tree_guard.map(|guard| guard.digest);
    assert_eq!(tree.as_deref(), Some(original_tree.as_str()));
    let identity = rustc_prediction_identity(&args).unwrap();
    hasher.record_input_prediction(&identity, Some("guarded"), &closure, tree);
    assert_eq!(
        predicted_key_inputs(&args, &hasher, &mut None),
        Err(Rejection::TreeChanged)
    );
    std::fs::remove_file(package.join("macro-input.txt")).unwrap();
    assert_eq!(
        predicted_key_inputs(&args, &hasher, &mut None).unwrap(),
        closure
    );
    // An emitted closure without a prior guarded discovery must not
    // inherit the preceding invocation's tree.
    provide_dep_info(closure, None);
    let (key, outputs) = compute_cache_key_with_outputs(
        &args,
        &hasher,
        &PathNormalizer::empty(),
        &KeyEnv::default(),
    );
    key.unwrap();
    assert!(outputs.tree_guard.is_none());
}

/// A row this build cannot vouch for reads as absent. The cost of that is
/// one pre-pass; the cost of guessing at an unknown encoding is a key
/// derived from someone else's rules.
#[test]
fn a_prediction_from_another_schema_is_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    let hasher = FileHasher::persistent(&db);
    let cache = hasher.cache.as_ref().unwrap();

    cache
        .put_input_prediction("future", PREDICTION_SCHEMA + 1, None, "{\"anything\":1}")
        .unwrap();
    assert_eq!(hasher.input_prediction("future"), None);

    // A row whose column says the right schema but whose bytes do not
    // decode is the same answer.
    cache
        .put_input_prediction("corrupt", PREDICTION_SCHEMA, None, "not json")
        .unwrap();
    assert_eq!(hasher.input_prediction("corrupt"), None);

    // And a row whose stored schema disagrees with its own payload.
    let stale = format!(
        "{{\"schema\":{},\"sources\":[],\"env_deps\":[]}}",
        PREDICTION_SCHEMA + 1
    );
    cache
        .put_input_prediction("mismatched", PREDICTION_SCHEMA, None, &stale)
        .unwrap();
    assert_eq!(hasher.input_prediction("mismatched"), None);
}

/// A hasher with no database has nowhere to keep a record. The daemon's
/// store-free hasher is exactly this case, and it must not panic or
/// pretend to have recorded anything.
#[test]
fn recording_without_a_database_is_a_no_op() {
    let hasher = FileHasher::new();
    assert!(!hasher.supports_input_predictions());
    hasher.record_input_prediction(
        "unit",
        None,
        &DepInfo {
            source_files: vec![PathBuf::from("/w/src/lib.rs")],
            env_deps: Vec::new(),
        },
        None,
    );
    assert_eq!(hasher.input_prediction("unit"), None);
}

#[test]
fn cargo_cfg_pairs_filters_and_sorts() {
    use std::ffi::OsString;
    let pairs = cargo_cfg_pairs(
        [
            (OsString::from("CARGO_CFG_ZED"), OsString::from("1")),
            (OsString::from("PATH"), OsString::from("/usr/bin")),
            (OsString::from("CARGO_CFG_ABI"), OsString::from("eabi")),
            (OsString::from("CARGO_PKG_NAME"), OsString::from("x")),
        ]
        .into_iter(),
    );
    assert_eq!(
        pairs,
        vec![
            (OsString::from("CARGO_CFG_ABI"), OsString::from("eabi")),
            (OsString::from("CARGO_CFG_ZED"), OsString::from("1")),
        ]
    );
}

/// A non-UTF-8 variable anywhere in the environment used to panic the
/// whole key computation via `std::env::vars()`; now the unrelated
/// variable is filtered out and a `CARGO_CFG_*` pair survives with its
/// exact bytes.
#[cfg(unix)]
#[test]
fn cargo_cfg_pairs_tolerates_non_utf8_environments() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    let invalid = OsString::from_vec(vec![b'a', 0xff, b'b']);
    let pairs = cargo_cfg_pairs(
        [
            (OsString::from_vec(vec![0xff, 0xfe]), invalid.clone()),
            (OsString::from("CARGO_CFG_RAW"), invalid.clone()),
        ]
        .into_iter(),
    );
    assert_eq!(pairs, vec![(OsString::from("CARGO_CFG_RAW"), invalid)]);
}

/// Valid UTF-8 folds byte-identically to the old `vars()`-string
/// hashing (no key change without a version bump); invalid sequences
/// fold losslessly and distinctly instead of merging under U+FFFD.
#[test]
fn env_text_key_bytes_preserves_utf8_and_distinguishes_invalid() {
    use std::ffi::OsStr;
    assert_eq!(
        env_text_key_bytes(OsStr::new("target_os=\"linux\"")),
        b"target_os=\"linux\"".to_vec()
    );
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let a = env_text_key_bytes(OsStr::from_bytes(&[b'x', 0xff]));
        let b = env_text_key_bytes(OsStr::from_bytes(&[b'x', 0xfe]));
        assert_ne!(a, b);
        // Tagged: cannot collide with any valid-UTF-8 value's bytes.
        assert_eq!(a[0], 0xff);
    }
}

/// The write persists where the read looks, creating the cache directory
/// on a fresh machine. Skipped where that directory cannot be created
/// (a sandboxed build with no writable home).
#[test]
fn tool_version_cache_write_is_read_back() {
    let _lock = key_test_lock();
    let cache_dir = crate::config::default_cache_dir();
    if std::fs::create_dir_all(&cache_dir).is_err() || tempfile::tempfile_in(&cache_dir).is_err() {
        eprintln!("skipping: {} is not writable", cache_dir.display());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("rustc-probe");
    std::fs::write(&binary, b"not really rustc").unwrap();
    let prefix = "kache-test-version";
    let cache_file = tool_version_cache_path(&binary, prefix).unwrap();
    let _ = std::fs::remove_file(&cache_file);
    assert_eq!(read_tool_version_cache(&binary, prefix), None);

    write_tool_version_cache(&binary, prefix, "rustc 1.0.0 (test)");
    assert_eq!(
        read_tool_version_cache(&binary, prefix).as_deref(),
        Some("rustc 1.0.0 (test)")
    );
    assert_eq!(
        std::fs::read_to_string(&cache_file).unwrap(),
        "rustc 1.0.0 (test)",
        "the file is exactly the version string, as before"
    );
    let _ = std::fs::remove_file(&cache_file);
}

#[cfg(unix)]
#[test]
fn cwd_remap_probe_kills_timeouts_and_retries_without_a_cached_rejection() {
    let dir = tempfile::tempdir().unwrap();
    // Tool-version memos use the platform cache directory. Isolate it in a
    // child so Nix's unwritable home and other tests cannot affect the memo.
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "cache_key::tests::cwd_remap_probe_timeout_fixture",
            "--nocapture",
        ])
        .env("HOME", dir.path())
        .env("XDG_CACHE_HOME", dir.path())
        .env("KACHE_TEST_CWD_REMAP_ROOT", dir.path())
        .output()
        .expect("spawn isolated cwd-remap probe fixture");
    assert!(
        output.status.success(),
        "isolated cwd-remap probe failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
#[test]
#[ignore = "spawned by the cwd-remap probe timeout regression"]
fn cwd_remap_probe_timeout_fixture() {
    let root = std::env::var_os("KACHE_TEST_CWD_REMAP_ROOT")
        .map(PathBuf::from)
        .expect("fixture requires its isolated cache root");
    assert!(crate::config::default_cache_dir().starts_with(&root));
    let rustc = root.join("rustc-probe");
    kache_fs::testutil::write_executable(
        &rustc,
        "#!/bin/sh\nif [ -f \"$0.ready\" ]; then printf x >> \"$0.calls\"; exit 0; fi\nprintf '%s\\n' \"$$\" > \"$0.pid\"\nexec sleep 8\n",
    );
    assert_eq!(
        rustc_accepts_cwd_remap(&rustc, "fixture", "/src", None, false),
        None
    );
    let pid: u32 = std::fs::read_to_string(rustc.with_extension("pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(
        !crate::daemon::process_is_alive(pid),
        "timed-out probe survived"
    );
    std::fs::write(rustc.with_extension("ready"), b"ready").unwrap();
    assert_eq!(
        rustc_accepts_cwd_remap(&rustc, "fixture", "/src", None, false),
        Some(true)
    );
    assert_eq!(
        rustc_accepts_cwd_remap(&rustc, "fixture", "/src", None, false),
        Some(true)
    );
    assert_eq!(std::fs::read(rustc.with_extension("calls")).unwrap(), b"x");
}

#[test]
fn cwd_remap_probe_stops_at_the_deadline() {
    use std::time::Duration;
    assert!(cwd_remap_probe_within_deadline(Duration::ZERO));
    assert!(cwd_remap_probe_within_deadline(Duration::from_nanos(
        1_999_999_999
    )));
    assert!(!cwd_remap_probe_within_deadline(Duration::from_nanos(
        2_000_000_000
    )));
    assert!(!cwd_remap_probe_within_deadline(Duration::from_nanos(
        2_000_000_001
    )));
}

/// The compiler a target is recorded as built by is what `rustc -vV` says,
/// and nothing when the compiler cannot be run.
#[cfg(unix)]
#[test]
fn rustc_version_text_is_the_compilers_own_description() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let rustc = dir.path().join("rustc");
    kache_fs::testutil::write_executable(
        &rustc,
        "#!/bin/sh\nprintf 'rustc 1.98.0 (fake 2026-09-01)\\nhost: test\\n'\n",
    );
    let text = rustc_version_text(&rustc).expect("a runnable compiler");
    assert!(text.starts_with("rustc 1.98.0 (fake 2026-09-01)"), "{text}");
    assert!(text.contains("host: test"), "{text}");
    assert_eq!(rustc_version_text(&dir.path().join("missing")), None);
}

#[cfg(unix)]
#[test]
fn clippy_identity_follows_version_config_and_lint_arguments() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let driver = dir.path().join("clippy-driver");
    kache_fs::testutil::write_executable(
        &driver,
        "#!/bin/sh\necho 'clippy 0.1.98 (abc 2026-09-01)'\n",
    );
    let workspace = dir.path().join("ws");
    let member = workspace.join("member");
    std::fs::create_dir_all(&member).unwrap();
    let env = |vars: Vec<(&'static str, String)>| {
        move |name: &str| {
            vars.iter()
                .find(|(n, _)| *n == name)
                .map(|(_, v)| std::ffi::OsString::from(v))
        }
    };
    let manifest = vec![("CARGO_MANIFEST_DIR", member.display().to_string())];

    let bare = clippy_identity_in(&driver, env(manifest.clone()), None).unwrap();
    assert!(bare.starts_with("clippy 0.1.98"));
    assert!(bare.contains("config:none"));
    assert!(bare.contains("manifest:none"));

    // The package manifest feeds the `cargo` lint group.
    std::fs::write(member.join("Cargo.toml"), "[package]\nname = \"m\"\n").unwrap();
    let with_manifest = clippy_identity_in(&driver, env(manifest.clone()), None).unwrap();
    assert_ne!(with_manifest, bare);
    std::fs::write(
        member.join("Cargo.toml"),
        "[package]\nname = \"m\"\ndescription = \"d\"\n",
    )
    .unwrap();
    assert_ne!(
        clippy_identity_in(&driver, env(manifest.clone()), None).unwrap(),
        with_manifest
    );
    let bare = clippy_identity_in(&driver, env(manifest.clone()), None).unwrap();

    // A configuration file above the member is found and keyed by content.
    std::fs::write(workspace.join("clippy.toml"), "msrv = \"1.80\"\n").unwrap();
    let configured = clippy_identity_in(&driver, env(manifest.clone()), None).unwrap();
    assert_ne!(configured, bare);
    assert!(configured.contains("config:clippy.toml:"));
    std::fs::write(workspace.join("clippy.toml"), "msrv = \"1.85\"\n").unwrap();
    let edited = clippy_identity_in(&driver, env(manifest.clone()), None).unwrap();
    assert_ne!(edited, configured);

    // `CLIPPY_CONF_DIR` wins over the manifest directory, and the lint
    // arguments Cargo passes through the environment are part of it.
    let elsewhere = dir.path().join("conf");
    std::fs::create_dir_all(&elsewhere).unwrap();
    std::fs::write(elsewhere.join(".clippy.toml"), "").unwrap();
    let mut with_conf_dir = manifest.clone();
    with_conf_dir.push(("CLIPPY_CONF_DIR", elsewhere.display().to_string()));
    let redirected = clippy_identity_in(&driver, env(with_conf_dir.clone()), None).unwrap();
    assert!(redirected.contains("config:.clippy.toml:"));
    with_conf_dir.push(("CLIPPY_ARGS", "-Dclippy::all".to_string()));
    let with_args = clippy_identity_in(&driver, env(with_conf_dir), None).unwrap();
    assert_ne!(with_args, redirected);
    assert!(with_args.contains("CLIPPY_ARGS=-Dclippy::all"));
}

#[test]
fn tool_version_cache_path_is_a_named_file_in_the_cache_dir() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("rustc");
    std::fs::write(&binary, b"test rustc").unwrap();

    let cache_file = tool_version_cache_path(&binary, "rustc-ver")
        .expect("a readable binary must produce a cache path");
    let cache_dir = crate::config::probe_memo_dir();
    assert_eq!(cache_file.parent(), Some(cache_dir.as_path()));

    let file_name = cache_file
        .file_name()
        .expect("cache path must name a file")
        .to_string_lossy();
    let digest = file_name
        .strip_prefix("rustc-ver-")
        .and_then(|name| name.strip_suffix(".txt"))
        .expect("cache file must retain its prefix and extension");
    assert_eq!(digest.len(), 16, "cache file uses the short BLAKE3 digest");
    assert!(digest.bytes().all(|byte| byte.is_ascii_hexdigit()));
}

/// Cargo passes a bare `rustc` when the toolchain's `bin` directory is on
/// PATH without rustup's proxy. It must find the same cache file as the
/// file a spawn runs; before, it found none and every call spawned
/// `rustc -vV`.
#[cfg(unix)]
#[test]
fn a_bare_compiler_name_finds_its_version_cache_on_path() {
    let _lock = key_test_lock();
    let shadow = tempfile::tempdir().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let empty = tempfile::tempdir().unwrap();
    // Earlier on PATH but not executable: a spawn skips it, and so must we.
    std::fs::write(shadow.path().join("kache-test-rustc"), b"not runnable").unwrap();
    let binary = dir.path().join("kache-test-rustc");
    kache_fs::testutil::write_executable(&binary, "#!/bin/sh\n");
    let path_var = std::env::join_paths([empty.path(), shadow.path(), dir.path()]).unwrap();
    let bare = Path::new("kache-test-rustc");

    assert_eq!(
        program_path(bare, Some(&path_var)).as_deref(),
        Some(binary.as_path()),
        "a bare name resolves to the file a spawn runs"
    );
    let resolved = tool_version_cache_path_in(bare, "rustc-ver", Some(&path_var));
    assert!(resolved.is_some(), "a bare name on PATH has a cache file");
    assert_eq!(
        resolved,
        tool_version_cache_path_in(&binary, "rustc-ver", Some(&path_var))
    );
    assert_eq!(
        tool_version_cache_path_in(bare, "rustc-ver", Some(empty.path().as_os_str())),
        None,
        "a bare name absent from PATH has none"
    );
    // A name with a directory is not searched for.
    let relative = Path::new("bin").join("kache-test-rustc");
    assert_eq!(
        program_path(&relative, Some(&path_var)).as_deref(),
        Some(relative.as_path())
    );
}

#[test]
#[ignore = "spawned by the explicit RUSTUP_HOME regression"]
fn rustup_settings_path_explicit_home_fixture() {
    let expected_home = std::env::var_os("KACHE_TEST_RUSTUP_HOME")
        .map(std::path::PathBuf::from)
        .expect("fixture requires its isolated expected home");

    assert_eq!(rustup_home(), Some(expected_home));
}

/// #1406: `rustup update nightly` swaps the toolchain behind an unchanged
/// shim and an unchanged selection. The version probe must see the new
/// compiler, or its old `rustc -vV` keys entries the new one cannot read.
#[cfg(unix)]
#[test]
#[ignore = "spawned by the toolchain update regression"]
fn rustc_version_after_toolchain_update_fixture() {
    let home = std::env::var_os("RUSTUP_HOME")
        .map(PathBuf::from)
        .expect("fixture requires an isolated RUSTUP_HOME");
    let toolchain_rustc = home.join("toolchains/nightly-test/bin/rustc");
    let shim = home.join("shim/rustc");
    for file in [&toolchain_rustc, &shim] {
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    }
    let install = |commit: &str, mtime: i64| {
        kache_fs::testutil::write_executable(
            &toolchain_rustc,
            format!("#!/bin/sh\necho 'rustc 1.101.0-nightly ({commit})'\n"),
        );
        filetime::set_file_mtime(
            &toolchain_rustc,
            filetime::FileTime::from_unix_time(mtime, 0),
        )
        .unwrap();
    };
    // The shim stays put, like `~/.cargo/bin/rustc` or Homebrew's wrapper.
    kache_fs::testutil::write_executable(
        &shim,
        format!("#!/bin/sh\nexec '{}' \"$@\"\n", toolchain_rustc.display()),
    );

    install("c1070d693", 1_790_000_000);
    assert_eq!(
        get_rustc_version(&shim).unwrap(),
        "rustc 1.101.0-nightly (c1070d693)"
    );
    install("21b707e3f", 1_790_200_000);
    assert_eq!(
        get_rustc_version(&shim).unwrap(),
        "rustc 1.101.0-nightly (21b707e3f)"
    );
}

#[cfg(unix)]
#[test]
fn rustc_version_follows_a_toolchain_update_behind_its_shim() {
    let cache_dir = crate::config::default_cache_dir();
    if std::fs::create_dir_all(&cache_dir).is_err() || tempfile::tempfile_in(&cache_dir).is_err() {
        eprintln!("skipping: {} is not writable", cache_dir.display());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(
        std::env::current_exe().expect("resolve cache-key test executable"),
    )
    .args([
        "--ignored",
        "--exact",
        "cache_key::tests::rustc_version_after_toolchain_update_fixture",
        "--test-threads=1",
    ])
    .env("RUSTUP_HOME", dir.path())
    .env_remove("RUSTUP_TOOLCHAIN")
    .output()
    .expect("spawn isolated toolchain update fixture");

    assert!(
        output.status.success(),
        "toolchain update fixture failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// What the fingerprint must notice, and what it must not depend on.
#[test]
fn installed_toolchains_fingerprint_tracks_installed_compilers() {
    let dir = tempfile::tempdir().unwrap();
    let toolchains = dir.path().join("toolchains");
    assert_eq!(installed_toolchains_fingerprint(None), "");
    assert_eq!(installed_toolchains_fingerprint(Some(&toolchains)), "");

    let rustc = format!("rustc{}", std::env::consts::EXE_SUFFIX);
    let install = |name: &str, content: &str, mtime: i64| {
        let path = toolchains.join(name).join("bin").join(&rustc);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, content).unwrap();
        filetime::set_file_mtime(&path, filetime::FileTime::from_unix_time(mtime, 0)).unwrap();
    };
    install("stable", "stable", 1_000);
    install("nightly", "old", 2_000);
    let base = installed_toolchains_fingerprint(Some(&toolchains));
    assert_eq!(base, installed_toolchains_fingerprint(Some(&toolchains)));

    // An update with the same size still moves the mtime.
    install("nightly", "new", 3_000);
    let updated = installed_toolchains_fingerprint(Some(&toolchains));
    assert_ne!(updated, base);
    // A rebuild that keeps the mtime still changes the size.
    install("nightly", "newer", 3_000);
    let rebuilt = installed_toolchains_fingerprint(Some(&toolchains));
    assert_ne!(rebuilt, updated);
    // Installing a toolchain, even one with no compiler yet, moves it.
    std::fs::create_dir_all(toolchains.join("beta")).unwrap();
    assert_ne!(installed_toolchains_fingerprint(Some(&toolchains)), rebuilt);
}

#[test]
fn tool_version_cache_uses_settings_under_explicit_rustup_home() {
    let dir = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(
        std::env::current_exe().expect("resolve cache-key test executable"),
    )
    .args([
        "--ignored",
        "--exact",
        "cache_key::tests::rustup_settings_path_explicit_home_fixture",
        "--test-threads=1",
    ])
    .env("RUSTUP_HOME", dir.path())
    .env("KACHE_TEST_RUSTUP_HOME", dir.path())
    .output()
    .expect("spawn isolated RUSTUP_HOME fixture");

    assert!(
        output.status.success(),
        "isolated RUSTUP_HOME fixture failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn apply_key_env_vars_keeps_distinct_path_values_distinct() {
    let _lock = key_test_lock();
    let base = "deadbeef".to_string();
    let patterns = vec!["KACHE_TEST_ROOT".to_string()];

    // Deliberately NOT path-normalized. A declared variable is an opaque
    // semantic input — a macro may paste its value straight into the code
    // it emits — so two checkout paths that would collapse to the same
    // `<BASE_DIR>` sentinel must still key apart. This costs cross-machine
    // hits for path-valued declarations and buys back the exact miscompile
    // the feature exists to prevent.
    let alice = {
        let _guard = ScopedEnv::set("KACHE_TEST_ROOT", "/home/alice/proj/src");
        apply_key_env_vars(base.clone(), &patterns, "crate")
    };
    let bob = {
        let _guard = ScopedEnv::set("KACHE_TEST_ROOT", "/srv/build/bob/checkout/src");
        apply_key_env_vars(base.clone(), &patterns, "crate")
    };
    assert_ne!(alice, bob, "declared env values must be folded exactly");
}

#[cfg(unix)]
#[test]
fn apply_key_env_vars_distinguishes_non_utf8_values() {
    use std::os::unix::ffi::OsStrExt;

    let _lock = key_test_lock();
    let base = "deadbeef".to_string();
    let patterns = vec!["KACHE_TEST_RAW".to_string()];

    // Both byte strings lossy-convert to the same U+FFFD text, and a proc
    // macro reading `var_os` can still tell them apart — so folding the
    // lossy form would be a wrong-hit path.
    let key_for = |bytes: &[u8]| {
        let previous = std::env::var_os("KACHE_TEST_RAW");
        // SAFETY: single-threaded test body under `key_test_lock`.
        unsafe { std::env::set_var("KACHE_TEST_RAW", std::ffi::OsStr::from_bytes(bytes)) };
        let key = apply_key_env_vars(base.clone(), &patterns, "crate");
        // SAFETY: as above.
        unsafe {
            match previous {
                Some(value) => std::env::set_var("KACHE_TEST_RAW", value),
                None => std::env::remove_var("KACHE_TEST_RAW"),
            }
        }
        key
    };
    assert_ne!(key_for(&[0xff]), key_for(&[0xfe]));
}

#[test]
fn apply_key_salt_distinguishes_base_keys() {
    // The same salt over different base keys stays distinct (the
    // base is mixed into the hash, not just the salt).
    let salt = Some("nix-rev-abc");
    assert_ne!(
        apply_key_salt("aaaa".to_string(), salt, "crate"),
        apply_key_salt("bbbb".to_string(), salt, "crate"),
    );
}

#[test]
fn source_scanner_detects_runtime_env_use_and_skips_literals() {
    use super::SourceEnvDepUse::{IncludeLocator, RuntimeValue, Unused};
    use super::source_env_dep_use as scan;

    // A bare runtime env! use is a real dependency.
    assert_eq!(
        scan(r#"const X: &str = env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"let v = option_env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"const N: usize = env!("MYVAR").len();"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"const P: usize = env!("MYVAR").len() % 2;"#, "MYVAR"),
        RuntimeValue
    );
    // A different var name doesn't match, and proves nothing.
    assert_eq!(scan(r#"env!("OTHER")"#, "MYVAR"), Unused);
    assert_eq!(
        scan(r#"include!(concat!(env!("OTHER"), "/gen.rs"));"#, "MYVAR"),
        Unused
    );
    assert_eq!(scan("pub fn f() {}", "MYVAR"), Unused);

    // env! nested inside include!(concat!(...)) is a compile-time include,
    // not a runtime value, and is the positive proof normalization needs.
    assert_eq!(
        scan(r#"include!(concat!(env!("MYVAR"), "/gen.rs"));"#, "MYVAR"),
        IncludeLocator
    );
    assert_eq!(
        scan(r#"include_bytes![env!("MYVAR")];"#, "MYVAR"),
        IncludeLocator
    );
    assert_eq!(
        scan(r#"include_str! { env! { "MYVAR" } }"#, "MYVAR"),
        IncludeLocator
    );
    // The include context ends at the include's own closing delimiter.
    assert_eq!(
        scan(
            r#"include!{ concat!(env!("MYVAR"), "/gen.rs") } const X: &str = env!("MYVAR");"#,
            "MYVAR"
        ),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"f(include!(env!("MYVAR"))); [env!("MYVAR")];"#, "MYVAR"),
        RuntimeValue
    );

    // A name the scanner cannot read counts against every var outside an
    // include, and proves nothing inside one.
    assert_eq!(
        scan(r#"const S: &str = env!(concat!("MY", "VAR"));"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(
            r#"macro_rules! e { ($v:literal) => { env!($v) } } const X: &str = e!("MYVAR");"#,
            "MYVAR"
        ),
        RuntimeValue
    );
    assert_eq!(scan(r#"env!("MY\x56AR")"#, "MYVAR"), RuntimeValue);
    assert_eq!(scan(r##"env!(r#"MYVAR"#)"##, "MYVAR"), RuntimeValue);
    assert_eq!(scan(r#"env!("MYVAR"#, "MYVAR"), RuntimeValue);
    assert_eq!(scan("env!(", "MYVAR"), RuntimeValue);
    assert_eq!(
        scan(
            r#"include!(concat!(env!(concat!("MY", "VAR")), "/gen.rs"));"#,
            "MYVAR"
        ),
        Unused
    );

    // Whitespace and comments between the macro tokens do not hide a use.
    assert_eq!(
        scan(
            r#"env /* c */ ! // c
            ( "MYVAR" )"#,
            "MYVAR"
        ),
        RuntimeValue
    );
    // `!` that is not a macro bang opens no macro group.
    assert_eq!(
        scan(r#"if a != (b) { include!(env!("MYVAR")); }"#, "MYVAR"),
        IncludeLocator
    );

    // Occurrences inside string / char / raw-string literals and comments
    // are not real uses — the scanner must skip them.
    assert_eq!(scan(r#"let s = "env!(\"MYVAR\")";"#, "MYVAR"), Unused);
    assert_eq!(scan(r###"let s = r#"env!("MYVAR")"#;"###, "MYVAR"), Unused);
    assert_eq!(scan(r###"let s = br#"env!("MYVAR")"#;"###, "MYVAR"), Unused);
    assert_eq!(scan(r###"let s = cr#"env!("MYVAR")"#;"###, "MYVAR"), Unused);
    assert_eq!(scan(r#"// env!("MYVAR")"#, "MYVAR"), Unused);
    assert_eq!(scan(r#"/* env!("MYVAR") */"#, "MYVAR"), Unused);
    assert_eq!(scan(r#"/* /* */ env!("MYVAR") */"#, "MYVAR"), Unused);
    assert_eq!(scan(r#"/* unterminated env!("MYVAR")"#, "MYVAR"), Unused);

    // Nested block comments end at the matching `*/` only.
    assert_eq!(
        scan(
            r#"/* /* */ include!( */ const X: &str = env!("MYVAR");"#,
            "MYVAR"
        ),
        RuntimeValue
    );
    assert_eq!(scan(r#"/*/ env!("MYVAR") */"#, "MYVAR"), Unused);

    // A char literal earlier in the line must not derail scanning of a real
    // use that follows it.
    assert_eq!(
        scan(r#"let c = '"'; let x = env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"let c = '\''; let x = env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    // An escape longer than one character, and a char literal whose
    // closing quote is the byte before another quote: both decide where
    // the literal ends, and ending it in the wrong place swallows the
    // code after it.
    assert_eq!(
        scan(r#"let c = '\u{41}'; let x = env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"let c = '\x41'; let x = env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"let v = ['\n','"']; env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"let c = b'\\'; let x = env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"let c = 'é'; let x = env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"let c = '"'; let s = "env!(\"MYVAR\")";"#, "MYVAR"),
        Unused
    );
    // A lifetime or label is not a char literal: skipping to the next quote
    // would hide the use.
    assert_eq!(
        scan(
            r#"fn f(_: &'static str) -> usize { env!("MYVAR").len() }"#,
            "MYVAR"
        ),
        RuntimeValue
    );
    assert_eq!(
        scan(
            r#"fn f<'a>(_: &'a str) { 'outer: loop { env!("MYVAR"); } }"#,
            "MYVAR"
        ),
        RuntimeValue
    );
    assert_eq!(scan("'", "MYVAR"), Unused);
    // A real use after a raw string is still found (exercises skip_raw_string).
    assert_eq!(
        scan(r###"let r = r#"noise"#; env!("MYVAR")"###, "MYVAR"),
        RuntimeValue
    );
    // A raw C string ending in a backslash has no escape to swallow the
    // closing quote.
    assert_eq!(
        scan(
            r#"let c = cr"\"; let x = env!("MYVAR"); let t = "";"#,
            "MYVAR"
        ),
        RuntimeValue
    );
}

#[test]
fn source_scanner_tokenizes_operators_numbers_and_idents_like_rustc() {
    use super::SourceEnvDepUse::{IncludeLocator, RuntimeValue, Unused};
    use super::source_env_dep_use as scan;

    // A division is not a comment.
    assert_eq!(
        scan(r#"let q = a / b; let x = env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    // Nor between macro tokens: `env / 2 */ !(..)` is no macro call.
    assert_eq!(scan(r#"let q = env / 2 */ !("MYVAR");"#, "MYVAR"), Unused);
    // An identifier that merely starts like a raw string prefix.
    assert_eq!(scan(r#"rinclude!(env!("MYVAR"))"#, "MYVAR"), RuntimeValue);
    // A variable named `env` compared with `!=` opens no macro.
    assert_eq!(scan("fn f(env: u8) -> bool { env != 0 }", "MYVAR"), Unused);
    // Plain groups inside an include keep the include context open.
    assert_eq!(
        scan(r#"include!(concat!(("a"), ("b"), env!("MYVAR")))"#, "MYVAR"),
        IncludeLocator
    );
    assert_eq!(
        scan(r#"include!(m!('a'('b')), env!("MYVAR"))"#, "MYVAR"),
        IncludeLocator
    );
    // Closing an include leaves its context; nested includes count down.
    assert_eq!(
        scan(r#"include!(()) const X: &str = env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"include!(include!("a"), env!("MYVAR"))"#, "MYVAR"),
        IncludeLocator
    );

    // Char literals: escaped quote, non-ASCII, and a lone quote at EOF.
    assert_eq!(
        scan(r#"let c = '\"'; let x = env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(
        scan(r#"let c = ['é','"']; let x = env!("MYVAR");"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(scan("let s = '", "MYVAR"), Unused);

    // A number's suffix cannot start a raw string.
    assert_eq!(
        scan(
            r##"m!{ 1r#"x" } const P: &str = env!("MYVAR"); // "#"##,
            "MYVAR"
        ),
        RuntimeValue
    );
    // Non-ASCII identifier bytes belong to the identifier.
    assert_eq!(scan(r#"éinclude!(env!("MYVAR"))"#, "MYVAR"), RuntimeValue);
    assert_eq!(scan(r#"include!(envé!("MYVAR"))"#, "MYVAR"), Unused);
    // Rust whitespace beyond ASCII space separates tokens.
    for space in [
        "\x0B", "\x0C", "\u{85}", "\u{200E}", "\u{200F}", "\u{2028}", "\u{2029}",
    ] {
        assert_eq!(
            scan(&format!("env{space}!{space}(\"MYVAR\")"), "MYVAR"),
            RuntimeValue,
            "{space:?}"
        );
        assert_eq!(
            scan(&format!("{space}env!(\"MYVAR\")"), "MYVAR"),
            RuntimeValue,
            "leading {space:?}"
        );
    }
    // U+00A9 shares U+0085's lead byte but is not whitespace.
    assert_eq!(scan("env\u{A9}!(\"MYVAR\")", "MYVAR"), Unused);
    // A byte-order mark does not glue to the identifier after it.
    assert_eq!(scan("\u{FEFF}env!(\"MYVAR\")", "MYVAR"), RuntimeValue);

    // A file that ends inside an identifier or a number has no byte after
    // it, and a skipped token never hides the use that follows it.
    assert_eq!(scan("let n = 1", "MYVAR"), Unused);
    assert_eq!(
        scan(r#"const X: &str = env!("MYVAR"); mod tail"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(scan(r#"let s = "x"; env!("MYVAR")"#, "MYVAR"), RuntimeValue);
    assert_eq!(
        scan(r#"let s = "a\"b"; env!("MYVAR")"#, "MYVAR"),
        RuntimeValue
    );
    assert_eq!(scan("// c\nenv!(\"MYVAR\")", "MYVAR"), RuntimeValue);
    assert_eq!(scan("/* c */ env!(\"MYVAR\")", "MYVAR"), RuntimeValue);
    assert_eq!(scan("/* /* c */ */ env!(\"MYVAR\")", "MYVAR"), RuntimeValue);
    assert_eq!(
        scan(r###"let r = r##"x"##; env!("MYVAR")"###, "MYVAR"),
        RuntimeValue
    );

    // Identifiers and numbers are consumed from their first byte, so a
    // one-byte token keeps its boundary.
    assert_eq!(scan(r#"m!(env!("MYVAR"))"#, "MYVAR"), RuntimeValue);
    assert_eq!(scan(r#"e!("MYVAR")"#, "MYVAR"), Unused);
    assert_eq!(scan(r#"let n = 1; env!("MYVAR");"#, "MYVAR"), RuntimeValue);
    assert_eq!(
        scan(r#"include!(1, env!("MYVAR"))"#, "MYVAR"),
        IncludeLocator
    );
}

#[test]
fn unescape_env_dep_value_undoes_rustc_escaping() {
    // rustc's `escape_dep_env`: `\`→`\\`, newline→`\n`, CR→`\r`.
    // A Windows OUT_DIR arrives doubled; unescaping restores the
    // single-backslash path so the normalizer's rules can match it.
    assert_eq!(
        unescape_env_dep_value(r"C:\\actions-runner\\proj\\target\\out"),
        r"C:\actions-runner\proj\target\out"
    );
    assert_eq!(unescape_env_dep_value(r"a\nb\rc"), "a\nb\rc");
    // Forward-slash / plain values (the Unix case) are untouched.
    assert_eq!(
        unescape_env_dep_value("/home/u/proj/out"),
        "/home/u/proj/out"
    );
    assert_eq!(unescape_env_dep_value("plain-value"), "plain-value");
}

#[test]
fn parse_env_dep_info_unescapes_windows_paths() {
    let dep = "# env-dep:OUT_DIR=C:\\\\proj\\\\build\\\\out\n";
    let deps = parse_env_dep_info(dep);
    assert_eq!(
        deps,
        vec![(
            "OUT_DIR".to_string(),
            Some(r"C:\proj\build\out".to_string())
        )]
    );
}

#[test]
fn test_cache_key_deterministic() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let args_vec: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        "--edition=2021".to_string(),
        "-C".to_string(),
        "opt-level=2".to_string(),
    ];

    let parsed1 = RustcArgs::parse(&args_vec).unwrap();
    let parsed2 = RustcArgs::parse(&args_vec).unwrap();

    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let key1 = compute_cache_key(&parsed1, &fh, &pn, &KeyEnv::default()).unwrap();
    let key2 = compute_cache_key(&parsed2, &fh, &pn, &KeyEnv::default()).unwrap();
    assert_eq!(key1, key2);
}

/// Regression for Finding B from the Firefox bench: mozbuild sets
/// `-Clinker=/abs/path/to/clang++`, and v6 baked that path into the
/// key — every clone hashed differently. The linker's semantic
/// identity is still captured via `linker:<--version>` so the key
/// stays sensitive to a different toolchain.
#[test]
fn cache_key_ignores_linker_path() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let mk = |linker: &str| -> Vec<String> {
        vec![
            "rustc".to_string(),
            "--crate-name".to_string(),
            "mylib".to_string(),
            source.to_string_lossy().to_string(),
            "--crate-type".to_string(),
            "lib".to_string(),
            "-C".to_string(),
            format!("linker={linker}"),
        ]
    };

    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let a = compute_cache_key(
        &RustcArgs::parse(&mk("/Users/alice/clang++")).unwrap(),
        &fh,
        &pn,
        &KeyEnv::default(),
    )
    .unwrap();
    let b = compute_cache_key(
        &RustcArgs::parse(&mk("/home/runner/clang++")).unwrap(),
        &fh,
        &pn,
        &KeyEnv::default(),
    )
    .unwrap();
    assert_eq!(a, b, "linker path must not affect the cache key");
}

#[test]
fn a_resource_path_does_not_key_a_unit_that_runs_no_linker() {
    // rustc reads no link argument for an rlib, so a lone `.res` link-arg
    // folds as a constant there. A link that is not native MSVC keeps the
    // spelling (codegen_link_argument_folds_inputs_only_where_their_path_is_unread).
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let key = |resource: &str| {
        let argv = vec![
            "rustc".to_string(),
            "--crate-name".to_string(),
            "mylib".to_string(),
            source.to_string_lossy().to_string(),
            "--crate-type".to_string(),
            "lib".to_string(),
            format!("-Clink-arg={resource}"),
        ];
        compute_cache_key(
            &RustcArgs::parse(&argv).unwrap(),
            &FileHasher::new(),
            &PathNormalizer::empty(),
            &KeyEnv::default(),
        )
        .unwrap()
    };
    assert_eq!(
        key(r"C:\one\resource.res"),
        key(r"C:\two\resource.res"),
        "a unit that runs no linker keys no resource path"
    );
}

/// `cargo check --tests` and `cargo clippy --all-targets` compile a test
/// target with `--test --emit=dep-info,metadata`: rustc runs no linker, so a
/// build script's `/MANIFESTINPUT:<package dir>/app.xml` keys nothing of the
/// checkout and two checkouts share the check's entry. A link that is not a
/// native MSVC link keeps the spelling (a native one keys the manifest's
/// bytes, see windows_link_argument_files_change_the_folded_key_and_fail_closed_when_gone).
#[test]
fn a_manifest_input_does_not_key_a_check_of_a_test_target() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let key = |checkout: &str, unit: &str, emit: &str, with_manifest: bool| {
        let workspace = dir.path().join(checkout);
        let src = workspace.join("src");
        std::fs::create_dir_all(&src).unwrap();
        let source = src.join("lib.rs");
        std::fs::write(&source, b"pub fn hello() {}").unwrap();
        // Only a Windows-spelled path names a manifest (windows_absolute_path).
        let manifest = if cfg!(windows) {
            workspace.join("app.xml").display().to_string()
        } else {
            format!(r"C:\{checkout}\app.xml")
        };
        let mut argv = vec![
            "rustc".to_string(),
            "--crate-name".to_string(),
            "mylib".to_string(),
            source.to_string_lossy().to_string(),
            format!("--emit={emit}"),
        ];
        argv.extend(unit.split_ascii_whitespace().map(str::to_owned));
        if with_manifest {
            argv.push(format!("-Clink-arg=/MANIFESTINPUT:{manifest}"));
        }
        let invocation = client_invocation(&workspace, &[]);
        // Clear the source so no real `--emit=dep-info` pre-pass runs: the
        // fold under test reads only the argv (see key_of_flags).
        let mut parsed = RustcArgs::parse_for(&argv, &invocation).unwrap();
        parsed.source_file = None;
        compute_cache_key(
            &parsed,
            &FileHasher::new().with_invocation_env(&invocation),
            &PathNormalizer::from_invocation(Some(&workspace), &invocation),
            &KeyEnv::from_invocation(&invocation),
        )
        .unwrap()
    };
    let check = "dep-info,metadata";
    assert_eq!(
        key("checkout-a", "--test", check, true),
        key("checkout-b", "--test", check, true),
        "a check of a test target keys no manifest path"
    );
    // rustc links a comma-joined crate type that names a linked kind, and a
    // unit without `--crate-type` (a bin by default). Neither is a native
    // MSVC link to kache on any host, so the spelling stays in the key.
    for unit in ["--crate-type=lib,cdylib", ""] {
        assert_eq!(
            key("checkout-a", unit, "dep-info,link", false),
            key("checkout-b", unit, "dep-info,link", false),
            "{unit:?}: the two checkouts key a link alike without the manifest"
        );
        assert_ne!(
            key("checkout-a", unit, "dep-info,link", true),
            key("checkout-b", unit, "dep-info,link", true),
            "{unit:?}: a link keeps the manifest's spelling"
        );
    }
    // On a Windows host this link is a native MSVC link.
    if cfg!(windows) {
        return;
    }
    // --test builds an executable even when Cargo names a library crate.
    let harness = "--test --crate-type=lib";
    assert_eq!(
        key("checkout-a", harness, check, true),
        key("checkout-b", harness, check, true)
    );
    assert_ne!(
        key("checkout-a", harness, "dep-info,link", true),
        key("checkout-b", harness, "dep-info,link", true)
    );
    let (bin, link) = ("--crate-type=bin", "dep-info,link");
    assert_eq!(
        key("checkout-a", bin, link, false),
        key("checkout-b", bin, link, false),
        "the two checkouts key a link alike without the manifest"
    );
    assert_ne!(
        key("checkout-a", bin, link, true),
        key("checkout-b", bin, link, true),
        "a link off a native MSVC link keeps the manifest's spelling"
    );
}

/// Shared base argv for the flag-keying regression tests below.
fn flag_base(source: &Path, extra: &[&str]) -> Vec<String> {
    let mut v = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "cdylib".to_string(),
    ];
    v.extend(extra.iter().map(|s| s.to_string()));
    v
}

fn key_of(args: &[String]) -> String {
    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    compute_cache_key(
        &RustcArgs::parse(args).unwrap(),
        &fh,
        &pn,
        &KeyEnv::default(),
    )
    .unwrap()
}

/// Compute a key for tests that check whether a *flag* (sysroot, custom
/// target spec, `-Z` codegen flag, cross `--target`, ...) affects the key,
/// independent of source discovery. Such flags can make the real
/// `--emit=dep-info` pre-pass fail (a bogus `--sysroot` where rustc can't
/// find `std`, a `-Z` flag on a stable toolchain, an uninstalled
/// cross-target's missing `std`); since kunobi-ninja/kache#323 a failing
/// pre-pass is a hard error (the invocation becomes non-cacheable), so this
/// clears `source_file` to exercise flag hashing directly.
fn key_of_flags(args: &[String]) -> String {
    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let mut parsed = RustcArgs::parse(args).unwrap();
    parsed.source_file = None;
    compute_cache_key(&parsed, &fh, &pn, &KeyEnv::default()).unwrap()
}

/// [`key_of_flags`], returning what the key computation learned.
fn outputs_of_flags(args: &[String]) -> KeyOutputs {
    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let mut parsed = RustcArgs::parse(args).unwrap();
    parsed.source_file = None;
    let (key, outputs) = compute_cache_key_with_outputs(&parsed, &fh, &pn, &KeyEnv::default());
    key.unwrap();
    outputs
}

/// H1: build-script `-l` link libs reach rustc on argv (not via
/// RUSTFLAGS); a different native lib must diverge the key.
/// Generic `-l` keying, checked on hosts that do not probe native MSVC
/// inputs. On a Windows host the library must exist (fail closed), so the
/// Windows shape lives in the `windows_*` tests with an injected probe.
#[cfg(not(windows))]
#[test]
fn link_lib_changes_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let none = key_of(&flag_base(&source, &[]));
    let ssl = key_of(&flag_base(&source, &["-l", "ssl"]));
    let crypto = key_of(&flag_base(&source, &["-l", "crypto"]));
    assert_ne!(none, ssl, "adding -l must change the key");
    assert_ne!(ssl, crypto, "a different -l lib must change the key");
    // Attached form parses identically to the separate form.
    assert_eq!(ssl, key_of(&flag_base(&source, &["-lssl"])));
}

#[test]
fn static_lib_spec_models_kind_modifiers_and_rename() {
    let archive = |files: &[&str], bundle, whole_archive| StaticLibSpec::Archive {
        files: files.iter().map(|file| file.to_string()).collect(),
        bundle,
        whole_archive,
    };
    let plain = || archive(&["libfoo.a", "foo.lib"], true, false);
    let whole = || archive(&["libfoo.a", "foo.lib"], true, true);
    assert_eq!(static_lib_spec("static=foo"), plain());
    // Modifiers that change how the archive links, not which file it is.
    assert_eq!(static_lib_spec("static:+whole-archive=foo"), whole());
    // The last `±whole-archive` wins.
    assert_eq!(
        static_lib_spec("static:+whole-archive,-whole-archive=foo"),
        plain()
    );
    assert_eq!(
        static_lib_spec("static:-bundle=foo"),
        archive(&["libfoo.a", "foo.lib"], false, false)
    );
    assert_eq!(static_lib_spec("static:+bundle,-as-needed=foo"), plain());
    // The last `±bundle` wins.
    assert_eq!(static_lib_spec("static:-bundle,+bundle=foo"), plain());
    // `+verbatim` names the file exactly; a later `-verbatim` undoes it.
    assert_eq!(
        static_lib_spec("static:+whole-archive,+verbatim=foo.a"),
        archive(&["foo.a"], true, true)
    );
    assert_eq!(static_lib_spec("static:+verbatim,-verbatim=foo"), plain());
    // Rename, unknown modifiers and an empty name are not modelled.
    assert_eq!(
        static_lib_spec("static=foo:bar"),
        StaticLibSpec::Unmodeled("static=foo:bar")
    );
    assert_eq!(
        static_lib_spec("static:+link-arg=foo"),
        StaticLibSpec::Unmodeled("static:+link-arg=foo")
    );
    assert_eq!(
        static_lib_spec("static="),
        StaticLibSpec::Unmodeled("static=")
    );
    // Other kinds are referenced, not bundled.
    assert_eq!(static_lib_spec("dylib=foo"), StaticLibSpec::NotStatic);
    assert_eq!(
        static_lib_spec("dylib:+verbatim=foo"),
        StaticLibSpec::NotStatic
    );
    assert_eq!(static_lib_spec("foo"), StaticLibSpec::NotStatic);
    // A kindless or `dylib` rename can retarget an attribute's static
    // library, so it is refused like a static one. Frameworks cannot.
    assert_eq!(
        static_lib_spec("foo:bar"),
        StaticLibSpec::Unmodeled("foo:bar")
    );
    assert_eq!(
        static_lib_spec("dylib=foo:bar"),
        StaticLibSpec::Unmodeled("dylib=foo:bar")
    );
    assert_eq!(
        static_lib_spec("framework=Foo:Bar"),
        StaticLibSpec::NotStatic
    );
}

#[test]
fn resolve_native_static_lib_hashes_only_unambiguous_static_archives() {
    let fh = FileHasher::new();
    let dir = tempfile::tempdir().unwrap();
    let lib = dir.path().join("libfoo.a");
    std::fs::write(&lib, b"v1 archive bytes").unwrap();
    let dirs = vec![dir.path().to_path_buf()];

    // A `static=` lib present in a search dir resolves and content-hashes.
    let (path, h1) =
        resolve_native_static_lib("static=foo", &dirs, &fh, false, |_| StaticLibUse::Bundled)
            .unwrap()
            .expect("static lib in a search dir must resolve");
    assert_eq!(path, lib);

    // `cc` emits the same OUT_DIR once per compiled archive. Repeating an
    // identical `-L native=...` must still resolve the one physical file.
    let duplicate_dirs = vec![dir.path().to_path_buf(), dir.path().to_path_buf()];
    let (duplicate_path, _) =
        resolve_native_static_lib("static=foo", &duplicate_dirs, &fh, false, |_| {
            StaticLibUse::Bundled
        })
        .unwrap()
        .expect("duplicate search dirs must not make one archive ambiguous");
    assert_eq!(duplicate_path, lib);

    // Changed bytes → different hash (this is the false hit we close).
    std::fs::write(&lib, b"v2 different bytes").unwrap();
    let (_, h2) =
        resolve_native_static_lib("static=foo", &dirs, &fh, false, |_| StaticLibUse::Bundled)
            .unwrap()
            .unwrap();
    assert_ne!(h1, h2, "content change must change the resolved hash");

    // `dylib=`/bare are referenced not bundled → never content-hashed, and
    // a missing lib does not resolve.
    assert!(
        resolve_native_static_lib("dylib=foo", &dirs, &fh, false, |_| StaticLibUse::Bundled)
            .unwrap()
            .is_none()
    );
    assert!(
        resolve_native_static_lib("foo", &dirs, &fh, false, |_| StaticLibUse::Bundled)
            .unwrap()
            .is_none()
    );
    assert!(
        resolve_native_static_lib("static=absent", &dirs, &fh, false, |_| {
            StaticLibUse::Bundled
        })
        .unwrap()
        .is_none()
    );

    // Distinct matches remain uncacheable, so we never hash a file other
    // than the one rustc actually picked.
    let other_dir = tempfile::tempdir().unwrap();
    std::fs::write(other_dir.path().join("libfoo.a"), b"different archive").unwrap();
    assert!(
        resolve_native_static_lib(
            "static=foo",
            &[dir.path().to_path_buf(), other_dir.path().to_path_buf()],
            &fh,
            false,
            |_| StaticLibUse::Bundled,
        )
        .is_err(),
        "distinct search-dir matches must fail closed"
    );

    // Both platform filename conventions in one directory are also
    // ambiguous.
    std::fs::write(dir.path().join("foo.lib"), b"msvc import lib").unwrap();
    assert!(
        resolve_native_static_lib("static=foo", &dirs, &fh, false, |_| StaticLibUse::Bundled)
            .is_err(),
        "ambiguous .a/.lib match must fail closed"
    );
}

/// For an MSVC target `cc` hard-links or copies each `lib<name>.a` it
/// builds to `<name>.lib`. Candidates with the same bytes are one archive,
/// keyed through the first one found; a candidate with other bytes anywhere
/// keeps the choice ambiguous.
#[test]
fn resolve_native_static_lib_accepts_copies_with_the_same_bytes() {
    let fh = FileHasher::new();
    let resolve = |dirs: &[&Path]| {
        let dirs: Vec<PathBuf> = dirs.iter().map(|dir| dir.to_path_buf()).collect();
        resolve_native_static_lib("static=foo", &dirs, &fh, false, |_| StaticLibUse::Bundled)
    };
    let dir = tempfile::tempdir().unwrap();
    let gnu = dir.path().join("libfoo.a");
    std::fs::write(&gnu, b"archive bytes").unwrap();
    let single = resolve(&[dir.path()]).unwrap().unwrap();
    assert_eq!(single.0, gnu);
    assert!(
        !single.1.contains("copies="),
        "one candidate keys as before"
    );

    // `cc` links or copies `libfoo.a` to `foo.lib` for an MSVC target: the
    // same bytes, so not ambiguous. Which name rustc takes is target-specific
    // and lands in a bundling output, so the copies are part of the key.
    let msvc = dir.path().join("foo.lib");
    std::fs::hard_link(&gnu, &msvc).unwrap();
    let linked = resolve(&[dir.path()]).unwrap().unwrap();
    assert_eq!(linked.0, gnu, "the first one found is hashed");
    assert_ne!(linked.1, single.1, "a new copy changes the key");
    assert!(linked.1.starts_with(&single.1), "{linked:?}");
    std::fs::remove_file(&msvc).unwrap();
    std::fs::write(&msvc, b"archive bytes").unwrap();
    assert_eq!(
        resolve(&[dir.path()]).unwrap().unwrap(),
        linked,
        "a hard link and a copy are the same candidates"
    );

    let copy = tempfile::tempdir().unwrap();
    std::fs::write(copy.path().join("libfoo.a"), b"archive bytes").unwrap();
    let both = resolve(&[dir.path(), copy.path()]).unwrap().unwrap();
    assert_eq!(both.0, gnu);
    assert_ne!(
        both.1, linked.1,
        "a copy in another dir is another candidate"
    );
    // A dir listed twice is the same candidates.
    assert_eq!(
        resolve(&[dir.path(), copy.path(), dir.path()])
            .unwrap()
            .unwrap(),
        both
    );
    assert_eq!(
        resolve(&[copy.path(), dir.path()]).unwrap().unwrap().0,
        copy.path().join("libfoo.a"),
        "search order picks the copy"
    );

    let other = tempfile::tempdir().unwrap();
    std::fs::write(other.path().join("foo.lib"), b"other bytes").unwrap();
    for dirs in [
        [dir.path(), other.path(), copy.path()],
        [dir.path(), copy.path(), other.path()],
    ] {
        let error = resolve(&dirs).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("ambiguous native static library"),
            "{error:#}"
        );
    }
}

#[test]
fn resolve_native_static_lib_hashes_archives_named_with_modifiers() {
    let fh = FileHasher::new();
    let dir = tempfile::tempdir().unwrap();
    let dirs = vec![dir.path().to_path_buf()];
    let lib = dir.path().join("libfoo.a");
    std::fs::write(&lib, b"v1 archive bytes").unwrap();

    // `cargo:rustc-link-lib=static:+whole-archive=foo` bundles libfoo.a
    // just like `static=foo`, so a rebuilt archive must change the hash.
    let hash_of = |spec| {
        resolve_native_static_lib(spec, &dirs, &fh, false, |_| StaticLibUse::Bundled)
            .unwrap()
            .expect("modifier spec must resolve its archive")
    };
    let (path, h1) = hash_of("static:+whole-archive=foo");
    assert_eq!(path, lib);
    std::fs::write(&lib, b"v2 different bytes").unwrap();
    let (_, h2) = hash_of("static:+whole-archive=foo");
    assert_ne!(h1, h2, "rebuilt whole-archive lib must change the hash");

    // `+verbatim` resolves the exact file name and nothing else.
    std::fs::write(dir.path().join("foo.a"), b"verbatim bytes").unwrap();
    let (verbatim, _) = hash_of("static:+verbatim=foo.a");
    assert_eq!(verbatim, dir.path().join("foo.a"));

    // A rename is refused rather than keyed by its name.
    assert!(
        resolve_native_static_lib("static=foo:bar", &dirs, &fh, false, |_| {
            StaticLibUse::Bundled
        })
        .is_err()
    );
}

#[test]
fn native_linker_side_files_fail_closed() {
    let parsed = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/lib.rs".to_string(),
        "-C".to_string(),
        "link-arg=-Wl,-order_file,/tmp/order.txt".to_string(),
    ])
    .unwrap();
    assert!(native_linker_side_files_are_unmodeled(&parsed));

    let response_file = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/lib.rs".to_string(),
        "-Clink-arg=@/tmp/ld.rsp".to_string(),
    ])
    .unwrap();
    assert!(native_linker_side_files_are_unmodeled(&response_file));

    for apple_dynamic_path in [
        "link-arg=-Wl,-rpath,@loader_path",
        "link-arg=-Wl,-rpath,@loader_path/../lib",
        "link-arg=-Wl,-rpath,@rpath",
        "link-arg=-Wl,-install_name,@executable_path",
        "link-arg=-Wl,-install_name,@executable_path/lib/libfoo.dylib",
    ] {
        let parsed = RustcArgs::parse(&[
            "rustc".to_string(),
            "src/lib.rs".to_string(),
            "-C".to_string(),
            apple_dynamic_path.to_string(),
            "--target=aarch64-apple-darwin".to_string(),
        ])
        .unwrap();
        assert!(
            !native_linker_side_files_are_unmodeled(&parsed),
            "Apple dynamic path is not a response file: {apple_dynamic_path}"
        );
    }

    let forwarded_response_file = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/lib.rs".to_string(),
        "-C".to_string(),
        "link-arg=-Wl,@/tmp/ld.rsp".to_string(),
    ])
    .unwrap();
    assert!(native_linker_side_files_are_unmodeled(
        &forwarded_response_file
    ));

    for long_codegen_response_file in [
        "--codegen=link-arg=@/tmp/ld.rsp",
        "--codegen=link-args=-Wl,@/tmp/ld.rsp",
    ] {
        let parsed = RustcArgs::parse(&[
            "rustc".to_string(),
            "src/lib.rs".to_string(),
            long_codegen_response_file.to_string(),
        ])
        .unwrap();
        assert!(
            native_linker_side_files_are_unmodeled(&parsed),
            "long codegen response file must fail closed: {long_codegen_response_file}"
        );
    }

    let non_apple_at_rpath = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/lib.rs".to_string(),
        "-Clink-arg=-Wl,@rpath".to_string(),
        "--target=x86_64-unknown-linux-gnu".to_string(),
    ])
    .unwrap();
    assert!(
        native_linker_side_files_are_unmodeled(&non_apple_at_rpath),
        "Apple dynamic-token exemptions must not hide non-Apple response files"
    );

    let custom_apple_named_target = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/lib.rs".to_string(),
        "-Clink-arg=-Wl,@rpath".to_string(),
        "--target=/tmp/aarch64-apple-darwin.json".to_string(),
    ])
    .unwrap();
    assert!(
        native_linker_side_files_are_unmodeled(&custom_apple_named_target),
        "an Apple-looking custom target is not proof of Apple linker semantics"
    );

    let rust_target_path_name = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/lib.rs".to_string(),
        "-Clink-arg=-Wl,@rpath".to_string(),
        "--target=aarch64-apple-custom".to_string(),
    ])
    .unwrap();
    assert!(
        native_linker_side_files_are_unmodeled(&rust_target_path_name),
        "a RUST_TARGET_PATH name is not proof of built-in Apple semantics"
    );

    let map_file = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/lib.rs".to_string(),
        "-Clink-arg=-Wl,-map,/tmp/link.map".to_string(),
    ])
    .unwrap();
    assert!(native_linker_side_files_are_unmodeled(&map_file));

    let lld_map_file = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/lib.rs".to_string(),
        "--codegen=link-arg=-Wl,--Map=/tmp/link.map".to_string(),
    ])
    .unwrap();
    assert!(native_linker_side_files_are_unmodeled(&lld_map_file));

    let coff_map_file = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/lib.rs".to_string(),
        r"--codegen=link-arg=/MAP:C:\tmp\link.map".to_string(),
    ])
    .unwrap();
    assert!(native_linker_side_files_are_unmodeled(&coff_map_file));

    for ordering_file in [
        "--codegen=link-arg=-Wl,--symbol-ordering-file=/tmp/order.txt",
        r"--codegen=link-arg=/call-graph-ordering-file:C:\tmp\order.txt",
        r"--codegen=link-arg=/ORDER:@C:\tmp\order.txt",
    ] {
        let parsed = RustcArgs::parse(&[
            "rustc".to_string(),
            "src/lib.rs".to_string(),
            ordering_file.to_string(),
        ])
        .unwrap();
        assert!(
            native_linker_side_files_are_unmodeled(&parsed),
            "linker ordering files must fail closed: {ordering_file}"
        );
    }

    let ordinary = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/lib.rs".to_string(),
        "-Copt-level=2".to_string(),
    ])
    .unwrap();
    assert!(!native_linker_side_files_are_unmodeled(&ordinary));

    let fh = FileHasher::new();
    let dir = tempfile::tempdir().unwrap();
    let lib = dir.path().join("libfoo.a");
    std::fs::write(&lib, gnu_ar_one_object(b"object")).unwrap();
    // Exact member identity is retained even without a side-file option,
    // because this archive may be bundled into an rlib and linked later.
    std::fs::write(&lib, gnu_ar_named_object("foo.o", b"same object")).unwrap();
    let named_foo = fh.hash_static_lib(&lib).unwrap();
    std::fs::write(&lib, gnu_ar_named_object("bar.o", b"same object")).unwrap();
    let named_bar = fh.hash_static_lib(&lib).unwrap();
    assert_ne!(named_foo, named_bar);

    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn probe() {}").unwrap();
    let guarded = RustcArgs::parse(&flag_base(
        &source,
        &[
            "-l",
            "static=foo",
            "-C",
            "link-arg=-Wl,-order_file,/tmp/order.txt",
        ],
    ))
    .unwrap();
    let error =
        compute_cache_key(&guarded, &fh, &PathNormalizer::empty(), &KeyEnv::default()).unwrap_err();
    assert!(error.to_string().contains("side files are not cacheable"));
}

fn elf64le_relocatable(payload: &[u8]) -> Vec<u8> {
    let mut object = vec![0_u8; 64];
    object[..4].copy_from_slice(b"\x7fELF");
    object[4] = 2; // ELFCLASS64
    object[5] = 1; // ELFDATA2LSB
    object[6] = 1; // EV_CURRENT
    object[16..18].copy_from_slice(&1_u16.to_le_bytes()); // ET_REL
    object[18..20].copy_from_slice(&62_u16.to_le_bytes()); // EM_X86_64
    object[20..24].copy_from_slice(&1_u32.to_le_bytes());
    object[52..54].copy_from_slice(&64_u16.to_le_bytes());
    object[58..60].copy_from_slice(&64_u16.to_le_bytes());
    object[60..62].copy_from_slice(&3_u16.to_le_bytes());
    object[62..64].copy_from_slice(&2_u16.to_le_bytes());

    let payload_offset = object.len();
    object.extend_from_slice(payload);
    let names_offset = object.len();
    let names = b"\0.data\0.shstrtab\0";
    object.extend_from_slice(names);
    while !object.len().is_multiple_of(8) {
        object.push(0);
    }
    let section_offset = object.len();
    object.resize(section_offset + 3 * 64, 0);
    object[40..48].copy_from_slice(&(section_offset as u64).to_le_bytes());

    let payload_header = section_offset + 64;
    object[payload_header..payload_header + 4].copy_from_slice(&1_u32.to_le_bytes());
    object[payload_header + 4..payload_header + 8].copy_from_slice(&1_u32.to_le_bytes());
    object[payload_header + 24..payload_header + 32]
        .copy_from_slice(&(payload_offset as u64).to_le_bytes());
    object[payload_header + 32..payload_header + 40]
        .copy_from_slice(&(payload.len() as u64).to_le_bytes());
    object[payload_header + 48..payload_header + 56].copy_from_slice(&1_u64.to_le_bytes());

    let names_header = section_offset + 2 * 64;
    object[names_header..names_header + 4].copy_from_slice(&7_u32.to_le_bytes());
    object[names_header + 4..names_header + 8].copy_from_slice(&3_u32.to_le_bytes());
    object[names_header + 24..names_header + 32]
        .copy_from_slice(&(names_offset as u64).to_le_bytes());
    object[names_header + 32..names_header + 40]
        .copy_from_slice(&(names.len() as u64).to_le_bytes());
    object[names_header + 48..names_header + 56].copy_from_slice(&1_u64.to_le_bytes());
    object
}

/// A minimal single-object GNU `ar` archive (no symtab / long-name table).
fn gnu_ar_raw_named_object(name: &str, object: &[u8]) -> Vec<u8> {
    assert!(!name.is_empty() && name.len() <= 15 && !name.contains('/'));
    let mut a = b"!<arch>\n".to_vec();
    let member_name = format!("{name}/");
    let mut h = format!("{member_name:<16}").into_bytes();
    h.extend_from_slice(format!("{:<12}", 0).as_bytes()); // mtime
    h.extend_from_slice(format!("{:<6}", 0).as_bytes()); // uid
    h.extend_from_slice(format!("{:<6}", 0).as_bytes()); // gid
    h.extend_from_slice(format!("{:<8}", "100644").as_bytes()); // mode
    h.extend_from_slice(format!("{:<10}", object.len()).as_bytes()); // size
    h.extend_from_slice(b"`\n");
    assert_eq!(h.len(), 60);
    a.extend_from_slice(&h);
    a.extend_from_slice(object);
    if object.len() % 2 == 1 {
        a.push(b'\n');
    }
    a
}

fn gnu_ar_one_object(payload: &[u8]) -> Vec<u8> {
    gnu_ar_named_object("object.o", payload)
}

fn gnu_ar_named_object(name: &str, payload: &[u8]) -> Vec<u8> {
    gnu_ar_raw_named_object(name, &elf64le_relocatable(payload))
}

#[test]
fn hash_static_lib_caches_and_is_namespace_isolated() {
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::persistent(&dir.path().join("index.db"));
    let lib = dir.path().join("libbig.a");
    // >MIN_PERSISTED_HASH_BYTES so it takes the cached path.
    std::fs::write(&lib, gnu_ar_one_object(&vec![0x41u8; 70_000])).unwrap();

    let portable = fh.hash_static_lib(&lib).unwrap();
    assert!(
        portable.starts_with("gnu-ar-v2:"),
        "a GNU archive gets the structural member digest"
    );
    // Second call returns the SAME value (cache round-trip, not corruption).
    assert_eq!(fh.hash_static_lib(&lib).unwrap(), portable);

    // Namespace isolation: a whole-file hash of the SAME path is a plain-hex
    // digest under a different cache row — it must not be the static-lib value.
    let whole = fh.hash(&lib).unwrap();
    assert!(!whole.starts_with("gnu-ar-v2:"));
    assert_ne!(whole, portable);
    // And the static-lib digest is still the portable one after `hash` ran.
    assert_eq!(fh.hash_static_lib(&lib).unwrap(), portable);
}

#[test]
fn hash_static_lib_gnu_longname_archive_is_checkout_independent() {
    // Every `cc` archive on Linux has a `//` table whose header GNU `ar`
    // leaves blank apart from name and size. Two checkouts that build the
    // same members must get the same structural digest, not a path-bound one.
    let bytes = crate::native_archive::gnu_crs_longname_archive_for_tests(b"payload");
    let fh = FileHasher::new();
    let mut digests = Vec::new();
    for checkout in ["checkout-a", "checkout-b"] {
        let dir = tempfile::tempdir().unwrap();
        let lib = dir.path().join(checkout).join("libprobe.a");
        std::fs::create_dir_all(lib.parent().unwrap()).unwrap();
        std::fs::write(&lib, &bytes).unwrap();
        for usage in [StaticLibUse::Bundled, StaticLibUse::Linked] {
            let digest = fh.hash_static_lib_for(&lib, usage).unwrap();
            assert!(digest.starts_with("gnu-ar-v2:"), "{usage:?}: {digest}");
            digests.push(digest);
        }
    }
    assert!(digests.windows(2).all(|pair| pair[0] == pair[1]));
}

#[test]
fn hash_static_lib_ignores_legacy_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::persistent(&dir.path().join("index.db"));
    let lib = dir.path().join("libbig.a");
    std::fs::write(&lib, gnu_ar_one_object(&vec![0x41_u8; 70_000])).unwrap();

    let fingerprint = FileFingerprint::from_path(&lib).unwrap();
    let legacy_key = FileFingerprint {
        path: format!("static-ar-v1\0{}", fingerprint.path),
        ..fingerprint.clone()
    };
    let legacy_v2_key = FileFingerprint {
        path: format!("static-ar-v2\0{}", fingerprint.path),
        ..fingerprint.clone()
    };
    let legacy_v3_key = FileFingerprint {
        path: format!("static-ar-v3\0{}", fingerprint.path),
        ..fingerprint.clone()
    };
    let legacy_v4_key = FileFingerprint {
        path: format!("static-ar-v4\0{}", fingerprint.path),
        ..fingerprint.clone()
    };
    let legacy_v5_key = FileFingerprint {
        path: format!("static-ar-v5\0{}", fingerprint.path),
        ..fingerprint.clone()
    };
    let legacy_v6_key = FileFingerprint {
        path: format!("static-ar-v6\0{}", fingerprint.path),
        ..fingerprint.clone()
    };
    let legacy_v7_key = FileFingerprint {
        path: format!("static-ar-v7\0{}", fingerprint.path),
        ..fingerprint.clone()
    };
    let legacy_v8_key = FileFingerprint {
        path: format!("static-ar-v8\0{}", fingerprint.path),
        ..fingerprint.clone()
    };
    let legacy_v9_key = FileFingerprint {
        path: format!("static-ar-v9\0{}", fingerprint.path),
        ..fingerprint.clone()
    };
    let current_key = FileFingerprint {
        path: format!("static-ar-v10\0{}", fingerprint.path),
        ..fingerprint
    };
    let cache = fh.cache.as_ref().expect("persistent cache opens");
    cache
        .put(&legacy_key, "legacy-whole-file-sentinel")
        .unwrap();
    cache.put(&legacy_v2_key, "legacy-member-sentinel").unwrap();
    cache
        .put(&legacy_v3_key, "legacy-unguarded-object-sentinel")
        .unwrap();
    cache
        .put(&legacy_v4_key, "legacy-unguarded-macho-sentinel")
        .unwrap();
    cache
        .put(&legacy_v5_key, "legacy-path-bound-dwarf-sentinel")
        .unwrap();
    cache
        .put(&legacy_v6_key, "legacy-path-bound-blank-longname-sentinel")
        .unwrap();

    cache
        .put(&legacy_v7_key, "legacy-path-bound-bsd-elf-sentinel")
        .unwrap();
    cache
        .put(&legacy_v8_key, "legacy-path-bound-coff-sentinel")
        .unwrap();
    cache
        .put(&legacy_v9_key, "legacy-path-bound-import-library-sentinel")
        .unwrap();

    let computed = fh.hash_static_lib(&lib).unwrap();
    assert!(computed.starts_with("gnu-ar-v2:"));
    assert_ne!(computed, "legacy-whole-file-sentinel");
    assert_ne!(computed, "legacy-member-sentinel");
    assert_ne!(computed, "legacy-unguarded-object-sentinel");
    assert_ne!(computed, "legacy-unguarded-macho-sentinel");
    assert_ne!(computed, "legacy-path-bound-dwarf-sentinel");
    assert_ne!(computed, "legacy-path-bound-blank-longname-sentinel");
    assert_ne!(computed, "legacy-path-bound-bsd-elf-sentinel");
    assert_ne!(computed, "legacy-path-bound-coff-sentinel");
    assert_ne!(computed, "legacy-path-bound-import-library-sentinel");
    fh.flush_memo_as_if_settled();
    assert_eq!(cache.get(&current_key).unwrap(), Some(computed.clone()));
    assert_eq!(fh.hash_static_lib(&lib).unwrap(), computed);
}

#[test]
fn hash_static_lib_v3_memo_cannot_bypass_object_gate() {
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::persistent(&dir.path().join("index.db"));
    let lib = dir.path().join("libbitcode.a");
    let mut bitcode = vec![0_u8; 70_000];
    bitcode[..4].copy_from_slice(b"BC\xc0\xde");
    std::fs::write(&lib, gnu_ar_raw_named_object("bitcode.o", &bitcode)).unwrap();

    let fingerprint = FileFingerprint::from_path(&lib).unwrap();
    let stale_key = FileFingerprint {
        path: format!("static-ar-v3\0{}", fingerprint.path),
        ..fingerprint
    };
    let cache = fh.cache.as_ref().expect("persistent cache opens");
    cache.put(&stale_key, "gnu-ar-v2:unguarded").unwrap();

    let computed = fh.hash_static_lib(&lib).unwrap();
    assert!(computed.starts_with("path-ar-v1:"));
    assert_ne!(computed, "gnu-ar-v2:unguarded");
}

#[test]
fn static_lib_fallback_binds_lexical_archive_path() {
    let dir = tempfile::tempdir().unwrap();
    let first_dir = dir.path().join("PerfUtils");
    let second_dir = dir.path().join("OtherName");
    std::fs::create_dir_all(&first_dir).unwrap();
    std::fs::create_dir_all(&second_dir).unwrap();
    let first = first_dir.join("libsame.a");
    let second = second_dir.join("libsame.a");
    std::fs::write(&first, b"unsupported but identical archive bytes").unwrap();
    std::fs::write(&second, b"unsupported but identical archive bytes").unwrap();

    let fh = FileHasher::new();
    let first_hash = fh.hash_static_lib(&first).unwrap();
    let second_hash = fh.hash_static_lib(&second).unwrap();
    assert!(first_hash.starts_with("path-ar-v1:"));
    assert!(second_hash.starts_with("path-ar-v1:"));
    assert_ne!(first_hash, second_hash);
}

#[test]
fn only_an_rlib_shares_identical_opaque_archive_bytes_across_checkouts() {
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::new();
    let left = dir.path().join("checkout-a/lib/probe.lib");
    let right = dir.path().join("checkout-b/lib/probe.lib");
    let bytes = crate::native_archive::closed_coff_archive_for_tests(b"original");
    for file in [&left, &right] {
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, &bytes).unwrap();
    }
    let hash = |p: &Path, usage| fh.hash_static_lib_for(p, usage).unwrap();
    let portable = hash(&left, StaticLibUse::Rlib);
    assert!(portable.starts_with("rlib-ar-v1:"));
    assert_eq!(portable, hash(&right, StaticLibUse::Rlib));
    // Even an ld64 link under -oso_prefix has no proof for an opaque member.
    for usage in [StaticLibUse::Linked, StaticLibUse::Bundled] {
        assert_ne!(hash(&left, usage), hash(&right, usage));
    }
    let renamed = right.with_file_name("libprobe.a");
    std::fs::copy(&right, &renamed).unwrap();
    assert_ne!(portable, hash(&renamed, StaticLibUse::Rlib));
    std::fs::write(
        &right,
        crate::native_archive::closed_coff_archive_for_tests(b"changed"),
    )
    .unwrap();
    assert_ne!(portable, hash(&right, StaticLibUse::Rlib));
    std::fs::write(&right, b"!<thin>\n").unwrap();
    assert!(fh.hash_static_lib_for(&right, StaticLibUse::Rlib).is_err());
    std::fs::write(&right, b"not a regular archive").unwrap();
    assert!(hash(&right, StaticLibUse::Rlib).starts_with("path-ar-v1:"));
}

/// An rlib that unpacks an MSVC library `cc` built in another build directory
/// gets the same loose variant: the library's own directory is left out of
/// its member and object names. Its raw variant still keys the exact bytes,
/// and a change to the code changes both.
#[test]
fn an_unpacked_msvc_library_keys_its_loose_variant_across_build_directories() {
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::new();
    let write = |tree: &str, code: &[u8]| {
        let out = dir.path().join(tree).join("debug/build/blake3/cf1e/out");
        std::fs::create_dir_all(&out).unwrap();
        let lib = out.join("blake3_avx512_assembly.lib");
        let archive =
            crate::native_archive::cc_msvc_archive_for_tests(&out.display().to_string(), code);
        std::fs::write(&lib, archive).unwrap();
        lib
    };
    let left = write("build-a", b"\x48\x31\xc0\xc3");
    let right = write("other-build-b", b"\x48\x31\xc0\xc3");
    let changed = write("build-c", b"\x48\x31\xc0\x90");
    let split = |p: &Path| {
        let digest = fh.hash_static_lib_for(p, StaticLibUse::LooseCoff).unwrap();
        let (raw, loose) = digest.split_once('\0').expect("a loose variant");
        (raw.to_owned(), loose.to_owned())
    };
    let (left_raw, left_loose) = split(&left);
    let (right_raw, right_loose) = split(&right);
    let (changed_raw, changed_loose) = split(&changed);
    assert!(left_loose.starts_with("coff-rlib-v2:"), "{left_loose}");
    assert_eq!(left_loose, right_loose);
    assert_ne!(left_raw, right_raw);
    assert_ne!(left_loose, changed_loose);
    assert_ne!(left_raw, changed_raw);
}

/// An unpacked MSVC library the directory-free digest cannot read (here an
/// object with an optional header) keeps the loose variant that leaves out
/// only member dates.
#[test]
fn an_unpacked_msvc_library_the_portable_digest_refuses_keeps_the_date_free_variant() {
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::new();
    let mut bytes = crate::native_archive::indexed_coff_archive_for_tests(b"payload");
    let object = bytes.windows(2).rposition(|w| w == b"`\n").unwrap() + 2;
    bytes[object + 16] = 1;
    let loose = |tree: &str, bytes: &[u8]| {
        let lib = dir.path().join(tree).join("probe.lib");
        std::fs::create_dir_all(lib.parent().unwrap()).unwrap();
        std::fs::write(&lib, bytes).unwrap();
        let digest = fh
            .hash_static_lib_for(&lib, StaticLibUse::LooseCoff)
            .unwrap();
        digest
            .split_once('\0')
            .expect("a loose variant")
            .1
            .to_owned()
    };
    let first = loose("first", &bytes);
    assert!(first.starts_with("coff-rlib-v1:"), "{first}");
    let header = object - 60;
    assert_ne!(&bytes[header + 16..header + 28], b"1750000000  ");
    bytes[header + 16..header + 28].copy_from_slice(b"1750000000  ");
    assert_eq!(loose("redated", &bytes), first);
}

/// A link through Cargo's `OUT_DIR` symlink into a sealed hermetic
/// directory keys the archive by content; anything else stays resolved.
#[cfg(unix)]
#[test]
fn an_archive_linked_through_a_sealed_out_dir_counts_as_under_the_root() {
    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path().join("w/target/debug");
    let sealed = dir.path().join("cache/out-dirs/v2").join("ef".repeat(16));
    let shared = sealed.join("debug/build/z-1/out");
    std::fs::create_dir_all(&shared).unwrap();
    std::fs::write(shared.join("libz.a"), b"!<arch>\n").unwrap();
    std::fs::create_dir_all(profile.join("build/z-1")).unwrap();
    let out = profile.join("build/z-1/out");
    std::os::unix::fs::symlink(&shared, &out).unwrap();
    let archive = out.join("libz.a");
    let resolved = resolved_path(&archive);

    assert!(
        !hermetic_archive_under(&archive, &resolved, &profile),
        "not sealed"
    );
    std::fs::write(sealed.join(".kache-sealed"), b"{}").unwrap();
    assert!(hermetic_archive_under(&archive, &resolved, &profile));
    assert!(
        !hermetic_archive_under(&archive, &resolved, &dir.path().join("elsewhere")),
        "spelled outside the root"
    );
    let plain = profile.join("deps/libq.a");
    std::fs::create_dir_all(plain.parent().unwrap()).unwrap();
    std::fs::write(&plain, b"!<arch>\n").unwrap();
    assert!(
        !hermetic_archive_under(&plain, &resolved_path(&plain), &resolved_path(&profile)),
        "an archive that resolves under the root needs no exception"
    );

    let bin = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/main.rs".to_string(),
        "--crate-type".to_string(),
        "bin".to_string(),
    ])
    .unwrap();
    let root = resolved_path(&profile);
    assert_eq!(
        oso_archive_use(&bin, &archive, &profile, &root),
        StaticLibUse::Bundled
    );
    assert_eq!(
        oso_archive_use(&bin, &resolved, &profile, &root),
        StaticLibUse::Linked,
        "named by the sealed path itself, the link keeps that path"
    );
    assert_eq!(
        oso_archive_use(&bin, &plain, &profile, &root),
        StaticLibUse::Bundled
    );
    assert_eq!(
        oso_archive_use(&bin, Path::new("/opt/lib/libz.a"), &profile, &root),
        StaticLibUse::Linked
    );
}

/// `cc` writes the directory it built an MSVC library in into the library,
/// at a length that moves every offset after it. A unit that links the
/// library, or only names it in a check, keys it without that directory; a
/// unit whose output copies its members stays bound to the path.
#[test]
fn a_linked_or_checked_msvc_library_keys_the_same_in_any_build_directory() {
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::new();
    let build = |checkout: &str, code: &[u8]| {
        let out = dir.path().join(checkout).join("debug/build/ring-1/out");
        std::fs::create_dir_all(&out).unwrap();
        let resolved = fh.resolve_path(&out).unwrap();
        let lib = out.join("ring_core.lib");
        std::fs::write(
            &lib,
            crate::native_archive::cc_msvc_archive_for_tests(resolved.to_str().unwrap(), code),
        )
        .unwrap();
        lib
    };
    let short = build("a", b"code");
    let long = build("a-much-longer-checkout-name", b"code");
    assert_ne!(
        std::fs::metadata(&short).unwrap().len(),
        std::fs::metadata(&long).unwrap().len()
    );
    let hash = |lib: &Path, usage| fh.hash_static_lib_for(lib, usage).unwrap();
    for usage in [StaticLibUse::Linked, StaticLibUse::Metadata] {
        let digest = hash(&short, usage);
        assert!(digest.starts_with("coff-ar-v1:"), "{usage:?}: {digest}");
        assert_eq!(digest, hash(&long, usage), "{usage:?}");
    }
    // An rlib or staticlib copies the members, paths included.
    for usage in [
        StaticLibUse::Rlib,
        StaticLibUse::Bundled,
        StaticLibUse::LinkedAndBundled,
    ] {
        assert_ne!(hash(&short, usage), hash(&long, usage), "{usage:?}");
    }
    // An archive kache cannot read keeps its path in a check too.
    let opaque = short.with_file_name("opaque.lib");
    std::fs::write(&opaque, b"not an archive kache can read").unwrap();
    assert!(hash(&opaque, StaticLibUse::Metadata).starts_with("path-ar-v1:"));
    // Changed content keys differently, and so does another file name.
    let changed = build("c", b"other code");
    let renamed = short.with_file_name("ring_core_other.lib");
    std::fs::copy(&short, &renamed).unwrap();
    for usage in [StaticLibUse::Linked, StaticLibUse::Metadata] {
        assert_ne!(hash(&short, usage), hash(&changed, usage), "{usage:?}");
        assert_ne!(hash(&short, usage), hash(&renamed, usage), "{usage:?}");
    }
}

/// A metadata-only compile of a library or staticlib only names the archive;
/// one of a bin or test names it the way its link would. A unit that links
/// the archive and also writes an rlib or staticlib copies it.
#[test]
fn an_archive_use_follows_what_the_unit_writes() {
    let archive = Path::new("/w/target/debug/build/s-1/out/libfoo.a");
    let use_of = |crate_types: &[&str], test: bool, emit: &str| {
        let mut argv = vec!["rustc".to_string(), "src/lib.rs".to_string()];
        for crate_type in crate_types {
            argv.extend(["--crate-type".to_string(), (*crate_type).to_string()]);
        }
        argv.push(format!("--emit={emit}"));
        if test {
            argv.push("--test".to_string());
        }
        linked_archive_use(&RustcArgs::parse(&argv).unwrap(), archive, None)
    };
    let check = "dep-info,metadata";
    let build = "dep-info,metadata,link";
    for (crate_types, test, emit, expected) in [
        (&["lib"][..], false, check, StaticLibUse::Metadata),
        (&["staticlib"], false, check, StaticLibUse::Metadata),
        (&["lib"], true, check, StaticLibUse::Linked),
        (&["bin"], false, check, StaticLibUse::Linked),
        (&["lib", "cdylib"], false, check, StaticLibUse::Linked),
        (&["lib"], false, build, StaticLibUse::Rlib),
        (&["staticlib"], false, build, StaticLibUse::Bundled),
        (&["bin"], false, "link", StaticLibUse::Linked),
        (&["cdylib"], false, build, StaticLibUse::Linked),
        (&["lib"], true, build, StaticLibUse::Linked),
        (
            &["lib", "cdylib"],
            false,
            build,
            StaticLibUse::LinkedAndBundled,
        ),
        (
            &["staticlib", "cdylib"],
            false,
            build,
            StaticLibUse::LinkedAndBundled,
        ),
        (
            &["rlib", "bin"],
            false,
            build,
            StaticLibUse::LinkedAndBundled,
        ),
    ] {
        assert_eq!(
            use_of(crate_types, test, emit),
            expected,
            "{crate_types:?} test={test} emit={emit}"
        );
    }
}

/// A unit that does not link bundles the archive. A link reads it by path
/// unless the injected `-oso_prefix` root covers it.
#[test]
fn linked_archive_use_follows_output_and_oso_root() {
    let root = Path::new("/w/target/debug");
    let under = Path::new("/w/target/debug/build/s-1/out/libfoo.a");
    let outside = Path::new("/opt/lib/libfoo.a");
    let use_of = |crate_type: &str, test: bool, archive: &Path, oso_root: Option<&Path>| {
        let mut argv = vec![
            "rustc".to_string(),
            "src/lib.rs".to_string(),
            "--crate-type".to_string(),
            crate_type.to_string(),
        ];
        if test {
            argv.push("--test".to_string());
        }
        linked_archive_use(&RustcArgs::parse(&argv).unwrap(), archive, oso_root)
    };
    assert_eq!(
        use_of("staticlib", false, outside, None),
        StaticLibUse::Bundled
    );
    for crate_type in ["lib", "rlib"] {
        assert_eq!(
            use_of(crate_type, false, outside, None),
            StaticLibUse::Rlib,
            "{crate_type}"
        );
    }
    for crate_type in ["bin", "cdylib", "proc-macro"] {
        assert_eq!(
            use_of(crate_type, false, outside, None),
            StaticLibUse::Linked,
            "{crate_type}"
        );
    }
    assert_eq!(use_of("lib", true, outside, None), StaticLibUse::Linked);
    assert_eq!(
        use_of("bin", false, under, Some(root)),
        StaticLibUse::Bundled,
        "the injected prefix strips an archive under its root"
    );
    assert_eq!(
        use_of("bin", false, outside, Some(root)),
        StaticLibUse::Linked
    );
    assert_eq!(use_of("bin", false, under, None), StaticLibUse::Linked);
}

/// A DWARF-bearing Mach-O archive shares its structural digest across
/// checkouts only when rustc bundles it into an rlib. An invocation that
/// links it itself writes the archive's absolute path into `N_OSO`, so
/// the digest stays path-bound there.
#[test]
fn linked_dwarf_archive_stays_path_bound() {
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::new();
    let hash_in = |name: &str, bytes: &[u8], usage: StaticLibUse| {
        let lib_dir = dir.path().join(name);
        std::fs::create_dir_all(&lib_dir).unwrap();
        let lib = lib_dir.join("libprobe.a");
        std::fs::write(&lib, bytes).unwrap();
        fh.hash_static_lib_for(&lib, usage).unwrap()
    };

    let dwarf = crate::native_archive::dwarf_bsd_archive_for_tests(b"debug");
    let bundled = hash_in("a", &dwarf, StaticLibUse::Bundled);
    assert!(bundled.starts_with("bsd-ar-v2:"));
    assert_eq!(bundled, hash_in("b", &dwarf, StaticLibUse::Bundled));

    let linked = hash_in("a", &dwarf, StaticLibUse::Linked);
    assert!(linked.starts_with("path-ar-v1:"));
    assert_ne!(linked, hash_in("b", &dwarf, StaticLibUse::Linked));
    // The unqualified method is the linked reading.
    assert_eq!(
        fh.hash_static_lib(&dir.path().join("a").join("libprobe.a"))
            .unwrap(),
        linked
    );

    // Without DWARF, a linked archive keeps the structural digest.
    let plain = gnu_ar_one_object(b"object");
    let linked_plain = hash_in("c", &plain, StaticLibUse::Linked);
    assert!(linked_plain.starts_with("gnu-ar-v2:"));
    assert_eq!(linked_plain, hash_in("d", &plain, StaticLibUse::Linked));
}

#[test]
fn hash_static_lib_memo_rows_are_per_use() {
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::persistent(&dir.path().join("index.db"));
    let lib = dir.path().join("libbig.a");
    // Large enough for the persistent memo.
    std::fs::write(
        &lib,
        crate::native_archive::dwarf_bsd_archive_for_tests(&vec![0x41_u8; 70_000]),
    )
    .unwrap();

    let bundled = fh.hash_static_lib_for(&lib, StaticLibUse::Bundled).unwrap();
    let linked = fh.hash_static_lib_for(&lib, StaticLibUse::Linked).unwrap();
    assert!(bundled.starts_with("bsd-ar-v2:"));
    assert!(linked.starts_with("path-ar-v1:"));
    assert_eq!(
        fh.hash_static_lib_for(&lib, StaticLibUse::Bundled).unwrap(),
        bundled
    );

    fh.flush_memo_as_if_settled();
    let fingerprint = FileFingerprint::from_path(&lib).unwrap();
    let cache = fh.cache.as_ref().expect("persistent cache opens");
    for (namespace, expected) in [
        ("static-ar-v8-bundled", &bundled),
        ("static-ar-v10", &linked),
    ] {
        let key = FileFingerprint {
            path: format!("{namespace}\0{}", fingerprint.path),
            ..fingerprint.clone()
        };
        assert_eq!(cache.get(&key).unwrap().as_ref(), Some(expected));
    }
}

/// Archives under `MIN_PERSISTED_HASH_BYTES` are hashed without a memo
/// row; one of exactly that size gets a row.
#[test]
fn hash_static_lib_memo_threshold_is_exclusive() {
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::persistent(&dir.path().join("index.db"));
    let cache = fh.cache.as_ref().expect("persistent cache opens");
    let threshold = usize::try_from(MIN_PERSISTED_HASH_BYTES).unwrap();
    for (name, len, memoized) in [
        ("libsmall.a", threshold - 1, false),
        ("libexact.a", threshold, true),
    ] {
        let lib = dir.path().join(name);
        std::fs::write(&lib, vec![b'x'; len]).unwrap();
        let hash = fh.hash_static_lib(&lib).unwrap();
        fh.flush_memo_as_if_settled();
        let fingerprint = FileFingerprint::from_path(&lib).unwrap();
        let key = FileFingerprint {
            path: format!("static-ar-v10\0{}", fingerprint.path),
            ..fingerprint
        };
        let expected = memoized.then_some(hash);
        assert_eq!(cache.get(&key).unwrap(), expected, "{name}");
    }
}

#[test]
fn thin_static_archive_is_uncacheable() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("libthin.a");
    std::fs::write(&archive, b"!<thin>\n").unwrap();

    let error = FileHasher::new().hash_static_lib(&archive).unwrap_err();
    assert!(error.to_string().contains("external members"));
}

/// The cardinal #421 false hit: a `static=` native lib whose content changes
/// in place (same `-l` name, same normalized `-L` path) must change the key.
#[test]
fn native_static_lib_content_change_changes_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let libdir = dir.path().join("out");
    std::fs::create_dir_all(&libdir).unwrap();
    let lib = libdir.join("libfoo.a");
    std::fs::write(&lib, b"v1 archive bytes").unwrap();
    let search = format!("native={}", libdir.display());
    let flags = ["-L", search.as_str(), "-l", "static=foo"];

    let k1 = key_of(&flag_base(&source, &flags));
    std::fs::write(&lib, b"v2 archive bytes - DIFFERENT").unwrap();
    let k2 = key_of(&flag_base(&source, &flags));
    assert_ne!(
        k1, k2,
        "a native static lib content change must change the key (#421)"
    );
    // Content-addressed: the original bytes reproduce the original key.
    std::fs::write(&lib, b"v1 archive bytes").unwrap();
    let k3 = key_of(&flag_base(&source, &flags));
    assert_eq!(k1, k3, "identical bytes must reproduce the key");
}

/// `cc::Build::compile` emits its OUT_DIR for every archive it creates.
/// Repeating that directory must not make the one archive uncacheable.
#[test]
fn duplicate_native_search_dir_keeps_static_lib_cacheable() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let libdir = dir.path().join("out");
    std::fs::create_dir_all(&libdir).unwrap();
    std::fs::write(libdir.join("libfoo.a"), b"archive bytes").unwrap();
    let search = format!("native={}", libdir.display());
    let flags = [
        "-L",
        search.as_str(),
        "-L",
        search.as_str(),
        "-l",
        "static=foo",
    ];

    assert!(!key_of(&flag_base(&source, &flags)).is_empty());
}

/// A `dylib=` lib is referenced at runtime, not bundled into the output, so
/// its content must NOT enter the key (guards against over-keying).
/// Generic `-l` keying, checked on hosts that do not probe native MSVC
/// inputs. On a Windows host the library must exist (fail closed), so the
/// Windows shape lives in the `windows_*` tests with an injected probe.
#[cfg(not(windows))]
#[test]
fn native_dylib_content_does_not_change_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let libdir = dir.path().join("out");
    std::fs::create_dir_all(&libdir).unwrap();
    let lib = libdir.join("libfoo.so");
    let mut bytes = apple_install_name::tests::dylib("@rpath/libfoo.so", false, true);
    bytes.extend_from_slice(b"code v1");
    std::fs::write(&lib, &bytes).unwrap();
    let search = format!("native={}", libdir.display());
    let flags = ["-L", search.as_str(), "-l", "dylib=foo"];

    let k1 = key_of(&flag_base(&source, &flags));
    bytes.extend_from_slice(b"changed code");
    std::fs::write(&lib, &bytes).unwrap();
    let k2 = key_of(&flag_base(&source, &flags));
    assert_eq!(k1, k2, "a dynamic lib's content must not key the consumer");
}

/// rustc's default `-L` kind is `all`, which searches native libs too, so a
/// `static=` lib found under `-L all=<dir>` must be content-keyed (#421).
#[test]
fn native_static_lib_in_all_search_dir_is_keyed() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let libdir = dir.path().join("out");
    std::fs::create_dir_all(&libdir).unwrap();
    let lib = libdir.join("libfoo.a");
    std::fs::write(&lib, b"v1 archive bytes").unwrap();
    let search = format!("all={}", libdir.display());
    let flags = ["-L", search.as_str(), "-l", "static=foo"];

    let k1 = key_of(&flag_base(&source, &flags));
    std::fs::write(&lib, b"v2 archive bytes - DIFFERENT").unwrap();
    let k2 = key_of(&flag_base(&source, &flags));
    assert_ne!(
        k1, k2,
        "a static lib under `-L all=` must be content-keyed too (#421)"
    );
}

/// Argv for an rlib, where a build-script archive does its damage: rustc
/// copies the archive into the rlib and every later link reads that copy.
fn rlib_base(source: &Path, extra: &[&str]) -> Vec<String> {
    let mut args: Vec<String> = ["rustc", "--crate-name", "mylib", "--crate-type", "lib"]
        .map(String::from)
        .into();
    args.push(source.to_string_lossy().into_owned());
    args.extend(extra.iter().map(|s| s.to_string()));
    args
}

/// A build script can name its archive with link modifiers:
/// `static:+whole-archive=foo` still reads `libfoo.a`, and
/// `static:+verbatim=foo.a` reads `foo.a`. Either is bundled like a plain
/// `static=foo`, so rebuilding the archive in place must change the key.
#[test]
fn native_static_lib_named_with_modifiers_is_content_keyed() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let libdir = dir.path().join("out");
    std::fs::create_dir_all(&libdir).unwrap();
    let search = format!("native={}", libdir.display());

    for (spec, file) in [
        ("static:+whole-archive=foo", "libfoo.a"),
        ("static:+verbatim=foo.a", "foo.a"),
    ] {
        let lib = libdir.join(file);
        let flags = ["-L", search.as_str(), "-l", spec];
        std::fs::write(&lib, b"v1 archive bytes").unwrap();
        let k1 = key_of(&rlib_base(&source, &flags));
        std::fs::write(&lib, b"v2 archive bytes - DIFFERENT").unwrap();
        let k2 = key_of(&rlib_base(&source, &flags));
        assert_ne!(k1, k2, "{spec}: a rebuilt archive must change the key");
        std::fs::write(&lib, b"v1 archive bytes").unwrap();
        let k3 = key_of(&rlib_base(&source, &flags));
        assert_eq!(k1, k3, "{spec}: identical bytes must reproduce the key");
        std::fs::remove_file(&lib).unwrap();
    }
}

/// `static=foo:bar` makes rustc link `bar` wherever a `#[link]` attribute
/// names `foo`. Which archive that reads is not modelled, and keying it by
/// name could restore an rlib bundling an older archive, so the key fails.
#[test]
fn renamed_native_static_lib_is_not_cacheable() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let libdir = dir.path().join("out");
    std::fs::create_dir_all(&libdir).unwrap();
    std::fs::write(libdir.join("libfoo.a"), b"archive bytes").unwrap();
    std::fs::write(libdir.join("libbar.a"), b"archive bytes").unwrap();
    let search = format!("native={}", libdir.display());
    let flags = ["-L", search.as_str(), "-l", "static=foo:bar"];

    let parsed = RustcArgs::parse(&rlib_base(&source, &flags)).unwrap();
    let error = compute_cache_key(
        &parsed,
        &FileHasher::new(),
        &PathNormalizer::empty(),
        &KeyEnv::default(),
    )
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("is not cacheable"),
        "a renamed static lib must fail the key: {error:#}"
    );
}

/// A `dylib` lib is referenced, not copied into the rlib, so its bytes
/// stay out of the key while `static` specs with modifiers are hashed.
/// `+verbatim` names the file itself, so a `dylib` wrongly taken for a
/// `static` would be found and hashed.
#[test]
fn native_dylib_stays_name_only_for_an_rlib() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let libdir = dir.path().join("out");
    std::fs::create_dir_all(&libdir).unwrap();
    let lib = libdir.join("libfoo.so");
    let search = format!("native={}", libdir.display());

    for spec in ["dylib=foo", "dylib:+verbatim=libfoo.so"] {
        let flags = ["-L", search.as_str(), "-l", spec];
        std::fs::write(&lib, b"so v1").unwrap();
        let k1 = key_of(&rlib_base(&source, &flags));
        std::fs::write(&lib, b"so v2 changed").unwrap();
        let k2 = key_of(&rlib_base(&source, &flags));
        assert_eq!(
            k1, k2,
            "{spec}: a dynamic lib's content must not key the rlib"
        );
    }
}

/// A Cargo build tree: `<tmp>/target/debug/deps` for outputs and a build
/// script's `<tmp>/target/debug/build/s-1/out`, plus a dir outside it.
struct NativeTree {
    _tmp: tempfile::TempDir,
    target: PathBuf,
    deps: PathBuf,
    out: PathBuf,
    elsewhere: PathBuf,
}

fn native_tree() -> NativeTree {
    let tmp = tempfile::tempdir().unwrap();
    let target = tmp.path().join("target");
    let deps = target.join("debug/deps");
    let out = target.join("debug/build/s-1/out");
    let elsewhere = tmp.path().join("elsewhere/lib");
    for dir in [&deps, &out, &elsewhere] {
        std::fs::create_dir_all(dir).unwrap();
    }
    NativeTree {
        _tmp: tmp,
        target,
        deps,
        out,
        elsewhere,
    }
}

/// Argv for a `crate_type` unit (`test` for a `--test` harness) writing
/// into `out_dir`. Keyed with [`key_of_flags`], so no source is read.
fn unit_args(crate_type: &str, out_dir: &Path, extra: &[&str]) -> Vec<String> {
    let mut args: Vec<String> = ["rustc", "--crate-name", "mylib", "src/lib.rs"]
        .map(String::from)
        .into();
    args.push("--out-dir".to_string());
    args.push(out_dir.display().to_string());
    if crate_type == "test" {
        args.push("--test".to_string());
    } else {
        args.push(format!("--crate-type={crate_type}"));
    }
    args.extend(extra.iter().map(|s| s.to_string()));
    args
}

/// [`key_of_flags`] for a key that may fail.
#[cfg(not(windows))]
fn try_key_of_flags(args: &[String]) -> Result<String> {
    let mut parsed = RustcArgs::parse(args).unwrap();
    parsed.source_file = None;
    compute_cache_key(
        &parsed,
        &FileHasher::new(),
        &PathNormalizer::empty(),
        &KeyEnv::default(),
    )
}

/// Key `argv`, rewrite `file` with new bytes, and key it again.
#[cfg(not(windows))]
fn keys_around_rewrite(argv: &[String], file: &Path) -> (String, String) {
    std::fs::write(file, b"v1 native bytes").unwrap();
    let before = key_of_flags(argv);
    std::fs::write(file, b"v2 native bytes, different").unwrap();
    (before, key_of_flags(argv))
}

/// A Unix link context for `target` with no default dirs, no OUT_DIR, no
/// build tree, no system library dirs and no path rules.
fn unix_context<'a>(target: &'a str, normalizer: &'a PathNormalizer) -> NativeLinkContext<'a> {
    NativeLinkContext {
        native_windows_msvc: false,
        target,
        default_dirs: Vec::new(),
        out_dir: None,
        build_tree: Vec::new(),
        system_dirs: Vec::new(),
        path_normalizer: normalizer,
    }
}

/// [`fold_native_link_inputs`] for `argv` with explicit search dirs and
/// context: the fold's digest and what it reports.
fn fold_inputs(
    argv: &[String],
    native: &[PathBuf],
    framework: &[PathBuf],
    context: &NativeLinkContext<'_>,
) -> Result<(String, KeyedNativeArchives)> {
    let args = RustcArgs::parse(argv).unwrap();
    let mut hasher = blake3::Hasher::new();
    let keyed = fold_native_link_inputs(
        &mut hasher,
        &args,
        &NativeSearchDirs { native, framework },
        context,
        &FileHasher::new(),
        false,
    )?;
    Ok((hasher.finalize().to_hex().to_string(), keyed))
}

#[test]
fn apple_dynamic_install_names_bind_link_keys() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("aarch64-apple-darwin", &normalizer);
    let stub = tree.out.join("libfoo.tbd");
    for crate_type in ["bin", "test", "dylib", "cdylib", "proc-macro"] {
        // Downstream argv can omit -l: the dependency's rlib carries it.
        for extra in [
            vec![],
            vec!["-lfoo"],
            vec!["-ldylib=foo"],
            vec!["-ldylib=foo", "-Ctarget-feature=+crt-static"],
        ] {
            let argv = unit_args(crate_type, &tree.deps, &extra);
            std::fs::write(
                &stub,
                "--- !tapi-tbd\ninstall-name: '/target/one/libfoo.dylib'\n...\n",
            )
            .unwrap();
            let before = fold_inputs(&argv, std::slice::from_ref(&tree.out), &[], &context)
                .unwrap()
                .0;
            std::fs::write(
                &stub,
                "--- !tapi-tbd\ninstall-name: '/target/two/libfoo.dylib'\n...\n",
            )
            .unwrap();
            let after = fold_inputs(&argv, std::slice::from_ref(&tree.out), &[], &context)
                .unwrap()
                .0;
            assert_ne!(
                before, after,
                "{crate_type} {extra:?}: install names reach the linked output"
            );
        }
    }
}

#[test]
fn apple_dylib_and_framework_install_names_bind_link_keys() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("aarch64-apple-darwin", &normalizer);
    let bundle = tree.out.join("Foo.framework");
    std::fs::create_dir(&bundle).unwrap();
    for file in [tree.out.join("libfoo.dylib"), bundle.join("Foo")] {
        let framework = file.parent() == Some(bundle.as_path());
        let native = if framework {
            vec![]
        } else {
            vec![tree.out.clone()]
        };
        let frameworks = if framework {
            vec![tree.out.clone()]
        } else {
            vec![]
        };
        let argv = unit_args("bin", &tree.deps, &[]);
        let fold = || {
            fold_inputs(&argv, &native, &frameworks, &context)
                .unwrap()
                .0
        };
        std::fs::write(
            &file,
            apple_install_name::tests::dylib("/target/one/libfoo.dylib", false, true),
        )
        .unwrap();
        let before = fold();
        std::fs::write(
            &file,
            apple_install_name::tests::dylib("/target/two/libfoo.dylib", false, true),
        )
        .unwrap();
        assert_ne!(before, fold(), "{}", file.display());
        std::fs::remove_file(file).unwrap();
    }
}

/// The key trace shows each install name entry the link key folds, with the
/// search directory's index, under the unit's crate name.
#[test]
fn apple_install_names_are_traced_as_folded() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("aarch64-apple-darwin", &normalizer);
    std::fs::write(
        tree.elsewhere.join("libfoo.dylib"),
        apple_install_name::tests::dylib("/target/one/libfoo.dylib", false, true),
    )
    .unwrap();
    let bundle = tree.out.join("Foo.framework");
    std::fs::create_dir(&bundle).unwrap();
    std::fs::write(
        bundle.join("Foo"),
        apple_install_name::tests::dylib("@rpath/Foo.framework/Foo", false, true),
    )
    .unwrap();
    let argv = unit_args("bin", &tree.deps, &[]);
    let native = [tree.out.clone(), tree.elsewhere.clone()];
    let (folded, log) =
        with_key_trace(|| fold_inputs(&argv, &native, std::slice::from_ref(&tree.out), &context));
    folded.unwrap();
    for line in [
        "[key:mylib] apple_install_name:1/libfoo.dylib=/target/one/libfoo.dylib".to_string(),
        format!(
            "[key:mylib] apple_install_name:0/{}=@rpath/Foo.framework/Foo",
            Path::new("Foo.framework").join("Foo").display()
        ),
    ] {
        assert!(log.contains(&line), "{line}\n{log}");
    }
}

#[test]
fn apple_dynamic_scan_ignores_non_library_entries() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("aarch64-apple-darwin", &normalizer);
    let argv = unit_args("bin", &tree.deps, &[]);
    let fold = || {
        fold_inputs(&argv, std::slice::from_ref(&tree.out), &[], &context)
            .unwrap()
            .0
    };
    let before = fold();
    std::fs::write(tree.out.join("README.txt"), "native library build notes").unwrap();
    assert_eq!(before, fold());
    std::fs::create_dir(tree.out.join("generated.dylib")).unwrap();
    assert_eq!(before, fold());
}

#[test]
fn apple_library_search_keys_bundles_without_an_install_name() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("aarch64-apple-darwin", &normalizer);
    let argv = unit_args("bin", &tree.deps, &[]);
    let dirs = [tree.out.clone(), tree.elsewhere.clone()];
    let fold = || fold_inputs(&argv, &dirs, &[], &context).unwrap().0;
    let library = tree.elsewhere.join("libfoo.dylib");
    std::fs::write(
        &library,
        apple_install_name::tests::dylib("@rpath/libfoo.dylib", false, true),
    )
    .unwrap();
    let only_dylib = fold();

    let bundle = tree.out.join("libfoo.dylib");
    let mut header = [0u8; 32];
    header[..4].copy_from_slice(&0xfeedfacfu32.to_le_bytes());
    header[12..16].copy_from_slice(&8u32.to_le_bytes());
    std::fs::write(&bundle, header).unwrap();
    let (with_bundle, log) = with_key_trace(fold);
    assert_ne!(only_dylib, with_bundle, "a bundle can shadow a later dylib");
    assert!(
        log.contains("[key:mylib] apple_bundle:0/libfoo.dylib"),
        "{log}"
    );

    std::fs::write(
        &bundle,
        apple_install_name::tests::dylib("@rpath/libfoo.dylib", false, true),
    )
    .unwrap();
    assert_ne!(with_bundle, fold(), "a dylib can provide an install name");
}

#[test]
fn apple_dynamic_scan_preserves_system_and_nonlinking_units() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("aarch64-apple-darwin", &normalizer);
    let stub = tree.out.join("libfoo.tbd");
    std::fs::write(stub, "unsupported stub").unwrap();
    for crate_type in ["rlib", "staticlib"] {
        let argv = unit_args(crate_type, &tree.deps, &[]);
        assert!(fold_inputs(&argv, std::slice::from_ref(&tree.out), &[], &context).is_ok());
    }
    let system = NativeLinkContext {
        system_dirs: vec![resolved_path(&tree.out)],
        ..unix_context("aarch64-apple-darwin", &normalizer)
    };
    let argv = unit_args("bin", &tree.deps, &[]);
    assert!(fold_inputs(&argv, std::slice::from_ref(&tree.out), &[], &system).is_ok());
    assert!(fold_inputs(&argv, std::slice::from_ref(&tree.out), &[], &context).is_err());
}

#[test]
fn apple_relative_install_names_share_across_directories() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("aarch64-apple-darwin", &normalizer);
    let argv = unit_args("bin", &tree.deps, &[]);
    for name in [
        "@rpath/libfoo.dylib",
        "@loader_path/libfoo.dylib",
        "@executable_path/libfoo.dylib",
    ] {
        let stub = format!("--- !tapi-tbd\ninstall-name: '{name}'\n...\n");
        std::fs::write(tree.out.join("libfoo.tbd"), &stub).unwrap();
        std::fs::write(tree.elsewhere.join("libfoo.tbd"), &stub).unwrap();
        assert_eq!(
            fold_inputs(&argv, std::slice::from_ref(&tree.out), &[], &context)
                .unwrap()
                .0,
            fold_inputs(&argv, std::slice::from_ref(&tree.elsewhere), &[], &context)
                .unwrap()
                .0
        );
    }
}

#[test]
fn apple_verbatim_extensionless_dylib_install_name_is_keyed() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("aarch64-apple-darwin", &normalizer);
    let path = tree.out.join("foo");
    for flag in ["-ldylib:+verbatim=foo", "-Clink-arg=-l:foo"] {
        let argv = unit_args("bin", &tree.deps, &[flag]);
        std::fs::write(
            &path,
            apple_install_name::tests::dylib("/target/one/foo", false, true),
        )
        .unwrap();
        let before = fold_inputs(&argv, std::slice::from_ref(&tree.out), &[], &context)
            .unwrap()
            .0;
        std::fs::write(
            &path,
            apple_install_name::tests::dylib("/target/two/foo", false, true),
        )
        .unwrap();
        assert_ne!(
            before,
            fold_inputs(&argv, std::slice::from_ref(&tree.out), &[], &context)
                .unwrap()
                .0
        );
    }
}

#[test]
fn apple_verbatim_system_dylib_install_name_is_not_keyed() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = NativeLinkContext {
        system_dirs: vec![resolved_path(&tree.out)],
        ..unix_context("aarch64-apple-darwin", &normalizer)
    };
    let path = tree.out.join("foo");
    for flag in ["-ldylib:+verbatim=foo", "-Clink-arg=-l:foo"] {
        let argv = unit_args("bin", &tree.deps, &[flag]);
        let fold = || {
            fold_inputs(&argv, std::slice::from_ref(&tree.out), &[], &context)
                .unwrap()
                .0
        };
        std::fs::write(
            &path,
            apple_install_name::tests::dylib("/system/one/foo", false, true),
        )
        .unwrap();
        let before = fold();
        std::fs::write(
            &path,
            apple_install_name::tests::dylib("/system/two/foo", false, true),
        )
        .unwrap();
        assert_eq!(before, fold(), "{flag}");
    }
}

#[cfg(not(windows))]
#[test]
fn linux_embedded_rpath_is_keyed_raw() {
    let _lock = key_test_lock();
    let key = |root: &str| {
        let normalizer = PathNormalizer::empty().with_target_dir(Some(Path::new(root)));
        let path = format!("{root}/native");
        assert_eq!(normalizer.normalize(&path), "<TARGET>/native");
        let mut args = RustcArgs::parse(&unit_args(
            "bin",
            Path::new("/out"),
            &[
                "--target=x86_64-unknown-linux-gnu",
                &format!("-Clink-arg=-Wl,-rpath,{path}"),
            ],
        ))
        .unwrap();
        args.source_file = None;
        compute_cache_key(&args, &FileHasher::new(), &normalizer, &KeyEnv::default()).unwrap()
    };
    assert_ne!(key("/one"), key("/two"));
}

/// Whether rewriting `file` with new `ar` bytes changes the fold.
fn fold_rewrites(file: &Path, fold: impl Fn() -> Result<(String, KeyedNativeArchives)>) -> bool {
    std::fs::write(file, b"!<arch>\nv1 native bytes").unwrap();
    let before = fold().unwrap().0;
    std::fs::write(file, b"!<arch>\nv2 native bytes, different").unwrap();
    before != fold().unwrap().0
}

/// Cargo passes a build script's `-L` to every dependent, so a binary two
/// crates above a sys crate sees its OUT_DIR with no `-l`. The archive
/// there reaches the binary through the sys crate's rlib, whose bytes the
/// binary's `--extern`s do not cover.
#[cfg(not(windows))]
#[test]
fn linked_output_keys_build_tree_archives_without_link_spec() {
    let _lock = key_test_lock();
    let tree = native_tree();
    let search = format!("native={}", tree.out.display());
    for crate_type in ["bin", "test", "cdylib", "staticlib"] {
        let argv = unit_args(crate_type, &tree.deps, &["-L", &search]);
        let (before, after) = keys_around_rewrite(&argv, &tree.out.join("libfoo.a"));
        assert_ne!(before, after, "{crate_type}: a rebuilt archive must re-key");
    }
}

/// Every archive in a `-L` dir away from the system library dirs keys a
/// linked output, inside the build tree or not: a monorepo's native build
/// above the workspace, a path dependency beside it, or `OPENSSL_DIR`.
/// Cargo hands a build script's `-L` to every dependent, and a
/// dependency's rlib can carry those archives with no `-l` of this unit
/// naming them. The same holds for a link-argument `-L` and for a static
/// framework in a `framework=` dir.
#[cfg(not(windows))]
#[test]
fn linked_output_scans_dirs_in_and_outside_the_workspace() {
    let _lock = key_test_lock();
    let tree = native_tree();
    let in_tree = tree.target.join("native");
    std::fs::create_dir_all(&in_tree).unwrap();
    for dir in [&in_tree, &tree.elsewhere] {
        let shown = dir.display();
        let archive = dir.join("libssl.a");
        let search = format!("native={shown}");
        for crate_type in ["bin", "test", "cdylib", "staticlib"] {
            let argv = unit_args(crate_type, &tree.deps, &["-L", &search]);
            let (before, after) = keys_around_rewrite(&argv, &archive);
            assert_ne!(before, after, "{shown}: {crate_type}");
        }
        let link_search = format!("-Clink-arg=-L{shown}");
        let (before, after) =
            keys_around_rewrite(&unit_args("bin", &tree.deps, &[&link_search]), &archive);
        assert_ne!(before, after, "{shown}: a link-argument -L dir");

        let bundle = dir.join("Foo.framework");
        std::fs::create_dir_all(&bundle).unwrap();
        let frameworks = format!("framework={shown}");
        let bin = unit_args("bin", &tree.deps, &["-L", &frameworks]);
        std::fs::write(bundle.join("Foo"), b"!<arch>\nv1 framework").unwrap();
        let before = key_of_flags(&bin);
        std::fs::write(bundle.join("Foo"), b"!<arch>\nv2 framework").unwrap();
        assert_ne!(before, key_of_flags(&bin), "{shown}: a static framework");
    }
}

/// A system library dir outside the build tree (`/opt/homebrew/lib`) is
/// not scanned: rewriting an archive there that no `-l` names leaves a
/// linked output's fold alone, and rewriting one an `-l` resolves to
/// re-keys it, in each spelling of `-l`. A `-L` in the link arguments
/// follows the same rule.
#[test]
fn system_dir_archives_key_only_by_name() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = NativeLinkContext {
        system_dirs: vec![resolved_path(&tree.elsewhere)],
        ..unix_context("x86_64-unknown-linux-gnu", &normalizer)
    };
    std::fs::write(tree.elsewhere.join("libssl.a"), b"!<arch>\nssl").unwrap();
    let archive = tree.elsewhere.join("libz.a");
    let rewrites = |crate_type: &str, native: &[PathBuf], extra: &[&str]| {
        let argv = unit_args(crate_type, &tree.deps, extra);
        fold_rewrites(&archive, || fold_inputs(&argv, native, &[], &context))
    };
    let native = [tree.elsewhere.clone()];
    for crate_type in ["bin", "test", "cdylib", "staticlib"] {
        assert!(!rewrites(crate_type, &native, &[]), "{crate_type}: no -l");
        assert!(
            rewrites(crate_type, &native, &["-l", "static=z"]),
            "{crate_type}: a static spec"
        );
    }
    for spec in ["z", "dylib=z"] {
        assert!(rewrites("bin", &native, &["-l", spec]), "{spec}");
    }

    let link_search = format!("-Clink-arg=-L{}", tree.elsewhere.display());
    assert!(!rewrites("bin", &[], &[&link_search]), "a link-argument -L");
    for link_arg in [
        "-Clink-arg=-lz",
        "-Clink-arg=-Wl,-hidden-lz",
        "-Clink-arg=-Wl,-force-lz",
    ] {
        assert!(
            rewrites("bin", &[], &[&link_search, link_arg]),
            "{link_arg}"
        );
    }
}

/// A thin archive or an unreadable dir under a system library dir refuses
/// a link only when an `-l` resolves to it; anywhere else the scan reads
/// it and refuses.
#[test]
fn system_dir_thin_archive_refuses_only_a_link_that_names_it() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let system = NativeLinkContext {
        system_dirs: vec![resolved_path(&tree.elsewhere)],
        ..unix_context("x86_64-unknown-linux-gnu", &normalizer)
    };
    let elsewhere = unix_context("x86_64-unknown-linux-gnu", &normalizer);
    std::fs::write(tree.elsewhere.join("libthin.a"), b"!<thin>\n").unwrap();
    let fold = |context: &NativeLinkContext<'_>, dir: &Path, extra: &[&str]| {
        let argv = unit_args("bin", &tree.deps, extra);
        fold_inputs(&argv, &[dir.to_path_buf()], &[], context)
    };
    let unreadable = tree.elsewhere.join("libthin.a");
    assert!(fold(&system, &tree.elsewhere, &[]).is_ok());
    assert!(fold(&system, &tree.elsewhere, &["-l", "static=thin"]).is_err());
    assert!(fold(&system, &unreadable, &[]).is_ok());
    assert!(fold(&elsewhere, &tree.elsewhere, &[]).is_err());
    assert!(fold(&elsewhere, &unreadable, &[]).is_err());
}

/// A dir under a system library dir is still scanned inside the build
/// tree. Each is compared resolved: a dir is judged by where it leads,
/// and a build tree spelled through a symlink (macOS reaches `/var` as
/// `/private/var`) still holds the build script's OUT_DIR.
#[cfg(unix)]
#[test]
fn system_dirs_and_the_build_tree_are_compared_resolved() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let system = tree.target.with_file_name("system");
    std::fs::create_dir_all(&system).unwrap();
    let leads_out = system.join("out");
    std::os::unix::fs::symlink(&tree.out, &leads_out).unwrap();
    let alias = tree.target.with_file_name("alias");
    std::os::unix::fs::symlink(&tree.target, &alias).unwrap();
    let bin = unit_args("bin", &tree.deps, &[]);
    let rewrites = |dir: &Path, system_dirs: &[&Path], build_tree: &[&Path]| {
        let context = NativeLinkContext {
            system_dirs: system_dirs.iter().map(|dir| resolved_path(dir)).collect(),
            build_tree: build_tree.iter().map(|root| root.to_path_buf()).collect(),
            ..unix_context("x86_64-unknown-linux-gnu", &normalizer)
        };
        let dirs = [dir.to_path_buf()];
        fold_rewrites(&tree.out.join("libfoo.a"), || {
            fold_inputs(&bin, &dirs, &[], &context)
        })
    };
    let target: &Path = &tree.target;
    assert!(rewrites(&leads_out, &[&system], &[]), "leads out of it");
    let leads_in = alias.join("debug/build/s-1/out");
    assert!(!rewrites(&leads_in, &[target], &[]), "leads into it");
    assert!(rewrites(&tree.out, &[target], &[&alias]), "an aliased tree");
    assert!(!rewrites(&tree.out, &[target], &[&tree.elsewhere]));
}

/// The scan keys linked outputs only, only archives, and no system
/// library dir outside the build tree.
#[test]
fn archive_scan_leaves_other_units_and_files_alone() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("x86_64-unknown-linux-gnu", &normalizer);
    let dirs = [tree.out.clone()];
    let rewrites = |argv: Vec<String>, file: &Path| {
        fold_rewrites(file, || fold_inputs(&argv, &dirs, &[], &context))
    };
    let archive = tree.out.join("libfoo.a");
    assert!(!rewrites(unit_args("rlib", &tree.deps, &[]), &archive));
    assert!(!rewrites(
        unit_args("bin", &tree.deps, &["--emit=metadata"]),
        &archive
    ));
    let bin = unit_args("bin", &tree.deps, &[]);
    assert!(rewrites(bin.clone(), &archive));
    assert!(!rewrites(bin.clone(), &tree.out.join("libfoo.so")));
    assert!(!rewrites(bin.clone(), &tree.out.join("foo.o")));

    let system = NativeLinkContext {
        system_dirs: vec![resolved_path(&tree.target)],
        ..unix_context("x86_64-unknown-linux-gnu", &normalizer)
    };
    assert!(!fold_rewrites(&archive, || fold_inputs(
        &bin,
        &dirs,
        &[],
        &system
    )));
}

/// A `#[link(kind = "static")]` attribute bundles an archive into an rlib
/// with no `-l` on argv. The archives under the unit's own OUT_DIR key its
/// rlib, so the audit need not refuse it; dirs elsewhere do not.
#[test]
fn rlib_keys_archives_under_its_own_out_dir() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let unit_out = tree.out.clone();
    let own = tree.out.join("x64");
    std::fs::create_dir_all(&own).unwrap();
    let dirs = [own.clone(), tree.elsewhere.clone()];
    let rlib = unit_args("rlib", &tree.deps, &[]);
    let fold_with = |argv: &[String], out_dir: Option<&Path>| {
        let context = NativeLinkContext {
            out_dir,
            ..unix_context("x86_64-unknown-linux-gnu", &normalizer)
        };
        fold_inputs(argv, &dirs, &[], &context)
    };
    let archive = own.join("libWebView2LoaderStatic.a");
    assert!(fold_rewrites(&archive, || fold_with(
        &rlib,
        Some(&unit_out)
    )));
    assert_eq!(
        fold_with(&rlib, Some(&unit_out)).unwrap().1.archives,
        std::slice::from_ref(&archive)
    );
    assert!(!fold_rewrites(&tree.elsewhere.join("libdep.a"), || {
        fold_with(&rlib, Some(&unit_out))
    }));
    assert!(!fold_rewrites(&archive, || fold_with(&rlib, None)));
    let metadata = unit_args("rlib", &tree.deps, &["--emit=metadata"]);
    assert!(!fold_rewrites(&archive, || fold_with(
        &metadata,
        Some(&unit_out)
    )));

    // Cargo's OUT_DIR and the build script's `-L` may spell the same dir
    // differently.
    #[cfg(unix)]
    {
        let alias = tree.elsewhere.join("alias");
        std::os::unix::fs::symlink(&unit_out, &alias).unwrap();
        assert!(fold_rewrites(&archive, || fold_with(&rlib, Some(&alias))));
    }
}

#[test]
fn native_scan_dirs_follow_the_unit_and_skip_cargo_packages() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let unit_out = tree.out.parent().unwrap().to_path_buf();
    let context = NativeLinkContext {
        out_dir: Some(&unit_out),
        system_dirs: vec![resolved_path(&tree.elsewhere)],
        ..unix_context("x86_64-unknown-linux-gnu", &normalizer)
    };
    let native = tree.target.join("native");
    std::fs::create_dir_all(&native).unwrap();
    let dirs = [
        tree.out.clone(),
        tree.elsewhere.clone(),
        native.clone(),
        tree.out.clone(),
    ];
    let scan = |crate_type: &str| {
        let args = RustcArgs::parse(&unit_args(crate_type, &tree.deps, &[])).unwrap();
        native_scan_dirs(&args, &dirs, &context)
    };
    assert_eq!(scan("bin"), [tree.out.clone(), native.clone()]);
    assert_eq!(scan("rlib"), std::slice::from_ref(&tree.out));
    assert_eq!(scan("rlib,staticlib"), scan("bin"));
    assert_eq!(context.scanned_dirs(&dirs), scan("bin"));

    let package = PathBuf::from("/home/u/.cargo/registry/src/index-1/windows_x-0.52.6/lib");
    let dirs = [package.clone(), tree.elsewhere.clone()];
    let kept: Vec<&PathBuf> =
        dirs_outside_packages(&dirs, |dir| dir.replace("/home/u/.cargo", "<CARGO_HOME>")).collect();
    assert_eq!(kept, [&tree.elsewhere]);
}

#[test]
fn cargo_package_dirs_are_registry_sources_and_git_checkouts() {
    assert!(is_cargo_package_dir(
        "<CARGO_HOME>/registry/src/index.crates.io-1/foo-1.0.0/lib"
    ));
    assert!(is_cargo_package_dir(
        "<CARGO_HOME>\\registry\\src\\index.crates.io-1\\foo-1.0.0\\lib"
    ));
    assert!(is_cargo_package_dir(
        "<CARGO_HOME>/git/checkouts/foo-1a2b/3c4d/lib"
    ));
    assert!(!is_cargo_package_dir("<CARGO_HOME>/registry/cache/x"));
    assert!(!is_cargo_package_dir("<CARGO_HOME>/git/db/x"));
    assert!(!is_cargo_package_dir("<CARGO_HOME>/src/registry"));
    assert!(!is_cargo_package_dir("/w/registry/src/index/foo-1.0.0/lib"));
    assert!(!is_cargo_package_dir("<WORKSPACE>/registry/src/x"));
}

#[test]
fn dirs_under_compare_resolved_paths() {
    let tree = native_tree();
    let root = tree.out.parent().unwrap();
    let dirs = [tree.out.clone(), tree.elsewhere.clone()];
    assert_eq!(dirs_under(&dirs, root), std::slice::from_ref(&tree.out));
    assert!(dirs_under(&dirs, &tree.deps).is_empty());
    assert!(dirs_under(&[], root).is_empty());
    assert_eq!(
        unique_dirs(&[tree.out.clone(), tree.elsewhere.clone(), tree.out.clone()]),
        [tree.out.clone(), tree.elsewhere.clone()]
    );

    // A root or a dir spelled through a symlink is compared by its target.
    #[cfg(unix)]
    {
        let alias = tree.target.with_file_name("alias");
        std::os::unix::fs::symlink(&tree.target, &alias).unwrap();
        assert_eq!(dirs_under(&dirs, &alias), std::slice::from_ref(&tree.out));
        let aliased = [alias.join("debug/build/s-1/out"), tree.elsewhere.clone()];
        assert_eq!(
            dirs_under(&aliased, &tree.target),
            std::slice::from_ref(&aliased[0])
        );
    }
}

#[test]
fn build_tree_roots_are_the_target_dir_and_the_workspace() {
    let deps = Path::new("/w/target/debug/deps");
    let workspace = Path::new("/w");
    assert_eq!(
        build_tree_roots_of(Some(deps), None, Some(workspace)),
        [PathBuf::from("/w/target"), PathBuf::from("/w")]
    );
    assert_eq!(
        build_tree_roots_of(Some(Path::new("/w/target/debug/build/s-1")), None, None),
        [PathBuf::from("/w/target")]
    );
    assert_eq!(
        build_tree_roots_of(
            Some(Path::new("/w/target/debug/build/s/0123456789abcdef/out")),
            None,
            None
        ),
        [PathBuf::from("/w/target")],
        "Cargo 1.100's per-unit layout"
    );
    assert_eq!(
        build_tree_roots_of(Some(Path::new("/tmp/out")), None, Some(workspace)),
        [PathBuf::from("/w")],
        "an --out-dir outside Cargo's layout"
    );
    assert!(build_tree_roots_of(None, None, None).is_empty());

    let triple = "x86_64-unknown-linux-gnu";
    let cross = Path::new("/w/target/x86_64-unknown-linux-gnu/debug");
    assert_eq!(
        cargo_target_dir(cross, Some(triple)),
        Path::new("/w/target")
    );
    assert_eq!(
        cargo_target_dir(Path::new("/w/target/spec/debug"), Some("targets/spec.json")),
        Path::new("/w/target"),
        "a target spec file names its dir by its stem"
    );
    assert_eq!(
        cargo_target_dir(cross, None),
        Path::new("/w/target/x86_64-unknown-linux-gnu")
    );
    assert_eq!(
        cargo_target_dir(Path::new("/w/target/debug"), Some(triple)),
        Path::new("/w/target"),
        "a host unit of a cross build"
    );
    assert_eq!(
        cargo_target_dir(Path::new("/debug"), Some("debug")),
        Path::new("/")
    );
    assert_eq!(cargo_target_dir(Path::new("/"), None), Path::new("/"));
}

#[test]
fn build_tree_roots_read_the_unit_out_dir_and_target() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target");
    let args = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/main.rs".to_string(),
        "--out-dir".to_string(),
        target
            .join("x86_64-unknown-linux-gnu/debug/deps")
            .to_string_lossy()
            .into_owned(),
        "--target".to_string(),
        "x86_64-unknown-linux-gnu".to_string(),
    ])
    .unwrap();
    assert_eq!(
        build_tree_roots(&args).first(),
        Some(&target),
        "the target dir comes from --out-dir and --target"
    );
}

/// The bundle audit takes any `ar` archive, by its content and not its name.
#[test]
fn native_dir_ar_files_go_by_content() {
    let dir = tempfile::tempdir().unwrap();
    for (name, bytes) in [
        ("value.blob", &b"!<arch>\n"[..]),
        ("libthin.a", b"!<thin>\n"),
        ("libm.a", b"/* GNU ld script */"),
        ("short.a", b"x"),
    ] {
        std::fs::write(dir.path().join(name), bytes).unwrap();
    }
    std::fs::create_dir(dir.path().join("sub.a")).unwrap();
    assert_eq!(
        native_dir_ar_files(dir.path()).unwrap(),
        ["libthin.a", "value.blob"].map(|name| dir.path().join(name))
    );
    assert!(
        native_dir_ar_files(&dir.path().join("absent"))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn native_dir_archives_list_regular_archives_in_order() {
    let dir = tempfile::tempdir().unwrap();
    for name in [
        "libz.a",
        "foo.LIB",
        "liba.A",
        "libfoo.so",
        "foo.o",
        "notes.txt",
    ] {
        std::fs::write(dir.path().join(name), b"x").unwrap();
    }
    std::fs::create_dir(dir.path().join("sub.a")).unwrap();
    assert_eq!(
        native_dir_archives(dir.path()).unwrap(),
        ["foo.LIB", "liba.A", "libz.a"].map(|name| dir.path().join(name))
    );
    assert!(
        native_dir_archives(&dir.path().join("absent"))
            .unwrap()
            .is_empty(),
        "a missing dir holds no archives"
    );
    // Windows reports a file read as a dir as a missing path.
    #[cfg(unix)]
    assert!(
        native_dir_archives(&dir.path().join("libz.a")).is_err(),
        "a dir that cannot be read is an error"
    );
    assert!(is_native_archive_name("libfoo.a"));
    assert!(is_native_archive_name("FOO.Lib"));
    assert!(!is_native_archive_name("libfoo.rlib.bak"));
    assert!(!is_native_archive_name("libfoo.so"));
}

/// ld64 links a static framework's binary into the output like an
/// archive; a dynamic framework, or a dir that is no framework, is not
/// one.
#[test]
fn native_dir_static_frameworks_list_archive_binaries() {
    let dir = tempfile::tempdir().unwrap();
    for (framework, bytes) in [
        ("Static", &b"!<arch>\nmembers"[..]),
        ("Dynamic", b"\xcf\xfa\xed\xfe dylib"),
    ] {
        let bundle = dir.path().join(format!("{framework}.framework"));
        std::fs::create_dir_all(&bundle).unwrap();
        std::fs::write(bundle.join(framework), bytes).unwrap();
    }
    std::fs::create_dir_all(dir.path().join("Empty.framework")).unwrap();
    std::fs::create_dir_all(dir.path().join("Other")).unwrap();
    std::fs::write(dir.path().join("Other/Other"), b"!<arch>\nx").unwrap();
    assert_eq!(
        native_dir_static_frameworks(dir.path()).unwrap(),
        [dir.path().join("Static.framework/Static")]
    );
    assert!(
        native_dir_static_frameworks(&dir.path().join("absent"))
            .unwrap()
            .is_empty()
    );
}

/// A linking unit hashes the static frameworks in its `framework=` dirs,
/// and under a system library dir the one a `framework` spec names; an
/// rlib does not link them.
#[test]
fn linking_unit_keys_static_frameworks() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = NativeLinkContext {
        system_dirs: vec![resolved_path(&tree.elsewhere)],
        ..unix_context("aarch64-apple-darwin", &normalizer)
    };
    let rewrites = |dir: &Path, crate_type: &str, extra: &[&str]| {
        let bundle = dir.join("Foo.framework");
        std::fs::create_dir_all(&bundle).unwrap();
        let argv = unit_args(crate_type, &tree.deps, extra);
        let frameworks = [dir.to_path_buf()];
        fold_rewrites(&bundle.join("Foo"), || {
            fold_inputs(&argv, &[], &frameworks, &context)
        })
    };
    assert!(rewrites(&tree.out, "bin", &[]));
    assert!(!rewrites(&tree.out, "rlib", &[]));
    assert!(!rewrites(&tree.elsewhere, "bin", &[]));
    assert!(rewrites(&tree.elsewhere, "bin", &["-l", "framework=Foo"]));
    assert!(!rewrites(&tree.elsewhere, "rlib", &["-l", "framework=Foo"]));
}

/// A dir under a system library dir is scanned only inside the build
/// tree; every other dir is scanned, once.
#[test]
fn scanned_dirs_skip_system_dirs_outside_the_build_tree() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let scanned = |system: &Path, build_tree: &[&Path]| {
        let context = NativeLinkContext {
            system_dirs: vec![resolved_path(system)],
            build_tree: build_tree.iter().map(|root| root.to_path_buf()).collect(),
            ..unix_context("x86_64-unknown-linux-gnu", &normalizer)
        };
        context.scanned_dirs(&[tree.out.clone(), tree.elsewhere.clone(), tree.out.clone()])
    };
    let tmp = tree.target.parent().unwrap();
    let target: &Path = &tree.target;
    assert_eq!(scanned(tmp, &[target]), std::slice::from_ref(&tree.out));
    assert!(scanned(tmp, &[]).is_empty());
    assert_eq!(
        scanned(&tree.elsewhere, &[]),
        std::slice::from_ref(&tree.out)
    );
    assert_eq!(
        scanned(&tree.deps, &[]),
        [tree.out.clone(), tree.elsewhere.clone()]
    );
}

#[test]
fn system_library_dirs_hold_os_and_package_manager_prefixes() {
    let dirs = system_library_dirs();
    for dir in ["/usr/lib", "/usr/local/lib", "/opt/homebrew", "/nix/store"] {
        assert!(dirs.contains(&PathBuf::from(dir)), "{dir}");
    }
    for local in [
        "/home/u/mono/build/lib",
        "/usr/src/app/build",
        "/opt/app/lib",
    ] {
        assert!(!is_under_any(Path::new(local), &dirs), "{local}");
    }
}

#[test]
fn is_under_any_compares_whole_components() {
    let roots = [PathBuf::from("/x"), PathBuf::from("/a")];
    assert!(is_under_any(Path::new("/a/b"), &roots));
    assert!(is_under_any(Path::new("/a"), &roots));
    assert!(!is_under_any(Path::new("/ab"), &roots));
    assert!(!is_under_any(Path::new("/a"), &[]));
}

/// The bundle audit covers every native `-L` dir of an rlib outside Cargo's
/// packages, system library dirs included: the scan reads those for no unit,
/// so nothing else sees an archive bundled from one. Other units report none.
#[test]
fn audit_dirs_are_an_rlibs_native_dirs() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = NativeLinkContext {
        system_dirs: vec![resolved_path(&tree.elsewhere)],
        ..unix_context("x86_64-unknown-linux-gnu", &normalizer)
    };
    let dirs = [tree.out.clone(), tree.elsewhere.clone(), tree.out.clone()];
    let audit_dirs = |crate_type: &str| {
        let argv = unit_args(crate_type, &tree.deps, &[]);
        fold_inputs(&argv, &dirs, &[], &context).unwrap().1.dirs
    };
    assert_eq!(
        audit_dirs("rlib"),
        [tree.out.clone(), tree.elsewhere.clone()]
    );
    assert!(audit_dirs("bin").is_empty());

    let cargo_home = PathNormalizer::from_invocation(
        None,
        &InvocationEnv::from_parts(
            [("CARGO_HOME", tree.target.as_os_str())],
            None,
            None,
            tree.deps.clone(),
        ),
    );
    let package = PathBuf::from(crate::path_normalizer::canonical_string(&tree.target).unwrap())
        .join("registry/src/index-1/foo-1.0.0/lib");
    let argv = unit_args("rlib", &tree.deps, &[]);
    let context = unix_context("x86_64-unknown-linux-gnu", &cargo_home);
    let dirs = [package, tree.elsewhere.clone()];
    assert_eq!(
        fold_inputs(&argv, &dirs, &[], &context).unwrap().1.dirs,
        std::slice::from_ref(&tree.elsewhere)
    );
}

/// The scan skips a dir that is a symlink into a system library dir, so a
/// linked output is keyed by where the link leads. A dir that needs no link,
/// or that leads into the build tree, folds nothing.
#[cfg(unix)]
#[test]
fn a_link_into_a_system_dir_keys_a_linked_output_by_its_target() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let system = resolved_path(&tree.elsewhere);
    let versions = ["1", "2"].map(|version| {
        let dir = system.join(version);
        std::fs::create_dir(&dir).unwrap();
        dir
    });
    let link = tree.out.join("linked");
    let context = |build_tree: Vec<PathBuf>| NativeLinkContext {
        system_dirs: vec![system.clone()],
        build_tree,
        ..unix_context("x86_64-unknown-linux-gnu", &normalizer)
    };
    let outside = context(Vec::new());
    let folds = |crate_type: &str, framework: bool| {
        let argv = unit_args(crate_type, &tree.deps, &[]);
        versions.each_ref().map(|version| {
            let _ = std::fs::remove_file(&link);
            std::os::unix::fs::symlink(version, &link).unwrap();
            let dirs = std::slice::from_ref(&link);
            let none: &[PathBuf] = &[];
            let (native, frameworks) = if framework {
                (none, dirs)
            } else {
                (dirs, none)
            };
            fold_inputs(&argv, native, frameworks, &outside).unwrap().0
        })
    };
    for (crate_type, framework) in [("bin", false), ("staticlib", false), ("bin", true)] {
        let [one, two] = folds(crate_type, framework);
        assert_ne!(one, two, "{crate_type} framework={framework}");
    }
    // An rlib's bundle audit reads through the link instead.
    let [one, two] = folds("rlib", false);
    assert_eq!(one, two);

    let env = InvocationEnv::capture();
    let dirs = [tree.out.clone(), link.clone(), versions[0].clone()];
    assert_eq!(
        outside.linked_system_dirs(dirs.iter(), &env),
        [(1, versions[1].clone())]
    );
    assert!(
        context(vec![versions[1].clone()])
            .linked_system_dirs(dirs.iter(), &env)
            .is_empty()
    );
}

/// rustc hands the value of a `link-arg` `-l` spec to the linker as is,
/// so a linking unit with one is refused; an rlib only records it.
#[test]
fn link_arg_lib_spec_refuses_a_link() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("x86_64-unknown-linux-gnu", &normalizer);
    let fold = |crate_type: &str, spec: &str| {
        let argv = unit_args(crate_type, &tree.deps, &["-l", spec]);
        fold_inputs(&argv, &[], &[], &context)
    };
    assert!(fold("bin", "link-arg=-lfoo").is_err());
    assert!(fold("cdylib", "link-arg:+verbatim=-Wl,-hidden-lfoo").is_err());
    assert!(fold("rlib", "link-arg=-lfoo").is_ok());
    assert!(fold("bin", "dylib=foo").is_ok());

    assert!(is_link_arg_spec("link-arg=-lfoo"));
    assert!(is_link_arg_spec("link-arg:+verbatim=-lfoo"));
    assert!(!is_link_arg_spec("static=link-arg"));
    assert!(!is_link_arg_spec("link-arg"));
    assert!(!is_link_arg_spec("dylib=foo"));
}

#[test]
fn framework_request_reads_framework_specs() {
    assert_eq!(framework_request("framework=Foo"), Some("Foo"));
    assert_eq!(framework_request("framework:-as-needed=Foo"), Some("Foo"));
    assert_eq!(framework_request("framework=Foo:Bar"), Some("Bar"));
    assert_eq!(framework_request("framework="), None);
    assert_eq!(framework_request("dylib=Foo"), None);
    assert_eq!(framework_request("Foo"), None);
}

/// ld64 takes the first `Foo.framework/Foo` in its `-F` dirs; only an
/// `ar` archive there is static.
#[test]
fn resolve_static_framework_takes_the_first_bundle() {
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let dirs = [first.path().to_path_buf(), second.path().to_path_buf()];
    let bundle = |dir: &Path, bytes: &[u8]| {
        let bundle = dir.join("Foo.framework");
        std::fs::create_dir_all(&bundle).unwrap();
        std::fs::write(bundle.join("Foo"), bytes).unwrap();
        bundle.join("Foo")
    };
    assert_eq!(resolve_static_framework("Foo", &dirs).unwrap(), None);
    std::fs::create_dir_all(first.path().join("Foo.framework")).unwrap();
    let later = bundle(second.path(), b"!<arch>\nstatic");
    assert_eq!(
        resolve_static_framework("Foo", &dirs).unwrap(),
        Some(later),
        "a bundle with no binary is skipped"
    );
    bundle(first.path(), b"\xcf\xfa\xed\xfe dylib");
    assert_eq!(
        resolve_static_framework("Foo", &dirs).unwrap(),
        None,
        "a dynamic framework first hides a later static one"
    );
    let static_first = bundle(first.path(), b"!<arch>\nstatic");
    assert_eq!(
        resolve_static_framework("Foo", &dirs).unwrap(),
        Some(static_first)
    );
}

/// Each scanned archive folds under its dir index and its path in the
/// dir; a thin archive, whose members live elsewhere, refuses the key.
#[test]
fn fold_native_dir_archives_names_dir_index_and_file() {
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    std::fs::write(first.path().join("liba.a"), b"a").unwrap();
    std::fs::write(second.path().join("libb.a"), b"b").unwrap();
    let dirs = [first.path().to_path_buf(), second.path().to_path_buf()];
    let fold = |dirs: &[PathBuf]| {
        let mut hasher = blake3::Hasher::new();
        let hashed = fold_native_dir_archives(&mut hasher, dirs, native_dir_archives, |path| {
            Ok(std::fs::read_to_string(path)?)
        })
        .unwrap();
        (hasher.finalize(), hashed)
    };
    let mut expected = blake3::Hasher::new();
    fold_field(&mut expected, b"native_dir_archive.v1:", b"0/liba.a=a");
    fold_field(&mut expected, b"native_dir_archive.v1:", b"1/libb.a=b");
    let (digest, hashed) = fold(&dirs);
    assert_eq!(digest, expected.finalize());
    assert_eq!(
        hashed,
        [first.path().join("liba.a"), second.path().join("libb.a")]
    );
    assert_eq!(fold(&[]).0, blake3::Hasher::new().finalize());

    // A framework binary names its bundle too.
    let bundle = first.path().join("Foo.framework");
    std::fs::create_dir_all(&bundle).unwrap();
    std::fs::write(bundle.join("Foo"), b"!<arch>\nf").unwrap();
    let mut hasher = blake3::Hasher::new();
    fold_native_dir_archives(
        &mut hasher,
        &dirs[..1],
        native_dir_static_frameworks,
        |_| Ok("d".to_string()),
    )
    .unwrap();
    let mut expected = blake3::Hasher::new();
    let binary = Path::new("Foo.framework").join("Foo");
    fold_field(
        &mut expected,
        b"native_dir_archive.v1:",
        format!("0/{}=d", binary.display()).as_bytes(),
    );
    assert_eq!(hasher.finalize(), expected.finalize());

    std::fs::write(first.path().join("libthin.a"), b"!<thin>\n").unwrap();
    let mut hasher = blake3::Hasher::new();
    let thin = fold_native_dir_archives(&mut hasher, &dirs, native_dir_archives, |path| {
        FileHasher::new().hash_static_lib(path)
    });
    assert!(thin.is_err(), "a thin archive refuses the key");
}

/// An rlib or staticlib leaves a `-bundle` archive out of its output, so
/// the archive must not key it by its spec; the unit that links it later
/// does.
#[test]
fn unbundled_static_lib_keys_only_the_unit_that_links_it() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("x86_64-unknown-linux-gnu", &normalizer);
    let dirs = [tree.elsewhere.clone()];
    let archive = tree.elsewhere.join("libfoo.a");
    let rewrites = |crate_type: &str, spec: &str| {
        let argv = unit_args(crate_type, &tree.deps, &["-l", spec]);
        fold_rewrites(&archive, || fold_inputs(&argv, &dirs, &[], &context))
    };
    assert!(!rewrites("rlib", "static:-bundle=foo"));
    assert!(rewrites("rlib", "static:-bundle,+bundle=foo"));
    assert!(rewrites("bin", "static:-bundle=foo"));
}

/// A Unix linker looks for `-l foo` or `-l dylib=foo` in the `-L` dirs,
/// then in its default dirs (`/usr/local/lib`, ...), and takes
/// `libfoo.a` when the first dir that has the name holds no shared
/// library, or always under `+crt-static`.
#[test]
fn unix_link_keys_a_library_only_a_default_dir_holds() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let archive = tree.elsewhere.join("libfoo.a");
    let fold_with = |crate_type: &str, spec: &str, extra: &[&str], target: &str| {
        let mut flags = vec!["-l", spec];
        flags.extend_from_slice(extra);
        let argv = unit_args(crate_type, &tree.deps, &flags);
        let context = NativeLinkContext {
            default_dirs: vec![tree.elsewhere.clone()],
            ..unix_context(target, &normalizer)
        };
        let native = [tree.out.clone()];
        fold_rewrites(&archive, || fold_inputs(&argv, &native, &[], &context))
    };
    let gnu = "x86_64-unknown-linux-gnu";
    assert!(fold_with("bin", "foo", &[], gnu));
    assert!(fold_with("bin", "dylib=foo", &[], gnu));
    assert!(!fold_with("rlib", "foo", &[], gnu), "an rlib does not link");

    std::fs::write(tree.elsewhere.join("libfoo.so"), b"shared").unwrap();
    assert!(
        !fold_with("bin", "foo", &[], gnu),
        "the shared library wins in its dir"
    );
    assert!(fold_with(
        "bin",
        "foo",
        &["-Ctarget-feature=+crt-static"],
        gnu
    ));
    assert!(
        fold_with("bin", "foo", &[], "x86_64-unknown-linux-musl"),
        "musl links statically by default"
    );
    std::fs::remove_file(tree.elsewhere.join("libfoo.so")).unwrap();

    // A shared library in a `-L` dir comes first.
    std::fs::write(tree.out.join("libfoo.so"), b"shared").unwrap();
    assert!(!fold_with("bin", "foo", &[], gnu));
}

/// A library a link argument names is looked up like `-l`, and its
/// first archive counts even beside a shared library, since the link
/// arguments may say `-Bstatic`.
#[test]
fn unix_link_keys_libraries_named_in_link_arguments() {
    let tree = native_tree();
    let normalizer = PathNormalizer::empty();
    let context = NativeLinkContext {
        default_dirs: vec![tree.elsewhere.clone()],
        ..unix_context("x86_64-unknown-linux-gnu", &normalizer)
    };
    std::fs::write(tree.elsewhere.join("libfoo.so"), b"shared").unwrap();
    let rewrites = |crate_type: &str, flag: &str, file: &Path| {
        let argv = unit_args(crate_type, &tree.deps, &[flag]);
        fold_rewrites(file, || fold_inputs(&argv, &[], &[], &context))
    };
    let archive = tree.elsewhere.join("libfoo.a");
    assert!(rewrites(
        "bin",
        "-Clink-arg=-Wl,-Bstatic,-lfoo,-Bdynamic",
        &archive
    ));
    assert!(rewrites("bin", "-Clink-arg=-l:libfoo.a", &archive));
    assert!(!rewrites("rlib", "-Clink-arg=-lfoo", &archive));
    assert!(!rewrites(
        "bin",
        "-Clink-arg=-lbar",
        &tree.elsewhere.join("libbaz.a")
    ));
}

#[test]
fn resolve_unix_library_follows_the_first_dir_with_a_candidate() {
    let first = PathBuf::from("/one");
    let second = PathBuf::from("/two");
    let dirs = [first.clone(), second.clone()];
    let all = ["so", "dylib", "tbd"];
    let resolve = |present: &[&str], name: &str, verbatim: bool, prefer_static: bool| {
        resolve_unix_library(name, verbatim, &dirs, prefer_static, &all, |path| {
            present.iter().any(|file| path == Path::new(file))
        })
    };
    let archive_in = |dir: &Path| Some(dir.join("libfoo.a"));

    assert_eq!(
        resolve(&["/two/libfoo.a"], "foo", false, false),
        archive_in(&second)
    );
    assert_eq!(
        resolve(&["/one/libfoo.a", "/two/libfoo.a"], "foo", false, false),
        archive_in(&first)
    );
    assert_eq!(resolve(&[], "foo", false, false), None);
    for shared in ["/one/libfoo.so", "/one/libfoo.dylib", "/one/libfoo.tbd"] {
        assert_eq!(
            resolve(&[shared, "/one/libfoo.a"], "foo", false, false),
            None,
            "{shared}"
        );
        assert_eq!(
            resolve(&[shared, "/one/libfoo.a"], "foo", false, true),
            archive_in(&first),
            "{shared} under a static link"
        );
    }
    // A shared library alone in the first dir hides a later archive,
    // except from a static link, which only looks for archives.
    let hidden = ["/one/libfoo.so", "/two/libfoo.a"];
    assert_eq!(resolve(&hidden, "foo", false, false), None);
    assert_eq!(resolve(&hidden, "foo", false, true), archive_in(&second));

    assert_eq!(
        resolve(&["/two/foo.a"], "foo.a", true, false),
        Some(second.join("foo.a"))
    );
    assert_eq!(resolve(&["/one/libfoo.so"], "libfoo.so", true, false), None);

    // An ELF linker does not read a stray `.dylib` beside the archive.
    let elf = resolve_unix_library(
        "foo",
        false,
        &dirs,
        false,
        shared_library_extensions("x86_64-unknown-linux-gnu"),
        |path| path == Path::new("/one/libfoo.dylib") || path == Path::new("/one/libfoo.a"),
    );
    assert_eq!(elf, archive_in(&first));
}

#[test]
fn shared_library_extensions_follow_the_object_format() {
    assert_eq!(
        shared_library_extensions("aarch64-apple-darwin"),
        ["tbd", "dylib", "so"]
    );
    assert_eq!(
        shared_library_extensions("x86_64-unknown-linux-gnu"),
        ["so"]
    );
}

#[test]
fn static_link_preference_follows_crt_static() {
    let gnu = "x86_64-unknown-linux-gnu";
    let musl = "x86_64-unknown-linux-musl";
    assert!(!prefers_static_libraries(&[], gnu));
    assert!(prefers_static_libraries(&["+crt-static"], gnu));
    assert!(prefers_static_libraries(&["+sse2, +crt-static"], gnu));
    assert!(!prefers_static_libraries(
        &["+crt-static", "-crt-static"],
        gnu
    ));
    assert!(prefers_static_libraries(&[], musl));
    assert!(!prefers_static_libraries(&["-crt-static"], musl));
    assert!(prefers_static_libraries(&["+sse2"], musl));
}

/// With no `--target`, a link is for the wrapped rustc's host, as `rustc
/// -vV` reports it, not for whatever kache was built for: a musl host
/// links statically by default.
#[test]
fn link_target_defaults_to_the_wrapped_rustc_host() {
    let version = "rustc 1.98.0\nhost: x86_64-unknown-linux-musl\nrelease: 1.98.0\n";
    let host = rustc_host_triple(version);
    assert_eq!(link_target(None, host), "x86_64-unknown-linux-musl");
    assert!(prefers_static_libraries(&[], link_target(None, host)));
    assert_eq!(
        link_target(Some("aarch64-unknown-linux-gnu"), host),
        "aarch64-unknown-linux-gnu"
    );
    assert_eq!(link_target(None, None), "unknown");
}

/// A host-native Unix link searches `LIBRARY_PATH` and then the system
/// and local install dirs; a cross link and other targets search none of
/// them.
#[test]
fn default_library_dirs_follow_a_host_native_unix_target() {
    let linux = "x86_64-unknown-linux-gnu";
    let dirs = |target: &str, host: &str, library_path: Option<&str>| {
        default_library_dirs(target, Some(host), library_path.map(std::ffi::OsStr::new))
    };
    let expected: Vec<PathBuf> = [
        "/usr/local/lib/x86_64-linux-gnu",
        "/lib/x86_64-linux-gnu",
        "/usr/lib/x86_64-linux-gnu",
        "/usr/local/lib64",
        "/lib64",
        "/usr/lib64",
        "/usr/local/lib",
        "/lib",
        "/usr/lib",
    ]
    .map(PathBuf::from)
    .into();
    assert_eq!(dirs(linux, linux, None), expected);
    #[cfg(unix)]
    {
        let mut with_path = vec![PathBuf::from("/opt/a"), PathBuf::from("/opt/b")];
        with_path.extend(expected.clone());
        assert_eq!(dirs(linux, linux, Some("/opt/a::/opt/b")), with_path);
    }
    let apple = "aarch64-apple-darwin";
    assert_eq!(
        dirs(apple, apple, None),
        [PathBuf::from("/usr/lib"), PathBuf::from("/usr/local/lib")]
    );
    assert!(dirs("aarch64-unknown-linux-gnu", linux, None).is_empty());
    assert!(default_library_dirs(linux, None, None).is_empty());
    let windows = "x86_64-pc-windows-gnu";
    assert!(dirs(windows, windows, Some("/opt/a")).is_empty());
    assert_eq!(
        multiarch_name("aarch64-unknown-linux-gnu"),
        "aarch64-linux-gnu"
    );
    assert_eq!(
        multiarch_name("x86_64-linux-android"),
        "x86_64-linux-android"
    );
}

#[test]
fn unix_library_request_reads_kindless_and_dylib_specs() {
    assert_eq!(unix_library_request("foo"), Some(("foo", false)));
    assert_eq!(unix_library_request("dylib=foo"), Some(("foo", false)));
    assert_eq!(
        unix_library_request("dylib:-as-needed=foo"),
        Some(("foo", false))
    );
    assert_eq!(
        unix_library_request("dylib:+verbatim=libfoo.so"),
        Some(("libfoo.so", true))
    );
    assert_eq!(
        unix_library_request("dylib:+verbatim,-verbatim=foo"),
        Some(("foo", false))
    );
    assert_eq!(unix_library_request("static=foo"), None);
    assert_eq!(unix_library_request("framework=Foo"), None);
    assert_eq!(unix_library_request("dylib="), None);
}

/// Files a link argument names are linker inputs: rebuilding one in place
/// must re-key the binary.
#[cfg(not(windows))]
#[test]
fn unix_link_keys_files_named_in_link_arguments() {
    let _lock = key_test_lock();
    let tree = native_tree();
    let archive = tree.elsewhere.join("libfoo.a");
    let object = tree.elsewhere.join("extra.o");
    let a = archive.display().to_string();
    let o = object.display().to_string();
    for (flag, file) in [
        (format!("-Clink-arg={a}"), &archive),
        (format!("-Clink-arg=-Wl,--whole-archive,{a}"), &archive),
        (format!("-Clink-args=-force_load {a}"), &archive),
        (format!("-Clink-arg={o}"), &object),
    ] {
        let bin = unit_args("bin", &tree.deps, &[&flag]);
        let (before, after) = keys_around_rewrite(&bin, file);
        assert_ne!(before, after, "{flag}");
        let rlib = unit_args("rlib", &tree.deps, &[&flag]);
        let (before, after) = keys_around_rewrite(&rlib, file);
        assert_eq!(before, after, "an rlib does not link: {flag}");
    }

    // An archive is hashed as one, so a thin archive refuses the key; any
    // other input is hashed as a file, whatever its bytes.
    std::fs::write(tree.elsewhere.join("libthin.a"), b"!<thin>\n").unwrap();
    std::fs::write(tree.elsewhere.join("thin.o"), b"!<thin>\n").unwrap();
    let thin_object = format!("-Clink-arg={}", tree.elsewhere.join("thin.o").display());
    assert!(try_key_of_flags(&unit_args("bin", &tree.deps, &[&thin_object])).is_ok());

    for flag in [
        format!("-Clink-arg={}", tree.elsewhere.join("absent.a").display()),
        "-Clink-arg=relative/libfoo.a".to_string(),
        format!("-Clink-arg={}", tree.elsewhere.join("libthin.a").display()),
    ] {
        assert!(
            try_key_of_flags(&unit_args("bin", &tree.deps, &[&flag])).is_err(),
            "{flag}"
        );
    }
}

/// A linking unit's `static` lib that no `-L` dir holds may come from a
/// system dir the key never sees. A `-L` in the link arguments counts.
#[cfg(not(windows))]
#[test]
fn unresolved_static_lib_refuses_a_linking_unit() {
    let _lock = key_test_lock();
    let tree = native_tree();
    let error =
        try_key_of_flags(&unit_args("bin", &tree.deps, &["-l", "static=nope"])).unwrap_err();
    assert!(
        format!("{error:#}").contains("is in no -L directory"),
        "{error:#}"
    );
    assert!(try_key_of_flags(&unit_args("rlib", &tree.deps, &["-l", "static=nope"])).is_ok());

    let link_search = format!("-Clink-arg=-L{}", tree.elsewhere.display());
    let bin = unit_args("bin", &tree.deps, &[&link_search, "-l", "static=nope"]);
    let (before, after) = keys_around_rewrite(&bin, &tree.elsewhere.join("libnope.a"));
    assert_ne!(before, after, "found through the link argument and keyed");
}

#[test]
fn unresolved_static_lib_is_an_error_only_for_non_msvc_links() {
    assert!(unresolved_static_lib_is_error(true, false));
    assert!(!unresolved_static_lib_is_error(true, true));
    assert!(!unresolved_static_lib_is_error(false, false));
}

#[test]
fn packed_bundled_libs_flag_is_read_in_either_spelling() {
    let flags = |items: &[&str]| {
        items
            .iter()
            .map(|flag| flag.to_string())
            .collect::<Vec<_>>()
    };
    assert!(packs_bundled_libs(&flags(&["packed-bundled-libs"])));
    assert!(packs_bundled_libs(&flags(&[
        "share-generics",
        "packed_bundled_libs=yes"
    ])));
    assert!(!packs_bundled_libs(&flags(&[
        "share-generics=packed-bundled-libs"
    ])));
    assert!(!packs_bundled_libs(&[]));
}

/// An rlib carries a `static` spec's archive unless `-bundle`; it packs
/// one under `+whole-archive` or `-Z packed-bundled-libs`.
#[test]
fn rlib_bundle_follows_bundle_and_packing() {
    let spec = static_lib_spec;
    assert_eq!(rlib_bundle(&spec("static=foo"), true, false), Some(false));
    assert_eq!(
        rlib_bundle(&spec("static:+whole-archive=foo"), true, false),
        Some(true)
    );
    assert_eq!(rlib_bundle(&spec("static=foo"), true, true), Some(true));
    assert_eq!(rlib_bundle(&spec("static:-bundle=foo"), true, false), None);
    assert_eq!(rlib_bundle(&spec("static=foo"), false, false), None);
    assert_eq!(rlib_bundle(&spec("foo"), true, false), None);
}

#[test]
fn rlib_bundle_uses_one_effective_spec_per_library() {
    let tree = native_tree();
    let archive = tree.elsewhere.join("libfoo.a");
    std::fs::write(&archive, b"archive").unwrap();
    let normalizer = PathNormalizer::empty();
    let context = unix_context("x86_64-unknown-linux-gnu", &normalizer);
    let dirs = [tree.elsewhere.clone()];
    for (specs, packed) in [
        (vec!["static=foo"], Some(false)),
        (vec!["static=foo", "static=foo"], Some(false)),
        (vec!["static=foo", "dylib=foo"], None),
        (vec!["dylib=foo", "static=foo"], Some(false)),
        (vec!["static=foo", "foo"], Some(false)),
        (vec!["static=foo", "static:-bundle=foo"], None),
        (
            vec!["static:-bundle=foo", "static:+bundle=foo"],
            Some(false),
        ),
        (vec!["static=foo", "static:+whole-archive=foo"], Some(true)),
    ] {
        let extra: Vec<&str> = specs.iter().flat_map(|spec| ["-l", *spec]).collect();
        let (_, native) =
            fold_inputs(&unit_args("rlib", &tree.deps, &extra), &dirs, &[], &context).unwrap();
        let expected: Vec<BundledArchive> = packed
            .map(|packed| BundledArchive {
                path: archive.clone(),
                packed,
            })
            .into_iter()
            .collect();
        assert_eq!(native.bundled, expected, "{specs:?}");
    }
}

/// The bundle-audit marker keys rlibs with a native dir apart from
/// entries stored without the audit, and the outputs report what the key
/// hashed and what the rlib carries.
///
/// A dir outside the workspace counts like one inside it (see
/// [`audit_dirs_are_an_rlibs_native_dirs`] for system library dirs).
#[test]
fn native_bundle_audit_marks_rlibs_with_a_native_dir() {
    let _lock = key_test_lock();
    let tree = native_tree();
    std::fs::write(tree.out.join("libfoo.a"), b"archive").unwrap();
    std::fs::write(tree.elsewhere.join("libbar.a"), b"archive").unwrap();
    let search = format!("native={}", tree.out.display());
    let outside = format!("native={}", tree.elsewhere.display());
    let marked = |crate_type: &str, extra: &[&str]| {
        outputs_of_flags(&unit_args(crate_type, &tree.deps, extra))
            .fields
            .unwrap()
            .contains_key("native_bundle_audit")
    };
    assert!(marked("rlib", &["-L", &search]));
    assert!(!marked("rlib", &[]));
    assert!(marked("rlib", &["-L", &outside]));
    assert!(!marked("rlib", &["-L", &search, "--emit=metadata"]));
    #[cfg(not(windows))]
    assert!(!marked("bin", &["-L", &search]));

    let outputs = outputs_of_flags(&unit_args(
        "rlib",
        &tree.deps,
        &[
            "-L",
            &search,
            "-L",
            &outside,
            "-L",
            &search,
            "-l",
            "static:+whole-archive=foo",
            "-l",
            "static=bar",
        ],
    ));
    assert_eq!(
        outputs.native_archives,
        Some(KeyedNativeArchives {
            archives: vec![tree.out.join("libfoo.a"), tree.elsewhere.join("libbar.a")],
            bundled: vec![
                BundledArchive {
                    path: tree.out.join("libfoo.a"),
                    packed: true,
                },
                BundledArchive {
                    path: tree.elsewhere.join("libbar.a"),
                    packed: false,
                },
            ],
            dirs: vec![tree.out.clone(), tree.elsewhere.clone()],
        })
    );
}

/// Rustc's `-O` / `-g` shorthands must share keys with their exact `-C`
/// equivalents rather than living in the unmodeled residual bucket.
#[test]
fn codegen_shorthands_match_explicit_forms() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let base = key_of_flags(&flag_base(&source, &[]));
    let debug = key_of_flags(&flag_base(&source, &["-g"]));
    let opt = key_of_flags(&flag_base(&source, &["-O"]));
    let explicit_debug = key_of_flags(&flag_base(&source, &["-Cdebuginfo=2"]));
    let explicit_opt = key_of_flags(&flag_base(&source, &["-Copt-level=3"]));
    let long_debug = key_of_flags(&flag_base(&source, &["--codegen=debuginfo=2"]));
    let long_opt = key_of_flags(&flag_base(&source, &["--codegen", "opt-level=3"]));
    assert_ne!(base, debug, "`-g` must change the key");
    assert_ne!(base, opt, "`-O` must change the key");
    assert_ne!(debug, opt, "`-g` and `-O` must produce distinct keys");
    assert_eq!(debug, explicit_debug, "`-g` is `-Cdebuginfo=2`");
    assert_eq!(opt, explicit_opt, "`-O` is `-Copt-level=3`");
    assert_eq!(debug, long_debug, "`--codegen` is the long `-C` alias");
    assert_eq!(opt, long_opt, "separated `--codegen` must match `-C`");
}

#[test]
fn codegen_shorthand_override_order_changes_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let shorthand_then_explicit =
        key_of_flags(&flag_base(&source, &["-O", "--codegen=opt-level=0"]));
    let explicit_then_shorthand =
        key_of_flags(&flag_base(&source, &["--codegen", "opt-level=0", "-O"]));

    assert_ne!(
        shorthand_then_explicit, explicit_then_shorthand,
        "rustc applies optimization flags last-wins, so opposite orders must not collide"
    );
}

#[test]
fn frontend_jobs_spellings_share_a_key_and_values_remain_ordered() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let none = key_of_flags(&flag_base(&source, &[]));
    let separated = key_of_flags(&flag_base(&source, &["--jobs-frontend", "16"]));
    let attached = key_of_flags(&flag_base(&source, &["--jobs-frontend=16"]));
    let different = key_of_flags(&flag_base(&source, &["--jobs-frontend=8"]));
    let order_4_8 = key_of_flags(&flag_base(
        &source,
        &["--jobs-frontend=4", "--jobs-frontend=8"],
    ));
    let order_8_4 = key_of_flags(&flag_base(
        &source,
        &["--jobs-frontend=8", "--jobs-frontend=4"],
    ));

    assert_ne!(none, attached, "frontend jobs must affect the key");
    assert_eq!(separated, attached, "both rustc spellings are equivalent");
    assert_ne!(attached, different, "worker count must affect the key");
    assert_ne!(
        order_4_8, order_8_4,
        "repeated last-wins values must preserve argv order"
    );
}

#[test]
fn response_file_flags_share_inline_key_and_track_contents() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let response = dir.path().join("rustc.args");
    let at_response = format!("@{}", response.display());

    std::fs::write(&response, "--cfg\nresponse_v1\n-C\nopt-level=1\n").unwrap();
    let inline = key_of_flags(&flag_base(
        &source,
        &["--cfg", "response_v1", "-C", "opt-level=1"],
    ));
    let response_v1 = key_of_flags(&flag_base(&source, &[&at_response]));
    assert_eq!(
        response_v1, inline,
        "transporting identical flags through @file must not change the key"
    );

    std::fs::write(&response, "--cfg\nresponse_v2\n-C\nopt-level=2\n").unwrap();
    let response_v2 = key_of_flags(&flag_base(&source, &[&at_response]));
    assert_ne!(
        response_v1, response_v2,
        "rewriting the same response-file path must change the effective key"
    );
}

/// kunobi-ninja/kache#324: residual tokens are sorted before folding, so
/// argv order does not perturb the key (the fold is a coarse safety net for
/// unmodeled flags, not an order-sensitive channel).
#[test]
fn residual_args_are_order_independent() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let a = key_of_flags(&flag_base(
        &source,
        &["--unmodeled-a", "alpha", "--unmodeled-b", "beta"],
    ));
    let b = key_of_flags(&flag_base(
        &source,
        &["--unmodeled-b", "beta", "--unmodeled-a", "alpha"],
    ));
    assert_eq!(a, b, "residual argv order must not change the key");
}

#[test]
fn diagnostic_flags_change_the_key_and_verbose_remains_unkeyed() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let base = key_of_flags(&diagnostic_flag_base(&source, &[]));
    assert!(
        outputs_of_flags(&diagnostic_flag_base(&source, &[]))
            .fields
            .unwrap()
            .contains_key("diagnostics"),
        "implicit diagnostics need a namespace distinct from older entries"
    );
    for (flag, value, other) in [
        ("--error-format", "json", "human"),
        ("--json", "artifacts", "diagnostic-rendered-ansi"),
        ("--color", "always", "never"),
    ] {
        let attached = format!("{flag}={value}");
        let first = key_of_flags(&diagnostic_flag_base(&source, &[&attached]));
        let separated = key_of_flags(&diagnostic_flag_base(&source, &[flag, value]));
        let different = key_of_flags(&diagnostic_flag_base(&source, &[flag, other]));
        assert_ne!(base, first, "{flag} changes cached diagnostics");
        assert_eq!(first, separated, "both spellings of {flag} agree");
        assert_ne!(first, different, "{flag} values must not collide");
        assert_ne!(
            key_of_flags(&diagnostic_flag_base(&source, &[flag, value, flag, other])),
            key_of_flags(&diagnostic_flag_base(&source, &[flag, other, flag, value])),
            "{flag} occurrence order must be preserved"
        );
    }
    assert_eq!(
        base,
        key_of_flags(&diagnostic_flag_base(&source, &["--verbose"]))
    );
    // The wrapper keys one valid width itself; repeated widths keep their order.
    let widths = |flags: &[&str]| key_of_flags(&diagnostic_flag_base(&source, flags));
    assert_eq!(base, widths(&["--diagnostic-width=80"]));
    assert_ne!(
        widths(&["--diagnostic-width=80", "--diagnostic-width=120"]),
        widths(&["--diagnostic-width=120", "--diagnostic-width=80"])
    );
}

// Model Cargo library dependencies. Windows cdylib keys also probe and hash
// the native MSVC linker and CRT libraries for every assertion.
fn diagnostic_flag_base(source: &Path, extra: &[&str]) -> Vec<String> {
    let mut args = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "rlib".to_string(),
    ];
    args.extend(extra.iter().map(|flag| flag.to_string()));
    args
}

#[test]
fn silenced_lints_share_width_keys_but_keep_other_diagnostic_options() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}\n").unwrap();
    for cap in [vec!["--cap-lints=allow"], vec!["--cap-lints", "allow"]] {
        let key = |extra: &[&str]| {
            let mut flags = cap.clone();
            flags.extend_from_slice(extra);
            key_of_flags(&diagnostic_flag_base(&source, &flags))
        };
        let base = key(&[]);
        for width in ["1", "80", "120", "65535"] {
            assert_eq!(base, key(&["--diagnostic-width", width]), "{width}");
            assert_eq!(
                base,
                key(&[&format!("--diagnostic-width={width}")]),
                "{width}"
            );
        }
        for flag in ["--error-format=json", "--json=artifacts"] {
            let other = key(&[flag]);
            assert_ne!(base, other, "{flag}");
            assert_eq!(other, key(&[flag, "--diagnostic-width=80"]), "{flag}");
        }
    }
}

#[test]
fn capped_units_key_only_their_emission_class_and_check_cfg() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}\n").unwrap();
    const CARGO: [&str; 2] = [
        "--error-format=json",
        "--json=diagnostic-rendered-ansi,artifacts,future-incompat",
    ];
    let key = |flags: &[&str]| key_of_flags(&diagnostic_flag_base(&source, flags));
    let with = |base: &[&str], extra: &[&str]| {
        let mut flags = base.to_vec();
        flags.extend_from_slice(extra);
        key(&flags)
    };
    let capped = with(&CARGO, &["--cap-lints", "allow"]);
    // `cargo build`, `--message-format short`, an IDE asking for JSON and a
    // profile with `-D warnings` in its rustflags.
    for same in [
        &["--cap-lints=allow"][..],
        &["--json=diagnostic-short", "--cap-lints=allow"][..],
        &["--cap-lints=allow", "-D", "warnings"][..],
        &[
            "-Awarnings",
            "--cap-lints=allow",
            "--warn=unused",
            "-Fmissing_docs",
        ][..],
        &["--cap-lints=allow", "--diagnostic-width=80"][..],
    ] {
        assert_eq!(capped, with(&CARGO, same), "{same:?}");
    }
    let text = key(&["--cap-lints=allow"]);
    for same in [
        &["--cap-lints=allow", "--error-format=human"][..],
        &[
            "--error-format=short",
            "--color=always",
            "--cap-lints=allow",
        ][..],
        &["--cap-lints=allow", "--color", "never", "-Dwarnings"][..],
    ] {
        assert_eq!(text, key(same), "{same:?}");
    }
    let checked = with(&CARGO, &["--cap-lints=allow", "--check-cfg=cfg(a)"]);
    assert_ne!(capped, checked);
    assert_eq!(
        checked,
        with(
            &CARGO,
            &["--check-cfg=cfg(a)", "-Dwarnings", "--cap-lints=allow"]
        )
    );
    assert_ne!(
        checked,
        with(&CARGO, &["--cap-lints=allow", "--check-cfg=cfg(b)"])
    );
    // Cargo's silent unused-dependency report is a class of its own, and the
    // forced lint that prints it stays keyed.
    const SILENT: [&str; 2] = [
        "--error-format=json",
        "--json=diagnostic-rendered-ansi,artifacts,future-incompat,unused-externs-silent",
    ];
    const FORCED: [&str; 2] = [
        "--cap-lints=allow",
        "--force-warn=unused_crate_dependencies",
    ];
    let reported = with(&SILENT, &FORCED);
    for same in [
        &["--json=diagnostic-short"][..],
        &["-D", "warnings"][..],
        &["--diagnostic-width=80"][..],
    ] {
        assert_eq!(
            reported,
            with(&SILENT, &[&FORCED[..], same].concat()),
            "{same:?}"
        );
    }
    // Every emission class keys apart, and apart from uncapped units.
    let mut classes = vec![
        capped.clone(),
        text.clone(),
        key(&["--error-format=json", "--cap-lints=allow"]),
        key(&[
            "--error-format=json",
            "--json=artifacts",
            "--cap-lints=allow",
        ]),
        key(&[
            "--error-format=json",
            "--json=future-incompat",
            "--cap-lints=allow",
        ]),
        with(&CARGO, &[]),
        key(&[]),
        reported,
        with(&SILENT, &["--cap-lints=allow"]),
    ];
    classes.sort();
    classes.dedup();
    assert_eq!(classes.len(), 9, "{classes:?}");
    // A unit the cap does not fully model keeps every flag keyed.
    for keyed in [
        &["--cap-lints=allow", "--force-warn=unused"][..],
        &FORCED[..],
        &["--cap-lints=allow", "--cap-lints=allow"][..],
        &["--cap-lints=warn"][..],
        &["--cap-lints=allow", "-W", "help"][..],
        &["--cap-lints=allow", "--json=timings"][..],
    ] {
        assert_ne!(
            with(&CARGO, keyed),
            with(&CARGO, &[keyed, &["-Dwarnings"][..]].concat()),
            "{keyed:?}"
        );
        assert_ne!(
            with(&CARGO, keyed),
            with(&CARGO, &[keyed, &["--json=diagnostic-short"][..]].concat()),
            "{keyed:?}"
        );
    }
}

#[test]
fn nightly_silent_unused_externs_share_terminal_and_piped_keys() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}\n").unwrap();
    for cap in [vec!["--cap-lints=allow"], vec!["--cap-lints", "allow"]] {
        for forced in [
            vec!["--force-warn=unused_crate_dependencies"],
            vec!["--force-warn", "unused_crate_dependencies"],
            vec!["--force-warn=unused-crate-dependencies"],
            vec!["--force-warn", "unused-crate-dependencies"],
        ] {
            for json in [
                vec!["--json=unused-externs-silent"],
                vec![
                    "--json",
                    "diagnostic-rendered-ansi,artifacts,unused-externs-silent",
                ],
                vec![
                    "--json=unused-externs-silent,diagnostic-short,diagnostic-unicode,future-incompat,timings",
                ],
            ] {
                let mut flags = vec!["--error-format=json"];
                flags.extend_from_slice(&cap);
                flags.extend_from_slice(&forced);
                flags.extend_from_slice(&json);
                let piped = key_of_flags(&diagnostic_flag_base(&source, &flags));
                for width in [
                    vec!["--diagnostic-width=80"],
                    vec!["--diagnostic-width", "120"],
                ] {
                    let mut terminal = flags.clone();
                    terminal.extend_from_slice(&width);
                    assert_eq!(
                        piped,
                        key_of_flags(&diagnostic_flag_base(&source, &terminal)),
                        "{terminal:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn every_lint_configuration_shares_one_valid_width_but_not_malformed_ones() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}\n").unwrap();
    let key = |flags: &[&str]| key_of_flags(&diagnostic_flag_base(&source, flags));
    // Lints that can warn render width-dependent output. The wrapper stores
    // that under a width key, so the shared key still omits the width.
    for lint_flags in [
        vec![],
        vec!["--cap-lints=warn"],
        vec!["--cap-lints=allow", "--force-warn=unused"],
        vec!["--cap-lints=allow", "-D", "warnings"],
        vec!["--check-cfg", "--cap-lints=allow"],
        vec!["--error-format=json", "--json=unused-externs"],
    ] {
        let piped = key(&lint_flags);
        for width in [
            vec!["--diagnostic-width=80"],
            vec!["--diagnostic-width", "120"],
        ] {
            let mut terminal = lint_flags.clone();
            terminal.extend_from_slice(&width);
            assert_eq!(piped, key(&terminal), "{terminal:?}");
        }
    }
    let piped = key(&[]);
    for retained in [
        vec!["--diagnostic-width"],
        vec!["--diagnostic-width="],
        vec!["--diagnostic-width=not-a-number"],
        vec!["--diagnostic-width=0"],
        vec!["--diagnostic-width=65536"],
        vec!["--diagnostic-width=80", "--diagnostic-width=120"],
        vec!["--diagnostic-width=80", "--diagnostic-width", "120"],
    ] {
        assert_ne!(piped, key(&retained), "{retained:?}");
    }
}

/// kunobi-ninja/kache#399: lexical `.`/`..` collapse + separator unification.
/// Output uses the host separator (so it lines up with canonical rule
/// prefixes); built with MAIN_SEPARATOR so the test is host-independent.
#[test]
fn lexically_resolve_path_collapses_dot_dot() {
    let s = std::path::MAIN_SEPARATOR_STR;
    let j = |parts: &[&str]| parts.join(s);

    // Unix-style absolute.
    assert_eq!(lexically_resolve_path("/a/b/../c"), j(&["", "a", "c"]));
    assert_eq!(lexically_resolve_path("/a/./b"), j(&["", "a", "b"]));
    // `..` cannot escape the root.
    assert_eq!(lexically_resolve_path("/../a"), j(&["", "a"]));

    // Windows drive + mixed separators + unresolved `..` (the #399 input
    // shape: a relative CARGO_TARGET_DIR joined literally with `/`).
    assert_eq!(
        lexically_resolve_path(r"C:\proj\pkg\..\oot-target\x"),
        format!("C:{}", j(&["", "proj", "oot-target", "x"]))
    );
    assert_eq!(
        lexically_resolve_path(r"C:\u\src\../oot-target\rel\deps"),
        format!("C:{}", j(&["", "u", "oot-target", "rel", "deps"]))
    );

    // Relative paths keep a leading `..`.
    assert_eq!(lexically_resolve_path("../a/b"), j(&["..", "a", "b"]));
    assert_eq!(lexically_resolve_path("."), ".");

    // Already-resolved paths are unchanged on the host (the Linux case).
    let resolved = format!("{}home{}u{}oot{}out", s, s, s, s);
    assert_eq!(lexically_resolve_path(&resolved), resolved);
}

/// kunobi-ninja/kache#399 (the core property): two out-of-tree build paths
/// that differ only in the package-dir component cancelled by `..` resolve
/// so the suffix below their respective roots is identical. That suffix is
/// what survives after the workspace-root prefix is stripped, so the cache
/// key converges across build locations.
#[test]
fn lexically_resolve_path_makes_out_of_tree_suffix_converge() {
    // Cold and a relocate (different drive subtree, different package-dir
    // name) of the same out-of-tree build. The `..` cancels the package dir,
    // so oot-target attaches directly to the package's parent (= the
    // workspace root). The segment from oot-target onward is then identical,
    // which is what survives after the <WORKSPACE> prefix is stripped.
    let cold = lexically_resolve_path(r"C:\proj\scenario\source\..\oot-target\release\build\x\out");
    let reloc = lexically_resolve_path(r"C:\Temp\.tmpAB\..\oot-target\release\build\x\out");
    assert!(!cold.contains(".."), "unresolved .. in {cold}");
    assert!(!reloc.contains(".."), "unresolved .. in {reloc}");
    let from_oot = |p: &str| p[p.find("oot-target").unwrap()..].to_string();
    assert_eq!(from_oot(&cold), from_oot(&reloc));
    let s = std::path::MAIN_SEPARATOR_STR;
    assert_eq!(
        from_oot(&cold),
        ["oot-target", "release", "build", "x", "out"].join(s)
    );
}

/// kunobi-ninja/kache#399 end-to-end at the env-dep layer: an out-of-tree
/// OUT_DIR that arrives with an unresolved `..` (as Windows cargo leaves it
/// for a relative CARGO_TARGET_DIR) must normalize to the same
/// <WORKSPACE>-anchored sentinel regardless of absolute build location, so
/// the key converges and a relocated build hits. Regression for the bug
/// where `normalize_env_dep_value` returned `Unchanged` before resolving:
/// the raw `..`-bearing path matched no canonical rule prefix, so the build
/// location leaked into the key and only the resolved-then-normalized form
/// (matching the rules' own `canonical_string`) converges.
#[test]
fn out_of_tree_out_dir_env_dep_converges_across_locations() {
    let _lock = key_test_lock();

    // Build a real out-of-tree OUT_DIR under `root` with a `..` in the
    // path (root/pkg/../oot-target/...) and return its normalized env-dep
    // value, anchoring <WORKSPACE> at the oot-target dir.
    fn normalized(root: &std::path::Path) -> String {
        let target = root.join("oot-target");
        let out = target
            .join("release")
            .join("build")
            .join("pkg-0000000000000000")
            .join("out");
        std::fs::create_dir_all(&out).unwrap();
        // `pkg` must exist for canonicalize to traverse `pkg/..`.
        std::fs::create_dir_all(root.join("pkg")).unwrap();
        let generated = out.join("generated.rs");
        // Path-only include payload (no `env!("OUT_DIR")` runtime use), and
        // a crate root whose include proves the locator use, so the value
        // is safe to normalize.
        std::fs::write(&generated, b"pub fn marker() -> u8 { 7 }\n").unwrap();
        let lib = root.join("pkg").join("lib.rs");
        std::fs::write(
            &lib,
            r#"include!(concat!(env!("OUT_DIR"), "/generated.rs"));"#,
        )
        .unwrap();

        // The value as Windows cargo hands it over: the package dir is
        // cancelled by a literal `..` rather than pre-resolved.
        let value = root
            .join("pkg")
            .join("..")
            .join("oot-target")
            .join("release")
            .join("build")
            .join("pkg-0000000000000000")
            .join("out")
            .to_string_lossy()
            .into_owned();

        let pn = PathNormalizer::from_env(Some(&target));
        normalize_env_dep_value("test_crate", "OUT_DIR", &value, &[lib, generated], &pn).value
    }

    let cold = tempfile::tempdir().unwrap();
    let reloc = tempfile::tempdir().unwrap();
    let v_cold = normalized(cold.path());
    let v_reloc = normalized(reloc.path());

    assert_eq!(
        v_cold, v_reloc,
        "out-of-tree OUT_DIR must normalize identically across build locations"
    );
    assert!(
        v_cold.contains("<WORKSPACE>"),
        "expected the workspace sentinel, got `{v_cold}`"
    );
    assert!(
        !v_cold.contains(".."),
        "the `..` must be resolved away, got `{v_cold}`"
    );
}

/// H1: a build-script native search path must diverge the key, but
/// cargo's redundant `-L dependency=` (covered by content-hashed
/// `--extern`) must NOT — else every target-dir move busts the cache.
/// Generic `-l` keying, checked on hosts that do not probe native MSVC
/// inputs. On a Windows host the library must exist (fail closed), so the
/// Windows shape lives in the `windows_*` tests with an injected probe.
#[cfg(not(windows))]
#[test]
fn link_search_native_keys_but_dependency_does_not() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let a = key_of(&flag_base(&source, &["-L", "native=/opt/a/lib"]));
    let b = key_of(&flag_base(&source, &["-L", "native=/opt/b/lib"]));
    assert_ne!(a, b, "a different native -L must change the key");

    let dep_x = key_of(&flag_base(&source, &["-L", "dependency=/x/deps"]));
    let dep_y = key_of(&flag_base(&source, &["-L", "dependency=/y/deps"]));
    assert_eq!(
        dep_x, dep_y,
        "cargo's -L dependency= must not affect the key"
    );
}

/// With Cargo's new build-dir layout, a `-sys` crate's
/// `cargo:rustc-link-search=native=$OUT_DIR` reaches every dependent as
/// `<target>/<profile>/build/<pkg>/<hash>/out`. The target directory
/// derived from the dependent's own `--out-dir` must cover it, or the
/// checkout path stays in the key and the dependent misses in every other
/// checkout. The unit is an rlib, as such dependents usually are: a linked
/// output would run the native Windows MSVC link probe, which fails closed
/// on the made-up search directories.
#[test]
fn link_search_into_new_layout_out_dir_is_the_same_in_every_checkout() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let key_in = |checkout: &str| {
        let target = checkout_target(checkout);
        let out_dir = format!("{target}/debug/build/mylib/0123456789abcdef/out");
        let native = format!("native={target}/debug/build/foo-sys/fedcba9876543210/out");
        let argv: Vec<String> = [
            "rustc",
            "--crate-name",
            "mylib",
            &source.to_string_lossy(),
            "--crate-type",
            "lib",
            "--out-dir",
            &out_dir,
            "-L",
            &native,
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let args = RustcArgs::parse(&argv).unwrap();
        let pn = PathNormalizer::empty().with_target_dir(args.target_dir().as_deref());
        compute_cache_key(&args, &FileHasher::new(), &pn, &KeyEnv::default()).unwrap()
    };

    assert_eq!(key_in("checkout-a"), key_in("checkout-b"));
}

/// Executable (`bin`) outputs key the linker identity (a different linker
/// can produce a different binary). A resolvable `-Clinker` is folded in;
/// an unresolvable one isn't. Exercises compute_cache_key's
/// is_executable_output() linker branch (716-723) + get_linker_identity.
///
/// Unix-only: the test relies on `cc` resolving on PATH (it folds `cc
/// --version`), which isn't guaranteed on the Windows CI runner — there
/// both linkers fail to resolve and the keys match. The branch is still
/// covered on Linux/macOS CI.
#[cfg(unix)]
#[test]
fn bin_output_keys_linker_identity() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("main.rs");
    std::fs::write(&source, b"fn main() {}").unwrap();
    let bin = |extra: &[&str]| {
        let mut v = vec![
            "rustc".to_string(),
            "--crate-name".to_string(),
            "app".to_string(),
            source.to_string_lossy().to_string(),
            "--crate-type".to_string(),
            "bin".to_string(),
        ];
        v.extend(extra.iter().map(|s| s.to_string()));
        v
    };

    // A resolvable linker (cc on PATH) folds its version and, on Linux,
    // CRT identity. An unresolvable linker cannot place CRT/startup
    // objects, so the invocation is uncacheable rather than keyed with
    // an empty runtime identity.
    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let key = |args: Vec<String>| {
        let mut parsed = RustcArgs::parse(&args).unwrap();
        parsed.source_file = None;
        compute_cache_key(&parsed, &fh, &pn, &KeyEnv::default())
    };
    let with_cc = key(bin(&["-Clinker=cc"]));
    let with_missing = key(bin(&["-Clinker=/nonexistent/kache-linker-xyz"]));
    match (with_cc, with_missing) {
        (Ok(cc), Ok(missing)) => {
            assert_ne!(cc, missing, "linker choice must affect a bin's cache key");
            assert_eq!(cc, key(bin(&["-Clinker=cc"])).unwrap());
        }
        (Ok(_), Err(_)) => {}
        (Err(_), Err(_)) => {}
        (Err(err), Ok(_)) => {
            panic!("unresolvable linker produced a key while cc failed: {err:#}")
        }
    }
}

/// A readable `--extern name=path` rlib is content-hashed into the key (not
/// path-hashed): the same path with different artifact bytes must diverge.
/// Exercises compute_cache_key's extern Ok(dep_hash) branch (552-557).
#[test]
fn extern_artifact_content_changes_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let dep = dir.path().join("libdep.rlib");
    let extern_arg = format!("foo={}", dep.to_str().unwrap());

    std::fs::write(&dep, b"rlib content A").unwrap();
    let key_a = key_of_flags(&flag_base(&source, &["--extern", &extern_arg]));

    std::fs::write(&dep, b"rlib content B (different)").unwrap();
    let key_b = key_of_flags(&flag_base(&source, &["--extern", &extern_arg]));
    assert_ne!(
        key_a, key_b,
        "extern artifact content must change the key (content-hashed)"
    );

    std::fs::write(&dep, b"rlib content A").unwrap();
    let key_a2 = key_of_flags(&flag_base(&source, &["--extern", &extern_arg]));
    assert_eq!(key_a, key_a2, "same extern content -> same key");
}

/// H1: `-Z` codegen flags arriving on argv must be keyed.
#[test]
fn fold_field_is_unambiguous_across_value_boundaries() {
    // kunobi-ninja/kache#324: length-prefixing free-text key fields removes
    // delimiter/boundary ambiguity that the old `\n`/`=` form allowed.
    let h = |parts: &[(&[u8], &[u8])]| {
        let mut hasher = blake3::Hasher::new();
        for (l, v) in parts {
            fold_field(&mut hasher, l, v);
        }
        hasher.finalize().to_hex().to_string()
    };

    // Same label, value bytes shifted across the boundary: ("a","bc") vs
    // ("ab","c") must not collide.
    assert_ne!(
        h(&[(b"x:", b"a"), (b"x:", b"bc")]),
        h(&[(b"x:", b"ab"), (b"x:", b"c")]),
    );

    // The exact old-encoding collision: a single cfg value that embeds the
    // `\n` delimiter must not equal two separate cfgs.
    assert_ne!(
        h(&[(b"cfg:", b"a\ncfg:b")]),
        h(&[(b"cfg:", b"a"), (b"cfg:", b"b")]),
    );
}

#[test]
fn unstable_flag_changes_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let none = key_of_flags(&flag_base(&source, &[]));
    let san = key_of_flags(&flag_base(&source, &["-Z", "sanitizer=address"]));
    assert_ne!(none, san, "a -Z codegen flag must change the key");
    assert_eq!(
        san,
        key_of_flags(&flag_base(&source, &["-Zsanitizer=address"]))
    );
}

/// `-Z threads` sets front-end parallelism and does not change the output,
/// so it is not key material. Every other `-Z` flag stays keyed.
#[test]
fn threads_unstable_flag_does_not_change_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let base = key_of_flags(&flag_base(&source, &[]));
    let attached = key_of_flags(&flag_base(&source, &["-Zthreads=1"]));
    let separated = key_of_flags(&flag_base(&source, &["-Z", "threads=8"]));
    let bare = key_of_flags(&flag_base(&source, &["-Z", "threads"]));
    assert_eq!(base, attached, "-Zthreads must not change the key");
    assert_eq!(
        attached, separated,
        "both spellings of -Z threads share a key"
    );
    assert_eq!(base, bare, "a valueless -Z threads must not change the key");

    let share = key_of_flags(&flag_base(&source, &["-Zshare-generics=off"]));
    assert_ne!(base, share, "-Zshare-generics must change the key");
    let share_and_threads = key_of_flags(&flag_base(
        &source,
        &["-Zthreads=8", "-Zshare-generics=off"],
    ));
    assert_eq!(
        share, share_and_threads,
        "adding -Zthreads beside another -Z flag must not change the key"
    );

    let near_name = key_of_flags(&flag_base(&source, &["-Zthreads-count=8"]));
    assert_ne!(
        base, near_name,
        "a -Z flag whose name is not exactly threads must change the key"
    );
    let suffix = key_of_flags(&flag_base(&source, &["-Z", "not-threads=1"]));
    assert_ne!(
        base, suffix,
        "a -Z flag whose name is not exactly threads must change the key"
    );
    let value_mentions_threads = key_of_flags(&flag_base(&source, &["-Zshare-generics=threads"]));
    assert_ne!(
        base, value_mentions_threads,
        "mentioning threads in another flag's value must still change the key"
    );
    assert_ne!(share, value_mentions_threads);
}

/// A `--target` value can be a path to a custom target JSON spec (Firefox /
/// embedded toolchains). Its file CONTENT — data-layout, target features,
/// linker, panic strategy — must be folded into the key, so the same path
/// with different content diverges. Exercises compute_cache_key's
/// `target_path.is_file()` spec-hashing branch.
#[test]
fn custom_target_spec_file_content_changes_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let spec = dir.path().join("my-target.json");
    let spec_arg = format!("--target={}", spec.to_str().unwrap());

    std::fs::write(&spec, br#"{"llvm-target":"x","data-layout":"e-A"}"#).unwrap();
    let key_a = key_of_flags(&flag_base(&source, &[&spec_arg]));

    // Same --target path, different spec content -> different key.
    std::fs::write(&spec, br#"{"llvm-target":"x","data-layout":"e-B"}"#).unwrap();
    let key_b = key_of_flags(&flag_base(&source, &[&spec_arg]));
    assert_ne!(
        key_a, key_b,
        "custom target spec file content must change the key"
    );

    // Restoring the original content reproduces the original key.
    std::fs::write(&spec, br#"{"llvm-target":"x","data-layout":"e-A"}"#).unwrap();
    let key_a2 = key_of_flags(&flag_base(&source, &[&spec_arg]));
    assert_eq!(key_a, key_a2, "same spec content -> same key");
}

/// A trusted codegen backend dylib is keyed by content: a rebuild in place
/// changes the key, the same bytes at another checkout's path do not.
/// A toolchain backend name stays keyed as written.
#[test]
fn codegen_backend_dylib_is_keyed_by_content_not_path() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let clone_a = dir.path().join("a/librustc_codegen_x.so");
    let clone_b = dir.path().join("b/librustc_codegen_x.so");
    for backend in [&clone_a, &clone_b] {
        std::fs::create_dir_all(backend.parent().unwrap()).unwrap();
        std::fs::write(backend, b"backend-v1").unwrap();
    }
    let flag = |backend: &Path| format!("-Zcodegen-backend={}", backend.display());

    let a = key_of_flags(&flag_base(&source, &[&flag(&clone_a)]));
    let b = key_of_flags(&flag_base(&source, &[&flag(&clone_b)]));
    assert_eq!(a, b, "identical backends at different paths share a key");

    std::fs::write(&clone_a, b"backend-v2").unwrap();
    let rebuilt = key_of_flags(&flag_base(&source, &[&flag(&clone_a)]));
    assert_ne!(a, rebuilt, "a rebuilt backend must change the key");

    let sysroot = dir.path().join("sysroot");
    let backends = sysroot_codegen_backends(&sysroot);
    for name in ["cranelift", "gcc"] {
        std::fs::write(backends.join(backend_library(name, "")), b"same bytes").unwrap();
    }
    let named = |name: &str| {
        key_of_flags(&flag_base(
            &source,
            &[
                "--sysroot",
                &sysroot.to_string_lossy(),
                &format!("-Zcodegen-backend={name}"),
            ],
        ))
    };
    let cranelift = named("cranelift");
    assert_ne!(
        cranelift,
        named("gcc"),
        "toolchain backend names stay keyed"
    );
    assert_ne!(cranelift, a);

    let missing = dir.path().join("missing.so");
    let mut parsed = RustcArgs::parse(&flag_base(&source, &[&flag(&missing)])).unwrap();
    parsed.source_file = None;
    assert!(
        compute_cache_key(
            &parsed,
            &FileHasher::new(),
            &PathNormalizer::empty(),
            &KeyEnv::default()
        )
        .is_err(),
        "an unreadable backend must not produce a key"
    );
}

/// `<sysroot>/lib/rustlib/<host>/codegen-backends`, created, for the rustc
/// the key tests run.
fn sysroot_codegen_backends(sysroot: &Path) -> PathBuf {
    let version = get_rustc_version(Path::new("rustc")).unwrap();
    let backends = sysroot
        .join("lib")
        .join("rustlib")
        .join(rustc_host_triple(&version).unwrap())
        .join("codegen-backends");
    std::fs::create_dir_all(&backends).unwrap();
    backends
}

/// The file name rustc loads for backend `name`, with `release` appended.
fn backend_library(name: &str, release: &str) -> String {
    format!(
        "{}rustc_codegen_{name}{release}{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    )
}

/// A backend selected by name is keyed by the library rustc loads for it,
/// so a toolchain whose backend is rebuilt in place, with the same
/// `rustc -vV`, does not serve outputs of the old backend.
#[test]
fn named_codegen_backend_is_keyed_by_its_library() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let sysroot = dir.path().join("sysroot");
    let backends = sysroot_codegen_backends(&sysroot);
    let key = |name: &str| {
        let mut parsed = RustcArgs::parse(&flag_base(
            &source,
            &[
                "--sysroot",
                &sysroot.to_string_lossy(),
                &format!("-Zcodegen-backend={name}"),
            ],
        ))
        .unwrap();
        parsed.source_file = None;
        compute_cache_key(
            &parsed,
            &FileHasher::new(),
            &PathNormalizer::empty(),
            &KeyEnv::default(),
        )
    };

    assert!(
        key("kachetest").is_err(),
        "a backend that is not installed must not produce a key"
    );
    std::fs::write(backends.join(backend_library("kachetest", "")), b"v1").unwrap();
    let first = key("kachetest").unwrap();
    std::fs::write(
        backends.join(backend_library("kachetest", "")),
        b"v2 rebuilt",
    )
    .unwrap();
    let rebuilt = key("kachetest").unwrap();
    assert_ne!(first, rebuilt, "a rebuilt backend must change the key");

    // Other files in the directory are not this backend.
    std::fs::write(backends.join(backend_library("kachetest_other", "")), b"x").unwrap();
    std::fs::write(backends.join("librustc_codegen_kachetest.a"), b"x").unwrap();
    assert_eq!(rebuilt, key("kachetest").unwrap());

    std::fs::write(
        backends.join(backend_library("kachetest", "-1.99.0-nightly")),
        b"release",
    )
    .unwrap();
    assert_ne!(
        rebuilt,
        key("kachetest").unwrap(),
        "the release-suffixed library is one rustc loads too"
    );
}

/// Under `cargo clippy` the outer compiler is `clippy-driver`, whose
/// `--version --verbose` has no `host:` line. A named backend is still keyed,
/// with the host and sysroot of the inner rustc (#1944).
#[cfg(unix)]
#[test]
fn named_codegen_backend_is_keyed_under_clippy_driver() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let driver = dir.path().join("clippy-driver");
    kache_fs::testutil::write_executable(
        &driver,
        "#!/bin/sh\necho 'clippy 0.1.98 (abc 2026-09-01)'\n",
    );
    let sysroot = dir.path().join("sysroot");
    let library = sysroot_codegen_backends(&sysroot).join(backend_library("kachetest", ""));
    let key = || {
        let mut args = vec![driver.to_string_lossy().into_owned()];
        args.extend(flag_base(
            &source,
            &[
                "--sysroot",
                &sysroot.to_string_lossy(),
                "-Zcodegen-backend=kachetest",
            ],
        ));
        let mut parsed = RustcArgs::parse(&args).unwrap();
        assert!(parsed.is_clippy_chain());
        parsed.source_file = None;
        compute_cache_key(
            &parsed,
            &FileHasher::new(),
            &PathNormalizer::empty(),
            &KeyEnv::default(),
        )
    };

    std::fs::write(&library, b"v1").unwrap();
    let first = key().unwrap();
    std::fs::write(&library, b"v2 rebuilt").unwrap();
    assert_ne!(
        first,
        key().unwrap(),
        "a rebuilt backend must change the key"
    );
}

/// Every sysroot rustc may search contributes its backend libraries; a
/// sysroot without a `codegen-backends` directory contributes none.
#[test]
fn codegen_backend_libraries_span_every_sysroot() {
    let dir = tempfile::tempdir().unwrap();
    let host = "aarch64-apple-darwin";
    let sysroot = |name: &str| dir.path().join(name);
    for (name, content) in [
        ("explicit", b"explicit".as_slice()),
        ("default", b"default"),
    ] {
        let backends = sysroot(name)
            .join("lib")
            .join("rustlib")
            .join(host)
            .join("codegen-backends");
        std::fs::create_dir_all(&backends).unwrap();
        std::fs::write(backends.join(backend_library("gcc", "")), content).unwrap();
    }
    let hasher = FileHasher::new();
    let libraries = |sysroots: &[&str]| {
        codegen_backend_libraries(
            sysroots.iter().map(|name| sysroot(name)),
            host,
            "gcc",
            &hasher,
        )
        .unwrap()
    };

    let both = libraries(&["missing", "explicit", "default"]);
    assert_eq!(both.len(), 2);
    assert!(
        both.iter()
            .all(|(file, _)| *file == backend_library("gcc", ""))
    );
    assert_ne!(both[0].1, both[1].1);
    assert!(libraries(&["missing"]).is_empty());

    // A directory that exists but cannot be listed is not a missing one.
    let unlistable = sysroot("unlistable").join("lib").join("rustlib").join(host);
    std::fs::create_dir_all(&unlistable).unwrap();
    std::fs::write(unlistable.join("codegen-backends"), b"not a directory").unwrap();
    assert!(codegen_backend_libraries([sysroot("unlistable")], host, "gcc", &hasher).is_err());
}

/// An explicit `--sysroot` wins; otherwise the toolchain reports its own.
#[test]
fn rustc_sysroot_prefers_the_explicit_one() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    let explicit = dir.path().join("sysroot");
    let args = |extra: &[&str]| RustcArgs::parse(&flag_base(&source, extra)).unwrap();
    assert_eq!(
        get_rustc_sysroot(&args(&["--sysroot", &explicit.to_string_lossy()])),
        Some(explicit)
    );
    let own = get_rustc_sysroot(&args(&[])).unwrap();
    assert!(
        own.join("lib").join("rustlib").is_dir(),
        "{}",
        own.display()
    );
}

/// rustc looks for a linker named without a directory in the tool directory
/// of an explicit `--sysroot`, then in that of its own sysroot. Behind a
/// workspace wrapper, the sysroot is the inner rustc's.
#[test]
fn rustc_tool_dirs_follow_rustcs_sysroot_order() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    let explicit = dir.path().join("sysroot");
    let host = "x86_64-pc-windows-msvc";
    let tools = |sysroot: &Path| sysroot.join("lib").join("rustlib").join(host).join("bin");
    let args = |extra: &[&str]| RustcArgs::parse(&flag_base(&source, extra)).unwrap();
    let own = get_rustc_sysroot(&args(&[])).unwrap();

    assert_eq!(rustc_tool_dirs(&args(&[]), host).unwrap(), [tools(&own)]);
    assert_eq!(
        rustc_tool_dirs(&args(&["--sysroot", &explicit.to_string_lossy()]), host).unwrap(),
        [tools(&explicit), tools(&own)]
    );

    let mut wrapped = args(&[]);
    wrapped.inner_rustc = Some(wrapped.rustc.clone());
    wrapped.rustc = dir.path().join("workspace-wrapper");
    assert_eq!(rustc_tool_dirs(&wrapped, host).unwrap(), [tools(&own)]);

    // Without rustc's own sysroot the lookup could find another linker.
    wrapped.inner_rustc = Some(dir.path().join("missing-rustc"));
    let explicit_only = format!("--sysroot={}", explicit.display());
    let mut with_explicit =
        RustcArgs::parse(&flag_base(&source, &[explicit_only.as_str()])).unwrap();
    with_explicit.inner_rustc = wrapped.inner_rustc.clone();
    for args in [&wrapped, &with_explicit] {
        let error = rustc_tool_dirs(args, host).unwrap_err();
        assert!(error.to_string().contains("sysroot"), "{error:#}");
    }
}

/// H2: `--sysroot` selects which std rustc links against; with the
/// same rustc version, a different sysroot must diverge the key.
#[test]
fn sysroot_changes_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let a = key_of_flags(&flag_base(&source, &["--sysroot", "/opt/std-a"]));
    let b = key_of_flags(&flag_base(&source, &["--sysroot", "/opt/std-b"]));
    let none = key_of_flags(&flag_base(&source, &[]));
    assert_ne!(a, b, "a different --sysroot must change the key");
    assert_ne!(none, a, "adding --sysroot must change the key");
    assert_eq!(
        a,
        key_of_flags(&flag_base(&source, &["--sysroot=/opt/std-a"]))
    );
}

/// H3: a `--target` custom JSON spec must be keyed by its CONTENTS,
/// so editing the spec in place diverges the key (path string alone
/// would not).
#[test]
fn target_spec_contents_change_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let spec = dir.path().join("custom.json");

    std::fs::write(&spec, br#"{"llvm-target":"x86_64","data-layout":"e-m:e"}"#).unwrap();
    let args = flag_base(&source, &["--target", &spec.to_string_lossy()]);
    let before = key_of_flags(&args);

    // Edit the spec in place — same path, different codegen contract.
    std::fs::write(
        &spec,
        br#"{"llvm-target":"x86_64","data-layout":"DIFFERENT"}"#,
    )
    .unwrap();
    let after = key_of_flags(&args);
    assert_ne!(before, after, "editing the target spec must change the key");
}

#[test]
fn test_cache_key_changes_with_source() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");

    // First version
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let args_vec: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
    ];
    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let parsed1 = RustcArgs::parse(&args_vec).unwrap();
    let key1 = compute_cache_key(&parsed1, &fh, &pn, &KeyEnv::default()).unwrap();

    // Modified source
    std::fs::write(&source, b"pub fn hello() { println!(\"hi\"); }").unwrap();
    let parsed2 = RustcArgs::parse(&args_vec).unwrap();
    let key2 = compute_cache_key(&parsed2, &fh, &pn, &KeyEnv::default()).unwrap();

    assert_ne!(key1, key2);
}

#[test]
fn test_unreadable_dep_produces_stable_key() {
    let _lock = key_test_lock();
    // Simulate unreadable deps (sysroot crates) from two different paths —
    // the cache key should be identical because we use a sentinel, not the path.
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    // Create two "dep" paths that both point to non-existent files (will fail hash_file)
    let dep_a = std::path::PathBuf::from("/home/runner/.rustup/toolchains/stable/lib/libstd.rlib");
    let dep_b = std::path::PathBuf::from("/Users/dev/.rustup/toolchains/stable/lib/libstd.rlib");

    let args_vec: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
    ];

    let mut parsed_a = RustcArgs::parse(&args_vec).unwrap();
    parsed_a.externs.push(crate::args::ExternDep {
        name: "std".to_string(),
        path: Some(dep_a),
    });

    let mut parsed_b = RustcArgs::parse(&args_vec).unwrap();
    parsed_b.externs.push(crate::args::ExternDep {
        name: "std".to_string(),
        path: Some(dep_b),
    });

    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let key_a = compute_cache_key(&parsed_a, &fh, &pn, &KeyEnv::default()).unwrap();
    let key_b = compute_cache_key(&parsed_b, &fh, &pn, &KeyEnv::default()).unwrap();
    assert_eq!(
        key_a, key_b,
        "unreadable deps with different paths should produce the same key"
    );
}

/// MSVC writes the time and a new PDB GUID into every link; an incremental
/// rustc names the objects of a macOS debug map with a new suffix. A proc
/// macro relinked from the same code keeps the key of a crate that uses it;
/// a change to its code still changes that key.
#[test]
fn relinked_proc_macro_keeps_the_dependent_key() {
    use crate::extern_digest::fixture_dylib;
    use crate::pe_pdb::fixture_dll;
    let _lock = key_test_lock();
    for (name, fixture) in [
        (
            "pm-0123456789abcdef.dll",
            fixture_dll as fn(u8, u8) -> Vec<u8>,
        ),
        ("libpm-0123456789abcdef.dylib", fixture_dylib),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let library = dir.path().join(name);
        let key_with =
            |link: u8, code: u8| dependent_key(dir.path(), &library, &fixture(link, code));
        let first_link = key_with(1, 0);
        assert_eq!(first_link, key_with(2, 0), "{name} relinked");
        assert_ne!(first_link, key_with(1, 1), "{name} code changed");
    }
}

/// The key of a crate in `dir` that uses the proc macro at `library`,
/// written with `bytes`.
fn dependent_key(dir: &Path, library: &Path, bytes: &[u8]) -> String {
    let source = dir.join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    std::fs::write(library, bytes).unwrap();
    let args_vec: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        "--extern".to_string(),
        format!("pm={}", library.display()),
    ];
    let parsed = RustcArgs::parse(&args_vec).unwrap();
    compute_cache_key(
        &parsed,
        &FileHasher::new(),
        &PathNormalizer::empty(),
        &KeyEnv::default(),
    )
    .unwrap()
}

/// Links a real proc macro twice from the same code with debug info, then
/// once changed: the two links key a dependent the same, the change does
/// not. On Linux the links are byte-identical; on macOS and Windows they are
/// not.
#[test]
fn a_proc_macro_relinked_by_rustc_keeps_the_dependent_key() {
    if !rustc_available() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let link = |answer: &str, copy: &str| {
        let source = dir.path().join("pm.rs");
        let code = format!(
            "extern crate proc_macro;\n#[proc_macro]\npub fn answer(_: proc_macro::TokenStream) -> proc_macro::TokenStream {{ \"{answer}\".parse().unwrap() }}\n"
        );
        std::fs::write(&source, code).unwrap();
        let mut rustc = std::process::Command::new("rustc");
        // Other tests move the process's working directory into temporary
        // directories that may be gone by now; rustup refuses to run there.
        rustc.current_dir(dir.path());
        rustc
            .args([
                "--crate-type=proc-macro",
                "--crate-name=pm",
                "--edition=2021",
            ])
            .args(["-Cdebuginfo=2", "-Cextra-filename=-0123456789abcdef"])
            .arg("--out-dir")
            .arg(dir.path().join("out"))
            .arg(&source);
        if cfg!(target_os = "macos") {
            // Cargo's default for dev profiles on macOS; it keeps the debug
            // map's object names in the dylib. Under -Cincremental, rustc
            // gives those names a random suffix per invocation. Elsewhere a
            // plain link suffices: link.exe rewrites its stamps on every
            // link, and an ELF relink is byte-identical.
            rustc.arg("-Csplit-debuginfo=unpacked").arg(format!(
                "-Cincremental={}",
                dir.path().join("incremental").display()
            ));
        }
        let output = rustc.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let library = std::fs::read_dir(dir.path().join("out"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.extension()
                    .is_some_and(|ext| ["dll", "dylib", "so"].contains(&ext.to_str().unwrap()))
            })
            .expect("rustc linked the proc macro");
        let kept = dir.path().join(copy).join(library.file_name().unwrap());
        std::fs::create_dir_all(kept.parent().unwrap()).unwrap();
        std::fs::copy(&library, &kept).unwrap();
        FileHasher::new().hash_extern(&kept).unwrap()
    };
    let first = link("42", "first");
    assert_eq!(first, link("42", "second"), "relinked");
    assert_ne!(first, link("43", "changed"), "code changed");
}

#[test]
fn hash_extern_unstamps_only_a_dll_or_dylib() {
    use crate::extern_digest::{fixture_dylib, unstamped_digest};
    use crate::pe_pdb::fixture_dll;
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::new();
    let write = |name: &str, bytes: &[u8]| {
        let path = dir.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    };
    // A Linux library or an rlib is keyed by every byte.
    for name in ["libpm.so", "libdep.rlib"] {
        let path = write(name, &fixture_dylib(1, 0));
        assert_eq!(fh.hash_extern(&path).unwrap(), fh.hash(&path).unwrap());
    }
    for (name, bytes) in [
        ("PM.DLL", fixture_dll(1, 0)),
        ("libpm.dylib", fixture_dylib(1, 0)),
    ] {
        let path = write(name, &bytes);
        assert_eq!(
            Some(fh.hash_extern(&path).unwrap()),
            unstamped_digest(&mut bytes.clone()),
            "{name}"
        );
    }
    let path = write("pm.dll", b"not a PE image");
    assert_eq!(fh.hash_extern(&path).unwrap(), fh.hash(&path).unwrap());
    // The second read of a PE `.dll` counts as one more miss.
    let path = write("pm.dll", &fixture_dll(1, 0));
    let whole = hash_cost(&fh, || fh.hash(&path).unwrap()).1;
    let unstamped = hash_cost(&fh, || fh.hash_extern(&path).unwrap()).1;
    let len = fixture_dll(1, 0).len() as u64;
    assert_eq!(unstamped, (whole.0, whole.1 + 1, whole.2 + len));
}

/// What `call` returns, and the hits, misses and bytes it added to
/// `fh`'s statistics.
fn hash_cost<T>(fh: &FileHasher<'_>, call: impl FnOnce() -> T) -> (T, (u64, u64, u64)) {
    let before = fh.stats();
    let value = call();
    let after = fh.stats();
    let cost = (
        after.cache_hits - before.cache_hits,
        after.cache_misses - before.cache_misses,
        after.bytes_hashed - before.bytes_hashed,
    );
    (value, cost)
}

/// The unstamped digest is of the bytes the whole-file hash guards: a
/// `.dll` rewritten between the two reads keeps the whole-file hash.
#[test]
fn hash_extern_keeps_the_whole_file_hash_when_the_dll_moves_between_reads() {
    use crate::pe_pdb::fixture_dll;
    let dir = tempfile::tempdir().unwrap();
    let dll = dir.path().join("pm.dll");
    std::fs::write(&dll, fixture_dll(1, 0)).unwrap();
    let relinked = std::cell::Cell::new(false);
    let relinked = std::rc::Rc::new(relinked);
    let seen = relinked.clone();
    set_before_read(Some(Box::new(move |path| {
        if path.ends_with("pm.dll") && !seen.replace(true) {
            std::fs::write(path, fixture_dll(2, 0)).unwrap();
        }
    })));
    let hashed = FileHasher::new().hash_extern(&dll);
    set_before_read(None);
    assert!(relinked.get(), "the hook ran before the second read");
    assert_eq!(
        hashed.unwrap(),
        blake3::hash(&fixture_dll(1, 0)).to_hex().to_string()
    );
}

/// The digest is memoised per stamp under its own namespace, from
/// `MIN_PERSISTED_HASH_BYTES` up, and a row is served without a read.
#[test]
fn hash_extern_memoises_the_unstamped_digest_per_stamp() {
    use crate::extern_digest::unstamped_digest;
    use crate::pe_pdb::fixture_dll;
    let dir = tempfile::tempdir().unwrap();
    let fh = FileHasher::persistent(&dir.path().join("index.db"));
    let cache = fh.cache.as_ref().expect("persistent cache opens");
    let threshold = usize::try_from(MIN_PERSISTED_HASH_BYTES).unwrap();
    let row_for = |path: &Path| {
        let fingerprint = FileFingerprint::from_path(path).unwrap();
        FileFingerprint {
            path: format!("extern-unstamped-v1\0{}", fingerprint.path),
            ..fingerprint
        }
    };
    for (name, len, memoised) in [
        ("small.dll", threshold - 1, false),
        ("exact.dll", threshold, true),
    ] {
        let dll = dir.path().join(name);
        let mut bytes = fixture_dll(1, 0);
        bytes.resize(len, 0);
        std::fs::write(&dll, &bytes).unwrap();
        let hash = fh.hash_extern(&dll).unwrap();
        assert_eq!(Some(hash.clone()), unstamped_digest(&mut bytes), "{name}");
        fh.flush_memo_as_if_settled();
        let expected = memoised.then_some(hash);
        assert_eq!(cache.get(&row_for(&dll)).unwrap(), expected, "{name}");
    }
    let dll = dir.path().join("exact.dll");
    cache.put(&row_for(&dll), "memoised-sentinel").unwrap();
    let whole = hash_cost(&fh, || fh.hash(&dll).unwrap()).1;
    let (hash, served) = hash_cost(&fh, || fh.hash_extern(&dll).unwrap());
    assert_eq!(hash, "memoised-sentinel");
    assert_eq!(served, (whole.0 + 1, whole.1, whole.2), "a hit, no read");
}

/// [`path_is_only_used_for_includes`] with both sides in probe form, as the
/// key computation calls it.
fn locates_includes(value: &str, source_files: &[PathBuf]) -> bool {
    let paths = EnvDepPaths::new(None, source_files);
    path_is_only_used_for_includes(EnvDepValue::new(value).probe(), paths.source_probes())
}

#[test]
fn path_is_only_used_for_includes_detects_include_pattern() {
    // serde-style include!() puts a build.rs-generated file into
    // dep-info source_files. The OUT_DIR value is the parent dir
    // of that file → safe to normalize.
    let dir = tempfile::tempdir().unwrap();
    let out_dir = dir.path().join("build/serde-abc/out");
    std::fs::create_dir_all(&out_dir).unwrap();
    let included = out_dir.join("private.rs");
    std::fs::write(&included, b"// generated").unwrap();
    let source_files = vec![std::path::PathBuf::from("/src/lib.rs"), included.clone()];
    assert!(
        locates_includes(out_dir.to_str().unwrap(), &source_files),
        "OUT_DIR contains an included source file → safe to normalize"
    );
}

#[test]
fn path_is_only_used_for_includes_rejects_env_value_pattern() {
    // out-dir-runtime fixture: const X: &str = env!("OUT_DIR");
    // No source file under OUT_DIR → conservatively keep
    // absolute so cache keys diverge across worktrees.
    let dir = tempfile::tempdir().unwrap();
    let out_dir = dir.path().join("build/foo/out");
    std::fs::create_dir_all(&out_dir).unwrap();
    // dep-info source_files contains only the crate root,
    // nothing under OUT_DIR.
    let source_files = vec![std::path::PathBuf::from("/src/main.rs")];
    assert!(
        !locates_includes(out_dir.to_str().unwrap(), &source_files),
        "no source under OUT_DIR → unsafe to normalize"
    );
}

#[test]
fn path_is_only_used_for_includes_handles_macos_symlink_form() {
    // The same canonicalization concern that motivated
    // PathNormalizer: on macOS the OUT_DIR value may be in
    // /private/tmp/... form while source paths report /tmp/...
    // (or vice versa). Canonical-path comparison must succeed
    // either way.
    if !cfg!(target_os = "macos") {
        return;
    }
    let unique = format!("kache-cache-key-test-{}", std::process::id());
    let real_out = std::path::Path::new("/tmp").join(&unique).join("out");
    std::fs::create_dir_all(&real_out).unwrap();
    let included = real_out.join("private.rs");
    std::fs::write(&included, b"// generated").unwrap();

    // OUT_DIR comes from cargo as /private/tmp/... form
    let out_dir_value = format!("/private/tmp/{unique}/out");
    // source_files reports /tmp/... (the symlink form)
    let source_files = vec![included];

    let result = locates_includes(&out_dir_value, &source_files);
    let _ = std::fs::remove_dir_all(std::path::Path::new("/tmp").join(&unique));
    assert!(
        result,
        "canonical-path comparison must see through the symlink"
    );
}

#[test]
fn out_dir_probe_needs_an_absolute_out_dir() {
    assert_eq!(out_dir_probe(None), None);
    assert_eq!(out_dir_probe(Some(OsStr::new(""))), None);
    assert_eq!(
        out_dir_probe(Some(OsStr::new("kache-no-such-dir/out"))),
        None
    );
    let dir = tempfile::tempdir().unwrap();
    let canonical = dir.path().canonicalize().unwrap();
    assert_eq!(
        out_dir_probe(Some(dir.path().as_os_str())),
        Some(canonical.clone())
    );
    // An absolute OUT_DIR that does not exist anchors in its raw form.
    let missing = canonical.join("missing/out");
    assert_eq!(out_dir_probe(Some(missing.as_os_str())), Some(missing));
}

#[test]
fn out_dir_suffix_is_relative_to_out_dir_by_components() {
    let out = Path::new("/o/out");
    let suffix = |value: &str| out_dir_relative_suffix(Path::new(value), out);
    assert_eq!(suffix("/o/out"), Some(String::new()));
    assert_eq!(suffix("/o/out/gen/x.rs"), Some("gen/x.rs".to_string()));
    assert_eq!(suffix("/o/out2/x.rs"), None);
    assert_eq!(suffix("/o"), None);
    // A backslash separates on Windows and is part of a name on Unix; the
    // suffix spells it `/` either way.
    assert_eq!(suffix("/o/out/gen\\x.rs"), Some("gen/x.rs".to_string()));
}

#[test]
fn env_dep_paths_anchor_only_on_a_usable_out_dir() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().canonicalize().unwrap().join("pkg-1/out");
    std::fs::create_dir_all(&out).unwrap();
    let generated = out.join("consts.rs");
    std::fs::write(&generated, b"").unwrap();
    let generated = generated.to_str().unwrap();
    let suffix = |out_dir: Option<&OsStr>, value: &str| {
        EnvDepPaths::new(out_dir, &[]).out_dir_suffix(&EnvDepValue::new(value))
    };

    let out_dir = Some(out.as_os_str());
    assert_eq!(suffix(out_dir, generated), Some("consts.rs".to_string()));
    assert_eq!(suffix(out_dir, out.to_str().unwrap()), Some(String::new()));
    assert_eq!(suffix(None, generated), None);
    assert_eq!(suffix(Some(OsStr::new("pkg-1/out")), generated), None);
    // A value that does not exist compares in its raw form.
    let gone = out.join("gone.rs");
    assert_eq!(
        suffix(out_dir, gone.to_str().unwrap()),
        Some("gone.rs".to_string())
    );

    assert_eq!(out_dir_unit(out_dir), "pkg-1");
    assert_eq!(out_dir_unit(Some(OsStr::new("out"))), "");
    assert_eq!(out_dir_unit(None), "");
}

#[cfg(unix)]
#[test]
fn env_dep_paths_see_through_a_symlinked_out_dir() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().canonicalize().unwrap().join("real");
    let out = real.join("pkg-1/out");
    std::fs::create_dir_all(&out).unwrap();
    let generated = out.join("consts.rs");
    std::fs::write(&generated, b"").unwrap();
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let linked_out = link.join("pkg-1/out");
    let linked_generated = linked_out.join("consts.rs");

    // OUT_DIR through the link and the value real, then the reverse.
    let via_link = EnvDepPaths::new(Some(linked_out.as_os_str()), &[]);
    assert_eq!(
        via_link.out_dir_suffix(&EnvDepValue::new(generated.to_str().unwrap())),
        Some("consts.rs".to_string())
    );
    let direct = EnvDepPaths::new(Some(out.as_os_str()), &[]);
    assert_eq!(
        direct.out_dir_suffix(&EnvDepValue::new(linked_generated.to_str().unwrap())),
        Some("consts.rs".to_string())
    );
    // The unit name comes from OUT_DIR as given.
    assert_eq!(out_dir_unit(via_link.out_dir), "pkg-1");

    // Source files resolve through the link too.
    assert!(locates_includes(out.to_str().unwrap(), &[linked_generated]));
    assert!(locates_includes(linked_out.to_str().unwrap(), &[generated]));
}

#[test]
fn source_probes_fall_back_to_the_raw_path() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let out = root.join("out");
    std::fs::create_dir_all(&out).unwrap();
    let sources = [root.join("src/lib.rs"), out.join("gone.rs")];

    let paths = EnvDepPaths::new(None, &sources);
    assert_eq!(paths.source_probes(), &sources);
    let out = out.to_str().unwrap();
    assert!(locates_includes(out, &sources));
    assert!(!locates_includes(out, &sources[..1]));
}

/// A value that does not exist but resolves lexically to a path under
/// OUT_DIR is compared in its resolved form, not as written.
#[cfg(unix)]
#[test]
fn a_missing_value_compares_in_its_resolved_form() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().canonicalize().unwrap().join("pkg-1/out");
    std::fs::create_dir_all(&out).unwrap();
    let value = format!("{}/sub/../gen.rs", out.display());
    let pn = PathNormalizer::empty().with_path_only_env_vars(vec!["c:GEN".to_string()]);

    let dep = normalize_env_dep_value_in("c", "GEN", &value, &[], &pn, Some(out.as_os_str()));
    assert_eq!(dep.decision, EnvDepNormalizationDecision::ForcedPathOnly);
    assert_eq!(dep.value, "<OUT_DIR:pkg-1>/gen.rs");
}

#[test]
fn source_env_dep_use_detector_allows_include_locators() {
    let source = r#"
include!(concat!(env!("OUT_DIR"), "/generated.rs"));
include_str!(concat!(env ! ( "OUT_DIR" ), "/template.txt"));
include_bytes!(env!("BLOB_PATH"));
"#;
    assert_eq!(
        source_env_dep_use(source, "OUT_DIR"),
        SourceEnvDepUse::IncludeLocator
    );
    assert_eq!(
        source_env_dep_use(source, "BLOB_PATH"),
        SourceEnvDepUse::IncludeLocator
    );
}

#[test]
fn source_env_dep_use_detector_rejects_runtime_values() {
    let source = r#"
const OUT_DIR: &str = env!("OUT_DIR");
const MAYBE_OUT_DIR: Option<&str> = option_env!("OUT_DIR");
const PATH: &str = concat!(env!("OUT_DIR"), "/data.txt");
"#;
    assert_eq!(
        source_env_dep_use(source, "OUT_DIR"),
        SourceEnvDepUse::RuntimeValue
    );
}

#[test]
fn source_env_dep_use_detector_rejects_dual_pattern() {
    let source = r#"
include!(concat!(env!("OUT_DIR"), "/generated.rs"));
pub const OUT_DIR_AT_COMPILE_TIME: &str = env!("OUT_DIR");
"#;
    assert_eq!(
        source_env_dep_use(source, "OUT_DIR"),
        SourceEnvDepUse::RuntimeValue
    );
}

#[test]
fn source_env_dep_use_detector_ignores_comments_and_strings() {
    let source = r##"
// const X: &str = env!("OUT_DIR");
/* const Y: &str = env!("OUT_DIR"); */
const TEXT: &str = "env!(\"OUT_DIR\")";
const RAW: &str = r#"env!("OUT_DIR")"#;
include!(concat!(env!("OUT_DIR"), "/generated.rs"));
"##;
    assert_eq!(
        source_env_dep_use(source, "OUT_DIR"),
        SourceEnvDepUse::IncludeLocator
    );
}

#[test]
fn env_dep_normalization_decision_trace_labels_are_stable() {
    for (decision, expected) in [
        (EnvDepNormalizationDecision::Unchanged, "unchanged"),
        (
            EnvDepNormalizationDecision::NormalizedPathOnly,
            "normalized path-only",
        ),
        (
            EnvDepNormalizationDecision::KeptAbsoluteNotPathOnly,
            "kept absolute: not a path-only var",
        ),
        (
            EnvDepNormalizationDecision::KeptAbsoluteManifestDir,
            "kept absolute: CARGO_MANIFEST_DIR is never path-only",
        ),
        (
            EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof,
            "kept absolute: no include proof",
        ),
        (
            EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse,
            "kept absolute: value use in source",
        ),
        (
            EnvDepNormalizationDecision::KeptAbsoluteScanError,
            "kept absolute: source scan failed",
        ),
        (
            EnvDepNormalizationDecision::ForcedPathOnly,
            "forced path-only (user-asserted)",
        ),
        (
            EnvDepNormalizationDecision::SharedUnlessEmbedded,
            "normalized unless an output names the path",
        ),
        (
            EnvDepNormalizationDecision::AliasedOutDir,
            "aliased OUT_DIR",
        ),
    ] {
        assert_eq!(decision.as_str(), expected);
    }
}

/// The same unit in two checkouts gets two OUT_DIRs. Pointed at one
/// shared alias, both its OUT_DIR and a `rustc-env` var under it key the
/// same, and never through a sentinel.
#[test]
fn aliased_out_dir_values_key_the_same_in_every_checkout() {
    let alias = Path::new("/cache/out-dirs/v1/d/dmac-0123456789abcdef/out");
    // A rule over the cache dir must not turn the alias into a sentinel.
    let pn = PathNormalizer::empty().with_base_dirs(&["/cache".to_string()]);
    assert_ne!(
        pn.normalize(alias.to_str().unwrap()),
        alias.to_str().unwrap()
    );
    let keyed = |checkout: &str| {
        let real = PathBuf::from(format!(
            "/{checkout}/target/debug/build/dmac-0123456789abcdef/out"
        ));
        let env = vec![
            ("OUT_DIR".into(), real.clone().into_os_string()),
            ("DEBUG_OUTPUT_DIR".into(), real.clone().into_os_string()),
        ];
        let rewrites = crate::out_dir_alias::env_rewrites(&env, &[], &[&real], alias)
            .expect("nothing else mentions OUT_DIR");
        rewrites
            .iter()
            .map(|(var, value)| {
                normalize_env_dep_value_with_hasher(
                    "dmac",
                    var.to_str().unwrap(),
                    &EnvDepValue::new(value.to_str().unwrap()),
                    &EnvDepPaths::new(None, &[]),
                    &FileHasher::new(),
                    &pn,
                    Some(alias),
                )
            })
            .collect::<Vec<_>>()
    };
    let a = keyed("a");
    let b = keyed("b");
    assert_eq!(a, b);
    assert_eq!(a.len(), 2);
    for dep in &a {
        assert_eq!(dep.decision, EnvDepNormalizationDecision::AliasedOutDir);
        assert_eq!(dep.value, alias.to_str().unwrap());
    }
}

#[test]
fn only_values_at_or_under_the_alias_take_the_aliased_decision() {
    let alias = Path::new("/c/d/out");
    let pn = PathNormalizer::empty();
    let decide = |value: &str, aliased: Option<&Path>| {
        normalize_env_dep_value_with_hasher(
            "dmac",
            "V",
            &EnvDepValue::new(value),
            &EnvDepPaths::new(None, &[]),
            &FileHasher::new(),
            &pn,
            aliased,
        )
        .decision
    };
    assert_eq!(
        decide("/c/d/out/gen.rs", Some(alias)),
        EnvDepNormalizationDecision::AliasedOutDir
    );
    assert_ne!(
        decide("/c/d/out2", Some(alias)),
        EnvDepNormalizationDecision::AliasedOutDir
    );
    assert_ne!(
        decide("/c/d/out", None),
        EnvDepNormalizationDecision::AliasedOutDir
    );
    assert!(value_at_or_under("/c/d/out", alias));
    assert!(value_at_or_under("/c/d/out/", alias));
    assert!(!value_at_or_under("/c/d", alias));
    assert!(!value_at_or_under("x/c/d/out", alias));
}

#[test]
fn env_dep_bakes_out_dir_when_an_out_dir_path_stays_literal() {
    use EnvDepNormalizationDecision as D;
    let literal = [
        D::Unchanged,
        D::KeptAbsoluteNotPathOnly,
        D::KeptAbsoluteManifestDir,
        D::KeptAbsoluteNoIncludeProof,
        D::KeptAbsoluteRuntimeUse,
        D::KeptAbsoluteScanError,
        D::SharedUnlessEmbedded,
        D::AliasedOutDir,
    ];
    for decision in literal {
        assert!(decision.keeps_literal_value(), "{decision:?}");
        assert!(env_dep_bakes_out_dir("OUT_DIR", decision, || false));
        assert!(env_dep_bakes_out_dir("GEN", decision, || true));
        assert!(!env_dep_bakes_out_dir("GEN", decision, || false));
    }
    for decision in [D::NormalizedPathOnly, D::ForcedPathOnly] {
        assert!(!decision.keeps_literal_value(), "{decision:?}");
        assert!(!env_dep_bakes_out_dir("OUT_DIR", decision, || true));
    }
}

/// The key says whether it kept an OUT_DIR path, and a later key that
/// did not starts clean.
#[test]
fn key_computation_reports_whether_it_bakes_out_dir() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, "pub fn f() {}").unwrap();
    let args = RustcArgs::parse(&[
        "rustc".to_string(),
        "--crate-name".to_string(),
        "helper".to_string(),
        source.to_str().unwrap().to_string(),
    ])
    .unwrap();
    let bakes = |args: &RustcArgs| {
        let (key, outputs) = compute_cache_key_with_outputs(
            args,
            &FileHasher::new(),
            &PathNormalizer::empty(),
            &KeyEnv::default(),
        );
        key.unwrap();
        outputs.bakes_out_dir
    };
    let key_with = |env_deps: Vec<(String, String)>| {
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone()],
                env_deps: env_deps
                    .into_iter()
                    .map(|(name, value)| (name, Some(value)))
                    .collect(),
            },
            None,
        );
        bakes(&args)
    };

    assert!(key_with(vec![("OUT_DIR".into(), "/nowhere/out".into())]));
    assert!(!key_with(vec![("CARGO_PKG_NAME".into(), "helper".into())]));

    // Any one baking value is enough, however many there are.
    assert!(key_with(vec![
        ("OUT_DIR".into(), "/nowhere/out".into()),
        ("OUT_DIR".into(), "/nowhere/out".into()),
    ]));

    assert!(key_with(vec![("OUT_DIR".into(), "/nowhere/out".into())]));
    let mut no_source = args.clone();
    no_source.source_file = None;
    assert!(!bakes(&no_source), "a key with no closure bakes nothing");
}

/// Another crate's macro includes a file below OUT_DIR. Two checkouts share
/// the key, and the alternate key holds the path each of them read. A compile
/// whose outputs cannot be checked keeps the path in the key itself.
#[test]
fn an_include_from_another_crates_macro_keys_both_with_and_without_the_path() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let key = |checkout: &str, source_text: &str, flags: &[&str]| {
        let workspace = dir.path().join(checkout);
        let out_dir = workspace.join("target/debug/build/helper-0123456789abcdef/out");
        std::fs::create_dir_all(&out_dir).unwrap();
        let source = workspace.join("lib.rs");
        std::fs::write(&source, source_text).unwrap();
        let generated = out_dir.join("code.rs");
        std::fs::write(&generated, "pub const X: u8 = 1;").unwrap();
        let mut argv = vec!["rustc", "--crate-name", "helper", source.to_str().unwrap()];
        argv.extend(flags);
        let argv: Vec<String> = argv.into_iter().map(String::from).collect();
        let args = RustcArgs::parse(&argv).unwrap();
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone(), generated],
                env_deps: vec![(
                    "OUT_DIR".into(),
                    Some(out_dir.to_str().unwrap().to_string()),
                )],
            },
            None,
        );
        let (key, outputs) = compute_cache_key_with_outputs(
            &args,
            &FileHasher::new(),
            &PathNormalizer::from_env(Some(&workspace)),
            &KeyEnv::from_parts([("OUT_DIR", out_dir.as_path())], None),
        );
        (key.unwrap(), outputs, out_dir)
    };
    let hidden = "generated::include_code!(\"code.rs\");";
    let (first, first_outputs, first_out_dir) = key("one", hidden, &[]);
    let (second, second_outputs, _) = key("two", hidden, &[]);
    assert_eq!(first, second, "the checkouts share the key");
    assert_eq!(first_outputs.unproven_paths, [first_out_dir]);
    let literal = first_outputs.literal_paths_key.unwrap();
    assert_ne!(literal, first);
    assert_ne!(Some(literal), second_outputs.literal_paths_key);

    let shown = r#"include!(concat!(env!("OUT_DIR"), "/code.rs"));"#;
    let (_, proven, _) = key("one", shown, &[]);
    assert_eq!(proven.literal_paths_key, None, "the source is proof enough");
    assert!(proven.unproven_paths.is_empty());

    for flags in [["-C", "linker-plugin-lto"], ["-C", "instrument-coverage"]] {
        let (first, outputs, _) = key("one", hidden, &flags);
        let (second, _, _) = key("two", hidden, &flags);
        assert_ne!(first, second, "{flags:?}");
        assert_eq!(outputs.literal_paths_key, None);
        assert!(outputs.unproven_paths.is_empty());
    }
}

/// The unit's OUT_DIR comes from the snapshot: a value under it is baked
/// only when the snapshot names that OUT_DIR.
#[test]
fn key_reads_out_dir_from_the_snapshot() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, "pub fn f() {}").unwrap();
    let args = RustcArgs::parse(&[
        "rustc".to_string(),
        "--crate-name".to_string(),
        "helper".to_string(),
        source.to_str().unwrap().to_string(),
    ])
    .unwrap();
    // Absent directories, so both sides compare as given; absolute on
    // every platform, or OUT_DIR anchors nothing.
    let out_dir = dir.path().join("absent-out");
    let generated = out_dir.join("gen.rs").to_str().unwrap().to_string();
    let bakes = |env: &KeyEnv| {
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone()],
                env_deps: vec![("GEN".into(), Some(generated.clone()))],
            },
            None,
        );
        let (key, outputs) = compute_cache_key_with_outputs(
            &args,
            &FileHasher::new(),
            &PathNormalizer::empty(),
            env,
        );
        key.unwrap();
        outputs.bakes_out_dir
    };
    let out_env = |path: &Path| KeyEnv::from_parts([("OUT_DIR", path)], None);
    assert!(bakes(&out_env(&out_dir)));
    assert!(!bakes(&KeyEnv::default()));
    assert!(!bakes(&out_env(&dir.path().join("elsewhere"))));
}

#[test]
fn env_dep_policy_normalizes_out_dir_include_pattern() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let src = workspace.join("src");
    let out_dir = workspace.join("target/debug/build/pkg/out");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::create_dir_all(&out_dir).unwrap();
    let lib = src.join("lib.rs");
    std::fs::write(
        &lib,
        r#"include!(concat!(env!("OUT_DIR"), "/generated.rs"));"#,
    )
    .unwrap();
    let included = out_dir.join("generated.rs");
    std::fs::write(&included, b"pub fn generated() -> u8 { 1 }").unwrap();

    let source_files = vec![lib, included];
    let path_normalizer = PathNormalizer::from_env(Some(&workspace));
    let out_dir_value = out_dir
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .to_string();
    let env_dep = normalize_env_dep_value(
        "test_crate",
        "OUT_DIR",
        &out_dir_value,
        &source_files,
        &path_normalizer,
    );

    assert_eq!(
        env_dep.decision,
        EnvDepNormalizationDecision::NormalizedPathOnly
    );
    assert_ne!(env_dep.value, out_dir_value);
    assert!(
        env_dep.value.contains("<WORKSPACE>"),
        "OUT_DIR include pattern should normalize to the workspace sentinel: {env_dep:?}"
    );
}

#[test]
fn env_dep_policy_keeps_out_dir_dual_pattern_absolute() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let src = workspace.join("src");
    let out_dir = workspace.join("target/debug/build/pkg/out");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::create_dir_all(&out_dir).unwrap();
    let lib = src.join("lib.rs");
    std::fs::write(
        &lib,
        r#"
include!(concat!(env!("OUT_DIR"), "/generated.rs"));
pub const OUT_DIR_AT_COMPILE_TIME: &str = env!("OUT_DIR");
"#,
    )
    .unwrap();
    let included = out_dir.join("generated.rs");
    std::fs::write(&included, b"pub fn generated() -> u8 { 1 }").unwrap();

    let source_files = vec![lib, included];
    let path_normalizer = PathNormalizer::from_env(Some(&workspace));
    let out_dir_value = out_dir
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .to_string();
    let env_dep = normalize_env_dep_value(
        "test_crate",
        "OUT_DIR",
        &out_dir_value,
        &source_files,
        &path_normalizer,
    );

    assert_eq!(
        env_dep.decision,
        EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse
    );
    assert_eq!(env_dep.value, out_dir_value);
}

/// The OUT_DIR decision for a crate whose root source is `lib_source` and
/// whose dep-info lists a generated include under OUT_DIR, the shape that
/// makes OUT_DIR a normalization candidate at all.
fn out_dir_decision_for(
    lib_source: &str,
    file_hasher: &FileHasher<'_>,
) -> EnvDepNormalizationDecision {
    out_dir_decision_for_files(&[("src/lib.rs", Some(lib_source))], file_hasher)
}

/// Like [`out_dir_decision_for`], with every workspace-relative file in
/// `files` listed in dep-info. A `None` body is listed but never written.
fn out_dir_decision_for_files(
    files: &[(&str, Option<&str>)],
    file_hasher: &FileHasher<'_>,
) -> EnvDepNormalizationDecision {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let out_dir = workspace.join("target/debug/build/pkg/out");
    std::fs::create_dir_all(&out_dir).unwrap();
    let mut source_files = Vec::new();
    for (relative, body) in files {
        let path = workspace.join(relative);
        if let Some(body) = body {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, body).unwrap();
        }
        source_files.push(path);
    }
    let included = out_dir.join("generated.rs");
    std::fs::write(&included, b"pub fn generated() -> u8 { 1 }").unwrap();
    source_files.push(included);
    let out_dir_value = out_dir
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .to_string();
    normalize_env_dep_value_with_hasher(
        "test_crate",
        "OUT_DIR",
        &EnvDepValue::new(&out_dir_value),
        &EnvDepPaths::new(None, &source_files),
        file_hasher,
        &PathNormalizer::from_env(Some(&workspace)),
        None,
    )
    .decision
}

#[test]
fn env_dep_policy_keeps_out_dir_absolute_for_uses_the_scanner_cannot_prove() {
    // Every source below includes a generated file through OUT_DIR, so
    // dep-info alone would allow normalization, and every one also derives
    // something from the absolute OUT_DIR that ends up in the artifact. A
    // normalized key would restore one checkout's artifact in another.
    const INCLUDE: &str = r#"include!(concat!(env!("OUT_DIR"), "/generated.rs"));"#;
    let value_uses: &[(&str, String)] = &[
        (
            "value length",
            format!(r#"{INCLUDE} pub const N: usize = env!("OUT_DIR").len();"#),
        ),
        (
            "value arithmetic",
            format!(r#"{INCLUDE} pub const P: usize = env!("OUT_DIR").len() % 2;"#),
        ),
        (
            "computed name",
            format!(r#"{INCLUDE} pub const S: &str = env!(concat!("OUT", "_DIR"));"#),
        ),
        (
            "computed name, option_env",
            format!(
                r#"{INCLUDE} pub const S: Option<&str> = option_env!(concat!("OUT", "_DIR"));"#
            ),
        ),
        (
            "forwarding macro",
            format!(
                r#"{INCLUDE}
macro_rules! e {{ ($v:literal) => {{ env!($v) }} }}
pub const X: &str = e!("OUT_DIR");"#
            ),
        ),
        (
            "brace delimiter",
            format!(r#"{INCLUDE} pub const S: &str = env!{{"OUT_DIR"}};"#),
        ),
        (
            "bracket delimiter",
            format!(r#"{INCLUDE} pub const S: &str = env!["OUT_DIR"];"#),
        ),
        (
            "escaped name",
            format!(r#"{INCLUDE} pub const S: &str = env!("OUT\x5FDIR");"#),
        ),
        (
            "raw string name",
            format!(r##"{INCLUDE} pub const S: &str = env!(r#"OUT_DIR"#);"##),
        ),
        (
            "comment before the bang",
            format!(r#"{INCLUDE} pub const S: &str = env /* x */ !("OUT_DIR");"#),
        ),
        (
            "non-ASCII whitespace before the bang",
            format!("{INCLUDE} pub const S: &str = env\u{200E}!(\"OUT_DIR\");"),
        ),
        (
            "vertical tab before the bang",
            format!("{INCLUDE} pub const S: &str = env\x0B!(\"OUT_DIR\");"),
        ),
        (
            "lifetime before the use",
            format!(r#"{INCLUDE} pub fn f(_: &'static str) -> usize {{ env!("OUT_DIR").len() }}"#),
        ),
        (
            "nested block comment",
            format!(
                r#"{INCLUDE} /* /* */ include!( */ pub const N: usize = env!("OUT_DIR").len();"#
            ),
        ),
        (
            "raw C string ending in a backslash",
            format!(
                r#"{INCLUDE} pub const C: &core::ffi::CStr = cr"\"; pub const N: usize = env!("OUT_DIR").len(); pub const T: &str = "";"#
            ),
        ),
        (
            "number suffix before a raw-string look-alike",
            format!(r##"{INCLUDE} m!{{ 1r#"x" }} pub const P: &str = env!("OUT_DIR"); // "#"##),
        ),
        (
            "non-ASCII prefix on an include look-alike",
            format!(
                r#"{INCLUDE}
macro_rules! éinclude {{ ($e:expr) => {{ pub const P: &str = $e; }} }}
éinclude!(env!("OUT_DIR"));"#
            ),
        ),
    ];
    // No visible include use: the env dep may come from another crate's
    // macro that bakes the value.
    let unproven: &[(&str, String)] = &[
        (
            "no env! in the crate",
            "pub fn f() -> &'static str { some_dep::out_dir!() }".to_string(),
        ),
        (
            "only a computed name inside include",
            r#"include!(concat!(env!(concat!("OUT", "_DIR")), "/generated.rs"));"#.to_string(),
        ),
    ];
    let hasher = FileHasher::new();
    let wrong: Vec<(&str, EnvDepNormalizationDecision)> = value_uses
        .iter()
        .map(|case| (case, EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse))
        .chain(unproven.iter().map(|case| {
            (
                case,
                EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof,
            )
        }))
        .filter_map(|((label, source), expected)| {
            let decision = out_dir_decision_for(source, &hasher);
            (decision != expected).then_some((*label, decision))
        })
        .collect();
    assert!(wrong.is_empty(), "unexpected OUT_DIR decisions: {wrong:?}");
}

#[test]
fn env_dep_policy_takes_include_proof_only_from_rust_sources() {
    // `#![doc = include_str!("../README.md")]` puts the README in dep-info.
    // A code block in it that shows the include pattern is not code.
    let readme = r#"include!(concat!(env!("OUT_DIR"), "/generated.rs"));"#;
    let lib = r#"#![doc = include_str!("../README.md")] some_dep::out_dir!();"#;
    let hasher = FileHasher::new();
    assert_eq!(
        out_dir_decision_for_files(
            &[("src/lib.rs", Some(lib)), ("README.md", Some(readme))],
            &hasher
        ),
        EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof
    );
    // The same text in a Rust file is proof.
    assert_eq!(
        out_dir_decision_for_files(
            &[("src/lib.rs", Some(lib)), ("src/gen.rs", Some(readme))],
            &hasher
        ),
        EnvDepNormalizationDecision::NormalizedPathOnly
    );
    // A value use in any file still counts.
    assert_eq!(
        out_dir_decision_for_files(
            &[
                ("src/lib.rs", Some(readme)),
                (
                    "README.md",
                    Some(r#"const N: usize = env!("OUT_DIR").len();"#)
                ),
            ],
            &hasher
        ),
        EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse
    );
}

#[test]
fn env_dep_policy_keeps_out_dir_absolute_when_a_source_cannot_be_scanned() {
    let include = r#"include!(concat!(env!("OUT_DIR"), "/generated.rs"));"#;
    assert_eq!(
        out_dir_decision_for_files(
            &[("src/lib.rs", Some(include)), ("src/missing.rs", None)],
            &FileHasher::new()
        ),
        EnvDepNormalizationDecision::KeptAbsoluteScanError
    );
}

#[test]
fn env_dep_policy_normalizes_out_dir_proven_include_locators() {
    let cases: &[(&str, &str)] = &[
        (
            "include concat",
            r#"include!(concat!(env!("OUT_DIR"), "/generated.rs"));"#,
        ),
        (
            "include in a local macro",
            r#"macro_rules! generated { ($f:literal) => { include!(concat!(env!("OUT_DIR"), "/", $f)); } }
generated!("generated.rs");"#,
        ),
        (
            "brace-delimited include",
            r#"include!{ concat!(env!("OUT_DIR"), "/generated.rs") }"#,
        ),
        (
            "lifetime and char literals around the include",
            r#"pub fn f<'a>(x: &'a str) -> char { let _ = x; 'x' }
include!(concat!(env!("OUT_DIR"), "/generated.rs"));
pub fn g(_: &'static str) {}"#,
        ),
    ];
    let hasher = FileHasher::new();
    let kept: Vec<&str> = cases
        .iter()
        .filter(|(_, source)| {
            out_dir_decision_for(source, &hasher) != EnvDepNormalizationDecision::NormalizedPathOnly
        })
        .map(|(label, _)| *label)
        .collect();
    assert!(kept.is_empty(), "OUT_DIR must normalize for: {kept:?}");
}

#[test]
fn env_dep_policy_ignores_env_use_memo_rows_from_the_old_scanner() {
    // Before the scanner learned computed names, it recorded "no runtime
    // use" for this source. That row is keyed by content hash only, so an
    // upgraded wrapper would reuse it for the unchanged file unless the
    // memo is versioned.
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let source = concat!(
        r#"include!(concat!(env!("OUT_DIR"), "/generated.rs"));"#,
        r#" pub const S: &str = env!(concat!("OUT", "_DIR"));"#
    );
    let content_hash = blake3::hash(source.as_bytes()).to_hex().to_string();
    drop(FileHasher::persistent(&db));
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS source_env_runtime_uses (
                content_hash    TEXT NOT NULL,
                env_var         TEXT NOT NULL,
                has_runtime_use INTEGER NOT NULL,
                updated_at      TEXT NOT NULL DEFAULT (datetime('now')),
                PRIMARY KEY (content_hash, env_var)
            );",
    )
    .unwrap();
    conn.execute(
        "INSERT OR REPLACE INTO source_env_runtime_uses
             (content_hash, env_var, has_runtime_use) VALUES (?1, 'OUT_DIR', 0)",
        rusqlite::params![content_hash],
    )
    .unwrap();
    drop(conn);

    let hasher = FileHasher::persistent(&db);
    assert_eq!(
        out_dir_decision_for(source, &hasher),
        EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse
    );
}

#[test]
fn env_dep_policy_normalizes_allowlisted_var_but_not_unlisted() {
    // A non-OUT_DIR var that only locates an `include!`'d file (a source
    // file lives under it) is normalized ONLY when opted into the path-only
    // allowlist; otherwise kept absolute. This is the
    // KACHE_PATH_ONLY_ENV_VARS / `[cache] path_only_env_vars` contract.
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let src = workspace.join("src");
    let gen_dir = workspace.join("objdir/build/rust/mozbuild");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::create_dir_all(&gen_dir).unwrap();
    let lib = src.join("lib.rs");
    std::fs::write(&lib, r#"include!(env!("BUILDCONFIG_RS"));"#).unwrap();
    let included = gen_dir.join("buildconfig.rs");
    std::fs::write(&included, b"pub const X: u8 = 1;").unwrap();
    let source_files = vec![lib, included.clone()];
    let value = included
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .to_string();

    // Not allowlisted -> kept absolute.
    let pn_off = PathNormalizer::from_env(Some(&workspace));
    let off = normalize_env_dep_value(
        "test_crate",
        "BUILDCONFIG_RS",
        &value,
        &source_files,
        &pn_off,
    );
    assert_eq!(
        off.decision,
        EnvDepNormalizationDecision::KeptAbsoluteNotPathOnly
    );
    assert_eq!(off.value, value);

    // Allowlisted -> normalized (the same gate as OUT_DIR still applies).
    let pn_on = PathNormalizer::from_env(Some(&workspace))
        .with_path_only_env_vars(vec!["BUILDCONFIG_RS".to_string()]);
    let on = normalize_env_dep_value(
        "test_crate",
        "BUILDCONFIG_RS",
        &value,
        &source_files,
        &pn_on,
    );
    assert_eq!(on.decision, EnvDepNormalizationDecision::NormalizedPathOnly);
    assert!(
        on.value.contains("<WORKSPACE>"),
        "allowlisted include locator should normalize: {on:?}"
    );
}

#[test]
fn env_dep_policy_normalizes_rustc_env_var_pointing_under_out_dir() {
    // kunobi-ninja/kache#431, the typenum cascade root: a build script sets
    // `cargo:rustc-env=GEN_BUILD_CONSTS=$OUT_DIR/consts.rs` and the crate does
    // `include!(env!("GEN_BUILD_CONSTS"))`. The var is NOT named OUT_DIR and is
    // NOT allowlisted, but its value lives UNDER OUT_DIR and only locates a
    // generated include — so it must normalize like OUT_DIR (else typenum
    // re-keys per checkout and the whole substrate stack misses cross-clone).
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let out_dir = workspace.join("target/release/build/genlib-abc123/out");
    let src = workspace.join("src");
    std::fs::create_dir_all(&out_dir).unwrap();
    std::fs::create_dir_all(&src).unwrap();
    let lib = src.join("lib.rs");
    std::fs::write(&lib, r#"include!(env!("GEN_BUILD_CONSTS"));"#).unwrap();
    let generated = out_dir.join("consts.rs");
    std::fs::write(&generated, b"pub const N: u32 = 42;").unwrap();
    let source_files = vec![lib, generated.clone()];
    let value = generated
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .to_string();
    let path_normalizer = PathNormalizer::from_env(Some(&workspace));

    let under = normalize_env_dep_value_in(
        "test_crate",
        "GEN_BUILD_CONSTS",
        &value,
        &source_files,
        &path_normalizer,
        Some(out_dir.as_os_str()),
    );
    // With OUT_DIR unset there is no anchor, so the same var must stay
    // absolute — proves the gate is the under-OUT_DIR test, not the var name.
    let no_anchor = normalize_env_dep_value(
        "test_crate",
        "GEN_BUILD_CONSTS",
        &value,
        &source_files,
        &path_normalizer,
    );

    assert_eq!(
        under.decision,
        EnvDepNormalizationDecision::NormalizedPathOnly,
        "a rustc-env var pointing under OUT_DIR, used only as an include locator, \
             must normalize: {under:?}"
    );
    let unit = out_dir
        .canonicalize()
        .unwrap()
        .parent()
        .unwrap()
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert_eq!(
        under.value,
        format!("<OUT_DIR:{unit}>/consts.rs"),
        "an OUT_DIR-locator value normalizes relative to OUT_DIR (#330), keeping \
             the per-unit component (file!() observability) but not the location: {under:?}"
    );
    assert_eq!(
        no_anchor.decision,
        EnvDepNormalizationDecision::KeptAbsoluteNotPathOnly,
        "without an OUT_DIR anchor the same non-allowlisted var must stay absolute"
    );
}

#[test]
fn env_dep_policy_keeps_out_dir_runtime_value_absolute() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let out_dir = workspace.join("target/debug/build/pkg/out");
    std::fs::create_dir_all(&out_dir).unwrap();

    let source_files = vec![workspace.join("src/main.rs")];
    let path_normalizer = PathNormalizer::from_env(Some(&workspace));
    let out_dir_value = out_dir
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .to_string();
    let env_dep = normalize_env_dep_value(
        "test_crate",
        "OUT_DIR",
        &out_dir_value,
        &source_files,
        &path_normalizer,
    );

    assert_eq!(
        env_dep.decision,
        EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof
    );
    assert_eq!(env_dep.value, out_dir_value);
}

#[test]
fn env_dep_policy_force_list_overrides_runtime_value_scan() {
    // A crate whose source uses env!("OUT_DIR") as a runtime value is
    // normally kept absolute — but a user-asserted force entry normalizes
    // it anyway (the deployment guarantees the embedding branch is dead).
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let out_dir = dir.path().join("out");
    std::fs::create_dir_all(&out_dir).unwrap();
    let src = dir.path().join("lib.rs");
    std::fs::write(&src, b"pub fn p() -> &'static str { env!(\"OUT_DIR\") }").unwrap();
    let out_dir_value = out_dir.to_string_lossy().to_string();
    let source_files = vec![src];

    let _out_dir = ScopedEnv::set("OUT_DIR", &out_dir_value);

    let pn_plain = PathNormalizer::from_env(Some(dir.path()));
    let kept = normalize_env_dep_value(
        "cef_dll_sys",
        "OUT_DIR",
        &out_dir_value,
        &source_files,
        &pn_plain,
    );

    let pn_forced = PathNormalizer::from_env(Some(dir.path()))
        .with_path_only_env_vars(vec!["cef_dll_sys:OUT_DIR".to_string()]);
    let forced = normalize_env_dep_value(
        "cef_dll_sys",
        "OUT_DIR",
        &out_dir_value,
        &source_files,
        &pn_forced,
    );

    assert_eq!(
        kept.decision,
        EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof
    );
    assert_eq!(
        forced.decision,
        EnvDepNormalizationDecision::ForcedPathOnly,
        "a force-listed var must normalize despite the runtime-value scan: {forced:?}"
    );
    assert!(
        forced.value.starts_with("<OUT_DIR:") || forced.value.starts_with("<WORKSPACE>"),
        "forced OUT_DIR normalizes to a location-free sentinel form              (either the #330 OUT_DIR sentinel or a generic prefix rule): {forced:?}"
    );
    assert!(
        !forced.value.contains(dir.path().to_string_lossy().as_ref()),
        "no absolute build location may survive in a forced value: {forced:?}"
    );
}

#[test]
fn env_dep_policy_force_list_crate_scope_matches_only_that_crate() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let out_dir = dir.path().join("out");
    std::fs::create_dir_all(&out_dir).unwrap();
    let src = dir.path().join("lib.rs");
    std::fs::write(&src, b"pub fn p() -> &'static str { env!(\"OUT_DIR\") }").unwrap();
    let out_dir_value = out_dir.to_string_lossy().to_string();
    let source_files = vec![src];

    let _out_dir = ScopedEnv::set("OUT_DIR", &out_dir_value);

    let pn = PathNormalizer::from_env(Some(dir.path()))
        .with_path_only_env_vars(vec!["cef_dll_sys:OUT_DIR".to_string()]);
    let scoped_match =
        normalize_env_dep_value("cef_dll_sys", "OUT_DIR", &out_dir_value, &source_files, &pn);
    let scoped_other =
        normalize_env_dep_value("other_crate", "OUT_DIR", &out_dir_value, &source_files, &pn);

    assert_eq!(
        scoped_match.decision,
        EnvDepNormalizationDecision::ForcedPathOnly
    );
    assert_eq!(
        scoped_other.decision,
        EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof,
        "a crate-scoped force entry must not leak to other crates: {scoped_other:?}"
    );
}

#[test]
fn env_dep_policy_refuses_manifest_dir_in_every_allowlist_form() {
    // A crate's own sources live under CARGO_MANIFEST_DIR, so the include
    // proof is trivially satisfied and only the refusal keeps #167 shut.
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let manifest_dir = workspace.join("helper");
    let src = manifest_dir.join("src");
    std::fs::create_dir_all(&src).unwrap();
    let lib = src.join("lib.rs");
    std::fs::write(
        &lib,
        br#"include!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/gen.rs"));"#,
    )
    .unwrap();

    let source_files = vec![lib];
    let manifest_dir_value = manifest_dir
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .to_string();
    for (entry, var) in [
        ("test_crate:CARGO_MANIFEST_DIR", "CARGO_MANIFEST_DIR"),
        ("CARGO_MANIFEST_DIR", "CARGO_MANIFEST_DIR"),
        // Windows resolves env names case-insensitively, so dep-info can
        // carry any spelling of the same variable.
        ("cargo_manifest_dir", "cargo_manifest_dir"),
    ] {
        let path_normalizer = PathNormalizer::from_env(Some(&workspace))
            .with_path_only_env_vars(vec![entry.to_string()]);
        let env_dep = normalize_env_dep_value(
            "test_crate",
            var,
            &manifest_dir_value,
            &source_files,
            &path_normalizer,
        );

        assert_eq!(
            env_dep.decision,
            EnvDepNormalizationDecision::KeptAbsoluteManifestDir,
            "CARGO_MANIFEST_DIR must stay absolute, listed as `{entry}`"
        );
        assert_eq!(env_dep.value, manifest_dir_value);
    }
}

#[test]
fn env_dep_policy_keeps_user_path_env_absolute_when_normalized() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    let config_dir = workspace.join("config");
    std::fs::create_dir_all(&config_dir).unwrap();

    let source_files = vec![workspace.join("src/lib.rs")];
    let path_normalizer = PathNormalizer::from_env(Some(&workspace));
    let config_dir_value = config_dir
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .to_string();
    let env_dep = normalize_env_dep_value(
        "test_crate",
        "CUSTOM_CONFIG_DIR",
        &config_dir_value,
        &source_files,
        &path_normalizer,
    );

    assert_eq!(
        env_dep.decision,
        EnvDepNormalizationDecision::KeptAbsoluteNotPathOnly
    );
    assert_eq!(env_dep.value, config_dir_value);
}

// `test_normalize_flags` removed: normalize_flags itself is gone,
// replaced by PathNormalizer (covered by tests in path_normalizer
// module). The cache_key consumer-side normalization is exercised
// via the e2e relocate phase + the `path_is_only_used_for_includes` tests.

#[test]
fn test_cache_key_changes_with_features() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let args1: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--cfg".to_string(),
        "feature=\"std\"".to_string(),
    ];

    let mut args2 = args1.clone();
    args2.push("--cfg".to_string());
    args2.push("feature=\"derive\"".to_string());

    let parsed1 = RustcArgs::parse(&args1).unwrap();
    let parsed2 = RustcArgs::parse(&args2).unwrap();

    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let key1 = compute_cache_key(&parsed1, &fh, &pn, &KeyEnv::default()).unwrap();
    let key2 = compute_cache_key(&parsed2, &fh, &pn, &KeyEnv::default()).unwrap();

    assert_ne!(key1, key2);
}

#[test]
fn test_cache_key_changes_with_instrument_coverage() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let args_normal: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
    ];

    let mut args_coverage = args_normal.clone();
    args_coverage.push("-Cinstrument-coverage".to_string());

    let parsed_normal = RustcArgs::parse(&args_normal).unwrap();
    let parsed_coverage = RustcArgs::parse(&args_coverage).unwrap();

    assert!(!parsed_normal.has_coverage_instrumentation());
    assert!(parsed_coverage.has_coverage_instrumentation());

    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let key_normal = compute_cache_key(&parsed_normal, &fh, &pn, &KeyEnv::default()).unwrap();
    let key_coverage = compute_cache_key(&parsed_coverage, &fh, &pn, &KeyEnv::default()).unwrap();

    assert_ne!(
        key_normal, key_coverage,
        "coverage-instrumented builds must have different cache keys"
    );
}

#[test]
fn test_cache_key_changes_with_instrument_coverage_two_arg() {
    let _lock = key_test_lock();
    // Same test but with -C instrument-coverage (two-arg form)
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let args_normal: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
    ];

    let mut args_coverage = args_normal.clone();
    args_coverage.extend(["-C".to_string(), "instrument-coverage".to_string()]);

    let parsed_normal = RustcArgs::parse(&args_normal).unwrap();
    let parsed_coverage = RustcArgs::parse(&args_coverage).unwrap();

    assert!(parsed_coverage.has_coverage_instrumentation());

    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let key_normal = compute_cache_key(&parsed_normal, &fh, &pn, &KeyEnv::default()).unwrap();
    let key_coverage = compute_cache_key(&parsed_coverage, &fh, &pn, &KeyEnv::default()).unwrap();

    assert_ne!(
        key_normal, key_coverage,
        "two-arg form -C instrument-coverage must also produce different cache keys"
    );
}

#[test]
fn test_cache_key_changes_with_tarpaulin_cfg() {
    let _lock = key_test_lock();
    // Tarpaulin also passes --cfg=tarpaulin; verify it affects the key
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let args_normal: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
    ];

    let mut args_tarpaulin = args_normal.clone();
    args_tarpaulin.extend(["--cfg".to_string(), "tarpaulin".to_string()]);

    let parsed_normal = RustcArgs::parse(&args_normal).unwrap();
    let parsed_tarpaulin = RustcArgs::parse(&args_tarpaulin).unwrap();

    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let key_normal = compute_cache_key(&parsed_normal, &fh, &pn, &KeyEnv::default()).unwrap();
    let key_tarpaulin = compute_cache_key(&parsed_tarpaulin, &fh, &pn, &KeyEnv::default()).unwrap();

    assert_ne!(
        key_normal, key_tarpaulin,
        "--cfg=tarpaulin must produce a different cache key"
    );
}

#[test]
fn test_coverage_keys_consistent_across_remap_forms() {
    let _lock = key_test_lock();
    // Both joined and two-arg forms of instrument-coverage should produce
    // the same cache key (both map to codegen opt "instrument-coverage")
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let args_joined: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        "-Cinstrument-coverage".to_string(),
    ];

    let mut args_two = args_joined[..6].to_vec();
    args_two.extend(["-C".to_string(), "instrument-coverage".to_string()]);

    let parsed_joined = RustcArgs::parse(&args_joined).unwrap();
    let parsed_two = RustcArgs::parse(&args_two).unwrap();

    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let key_joined = compute_cache_key(&parsed_joined, &fh, &pn, &KeyEnv::default()).unwrap();
    let key_two = compute_cache_key(&parsed_two, &fh, &pn, &KeyEnv::default()).unwrap();

    assert_eq!(
        key_joined, key_two,
        "joined and two-arg forms of instrument-coverage should produce identical keys"
    );
}

#[test]
fn rust_keys_reject_the_legacy_explicit_emit_recipe() {
    let _lock = key_test_lock();
    let invocation = InvocationEnv::capture();
    let args = RustcArgs::parse_for(
        &[
            "rustc".to_string(),
            "--crate-name=emit_compatibility".to_string(),
            "--crate-type=rlib".to_string(),
            "--emit=metadata".to_string(),
        ],
        &invocation,
    )
    .unwrap();
    let (key, outputs) = compute_cache_key_with_outputs(
        &args,
        &FileHasher::new_for(&invocation),
        &PathNormalizer::empty(),
        &KeyEnv::default(),
    );
    key.unwrap();

    // Reconstruct the compiler prefix with the same invocation snapshot as
    // production, including the emit and Apple migration markers.
    let version = get_rustc_version_for(&args.rustc, &invocation).unwrap();
    let identity = format!(
        "rustc_version:{}\ntarget:{}\n",
        version,
        host_target_triple(),
    );
    let mut expected = blake3::Hasher::new();
    expected.update(format!("key_version:{CACHE_KEY_VERSION}\nemit_placement.v1:").as_bytes());
    expected.update(&14_u64.to_le_bytes());
    expected.update(b"compiler-owned");
    expected.update(identity.as_bytes());
    if rustc_host_triple(&version).is_none_or(|target| target.split('-').nth(1) == Some("apple")) {
        expected.update(b"apple_deployment_targets.v1\n");
    }
    let fields = outputs.fields.unwrap();
    let compiler = &fields["compiler"];
    assert_eq!(compiler, &expected.finalize().to_hex()[..16]);

    // Deleting only the emit marker must restore the unsafe legacy prefix.
    let legacy = format!("key_version:{CACHE_KEY_VERSION}\n{identity}");
    let legacy_compiler = blake3::hash(legacy.as_bytes()).to_hex();
    assert_ne!(
        compiler,
        &legacy_compiler[..16],
        "normal outputs must not reuse entries from explicit emit destinations",
    );
}

#[test]
fn test_cache_key_version_affects_key() {
    let _lock = key_test_lock();
    // Verify that the key version is hashed by checking that the hasher
    // receives the version string. We do this indirectly: compute a key
    // and then verify the same inputs produce the same key (determinism).

    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let args_vec: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
    ];

    // Compute twice — must be deterministic (version baked in)
    let parsed1 = RustcArgs::parse(&args_vec).unwrap();
    let parsed2 = RustcArgs::parse(&args_vec).unwrap();
    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    let key1 = compute_cache_key(&parsed1, &fh, &pn, &KeyEnv::default()).unwrap();
    let key2 = compute_cache_key(&parsed2, &fh, &pn, &KeyEnv::default()).unwrap();
    assert_eq!(
        key1, key2,
        "key must be deterministic with version baked in"
    );

    // Prove that different version values produce different hashes by
    // simulating what compute_cache_key does with version=N vs version=N+1.
    // We can't change the const, but we can replicate the hashing logic
    // to prove the version input is material.
    let payload = b"rustc_version:1.80.0\n";
    for (v_a, v_b) in [(1u32, 2u32), (0, 1), (1, 100)] {
        let hash = |version: u32| {
            let mut h = blake3::Hasher::new();
            h.update(b"key_version:");
            h.update(version.to_string().as_bytes());
            h.update(b"\n");
            h.update(payload);
            h.finalize().to_hex().to_string()
        };
        assert_ne!(
            hash(v_a),
            hash(v_b),
            "version {} vs {} must produce different hashes",
            v_a,
            v_b
        );
    }
}

// --- parse_dep_info tests (pure parser, no I/O) ---

#[test]
fn test_parse_dep_info_basic() {
    let input = "target.d: src/lib.rs src/server.rs src/utils.rs\n";
    let files = parse_dep_info(input);
    assert_eq!(files.len(), 3);
    assert_eq!(files[0], std::path::PathBuf::from("src/lib.rs"));
    assert_eq!(files[1], std::path::PathBuf::from("src/server.rs"));
    assert_eq!(files[2], std::path::PathBuf::from("src/utils.rs"));
}

#[test]
fn test_parse_dep_info_escaped_spaces() {
    let input = "target.d: src/my\\ file.rs src/lib.rs\n";
    let files = parse_dep_info(input);
    assert_eq!(files.len(), 2);
    assert!(
        files
            .iter()
            .any(|p| p == &std::path::PathBuf::from("src/my file.rs"))
    );
    assert!(
        files
            .iter()
            .any(|p| p == &std::path::PathBuf::from("src/lib.rs"))
    );
}

#[test]
fn test_parse_dep_info_empty() {
    assert!(parse_dep_info("").is_empty());
    assert!(parse_dep_info("target.d:").is_empty());
    assert!(parse_dep_info("no colon here").is_empty());
}

#[test]
fn test_parse_dep_info_single_file() {
    let input = "deps.d: src/main.rs\n";
    let files = parse_dep_info(input);
    assert_eq!(files.len(), 1);
    assert_eq!(files[0], std::path::PathBuf::from("src/main.rs"));
}

#[test]
fn test_parse_dep_info_absolute_paths() {
    let input = "deps.d: /home/user/project/src/lib.rs /home/user/project/src/mod.rs\n";
    let files = parse_dep_info(input);
    assert_eq!(files.len(), 2);
    assert_eq!(
        files[0],
        std::path::PathBuf::from("/home/user/project/src/lib.rs")
    );
    assert_eq!(
        files[1],
        std::path::PathBuf::from("/home/user/project/src/mod.rs")
    );
}

// --- parse_env_dep_info tests (pure parser, no I/O) ---

#[test]
fn test_parse_env_deps_basic() {
    let input =
        "deps.d: src/lib.rs\n# env-dep:CARGO_PKG_VERSION=1.0.0\n# env-dep:OUT_DIR=/tmp/out\n";
    let env_deps = parse_env_dep_info(input);
    assert_eq!(env_deps.len(), 2);
    assert!(
        env_deps
            .iter()
            .any(|(k, v)| k == "CARGO_PKG_VERSION" && v.as_deref() == Some("1.0.0"))
    );
    assert!(env_deps.iter().any(|(k, _)| k == "OUT_DIR"));
}

#[test]
fn test_parse_env_deps_returns_raw_values() {
    // Parser stores values verbatim; the normalization decision
    // belongs to `compute_cache_key` (which knows whether OUT_DIR
    // can be safely sentinelized — see `path_is_only_used_for_includes`).
    // Pre-normalizing here would erase the absolute-path
    // information the discriminator needs to read.
    let input = "deps.d: src/lib.rs\n# env-dep:OUT_DIR=/some/abs/path/target/debug/build/foo\n";
    let env_deps = parse_env_dep_info(input);
    assert_eq!(env_deps.len(), 1);
    assert_eq!(env_deps[0].0, "OUT_DIR");
    assert_eq!(
        env_deps[0].1.as_deref(),
        Some("/some/abs/path/target/debug/build/foo")
    );
}

#[test]
fn parse_env_dep_info_distinguishes_absent_and_empty_variables() {
    assert_ne!(
        parse_env_dep_info("# env-dep:MODE\n"),
        parse_env_dep_info("# env-dep:MODE=\n"),
        "option_env! distinguishes an absent variable from a present empty value"
    );
}

#[test]
fn test_parse_env_deps_empty() {
    let input = "deps.d: src/lib.rs\n";
    let env_deps = parse_env_dep_info(input);
    assert!(env_deps.is_empty());
}

#[test]
fn test_parse_env_deps_no_value() {
    let input = "deps.d: src/lib.rs\n# env-dep:UNSET_VAR\n";
    let env_deps = parse_env_dep_info(input);
    assert_eq!(env_deps.len(), 1);
    assert_eq!(env_deps[0].0, "UNSET_VAR");
}

// --- FileHasher tests ---

#[test]
fn test_file_hasher_deterministic() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("test.rs");
    std::fs::write(&file, b"fn main() {}").unwrap();

    let hasher = FileHasher::new();
    let hash1 = hasher.hash(&file).unwrap();
    let hash2 = hasher.hash(&file).unwrap();
    assert_eq!(hash1, hash2, "FileHasher must be deterministic");
}

#[test]
fn env_dep_use_memo_reuses_every_scan_answer() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let source = dir.path().join("lib.rs");
    std::fs::write(
        &source,
        br#"include!(env!("GEN")); pub const OUT: &str = env!("OUT_DIR"); pub const N: usize = 1;"#,
    )
    .unwrap();

    let hasher = FileHasher::persistent(&db);
    let content_hash = hasher.hash(&source).unwrap();
    let answers = [
        ("OUT_DIR", SourceEnvDepUse::RuntimeValue),
        ("GEN", SourceEnvDepUse::IncludeLocator),
        ("OTHER_DIR", SourceEnvDepUse::Unused),
    ];
    for (var, expected) in answers {
        assert_eq!(hasher.env_dep_use(&source, var).unwrap(), expected, "{var}");
    }
    drop(hasher);

    // A fresh wrapper can answer every decision from SQLite using the
    // content hash it already obtained while building the cache key. The
    // source is gone, so any attempted reread would fail this test.
    std::fs::remove_file(&source).unwrap();
    let fresh = FileHasher::persistent(&db);
    for (var, expected) in answers {
        assert_eq!(
            fresh
                .env_dep_use_for_hash(&source, var, &content_hash)
                .unwrap(),
            expected,
            "{var}"
        );
    }
}

#[test]
fn env_dep_use_memo_rescans_rows_from_other_scanner_versions() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let source = dir.path().join("lib.rs");
    std::fs::write(
        &source,
        br#"pub const S: &str = env!(concat!("OUT", "_DIR"));"#,
    )
    .unwrap();
    let content_hash = hash_file(&source).unwrap();

    let cache = FileHashCache::open(&db).unwrap();
    let unused = SourceEnvDepUse::Unused.memo_code();
    cache
        .put_source_env_dep_use(
            &content_hash,
            "OUT_DIR",
            SOURCE_ENV_DEP_SCANNER_VERSION - 1,
            unused,
        )
        .unwrap();
    cache
        .put_source_env_dep_use(&content_hash, "OUTPUT", SOURCE_ENV_DEP_SCANNER_VERSION, 7)
        .unwrap();
    drop(cache);

    let hasher = FileHasher::persistent(&db);
    assert_eq!(
        hasher
            .env_dep_use_for_hash(&source, "OUT_DIR", &content_hash)
            .unwrap(),
        SourceEnvDepUse::RuntimeValue,
        "an older scanner's answer must not be reused"
    );
    assert_eq!(
        hasher
            .env_dep_use_for_hash(&source, "OUTPUT", &content_hash)
            .unwrap(),
        SourceEnvDepUse::RuntimeValue,
        "an unknown stored code must be rescanned"
    );
    drop(hasher);

    let cache = FileHashCache::open(&db).unwrap();
    for var in ["OUT_DIR", "OUTPUT"] {
        assert_eq!(
            cache
                .get_source_env_dep_use(&content_hash, var, SOURCE_ENV_DEP_SCANNER_VERSION)
                .unwrap(),
            Some(SourceEnvDepUse::RuntimeValue.memo_code()),
            "the rescan replaces the stale row for {var}"
        );
    }
}

#[test]
fn env_dep_use_memo_codes_round_trip() {
    for answer in [
        SourceEnvDepUse::Unused,
        SourceEnvDepUse::IncludeLocator,
        SourceEnvDepUse::RuntimeValue,
        SourceEnvDepUse::ConcatPrefix {
            include_locator: false,
        },
        SourceEnvDepUse::ConcatPrefix {
            include_locator: true,
        },
        SourceEnvDepUse::ConcatBinding {
            include_locator: false,
        },
        SourceEnvDepUse::ConcatBinding {
            include_locator: true,
        },
    ] {
        assert_eq!(
            SourceEnvDepUse::from_memo_code(answer.memo_code()),
            Some(answer)
        );
    }
    assert_eq!(
        [
            SourceEnvDepUse::Unused.memo_code(),
            SourceEnvDepUse::IncludeLocator.memo_code(),
            SourceEnvDepUse::RuntimeValue.memo_code(),
            SourceEnvDepUse::ConcatPrefix {
                include_locator: false
            }
            .memo_code(),
            SourceEnvDepUse::ConcatPrefix {
                include_locator: true
            }
            .memo_code(),
            SourceEnvDepUse::ConcatBinding {
                include_locator: false
            }
            .memo_code(),
            SourceEnvDepUse::ConcatBinding {
                include_locator: true
            }
            .memo_code(),
        ],
        [0, 1, 2, 3, 4, 5, 6]
    );
    assert_eq!(SourceEnvDepUse::from_memo_code(7), None);
    assert_eq!(SourceEnvDepUse::from_memo_code(-1), None);
}

#[test]
fn runtime_env_use_scan_rejects_content_changed_after_hashing() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, br#"include!(concat!(env!("OUT_DIR"), "/x.rs"));"#).unwrap();

    let hasher = FileHasher::new();
    hasher.hash(&source).unwrap();
    std::fs::write(&source, br#"pub const OUT: &str = env!("OUT_DIR");"#).unwrap();

    let error = hasher.env_dep_use(&source, "OUT_DIR").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("changed between content hashing"),
        "unexpected error: {error:#}"
    );
}

#[test]
fn env_use_scan_retains_non_utf8_runtime_value_veto() {
    let dir = tempfile::tempdir().unwrap();
    let blob = dir.path().join("blob.bin");
    std::fs::write(&blob, b"\xff pub const OUT: &str = env!(\"OUT_DIR\");").unwrap();
    // A byte-order mark is valid UTF-8, so rustc compiles this file.
    let bom = dir.path().join("bom.rs");
    std::fs::write(
        &bom,
        b"\xef\xbb\xbf pub const OUT: &str = env!(\"OUT_DIR\");",
    )
    .unwrap();

    let hasher = FileHasher::new();
    assert_eq!(
        hasher.env_dep_use(&blob, "OUT_DIR").unwrap(),
        SourceEnvDepUse::RuntimeValue
    );
    assert_eq!(
        hasher.env_dep_use(&bom, "OUT_DIR").unwrap(),
        SourceEnvDepUse::RuntimeValue
    );
}

#[test]
fn non_utf8_env_scan_replaces_version_five_memos() {
    let dir = tempfile::tempdir().unwrap();
    let blob = dir.path().join("template.rs");
    std::fs::write(&blob, b"\xff include!(env!(\"OUT_DIR\"));").unwrap();
    let hash = hash_file(&blob).unwrap();
    let db = dir.path().join("idx.sqlite");
    let cache = FileHashCache::open(&db).unwrap();
    cache
        .put_source_env_dep_use(
            &hash,
            "OUT_DIR",
            5,
            SourceEnvDepUse::IncludeLocator.memo_code(),
        )
        .unwrap();
    drop(cache);

    let hasher = FileHasher::persistent(&db);
    assert_eq!(
        hasher.env_dep_use(&blob, "OUT_DIR").unwrap(),
        SourceEnvDepUse::Unused,
        "the lossy scanner's version-five answer must be rescanned"
    );
    drop(hasher);

    let cache = FileHashCache::open(&db).unwrap();
    assert_eq!(
        cache.get_source_env_dep_use(&hash, "OUT_DIR", 7).unwrap(),
        Some(SourceEnvDepUse::Unused.memo_code())
    );
    drop(cache);

    // A new wrapper can reuse the updated answer without reading the blob.
    std::fs::remove_file(&blob).unwrap();
    assert_eq!(
        FileHasher::persistent(&db)
            .env_dep_use_for_hash(&blob, "OUT_DIR", &hash)
            .unwrap(),
        SourceEnvDepUse::Unused
    );
}

#[test]
fn non_utf8_runtime_use_rescans_version_six_unused_memos() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("template.bin");
    std::fs::write(&source, b"//\xff\npub const OUT: &str = env!(\"OUT_DIR\");").unwrap();
    let hash = hash_file(&source).unwrap();
    let db = dir.path().join("idx.sqlite");
    let cache = FileHashCache::open(&db).unwrap();
    cache
        .put_source_env_dep_use(&hash, "OUT_DIR", 6, SourceEnvDepUse::Unused.memo_code())
        .unwrap();
    drop(cache);
    let hasher = FileHasher::persistent(&db);
    assert_eq!(
        hasher.env_dep_use(&source, "OUT_DIR").unwrap(),
        SourceEnvDepUse::RuntimeValue,
        "the binary-skip scanner's version-six answer must be rescanned"
    );
    drop(hasher);
    let cache = FileHashCache::open(&db).unwrap();
    assert_eq!(
        cache.get_source_env_dep_use(&hash, "OUT_DIR", 7).unwrap(),
        Some(SourceEnvDepUse::RuntimeValue.memo_code())
    );
}

#[test]
fn non_utf8_files_cannot_supply_proof_but_retain_runtime_vetoes() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"include_bytes!(env!(\"OUT_DIR\"));").unwrap();
    let false_proof = dir.path().join("template.rs");
    std::fs::write(&false_proof, b"\xff include!(env!(\"OUT_DIR\"));").unwrap();
    let binary_value = dir.path().join("binary.bin");
    std::fs::write(
        &binary_value,
        b"\xff pub const OUT: &str = env!(\"OUT_DIR\");",
    )
    .unwrap();
    let text_value = dir.path().join("text.bin");
    std::fs::write(&text_value, b"pub const OUT: &str = env!(\"OUT_DIR\");").unwrap();
    let unused = dir.path().join("unused.bin");
    std::fs::write(&unused, b"\xff\x00payload").unwrap();
    let hasher = FileHasher::new();

    assert_eq!(
        env_dep_source_decision("OUT_DIR", &[false_proof], &hasher),
        EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof
    );
    assert_eq!(
        env_dep_source_decision("OUT_DIR", &[source.clone(), unused], &hasher),
        EnvDepNormalizationDecision::NormalizedPathOnly
    );
    assert_eq!(
        env_dep_source_decision("OUT_DIR", &[source.clone(), binary_value], &hasher),
        EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse
    );
    assert_eq!(
        env_dep_source_decision("OUT_DIR", &[source, text_value], &hasher),
        EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse
    );
}

#[test]
fn non_utf8_env_names_and_prefixes_are_unknown_runtime_uses() {
    let dir = tempfile::tempdir().unwrap();
    let blob = dir.path().join("template.bin");
    for source in [
        b"//\xff\nenv!(\"OUT_\xffDIR\");".as_slice(),
        b"//\xff\noption_env!(\"OUT_\xc2\x85\xffDIR\");",
        b"//\xff\nenv!(concat!(\"OTHER_\xff\", \"VALUE\"));",
    ] {
        std::fs::write(&blob, source).unwrap();
        assert_eq!(
            FileHasher::new().env_dep_use(&blob, "OUT_DIR").unwrap(),
            SourceEnvDepUse::RuntimeValue,
            "an invalid literal cannot exclude the requested variable"
        );
    }
}

#[test]
fn byte_env_scan_matches_lossy_char_boundaries() {
    let characters: &[&[u8]] = &[
        b"a",
        "é".as_bytes(),
        "中".as_bytes(),
        "🦀".as_bytes(),
        b"\xff",
        b"\xe2\x82",
        b"\xf0\x9f\xa6",
    ];
    for character in characters {
        for (tail, expected) in [
            (
                b"'; const S: &str = \"env!(\\\"OUT_DIR\\\")\";".as_slice(),
                SourceEnvDepUse::Unused,
            ),
            (
                b"'\xff; const S: &str = \"env!(\\\"OUT_DIR\\\")\";",
                SourceEnvDepUse::Unused,
            ),
            (b"'; env!(\"OUT_DIR\");", SourceEnvDepUse::RuntimeValue),
            // An incomplete UTF-8 suffix must not widen the preceding char.
            (
                b"'\xe2'\"'; env!(\"OUT_DIR\");",
                SourceEnvDepUse::RuntimeValue,
            ),
            (
                b"'\xe2\x82'\"'; env!(\"OUT_DIR\");",
                SourceEnvDepUse::RuntimeValue,
            ),
        ] {
            let source = [b"'".as_slice(), *character, tail].concat();
            assert_eq!(
                source_env_dep_use_bytes(&source, "OUT_DIR"),
                expected,
                "{source:?}"
            );
        }
    }
}

#[test]
fn non_utf8_concat_binding_veto_survives_without_include_proof() {
    let dir = tempfile::tempdir().unwrap();
    let binding = dir.path().join("binding.rs");
    let include = dir.path().join("lib.rs");
    std::fs::write(
        &include,
        b"include_bytes!(env!(\"OUT_DIR\")); env!(concat!(\"OTHER_\", \"VALUE\"));",
    )
    .unwrap();
    for declaration in [
        "use custom::*;",
        "use custom::concat;",
        "#[macro_use] extern crate custom;",
    ] {
        std::fs::write(
            &binding,
            [
                b"//\xff\n".as_slice(),
                declaration.as_bytes(),
                b" include_bytes!(env!(\"OUT_DIR\"));",
            ]
            .concat(),
        )
        .unwrap();
        let hasher = FileHasher::new();
        assert_eq!(
            hasher.env_dep_use(&binding, "OUT_DIR").unwrap(),
            SourceEnvDepUse::ConcatBinding {
                include_locator: false
            }
        );
        assert_eq!(
            env_dep_source_decision("OUT_DIR", &[binding.clone(), include.clone()], &hasher),
            EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse
        );
    }
}

#[test]
fn non_utf8_concat_prefix_does_not_supply_include_proof() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("template.rs");
    std::fs::write(
        &source,
        b"//\xff\ninclude_bytes!(env!(\"OUT_DIR\")); env!(concat!(\"OTHER_\", \"VALUE\"));",
    )
    .unwrap();
    let hasher = FileHasher::new();
    assert_eq!(
        hasher.env_dep_use(&source, "OUT_DIR").unwrap(),
        SourceEnvDepUse::ConcatPrefix {
            include_locator: false
        }
    );
    assert_eq!(
        env_dep_source_decision("OUT_DIR", &[source], &hasher),
        EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof
    );
}

#[test]
fn non_utf8_env_scan_checks_content_before_classification() {
    let dir = tempfile::tempdir().unwrap();
    let blob = dir.path().join("blob.bin");
    std::fs::write(&blob, b"\xff").unwrap();
    let old_hash = blake3::hash(b"previous contents").to_hex().to_string();
    let error = FileHasher::new()
        .scan_env_dep_use(&blob, "OUT_DIR", &old_hash)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("changed between content hashing"),
        "unexpected error: {error:#}"
    );
}

#[test]
fn cc_preprocess_memo_support_requires_persistent_cache() {
    assert!(!FileHasher::new().supports_cc_preprocess_memo());

    let dir = tempfile::tempdir().unwrap();
    let persistent = FileHasher::persistent(&dir.path().join("idx.sqlite"));
    assert!(persistent.supports_cc_preprocess_memo());
}

/// The mapped hash is memoised by raw content and map set: a second unit
/// that reads the same bytes, at any path, takes the memo instead of
/// reading and rewriting the file; another map set or an empty key does
/// not; a memo error or a missing store still computes.
#[test]
fn mapped_hashes_are_memoised_by_content_and_map_set() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let header = dir.path().join("header.h");
    let copy = dir.path().join("copy.h");
    let other = dir.path().join("other.h");
    // Above MIN_PERSISTED_HASH_BYTES so the raw hash itself is memoised.
    let body = "#define VALUE 1\n".repeat(64);
    std::fs::write(&header, &body).unwrap();
    std::fs::write(&copy, &body).unwrap();
    std::fs::write(&other, format!("{body}#define OTHER 2\n")).unwrap();
    let reads = std::cell::Cell::new(0usize);
    let counting = |path: &Path| -> Option<CcContentHashes> {
        reads.set(reads.get() + 1);
        let bytes = std::fs::read(path).ok()?;
        Some(content_hashes(
            &bytes,
            &[b"mapped:".as_slice(), &bytes].concat(),
        ))
    };
    let name = |path: &Path| (path.to_string_lossy().into_owned(), path.to_path_buf());

    let hasher = FileHasher::persistent(&db);
    let first = hasher
        .cc_preprocess_fingerprints(&[name(&header)], "maps-a", &counting)
        .unwrap();
    assert_eq!(reads.get(), 1);
    let second = hasher
        .cc_preprocess_fingerprints(&[name(&copy), name(&other)], "maps-a", &counting)
        .unwrap();
    assert_eq!(
        reads.get(),
        2,
        "the copy took the memo, the other file did not"
    );
    let by_name: std::collections::HashMap<_, _> =
        second.iter().map(|i| (i.name.as_str(), i)).collect();
    assert_eq!(by_name[name(&copy).0.as_str()].mapped, first[0].mapped);
    assert_ne!(by_name[name(&other).0.as_str()].mapped, first[0].mapped);

    // A fresh process (new hasher on the same index) still has the memo.
    let later = FileHasher::persistent(&db);
    later
        .cc_preprocess_fingerprints(&[name(&header)], "maps-a", &counting)
        .unwrap();
    assert_eq!(reads.get(), 2, "the memo survives the process");
    // Another map set rewrites bytes differently and computes again.
    later
        .cc_preprocess_fingerprints(&[name(&header)], "maps-b", &counting)
        .unwrap();
    assert_eq!(reads.get(), 3);
    // An empty key never memoises.
    later
        .cc_preprocess_fingerprints(&[name(&header)], "", &counting)
        .unwrap();
    later
        .cc_preprocess_fingerprints(&[name(&header)], "", &counting)
        .unwrap();
    assert_eq!(reads.get(), 5);
    // Without a store, every unit computes.
    let bare = FileHasher::new();
    bare.cc_preprocess_fingerprints(&[name(&header)], "maps-a", &counting)
        .unwrap();
    assert_eq!(reads.get(), 6);
}

#[test]
fn header_scans_share_content_and_warm_memos_do_not_reread_small_headers() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let paths: Vec<_> = ["a.h", "twin.h"]
        .iter()
        .map(|name| dir.path().join(name))
        .collect();
    for path in &paths {
        std::fs::write(path, "#if __has_include(<optional.h>)\n#endif\n").unwrap();
    }
    let scans = std::cell::Cell::new(0);
    let scan = |path: &Path| -> anyhow::Result<(String, String)> {
        scans.set(scans.get() + 1);
        let bytes = std::fs::read(path)?;
        Ok((blake3::hash(&bytes).to_hex().to_string(), "probe".into()))
    };
    let first = FileHasher::persistent(&db);
    assert_eq!(
        first.cc_header_scans(&paths, 1, &scan).unwrap(),
        ["probe", "probe"]
    );
    assert_eq!(scans.get(), 1, "identical files share a scan");
    let without_memo = FileHasher::persistent(&db);
    assert_eq!(
        without_memo.cc_header_scans(&paths, 1, &scan).unwrap(),
        ["probe", "probe"]
    );
    assert_eq!(
        scans.get(),
        1,
        "scan reuse also works before a read-set memo exists"
    );
    let mut inputs = first
        .cc_preprocess_fingerprints(
            &paths
                .iter()
                .map(|path| (path.to_string_lossy().into_owned(), path.clone()))
                .collect::<Vec<_>>(),
            "",
            &no_mapping,
        )
        .unwrap();
    // Model a settled recording without sleeping. The bytes and stamps are
    // real; only the observation clock advances beyond their settle window.
    for input in &mut inputs {
        input.observed_ns = input.fingerprint.mtime_ns.max(input.fingerprint.ctime_ns)
            + kache_store::file_hash::HASH_SETTLE_NS;
    }
    first.cc_preprocess_memo_record_if_unchanged("memo", &"a".repeat(64), &inputs, &no_mapping);
    // The include-shadowing derivation rides on the row it was set for.
    first.cc_preprocess_memo_set_shadowing("memo", &"b".repeat(64), "other row");
    first.cc_preprocess_memo_set_shadowing("memo", &"a".repeat(64), "derived");
    let (_, _, shadowing) = FileHasher::persistent(&db)
        .cc_preprocess_memo_lookup_shadowing("memo", no_remap, &no_mapping)
        .unwrap();
    assert_eq!(shadowing.as_deref(), Some("derived"));
    let warm = FileHasher::persistent(&db);
    let (_, satisfied) = warm
        .cc_preprocess_memo_lookup("memo", no_remap, &no_mapping)
        .unwrap();
    assert_eq!(warm.stats().bytes_hashed, 0);
    assert_eq!(
        warm.cc_header_scans(&satisfied, 1, &scan).unwrap(),
        ["probe", "probe"]
    );
    assert_eq!(scans.get(), 1, "the scan survives a fresh FileHasher");
    assert_eq!(
        warm.stats().bytes_hashed,
        0,
        "memo-validated small headers must not be hashed again"
    );
    warm.cc_header_scans(&satisfied, 2, &scan).unwrap();
    assert_eq!(
        scans.get(),
        2,
        "a new scanner version must rescan the bytes"
    );
    let changed = |path: &Path| -> anyhow::Result<(String, String)> {
        std::fs::write(path, "different bytes")?;
        Ok(("0".repeat(64), "wrong".into()))
    };
    assert!(warm.cc_header_scans(&paths[..1], 3, &changed).is_err());
    let cache = warm.cache.as_ref().unwrap();
    assert!(
        cache
            .get_cc_header_scans(3, &[&inputs[0].content])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn header_scans_keep_the_key_snapshot_and_the_write_guard_detects_a_later_save() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let header = dir.path().join("header.h");
    std::fs::write(&header, "old\n").unwrap();
    let scans = std::cell::Cell::new(0);
    let scan = |path: &Path| -> anyhow::Result<(String, String)> {
        scans.set(scans.get() + 1);
        let bytes = std::fs::read(path)?;
        Ok((
            blake3::hash(&bytes).to_hex().to_string(),
            String::from_utf8(bytes)?,
        ))
    };
    let paths = std::slice::from_ref(&header);
    let first = FileHasher::persistent(&db);
    assert_eq!(first.cc_header_scans(paths, 1, &scan).unwrap(), ["old\n"]);
    let mut keyed = FileHasher::persistent(&db);
    crate::test_support::settle_writes(&[&header]);
    keyed.arm_too_new_guard(stamp_clock_ns(), 0);
    keyed.hash(&header).unwrap();
    assert!(!keyed.inputs_changed_since_keyed());
    std::fs::write(&header, "new bytes\n").unwrap();
    assert_eq!(keyed.cc_header_scans(paths, 1, &scan).unwrap(), ["old\n"]);
    assert_eq!(
        scans.get(),
        1,
        "analysis belongs to the selected content hash"
    );
    assert!(
        keyed.inputs_changed_since_keyed(),
        "the save blocks publication"
    );
    let next = FileHasher::persistent(&db);
    assert_eq!(
        next.cc_header_scans(paths, 1, &scan).unwrap(),
        ["new bytes\n"]
    );
    assert_eq!(scans.get(), 2, "a new invocation observes the new content");
}

#[test]
fn memo_hash_validation_accepts_resolution_proofs_and_rejects_malformed_ones() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let path = dir.path().join("input.c");
    std::fs::write(&path, "int x;\n").unwrap();
    let hasher = FileHasher::persistent(&db);
    let inputs = hasher
        .cc_preprocess_fingerprints(
            &[(path.to_string_lossy().into_owned(), path.clone())],
            "",
            &no_mapping,
        )
        .unwrap();
    for (index, (hash, valid)) in [
        (format!("{}@{}", "a".repeat(64), "b".repeat(64)), true),
        (format!("pb:{}@{}", "a".repeat(64), "b".repeat(64)), true),
        (format!("{}@", "a".repeat(64)), false),
        (format!("{}@{}", "a".repeat(64), "z".repeat(64)), false),
        (
            format!("{}@{}@{}", "a".repeat(64), "b".repeat(64), "c".repeat(64)),
            false,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let key = index.to_string();
        hasher.cc_preprocess_memo_record_if_unchanged(&key, &hash, &inputs, &no_mapping);
        assert_eq!(
            hasher
                .cc_preprocess_memo_lookup(&key, no_remap, &no_mapping)
                .is_some(),
            valid,
            "{hash}"
        );
    }
}

/// The assembler scan runs once per distinct content and its verdict is
/// memoised across processes; an unreadable file is skipped and not
/// recorded.
#[test]
fn assembler_scans_are_memoised_by_content() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let clean = dir.path().join("clean.h");
    let twin = dir.path().join("twin.h");
    let pasted = dir.path().join("pasted.h");
    let body = "#define VALUE 1\n".repeat(64);
    std::fs::write(&clean, &body).unwrap();
    std::fs::write(&twin, &body).unwrap();
    std::fs::write(
        &pasted,
        format!("{body}__asm__(\".incbin \\\"blob\\\"\");\n"),
    )
    .unwrap();
    let scans = std::cell::Cell::new(0usize);
    let scan = |path: &Path| -> Option<(String, Option<&'static str>)> {
        scans.set(scans.get() + 1);
        let text = std::fs::read_to_string(path).ok()?;
        Some((
            blake3::hash(text.as_bytes()).to_hex().to_string(),
            text.contains(".incbin").then_some(".incbin"),
        ))
    };
    let name = |path: &Path| (path.to_string_lossy().into_owned(), path.to_path_buf());
    let hasher = FileHasher::persistent(&db);
    let inputs = hasher
        .cc_preprocess_fingerprints(&[name(&clean), name(&twin)], "", &no_mapping)
        .unwrap();
    assert_eq!(
        hasher.cc_inputs_hide_assembler_input(&inputs, &scan, &|_| false),
        None
    );
    assert_eq!(scans.get(), 1, "twins share one scan");
    let later = FileHasher::persistent(&db);
    let inputs = later
        .cc_preprocess_fingerprints(&[name(&clean), name(&pasted)], "", &no_mapping)
        .unwrap();
    assert_eq!(
        later
            .cc_inputs_hide_assembler_input(&inputs, &scan, &|_| false)
            .as_deref(),
        Some(".incbin")
    );
    assert_eq!(
        scans.get(),
        2,
        "the clean verdict survived the process; only the new file was scanned"
    );
    assert_eq!(
        later
            .cc_inputs_hide_assembler_input(&inputs, &scan, &|_| false)
            .as_deref(),
        Some(".incbin"),
        "the construct verdict is memoised too"
    );
    assert_eq!(scans.get(), 2);
    // An unreadable file is skipped and left for the next run.
    let mut gone = inputs.clone();
    gone[0].fingerprint.path = dir.path().join("absent.h").to_string_lossy().into_owned();
    gone[0].content = "c".repeat(64);
    assert_eq!(
        later.cc_inputs_hide_assembler_input(&gone[..1], &scan, &|_| false),
        None
    );
    assert_eq!(
        later.cc_inputs_hide_assembler_input(&gone[..1], &scan, &|_| false),
        None
    );
    assert_eq!(
        scans.get(),
        4,
        "an unreadable file is scanned again next time"
    );
}

#[test]
fn cc_preprocess_memo_requires_every_input_fingerprint_to_match() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let source = dir.path().join("source.c");
    let header = dir.path().join("header.h");
    std::fs::write(&source, "#include \"header.h\"\n").unwrap();
    std::fs::write(&header, "#define VALUE 1\n").unwrap();

    let hasher = FileHasher::persistent(&db);
    let inputs = hasher
        .cc_preprocess_fingerprints(
            &[
                (source.to_string_lossy().into_owned(), source.clone()),
                (header.to_string_lossy().into_owned(), header.clone()),
            ],
            "",
            &no_mapping,
        )
        .unwrap();
    let pp_hash = "a".repeat(64);
    hasher.cc_preprocess_memo_record_if_unchanged("memo-key", &pp_hash, &inputs, &no_mapping);
    assert_eq!(
        hasher
            .cc_preprocess_memo_lookup("memo-key", no_remap, &no_mapping)
            .map(|(hash, _)| hash)
            .as_deref(),
        Some(pp_hash.as_str())
    );

    let inputs_json = serde_json::to_string(&inputs).unwrap();
    let cache = hasher.cache.as_ref().unwrap();
    cache
        .put_cc_preprocess_memo("short-hash", "a", &inputs_json)
        .unwrap();
    cache
        .put_cc_preprocess_memo("non-hex-hash", &"z".repeat(64), &inputs_json)
        .unwrap();
    assert_eq!(
        hasher.cc_preprocess_memo_lookup("short-hash", no_remap, &no_mapping),
        None
    );
    assert_eq!(
        hasher.cc_preprocess_memo_lookup("non-hex-hash", no_remap, &no_mapping),
        None
    );

    // An input written inside the invocation window is what a fresh
    // checkout looks like. It used to refuse both halves of the memo,
    // which meant CI could never memoise anything; the content hash makes
    // the recency irrelevant.
    let mut fresh_hasher = FileHasher::persistent(&db);
    fresh_hasher.arm_too_new_guard(i64::MAX, 0);
    assert_eq!(
        fresh_hasher
            .cc_preprocess_memo_lookup("memo-key", no_remap, &no_mapping)
            .map(|(hash, _)| hash)
            .as_deref(),
        Some(pp_hash.as_str()),
        "unchanged bytes must hit however recently they were written"
    );
    fresh_hasher.cc_preprocess_memo_record_if_unchanged("too-new", &pp_hash, &inputs, &no_mapping);
    assert!(
        fresh_hasher
            .cache
            .as_ref()
            .unwrap()
            .get_cc_preprocess_memo("too-new")
            .unwrap()
            .is_some(),
        "a fresh checkout must still be able to publish a memo"
    );

    std::fs::write(&header, "#define VALUE 12345\n").unwrap();
    assert_eq!(
        hasher.cc_preprocess_memo_lookup("memo-key", no_remap, &no_mapping),
        None,
        "a changed transitive header must force preprocessing"
    );
    hasher.cc_preprocess_memo_record_if_unchanged("changed", &pp_hash, &inputs, &no_mapping);
    assert!(
        hasher
            .cache
            .as_ref()
            .unwrap()
            .get_cc_preprocess_memo("changed")
            .unwrap()
            .is_none(),
        "changed inputs must not publish a memo"
    );
}

/// Tests that do not exercise prefix maps hash contents as they are.
fn no_mapping(path: &Path) -> Option<CcContentHashes> {
    let bytes = std::fs::read(path).ok()?;
    Some(content_hashes(&bytes, &bytes))
}

/// What `mapped_content` returns for one read of `bytes` that the maps
/// rewrote to `mapped`.
fn content_hashes(bytes: &[u8], mapped: &[u8]) -> CcContentHashes {
    CcContentHashes {
        raw: blake3::hash(bytes).to_hex().to_string(),
        mapped: blake3::hash(mapped).to_hex().to_string(),
    }
}

/// A resolver for tests that record and read in one place: the recorded
/// name is the path.
fn no_remap(name: &str) -> Vec<PathBuf> {
    vec![PathBuf::from(name)]
}

/// The case the benchmark exposed: a generated header names its own build
/// directory, so two checkouts hold different bytes that the prefix maps
/// rewrite to the same thing. The expansion is hashed after mapping, so
/// the key already treats them as equal; comparing raw bytes alone left
/// the memo stricter than the key it feeds, and every `-sys` unit behind
/// such a header preprocessed again in the second checkout.
#[test]
fn cc_preprocess_memo_compares_contents_as_the_expansion_sees_them() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    for tree in [&a, &b] {
        std::fs::create_dir_all(tree).unwrap();
    }
    // Each tree's header names its own directory, as a build script writes.
    std::fs::write(a.join("gen.h"), format!("#define P \"{}\"\n", a.display())).unwrap();
    std::fs::write(b.join("gen.h"), format!("#define P \"{}\"\n", b.display())).unwrap();

    // The maps each tree would use: its own root onto one shared sentinel.
    let map_under = |root: &std::path::Path| {
        let root = root.to_string_lossy().into_owned();
        move |path: &Path| -> Option<CcContentHashes> {
            let text = std::fs::read_to_string(path).ok()?;
            Some(content_hashes(
                text.as_bytes(),
                text.replace(&root, "<root>").as_bytes(),
            ))
        }
    };

    let hasher = FileHasher::persistent(&db);
    let inputs = hasher
        .cc_preprocess_fingerprints(
            &[("<root>/gen.h".to_string(), a.join("gen.h"))],
            "",
            &map_under(&a),
        )
        .unwrap();
    assert_ne!(
        inputs[0].content, inputs[0].mapped,
        "raw and mapped hashes differ for a file that names its own path"
    );
    let pp_hash = "d".repeat(64);
    hasher.cc_preprocess_memo_record_if_unchanged("memo-key", &pp_hash, &inputs, &map_under(&a));

    let resolve_in_b = |name: &str| vec![b.join(name.trim_start_matches("<root>/"))];
    assert_eq!(
        FileHasher::persistent(&db)
            .cc_preprocess_memo_lookup("memo-key", resolve_in_b, &map_under(&b))
            .map(|(hash, _)| hash)
            .as_deref(),
        Some(pp_hash.as_str()),
        "the same header under another root must reuse the expansion"
    );

    // A real difference still misses, mapping or no mapping.
    std::fs::write(
        b.join("gen.h"),
        format!("#define P \"{}\"\n#define EXTRA 1\n", b.display()),
    )
    .unwrap();
    assert_eq!(
        FileHasher::persistent(&db).cc_preprocess_memo_lookup(
            "memo-key",
            resolve_in_b,
            &map_under(&b)
        ),
        None,
        "a header that gained a definition must force a fresh preprocess"
    );
}

/// The hole the relocate-modified e2e phase found: a second checkout with
/// an edited copy must not be answered by the unedited original, which is
/// still sitting on disk where the memo recorded it. Reusing that
/// expansion would derive the unedited key and serve a stale artifact for
/// modified source.
#[test]
fn cc_preprocess_memo_ignores_the_recording_tree_when_reading_another() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let original = dir.path().join("a");
    let relocated = dir.path().join("b");
    for tree in [&original, &relocated] {
        std::fs::create_dir_all(tree).unwrap();
    }
    let source_of = |tree: &std::path::Path| tree.join("source.c");
    std::fs::write(source_of(&original), "int v(void) { return 1; }\n").unwrap();

    // Record in the original tree, under a mapped name both trees share.
    let hasher = FileHasher::persistent(&db);
    let inputs = hasher
        .cc_preprocess_fingerprints(
            &[("<root>/source.c".to_string(), source_of(&original))],
            "",
            &no_mapping,
        )
        .unwrap();
    let pp_hash = "c".repeat(64);
    hasher.cc_preprocess_memo_record_if_unchanged("memo-key", &pp_hash, &inputs, &no_mapping);

    // The relocated tree has an EDITED copy. The original still exists,
    // untouched, at the path the record names.
    std::fs::write(source_of(&relocated), "int v(void) { return 999; }\n").unwrap();
    let resolve_in_relocated =
        |name: &str| vec![relocated.join(name.trim_start_matches("<root>/"))];
    assert_eq!(
        FileHasher::persistent(&db).cc_preprocess_memo_lookup(
            "memo-key",
            resolve_in_relocated,
            &no_mapping
        ),
        None,
        "the edited copy must miss even though the original is unchanged"
    );

    // The same resolver on an identical copy is a hit: this is not just
    // rejecting everything from another tree.
    std::fs::write(source_of(&relocated), "int v(void) { return 1; }\n").unwrap();
    assert_eq!(
        FileHasher::persistent(&db)
            .cc_preprocess_memo_lookup("memo-key", resolve_in_relocated, &no_mapping)
            .map(|(hash, _)| hash)
            .as_deref(),
        Some(pp_hash.as_str()),
        "an identical copy in another tree must still reuse the expansion"
    );
}

/// The case the memo exists for and used to miss: the same bytes at new
/// metadata. A second worktree gives every file a new inode and mtime,
/// and a build script that regenerates a header rewrites it identically.
/// Neither changes what the preprocessor would produce.
#[test]
fn cc_preprocess_memo_survives_new_metadata_for_unchanged_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let source = dir.path().join("source.c");
    let header = dir.path().join("header.h");
    let source_bytes = "#include \"header.h\"\nint v(void) { return VALUE; }\n";
    let header_bytes = "#define VALUE 1\n";
    std::fs::write(&source, source_bytes).unwrap();
    std::fs::write(&header, header_bytes).unwrap();

    let hasher = FileHasher::persistent(&db);
    let inputs = hasher
        .cc_preprocess_fingerprints(
            &[
                (source.to_string_lossy().into_owned(), source.clone()),
                (header.to_string_lossy().into_owned(), header.clone()),
            ],
            "",
            &no_mapping,
        )
        .unwrap();
    assert!(
        inputs.iter().all(|input| input.content.len() == 64),
        "every recorded input carries a content hash"
    );
    let pp_hash = "b".repeat(64);
    hasher.cc_preprocess_memo_record_if_unchanged("memo-key", &pp_hash, &inputs, &no_mapping);

    // Rewrite identical bytes with different metadata. Filesystems can
    // reuse the inode and timestamp on an immediate rewrite, so set the
    // mtime explicitly to exercise content-based memo validation.
    for (path, bytes) in [(&source, source_bytes), (&header, header_bytes)] {
        std::fs::remove_file(path).unwrap();
        std::fs::write(path, bytes).unwrap();
        filetime::set_file_mtime(path, filetime::FileTime::from_unix_time(1, 0)).unwrap();
    }
    let rewritten = FileFingerprint::from_path(&header).unwrap();
    assert_ne!(
        rewritten, inputs[0].fingerprint,
        "the rewrite must actually change the metadata this test is about"
    );

    let reader = FileHasher::persistent(&db);
    assert_eq!(
        reader
            .cc_preprocess_memo_lookup("memo-key", no_remap, &no_mapping)
            .map(|(hash, _)| hash)
            .as_deref(),
        Some(pp_hash.as_str()),
        "identical bytes at new metadata must reuse the expansion"
    );

    // One byte of difference is still a miss, whatever the metadata says.
    std::fs::write(&header, "#define VALUE 2\n").unwrap();
    filetime::set_file_mtime(&header, filetime::FileTime::from_unix_time(2, 0)).unwrap();
    assert_eq!(
        FileHasher::persistent(&db).cc_preprocess_memo_lookup("memo-key", no_remap, &no_mapping),
        None,
        "changed bytes must force a fresh preprocess"
    );
}

/// A stamp taken less than the settle window after its file changed can
/// survive a second write in the same timestamp tick. The memo does not
/// record it, so a lookup reads that input instead of trusting metadata;
/// the same stamp observed once settled is trusted.
#[test]
fn a_stamp_observed_before_it_settled_never_answers_a_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let digest = "e".repeat(64);
    let record = |file: &str, observed_later_ns: i64| {
        let path = dir.path().join(file);
        std::fs::write(&path, "#define H 1\n").unwrap();
        let hasher = FileHasher::persistent(&db);
        let mut inputs = hasher
            .cc_preprocess_fingerprints(
                &[(path.to_string_lossy().into_owned(), path.clone())],
                "",
                &no_mapping,
            )
            .unwrap();
        let changed_ns = inputs[0]
            .fingerprint
            .mtime_ns
            .max(inputs[0].fingerprint.ctime_ns);
        inputs[0].observed_ns = changed_ns + observed_later_ns;
        hasher.cc_preprocess_memo_record_if_unchanged(file, &digest, &inputs, &no_mapping);
        let recorded = hasher
            .cache
            .as_ref()
            .unwrap()
            .get_cc_preprocess_memo(file)
            .unwrap()
            .expect("the memo is recorded either way");
        // Only the preprocess memo should answer this lookup. The separate
        // header hash uses the real observation time and may already be
        // settled when the recorder drops on a slow filesystem.
        hasher.pending_memo.borrow_mut().clear();
        (inputs.remove(0), recorded.inputs[0].fingerprint.clone())
    };
    let reads_on_lookup = |file: &str| {
        let hasher = FileHasher::persistent(&db);
        let hit = hasher
            .cc_preprocess_memo_lookup(file, no_remap, &no_mapping)
            .map(|(hash, _)| hash);
        assert_eq!(hit.as_deref(), Some(digest.as_str()), "{file}");
        hasher.stats().cache_misses
    };

    let (fresh, stored) = record("fresh.h", 0);
    assert!(
        !fresh.stamp_settled(),
        "observed before the settle interval"
    );
    assert_ne!(stored, fresh.fingerprint, "the stamp is not recorded");
    assert_eq!(reads_on_lookup("fresh.h"), 1, "the content is compared");

    let (settled, stored) = record("settled.h", HASH_SETTLE_NS);
    assert!(settled.stamp_settled());
    assert_eq!(stored, settled.fingerprint);
    assert_eq!(
        reads_on_lookup("settled.h"),
        0,
        "matching metadata needs no read"
    );
}

/// A memo hit proves an input by its settled stamp without hashing it. A
/// key-first compile's check still covers that input: it reads it again
/// when the invocation started before the stamp settled, and flags it once
/// it is rewritten.
#[test]
fn an_input_a_memo_hit_proved_by_stamp_is_rechecked() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let header = dir.path().join("h.h");
    std::fs::write(&header, "#define H 1\n").unwrap();
    let names = [(header.to_string_lossy().into_owned(), header.clone())];
    let recorder = FileHasher::persistent(&db);
    let mut inputs = recorder
        .cc_preprocess_fingerprints(&names, "", &no_mapping)
        .unwrap();
    inputs[0].observed_ns += HASH_SETTLE_NS;
    recorder.cc_preprocess_memo_record_if_unchanged(
        "memo-key",
        &"f".repeat(64),
        &inputs,
        &no_mapping,
    );
    let mut hasher = FileHasher::persistent(&db);
    // After the write, past the window that counts it as one made during
    // the build, but before its stamp settled: a peer recorded the memo
    // while this invocation was still keying.
    hasher.arm_too_new_guard(past_the_write(&inputs[0].fingerprint), 0);
    assert!(
        hasher
            .cc_preprocess_memo_lookup("memo-key", no_remap, &no_mapping)
            .is_some()
    );
    assert_eq!(hasher.stats().cache_misses, 0, "proved by its stamp");
    assert!(
        !hasher.inputs_changed_since_keyed(),
        "read again, it holds the bytes the memo proved"
    );
    std::fs::write(&header, "#define H 22\n").unwrap();
    assert!(hasher.inputs_changed_since_keyed());
}

/// A stamp that had not settled when the invocation started can survive a
/// second write in the same timestamp tick, so a key-first check reads
/// that input again instead of trusting its stat. A row memoised for the
/// stamp with other bytes' hash stands in for such a write here. A settled
/// stamp is trusted without a read.
///
/// The modification time is an hour ahead of the clock, so neither start
/// counts the file as written during the build, whatever grain the
/// filesystem keeps its times in. A file written just before the start
/// would not do where times are whole seconds: its write window there is
/// longer than the settle window, so no start leaves it outside the one and
/// inside the other.
#[test]
fn a_key_first_check_reads_again_only_an_input_fresh_at_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let header = dir.path().join("big.h");
    std::fs::write(&header, "x".repeat(MIN_PERSISTED_HASH_BYTES as usize)).unwrap();
    let ahead = std::time::SystemTime::now() + std::time::Duration::from_secs(3600);
    filetime::set_file_mtime(&header, filetime::FileTime::from_system_time(ahead)).unwrap();
    let stamp = FileFingerprint::from_path(&header).unwrap();
    let stale = "0".repeat(64);
    FileHashCache::Borrowed(&db).put(&stamp, &stale).unwrap();
    let checked = |start_ns: i64| {
        let mut hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
        hasher.arm_too_new_guard(start_ns, 0);
        assert_eq!(hasher.hash(&header).unwrap(), stale, "the key's hash");
        assert!(
            !hasher.too_new.saw_write_since_start.get(),
            "not written during the build"
        );
        hasher.inputs_changed_since_keyed()
    };

    // Past the change time's own window: only the modification time is
    // fresh at this start.
    let fresh = stamp.ctime_ns + stamp_window_ns(stamp.ctime_ns) + 1;
    assert!(checked(fresh), "a fresh input is read again");
    assert!(
        !checked(stamp.mtime_ns + HASH_SETTLE_NS),
        "a settled stamp is trusted without a read"
    );
}

/// A write between the preprocessor's read and the key's own leaves a
/// stat after the compile matching what the key saw; only its stamp, from
/// after the invocation started, shows it. A stamp ahead of the clock when
/// the key read the file was not made during the build by this host's
/// clock, so it refuses nothing while the file holds the bytes the key
/// hashed.
#[test]
fn a_key_first_check_refuses_a_stamp_from_the_build_but_not_one_ahead_of_the_clock() {
    let dir = tempfile::tempdir().unwrap();
    let header = dir.path().join("h.h");
    std::fs::write(&header, "#define H 1\n").unwrap();
    let checked = |start_ns: i64| {
        let mut hasher = FileHasher::new();
        hasher.arm_too_new_guard(start_ns, 0);
        hasher.hash(&header).unwrap();
        (hasher.too_new(), hasher.inputs_changed_since_keyed())
    };

    let written = FileFingerprint::from_path(&header).unwrap();
    assert_eq!(
        checked(written.mtime_ns.min(written.ctime_ns)),
        (true, true),
        "written after the invocation started"
    );
    // File clocks can trail the start, so a stamp just below it may be
    // from a write made after it.
    assert_eq!(
        checked(written.mtime_ns.max(written.ctime_ns) + 1),
        (true, true),
        "stamped just before the invocation started"
    );

    let ahead = std::time::SystemTime::now() + std::time::Duration::from_secs(3600);
    filetime::set_file_mtime(&header, filetime::FileTime::from_system_time(ahead)).unwrap();
    let skewed = FileFingerprint::from_path(&header).unwrap();
    // Changed before the invocation started, modified an hour from now.
    let start = skewed.ctime_ns + stamp_window_ns(skewed.ctime_ns) + 1;
    assert_eq!(checked(start), (true, false));
}

/// The earliest start a write with `stamp` counts as made before
/// ([`stamp_written_since`]).
fn past_the_write(stamp: &FileFingerprint) -> i64 {
    [stamp.mtime_ns, stamp.ctime_ns]
        .into_iter()
        .map(|stamp| stamp + stamp_window_ns(stamp))
        .max()
        .unwrap()
        + 1
}

/// The mapped hash comes from a second read of the file. A save landing
/// between the content hash and that read must not pair the old content
/// with the new bytes' mapping: the capture fails and nothing is learned.
#[test]
fn a_mapped_hash_of_other_bytes_is_never_learned() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let header = dir.path().join("h.h");
    std::fs::write(&header, "#define H 1\n").unwrap();
    let names = [(header.to_string_lossy().into_owned(), header.clone())];
    let old = blake3::hash(b"#define H 1\n").to_hex().to_string();
    let new = blake3::hash(b"#define H 22\n").to_hex().to_string();
    let saved_in_between = |path: &Path| {
        std::fs::write(path, "#define H 22\n").unwrap();
        no_mapping(path)
    };

    let hasher = FileHasher::persistent(&db);
    assert_eq!(
        hasher.cc_preprocess_fingerprints(&names, "maps", &saved_in_between),
        None
    );
    let learned = |hasher: &FileHasher<'_>| {
        hasher
            .cache
            .as_ref()
            .unwrap()
            .get_cc_mapped_hashes("maps", &[&old, &new])
            .unwrap()
    };
    assert!(learned(&hasher).is_empty(), "{:?}", learned(&hasher));

    // One read that matches the content hash is learned.
    let later = FileHasher::persistent(&db);
    let inputs = later
        .cc_preprocess_fingerprints(&names, "maps", &no_mapping)
        .unwrap();
    assert_eq!(inputs[0].content, new);
    assert_eq!(
        learned(&later),
        HashMap::from([(new.clone(), inputs[0].mapped.clone())])
    );
}

/// The assembler scan reads the file again too. A verdict on bytes saved
/// since the fingerprint is not recorded, and it does not clear the inputs.
#[test]
fn an_assembler_verdict_on_other_bytes_is_never_learned() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let header = dir.path().join("h.h");
    std::fs::write(&header, "#define H 1\n").unwrap();
    let names = [(header.to_string_lossy().into_owned(), header.clone())];
    let hasher = FileHasher::persistent(&db);
    let inputs = hasher
        .cc_preprocess_fingerprints(&names, "", &no_mapping)
        .unwrap();
    let scanned_after_a_save = |path: &Path| {
        std::fs::write(path, "#define H 22\n").unwrap();
        let bytes = std::fs::read(path).ok()?;
        Some((blake3::hash(&bytes).to_hex().to_string(), None))
    };

    assert_eq!(
        hasher
            .cc_inputs_hide_assembler_input(&inputs, &scanned_after_a_save, &|_| false)
            .as_deref(),
        Some(CC_INPUT_CHANGED_WHILE_SCANNED)
    );
    assert!(
        hasher
            .cache
            .as_ref()
            .unwrap()
            .get_cc_asm_scans(&[&inputs[0].content])
            .unwrap()
            .is_empty()
    );
}

/// A key taken before the compile hashed its inputs. One rewritten or
/// removed before the check is flagged; untouched ones are not.
#[test]
fn a_key_first_check_flags_an_input_written_since_it_was_hashed() {
    let dir = tempfile::tempdir().unwrap();
    let kept = dir.path().join("kept.h");
    let rewritten = dir.path().join("rewritten.h");
    let removed = dir.path().join("removed.h");
    for path in [&kept, &rewritten, &removed] {
        std::fs::write(path, "#define H 1\n").unwrap();
    }
    let checked = |paths: &[&PathBuf], after_hashing: &dyn Fn()| {
        let mut hasher = FileHasher::new();
        // Armed, but no stamp is new enough to trip it by the clock.
        hasher.arm_too_new_guard(i64::MAX, 0);
        for path in paths {
            hasher.hash(path).unwrap();
        }
        after_hashing();
        hasher.inputs_changed_since_keyed()
    };

    assert!(!checked(&[&kept, &rewritten], &|| {}));
    assert!(checked(&[&kept, &rewritten], &|| {
        std::fs::write(&rewritten, "#define H 22\n").unwrap();
    }));
    assert!(checked(&[&kept, &removed], &|| {
        std::fs::remove_file(&removed).unwrap();
    }));
}

#[test]
fn too_new_guard_flags_inputs_modified_after_build_start() {
    // kunobi-ninja/kache#324: when armed, the guard flags any hashed input
    // whose mtime/ctime is at/after the build's start (its content is racy
    // vs what the compiler reads). Disabled by default.
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let file = dir.path().join("input.rs");
    std::fs::write(&file, b"pub fn x() {}").unwrap();

    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;

    // Disabled (default) → never flagged.
    let off = FileHasher::persistent(&db);
    off.hash(&file).unwrap();
    assert!(!off.too_new(), "guard is off by default");

    // Build "started" in the future → the file predates it → not too-new.
    let mut before = FileHasher::persistent(&db);
    before.arm_too_new_guard(now_ns + 60_000_000_000, 0);
    before.hash(&file).unwrap();
    assert!(
        !before.too_new(),
        "a file modified before the build started is not too-new"
    );

    // Build "started" in the past → the file was modified after → too-new.
    let mut after = FileHasher::persistent(&db);
    after.arm_too_new_guard(now_ns - 60_000_000_000, 0);
    after.hash(&file).unwrap();
    assert!(
        after.too_new(),
        "a file modified after the build started must be flagged too-new"
    );

    // The store-free/daemon wrapper path uses `FileHasher::new()`. Its
    // guard must not silently become a no-op just because no local hash
    // memo is open.
    let mut cacheless = FileHasher::new();
    cacheless.arm_too_new_guard(now_ns - 60_000_000_000, 0);
    cacheless.hash(&file).unwrap();
    assert!(
        cacheless.too_new(),
        "a cacheless hasher must enforce the same too-new guard"
    );
}

/// A write after the start can carry a stamp below it, so the guard counts
/// from one stamp window early, and the margin moves that start earlier
/// still.
#[test]
fn the_too_new_guard_allows_for_coarse_file_clocks_and_keeps_its_margin() {
    // Off any 10 ms boundary, so every stamp below gets the fine window.
    let start = 1_700_000_000_250_000_007_i64;
    let flagged = |margin_ns: i64, stamp_ns: i64| {
        let mut hasher = FileHasher::new();
        hasher.arm_too_new_guard(start, margin_ns);
        hasher.note_too_new(&FileFingerprint {
            path: "/src/lib.rs".to_string(),
            size: 1,
            mtime_ns: stamp_ns,
            ctime_ns: stamp_ns,
            inode: 1,
            refs_id: None,
        });
        hasher.too_new()
    };
    let edge = start - FINE_STAMP_WINDOW_NS;
    assert!(flagged(0, edge));
    assert!(!flagged(0, edge - 1));
    assert!(
        flagged(0, 1_699_999_999_000_000_000),
        "a whole-second stamp 1.25 s before the start"
    );
    let margin = 5_000_000_000;
    assert!(flagged(margin, edge - margin));
    assert!(!flagged(margin, edge - margin - 1));
}

#[test]
fn guarded_inputs_record_only_while_armed() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input.rs");
    std::fs::write(&file, b"pub fn x() {}").unwrap();

    let disarmed = FileHasher::new();
    disarmed.hash(&file).unwrap();
    assert!(
        disarmed.take_guarded_inputs().is_empty(),
        "a disarmed hasher records nothing to verify"
    );

    let mut armed = FileHasher::new();
    armed.arm_too_new_guard(1, 0);
    armed.hash(&file).unwrap();
    armed.hash(&file).unwrap();
    assert_eq!(
        armed.take_guarded_inputs().len(),
        2,
        "every hash while armed is recorded for post-compile verification"
    );
    assert!(
        armed.take_guarded_inputs().is_empty(),
        "taking the snapshot drains it"
    );
}

#[test]
fn guarded_inputs_empty_set_never_excuses() {
    assert!(
        !FileHasher::guarded_inputs_unchanged_since_hash(&GuardedInputs::default()),
        "a vacuous check must not waive a tripped guard"
    );
}

#[test]
fn guarded_tool_directory_identity_survives_transfer_and_file_only_drains() {
    for change in ["replace", "remove", "file"] {
        let dir = tempfile::tempdir().unwrap();
        let tools = dir.path().join("tools");
        let stable = dir.path().join("stable.rs");
        std::fs::create_dir(&tools).unwrap();
        std::fs::write(&stable, b"stable source").unwrap();
        let observed = ObservedFingerprint::from_path(&stable).unwrap();
        let mut hasher = FileHasher::new();
        hasher.arm_too_new_guard(wall_clock_ns() + 5_000_000_000, 0);
        hasher.hash(&stable).unwrap();
        hasher.observe_windows_tool_directory(&tools).unwrap();
        assert!(!hasher.inputs_changed_since_keyed());
        let files = hasher.take_guarded_file_observations();
        assert!(
            files
                .iter()
                .any(|file| file.fingerprint == observed.fingerprint)
        );
        let lookup = hasher.take_guarded_inputs();
        assert!(lookup.files.is_empty());
        assert!(lookup.absent_paths.is_empty());
        assert_eq!(lookup.tool_directories.len(), 1);
        assert!(
            !lookup.is_empty(),
            "directory identities survive the file-only drain"
        );
        assert!(!FileHasher::guarded_inputs_moved_since_hash(&lookup));
        assert!(!FileHasher::guarded_inputs_unchanged_since_hash(&lookup));
        assert!(hasher.take_guarded_inputs().is_empty());

        let mut guarded: GuardedInputs = vec![observed.clone()].into();
        guarded.extend(lookup);
        let one_file = guarded.for_file(&observed);
        assert!(!FileHasher::guarded_inputs_moved_since_hash(&guarded));
        assert_eq!(
            FileHasher::guarded_inputs_unchanged_since_hash(&guarded),
            observed.fingerprint.inode != 0
        );
        let directory_time =
            filetime::FileTime::from_last_modification_time(&std::fs::metadata(&tools).unwrap());
        std::fs::rename(&tools, dir.path().join("old-tools")).unwrap();
        match change {
            "replace" => {
                std::fs::create_dir(&tools).unwrap();
                filetime::set_file_mtime(&tools, directory_time).unwrap();
                assert_ne!(
                    kache_fs::directory_identity(&tools).unwrap(),
                    guarded.tool_directories[0].1
                );
            }
            "file" => std::fs::write(&tools, b"not a directory").unwrap(),
            "remove" => {}
            _ => unreachable!(),
        }
        assert!(
            FileHasher::guarded_inputs_moved_since_hash(&guarded),
            "{change}"
        );
        assert!(
            !FileHasher::guarded_inputs_unchanged_since_hash(&guarded),
            "{change}"
        );
        assert!(FileHasher::guarded_inputs_moved_since_hash(&one_file));
        assert!(!FileHasher::guarded_inputs_unchanged_since_hash(&one_file));
        // Keep file evidence identical; only the directory identity can veto.
        *hasher.guard_inputs.borrow_mut() = guarded.files.clone();
        *hasher.guard_tool_directories.borrow_mut() = guarded.tool_directories.clone();
        assert!(hasher.inputs_changed_since_keyed(), "{change}");
    }
}

#[test]
fn guarded_absences_survive_transfer_and_merge_without_directory_timestamps() {
    let dir = tempfile::tempdir().unwrap();
    let stable = dir.path().join("stable.rs");
    let tools = dir.path().join("tools");
    std::fs::write(&stable, b"stable input").unwrap();
    std::fs::create_dir(&tools).unwrap();
    let absent = tools.join("mt.exe");
    let observed = ObservedFingerprint::from_path(&stable).unwrap();
    let mut hasher = FileHasher::new();
    hasher.arm_too_new_guard(wall_clock_ns() + 5_000_000_000, 0);
    hasher.observe_windows_tool_directory(&tools).unwrap();
    assert!(
        std::fs::symlink_metadata(&absent)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    );
    hasher.record_absent_tool_candidate(&absent).unwrap();
    // Supply stable file evidence only: the absence check must not depend
    // on the parent directory's time, size or identity changing.
    *hasher.guard_inputs.borrow_mut() = vec![observed.clone()];
    assert!(!hasher.inputs_changed_since_keyed());
    let mut guarded = GuardedInputs::default();
    guarded.extend(hasher.take_guarded_inputs());
    assert!(
        hasher.take_guarded_inputs().is_empty(),
        "both evidence sets are drained"
    );
    assert_eq!(guarded.len(), 1);
    assert!(!guarded.is_empty());
    assert_eq!(guarded.absent_paths, std::slice::from_ref(&absent));
    let one_file = guarded.for_file(&observed);
    assert!(!FileHasher::guarded_inputs_moved_since_hash(&guarded));
    assert_eq!(
        FileHasher::guarded_inputs_unchanged_since_hash(&guarded),
        observed.fingerprint.inode != 0
    );
    let directory_time =
        filetime::FileTime::from_last_modification_time(&std::fs::metadata(&tools).unwrap());
    std::fs::write(&absent, b"new earlier merger").unwrap();
    filetime::set_file_mtime(&tools, directory_time).unwrap();
    assert_eq!(
        FileFingerprint::from_path(&stable).unwrap(),
        observed.fingerprint
    );
    assert!(
        FileHasher::guarded_inputs_moved_since_hash(&guarded),
        "postcompile proof rejects the new candidate"
    );
    assert!(
        !FileHasher::guarded_inputs_unchanged_since_hash(&guarded),
        "postrestore proof rejects the new candidate"
    );
    assert!(FileHasher::guarded_inputs_moved_since_hash(&one_file));
    assert!(!FileHasher::guarded_inputs_unchanged_since_hash(&one_file));
    // Keep the local guard's supplied file evidence identical too.
    *hasher.guard_inputs.borrow_mut() = guarded.files.clone();
    *hasher.guard_absent_paths.borrow_mut() = guarded.absent_paths.clone();
    assert!(hasher.inputs_changed_since_keyed());
    std::fs::remove_file(&absent).unwrap();
    assert!(!hasher.inputs_changed_since_keyed());
    assert!(!FileHasher::guarded_inputs_moved_since_hash(&guarded));
    assert_eq!(
        FileHasher::guarded_inputs_unchanged_since_hash(&guarded),
        observed.fingerprint.inode != 0
    );
}

#[test]
fn guarded_absence_only_is_nonempty_but_cannot_excuse_a_file_guard() {
    let dir = tempfile::tempdir().unwrap();
    let absent = dir.path().join("mt.exe");
    let file = dir.path().join("stable.rs");
    std::fs::write(&file, b"stable").unwrap();
    let files_only: GuardedInputs = vec![ObservedFingerprint::from_path(&file).unwrap()].into();
    assert!(!files_only.is_empty());
    let mut guarded = GuardedInputs::default();
    assert!(guarded.is_empty());
    guarded.extend(GuardedInputs {
        files: Vec::new(),
        absent_paths: vec![absent.clone()],
        ..GuardedInputs::default()
    });
    assert!(!guarded.is_empty());
    assert!(!FileHasher::guarded_inputs_moved_since_hash(&guarded));
    assert!(
        !FileHasher::guarded_inputs_unchanged_since_hash(&guarded),
        "file evidence is still required"
    );
    std::fs::write(&absent, b"present").unwrap();
    assert!(FileHasher::guarded_inputs_moved_since_hash(&guarded));
    assert!(!FileHasher::guarded_inputs_unchanged_since_hash(&guarded));
}

#[cfg(unix)]
#[test]
fn guarded_absences_reject_dangling_symlinks_and_lookup_errors() {
    for mode in ["dangling", "loop", "permission"] {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let stable = dir.path().join("stable.rs");
        std::fs::write(&stable, b"stable input").unwrap();
        let tools = dir.path().join("tools");
        let absent = if mode == "dangling" {
            dir.path().join("mt.exe")
        } else {
            tools.join("mt.exe")
        };
        if mode == "permission" {
            std::fs::create_dir(&tools).unwrap();
        }
        let observed = ObservedFingerprint::from_path(&stable).unwrap();
        let guarded = GuardedInputs {
            files: vec![observed.clone()],
            absent_paths: vec![absent.clone()],
            ..GuardedInputs::default()
        };
        assert!(FileHasher::guarded_inputs_unchanged_since_hash(&guarded));
        match mode {
            "dangling" => std::os::unix::fs::symlink("missing-target", &absent).unwrap(),
            "loop" => std::os::unix::fs::symlink("tools", &tools).unwrap(),
            "permission" => {
                std::fs::set_permissions(&tools, std::fs::Permissions::from_mode(0o0)).unwrap()
            }
            _ => unreachable!(),
        }
        let actual = std::fs::symlink_metadata(&absent);
        let moved = FileHasher::guarded_inputs_moved_since_hash(&guarded);
        let unchanged = FileHasher::guarded_inputs_unchanged_since_hash(&guarded);
        let mut hasher = FileHasher::new();
        hasher.arm_too_new_guard(wall_clock_ns() + 5_000_000_000, 0);
        *hasher.guard_inputs.borrow_mut() = guarded.files.clone();
        *hasher.guard_absent_paths.borrow_mut() = guarded.absent_paths.clone();
        let local_changed = hasher.inputs_changed_since_keyed();
        if mode == "permission" {
            std::fs::set_permissions(&tools, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        if mode == "permission"
            && actual.is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        {
            continue; // A privileged process may traverse a mode-000 directory.
        }
        assert!(moved, "{mode}");
        assert!(!unchanged, "{mode}");
        assert!(local_changed, "{mode}");
        assert_eq!(
            FileFingerprint::from_path(&stable).unwrap(),
            observed.fingerprint
        );
    }
}

#[test]
fn guarded_inputs_reject_changed_or_missing_files() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input.rs");
    std::fs::write(&file, b"pub fn x() {}").unwrap();
    let recorded = ObservedFingerprint::from_path(&file).unwrap();

    std::fs::write(&file, b"pub fn x() { 1 }").unwrap();
    assert!(
        !FileHasher::guarded_inputs_unchanged_since_hash(&vec![recorded.clone()].into()),
        "rewritten bytes must fail verification even when the wall clock cannot tell"
    );

    std::fs::remove_file(&file).unwrap();
    assert!(
        !FileHasher::guarded_inputs_unchanged_since_hash(&vec![recorded.clone()].into()),
        "a file that vanished mid-build must fail verification"
    );
}

#[test]
fn guarded_inputs_reject_weak_identity() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input.rs");
    std::fs::write(&file, b"pub fn x() {}").unwrap();
    let mut recorded = ObservedFingerprint::from_path(&file).unwrap();
    recorded.fingerprint.inode = 0;
    assert!(
        !FileHasher::guarded_inputs_unchanged_since_hash(&vec![recorded.clone()].into()),
        "without an inode a replace-by-rename is invisible, so verification must fail closed"
    );
}

/// A file rewritten after the hasher's stat and before its read may have
/// been read as either version. With the guard armed, every read path stats
/// the file again: the input counts as too new, the later fingerprint is the
/// one reported, so a barrier sees the write, and the earlier one stays among
/// the guarded inputs, so no excuse accepts the input. Nothing is memoised.
#[test]
fn a_file_rewritten_between_the_stat_and_the_read_counts_as_written() {
    let small = 16;
    let large = usize::try_from(MIN_PERSISTED_HASH_BYTES).unwrap() + 16;
    // (store-backed, header capture, size)
    for (store_backed, header, size) in [
        (false, false, small),
        (true, false, small),
        (true, false, large),
        (true, true, small),
    ] {
        let case = format!("store_backed={store_backed} header={header} size={size}");
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("input.h");
        std::fs::write(&file, vec![b'a'; size]).unwrap();
        let first = FileFingerprint::from_path(&file).unwrap();
        // Past every window of the first write's stamps.
        let start = [first.mtime_ns, first.ctime_ns]
            .into_iter()
            .map(|stamp| stamp + stamp_window_ns(stamp))
            .max()
            .unwrap()
            + 1;
        let db = rusqlite::Connection::open_in_memory().unwrap();
        ensure_file_hash_cache_schema(&db).unwrap();
        let mut hasher = if store_backed {
            FileHasher::from_cache(FileHashCache::Borrowed(&db))
        } else {
            FileHasher::new()
        };
        hasher.arm_too_new_guard(start, 0);
        set_before_read(Some(Box::new(move |path: &Path| {
            while wall_clock_ns() <= start + 30_000_000 {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            std::fs::write(path, vec![b'b'; size + 1]).unwrap();
        })));
        let hash = if header {
            let headers = vec![("input.h".to_string(), file.clone())];
            hasher
                .cc_preprocess_fingerprints(&headers, "maps", &no_mapping)
                .map(|inputs| inputs[0].content.clone())
        } else {
            hasher.hash(&file).ok()
        };
        set_before_read(None);

        let second = FileFingerprint::from_path(&file).unwrap();
        assert_eq!(hash, Some(hash_file(&file).unwrap()), "{case}");
        assert!(hasher.too_new(), "{case}");
        assert!(!stamp_written_since(&first, start), "{case}");
        assert!(stamp_written_since(&second, start), "{case}");
        let guarded = hasher.take_guarded_inputs();
        let kept: Vec<_> = guarded.iter().map(|input| &input.fingerprint).collect();
        assert!(kept.contains(&&second), "{case}: {guarded:?}");
        assert!(kept.contains(&&first), "{case}: {guarded:?}");
        assert!(
            !FileHasher::guarded_inputs_unchanged_since_hash(&guarded),
            "{case}"
        );
        assert!(hasher.pending_memo.borrow().is_empty(), "{case}");
        hasher.flush_memo_as_if_settled();
        let memo = FileHashCache::Borrowed(&db);
        assert_eq!(memo.get(&first).unwrap(), None, "{case}");
        assert_eq!(memo.get(&second).unwrap(), None, "{case}");
    }
}

/// A file gone by the second stat counts as too new; the stamp from before
/// the read is reported and fails any later check.
#[test]
fn a_file_removed_after_its_read_counts_as_too_new() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input.rs");
    std::fs::write(&file, b"pub fn x() {}").unwrap();
    let mut hasher = FileHasher::new();
    hasher.arm_too_new_guard(1, 0);
    let before = ObservedFingerprint::from_path(&file).unwrap();
    assert!(!hasher.too_new());
    std::fs::remove_file(&file).unwrap();
    let (reported, unchanged) = hasher.restat_after_read(&file, before.clone(), true);
    assert!(!unchanged);
    assert!(hasher.too_new());
    assert_eq!(reported, before);
    assert!(!FileHasher::guarded_inputs_unchanged_since_hash(
        &vec![reported.clone()].into()
    ));
}

/// A file that is no key input, such as one a tree guard reads, is stat'ed
/// again after its read like a key input, but a write or removal between the
/// two stats only costs its memo row: the too-new guard stays quiet and no
/// guarded input is kept.
#[test]
fn an_unkeyed_file_moved_while_it_is_read_trips_nothing_and_leaves_no_row() {
    let small = 16;
    let large = usize::try_from(MIN_PERSISTED_HASH_BYTES).unwrap() + 16;
    for size in [small, large] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("asset.txt");
        std::fs::write(&file, vec![b'a'; size]).unwrap();
        let first = FileFingerprint::from_path(&file).unwrap();
        let db = rusqlite::Connection::open_in_memory().unwrap();
        ensure_file_hash_cache_schema(&db).unwrap();
        let mut hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
        hasher.arm_too_new_guard(1, 0);
        set_before_read(Some(Box::new(move |path: &Path| {
            std::fs::write(path, vec![b'b'; size + 1]).unwrap();
        })));
        let hash = hasher.hash_unkeyed(&file).unwrap();
        set_before_read(None);

        assert_eq!(hash, hash_file(&file).unwrap(), "size={size}");
        assert!(!hasher.too_new(), "size={size}");
        assert!(hasher.take_guarded_inputs().is_empty(), "size={size}");
        assert!(hasher.pending_memo.borrow().is_empty(), "size={size}");
        hasher.flush_memo_as_if_settled();
        let second = FileFingerprint::from_path(&file).unwrap();
        let memo = FileHashCache::Borrowed(&db);
        assert_eq!(memo.get(&first).unwrap(), None, "size={size}");
        assert_eq!(memo.get(&second).unwrap(), None, "size={size}");
    }

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("asset.txt");
    std::fs::write(&file, b"a").unwrap();
    let mut hasher = FileHasher::new();
    hasher.arm_too_new_guard(1, 0);
    let before = ObservedFingerprint::from_path(&file).unwrap();
    std::fs::remove_file(&file).unwrap();
    assert_eq!(
        hasher.restat_after_read(&file, before.clone(), false),
        (before, false)
    );
    assert!(!hasher.too_new());
    assert!(hasher.take_guarded_inputs().is_empty());
}

/// Each guarded input keeps the wall clock read before its stat, so a later
/// check can ask whether its stamp had settled by then.
#[test]
fn guarded_inputs_keep_when_they_were_observed() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input.rs");
    std::fs::write(&file, b"pub fn x() {}").unwrap();
    let db = dir.path().join("index.db");
    for mut hasher in [FileHasher::new(), FileHasher::persistent(&db)] {
        hasher.arm_too_new_guard(1, 0);
        let before = wall_clock_ns();
        hasher.hash(&file).unwrap();
        let after = wall_clock_ns();
        let [input] = hasher.take_guarded_inputs().files.try_into().unwrap();
        assert!((before..=after).contains(&input.observed_ns), "{input:?}");
        assert_eq!(
            input.fingerprint,
            FileFingerprint::from_path(&file).unwrap()
        );
    }
}

#[cfg(unix)]
#[test]
fn guarded_inputs_verify_despite_future_mtimes() {
    // The clock-domain case: the filesystem clock runs ahead of the host
    // (NFS skew, a fresh checkout stamped in the future), so the
    // wall-clock guard trips on files the build never touched. Identical
    // fingerprints before and after still prove nothing changed.
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input.rs");
    std::fs::write(&file, b"pub fn x() {}").unwrap();
    filetime::set_file_mtime(&file, filetime::FileTime::from_unix_time(2_000_000_000, 0)).unwrap();

    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let mut hasher = FileHasher::new();
    hasher.arm_too_new_guard(now_ns, 0);
    hasher.hash(&file).unwrap();
    assert!(
        hasher.too_new(),
        "a future mtime must still trip the wall-clock guard"
    );
    assert!(
        FileHasher::guarded_inputs_unchanged_since_hash(&hasher.take_guarded_inputs()),
        "untouched bytes verify despite the skewed clock"
    );
}

/// A root past the entry budget withholds the digest without reading a
/// file, and is remembered so the next unit does not walk it; a stale memo
/// counts the tree again.
#[test]
fn an_oversized_tree_is_counted_not_hashed_and_remembered() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let tree = dir.path().join("tree");
    std::fs::create_dir_all(tree.join("sub")).unwrap();
    for i in 0..4 {
        std::fs::write(tree.join("sub").join(format!("f{i}")), b"x").unwrap();
    }
    // Five entries: `sub` and its four files.
    let roots = || vec![TreeRoot::new(tree.clone(), b"workspace", &[])];
    let now = std::time::SystemTime::now();
    let hasher = FileHasher::new();

    assert!(tree_digest_memoised(roots(), &hasher, 4, &memo, now).is_none());
    assert_eq!(hasher.stats().bytes_hashed, 0, "no file is read");
    assert!(oversized_tree_marker(&memo, &tree, &[], 4).exists());
    assert!(
        tree_digest_memoised(roots(), &hasher, 5, &memo, now).is_some(),
        "the marker is per budget"
    );

    std::fs::remove_file(tree.join("sub").join("f3")).unwrap();
    assert!(
        tree_digest_memoised(roots(), &hasher, 4, &memo, now).is_none(),
        "remembered while fresh"
    );
    let half_an_hour = now + std::time::Duration::from_secs(30 * 60);
    assert!(
        tree_digest_memoised(roots(), &hasher, 4, &memo, half_an_hour).is_none(),
        "still remembered half an hour on"
    );
    let marked = std::fs::metadata(oversized_tree_marker(&memo, &tree, &[], 4))
        .and_then(|metadata| metadata.modified())
        .unwrap();
    assert!(
        tree_digest_memoised(roots(), &hasher, 4, &memo, marked + OVERSIZED_TREE_TTL).is_some(),
        "a marker exactly its lifetime old has expired"
    );
    let later = now + OVERSIZED_TREE_TTL + std::time::Duration::from_secs(1);
    assert_eq!(
        tree_digest_memoised(roots(), &hasher, 4, &memo, later),
        tree_digest_memoised(roots(), &hasher, 5, &memo, later),
        "a stale memo counts the tree again, and the digest does not depend on the budget"
    );
}

/// Roots that each fit but together run past the budget withhold the digest
/// without marking either, and are remembered together, so the next unit
/// does not walk them again. An excluded directory does not count.
#[test]
fn tree_budgets_add_up_across_roots_and_skip_exclusions() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let (first, second) = (dir.path().join("a"), dir.path().join("b"));
    for root in [&first, &second] {
        std::fs::create_dir_all(root).unwrap();
        for i in 0..3 {
            std::fs::write(root.join(format!("f{i}")), b"x").unwrap();
        }
    }
    std::fs::create_dir_all(first.join("target")).unwrap();
    for i in 0..10 {
        std::fs::write(first.join("target").join(format!("t{i}")), b"x").unwrap();
    }
    let hasher = FileHasher::new();
    let now = std::time::SystemTime::now();
    let skipped: &[&str] = &["target"];
    let roots = || {
        vec![
            TreeRoot::new(first.clone(), b"workspace", skipped),
            TreeRoot::new(second.clone(), b"out_dir", &[]),
        ]
    };
    assert!(tree_digest_memoised(roots(), &hasher, 5, &memo, now).is_none());
    assert!(!oversized_tree_marker(&memo, &first, &[], 5).exists());
    assert!(!oversized_tree_marker(&memo, &second, &[], 5).exists());
    assert!(tree_digest_memoised(roots(), &hasher, 6, &memo, now).is_some());

    std::fs::remove_file(second.join("f2")).unwrap();
    assert!(
        tree_digest_memoised(roots(), &hasher, 5, &memo, now).is_none(),
        "remembered together while fresh"
    );
    let first_alone = vec![TreeRoot::new(first.clone(), b"workspace", skipped)];
    assert!(
        tree_digest_memoised(first_alone, &hasher, 5, &memo, now).is_some(),
        "the first root alone is not remembered"
    );
    let later = now + OVERSIZED_TREE_TTL + std::time::Duration::from_secs(1);
    assert!(
        tree_digest_memoised(roots(), &hasher, 5, &memo, later).is_some(),
        "a stale marker counts the roots again"
    );
}

/// Kache's cache and runtime directories inside a guarded tree, as GitLab CI
/// requires of cached paths, are left out: the build writes to them while a
/// unit compiles, and a large store would run the walk past its budget. A
/// directory given through another spelling is found by its resolved path.
#[test]
fn kaches_own_directories_are_left_out_of_a_guarded_tree() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let root = dir.path().join("w");
    let cache = root.join(".cache/kache");
    let runtime = root.join("run");
    write_file(&root.join("kt/src/lib.rs"), "");
    write_file(&cache.join("index.db"), "a");
    write_file(&runtime.join("events.jsonl"), "");
    let roots = || vec![TreeRoot::new(root.clone(), b"workspace", &[])];
    let now = std::time::SystemTime::now();
    let guard_with = |hasher: &FileHasher<'_>| {
        tree_guard_of(hasher, || {
            // `kt`, `kt/src`, `kt/src/lib.rs` and `.cache`.
            tree_digest_memoised(roots(), hasher, 4, &memo, now)
        })
    };
    let hasher = FileHasher::new().with_own_dirs([cache.clone(), runtime.clone()]);
    let taken = guard_with(&hasher).expect("the cache does not count toward the budget");
    write_file(&cache.join("index.db"), "ab");
    write_file(&cache.join("blobs/x"), "x");
    write_file(&runtime.join("events.jsonl"), "{}\n");
    assert!(taken.held(), "the store and the event log moved");
    assert_eq!(
        guard_with(&hasher).map(|guard| guard.digest),
        Some(taken.digest.clone())
    );
    #[cfg(unix)]
    {
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&root, &link).unwrap();
        let linked = FileHasher::new().with_own_dirs(crate::build_script_inputs::excluded_roots(
            None,
            [
                link.join(".cache/kache").as_path(),
                link.join("run").as_path(),
            ],
        ));
        assert_eq!(
            guard_with(&linked).map(|guard| guard.digest),
            Some(taken.digest.clone()),
            "the directories given through a link"
        );
    }
    write_file(&root.join("kt/src/lib.rs"), "pub fn a() {}\n");
    assert!(!taken.held(), "the workspace itself still counts");
    assert!(
        guard_with(&FileHasher::new()).is_none(),
        "counted, the cache runs the walk past its budget"
    );
}

/// A settled tree's digest is memoised under its stamp, and the next unit
/// reads no file. A tree written just now is not memoised, a changed tree is
/// read again, and a memo that does not hold a digest is ignored.
#[test]
fn a_settled_tree_digest_is_memoised_under_its_stamp() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let tree = dir.path().join("tree");
    write_file(&tree.join("src/lib.rs"), "pub fn a() {}\n");
    #[cfg(unix)]
    std::os::unix::fs::symlink("src/lib.rs", tree.join("lib.rs")).unwrap();
    let roots = || vec![TreeRoot::new(tree.clone(), b"workspace", &[])];
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    // The digest, and how many files were read for it.
    let digest_at = |now: std::time::SystemTime| {
        let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
        let digest = tree_digest_memoised(roots(), &hasher, 10, &memo, now);
        (digest, hasher.stats().cache_misses)
    };
    let now = std::time::SystemTime::now();
    let settled = now + crate::tree_stamp::TreeStamp::SETTLE;

    let (fresh, read) = digest_at(now);
    let fresh = fresh.expect("a symlink counts by its text");
    assert_eq!(read, 1);
    let file = tree_digest_memo(&memo, &roots()[0]);
    assert!(!file.exists(), "a tree written just now is not memoised");
    assert_eq!(digest_at(settled), (Some(fresh.clone()), 1));
    assert_eq!(
        digest_at(settled),
        (Some(fresh.clone()), 0),
        "the memo answers"
    );

    let recorded = std::fs::read_to_string(&file).unwrap();
    let (stamp, _) = recorded.split_once('\n').unwrap();
    for (digest, why) in [("g".repeat(64), "not hex"), ("a".repeat(63), "too short")] {
        std::fs::write(&file, format!("{stamp}\n{digest}")).unwrap();
        assert_eq!(digest_at(settled), (Some(fresh.clone()), 1), "{why}");
    }
    let trusted = "a".repeat(64);
    std::fs::write(&file, format!("{stamp}\n{trusted}")).unwrap();
    assert_eq!(
        digest_at(settled),
        (Some(trusted), 0),
        "trusted under its stamp"
    );

    write_file(&tree.join("src/new.rs"), "");
    let (changed, read) = digest_at(settled + crate::tree_stamp::TreeStamp::SETTLE);
    assert!(changed.is_some_and(|changed| changed != fresh));
    assert_eq!(read, 2);
}

/// Each root is memoised alone. Once the workspace is, a unit with an
/// `OUT_DIR` reads only that `OUT_DIR`, and an `OUT_DIR` written again in a new
/// target directory is read again alone. The guard walks both roots.
#[test]
fn each_root_of_a_tree_digest_is_memoised_alone() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let (workspace, out) = (dir.path().join("w"), dir.path().join("out"));
    write_file(&workspace.join("Cargo.toml"), "[workspace]\n");
    let source = workspace.join("kt/src/lib.rs");
    write_file(&source, "pub fn a() {}\n");
    // Same-size edits must move the stamp even on coarse filesystem clocks.
    filetime::set_file_mtime(
        &source,
        filetime::FileTime::from_unix_time(1_000_000_000, 0),
    )
    .unwrap();
    write_file(&out.join("gen.rs"), "// gen\n");
    // Recreating a file can reuse its inode and coarse times. Give the two
    // identical files distinct mtimes so the OUT_DIR entry stamp must move.
    filetime::set_file_mtime(
        out.join("gen.rs"),
        filetime::FileTime::from_unix_time(1_000_000_000, 0),
    )
    .unwrap();
    let roots = |with_out: bool| {
        let mut roots = vec![TreeRoot::new(workspace.clone(), b"workspace", &[])];
        if with_out {
            roots.push(TreeRoot::new(out.clone(), b"out_dir", &[]));
        }
        roots
    };
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    // The guard, and how many files were read for it.
    let guard = |with_out| {
        let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
        let settled = std::time::SystemTime::now() + crate::tree_stamp::TreeStamp::SETTLE;
        let guard = tree_guard_of(&hasher, || {
            tree_digest_memoised(roots(with_out), &hasher, 10, &memo, settled)
        })
        .unwrap();
        (guard, hasher.stats().cache_misses)
    };
    let (alone, read) = guard(false);
    assert_eq!(read, 2);
    let (taken, read) = guard(true);
    assert_eq!(read, 1, "the OUT_DIR alone");
    assert_ne!(taken.digest, alone.digest);

    std::fs::remove_dir_all(&out).unwrap();
    write_file(&out.join("gen.rs"), "// gen\n");
    filetime::set_file_mtime(
        out.join("gen.rs"),
        filetime::FileTime::from_unix_time(1_000_000_010, 0),
    )
    .unwrap();
    let (again, read) = guard(true);
    assert_eq!((again.digest.as_str(), read), (taken.digest.as_str(), 1));
    assert_eq!(guard(true).1, 0);
    assert!(!taken.held(), "the OUT_DIR moved");
    assert!(again.held());
    write_file(&source, "pub fn b() {}\n");
    filetime::set_file_mtime(
        &source,
        filetime::FileTime::from_unix_time(1_000_000_001, 0),
    )
    .unwrap();
    assert!(!again.held(), "the workspace moved");
}

/// On Unix a memo answers while every entry has the stamp it was recorded
/// under. A new target directory moves only the root's own times, and
/// changes nothing the digest reads; a guard taken before still holds, as
/// the walk leaves the target directory out.
#[cfg(unix)]
#[test]
fn a_tree_memo_outlives_a_new_target_directory() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let root = dir.path().join("w");
    write_file(&root.join("kt/src/lib.rs"), "");
    write_file(&root.join("target/debug/a"), "");
    filetime::set_file_mtime(&root, filetime::FileTime::from_unix_time(1_000_000_000, 0)).unwrap();
    let skipped: &[&str] = &["target"];
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    // The guard, and how many files were read for it.
    let guard = || {
        let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
        let settled = std::time::SystemTime::now() + crate::tree_stamp::TreeStamp::SETTLE;
        let roots = vec![TreeRoot::new(root.clone(), b"workspace", skipped)];
        let guard = tree_guard_of(&hasher, || {
            tree_digest_memoised(roots, &hasher, 10, &memo, settled)
        })
        .unwrap();
        (guard, hasher.stats().cache_misses)
    };
    let (taken, read) = guard();
    assert_eq!(read, 1);
    // Keep the old inode allocated until both stamps have been compared.
    std::fs::rename(root.join("target"), dir.path().join("previous")).unwrap();
    write_file(&root.join("target/debug/b"), "");
    let (again, read) = guard();
    assert_eq!((again.digest.as_str(), read), (taken.digest.as_str(), 0));
    assert!(taken.held(), "the walk leaves the target directory out");
    assert!(again.held());
}

/// A file directly under the root, put back with other bytes of the same
/// size and its old times, is read again. Where an entry's stamp has no inode
/// or change time, only the root's own times show it: NTFS gives a name
/// recreated within 15 s its old creation time.
#[test]
fn a_file_put_back_under_the_root_with_its_old_times_is_read_again() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let root = dir.path().join("w");
    let file = root.join("schema.sql");
    write_file(&file, "a");
    let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000_000);
    filetime::set_file_mtime(&file, filetime::FileTime::from_system_time(old)).unwrap();
    filetime::set_file_mtime(&root, filetime::FileTime::from_system_time(old)).unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    // The digest, and how many files were read for it.
    let digest = || {
        let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
        let settled = std::time::SystemTime::now() + crate::tree_stamp::TreeStamp::SETTLE;
        let roots = vec![TreeRoot::new(root.clone(), b"workspace", &[])];
        let digest = tree_digest_memoised(roots, &hasher, 10, &memo, settled).unwrap();
        (digest, hasher.stats().cache_misses)
    };
    let (taken, read) = digest();
    assert_eq!(read, 1);
    assert_eq!(digest(), (taken.clone(), 0), "the memo answers");

    #[cfg(windows)]
    let created = std::fs::metadata(&file).unwrap().created().unwrap();
    // Past any timestamp tick, so the file put back gets a new change time.
    std::thread::sleep(std::time::Duration::from_millis(50));
    std::fs::remove_file(&file).unwrap();
    write_file(&file, "b");
    let times = std::fs::FileTimes::new().set_modified(old);
    // The creation time NTFS gives back within 15 s.
    #[cfg(windows)]
    let times = std::os::windows::fs::FileTimesExt::set_created(times, created);
    std::fs::File::options()
        .write(true)
        .open(&file)
        .and_then(|file| file.set_times(times))
        .unwrap();
    let (again, read) = digest();
    assert_eq!(read, 1);
    assert_ne!(again, taken);
}

/// One root's digest is the one 1.0 records, so 1.0 records of such units
/// still match. The digest of several roots folds the digest of each, so that
/// each root can be memoised alone.
#[test]
fn a_tree_digest_of_several_roots_folds_the_digest_of_each() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let (package, out) = (dir.path().join("p"), dir.path().join("out"));
    write_file(&package.join("lib.rs"), "pub fn a() {}\n");
    write_file(&out.join("gen.rs"), "");
    let hasher = FileHasher::new();
    let now = std::time::SystemTime::now();
    let digest = |roots| tree_digest_memoised(roots, &hasher, 10, &memo, now).unwrap();
    let fold = |version: &[u8], fields: &[(&[u8], &[u8])]| {
        let mut hasher = blake3::Hasher::new();
        hasher.update(version);
        for (label, value) in fields {
            fold_field(&mut hasher, label, value);
        }
        hasher.finalize().to_hex().to_string()
    };
    let package_root = || TreeRoot::new(package.clone(), b"manifest_dir", &[]);
    let out_root = || TreeRoot::new(out.clone(), b"out_dir", &[]);

    let package_digest = digest(vec![package_root()]);
    let content = blake3::hash(b"pub fn a() {}\n").to_hex();
    let fields: [(&[u8], &[u8]); 3] = [
        (b"root:", b"manifest_dir"),
        (b"path:", b"lib.rs"),
        (b"file:", content.as_bytes()),
    ];
    assert_eq!(package_digest, fold(b"kache-crate-tree-v1\n", &fields));
    let out_digest = digest(vec![out_root()]);
    let fields: [(&[u8], &[u8]); 2] = [
        (b"digest:", package_digest.as_bytes()),
        (b"digest:", out_digest.as_bytes()),
    ];
    assert_eq!(
        digest(vec![package_root(), out_root()]),
        fold(b"kache-crate-tree-roots-v1\n", &fields)
    );
}

/// A root read after the stamps may spend only what the other roots leave of
/// the budget, so one that grew in the meantime gives no digest.
#[test]
fn a_root_read_after_the_stamps_spends_what_the_others_leave() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let (first, second) = (dir.path().join("a"), dir.path().join("b"));
    write_file(&first.join("f"), "");
    write_file(&second.join("g"), "");
    let roots = || {
        vec![
            TreeRoot::new(first.clone(), b"workspace", &[]),
            TreeRoot::new(second.clone(), b"out_dir", &[]),
        ]
    };
    let hasher = FileHasher::new();
    let settled = std::time::SystemTime::now() + crate::tree_stamp::TreeStamp::SETTLE;
    // `first` is walked again before its digest is memoised, after both
    // stamps and before `second` is read: `second` grows then.
    let (watched, grown) = (first.clone(), second.join("h"));
    let mut walks = 0;
    set_before_stamp(Some(Box::new(move |path: &Path| {
        if path == watched {
            walks += 1;
            if walks == 2 {
                std::fs::write(&grown, "").unwrap();
            }
        }
    })));
    let digest = tree_digest_memoised(roots(), &hasher, 2, &memo, settled);
    set_before_stamp(None);
    assert_eq!(digest, None);
    assert!(tree_digest_memoised(roots(), &hasher, 3, &memo, settled).is_some());
}

/// Gives a path its mode back when a test ends, so its directory can be
/// removed.
#[cfg(unix)]
struct Mode(PathBuf, u32);

#[cfg(unix)]
impl Mode {
    fn set(path: PathBuf, mode: u32, restored: u32) -> Self {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        Self(path, restored)
    }
}

#[cfg(unix)]
impl Drop for Mode {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(self.1));
    }
}

/// What the tree guard cannot read counts as unreadable instead of
/// withholding the digest: a proc macro the build starts cannot read it
/// either. A directory it cannot list stays in the memo, as the stamp walk
/// could not list it either and the stamp changes once it can. A file it
/// cannot read keeps the digest out, since only a change time would show the
/// file becoming readable.
#[cfg(unix)]
#[test]
fn what_the_tree_guard_cannot_read_counts_as_unreadable() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let tree = dir.path().join("tree");
    write_file(&tree.join("src/lib.rs"), "");
    write_file(&tree.join("pgdata/PG_VERSION"), "16");
    write_file(&tree.join("secret.env"), "A=1");
    let _pgdata = Mode(tree.join("pgdata"), 0o755);
    let _secret = Mode(tree.join("secret.env"), 0o644);
    let mode = |path: &str, mode| {
        std::fs::set_permissions(tree.join(path), std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let roots = || vec![TreeRoot::new(tree.clone(), b"workspace", &[])];
    let hasher = FileHasher::new();
    let settled = || std::time::SystemTime::now() + crate::tree_stamp::TreeStamp::SETTLE * 2;
    let digest = || tree_digest_memoised(roots(), &hasher, 10, &memo, settled());
    let readable = digest().unwrap();
    let file = tree_digest_memo(&memo, &roots()[0]);

    mode("pgdata", 0o000);
    if std::fs::read_dir(tree.join("pgdata")).is_ok() {
        eprintln!("skipped: this user reads past permissions");
        return;
    }
    let _ = std::fs::remove_file(&file);
    let unlisted = digest().expect("a directory it cannot list");
    assert_ne!(unlisted, readable);
    assert!(file.exists(), "memoised: the stamp walk could not list it");
    mode("pgdata", 0o755);
    assert_eq!(digest().as_ref(), Some(&readable));

    mode("secret.env", 0o000);
    let _ = std::fs::remove_file(&file);
    let unread = digest().expect("a file it cannot read");
    assert_ne!(unread, readable);
    assert!(!file.exists(), "not memoised");
    mode("secret.env", 0o644);
    assert_eq!(digest(), Some(readable));
}

/// Below the root, a directory the fold cannot list counts as unreadable.
/// A root it cannot list gives no digest: nothing of the tree was read. The
/// stamp walk refuses such a root first, so the fold meets one only when
/// the root goes away between the two.
#[test]
fn a_root_the_tree_fold_cannot_list_gives_no_digest() {
    let dir = tempfile::tempdir().unwrap();
    let gone = dir.path().join("gone");
    let hasher = FileHasher::new();
    let fold = |root: &Path| {
        let mut budget = 10;
        let mut digest = blake3::Hasher::new();
        crate_tree_fold(
            root,
            &gone,
            GuardSkips {
                paths: &[],
                dir_names: &[],
            },
            false,
            &GuardFileHashes {
                hasher: &hasher,
                memoised: HashMap::new(),
            },
            &mut digest,
            &mut budget,
        )
    };
    let unlisted = Unread {
        entries: 1,
        files: 0,
    };
    assert_eq!(
        fold(dir.path()),
        Some(unlisted),
        "a directory below the root"
    );
    assert_eq!(fold(&gone), None, "the root");
}

/// The content fold counts the directories it cannot list and the entries it
/// cannot stat as the stamp walk does, at any depth. The files it cannot
/// read it counts apart: a stamp walk opens none.
#[cfg(unix)]
#[test]
fn the_tree_fold_counts_what_it_cannot_read_as_the_stamp_walk_does() {
    let dir = tempfile::tempdir().unwrap();
    let tree = dir.path().join("tree");
    write_file(&tree.join("src/lib.rs"), "");
    write_file(&tree.join("deep/unlisted/a"), "");
    write_file(&tree.join("deep/listed/a"), "");
    write_file(&tree.join("deep/listed/b"), "");
    write_file(&tree.join("deep/secret.env"), "A=1");
    let _unlisted = Mode::set(tree.join("deep/unlisted"), 0o000, 0o755);
    // Listed, but its entries cannot be stat'ed.
    let _listed = Mode::set(tree.join("deep/listed"), 0o444, 0o755);
    let _secret = Mode::set(tree.join("deep/secret.env"), 0o000, 0o644);
    if std::fs::read_dir(tree.join("deep/unlisted")).is_ok() {
        eprintln!("skipped: this user reads past permissions");
        return;
    }
    let root = TreeRoot::new(tree.clone(), b"workspace", &[]);
    let stamp = stamp_root(&root.walked(), 20).unwrap();
    let hasher = FileHasher::new();
    let mut budget = 20;
    let unread = crate_tree_fold(
        &tree,
        &tree,
        GuardSkips {
            paths: &[],
            dir_names: &[],
        },
        false,
        &GuardFileHashes {
            hasher: &hasher,
            memoised: HashMap::new(),
        },
        &mut blake3::Hasher::new(),
        &mut budget,
    );
    let expected = Unread {
        entries: 3,
        files: 1,
    };
    assert_eq!(unread, Some(expected), "`unlisted` and what `listed` holds");
    assert_eq!(stamp.unreadable, 3);
}

/// A failure the content fold alone met keeps its digest out of the memo:
/// the stamp walks before and after it read that entry, so the stamp cannot
/// show it. Here the root is a link that names another directory while the
/// fold stats `src/m.txt`. That directory holds the same two other files and
/// no `m.txt`, and the tree itself is never touched.
#[cfg(unix)]
#[test]
fn a_failure_only_the_tree_fold_met_keeps_its_digest_out_of_the_memo() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let (real, other) = (dir.path().join("real"), dir.path().join("other"));
    let tree = dir.path().join("tree");
    for name in ["a.txt", "m.txt", "z.txt"] {
        write_file(&real.join("src").join(name), name);
    }
    std::fs::create_dir_all(other.join("src")).unwrap();
    for name in ["src/a.txt", "src/z.txt"] {
        std::fs::hard_link(real.join(name), other.join(name)).unwrap();
    }
    let point_at = {
        let tree = tree.clone();
        move |target: &Path| {
            let _ = std::fs::remove_file(&tree);
            std::os::unix::fs::symlink(target, &tree).unwrap();
        }
    };
    point_at(&real);
    let roots = || vec![TreeRoot::new(tree.clone(), b"workspace", &[])];
    let file = tree_digest_memo(&memo, &roots()[0]);
    let stamp = || stamp_root(&roots()[0].walked(), 10).unwrap().digest;
    let stamped = stamp();
    // Only a hasher with a memo reads through the hook.
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    let settled = std::time::SystemTime::now() + crate::tree_stamp::TreeStamp::SETTLE * 2;

    // From the read of `a.txt` to the read of `z.txt`.
    let elsewhere = {
        let (real, other, point_at) = (real.clone(), other.clone(), point_at.clone());
        move |path: &Path| {
            point_at(if path.ends_with("a.txt") {
                &other
            } else {
                &real
            })
        }
    };
    set_before_read(Some(Box::new(elsewhere)));
    let digest = tree_digest_memoised(roots(), &hasher, 10, &memo, settled);
    set_before_read(None);
    assert!(digest.is_some(), "the unit still has its digest");
    assert_eq!(hasher.stats().cache_misses, 2, "both other files were read");
    assert_eq!(stamp(), stamped, "and the tree kept its stamp");
    assert!(!file.exists(), "the stamp walk had read `m.txt`");

    assert_ne!(
        tree_digest_memoised(roots(), &hasher, 10, &memo, settled),
        digest
    );
    assert!(file.exists(), "every entry read");
}

/// A digest is memoised only while the tree still has the stamp it had
/// before its files were read. A name that came and went directly under the
/// root meanwhile leaves every entry as it was, and moves the root's times.
#[test]
fn a_tree_that_moved_while_it_was_read_is_not_memoised() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let tree = dir.path().join("tree");
    write_file(&tree.join("a.txt"), "a");
    let old = filetime::FileTime::from_unix_time(1_000_000_000, 0);
    filetime::set_file_mtime(tree.join("a.txt"), old).unwrap();
    filetime::set_file_mtime(&tree, old).unwrap();
    let root = TreeRoot::new(tree.clone(), b"workspace", &[]);
    let file = tree_digest_memo(&memo, &root);
    let walked = |root: &TreeRoot<'_>| {
        let walked = root.walked();
        let stamp = stamp_root(&walked, 10).unwrap();
        let walk = GuardWalk {
            root: walked,
            max_entries: 10,
            stamp: stamp.clone(),
        };
        (walk, stamp)
    };
    let digest = "d".repeat(64);
    let now = std::time::SystemTime::now();

    let (walk, stamp) = walked(&root);
    write_file(&tree.join("transient.txt"), "t");
    std::fs::remove_file(tree.join("transient.txt")).unwrap();
    memoise_tree_digest(&file, &walk, &stamp, &digest, now);
    assert!(
        !file.exists(),
        "a name came and went while the files were read"
    );

    let (walk, stamp) = walked(&root);
    let settled = std::time::SystemTime::now() + crate::tree_stamp::TreeStamp::SETTLE;
    memoise_tree_digest(&file, &walk, &stamp, &digest, settled);
    assert_eq!(
        crate::tree_stamp::memoised_digest(&file, stamp.memo_key()),
        Some(digest)
    );
}

/// A guard's check asks for the walk a unit stamping the root asks for, so
/// the two share walks: behind a walk that is under way, both wait for the
/// next one.
#[test]
fn a_guard_check_and_a_unit_wait_for_the_same_stamp_walk() {
    let patience = std::time::Duration::from_secs(10);
    let dir = tempfile::tempdir().unwrap();
    write_file(&dir.path().join("src/lib.rs"), "");
    let root = TreeRoot::new(dir.path().to_path_buf(), b"workspace", &[]).walked();
    let guard = GuardWalk {
        root: root.clone(),
        max_entries: 10,
        stamp: stamp_root(&root, 10).unwrap(),
    };
    let key = (root.clone(), 10);
    let (walking, wait_walking) = std::sync::mpsc::channel();
    let (release, wait_release) = std::sync::mpsc::channel::<()>();
    // A walk of the root, held under way until it is released or the test
    // has failed.
    let held = std::thread::spawn({
        let (key, root) = (key.clone(), root.clone());
        move || {
            STAMP_WALKS.run(&key, || {
                walking.send(()).unwrap();
                let _ = wait_release.recv();
                walk_one_root(&root, 10)
            })
        }
    });
    wait_walking
        .recv_timeout(patience)
        .expect("the walk starts");
    let (answered, wait_answered) = std::sync::mpsc::channel();
    std::thread::spawn({
        let answered = answered.clone();
        move || answered.send(guard.holds())
    });
    std::thread::spawn({
        let root = root.clone();
        move || answered.send(stamp_roots(&[root], 10).is_ok())
    });
    let deadline = std::time::Instant::now() + patience;
    while STAMP_WALKS.parked(&key) != 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "the check and the unit never waited for one walk"
        );
        std::thread::yield_now();
    }
    release.send(()).unwrap();
    for _ in 0..2 {
        assert_eq!(wait_answered.recv_timeout(patience), Ok(true));
    }
    assert!(held.join().unwrap().is_ok());
}

/// What a [`tree_unit`] gave: its digest, and how many files it read.
#[cfg(unix)]
struct TreeUnit(std::sync::mpsc::Receiver<(Option<String>, u64)>);

#[cfg(unix)]
impl TreeUnit {
    /// A timeout, not a join: a unit left waiting on a fold must fail the
    /// test, not hang it.
    fn finish(self) -> (Option<String>, u64) {
        self.0
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the unit was left waiting")
    }
}

/// One unit's digest of `tree`, taken on its own thread with its own memo
/// database, and how many files it read for it. A unit given `hold` says
/// when its fold is about to read its first file, and waits there until it
/// is released.
///
/// Unix only, as are the tests that use it: elsewhere the guard does not
/// read every file through the hook this holds a fold with.
#[cfg(unix)]
fn tree_unit(
    tree: &Path,
    memo: &Path,
    now: std::time::SystemTime,
    hold: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
) -> TreeUnit {
    let (tree, memo) = (tree.to_path_buf(), memo.to_path_buf());
    let (finished, wait_finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        ensure_file_hash_cache_schema(&db).unwrap();
        let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
        let mut hold = hold;
        set_before_read(Some(Box::new(move |_| {
            if let Some((reading, release)) = hold.take() {
                reading.send(()).unwrap();
                release.recv().unwrap();
            }
        })));
        let roots = vec![TreeRoot::new(tree, b"workspace", &[])];
        let digest = tree_digest_memoised(roots, &hasher, 10, &memo, now);
        set_before_read(None);
        finished.send((digest, hasher.stats().cache_misses))
    });
    TreeUnit(wait_finished)
}

/// Wait until `units` units are in one fold of `tree`: the unit reading it
/// and the units waiting for that.
#[cfg(unix)]
fn wait_for_units_in_one_fold(tree: &Path, memo: &Path, units: usize) {
    let root = TreeRoot::new(tree.to_path_buf(), b"workspace", &[]);
    let stamp = stamp_root(&root.walked(), 10).unwrap();
    let fold = (
        tree_digest_memo(memo, &root),
        stamp.memo_key().to_owned(),
        10,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while TREE_FOLDS.callers(&fold) != units {
        assert!(
            std::time::Instant::now() < deadline,
            "the units never met in one fold"
        );
        std::thread::yield_now();
    }
}

/// A unit that reads `tree` and is held at its first file, and the channels
/// that say it got there and release it.
#[cfg(unix)]
fn held_tree_unit(
    tree: &Path,
    memo: &Path,
    now: std::time::SystemTime,
) -> (TreeUnit, std::sync::mpsc::Sender<()>) {
    let (reading, wait_reading) = std::sync::mpsc::channel();
    let (release, wait_release) = std::sync::mpsc::channel();
    let unit = tree_unit(tree, memo, now, Some((reading, wait_release)));
    wait_reading
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the unit reads the tree");
    (unit, release)
}

/// Units of one workspace that miss the tree memo together share one fold: a
/// unit that arrives while another reads the tree waits for it, and takes
/// the digest the memo recorded without reading a file.
#[cfg(unix)]
#[test]
fn units_that_miss_a_settled_tree_together_share_one_fold() {
    let dir = tempfile::tempdir().unwrap();
    let (memo, tree) = (dir.path().join("memo"), dir.path().join("tree"));
    write_file(&tree.join("src/lib.rs"), "pub fn a() {}\n");
    let settled = std::time::SystemTime::now() + crate::tree_stamp::TreeStamp::SETTLE;

    let (reader, release) = held_tree_unit(&tree, &memo, settled);
    let waiter = tree_unit(&tree, &memo, settled, None);
    wait_for_units_in_one_fold(&tree, &memo, 2);
    release.send(()).unwrap();

    let (digest, read) = reader.finish();
    assert!(digest.is_some());
    assert_eq!(read, 1);
    assert_eq!(waiter.finish(), (digest, 0), "took the fold under way");
}

/// A fold of a tree that moved while it was read is the reading unit's
/// alone. A name that came and went directly under the root leaves every
/// entry as it was, so a unit that stamps the tree afterwards waits on that
/// fold. The memo refuses its digest, and the unit reads the tree itself.
#[cfg(unix)]
#[test]
fn a_unit_reads_a_tree_itself_when_it_moved_under_the_fold_it_waited_for() {
    let dir = tempfile::tempdir().unwrap();
    let (memo, tree) = (dir.path().join("memo"), dir.path().join("tree"));
    write_file(&tree.join("a.txt"), "a");
    let old = filetime::FileTime::from_unix_time(1_000_000_000, 0);
    filetime::set_file_mtime(tree.join("a.txt"), old).unwrap();
    filetime::set_file_mtime(&tree, old).unwrap();
    // Settled for the unit that stamps the root after the name went, too.
    let settled = std::time::SystemTime::now() + std::time::Duration::from_secs(60);

    let (reader, release) = held_tree_unit(&tree, &memo, settled);
    write_file(&tree.join("transient.txt"), "t");
    std::fs::remove_file(tree.join("transient.txt")).unwrap();
    let waiter = tree_unit(&tree, &memo, settled, None);
    wait_for_units_in_one_fold(&tree, &memo, 2);
    release.send(()).unwrap();

    let (digest, _) = reader.finish();
    assert!(digest.is_some());
    assert_eq!(waiter.finish(), (digest, 1), "the same bytes, read again");
}

/// A fold that could not read a file is its unit's alone too: only a change
/// time would show the file becoming readable, so the memo refuses the
/// digest, and a unit that waited on the fold reads the tree itself.
#[cfg(unix)]
#[test]
fn a_unit_reads_a_tree_itself_when_the_fold_it_waited_for_could_not_read_a_file() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let (memo, tree) = (dir.path().join("memo"), dir.path().join("tree"));
    write_file(&tree.join("a.txt"), "a");
    let secret = tree.join("secret.env");
    write_file(&secret, "A=1");
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read(&secret).is_ok() {
        eprintln!("skipped: this user reads past permissions");
        return;
    }
    let settled = std::time::SystemTime::now() + crate::tree_stamp::TreeStamp::SETTLE;

    let (reader, release) = held_tree_unit(&tree, &memo, settled);
    let waiter = tree_unit(&tree, &memo, settled, None);
    wait_for_units_in_one_fold(&tree, &memo, 2);
    release.send(()).unwrap();

    let (digest, read) = reader.finish();
    assert!(digest.is_some());
    assert_eq!(read, 1, "all but the file it cannot read");
    assert_eq!(
        waiter.finish(),
        (digest, 1),
        "the same marker, from its own read"
    );
}

/// A guard holds while the trees it read keep their stamps. A file removed
/// and put back with the same bytes and times leaves the digest as it was,
/// not the stamp: the file has a new inode and change time.
#[test]
fn a_tree_guard_holds_until_its_tree_moves() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("memo");
    let tree = dir.path().join("tree");
    let file = tree.join("a.txt");
    write_file(&file, "a");
    let old = filetime::FileTime::from_unix_time(1_000_000_000, 0);
    filetime::set_file_mtime(&file, old).unwrap();
    // Past any timestamp tick, so the file put back below gets a new one.
    std::thread::sleep(std::time::Duration::from_millis(50));
    let hasher = FileHasher::new();
    let guard = || {
        tree_guard_of(&hasher, || {
            let roots = vec![TreeRoot::new(tree.clone(), b"workspace", &[])];
            tree_digest_memoised(roots, &hasher, 10, &memo, std::time::SystemTime::now())
        })
        .unwrap()
    };
    let taken = guard();
    assert!(taken.held());
    write_file(&dir.path().join("elsewhere.txt"), "");
    assert!(taken.held(), "outside the tree");

    std::fs::remove_file(&file).unwrap();
    assert!(!taken.held(), "a file removed");
    write_file(&file, "a");
    filetime::set_file_mtime(&file, old).unwrap();
    assert_eq!(guard().digest, taken.digest, "the same bytes");
    #[cfg(unix)]
    assert!(!taken.held(), "put back with the same bytes and times");
    assert!(guard().held());
    let unwalked = TreeGuard {
        digest: taken.digest,
        walks: Vec::new(),
    };
    assert!(!unwalked.held(), "nothing to walk again");
}

/// A file a tree guard reads is not a key input: a save anywhere in the
/// workspace while a unit builds must not keep that unit out of the store.
#[test]
fn a_tree_file_never_trips_the_too_new_guard() {
    let dir = tempfile::tempdir().unwrap();
    let tree = dir.path().join("tree");
    let file = tree.join("f");
    write_file(&file, "x");
    filetime::set_file_mtime(&file, filetime::FileTime::from_unix_time(2_000_000_000, 0)).unwrap();
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    for cached in [false, true] {
        let mut hasher = if cached {
            FileHasher::from_cache(FileHashCache::Borrowed(&db))
        } else {
            FileHasher::new()
        };
        hasher.arm_too_new_guard(now_ns, 0);
        let roots = vec![TreeRoot::new(tree.clone(), b"workspace", &[])];
        let memo = dir.path().join("memo");
        let now = std::time::SystemTime::now();
        assert!(tree_digest_memoised(roots, &hasher, 10, &memo, now).is_some());
        assert!(!hasher.too_new(), "cached={cached}");
        assert!(hasher.take_guarded_inputs().is_empty(), "cached={cached}");
        hasher.hash(&file).unwrap();
        assert!(
            hasher.too_new(),
            "a key input still trips it, cached={cached}"
        );
    }
}

#[test]
fn guard_stamp_collection_respects_kinds_exclusions_and_build_tags() {
    let dir = tempfile::tempdir().unwrap();
    write_file(&dir.path().join("small.txt"), "kept");
    write_file(&dir.path().join("excluded/hidden.txt"), "excluded");
    write_file(&dir.path().join("build/hidden.txt"), "build output");
    write_file(
        &dir.path().join("build/CACHEDIR.TAG"),
        "Signature: 8a477f597d28d172789f06886806bc55\n# This file is a cache directory tag created by cargo.\n",
    );
    std::fs::write(dir.path().join("large.txt"), vec![0; 64 << 10]).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("small.txt", dir.path().join("link.txt")).unwrap();
    let root = TreeRoot::new(dir.path().to_path_buf(), b"workspace", &["excluded"])
        .skipping_build_dirs()
        .walked();
    let stamped = stamp_roots(std::slice::from_ref(&root), 20)
        .unwrap()
        .pop()
        .unwrap();
    let mut collected: Vec<_> = stamped
        .small_files
        .iter()
        .map(|fp| {
            Path::new(&fp.path)
                .strip_prefix(dir.path())
                .unwrap()
                .to_path_buf()
        })
        .collect();
    collected.sort();
    if cfg!(unix) {
        assert_eq!(
            collected,
            [
                PathBuf::from("build/CACHEDIR.TAG"),
                PathBuf::from("small.txt")
            ]
        );
    } else {
        assert!(collected.is_empty());
    }
    assert!(matches!(
        stamp_roots(&[root], 1),
        Err(StampRefusal::TooLarge(0))
    ));
}

#[cfg(unix)]
#[test]
fn guard_files_without_a_cache_do_not_queue_memo_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.txt");
    write_file(&path, "input");
    let hasher = FileHasher::new();
    assert_eq!(
        hasher.guard_file_hash(&path, &HashMap::new()).unwrap(),
        hash_file(&path).unwrap()
    );
    assert!(hasher.pending_memo.borrow().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn guard_file_memos_do_not_merge_lossy_path_spellings() {
    use std::os::unix::ffi::OsStringExt;
    let dir = tempfile::tempdir().unwrap();
    let paths: Vec<_> = [0xfe, 0xff]
        .into_iter()
        .map(|byte| dir.path().join(std::ffi::OsString::from_vec(vec![byte])))
        .collect();
    write_file(&paths[0], "first");
    write_file(&paths[1], "other");
    let roots = [TreeRoot::new(dir.path().to_path_buf(), b"workspace", &[]).walked()];
    assert!(stamp_roots(&roots, 10).unwrap()[0].small_files.is_empty());
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    for path in &paths {
        let poisoned = HashMap::from([(
            FileFingerprint::from_path(path).unwrap(),
            "wrong hash".to_string(),
        )]);
        assert_eq!(
            hasher.guard_file_hash(path, &poisoned).unwrap(),
            hash_file(path).unwrap()
        );
    }
    assert!(hasher.pending_memo.borrow().is_empty());
}

#[cfg(unix)]
#[test]
fn small_guard_file_memos_reuse_absolute_rows_from_relative_roots() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir_in(".").unwrap();
    let tree = PathBuf::from(dir.path().file_name().unwrap());
    write_file(&tree.join("input.txt"), "input");
    let memo_dir = tempfile::tempdir().unwrap();
    let memo = memo_dir.path().join("memo");
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let digest = |root, hasher: &FileHasher<'_>| {
        tree_digest_memoised(
            vec![TreeRoot::new(root, b"workspace", &[])],
            hasher,
            10,
            &memo,
            std::time::UNIX_EPOCH,
        )
        .unwrap()
    };
    let first = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    let cold = digest(absolute_path(&tree), &first);
    assert_eq!(first.stats().cache_misses, 1);
    first.flush_memo_as_if_settled();
    let second = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    assert_eq!(digest(tree, &second), cold);
    assert_eq!(second.stats().cache_hits, 1);
    assert_eq!(second.stats().cache_misses, 0);
    assert_eq!(second.stats().bytes_hashed, 0);
}

#[cfg(unix)]
#[test]
fn a_guard_leaf_changed_after_its_metadata_leaves_no_memo_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.txt");
    write_file(&path, "before");
    filetime::set_file_mtime(&path, filetime::FileTime::from_unix_time(1_000_000_000, 0)).unwrap();
    let metadata = std::fs::symlink_metadata(&path).unwrap();
    let before = FileFingerprint::from_path(&path).unwrap();
    // Model a same-size save after the content walk's stat and before its
    // read. Even a settled observation must not publish that read's bytes
    // under the earlier fingerprint.
    write_file(&path, "after!");
    filetime::set_file_mtime(&path, filetime::FileTime::from_unix_time(2_000_000_000, 0)).unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    let hash = hasher
        .guard_file_hash_from_metadata(&path, &metadata, i64::MAX, &HashMap::new())
        .unwrap();
    assert_eq!(hash, hash_file(&path).unwrap());
    assert_eq!(hasher.stats().cache_hits, 0);
    assert_eq!(hasher.stats().cache_misses, 1);
    assert!(hasher.pending_memo.borrow().is_empty());
    hasher.flush_memo();
    let cache = FileHashCache::Borrowed(&db);
    assert_eq!(cache.get(&before).unwrap(), None);
    assert_eq!(
        cache
            .get(&FileFingerprint::from_path(&path).unwrap())
            .unwrap(),
        None
    );
}

#[cfg(unix)]
#[test]
fn a_guard_leaf_settles_against_the_content_walk_observation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.txt");
    write_file(&path, "input");
    filetime::set_file_mtime(&path, filetime::FileTime::from_unix_time(4_000_000_000, 0)).unwrap();
    let metadata = std::fs::symlink_metadata(&path).unwrap();
    let fingerprint = FileFingerprint::from_path(&path).unwrap();
    let changed_ns = fingerprint.mtime_ns.max(fingerprint.ctime_ns);
    let hash = hash_file(&path).unwrap();
    // A supplied clock models the two sides of the settle boundary without
    // waiting. Reading a later clock inside the hash must not replace it.
    for (observed_ns, settled) in [
        (changed_ns + HASH_SETTLE_NS - 1, false),
        (changed_ns + HASH_SETTLE_NS, true),
    ] {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        ensure_file_hash_cache_schema(&db).unwrap();
        let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
        assert_eq!(
            hasher
                .guard_file_hash_from_metadata(&path, &metadata, observed_ns, &HashMap::new())
                .unwrap(),
            hash
        );
        hasher.flush_memo();
        assert_eq!(
            FileHashCache::Borrowed(&db).get(&fingerprint).unwrap(),
            settled.then(|| hash.clone())
        );
    }
}

#[cfg(unix)]
#[test]
fn small_guard_files_reuse_hashes_when_the_tree_memo_cannot_settle() {
    let dir = tempfile::tempdir().unwrap();
    let tree = dir.path().join("tree");
    let files: Vec<PathBuf> = (0..300)
        .map(|i| {
            let path = tree.join(format!("part{}/f{i}.txt", i % 3));
            write_file(&path, &format!("value {i}\n"));
            path
        })
        .collect();
    let roots = || vec![TreeRoot::new(tree.clone(), b"workspace", &[])];
    let memo = dir.path().join("memo");
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    // Force a content walk on every pass, even though individual files can
    // settle. Three hundred files also span more than one SQL lookup chunk.
    let digest = |hasher: &FileHasher<'_>| {
        tree_digest_memoised(roots(), hasher, 500, &memo, std::time::UNIX_EPOCH).unwrap()
    };
    let mut first = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    first.arm_too_new_guard(1, 0);
    let cold = digest(&first);
    assert_eq!(first.stats().cache_misses, 300);
    assert_eq!(first.stats().cache_hits, 0);
    first.flush_memo_as_if_settled();
    assert!(!tree_digest_memo(&memo, &roots()[0]).exists());

    let mut second = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    second.arm_too_new_guard(1, 0);
    assert_eq!(digest(&second), cold);
    assert_eq!(second.stats().cache_hits, 300);
    assert_eq!(second.stats().cache_misses, 0);
    assert_eq!(second.stats().bytes_hashed, 0);
    assert!(!second.too_new());
    assert!(second.take_guarded_inputs().is_empty());
    assert!(second.recent_hashes.borrow().is_empty());

    write_file(&files[0], "changed content\n");
    let third = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    let changed = digest(&third);
    assert_ne!(changed, cold);
    assert_eq!(third.stats().cache_hits, 299);
    assert_eq!(third.stats().cache_misses, 1);
    assert_eq!(
        changed,
        digest(&FileHasher::new()),
        "same digest without memo"
    );
}

#[test]
fn a_weak_guard_identity_cannot_reuse_a_row_from_before_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.txt");
    write_file(&path, "before");
    let mtime = filetime::FileTime::from_last_modification_time(&std::fs::metadata(&path).unwrap());
    let mut observed = ObservedFingerprint::from_path(&path).unwrap();
    observed.fingerprint.inode = 0;
    assert!(!guard_file_memo_eligible(observed.fingerprint.size, 0));
    assert!(!guard_file_memo_eligible(64 << 10, 1));
    let old_hash = hash_file(&path).unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    // Model a row left by an earlier memo user on a platform whose identity
    // can survive a same-size replacement with the old modification time.
    hasher
        .pending_memo
        .borrow_mut()
        .push((observed.clone(), old_hash.clone()));
    hasher.flush_memo_as_if_settled();
    let rows = hasher.memoised_hashes(std::iter::once(&observed.fingerprint));
    assert_eq!(
        rows.get(&observed.fingerprint.path),
        if cfg!(windows) { None } else { Some(&old_hash) }
    );
    let memoised = HashMap::from([(observed.fingerprint.clone(), old_hash.clone())]);
    std::fs::remove_file(&path).unwrap();
    write_file(&path, "after!");
    filetime::set_file_mtime(&path, mtime).unwrap();
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 6);
    assert_eq!(
        filetime::FileTime::from_last_modification_time(&std::fs::metadata(&path).unwrap()),
        mtime
    );
    // Keep the old weak fingerprint to model the aliased creation time too.
    let hash = hasher
        .guard_file_hash_observed(&path, observed, &memoised)
        .unwrap();
    assert_eq!(hash, hash_file(&path).unwrap());
    assert_ne!(hash, old_hash);
    assert_eq!(hasher.stats().cache_hits, 0);
    assert_eq!(hasher.stats().cache_misses, 1);
    assert!(hasher.pending_memo.borrow().is_empty());
}

#[cfg(windows)]
#[test]
fn windows_guard_files_stay_fresh_reads_without_queued_memo_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.txt");
    write_file(&path, "before");
    let metadata = std::fs::metadata(&path).unwrap();
    let mtime = filetime::FileTime::from_last_modification_time(&metadata);
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    let old_hash = hasher.guard_file_hash(&path, &HashMap::new()).unwrap();
    assert!(hasher.pending_memo.borrow().is_empty());
    hasher.flush_memo_as_if_settled();
    write_file(&path, "after!");
    filetime::set_file_mtime(&path, mtime).unwrap();
    let hash = hasher.guard_file_hash(&path, &HashMap::new()).unwrap();
    assert_eq!(hash, hash_file(&path).unwrap());
    assert_ne!(hash, old_hash);
    assert_eq!(hasher.stats().cache_misses, 2);
    assert!(hasher.pending_memo.borrow().is_empty());
    assert_eq!(
        FileHashCache::Borrowed(&db)
            .get(&FileFingerprint::from_path(&path).unwrap())
            .unwrap(),
        None
    );
}

#[test]
fn a_guard_batch_row_must_match_the_fresh_leaf_fingerprint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.txt");
    write_file(&path, "before");
    let queried = FileFingerprint::from_path(&path).unwrap();
    let memoised = HashMap::from([(queried, hash_file(&path).unwrap())]);
    write_file(&path, "after!");
    // Keep size equal but make the timestamp change visible on coarse clocks.
    filetime::set_file_mtime(&path, filetime::FileTime::from_unix_time(2_000_000_000, 0)).unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let mut hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    hasher.arm_too_new_guard(1, 0);
    assert_eq!(
        hasher.guard_file_hash(&path, &memoised).unwrap(),
        hash_file(&path).unwrap()
    );
    assert_eq!(hasher.stats().cache_hits, 0);
    assert_eq!(hasher.stats().cache_misses, 1);
    assert!(!hasher.too_new());
    assert!(hasher.take_guarded_inputs().is_empty());
}

#[test]
fn a_guard_file_changed_during_its_read_leaves_no_memo_row() {
    for armed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("input.txt");
        write_file(&path, "before");
        let before = FileFingerprint::from_path(&path).unwrap();
        let db = rusqlite::Connection::open_in_memory().unwrap();
        ensure_file_hash_cache_schema(&db).unwrap();
        let mut hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
        if armed {
            hasher.arm_too_new_guard(1, 0);
        }
        set_before_read(Some(Box::new(|path| {
            write_file(path, "changed while read")
        })));
        let hash = hasher.guard_file_hash(&path, &HashMap::new()).unwrap();
        set_before_read(None);
        assert_eq!(hash, hash_file(&path).unwrap());
        assert!(!hasher.too_new());
        assert!(hasher.take_guarded_inputs().is_empty());
        assert!(hasher.recent_hashes.borrow().is_empty());
        assert!(hasher.pending_memo.borrow().is_empty());
        hasher.flush_memo_as_if_settled();
        let cache = FileHashCache::Borrowed(&db);
        assert_eq!(cache.get(&before).unwrap(), None);
        assert_eq!(
            cache
                .get(&FileFingerprint::from_path(&path).unwrap())
                .unwrap(),
            None
        );
    }
}

#[cfg(unix)]
#[test]
fn a_guard_file_observed_before_settling_is_not_memoised() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.txt");
    write_file(&path, "fresh");
    filetime::set_file_mtime(&path, filetime::FileTime::from_unix_time(4_000_000_000, 0)).unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    assert_eq!(
        hasher.guard_file_hash(&path, &HashMap::new()).unwrap(),
        hash_file(&path).unwrap()
    );
    assert_eq!(hasher.pending_memo.borrow().len(), 1);
    assert!(!hasher.pending_memo.borrow()[0].0.settled());
    hasher.flush_memo();
    assert_eq!(
        FileHashCache::Borrowed(&db)
            .get(&FileFingerprint::from_path(&path).unwrap())
            .unwrap(),
        None
    );
}

#[test]
fn a_units_headers_come_from_one_memo_lookup_once_settled() {
    let dir = tempfile::tempdir().unwrap();
    // Small on purpose: `hash` never memoises these, the capture does.
    let headers: Vec<(String, PathBuf)> = (0..5)
        .map(|i| {
            let path = dir.path().join(format!("h{i}.h"));
            std::fs::write(&path, format!("#define H{i} {i}\n")).unwrap();
            (format!("h{i}.h"), path)
        })
        .collect();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let mapped = no_mapping;

    let mut first = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    first.arm_too_new_guard(1, 0);
    let cold = first
        .cc_preprocess_fingerprints(&headers, "maps", &mapped)
        .unwrap();
    assert_eq!(first.stats().cache_misses, 5);
    assert_eq!(first.stats().cache_hits, 0);
    // Every header is registered for the post-compile revalidation and
    // remembered for later users in this process.
    assert_eq!(first.guard_inputs.borrow().len(), 5);
    for (_, path) in &headers {
        assert!(
            first
                .recent_hashes
                .borrow()
                .contains_key(&absolute_path(path))
        );
    }
    first.flush_memo_as_if_settled();

    let second = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    let warm = second
        .cc_preprocess_fingerprints(&headers, "maps", &mapped)
        .unwrap();
    assert_eq!(second.stats().cache_hits, 5, "all five from the memo");
    assert_eq!(second.stats().cache_misses, 0);
    assert_eq!(second.stats().bytes_hashed, 0);
    let hashes = |inputs: &[CcPreprocessMemoInput]| {
        inputs.iter().map(|i| i.content.clone()).collect::<Vec<_>>()
    };
    assert_eq!(hashes(&warm), hashes(&cold));

    // A header rewritten since then is hashed again, not served stale.
    std::fs::write(&headers[0].1, "#define H0 changed\n").unwrap();
    let third = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    let after = third
        .cc_preprocess_fingerprints(&headers, "maps", &mapped)
        .unwrap();
    assert_eq!(third.stats().cache_misses, 1);
    assert_ne!(hashes(&after)[0], hashes(&cold)[0]);
}

#[test]
fn an_unarmed_guard_keeps_no_headers_for_revalidation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("h.h");
    std::fs::write(&path, "#define H 1\n").unwrap();
    let headers = vec![("h.h".to_string(), path)];
    let mapped = no_mapping;

    let hasher = FileHasher::new();
    hasher
        .cc_preprocess_fingerprints(&headers, "maps", &mapped)
        .unwrap();
    assert!(hasher.take_guarded_inputs().is_empty());
}

/// A row's fate is fixed when its file is observed. Both rows here are
/// flushed decades after their stamp from the epoch; only the one observed
/// a full settle window after it is written.
#[test]
fn a_row_observed_inside_the_settle_window_is_never_memoised_however_late_the_flush() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let stamp = |path: &str| FileFingerprint {
        path: path.to_string(),
        size: 12,
        mtime_ns: 1,
        ctime_ns: 1,
        inode: 7,
        refs_id: None,
    };
    let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    for (path, observed_ns) in [
        ("/early.h", HASH_SETTLE_NS),
        ("/settled.h", 1 + HASH_SETTLE_NS),
    ] {
        hasher.pending_memo.borrow_mut().push((
            ObservedFingerprint {
                fingerprint: stamp(path),
                observed_ns,
            },
            format!("hash of {path}"),
        ));
    }
    hasher.flush_memo();

    let reader = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    let memo = reader.memoised_hashes([stamp("/early.h"), stamp("/settled.h")].iter());
    assert_eq!(
        memo.get("/early.h"),
        None,
        "observed one nanosecond inside the window"
    );
    assert_eq!(
        memo.get("/settled.h").map(String::as_str),
        Some("hash of /settled.h")
    );
}

#[test]
fn a_file_changed_within_the_settle_window_is_hashed_but_not_memoised() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fresh.h");
    std::fs::write(&file, vec![1u8; 70 * 1024]).unwrap();
    let db = rusqlite::Connection::open_in_memory().unwrap();
    ensure_file_hash_cache_schema(&db).unwrap();
    let hasher = FileHasher::from_cache(FileHashCache::Borrowed(&db));
    assert_eq!(hasher.hash(&file).unwrap(), hash_file(&file).unwrap());
    hasher.flush_memo();
    let stamp = FileFingerprint::from_path(&file).unwrap();
    assert_eq!(
        FileHashCache::Borrowed(&db).get(&stamp).unwrap(),
        None,
        "a second write in this timestamp tick could reuse this stamp"
    );
}

#[test]
fn test_file_hasher_persistent_cache_invalidates_on_metadata_change() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("index.db");
    let file = dir.path().join("large.rlib");
    std::fs::write(&file, vec![1u8; 70 * 1024]).unwrap();

    let hasher = FileHasher::persistent(&db_path);
    let first = hasher.hash(&file).unwrap();
    hasher.flush_memo_as_if_settled();
    let first_stats = hasher.stats();
    assert_eq!(first_stats.cache_hits, 0);
    assert_eq!(first_stats.cache_misses, 1);
    assert!(first_stats.bytes_hashed > 0);

    let second_hasher = FileHasher::persistent(&db_path);
    let second = second_hasher.hash(&file).unwrap();
    let second_stats = second_hasher.stats();
    assert_eq!(first, second);
    assert_eq!(second_stats.cache_hits, 1);
    assert_eq!(second_stats.cache_misses, 0);

    std::fs::write(&file, vec![2u8; 70 * 1024]).unwrap();
    let changed = FileHasher::persistent(&db_path).hash(&file).unwrap();
    assert_ne!(first, changed);
}

#[test]
fn test_file_hasher_persistent_cache_skips_small_files() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("index.db");
    let file = dir.path().join("small.rs");
    std::fs::write(&file, b"fn main() {}").unwrap();

    let hasher = FileHasher::persistent(&db_path);
    let first = hasher.hash(&file).unwrap();
    let second = hasher.hash(&file).unwrap();
    let stats = hasher.stats();
    assert_eq!(first, second);
    assert_eq!(stats.cache_hits, 0);
    assert_eq!(stats.cache_misses, 2);
}

// --- dep-info pre-pass integration test ---

#[test]
fn test_dep_info_finds_modules() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    std::fs::create_dir_all(&src).unwrap();

    std::fs::write(src.join("lib.rs"), b"mod server;\npub fn hello() {}").unwrap();
    std::fs::write(src.join("server.rs"), b"pub fn serve() {}").unwrap();

    let rustc = std::path::PathBuf::from("rustc");
    let source = src.join("lib.rs");
    let args = vec![
        "--crate-name".to_string(),
        "testcrate".to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        "--edition".to_string(),
        "2021".to_string(),
    ];

    let runs_before = crate::opcounts::dep_info_runs();
    let ms_before = crate::opcounts::dep_info_ms();
    let dep_info = run_dep_info_pass(&rustc, None, &source, &args, false).unwrap();
    // The pre-pass is a real rustc start; the event log must see it.
    assert!(crate::opcounts::dep_info_runs() > runs_before);
    assert!(
        crate::opcounts::dep_info_ms() > ms_before,
        "a rustc spawn takes more than a millisecond"
    );

    assert!(
        dep_info.source_files.len() >= 2,
        "expected at least 2 files, got {:?}",
        dep_info.source_files
    );
    assert!(dep_info.source_files.iter().any(|p| p.ends_with("lib.rs")));
    assert!(
        dep_info
            .source_files
            .iter()
            .any(|p| p.ends_with("server.rs"))
    );
}

#[test]
fn run_dep_info_pass_errors_on_compile_failure() {
    // A failing dep-info pre-pass must return Err, NOT a crate-root-only
    // DepInfo: keying off an incomplete input set risks a stale-artifact
    // false hit (kunobi-ninja/kache#323). The wrapper turns this Err into a
    // passthrough (real compile, no store).
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    // Syntactically invalid Rust → rustc exits non-zero on the dep-info pass.
    std::fs::write(src.join("lib.rs"), b"fn broken( { this is not valid rust").unwrap();

    let rustc = std::path::PathBuf::from("rustc");
    let source = src.join("lib.rs");
    let args = vec![
        "--crate-name".to_string(),
        "testcrate".to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        "--edition".to_string(),
        "2021".to_string(),
    ];

    let runs_before = crate::opcounts::dep_info_runs();
    let Err(err) = run_dep_info_pass(&rustc, None, &source, &args, false) else {
        panic!("expected Err on a failing dep-info pass (source has a syntax error)");
    };
    assert!(
        crate::opcounts::dep_info_runs() > runs_before,
        "a failed pre-pass still spawned rustc and must be counted"
    );
    // The error must CARRY rustc's own reason, not just say the pass
    // failed: the wrapper logs `{e:#}`, and a diagnostic that drops the
    // cause is how the substrate bench's 60 refusals stayed unexplained
    // for two months (kunobi-ninja/kache#431).
    let rendered = format!("{err:#}");
    assert!(
        rendered.contains("dep-info pre-pass failed (exit"),
        "the cause must name the failing exit status: {rendered}"
    );
    assert!(
        rendered.contains("error"),
        "the cause must carry rustc's own first stderr line: {rendered}"
    );
}

#[test]
fn dep_info_pass_args_drops_output_naming_flags() {
    // Cargo's real lib-target argv, plus the `-C extra-filename` the
    // pre-pass used to carry into its own `-o` invocation
    // (kunobi-ninja/kache#896).
    let args: Vec<String> = [
        "--crate-name",
        "mylib",
        "--edition=2021",
        "mylib/src/lib.rs",
        "--error-format=json",
        "--crate-type",
        "lib",
        "--emit=dep-info,metadata,link",
        "-C",
        "metadata=1b2c9f1c31209a4a",
        "-C",
        "extra-filename=-02749d16b52ff8b3",
        "--out-dir",
        "/w/target/debug/deps",
        "-C",
        "incremental=/w/target/debug/incremental",
        "-L",
        "dependency=/w/target/debug/deps",
    ]
    .iter()
    .map(|arg| (*arg).to_string())
    .collect();

    let dep_args = dep_info_pass_args(
        Path::new("mylib/src/lib.rs"),
        &args,
        Path::new("/tmp/kache-depinfo/deps.d"),
    );

    assert_eq!(
        dep_args.first().map(String::as_str),
        Some("mylib/src/lib.rs"),
        "the source file leads the argv exactly once: {dep_args:?}"
    );
    assert_eq!(
        dep_args.iter().filter(|a| a.contains("lib.rs")).count(),
        1,
        "cargo's own positional source must not be re-added: {dep_args:?}"
    );
    assert!(
        !dep_args.iter().any(|a| a.contains("extra-filename")),
        "-C extra-filename names outputs the pre-pass discards, and rustc \
             warns about it as soon as -o is present: {dep_args:?}"
    );
    assert!(
        !dep_args.iter().any(|a| a.contains("incremental")),
        "incremental flags go through the canonical filter: {dep_args:?}"
    );
    assert!(
        !dep_args.iter().any(|a| a.starts_with("--emit=")),
        "cargo's --emit is superseded by the pre-pass's own: {dep_args:?}"
    );
    assert!(
        !dep_args.iter().any(|a| a == "--out-dir"),
        "--out-dir is the other flag rustc reports as ignored due to -o: {dep_args:?}"
    );
    assert!(
        !dep_args.iter().any(|a| a.starts_with("/w/target")),
        "--out-dir's value must go with it: {dep_args:?}"
    );

    // Everything that shapes the source closure survives.
    for kept in [
        "--crate-name",
        "mylib",
        "--edition=2021",
        "--error-format=json",
        "--crate-type",
        "lib",
        "-C",
        "metadata=1b2c9f1c31209a4a",
        "-L",
        "dependency=/w/target/debug/deps",
    ] {
        assert!(
            dep_args.iter().any(|a| a == kept),
            "{kept} shapes the input set and must survive: {dep_args:?}"
        );
    }
    assert_eq!(
        dep_args.iter().filter(|a| a.as_str() == "-C").count(),
        1,
        "only extra-filename's own -C is dropped, not every -C: {dep_args:?}"
    );

    let tail = &dep_args[dep_args.len() - 4..];
    assert_eq!(
        tail,
        [
            "--emit",
            "dep-info",
            "-o",
            "/tmp/kache-depinfo/deps.d".to_string().as_str()
        ]
        .map(String::from),
        "the pre-pass appends exactly one output configuration"
    );
}

#[test]
fn dep_info_pass_args_drops_every_extra_filename_spelling() {
    // rustc accepts four spellings of a codegen option; RUSTFLAGS and
    // hand-rolled invocations use the joined ones cargo never emits.
    for spelling in [
        vec!["-C", "extra-filename=-abc123"],
        vec!["-Cextra-filename=-abc123"],
        vec!["--codegen", "extra-filename=-abc123"],
        vec!["--codegen=extra-filename=-abc123"],
        // rustc normalises `_` to `-` in option names, so the underscore
        // spelling reaches the same flag.
        vec!["-C", "extra_filename=-abc123"],
        vec!["-Cextra_filename=-abc123"],
        vec!["--codegen", "extra_filename=-abc123"],
        vec!["--codegen=extra_filename=-abc123"],
    ] {
        let mut args: Vec<String> = vec!["--crate-type".into(), "lib".into()];
        args.extend(spelling.iter().map(|arg| (*arg).to_string()));
        args.push("--crate-name".into());
        args.push("mylib".into());

        let dep_args = dep_info_pass_args(Path::new("src/lib.rs"), &args, Path::new("/tmp/deps.d"));

        assert!(
            !dep_args
                .iter()
                .any(|a| a.contains("extra-filename") || a.contains("extra_filename")),
            "{spelling:?} must be dropped: {dep_args:?}"
        );
        assert!(
            dep_args.iter().any(|a| a == "--crate-name"),
            "{spelling:?} must not swallow the following flag: {dep_args:?}"
        );
    }
}

#[test]
fn dep_info_pass_args_keeps_bare_trailing_codegen_flag() {
    // A trailing `-C` with no value is malformed, but the pre-pass must
    // hand it to rustc unchanged rather than guess — rustc's own error is
    // the honest outcome.
    let args = vec![
        "--crate-type".to_string(),
        "lib".to_string(),
        "-C".to_string(),
    ];

    let dep_args = dep_info_pass_args(Path::new("src/lib.rs"), &args, Path::new("/tmp/deps.d"));

    assert!(
        dep_args.iter().any(|a| a == "-C"),
        "a valueless -C is not an extra-filename: {dep_args:?}"
    );
}

#[test]
fn dep_info_pass_args_drops_joined_output_flag() {
    // rustc accepts `-o` with its value attached, and reads single-dash
    // `-out-dir` as `-o` plus junk ("option `-o` has no space between
    // flag name and value"). A leftover joins the pre-pass's own `-o`
    // and rustc exits 1 with "Option 'o' given more than once" — every
    // build using that spelling stays a passthrough
    // (kunobi-ninja/kache#896).
    let args: Vec<String> = [
        "--crate-name",
        "mylib",
        "-o/tmp/original.rlib",
        "--edition=2021",
        "-O",
        "--out-dir=/tmp/original-deps",
        "-out-dir",
        "/tmp/still-positional",
        "src/lib.rs",
    ]
    .iter()
    .map(|arg| (*arg).to_string())
    .collect();

    let dep_args = dep_info_pass_args(Path::new("src/lib.rs"), &args, Path::new("/tmp/deps.d"));

    let outputs: Vec<&String> = dep_args.iter().filter(|a| a.starts_with("-o")).collect();
    assert_eq!(
        outputs,
        ["-o"],
        "only the pre-pass's own -o may survive: {dep_args:?}"
    );
    for dropped in [
        "-o/tmp/original.rlib",
        "-out-dir",
        "--out-dir=/tmp/original-deps",
    ] {
        assert!(
            !dep_args.iter().any(|a| a == dropped),
            "{dropped} names an output the pre-pass discards: {dep_args:?}"
        );
    }
    assert!(
        dep_args.iter().any(|a| a == "/tmp/still-positional"),
        "single-dash -out-dir takes no separate value: rustc reads the next \
             token as a positional, and the pre-pass must fail on it exactly as \
             the real build does: {dep_args:?}"
    );
    assert!(
        dep_args.iter().any(|a| a == "-O"),
        "capital -O is opt-level, not output: {dep_args:?}"
    );
    assert!(
        dep_args.iter().any(|a| a == "--edition=2021"),
        "the token after a joined -o is a real flag, not its value: {dep_args:?}"
    );
    let tail = &dep_args[dep_args.len() - 4..];
    assert_eq!(
        tail,
        [
            "--emit",
            "dep-info",
            "-o",
            "/tmp/deps.d".to_string().as_str()
        ]
        .map(String::from),
        "the pre-pass appends exactly one output configuration"
    );
}

#[test]
fn dep_info_pass_args_strips_every_incremental_spelling() {
    // All four `-C incremental` spellings rustc accepts must go through
    // the canonical filter before the pre-pass runs: a leftover would aim
    // the dep-info run at cargo's incremental dir
    // (kunobi-ninja/kache#896). A bare `-C incremental` (no `=value`) is
    // not valid rustc — it stays, so rustc rejects it exactly as it
    // rejects the real build ("requires a string").
    let args: Vec<String> = [
        "--crate-name",
        "mylib",
        "-Cincremental=/tmp/incr-joined",
        "-C",
        "incremental=/tmp/incr-split",
        "--codegen=incremental=/tmp/incr-long-joined",
        "--codegen",
        "incremental=/tmp/incr-long-split",
        "src/lib.rs",
    ]
    .iter()
    .map(|arg| (*arg).to_string())
    .collect();

    let dep_args = dep_info_pass_args(Path::new("src/lib.rs"), &args, Path::new("/tmp/deps.d"));

    assert!(
        !dep_args.iter().any(|a| a.contains("incremental")),
        "no incremental spelling may reach the pre-pass: {dep_args:?}"
    );
    assert!(
        dep_args.iter().any(|a| a == "mylib"),
        "stripping must not swallow neighbouring flags: {dep_args:?}"
    );

    let bare: Vec<String> = ["--crate-name", "mylib", "-C", "incremental", "src/lib.rs"]
        .iter()
        .map(|arg| (*arg).to_string())
        .collect();
    let dep_bare = dep_info_pass_args(Path::new("src/lib.rs"), &bare, Path::new("/tmp/deps.d"));

    assert!(
        dep_bare.iter().any(|a| a == "incremental"),
        "a valueless incremental is rustc's to reject, not the pre-pass's to guess: {dep_bare:?}"
    );
}

#[test]
fn dep_info_pass_prepass_succeeds_through_response_file() {
    // The `use_response_file` path — taken whenever cargo's own argv
    // arrived via `@file` — had no coverage. A crate under a path with
    // spaces exercises the verbatim one-arg-per-line round-trip, which is
    // exactly what an expanded largest-crate argv looks like
    // (kunobi-ninja/kache#896).
    let dir = tempfile::Builder::new()
        .prefix("kache depinfo space ")
        .tempdir()
        .unwrap();
    let src = dir.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("lib.rs"), b"mod server;\npub fn hello() {}").unwrap();
    std::fs::write(src.join("server.rs"), b"pub fn serve() {}").unwrap();

    let rustc = std::path::PathBuf::from("rustc");
    let source = src.join("lib.rs");
    let args = vec![
        "--crate-name".to_string(),
        "testcrate".to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        "--edition".to_string(),
        "2021".to_string(),
    ];

    let dep_info = run_dep_info_pass(&rustc, None, &source, &args, true)
        .expect("the response-file pre-pass must match the direct one");

    assert!(
        dep_info.source_files.iter().any(|p| p.ends_with("lib.rs")),
        "expected the crate root: {:?}",
        dep_info.source_files
    );
    assert!(
        dep_info
            .source_files
            .iter()
            .any(|p| p.ends_with("server.rs")),
        "an incomplete source list is what makes a crate uncacheable: {:?}",
        dep_info.source_files
    );
}

#[test]
fn read_dep_info_file_rejects_non_utf8() {
    // A non-UTF8 filename or env value in the source closure lands
    // verbatim in rustc's dep-info output. The pre-pass must refuse it
    // with the encoding named — not a bare "stream did not contain valid
    // UTF-8" against an unnamed input set (kunobi-ninja/kache#896).
    let dir = tempfile::tempdir().unwrap();
    let dep_file = dir.path().join("deps.d");
    std::fs::write(&dep_file, b"/tmp/x.d: src/lib.rs\n").unwrap();
    assert_eq!(
        read_dep_info_file(&dep_file).unwrap(),
        "/tmp/x.d: src/lib.rs\n"
    );

    std::fs::write(&dep_file, b"/tmp/x.d: src/\xfflib.rs\n").unwrap();
    let err = format!("{:#}", read_dep_info_file(&dep_file).unwrap_err());
    assert!(
        err.contains("not valid UTF-8"),
        "the refusal must name the encoding: {err}"
    );
}

#[test]
fn dep_info_pass_prepass_succeeds_with_extra_filename() {
    // End-to-end regression for kunobi-ninja/kache#896: a lib-target argv
    // shaped like cargo's, carrying `-C extra-filename`, must produce a
    // clean pre-pass and the crate's full source closure — not a refusal.
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("lib.rs"), b"mod server;\npub fn hello() {}").unwrap();
    std::fs::write(src.join("server.rs"), b"pub fn serve() {}").unwrap();

    let rustc = std::path::PathBuf::from("rustc");
    let source = src.join("lib.rs");
    let out_dir = dir.path().join("deps");
    let args: Vec<String> = vec![
        "--crate-name".into(),
        "testcrate".into(),
        "--edition=2021".into(),
        source.to_string_lossy().into_owned(),
        "--error-format=json".into(),
        "--crate-type".into(),
        "lib".into(),
        "--emit=dep-info,metadata,link".into(),
        "-C".into(),
        "metadata=92ee3169a2c3b7b0".into(),
        "-C".into(),
        "extra-filename=-2cb6bc2ef2b88725".into(),
        "--out-dir".into(),
        out_dir.to_string_lossy().into_owned(),
        "-C".into(),
        "incremental=/nonexistent/incremental".into(),
    ];

    let dep_info = run_dep_info_pass(&rustc, None, &source, &args, false)
        .expect("a cargo-shaped lib argv must not fail the pre-pass");

    assert!(
        dep_info.source_files.iter().any(|p| p.ends_with("lib.rs")),
        "expected the crate root: {:?}",
        dep_info.source_files
    );
    assert!(
        dep_info
            .source_files
            .iter()
            .any(|p| p.ends_with("server.rs")),
        "an incomplete source list is what makes a crate uncacheable: {:?}",
        dep_info.source_files
    );
}

#[test]
fn first_rustc_error_line_skips_leading_json_warnings() {
    // The exact shape of the kunobi-ninja/kache#896 report: rustc emits
    // session-level warnings before any crate diagnostic, so the first
    // line is never the reason the run aborted.
    let stderr = concat!(
        r#"{"$message_type":"diagnostic","message":"ignoring -C extra-filename flag due to -o flag","level":"warning"}"#,
        "\n",
        r#"{"$message_type":"diagnostic","message":"cannot find macro `frobnicate`","level":"error"}"#,
        "\n",
        r#"{"$message_type":"diagnostic","message":"aborting due to 1 previous error","level":"error"}"#,
        "\n",
    );

    let line = first_rustc_error_line(stderr).expect("an error line is present");

    assert!(
        line.contains("cannot find macro"),
        "the first error-level diagnostic wins: {line}"
    );
}

#[test]
fn first_rustc_error_line_skips_leading_human_warnings() {
    let stderr = "warning: ignoring -C extra-filename flag due to -o flag\n\
                      \n\
                      error[E0433]: failed to resolve: use of undeclared crate `nope`\n\
                      error: aborting due to 1 previous error\n";

    let line = first_rustc_error_line(stderr).expect("an error line is present");

    assert_eq!(
        line,
        "error[E0433]: failed to resolve: use of undeclared crate `nope`"
    );
}

#[test]
fn first_rustc_error_line_matches_unnumbered_human_errors() {
    let stderr = "warning: unused import: `std::io`\nerror: expected one of `!` or `::`\n";

    let line = first_rustc_error_line(stderr).expect("an error line is present");

    assert_eq!(line, "error: expected one of `!` or `::`");
}

/// The deleted-cwd panic, as rustc 1.98 prints it: the panic, a backtrace,
/// then the generic banner. Only the panic's message names the cause.
#[test]
fn first_rustc_error_line_prefers_a_compiler_panic_message() {
    let stderr = "\nthread 'main' (21712) panicked at compiler/rustc_span/src/source_map.rs:221:14:\n\
                  expecting a current working directory to exist: Os { code: 2 }\n\
                  stack backtrace:\n\
                  error: the compiler unexpectedly panicked. This is a bug\n";
    assert_eq!(
        first_rustc_error_line(stderr),
        Some("expecting a current working directory to exist: Os { code: 2 }")
    );
    // Older toolchains print no thread id.
    let stderr = "thread 'rustc' panicked at src/lib.rs:1:1:\n\nboom\n";
    assert_eq!(first_rustc_error_line(stderr), Some("boom"));
}

#[test]
fn first_rustc_error_line_keeps_a_panic_header_with_no_message() {
    let stderr = "thread 'rustc' panicked at src/lib.rs:1:1:\n  \n";
    assert_eq!(
        first_rustc_error_line(stderr),
        Some("thread 'rustc' panicked at src/lib.rs:1:1:")
    );
    // A panic header needs both the thread prefix and "panicked at".
    for stderr in [
        "note: a thread panicked at startup\nwarning: noise\nerror: real cause\n",
        "thread 'x' started\nwarning: noise\nerror: real cause\n",
    ] {
        assert_eq!(first_rustc_error_line(stderr), Some("error: real cause"));
    }
}

#[test]
fn first_rustc_error_line_falls_back_to_the_first_content_line() {
    // rustc killed by a signal, or a wrapper that failed before rustc ran,
    // leaves no error-level diagnostic. Report something rather than
    // "(no output)" — a refusal with no stated cause is what
    // kunobi-ninja/kache#431 was about.
    let line = first_rustc_error_line("\n\nwarning: something odd\nnote: more\n");

    assert_eq!(line, Some("warning: something odd"));
    assert_eq!(
        first_rustc_error_line("   \n \n"),
        None,
        "blank is no cause"
    );
    assert_eq!(first_rustc_error_line(""), None);
}

// --- cache key module-change detection test ---

#[test]
fn test_cache_key_changes_with_module_file() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    std::fs::create_dir_all(&src).unwrap();

    std::fs::write(src.join("lib.rs"), b"mod utils;\npub fn hello() {}").unwrap();
    std::fs::write(src.join("utils.rs"), b"pub fn helper() {}").unwrap();

    let args_vec: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mylib".to_string(),
        src.join("lib.rs").to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        "--edition=2021".to_string(),
    ];

    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();

    let parsed1 = RustcArgs::parse(&args_vec).unwrap();
    let key1 = compute_cache_key(&parsed1, &fh, &pn, &KeyEnv::default()).unwrap();

    // Modify the module file (NOT lib.rs)
    std::fs::write(
        src.join("utils.rs"),
        b"pub fn helper() { println!(\"changed\"); }",
    )
    .unwrap();

    let parsed2 = RustcArgs::parse(&args_vec).unwrap();
    let key2 = compute_cache_key(&parsed2, &fh, &pn, &KeyEnv::default()).unwrap();

    assert_ne!(
        key1, key2,
        "cache key must change when a module file changes"
    );
}

// --- cache key determinism with multiple source files ---

#[test]
fn test_cache_key_stable_with_module_files() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    std::fs::create_dir_all(&src).unwrap();

    std::fs::write(src.join("lib.rs"), b"mod a;\nmod b;\npub fn lib_fn() {}").unwrap();
    std::fs::write(src.join("a.rs"), b"pub fn a_fn() {}").unwrap();
    std::fs::write(src.join("b.rs"), b"pub fn b_fn() {}").unwrap();

    let args_vec: Vec<String> = vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "testcrate".to_string(),
        src.join("lib.rs").to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        "--edition=2021".to_string(),
    ];

    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();

    let parsed1 = RustcArgs::parse(&args_vec).unwrap();
    let parsed2 = RustcArgs::parse(&args_vec).unwrap();

    let key1 = compute_cache_key(&parsed1, &fh, &pn, &KeyEnv::default()).unwrap();
    let key2 = compute_cache_key(&parsed2, &fh, &pn, &KeyEnv::default()).unwrap();

    assert_eq!(
        key1, key2,
        "cache key must be deterministic with multiple source files"
    );
}

// ────────────────────────────────────────────────────────────────
// rustc cache-key correctness matrix
//
// Property under test: the key must react to every input that
// changes rustc's *output artifact*, and must NOT react to inputs
// that only affect diagnostics. A missed input is a miscache (a
// false hit serving the wrong artifact); a spurious change is
// over-keying (a missed hit, wasted work).
//
// The testable seam is `compute_cache_key` itself: it forks rustc
// (`get_rustc_version`, the `--emit=dep-info` pre-pass) and reads
// source files, so each case builds a real temp `.rs` file plus a
// `RustcArgs` and compares two keys. Cases that depend on env vars
// (`RUSTFLAGS`) mutate the process environment and are isolated
// onto a serial mutex so parallel test threads can't interleave.
// ────────────────────────────────────────────────────────────────

/// Serializes every test that computes a cache key through the shared
/// process-state lock also used by argument-parser tests.
///
/// `compute_cache_key` reads process-wide env (`RUSTFLAGS`,
/// `CARGO_ENCODED_RUSTFLAGS`, `CARGO_CFG_*`); the env-mutating
/// matrix case below temporarily changes `RUSTFLAGS`. `cargo test`
/// runs tests as parallel threads of one process, so without a
/// shared lock any test's two key computations can straddle that
/// mutation and observe a spurious key difference — that is exactly
/// how the `assert_eq` tests `test_cache_key_deterministic` and
/// `test_coverage_keys_consistent_across_remap_forms` flaked on CI.
///
/// The lock is therefore NOT matrix-scoped: every test that calls
/// `compute_cache_key` — matrix or not — holds it for its full
/// duration. New key tests must do the same; that is the price of
/// `compute_cache_key` reading process-global env directly.
/// Keep the local name used throughout this large test module while the
/// underlying lock remains shared with other process-state observers.
fn key_test_lock() -> crate::test_support::ProcessStateTestGuard {
    process_state_test_lock()
}

/// Key computation returns this compile's unit identity and its per-extern
/// producer ids (kunobi-ninja/kache#627).
#[test]
fn key_computation_returns_unit_identity() {
    let _lock = key_test_lock();
    let args: Vec<String> = [
        "rustc",
        "--crate-name",
        "app",
        "src/lib.rs",
        "-C",
        "extra-filename=-843f02d6a46ebef1",
        "--extern",
        "foo_old=/w/target/debug/deps/libfoo-0532daf0ee3516f0.rlib",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let mut parsed = RustcArgs::parse(&args).unwrap();
    // Skip the dep-info pre-pass: this is about what the externs loop
    // records, not source discovery.
    parsed.source_file = None;

    let (key, outputs) = compute_cache_key_with_outputs(
        &parsed,
        &FileHasher::new(),
        &PathNormalizer::empty(),
        &KeyEnv::default(),
    );
    key.unwrap();

    assert_eq!(
        outputs.unit_id.as_deref(),
        Some("843f02d6a46ebef1"),
        "the compile's own `-C extra-filename`"
    );

    let units = outputs.extern_units.expect("recorded with the digests");
    assert_eq!(
        units.get("foo_old").map(String::as_str),
        // Keyed by the alias the consumer used; the value is the producer's
        // identity, recovered from the artifact filename even though that
        // file does not exist here.
        Some("0532daf0ee3516f0")
    );
    assert!(
        outputs.externs.is_some(),
        "digests ride with their identities"
    );
    assert!(outputs.fields.is_some(), "per-group digests too");
}

/// True if a bare `rustc` is invocable. `compute_cache_key` forks
/// rustc for the version probe and dep-info pre-pass; without it
/// the key still computes (the pre-pass falls back) but the
/// matrix's intent is to exercise the real path. Guard-skip when
/// absent, consistent with other compiler-forking tests.
fn rustc_available() -> bool {
    std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

#[cfg(unix)]
fn rustc_exe_name() -> &'static str {
    "rustc"
}

#[cfg(unix)]
fn rustc_path_on_path() -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    std::env::split_paths(&path_var)
        .map(|dir| dir.join(rustc_exe_name()))
        .find(|path| path.is_file())
}

#[cfg(unix)]
fn shell_single_quote(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"))
}

#[cfg(unix)]
fn write_rustc_version_wrapper(root: &Path, subdir: &str, version: &str) -> PathBuf {
    let real_rustc = rustc_path_on_path().expect("rustc should be on PATH");
    let dir = root.join(subdir);
    std::fs::create_dir_all(&dir).unwrap();
    let wrapper = dir.join("rustc");
    let script = format!(
        "#!/bin/sh\n\
if [ \"$1\" = \"--version\" ] && [ \"$2\" = \"--verbose\" ]; then\n\
cat <<'KACHE_RUSTC_VERSION'\n\
{version}\n\
KACHE_RUSTC_VERSION\n\
exit 0\n\
fi\n\
exec {} \"$@\"\n",
        shell_single_quote(&real_rustc)
    );
    kache_fs::testutil::write_executable(&wrapper, script);
    wrapper
}

/// Build a minimal lib-crate arg vector around a temp source file.
/// Callers push the dimension-under-test onto the returned vec.
fn base_args(source: &Path) -> Vec<String> {
    vec![
        "rustc".to_string(),
        "--crate-name".to_string(),
        "mxcrate".to_string(),
        source.to_string_lossy().to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        "--edition=2021".to_string(),
    ]
}

/// Compute a key for an arg vector. The source file path is
/// already embedded in `args` (positional) — `RustcArgs::parse`
/// picks it up — so no separate source argument is needed.
fn key_for(args: &[String]) -> String {
    key_with(args, &KeyEnv::capture())
}

/// [`key_for`] with the environment `env`.
fn key_with(args: &[String], env: &KeyEnv) -> String {
    let parsed = RustcArgs::parse(args).unwrap();
    let fh = FileHasher::new();
    let pn = PathNormalizer::empty();
    compute_cache_key(&parsed, &fh, &pn, env).unwrap()
}

/// A snapshot holding only `name=value`.
fn env_with(name: &str, value: &str) -> KeyEnv {
    KeyEnv::from_parts([(name, value)], None)
}

fn restore_env_var(key: &str, old: Option<std::ffi::OsString>) {
    match old {
        Some(value) => unsafe { std::env::set_var(key, value) },
        None => unsafe { std::env::remove_var(key) },
    }
}

/// `KACHE_RUSTC_PATH_NORMALIZE=0` bakes real machine-local paths into DWARF
/// (no `--remap-path-prefix`), so the opt-out key MUST be path-local:
/// otherwise two checkouts at different paths compute the same key and a
/// shared cache serves one checkout's real-path artifact to another
/// (kunobi-ninja/kache#480). This pins the exact regression — two builds
/// that differ ONLY in cwd (the DWARF `comp_dir`) must get different opt-out
/// keys, while the default (remapped) build stays cwd-portable.
#[test]
fn opt_out_key_is_path_local_but_default_stays_portable() {
    let _lock = key_test_lock();
    if !rustc_available() {
        return;
    }
    let old_var = std::env::var_os("KACHE_RUSTC_PATH_NORMALIZE");
    let old_cwd = std::env::current_dir().unwrap();

    // Two identical crates at DIFFERENT paths; source arg is relative
    // ("lib.rs") so cwd is the only thing that varies — exactly what cargo
    // passes and what makes `comp_dir` the discriminator.
    let dir_a = crate::test_support::cwd_dir();
    let dir_b = crate::test_support::cwd_dir();
    std::fs::write(dir_a.join("lib.rs"), "pub fn f() {}\n").unwrap();
    std::fs::write(dir_b.join("lib.rs"), "pub fn f() {}\n").unwrap();
    let args = base_args(Path::new("lib.rs"));

    // SAFETY: env access is serialized by the process-state test lock; restored below.
    unsafe { std::env::set_var("KACHE_RUSTC_PATH_NORMALIZE", "0") };
    std::env::set_current_dir(&dir_a).unwrap();
    let optout_a = key_for(&args);
    std::env::set_current_dir(&dir_b).unwrap();
    let optout_b = key_for(&args);

    restore_env_var("KACHE_RUSTC_PATH_NORMALIZE", None);
    std::env::set_current_dir(&dir_a).unwrap();
    let default_a = key_for(&args);
    std::env::set_current_dir(&dir_b).unwrap();
    let default_b = key_for(&args);

    std::env::set_current_dir(&old_cwd).unwrap();
    restore_env_var("KACHE_RUSTC_PATH_NORMALIZE", old_var);

    assert_ne!(
        optout_a, optout_b,
        "opt-out builds bake real paths, so keys must be cwd-local"
    );
    assert_eq!(
        default_a, default_b,
        "default (remapped) builds must stay cwd-portable"
    );
    assert_ne!(
        optout_a, default_a,
        "opt-out must be a separate namespace from remapped builds"
    );
}

/// The opt-out fold must cover EVERY prefix the normalizer would have
/// remapped — not just cwd/$HOME. A build-script `OUT_DIR` lives under
/// `$CARGO_TARGET_DIR`, which the default key normalizes to `<TARGET>`; if
/// the opt-out fold missed that prefix, two builds under different target
/// dirs (each baking a different real `OUT_DIR` path into DWARF) would
/// collide on one opt-out key. Folding the normalizer's own `raw_prefixes`
/// closes that gap by construction. Pins it: changing only
/// `$CARGO_TARGET_DIR` changes the opt-out key but not the (portable)
/// default key.
#[test]
fn opt_out_key_folds_all_normalizer_prefixes_not_just_home() {
    let _lock = key_test_lock();
    if !rustc_available() {
        return;
    }
    let old_var = std::env::var_os("KACHE_RUSTC_PATH_NORMALIZE");
    let old_target = std::env::var_os("CARGO_TARGET_DIR");

    let ws = tempfile::tempdir().unwrap();
    let src = ws.path().join("lib.rs");
    std::fs::write(&src, "pub fn f() {}\n").unwrap();
    let target_a = tempfile::tempdir().unwrap();
    let target_b = tempfile::tempdir().unwrap();
    // Absolute source (same for both variants) so the pre-pass finds it
    // regardless of cwd; $CARGO_TARGET_DIR is then the only thing that varies.
    let args = base_args(&src);

    // Build the normalizer AFTER setting CARGO_TARGET_DIR so its `<TARGET>`
    // rule reflects the current target dir (from_env reads the env).
    let key = || {
        let parsed = RustcArgs::parse(&args).unwrap();
        let fh = FileHasher::new();
        let pn = PathNormalizer::from_env(Some(ws.path()));
        compute_cache_key(&parsed, &fh, &pn, &KeyEnv::default()).unwrap()
    };

    // SAFETY: env access is serialized by the process-state test lock; restored below.
    unsafe { std::env::set_var("KACHE_RUSTC_PATH_NORMALIZE", "0") };
    unsafe { std::env::set_var("CARGO_TARGET_DIR", target_a.path()) };
    let optout_a = key();
    unsafe { std::env::set_var("CARGO_TARGET_DIR", target_b.path()) };
    let optout_b = key();

    restore_env_var("KACHE_RUSTC_PATH_NORMALIZE", None);
    unsafe { std::env::set_var("CARGO_TARGET_DIR", target_a.path()) };
    let default_a = key();
    unsafe { std::env::set_var("CARGO_TARGET_DIR", target_b.path()) };
    let default_b = key();

    restore_env_var("KACHE_RUSTC_PATH_NORMALIZE", old_var);
    restore_env_var("CARGO_TARGET_DIR", old_target);

    assert_ne!(
        optout_a, optout_b,
        "opt-out key must fold the raw $CARGO_TARGET_DIR prefix (OUT_DIR lives under it)"
    );
    assert_eq!(
        default_a, default_b,
        "default build normalizes $CARGO_TARGET_DIR to <TARGET>, so it stays portable"
    );
}

/// Coverage builds skip remap injection too (llvm-cov / tarpaulin need real
/// paths in the profraw), so they bake real machine-local paths into DWARF
/// exactly like the `KACHE_RUSTC_PATH_NORMALIZE=0` opt-out. Their `remap:none`
/// key must therefore be path-local as well, or a shared cache serves one
/// checkout's real-path coverage artifact to another (the coverage analog of
/// kunobi-ninja/kache#480). Pins it: two coverage builds differing only in
/// cwd must get different keys.
#[test]
fn coverage_key_is_path_local() {
    let _lock = key_test_lock();
    if !rustc_available() {
        return;
    }
    let old_cwd = std::env::current_dir().unwrap();
    // Force the opt-out OFF so this test exercises the COVERAGE `remap:none`
    // path specifically. If `KACHE_RUSTC_PATH_NORMALIZE=0` were set in the
    // ambient env, `path_normalize_disabled` would be true and the fold
    // would fire via the opt-out — passing even if coverage regressed to the
    // old opt-out-only condition. Removing it pins the coverage path.
    let old_var = std::env::var_os("KACHE_RUSTC_PATH_NORMALIZE");
    restore_env_var("KACHE_RUSTC_PATH_NORMALIZE", None);

    let dir_a = crate::test_support::cwd_dir();
    let dir_b = crate::test_support::cwd_dir();
    std::fs::write(dir_a.join("lib.rs"), "pub fn f() {}\n").unwrap();
    std::fs::write(dir_b.join("lib.rs"), "pub fn f() {}\n").unwrap();
    let mut args = base_args(Path::new("lib.rs"));
    args.push("-Cinstrument-coverage".to_string());

    // Sanity-check the fixture is the coverage path, not the opt-out path.
    let parsed = RustcArgs::parse(&args).unwrap();
    assert!(parsed.has_coverage_instrumentation());
    assert!(
        !parsed.path_normalize_disabled,
        "test must exercise the coverage remap:none path, not the opt-out path"
    );

    std::env::set_current_dir(&dir_a).unwrap();
    let cov_a = key_for(&args);
    std::env::set_current_dir(&dir_b).unwrap();
    let cov_b = key_for(&args);

    std::env::set_current_dir(&old_cwd).unwrap();
    restore_env_var("KACHE_RUSTC_PATH_NORMALIZE", old_var);

    assert_ne!(
        cov_a, cov_b,
        "coverage builds bake real paths, so their keys must be cwd-local"
    );
}

#[test]
fn key_rustc_bootstrap_presence_changes_key_but_empty_is_identity() {
    let _lock = key_test_lock();
    if !rustc_available() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("lib.rs");
    std::fs::write(&src, "pub fn f() {}\n").unwrap();
    let args = base_args(&src);

    let key_unset = key_with(&args, &KeyEnv::default());
    // Empty must hash identically to unset: that is what keeps existing
    // caches valid (no CACHE_KEY_VERSION bump for the common case).
    let key_empty = key_with(&args, &env_with("RUSTC_BOOTSTRAP", ""));
    let key_set = key_with(&args, &env_with("RUSTC_BOOTSTRAP", "1"));
    let key_other = key_with(&args, &env_with("RUSTC_BOOTSTRAP", "some_crate"));

    assert_eq!(
        key_unset, key_empty,
        "empty RUSTC_BOOTSTRAP must equal unset"
    );
    assert_ne!(key_unset, key_set, "RUSTC_BOOTSTRAP=1 must change the key");
    assert_ne!(
        key_set, key_other,
        "different RUSTC_BOOTSTRAP values must differ"
    );
}

#[test]
fn key_cargo_encoded_rustflags_changes_key() {
    // cargo passes flags via CARGO_ENCODED_RUSTFLAGS (\x1f-separated); they
    // affect codegen, so they must be folded into the key.
    let _lock = key_test_lock();
    if !rustc_available() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("lib.rs");
    std::fs::write(&src, "pub fn f() {}\n").unwrap();
    let args = base_args(&src);

    let key_unset = key_with(&args, &KeyEnv::default());
    let flags = |value| env_with("CARGO_ENCODED_RUSTFLAGS", value);
    let key_set = key_with(&args, &flags("-C\x1ftarget-cpu=native"));
    let key_other = key_with(&args, &flags("-C\x1ftarget-cpu=x86-64-v3"));

    assert_ne!(
        key_unset, key_set,
        "setting CARGO_ENCODED_RUSTFLAGS must change the key"
    );
    assert_ne!(
        key_set, key_other,
        "different encoded rustflags must diverge the key"
    );
}

#[test]
fn key_cargo_cfg_env_changes_key() {
    // CARGO_CFG_* vars (cargo's reflection of `--cfg`) are folded into the
    // key so a build-script cfg change diverges it.
    let _lock = key_test_lock();
    if !rustc_available() {
        return;
    }
    let var = "CARGO_CFG_KACHE_TEST_FLAG";
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("lib.rs");
    std::fs::write(&src, "pub fn f() {}\n").unwrap();
    let args = base_args(&src);

    let key_unset = key_with(&args, &KeyEnv::default());
    let key_set = key_with(&args, &env_with(var, "1"));
    let key_other = key_with(&args, &env_with(var, "2"));

    assert_ne!(key_unset, key_set, "a CARGO_CFG_* var must change the key");
    assert_ne!(
        key_set, key_other,
        "a different CARGO_CFG_* value must diverge the key"
    );
}

// ── "should change" cases — varying a codegen-affecting input ──

#[cfg(unix)]
#[test]
fn key_matrix_rustc_version_changes_key() {
    let _lock = key_test_lock();
    if !rustc_available() {
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let rustc_a = write_rustc_version_wrapper(
        dir.path(),
        "toolchain-a",
        "rustc 1.95.0-test-a\nbinary: test-a\ncommit-hash: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    );
    let rustc_b = write_rustc_version_wrapper(
        dir.path(),
        "toolchain-b",
        "rustc 1.95.0-test-b\nbinary: test-b\ncommit-hash: bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    );

    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let mut args_a = base_args(&source);
    args_a[0] = rustc_a.to_string_lossy().into_owned();
    let mut args_b = base_args(&source);
    args_b[0] = rustc_b.to_string_lossy().into_owned();

    assert_ne!(
        key_for(&args_a),
        key_for(&args_b),
        "`rustc --version --verbose` output must affect the cache key"
    );
}

#[test]
fn key_matrix_manifest_dir_runtime_env_path_changes_key_across_workspaces() {
    let _lock = key_test_lock();
    if !rustc_available() {
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let workspace_a = dir.path().join("checkout-a");
    let workspace_b = dir.path().join("checkout-b");

    fn write_helper(workspace: &Path) -> PathBuf {
        let src = workspace.join("helper/src");
        std::fs::create_dir_all(&src).unwrap();
        let lib = src.join("lib.rs");
        std::fs::write(
            &lib,
            r#"pub fn manifest_dir() -> &'static str {
    env!("CARGO_MANIFEST_DIR")
}
"#,
        )
        .unwrap();
        lib
    }

    let source_a = write_helper(&workspace_a);
    let source_b = write_helper(&workspace_b);

    let manifest_a = workspace_a.join("helper").canonicalize().unwrap();
    let env_a = client_invocation(
        &workspace_a,
        &[
            ("CARGO_MANIFEST_DIR", Some(manifest_a.as_os_str())),
            ("OUT_DIR", None),
        ],
    );
    let parsed_a = RustcArgs::parse_for(&base_args(&source_a), &env_a).unwrap();
    let fh_a = FileHasher::new().with_invocation_env(&env_a);
    let pn_a = PathNormalizer::from_invocation(Some(&workspace_a), &env_a);
    let key_a =
        compute_cache_key(&parsed_a, &fh_a, &pn_a, &KeyEnv::from_invocation(&env_a)).unwrap();

    let manifest_b = workspace_b.join("helper").canonicalize().unwrap();
    let env_b = client_invocation(
        &workspace_b,
        &[
            ("CARGO_MANIFEST_DIR", Some(manifest_b.as_os_str())),
            ("OUT_DIR", None),
        ],
    );
    let parsed_b = RustcArgs::parse_for(&base_args(&source_b), &env_b).unwrap();
    let fh_b = FileHasher::new().with_invocation_env(&env_b);
    let pn_b = PathNormalizer::from_invocation(Some(&workspace_b), &env_b);
    let key_b =
        compute_cache_key(&parsed_b, &fh_b, &pn_b, &KeyEnv::from_invocation(&env_b)).unwrap();

    assert_ne!(
        key_a, key_b,
        "CARGO_MANIFEST_DIR is a runtime env! value and must stay checkout-specific"
    );
}

#[test]
fn key_matrix_out_dir_include_pattern_stays_stable_across_workspaces() {
    let _lock = key_test_lock();
    if !rustc_available() {
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let workspace_a = dir.path().join("checkout-a");
    let workspace_b = dir.path().join("checkout-b");

    fn write_generated_include_crate(workspace: &Path) -> (PathBuf, PathBuf) {
        let src = workspace.join("src");
        let out_dir = workspace.join("target/debug/build/include-crate/out");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&out_dir).unwrap();

        let generated = out_dir.join("generated.rs");
        std::fs::write(&generated, b"pub fn generated() -> u8 { 7 }\n").unwrap();

        let lib = src.join("lib.rs");
        std::fs::write(
            &lib,
            r#"include!(concat!(env!("OUT_DIR"), "/generated.rs"));

pub fn value() -> u8 {
    generated()
}
"#,
        )
        .unwrap();
        (lib, out_dir)
    }

    let (source_a, out_a) = write_generated_include_crate(&workspace_a);
    let (source_b, out_b) = write_generated_include_crate(&workspace_b);

    let out_a = out_a.canonicalize().unwrap();
    let env_a = client_invocation(
        &workspace_a,
        &[
            ("OUT_DIR", Some(out_a.as_os_str())),
            ("CARGO_MANIFEST_DIR", Some(workspace_a.as_os_str())),
        ],
    );
    let parsed_a = RustcArgs::parse_for(&base_args(&source_a), &env_a).unwrap();
    let fh_a = FileHasher::new().with_invocation_env(&env_a);
    let pn_a = PathNormalizer::from_invocation(Some(&workspace_a), &env_a);
    let key_a =
        compute_cache_key(&parsed_a, &fh_a, &pn_a, &KeyEnv::from_invocation(&env_a)).unwrap();

    let out_b = out_b.canonicalize().unwrap();
    let env_b = client_invocation(
        &workspace_b,
        &[
            ("OUT_DIR", Some(out_b.as_os_str())),
            ("CARGO_MANIFEST_DIR", Some(workspace_b.as_os_str())),
        ],
    );
    let parsed_b = RustcArgs::parse_for(&base_args(&source_b), &env_b).unwrap();
    let fh_b = FileHasher::new().with_invocation_env(&env_b);
    let pn_b = PathNormalizer::from_invocation(Some(&workspace_b), &env_b);
    let key_b =
        compute_cache_key(&parsed_b, &fh_b, &pn_b, &KeyEnv::from_invocation(&env_b)).unwrap();

    assert_eq!(
        key_a, key_b,
        "OUT_DIR include!() paths should stay portable across workspaces"
    );
}

#[test]
fn key_matrix_out_dir_dual_pattern_diverges_across_workspaces() {
    let _lock = key_test_lock();
    if !rustc_available() {
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let workspace_a = dir.path().join("checkout-a");
    let workspace_b = dir.path().join("checkout-b");

    fn write_dual_pattern_crate(workspace: &Path) -> (PathBuf, PathBuf) {
        let src = workspace.join("src");
        let out_dir = workspace.join("target/debug/build/dual-crate/out");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&out_dir).unwrap();

        let generated = out_dir.join("generated.rs");
        std::fs::write(&generated, b"pub fn generated() -> u8 { 7 }\n").unwrap();

        let lib = src.join("lib.rs");
        std::fs::write(
            &lib,
            r#"include!(concat!(env!("OUT_DIR"), "/generated.rs"));

pub const OUT_DIR_AT_COMPILE_TIME: &str = env!("OUT_DIR");

pub fn value() -> (&'static str, u8) {
    (OUT_DIR_AT_COMPILE_TIME, generated())
}
"#,
        )
        .unwrap();
        (lib, out_dir)
    }

    let (source_a, out_a) = write_dual_pattern_crate(&workspace_a);
    let (source_b, out_b) = write_dual_pattern_crate(&workspace_b);

    let out_a = out_a.canonicalize().unwrap();
    let env_a = client_invocation(
        &workspace_a,
        &[
            ("OUT_DIR", Some(out_a.as_os_str())),
            ("CARGO_MANIFEST_DIR", Some(workspace_a.as_os_str())),
        ],
    );
    let parsed_a = RustcArgs::parse_for(&base_args(&source_a), &env_a).unwrap();
    let fh_a = FileHasher::new().with_invocation_env(&env_a);
    let pn_a = PathNormalizer::from_invocation(Some(&workspace_a), &env_a);
    let key_a =
        compute_cache_key(&parsed_a, &fh_a, &pn_a, &KeyEnv::from_invocation(&env_a)).unwrap();

    let out_b = out_b.canonicalize().unwrap();
    let env_b = client_invocation(
        &workspace_b,
        &[
            ("OUT_DIR", Some(out_b.as_os_str())),
            ("CARGO_MANIFEST_DIR", Some(workspace_b.as_os_str())),
        ],
    );
    let parsed_b = RustcArgs::parse_for(&base_args(&source_b), &env_b).unwrap();
    let fh_b = FileHasher::new().with_invocation_env(&env_b);
    let pn_b = PathNormalizer::from_invocation(Some(&workspace_b), &env_b);
    let key_b =
        compute_cache_key(&parsed_b, &fh_b, &pn_b, &KeyEnv::from_invocation(&env_b)).unwrap();

    assert_ne!(
        key_a, key_b,
        "OUT_DIR dual pattern must stay checkout-specific: include!() alone is path-only, \
             but env!(\"OUT_DIR\") as a runtime value bakes the absolute path into the artifact"
    );
}

#[test]
fn key_matrix_emit_changes_key() {
    // `cargo check` runs rustc --emit=metadata (-> .rmeta);
    // `cargo build` runs --emit=link (-> .rlib). Same crate, same
    // everything else the key hashes => without hashing `emit` the
    // two collide and a check entry could be served to a build.
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let mut metadata = base_args(&source);
    metadata.push("--emit=metadata".to_string());
    let mut link = base_args(&source);
    link.push("--emit=link".to_string());

    assert_ne!(
        key_for(&metadata),
        key_for(&link),
        "`--emit=metadata` vs `--emit=link` must produce different keys"
    );
}

#[test]
fn key_matrix_opt_level_changes_key() {
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let mut o0 = base_args(&source);
    o0.extend(["-C".to_string(), "opt-level=0".to_string()]);
    let mut o3 = base_args(&source);
    o3.extend(["-C".to_string(), "opt-level=3".to_string()]);

    assert_ne!(
        key_for(&o0),
        key_for(&o3),
        "`-C opt-level` must affect the key"
    );
}

#[test]
fn key_matrix_debug_assertions_changes_key() {
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let mut on = base_args(&source);
    on.extend(["-C".to_string(), "debug-assertions=on".to_string()]);
    let mut off = base_args(&source);
    off.extend(["-C".to_string(), "debug-assertions=off".to_string()]);

    assert_ne!(
        key_for(&on),
        key_for(&off),
        "`-C debug-assertions` must affect the key"
    );
}

#[test]
fn key_matrix_cfg_changes_key() {
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let base = base_args(&source);
    let mut with_cfg = base_args(&source);
    with_cfg.extend(["--cfg".to_string(), "extra_feature".to_string()]);

    assert_ne!(
        key_for(&base),
        key_for(&with_cfg),
        "a `--cfg` value must affect the key"
    );
}

#[test]
fn key_matrix_feature_changes_key() {
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let mut std_feat = base_args(&source);
    std_feat.extend(["--cfg".to_string(), "feature=\"std\"".to_string()]);
    let mut both = std_feat.clone();
    both.extend(["--cfg".to_string(), "feature=\"derive\"".to_string()]);

    assert_ne!(
        key_for(&std_feat),
        key_for(&both),
        "adding a feature must affect the key"
    );
}

#[test]
fn key_matrix_edition_changes_key() {
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let mut e2018 = base_args(&source);
    e2018.retain(|a| a != "--edition=2021");
    e2018.push("--edition=2018".to_string());
    let e2021 = base_args(&source); // already --edition=2021

    assert_ne!(
        key_for(&e2018),
        key_for(&e2021),
        "`--edition` must affect the key"
    );
}

#[test]
fn key_matrix_target_changes_key() {
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    // Two distinct triples — neither needs to be installed; the
    // key hashes the `--target` string, it does not invoke a
    // cross-compile.
    let mut t1 = base_args(&source);
    t1.push("--target=x86_64-unknown-linux-gnu".to_string());
    let mut t2 = base_args(&source);
    t2.push("--target=aarch64-apple-darwin".to_string());

    assert_ne!(
        key_of_flags(&t1),
        key_of_flags(&t2),
        "`--target` must affect the key"
    );
}

#[test]
fn key_matrix_crate_type_changes_key() {
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let rlib = base_args(&source); // --crate-type lib
    let mut staticlib = base_args(&source);
    for a in staticlib.iter_mut() {
        if a == "lib" {
            *a = "staticlib".to_string();
        }
    }

    assert_ne!(
        key_for(&rlib),
        key_for(&staticlib),
        "`--crate-type` must affect the key"
    );
}

#[test]
fn key_matrix_rustflags_env_changes_key() {
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let args = base_args(&source);

    let key_none = key_with(&args, &KeyEnv::default());
    let key_set = key_with(&args, &env_with("RUSTFLAGS", "-C target-cpu=native"));

    assert_ne!(key_none, key_set, "`RUSTFLAGS` env var must affect the key");
}

/// Direct test of the `normalize_rustflags` helper.
#[test]
fn normalize_rustflags_collapses_whitespace() {
    assert_eq!(normalize_rustflags("-C a -C b"), "-C a -C b");
    // Multiple spaces between tokens → single space.
    assert_eq!(normalize_rustflags("-C a    -C b"), "-C a -C b");
    // Leading / trailing whitespace stripped.
    assert_eq!(normalize_rustflags("  -C a   -C b  "), "-C a -C b");
    // Mixed whitespace (tabs, newlines) treated as whitespace.
    assert_eq!(normalize_rustflags("-C a\t\t-C b"), "-C a -C b");
    // Order is preserved (rustc resolves later flags over earlier ones).
    assert_eq!(normalize_rustflags("-Cfoo=b   -Cfoo=a"), "-Cfoo=b -Cfoo=a");
    assert_ne!(
        normalize_rustflags("-Cfoo=a -Cfoo=b"),
        normalize_rustflags("-Cfoo=b -Cfoo=a")
    );
}

/// Direct test of the `scrub_remap_from_prefixes` helper.
#[test]
fn scrub_remap_from_prefixes_collapses_from_keeps_to() {
    let scrub = |s: &str| scrub_remap_from_prefixes(s.split_whitespace()).join(" ");

    // The core case: two checkouts converge, TO preserved.
    assert_eq!(
        scrub("--remap-path-prefix=/abs/clone-a/=/topsrcdir/"),
        "--remap-path-prefix=<REMAP_FROM>=/topsrcdir/"
    );
    assert_eq!(
        scrub("--remap-path-prefix=/abs/clone-a/=/topsrcdir/"),
        scrub("--remap-path-prefix=/abs/clone-b/=/topsrcdir/"),
        "different checkout `from` paths must collapse identically"
    );

    // Space-separated form: value is the next token.
    assert_eq!(
        scrub("--remap-path-prefix /abs/clone-a/=/topsrcdir/"),
        "--remap-path-prefix <REMAP_FROM>=/topsrcdir/"
    );

    // The clang `-f*-prefix-map` family (equals form).
    for flag in [
        "-ffile-prefix-map",
        "-fdebug-prefix-map",
        "-fmacro-prefix-map",
    ] {
        assert_eq!(
            scrub(&format!("{flag}=/abs/clone-a/=/virt/")),
            format!("{flag}=<REMAP_FROM>=/virt/")
        );
    }

    // Split on the LAST `=` (FROM may contain `=`), matching rustc/clang.
    assert_eq!(
        scrub("--remap-path-prefix=/a=b/clone-a/=/topsrcdir/"),
        "--remap-path-prefix=<REMAP_FROM>=/topsrcdir/"
    );

    // Changing TO must NOT be scrubbed away — it stays in the result.
    assert_ne!(
        scrub("--remap-path-prefix=/abs/clone-a/=/topsrcdir/"),
        scrub("--remap-path-prefix=/abs/clone-a/=/other/")
    );

    // Non-remap flags pass through verbatim.
    assert_eq!(
        scrub("-C opt-level=2 -C debuginfo=2"),
        "-C opt-level=2 -C debuginfo=2"
    );
    // A remap value with no `=` is malformed and left untouched.
    assert_eq!(
        scrub("--remap-path-prefix=garbage"),
        "--remap-path-prefix=garbage"
    );
}

#[test]
fn normalize_direct_remap_normalizes_known_from_but_keeps_to() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    let workspace = PathBuf::from(crate::path_normalizer::canonical_string(&workspace).unwrap());
    let normalizer = PathNormalizer::from_env(Some(&workspace));
    let from = workspace.join("dir=with=equals");
    let to = workspace.join("literal-to");
    let value = format!("{}={}", from.display(), to.display());

    assert_eq!(
        normalize_direct_remap_value(&value, &normalizer),
        format!(
            "{}={}",
            Path::new("<WORKSPACE>").join("dir=with=equals").display(),
            to.display()
        ),
        "only FROM is normalized; TO remains verbatim"
    );
    assert_eq!(
        normalize_direct_remap_value("malformed", &normalizer),
        "malformed"
    );
}

#[test]
fn key_matrix_direct_remap_path_prefix_is_keyed_portably_and_in_order() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let none = key_of_flags(&flag_base(&source, &[]));
    let separated = key_of_flags(&flag_base(
        &source,
        &["--remap-path-prefix", "/work/clone-a=/virtual/src"],
    ));
    let attached = key_of_flags(&flag_base(
        &source,
        &["--remap-path-prefix=/work/clone-a=/virtual/src"],
    ));
    let unrelated_from = key_of_flags(&flag_base(
        &source,
        &["--remap-path-prefix=/work/clone-b=/virtual/src"],
    ));
    let other_target = key_of_flags(&flag_base(
        &source,
        &["--remap-path-prefix=/work/clone-a=/virtual/other"],
    ));
    let remap_root = format!("--remap-path-prefix={}=/virtual/root", dir.path().display());
    let remap_source = format!("--remap-path-prefix={}=/virtual/source", source.display());
    let order_ab = key_of_flags(&flag_base(&source, &[&remap_root, &remap_source]));
    let order_ba = key_of_flags(&flag_base(&source, &[&remap_source, &remap_root]));

    assert_ne!(none, separated, "adding a direct remap must change the key");
    assert_eq!(separated, attached, "both rustc spellings are equivalent");
    assert_ne!(
        separated, unrelated_from,
        "without a matching normalization rule, FROM remains semantic"
    );
    assert_ne!(
        separated, other_target,
        "the remap target is embedded in artifacts and must remain key-visible"
    );
    assert_ne!(order_ab, order_ba, "overlapping remap order is semantic");

    let clone_a = dir.path().join("clone-a");
    let clone_b = dir.path().join("clone-b");
    std::fs::create_dir_all(&clone_a).unwrap();
    std::fs::create_dir_all(&clone_b).unwrap();
    let portable_key = |workspace: &Path| {
        let workspace = workspace.canonicalize().unwrap();
        let remap = format!("--remap-path-prefix={}=/virtual/src", workspace.display());
        let mut parsed = RustcArgs::parse(&flag_base(&source, &[&remap])).unwrap();
        parsed.source_file = None;
        compute_cache_key(
            &parsed,
            &FileHasher::new(),
            &PathNormalizer::from_env(Some(&workspace)),
            &KeyEnv::default(),
        )
        .unwrap()
    };
    assert_eq!(
        portable_key(&clone_a),
        portable_key(&clone_b),
        "known workspace prefixes normalize portably across checkouts"
    );
}

#[test]
fn key_matrix_remap_path_scope_keys_every_occurrence_in_order() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let key = |extra: &[&str]| key_of_flags(&flag_base(&source, extra));

    let none = key(&[]);
    let all = key(&["--remap-path-scope=all"]);
    let object = key(&["--remap-path-scope=object"]);
    assert_ne!(none, all, "adding a scope must change the key");
    assert_ne!(none, object, "adding a scope must change the key");
    assert_ne!(all, object, "the scope decides which outputs keep a path");
    assert_eq!(
        object,
        key(&["--remap-path-scope", "object"]),
        "both rustc spellings are equivalent"
    );

    // Rustc refuses the flag twice. A hit on the key of one of the values would
    // hide that error.
    let all_object = key(&["--remap-path-scope=all", "--remap-path-scope=object"]);
    let object_all = key(&["--remap-path-scope=object", "--remap-path-scope=all"]);
    assert_ne!(all_object, object, "a repeat is not its last value");
    assert_ne!(all_object, all, "a repeat is not its first value");
    assert_ne!(all_object, object_all, "a repeat keeps its order");
}

/// kunobi-ninja/kache#2307: Cargo's `trim-paths` passes `--remap-path-scope` to
/// every crate, and each one logged the unknown-flag warning.
#[test]
fn remap_path_scope_is_not_reported_as_an_unmodeled_flag() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let log = |flag: &str| with_key_trace(|| key_of_flags(&flag_base(&source, &[flag]))).1;

    let known = log("--remap-path-scope=all");
    assert!(
        known.contains("[key:mylib] argv --remap-path-scope=all"),
        "{known}"
    );
    assert!(!known.contains("unmodeled rustc flag"), "{known}");
    let unknown = log("--future-kache-flag=all");
    assert!(
        unknown.contains("1 unmodeled rustc flag(s)")
            && unknown.contains("--future-kache-flag=all"),
        "{unknown}"
    );
}

/// The cross-checkout fix (v14): a build system's own `--remap-path-prefix`
/// (Firefox `--enable-path-remapping`) carries the checkout path on its
/// `from` side, so two clones at different paths must still hash identically
/// — and changing the stable `to` target must still diverge the key.
#[test]
fn key_matrix_rustflags_remap_path_prefix_stable_across_checkouts() {
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let args = base_args(&source);

    let key = |flags| key_with(&args, &env_with("RUSTFLAGS", flags));
    let key_a = key("--remap-path-prefix=/work/clone-a/=/topsrcdir/");
    let key_b = key("--remap-path-prefix=/work/clone-b/=/topsrcdir/");
    // Same flag, different stable target → must diverge.
    let key_other_to = key("--remap-path-prefix=/work/clone-a/=/elsewhere/");

    assert_eq!(
        key_a, key_b,
        "different checkout paths under the same remap target must not change the key"
    );
    assert_ne!(
        key_a, key_other_to,
        "changing the remap target (`to`) must still change the key"
    );
}

/// Cosmetic whitespace differences between cargo / mach assemblies
/// of the same logical RUSTFLAGS must not change the cache key.
/// Firefox bench surfaced this as the dominant source of leaf
/// cache-key divergence; this test pins the fix.
#[test]
fn key_matrix_rustflags_whitespace_does_not_change_key() {
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();
    let args = base_args(&source);

    let key = |flags| key_with(&args, &env_with("RUSTFLAGS", flags));
    let key_tight = key("-C debuginfo=2 -C codegen-units=1");
    // Same flags, cosmetically different whitespace.
    let key_loose = key("-C debuginfo=2    -C codegen-units=1");
    // Same flags, leading whitespace.
    let key_padded = key("  -C debuginfo=2 -C codegen-units=1  ");

    assert_eq!(
        key_tight, key_loose,
        "RUSTFLAGS extra-whitespace must not change the key"
    );
    assert_eq!(
        key_tight, key_padded,
        "RUSTFLAGS leading/trailing whitespace must not change the key"
    );
}

// Diagnostic presentation and lint outcomes are part of the cached result.
// These tests distinguish them from flags that leave that result unchanged.

#[test]
fn key_matrix_outcome_lint_configuration_changes_key() {
    // `-D warnings` promotes warnings to hard errors: two builds
    // differing only here can disagree about whether the compile
    // succeeded while emitting byte-identical objects on success.
    // Since a hit replays success, the key MUST move (review
    // finding #2) — otherwise an entry stored without the gate
    // serves green to a build the gate should have failed.
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let base = base_args(&source);
    let mut with_lint = base_args(&source);
    with_lint.extend(["-D".to_string(), "warnings".to_string()]);
    let mut with_forbid = base_args(&source);
    with_forbid.extend(["--forbid".to_string(), "warnings".to_string()]);
    let mut with_cap = base_args(&source);
    with_cap.extend(["--cap-lints".to_string(), "allow".to_string()]);
    let mut with_attached = base_args(&source);
    with_attached.push("-Dwarnings".to_string());
    let mut with_warn = base_args(&source);
    with_warn.extend(["-W".to_string(), "unused".to_string()]);
    let mut with_allow = base_args(&source);
    with_allow.extend(["-A".to_string(), "dead_code".to_string()]);
    let mut with_check_cfg = base_args(&source);
    with_check_cfg.extend(["--check-cfg".to_string(), "cfg(foo)".to_string()]);
    let mut with_other_check_cfg = base_args(&source);
    with_other_check_cfg.push("--check-cfg=cfg(bar)".to_string());

    assert_ne!(
        key_for(&base),
        key_for(&with_lint),
        "an outcome-affecting lint gate (`-D warnings`) changes whether \
             the compile fails and MUST change the key"
    );
    assert_ne!(
        key_for(&base),
        key_for(&with_forbid),
        "`--forbid` is outcome-affecting and must change the key"
    );
    assert_ne!(
        key_for(&base),
        key_for(&with_cap),
        "`--cap-lints` re-levels every lint and must change the key"
    );
    assert_ne!(
        key_for(&with_lint),
        key_for(&with_attached),
        "separated (`-D warnings`) and attached (`-Dwarnings`) spellings \
             carry different tokens; each keys distinctly by design"
    );
    assert_ne!(
        key_for(&base),
        key_for(&with_warn),
        "-W can activate a lint that a deny group makes fatal"
    );
    assert_ne!(
        key_for(&base),
        key_for(&with_allow),
        "-A can relax an otherwise fatal lint"
    );
    assert_ne!(
        key_for(&base),
        key_for(&with_check_cfg),
        "--check-cfg controls the unexpected_cfgs outcome"
    );
    assert_ne!(
        key_for(&with_check_cfg),
        key_for(&with_other_check_cfg),
        "different accepted cfg sets must not share a key"
    );
}

#[test]
fn check_cfg_values_are_not_path_normalized() {
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let root = tempfile::tempdir().unwrap();
    let key_at = |workspace: &Path, with_check_cfg: bool| {
        std::fs::create_dir_all(workspace).unwrap();
        let source = workspace.join("lib.rs");
        std::fs::write(&source, b"pub fn hello() {}").unwrap();
        let mut args = base_args(&source);
        if with_check_cfg {
            let semantic_path = workspace
                .join("generated")
                .to_string_lossy()
                .replace('\\', "/");
            args.extend([
                "--check-cfg".to_string(),
                format!("cfg(build_path, values(\"{semantic_path}\"))"),
            ]);
        }
        let parsed = RustcArgs::parse(&args).unwrap();
        compute_cache_key(
            &parsed,
            &FileHasher::new(),
            &PathNormalizer::from_env(Some(workspace)),
            &KeyEnv::default(),
        )
        .unwrap()
    };

    let workspace_a = root.path().join("checkout-a");
    let workspace_b = root.path().join("checkout-b");
    assert_eq!(
        key_at(&workspace_a, false),
        key_at(&workspace_b, false),
        "the control must prove ordinary workspace paths normalize portably"
    );
    assert_ne!(
        key_at(&workspace_a, true),
        key_at(&workspace_b, true),
        "path-looking check-cfg values are semantic strings and must stay raw"
    );
}

#[test]
fn key_matrix_outcome_lint_gates_key_by_pairing_not_multiset() {
    // The gates are captured as a flat token stream, so folding them
    // sorted would collapse permutations that mean different things:
    // `-D unsafe_code -F warnings` denies unsafe_code (a `#[allow]` in
    // the crate can still re-allow it) and forbids warnings, while the
    // swap forbids unsafe_code (no `#[allow]` escape) and denies
    // warnings. Same token multiset, different outcomes — so the key
    // must distinguish them.
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let gated = |gates: &[&str]| {
        let mut args = base_args(&source);
        args.extend(gates.iter().map(|s| s.to_string()));
        key_for(&args)
    };

    assert_ne!(
        gated(&["-D", "unsafe_code", "-F", "warnings"]),
        gated(&["-F", "unsafe_code", "-D", "warnings"]),
        "swapping which lint is denied and which is forbidden changes \
             the outcome and MUST change the key"
    );
    // (`--force-warn` takes a single lint, never a group, so both sides
    // name concrete lints.)
    assert_ne!(
        gated(&["-D", "unused_mut", "--force-warn", "deprecated"]),
        gated(&["-D", "deprecated", "--force-warn", "unused_mut"]),
        "swapping the deny and force-warn targets changes the outcome \
             and MUST change the key"
    );
    // Argv order is kept as the conservative choice: rustc resolves
    // repeated levels for the same lint last-wins, so a reordered gate
    // list can be a different build. A given build config emits a stable
    // order, so preserving it costs no hits.
    assert_ne!(
        gated(&["-D", "warnings", "-A", "unused", "-D", "unused"]),
        gated(&["-D", "unused", "-A", "unused", "-D", "warnings"]),
        "gate order is preserved in the key"
    );
}

#[test]
fn key_matrix_error_format_changes_key() {
    // Hits replay diagnostics as well as artifact bytes.
    if !rustc_available() {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, b"pub fn hello() {}").unwrap();

    let base = base_args(&source);
    let mut with_fmt = base_args(&source);
    with_fmt.push("--error-format=json".to_string());

    assert_ne!(
        key_for(&base),
        key_for(&with_fmt),
        "`--error-format` must key the diagnostics a hit replays"
    );
}

/// A handed-over closure is visible until the next key takes it, so that key
/// knows to arm the too-new guard.
#[test]
fn a_provided_closure_is_pending_until_a_key_takes_it() {
    let _lock = key_test_lock();
    assert!(!dep_info_provided());
    provide_dep_info(
        DepInfo {
            source_files: vec![PathBuf::from("src/lib.rs")],
            env_deps: Vec::new(),
        },
        None,
    );
    assert!(dep_info_provided());
    let taken = PROVIDED_DEP_INFO.with(|cell| cell.borrow_mut().take());
    assert!(taken.is_some());
    assert!(!dep_info_provided());
}

#[test]
fn a_deferred_discovery_says_so_when_displayed() {
    let text = DeferredDiscovery { miss_certain: true }.to_string();
    assert!(text.contains("deferred"), "{text}");
    let error: anyhow::Error = DeferredDiscovery { miss_certain: true }.into();
    assert!(error.downcast_ref::<DeferredDiscovery>().is_some());
}

#[test]
fn a_shared_identity_needs_an_absolute_target_and_a_predictable_unit() {
    let _lock = key_test_lock();
    let _workspace = crate::config::tests::set_env_for_test(
        "CARGO_MANIFEST_DIR",
        Some(std::ffi::OsStr::new("/w/kt")),
    );
    let parse = |argv: &[&str]| {
        RustcArgs::parse(&argv.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("debug").join("deps");
    std::fs::create_dir_all(&out).unwrap();
    let out_str = out.to_str().unwrap();
    let eligible = parse(&[
        "rustc",
        "--crate-name",
        "kt",
        "src/lib.rs",
        "--out-dir",
        out_str,
    ]);
    assert!(rustc_shared_prediction_identity(&eligible).is_some());
    let relative = parse(&[
        "rustc",
        "--crate-name",
        "kt",
        "src/lib.rs",
        "--out-dir",
        "target/debug/deps",
    ]);
    assert!(
        rustc_shared_prediction_identity(&relative).is_none(),
        "a relative target directory is not shareable"
    );
    let with_macro = parse(&[
        "rustc",
        "--crate-name",
        "kt",
        "src/lib.rs",
        "--out-dir",
        out_str,
        "--extern",
        "my_macro=/t/debug/deps/libmy_macro-3.so",
    ]);
    assert!(
        rustc_shared_prediction_identity(&with_macro).is_none(),
        "a proc-macro dependency outside the registry is not predictable by closure alone"
    );
}

#[test]
fn a_discovery_identity_is_the_shared_one_when_predictions_are_on() {
    let _lock = key_test_lock();
    let parse = |argv: &[&str]| {
        RustcArgs::parse(&argv.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("debug").join("deps");
    std::fs::create_dir_all(&out).unwrap();
    let out_str = out.to_str().unwrap();
    let eligible = parse(&[
        "rustc",
        "--crate-name",
        "kt",
        "src/lib.rs",
        "--out-dir",
        out_str,
    ]);
    let with_macro = parse(&[
        "rustc",
        "--crate-name",
        "kt",
        "src/lib.rs",
        "--out-dir",
        out_str,
        "--extern",
        "my_macro=/t/debug/deps/libmy_macro-3.so",
    ]);
    let db = dir.path().join("index.db");
    let off = FileHasher::persistent(&db);
    assert_eq!(prediction_discovery_identity(&eligible, &off), None);
    let on = FileHasher::persistent(&db).with_input_predictions(true);
    let identity = prediction_discovery_identity(&eligible, &on).unwrap();
    assert_eq!(
        Some(identity.clone()),
        rustc_shared_prediction_identity(&eligible),
        "the shared spelling comes first"
    );
    assert!(!identity.is_empty());
    assert_eq!(
        prediction_discovery_identity(&with_macro, &on),
        None,
        "not shareable and not predictable: no flight"
    );
}

/// A record for a unit under the tree guard is usable only while the
/// crate tree it was made from is unchanged; a record without a tree
/// digest is not usable at all for such a unit.
#[test]
fn a_guarded_record_is_refused_when_the_tree_changed() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let package = dir
        .path()
        .join("registry")
        .join("src")
        .join("index-1")
        .join("kt-1.0.0");
    std::fs::create_dir_all(package.join("src")).unwrap();
    std::fs::write(package.join("src/lib.rs"), "pub fn v() {}\n").unwrap();
    let parse = |argv: &[&str]| {
        RustcArgs::parse(&argv.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
    };
    let out = dir.path().join("debug").join("deps");
    std::fs::create_dir_all(&out).unwrap();
    let with_macro = parse(&[
        "rustc",
        "--crate-name",
        "kt",
        package.join("src/lib.rs").to_str().unwrap(),
        "--out-dir",
        out.to_str().unwrap(),
        "--extern",
        "my_macro=/t/debug/deps/libmy_macro-3.so",
    ]);
    let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR");
    // SAFETY: the key test lock serialises environment edits.
    unsafe {
        std::env::set_var("CARGO_MANIFEST_DIR", &package);
        std::env::remove_var("OUT_DIR");
    }
    let on = FileHasher::persistent(&dir.path().join("index.db")).with_input_predictions(true);
    let tree = crate_tree_digest(&on).expect("a registry package has a tree digest");
    let identity = rustc_prediction_identity(&with_macro).unwrap();
    let closure = DepInfo {
        source_files: vec![package.join("src/lib.rs")],
        env_deps: Vec::new(),
    };

    on.record_input_prediction(&identity, Some("kt"), &closure, None);
    assert_eq!(
        predicted_key_inputs(&with_macro, &on, &mut None),
        Err(Rejection::NoRecord),
        "a record without a tree digest cannot guard a proc-macro unit"
    );

    on.record_input_prediction(&identity, Some("kt"), &closure, Some("stale".to_string()));
    assert_eq!(
        predicted_key_inputs(&with_macro, &on, &mut None),
        Err(Rejection::TreeChanged)
    );

    on.record_input_prediction(&identity, Some("kt"), &closure, Some(tree.clone()));
    let mut current_tree = None;
    let current = predicted_key_inputs(&with_macro, &on, &mut current_tree);
    assert_ne!(current, Err(Rejection::TreeChanged), "{current:?}");
    assert_ne!(current, Err(Rejection::NoRecord), "{current:?}");
    assert_eq!(current_tree.map(|guard| guard.digest), Some(tree));

    std::fs::write(package.join("extra.txt"), "read by the macro").unwrap();
    assert_eq!(
        predicted_key_inputs(&with_macro, &on, &mut None),
        Err(Rejection::TreeChanged),
        "a file added under the package changes the tree"
    );
    unsafe {
        match manifest_dir {
            Some(value) => std::env::set_var("CARGO_MANIFEST_DIR", value),
            None => std::env::remove_var("CARGO_MANIFEST_DIR"),
        }
    }
}

#[cfg(unix)]
#[test]
fn clippy_identity_reads_the_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let driver = dir.path().join("clippy-driver");
    kache_fs::testutil::write_executable(
        &driver,
        "#!/bin/sh\nread -r expected < clippy-version\n[ \"$expected\" = \"$CLIENT_VERSION\" ] || exit 17\nprintf '%s\\n' \"$CLIENT_VERSION\"\n",
    );
    let member = dir.path().join("member");
    std::fs::create_dir_all(&member).unwrap();
    std::fs::write(member.join("clippy.toml"), "msrv = \"1.70\"\n").unwrap();
    let other_member = dir.path().join("other-member");
    std::fs::create_dir_all(&other_member).unwrap();
    let other_config = "msrv = \"1.80\"\n";
    std::fs::write(other_member.join("clippy.toml"), other_config).unwrap();
    let invocation = |cwd: &Path, version: &str| {
        std::fs::write(cwd.join("clippy-version"), format!("{version}\n")).unwrap();
        InvocationEnv::from_parts(
            [
                ("CLIENT_VERSION", std::ffi::OsString::from(version)),
                ("KACHE_CACHE_DIR", cwd.join("cache").into_os_string()),
            ],
            Some(cwd.to_owned()),
            None,
            cwd.to_owned(),
        )
    };
    let mut first = invocation(dir.path(), "clippy 0.1.98 (abc 2026-09-01)");
    first.set("CARGO_MANIFEST_DIR", "member");
    first.set("CLIPPY_ARGS", "-Dwarnings");
    let first_key = KeyEnv::from_invocation(&first);
    let from_manifest = clippy_identity_for(&driver, &first_key, &first).unwrap();
    assert!(
        from_manifest.starts_with("clippy 0.1.98"),
        "{from_manifest}"
    );
    assert!(
        from_manifest.contains("config:clippy.toml:"),
        "{from_manifest}"
    );
    assert!(
        from_manifest.contains("CLIPPY_ARGS=-Dwarnings"),
        "{from_manifest}"
    );

    let second = invocation(&other_member, "clippy 0.1.99 (def 2026-10-01)");
    let from_cwd =
        clippy_identity_for(&driver, &KeyEnv::from_invocation(&second), &second).unwrap();
    assert!(from_cwd.starts_with("clippy 0.1.99"), "{from_cwd}");
    assert!(
        from_cwd.contains(&format!(
            "config:clippy.toml:{}",
            blake3::hash(other_config.as_bytes()).to_hex()
        )),
        "{from_cwd}"
    );
    assert!(from_cwd.contains("CLIPPY_ARGS unset"), "{from_cwd}");
    assert_eq!(
        clippy_identity_for(&driver, &first_key, &first).unwrap(),
        from_manifest
    );
}

#[cfg(unix)]
#[test]
fn libc_probes_use_the_clients_programs_and_expected_family() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("client-marker"), "").unwrap();
    let script = |name: &str, body: &str| {
        let prefix = "#!/bin/sh\n[ -f client-marker ] && [ \"$LC_ALL\" = C ] && [ \"$LANG\" = C ] || exit 41\n";
        kache_fs::testutil::write_executable(&root.path().join(name), format!("{prefix}{body}"));
    };
    script(
        "getconf",
        "[ \"$1\" = GNU_LIBC_VERSION ] || exit 42\nprintf 'glibc %s\\n' \"$GNU_VERSION\"\nexit \"${GNU_PROBE_EXIT:-0}\"\n",
    );
    script(
        "ldd",
        "[ \"$1\" = --version ] || exit 43\nprintf 'musl libc\\nVersion %s\\n' \"$MUSL_VERSION\" >&2\nexit 1\n",
    );
    let client = InvocationEnv::from_parts(
        [
            ("PATH", root.path().as_os_str().to_owned()),
            ("GNU_VERSION", "2.37".into()),
            ("MUSL_VERSION", "1.2.5".into()),
            ("LC_ALL", "client-locale".into()),
            ("LANG", "client-locale".into()),
        ],
        Some(root.path().to_owned()),
        None,
        root.path().to_owned(),
    );
    assert_eq!(
        probe_linux_libc_signature_for(LinuxLibcFamily::Gnu, &client).unwrap(),
        "2.37"
    );
    assert_eq!(
        probe_linux_libc_signature_for(LinuxLibcFamily::Musl, &client).unwrap(),
        "1.2.5"
    );
    let mut other = client.clone();
    other.set("GNU_VERSION", "2.40");
    assert_eq!(
        probe_linux_libc_signature_for(LinuxLibcFamily::Gnu, &other).unwrap(),
        "2.40"
    );
    other.set("GNU_PROBE_EXIT", "1");
    assert!(probe_linux_libc_signature_for(LinuxLibcFamily::Gnu, &other).is_err());
    assert_eq!(
        probe_linux_libc_signature_for(LinuxLibcFamily::Gnu, &client).unwrap(),
        "2.37"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn the_linux_libc_signature_names_the_running_libc() {
    let family = if cfg!(target_env = "musl") {
        LinuxLibcFamily::Musl
    } else {
        LinuxLibcFamily::Gnu
    };
    let signature = probe_linux_libc_signature(family).unwrap();
    assert!(!signature.is_empty());
    assert!(
        signature.chars().any(|c| c.is_ascii_digit()),
        "a version, not a label: {signature}"
    );
}

#[cfg(unix)]
#[test]
fn linker_identity_is_the_first_version_line_of_the_configured_linker() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    // SAFETY: the key test lock serialises environment edits.
    unsafe { std::env::set_var("KACHE_CACHE_DIR", dir.path()) };
    let linker = dir.path().join("my-ld");
    kache_fs::testutil::write_executable(
        &linker,
        "#!/bin/sh\necho 'my-ld 9.9'\necho 'second line'\n",
    );
    let parse = |argv: &[&str]| {
        RustcArgs::parse(&argv.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
    };
    let args = parse(&[
        "rustc",
        "src/lib.rs",
        "-C",
        &format!("linker={}", linker.display()),
    ]);
    let identity = get_linker_identity(&args);
    let missing = get_linker_identity(&parse(&[
        "rustc",
        "src/lib.rs",
        "-C",
        &format!("linker={}", dir.path().join("absent").display()),
    ]));
    unsafe { std::env::remove_var("KACHE_CACHE_DIR") };
    assert_eq!(identity.as_deref(), Some("my-ld 9.9"));
    assert_eq!(missing, None, "a linker that cannot run has no identity");
}

/// A driver that forwards `--version` to the `cc` its environment selects (a
/// link driver that only swaps the linker) answers for that compiler, so the
/// identity follows the environment. A memo keyed by the driver file served
/// the first environment's banner to every later one: two C drivers, one key.
#[cfg(unix)]
#[test]
fn a_forwarding_drivers_linker_identity_follows_path() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let driver = dir.path().join("link-driver");
    kache_fs::testutil::write_executable(&driver, "#!/bin/sh\nexec cc \"$@\"\n");
    for (host, banner) in [("host", "cc (GCC) 16.2.1"), ("shell", "gcc (GCC) 15.3.0")] {
        let bin = dir.path().join(host);
        std::fs::create_dir(&bin).unwrap();
        kache_fs::testutil::write_executable(
            &bin.join("cc"),
            format!("#!/bin/sh\necho '{banner}'\n"),
        );
    }
    let args = RustcArgs::parse(&[
        "rustc".to_string(),
        "src/main.rs".to_string(),
        "-C".to_string(),
        format!("linker={}", driver.display()),
    ])
    .unwrap();
    let identity_in = |bin: &str| {
        let env = InvocationEnv::from_parts(
            [
                ("PATH", dir.path().join(bin)),
                ("KACHE_CACHE_DIR", store.clone()),
            ],
            Some(dir.path().to_owned()),
            None,
            dir.path().to_owned(),
        );
        get_linker_identity_for(&args, &env)
    };
    assert_eq!(identity_in("host").as_deref(), Some("cc (GCC) 16.2.1"));
    assert_eq!(identity_in("shell").as_deref(), Some("gcc (GCC) 15.3.0"));
    // A repeated lookup can use the first environment's cached answer.
    std::fs::remove_file(dir.path().join("host/cc")).unwrap();
    assert_eq!(identity_in("host").as_deref(), Some("cc (GCC) 16.2.1"));
}

#[test]
fn a_key_that_read_an_undeclared_variable_is_refused() {
    let env = crate::key_env::KeyEnv::from_parts([("RUSTFLAGS", "-a")], None);
    assert_eq!(complete_key(&env, "k".into()).unwrap(), "k");
    let _ = env.var_os("PATH");
    let err = complete_key(&env, "k".into()).unwrap_err();
    assert!(err.to_string().contains("KEY_ENV_VARS"), "{err}");
}

/// Property tests for the key's two false-hit guards: every keyed input moves
/// the key, and what the key must ignore does not. Each case writes a small
/// crate (a root, module files, an OUT_DIR `include!`, two externs) and hands
/// its closure in through [`provide_dep_info`], so no rustc pre-pass runs.
mod properties {
    use super::*;
    use proptest::prelude::*;

    /// Codegen options, each with two non-default values.
    const CODEGEN: [(&str, [&str; 2]); 3] = [
        ("opt-level", ["1", "3"]),
        ("debuginfo", ["1", "2"]),
        ("codegen-units", ["3", "5"]),
    ];
    const CFGS: [&str; 3] = ["alpha", "beta", "gamma"];
    const FEATURES: [&str; 3] = ["std", "derive", "serde"];
    const RUSTFLAGS: [&str; 3] = ["--cfg=rf_a", "-Cdebug-assertions=on", "-Aunused"];
    const CARGO_CFGS: [&str; 2] = ["CARGO_CFG_PROP_A", "CARGO_CFG_PROP_B"];
    const ENV_DEPS: [&str; 2] = ["PROP_ENV_A", "PROP_ENV_B"];
    const EXTERNS: [&str; 2] = ["dep_a", "dep_b"];

    #[derive(Debug, Clone, PartialEq)]
    struct Unit {
        codegen: [Option<usize>; 3],
        cfgs: [bool; 3],
        features: [bool; 3],
        /// `sources[0]` is the crate root's text; the rest are module files.
        sources: Vec<String>,
        generated: String,
        out_dir_unit: String,
        rustflags: [bool; 3],
        cargo_cfgs: [Option<String>; 2],
        env_deps: [String; 2],
        externs: [Option<String>; 2],
    }

    fn text() -> impl Strategy<Value = String> {
        "[a-z0-9 ]{0,12}"
    }

    fn unit() -> impl Strategy<Value = Unit> {
        (
            prop::array::uniform3(prop::option::of(0..2usize)),
            prop::array::uniform3(any::<bool>()),
            prop::array::uniform3(any::<bool>()),
            prop::collection::vec(text(), 1..4),
            text(),
            "[a-f0-9]{4}",
            prop::array::uniform3(any::<bool>()),
            prop::array::uniform2(prop::option::of("[a-z0-9,]{0,6}")),
            prop::array::uniform2("[a-z0-9./]{0,6}"),
            prop::array::uniform2(prop::option::of(text())),
        )
            .prop_map(
                |(
                    codegen,
                    cfgs,
                    features,
                    sources,
                    generated,
                    out_dir_unit,
                    rustflags,
                    cargo_cfgs,
                    env_deps,
                    externs,
                )| Unit {
                    codegen,
                    cfgs,
                    features,
                    sources,
                    generated,
                    out_dir_unit,
                    rustflags,
                    cargo_cfgs,
                    env_deps,
                    externs,
                },
            )
    }

    /// One edit to one key-relevant input.
    #[derive(Debug, Clone)]
    enum Change {
        Codegen(usize),
        Cfg(usize),
        Feature(usize),
        Source(usize, String),
        Generated(String),
        OutDirUnit(String),
        Rustflag(usize),
        CargoCfg(usize, String),
        EnvDep(usize, String),
        Extern(usize, String),
    }

    fn change() -> impl Strategy<Value = Change> {
        prop_oneof![
            (0..3usize).prop_map(Change::Codegen),
            (0..3usize).prop_map(Change::Cfg),
            (0..3usize).prop_map(Change::Feature),
            (0..4usize, text()).prop_map(|(i, t)| Change::Source(i, t)),
            text().prop_map(Change::Generated),
            "[a-f0-9]{4}".prop_map(Change::OutDirUnit),
            (0..3usize).prop_map(Change::Rustflag),
            (0..2usize, "[a-z0-9,]{0,6}").prop_map(|(i, v)| Change::CargoCfg(i, v)),
            (0..2usize, "[a-z0-9./]{0,6}").prop_map(|(i, v)| Change::EnvDep(i, v)),
            (0..2usize, text()).prop_map(|(i, t)| Change::Extern(i, t)),
        ]
    }

    /// `unit` with `change` applied, or `None` when the edit is a no-op.
    fn apply(unit: &Unit, change: &Change) -> Option<Unit> {
        let mut next = unit.clone();
        match change {
            // Absent -> first value -> second value -> absent.
            Change::Codegen(i) => {
                next.codegen[*i] = match unit.codegen[*i] {
                    None => Some(0),
                    Some(0) => Some(1),
                    Some(_) => None,
                }
            }
            Change::Cfg(i) => next.cfgs[*i] = !unit.cfgs[*i],
            Change::Feature(i) => next.features[*i] = !unit.features[*i],
            Change::Source(i, t) => next.sources[i % unit.sources.len()] = t.clone(),
            Change::Generated(t) => next.generated = t.clone(),
            Change::OutDirUnit(u) => next.out_dir_unit = u.clone(),
            Change::Rustflag(i) => next.rustflags[*i] = !unit.rustflags[*i],
            Change::CargoCfg(i, v) => {
                next.cargo_cfgs[*i] = (unit.cargo_cfgs[*i].as_ref() != Some(v)).then(|| v.clone())
            }
            Change::EnvDep(i, v) => next.env_deps[*i] = v.clone(),
            Change::Extern(i, t) => {
                next.externs[*i] = (unit.externs[*i].as_ref() != Some(t)).then(|| t.clone())
            }
        }
        (next != *unit).then_some(next)
    }

    /// Deterministic shuffle; seed 0 keeps the order.
    fn shuffle<T>(items: &mut [T], seed: u64) {
        let mut state = seed;
        for i in (1..items.len()).rev() {
            if seed == 0 {
                return;
            }
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            items.swap(i, (state >> 33) as usize % (i + 1));
        }
    }

    /// Write `unit` under `root` and key it the way the wrapper does: the
    /// workspace and target rules from `root`, OUT_DIR in the snapshot, and the
    /// closure the compile would emit. `seed` reorders every input the key
    /// treats as a set.
    fn key_in(unit: &Unit, root: &Path, seed: u64) -> String {
        let src = root.join("src");
        let target = root.join("target");
        let deps = target.join("debug/deps");
        let out_dir = target
            .join("debug/build")
            .join(format!("probe-{}", unit.out_dir_unit))
            .join("out");
        for dir in [&src, &deps, &out_dir] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let lib = src.join("lib.rs");
        std::fs::write(
            &lib,
            format!(
                "include!(concat!(env!(\"OUT_DIR\"), \"/gen.rs\"));\n// {}\n",
                unit.sources[0]
            ),
        )
        .unwrap();
        let generated = out_dir.join("gen.rs");
        std::fs::write(&generated, format!("// {}\n", unit.generated)).unwrap();
        let mut source_files = vec![lib.clone(), generated];
        for (i, text) in unit.sources.iter().enumerate().skip(1) {
            let module = src.join(format!("m{i}.rs"));
            std::fs::write(&module, format!("// {text}\n")).unwrap();
            source_files.push(module);
        }

        let mut groups: Vec<Vec<String>> = vec![
            vec!["--crate-name".into(), "probe".into()],
            vec!["--crate-type".into(), "lib".into()],
            vec!["--edition=2021".into()],
            vec![lib.to_string_lossy().into_owned()],
        ];
        for ((name, values), value) in CODEGEN.iter().zip(unit.codegen) {
            if let Some(v) = value {
                groups.push(vec!["-C".into(), format!("{name}={}", values[v])]);
            }
        }
        for (cfg, on) in CFGS.iter().zip(unit.cfgs) {
            if on {
                groups.push(vec!["--cfg".into(), (*cfg).into()]);
            }
        }
        for (feature, on) in FEATURES.iter().zip(unit.features) {
            if on {
                groups.push(vec!["--cfg".into(), format!("feature=\"{feature}\"")]);
            }
        }
        for (name, content) in EXTERNS.iter().zip(&unit.externs) {
            if let Some(content) = content {
                let rlib = deps.join(format!("lib{name}.rlib"));
                std::fs::write(&rlib, content).unwrap();
                groups.push(vec![
                    "--extern".into(),
                    format!("{name}={}", rlib.display()),
                ]);
            }
        }
        shuffle(&mut groups, seed);
        shuffle(&mut source_files, seed);
        let argv: Vec<String> = std::iter::once("rustc".to_string())
            .chain(groups.into_iter().flatten())
            .collect();

        let mut rustflags = vec![format!("-Lnative={}", root.join("native").display())];
        rustflags.extend(
            RUSTFLAGS
                .iter()
                .zip(unit.rustflags)
                .filter(|(_, on)| *on)
                .map(|(flag, _)| flag.to_string()),
        );
        let out_dir = out_dir.to_string_lossy().into_owned();
        let mut vars = vec![
            ("OUT_DIR".to_string(), out_dir.clone()),
            ("RUSTFLAGS".to_string(), rustflags.join(" ")),
        ];
        for (name, value) in CARGO_CFGS.iter().zip(&unit.cargo_cfgs) {
            if let Some(value) = value {
                vars.push(((*name).into(), value.clone()));
            }
        }
        shuffle(&mut vars, seed);
        let env = KeyEnv::from_parts(vars, Some(root.to_path_buf()));

        let mut env_deps = vec![("OUT_DIR".to_string(), Some(out_dir))];
        env_deps.extend(
            ENV_DEPS
                .iter()
                .zip(&unit.env_deps)
                .map(|(name, value)| ((*name).to_string(), Some(value.clone()))),
        );
        let normalizer = PathNormalizer::from_env(Some(root)).with_target_dir(Some(&target));
        provide_dep_info(
            DepInfo {
                source_files,
                env_deps,
            },
            None,
        );
        compute_cache_key(
            &RustcArgs::parse(&argv).unwrap(),
            &FileHasher::new(),
            &normalizer,
            &env,
        )
        .unwrap()
    }

    /// A temp dir by its canonical spelling, as Cargo reports paths.
    fn checkout() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let root = PathBuf::from(crate::path_normalizer::canonical_string(dir.path()).unwrap());
        (dir, root)
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 32,
            max_shrink_iters: 256,
            ..ProptestConfig::default()
        })]

        // Editing any one keyed input (codegen flag, cfg, feature, source or
        // generated file, OUT_DIR unit, RUSTFLAGS, CARGO_CFG_*, env-dep value,
        // extern content) moves the key. A miss here is a false hit.
        #[test]
        fn every_keyed_input_changes_the_key(unit in unit(), change in change()) {
            let edited = apply(&unit, &change);
            prop_assume!(edited.is_some());
            let _lock = key_test_lock();
            let (_dir, root) = checkout();
            let before = key_in(&unit, &root, 0);
            let after = key_in(&edited.unwrap(), &root, 0);
            prop_assert_ne!(before, after, "{:?} left the key unchanged", change);
        }

        // The same crate in another checkout, with its flags, closure, and
        // CARGO_CFG_* vars in another order, gets the same key.
        #[test]
        fn checkout_location_and_input_order_do_not_change_the_key(
            unit in unit(),
            seed in any::<u64>(),
        ) {
            let _lock = key_test_lock();
            let (_a, root_a) = checkout();
            let (_b, root_b) = checkout();
            prop_assert_eq!(key_in(&unit, &root_a, 0), key_in(&unit, &root_b, seed));
        }
    }
}

#[test]
fn environment_detail_hashes_follow_the_normalized_key_inputs() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, "pub fn f() {}").unwrap();
    let args = RustcArgs::parse(&[
        "rustc".into(),
        "--crate-name".into(),
        "example".into(),
        source.to_str().unwrap().into(),
    ])
    .unwrap();
    let hashed = |pairs: Vec<(String, String)>| {
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone()],
                env_deps: pairs
                    .into_iter()
                    .map(|(name, value)| (name, Some(value)))
                    .collect(),
            },
            None,
        );
        let (key, outputs) = compute_cache_key_with_outputs(
            &args,
            &FileHasher::new(),
            &PathNormalizer::empty(),
            &KeyEnv::default(),
        );
        key.unwrap();
        outputs.env_deps.unwrap()
    };
    let first = hashed(vec![("BUILD_MODE".into(), "private-first-value".into())]);
    let second = hashed(vec![("BUILD_MODE".into(), "private-second-value".into())]);
    assert_eq!(
        first["BUILD_MODE"],
        blake3::hash(b"private-first-value").to_hex()[..16]
    );
    assert_ne!(first["BUILD_MODE"], second["BUILD_MODE"]);
    assert!(hashed(Vec::new()).is_empty());
}

/// assert_cmd's shape: an exported macro reads `CARGO_BIN_EXE_<bin>`, and the
/// crate includes `$OUT_DIR/current_target.txt`. Prefix exclusions remain
/// conditional until the whole crate's visible concat! bindings are checked.
const ASSERT_CMD_SOURCE: &str = concat!(
    "macro_rules! cargo_bin { ($bin_target_name:expr) => {\n",
    "    ::std::path::Path::new(env!(concat!(\"CARGO_BIN_EXE_\", $bin_target_name)))\n",
    "} }\n",
    "const CURRENT_TARGET: &str = include_str!(concat!(env!(\"OUT_DIR\"), \"/current_target.txt\"));",
);

#[test]
fn a_computed_name_with_another_literal_prefix_cannot_be_the_var() {
    assert_eq!(
        source_env_dep_use(ASSERT_CMD_SOURCE, "OUT_DIR"),
        SourceEnvDepUse::ConcatPrefix {
            include_locator: true
        }
    );
    for (source, var) in [
        (r#"const S: &str = env!(concat!("OT", "HER"));"#, "MYVAR"),
        (r#"const S: &str = env!(concat!("X_", $name));"#, "OUT_DIR"),
    ] {
        assert_eq!(
            source_env_dep_use(source, var),
            SourceEnvDepUse::ConcatPrefix {
                include_locator: false
            },
            "{source}"
        );
    }
    // A prefix of the var, an escape, or no leading literal can still name it.
    for source in [
        r#"const S: &str = env!(concat!("OUT", "_DIR"));"#,
        r#"const S: &str = env!(concat!("", "OUT_DIR"));"#,
        r#"const S: &str = env!(concat!("O\x55T", "_DIR"));"#,
        r#"const S: &str = env!(concat!($prefix, "_DIR"));"#,
        r#"const S: &str = env!(concat!(r"X", "OUT_DIR"));"#,
        r#"const S: &str = env!(other!("X_", "OUT_DIR"));"#,
        r#"const S: &str = env!(core::concat!("X_"));"#,
    ] {
        assert_eq!(
            source_env_dep_use(source, "OUT_DIR"),
            SourceEnvDepUse::RuntimeValue,
            "{source}"
        );
    }
}

#[test]
fn a_computed_name_rescans_version_three_memos() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, ASSERT_CMD_SOURCE).unwrap();
    let db = dir.path().join("idx.sqlite");
    let hash = hash_file(&source).unwrap();
    let cache = FileHashCache::open(&db).unwrap();
    cache
        .put_source_env_dep_use(
            &hash,
            "OUT_DIR",
            3,
            SourceEnvDepUse::RuntimeValue.memo_code(),
        )
        .unwrap();
    drop(cache);
    assert_eq!(
        FileHasher::persistent(&db)
            .env_dep_use(&source, "OUT_DIR")
            .unwrap(),
        SourceEnvDepUse::ConcatPrefix {
            include_locator: true
        }
    );
}

#[test]
fn a_shadowed_concat_cannot_supply_an_env_name_prefix() {
    for binding in [
        r#"macro_rules! concat { ($($t:tt)*) => { "OUT_DIR" }; }"#,
        r#"macro_rules! r#concat { ($($t:tt)*) => { "OUT_DIR" }; }"#,
        "use custom::concat;",
        "use custom::different as concat;",
        "use custom::{different as concat};",
        "use custom::*;",
        "use custom::{named, *};",
        "#[macro_use] extern crate custom;",
        "#[macro_use(concat)] mod custom;",
        "macro concat($($t:tt)*) { \"OUT_DIR\" }",
    ] {
        for source in [
            format!("{binding}\n{ASSERT_CMD_SOURCE}"),
            format!("{ASSERT_CMD_SOURCE}\n{binding}"),
        ] {
            assert_eq!(
                source_env_dep_use(&source, "OUT_DIR"),
                SourceEnvDepUse::RuntimeValue,
                "{source}"
            );
        }
    }
}

#[test]
fn comments_and_strings_do_not_bind_concat() {
    let source = format!(
        r###"
        // use custom::concat;
        /* #[macro_use] extern crate custom; */
        const TEXT: &str = "use custom::*;";
        const RAW: &str = r#"macro_rules! concat {{ }}"#;
        use std::path::Path;
        const PRODUCT: u8 = 2 * 3;
        {ASSERT_CMD_SOURCE}
        "###
    );
    assert_eq!(
        source_env_dep_use(&source, "OUT_DIR"),
        SourceEnvDepUse::ConcatPrefix {
            include_locator: true
        }
    );
}

#[test]
fn concat_bindings_are_checked_across_sources_and_warm_memos() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("macros.rs");
    let binding = dir.path().join("lib.rs");
    let include = dir.path().join("include.rs");
    std::fs::write(&prefix, r#"env!(concat!("CARGO_BIN_EXE_", "demo"));"#).unwrap();
    std::fs::write(&include, r#"include_str!(env!("OUT_DIR"));"#).unwrap();
    let db = dir.path().join("index.sqlite");

    for declaration in [
        "use dependency::concat;",
        "use dependency::*;",
        "#[macro_use] extern crate dependency;",
    ] {
        std::fs::write(&binding, declaration).unwrap();
        for sources in [
            vec![prefix.clone(), binding.clone(), include.clone()],
            vec![binding.clone(), include.clone(), prefix.clone()],
        ] {
            for _ in 0..2 {
                assert_eq!(
                    env_dep_source_decision("OUT_DIR", &sources, &FileHasher::persistent(&db)),
                    EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse,
                    "{declaration}"
                );
            }
        }
    }

    // The same cached prefix answer is usable in a crate without a binding.
    assert_eq!(
        env_dep_source_decision(
            "OUT_DIR",
            &[prefix.clone(), include.clone()],
            &FileHasher::persistent(&db),
        ),
        EnvDepNormalizationDecision::NormalizedPathOnly
    );
    // A binding alone must not invalidate ordinary literal include proof.
    assert_eq!(
        env_dep_source_decision("OUT_DIR", &[binding, include], &FileHasher::persistent(&db),),
        EnvDepNormalizationDecision::NormalizedPathOnly
    );
    assert_eq!(
        env_dep_source_decision("OUT_DIR", &[prefix], &FileHasher::persistent(&db)),
        EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof
    );
}

#[test]
fn a_version_four_prefix_memo_is_rescanned_for_bindings() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, format!("use custom::*;\n{ASSERT_CMD_SOURCE}")).unwrap();
    let db = dir.path().join("idx.sqlite");
    let hash = hash_file(&source).unwrap();
    let cache = FileHashCache::open(&db).unwrap();
    cache
        .put_source_env_dep_use(&hash, "OUT_DIR", 4, 1)
        .unwrap();
    drop(cache);
    assert_eq!(
        FileHasher::persistent(&db)
            .env_dep_use(&source, "OUT_DIR")
            .unwrap(),
        SourceEnvDepUse::RuntimeValue
    );
}

#[test]
fn conditional_include_proof_still_requires_a_rust_source() {
    let dir = tempfile::tempdir().unwrap();
    for (name, source, expected) in [
        (
            "prefix.rs",
            ASSERT_CMD_SOURCE,
            EnvDepNormalizationDecision::NormalizedPathOnly,
        ),
        (
            "prefix.txt",
            ASSERT_CMD_SOURCE,
            EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof,
        ),
        (
            "binding.rs",
            r#"use custom::*; include_str!(env!("OUT_DIR"));"#,
            EnvDepNormalizationDecision::NormalizedPathOnly,
        ),
        (
            "binding.txt",
            r#"use custom::*; include_str!(env!("OUT_DIR"));"#,
            EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof,
        ),
    ] {
        let path = dir.path().join(name);
        std::fs::write(&path, source).unwrap();
        assert_eq!(
            env_dep_source_decision("OUT_DIR", &[path], &FileHasher::new()),
            expected,
            "{name}"
        );
    }
}

#[test]
fn concurrent_key_env_snapshots_do_not_use_the_servers_values() {
    use crate::invocation::InvocationEnv;
    let request = |value: Option<&str>| {
        InvocationEnv::from_parts(
            value
                .into_iter()
                .map(|value| ("KACHE_SNAPSHOT_INPUT", value)),
            Some(PathBuf::from("/client")),
            None,
            PathBuf::from("/tmp"),
        )
    };
    let patterns = vec!["KACHE_SNAPSHOT_INPUT".to_string()];
    let requests = [
        request(None),
        request(Some("")),
        request(Some("left")),
        request(Some("right")),
    ];
    let keys = std::thread::scope(|scope| {
        let jobs: Vec<_> = requests
            .iter()
            .map(|env| {
                let patterns = &patterns;
                scope.spawn(move || {
                    apply_key_env_vars_in("base".to_string(), patterns, "snapshot", env)
                })
            })
            .collect();
        jobs.into_iter()
            .map(|job| job.join().unwrap())
            .collect::<Vec<_>>()
    });
    let unique: std::collections::HashSet<_> = keys.iter().collect();
    assert_eq!(
        unique.len(),
        4,
        "unset, empty and both client values must stay distinct"
    );
    for (env, expected) in requests.iter().zip(keys) {
        assert_eq!(
            apply_key_env_vars_in("base".to_string(), &patterns, "snapshot", env),
            expected
        );
        assert!(key_env_guard_in(&patterns, env).is_some());
    }
}

#[test]
fn non_utf8_proc_macro_template_keeps_runtime_env_absolute() {
    let _lock = key_test_lock();
    let invocation = InvocationEnv::capture();
    let rustc = invocation.var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    let compiler = || {
        let mut command = invocation.command(&rustc).expect("resolve native rustc");
        for name in [
            "RUSTC_WRAPPER",
            "RUSTC_WORKSPACE_WRAPPER",
            "CARGO_BUILD_RUSTC_WRAPPER",
        ] {
            command.env_remove(name);
        }
        command
    };
    fn run(command: &mut std::process::Command) -> std::process::Output {
        use crate::invocation::process::CommandExt as _;
        let output = command.invocation_output().expect("run compiler control");
        assert!(
            output.status.success(),
            "{}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let decoder = root.join("decoder.rs");
    std::fs::write(
        &decoder,
        r#"extern crate proc_macro;
#[proc_macro]
pub fn decode(_: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let root = std::env::var("CARGO_MANIFEST_DIR").unwrap();
    let path = std::path::Path::new(&root).join("template.bin");
    let bytes = std::fs::read(&path).unwrap();
    let decoded = String::from_utf8_lossy(&bytes);
    format!("const _: &[u8] = include_bytes!({:?});\n{}", path.to_str().unwrap(), decoded)
        .parse().unwrap()
}
"#,
    )
    .unwrap();
    let template = root.join("template.bin");
    std::fs::write(
        &template,
        b"//\xff\npub const OUT_VALUE: &str = env!(\"OUT_DIR\");\n",
    )
    .unwrap();
    let source = root.join("main.rs");
    std::fs::write(
        &source,
        r#"decoder::decode!();
const _: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/payload.bin"));
fn main() { println!("{OUT_VALUE}"); }
"#,
    )
    .unwrap();
    let library = root.join(format!(
        "{}decoder{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    ));
    run(compiler()
        .args([
            "--edition=2021",
            "--crate-type=proc-macro",
            "--crate-name=decoder",
        ])
        .arg(&decoder)
        .arg("-o")
        .arg(&library));

    let normalizer = PathNormalizer::empty().with_base_dirs(&[root.to_string_lossy().into_owned()]);
    let mut values = Vec::new();
    for location in ["a", "b"] {
        let build = root.join(location);
        let out = build.join("consumer-0123456789abcdef/out");
        std::fs::create_dir_all(&out).unwrap();
        let payload = out.join("payload.bin");
        std::fs::write(&payload, b"same payload").unwrap();
        let dep_file = build.join("consumer.d");
        let binary = build.join(format!("consumer{}", std::env::consts::EXE_SUFFIX));
        run(compiler()
            .args(["--edition=2021", "--crate-name=consumer"])
            .arg(&source)
            .arg("--extern")
            .arg(format!("decoder={}", library.display()))
            .arg(format!("--emit=link,dep-info={}", dep_file.display()))
            .arg("-o")
            .arg(&binary)
            .env("CARGO_MANIFEST_DIR", &root)
            .env("OUT_DIR", &out));

        let printed = run(&mut invocation.command(&binary).unwrap());
        let printed = String::from_utf8(printed.stdout).unwrap();
        let expected = out.to_str().unwrap();
        assert_eq!(printed.trim_end(), expected);
        let dep_info = read_dep_info_file(&dep_file).unwrap();
        let sources = parse_dep_info(&dep_info);
        for input in [&source, &template, &payload] {
            assert!(
                sources
                    .iter()
                    .any(|path| path_probe(path) == path_probe(input)),
                "rustc did not track {}: {dep_info}",
                input.display()
            );
        }
        assert_eq!(
            parse_env_dep_info(&dep_info)
                .into_iter()
                .find(|(name, _)| name == "OUT_DIR")
                .expect("rustc tracked OUT_DIR")
                .1,
            Some(expected.to_string())
        );
        let normalized = normalize_env_dep_value_in(
            "consumer",
            "OUT_DIR",
            expected,
            &sources,
            &normalizer,
            Some(out.as_os_str()),
        );
        assert_eq!(
            normalized.decision,
            EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse
        );
        assert_eq!(normalized.value, expected);
        values.push(normalized.value);
    }
    assert_ne!(values[0], values[1]);
}

mod build_script_target_paths {
    use super::*;

    struct Unit {
        workspace: PathBuf,
        source: PathBuf,
        invocation: InvocationEnv,
        /// Cargo profile directory name `key` compiles under.
        profile: &'static str,
    }

    impl Unit {
        fn new(root: &Path) -> Self {
            // Cargo uses ordinary Windows paths. A verbatim prefix makes
            // PathBuf::push normalize away the parent components tested below.
            let workspace = PathBuf::from(crate::path_normalizer::canonical_string(root).unwrap());
            let source = workspace.join("lib.rs");
            std::fs::write(
                &source,
                b"#[link(name = \"foo\", kind = \"static\")] unsafe extern \"C\" {}",
            )
            .unwrap();
            let invocation = client_invocation(
                &workspace,
                &[
                    ("OUT_DIR", None),
                    ("RUSTFLAGS", None),
                    ("CARGO_ENCODED_RUSTFLAGS", None),
                    ("KACHE_BASE_DIR", None),
                    ("KACHE_RUSTC_PATH_NORMALIZE", Some(OsStr::new("1"))),
                ],
            );
            Self {
                workspace,
                source,
                invocation,
                profile: "debug",
            }
        }

        fn out_dir(target: &Path) -> PathBuf {
            Self::out_dir_in(target, "debug")
        }

        fn out_dir_in(target: &Path, profile: &str) -> PathBuf {
            let out = target
                .join(profile)
                .join("build/foo-sys-0123456789abcdef/out");
            std::fs::create_dir_all(&out).unwrap();
            std::fs::write(
                out.join("libfoo.a"),
                gnu_ar_named_object("foo.o", b"object"),
            )
            .unwrap();
            out
        }

        fn key(
            &self,
            target: Option<&Path>,
            out_dir: Option<&Path>,
            search: &[String],
            crate_type: &str,
            extra: &[&str],
            generated: Option<&Path>,
        ) -> (String, KeyOutputs) {
            // Capture once per fixture. Every key gets the same snapshot with
            // only OUT_DIR changed; no test mutates the process environment.
            let vars = self
                .invocation
                .vars_os()
                .filter(|(name, _)| name.as_os_str() != OsStr::new("OUT_DIR"))
                .chain(out_dir.map(|out| ("OUT_DIR".into(), out.as_os_str().to_owned())));
            let invocation = InvocationEnv::from_parts(
                vars,
                Some(self.workspace.clone()),
                self.invocation.home_dir().map(Path::to_path_buf),
                self.invocation.temp_dir().to_path_buf(),
            );
            let mut argv = vec![
                "rustc".into(),
                "--crate-name=mylib".into(),
                format!("--crate-type={crate_type}"),
                self.source.to_str().unwrap().into(),
            ];
            if let Some(target) = target {
                argv.extend([
                    "--out-dir".into(),
                    target
                        .join(self.profile)
                        .join("deps")
                        .to_str()
                        .unwrap()
                        .into(),
                ]);
            }
            for spec in search {
                argv.extend(["-L".into(), spec.clone()]);
            }
            argv.extend(extra.iter().map(|s| s.to_string()));
            let args = RustcArgs::parse_for(&argv, &invocation).unwrap();
            let mut sources = vec![self.source.clone()];
            let mut env_deps = Vec::new();
            if let Some(generated) = generated {
                sources.push(generated.to_path_buf());
                env_deps.push((
                    "OUT_DIR".into(),
                    Some(out_dir.unwrap().to_str().unwrap().into()),
                ));
            }
            provide_dep_info(
                DepInfo {
                    source_files: sources,
                    env_deps,
                },
                None,
            );
            let normalizer = PathNormalizer::from_invocation(Some(&self.workspace), &invocation)
                .with_target_dir(args.target_dir().as_deref())
                .with_profile_dir(args.profile_dir().as_deref());
            let (key, outputs) = compute_cache_key_with_outputs(
                &args,
                &FileHasher::new().with_invocation_env(&invocation),
                &normalizer,
                &KeyEnv::from_invocation(&invocation),
            );
            (key.unwrap(), outputs)
        }
    }

    #[test]
    fn only_msvc_rlibs_with_loose_native_objects_gain_an_alternate_key() {
        let dir = tempfile::tempdir().unwrap();
        let unit = Unit::new(dir.path());
        let target = unit.workspace.join("target");
        let out = Unit::out_dir(&target);
        let path = out.join("libfoo.a");
        let make_key = |extra: &[&str]| {
            unit.key(
                Some(&target),
                Some(&out),
                &[native(&out)],
                "rlib",
                extra,
                None,
            )
        };
        let ordinary = ["--target=x86_64-pc-windows-msvc", "-lstatic=foo"];
        // `-bundle`: the rlib carries none of the library, which reaches the
        // key only through the archive scan.
        let unbundled = ["--target=x86_64-pc-windows-msvc", "-lstatic:-bundle=foo"];
        let mut original = crate::native_archive::indexed_coff_archive_for_tests(b"original");
        std::fs::write(&path, &original).unwrap();
        // cc-rs creates two names for identical bytes. Both the declared
        // library and the archive scan contribute to both keys.
        let alias = out.join("foo.lib");
        std::fs::write(&alias, &original).unwrap();
        let first = make_key(&ordinary);
        let loose = first.1.loose_coff_key.unwrap();
        let first_unbundled = make_key(&unbundled);
        let loose_unbundled = first_unbundled.1.loose_coff_key.unwrap();
        original[8 + 16..8 + 28].copy_from_slice(b"1750000000  ");
        for p in [&path, &alias] {
            std::fs::write(p, &original).unwrap();
        }
        let rebuilt = make_key(&ordinary);
        assert_ne!(first.0, rebuilt.0);
        assert_eq!(rebuilt.1.loose_coff_key.as_deref(), Some(loose.as_str()));
        let rebuilt_unbundled = make_key(&unbundled);
        assert_ne!(first_unbundled.0, rebuilt_unbundled.0);
        assert_eq!(
            rebuilt_unbundled.1.loose_coff_key.as_deref(),
            Some(loose_unbundled.as_str())
        );
        // Nothing named at all: the scanned archives still give the variant.
        assert!(
            make_key(&["--target=x86_64-pc-windows-msvc"])
                .1
                .loose_coff_key
                .is_some()
        );
        for flags in [
            vec![
                "--target=x86_64-pc-windows-msvc",
                "-lstatic:+whole-archive=foo",
            ],
            vec![
                "--target=x86_64-pc-windows-msvc",
                "-Zpacked-bundled-libs",
                "-lstatic=foo",
            ],
            vec!["--target=x86_64-unknown-linux-gnu", "-lstatic=foo"],
        ] {
            assert!(make_key(&flags).1.loose_coff_key.is_none(), "{flags:?}");
        }
        let changed = crate::native_archive::indexed_coff_archive_for_tests(b"modified");
        for p in [&path, &alias] {
            std::fs::write(p, &changed).unwrap();
        }
        let changed = make_key(&ordinary);
        assert_ne!(rebuilt.0, changed.0);
        assert_ne!(changed.1.loose_coff_key.unwrap(), loose);
        for p in [&path, &alias] {
            std::fs::write(p, gnu_ar_named_object("other.obj", b"opaque")).unwrap();
        }
        assert!(make_key(&ordinary).1.loose_coff_key.is_none());
    }

    fn native(path: &Path) -> String {
        format!("native={}", path.to_str().unwrap())
    }

    fn assert_distinct_link(a: (String, KeyOutputs), b: (String, KeyOutputs), why: &str) {
        assert_ne!(a.0, b.0, "{why}");
        // Other groups can also keep unsafe invocations apart. Observe the
        // search-path group itself so those cannot hide a weakened guard.
        assert_ne!(
            a.1.fields.unwrap()["link"],
            b.1.fields.unwrap()["link"],
            "{why}"
        );
    }

    /// The key does not read an ELF shared library, so a linked output keeps
    /// the name of a nested target dir that holds one.
    #[test]
    fn shared_libraries_keep_linked_outputs_of_nested_target_dirs_apart() {
        let _lock = key_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let unit = Unit::new(dir.path());
        let elf = |e_type: [u8; 2], tail: &[u8]| {
            let mut bytes = b"\x7fELF\x02\x01\x01\0\0\0\0\0\0\0\0\0".to_vec();
            bytes.extend_from_slice(&e_type);
            bytes.extend_from_slice(tail);
            bytes
        };
        for (file, first, second) in [
            ("libx.so", elf([3, 0], b"one"), elf([3, 0], b"two")),
            ("libx.so.1", elf([3, 0], b"one"), elf([3, 0], b"two")),
            // `-l dylib:+verbatim=plugin`.
            ("plugin", elf([0, 3], b"one"), elf([0, 3], b"two")),
            // A linker script.
            (
                "libs.so",
                b"INPUT(libx.so.1)".to_vec(),
                b"INPUT(libx.so.2)".to_vec(),
            ),
        ] {
            for (crate_type, extra) in [("bin", &[][..]), ("lib", &["--test"][..])] {
                // Only a Linux host links for ELF by default.
                if crate_type == "bin" && !cfg!(target_os = "linux") {
                    continue;
                }
                let [a, b] = [("target-a", &first), ("target-b", &second)].map(|(name, bytes)| {
                    let target = unit.workspace.join(name);
                    let out = target.join("debug/build/x-sys-0123456789abcdef/out");
                    let _ = std::fs::remove_dir_all(&out);
                    std::fs::create_dir_all(&out).unwrap();
                    std::fs::write(out.join(file), bytes).unwrap();
                    unit.key(
                        Some(&target),
                        None,
                        &[native(&out)],
                        crate_type,
                        extra,
                        None,
                    )
                });
                assert_distinct_link(a, b, &format!("{file} {crate_type}"));
            }
        }

        let out = unit.workspace.join("shapes");
        std::fs::create_dir(&out).unwrap();
        assert!(!may_hold_shared_library(&out));
        assert!(!may_hold_shared_library(&unit.workspace.join("absent")));
        std::fs::write(out.join("x.o"), elf([1, 0], b"object")).unwrap();
        std::fs::write(out.join("libx.a"), b"!<arch>\n").unwrap();
        std::fs::write(out.join("notes.solution"), b"\x7fELF").unwrap();
        std::fs::write(out.join("raw"), b"not an elf file\0\x03\0").unwrap();
        assert!(!may_hold_shared_library(&out));
        #[cfg(unix)]
        {
            let link = out.join("libx.so");
            std::os::unix::fs::symlink(out.join("gone"), &link).unwrap();
            assert!(may_hold_shared_library(&out), "a dangling link");
            std::fs::remove_file(&link).unwrap();
            assert!(may_hold_shared_library(&out.join("x.o")), "unreadable");
        }
    }

    /// The key holds a sysroot's path and none of its files, so two target
    /// dirs in one workspace keep their sysroots apart. The same goes for a
    /// path in a flag kache does not model.
    #[test]
    fn path_only_inputs_in_nested_target_dirs_stay_apart() {
        let _lock = key_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let unit = Unit::new(dir.path());
        let keys = |flag: Option<&str>| {
            ["target-a", "target-b"].map(|name| {
                let target = unit.workspace.join(name);
                let extra = flag.map(|flag| format!("{flag}={}", target.join("sysroot").display()));
                let extra: Vec<&str> = extra.as_deref().into_iter().collect();
                unit.key(Some(&target), None, &[], "rlib", &extra, None)
            })
        };
        let [a, b] = keys(None);
        assert_eq!(a.0, b.0, "the target dir's name alone keys nothing");
        let [a, b] = keys(Some("--sysroot"));
        assert_distinct_link(a, b, "--sysroot");
        let [a, b] = keys(Some("--kache-unmodeled"));
        assert_ne!(a.0, b.0, "an unmodeled flag");
    }

    /// The key trace shows the profile-relative OUT_DIR an rlib's own native
    /// search path folds as, in place of its `link_search:` line.
    #[cfg(unix)]
    #[test]
    fn own_out_dir_native_search_is_traced_as_folded() {
        let _lock = key_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let unit = Unit::new(dir.path());
        let target = unit.workspace.join("target");
        let out = Unit::out_dir(&target);
        let (_, log) = with_key_trace(|| {
            unit.key(
                Some(&target),
                Some(&out),
                &[native(&out)],
                "rlib",
                &[],
                None,
            )
        });
        assert!(
            log.contains(
                "[key:mylib] link_search_native_out_dir:build/foo-sys-0123456789abcdef/out"
            ),
            "{log}"
        );
        assert!(!log.contains("[key:mylib] link_search:"), "{log}");
    }

    #[test]
    fn native_rlib_search_reuses_only_identical_bundled_archives() {
        let _lock = key_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let unit = Unit::new(dir.path());
        let a = unit.workspace.join("target");
        let b = unit.workspace.join("target/integrate-clippy");
        let out_a = Unit::out_dir(&a);
        let out_b = Unit::out_dir(&b);
        let key = |target: &Path, out: &Path| {
            unit.key(Some(target), Some(out), &[native(out)], "rlib", &[], None)
        };
        let original = key(&a, &out_a);
        let relocated = key(&b, &out_b);
        assert_eq!(
            original.0, relocated.0,
            "native-only build-script output can share across target names"
        );
        assert_eq!(
            relocated.1.native_archives.unwrap().archives,
            [out_b.join("libfoo.a")]
        );

        std::fs::write(
            out_b.join("libfoo.a"),
            gnu_ar_named_object("foo.o", b"changed object"),
        )
        .unwrap();
        assert_ne!(
            original.0,
            key(&b, &out_b).0,
            "bundled bytes affect the key"
        );
        std::fs::write(
            out_b.join("libfoo.a"),
            gnu_ar_named_object("renamed.o", b"object"),
        )
        .unwrap();
        assert_ne!(
            original.0,
            key(&b, &out_b).0,
            "bundle member names affect the key"
        );
        let mut timestamped = gnu_ar_named_object("foo.o", b"object");
        timestamped[8 + 16] = b'1';
        std::fs::write(out_b.join("libfoo.a"), timestamped).unwrap();
        assert_ne!(
            original.0,
            key(&b, &out_b).0,
            "bundle member timestamps affect the key"
        );
        std::fs::write(
            out_b.join("libfoo.a"),
            gnu_ar_named_object("foo.o", b"object"),
        )
        .unwrap();
        let other_unit = b.join("debug/build/foo-sys-fedcba9876543210/out");
        std::fs::create_dir_all(other_unit.parent().unwrap()).unwrap();
        std::fs::rename(&out_b, &other_unit).unwrap();
        assert_distinct_link(
            original,
            key(&b, &other_unit),
            "Cargo unit identity is retained",
        );
    }

    #[test]
    fn native_target_alias_excludes_other_search_kinds_outputs_and_unremapped_units() {
        let _lock = key_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let mut unit = Unit::new(dir.path());
        let a = unit.workspace.join("target-a");
        let b = unit.workspace.join("target-b");
        let out_a = Unit::out_dir_in(&a, "debug");
        let out_b = Unit::out_dir_in(&b, "alt");
        for (kind, crate_type, extra) in [
            ("all=", "rlib", &[][..]),
            ("", "rlib", &[][..]),
            ("framework=", "rlib", &[][..]),
            ("native=", "staticlib", &[][..]),
            ("native=", "rlib,staticlib", &[][..]),
            ("native=", "lib", &["--test"][..]),
            ("native=", "rlib", &["--test"][..]),
            ("native=", "rlib", &["--emit=metadata"][..]),
            ("native=", "rlib", &["-Cinstrument-coverage"][..]),
            ("native=", "rlib", &["--cfg=trybuild"][..]),
        ] {
            let mut key = |target: &Path, profile: &'static str, out: &Path| {
                unit.profile = profile;
                unit.key(
                    Some(target),
                    Some(out),
                    &[format!("{kind}{}", out.display())],
                    crate_type,
                    extra,
                    None,
                )
            };
            assert_distinct_link(
                key(&a, "debug", &out_a),
                key(&b, "alt", &out_b),
                &format!("{kind} {crate_type} {extra:?}"),
            );
        }
        let mut no_remap = unit;
        no_remap.invocation = InvocationEnv::from_parts(
            no_remap
                .invocation
                .vars_os()
                .filter(|(name, _)| name.as_os_str() != OsStr::new("KACHE_RUSTC_PATH_NORMALIZE"))
                .chain([("KACHE_RUSTC_PATH_NORMALIZE".into(), "0".into())]),
            Some(no_remap.workspace.clone()),
            no_remap.invocation.home_dir().map(Path::to_path_buf),
            no_remap.invocation.temp_dir().to_path_buf(),
        );
        let mut key = |target: &Path, profile: &'static str, out: &Path| {
            no_remap.profile = profile;
            no_remap.key(Some(target), Some(out), &[native(out)], "rlib", &[], None)
        };
        assert_distinct_link(
            key(&a, "debug", &out_a),
            key(&b, "alt", &out_b),
            "normalization opt-out retains search path identity",
        );
    }

    #[test]
    fn native_target_alias_requires_an_absolute_scanned_path_and_unit_target() {
        let _lock = key_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let mut unit = Unit::new(dir.path());
        let targets = [
            unit.workspace.join("target-a"),
            unit.workspace.join("target-b"),
        ];
        let profiles = ["debug", "alt"];
        let outs = [
            Unit::out_dir_in(&targets[0], profiles[0]),
            Unit::out_dir_in(&targets[1], profiles[1]),
        ];
        for case in [
            "no-target",
            "no-out-dir",
            "relative-out-dir",
            "relative-search",
            "outside-out-dir",
            "outside-target",
            "parent-component",
            "parent-escape",
            "empty-suffix",
        ] {
            let keys = [0, 1].map(|i| {
                let (target, profile, out) = (&targets[i], profiles[i], &outs[i]);
                let profile_dir = target.join(profile);
                unit.profile = profile;
                let relative = out.strip_prefix(&unit.workspace).unwrap();
                let search = match case {
                    "relative-search" => relative.to_path_buf(),
                    "outside-out-dir" => profile_dir.join("build/other/out"),
                    "outside-target" => unit
                        .workspace
                        .join(target.file_name().unwrap())
                        .with_extension("external"),
                    "parent-component" => out.join("../out"),
                    "parent-escape" => profile_dir.join("../escape"),
                    "empty-suffix" => profile_dir.clone(),
                    _ => out.clone(),
                };
                if matches!(case, "parent-component" | "parent-escape") {
                    assert!(
                        search
                            .components()
                            .any(|part| part == std::path::Component::ParentDir),
                        "{case} must exercise a literal parent component"
                    );
                }
                std::fs::create_dir_all(unit.workspace.join(&search)).unwrap();
                let observed_out = match case {
                    "no-out-dir" => None,
                    "relative-out-dir" => Some(relative),
                    "outside-target" | "parent-escape" | "empty-suffix" => Some(search.as_path()),
                    _ => Some(out.as_path()),
                };
                unit.key(
                    (case != "no-target").then_some(target.as_path()),
                    observed_out,
                    &[native(&search)],
                    "rlib",
                    &[],
                    None,
                )
            });
            let [a, b] = keys;
            assert_distinct_link(a, b, case);
        }
    }

    #[test]
    fn generated_source_identity_follows_the_remapped_spelling() {
        let _lock = key_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let unit = Unit::new(dir.path());
        std::fs::write(
            &unit.source,
            "include!(concat!(env!(\"OUT_DIR\"), \"/gen.rs\"));",
        )
        .unwrap();
        let targets = [
            unit.workspace.join("target-a"),
            unit.workspace.join("target-b"),
        ];
        for extra in [
            &[][..],
            &["--cfg=trybuild"][..],
            &["-Cinstrument-coverage"][..],
        ] {
            let keys = targets.each_ref().map(|target| {
                let out = Unit::out_dir(target);
                let generated = out.join("gen.rs");
                std::fs::write(&generated, "pub fn generated() -> &'static str { file!() }")
                    .unwrap();
                unit.key(
                    Some(target),
                    Some(&out),
                    &[native(&out)],
                    "rlib",
                    extra,
                    Some(&generated),
                )
            });
            let [a, b] = keys;
            if extra.is_empty() {
                // Both spell the source `/kache/profile/build/...`.
                assert_eq!(a.0, b.0, "file!() is the same in both target dirs");
                continue;
            }
            assert_ne!(a.0, b.0, "{extra:?} bakes the real source path");
            assert_ne!(
                a.1.fields.unwrap()["sources"],
                b.1.fields.unwrap()["sources"],
                "OUT_DIR env folding cannot hide a source-path collision"
            );
        }
    }

    // `[profile.alt] inherits = "dev"` builds the same unit in `target/alt`
    // with the same Cargo metadata hash. Its generated source and bundled
    // archive are the same, so the key is too.
    #[test]
    fn generated_sources_share_a_key_across_cargo_profiles() {
        let _lock = key_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let mut unit = Unit::new(dir.path());
        std::fs::write(
            &unit.source,
            "include!(concat!(env!(\"OUT_DIR\"), \"/gen.rs\"));",
        )
        .unwrap();
        let target = unit.workspace.join("target");
        let mut key = |profile: &'static str, body: &str, extra: &[&str]| {
            unit.profile = profile;
            let out = Unit::out_dir_in(&target, profile);
            let generated = out.join("gen.rs");
            std::fs::write(&generated, body).unwrap();
            unit.key(
                Some(&target),
                Some(&out),
                &[native(&out)],
                "rlib",
                extra,
                Some(&generated),
            )
        };
        let body = "pub fn generated() -> &'static str { file!() }";
        let debug = key("debug", body, &[]);
        let alt = key("alt", body, &[]);
        assert_eq!(
            debug.0, alt.0,
            "the profile name reaches neither key nor bytes"
        );

        let edited = key("alt", "pub fn generated() -> u8 { 2 }", &[]);
        assert_ne!(debug.0, edited.0, "generated contents stay keyed");

        let unremapped = ["-Cinstrument-coverage"];
        assert_ne!(
            key("debug", body, &unremapped).0,
            key("alt", body, &unremapped).0,
            "an unremapped build bakes the profile directory"
        );
    }

    #[cfg(unix)]
    #[test]
    fn native_target_alias_never_admits_an_unscanned_symlink_escape() {
        let _lock = key_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let mut unit = Unit::new(dir.path());
        let external = unit.workspace.join("external");
        std::fs::create_dir(&external).unwrap();
        std::fs::write(external.join("libfoo.a"), gnu_ar_one_object(b"object")).unwrap();
        let keys = [("target-a", "debug"), ("target-b", "alt")].map(|(name, profile)| {
            unit.profile = profile;
            let target = unit.workspace.join(name);
            let out = Unit::out_dir_in(&target, profile);
            let alias = out.join("escape");
            std::os::unix::fs::symlink(&external, &alias).unwrap();
            unit.key(
                Some(&target),
                Some(&out),
                &[native(&alias)],
                "rlib",
                &[],
                None,
            )
        });
        let [a, b] = keys;
        assert_distinct_link(
            a,
            b,
            "only resolved directories covered by the archive scan can alias",
        );
    }

    #[cfg(unix)]
    #[test]
    fn native_and_source_identities_preserve_literal_backslashes_and_search_order() {
        let _lock = key_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let mut unit = Unit::new(dir.path());
        let target = unit.workspace.join("target");
        let out = Unit::out_dir(&target);
        let paths = [out.join(r"a\b"), out.join("a/b")];
        for path in &paths {
            std::fs::create_dir_all(path).unwrap();
            std::fs::write(path.join("libfoo.a"), gnu_ar_one_object(b"object")).unwrap();
        }
        let key =
            |search: &[String]| unit.key(Some(&target), Some(&out), search, "rlib", &[], None);
        assert_distinct_link(
            key(&[native(&paths[0])]),
            key(&[native(&paths[1])]),
            "a Unix backslash is not a separator",
        );
        assert_distinct_link(
            key(&[native(&paths[0]), native(&paths[1])]),
            key(&[native(&paths[1]), native(&paths[0])]),
            "search order is retained",
        );
        let empty = [out.join("left"), out.join("right")];
        let joined = target.join(format!(
            "{}link_search_native_out_dir.v1:{}",
            empty[0].strip_prefix(&target).unwrap().display(),
            empty[1].strip_prefix(&target).unwrap().display(),
        ));
        for path in [&empty[0], &empty[1], &joined] {
            std::fs::create_dir_all(path).unwrap();
        }
        assert_distinct_link(
            key(&[native(&joined)]),
            key(&[native(&empty[0]), native(&empty[1])]),
            "one path containing a field label cannot impersonate two search fields",
        );
        let source_keys = [out.join(r"a\b.rs"), out.join("a/b.rs")].map(|source| {
            std::fs::write(&source, "pub fn origin() -> &'static str { file!() }").unwrap();
            unit.source = source;
            unit.key(Some(&target), Some(&out), &[], "rlib", &[], None)
        });
        let [a, b] = source_keys;
        assert_ne!(a.0, b.0, "file!() observes the two Unix filenames");
        assert_ne!(
            a.1.fields.unwrap()["sources"],
            b.1.fields.unwrap()["sources"]
        );
    }
}

#[test]
fn old_shared_archive_keys_are_retired_for_static_and_import_libraries() {
    let _lock = key_test_lock();
    let invocation = InvocationEnv::capture();
    let parse = |flags: &[&str]| {
        let argv = ["rustc", "src/lib.rs"]
            .into_iter()
            .chain(flags.iter().copied())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        RustcArgs::parse_for(&argv, &invocation).unwrap()
    };
    let linux = Some("x86_64-unknown-linux-gnu");
    let windows = Some("x86_64-pc-windows-msvc");
    assert!(checkout_archive_admission(&parse(&[]), linux, false));
    for (kind, target, custom, expected) in [
        ("rlib,staticlib", linux, false, true),
        ("staticlib", linux, false, true),
        ("staticlib", windows, false, true),
        ("cdylib", windows, false, true),
        ("dylib", windows, false, true),
        ("proc-macro", windows, false, true),
        ("cdylib", linux, true, true),
        ("cdylib", None, false, true),
        ("cdylib", linux, false, false),
        ("rlib", windows, false, false),
        ("bin", windows, false, true),
        ("bin", Some("x86_64-pc-windows-gnu"), false, true),
        ("bin", linux, false, false),
        ("bin", None, false, true),
        ("bin", linux, true, true),
    ] {
        let args = parse(&["--crate-type", kind]);
        assert_eq!(
            checkout_archive_admission(&args, target, custom),
            expected,
            "{kind} {target:?} {custom}"
        );
    }
    for (flags, expected) in [
        (
            ["--crate-type=rlib", "--emit=link", "-o", "custom.LIB"],
            true,
        ),
        (
            ["--crate-type=rlib", "--emit=metadata", "-o", "custom.A"],
            true,
        ),
        (
            ["--crate-type=bin", "--emit=metadata", "-o", "app.rmeta"],
            false,
        ),
        (
            ["--crate-type=rlib", "--emit=link", "-o", "custom.rlib"],
            false,
        ),
    ] {
        assert_eq!(
            checkout_archive_admission(&parse(&flags), linux, false),
            expected,
            "{flags:?}"
        );
    }
    let harness = parse(&["--crate-type", "lib", "--test"]);
    assert!(checkout_archive_admission(&harness, windows, false));
    assert!(!checkout_archive_admission(&harness, linux, false));
}

#[test]
fn pdb_pairing_admission_is_scoped_to_windows_or_custom_linked_executables() {
    let _lock = key_test_lock();
    let invocation = InvocationEnv::capture();
    let windows = "rustc 1.99.0\nhost: x86_64-pc-windows-msvc\n";
    let linux = "rustc 1.99.0\nhost: x86_64-unknown-linux-gnu\n";
    let parse = |extra: &[&str]| {
        let argv = ["rustc", "src/main.rs"]
            .into_iter()
            .chain(extra.iter().copied())
            .map(str::to_string)
            .collect::<Vec<_>>();
        RustcArgs::parse_for(&argv, &invocation).unwrap()
    };
    assert!(executable_pdb_admission(&parse(&[]), windows, false));
    assert!(!executable_pdb_admission(&parse(&[]), linux, false));
    assert!(executable_pdb_admission(
        &parse(&["--target=x86_64-pc-windows-msvc"]),
        linux,
        false
    ));
    assert!(executable_pdb_admission(
        &parse(&["--target=x86_64-pc-windows-gnu"]),
        linux,
        false
    ));
    assert!(!executable_pdb_admission(
        &parse(&["--target=x86_64-unknown-linux-gnu"]),
        windows,
        false
    ));
    assert!(!executable_pdb_admission(
        &parse(&["--target=aarch64-apple-darwin"]),
        windows,
        false
    ));
    assert!(executable_pdb_admission(&parse(&[]), linux, true));
    assert!(executable_pdb_admission(
        &parse(&[]),
        "unknown compiler host",
        false
    ));
    assert!(executable_pdb_admission(
        &parse(&["--crate-type=rlib", "--test"]),
        windows,
        false
    ));
    for args in [
        &["--emit=metadata"][..],
        &["--crate-type=rlib"][..],
        &["--crate-type=staticlib"][..],
        &["--crate-type=dylib"][..],
        &["--crate-type=proc-macro"][..],
    ] {
        assert!(
            !executable_pdb_admission(&parse(args), windows, false),
            "{args:?}"
        );
        assert!(
            !executable_pdb_admission(&parse(args), linux, true),
            "custom {args:?}"
        );
    }
}

#[test]
fn a_windows_executable_full_key_carries_pdb_and_archive_admission_namespaces() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().canonicalize().unwrap();
    let source = workspace.join("main.rs");
    std::fs::write(&source, "fn main() {}\n").unwrap();
    let invocation = client_invocation(&workspace, &[("OUT_DIR", None)]);
    // Native MSVC identity refuses cross-architecture SDK guesses on Windows.
    // Use that runner's actual Windows host; other hosts exercise cross-target
    // key admission without invoking a Windows linker.
    let target = if cfg!(windows) {
        let version = get_rustc_version_for(Path::new("rustc"), &invocation).unwrap();
        rustc_host_triple(&version).unwrap().to_string()
    } else {
        "x86_64-pc-windows-msvc".to_string()
    };
    let args = RustcArgs::parse_for(
        &[
            "rustc".into(),
            source.to_str().unwrap().into(),
            "--crate-name=app".into(),
            "--crate-type=bin".into(),
            format!("--target={target}"),
        ],
        &invocation,
    )
    .unwrap();
    provide_dep_info(
        DepInfo {
            source_files: vec![source],
            env_deps: vec![],
        },
        None,
    );
    let (key, output) = compute_cache_key_with_outputs(
        &args,
        &FileHasher::new_for(&invocation),
        &PathNormalizer::from_invocation(Some(&workspace), &invocation),
        &KeyEnv::from_invocation(&invocation),
    );
    key.unwrap();
    let fields = output.fields.unwrap();
    assert!(fields.contains_key("pe_pdb_admission"));
    assert!(
        fields.contains_key("checkout_archive"),
        "a producer that checked the EXE/PDB pair could still store an unscanned import library"
    );
}

#[test]
fn archive_keys_record_the_checkout_scan_admission() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, "pub fn value() {}").unwrap();
    let invocation = client_invocation(dir.path(), &[("OUT_DIR", None)]);
    for (kind, emit, expected) in [
        ("staticlib", "link", true),
        ("rlib", "link", false),
        ("staticlib", "metadata", false),
    ] {
        let args = RustcArgs::parse_for(
            &[
                "rustc".into(),
                source.to_str().unwrap().into(),
                "--crate-name=app".into(),
                format!("--crate-type={kind}"),
                format!("--emit={emit}"),
            ],
            &invocation,
        )
        .unwrap();
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone()],
                env_deps: vec![],
            },
            None,
        );
        let (key, output) = compute_cache_key_with_outputs(
            &args,
            &FileHasher::new_for(&invocation),
            &PathNormalizer::from_invocation(Some(dir.path()), &invocation),
            &KeyEnv::from_invocation(&invocation),
        );
        key.unwrap();
        assert_eq!(
            output.fields.unwrap().contains_key("checkout_archive"),
            expected
        );
    }
}

#[test]
fn debug_bundle_layout_namespace_covers_only_macos_debug_executables() {
    let _lock = key_test_lock();
    let invocation = InvocationEnv::capture();
    let parse = |extra: &[&str]| {
        let argv = ["rustc", "src/main.rs"]
            .into_iter()
            .chain(extra.iter().copied())
            .map(str::to_string)
            .collect::<Vec<_>>();
        RustcArgs::parse_for(&argv, &invocation).unwrap()
    };
    let apple = Some("aarch64-apple-darwin");
    let bin_g = parse(&["--crate-type=bin", "-g"]);
    assert!(macos_debug_bundle_admission(&bin_g, apple));
    assert!(macos_debug_bundle_admission(
        &parse(&["--test", "-Cdebuginfo=line-tables-only"]),
        Some("x86_64-apple-darwin")
    ));
    assert!(macos_debug_bundle_admission(
        &parse(&["--crate-type=bin", "-g", "-Csplit-debuginfo=packed"]),
        apple
    ));
    assert!(!macos_debug_bundle_admission(
        &bin_g,
        Some("x86_64-unknown-linux-gnu")
    ));
    assert!(!macos_debug_bundle_admission(&bin_g, None));
    for args in [
        &["--crate-type=rlib", "-g"][..],
        &["--crate-type=bin", "-g", "--emit=metadata"][..],
        &["--crate-type=bin"][..],
        &["--crate-type=bin", "-g", "-Csplit-debuginfo=off"][..],
    ] {
        assert!(
            !macos_debug_bundle_admission(&parse(args), apple),
            "{args:?}"
        );
    }
}

#[test]
fn a_macos_debug_executable_key_carries_the_bundle_layout_namespace() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().canonicalize().unwrap();
    let source = workspace.join("main.rs");
    std::fs::write(&source, "fn main() {}\n").unwrap();
    let invocation = client_invocation(&workspace, &[("OUT_DIR", None)]);
    for (debug, expected) in [("-Cdebuginfo=2", true), ("-Cdebuginfo=0", false)] {
        let args = RustcArgs::parse_for(
            &[
                "rustc".into(),
                source.to_str().unwrap().into(),
                "--crate-name=app".into(),
                "--crate-type=bin".into(),
                "--target=aarch64-apple-darwin".into(),
                debug.into(),
            ],
            &invocation,
        )
        .unwrap();
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone()],
                env_deps: vec![],
            },
            None,
        );
        let (key, output) = compute_cache_key_with_outputs(
            &args,
            &FileHasher::new_for(&invocation),
            &PathNormalizer::from_invocation(Some(&workspace), &invocation),
            &KeyEnv::from_invocation(&invocation),
        );
        key.unwrap();
        assert_eq!(
            output.fields.unwrap().contains_key("debug_bundle_layout"),
            expected,
            "{debug}"
        );
    }
}

#[cfg(windows)]
#[test]
fn a_native_msvc_link_keys_its_resource_alike_in_every_target_directory() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().canonicalize().unwrap();
    let source = workspace.join("main.rs");
    std::fs::write(&source, "fn main() {}\n").unwrap();
    let invocation = client_invocation(&workspace, &[("OUT_DIR", None)]);
    let version = get_rustc_version_for(Path::new("rustc"), &invocation).unwrap();
    let target = rustc_host_triple(&version).unwrap().to_string();
    // winresource's `<OUT_DIR>/resource.res` in two target directories.
    let first = dir.path().join("a").join("resource.res");
    let moved = dir.path().join("b").join("resource.res");
    for resource in [&first, &moved] {
        std::fs::create_dir_all(resource.parent().unwrap()).unwrap();
        std::fs::write(resource, windows_test_resource(b"icon")).unwrap();
    }
    let key = |resource: &Path| {
        let args = RustcArgs::parse_for(
            &[
                "rustc".into(),
                source.to_str().unwrap().into(),
                "--crate-name=app".into(),
                "--crate-type=bin".into(),
                format!("--target={target}"),
                format!("-Clink-arg={}", resource.display()),
            ],
            &invocation,
        )
        .unwrap();
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone()],
                env_deps: vec![],
            },
            None,
        );
        compute_cache_key(
            &args,
            &FileHasher::new_for(&invocation),
            &PathNormalizer::from_invocation(Some(&workspace), &invocation),
            &KeyEnv::from_invocation(&invocation),
        )
        .unwrap()
    };
    assert_eq!(
        key(&first),
        key(&moved),
        "the same resource bytes key alike in another target directory"
    );
    std::fs::write(&moved, windows_test_resource(b"other icon")).unwrap();
    assert_ne!(
        key(&first),
        key(&moved),
        "other resource bytes change the key"
    );
}

#[test]
fn custom_target_full_keys_keep_the_pdb_admission_namespace() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().canonicalize().unwrap();
    let source = workspace.join("main.rs");
    std::fs::write(&source, "fn main() {}\n").unwrap();
    let spec_name = format!(
        "{}-custom.json",
        workspace.file_name().unwrap().to_str().unwrap()
    );
    let spec = workspace.join(&spec_name);
    std::fs::write(&spec, br#"{"llvm-target":"x86_64","data-layout":"e-m:e"}"#).unwrap();
    // The relative spec exists in this invocation's cwd, not the daemon's.
    assert!(!Path::new(&spec_name).is_file());
    let invocation =
        client_invocation(&workspace, &[("OUT_DIR", None), ("RUST_TARGET_PATH", None)]);
    let has_namespace = |target: &str, target_path: Option<&Path>| {
        let mut invocation = invocation.clone();
        if let Some(path) = target_path {
            invocation.set("RUST_TARGET_PATH", path.as_os_str());
        }
        let args = RustcArgs::parse_for(
            &[
                "rustc".into(),
                source.to_str().unwrap().into(),
                "--crate-name=app".into(),
                "--crate-type=bin".into(),
                format!("--target={target}"),
            ],
            &invocation,
        )
        .unwrap();
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone()],
                env_deps: vec![],
            },
            None,
        );
        let (key, output) = compute_cache_key_with_outputs(
            &args,
            &FileHasher::new_for(&invocation),
            &PathNormalizer::from_invocation(Some(&workspace), &invocation),
            &KeyEnv::from_invocation(&invocation),
        );
        key.unwrap();
        output.fields.unwrap().contains_key("pe_pdb_admission")
    };
    assert!(
        has_namespace(&spec_name, None),
        "a relative JSON spec can select PE without naming Windows"
    );
    let absolute_spec = spec.to_str().unwrap();
    assert!(
        has_namespace(absolute_spec, None),
        "an existing target file keeps the same admission policy"
    );
    let target_name = spec_name.strip_suffix(".json").unwrap();
    assert!(
        has_namespace(target_name, Some(&workspace)),
        "RUST_TARGET_PATH can resolve a bare custom target name"
    );
    assert!(
        !has_namespace("x86_64-unknown-linux-gnu", None),
        "a known non-Windows built-in target keeps its previous namespace"
    );
}

#[test]
fn out_dir_include_spellings_share_one_collapsed_fingerprint() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let crate_dir = dir.path().join("crate");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(crate_dir.join("src")).unwrap();
    std::fs::write(out.join("consts.rs"), "pub const N: u32 = 42;\n").unwrap();
    std::fs::write(crate_dir.join("src/init.js"), "export {}\n").unwrap();

    let env = client_invocation(&crate_dir, &[("OUT_DIR", Some(out.as_os_str()))]);
    let hasher = FileHasher::new_for(&env);
    let plain = out.join("consts.rs");
    let dotted = PathBuf::from(format!("{}/./consts.rs", out.display()));
    let collapsed = lexically_resolve_path(&plain.to_string_lossy());
    provide_dep_info(
        DepInfo {
            source_files: vec![plain.clone(), dotted.clone()],
            env_deps: vec![],
        },
        None,
    );
    let emitted_sources = provided_dep_info_sources_for(&hasher).unwrap();
    PROVIDED_DEP_INFO.with(|cell| cell.borrow_mut().take());
    assert_eq!(
        emitted_sources,
        std::collections::HashSet::from([collapsed.clone()]),
        "the post-compile guard must use the spelling recorded by the hasher"
    );
    // Hash the dotted spelling first and read the fingerprint before the plain
    // spelling can overwrite the one map entry.
    let dotted_hash = hasher.hash(&dotted).unwrap();
    {
        let recent = hasher.recent_hashes.borrow();
        assert_eq!(recent.len(), 1, "the dotted spelling is one OUT_DIR file");
        let recorded = recent.get(Path::new(&collapsed)).expect("collapsed key");
        let fingerprint = recorded.fingerprint.as_ref().unwrap();
        assert_eq!(fingerprint.path, collapsed);
        assert!(!fingerprint.path.contains("/./"));
    }
    let plain_hash = hasher.hash(&plain).unwrap();
    assert_eq!(dotted_hash, plain_hash);
    {
        let recent = hasher.recent_hashes.borrow();
        assert_eq!(recent.len(), 1, "both spellings stay one OUT_DIR file");
        let fingerprint = recent
            .get(Path::new(&collapsed))
            .expect("collapsed key")
            .fingerprint
            .as_ref()
            .unwrap();
        assert_eq!(fingerprint.path, collapsed);
    }

    #[cfg(unix)]
    {
        let literal = out.join(r"a\b.rs");
        std::fs::write(&literal, "pub const M: u32 = 1;\n").unwrap();
        hasher.hash(&literal).unwrap();
        let recent = hasher.recent_hashes.borrow();
        assert!(
            recent.values().any(|row| {
                row.fingerprint
                    .as_ref()
                    .is_some_and(|fp| fp.path.contains(r"a\b.rs"))
            }),
            "a Unix backslash under OUT_DIR stays part of the filename"
        );
    }

    hasher.hash(Path::new("src/./init.js")).unwrap();
    let recent = hasher.recent_hashes.borrow();
    assert_eq!(recent.len(), if cfg!(unix) { 3 } else { 2 });
    assert!(
        recent.values().any(|row| {
            row.fingerprint
                .as_ref()
                .is_some_and(|fp| fp.path.contains("src/./init.js"))
        }),
        "a crate-relative dotted spelling stays as rustc recorded it"
    );
}

#[test]
fn a_units_own_source_is_scanned_but_not_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let paths: Vec<_> = ["unit.c", "shared.h"]
        .iter()
        .map(|name| dir.path().join(name))
        .collect();
    std::fs::write(&paths[0], "int unit;\n").unwrap();
    std::fs::write(&paths[1], "int shared;\n").unwrap();
    let scan = |path: &Path| -> anyhow::Result<CcScannedHeader> {
        let bytes = std::fs::read(path)?;
        Ok((
            blake3::hash(&bytes).to_hex().to_string(),
            "scan".into(),
            Vec::new(),
        ))
    };
    let hasher = FileHasher::persistent(&db);
    let scanned = hasher
        .cc_header_scans_except(&paths, 1, &mut |_| false, &scan, &|path| path == paths[0])
        .unwrap();
    assert!(
        scanned
            .iter()
            .all(|(_, scan)| scan.as_deref() == Some("scan"))
    );
    let cache = kache_store::file_hash::FileHashCache::open(&db).unwrap();
    let contents: Vec<&str> = scanned
        .iter()
        .map(|(content, _)| content.as_str())
        .collect();
    let stored = cache.get_cc_header_scans(1, &contents).unwrap();
    assert!(
        !stored.contains_key(contents[0]),
        "the source is not stored"
    );
    assert!(stored.contains_key(contents[1]), "a header is");
}

/// Keying a compile-first unit selects the hashes its capture took, which
/// the read-set digest names, instead of reading the inputs again.
#[test]
fn keying_selects_the_hashes_the_capture_observed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.h");
    std::fs::write(&path, "int a;\n").unwrap();
    let observed = ObservedFingerprint::from_path(&path).unwrap();
    let hasher = FileHasher::persistent(&dir.path().join("idx.sqlite"));
    hasher.adopt_observed(&[CcPreprocessMemoInput {
        name: "a.h".into(),
        fingerprint: observed.fingerprint,
        content: "captured".into(),
        mapped: String::new(),
        observed_ns: observed.observed_ns,
    }]);
    assert_eq!(
        hasher
            .cc_input_contents(std::slice::from_ref(&path))
            .unwrap(),
        ["captured"]
    );
    assert_eq!(hasher.stats().cache_misses, 0, "nothing was read");
}

#[test]
fn a_forgotten_memo_row_is_not_written() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("idx.sqlite");
    let source = dir.path().join("unit.c");
    let header = dir.path().join("shared.h");
    std::fs::write(&source, vec![b'a'; 70_000]).unwrap();
    std::fs::write(&header, vec![b'b'; 70_000]).unwrap();
    let first = FileHasher::persistent(&db);
    let named =
        [source.clone(), header.clone()].map(|path| (path.to_string_lossy().into_owned(), path));
    first
        .cc_preprocess_fingerprints(&named, "", &|path| {
            let bytes = std::fs::read(path).ok()?;
            Some(content_hashes(&bytes, &bytes))
        })
        .unwrap();
    first.forget_pending_memo(&|path| path == source);
    first.flush_memo_as_if_settled();
    let next = FileHasher::persistent(&db);
    next.hash(&header).unwrap();
    assert_eq!(next.stats().cache_hits, 1, "the header's row was written");
    next.hash(&source).unwrap();
    assert_eq!(next.stats().cache_hits, 1, "the source's row was not");
}

#[test]
fn registry_source_separators_agree_only_without_build_script() {
    let manifest = PathBuf::from("C:/Users/u/.cargo/registry/src/index/memchr-2.7.4");
    let slash = PathBuf::from("C:/Users/u/.cargo/registry/src/index/memchr-2.7.4/src/lib.rs");
    let back = PathBuf::from(r"C:\Users\u\.cargo\registry\src\index\memchr-2.7.4\src\lib.rs");
    let normalizer = PathNormalizer::empty();
    let no_types: &[String] = &[];
    let no_externs: &[crate::args::ExternDep] = &[];

    fn unit<'a>(
        name: Option<&'a str>,
        types: &'a [String],
        externs: &'a [crate::args::ExternDep],
        sources: &'a [PathBuf],
        manifest: Option<&'a Path>,
        out_dir: Option<&'a Path>,
        skip: bool,
    ) -> UnitClosure<'a> {
        UnitClosure {
            crate_name: name,
            crate_types: types,
            externs,
            sources,
            manifest_dir: manifest,
            out_dir,
            skip_remap: skip,
        }
    }

    let clean_sources = [slash.clone(), back.clone()];
    let clean = unit(
        Some("memchr"),
        no_types,
        no_externs,
        &clean_sources,
        Some(&manifest),
        None,
        false,
    );
    let root = applicable_host_neutral_root(false, true, &clean);
    assert!(root.is_some());
    let slash_mat = keyed_source_path(&slash, root.as_deref(), &normalizer).unwrap();
    let back_mat = keyed_source_path(&back, root.as_deref(), &normalizer).unwrap();
    assert_eq!(slash_mat, back_mat);
    assert_eq!(slash_mat, b"registry-src/index/memchr-2.7.4/src/lib.rs");

    let build = PathBuf::from("C:/Users/u/.cargo/registry/src/index/memchr-2.7.4/build.rs");
    let build_sources = [slash.clone(), build.clone()];
    let with_build = unit(
        Some("memchr"),
        no_types,
        no_externs,
        &build_sources,
        Some(&manifest),
        None,
        false,
    );
    let build_root = applicable_host_neutral_root(false, true, &with_build);
    assert!(build_root.is_none());
    assert_ne!(
        keyed_source_path(&slash, build_root.as_deref(), &normalizer).unwrap(),
        keyed_source_path(&back, build_root.as_deref(), &normalizer).unwrap()
    );
    assert!(source_carries_build_script(&build));
    assert!(!source_carries_build_script(&slash));

    let proc_types = ["proc-macro".to_string()];
    assert!(
        applicable_host_neutral_root(
            false,
            true,
            &unit(
                Some("memchr"),
                &proc_types,
                no_externs,
                &clean_sources,
                Some(&manifest),
                None,
                false,
            ),
        )
        .is_none()
    );
    let rlib_types = ["rlib".to_string()];
    assert!(
        applicable_host_neutral_root(
            false,
            true,
            &unit(
                Some("memchr"),
                &rlib_types,
                no_externs,
                &clean_sources,
                Some(&manifest),
                None,
                false,
            ),
        )
        .is_some()
    );

    let dylib = [crate::args::ExternDep {
        name: "macros".to_string(),
        path: Some(PathBuf::from("libmacros.so")),
    }];
    assert!(
        applicable_host_neutral_root(
            false,
            true,
            &unit(
                Some("memchr"),
                no_types,
                &dylib,
                &clean_sources,
                Some(&manifest),
                None,
                false,
            ),
        )
        .is_none()
    );
    let rlib_extern = [crate::args::ExternDep {
        name: "dep".to_string(),
        path: Some(PathBuf::from("libdep.rlib")),
    }];
    assert!(
        applicable_host_neutral_root(
            false,
            true,
            &unit(
                Some("memchr"),
                no_types,
                &rlib_extern,
                &clean_sources,
                Some(&manifest),
                None,
                false,
            ),
        )
        .is_some()
    );

    let out = PathBuf::from("C:/target/debug/build/memchr/out");
    assert!(
        applicable_host_neutral_root(
            false,
            true,
            &unit(
                Some("memchr"),
                no_types,
                no_externs,
                &clean_sources,
                Some(&manifest),
                Some(&out),
                false,
            ),
        )
        .is_none()
    );
    assert!(
        applicable_host_neutral_root(
            false,
            true,
            &unit(
                Some("memchr"),
                no_types,
                no_externs,
                &clean_sources,
                Some(&manifest),
                None,
                true,
            ),
        )
        .is_none()
    );
    assert!(
        applicable_host_neutral_root(
            false,
            true,
            &unit(
                Some("build_script_build"),
                no_types,
                no_externs,
                &clean_sources,
                Some(&manifest),
                None,
                false,
            ),
        )
        .is_none()
    );
    let empty: [PathBuf; 0] = [];
    assert!(
        applicable_host_neutral_root(
            false,
            true,
            &unit(
                Some("memchr"),
                no_types,
                no_externs,
                &empty,
                Some(&manifest),
                None,
                false,
            ),
        )
        .is_none()
    );
    let workspace = PathBuf::from("/work/crates/memchr");
    assert!(
        applicable_host_neutral_root(
            false,
            true,
            &unit(
                Some("memchr"),
                no_types,
                no_externs,
                &clean_sources,
                Some(&workspace),
                None,
                false,
            ),
        )
        .is_none()
    );
    let relative = [PathBuf::from("src/lib.rs")];
    assert!(
        applicable_host_neutral_root(
            false,
            true,
            &unit(
                Some("memchr"),
                no_types,
                no_externs,
                &relative,
                Some(&manifest),
                None,
                false,
            ),
        )
        .is_none()
    );
    let outside = [PathBuf::from("C:/other/src/lib.rs")];
    assert!(
        applicable_host_neutral_root(
            false,
            true,
            &unit(
                Some("memchr"),
                no_types,
                no_externs,
                &outside,
                Some(&manifest),
                None,
                false,
            ),
        )
        .is_none()
    );

    let pkg = PathBuf::from("C:/Users/u/.cargo/registry/src/index/pkg");
    let two = [PathBuf::from("C:/Users/u/.cargo/registry/src/index/lib.rs")];
    assert!(
        host_neutral_registry_root(&unit(
            Some("pkg"),
            no_types,
            no_externs,
            &two,
            Some(&pkg),
            None,
            false,
        ))
        .is_none()
    );
    let three = [PathBuf::from(
        "C:/Users/u/.cargo/registry/src/index/pkg/lib.rs",
    )];
    assert!(
        host_neutral_registry_root(&unit(
            Some("pkg"),
            no_types,
            no_externs,
            &three,
            Some(&pkg),
            None,
            false,
        ))
        .is_some()
    );
    let dotted = [PathBuf::from(
        "C:/Users/u/.cargo/registry/src/index/pkg/./lib.rs",
    )];
    let parent = [PathBuf::from(
        "C:/Users/u/.cargo/registry/src/index/pkg/src/../lib.rs",
    )];
    let doubled = [PathBuf::from(
        "C:/Users/u/.cargo/registry/src/index//pkg/lib.rs",
    )];
    for sources in [&dotted, &parent, &doubled] {
        assert!(
            host_neutral_registry_root(&unit(
                Some("pkg"),
                no_types,
                no_externs,
                sources,
                Some(&pkg),
                None,
                false,
            ))
            .is_none(),
            "{sources:?}"
        );
    }
    let adjacent = [PathBuf::from(
        "C:/Users/u/.cargo/registry/src2/index/pkg/lib.rs",
    )];
    assert!(
        host_neutral_registry_root(&unit(
            Some("pkg"),
            no_types,
            no_externs,
            &adjacent,
            Some(&pkg),
            None,
            false,
        ))
        .is_none()
    );
    let registry_root = PathBuf::from("C:/Users/u/.cargo/registry/src");
    let root_only = keyed_source_path(&registry_root, Some(&registry_root), &normalizer).unwrap();
    assert!(!root_only.starts_with(b"registry-src/"));

    let build_out = [PathBuf::from(
        "C:/Users/u/.cargo/registry/src/index/pkg/build/out/file.rs",
    )];
    assert!(
        host_neutral_registry_root(&unit(
            Some("pkg"),
            no_types,
            no_externs,
            &build_out,
            Some(&pkg),
            None,
            false,
        ))
        .is_none()
    );
    assert!(source_carries_build_script(&build_out[0]));
    let build_only = [PathBuf::from(
        "C:/Users/u/.cargo/registry/src/index/pkg/build/file.rs",
    )];
    assert!(
        host_neutral_registry_root(&unit(
            Some("pkg"),
            no_types,
            no_externs,
            &build_only,
            Some(&pkg),
            None,
            false,
        ))
        .is_some()
    );
    assert!(!source_carries_build_script(&build_only[0]));
    assert!(source_carries_build_script(Path::new(
        "registry/src/index/pkg/build/mid/out/file.rs"
    )));
    assert!(source_carries_build_script(Path::new("build/out/lib.rs")));
    assert!(!source_carries_build_script(Path::new("build/lib.rs")));
    assert!(!source_carries_build_script(Path::new("out/build/lib.rs")));
    assert!(!source_carries_build_script(Path::new("build")));
    assert!(!source_carries_build_script(Path::new(
        "build/build/lib.rs"
    )));
    let out_then_build = [PathBuf::from(
        "C:/Users/u/.cargo/registry/src/index/pkg/out/build/file.rs",
    )];
    assert!(
        host_neutral_registry_root(&unit(
            Some("pkg"),
            no_types,
            no_externs,
            &out_then_build,
            Some(&pkg),
            None,
            false,
        ))
        .is_some()
    );
    let named_build = PathBuf::from("C:/Users/u/.cargo/registry/src/index/build-0.1.0");
    let named_build_src = [PathBuf::from(
        "C:/Users/u/.cargo/registry/src/index/build-0.1.0/src/lib.rs",
    )];
    assert!(
        host_neutral_registry_root(&unit(
            Some("build"),
            no_types,
            no_externs,
            &named_build_src,
            Some(&named_build),
            None,
            false,
        ))
        .is_some()
    );

    assert!(applicable_host_neutral_root(true, true, &clean).is_none());
    assert!(applicable_host_neutral_root(false, false, &clean).is_none());
    assert!(applicable_host_neutral_root(true, false, &clean).is_none());
    assert!(unit_can_publish_remaps(
        Some("memchr"),
        Some(Path::new("lib.rs"))
    ));
    assert!(!unit_can_publish_remaps(None, Some(Path::new("lib.rs"))));
    assert!(!unit_can_publish_remaps(Some("memchr"), None));

    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let raw = std::ffi::OsStr::from_bytes(b"C:/Users/u/.cargo/registry/src/index/pkg/\xff.rs");
        assert!(!source_carries_build_script(Path::new(raw)));
        assert!(registry_directory_remaps(Path::new(raw), &three, '\\').is_empty());
    }

    let version = "rustc 1.99.0 (abc)\n host: x86_64-pc-windows-msvc\nhost-extra: kept\nHOST: not-a-host\nhost: second\n";
    assert_eq!(rustc_version_key_text(version, false), version);
    let text = rustc_version_key_text(version, true);
    assert!(!text.contains("host:"), "{text}");
    assert!(text.contains("host-extra: kept\n"), "{text}");
    assert!(text.contains("HOST: not-a-host\n"), "{text}");
    assert!(text.starts_with("rustc 1.99.0 (abc)\n"), "{text}");
    assert_eq!(host_neutral_version_flags(false, true), (false, true));
    assert_eq!(host_neutral_version_flags(true, false), (true, true));
    assert_eq!(host_neutral_version_flags(false, false), (false, false));
    assert_eq!(host_neutral_version_flags(true, true), (true, true));

    let digest = |drop_host: bool, namespace: bool| {
        let mut hasher = blake3::Hasher::new();
        hash_rustc_version_for_unit(&mut hasher, version, drop_host, namespace);
        hasher.finalize()
    };
    let manual = |drop_host: bool, namespace: bool| {
        let mut hasher = blake3::Hasher::new();
        let folded = rustc_version_key_text(version, drop_host);
        hasher.update(b"rustc_version:");
        hasher.update(folded.as_bytes());
        hasher.update(b"\n");
        if namespace {
            fold_field(&mut hasher, b"host_neutral_sources.v2:", b"1");
        }
        hasher.finalize()
    };
    assert_eq!(digest(false, false), manual(false, false));
    assert_eq!(digest(true, true), manual(true, true));
    assert_eq!(digest(false, true), manual(false, true));
    assert_eq!(digest(true, false), manual(true, false));
    assert_ne!(digest(false, false), digest(true, true));
    assert_ne!(digest(false, false), digest(false, true));
    assert_ne!(digest(false, true), digest(true, true));
    assert_ne!(digest(true, false), digest(true, true));

    let reg_root = PathBuf::from("C:/Users/u/.cargo/registry/src");
    let lib_win = PathBuf::from(r"C:\Users\u\.cargo\registry\src\index\memchr-2.7.4\src\lib.rs");
    let sibling =
        PathBuf::from(r"C:\Users\u\.cargo\registry\src\index\memchr-2.7.4\src\foo\mod.rs");
    let remaps = registry_directory_remaps(
        &reg_root,
        &[lib_win.clone(), sibling, lib_win.clone()],
        '\\',
    );
    assert!(remaps.windows(2).all(|pair| {
        let from = |arg: &String| {
            arg.strip_prefix("--remap-path-prefix=")
                .unwrap()
                .split_once('=')
                .unwrap()
                .0
                .len()
        };
        from(&pair[0]) <= from(&pair[1])
    }));
    assert!(remaps.iter().any(|arg| arg.contains("src\\foo\\")));
    for arg in &remaps {
        let body = arg.strip_prefix("--remap-path-prefix=").unwrap();
        let (from, to) = body.split_once('=').unwrap();
        assert!(from.contains('\\') && from.ends_with('\\'), "{arg}");
        assert!(
            to.starts_with("/kache/.cargo/registry/src/") && to.ends_with('/'),
            "{arg}"
        );
        assert!(!to.contains('\\') && !to.contains("lib.rs"), "{arg}");
        assert!(!from.contains("lib.rs"), "{arg}");
    }
    assert_eq!(
        registry_directory_remaps(&reg_root, std::slice::from_ref(&lib_win), '\\'),
        registry_directory_remaps(&reg_root, &[lib_win.clone(), lib_win.clone()], '\\')
    );
    assert!(registry_directory_remaps(&reg_root, &[], '\\').is_empty());
    assert!(
        registry_directory_remaps(Path::new("/"), &[PathBuf::from("/index/pkg/lib.rs")], '/')
            .is_empty()
    );
    let slash_remaps = registry_directory_remaps(&reg_root, &[lib_win], '/');
    assert!(slash_remaps.iter().all(|arg| {
        let from = arg
            .strip_prefix("--remap-path-prefix=")
            .unwrap()
            .split_once('=')
            .unwrap()
            .0;
        !from.contains('\\') && from.ends_with('/')
    }));

    let base = vec![
        "--remap-path-prefix=C:\\rustlib\\src\\rust=/rustc/abc".to_string(),
        "--remap-path-prefix=/rustlib/src/rust=/rustc/abc".to_string(),
        "--remap-path-prefix=/rustlib/src/rust/=/rustc/abc/".to_string(),
        "--remap-path-prefix=C:\\rustlib\\src\\rust\\=/rustc/abc/".to_string(),
        "--remap-path-prefix=/home/u/proj=/proc/self/cwd".to_string(),
        "--remap-path-prefix=/rustc/abc=/somewhere".to_string(),
        "--remap-path-prefix=noseparator".to_string(),
        "--cfg=foo".to_string(),
    ];
    let registry_flag =
        ["--remap-path-prefix=C:\\reg\\src\\=/kache/.cargo/registry/src/".to_string()];
    let listed = host_neutral_remap_list(base.clone(), &registry_flag);
    assert_eq!(
        listed,
        vec![
            "--remap-path-prefix=C:\\rustlib\\src\\rust\\=/rustc/abc/".to_string(),
            "--remap-path-prefix=/rustlib/src/rust/=/rustc/abc/".to_string(),
            "--remap-path-prefix=/rustlib/src/rust/=/rustc/abc/".to_string(),
            "--remap-path-prefix=C:\\rustlib\\src\\rust\\=/rustc/abc/".to_string(),
            "--remap-path-prefix=/home/u/proj=/proc/self/cwd".to_string(),
            "--remap-path-prefix=/rustc/abc=/somewhere".to_string(),
            "--remap-path-prefix=noseparator".to_string(),
            "--cfg=foo".to_string(),
            "--remap-path-prefix=C:\\reg\\src\\=/kache/.cargo/registry/src/".to_string(),
        ]
    );
    assert_eq!(
        rustc_remap_args(true, base.clone(), Some(&registry_flag)),
        Vec::<String>::new()
    );
    assert_eq!(rustc_remap_args(false, base.clone(), None), base);
    assert_eq!(rustc_remap_args(false, base, Some(&registry_flag)), listed);
    assert_eq!(
        rustc_remap_args(
            false,
            vec!["--remap-path-prefix=/rustlib/src/rust=/rustc/abc".to_string()],
            Some(&[]),
        ),
        vec!["--remap-path-prefix=/rustlib/src/rust/=/rustc/abc/".to_string()]
    );

    clear_host_neutral_decision();
    let mut args = RustcArgs::default();
    args.crate_name = Some("memchr".to_string());
    args.source_file = Some(PathBuf::from("lib.rs"));
    let plan = vec!["--remap-path-prefix=a/=/kache/.cargo/registry/src/a/".to_string()];
    publish_host_neutral_decision(&args, Some(plan.clone()));
    assert_eq!(
        take_host_neutral_decision(&args),
        HostNeutralDecision::Remaps(plan.clone())
    );
    assert_eq!(
        take_host_neutral_decision(&args),
        HostNeutralDecision::Unknown
    );

    publish_host_neutral_decision(&args, Some(plan.clone()));
    let mut other = args.clone();
    other.crate_name = Some("other".to_string());
    assert_eq!(
        take_host_neutral_decision(&other),
        HostNeutralDecision::Unknown
    );
    assert_eq!(
        take_host_neutral_decision(&args),
        HostNeutralDecision::Remaps(plan.clone())
    );

    let mut nameless = args.clone();
    nameless.source_file = None;
    publish_host_neutral_decision(&args, Some(plan.clone()));
    assert_eq!(
        take_host_neutral_decision(&nameless),
        HostNeutralDecision::Unknown
    );
    assert_eq!(
        take_host_neutral_decision(&args),
        HostNeutralDecision::Remaps(plan.clone())
    );

    publish_host_neutral_decision(&args, None);
    assert_eq!(take_host_neutral_decision(&args), HostNeutralDecision::Off);
    publish_host_neutral_decision(&args, Some(plan.clone()));
    publish_host_neutral_decision(&RustcArgs::default(), Some(vec!["x".to_string()]));
    assert_eq!(
        take_host_neutral_decision(&args),
        HostNeutralDecision::Remaps(plan.clone())
    );

    publish_host_neutral_decision(&args, Some(plan.clone()));
    assert_eq!(take_execute_remaps(&args, true), None);
    assert_eq!(take_execute_remaps(&args, false), Some(plan.clone()));
    assert_eq!(host_neutral_extra_remaps(HostNeutralDecision::Off), None);
    assert_eq!(
        host_neutral_extra_remaps(HostNeutralDecision::Unknown),
        None
    );
    assert_eq!(
        host_neutral_extra_remaps(HostNeutralDecision::Remaps(plan.clone())),
        Some(plan.clone())
    );

    publish_host_neutral_decision(&args, Some(plan.clone()));
    clear_host_neutral_decision();
    assert_eq!(
        take_host_neutral_decision(&args),
        HostNeutralDecision::Unknown
    );
    clear_host_neutral_decision();
}

fn registry_package(root: &Path) -> PathBuf {
    let package = root.join("registry/src/index/lanepkg-1.0.0");
    std::fs::create_dir_all(package.join("src/inner")).unwrap();
    std::fs::create_dir_all(package.join("tests/data")).unwrap();
    std::fs::write(package.join("src/lib.rs"), "mod inner;\npub fn f() {}\n").unwrap();
    std::fs::write(package.join("src/inner/mod.rs"), "pub fn g() {}\n").unwrap();
    package
}

#[test]
fn a_compile_first_registry_unit_keys_like_a_key_first_one() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let package = registry_package(&root);
    let source = package.join("src/lib.rs");
    let invocation = client_invocation(
        &package,
        &[
            ("OUT_DIR", None),
            ("CARGO_MANIFEST_DIR", Some(package.as_os_str())),
        ],
    );
    let args = RustcArgs::parse_for(
        &[
            "rustc".into(),
            "--crate-name".into(),
            "lanepkg".into(),
            source.to_str().unwrap().into(),
            "--crate-type=rlib".into(),
            "--edition=2021".into(),
        ],
        &invocation,
    )
    .unwrap();
    let hasher = FileHasher::new_for(&invocation);
    let normalizer = PathNormalizer::empty();
    let env = KeyEnv::from_parts(std::iter::empty::<(&str, &str)>(), Some(package.clone()));
    let emitted_key = || {
        provide_dep_info(
            DepInfo {
                source_files: vec![source.clone(), package.join("src/inner/mod.rs")],
                env_deps: vec![],
            },
            None,
        );
        compute_cache_key(&args, &hasher, &normalizer, &env).unwrap()
    };

    let key_first = compute_cache_key(&args, &hasher, &normalizer, &env).unwrap();
    let unremapped = emitted_key();
    assert_ne!(unremapped, key_first);

    let remaps = take_execute_remaps(&args, false).unwrap();
    let registry = root.join("registry/src");
    for dir in [
        "",
        "index/lanepkg-1.0.0/src/inner/",
        "index/lanepkg-1.0.0/tests/data/",
    ] {
        let remap = format!(
            "--remap-path-prefix={}{sep}{}={}",
            registry.display(),
            dir.replace('/', std::path::MAIN_SEPARATOR_STR),
            format_args!("/kache/.cargo/registry/src/{dir}"),
            sep = std::path::MAIN_SEPARATOR,
        );
        assert!(remaps.contains(&remap), "{remap}: {remaps:?}");
    }
    assert!(applied_registry_remaps(&args).is_some());
    assert_eq!(emitted_key(), key_first);
    assert_eq!(take_execute_remaps(&args, false), Some(remaps));

    // A source in another package took a remap the walk did not cover.
    let foreign = root.join("registry/src/index/other-1.0.0/src/x.rs");
    std::fs::create_dir_all(foreign.parent().unwrap()).unwrap();
    std::fs::write(&foreign, "pub fn x() {}\n").unwrap();
    provide_dep_info(
        DepInfo {
            source_files: vec![source.clone(), foreign.clone()],
            env_deps: vec![],
        },
        None,
    );
    let mixed = compute_cache_key(&args, &hasher, &normalizer, &env).unwrap();
    record_compiled_remaps(&args, None);
    provide_dep_info(
        DepInfo {
            source_files: vec![source.clone(), foreign],
            env_deps: vec![],
        },
        None,
    );
    let mixed_unremapped = compute_cache_key(&args, &hasher, &normalizer, &env).unwrap();
    assert_ne!(mixed, key_first);
    assert_ne!(mixed, mixed_unremapped);
}

#[test]
fn a_compile_that_applied_no_registry_remaps_keeps_the_ordinary_key() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let package = registry_package(&root);
    let mut args = RustcArgs::default();
    args.crate_name = Some("lanepkg_off".to_string());
    args.source_file = Some(package.join("src/lib.rs"));
    publish_host_neutral_decision(&args, None);
    assert_eq!(take_execute_remaps(&args, false), None);
    assert!(applied_registry_remaps(&args).is_none());
    assert_eq!(take_execute_remaps(&args, true), None);

    publish_host_neutral_decision(&args, Some(vec!["--remap-path-prefix=a/=b/".to_string()]));
    assert!(take_execute_remaps(&args, false).is_some());
    assert!(applied_registry_remaps(&args).is_some());
    assert_eq!(take_execute_remaps(&args, true), None);
    assert!(applied_registry_remaps(&args).is_none());
}

#[test]
fn applied_remaps_must_cover_every_source_directory() {
    let registry = PathBuf::from("/home/u/.cargo/registry/src");
    let own = registry.join("index/a-1.0.0/src/lib.rs");
    let other = registry.join("index/b-1.0.0/src/x.rs");
    let applied = registry_directory_remaps(
        &registry,
        std::slice::from_ref(&own),
        std::path::MAIN_SEPARATOR,
    );
    assert!(remaps_cover_closure(
        &registry,
        std::slice::from_ref(&own),
        &applied
    ));
    assert!(!remaps_cover_closure(
        &registry,
        &[own.clone(), other.clone()],
        &applied
    ));
    let both = registry_directory_remaps(
        &registry,
        &[own.clone(), other.clone()],
        std::path::MAIN_SEPARATOR,
    );
    assert!(remaps_cover_closure(&registry, &[own, other], &both));
}

#[test]
fn provisional_registry_remaps_need_a_plain_registry_unit() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let package = registry_package(&root);
    let source = package.join("src/lib.rs");
    let parse = |extra: &[&str], vars: &[(&str, Option<&std::ffi::OsStr>)]| {
        let invocation = client_invocation(&package, vars);
        let mut argv: Vec<String> = vec![
            "rustc".into(),
            "--crate-name".into(),
            "lanepkg".into(),
            source.to_str().unwrap().into(),
        ];
        argv.extend(extra.iter().map(|arg| arg.to_string()));
        RustcArgs::parse_for(&argv, &invocation).unwrap()
    };
    let manifest = ("CARGO_MANIFEST_DIR", Some(package.as_os_str()));
    let no_out = ("OUT_DIR", None);
    assert!(
        provisional_registry_remaps(&parse(&["--crate-type=rlib"], &[manifest, no_out])).is_some()
    );
    let out = root.join("out");
    assert!(
        provisional_registry_remaps(&parse(
            &["--crate-type=rlib"],
            &[manifest, ("OUT_DIR", Some(out.as_os_str()))]
        ))
        .is_none()
    );
    assert!(
        provisional_registry_remaps(&parse(&["--crate-type=proc-macro"], &[manifest, no_out]))
            .is_none()
    );
    let dylib = root.join("libm.so");
    assert!(
        provisional_registry_remaps(&parse(
            &["--extern", &format!("m={}", dylib.display())],
            &[manifest, no_out]
        ))
        .is_none()
    );
    let workspace = root.join("work");
    assert!(
        provisional_registry_remaps(&parse(
            &["--crate-type=rlib"],
            &[("CARGO_MANIFEST_DIR", Some(workspace.as_os_str())), no_out]
        ))
        .is_none()
    );
    assert!(
        provisional_registry_remaps(&parse(
            &["--crate-type=rlib"],
            &[no_out, ("CARGO_MANIFEST_DIR", None)]
        ))
        .is_none()
    );
    let mut script = parse(&["--crate-type=bin"], &[manifest, no_out]);
    script.crate_name = Some("build_script_build".to_string());
    assert!(provisional_registry_remaps(&script).is_none());
    let mut unnormalized = parse(&["--crate-type=rlib"], &[manifest, no_out]);
    unnormalized.path_normalize_disabled = true;
    assert!(provisional_registry_remaps(&unnormalized).is_none());
}

#[test]
fn package_directories_stop_at_their_limit() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let package = registry_package(&root);
    // Entries: src, tests, src/lib.rs, src/inner, tests/data, src/inner/mod.rs.
    let found = package_directories(&package, 6).unwrap();
    assert_eq!(found.len(), 5);
    assert!(package_directories(&package, 5).is_none());
    assert!(package_directories(&root.join("missing"), 6).is_none());
}

#[test]
fn a_registry_unit_outside_the_neutral_closure_keys_alike_in_both_lanes() {
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let package = registry_package(&root);
    std::fs::write(package.join("README.md"), "docs\n").unwrap();
    let source = package.join("src/lib.rs");
    std::fs::write(
        &source,
        "#![doc = include_str!(\"../README.md\")]\nmod inner;\npub fn f() {}\n",
    )
    .unwrap();
    let invocation = client_invocation(
        &package,
        &[
            ("OUT_DIR", None),
            ("CARGO_MANIFEST_DIR", Some(package.as_os_str())),
        ],
    );
    let args = RustcArgs::parse_for(
        &[
            "rustc".into(),
            "--crate-name".into(),
            "lanereadme".into(),
            source.to_str().unwrap().into(),
            "--crate-type=rlib".into(),
            "--edition=2021".into(),
        ],
        &invocation,
    )
    .unwrap();
    let hasher = FileHasher::new_for(&invocation);
    let normalizer = PathNormalizer::empty();
    let env = KeyEnv::from_parts(std::iter::empty::<(&str, &str)>(), Some(package.clone()));

    let key_first = compute_cache_key(&args, &hasher, &normalizer, &env).unwrap();
    // The closure names `src/../README.md`, so it is not host-neutral, yet the
    // compile still takes the package's remaps.
    let HostNeutralDecision::Remaps(plan) = take_host_neutral_decision(&args) else {
        panic!("a registry unit compiles with remaps");
    };
    assert!(!plan.is_empty());

    // No plan and no earlier compile: the compile-first lane.
    let remaps = take_execute_remaps(&args, false);
    assert!(remaps.is_some());
    let mut readme = package.join("src");
    readme.push("..");
    readme.push("README.md");
    provide_dep_info(
        DepInfo {
            source_files: vec![source.clone(), readme, package.join("src/inner/mod.rs")],
            env_deps: vec![],
        },
        None,
    );
    assert_eq!(
        compute_cache_key(&args, &hasher, &normalizer, &env).unwrap(),
        key_first
    );
}

#[cfg(unix)]
#[test]
fn a_package_that_cannot_be_walked_keys_without_remaps_in_both_lanes() {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let _lock = key_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let package = registry_package(&root);
    let source = package.join("src/lib.rs");
    let invocation = client_invocation(
        &package,
        &[
            ("OUT_DIR", None),
            ("CARGO_MANIFEST_DIR", Some(package.as_os_str())),
        ],
    );
    let args = RustcArgs::parse_for(
        &[
            "rustc".into(),
            "--crate-name".into(),
            "lanelocked".into(),
            source.to_str().unwrap().into(),
            "--crate-type=rlib".into(),
            "--edition=2021".into(),
        ],
        &invocation,
    )
    .unwrap();
    let hasher = FileHasher::new_for(&invocation);
    let normalizer = PathNormalizer::empty();
    let env = KeyEnv::from_parts(std::iter::empty::<(&str, &str)>(), Some(package.clone()));
    let walked = compute_cache_key(&args, &hasher, &normalizer, &env).unwrap();

    let locked = package.join("tests/data");
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
    let key_first = compute_cache_key(&args, &hasher, &normalizer, &env);
    let decision = take_host_neutral_decision(&args);
    let compiled = take_execute_remaps(&args, false);
    provide_dep_info(
        DepInfo {
            source_files: vec![source.clone(), package.join("src/inner/mod.rs")],
            env_deps: vec![],
        },
        None,
    );
    let emitted = compute_cache_key(&args, &hasher, &normalizer, &env);
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert_eq!(decision, HostNeutralDecision::Off);
    assert_eq!(compiled, None);
    let key_first = key_first.unwrap();
    assert_eq!(emitted.unwrap(), key_first);
    assert_ne!(key_first, walked);
}

#[test]
fn an_invocation_starts_without_an_earlier_compile_record() {
    let mut args = RustcArgs::default();
    args.crate_name = Some("scoped".to_string());
    args.source_file = Some(PathBuf::from("lib.rs"));
    record_compiled_remaps(&args, Some(vec!["x".to_string()]));
    {
        let _scope = InvocationKeyScope::enter();
        assert_eq!(compiled_remaps(&args), None);
        record_compiled_remaps(&args, None);
        assert_eq!(compiled_remaps(&args), Some(None));
    }
    assert_eq!(compiled_remaps(&args), Some(Some(vec!["x".to_string()])));
    record_compiled_remaps(&args, None);
}

#[test]
fn a_compile_record_belongs_to_one_crate_and_source() {
    let mut args = RustcArgs::default();
    args.crate_name = Some("owner".to_string());
    args.source_file = Some(PathBuf::from("lib.rs"));
    let _scope = InvocationKeyScope::enter();
    record_compiled_remaps(&args, Some(vec!["x".to_string()]));
    let mut other_source = args.clone();
    other_source.source_file = Some(PathBuf::from("main.rs"));
    let mut other_crate = args.clone();
    other_crate.crate_name = Some("other".to_string());
    assert_eq!(compiled_remaps(&other_source), None);
    assert_eq!(compiled_remaps(&other_crate), None);
    assert_eq!(compiled_remaps(&args), Some(Some(vec!["x".to_string()])));
}

/// On Windows a small source's hash is memoised too: the next process
/// takes it from the memo by the file's stamp, without reading the file.
#[cfg(windows)]
#[test]
fn a_small_windows_source_is_hashed_from_the_memo_in_the_next_process() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    std::fs::write(&source, "pub fn f() {}\n").unwrap();
    let db = dir.path().join("index.db");
    let first = FileHasher::persistent(&db);
    let hash = first.hash(&source).unwrap();
    first.flush_memo_as_if_settled();
    assert_eq!(first.stats().cache_misses, 1);
    let next = FileHasher::persistent(&db);
    assert_eq!(next.hash(&source).unwrap(), hash);
    assert_eq!(
        (next.stats().cache_hits, next.stats().cache_misses),
        (1, 0),
        "the memo row answers"
    );
    // An edit changes the stamp: the file is read again. It changes the
    // size too, so it can't share the first write's timestamp tick unseen.
    std::fs::write(&source, "pub fn gg() {}\n").unwrap();
    let edited = FileHasher::persistent(&db);
    assert_ne!(edited.hash(&source).unwrap(), hash);
    assert_eq!(edited.stats().cache_misses, 1);
}

/// A crate that embeds a folder with rust-embed (the canonical
/// `\\?\C:\…\a.svg`) and also includes each file through
/// `concat!(env!("CARGO_MANIFEST_DIR"), "/…/a.svg")` (`C:\…/a.svg`) names it
/// twice on Windows: the file is read once and both spellings get its hash.
#[cfg(windows)]
#[test]
fn a_windows_file_named_twice_in_one_closure_is_read_once() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("icons").join("bot.svg");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, b"<svg/>").unwrap();
    let changed = dir.path().join("icons").join("changed.svg");
    std::fs::write(&changed, b"<svg/>").unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    let spellings = |name: &str| {
        let verbatim = std::fs::canonicalize(dir.path().join("icons").join(name)).unwrap();
        let plain = PathBuf::from(format!(
            "{}/icons/{name}",
            root.to_str().unwrap().trim_start_matches(r"\\?\")
        ));
        assert_ne!(verbatim, plain, "two spellings of one file");
        (verbatim, plain)
    };
    let hasher = FileHasher::persistent(&dir.path().join("index.db"));
    // Only a settled stamp carries a hash to another spelling, as for a memo
    // row: a file written just now is read under each spelling.
    let fresh = dir.path().join("icons").join("fresh.svg");
    std::fs::write(&fresh, b"<svg/>").unwrap();
    let (fresh_verbatim, fresh_plain) = spellings("fresh.svg");
    hasher.hash(&fresh_verbatim).unwrap();
    hasher.hash(&fresh_plain).unwrap();
    assert_eq!(
        hasher.stats().cache_misses,
        2,
        "an unsettled stamp carries no hash"
    );
    // Std cannot set NTFS's change time back, so wait the settling out.
    std::thread::sleep(std::time::Duration::from_nanos(
        u64::try_from(HASH_SETTLE_NS).unwrap() + 100_000_000,
    ));
    let (verbatim, plain) = spellings("bot.svg");
    let first = hasher.hash(&verbatim).unwrap();
    assert_eq!(hasher.hash(&plain).unwrap(), first);
    assert_eq!(
        hasher.stats().cache_misses,
        3,
        "the second spelling reuses the first read"
    );
    // Each spelling keeps a stamp under its own path, which the env-use scan
    // and the checks after the compile stat again: the first one's would
    // read as a changed file there.
    for spelling in [&verbatim, &plain] {
        let recent = hasher
            .recent_hashes
            .borrow()
            .get(spelling)
            .cloned()
            .unwrap();
        assert_eq!(
            recent.fingerprint,
            Some(FileFingerprint::from_path(spelling).unwrap())
        );
    }
    hasher
        .env_dep_use(&plain, "OUT_DIR")
        .expect("the second spelling scans as unchanged");
    // Another file is still read.
    let other = dir.path().join("icons").join("other.svg");
    std::fs::write(&other, b"<svg/>").unwrap();
    hasher.hash(&other).unwrap();
    assert_eq!(hasher.stats().cache_misses, 4);
    // A file written after its first spelling was read is read again under
    // the second, which gets the new contents' hash.
    let (changed_verbatim, changed_plain) = spellings("changed.svg");
    let before = hasher.hash(&changed_verbatim).unwrap();
    std::fs::write(&changed, b"<svg></svg>").unwrap();
    let after = hasher.hash(&changed_plain).unwrap();
    assert_ne!(after, before, "the second spelling reads the new contents");
    assert_eq!(hasher.stats().cache_misses, 6);
}

#[test]
fn a_second_spelling_carries_a_hash_only_on_the_same_settled_strong_stamp() {
    let stamp = |path: &str, inode| FileFingerprint {
        path: path.to_string(),
        size: 12,
        mtime_ns: 1,
        ctime_ns: 1,
        inode,
        refs_id: None,
    };
    let first = |inode, observed_ns| ObservedFingerprint {
        fingerprint: stamp(r"C:\a\b.rs", inode),
        observed_ns,
    };
    let settled = first(7, 1 + HASH_SETTLE_NS);
    let other = stamp("c:/a/b.rs", 7);
    assert!(may_carry_over(&settled, &other, true));
    assert!(
        !may_carry_over(&first(7, HASH_SETTLE_NS), &other, true),
        "the first read had not settled"
    );
    assert!(
        !may_carry_over(&settled, &stamp(r"C:\a\b.rs", 7), true),
        "the same spelling is the memo's question"
    );
    for moved in [
        FileFingerprint {
            size: 13,
            ..other.clone()
        },
        FileFingerprint {
            mtime_ns: 2,
            ..other.clone()
        },
        FileFingerprint {
            ctime_ns: 2,
            ..other.clone()
        },
        FileFingerprint {
            inode: 8,
            refs_id: None,
            ..other.clone()
        },
    ] {
        assert!(!may_carry_over(&settled, &moved, true), "{moved:?}");
    }
    let anonymous = first(0, 1 + HASH_SETTLE_NS);
    let anonymous_other = stamp("c:/a/b.rs", 0);
    assert!(
        !may_carry_over(&anonymous, &anonymous_other, true),
        "no file index where one is required"
    );
    assert!(may_carry_over(&anonymous, &anonymous_other, false));
}

#[test]
fn separate_native_archive_transcripts_preserve_the_full_raw_key() {
    fn transcript(key: &mut impl KeyFold) {
        key.update(b"first");
        key.update_variants(b"raw-1", b"loose-1");
        key.update(b"both");
        key.update_variants(b"raw-2", b"loose-2");
        key.update(b"trailer");
    }
    let expected = blake3::hash(b"firstraw-1bothraw-2trailer");
    let mut plain = blake3::Hasher::new();
    transcript(&mut plain);
    assert_eq!(
        plain.finalize(),
        expected,
        "plain hasher must retain both raw inputs"
    );

    let mut key = GroupedHasher::new("archives");
    transcript(&mut key);
    assert_eq!(key.main.finalize(), expected);
    assert_eq!(
        key.loose_coff.unwrap().finalize(),
        blake3::hash(b"firstloose-1bothloose-2trailer")
    );
}

#[test]
fn the_literal_path_key_is_the_one_kept_before_outputs_were_checked() {
    let mut key = GroupedHasher::new("env_deps");
    key.update(b"first");
    key.fold_unproven_path("<OUT>/a", "/w/a");
    key.update(b"between");
    key.fold_unproven_path("<OUT>/b", "/w/b");
    key.update_variants(b"raw", b"loose");
    key.update(b"last");

    let expected = |label: &[u8], values: [&str; 2], archive: &[u8]| {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"first");
        fold_field(&mut hasher, label, values[0].as_bytes());
        hasher.update(b"between");
        fold_field(&mut hasher, label, values[1].as_bytes());
        hasher.update(archive);
        hasher.update(b"last");
        hasher.finalize()
    };
    let shared = ["<OUT>/a", "<OUT>/b"];
    assert_eq!(
        key.literal_paths.unwrap().finalize(),
        expected(b"env_dep_val:", ["/w/a", "/w/b"], b"raw")
    );
    assert_eq!(
        key.main.finalize(),
        expected(b"env_dep_unembedded.v1:", shared, b"raw")
    );
    assert_eq!(
        key.loose_coff.unwrap().finalize(),
        expected(b"env_dep_unembedded.v1:", shared, b"loose")
    );
}

#[test]
fn alternate_keys_list_every_other_key_an_entry_can_have() {
    let keys = |loose: Option<&str>, literal: Option<&str>| {
        KeyOutputs {
            loose_coff_key: loose.map(String::from),
            literal_paths_key: literal.map(String::from),
            ..KeyOutputs::default()
        }
        .alternate_keys()
        .join(",")
    };
    assert_eq!(keys(None, None), "");
    assert_eq!(keys(Some("loose"), None), "loose");
    assert_eq!(keys(None, Some("literal")), "literal");
    assert_eq!(keys(Some("loose"), Some("literal")), "loose,literal");
}

/// One closure can name a file as `src\decode\x.rs` (a module) and as
/// `src\decode/x.rs` (`include_str!("decode/x.rs")`) on Windows. Both are
/// one entry of the recent-hash map, so the scan of either must accept its
/// stamp. A doubled separator is the same case on Unix.
#[test]
fn env_dep_use_accepts_a_second_spelling_of_a_hashed_source() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("decode")).unwrap();
    let module = dir.path().join("decode").join("x.rs");
    std::fs::write(&module, r#"include!(concat!(env!("OUT_DIR"), "/g.rs"));"#).unwrap();
    let spelling = if cfg!(windows) {
        "decode/x.rs"
    } else {
        "decode//x.rs"
    };
    let included = dir.path().join(spelling);
    assert_eq!(included, module);
    assert_ne!(included.as_os_str(), module.as_os_str());
    let hasher = FileHasher::new();
    hasher.hash(&included).unwrap();
    hasher.hash(&module).unwrap();
    for path in [&included, &module] {
        assert_eq!(
            hasher.env_dep_use(path, "OUT_DIR").unwrap(),
            SourceEnvDepUse::IncludeLocator
        );
    }
    // A changed file is still refused under either spelling.
    std::fs::write(&module, "pub const CHANGED: u32 = 1;").unwrap();
    for path in [&included, &module] {
        assert!(hasher.env_dep_use(path, "OUT_DIR").is_err());
    }
}

#[test]
fn a_link_search_kind_splits_only_when_rustc_knows_it() {
    for kind in ["dependency", "crate", "native", "framework", "all"] {
        assert_eq!(
            link_search_kind(&format!("{kind}=/a=b")),
            (Some(kind), "/a=b")
        );
    }
    assert_eq!(link_search_kind("/a=b"), (None, "/a=b"));
    assert_eq!(link_search_kind("/plain"), (None, "/plain"));
}

/// Cargo treats a registry, Git or vendored package as fixed, so only a
/// package whose manifest someone edits brings its fields to the key.
#[test]
fn manifest_fields_key_only_packages_that_can_change() {
    let fields = |manifest_dir: Option<&str>, vars: &[(&str, &str)]| {
        let mut vars = vars.to_vec();
        vars.push(("CARGO_HOME", "/home/me/.cargo"));
        vars.extend(manifest_dir.map(|dir| ("CARGO_MANIFEST_DIR", dir)));
        let env =
            InvocationEnv::from_parts(vars, Some(PathBuf::from("/work")), None, "/tmp".into());
        let args = ["rustc", "src/lib.rs"].map(String::from);
        let args = RustcArgs::parse_for(&args, &env).unwrap();
        package_metadata(&args, &KeyEnv::from_invocation(&env))
            .into_iter()
            .map(|(name, value)| format!("{name}={}", value.to_str().unwrap()))
            .collect::<Vec<_>>()
    };
    let described = [("CARGO_PKG_DESCRIPTION", "a tool")];
    for (dir, keyed) in [
        (Some("/work/app"), true),
        (Some("/home/me/.cargo/git/checkouts/app-1/2"), false),
        (
            Some("/home/me/.cargo/registry/src/index-1/app-1.0.0"),
            false,
        ),
        (Some("/elsewhere/registry/src/index-1/app-1.0.0"), false),
        (None, false),
    ] {
        assert_eq!(!fields(dir, &described).is_empty(), keyed, "{dir:?}");
    }

    let every: Vec<_> = PACKAGE_METADATA_VARS.map(|name| (name, name)).into();
    assert_eq!(
        fields(Some("/work/app"), &every),
        PACKAGE_METADATA_VARS.map(|name| format!("{name}={name}"))
    );
    // Cargo sets a field the manifest leaves out to nothing.
    assert_eq!(
        fields(Some("/work/app"), &[("CARGO_PKG_HOMEPAGE", "")]),
        ["CARGO_PKG_HOMEPAGE="]
    );
    assert!(fields(Some("/work/app"), &[("CARGO_PKG_VERSION", "1.0.0")]).is_empty());
}

#[test]
fn key_target_cpu_native_follows_the_host_cpu() {
    // The same `-C target-cpu=native` compiles for different CPUs on
    // different machines, so their entries must not be shared.
    let _lock = key_test_lock();
    if !rustc_available() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("lib.rs");
    std::fs::write(&src, "pub fn f() {}\n").unwrap();
    let with = |extra: &[&str]| {
        let mut args = base_args(&src);
        args.extend(extra.iter().map(|arg| arg.to_string()));
        args
    };
    let key_on = |identity: &str, args: &[String]| {
        let _host = crate::host_cpu::override_identity(identity);
        key_with(args, &KeyEnv::default())
    };

    let native = with(&["-C", "target-cpu=native"]);
    assert_ne!(key_on("cpu-a", &native), key_on("cpu-b", &native));

    // A named CPU, or `native` overridden by a later flag, compiles the same
    // code everywhere.
    for args in [
        with(&["-C", "target-cpu=x86-64-v3"]),
        with(&["-C", "target-cpu=native", "-C", "target-cpu=x86-64-v3"]),
    ] {
        assert_eq!(key_on("cpu-a", &args), key_on("cpu-b", &args));
    }
}

#[test]
fn relocated_cc_units_share_small_header_hashes_and_guard_the_new_tree() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    let first = dir.path().join("first");
    let next = dir.path().join("next");
    let names = ["a.h", "b.h"];
    for tree in [&first, &next] {
        std::fs::create_dir(tree).unwrap();
        for name in names {
            std::fs::write(tree.join(name), "int shared;\n").unwrap();
        }
    }
    let writer = FileHasher::persistent(&db);
    let inputs = writer
        .cc_preprocess_fingerprints(
            &names.map(|name| (name.to_owned(), first.join(name))),
            "",
            &no_mapping,
        )
        .unwrap();
    let digest = "a".repeat(64);
    writer.cc_preprocess_memo_record_if_unchanged("memo", &digest, &inputs, &no_mapping);
    let resolve = |name: &str| vec![next.join(name)];
    let reader = FileHasher::persistent(&db);
    let (_, paths) = reader
        .cc_preprocess_memo_lookup("memo", resolve, &no_mapping)
        .unwrap();
    assert_eq!(paths, names.map(|name| next.join(name)));
    reader.flush_memo_as_if_settled();
    let mut warm = FileHasher::persistent(&db);
    warm.arm_too_new_guard(i64::MAX, 0);
    assert_eq!(
        warm.cc_preprocess_memo_lookup("memo", resolve, &no_mapping),
        Some((digest, paths))
    );
    assert_eq!(warm.stats().cache_hits, 2);
    assert_eq!(warm.stats().bytes_hashed, 0);
    assert!(!warm.inputs_changed_since_keyed());
    // Identical bytes do not make two observations of one path distinct.
    assert!(
        warm.cc_preprocess_memo_lookup("memo", |_| vec![next.join("a.h")], &no_mapping)
            .is_none()
    );
    std::fs::write(next.join("b.h"), "int edited_header;\n").unwrap();
    assert!(warm.inputs_changed_since_keyed());
    let later = FileHasher::persistent(&db);
    assert!(
        later
            .cc_preprocess_memo_lookup("memo", resolve, &no_mapping)
            .is_none()
    );
    // A second candidate can still satisfy the name, in the original order.
    let (_, paths) = later
        .cc_preprocess_memo_lookup(
            "memo",
            |name| vec![next.join(name), first.join(name)],
            &no_mapping,
        )
        .unwrap();
    assert_eq!(paths, [next.join("a.h"), first.join("b.h")]);
    let changed_during_mapping = |_: &Path| Some(content_hashes(b"unrelated", b"int shared;\n"));
    assert!(
        later
            .cc_preprocess_memo_lookup("memo", resolve, &changed_during_mapping)
            .is_none()
    );
}

/// A unit generated in the build directory reaches most headers through a
/// root that shares its sentinel with that directory, so every recorded name
/// has several candidate paths.
#[test]
fn relocated_cc_units_share_header_hashes_when_a_name_has_several_candidates() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("index.db");
    let first = dir.path().join("first");
    let next = dir.path().join("next");
    let names = ["a.h", "b.h"];
    for tree in [&first, &next] {
        std::fs::create_dir(tree).unwrap();
        for name in names {
            std::fs::write(tree.join(name), "int shared;\n").unwrap();
        }
    }
    let writer = FileHasher::persistent(&db);
    let inputs = writer
        .cc_preprocess_fingerprints(
            &names.map(|name| (name.to_owned(), first.join(name))),
            "",
            &no_mapping,
        )
        .unwrap();
    let digest = "a".repeat(64);
    writer.cc_preprocess_memo_record_if_unchanged("memo", &digest, &inputs, &no_mapping);
    let generated = next.join("generated");
    std::fs::create_dir(&generated).unwrap();
    let resolve = |name: &str| vec![generated.join(name), next.join(name)];
    let reader = FileHasher::persistent(&db);
    let (_, paths) = reader
        .cc_preprocess_memo_lookup("memo", resolve, &no_mapping)
        .unwrap();
    assert_eq!(paths, names.map(|name| next.join(name)));
    reader.flush_memo_as_if_settled();

    let mut warm = FileHasher::persistent(&db);
    warm.arm_too_new_guard(i64::MAX, 0);
    assert_eq!(
        warm.cc_preprocess_memo_lookup("memo", resolve, &no_mapping),
        Some((digest.clone(), paths.clone()))
    );
    assert_eq!(warm.stats().cache_hits, 2);
    assert_eq!(warm.stats().bytes_hashed, 0);
    assert!(!warm.inputs_changed_since_keyed());

    // An earlier candidate with other bytes is read and passed over, with
    // or without a mapped read of it.
    std::fs::write(generated.join("a.h"), "int other;\n").unwrap();
    let shadowed = FileHasher::persistent(&db);
    assert_eq!(
        shadowed.cc_preprocess_memo_lookup("memo", resolve, &no_mapping),
        Some((digest.clone(), paths.clone()))
    );
    assert_eq!(shadowed.stats().cache_hits, 2);
    assert_eq!(
        FileHasher::persistent(&db).cc_preprocess_memo_lookup("memo", resolve, &|_: &Path| None),
        Some((digest.clone(), paths.clone()))
    );
    // It wins when one read of it maps to the recorded content, and only a
    // read of the bytes that were hashed counts.
    let first_wins = [generated.join("a.h"), next.join("b.h")];
    let maps_to_recorded = |path: &Path| {
        let bytes = std::fs::read(path).ok()?;
        Some(content_hashes(&bytes, b"int shared;\n"))
    };
    let (_, mapped) = FileHasher::persistent(&db)
        .cc_preprocess_memo_lookup("memo", resolve, &maps_to_recorded)
        .unwrap();
    assert_eq!(mapped, first_wins);
    let changed_during_mapping = |_: &Path| Some(content_hashes(b"unrelated", b"int shared;\n"));
    assert_eq!(
        FileHasher::persistent(&db).cc_preprocess_memo_lookup(
            "memo",
            resolve,
            &changed_during_mapping
        ),
        Some((digest.clone(), paths))
    );
    // So does one with the recorded bytes, as before the lookup was batched.
    std::fs::write(generated.join("a.h"), "int shared;\n").unwrap();
    let (_, paths) = FileHasher::persistent(&db)
        .cc_preprocess_memo_lookup("memo", resolve, &no_mapping)
        .unwrap();
    assert_eq!(paths, first_wins);

    // Both names reach `a.h`, which is edited between the two stats. The
    // batch is keyed by path and still has a row for the first stamp; it
    // must not answer the second.
    std::fs::remove_file(generated.join("a.h")).unwrap();
    let edited_between_stats = |name: &str| {
        if name == "b.h" {
            std::fs::write(next.join("a.h"), "int edited_header;\n").unwrap();
        }
        vec![generated.join(name), next.join("a.h")]
    };
    assert!(
        FileHasher::persistent(&db)
            .cc_preprocess_memo_lookup("memo", edited_between_stats, &no_mapping)
            .is_none()
    );
}
