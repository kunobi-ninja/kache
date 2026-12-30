use super::*;

#[test]
fn header_availability_uses_each_clients_relative_paths_and_include_environment() {
    let root = tempfile::tempdir().unwrap();
    let mut clients = Vec::new();
    for name in ["first", "second"] {
        let cwd = root.path().join(name);
        fs::create_dir_all(cwd.join("src")).unwrap();
        fs::create_dir(cwd.join("include")).unwrap();
        fs::write(
            cwd.join("src/unit.c"),
            "#if __has_include(<optional.h>)\n#endif\nint x;\n",
        )
        .unwrap();
        let env =
            InvocationEnv::from_parts([("CPATH", "include")], Some(cwd.clone()), None, cwd.clone());
        let parsed =
            CcArgs::parse_for(&s(&["cc", "-c", "src/unit.c", "-o", "unit.o"]), &env).unwrap();
        clients.push((cwd, parsed));
    }
    fs::write(clients[0].0.join("include/optional.h"), "/* present */\n").unwrap();
    let inputs = [PathBuf::from("src/unit.c")];
    let digests = std::thread::scope(|threads| {
        clients
            .iter()
            .map(|(cwd, parsed)| {
                let inputs = &inputs;
                threads.spawn(move || {
                    let names =
                        cc_shadowing_names(parsed, inputs, &crate::cache_key::FileHasher::new())
                            .unwrap();
                    assert_eq!(names.probes.len(), 1);
                    assert!(
                        names.probes[0]
                            .candidates
                            .contains(&cwd.join("include/optional.h"))
                    );
                    assert!(
                        names.probes[0]
                            .candidates
                            .iter()
                            .all(|path| path.is_absolute())
                    );
                    digest_cc_shadowing_names(parsed, &names).unwrap()
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_ne!(digests[0], digests[1]);
    fs::write(
        clients[1].0.join("include/optional.h"),
        "/* now present */\n",
    )
    .unwrap();
    assert_ne!(
        digest_cc_include_shadowing(&clients[1].1, &inputs).unwrap(),
        digests[1]
    );
}

#[cfg(unix)]
#[test]
fn concurrent_clients_preprocess_and_compile_with_their_own_context() {
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let snapshot = |root: &Path, token: &str, epoch: &str| {
        let root = root.canonicalize().unwrap();
        for name in ["bin", "home", "tmp"] {
            fs::create_dir(root.join(name)).unwrap();
        }
        fs::write(root.join("unit.c"), "int x;\n").unwrap();
        kache_fs::testutil::write_executable(
            &root.join("bin/client-cc"),
            r#"#!/bin/sh
mode=compile
out=unit.o
dep=
while [ "$#" -gt 0 ]; do
    case "$1" in
        -E) mode=preprocess ;;
        -o) out=$2; shift ;;
        -MF) dep=$2; shift ;;
    esac
    shift
done
printf '%s\n' "$CLIENT_TOKEN" "$SOURCE_DATE_EPOCH" "$HOME" "$TMPDIR" "$PWD" > "$mode.context"
if [ -n "$dep" ]; then
    printf 'unit.o: unit.c\n' > "$dep"
    printf '%s' "$dep" > "$mode.dep-location"
fi
if [ "$mode" = preprocess ]; then
    test "$KACHE_CC_KEY_PROBE" = 1 || exit 7
    printf 'int x = %s;\n' "$CLIENT_TOKEN"
else
    printf '%s:%s' "$CLIENT_TOKEN" "$SOURCE_DATE_EPOCH" > "$out"
fi
"#,
        );
        let home = root.join("home");
        let temp = root.join("tmp");
        InvocationEnv::from_parts(
            [
                ("PATH", "bin".into()),
                ("CLIENT_TOKEN", token.into()),
                ("SOURCE_DATE_EPOCH", epoch.into()),
                ("HOME", home.as_os_str().to_owned()),
                ("TMPDIR", temp.as_os_str().to_owned()),
            ],
            Some(root.to_path_buf()),
            Some(home),
            temp,
        )
    };
    let first_env = snapshot(first.path(), "11", "13");
    let second_env = snapshot(second.path(), "29", "31");
    let compile = |env: &InvocationEnv| {
        let compiler = CcCompiler::new().with_invocation_env(env);
        let argv = s(&["client-cc", "-c", "unit.c", "-o", "unit.o"]);
        let parsed = compiler.parse(&argv).unwrap();
        assert_eq!(parsed.program, "client-cc");
        assert_eq!(parsed.rest, argv[1..]);
        assert_eq!(parsed.sources, vec![PathBuf::from("unit.c")]);
        let maps = cc_prefix_maps(&parsed, &[]);
        let expansion =
            preprocess_hash(&parsed, &maps, &crate::cache_key::FileHasher::new(), true).unwrap();
        let token = env.var("CLIENT_TOKEN").unwrap();
        let epoch = env.var("SOURCE_DATE_EPOCH").unwrap();
        assert_eq!(
            expansion.hash,
            blake3::hash(format!("int x = {token};\n").as_bytes())
                .to_hex()
                .to_string()
        );
        let root = env.cwd().unwrap();
        let private_depfile = fs::read_to_string(root.join("preprocess.dep-location")).unwrap();
        assert!(Path::new(&private_depfile).starts_with(env.temp_dir()));
        let result = compiler.execute(&parsed).unwrap();
        assert_eq!(result.exit_code, 0, "{}", result.stderr);
        assert_eq!(
            fs::read_to_string(root.join("unit.o")).unwrap(),
            format!("{token}:{epoch}")
        );
        assert_eq!(result.artifacts.outputs().len(), 1);
        assert_eq!(result.artifacts.outputs()[0].path, root.join("unit.o"));
        let expected = format!(
            "{token}\n{epoch}\n{}\n{}\n{}\n",
            env.home_dir().unwrap().display(),
            env.temp_dir().display(),
            root.display()
        );
        for stage in ["preprocess", "compile"] {
            assert_eq!(
                fs::read_to_string(root.join(format!("{stage}.context"))).unwrap(),
                expected
            );
        }
        expansion.hash
    };
    let (left, right) = std::thread::scope(|scope| {
        let left = scope.spawn(|| compile(&first_env));
        let right = scope.spawn(|| compile(&second_env));
        (left.join().unwrap(), right.join().unwrap())
    });
    assert_ne!(
        left, right,
        "the expansion must depend on the requesting client's environment"
    );
}

fn s(args: &[&str]) -> Vec<String> {
    args.iter().map(|a| a.to_string()).collect()
}

#[test]
fn cc_flags_dep_info_is_gnu_only() {
    use crate::compiler::flags::{Dialect, FlagClass};
    // The `-MM?D|-M[FTQPG]` gnu dep-info row is tagged Gnu-only.
    // Under Gnu every spelling is inert (NoObjectEffect).
    for flag in ["-MD", "-MMD", "-MT", "-MF", "-MQ", "-MP", "-MG"] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            Some(FlagClass::NoObjectEffect),
            "{flag} should be inert dep-info under Gnu"
        );
    }
    // Under Cl:
    // - `-MD` and `-MT` are CRT-selection flags, classified as
    //   CapturedByProbe by the Layer 2 cl rows. They must NOT refuse.
    for flag in ["-MD", "-MT"] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Cl),
            Some(FlagClass::CapturedByProbe),
            "{flag} should be CapturedByProbe under Cl (CRT selection)"
        );
    }
    // - The rest (`-MMD`, `-MF`, `-MQ`, `-MP`, `-MG`) have no
    //   cl-specific row and still refuse (return None) under Cl.
    for flag in ["-MMD", "-MF", "-MQ", "-MP", "-MG"] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Cl),
            None,
            "{flag} must refuse under Cl (no cl-specific row)"
        );
    }
    // a dialect-less row still classifies under both
    assert_eq!(
        classify_cc_flag("-DFOO", Dialect::Cl),
        Some(FlagClass::PreprocessorCaptured)
    );
}

#[test]
fn clang_cl_flag_classification() {
    use crate::compiler::flags::{Dialect, FlagClass};
    let cl = Dialect::Cl;
    // codegen → CapturedByProbe (keyed via -###).
    // Note: bare -O1/-O2 stay ModeledInKey under Cl — the earlier
    // dialect-agnostic `-O[0-3sz]?` CC_FLAGS row matches them first.
    // The /Onn forms, -Od, and -Ox fall through to the cl regex →
    // CapturedByProbe. Both mechanisms key the level (no collision).
    for f in [
        "-guard:cf,nochecks",
        "-Gy",
        "-Gw",
        "-Oy",
        "/Oy",
        "-Oy-",
        "-Zl",
        "/fp:fast",
        "/clang:-fno-finite-math-only",
        "-fms-compatibility-version=19.50",
        "-MD",
        "-MT",
        "/MD",
        "/O2",
    ] {
        assert_eq!(
            classify_cc_flag(f, cl),
            Some(FlagClass::CapturedByProbe),
            "{f}"
        );
    }
    // output + ignored → NoObjectEffect (accepted, not keyed)
    for f in ["-Fofoo.obj", "/Fofoo.obj", "-Zc:inline", "/Wall", "/W4"] {
        assert_eq!(
            classify_cc_flag(f, cl),
            Some(FlagClass::NoObjectEffect),
            "{f}"
        );
    }
    // standard → ModeledInKey; forced include → PreprocessorCaptured
    assert_eq!(
        classify_cc_flag("-std:c++20", cl),
        Some(FlagClass::ModeledInKey)
    );
    assert_eq!(
        classify_cc_flag("-FIfoo.h", cl),
        Some(FlagClass::PreprocessorCaptured)
    );
    // gnu unaffected: -MD is still inert dep-info under Gnu
    assert_eq!(
        classify_cc_flag("-MD", Dialect::Gnu),
        Some(FlagClass::NoObjectEffect)
    );
}

#[test]
fn parse_records_tool_family() {
    let gnu = CcArgs::parse(&s(&["gcc", "-c", "a.c"])).unwrap();
    assert_eq!(gnu.family, ToolFamily::Gnu);
    let cl = CcArgs::parse(&s(&["clang-cl.exe", "-c", "a.c"])).unwrap();
    assert_eq!(cl.family, ToolFamily::ClangCl);
}

#[test]
fn tool_family_detects_clang_cl_and_dialects() {
    use crate::compiler::flags::Dialect;
    let f = |prog: &str, rest: &[&str]| ToolFamily::detect(prog, &s(rest));

    assert_eq!(f("clang-cl", &[]), ToolFamily::ClangCl);
    assert_eq!(f("clang-cl.exe", &[]), ToolFamily::ClangCl);
    assert_eq!(f(r"C:\VS\bin\clang-cl.EXE", &[]), ToolFamily::ClangCl);
    assert_eq!(f("clang", &["--driver-mode=cl"]), ToolFamily::ClangCl);
    assert_eq!(f("clang", &[]), ToolFamily::Clang);
    assert_eq!(f("clang++-17", &[]), ToolFamily::Clang);
    assert_eq!(f("clang-15", &[]), ToolFamily::Clang);
    assert_eq!(f("aarch64-linux-gnu-clang", &[]), ToolFamily::Clang);
    assert_eq!(
        f("armv7a-linux-androideabi21-clang++-18", &[]),
        ToolFamily::Clang
    );
    assert_eq!(f("clang-cl-17", &[]), ToolFamily::ClangCl);
    assert_eq!(f("x86_64-w64-mingw32-clang-cl", &[]), ToolFamily::ClangCl);
    assert_eq!(f("gcc", &[]), ToolFamily::Gnu);
    assert_eq!(f("arm-linux-gnueabihf-gcc", &[]), ToolFamily::Gnu);
    assert_eq!(f("/usr/bin/cc", &[]), ToolFamily::Gnu);
    assert_eq!(f("g++", &[]), ToolFamily::Gnu);

    assert_eq!(ToolFamily::Gnu.dialect(), Dialect::Gnu);
    assert_eq!(ToolFamily::Clang.dialect(), Dialect::Gnu);
    assert_eq!(ToolFamily::ClangCl.dialect(), Dialect::Cl);
}

// ── dialect-aware parser ─────────────────────────────────────

#[test]
fn clang_cl_output_and_std_parse() {
    use crate::compiler::flags::Dialect;
    let p = CcArgs::parse(&s(&[
        "clang-cl",
        "-c",
        "-Fobuild\\foo.obj",
        "-std:c++20",
        "foo.c",
    ]))
    .unwrap();
    assert_eq!(p.family.dialect(), Dialect::Cl);
    assert_eq!(p.output.as_ref().unwrap().to_str(), Some("build\\foo.obj"));
    assert_eq!(
        p.object_output_path().unwrap().to_str(),
        Some("build\\foo.obj")
    );
    assert_eq!(p.std.as_deref(), Some("c++20"));
    // /-spellings too
    let q = CcArgs::parse(&s(&["clang-cl", "-c", "/Fofoo.obj", "/std:c++17", "foo.c"])).unwrap();
    assert_eq!(q.output.as_ref().unwrap().to_str(), Some("foo.obj"));
    assert_eq!(q.std.as_deref(), Some("c++17"));
}

#[test]
fn parser_skips_gnu_only_rows_under_cl() {
    // -MT is a value-consuming gnu dep row. Under gcc the parser
    // consumes it AND its following token; under clang-cl the gnu row
    // is skipped (there -MT is single-token CRT selection), so the
    // next token is parsed independently rather than swallowed. The
    // value token carries a source extension so a broken skip is
    // observable: if -MT failed to consume it, it would surface as a
    // second source.
    let gnu = CcArgs::parse(&s(&["gcc", "-c", "-MT", "tgt.c", "a.c"])).unwrap();
    assert_eq!(gnu.sources.len(), 1, "-MT should consume tgt.c under gnu");
    assert_eq!(gnu.sources[0].to_str(), Some("a.c"));

    // Under clang-cl the gnu -MT row is skipped, so -MT does NOT
    // consume the following token; a.c is still the source. (If the
    // skip were broken, -MT would swallow a.c → sources empty.)
    let cl = CcArgs::parse(&s(&["clang-cl", "-c", "-MT", "a.c"])).unwrap();
    assert_eq!(cl.sources.len(), 1, "-MT must not consume a.c under cl");
    assert_eq!(cl.sources[0].to_str(), Some("a.c"));
}

#[test]
fn config_args_keeps_crt_flags_under_cl_strips_dep_under_gnu() {
    // Gnu: -MT is per-TU dep-target noise → stripped (with its value).
    let gnu = CcArgs::parse(&s(&["gcc", "-c", "-MT", "tgt", "-DFOO", "a.c"])).unwrap();
    assert!(!gnu.config_args().iter().any(|a| a == "-MT" || a == "tgt"));
    assert!(gnu.config_args().iter().any(|a| a == "-DFOO"));

    // Cl: -MT is CRT selection (CapturedByProbe) → MUST stay in the
    // probe-memo key, or a -MT compile reuses a -MD record (false hit).
    let cl = CcArgs::parse(&s(&["clang-cl", "-c", "-MT", "-DFOO", "a.c"])).unwrap();
    assert!(cl.config_args().iter().any(|a| a == "-MT"));

    // -MD — the spelling that motivated #285 — must likewise stay.
    let cl_md = CcArgs::parse(&s(&["clang-cl", "-c", "-MD", "-DFOO", "a.c"])).unwrap();
    assert!(cl_md.config_args().iter().any(|a| a == "-MD"));
}

#[test]
fn probe_args_strip_terminal_formatting_and_preserve_operands() {
    for driver in ["clang", "clang-cl"] {
        for flag in [
            "-fcolor-diagnostics",
            "-fno-color-diagnostics",
            "-fansi-escape-codes",
            "-fdiagnostics-color=always",
            "-fdiagnostics-format=msvc",
        ] {
            let parsed = CcArgs::parse(&s(&[driver, "-c", flag, "a.c", "-O2"])).unwrap();
            assert_eq!(parsed.probe_args(), s(&["-c", "a.c", "-O2"]));
            assert_eq!(parsed.config_args(), s(&["-c", "\0source-suffix=c", "-O2"]));
            assert!(parsed.rest.iter().any(|arg| arg == flag));
        }
    }
    let parsed = CcArgs::parse(&s(&[
        "clang",
        "-c",
        "-Xclang",
        "-fansi-escape-codes",
        "-Xclang",
        "-ffp-contract=off",
        "-I",
        "-fcolor-diagnostics",
        "-o",
        "-fansi-escape-codes",
        "a.c",
        "-Xclang",
    ]))
    .unwrap();
    assert_eq!(
        parsed.probe_args(),
        s(&[
            "-c",
            "-Xclang",
            "-ffp-contract=off",
            "-I",
            "-fcolor-diagnostics",
            "-o",
            "-fansi-escape-codes",
            "a.c",
            "-Xclang",
        ])
    );
}

/// #1981: the `cc -###` record is keyed by `config_args`, and without `-x`
/// the driver picks the language from the source suffix. A `.S` file and a
/// `.c` file with the same flags must not share one record.
#[test]
fn config_args_separate_sources_of_different_languages() {
    let config = |source: &str| {
        CcArgs::parse(&s(&["cc", "-c", source, "-O2"]))
            .unwrap()
            .config_args()
    };
    assert_eq!(config("t.c"), s(&["-c", "\0source-suffix=c", "-O2"]));
    assert_eq!(config("t.S"), s(&["-c", "\0source-suffix=S", "-O2"]));
    assert_ne!(config("t.c"), config("t.S"));
    // The marker stands where the source stood, so a `-x` keeps applying
    // only to the inputs after it.
    let config_of = |args: &[&str]| CcArgs::parse(&s(args)).unwrap().config_args();
    assert_eq!(
        config_of(&["cc", "-c", "-x", "c", "t.S"]),
        s(&["-c", "-x", "c", "\0source-suffix=S"])
    );
    assert_eq!(
        config_of(&["cc", "-c", "t.S", "-x", "c"]),
        s(&["-c", "\0source-suffix=S", "-x", "c"])
    );
}

/// The suffix is kept with its case: `.S` is assembly the preprocessor
/// runs over, `.s` is plain assembly, `.C` is C++ and `.c` is C.
#[test]
fn config_args_keep_the_source_suffix_case() {
    let config = |source: &str| {
        CcArgs::parse(&s(&["cc", "-c", source, "-O2"]))
            .unwrap()
            .config_args()
    };
    assert_ne!(config("t.S"), config("t.s"));
    assert_ne!(config("t.C"), config("t.c"));
}

/// One record still serves every TU of a language: only the suffix of a
/// source path enters `config_args`.
#[test]
fn config_args_share_one_record_across_sources_of_one_language() {
    let config = |source: &str| {
        CcArgs::parse(&s(&["cc", "-c", source, "-O2"]))
            .unwrap()
            .config_args()
    };
    assert_eq!(config("a.c"), config("dir/b.c"));
    assert_eq!(config("x.y/a.cpp"), config("b.cpp"));
}

/// The marker reads the extension the way `looks_like_source` does: a dot
/// in a directory name is not a suffix.
#[test]
fn source_suffix_marker_keeps_only_the_file_extension() {
    assert_eq!(source_suffix_marker("dir/t.S"), "\0source-suffix=S");
    assert_eq!(source_suffix_marker("x.y/unit"), "\0source-suffix=");
}

/// Each PIC/PIE spelling emits different code, so each gets its own key.
/// Unix only: the key runs a shell fixture.
#[cfg(unix)]
#[test]
fn each_pic_spelling_has_its_own_cc_key() {
    // The key reads the current directory and env through the prefix maps.
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let fake_cc =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_cc_diagnostics.sh");
    let compiler = CcCompiler::new();
    let file_hasher = crate::cache_key::FileHasher::new();
    let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
    let cache = dir.path().join("cache");
    let key = |flags: &[&str]| {
        let mut args = vec![
            fake_cc.to_string_lossy().into_owned(),
            "-c".into(),
            source.to_string_lossy().into_owned(),
        ];
        args.extend(flags.iter().map(|flag| flag.to_string()));
        compiler
            .cache_key(
                &compiler.parse(&args).unwrap(),
                &KeyCtx {
                    invocation_env: &crate::invocation::InvocationEnv::capture(),
                    file_hasher: &file_hasher,
                    path_normalizer: &path_normalizer,
                    cache_dir: &cache,
                    key_salt: None,
                    key_env_vars: &[],
                    extra_inputs_digest: None,
                    build_script_inputs_digest: None,
                },
            )
            .unwrap()
    };
    let keys: Vec<_> = [&[][..], &["-fPIC"], &["-fpic"], &["-fPIE"], &["-fpie"]]
        .iter()
        .map(|flags| key(flags))
        .collect();
    for (i, a) in keys.iter().enumerate() {
        for b in &keys[i + 1..] {
            assert_ne!(a, b);
        }
    }
}

#[cfg(unix)]
#[test]
fn terminal_formatting_shares_cc_keys_with_cold_and_warm_probes() {
    // The key reads the current directory and env through the prefix maps.
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let fake_cc =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_cc_diagnostics.sh");
    let compiler = CcCompiler::new();
    let file_hasher = crate::cache_key::FileHasher::new();
    let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
    let parse = |flags: &[&str]| {
        let mut args = vec![
            fake_cc.to_string_lossy().into_owned(),
            "-c".into(),
            source.to_string_lossy().into_owned(),
        ];
        args.extend(flags.iter().map(|flag| flag.to_string()));
        compiler.parse(&args).unwrap()
    };
    let key = |flags: &[&str], cache: &Path| {
        compiler
            .cache_key(
                &parse(flags),
                &KeyCtx {
                    invocation_env: &crate::invocation::InvocationEnv::capture(),
                    file_hasher: &file_hasher,
                    path_normalizer: &path_normalizer,
                    cache_dir: cache,
                    key_salt: None,
                    key_env_vars: &[],
                    extra_inputs_digest: None,
                    build_script_inputs_digest: None,
                },
            )
            .unwrap()
    };
    let warm = dir.path().join("warm");
    let baseline = key(&[], &warm);
    for (index, flag) in [
        "-fcolor-diagnostics",
        "-fno-color-diagnostics",
        "-fdiagnostics-color=always",
        "-fansi-escape-codes",
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(
            key(&[flag], &dir.path().join(format!("cold-{index}"))),
            baseline
        );
        assert_eq!(key(&[flag], &warm), baseline);
    }
    assert_ne!(key(&["-ffp-contract=off"], &warm), baseline);
}

#[cfg(unix)]
#[test]
fn a_driver_alias_shares_one_read_but_both_paths_are_guarded() {
    use crate::cache_key::FileHasher;
    use crate::probe::{CcProber, ProbeRequest, probe_for};
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let driver = root.join("cc");
    let alias = root.join("clang");
    kache_fs::testutil::write_executable(
        &driver,
        r#"#!/bin/sh
case "$1" in
    -###) echo ' "./clang" "-cc1" "a.c"' >&2 ;;
    --version) echo 'fixture' ;;
esac
"#,
    );
    std::os::unix::fs::symlink(&driver, &alias).unwrap();
    let env = InvocationEnv::from_parts(
        Vec::<(String, String)>::new(),
        Some(root.clone()),
        None,
        root.clone(),
    );
    let parsed = CcArgs::parse_for(&s(&[driver.to_str().unwrap(), "-c", "a.c"]), &env).unwrap();
    let request = ProbeRequest {
        compiler: &parsed.program,
        args: &parsed.rest,
        key_args: &[],
        per_tu_paths: &[],
        windows_aware: true,
    };
    let tools = probe_for(&root, &CcProber, &request, &env).unwrap().tools;
    let mut files = FileHasher::new_for(&env);
    files.arm_too_new_guard(crate::cache_key::stamp_clock_ns() + 60_000_000_000, 0);
    let key = cc_toolchain_content(&parsed, &tools, &files).unwrap();
    let observed = files.take_guarded_inputs();
    assert_eq!(observed.len(), 1);
    assert!(!FileHasher::guarded_inputs_moved_since_hash(&observed));
    fs::remove_file(&alias).unwrap();
    fs::copy(&driver, &alias).unwrap();
    assert!(FileHasher::guarded_inputs_moved_since_hash(&observed));
    assert_eq!(key, cc_toolchain_content(&parsed, &tools, &files).unwrap());
    assert_eq!(files.take_guarded_inputs().len(), 2);
    assert_ne!(key, cc_toolchain_content(&parsed, &[], &files).unwrap());
}

/// Keys before the input-race, diagnostics and resolution-validation fixes
/// use incompatible artifact recipes. Unix only: the key runs a shell fixture.
#[cfg(unix)]
#[test]
fn a_cc_key_never_uses_an_older_artifact_schema() {
    // The key reads the current directory and env through the prefix maps.
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let fake_cc =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_cc_diagnostics.sh");
    let compiler = CcCompiler::new();
    let file_hasher = crate::cache_key::FileHasher::new();
    let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
    let parsed = compiler
        .parse(&[
            fake_cc.to_string_lossy().into_owned(),
            "-c".into(),
            source.to_string_lossy().into_owned(),
        ])
        .unwrap();
    let ctx = KeyCtx {
        invocation_env: &crate::invocation::InvocationEnv::capture(),
        file_hasher: &file_hasher,
        path_normalizer: &path_normalizer,
        cache_dir: &dir.path().join("cache"),
        key_salt: None,
        key_env_vars: &[],
        extra_inputs_digest: None,
        build_script_inputs_digest: None,
    };
    let key = |outcome: Result<CcKeyOutcome>| match outcome.unwrap() {
        CcKeyOutcome::Key(key) => key,
        CcKeyOutcome::Deferred(_) => panic!("an expansion key is never deferred"),
    };
    let today = key(compiler.cache_key_with(&parsed, &ctx, CcKeyDiscovery::Expansion));
    assert_eq!(
        today,
        key(compiler.cache_key_with(&parsed, &ctx, CcKeyDiscovery::Expansion))
    );
    for old_schema in [
        b"cc_artifact_schema:2\n",
        b"cc_artifact_schema:3\n",
        b"cc_artifact_schema:4\n",
        b"cc_artifact_schema:5\n",
    ] {
        let before =
            key(compiler.cache_key_under(old_schema, &parsed, &ctx, CcKeyDiscovery::Expansion));
        assert_ne!(today, before);
    }
}

#[test]
fn terminal_formatting_shares_the_compile_first_read_set_memo() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let fake_cc =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_cc_diagnostics.sh");
    let memo = |flags: &[&str]| {
        let mut args = vec![
            fake_cc.to_string_lossy().into_owned(),
            "-c".into(),
            source.to_string_lossy().into_owned(),
        ];
        args.extend(flags.iter().map(|flag| flag.to_string()));
        let parsed = CcArgs::parse(&args).unwrap();
        test_memo_key(&parsed, &[], "fake clang 1.0").unwrap()
    };
    let baseline = memo(&[]);
    for flag in [
        "-fcolor-diagnostics",
        "-fno-color-diagnostics",
        "-fansi-escape-codes",
        "-fdiagnostics-color=always",
    ] {
        assert_eq!(memo(&[flag]), baseline);
    }
    assert_eq!(memo(&["-Xclang", "-fansi-escape-codes"]), baseline);
    assert_ne!(memo(&["-ffp-contract=off"]), baseline);
}

/// The probe-memo key must carry the separated `--param` VALUE.
///
/// `--param` is `CapturedByProbe` (#580), so its codegen effect is keyed
/// only through the resolved `cc -###` tokens — and the resolved record is
/// memoized per `config_args()`. The value rides in a bare token the flag
/// classifier calls inert, so if `config_args()` dropped it, two compiles
/// differing only in that value would share one probe record and collide
/// on a single key: a false hit under gcc, where the parameter really does
/// change codegen (`--param ssp-buffer-size=4` vs `=32` decides whether an
/// 8-byte buffer gets a stack canary).
///
/// It survives because it is neither a `drops_value` flag nor a source
/// file — `.h`/bare tokens are outside `SOURCE_EXTENSIONS`. Pin that, since
/// it is load-bearing for soundness and not obvious from the row itself.
#[test]
fn config_args_keeps_separated_param_value_issue_580() {
    let four = CcArgs::parse(&s(&["gcc", "-c", "--param", "ssp-buffer-size=4", "a.c"])).unwrap();
    let cfg = four.config_args();
    assert!(
        cfg.iter().any(|a| a == "--param"),
        "--param must stay in the probe-memo key: {cfg:?}"
    );
    assert!(
        cfg.iter().any(|a| a == "ssp-buffer-size=4"),
        "--param's value must stay in the probe-memo key: {cfg:?}"
    );

    // The whole point: a different value is a different memo key, so the
    // two compiles cannot share one resolved-invocation record.
    let thirty_two =
        CcArgs::parse(&s(&["gcc", "-c", "--param", "ssp-buffer-size=32", "a.c"])).unwrap();
    assert_ne!(
        cfg,
        thirty_two.config_args(),
        "differing --param values must not share a probe-memo key"
    );

    // Same for the forced-include header path, whose value token is inert
    // for the same reason (`.h` is not a source extension).
    let inc = CcArgs::parse(&s(&["gcc", "-c", "--include", "pfx.h", "a.c"])).unwrap();
    let inc_cfg = inc.config_args();
    assert!(
        inc_cfg.iter().any(|a| a == "--include") && inc_cfg.iter().any(|a| a == "pfx.h"),
        "--include and its header must stay in the probe-memo key: {inc_cfg:?}"
    );
    assert_eq!(
        inc.sources.len(),
        1,
        "the forced-include header must not be parsed as a second source: {:?}",
        inc.sources
    );
}

#[test]
fn config_args_strips_clang_cl_output() {
    let p = CcArgs::parse(&s(&["clang-cl", "-c", "-Fofoo.obj", "-guard:cf", "foo.c"])).unwrap();
    let cfg = p.config_args();
    assert!(
        !cfg.iter().any(|a| a.starts_with("-Fo")),
        "-Fo must be stripped from probe-memo key: {cfg:?}"
    );
    assert!(
        cfg.iter().any(|a| a == "-guard:cf"),
        "codegen flag must stay: {cfg:?}"
    );
}

#[test]
fn clang_cl_firefox_style_invocation_is_cacheable() {
    // The flags from issue #285's swgl log — non-debug subset.
    let p = CcArgs::parse(&s(&[
        "clang-cl",
        "-c",
        "foo.c",
        "-Fofoo.obj",
        "-fms-compatibility-version=19.50",
        "-guard:cf,nochecks",
        "-Gy",
        "-Gw",
        "-Oy",
        "-Zc:inline",
        "-MD",
    ]))
    .unwrap();
    let refuse = p.refuse_reasons(&[]);
    assert!(
        refuse.is_empty(),
        "should be cacheable, refused: {:?}",
        refuse.iter().map(|r| r.description()).collect::<Vec<_>>()
    );
    // As of #312, -Z7 is also cacheable (path inputs are folded into the key).
    let dbg = CcArgs::parse(&s(&["clang-cl", "-c", "foo.c", "-Fofoo.obj", "-Z7"])).unwrap();
    assert!(
        dbg.refuse_reasons(&[]).is_empty(),
        "-Z7 must be cacheable after #312, got: {:?}",
        dbg.refuse_reasons(&[])
            .iter()
            .map(|r| r.description())
            .collect::<Vec<_>>()
    );
    assert!(
        cl_debug_path_inputs(&dbg).is_some(),
        "-Z7 must activate the cl_debug_path_inputs key fold"
    );
}

// ── recognize ────────────────────────────────────────────────

#[test]
fn unresolved_bare_compilers_follow_each_clients_search_path() {
    let root = tempfile::tempdir().unwrap();
    let bin = root.path().join("bin");
    let empty = root.path().join("empty");
    fs::create_dir(&bin).unwrap();
    fs::create_dir(&empty).unwrap();
    let program = "custom-client-compiler";
    let file = bin.join(if cfg!(windows) {
        "custom-client-compiler.exe"
    } else {
        program
    });
    kache_fs::testutil::write_executable(&file, "#!/bin/sh\nexit 0\n");
    let client = |path: &Path| {
        InvocationEnv::from_parts(
            [("PATH", path.as_os_str())],
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        )
    };
    let first = client(&bin);
    let second = client(&empty);
    assert!(!is_unresolvable_bare_program(program, &first));
    assert!(is_unresolvable_bare_program(program, &second));
    assert!(is_unresolvable_bare_program(
        "missing-client-compiler",
        &first
    ));
    for explicit in ["tools/compiler", r"tools\compiler", file.to_str().unwrap()] {
        assert!(!is_unresolvable_bare_program(explicit, &first));
        assert!(!is_unresolvable_bare_program(explicit, &second));
    }
    assert!(!is_unresolvable_bare_program(program, &first));
}

#[test]
fn recognizes_canonical_command_names() {
    for name in [
        "cc",
        "c++",
        "gcc",
        "g++",
        "clang",
        "clang++",
        "clang-cl",
        "zigcc",
        "/usr/bin/cc",
        "/usr/bin/gcc",
        "/usr/local/bin/clang++",
    ] {
        assert!(
            CcCompiler::recognizes(&s(&[name])),
            "should recognize {name}"
        );
    }
}

#[test]
fn recognizes_windows_exe_command_paths() {
    for name in [
        "clang.exe",
        "clang++.exe",
        "clang-cl.exe",
        "gcc.exe",
        "g++.exe",
        "C:/Users/dev/.mozbuild/clang/bin/clang.exe",
        r"C:\Users\dev\.mozbuild\clang\bin\clang.exe",
        "C:/Users/dev/.mozbuild/clang/bin/clang++.EXE",
    ] {
        assert!(
            CcCompiler::recognizes(&s(&[name])),
            "should recognize Windows compiler path {name}"
        );
    }
}

#[test]
fn adapter_descriptor_uses_cc_recognizer() {
    assert_eq!(ADAPTER.id(), CC_ID);
    assert!(ADAPTER.recognizes(&s(&["cc"])));
    assert!(!ADAPTER.recognizes(&s(&["rustc"])));
}

#[test]
fn recognizes_versioned_variants() {
    for name in [
        "gcc-13",
        "clang-15",
        "g++-12",
        "clang++-17",
        "gcc-13.exe",
        "clang++-17.exe",
    ] {
        assert!(
            CcCompiler::recognizes(&s(&[name])),
            "should recognize versioned {name}"
        );
    }
}

#[test]
fn recognizes_target_prefixed_cross_compilers() {
    for name in [
        "arm-linux-gnueabihf-gcc",
        "aarch64-linux-gnu-g++-13",
        "x86_64-w64-mingw32-clang",
        "riscv64-unknown-elf-clang++-18.1",
        "x86_64-w64-mingw32-clang-cl",
        "x86_64-w64-mingw32-gcc-posix",
        "x86_64-w64-mingw32-gcc-13-posix",
        "x86_64-w64-mingw32-g++-win32",
        "x86_64-w64-mingw32-c++-posix",
        "x86_64-w64-mingw32-cc-win32",
        "/opt/cross/bin/arm-none-eabi-gcc",
        r"C:\toolchains\bin\AARCH64-W64-MINGW32-GCC.EXE",
    ] {
        assert!(
            CcCompiler::recognizes(&s(&[name])),
            "should recognize target-prefixed compiler {name}"
        );
    }
}

#[test]
fn rejects_companion_tools_and_malformed_versions() {
    for name in [
        "gcc-ar",
        "gcc-nm",
        "gcc-ranlib",
        "arm-linux-gnueabihf-gcc-ar",
        "clang-format",
        "clang-tidy",
        "clangd",
        "ccache",
        "gcc-13..1",
        "clang-posix",
    ] {
        assert!(
            !CcCompiler::recognizes(&s(&[name])),
            "should NOT recognize companion tool {name}"
        );
    }
}

#[test]
fn recognizes_unknown_wrapper_via_probe() {
    if cfg!(target_os = "macos") {
        return; // Apple's /usr/bin/cc re-dispatches on argv[0] via xcode-select
    }

    let _lock = crate::config::config_path_lock();
    let temp = tempfile::TempDir::new().unwrap();
    // Find a compiler on the system PATH to copy.
    let compilers = ["cc", "gcc", "clang"];
    let source_compiler = compilers.iter().find_map(|&c| {
        let path = crate::compiler::resolve_program_on_path(c)?;
        if crate::probe::probe_compiler_family(path.to_str()?).is_some() {
            Some(path)
        } else {
            None
        }
    });
    let Some(source_path) = source_compiler else {
        return; // Skip if no GCC/Clang C compiler is installed.
    };

    // Copy or symlink it to an unrecognized name in temp directory.
    let custom_name = if cfg!(windows) {
        "my custom & compiler.cmd"
    } else {
        "my-custom-compiler"
    };
    let dest_path = temp.path().join(custom_name);

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&source_path, &dest_path).unwrap();
    }
    #[cfg(windows)]
    {
        std::fs::write(
            &dest_path,
            format!("@echo off\r\n\"{}\" %*", source_path.display()),
        )
        .unwrap();
    }

    // recognizes() should successfully probe and return true!
    let dest_str = dest_path.to_str().unwrap().to_string();
    assert!(CcCompiler::recognizes(std::slice::from_ref(&dest_str)));

    // The same wrapper must be detected when it is found by PATH. This
    // exercises the bare-name guard and the OS's safe argument handling
    // for the Windows `.cmd` name containing spaces and `&`.
    let previous_path = std::env::var_os("PATH");
    let mut path_entries = vec![temp.path().to_path_buf()];
    if let Some(previous) = previous_path.as_deref() {
        path_entries.extend(std::env::split_paths(previous));
    }
    let joined_path = std::env::join_paths(path_entries).unwrap();
    unsafe {
        std::env::set_var("PATH", joined_path);
    }
    let recognized_by_bare_name = CcCompiler::recognizes(&s(&[custom_name]));
    unsafe {
        match previous_path {
            Some(previous) => std::env::set_var("PATH", previous),
            None => std::env::remove_var("PATH"),
        }
    }
    assert!(recognized_by_bare_name);

    // Must also succeed during actual wrapper dispatch when KACHE_ACTIVE is set in wrapper mode
    let recognized_during_dispatch = {
        let prev = std::env::var_os("KACHE_ACTIVE");
        unsafe {
            std::env::set_var("KACHE_ACTIVE", "1");
        }
        struct Guard(Option<std::ffi::OsString>);
        impl Drop for Guard {
            fn drop(&mut self) {
                unsafe {
                    match self.0.as_ref() {
                        Some(val) => std::env::set_var("KACHE_ACTIVE", val),
                        None => std::env::remove_var("KACHE_ACTIVE"),
                    }
                }
            }
        }
        let _guard = Guard(prev);
        CcCompiler::recognizes(std::slice::from_ref(&dest_str))
    };
    assert!(
        recognized_during_dispatch,
        "unknown compiler wrapper must be recognized during wrapper dispatch when KACHE_ACTIVE is set"
    );
}

#[test]
fn recognizes_does_not_probe_kache_subcommands() {
    assert!(!CcCompiler::recognizes(&s(&["list"])));
    assert!(!CcCompiler::recognizes(&s(&["gc"])));
    assert!(!CcCompiler::recognizes(&s(&["monitor"])));
    assert!(!CcCompiler::recognizes(&s(&["config"])));
}

#[test]
fn recognizes_checks_path_separators_and_path_resolution() {
    // Bare name not on PATH -> returns false without probing
    assert!(!CcCompiler::recognizes(&s(&[
        "kache_nonexistent_cc_binary_12345"
    ])));

    // Path with separators that does not exist -> returns false
    let nonexistent_path = if cfg!(windows) {
        r"C:\nonexistent\path\to\mycc"
    } else {
        "/nonexistent/path/to/mycc"
    };
    assert!(!CcCompiler::recognizes(&s(&[nonexistent_path])));
}

#[test]
fn recognizes_family_probe_matches_dash_e_with_file_arg() {
    assert!(CcCompiler::recognizes_family_probe(&s(&[
        "-E",
        "/tmp/probe.c"
    ])));
    assert!(CcCompiler::recognizes_family_probe(&s(&[
        "-E",
        "/tmp/detect_compiler_family.c"
    ])));
}

#[test]
fn recognizes_family_probe_rejects_dash_e_alone() {
    assert!(!CcCompiler::recognizes_family_probe(&s(&["-E"])));
}

#[test]
fn recognizes_family_probe_rejects_non_probe_shapes() {
    for argv in [
        vec![],
        s(&["-c", "foo.c"]),
        s(&["--version"]),
        s(&["-dumpmachine"]),
        s(&["report"]),
        s(&["foo.c"]),
    ] {
        assert!(
            !CcCompiler::recognizes_family_probe(&argv),
            "should NOT recognize {argv:?} as cc-probe"
        );
    }
}

// ── family-probe compiler recovery (issue #286) ──────────────

fn env(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn probe_compiler_recovers_real_compiler_from_target_cc_var() {
    // The exact shape from issue #286: mozbuild sets the
    // target-prefixed CC var to `kache <clang-cl>`, the cc crate
    // drops clang-cl from the family probe, and kache must recover
    // it from the environment.
    let vars = env(&[(
        "CC_aarch64_pc_windows_msvc",
        "C:/Users/sasch/.cargo/bin/kache.exe C:/Users/sasch/.mozbuild/clang/bin/clang-cl.exe",
    )]);
    assert_eq!(
        resolve_probe_compiler("kache", None, vars),
        Some("C:/Users/sasch/.mozbuild/clang/bin/clang-cl.exe".to_string())
    );
}

#[test]
fn probe_compiler_recovers_from_plain_cc() {
    assert_eq!(
        resolve_probe_compiler("kache", None, env(&[("CC", "kache cc")])),
        Some("cc".to_string())
    );
}

#[test]
fn probe_compiler_recovers_from_cxx_when_no_cc() {
    assert_eq!(
        resolve_probe_compiler("kache", None, env(&[("CXX", "kache clang++")])),
        Some("clang++".to_string())
    );
}

#[test]
fn probe_compiler_prefers_cc_over_cxx() {
    // Both wrap kache; the C variable wins (the probe file is C).
    let vars = env(&[("CXX", "kache clang++"), ("CC", "kache clang")]);
    assert_eq!(
        resolve_probe_compiler("kache", None, vars),
        Some("clang".to_string())
    );
}

#[test]
fn probe_compiler_matches_self_stem_case_insensitively() {
    // Windows path with an upper-case .EXE and mixed-case stem.
    let vars = env(&[("CC", r"C:\bin\KACHE.EXE clang-cl.exe")]);
    assert_eq!(
        resolve_probe_compiler("kache", None, vars),
        Some("clang-cl.exe".to_string())
    );
}

#[test]
fn probe_compiler_none_when_cc_is_not_kache_wrapped() {
    // A plain compiler (no kache wrapper) is not ours to recover.
    assert_eq!(
        resolve_probe_compiler("kache", None, env(&[("CC", "clang -fPIC")])),
        None
    );
}

#[test]
fn probe_compiler_none_when_only_self_present() {
    // `CC=kache` with no trailing compiler (and the RUSTC_WRAPPER
    // shape) leaves nothing to forward to.
    assert_eq!(
        resolve_probe_compiler("kache", None, env(&[("CC", "kache")])),
        None
    );
    assert_eq!(
        resolve_probe_compiler("kache", None, env(&[("CC", "kache kache")])),
        None
    );
}

#[test]
fn probe_compiler_ignores_non_compiler_env_vars() {
    // Flags and ccache-style vars must never be mistaken for a
    // `<wrapper> <compiler>` pair even if they mention kache.
    let vars = env(&[
        ("CFLAGS", "kache -O2"),
        ("CXXFLAGS", "kache -O2"),
        ("CCACHE_DIR", "kache whatever"),
        ("RUSTC_WRAPPER", "kache"),
    ]);
    assert_eq!(resolve_probe_compiler("kache", None, vars), None);
}

#[test]
fn probe_compiler_prefers_target_specific_cc_var() {
    // mozbuild sets both a host and a target compiler. With TARGET
    // known, kache must pick the target-specific var the cc crate
    // actually read — not whichever the environment lists first.
    let vars = env(&[
        ("HOST_CC", "kache gcc"),
        ("CC_aarch64_pc_windows_msvc", "kache clang-cl.exe"),
    ]);
    assert_eq!(
        resolve_probe_compiler("kache", Some("aarch64-pc-windows-msvc"), vars),
        Some("clang-cl.exe".to_string())
    );
}

#[test]
fn probe_compiler_matches_dashed_target_cc_var() {
    // The cc crate also reads the un-underscored `CC_<triple>` form.
    let vars = env(&[("CC_aarch64-pc-windows-msvc", "kache clang-cl.exe")]);
    assert_eq!(
        resolve_probe_compiler("kache", Some("aarch64-pc-windows-msvc"), vars),
        Some("clang-cl.exe".to_string())
    );
}

#[test]
fn probe_compiler_target_specific_beats_bare_cc() {
    let vars = env(&[
        ("CC", "kache gcc"),
        ("CC_x86_64_unknown_linux_gnu", "kache clang"),
    ]);
    assert_eq!(
        resolve_probe_compiler("kache", Some("x86_64-unknown-linux-gnu"), vars),
        Some("clang".to_string())
    );
}

#[test]
fn probe_compiler_deterministic_when_target_unknown() {
    // Two target-suffixed vars and no TARGET to disambiguate: the pick
    // must be stable across environment iteration order, not flaky.
    let a = env(&[("CC_zzz", "kache zzz-cc"), ("CC_aaa", "kache aaa-cc")]);
    let b = env(&[("CC_aaa", "kache aaa-cc"), ("CC_zzz", "kache zzz-cc")]);
    assert_eq!(
        resolve_probe_compiler("kache", None, a),
        Some("aaa-cc".to_string())
    );
    assert_eq!(
        resolve_probe_compiler("kache", None, b),
        Some("aaa-cc".to_string())
    );
}

#[test]
fn recognizes_rejects_non_c_compilers() {
    for name in [
        "rustc",
        "ld",
        "ar",
        "make",
        "cmake",
        "ccache",
        "--crate-name",
    ] {
        assert!(
            !CcCompiler::recognizes(&s(&[name])),
            "should NOT recognize {name}"
        );
    }
    assert!(!CcCompiler::recognizes(&[]));
}

// ── parser: program / rest ──────────────────────────────────

#[test]
fn parse_splits_program_from_rest() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o"])).unwrap();
    assert_eq!(parsed.program, "cc");
    assert_eq!(parsed.rest, vec!["-c", "foo.c", "-o", "foo.o"]);
}

// ── parser: compile mode ────────────────────────────────────

#[test]
fn parse_default_mode_is_link() {
    // No `-c`, `-E`, `-S` → default cargo / cc-crate "compile + link" shape.
    let parsed = CcArgs::parse(&s(&["cc", "foo.c", "-o", "foo"])).unwrap();
    assert_eq!(parsed.mode, CompileMode::Link);
}

#[test]
fn parse_dash_c_sets_compile_mode() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o"])).unwrap();
    assert_eq!(parsed.mode, CompileMode::Compile);
}

#[test]
fn parse_slash_c_sets_compile_mode_for_cl_only() {
    // clang-cl accepts the MSVC `/c` spelling; kache must treat it as a
    // compile (not default link mode → passthrough). Box-confirmed gap.
    let cl = CcArgs::parse(&s(&["clang-cl", "/c", "a.c", "-Foa.obj"])).unwrap();
    assert_eq!(cl.mode, CompileMode::Compile, "cl `/c` must set Compile");

    // Dash `-c` still works for cl.
    let cl_dash = CcArgs::parse(&s(&["clang-cl", "-c", "a.c"])).unwrap();
    assert_eq!(cl_dash.mode, CompileMode::Compile);

    // gnu must NOT treat `/c` as a compile marker (it's a path there).
    let gnu = CcArgs::parse(&s(&["gcc", "/c", "a.c"])).unwrap();
    assert_ne!(gnu.mode, CompileMode::Compile, "gnu `/c` is not a flag");
}

#[test]
fn parse_dash_e_sets_preprocess_mode() {
    let parsed = CcArgs::parse(&s(&["cc", "-E", "foo.c"])).unwrap();
    assert_eq!(parsed.mode, CompileMode::Preprocess);
}

#[test]
fn parse_dash_s_sets_assemble_mode() {
    let parsed = CcArgs::parse(&s(&["cc", "-S", "foo.c"])).unwrap();
    assert_eq!(parsed.mode, CompileMode::Assemble);
}

// ── parser: output ──────────────────────────────────────────

#[test]
fn parse_dash_o_sets_output() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "build/foo.o"])).unwrap();
    assert_eq!(parsed.output, Some(PathBuf::from("build/foo.o")));
}

#[test]
fn parse_no_output_means_compiler_default() {
    // Without `-o`, the compiler picks (e.g., `a.out` for link mode).
    let parsed = CcArgs::parse(&s(&["cc", "foo.c"])).unwrap();
    assert_eq!(parsed.output, None);
}

// ── parser: sources ─────────────────────────────────────────

#[test]
fn parse_collects_source_files_by_extension() {
    let parsed = CcArgs::parse(&s(&["cc", "main.c", "util.c", "-o", "foo", "lib.cpp"])).unwrap();
    assert_eq!(
        parsed.sources,
        vec![
            PathBuf::from("main.c"),
            PathBuf::from("util.c"),
            PathBuf::from("lib.cpp"),
        ]
    );
}

#[test]
fn parse_recognizes_objc_and_assembly_extensions() {
    // Coverage of the long extension list — pin all the obscure
    // ones so a future ergonomic cleanup of SOURCE_EXTENSIONS
    // (e.g. removing the `.M` Objective-C uppercase variant)
    // doesn't silently break parsing.
    for src in &[
        "foo.m", "foo.mm", "foo.M", // Objective-C / C++
        "foo.i", "foo.ii", // pre-preprocessed
        "foo.s", "foo.S", "foo.sx", // assembly
    ] {
        let parsed = CcArgs::parse(&s(&["cc", "-c", src])).unwrap();
        assert_eq!(
            parsed.sources,
            vec![PathBuf::from(src)],
            "expected {src} to be recognized as a source"
        );
    }
}

#[test]
fn parse_ignores_non_source_positional_args() {
    // Positional args without a recognized source extension stay
    // in `rest` (so they're passed through verbatim) but don't
    // count as sources.
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-lpthread"])).unwrap();
    assert_eq!(parsed.sources, vec![PathBuf::from("foo.c")]);
    // Library link flags etc. live in `rest` for re-execution.
    assert!(parsed.rest.contains(&"-lpthread".to_string()));
}

// ── parser: includes ────────────────────────────────────────

#[test]
fn parse_includes_separate_arg_form() {
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        "foo.c",
        "-I",
        "include",
        "-I",
        "/usr/local/include",
    ]))
    .unwrap();
    assert_eq!(
        parsed.includes,
        vec![
            PathBuf::from("include"),
            PathBuf::from("/usr/local/include"),
        ]
    );
}

#[test]
fn parse_includes_sticky_form() {
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        "foo.c",
        "-Iinclude",
        "-I/usr/local/include",
    ]))
    .unwrap();
    assert_eq!(
        parsed.includes,
        vec![
            PathBuf::from("include"),
            PathBuf::from("/usr/local/include"),
        ]
    );
}

// ── parser: defines ─────────────────────────────────────────

#[test]
fn parse_defines_with_and_without_values() {
    let parsed = CcArgs::parse(&s(&[
        "cc", "-c", "foo.c", "-DFOO", "-DBAR=42", "-D", "BAZ=qux",
    ]))
    .unwrap();
    assert_eq!(
        parsed.defines,
        vec![
            ("FOO".to_string(), None),
            ("BAR".to_string(), Some("42".to_string())),
            ("BAZ".to_string(), Some("qux".to_string())),
        ]
    );
}

// ── parser: optimization / debug / std / pic ────────────────

#[test]
fn parse_optimization_levels() {
    for (flag, expected) in [
        ("-O0", OptLevel::O0),
        ("-O1", OptLevel::O1),
        ("-O", OptLevel::O1), // bare -O = -O1
        ("-O2", OptLevel::O2),
        ("-O3", OptLevel::O3),
        ("-Os", OptLevel::Os),
        ("-Oz", OptLevel::Oz),
        ("-Og", OptLevel::Og),
    ] {
        let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", flag])).unwrap();
        assert_eq!(parsed.optimization, Some(expected), "for {flag}");
    }
}

#[test]
fn parse_debug_levels() {
    for (flag, expected) in [
        ("-g", 2u8), // bare -g = compiler default (2)
        ("-g0", 0),
        ("-g1", 1),
        ("-g2", 2),
        ("-g3", 3),
    ] {
        let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", flag])).unwrap();
        assert_eq!(parsed.debug_level, Some(expected), "for {flag}");
    }
}

#[test]
fn parse_std_strips_prefix() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-std=c++17"])).unwrap();
    assert_eq!(parsed.std, Some("c++17".to_string()));
}

#[test]
fn parse_pic_flags() {
    for flag in ["-fPIC", "-fpic", "-fPIE", "-fpie"] {
        let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", flag])).unwrap();
        assert_eq!(parsed.pic, Some(flag));
    }
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c"])).unwrap();
    assert_eq!(parsed.pic, None);
    // The last spelling wins, as it does for the compiler.
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-fPIC", "-fpie"])).unwrap();
    assert_eq!(parsed.pic, Some("-fpie"));
}

// ── parser: depinfo ─────────────────────────────────────────

#[test]
fn parse_depinfo_mmd_excludes_system_headers() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-MMD"])).unwrap();
    let d = parsed.depinfo.expect("dep-info should be set");
    assert!(d.emit);
    assert!(!d.include_system);
    assert_eq!(d.output, None);
    assert_eq!(d.target, None);
}

#[test]
fn parse_depinfo_md_includes_system_headers() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-MD"])).unwrap();
    let d = parsed.depinfo.expect("dep-info should be set");
    assert!(d.emit);
    assert!(d.include_system);
}

#[test]
fn parse_depinfo_mf_sets_output_path() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-MMD", "-MF", "build/foo.d"])).unwrap();
    let d = parsed.depinfo.expect("dep-info should be set");
    assert_eq!(d.output, Some(PathBuf::from("build/foo.d")));
}

#[test]
fn parse_depinfo_mt_sets_target_name() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-MMD", "-MT", "build/foo.o"])).unwrap();
    let d = parsed.depinfo.expect("dep-info should be set");
    assert_eq!(d.target, Some("build/foo.o".to_string()));
}

#[test]
fn parse_depinfo_mp_and_mg_shape_flags() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-MMD", "-MP", "-MG"])).unwrap();
    let d = parsed.depinfo.expect("dep-info should be set");
    assert!(d.phony_targets);
    assert!(d.missing_generated);
}

#[test]
fn parse_no_depinfo_flags_means_no_depinfo_struct() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o"])).unwrap();
    assert!(parsed.depinfo.is_none());
}

#[test]
fn depinfo_path_modifiers_alone_do_not_emit_depinfo() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-MF", "deps/foo.d"])).unwrap();
    assert!(parsed.depinfo.is_some());
    assert_eq!(parsed.depinfo_output_path(), None);
    assert_eq!(parsed.depinfo_anchor(), None);
}

// ── parser: language override ───────────────────────────────

#[test]
fn parse_language_override() {
    let parsed = CcArgs::parse(&s(&["cc", "-x", "c++", "-c", "src"])).unwrap();
    assert_eq!(parsed.language_override, Some("c++".to_string()));
}

#[test]
fn parse_language_override_sticky_form() {
    for (flag, expected) in [
        ("-xc", "c"),
        ("-xc++", "c++"),
        ("-xobjective-c", "objective-c"),
        ("-xobjective-c++", "objective-c++"),
    ] {
        let parsed = CcArgs::parse(&s(&["cc", flag, "-c", "foo.c"])).unwrap();
        assert_eq!(
            parsed.language_override,
            Some(expected.to_string()),
            "for {flag}"
        );
    }
}

#[test]
fn parse_table_driven_value_forms() {
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        "foo.c",
        "-I",
        "include",
        "-Ivendor",
        "-D",
        "FOO=1",
        "-DBAR",
        "-std=c++20",
        "-xobjective-c++",
        "-o",
        "foo.o",
    ]))
    .unwrap();

    assert_eq!(
        parsed.includes,
        vec![PathBuf::from("include"), PathBuf::from("vendor")]
    );
    assert_eq!(
        parsed.defines,
        vec![
            ("FOO".to_string(), Some("1".to_string())),
            ("BAR".to_string(), None),
        ]
    );
    assert_eq!(parsed.std, Some("c++20".to_string()));
    assert_eq!(parsed.language_override, Some("objective-c++".to_string()));
    assert_eq!(parsed.output, Some(PathBuf::from("foo.o")));
}

// ── classifier table validation ─────────────────────────────

/// Every `Matcher::Regex` row in [`CC_FLAGS`] must compile as a
/// valid anchored regex. CI safety: production lookups assume
/// pre-validated patterns; a typo in a row should fail here, not
/// at first use on a developer's machine.
#[test]
fn cc_flags_table_regexes_compile() {
    crate::compiler::flags::assert_table_regexes_compile(CC_FLAGS);
}

// ── refuse-to-cache: per-case ───────────────────────────────

fn refuse_descriptions(args: &[&str]) -> Vec<&'static str> {
    refuse_descriptions_with_flags(args, &[])
}

fn refuse_descriptions_with_flags(args: &[&str], extra: &[String]) -> Vec<&'static str> {
    let parsed = CcArgs::parse(&s(args)).unwrap();
    parsed
        .refuse_reasons(extra)
        .iter()
        .map(|r| r.description())
        .collect()
}

#[test]
fn refuses_cuda_language_override_in_both_forms() {
    for args in [
        vec!["cc", "-x", "cuda", "-c", "foo.cpp"],
        vec!["cc", "-xcuda", "-c", "foo.cpp"],
    ] {
        let descs = refuse_descriptions(&args);
        assert!(
            descs.iter().any(|d| d.contains("language override")),
            "CUDA language override must refuse, got: {descs:?}"
        );
    }
}

#[test]
fn accepts_all_allowlisted_language_overrides() {
    for language in LANGUAGE_OVERRIDE_ALLOWLIST {
        let descs = refuse_descriptions(&["cc", "-x", language, "-c", "foo.cpp"]);
        assert!(
            descs.is_empty(),
            "allowlisted language {language} should remain cacheable, got: {descs:?}"
        );
    }
}

#[test]
fn refuses_cuda_source_with_dedicated_reason() {
    let descs = refuse_descriptions(&["cc", "-c", "foo.cu"]);
    assert!(
        descs.iter().any(|d| d.contains("CUDA source input")),
        "CUDA source must get its dedicated refusal, got: {descs:?}"
    );
    assert!(
        !descs.iter().any(|d| d.contains("no source file")),
        "CUDA source must not be misreported as missing, got: {descs:?}"
    );
}

#[test]
fn refuses_response_files() {
    let descs = refuse_descriptions(&["cc", "-c", "@flags.rsp"]);
    assert!(
        descs.iter().any(|d| d.contains("response file")),
        "expected response-file refuse, got: {descs:?}"
    );
}

#[test]
fn cl_slash_flag_refuses_but_gnu_treats_it_positional() {
    // Layer 0's most operator-visible invariant, end to end: under
    // clang-cl an unmodeled `/`-flag fails closed (refuse →
    // passthrough); under gcc the same token is an inert positional,
    // so it does not produce an unsupported-flag refusal.
    //
    // Note: `/O2` was previously the unmodeled example but Layer 2
    // now classifies it as CapturedByProbe. Use `/unknown` (genuinely
    // unmodeled) to keep testing the invariant that an unclassified
    // slash flag refuses under Cl but not under Gnu.
    let cl = refuse_descriptions(&["clang-cl", "-c", "/unknown", "a.c"]);
    assert!(
        cl.iter().any(|d| d.contains("unsupported flag")),
        "clang-cl /unknown should refuse as an unsupported flag, got: {cl:?}"
    );
    let gnu = refuse_descriptions(&["gcc", "-c", "/unknown", "a.c"]);
    assert!(
        !gnu.iter().any(|d| d.contains("unsupported flag")),
        "gcc /unknown is an inert positional, not an unsupported flag, got: {gnu:?}"
    );
    // But /O2 itself is now modeled (CapturedByProbe) and must not refuse.
    let cl_o2 = refuse_descriptions(&["clang-cl", "-c", "/O2", "a.c"]);
    assert!(
        !cl_o2.iter().any(|d| d.contains("unsupported flag")),
        "clang-cl /O2 is now CapturedByProbe (Layer 2) and must not refuse, got: {cl_o2:?}"
    );
}

#[test]
fn clang_cl_debug_is_now_cacheable_and_path_keyed() {
    // As of #312 the old "clang-cl debug" refusal is gone. The `-g`
    // form and the native MSVC `/Z7`/`-Z7`/`/Zi` spellings must all
    // cache (empty refuse_reasons) and must be recognised as a debug
    // compile that folds path inputs into the key.
    for flag in ["-g2", "/Z7", "-Z7", "/Zi", "/ZI", "/Zd"] {
        let p = CcArgs::parse(&s(&["clang-cl", "-c", "a.c", "-Foa.obj", flag])).unwrap();
        let descs = p
            .refuse_reasons(&[])
            .iter()
            .map(|r| r.description())
            .collect::<Vec<_>>();
        assert!(
            descs.is_empty(),
            "{flag} must be cacheable now, got: {descs:?}"
        );
        // cl_debug_path_inputs must return Some(…) so the key fold fires.
        assert!(
            cl_debug_path_inputs(&p).is_some(),
            "{flag}: cl_debug_path_inputs must recognise a debug compile"
        );
        assert!(
            p.embeds_codeview_debug(),
            "{flag}: clang-cl debug objects stay machine-local"
        );
    }
    // gcc debug never goes through the cl path-fold path.
    let gnu = CcArgs::parse(&s(&["gcc", "-c", "a.c", "-g2"])).unwrap();
    assert!(
        !gnu.embeds_codeview_debug(),
        "GCC debug objects may publish to a remote"
    );
    assert_eq!(
        cl_debug_path_inputs(&gnu),
        None,
        "gnu debug must not fold cl paths"
    );
}

#[test]
fn clang_cl_debug_compiles_are_no_longer_refused() {
    for f in ["/Z7", "/Zi", "/ZI", "-Z7"] {
        let p = CcArgs::parse(&s(&["clang-cl", "-c", "a.c", "-Foa.obj", f])).unwrap();
        let reasons = p.refuse_reasons(&[]);
        assert!(
            reasons.is_empty(),
            "{f}: clang-cl debug must be cacheable now, got: {reasons:?}"
        );
    }
    // -g form too.
    let g = CcArgs::parse(&s(&["clang-cl", "-c", "a.c", "-Foa.obj", "-g"])).unwrap();
    assert!(
        g.refuse_reasons(&[]).is_empty(),
        "-g clang-cl must be cacheable"
    );
}

#[test]
fn clang_cl_slash_c_compile_is_not_refused() {
    // `/c` must be cacheable end-to-end: the parser sets compile mode AND
    // the unsupported-flag classifier must accept it (ParserHandled).
    // Regression for the box-found gap where `/c` hit "unsupported flag(s): /c".
    let p = CcArgs::parse(&s(&["clang-cl", "/c", "a.c", "-Foa.obj"])).unwrap();
    assert_eq!(p.mode, CompileMode::Compile);
    assert!(
        p.refuse_reasons(&[]).is_empty(),
        "clang-cl /c must not be refused, got: {:?}",
        p.refuse_reasons(&[])
    );
    // And the debug form stays cacheable too.
    let d = CcArgs::parse(&s(&["clang-cl", "/c", "a.c", "-Foa.obj", "/Z7"])).unwrap();
    assert!(
        d.refuse_reasons(&[]).is_empty(),
        "clang-cl /c /Z7 must not be refused"
    );
}

#[test]
fn refuses_multi_arch() {
    // Single -arch is fine; multi -arch produces a fat binary.
    let single = refuse_descriptions(&["cc", "-c", "foo.c", "-arch", "arm64"]);
    assert!(!single.iter().any(|d| d.contains("multi-arch")));

    let multi = refuse_descriptions(&["cc", "-c", "foo.c", "-arch", "arm64", "-arch", "x86_64"]);
    assert!(
        multi.iter().any(|d| d.contains("multi-arch")),
        "expected multi-arch refuse, got: {multi:?}"
    );
}

#[test]
fn refuses_coverage_instrumentation() {
    for flag in &["--coverage", "-fprofile-arcs", "-ftest-coverage"] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", flag]);
        assert!(
            descs.iter().any(|d| d.contains("coverage")),
            "expected coverage refuse for {flag}, got: {descs:?}"
        );
    }
}

#[test]
fn refuses_split_dwarf() {
    let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-gsplit-dwarf"]);
    assert!(
        descs.iter().any(|d| d.contains("gsplit-dwarf")),
        "expected gsplit-dwarf refuse, got: {descs:?}"
    );
}

#[test]
fn refuses_precompiled_headers() {
    // The `-include foo.pch` form
    let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-include", "stdafx.pch"]);
    assert!(
        descs.iter().any(|d| d.contains("precompiled")),
        "expected PCH refuse, got: {descs:?}"
    );
    // The explicit `-emit-pch` form
    let descs = refuse_descriptions(&["cc", "-c", "foo.h", "-emit-pch"]);
    assert!(
        descs.iter().any(|d| d.contains("precompiled")),
        "expected PCH refuse for -emit-pch, got: {descs:?}"
    );
    // The long spellings model as PreprocessorCaptured (#580), so the
    // PCH refusal has to recognize them too — otherwise a PCH walks
    // straight past the flag classifier.
    for args in [
        vec!["cc", "-c", "foo.c", "--include=stdafx.pch"],
        vec!["cc", "-c", "foo.c", "--include", "stdafx.gch"],
        vec!["cc", "-c", "foo.c", "-includestdafx.pch"],
    ] {
        let descs = refuse_descriptions(&args);
        assert!(
            descs.iter().any(|d| d.contains("precompiled")),
            "expected PCH refuse for {args:?}, got: {descs:?}"
        );
    }
}

/// aws-lc-sys 0.43 compiles its BoringSSL symbol-prefixing TUs with
/// `--include=<generated-include>/boringssl_prefix_symbols*.h` and its
/// jitterentropy TUs with `-fwrapv --param ssp-buffer-size=4`. None of
/// those classified before #580, so ~62 TUs passed through uncached, the
/// `.a` diverged per checkout, and the `extern:` content hash re-keyed
/// the entire rustls/TLS subtree above it.
#[test]
fn caches_aws_lc_sys_prefix_symbols_and_jitterentropy_flags_issue_580() {
    let prefix_header = "/cargo/registry/src/index.crates.io-1/aws-lc-sys-0.43.0/\
             generated-include/openssl/boringssl_prefix_symbols.h";
    let joined_include = format!("--include={prefix_header}");
    // aws-lc-sys 0.48 writes the short option joined to its file.
    let short_joined_include = format!("-include{prefix_header}");
    for args in [
        vec!["cc", "-c", "bcm.c", "-o", "bcm.o", &joined_include],
        vec!["cc", "-c", "bcm.c", "-o", "bcm.o", &short_joined_include],
        vec![
            "cc",
            "-c",
            "bcm.c",
            "-o",
            "bcm.o",
            "--include",
            prefix_header,
        ],
        vec![
            "cc",
            "-c",
            "jitterentropy-base.c",
            "-o",
            "je.o",
            "-fwrapv",
            "--param",
            "ssp-buffer-size=4",
            "-O0",
        ],
        // Joined `--param=`, and the opposite `-fwrapv` polarity, so the
        // missed-polarity passthrough class can't reappear here.
        vec![
            "cc",
            "-c",
            "jitterentropy-base.c",
            "-o",
            "je.o",
            "-fno-wrapv",
            "--param=ssp-buffer-size=4",
            "-O0",
        ],
    ] {
        let descs = refuse_descriptions(&args);
        assert!(
            descs.is_empty(),
            "aws-lc-sys invocation must cache, got: {descs:?} for {args:?}"
        );
    }
}

/// aws-lc-sys 0.44 adds `-fsanitize-undefined-strip-path-components=-1`
/// to the same jitterentropy TUs as #580's `-fwrapv --param` flags once a
/// compile probe confirms clang support (#840). The option only strips
/// path components from UBSan check metadata, but that still changes
/// object bytes, so it is keyed: CapturedByProbe, with Apple clang
/// forwarding the value verbatim into the resolved `-cc1` tokens.
#[test]
fn caches_aws_lc_sys_ubsan_strip_path_components_issue_840() {
    let flag = "-fsanitize-undefined-strip-path-components=-1";
    assert_eq!(
        classify_cc_flag(flag, Dialect::Gnu),
        Some(FlagClass::CapturedByProbe),
        "{flag} must key through the resolved invocation"
    );
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        "jitterentropy-base.c",
        "-o",
        "je.o",
        "-fwrapv",
        "--param",
        "ssp-buffer-size=4",
        flag,
        "-O0",
    ]))
    .unwrap();
    assert!(
        parsed.refuse_reasons(&[]).is_empty(),
        "aws-lc-sys 0.44 jitterentropy invocation must cache: {:?}",
        parsed.refuse_reasons(&[])
    );
    // Probe-captured ⇒ the resolved invocation is required to key; an
    // unresolvable probe refuses rather than under-keys.
    assert!(cc_flags_need_resolved_invocation(&parsed));
}

/// The #840 row is exact on the one observed value. Other values — and
/// the value-less spelling clang rejects outright — stay refused until a
/// workload needs them, the same evidence-scoping as `-gdwarf-4`.
#[test]
fn ubsan_strip_path_components_other_spellings_still_refuse_issue_840() {
    for flag in [
        "-fsanitize-undefined-strip-path-components",
        "-fsanitize-undefined-strip-path-components=0",
        "-fsanitize-undefined-strip-path-components=2",
        "-fsanitize-undefined-strip-path-components=-2",
    ] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            None,
            "{flag} is not modeled and must keep refusing"
        );
    }
}

/// Firefox enables Clang's automatic-variable pattern initialization as a
/// hardening mode (#849). It affects generated code, and Clang preserves
/// the option verbatim in the resolved `-cc1` invocation, so it must be
/// accepted as probe-keyed rather than passed through.
#[test]
fn caches_trivial_auto_var_init_pattern_issue_849() {
    let flag = "-ftrivial-auto-var-init=pattern";
    assert_eq!(
        classify_cc_flag(flag, Dialect::Gnu),
        Some(FlagClass::CapturedByProbe),
        "{flag} must key through the resolved invocation"
    );
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", flag, "-O0"])).unwrap();
    assert!(
        parsed.refuse_reasons(&[]).is_empty(),
        "Firefox compile with {flag} must cache: {:?}",
        parsed.refuse_reasons(&[])
    );
    assert!(cc_flags_need_resolved_invocation(&parsed));
}

/// The #849 row intentionally covers only the reported mode. Other valid
/// Clang modes and malformed neighbouring spellings remain conservative
/// passthroughs instead of being accepted by a broad prefix.
#[test]
fn trivial_auto_var_init_other_spellings_still_refuse_issue_849() {
    for flag in [
        "-ftrivial-auto-var-init",
        "-ftrivial-auto-var-init=zero",
        "-ftrivial-auto-var-init=uninitialized",
        "-ftrivial-auto-var-init=patterns",
    ] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            None,
            "{flag} is not modeled and must keep refusing"
        );
    }
}

/// Joined `-include<file>` is a forced include like the separated form, and
/// classifies the same. `-include-pch` is another flag: it stays out of the
/// row, so a joined file name starting with `-` keeps refusing too.
#[test]
fn joined_short_include_classifies_as_a_forced_include() {
    for flag in ["-include", "-includeforced.h", "-include/abs/forced.h"] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            Some(FlagClass::PreprocessorCaptured),
            "{flag} must classify as a forced include"
        );
    }
    for flag in ["-include-pch", "-include-x.h"] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            None,
            "{flag} is not modeled and must keep refusing"
        );
    }
    assert_eq!(joined_forced_include("-includeforced.h"), Some("forced.h"));
    assert_eq!(
        joined_forced_include("--include=forced.h"),
        Some("forced.h")
    );
    for arg in ["-include", "-include-pch", "--include", "forced.h"] {
        assert_eq!(joined_forced_include(arg), None, "{arg}");
    }
}

/// `--include=` is modeled by the `=`-anchored prefix precisely so its
/// unmodeled `--include-*` neighbours keep refusing. Nothing about
/// forced includes says anything about include *paths* or prefix
/// mapping, and quietly sweeping them in would be an under-key.
#[test]
fn long_include_row_does_not_swallow_neighbouring_options_issue_580() {
    for flag in [
        "--include-directory=/tmp/inc",
        "--include-directory-after=/tmp/inc",
        "--include-with-prefix=/tmp/inc",
        "--include-barrier",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", flag]);
        assert!(
            descs.iter().any(|d| d.contains(flag)),
            "{flag} must still refuse as unmodeled, got: {descs:?}"
        );
    }
}

#[test]
fn refuses_modules() {
    for flag in &["-fmodules", "-fcxx-modules"] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.cpp", flag]);
        assert!(
            descs.iter().any(|d| d.contains("modules")),
            "expected modules refuse for {flag}, got: {descs:?}"
        );
    }
}

#[test]
fn refuses_output_to_stdout() {
    let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "-"]);
    assert!(
        descs.iter().any(|d| d.contains("stdout")),
        "expected stdout-output refuse, got: {descs:?}"
    );
}

#[test]
fn refuses_flags_unclassified_in_cc_flags_table() {
    // Flags whose object-file effect kache does not capture in the
    // cache key — i.e. no row in `CC_FLAGS` matches them. Each
    // would miscache → must passthrough. Spans every shape, not
    // just `-f…` / `-m…`: unmodeled optimization / debug variants,
    // cross-targets, profiling.
    for flag in &[
        // unmodeled -f… / -m… codegen flags. (-ffast-math / -fno-finite-math-only
        // / -mrecip= are now CapturedByProbe — modeled from the Firefox bench — so
        // they are deliberately NOT here; these remain genuinely unmodeled.)
        "-fsanitize=address",
        "-fno-pic",
        "-mtune=skylake",
        // unmodeled optimization / debug variants
        "-Ofast",
        "-gdwarf-5",
        "-ggdb",
        "-gline-tables-only",
        // profiling instrumentation
        "-pg",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "expected classifier refuse for {flag}, got: {descs:?}"
        );
    }
}

#[test]
fn cc_flags_table_classifies_known_cache_safe_flags() {
    // Flags kache fully accounts for: modeled codegen (opt / debug
    // / std / pic / arch), preprocessor-captured (defines /
    // includes / sysroot), and no-object-effect (warnings /
    // dep-info / mechanics). None should trip the classifier.
    for flag in &[
        "-O2",
        "-O0",
        "-Og",
        "-g",
        "-g2",
        "-std=c11",
        "-fPIC",
        "-fpic", // modeled codegen
        "-fPIE",
        "-fpie",
        "-DFOO=1",
        "-Iinclude",
        "-isystem",
        "-include",
        "-nostdinc",
        "-undef", // preprocessor
        "-Wall",
        "-Wextra",
        "-Werror",
        "-Wno-unused",
        "-w",
        "-pedantic", // diagnostics
        "-pipe",
        "-P",
        "-MMD",
        "-MF",
        "-fdiagnostics-color", // mechanics / dep-info / diag
        // fast-math family (CapturedByProbe) — modeled from the LLVM/Firefox
        // benches; each forwards to -cc1 so the resolved-token hash keys it.
        "-ffast-math",
        "-ftrapping-math",
        "-fno-trapping-math",
        "-funsafe-math-optimizations",
        "-freciprocal-math",
        "-fno-signed-zeros",
        "-ffinite-math-only",
        "-fno-finite-math-only",
        "-frounding-math",
        "-fsignaling-nans",
        "-fno-fast-math",
        // frame-pointer + x86 codec ISA flags (Firefox nightly bench)
        "-fomit-frame-pointer",
        "-mavx",
        "-mbmi2",
        "-mf16c",
        "-mssse3",
        "-mfma",
        "-mavx512f",
        "-mavxvnni",
        "-mno-sse3",
        // zstd-sys merge-all-constants knob (#856)
        "-fmerge-all-constants",
        "-fno-merge-all-constants",
        // Firefox / lance 0.20 nightly passthroughs
        "-funroll-loops",
        "-fno-unroll-loops",
        "-fno-stack-protector",
        "-fstack-protector",
        "-fstack-protector-strong",
        "-fno-asynchronous-unwind-tables",
        "-fasynchronous-unwind-tables",
        "--",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            !descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} is cache-safe and must NOT trip the classifier, got: {descs:?}"
        );
    }
}

/// Issue #424/#438 — Firefox's Windows clang-cl build passes
/// `-fansi-escape-codes` as a *bare* driver flag (not `-Xclang`
/// forwarded). It only forces ANSI color escapes in diagnostics, so it
/// has no object effect and must classify as `NoObjectEffect` in both
/// dialects — exactly like its sibling `-fcolor-diagnostics`. (#430's
/// codegen-knob refactor dropped this row; #438 restores it.)
#[test]
fn bare_fansi_escape_codes_is_inert_issue_424() {
    assert_eq!(
        classify_cc_flag("-fansi-escape-codes", Dialect::Gnu),
        Some(FlagClass::NoObjectEffect)
    );
    assert_eq!(
        classify_cc_flag("-fansi-escape-codes", Dialect::Cl),
        Some(FlagClass::NoObjectEffect)
    );
}

/// Issue #424/#438 — the remaining Firefox/Windows diagnostics + codegen
/// knobs surfaced in the bench log (`-fansi-escape-codes` bare alongside
/// `-ffp-contract=off`) must all classify so the TU caches instead of
/// passing through as "unsupported flag(s)".
#[test]
fn firefox_windows_remaining_flags_are_cacheable_issue_424() {
    let descs = refuse_descriptions(&[
        "clang-cl",
        "-c",
        "-TP",
        "-ffp-contract=off",
        "-fansi-escape-codes",
        "-FoBasePrincipal.obj",
        "caps/BasePrincipal.cpp",
    ]);
    assert!(
        !descs.iter().any(|d| d.contains("unsupported flag")),
        "issue #424 flags must all classify; got: {descs:?}"
    );
}

#[test]
fn codegen_knob_stems_classify_in_both_polarities() {
    // The structural guarantee: every codegen-knob stem classifies in BOTH
    // `-f<stem>` and `-fno-<stem>` forms, so a build passing either polarity
    // never silently passes through. This is what `-ftrapping-math` (#422)
    // and `-fomit-frame-pointer` (#426) violated before the stem list — each
    // had only one polarity modeled. A regression that drops a stem (or
    // reverts to one-polarity rows) fails here, not in a 2-hour nightly.
    for stem in &[
        "omit-frame-pointer",
        "trapping-math",
        "semantic-interposition",
        "math-errno",
        "merge-all-constants",
        "strict-aliasing",
        "function-sections",
        "data-sections",
        "cxx-exceptions",
        "freestanding",
        "unwind-tables",
        "asynchronous-unwind-tables",
        "unroll-loops",
        "fast-math",
        "finite-math-only",
        "builtin",
    ] {
        for flag in [format!("-f{stem}"), format!("-fno-{stem}")] {
            let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", &flag]);
            assert!(
                !descs.iter().any(|d| d.contains("unsupported flag")),
                "codegen knob {flag} must classify in both polarities, got: {descs:?}"
            );
        }
    }
    // The polarity matcher must NOT overreach to a non-knob `-f…` flag.
    for flag in ["-fomit-not-a-knob", "-fno-builtin-memcpy"] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} is not a listed knob and must still refuse, got: {descs:?}"
        );
    }
}

#[test]
fn builtin_flags_require_resolved_codegen_in_both_dialects() {
    for (program, dialect) in [("cc", Dialect::Gnu), ("clang-cl", Dialect::Cl)] {
        for flag in ["-fbuiltin", "-fno-builtin"] {
            let parsed = CcArgs::parse(&s(&[program, "-c", "foo.c", "-o", "foo.o", flag])).unwrap();
            assert_eq!(
                classify_cc_flag(flag, dialect),
                Some(FlagClass::CapturedByProbe),
                "{program}: {flag} changes codegen, not only preprocessed text"
            );
            assert!(
                cc_flags_need_resolved_invocation(&parsed),
                "{program}: {flag}"
            );
            assert!(parsed.config_args().iter().any(|arg| arg == flag));
            assert!(parsed.probe_args().iter().any(|arg| arg == flag));
            assert!(build_preprocess_args(&parsed).iter().any(|arg| arg == flag));
        }
    }
}

#[test]
fn firefox_windows_oy_no_longer_refuses() {
    // clang-cl `-Oy` is the MSVC spelling of `-fomit-frame-pointer`.
    // #285 modeled only `-Oy-` (disable). Firefox Windows still passes
    // the enable polarity on thousands of TUs.
    for flag in ["-Oy", "/Oy"] {
        let descs = refuse_descriptions(&["clang-cl", "-c", "foo.c", "-Fofoo.obj", flag]);
        assert!(
            !descs.iter().any(|d| d.contains("unsupported flag")),
            "Firefox Windows {flag} must classify, got: {descs:?}"
        );
    }
    let disable = refuse_descriptions(&["clang-cl", "-c", "foo.c", "-Fofoo.obj", "-Oy-"]);
    assert!(
        !disable.iter().any(|d| d.contains("unsupported flag")),
        "-Oy- must stay classified, got: {disable:?}"
    );
}

#[test]
fn firefox_windows_remaining_nightly_flags_classify() {
    // Last firefox-windows scrape after -Oy: -Zl, -fcxx-exceptions,
    // -ffreestanding, /fp:fast, /clang:-fno-finite-math-only, and the
    // dash -Wall group (already NoObjectEffect; pin it on clang-cl).
    for flag in [
        "-Zl",
        "/Zl",
        "-fcxx-exceptions",
        "-fno-cxx-exceptions",
        "-ffreestanding",
        "-fno-freestanding",
        "/fp:fast",
        "-fp:fast",
        "/clang:-fno-finite-math-only",
        "-Wall",
        "-Wno-parentheses",
        "-Wno-unused-function",
        "/Wall",
        "/W4",
    ] {
        let descs = refuse_descriptions(&["clang-cl", "-c", "foo.c", "-Fofoo.obj", flag]);
        assert!(
            !descs.iter().any(|d| d.contains("unsupported flag")),
            "Firefox Windows {flag} must classify, got: {descs:?}"
        );
    }
    let combo = refuse_descriptions(&[
        "clang-cl",
        "-c",
        "foo.c",
        "-Fofoo.obj",
        "-Oy",
        "-Wall",
        "-Wno-parentheses",
        "-Wno-unused-function",
    ]);
    assert!(
        combo.is_empty(),
        "the 64-TU -Oy + -Wall group must cache, got: {combo:?}"
    );
    let stdout = refuse_descriptions(&["clang-cl", "-E", "foo.c"]);
    assert!(
        !stdout.iter().any(|d| d.contains("to stdout")),
        "-E to stdout must cache, got: {stdout:?}"
    );
}

#[test]
fn firefox_omit_frame_pointer_no_longer_refuses() {
    // -fomit-frame-pointer on ~every Firefox release TU drove the nightly to
    // 80% passthrough (DEGRADED). It and the codec SIMD combo must classify.
    let descs = refuse_descriptions(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-O2",
        "-fomit-frame-pointer",
        "-mavx",
        "-mbmi2",
        "-mf16c",
    ]);
    assert!(
        !descs.iter().any(|d| d.contains("unsupported flag")),
        "the Firefox omit-fp + SIMD combo must no longer refuse, got: {descs:?}"
    );
}

#[test]
fn cc_rs_no_omit_leaf_frame_pointer_no_longer_refuses_issue_839() {
    // cc-rs emits `-mno-omit-leaf-frame-pointer` when Rust requests forced
    // frame pointers, and in debug-mode tool setup — every aws-lc-sys TU
    // of a macOS debug build passed through on it (#839). The flag is
    // CapturedByProbe: it must classify clean AND force the resolved
    // invocation (clang `-###` resolves it to `-mframe-pointer=all`,
    // against the default `-mframe-pointer=non-leaf`, so the key
    // separates the two codegen modes; an unresolvable probe refuses
    // fail-closed instead of under-keying).
    let argv = s(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-O0",
        "-fno-omit-frame-pointer",
        "-mno-omit-leaf-frame-pointer",
    ]);
    let parsed = CcArgs::parse(&argv).unwrap();
    assert!(
        parsed.refuse_reasons(&[]).is_empty(),
        "the cc-rs forced-frame-pointer invocation must cache: {:?}",
        parsed.refuse_reasons(&[])
    );
    assert!(
        cc_flags_need_resolved_invocation(&parsed),
        "-mno-omit-leaf-frame-pointer must force the resolved invocation"
    );
    // The related-but-distinct gcc spelling stays unmodeled.
    assert_eq!(
        classify_cc_flag("-momit-leaf-frame-pointer", Dialect::Gnu),
        None,
        "-momit-leaf-frame-pointer is not modeled and must keep refusing"
    );
}

/// zstd-sys 2.0.16 adds `-fmerge-all-constants` via `flag_if_supported`
/// on every translation unit (#856). The flag changes codegen, and Apple
/// clang preserves the enabled form in the resolved `-cc1` stream, so
/// both polarities are CapturedByProbe. The disabled form may
/// canonicalize to the default mode when the probe emits no extra token.
#[test]
fn zstd_sys_merge_all_constants_caches_issue_856() {
    for flag in ["-fmerge-all-constants", "-fno-merge-all-constants"] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            Some(FlagClass::CapturedByProbe),
            "{flag} must key through the resolved invocation"
        );
        let parsed =
            CcArgs::parse(&s(&["cc", "-c", "zstd.c", "-o", "zstd.o", flag, "-O0"])).unwrap();
        assert!(
            parsed.refuse_reasons(&[]).is_empty(),
            "zstd-sys compile with {flag} must cache: {:?}",
            parsed.refuse_reasons(&[])
        );
        assert!(
            cc_flags_need_resolved_invocation(&parsed),
            "{flag} must force the resolved invocation"
        );
    }
    // Adjacent gcc spelling stays unmodeled: `-fmerge-constants` is a
    // different knob and must not ride in on the stem list.
    assert_eq!(
        classify_cc_flag("-fmerge-constants", Dialect::Gnu),
        None,
        "-fmerge-constants is a different knob and must keep refusing"
    );
}

#[test]
fn llvm_bench_trapping_math_combo_no_longer_refuses() {
    // The first LLVM bench had a TU carrying `-fno-semantic-interposition
    // -ftrapping-math`; the interposition flag is modeled, but -ftrapping-math
    // kept the TU passing through. Both are now CapturedByProbe, so the combo
    // must classify clean (no unsupported-flag refusal).
    let descs = refuse_descriptions(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-O2",
        "-fno-semantic-interposition",
        "-ftrapping-math",
    ]);
    assert!(
        !descs.iter().any(|d| d.contains("unsupported flag")),
        "the LLVM -ftrapping-math combo must no longer refuse, got: {descs:?}"
    );
}

/// Gecko/Darwin baseline flags (kunobi-ninja/kache#114): codegen
/// knobs whose effect is captured by clang's `cc -###` resolved
/// invocation (which the cache key already hashes), so they're
/// cache-safe even though kache doesn't model them explicitly.
/// These were the inaugural `FlagClass::CapturedByProbe` rows in
/// `CC_FLAGS` (#137).
///
/// Each was previously refused as "unsupported flag" and forced
/// passthrough on Firefox builds — over 4,400 single-source
/// compiles per build, per the issue's evidence.
#[test]
fn classifier_accepts_gecko_darwin_baseline_flags() {
    for flag in &[
        "-mmacosx-version-min=10.15",
        "-mmacosx-version-min=11.0",
        "-pthread",
        "-fstack-protector-strong",
        "-fstrict-flex-arrays=1",
        "-fstrict-flex-arrays=3",
        "-fno-math-errno",
        "-fno-strict-aliasing",
        "-ffp-contract=off",
        "-ffp-contract=on",
        "-fno-omit-frame-pointer",
        "-funwind-tables",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            !descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} should be classified (Gecko/Darwin baseline), got: {descs:?}"
        );
    }
}

/// `-fstack-clash-protection` is a pure codegen hardening flag (no
/// preprocessor or object-path effect), captured by clang's `cc -###`
/// resolved invocation like the other `-fstack-protector*` knobs.
/// Firefox enables it by default, so before #245 every C/C++ compile
/// refused — ~4,842 passthroughs in one build per the issue's evidence.
#[test]
fn classifier_accepts_stack_clash_protection() {
    let descs = refuse_descriptions(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-fstack-clash-protection",
    ]);
    assert!(
        !descs.iter().any(|d| d.contains("unsupported flag")),
        "-fstack-clash-protection should be classified (issue #245), got: {descs:?}"
    );
}
// ── #95: user-configurable cc flag allow-list ──────────────────

fn flags(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

#[test]
fn cc_compiler_constructor_keeps_extra_allowlist_flags() {
    let expected = flags(&["-fsome-exotic-flag"]);
    let compiler = CcCompiler::with_extra_allowlist_flags(expected.clone());

    assert_eq!(compiler.extra_allowlist_flags, expected);
}

/// A flag the built-in table doesn't model normally refuses, but
/// listing it in `[cc] extra_allowlist_flags` makes it cacheable.
#[test]
fn user_allowed_flag_stops_refusing() {
    let args = &["cc", "-c", "foo.c", "-o", "foo.o", "-fsome-exotic-flag"];

    // Control: unconfigured → still refused.
    let refused = refuse_descriptions(args);
    assert!(
        refused.iter().any(|d| d.contains("unsupported flag")),
        "unconfigured exotic flag should refuse, got: {refused:?}"
    );

    // Configured → accepted (no unsupported-flag refusal).
    let allowed = refuse_descriptions_with_flags(args, &flags(&["-fsome-exotic-flag"]));
    assert!(
        !allowed.iter().any(|d| d.contains("unsupported flag")),
        "allow-listed flag should not refuse, got: {allowed:?}"
    );
}

/// The allow-list can only add to the hashable set — it must NOT
/// override a structural refusal like coverage instrumentation.
#[test]
fn user_allowed_flag_cannot_override_structural_refusal() {
    let args = &["cc", "-c", "foo.c", "-o", "foo.o", "--coverage"];
    let descs = refuse_descriptions_with_flags(args, &flags(&["--coverage"]));
    assert!(
        descs.iter().any(|d| d.contains("coverage")),
        "coverage must still refuse even when allow-listed, got: {descs:?}"
    );
}

/// Only flags actually present on the command line and unmodeled by
/// the built-in table are folded into the key (sorted + deduped).
#[test]
fn cc_extra_flags_for_key_selects_present_unmodeled_sorted() {
    let extra = flags(&["-fbravo", "-falpha", "-fPIC"]);

    // `-fbravo`/`-falpha` present + unmodeled → folded, sorted.
    // `-fPIC` is modeled by the built-in table → NOT folded here.
    // `-falpha` repeated → deduped. `-fcharlie` not configured → out.
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-fbravo",
        "-falpha",
        "-falpha",
        "-fPIC",
        "-fcharlie",
    ]))
    .unwrap();
    assert_eq!(
        cc_extra_flags_for_key(&parsed, &extra),
        vec!["-falpha", "-fbravo"]
    );

    // A configured-but-absent flag contributes nothing.
    let absent = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o"])).unwrap();
    assert!(cc_extra_flags_for_key(&absent, &extra).is_empty());

    // No config → nothing folded (key byte-identical to today).
    assert!(cc_extra_flags_for_key(&parsed, &[]).is_empty());
}

/// A representative Firefox-style C compile: pile the full
/// Gecko/Darwin baseline onto one `cc -c` invocation and assert
/// the classifier accepts it. This is the headline contract from
/// #114: this exact shape should *cache*, not passthrough.
#[test]
fn classifier_accepts_realistic_firefox_compile() {
    let descs = refuse_descriptions(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-O2",
        "-g",
        "-std=gnu11",
        "-mmacosx-version-min=10.15",
        "-pthread",
        "-fno-strict-aliasing",
        "-fno-math-errno",
        "-funwind-tables",
        "-fstack-protector-strong",
        "-fno-omit-frame-pointer",
        "-ffp-contract=off",
        "-fstrict-flex-arrays=1",
        // Mixed with already-allowed flags to confirm no cross-
        // contamination from the additions.
        "-Wall",
        "-Wno-unused-parameter",
        "-DMOZILLA_INTERNAL_API=1",
        "-I/some/include",
    ]);
    assert!(
        descs.is_empty(),
        "realistic Firefox compile should be fully cacheable, got: {descs:?}"
    );
}

/// Pin the boundary: variants OUTSIDE the listed set must still
/// passthrough — we are not opening `-fno-*` / `-fstack-protector*`
/// as wildcards.
#[test]
fn classifier_does_not_overreach_gecko_darwin_family() {
    // Lookalike that isn't the macOS deployment-target flag
    let descs = refuse_descriptions(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-mmacosx-min-version=10.15",
    ]);
    assert!(
        descs.iter().any(|d| d.contains("unsupported flag")),
        "-mmacosx-min-version=10.15 is NOT on the #114 list and must still refuse, got: {descs:?}"
    );
    // The stack-protector family is now classified (Firefox nightly
    // passed `-fno-stack-protector` through while only `-strong` was listed).
    for flag in &[
        "-fstack-protector",
        "-fstack-protector-all",
        "-fno-stack-protector",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            !descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} is the stack-protector family and must classify, got: {descs:?}"
        );
    }
}

/// Firefox debug-info & clang argument-wrapper flags
/// (kunobi-ninja/kache#117). Each row was previously refused as
/// "unsupported flag" — 4,275 single-source compiles per Firefox
/// build, per the issue's evidence.
#[test]
fn classifier_accepts_firefox_debug_info_and_wrapper_flags() {
    for flag in &[
        "-gdwarf-4",
        "-gsimple-template-names",
        "-mllvm=-dwarf-linkage-names=Abstract",
        "--start-no-unused-arguments",
        "--end-no-unused-arguments",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            !descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} should be classified (#117 baseline), got: {descs:?}"
        );
    }
}

/// cc-rs passes `-gdwarf-2` on every Apple target with debug info
/// enabled (kunobi-ninja/kache#838). Like `-gdwarf-4` it is
/// `CapturedByProbe`: the resolved `-###` cc1 line carries
/// `-dwarf-version=2`, so the probe keys it — and the probe is
/// REQUIRED (a driver whose `-###` doesn't resolve must fail closed).
#[test]
fn classifier_accepts_gdwarf2_issue_838() {
    let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", "-gdwarf-2"]);
    assert!(
        descs.is_empty(),
        "-gdwarf-2 should be classified (#838), got: {descs:?}"
    );
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", "-gdwarf-2"])).unwrap();
    assert!(
        cc_flags_need_resolved_invocation(&parsed),
        "-gdwarf-2 is probe-keyed and must force the resolved invocation"
    );
}

/// Firefox turns this LLVM optimization off for clang and clang-cl from 23.1
/// (kunobi-ninja/kache#2375). The probe keys it, so a compiler whose
/// invocation cannot be resolved must not cache it.
#[test]
fn classifier_accepts_firefox_slp_copyable_elements() {
    let flag = "-mllvm=-slp-copyable-elements=false";
    for argv in [
        &["clang", "-c", "foo.c", "-o", "foo.o", flag][..],
        &["clang-cl", "/c", "foo.c", "/Fofoo.obj", flag][..],
    ] {
        let descs = refuse_descriptions(argv);
        assert!(descs.is_empty(), "{argv:?} must cache, got: {descs:?}");
        let parsed = CcArgs::parse(&s(argv)).unwrap();
        assert!(cc_flags_need_resolved_invocation(&parsed), "{argv:?}");
    }
    for other in [
        "-mllvm=-slp-copyable-elements",
        "-mllvm=-slp-copyable-elements=true",
    ] {
        let descs = refuse_descriptions(&["clang", "-c", "foo.c", "-o", "foo.o", other]);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "{other} is not listed and must still refuse, got: {descs:?}"
        );
    }
}

/// ring's Darwin build.rs adds `-gfull` so Apple dead stripping can
/// see used symbols (kunobi-ninja/kache#857). The flag changes DWARF
/// sections, so it must be `CapturedByProbe`: the resolved `-###`
/// tokens (`-debug-info-kind=standalone`, `-dwarf-version=N`) key
/// it, and a driver whose probe cannot establish the effect must
/// fail closed rather than under-key.
#[test]
fn classifier_accepts_gfull_issue_857() {
    assert_eq!(
        classify_cc_flag("-gfull", Dialect::Gnu),
        Some(FlagClass::CapturedByProbe),
        "-gfull must key through the resolved invocation"
    );
    let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", "-gfull"]);
    assert!(
        descs.is_empty(),
        "-gfull should be classified (#857), got: {descs:?}"
    );
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", "-gfull"])).unwrap();
    assert!(
        parsed.refuse_reasons(&[]).is_empty(),
        "ring Darwin compile with -gfull must cache: {:?}",
        parsed.refuse_reasons(&[])
    );
    assert!(
        cc_flags_need_resolved_invocation(&parsed),
        "-gfull is probe-keyed and must force the resolved invocation"
    );
}

/// The #857 row is exact on the observed Apple spelling. The other
/// Darwin dead-strip debug mode (`-gused`) and neighbouring `-g*`
/// lookalikes stay refused until a workload needs them.
#[test]
fn gfull_neighbours_still_refuse_issue_857() {
    for flag in ["-gused", "-gfuller", "-gfull-dwarf"] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            None,
            "{flag} is not modeled and must keep refusing"
        );
    }
}

/// The argument-wrapper pair must work *together* on one
/// invocation — that's the canonical clang usage shape
/// (`--start-no-unused-arguments … <flags> … --end-no-unused-arguments`).
/// Each flag classifies independently, but the test pins the
/// realistic usage and guards against a future refactor that
/// accidentally treats them as a region requiring special pairing.
#[test]
fn classifier_accepts_unused_arguments_wrapper_pair() {
    let descs = refuse_descriptions(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-O2",
        "--start-no-unused-arguments",
        "-Wno-unused-command-line-argument",
        "--end-no-unused-arguments",
    ]);
    assert!(
        descs.is_empty(),
        "wrapped pair should be fully cacheable, got: {descs:?}"
    );
}

/// Pin the boundary on #117's additions: adjacent variants must
/// still passthrough so unsupported codegen flags don't slip in
/// under the new rows.
#[test]
fn classifier_does_not_overreach_117_additions() {
    for flag in &[
        // DWARF version variants beyond the exactly-listed 2 (#838)
        // and 4 (#117)
        "-gdwarf-3",
        "-gdwarf-5",
        "-gdwarf",
        // Other -g* options (already documented as out-of-set)
        "-gline-tables-only",
        // -mllvm wildcards must stay refused. The exact-string row
        // for `-mllvm=-dwarf-linkage-names=Abstract` does NOT open
        // `-mllvm=*` as a prefix; that's deliberate (per the issue's
        // out-of-scope note).
        "-mllvm=-some-other-flag",
        "-mllvm=-inline-threshold=1000",
        // Lookalike wrapper flags
        "--start-no-unused",
        "--no-unused-arguments",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} is NOT on the #117 list and must still refuse, got: {descs:?}"
        );
    }
}

/// C++ ABI / RTTI / exception flags (kunobi-ninja/kache#116).
/// Each row affects the resulting object materially, and clang's
/// `cc -###` resolved tokens differentiate them — RTTI on vs off,
/// exceptions on vs off, and `-stdlib=libc++` vs `libstdc++` all
/// produce distinct keys via the probe.
#[test]
fn classifier_accepts_cpp_abi_rtti_exception_flags() {
    for flag in &[
        "-stdlib=libc++",
        "-stdlib=libstdc++",
        "-fno-exceptions",
        "-fexceptions",
        "-fno-rtti",
        "-frtti",
        "-fno-sized-deallocation",
        "-fno-aligned-new",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.cpp", "-o", "foo.o", flag]);
        assert!(
            !descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} should be classified (#116 baseline), got: {descs:?}"
        );
    }
}

#[test]
fn classifier_accepts_aligned_new_modes() {
    let compile = ["cc", "-c", "foo.cpp", "-o", "foo.o"];
    assert!(refuse_descriptions(&compile).is_empty());
    for flag in ["-faligned-new", "-fno-aligned-new"] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.cpp", "-o", "foo.o", flag]);
        assert!(descs.is_empty(), "{flag} must not refuse: {descs:?}");
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            Some(FlagClass::CapturedByProbe),
            "{flag} must be included in the resolved-invocation key"
        );
    }
}

/// Build-system path-remapping flags must NOT refuse: a build enabling its
/// own `-f*-prefix-map` (e.g. Firefox `--enable-path-remapping`) otherwise
/// silently disabled all cc caching. They are `CapturedByProbe`, so the
/// resolved-token hash keys them (and per-checkout `from` paths normalize
/// through the cc prefix maps).
#[test]
fn classifier_accepts_path_prefix_map_flags() {
    for flag in &[
        "-ffile-prefix-map=/build/clone-a/=/topsrcdir/",
        "-fdebug-prefix-map=/build/clone-a/obj=/topobjdir/",
        "-fmacro-prefix-map=/build/clone-a/=/topsrcdir/",
        "-fdebug-prefix-map=/Applications/Xcode.app/.../SDK=/sysroot/",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.cpp", "-o", "foo.o", flag]);
        assert!(
            !descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} should be classified (path-remap), got: {descs:?}"
        );
    }
}

/// Issue #644: aws-lc-sys forwards its debug-prefix map to GNU as rather
/// than cc1. The exact assembler sub-option is raw-keyed so it caches
/// without pretending the cc1-only probe captured it.
#[test]
fn flag_classification_summary_records_raw_keyed_issue_644() {
    let mut summary = FlagClassificationSummary::default();
    summary.record(Some(FlagClass::RawKeyed));
    assert_eq!(summary.raw_keyed, 1);
}

/// Review finding #2: `-Werror` / `-Wno-error` / `-pedantic-errors`
/// escalate warnings into hard errors — they change whether the compile
/// SUCCEEDS even though a successful compile's object bytes are
/// unchanged. Since hits replay success, they must be folded into the
/// key (RawKeyed), not silently dropped like the diagnostics-only
/// warning flags.
#[test]
fn outcome_gates_are_raw_keyed() {
    for flag in &[
        "-Werror",
        "-Werror=unused-variable",
        "-Wno-error",
        "-Wno-error=unused-variable",
        "-pedantic-errors",
        // Dashed legacy alias for `-Werror=implicit-function-declaration`,
        // still accepted by GCC and clang: same outcome effect, so it must
        // not slip through to the diagnostics-only `-W*` row below it.
        "-Werror-implicit-function-declaration",
        "-Wno-error-implicit-function-declaration",
    ] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            Some(FlagClass::RawKeyed),
            "{flag} is an outcome gate and must be keyed directly"
        );
        let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", flag])).unwrap();
        assert!(
            parsed.refuse_reasons(&[]).is_empty(),
            "{flag} should be cacheable: {:?}",
            parsed.refuse_reasons(&[])
        );
    }
    // Distinct gate combinations must produce distinct raw-key folds:
    // an entry stored under `-Wno-error=foo` must not serve green to a
    // `-Werror` build that `foo` should have failed.
    let parse = |args: &[&str]| cc_raw_flags_for_key(&CcArgs::parse(&s(args)).unwrap(), &[]);
    let plain = parse(&["cc", "-c", "foo.c", "-o", "foo.o"]);
    let err = parse(&["cc", "-c", "foo.c", "-o", "foo.o", "-Werror"]);
    let no_err = parse(&["cc", "-c", "foo.c", "-o", "foo.o", "-Wno-error=foo"]);
    let both = parse(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-Werror",
        "-Wno-error=foo",
    ]);
    assert_ne!(plain, err, "-Werror must change the keyed flags");
    assert_ne!(err, both, "-Wno-error must distinguish from bare -Werror");
    assert_ne!(no_err, both);
}

/// Issue #823: `-mabi=` selects the target ABI, so it must be keyed.
/// It refused before, which is why a cross-compiled C TU never cached;
/// it now folds verbatim, and each ABI keys distinctly.
#[test]
fn mabi_is_raw_keyed_and_cacheable_issue_823() {
    for flag in &[
        "-mabi=lp64d", // riscv64 hard-float — the issue #823 invocation
        "-mabi=lp64",  // riscv64 soft-float: a different object
        "-mabi=ilp32",
        "-mabi=sysv", // x86-64
        "-mabi=ms",
        "-mabi=aapcs-linux", // arm
        // The rest of the class the `cc` crate injects for cross targets:
        "-mfloat-abi=hard",
        "-mfloat-abi=softfp",
        "-mfloat-abi=soft",
        "-mfpu=vfpv3-d16", // cc-rs armv7-eabihf default
        "-mfpu=neon",
        "-mfpu=vfp",
        "-mfpu=crypto-neon-fp-armv8",
        "-mthumb",
        "-marm",
        "-mcmodel=medany", // riscv firmware/kernel staple
        "-mcmodel=large",
    ] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            Some(FlagClass::RawKeyed),
            "{flag} selects the ABI and must be folded into the key verbatim"
        );
        let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", flag])).unwrap();
        assert!(
            parsed.refuse_reasons(&[]).is_empty(),
            "{flag} should be cacheable: {:?}",
            parsed.refuse_reasons(&[])
        );
    }
    // Distinct ABIs must fold to distinct raw keys: serving an lp64d
    // object to an lp64 build is a broken binary, not a missed hit.
    let raw = |abi: &str| {
        cc_raw_flags_for_key(
            &CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", abi])).unwrap(),
            &[],
        )
    };
    let plain = cc_raw_flags_for_key(
        &CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o"])).unwrap(),
        &[],
    );
    assert_ne!(raw("-mabi=lp64d"), raw("-mabi=lp64"));
    assert_ne!(raw("-mabi=sysv"), raw("-mabi=ms"));
    assert_ne!(plain, raw("-mabi=lp64d"), "an ABI gate must move the key");
    assert_ne!(raw("-mfloat-abi=hard"), raw("-mfloat-abi=soft"));
    assert_ne!(raw("-mfpu=neon"), raw("-mfpu=vfpv3-d16"));
    assert_ne!(raw("-mthumb"), raw("-marm"));
    assert_ne!(raw("-mcmodel=medany"), raw("-mcmodel=medlow"));
    // Conflicting occurrences are last-one-wins for the compiler, so the
    // fold must preserve argv ORDER (and duplicates): `-mthumb -marm`
    // ends in ARM state, the reverse in Thumb state.
    let raw2 = |a: &str, b: &str| {
        cc_raw_flags_for_key(
            &CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", a, b])).unwrap(),
            &[],
        )
    };
    assert_ne!(
        raw2("-mthumb", "-marm"),
        raw2("-marm", "-mthumb"),
        "conflicting ISA-state flags are last-one-wins; order must key"
    );
    assert_ne!(raw("-mthumb"), raw("-mno-thumb"));
}

/// Issue #826: remaining closed-set `-m` flags, keyed verbatim. Host-relative
/// values (`native`, `auto`) stay refused, matching `-mfpu=auto`.
#[test]
fn closed_set_m_flags_are_raw_keyed_issue_826() {
    for flag in &[
        "-mfpmath=sse",
        "-mfpmath=387",
        "-mfpmath=both",
        "-mtls-dialect=gnu",
        "-mtls-dialect=gnu2",
        "-mtls-dialect=trad",
        "-mbranch-protection=none",
        "-mbranch-protection=standard",
        "-mbranch-protection=pac-ret",
        "-mbranch-protection=pac-ret+bti",
        "-mbranch-protection=bti",
        "-mgeneral-regs-only",
        "-mstack-protector-guard=tls",
        "-mstack-protector-guard=global",
        "-mstack-protector-guard=sysreg",
        "-mstack-protector-guard-offset=0",
        "-mstack-protector-guard-reg=sp_el0",
    ] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            Some(FlagClass::RawKeyed),
            "{flag} is a closed-set -m flag and must fold verbatim"
        );
        let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", flag])).unwrap();
        assert!(
            parsed.refuse_reasons(&[]).is_empty(),
            "{flag} should be cacheable: {:?}",
            parsed.refuse_reasons(&[])
        );
    }
    let raw = |flag: &str| {
        cc_raw_flags_for_key(
            &CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", flag])).unwrap(),
            &[],
        )
    };
    assert_ne!(raw("-mfpmath=sse"), raw("-mfpmath=387"));
    assert_ne!(raw("-mtls-dialect=gnu"), raw("-mtls-dialect=gnu2"));
    assert_ne!(
        raw("-mbranch-protection=none"),
        raw("-mbranch-protection=standard")
    );
    assert_ne!(
        raw("-mstack-protector-guard=tls"),
        raw("-mstack-protector-guard=global")
    );
    for flag in &[
        "-mfpmath=native",
        "-mfpmath=auto",
        "-mtls-dialect=native",
        "-mbranch-protection=native",
        "-mbranch-protection=auto",
        "-mstack-protector-guard=native",
        "-mtune=native",
        "-mfpu=auto",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} is host-relative and must still refuse, got: {descs:?}"
        );
    }
}

/// The `cc` crate adds `-static` to every C compile of a musl
/// `+crt-static` build. Its object effect is target-dependent (clang turns
/// it into `-static-define`, Darwin drivers change the relocation model), so
/// the spelling is keyed rather than dropped.
#[test]
fn static_on_a_compile_is_raw_keyed_and_cacheable() {
    assert_eq!(
        classify_cc_flag("-static", Dialect::Gnu),
        Some(FlagClass::RawKeyed)
    );
    // clang-cl ignores `-static` with an unknown-argument warning.
    assert_eq!(classify_cc_flag("-static", Dialect::Cl), None);

    let musl_static = [
        "x86_64-linux-musl-gcc",
        "-O3",
        "-ffunction-sections",
        "-fdata-sections",
        "-fPIC",
        "-m64",
        "-static",
        "-I",
        "include",
        "-Wall",
        "-Wextra",
        "-o",
        "bcm.o",
        "-c",
        "bcm.c",
    ];
    let descs = refuse_descriptions(&musl_static);
    assert!(descs.is_empty(), "a -static compile must cache: {descs:?}");

    let raw = |args: &[&str]| cc_raw_flags_for_key(&CcArgs::parse(&s(args)).unwrap(), &[]);
    let without: Vec<&str> = musl_static
        .iter()
        .copied()
        .filter(|arg| *arg != "-static")
        .collect();
    assert_eq!(raw(&musl_static), vec![b"-static".to_vec()]);
    assert_ne!(raw(&musl_static), raw(&without));

    for flag in ["-static-pie", "-static-libgcc", "-shared"] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} is not modeled and must still refuse, got: {descs:?}"
        );
    }
}

/// `-ftls-model=` picks the TLS access sequence the object uses. The four
/// models GCC and clang accept are a closed set, keyed verbatim.
#[test]
fn tls_model_is_raw_keyed_and_cacheable() {
    let models = [
        "global-dynamic",
        "local-dynamic",
        "initial-exec",
        "local-exec",
    ];
    let raw = |flag: &str| {
        cc_raw_flags_for_key(
            &CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", flag])).unwrap(),
            &[],
        )
    };
    for model in models {
        let flag = format!("-ftls-model={model}");
        assert_eq!(
            classify_cc_flag(&flag, Dialect::Gnu),
            Some(FlagClass::RawKeyed),
            "{flag} must fold verbatim"
        );
        // clang-cl ignores `-ftls-model=` with an unknown-argument warning.
        assert_eq!(classify_cc_flag(&flag, Dialect::Cl), None);
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", &flag]);
        assert!(descs.is_empty(), "{flag} should be cacheable: {descs:?}");
        assert_eq!(raw(&flag), vec![flag.as_bytes().to_vec()]);
    }
    assert_ne!(
        raw("-ftls-model=initial-exec"),
        raw("-ftls-model=local-exec")
    );
    for flag in ["-ftls-model=", "-ftls-model=native", "-ftls-model=initial"] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} is not a TLS model and must still refuse, got: {descs:?}"
        );
    }
}

/// The joined `-xassembler-with-cpp` reaches the driver exactly like the
/// separated `-x assembler-with-cpp`, which already caches.
#[test]
fn joined_assembler_with_cpp_override_matches_the_separated_form() {
    let joined = CcArgs::parse(&s(&[
        "cc",
        "-xassembler-with-cpp",
        "-c",
        "aesni-x86_64.S",
        "-o",
        "aesni-x86_64.o",
    ]))
    .unwrap();
    let separated = CcArgs::parse(&s(&[
        "cc",
        "-x",
        "assembler-with-cpp",
        "-c",
        "aesni-x86_64.S",
        "-o",
        "aesni-x86_64.o",
    ]))
    .unwrap();
    assert_eq!(
        classify_cc_flag("-xassembler-with-cpp", Dialect::Gnu),
        classify_cc_flag("-x", Dialect::Gnu)
    );
    assert_eq!(joined.language_override, separated.language_override);
    assert!(
        joined.refuse_reasons(&[]).is_empty(),
        "{:?}",
        joined.refuse_reasons(&[])
    );
    assert!(cc_flags_need_resolved_invocation(&joined));
}

#[test]
fn opt_in_named_library_links_are_refused_until_selections_are_tracked() {
    let compiler = CcCompiler::new().with_cache_cc_links(true);
    for flags in [
        s(&["-lvalue"]),
        s(&["-l", "value"]),
        s(&["-Wl,-lvalue"]),
        s(&["-Wl,-l,value"]),
        s(&["-Wl,--library=value"]),
        s(&["-Wl,--library,value"]),
        s(&["-Xlinker", "-lvalue"]),
        s(&["-Xlinker", "-l", "-Xlinker", "value"]),
        s(&["-Xlinker", "--library=value"]),
        s(&["-Xlinker", "--library", "-Xlinker", "value"]),
    ] {
        let mut args = s(&["cc", "main.o", "-o", "app"]);
        args.extend(flags);
        let parsed = compiler.parse(&args).unwrap();
        assert!(
            matches!(
                compiler.refuse_reasons(&parsed).as_slice(),
                [RefuseReason::Unsupported(
                    "cc link libraries selected by name have untracked dependencies"
                )]
            ),
            "{args:?}: named-library selection must reach the exact untracked-input refusal"
        );
    }
    for flags in [
        s(&["libvalue.a"]),
        s(&["objects,-lvalue.o"]),
        s(&["-Llibrary-path"]),
        s(&["-Wl,--library-path=."]),
        s(&["-Wl,--library-path,."]),
        s(&["-Xlinker", "--library-path=."]),
        s(&["-Xlinker", "--library-path", "-Xlinker", "."]),
        s(&["-Wl,-rpath,libdir"]),
    ] {
        let mut args = s(&["cc", "main.o", "-o", "app"]);
        args.extend(flags);
        assert!(
            compiler
                .refuse_reasons(&compiler.parse(&args).unwrap())
                .is_empty(),
            "{args:?}: explicit inputs and non-library flags retain opt-in caching"
        );
    }
    let default = CcCompiler::new();
    let named = default
        .parse(&s(&["cc", "main.o", "-lvalue", "-o", "app"]))
        .unwrap();
    assert!(
        matches!(
            default.refuse_reasons(&named).as_slice(),
            [RefuseReason::Unsupported(
                "cc link mode (whole-program caching) — not yet"
            )]
        ),
        "default links retain the ordinary link-mode refusal"
    );
}

#[test]
fn opt_in_link_response_files_are_refused_without_compiler_parsing() {
    let compiler = CcCompiler::new().with_cache_cc_links(true);
    for flags in [
        s(&["@link.rsp"]),
        s(&["-Wl,@link.rsp"]),
        s(&["-Wl,--start-group,@link.rsp,--end-group"]),
        s(&["-Xlinker", "@link.rsp"]),
    ] {
        let mut args = s(&["cc", "main.o", "-o", "app"]);
        args.extend(flags);
        let parsed = compiler.parse(&args).unwrap();
        assert!(
            matches!(
                compiler.refuse_reasons(&parsed).as_slice(),
                [RefuseReason::Unsupported(
                    "cc link response files have untracked library selections"
                )]
            ),
            "{args:?}: response files can hide quoted library options from the whitespace key parser"
        );
    }
}

#[test]
fn opt_in_link_keys_preserve_soname_bytes() {
    let _lock = crate::test_support::process_state_test_lock();
    let env = InvocationEnv::capture();
    let dir = tempfile::tempdir().unwrap();
    let object = dir.path().join("input.o");
    fs::write(&object, b"same object bytes").unwrap();
    let compiler_program = crate::compiler::resolve_program_on_path("rustc")
        .expect("rustc must be available to run the tests")
        .to_string_lossy()
        .into_owned();
    let compiler = CcCompiler::for_invocation(Vec::new(), &env).with_cache_cc_links(true);
    let file_hasher = crate::cache_key::FileHasher::new_for(&env);
    let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
    let ctx = KeyCtx {
        invocation_env: &env,
        file_hasher: &file_hasher,
        path_normalizer: &path_normalizer,
        cache_dir: dir.path(),
        key_salt: None,
        key_env_vars: &[],
        extra_inputs_digest: None,
        build_script_inputs_digest: None,
    };
    // The linker embeds the raw SONAME bytes, so canonically equivalent
    // names must not share a key. Unicode 18 gives U+1ADE a combining class,
    // which makes the second pair equivalent too.
    let key = |soname: &str| {
        let argv = vec![
            compiler_program.clone(),
            "-shared".to_string(),
            object.to_string_lossy().into_owned(),
            format!("-Wl,-soname,{soname}"),
            "-o".to_string(),
            dir.path().join("output.so").to_string_lossy().into_owned(),
        ];
        let parsed = compiler.parse(&argv).unwrap();
        assert!(compiler.refuse_reasons(&parsed).is_empty());
        compiler.cache_key(&parsed, &ctx).unwrap()
    };
    assert_ne!(key("lib\u{00e9}.so"), key("libe\u{0301}.so"));
    assert_ne!(key("q\u{1ade}\u{0323}"), key("q\u{0323}\u{1ade}"));
}

#[test]
fn cache_key_for_link_changes_when_an_object_changes() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.o");
    let b = dir.path().join("b.o");
    let out = dir.path().join("prog");
    fs::write(&a, b"obj-a-v1").unwrap();
    fs::write(&b, b"obj-b").unwrap();
    let compiler_program = crate::compiler::resolve_program_on_path("rustc")
        .expect("rustc must be available to run the tests")
        .to_string_lossy()
        .into_owned();
    let compiler = CcCompiler::new().with_cache_cc_links(true);
    let argv = s(&[
        &compiler_program,
        a.to_str().unwrap(),
        b.to_str().unwrap(),
        "-o",
        out.to_str().unwrap(),
    ]);
    let parsed = compiler.parse(&argv).unwrap();
    assert!(
        compiler.refuse_reasons(&parsed).is_empty(),
        "opt-in link should be cacheable: {:?}",
        compiler.refuse_reasons(&parsed)
    );
    let cache = tempfile::tempdir().unwrap();
    let file_hasher = crate::cache_key::FileHasher::new();
    let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
    let ctx = KeyCtx {
        invocation_env: &crate::invocation::InvocationEnv::capture(),
        file_hasher: &file_hasher,
        path_normalizer: &path_normalizer,
        cache_dir: cache.path(),
        key_salt: None,
        key_env_vars: &[],
        extra_inputs_digest: None,
        build_script_inputs_digest: None,
    };
    let first = compiler.cache_key(&parsed, &ctx).unwrap();
    fs::write(&a, b"obj-a-v2").unwrap();
    let second = compiler.cache_key(&parsed, &ctx).unwrap();
    assert_ne!(
        first, second,
        "changing an input object must miss the link cache"
    );
    fs::write(&a, b"obj-a-v1").unwrap();
    let restored = compiler.cache_key(&parsed, &ctx).unwrap();
    assert_eq!(first, restored, "restoring object bytes must hit again");

    let libdir = dir.path().join("libfoo.a");
    fs::write(&libdir, b"not-an-input-archive").unwrap();
    let object = a.to_string_lossy().into_owned();
    for (flag, next) in [
        ("-L", libdir.clone()),
        ("-o", dir.path().join("out.a")),
        ("-I", dir.path().join("hdr.o")),
        ("-include", dir.path().join("forced.o")),
    ] {
        fs::write(&next, b"skip-me").unwrap();
        let inputs = cc_link_file_inputs(&s(&[object.as_str(), flag, next.to_str().unwrap()]));
        assert_eq!(
            inputs,
            vec![a.clone()],
            "{flag} must skip the next path even when it looks like a link input, got {inputs:?}"
        );
    }
}

#[test]
fn cc_link_probe_is_windows_aware_for_gnu_not_clang_cl() {
    assert!(CcCompiler::cc_link_probe_is_windows_aware(ToolFamily::Gnu));
    assert!(CcCompiler::cc_link_probe_is_windows_aware(
        ToolFamily::Clang
    ));
    assert!(!CcCompiler::cc_link_probe_is_windows_aware(
        ToolFamily::ClangCl
    ));
}

#[test]
fn discover_cc_link_sidecars_finds_a_map_next_to_the_binary() {
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("prog");
    let map = dir.path().join("prog.map");
    fs::write(&bin, b"elf").unwrap();
    fs::write(&map, b"map").unwrap();
    let sidecars = discover_cc_link_sidecars(&bin);
    assert!(
        sidecars.iter().any(|a| a.path == map),
        "a sibling .map must be discovered, got {sidecars:?}"
    );

    let object = dir.path().join("unit.o");
    fs::write(&object, b"obj").unwrap();
    fs::write(dir.path().join("unit.map"), b"map").unwrap();
    let compile =
        CcArgs::parse(&s(&["cc", "-c", "unit.c", "-o", object.to_str().unwrap()])).unwrap();
    let compile_arts = discover_cc_output_artifacts(&compile);
    assert!(
        compile_arts
            .outputs()
            .iter()
            .all(|a| a.path.extension().and_then(|e| e.to_str()) != Some("map")),
        "compile mode must not pick up link sidecars: {:?}",
        compile_arts
            .outputs()
            .iter()
            .map(|a| &a.path)
            .collect::<Vec<_>>()
    );
    let link = CcArgs::parse(&s(&[
        "cc",
        object.to_str().unwrap(),
        "-o",
        bin.to_str().unwrap(),
    ]))
    .unwrap();
    let link_arts = discover_cc_output_artifacts(&link);
    assert!(
        link_arts.outputs().iter().any(|a| a.path == map),
        "link mode must include the sibling map, got {:?}",
        link_arts
            .outputs()
            .iter()
            .map(|a| &a.path)
            .collect::<Vec<_>>()
    );
}

#[test]
fn compile_output_role_survives_arbitrary_filename_extensions() {
    let dir = tempfile::tempdir().unwrap();
    for name in [
        "unit.wasm",
        "unit.o",
        "unit.obj",
        "unit.d",
        "unit.i",
        "unit.bin",
        "unit",
    ] {
        let output = dir.path().join(name);
        fs::write(&output, b"object bytes").unwrap();
        let parsed = CcArgs::parse(&s(&[
            "clang",
            "-c",
            "unit.c",
            "-o",
            output.to_str().unwrap(),
        ]))
        .unwrap();
        let artifacts = discover_cc_output_artifacts(&parsed);
        assert_eq!(artifacts.outputs().len(), 1);
        assert_eq!(artifacts.outputs()[0].path, output);
        assert_eq!(artifacts.outputs()[0].kind, ArtifactKind::Object);
        assert_eq!(artifacts.outputs()[0].store_name, "__kache_cc_object.o");
        assert_eq!(
            classify_by_filename(&artifacts.outputs()[0].store_name),
            ArtifactKind::Object
        );
    }
    let wasm = dir.path().join("linked.wasm");
    fs::write(&wasm, b"linked wasm").unwrap();
    let link = CcArgs::parse(&s(&["clang", "unit.o", "-o", wasm.to_str().unwrap()])).unwrap();
    let artifacts = discover_cc_output_artifacts(&link);
    assert_eq!(artifacts.outputs()[0].kind, ArtifactKind::WasmModule);
    assert_eq!(artifacts.outputs()[0].store_name, "linked.wasm");
    let preprocess =
        CcArgs::parse(&s(&["clang", "-E", "unit.c", "-o", wasm.to_str().unwrap()])).unwrap();
    assert_eq!(
        discover_cc_output_artifacts(&preprocess).outputs()[0].store_name,
        "linked.wasm"
    );
}

#[test]
fn preprocess_output_is_not_a_dependency_sidecar() {
    let dir = tempfile::tempdir().unwrap();
    let dep = dir.path().join("actual.pp");
    fs::write(&dep, "out: unit.c").unwrap();
    for name in ["self-hosting-preprocessed.pp", "unit.d"] {
        let output = dir.path().join(name);
        fs::write(&output, "int expanded;").unwrap();
        let parsed = CcArgs::parse(&s(&[
            "clang",
            "-E",
            "unit.c",
            "-o",
            output.to_str().unwrap(),
            "-MD",
            "-MF",
            dep.to_str().unwrap(),
        ]))
        .unwrap();
        let artifacts = discover_cc_output_artifacts(&parsed);
        let [expansion, sidecar] = artifacts.outputs() else {
            panic!("expected two outputs")
        };
        assert_eq!(expansion.path, output);
        assert_eq!(expansion.kind, ArtifactKind::Other("unknown-ext"));
        assert_eq!(classify_by_filename(&expansion.store_name), expansion.kind);
        assert_eq!(sidecar.path, dep);
        assert_eq!(sidecar.kind, ArtifactKind::DepInfo);
    }
}

#[test]
fn compiler_parse_captures_configured_depinfo_roots() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().into_owned();
    let compiler = CcCompiler::new().with_base_dirs(vec![root.clone()]);
    let parsed = compiler
        .parse(&s(&["clang", "-c", "generated.c", "-MD"]))
        .unwrap();
    assert!(
        parsed
            .depinfo_roots
            .iter()
            .any(|(path, sentinel, _)| path == Path::new(&root)
                && sentinel == "__kache_base_dir_0__/")
    );
    assert!(
        CcArgs::parse(&s(&["clang", "-c", "generated.c", "-MD"]))
            .unwrap()
            .depinfo_roots
            .is_empty()
    );
}

#[test]
fn discover_cc_link_sidecars_names_a_dsym_dir_as_dsym_tar() {
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("prog");
    fs::write(&bin, b"elf").unwrap();
    let dsym = dir.path().join("prog.dSYM");
    fs::create_dir_all(dsym.join("Contents/Resources/DWARF")).unwrap();
    fs::write(dsym.join("Contents/Resources/DWARF/prog"), b"dwarf").unwrap();

    let sidecars = discover_cc_link_sidecars(&bin);
    let bundle = sidecars
        .iter()
        .find(|a| a.kind == ArtifactKind::DebugBundle)
        .expect("a sibling .dSYM directory must be discovered");
    assert_eq!(bundle.path, dsym);
    assert_eq!(
        bundle.store_name, "prog.dsym.tar",
        "unpack_debug_bundle requires a .dsym.tar store name, got {}",
        bundle.store_name
    );
}

#[cfg(unix)]
#[test]
fn execute_opt_in_link_writes_the_output() {
    // Link from outside the checkout: a Nix dev shell's `cc` adds
    // `-rpath $out/lib` with `$out` inside it, and a binary that names the
    // checkout is rightly not stored.
    let mut lock = crate::test_support::process_state_test_lock();
    lock.enter();
    let dir = tempfile::tempdir().unwrap();
    let src_a = dir.path().join("a.c");
    let src_b = dir.path().join("b.c");
    fs::write(&src_a, "int a(void){return 1;}\n").unwrap();
    fs::write(&src_b, "int a(void); int main(void){return a();}\n").unwrap();
    let obj_a = dir.path().join("a.o");
    let obj_b = dir.path().join("b.o");
    let bin = dir.path().join("prog");
    assert!(
        std::process::Command::new("cc")
            .args(["-c", src_a.to_str().unwrap(), "-o", obj_a.to_str().unwrap()])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        std::process::Command::new("cc")
            .args(["-c", src_b.to_str().unwrap(), "-o", obj_b.to_str().unwrap()])
            .status()
            .unwrap()
            .success()
    );
    let compiler = CcCompiler::new().with_cache_cc_links(true);
    let parsed = compiler
        .parse(&s(&[
            "cc",
            obj_a.to_str().unwrap(),
            obj_b.to_str().unwrap(),
            "-o",
            bin.to_str().unwrap(),
        ]))
        .unwrap();
    let result = compiler.execute(&parsed).unwrap();
    assert_eq!(result.exit_code, 0, "stderr={}", result.stderr);
    assert!(bin.is_file(), "link execute must produce the binary");
    assert!(
        !result.artifacts.is_empty(),
        "opt-in link must discover the output artifact"
    );
}

/// The exact `ring` invocation from issue #823. Every flag in it has to
/// be modeled for the TU to cache at all; `-mabi=lp64d` was the one that
/// refused, so this pins the whole argv rather than the flag alone.
#[test]
fn ring_cross_compile_invocation_is_cacheable_issue_823() {
    let argv = s(&[
        "cc",
        "-O0",
        "-ffunction-sections",
        "-fdata-sections",
        "-fPIC",
        "-g",
        "-gdwarf-4",
        "-fno-omit-frame-pointer",
        "-march=rv64gc",
        "-mabi=lp64d",
        "-I",
        "/cargo/registry/ring-0.17.14/include",
        "-I",
        "/cargo/registry/ring-0.17.14/pregenerated",
        "-Wall",
        "-Wextra",
        "-fvisibility=hidden",
        "-std=c1x",
        "-Wbad-function-cast",
        "-Wcast-align",
        "-Wcast-qual",
        "-Wconversion",
        "-Wmissing-field-initializers",
        "-Wmissing-include-dirs",
        "-Wnested-externs",
        "-Wredundant-decls",
        "-Wshadow",
        "-Wsign-compare",
        "-Wsign-conversion",
        "-Wstrict-prototypes",
        "-Wundef",
        "-Wuninitialized",
        "-g3",
        "-DNDEBUG",
        "-o",
        "/build/out/25ac62e5b3c53843-curve25519.o",
        "-c",
        "/cargo/registry/ring-0.17.14/crypto/curve25519/curve25519.c",
    ]);
    let parsed = CcArgs::parse(&argv).unwrap();
    assert!(
        parsed.refuse_reasons(&[]).is_empty(),
        "the #823 invocation must cache: {:?}",
        parsed.refuse_reasons(&[])
    );
    // `-march=` is probe-captured, so this argv must resolve `-###`
    // before it can key — the ABI fold does not replace that.
    assert!(cc_flags_need_resolved_invocation(&parsed));
}

/// The flags the `cc` crate injects on its own for
/// `armv7-unknown-linux-gnueabihf` (cc-rs `lib.rs`: `-march=armv7-a
/// -mfpu=vfpv3-d16 -mfloat-abi=hard`), plus `-mthumb` for the thumbv7
/// variants. No hand-written build file mentions these — refusing any
/// one of them silently uncaches every arm cross build.
#[test]
fn cc_rs_armv7_injected_flags_are_cacheable_issue_823() {
    let argv = s(&[
        "arm-linux-gnueabihf-gcc",
        "-O2",
        "-ffunction-sections",
        "-fdata-sections",
        "-fPIC",
        "-march=armv7-a",
        "-mthumb",
        "-mfpu=vfpv3-d16",
        "-mfloat-abi=hard",
        "-o",
        "/build/out/foo.o",
        "-c",
        "foo.c",
    ]);
    let parsed = CcArgs::parse(&argv).unwrap();
    assert!(
        parsed.refuse_reasons(&[]).is_empty(),
        "the cc-rs armv7 invocation must cache: {:?}",
        parsed.refuse_reasons(&[])
    );
    assert!(cc_flags_need_resolved_invocation(&parsed));
}

/// The #823 rows must not widen into the host-relative `-m` knobs.
/// `-mtune=`/`-mcpu=` accept `native` and `-mfpu=` accepts `auto` —
/// values whose meaning depends on the host or the toolchain's
/// configured defaults rather than on the flag text — so they stay
/// refused until modeled deliberately.
#[test]
fn host_relative_m_knobs_still_refuse_issue_823() {
    for flag in &[
        "-mtune=native",
        "-mtune=skylake",
        "-mcpu=native",
        "-mfpu=auto",
    ] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            None,
            "{flag} is not modeled and must keep refusing"
        );
    }
}

#[test]
fn wa_debug_prefix_map_is_raw_keyed_issue_644() {
    for flag in &[
        "-Wa,--debug-prefix-map=/home/runner/.cargo/registry/src/index.crates.io-hash/aws-lc-sys-0.43.0=",
        "-Wa,--debug-prefix-map=/build/aws-lc-sys-0.44.1=/vendor/aws-lc",
    ] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            Some(FlagClass::RawKeyed),
            "{flag} should be keyed directly"
        );
        let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.S", "-o", "foo.o", flag])).unwrap();
        assert!(
            parsed.refuse_reasons(&[]).is_empty(),
            "{flag} should be cacheable: {:?}",
            parsed.refuse_reasons(&[])
        );
        assert!(
            !cc_flags_need_resolved_invocation(&parsed),
            "raw-keyed assembler flags must not depend on a cc1 probe"
        );
    }
}

#[test]
fn wa_debug_prefix_map_normalizes_only_from_issue_644() {
    let maps_a = vec![CcPrefixMap {
        from: "/work/clone-a".to_string(),
        to: CC_ROOT_SENTINEL.to_string(),
    }];
    let maps_b = vec![CcPrefixMap {
        from: "/work/clone-b".to_string(),
        to: CC_ROOT_SENTINEL.to_string(),
    }];
    let parse =
        |flag: &str| CcArgs::parse(&s(&["cc", "-c", "foo.S", "-o", "foo.o", flag])).unwrap();

    let a = cc_raw_flags_for_key(
        &parse("-Wa,--debug-prefix-map=/work/clone-a/vendor/aws-lc="),
        &maps_a,
    );
    let b = cc_raw_flags_for_key(
        &parse("-Wa,--debug-prefix-map=/work/clone-b/vendor/aws-lc="),
        &maps_b,
    );
    assert_eq!(a, b, "relocated OLD paths should normalize identically");
    assert_eq!(
        String::from_utf8(a[0].clone()).unwrap(),
        format!("-Wa,--debug-prefix-map={CC_ROOT_SENTINEL}/vendor/aws-lc=")
    );

    let target_a = cc_raw_flags_for_key(
        &parse("-Wa,--debug-prefix-map=/work/clone-a/vendor/aws-lc=/mapped-a"),
        &maps_a,
    );
    let target_b = cc_raw_flags_for_key(
        &parse("-Wa,--debug-prefix-map=/work/clone-a/vendor/aws-lc=/mapped-b"),
        &maps_a,
    );
    assert_ne!(
        target_a, target_b,
        "NEW is object material and must stay keyed"
    );
    assert!(
        String::from_utf8(target_a[0].clone())
            .unwrap()
            .ends_with("=/mapped-a"),
        "NEW must remain verbatim"
    );

    let ordered = CcArgs::parse(&s(&[
        "cc",
        "-c",
        "foo.S",
        "-o",
        "foo.o",
        "-Wa,--debug-prefix-map=/work/clone-a/vendor/aws-lc=/first",
        "-Wa,--debug-prefix-map=/work/clone-a/vendor/aws-lc=/second",
    ]))
    .unwrap();
    assert_eq!(
        cc_raw_flags_for_key(&ordered, &maps_a),
        vec![
            format!("-Wa,--debug-prefix-map={CC_ROOT_SENTINEL}/vendor/aws-lc=/first").into_bytes(),
            format!("-Wa,--debug-prefix-map={CC_ROOT_SENTINEL}/vendor/aws-lc=/second").into_bytes(),
        ],
        "raw-keyed flags must preserve argv order"
    );
}

#[test]
fn wa_debug_prefix_map_does_not_open_other_assembler_flags_issue_644() {
    for flag in &[
        "-Wa,--debug-prefix-map",
        "-Wa,--debug-prefix-map=/from-only",
        "-Wa,--debug-prefix-map-extra=/from=/to",
        "-Wa,--debug-prefix-map=/from=/to,--fatal-warnings",
        "-Wa,--something-else",
    ] {
        assert_eq!(classify_cc_flag(flag, Dialect::Gnu), None, "{flag}");
        let descs = refuse_descriptions(&["cc", "-c", "foo.S", "-o", "foo.o", flag]);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} must remain unsupported, got: {descs:?}"
        );
    }
}

/// The raw-keyed classification is load-bearing: two assembler maps that
/// produce identical preprocessor/probe output must still produce distinct
/// artifact keys when their object-material NEW values differ.
#[cfg(unix)]
#[test]
fn wa_debug_prefix_map_changes_cache_key_issue_644() {
    use std::fs;

    let temp = tempfile::tempdir().unwrap();
    // A checked-in executable avoids ETXTBSY when another test forks
    // while a runtime-created script is still open for writing.
    let fake_cc =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_cc_constant_output.sh");
    let source = temp.path().join("unit.S");
    fs::write(&source, "/* fake compiler ignores this */\n").unwrap();
    let output = temp.path().join("unit.o");

    let compiler = CcCompiler::new();
    let parse = |target: &str| {
        compiler
            .parse(&[
                fake_cc.to_string_lossy().into_owned(),
                "-c".to_string(),
                source.to_string_lossy().into_owned(),
                "-o".to_string(),
                output.to_string_lossy().into_owned(),
                format!("-Wa,--debug-prefix-map=/source={target}"),
            ])
            .unwrap()
    };
    let cache = temp.path().join("cache");
    let file_hasher = crate::cache_key::FileHasher::new();
    let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
    let ctx = KeyCtx {
        invocation_env: &crate::invocation::InvocationEnv::capture(),
        file_hasher: &file_hasher,
        path_normalizer: &path_normalizer,
        cache_dir: &cache,
        key_salt: None,
        key_env_vars: &[],
        extra_inputs_digest: None,
        build_script_inputs_digest: None,
    };

    let key_a = compiler.cache_key(&parse("/mapped-a"), &ctx).unwrap();
    let key_b = compiler.cache_key(&parse("/mapped-b"), &ctx).unwrap();
    assert_ne!(key_a, key_b, "different NEW values must not collide");
}

/// A realistic Firefox-style C++ compile: pile the full #116
/// baseline plus already-allowed flags onto one `cc -c` invocation
/// and assert the classifier accepts it as fully cacheable.
#[test]
fn classifier_accepts_realistic_firefox_cpp_compile() {
    let descs = refuse_descriptions(&[
        "cc",
        "-c",
        "foo.cpp",
        "-o",
        "foo.o",
        "-O2",
        "-g",
        "-std=gnu++17",
        "-stdlib=libc++",
        "-fno-exceptions",
        "-fno-rtti",
        "-fno-sized-deallocation",
        "-fno-aligned-new",
        // Mixed with previously-allowed Gecko/Darwin baseline flags
        // (#114) to confirm no cross-contamination between
        // additions.
        "-mmacosx-version-min=10.15",
        "-fno-strict-aliasing",
        "-fstack-protector-strong",
        "-Wall",
        "-DMOZILLA_INTERNAL_API=1",
    ]);
    assert!(
        descs.is_empty(),
        "realistic Firefox C++ compile should be fully cacheable, got: {descs:?}"
    );
}

/// Pin the boundary on #116: adjacent forms / lookalikes must
/// still refuse so unmodeled codegen flags don't slip past via
/// the new rows.
#[test]
fn classifier_does_not_overreach_116_additions() {
    for flag in &[
        // Sanitizers aren't on #116's list — they remained refused
        // before and must stay refused. (Visibility flags moved to
        // their own cluster, post-#146 — see
        // `classifier_does_not_overreach_visibility_additions`.)
        "-fsanitize=undefined",
        // Lookalikes and non-boolean spellings still refuse.
        "-faligned-new=32",
        "-fsized-deallocation",
        // `-stdlib=` lookalike that isn't actually the C++ stdlib
        // selector.
        "-fstdlib=libc++",
        // `-fno-rt*`/`-fno-ex*` near-matches that aren't on the list.
        "-fno-rt",
        "-fno-rttis",
        "-fexception",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.cpp", "-o", "foo.o", flag]);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} is NOT on the #116 list and must still refuse, got: {descs:?}"
        );
    }
}

/// ELF symbol-visibility defaults (Firefox bench evidence, post-#146).
/// Both flags must classify so the warm Firefox build's largest
/// passthrough bucket (2987 events) becomes cacheable.
#[test]
fn classifier_accepts_visibility_flags() {
    for flag in &["-fvisibility=hidden", "-fvisibility-inlines-hidden"] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.cpp", "-o", "foo.o", flag]);
        assert!(
            !descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} should classify (visibility cluster), got: {descs:?}"
        );
    }
}

/// Pin the boundary on the visibility cluster: only the two exact
/// values Firefox uses are accepted. Other `-fvisibility=` modes
/// and the negative form of `-fvisibility-inlines-hidden` must
/// still refuse so unmodeled visibility codegen can't slip past.
#[test]
fn classifier_does_not_overreach_visibility_additions() {
    for flag in &[
        // Other -fvisibility= values aren't listed (Exact, not Prefix).
        "-fvisibility=default",
        "-fvisibility=protected",
        "-fvisibility=internal",
        // Bare / lookalikes / typos.
        "-fvisibility",
        "-fvisible=hidden",
        // Negative form of the inlines flag — different codegen.
        "-fno-visibility-inlines-hidden",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.cpp", "-o", "foo.o", flag]);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} is NOT on the visibility list and must still refuse, got: {descs:?}"
        );
    }
}

/// Target / arch / WASM / ObjC / section flags
/// (kunobi-ninja/kache#115). Each row affects the resulting object
/// materially; clang's `cc -###` resolves each into the `-cc1`
/// token stream so the cache key differentiates per-value.
#[test]
fn classifier_accepts_target_arch_objc_flags() {
    for flag in &[
        // Sticky --target= for several real triples Firefox uses
        "--target=arm64-apple-macosx",
        "--target=wasm32-wasi",
        "--target=aarch64-linux-gnu",
        // Separate-arg form
        "-target",
        // -march= family — native + specific microarchs
        "-march=native",
        "-march=armv8-a",
        "-march=armv8.2-a+dotprod",
        "-march=armv8.2-a+i8mm",
        // WASM SIMD
        "-msimd128",
        // x86 width / SIMD feature flags from issue #375
        "-m64",
        "-m32",
        "-msse2",
        "-msse4.1",
        "-msse4.2",
        "-mavx2",
        // Section layout
        "-ffunction-sections",
        "-fdata-sections",
        // Assembler passthrough (specific value, not wildcard)
        "-Wa,--noexecstack",
        // Language override forms
        "-x",
        "-xc",
        "-xc++",
        "-xobjective-c",
        "-xobjective-c++",
        // ObjC codegen modes
        "-fobjc-exceptions",
        "-fobjc-arc",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            !descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} should be classified (#115 baseline), got: {descs:?}"
        );
    }
}

/// A realistic Firefox-style cross-compile invocation:
/// `cc -c foo.c -O2 -g --target=wasm32-wasi -msimd128 …` (the
/// WASM bundling pipeline) plus previously-allowed flags.
/// Headline contract from #115's acceptance criteria — "tests
/// cover wasm target flags".
#[test]
fn classifier_accepts_realistic_firefox_wasm_compile() {
    let descs = refuse_descriptions(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-O2",
        "-g",
        "-std=gnu11",
        "--target=wasm32-wasi",
        "-msimd128",
        "-ffunction-sections",
        "-fdata-sections",
        "-fno-strict-aliasing",
        "-Wa,--noexecstack",
        "-Wall",
        "-DMOZILLA_BUILD=1",
    ]);
    assert!(
        descs.is_empty(),
        "realistic Firefox WASM compile should be fully cacheable, got: {descs:?}"
    );
}

/// Realistic ObjC++ Firefox compile — the language override goes
/// through, the ObjC-specific codegen flags go through. Pins
/// #115's third acceptance criterion ("ObjC/ObjC++ language mode
/// flags").
#[test]
fn classifier_accepts_realistic_firefox_objc_compile() {
    let descs = refuse_descriptions(&[
        "cc",
        "-c",
        "foo.mm",
        "-o",
        "foo.o",
        "-O2",
        "-g",
        "-xobjective-c++",
        "-fobjc-arc",
        "-fobjc-exceptions",
        "-fno-exceptions",
        "-fno-rtti",
        "-stdlib=libc++",
        "-mmacosx-version-min=11.0",
        "-march=armv8-a",
    ]);
    assert!(
        descs.is_empty(),
        "realistic Firefox ObjC++ compile should be fully cacheable, got: {descs:?}"
    );
}

/// Pin the boundary on #115: adjacent / unmodeled forms must
/// still refuse so wildcards stay scoped to what #115 actually
/// covers.
#[test]
fn classifier_does_not_overreach_115_additions() {
    for flag in &[
        // `-Wa,*` wildcard is NOT opened — only the specific
        // `--noexecstack` value is. Other assembler passthroughs
        // refuse.
        "-Wa,-mfp",
        "-Wa,--something-else",
        // Other sticky `-x` variants still need explicit rows.
        "-xnone",
        // ObjC variants not on the list
        "-fno-objc-arc",
        "-fobjc-weak",
        // (-fno-function-sections / -fno-data-sections are now modeled via
        // the codegen-knob stem list, both polarities — no longer here.)
        // `-m`-shaped flags that are NOT x86 ISA features — value-takers
        // and tuning knobs the SIMD regex must NOT swallow.
        "-mtune=skylake",
        // (`-mfpmath=sse` moved to the modeled #826 class; `-mfpu=auto`
        // resolves inside cc1 so its text is not the object.)
        "-mfpu=auto",
    ] {
        let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", flag]);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} is NOT on the #115 list and must still refuse, got: {descs:?}"
        );
    }
}

#[test]
fn refuse_reason_names_the_rejected_flags() {
    // The refusal must report *which* flags blocked caching — that
    // visibility is what makes "add support over time" actionable.
    let descs = refuse_descriptions(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-mtune=skylake",
        "-fsanitize=address",
    ]);
    let detail = descs
        .iter()
        .find(|d| d.contains("unsupported flag"))
        .expect("expected an unsupported-flag refuse reason");
    assert!(
        detail.contains("-mtune=skylake"),
        "reason should name the flag: {detail}"
    );
    assert!(
        detail.contains("-fsanitize=address"),
        "reason should name every rejected flag: {detail}"
    );
}

#[test]
fn classifier_accepts_parser_handled_and_preprocessor_only_flags() {
    for (flag, expected) in [
        ("-c", FlagClass::ParserHandled),
        ("-E", FlagClass::ParserHandled),
        ("-S", FlagClass::ParserHandled),
        ("-P", FlagClass::NoObjectEffect),
        ("-xc", FlagClass::CapturedByProbe),
        ("-xc++", FlagClass::CapturedByProbe),
        ("-xobjective-c", FlagClass::CapturedByProbe),
    ] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Gnu),
            Some(expected),
            "{flag} should have the expected class"
        );
    }
}

#[test]
fn cc_arg_spec_for_token_filters_by_dialect() {
    // `-MT` is a dep-target parse row tagged Gnu-only (Layer 0). It
    // must resolve under Gnu but NOT under Cl — otherwise a future cl
    // row for an overlapping spelling would be shadowed by the gnu
    // row (the Layer 2 prerequisite).
    assert!(cc_arg_spec_for_token("-MT", Dialect::Gnu).is_some());
    assert!(cc_arg_spec_for_token("-MT", Dialect::Cl).is_none());
    // A dialect-less row (`-o`) resolves under both.
    assert!(cc_arg_spec_for_token("-o", Dialect::Gnu).is_some());
    assert!(cc_arg_spec_for_token("-o", Dialect::Cl).is_some());
}

#[test]
fn arg_analysis_exposes_bucket_and_normalized_value_form() {
    let language = analyze_cc_arg("-xc++", Dialect::Gnu);
    assert_eq!(language.class, Some(FlagClass::CapturedByProbe));
    assert_eq!(language.bucket, CcArgBucket::ProbeKeyed);
    assert_eq!(
        language.normalized,
        vec!["-x".to_string(), "c++".to_string()]
    );
    assert_eq!(language.refusal, None);

    let include = analyze_cc_arg("-Ivendor", Dialect::Gnu);
    assert_eq!(include.class, Some(FlagClass::PreprocessorCaptured));
    assert_eq!(include.bucket, CcArgBucket::Preprocessor);
    assert_eq!(
        include.normalized,
        vec!["-I".to_string(), "vendor".to_string()]
    );

    let unknown = analyze_cc_arg("-funknown", Dialect::Gnu);
    assert_eq!(unknown.class, None);
    assert_eq!(unknown.bucket, CcArgBucket::TooHard);
    assert_eq!(unknown.refusal, Some("cc: unsupported flag"));
}

#[test]
fn unsupported_flag_reason_excludes_classified_mixed_flags() {
    let descs = refuse_descriptions(&[
        "cc",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
        "-P",
        "-xc",
        "-Ofast",
        "-funknown",
    ]);
    let detail = descs
        .iter()
        .find(|d| d.contains("unsupported flag"))
        .expect("expected unsupported flags for the truly unmodeled args");
    assert!(
        detail.contains("-Ofast"),
        "reason should name -Ofast: {detail}"
    );
    assert!(
        detail.contains("-funknown"),
        "reason should name -funknown: {detail}"
    );
    assert!(
        !detail.contains("-P"),
        "reason should not include -P: {detail}"
    );
    assert!(
        !detail.contains("-xc"),
        "reason should not include -xc: {detail}"
    );
}

/// Issue #411 — `-TP`/`-TC` (force C++/C source) and `-ffile-reproducible`
/// classify as `CapturedByProbe`: they affect the object (language mode,
/// embedded paths) but clang resolves each into a distinct `-cc1` token,
/// so the resolved-token hash keys them.
#[test]
fn force_lang_and_file_reproducible_classify_as_probe_captured_issue_411() {
    assert_eq!(
        classify_cc_flag("-TP", Dialect::Cl),
        Some(FlagClass::CapturedByProbe)
    );
    assert_eq!(
        classify_cc_flag("/TP", Dialect::Cl),
        Some(FlagClass::CapturedByProbe)
    );
    assert_eq!(
        classify_cc_flag("-TC", Dialect::Cl),
        Some(FlagClass::CapturedByProbe)
    );
    assert_eq!(
        classify_cc_flag("-ffile-reproducible", Dialect::Cl),
        Some(FlagClass::CapturedByProbe)
    );
    assert_eq!(
        classify_cc_flag("-ffile-reproducible", Dialect::Gnu),
        Some(FlagClass::CapturedByProbe)
    );
    // `-TP`/`-TC` are clang-cl spellings; under the gnu dialect they are
    // not known flags (gnu uses `-x c++`), so they must refuse there.
    assert_eq!(classify_cc_flag("-TP", Dialect::Gnu), None);
    assert_eq!(classify_cc_flag("-TC", Dialect::Gnu), None);
}

/// Issue #411 — the `-Xclang` forwarded-flag classifier accepts the inert
/// cc1 dep-info / diagnostics flags Firefox forwards, and the bare value
/// tokens that follow them, but refuses any other forwarded flag so an
/// `-Xclang`-wrapped codegen flag can't slip past.
#[test]
fn xclang_forwarded_classifier_issue_411() {
    let cl = Dialect::Cl;
    assert_eq!(
        classify_xclang_forwarded("-MP", cl),
        Some(FlagClass::NoObjectEffect)
    );
    assert_eq!(
        classify_xclang_forwarded("-dependency-file", cl),
        Some(FlagClass::NoObjectEffect)
    );
    assert_eq!(
        classify_xclang_forwarded("-fansi-escape-codes", cl),
        Some(FlagClass::NoObjectEffect)
    );
    // The dep-target flags that MUST accompany `-dependency-file` (cc1
    // rejects it otherwise). These previously slipped past only because
    // the bare `-MT` token collided with the clang-cl CRT row; the
    // forwarding path must classify them on their own merits.
    assert_eq!(
        classify_xclang_forwarded("-MT", cl),
        Some(FlagClass::NoObjectEffect)
    );
    assert_eq!(
        classify_xclang_forwarded("-MQ", cl),
        Some(FlagClass::NoObjectEffect)
    );
    assert_eq!(
        classify_xclang_forwarded("-sys-header-deps", cl),
        Some(FlagClass::NoObjectEffect)
    );
    // A bare value (e.g. the dependency-file path, itself forwarded as
    // its own `-Xclang <path>`) is inert.
    assert_eq!(
        classify_xclang_forwarded("dom/ipc/Unified_cpp_dom_ipc5.cpp.pp", cl),
        Some(FlagClass::NoObjectEffect)
    );
    // #428: a forwarded flag that matches a modeled CapturedByProbe codegen
    // knob is allowed and keyed via the resolved cc1 probe (the bare operand
    // also forces the probe), so `-Xclang -ffp-contract=off` / `-ffast-math`
    // cache instead of passing through.
    assert_eq!(
        classify_xclang_forwarded("-ffp-contract=off", cl),
        Some(FlagClass::CapturedByProbe)
    );
    assert_eq!(
        classify_xclang_forwarded("-ffast-math", cl),
        Some(FlagClass::CapturedByProbe)
    );
    // An UNMODELED forwarded flag (not in CC_FLAGS) must still refuse —
    // not be swallowed blindly.
    assert_eq!(classify_xclang_forwarded("-mllvm", cl), None);
    assert_eq!(classify_xclang_forwarded("-fnot-a-real-flag", cl), None);
}

/// Issue #411 — a full Firefox/Windows clang-cl invocation: `-TP`,
/// `-ffile-reproducible`, and `-Xclang`-forwarded cc1 dep-info /
/// diagnostics flags. All must classify so the compile is cacheable
/// instead of passing through as "unsupported flag(s)".
#[test]
fn firefox_windows_clang_cl_compile_is_cacheable_issue_411() {
    let parsed = CcArgs::parse(&s(&[
        "clang-cl",
        "-c",
        "-TP",
        "-ffile-reproducible",
        "-Xclang",
        "-MP",
        "-Xclang",
        "-dependency-file",
        "-Xclang",
        "dom/ipc/Unified_cpp_dom_ipc5.cpp.pp",
        "-Xclang",
        "-MT",
        "-Xclang",
        "Unified_cpp_dom_ipc5.obj",
        "-Xclang",
        "-fansi-escape-codes",
        "-FoUnified_cpp_dom_ipc5.obj",
        "dom/ipc/Unified_cpp_dom_ipc5.cpp",
    ]))
    .unwrap();
    // The dep-file path must not be miscounted as a second source.
    assert_eq!(parsed.sources.len(), 1, "exactly one source TU");
    let descs: Vec<&str> = parsed
        .refuse_reasons(&[])
        .iter()
        .map(|r| r.description())
        .collect();
    assert!(
        !descs.iter().any(|d| d.contains("unsupported flag")),
        "issue #411 flags must all classify; got: {descs:?}"
    );
    // `-TP` / `-ffile-reproducible` are CapturedByProbe, so the resolved
    // `-###` invocation is required to key them safely.
    assert!(
        cc_flags_need_resolved_invocation(&parsed),
        "probe-captured flags must force the resolved invocation"
    );
}

/// Issue #428: a `-Xclang`-forwarded flag that matches a modeled
/// `CapturedByProbe` codegen knob now CACHES — Firefox's Windows clang-cl
/// build passes `-Xclang -ffp-contract=off` on ~every TU, and the resolved
/// cc1 probe records the forwarded flag, so the key differentiates it. An
/// UNMODELED `-Xclang` codegen flag still refuses (the #411 boundary holds
/// for anything not in `CC_FLAGS` — the relaxation is principled, not blind).
#[test]
fn xclang_forwarded_modeled_knob_caches_unmodeled_refuses_issue_428() {
    // Modeled knob via -Xclang: must NOT refuse.
    let ok = refuse_descriptions(&[
        "clang-cl",
        "-c",
        "-Xclang",
        "-ffp-contract=off",
        "-Foa.obj",
        "a.cpp",
    ]);
    assert!(
        !ok.iter().any(|d| d.contains("unsupported flag")),
        "-Xclang -ffp-contract=off must classify (cache), got: {ok:?}"
    );
    // Unmodeled forwarded flag: must still refuse, naming the flag.
    let bad = refuse_descriptions(&[
        "clang-cl",
        "-c",
        "-Xclang",
        "-fnot-a-real-codegen-flag",
        "-Foa.obj",
        "a.cpp",
    ]);
    let detail = bad
        .iter()
        .find(|d| d.contains("unsupported flag"))
        .expect("an UNMODELED -Xclang flag must still refuse");
    assert!(
        detail.contains("-fnot-a-real-codegen-flag"),
        "reason should name the unmodeled forwarded flag: {detail}"
    );
}

#[test]
fn probe_captured_flags_require_resolved_invocation() {
    let needs_probe =
        CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", "-fno-rtti"])).unwrap();
    assert!(cc_flags_need_resolved_invocation(&needs_probe));

    let modeled_only =
        CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", "-O2", "-P"])).unwrap();
    assert!(!cc_flags_need_resolved_invocation(&modeled_only));
}

// Unix-only: uses `/usr/bin/true` as a stand-in "compiler" that accepts
// `--version` but emits no `-cc1` line. There is no equivalent always-present
// no-op binary on Windows (spawning `true` there fails outright), and the
// guard's logic itself is covered cross-platform by
// `probe_captured_flags_require_resolved_invocation`.
#[cfg(unix)]
#[test]
fn cache_key_refuses_probe_captured_flags_without_resolved_invocation() {
    // `/usr/bin/true` accepts `--version` but produces no `-###`
    // `-cc1` line. That isolates the resolved-invocation guard
    // before the preprocessor hash runs. Every `CapturedByProbe`
    // shape fails closed here; `-gdwarf-2` pins the #838 row.
    let compiler = CcCompiler::new();
    for flag in [
        "-fno-rtti",
        "-gdwarf-2",
        "-gfull",
        "-fbuiltin",
        "-fno-builtin",
        "-xassembler-with-cpp",
    ] {
        let parsed = compiler
            .parse(&s(&["true", "-c", "foo.c", "-o", "foo.o", flag]))
            .unwrap();
        let cache = tempfile::tempdir().unwrap();
        let file_hasher = crate::cache_key::FileHasher::new();
        let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
        let ctx = KeyCtx {
            invocation_env: &crate::invocation::InvocationEnv::capture(),
            file_hasher: &file_hasher,
            path_normalizer: &path_normalizer,
            cache_dir: cache.path(),
            key_salt: None,
            key_env_vars: &[],
            extra_inputs_digest: None,
            build_script_inputs_digest: None,
        };

        let err = compiler.cache_key(&parsed, &ctx).unwrap_err().to_string();
        assert!(
            err.contains("resolved invocation unavailable"),
            "expected resolved-invocation refusal for {flag}, got: {err}"
        );
    }
}

#[test]
fn preprocess_mode_refusal_does_not_report_classified_flags_as_unsupported() {
    let descs = refuse_descriptions(&["cc", "-E", "-xc", "-P", "foo.c"]);
    assert!(
        descs.is_empty(),
        "-E to stdout with classified flags must cache, got: {descs:?}"
    );
}

#[test]
fn refuses_preprocess_and_assemble_modes() {
    let preprocess = refuse_descriptions(&["cc", "-E", "foo.c"]);
    assert!(
        preprocess.is_empty(),
        "-E to stdout must cache, got: {preprocess:?}"
    );

    let assemble = refuse_descriptions(&["cc", "-S", "foo.c"]);
    assert!(
        assemble.iter().any(|d| d.contains("assembly")),
        "expected assembly-mode refuse, got: {assemble:?}"
    );
}

/// Non-`-c` mode refusals (preprocessor, assembly, link,
/// output-to-stdout) must NOT carry "unsupported flag(s)" noise.
/// Mixing them mis-categorizes a correctly-refused non-compile
/// as a kache classifier gap. Each refusal is `Unsupported` with
/// "(not yet supported)" in the message — none of these are
/// conceptually uncacheable, just deferred.
#[test]
fn non_compile_refusal_does_not_carry_unsupported_flag_noise() {
    let compiler = CcCompiler::new();

    // Preprocessor-to-stdout is cacheable; classified flags must not
    // invent an "unsupported flag" refusal.
    let parsed = compiler
        .parse(&s(&["cc", "-xc", "-P", "-E", "foo.c"]))
        .unwrap();
    let reasons = compiler.refuse_reasons(&parsed);
    let descs: Vec<_> = reasons.iter().map(|r| r.description()).collect();
    assert!(descs.is_empty(), "-E to stdout must cache, got: {descs:?}");

    // Link mode — also `Unsupported` with "— not yet".
    // Same short-circuit: the flag classifier's complaint about
    // `-fuse-ld=lld` would be misleading because the issue is
    // "link mode", not the flag.
    let parsed = compiler
        .parse(&s(&["cc", "foo.o", "-fuse-ld=lld", "-o", "out"]))
        .unwrap();
    let reasons = compiler.refuse_reasons(&parsed);
    let descs: Vec<_> = reasons.iter().map(|r| r.description()).collect();
    assert!(
        descs.iter().any(|d| d.contains("link mode")),
        "link mode must be reported, got: {descs:?}"
    );
    let compiler = CcCompiler::new().with_cache_cc_links(true);
    let parsed = compiler.parse(&s(&["cc", "foo.o", "-o", "foo"])).unwrap();
    let opt_in = compiler.refuse_reasons(&parsed);
    assert!(
        !opt_in
            .iter()
            .any(|r| { matches!(r, RefuseReason::Unsupported(d) if d.contains("cc link mode")) }),
        "opt-in link cache must not refuse link mode, got: {opt_in:?}"
    );
    assert!(
        !descs.iter().any(|d| d.contains("unsupported flag")),
        "link-mode refusal must not carry 'unsupported flag' noise, got: {descs:?}"
    );
    assert!(
        reasons
            .iter()
            .any(|r| matches!(r, RefuseReason::Unsupported(d) if d.contains("link mode"))),
        "link mode must classify as Unsupported (roadmap), got: {reasons:?}"
    );
}

/// The complement: a real single-source compile with a single
/// unmodeled flag MUST still report "unsupported flag(s)" — that
/// case is exactly what the bench's "classifier gap" bucket is
/// for, and what the next CC_FLAGS row would fix.
#[test]
fn compile_mode_unmodeled_flag_still_reports_unsupported_flag() {
    let descs = refuse_descriptions(&["cc", "-c", "foo.c", "-o", "foo.o", "-Ofast"]);
    assert!(
        descs.iter().any(|d| d.contains("unsupported flag")),
        "compile-mode unmodeled flag must still report 'unsupported flag', got: {descs:?}"
    );
}

#[test]
fn refuses_nothing_for_clean_compile_invocation() {
    // The shape we WANT to cache: compile-only, single source,
    // explicit output, common flags. Only the skeleton catch-all
    // should fire (added in Compiler::refuse_reasons, not in
    // CcArgs::refuse_reasons), so the parser-level check is empty.
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        "src/foo.c",
        "-o",
        "build/foo.o",
        "-O2",
        "-g",
        "-fPIC",
        "-Iinclude",
    ]))
    .unwrap();
    assert!(
        parsed.refuse_reasons(&[]).is_empty(),
        "clean compile invocation should have no parser-level refuse reasons; got: {:?}",
        parsed.refuse_reasons(&[])
    );
}

// ── Compiler trait: refuse / execute / classify ─────────────

#[test]
fn refuse_reasons_empty_for_cacheable_single_source_compile() {
    // The skeleton catch-all is GONE. A single-source `-c`
    // compile with no unsafe flags now produces an EMPTY refuse
    // list — that's the signal to the wrapper that the
    // invocation is cacheable. When this test starts failing,
    // either a new refuse rule landed (intentional) or caching
    // got accidentally disabled (the bug to investigate).
    let compiler = CcCompiler::new();
    let parsed = compiler
        .parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o"]))
        .unwrap();
    assert!(
        compiler.refuse_reasons(&parsed).is_empty(),
        "single-source -c compile must be cacheable, got: {:?}",
        compiler
            .refuse_reasons(&parsed)
            .iter()
            .map(|r| r.description())
            .collect::<Vec<_>>()
    );
}

#[test]
fn refuse_reasons_refuses_link_mode() {
    // Link (the default mode — no `-c`) is not cacheable in this
    // phase. Whole-program caching is a separate, harder problem.
    let compiler = CcCompiler::new();
    let parsed = compiler.parse(&s(&["cc", "foo.c", "-o", "foo"])).unwrap();
    let descs: Vec<_> = compiler
        .refuse_reasons(&parsed)
        .iter()
        .map(|r| r.description())
        .collect();
    assert!(
        descs.iter().any(|d| d.contains("link mode")),
        "link invocation must be refused, got: {descs:?}"
    );
}

#[test]
fn refuse_reasons_refuses_multi_source_compile() {
    // `-c a.c b.c` produces two .o files — outside the
    // single-translation-unit cache model. Per-source caching is
    // on the roadmap, message reads as deferral.
    let compiler = CcCompiler::new();
    let parsed = compiler.parse(&s(&["cc", "-c", "a.c", "b.c"])).unwrap();
    let reasons = compiler.refuse_reasons(&parsed);
    let descs: Vec<_> = reasons.iter().map(|r| r.description()).collect();
    assert!(
        descs.iter().any(|d| d.contains("multi-source")),
        "multi-source compile must be refused, got: {descs:?}"
    );
    assert!(
        descs.iter().any(|d| d.contains("— not yet")),
        "multi-source message must read as deferral, got: {descs:?}"
    );
}

// ── object_output_path ──────────────────────────────────────

#[test]
fn object_output_path_uses_explicit_dash_o() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "src/foo.c", "-o", "build/foo.o"])).unwrap();
    assert_eq!(
        parsed.object_output_path(),
        Some(PathBuf::from("build/foo.o"))
    );
}

#[test]
fn object_output_path_defaults_to_source_stem_dot_o() {
    // Without `-o`, gcc/clang default the object name to the
    // source stem + `.o` in the current directory.
    let parsed = CcArgs::parse(&s(&["cc", "-c", "src/foo.c"])).unwrap();
    assert_eq!(parsed.object_output_path(), Some(PathBuf::from("foo.o")));
}

#[test]
fn object_output_path_defaults_to_obj_for_clang_cl() {
    let cl = CcArgs::parse(&s(&["clang-cl", "-c", "foo.c"])).unwrap();
    assert_eq!(cl.object_output_path().unwrap().to_str(), Some("foo.obj"));
    let gnu = CcArgs::parse(&s(&["gcc", "-c", "foo.c"])).unwrap();
    assert_eq!(gnu.object_output_path().unwrap().to_str(), Some("foo.o"));
}

#[test]
fn depinfo_output_path_uses_mf_or_object_stem() {
    let explicit = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-MMD", "-MF", "deps/foo.d"])).unwrap();
    assert_eq!(
        explicit.depinfo_output_path(),
        Some(PathBuf::from("deps/foo.d"))
    );

    let derived = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "obj/foo.o", "-MMD"])).unwrap();
    assert_eq!(
        derived.depinfo_output_path(),
        Some(PathBuf::from("obj/foo.d"))
    );
    assert_eq!(derived.depinfo_anchor(), Some(PathBuf::from("obj")));
}

// ── build_preprocess_args ───────────────────────────────────

/// #1004: the key probe expands `__FILE__` the way the compile will, so a
/// root left in the expansion really is a literal the object will carry.
#[test]
fn key_probe_runs_with_the_compile_prefix_maps() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o"])).unwrap();
    let maps = vec![
        CcPrefixMap {
            from: "/w/src".to_string(),
            to: "<CC_SOURCE>".to_string(),
        },
        CcPrefixMap {
            from: "/w".to_string(),
            to: CC_ROOT_SENTINEL.to_string(),
        },
    ];
    let pp = key_preprocess_args(&parsed, &maps);
    let mut expected = build_preprocess_args(&parsed);
    expected.extend(file_prefix_map_args(&maps));
    assert_eq!(pp, expected);
    assert_eq!(
        key_preprocess_args(&parsed, &[]),
        build_preprocess_args(&parsed)
    );

    // The maps go ahead of a `--` separator, as in the real compile, or the
    // driver would read them as extra inputs.
    let separated = CcArgs::parse(&s(&["clang", "-c", "-o", "foo.o", "--", "foo.c"])).unwrap();
    let pp = key_preprocess_args(&separated, &maps);
    let separator = pp.iter().position(|a| a == "--").expect("`--` is kept");
    let first_map = pp
        .iter()
        .position(|a| a.starts_with("-ffile-prefix-map="))
        .expect("maps are passed");
    assert!(first_map < separator, "{pp:?}");
}

#[test]
fn build_preprocess_args_forces_dash_e_dash_p_and_strips_mode() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", "-O2", "-Iinc"])).unwrap();
    let pp = build_preprocess_args(&parsed);
    // -E -P prepended.
    assert_eq!(&pp[0], "-E");
    assert_eq!(&pp[1], "-P");
    // -c and -o <arg> stripped (no file redirection of pp output).
    assert!(!pp.iter().any(|a| a == "-c"));
    assert!(!pp.iter().any(|a| a == "-o"));
    assert!(!pp.iter().any(|a| a == "foo.o"));
    // Preprocessing-relevant flags kept.
    assert!(pp.iter().any(|a| a == "-O2"));
    assert!(pp.iter().any(|a| a == "-Iinc"));
    assert!(pp.iter().any(|a| a == "foo.c"));
}

#[test]
fn build_preprocess_args_strips_dep_info_flags() {
    // -MF would redirect dep-info output; -MMD/-MD/-MT are
    // irrelevant to preprocessor *content*. All stripped.
    let parsed = CcArgs::parse(&s(&[
        "cc", "-c", "foo.c", "-MMD", "-MF", "foo.d", "-MT", "foo.o",
    ]))
    .unwrap();
    let pp = build_preprocess_args(&parsed);
    for stripped in &["-MMD", "-MF", "foo.d", "-MT", "foo.o"] {
        assert!(
            !pp.iter().any(|a| a == stripped),
            "{stripped} should be stripped from preprocess args, got {pp:?}"
        );
    }
}

/// #1751: GCC treats `-g3` as `-dD` under `-E`, so the probe would print
/// every `#define` and a libc redirect macro would look like a computed
/// `asm`. Drop it from the GNU preprocess argv. A computed `asm` that is
/// actually in the expansion is still a hidden input.
#[test]
fn gnu_preprocess_argv_drops_g3_and_still_refuses_computed_asm() {
    use crate::compiler::flags::Dialect;
    let parsed = CcArgs::parse(&s(&["gcc", "-g3", "-c", "file.c"])).unwrap();
    assert_eq!(parsed.family.dialect(), Dialect::Gnu);
    assert_eq!(parsed.debug_level, Some(3));
    assert!(parsed.rest.iter().any(|arg| arg == "-g3"));
    let pp = build_preprocess_args(&parsed);
    assert!(
        !pp.iter().any(|arg| arg == "-g3"),
        "GNU preprocess argv must not contain -g3, got {pp:?}"
    );
    assert!(pp.iter().any(|arg| arg == "file.c"), "{pp:?}");
    assert_eq!(&pp[..2], &["-E".to_string(), "-P".to_string()]);
    assert_eq!(
        cc_assembler_hidden_input(b"void f() { asm((text())); }"),
        Some("asm((...))")
    );

    let dumped = CcArgs::parse(&s(&[
        "gcc", "-c", "file.c", "-g", "-g0", "-g1", "-g2", "-g3", "-dD", "-dM", "-dN", "-dI", "-dU",
    ]))
    .unwrap();
    let pp = build_preprocess_args(&dumped);
    for flag in [
        "-g", "-g0", "-g1", "-g2", "-g3", "-dD", "-dM", "-dN", "-dI", "-dU",
    ] {
        assert!(
            !pp.iter().any(|arg| arg == flag),
            "{flag} should be absent from the GNU preprocess argv, got {pp:?}"
        );
    }
    assert!(pp.iter().any(|arg| arg == "file.c"), "{pp:?}");

    let cl = CcArgs::parse(&s(&["clang-cl", "-g3", "-c", "file.c"])).unwrap();
    assert_eq!(cl.family.dialect(), Dialect::Cl);
    let cl_pp = build_preprocess_args(&cl);
    assert!(
        cl_pp.iter().any(|arg| arg == "-g3"),
        "only the GNU preprocess argv drops -g3, got {cl_pp:?}"
    );
}

#[test]
fn build_preprocess_args_uses_ep_for_clang_cl() {
    use crate::compiler::flags::Dialect;
    let cl = CcArgs::parse(&s(&["clang-cl", "-c", "a.c", "-DFOO"])).unwrap();
    assert_eq!(cl.family.dialect(), Dialect::Cl);
    let args = build_preprocess_args(&cl);
    assert_eq!(args.first().map(String::as_str), Some("/EP"));
    assert!(!args.iter().any(|a| a == "-E" || a == "-P"));
    assert!(args.iter().any(|a| a == "-DFOO"));
    assert!(args.iter().any(|a| a == "a.c"));
    assert!(!args.iter().any(|a| a == "-c"));
    let gnu = CcArgs::parse(&s(&["gcc", "-c", "a.c"])).unwrap();
    let g = build_preprocess_args(&gnu);
    assert_eq!(&g[..2], &["-E".to_string(), "-P".to_string()]);
}

#[test]
fn preprocess_dep_capture_is_complete_for_both_dialects() {
    let dep = Path::new("memo inputs.d");
    let gnu = CcArgs::parse(&s(&["gcc", "-c", "a.c"])).unwrap();
    let gnu_args = add_preprocess_dep_capture(&gnu, build_preprocess_args(&gnu), dep);
    assert!(gnu_args.windows(2).any(|args| args == ["-MD", "-MF"]));
    assert!(gnu_args.iter().any(|arg| arg == "memo inputs.d"));

    let cl = CcArgs::parse(&s(&["clang-cl", "-c", "a.c"])).unwrap();
    let cl_args = add_preprocess_dep_capture(&cl, build_preprocess_args(&cl), dep);
    assert!(
        cl_args
            .windows(2)
            .any(|args| args == ["-Xclang", "-dependency-file"])
    );
    assert!(
        cl_args
            .windows(2)
            .any(|args| args == ["-Xclang", "-sys-header-deps"]),
        "clang-cl memo dependency capture must include system headers"
    );
}

#[test]
fn preprocess_dependency_parser_handles_make_escapes_and_continuations() {
    let cwd = Path::new("work/project");
    let raw = concat!(
        "__kache_preprocess_memo: src/main.c ab/header.h include/a\\ b.h \\\r\n",
        " include/hash\\#tag.h \\\n",
        " include/cash$$value.h include/single$value.h C:\\sdk\\header.h\n",
    );
    let actual = parse_preprocess_dependencies(raw, cwd).unwrap();
    let mut expected = vec![
        PathBuf::from("C:\\sdk\\header.h"),
        cwd.join("ab/header.h"),
        cwd.join("include/a b.h"),
        cwd.join("include/cash$value.h"),
        cwd.join("include/hash#tag.h"),
        cwd.join("include/single$value.h"),
        cwd.join("src/main.c"),
    ];
    expected.sort();
    assert_eq!(actual, expected);
}

#[test]
fn cc_memo_os_bytes_preserves_distinct_values() {
    assert_ne!(
        crate::cache_key::env_os_key_bytes(OsStr::new("compiler-a")),
        crate::cache_key::env_os_key_bytes(OsStr::new("compiler-b"))
    );
}

#[test]
fn fold_cc_memo_field_changes_and_separates_hashes() {
    let mut first = blake3::Hasher::new();
    fold_cc_memo_field(&mut first, b"arg", b"one");

    let mut second = blake3::Hasher::new();
    fold_cc_memo_field(&mut second, b"arg", b"two");

    assert_ne!(first.finalize(), blake3::Hasher::new().finalize());
    assert_ne!(first.finalize(), second.finalize());
}

/// A release that records v5 memos rewrites a memo row in place when it
/// records the same key, and the row does not say which release wrote it.
/// Rows recorded before the settle and single-read rules must never answer
/// a lookup of this release, so its keys are never the v5 ones.
#[test]
fn a_memo_key_from_before_the_settle_rules_is_never_todays() {
    // The key folds the working directory and keyed variables, which other
    // tests change under this lock.
    let _lock = crate::test_support::process_state_test_lock();
    let compiler = memo_test_compiler();
    let parsed = CcArgs::parse(&[compiler, "-c".to_string(), "memo-source.c".to_string()]).unwrap();
    let today = test_memo_key(&parsed, &[], "test compiler version").unwrap();
    assert_eq!(
        today,
        test_memo_key(&parsed, &[], "test compiler version").unwrap()
    );
    let before = cc_preprocess_memo_key_as(
        b"cc-preprocess-memo-v5",
        &parsed,
        &parsed.probe_args(),
        &[],
        "test compiler version",
        None,
        &test_driver_content(&parsed),
    )
    .unwrap();
    assert_ne!(today, before);
    let content_only = cc_preprocess_memo_key_as(
        b"cc-preprocess-memo-v6",
        &parsed,
        &parsed.probe_args(),
        &[],
        "test compiler version",
        None,
        &test_driver_content(&parsed),
    )
    .unwrap();
    assert_ne!(
        today, content_only,
        "a memo storing a content-only digest must not answer the current read-set key"
    );
    let unguarded = cc_preprocess_memo_key_as(
        b"cc-preprocess-memo-v7",
        &parsed,
        &parsed.probe_args(),
        &[],
        "test compiler version",
        None,
        &test_driver_content(&parsed),
    )
    .unwrap();
    assert_ne!(
        today, unguarded,
        "an old memo has no include-resolution proof"
    );
}

#[test]
fn cc_preprocess_memo_key_is_blake3_digest() {
    let compiler = memo_test_compiler();
    let parsed = CcArgs::parse(&[compiler, "-c".to_string(), "memo-source.c".to_string()]).unwrap();
    let key = test_memo_key(&parsed, &[], "test compiler version").unwrap();

    assert_eq!(key.len(), 64);
    assert!(
        key.bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    );
}

/// [`cc_preprocess_memo_key`] through a hasher without a hash memo.
fn test_memo_key(parsed: &CcArgs, maps: &[CcPrefixMap], version: &str) -> Option<String> {
    cc_preprocess_memo_key(
        parsed,
        &parsed.probe_args(),
        maps,
        version,
        None,
        &test_driver_content(parsed),
    )
}

fn test_driver_content(parsed: &CcArgs) -> String {
    cc_toolchain_content(parsed, &[], &crate::cache_key::FileHasher::new()).unwrap()
}

/// A small file that exists, to stand for the compiler: the memo key hashes
/// the compiler's bytes, and the test binary is large.
fn memo_test_compiler() -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/mock_cc_diagnostics.sh")
        .to_string_lossy()
        .into_owned()
}

/// A store restored on another machine carries its memos there. The same
/// compiler package installs the same bytes under a new inode and change
/// time, and the memo must still answer: without it every C compile runs
/// before kache can look up the key it already holds.
#[test]
fn memo_key_follows_the_compiler_bytes_not_its_inode() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let compiler = dir.path().join("cc");
    std::fs::write(&compiler, b"compiler build 1").unwrap();
    let parsed = CcArgs::parse(&[
        compiler.to_string_lossy().into_owned(),
        "-c".to_string(),
        "memo-source.c".to_string(),
    ])
    .unwrap();
    let key = || test_memo_key(&parsed, &[], "test compiler version").unwrap();
    let installed = key();

    let staged = dir.path().join("cc.new");
    std::fs::copy(&compiler, &staged).unwrap();
    std::fs::rename(&staged, &compiler).unwrap();
    assert_eq!(installed, key(), "same bytes, new inode and change time");

    std::fs::write(&compiler, b"compiler build 2").unwrap();
    assert_ne!(installed, key(), "other bytes under the same name");
}

/// A Windows checkout is mapped under its path and its real one, which has a
/// `\\?\` prefix and is longer. The compiler and the search directories have
/// the first, so a source found under the second was not known as the source.
#[test]
fn a_mapped_name_is_first_tried_as_windows_compilers_spell_it() {
    let maps = prefix_maps_from_roots([
        (PathBuf::from(r"D:\t\w"), CC_ROOT_SENTINEL),
        (PathBuf::from(r"\\?\D:\t\w"), CC_ROOT_SENTINEL),
    ]);
    assert_eq!(maps[0].from, r"\\?\D:\t\w", "the longest is applied first");
    for file in [r"\unit.c", r"\b/sys/o.h"] {
        assert_eq!(
            cc_unmapped_path_candidates(&format!("{CC_ROOT_SENTINEL}{file}"), &maps),
            [
                PathBuf::from(format!(r"D:\t\w{file}")),
                PathBuf::from(format!(r"\\?\D:\t\w{file}")),
            ]
        );
    }
}

/// A variable that cannot reach the preprocessor must not give every
/// invocation its own memo, and one that can must still be keyed.
/// The mapped-content hash is what decides whether two checkouts share an
/// expansion, so it has to be a real digest of the mapped bytes: equal
/// where the maps make the contents equal, different otherwise, and
/// absent for a file that cannot be read.
#[test]
fn cc_mapped_content_hash_digests_the_mapped_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.h");
    let b = dir.path().join("b.h");
    std::fs::write(&a, "#define P \"/work/one/out\"\n").unwrap();
    std::fs::write(&b, "#define P \"/work/two/out\"\n").unwrap();

    let maps = vec![
        CcPrefixMap {
            from: "/work/one".to_string(),
            to: "/kache/root".to_string(),
        },
        CcPrefixMap {
            from: "/work/two".to_string(),
            to: "/kache/root".to_string(),
        },
    ];
    let hash_a = cc_mapped_content_hash(&a, &maps).unwrap();
    let hash_b = cc_mapped_content_hash(&b, &maps).unwrap();
    assert_eq!(
        hash_a.mapped.len(),
        64,
        "a blake3 digest, not a placeholder"
    );
    assert_eq!(
        hash_a.mapped, hash_b.mapped,
        "contents the maps make equal must hash equal"
    );
    // The raw digest names the bytes the mapped one was taken from.
    assert_eq!(hash_a.raw, crate::cache_key::hash_file(&a).unwrap());
    assert_eq!(hash_b.raw, crate::cache_key::hash_file(&b).unwrap());
    // The digest is of the MAPPED bytes, so it is not the raw digest.
    assert_ne!(
        hash_a.mapped, hash_a.raw,
        "mapping must actually change what is hashed"
    );
    // And two files the maps do not reconcile stay apart.
    assert_ne!(
        hash_a.mapped,
        cc_mapped_content_hash(&b, &[]).unwrap().mapped,
        "without the maps the two contents differ"
    );
    assert_eq!(
        cc_mapped_content_hash(&dir.path().join("absent.h"), &maps),
        None,
        "an unreadable input cannot be reused"
    );
}

/// A recorded name has to come back as the path this checkout uses, and
/// the memo key must not move when only the checkout root does.
#[test]
fn cc_memo_paths_map_out_and_back_across_checkouts() {
    let maps = vec![
        CcPrefixMap {
            from: "/work/clone-a".to_string(),
            to: "/kache/root".to_string(),
        },
        CcPrefixMap {
            from: "/work/clone-a/build".to_string(),
            to: "/kache/build".to_string(),
        },
    ];
    assert_eq!(
        cc_mapped_path(Path::new("/work/clone-a/src/a.h"), &maps),
        "/kache/root/src/a.h"
    );
    // The longer source wins, as it does for the expansion.
    assert_eq!(
        cc_mapped_path(Path::new("/work/clone-a/build/gen.h"), &maps),
        "/kache/build/gen.h"
    );

    let other = vec![
        CcPrefixMap {
            from: "/work/clone-b".to_string(),
            to: "/kache/root".to_string(),
        },
        CcPrefixMap {
            from: "/work/clone-b/build".to_string(),
            to: "/kache/build".to_string(),
        },
    ];
    assert_eq!(
        cc_unmapped_path_candidates("/kache/root/src/a.h", &other),
        vec![PathBuf::from("/work/clone-b/src/a.h")],
        "a name recorded in one checkout resolves into the other"
    );
    assert_eq!(
        cc_unmapped_path_candidates("/kache/build/gen.h", &other),
        vec![PathBuf::from("/work/clone-b/build/gen.h")]
    );

    // Two roots behind one sentinel: both are offered, most specific
    // first, and the caller settles it by content.
    let shared = vec![
        CcPrefixMap {
            from: "/work/one".to_string(),
            to: "/kache/root".to_string(),
        },
        CcPrefixMap {
            from: "/elsewhere/two".to_string(),
            to: "/kache/root".to_string(),
        },
    ];
    assert_eq!(
        cc_unmapped_path_candidates("/kache/root/h.h", &shared),
        vec![
            PathBuf::from("/work/one/h.h"),
            PathBuf::from("/elsewhere/two/h.h")
        ]
    );

    // An unmapped absolute path is its own answer; a relative name that
    // matches no sentinel has none. Absoluteness is what the host says it
    // is, so the path has to be spelled for the host.
    let system_header = if cfg!(windows) {
        r"C:\Program Files\sdk\stdio.h"
    } else {
        "/usr/include/stdio.h"
    };
    assert!(Path::new(system_header).is_absolute());
    assert_eq!(
        cc_unmapped_path_candidates(system_header, &other),
        vec![PathBuf::from(system_header)]
    );
    assert!(cc_unmapped_path_candidates("relative/h.h", &other).is_empty());

    // A half-empty map contributes nothing. Either side empty and the
    // inverse is meaningless: an empty target matches every name and
    // would graft the source onto all of them, an empty source would
    // strip the name down to a relative path. Both must be dropped, so
    // the filter needs both conditions.
    let half_empty = vec![
        CcPrefixMap {
            from: "/work/one".to_string(),
            to: String::new(),
        },
        CcPrefixMap {
            from: String::new(),
            to: "/kache/root".to_string(),
        },
    ];
    // Neither half-empty map may contribute. The sentinel spelling is not
    // absolute on Windows, so assert the shared property: no candidate
    // ever comes from a map with an empty side.
    assert!(
        !cc_unmapped_path_candidates("/kache/root/h.h", &half_empty)
            .iter()
            .any(|candidate| candidate.starts_with("/work/one")),
        "an empty target must not graft its source onto every name"
    );
    assert!(
        cc_unmapped_path_candidates("relative/h.h", &half_empty).is_empty(),
        "an empty source must not strip a name down to a relative path"
    );
}

/// Two grammars compile `src/parser.c` with the same flags from crate
/// directories that map to the same sentinel; only the bytes tell them
/// apart, and the memo key must too.
#[test]
fn cc_preprocess_memo_key_follows_the_source_content() {
    let _lock = crate::test_support::process_state_test_lock();
    let compiler = memo_test_compiler();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("parser.c");
    let parsed = CcArgs::parse(&[
        compiler,
        "-c".to_string(),
        source.to_string_lossy().into_owned(),
    ])
    .unwrap();
    let key = || test_memo_key(&parsed, &[], "test compiler version").unwrap();
    std::fs::write(&source, "int grammar = 1;\n").unwrap();
    let one = key();
    assert_eq!(one, key(), "the same bytes key the same");
    std::fs::write(&source, "int grammar = 2;\n").unwrap();
    assert_ne!(one, key(), "different bytes must not share a memo");
    std::fs::remove_file(&source).unwrap();
    let missing = key();
    assert_ne!(missing, one);
    assert_eq!(missing, key(), "an unreadable source still keys, stably");
}

/// The bulk skip to candidate bytes must map exactly what the byte loop
/// mapped: prefixes at the start, adjacent, at the end, and absent.
#[test]
fn apply_cc_prefix_maps_to_bytes_skips_without_missing_a_prefix() {
    let maps = vec![
        CcPrefixMap {
            from: "/work/one".to_string(),
            to: "/kache/root".to_string(),
        },
        CcPrefixMap {
            from: "/work/one/out".to_string(),
            to: "/kache/out".to_string(),
        },
    ];
    let cases: [(&[u8], &[u8]); 5] = [
        (b"/work/one/a.h", b"/kache/root/a.h"),
        (
            b"x /work/one/out/y /work/one",
            b"x /kache/out/y /kache/root",
        ),
        (b"no maps here / at all", b"no maps here / at all"),
        (b"", b""),
        (b"//work/one//work/one", b"//kache/root//kache/root"),
    ];
    for (input, expected) in cases {
        assert_eq!(
            apply_cc_prefix_maps_to_bytes(input.to_vec(), &maps),
            expected.to_vec(),
            "{}",
            String::from_utf8_lossy(input)
        );
    }
    assert_eq!(
        apply_cc_prefix_maps_to_bytes(b"/work/one".to_vec(), &[]),
        b"/work/one".to_vec(),
        "no maps, no change"
    );
}

#[test]
fn cc_preprocess_memo_key_ignores_only_volatile_environment() {
    let compiler = memo_test_compiler();
    let parsed = CcArgs::parse(&[compiler, "-c".to_string(), "memo-source.c".to_string()]).unwrap();
    let baseline = test_memo_key(&parsed, &[], "test compiler version").unwrap();
    let key = |name: &str, value: &str| {
        let mut invocation = parsed.clone();
        invocation.invocation_env.set(name, value);
        test_memo_key(&invocation, &[], "test compiler version").unwrap()
    };
    for (name, value) in [
        ("_", "/usr/bin/whatever"),
        ("OLDPWD", "/somewhere/else"),
        ("SHLVL", "9"),
        ("CARGO_MAKEFLAGS", "-j --jobserver-fds=7,9"),
        ("NUM_JOBS", "13"),
        ("KACHE_CACHE_DIR", "/tmp/some-other-cache"),
        // CI runners mint these per run; a memo keyed on them never hits.
        ("GITHUB_RUN_ID", "1234567890"),
        (
            "GITHUB_ENV",
            "/home/runner/work/_temp/_runner_file_commands/set_env_9a2b",
        ),
        ("ACTIONS_RUNTIME_TOKEN", "eyJ.secret"),
        ("INVOCATION_ID", "7f9d3c"),
        // Cargo `links` metadata for build scripts, spelled like an
        // include variable; the compile sees it only as argv.
        ("DEP_OPENSSL_INCLUDE", "/usr/include"),
        ("DEP_Z_INCLUDE", "/t/debug/build/libz-sys-1/out/include"),
    ] {
        assert_eq!(
            key(name, value),
            baseline,
            "{name} cannot change an expansion and must not change the memo key"
        );
    }

    for (name, value) in [
        ("CPATH", "/opt/extra/include"),
        ("SDKROOT", "/opt/sdk"),
        ("LC_ALL", "C"),
        ("VENDOR_INCLUDE_DIR", "/opt/vendor/include"),
        ("MY_SYSROOT", "/opt/sysroot"),
        ("CFLAGS", "-DEXTRA"),
    ] {
        let changed = key(name, value);
        assert_ne!(
            changed, baseline,
            "{name} can change which headers are found or how they expand and must be keyed"
        );
    }
}

#[test]
fn cc_prefix_maps_empty_for_clang_cl() {
    let cwd = std::path::Path::new("/work/proj");
    let cl = CcArgs::parse(&s(&["clang-cl", "-c", "/work/proj/a.c"])).unwrap();
    assert!(cc_prefix_maps_cfg(&cl, cwd, None, None, &[]).is_empty());
    let gnu = CcArgs::parse(&s(&["gcc", "-c", "/work/proj/a.c"])).unwrap();
    assert!(!cc_prefix_maps_cfg(&gnu, cwd, None, None, &[]).is_empty());
}

/// #299 ("Firefox fails to build sandbox on Windows"): a clang-cl
/// invocation must reach the real compiler with the EXACT argv kache was
/// given — zero injected flags. clang-cl rejects `-ffile-prefix-map` as
/// an unknown argument, so injecting it makes any `-Werror` compile fail.
/// Firefox's `configure` detects `-ffile-reproducible` with a `-Werror`
/// probe run through the compiler wrapper; an injected `-ffile-prefix-map`
/// turned that probe into an error, so `-ffile-reproducible` was reported
/// unsupported and dropped. Without it, `__FILE__` kept mozbuild's
/// forward slashes and chromium's `base\location.cc` `static_assert`
/// failed. clang-cl gets empty prefix maps (#295), so the composed argv
/// (what `execute` spawns) must be byte-identical to the original `rest`.
#[test]
fn clang_cl_invocation_injects_no_flags_issue_299() {
    let cwd = std::path::Path::new("/work/proj");
    let cl = CcArgs::parse(&s(&[
        "clang-cl",
        "-Werror",
        "-ffile-reproducible",
        "-c",
        "/work/proj/a.c",
        "-Foa.obj",
    ]))
    .unwrap();
    let maps = cc_prefix_maps_cfg(&cl, cwd, None, None, &[]);
    assert!(
        maps.is_empty(),
        "clang-cl must get no prefix maps (#295/#299)"
    );
    let composed = compose_cc_args(&cl.rest, file_prefix_map_args(&maps));
    assert_eq!(
        composed, cl.rest,
        "kache must inject nothing into a clang-cl argv, or it poisons \
             `-Werror` compiles/probes (#299); got {composed:?}"
    );
}

/// #300: cc-rs emits `--` before the source on clang-cl, and the
/// clang/clang-cl driver treats everything after `--` as an input
/// file. Appended `-ffile-prefix-map` flags must therefore be spliced
/// in *before* the separator, or the driver counts them as extra
/// source files and fails with "cannot specify '-Fo…' when compiling
/// multiple source files".
#[test]
fn compose_cc_args_splices_appended_flags_before_double_dash() {
    let rest = s(&["-c", "-Fofoo.o", "--", "windows.c"]);
    let appended = s(&["-ffile-prefix-map=/a=<CC_ROOT>"]);
    let out = compose_cc_args(&rest, appended);
    assert_eq!(
        out,
        s(&[
            "-c",
            "-Fofoo.o",
            "-ffile-prefix-map=/a=<CC_ROOT>",
            "--",
            "windows.c"
        ]),
        "appended flags must land before `--`, not after"
    );
}

#[test]
fn compose_cc_args_appends_at_end_without_double_dash() {
    let rest = s(&["-c", "foo.c"]);
    let appended = s(&["-ffile-prefix-map=/a=<CC_ROOT>"]);
    let out = compose_cc_args(&rest, appended);
    assert_eq!(out, s(&["-c", "foo.c", "-ffile-prefix-map=/a=<CC_ROOT>"]));
}

#[test]
fn compose_cc_args_is_identity_when_nothing_appended() {
    let rest = s(&["-c", "-Fofoo.o", "--", "windows.c"]);
    assert_eq!(compose_cc_args(&rest, Vec::new()), rest);
}

#[test]
fn compose_cc_args_splices_before_the_first_double_dash() {
    // Only the first bare `--` is the end-of-options marker; a later
    // `--` is an input. Splicing before the first keeps the injected
    // flags as options regardless of any trailing `--`.
    let rest = s(&["-c", "--", "a.c", "--", "b.c"]);
    let out = compose_cc_args(&rest, s(&["-ffile-prefix-map=/a=<CC_ROOT>"]));
    assert_eq!(
        out,
        s(&[
            "-c",
            "-ffile-prefix-map=/a=<CC_ROOT>",
            "--",
            "a.c",
            "--",
            "b.c"
        ])
    );
}

#[test]
fn compose_cc_args_handles_double_dash_as_first_token() {
    let rest = s(&["--", "a.c"]);
    let out = compose_cc_args(&rest, s(&["-ffile-prefix-map=/a=<CC_ROOT>"]));
    assert_eq!(out, s(&["-ffile-prefix-map=/a=<CC_ROOT>", "--", "a.c"]));
}

#[cfg(unix)]
#[test]
fn preprocess_hash_bails_on_empty_stdout() {
    // An empty stdout from a driver that ignores its arguments is
    // insufficient to prove that the translation unit is empty.
    let parsed = CcArgs::parse(&s(&["true", "-c", "a.c"])).unwrap();
    let err =
        preprocess_hash(&parsed, &[], &crate::cache_key::FileHasher::new(), false).unwrap_err();
    assert!(err.to_string().contains("no output"), "got: {err}");
}

#[cfg(unix)]
#[test]
fn empty_expansion_requires_gnu_flags_and_a_captured_read_set() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().canonicalize().unwrap();
    fs::write(cwd.join("unit.c"), "/* empty */\n").unwrap();
    let env = InvocationEnv::from_parts(
        [("PATH", "/usr/bin:/bin")],
        Some(cwd.clone()),
        None,
        cwd.clone(),
    );
    let hasher = crate::cache_key::FileHasher::new_for(&env);

    for (program, capture) in [("cc", false), ("clang-cl", true)] {
        let driver = cwd.join(program);
        kache_fs::testutil::write_executable(
            &driver,
            r#"#!/bin/sh
while [ "$#" -gt 0 ]; do
    case "$1" in
        -dependency-file)
            shift
            shift
            printf '__kache_preprocess_memo: unit.c\n' > "$1"
            ;;
        -o)
            shift
            : > "$1"
            ;;
    esac
    shift
done
"#,
        );
        let parsed =
            CcArgs::parse_for(&s(&[driver.to_str().unwrap(), "-c", "unit.c"]), &env).unwrap();
        let error = preprocess_hash(&parsed, &[], &hasher, capture).unwrap_err();
        assert!(
            error.to_string().contains("no output"),
            "{program}: {error}"
        );
    }
}

#[cfg(unix)]
#[test]
fn empty_gnu_expansion_requires_a_successful_probe_and_empty_output_file() {
    use std::os::unix::process::ExitStatusExt;

    let parsed = CcArgs::parse(&s(&["cc", "-c", "a.c"])).unwrap();
    for (status, content, confirmed) in [
        (0, Some(&b""[..]), true),
        (0, Some(&b"int x;"[..]), false),
        (0, None, false),
        (1 << 8, Some(&b""[..]), false),
    ] {
        let result = confirms_empty_gnu_expansion(&parsed, &[], |args| {
            assert_eq!(&args[..3], &["-E", "-P", "a.c"]);
            assert_eq!(args[3], "-o");
            if let Some(content) = content {
                std::fs::write(&args[4], content)?;
            }
            Ok(std::process::Output {
                status: std::process::ExitStatus::from_raw(status),
                stdout: Vec::new(),
                stderr: Vec::new(),
            })
        })
        .unwrap();
        assert_eq!(result, confirmed);
    }
}

#[test]
fn execute_returns_error_when_compiler_binary_missing() {
    let compiler = CcCompiler::new();
    let parsed = compiler
        .parse(&["this-binary-does-not-exist-pls-fail-1234567890".to_string()])
        .unwrap();
    let result = compiler.execute(&parsed);
    assert!(
        result.is_err(),
        "execute() must return Err when the compiler binary can't be spawned"
    );
}

/// #1004 through the real preprocessor. With the compile's maps on the
/// probe, `__FILE__` stays portable and memoizable, while a `-D` checkout
/// path binds the key to its checkout and is never memoized.
#[cfg(unix)]
#[test]
fn real_probe_separates_file_macro_from_literal_roots() {
    // Tests that swap PATH or SDKROOT hold this lock; the macOS `cc` shim
    // exits 72 if it runs while one of them is mid-change.
    let _lock = crate::test_support::process_state_test_lock();
    let probe = |with_literal: bool| {
        let tree = tempfile::TempDir::new().unwrap();
        let root = tree.path().canonicalize().unwrap();
        let src = root.join("src");
        std::fs::create_dir_all(&src).unwrap();
        let source = src.join("x.c");
        std::fs::write(
            &source,
            "const char *f(void) { return __FILE__; }\n\
                 #ifdef DATA\nconst char *d(void) { return DATA; }\n#endif\n",
        )
        .unwrap();
        let mut args = vec![
            "cc".to_string(),
            "-c".to_string(),
            source.to_string_lossy().into_owned(),
            "-o".to_string(),
            root.join("x.o").to_string_lossy().into_owned(),
        ];
        if with_literal {
            args.push(format!("-DDATA=\"{}/data\"", root.display()));
        }
        let parsed = CcArgs::parse(&args).unwrap();
        let maps = cc_prefix_maps_for(&parsed, &root);
        let hasher = crate::cache_key::FileHasher::persistent(&root.join("idx.sqlite"));
        let hashed = preprocess_hash(&parsed, &maps, &hasher, true).unwrap();
        (tree, hashed)
    };

    let (_a, portable_a) = probe(false);
    let (_b, portable_b) = probe(false);
    assert!(!portable_a.path_bound && !portable_b.path_bound);
    assert_eq!(
        portable_a.hash, portable_b.hash,
        "__FILE__ must stay portable"
    );
    assert!(
        portable_a
            .fingerprints
            .as_ref()
            .is_some_and(|inputs| !inputs.is_empty()),
        "dependency capture still works with the maps on the probe"
    );

    let (_c, literal_a) = probe(true);
    let (_d, literal_b) = probe(true);
    assert!(literal_a.path_bound && literal_b.path_bound);
    assert_ne!(literal_a.hash, literal_b.hash);
    // Memoised with the path-bound flag: the read-set digest is portable
    // and the key folds the reading checkout's roots, so another checkout
    // taking this memo misses rather than sharing the object.
    assert!(
        literal_a
            .fingerprints
            .as_ref()
            .is_some_and(|inputs| !inputs.is_empty()),
        "the read set is recorded, flagged path-bound"
    );
}

#[test]
fn cc_prefix_maps_derive_common_source_and_build_root() {
    let root = tempfile::TempDir::new().unwrap();
    let src_dir = root.path().join("dom/canvas");
    let obj_dir = root.path().join("obj-kache-bench/dom/canvas");
    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::create_dir_all(&obj_dir).unwrap();
    let source = src_dir.join("Unified_cpp_dom_canvas3.cpp");
    std::fs::write(&source, "int x;\n").unwrap();

    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-o",
        "Unified_cpp_dom_canvas3.o",
    ]))
    .unwrap();

    let maps = cc_prefix_maps_for(&parsed, &obj_dir);
    let canonical_root = root
        .path()
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .to_string();
    assert!(
        maps.iter()
            .any(|m| m.from == canonical_root && m.to == CC_ROOT_SENTINEL),
        "expected common root map in {maps:?}"
    );

    let flags = file_prefix_map_args(&maps);
    assert!(
        flags
            .iter()
            .any(|f| f == &format!("-ffile-prefix-map={canonical_root}={CC_ROOT_SENTINEL}")),
        "execute should inject the common-root prefix map, got {flags:?}"
    );
}

#[test]
fn cc_prefix_maps_fall_back_to_distinct_roots_without_common_project_root() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "/opt/kache-src/foo.c", "-o", "foo.o"])).unwrap();
    let maps = cc_prefix_maps_for(&parsed, Path::new("/tmp/kache-build"));

    assert!(
        maps.iter().any(|m| m.to == CC_BUILD_SENTINEL),
        "missing build root map: {maps:?}"
    );
    assert!(
        maps.iter().any(|m| m.to == CC_SOURCE_SENTINEL),
        "missing source root map: {maps:?}"
    );
}

#[test]
fn cc_prefix_maps_keep_shallow_in_tree_relocated_builds_stable() {
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        "/tmp/kache-relocated/src/foo.c",
        "-o",
        "build/foo.o",
    ]))
    .unwrap();
    let maps = cc_prefix_maps_for(&parsed, Path::new("/tmp/kache-relocated"));

    assert!(
        // Compare via `Path` so the separator the platform normalised the
        // build dir to (e.g. `\tmp\kache-relocated` on Windows) still
        // matches the `/`-form fixture.
        maps.iter()
            .any(|m| Path::new(&m.from) == Path::new("/tmp/kache-relocated")
                && m.to == CC_ROOT_SENTINEL),
        "in-tree shallow relocations should use the same root sentinel, got {maps:?}"
    );
}

#[test]
fn cc_prefix_maps_accept_generated_tempdir_common_root() {
    let dir = tempfile::tempdir().unwrap();
    let temp = dir.path().join("client/deep/temp");
    let project = temp.join("project");
    let cwd = project.join("obj");
    let source_parent = project.join("src");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir(&source_parent).unwrap();
    assert!(
        stable_cc_common_root_for(&project, &cwd, &source_parent, &temp),
        "generated temp project roots should be stable common roots"
    );
    assert!(
        !stable_cc_common_root_for(&temp, &cwd, &source_parent, &temp),
        "the temp directory itself is too broad to use as a common root"
    );
    assert!(stable_cc_common_root_for(
        &temp,
        &temp,
        &source_parent,
        &temp
    ));
    assert!(stable_cc_common_root_for(&temp, &cwd, &temp, &temp));
}

#[test]
fn cc_prefix_map_targets_are_absolute_distinct_and_carry_no_sentinel() {
    // #485: cc -ffile-prefix-map targets must be absolute, profiler-resolvable
    // paths (no angle-bracket sentinels), and distinct so they never collide
    // in the hashed target set or the byte substitution.
    let all = [
        CC_ROOT_SENTINEL,
        CC_BUILD_SENTINEL,
        CC_SOURCE_SENTINEL,
        CC_BASE_SENTINEL,
        CC_SDKROOT_SENTINEL,
        CC_RESOURCE_DIR_SENTINEL,
    ];
    for c in all {
        assert!(c.starts_with('/'), "cc target must be absolute: {c}");
        assert!(
            !c.contains('<') && !c.contains('>'),
            "cc target must not be an angle-bracket sentinel: {c}"
        );
    }
    let uniq: std::collections::HashSet<_> = all.iter().collect();
    assert_eq!(uniq.len(), all.len(), "cc targets must be distinct");
    // CC_BUILD is the resolvable cwd spelling on Linux (Bazel trick).
    #[cfg(target_os = "linux")]
    assert_eq!(CC_BUILD_SENTINEL, "/proc/self/cwd");
    #[cfg(not(target_os = "linux"))]
    assert_eq!(CC_BUILD_SENTINEL, "/kache/cc-build");
}

#[test]
fn apply_cc_prefix_maps_does_not_chain_through_targets() {
    // Regression (codex review): a target written by one map must NOT be
    // re-matched by a later map's source. Pathological inputs exercise the
    // class the old sequential replace was vulnerable to.
    let maps = vec![
        CcPrefixMap {
            from: "/work/build".to_string(),
            to: "/proc/self/cwd".to_string(),
        },
        CcPrefixMap {
            from: "/proc/self".to_string(),
            to: "/kache/base-dir".to_string(),
        },
    ];
    let out = apply_cc_prefix_maps_to_bytes(b"X=/work/build/foo.c".to_vec(), &maps);
    assert_eq!(
        String::from_utf8_lossy(&out),
        "X=/proc/self/cwd/foo.c",
        "the /proc/self map must not rewrite the /proc/self/cwd just emitted"
    );
}

fn clone_root_maps(clone: &str) -> Vec<CcPrefixMap> {
    vec![CcPrefixMap {
        from: format!("/Users/me/work/{clone}"),
        to: CC_ROOT_SENTINEL.to_string(),
    }]
}

/// #1004: a root still spelled out after the probe (a `-D` value, a string
/// in a generated header) lands in the object verbatim, so two checkouts
/// must not share the key. The same checkout still does.
#[test]
fn expansion_with_a_literal_root_binds_the_key_to_the_checkout() {
    let expansion = |clone: &str| {
        format!(r#"const char *d(void) {{ return "/Users/me/work/{clone}/data"; }}"#).into_bytes()
    };
    let a = hash_cc_expansion(expansion("clone-a"), &clone_root_maps("clone-a"));
    let b = hash_cc_expansion(expansion("clone-b"), &clone_root_maps("clone-b"));
    assert!(a.path_bound && b.path_bound);
    assert_ne!(a.hash, b.hash, "another checkout must not share the key");
    assert_eq!(
        a,
        hash_cc_expansion(expansion("clone-a"), &clone_root_maps("clone-a")),
        "the same checkout keeps its key"
    );
}

/// A bound key skips the object scan, so it must separate checkouts even
/// when the expansion names only a root they share. Here both expansions
/// spell the same configured base dir and are byte-identical.
#[test]
fn bound_expansion_folds_every_root_not_only_the_one_it_names() {
    let maps = |clone: &str| {
        let mut maps = clone_root_maps(clone);
        maps.push(CcPrefixMap {
            from: "/opt/shared".to_string(),
            to: "/kache/base-dir-0".to_string(),
        });
        maps
    };
    let expansion = br#"const char *s = "/opt/shared/data";"#.to_vec();
    let a = hash_cc_expansion(expansion.clone(), &maps("clone-a"));
    let b = hash_cc_expansion(expansion, &maps("clone-b"));
    assert!(a.path_bound && b.path_bound);
    assert_ne!(a.hash, b.hash);
}

/// The probe runs with the compile's maps, so `__FILE__` arrives as the
/// sentinel. Such an expansion stays portable and hashes as it always did.
#[test]
fn expansion_without_raw_roots_stays_portable() {
    let expansion = format!(r#"const char *f = "{CC_ROOT_SENTINEL}/src/x.c";"#).into_bytes();
    let a = hash_cc_expansion(expansion.clone(), &clone_root_maps("clone-a"));
    let b = hash_cc_expansion(expansion.clone(), &clone_root_maps("clone-b"));
    assert!(!a.path_bound);
    assert_eq!(a, b);
    assert_eq!(a.hash, blake3::hash(&expansion).to_hex().to_string());
}

/// #1004 safety net: a raw root in an object stored under a portable key
/// would reach every checkout. Only a checkout-bound key may hold one.
#[test]
fn store_gate_keeps_raw_roots_out_of_portable_keys() {
    let never = || -> Option<std::io::Result<bool>> { panic!("scanned without a need") };
    assert_eq!(cc_unsafe_to_store(true, false, never), None);
    assert_eq!(cc_unsafe_to_store(false, true, never), None);
    let no_object = cc_unsafe_to_store(false, false, || None).unwrap();
    assert!(no_object.contains("no object"), "{no_object}");
    assert_eq!(cc_unsafe_to_store(false, false, || Some(Ok(false))), None);
    let embeds = cc_unsafe_to_store(false, false, || Some(Ok(true))).unwrap();
    assert!(embeds.contains("embeds a checkout root"), "{embeds}");
    let unreadable =
        cc_unsafe_to_store(false, false, || Some(Err(std::io::Error::other("gone")))).unwrap();
    assert!(
        unreadable.contains("could not be read") && unreadable.contains("gone"),
        "{unreadable}"
    );
}

#[test]
fn object_root_check_reads_the_object() {
    let dir = tempfile::tempdir().unwrap();
    let maps = clone_root_maps("clone-a");
    let dirty = dir.path().join("dirty.o");
    std::fs::write(&dirty, b"\x7fELF\0/Users/me/work/clone-a/data\0").unwrap();
    let clean = dir.path().join("clean.o");
    std::fs::write(&clean, format!("\x7fELF\0{CC_ROOT_SENTINEL}/data\0")).unwrap();
    assert!(cc_object_embeds_mapped_root(&dirty, &maps).unwrap());
    assert!(!cc_object_embeds_mapped_root(&clean, &maps).unwrap());
    assert!(cc_object_embeds_mapped_root(&dir.path().join("missing.o"), &maps).is_err());
}

/// #1015: files the assembler reads never reach a depfile, so a TU that
/// reads one, or defines a macro that could build such a directive, must
/// not be cached. Look-alikes must not cost C++ TUs.
#[test]
fn assembler_file_reads_and_macros_are_refused() {
    let found = |text: &str| cc_assembler_hidden_input(text.as_bytes());
    assert_eq!(found(".incbin \"payload.bin\"\n"), Some(".incbin"));
    assert_eq!(found("\t.INCBIN\t\"payload.bin\""), Some(".incbin"));
    assert_eq!(
        found(r#"__asm__(".incbin \"payload.bin\"\n");"#),
        Some(".incbin")
    );
    assert_eq!(found(".macro blob f\n.incbin \\f\n.endm"), Some(".incbin"));
    assert_eq!(found(".include \"macros.s\""), Some(".include"));
    assert_eq!(found(".include\"macros.s\""), Some(".include"));
    // The assembler skips a comment before the operand.
    assert_eq!(
        found(r#"__asm__(".incbin/**/\"p.bin\"\n");"#),
        Some(".incbin")
    );

    assert_eq!(found("opts.include(\"x\");"), None);
    assert_eq!(found("cfg.include = \"x\";"), None);
    assert_eq!(found(".includes \"x\""), None);
    assert_eq!(found(".incbin_data \"x\""), None);
    assert_eq!(found("int x = 1;"), None);
    assert_eq!(found("end.incbin"), None, "no operand");

    // Macro facilities can assemble a file directive from arguments.
    assert_eq!(
        found(".macro emit op, file\n.\\op \"\\file\"\n.endm\nemit incbin, p.bin"),
        Some(".macro")
    );
    assert_eq!(
        found(".irp op, incbin\n.\\op \"p.bin\"\n.endr"),
        Some(".irp")
    );
    assert_eq!(found("\t.IRPC c, ab\n.endr"), Some(".irpc"));
    assert_eq!(found(r#"__asm__(".macro emit\n.endm\n");"#), Some(".macro"));
    assert_eq!(found(".macros x"), None);
    assert_eq!(found("cfg.macro(x);"), None);

    // `.rept` bodies take `\()`, which splits a directive name in two.
    assert_eq!(
        found(".rept 1\n.inc\\()bin \"p.bin\"\n.endr"),
        Some(".rept")
    );

    // Openers have spellings the list above lacks, but every body needs its
    // closing directive: `.irep` is GNU as for `.irp`, `.rep` is `.rept`,
    // and a count may follow the name with no blank.
    assert_eq!(
        found(".irep op,incbin\n.\\op \"p.bin\"\n.endr"),
        Some(".endr")
    );
    for opener in [
        ".IREPC c,ab",
        ".irp\"op\",x",
        ".rept(1)",
        ".rept-1+2",
        ".rep~-2",
        ".REP!0",
    ] {
        assert_eq!(
            found(&format!("{opener}\n.endr")),
            Some(".endr"),
            "{opener}"
        );
    }
    assert_eq!(
        found(".rep(1)\n.rep(1)\n.inc\\\\()()bin \"p.bin\"\n.endr\n.endr"),
        Some(".endr")
    );
    assert_eq!(found(".macro\"emit\"\n.endmacro"), Some(".endmacro"));
    assert_eq!(found(".endm"), Some(".endm"));
    // The opener may come from another file; the body still closes here.
    assert_eq!(found("OPEN\\()bin \"p.bin\"\n.ENDR"), Some(".endr"));
    assert_eq!(found(".endrx"), None);

    // Outside a body the assembler rejects `\()`, so it is not refused on
    // its own: libstdc++'s <regex> scanner spells it.
    assert_eq!(found(".inc\\()bin \"p.bin\""), None);
    assert_eq!(found(r#"const char* s = ".[\\()*+?{|^$";"#), None);
    // zstd's sequence fields and comments.
    assert_eq!(found("outSeqs[i].rep = 0;"), None);
    assert_eq!(found(" * ZSTD_Sequence.rep is effectively unused."), None);
    assert_eq!(found(".altmacro\n"), Some(".altmacro"));
    assert_eq!(found(".altmacro_x"), None);

    // The compiler joins and decodes C strings after preprocessing.
    assert_eq!(
        found(r#"__asm__(".inc" "bin \"p.bin\"");"#),
        Some(".incbin")
    );
    assert_eq!(
        found(r#"__asm__(".inc\x62in \"p.bin\"");"#),
        Some(".incbin")
    );
    assert_eq!(found("void f() { asm((text())); }"), Some("asm((...))"));
}

/// The compile-first path scans each file as written, before the
/// preprocessor joins a line that ends in a backslash to the next one.
#[test]
fn raw_scan_reads_continued_lines_both_ways() {
    let found = |text: &str| cc_raw_assembler_hidden_input(text.as_bytes());
    assert_eq!(found(".inc\\\nbin \"p.bin\""), Some(".incbin"));
    assert_eq!(found(".inc\\ \t\r\nbin \"p.bin\""), Some(".incbin"));
    assert_eq!(found(".rep(1)\n.end\\\nr"), Some(".endr"));
    assert_eq!(
        found("__asm__(\".inc\\\nbin \\\"p.bin\\\"\");"),
        Some(".incbin")
    );
    // A plain `.s` file is not preprocessed: `.endr` closes a body there.
    assert_eq!(found(".endr\\\nx"), Some(".endr"));
    assert_eq!(found("#define F(x) \\\n  ((x) + 1)\n"), None);

    let join = |text: &str| cc_join_continued_lines(text.as_bytes()).map(String::from_utf8);
    assert_eq!(join("a\\\nb\\ \t\r\nc\\\\\nd"), Some(Ok("abc\\d".into())));
    assert_eq!(join(r"a\b \ c\"), None);
    assert_eq!(join("a\\ \rb"), None);
}

/// C23 delimited escapes survive `-E` as written, so only the string
/// reader can see that `\x{2e}incbin` is `.incbin`.
#[cfg(unix)]
#[test]
fn real_probe_refuses_a_directive_behind_a_delimited_escape() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::TempDir::new().unwrap();
    let source = dir.path().join("delimited.c");
    std::fs::write(
        &source,
        "__asm__(\"\\x{2e}incbin \\\"payload.bin\\\"\\n\");\n",
    )
    .unwrap();
    let parsed = CcArgs::parse(&s(&["cc", "-c", source.to_str().unwrap(), "-o", "out.o"])).unwrap();
    let refused = preprocess_hash(&parsed, &[], &crate::cache_key::FileHasher::new(), false)
        .unwrap_err()
        .to_string();
    assert!(refused.contains(".incbin"), "{refused}");
}

#[test]
fn assembler_scan_handles_each_possible_marker_on_its_own() {
    let escaped = br#""\x2e" "incbin \"payload\"""#;
    for scan in [cc_assembler_hidden_input, cc_raw_assembler_hidden_input] {
        assert_eq!(scan(b"int value;"), None);
        assert_eq!(scan(b".endm"), Some(".endm"));
        assert_eq!(scan(escaped), Some(".incbin"));
    }
    let computed = b"__asm__(expression);";
    assert_eq!(cc_assembler_hidden_input(computed), Some("asm((...))"));
    assert_eq!(cc_raw_assembler_hidden_input(computed), None);
}

/// #1015: an `asm` string hides a directive from a plain text search when
/// it is split across literals or spelled with escapes. Read it the way
/// the compiler does, without letting quotes in other tokens desync it.
#[test]
fn string_literals_are_read_as_the_compiler_reads_them() {
    let text = |src: &str| String::from_utf8(cc_string_literals(src.as_bytes()).text).unwrap();
    assert_eq!(text(r#"x(".inc" "bin \"p\"");"#), "\n.incbin \"p\"");
    assert_eq!(text(r#"".inc\x62in""#), "\n.incbin");
    assert_eq!(text(r#"".inc\142in""#), "\n.incbin");
    assert_eq!(text(r#"".incbin""#), "\n.incbin");
    assert_eq!(text(r#"".inc\U00000062in""#), "\n.incbin");
    assert_eq!(text(r#""a\tb\nc\rd\\e\"""#), "\na\tb\nc d\\e\"");
    assert_eq!(text(r#"u8".in" L"cbin""#), "\n.incbin");
    assert_eq!(text(r#"R"x(.inc\x62in ")x""#), "\n.inc\\x62in \"");
    // A raw delimiter has at most 16 characters and no blank, backslash,
    // parenthesis or quote. Otherwise `R` is a word and a plain string follows.
    assert_eq!(text("R\"abc"), "\nabc");
    assert_eq!(text(r#"R"0123456789abcdef(x)0123456789abcdef""#), "\nx");
    assert_eq!(
        text(r#"R"0123456789abcdefg(x)0123456789abcdefg""#),
        "\n0123456789abcdefg(x)0123456789abcdefg"
    );
    assert_eq!(text(r#"R"a b(x)a b""#), "\na b(x)a b");
    assert_eq!(text(r#"R"a\b(x)a\b""#), "\na (x)a ");
    assert_eq!(text(r#"R"a)(x)a)""#), "\na)(x)a)");
    // A named escape can spell any letter; it is flagged, not decoded.
    let named = cc_string_literals(br#"__asm__(".inc\N{LATIN SMALL LETTER B}in \"p\"");"#);
    assert!(named.named_escape);
    assert_eq!(String::from_utf8(named.text).unwrap(), "\n.incin \"p\"");
    assert!(!cc_string_literals(br#"s = "\\N{x}";"#).named_escape);
    assert!(!cc_string_literals(br#"s = "\N";"#).named_escape);
    assert_eq!(
        cc_assembler_hidden_input(br#"__asm__(".inc\N{LATIN SMALL LETTER B}in \"p\"");"#),
        Some(r"\N{...}")
    );
    assert_eq!(text("\"cut\nx = \"ok\""), "\ncut\nok");
    // Literals separated by code are separate runs.
    assert_eq!(text(r#"f(".inc"); g("bin");"#), "\n.inc\nbin");
    // A quote in a character literal or a number does not open a string.
    assert_eq!(text(r#"char q = '"'; int n = 1'000; s = "ok";"#), "\nok");
    assert_eq!(text(r#"c = '\''; w = L'a'; s = "ok";"#), "\nok");

    // C23 and C++23 delimited escapes.
    assert_eq!(text(r#"".inc\x{62}in""#), "\n.incbin");
    assert_eq!(text(r#"".inc\o{142}in""#), "\n.incbin");
    assert_eq!(text(r#"".inc\u{62}in""#), "\n.incbin");
    assert_eq!(text(r#"".inc\x{62in""#), "\n.incbin", "no closing brace");
    assert_eq!(text(r#""\o""#), "\no");
    assert_eq!(
        cc_assembler_hidden_input(br#"__asm__("\x{2e}incbin \"p\"");"#),
        Some(".incbin")
    );

    // A comment is a blank: literals around it join, and a quote inside
    // it does not open a string. Division is not a comment.
    assert_eq!(text("\"a\" /* \" */ \"b\""), "\nab");
    assert_eq!(text("// \"x\n\"ok\""), "\nok");
    assert_eq!(text("x = 1 / 2; s = \"ok\";"), "\nok");
    assert_eq!(text("/* \"x"), "");
    // `/*/` does not close the comment it opens.
    assert_eq!(text(r#"/*/ "x" */ s = "ok";"#), "\nok");
    // A raw string ends exactly after its delimiter: an adjacent literal
    // still joins it.
    assert_eq!(text(r#"s = R"ab(xyz)ab" "k";"#), "\nxyzk");
    // `R` before a blank is a word, even with `x(` after it.
    assert_eq!(text(r#"R x(y); s = "ok";"#), "\nok");
    // A quote after a digit separates digits only when a digit follows.
    assert_eq!(text(r#"x = 1'"'; s = "ok";"#), "\nok");
    // An escape in a character literal skips exactly two bytes.
    assert_eq!(text(r#"'\'' "ok""#), "\nok");
    // `\u{...}` is a code point, `\x{...}` a byte.
    assert_eq!(cc_string_literals(br#""\u{e9}""#).text, b"\n\xc3\xa9");
    assert_eq!(cc_string_literals(br#""\x{e9}""#).text, b"\n\xe9");
    assert_eq!(
        cc_assembler_hidden_input(b"/* \" */ asm(\".inc\" \"bin \\\"p\\\"\");"),
        Some(".incbin")
    );
}

/// Clang accepts a constant expression as the `asm` text, which can build
/// any directive. Written strings, symbol labels and plain words pass.
#[test]
fn asm_with_a_computed_string_is_refused() {
    let computed = |src: &str| cc_string_literals(src.as_bytes()).computed_asm;
    assert!(computed("void f() { asm((s())); }"));
    assert!(computed("__asm__ __volatile__ ( text );"));
    assert!(!computed(r#"asm volatile goto ("jmp %l0" :::: out);"#));
    assert!(!computed(r#"extern int f(void) __asm("_" "f");"#));
    assert!(!computed(r#"__asm__(R"(nop)");"#));
    assert!(!computed(r#"__asm(u8"nop");"#));
    assert!(!computed("int asm = 1; myasm(x);"));
    // A comment inside `asm(...)` is a blank, not the text.
    assert!(computed("asm(/* c */ x);"));
    assert!(!computed(r#"asm(/* c */ "nop");"#));
    assert!(!computed(
        r#"asm(/* why */ "nop"); asm volatile // why
            ("nop");"#
    ));
}

/// #1015 through the real preprocessor: assembly and inline `asm` that
/// `.incbin` a file are refused; assembly that reads nothing is still keyed.
#[cfg(unix)]
#[test]
fn real_probe_refuses_sources_that_incbin_a_file() {
    // Tests that swap PATH or SDKROOT hold this lock; the macOS `cc` shim
    // exits 72 if it runs while one of them is mid-change.
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::TempDir::new().unwrap();
    let write = |name: &str, text: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        path.to_string_lossy().into_owned()
    };
    std::fs::write(dir.path().join("payload.bin"), "one").unwrap();
    let probe = |source: String| {
        let parsed = CcArgs::parse(&s(&["cc", "-c", source.as_str(), "-o", "out.o"])).unwrap();
        preprocess_hash(&parsed, &[], &crate::cache_key::FileHasher::new(), false)
    };

    let asm = write(
        "blob.S",
        ".globl payload\npayload:\n.incbin \"payload.bin\"\n",
    );
    let refused = probe(asm).unwrap_err().to_string();
    assert!(refused.contains(".incbin"), "{refused}");

    let inline = write("inline.c", "__asm__(\".incbin \\\"payload.bin\\\"\\n\");\n");
    let refused = probe(inline).unwrap_err().to_string();
    assert!(refused.contains(".incbin"), "{refused}");

    let generated = write(
        "macro.S",
        ".macro emit op, file\n.\\op \"\\file\"\n.endm\nemit incbin, payload.bin\n",
    );
    let refused = probe(generated).unwrap_err().to_string();
    assert!(refused.contains(".macro"), "{refused}");

    let repeated = write("rept.S", ".rept 1\n.inc\\()bin \"payload.bin\"\n.endr\n");
    let refused = probe(repeated).unwrap_err().to_string();
    assert!(refused.contains(".rept"), "{refused}");

    let counted = write("count.S", ".rept(1)\n.inc\\()bin \"payload.bin\"\n.endr\n");
    let refused = probe(counted).unwrap_err().to_string();
    assert!(refused.contains(".endr"), "{refused}");

    // libstdc++'s <regex> scanner spells this string.
    let regex = write("regex.c", "const char *special = \".[\\\\()*+?{|^$\";\n");
    assert!(probe(regex).is_ok());

    let split = write(
        "split.c",
        "__asm__(\".inc\" \"bin \\\"payload.bin\\\"\\n\");\n",
    );
    let refused = probe(split).unwrap_err().to_string();
    assert!(refused.contains(".incbin"), "{refused}");

    let escaped = write(
        "escaped.c",
        "__asm__(\".inc\\x62in \\\"payload.bin\\\"\\n\");\n",
    );
    let refused = probe(escaped).unwrap_err().to_string();
    assert!(refused.contains(".incbin"), "{refused}");

    let plain = write("plain.S", ".globl answer\nanswer:\n.byte 42\n");
    assert!(probe(plain).is_ok());
}

#[test]
fn object_scan_finds_raw_roots_the_token_mapper_skips() {
    let maps = clone_root_maps("clone-a");
    assert!(bytes_embed_mapped_root(
        b"\0\0/Users/me/work/clone-a/data\0",
        &maps
    ));
    let other = format!("\0{CC_ROOT_SENTINEL}/data\0/Users/me/work/clone-b\0");
    assert!(!bytes_embed_mapped_root(other.as_bytes(), &maps));
    assert!(
        !bytes_embed_mapped_root(b"/Users/me/work/clone-", &maps),
        "a prefix of the root is not the root"
    );

    // A configured base dir maps only at token starts, and NUL is not one.
    // The scan must still see it, or the object would be stored.
    let configured = vec![CcPrefixMap {
        from: "/base".to_string(),
        to: "/kache/base-dir-0".to_string(),
    }];
    let object = b"x\0/base/data\0".to_vec();
    assert_eq!(
        apply_cc_prefix_maps_to_bytes(object.clone(), &configured),
        object
    );
    assert!(bytes_embed_mapped_root(&object, &configured));

    let empty = vec![CcPrefixMap {
        from: String::new(),
        to: CC_ROOT_SENTINEL.to_string(),
    }];
    assert!(!bytes_embed_mapped_root(b"anything", &empty));
}

#[test]
fn cc_prefix_maps_normalize_preprocessor_bytes() {
    let maps = vec![CcPrefixMap {
        from: "/Users/me/work/clone-a".to_string(),
        to: CC_ROOT_SENTINEL.to_string(),
    }];
    let input = br#"assert_fail("/Users/me/work/clone-a/obj/dist/include/fmt/format.h")"#;
    let normalized = apply_cc_prefix_maps_to_bytes(input.to_vec(), &maps);

    assert_eq!(
        std::str::from_utf8(&normalized).unwrap(),
        format!(r#"assert_fail("{CC_ROOT_SENTINEL}/obj/dist/include/fmt/format.h")"#)
    );
}

/// Resolved `-###` tokens carry absolute build paths (here a `-D`
/// define pointing at a branding asset, like Firefox's `FIREFOX_ICO`).
/// The cc key now normalizes them through the per-build prefix maps, so
/// the SAME token built at two different paths hashes identically —
/// the cross-clone / cross-machine portability fix (v12). Previously
/// the tokens were hashed raw and diverged with the build directory.
#[test]
fn resolved_tokens_normalize_identically_across_build_paths() {
    let tok = |clone: &str| {
        format!(r#"FIREFOX_ICO="/Users/me/work/{clone}/browser/branding/firefox.ico""#).into_bytes()
    };
    let maps_for = |clone: &str| {
        vec![CcPrefixMap {
            from: format!("/Users/me/work/{clone}"),
            to: CC_ROOT_SENTINEL.to_string(),
        }]
    };

    let a = apply_cc_prefix_maps_to_bytes(tok("clone-a"), &maps_for("clone-a"));
    let b = apply_cc_prefix_maps_to_bytes(tok("clone-b"), &maps_for("clone-b"));

    assert_eq!(
        a, b,
        "the same resolved token at different build paths must normalize identically"
    );
    assert_eq!(
        std::str::from_utf8(&a).unwrap(),
        format!(r#"FIREFOX_ICO="{CC_ROOT_SENTINEL}/browser/branding/firefox.ico""#)
    );
}

/// The objdir cross-checkout fix (v13). An objdir-generated TU compiles
/// a source that lives IN the build dir, so cwd == source-dir and the
/// (cwd, source) derivation collapses to a narrow objdir subdir. The
/// `-I` include dirs span the repo, so folding them in lifts the root
/// back to the project root — which is what `__FILE__` / preprocessor
/// paths into `dist/include` and the source tree need to normalize.
#[test]
fn cc_prefix_maps_broaden_to_repo_root_via_includes_for_objdir_tus() {
    let root = tempfile::TempDir::new().unwrap();
    let obj_dir = root.path().join("obj-kache-bench/xpcom/components");
    let inc_dir = root.path().join("xpcom/components");
    std::fs::create_dir_all(&obj_dir).unwrap();
    std::fs::create_dir_all(&inc_dir).unwrap();
    // The generated TU lives in the objdir, so cwd ≈ its own dir.
    let source = obj_dir.join("StaticComponents.cpp");
    std::fs::write(&source, "int x;\n").unwrap();

    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        inc_dir.to_str().unwrap(), // in-tree → lifts the root to the repo
        "-I",
        "/usr/include", // out-of-tree → common ancestor is `/` → dropped
        "-o",
        "StaticComponents.o",
    ]))
    .unwrap();

    let maps = cc_prefix_maps_for(&parsed, &obj_dir);
    let canonical_root = root
        .path()
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .to_string();
    assert!(
        maps.iter()
            .any(|m| m.from == canonical_root && m.to == CC_ROOT_SENTINEL),
        "include-folding must derive the repo root for objdir TUs, got {maps:?}"
    );
    // A system `-I` must never widen the root to the filesystem root.
    assert!(
        !maps.iter().any(|m| m.from == "/"),
        "out-of-tree includes must not add a `/` root, got {maps:?}"
    );
}

/// `KACHE_BASE_DIR` (the ccache `CCACHE_BASEDIR` analog) is an explicit
/// override: whatever path the user names is stripped to `<CC_BASE>`,
/// independent of the auto-derived roots.
#[test]
fn cc_prefix_maps_cfg_maps_explicit_base_dir_to_base_sentinel() {
    let parsed =
        CcArgs::parse(&s(&["cc", "-c", "/work/checkout/src/foo.c", "-o", "foo.o"])).unwrap();
    let cwd = Path::new("/work/checkout");
    // `/work` is the common parent of many checkouts (the canonical
    // CCACHE_BASEDIR shape), above what the auto-derivation would pick.
    let maps = cc_prefix_maps_cfg(&parsed, cwd, Some(Path::new("/work")), None, &[]);
    assert!(
        maps.iter()
            .any(|m| m.from == "/work" && m.to == CC_BASE_SENTINEL),
        "explicit KACHE_BASE_DIR must map to the base sentinel, got {maps:?}"
    );
}

#[test]
fn cc_configured_base_dirs_are_distinct_order_independent_and_longest_first() {
    let dir = tempfile::TempDir::new().unwrap();
    let parent = dir.path().join("container");
    let child = parent.join("work");
    std::fs::create_dir_all(&child).unwrap();
    let source = child.join("src/foo.c");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&["cc", "-c", source.to_str().unwrap(), "-o", "foo.o"])).unwrap();
    let parent_cfg = parent.to_string_lossy().into_owned();
    let child_cfg = child.to_string_lossy().into_owned();

    let forward = cc_prefix_maps_cfg(
        &parsed,
        &child,
        None,
        None,
        &[parent_cfg.clone(), child_cfg.clone()],
    );
    let reverse = cc_prefix_maps_cfg(&parsed, &child, None, None, &[child_cfg, parent_cfg]);
    let input = format!("{}/include/generated.h", child.display()).into_bytes();
    let normalized_forward = apply_cc_prefix_maps_to_bytes(input.clone(), &forward);
    let normalized_reverse = apply_cc_prefix_maps_to_bytes(input, &reverse);

    assert_eq!(normalized_forward, normalized_reverse);
    assert_eq!(
        String::from_utf8(normalized_forward).unwrap(),
        format!(
            "{}/include/generated.h",
            crate::path_normalizer::configured_base_dir_target(1)
        )
    );
    assert!(
        forward
            .iter()
            .any(|map| map.to == crate::path_normalizer::configured_base_dir_target(0))
    );
    assert!(
        forward
            .iter()
            .any(|map| map.to == crate::path_normalizer::configured_base_dir_target(1))
    );
}

#[test]
fn cc_configured_base_dir_matches_compiler_raw_prefix_at_path_tokens() {
    let maps = vec![CcPrefixMap {
        from: "/work".to_string(),
        to: crate::path_normalizer::configured_base_dir_target(0),
    }];
    let input = b"/work/src /workspace/src /opt/work/src -I/work/include".to_vec();
    assert_eq!(
        String::from_utf8(apply_cc_prefix_maps_to_bytes(input, &maps)).unwrap(),
        "/kache/base-dir-0/src /kache/base-dir-0space/src /opt/work/src -I/kache/base-dir-0/include"
    );
}

#[test]
fn cc_configured_windows_root_has_portable_variants() {
    let parsed =
        CcArgs::parse(&s(&["cc", "-c", "C:/Build/Root/src/foo.c", "-o", "foo.o"])).unwrap();
    let maps = cc_prefix_maps_cfg(
        &parsed,
        Path::new("C:/Build/Root"),
        None,
        None,
        &["C:/Build/Root".to_string()],
    );
    let target = crate::path_normalizer::configured_base_dir_target(0);
    for variant in [
        "C:/Build/Root",
        r"C:\Build\Root",
        "c:/Build/Root",
        r"c:\Build\Root",
    ] {
        assert!(
            maps.iter()
                .any(|map| map.from == variant && map.to == target),
            "missing configured Windows variant {variant:?}: {maps:?}"
        );
    }
}

#[test]
fn cc_configured_posix_root_does_not_match_windows_drive_path() {
    let maps = crate::path_normalizer::configured_base_dir_prefix_maps(&["/snap".to_string()])
        .into_iter()
        .map(|(from, to)| CcPrefixMap { from, to })
        .collect::<Vec<_>>();
    assert!(maps.iter().all(|map| map.from != r"\snap"));
    assert_eq!(
        apply_cc_prefix_maps_to_bytes(b"C:/snap/pkg /snap/pkg".to_vec(), &maps),
        b"C:/snap/pkg /kache/base-dir-0/pkg"
    );
}

/// kunobi-ninja/kache#304, #394: an out-of-tree (sibling) build must produce
/// the SAME prefix-map sentinel set regardless of where the tree lives, so
/// the cc cache key converges across machines / a relocate. Previously a
/// deep common root got `<CC_ROOT>` while a shallow / temp one did not,
/// flipping the set (which is hashed into the key) and forcing a miss.
#[test]
fn cc_prefix_maps_sentinel_set_is_location_independent_for_out_of_tree() {
    let sentinels = |cwd: &str, src: &str| -> Vec<String> {
        let parsed = CcArgs::parse(&s(&["cc", "-c", src, "-o", "foo.o"])).unwrap();
        let mut set: Vec<String> = cc_prefix_maps_cfg(&parsed, Path::new(cwd), None, None, &[])
            .iter()
            .map(|m| m.to.clone())
            .collect();
        set.sort_unstable();
        set.dedup();
        set
    };
    // Same sibling out-of-tree topology (build dir is a sibling of the
    // source dir), at a deep root vs a shallow / temp-like root.
    let deep = sentinels("/home/user/proj/build", "/home/user/proj/src/foo.c");
    let shallow = sentinels("/tmp/build", "/tmp/src/foo.c");
    assert_eq!(
        deep, shallow,
        "out-of-tree prefix-map sentinel set must not depend on absolute location"
    );
    assert!(
        deep.iter().any(|value| value == CC_ROOT_SENTINEL)
            && deep.iter().any(|value| value == CC_BUILD_SENTINEL),
        "out-of-tree build should fold the build and shared-root sentinels, got {deep:?}"
    );
    // When a usable shared root exists, `<CC_ROOT>` (which preserves the
    // relative path) replaces the flattening `<CC_SOURCE>` — see
    // `cc_prefix_maps_preserve_source_parent_dir_for_out_of_tree`.
    assert!(
        !deep.iter().any(|value| value == CC_SOURCE_SENTINEL),
        "a usable shared root makes <CC_SOURCE> redundant, got {deep:?}"
    );

    // A bare filesystem root as the only common ancestor must NOT be folded
    // — mapping `/` would collapse unrelated absolute paths. With no usable
    // shared root, `<CC_SOURCE>` is the fallback that normalizes the source.
    let rooted = sentinels("/build", "/src/foo.c");
    assert!(
        !rooted.iter().any(|value| value == CC_ROOT_SENTINEL)
            && rooted.iter().any(|value| value == CC_SOURCE_SENTINEL),
        "a bare root must fall back to <CC_SOURCE>, not <CC_ROOT>, got {rooted:?}"
    );
}

/// kunobi-ninja/kache: an out-of-tree build's source `__FILE__` must keep
/// its directory structure under the shared-root sentinel, NOT collapse to a
/// flat `<CC_SOURCE>/<file>`. Chromium's `base/location.cc` has a
/// compile-time `static_assert(StrEndsWith(__FILE__, …, "base/location.cc"))`;
/// flattening the parent dir breaks it and the cold Firefox bench fails to
/// compile. Regression guard for that fix.
#[test]
fn cc_prefix_maps_preserve_source_parent_dir_for_out_of_tree() {
    let src = "/home/user/proj/src/security/sandbox/chromium/base/location.cc";
    let parsed = CcArgs::parse(&s(&["cc", "-c", src, "-o", "location.o"])).unwrap();
    // Sibling out-of-tree build dir (objdir is not under the source dir).
    let maps = cc_prefix_maps_for(&parsed, Path::new("/home/user/proj/obj/security"));

    // `__FILE__` as the compiler emits it is the source path put through the
    // same prefix maps the cache key uses.
    let got = String::from_utf8(apply_cc_prefix_maps_to_bytes(
        src.as_bytes().to_vec(),
        &maps,
    ))
    .unwrap();

    assert!(
        got.ends_with("base/location.cc"),
        "source __FILE__ must keep the base/ parent dir, got {got:?} from {maps:?}"
    );
    assert!(
        !got.contains(CC_SOURCE_SENTINEL),
        "source path must not collapse to a flat <CC_SOURCE>, got {got:?}"
    );
}

/// kunobi-ninja/kache#1755: a build dir and a source that share only the
/// filesystem root must keep the source directories under `<CC_SOURCE>`.
/// Mapping the file's immediate parent flattens `__FILE__` to
/// `<CC_SOURCE>/location.cc`. These paths are not created; the maps are
/// lexical.
#[test]
fn cc_prefix_maps_anchor_root_source_at_its_first_directory() {
    let src = "/src/base/location.cc";
    let parsed = CcArgs::parse(&s(&["cc", "-c", src, "-o", "location.o"])).unwrap();
    let maps = cc_prefix_maps_for(&parsed, Path::new("/obj"));

    assert!(
        maps.iter()
            .any(|map| Path::new(&map.from) == Path::new("/src") && map.to == CC_SOURCE_SENTINEL),
        "root-anchored source must map /src to <CC_SOURCE>, got {maps:?}"
    );
    assert!(
        maps.iter()
            .all(|map| Path::new(&map.from) != Path::new("/src/base")),
        "must not map the source parent /src/base, got {maps:?}"
    );
    assert!(
        maps.iter()
            .all(|map| Path::new(&map.from) != Path::new("/")),
        "must not map the filesystem root, got {maps:?}"
    );

    let got = String::from_utf8(apply_cc_prefix_maps_to_bytes(
        src.as_bytes().to_vec(),
        &maps,
    ))
    .unwrap();
    assert!(
        got.ends_with("base/location.cc"),
        "source __FILE__ must keep the base/ parent dir, got {got:?} from {maps:?}"
    );
    assert_ne!(
        got,
        format!("{CC_SOURCE_SENTINEL}/location.cc"),
        "source path must not collapse to a flat <CC_SOURCE>, got {got:?}"
    );

    // More than one directory below the anchor. Stopping at the file's
    // parent, or one level above it, still drops part of the relative path.
    let deep = "/src/security/sandbox/chromium/base/location.cc";
    let deep_parsed = CcArgs::parse(&s(&["cc", "-c", deep, "-o", "location.o"])).unwrap();
    let deep_maps = cc_prefix_maps_for(&deep_parsed, Path::new("/obj"));
    assert!(
        deep_maps.iter().any(|map| {
            Path::new(&map.from) == Path::new("/src") && map.to == CC_SOURCE_SENTINEL
        }),
        "a deep source still anchors at /src, got {deep_maps:?}"
    );
    let deep_got = String::from_utf8(apply_cc_prefix_maps_to_bytes(
        deep.as_bytes().to_vec(),
        &deep_maps,
    ))
    .unwrap();
    assert!(
        deep_got.ends_with("security/sandbox/chromium/base/location.cc"),
        "relative path below /src must survive, got {deep_got:?} from {deep_maps:?}"
    );
    assert_ne!(
        deep_got,
        format!("{CC_SOURCE_SENTINEL}/location.cc"),
        "deep source must not collapse to a flat <CC_SOURCE>, got {deep_got:?}"
    );

    let direct = CcArgs::parse(&s(&["cc", "-c", "/src/foo.c", "-o", "foo.o"])).unwrap();
    let direct_maps = cc_prefix_maps_for(&direct, Path::new("/build"));
    assert!(
        direct_maps.iter().any(|map| {
            Path::new(&map.from) == Path::new("/src") && map.to == CC_SOURCE_SENTINEL
        }),
        "a file directly in /src still maps /src to <CC_SOURCE>, got {direct_maps:?}"
    );

    let with_base = cc_prefix_maps_cfg(
        &parsed,
        Path::new("/obj"),
        Some(Path::new("/src")),
        None,
        &[],
    );
    assert!(
        with_base
            .iter()
            .any(|map| { Path::new(&map.from) == Path::new("/src") && map.to == CC_BASE_SENTINEL }),
        "base dir /src must be mapped, got {with_base:?}"
    );
    assert!(
        with_base
            .iter()
            .all(|map| Path::new(&map.from) != Path::new("/src/base")),
        "a base dir of /src must not leave a more specific /src/base map, got {with_base:?}"
    );
}

/// `/var` and `/private/var` are one directory. Widening the anchor to `/var`
/// leaves the checkout id in the key, so a relocated clone misses.
#[cfg(unix)]
#[test]
fn cc_prefix_maps_keep_the_source_parent_when_var_and_private_var_meet() {
    let canonical = std::fs::canonicalize("/var").unwrap_or_else(|_| PathBuf::from("/var"));
    if canonical == Path::new("/var") {
        return;
    }
    let dir = std::env::temp_dir();
    let dir = std::fs::canonicalize(&dir).unwrap();
    let via_private = dir.strip_prefix("/private").is_ok();
    if !via_private {
        return;
    }
    let via_var = PathBuf::from("/var").join(dir.strip_prefix("/private/var").unwrap());
    let cwd = dir.join("clone-a");
    let source_parent = via_var.join("clone-a/src");
    std::fs::create_dir_all(cwd.join("src")).unwrap();
    std::fs::create_dir_all(source_parent.as_path()).unwrap();
    let source = source_parent.join("foo.c");
    std::fs::write(&source, "int answer(void) { return 1; }\n").unwrap();
    let parsed =
        CcArgs::parse(&s(&["cc", "-c", &source.to_string_lossy(), "-o", "foo.o"])).unwrap();
    let maps = cc_prefix_maps_for(&parsed, &cwd);
    assert!(
        maps.iter()
            .all(|map| Path::new(&map.from) != Path::new("/var")
                && Path::new(&map.from) != Path::new("/private")),
        "a /var spelling must not anchor at the volume root, got {maps:?}"
    );
    assert!(
        maps.iter().any(|map| Path::new(&map.from) == source_parent),
        "the source parent must stay the <CC_SOURCE> anchor, got {maps:?}"
    );
    let _ = std::fs::remove_dir_all(dir.join("clone-a"));
}

/// Issue #78: an explicit `-isysroot <sdk>` is mapped to `<SDKROOT>` so
/// the SDK path that rides in the resolved `cc -###` tokens stops
/// keying the artifact per-install.
#[test]
fn cc_prefix_maps_cfg_maps_explicit_isysroot_to_sdkroot_sentinel() {
    let sdk = "/Applications/Xcode_15.2.app/Contents/Developer/Platforms/MacOSX.platform/Developer/SDKs/MacOSX14.2.sdk";
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-isysroot",
        sdk,
        "-c",
        "/work/checkout/src/foo.c",
        "-o",
        "foo.o",
    ]))
    .unwrap();
    let maps = cc_prefix_maps_cfg(&parsed, Path::new("/work/checkout"), None, None, &[]);
    assert!(
        maps.iter()
            .any(|m| m.from == sdk && m.to == CC_SDKROOT_SENTINEL),
        "explicit -isysroot must map to <SDKROOT>, got {maps:?}"
    );
}

/// Issue #78: when there's no `-isysroot`, the `SDKROOT` env value
/// (threaded in by [`cc_prefix_maps`]) provides the SDK path to strip.
#[test]
fn cc_prefix_maps_cfg_maps_sdkroot_env_to_sentinel() {
    let sdk = "/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk";
    let parsed =
        CcArgs::parse(&s(&["cc", "-c", "/work/checkout/src/foo.c", "-o", "foo.o"])).unwrap();
    let maps = cc_prefix_maps_cfg(
        &parsed,
        Path::new("/work/checkout"),
        None,
        Some(Path::new(sdk)),
        &[],
    );
    assert!(
        maps.iter()
            .any(|m| m.from == sdk && m.to == CC_SDKROOT_SENTINEL),
        "SDKROOT env must map to <SDKROOT>, got {maps:?}"
    );
}

/// An explicit `-isysroot` wins over the `SDKROOT` env value (mirrors
/// clang's own precedence), so only the on-command-line SDK is mapped.
#[test]
fn cc_prefix_maps_cfg_isysroot_wins_over_sdkroot_env() {
    let arg_sdk = "/Applications/Xcode_15.2.app/Contents/Developer/.../MacOSX14.2.sdk";
    let env_sdk = "/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk";
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-isysroot",
        arg_sdk,
        "-c",
        "/work/checkout/src/foo.c",
        "-o",
        "foo.o",
    ]))
    .unwrap();
    let maps = cc_prefix_maps_cfg(
        &parsed,
        Path::new("/work/checkout"),
        None,
        Some(Path::new(env_sdk)),
        &[],
    );
    assert!(
        maps.iter().any(|m| m.from == arg_sdk),
        "explicit -isysroot must be the SDK that is mapped, got {maps:?}"
    );
    assert!(
        !maps.iter().any(|m| m.from == env_sdk),
        "SDKROOT env must be ignored when -isysroot is explicit, got {maps:?}"
    );
}

/// No `-isysroot`, no `SDKROOT` and no probed SDK → no `<SDKROOT>` map.
#[test]
fn cc_prefix_maps_cfg_no_sdk_adds_no_sdkroot_map() {
    let parsed =
        CcArgs::parse(&s(&["cc", "-c", "/work/checkout/src/foo.c", "-o", "foo.o"])).unwrap();
    let maps = cc_prefix_maps_cfg(&parsed, Path::new("/work/checkout"), None, None, &[]);
    assert!(
        !maps.iter().any(|m| m.to == CC_SDKROOT_SENTINEL),
        "no SDK source means no <SDKROOT> map, got {maps:?}"
    );
}

/// The headline portability property: the same TU compiled against the
/// same SDK *contents* at two different install paths normalizes to the
/// same key bytes. Drives a resolved-`-###`-shaped token (carrying the
/// SDK path) through the maps each build would compute and asserts the
/// results are byte-identical — i.e. the two builds would share a hit.
#[test]
fn sdkroot_map_normalizes_resolved_tokens_identically_across_installs() {
    let sdk_a = "/Applications/Xcode_15.2.app/Contents/Developer/Platforms/MacOSX.platform/Developer/SDKs/MacOSX14.2.sdk";
    let sdk_b = "/Library/Developer/CommandLineTools/SDKs/MacOSX14.2.sdk";
    let cwd = Path::new("/work/checkout");

    let parsed_a = CcArgs::parse(&s(&[
        "cc",
        "-isysroot",
        sdk_a,
        "-c",
        "/work/checkout/src/foo.c",
        "-o",
        "foo.o",
    ]))
    .unwrap();
    let parsed_b = CcArgs::parse(&s(&[
        "cc",
        "-isysroot",
        sdk_b,
        "-c",
        "/work/checkout/src/foo.c",
        "-o",
        "foo.o",
    ]))
    .unwrap();

    let maps_a = cc_prefix_maps_cfg(&parsed_a, cwd, None, None, &[]);
    let maps_b = cc_prefix_maps_cfg(&parsed_b, cwd, None, None, &[]);

    // A resolved `-cc1` token as `cc -###` would emit it, per install.
    let token_a = format!("-internal-isystem{sdk_a}/usr/include").into_bytes();
    let token_b = format!("-internal-isystem{sdk_b}/usr/include").into_bytes();

    let norm_a = apply_cc_prefix_maps_to_bytes(token_a, &maps_a);
    let norm_b = apply_cc_prefix_maps_to_bytes(token_b, &maps_b);

    assert_eq!(
        norm_a, norm_b,
        "same SDK contents at different install paths must normalize to the same key bytes"
    );
    assert_eq!(
        String::from_utf8_lossy(&norm_a),
        format!("-internal-isystem{CC_SDKROOT_SENTINEL}/usr/include")
    );
}

/// The kill-switch: any explicit off-value disables cc path
/// normalization; everything else (including unset and empty) leaves it
/// on — normalization is the default, opt-out only.
#[test]
fn parse_cc_normalize_toggle_defaults_on_opts_out_explicitly() {
    for on in [
        None,
        Some("1"),
        Some("yes"),
        Some("on"),
        Some(""),
        Some("garbage"),
    ] {
        assert!(parse_cc_normalize_toggle(on), "{on:?} should keep it on");
    }
    for off in [
        Some("0"),
        Some("false"),
        Some("off"),
        Some("no"),
        Some("  OFF "),
    ] {
        assert!(!parse_cc_normalize_toggle(off), "{off:?} should disable it");
    }
}

#[cfg(unix)]
#[test]
fn execute_propagates_non_zero_exit_when_compiler_runs_and_fails() {
    let compiler = CcCompiler::new();
    let parsed = compiler.parse(&["false".to_string()]).unwrap();
    let result = compiler
        .execute(&parsed)
        .expect("a failed-but-spawned compiler is Ok(non-zero), not Err");
    assert_ne!(
        result.exit_code, 0,
        "non-zero exit must reach the caller via CompileResult.exit_code"
    );
}

/// `execute` with a brief retry on ETXTBSY (kunobi-ninja/kache#673):
/// tests that write a stand-in compiler script and spawn it immediately
/// race any concurrent test's fork, which can still hold the script's
/// write fd open at exec time. The window is microseconds, so a handful
/// of retries clears it; an error that persists past them is real.
#[cfg(unix)]
fn execute_retrying_etxtbsy(compiler: &CcCompiler, parsed: &CcArgs) -> Result<CompileResult> {
    let mut last = compiler.execute(parsed);
    for _ in 0..10 {
        let is_etxtbsy = last.as_ref().err().is_some_and(|e| {
            e.root_cause()
                .downcast_ref::<std::io::Error>()
                // 26 == ETXTBSY on both Linux and macOS.
                .is_some_and(|io| io.raw_os_error() == Some(26))
        });
        if !is_etxtbsy {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
        last = compiler.execute(parsed);
    }
    last
}

#[cfg(unix)]
/// `-E` to a named file and `-E` to stdout are both cacheable.
/// `-o -` is still refused.
#[test]
fn preprocess_to_a_file_and_to_stdout_are_cacheable() {
    let to_file = CcArgs::parse(&s(&["cc", "-E", "unit.c", "-o", "unit.i"])).unwrap();
    assert_eq!(to_file.mode, CompileMode::Preprocess);
    assert!(
        to_file.refuse_reasons(&[]).is_empty(),
        "a named output is the artifact: {:?}",
        to_file.refuse_reasons(&[])
    );
    assert_eq!(
        to_file.object_output_path(),
        Some(PathBuf::from("unit.i")),
        "the named output is what restore has to write"
    );

    let to_stdout = CcArgs::parse(&s(&["cc", "-E", "unit.c"])).unwrap();
    assert_eq!(to_stdout.mode, CompileMode::Preprocess);
    assert!(to_stdout.output.is_none(), "-E without -o writes stdout");
    assert!(
        to_stdout.refuse_reasons(&[]).is_empty(),
        "-E to stdout must cache: {:?}",
        to_stdout.refuse_reasons(&[])
    );

    let dash_o = CcArgs::parse(&s(&["cc", "-E", "unit.c", "-o", "-"])).unwrap();
    let reasons = dash_o.refuse_reasons(&[]);
    assert!(
        reasons.iter().any(|reason| matches!(
            reason,
            RefuseReason::Unsupported(message) if message.contains("to stdout")
        )),
        "-o - is still refused: {reasons:?}"
    );
}

#[cfg(unix)]
#[test]
fn execute_stages_preprocess_stdout_as_an_artifact() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("unit.c");
    std::fs::write(&source, "int kache_stdout_marker;\n").unwrap();
    let compiler = CcCompiler::new();
    let parsed = compiler
        .parse(&s(&["cc", "-E", source.to_str().unwrap()]))
        .unwrap();
    assert!(parsed.output.is_none());
    let result = execute_retrying_etxtbsy(&compiler, &parsed).expect("cc -E should run");
    assert_eq!(result.exit_code, 0, "stderr={}", result.stderr);
    assert_eq!(result.artifacts.outputs().len(), 1);
    assert_eq!(
        result.artifacts.outputs()[0].store_name,
        CC_STDOUT_STORE_NAME
    );
    let staged = std::fs::read(&result.artifacts.outputs()[0].path).unwrap();
    assert!(
        staged
            .windows(b"kache_stdout_marker".len())
            .any(|w| w == b"kache_stdout_marker"),
        "staged stdout must hold the expansion, got {}",
        String::from_utf8_lossy(&staged)
    );
    assert!(
        result.stdout.contains("kache_stdout_marker"),
        "miss path still prints the expansion on stdout"
    );
    assert!(
        !result.keepalive.is_empty(),
        "the staging file must outlive execute"
    );
}

#[test]
fn cc_expansion_is_stdout_only_without_dash_o() {
    let stdout = CcArgs::parse(&s(&["cc", "-E", "unit.c"])).unwrap();
    let named = CcArgs::parse(&s(&["cc", "-E", "unit.c", "-o", "unit.i"])).unwrap();
    let compile = CcArgs::parse(&s(&["cc", "-c", "unit.c", "-o", "unit.o"])).unwrap();
    assert!(cc_expansion_is_stdout(&stdout));
    assert!(!cc_expansion_is_stdout(&named));
    assert!(!cc_expansion_is_stdout(&compile));
}

#[test]
fn cc_is_internal_key_probe_reads_the_probe_env() {
    let _lock = crate::test_support::process_state_test_lock();
    let previous = std::env::var_os("KACHE_CC_KEY_PROBE");
    unsafe {
        std::env::remove_var("KACHE_CC_KEY_PROBE");
    }
    assert!(!cc_is_internal_key_probe());
    unsafe {
        std::env::set_var("KACHE_CC_KEY_PROBE", "1");
    }
    assert!(cc_is_internal_key_probe());
    unsafe {
        match previous {
            Some(value) => std::env::set_var("KACHE_CC_KEY_PROBE", value),
            None => std::env::remove_var("KACHE_CC_KEY_PROBE"),
        }
    }
}

#[cfg(unix)]
#[test]
fn failed_stdout_preprocess_does_not_stage_an_artifact() {
    let compiler = CcCompiler::new();
    let parsed = compiler
        .parse(&s(&["cc", "-E", "/no/such/kache-missing.c"]))
        .unwrap();
    let result = execute_retrying_etxtbsy(&compiler, &parsed).expect("cc -E should spawn");
    assert_ne!(result.exit_code, 0);
    assert!(
        result.artifacts.is_empty(),
        "a failed -E must not cache stdout, got {:?}",
        result
            .artifacts
            .outputs()
            .iter()
            .map(|a| &a.store_name)
            .collect::<Vec<_>>()
    );
}

#[cfg(unix)]
#[test]
fn execute_named_preprocess_does_not_stage_stdout_blob() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("unit.c");
    let out = dir.path().join("unit.i");
    std::fs::write(&source, "int named;\n").unwrap();
    let compiler = CcCompiler::new();
    let parsed = compiler
        .parse(&s(&[
            "cc",
            "-E",
            source.to_str().unwrap(),
            "-o",
            out.to_str().unwrap(),
        ]))
        .unwrap();
    let result = execute_retrying_etxtbsy(&compiler, &parsed).expect("cc -E -o should run");
    assert_eq!(result.exit_code, 0, "stderr={}", result.stderr);
    assert!(
        result
            .artifacts
            .outputs()
            .iter()
            .all(|a| a.store_name != CC_STDOUT_STORE_NAME),
        "named -E must not replace the -o file with a stdout blob, got {:?}",
        result
            .artifacts
            .outputs()
            .iter()
            .map(|a| &a.store_name)
            .collect::<Vec<_>>()
    );
}

#[cfg(unix)]
#[test]
fn successful_non_compile_execute_never_discovers_cache_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("linker.sh");
    let source = dir.path().join("foo.c");
    let output = dir.path().join("foo.o");
    std::fs::write(&source, "int main(void) { return 0; }\n").unwrap();
    kache_fs::testutil::write_executable(&script, "#!/bin/sh\nprintf object > \"$3\"\n");

    let compiler = CcCompiler::new();
    let parsed = compiler
        .parse(&[
            script.to_string_lossy().into_owned(),
            source.to_string_lossy().into_owned(),
            "-o".to_string(),
            output.to_string_lossy().into_owned(),
        ])
        .unwrap();
    assert_eq!(parsed.mode, CompileMode::Link);

    let result = execute_retrying_etxtbsy(&compiler, &parsed).expect("stand-in linker should run");
    assert_eq!(result.exit_code, 0);
    assert!(output.exists(), "stand-in linker should create its output");
    assert!(
        result.artifacts.is_empty(),
        "a successful link must remain passthrough-only even when its output resembles an object"
    );
}

#[cfg(unix)]
#[test]
fn failed_compile_execute_never_discovers_leftover_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("compiler.sh");
    let source = dir.path().join("foo.c");
    let object = dir.path().join("foo.o");
    std::fs::write(&source, "int answer(void) { return 42; }\n").unwrap();
    kache_fs::testutil::write_executable(&script, "#!/bin/sh\nprintf object > \"$4\"\nexit 1\n");

    let compiler = CcCompiler::new();
    let parsed = compiler
        .parse(&[
            script.to_string_lossy().into_owned(),
            source.to_string_lossy().into_owned(),
            "-c".to_string(),
            "-o".to_string(),
            object.to_string_lossy().into_owned(),
        ])
        .unwrap();
    assert_eq!(parsed.mode, CompileMode::Compile);

    let result = execute_retrying_etxtbsy(&compiler, &parsed)
        .expect("failed-but-spawned compiler should return a result");
    assert_ne!(result.exit_code, 0);
    assert!(
        object.exists(),
        "stand-in compiler should leave an object behind before failing"
    );
    assert!(
        result.artifacts.is_empty(),
        "failed compiles must never publish artifacts even when the compiler left outputs"
    );
}

#[test]
fn classify_output_delegates_to_shared_classifier() {
    let compiler = CcCompiler::new();
    let parsed = compiler.parse(&s(&["cc"])).unwrap();
    assert_eq!(
        compiler.classify_output(&parsed, "foo.o"),
        ArtifactKind::Object
    );
    assert_eq!(
        compiler.classify_output(&parsed, "libfoo.dylib"),
        ArtifactKind::DynamicLibrary
    );
    assert_eq!(
        compiler.classify_output(&parsed, "foo.d"),
        ArtifactKind::DepInfo
    );
    assert_eq!(
        compiler.classify_output(&parsed, "foo.o.pp"),
        ArtifactKind::DepInfo
    );
}

#[test]
fn output_discovery_keeps_arbitrary_mf_paths_semantically_depinfo() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("foo.c");
    let object = dir.path().join("foo.o");
    std::fs::write(&source, "int answer(void) { return 42; }\n").unwrap();
    std::fs::write(&object, b"object").unwrap();

    for dep_name in ["foo.d.tmp", "extensionless", "foo.unrelated"] {
        let depinfo = dir.path().join(dep_name);
        std::fs::write(&depinfo, b"foo.o: foo.c\n").unwrap();
        let parsed = CcCompiler::new()
            .parse(&[
                "cc".to_string(),
                "-c".to_string(),
                source.to_string_lossy().into_owned(),
                "-o".to_string(),
                object.to_string_lossy().into_owned(),
                "-MMD".to_string(),
                "-MF".to_string(),
                depinfo.to_string_lossy().into_owned(),
            ])
            .unwrap();

        let artifacts = discover_cc_output_artifacts(&parsed);
        assert_eq!(artifacts.outputs().len(), 2);
        assert_eq!(artifacts.outputs()[0].kind, ArtifactKind::Object);
        assert_eq!(artifacts.outputs()[1].path, depinfo);
        assert_eq!(artifacts.outputs()[1].kind, ArtifactKind::DepInfo);
        assert_eq!(artifacts.outputs()[1].store_name, CC_DEPINFO_STORE_NAME);
        assert_eq!(
            classify_by_filename(&artifacts.outputs()[1].store_name),
            ArtifactKind::DepInfo,
            "the semantic store name must survive metadata-only classification"
        );
    }
}

// ── existing output path semantics (#645) ─────────────────────

#[test]
fn compiler_output_paths_covers_every_multi_source_default_output() {
    let parsed = CcArgs::parse(&s(&["cc", "-c", "src/alpha.c", "other/beta.c", "-MMD"])).unwrap();

    assert_eq!(
        parsed.compiler_output_paths(),
        vec![
            PathBuf::from("alpha.o"),
            PathBuf::from("beta.o"),
            PathBuf::from("alpha.d"),
            PathBuf::from("beta.d"),
        ]
    );
}

#[test]
fn compiler_output_paths_ignores_object_shape_outside_compile_mode() {
    let parsed = CcArgs::parse(&s(&["cc", "-E", "foo.c", "-o", "foo.o"])).unwrap();

    assert!(parsed.compiler_output_paths().is_empty());
    assert!(!parsed.requires_compiler_output_semantics());
}

#[test]
fn cc_output_safety_allows_existing_writable_private_regular_file() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("plain.o");
    std::fs::write(&output, b"ordinary compiler output").unwrap();

    let output_str = output.to_string_lossy().into_owned();
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", &output_str])).unwrap();

    assert!(!parsed.requires_compiler_output_semantics());
    assert!(!parsed.refuse_reasons(&[]).iter().any(|reason| {
        reason
            .description()
            .contains("requires compiler write semantics")
    }));
    assert_eq!(
        discover_cc_output_artifacts(&parsed).outputs().len(),
        1,
        "post-compile discovery may ingest an independent regular file"
    );
}

#[test]
fn regular_output_writability_distinguishes_readonly_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("permissions.o");
    std::fs::write(&output, b"ordinary compiler output").unwrap();

    let writable = std::fs::metadata(&output).unwrap();
    let original_permissions = writable.permissions();
    assert!(regular_output_is_owner_writable(&writable));

    let mut readonly_permissions = original_permissions.clone();
    readonly_permissions.set_readonly(true);
    std::fs::set_permissions(&output, readonly_permissions).unwrap();
    let readonly = std::fs::metadata(&output).unwrap();
    assert!(!regular_output_is_owner_writable(&readonly));

    // Windows refuses to remove a read-only file, so restore the exact
    // original permissions before the temporary directory is dropped.
    std::fs::set_permissions(&output, original_permissions).unwrap();
}

/// A user-owned read-only output must reach the selected compiler intact.
#[cfg(unix)]
#[test]
fn cc_output_safety_refuses_readonly_regular_file() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("readonly.o");
    std::fs::write(&output, b"user-owned").unwrap();
    std::fs::set_permissions(&output, std::fs::Permissions::from_mode(0o444)).unwrap();
    let before = std::fs::metadata(&output).unwrap();

    let output_str = output.to_string_lossy().into_owned();
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", &output_str])).unwrap();

    assert!(parsed.requires_compiler_output_semantics());
    assert!(parsed.refuse_reasons(&[]).iter().any(|reason| {
        reason
            .description()
            .contains("requires compiler write semantics")
    }));
    assert_eq!(discover_cc_output_artifacts(&parsed).outputs().len(), 1);
    let after = std::fs::metadata(&output).unwrap();
    assert_eq!((after.dev(), after.ino()), (before.dev(), before.ino()));
    assert_eq!(std::fs::read(&output).unwrap(), b"user-owned");
}

#[cfg(unix)]
#[test]
fn cc_output_safety_refuses_regular_file_without_owner_write() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("group-writable.o");
    std::fs::write(&output, b"user-owned").unwrap();
    std::fs::set_permissions(&output, std::fs::Permissions::from_mode(0o460)).unwrap();

    let output_str = output.to_string_lossy().into_owned();
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", &output_str])).unwrap();

    assert!(parsed.requires_compiler_output_semantics());
    assert_eq!(discover_cc_output_artifacts(&parsed).outputs().len(), 1);
    assert_eq!(std::fs::read(&output).unwrap(), b"user-owned");
}

#[cfg(unix)]
#[test]
fn cc_output_safety_checks_explicit_depinfo_path() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let object = dir.path().join("foo.o");
    let depinfo = dir.path().join("custom.tmp");
    std::fs::write(&depinfo, b"user-owned depinfo").unwrap();
    std::fs::set_permissions(&depinfo, std::fs::Permissions::from_mode(0o444)).unwrap();

    let object_str = object.to_string_lossy().into_owned();
    let depinfo_str = depinfo.to_string_lossy().into_owned();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        "foo.c",
        "-MMD",
        "-MF",
        &depinfo_str,
        "-o",
        &object_str,
    ]))
    .unwrap();

    assert!(parsed.requires_compiler_output_semantics());
    assert!(parsed.refuse_reasons(&[]).iter().any(|reason| {
        reason
            .description()
            .contains("requires compiler write semantics")
    }));
    assert_eq!(std::fs::read(&depinfo).unwrap(), b"user-owned depinfo");
}

/// A compiler may write through or replace a symlink. Cache restore must
/// not choose those semantics on the selected compiler's behalf.
#[cfg(unix)]
#[test]
fn cc_output_safety_refuses_symlinked_object() {
    use std::fs;
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("real.o");
    let output = dir.path().join("link.o");
    fs::write(&target, b"original").unwrap();
    symlink(&target, &output).unwrap();

    let output_str = output.to_string_lossy().into_owned();
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", &output_str])).unwrap();

    assert!(
        parsed.requires_compiler_output_semantics(),
        "an existing output symlink must route through the real compiler"
    );
    assert!(
        fs::symlink_metadata(&output)
            .unwrap()
            .file_type()
            .is_symlink(),
        "classification must leave the -o symlink in place"
    );
    assert_eq!(fs::read(&target).unwrap(), b"original");
}

/// Both writable and read-only hardlinks require compiler-native behavior.
#[cfg(unix)]
#[test]
fn cc_output_safety_refuses_all_hardlinks() {
    use std::fs;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("real.o");
    let output = dir.path().join("link.o");
    fs::write(&target, b"original").unwrap();
    fs::hard_link(&target, &output).unwrap();

    let output_str = output.to_string_lossy().into_owned();
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", &output_str])).unwrap();

    assert!(parsed.requires_compiler_output_semantics());
    assert!(parsed.refuse_reasons(&[]).iter().any(|reason| {
        reason
            .description()
            .contains("requires compiler write semantics")
    }));

    let target_meta = fs::metadata(&target).unwrap();
    let output_meta = fs::metadata(&output).unwrap();
    assert_eq!(target_meta.dev(), output_meta.dev());
    assert_eq!(target_meta.ino(), output_meta.ino());
    assert_eq!(target_meta.nlink(), 2);
    assert!(
        discover_cc_output_artifacts(&parsed).is_empty(),
        "writable hardlinked outputs must not enter the blob store"
    );

    fs::set_permissions(&output, fs::Permissions::from_mode(0o444)).unwrap();
    assert!(
        parsed.requires_compiler_output_semantics(),
        "read-only hardlinks are user-owned unless proven otherwise"
    );
    assert!(discover_cc_output_artifacts(&parsed).is_empty());
}

#[cfg(windows)]
#[test]
fn cc_output_safety_refuses_windows_hardlinks() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("real.obj");
    let output = dir.path().join("link.obj");
    std::fs::write(&target, b"original").unwrap();
    std::fs::hard_link(&target, &output).unwrap();

    let output_str = output.to_string_lossy().into_owned();
    let output_arg = format!("/Fo{output_str}");
    let parsed = CcArgs::parse(&s(&["clang-cl.exe", "/c", "foo.c", &output_arg])).unwrap();
    assert_eq!(
        parsed.object_output_path().as_deref(),
        Some(output.as_path())
    );
    assert!(parsed.requires_compiler_output_semantics());
    assert!(discover_cc_output_artifacts(&parsed).is_empty());

    let mut perms = std::fs::metadata(&output).unwrap().permissions();
    perms.set_readonly(true);
    std::fs::set_permissions(&output, perms).unwrap();
    assert!(parsed.requires_compiler_output_semantics());

    // TempDir cleanup cannot remove a read-only Windows hardlink.
    let mut perms = std::fs::metadata(&output).unwrap().permissions();
    #[allow(clippy::permissions_set_readonly_false)]
    perms.set_readonly(false);
    std::fs::set_permissions(&output, perms).unwrap();
}

/// A user-owned non-regular output must never be unlinked by pre-clean or
/// admitted to blob ingestion. A Unix socket gives the test a disposable
/// special file without risking a real device node.
#[cfg(unix)]
#[test]
fn cc_output_safety_preserves_and_refuses_non_regular_file() {
    use std::fs;
    use std::os::unix::fs::FileTypeExt;
    use std::os::unix::net::UnixListener;

    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("compiler-output.sock");
    let _listener = UnixListener::bind(&output).unwrap();

    let output_str = output.to_string_lossy().into_owned();
    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", &output_str])).unwrap();

    assert!(parsed.requires_compiler_output_semantics());
    assert!(parsed.refuse_reasons(&[]).iter().any(|reason| {
        reason
            .description()
            .contains("requires compiler write semantics")
    }));

    assert!(
        fs::symlink_metadata(&output)
            .unwrap()
            .file_type()
            .is_socket(),
        "classification must not unlink a non-regular compiler output"
    );
    assert!(
        discover_cc_output_artifacts(&parsed).is_empty(),
        "non-regular compiler outputs must not enter the blob store"
    );
}

#[test]
fn resolve_source_date_epoch_defaults_to_zero() {
    // No build value, no opt-out → kache's default pin makes the key
    // time-independent (warm rebuilds hit).
    assert_eq!(
        resolve_source_date_epoch(None, false).as_deref(),
        Some(std::ffi::OsStr::new("0"))
    );
}

#[test]
fn resolve_source_date_epoch_honors_build_value_verbatim() {
    use std::ffi::OsString;
    // A build that exports SOURCE_DATE_EPOCH is honored VERBATIM (untrimmed),
    // even with the opt-out set, so kache never normalizes a value the
    // compiler would reject into an accepted one (#423). Trimming
    // " 1700000000 " to "1700000000" would turn a build clang rejects into a
    // cached success — that masking is exactly what we must not do.
    assert_eq!(
        resolve_source_date_epoch(Some(OsString::from("1700000000")), false),
        Some(OsString::from("1700000000"))
    );
    assert_eq!(
        resolve_source_date_epoch(Some(OsString::from(" 1700000000 ")), true),
        Some(OsString::from(" 1700000000 ")),
        "a build value is passed through untrimmed and wins over passthrough"
    );
    // An empty build value is honored as set (the compiler gets ""), not
    // silently replaced with "0".
    assert_eq!(
        resolve_source_date_epoch(Some(OsString::from("")), false),
        Some(OsString::from(""))
    );
}

#[test]
fn source_date_epoch_policy_uses_the_clients_environment() {
    let root = tempfile::tempdir().unwrap();
    let default = InvocationEnv::from_parts(
        [] as [(&str, &str); 0],
        Some(root.path().to_owned()),
        None,
        root.path().to_owned(),
    );
    assert_eq!(
        effective_source_date_epoch_for(&default).as_deref(),
        Some(OsStr::new("0"))
    );
    for policy in ["passthrough", "wallclock", "off", " PASSTHROUGH "] {
        let mut client = default.clone();
        client.set("KACHE_CC_SOURCE_DATE_EPOCH", policy);
        assert_eq!(effective_source_date_epoch_for(&client), None, "{policy}");
        client.set("SOURCE_DATE_EPOCH", " 1700000000 ");
        assert_eq!(
            effective_source_date_epoch_for(&client).as_deref(),
            Some(OsStr::new(" 1700000000 ")),
            "the build value takes precedence and remains untrimmed"
        );
    }
    assert_eq!(
        effective_source_date_epoch_for(&default).as_deref(),
        Some(OsStr::new("0"))
    );
}

#[cfg(unix)]
#[test]
fn execute_pins_source_date_epoch_on_real_compile() {
    // The real compile must export kache's effective SOURCE_DATE_EPOCH so a
    // __DATE__/__TIME__ TU bakes the same date the time-stable key was
    // probed with (no stale-timestamp false hit — #423). Stand-in compiler:
    // a shell that records the SOURCE_DATE_EPOCH it sees into the object.
    use std::fs;

    let dir = tempfile::tempdir().unwrap();
    let obj = dir.path().join("stamp.o");
    let src = dir.path().join("stamp.c");
    fs::write(&src, b"int x;\n").unwrap();
    let obj_str = obj.to_string_lossy().into_owned();
    let src_str = src.to_string_lossy().into_owned();

    // `printf` writes whatever SOURCE_DATE_EPOCH the child process received.
    let script = format!("printf %s \"${{SOURCE_DATE_EPOCH-UNSET}}\" > '{obj_str}'");
    let compiler = CcCompiler::new();
    let parsed = compiler
        .parse(&[
            "sh".to_string(),
            "-c".to_string(),
            script,
            src_str,
            "-c".to_string(),
            "-o".to_string(),
            obj_str.clone(),
        ])
        .unwrap();

    let result = compiler.execute(&parsed).expect("execute must not Err");
    assert_eq!(result.exit_code, 0);
    let baked = fs::read_to_string(&obj).unwrap();
    // Robust against an ambient SOURCE_DATE_EPOCH in the test env: the child
    // must see exactly what the resolver computes (and never "UNSET").
    let expected = effective_source_date_epoch_for(&parsed.invocation_env)
        .map(|v| v.to_string_lossy().into_owned())
        .unwrap_or_default();
    assert_eq!(
        baked, expected,
        "real compile must inherit kache's pinned SOURCE_DATE_EPOCH"
    );
    assert_ne!(
        baked, "UNSET",
        "SOURCE_DATE_EPOCH must be set on the compile"
    );
}

// ── Layer 4: Firefox-corpus clang-cl flag classification ─────

#[test]
fn clang_cl_layer4_flag_classification() {
    use crate::compiler::flags::{Dialect, FlagClass};
    let cl = Dialect::Cl;
    // object-material → CapturedByProbe
    for f in [
        "-EHsc",
        "-EHs-c-",
        "/EHsc",
        "-GR-",
        "/GR-",
        "-GS-",
        "/GS",
        "-Brepro",
        "-utf-8",
        "-Zc:wchar_t",
        "-Zc:forScope-",
    ] {
        assert_eq!(
            classify_cc_flag(f, cl),
            Some(FlagClass::CapturedByProbe),
            "{f}"
        );
    }
    // -Zc:inline stays NoObjectEffect (Layer 2 Exact row matched first)
    assert_eq!(
        classify_cc_flag("-Zc:inline", cl),
        Some(FlagClass::NoObjectEffect)
    );
    // __FILE__-affecting → PreprocessorCaptured
    assert_eq!(
        classify_cc_flag("-FC", cl),
        Some(FlagClass::PreprocessorCaptured)
    );
    // no object effect → NoObjectEffect
    for f in [
        "-nologo",
        "-wd4800",
        "/wd4244",
        "-FS",
        "-Gm-",
        "-external:W0",
    ] {
        assert_eq!(
            classify_cc_flag(f, cl),
            Some(FlagClass::NoObjectEffect),
            "{f}"
        );
    }
    // refused (out of scope) → None
    assert_eq!(classify_cc_flag("-bigobj", cl), None);
    assert_eq!(classify_cc_flag("-showIncludes", cl), None);
}

#[test]
fn clang_cl_full_firefox_invocation_is_cacheable() {
    // Layer 2 + Layer 4 modeled flags (minus -Z7/-bigobj/-showIncludes).
    let p = CcArgs::parse(&s(&[
        "clang-cl",
        "-c",
        "foo.c",
        "-Fofoo.obj",
        "-std:c++20",
        "-fms-compatibility-version=19.50",
        "-guard:cf,nochecks",
        "-Gy",
        "-Gw",
        "-Oy",
        "-Zc:inline",
        "-Zc:wchar_t",
        "-MD",
        "-EHs-c-",
        "-GR-",
        "-GS-",
        "-nologo",
        "-wd4800",
        "-utf-8",
        "-FS",
        "-external:W0",
        "-Brepro",
        "-FC",
    ]))
    .unwrap();
    let refuse = p.refuse_reasons(&[]);
    assert!(
        refuse.is_empty(),
        "should cache, refused: {:?}",
        refuse.iter().map(|r| r.description()).collect::<Vec<_>>()
    );
    // -bigobj and -showIncludes still refuse.
    let big = CcArgs::parse(&s(&["clang-cl", "-c", "foo.c", "-Fofoo.obj", "-bigobj"])).unwrap();
    assert!(!big.refuse_reasons(&[]).is_empty());
}

#[test]
fn clang_cl_debug_flags_require_the_resolved_probe() {
    // /Z7 etc. are CapturedByProbe: their variant/codegen is only safely
    // keyed via `cc -###`, so the compile must require the probe (bail if
    // absent) — otherwise /ZI and /Z7, which differ, could collide.
    for f in ["/Z7", "/Zi", "/ZI", "/Zd", "-Z7"] {
        let p = CcArgs::parse(&s(&["clang-cl", "-c", "a.c", "-Foa.obj", f])).unwrap();
        assert!(
            cc_flags_need_resolved_invocation(&p),
            "{f}: clang-cl debug must require the -### probe (CapturedByProbe)"
        );
    }
    // A non-debug clang-cl compile with only modeled flags need NOT
    // require the probe (sanity: the assertion above isn't vacuously true).
    let nodebug = CcArgs::parse(&s(&["clang-cl", "-c", "a.c", "-Foa.obj"])).unwrap();
    assert!(
        !cc_flags_need_resolved_invocation(&nodebug),
        "plain clang-cl compile without debug flags must not require the probe"
    );
}

/// The per-TU path set handed to the probe must list every spelling a
/// cc1 line uses for a per-TU file: the path as written (`-o build/u00.o`)
/// AND the basename (`-main-file-name u00.c`). Missing the basename is
/// what left the key race half-fixed during development (#keyrace).
#[test]
fn cc_resolved_per_tu_paths_includes_full_path_and_basename() {
    let p = CcArgs::parse(&s(&["cc", "-c", "src/u00.c", "-o", "build/u00.o", "-O2"])).unwrap();
    let set: std::collections::HashSet<String> = cc_resolved_per_tu_paths(&p).into_iter().collect();
    assert!(set.contains("src/u00.c"), "full source path: {set:?}");
    assert!(set.contains("u00.c"), "source basename: {set:?}");
    assert!(set.contains("build/u00.o"), "full output path: {set:?}");
    assert!(set.contains("u00.o"), "output basename: {set:?}");
    assert!(!set.contains(""), "must never blank an empty token");
}

#[test]
fn cl_debug_path_inputs_folds_source_output_and_dir() {
    let comp = |args: &[&str]| cl_debug_path_inputs(&CcArgs::parse(&s(args)).unwrap());

    // Source filename leaks (H1): foo.c vs bar.c → different components.
    let foo = comp(&["clang-cl", "-c", "foo.c", "-Fofoo.obj", "/Z7"]);
    let bar = comp(&["clang-cl", "-c", "bar.c", "-Fobar.obj", "/Z7"]);
    assert!(foo.is_some() && bar.is_some());
    assert_ne!(
        foo, bar,
        "different source/output must change the component (H1/D3)"
    );

    // Absolute source path leaks (H2).
    let a1 = comp(&["clang-cl", "-c", "C:\\d1\\a.c", "-Foa.obj", "/Z7"]);
    let a2 = comp(&["clang-cl", "-c", "C:\\d2\\a.c", "-Foa.obj", "/Z7"]);
    assert_ne!(
        a1, a2,
        "absolute source path must change the component (H2)"
    );

    // Output name leaks independently (D3): same source, different -Fo.
    let p = comp(&["clang-cl", "-c", "a.c", "-Fopp.obj", "/Z7"]);
    let q = comp(&["clang-cl", "-c", "a.c", "-Foqq.obj", "/Z7"]);
    assert_ne!(p, q, "different -Fo must change the component (D3)");

    // Explicit -fdebug-compilation-dir is used (else current_dir()).
    let explicit = comp(&[
        "clang-cl",
        "-c",
        "a.c",
        "-Foa.obj",
        "/Z7",
        "-fdebug-compilation-dir=C:\\proj\\x",
    ])
    .unwrap();
    assert!(
        explicit.iter().any(|e| e.contains("C:\\proj\\x")),
        "explicit compilation-dir must appear in the component"
    );

    // /Zi, /ZI, -Zi also trigger the fold.
    for f in ["/Zi", "/ZI", "-Zi"] {
        assert!(
            comp(&["clang-cl", "-c", "a.c", "-Foa.obj", f]).is_some(),
            "{f} must fold"
        );
    }

    // Non-debug cl → None (no fold; preserves cross-CWD/name hit-rate).
    assert_eq!(comp(&["clang-cl", "-c", "a.c", "-Foa.obj"]), None);
    // gnu debug → None (gnu normalizes via -ffile-prefix-map, not this path).
    assert_eq!(comp(&["gcc", "-c", "a.c", "-g"]), None);
}

#[cfg(unix)]
fn include_dir_test_compiler(dir: &Path) -> (CcCompiler, PathBuf, PathBuf) {
    use std::fs;

    let fake_cc =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_cc_static.sh");
    let source = dir.join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    (CcCompiler::new(), fake_cc, source)
}

#[cfg(unix)]
fn include_dir_key_ctx(dir: &Path) -> (crate::cache_key::FileHasher<'static>, PathBuf) {
    (crate::cache_key::FileHasher::new(), dir.join("cache"))
}

/// The property the whole guard exists for, on the resolution path: a
/// header appearing in an earlier directory shadows one that was read,
/// without changing any recorded content, so the key has to move.
#[test]
fn include_shadowing_notices_a_header_appearing_ahead_of_the_one_read() {
    let temp = tempfile::tempdir().unwrap();
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&second).unwrap();
    let read = second.join("header.h");
    fs::write(&read, "#define A 1\n").unwrap();
    let source = temp.path().join("unit.c");
    fs::write(&source, "#include \"header.h\"\nint x;\n").unwrap();

    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        first.to_str().unwrap(),
        "-I",
        second.to_str().unwrap(),
    ]))
    .unwrap();
    let inputs = vec![source.clone(), read.clone()];

    let before = digest_cc_include_shadowing(&parsed, &inputs).unwrap();
    fs::write(first.join("header.h"), "#define A 2\n").unwrap();
    let after = digest_cc_include_shadowing(&parsed, &inputs).unwrap();
    assert_ne!(
        before, after,
        "a header ahead of the one that was read must change the key"
    );

    // And removing it again returns to the original resolution.
    fs::remove_file(first.join("header.h")).unwrap();
    assert_eq!(
        digest_cc_include_shadowing(&parsed, &inputs).unwrap(),
        before
    );
}

/// The precision the walk did not have. A file that no unit could
/// include cannot shadow anything, so it must not move the key; the walk
/// invalidated every unit naming that directory.
#[test]
fn include_shadowing_ignores_a_name_that_was_never_read() {
    let temp = tempfile::tempdir().unwrap();
    let include = temp.path().join("inc");
    fs::create_dir(&include).unwrap();
    let read = include.join("header.h");
    fs::write(&read, "int h;\n").unwrap();
    let source = temp.path().join("unit.c");
    fs::write(&source, "#include \"header.h\"\nint x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        include.to_str().unwrap(),
    ]))
    .unwrap();
    let inputs = vec![source.clone(), read.clone()];

    let before = digest_cc_include_shadowing(&parsed, &inputs).unwrap();
    for name in ["unrelated.h", "other.hpp", "header.o", "notes.txt"] {
        fs::write(include.join(name), "x").unwrap();
    }
    assert_eq!(
        digest_cc_include_shadowing(&parsed, &inputs).unwrap(),
        before,
        "names no unit read cannot shadow and must not churn the key"
    );

    // The scale this buys: thousands of unrelated names cost nothing,
    // where the walk refused past its cap.
    let big = temp.path().join("big");
    fs::create_dir(&big).unwrap();
    for i in 0..12_000 {
        fs::write(big.join(format!("h{i}.h")), "x").unwrap();
    }
    let wide = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        include.to_str().unwrap(),
        "-I",
        big.to_str().unwrap(),
    ]))
    .unwrap();
    assert!(
        digest_cc_include_shadowing(&wide, &inputs).is_ok(),
        "a large include tree must resolve rather than refuse"
    );
    assert!(
        digest_cc_include_dir_names(&wide).is_err(),
        "the walk this replaces would have refused the same tree"
    );
}

/// A header read from outside any user directory can still be shadowed by
/// one, since user directories are searched first.
#[test]
fn include_shadowing_covers_headers_read_from_outside_the_user_dirs() {
    let temp = tempfile::tempdir().unwrap();
    let user = temp.path().join("user");
    let elsewhere = temp.path().join("elsewhere");
    fs::create_dir(&user).unwrap();
    fs::create_dir(&elsewhere).unwrap();
    let read = elsewhere.join("stdio.h");
    fs::write(&read, "int puts(const char*);\n").unwrap();
    let source = temp.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        user.to_str().unwrap(),
    ]))
    .unwrap();
    let inputs = vec![source.clone(), read.clone()];

    let before = digest_cc_include_shadowing(&parsed, &inputs).unwrap();
    fs::write(user.join("stdio.h"), "int puts(const char*);\n").unwrap();
    assert_ne!(
        digest_cc_include_shadowing(&parsed, &inputs).unwrap(),
        before,
        "a user dir gaining the name of a system header must change the key"
    );
}

/// A unit in `root` that includes `source_text`, parsed with `-I root/inc`.
fn probing_unit(root: &Path, source_text: &str) -> (CcArgs, PathBuf, PathBuf) {
    let include = root.join("inc");
    fs::create_dir_all(&include).unwrap();
    let source = root.join("unit.c");
    fs::write(&source, source_text).unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        include.to_str().unwrap(),
    ]))
    .unwrap();
    (parsed, source, include)
}

/// Whether `header` appearing in `include` changes the shadowing digest of
/// `inputs`. The header is removed again afterwards.
fn probed_header_moves_the_key(parsed: &CcArgs, inputs: &[PathBuf], header: &Path) -> bool {
    let before = digest_cc_include_shadowing(parsed, inputs).unwrap();
    fs::write(header, "#define VALUE 23\n").unwrap();
    let after = digest_cc_include_shadowing(parsed, inputs).unwrap();
    fs::remove_file(header).unwrap();
    before != after
}

#[cfg(unix)]
fn resolution_order_fixture(root: &Path) -> (CcArgs, Vec<PathBuf>) {
    let source = root.join("unit.c");
    fs::write(&source, "#include \"a/probe.h\"\n#include \"b/probe.h\"\n").unwrap();
    let mut inputs = vec![source];
    for name in ["a", "b"] {
        let directory = root.join(name);
        fs::create_dir(&directory).unwrap();
        let header = directory.join("probe.h");
        fs::write(&header, "#if __has_include(\"optional.h\")\n#endif\n").unwrap();
        inputs.push(header);
    }
    fs::write(root.join("a/optional.h"), "/* present */\n").unwrap();
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.to_path_buf()),
        None,
        root.to_path_buf(),
    );
    let parsed = CcArgs::parse_for(&s(&["cc", "-c", "unit.c", "-o", "unit.o"]), &env).unwrap();
    (parsed, inputs)
}

#[cfg(unix)]
#[test]
fn a_warm_cc_memo_survives_database_input_order_without_rewriting() {
    use kache_store::file_hash::FileHashCache;

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let (mut parsed, inputs) = resolution_order_fixture(&root);
    let program = root.join("cc");
    let preprocess_log = root.join("preprocess.log");
    kache_fs::testutil::write_executable(
        &program,
        r#"#!/bin/sh
case "$1" in
    --version) printf 'fixture gcc 1.0\n'; exit 0 ;;
    -###) exit 0 ;;
esac
for arg do
    if [ "$arg" = -E ]; then
        printf 'preprocess\n' >> "$CC_PREPROCESS_LOG"
        exit 1
    fi
done
exit 0
"#,
    );
    parsed.program = program.to_string_lossy().into_owned();
    parsed
        .invocation_env
        .set("CC_PREPROCESS_LOG", &preprocess_log);
    let env = parsed.invocation_env.clone();
    let compiler = CcCompiler::new().with_invocation_env(&env);
    let maps = cc_prefix_maps(&parsed, &[]);
    let cache = FileHashCache::open(&root.join("index.db")).unwrap();
    let new_hasher =
        || crate::cache_key::FileHasher::from_cache_for(FileHashCache::Borrowed(cache.db()), &env);
    let fingerprints = new_hasher()
        .cc_preprocess_fingerprints(
            &inputs
                .iter()
                .map(|path| (cc_mapped_path(path, &maps), path.clone()))
                .collect::<Vec<_>>(),
            &cc_prefix_maps_key(&maps),
            &|path| cc_mapped_content_hash(path, &maps),
        )
        .unwrap();
    let mut reverse = fingerprints.clone();
    reverse.reverse();
    cache
        .put_cc_preprocess_memo_inputs("earlier-unit", &"1".repeat(64), &reverse)
        .unwrap();

    let normalizer = crate::path_normalizer::PathNormalizer::empty();
    let cache_dir = root.join("cache");
    let key = |discovery| -> Result<String> {
        match compiler.cache_key_with(
            &parsed,
            &KeyCtx {
                invocation_env: &env,
                file_hasher: &new_hasher(),
                path_normalizer: &normalizer,
                cache_dir: &cache_dir,
                key_salt: None,
                key_env_vars: &[],
                extra_inputs_digest: None,
                build_script_inputs_digest: None,
            },
            discovery,
        )? {
            CcKeyOutcome::Key(key) => Ok(key),
            CcKeyOutcome::Deferred(_) => panic!("a recorded read set must produce a key"),
        }
    };
    let cold = key(CcKeyDiscovery::Captured(CcCapturedInputs {
        fingerprints,
        path_bound: false,
        inputs_changed: false,
    }))
    .unwrap();
    assert!(
        !preprocess_log.exists(),
        "a captured read set must not preprocess"
    );
    let memo_key = test_memo_key(&parsed, &maps, "fixture gcc 1.0").unwrap();
    compiler.commit_preprocess_memo(&new_hasher());
    let id_order = cache
        .db()
        .prepare(
            "SELECT i.name FROM cc_memo_input_refs r JOIN cc_memo_inputs i ON i.id = r.input_id \
             JOIN cc_preprocess_memos m ON m.id = r.memo_id WHERE m.memo_key = ?1 ORDER BY r.input_id",
        )
        .unwrap()
        .query_map([&memo_key], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        id_order,
        reverse
            .iter()
            .map(|input| input.name.clone())
            .collect::<Vec<_>>()
    );
    cache
        .db()
        .execute_batch(
            "CREATE TABLE memo_writes (count INTEGER); INSERT INTO memo_writes VALUES (0);",
        )
        .unwrap();
    for table in [
        "cc_preprocess_memos",
        "cc_memo_inputs",
        "cc_memo_input_refs",
    ] {
        for action in ["INSERT", "UPDATE", "DELETE"] {
            cache.db().execute_batch(&format!(
                "CREATE TRIGGER count_{table}_{action} AFTER {action} ON {table} BEGIN UPDATE memo_writes SET count = count + 1; END;"
            )).unwrap();
        }
    }
    // With the old ID order, B's true and A's false look like the recorded
    // A-true/B-false proof. This first lookup must reject that stale key.
    fs::remove_file(root.join("a/optional.h")).unwrap();
    fs::write(root.join("b/optional.h"), "/* moved */\n").unwrap();
    let stored = cache.get_cc_preprocess_memo(&memo_key).unwrap().unwrap();
    let proof_hasher = new_hasher();
    let (stored_hash, resolved_inputs) = proof_hasher
        .cc_preprocess_memo_lookup(
            &memo_key,
            |name| cc_unmapped_path_candidates(name, &maps),
            &|path| cc_mapped_content_hash(path, &maps),
        )
        .expect("all recorded inputs still match after an availability-only change");
    assert_eq!(stored.preprocessed_hash, stored_hash);
    let names = cc_shadowing_names(&parsed, &resolved_inputs, &proof_hasher).unwrap();
    let recomputed = digest_cc_shadowing_names(&parsed, &names).unwrap();
    let expected = stored_hash.split_once('@').unwrap().1;
    eprintln!(
        "memo fixture: stored_names={:?}; global_id_names={id_order:?}; expected={expected}; recomputed={recomputed}",
        stored
            .inputs
            .iter()
            .map(|input| &input.name)
            .collect::<Vec<_>>()
    );
    let swapped = key(CcKeyDiscovery::Expansion);
    assert!(
        swapped.is_err(),
        "probe swap reused {:?}, original {cold}; final store guard still matches: {}",
        swapped.as_ref().ok(),
        compiler.include_dir_names_still_match(&parsed),
    );
    assert!(!fs::read_to_string(&preprocess_log).unwrap().is_empty());
    fs::remove_file(root.join("b/optional.h")).unwrap();
    fs::write(root.join("a/optional.h"), "/* restored */\n").unwrap();
    fs::remove_file(&preprocess_log).unwrap();

    for _ in 0..2 {
        assert_eq!(key(CcKeyDiscovery::Expansion).unwrap(), cold);
        assert!(compiler.pending_preprocess_memo.borrow().is_none());
        compiler.commit_preprocess_memo(&new_hasher());
    }
    assert!(!preprocess_log.exists(), "warm lookups must not preprocess");
    assert_eq!(
        cache
            .db()
            .query_row("SELECT count FROM memo_writes", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );

    fs::write(root.join("b/optional.h"), "/* now present */\n").unwrap();
    assert!(
        key(CcKeyDiscovery::Expansion).is_err(),
        "a newly available header must require preprocessing"
    );
    let after_availability = fs::read_to_string(&preprocess_log).unwrap().lines().count();
    assert!(after_availability > 0);
    fs::remove_file(root.join("b/optional.h")).unwrap();
    assert_eq!(key(CcKeyDiscovery::Expansion).unwrap(), cold);
    fs::write(root.join("a/probe.h"), "#define CHANGED 1\n").unwrap();
    assert!(
        key(CcKeyDiscovery::Expansion).is_err(),
        "changed input bytes must reject the memo"
    );
    assert!(fs::read_to_string(&preprocess_log).unwrap().lines().count() > after_availability);
}

/// The bug: a header that `__has_include` found absent was never read, so
/// its later appearance in a user directory left the key unchanged. Every
/// literal form of the probe must key the header it names.
#[test]
fn include_shadowing_keys_every_literal_probe_form() {
    for probe in [
        "__has_include(<optional.h>)",
        "__has_include(\"optional.h\")",
        "__has_include_next(<optional.h>)",
        "__has_include_next\t( \"optional.h\" )",
        "__has_include ( <optional.h> )",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (parsed, source, include) =
            probing_unit(temp.path(), &format!("#if {probe}\n#endif\nint x;\n"));
        assert!(
            probed_header_moves_the_key(&parsed, &[source], &include.join("optional.h")),
            "{probe}: the probed header appearing must change the key"
        );
    }
}

#[test]
fn an_absolute_header_probe_tracks_availability_without_search_directories() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("unit.c");
    let optional = temp.path().join("optional.h");
    fs::write(
        &source,
        format!(
            "#if __has_include(<{}>)\n#endif\nint x;\n",
            optional.display()
        ),
    )
    .unwrap();
    let parsed = CcArgs::parse(&s(&["cc", "-c", source.to_str().unwrap()])).unwrap();
    let before = digest_cc_include_shadowing(&parsed, std::slice::from_ref(&source)).unwrap();
    fs::write(&optional, "#define VALUE 23\n").unwrap();
    let after = digest_cc_include_shadowing(&parsed, std::slice::from_ref(&source)).unwrap();
    assert_ne!(
        before, after,
        "an absolute probe needs no include search root"
    );
    fs::remove_file(optional).unwrap();
    assert_eq!(
        before,
        digest_cc_include_shadowing(&parsed, &[source]).unwrap()
    );
}

/// The preprocessor joins a backslash-newline before it reads the probe, so
/// a probe split across lines still tests its header.
#[test]
fn include_shadowing_keys_a_probe_split_by_line_continuations() {
    let temp = tempfile::tempdir().unwrap();
    let (parsed, source, include) = probing_unit(
        temp.path(),
        "#if __has_inc\\\r\nlude(\\\n<optional.h>)\n#endif\nint x;\n",
    );
    assert!(probed_header_moves_the_key(
        &parsed,
        &[source],
        &include.join("optional.h")
    ));
}

/// A quoted probe in a header searches that header's own directory first,
/// and that directory need not be a user directory itself.
#[test]
fn include_shadowing_keys_a_quoted_probe_beside_its_header() {
    let temp = tempfile::tempdir().unwrap();
    let (parsed, source, include) = probing_unit(temp.path(), "#include \"sub/avail.h\"\nint x;\n");
    let sub = include.join("sub");
    fs::create_dir(&sub).unwrap();
    let header = sub.join("avail.h");
    fs::write(&header, "#if __has_include(\"optional.h\")\n#endif\n").unwrap();
    assert!(probed_header_moves_the_key(
        &parsed,
        &[source, header],
        &sub.join("optional.h")
    ));
}

/// Feature tests on the operator and a fallback definition of it, as the
/// macOS SDK's `sys/cdefs.h` carries, are no probes. A header with them
/// still keys the probe it makes, and is not refused.
#[test]
fn include_shadowing_keys_a_probe_beside_fallback_definitions() {
    let temp = tempfile::tempdir().unwrap();
    let (parsed, source, include) = probing_unit(
        temp.path(),
        "#ifndef __has_include\n\
         #  define __has_include(x) 0\n\
         #define __has_include_next(__x) 0\n\
         #endif\n\
         #ifdef __has_include\n\
         #error \"the __has_include check should move\"\n\
         #endif\n\
         #define HAVE_OPTIONAL __has_include(<optional.h>)\n\
         #if defined(__has_include) && HAVE_OPTIONAL\n\
         #endif\n\
         int x;\n",
    );
    assert!(probed_header_moves_the_key(
        &parsed,
        &[source],
        &include.join("optional.h")
    ));
}

/// A probe that names its header through a macro tests a name only that
/// macro's definition decides. The key cannot follow it, so the unit is
/// refused.
#[test]
fn include_shadowing_refuses_a_probe_through_a_macro() {
    for text in [
        "#if __has_include(HEADER)\n#endif\n",
        "#define HAS(h) __has_include_next(h)\n#if HAS(HEADER)\n#endif\n",
        "#define HAS(h) __has_include_next(WRAP(h))\n",
        "#define HAS(h, other) __has_include_next(h)\n",
        "#define HAS (h) __has_include(h)\n",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (parsed, source, _) = probing_unit(temp.path(), text);
        assert!(
            digest_cc_include_shadowing(&parsed, &[source]).is_err(),
            "{text}: a probe through a macro must refuse the key"
        );
    }
}

#[test]
fn header_probe_scanner_resolves_fmt_and_xxhash_forwarding_macros() {
    for definition in [
        "#ifdef __has_include\n# define HAS(x) __has_include(x)\n#else\n# define HAS(x) 0\n#endif\n",
        "#ifndef HAS\n# ifdef __has_include\n# define HAS __has_include\n# else\n# define HAS(x) 0\n# endif\n#endif\n",
        "#define HAS_IMPL(x) NEXT(x)\n#define HAS(x) HAS_IMPL(x)\n#define NEXT __has_include_next\n",
        "#define HAS(x) __has_include(x) // forwarding\n",
        "#define HAS(x) /* forwarding\n */ __has_include(x)\n",
    ] {
        assert_eq!(
            cc_header_probes(format!("{definition}#if HAS(<optional.h>)\n#endif\n").as_bytes()),
            Some(vec![CcHeaderProbe {
                name: "optional.h".into(),
                quoted: false
            }]),
            "{definition}",
        );
    }
    assert_eq!(
        cc_header_probes(b"#define HAS(x) __has_include(x)\n"),
        Some(vec![])
    );
    assert_eq!(
        cc_header_probes(b"#define A B\n#define B A\n#if A(unknown)\n#endif\n"),
        Some(vec![])
    );
    assert_eq!(cc_header_probes(b"#define HAS OTHER\n#define OTHER HAS\n#define HAS __has_include\n#if OTHER(<optional.h>) // use\n#endif\n"), Some(vec![CcHeaderProbe { name: "optional.h".into(), quoted: false }]));
}

#[test]
fn header_probe_aliases_resolve_across_read_headers_and_keep_local_lookup_paths() {
    let temp = tempfile::tempdir().unwrap();
    let (parsed, source, include) = probing_unit(temp.path(), "#include <use.h>\n");
    let definitions = include.join("definitions.h");
    fs::write(
        &definitions,
        "#define HAS(x) IMPL(x)\n#define IMPL __has_include\n",
    )
    .unwrap();
    let sub = include.join("sub");
    fs::create_dir(&sub).unwrap();
    let use_header = sub.join("use.h");
    fs::write(&use_header, "#if HAS(\"optional.h\")\n#endif\n").unwrap();
    for inputs in [
        vec![source.clone(), use_header.clone(), definitions.clone()],
        vec![definitions.clone(), source.clone(), use_header.clone()],
    ] {
        assert!(probed_header_moves_the_key(
            &parsed,
            &inputs,
            &sub.join("optional.h")
        ));
    }
    fs::write(&use_header, "#if HAS(HEADER)\n#endif\n").unwrap();
    assert!(digest_cc_include_shadowing(&parsed, &[source, definitions, use_header]).is_err());
}

#[test]
fn header_probe_aliases_refuse_opaque_uses_and_keep_conditional_alternatives() {
    for usage in [
        "#if HAS(HEADER)",
        "#define CHECK HAS",
        "#define WRAP(x) (HAS(x))",
        "#define WRAP(x) HAS(OTHER(x))",
    ] {
        let text = format!("#define HAS(x) __has_include(x)\n{usage}\n#if CHECK(HEADER)\n");
        assert_eq!(cc_header_probes(text.as_bytes()), None, "{usage}");
    }
    let text = b"#if OPTION\n#define HAS(x) __has_include(x)\n#else\n#define HAS(x) 0\n#endif\n#if defined(HAS) && HAS(<optional.h>)\n#endif\n#undef HAS\n";
    assert_eq!(
        cc_header_probes(text),
        Some(vec![CcHeaderProbe {
            name: "optional.h".into(),
            quoted: false
        }])
    );
}

#[test]
fn header_probe_scanner_handles_digraphs_and_refuses_directive_trigraphs() {
    assert_eq!(
        cc_header_probes(b"%:define HAS(x) __has_include(x)\n%:if HAS(<optional.h>)\n%:endif\n"),
        Some(vec![CcHeaderProbe {
            name: "optional.h".into(),
            quoted: false
        }])
    );
    assert_eq!(
        cc_header_probes(b"#define HAS __has_include\n??=if HAS(<optional.h>)\n"),
        None
    );
    assert_eq!(cc_header_probes(b"#define HAS(\n"), Some(vec![]));
}

#[test]
fn header_probe_scanner_refuses_conditionals_that_can_paste_an_operator_alias() {
    for paste in ["a ## b", "a %:%: b", "a ## b ## __VA_ARGS__"] {
        let text = format!(
            "#define JOIN(a,b,...) {paste}\n#define WRAP(a,b) JOIN(a,b)\n#define HAS(x) __has_include(x)\n#if WRAP(H,AS)(<optional.h>)\n#endif\n"
        );
        assert_eq!(cc_header_probes(text.as_bytes()), None, "{paste}");
    }
    assert_eq!(
        cc_header_probes(
            b"#define JOIN(a,b) a##b\n#if JOIN(__has_,include)(<optional.h>)\n#endif\n"
        ),
        None
    );
    let text = b"#define HAS(x) __has_include(x)\n#define FEATURE(x) FIXED_PREFIX_ ## x\n#if FEATURE(ENABLED) && HAS(<optional.h>)\n#endif\n";
    assert_eq!(
        cc_header_probes(text),
        Some(vec![CcHeaderProbe {
            name: "optional.h".into(),
            quoted: false
        }])
    );
    for unrelated in ["HAS_EXTRA", "PREFIX_HAS"] {
        let text = format!(
            "#define {unrelated}(x) __has_include(x)\n#define HAS(x) 0\n#define JOIN H##AS\n#if JOIN(<optional.h>)\n#endif\n"
        );
        assert_eq!(
            cc_header_probes(text.as_bytes()),
            Some(vec![]),
            "a pasted ordinary macro must not match a probe alias by substring: {unrelated}"
        );
    }
}

fn cc_header_paste_resolved(text: &[u8]) -> bool {
    let scan = cc_header_probe_scan(text).unwrap();
    let aliases = cc_header_probe_aliases(std::iter::once(&scan));
    let macro_uses = cc_inline_macro_uses(std::iter::once(&scan));
    cc_header_probe_pastes_are_resolved(std::iter::once(&scan), &macro_uses, &aliases).unwrap()
}

fn assert_indirect_paste_resolved(text: &str) {
    assert!(
        cc_header_paste_resolved(text.as_bytes()),
        "{text}: paste was refused"
    );
    assert_eq!(cc_header_probes(text.as_bytes()), Some(vec![]), "{text}");
    let temp = tempfile::tempdir().unwrap();
    let (parsed, source, _) = probing_unit(temp.path(), text);
    digest_cc_include_shadowing(&parsed, std::slice::from_ref(&source))
        .unwrap_or_else(|error| panic!("{text}: {error:#}"));
}

fn assert_indirect_paste_refused(text: &str) {
    assert!(
        !cc_header_paste_resolved(text.as_bytes()),
        "{text}: paste was resolved"
    );
    let temp = tempfile::tempdir().unwrap();
    let (parsed, source, _) = probing_unit(temp.path(), text);
    let error = digest_cc_include_shadowing(&parsed, std::slice::from_ref(&source)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("token pasting may construct a header availability probe"),
        "{text}: {error:#}"
    );
}

#[test]
fn header_probe_indirect_numeric_paste_is_not_a_probe_error() {
    for text in [
        "#define CAT_(a, b) a##b\n#define CAT(a, b) CAT_(a, b)\n#if CAT(1, 0)\nint foo(void) { return 1; }\n#endif\n",
        "#define CAT_(a, b) a##b\n#define CAT(a, b) CAT_(a, b)\n#if CAT(a, b)\nint foo(void) { return 1; }\n#endif\n",
        "#define CAT_(a, b) a##b\n#define CAT(a, b) CAT_(a, b)\n#define FEATURE(name) CAT(FEATURE_, name)\n#if !FEATURE(FOO)\nint foo(void) { return 1; }\n#endif\n",
        "#define CAT_(a, b) a##b\n#define CAT(a, b) CAT_(a, b)\nint x = CAT(1, 0);\n",
    ] {
        assert_indirect_paste_resolved(text);
    }
}

#[test]
fn header_probe_indirect_paste_that_can_spell_has_include_is_refused() {
    for text in [
        "#define CAT_(a, b) a##b\n#define CAT(a, b) CAT_(a, b)\n#if CAT(__has_, include)(<stdint.h>)\n#endif\n",
        "#define CAT_(a, b) a##b\n#define CAT(a, b) CAT_(a, b)\n#if CAT(__has_, include_next)(<stdint.h>)\n#endif\n",
        "#define CAT_(a, b) a##b\n#define CAT(a, b) CAT_(a, b)\n#define HAS(x) __has_include(x)\n#if CAT(H, AS)(<optional.h>)\n#endif\n",
        "#define CAT_(a, b) a##b\n#define CAT(a, b) CAT_(a, b)\n#if CAT(1)\n#endif\n",
        "#define CAT_(a, b) a##b\n#define CAT(a, b) CAT_(a, b)\n#if CAT(1, 0, extra)\n#endif\n",
    ] {
        assert_indirect_paste_refused(text);
    }
}

/// Clang's stdint.h builds its limits by pasting a suffix to a number, next to
/// glibc's definitions of the same names. `#if INT64_MAX == ...` left hundreds
/// of Firefox's C and C++ units uncached.
#[test]
fn header_probe_paste_onto_a_number_cannot_spell_a_probe() {
    let stdint = "#define __int_c_join(a, b) a ## b\n\
        #define __int_c(v, suffix) __int_c_join(v, suffix)\n\
        #define __uint_c(v, suffix) __int_c_join(v##U, suffix)\n\
        #define __int64_c_suffix __INT64_C_SUFFIX__\n\
        #define INT64_C(v) __int_c(v, __int64_c_suffix)\n\
        #define UINT64_C(v) __uint_c(v, __int64_c_suffix)\n\
        #define INT64_C(c) c ## L\n\
        #define UINT64_C(c) c ## UL\n\
        #define INT64_MAX INT64_C(9223372036854775807)\n\
        #define INT64_MIN (-INT64_C(9223372036854775807)-1)\n\
        #define UINT64_MAX UINT64_C(18446744073709551615)\n\
        #define __UINTPTR_MAX UINT64_MAX\n\
        #define UINTPTR_MAX __UINTPTR_MAX\n";
    for condition in [
        "INT64_MAX == 1",
        "INT64_MIN == 1",
        "UINT64_MAX == 1",
        "UINTPTR_MAX == UINT64_MAX",
    ] {
        assert_indirect_paste_resolved(&format!("{stdint}#if {condition}\n#endif\n"));
    }
    // The same helpers can still spell a probe, with or without `##` in the
    // argument.
    for probe in [
        "__int_c(__has_, include)(<optional.h>)",
        "__int_c_join(__has##_, include)(<optional.h>)",
    ] {
        assert_indirect_paste_refused(&format!(
            "{stdint}#define PROBE {probe}\n#if PROBE\n#endif\n"
        ));
    }
}

/// A macro used without arguments is followed into its body, and every way its
/// body can still reach a probe is refused.
#[test]
fn header_probe_paste_behind_an_object_macro_is_refused_when_it_can_spell_a_probe() {
    let helpers = "#define JOIN(a, b) a##b\n#define CALL(f) f(<optional.h>)\n";
    for text in [
        // The operator itself, one and two macros away.
        "#define OP JOIN(__has_, include)\n#if CALL(OP)\n#endif\n",
        "#define OP JOIN(__has_, include)\n#define OUTER OP\n#if CALL(OUTER)\n#endif\n",
        // An operand that is a macro may expand to any text.
        "#define TAIL include\n#define OP JOIN(__has_, TAIL)\n#if CALL(OP)\n#endif\n",
        // The helper's name alone: its arguments come from somewhere else.
        "#define OP JOIN\n#define APPLY(f, args) f args\n#if APPLY(OP, (__has_, include))(<optional.h>)\n#endif\n",
        // Only the second definition can spell it.
        "#define OP 1\n#define OP JOIN(__has_, include)\n#if CALL(OP)\n#endif\n",
        // A macro that reaches itself is not followed forever.
        "#define OP JOIN(1, 2) LOOP\n#define LOOP OP JOIN(__has_, include)\n#if CALL(OP)\n#endif\n",
        // An operand pasted in the argument, by name and by value.
        "#define HALF(x) JOIN(x##has_, include)\n#if HALF(__)(<optional.h>)\n#endif\n",
        "#define AB __has_\n#define TWICE(x, y) JOIN(x, y)\n#define OP TWICE(A##B, include)\n#if CALL(OP)\n#endif\n",
        // Nothing asks the store for `AB`, so it may be a macro not seen here.
        "#define TWICE(x, y) JOIN(x, y)\n#define OP TWICE(A##B, include)\n#if CALL(OP)\n#endif\n",
        "#define HALF(x) JOIN(x##_, include)\n#if HALF(1 + 2)\n#endif\n",
        // The pasted name is a macro that pastes the probe. `ZERO` is there
        // because a bare use beside the paste must not decide the answer.
        "#define FOO(x) __has_ ## include(x)\n#if JOIN(FO, O)(<optional.h>)\n#endif\n",
        "#define FOO(x) __has_ ## include(x)\n#define ZERO 0\n#define WRAP(a, b) ZERO + JOIN(a, b)\n#if WRAP(FO, O)(<optional.h>)\n#endif\n",
        "#define FOO __has_ ## include\n#define OP FO ## O\n#if CALL(OP)\n#endif\n",
        // The number is followed by the half that the next paste completes.
        "#define TAIL 2 __has_\n#define HALF(p) JOIN(1##p, include)\n#define OUTER(x) HALF(x)\n#if CALL(OUTER(TAIL))\n#endif\n",
    ] {
        assert_indirect_paste_refused(&format!("{helpers}{text}"));
    }
    for text in [
        "#define OP JOIN(1, 2)\n#define OUTER OP\n#if OUTER\n#endif\n",
        "#define SUFFIX L\n#define OP JOIN(1, SUFFIX)\n#if OP\n#endif\n",
        "#define HALF(x) JOIN(x##U, L)\n#if HALF(7)\n#endif\n",
        // Passed by name, so only its body shows that it pastes a number.
        "#define HALF(x, y) JOIN(x##U, y)\n#define OVER(n) (n > HALF(7, include))\n#if CALL(OVER)\n#endif\n",
        // Passed by name, and no argument can make its paste a probe.
        "#define FIX(x) FIXED_ ## x\n#if CALL(FIX)\n#endif\n",
        // The pasted name is a macro whose own paste is harmless.
        "#define FOO(x) FIXED_ ## x\n#if JOIN(FO, O)(1)\n#endif\n",
    ] {
        assert_indirect_paste_resolved(&format!("{helpers}{text}"));
    }
}

/// Macros that share helpers form a graph with 2^40 paths here. Each is
/// followed once, so a key is not held up by walking them all.
#[test]
fn header_probe_paste_follows_a_shared_object_macro_once() {
    let mut text = String::from("#define JOIN(a, b) a##b\n#define A0 1\n#define B0 1\n");
    for level in 1..=40 {
        let below = level - 1;
        text.push_str(&format!(
            "#define A{level} A{below} B{below}\n#define B{level} B{below} A{below}\n"
        ));
    }
    text.push_str("#define CALL(f) f(<optional.h>)\n#define OP A40 JOIN(__has_, include)\n#if CALL(OP)\n#endif\n");
    assert_indirect_paste_refused(&text);
}

#[test]
fn header_probe_paste_refuses_a_macro_chain_too_deep_to_follow() {
    let chain = |depth: usize| {
        let mut text = String::from("#define JOIN(a, b) a##b\n#define Z1 JOIN(1, 2)\n");
        for level in 2..=depth {
            text.push_str(&format!("#define Z{level} Z{}\n", level - 1));
        }
        // Its arguments could spell a probe, so `WRAP` is followed.
        text.push_str(&format!(
            "#define WRAP(a, b) Z{depth} JOIN(a, b)\n#if WRAP(3, 4)\n#endif\n"
        ));
        text
    };
    // `WRAP` itself is the first of the macros followed.
    assert_indirect_paste_resolved(&chain(CC_PASTE_FOLLOW_DEPTH - 1));
    assert_indirect_paste_refused(&chain(CC_PASTE_FOLLOW_DEPTH));
    assert_indirect_paste_refused(&chain(100_000));
}

#[test]
fn header_probe_scanner_binds_constant_arguments_to_token_paste_helpers() {
    let text = b"#define JOIN3(a,b,c) a##b##c\n#define INT_MAX_FOR(n) JOIN3(INT,n,_MAX)\n#define INT64_MAX 1\n#define HAS(x) __has_include(x)\n#if INT_MAX_FOR(64) && HAS(<optional.h>)\n#endif\n";
    assert_eq!(
        cc_header_probes(text),
        Some(vec![CcHeaderProbe {
            name: "optional.h".into(),
            quoted: false
        }])
    );
    let text = b"#define JOIN3(a,b,c) a##b##c\n#define INT64_MAX 1\n#define HAS(x) __has_include(x)\n#if JOIN3(INT,64,_MAX) && HAS(<optional.h>)\n#endif\n";
    assert_eq!(
        cc_header_probes(text),
        Some(vec![CcHeaderProbe {
            name: "optional.h".into(),
            quoted: false
        }])
    );
    for text in [
        "#define JOIN(a,b) a##b\n#define ARG H\n#define HAS(x) __has_include(x)\n#if JOIN(ARG,AS)(<optional.h>)\n#endif\n",
        "#define JOIN(a,b,...) a##b##__VA_ARGS__\n#define HAS(x) __has_include(x)\n#if JOIN(H,A,S,,)(<optional.h>)\n#endif\n",
        "#define JOIN(a,b) a##b\n#define JOIN(a,b) OTHER(a,b)\n#define HAS(x) __has_include(x)\n#if JOIN(X,Y)(<optional.h>)\n#endif\n",
        "#define JOIN(a,b) a##b\n#define WRAP(...) JOIN(__VA_ARGS__,AS)\n#define HAS(x) __has_include(x)\n#if WRAP(H)(<optional.h>)\n#endif\n",
        "#define JOIN(a,b) a##b\n#define WRAP($) JOIN($,AS)\n#define HAS(x) __has_include(x)\n#if WRAP(H)(<optional.h>)\n#endif\n",
        "#define JOIN$(a,b) a##b\n#define HAS(x) __has_include(x)\n#if JOIN$(H,AS)(<optional.h>)\n#endif\n",
        "#define $JOIN(a,b) a##b\n#define HAS(x) __has_include(x)\n#if $JOIN(H,AS)(<optional.h>)\n#endif\n",
    ] {
        assert_eq!(cc_header_probes(text.as_bytes()), None, "{text}");
    }
}

/// The Windows SDK's specstrings_strict.h, which every unit that includes
/// windows.h reads, names macros with `$`; refusing them left every C and C++
/// unit of a Windows target uncached.
#[test]
fn header_probe_scanner_reads_dollars_as_part_of_a_name() {
    let text = b"#define __allowed(p) __$allowed_##p\n#define __$allowed_as_global_decl /* empty */\n#define __$allowed_as_statement_with_arg(x) __pragma(warning(push)) __pragma(warning(pop))\n#define __$allowed_as_statement __$allowed_as_statement_with_arg(1)\nint x;\n";
    assert_eq!(cc_header_probes(text), Some(Vec::new()));
    // A probe behind such a name is still a probe.
    for text in [
        "#define HAS$ __has_include\n#if HAS$(<optional.h>)\n#endif\n",
        "#define $HAS(x) __has_include(x)\n#if $HAS(<optional.h>)\n#endif\n",
        "#define H$S(x) __has_include(x)\n#if H$S(<optional.h>)\n#endif\n",
    ] {
        assert_eq!(
            cc_header_probes(text.as_bytes()),
            Some(vec![CcHeaderProbe {
                name: "optional.h".into(),
                quoted: false
            }]),
            "{text}"
        );
    }
    // And so is one its body builds by pasting a dollar name's parts.
    let text = b"#define J$(a,b) a##b\n#define $HAS(x) __has_include(x)\n#if J$($H,AS)(<optional.h>)\n#endif\n";
    assert_eq!(cc_header_probes(text), None);
}

#[test]
fn header_probe_macro_parameters_shadow_global_paste_helpers() {
    let text = b"#define JOIN(a,b) a##b\n#define SAFE(JOIN) (JOIN)\n#define HAS(x) __has_include(x)\n#if SAFE(1) && HAS(<optional.h>)\n#endif\n";
    assert_eq!(
        cc_header_probes(text),
        Some(vec![CcHeaderProbe {
            name: "optional.h".into(),
            quoted: false
        }])
    );
}

#[test]
fn header_probe_scanner_keeps_fixed_prefixes_on_parenthesized_paste_chains() {
    let text = b"#define HAS(x) __has_include(x)\n#define PREFIX_HAS 1\n#define CHECK(a,b) (PREFIX_ ## a ## b)\n#if CHECK(H,AS) && HAS(<optional.h>)\n#endif\n";
    assert_eq!(
        cc_header_probes(text),
        Some(vec![CcHeaderProbe {
            name: "optional.h".into(),
            quoted: false
        }])
    );
}

#[test]
fn header_probe_scanner_does_not_treat_cpp_control_flow_as_a_directive() {
    let text = b"#define JOIN(a,b) a##b\n#define HAS(x) __has_include(x)\nint HAS;\nint f(void) {\nif (JOIN(H,AS)) return 1;\nreturn 0;\n}\n#if HAS(<optional.h>)\n#endif\n";
    assert_eq!(
        cc_header_probes(text),
        Some(vec![CcHeaderProbe {
            name: "optional.h".into(),
            quoted: false
        }])
    );
}

#[test]
fn header_probe_macro_arguments_keep_nested_commas_inside_the_argument() {
    let tokens: &[&[u8]] = &[
        b"CALL", b"(", b"FN", b"(", b"1", b",", b"2", b")", b",", b"TAIL", b")",
    ];
    assert_eq!(
        cc_header_macro_use(tokens, 0).arguments,
        Some(vec![
            vec!["FN", "(", "1", ",", "2", ")"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            vec!["TAIL".to_owned()],
        ])
    );
    assert!(cc_header_macro_use(&tokens[..7], 0).arguments.is_none());
    assert!(cc_header_macro_use(&[b"BARE"], 0).arguments.is_none());
}

#[test]
fn header_probe_scanner_refuses_wrong_arity_even_in_an_inactive_branch() {
    for arguments in ["H", "", "H,AS,EXTRA"] {
        let text = format!(
            "#define JOIN(a,b) a##b\n#define HAS(x) __has_include(x)\n#if 0\n#if JOIN({arguments})(<optional.h>)\n#endif\n#endif\n"
        );
        assert_eq!(cc_header_probes(text.as_bytes()), None, "{arguments}");
    }
}

#[test]
fn header_probe_identifiers_exclude_numbers_and_literal_tokens() {
    for name in ["HAS_INCLUDE", "_HAS", "has2", "HAS$", "__$allowed"] {
        assert!(cc_header_probe_identifier(name.as_bytes()), "{name}");
    }
    for token in ["", "7", "2HAS", "HAS(x)", "u8\"HAS\"", ","] {
        assert!(!cc_header_probe_identifier(token.as_bytes()), "{token}");
    }
}

#[test]
fn header_probe_aliases_from_compiler_definitions_follow_header_availability() {
    let temp = tempfile::tempdir().unwrap();
    let (mut parsed, source, include) =
        probing_unit(temp.path(), "#if HAS(<optional.h>)\n#endif\n");
    for (name, value) in [("HAS", "__has_include"), ("HAS(x)", "__has_include(x)")] {
        parsed.defines = vec![(name.into(), Some(value.into()))];
        assert!(probed_header_moves_the_key(
            &parsed,
            std::slice::from_ref(&source),
            &include.join("optional.h")
        ));
    }
    fs::write(&source, "#if HAVE\n#endif\n").unwrap();
    parsed.defines = vec![("HAVE".into(), Some("__has_include(<optional.h>)".into()))];
    assert!(probed_header_moves_the_key(
        &parsed,
        std::slice::from_ref(&source),
        &include.join("optional.h")
    ));
    let sub = temp.path().join("elsewhere");
    fs::create_dir(&sub).unwrap();
    let header = sub.join("probe.h");
    fs::write(&header, "#if HAVE\n#endif\n").unwrap();
    parsed.defines = vec![("HAVE".into(), Some("__has_include(\"optional.h\")".into()))];
    assert!(digest_cc_include_shadowing(&parsed, &[source.clone(), header]).is_err());
    fs::write(&source, "#if HAS(HEADER)\n#endif\n").unwrap();
    parsed.defines = vec![("HAS(x)".into(), Some("__has_include(x)".into()))];
    assert!(digest_cc_include_shadowing(&parsed, &[source]).is_err());
}

#[test]
fn header_probe_scanner_refuses_quoted_probes_inside_macro_bodies() {
    for body in ["__has_include(\"optional.h\")", "HAS(\"optional.h\")"] {
        let text =
            format!("#define HAS(x) __has_include(x)\n#define HAVE {body}\n#if HAVE\n#endif\n");
        assert!(cc_header_probes(text.as_bytes()).is_none(), "{body}");
    }
}

#[test]
fn header_probe_scanner_keeps_each_probe_in_an_expression() {
    for text in [
        "#if __has_include(\"first.h\") || __has_include(<second.h>)\n",
        "#if __has_include_next(\"first.h\") && __has_include(<second.h>)\n",
    ] {
        assert_eq!(
            cc_header_probes(text.as_bytes()),
            Some(vec![
                CcHeaderProbe {
                    name: "first.h".into(),
                    quoted: true,
                },
                CcHeaderProbe {
                    name: "second.h".into(),
                    quoted: false,
                },
            ]),
            "{text}",
        );
    }
}

#[test]
fn header_probe_feature_tests_after_other_conditions_are_not_probes() {
    for feature in [
        "(FEATURE > 1) && defined(__has_include)",
        "(FEATURE > 1) && defined __has_include",
        "(FEATURE > 1) && defined(__has_include_next)",
    ] {
        let text = format!("#if {feature} && __has_include(<optional.h>)\n#endif\n");
        assert_eq!(
            cc_header_probes(text.as_bytes()),
            Some(vec![CcHeaderProbe {
                name: "optional.h".into(),
                quoted: false
            }]),
            "{feature}"
        );
    }
}

#[test]
fn header_probe_scanner_does_not_treat_arithmetic_as_comments() {
    for text in [
        "#if 4 / 2 && __has_include(<optional.h>)\n",
        "#if 2*2 && __has_include(<optional.h>)\n",
    ] {
        assert_eq!(
            cc_header_probes(text.as_bytes()),
            Some(vec![CcHeaderProbe {
                name: "optional.h".into(),
                quoted: false,
            }]),
            "{text}",
        );
    }
}

#[test]
fn header_probe_scanner_refuses_empty_or_multiline_names() {
    for text in [
        "#if __has_include(\"\")\n",
        "#if __has_include(<>)\n",
        "#if __has_include(\"first\nsecond.h\")\n",
        "#if __has_include(<first\nsecond.h>)\n",
    ] {
        assert_eq!(cc_header_probes(text.as_bytes()), None, "{text}");
    }
}

#[test]
fn header_probe_scanner_reads_tokens_and_comments() {
    let text = br##"// __has_include(MACRO)
        /* __has_include(OTHER) */
        const char *s = "__has_include(STRING)";
        const char *r = R"tag(__has_include(RAW))tag";
        int prefix__has_include(int);
        # /* comment */ define __has_include(x) 0
        #if defined /* feature */ (__has_include)
        #if __has_include /* gap */ ( /* arg */ <a.h> /* close */ )
        #elif __has_include_next("b.h")
        #endif
    "##;
    assert_eq!(
        cc_header_probes(text),
        Some(vec![
            CcHeaderProbe {
                name: "a.h".into(),
                quoted: false
            },
            CcHeaderProbe {
                name: "b.h".into(),
                quoted: true
            },
        ])
    );
    for text in [
        "#define CHECK __has_include\n#if CHECK(HEADER)\n",
        "#if __has_include(/* comment */ HEADER)\n",
        "#if __has_include(\"unterminated)\n",
        "#if __has_include(<bad.h> EXTRA)\n",
        "#if __has_inc??/\nlude(<optional.h>)\n",
    ] {
        assert_eq!(cc_header_probes(text.as_bytes()), None, "{text}");
    }
}

#[test]
fn quoted_probe_outside_user_dirs_and_relocated_probe_have_the_same_resolution() {
    let _lock = crate::test_support::process_state_test_lock();
    let temp = tempfile::tempdir().unwrap();
    let mut digests = Vec::new();
    for copy in ["a", "b"] {
        let root = temp.path().join(copy);
        fs::create_dir_all(&root).unwrap();
        let (parsed, source, _) = probing_unit(&root, "int x;\n");
        let elsewhere = root.join("elsewhere");
        fs::create_dir(&elsewhere).unwrap();
        let header = elsewhere.join("probe.h");
        fs::write(&header, "#if __has_include(\"optional.h\")\n#endif\n").unwrap();
        let inputs = [source, header];
        let names =
            cc_shadowing_names(&parsed, &inputs, &crate::cache_key::FileHasher::new()).unwrap();
        let before = digest_cc_shadowing_names(&parsed, &names).unwrap();
        let optional = elsewhere.join("optional.h");
        fs::write(&optional, "#define VALUE 23\n").unwrap();
        let after = digest_cc_shadowing_names(&parsed, &names).unwrap();
        assert_ne!(
            before, after,
            "quoted probes search the enclosing header's directory"
        );
        fs::write(&optional, "#define VALUE 31\n").unwrap();
        assert_eq!(
            after,
            digest_cc_shadowing_names(&parsed, &names).unwrap(),
            "availability alone does not depend on header contents"
        );
        digests.push((before, after));
    }
    assert_eq!(
        digests[0], digests[1],
        "local lookup paths must not bind a portable key"
    );
}

#[test]
fn include_next_notices_a_later_candidate_even_when_the_first_still_exists() {
    let _lock = crate::test_support::process_state_test_lock();
    let temp = tempfile::tempdir().unwrap();
    let (mut parsed, source, first) = probing_unit(
        temp.path(),
        "#if __has_include_next(<optional.h>)\n#endif\n",
    );
    let later = temp.path().join("later");
    fs::create_dir(&later).unwrap();
    parsed.includes.push(later.clone());
    fs::write(first.join("optional.h"), "int x;\n").unwrap();
    let names =
        cc_shadowing_names(&parsed, &[source], &crate::cache_key::FileHasher::new()).unwrap();
    let before = digest_cc_shadowing_names(&parsed, &names).unwrap();
    fs::write(later.join("optional.h"), "int y;\n").unwrap();
    assert_ne!(before, digest_cc_shadowing_names(&parsed, &names).unwrap());
}

#[cfg(unix)]
#[test]
fn a_probe_rechecks_a_symlink_whose_target_appears_after_the_key() {
    let _lock = crate::test_support::process_state_test_lock();
    let temp = tempfile::tempdir().unwrap();
    let (parsed, source, include) =
        probing_unit(temp.path(), "#if __has_include(<optional.h>)\n#endif\n");
    // Outside every listed directory, so only the probe's own stamp can
    // notice the target appearing.
    let elsewhere = temp.path().join("elsewhere");
    fs::create_dir(&elsewhere).unwrap();
    let target = elsewhere.join("target");
    std::os::unix::fs::symlink(&target, include.join("optional.h")).unwrap();
    for dir in [&include, &temp.path().to_path_buf()] {
        settle(dir);
    }
    let names =
        cc_shadowing_names(&parsed, &[source], &crate::cache_key::FileHasher::new()).unwrap();
    let (digest, stamps) = digest_cc_shadowing_names_stamped(&parsed, &names, None).unwrap();
    assert!(
        stamps.as_ref().is_some_and(|stamps| stamps
            .iter()
            .any(|(_, stamp)| *stamp == CcListingStamp::Available(false))),
        "settled directories vouch for a probed unit, with the probe stamped beside them"
    );
    let compiler = CcCompiler::new();
    compiler
        .pending_include_dir_digest
        .replace(Some(PendingIncludeDirDigest {
            digest,
            names: Some(names),
            stamps,
            order: None,
            lookups: None,
        }));
    assert!(compiler.include_dir_names_still_match(&parsed));
    fs::write(&target, "int value;\n").unwrap();
    assert!(!compiler.include_dir_names_still_match(&parsed));
}

#[test]
fn an_availability_stamp_holds_only_while_the_answer_is_unchanged() {
    let temp = tempfile::tempdir().unwrap();
    let candidate = temp.path().join("optional.h");
    assert!(CcListingStamp::Available(false).holds(&candidate));
    assert!(!CcListingStamp::Available(true).holds(&candidate));
    fs::write(&candidate, "int x;\n").unwrap();
    assert!(CcListingStamp::Available(true).holds(&candidate));
    assert!(!CcListingStamp::Available(false).holds(&candidate));
}

#[cfg(unix)]
#[test]
fn an_absent_stamp_breaks_when_a_dangling_symlink_appears() {
    let temp = tempfile::tempdir().unwrap();
    let missing = temp.path().join("missing");
    let stamp = CcListingStamp::take(&missing).unwrap();
    assert_eq!(stamp, CcListingStamp::Absent);
    assert!(stamp.holds(&missing));
    std::os::unix::fs::symlink(temp.path().join("nowhere"), &missing).unwrap();
    assert!(!stamp.holds(&missing));
    assert_eq!(CcListingStamp::take(&missing), None);
}

#[cfg(unix)]
#[test]
fn header_probe_availability_preserves_filesystem_errors() {
    let temp = tempfile::tempdir().unwrap();
    let link = temp.path().join("loop");
    std::os::unix::fs::symlink(&link, &link).unwrap();
    let nested = link.join("optional.h");
    for candidate in [&link, &nested] {
        assert!(
            cc_header_probe_available(candidate, None).is_err(),
            "a symlink loop is not a missing header: {}",
            candidate.display(),
        );
    }
}

#[test]
fn a_header_appearing_during_key_discovery_blocks_publication_without_reading_it() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("optional.h");
    let mut hasher = crate::cache_key::FileHasher::new();
    hasher.arm_too_new_guard(1, 0);
    assert!(!cc_header_probe_available(&path, Some(&hasher)).unwrap());
    assert!(!hasher.inputs_changed_since_keyed());
    fs::write(&path, "#define VALUE 23\n").unwrap();
    assert!(cc_header_probe_available(&path, Some(&hasher)).unwrap());
    assert!(hasher.inputs_changed_since_keyed());
    assert_eq!(hasher.stats().bytes_hashed, 0);
}

#[cfg(unix)]
#[test]
fn a_new_symlink_to_an_old_header_also_blocks_memo_publication() {
    let temp = tempfile::tempdir().unwrap();
    let target = temp.path().join("old.h");
    let link = temp.path().join("optional.h");
    fs::write(&target, "int value;\n").unwrap();
    crate::test_support::settle_writes(&[&target]);
    let mut hasher = crate::cache_key::FileHasher::new();
    hasher.arm_too_new_guard(crate::cache_key::stamp_clock_ns(), 0);
    assert!(cc_header_probe_available(&target, Some(&hasher)).unwrap());
    assert!(!hasher.inputs_changed_since_keyed());
    std::os::unix::fs::symlink(&target, &link).unwrap();
    assert!(cc_header_probe_available(&link, Some(&hasher)).unwrap());
    assert!(hasher.inputs_changed_since_keyed());
    assert_eq!(hasher.stats().bytes_hashed, 0);
}

#[test]
fn include_dir_digest_changes_when_an_earlier_dir_gains_a_header() {
    let temp = tempfile::tempdir().unwrap();
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&second).unwrap();
    fs::write(second.join("header.h"), "#define A 1\n").unwrap();
    let source = temp.path().join("unit.c");
    fs::write(&source, "#include \"header.h\"\nint x;\n").unwrap();

    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        first.to_str().unwrap(),
        "-I",
        second.to_str().unwrap(),
    ]))
    .unwrap();
    let before = digest_cc_include_dir_names(&parsed).unwrap();
    fs::write(first.join("header.h"), "#define A 2\n").unwrap();
    let after = digest_cc_include_dir_names(&parsed).unwrap();
    assert_ne!(
        before, after,
        "a header appearing in an earlier -I dir must change the name digest"
    );
}

#[test]
fn include_dir_digest_ignores_object_and_dep_files() {
    let temp = tempfile::tempdir().unwrap();
    let include = temp.path().join("inc");
    fs::create_dir(&include).unwrap();
    fs::write(include.join("header.h"), "int h;\n").unwrap();
    let source = temp.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        include.to_str().unwrap(),
    ]))
    .unwrap();
    let before = digest_cc_include_dir_names(&parsed).unwrap();
    fs::write(include.join("header.o"), "obj").unwrap();
    fs::write(include.join("header.obj"), "obj").unwrap();
    fs::write(include.join("header.d"), "deps").unwrap();
    fs::write(include.join("header.pp"), "deps").unwrap();
    fs::write(include.join("libfoo.a"), "ar").unwrap();
    let after = digest_cc_include_dir_names(&parsed).unwrap();
    assert_eq!(
        before, after,
        "sibling compile products must not churn the key"
    );
}

#[test]
fn include_dir_digest_overflow_is_fail_closed() {
    let temp = tempfile::tempdir().unwrap();
    let include = temp.path().join("inc");
    fs::create_dir(&include).unwrap();
    for i in 0..3 {
        fs::write(include.join(format!("h{i}.h")), "int h;\n").unwrap();
    }
    let source = temp.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        include.to_str().unwrap(),
    ]))
    .unwrap();
    let err = digest_cc_include_dir_names_capped(&parsed, 2).unwrap_err();
    assert!(
        err.to_string().contains("exceeded 2"),
        "overflow must fail closed, got {err}"
    );
}

#[test]
fn include_dir_digest_tracks_iquote_dirs() {
    let temp = tempfile::tempdir().unwrap();
    let quote = temp.path().join("quote");
    fs::create_dir(&quote).unwrap();
    let source = temp.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-iquote",
        quote.to_str().unwrap(),
    ]))
    .unwrap();
    let before = digest_cc_include_dir_names(&parsed).unwrap();
    fs::write(quote.join("local.h"), "int q;\n").unwrap();
    let after = digest_cc_include_dir_names(&parsed).unwrap();
    assert_ne!(
        before, after,
        "-iquote dirs must participate in the name digest"
    );
}

#[test]
fn cc_flag_dir_values_reads_separated_and_equals_forms() {
    let rest = [
        "-iquote".to_string(),
        "/q".to_string(),
        "-isystem=/sys".to_string(),
        "-isysroot".to_string(),
        "/sdk".to_string(),
        "-isystem=".to_string(),
    ];
    assert_eq!(cc_flag_dir_values(&rest, "-iquote"), ["/q"]);
    assert_eq!(cc_flag_dir_values(&rest, "-isystem"), ["/sys"]);
    assert_eq!(cc_flag_dir_values(&rest, "-isysroot"), ["/sdk"]);
    assert!(cc_flag_dir_values(&rest, "-idirafter").is_empty());
}

#[test]
fn cc_flag_dir_values_reads_the_joined_form() {
    let rest = [
        "-isystem/sys/one".to_string(),
        "-isystem".to_string(),
        "/sys/two".to_string(),
        "-iquote/q".to_string(),
        "-isysroot/sdk".to_string(),
        "-isystem-after".to_string(),
        "/after".to_string(),
    ];
    assert_eq!(
        cc_flag_dir_values(&rest, "-isystem"),
        ["/sys/one", "/sys/two"]
    );
    assert_eq!(cc_flag_dir_values(&rest, "-iquote"), ["/q"]);
    assert_eq!(cc_flag_dir_values(&rest, "-isysroot"), ["/sdk"]);
}

#[test]
fn joined_quote_and_after_dirs_can_start_with_a_hyphen() {
    let rest = s(&["-iquote-headers", "-idirafter-after", "-isystem-after"]);
    assert_eq!(cc_flag_dir_values(&rest, "-iquote"), ["-headers"]);
    assert_eq!(cc_flag_dir_values(&rest, "-idirafter"), ["-after"]);
    assert!(cc_flag_dir_values(&rest, "-isystem").is_empty());
}

#[test]
fn joined_quote_dir_with_a_hyphen_tracks_shadowing() {
    let _lock = crate::test_support::process_state_test_lock();
    let shadowing_digest = |parsed: &CcArgs, inputs: &[PathBuf]| {
        let names = cc_shadowing_names(parsed, inputs, &crate::cache_key::FileHasher::new())?;
        digest_cc_shadowing_names(parsed, &names)
    };
    // A relative joined value must begin with `-` to exercise this spelling.
    // Use a unique directory in the current directory without changing the
    // process cwd, which would race other tests.
    let quote = tempfile::Builder::new()
        .prefix("-headers-")
        .tempdir_in(".")
        .unwrap();
    let quote_name = quote.path().file_name().unwrap().to_str().unwrap();
    let temp = tempfile::tempdir().unwrap();
    let fallback = temp.path().join("fallback");
    fs::create_dir(&fallback).unwrap();
    let read = fallback.join("header.h");
    let source = temp.path().join("unit.c");
    fs::write(&read, "#define VALUE 1\n").unwrap();
    fs::write(&source, "#include \"header.h\"\nint x = VALUE;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        &format!("-iquote{quote_name}"),
        "-I",
        fallback.to_str().unwrap(),
    ]))
    .unwrap();
    assert!(parsed.refuse_reasons(&[]).is_empty());
    let inputs = vec![source.clone(), read.clone()];
    let before = shadowing_digest(&parsed, &inputs).unwrap();
    let walked_before = digest_cc_include_dir_names(&parsed).unwrap();

    let shadow = quote.path().join("header.h");
    fs::write(&shadow, "#define VALUE 2\n").unwrap();
    assert_ne!(
        shadowing_digest(&parsed, &inputs).unwrap(),
        before,
        "a joined quote directory must invalidate an old header resolution"
    );
    assert_ne!(
        digest_cc_include_dir_names(&parsed).unwrap(),
        walked_before,
        "the fallback directory walk must include the joined quote directory"
    );
    assert_eq!(fs::read_to_string(&read).unwrap(), "#define VALUE 1\n");
    fs::remove_file(shadow).unwrap();
    assert_eq!(shadowing_digest(&parsed, &inputs).unwrap(), before);
    assert_eq!(digest_cc_include_dir_names(&parsed).unwrap(), walked_before);
}

#[test]
fn joined_include_dir_flags_are_not_refused() {
    // Build scripts pass `-isystem<dir>` through `cc::Build::flag`; every
    // such compile passed through as an unsupported flag.
    for flag in [
        "-isystem/opt/libcxx/include",
        "-isystemrelative/include",
        "-iquote/opt/q",
        "-iquote-headers",
        "-idirafter/opt/after",
        "-idirafter-headers",
    ] {
        let descs = refuse_descriptions(&["clang++", "-c", flag, "a.cc"]);
        assert!(
            !descs.iter().any(|d| d.contains("unsupported flag")),
            "{flag} is an include directory, got: {descs:?}"
        );
    }
    // clang's `-isystem-after` is another flag, not `-isystem` joined to
    // `-after`, and GCC reads `-isystem=<dir>` relative to the sysroot.
    for args in [
        ["clang++", "-c", "-isystem-after", "/opt/a", "a.cc"],
        ["clang++", "-c", "-isystem=/opt/a", "-DX", "a.cc"],
        ["clang++", "-c", "-iquote=/opt/q", "-DX", "a.cc"],
        ["clang++", "-c", "-idirafter=/opt/d", "-DX", "a.cc"],
    ] {
        let descs = refuse_descriptions(&args);
        assert!(
            descs.iter().any(|d| d.contains("unsupported flag")),
            "{args:?} must still refuse, got: {descs:?}"
        );
    }
}

#[test]
fn joined_sysroot_indirect_include_dirs_stay_refused() {
    // These are literal argv values, not environment-variable substitutions.
    // GCC resolves `$SYSROOT` relative to its sysroot; kache does not model
    // that search directory in its shadowing checks.
    for flag in [
        "-isystem$SYSROOT/include",
        "-iquote$SYSROOT/include",
        "-idirafter$SYSROOT/include",
    ] {
        for compiler in ["gcc", "clang"] {
            let descs = refuse_descriptions(&[compiler, "-c", flag, "a.c"]);
            assert!(
                descs.iter().any(|d| d.contains("unsupported flag")),
                "{compiler} {flag} must refuse, got: {descs:?}"
            );
        }
    }
}

#[test]
fn include_dir_digest_isystem_on_source_dir_is_exempt() {
    let _lock = crate::test_support::process_state_test_lock();
    let temp = tempfile::tempdir().unwrap();
    let srcdir = temp.path().join("src");
    fs::create_dir(&srcdir).unwrap();
    let source = srcdir.join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    for include_args in [
        s(&["-isystem", srcdir.to_str().unwrap()]),
        vec![format!("-isystem{}", srcdir.display())],
    ] {
        let mut argv = s(&["cc", "-c", source.to_str().unwrap()]);
        argv.extend(include_args);
        let parsed = CcArgs::parse(&argv).unwrap();
        let before = digest_cc_include_dir_names(&parsed).unwrap();
        let header = srcdir.join("next_to_source.h");
        fs::write(&header, "int n;\n").unwrap();
        let after = digest_cc_include_dir_names(&parsed).unwrap();
        assert_eq!(
            before, after,
            "-isystem on the source directory must exempt names next to the source: {argv:?}"
        );
        fs::remove_file(header).unwrap();
    }
}

#[test]
fn include_dir_digest_missing_dir_is_empty_not_an_error() {
    let temp = tempfile::tempdir().unwrap();
    let missing = temp.path().join("no-such-inc");
    let source = temp.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        missing.to_str().unwrap(),
    ]))
    .unwrap();
    digest_cc_include_dir_names(&parsed)
        .expect("ENOENT include dir must hash as empty, not fail closed");
}

#[test]
fn include_dir_digest_accepts_a_walk_that_hits_the_cap_exactly() {
    let temp = tempfile::tempdir().unwrap();
    let include = temp.path().join("inc");
    fs::create_dir(&include).unwrap();
    for i in 0..2 {
        fs::write(include.join(format!("h{i}.h")), "int h;\n").unwrap();
    }
    // Source lives in the include dir so the walk is one directory:
    // unit.c + two headers = 3 names.
    let source = include.join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        include.to_str().unwrap(),
    ]))
    .unwrap();
    digest_cc_include_dir_names_capped(&parsed, 3)
        .expect("a walk of exactly `cap` names must succeed");
}

#[test]
fn include_dir_digest_counts_nested_directories_toward_the_cap() {
    let temp = tempfile::tempdir().unwrap();
    let srcdir = temp.path().join("src");
    let include = temp.path().join("inc");
    let nested = include.join("nested");
    fs::create_dir_all(&srcdir).unwrap();
    fs::create_dir_all(&nested).unwrap();
    fs::write(nested.join("h.h"), "int h;\n").unwrap();
    let source = srcdir.join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        include.to_str().unwrap(),
    ]))
    .unwrap();
    // source parent (unit.c) + include subdir + nested header = 3 names.
    // Cap 2 must overflow, including if the subdir increment is mutated
    // to `*=` (which would otherwise stay under the cap).
    let err = digest_cc_include_dir_names_capped(&parsed, 2).unwrap_err();
    assert!(
        err.to_string().contains("exceeded 2"),
        "the nested directory itself must count, got {err}"
    );
}

#[test]
fn include_dir_digest_counts_an_empty_subdir_at_exact_cap() {
    let temp = tempfile::tempdir().unwrap();
    let include = temp.path().join("inc");
    fs::create_dir_all(include.join("empty")).unwrap();
    fs::write(include.join("h.h"), "int h;\n").unwrap();
    let source = include.join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        include.to_str().unwrap(),
    ]))
    .unwrap();
    // unit.c + h.h + empty/ = 3 names. Cap 3 must succeed; `>= cap`
    // on the subdir increment would overflow one too early.
    digest_cc_include_dir_names_capped(&parsed, 3)
        .expect("file + empty subdir at exact cap must succeed");
}

#[test]
fn include_dir_digest_ignores_empty_sdkroot() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(String, String)>(),
        Some(temp.path().to_path_buf()),
        None,
        temp.path().to_path_buf(),
    );
    let mut parsed = CcArgs::parse_for(&s(&["cc", "-c", source.to_str().unwrap()]), &env).unwrap();
    let unset = digest_cc_include_dir_names(&parsed).unwrap();
    parsed.invocation_env.set("SDKROOT", "");
    let empty = digest_cc_include_dir_names(&parsed).unwrap();
    assert_eq!(
        unset, empty,
        "empty SDKROOT must not become an include root"
    );
}

#[test]
fn include_dir_digest_exempts_an_existing_sdkroot_directory() {
    let _lock = crate::test_support::process_state_test_lock();
    let temp = tempfile::tempdir().unwrap();
    let sdk = temp.path().join("sdk");
    let srcdir = temp.path().join("src");
    fs::create_dir(&sdk).unwrap();
    fs::create_dir(&srcdir).unwrap();
    let source = srcdir.join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    unsafe { std::env::set_var("SDKROOT", &sdk) };
    let parsed = CcArgs::parse(&s(&["cc", "-c", source.to_str().unwrap()])).unwrap();
    let before = digest_cc_include_dir_names(&parsed).unwrap();
    fs::write(sdk.join("sdk.h"), "int s;\n").unwrap();
    let after = digest_cc_include_dir_names(&parsed).unwrap();
    unsafe { std::env::remove_var("SDKROOT") };
    assert_eq!(
        before, after,
        "headers under SDKROOT must not change the user include-dir digest"
    );
}

#[test]
fn include_dir_names_still_match_is_false_without_a_snapshot() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&["cc", "-c", source.to_str().unwrap()])).unwrap();
    assert!(
        !CcCompiler::new().include_dir_names_still_match(&parsed),
        "no key snapshot means the names must not be treated as matching"
    );
}

#[test]
fn include_dir_digest_skips_isystem_roots() {
    let temp = tempfile::tempdir().unwrap();
    let system = temp.path().join("sys");
    let user = temp.path().join("inc");
    let srcdir = temp.path().join("src");
    fs::create_dir(&system).unwrap();
    fs::create_dir(&user).unwrap();
    fs::create_dir(&srcdir).unwrap();
    fs::write(user.join("user.h"), "int u;\n").unwrap();
    let source = srcdir.join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        user.to_str().unwrap(),
        "-isystem",
        system.to_str().unwrap(),
    ]))
    .unwrap();
    let before = digest_cc_include_dir_names(&parsed).unwrap();
    fs::write(system.join("shadow.h"), "int s;\n").unwrap();
    let after = digest_cc_include_dir_names(&parsed).unwrap();
    assert_eq!(before, after, "-isystem roots must stay exempt");
}

/// A directory we cannot stat into is not the same as one that does not
/// have the header. ENOENT and ENOTDIR (an intermediate path component
/// is a file) mean absent; anything else leaves the resolution unknown,
/// and an unknown shadowing order must refuse rather than key as if the
/// search had reached the end.
#[cfg(unix)]
#[test]
fn include_dir_resolution_separates_absent_from_unreadable() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&second).unwrap();
    fs::write(second.join("shadow.h"), "int s;\n").unwrap();
    let dirs = vec![first.clone(), second.clone()];
    let name = Path::new("shadow.h");

    assert_eq!(
        cc_first_include_dir_providing(&dirs, name).unwrap(),
        Some(1),
        "an empty first dir is genuinely absent, so the search goes on"
    );
    assert_eq!(
        cc_first_include_dir_providing(&dirs, Path::new("nowhere.h")).unwrap(),
        None,
        "no dir providing the name is an answer in itself"
    );

    // The same search, with the first directory unreadable rather than
    // empty, must not silently arrive at the second one.
    fs::set_permissions(&first, fs::Permissions::from_mode(0o000)).unwrap();
    let blocked = cc_first_include_dir_providing(&dirs, name);
    fs::set_permissions(&first, fs::Permissions::from_mode(0o755)).unwrap();
    let err = blocked.expect_err("an unreadable include dir must fail closed");
    assert!(err.to_string().contains("unreadable"), "got {err}");
}

#[test]
fn include_dir_resolution_skips_when_an_intermediate_component_is_a_file() {
    let temp = tempfile::tempdir().unwrap();
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&second).unwrap();
    // Firefox: dist/system_wrappers/private is a *file*, so looking up
    // private/pprio.h in that include dir is ENOTDIR, not ENOENT.
    fs::write(first.join("private"), "not a directory\n").unwrap();
    let header_dir = second.join("private");
    fs::create_dir(&header_dir).unwrap();
    fs::write(header_dir.join("pprio.h"), "int pprio;\n").unwrap();
    let dirs = vec![first, second];
    let name = Path::new("private/pprio.h");

    assert_eq!(
        cc_first_include_dir_providing(&dirs, name).unwrap(),
        Some(1),
        "ENOTDIR on an intermediate component must skip to the next dir"
    );
}

#[cfg(unix)]
#[test]
fn include_dir_digest_unreadable_dir_is_fail_closed() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let include = temp.path().join("inc");
    fs::create_dir(&include).unwrap();
    fs::set_permissions(&include, fs::Permissions::from_mode(0o000)).unwrap();
    let source = temp.path().join("unit.c");
    fs::write(&source, "int x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        include.to_str().unwrap(),
    ]))
    .unwrap();
    let err = digest_cc_include_dir_names(&parsed);
    fs::set_permissions(&include, fs::Permissions::from_mode(0o755)).unwrap();
    let err = err.expect_err("unreadable -I dir must fail closed");
    assert!(err.to_string().contains("unreadable"), "got {err}");
}

#[cfg(unix)]
#[test]
fn shadowing_header_changes_cc_cache_key() {
    let temp = tempfile::tempdir().unwrap();
    let (compiler, fake_cc, source) = include_dir_test_compiler(temp.path());
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&second).unwrap();
    fs::write(second.join("header.h"), "#define A 1\n").unwrap();
    let output = temp.path().join("unit.o");
    let parse = || {
        compiler
            .parse(&[
                fake_cc.to_string_lossy().into_owned(),
                "-c".to_string(),
                source.to_string_lossy().into_owned(),
                "-o".to_string(),
                output.to_string_lossy().into_owned(),
                "-I".to_string(),
                first.to_string_lossy().into_owned(),
                "-I".to_string(),
                second.to_string_lossy().into_owned(),
            ])
            .unwrap()
    };
    let (file_hasher, cache) = include_dir_key_ctx(temp.path());
    let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
    let ctx = KeyCtx {
        invocation_env: &crate::invocation::InvocationEnv::capture(),
        file_hasher: &file_hasher,
        path_normalizer: &path_normalizer,
        cache_dir: &cache,
        key_salt: None,
        key_env_vars: &[],
        extra_inputs_digest: None,
        build_script_inputs_digest: None,
    };
    let before = compiler.cache_key(&parse(), &ctx).unwrap();
    fs::write(first.join("header.h"), "#define A 2\n").unwrap();
    let after = compiler.cache_key(&parse(), &ctx).unwrap();
    assert_ne!(
        before, after,
        "a shadowing header must change the cc key even when preprocess output is unchanged"
    );
    assert!(compiler.include_dir_names_still_match(&parse()));
}

/// Set a directory's mtime ten seconds back, so it reads as settled.
#[cfg(unix)]
fn settle(dir: &Path) {
    let past = std::time::SystemTime::now() - std::time::Duration::from_secs(10);
    fs::File::open(dir).unwrap().set_modified(past).unwrap();
}

/// The store-time recheck trusts the stamps of settled directories, and
/// a header added after the key moves its directory's stamp, so the
/// recheck still refuses the store.
#[cfg(unix)]
#[test]
fn a_stamped_recheck_notices_a_header_added_after_the_key() {
    let _lock = crate::test_support::process_state_test_lock();
    let temp = tempfile::tempdir().unwrap();
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&second).unwrap();
    let read = second.join("header.h");
    fs::write(&read, "#define A 1\n").unwrap();
    let source = temp.path().join("unit.c");
    fs::write(&source, "#include \"header.h\"\nint x;\n").unwrap();
    let parsed = CcArgs::parse(&s(&[
        "cc",
        "-c",
        source.to_str().unwrap(),
        "-I",
        first.to_str().unwrap(),
        "-I",
        second.to_str().unwrap(),
    ]))
    .unwrap();
    let names = cc_shadowing_names(
        &parsed,
        &[source.clone(), read],
        &crate::cache_key::FileHasher::new(),
    )
    .unwrap();
    let compiler = CcCompiler::new();
    let key = |compiler: &CcCompiler| {
        let (digest, stamps) = digest_cc_shadowing_names_stamped(&parsed, &names, None).unwrap();
        let stamped = stamps.is_some();
        compiler
            .pending_include_dir_digest
            .replace(Some(PendingIncludeDirDigest {
                digest,
                names: Some(names.clone()),
                stamps,
                order: None,
                lookups: None,
            }));
        stamped
    };

    assert!(!key(&compiler), "just-created directories cannot vouch");
    assert!(compiler.include_dir_names_still_match(&parsed));

    for dir in [&first, &second, &temp.path().to_path_buf()] {
        settle(dir);
    }
    assert!(
        key(&compiler),
        "settled directories vouch for their listings"
    );
    assert!(compiler.include_dir_names_still_match(&parsed));

    fs::write(first.join("header.h"), "#define A 2\n").unwrap();
    assert!(
        !compiler.include_dir_names_still_match(&parsed),
        "a shadowing header added after the key must refuse the store"
    );
}

#[test]
fn a_listing_settles_strictly_after_two_seconds() {
    assert_eq!(CC_LISTING_SETTLED_NS, 2_000_000_000);
    let read_at = 10_000_000_000;
    assert!(!cc_listing_settled(
        read_at - CC_LISTING_SETTLED_NS,
        read_at
    ));
    assert!(cc_listing_settled(
        read_at - CC_LISTING_SETTLED_NS - 1,
        read_at
    ));
}

/// A stamp holds while its directory is untouched, and an absent
/// directory's stamp breaks when the directory appears.
#[cfg(unix)]
#[test]
fn listing_stamps_break_on_any_entry_change() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("include");
    let absent = CcListingStamp::take(&dir).unwrap();
    assert_eq!(absent, CcListingStamp::Absent);
    assert!(absent.holds(&dir), "still absent");
    // A path that cannot be a directory is not \"absent\": no stamp.
    let file = temp.path().join("file");
    fs::write(&file, "").unwrap();
    assert_eq!(CcListingStamp::take(&file.join("sub")), None);
    fs::create_dir(&dir).unwrap();
    assert!(!absent.holds(&dir));
    assert!(CcListingStamp::take(&dir).is_none(), "modified just now");

    fs::write(dir.join("a.h"), "").unwrap();
    settle(&dir);
    let stamp = CcListingStamp::take(&dir).unwrap();
    assert!(stamp.holds(&dir));
    fs::remove_file(dir.join("a.h")).unwrap();
    assert!(!stamp.holds(&dir));
}

/// A held listing serves later units only while its directory is exactly as
/// it was when read.
#[cfg(unix)]
#[test]
fn a_held_listing_is_used_until_its_directory_changes() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("include");
    fs::create_dir(&dir).unwrap();
    let stamp = || crate::cache_key::FileFingerprint::from_path(&dir).unwrap();
    let past = std::time::SystemTime::now() - std::time::Duration::from_secs(10);
    let add = |name: &str| {
        let before = stamp();
        fs::write(dir.join(name), "").unwrap();
        // The same mtime each time: only the ctime tells the changes apart,
        // once the filesystem's clock has ticked.
        loop {
            fs::File::open(&dir).unwrap().set_modified(past).unwrap();
            if stamp().ctime_ns != before.ctime_ns {
                break;
            }
        }
    };
    let shared = std::sync::Mutex::new(CcSharedListings::default());
    let listed = std::cell::Cell::new(0);
    let read = |now_ns: i64| {
        let list = |dir: &Path| {
            listed.set(listed.get() + 1);
            CcDirectoryListing::read(dir)
        };
        let listing = CcStampedListing::read_through(&dir, now_ns, &shared, list)
            .unwrap()
            .listing;
        (listing.map(|listing| listing.names.len()), listed.get())
    };
    let now = crate::cache_key::wall_clock_ns();
    let settled = now + 10_000_000_000;

    add("a.h");
    assert_eq!(read(now), (Some(1), 1));
    assert_eq!(read(now), (Some(1), 2), "its ctime is still recent");
    assert_eq!(read(settled), (Some(1), 3));
    assert_eq!(read(settled), (Some(1), 3), "held");
    let weight = CcDirectoryListing::read(&dir).unwrap().unwrap().weight();
    assert_eq!(shared.lock().unwrap().weight, weight);

    add("b.h");
    assert_eq!(read(settled), (Some(2), 4));
    assert_eq!(read(settled), (Some(2), 4), "held");
    fs::remove_dir_all(&dir).unwrap();
    assert_eq!(read(settled), (None, 5));
}

/// One directory has many `../` spellings, and is listed once for all.
#[cfg(unix)]
#[test]
fn a_held_listing_answers_for_every_path_to_its_directory() {
    let temp = tempfile::tempdir().unwrap();
    for dir in ["a", "b"] {
        fs::create_dir(temp.path().join(dir)).unwrap();
        settle(&temp.path().join(dir));
    }
    let shared = std::sync::Mutex::new(CcSharedListings::default());
    let settled = crate::cache_key::wall_clock_ns() + 10_000_000_000;
    let listed = std::cell::RefCell::new(Vec::new());
    for path in ["a", "b/../a", "b", "a/../b"] {
        CcStampedListing::read_through(&temp.path().join(path), settled, &shared, |dir| {
            listed.borrow_mut().push(path);
            CcDirectoryListing::read(dir)
        })
        .unwrap();
    }
    assert_eq!(listed.into_inner(), ["a", "b"]);

    let fingerprint = crate::cache_key::FileFingerprint::from_path(&temp.path().join("a")).unwrap();
    let on = |device| CcListedDirectory::new(&fingerprint, device);
    assert_eq!(on(1), on(1));
    assert_ne!(on(1), on(2), "inodes repeat across devices");
}

#[test]
fn a_candidate_counts_as_new_from_any_write_on_the_way_to_it() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::create_dir_all(root.join("a/sub")).unwrap();
    fs::write(root.join("a/sub/x.h"), "").unwrap();
    fs::write(root.join("a/y.h"), "").unwrap();
    let mtime = |path: &str| {
        crate::cache_key::FileFingerprint::from_path(&root.join(path))
            .unwrap()
            .mtime_ns
    };
    let written = |dir: &str, operand: &str, since: i64| {
        cc_candidate_written_since(&root.join(dir), Path::new(operand), since)
    };
    let long_ago = 1;
    let later = mtime("a/sub/x.h") + 60_000_000_000;
    assert!(written("a", "sub/x.h", long_ago));
    assert!(!written("a", "sub/x.h", later));
    assert!(!written("a", "missing.h", long_ago));
    assert!(written("a", "sub/missing.h", long_ago), "`sub` is new");
    assert!(!written("a", "../missing.h", long_ago), "`..` was there");
    assert!(written("a/sub", "../y.h", long_ago));

    // A link counts by its own stamp and by its target's.
    #[cfg(unix)]
    {
        let since = later;
        let now = std::time::SystemTime::now();
        fs::File::open(root.join("a/y.h"))
            .unwrap()
            .set_modified(now + std::time::Duration::from_secs(3600))
            .unwrap();
        assert!(written("a", "y.h", since));
        std::os::unix::fs::symlink("y.h", root.join("a/link.h")).unwrap();
        assert!(written("a", "link.h", since), "the target is new");
        std::os::unix::fs::symlink("gone.h", root.join("a/dangling.h")).unwrap();
        assert!(written("a", "dangling.h", long_ago), "the link is new");
    }
}

/// Renaming leaves a directory's own mtime, which tells it from a write.
#[cfg(unix)]
#[test]
fn what_arrived_during_a_run_is_told_apart() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    for file in ["src/w.h", "a/sys/x.h", "stage/w.h"] {
        let file = root.join(file);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, "").unwrap();
    }
    for dir in ["src", "a", "a/sys", "stage", "."] {
        settle(&root.join(dir));
    }
    let long_after = crate::cache_key::stamp_clock_ns() + 60_000_000_000;
    let long_before = crate::cache_key::stamp_clock_ns() - 5_000_000_000;
    let moved = |dir: &str, since| {
        let kept = HashSet::from([temp.path(), root.as_path()]);
        CcWays::new(since, kept).changed(&root.join(dir))
    };
    // `settle` sets the mtime as a rename leaves it: only the ctime is new.
    assert!(moved("src", long_before));
    assert!(!moved("src", long_after));
    assert!(!moved("missing", long_before));
    fs::write(root.join("w.o"), "").unwrap();
    fs::write(root.join("a/w.o"), "").unwrap();
    assert!(!moved("a", long_before), "written to");
    assert!(moved("a/sys", long_before));
    fs::write(root.join("a/sys/w.o"), "").unwrap();
    assert!(!moved("a/sys", long_before));
    settle(&root.join("a"));
    assert!(moved("a/sys", long_before), "`a` was moved");
    settle(&root.join("a/sys"));
    let kept = [root.join("a"), root.join("a/sys")];
    for (kept, changed) in [(&kept[..1], true), (&kept[1..], false)] {
        let kept = kept.iter().map(PathBuf::as_path).collect();
        let mut ways = CcWays::new(long_before, kept);
        // The second answer comes from the first.
        for file in ["a/sys/x.h", "a/sys/x.h", "a/sys/y.h"] {
            assert_eq!(ways.changed(&root.join(file)), changed, "{file}");
        }
    }
    fs::write(root.join("a/sys/v.o"), "").unwrap();

    let destination = |path: &str| {
        let path = root.join(path);
        let leads = lookups::Destination::of(&path);
        lookups::Destinations::from([(path, leads)])
    };
    let absent = lookups::Destinations::from([(root.join("a"), None)]);
    let reads = [root.join("src/w.h")];
    let found = [(root.join("a"), PathBuf::from("sys/x.h"))];
    let arrivals =
        |before, after, found: &[_], since| cc_arrivals(Some(before), after, &reads, found, since);
    let a = destination("a");
    let later = Some(long_after);
    assert_eq!(arrivals(&a, &a, &found, later), CcArrivals::None);
    assert_eq!(arrivals(&absent, &a, &found, later), CcArrivals::Found);
    assert_eq!(arrivals(&absent, &a, &[], later), CcArrivals::None);
    assert_eq!(arrivals(&a, &absent, &[], later), CcArrivals::Replaced);
    // The includer's directory was moved, then only the candidate's.
    let since = Some(long_before);
    assert_eq!(arrivals(&a, &a, &[], since), CcArrivals::Replaced);
    fs::write(root.join("src/w.o"), "").unwrap();
    assert_eq!(arrivals(&a, &a, &[], since), CcArrivals::None);
    assert_eq!(arrivals(&a, &a, &found, since), CcArrivals::Found);
    assert_eq!(arrivals(&a, &a, &found, None), CcArrivals::None);
    assert_eq!(arrivals(&absent, &a, &found, None), CcArrivals::Found);
    fs::write(root.join("a/v.o"), "").unwrap();
    assert!(!moved("a/sys", long_before));
    assert_eq!(
        arrivals(&a, &a, &found, since),
        CcArrivals::Found,
        "the header is new"
    );
    assert_eq!(
        cc_arrivals(None, &a, &reads, &found, later),
        CcArrivals::None
    );
}

/// Links count by when they were made, also behind other links, and a
/// directory only when the one above it changed too.
#[cfg(unix)]
#[test]
fn a_way_changes_with_its_links_and_renames() {
    use std::os::unix::fs::{PermissionsExt as _, symlink};
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    for dir in ["c", "g/v1", "g/v2"] {
        fs::create_dir_all(root.join(dir)).unwrap();
        fs::write(root.join(dir).join("x.h"), "").unwrap();
        settle(&root.join(dir));
    }
    symlink("cur", root.join("g/cfg")).unwrap();
    symlink("v1", root.join("g/cur")).unwrap();
    symlink("../g/cfg", root.join("c/cfg")).unwrap();
    symlink("loop", root.join("c/loop")).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let since = crate::cache_key::stamp_clock_ns();
    let kept = root.join("g");
    let changed = |path: &str, kept: &[&Path]| {
        CcWays::new(since, kept.iter().copied().collect()).changed(&root.join(path))
    };
    for path in ["c/cfg/x.h", "c/loop/x.h", "c/../c/x.h", "g/v1/x.h"] {
        assert!(!changed(path, &[]), "{path}");
    }

    let mode = fs::Permissions::from_mode(0o755);
    fs::set_permissions(root.join("g/v1"), mode).unwrap();
    assert!(!changed("g/v1/x.h", &[]), "`g` is as it was");
    fs::remove_file(root.join("g/cur")).unwrap();
    assert!(
        changed("g/v1/x.h", &[]),
        "`v1` may have come with the write"
    );
    assert!(!changed("g/v2/x.h", &[]));
    symlink("v2", root.join("g/cur")).unwrap();
    assert!(changed("c/cfg/x.h", &[]));
    assert!(changed("c/cfg/x.h", &[&kept]), "the link is below `g`");
    let cur = root.join("g/cur");
    assert!(changed("g/cur/x.h", &[]));
    assert!(!changed("g/cur/x.h", &[&cur]));

    // Another spelling of a kept directory, after a retargeted link or not.
    let v1 = root.join("g/v1");
    assert!(changed("c/../g/v1/x.h", &[]));
    assert!(!changed("c/../g/v1/x.h", &[&v1]));
    assert!(changed("g/cur/../v1/x.h", &[&v1]));

    // Put back or never moved: a header that was read is taken to be the
    // same, and one that was not is asked about.
    let v1_leads = lookups::Destination::of(&v1);
    let leads = lookups::Destinations::from([(v1.clone(), v1_leads)]);
    let arrivals =
        |reads: &[_], found: &[_]| cc_arrivals(Some(&leads), &leads, reads, found, Some(since));
    let unread = (v1.clone(), PathBuf::from("x.h"));
    assert_eq!(arrivals(&[v1.join("x.h")], &[]), CcArrivals::None);
    assert_eq!(arrivals(&[], &[unread]), CcArrivals::Found);
}

/// The includes of a fresh read set become the proof of its memo, unless a
/// file they find came too late for the compile.
#[test]
fn the_includes_of_a_read_set_are_kept_with_its_memo() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source = root.join("unit.c");
    fs::write(&source, "#ifdef NO\n#include \"no.h\"\n#endif\n").unwrap();
    fs::write(root.join("no.h"), "int no;\n").unwrap();
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.to_path_buf()),
        None,
        root.to_path_buf(),
    );
    let parsed = CcArgs::parse_for(&s(&["cc", "-c", "unit.c"]), &env).unwrap();
    let hasher = crate::cache_key::FileHasher::new();
    let names = cc_shadowing_names(&parsed, std::slice::from_ref(&source), &hasher).unwrap();
    let compiler = CcCompiler::new();
    let earlier = |memo: &str| Some((memo.to_owned(), vec!["earlier".to_owned()]));
    let look_up = |names: &CcShadowingNames, accepted: Option<(String, Vec<String>)>, complete| {
        compiler
            .pending_preprocess_memo
            .replace(Some(PendingCcPreprocessMemo {
                memo_key: "key".into(),
                preprocessed_hash: "memo".into(),
                fingerprints: Vec::new(),
                prefix_maps: Vec::new(),
                captured: true,
                shadowing: None,
                lookups: None,
            }));
        let search = lookups::IncludeSearch::new(&parsed, &parsed, &[], false).unwrap();
        let sources = std::slice::from_ref(&source);
        compiler.look_up_includes(search, sources, names, accepted.clone(), &hasher, |found| {
            assert_eq!(found, [(root.to_path_buf(), PathBuf::from("no.h"))]);
            complete
        })
    };
    let keyed = look_up(&names, earlier("memo"), true).unwrap();
    assert_eq!(keyed.memo, "memo");
    assert!(keyed.hold());
    let proof = || {
        let pending = compiler.pending_preprocess_memo.borrow();
        let proof = pending.as_ref().unwrap().lookups.clone().unwrap();
        lookups::Proof::decode(&proof).unwrap()
    };
    assert_eq!(&proof().operands, keyed.lookups.operands());
    assert_eq!(proof().contents, lookups::contents_digest(&names.contents));
    assert_eq!(proof().answers, [keyed.answers.as_str(), "earlier"]);
    look_up(&names, earlier("another memo"), true).unwrap();
    assert_eq!(proof().answers, [keyed.answers.as_str()]);

    assert!(look_up(&names, None, false).is_err());
    assert!(
        compiler.pending_preprocess_memo.borrow().is_none(),
        "nothing is recorded"
    );
    let mut other = names.clone();
    other.contents = vec!["other".into()];
    assert!(look_up(&other, None, true).is_err());

    // A key stands while its includes find the same files.
    let (digest, stamps) = digest_cc_shadowing_names_stamped(&parsed, &names, None).unwrap();
    compiler
        .pending_include_dir_digest
        .replace(Some(PendingIncludeDirDigest {
            digest,
            names: Some(names),
            stamps,
            order: None,
            lookups: Some(keyed),
        }));
    assert!(compiler.include_dir_names_still_match(&parsed));
    fs::remove_file(root.join("no.h")).unwrap();
    assert!(!compiler.include_dir_names_still_match(&parsed));
}

/// A symlink that leads elsewhere while it is listed must not leave the other
/// directory's names under this one's fingerprint.
#[cfg(unix)]
#[test]
fn a_listing_read_while_its_symlink_moved_is_not_held() {
    let temp = tempfile::tempdir().unwrap();
    let link = temp.path().join("include");
    for (dir, header) in [("a", "a.h"), ("b", "b.h")] {
        let dir = temp.path().join(dir);
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join(header), "").unwrap();
        settle(&dir);
    }
    let lead_to = |dir: &str| {
        let _ = fs::remove_file(&link);
        std::os::unix::fs::symlink(dir, &link).unwrap();
    };
    let shared = std::sync::Mutex::new(CcSharedListings::default());
    let settled = crate::cache_key::wall_clock_ns() + 10_000_000_000;
    lead_to("a");
    let moved = |dir: &Path| {
        lead_to("b");
        CcDirectoryListing::read(dir)
    };
    CcStampedListing::read_through(&link, settled, &shared, moved).unwrap();
    lead_to("a");
    let read = CcStampedListing::read_through(&link, settled, &shared, CcDirectoryListing::read);
    let names = &read.unwrap().listing.unwrap().names;
    assert!(names.contains(OsStr::new("a.h")), "{names:?}");
}

#[test]
fn a_listing_weighs_its_names_once_per_set() {
    let weight = |names: &[&str], folded: bool| {
        CcDirectoryListing {
            names: names.iter().map(std::ffi::OsString::from).collect(),
            folded: folded.then(|| names.iter().map(|name| name.to_string()).collect()),
        }
        .weight()
    };
    assert_eq!(weight(&[], false), 256);
    assert_eq!(weight(&["a", "bcd"], false), 256 + 49 + 51);
    assert_eq!(weight(&["a", "bcd"], true), 256 + 2 * (49 + 51));
}

/// The case probe agrees with the filesystem, and a listing it cannot
/// probe keeps the case-folded names.
#[test]
fn a_directory_listing_probes_its_case_sensitivity() {
    let temp = tempfile::tempdir().unwrap();
    let names = |entries: &[&str]| -> foldhash::HashSet<std::ffi::OsString> {
        entries.iter().map(std::ffi::OsString::from).collect()
    };
    fs::write(temp.path().join("Foo.h"), "").unwrap();
    assert_eq!(
        CcDirectoryListing::case_sensitive(temp.path(), &names(&["Foo.h"])),
        temp.path().join("fOO.H").symlink_metadata().is_err()
    );
    assert!(!CcDirectoryListing::case_sensitive(
        temp.path(),
        &names(&["12", "3"])
    ));
    assert!(!CcDirectoryListing::case_sensitive(
        temp.path(),
        &names(&["a.h", "A.H"])
    ));
    let listing = CcDirectoryListing::read(temp.path()).unwrap().unwrap();
    assert_eq!(
        listing.folded.is_some(),
        temp.path().join("fOO.H").symlink_metadata().is_ok()
    );
}

/// The case-folded fallback asks the filesystem only about a name whose
/// spelling differs from the listing, and treats "not there" as absence.
#[test]
fn directory_listings_confirm_a_case_folded_match_with_the_filesystem() {
    let dir = tempfile::tempdir().unwrap();
    let include = dir.path().join("include");
    std::fs::create_dir(&include).unwrap();
    std::fs::write(include.join("Foo.h"), "").unwrap();
    let mut listings = CcDirectoryListings::default();
    assert!(listings.contains(&include, OsStr::new("Foo.h")).unwrap());
    assert!(!listings.contains(&include, OsStr::new("bar.h")).unwrap());
    let folded = listings.contains(&include, OsStr::new("foo.h")).unwrap();
    assert_eq!(
        folded,
        include.join("foo.h").symlink_metadata().is_ok(),
        "only a case-insensitive filesystem provides foo.h"
    );
    assert!(
        !listings
            .contains(&dir.path().join("absent"), OsStr::new("Foo.h"))
            .unwrap(),
        "an absent directory provides nothing"
    );
    assert_eq!(
        cc_first_include_dir_providing_cached(
            &[dir.path().join("absent"), include.clone()],
            Path::new("Foo.h"),
            &mut listings
        )
        .unwrap(),
        Some(1)
    );
    assert_eq!(
        cc_first_include_dir_providing_cached(
            std::slice::from_ref(&include),
            Path::new("sub/Foo.h"),
            &mut listings
        )
        .unwrap(),
        None,
        "the parent joins the directory before the listing is taken"
    );
}

#[cfg(unix)]
#[test]
fn an_unreadable_case_folded_candidate_is_an_error_not_an_absence() {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { libc::geteuid() } == 0 {
        eprintln!("skipped: root ignores directory modes");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let include = dir.path().join("include");
    std::fs::create_dir(&include).unwrap();
    std::fs::write(include.join("Foo.h"), "").unwrap();
    // A listing with case-folded names, as a case-insensitive directory
    // gets, so the stat that confirms a folded match runs on any host.
    let listing = CcDirectoryListing {
        names: [std::ffi::OsString::from("Foo.h")].into_iter().collect(),
        folded: Some(["foo.h".to_string()].into_iter().collect()),
    };
    assert!(listing.provides(&include, OsStr::new("Foo.h")).unwrap());
    std::fs::set_permissions(&include, std::fs::Permissions::from_mode(0o000)).unwrap();
    let result = listing.provides(&include, OsStr::new("foo.h"));
    std::fs::set_permissions(&include, std::fs::Permissions::from_mode(0o755)).unwrap();
    let error = result.expect_err("permission denied is not an answer");
    assert!(error.to_string().contains("unreadable"), "{error:#}");
}

/// Only a GNU-dialect object compile whose depfile, if it asked for
/// one, lists every header may key from its read set.
#[test]
fn direct_keying_applies_to_gnu_object_compiles_with_complete_depfiles() {
    let parse = |argv: &[&str]| {
        CcArgs::parse(&argv.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
    };
    assert!(cc_direct_key_shape_ok(&parse(&[
        "cc", "-c", "a.c", "-o", "a.o"
    ])));
    assert!(cc_direct_key_shape_ok(&parse(&[
        "cc", "-MD", "-MF", "a.d", "-c", "a.c", "-o", "a.o"
    ])));
    assert!(
        !cc_direct_key_shape_ok(&parse(&["cc", "-MMD", "-c", "a.c", "-o", "a.o"])),
        "a user-header-only depfile is not the read set"
    );
    assert!(
        !cc_direct_key_shape_ok(&parse(&["cc", "-E", "a.c", "-o", "a.i"])),
        "only object compiles"
    );
    assert!(
        !cc_direct_key_shape_ok(&parse(&["clang-cl", "/c", "a.c", "/Foa.obj"])),
        "the private capture flags are GNU spellings"
    );
}

#[test]
fn direct_probe_material_separates_clients_paths_and_include_environment() {
    let root = tempfile::tempdir().unwrap();
    let compiler = root.path().join("compiler.exe");
    fs::write(&compiler, b"compiler image").unwrap();
    let variables = [
        ("PATH", root.path().join("first-bin").into_os_string()),
        ("CPATH", "first-include".into()),
    ];
    let client = |vars| {
        InvocationEnv::from_parts(
            vars,
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        )
    };
    let first = client(variables.clone().into_iter());
    let material =
        |env: &InvocationEnv| cc_direct_probe_material(compiler.to_str().unwrap(), env).unwrap();
    let expected = material(&first);
    for (name, value) in [
        ("PATH", root.path().join("second-bin").into_os_string()),
        ("CPATH", "second-include".into()),
    ] {
        let mut second = first.clone();
        second.set(name, value);
        assert_ne!(material(&second), expected, "{name}");
    }
    let mut unrelated = first.clone();
    unrelated.set("CLIENT_NOTE", "unrelated client value");
    assert_eq!(material(&unrelated), expected);
    let mut reversed_variables = variables;
    reversed_variables.reverse();
    let reversed = client(reversed_variables.into_iter());
    assert_eq!(material(&reversed), expected);
    assert_eq!(material(&first), expected);
}

/// The driver probe vouches for the capture flags once per binary: a
/// stand-in that ignores them fails it, and the answer is remembered.
#[cfg(unix)]
#[test]
fn the_direct_capture_probe_rejects_a_driver_that_writes_no_object_and_remembers() {
    let dir = tempfile::tempdir().unwrap();
    let memo = dir.path().join("probes");
    let script = |name: &str, body: &str| {
        let path = dir.path().join(name);
        kache_fs::testutil::write_executable(&path, body);
        path.to_str().unwrap().to_string()
    };
    let silent = script("silent-cc", "#!/bin/sh\nexit 0\n");
    assert!(!cc_driver_captures_dependencies(&silent, &memo));
    // Each half of the answer on its own is no answer: an object without
    // a usable depfile, a depfile without an object, or both with a
    // failing exit.
    let object_only = script(
        "object-only-cc",
        "#!/bin/sh\nwhile [ $# -gt 0 ]; do case \"$1\" in -o) : > \"$2\"; shift;; esac; shift; done\n",
    );
    assert!(!cc_driver_captures_dependencies(&object_only, &memo));
    let depfile_only = script(
        "depfile-only-cc",
        "#!/bin/sh\nwhile [ $# -gt 0 ]; do case \"$1\" in -MF) printf 'x: probe.c\\n' > \"$2\"; shift;; esac; shift; done\n",
    );
    assert!(!cc_driver_captures_dependencies(&depfile_only, &memo));
    let failing = script(
        "failing-cc",
        "#!/bin/sh\nout=; dep=\nwhile [ $# -gt 0 ]; do case \"$1\" in -o) out=$2; shift;; -MF) dep=$2; shift;; esac; shift; done\n: > \"$out\"\nprintf 'x: probe.c\\n' > \"$dep\"\nexit 1\n",
    );
    assert!(!cc_driver_captures_dependencies(&failing, &memo));
    let counting = script(
        "counting-cc",
        concat!(
            "#!/bin/sh\n",
            "echo run >> \"$(dirname \"$0\")/runs\"\n",
            "out=; dep=\n",
            "while [ $# -gt 0 ]; do case \"$1\" in -o) out=$2; shift;; -MF) dep=$2; shift;; esac; shift; done\n",
            ": > \"$out\"\n",
            "printf 'x: probe.c\\n' > \"$dep\"\n",
        ),
    );
    assert!(cc_driver_captures_dependencies(&counting, &memo));
    assert!(cc_driver_captures_dependencies(&counting, &memo));
    assert_eq!(
        std::fs::read_to_string(dir.path().join("runs")).unwrap(),
        "run\n",
        "the second answer comes from the memo"
    );
    assert!(
        !cc_driver_captures_dependencies(&silent, &memo),
        "remembered as well"
    );
    assert!(
        !cc_driver_captures_dependencies(&dir.path().join("absent").to_string_lossy(), &memo),
        "an unresolvable driver is not probed"
    );
}

#[test]
fn direct_inputs_digest_follows_names_and_content_only() {
    let input = |name: &str, mapped: &str| crate::cache_key::CcPreprocessMemoInput {
        name: name.to_string(),
        mapped: mapped.to_string(),
        content: String::new(),
        fingerprint: crate::cache_key::FileFingerprint {
            path: format!("/x/{name}"),
            size: 1,
            mtime_ns: 2,
            ctime_ns: 3,
            inode: 4,
            refs_id: None,
        },
        observed_ns: 0,
    };
    let base = cc_direct_inputs_digest(&[input("a.c", "1"), input("b.h", "2")]);
    assert_eq!(base.len(), 64);
    let mut moved = input("a.c", "1");
    moved.fingerprint.path = "/elsewhere/a.c".to_string();
    moved.fingerprint.mtime_ns = 99;
    moved.content = "raw bytes that spell this checkout's root".to_string();
    assert_eq!(
        cc_direct_inputs_digest(&[moved, input("b.h", "2")]),
        base,
        "local paths, timestamps and unmapped project bytes do not change the digest"
    );
    assert_eq!(
        cc_direct_inputs_digest(&[input("b.h", "2"), input("a.c", "1")]),
        base,
        "listing order does not either; the source text carries include order"
    );
    assert_ne!(
        cc_direct_inputs_digest(&[input("a.c", "1"), input("b.h", "3")]),
        base
    );
    assert_eq!(
        cc_direct_inputs_digest(&[input("a.c", "1"), input("b.h", "2"), input("a.c", "1")]),
        base,
        "repeated identical dependencies do not change the read set"
    );
    assert_ne!(cc_direct_inputs_digest(&[input("a.c", "1")]), base);
    assert_ne!(
        cc_direct_inputs_digest(&[input("a.c", "2"), input("b.h", "1")]),
        base,
        "exchanging contents between mapped names changes the read set"
    );
    assert_ne!(
        cc_direct_inputs_digest(&[input("renamed.c", "1"), input("b.h", "2")]),
        base,
        "a changed mapped name is a different input"
    );
    // A toolchain header counts by its raw bytes: a checkout root that
    // happens to appear in its text is not this checkout's business.
    let mut system = input("/usr/include/stdio.h", "mapped-under-tmp-root");
    system.fingerprint.path = "/usr/include/stdio.h".to_string();
    system.content = "raw".to_string();
    let mut elsewhere = system.clone();
    elsewhere.mapped = "mapped-without-that-root".to_string();
    assert_eq!(
        cc_direct_inputs_digest(std::slice::from_ref(&system)),
        cc_direct_inputs_digest(std::slice::from_ref(&elsewhere))
    );
}

#[test]
fn a_read_set_with_an_assembler_include_is_not_keyable() {
    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join("plain.h");
    let sneaky = dir.path().join("sneaky.h");
    let libc = dir.path().join("cdefs.h");
    std::fs::write(&plain, "#define X 1\n").unwrap();
    std::fs::write(&sneaky, "__asm__(\".incbin \\\"blob.bin\\\"\");\n").unwrap();
    // The shape of glibc's `<sys/cdefs.h>`: an asm operand built from
    // macros is a definition, not a file the assembler reads.
    std::fs::write(
        &libc,
        "#define __ASMNAME(cname) __asm__ (__ASMNAME2 (__USER_LABEL_PREFIX__, cname))\n\
             #define __ASMNAME2(prefix, cname) __STRING (prefix) cname\n",
    )
    .unwrap();
    assert_eq!(
        cc_inputs_hide_assembler_input(std::slice::from_ref(&plain)),
        None
    );
    assert_eq!(
        cc_inputs_hide_assembler_input(std::slice::from_ref(&libc)),
        None,
        "macro-built asm operands are the libc norm"
    );
    let pasted = dir.path().join("pasted.h");
    std::fs::write(
        &pasted,
        "#define EMBED(name) __asm__(\".incbin \\\"\" #name \"\\\"\")\n",
    )
    .unwrap();
    assert_eq!(
        cc_inputs_hide_assembler_input(std::slice::from_ref(&pasted)),
        Some(".incbin"),
        "a stringised operand still spells the directive"
    );
    assert_eq!(
        cc_inputs_hide_assembler_input(&[plain, sneaky]),
        Some(".incbin")
    );
    assert_eq!(
        cc_inputs_hide_assembler_input(&[dir.path().join("absent.h")]),
        None,
        "an unreadable input is the fingerprinting step's problem"
    );
}

/// A captured read set that hides a file from the assembler is not keyed,
/// and the debug log names the construct that hides it.
#[test]
fn a_captured_read_set_that_hides_an_assembler_input_names_the_construct() {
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
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("unit.c");
    let header = dir.path().join("embed.h");
    std::fs::write(&source, "#include \"embed.h\"\n").unwrap();
    std::fs::write(&header, "__asm__(\".incbin \\\"blob.bin\\\"\");\n").unwrap();
    let depfile = dir.path().join("unit.d");
    let make = |path: &Path| path.to_string_lossy().replace(' ', "\\ ");
    std::fs::write(
        &depfile,
        format!("unit.o: {} {}\n", make(&source), make(&header)),
    )
    .unwrap();
    let source = source.to_string_lossy().into_owned();
    let parsed = CcArgs::parse(&s(&["cc", "-c", &source])).unwrap();
    let file_hasher = crate::cache_key::FileHasher::new();
    let output = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = std::sync::Arc::clone(&output);
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .without_time()
        .with_ansi(false)
        .with_writer(move || Capture(std::sync::Arc::clone(&writer)))
        .finish();
    let inputs = tracing::subscriber::with_default(subscriber, || {
        CcCompiler::new().captured_inputs(&parsed, &depfile, &file_hasher)
    });
    assert!(inputs.is_none());
    let log = String::from_utf8(output.lock().unwrap().clone()).unwrap();
    assert!(
        log.contains(
            "unit.c not keyed from its read set: \
             the assembler may read a file the key cannot see (`.incbin`)"
        ),
        "{log}"
    );
}

/// Two build directories spell `OUT_DIR` differently; after the map they
/// agree on the generated-header include, so their read-set memos meet.
#[test]
fn out_dir_maps_make_generated_includes_portable_across_build_directories() {
    let cwd = Path::new("/registry/src/index/libfoo-sys-1.0.0");
    let maps_for = |target: &str| {
        let mut maps = vec![CcPrefixMap {
            from: cwd.to_string_lossy().to_string(),
            to: CC_ROOT_SENTINEL.to_string(),
        }];
        let out = format!("{target}/debug/build/libfoo-sys-abc123/out");
        push_cargo_out_dir_maps(&mut maps, cwd, Path::new(&out));
        maps.sort_by_key(|m| std::cmp::Reverse(m.from.len()));
        maps
    };
    let a = maps_for("/work/job-a/target");
    let b = maps_for("/work/job-b/target");
    let include_a = "-I/work/job-a/target/debug/build/libfoo-sys-abc123/out/include";
    let include_b = "-I/work/job-b/target/debug/build/libfoo-sys-abc123/out/include";
    let mapped_a = apply_cc_prefix_maps_to_bytes(include_a.as_bytes().to_vec(), &a);
    let mapped_b = apply_cc_prefix_maps_to_bytes(include_b.as_bytes().to_vec(), &b);
    assert_eq!(mapped_a, mapped_b);
    assert_eq!(
        String::from_utf8(mapped_a).unwrap(),
        format!("-I{CC_OUT_DIR_SENTINEL}/include"),
        "OUT_DIR wins over the target directory it sits in"
    );
    let sibling = "-I/work/job-a/target/debug/build/libz-sys-def456/out/include";
    assert_eq!(
        String::from_utf8(apply_cc_prefix_maps_to_bytes(
            sibling.as_bytes().to_vec(),
            &a
        ))
        .unwrap(),
        format!("-I{CC_TARGET_SENTINEL}/debug/build/libz-sys-def456/out/include"),
        "a dependency's OUT_DIR under the same target directory maps too"
    );
    assert_eq!(
        cc_unmapped_path_candidates(&format!("{CC_OUT_DIR_SENTINEL}/include/x.h"), &b),
        vec![PathBuf::from(
            "/work/job-b/target/debug/build/libfoo-sys-abc123/out/include/x.h"
        )],
        "a recorded name resolves to this build directory's file"
    );
}

/// The map-set key follows the pairs, not their order or duplicates, and
/// changes with either side of any pair.
#[test]
fn prefix_maps_key_follows_the_pairs_only() {
    let map = |from: &str, to: &str| CcPrefixMap {
        from: from.to_string(),
        to: to.to_string(),
    };
    let a = cc_prefix_maps_key(&[
        map("/w/a", "/kache/root"),
        map("/w/a/target", "/kache/cc-target"),
    ]);
    let reordered = cc_prefix_maps_key(&[
        map("/w/a/target", "/kache/cc-target"),
        map("/w/a", "/kache/root"),
    ]);
    let duplicated = cc_prefix_maps_key(&[
        map("/w/a", "/kache/root"),
        map("/w/a", "/kache/root"),
        map("/w/a/target", "/kache/cc-target"),
    ]);
    assert_eq!(a, reordered);
    assert_eq!(a, duplicated);
    assert_ne!(
        a,
        cc_prefix_maps_key(&[
            map("/w/b", "/kache/root"),
            map("/w/a/target", "/kache/cc-target")
        ])
    );
    assert_ne!(
        a,
        cc_prefix_maps_key(&[
            map("/w/a", "/kache/other"),
            map("/w/a/target", "/kache/cc-target")
        ])
    );
    assert_ne!(a, cc_prefix_maps_key(&[map("/w/a", "/kache/root")]));
    assert_eq!(
        cc_prefix_maps_key(&[map("", "/kache/root")]),
        cc_prefix_maps_key(&[]),
        "an empty source maps nothing and does not key"
    );
}

/// From Cargo 1.100 a build script's OUT_DIR is `build/<pkg>/<hash>/out`.
/// The compile still maps its own OUT_DIR and the target directory, and a
/// dependency's include maps to the name it has in the legacy layout.
#[test]
fn per_unit_out_dirs_map_like_the_legacy_layout() {
    let _lock = crate::test_support::process_state_test_lock();
    // SAFETY: the process-state lock serialises environment edits.
    unsafe { std::env::remove_var("TARGET") };
    let cwd = Path::new("/registry/src/index/libfoo-sys-1.0.0");
    let target = "/work/new/target";
    let out = PathBuf::from(format!(
        "{target}/debug/build/libfoo-sys/0123456789abcdef/out"
    ));
    let dep = format!("{target}/debug/build/libz-sys/fedcba9876543210/out/include");
    let mut maps = Vec::new();
    push_cargo_out_dir_maps(&mut maps, cwd, &out);
    push_cargo_dep_out_dir_maps(&mut maps, cwd, &out, &[PathBuf::from(&dep)]);
    maps.sort_by_key(|m| std::cmp::Reverse(m.from.len()));
    let mapped = |arg: &str| {
        String::from_utf8(apply_cc_prefix_maps_to_bytes(
            arg.as_bytes().to_vec(),
            &maps,
        ))
        .unwrap()
    };
    assert_eq!(
        mapped(&format!("-I{dep}")),
        format!("-I{CC_DEP_OUT_DIR_SENTINEL}/libz-sys/include")
    );
    assert_eq!(
        mapped(&format!("{}/gen.h", out.display())),
        format!("{CC_OUT_DIR_SENTINEL}/gen.h")
    );
    assert_eq!(
        mapped(&format!("{target}/debug/libother.a")),
        format!("{CC_TARGET_SENTINEL}/debug/libother.a")
    );
}

/// `cargo check` and `cargo test` give a dependency's OUT_DIR different
/// metadata hashes. Named by crate, the include maps the same in both
/// jobs and resolves back to each job's own directory, so the two share
/// one memo; the compile's own OUT_DIR keeps its map; anything that is
/// not a `build/<name>-<hash>/out` directory, and two units of one crate
/// name, keep the target-directory map with the hash in it.
#[test]
fn dependency_out_dir_maps_drop_the_metadata_hash() {
    let _lock = crate::test_support::process_state_test_lock();
    let cwd = Path::new("/registry/src/index/libfoo-sys-1.0.0");
    let maps_for = |target: &str, includes: &[&str]| {
        let mut maps = vec![CcPrefixMap {
            from: cwd.to_string_lossy().to_string(),
            to: CC_ROOT_SENTINEL.to_string(),
        }];
        let out = PathBuf::from(format!("{target}/debug/build/libfoo-sys-abc123/out"));
        let includes: Vec<PathBuf> = includes.iter().map(PathBuf::from).collect();
        push_cargo_out_dir_maps(&mut maps, cwd, &out);
        push_cargo_dep_out_dir_maps(&mut maps, cwd, &out, &includes);
        maps.sort_by_key(|m| std::cmp::Reverse(m.from.len()));
        maps
    };
    let mapped = |maps: &[CcPrefixMap], arg: &str| {
        String::from_utf8(apply_cc_prefix_maps_to_bytes(arg.as_bytes().to_vec(), maps)).unwrap()
    };
    let no_dep_map = |maps: &[CcPrefixMap]| {
        maps.iter()
            .all(|m| !m.to.starts_with(CC_DEP_OUT_DIR_SENTINEL))
    };
    let check_z = "/work/check/target/debug/build/libz-sys-0123456789abcdef/out/include";
    let test_z = "/work/test/target/debug/build/libz-sys-fedcba9876543210/out/include";
    let own = "/work/check/target/debug/build/libfoo-sys-abc123/out/include";
    let check = maps_for("/work/check/target", &[check_z, own]);
    let test = maps_for("/work/test/target", &[test_z]);
    let shared = format!("-I{CC_DEP_OUT_DIR_SENTINEL}/libz-sys/include");
    assert_eq!(mapped(&check, &format!("-I{check_z}")), shared);
    assert_eq!(mapped(&test, &format!("-I{test_z}")), shared);
    assert_eq!(
        mapped(&check, &format!("-I{own}")),
        format!("-I{CC_OUT_DIR_SENTINEL}/include"),
        "the compile's own OUT_DIR keeps its map"
    );
    assert_eq!(
        cc_unmapped_path_candidates(
            &format!("{CC_DEP_OUT_DIR_SENTINEL}/libz-sys/include/zlib.h"),
            &test
        ),
        vec![PathBuf::from(format!("{test_z}/zlib.h"))],
        "a recorded name resolves to this job's copy"
    );
    assert!(
        mapped(
            &check,
            "/work/check/target/debug/build/libz-sys-0123456789abcdef/out/zconf.h"
        )
        .starts_with(CC_DEP_OUT_DIR_SENTINEL),
        "the whole unit `out` directory maps, not only the include directory"
    );

    // The same memo, then: `-I` differs only by the hash.
    let compiler = memo_test_compiler();
    let memo = |maps: &[CcPrefixMap], include: &str| {
        let parsed = CcArgs::parse(&[
            compiler.clone(),
            "-c".to_string(),
            "memo-source.c".to_string(),
            format!("-I{include}"),
        ])
        .unwrap();
        test_memo_key(&parsed, maps, "test compiler version").unwrap()
    };
    assert_eq!(memo(&check, check_z), memo(&test, test_z));
    assert_ne!(
        memo(&check, check_z),
        memo(&check, "/elsewhere/include"),
        "an include directory outside the maps still keys"
    );

    for (why, includes) in [
        (
            "a directory beside `build`",
            vec!["/work/check/target/debug/deps/include"],
        ),
        (
            "a unit without `out`",
            vec!["/work/check/target/debug/build/libz-sys-0123456789abcdef/include"],
        ),
        (
            "a short hash",
            vec!["/work/check/target/debug/build/libz-sys-1/out/include"],
        ),
        (
            "a non-hex hash",
            vec!["/work/check/target/debug/build/libz-sys-0123456789abcdeg/out/include"],
        ),
        (
            "no crate name",
            vec!["/work/check/target/debug/build/-0123456789abcdef/out/include"],
        ),
        (
            "`build` directly under the target",
            vec!["/work/check/target/build/libz-sys-0123456789abcdef/out/include"],
        ),
        (
            "`build` too deep",
            vec!["/work/check/target/a/b/c/build/libz-sys-0123456789abcdef/out/include"],
        ),
        (
            "a directory outside the target",
            vec!["/work/other/target/debug/build/libz-sys-0123456789abcdef/out/include"],
        ),
        (
            "two units of one crate",
            vec![
                check_z,
                "/work/check/target/debug/build/libz-sys-fedcba9876543210/out/include",
            ],
        ),
    ] {
        let maps = maps_for("/work/check/target", &includes);
        assert!(no_dep_map(&maps), "{why}: {maps:?}");
    }
    let two = maps_for(
        "/work/check/target",
        &[
            check_z,
            "/work/check/target/debug/build/libz-sys-fedcba9876543210/out/include",
        ],
    );
    assert_eq!(
        mapped(&two, &format!("-I{check_z}")),
        format!("-I{CC_TARGET_SENTINEL}/debug/build/libz-sys-0123456789abcdef/out/include"),
        "two units of one crate keep the hash"
    );
    // A target triple between the target directory and the profile.
    let cross = maps_for(
        "/work/check/target/aarch64-unknown-linux-gnu",
        &[
            "/work/check/target/aarch64-unknown-linux-gnu/debug/build/libz-sys-0123456789abcdef/out/include",
        ],
    );
    assert_eq!(
        mapped(
            &cross,
            "-I/work/check/target/aarch64-unknown-linux-gnu/debug/build/libz-sys-0123456789abcdef/out/include"
        ),
        shared
    );
    // One map per root: pushing the same include twice adds nothing.
    let twice = maps_for("/work/check/target", &[check_z, check_z]);
    assert_eq!(
        twice
            .iter()
            .filter(|m| m.to.starts_with(CC_DEP_OUT_DIR_SENTINEL))
            .count(),
        1
    );
    // The map ends at `out` however deep the include directory sits
    // below it, and when the include directory is `out` itself.
    let deep = "/work/check/target/debug/build/libz-sys-0123456789abcdef/out/include/git2";
    let at_out = "/work/check/target/debug/build/libz-sys-0123456789abcdef/out";
    for dir in [deep, at_out] {
        let maps = maps_for("/work/check/target", &[dir]);
        assert_eq!(
            mapped(&maps, &format!("-I{deep}")),
            format!("-I{CC_DEP_OUT_DIR_SENTINEL}/libz-sys/include/git2"),
            "include directory {dir}"
        );
        assert_eq!(
            mapped(&maps, &format!("-I{at_out}")),
            format!("-I{CC_DEP_OUT_DIR_SENTINEL}/libz-sys"),
            "include directory {dir}"
        );
    }
}

/// A keyed variable can name a directory under this build's target; mapped,
/// two build directories share the memo, unmapped they do not.
#[test]
fn memo_key_maps_environment_values_like_arguments() {
    let compiler = memo_test_compiler();
    let parsed = CcArgs::parse(&[compiler, "-c".to_string(), "memo-source.c".to_string()]).unwrap();
    let maps_for = |job: &str| {
        vec![CcPrefixMap {
            from: format!("/work/{job}/target"),
            to: CC_TARGET_SENTINEL.to_string(),
        }]
    };
    let key = |job: &str| {
        let mut invocation = parsed.clone();
        invocation.invocation_env.set(
            "CPATH",
            format!("/work/{job}/target/debug/build/kt-sys-1/out/include"),
        );
        test_memo_key(&invocation, &maps_for(job), "test compiler version").unwrap()
    };
    let a = key("job-a");
    let b = key("job-b");
    assert_eq!(
        a, b,
        "the mapped value is the same in both build directories"
    );
    let mut elsewhere_invocation = parsed.clone();
    elsewhere_invocation
        .invocation_env
        .set("CPATH", "/elsewhere/include");
    let elsewhere = test_memo_key(
        &elsewhere_invocation,
        &maps_for("job-a"),
        "test compiler version",
    )
    .unwrap();
    assert_ne!(
        elsewhere, a,
        "an include directory outside the maps still keys"
    );
}

/// The env-reading wrapper: an empty OUT_DIR or SDKROOT is unset, the
/// OUT_DIR maps ride only on an enabled normalizer, and pushing the same
/// roots twice leaves one map per root.
#[test]
fn out_dir_and_sdk_maps_follow_the_environment_and_the_normalize_switch() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("target/debug/build/pkg-1/out");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::write(dir.path().join("a.c"), "int a;\n").unwrap();
    let env = InvocationEnv::from_parts(
        [
            ("OUT_DIR", out.as_os_str().to_owned()),
            ("SDKROOT", "".into()),
            ("KACHE_BASE_DIR", "".into()),
        ],
        Some(dir.path().to_path_buf()),
        None,
        dir.path().to_path_buf(),
    );
    let mut parsed = CcArgs::parse_for(&s(&["cc", "-c", "a.c", "-o", "a.o"]), &env).unwrap();
    let has = |maps: &[CcPrefixMap], to: &str| maps.iter().any(|m| m.to == to);
    let maps = cc_prefix_maps(&parsed, &[]);
    assert!(has(&maps, CC_OUT_DIR_SENTINEL), "{maps:?}");
    assert!(has(&maps, CC_TARGET_SENTINEL), "{maps:?}");
    assert!(
        !has(&maps, CC_BASE_SENTINEL),
        "an empty base directory is unset"
    );
    assert!(
        !has(&maps, CC_SDKROOT_SENTINEL),
        "an empty SDKROOT is unset"
    );
    let base = dir.path().join("explicit-base");
    parsed.invocation_env.set("KACHE_BASE_DIR", &base);
    let with_base = cc_prefix_maps(&parsed, &[]);
    assert!(
        with_base
            .iter()
            .any(|map| Path::new(&map.from) == base && map.to == "/kache/base-dir"),
        "the client-supplied base must retain its own map: {with_base:?}",
    );
    parsed.invocation_env.set("KACHE_BASE_DIR", "");

    let dep_include = dir
        .path()
        .join("target/debug/build/libz-sys-0123456789abcdef/out/include");
    std::fs::create_dir_all(&dep_include).unwrap();
    for include_args in [
        s(&["-isystem", dep_include.to_str().unwrap()]),
        vec![format!("-isystem{}", dep_include.display())],
    ] {
        let mut with_include = parsed.clone();
        with_include.rest.extend(include_args);
        let dep_maps = cc_prefix_maps(&with_include, &[]);
        let joined = format!("-isystem{}", dep_include.display());
        assert_eq!(
            apply_cc_prefix_maps_to_bytes(joined.into_bytes(), &dep_maps),
            format!("-isystem{CC_DEP_OUT_DIR_SENTINEL}/libz-sys/include").into_bytes(),
            "system include directories must discover the dependency OUT_DIR map"
        );
    }

    let froms: std::collections::HashSet<&str> = maps.iter().map(|m| m.from.as_str()).collect();
    assert_eq!(froms.len(), maps.len(), "one map per root: {maps:?}");

    parsed.invocation_env.set("SDKROOT", dir.path().join("sdk"));
    assert!(has(&cc_prefix_maps(&parsed, &[]), CC_SDKROOT_SENTINEL));

    parsed.invocation_env.set("OUT_DIR", "");
    let maps = cc_prefix_maps(&parsed, &[]);
    assert!(
        !has(&maps, CC_OUT_DIR_SENTINEL),
        "an empty OUT_DIR is unset"
    );
    assert!(!has(&maps, CC_TARGET_SENTINEL));

    parsed.invocation_env.set("OUT_DIR", out.as_os_str());
    parsed.invocation_env.set("KACHE_CC_PATH_NORMALIZE", "0");
    assert!(
        cc_prefix_maps(&parsed, &[]).is_empty(),
        "no maps at all when normalization is off, OUT_DIR included"
    );

    let mut twice = Vec::new();
    push_cargo_out_dir_maps(&mut twice, dir.path(), &out);
    let once = twice.len();
    push_cargo_out_dir_maps(&mut twice, dir.path(), &out);
    assert_eq!(
        twice.len(),
        once,
        "roots already mapped are not pushed again"
    );
    let twice_froms: std::collections::HashSet<&str> =
        twice.iter().map(|m| m.from.as_str()).collect();
    assert_eq!(
        twice_froms.len(),
        once,
        "no root is mapped twice: {twice:?}"
    );
    assert!(
        (2..=4).contains(&once),
        "each root once per spelling, canonical or not: {twice:?}"
    );
}

/// The per-process memo of the prefix maps answers only for the same
/// configured base dirs: a change there recomputes them.
#[test]
fn remembered_prefix_maps_follow_the_configured_base_dirs() {
    let mut lock = crate::test_support::process_state_test_lock();
    let dir = lock.enter();
    std::fs::write(dir.as_path().join("a.c"), "int a;\n").unwrap();
    let saved: Vec<(&str, Option<std::ffi::OsString>)> = [
        "OUT_DIR",
        "SDKROOT",
        "KACHE_CC_PATH_NORMALIZE",
        "KACHE_BASE_DIR",
    ]
    .into_iter()
    .map(|name| (name, std::env::var_os(name)))
    .collect();
    // SAFETY: the process-state lock serialises environment edits.
    unsafe {
        for (name, _) in &saved {
            std::env::remove_var(name);
        }
    }
    let parsed = CcArgs::parse(&s(&["cc", "-c", "a.c", "-o", "a.o"])).unwrap();
    let base = vec![
        std::env::current_dir()
            .unwrap()
            .to_string_lossy()
            .into_owned(),
    ];
    let is_base = |maps: &[CcPrefixMap]| {
        maps.iter()
            .any(|m| m.to == crate::path_normalizer::configured_base_dir_target(0))
    };

    assert!(!is_base(&cc_prefix_maps(&parsed, &[])));
    let with_base = cc_prefix_maps(&parsed, &base);
    assert!(is_base(&with_base), "{with_base:?}");
    assert_eq!(with_base, cc_prefix_maps_uncached(&parsed, &base));
    assert_eq!(cc_prefix_maps(&parsed, &base), with_base);

    unsafe {
        for (name, value) in saved {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
    }
}

/// Only a memo captured from the compile's own read set goes to the
/// daemon; one from a preceding expansion stays on the revalidating path,
/// and so does one with a stamp observed before it settled.
#[test]
fn only_a_captured_memo_is_handed_to_the_daemon_and_discarding_forgets_it() {
    let input = crate::cache_key::CcPreprocessMemoInput {
        name: "a.h".to_string(),
        mapped: "m".repeat(64),
        content: "c".repeat(64),
        fingerprint: crate::cache_key::FileFingerprint {
            path: "/x/a.h".to_string(),
            size: 1,
            mtime_ns: 2,
            ctime_ns: 3,
            inode: 4,
            refs_id: None,
        },
        observed_ns: 3 + crate::cache_key::HASH_SETTLE_NS,
    };
    let pending = |captured| PendingCcPreprocessMemo {
        memo_key: "k".repeat(64),
        preprocessed_hash: "p".repeat(64),
        fingerprints: vec![input.clone()],
        prefix_maps: Vec::new(),
        captured,
        shadowing: None,
        lookups: Some(b"proof".to_vec()),
    };
    let compiler = CcCompiler::new();
    assert!(compiler.captured_preprocess_memo().is_none());

    compiler
        .pending_preprocess_memo
        .replace(Some(pending(false)));
    assert!(compiler.captured_preprocess_memo().is_none());

    compiler
        .pending_preprocess_memo
        .replace(Some(pending(true)));
    let memo = compiler.captured_preprocess_memo().unwrap();
    assert_eq!(memo.memo_key, "k".repeat(64));
    assert_eq!(memo.preprocessed_hash, "p".repeat(64));
    assert_eq!(memo.lookups.as_deref(), Some(&b"proof"[..]));
    assert_eq!(
        memo.inputs,
        vec![crate::daemon_publish::memo_input_for_wire(&input)]
    );
    // Handing it over leaves it pending until the daemon has taken it.
    assert!(compiler.pending_preprocess_memo.borrow().is_some());

    // A daemon from an older release would record any stamp it is given.
    let mut unsettled = input.clone();
    unsettled.name = "b.h".to_string();
    unsettled.observed_ns -= 1;
    compiler
        .pending_preprocess_memo
        .replace(Some(PendingCcPreprocessMemo {
            fingerprints: vec![input.clone(), unsettled],
            ..pending(true)
        }));
    assert!(compiler.captured_preprocess_memo().is_none());
    assert!(
        compiler.pending_preprocess_memo.borrow().is_some(),
        "the wrapper records it itself"
    );

    compiler.discard_preprocess_memo();
    assert!(compiler.pending_preprocess_memo.borrow().is_none());
}

/// A memo identity spelled in mapped or toolchain paths is shared by
/// every checkout; one that spells a raw checkout root is not.
#[test]
fn a_memo_identity_is_portable_only_when_every_root_is_mapped() {
    let parse = |argv: &[&str]| {
        CcArgs::parse(&argv.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
    };
    let maps = vec![CcPrefixMap {
        from: "/work/checkout".to_string(),
        to: CC_ROOT_SENTINEL.to_string(),
    }];
    let cwd = Path::new("/work/checkout/build");
    assert!(cc_memo_identity_portable(
        &parse(&[
            "cc",
            "-I/work/checkout/include",
            "-I/usr/include/foo",
            "-c",
            "../src/a.c"
        ]),
        cwd,
        &maps
    ));
    assert!(
        !cc_memo_identity_portable(&parse(&["cc", "-c", "a.c"]), Path::new("/tmp/build"), &maps),
        "an unmapped working directory"
    );
    assert!(
        !cc_memo_identity_portable(&parse(&["cc", "-c", "/tmp/elsewhere/a.c"]), cwd, &maps),
        "an unmapped source"
    );
    assert!(
        !cc_memo_identity_portable(&parse(&["cc", "-I/tmp/gen", "-c", "a.c"]), cwd, &maps),
        "an unmapped include directory"
    );
    assert!(
        !cc_memo_identity_portable(&parse(&["cc", "-c", "a.c"]), cwd, &[]),
        "no maps at all"
    );
    let catch_all = vec![
        CcPrefixMap {
            from: "/tmp/oot-build".to_string(),
            to: CC_BUILD_SENTINEL.to_string(),
        },
        CcPrefixMap {
            from: "/tmp/checkout".to_string(),
            to: CC_BASE_SENTINEL.to_string(),
        },
    ];
    assert!(
        !cc_memo_identity_portable(
            &parse(&["cc", "-c", "/tmp/checkout/src/a.c"]),
            Path::new("/tmp/oot-build"),
            &catch_all
        ),
        "a working directory the catch-all sentinel stands for is this checkout's"
    );
    let source_only = vec![
        CcPrefixMap {
            from: "/tmp/oot-build".to_string(),
            to: CC_BUILD_SENTINEL.to_string(),
        },
        CcPrefixMap {
            from: "/src/lib".to_string(),
            to: CC_SOURCE_SENTINEL.to_string(),
        },
        CcPrefixMap {
            from: "/tmp/checkout".to_string(),
            to: CC_BASE_SENTINEL.to_string(),
        },
    ];
    assert!(
        !cc_memo_identity_portable(
            &parse(&["cc", "-I/tmp/checkout/include", "-c", "/src/lib/a.c"]),
            Path::new("/tmp/checkout/build"),
            &source_only
        ),
        "a source only the source sentinel covers"
    );
    // The maps the wrapper derives for a build directory beside the sources:
    // the working directory takes the build sentinel, and the root covers it.
    #[cfg(unix)]
    {
        let beside = parse(&[
            "cc",
            "-I/work/checkout/include",
            "-I.",
            "-c",
            "/work/checkout/src/a.c",
        ]);
        let derived = cc_prefix_maps_for(&beside, cwd);
        assert_eq!(
            cc_mapped_path(cwd, &derived),
            CC_BUILD_SENTINEL,
            "{derived:?}"
        );
        assert!(
            cc_memo_identity_portable(&beside, cwd, &derived),
            "{derived:?}"
        );
    }
}

/// pkg-config flags name `-I` directories under the sysroot. They are the
/// toolchain's, so they do not make the identity this checkout's own.
#[test]
fn an_include_under_the_named_sysroot_keeps_a_memo_identity_portable() {
    let maps = vec![CcPrefixMap {
        from: "/work/checkout".to_string(),
        to: CC_ROOT_SENTINEL.to_string(),
    }];
    let portable_from = |cwd: &str, flags: &[&str], source: &str| {
        let mut argv = vec!["cc".to_string()];
        argv.extend(flags.iter().map(|flag| (*flag).to_string()));
        argv.extend(["-c".to_string(), source.to_string()]);
        cc_memo_identity_portable(&CcArgs::parse(&argv).unwrap(), Path::new(cwd), &maps)
    };
    let portable = |flags: &[&str]| portable_from("/work/checkout/build", flags, "a.c");
    let gtk = "-I/toolchain/sysroot/usr/include/gtk-3.0";

    assert!(portable(&["--sysroot", "/toolchain/sysroot", gtk]));
    assert!(portable(&["--sysroot=/toolchain/sysroot", gtk]));
    assert!(portable(&["-isysroot", "/toolchain/sysroot", gtk]));
    assert!(!portable(&[gtk]), "no sysroot named");
    assert!(
        !portable(&["--sysroot=/toolchain/sysroot", "-I/tmp/gen"]),
        "a directory outside the sysroot"
    );
    assert!(
        !portable(&[
            "--sysroot=/toolchain/sysroot",
            "-I/toolchain/sysroot-other/include"
        ]),
        "a sibling whose name starts the same"
    );
    assert!(
        !portable(&["--sysroot=/", "-I/tmp/gen"]),
        "`/` as the sysroot covers every path and vouches for none"
    );
    assert!(
        !portable(&[
            "--sysroot=/toolchain/sysroot",
            "-I/toolchain/sysroot/../../tmp/gen"
        ]),
        "a `..` that climbs out of the sysroot"
    );
    assert!(
        !portable(&[
            "--sysroot=/toolchain/old",
            "--sysroot=/toolchain/sysroot",
            "-I/toolchain/old/include"
        ]),
        "a sysroot a later flag replaced"
    );
    // Only `-I` directories: a working directory or a source under the
    // sysroot is still this checkout's.
    assert!(
        !portable_from(
            "/toolchain/sysroot/work",
            &["--sysroot=/toolchain/sysroot"],
            "/work/checkout/a.c"
        ),
        "a working directory under the sysroot"
    );
    assert!(
        !portable_from(
            "/work/checkout/build",
            &["--sysroot=/toolchain/sysroot"],
            "/toolchain/sysroot/src/a.c"
        ),
        "a source under the sysroot"
    );
}

#[test]
fn a_memo_hash_carries_the_path_bound_flag() {
    let digest = "a".repeat(64);
    assert_eq!(cc_memo_hash(&digest, false), digest);
    assert_eq!(cc_memo_hash(&digest, true), format!("pb:{digest}"));
    assert_eq!(cc_memo_hash_parts(&digest), (digest.as_str(), false));
    assert_eq!(
        cc_memo_hash_parts(&format!("pb:{digest}")),
        (digest.as_str(), true)
    );
}

/// The memo identity folds the mapping targets as a set: two checkouts
/// whose roots sort differently by length still agree.
#[test]
fn memo_key_ignores_the_order_of_the_prefix_maps() {
    let _lock = crate::test_support::process_state_test_lock();
    let compiler = memo_test_compiler();
    let parsed = CcArgs::parse(&[compiler, "-c".to_string(), "memo-source.c".to_string()]).unwrap();
    let map = |from: &str, to: &str| CcPrefixMap {
        from: from.to_string(),
        to: to.to_string(),
    };
    let short_base = vec![
        map("/work/a/oot-build", CC_BUILD_SENTINEL),
        map("/work/a/src", CC_BASE_SENTINEL),
    ];
    let long_base = vec![
        map("/tmp/.tmpEQwlo9-long", CC_BASE_SENTINEL),
        map("/tmp/oot-build", CC_BUILD_SENTINEL),
    ];
    assert_eq!(
        test_memo_key(&parsed, &short_base, "v").unwrap(),
        test_memo_key(&parsed, &long_base, "v").unwrap()
    );
    let other_targets = vec![map("/work/a/oot-build", CC_BUILD_SENTINEL)];
    assert_ne!(
        test_memo_key(&parsed, &short_base, "v").unwrap(),
        test_memo_key(&parsed, &other_targets, "v").unwrap(),
        "a different set of targets is a different mapping"
    );
}

/// Generated-argv properties for the C/C++ adapter. The examples above pin
/// individual flags; these check the invariants over mixes of them.
mod properties {
    use super::*;
    use proptest::prelude::*;
    use proptest::sample::{Index, select, subsequence};

    const PROGRAMS: &[&str] = &[
        "cc",
        "gcc",
        "clang",
        "clang++",
        "clang-cl",
        "/usr/bin/c++",
        "zigcc",
    ];

    /// Tokens with their own branch in the parser, the classifier or the
    /// procedural refusals, so generated lines reach those branches.
    const SPECIAL_TOKENS: &[&str] = &[
        "-c",
        "-E",
        "-S",
        "-o",
        "-",
        "-x",
        "c++",
        "cuda",
        "-xc",
        "-I",
        "-D",
        "-U",
        "-MF",
        "-MT",
        "-MQ",
        "-MD",
        "-MMD",
        "-Xclang",
        "-arch",
        "-include",
        "--include",
        "--include=x.pch",
        "-std=c++17",
        "-std:c++17",
        "-O2",
        "-Ofast",
        "-g",
        "-g3",
        "--driver-mode=cl",
        "/c",
        "/Fo",
        "-Fox.obj",
        "/Z7",
        "-Wa,--debug-prefix-map=/a=/b",
        "-Wa,--debug-prefix-map=",
        "@args.rsp",
        "@",
        "a.c",
        "b.cpp",
        "k.cu",
        "x.pch",
        "--coverage",
        "-gsplit-dwarf",
        "-fmodules",
        "",
    ];

    fn argv_token() -> impl Strategy<Value = String> {
        prop_oneof![
            4 => select(SPECIAL_TOKENS).prop_map(str::to_string),
            2 => "[-/@]?[A-Za-z0-9=,._+/:-]{0,10}",
            1 => ".{0,8}",
        ]
    }

    /// A single-source `-c` compile whose every flag is modeled, in a
    /// random order. `extra` units are drawn from `optional`.
    fn compile_units(
        optional: &'static [&'static [&'static str]],
    ) -> impl Strategy<Value = Vec<Vec<String>>> {
        subsequence(optional, 0..=optional.len())
            .prop_map(|units| {
                let mut all = vec![vec!["-c".to_string()], vec!["prop.c".to_string()]];
                all.extend(
                    units
                        .into_iter()
                        .map(|unit| unit.iter().map(|arg| arg.to_string()).collect()),
                );
                all
            })
            .prop_shuffle()
    }

    /// Modeled flags a cacheable line may carry.
    const MODELED_UNITS: &[&[&str]] = &[
        &["-O2"],
        &["-g"],
        &["-fPIC"],
        &["-std=c11"],
        &["-DKACHE_PROP=1"],
        &["-Iinclude"],
        &["-Wall"],
        &["-MD"],
        &["-MF", "prop.d"],
        &["-arch", "arm64"],
        &["-o", "prop-out.o"],
    ];

    /// Modeled flags outside the families `modeled_value_change` varies.
    const NEUTRAL_UNITS: &[&[&str]] = &[
        &["-Iinclude"],
        &["-Wall"],
        &["-MD"],
        &["-MF", "prop.d"],
        &["-o", "prop-out.o"],
    ];

    fn argv(program: &str, units: &[Vec<String>]) -> Vec<String> {
        std::iter::once(program.to_string())
            .chain(units.iter().flatten().cloned())
            .collect()
    }

    fn cacheable(argv: &[String], allow: &[String]) -> bool {
        CcArgs::parse(argv)
            .unwrap()
            .refuse_reasons(allow)
            .is_empty()
    }

    fn names_unsupported_flag(reasons: &[RefuseReason]) -> bool {
        reasons
            .iter()
            .any(|r| matches!(r, RefuseReason::Unsupported(d) if d.contains("unsupported flag")))
    }

    /// A flag `CC_FLAGS` does not classify: real ones the adapter
    /// deliberately leaves out, plus made-up spellings.
    fn unmodeled_flag() -> impl Strategy<Value = String> {
        prop_oneof![
            select(
                &[
                    "-Ofast",
                    "-O4",
                    "-march=native",
                    "-fsanitize=address",
                    "-pg",
                    "-target",
                    "--target=aarch64-linux-gnu",
                    "-fprofile-generate",
                    "-mllvm",
                    "-gdwarf-5",
                ][..]
            )
            .prop_map(str::to_string),
            "-[A-Za-z][A-Za-z0-9_=,.+-]{0,12}",
            "--[a-z][a-z0-9-]{0,12}",
        ]
        .prop_filter("CC_FLAGS classifies it", |flag| {
            classify_cc_flag(flag, Dialect::Gnu).is_none()
        })
    }

    /// The fields `cache_key_with` hashes by name for the modeled codegen
    /// flags; `-D` reaches the key through the preprocessor argv instead.
    fn keyed_fields(
        parsed: &CcArgs,
    ) -> (
        Option<OptLevel>,
        Option<u8>,
        Option<String>,
        Option<&'static str>,
        String,
    ) {
        (
            parsed.optimization,
            parsed.debug_level,
            parsed.std.clone(),
            parsed.pic,
            parsed.cache_target_arch(),
        )
    }

    /// Two spellings of one modeled flag with different values, and whether
    /// that value is keyed through the preprocessor argv (`-D`) rather than
    /// a named key field.
    fn modeled_value_change() -> impl Strategy<Value = (Vec<String>, Vec<String>, bool)> {
        fn distinct(
            values: &'static [&'static str],
        ) -> impl Strategy<Value = (&'static str, &'static str)> {
            (select(values), select(values)).prop_filter("same value", |(a, b)| a != b)
        }
        let one = |s: &str| vec![s.to_string()];
        prop_oneof![
            distinct(&["-O0", "-O1", "-O2", "-O3", "-Os", "-Oz", "-Og"]).prop_map(move |(a, b)| (
                one(a),
                one(b),
                false
            )),
            distinct(&["-g0", "-g1", "-g2", "-g3"]).prop_map(move |(a, b)| (one(a), one(b), false)),
            distinct(&["-fPIC", "-fpic", "-fPIE", "-fpie"]).prop_map(move |(a, b)| (
                one(a),
                one(b),
                false
            )),
            distinct(&[
                "-std=c99",
                "-std=c11",
                "-std=gnu11",
                "-std=c++17",
                "-std=c++20"
            ])
            .prop_map(move |(a, b)| (one(a), one(b), false)),
            distinct(&["x86_64", "arm64", "arm64e", "i386"]).prop_map(|(a, b)| {
                (
                    vec!["-arch".to_string(), a.to_string()],
                    vec!["-arch".to_string(), b.to_string()],
                    false,
                )
            }),
            distinct(&["-DKACHE_V=1", "-DKACHE_V=2", "-DKACHE_V", "-DKACHE_W=1"])
                .prop_map(move |(a, b)| (one(a), one(b), true)),
        ]
    }

    /// Unmodeled flags a user might allow-list; all unclassified.
    const ALLOW_LISTED: &[&str] = &[
        "-fkache-prop-a",
        "-fkache-prop-b",
        "--kache-prop-c",
        "-mkache-prop-d",
    ];

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 64,
            max_shrink_iters: 256,
            ..ProptestConfig::default()
        })]

        /// Parsing, refusal and every key-input helper return on any argv.
        #[test]
        fn cc_argument_handling_never_panics(
            program in select(PROGRAMS),
            rest in proptest::collection::vec(argv_token(), 0..24),
            allow in proptest::collection::vec(argv_token(), 0..3),
        ) {
            let argv = std::iter::once(program.to_string()).chain(rest).collect::<Vec<_>>();
            let parsed = CcArgs::parse(&argv).expect("a non-empty argv parses");
            let _ = parsed.refuse_reasons(&allow);
            let _ = parsed.config_args();
            let _ = build_preprocess_args(&parsed);
            let _ = parsed.compiler_output_paths();
            let _ = parsed.depinfo_output_path();
            let _ = parsed.depinfo_anchor();
            let _ = parsed.cache_target_arch();
            let _ = parsed.embeds_codeview_debug();
            let _ = cc_extra_flags_for_key(&parsed, &allow);
            let _ = cc_raw_flags_for_key(&parsed, &[]);
            let _ = cc_flags_need_resolved_invocation(&parsed);
            let _ = cc_resolved_per_tu_paths(&parsed);
        }

        /// Fail closed: a flag `CC_FLAGS` does not classify, bare or forwarded
        /// with `-Xclang`, refuses the compile. Allow-listing it is the only
        /// way past the classifier, and then it is keyed verbatim.
        #[test]
        fn cc_unmodeled_flag_is_refused_unless_allow_listed_and_keyed(
            mut units in compile_units(MODELED_UNITS),
            flag in unmodeled_flag(),
            forwarded in any::<bool>(),
            at in any::<Index>(),
            allow_listed in any::<bool>(),
        ) {
            prop_assume!(!(forwarded && XCLANG_INERT_CC1_FLAGS.contains(&flag.as_str())));
            prop_assert!(cacheable(&argv("cc", &units), &[]), "base line is cacheable");

            let unit = if forwarded { vec!["-Xclang".to_string(), flag.clone()] } else { vec![flag.clone()] };
            units.insert(at.index(units.len() + 1), unit);
            let parsed = CcArgs::parse(&argv("cc", &units)).unwrap();
            let allow = if allow_listed { vec![flag.clone()] } else { Vec::new() };
            let reasons = parsed.refuse_reasons(&allow);
            if allow_listed {
                prop_assert!(!names_unsupported_flag(&reasons), "{reasons:?}");
                prop_assert!(cc_extra_flags_for_key(&parsed, &allow).contains(&flag.as_str()));
            } else {
                prop_assert!(!reasons.is_empty(), "{flag} was accepted unkeyed");
            }
        }

        /// A different value for a modeled flag changes what the key hashes
        /// for it, and both lines stay cacheable.
        #[test]
        fn cc_modeled_flag_values_reach_the_key(
            units in compile_units(NEUTRAL_UNITS),
            (a, b, via_preprocessor) in modeled_value_change(),
            at in any::<Index>(),
        ) {
            let with = |value: &Vec<String>| {
                let mut units = units.clone();
                units.insert(at.index(units.len() + 1), value.clone());
                argv("cc", &units)
            };
            let (argv_a, argv_b) = (with(&a), with(&b));
            prop_assert!(cacheable(&argv_a, &[]) && cacheable(&argv_b, &[]));
            let (parsed_a, parsed_b) = (CcArgs::parse(&argv_a).unwrap(), CcArgs::parse(&argv_b).unwrap());
            if via_preprocessor {
                prop_assert_ne!(build_preprocess_args(&parsed_a), build_preprocess_args(&parsed_b));
            } else {
                prop_assert_ne!(keyed_fields(&parsed_a), keyed_fields(&parsed_b));
            }
        }

        /// Allow-listed flags are keyed as a sorted set: reordering or
        /// repeating them, or listing entries the line does not use, changes
        /// nothing the key hashes.
        #[test]
        fn cc_allow_listed_flags_key_the_same_in_any_order(
            units in compile_units(MODELED_UNITS),
            extras in subsequence(ALLOW_LISTED, 1..=ALLOW_LISTED.len()).prop_shuffle(),
            reordered in any::<Index>(),
            repeated in any::<Index>(),
        ) {
            let allow: Vec<String> = ALLOW_LISTED.iter().map(|f| f.to_string()).collect();
            for flag in ALLOW_LISTED {
                prop_assert!(classify_cc_flag(flag, Dialect::Gnu).is_none(), "{flag} is modeled");
            }
            let line = |extras: &[&str]| {
                let mut units = units.clone();
                units.extend(extras.iter().map(|f| vec![f.to_string()]));
                argv("cc", &units)
            };
            let mut other = extras.clone();
            other.rotate_left(reordered.index(extras.len()));
            other.push(extras[repeated.index(extras.len())]);
            let (argv_a, argv_b) = (line(&extras), line(&other));
            prop_assert!(cacheable(&argv_a, &allow) && cacheable(&argv_b, &allow));
            let (parsed_a, parsed_b) = (CcArgs::parse(&argv_a).unwrap(), CcArgs::parse(&argv_b).unwrap());
            prop_assert_eq!(
                cc_extra_flags_for_key(&parsed_a, &allow),
                cc_extra_flags_for_key(&parsed_b, &allow)
            );
            prop_assert_eq!(keyed_fields(&parsed_a), keyed_fields(&parsed_b));
        }
    }
}

#[test]
fn clang_cl_separate_value_is_not_read_as_a_flag() {
    // cargo-xwin passes include dirs as `-I <dir>` with absolute Unix paths.
    // Under clang-cl a leading `/` spells a flag, but the token is `-I`'s
    // value and the compile is cacheable.
    for argv in [
        &[
            "clang-cl",
            "-c",
            "-I",
            "/abs/include",
            "/Fofoo.obj",
            "foo.c",
        ][..],
        &["clang-cl", "-c", "foo.c", "-o", "/abs/out/foo.obj"][..],
        &["gcc", "-c", "-I", "/abs/include", "-o", "foo.o", "foo.c"][..],
    ] {
        let parsed = CcArgs::parse(&s(argv)).unwrap();
        let reasons = parsed.refuse_reasons(&[]);
        assert!(reasons.is_empty(), "{argv:?}: {reasons:?}");
    }
    let parsed = CcArgs::parse(&s(&[
        "clang-cl",
        "-c",
        "-I",
        "/abs/include",
        "/Fofoo.obj",
        "foo.c",
    ]))
    .unwrap();
    assert_eq!(parsed.includes, vec![PathBuf::from("/abs/include")]);
}

#[test]
fn clang_cl_flag_after_a_separate_value_is_still_classified() {
    // Only the one value token is skipped: an unmodeled flag right after it,
    // or after a flag that takes no value, still refuses the compile.
    for (argv, flag) in [
        (
            &[
                "clang-cl",
                "-c",
                "-I",
                "/abs/include",
                "/kache-unknown",
                "foo.c",
            ][..],
            "/kache-unknown",
        ),
        (
            &["clang-cl", "-c", "/kache-unknown", "foo.c"][..],
            "/kache-unknown",
        ),
    ] {
        let parsed = CcArgs::parse(&s(argv)).unwrap();
        let reasons = format!("{:?}", parsed.refuse_reasons(&[]));
        assert!(reasons.contains(flag), "{argv:?}: {reasons}");
    }
}

/// The compile cargo-xwin's `CFLAGS_x86_64_pc_windows_msvc` produces through
/// the `cc` crate (libwebp-sys, cross-compiled from Linux).
fn cargo_xwin_clang_cl_argv() -> Vec<String> {
    s(&[
        "clang-cl",
        "-nologo",
        "-MT",
        "-O2",
        "-Brepro",
        "--target=x86_64-pc-windows-msvc",
        "-I",
        "/home/u/.cargo/registry/src/libwebp-sys-0.9.6/vendor",
        "-D_CRT_SECURE_NO_WARNINGS",
        "-msse4.1",
        "-DNDEBUG=1",
        "--target=x86_64-pc-windows-msvc",
        "-Wno-unused-command-line-argument",
        "-fuse-ld=lld-link",
        "/imsvc",
        "/home/u/.cache/cargo-xwin/xwin/crt/include",
        "/imsvc",
        "/home/u/.cache/cargo-xwin/xwin/sdk/include/ucrt",
        "-Fo/home/u/target/out/ba9ae331e1c03d63-sharpyuv_cpu.o",
        "-c",
        "--",
        "/home/u/.cargo/registry/src/libwebp-sys-0.9.6/vendor/sharpyuv/sharpyuv_cpu.c",
    ])
}

#[test]
fn cargo_xwin_clang_cl_compile_is_cacheable() {
    let parsed = CcArgs::parse(&cargo_xwin_clang_cl_argv()).unwrap();
    let reasons = parsed.refuse_reasons(&[]);
    assert!(reasons.is_empty(), "{reasons:?}");
    assert_eq!(parsed.sources.len(), 1);
}

#[test]
fn clang_cl_system_include_and_linker_selection_rows() {
    use crate::compiler::flags::{Dialect, FlagClass};
    for flag in [
        "/imsvc",
        "-imsvc",
        "/imsvcC:\\sdk\\include",
        "-imsvc/sdk/include",
    ] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Cl),
            Some(FlagClass::PreprocessorCaptured),
            "{flag}"
        );
    }
    // `-imsvc` is a clang-cl spelling only.
    assert_eq!(classify_cc_flag("-imsvc", Dialect::Gnu), None);
    for dialect in [Dialect::Gnu, Dialect::Cl] {
        assert_eq!(
            classify_cc_flag("-fuse-ld=lld-link", dialect),
            Some(FlagClass::RawKeyed)
        );
    }
    // The joined spelling is one token; nothing after it is consumed.
    let parsed = CcArgs::parse(&s(&[
        "clang-cl",
        "-c",
        "/imsvcC:\\sdk",
        "/kache-unknown",
        "foo.c",
    ]))
    .unwrap();
    assert!(format!("{:?}", parsed.refuse_reasons(&[])).contains("/kache-unknown"));
}

#[test]
fn clang_cl_system_include_dirs_stay_in_the_preprocessor_expansion() {
    // The SDK headers must reach the key: `/EP` keeps `/imsvc <dir>`.
    let parsed = CcArgs::parse(&cargo_xwin_clang_cl_argv()).unwrap();
    let args = build_preprocess_args(&parsed);
    let at = args
        .iter()
        .position(|arg| arg == "/imsvc")
        .expect("/imsvc kept");
    assert_eq!(args[at + 1], "/home/u/.cache/cargo-xwin/xwin/crt/include");
}

#[test]
fn clang_cl_dash_system_include_consumes_only_its_value() {
    let parsed = CcArgs::parse(&s(&[
        "clang-cl",
        "-c",
        "-imsvc",
        "/sdk/include",
        "/kache-unknown",
        "foo.c",
    ]))
    .unwrap();
    let unsupported = parsed
        .refuse_reasons(&[])
        .iter()
        .map(|reason| reason.description())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(unsupported.contains("/kache-unknown"), "{unsupported}");
    assert!(!unsupported.contains("/sdk/include"), "{unsupported}");
    let args = build_preprocess_args(&parsed);
    let at = args.iter().position(|arg| arg == "-imsvc").unwrap();
    assert_eq!(args[at + 1], "/sdk/include");
}

/// A check from Firefox's configure on Windows, where the compiler runs
/// against the Visual Studio toolchain `mach bootstrap` downloads (#1825).
fn firefox_winsysroot_argv(root: &str) -> Vec<String> {
    s(&[
        "clang-cl",
        "-fms-compatibility-version=19.51",
        "-winsysroot",
        root,
        "conftest.c",
        "-c",
        "-IC:/Users/u/.mozbuild/vs/VC/Tools/MSVC/14.51.36231/include",
    ])
}

#[test]
fn clang_cl_toolchain_root_is_cacheable_and_keyed_by_the_probe() {
    use crate::compiler::flags::{Dialect, FlagClass};
    for flag in [
        "/winsysroot",
        "-winsysroot",
        "/winsysrootC:\\vs",
        "-winsysroot/opt/vs",
    ] {
        assert_eq!(
            classify_cc_flag(flag, Dialect::Cl),
            Some(FlagClass::CapturedByProbe),
            "{flag}"
        );
    }
    // gcc and clang have no such flag, and clang's own spelling of it is
    // not one kache knows.
    assert_eq!(classify_cc_flag("-winsysroot", Dialect::Gnu), None);
    for dialect in [Dialect::Gnu, Dialect::Cl] {
        assert_eq!(
            classify_cc_flag("-Xmicrosoft-windows-sys-root", dialect),
            None,
            "{dialect:?}"
        );
    }

    // The root is the flag's value under either spelling of a path, and the
    // token after it is still classified.
    for root in ["C:/Users/u/.mozbuild/vs", "/home/u/.mozbuild/vs"] {
        let parsed = CcArgs::parse(&firefox_winsysroot_argv(root)).unwrap();
        let reasons = parsed.refuse_reasons(&[]);
        assert!(reasons.is_empty(), "{root}: {reasons:?}");
        assert_eq!(parsed.sources, [PathBuf::from("conftest.c")]);
        assert!(cc_flags_need_resolved_invocation(&parsed), "{root}");
        let args = build_preprocess_args(&parsed);
        let at = args.iter().position(|arg| arg == "-winsysroot").unwrap();
        assert_eq!(args[at + 1], root, "the preprocessor needs the root too");
    }
    let reasons = refuse_descriptions(&["clang-cl", "-c", "/winsysroot", "/vs", "/unknown", "a.c"]);
    assert!(reasons.iter().any(|reason| reason.contains("/unknown")));
    assert!(!reasons.iter().any(|reason| reason.contains("/vs")));
}

#[test]
fn a_toolchain_root_is_named_only_by_its_own_flag() {
    let names = |argv: &[&str]| cc_names_toolchain_root(&CcArgs::parse(&s(argv)).unwrap());
    for argv in [
        ["clang-cl", "-c", "/winsysroot", "vs", "a.c"].as_slice(),
        &["clang-cl", "-c", "-winsysroot", "vs", "a.c"],
        &["clang-cl", "-c", "/winsysrootvs", "a.c"],
        &["clang-cl", "-c", "a.c", "-Iinclude", "-winsysroot=vs"],
        &[
            "clang",
            "--driver-mode=cl",
            "-c",
            "a.c",
            "-winsysroot",
            "vs",
        ],
        // The clang driver's spellings, forwarded past clang-cl.
        &[
            "clang-cl",
            "-c",
            "a.c",
            "/clang:-Xmicrosoft-windows-sys-root",
            "/clang:vs",
        ],
        &[
            "clang-cl",
            "-c",
            "-clang:-Xmicrosoft-windows-sdk-root",
            "-clang:kits",
            "a.c",
        ],
    ] {
        assert!(names(argv), "{argv:?}");
    }
    for argv in [
        ["clang-cl", "-c", "a.c"].as_slice(),
        // The value of another flag.
        &["clang-cl", "-c", "/imsvc", "-winsysroot", "a.c"],
        &[
            "clang-cl",
            "-c",
            "-Iinclude",
            "/imsvc",
            "/winsysroot",
            "a.c",
        ],
        // gcc and clang have no such flag.
        &["clang", "-c", "-winsysroot", "vs", "a.c"],
        // Another forwarded flag, and a forwarded value that reads like one.
        &["clang-cl", "-c", "/clang:-fno-finite-math-only", "a.c"],
        &[
            "clang-cl",
            "-c",
            "/clang:Xmicrosoft-windows-sys-root",
            "a.c",
        ],
        &["clang-cl", "-c", "-Xmicrosoft-windows-sys-root", "a.c"],
    ] {
        assert!(!names(argv), "{argv:?}");
    }

    // clang-cl takes arguments from `CL` and `_CL_` as well.
    let names_under = |program: &str, variable: &str, value: &str| {
        let env = InvocationEnv::from_parts([(variable, value)], None, None, PathBuf::from("/"));
        cc_names_toolchain_root(&CcArgs::parse_for(&s(&[program, "-c", "a.c"]), &env).unwrap())
    };
    for (variable, value) in [
        ("CL", "/winsysroot C:\\vs"),
        ("_CL_", "/O2 -winsysroot vs"),
        ("CL", "/clang:-Xmicrosoft-windows-sdk-root /clang:kits"),
    ] {
        assert!(
            names_under("clang-cl", variable, value),
            "{variable}={value}"
        );
        assert!(!names_under("clang", variable, value), "{variable}={value}");
    }
    assert!(!names_under("clang-cl", "CL", "/O2"));
    assert!(!names_under("clang-cl", "CFLAGS", "/winsysroot vs"));
}

/// A clang-cl whose `-###` follows the `selected` file. Any other call is the
/// preprocessor: it prints the expansion and, where asked, the read set.
#[cfg(unix)]
fn toolchain_root_driver(root: &Path) -> PathBuf {
    let program = root.join("clang-cl");
    kache_fs::testutil::write_executable(
        &program,
        r#"#!/bin/sh
case "$1" in
    --version) printf 'clang version 19.0.0\n'; exit 0 ;;
    -###)
        IFS= read -r selected < selected || exit 1
        printf ' "%s" "-cc1" "-internal-isystem" "vs/VC/Tools/MSVC/%s/include" "unit.c"\n' "$0" "$selected" >&2
        exit 0 ;;
esac
depfile=
for arg do
    if [ "$depfile" = next ] && [ "$arg" != -Xclang ]; then depfile=$arg; fi
    if [ "$arg" = -dependency-file ]; then depfile=next; fi
done
if [ -n "$depfile" ]; then printf '__kache_preprocess_memo: unit.c\n' > "$depfile"; fi
printf 'int unit;\n'
"#,
    );
    fs::write(root.join("unit.c"), "int unit;\n").unwrap();
    program
}

/// The compile runs between the key and the store. A root that resolves
/// differently afterwards may have changed under the compile.
#[cfg(unix)]
#[test]
fn a_keyed_toolchain_root_has_moved_once_the_driver_answers_differently() {
    let _lock = crate::test_support::process_state_test_lock();
    let root = tempfile::tempdir().unwrap();
    let root = root.path().canonicalize().unwrap();
    let program = toolchain_root_driver(&root);
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.clone()),
        None,
        root.clone(),
    );
    let hasher = crate::cache_key::FileHasher::new_for(&env);
    let normalizer = crate::path_normalizer::PathNormalizer::empty();
    let cache = tempfile::tempdir().unwrap();
    let select = |version: &str| fs::write(root.join("selected"), format!("{version}\n")).unwrap();
    let parse = |flags: &[&str]| {
        let mut argv = vec![program.to_string_lossy().into_owned(), "/c".into()];
        argv.extend(flags.iter().map(|flag| flag.to_string()));
        argv.extend(["unit.c".into(), "/Founit.obj".into()]);
        CcArgs::parse_for(&argv, &env).unwrap()
    };
    let compiler = CcCompiler::new().with_invocation_env(&env);
    let key = |parsed: &CcArgs, discovery: CcKeyDiscovery| {
        let ctx = KeyCtx {
            invocation_env: &env,
            file_hasher: &hasher,
            path_normalizer: &normalizer,
            cache_dir: cache.path(),
            key_salt: None,
            key_env_vars: &[],
            extra_inputs_digest: None,
            build_script_inputs_digest: None,
        };
        match compiler.cache_key_with(parsed, &ctx, discovery) {
            Ok(CcKeyOutcome::Key(key)) => Ok(key),
            Ok(CcKeyOutcome::Deferred(_)) => panic!("nothing here defers"),
            Err(error) => Err(error.to_string()),
        }
    };
    let rooted = parse(&["-winsysroot", "vs"]);

    select("14.40");
    assert!(!compiler.toolchain_root_moved(), "nothing is keyed");
    let first = key(&rooted, CcKeyDiscovery::Expansion).unwrap();
    assert!(!compiler.toolchain_root_moved());
    // Asked once. What the driver says later belongs to another compile.
    select("14.51");
    assert!(!compiler.toolchain_root_moved());

    // The key follows the driver, not the record of an earlier answer.
    let newer = key(&rooted, CcKeyDiscovery::Expansion).unwrap();
    assert_ne!(newer, first);
    select("14.40");
    assert!(compiler.toolchain_root_moved());
    select("14.51");
    assert!(compiler.toolchain_root_moved(), "asked once");
    select("14.40");
    assert_eq!(key(&rooted, CcKeyDiscovery::Expansion).unwrap(), first);

    // A driver that stops answering has moved, and keys nothing.
    fs::remove_file(root.join("selected")).unwrap();
    assert!(compiler.toolchain_root_moved());
    let refused = key(&rooted, CcKeyDiscovery::Expansion).unwrap_err();
    assert!(
        refused.contains("did not resolve the toolchain root"),
        "{refused}"
    );
    assert!(!compiler.toolchain_root_moved(), "nothing is keyed");

    // A compile that ran before its key has no answer to be compared with.
    select("14.40");
    let captured = || {
        let maps = cc_prefix_maps(&rooted, &[]);
        let source = root.join("unit.c");
        CcKeyDiscovery::Captured(CcCapturedInputs {
            fingerprints: hasher
                .cc_preprocess_fingerprints(
                    &[(cc_mapped_path(&source, &maps), source.clone())],
                    &cc_prefix_maps_key(&maps),
                    &|path| cc_mapped_content_hash(path, &maps),
                )
                .unwrap(),
            path_bound: false,
            inputs_changed: false,
        })
    };
    let refused = key(&rooted, captured()).unwrap_err();
    assert!(
        refused.contains("cannot be keyed after its compile"),
        "{refused}"
    );
    assert!(!compiler.toolchain_root_moved(), "nothing is keyed");

    // Without a root the record answers and nothing is compared.
    let plain = parse(&[]);
    let recorded = key(&plain, CcKeyDiscovery::Expansion).unwrap();
    select("14.51");
    assert!(!compiler.toolchain_root_moved());
    assert_eq!(key(&plain, CcKeyDiscovery::Expansion).unwrap(), recorded);
    key(&plain, captured()).unwrap();
}

/// The preprocessor runs after the driver answered. On a hit nothing compiles,
/// so the read set is the only thing that could be recorded under an answer
/// the tools no longer give.
#[cfg(unix)]
#[test]
fn a_read_set_is_recorded_only_while_the_driver_repeats_its_answer() {
    let _lock = crate::test_support::process_state_test_lock();
    let root = tempfile::tempdir().unwrap();
    let root = root.path().canonicalize().unwrap();
    let program = toolchain_root_driver(&root);
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.clone()),
        None,
        root.clone(),
    );
    use crate::cache_key::FileHashCache;
    let index = tempfile::tempdir().unwrap();
    let cache = FileHashCache::open(&index.path().join("index.db")).unwrap();
    let hasher =
        || crate::cache_key::FileHasher::from_cache_for(FileHashCache::Borrowed(cache.db()), &env);
    let recorded = || {
        cache
            .db()
            .query_row("SELECT COUNT(*) FROM cc_preprocess_memos", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
    };
    let normalizer = crate::path_normalizer::PathNormalizer::empty();
    let select = |version: &str| fs::write(root.join("selected"), format!("{version}\n")).unwrap();
    let argv = s(&[
        &program.to_string_lossy(),
        "/c",
        "-winsysroot",
        "vs",
        "unit.c",
        "/Founit.obj",
    ]);
    let parsed = CcArgs::parse_for(&argv, &env).unwrap();
    let compiler = CcCompiler::new().with_invocation_env(&env);
    let key = || {
        compiler
            .cache_key_with(
                &parsed,
                &KeyCtx {
                    invocation_env: &env,
                    file_hasher: &hasher(),
                    path_normalizer: &normalizer,
                    cache_dir: index.path(),
                    key_salt: None,
                    key_env_vars: &[],
                    extra_inputs_digest: None,
                    build_script_inputs_digest: None,
                },
                CcKeyDiscovery::Expansion,
            )
            .unwrap();
    };
    crate::test_support::settle_writes(&[&root]);

    select("14.40");
    key();
    select("14.51");
    compiler.commit_preprocess_memo(&hasher());
    assert_eq!(recorded(), 0, "the tools changed under the preprocessor");

    key();
    compiler.commit_preprocess_memo(&hasher());
    assert_eq!(recorded(), 1);
}

/// The driver picks tools and SDK from what is installed under the root. The
/// recorded read set says nothing about that choice, so it stands only for
/// the answer the driver gave when it was recorded.
#[test]
fn a_read_set_memo_stands_only_for_the_driver_answer_it_was_recorded_under() {
    let _lock = crate::test_support::process_state_test_lock();
    let parsed = CcArgs::parse(&[
        memo_test_compiler(),
        "--driver-mode=cl".to_string(),
        "-c".to_string(),
        "-winsysroot".to_string(),
        "/vs".to_string(),
        "a.c".to_string(),
    ])
    .unwrap();
    let key = |driver: Option<&crate::probe::DriverAnswer>| {
        cc_preprocess_memo_key(
            &parsed,
            &parsed.probe_args(),
            &[],
            "test compiler version",
            driver,
            &test_driver_content(&parsed),
        )
        .unwrap()
    };
    let answer = |tokens: &[&str], include_dirs: &[&str]| crate::probe::DriverAnswer {
        tools: vec![],
        tokens: s(tokens),
        include_dirs: s(include_dirs),
    };
    let tokens = ["-cc1", "-fms-compatibility-version=19.40"];
    let recorded = answer(
        &tokens,
        &["/vs/VC/Tools/MSVC/14.40/include", "/vs/kit/ucrt"],
    );
    let under = key(Some(&recorded));
    assert_eq!(under, key(Some(&recorded.clone())));
    assert_ne!(under, key(None));
    for other in [
        // A newer version installed beside the old one.
        answer(
            &tokens,
            &["/vs/VC/Tools/MSVC/14.51/include", "/vs/kit/ucrt"],
        ),
        // A directory the driver no longer searches.
        answer(&tokens, &["/vs/VC/Tools/MSVC/14.40/include"]),
        // The same directories in another order.
        answer(
            &tokens,
            &["/vs/kit/ucrt", "/vs/VC/Tools/MSVC/14.40/include"],
        ),
        // Another compatibility version read from the tools.
        answer(
            &["-cc1", "-fms-compatibility-version=19.51"],
            &["/vs/VC/Tools/MSVC/14.40/include", "/vs/kit/ucrt"],
        ),
    ] {
        assert_ne!(under, key(Some(&other)), "{other:?}");
    }
    // A token is not a directory.
    assert_ne!(
        key(Some(&answer(&["/vs/kit/ucrt"], &[]))),
        key(Some(&answer(&[], &["/vs/kit/ucrt"])))
    );
}

/// `__has_include(<optional.h>)` can start to hold when the header appears in
/// a directory only the driver names.
#[test]
fn a_header_probe_looks_in_the_directories_the_driver_chose() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().to_path_buf();
    fs::write(
        cwd.join("unit.c"),
        "#if __has_include(<optional.h>)\n#endif\n",
    )
    .unwrap();
    let env = InvocationEnv::from_parts(
        Vec::<(&str, &str)>::new(),
        Some(cwd.clone()),
        None,
        cwd.clone(),
    );
    let parsed =
        CcArgs::parse_for(&s(&["clang-cl", "-c", "-winsysroot", "vs", "unit.c"]), &env).unwrap();
    let candidates = |driver_dirs: &[PathBuf]| {
        let (names, _) = cc_shadowing_names_reusing(
            &parsed,
            driver_dirs,
            &[PathBuf::from("unit.c")],
            &crate::cache_key::FileHasher::new(),
            None,
        )
        .unwrap();
        names
            .probes
            .into_iter()
            .filter(|probe| probe.name == Path::new("optional.h"))
            .flat_map(|probe| probe.candidates)
            .collect::<Vec<_>>()
    };
    let kit = tempfile::tempdir().unwrap();
    let chosen = [kit.path().join("um"), PathBuf::from("vs/relative")];
    let with = candidates(&chosen);
    assert!(
        with.contains(&kit.path().join("um").join("optional.h")),
        "{with:?}"
    );
    assert!(
        with.contains(&cwd.join("vs/relative/optional.h")),
        "{with:?}"
    );
    let without = candidates(&[]);
    assert_eq!(with.len(), without.len() + 2);
    assert!(!without.iter().any(|path| path.starts_with(kit.path())));
}

#[test]
fn opt_in_links_under_a_toolchain_root_are_refused() {
    let compiler = CcCompiler::new().with_cache_cc_links(true);
    let refused = |argv: &[&str]| {
        let parsed = compiler.parse(&s(argv)).unwrap();
        compiler
            .refuse_reasons(&parsed)
            .iter()
            .any(|reason| matches!(reason, RefuseReason::Unsupported(detail) if detail.contains("/winsysroot")))
    };
    assert!(refused(&[
        "clang-cl",
        "main.obj",
        "-winsysroot",
        "vs",
        "-o",
        "app.exe"
    ]));
    assert!(!refused(&["clang-cl", "main.obj", "-o", "app.exe"]));
}

#[test]
fn clang_cl_double_dash_as_a_flag_value_does_not_end_classification() {
    let reasons = refuse_descriptions(&["clang-cl", "-c", "-I", "--", "/kache-unknown", "foo.c"]);
    assert!(
        reasons
            .iter()
            .any(|reason| reason.contains("/kache-unknown")),
        "a consumed value cannot hide the following unsupported flag: {reasons:?}"
    );
}

#[test]
fn clang_cl_double_dash_does_not_hide_untracked_inputs() {
    for input in ["/abs/extra.ll", "/kache-unknown", "-kache-unknown"] {
        let parsed = CcArgs::parse(&s(&["clang-cl", "-c", "a.c", "--", input])).unwrap();
        assert_eq!(parsed.sources, vec![PathBuf::from("a.c")]);
        assert!(
            classify_and_trace_cc_flags(&parsed, &[]).contains(&input),
            "an untracked input after -- must refuse: {input}"
        );
    }
}

#[test]
fn clang_cl_double_dash_keeps_the_single_source_contract() {
    let reasons = refuse_descriptions(&["clang-cl", "-c", "a.c", "--", "/abs/extra.c"]);
    assert!(
        reasons.iter().any(|reason| reason.contains("multi-source")),
        "tracked sources after -- still count toward the single-source limit: {reasons:?}"
    );
}

#[test]
fn gnu_double_dash_does_not_skip_unsupported_flags() {
    let reasons = refuse_descriptions(&["gcc", "-c", "a.c", "--", "-kache-unknown"]);
    assert!(
        reasons
            .iter()
            .any(|reason| reason.contains("-kache-unknown")),
        "GNU classification must keep its existing refusal after --: {reasons:?}"
    );
}

#[test]
fn linker_selection_is_keyed_with_warning_outcome_gates() {
    for compiler in ["gcc", "clang-cl"] {
        let raw_flags = |linker: Option<&str>| {
            let mut argv = s(&[compiler, "-c", "a.c", "-Werror"]);
            if let Some(flag) = linker {
                argv.push(flag.to_string());
            }
            let parsed = CcArgs::parse(&argv).unwrap();
            assert!(parsed.refuse_reasons(&[]).is_empty());
            cc_raw_flags_for_key(&parsed, &[])
        };
        let without_linker = raw_flags(None);
        let lld_link = raw_flags(Some("-fuse-ld=lld-link"));
        assert_eq!(
            lld_link,
            vec![b"-Werror".to_vec(), b"-fuse-ld=lld-link".to_vec()]
        );
        assert_ne!(without_linker, lld_link);
        assert_ne!(lld_link, raw_flags(Some("-fuse-ld=lld")));
    }
}

#[test]
fn paste_wildcards_agree_with_regex() {
    let words = ["__has_include", "x+y", "a.b", "#", "-", "", "0x1ULL"];
    let mut patterns = vec![
        "^.*$".to_owned(),
        "^$".to_owned(),
        "^.*.*$".to_owned(),
        "^__has_.*$".to_owned(),
        "^.*_include$".to_owned(),
        "^_.*_.*e$".to_owned(),
        "^__has_include.*_next$".to_owned(),
        "^aa.*aa$".to_owned(),
        "^a.*b.*b$".to_owned(),
    ];
    for left in words {
        for right in words {
            patterns.push(format!(
                "^{}.*{}$",
                regex::escape(left),
                regex::escape(right)
            ));
            patterns.push(format!("^{}{}$", regex::escape(left), regex::escape(right)));
        }
    }
    let texts = [
        "ab",
        "abb",
        "__has_include",
        "__has_include_next",
        "aa",
        "aaa",
        "aaaa",
        "x+y",
        "a.b",
        "axb",
        "#-",
        "",
        "0x1ULL",
    ];
    for pattern in &patterns {
        let pieces = cc_paste_wildcards(pattern).expect("scanner-shaped pattern");
        let regex = regex::Regex::new(pattern).unwrap();
        for text in texts {
            assert_eq!(
                cc_paste_wildcards_match(&pieces, text),
                regex.is_match(text),
                "{pattern} against {text:?}"
            );
        }
    }
    for other in [
        "^a+$", "^\\d$", "^\\<a$", "^\\☃$", "^a.b$", "^(a)$", "a.*", "^a|b$",
    ] {
        assert!(cc_paste_wildcards(other).is_none(), "{other}");
    }
}

#[test]
fn parsed_header_scans_are_shared_across_units() {
    let dir = tempfile::tempdir().unwrap();
    let header = dir.path().join("probe.h");
    // The path makes the bytes, and so the shared entry, unique to this test.
    fs::write(
        &header,
        format!(
            "// {}\n#if __has_include(<optional.h>)\n#endif\n",
            dir.path().display()
        ),
    )
    .unwrap();
    let first = cc_parsed_header_scans(
        std::slice::from_ref(&header),
        &[],
        &crate::cache_key::FileHasher::new(),
    )
    .unwrap();
    let probes = |scan: &CcParsedScan| {
        cc_resolve_header_probes(
            scan.as_ref().as_ref().unwrap(),
            &cc_header_probe_aliases(std::iter::empty()),
        )
    };
    assert_eq!(
        probes(&first[0].1),
        Some(vec![CcHeaderProbe {
            name: "optional.h".into(),
            quoted: false
        }])
    );
    let later = cc_parsed_header_scans(
        &[header.clone(), header],
        &[],
        &crate::cache_key::FileHasher::new(),
    )
    .unwrap();
    assert!(std::sync::Arc::ptr_eq(&first[0].1, &later[0].1));
    assert!(std::sync::Arc::ptr_eq(&later[0].1, &later[1].1));
}

#[test]
fn a_stored_shadowing_derivation_is_reused_only_for_its_inputs() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().to_path_buf();
    fs::create_dir_all(cwd.join("include")).unwrap();
    fs::write(
        cwd.join("include/probe.h"),
        "#define HAS(x) __has_include(x)\n#if HAS(<optional.h>)\n#endif\n",
    )
    .unwrap();
    fs::write(cwd.join("include/plain.h"), "int plain;\n").unwrap();
    fs::write(cwd.join("unit.c"), "#include <probe.h>\n").unwrap();
    let env = InvocationEnv::from_parts(
        Vec::<(&str, &str)>::new(),
        Some(cwd.clone()),
        None,
        cwd.clone(),
    );
    let parsed = CcArgs::parse_for(
        &s(&["cc", "-Iinclude", "-c", "unit.c", "-o", "unit.o"]),
        &env,
    )
    .unwrap();
    let hasher = crate::cache_key::FileHasher::new();
    let inputs = [
        PathBuf::from("unit.c"),
        cwd.join("include/probe.h"),
        cwd.join("include/plain.h"),
    ];
    let (fresh, derived) =
        cc_shadowing_names_reusing(&parsed, &[], &inputs, &hasher, None).unwrap();
    let derived = derived.expect("computed without a stored value");
    assert!(
        fresh
            .probes
            .iter()
            .any(|probe| probe.name == Path::new("optional.h"))
    );
    let digest = |names: &CcShadowingNames| digest_cc_shadowing_names(&parsed, names).unwrap();
    // Listed in another order, the same bytes reuse it and agree.
    let reordered = [inputs[2].clone(), inputs[0].clone(), inputs[1].clone()];
    let (reused, again) =
        cc_shadowing_names_reusing(&parsed, &[], &reordered, &hasher, Some(&derived)).unwrap();
    assert!(again.is_none(), "a matching derivation is reused");
    assert_eq!(digest(&reused), digest(&fresh));
    assert_eq!(reused.probes.len(), fresh.probes.len());
    // Different bytes do not.
    fs::write(
        cwd.join("include/plain.h"),
        "#if __has_include(<other.h>)\n#endif\n",
    )
    .unwrap();
    let hasher = crate::cache_key::FileHasher::new();
    let (changed, recomputed) =
        cc_shadowing_names_reusing(&parsed, &[], &inputs, &hasher, Some(&derived)).unwrap();
    assert!(
        recomputed.is_some(),
        "a derivation for other bytes is ignored"
    );
    assert!(
        changed
            .probes
            .iter()
            .any(|probe| probe.name == Path::new("other.h"))
    );
    // Nor do different definitions.
    let defined = CcArgs::parse_for(
        &s(&["cc", "-Iinclude", "-DX=1", "-c", "unit.c", "-o", "unit.o"]),
        &env,
    )
    .unwrap();
    let (_, redone) =
        cc_shadowing_names_reusing(&defined, &[], &inputs, &hasher, recomputed.as_deref()).unwrap();
    assert!(redone.is_some());
}

#[test]
fn parsed_scan_cache_stays_within_its_limit() {
    let scan = || CcParsedScan::new(None);
    let mut cache = CcParsedScans::default();
    assert!(cache.admit("a".into(), scan(), 4, 10).is_none());
    assert!(cache.admit("b".into(), scan(), 6, 10).is_none());
    assert_eq!(cache.weight, 10, "filling exactly to the limit keeps both");
    // Held already: no double count, nothing evicted.
    assert!(cache.admit("a".into(), scan(), 4, 10).is_none());
    assert_eq!(cache.weight, 10);
    // Larger than the whole limit: never held.
    assert!(cache.admit("huge".into(), scan(), 11, 10).is_none());
    assert!(!cache.held.contains_key("huge"));
    // One more byte starts over with only the newcomer.
    let evicted = cache.admit("c".into(), scan(), 1, 10).unwrap();
    assert_eq!(evicted.held.len(), 2);
    assert_eq!(cache.weight, 1);
    assert!(cache.held.contains_key("c") && cache.held.len() == 1);
    // A scan weighing exactly the whole limit still fits.
    let mut whole = CcParsedScans::default();
    assert!(whole.admit("w".into(), scan(), 10, 10).is_none());
    assert!(whole.held.contains_key("w"));
}

#[test]
fn parsed_scan_weight_counts_key_text_and_overhead() {
    assert_eq!(cc_parsed_scan_weight("", "", 0), 128);
    assert_eq!(cc_parsed_scan_weight("ab", "xyz", 0), 2 + 2 * 3 + 128);
    assert_eq!(cc_parsed_scan_weight("ab", "xyz", 5), 2 + 2 * (3 + 5) + 128);
    assert_eq!(
        cc_stored_macros_len(&[("AB".into(), "wxyz".into()), ("C".into(), "[]".into())]),
        2 + 4 + 1 + 2
    );
    assert_eq!(
        CcMacrosMissing(vec!["a".into(), "b".into()]).to_string(),
        "cc: stored macro definitions of 2 header scans are missing"
    );
}

#[test]
fn a_newline_alias_keeps_regex_semantics() {
    let macros = std::collections::HashMap::new();
    let pastes = std::collections::HashMap::new();
    // Verdicts are remembered for one alias set, so each set gets its own.
    let spells = |alias: &str| {
        CcPasteForwarding {
            macros: &macros,
            pastes: &pastes,
            verdicts: Default::default(),
            bare_verdicts: Default::default(),
        }
        .spells_alias("^a.*b$", &HashSet::from([alias.to_owned()]))
        .unwrap()
    };
    // `.` stops at a newline in a regex; a wildcard would not.
    assert!(!spells("a\nb"));
    assert!(spells("axb"));
}

#[test]
fn header_scans_keep_one_bare_use_per_name_and_every_probe() {
    let text = b"#if PREFIX\n#endif\n#if PREFIX\n#endif\n#if PREFIX\n#endif\n\
#if __has_include(<x.h>)\n#endif\n#if defined(Z) && Z\n#endif\n#if defined(Z) && Z\n#endif\n\
#if __has_include(<x.h>)\n#endif\n";
    let scan = cc_header_probe_scan(text).unwrap();
    let bare = |name: &str| {
        scan.uses
            .iter()
            .filter(|(used, probe)| used == name && probe.is_none())
            .count()
    };
    assert_eq!(bare("PREFIX"), 1);
    assert_eq!(bare("if"), 1);
    assert_eq!(
        scan.conditionals.iter().filter(|c| c.name == "Z").count(),
        1
    );
    // Both probes stay, in order: they are what a unit's resolution folds.
    let probes = cc_resolve_header_probes(&scan, &cc_header_probe_aliases(std::iter::empty()));
    let x = CcHeaderProbe {
        name: "x.h".into(),
        quoted: false,
    };
    assert_eq!(probes, Some(vec![x.clone(), x]));
}

/// Stored scans keep macro definitions apart. A unit loads the ones its
/// conditionals reach, across headers, and none of a symbol table nothing
/// tests.
#[test]
fn stored_scans_load_only_the_macros_a_conditional_reaches() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().to_path_buf();
    fs::create_dir_all(cwd.join("include")).unwrap();
    // Unique text: the process-wide cache must not already hold these.
    let tag = format!("{:x}", std::process::id()) + &format!("{:?}", std::time::Instant::now());
    let tag: String = tag.chars().filter(char::is_ascii_alphanumeric).collect();
    let mut table = format!("#define CAT_(a, b) a##b\n#define CAT(a, b) CAT_(a, b)\n// {tag}\n");
    for n in 0..50 {
        table.push_str(&format!("#define SYM_{n} CAT(PREFIX_, SYM_{n})\n"));
    }
    fs::write(cwd.join("include/table.h"), &table).unwrap();
    fs::write(
        cwd.join("include/benign.h"),
        format!("// {tag}\n#if CAT(1, 0)\n#endif\n"),
    )
    .unwrap();
    fs::write(
        cwd.join("include/probe.h"),
        format!("// {tag}\n#if CAT(__has_, include)(<stdint.h>)\n#endif\n"),
    )
    .unwrap();
    fs::write(cwd.join("unit.c"), "int unit;\n").unwrap();
    let env = InvocationEnv::from_parts(
        Vec::<(&str, &str)>::new(),
        Some(cwd.clone()),
        None,
        cwd.clone(),
    );
    let parsed = CcArgs::parse_for(
        &s(&["cc", "-Iinclude", "-c", "unit.c", "-o", "unit.o"]),
        &env,
    )
    .unwrap();
    let db = root.path().join("index.sqlite");
    let inputs = |header: &str| {
        [
            PathBuf::from("unit.c"),
            cwd.join("include/table.h"),
            cwd.join("include").join(header),
        ]
    };
    // Scan once so the store holds them, then forget the parsed scans.
    for header in ["benign.h", "probe.h"] {
        let hasher = crate::cache_key::FileHasher::persistent(&db);
        let _ = cc_shadowing_names_reusing(&parsed, &[], &inputs(header), &hasher, None);
    }
    for path in inputs("benign.h").iter().chain(&inputs("probe.h")[2..]) {
        let content = blake3::hash(&fs::read(cwd.join(path)).unwrap())
            .to_hex()
            .to_string();
        cc_parsed_scans().held.remove(&content);
    }

    // The unit's own source was scanned, never stored.
    let hash_of = |path: &Path| {
        blake3::hash(&fs::read(cwd.join(path)).unwrap())
            .to_hex()
            .to_string()
    };
    let (source, table) = (
        hash_of(Path::new("unit.c")),
        hash_of(Path::new("include/table.h")),
    );
    let stored = kache_store::file_hash::FileHashCache::open(&db)
        .unwrap()
        .get_cc_header_scans(CC_HEADER_SCAN_VERSION, &[&source, &table])
        .unwrap();
    assert!(!stored.contains_key(&source) && stored.contains_key(&table));
    let hasher = crate::cache_key::FileHasher::persistent(&db);
    let absolute = inputs("benign.h").map(|path| cwd.join(path));
    let scans = cc_parsed_header_scans(&absolute, &[], &hasher).unwrap();
    assert!(
        scans[1..]
            .iter()
            .all(|(_, scan)| scan.as_ref().as_ref().is_some_and(|scan| scan.macros_apart)),
        "headers read back from the store"
    );
    let reached = cc_reached_macro_uses(&scans, &CcHeaderProbeScan::default(), &hasher)
        .unwrap()
        .unwrap();
    let mut names: Vec<_> = reached.keys().map(|(_, name)| name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["CAT", "CAT_"], "the symbol table is never loaded");
    cc_shadowing_names_reusing(&parsed, &[], &inputs("benign.h"), &hasher, None).unwrap();

    // The constructor lives in another header than the conditional.
    let refused = |hasher: &crate::cache_key::FileHasher<'_>| {
        let error = cc_shadowing_names_reusing(&parsed, &[], &inputs("probe.h"), hasher, None)
            .err()
            .expect("a pasted probe must be refused from stored scans");
        assert!(
            format!("{error:#}")
                .contains("token pasting may construct a header availability probe"),
            "{error:#}"
        );
    };
    refused(&hasher);

    // Cores this process holds outlive the rows they were read with: once
    // pruned, the proof must not run without the definitions.
    let absolute = inputs("probe.h").map(|path| cwd.join(path));
    let held = cc_parsed_header_scans(&absolute, &[], &hasher).unwrap();
    assert!(
        held[1..]
            .iter()
            .all(|(_, scan)| scan.as_ref().as_ref().is_some_and(|scan| scan.macros_apart))
    );
    kache_store::file_hash::FileHashCache::open(&db)
        .unwrap()
        .prune_cc_preprocess_memos()
        .unwrap();
    let reached = cc_reached_macro_uses(&held, &CcHeaderProbeScan::default(), &hasher);
    assert!(matches!(reached, Ok(Err(CcMacrosMissing(_)))));
    refused(&hasher);
}

/// Nothing a unit records about its own source helps another unit, so a
/// captured read set records its headers only.
#[test]
fn a_captured_read_set_records_its_headers_but_not_its_source() {
    let dir = tempfile::tempdir().unwrap();
    // A canonical Windows path starts with `\\?\`. The depfile parser treats
    // `\\` as one backslash, so that spelling does not name the written file.
    let root = dir.path();
    let source = root.join("unit.c");
    let header = root.join("shared.h");
    // Above the size the file-hash memo keeps rows for.
    std::fs::write(&source, vec![b' '; 70_000]).unwrap();
    std::fs::write(&header, vec![b'\n'; 70_000]).unwrap();
    let depfile = root.join("unit.d");
    let make = |path: &Path| path.to_string_lossy().replace(' ', "\\ ");
    std::fs::write(
        &depfile,
        format!("unit.o: {} {}\n", make(&source), make(&header)),
    )
    .unwrap();
    let map = format!("-ffile-prefix-map={}=.", root.display());
    let source_arg = source.to_string_lossy().into_owned();
    let parsed = CcArgs::parse(&s(&["cc", &map, "-c", &source_arg])).unwrap();
    let db = root.join("index.db");
    let file_hasher = crate::cache_key::FileHasher::persistent(&db);
    let inputs = CcCompiler::new()
        .captured_inputs(&parsed, &depfile, &file_hasher)
        .expect("keyed from its read set");
    file_hasher.flush_memo_as_if_settled();
    let content = |path: &Path| {
        inputs
            .iter()
            .find(|input| Path::new(input.local_path()).file_name() == path.file_name())
            .map(|input| input.content.clone())
            .unwrap()
    };
    let (source_content, header_content) = (content(&source), content(&header));
    let cache = kache_store::file_hash::FileHashCache::open(&db).unwrap();
    let asm = cache
        .get_cc_asm_scans(&[&source_content, &header_content])
        .unwrap();
    assert!(asm.contains_key(&header_content) && !asm.contains_key(&source_content));
    let maps = cc_prefix_maps_key(&cc_prefix_maps(&parsed, &[]));
    let mapped = cache
        .get_cc_mapped_hashes(&maps, &[&source_content, &header_content])
        .unwrap();
    assert!(mapped.contains_key(&header_content) && !mapped.contains_key(&source_content));
    let next = crate::cache_key::FileHasher::persistent(&db);
    // Windows memoises a hash only with a file identity it may not have.
    if cfg!(not(windows)) {
        next.hash(&header).unwrap();
        assert_eq!(next.stats().cache_hits, 1, "the header's hash was memoised");
        next.hash(&source).unwrap();
        assert_eq!(next.stats().cache_hits, 1, "the source's was not");
    }
}

/// Keys `unit.c` under the `-I` operands `dirs` and then `extra` (what
/// precedes a `--` in `extra` goes before the run), from a
/// captured read set, with a fixture compiler whose resolved invocation
/// echoes its argv.
#[cfg(unix)]
fn key_with_include_order(
    root: &Path,
    dirs: &[&str],
    extra: &[&str],
    read: &[&str],
) -> (String, CcCompiler, CcArgs) {
    let (before, extra) = match extra.iter().position(|arg| *arg == "--") {
        Some(split) => (&extra[..split], &extra[split + 1..]),
        None => (&[][..], extra),
    };
    kache_fs::testutil::write_executable(&root.join("cc1"), "#!/bin/sh\n");
    let program = root.join("cc");
    if !program.exists() {
        kache_fs::testutil::write_executable(
            &program,
            r#"#!/bin/sh
case "$1" in
    --version) printf 'fixture gcc 1.0\n'; exit 0 ;;
    -###) shift; printf '"%s/cc1"' "${0%/*}" >&2; for arg do printf ' "%s"' "$arg" >&2; done; printf '\n' >&2; exit 0 ;;
esac
exit 1
"#,
        );
    }
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.to_path_buf()),
        None,
        root.to_path_buf(),
    );
    let mut argv = vec![program.to_string_lossy().into_owned(), "-c".into()];
    argv.extend(before.iter().map(|arg| arg.to_string()));
    argv.extend(dirs.iter().map(|dir| format!("-I{dir}")));
    argv.extend(extra.iter().map(|arg| arg.to_string()));
    argv.extend(["unit.c".into(), "-o".into(), "unit.o".into()]);
    let parsed = CcArgs::parse_for(&argv, &env).unwrap();
    let maps = cc_prefix_maps(&parsed, &[]);
    let hasher = crate::cache_key::FileHasher::new_for(&env);
    let fingerprints = hasher
        .cc_preprocess_fingerprints(
            &read
                .iter()
                .map(|path| {
                    let path = root.join(path);
                    (cc_mapped_path(&path, &maps), path)
                })
                .collect::<Vec<_>>(),
            &cc_prefix_maps_key(&maps),
            &|path| cc_mapped_content_hash(path, &maps),
        )
        .unwrap();
    let compiler = CcCompiler::new().with_invocation_env(&env);
    let normalizer = crate::path_normalizer::PathNormalizer::empty();
    // Outside `root`, so keying leaves its listings settled.
    let cache = tempfile::tempdir().unwrap();
    let outcome = compiler
        .cache_key_with(
            &parsed,
            &KeyCtx {
                invocation_env: &env,
                file_hasher: &hasher,
                path_normalizer: &normalizer,
                cache_dir: cache.path(),
                key_salt: None,
                key_env_vars: &[],
                extra_inputs_digest: None,
                build_script_inputs_digest: None,
            },
            CcKeyDiscovery::Captured(CcCapturedInputs {
                fingerprints,
                path_bound: false,
                inputs_changed: false,
            }),
        )
        .unwrap();
    let key = match outcome {
        CcKeyOutcome::Key(key) => key,
        CcKeyOutcome::Deferred(_) => panic!("a captured read set must produce a key"),
    };
    (key, compiler, parsed)
}

#[cfg(unix)]
#[test]
fn reordered_include_dirs_share_a_key_only_when_order_cannot_matter() {
    let _lock = crate::test_support::process_state_test_lock();
    // (case, files, read set, extra args, order can matter)
    type Case<'a> = (
        &'a str,
        &'a [(&'a str, &'a str)],
        &'a [&'a str],
        &'a [&'a str],
        bool,
    );
    let cases: &[Case] = &[
        (
            "distinct names",
            &[("unit.c", "#include <a.h>\n#include <b.h>\n")],
            &["unit.c", "a/a.h", "b/b.h"],
            &[],
            false,
        ),
        (
            "a looked-up name in two run directories",
            &[("unit.c", "#include <a.h>\n"), ("b/a.h", "int b;\n")],
            &["unit.c", "a/a.h"],
            &[],
            true,
        ),
        (
            "a nested name in two run directories",
            &[
                ("unit.c", "#include <sub/x.h>\n"),
                ("a/sub/x.h", "int a;\n"),
                ("b/sub/x.h", "int b;\n"),
            ],
            &["unit.c", "a/sub/x.h"],
            &[],
            true,
        ),
        (
            "a nested name only one run directory has in full",
            &[
                ("unit.c", "#include <sub/x.h>\n"),
                ("a/sub/x.h", "int a;\n"),
                ("b/sub/y.h", "int b;\n"),
            ],
            &["unit.c", "a/sub/x.h"],
            &[],
            false,
        ),
        (
            "a duplicate only included beside its includer",
            &[
                ("unit.c", "#include <a.h>\n"),
                ("a/a.h", "#include \"p.h\"\n#include \"./q.h\"\n"),
                ("a/p.h", "int a;\n"),
                ("b/p.h", "int b;\n"),
                ("a/q.h", "int a;\n"),
                ("b/q.h", "int b;\n"),
            ],
            &["unit.c", "a/a.h", "a/p.h", "a/q.h"],
            &[],
            false,
        ),
        (
            "a quoted duplicate not found beside its includer",
            &[
                ("unit.c", "#include \"p.h\"\n"),
                ("a/p.h", "int a;\n"),
                ("b/p.h", "int b;\n"),
            ],
            &["unit.c", "a/p.h"],
            &[],
            true,
        ),
        (
            "#include_next in a run directory",
            &[
                ("unit.c", "#include <a.h>\n"),
                ("a/a.h", "#include_next <b.h>\n"),
            ],
            &["unit.c", "a/a.h", "b/b.h"],
            &[],
            true,
        ),
        (
            "#include_next only its own run directory provides",
            &[
                ("unit.c", "#include <m.h>\n"),
                ("a/m.h", "#include_next <m.h>\n"),
            ],
            &["unit.c", "a/m.h"],
            &[],
            false,
        ),
        (
            "#include_next another run directory provides too",
            &[
                ("unit.c", "#include <m.h>\n"),
                ("a/m.h", "#include_next <m.h>\n"),
                ("c/m.h", "int c;\n"),
            ],
            &["unit.c", "a/m.h"],
            &[],
            true,
        ),
        (
            "a nested #include_next only its own run directory provides",
            &[
                ("unit.c", "#include <sys/x.h>\n"),
                ("a/sys/x.h", "#include_next <sys/x.h>\n"),
                ("c/sys/y.h", "int c;\n"),
            ],
            &["unit.c", "a/sys/x.h"],
            &[],
            false,
        ),
        (
            "a nested #include_next another run directory provides too",
            &[
                ("unit.c", "#include <sys/x.h>\n"),
                ("a/sys/x.h", "#include_next <sys/x.h>\n"),
                ("c/sys/x.h", "int c;\n"),
            ],
            &["unit.c", "a/sys/x.h"],
            &[],
            true,
        ),
        (
            "a computed #include_next in a run directory",
            &[
                ("unit.c", "#include <m.h>\n"),
                ("a/m.h", "#define H <m.h>\n#include_next H\n"),
            ],
            &["unit.c", "a/m.h"],
            &[],
            true,
        ),
        (
            "#include_next below two run directories",
            &[
                ("unit.c", "#include <m.h>\n"),
                ("a/sub/m.h", "#include_next <m.h>\n"),
            ],
            &["unit.c", "a/sub/m.h"],
            &["-Ia/sub"],
            true,
        ),
        (
            "__has_include_next beside an #include_next of its own name",
            &[
                ("unit.c", "#include <m.h>\n"),
                (
                    "a/m.h",
                    "#if __has_include_next(<m.h>)\n#include_next <m.h>\n#endif\n",
                ),
            ],
            &["unit.c", "a/m.h"],
            &[],
            true,
        ),
        (
            "__has_include_next in a run directory",
            &[
                ("unit.c", "#include <a.h>\n"),
                ("a/a.h", "#if __has_include_next(<b.h>)\n#endif\n"),
            ],
            &["unit.c", "a/a.h"],
            &[],
            true,
        ),
        (
            "#include_next outside every user directory",
            &[
                ("unit.c", "#include <s.h>\n#include <a.h>\n"),
                ("s/s.h", "#include_next <s.h>\n"),
            ],
            &["unit.c", "s/s.h", "a/a.h"],
            &["-isystem", "s"],
            false,
        ),
        (
            "a plain command-line definition",
            &[("unit.c", "#include <a.h>\n")],
            &["unit.c", "a/a.h"],
            &["-DPLAIN=1"],
            false,
        ),
        (
            "__has_include_next in a command-line definition",
            &[("unit.c", "#include <a.h>\n")],
            &["unit.c", "a/a.h"],
            &["-DNEXT=__has_include_next"],
            true,
        ),
        (
            "a quoted #include_next ahead of the run",
            &[
                ("unit.c", "#include <w.h>\n"),
                ("p/w.h", "#include \"x.h\"\n#include_next \"x.h\"\n"),
                ("p/x.h", "\n"),
                ("a/x.h", "int a;\n"),
                ("b/x.h", "int b;\n"),
            ],
            &["unit.c", "p/w.h", "p/x.h", "a/x.h"],
            &["-Ip", "-DSEP=1", "--"],
            true,
        ),
        (
            "a ./ operand two run directories provide",
            &[("unit.c", "#include <./a.h>\n"), ("b/a.h", "int b;\n")],
            &["unit.c", "a/a.h"],
            &[],
            true,
        ),
        (
            "a computed include",
            &[("unit.c", "#define H <a.h>\n#include H\n")],
            &["unit.c", "a/a.h"],
            &[],
            true,
        ),
        (
            "a parent-directory operand",
            &[
                ("unit.c", "#include <a.h>\n"),
                ("a/a.h", "#include \"../c/c.h\"\n"),
            ],
            &["unit.c", "a/a.h", "c/c.h"],
            &[],
            true,
        ),
        (
            "an absolute operand",
            &[("unit.c", "#include <a.h>\n#include \"/nonexistent/p.h\"\n")],
            &["unit.c", "a/a.h"],
            &[],
            false,
        ),
        (
            "an absent run directory",
            &[("unit.c", "#include <a.h>\n")],
            &["unit.c", "a/a.h"],
            &["-Id"],
            false,
        ),
        (
            "a run directory below a file",
            &[("unit.c", "#include <a.h>\n")],
            &["unit.c", "a/a.h"],
            &["-Ia/a.h/sub"],
            true,
        ),
    ];
    for (case, files, read, extra, order_matters) in cases {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        for (path, content) in [
            ("a/a.h", "int a;\n"),
            ("b/b.h", "int b;\n"),
            ("c/c.h", "int c;\n"),
        ]
        .iter()
        .chain(files.iter())
        {
            let path = root.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        }
        let key = |dirs: &[&str]| key_with_include_order(&root, dirs, extra, read).0;
        let sorted = key(&["a", "b", "c"]);
        assert_eq!(key(&["a", "b", "c"]), sorted, "{case}: unstable key");
        assert_eq!(
            key(&["b", "a", "c"]) != sorted,
            *order_matters,
            "{case}: order_matters={order_matters}"
        );
    }
}

#[cfg(unix)]
#[test]
fn include_order_keys_track_the_search_path_itself() {
    let _lock = crate::test_support::process_state_test_lock();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    for (path, content) in [
        ("unit.c", "#include <a.h>\n"),
        ("a/a.h", "int a;\n"),
        ("b/b.h", "int b;\n"),
    ] {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }
    let read = ["unit.c", "a/a.h"];
    let key = |dirs: &[&str]| key_with_include_order(&root, dirs, &[], &read).0;
    // Two directories are the smallest run; a repeat is searched once.
    assert_eq!(key(&["b", "a"]), key(&["a", "b"]));
    assert_eq!(key(&["a", "b", "a"]), key(&["b", "a", "a"]));
    // A different set of directories is a different search path.
    assert_ne!(key(&["a"]), key(&["a", "b"]));
    // The source's own directory in the run lists every subdirectory.
    assert_eq!(key(&[".", "a"]), key(&["a", "."]));

    // A symlinked run directory can stand for another one.
    std::os::unix::fs::symlink(root.join("a"), root.join("l")).unwrap();
    assert_ne!(key(&["l", "b"]), key(&["b", "l"]));
    // So can a file operand, such as a header map.
    fs::write(root.join("m"), "map").unwrap();
    assert_ne!(key(&["m", "b"]), key(&["b", "m"]));

    // A header appearing during the compile that would now shadow `a/a.h`
    // under the argv order must stop the store.
    let (_, compiler, parsed) = key_with_include_order(&root, &["b", "a"], &[], &read);
    assert!(compiler.include_dir_names_still_match(&parsed));
    fs::write(root.join("b/a.h"), "int shadow;\n").unwrap();
    assert!(!compiler.include_dir_names_still_match(&parsed));
}

/// `c` is searched last in both orders, so only the order check notices that
/// it now provides the name `a/m.h` continues to.
#[cfg(unix)]
#[test]
fn a_run_directory_gaining_an_include_next_target_changes_the_key() {
    let _lock = crate::test_support::process_state_test_lock();
    for name in ["m.h", "sys/m.h"] {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let home = format!("a/{name}");
        for (path, content) in [
            ("unit.c", format!("#include <{name}>\n")),
            (home.as_str(), format!("#include_next <{name}>\n")),
            ("b/b.h", "int b;\n".to_string()),
            ("c/c.h", "int c;\n".to_string()),
        ] {
            let path = root.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        }
        let read = ["unit.c", home.as_str()];
        let key = |dirs: &[&str]| key_with_include_order(&root, dirs, &[], &read).0;
        let before = key(&["a", "b", "c"]);
        assert_eq!(key(&["b", "a", "c"]), before, "{name}");

        let gained = root.join("c").join(name);
        fs::create_dir_all(gained.parent().unwrap()).unwrap();
        fs::write(&gained, "int gained;\n").unwrap();
        let after = key(&["a", "b", "c"]);
        assert_ne!(after, before, "{name}");
        assert_ne!(key(&["b", "a", "c"]), after, "{name}");
    }
}

/// The skipped home directory still takes its slot in the nested listings.
#[test]
fn a_skipped_run_directory_keeps_its_nested_position() {
    let directory = tempfile::tempdir().unwrap();
    let dirs = ["home", "other", "last"].map(|dir| directory.path().join(dir));
    for dir in [&dirs[0], &dirs[2]] {
        fs::create_dir_all(dir.join("sys")).unwrap();
        fs::write(dir.join("sys/x.h"), "").unwrap();
    }
    fs::create_dir_all(&dirs[1]).unwrap();
    let mut listings = CcDirectoryListings::default();
    let mut providers = |except, name: &str| {
        cc_run_providers(&dirs, except, Path::new(name), &mut listings).unwrap()
    };
    assert_eq!(providers(Some(0), "sys/x.h"), 1);
    // The same listings again, now counting every directory.
    assert_eq!(providers(None, "sys/x.h"), 2);
    assert_eq!(providers(Some(1), "sys/x.h"), 2);
    assert_eq!(providers(Some(2), "sys/x.h"), 1);
    assert_eq!(providers(Some(0), "sys/y.h"), 0);
}

#[test]
fn include_order_sorts_only_adjacent_reorderable_operands() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().to_path_buf();
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(cwd.clone()),
        None,
        cwd.clone(),
    );
    let order = |args: &[&str]| {
        let mut argv = vec!["cc", "-c"];
        argv.extend(args);
        argv.extend(["unit.c", "-o", "unit.o"]);
        let parsed = CcArgs::parse_for(&s(&argv), &env).unwrap();
        cc_include_order(&parsed, &cc_prefix_maps(&parsed, &[]))
    };
    let canonical = |args: &[&str]| {
        let order = order(args).expect("reorderable");
        (order.canonical.rest, order.canonical.includes)
    };
    let sorted = canonical(&["-Ia", "-Ib", "-DX", "-Ic"]);
    assert_eq!(
        sorted.0,
        s(&["-c", "-Ia", "-Ib", "-DX", "-Ic", "unit.c", "-o", "unit.o"])
    );
    assert_eq!(sorted.1, ["a", "b", "c"].map(PathBuf::from));
    assert_eq!(canonical(&["-Ib", "-Ia", "-DX", "-Ic"]), sorted);
    let separate = canonical(&["-I", "b", "-I", "a"]);
    assert_eq!(
        separate.0,
        s(&["-c", "-I", "a", "-I", "b", "unit.c", "-o", "unit.o"])
    );
    assert_eq!(separate.1, ["a", "b"].map(PathBuf::from));
    assert_ne!(
        order(&["-Ib", "-Ia"]).unwrap().argv_order,
        order(&["-Ia", "-Ib"]).unwrap().argv_order
    );
    assert_eq!(order(&["-Ib", "-Ia", "-Ib"]).unwrap().run_dirs.len(), 2);
    let spelled_twice = format!("-I{}", cwd.join("a").display());
    for args in [
        &["-Ia"][..],
        &["-Ia", "-DX", "-Ib"],
        &["-Ia", "-I../b"],
        &["-Ia", "-I-"],
        &["-Ia", "-Ib", "-isystem", "b"],
        &["-Xclang", "-Ia", "-Ib"],
        &["-Ia", &spelled_twice],
        &["-Ia", "-I=b"],
        &["-Ia", "-I$SYSROOT/b"],
    ]
    .into_iter()
    // `/usr/include` is a system root only where it exists.
    .chain(cfg!(unix).then_some(&["-Ia", "-I/usr/include"][..]))
    {
        assert!(order(args).is_none(), "{args:?} must keep its order");
    }
}

#[test]
fn include_operands_are_read_from_the_directive() {
    let scan = |text: &str| cc_header_probe_scan(text.as_bytes()).unwrap();
    let plain = scan("#include <a/b.h>\n# import \"c.h\" // note\n%:include \"d.h\"\n");
    assert_eq!(
        plain.includes,
        [("a/b.h", false), ("c.h", true), ("d.h", true)].map(|(n, q)| (n.to_string(), q))
    );
    // `#include_next` never starts beside its includer.
    assert_eq!(
        scan("#include_next \"x.h\"\n").includes,
        [("x.h".to_string(), false)]
    );
    assert!(!plain.searches_next && !plain.unplaced_include);
    // Twice, so a toggled flag would read as unset.
    let next = scan("#include_next <b.h>\n#include_next <a.h>\n#include_next <b.h>\n");
    assert!(next.searches_next && !next.probes_next);
    assert_eq!(next.next_includes, ["a.h", "b.h"]);
    assert!(scan("#if __has_include_next(<a.h>)\n#endif\n").probes_next);
    assert!(
        scan("#define N __has_include_next\n#if __has_include_next(<a.h>)\n#endif\n").searches_next
    );
    assert!(!plain.computed_include && plain.climbing_includes.is_empty());
    let computed = scan("#include H\n#include G\n");
    assert!(computed.unplaced_include && computed.computed_include);
    let climbing = scan(
        "#include \"../b.h\"\n#include <a/../a.h>\n#include \"../b.h\"\n\
         #include_next \"../n.h\"\n#include_next <../m.h>\n#include_next \"../n.h\"\n",
    );
    assert!(climbing.unplaced_include && !climbing.computed_include);
    assert!(climbing.includes.is_empty() && climbing.next_includes.is_empty());
    assert_eq!(
        climbing.climbing_includes,
        [
            ("../b.h", true),
            ("../m.h", false),
            ("../n.h", false),
            ("a/../a.h", false)
        ]
        .map(|(n, q)| (n.to_string(), q))
    );
    assert_eq!(climbing.climbing_next, ["../m.h", "../n.h"]);
    for unplaced in [
        "#include H\n",
        "#include <..\\a.h>\n",
        "#include \"../a.h\"\n",
        "#include <>\n",
        "#include\n",
    ] {
        assert!(scan(unplaced).unplaced_include, "{unplaced:?}");
    }
}

/// A memo recorded under one `-I` order answers the other, and only while
/// the order cannot matter. The fixture compiler cannot preprocess, so a
/// rejected memo fails the key.
#[cfg(unix)]
#[test]
fn a_cc_memo_is_shared_across_include_orders_only_when_order_cannot_matter() {
    use kache_store::file_hash::FileHashCache;

    let _lock = crate::test_support::process_state_test_lock();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    for (path, content) in [
        ("unit.c", "#include <a.h>\n"),
        ("a/a.h", "int a;\n"),
        ("b/b.h", "int b;\n"),
    ] {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }
    kache_fs::testutil::write_executable(&root.join("cc1"), "#!/bin/sh\n");
    let program = root.join("cc");
    kache_fs::testutil::write_executable(
        &program,
        r#"#!/bin/sh
case "$1" in
    --version) printf 'fixture gcc 1.0\n'; exit 0 ;;
    -###) shift; printf '"%s/cc1"' "${0%/*}" >&2; for arg do printf ' "%s"' "$arg" >&2; done; printf '\n' >&2; exit 0 ;;
esac
exit 1
"#,
    );
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.clone()),
        None,
        root.clone(),
    );
    let cache = FileHashCache::open(&root.join("index.db")).unwrap();
    let hasher =
        || crate::cache_key::FileHasher::from_cache_for(FileHashCache::Borrowed(cache.db()), &env);
    let parse = |dirs: &[&str]| {
        let mut argv = vec![program.to_string_lossy().into_owned(), "-c".into()];
        argv.extend(dirs.iter().map(|dir| format!("-I{dir}")));
        argv.extend(["unit.c".into(), "-o".into(), "unit.o".into()]);
        CcArgs::parse_for(&argv, &env).unwrap()
    };
    let normalizer = crate::path_normalizer::PathNormalizer::empty();
    let key = |compiler: &CcCompiler, parsed: &CcArgs, discovery| -> Result<String> {
        match compiler.cache_key_with(
            parsed,
            &KeyCtx {
                invocation_env: &env,
                file_hasher: &hasher(),
                path_normalizer: &normalizer,
                cache_dir: &root.join("cache"),
                key_salt: None,
                key_env_vars: &[],
                extra_inputs_digest: None,
                build_script_inputs_digest: None,
            },
            discovery,
        )? {
            CcKeyOutcome::Key(key) => Ok(key),
            CcKeyOutcome::Deferred(_) => panic!("a recorded memo must produce a key"),
        }
    };
    let recorded = parse(&["a", "b"]);
    let maps = cc_prefix_maps(&recorded, &[]);
    let fingerprints = hasher()
        .cc_preprocess_fingerprints(
            &["unit.c", "a/a.h"].map(|path| {
                let path = root.join(path);
                (cc_mapped_path(&path, &maps), path)
            }),
            &cc_prefix_maps_key(&maps),
            &|path| cc_mapped_content_hash(path, &maps),
        )
        .unwrap();
    let compiler = CcCompiler::new().with_invocation_env(&env);
    let captured = key(
        &compiler,
        &recorded,
        CcKeyDiscovery::Captured(CcCapturedInputs {
            fingerprints,
            path_bound: false,
            inputs_changed: false,
        }),
    )
    .unwrap();
    compiler.commit_preprocess_memo(&hasher());

    let reordered = parse(&["b", "a"]);
    let lookup = CcCompiler::new().with_invocation_env(&env);
    assert_eq!(
        key(&lookup, &reordered, CcKeyDiscovery::Expansion).unwrap(),
        captured
    );
    // `b/a.h` would win for `<a.h>` under `-Ib -Ia`, so the memo recorded
    // under `-Ia -Ib` must not answer it.
    fs::write(root.join("b/a.h"), "int shadow;\n").unwrap();
    assert!(key(&lookup, &reordered, CcKeyDiscovery::Expansion).is_err());
}

#[cfg(unix)]
#[test]
fn include_order_names_carry_what_the_order_check_reads() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    for (path, content) in [
        ("unit.c", "#include <x.h>\n"),
        ("a/sub/x.h", "#include_next <x.h>\n"),
        ("b/y.h", "#include H\n"),
        ("b/z.h", "#include G\n"),
        ("b/w.h", "int w;\n"),
    ] {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.clone()),
        None,
        root.clone(),
    );
    let parsed = |args: &[&str]| {
        let mut argv = vec!["cc", "-c", "-Ia", "-Ia/sub", "-Ib"];
        argv.extend(args);
        argv.extend(["unit.c", "-o", "unit.o"]);
        CcArgs::parse_for(&s(&argv), &env).unwrap()
    };
    let names = |parsed: &CcArgs, read: &[&str]| {
        let read = read.iter().map(|path| root.join(path)).collect::<Vec<_>>();
        cc_shadowing_names(parsed, &read, &crate::cache_key::FileHasher::new_for(&env)).unwrap()
    };
    let plain = parsed(&[]);
    let clean = names(&plain, &["unit.c", "b/w.h"]);
    assert!(!clean.unplaced && clean.searches_next.is_empty());
    assert!(!clean.definitions_search_next);
    let all = names(&plain, &["unit.c", "a/sub/x.h", "b/y.h", "b/z.h"]);
    assert!(all.unplaced);
    assert_eq!(all.searches_next, [root.join("a/sub/x.h")]);
    for reached in ["sub/x.h", "x.h", "y.h", "a/sub/x.h"] {
        assert!(all.reached_as.contains(Path::new(reached)), "{reached}");
    }
    assert_eq!(all.read_inputs.len(), 4);
    let defined = names(&parsed(&["-DN=__has_include_next"]), &["unit.c"]);
    assert!(defined.definitions_search_next);

    // The fast path answers from names alone: with the read inputs gone, the
    // operand check could not run.
    let order = cc_include_order(&plain, &cc_prefix_maps(&plain, &[])).unwrap();
    let mut gone = clean.clone();
    gone.read_inputs = vec![root.join("missing.h")];
    let mut listings = CcDirectoryListings::default();
    assert!(cc_include_order_free(&plain, &order, &gone, &mut listings, None).unwrap());
    gone.unplaced = true;
    assert!(cc_include_order_free(&plain, &order, &gone, &mut listings, None).is_err());
}

/// The store-time recheck trusts stamps only when they cover every directory
/// the order check listed, nested ones included.
#[cfg(unix)]
#[test]
fn include_order_stamps_cover_the_run_directories_it_listed() {
    let _lock = crate::test_support::process_state_test_lock();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    for (path, content) in [
        ("unit.c", "#include <sub/x.h>\n"),
        ("a/sub/x.h", "int a;\n"),
    ] {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }
    fs::create_dir_all(root.join("b/sub")).unwrap();
    let read = ["unit.c", "a/sub/x.h"];
    key_with_include_order(&root, &["b", "a"], &[], &read);
    for dir in ["", "a", "b", "a/sub", "b/sub"] {
        settle(&root.join(dir));
    }
    let (_, compiler, parsed) = key_with_include_order(&root, &["b", "a"], &[], &read);
    let stamped = |dir: &str| {
        let pending = compiler.pending_include_dir_digest.borrow();
        let stamps = pending.as_ref().unwrap().stamps.as_ref().expect("settled");
        stamps.iter().any(|(stamped, _)| stamped == &root.join(dir))
    };
    assert!(stamped("b/sub"), "the order check listed `b/sub`");
    assert!(compiler.include_dir_names_still_match(&parsed));
    fs::write(root.join("b/sub/x.h"), "int b;\n").unwrap();
    assert!(!compiler.include_dir_names_still_match(&parsed));
}

#[test]
fn only_the_nix_store_and_profiles_are_system_paths() {
    for (path, system) in [
        ("/nix/store/abc-clang/include/stddef.h", true),
        ("/nix/var/nix/profiles/default/include/zlib.h", true),
        ("/nix/var/nix/builds/nix-1-2/source/a/a.h", false),
        ("/nix", false),
        ("/usr/include/stdio.h", true),
        ("/Users/me/src/a.h", false),
    ] {
        assert_eq!(cc_system_path(path), system, "{path}");
    }
}

/// #1946: gcc's first cc1 line for `-c t.S` is the `-E -lang-asm`
/// preprocess that `-E t.S` runs, so the resolved tokens match. The mode
/// must still separate the keys: one entry holds an object, the other
/// preprocessor output.
#[cfg(unix)]
#[test]
fn preprocess_and_compile_of_one_source_never_share_a_key() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    fs::write(root.join("t.S"), ".text\n").unwrap();
    kache_fs::testutil::write_executable(&root.join("cc1"), "#!/bin/sh\n");
    let program = root.join("cc");
    kache_fs::testutil::write_executable(
        &program,
        r#"#!/bin/sh
case "$1" in
    --version) printf 'fixture gcc 1.0\n'; exit 0 ;;
    -###) printf '"%s/cc1" "-E" "-lang-asm" "t.S"\n' "${0%/*}" >&2; exit 0 ;;
esac
exit 1
"#,
    );
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.to_path_buf()),
        None,
        root.to_path_buf(),
    );
    let hasher = crate::cache_key::FileHasher::new_for(&env);
    let normalizer = crate::path_normalizer::PathNormalizer::empty();
    let cache = tempfile::tempdir().unwrap();
    let key = |args: &[&str]| {
        let mut argv = vec![program.to_string_lossy().into_owned()];
        argv.extend(args.iter().map(|arg| arg.to_string()));
        let parsed = CcArgs::parse_for(&argv, &env).unwrap();
        let maps = cc_prefix_maps(&parsed, &[]);
        let source = root.join("t.S");
        let fingerprints = hasher
            .cc_preprocess_fingerprints(
                &[(cc_mapped_path(&source, &maps), source.clone())],
                &cc_prefix_maps_key(&maps),
                &|path| cc_mapped_content_hash(path, &maps),
            )
            .unwrap();
        let outcome = CcCompiler::new()
            .with_invocation_env(&env)
            .cache_key_with(
                &parsed,
                &KeyCtx {
                    invocation_env: &env,
                    file_hasher: &hasher,
                    path_normalizer: &normalizer,
                    cache_dir: cache.path(),
                    key_salt: None,
                    key_env_vars: &[],
                    extra_inputs_digest: None,
                    build_script_inputs_digest: None,
                },
                CcKeyDiscovery::Captured(CcCapturedInputs {
                    fingerprints,
                    path_bound: false,
                    inputs_changed: false,
                }),
            )
            .unwrap();
        match outcome {
            CcKeyOutcome::Key(key) => key,
            CcKeyOutcome::Deferred(_) => panic!("a captured read set must produce a key"),
        }
    };
    let compile = key(&["-c", "t.S", "-o", "t.o"]);
    assert_eq!(compile, key(&["-c", "t.S", "-o", "t.o"]));
    assert_ne!(key(&["-E", "t.S"]), compile);
}

/// #1981: the `cc -###` record used to be keyed without the source, so a
/// store that had resolved `t.S` first served its `-lang-asm` line to a later
/// `t.c` with the same flags. `t.c`'s key then depended on what the store had
/// seen before. Each suffix now resolves its own record.
#[cfg(unix)]
#[test]
fn a_c_compile_keys_alike_whatever_language_the_store_probed_first() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    fs::write(root.join("t.S"), ".text\n").unwrap();
    fs::write(root.join("t.c"), "int t;\n").unwrap();
    let program = root.join("cc");
    kache_fs::testutil::write_executable(&root.join("cc1"), "#!/bin/sh\n");
    // The loop visits each argument once and every branch exits.
    kache_fs::testutil::write_executable(
        &program,
        r#"#!/bin/sh
case "$1" in
    --version) printf 'fixture gcc 1.0\n'; exit 0 ;;
    -###)
        for arg in "$@"; do
            case "$arg" in
                *.S) printf '"%s/cc1" "-E" "-lang-asm" "%s"\n' "${0%/*}" "$arg" >&2; exit 0 ;;
                *.c) printf '"%s/cc1" "-quiet" "%s"\n' "${0%/*}" "$arg" >&2; exit 0 ;;
            esac
        done
        exit 1 ;;
esac
exit 1
"#,
    );
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.to_path_buf()),
        None,
        root.to_path_buf(),
    );
    let hasher = crate::cache_key::FileHasher::new_for(&env);
    let normalizer = crate::path_normalizer::PathNormalizer::empty();
    let key = |cache: &Path, source: &str| {
        let argv = s(&[&program.to_string_lossy(), "-c", source, "-o", "t.o"]);
        let parsed = CcArgs::parse_for(&argv, &env).unwrap();
        let maps = cc_prefix_maps(&parsed, &[]);
        let source = root.join(source);
        let fingerprints = hasher
            .cc_preprocess_fingerprints(
                &[(cc_mapped_path(&source, &maps), source.clone())],
                &cc_prefix_maps_key(&maps),
                &|path| cc_mapped_content_hash(path, &maps),
            )
            .unwrap();
        let outcome = CcCompiler::new()
            .with_invocation_env(&env)
            .cache_key_with(
                &parsed,
                &KeyCtx {
                    invocation_env: &env,
                    file_hasher: &hasher,
                    path_normalizer: &normalizer,
                    cache_dir: cache,
                    key_salt: None,
                    key_env_vars: &[],
                    extra_inputs_digest: None,
                    build_script_inputs_digest: None,
                },
                CcKeyDiscovery::Captured(CcCapturedInputs {
                    fingerprints,
                    path_bound: false,
                    inputs_changed: false,
                }),
            )
            .unwrap();
        match outcome {
            CcKeyOutcome::Key(key) => key,
            CcKeyOutcome::Deferred(_) => panic!("a captured read set must produce a key"),
        }
    };
    let c_only = tempfile::tempdir().unwrap();
    let assembly_first = tempfile::tempdir().unwrap();
    let fresh = key(c_only.path(), "t.c");
    key(assembly_first.path(), "t.S");
    assert_eq!(
        key(assembly_first.path(), "t.c"),
        fresh,
        "t.c must not be keyed from the record t.S filled"
    );

    // If the fixture's `-###` lines stopped resolving, both records would
    // hold no tokens and the keys above would agree on any code. Load each
    // stored record with the request the cc key builds. A fresh accounting
    // scope counts a probe that runs instead of loading.
    let stored_tokens = |source: &str| {
        let argv = s(&[&program.to_string_lossy(), "-c", source, "-o", "t.o"]);
        let parsed = CcArgs::parse_for(&argv, &env).unwrap();
        let _scope = crate::opcounts::InvocationScope::enter(std::time::Instant::now());
        let record = crate::probe::probe_for(
            assembly_first.path(),
            &crate::probe::CcProber,
            &crate::probe::ProbeRequest {
                compiler: &parsed.program,
                args: &parsed.probe_args(),
                key_args: &parsed.config_args(),
                per_tu_paths: &cc_resolved_per_tu_paths(&parsed),
                windows_aware: true,
            },
            &env,
        )
        .unwrap();
        assert_eq!(
            crate::opcounts::probe_runs(),
            0,
            "the {source} request must load the stored record"
        );
        record.resolved_tokens
    };
    let assembly = stored_tokens("t.S").expect("the t.S record holds resolved tokens");
    assert!(
        assembly.iter().any(|token| token == "-lang-asm"),
        "the t.S record holds the assembler line: {assembly:?}"
    );
    let c = stored_tokens("t.c").expect("the t.c record holds resolved tokens");
    assert!(
        !c.iter().any(|token| token == "-lang-asm"),
        "the t.c record holds its own line: {c:?}"
    );
    // `-quiet` is dropped from gnu cc1 lines, so only the blanked source
    // survives.
    assert_eq!(c, s(&["<path>"]));
}

/// A stand-in driver whose `-###` prints what gcc prints for each source:
/// the `cc1` line, which never carries assembler (`-Wa,`) options. With
/// `resolves = false` its `-###` fails, like a driver kache cannot resolve.
#[cfg(unix)]
fn gcc_like_driver(root: &Path, resolves: bool) -> PathBuf {
    let program = root.join("cc");
    kache_fs::testutil::write_executable(&root.join("cc1"), "#!/bin/sh\n");
    let dry_run = if resolves {
        r#"-###)
        for arg in "$@"; do
            case "$arg" in
                *.S) printf '"%s/cc1" "-E" "-lang-asm" "%s"\n' "${0%/*}" "$arg" >&2; exit 0 ;;
                *.c) printf '"%s/cc1" "-quiet" "%s"\n' "${0%/*}" "$arg" >&2; exit 0 ;;
            esac
        done
        exit 1 ;;"#
    } else {
        "-###) exit 1 ;;"
    };
    kache_fs::testutil::write_executable(
        &program,
        format!(
            "#!/bin/sh\ncase \"$1\" in\n    --version) printf 'fixture gcc 1.0\\n'; exit 0 ;;\n    {dry_run}\nesac\nexit 1\n"
        ),
    );
    program
}

#[test]
fn tool_roles_ignore_case_and_exe_only_on_windows() {
    for (name, windows, role) in [
        ("AS.EXE", true, "as"),
        ("as", true, "as"),
        ("as.exe.old", true, "as.exe.old"),
        ("AS.EXE", false, "AS.EXE"),
        ("as.exe", false, "as.exe"),
    ] {
        assert_eq!(cc_tool_role(name, windows), role);
    }
}

#[test]
fn only_stable_nonzero_tool_ids_can_share_a_digest() {
    let id = kache_fs::InodeId { dev: 1, ino: 1 };
    let zero = kache_fs::InodeId { ino: 0, ..id };
    let other = kache_fs::InodeId { ino: 2, ..id };
    assert_eq!(stable_tool_id(Some(id), Some(id)), Some(id));
    assert_eq!(stable_tool_id(Some(zero), Some(zero)), None);
    assert_eq!(stable_tool_id(Some(id), Some(other)), None);
    assert_eq!(stable_tool_id(Some(id), None), None);
}

#[cfg(unix)]
#[test]
fn captured_key_refuses_a_new_path_winner() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let cache = dir.join("cache");
    fs::create_dir(dir.join("first")).unwrap();
    fs::write(dir.join("t.c"), "int x;\n").unwrap();
    kache_fs::testutil::write_executable(&dir.join("as"), "#!/bin/sh\n");
    kache_fs::testutil::write_executable(
        &dir.join("gcc"),
        r#"#!/bin/sh
case "$1" in
  --version) echo 'gcc 13' ;;
  -###) echo ' as -o t.o t.s' >&2 ;;
  -c) : > probe.o; echo 'probe.o: probe.c' > probe.d ;;
  *) exit 1 ;;
esac
"#,
    );
    let env = InvocationEnv::from_parts([("PATH", "first:.")], Some(dir.into()), None, dir.into())
        .with_cache_dir(Some(cache.clone()));
    let parsed = CcArgs::parse_for(&s(&["gcc", "-c", "t.c", "-o", "t.o"]), &env).unwrap();
    let compiler = CcCompiler::for_invocation(Vec::new(), &env);
    let index = kache_store::file_hash::FileHashCache::open(&dir.join("index.db")).unwrap();
    let ctx = KeyCtx {
        invocation_env: &env,
        file_hasher: &crate::cache_key::FileHasher::from_cache_for(index, &env),
        path_normalizer: &crate::path_normalizer::PathNormalizer::empty(),
        cache_dir: &cache,
        key_salt: None,
        key_env_vars: &[],
        extra_inputs_digest: None,
        build_script_inputs_digest: None,
    };
    assert!(matches!(
        compiler
            .cache_key_with(&parsed, &ctx, CcKeyDiscovery::Deferrable)
            .unwrap(),
        CcKeyOutcome::Deferred(_)
    ));
    kache_fs::testutil::write_executable(&dir.join("first/as"), "#!/bin/sh\nexit 0\n");
    let captured = CcKeyDiscovery::Captured(CcCapturedInputs {
        fingerprints: vec![],
        path_bound: false,
        inputs_changed: false,
    });
    let result = compiler.cache_key_with(&parsed, &ctx, captured);
    assert_eq!(
        result.err().unwrap().to_string(),
        "cc: toolchain changed during compilation"
    );
}

/// The key of a compile-first run of `args` whose read set is `source`.
#[cfg(unix)]
fn captured_key(
    program: &Path,
    env: &InvocationEnv,
    cache: &Path,
    args: &[&str],
    source: &str,
) -> String {
    let hasher = crate::cache_key::FileHasher::new_for(env);
    let normalizer = crate::path_normalizer::PathNormalizer::empty();
    let mut argv = vec![program.to_string_lossy().into_owned()];
    argv.extend(args.iter().map(|arg| arg.to_string()));
    let parsed = CcArgs::parse_for(&argv, env).unwrap();
    let maps = cc_prefix_maps(&parsed, &[]);
    let source = env.cwd().unwrap().join(source);
    let fingerprints = hasher
        .cc_preprocess_fingerprints(
            &[(cc_mapped_path(&source, &maps), source.clone())],
            &cc_prefix_maps_key(&maps),
            &|path| cc_mapped_content_hash(path, &maps),
        )
        .unwrap();
    let outcome = CcCompiler::new()
        .with_invocation_env(env)
        .cache_key_with(
            &parsed,
            &KeyCtx {
                invocation_env: env,
                file_hasher: &hasher,
                path_normalizer: &normalizer,
                cache_dir: cache,
                key_salt: None,
                key_env_vars: &[],
                extra_inputs_digest: None,
                build_script_inputs_digest: None,
            },
            CcKeyDiscovery::Captured(CcCapturedInputs {
                fingerprints,
                path_bound: false,
                inputs_changed: false,
            }),
        )
        .unwrap();
    match outcome {
        CcKeyOutcome::Key(key) => key,
        CcKeyOutcome::Deferred(_) => panic!("a captured read set must produce a key"),
    }
}

/// gcc hands `-Wa,` options to the separate `as` subprocess only, so its
/// `cc1` line for `-c t.S` is the same with and without
/// `-Wa,--noexecstack`. The objects still differ: one has a
/// `.note.GNU-stack` section, the other asks the linker for an executable
/// stack. The key must not depend on the probe to tell them apart.
#[cfg(unix)]
#[test]
fn assembler_noexecstack_keys_an_assembler_source_under_gcc() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    fs::write(root.join("t.S"), ".text\nf:\n ret\n").unwrap();
    let program = gcc_like_driver(root, true);
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.to_path_buf()),
        None,
        root.to_path_buf(),
    );
    let cache = tempfile::tempdir().unwrap();
    let plain = captured_key(
        &program,
        &env,
        cache.path(),
        &["-c", "t.S", "-o", "t.o"],
        "t.S",
    );
    let hardened = captured_key(
        &program,
        &env,
        cache.path(),
        &["-Wa,--noexecstack", "-c", "t.S", "-o", "t.o"],
        "t.S",
    );
    assert_ne!(plain, hardened);
}

/// A compile-first key is the digest of what the compile read, so the
/// date the build pins for `__DATE__` / `__TIME__` reaches it only if the
/// key folds it. Two builds exporting different dates must not share an
/// object that bakes one of them.
#[cfg(unix)]
#[test]
fn exported_source_date_epoch_keys_a_compile_first_object() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    fs::write(
        root.join("t.c"),
        "const char *built = __DATE__ \" \" __TIME__;\n",
    )
    .unwrap();
    let program = gcc_like_driver(root, true);
    let env_with = |epoch: &str| {
        InvocationEnv::from_parts(
            [("SOURCE_DATE_EPOCH", epoch)],
            Some(root.to_path_buf()),
            None,
            root.to_path_buf(),
        )
    };
    let cache = tempfile::tempdir().unwrap();
    let args = ["-c", "t.c", "-o", "t.o"];
    let first = captured_key(
        &program,
        &env_with("1700000000"),
        cache.path(),
        &args,
        "t.c",
    );
    let second = captured_key(
        &program,
        &env_with("1800000000"),
        cache.path(),
        &args,
        "t.c",
    );
    assert_ne!(first, second);
    let mut passthrough = env_with("1700000000");
    passthrough.set("KACHE_CC_SOURCE_DATE_EPOCH", "passthrough");
    assert_eq!(
        first,
        captured_key(&program, &passthrough, cache.path(), &args, "t.c")
    );
}

/// The wrapper sends a hidden-input refusal directly to the compiler, even
/// when a fallback cache is configured. No time-dependent entry is created.
#[test]
fn an_unpinned_wall_clock_compile_has_no_cache_key() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let env = InvocationEnv::from_parts(
        [("KACHE_CC_SOURCE_DATE_EPOCH", "passthrough")],
        Some(dir.to_owned()),
        None,
        dir.to_owned(),
    );
    let compiler = CcCompiler::for_invocation(Vec::new(), &env);
    let parsed = compiler
        .parse(&s(&["cc", "-c", "t.c", "-o", "t.o"]))
        .unwrap();
    let file_hasher = crate::cache_key::FileHasher::new_for(&env);
    let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
    let ctx = KeyCtx {
        invocation_env: &env,
        file_hasher: &file_hasher,
        path_normalizer: &path_normalizer,
        cache_dir: dir,
        key_salt: None,
        key_env_vars: &[],
        extra_inputs_digest: None,
        build_script_inputs_digest: None,
    };
    let error = compiler.cache_key(&parsed, &ctx).unwrap_err();
    assert!(matches!(
        error.downcast_ref::<CcHiddenInput>(),
        Some(CcHiddenInput::WallClock)
    ));
    assert!(error.to_string().contains("SOURCE_DATE_EPOCH"));
}

/// Without a resolved `cc1` line the read-set digest is all that stands
/// for the preprocessor, and it cannot see a `-D` value. Two compiles of
/// one source that differ only in a define must not share a key.
#[cfg(unix)]
#[test]
fn defines_key_a_compile_first_object_when_the_probe_does_not_resolve() {
    let temp = tempfile::tempdir().unwrap();
    let checkout = temp.path().join("work/checkout");
    fs::create_dir_all(&checkout).unwrap();
    let root = checkout.as_path();
    fs::write(root.join("t.c"), "int value = VALUE;\n").unwrap();
    let program = gcc_like_driver(root, false);
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.to_path_buf()),
        None,
        root.to_path_buf(),
    );
    let cache = tempfile::tempdir().unwrap();
    let one = captured_key(
        &program,
        &env,
        cache.path(),
        &["-DVALUE=1", "-c", "t.c", "-o", "t.o"],
        "t.c",
    );
    let two = captured_key(
        &program,
        &env,
        cache.path(),
        &["-DVALUE=2", "-c", "t.c", "-o", "t.o"],
        "t.c",
    );
    assert_ne!(one, two);

    // Prefix maps rewrite paths in compiler metadata, but a macro can embed
    // either spelling as literal data in the object.
    let parsed = CcArgs::parse_for(&s(&["gcc", "-c", "t.c", "-o", "t.o"]), &env).unwrap();
    let maps = cc_prefix_maps(&parsed, &[]);
    let map = maps
        .iter()
        .find(|map| map.from == root.to_string_lossy())
        .unwrap();
    let literal_key = |value: &str| {
        let define = format!("-DVALUE=\"{value}/lib\"");
        captured_key(
            &program,
            &env,
            cache.path(),
            &[&define, "-c", "t.c", "-o", "t.o"],
            "t.c",
        )
    };
    assert_ne!(literal_key(&map.from), literal_key(&map.to));
}

/// clang's `-Qunused-arguments` never reaches `cc1`, but it decides whether
/// `-Werror` fails a compile on an unused driver argument. Like
/// `-fuse-ld=`, it is cacheable once keyed by its spelling.
#[test]
fn unused_arguments_switch_is_raw_keyed_and_cacheable() {
    let args = [
        "clang",
        "-Werror",
        "-Qunused-arguments",
        "-c",
        "foo.c",
        "-o",
        "foo.o",
    ];
    let descs = refuse_descriptions(&args);
    assert!(
        descs.is_empty(),
        "-Qunused-arguments should cache: {descs:?}"
    );
    let raw = |args: &[&str]| cc_raw_flags_for_key(&CcArgs::parse(&s(args)).unwrap(), &[]);
    let without: Vec<&str> = args
        .iter()
        .copied()
        .filter(|arg| *arg != "-Qunused-arguments")
        .collect();
    assert_ne!(raw(&args), raw(&without));
}

#[test]
fn directive_search_checks_each_dot_and_preserves_word_boundaries() {
    let text = b".include2 .include_more ..InClUdE \"x\"\n.include";
    assert_eq!(
        cc_directive_operands(text, b".include").collect::<Vec<_>>(),
        [b" \"x\"\n.include".as_slice(), b"".as_slice()]
    );
}

#[test]
fn shadow_names_match_a_full_search_of_include_roots() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.clone()),
        None,
        root.clone(),
    );
    let parsed = CcArgs::parse_for(
        &s(&[
            "clang",
            "-Isrc",
            "-Isrc/lib",
            "-Iother/map.h",
            "-c",
            "src/unit.c",
        ]),
        &env,
    )
    .unwrap();
    let inputs = [
        "src/unit.c",
        "src/lib/sub/a.h",
        "src/lib/sub/b.h",
        "other/map.h",
        "other/x.h",
    ]
    .map(|name| root.join(name));
    for input in &inputs {
        fs::create_dir_all(input.parent().unwrap()).unwrap();
        fs::write(input, "/* header */\n").unwrap();
    }
    let names = cc_shadowing_names(
        &parsed,
        &inputs,
        &crate::cache_key::FileHasher::new_for(&env),
    )
    .unwrap();
    let dirs = cc_user_include_dirs(&parsed, &root);
    let mut expected = std::collections::BTreeSet::new();
    let mut reached = std::collections::BTreeSet::new();
    for input in &inputs {
        expected.insert(PathBuf::from(input.file_name().unwrap()));
        let matches = dirs.iter().filter_map(|dir| input.strip_prefix(dir).ok());
        reached.extend(matches.clone().map(Path::to_path_buf));
        if let Some(shortest) = matches.min_by_key(|path| path.components().count()) {
            expected.insert(shortest.to_path_buf());
        }
    }
    assert_eq!(names.names, expected);
    assert_eq!(names.reached_as, reached);
}

#[test]
fn expansion_with_a_configured_root_inside_another_path_stays_portable() {
    let maps = [CcPrefixMap {
        from: "/opt/shared".to_string(),
        to: "/kache/base-dir-0".to_string(),
    }];
    let bytes = br#"const char *s = "/other/opt/shared/data";"#;
    let expansion = hash_cc_expansion(bytes.to_vec(), &maps);
    assert!(!expansion.path_bound);
    assert_eq!(expansion.hash, blake3::hash(bytes).to_hex().to_string());
}

#[test]
fn nested_search_extends_only_until_the_first_provider_and_keeps_absences() {
    let temp = tempfile::tempdir().unwrap();
    let dirs = ["first", "second", "last"].map(|d| temp.path().join(d));
    for dir in &dirs {
        fs::create_dir(dir).unwrap();
    }
    fs::create_dir_all(dirs[1].join("sub")).unwrap();
    fs::create_dir_all(dirs[2].join("sub")).unwrap();
    fs::write(dirs[1].join("sub/a.h"), "").unwrap();
    fs::write(dirs[2].join("sub/b.h"), "").unwrap();
    fs::create_dir_all(dirs[0].join("other")).unwrap();
    fs::write(dirs[0].join("other/a.h"), "").unwrap();

    let mut listings = CcDirectoryListings::default();
    let find = |listings: &mut CcDirectoryListings, name: &str| {
        cc_first_include_dir_providing_cached(&dirs, Path::new(name), listings).unwrap()
    };
    assert_eq!(find(&mut listings, "sub/a.h"), Some(1));
    assert!(!listings.listings.contains_key(&dirs[2].join("sub")));
    assert_eq!(find(&mut listings, "sub/b.h"), Some(2));
    assert_eq!(find(&mut listings, "sub/no.h"), None);
    assert_eq!(find(&mut listings, "other/a.h"), Some(0));
    assert_eq!(find(&mut listings, "sub/a.h"), Some(1));
    let missing = dirs[0].join("sub");
    let stamp = listings.listings[&missing].stamp.as_ref().unwrap();
    assert!(stamp.holds(&missing));
    fs::create_dir(&missing).unwrap();
    fs::write(missing.join("a.h"), "").unwrap();
    assert!(!stamp.holds(&missing));
    assert_eq!(
        find(&mut CcDirectoryListings::default(), "sub/a.h"),
        Some(0)
    );
}

#[test]
fn nested_search_drops_positions_when_switching_from_run_to_digest_order() {
    let temp = tempfile::tempdir().unwrap();
    let mut dirs = ["first", "second"].map(|d| temp.path().join(d));
    for dir in &dirs {
        fs::create_dir_all(dir.join("sub")).unwrap();
        fs::write(dir.join("sub/common.h"), "").unwrap();
    }
    fs::write(dirs[0].join("sub/unique.h"), "").unwrap();
    let mut listings = CcDirectoryListings::default();
    assert_eq!(
        cc_run_providers(&dirs, None, Path::new("sub/common.h"), &mut listings).unwrap(),
        2
    );
    assert_eq!(
        cc_run_providers(&dirs, None, Path::new("sub/unique.h"), &mut listings).unwrap(),
        1
    );
    let mut listings = listings.by_path(&dirs);
    dirs.reverse();
    assert_eq!(
        cc_first_include_dir_providing_cached(&dirs, Path::new("sub/unique.h"), &mut listings)
            .unwrap(),
        Some(1)
    );
}

#[test]
fn capture_reuses_the_assembler_verdict_from_the_unmapped_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unit.h");
    let maps = [CcPrefixMap {
        from: "/src".to_owned(),
        to: "/mapped".to_owned(),
    }];
    let mut scans = CcCaptureScans::default();
    assert!(scans.mapped(&path, &maps).is_none());
    assert!(scans.scan(&path).is_none());

    let original = b"#define ROOT \"/src/path\"\n.incbin \"payload\"\n";
    fs::write(&path, original).unwrap();
    let hashes = scans.mapped(&path, &maps).unwrap();
    assert_eq!(hashes.raw, blake3::hash(original).to_hex().to_string());
    assert_ne!(hashes.raw, hashes.mapped);

    // A later read would see clean text. The verdict must travel with
    // the exact hash the fingerprint pass checked.
    let clean = b"int x;\n";
    fs::write(&path, clean).unwrap();
    assert_eq!(scans.scan(&path), Some((hashes.raw, Some(".incbin"))));
    let fresh = CcCaptureScans::default();
    assert_eq!(
        fresh.scan(&path),
        Some((blake3::hash(clean).to_hex().to_string(), None))
    );
}

/// The deterministic maps with `probed` added, as a key computes them.
fn cc_prefix_maps_cfg_with_probed(
    parsed: &CcArgs,
    cwd: &Path,
    base_dir: Option<&Path>,
    sdk_root: Option<&Path>,
    configured_base_dirs: &[String],
    probed: &CcProbedPaths,
) -> Vec<CcPrefixMap> {
    let mut maps = cc_prefix_maps_cfg(parsed, cwd, base_dir, sdk_root, configured_base_dirs);
    push_probed_path_maps(&mut maps, parsed, cwd, probed);
    maps
}

#[test]
fn cc_prefix_maps_probed_isysroot_fallback_normalizes_identically_across_sdks() {
    let cwd = Path::new("/work/checkout");
    let parsed =
        CcArgs::parse(&s(&["cc", "-c", "/work/checkout/src/foo.c", "-o", "foo.o"])).unwrap();
    let sdk_a = "/Applications/Xcode.app/Contents/Developer/Platforms/MacOSX.platform/Developer/SDKs/MacOSX26.4.sdk";
    let sdk_b = "/Library/Developer/CommandLineTools/SDKs/MacOSX26.4.sdk";

    let maps_a = cc_prefix_maps_cfg_with_probed(
        &parsed,
        cwd,
        None,
        None,
        &[],
        &CcProbedPaths {
            isysroot: Some(PathBuf::from(sdk_a)),
            resource_dir: None,
        },
    );
    let maps_b = cc_prefix_maps_cfg_with_probed(
        &parsed,
        cwd,
        None,
        None,
        &[],
        &CcProbedPaths {
            isysroot: Some(PathBuf::from(sdk_b)),
            resource_dir: None,
        },
    );

    let tok_a = apply_cc_prefix_maps_to_bytes(
        format!("-internal-isystem{sdk_a}/usr/include").into_bytes(),
        &maps_a,
    );
    let tok_b = apply_cc_prefix_maps_to_bytes(
        format!("-internal-isystem{sdk_b}/usr/include").into_bytes(),
        &maps_b,
    );
    assert_eq!(tok_a, tok_b);
    assert_eq!(
        String::from_utf8_lossy(&tok_a),
        format!("-internal-isystem{CC_SDKROOT_SENTINEL}/usr/include")
    );
    assert_eq!(
        cc_mapped_path(
            &PathBuf::from(format!("{sdk_a}/usr/include/stdint.h")),
            &maps_a
        ),
        cc_mapped_path(
            &PathBuf::from(format!("{sdk_b}/usr/include/stdint.h")),
            &maps_b
        ),
    );
    assert!(
        file_prefix_map_args(&maps_a)
            .iter()
            .any(|arg| arg == &format!("-ffile-prefix-map={sdk_a}={CC_SDKROOT_SENTINEL}"))
    );
}

#[test]
fn cc_prefix_maps_probed_resource_dir_normalizes_identically_across_installs() {
    let cwd = Path::new("/work/checkout");
    let parsed =
        CcArgs::parse(&s(&["cc", "-c", "/work/checkout/src/foo.c", "-o", "foo.o"])).unwrap();
    let res_a = "/Library/Developer/CommandLineTools/usr/lib/clang/21";
    let res_b = "/Applications/Xcode.app/Contents/Developer/Toolchains/XcodeDefault.xctoolchain/usr/lib/clang/21";

    let maps_a = cc_prefix_maps_cfg_with_probed(
        &parsed,
        cwd,
        None,
        None,
        &[],
        &CcProbedPaths {
            isysroot: None,
            resource_dir: Some(PathBuf::from(res_a)),
        },
    );
    let maps_b = cc_prefix_maps_cfg_with_probed(
        &parsed,
        cwd,
        None,
        None,
        &[],
        &CcProbedPaths {
            isysroot: None,
            resource_dir: Some(PathBuf::from(res_b)),
        },
    );

    let tok_a = apply_cc_prefix_maps_to_bytes(
        format!("-internal-isystem{res_a}/include").into_bytes(),
        &maps_a,
    );
    let tok_b = apply_cc_prefix_maps_to_bytes(
        format!("-internal-isystem{res_b}/include").into_bytes(),
        &maps_b,
    );
    assert_eq!(tok_a, tok_b);
    assert_eq!(
        String::from_utf8_lossy(&tok_a),
        format!("-internal-isystem{CC_RESOURCE_DIR_SENTINEL}/include")
    );
    assert_eq!(
        cc_mapped_path(&PathBuf::from(format!("{res_a}/include/stddef.h")), &maps_a),
        format!("{CC_RESOURCE_DIR_SENTINEL}/include/stddef.h")
    );
    assert_eq!(
        cc_mapped_path(&PathBuf::from(format!("{res_a}/include/stddef.h")), &maps_a),
        cc_mapped_path(&PathBuf::from(format!("{res_b}/include/stddef.h")), &maps_b),
    );
    assert!(
        file_prefix_map_args(&maps_a)
            .iter()
            .any(|arg| arg == &format!("-ffile-prefix-map={res_a}={CC_RESOURCE_DIR_SENTINEL}"))
    );

    // Empty probed resource_dir produces no resource-dir map.
    let empty_res = cc_prefix_maps_cfg_with_probed(
        &parsed,
        cwd,
        None,
        None,
        &[],
        &CcProbedPaths {
            isysroot: None,
            resource_dir: Some(PathBuf::from("")),
        },
    );
    assert!(!empty_res.iter().any(|m| m.to == CC_RESOURCE_DIR_SENTINEL));

    // Dialect::Cl stays empty even with probed paths.
    let cl = CcArgs::parse(&s(&["clang-cl", "/c", "foo.c", "/Fofoo.obj"])).unwrap();
    assert!(
        cc_prefix_maps_cfg_with_probed(
            &cl,
            cwd,
            None,
            None,
            &[],
            &CcProbedPaths {
                isysroot: Some(PathBuf::from("/sdk")),
                resource_dir: Some(PathBuf::from(res_a)),
            },
        )
        .is_empty()
    );

    // KACHE_CC_PATH_NORMALIZE=0 stays empty even with probed paths.
    let mut off_parsed = parsed.clone();
    off_parsed
        .invocation_env
        .set("KACHE_CC_PATH_NORMALIZE", "0");
    assert!(
        cc_prefix_maps_with_probed(
            &off_parsed,
            &[],
            &CcProbedPaths {
                isysroot: Some(PathBuf::from("/sdk")),
                resource_dir: Some(PathBuf::from(res_a)),
            },
        )
        .is_empty()
    );
}

#[test]
fn cc_prefix_maps_isysroot_precedence_explicit_over_env_over_probed() {
    let cwd = Path::new("/work/checkout");
    let explicit = "/explicit/MacOSX.sdk";
    let env_sdk = "/env/MacOSX.sdk";
    let probed_sdk = "/probed/MacOSX.sdk";
    let probed = CcProbedPaths {
        isysroot: Some(PathBuf::from(probed_sdk)),
        resource_dir: None,
    };

    // 1. Explicit -isysroot beats both SDKROOT env and probed -isysroot.
    let parsed_explicit = CcArgs::parse(&s(&[
        "cc",
        "-isysroot",
        explicit,
        "-c",
        "/work/checkout/src/foo.c",
        "-o",
        "foo.o",
    ]))
    .unwrap();
    let maps = cc_prefix_maps_cfg_with_probed(
        &parsed_explicit,
        cwd,
        None,
        Some(Path::new(env_sdk)),
        &[],
        &probed,
    );
    assert!(
        maps.iter()
            .any(|m| m.from == explicit && m.to == CC_SDKROOT_SENTINEL)
    );
    assert!(!maps.iter().any(|m| m.from == env_sdk));
    assert!(!maps.iter().any(|m| m.from == probed_sdk));

    // 2. SDKROOT env beats probed -isysroot.
    let parsed_bare =
        CcArgs::parse(&s(&["cc", "-c", "/work/checkout/src/foo.c", "-o", "foo.o"])).unwrap();
    let maps = cc_prefix_maps_cfg_with_probed(
        &parsed_bare,
        cwd,
        None,
        Some(Path::new(env_sdk)),
        &[],
        &probed,
    );
    assert!(
        maps.iter()
            .any(|m| m.from == env_sdk && m.to == CC_SDKROOT_SENTINEL)
    );
    assert!(!maps.iter().any(|m| m.from == probed_sdk));

    // 3. Empty SDKROOT falls through to probed -isysroot.
    let maps =
        cc_prefix_maps_cfg_with_probed(&parsed_bare, cwd, None, Some(Path::new("")), &[], &probed);
    assert!(
        maps.iter()
            .any(|m| m.from == probed_sdk && m.to == CC_SDKROOT_SENTINEL)
    );

    // 4. Empty probed -isysroot adds no SDK map.
    let maps = cc_prefix_maps_cfg_with_probed(
        &parsed_bare,
        cwd,
        None,
        None,
        &[],
        &CcProbedPaths {
            isysroot: Some(PathBuf::from("")),
            resource_dir: None,
        },
    );
    assert!(!maps.iter().any(|m| m.to == CC_SDKROOT_SENTINEL));
}

#[cfg(unix)]
#[test]
fn cc_prefix_maps_canonicalizes_symlinked_sdk_and_resource_dir() {
    let dir = tempfile::TempDir::new().unwrap();
    let work = dir.path().join("work");
    let sdk_real = dir.path().join("SDKs/MacOSX26.4.sdk");
    let sdk_link = dir.path().join("SDKs/MacOSX.sdk");
    let res_real = dir.path().join("clang/21.0.0");
    let res_link = dir.path().join("clang/current");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::create_dir_all(&sdk_real).unwrap();
    std::fs::create_dir_all(&res_real).unwrap();
    std::os::unix::fs::symlink(&sdk_real, &sdk_link).unwrap();
    std::os::unix::fs::symlink(&res_real, &res_link).unwrap();

    let parsed = CcArgs::parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o"])).unwrap();
    let maps = cc_prefix_maps_cfg_with_probed(
        &parsed,
        &work,
        None,
        None,
        &[],
        &CcProbedPaths {
            isysroot: Some(sdk_link.clone()),
            resource_dir: Some(res_link.clone()),
        },
    );

    let sdk_canon = std::fs::canonicalize(&sdk_real).unwrap();
    let res_canon = std::fs::canonicalize(&res_real).unwrap();
    assert!(
        maps.iter()
            .any(|m| Path::new(&m.from) == sdk_link && m.to == CC_SDKROOT_SENTINEL)
    );
    assert!(
        maps.iter()
            .any(|m| Path::new(&m.from) == sdk_canon && m.to == CC_SDKROOT_SENTINEL)
    );
    assert!(
        maps.iter()
            .any(|m| Path::new(&m.from) == res_link && m.to == CC_RESOURCE_DIR_SENTINEL)
    );
    assert!(
        maps.iter()
            .any(|m| Path::new(&m.from) == res_canon && m.to == CC_RESOURCE_DIR_SENTINEL)
    );

    // Deduplicated and sorted longest-from-first.
    let froms: std::collections::HashSet<&str> = maps.iter().map(|m| m.from.as_str()).collect();
    assert_eq!(froms.len(), maps.len());
    assert!(maps.windows(2).all(|w| w[0].from.len() >= w[1].from.len()));
}

#[test]
fn probed_paths_are_added_to_the_remembered_prefix_maps() {
    let dir = tempfile::TempDir::new().unwrap();
    let env = InvocationEnv::from_parts(
        Vec::<(String, String)>::new(),
        Some(dir.path().to_path_buf()),
        None,
        dir.path().to_path_buf(),
    );
    let parsed = CcArgs::parse_for(&s(&["cc", "-c", "a.c", "-o", "a.o"]), &env).unwrap();
    let without = cc_prefix_maps_with_probed(&parsed, &[], &CcProbedPaths::default());
    assert!(!without.iter().any(|m| m.to == CC_SDKROOT_SENTINEL));
    assert!(!without.iter().any(|m| m.to == CC_RESOURCE_DIR_SENTINEL));

    let probed = CcProbedPaths {
        isysroot: Some(dir.path().join("MacOSX.sdk")),
        resource_dir: Some(dir.path().join("clang-21")),
    };
    let with = cc_prefix_maps_with_probed(&parsed, &[], &probed);
    assert!(with.iter().any(
        |m| Path::new(&m.from) == dir.path().join("MacOSX.sdk") && m.to == CC_SDKROOT_SENTINEL
    ));
    assert!(
        with.iter()
            .any(|m| Path::new(&m.from) == dir.path().join("clang-21")
                && m.to == CC_RESOURCE_DIR_SENTINEL)
    );
    // What was remembered is the maps without them.
    assert_eq!(cc_prefix_maps(&parsed, &[]), without);
}

/// Keys `work/unit.c` from a captured read set with a fixture clang that
/// prints `version` and resolves an SDK and a resource directory under
/// `install`. `read` is relative to `root`.
#[cfg(unix)]
fn key_under_clang_install(root: &Path, install: &str, version: &str, read: &[&str]) -> String {
    let work = root.join("work");
    let install = root.join(install);
    let program = install.join("cc");
    fs::create_dir_all(&install).unwrap();
    kache_fs::testutil::write_executable(
        &program,
        format!(
            r#"#!/bin/sh
case "$1" in
    --version) echo '{version}'; exit 0 ;;
    -###) printf ' "%s" "-cc1" "-resource-dir" "%s/clang" "-isysroot" "%s/sdk" "unit.c"\n' "$0" "${{0%/*}}" "${{0%/*}}" >&2; exit 0 ;;
esac
exit 1
"#
        ),
    );
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(work.clone()),
        None,
        root.to_path_buf(),
    );
    let argv = [program.to_str().unwrap(), "-c", "unit.c", "-o", "unit.o"];
    let parsed = CcArgs::parse_for(&s(&argv), &env).unwrap();
    let hasher = crate::cache_key::FileHasher::new_for(&env);
    let normalizer = crate::path_normalizer::PathNormalizer::empty();
    let cache = tempfile::tempdir().unwrap();
    let ctx = KeyCtx {
        invocation_env: &env,
        file_hasher: &hasher,
        path_normalizer: &normalizer,
        cache_dir: cache.path(),
        key_salt: None,
        key_env_vars: &[],
        extra_inputs_digest: None,
        build_script_inputs_digest: None,
    };
    let captured = |maps: &[CcPrefixMap]| {
        let read = read
            .iter()
            .map(|path| {
                let path = root.join(path);
                (cc_mapped_path(&path, maps), path)
            })
            .collect::<Vec<_>>();
        CcKeyDiscovery::Captured(CcCapturedInputs {
            fingerprints: hasher
                .cc_preprocess_fingerprints(&read, &cc_prefix_maps_key(maps), &|path| {
                    cc_mapped_content_hash(path, maps)
                })
                .unwrap(),
            path_bound: false,
            inputs_changed: false,
        })
    };
    let compiler = CcCompiler::new().with_invocation_env(&env);
    // The first key only teaches the compiler its probed paths, which name
    // the read set as a real compile would.
    let mut key = String::new();
    for _ in 0..2 {
        let maps = compiler.prefix_maps(&parsed);
        key = match compiler
            .cache_key_with(&parsed, &ctx, captured(&maps))
            .unwrap()
        {
            CcKeyOutcome::Key(key) => key,
            CcKeyOutcome::Deferred(_) => panic!("a captured read set must produce a key"),
        };
    }
    key
}

/// Two installs of one Apple toolchain share a key. Any other clang keeps
/// its install path in the key: the version line does not name the build.
#[cfg(unix)]
#[test]
fn only_apple_clang_shares_a_key_across_install_paths() {
    let _lock = crate::test_support::process_state_test_lock();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    for (path, content) in [
        ("work/unit.c", "#include <x.h>\n"),
        ("one/clang/include/x.h", "int x;\n"),
        ("two/clang/include/x.h", "int x;\n"),
        ("one/sdk/usr/include/x.h", "int x;\n"),
        ("two/sdk/usr/include/x.h", "int x;\n"),
    ] {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }
    for header in ["clang/include/x.h", "sdk/usr/include/x.h"] {
        let key = |install: &str, version: &str| {
            let header = format!("{install}/{header}");
            key_under_clang_install(&root, install, version, &["work/unit.c", &header])
        };
        let apple = "Apple clang version 17.0.0 (clang-1700.0.13.5)";
        assert_eq!(key("one", apple), key("two", apple), "{header}");
        let other = "clang version 17.0.0";
        assert_ne!(key("one", other), key("two", other), "{header}");
    }
}

/// The unit reads nothing from the SDK, so only the probe's answer shows that
/// the SDK changed.
#[cfg(unix)]
#[test]
fn a_header_probe_the_probed_sdk_answers_is_keyed() {
    let _lock = crate::test_support::process_state_test_lock();
    for header in ["sdk/usr/include/opt.h", "sdk/opt.h"] {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        fs::create_dir(root.join("work")).unwrap();
        fs::write(
            root.join("work/unit.c"),
            "#if __has_include(<opt.h>)\nint opt;\n#endif\n",
        )
        .unwrap();
        let key = || {
            key_under_clang_install(
                &root,
                "one",
                "Apple clang version 17.0.0 (clang-1700.0.13.5)",
                &["work/unit.c"],
            )
        };
        let without = key();
        assert_eq!(key(), without, "{header}: unstable key");
        let header_path = root.join("one").join(header);
        fs::create_dir_all(header_path.parent().unwrap()).unwrap();
        fs::write(&header_path, "").unwrap();
        assert_ne!(key(), without, "{header}");
    }
}

#[cfg(target_os = "macos")]
#[test]
fn macos_bare_cc_maps_probed_sdk_and_resource_dir_end_to_end() {
    let dir = tempfile::TempDir::new().unwrap();
    let cache = tempfile::TempDir::new().unwrap();
    let src = dir.path().join("unit.c");
    std::fs::write(
        &src,
        "#include <stddef.h>\n#include <stdint.h>\nsize_t f(uint32_t x) { return (size_t)x; }\n",
    )
    .unwrap();
    let mut vars: Vec<(std::ffi::OsString, std::ffi::OsString)> = std::env::vars_os()
        .filter(|(k, _)| k != "SDKROOT" && k != "KACHE_CC_PATH_NORMALIZE" && k != "KACHE_BASE_DIR")
        .collect();
    vars.push(("SOURCE_DATE_EPOCH".into(), "0".into()));
    let env = InvocationEnv::from_parts(
        vars,
        Some(dir.path().to_path_buf()),
        None,
        dir.path().to_path_buf(),
    );
    let parsed =
        CcArgs::parse_for(&s(&["cc", "-c", "-g", "unit.c", "-o", "unit.o"]), &env).unwrap();
    let compiler = CcCompiler::for_invocation(Vec::new(), &env);
    let hasher = crate::cache_key::FileHasher::new();
    let normalizer = crate::path_normalizer::PathNormalizer::empty();
    let ctx = KeyCtx {
        cache_dir: cache.path(),
        file_hasher: &hasher,
        path_normalizer: &normalizer,
        key_env_vars: &[],
        key_salt: None,
        extra_inputs_digest: None,
        build_script_inputs_digest: None,
        invocation_env: &env,
    };
    let outcome = compiler
        .cache_key_with(&parsed, &ctx, CcKeyDiscovery::Deferrable)
        .expect("bare macOS cc key probe succeeds");
    assert!(matches!(
        outcome,
        CcKeyOutcome::Key(_) | CcKeyOutcome::Deferred(_)
    ));

    let version = env
        .command("cc")
        .unwrap()
        .arg("--version")
        .output()
        .expect("run cc --version");
    assert!(version.status.success(), "cc --version: {version:?}");
    let version = String::from_utf8(version.stdout).unwrap();
    let version = version.lines().next().unwrap_or_default();

    let maps = compiler.prefix_maps(&parsed);
    // Nix builds with its own clang, whose version line does not name the build.
    if !version.starts_with("Apple clang") {
        assert!(version.contains("clang version"), "unknown cc: {version:?}");
        assert!(
            !maps
                .iter()
                .any(|m| m.to == CC_SDKROOT_SENTINEL || m.to == CC_RESOURCE_DIR_SENTINEL),
            "{version} must keep its raw SDK and resource paths: {maps:?}"
        );
        return;
    }
    assert!(
        maps.iter().any(|m| m.to == CC_SDKROOT_SENTINEL),
        "bare macOS cc must derive SDKROOT map from probe: {maps:?}"
    );
    assert!(
        maps.iter().any(|m| m.to == CC_RESOURCE_DIR_SENTINEL),
        "bare macOS cc must derive resource-dir map from probe: {maps:?}"
    );

    let (result, captured) = compiler
        .execute_capturing_inputs(&parsed, &hasher)
        .expect("bare macOS cc compile succeeds");
    assert_eq!(result.exit_code, 0, "stderr: {}", result.stderr);
    let captured = captured.expect("captured inputs present");
    assert!(
        !captured.path_bound,
        "a `-g` object must not spell a mapped SDK or toolchain path"
    );
    assert!(
        captured
            .fingerprints
            .iter()
            .any(|fp| fp.name.starts_with(CC_SDKROOT_SENTINEL)),
        "captured inputs must normalize SDK headers to {CC_SDKROOT_SENTINEL}: {:?}",
        captured
            .fingerprints
            .iter()
            .map(|fp| &fp.name)
            .collect::<Vec<_>>()
    );
    assert!(
        captured
            .fingerprints
            .iter()
            .any(|fp| fp.name.starts_with(CC_RESOURCE_DIR_SENTINEL)),
        "captured inputs must normalize resource-dir headers to {CC_RESOURCE_DIR_SENTINEL}: {:?}",
        captured
            .fingerprints
            .iter()
            .map(|fp| &fp.name)
            .collect::<Vec<_>>()
    );
    let keyed = compiler
        .cache_key_with(&parsed, &ctx, CcKeyDiscovery::Captured(captured))
        .expect("captured key succeeds");
    assert!(matches!(keyed, CcKeyOutcome::Key(_)));
}

/// A `PATH` with the real `cc`. The process `PATH` may put a kache shim first,
/// so it only serves where the system has no `cc`, as in the Nix sandbox.
#[cfg(unix)]
fn real_cc_path() -> std::ffi::OsString {
    if Path::new("/usr/bin/cc").exists() {
        "/usr/bin:/bin".into()
    } else {
        std::env::var_os("PATH").unwrap_or_default()
    }
}

/// The key of `cc <args>` run with the real compiler in `dir`.
#[cfg(unix)]
fn real_cc_key(dir: &Path, args: &[&str]) -> String {
    let env = InvocationEnv::from_parts(
        [("PATH", real_cc_path())],
        Some(dir.to_path_buf()),
        None,
        dir.to_path_buf(),
    );
    let compiler = CcCompiler::new().with_invocation_env(&env);
    let parsed = CcArgs::parse_for(&s(&[&["cc"], args].concat()), &env).unwrap();
    let hasher = crate::cache_key::FileHasher::new_for(&env);
    let normalizer = crate::path_normalizer::PathNormalizer::empty();
    let cache = tempfile::tempdir().unwrap();
    compiler
        .cache_key(
            &parsed,
            &KeyCtx {
                invocation_env: &env,
                file_hasher: &hasher,
                path_normalizer: &normalizer,
                cache_dir: cache.path(),
                key_salt: None,
                key_env_vars: &[],
                extra_inputs_digest: None,
                build_script_inputs_digest: None,
            },
        )
        .unwrap()
}

/// A checkout at `<root>/<name>` with one source and two data directories.
#[cfg(unix)]
fn checkout_with(root: &Path, name: &str, source: &str) -> PathBuf {
    fs::create_dir_all(root).unwrap();
    let dir = root.canonicalize().unwrap().join("work/tree").join(name);
    fs::create_dir_all(dir.join("sub")).unwrap();
    fs::create_dir_all(dir.join("include")).unwrap();
    fs::write(dir.join("sub/t.c"), source).unwrap();
    dir
}

/// The digest of the read set does not see a `-D`, and `-E` does not see the
/// target of a debug map. The tokens have to carry both.
#[cfg(unix)]
#[test]
fn absolute_path_values_key_the_object_they_reach() {
    let temp = tempfile::tempdir().unwrap();
    let dir = checkout_with(temp.path(), "one", "int value;\n").join("sub");
    let compile = ["-c", "t.c", "-o", "t.o"];
    for flags in [
        ["-DP=/opt/one", "-DP=/opt/two"],
        ["-D|P=/opt/one", "-D|P=/opt/two"],
        ["-DP=t.o", "-DP=t.c"],
        ["-ffile-prefix-map=/a=/one", "-ffile-prefix-map=/a=/two"],
        ["-ffile-prefix-map=/a=/one", "-ffile-prefix-map=/b=/one"],
        ["-fmacro-prefix-map=/a=/one", "-fmacro-prefix-map=/a=/two"],
        ["-fdebug-prefix-map=/a=/one", "-fdebug-prefix-map=/a=/two"],
    ] {
        let [one, two] = flags.map(|flag| {
            let flag: Vec<&str> = flag.split('|').collect();
            real_cc_key(&dir, &[flag.as_slice(), &compile].concat())
        });
        assert_ne!(one, two, "{flags:?}");
    }
}

/// A `-D` below the checkout keeps sharing until the unit uses it. Then the
/// object belongs to one checkout, even if it only holds the length.
#[cfg(unix)]
#[test]
fn a_define_below_the_checkout_shares_until_the_unit_uses_it() {
    let temp = tempfile::tempdir().unwrap();
    let key = |name: &str, source: &str| {
        let dir = checkout_with(temp.path(), name, source);
        let define = format!("-DP=\"{}/data\"", dir.display());
        let map = format!("-ffile-prefix-map={}=/src", dir.display());
        real_cc_key(
            &dir.join("sub"),
            &[&define, &map, "-I../include", "-c", "t.c", "-o", "t.o"],
        )
    };
    let unused = "int value;\n";
    assert_eq!(key("one", unused), key("second", unused));
    let measured = "int value = sizeof(P);\n";
    assert_ne!(key("one", measured), key("second", measured));
}

/// `sub` and the checkout around it are mapped to one target.
#[cfg(unix)]
#[test]
fn a_define_says_which_root_of_the_checkout_it_names() {
    let temp = tempfile::tempdir().unwrap();
    let dir = checkout_with(temp.path(), "one", "const char *value = P;\n");
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(dir.join("sub")),
        None,
        temp.path().join("elsewhere"),
    );
    let program = gcc_like_driver(&dir, true);
    let args = |data: &str| {
        let define = format!("-DP=\"{}/{data}\"", dir.display());
        s(&[
            program.to_str().unwrap(),
            &define,
            "-I../include",
            &format!("-I{}/include", dir.display()),
            "-c",
            "t.c",
            "-o",
            "t.o",
        ])
    };
    let memo = |data: &str| {
        let parsed = CcArgs::parse_for(&args(data), &env).unwrap();
        let maps = cc_prefix_maps(&parsed, &[]);
        cc_preprocess_memo_key(
            &parsed,
            &parsed.probe_args(),
            &maps,
            "v",
            None,
            &test_driver_content(&parsed),
        )
        .unwrap()
    };
    assert_ne!(memo("data"), memo("sub/data"));
    // With an expansion that ignores the value, only the tokens differ.
    for source in ["const char *value = P;\n", "int value;\n"] {
        fs::write(dir.join("sub/t.c"), source).unwrap();
        let key = |data: &str| {
            let define = args(data)[1].clone();
            real_cc_key(
                &dir.join("sub"),
                &[&define, "-I../include", "-c", "t.c", "-o", "t.o"],
            )
        };
        assert_ne!(key("data"), key("sub/data"), "{source:?}");
    }
}

/// Kache 2.6.0 stored one object for both directories, under the tokens spelled
/// with one target for every root.
#[test]
fn a_token_naming_a_root_does_not_find_a_2_6_0_entry() {
    let maps = ["/w/tree/sub", "/w/tree"].map(|from| CcPrefixMap {
        from: from.to_string(),
        to: CC_ROOT_SENTINEL.to_string(),
    });
    let stored = |tokens: &[String]| {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"resolved:");
        for token in tokens {
            hasher.update(&apply_cc_prefix_maps_to_bytes(token.clone().into(), &maps));
            hasher.update(b"\x1f");
        }
        hasher.update(b"\n");
        hasher.finalize()
    };
    let now = |tokens: &[String]| {
        let mut hasher = blake3::Hasher::new();
        cc_fold_resolved_tokens(&mut hasher, tokens, &maps, "t.c");
        hasher.finalize()
    };
    let [outer, inner, other] =
        ["/w/tree/data", "/w/tree/sub/data", "/opt/data"].map(|p| s(&["-D", &format!("P={p}")]));
    assert_eq!(stored(&outer), stored(&inner));
    assert_ne!(now(&outer), stored(&outer));
    assert_ne!(now(&inner), stored(&inner));
    assert_ne!(now(&outer), now(&inner));
    assert_eq!(now(&other), stored(&other));
    let twice = [&outer[..], &outer[..]].concat();
    assert_ne!(now(&twice), stored(&twice));
}

/// Unquoted, a path is macro-expanded and its spaces collapse, so the
/// expansion need not show the root the value named.
#[cfg(unix)]
#[test]
fn an_unquoted_root_value_binds_the_unit_that_uses_it() {
    let text = "#define S(x) #x\n#define X(x) S(x)\n";
    let used = format!("{text}const char *value = X(P);\n");
    let called = format!("{text}const char *value = X(P(1));\n");
    let unused = format!("{text}int value = foo;\n");
    for (parent, define, source, bound) in [
        ("foo", "-DP=", &used, true),
        ("foo", "-DP=", &unused, false),
        ("two  spaces", "-DP=", &used, true),
        ("two  spaces", "-DP=", &unused, false),
        ("foo", "-DP(x)=", &called, true),
        ("foo", "-DP(x)=", &unused, false),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let dir = checkout_with(&temp.path().join(parent), "one", source).join("sub");
        let env = InvocationEnv::from_parts(
            [("PATH", real_cc_path())],
            Some(dir.clone()),
            None,
            dir.clone(),
        );
        let define = format!("{define}{}/data", dir.display());
        let args = s(&["cc", "-Dfoo=9", &define, "-c", "t.c", "-o", "t.o"]);
        let parsed = CcArgs::parse_for(&args, &env).unwrap();
        let maps = cc_prefix_maps(&parsed, &[]);
        let case = format!("{parent} {define} {source}");
        assert_eq!(cc_root_value_is_used(&parsed, &maps), bound, "{case}");
        let hasher = crate::cache_key::FileHasher::new_for(&env);
        let compiler = CcCompiler::new().with_invocation_env(&env);
        let (result, inputs) = compiler.execute_capturing_inputs(&parsed, &hasher).unwrap();
        assert_eq!(result.exit_code, 0, "{}", result.stderr);
        assert_eq!(inputs.unwrap().path_bound, bound, "{case}");
        let expansion = run_key_preprocessor(&parsed, &key_preprocess_args(&parsed, &maps));
        assert!(
            !hash_cc_expansion(expansion.unwrap().stdout, &maps).path_bound,
            "the expansion shows the root, so this proves nothing: {case}"
        );
    }
}

/// The key runs the preprocessor first and has to bind the unit as well.
#[cfg(unix)]
#[test]
fn an_unquoted_root_value_keeps_the_key_in_its_checkout() {
    let temp = tempfile::tempdir().unwrap();
    let key = |parent: &str, quotes: &str, source: &str| {
        let dir = checkout_with(&temp.path().join(parent), "proj", source);
        let define = format!("-DP={quotes}{}/data{quotes}", dir.display());
        real_cc_key(
            &dir.join("sub"),
            &[
                "-Dfoo=9",
                "-Dbar=9",
                &define,
                "-I../include",
                "-c",
                "t.c",
                "-o",
                "t.o",
            ],
        )
    };
    // Both directories are macros with one value, so the expansions agree.
    let used = "#define S(x) sizeof #x\n#define X(x) S(x)\nint value = X(P) > 0;\n";
    let unused = "int value;\n";
    // Between two empty strings the path is still not in a string.
    for quotes in ["", "\"\""] {
        assert_ne!(key("foo", quotes, used), key("bar", quotes, used));
        assert_eq!(key("foo", quotes, unused), key("bar", quotes, unused));
    }
}

#[test]
fn value_maps_keep_the_roots_of_one_target_apart() {
    let map = |from: &str, to: &str| CcPrefixMap {
        from: from.to_string(),
        to: to.to_string(),
    };
    let maps = cc_value_maps(&[
        map("/w/tree/sub", CC_ROOT_SENTINEL),
        map("/real/w/tree/sub", CC_ROOT_SENTINEL),
        map("/w/tree", CC_ROOT_SENTINEL),
        map("/real/w/tree", CC_ROOT_SENTINEL),
        map("/w/tree2", CC_ROOT_SENTINEL),
        map("/w/tree/out", CC_BUILD_SENTINEL),
        map("/base", "/kache/base-dir-0"),
        map("/real/base", "/kache/base-dir-0"),
    ]);
    let mapped =
        |text: &str| String::from_utf8(apply_cc_prefix_maps_to_bytes(text.into(), &maps)).unwrap();
    let root = CC_ROOT_SENTINEL;
    assert_eq!(mapped("P=/w/tree/data"), format!("P={root}/data"));
    assert_eq!(mapped("P=/w/tree/sub/data"), format!("P={root}/sub/data"));
    assert_eq!(mapped("P=/w/tree2/data"), format!("P={root}\u{1e}1/data"));
    assert_eq!(
        mapped("P=/real/w/tree/data"),
        format!("P={root}\u{1e}2/data")
    );
    assert_eq!(
        mapped("P=/real/w/tree/sub/data"),
        format!("P={root}\u{1e}2/sub/data")
    );
    assert_eq!(
        mapped("P=/w/tree/out/data"),
        format!("P={CC_BUILD_SENTINEL}/data")
    );
    // Configured roots still match only where a path can begin.
    assert_eq!(mapped("/base/a"), "/kache/base-dir-0/a");
    assert_eq!(mapped("/real/base/a"), "/kache/base-dir-0\u{1e}1/a");
    assert_eq!(mapped("x/real/base/a"), "x/real/base/a");
}

#[test]
fn root_values_are_the_defines_and_map_targets_naming_a_root() {
    let maps = [CcPrefixMap {
        from: "/w/one".to_string(),
        to: CC_ROOT_SENTINEL.to_string(),
    }];
    let values = |args: &[&str]| -> Vec<String> {
        let parsed = CcArgs::parse(&s(&[&["cc", "-c", "t.c"], args].concat())).unwrap();
        cc_root_values(&parsed, &maps)
            .into_iter()
            .map(|value| String::from_utf8(value).unwrap())
            .collect()
    };
    assert_eq!(
        values(&["-DA=/w/one/a", "-D", "B=\"/w/one/b\"", "-DC", "-DD=/opt"]),
        [
            format!("A={CC_ROOT_SENTINEL}/a"),
            format!("B=\"{CC_ROOT_SENTINEL}/b\"")
        ]
    );
    // The source of a map only says what is rewritten.
    assert!(
        values(&[
            "-ffile-prefix-map=/w/one=/src",
            "-I/w/one/include",
            "-fdebug-prefix-map=/a=/w/one"
        ])
        .is_empty()
    );
    for flag in ["-ffile-prefix-map", "-fmacro-prefix-map"] {
        assert_eq!(
            values(&[&format!("{flag}=/w/one/a=/w/one/b")]),
            [format!("{CC_ROOT_SENTINEL}/a={CC_ROOT_SENTINEL}/b")]
        );
    }
}

/// A compile-first run sees the object and not the expansion, and `sizeof`
/// leaves no path in the object.
#[cfg(unix)]
#[test]
fn a_compile_first_object_is_bound_by_the_define_it_measures() {
    let temp = tempfile::tempdir().unwrap();
    for (source, bound) in [("int value = sizeof(P);\n", true), ("int value;\n", false)] {
        let dir = checkout_with(temp.path(), "one", source).join("sub");
        let env = InvocationEnv::from_parts(
            [("PATH", real_cc_path())],
            Some(dir.clone()),
            None,
            dir.clone(),
        );
        let compiler = CcCompiler::new().with_invocation_env(&env);
        let hasher = crate::cache_key::FileHasher::new_for(&env);
        let run = |define: &str| {
            let args = s(&["cc", define, "-c", "t.c", "-o", "t.o"]);
            let parsed = CcArgs::parse_for(&args, &env).unwrap();
            let (result, inputs) = compiler.execute_capturing_inputs(&parsed, &hasher).unwrap();
            assert_eq!(result.exit_code, 0, "{}", result.stderr);
            inputs.unwrap().path_bound
        };
        assert_eq!(
            run(&format!("-DP=\"{}/data\"", dir.display())),
            bound,
            "{source:?}"
        );
        assert!(!run("-DP=\"/opt/data\""), "{source:?}");
    }
}

/// Without an expansion to read, a value naming the checkout binds the object.
#[cfg(unix)]
#[test]
fn an_expansion_that_cannot_be_read_binds_a_root_value() {
    let temp = tempfile::tempdir().unwrap();
    let dir = checkout_with(temp.path(), "one", "int value;\n").join("sub");
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(dir.clone()),
        None,
        dir.clone(),
    );
    let program = dir.join("cc");
    for (body, bound) in [
        ("echo 'int value;'", false),
        ("echo 'kache_root_value_in_use/data'", true),
        ("echo 'int value;'; exit 1", true),
        ("exit 0", true),
    ] {
        kache_fs::testutil::write_executable(&program, format!("#!/bin/sh\n{body}\n"));
        let define = format!("-DP={}/data", dir.display());
        let args = s(&[program.to_str().unwrap(), &define, "-c", "t.c"]);
        let parsed = CcArgs::parse_for(&args, &env).unwrap();
        let maps = cc_prefix_maps(&parsed, &[]);
        assert_eq!(cc_root_value_is_used(&parsed, &maps), bound, "{body}");
    }
}

/// `/clang:` forwards the same debug flags, and the last directory counts.
#[test]
fn forwarded_debug_flags_fold_the_clang_cl_debug_paths() {
    let paths = |flags: &[&str]| {
        let args = [&["clang-cl", "-c", "a.c", "-Foa.obj"], flags].concat();
        cl_debug_path_inputs(&CcArgs::parse(&s(&args)).unwrap())
    };
    for prefix in ["/clang:", "-clang:"] {
        let paths = paths(&[
            &format!("{prefix}-gdwarf-4"),
            &format!("{prefix}-fdebug-compilation-dir=/one"),
            &format!("{prefix}-ffile-compilation-dir=/two"),
        ]);
        assert_eq!(paths.unwrap().last().unwrap(), "dir=/two");
    }
    assert_eq!(paths(&["/clang:-g0"]), None);
    assert_eq!(paths(&["-g0"]), None);
    assert!(paths(&["-g1"]).is_some());
    assert_eq!(paths(&["/clang:-O2"]), None);
}

/// The key has no working directory for a unit without debug info, and the
/// separate spelling is not read.
#[test]
fn forwarded_coverage_and_directory_flags_are_refused() {
    let refused = |flags: &[&str]| {
        let args = [&["clang-cl", "-c", "a.c", "-Foa.obj"], flags].concat();
        CcArgs::parse(&s(&args))
            .unwrap()
            .refuse_reasons(&[])
            .iter()
            .any(|reason| format!("{reason:?}").contains("coverage or directory flag"))
    };
    for prefix in ["/clang:", "-clang:"] {
        for flag in [
            "-fcoverage-mapping",
            "-fcoverage-compilation-dir=/one",
            "--coverage",
            "-fprofile-arcs",
            "-ftest-coverage",
        ] {
            assert!(refused(&[&format!("{prefix}{flag}")]), "{flag}");
        }
        assert!(refused(&[
            &format!("{prefix}-fdebug-compilation-dir"),
            &format!("{prefix}/one")
        ]));
        assert!(!refused(&[&format!(
            "{prefix}-fdebug-compilation-dir=/one"
        )]));
        assert!(!refused(&[&format!("{prefix}-O2")]));
    }
}

/// CodeView holds the path of the object it was written to.
#[cfg(target_os = "macos")]
#[test]
fn a_codeview_object_name_keys_a_gnu_driver_unit() {
    let temp = tempfile::tempdir().unwrap();
    let dir = checkout_with(temp.path(), "one", "int value;\n").join("sub");
    let key =
        |target: &str, output: &str| real_cc_key(&dir, &[target, "-g", "-c", "t.c", "-o", output]);
    let windows = "--target=x86_64-pc-windows-msvc";
    assert_ne!(key(windows, "one.o"), key(windows, "two.o"));
    let linux = "--target=x86_64-unknown-linux-gnu";
    assert_eq!(key(linux, "one.o"), key(linux, "two.o"));
}

/// The same with a stand-in for clang, which not every platform has. The probe
/// record is shared and does not hold the name.
#[cfg(unix)]
#[test]
fn a_printed_object_name_keys_a_gnu_driver_unit() {
    let temp = tempfile::tempdir().unwrap();
    let dir = checkout_with(temp.path(), "one", "int value;\n").join("sub");
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(dir.clone()),
        None,
        temp.path().join("elsewhere"),
    );
    for (named, printed) in [(true, r#""-object-file-name=/w/one.o""#), (false, "")] {
        let program = dir.join("cc");
        kache_fs::testutil::write_executable(
            &program,
            format!(
                r#"#!/bin/sh
case "$1" in
    --version) echo 'clang version 16.0.6'; exit 0 ;;
    -###) echo ' "'"$0"'" "-cc1" {printed} "t.c"' >&2; exit 0 ;;
esac
exit 1
"#
            ),
        );
        let cache = tempfile::tempdir().unwrap();
        let key = |output: &str| {
            let args = ["-c", "t.c", "-o", output];
            captured_key(&program, &env, cache.path(), &args, "t.c")
        };
        assert_eq!(key("one.o") != key("two.o"), named, "{printed}");
    }
}

fn forwarded_depinfo_of(compiler: &str, flags: &[&str]) -> Option<DepInfoSpec> {
    let args = [&[compiler, "-c", "a.c", "-oout/a.obj"], flags].concat();
    let args: Vec<&str> = args
        .into_iter()
        .flat_map(|arg| match arg.strip_prefix("-o") {
            Some(path) => vec!["-o", path],
            None => vec![arg],
        })
        .collect();
    CcArgs::parse(&s(&args)).unwrap().depinfo
}

#[test]
fn forwarded_dependency_flags_are_read_as_the_driver_reads_them() {
    let spec = |include_system, phony_targets, target: &str| {
        Some(DepInfoSpec {
            emit: true,
            include_system,
            phony_targets,
            missing_generated: false,
            output: Some(PathBuf::from("x.d")),
            target: Some(target.to_string()),
        })
    };
    let read = |flags: &[&str]| forwarded_depinfo_of("clang-cl", flags);
    // The default target is the object as spelled.
    assert_eq!(
        read(&["-clang:-MD", "-clang:-MFx.d"]),
        spec(true, false, "out/a.obj")
    );
    assert_eq!(
        read(&["/clang:-MF", "/clang:x.d", "/clang:-MP", "/clang:-MMD"]),
        spec(false, true, "out/a.obj")
    );
    // `-MMD` wins in either order.
    for flags in [["-clang:-MMD", "-clang:-MD"], ["-clang:-MD", "-clang:-MMD"]] {
        assert_eq!(
            read(&[&flags[..], &["-clang:-MFx.d"]].concat()),
            spec(false, false, "out/a.obj")
        );
    }
    assert_eq!(
        read(&[
            "-clang:-MD",
            "-clang:-MFw.d",
            "-clang:-MFx.d",
            "-clang:-MTa",
            "-clang:-MQ",
            "-clang:b",
            "-clang:-MV",
        ]),
        spec(true, false, "a\n-MQ b")
    );
    // Without `-MD` the others do nothing.
    assert_eq!(read(&["-clang:-MFx.d", "-clang:-MP"]), None);
    assert_eq!(read(&["/clang:-O2"]), None);
    assert_eq!(read(&["--", "-clang:-MD", "-clang:-MFx.d"]), None);
}

#[test]
fn a_cc1_dependency_file_is_read_under_either_driver() {
    for compiler in ["clang", "clang-cl"] {
        let read = |flags: &[&str]| {
            let forwarded: Vec<&str> = flags.iter().flat_map(|flag| ["-Xclang", flag]).collect();
            forwarded_depinfo_of(compiler, &forwarded)
        };
        let file = ["-dependency-file", "x.d", "-MT", "t"];
        let plain = DepInfoSpec {
            emit: true,
            output: Some(PathBuf::from("x.d")),
            target: Some("t".to_string()),
            ..DepInfoSpec::default()
        };
        assert_eq!(read(&file), Some(plain.clone()), "{compiler}");
        assert_eq!(
            read(&[&file[..], &["-sys-header-deps", "-MP", "-MG"]].concat()),
            Some(DepInfoSpec {
                include_system: true,
                phony_targets: true,
                missing_generated: true,
                ..plain
            }),
            "{compiler}"
        );
    }
    assert_eq!(
        forwarded_depinfo_of("clang-cl", &["-Xclang", "-MT", "-Xclang", "t"]),
        None
    );
}

/// A hit could not put these files back.
#[test]
fn a_dependency_request_kache_cannot_place_is_refused() {
    let refused = |compiler: &str, flags: &[&str]| {
        refuse_descriptions(&[&[compiler, "-c", "a.c", "-o", "a.obj"], flags].concat())
            .contains(&FORWARDED_DEPINFO_UNSUPPORTED)
    };
    for flags in [
        &["-clang:-MD"][..],
        &["-clang:-MD", "-clang:-MF"],
        &["/clang:-MJx.json"],
        &["/clang:-M"],
        &["/clang:-Wp,-MD,x.d"],
        &["/clang:-Xclang", "/clang:-dependency-file", "/clang:x.d"],
        &["-Xclang", "-dependency-file"],
        &["-Xclang", "-MT"],
        &["-Xclang", "-dependency-dot", "-Xclang", "x.dot"],
        &[
            "-clang:-MD",
            "-clang:-MFx.d",
            "-Xclang",
            "-dependency-file",
            "-Xclang",
            "y.d",
        ],
    ] {
        assert!(refused("clang-cl", flags), "{flags:?}");
    }
    let cc1 = ["-Xclang", "-dependency-file", "-Xclang", "x.d"];
    for driver in ["-MD", "-MMD"] {
        assert!(refused("clang", &[&cc1[..], &[driver]].concat()));
        // For clang-cl these select the C runtime.
        assert!(!refused("clang-cl", &[&cc1[..], &[driver]].concat()));
    }
    for flags in [["-clang:-O2"], ["/clang:-gdwarf-4"]] {
        assert!(!refused("clang-cl", &flags), "{flags:?}");
    }
    assert!(!refused("clang", &cc1));
    assert!(!refused("clang-cl", &["-clang:-MD", "-clang:-MFx.d"]));
}
