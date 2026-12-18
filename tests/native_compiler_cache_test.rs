//! Native clang-cl launchers must cache and delegate without a local engine.
#![cfg(any(unix, windows))]

#[allow(dead_code)]
mod common;

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn real_clang() -> Option<PathBuf> {
    let name = if cfg!(windows) {
        "clang-cl.exe"
    } else {
        "clang"
    };
    let mut directories = Vec::new();
    // /usr/bin/clang dispatches by argv[0]; its clang-cl symlink would ask
    // Xcode for a tool named clang-cl instead of starting the Clang driver.
    #[cfg(target_os = "macos")]
    if let Ok(output) = Command::new("/usr/bin/xcrun")
        .args(["--find", "clang"])
        .output()
        && output.status.success()
        && let Ok(path) = String::from_utf8(output.stdout)
        && let Some(parent) = Path::new(path.trim()).parent()
    {
        directories.push(parent.to_owned());
    }
    directories.extend(
        std::env::var_os("PATH")
            .map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
            .unwrap_or_default(),
    );
    if cfg!(windows) {
        if let Some(program_files) = std::env::var_os("ProgramFiles") {
            directories.push(PathBuf::from(program_files).join("LLVM/bin"));
        }
    } else {
        directories.push(PathBuf::from("/usr/bin"));
    }
    directories.into_iter().find_map(|directory| {
        let candidate = directory.join(name);
        if !kache_shims::is_executable_file(&candidate) {
            return None;
        }
        let real = candidate.canonicalize().ok()?;
        (!kache_shims::farm::is_kache_binary(&real)).then_some(real)
    })
}

fn command(program: impl AsRef<OsStr>, root: &Path, path: &OsStr) -> Command {
    let mut command = Command::new(program);
    command.env_clear();
    for name in ["SYSTEMROOT", "WINDIR", "COMSPEC"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    command
        .current_dir(root)
        .env("PATH", path)
        .env("HOME", root)
        .env("USERPROFILE", root)
        .env("TMPDIR", root)
        .env("TEMP", root)
        .env("TMP", root)
        .env("KACHE_CONFIG", root.join("config.toml"))
        .env("KACHE_HOST_CONFIG", "")
        .env("KACHE_CACHE_DIR", root.join("cache"))
        .env("KACHE_RUNTIME_DIR", root.parent().unwrap().join("run"));
    command
}

fn success(command: &mut Command) -> Output {
    let output = command.output().unwrap();
    assert!(output.status.success(), "{command:?}: {output:?}");
    output
}

struct FixtureDaemon<'a> {
    admin: &'a Path,
    root: &'a Path,
    path: &'a OsStr,
    runtime: &'a Path,
}

impl Drop for FixtureDaemon<'_> {
    fn drop(&mut self) {
        let mut stop = command(self.admin, self.root, self.path);
        common::stop_daemon(stop.args(["daemon", "stop"]), self.runtime);
    }
}

fn entries(root: &Path) -> Vec<(String, i64)> {
    let db = rusqlite::Connection::open_with_flags(
        root.join("cache/index.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    db.prepare("SELECT cache_key, hit_count FROM entries WHERE committed = 1 ORDER BY cache_key")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn age_entry(root: &Path, key: &str) {
    // Store::get throttles hit stamps; age the row instead of sleeping for it.
    let db = rusqlite::Connection::open(root.join("cache/index.db")).unwrap();
    db.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE entries SET last_accessed = datetime('now', '-1 hour') WHERE cache_key = ?1",
            [key],
        )
        .unwrap(),
        1
    );
}

#[test]
fn native_clang_cl_restores_objects_and_runs_through_a_warm_daemon() {
    let Some(compiler) = real_clang() else {
        assert!(std::env::var_os("CI").is_none(), "CI must provide Clang");
        eprintln!("skipping native clang-cl cache test: Clang unavailable");
        return;
    };
    let scratch = tempfile::tempdir().unwrap();
    let root = scratch.path().join("native cache with spaces 日本語");
    let install = root.join("install");
    let frontend_only = root.join("frontend-only");
    let toolchain = root.join("toolchain");
    for directory in [&install, &frontend_only, &toolchain] {
        std::fs::create_dir_all(directory).unwrap();
    }
    std::fs::write(
        root.join("config.toml"),
        "[cache]\ntrust_daemon_execution=true\nlocal_only=true\nnative_runtime_warmup=false\nauto_gc=false\nindex_auto_compact=false\nscheduler=false\ndaemon_publish=false\nprefetch_enabled=false\nmin_store_compile_ms=0\n",
    )
    .unwrap();
    let name = format!("kache-clang-cl{}", std::env::consts::EXE_SUFFIX);
    let launcher = install.join(&name);
    let daemon_launcher = frontend_only.join(&name);
    for target in [&launcher, &daemon_launcher] {
        std::fs::copy(env!("CARGO_BIN_EXE_kache-clang-cl"), target).unwrap();
    }
    std::fs::copy(
        env!("CARGO_BIN_EXE_kache-engine"),
        install.join(format!("kache-engine{}", std::env::consts::EXE_SUFFIX)),
    )
    .unwrap();
    std::fs::copy(
        env!("CARGO_BIN_EXE_kache"),
        install.join(format!("kache{}", std::env::consts::EXE_SUFFIX)),
    )
    .unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&compiler, toolchain.join("clang-cl")).unwrap();
    let path = std::env::join_paths([toolchain.as_path(), compiler.parent().unwrap()]).unwrap();
    // Keep the socket below Unix pathname limits while installation paths
    // still exercise spaces and Unicode.
    let runtime = scratch.path().join("run");
    let admin = install.join(format!("kache{}", std::env::consts::EXE_SUFFIX));
    let daemon = FixtureDaemon {
        admin: &admin,
        root: &root,
        path: &path,
        runtime: &runtime,
    };
    let source = root.join("native-cache.c");
    let object = root.join("native-cache.obj");
    std::fs::write(&source, "int native_cache_answer(void) { return 42; }\n").unwrap();
    common::settle_writes(&[&root]);
    let compile = |program: &Path| {
        let mut command = command(program, &root, &path);
        command.args([
            "--driver-mode=cl",
            "/nologo",
            "/c",
            "native-cache.c",
            "/Fonative-cache.obj",
        ]);
        command
    };
    success(command(&admin, &root, &path).args(["daemon", "start"]));
    let status = success(command(&admin, &root, &path).args(["daemon", "status", "--json"]));
    let status: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status["daemon_running"], true, "{status}");
    eprintln!("native clang-cl daemon status: {status}");
    success(&mut compile(&launcher));
    let expected = std::fs::read(&object).unwrap();
    assert!(!expected.is_empty());
    let cold = entries(&root);
    assert_eq!(cold.len(), 1, "{cold:?}");
    assert_eq!(cold[0].1, 0, "cold compilation must store a new entry");
    let key = &cold[0].0;
    for (program, hits) in [(&launcher, 1_i64), (&daemon_launcher, 2)] {
        std::fs::remove_file(&object).unwrap();
        age_entry(&root, key);
        if program == &daemon_launcher {
            assert!(kache_shims::engine_for(program).is_err());
        }
        success(&mut compile(program));
        assert_eq!(std::fs::read(&object).unwrap(), expected);
        assert_eq!(entries(&root), [(key.clone(), hits)]);
    }
    // A new miss must also execute through the frontend with no engine beside it.
    std::fs::write(&source, "int native_cache_answer(void) { return 43; }\n").unwrap();
    std::fs::remove_file(&object).unwrap();
    common::settle_writes(&[&source]);
    success(&mut compile(&daemon_launcher));
    assert_ne!(std::fs::read(&object).unwrap(), expected);
    assert_eq!(entries(&root).len(), 2);
    drop(daemon);
    common::wait_for_daemon_exit(&runtime, std::time::Duration::from_secs(5)).unwrap();
    let events = std::fs::read_to_string(runtime.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|event| event.get("result").is_some())
        .collect::<Vec<_>>();
    assert_eq!(
        events
            .iter()
            .map(|event| event["result"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["miss", "local_hit", "local_hit", "miss"],
        "{events:#?}"
    );
    assert_eq!(events[0]["cache_key"], *key);
    assert_ne!(events[3]["cache_key"], *key);
}

#[cfg(unix)]
#[test]
fn clang_cl_alias_compiles_through_the_clang_shim_and_daemon() {
    let Some(compiler) = real_clang() else {
        assert!(std::env::var_os("CI").is_none(), "CI must provide Clang");
        return;
    };
    let scratch = tempfile::tempdir().unwrap();
    let root = scratch.path().join("project");
    let shims = root.join("shims");
    let toolchain = root.join("toolchain");
    for directory in [&shims, &toolchain] {
        std::fs::create_dir_all(directory).unwrap();
    }
    std::fs::write(
        root.join("config.toml"),
        "[cache]\ntrust_daemon_execution=true\nlocal_only=true\nmin_store_compile_ms=0\ndaemon_publish=false\n",
    )
    .unwrap();
    let admin = Path::new(env!("CARGO_BIN_EXE_kache"));
    let runtime = scratch.path().join("run");
    let alias = root.join("clang-cl");
    std::os::unix::fs::symlink("shims/clang", &alias).unwrap();
    std::os::unix::fs::symlink(admin, shims.join("clang")).unwrap();
    std::os::unix::fs::symlink(compiler, toolchain.join("clang")).unwrap();
    let path = std::env::join_paths([&shims, &toolchain]).unwrap();
    let daemon = FixtureDaemon {
        admin,
        root: &root,
        path: &path,
        runtime: &runtime,
    };
    std::fs::write(root.join("unit.c"), "int answer(void) { return 42; }\n").unwrap();
    common::settle_writes(&[&root]);
    success(command(admin, &root, &path).args(["daemon", "start"]));
    success(command(&alias, &root, &path).args(["/c", "unit.c", "/Founit.obj"]));
    // Clang's Windows x86-64 and ARM64 COFF IDs. GNU-mode Clang on the
    // same host would produce an ELF or Mach-O file instead.
    let object = std::fs::read(root.join("unit.obj")).unwrap();
    assert!(
        matches!(&object[..2], [0x64, 0x86] | [0x64, 0xaa]),
        "expected an x86-64 or ARM64 COFF object"
    );
    drop(daemon);
}

/// A project whose `unit.c` builds under `-winsysroot vs`, with one version
/// of the tools and one SDK installed there.
#[cfg(unix)]
fn toolchain_root_project(scratch: &Path) -> PathBuf {
    let root = scratch.join("project");
    install_header(
        &root,
        "VC/Tools/MSVC/14.40/include/tools.h",
        "#define TOOLS 1440\n",
    );
    install_header(
        &root,
        "Windows Kits/10/Include/10.0.1.0/ucrt/sdk.h",
        "#define SDK 1\n",
    );
    std::fs::write(
        root.join("config.toml"),
        "[cache]\ntrust_daemon_execution=true\nlocal_only=true\nmin_store_compile_ms=0\ndaemon_publish=false\n",
    )
    .unwrap();
    std::fs::write(
        root.join("unit.c"),
        "#include <tools.h>\n#include <sdk.h>\nint tools = TOOLS;\nint sdk = SDK;\n",
    )
    .unwrap();
    common::settle_writes(&[&root]);
    root
}

#[cfg(unix)]
fn install_header(root: &Path, relative: &str, text: &str) {
    let path = root.join("vs").join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
    common::settle_writes(&[root]);
}

/// Compile `unit.c` under the root through kache. `/Brepro` leaves no
/// timestamp in the object, so equal objects mean equal inputs.
#[cfg(unix)]
fn compile_under_toolchain_root(compiler: &Path, root: &Path, path: &OsStr) -> Output {
    let _ = std::fs::remove_file(root.join("unit.obj"));
    command(env!("CARGO_BIN_EXE_kache"), root, path)
        .arg(compiler)
        .args([
            "--driver-mode=cl",
            "--target=x86_64-pc-windows-msvc",
            "-fms-compatibility-version=19.40",
            "/Brepro",
            "-winsysroot",
            "vs",
            "/c",
            "unit.c",
            "/Founit.obj",
        ])
        .output()
        .unwrap()
}

/// How each compile ended, in order, once the daemon has written its log.
#[cfg(unix)]
fn compile_results(runtime: &Path) -> Vec<String> {
    common::wait_for_daemon_exit(runtime, std::time::Duration::from_secs(5)).unwrap();
    std::fs::read_to_string(runtime.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter_map(|event| Some(event.get("result")?.as_str()?.to_owned()))
        .collect()
}

/// Under a `/winsysroot` the driver takes the newest tools and SDK it finds.
/// What is installed there can change with the command line, the compiler and
/// every file an earlier compile read left as they were.
#[cfg(unix)]
#[test]
fn a_toolchain_root_is_resolved_again_for_every_compile() {
    let Some(compiler) = real_clang() else {
        assert!(std::env::var_os("CI").is_none(), "CI must provide Clang");
        return;
    };
    let scratch = tempfile::tempdir().unwrap();
    let root = toolchain_root_project(scratch.path());
    let admin = Path::new(env!("CARGO_BIN_EXE_kache"));
    let runtime = scratch.path().join("run");
    let path = std::env::join_paths([compiler.parent().unwrap()]).unwrap();
    let daemon = FixtureDaemon {
        admin,
        root: &root,
        path: &path,
        runtime: &runtime,
    };
    success(command(admin, &root, &path).args(["daemon", "start"]));
    let object = root.join("unit.obj");
    let built = || {
        let output = compile_under_toolchain_root(&compiler, &root, &path);
        assert!(output.status.success(), "{output:?}");
        std::fs::read(&object).unwrap()
    };
    let first = built();
    assert_eq!(built(), first);

    // A newer version beside the old one, whose files stay as they were.
    install_header(
        &root,
        "VC/Tools/MSVC/14.51/include/tools.h",
        "#define TOOLS 1451\n",
    );
    let newer = built();
    assert!(newer != first, "the object must come from the newer tools");
    assert_eq!(built(), newer);

    // An empty newer kit hides the SDK. The compiler fails, so must the cache.
    std::fs::create_dir(root.join("vs/Windows Kits/11")).unwrap();
    let hidden = compile_under_toolchain_root(&compiler, &root, &path);
    assert!(!hidden.status.success(), "{hidden:?}");
    assert!(!object.exists());

    // With the kit gone the entry answers again, and so does the first one
    // once the newer tools are gone too.
    std::fs::remove_dir(root.join("vs/Windows Kits/11")).unwrap();
    assert_eq!(built(), newer);
    std::fs::remove_dir_all(root.join("vs/VC/Tools/MSVC/14.51")).unwrap();
    assert_eq!(built(), first);
    assert_eq!(entries(&root).len(), 2);
    drop(daemon);
    assert_eq!(
        compile_results(&runtime),
        [
            "miss",
            "local_hit",
            "miss",
            "local_hit",
            "passthrough",
            "local_hit",
            "local_hit"
        ]
    );
}

/// The key asks the driver, then the compiler runs. Tools installed in
/// between give an object the key does not describe.
#[cfg(unix)]
#[test]
fn an_object_built_while_its_toolchain_root_changed_is_not_stored() {
    let Some(clang) = real_clang() else {
        assert!(std::env::var_os("CI").is_none(), "CI must provide Clang");
        return;
    };
    let scratch = tempfile::tempdir().unwrap();
    let root = toolchain_root_project(scratch.path());
    // The real compiler, except that once armed a compile installs newer
    // tools before it starts. Only a compile names its object and is not a
    // dry run.
    let bin = scratch.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let compiler = bin.join("clang");
    std::fs::write(
        &compiler,
        format!(
            r#"#!/bin/sh
compiles=
for arg do
    case "$arg" in
        '-###') compiles=; break ;;
        /Fo*) compiles=1 ;;
    esac
done
if [ -n "$compiles" ] && [ -e armed ]; then
    rm armed
    mkdir -p vs/VC/Tools/MSVC/14.51/include
    printf '#define TOOLS 1451\n' > vs/VC/Tools/MSVC/14.51/include/tools.h
fi
exec '{}' "$@"
"#,
            clang.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(
        &compiler,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    let admin = Path::new(env!("CARGO_BIN_EXE_kache"));
    let runtime = scratch.path().join("run");
    // The script needs `rm` and `mkdir`.
    let path = std::env::join_paths([
        clang.parent().unwrap(),
        Path::new("/usr/bin"),
        Path::new("/bin"),
    ])
    .unwrap();
    let daemon = FixtureDaemon {
        admin,
        root: &root,
        path: &path,
        runtime: &runtime,
    };
    success(command(admin, &root, &path).args(["daemon", "start"]));
    let built = || {
        let output = compile_under_toolchain_root(&compiler, &root, &path);
        assert!(output.status.success(), "{output:?}");
        std::fs::read(root.join("unit.obj")).unwrap()
    };
    std::fs::write(root.join("armed"), "").unwrap();
    let raced = built();
    assert!(!root.join("armed").exists(), "the compiler must have run");
    assert!(entries(&root).is_empty(), "{:?}", entries(&root));

    // The tools the key was taken under are the only ones again.
    std::fs::remove_dir_all(root.join("vs/VC/Tools/MSVC/14.51")).unwrap();
    let older = built();
    assert!(older != raced, "the raced object came from the newer tools");
    assert_eq!(built(), older);
    drop(daemon);
    assert_eq!(compile_results(&runtime), ["miss", "miss", "local_hit"]);
}
