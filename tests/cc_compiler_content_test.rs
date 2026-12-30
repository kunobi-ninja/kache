//! A driver or compiler pass can change code generation without a new version.
#![cfg(unix)]

use kache_fs::testutil::write_executable;
use std::{fs, path::Path, process::Command};
#[allow(dead_code)]
mod common;

#[test]
fn same_version_driver_replacement_must_not_restore_previous_codegen() {
    let cc = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join("cc"))
        .find(|p| p.is_absolute() && kache_shims::is_executable_file(p))
        .expect("a C compiler on PATH");
    let cc = cc.display();
    let bin = env!("CARGO_BIN_EXE_kache");
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    for mode in [
        "c",
        "cpp",
        "link",
        "linker",
        "default-c",
        "default-cpp",
        "gcc",
        "apple",
        "same",
        "unreadable",
        "missing",
        "none",
        "race",
    ] {
        for via_path in [false, true] {
            if (via_path
                && matches!(
                    mode,
                    "gcc" | "apple" | "linker" | "missing" | "unreadable" | "race" | "none"
                ))
                || (!via_path && mode == "same")
            {
                continue;
            }
            let case = format!("{mode}-{via_path}");
            let dir = root.join(&case);
            let cache = dir.join("cache");
            let guard = common::DaemonGuard::new(bin, &cache);
            let a = dir.join("a");
            let b = if via_path { dir.join("b") } else { a.clone() };
            fs::create_dir_all(&a).unwrap();
            fs::create_dir_all(&b).unwrap();
            let (source, name) = if mode.ends_with("cpp") {
                ("unit.cpp", "clang++")
            } else if mode == "gcc" {
                ("unit.c", "gcc")
            } else {
                ("unit.c", "clang")
            };
            fs::write(
                dir.join(source),
                "int main(void) { return (char)255 < 0 ? 11 : 22; }\n",
            )
            .unwrap();
            let link = matches!(mode, "link" | "linker");
            let tool = dir.join(match mode {
                "gcc" => "cc1",
                "linker" => "ld",
                _ => "real-clang",
            });
            let install = |folder: &Path, sign: &str| {
                let driver = folder.join(name);
                let pass = matches!(mode, "gcc" | "apple" | "race" | "linker");
                let tool_path = tool.display();
                let generate = format!(r#"exec "{cc}" -f{sign}-char "$@""#);
                if pass {
                    let swap = if mode == "race" && sign == "signed" {
                        r#"if [ -f next ]; then mv next real-clang; fi"#
                    } else {
                        ""
                    };
                    write_executable(&tool, format!("#!/bin/sh\n{swap}\n{generate}\n"));
                    if mode == "race" {
                        write_executable(
                            &dir.join("next"),
                            format!("#!/bin/sh\nexec \"{cc}\" -funsigned-char \"$@\"\n"),
                        );
                    }
                    if driver.exists() {
                        return;
                    }
                }
                let program = match mode {
                    "missing" => dir.join("absent"),
                    "unreadable" => {
                        use std::os::unix::fs::PermissionsExt;
                        if !tool.exists() {
                            write_executable(&tool, "#!/bin/sh\n");
                            fs::set_permissions(&tool, fs::Permissions::from_mode(0o111)).unwrap();
                        }
                        tool.clone()
                    }
                    "link" => dir.join("ld"),
                    _ if pass => tool.clone(),
                    _ => Path::new("/bin/sh").to_owned(),
                };
                if mode == "link" {
                    write_executable(&program, "#!/bin/sh\n");
                }
                let plan = match mode {
                    "gcc" => format!(" {tool_path} -quiet {source} -o out.s"),
                    "link" | "linker" => format!(" \"{}\" \"-o\" \"out.exe\"", program.display()),
                    "none" => String::new(),
                    _ => format!(
                        " \"{}\" \"-cc1\" \"-emit-obj\" \"-o\" \"out\" \"{source}\"",
                        program.display()
                    ),
                };
                let version = match mode {
                    "gcc" => "gcc version 12.1",
                    "apple" => "Apple clang version 17.0.0",
                    _ => "clang version 19.0.0",
                };
                let codegen = if pass {
                    format!(r#"exec "{tool_path}" "$@""#)
                } else {
                    generate
                };
                write_executable(
                    &driver,
                    format!(
                        r#"#!/bin/sh
for arg do
  case "$arg" in
    -###) echo '{plan}' >&2; exit 0 ;;
    --version) echo '{version}'; exit 0 ;;
    -E) exec "{cc}" "$@" ;;
  esac
done
echo codegen >> calls
{codegen}
"#
                    ),
                );
            };
            let run = |folder: &Path, wrapped: bool, dest: &str| {
                let driver = folder.join(name);
                let mut cmd = if wrapped {
                    let mut c =
                        common::hermetic_command(bin, &cache, Some(&root.join("none.toml")));
                    c.arg(if via_path { Path::new(name) } else { &driver })
                        .env("KACHE_CACHE_CC_LINKS", "1")
                        .env("KACHE_DAEMON_PUBLISH", "0");
                    if !mode.starts_with("default") && mode != "race" {
                        c.env("KACHE_DEFERRED_DISCOVERY", "0");
                    }
                    c
                } else {
                    Command::new(driver)
                };
                cmd.current_dir(&dir)
                    .env("PATH", format!("{}:/usr/bin:/bin", folder.display()));
                if !link {
                    cmd.arg("-c");
                }
                let out = if link { "out.exe" } else { "out" };
                assert!(
                    cmd.args([source, "-o", out]).status().unwrap().success(),
                    "{case}"
                );
                fs::rename(dir.join(out), dir.join(dest)).unwrap();
                if link {
                    vec![
                        Command::new(dir.join(dest))
                            .status()
                            .unwrap()
                            .code()
                            .unwrap() as u8,
                    ]
                } else {
                    fs::read(dir.join(dest)).unwrap()
                }
            };
            install(&a, "signed");
            let old = run(&a, true, "old");
            if mode != "race" {
                assert_eq!(old, run(&a, true, "control"), "{case}");
                install(&b, if mode == "same" { "signed" } else { "unsigned" });
            }
            let got = run(&b, true, "got");
            let expected = run(&b, false, "expected");
            assert_eq!(old == expected, mode == "same", "{case}");
            assert_eq!(got, expected, "{case}");
            assert_eq!(run(&b, true, "warm"), expected, "{case}");
            drop(guard);
            let log = fs::read_to_string(cache.join("events.jsonl")).unwrap();
            let events: Vec<serde_json::Value> = log
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            if matches!(mode, "missing" | "unreadable") {
                if mode == "unreadable" && fs::File::open(&tool).is_ok() {
                    continue; // A privileged test user can read execute-only files.
                }
                assert!(log.contains(if mode == "missing" {
                    "cannot resolve dry-run tool"
                } else {
                    "cannot read real-clang tool"
                }));
                assert_eq!(
                    fs::read_to_string(dir.join("calls"))
                        .unwrap()
                        .lines()
                        .count(),
                    5
                );
            } else {
                assert_eq!(events.last().unwrap()["result"], "local_hit", "{case}");
                if mode == "race" {
                    assert_eq!(events[0]["store_output_blobs"], 0);
                    assert!(log.contains("changed during compilation"));
                    assert_eq!(events[1]["result"], "miss");
                } else {
                    assert_eq!(events[1]["result"], "local_hit", "{case}");
                    assert_eq!(
                        events[0]["cache_key"] == events[2]["cache_key"],
                        mode == "same",
                        "{case}"
                    );
                }
            }
        }
    }
}
