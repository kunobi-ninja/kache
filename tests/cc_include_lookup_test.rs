//! A C/C++ hit must hold the object a compile would produce now, also when a
//! header no compile has read yet would be found first.

use std::path::{Path, PathBuf};
use std::process::Command;

#[allow(dead_code)]
mod common;
use common::{hermetic_command, isolated_config_path, kache_binary, settle_writes};

/// A checkout with its own cache.
struct Checkout {
    root: PathBuf,
    compiler: Vec<String>,
    env: Vec<(String, String)>,
    _daemon: common::DaemonGuard,
    _scratch: tempfile::TempDir,
}

/// What one build through Kache did.
struct Build {
    result: String,
    key: String,
    preprocessor_runs: u64,
    compiler_runs: u64,
    header: String,
}

impl Checkout {
    fn new(files: &[(&str, &str)]) -> Self {
        let scratch = tempfile::tempdir().unwrap();
        // The compilers see the working directory without symlinks.
        let root = if cfg!(unix) {
            scratch.path().canonicalize().unwrap()
        } else {
            scratch.path().to_path_buf()
        };
        let checkout = Self {
            _daemon: common::DaemonGuard::new(kache_binary(), root.join("cache")),
            compiler: vec![common::selected_cc_compiler()],
            env: Vec::new(),
            root,
            _scratch: scratch,
        };
        std::fs::create_dir_all(checkout.cache()).unwrap();
        for (path, content) in files {
            checkout.write(path, content);
        }
        checkout
    }

    fn cache(&self) -> PathBuf {
        self.root.join("cache")
    }

    fn path(&self, path: &str) -> PathBuf {
        self.root.join("w").join(path)
    }

    fn write(&self, path: &str, content: &str) {
        write(&self.path(path), content);
    }

    fn compile(&self, mut command: Command, front: &[String], cwd: &Path, args: &[&str]) -> String {
        let object = cwd.join("unit.o");
        let _ = std::fs::remove_file(&object);
        settle_writes(&[cwd]);
        let output = command
            .args(front)
            .args(args)
            .arg(if self.is_cl() { "/Founit.o" } else { "-o" })
            .args((!self.is_cl()).then_some("unit.o"))
            .current_dir(cwd)
            .envs(self.env.iter().map(|(name, value)| (name, value)))
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        header_in(&object)
    }

    fn is_cl(&self) -> bool {
        self.compiler.iter().any(|arg| arg == "--driver-mode=cl")
    }

    fn build(&self, args: &[&str]) -> Build {
        self.build_in(&self.path(""), args)
    }

    fn build_in(&self, cwd: &Path, args: &[&str]) -> Build {
        let cache = self.cache();
        let command = hermetic_command(kache_binary(), &cache, Some(&isolated_config_path(&cache)));
        let header = self.compile(command, &self.compiler, cwd, args);
        let events = std::fs::read_to_string(cache.join("events.jsonl")).unwrap();
        let event: serde_json::Value =
            serde_json::from_str(events.lines().next_back().unwrap()).unwrap();
        Build {
            result: event["result"].as_str().unwrap().to_owned(),
            key: event["cache_key"].as_str().unwrap_or_default().to_owned(),
            preprocessor_runs: event["preprocessor_runs"].as_u64().unwrap_or(0),
            compiler_runs: event["compiler_runs"].as_u64().unwrap_or(0),
            header,
        }
    }

    /// The header a compile without Kache uses.
    fn truth(&self, args: &[&str]) -> String {
        let command = Command::new(&self.compiler[0]);
        self.compile(command, &self.compiler[1..], &self.path(""), args)
    }
}

fn write(path: &Path, content: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

/// A header whose name ends up in the object.
fn named(name: &str) -> String {
    format!("const char who[] = \"WHO={name};\";\n")
}

fn header_in(object: &Path) -> String {
    let bytes = std::fs::read(object).unwrap();
    let text = String::from_utf8_lossy(&bytes);
    let (_, rest) = text.split_once("WHO=").expect("the object names a header");
    rest.split_once(';').unwrap().0.to_owned()
}

/// Build twice, let `appear` change what an include finds, and expect the
/// object a direct compile gives, now and on the hit after it. Returns what
/// Kache served instead.
fn served_stale(
    name: &str,
    checkout: &Checkout,
    args: &[&str],
    appear: impl FnOnce(&Checkout),
) -> Option<String> {
    assert_eq!(checkout.build(args).header, "old", "{name}: first build");
    let hit = checkout.build(args);
    assert_eq!(hit.result, "local_hit", "{name}: unchanged tree");
    assert_eq!(hit.header, "old", "{name}: unchanged tree");
    appear(checkout);
    assert_eq!(checkout.truth(args), "new", "{name}: direct compile");
    let changed = checkout.build(args);
    let again = checkout.build(args);
    if changed.header != "new" || again.header != "new" {
        return Some(format!(
            "{name}: {} on a {}",
            changed.header, changed.result
        ));
    }
    assert_eq!(again.result, "local_hit", "{name}: rebuilt");
    assert_eq!(again.preprocessor_runs, 0, "{name}: rebuilt");
    None
}

/// One redirect: the files, the arguments, the header that appears, and the
/// names the object holds before and after.
type Redirect<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a [&'a str], &'a str);

#[test]
fn a_header_that_would_be_found_first_is_compiled() {
    let old = named("old");
    let old = old.as_str();
    // No `-I` flags side by side: the order check would list them all.
    let redirects: &[Redirect] = &[
        (
            "include_next",
            &[
                ("unit.c", "#include <m.h>\n"),
                ("a/m.h", "#include_next <m.h>\n"),
                ("b/b.h", ""),
                ("c/m.h", old),
            ],
            &["-Ia", "-DA", "-Ib", "-DB", "-Ic", "-c", "unit.c"],
            "b/m.h",
        ),
        (
            "nested system header",
            &[
                ("unit.c", "#include <sys/x.h>\n"),
                ("a/a.h", ""),
                ("s/sys/x.h", old),
            ],
            &["-Ia", "-isystem", "s", "-c", "unit.c"],
            "a/sys/x.h",
        ),
        (
            "beside a quoted include",
            &[
                ("unit.c", "#include <lib/w.h>\n"),
                ("a/lib/w.h", "#include \"x.h\"\n"),
                ("c/x.h", old),
            ],
            &["-Ia", "-DA", "-Ic", "-c", "unit.c"],
            "a/lib/x.h",
        ),
        (
            "through a parent directory",
            &[
                ("unit.c", "#include <lib/w.h>\n"),
                ("a/lib/w.h", "#include \"../inc/x.h\"\n"),
                ("c/d/d.h", ""),
                ("c/inc/x.h", old),
            ],
            &["-Ia", "-DA", "-Ic/d", "-c", "unit.c"],
            "a/inc/x.h",
        ),
        (
            "behind an unread file beside the source",
            &[
                ("src/unit.c", "#include <x.h>\n"),
                ("src/x.h", "#error unread\n"),
                ("a/a.h", ""),
                ("s/x.h", old),
            ],
            &["-Ia", "-isystem", "s", "-c", "src/unit.c"],
            "a/x.h",
        ),
        (
            "forced include",
            &[("src/unit.c", "int unit;\n"), ("c/x.h", old)],
            &["-Ic", "-include", "x.h", "-c", "src/unit.c"],
            "x.h",
        ),
        (
            "earlier -isystem",
            &[
                ("unit.c", "#include <x.h>\n"),
                ("s/s.h", ""),
                ("t/x.h", old),
            ],
            &["-isystem", "s", "-isystem", "t", "-c", "unit.c"],
            "s/x.h",
        ),
        (
            "earlier -idirafter",
            &[
                ("unit.c", "#include <x.h>\n"),
                ("s/s.h", ""),
                ("t/x.h", old),
            ],
            &["-idirafter", "s", "-idirafter", "t", "-c", "unit.c"],
            "s/x.h",
        ),
        // The compiler drops an `-I` directory that is a system one too, so
        // `c` is searched before `t`.
        (
            "an -I directory repeated as -isystem",
            &[
                ("unit.c", "#include <x.h>\n"),
                ("c/c.h", ""),
                ("t/x.h", old),
            ],
            &["-It", "-DA", "-Ic", "-isystem", "t", "-c", "unit.c"],
            "c/x.h",
        ),
        (
            "computed include",
            &[
                ("unit.c", "#include <m.h>\n"),
                ("a/m.h", "#define H <sys/o.h>\n#include_next H\n"),
                ("b/b.h", ""),
                ("s/sys/o.h", old),
            ],
            &["-Ia", "-DA", "-Ib", "-isystem", "s", "-c", "unit.c"],
            "b/sys/o.h",
        ),
    ];
    let mut stale = Vec::new();
    for (name, files, args, appears) in redirects {
        let checkout = Checkout::new(files);
        stale.extend(served_stale(name, &checkout, args, |checkout| {
            checkout.write(appears, &named("new"));
        }));
    }
    assert!(stale.is_empty(), "{stale:#?}");
}

#[cfg(unix)]
#[test]
fn a_dangling_link_gaining_its_target_is_compiled() {
    let checkout = Checkout::new(&[
        ("unit.c", "#include <lib/w.h>\n"),
        ("a/lib/w.h", "#include \"x.h\"\n"),
        ("c/x.h", &named("old")),
    ]);
    std::os::unix::fs::symlink("../../later/x.h", checkout.path("a/lib/x.h")).unwrap();
    let args = ["-Ia", "-DA", "-Ic", "-c", "unit.c"];
    let stale = served_stale("dangling link", &checkout, &args, |c| {
        c.write("later/x.h", &named("new"));
    });
    assert_eq!(stale, None);
}

#[test]
fn a_directory_replaced_by_a_header_is_compiled() {
    let checkout = Checkout::new(&[
        ("unit.c", "#include <x.h>\n"),
        ("a/x.h/keep", ""),
        ("c/x.h", &named("old")),
    ]);
    let args = ["-Ia", "-DA", "-Ic", "-c", "unit.c"];
    let stale = served_stale("directory", &checkout, &args, |c| {
        std::fs::remove_dir_all(c.path("a/x.h")).unwrap();
        c.write("a/x.h", &named("new"));
    });
    assert_eq!(stale, None);
}

/// MSVC looks for a quoted include beside every file still being included.
#[test]
fn clang_cl_finds_a_header_beside_an_includer_of_the_includer() {
    let Some(clang) = clang_for_windows() else {
        eprintln!("skipping: no clang that targets Windows");
        return;
    };
    let old = named("old");
    let files = [
        ("unit.c", "#include <lib/w.h>\n"),
        ("a/lib/w.h", "#include \"sub/y.h\"\n"),
        ("a/lib/sub/y.h", "#include \"x.h\"\n"),
        ("c/x.h", old.as_str()),
    ];
    let mut stale = Vec::new();
    for appears in ["a/lib/sub/x.h", "a/lib/x.h"] {
        let mut checkout = Checkout::new(&files);
        checkout.compiler = vec![clang.clone(), "--driver-mode=cl".to_owned()];
        let args = [
            "--target=x86_64-pc-windows-msvc",
            "-Ia",
            "-Ic",
            "/c",
            "unit.c",
        ];
        stale.extend(served_stale(appears, &checkout, &args, |c| {
            c.write(appears, &named("new"));
        }));
    }
    assert!(stale.is_empty(), "{stale:#?}");
}

fn clang_for_windows() -> Option<String> {
    let scratch = tempfile::tempdir().unwrap();
    write(&scratch.path().join("unit.c"), "int unit;\n");
    let clang = if cfg!(target_os = "macos") {
        "/usr/bin/clang"
    } else {
        "clang"
    };
    let compiles = Command::new(clang)
        .args(["--driver-mode=cl", "--target=x86_64-pc-windows-msvc"])
        .args(["/c", "unit.c", "/Founit.o"])
        .current_dir(scratch.path())
        .output()
        .is_ok_and(|output| output.status.success());
    compiles.then(|| clang.to_owned())
}

/// A `cc` that writes `during` once, right after the run `when` selects.
#[cfg(unix)]
fn compiler_that_adds_a_header(checkout: &mut Checkout, when: &str, during: &str) {
    let program = checkout.root.join("bin/cc");
    std::fs::create_dir_all(program.parent().unwrap()).unwrap();
    checkout.write("pending", &named("new"));
    kache_fs::testutil::write_executable(
        &program,
        format!(
            "#!/bin/sh\n{} \"$@\"\nstatus=$?\ncase \" $* \" in *' -### '*) ;; *' {when} '*)\n\
             [ -f pending ] && mkdir -p \"$(dirname {during})\" && mv pending {during} && touch {during};;\n\
             esac\nexit $status\n",
            common::selected_cc_compiler(),
        ),
    );
    checkout.compiler = vec![program.to_string_lossy().into_owned()];
}

/// The compiler read `c/x.h`; the header that hides it was there by the time
/// Kache looked at what the compile read.
#[cfg(unix)]
#[test]
fn a_header_created_during_the_first_compile_is_not_missed() {
    let old = named("old");
    for (files, args, during) in [
        (
            vec![
                ("unit.c", "#include <lib/w.h>\n"),
                ("a/lib/w.h", "#include \"x.h\"\n"),
                ("c/x.h", old.as_str()),
            ],
            vec!["-Ia", "-DA", "-Ic", "-c", "unit.c"],
            "a/lib/x.h",
        ),
        (
            vec![
                ("unit.c", "#include <x.h>\n"),
                ("a/a.h", ""),
                ("c/x.h", old.as_str()),
            ],
            vec!["-Ia", "-DA", "-Ic", "-c", "unit.c"],
            "a/x.h",
        ),
        (
            vec![
                ("unit.c", "#include <m.h>\n"),
                ("a/m.h", "#include_next <m.h>\n"),
                ("b/b.h", ""),
                ("c/m.h", old.as_str()),
            ],
            vec!["-Ia", "-DA", "-Ib", "-DB", "-Ic", "-c", "unit.c"],
            "b/m.h",
        ),
    ] {
        let mut checkout = Checkout::new(&files);
        compiler_that_adds_a_header(&mut checkout, "-c", during);
        let first = checkout.build(&args);
        assert_eq!(first.header, "old", "{during}: read before it appeared");
        for build in 0..2 {
            assert_eq!(checkout.build(&args).header, "new", "{during}: {build}");
        }
        std::fs::remove_file(checkout.path(during)).unwrap();
        assert_eq!(checkout.build(&args).header, "old", "{during}: removed");
        assert_eq!(first.preprocessor_runs, 1, "{during}: checked once");
    }
}

/// A header that appears during the first compile, but that no branch
/// includes, costs the check and nothing more.
#[cfg(unix)]
#[test]
fn an_unread_header_created_during_the_first_compile_is_harmless() {
    let mut checkout = Checkout::new(&[
        (
            "unit.c",
            "#ifdef NO\n#include \"no.h\"\n#endif\n#include <x.h>\n",
        ),
        ("c/x.h", &named("old")),
    ]);
    compiler_that_adds_a_header(&mut checkout, "-c", "no.h");
    let args = ["-Ic", "-c", "unit.c"];
    let first = checkout.build(&args);
    assert_eq!(
        (first.result.as_str(), first.preprocessor_runs),
        ("miss", 1)
    );
    let second = checkout.build(&args);
    assert_eq!(second.result, "local_hit");
    assert_eq!((second.key, second.preprocessor_runs), (first.key, 0));
}

/// A store from the previous release has no proofs: its entries are found
/// after one preprocessor run a unit, and nothing is compiled again.
#[test]
fn a_memo_without_a_proof_is_asked_about_once() {
    let checkout = Checkout::new(&[("unit.c", "#include <x.h>\n"), ("c/x.h", &named("old"))]);
    let args = ["-Ic", "-c", "unit.c"];
    let first = checkout.build(&args);
    assert_eq!(first.result, "miss");
    let memos = "UPDATE cc_preprocess_memos SET lookups = NULL";
    let drop_column = "ALTER TABLE cc_preprocess_memos DROP COLUMN lookups";
    for damage in [memos, drop_column] {
        rusqlite::Connection::open(checkout.cache().join("index.db"))
            .unwrap()
            .execute_batch(damage)
            .unwrap();
        for preprocessor_runs in [1, 0] {
            let build = checkout.build(&args);
            assert_eq!(build.result, "local_hit", "{damage}");
            assert_eq!(build.key, first.key, "{damage}");
            assert_eq!(build.compiler_runs, 0, "{damage}");
            assert_eq!(build.preprocessor_runs, preprocessor_runs, "{damage}");
        }
    }
}

/// The preprocessor read `c/x.h` for the key, then the compile found the new
/// header. That object must not answer for the tree without it.
#[cfg(unix)]
#[test]
fn a_header_created_between_the_key_and_the_compile_is_not_stored_under_the_key() {
    let mut checkout = Checkout::new(&[
        ("unit.c", "#include <lib/w.h>\n"),
        ("a/lib/w.h", "#include \"x.h\"\n"),
        ("c/x.h", &named("old")),
    ]);
    checkout.env = vec![("KACHE_DEFERRED_DISCOVERY".into(), "0".into())];
    compiler_that_adds_a_header(&mut checkout, "-E", "a/lib/x.h");
    let args = ["-Ia", "-DA", "-Ic", "-c", "unit.c"];
    assert_eq!(checkout.build(&args).header, "new");
    assert_eq!(checkout.build(&args).header, "new");
    std::fs::remove_file(checkout.path("a/lib/x.h")).unwrap();
    assert_eq!(checkout.build(&args).header, "old");
}

/// The header the untaken branch names was never read, so its arrival costs
/// one preprocessor run and changes nothing else.
#[test]
fn an_unread_header_appearing_keeps_the_key() {
    let checkout = Checkout::new(&[
        (
            "src/unit.c",
            "#ifdef NO\n#include \"no.h\"\n#endif\n#include <x.h>\n",
        ),
        ("c/x.h", &named("old")),
    ]);
    let args = ["-Ic", "-c", "src/unit.c"];
    let first = checkout.build(&args);
    assert_eq!(first.preprocessor_runs, 0, "keyed from the compile");
    assert_eq!(checkout.build(&args).result, "local_hit");
    checkout.write("src/no.h", "#error unread\n");
    for preprocessor_runs in [1, 0] {
        let build = checkout.build(&args);
        assert_eq!(build.key, first.key);
        assert_eq!(build.result, "local_hit");
        assert_eq!(build.compiler_runs, 0);
        assert_eq!(build.preprocessor_runs, preprocessor_runs);
    }
}

/// A redirect and its removal find the entry stored before it.
#[test]
fn removing_the_header_finds_the_earlier_entry() {
    let checkout = Checkout::new(&[
        ("unit.c", "#include <sys/x.h>\n"),
        ("a/a.h", ""),
        ("s/sys/x.h", &named("old")),
    ]);
    let args = ["-Ia", "-isystem", "s", "-c", "unit.c"];
    let first = checkout.build(&args);
    checkout.write("a/sys/x.h", &named("new"));
    let redirected = checkout.build(&args);
    assert_ne!(redirected.key, first.key);
    std::fs::remove_dir_all(checkout.path("a/sys")).unwrap();
    let restored = checkout.build(&args);
    assert_eq!(restored.key, first.key);
    assert_eq!(restored.result, "local_hit");
    assert_eq!(restored.header, "old");
}

/// Objects built in the source tree change its directories all the time.
#[test]
fn an_object_written_beside_the_sources_keeps_the_memo() {
    let checkout = Checkout::new(&[
        (
            "lib/deep/unit.c",
            "#include \"../x.h\"\n#include \"local.h\"\n\
             #ifdef NO\n#include \"../../no.h\"\n#endif\n",
        ),
        ("no.h", "#error unread\n"),
        ("lib/deep/local.h", ""),
        ("lib/x.h", &named("old")),
        ("c/local.h", "#error unread\n"),
    ]);
    let args = ["-Ic", "-c", "lib/deep/unit.c"];
    let first = checkout.build(&args);
    assert_eq!(first.result, "miss");
    assert_eq!(first.preprocessor_runs, 0, "its own object, too");
    for object in ["lib/deep/other.o", "lib/other.o"] {
        checkout.write(object, "");
        let build = checkout.build(&args);
        assert_eq!(build.result, "local_hit");
        assert_eq!(build.preprocessor_runs, 0);
    }
}

#[test]
fn a_second_checkout_shares_the_memo_and_the_entry() {
    let shared = named("old");
    for (name, files, include) in [
        (
            "untaken quoted include",
            vec![
                (
                    "s/lib/w.h",
                    "#ifdef LOCAL\n#include \"config.h\"\n#else\n#include <config.h>\n#endif\n",
                ),
                ("s/lib/config.h", "#error unread\n"),
                ("s/config.h", shared.as_str()),
            ],
            "s",
        ),
        (
            "parent directory",
            vec![
                ("s/lib/w.h", "#include \"../y/y.h\"\n#include <config.h>\n"),
                ("s/y/y.h", ""),
                ("s/lib/config.h", "#error unread\n"),
                ("s/config.h", shared.as_str()),
            ],
            "s",
        ),
    ] {
        let checkout = Checkout::new(&[]);
        let mut keys = Vec::new();
        for (root, result) in [("one", "miss"), ("two", "local_hit")] {
            let root = checkout.path(root);
            std::fs::create_dir_all(root.join(".git")).unwrap();
            write(&root.join("src/unit.c"), "#include <lib/w.h>\n");
            for (path, content) in &files {
                write(&root.join(path), content);
            }
            let include = root.join(include).to_string_lossy().into_owned();
            let args = ["-isystem", include.as_str(), "-c", "src/unit.c"];
            let build = checkout.build_in(&root, &args);
            assert_eq!(build.result, result, "{name}");
            assert_eq!(build.preprocessor_runs, 0, "{name}");
            keys.push(build.key);
        }
        assert_eq!(keys[0], keys[1], "{name}");
    }
}

/// Eighty headers, each including the next one through its parent directory.
#[test]
fn a_long_chain_of_parent_includes_stays_cached() {
    let mut files = vec![("unit.c".to_owned(), "#include <m0/h.h>\n".to_owned())];
    for step in 0..79 {
        files.push((
            format!("inc/m{step}/h.h"),
            format!("#include \"../m{}/h.h\"\n", step + 1),
        ));
    }
    files.push(("inc/m79/h.h".to_owned(), named("old")));
    let files = files
        .iter()
        .map(|(path, content)| (path.as_str(), content.as_str()))
        .collect::<Vec<_>>();
    let checkout = Checkout::new(&files);
    let args = ["-Iinc", "-c", "unit.c"];
    assert_eq!(checkout.build(&args).result, "miss");
    let hit = checkout.build(&args);
    assert_eq!(hit.result, "local_hit");
    assert_eq!(hit.preprocessor_runs, 0);
}
