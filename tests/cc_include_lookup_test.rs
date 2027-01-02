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
    /// Let the daemon store a compile, and write its event, after the build.
    daemon_publishes: bool,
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
            daemon_publishes: false,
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

    fn log_path(&self) -> PathBuf {
        self.root.join("kache-debug.log")
    }

    /// What Kache and its daemon logged so far, to say why a memo was refused.
    fn log(&self) -> String {
        let bytes = std::fs::read(self.log_path()).unwrap_or_default();
        String::from_utf8_lossy(&bytes).into_owned()
    }

    fn path(&self, path: &str) -> PathBuf {
        self.root.join("w").join(path)
    }

    fn write(&self, path: &str, content: &str) {
        write(&self.path(path), content);
    }

    /// The header the object names, and what the compile wrote to stderr.
    fn compile(
        &self,
        mut command: Command,
        front: &[String],
        cwd: &Path,
        args: &[&str],
    ) -> (String, String) {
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
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        (header_in(&object), stderr)
    }

    /// Stops once it has stored what it accepted.
    fn stop_daemon(&self) {
        drop(common::DaemonGuard::new(kache_binary(), self.cache()));
    }

    fn is_cl(&self) -> bool {
        self.compiler.iter().any(|arg| arg == "--driver-mode=cl")
    }

    fn build(&self, args: &[&str]) -> Build {
        self.build_in(&self.path(""), args)
    }

    fn build_in(&self, cwd: &Path, args: &[&str]) -> Build {
        let cache = self.cache();
        // The client would let the daemon compile; its engine, told that the
        // daemon handed the compile back, does it and offers up the result.
        let program = match self.daemon_publishes {
            true => kache_binary().with_file_name("kache-engine"),
            false => kache_binary(),
        };
        let mut command = hermetic_command(program, &cache, Some(&isolated_config_path(&cache)));
        command
            // When the daemon is slow to start, the wrapper compiles itself
            // and hands the store and the event to the daemon, which can write
            // the event after the wrapper exits.
            .env(
                "KACHE_DAEMON_PUBLISH",
                if self.daemon_publishes { "1" } else { "0" },
            )
            .env("KACHE_LOG_FILE", "kache=debug")
            .env("KACHE_LOG_FILE_PATH", self.log_path());
        let (header, stderr) = self.compile(command, &self.compiler, cwd, args);
        if self.daemon_publishes {
            self.stop_daemon();
        }
        let events = std::fs::read_to_string(cache.join("events.jsonl")).unwrap_or_else(|error| {
            panic!(
                "{args:?}: no event log after the build: {error}\nstderr:\n{stderr}\nlog:\n{}",
                self.log()
            )
        });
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

    /// Whether every dependency the compiler lists for a unit in `root` is
    /// spelled below it. With glibc, GCC reads its `stdc-predef.h` before any
    /// unit.
    fn dependencies_name(&self, root: &Path, args: &[&str]) -> bool {
        let deps = root.join("unit.d");
        let output = Command::new(&self.compiler[0])
            .args(&self.compiler[1..])
            .args(args)
            .args(["-MD", "-MF", "unit.d", "-o", "deps.o"])
            .current_dir(root)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        let listed = std::fs::read_to_string(&deps).unwrap();
        std::fs::remove_file(deps).unwrap();
        std::fs::remove_file(root.join("deps.o")).unwrap();
        let root = root.to_str().unwrap();
        listed
            .split_whitespace()
            .filter(|word| word.ends_with(".h") && !word.ends_with("/stdc-predef.h"))
            .all(|header| header.starts_with(root))
    }

    /// The header a compile without Kache uses.
    fn truth(&self, args: &[&str]) -> String {
        let command = Command::new(&self.compiler[0]);
        self.compile(command, &self.compiler[1..], &self.path(""), args)
            .0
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

/// [`named`] for C++ too, where a constant stays in its unit otherwise.
#[cfg(unix)]
fn external(name: &str) -> String {
    format!(
        "#ifdef __cplusplus\nextern \"C\"\n#endif\nextern const char who[];\n{}",
        named(name)
    )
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
    assert_eq!(
        hit.preprocessor_runs,
        0,
        "{name}: unchanged tree\n{}",
        checkout.log()
    );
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
    assert_eq!(
        again.preprocessor_runs,
        0,
        "{name}: rebuilt\n{}",
        checkout.log()
    );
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
        (
            "computed include, with the header beside its includer",
            &[
                ("unit.c", "#include <m.h>\n"),
                ("c/m.h", "#define H <o.h>\n#include H\n"),
                ("c/o.h", old),
                ("b/b.h", ""),
            ],
            &["-isystem", "b", "-isystem", "c", "-c", "unit.c"],
            "b/o.h",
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
    checkout.write("pending/x.h", &named("new"));
    let script =
        format!("mkdir -p \"$(dirname {during})\" && mv pending/x.h {during} && touch {during}");
    compiler_that_runs(checkout, when, &script);
}

/// A `cc` that runs `script` once, right after the run `when` selects.
#[cfg(unix)]
fn compiler_that_runs(checkout: &mut Checkout, when: &str, script: &str) {
    let program = checkout.root.join("bin/cc");
    std::fs::create_dir_all(program.parent().unwrap()).unwrap();
    checkout.write("once", "");
    kache_fs::testutil::write_executable(
        &program,
        format!(
            "#!/bin/sh\n{} \"$@\"\nstatus=$?\ncase \" $* \" in *' -### '*) ;; *' {when} '*)\n\
             if [ -f once ]; then rm once; {{ {script}; }} || exit 9; fi;;\n\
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

/// A directory put in place during the first compile brings headers the
/// compiler did not see, all of them older than the compile.
#[cfg(unix)]
#[test]
fn a_directory_replaced_during_the_first_compile_is_not_missed() {
    let old = named("old");
    let new = named("new");
    let (old, new) = (old.as_str(), new.as_str());
    let plain = ("unit.c", "#include <x.h>\n");
    let before_c = &["-Ia", "-DA", "-Ic", "-c", "unit.c"][..];
    let swap = "mv a olda; mv stage a";
    type Case<'a> = (
        &'a str,
        Vec<(&'a str, &'a str)>,
        &'a [&'a str],
        Option<(&'a str, &'a str)>,
        &'a str,
    );
    let staged = || vec![plain, ("a/a.h", ""), ("c/x.h", old), ("stage/x.h", new)];
    let cases: Vec<Case> = vec![
        ("-I", staged(), before_c, None, swap),
        (
            "-I, with an object written to it",
            staged(),
            before_c,
            None,
            "mv a olda; mv stage a; touch a/other.o",
        ),
        (
            "-isystem",
            staged(),
            &["-isystem", "a", "-isystem", "c", "-c", "unit.c"],
            None,
            swap,
        ),
        (
            "link",
            vec![plain, ("v1/a.h", ""), ("c/x.h", old), ("v2/x.h", new)],
            before_c,
            Some(("v1", "a")),
            "rm a; ln -s v2 a",
        ),
        (
            "parent of an absent -I",
            vec![plain, ("c/x.h", old), ("stage/inc/x.h", new)],
            &["-Ig/inc", "-DA", "-Ic", "-c", "unit.c"],
            None,
            "mv stage g",
        ),
        (
            "generated headers",
            vec![plain, ("defaults/x.h", old), ("gen.tmp/include/x.h", new)],
            &["-Igen/include", "-Idefaults", "-c", "unit.c"],
            None,
            "mv gen.tmp gen",
        ),
        (
            "the header itself",
            vec![plain, ("a/x.h", old), ("stage/x.h", new)],
            &["-Ia", "-c", "unit.c"],
            None,
            swap,
        ),
        (
            "an includer's directory",
            vec![
                ("unit.c", "#include <lib/w.h>\n"),
                ("a/lib/w.h", "#include \"x.h\"\n"),
                ("stage/w.h", "#include \"x.h\"\n"),
                ("stage/x.h", new),
                ("c/x.h", old),
            ],
            before_c,
            None,
            "mv a/lib oldlib; mv stage a/lib",
        ),
        (
            "above an includer's directory",
            vec![
                ("unit.c", "#include <lib/sub/w.h>\n"),
                ("a/lib/sub/w.h", "#include \"x.h\"\n"),
                ("stage/sub/w.h", "#include \"x.h\"\n"),
                ("stage/sub/x.h", new),
                ("c/x.h", old),
            ],
            before_c,
            None,
            "mv a/lib oldlib; mv stage a/lib",
        ),
        (
            "the source's directory",
            vec![
                ("src/unit.c", "#include \"x.h\"\n"),
                ("stage/unit.c", "#include \"x.h\"\n"),
                ("stage/x.h", new),
                ("c/x.h", old),
            ],
            &["-Ic", "-c", "src/unit.c"],
            None,
            "mv src oldsrc; mv stage src; touch src/other.o",
        ),
        (
            "behind a link",
            vec![
                ("unit.c", "#include <sys/x.h>\n"),
                ("a/a.h", ""),
                ("c/sys/x.h", old),
                ("stage/sys/x.h", new),
            ],
            before_c,
            Some(("../gen/sys", "a/sys")),
            "mv stage gen",
        ),
    ];
    let mut stale = Vec::new();
    for (name, files, args, link, script) in &cases {
        let mut checkout = Checkout::new(files);
        if let Some((target, link)) = link {
            std::os::unix::fs::symlink(target, checkout.path(link)).unwrap();
        }
        compiler_that_runs(&mut checkout, "-c", script);
        assert_eq!(checkout.build(args).header, "old", "{name}");
        for build in 0..2 {
            let build_result = checkout.build(args);
            if build_result.header != "new" {
                stale.push(format!("{name}: {build}: {}", build_result.result));
            }
        }
    }
    assert!(stale.is_empty(), "{stale:#?}");
}

/// Other units write objects and create directories while one compiles.
#[cfg(unix)]
#[test]
fn ordinary_writes_during_the_first_compile_cost_little() {
    let files = [
        ("unit.c", "#include <lib/w.h>\n"),
        ("a/lib/w.h", "#include \"x.h\"\n"),
        ("c/x.h", &named("old")),
    ];
    let args = ["-Igen", "-Ia", "-Ic", "-c", "unit.c"];
    for script in [
        "touch other.o a/other.o a/lib/other.o c/other.o",
        "mkdir gen",
    ] {
        let mut checkout = Checkout::new(&files);
        compiler_that_runs(&mut checkout, "-c", script);
        let first = checkout.build(&args);
        assert_eq!(first.result, "miss", "{script}");
        assert_eq!(first.preprocessor_runs, 0, "{script}");
        let second = checkout.build(&args);
        assert_eq!(second.result, "local_hit", "{script}");
        assert_eq!(second.preprocessor_runs, 0, "{script}");
    }
}

/// A build step that touches a directory's own metadata while every compile
/// runs puts no other directory in its place.
#[cfg(unix)]
#[test]
fn a_directory_whose_metadata_changes_during_every_compile_stays_cached() {
    let files = [
        (
            "src/unit.c",
            "#include <lib/w.h>\n#include \"../inc/y.h\"\n",
        ),
        ("inc/y.h", ""),
        ("inc/lib/w.h", "#include <x.h>\n"),
        ("inc/x.h", &named("old")),
        ("stage/other.h", ""),
    ];
    let args = ["-Iinc", "-c", "src/unit.c"];
    let mut uncached = Vec::new();
    for script in [
        "install -d inc",
        "chmod 700 inc; chmod 755 inc",
        "touch -t 202001010000 stage; touch -r stage inc",
        // As `rsync -a` leaves it.
        "touch -t 202001010000 stage; cp stage/other.h inc/; touch -r stage inc",
        #[cfg(target_os = "macos")]
        "xattr -w user.kache \"$$\" src",
        "chmod 700 src; chmod 755 src",
        // Not a search directory, and nothing in the one above it changed.
        "chmod 700 inc/lib; chmod 755 inc/lib",
    ] {
        let mut checkout = Checkout::new(&files);
        compiler_that_runs(&mut checkout, "-c", &format!("{script}; touch once"));
        let builds = [(); 2].map(|()| checkout.build(&args));
        let results = builds.map(|build| (build.result, build.preprocessor_runs));
        if results != [("miss".to_owned(), 0), ("local_hit".to_owned(), 0)] {
            uncached.push(format!("{script}: {results:?}"));
        }
    }
    assert!(uncached.is_empty(), "{uncached:#?}");
}

/// The compiler read a header through a link that leads to another file by the
/// time Kache looks at it.
#[cfg(unix)]
#[test]
fn a_link_retargeted_during_the_first_compile_is_not_missed() {
    let (old, new) = (named("old"), named("new"));
    let headers = [
        ("unit.c", "#include <cfg/x.h>\n"),
        ("c/v1/x.h", old.as_str()),
        ("c/v2/x.h", new.as_str()),
    ];
    let mut stale = Vec::new();
    for (name, links, script) in [
        (
            "directory",
            vec![("v1", "c/cfg")],
            "rm c/cfg; ln -s v2 c/cfg",
        ),
        (
            "directory, renamed over",
            vec![("v1", "c/cfg"), ("v2", "c/next")],
            "rm c/cfg; mv c/next c/cfg",
        ),
        (
            "link behind the link",
            vec![("cur", "c/cfg"), ("v1", "c/cur")],
            "rm c/cur; ln -s v2 c/cur",
        ),
        (
            "link above the link's target",
            vec![
                ("../g/cur/dir", "c/cfg"),
                ("../../c/v1", "g/one/dir"),
                ("../../c/v2", "g/two/dir"),
                ("one", "g/cur"),
            ],
            "rm g/cur; ln -s two g/cur",
        ),
        (
            "directory above the link's target",
            vec![
                ("../g/dir", "c/cfg"),
                ("../c/v1", "g/dir"),
                ("../c/v2", "stage/dir"),
            ],
            "mv g oldg; mv stage g",
        ),
        (
            "header",
            vec![("../v1/x.h", "c/cfg/x.h")],
            "rm c/cfg/x.h; ln -s ../v2/x.h c/cfg/x.h",
        ),
        (
            "header, with another file beside it",
            vec![("../v1/x.h", "c/cfg/x.h")],
            "rm c/cfg/x.h; ln -s ../v2/x.h c/cfg/x.h; touch c/cfg/y.h",
        ),
    ] {
        let mut checkout = Checkout::new(&headers);
        for (target, link) in links {
            let link = checkout.path(link);
            std::fs::create_dir_all(link.parent().unwrap()).unwrap();
            std::os::unix::fs::symlink(target, link).unwrap();
        }
        compiler_that_runs(&mut checkout, "-c", script);
        let args = ["-Ic", "-c", "unit.c"];
        assert_eq!(checkout.build(&args).header, "old", "{name}");
        for build in 0..2 {
            let build_result = checkout.build(&args);
            if build_result.header != "new" {
                stale.push(format!("{name}: {build}: {}", build_result.result));
            }
        }
        // The object of the first compile must not be under the new key.
        assert_eq!(checkout.truth(&args), "new", "{name}");
    }
    assert!(stale.is_empty(), "{stale:#?}");
}

/// A link made again during the first compile, with the same target.
#[cfg(unix)]
#[test]
fn a_link_made_again_costs_at_most_one_compile() {
    let files = [
        ("unit.c", "#include <cfg/x.h>\n"),
        ("v1/cfg/x.h", &named("old")),
        ("v1/real/x.h", &named("old")),
    ];
    let args = ["-Ic", "-c", "unit.c"];
    // A search directory leads where it did. Below one, only a second compile
    // can tell.
    for (link, target, compiles) in [("c", "v1", 0), ("v1/cfg", "real", 1)] {
        let mut checkout = Checkout::new(&files);
        std::os::unix::fs::symlink("v1", checkout.path("c")).unwrap();
        if link != "c" {
            std::fs::remove_dir_all(checkout.path(link)).unwrap();
            std::os::unix::fs::symlink(target, checkout.path(link)).unwrap();
        }
        let script = format!("rm {link}; ln -s {target} {link}");
        compiler_that_runs(&mut checkout, "-c", &script);
        checkout.build(&args);
        let second = checkout.build(&args);
        assert_eq!(second.compiler_runs, compiles, "{link}");
        assert_eq!(checkout.build(&args).result, "local_hit", "{link}");
    }
}

/// `=dir` and `$SYSROOT/dir` are below the sysroot where the compiler takes
/// them so, which differs by compiler, version and flag.
#[test]
fn a_search_directory_below_the_sysroot_is_checked() {
    let old = named("old");
    let mut stale = Vec::new();
    for flag in ["-I", "-isystem", "-idirafter", "-iquote"] {
        for prefix in ["=", "$SYSROOT"] {
            let checkout = Checkout::new(&[
                ("unit.c", "#include \"x.h\"\n"),
                ("sdk/early/e.h", ""),
                ("late/x.h", old.as_str()),
            ]);
            let early = format!("{prefix}/early");
            let args = [
                "-isysroot",
                "sdk",
                flag,
                &early,
                "-idirafter",
                "late",
                "-c",
                "unit.c",
            ];
            assert_eq!(checkout.build(&args).header, "old");
            checkout.build(&args);
            checkout.write("sdk/early/x.h", &named("new"));
            let truth = checkout.truth(&args);
            let build = checkout.build(&args);
            eprintln!("{flag}{early}: the compiler finds {truth}");
            if build.header != truth {
                stale.push(format!("{flag}{early}: {}", build.result));
            }
        }
    }
    assert!(stale.is_empty(), "{stale:#?}");
}

#[cfg(unix)]
#[test]
fn a_header_linked_to_the_null_device_is_compiled() {
    let checkout = Checkout::new(&[
        (
            "unit.c",
            "#include <x.h>\n#ifndef OLD\nconst char who[] = \"WHO=new;\";\n#endif\n",
        ),
        ("a/a.h", ""),
        ("s/sys.h", ""),
        ("t/x.h", &format!("#define OLD\n{}", named("old"))),
    ]);
    let args = ["-isystem", "a", "-isystem", "t", "-c", "unit.c"];
    assert_eq!(checkout.build(&args).header, "old");
    assert_eq!(checkout.build(&args).result, "local_hit");
    std::os::unix::fs::symlink("/dev/null", checkout.path("a/x.h")).unwrap();
    assert_eq!(checkout.truth(&args), "new");
    for _ in 0..2 {
        assert_eq!(checkout.build(&args).header, "new");
    }
}

/// A memo also answers for a checkout whose generated header spells another
/// path. Its includes are still looked up where they are.
#[test]
fn a_header_that_spells_its_checkout_keeps_the_includes_apart() {
    let old = named("old");
    let mut stale = Vec::new();
    // Which header's content hash sorts first is up to chance.
    for attempt in 0..8 {
        let checkout = Checkout::new(&[]);
        for root in ["one", "two"] {
            let root = checkout.path(root);
            std::fs::create_dir_all(root.join(".git")).unwrap();
            let config = format!("// {attempt} {}/gen\n", root.display());
            write(&root.join("gen/config.h"), &config);
            write(
                &root.join("src/unit.c"),
                "#include <config.h>\n#include <lib/w.h>\n",
            );
            write(&root.join("a/lib/w.h"), "#include \"x.h\"\n");
            write(&root.join("c/x.h"), &old);
        }
        let args = ["-Igen", "-DA", "-Ia", "-DB", "-Ic", "-c", "src/unit.c"];
        let two = checkout.path("two");
        assert_eq!(
            checkout.build_in(&checkout.path("one"), &args).result,
            "miss"
        );
        let shared = checkout.build_in(&two, &args);
        assert_eq!(shared.result, "local_hit", "{attempt}");
        assert_eq!(shared.preprocessor_runs, 0, "{attempt}");
        write(&two.join("a/lib/x.h"), &named("new"));
        let hidden = checkout.build_in(&two, &args);
        if hidden.header != "new" {
            stale.push(format!("{attempt}: {}", hidden.result));
        }
    }
    assert!(stale.is_empty(), "{stale:#?}");
}

/// Two checkouts with a generated header that includes a file by its full path,
/// spelled by `spell`. The results and preprocessor runs of building each, both
/// again, and the last once more.
fn builds_with_a_spelled_include(spell: impl Fn(&Checkout, &str) -> String) -> Vec<(String, u64)> {
    let checkout = Checkout::new(&[]);
    for name in ["one", "two"] {
        let root = checkout.path(name);
        std::fs::create_dir_all(root.join(".git")).unwrap();
        let include = format!("#include \"{}/c/x.h\"\n", spell(&checkout, name));
        write(&root.join("gen/config.h"), &include);
        write(&root.join("src/unit.c"), "#include <config.h>\n");
        write(&root.join("c/x.h"), &named("old"));
    }
    ["one", "two", "one", "two", "two"]
        .map(|root| {
            let args = ["-Igen", "-c", "src/unit.c"];
            let build = checkout.build_in(&checkout.path(root), &args);
            (build.result, build.preprocessor_runs)
        })
        .to_vec()
}

fn results(expected: &[(&str, u64)]) -> Vec<(String, u64)> {
    expected
        .iter()
        .map(|(result, runs)| ((*result).to_owned(), *runs))
        .collect()
}

/// The memo then holds the operands of the checkout that recorded it last, and
/// another looks up its own.
#[cfg(unix)]
#[test]
fn an_include_that_spells_its_checkout_is_looked_up_there() {
    let builds = builds_with_a_spelled_include(|checkout, name| {
        checkout.path(name).to_str().unwrap().to_owned()
    });
    let hit = ("local_hit", 0);
    let expected = results(&[("miss", 0), ("local_hit", 1), hit, hit, hit]);
    assert_eq!(builds, expected);
}

/// No prefix map covers this spelling: a link on Unix, forward slashes on
/// Windows. The checkouts have a key each, but one memo between them, so each
/// asks the preprocessor after the other was built and not again.
#[test]
fn an_include_that_spells_its_checkout_another_way_is_not_shared() {
    let builds = builds_with_a_spelled_include(|checkout, name| {
        #[cfg(unix)]
        {
            let alias = checkout.root.join("alias");
            if !alias.exists() {
                std::os::unix::fs::symlink(checkout.path(""), &alias).unwrap();
            }
            alias.join(name).to_str().unwrap().to_owned()
        }
        #[cfg(windows)]
        checkout.path(name).to_str().unwrap().replace('\\', "/")
    });
    let asks = ("local_hit", 1);
    let expected = results(&[("miss", 0), ("dup", 1), asks, asks, ("local_hit", 0)]);
    assert_eq!(builds, expected);
}

/// One checkout has a header the other lacks, and no unit reads it.
#[test]
fn checkouts_that_differ_in_an_unread_header_share_a_memo() {
    let checkout = Checkout::new(&[]);
    let header = named("old");
    let source = "#ifdef NO\n#include \"no.h\"\n#endif\n#include <x.h>\n";
    let args = ["-Ic", "-c", "src/unit.c"];
    for root in ["one", "two"] {
        let root = checkout.path(root);
        std::fs::create_dir_all(root.join(".git")).unwrap();
        write(&root.join("src/unit.c"), source);
        write(&root.join("c/x.h"), &header);
    }
    checkout.write("two/src/no.h", "#error unread\n");
    let build = |root: &str| {
        let build = checkout.build_in(&checkout.path(root), &args);
        (build.result, build.preprocessor_runs)
    };
    assert_eq!(build("one"), ("miss".to_owned(), 0));
    assert_eq!(build("two"), ("local_hit".to_owned(), 1));
    for root in ["one", "two", "one", "two"] {
        assert_eq!(build(root), ("local_hit".to_owned(), 0), "{root}");
    }
    // Now `one` looks as `two` does.
    checkout.write("one/src/no.h", "#error unread\n");
    assert_eq!(build("one"), ("local_hit".to_owned(), 0));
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
    for (round, damage) in [memos, drop_column].into_iter().enumerate() {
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
        let refusals = checkout.log().matches("it has no include proof").count();
        assert_eq!(refusals, round + 1, "{damage}");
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
        let mut respelled = false;
        for root in ["one", "two"] {
            let root = checkout.path(root);
            std::fs::create_dir_all(root.join(".git")).unwrap();
            write(&root.join("src/unit.c"), "#include <lib/w.h>\n");
            for (path, content) in &files {
                write(&root.join(path), content);
            }
            let include = root.join(include).to_string_lossy().into_owned();
            let args = ["-isystem", include.as_str(), "-c", "src/unit.c"];
            let build = checkout.build_in(&root, &args);
            respelled = !checkout.dependencies_name(&root, &args);
            let expected = match (keys.is_empty(), respelled) {
                (true, _) => ("miss", 0),
                (false, false) => ("local_hit", 0),
                // The memo names a file of the other checkout.
                (false, true) => ("dup", 1),
            };
            let result = (build.result.as_str(), build.preprocessor_runs);
            assert_eq!(result, expected, "{name}");
            keys.push(build.key);
        }
        assert!(cfg!(windows) || !respelled, "{name}");
        assert_eq!(keys[0] == keys[1], !respelled, "{name}");
    }
}

/// A macro include gives no name to look up, but the search leads to the same
/// places of each checkout.
#[test]
fn a_second_checkout_shares_the_memo_of_a_computed_include() {
    let checkout = Checkout::new(&[]);
    for root in ["one", "two"] {
        let root = checkout.path(root);
        std::fs::create_dir_all(root.join(".git")).unwrap();
        write(
            &root.join("src/unit.c"),
            "#define CONFIG <cfg/x.h>\n#include CONFIG\n",
        );
        write(&root.join("a/a.h"), "");
        write(&root.join("c/cfg/x.h"), &named("old"));
    }
    let args = ["-Ia", "-DA", "-Ic", "-c", "src/unit.c"];
    let builds = ["one", "two", "one"].map(|root| {
        let build = checkout.build_in(&checkout.path(root), &args);
        (build.result, build.preprocessor_runs)
    });
    let expected = results(&[("miss", 0), ("local_hit", 0), ("local_hit", 0)]);
    assert_eq!(builds.to_vec(), expected);
}

/// The same where the build directory, the flags or the environment name the
/// checkout in other ways. `@` stands for its path. Entered through a link, a
/// checkout has keys of its own if a flag spells that link.
#[cfg(unix)]
#[test]
fn checkouts_share_the_memo_of_a_computed_include_in_every_layout() {
    let base = ("KACHE_BASE_DIR", "@");
    let out = ("OUT_DIR", "@/target/debug/build/x-#/out");
    type Layout<'a> = (&'a str, &'a str, &'a [&'a str], Option<(&'a str, &'a str)>);
    let layouts: &[Layout] = &[
        ("relative", "build", &["-I../c"], None),
        ("absolute", "build", &["-I@/c"], None),
        ("system", "build", &["-isystem", "@/c"], None),
        ("missing", "build", &["-I@/no", "-I../no2", "-I@/c"], None),
        ("base directory", "build", &["-I@/c"], Some(base)),
        (
            "build script",
            "",
            &["-I@/target/debug/build/x-#/out", "-Ic"],
            Some(out),
        ),
    ];
    let mut lost = Vec::new();
    for (name, cwd, flags, env) in layouts {
        let spelled = flags.iter().any(|flag| flag.contains('@')) && env != &Some(out);
        for linked in [false, true] {
            if linked && spelled {
                continue;
            }
            let mut checkout = Checkout::new(&[]);
            for (root, hash) in [("one", "0123456789abcdef"), ("two", "fedcba9876543210")] {
                let real = checkout.path(root);
                std::fs::create_dir_all(real.join(".git")).unwrap();
                write(
                    &real.join("src/unit.c"),
                    "#define CONFIG <cfg/x.h>\n#include CONFIG\n",
                );
                write(&real.join("c/cfg/x.h"), &named("old"));
                std::fs::create_dir_all(real.join("build")).unwrap();
                let out = format!("target/debug/build/x-{hash}/out/gen.h");
                write(&real.join(out), "");
                let mut path = real;
                if linked && root == "two" {
                    path = checkout.root.join("link");
                    std::os::unix::fs::symlink(checkout.path(root), &path).unwrap();
                }
                let fill = |text: &str| {
                    let text = text.replace('@', path.to_str().unwrap());
                    text.replace('#', hash)
                };
                checkout.env = env
                    .iter()
                    .map(|(name, value)| ((*name).to_owned(), fill(value)))
                    .chain([(
                        "PWD".to_owned(),
                        path.join(cwd).to_str().unwrap().to_owned(),
                    )])
                    .collect();
                let source = if cwd.is_empty() {
                    "src/unit.c"
                } else {
                    "../src/unit.c"
                };
                let mut args = flags.iter().map(|flag| fill(flag)).collect::<Vec<_>>();
                args.extend(["-c".to_owned(), source.to_owned()]);
                let args = args.iter().map(String::as_str).collect::<Vec<_>>();
                let build = checkout.build_in(&path.join(cwd), &args);
                if root == "two"
                    && (build.result.as_str(), build.preprocessor_runs) != ("local_hit", 0)
                {
                    lost.push(format!(
                        "{name}, linked {linked}: {} {}",
                        build.result, build.preprocessor_runs
                    ));
                }
            }
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
}

/// Clang taking its system headers from a sysroot outside the checkouts. No
/// flag says which directories of it are searched, and no prefix map covers it:
/// Apple's Clang gets one, so that does not do.
#[cfg(unix)]
fn clang_with_a_sysroot(checkout: &Checkout) -> Option<Vec<String>> {
    let output = Command::new("clang").arg("--version").output().ok()?;
    if !String::from_utf8_lossy(&output.stdout).contains("clang version")
        || output.stdout.starts_with(b"Apple")
    {
        return None;
    }
    let sysroot = checkout.root.join("sysroot");
    let gcc = sysroot.join("usr/lib/gcc/x86_64-linux-gnu/10/crtbegin.o");
    write(&gcc, "");
    for dir in ["c++/10", "x86_64-linux-gnu"] {
        std::fs::create_dir_all(sysroot.join("usr/include").join(dir)).unwrap();
    }
    Some(vec![
        "clang".to_owned(),
        "--target=x86_64-unknown-linux-gnu".to_owned(),
        format!("--sysroot={}", sysroot.display()),
    ])
}

/// Firefox's layout: exported headers are links into the checkout's own
/// sources, a wrapper includes the next header of its name, and a system header
/// comes from a shared sysroot, by a macro or beside one that no branch takes.
#[cfg(unix)]
#[test]
fn checkouts_share_the_memo_of_a_computed_include_with_a_shared_sysroot() {
    let taken = "#define HEAP_H <bits/heap.h>\n#include HEAP_H\n";
    let not_taken = "#include <bits/heap.h>\n#ifdef PLATFORM_H\n#include PLATFORM_H\n#endif\n";
    let units = [
        ("no macro include", "#include <bits/heap.h>\n", "Unified.c"),
        ("taken", taken, "Unified.c"),
        ("not taken", not_taken, "Unified.c"),
        // Clang spells the directory of this header with `..`.
        ("C++ library", taken, "Unified.cpp"),
    ];
    let mut wrong = Vec::new();
    for (name, exported, unit) in units {
        // What the second checkout has in front of the sysroot, if anything.
        for hidden_by in [None, Some("obj/dist/include/bits/heap.h")] {
            let mut checkout = Checkout::new(&[]);
            let Some(compiler) = clang_with_a_sysroot(&checkout) else {
                eprintln!("skipping: no Clang but Apple's");
                return;
            };
            checkout.compiler = compiler;
            let sysroot = checkout.root.join("sysroot/usr/include");
            let found = match unit {
                "Unified.cpp" => "c++/10/bits/heap.h",
                _ => "bits/heap.h",
            };
            write(&sysroot.join(found), &external("old"));
            for root in ["one", "two"] {
                let root = checkout.path(root);
                std::fs::create_dir_all(root.join(".git")).unwrap();
                write(&root.join("memory/heap.h"), exported);
                write(&root.join("dom/Node.cpp"), "#include \"mozilla/heap.h\"\n");
                write(&root.join("obj/dom").join(unit), "#include \"Node.cpp\"\n");
                write(
                    &root.join("obj/dist/system_wrappers/bits/heap.h"),
                    "#pragma GCC system_header\n#include_next <bits/heap.h>\n",
                );
                let links = root.join("obj/dist/include/mozilla");
                std::fs::create_dir_all(&links).unwrap();
                std::os::unix::fs::symlink(root.join("memory/heap.h"), links.join("heap.h"))
                    .unwrap();
            }
            if let Some(path) = hidden_by {
                write(&checkout.path("two").join(path), &external("new"));
            }
            let mut build = |root: &str| {
                let root = checkout.path(root);
                checkout.env = vec![("KACHE_BASE_DIR".into(), root.to_str().unwrap().into())];
                let flags = ["obj/dist/system_wrappers", "dom", "obj/dist/include"]
                    .map(|dir| format!("-I{}/{dir}", root.display()));
                let mut args = flags.iter().map(String::as_str).collect::<Vec<_>>();
                args.extend(["-c", unit]);
                let build = checkout.build_in(&root.join("obj/dom"), &args);
                (build.header, build.result, build.preprocessor_runs)
            };
            let builds = ["one", "two", "one"].map(&mut build);
            // One memo cannot name both headers, so the first checkout asks the
            // preprocessor again after the second one read its own.
            let (second, last) = match hidden_by {
                None => (("old", "local_hit", 0), 0),
                Some(_) => (("new", "miss", 1), 1),
            };
            let expected = [("old", "miss", 0), second, ("old", "local_hit", last)]
                .map(|(header, result, runs)| (header.to_owned(), result.to_owned(), runs));
            if builds != expected {
                wrong.push(format!("{name}, hidden by {hidden_by:?}: {builds:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A header that comes to hide one of the sysroot is noticed, wherever it
/// appears and whether or not a macro names the include.
#[cfg(unix)]
#[test]
fn a_header_hiding_one_of_the_sysroot_is_compiled() {
    let mut stale = Vec::new();
    for unit in [
        "#include <bits/heap.h>\n",
        "#define HEAP_H <bits/heap.h>\n#include HEAP_H\n",
    ] {
        for appears in ["w/a/bits", "sysroot/usr/include/x86_64-linux-gnu/bits"] {
            let mut checkout = Checkout::new(&[("unit.c", unit), ("a/a.h", "")]);
            let Some(compiler) = clang_with_a_sysroot(&checkout) else {
                eprintln!("skipping: no Clang but Apple's");
                return;
            };
            checkout.compiler = compiler;
            let header = checkout.root.join("sysroot/usr/include/bits/heap.h");
            write(&header, &named("old"));
            stale.extend(served_stale(
                appears,
                &checkout,
                &["-Ia", "-c", "unit.c"],
                |c| {
                    write(&c.root.join(appears).join("heap.h"), &named("new"));
                },
            ));
        }
    }
    assert!(stale.is_empty(), "{stale:#?}");
}

/// A header that only an availability check names, in a directory only the
/// driver does. No include asks for it, and no file the memo lists changes.
#[cfg(unix)]
#[test]
fn a_header_checked_for_in_the_sysroot_is_noticed_when_it_appears() {
    let plain = "#include <bits/heap.h>\n";
    let computed = "#define HEAP_H <bits/heap.h>\n#include HEAP_H\n";
    let mut wrong = Vec::new();
    for probe in ["__has_include", "__has_include_next"] {
        for include in [plain, computed] {
            // The checkout that builds first once the header is there.
            for next in ["one", "two"] {
                let mut checkout = Checkout::new(&[]);
                let Some(compiler) = clang_with_a_sysroot(&checkout) else {
                    eprintln!("skipping: no Clang but Apple's");
                    return;
                };
                checkout.compiler = compiler;
                let system = checkout.root.join("sysroot/usr/include");
                write(&system.join("bits/heap.h"), "");
                for root in ["one", "two"] {
                    let root = checkout.path(root);
                    std::fs::create_dir_all(root.join(".git")).unwrap();
                    write(&root.join("src/unit.c"), "#include <w.h>\n");
                    let header = format!(
                        "{include}#if {probe}(<optional.h>)\n{}#else\n{}#endif\n",
                        named("new"),
                        named("old")
                    );
                    write(&root.join("a/w.h"), &header);
                }
                let args = ["-Ia", "-c", "src/unit.c"];
                let build = |root: &str| {
                    let build = checkout.build_in(&checkout.path(root), &args);
                    (build.header, build.result, build.preprocessor_runs)
                };
                let optional = system.join("x86_64-linux-gnu/optional.h");
                let first = build("one");
                write(&optional, "");
                let other = if next == "one" { "two" } else { "one" };
                let after = [next, other].map(build);
                std::fs::remove_file(&optional).unwrap();
                let builds = [first, after[0].clone(), after[1].clone(), build("one")];
                // The second checkout shares what the first one found out.
                let expected = [
                    ("old", "miss", 0),
                    ("new", "miss", 1),
                    ("new", "local_hit", 0),
                    ("old", "local_hit", 1),
                ]
                .map(|(header, result, runs)| (header.to_owned(), result.to_owned(), runs));
                if builds != expected {
                    wrong.push(format!("{probe}, {include:?}, then {next}: {builds:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Each checkout links to its own SDK, and they differ in a header that comes
/// before the one the first checkout read.
#[cfg(unix)]
#[test]
fn a_linked_sysroot_is_searched_in_its_own_checkout() {
    for unit in [
        "#include <bits/heap.h>\n",
        "#define HEAP_H <bits/heap.h>\n#include HEAP_H\n",
    ] {
        let mut checkout = Checkout::new(&[]);
        let Some(compiler) = clang_with_a_sysroot(&checkout) else {
            eprintln!("skipping: no Clang but Apple's");
            return;
        };
        checkout.compiler = compiler[..2].to_vec();
        for root in ["one", "two"] {
            let sdk = checkout.root.join("sdks").join(root);
            write(&sdk.join("usr/include/bits/heap.h"), &named("old"));
            let first = sdk.join("usr/include/x86_64-linux-gnu/bits");
            std::fs::create_dir_all(&first).unwrap();
            if root == "two" {
                write(&first.join("heap.h"), &named("new"));
            }
            let root = checkout.path(root);
            std::fs::create_dir_all(root.join(".git")).unwrap();
            write(&root.join("src/unit.c"), unit);
            write(&root.join("a/a.h"), "");
            std::os::unix::fs::symlink(sdk, root.join("sdk")).unwrap();
        }
        let args = ["--sysroot=sdk", "-Ia", "-c", "src/unit.c"];
        let headers = ["one", "two", "one", "two"]
            .map(|root| checkout.build_in(&checkout.path(root), &args).header);
        assert_eq!(headers, ["old", "new", "old", "new"], "{unit}");
    }
}

/// A `cc` that names every `y.h` in the dependencies through `alias`, a link
/// to the directory of the checkouts that no prefix map covers. GCC does so
/// for a system header when that path is shorter: it resolves links, and on
/// Windows `C:\two\s/lib/../y/y.h` becomes `C:/two/s/y/y.h`.
#[cfg(unix)]
fn compiler_that_respells_y(checkout: &mut Checkout) {
    let root = checkout.path("");
    std::fs::create_dir_all(&root).unwrap();
    std::os::unix::fs::symlink(&root, checkout.root.join("alias")).unwrap();
    let program = checkout.root.join("bin/cc");
    std::fs::create_dir_all(program.parent().unwrap()).unwrap();
    kache_fs::testutil::write_executable(
        &program,
        format!(
            "#!/bin/sh\n{} \"$@\"\nstatus=$?\nfor arg in \"$@\"; do\n\
             case \"$last\" in -MF) deps=$arg;; esac\n\
             case \"$arg\" in -MF?*) deps=${{arg#-MF}};; esac\nlast=$arg\ndone\n\
             if [ -f \"$deps\" ]; then\n\
             sed 's#[^ ]*/w/\\([a-z]*\\)/[^ ]*y\\.h#{}/\\1/s/y/y.h#' \"$deps\" >\"$deps.new\" &&\n\
             mv \"$deps.new\" \"$deps\" || exit 9\nfi\nexit $status\n",
            common::selected_cc_compiler(),
            checkout.root.join("alias").display(),
        ),
    );
    checkout.compiler = vec![program.to_string_lossy().into_owned()];
}

/// The memo then names one checkout's file, which says nothing about
/// another's.
#[cfg(unix)]
#[test]
fn a_header_the_compiler_spells_another_way_belongs_to_its_checkout() {
    let mut wrong = Vec::new();
    for (name, unit, flags) in [
        ("beside", "#include <lib/w.h>\n", &["-isystem", "@/s"][..]),
        ("searched", "#include <y/y.h>\n", &["-isystem", "@/s"]),
        ("parent", "#include <../s/y/y.h>\n", &["-isystem", "@/s"]),
        ("system", "#include <y.h>\n", &["-isystem", "@/q/../s/y"]),
        ("user", "#include <y.h>\n", &["-I", "@/q/../s/y"]),
        ("quoted", "#include \"y.h\"\n", &["-iquote", "@/q/../s/y"]),
        ("forced", "", &["-I", "@/s/y", "-include", "y.h"]),
        ("next", "#include <n.h>\n", &["-I", "@/q", "-I", "@/s/y"]),
        (
            "computed",
            "#define Y <y/y.h>\n#include Y\n",
            &["-isystem", "@/s"],
        ),
    ] {
        let mut checkout = Checkout::new(&[]);
        compiler_that_respells_y(&mut checkout);
        for (root, header) in [("one", "old"), ("same", "old"), ("two", "new")] {
            let root = checkout.path(root);
            std::fs::create_dir_all(root.join(".git")).unwrap();
            write(&root.join("src/unit.c"), unit);
            write(&root.join("q/n.h"), "#include_next <y.h>\n");
            write(&root.join("s/lib/w.h"), "#include \"../y/y.h\"\n");
            write(&root.join("s/y/y.h"), &named(header));
        }
        let build = |root: &str| {
            let root = checkout.path(root);
            let mut args = vec!["-c".to_owned(), "src/unit.c".to_owned()];
            args.extend(
                flags
                    .iter()
                    .map(|flag| flag.replace('@', root.to_str().unwrap())),
            );
            let args = args.iter().map(String::as_str).collect::<Vec<_>>();
            assert!(!checkout.dependencies_name(&root, &args), "{name}");
            let build = checkout.build_in(&root, &args);
            (build.result, build.header)
        };
        let builds = ["one", "same", "two", "two", "one"].map(build);
        let expected = [
            ("miss", "old"),
            ("dup", "old"),
            ("miss", "new"),
            ("local_hit", "new"),
            ("local_hit", "old"),
        ]
        .map(|(result, header)| (result.to_owned(), header.to_owned()));
        if builds != expected {
            wrong.push(format!("{name}: {builds:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[cfg(unix)]
fn gcc() -> Option<String> {
    let versions = (10..=20).rev().map(|version| format!("gcc-{version}"));
    ["cc".to_owned(), "gcc".to_owned()]
        .into_iter()
        .chain(versions)
        .find(|name| {
            let output = Command::new(name).arg("--version").output();
            output.is_ok_and(|output| {
                String::from_utf8_lossy(&output.stdout).contains("Free Software Foundation")
            })
        })
}

/// Each checkout links to its own SDK outside it, and GCC names the headers
/// there by where they are.
#[cfg(unix)]
#[test]
fn a_linked_sdk_belongs_to_its_checkout() {
    let Some(gcc) = gcc() else {
        eprintln!("skipping: no GCC");
        return;
    };
    let mut wrong = Vec::new();
    for unit in ["#include <lib/y.h>\n", "#define Y <lib/y.h>\n#include Y\n"] {
        for place in ["outside", "below the base directory", "searched"] {
            let mut checkout = Checkout::new(&[]);
            checkout.compiler = vec![gcc.clone()];
            let sdks = checkout.root.join("sdks").to_str().unwrap().to_owned();
            if place == "below the base directory" {
                checkout.env = vec![("KACHE_BASE_DIR".into(), sdks.clone())];
            }
            for (root, header) in [("one", "old"), ("two", "new")] {
                let sdk = Path::new(&sdks).join(root);
                write(&sdk.join("lib/y.h"), &named(header));
                let root = checkout.path(root);
                std::fs::create_dir_all(root.join(".git")).unwrap();
                write(&root.join("src/unit.c"), unit);
                std::os::unix::fs::symlink(sdk, root.join("third_party_sdk")).unwrap();
            }
            let build = |root: &str| {
                let root = checkout.path(root);
                let sdk = root.join("third_party_sdk").to_str().unwrap().to_owned();
                let mut args = vec!["-isystem", &sdk, "-c", "src/unit.c"];
                if place == "searched" {
                    args.extend(["-isystem", &sdks]);
                }
                assert!(!checkout.dependencies_name(&root, &args));
                let build = checkout.build_in(&root, &args);
                (build.result, build.header)
            };
            let builds = ["one", "two", "two", "one"].map(build);
            // Now `one` leads to the SDK of `two`.
            let link = checkout.path("one/third_party_sdk");
            std::fs::remove_file(&link).unwrap();
            std::os::unix::fs::symlink(Path::new(&sdks).join("two"), &link).unwrap();
            let headers = builds
                .iter()
                .map(|(_, header)| header.clone())
                .chain([build("one").1])
                .collect::<Vec<_>>();
            if headers != ["old", "new", "new", "old", "new"]
                || builds[2].0 != "local_hit"
                || builds[3].0 != "local_hit"
            {
                wrong.push(format!("{place}: {unit}: {builds:?} {headers:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The build directory and the checkout above it get one name, so a link that
/// moves between them seems to stay where it was.
#[cfg(unix)]
#[test]
fn a_linked_sdk_moved_between_nested_roots_is_compiled() {
    let Some(gcc) = gcc() else {
        eprintln!("skipping: no GCC");
        return;
    };
    let mut checkout = Checkout::new(&[]);
    checkout.compiler = vec![gcc];
    for root in ["one", "two"] {
        let root = checkout.path(root);
        std::fs::create_dir_all(root.join(".git")).unwrap();
        write(
            &root.join("build/gen/unit.c"),
            "#define Y <lib/y.h>\n#include Y\n",
        );
        write(&root.join("inc/i.h"), "");
        write(&root.join("build/v/lib/y.h"), &named("old"));
        write(&root.join("v/lib/y.h"), &named("new"));
        std::os::unix::fs::symlink("build/v", root.join("third_party_sdk")).unwrap();
    }
    let build = |root: &str| {
        let root = checkout.path(root);
        let inc = format!("-I{}/inc", root.display());
        let sdk = format!("{}/third_party_sdk", root.display());
        let args = [&inc, "-isystem", &sdk, "-c", "gen/unit.c"];
        let build = checkout.build_in(&root.join("build"), &args);
        (build.header, build.result, build.preprocessor_runs)
    };
    let hit = |header: &str| (header.to_owned(), "local_hit".to_owned(), 0);
    assert_eq!(build("one").0, "old");
    assert_eq!(build("two"), hit("old"), "a second checkout");
    let link = checkout.path("one/third_party_sdk");
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink("v", &link).unwrap();
    assert_eq!(build("one").0, "new", "the link moved");
    assert_eq!(build("one"), hit("new"));
    assert_eq!(build("two").0, "old", "its link did not");
}

/// A link below a search directory leads to a header that GCC names by its
/// shorter real path, and a macro include does not say which link it was.
#[cfg(unix)]
#[test]
fn a_link_below_a_search_directory_is_followed_again() {
    let Some(gcc) = gcc() else {
        eprintln!("skipping: no GCC");
        return;
    };
    let mut wrong = Vec::new();
    let direct = "#define Y <lib/y.h>\n#include Y\n";
    // Through a header with a macro include of its own, the same in each place.
    let searched = "#define W <lib/w.h>\n#include W\n";
    let beside = "#define W <lib/quoted.h>\n#include W\n";
    let plain = ("lib", "../p/lib", "../q/lib");
    for (name, unit, (link, old, new)) in [
        ("directory", direct, plain),
        (
            "header",
            direct,
            ("lib/y.h", "../../p/lib/y.h", "../../q/lib/y.h"),
        ),
        (
            "nested roots",
            direct,
            ("lib", "../build/v/lib", "../v/lib"),
        ),
        ("searched for by a header", searched, plain),
        ("beside a header", beside, plain),
        // The old header stays under its name, now through a link as well.
        ("old target moved", direct, plain),
        ("old target moved in another checkout", direct, plain),
        // Kache knows the checkout by a longer name than the compiler does.
        ("aliased base", direct, plain),
        // Not below the checkout, but its name starts like one that is.
        (
            "beside an aliased base",
            direct,
            ("lib", "../../@-ext/lib", "../q/lib"),
        ),
    ] {
        let mut checkout = Checkout::new(&[]);
        checkout.compiler = vec![gcc.clone()];
        let aliases = checkout.root.join("another-name-of-the-checkouts");
        std::fs::create_dir_all(checkout.path("")).unwrap();
        std::os::unix::fs::symlink(checkout.path(""), &aliases).unwrap();
        for root in ["one", "two"] {
            let old = old.replace('@', root);
            write(
                &checkout.path(&format!("{root}-ext/lib/y.h")),
                &named("old"),
            );
            let root = checkout.path(root);
            std::fs::create_dir_all(root.join(".git")).unwrap();
            write(&root.join("build/gen/unit.c"), unit);
            write(&root.join("inc/i.h"), "");
            for (dir, header) in [("p", "old"), ("q", "new"), ("build/v", "old"), ("v", "new")] {
                let lib = root.join(dir).join("lib");
                write(&lib.join("y.h"), &named(header));
                write(&lib.join("w.h"), direct);
                write(&lib.join("quoted.h"), "#define Y \"y.h\"\n#include Y\n");
            }
            let link = root.join("a-long-include-directory").join(link);
            std::fs::create_dir_all(link.parent().unwrap()).unwrap();
            std::os::unix::fs::symlink(old, link).unwrap();
        }
        let (moved, other) = match name.ends_with("another checkout") {
            true => ("two", "one"),
            false => ("one", "two"),
        };
        let moved_root = checkout.path(moved);
        let mut build = |root: &str| {
            if name.ends_with("aliased base") {
                let base = aliases.join(root).to_str().unwrap().to_owned();
                checkout.env = vec![("KACHE_BASE_DIR".into(), base)];
            }
            let root = checkout.path(root);
            let inc = format!("-I{}/inc", root.display());
            let links = format!("{}/a-long-include-directory", root.display());
            let args = [&inc, "-isystem", &links, "-c", "gen/unit.c"];
            let build = checkout.build_in(&root.join("build"), &args);
            (build.header, build.compiler_runs)
        };
        // The checkout that changes was not built when it is the second one.
        let before = ["one", "one", other].map(&mut build);
        let link = moved_root.join("a-long-include-directory").join(link);
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(new, &link).unwrap();
        if name.starts_with("old target moved") {
            let old = moved_root.join("p");
            std::fs::rename(&old, moved_root.join("p2")).unwrap();
            std::os::unix::fs::symlink("p2", &old).unwrap();
        }
        let after = [moved, moved, other].map(&mut build);
        // The preprocessor finds the entry again; only the first compiles.
        let expected = |headers: [&str; 3]| {
            let runs = [1, 0, 0].into_iter();
            headers
                .into_iter()
                .map(str::to_owned)
                .zip(runs)
                .collect::<Vec<_>>()
        };
        if before.to_vec() != expected(["old", "old", "old"])
            || after.to_vec() != expected(["new", "new", "old"])
        {
            wrong.push(format!("{name}: {before:?} {after:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The daemon stores what a wrapper hands to it, and has to keep what the
/// wrapper found out about the read set.
#[cfg(unix)]
#[test]
fn a_memo_the_daemon_records_does_not_vouch_for_an_unnamed_link() {
    let Some(gcc) = gcc() else {
        eprintln!("skipping: no GCC");
        return;
    };
    let mut log = String::new();
    // The wrapper keeps the compile when the daemon is slow to answer.
    for _ in 0..10 {
        let mut checkout = Checkout::new(&[
            ("src/unit.c", "#define Y <lib/y.h>\n#include Y\n"),
            ("p/lib/y.h", &named("old")),
            ("q/lib/y.h", &named("new")),
            ("a-long-include-directory/i.h", ""),
            ("warm.c", &named("warm")),
        ]);
        checkout.compiler = vec![gcc.clone()];
        let link = checkout.path("a-long-include-directory/lib");
        std::os::unix::fs::symlink("../p/lib", &link).unwrap();
        // Starts the daemon.
        checkout.build(&["-c", "warm.c"]);
        // The wrapper hands over only a memo whose inputs all had settled stamps.
        let settle = kache_store::file_hash::HASH_SETTLE_NS as u64;
        std::thread::sleep(std::time::Duration::from_nanos(settle + settle / 10));
        let links = checkout.path("a-long-include-directory");
        let args = ["-isystem", links.to_str().unwrap(), "-c", "src/unit.c"];
        // Compile in the wrapper, as after a daemon that did not answer.
        checkout.env = vec![(kache_ipc::execution::HANDED_BACK_ENV.into(), "1".into())];
        checkout.daemon_publishes = true;
        checkout.build(&args);
        log = checkout.log();
        if !log.contains("daemon recorded a cc memo") {
            continue;
        }
        checkout.env.clear();
        checkout.daemon_publishes = false;
        let hit = checkout.build(&args);
        assert_eq!((hit.header.as_str(), hit.compiler_runs), ("old", 0));
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink("../q/lib", &link).unwrap();
        std::fs::rename(checkout.path("p"), checkout.path("p2")).unwrap();
        std::os::unix::fs::symlink("p2", checkout.path("p")).unwrap();
        assert_eq!(checkout.build(&args).header, "new", "{}", checkout.log());
        return;
    }
    panic!("the daemon took none of ten compiles\n{log}");
}

/// A memo's names come back below the base directory's other name, so a header
/// beside the source is not in the source's directory any more.
#[cfg(unix)]
#[test]
fn a_header_beside_the_source_keeps_the_memo_under_an_aliased_base() {
    let Some(gcc) = gcc() else {
        eprintln!("skipping: no GCC");
        return;
    };
    let mut checkout = Checkout::new(&[
        ("unit.c", "#define Y \"y.h\"\n#include Y\n"),
        ("y.h", &named("old")),
        ("inc/i.h", ""),
    ]);
    checkout.compiler = vec![gcc];
    let alias = checkout.root.join("another-name-of-the-checkout");
    std::os::unix::fs::symlink(checkout.path(""), &alias).unwrap();
    let alias = alias.to_str().unwrap().to_owned();
    checkout.env = vec![("KACHE_BASE_DIR".into(), alias)];
    let args = ["-Iinc", "-c", "unit.c"];
    assert_eq!(checkout.build(&args).result, "miss");
    for _ in 0..2 {
        let hit = checkout.build(&args);
        let found = (hit.result.as_str(), hit.preprocessor_runs);
        assert_eq!(found, ("local_hit", 0), "{}", checkout.log());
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
