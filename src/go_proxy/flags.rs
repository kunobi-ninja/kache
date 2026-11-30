//! Reading the `go` command line and environment: which subcommand runs, where
//! kache's `-toolexec` goes, and whether the user already set one.
//!
//! The flag tables and the scan follow cmd/go (`internal/work/build.go`,
//! `internal/test/testflag.go`, `internal/run/run.go`, `internal/base/flag.go`,
//! taking the union over the supported releases), so a flag's value or a program
//! argument is never mistaken for a user flag.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

use kache_config::InvocationEnv;

/// The go build, test, run and vet flags that take a separate value.
const GO_VALUE_FLAGS: &[&str] = &[
    "C",
    "p",
    "o",
    "asmflags",
    "compiler",
    "buildmode",
    "gcflags",
    "gccgoflags",
    "installsuffix",
    "ldflags",
    "mod",
    "modfile",
    "overlay",
    "pgo",
    "pkgdir",
    "tags",
    "toolexec",
    "debug-actiongraph",
    "debug-runtime-trace",
    "debug-trace",
    "covermode",
    "coverpkg",
    "coverprofile",
    "exec",
    "vet",
    "vettool",
    "bench",
    "benchtime",
    "blockprofile",
    "blockprofilerate",
    "count",
    "cpu",
    "cpuprofile",
    "fuzz",
    "fuzztime",
    "fuzzminimizetime",
    "list",
    "memprofile",
    "memprofilerate",
    "mutexprofile",
    "mutexprofilefraction",
    "outputdir",
    "parallel",
    "run",
    "shuffle",
    "skip",
    "timeout",
    "trace",
];

/// The known boolean flags. A flag in neither table is unknown; only go test's
/// scan tells the two apart.
const GO_BOOL_FLAGS: &[&str] = &[
    "a",
    "n",
    "x",
    "v",
    "race",
    "msan",
    "asan",
    "cover",
    "work",
    "trimpath",
    "linkshared",
    "modcacherw",
    "buildvcs",
    "json",
    "i",
    "c",
    "failfast",
    "short",
    "benchmem",
    "fullpath",
    "artifacts",
];

/// cmd/internal/quoted `Split`: fields split on space, tab, CR and LF; a field
/// that starts with a quote runs to the matching quote, without escapes.
/// `None` on an unterminated quote.
pub(super) fn quoted_split(s: &str) -> Option<Vec<String>> {
    let is_space = |c: char| matches!(c, ' ' | '\t' | '\r' | '\n');
    let mut fields = Vec::new();
    let mut rest = s;
    loop {
        rest = rest.trim_start_matches(is_space);
        let Some(first) = rest.chars().next() else {
            return Some(fields);
        };
        if first == '"' || first == '\'' {
            let body = &rest[1..];
            let end = body.find(first)?;
            fields.push(body[..end].to_owned());
            rest = &body[end + 1..];
        } else {
            let end = rest.find(is_space).unwrap_or(rest.len());
            fields.push(rest[..end].to_owned());
            rest = &rest[end..];
        }
    }
}

/// cmd/internal/quoted `Join`: an argument holding whitespace or one quote kind
/// is wrapped in the other kind; `None` when it holds both kinds.
pub(super) fn quoted_join(args: &[&str]) -> Option<String> {
    let mut parts = Vec::with_capacity(args.len());
    for arg in args {
        let space = arg.contains([' ', '\t', '\r', '\n']);
        let single = arg.contains('\'');
        let double = arg.contains('"');
        parts.push(match (space || single || double, single, double) {
            (false, ..) => (*arg).to_owned(),
            (true, false, _) => format!("'{arg}'"),
            (true, true, false) => format!("\"{arg}\""),
            (true, true, true) => return None,
        });
    }
    Some(parts.join(" "))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Subcommand {
    Build,
    Install,
    Test,
    Vet,
    Run,
    Other,
}

/// The go subcommand; `args` excludes argv[0].
pub(super) fn subcommand(args: &[OsString]) -> Subcommand {
    match args.first().and_then(|a| a.to_str()) {
        Some("build") => Subcommand::Build,
        Some("install") => Subcommand::Install,
        Some("test") => Subcommand::Test,
        Some("vet") => Subcommand::Vet,
        Some("run") => Subcommand::Run,
        _ => Subcommand::Other,
    }
}

/// The flag name of `arg` (without one or two dashes and a `test.` prefix) and
/// whether it carries its value after an `=`. `None` for a non-flag argument.
fn flag_name(arg: &OsStr) -> Option<(&str, bool)> {
    let arg = arg.to_str()?;
    let body = arg.strip_prefix("--").or_else(|| arg.strip_prefix('-'))?;
    // cmd/go's ParseOne: "-", "---x", "-=x" and "--=x" are not flags.
    if body.is_empty() || body.starts_with(['-', '=']) {
        return None;
    }
    let (name, has_value) = match body.split_once('=') {
        Some((name, _)) => (name, true),
        None => (body, false),
    };
    Some((name.strip_prefix("test.").unwrap_or(name), has_value))
}

/// Where kache's flags go: after the subcommand and a leading `-C dir`.
pub(super) fn insert_at(args: &[OsString]) -> usize {
    match args.get(1).and_then(|a| flag_name(a)) {
        Some(("C", false)) => 3,
        Some(("C", true)) => 2,
        _ => 1,
    }
}

/// What the user already set on the command line or in GOFLAGS.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct UserFlags {
    pub(super) toolexec: bool,
    /// `-p`: `None` when unset, `Some(None)` when set to something that is
    /// not a positive integer.
    pub(super) p: Option<Option<u32>>,
    /// `-c`: go test compiles the test binary and does not run it.
    pub(super) compile_only: bool,
    /// `-list`: go test lists tests and does not run them.
    pub(super) list: bool,
    /// go test's package arguments, as cmd/go's `testFlags` collects them.
    pub(super) packages: Vec<OsString>,
}

/// The value after the `=` of `-name=value`.
fn inline_value(arg: &OsStr) -> Option<&str> {
    arg.to_str()?.split_once('=').map(|(_, value)| value)
}

fn positive(value: &str) -> Option<u32> {
    value.parse().ok().filter(|n| *n > 0)
}

/// Record flag `name` set to `value` (`None` for a bare boolean or a missing
/// value) in `flags`.
fn note(flags: &mut UserFlags, name: &str, value: Option<&str>) {
    match name {
        "toolexec" => flags.toolexec = true,
        "p" => flags.p = Some(value.and_then(positive)),
        "c" => {
            flags.compile_only =
                value.is_none_or(|v| matches!(v, "1" | "t" | "T" | "TRUE" | "true" | "True"))
        }
        // The testing package treats an empty -list as off.
        "list" => flags.list = value.is_some_and(|v| !v.is_empty()),
        _ => {}
    }
}

/// Scans the flags after the subcommand. Build, install, vet and run stop at the
/// first non-flag argument (for run the main package; later ones are the
/// program's); test follows cmd/go's `testFlags`.
pub(super) fn scan_command_line(sub: Subcommand, args: &[OsString]) -> UserFlags {
    let mut flags = UserFlags::default();
    let is_test = sub == Subcommand::Test;
    let mut in_pkg_list = false;
    let mut list_started = false;
    let mut after_flag_without_value = false;
    let mut i = insert_at(args);
    while let Some(arg) = args.get(i) {
        i += 1;
        let previous_without_value = std::mem::take(&mut after_flag_without_value);
        if arg == "--" {
            break;
        }
        let Some((name, has_value)) = flag_name(arg) else {
            if !is_test {
                break;
            }
            if in_pkg_list || !list_started {
                in_pkg_list = true;
                list_started = true;
                flags.packages.push(arg.clone());
            } else if !previous_without_value {
                break;
            }
            continue;
        };
        in_pkg_list = false;
        if is_test && name == "args" {
            break;
        }
        if GO_VALUE_FLAGS.contains(&name) {
            let value = inline_value(arg).or_else(|| args.get(i).and_then(|v| v.to_str()));
            note(&mut flags, name, value);
            i += usize::from(!has_value);
        } else if GO_BOOL_FLAGS.contains(&name) {
            note(&mut flags, name, inline_value(arg));
        } else {
            list_started = true;
            after_flag_without_value = !has_value;
        }
    }
    flags
}

/// The flags in GOFLAGS, already split into tokens.
pub(super) fn scan_goflags(tokens: &[String]) -> UserFlags {
    let mut flags = UserFlags::default();
    for token in tokens {
        let arg = OsStr::new(token);
        if let Some((name, _)) = flag_name(arg) {
            note(&mut flags, name, inline_value(arg));
        }
    }
    flags
}

/// The environment cmd/go reads GOFLAGS from.
#[derive(Debug, Clone)]
pub(super) struct GoEnv {
    pub(super) goflags: Option<String>,
    pub(super) goenv: Option<OsString>,
    pub(super) config_dir: Option<PathBuf>,
    /// `KACHE_TEST_LEASE`, inherited from a test above this command.
    pub(super) lease: Option<PathBuf>,
    /// `NEXTEST_EXECUTION_MODE`, set whenever nextest runs the command.
    pub(super) nextest_mode: Option<String>,
}

impl GoEnv {
    pub(super) fn from_env(env: &InvocationEnv) -> Self {
        Self {
            goflags: env.var_os("GOFLAGS").and_then(|v| v.into_string().ok()),
            goenv: env.var_os("GOENV"),
            config_dir: user_config_dir(std::env::consts::OS, |name| env.var_os(name)),
            lease: env
                .var_os(crate::scheduler::TEST_LEASE_ENV)
                .map(PathBuf::from),
            nextest_mode: env
                .var_os("NEXTEST_EXECUTION_MODE")
                .and_then(|v| v.into_string().ok()),
        }
    }
}

/// Go's `os.UserConfigDir`. A relative `XDG_CONFIG_HOME` is an error in Go, so
/// cmd/go reads no env file then.
pub(super) fn user_config_dir(os: &str, var: impl Fn(&str) -> Option<OsString>) -> Option<PathBuf> {
    let set = |name: &str| var(name).filter(|v| !v.is_empty());
    match os {
        "windows" => set("AppData").map(PathBuf::from),
        "macos" => set("HOME").map(|home| Path::new(&home).join("Library/Application Support")),
        _ => match set("XDG_CONFIG_HOME") {
            Some(dir) => Path::new(&dir).is_absolute().then(|| PathBuf::from(dir)),
            None => set("HOME").map(|home| Path::new(&home).join(".config")),
        },
    }
}

/// The env file cmd/go reads: a non-empty `GOENV` other than `off` is the file,
/// `off` is none, empty or unset is `<config dir>/go/env`.
pub(super) fn go_env_file(goenv: Option<&OsStr>, config_dir: Option<&Path>) -> Option<PathBuf> {
    match goenv {
        Some(file) if file == "off" => None,
        Some(file) if !file.is_empty() => Some(PathBuf::from(file)),
        _ => config_dir.map(|dir| dir.join("go").join("env")),
    }
}

/// cmd/go `readEnvFile` for one key: the last line whose part before its first
/// `=` is `key` wins, and the value is the rest of the line.
pub(super) fn env_file_value(text: &str, key: &str) -> Option<String> {
    text.split('\n')
        .filter_map(|line| line.split_once('='))
        .filter(|(name, _)| *name == key)
        .map(|(_, value)| value.to_owned())
        .next_back()
}

/// The command line merged with GOFLAGS: the env value when non-empty, else the
/// env file's. A GOFLAGS that cannot be split counts as no flags (cmd/go reports
/// it itself). cmd/go also reads `$GOROOT/go.env` after the user file; this
/// reader does not, so a GOFLAGS there is not seen.
pub(super) fn user_flags(
    sub: Subcommand,
    args: &[OsString],
    env: &GoEnv,
    read: impl Fn(&Path) -> Option<String>,
) -> UserFlags {
    let from_file = || {
        let file = go_env_file(env.goenv.as_deref(), env.config_dir.as_deref())?;
        env_file_value(&read(&file)?, "GOFLAGS")
    };
    let goflags = env
        .goflags
        .clone()
        .filter(|v| !v.is_empty())
        .or_else(from_file)
        .and_then(|v| quoted_split(&v))
        .unwrap_or_default();
    let line = scan_command_line(sub, args);
    let goflags = scan_goflags(&goflags);
    UserFlags {
        toolexec: line.toolexec || goflags.toolexec,
        p: line.p.or(goflags.p),
        compile_only: line.compile_only || goflags.compile_only,
        list: line.list || goflags.list,
        packages: line.packages,
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Skip {
    Quotes,
    NotUtf8,
}

/// The `-toolexec` value that runs `<frontend> toolexec --root=<root>`, quoted
/// the way cmd/go splits it.
pub(super) fn toolexec_value(frontend: &Path, root: &Path) -> Result<String, Skip> {
    let frontend = frontend.to_str().ok_or(Skip::NotUtf8)?;
    let root = format!("--root={}", root.to_str().ok_or(Skip::NotUtf8)?);
    quoted_join(&[frontend, "toolexec", &root]).ok_or(Skip::Quotes)
}

/// `args` with `extra` inserted at `insert_at(args)`.
pub(super) fn injected(args: &[OsString], extra: &[OsString]) -> Vec<OsString> {
    let at = insert_at(args).min(args.len());
    let mut out = args[..at].to_vec();
    out.extend_from_slice(extra);
    out.extend_from_slice(&args[at..]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    /// A go env with `goflags` and a go env file under `/cfg`.
    fn go_env(goflags: Option<&str>) -> GoEnv {
        GoEnv {
            goflags: goflags.map(str::to_owned),
            goenv: None,
            config_dir: Some("/cfg".into()),
            lease: None,
            nextest_mode: None,
        }
    }

    #[test]
    fn quoted_split_and_join_match_cmd_go() {
        assert_eq!(
            quoted_split("a  'b c' \"d'e\"\tf").unwrap(),
            ["a", "b c", "d'e", "f"]
        );
        assert_eq!(quoted_split("a\rb\nc").unwrap(), ["a", "b", "c"]);
        assert_eq!(quoted_split("'x"), None);
        assert_eq!(
            quoted_join(&["/a b/kache", "toolexec", "--root=/w"]).unwrap(),
            "'/a b/kache' toolexec --root=/w"
        );
        assert_eq!(quoted_join(&["it's"]).unwrap(), "\"it's\"");
        assert_eq!(quoted_join(&["a'b\"c"]), None);
    }

    #[test]
    fn injection_goes_after_the_subcommand_and_a_leading_chdir() {
        for (argv, at) in [
            (vec!["build", "./..."], 1),
            (vec!["build", "-C", "d", "."], 3),
            (vec!["test", "--C", "d"], 3),
            (vec!["vet", "-C=d"], 2),
            (vec!["run", "--C=d", "."], 2),
        ] {
            assert_eq!(insert_at(&os(&argv)), at, "{argv:?}");
        }
        assert_eq!(
            injected(&os(&["build", "-C", "d", "."]), &os(&["-toolexec=x"])),
            os(&["build", "-C", "d", "-toolexec=x", "."])
        );
    }

    #[test]
    fn subcommands_that_get_toolexec() {
        for (name, sub) in [
            ("build", Subcommand::Build),
            ("install", Subcommand::Install),
            ("test", Subcommand::Test),
            ("vet", Subcommand::Vet),
            ("run", Subcommand::Run),
        ] {
            assert_eq!(subcommand(&os(&[name])), sub);
        }
        for name in [
            "list", "env", "version", "mod", "tool", "generate", "-x", "",
        ] {
            assert_eq!(subcommand(&os(&[name])), Subcommand::Other, "{name}");
        }
        assert_eq!(subcommand(&[]), Subcommand::Other);
    }

    #[test]
    fn user_toolexec_forms() {
        for argv in [
            vec!["build", "-toolexec", "t"],
            vec!["build", "--toolexec=t"],
            vec!["build", "-toolexec="],
            vec!["test", "./a", "-toolexec=t"],
        ] {
            let sub = subcommand(&os(&argv));
            assert!(scan_command_line(sub, &os(&argv)).toolexec, "{argv:?}");
        }
        assert!(scan_goflags(&["-tags=x".into(), "--toolexec=t".into()]).toolexec);
        assert!(!scan_goflags(&["-tags=x".into()]).toolexec);
    }

    #[test]
    fn user_p_forms() {
        for argv in [
            ["test", "-p", "4"],
            ["test", "-p=4", "x"],
            ["test", "--p", "4"],
            ["test", "--p=4", "x"],
        ] {
            assert_eq!(
                scan_command_line(Subcommand::Test, &os(&argv)).p,
                Some(Some(4)),
                "{argv:?}"
            );
        }
        assert_eq!(
            scan_command_line(Subcommand::Test, &os(&["test", "-p=0"])).p,
            Some(None)
        );
        assert_eq!(
            scan_command_line(Subcommand::Test, &os(&["test", "-p=x"])).p,
            Some(None)
        );
        assert_eq!(scan_goflags(&["-p=3".into()]).p, Some(Some(3)));
        assert_eq!(scan_goflags(&["-p=".into()]).p, Some(None));
    }

    #[test]
    fn look_alike_p_flags_are_not_the_users() {
        let test = scan_command_line(
            Subcommand::Test,
            &os(&["test", "-run", "-p", "./a", "-v", "./b", "-args", "-p", "3"]),
        );
        assert_eq!(test.p, None);
        // -v ends the package list; ./b goes to the test binary.
        assert_eq!(test.packages, os(&["./a"]));
        let after = scan_command_line(
            Subcommand::Test,
            &os(&["test", "./a", "-v", "./b", "-p", "3"]),
        );
        assert_eq!((after.p, after.packages), (None, os(&["./a"])));
        let unknown = scan_command_line(
            Subcommand::Test,
            &os(&["test", "-myflag", "v", "./a", "-p", "2"]),
        );
        // v is -myflag's value; ./a ends the scan.
        assert_eq!((unknown.p, unknown.packages), (None, vec![]));
        assert_eq!(
            scan_command_line(Subcommand::Test, &os(&["test", "-myflag", "v", "-p", "2"])).p,
            Some(Some(2))
        );
        let known = scan_command_line(Subcommand::Test, &os(&["test", "./a", "-p", "2", "./b"]));
        assert_eq!((known.p, known.packages), (Some(Some(2)), os(&["./a"])));
        assert_eq!(
            scan_command_line(Subcommand::Run, &os(&["run", ".", "-p", "2"])).p,
            None
        );
        assert_eq!(
            scan_command_line(Subcommand::Build, &os(&["build", "--", "-p=2"])).p,
            None
        );
    }

    #[test]
    fn compile_only_and_listing_are_seen() {
        let flags = scan_command_line(Subcommand::Test, &os(&["test", "-c", "-list=.", "./x"]));
        assert!(flags.compile_only && flags.list);
        assert!(scan_command_line(Subcommand::Test, &os(&["test", "-list", "."])).list);
        let off = scan_command_line(Subcommand::Test, &os(&["test", "-c=false", "./x"]));
        assert!(!off.compile_only && !off.list);
        for argv in [["test", "-list=", "./x"], ["test", "./x", "-list"]] {
            assert!(
                !scan_command_line(Subcommand::Test, &os(&argv)).list,
                "{argv:?}"
            );
        }
    }

    #[test]
    fn flag_values_and_program_arguments_are_not_user_flags() {
        let scan = |sub, argv: &[&str]| scan_command_line(sub, &os(argv)).toolexec;
        assert!(!scan(
            Subcommand::Test,
            &["test", "-run", "-toolexec", "./a"]
        ));
        assert!(!scan(
            Subcommand::Test,
            &["test", "./a", "-args", "-toolexec=x"]
        ));
        assert!(!scan(
            Subcommand::Run,
            &["run", "-tags", "t", ".", "-toolexec=x"]
        ));
        assert!(!scan(Subcommand::Build, &["build", "--", "-toolexec=x"]));
        assert!(!scan(
            Subcommand::Test,
            &["test", "-test.run", "-toolexec", "./a"]
        ));
        assert!(!scan(Subcommand::Build, &["build", "-", "-toolexec=x"]));
        assert!(!scan(Subcommand::Build, &["build", "-=x", "-toolexec=x"]));
        assert!(!scan(Subcommand::Build, &["build", "---x", "-toolexec=x"]));
        // cmd/go: a non-flag after an unknown flag without a value may be its value, so the scan goes on.
        assert!(scan(
            Subcommand::Test,
            &["test", "./a", "-foo", "bar", "-toolexec=x"]
        ));
        assert!(!scan(
            Subcommand::Test,
            &["test", "./a", "-foo=1", "bar", "-toolexec=x"]
        ));
        // An unknown flag before any package ends the package list.
        assert!(scan(
            Subcommand::Test,
            &["test", "-foo", "./a", "-toolexec=x"]
        ));
        // cmd/go: once the package list has ended, a non-flag and everything after it go to the test binary.
        assert!(!scan(
            Subcommand::Test,
            &["test", "./a", "-v", "./b", "-toolexec=x"]
        ));
    }

    #[test]
    fn goflags_from_env_and_from_the_env_file() {
        let file = |text: &'static str| move |_: &Path| Some(text.to_owned());
        let build = os(&["build"]);
        assert!(
            user_flags(
                Subcommand::Build,
                &build,
                &go_env(Some("-toolexec=t")),
                |_| { None }
            )
            .toolexec
        );
        assert!(
            user_flags(
                Subcommand::Build,
                &build,
                &go_env(None),
                file("# c\nGOFLAGS=-tags=a\nGOFLAGS=-toolexec=t\n")
            )
            .toolexec
        );
        assert!(
            !user_flags(
                Subcommand::Build,
                &build,
                &go_env(None),
                file("GOFLAGS=-toolexec=t\nGOFLAGS=-tags=a\n")
            )
            .toolexec
        );
        assert!(
            !user_flags(
                Subcommand::Build,
                &build,
                &go_env(Some("-tags=x")),
                file("GOFLAGS=-toolexec=t\n")
            )
            .toolexec
        );
        assert!(
            !user_flags(
                Subcommand::Build,
                &build,
                &go_env(Some("'-toolexec=t")),
                |_| None
            )
            .toolexec
        );
        // A comment-like key and a line without `=` are not GOFLAGS lines.
        assert!(
            !user_flags(
                Subcommand::Build,
                &build,
                &go_env(None),
                file("GOFLAGS=-tags=a\n#GOFLAGS=-toolexec=t\nGOFLAGS\n")
            )
            .toolexec
        );
    }

    #[test]
    fn p_c_and_list_in_goflags_count_and_the_command_line_wins() {
        let none = |_: &Path| None;
        let test = |args: &[&str], env: &GoEnv, read: &dyn Fn(&Path) -> Option<String>| {
            user_flags(Subcommand::Test, &os(args), env, read)
        };
        assert_eq!(
            test(&["test"], &go_env(Some("-p=3")), &none).p,
            Some(Some(3))
        );
        assert_eq!(
            test(&["test"], &go_env(None), &|_| Some("GOFLAGS=-p=4\n".into())).p,
            Some(Some(4))
        );
        assert_eq!(
            test(&["test", "-p=2"], &go_env(Some("-p=3")), &none).p,
            Some(Some(2))
        );
        assert_eq!(test(&["test"], &go_env(None), &none).p, None);
        assert!(test(&["test"], &go_env(Some("-c")), &none).compile_only);
        assert!(test(&["test"], &go_env(Some("-list=.")), &none).list);
        assert!(!test(&["test"], &go_env(Some("-p=3")), &none).compile_only);
        assert!(!test(&["test"], &go_env(Some("-p=3")), &none).list);
    }

    #[test]
    fn empty_env_goflags_falls_back_to_the_env_file() {
        let env = go_env(Some(""));
        assert!(
            user_flags(Subcommand::Build, &os(&["build"]), &env, |_| Some(
                "GOFLAGS=-toolexec=t\n".into()
            ))
            .toolexec
        );
    }

    #[test]
    fn goenv_selects_or_disables_the_env_file() {
        assert_eq!(
            go_env_file(Some(OsStr::new("/e")), Some(Path::new("/cfg"))),
            Some("/e".into())
        );
        assert_eq!(
            go_env_file(Some(OsStr::new("off")), Some(Path::new("/cfg"))),
            None
        );
        assert_eq!(
            go_env_file(Some(OsStr::new("")), Some(Path::new("/cfg"))),
            Some(Path::new("/cfg").join("go").join("env"))
        );
        assert_eq!(go_env_file(None, None), None);
    }

    #[test]
    fn the_user_config_dir_follows_go() {
        let vars = |k: &str| match k {
            "HOME" => Some("/h".into()),
            "XDG_CONFIG_HOME" => Some("/x".into()),
            "AppData" => Some("C:\\a".into()),
            _ => None,
        };
        // "/x" is absolute only on Unix hosts.
        #[cfg(unix)]
        assert_eq!(user_config_dir("linux", vars), Some("/x".into()));
        assert_eq!(
            user_config_dir("macos", vars),
            Some(Path::new("/h").join("Library/Application Support"))
        );
        assert_eq!(user_config_dir("windows", vars), Some("C:\\a".into()));
        assert_eq!(
            user_config_dir("linux", |k| (k == "HOME").then(|| "/h".into())),
            Some(Path::new("/h").join(".config"))
        );
        assert_eq!(
            user_config_dir("linux", |k| match k {
                "XDG_CONFIG_HOME" => Some("rel".into()),
                "HOME" => Some("/h".into()),
                _ => None,
            }),
            None
        );
    }

    #[test]
    fn toolexec_value_round_trips_through_quoted_split() {
        for (frontend, root) in [
            ("/a b/kache", "/w"),
            ("/k/kache", "/it's here"),
            ("/k/kache", "/w\"q"),
        ] {
            let value = toolexec_value(Path::new(frontend), Path::new(root)).unwrap();
            assert_eq!(
                quoted_split(&value).unwrap(),
                [
                    frontend.to_owned(),
                    "toolexec".into(),
                    format!("--root={root}")
                ]
            );
        }
        assert_eq!(
            toolexec_value(Path::new("/k/kache"), Path::new("/a'b\"c")),
            Err(Skip::Quotes)
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_root_that_is_not_utf8_is_skipped() {
        use std::os::unix::ffi::OsStrExt;
        let root = Path::new(OsStr::from_bytes(b"/w\xff"));
        assert_eq!(
            toolexec_value(Path::new("/k/kache"), root),
            Err(Skip::NotUtf8)
        );
    }
}
