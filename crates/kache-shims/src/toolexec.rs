//! Lexical rules for the steps Go runs through `kache toolexec`, shared by
//! the frontend, which runs a step kache leaves alone without starting the
//! engine, and the engine, which paces the rest.

use std::ffi::{OsStr, OsString};
use std::path::Path;

/// What to do with one toolchain step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Run the tool as it is.
    Exec,
    /// Wait for a slot, then run the tool.
    Pace { tool: &'static str, is_link: bool },
}

/// The parts of a `kache toolexec` command line.
pub struct Invocation<'a> {
    pub root: Option<&'a OsStr>,
    pub tool: &'a OsStr,
    pub args: &'a [OsString],
}

/// Whether the arguments after `toolexec` ask for its help.
pub fn wants_help(args: &[OsString]) -> bool {
    args.first()
        .is_some_and(|first| first == "--help" || first == "-h")
}

/// Split `[--root=DIR] <TOOL> [ARGS]...`. `--root` counts only as the first
/// argument; everything after the tool belongs to the tool.
pub fn parse(args: &[OsString]) -> Option<Invocation<'_>> {
    let (root, rest) = match args.split_first() {
        Some((first, rest)) => match first.to_str().and_then(|arg| arg.strip_prefix("--root=")) {
            Some(root) => (Some(OsStr::new(root)), rest),
            None => (None, args),
        },
        None => return None,
    };
    let (tool, args) = rest.split_first()?;
    Some(Invocation { root, tool, args })
}

fn is_arch_dir(name: &str) -> bool {
    let plain = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    };
    name.split_once('_')
        .is_some_and(|(os, arch)| plain(os) && plain(arch))
}

/// Decide what to do with a step. Only the Go toolchain's own
/// `pkg/tool/<os>_<arch>/<name>` programs are paced, and never a version
/// query (`-V`, `-V=full`), which cmd/go hashes into its action IDs. A step
/// below another kache wrapper (`KACHE_ACTIVE` set and not empty) runs as it is.
pub fn classify(tool: &OsStr, args: &[OsString], kache_active: Option<&OsStr>) -> Step {
    if kache_active.is_some_and(|value| !value.is_empty()) {
        return Step::Exec;
    }
    let Some(tool) = tool.to_str() else {
        return Step::Exec;
    };
    let mut parts = Path::new(tool)
        .components()
        .rev()
        .map(|part| part.as_os_str().to_str());
    let (Some(Some(name)), Some(Some(arch)), Some(Some("tool")), Some(Some("pkg"))) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Step::Exec;
    };
    if !is_arch_dir(arch) {
        return Step::Exec;
    }
    let name = name.to_ascii_lowercase();
    let name = name.strip_suffix(".exe").unwrap_or(&name);
    let (tool, is_link) = match name {
        "compile" => ("compile", false),
        "asm" => ("asm", false),
        "vet" => ("vet", false),
        "link" => ("link", true),
        _ => return Step::Exec,
    };
    let queries_version = |arg: &OsString| match arg.to_str() {
        Some(arg) => arg == "-V" || arg.starts_with("-V="),
        None => true,
    };
    if args.iter().any(queries_version) {
        return Step::Exec;
    }
    Step::Pace { tool, is_link }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    // Paths are built with Path::join so they hold on every host.
    fn tool(name: &str) -> OsString {
        Path::new("go")
            .join("pkg")
            .join("tool")
            .join("linux_amd64")
            .join(name)
            .into()
    }

    #[test]
    fn help_is_asked_only_by_the_first_argument() {
        assert!(wants_help(&os(&["--help"])) && wants_help(&os(&["-h", "x"])));
        assert!(!wants_help(&[]) && !wants_help(&os(&["/t/compile", "--help"])));
    }

    #[test]
    fn classify_paces_compile_asm_vet_and_link() {
        for (name, plain, link) in [
            ("compile", "compile", false),
            ("asm", "asm", false),
            ("vet", "vet", false),
            ("link", "link", true),
            ("compile.exe", "compile", false),
            ("LINK.EXE", "link", true),
        ] {
            assert_eq!(
                classify(&tool(name), &[], None),
                Step::Pace {
                    tool: plain,
                    is_link: link
                },
                "{name}"
            );
        }
        // A toolchain cmd/go switched to (GOTOOLCHAIN=auto) runs its tools from the module cache.
        let switched = Path::new("m")
            .join("golang.org")
            .join("toolchain@v0.0.1-go1.99.0.linux-amd64")
            .join("pkg")
            .join("tool")
            .join("linux_amd64")
            .join("compile");
        assert_eq!(
            classify(switched.as_os_str(), &[], None),
            Step::Pace {
                tool: "compile",
                is_link: false
            }
        );
    }

    #[test]
    fn classify_execs_queries_other_tools_and_other_shapes() {
        for argv in [vec!["-V=full"], vec!["-V"], vec!["-o", "x", "-V=full"]] {
            assert_eq!(classify(&tool("compile"), &os(&argv), None), Step::Exec);
        }
        for name in ["cgo", "cover", "preprofile", "compiler"] {
            assert_eq!(classify(&tool(name), &[], None), Step::Exec);
        }
        for path in [
            "link",
            "/usr/bin/cc",
            "/x/pkg/tool/linux/compile",
            "/x/pkg/tool/_amd64/compile",
            "/x/pkg/tool/Linux_amd64/compile",
            "/x/pkg/bin/linux_amd64/compile",
            "/x/vettool",
        ] {
            assert_eq!(classify(OsStr::new(path), &[], None), Step::Exec, "{path}");
        }
    }

    #[test]
    fn classify_treats_an_empty_kache_active_as_unset() {
        assert!(matches!(
            classify(&tool("compile"), &[], Some(OsStr::new(""))),
            Step::Pace { .. }
        ));
        assert_eq!(
            classify(&tool("compile"), &[], Some(OsStr::new("1"))),
            Step::Exec
        );
    }

    #[cfg(unix)]
    #[test]
    fn classify_execs_non_utf8_argv() {
        use std::os::unix::ffi::OsStringExt;
        assert_eq!(
            classify(&tool("compile"), &[OsString::from_vec(vec![0xff])], None),
            Step::Exec
        );
    }

    #[test]
    fn parse_reads_root_only_first() {
        let args = os(&["--root=/w", "/t/compile", "--root=/x"]);
        let parsed = parse(&args).unwrap();
        assert_eq!(
            (parsed.root, parsed.tool),
            (Some(OsStr::new("/w")), OsStr::new("/t/compile"))
        );
        assert_eq!(parsed.args, &os(&["--root=/x"])[..]);
        assert!(parse(&os(&["--root=/w"])).is_none());
        assert!(parse(&[]).is_none());
        assert_eq!(parse(&os(&["/t/link"])).unwrap().root, None);
    }
}
