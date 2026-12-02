//! Go's row in the lexical half of the toolchain registry.

use std::ffi::{OsStr, OsString};
use std::path::Path;

use super::{Driver, Step, StepHook, Toolchain};

pub const DRIVER: Driver = Driver {
    name: "go",
    real_env: "KACHE_REAL_GO",
    depth_env: "KACHE_GO_SHIM_DEPTH",
    optional: true,
};

/// The program of go's `-toolexec` flag.
pub const TOOLEXEC: StepHook = StepHook {
    command: "go-toolexec",
    classify,
};

pub const TOOLCHAIN: Toolchain = Toolchain {
    id: "go",
    drivers: &[DRIVER],
    step_hooks: &[TOOLEXEC],
};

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
/// query (`-V`, `-V=full`), which cmd/go hashes into its action IDs.
fn classify(tool: &OsStr, args: &[OsString]) -> Step {
    let Some(tool) = tool.to_str() else {
        return Step::Direct;
    };
    let mut parts = Path::new(tool)
        .components()
        .rev()
        .map(|part| part.as_os_str().to_str());
    let (Some(Some(name)), Some(Some(arch)), Some(Some("tool")), Some(Some("pkg"))) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Step::Direct;
    };
    if !is_arch_dir(arch) {
        return Step::Direct;
    }
    let name = name.to_ascii_lowercase();
    let name = name.strip_suffix(".exe").unwrap_or(&name);
    let (kind, is_link) = match name {
        "compile" => ("compile", false),
        "asm" => ("asm", false),
        "vet" => ("vet", false),
        "link" => ("link", true),
        _ => return Step::Direct,
    };
    let queries_version = |arg: &OsString| match arg.to_str() {
        Some(arg) => arg == "-V" || arg.starts_with("-V="),
        None => true,
    };
    if args.iter().any(queries_version) {
        return Step::Direct;
    }
    Step::Pace { kind, is_link }
}

#[cfg(test)]
mod tests {
    use super::super::{direct_step, driver, step_hook};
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
                classify(&tool(name), &[]),
                Step::Pace {
                    kind: plain,
                    is_link: link
                },
                "{name}"
            );
        }
        assert_eq!(
            classify(&tool("compile"), &os(&["-o", "x", "-p", "main", "-Vet"])),
            Step::Pace {
                kind: "compile",
                is_link: false
            }
        );
        // A toolchain cmd/go switched to (GOTOOLCHAIN=auto) runs its tools from the module cache.
        let switched = Path::new("m")
            .join("golang.org")
            .join("toolchain@v0.0.1-go1.99.0.linux-amd64")
            .join("pkg")
            .join("tool")
            .join("linux_amd64")
            .join("compile");
        assert_eq!(
            classify(switched.as_os_str(), &[]),
            Step::Pace {
                kind: "compile",
                is_link: false
            }
        );
    }

    #[test]
    fn classify_execs_queries_other_tools_and_other_shapes() {
        for argv in [vec!["-V=full"], vec!["-V"], vec!["-o", "x", "-V=full"]] {
            assert_eq!(classify(&tool("compile"), &os(&argv)), Step::Direct);
        }
        for name in ["cgo", "cover", "preprofile", "compiler"] {
            assert_eq!(classify(&tool(name), &[]), Step::Direct);
        }
        for path in [
            "link",
            "/usr/bin/cc",
            "/x/pkg/tool/linux/compile",
            "/x/pkg/tool/_amd64/compile",
            "/x/pkg/tool/linux_/compile",
            "/x/pkg/tool/Linux_amd64/compile",
            "/x/pkg/tool/linux_AMD64/compile",
            "/x/pkg/tool/linux-amd64/compile",
            "/x/pkg/bin/linux_amd64/compile",
            "/x/lib/tool/linux_amd64/compile",
            "/x/vettool",
        ] {
            assert_eq!(classify(OsStr::new(path), &[]), Step::Direct, "{path}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn classify_execs_non_utf8_argv() {
        use std::os::unix::ffi::OsStringExt;
        assert_eq!(
            classify(&tool("compile"), &[OsString::from_vec(vec![0xff])]),
            Step::Direct
        );
        let mut path = tool("compile").into_vec();
        path.insert(0, 0xff);
        assert_eq!(classify(&OsString::from_vec(path), &[]), Step::Direct);
    }

    #[test]
    fn the_hook_is_registered_under_its_command() {
        let hook = step_hook(OsStr::new("go-toolexec")).expect("the hook is registered");
        assert_eq!(hook.command, "go-toolexec");
        assert_eq!(
            (hook.classify)(&tool("link"), &[]),
            Step::Pace {
                kind: "link",
                is_link: true
            }
        );
        assert_eq!(TOOLEXEC.command, "go-toolexec");
        assert_eq!(TOOLCHAIN.id, "go");
        assert_eq!(TOOLCHAIN.step_hooks.len(), 1);
    }

    #[test]
    fn the_go_row_names_its_variables() {
        assert_eq!(driver("go"), Some(&DRIVER));
        assert_eq!(DRIVER.name, "go");
        assert_eq!(DRIVER.real_env, "KACHE_REAL_GO");
        assert_eq!(DRIVER.depth_env, "KACHE_GO_SHIM_DEPTH");
        assert!(driver("go").is_some_and(|row| row.optional));
        assert_eq!(TOOLCHAIN.drivers, [DRIVER]);
        for name in ["Go", "go.exe", "gofmt", ""] {
            assert_eq!(driver(name), None, "{name:?}");
        }
    }

    #[test]
    fn a_direct_step_of_the_real_registry_is_returned() {
        let argv = os(&["kache", "go-toolexec", "/t/other", "-x"]);
        let call = direct_step(&argv, || None).expect("a tool the hook leaves alone");
        assert_eq!((call.root, call.tool), (None, OsStr::new("/t/other")));
        assert_eq!(call.args, &os(&["-x"])[..]);
    }
}
