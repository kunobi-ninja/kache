//! Compiles the build-script launcher (`launcher/build_script.rs`) for the
//! target kache is being built for. `src/build_script.rs` embeds the binary and
//! installs a copy wherever Cargo expects a build script it caches.

use std::path::{Path, PathBuf};

#[path = "launcher/compile.rs"]
mod launcher;

const SOURCE: &str = "launcher/build_script.rs";
const WINDOWS_SOURCE: &str = "launcher/build_script_windows.rs";

fn main() {
    println!("cargo:rerun-if-changed={SOURCE}");
    println!("cargo:rerun-if-changed=launcher/compile.rs");
    let out =
        PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR")).join("build-script-launcher");
    // Launchers are installed on Unix and Windows; elsewhere nothing reads the bytes.
    let windows = std::env::var_os("CARGO_CFG_WINDOWS").is_some();
    if !windows && std::env::var_os("CARGO_CFG_UNIX").is_none() {
        std::fs::write(&out, b"").expect("writing the empty launcher");
        return;
    }

    let rustc = std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    let target = std::env::var("TARGET").expect("TARGET");
    let mut link_options = Vec::new();
    // Link the launcher the way Cargo links kache for this target.
    if let Some(linker) = std::env::var_os("RUSTC_LINKER") {
        let mut flag = std::ffi::OsString::from("linker=");
        flag.push(linker);
        link_options.push("-C".into());
        link_options.push(flag);
    }
    let encoded = std::env::var("CARGO_ENCODED_RUSTFLAGS").unwrap_or_default();
    let rustflags = || encoded.split('\x1f').filter(|flag| !flag.is_empty());
    link_options.extend(
        link_flags(rustflags())
            .into_iter()
            .map(std::ffi::OsString::from),
    );
    if windows {
        println!("cargo:rerun-if-changed={WINDOWS_SOURCE}");
        // A cross build finds the Windows SDK and CRT through `-L`.
        link_options.extend(
            search_paths(rustflags())
                .into_iter()
                .map(std::ffi::OsString::from),
        );
        if std::env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
            // No PDB and no link timestamp: the launcher's bytes must not
            // depend on where or when kache was built.
            link_options.extend(["-Clink-arg=/DEBUG:NONE".into(), "-Clink-arg=/Brepro".into()]);
        }
        let result = std::process::Command::new(&rustc)
            .args(["--edition", "2024", "--crate-type", "bin"])
            .args(["--crate-name", "kache_build_script_launcher"])
            .args(["--target", &target])
            .args(["-Copt-level=s", "-Cpanic=abort", "-Ccodegen-units=1"])
            .args(["-Cdebuginfo=0", "-Cstrip=symbols"])
            .args(&link_options)
            .arg("-o")
            .arg(&out)
            .arg(WINDOWS_SOURCE)
            .output()
            .expect("running rustc for the build-script launcher");
        assert!(
            result.status.success(),
            "compiling {WINDOWS_SOURCE} for {target} failed: {}\n{}",
            result.status,
            String::from_utf8_lossy(&result.stderr)
        );
        return;
    }
    // The launcher's own `link(name = "c")` puts libc before the standard
    // rlibs on the link line. nixpkgs builds compiler_builtins' C code with a
    // stack protector, and on aarch64 glibc exports `__stack_chk_guard` from
    // ld.so, which the linker then cannot reach (NixOS/nixpkgs#561411). A
    // std binary gets libc again after its rlibs; this one needs it asked for.
    if target_is_glibc() {
        link_options.extend(["-C".into(), "link-arg=-lc".into()]);
    }

    let result = launcher::build(&rustc, &target, Path::new(SOURCE), &out, &link_options)
        .expect("running rustc for the build-script launcher");
    assert!(
        result.status.success(),
        "compiling {SOURCE} for {target} failed: {}\n{}",
        result.status,
        String::from_utf8_lossy(&result.stderr)
    );
}

/// Whether Cargo is building for a glibc Linux target.
fn target_is_glibc() -> bool {
    let cfg = |name: &str| std::env::var(name).unwrap_or_default();
    cfg("CARGO_CFG_TARGET_OS") == "linux" && cfg("CARGO_CFG_TARGET_ENV") == "gnu"
}

/// The `-L` options from the target's rustflags, each as one argument.
fn search_paths<'a>(mut flags: impl Iterator<Item = &'a str>) -> Vec<String> {
    let mut kept = Vec::new();
    while let Some(flag) = flags.next() {
        match flag.strip_prefix("-L") {
            Some("") => kept.extend(flags.next().map(|path| format!("-L{path}"))),
            Some(_) => kept.push(flag.to_string()),
            None => {}
        }
    }
    kept
}

/// The `-C` options from the target's rustflags that decide how a binary
/// links. Everything else (coverage instrumentation, lints, cfgs) is kache's
/// own business, not the launcher's.
fn link_flags<'a>(mut flags: impl Iterator<Item = &'a str>) -> Vec<String> {
    const LINK_OPTIONS: &[&str] = &[
        "linker",
        "linker-flavor",
        "link-arg",
        "link-args",
        "link-self-contained",
        "target-feature",
    ];
    let mut kept = Vec::new();
    while let Some(flag) = flags.next() {
        let option = match flag.strip_prefix("-C") {
            Some("") => match flags.next() {
                Some(option) => option,
                None => break,
            },
            Some(option) => option,
            None => continue,
        };
        let name = option.split_once('=').map_or(option, |(name, _)| name);
        if LINK_OPTIONS.contains(&name) {
            kept.push(format!("-C{option}"));
        }
    }
    kept
}
