//! The host CPU that `target-cpu=native` resolves to.
//!
//! rustc passes `native` to LLVM, which picks a CPU name and feature set from
//! the machine the compiler runs on. The flag reads the same on every machine,
//! so a unit that uses it is keyed on the CPU as well. Otherwise a store
//! restored on another runner, or a remote shared between machines, could
//! hand out code using instructions the CPU does not have.
//!
//! The identity covers more than LLVM reads today, so a new LLVM reading more
//! cannot make two different machines look alike; the cost is fewer hits
//! between machines that differ only in what LLVM ignores. Where kache cannot
//! read the CPU (other operating systems and architectures, or under Rosetta)
//! there is no identity, and such units are compiled without the cache.

use crate::invocation::InvocationEnv;
use anyhow::{Result, bail};
use std::path::{Path, PathBuf};

/// Whether the compile resolves a CPU from the host. The last `-C target-cpu`
/// decides, else the `cpu` of a custom target spec; and `-Z tune-cpu=native`
/// resolves one too.
pub(crate) fn requests_native(
    codegen_opts: &[(String, Option<String>)],
    unstable_flags: &[String],
    target_spec: Option<&Path>,
) -> bool {
    let target_cpu = codegen_opts
        .iter()
        .rev()
        .find(|(key, _)| key.replace('_', "-") == "target-cpu")
        .map(|(_, value)| value.clone());
    let target_cpu = match target_cpu {
        Some(value) => value,
        None => target_spec.and_then(spec_cpu),
    };
    let tune_cpu = unstable_flags
        .iter()
        .rev()
        .filter_map(|flag| flag.split_once('='))
        .find(|(key, _)| key.replace('_', "-") == "tune-cpu")
        .map(|(_, value)| value);
    target_cpu.as_deref() == Some("native") || tune_cpu == Some("native")
}

/// The custom target spec rustc reads for `--target`, found as rustc finds
/// it: a path ending in `.json`, else `<target>.json` in a `RUST_TARGET_PATH`
/// directory, which is the working directory when the variable is unset.
/// rustc prefers a built-in target of the same name; reading such a file
/// anyway only keys the unit on the CPU when it did not need to be.
pub(crate) fn target_spec_path(target: &str, invocation: &InvocationEnv) -> Option<PathBuf> {
    if target.ends_with(".json") {
        return invocation
            .resolve(Path::new(target))
            .filter(|path| path.is_file());
    }
    let dirs = invocation.var_os("RUST_TARGET_PATH").unwrap_or_default();
    std::env::split_paths(&dirs)
        .filter_map(|dir| invocation.resolve(&dir.join(format!("{target}.json"))))
        .find(|path| path.is_file())
}

/// The `cpu` a custom target spec names, if it is a JSON file with one.
fn spec_cpu(path: &Path) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    let spec: serde_json::Value = serde_json::from_str(&text).ok()?;
    spec.get("cpu")?.as_str().map(str::to_string)
}

/// What `native` means on this machine.
pub(crate) fn native_identity() -> Result<String> {
    #[cfg(test)]
    if let Some(identity) = TEST_IDENTITY.with(|cell| cell.borrow().clone()) {
        return Ok(identity);
    }
    match host_fingerprint() {
        Some(identity) => Ok(identity),
        None => bail!("target-cpu=native: kache cannot identify this host's CPU"),
    }
}

/// Every cpuid leaf and subleaf, except the ones that describe a core rather
/// than the CPU: topology and APIC ids, caches and TLBs, thermal and power
/// management (leaf 6 holds the running core's feedback-table index), and
/// performance monitoring, which differ between the cores of a hybrid CPU, and the XSAVE
/// sizes, which follow what this process has enabled. Leaf 1 drops EBX (the
/// running core's id) and the stepping.
#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
fn host_fingerprint() -> Option<String> {
    #[cfg(target_arch = "x86")]
    use std::arch::x86::__cpuid_count;
    #[cfg(target_arch = "x86_64")]
    use std::arch::x86_64::__cpuid_count;

    if translated_by_rosetta() {
        // cpuid then describes Rosetta, not the chip an arm64 rustc targets.
        return None;
    }

    #[allow(unused_unsafe)]
    let cpuid = |leaf: u32, sub: u32| {
        // SAFETY: every x86 CPU Rust supports has cpuid; leaves above the
        // maxima are never asked for.
        let r = unsafe { __cpuid_count(leaf, sub) };
        [r.eax, r.ebx, r.ecx, r.edx]
    };
    let subleaves = |leaf: u32| -> u32 {
        match leaf {
            0xD => 63,
            // Leaves whose subleaf 0 EAX counts the others.
            0x7 | 0x14 | 0x17 | 0x1D | 0x1E | 0x20 | 0x24 => cpuid(leaf, 0)[0].min(15),
            _ => 3,
        }
    };
    let skipped = |leaf: u32| {
        matches!(
            leaf,
            0x2 | 0x3 | 0x4 | 0x6 | 0xA | 0xB | 0x18 | 0x1A | 0x1C | 0x1F | 0x23
        ) || matches!(
            leaf,
            0x8000_0005 | 0x8000_0006 | 0x8000_001D | 0x8000_001E | 0x8000_0026
        )
    };

    let mut words = Vec::new();
    for base in [0, 0x8000_0000u32] {
        let max = cpuid(base, 0)[0];
        if max < base {
            continue;
        }
        for leaf in base..=max.min(base + 0x40) {
            if skipped(leaf) {
                continue;
            }
            for sub in 0..=subleaves(leaf) {
                let mut regs = cpuid(leaf, sub);
                match leaf {
                    0x1 => {
                        regs[0] &= !0xF;
                        regs[1] = 0;
                    }
                    0xD => regs[1] = 0,
                    // Core counts, which differ between VM sizes.
                    0x8000_0008 => regs[2] = 0,
                    _ => {}
                }
                words.push(format!("{leaf:x}.{sub:x}:{regs:x?}"));
            }
        }
    }
    // OSXSAVE: the OS decides which vector registers it saves.
    if cpuid(1, 0)[2] & (1 << 27) != 0 {
        // SAFETY: OSXSAVE says xgetbv is available.
        let mut xcr0 = unsafe { read_xcr0() };
        if cfg!(target_os = "macos") {
            // macOS enables AVX-512 state per thread on first use; LLVM
            // treats it as available either way.
            xcr0 &= !0xE0;
        }
        words.push(format!("xcr0:{xcr0:x}"));
    }
    Some(format!("x86:{}", words.join(",")))
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[target_feature(enable = "xsave")]
fn read_xcr0() -> u64 {
    #[cfg(target_arch = "x86")]
    use std::arch::x86::_xgetbv;
    #[cfg(target_arch = "x86_64")]
    use std::arch::x86_64::_xgetbv;
    #[allow(unused_unsafe)]
    // SAFETY: the caller checked OSXSAVE.
    unsafe {
        _xgetbv(0)
    }
}

#[cfg(all(target_os = "macos", target_arch = "x86_64"))]
fn translated_by_rosetta() -> bool {
    sysctl_u32("sysctl.proc_translated") == Some(1)
}

#[cfg(all(
    any(target_arch = "x86", target_arch = "x86_64"),
    not(all(target_os = "macos", target_arch = "x86_64"))
))]
fn translated_by_rosetta() -> bool {
    false
}

/// Apple chips: the family LLVM names the CPU from, and the OS release,
/// which decides which features the kernel reports.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
fn host_fingerprint() -> Option<String> {
    let family = sysctl_u32("hw.cpufamily")?;
    let subfamily = sysctl_u32("hw.cpusubfamily").unwrap_or(0);
    let brand = sysctl_string("machdep.cpu.brand_string").unwrap_or_default();
    let release = sysctl_string("kern.osrelease").unwrap_or_default();
    Some(format!("apple:{family:x}:{subfamily:x}:{brand}:{release}"))
}

#[cfg(target_os = "macos")]
fn sysctl_u32(name: &str) -> Option<u32> {
    let name = std::ffi::CString::new(name).ok()?;
    let mut value: u32 = 0;
    let mut len = std::mem::size_of::<u32>();
    // SAFETY: `value` and `len` describe a writable u32; no new value is set.
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            (&raw mut value).cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    (rc == 0 && len == std::mem::size_of::<u32>()).then_some(value)
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
fn sysctl_string(name: &str) -> Option<String> {
    let name = std::ffi::CString::new(name).ok()?;
    let mut buf = [0u8; 256];
    let mut len = buf.len();
    // SAFETY: `buf` and `len` describe a writable buffer; no new value is set.
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            buf.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc != 0 {
        return None;
    }
    let text = &buf[..len.min(buf.len())];
    let text = text.split(|&b| b == 0).next().unwrap_or_default();
    Some(String::from_utf8_lossy(text).into_owned())
}

/// Arm Linux: LLVM names the CPU from the last core listed in
/// `/proc/cpuinfo` and takes the first core's features, so every core's
/// lines are kept in the kernel's order.
#[cfg(all(target_os = "linux", any(target_arch = "aarch64", target_arch = "arm")))]
fn host_fingerprint() -> Option<String> {
    let text = std::fs::read_to_string("/proc/cpuinfo").ok()?;
    let lines = cpuinfo_identity_lines(&text);
    (!lines.is_empty()).then(|| format!("cpuinfo:{}", lines.join(";")))
}

#[cfg(any(
    test,
    all(target_os = "linux", any(target_arch = "aarch64", target_arch = "arm"))
))]
fn cpuinfo_identity_lines(text: &str) -> Vec<String> {
    const KEYS: &[&str] = &[
        "processor",
        "CPU implementer",
        "CPU architecture",
        "CPU variant",
        "CPU part",
        "CPU revision",
        "Features",
        "Hardware",
    ];
    text.lines()
        .filter_map(|line| {
            let (key, value) = line.split_once(':')?;
            let key = key.trim();
            KEYS.contains(&key)
                .then(|| format!("{key}={}", value.trim()))
        })
        .collect()
}

#[cfg(not(any(
    target_arch = "x86",
    target_arch = "x86_64",
    all(target_os = "macos", target_arch = "aarch64"),
    all(target_os = "linux", any(target_arch = "aarch64", target_arch = "arm"))
)))]
fn host_fingerprint() -> Option<String> {
    None
}

#[cfg(test)]
thread_local! {
    static TEST_IDENTITY: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };
}

/// Make [`native_identity`] answer `identity` on this thread while the guard
/// lives.
#[cfg(test)]
pub(crate) fn override_identity(identity: &str) -> impl Drop {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            TEST_IDENTITY.with(|cell| *cell.borrow_mut() = None);
        }
    }
    TEST_IDENTITY.with(|cell| *cell.borrow_mut() = Some(identity.to_string()));
    Reset
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(pairs: &[(&str, &str)]) -> Vec<(String, Option<String>)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), Some(v.to_string())))
            .collect()
    }

    #[test]
    fn the_last_target_cpu_decides() {
        let native = |pairs: &[(&str, &str)]| requests_native(&opts(pairs), &[], None);
        assert!(native(&[("target-cpu", "native")]));
        assert!(native(&[("target_cpu", "native")]));
        assert!(!native(&[
            ("target-cpu", "native"),
            ("target-cpu", "x86-64-v3")
        ]));
        assert!(native(&[
            ("target-cpu", "x86-64-v3"),
            ("target-cpu", "native")
        ]));
        assert!(!native(&[("opt-level", "3")]));
    }

    #[test]
    fn tune_cpu_native_counts() {
        let flags = ["tune-cpu=native".to_string()];
        assert!(requests_native(&[], &flags, None));
        let flags = [
            "tune-cpu=native".to_string(),
            "tune-cpu=generic".to_string(),
        ];
        assert!(!requests_native(&[], &flags, None));
    }

    #[test]
    fn a_custom_target_spec_can_ask_for_native() {
        let dir = tempfile::tempdir().unwrap();
        let spec = dir.path().join("board.json");
        std::fs::write(&spec, r#"{"arch": "x86_64", "cpu": "native"}"#).unwrap();
        assert!(requests_native(&[], &[], Some(&spec)));
        // A target-cpu on the command line replaces the spec's.
        let named = opts(&[("target-cpu", "x86-64-v3")]);
        assert!(!requests_native(&named, &[], Some(&spec)));

        std::fs::write(&spec, r#"{"arch": "x86_64", "cpu": "x86-64-v2"}"#).unwrap();
        assert!(!requests_native(&[], &[], Some(&spec)));
    }

    #[test]
    fn a_named_custom_target_is_found_where_rustc_looks() {
        let dir = tempfile::tempdir().unwrap();
        let specs = dir.path().join("specs");
        std::fs::create_dir(&specs).unwrap();
        std::fs::write(specs.join("board.json"), r#"{"cpu": "native"}"#).unwrap();
        std::fs::write(dir.path().join("local.json"), "{}").unwrap();
        let mut invocation = InvocationEnv::from_parts(
            Vec::<(std::ffi::OsString, std::ffi::OsString)>::new(),
            Some(dir.path().to_path_buf()),
            None,
            std::env::temp_dir(),
        );
        // Unset, only the working directory is searched.
        assert_eq!(target_spec_path("board", &invocation), None);
        assert_eq!(
            target_spec_path("local", &invocation),
            Some(dir.path().join("local.json"))
        );
        assert_eq!(
            target_spec_path("specs/board.json", &invocation),
            Some(specs.join("board.json"))
        );
        invocation.set("RUST_TARGET_PATH", "specs");
        let found = target_spec_path("board", &invocation).unwrap();
        assert_eq!(found, specs.join("board.json"));
        assert!(requests_native(&[], &[], Some(&found)));
        assert_eq!(
            target_spec_path("x86_64-unknown-linux-gnu", &invocation),
            None
        );
    }

    #[test]
    fn this_host_has_a_stable_identity() {
        if cfg!(any(
            target_arch = "x86_64",
            all(target_os = "macos", target_arch = "aarch64"),
            all(target_os = "linux", target_arch = "aarch64")
        )) && !cfg!(all(target_os = "macos", target_arch = "x86_64"))
        {
            let first = host_fingerprint().expect("hosts kache ships for have an identity");
            // The same on whichever core this thread lands on.
            for _ in 0..64 {
                std::thread::yield_now();
                assert_eq!(host_fingerprint().unwrap(), first);
            }
            let other_thread = std::thread::spawn(host_fingerprint).join().unwrap();
            assert_eq!(other_thread.unwrap(), first);
        }
    }

    #[test]
    fn cpuinfo_keeps_the_kernel_order() {
        // LLVM names the CPU from the last core, so these two hosts differ.
        let little_last = "processor\t: 0\nBogoMIPS\t: 50.00\nCPU part\t: 0xd0b\n\n\
                           processor\t: 1\nBogoMIPS\t: 48.00\nCPU part\t: 0xd05\n";
        let big_last = "processor\t: 0\nBogoMIPS\t: 50.00\nCPU part\t: 0xd05\n\n\
                        processor\t: 1\nBogoMIPS\t: 48.00\nCPU part\t: 0xd0b\n";
        assert_eq!(
            cpuinfo_identity_lines(little_last),
            [
                "processor=0",
                "CPU part=0xd0b",
                "processor=1",
                "CPU part=0xd05"
            ]
        );
        assert_ne!(
            cpuinfo_identity_lines(little_last),
            cpuinfo_identity_lines(big_last)
        );
    }
}
