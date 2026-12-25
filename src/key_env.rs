//! The environment variables and working directory a rustc cache key reads.
//!
//! [`crate::cache_key::compute_cache_key_with_outputs`] reads them from a
//! [`KeyEnv`], never from the process. The wrapper captures one per
//! invocation.
//!
//! This is not yet enough to compute a key for another process. Configured
//! `key_env_vars`, input predictions and the path normalizer still read the
//! environment and working directory of the process that computes the key, so
//! a daemon keying another process's invocation would fold its own values.

use std::cell::Cell;
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

/// Every variable key computation reads by name. A read of a name missing
/// here fails in debug builds (see [`KeyEnv::var_os`]), so adding a read means
/// adding the name.
pub(crate) const KEY_ENV_VARS: &[&str] = &[
    "CARGO_ENCODED_RUSTFLAGS",
    "CARGO_MANIFEST_DIR",
    "CARGO_PKG_AUTHORS",
    "CARGO_PKG_DESCRIPTION",
    "CARGO_PKG_HOMEPAGE",
    "CARGO_PKG_LICENSE",
    "CARGO_PKG_LICENSE_FILE",
    "CARGO_PKG_NAME",
    "CARGO_PKG_README",
    "CARGO_PKG_REPOSITORY",
    "CARGO_PKG_RUST_VERSION",
    "CARGO_PKG_VERSION",
    "CLIPPY_ARGS",
    "CLIPPY_CONF_DIR",
    "CLIPPY_DISABLE_DOCS_LINKS",
    "IPHONEOS_DEPLOYMENT_TARGET",
    "KACHE_VERIFY_INPUT_PREDICTIONS",
    "LIBRARY_PATH",
    "MACOSX_DEPLOYMENT_TARGET",
    "NIX_LDFLAGS",
    "OUT_DIR",
    "RUSTC_BOOTSTRAP",
    "RUSTFLAGS",
    "SDKROOT",
    "TVOS_DEPLOYMENT_TARGET",
    "WATCHOS_DEPLOYMENT_TARGET",
    "XROS_DEPLOYMENT_TARGET",
];

/// The one family the key reads by prefix: Cargo's `CARGO_CFG_*` variables.
const CARGO_CFG_PREFIX: &str = "CARGO_CFG_";

/// Set by Cargo only while it compiles an integration test or a benchmark.
const TARGET_TMPDIR: &str = "CARGO_TARGET_TMPDIR";
const BIN_EXE_PREFIX: &str = "CARGO_BIN_EXE_";

/// A snapshot of the variables in [`KEY_ENV_VARS`], the `CARGO_CFG_*` family,
/// the target paths Cargo gives an integration test, and the working
/// directory.
#[derive(Debug, Default)]
pub(crate) struct KeyEnv {
    vars: Vec<(&'static str, OsString)>,
    cargo_cfgs: Vec<(OsString, OsString)>,
    test_paths: Vec<(String, OsString)>,
    cwd: Option<PathBuf>,
    /// Set when a read named a variable missing from [`KEY_ENV_VARS`].
    undeclared_read: Cell<bool>,
}

impl KeyEnv {
    /// Read the snapshot from this process.
    #[cfg(test)]
    pub(crate) fn capture() -> Self {
        Self::from_invocation(&crate::invocation::InvocationEnv::capture())
    }

    pub(crate) fn from_invocation(env: &crate::invocation::InvocationEnv) -> Self {
        Self::from_parts(env.vars_os(), env.cwd().map(Path::to_path_buf))
    }

    /// Build the snapshot from another process's environment and working
    /// directory. Variables the key does not read are dropped.
    pub(crate) fn from_parts<N, V>(
        vars: impl IntoIterator<Item = (N, V)>,
        cwd: Option<PathBuf>,
    ) -> Self
    where
        N: Into<OsString>,
        V: Into<OsString>,
    {
        let mut env = Self {
            cwd,
            ..Self::default()
        };
        for (name, value) in vars {
            let name = name.into();
            if let Some(declared) = declared_name(&name) {
                env.vars.push((declared, value.into()));
            } else if name.to_string_lossy().starts_with(CARGO_CFG_PREFIX) {
                env.cargo_cfgs.push((name, value.into()));
            } else if let Some(name) = name
                .to_str()
                .filter(|name| *name == TARGET_TMPDIR || name.starts_with(BIN_EXE_PREFIX))
            {
                env.test_paths.push((name.to_owned(), value.into()));
            }
        }
        env.test_paths.retain(|(_, value)| !value.is_empty());
        env.test_paths.sort();
        env
    }

    /// The value of `name`, which must be listed in [`KEY_ENV_VARS`].
    ///
    /// A name missing from the list reads as unset and marks the snapshot, and
    /// [`crate::cache_key::compute_cache_key_with_outputs`] then refuses to
    /// return a key: an input the snapshot never captured must not drop out
    /// of the key.
    pub(crate) fn var_os(&self, name: &str) -> Option<OsString> {
        if !KEY_ENV_VARS.contains(&name) {
            self.undeclared_read.set(true);
            return None;
        }
        self.vars
            .iter()
            .find(|(declared, _)| *declared == name)
            .map(|(_, value)| value.clone())
    }

    /// Whether any read named a variable missing from [`KEY_ENV_VARS`].
    pub(crate) fn read_undeclared(&self) -> bool {
        self.undeclared_read.get()
    }

    /// [`Self::var_os`] as UTF-8, `None` when unset or not Unicode, like
    /// `std::env::var(name).ok()`.
    pub(crate) fn var(&self, name: &str) -> Option<String> {
        self.var_os(name)?.into_string().ok()
    }

    /// Every `CARGO_CFG_*` variable, in no particular order.
    pub(crate) fn cargo_cfgs(&self) -> impl Iterator<Item = (OsString, OsString)> + '_ {
        self.cargo_cfgs.iter().cloned()
    }

    /// `CARGO_TARGET_TMPDIR` and the `CARGO_BIN_EXE_*` variables, sorted, when
    /// Cargo compiles an integration test or a benchmark. Empty for any other
    /// unit: a Cargo that a test starts inherits `CARGO_BIN_EXE_*`, and its
    /// dependencies must keep their keys.
    pub(crate) fn test_paths(&self) -> &[(String, OsString)] {
        if self
            .test_paths
            .iter()
            .any(|(name, _)| name == TARGET_TMPDIR)
        {
            &self.test_paths
        } else {
            &[]
        }
    }

    /// The working directory, `None` when it could not be read.
    pub(crate) fn cwd(&self) -> Option<&Path> {
        self.cwd.as_deref()
    }
}

/// The [`KEY_ENV_VARS`] entry `name` refers to. Windows variable names are
/// case-insensitive, as `std::env::var_os` treats them there.
fn declared_name(name: &OsStr) -> Option<&'static str> {
    let name = name.to_str()?;
    KEY_ENV_VARS.iter().copied().find(|declared| {
        if cfg!(windows) {
            declared.eq_ignore_ascii_case(name)
        } else {
            *declared == name
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_declared_variables_and_the_cargo_cfg_family() {
        let env = KeyEnv::from_parts(
            [
                ("OUT_DIR", "/t/out"),
                ("PATH", "/usr/bin"),
                ("CARGO_CFG_UNIX", ""),
                ("CARGO_PRIMARY_PACKAGE", "1"),
            ],
            Some(PathBuf::from("/work")),
        );
        assert_eq!(env.var_os("OUT_DIR"), Some(OsString::from("/t/out")));
        assert_eq!(env.var("OUT_DIR").as_deref(), Some("/t/out"));
        assert_eq!(env.var_os("RUSTFLAGS"), None);
        assert_eq!(
            env.cargo_cfgs().collect::<Vec<_>>(),
            vec![(OsString::from("CARGO_CFG_UNIX"), OsString::new())]
        );
        assert_eq!(
            env.vars.len(),
            1,
            "PATH and CARGO_PRIMARY_PACKAGE are dropped"
        );
        assert_eq!(env.cwd(), Some(Path::new("/work")));
    }

    #[test]
    fn test_paths_need_the_variable_only_a_test_compile_has() {
        let paths = |vars: &[(&str, &str)]| {
            let env = KeyEnv::from_parts(vars.iter().copied(), None);
            env.test_paths()
                .iter()
                .map(|(name, value)| format!("{name}={}", value.to_str().unwrap()))
                .collect::<Vec<_>>()
        };
        let tool = ("CARGO_BIN_EXE_tool", "/t/debug/tool");
        assert_eq!(
            paths(&[("CARGO_TARGET_TMPDIR", "/t/tmp"), tool, ("CARGO", "/c")]),
            [
                "CARGO_BIN_EXE_tool=/t/debug/tool",
                "CARGO_TARGET_TMPDIR=/t/tmp"
            ]
        );
        assert!(paths(&[tool]).is_empty(), "inherited by a nested Cargo");
        assert!(paths(&[tool, ("CARGO_TARGET_TMPDIR", "")]).is_empty());
    }

    #[test]
    fn a_variable_reads_its_own_value() {
        let env = KeyEnv::from_parts([("RUSTFLAGS", "-a"), ("SDKROOT", "/sdk")], None);
        assert_eq!(env.var("RUSTFLAGS").as_deref(), Some("-a"));
        assert_eq!(env.var("SDKROOT").as_deref(), Some("/sdk"));
        assert_eq!(env.cwd(), None);
    }

    #[cfg(unix)]
    #[test]
    fn a_non_unicode_value_is_unset_as_text() {
        use std::os::unix::ffi::OsStringExt;
        let raw = OsString::from_vec(vec![b'a', 0xff]);
        let env = KeyEnv::from_parts([(OsString::from("RUSTFLAGS"), raw.clone())], None);
        assert_eq!(env.var_os("RUSTFLAGS"), Some(raw));
        assert_eq!(env.var("RUSTFLAGS"), None);
    }

    #[cfg(windows)]
    #[test]
    fn windows_names_match_without_case() {
        let env = KeyEnv::from_parts([("RustFlags", "-a")], None);
        assert_eq!(env.var("RUSTFLAGS").as_deref(), Some("-a"));
    }

    #[cfg(not(windows))]
    #[test]
    fn unix_names_match_with_case() {
        let env = KeyEnv::from_parts([("RustFlags", "-a")], None);
        assert_eq!(env.var("RUSTFLAGS"), None);
    }

    #[test]
    fn capture_reads_this_process() {
        let _lock = crate::test_support::process_state_test_lock();
        let _declared = crate::config::tests::set_env_for_test(
            "KACHE_VERIFY_INPUT_PREDICTIONS",
            Some(OsStr::new("captured")),
        );
        let _cfg = crate::config::tests::set_env_for_test(
            "CARGO_CFG_KACHE_CAPTURE_TEST",
            Some(OsStr::new("1")),
        );
        let env = KeyEnv::capture();
        assert_eq!(
            env.var("KACHE_VERIFY_INPUT_PREDICTIONS").as_deref(),
            Some("captured")
        );
        assert!(
            env.cargo_cfgs()
                .any(|(name, value)| name == "CARGO_CFG_KACHE_CAPTURE_TEST" && value == "1")
        );
        assert_eq!(env.cwd(), std::env::current_dir().ok().as_deref());
    }

    #[test]
    fn an_undeclared_read_is_unset_and_marks_the_snapshot() {
        let env = KeyEnv::from_parts([("PATH", "/usr/bin"), ("RUSTFLAGS", "-a")], None);
        assert_eq!(env.var("RUSTFLAGS").as_deref(), Some("-a"));
        assert!(!env.read_undeclared(), "a declared read leaves it clear");
        assert_eq!(env.var_os("PATH"), None);
        assert!(env.read_undeclared());
    }
}
