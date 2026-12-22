//! Keeps the values of environment variables a crate reads with `env!` or
//! `option_env!` out of what Kache records about a compile.
//!
//! rustc writes each one into its dep-info as `# env-dep:NAME=value`, and
//! Cargo compares it on the next build. A program that only takes the
//! length of a token holds no trace of it, but the dep-info would carry it to
//! everyone who can read a shared cache. The stored file holds
//! [`WITHHELD`] instead and a restore writes this build's value back; the key
//! already ties the entry to an equal one. An input prediction holds a digest.
//!
//! This is no reason to pass secrets to a compile: a value the code uses is in
//! the artifact, a library's metadata can hold one it does not, and a short
//! one can be guessed from its digest.

use anyhow::{Context, Result};
use kache_config::invocation::InvocationEnv;
use std::borrow::Cow;
use std::ffi::OsStr;

const LINE: &str = "# env-dep:";
/// Stands for a value in a stored dep-info file. rustc doubles every backslash
/// of a value, so it never writes this one.
const WITHHELD: &str = r"\kache-env-value";
/// Starts a recorded digest. No environment value holds a NUL.
const DIGEST: &str = "\0blake3:";

/// Whether Cargo sets `name` for every compile from the manifest and its own
/// layout. These hold nothing private, most crates read one, and leaving them
/// alone keeps those crates' keys.
fn set_by_cargo(name: &str) -> bool {
    // Named one by one: a job may well have a `CARGO_PKG_TOKEN`.
    const NAMES: [&str; 23] = [
        "CARGO",
        "CARGO_BIN_NAME",
        "CARGO_CRATE_NAME",
        "CARGO_MANIFEST_DIR",
        "CARGO_MANIFEST_LINKS",
        "CARGO_MANIFEST_PATH",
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
        "CARGO_PKG_VERSION_MAJOR",
        "CARGO_PKG_VERSION_MINOR",
        "CARGO_PKG_VERSION_PATCH",
        "CARGO_PKG_VERSION_PRE",
        "CARGO_PRIMARY_PACKAGE",
        // `cargo clippy`'s lint arguments, which every Clippy unit reports.
        "CLIPPY_ARGS",
        "OUT_DIR",
    ];
    NAMES.contains(&name) || name.starts_with("CARGO_BIN_EXE_")
}

/// Whether the stored dep-info leaves `value` out. Only when `env` has the
/// same one: a restore reads it from there. One set by `--env-set` is not
/// there, and is on the command line anyway.
pub(crate) fn withheld(name: &str, value: &str, env: &InvocationEnv) -> bool {
    !set_by_cargo(name) && env.var_os(name).as_deref() == Some(OsStr::new(value))
}

/// Rewrite the value of each environment line. `None` keeps the line.
fn map_values(
    content: &str,
    mut value_of: impl FnMut(&str, &str) -> Result<Option<String>>,
) -> Result<String> {
    let mut out = String::with_capacity(content.len());
    for line in content.split_inclusive('\n') {
        let text = line.trim_end_matches(['\n', '\r']);
        let replaced = match text
            .strip_prefix(LINE)
            .and_then(|rest| rest.split_once('='))
        {
            Some((name, value)) => value_of(name, value)?.map(|value| (name, value)),
            None => None,
        };
        match replaced {
            Some((name, value)) => {
                out.push_str(LINE);
                out.push_str(name);
                out.push('=');
                out.push_str(&value);
                out.push_str(&line[text.len()..]);
            }
            None => out.push_str(line),
        }
    }
    Ok(out)
}

/// `content` as it may be stored.
pub(crate) fn withhold_from_dep_info(content: &str, env: &InvocationEnv) -> Result<String> {
    map_values(content, |name, escaped| {
        let value = crate::cache_key::unescape_env_dep_value(escaped);
        Ok(withheld(name, &value, env).then(|| WITHHELD.to_string()))
    })
}

/// `content` with this build's values, as rustc would have written it.
pub(crate) fn restore_in_dep_info(content: &str, env: &InvocationEnv) -> Result<String> {
    map_values(content, |name, stored| {
        if stored != WITHHELD {
            return Ok(None);
        }
        let value = env
            .var(name)
            .with_context(|| format!("restoring the dep-info value of {name}"))?;
        Ok(Some(escape(&value)))
    })
}

/// Whether `content` still lacks a value that [`restore_in_dep_info`] writes.
pub(crate) fn lacks_values(content: &str) -> bool {
    content.lines().any(|line| {
        line.strip_prefix(LINE)
            .and_then(|rest| rest.split_once('='))
            .is_some_and(|(_, value)| value == WITHHELD)
    })
}

/// rustc's escaping, which keeps a value on one line.
fn escape(value: &str) -> String {
    value
        .replace('\\', r"\\")
        .replace('\n', r"\n")
        .replace('\r', r"\r")
}

/// `value` as an input prediction records it. A path stays readable: it has
/// to be relocated, and a row that names a local one never leaves the machine.
pub(crate) fn recorded<'a>(name: &str, value: &'a str) -> Cow<'a, str> {
    if set_by_cargo(name) || std::path::Path::new(value).has_root() || value.starts_with(DIGEST) {
        return Cow::Borrowed(value);
    }
    // The name is hashed too, so equal values of two variables do not show.
    let mut hasher = blake3::Hasher::new();
    hasher.update(name.as_bytes());
    hasher.update(b"\0");
    hasher.update(value.as_bytes());
    Cow::Owned(format!("{DIGEST}{}", hasher.finalize().to_hex()))
}

/// The current value when it is the recorded one. Rows written before digests
/// hold the value itself.
pub(crate) fn matching(name: &str, recorded_value: &str, current: &OsStr) -> Option<String> {
    let current = current.to_str()?;
    (current == recorded_value
        || recorded_value.starts_with(DIGEST) && recorded(name, current) == recorded_value)
        .then(|| current.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(vars: &[(&str, &str)]) -> InvocationEnv {
        let mut env = InvocationEnv::capture();
        for (name, value) in vars {
            env.set(name, value);
        }
        env
    }

    const VALUE: &str = "C:\\tok\nen\r=x";
    const DEP_INFO: &str = "lib.d: src/lib.rs\n\nsrc/lib.rs:\n\n\
        # env-dep:CARGO_PKG_VERSION=1.0.0\n\
        # env-dep:KACHE_T_TOKEN=C:\\\\tok\\nen\\r=x\n\
        # env-dep:KACHE_T_UNSET\n\
        # env-dep:KACHE_T_FLAG=from-the-command-line\n";

    #[test]
    fn dep_info_is_stored_without_the_value_and_restored_with_it() {
        let env = env(&[
            ("KACHE_T_TOKEN", VALUE),
            ("CARGO_PKG_VERSION", "1.0.0"),
            ("KACHE_T_FLAG", "another value"),
        ]);
        let stored = withhold_from_dep_info(DEP_INFO, &env).unwrap();
        assert_eq!(
            stored,
            DEP_INFO.replace("C:\\\\tok\\nen\\r=x", WITHHELD),
            "only the value a restore can read back is left out"
        );
        assert!(lacks_values(&stored));
        assert!(!lacks_values(DEP_INFO));
        assert_eq!(restore_in_dep_info(&stored, &env).unwrap(), DEP_INFO);
        assert_eq!(restore_in_dep_info(DEP_INFO, &env).unwrap(), DEP_INFO);
    }

    #[test]
    fn a_withheld_value_that_is_gone_fails_the_restore() {
        let stored = format!("# env-dep:KACHE_T_SURELY_UNSET={WITHHELD}\n");
        let error = restore_in_dep_info(&stored, &env(&[])).unwrap_err();
        assert!(error.to_string().contains("KACHE_T_SURELY_UNSET"));
    }

    #[test]
    fn a_value_that_spells_the_marker_is_not_taken_for_it() {
        let env = env(&[("KACHE_T_TOKEN", "ambient")]);
        let content = format!("# env-dep:KACHE_T_TOKEN={}\n", escape(WITHHELD));
        assert_eq!(withhold_from_dep_info(&content, &env).unwrap(), content);
        assert_eq!(restore_in_dep_info(&content, &env).unwrap(), content);
    }

    #[test]
    fn a_registry_token_is_not_taken_for_a_variable_cargo_sets() {
        for name in ["CARGO_REGISTRY_TOKEN", "CARGO_PKG_TOKEN", "GIT_HASH"] {
            assert!(!set_by_cargo(name), "{name}");
        }
        for name in ["OUT_DIR", "CLIPPY_ARGS", "CARGO_BIN_EXE_tool"] {
            assert!(set_by_cargo(name), "{name}");
        }
    }

    #[test]
    fn a_recorded_digest_matches_only_its_variable_and_value() {
        let digest = recorded("TOKEN", "abc").into_owned();
        assert!(!digest.contains("abc"));
        assert_eq!(recorded("TOKEN", &digest), digest, "recorded once");
        let matching = |name, current: &str| matching(name, &digest, OsStr::new(current));
        assert_eq!(matching("TOKEN", "abc").as_deref(), Some("abc"));
        assert_eq!(matching("TOKEN", "abd"), None);
        assert_eq!(matching("OTHER", "abc"), None);
    }

    #[test]
    fn paths_and_earlier_rows_are_compared_as_they_are() {
        assert_eq!(recorded("CARGO_PKG_NAME", "x"), "x");
        assert_eq!(recorded("SCHEMA", "/ws/a.json"), "/ws/a.json");
        assert_eq!(
            matching("TOKEN", "abc", OsStr::new("abc")).as_deref(),
            Some("abc")
        );
        assert_eq!(matching("TOKEN", "abc", OsStr::new("abd")), None);
    }
}
