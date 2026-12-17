//! sqlx query macros in online mode check each query against a live
//! database. The schema they read is not a compile input kache can see, so a
//! cached result could carry an old schema's types. Such compiles run
//! uncached. Offline mode reads `.sqlx` files, which `extra_inputs` can key.

use crate::args::ExternDep;
use crate::invocation::InvocationEnv;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

pub(crate) const REASON: &str =
    "sqlx query macros read a live database (DATABASE_URL set, SQLX_OFFLINE not true)";

/// `Some` when the crate can expand sqlx query macros against a database.
/// Only crates with a direct `sqlx` or `sqlx_macros` dependency are checked,
/// renamed or not.
pub(crate) fn bypass_reason(externs: &[ExternDep], invocation: &InvocationEnv) -> Option<String> {
    if !externs.iter().any(is_sqlx) {
        return None;
    }
    // Only the process environment proves offline mode. sqlx releases read
    // different `.env` files, so a file's `SQLX_OFFLINE` may not be the one
    // the macros see.
    if invocation
        .var_os("SQLX_OFFLINE")
        .is_some_and(|value| truthy(&value.to_string_lossy()))
    {
        return None;
    }
    let manifest_dir = invocation.var_os("CARGO_MANIFEST_DIR").map(PathBuf::from);
    // A config or `.env` file that exists but cannot be read leaves the URL
    // unknown, so the compile runs uncached.
    let live = database_url_vars(manifest_dir.as_deref())
        .and_then(|url_vars| {
            let in_files = dotenv_urls(
                &dotenv_dirs(manifest_dir.as_deref(), invocation.cwd()),
                &url_vars,
            )?;
            // A process value, even an empty one, hides the files' value.
            Some(url_vars.iter().any(|name| match invocation.var_os(name) {
                Some(value) => !value.is_empty(),
                None => in_files.contains(name),
            }))
        })
        .unwrap_or(true);
    live.then(|| REASON.to_string())
}

/// A dependency on sqlx itself or on its macros, by name or by artifact.
fn is_sqlx(dep: &ExternDep) -> bool {
    let named = |name: &str| matches!(name, "sqlx" | "sqlx_macros");
    named(&dep.name)
        || dep
            .path
            .as_deref()
            .and_then(Path::file_name)
            .and_then(|file| file.to_str())
            .and_then(|file| file.split(['-', '.']).next())
            .is_some_and(|stem| named(stem.strip_prefix("lib").unwrap_or(stem)))
}

fn truthy(value: &str) -> bool {
    value.eq_ignore_ascii_case("true") || value == "1"
}

/// sqlx 0.9 reads `.env` in every ancestor of the crate directory; older
/// releases search up from the working directory. Both sets are read.
fn dotenv_dirs(manifest_dir: Option<&Path>, cwd: Option<&Path>) -> BTreeSet<PathBuf> {
    [manifest_dir, cwd]
        .into_iter()
        .flatten()
        .flat_map(Path::ancestors)
        .map(Path::to_path_buf)
        .collect()
}

/// `DATABASE_URL` plus any name `sqlx.toml` configures instead. `None` when
/// the file exists but cannot be read.
fn database_url_vars(manifest_dir: Option<&Path>) -> Option<Vec<String>> {
    let mut names = vec!["DATABASE_URL".to_string()];
    let Some(path) = manifest_dir.map(|dir| dir.join("sqlx.toml")) else {
        return Some(names);
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Some(names),
        Err(_) => return None,
    };
    let config: toml::Table = text.parse().ok()?;
    if let Some(name) = config
        .get("common")
        .and_then(|common| common.get("database-url-var"))
    {
        names.push(name.as_str()?.to_string());
    }
    Some(names)
}

/// URL variables any candidate `.env` file may set. `None` when a file exists
/// but cannot be read.
fn dotenv_urls(dirs: &BTreeSet<PathBuf>, url_vars: &[String]) -> Option<BTreeSet<String>> {
    let mut found = BTreeSet::new();
    for dir in dirs {
        let text = match std::fs::read_to_string(dir.join(".env")) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return None,
        };
        found.extend(
            url_vars
                .iter()
                .filter(|name| may_assign(&text, name))
                .cloned(),
        );
    }
    Some(found)
}

/// Whether some line of a `.env` file may give `name` a non-empty value.
/// This errs toward yes: any text after `=`, quoted empty strings and
/// comments included, counts. Only `NAME=` with nothing after it does not.
fn may_assign(text: &str, name: &str) -> bool {
    text.lines().any(|line| {
        let line = line.trim_start_matches('\u{feff}').trim_start();
        let line = match line.strip_prefix("export") {
            Some(rest) if rest.starts_with(char::is_whitespace) => rest.trim_start(),
            _ => line,
        };
        line.strip_prefix(name)
            .map(str::trim_start)
            .and_then(|rest| rest.strip_prefix('='))
            .is_some_and(|value| !value.trim().is_empty())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn invocation(dir: &Path, vars: &[(&str, &str)]) -> InvocationEnv {
        let mut all = vec![("CARGO_MANIFEST_DIR".to_string(), dir.display().to_string())];
        all.extend(vars.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        InvocationEnv::from_parts(all, Some(dir.to_path_buf()), None, std::env::temp_dir())
    }

    fn dep(name: &str, file: Option<&str>) -> ExternDep {
        ExternDep {
            name: name.into(),
            path: file.map(|file| PathBuf::from("/target/debug/deps").join(file)),
        }
    }

    fn sqlx() -> Vec<ExternDep> {
        vec![dep("sqlx", None)]
    }

    #[test]
    fn a_database_url_without_offline_runs_uncached() {
        let dir = tempfile::tempdir().unwrap();
        let online = invocation(dir.path(), &[("DATABASE_URL", "postgres://db")]);
        assert_eq!(bypass_reason(&sqlx(), &online).as_deref(), Some(REASON));
        for offline in ["true", "TRUE", "1"] {
            let env = invocation(
                dir.path(),
                &[("DATABASE_URL", "postgres://db"), ("SQLX_OFFLINE", offline)],
            );
            assert_eq!(bypass_reason(&sqlx(), &env), None, "{offline}");
        }
        let not_offline = invocation(
            dir.path(),
            &[("DATABASE_URL", "postgres://db"), ("SQLX_OFFLINE", "yes")],
        );
        assert!(bypass_reason(&sqlx(), &not_offline).is_some());
        let empty = invocation(dir.path(), &[("DATABASE_URL", "")]);
        assert_eq!(bypass_reason(&sqlx(), &empty), None);
        assert_eq!(bypass_reason(&sqlx(), &invocation(dir.path(), &[])), None);
    }

    #[test]
    fn sqlx_dependencies_are_found_by_name_or_artifact() {
        let dir = tempfile::tempdir().unwrap();
        let online = invocation(dir.path(), &[("DATABASE_URL", "postgres://db")]);
        for externs in [
            vec![dep("sqlx_macros", None)],
            vec![dep("db", Some("libsqlx-0123abcd.rlib"))],
            vec![dep("db", Some("libsqlx_macros-0123abcd.dylib"))],
            vec![dep("db", Some("sqlx_macros-0123abcd.dll"))],
            vec![dep("serde", None), dep("sqlx", None)],
        ] {
            assert!(bypass_reason(&externs, &online).is_some(), "{externs:?}");
        }
        for externs in [
            vec![dep("serde", Some("libserde-0123abcd.rlib"))],
            vec![dep("db", Some("libsqlx_core-0123abcd.rlib"))],
            vec![dep("sqlxish", Some("libsqlxish-0123abcd.rlib"))],
            vec![],
        ] {
            assert_eq!(bypass_reason(&externs, &online), None, "{externs:?}");
        }
    }

    #[test]
    fn a_dotenv_url_in_an_ancestor_runs_uncached_unless_the_process_is_offline() {
        let root = tempfile::tempdir().unwrap();
        let crate_dir = root.path().join("crates/db");
        std::fs::create_dir_all(&crate_dir).unwrap();
        std::fs::write(
            root.path().join(".env"),
            "# local\nexport DATABASE_URL=\"postgres://db\"\n",
        )
        .unwrap();
        let env = invocation(&crate_dir, &[]);
        assert!(bypass_reason(&sqlx(), &env).is_some());
        let offline = invocation(&crate_dir, &[("SQLX_OFFLINE", "true")]);
        assert_eq!(bypass_reason(&sqlx(), &offline), None);
        // A process value, even empty, hides the file's URL.
        let empty = invocation(&crate_dir, &[("DATABASE_URL", "")]);
        assert_eq!(bypass_reason(&sqlx(), &empty), None);
        // Which file a release reads varies, so a file never proves offline.
        std::fs::write(crate_dir.join(".env"), "SQLX_OFFLINE=true\n").unwrap();
        assert!(bypass_reason(&sqlx(), &env).is_some());
    }

    #[test]
    fn a_dotenv_above_the_working_directory_counts() {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("ws");
        let crate_dir = root.path().join("registry/db");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&crate_dir).unwrap();
        std::fs::write(workspace.join(".env"), "DATABASE_URL=postgres://db\n").unwrap();
        let env = InvocationEnv::from_parts(
            [("CARGO_MANIFEST_DIR", crate_dir.display().to_string())],
            Some(workspace),
            None,
            std::env::temp_dir(),
        );
        assert!(bypass_reason(&sqlx(), &env).is_some());
    }

    #[test]
    fn a_renamed_url_variable_from_sqlx_toml_counts() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("sqlx.toml"),
            "[common]\ndatabase-url-var = \"APP_DB\"\n",
        )
        .unwrap();
        let env = invocation(dir.path(), &[("APP_DB", "postgres://db")]);
        assert!(bypass_reason(&sqlx(), &env).is_some());
        // An empty DATABASE_URL does not hide APP_DB from a `.env` file.
        std::fs::write(dir.path().join(".env"), "APP_DB=postgres://db\n").unwrap();
        let hidden_default = invocation(dir.path(), &[("DATABASE_URL", "")]);
        assert!(bypass_reason(&sqlx(), &hidden_default).is_some());
        let hidden = invocation(dir.path(), &[("APP_DB", "")]);
        assert_eq!(bypass_reason(&sqlx(), &hidden), None);
    }

    #[test]
    fn unreadable_config_or_dotenv_runs_uncached() {
        let dir = tempfile::tempdir().unwrap();
        let env = invocation(dir.path(), &[]);
        // A directory where the file should be cannot be read as one.
        std::fs::create_dir(dir.path().join(".env")).unwrap();
        assert!(bypass_reason(&sqlx(), &env).is_some());
        std::fs::remove_dir(dir.path().join(".env")).unwrap();
        std::fs::create_dir(dir.path().join("sqlx.toml")).unwrap();
        assert!(bypass_reason(&sqlx(), &env).is_some());
        std::fs::remove_dir(dir.path().join("sqlx.toml")).unwrap();
        std::fs::write(dir.path().join("sqlx.toml"), "not toml [").unwrap();
        assert!(bypass_reason(&sqlx(), &env).is_some());
        std::fs::write(
            dir.path().join("sqlx.toml"),
            "[common]\ndatabase-url-var = 3\n",
        )
        .unwrap();
        assert!(bypass_reason(&sqlx(), &env).is_some());
        std::fs::write(dir.path().join("sqlx.toml"), "[common]\n").unwrap();
        assert_eq!(bypass_reason(&sqlx(), &env), None);
    }

    #[test]
    fn dotenv_assignments_err_toward_set() {
        let set = |text: &str| may_assign(text, "DATABASE_URL");
        for text in [
            "DATABASE_URL=postgres://db",
            "  DATABASE_URL = postgres://db",
            "export\tDATABASE_URL=postgres://db",
            "\u{feff}DATABASE_URL=postgres://db",
            "DATABASE_URL=\"\"postgres://db",
            "DATABASE_URL=''",
            "OTHER=1\r\nDATABASE_URL=x\r\n",
        ] {
            assert!(set(text), "{text:?}");
        }
        for text in [
            "DATABASE_URL=",
            "DATABASE_URL=   ",
            "# DATABASE_URL=postgres://db",
            "DATABASE_URL_RO=postgres://db",
            "exportDATABASE_URL=postgres://db",
            "OTHER=DATABASE_URL=x",
        ] {
            assert!(!set(text), "{text:?}");
        }
    }
}
