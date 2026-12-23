//! Resolve only a verified, ordinary Kache user unit. No manager writes occur.
//!
//! A unit may set its own environment, restart policy and resource limits.
//! The socket is the one its daemon binds with the manager's environment and
//! the unit's assignments together.

use std::collections::BTreeMap;
use std::io::{Read, Seek};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Instant;

pub(super) fn socket(unit: &Path, deadline: Instant) -> Option<PathBuf> {
    let executable = super::parse_exe_from_service_file(unit)?;
    let text = std::fs::read_to_string(unit).ok()?;
    if !ordinary_unit(&text, &executable) {
        return None;
    }
    let properties = query(
        &[
            "--user",
            "--no-pager",
            "show",
            super::UNIT_NAME,
            "--all",
            "--property=FragmentPath,DropInPaths,NeedDaemonReload,Environment,EnvironmentFiles,UnsetEnvironment,WorkingDirectory,ExecStart",
        ],
        deadline,
    )?;
    let environment = query(&["--user", "--no-pager", "show-environment"], deadline)?;
    let (variables, home) = manager_environment(&environment)?;
    let own = loaded_unit_environment(unit, &executable, &properties, &home)?;
    socket_for(variables, own, home)
}

// Anonymous files avoid pipe backpressure and never persist an environment dump.
// Readback is bounded. Oversized producers are stopped at the next wait poll;
// neither their output nor their environment is logged or returned as an error.
fn query(arguments: &[&str], deadline: Instant) -> Option<String> {
    if Instant::now() >= deadline {
        return None;
    }
    let mut output = tempfile::tempfile().ok()?;
    let child = Command::new("systemctl")
        .args(arguments)
        .stdin(Stdio::null())
        .stdout(output.try_clone().ok()?)
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let mut child = kunobi_daemon::Candidate::new(child);
    let status = kunobi_daemon::readiness::wait_until(deadline, |_| {
        if output_exceeds_limit(output.metadata()?.len()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "service query output exceeds limit",
            ));
        }
        child.try_wait()
    })
    .ok()??;
    if !status.success() {
        return None;
    }
    output.rewind().ok()?;
    let mut bytes = Vec::new();
    output.take(65_537).read_to_end(&mut bytes).ok()?;
    if output_exceeds_limit(bytes.len() as u64) {
        return None;
    }
    String::from_utf8(bytes).ok()
}

fn output_exceeds_limit(byte_count: u64) -> bool {
    byte_count > 65_536
}

/// Service settings that cannot change which instance the unit runs: when it
/// restarts and stops, and the resources it may use.
const INSTANCE_NEUTRAL: [&str; 21] = [
    "Restart",
    "RestartSec",
    "RestartSteps",
    "RestartMaxDelaySec",
    "TimeoutStartSec",
    "TimeoutStopSec",
    "TimeoutSec",
    "Slice",
    "Nice",
    "OOMScoreAdjust",
    "OOMPolicy",
    "LimitNOFILE",
    "CPUWeight",
    "CPUQuota",
    "IOWeight",
    "TasksMax",
    "MemoryMin",
    "MemoryLow",
    "MemoryHigh",
    "MemoryMax",
    "MemorySwapMax",
];

fn ordinary_unit(text: &str, executable: &Path) -> bool {
    if !executable.is_absolute() {
        return false;
    }
    let command = format!("{} daemon run", executable.display());
    let mut section = "";
    let mut starts = 0;
    for line in text.lines().map(str::trim) {
        // systemd also ends a line at a lone carriage return or a NUL.
        if line.contains(['\r', '\0']) {
            return false;
        }
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            section = &line[1..line.len() - 1];
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            return false;
        };
        let known = match (section, key) {
            ("Unit", "Description" | "After") | ("Install", "WantedBy") => true,
            ("Service", "Type") => value == "simple",
            // The manager reports the assignments it loaded from these.
            ("Service", "Environment") => true,
            ("Service", "ExecStart") => {
                starts += 1;
                value == command
            }
            ("Service", key) => INSTANCE_NEUTRAL.contains(&key),
            _ => false,
        };
        if !known {
            return false;
        }
    }
    starts == 1
}

/// The environment the loaded unit sets, when the manager runs `unit` as
/// written: no drop-in, environment file or wrapper command.
///
/// The reported directory must be the manager's HOME. The `!` prefix allows
/// a missing directory, so manager_environment also checks that HOME exists.
fn loaded_unit_environment(
    unit: &Path,
    executable: &Path,
    text: &str,
    home: &Path,
) -> Option<BTreeMap<String, String>> {
    let properties = assignments(text)?;
    let empty = ["DropInPaths", "UnsetEnvironment"];
    if !empty
        .iter()
        .all(|key| properties.get(*key).is_some_and(String::is_empty))
        // systemctl prints a line per environment file and none for an empty list.
        || properties
            .get("EnvironmentFiles")
            .is_some_and(|files| !files.is_empty())
        || !properties
            .get("WorkingDirectory")
            .is_some_and(|v| v.is_empty() || v.strip_prefix('!').map(Path::new) == Some(home))
        || properties.get("NeedDaemonReload").map(String::as_str) != Some("no")
    {
        return None;
    }
    let fragment = properties.get("FragmentPath")?;
    if super::canonical_or_original(Path::new(fragment)) != super::canonical_or_original(unit) {
        return None;
    }
    let start = properties.get("ExecStart")?;
    let prefix = format!(
        "{{ path={} ; argv[]={} daemon run ; ",
        executable.display(),
        executable.display()
    );
    let ordinary = start.starts_with(&prefix)
        && start.ends_with(" }")
        && start.matches("argv[]=").count() == 1;
    if !ordinary {
        return None;
    }
    environment(listed_entries(properties.get("Environment")?)?)
}

/// The entries of a list as `systemctl show` prints it, separated by spaces.
/// Since systemd 249 an entry that needs quoting is in double quotes, with
/// `"`, `\`, `` ` `` and `$` escaped. Another escape, such as `\n` for a line
/// break, or text after a closing quote proves nothing. Older releases print
/// `[unprintable]` for an entry with a space, which is no assignment.
fn listed_entries(text: &str) -> Option<Vec<String>> {
    let mut entries = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        let (entry, after) = match rest.strip_prefix('"') {
            Some(quoted) => quoted_entry(quoted)?,
            None => {
                let (entry, after) = rest.split_at(rest.find(' ').unwrap_or(rest.len()));
                (entry.to_owned(), after)
            }
        };
        entries.push(entry);
        let next = match after.strip_prefix(' ') {
            Some(next) => next,
            None if after.is_empty() => after,
            None => return None,
        };
        debug_assert!(next.len() < rest.len(), "an entry must consume input");
        rest = next;
    }
    Some(entries)
}

/// A quoted entry's text up to its closing quote, and what follows the quote.
fn quoted_entry(text: &str) -> Option<(String, &str)> {
    let mut entry = String::new();
    let mut characters = text.char_indices();
    while let Some((index, character)) = characters.next() {
        match character {
            '"' => return Some((entry, &text[index + 1..])),
            '\\' => {
                let (_, escaped) = characters.next()?;
                if !"\"\\`$".contains(escaped) {
                    return None;
                }
                entry.push(escaped);
            }
            other => entry.push(other),
        }
    }
    None
}

fn assignments(text: &str) -> Option<BTreeMap<String, String>> {
    let mut result = BTreeMap::new();
    for line in text.lines() {
        let (key, value) = line.split_once('=')?;
        if result.insert(key.to_owned(), value.to_owned()).is_some() {
            return None;
        }
    }
    Some(result)
}

#[cfg(test)]
fn configured_socket(text: &str) -> Option<PathBuf> {
    let (variables, home) = manager_environment(text)?;
    socket_for(variables, BTreeMap::new(), home)
}

fn manager_environment(text: &str) -> Option<(BTreeMap<String, String>, PathBuf)> {
    let variables = environment(text.lines().map(shell_word).collect::<Option<Vec<_>>>()?)?;
    let home = existing_home(&variables)?;
    Some((variables, home))
}

/// The variables a list of assignments sets. A name set twice proves nothing.
fn environment(assignments: Vec<String>) -> Option<BTreeMap<String, String>> {
    let mut variables = BTreeMap::new();
    for assignment in assignments {
        let (key, value) = assignment.split_once('=')?;
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return None;
        }
        if variables.insert(key.to_owned(), value.to_owned()).is_some() {
            return None;
        }
    }
    Some(variables)
}

fn existing_home(variables: &BTreeMap<String, String>) -> Option<PathBuf> {
    let home = PathBuf::from(variables.get("HOME")?);
    (home.is_absolute() && home.is_dir()).then_some(home)
}

/// The socket of the daemon the manager starts in `directory`, its own home.
/// The unit's assignments replace the manager's, as systemd applies them.
fn socket_for(
    mut variables: BTreeMap<String, String>,
    unit: BTreeMap<String, String>,
    directory: PathBuf,
) -> Option<PathBuf> {
    variables.extend(unit);
    let home = existing_home(&variables)?;
    let environment = kache_config::InvocationEnv::from_parts(
        variables,
        Some(directory),
        Some(home),
        PathBuf::from("/tmp"),
    );
    crate::config::Config::load_for(&environment)
        .ok()
        .and_then(|config| config.available_socket_path().ok())
}

// Decode one shell-quoted assignment without evaluating substitutions. Unknown
// shell syntax makes ownership unproven instead of selecting a guessed path.
fn shell_word(text: &str) -> Option<String> {
    if let Some((name, value)) = text.split_once('=')
        && let Some(quoted) = value.strip_prefix("$'")
    {
        return Some(format!("{name}={}", dollar_quoted(quoted)?));
    }
    let mut result = String::new();
    let mut quote = None;
    let mut characters = text.chars();
    while let Some(character) = characters.next() {
        match (quote, character) {
            (Some('\''), '\'') | (Some('"'), '"') => quote = None,
            (Some('\''), c) => result.push(c),
            (Some('"'), '\\') => {
                let escaped = characters.next()?;
                if !"$`\"\\".contains(escaped) {
                    result.push('\\');
                }
                result.push(escaped);
            }
            (None, '\\') => result.push(characters.next()?),
            (None, '\'' | '"') => quote = Some(character),
            (_, '$' | '`') => return None,
            (None, c) if c.is_ascii_whitespace() || ";&|<>()".contains(c) => return None,
            (_, c) => result.push(c),
        }
    }
    quote.is_none().then_some(result)
}

/// The value systemctl prints as `$'...'`, given the text after the opening
/// quote. The closing quote must end the text. systemd escapes only `\`, `'`
/// and control characters, so an octal escape is ASCII and starts with 0 or 1.
fn dollar_quoted(text: &str) -> Option<String> {
    let mut value = String::new();
    let mut characters = text.chars();
    loop {
        value.push(match characters.next()? {
            '\'' => return characters.as_str().is_empty().then_some(value),
            '\\' => match characters.next()? {
                'a' => '\x07',
                'b' => '\x08',
                'f' => '\x0c',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'v' => '\x0b',
                escaped @ ('\\' | '\'') => escaped,
                first @ ('0' | '1') => {
                    let mut code = first.to_digit(8)?;
                    for _ in 0..2 {
                        code = code * 8 + characters.next()?.to_digit(8)?;
                    }
                    char::from_u32(code)?
                }
                _ => return None,
            },
            other => other,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_output_accepts_exactly_64_kib_and_refuses_more() {
        assert!(!output_exceeds_limit(0));
        assert!(!output_exceeds_limit(65_535));
        assert!(!output_exceeds_limit(65_536));
        assert!(output_exceeds_limit(65_537));
    }

    fn manager(home: &Path, extra: &str) -> String {
        format!("HOME={}\nKACHE_HOST_CONFIG=\n{extra}", home.display())
    }

    #[test]
    fn manager_xdg_cache_is_used_instead_of_the_builds_home_cache() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path();
        let cache = home.join("manager-cache");
        let text = manager(home, &format!("XDG_CACHE_HOME={}\n", cache.display()));
        let socket = configured_socket(&text).unwrap();
        assert_eq!(socket, cache.join("kache/ipc/d.sock"));
        assert_ne!(socket, home.join(".cache/kache/ipc/d.sock"));
        assert_eq!(
            configured_socket(&manager(home, "")).unwrap(),
            home.join(".cache/kache/ipc/d.sock")
        );
    }

    #[test]
    fn a_private_xdg_file_is_used_only_when_it_belongs_to_the_manager() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path();
        let xdg = home.join("manager-config");
        let file = xdg.join("kache/config.toml");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        let runtime = home.join("private-runtime");
        std::fs::write(&file, format!("[cache]\nruntime_dir = {:?}\n", runtime)).unwrap();
        let private = runtime.join("daemon.sock");
        assert_ne!(configured_socket(&manager(home, "")).unwrap(), private);
        let text = manager(home, &format!("XDG_CONFIG_HOME={}\n", xdg.display()));
        assert_eq!(configured_socket(&text).unwrap(), private);
    }

    #[test]
    fn the_manager_snapshot_supplies_config_overrides_and_home_expansion() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path();
        let file = home.join("chosen.toml");
        std::fs::write(
            &file,
            "[cache]\nruntime_dir = '~/manager-instance/runtime'\n",
        )
        .unwrap();
        let text = manager(home, "KACHE_CONFIG=~/chosen.toml\n");
        assert_eq!(
            configured_socket(&text).unwrap(),
            home.join("manager-instance/runtime/daemon.sock")
        );
    }

    #[test]
    fn the_managers_home_is_the_cwd_for_a_relative_config_override() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("manager-home");
        std::fs::create_dir(&home).unwrap();
        std::fs::write(
            home.join("chosen.toml"),
            "[cache]\nruntime_dir = '~/manager-runtime'\n",
        )
        .unwrap();
        let text = manager(&home, "KACHE_CONFIG=chosen.toml\n");
        let (_, parsed_home) = manager_environment(&text).unwrap();
        assert_eq!(parsed_home, home);
        assert_eq!(
            configured_socket(&text).unwrap(),
            home.join("manager-runtime/daemon.sock")
        );
    }

    #[test]
    fn a_missing_or_nondirectory_manager_home_does_not_prove_the_cwd() {
        let root = tempfile::tempdir().unwrap();
        let missing = root.path().join("missing");
        let file = root.path().join("file");
        std::fs::write(&file, "not a directory").unwrap();
        for home in [&missing, &file] {
            assert!(manager_environment(&manager(home, "")).is_none());
        }
        assert!(manager_environment("HOME=.\n").is_none());
        assert!(manager_environment(&manager(root.path(), "")).is_some());
    }

    #[test]
    fn unsupported_or_ambiguous_environment_is_not_guessed() {
        for text in [
            "",
            "HOME=relative\n",
            "HOME=.\n",
            "HOME=/a\nHOME=/b\n",
            "HOME=$(command)\n",
            "HOME='unterminated\n",
        ] {
            assert!(configured_socket(text).is_none(), "{text}");
        }
        assert_eq!(shell_word("X='a b$literal'"), Some("X=a b$literal".into()));
        assert_eq!(shell_word(r#"X="a\\b\"c""#), Some("X=a\\b\"c".into()));
        assert_eq!(shell_word(r#"X="a\q""#), Some(r"X=a\q".into()));
        assert_eq!(shell_word(r"X=a\ b"), Some("X=a b".into()));
        // Recent systemd prints a value with non-ASCII whitespace unquoted.
        assert_eq!(shell_word("X=a\u{a0}b"), Some("X=a\u{a0}b".into()));
        for text in [
            "X=a b",
            "X=a;command",
            "X=`command`",
            "X=a$'ansi'",
            "X=trailing\\",
        ] {
            assert!(shell_word(text).is_none(), "{text}");
        }
    }

    #[test]
    fn a_value_systemd_quotes_is_decoded() {
        for (text, expected) in [
            (
                "NIX_PROFILES=$'/run/current-system/sw /nix/var/nix/profiles/default'",
                "NIX_PROFILES=/run/current-system/sw /nix/var/nix/profiles/default",
            ),
            (r"X=$'\a\b\f\n\r\t\v'", "X=\x07\x08\x0c\n\r\t\x0b"),
            (r"X=$'a\\b it\'s'", r"X=a\b it's"),
            (r"X=$'\033[1m\177'", "X=\x1b[1m\x7f"),
            (
                "X=$'say \"x\" for $5 `now` à 日本'",
                "X=say \"x\" for $5 `now` à 日本",
            ),
            ("X=$'A=1 B=2'", "X=A=1 B=2"),
        ] {
            assert_eq!(shell_word(text).as_deref(), Some(expected), "{text}");
        }
    }

    #[test]
    fn a_quoted_value_systemd_would_not_print_is_refused() {
        for text in [
            "X=$'",
            "X=$'unclosed",
            "X=$'a'b",
            "X=$'a' ",
            "X=$'a'$'b'",
            r"X=$'a\",
            r"X=$'a\'",
            r"X=$'\q'",
            r#"X=$'\"'"#,
            r"X=$'\x41'",
            r"X=$'\200'",
            r"X=$'\8'",
            r"X=$'\08'",
            r"X=$'\080'",
            r"X=$'\008'",
            r"X=$'\1'",
            r"X=$'\01'",
            "X=$\"a\"",
            "X=$(command)",
            "X=a$'b'",
        ] {
            assert_eq!(shell_word(text), None, "{text}");
        }
    }

    #[test]
    fn a_quoted_manager_variable_does_not_hide_the_socket() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path();
        let plain = configured_socket(&manager(home, "")).unwrap();
        let unrelated = "NIX_PROFILES=$'/run/current-system/sw /nix/var/nix/profiles/default'\n";
        assert_eq!(configured_socket(&manager(home, unrelated)), Some(plain));
        let cache = home.join("manager cache");
        let quoted = format!("XDG_CACHE_HOME=$'{}'\n", cache.display());
        assert_eq!(
            configured_socket(&manager(home, &quoted)),
            Some(cache.join("kache/ipc/d.sock"))
        );
    }

    #[test]
    fn empty_and_invalid_environment_names_do_not_prove_ownership() {
        let root = tempfile::tempdir().unwrap();
        for invalid in ["=value\n", "BAD-NAME=value\n"] {
            assert!(configured_socket(&manager(root.path(), invalid)).is_none());
        }
    }

    #[test]
    fn ordinary_units_allow_blank_lines_and_both_comment_styles() {
        let executable = Path::new("/opt/kache");
        for ignored in ["", "# a comment", "; another comment"] {
            let text = format!("[Service]\n{ignored}\nExecStart=/opt/kache daemon run\n");
            assert!(ordinary_unit(&text, executable), "{ignored:?}");
        }
    }

    #[test]
    fn both_unit_section_delimiters_must_match() {
        let executable = Path::new("/opt/kache");
        for malformed in ["[Service}", "{Service]"] {
            let text = format!("{malformed}\nExecStart=/opt/kache daemon run\n");
            assert!(!ordinary_unit(&text, executable), "{malformed:?}");
        }
    }

    fn loaded(unit: &Path, exe: &Path, text: &str, home: &Path) -> bool {
        loaded_unit_environment(unit, exe, text, home).is_some()
    }

    fn properties(unit: &Path, exe: &Path) -> String {
        format!(
            "FragmentPath={}\nDropInPaths=\nNeedDaemonReload=no\nEnvironment=KACHE_LOG=kache=info\nUnsetEnvironment=\nWorkingDirectory=\nExecStart={{ path={} ; argv[]={} daemon run ; ignore_errors=no ; }}\n",
            unit.display(),
            exe.display(),
            exe.display()
        )
    }

    #[test]
    fn only_a_matching_known_loaded_unit_proves_ownership() {
        let root = tempfile::tempdir().unwrap();
        let unit = root.path().join("kache.service");
        let exe = Path::new("/opt/kache");
        let text = format!("[Service]\nExecStart={} daemon run\n", exe.display());
        std::fs::write(&unit, &text).unwrap();
        assert!(ordinary_unit(&text, exe));
        assert!(!ordinary_unit(&text, Path::new("relative")));
        assert!(!ordinary_unit(
            &text.replace(" daemon run", " other run"),
            exe
        ));
        for unknown in [
            "ExecStartPre=/bin/true",
            "EnvironmentFile=/other",
            "PassEnvironment=KACHE_CONFIG",
            "WorkingDirectory=/other",
            "RootDirectory=/other",
            "BindPaths=/other:/tmp",
            "PrivateTmp=yes",
            "Type=notify",
            // systemd reads a second setting after a lone carriage return or NUL.
            "Restart=always\rPrivateTmp=yes",
            "Restart=always\0PrivateTmp=yes",
            "# a comment\rPrivateTmp=yes",
        ] {
            assert!(
                !ordinary_unit(&format!("{text}{unknown}\n"), exe),
                "{unknown}"
            );
        }
        let home = Path::new("/home/someone");
        let valid = properties(&unit, exe);
        assert!(loaded(&unit, exe, &valid, home));
        // A user manager reports its default working directory, the home.
        let default_directory =
            valid.replace("WorkingDirectory=\n", "WorkingDirectory=!/home/someone\n");
        assert!(loaded(&unit, exe, &default_directory, home));
        for (old, new) in [
            ("DropInPaths=\n", "DropInPaths=/custom.conf\n"),
            ("NeedDaemonReload=no", "NeedDaemonReload=yes"),
            ("Environment=KACHE_LOG=kache=info", "Environment=A=1 A=2"),
            ("Environment=KACHE_LOG=kache=info", "Environment=unassigned"),
            (
                "Environment=KACHE_LOG=kache=info",
                r#"Environment="A=line\nbreak""#,
            ),
            ("UnsetEnvironment=\n", "UnsetEnvironment=HOME\n"),
            ("WorkingDirectory=\n", "WorkingDirectory=/other\n"),
            ("WorkingDirectory=\n", "WorkingDirectory=!/home/other\n"),
            ("argv[]=/opt/kache daemon run", "argv[]=/bin/sh -c command"),
        ] {
            assert!(!loaded(&unit, exe, &valid.replace(old, new), home), "{new}");
        }
        assert!(!loaded(&root.path().join("other"), exe, &valid, home));
        assert!(!loaded(&unit, exe, "", home));
        assert!(assignments("X=a\nX=b\n").is_none());
    }

    #[test]
    fn a_loaded_unit_may_report_no_environment_file() {
        let root = tempfile::tempdir().unwrap();
        let unit = root.path().join("kache.service");
        let exe = Path::new("/opt/kache");
        let reported = |lines: &str| {
            let text = properties(&unit, exe) + lines;
            loaded(&unit, exe, &text, root.path())
        };
        assert!(!properties(&unit, exe).contains("EnvironmentFiles"));
        assert!(reported(""));
        assert!(reported("EnvironmentFiles=\n"));
        let file = "EnvironmentFiles=/other (ignore_errors=no)\n";
        assert!(!reported(file));
        assert!(!reported(&file.repeat(2)));
    }

    #[test]
    fn a_loaded_unit_must_report_drop_ins_and_unset_variables() {
        let root = tempfile::tempdir().unwrap();
        let unit = root.path().join("kache.service");
        let exe = Path::new("/opt/kache");
        let valid = properties(&unit, exe);
        assert!(loaded(&unit, exe, &valid, root.path()));
        for line in ["DropInPaths=\n", "UnsetEnvironment=\n"] {
            let missing = valid.replace(line, "");
            assert!(!loaded(&unit, exe, &missing, root.path()), "{line}");
        }
    }

    #[test]
    fn the_reported_directory_must_match_the_managers_home() {
        let root = tempfile::tempdir().unwrap();
        let unit = root.path().join("kache.service");
        let exe = Path::new("/opt/kache");
        let home = root.path().join("manager-home");
        let build_home = root.path().join("build-home");
        std::fs::create_dir(&home).unwrap();
        std::fs::create_dir(&build_home).unwrap();
        let text = properties(&unit, exe).replace(
            "WorkingDirectory=\n",
            &format!("WorkingDirectory=!{}\n", home.display()),
        );
        assert!(loaded(&unit, exe, &text, &home));
        assert!(!loaded(&unit, exe, &text, &build_home));
        let missing_property = text
            .lines()
            .filter(|line| !line.starts_with("WorkingDirectory="))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!loaded(&unit, exe, &missing_property, &home));
    }

    #[test]
    fn loaded_commands_cannot_hide_an_environment_wrapper_or_another_executable() {
        let root = tempfile::tempdir().unwrap();
        let unit = root.path().join("kache.service");
        let exe = Path::new("/opt/kache");
        let original = "{ path=/opt/kache ; argv[]=/opt/kache daemon run ; ignore_errors=no ; }";
        for replacement in [
            "{ path=/opt/kache ; argv[]=/opt/kache daemon run ; ignore_errors=no ; ",
            "{ path=/usr/bin/env ; argv[]=/usr/bin/env KACHE_CONFIG=/other /opt/kache daemon run ; ignore_errors=no ; }",
            "{ path=/usr/bin/env ; argv[]=/opt/kache daemon run ; ignore_errors=no ; }",
            "{ path=/other/kache ; argv[]=/opt/kache daemon run ; ignore_errors=no ; }",
            "{ path=/opt/kache ; argv[]=/opt/kache daemon run ; ignore_errors=no ; } { path=/other ; argv[]=/other ; }",
        ] {
            let text = properties(&unit, exe).replace(original, replacement);
            assert!(!loaded(&unit, exe, &text, root.path()));
        }
        assert!(loaded(&unit, exe, &properties(&unit, exe), root.path()));
    }

    #[test]
    fn a_declared_unit_may_set_restart_timing_and_resource_limits() {
        let exe = Path::new("/opt/kache");
        assert!(ordinary_unit(
            &crate::service::systemd_unit_content(exe),
            exe
        ));
        let declared = "[Service]\nExecStart=/opt/kache daemon run\nRestart=always\n\
            RestartSec=30s\nTimeoutStopSec=90\nSlice=build.slice\nMemoryMax=8G\n\
            MemorySwapMax=0\nEnvironment=KACHE_CONFIG=/etc/kache/declared.toml\n\
            Environment=\"KACHE_CACHE_DIR=/var/cache/kache\" KACHE_RUNTIME_DIR=/run/kache\n";
        assert!(ordinary_unit(declared, exe));
        for key in INSTANCE_NEUTRAL {
            let text = format!("[Service]\nExecStart=/opt/kache daemon run\n{key}=1\n");
            assert!(ordinary_unit(&text, exe), "{key}");
            // The same name means something else outside the service section.
            let text = format!("[Unit]\n{key}=1\n[Service]\nExecStart=/opt/kache daemon run\n");
            assert!(!ordinary_unit(&text, exe), "{key}");
        }
    }

    #[test]
    fn listed_entries_are_plain_or_quoted_as_a_whole() {
        let entries = |text| listed_entries(text).map(|entries| entries.join("|"));
        assert_eq!(entries(""), Some(String::new()));
        assert_eq!(entries("A=1"), Some("A=1".into()));
        assert_eq!(entries("A=1 B=2"), Some("A=1|B=2".into()));
        assert_eq!(entries(r#"A=1 "B=x y" C=3"#), Some("A=1|B=x y|C=3".into()));
        // The four escapes systemd writes inside quotes.
        assert_eq!(
            entries(r#""A=say \"x y\" \\ \` \$5" B=2"#),
            Some(r#"A=say "x y" \ ` $5|B=2"#.into())
        );
        assert_eq!(entries(r#""A=x\\" B=2"#), Some(r"A=x\|B=2".into()));
        // A release before 249 prints an entry without a space as it is.
        assert_eq!(
            entries(r#"A=it's B=say"hi" C=a\b"#),
            Some(r#"A=it's|B=say"hi"|C=a\b"#.into())
        );
        for unknown in [
            r#""A=line\nbreak""#,
            r#""A=tab\there""#,
            r#""A=x"B=2"#,
            r#""A=unclosed"#,
            r#""A=x\"#,
        ] {
            assert_eq!(listed_entries(unknown), None, "{unknown}");
        }
        // An empty entry is no assignment.
        assert_eq!(entries("A=1  B=2"), Some("A=1||B=2".into()));
        assert_eq!(environment(listed_entries("A=1  B=2").unwrap()), None);
        assert_eq!(environment(vec!["[unprintable]".into()]), None);
    }

    #[test]
    fn a_loaded_unit_reports_the_assignments_it_sets() {
        let root = tempfile::tempdir().unwrap();
        let unit = root.path().join("kache.service");
        let exe = Path::new("/opt/kache");
        let own = |value: &str| {
            let text = properties(&unit, exe).replace(
                "Environment=KACHE_LOG=kache=info",
                &format!("Environment={value}"),
            );
            loaded_unit_environment(&unit, exe, &text, root.path())
        };
        assert_eq!(own(""), Some(BTreeMap::new()));
        let set = own(r#"KACHE_CONFIG=/etc/kache.toml KACHE_LOG=kache=info "NOTE=a \"b\" c""#);
        let expected = [
            ("KACHE_CONFIG", "/etc/kache.toml"),
            ("KACHE_LOG", "kache=info"),
            ("NOTE", "a \"b\" c"),
        ]
        .map(|(key, value)| (key.to_owned(), value.to_owned()));
        assert_eq!(set, Some(BTreeMap::from(expected)));
        let missing = properties(&unit, exe).replace("Environment=KACHE_LOG=kache=info\n", "");
        assert!(!loaded(&unit, exe, &missing, root.path()));
    }

    #[test]
    fn the_units_own_assignments_select_the_socket() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path();
        let declared = home.join("declared");
        let (manager, directory) = manager_environment(&manager(
            home,
            &format!("KACHE_RUNTIME_DIR={}\n", home.join("manager").display()),
        ))
        .unwrap();
        let socket = |unit: &[(&str, &Path)]| {
            let unit = unit
                .iter()
                .map(|(key, value)| (key.to_string(), value.display().to_string()))
                .collect();
            socket_for(manager.clone(), unit, directory.clone())
        };
        assert_eq!(socket(&[]).unwrap(), home.join("manager/daemon.sock"));
        // The unit's value replaces the manager's.
        assert_eq!(
            socket(&[("KACHE_RUNTIME_DIR", &declared)]).unwrap(),
            declared.join("daemon.sock")
        );
        // A config only the unit names is read too.
        let config = home.join("declared.toml");
        std::fs::write(&config, "[cache]\nlocal_store = '~/declared-store'\n").unwrap();
        let store = home.join("declared-store");
        assert_eq!(
            socket(&[("KACHE_CONFIG", &config), ("KACHE_RUNTIME_DIR", &store)]).unwrap(),
            store.join("ipc/d.sock")
        );
    }

    #[test]
    fn a_unit_that_moves_home_keeps_the_managers_working_directory() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("manager-home");
        let moved = root.path().join("unit-home");
        for directory in [&home, &moved] {
            std::fs::create_dir(directory).unwrap();
        }
        // Read relative to the working directory, the manager's home.
        std::fs::write(
            home.join("chosen.toml"),
            "[cache]\nruntime_dir = '~/declared'\n",
        )
        .unwrap();
        let (manager, directory) =
            manager_environment(&manager(&home, "KACHE_CONFIG=chosen.toml\n")).unwrap();
        let unit = |home: &Path| BTreeMap::from([("HOME".to_owned(), home.display().to_string())]);
        // `~` is the unit's home.
        assert_eq!(
            socket_for(manager.clone(), unit(&moved), directory.clone()).unwrap(),
            moved.join("declared/daemon.sock")
        );
        let missing = root.path().join("missing");
        assert!(socket_for(manager, unit(&missing), directory).is_none());
    }
}
