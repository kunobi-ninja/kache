//! Bench scenarios: the per-project description the scenario runner loads.
//!
//! The clone benchmark engine owns the *measurement* lifecycle (clone → cold build →
//! warm build → report → verdict); a **scenario** owns everything
//! *project-specific*: which repo to clone, how to wire kache into the
//! build, and how to build. This is the same split the e2e harness uses
//! with [`crate::fixture`] — the harness owns the lifecycle, the TOML
//! owns *what this project is*.
//!
//! See `scenarios/README.md` for the authored reference.

use anyhow::{Context, Result, bail};
use indexmap::IndexMap;
use serde::Deserialize;
use std::path::{Path, PathBuf};

use crate::scenario::{ScenarioChecks, Selectors, SourceKind, discover_metadata};

/// A project the clone benchmark engine can benchmark, parsed from
/// `scenarios/bench-*/scenario.toml`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BenchProfile {
    /// Scenario id; must match the scenario directory (`bench-firefox`).
    pub name: String,

    /// Clone source metadata. New scenarios declare this under `[source]`;
    /// legacy profile TOMLs may still use top-level `repo` / `ref` / `objdir`.
    #[serde(default)]
    source: Option<BenchSourceConfig>,

    /// Git URL to clone.
    #[serde(default)]
    pub repo: String,

    /// Tag / branch / commit to pin for reproducibility. Overridable on
    /// the CLI with `--ref`.
    #[serde(default, rename = "ref")]
    pub git_ref: String,

    /// Optional second pinned ref. When set, this scenario is a "daily pull"
    /// temporal benchmark: `cold` builds `git_ref`, then the same worktree is
    /// checked out to `ref_next` and rebuilt (`Phase::Pull`). Absent for the
    /// cross-clone scenarios. See docs/…/firefox-daily-pull-bench-design.md.
    #[serde(default)]
    pub ref_next: Option<String>,

    /// Build output directory, wiped before each phase so every build is
    /// genuinely from-scratch (`obj-bench` for Firefox, `target` for a
    /// Cargo project).
    #[serde(default)]
    pub objdir: String,

    /// Declarative selection tags, e.g. `suite:bench`, `project:firefox`.
    /// The source kind (`source:clone`) is implicit, and `tier:nightly` is
    /// added unless the scenario declares another tier.
    #[serde(default)]
    pub tags: Vec<String>,

    /// Shared scenario checks. `checks.assert` drives the bench verdict;
    /// `checks.measure` is advisory only.
    #[serde(default)]
    pub checks: ScenarioChecks,

    /// Executables that must be on `PATH`; the run is SKIPPED (not
    /// failed) if any is missing — same falsifiability convention as
    /// e2e fixtures' `requires`.
    #[serde(default)]
    pub requires: Vec<String>,

    /// One-time setup shell steps run once after a fresh clone (e.g.
    /// `./mach bootstrap`, `rustup target add`). Each runs via `sh -c`
    /// in the checkout. Skipped on `--skip-clone` / `--retry`, or when
    /// [`Self::setup_marker`] already exists.
    #[serde(default)]
    pub setup: Vec<String>,

    /// Optional path whose existence means "setup already done, skip it"
    /// (e.g. `~/.mozbuild`). `~` expands to the home dir. `--force-setup`
    /// overrides. Without a marker, `setup` runs on every fresh clone.
    #[serde(default)]
    pub setup_marker: Option<String>,

    /// Untimed preparation, run via `sh -c` in each checkout after the file
    /// injections and before the first phase that builds there (e.g.
    /// `cargo fetch --locked`). Without it the first timed build pays for
    /// dependency downloads and toolchain installs that every later build,
    /// and every later run on the same machine, gets for free. Runs with
    /// the scenario `[env]` but without the cache wrapper, so it cannot seed
    /// or observe the cache; it must fetch, not compile.
    #[serde(default)]
    pub prepare: Option<String>,

    /// Build command, run via `sh -c` in the checkout with the kache env
    /// injected. Wall-clock of this command is the measured build time.
    pub build: String,

    /// Extra env vars for every build, added on top of the baseline kache
    /// env (`KACHE_CACHE_DIR` / `KACHE_CONFIG` / `RUSTC_WRAPPER` / …).
    #[serde(default)]
    pub env: IndexMap<String, String>,

    /// File injections applied to the (freshly reset) checkout before each
    /// build — how kache gets wired in when env alone is not enough.
    /// Declared in TOML as `[[file]]` (array-of-tables).
    #[serde(default, rename = "file")]
    pub files: Vec<FileInject>,

    /// Absolute path to the scenario file's directory (set at load time,
    /// used to resolve a relative `content_file`). Not in the TOML.
    #[serde(skip)]
    pub dir: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct BenchSourceConfig {
    kind: SourceKind,
    repo: String,
    #[serde(rename = "ref")]
    git_ref: String,
    #[serde(default)]
    ref_next: Option<String>,
    objdir: String,
}

/// One file injection. The `mode` selects how `content` is applied; it
/// defaults to [`FileMode::Write`].
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileInject {
    /// Path relative to the checkout root.
    pub path: String,
    /// How to apply the payload. Default: `write`.
    #[serde(default)]
    pub mode: FileMode,
    /// The payload. For `write`/`append` it is the literal file text; for
    /// `patch` it is a unified diff. `{kache}` / `{objdir}` are
    /// interpolated. Exactly one of `content` / `content_file` is set.
    #[serde(default)]
    pub content: Option<String>,
    /// Read the payload from a file relative to the scenario dir instead of
    /// inline `content` (handy for large patches).
    #[serde(default)]
    pub content_file: Option<String>,
}

/// How a [`FileInject`] payload is applied to the checkout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileMode {
    /// Create or replace the file. Use only for files the repo does NOT
    /// own (e.g. Firefox ships no `mozconfig`). Idempotent.
    #[default]
    Write,
    /// Append the payload to the end of an existing file. Use to extend a
    /// file the repo OWNS (e.g. its `.cargo/config.toml`) without
    /// clobbering it. Safe because the engine resets the worktree first.
    Append,
    /// `git apply` a unified diff. Escape hatch for editing existing
    /// source — fragile across `ref` bumps, so prefer `write`/`append`.
    Patch,
}

impl BenchProfile {
    /// Discover clone benchmark scenarios under `root`, filtered by tags/name.
    pub fn discover(root: &Path, selectors: &Selectors) -> Result<Vec<Self>> {
        let mut profiles = Vec::new();
        for metadata in discover_metadata(root)? {
            if !selectors.matches_metadata(&metadata) {
                continue;
            }
            if metadata.source_kind != SourceKind::Clone {
                continue;
            }
            profiles.push(Self::load(&metadata.toml_path)?);
        }
        // `name:` is a substring match, so a short profile like `firefox` also
        // catches `bench-firefox-windows`. When several scenarios match but
        // exactly one carries the name the profile names (`<needle>` or
        // `bench-<needle>`), prefer that single scenario. This lets
        // `just bench firefox` resolve unambiguously to `bench-firefox` without
        // an `os:`-flavored discriminator tag (#458). A genuinely ambiguous
        // substring with no exact hit is left untouched for the caller's
        // "matched multiple scenarios" guard to report.
        if profiles.len() > 1 {
            let needles = selectors.name_needles();
            let mut exact: Vec<String> = profiles
                .iter()
                .map(|p| p.name.clone())
                .filter(|name| {
                    let name = name.as_str();
                    needles
                        .iter()
                        .any(|&n| name == n || name == format!("bench-{n}").as_str())
                })
                .collect();
            // External variants carry the backend suffix: `bench-mbx hk`
            // must still select hk when hk-pull-mbx is also present.
            if exact.is_empty() {
                exact = profiles
                    .iter()
                    .filter(|p| {
                        p.tags.iter().any(|tag| {
                            tag.strip_prefix("backend:").is_some_and(|backend| {
                                needles
                                    .iter()
                                    .any(|n| p.name == format!("bench-{n}-{backend}"))
                            })
                        })
                    })
                    .map(|p| p.name.clone())
                    .collect();
            }
            if exact.len() == 1 {
                profiles.retain(|p| p.name == exact[0]);
            }
        }
        Ok(profiles)
    }

    /// Load and validate a bench scenario from a `.toml` path.
    pub fn load(path: &Path) -> Result<Self> {
        let raw =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let mut profile: Self =
            toml::from_str(&raw).with_context(|| format!("parsing {}", path.display()))?;

        let expected_name = expected_name_for_path(path);
        if profile.name != expected_name {
            bail!(
                "scenario `name = \"{}\"` does not match scenario directory `{}`",
                profile.name,
                expected_name
            );
        }
        if let Some(source) = profile.source.take() {
            if source.kind != SourceKind::Clone {
                bail!(
                    "bench scenario `{}` has source kind `{}`, expected `clone`",
                    profile.name,
                    source.kind.as_str()
                );
            }
            profile.repo = source.repo;
            profile.git_ref = source.git_ref;
            profile.ref_next = source.ref_next;
            profile.objdir = source.objdir;
        }
        if profile.repo.is_empty() || profile.git_ref.is_empty() || profile.objdir.is_empty() {
            bail!(
                "bench scenario `{}` needs clone source repo/ref/objdir",
                profile.name
            );
        }
        for f in &profile.files {
            match (&f.content, &f.content_file) {
                (Some(_), Some(_)) => {
                    bail!("file `{}`: set only one of content / content_file", f.path)
                }
                (None, None) => bail!("file `{}`: needs content or content_file", f.path),
                _ => {}
            }
        }
        profile.dir = path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        Ok(profile)
    }

    /// Names of any `requires` executables missing from `PATH`.
    pub fn missing_requirements(&self) -> Vec<String> {
        self.requires
            .iter()
            .filter(|tool| which_on_path(tool).is_none())
            .cloned()
            .collect()
    }

    /// True when this scenario declares a second ref, i.e. it is a temporal
    /// "daily pull" benchmark (cold at `git_ref`, then rebuild at `ref_next`).
    pub fn is_pull(&self) -> bool {
        self.ref_next.is_some()
    }

    /// Substitute `{cache}` / `{kache}` / `{objdir}` placeholders.
    ///
    /// The `{kache}` path is substituted into files that are later parsed by a
    /// POSIX shell — most notably Firefox's `mozconfig`, which mach *sources*
    /// under msys `sh`. A native Windows path (`C:\...\kache.exe`) would have
    /// its backslashes swallowed as shell escapes there (`C:actions-runner…`),
    /// so emit forward slashes. This is valid for cargo/rustc, cc, and mach on
    /// Windows alike, and is a no-op on Unix (paths have no backslashes).
    pub fn interpolate(&self, s: &str, kache: &Path) -> String {
        let kache_fwd = kache.display().to_string().replace('\\', "/");
        s.replace("{cache}", &kache_fwd)
            .replace("{kache}", &kache_fwd)
            .replace("{objdir}", &self.objdir)
    }

    /// The build env as interpolated `(key, value)` pairs (scenario `env`
    /// only — the baseline kache env is added by the engine).
    pub fn build_env(&self, kache: &Path) -> Vec<(String, String)> {
        self.env
            .iter()
            .map(|(k, v)| (k.clone(), self.interpolate(v, kache)))
            .collect()
    }

    /// Interpolated setup commands.
    pub fn setup_commands(&self, kache: &Path) -> Vec<String> {
        self.setup
            .iter()
            .map(|c| self.interpolate(c, kache))
            .collect()
    }

    /// Interpolated build command.
    pub fn build_command(&self, kache: &Path) -> String {
        self.interpolate(&self.build, kache)
    }

    /// Interpolated preparation command, if the scenario declares one.
    pub fn prepare_command(&self, kache: &Path) -> Option<String> {
        self.prepare.as_deref().map(|c| self.interpolate(c, kache))
    }

    /// Whether setup should be skipped because its marker already exists
    /// (and `force` is not set).
    pub fn setup_satisfied(&self, force: bool) -> bool {
        if force {
            return false;
        }
        match &self.setup_marker {
            Some(m) => expand_home(m).exists(),
            None => false,
        }
    }

    /// Apply every file injection to `checkout` (which must already be
    /// reset to a pristine state). Run before each phase's build.
    pub fn apply_files(&self, checkout: &Path, kache: &Path) -> Result<()> {
        for f in &self.files {
            let raw = match (&f.content, &f.content_file) {
                (Some(c), _) => c.clone(),
                (_, Some(rel)) => std::fs::read_to_string(self.dir.join(rel))
                    .with_context(|| format!("reading content_file {rel}"))?,
                _ => unreachable!("validated in load()"),
            };
            let payload = self.interpolate(&raw, kache);
            let target = checkout.join(&f.path);
            match f.mode {
                FileMode::Write => {
                    if let Some(parent) = target.parent() {
                        std::fs::create_dir_all(parent).ok();
                    }
                    std::fs::write(&target, &payload)
                        .with_context(|| format!("writing {}", target.display()))?;
                }
                FileMode::Append => {
                    use std::io::Write as _;
                    if let Some(parent) = target.parent() {
                        std::fs::create_dir_all(parent).ok();
                    }
                    let mut fh = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&target)
                        .with_context(|| format!("opening {} for append", target.display()))?;
                    fh.write_all(payload.as_bytes())
                        .with_context(|| format!("appending to {}", target.display()))?;
                }
                FileMode::Patch => {
                    // A Windows checkout of the kache repo itself can CRLF-ify
                    // the patch payload (Git for Windows defaults to
                    // core.autocrlf=true; `.gitattributes` pins `* -text` for
                    // fresh checkouts, but a persistent runner's existing
                    // working copy may predate it), while the patch targets a
                    // byte-exact LF upstream tree — `git apply` then rejects
                    // context lines that differ only by `\r`. Try the payload
                    // verbatim first (a patch aimed at genuinely-CRLF content
                    // must stay untouched), then fall back to the
                    // LF-normalized form.
                    let normalized = payload.replace("\r\n", "\n");
                    let mut candidates = vec![payload.as_str()];
                    if normalized != payload {
                        candidates.push(normalized.as_str());
                    }
                    let mut applied = false;
                    for candidate in &candidates {
                        if git_apply_check(checkout, candidate, false)? {
                            git_apply(checkout, candidate, &f.path)?;
                            applied = true;
                            break;
                        }
                    }
                    if !applied {
                        // Reused clone (`--skip-clone`) may already carry this
                        // patch.
                        let mut already_applied = false;
                        for candidate in &candidates {
                            if git_apply_check(checkout, candidate, true)? {
                                already_applied = true;
                                break;
                            }
                        }
                        if !already_applied {
                            bail!(
                                "git apply failed for `{}` — a patch is tied to the target's exact \
                                 lines; re-generate it after a `ref` bump",
                                f.path
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// Pipe `payload` into `git apply` in `checkout`. The caller has already
/// validated the candidate with `git apply --check`, so a failure here is
/// unexpected and fatal.
fn git_apply(checkout: &Path, payload: &str, path_label: &str) -> Result<()> {
    use std::io::Write as _;
    let mut child = std::process::Command::new("git")
        .arg("-C")
        .arg(checkout)
        .args(["apply", "-"])
        .stdin(std::process::Stdio::piped())
        .spawn()
        .context("spawning git apply")?;
    child
        .stdin
        .take()
        .expect("piped stdin")
        .write_all(payload.as_bytes())
        .context("writing diff to git apply")?;
    let status = child.wait().context("waiting for git apply")?;
    if !status.success() {
        bail!("git apply failed for `{path_label}` after a successful `git apply --check`");
    }
    Ok(())
}

fn git_apply_check(checkout: &Path, payload: &str, reverse: bool) -> Result<bool> {
    let mut command = std::process::Command::new("git");
    command.arg("-C").arg(checkout).args(["apply", "--check"]);
    if reverse {
        command.arg("--reverse");
    }
    let mut child = command
        .arg("-")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .context("spawning git apply --check")?;
    {
        use std::io::Write as _;
        child
            .stdin
            .take()
            .expect("piped stdin")
            .write_all(payload.as_bytes())
            .context("writing diff to git apply --check")?;
    }
    let status = child.wait().context("waiting for git apply --check")?;
    Ok(status.success())
}

/// Expand a leading `~` to the home directory.
fn expand_home(p: &str) -> PathBuf {
    if let Some(rest) = p.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(p)
}

fn expected_name_for_path(path: &Path) -> String {
    if path.file_name().and_then(|name| name.to_str()) == Some("scenario.toml") {
        return path
            .parent()
            .and_then(|parent| parent.file_name())
            .and_then(|name| name.to_str())
            .unwrap_or_default()
            .to_string();
    }
    path.file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or_default()
        .to_string()
}

/// Minimal `which`: first `PATH` entry containing an executable named
/// `tool`. Enough for the `requires` skip check.
pub(crate) fn which_on_path(tool: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path).find_map(|dir| executable_in_dir(&dir, tool))
}

/// Find a program that can be launched directly with `std::process::Command`.
/// Unlike [`which_on_path`], this does not accept Windows shell scripts.
pub(crate) fn native_executable_on_path(tool: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path).find_map(|dir| native_executable_in_dir(&dir, tool))
}

/// Find an executable named `tool` in `dir`: the exact name, plus — on
/// Windows — the usual executable extensions, so a bare `cargo` matches
/// `cargo.exe` (PATH entries on Windows hold `*.exe`, not extensionless files).
fn executable_in_dir(dir: &Path, tool: &str) -> Option<PathBuf> {
    if let Some(candidate) = native_executable_in_dir(dir, tool) {
        return Some(candidate);
    }
    #[cfg(windows)]
    for ext in ["cmd", "bat"] {
        let candidate = dir.join(format!("{tool}.{ext}"));
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn native_executable_in_dir(dir: &Path, tool: &str) -> Option<PathBuf> {
    let exact = dir.join(tool);
    if exact.is_file() {
        return Some(exact);
    }
    #[cfg(windows)]
    {
        let candidate = dir.join(format!("{tool}.exe"));
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn executable_in_dir_distinguishes_shell_and_native_programs() {
        let dir = std::env::temp_dir().join(format!("kb-which-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // Exact name is found on every platform.
        std::fs::write(dir.join("bar"), b"x").unwrap();
        assert_eq!(executable_in_dir(&dir, "bar"), Some(dir.join("bar")));
        // A bare `foo` matches `foo.exe` on Windows (the real bug: `cargo`
        // matching `cargo.exe`); on Unix there's no extension to append.
        std::fs::write(dir.join("foo.exe"), b"x").unwrap();
        let got = executable_in_dir(&dir, "foo");
        #[cfg(windows)]
        assert_eq!(got, Some(dir.join("foo.exe")));
        #[cfg(not(windows))]
        assert_eq!(got, None);
        // Shell scripts are valid for shell-driven bench requirements, but
        // not for fixture delegates launched directly by Command.
        std::fs::write(dir.join("baz.cmd"), b"@exit /b 0\r\n").unwrap();
        let shell = executable_in_dir(&dir, "baz");
        let native = native_executable_in_dir(&dir, "baz");
        #[cfg(windows)]
        {
            assert_eq!(shell, Some(dir.join("baz.cmd")));
            assert_eq!(native, None);
        }
        #[cfg(not(windows))]
        {
            assert_eq!(shell, None);
            assert_eq!(native, None);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn write_profile(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(format!("{name}.toml"));
        std::fs::write(&path, body).unwrap();
        path
    }

    #[test]
    fn loads_minimal_profile_and_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_profile(
            dir.path(),
            "demo",
            r#"
name = "demo"
repo = "https://example.com/demo.git"
ref  = "v1"
objdir = "target"
build = "cargo build"
"#,
        );
        let p = BenchProfile::load(&path).unwrap();
        assert_eq!(p.name, "demo");
        assert_eq!(p.git_ref, "v1");
        assert!(p.requires.is_empty());
        assert!(p.files.is_empty());
        assert_eq!(p.dir, dir.path());
    }

    #[test]
    fn rejects_misspelled_bench_fields() {
        let dir = tempfile::tempdir().unwrap();
        let root_typo = write_profile(
            dir.path(),
            "root-typo",
            r#"
name = "root-typo"
repo = "https://example.com/demo.git"
ref = "v1"
objdir = "target"
build = "cargo build"
setup_maker = "~/.ready"
"#,
        );
        let err = BenchProfile::load(&root_typo).unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("unknown field"), "{message}");

        let file_typo = write_profile(
            dir.path(),
            "file-typo",
            r#"
name = "file-typo"
repo = "https://example.com/demo.git"
ref = "v1"
objdir = "target"
build = "cargo build"

[[file]]
path = "config"
mod = "append"
content = "value"
"#,
        );
        let err = BenchProfile::load(&file_typo).unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("unknown field"), "{message}");
    }

    #[test]
    fn all_shipped_bench_schemas_load() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios");
        let selectors = Selectors::parse_many(&["suite:bench".to_string()]).unwrap();
        let profiles = BenchProfile::discover(&root, &selectors).unwrap();
        assert!(!profiles.is_empty());
    }

    /// A Cargo build that fetches inside its timed phase measures the network,
    /// and only for whichever tool builds first in a job. The engine refuses
    /// such a build when it happens; this catches the scenario before it runs.
    #[test]
    fn every_shipped_cargo_bench_fetches_before_it_is_timed() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios");
        let selectors = Selectors::parse_many(&["suite:bench".to_string()]).unwrap();
        let profiles = BenchProfile::discover(&root, &selectors).unwrap();
        let cargo_builds: Vec<_> = profiles
            .iter()
            .filter(|p| {
                p.build
                    .lines()
                    .any(|line| !line.trim_start().starts_with('#') && line.contains("cargo build"))
            })
            .collect();
        assert!(cargo_builds.len() > 10, "{}", cargo_builds.len());
        let missing: Vec<_> = cargo_builds
            .iter()
            .filter(|p| {
                !p.prepare
                    .as_deref()
                    .is_some_and(|c| c.contains("cargo fetch"))
            })
            .map(|p| p.name.as_str())
            .collect();
        assert!(missing.is_empty(), "no untimed `cargo fetch`: {missing:?}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn all_shipped_bench_shell_commands_parse_with_linux_sh() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios");
        let selectors = Selectors::parse_many(&["suite:bench".to_string()]).unwrap();
        let profiles = BenchProfile::discover(&root, &selectors).unwrap();

        for profile in profiles {
            let commands = std::iter::once(("build", profile.build.as_str()))
                .chain(
                    profile
                        .setup
                        .iter()
                        .map(|command| ("setup", command.as_str())),
                )
                .chain(
                    profile
                        .prepare
                        .as_deref()
                        .map(|command| ("prepare", command)),
                );
            for (kind, command) in commands {
                let output = std::process::Command::new("sh")
                    .args(["-n", "-c", command])
                    .output()
                    .expect("sh is available on Linux");
                assert!(
                    output.status.success(),
                    "{} {kind} command is not valid POSIX sh: {}",
                    profile.name,
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }
    }

    #[test]
    fn name_must_match_file_stem() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_profile(
            dir.path(),
            "demo",
            r#"
name = "wrong"
repo = "r"
ref  = "v1"
objdir = "target"
build = "b"
"#,
        );
        let err = BenchProfile::load(&path).unwrap_err().to_string();
        assert!(
            err.contains("does not match scenario directory"),
            "got: {err}"
        );
    }

    #[test]
    fn interpolation_substitutes_kache_and_objdir() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_profile(
            dir.path(),
            "demo",
            r#"
name = "demo"
repo = "r"
ref  = "v1"
objdir = "obj-bench"
build = "{kache} build --out {objdir}"
[env]
CC = "{kache} cc"
"#,
        );
        let p = BenchProfile::load(&path).unwrap();
        let kache = Path::new("/usr/local/bin/kache");
        assert_eq!(
            p.build_command(kache),
            "/usr/local/bin/kache build --out obj-bench"
        );
        assert_eq!(
            p.build_env(kache),
            vec![("CC".to_string(), "/usr/local/bin/kache cc".to_string())]
        );
    }

    #[test]
    fn prepare_is_optional_and_interpolated() {
        let dir = tempfile::tempdir().unwrap();
        let without = write_profile(
            dir.path(),
            "plain",
            r#"
name = "plain"
repo = "r"
ref  = "v1"
objdir = "target"
build = "b"
"#,
        );
        let p = BenchProfile::load(&without).unwrap();
        assert_eq!(p.prepare_command(Path::new("/k")), None);

        let with = write_profile(
            dir.path(),
            "prepared",
            r#"
name = "prepared"
repo = "r"
ref  = "v1"
objdir = "obj"
build = "b"
prepare = "{kache} fetch --into {objdir}"
"#,
        );
        let p = BenchProfile::load(&with).unwrap();
        assert_eq!(
            p.prepare_command(Path::new("/k")).as_deref(),
            Some("/k fetch --into obj")
        );
    }

    /// The perf gate's subject must fetch before its first timed build, or
    /// whichever side runs first pays for the downloads and the other does
    /// not.
    #[test]
    fn short_profiles_share_sources_and_fetch_before_timing() {
        for project in ["hk", "eza"] {
            let baseline = BenchProfile::load(&repo_profile(project)).unwrap();
            for suffix in ["", "-sccache", "-mbx"] {
                let profile =
                    BenchProfile::load(&repo_profile(&format!("{project}{suffix}"))).unwrap();
                assert_eq!(profile.repo, baseline.repo);
                assert_eq!(profile.git_ref, baseline.git_ref);
                assert_eq!(profile.objdir, baseline.objdir);
                assert_eq!(
                    profile.prepare_command(Path::new("/cache")).as_deref(),
                    Some("cargo fetch --locked")
                );
                if suffix == "-sccache" {
                    let env: std::collections::HashMap<_, _> =
                        profile.build_env(Path::new("/cache")).into_iter().collect();
                    assert_eq!(env.get("HOST_CC").map(String::as_str), Some("/cache cc"));
                    assert_eq!(env.get("HOST_CXX").map(String::as_str), Some("/cache c++"));
                }
            }
        }
    }

    #[test]
    fn file_mode_defaults_to_write_and_validates_payload() {
        let dir = tempfile::tempdir().unwrap();
        // missing both content and content_file
        let bad = write_profile(
            dir.path(),
            "demo",
            r#"
name = "demo"
repo = "r"
ref  = "v1"
objdir = "target"
build = "b"
[[file]]
path = "mozconfig"
"#,
        );
        assert!(
            BenchProfile::load(&bad)
                .unwrap_err()
                .to_string()
                .contains("needs content")
        );

        let ok = write_profile(
            dir.path(),
            "demo2",
            r#"
name = "demo2"
repo = "r"
ref  = "v1"
objdir = "target"
build = "b"
[[file]]
path = "mozconfig"
content = "x"
"#,
        );
        let p = BenchProfile::load(&ok).unwrap();
        assert_eq!(p.files[0].mode, FileMode::Write);
    }

    #[test]
    fn apply_files_write_and_append() {
        let dir = tempfile::tempdir().unwrap();
        let checkout = tempfile::tempdir().unwrap();
        // pre-existing repo-owned file
        std::fs::write(checkout.path().join("config.toml"), "[existing]\n").unwrap();
        let path = write_profile(
            dir.path(),
            "demo",
            r#"
name = "demo"
repo = "r"
ref  = "v1"
objdir = "target"
build = "b"

[[file]]
path = "mozconfig"
content = "wrapper={kache}\n"

[[file]]
path = "config.toml"
mode = "append"
content = "[build]\nrustc-wrapper = \"{kache}\"\n"
"#,
        );
        let p = BenchProfile::load(&path).unwrap();
        p.apply_files(checkout.path(), Path::new("/k")).unwrap();

        assert_eq!(
            std::fs::read_to_string(checkout.path().join("mozconfig")).unwrap(),
            "wrapper=/k\n"
        );
        // append preserved the repo's own content
        let cfg = std::fs::read_to_string(checkout.path().join("config.toml")).unwrap();
        assert!(cfg.starts_with("[existing]\n"));
        assert!(cfg.contains("rustc-wrapper = \"/k\""));
    }

    #[test]
    fn setup_marker_skips_when_present() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("done");
        std::fs::write(&marker, "").unwrap();
        let path = write_profile(
            dir.path(),
            "demo",
            &format!(
                r#"
name = "demo"
repo = "r"
ref  = "v1"
objdir = "target"
build = "b"
setup = ["echo hi"]
setup_marker = "{}"
"#,
                // Forward slashes: backslashes are escape sequences in TOML
                // strings, so a raw Windows path would fail to parse.
                marker.display().to_string().replace('\\', "/")
            ),
        );
        let p = BenchProfile::load(&path).unwrap();
        assert!(p.setup_satisfied(false), "marker exists → skip");
        assert!(!p.setup_satisfied(true), "force → run anyway");
    }

    #[test]
    fn discover_disambiguates_short_profile_to_exact_name() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios");
        let base = ["suite:bench".to_string(), "backend:kache".to_string()];

        // `name:firefox` is a SUBSTRING match, so it catches the
        // host-native (`bench-firefox`) cross-clone scenario plus its pull-scenario
        // variants. Discovery then disambiguates to the scenario whose exact name
        // the profile names (`bench-firefox`), so `just bench firefox` resolves
        // to a single scenario without an `os:`-flavored discriminator tag (#458).
        let mut firefox_sel = base.to_vec();
        firefox_sel.push("name:firefox".to_string());
        let firefox =
            BenchProfile::discover(&root, &Selectors::parse_many(&firefox_sel).unwrap()).unwrap();
        assert_eq!(
            firefox.len(),
            1,
            "short `firefox` profile resolves to exactly one scenario"
        );
        assert_eq!(firefox[0].name, "bench-firefox");

        // Exact match for the cross-clone Windows scenario.
        let mut win_sel = base.to_vec();
        win_sel.push("name:bench-firefox-windows".to_string());
        let win = BenchProfile::discover(&root, &Selectors::parse_many(&win_sel).unwrap()).unwrap();
        assert_eq!(win.len(), 1);
        assert_eq!(win[0].name, "bench-firefox-windows");

        // Exact match for the pull-scenario Windows variant.
        let mut pull_win_sel = base.to_vec();
        pull_win_sel.push("name:bench-firefox-pull-windows".to_string());
        let pull_win =
            BenchProfile::discover(&root, &Selectors::parse_many(&pull_win_sel).unwrap()).unwrap();
        assert_eq!(pull_win.len(), 1);
        assert_eq!(pull_win[0].name, "bench-firefox-pull-windows");
    }

    #[test]
    fn discover_disambiguates_mbx_hk_from_its_pull_variant() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios");
        for (name, expected) in [("hk", "bench-hk-mbx"), ("hk-pull", "bench-hk-pull-mbx")] {
            let selectors = Selectors::parse_many(&[
                "suite:bench".into(),
                "backend:mbx".into(),
                format!("name:{name}"),
            ])
            .unwrap();
            let profiles = BenchProfile::discover(&root, &selectors).unwrap();
            assert_eq!(profiles.len(), 1);
            assert_eq!(profiles[0].name, expected);
        }
    }

    /// `just bench-mbx firefox` must select the mbx arm, and that arm must
    /// build the tree bench-firefox builds, through `mbx exec`.
    #[test]
    fn firefox_mbx_arm_builds_the_firefox_tree_through_mbx_exec() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios");
        let selectors = Selectors::parse_many(&[
            "suite:bench".into(),
            "backend:mbx".into(),
            "name:firefox".into(),
        ])
        .unwrap();
        let profiles = BenchProfile::discover(&root, &selectors).unwrap();
        assert_eq!(profiles.len(), 1);
        let mbx = &profiles[0];
        assert_eq!(mbx.name, "bench-firefox-mbx");

        let kache = BenchProfile::load(&repo_profile("firefox")).unwrap();
        assert_eq!(mbx.repo, kache.repo);
        assert_eq!(mbx.git_ref, kache.git_ref);
        let patches = |profile: &BenchProfile| {
            profile
                .files
                .iter()
                .filter(|file| file.mode == FileMode::Patch)
                .map(|file| {
                    let path = file.content_file.as_deref().expect("patch file");
                    path.rsplit('/').next().unwrap().to_string()
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(patches(mbx), patches(&kache));

        let build = mbx.build_command(Path::new("/m"));
        assert!(build.contains("/m exec sh -c"), "{build}");
        assert!(build.contains("./mach build"), "{build}");
    }

    fn repo_profile(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("../../scenarios/bench-{name}/scenario.toml"))
    }

    /// Build a profile whose only file injection is one Patch entry with the
    /// given payload, targeting `hello.txt`.
    fn patch_only_profile(payload: &str) -> BenchProfile {
        let mut p = BenchProfile::load(&repo_profile("firefox")).expect("firefox.toml loads");
        p.files = vec![FileInject {
            path: "hello.txt".to_string(),
            mode: FileMode::Patch,
            content: Some(payload.to_string()),
            content_file: None,
        }];
        p
    }

    const HELLO_PATCH_LF: &str = "\
diff --git a/hello.txt b/hello.txt
--- a/hello.txt
+++ b/hello.txt
@@ -1,3 +1,3 @@
 first line
-second line
+patched line
 third line
";

    /// A hermetic checkout dir for the patch tests: a real git repo with
    /// line-ending conversion pinned off. In a bare (non-repo) tempdir,
    /// `git apply` falls back to the GLOBAL git config, and Windows CI sets
    /// core.autocrlf=true there — git then rewrites the patched result as
    /// CRLF and byte-exact assertions fail. Real bench checkouts get the
    /// same guarantee from the upstream repo's own attributes (Firefox pins
    /// `* -text`), so pinning here mirrors production, not just CI hygiene.
    fn hermetic_checkout() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let status = std::process::Command::new("git")
                .arg("-C")
                .arg(dir.path())
                .args(args)
                .status()
                .expect("running git");
            assert!(status.success(), "git {args:?} failed");
        };
        git(&["init", "-q"]);
        git(&["config", "core.autocrlf", "false"]);
        dir
    }

    /// The Windows-runner regression: kache's own checkout CRLF-ifies the
    /// patch payload (core.autocrlf=true, pre-`.gitattributes` working copy)
    /// while the pinned upstream target stays LF. `apply_files` must fall
    /// back to the LF-normalized payload instead of failing the bench at
    /// apply time.
    #[test]
    fn crlf_ified_patch_payload_applies_against_lf_target() {
        let checkout = hermetic_checkout();
        std::fs::write(
            checkout.path().join("hello.txt"),
            "first line\nsecond line\nthird line\n",
        )
        .unwrap();

        let crlf_payload = HELLO_PATCH_LF.replace('\n', "\r\n");
        patch_only_profile(&crlf_payload)
            .apply_files(checkout.path(), Path::new("/k"))
            .expect("CRLF-ified patch must self-heal against an LF target");

        assert_eq!(
            std::fs::read_to_string(checkout.path().join("hello.txt")).unwrap(),
            "first line\npatched line\nthird line\n",
        );
    }

    /// The inverse must keep working verbatim: a patch that genuinely targets
    /// CRLF content applies as-is (candidate 1) and is never LF-normalized
    /// into a mismatch.
    #[test]
    fn genuinely_crlf_patch_still_applies_to_crlf_target() {
        let checkout = hermetic_checkout();
        std::fs::write(
            checkout.path().join("hello.txt"),
            "first line\r\nsecond line\r\nthird line\r\n",
        )
        .unwrap();

        // Context and body lines carry \r (part of the line content, as a
        // diff of CRLF files would); the patch structure itself is LF.
        let crlf_target_payload = HELLO_PATCH_LF
            .replace("first line", "first line\r")
            .replace("second line", "second line\r")
            .replace("patched line", "patched line\r")
            .replace("third line", "third line\r");
        patch_only_profile(&crlf_target_payload)
            .apply_files(checkout.path(), Path::new("/k"))
            .expect("a patch targeting CRLF content must apply verbatim");

        assert_eq!(
            std::fs::read_to_string(checkout.path().join("hello.txt")).unwrap(),
            "first line\r\npatched line\r\nthird line\r\n",
        );
    }

    /// A patch that matches under neither form still fails with the
    /// regenerate hint — normalization must not mask genuine drift.
    #[test]
    fn stale_patch_still_fails_with_regenerate_hint() {
        let checkout = hermetic_checkout();
        std::fs::write(
            checkout.path().join("hello.txt"),
            "completely\ndifferent\ncontent\n",
        )
        .unwrap();

        let err = patch_only_profile(HELLO_PATCH_LF)
            .apply_files(checkout.path(), Path::new("/k"))
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("re-generate it after a `ref` bump"),
            "got: {err:#}"
        );
    }

    /// The shipped Firefox scenario loads and renders the mozconfig the
    /// old hardcoded `write_mozconfig` produced (parity check for the
    /// migration off the Firefox-specific code path).
    #[test]
    fn shipped_firefox_profile_renders_mozconfig() {
        let p = BenchProfile::load(&repo_profile("firefox")).expect("firefox.toml loads");
        assert_eq!(p.name, "bench-firefox");
        assert_eq!(p.objdir, "obj-kache-bench");
        assert_eq!(p.setup_marker.as_deref(), Some("~/.mozbuild"));
        assert_eq!(p.build_command(Path::new("/k")), "./mach build");

        // The patch-mode entries target a real Firefox checkout (their diffs
        // don't apply to an empty tempdir); the bench run exercises those. Here
        // we only render the content files — i.e. the mozconfig parity check.
        let mut content_only = p.clone();
        content_only.files.retain(|f| f.mode != FileMode::Patch);
        let checkout = tempfile::tempdir().unwrap();
        content_only
            .apply_files(checkout.path(), Path::new("/k"))
            .unwrap();
        let moz = std::fs::read_to_string(checkout.path().join("mozconfig")).unwrap();
        assert!(moz.starts_with("# Generated by kache-scenario"));
        assert!(moz.contains("ac_add_options --with-compiler-wrapper=/k"));
        assert!(moz.contains("mk_add_options \"export RUSTC_WRAPPER=/k\""));
        assert!(moz.contains("mk_add_options \"export CARGO_INCREMENTAL=0\""));
        assert!(moz.contains("mk_add_options MOZ_OBJDIR=@TOPSRCDIR@/obj-kache-bench"));
        assert!(moz.contains("ac_add_options --host=\"$rust_target\""));
        assert!(moz.contains("ac_add_options --target=\"$rust_target\""));
        assert!(
            !moz.contains("{kache}") && !moz.contains("{objdir}"),
            "placeholders must be interpolated"
        );
        // Cross-clone convergence knobs the scenario adds on top of the
        // base mozconfig.
        assert!(moz.contains("mk_add_options \"export KACHE_CACHE_EXECUTABLES=1\""));
        assert!(moz.contains("mk_add_options \"export KACHE_BASE_DIR=@TOPSRCDIR@\""));
        assert!(moz.contains("mk_add_options \"export MOZ_BUILD_DATE=20260101000000\""));
        assert!(moz.contains("export KACHE_PATH_ONLY_ENV_VARS=BUILDCONFIG_RS,"));
        assert!(moz.ends_with('\n'), "mozconfig is newline-terminated");
    }

    #[test]
    fn shipped_firefox_windows_profiles_carry_the_expected_patches() {
        let p = BenchProfile::load(&repo_profile("firefox-windows"))
            .expect("firefox-windows.toml loads");
        assert_eq!(p.name, "bench-firefox-windows");
        let patches = p
            .files
            .iter()
            .filter(|file| file.mode == FileMode::Patch)
            .map(|file| file.content_file.as_deref().expect("patch file"))
            .collect::<Vec<_>>();
        // The first two are Mozilla's own fixes that FIREFOX_151_0_RELEASE lacks:
        // cbindgen visibility (Bug 2046162) and the gecko-profiler bindgen
        // alias under libclang 21 (Bug 2038918, #1017).
        // The third links the library that std needs since Rust 1.100.
        assert_eq!(patches.len(), 3, "{patches:?}");
        assert!(patches[0].ends_with("firefox-cbindgen-visibility.patch"));
        assert!(patches[1].ends_with("firefox-gecko-profiler-bindgen.patch"));
        assert!(patches[2].ends_with("firefox-crashhelper-synchronization.patch"));
        let pull = BenchProfile::load(&repo_profile("firefox-pull-windows"))
            .expect("firefox-pull-windows.toml loads");
        assert!(pull.files.iter().any(|file| {
            file.mode == FileMode::Patch && file.content_file.as_deref() == Some(patches[2])
        }));
        let mozconfig = p
            .files
            .iter()
            .find(|file| file.path == "mozconfig")
            .expect("mozconfig entry");
        assert!(
            !mozconfig
                .content
                .as_deref()
                .expect("inline mozconfig")
                .contains("KACHE_PATH_ONLY_ENV_VARS")
        );
    }

    /// The shipped Lance scenario wires kache via `RUSTC_WRAPPER`, exposes the
    /// system protobuf includes to prost-build, honours the tree's
    /// rust-toolchain.toml, and builds the `lance` crate.
    #[test]
    fn shipped_lance_profile_is_rustc_wrapper_only() {
        let p = BenchProfile::load(&repo_profile("lance")).expect("lance.toml loads");
        assert_eq!(p.name, "bench-lance");
        assert_eq!(p.objdir, "target");
        assert_eq!(p.repo, "https://github.com/lance-format/lance.git");
        assert_eq!(p.git_ref, "v10.0.0");
        assert_eq!(p.files.len(), 3);
        for file in &p.files {
            assert_eq!(file.mode, FileMode::Write);
            assert!(file.path.starts_with("protos/google/protobuf/"));
        }
        let well_known_types = p
            .files
            .iter()
            .map(|file| file.path.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            well_known_types,
            std::collections::BTreeSet::from([
                "protos/google/protobuf/any.proto",
                "protos/google/protobuf/empty.proto",
                "protos/google/protobuf/timestamp.proto",
            ])
        );
        assert!(
            p.env.is_empty(),
            "no extra env — CARGO_INCREMENTAL is an engine baseline, not a profile var"
        );
        assert!(p.requires.iter().any(|tool| tool == "protoc"));
        assert!(
            p.build_command(Path::new("/k"))
                .contains("cargo build --release -p lance")
        );
        assert!(
            p.build_command(Path::new("/k")).contains("KACHE_BASE_DIR"),
            "cross-clone path portability must be set in the build script"
        );
    }

    /// The shipped OpenDAL scenario wires kache via `RUSTC_WRAPPER` only
    /// (no file injection, no CC/CXX — aws-lc-sys stays outside kache),
    /// builds the `core/` workspace with the portable service-feature set,
    /// and wipes `core/target` between phases.
    #[test]
    fn shipped_opendal_profile_is_rustc_wrapper_only() {
        let p = BenchProfile::load(&repo_profile("opendal")).expect("opendal.toml loads");
        assert_eq!(p.name, "bench-opendal");
        assert_eq!(p.objdir, "core/target");
        assert!(p.files.is_empty(), "opendal uses RUSTC_WRAPPER only");
        assert!(
            p.env.is_empty(),
            "no extra env — CARGO_INCREMENTAL is an engine baseline, not a profile var"
        );
        let build = p.build_command(Path::new("/k"));
        assert!(build.contains("cd core"), "{build}");
        assert!(
            build.contains("cargo build --release --locked --features"),
            "{build}"
        );
        assert!(build.contains("services-s3"), "{build}");
        assert!(
            !build.contains("opendal_features=\"\n"),
            "the quoted Cargo feature list must not contain newlines"
        );
        assert!(
            !build.contains("services-rocksdb"),
            "rocksdb needs a preinstalled native lib"
        );
    }

    /// The shipped cuda-oxide scenario runs upstream's GPU-less examples
    /// compile: the pinned nightly installed untimed per clone, every example
    /// workspace sharing the objdir as CARGO_TARGET_DIR, pinned by commit.
    #[test]
    fn shipped_cuda_oxide_profile_runs_upstream_examples_compile() {
        let p = BenchProfile::load(&repo_profile("cuda-oxide")).expect("cuda-oxide.toml loads");
        assert_eq!(p.name, "bench-cuda-oxide");
        assert_eq!(p.objdir, "target");
        assert_eq!(p.repo, "https://github.com/NVlabs/cuda-oxide.git");
        assert_eq!(p.git_ref.len(), 40, "pin by commit SHA, not a tag");
        assert!(
            p.files.is_empty(),
            "cuda-oxide owns its rust-toolchain.toml"
        );
        assert!(
            p.env.is_empty(),
            "no extra env — CARGO_INCREMENTAL is an engine baseline, not a profile var"
        );
        let prepare = p
            .prepare_command(Path::new("/k"))
            .expect("prepare installs the pinned toolchain");
        assert!(
            prepare.starts_with("unset RUSTUP_TOOLCHAIN"),
            "an inherited toolchain override breaks the rustc-dev backend: {prepare}"
        );
        let build = p.build_command(Path::new("/k"));
        assert!(
            build.contains("scripts/smoketest.sh --compile-only"),
            "{build}"
        );
        assert!(
            build.contains("export CARGO_TARGET_DIR=\"$repo/target\""),
            "{build}"
        );
        assert!(build.contains("KACHE_BASE_DIR"), "{build}");
        assert!(build.contains("unset RUSTUP_TOOLCHAIN"), "{build}");
        assert!(
            build.contains("rm -rf \"$repo/crates/rustc-codegen-cuda/target\""),
            "the backend target dir sits outside the objdir and must be rebuilt per phase"
        );
        assert!(
            build.contains("export CARGO_TERM_COLOR=never"),
            "colour codes hide the smoketest's compile-error markers"
        );
    }

    /// The patched cuda-oxide arm runs the same job as `bench-cuda-oxide` with
    /// one multi-file patch that declares every backend output, and trusts
    /// the backend so kache caches those compiles.
    #[test]
    fn shipped_cuda_oxide_patched_profile_matches_the_plain_arm_plus_patch() {
        let plain = BenchProfile::load(&repo_profile("cuda-oxide")).expect("cuda-oxide.toml loads");
        let p = BenchProfile::load(&repo_profile("cuda-oxide-patched"))
            .expect("cuda-oxide-patched.toml loads");
        assert_eq!(p.name, "bench-cuda-oxide-patched");
        assert_eq!(
            (&p.repo, &p.git_ref, &p.objdir),
            (&plain.repo, &plain.git_ref, &plain.objdir)
        );
        assert_eq!(p.files.len(), 1);
        let patch = &p.files[0];
        assert_eq!(patch.mode, FileMode::Patch);
        let rel = patch
            .content_file
            .as_deref()
            .expect("patch comes from a file");
        let payload = std::fs::read_to_string(
            repo_profile("cuda-oxide-patched")
                .parent()
                .unwrap()
                .join(rel),
        )
        .expect("patch file exists");
        assert!(payload.contains("crates/cargo-oxide/src/commands/side_files.rs"));
        assert!(payload.contains("crates/rustc-codegen-cuda/src/lib.rs"));
        let build = p.build_command(Path::new("/k"));
        assert!(
            build.contains("export KACHE_TRUST_CODEGEN_BACKENDS=1"),
            "{build}"
        );
        assert_eq!(
            build.replace("\n# The patch declares every backend output, so the backend can be trusted.\nexport KACHE_TRUST_CODEGEN_BACKENDS=1\n", ""),
            plain.build_command(Path::new("/k")),
            "only the trust opt-in may differ from the plain arm's build"
        );
    }

    /// The shipped eza scenario measures both compiler families: rustc through
    /// the engine's wrapper, and the bundled libgit2/zlib objects through the
    /// host-only cc-rs wrappers `kache init` writes. It builds release, which
    /// is the only fat-LTO profile in the suite, honours the tree's own
    /// rust-toolchain.toml, and pins the clone by commit SHA.
    #[test]
    fn shipped_eza_profile_wires_host_cc_and_builds_release() {
        let p = BenchProfile::load(&repo_profile("eza")).expect("eza.toml loads");
        assert_eq!(p.name, "bench-eza");
        assert_eq!(p.objdir, "target");
        assert_eq!(p.repo, "https://github.com/eza-community/eza.git");
        assert_eq!(p.git_ref.len(), 40, "pin by commit SHA, not a tag");
        assert!(
            p.files.is_empty(),
            "eza owns its rust-toolchain.toml — nothing to inject"
        );
        let env = p.build_env(Path::new("/k"));
        let host_cc = env
            .iter()
            .find(|(k, _)| k == "HOST_CC")
            .expect("HOST_CC entry");
        assert_eq!(host_cc.1, "/k cc");
        assert!(env.iter().any(|(k, v)| k == "HOST_CXX" && v == "/k c++"));
        assert!(
            env.iter()
                .any(|(k, v)| k == "CC_KNOWN_WRAPPER_CUSTOM" && v == "kache")
        );
        assert!(
            !env.iter().any(|(k, _)| k == "CC" || k == "CXX"),
            "CC/CXX stay untouched so cc-rs picks the host-only wrappers"
        );
        let build = p.build_command(Path::new("/k"));
        assert!(build.contains("cargo build --release --locked"), "{build}");
        assert!(
            build.contains("KACHE_BASE_DIR"),
            "cross-clone path portability must be set in the build script"
        );
    }

    #[test]
    fn source_ref_next_parses_and_marks_pull() {
        let dir = tempfile::tempdir().unwrap();
        // The scenario name must match the parent dir; load() enforces that,
        // so name the dir `bench-x` via a nested path.
        let scen_dir = dir.path().join("bench-x");
        std::fs::create_dir_all(&scen_dir).unwrap();
        let toml_path = scen_dir.join("scenario.toml");
        std::fs::write(
            &toml_path,
            r#"
name = "bench-x"
build = "true"
[source]
kind = "clone"
repo = "https://example.invalid/x.git"
ref = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
ref_next = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
objdir = "obj"
"#,
        )
        .unwrap();
        let p = BenchProfile::load(&toml_path).unwrap();
        assert_eq!(
            p.ref_next.as_deref(),
            Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        );
        assert!(p.is_pull());
    }

    #[test]
    fn source_without_ref_next_is_not_pull() {
        let dir = tempfile::tempdir().unwrap();
        let scen_dir = dir.path().join("bench-y");
        std::fs::create_dir_all(&scen_dir).unwrap();
        let toml_path = scen_dir.join("scenario.toml");
        std::fs::write(
            &toml_path,
            r#"
name = "bench-y"
build = "true"
[source]
kind = "clone"
repo = "https://example.invalid/y.git"
ref = "v1"
objdir = "obj"
"#,
        )
        .unwrap();
        let p = BenchProfile::load(&toml_path).unwrap();
        assert_eq!(p.ref_next, None);
        assert!(!p.is_pull());
    }

    #[test]
    fn interpolate_forward_slashes_kache_path_for_shell_sourced_files() {
        let dir = tempfile::tempdir().unwrap();
        let scen_dir = dir.path().join("bench-z");
        std::fs::create_dir_all(&scen_dir).unwrap();
        let toml_path = scen_dir.join("scenario.toml");
        std::fs::write(
            &toml_path,
            r#"
name = "bench-z"
build = "{kache} build"
[source]
kind = "clone"
repo = "https://example.invalid/z.git"
ref = "v1"
objdir = "obj"
"#,
        )
        .unwrap();
        let p = BenchProfile::load(&toml_path).unwrap();
        // A native Windows path (one component on Unix; `display()` keeps the
        // backslashes) must be emitted forward-slashed so it survives being
        // sourced by mach's msys `sh` in the mozconfig.
        let win = Path::new(r"C:\actions-runner\x\target\release\kache.exe");
        let out = p.interpolate("wrapper={kache}", win);
        assert_eq!(out, "wrapper=C:/actions-runner/x/target/release/kache.exe");
        assert!(!out.contains('\\'), "no backslashes may survive: {out}");
    }
}
