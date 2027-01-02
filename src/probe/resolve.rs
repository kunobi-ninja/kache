//! Parse `cc -###` output into the codegen-semantic token list that
//! identifies a compile.
//!
//! `cc -###` prints the fully-resolved `-cc1` invocation the compiler
//! driver *would* run — every flag, modeled or not, expanded to its
//! concrete form. `-march=native` becomes `-target-cpu <cpu>` plus a
//! list of `-target-feature +<f>`; `-ffast-math` becomes a dozen
//! concrete tokens (`-menable-no-infs`, `-ffp-contract=fast`, …).
//! Hashing that line is a complete, assertion-free answer to "what
//! code will this produce" — which is what lets it replace a
//! hand-curated flag allow-list: the compiler itself tells us.
//!
//! Two transforms turn the raw `-###` output into a key-stable token
//! list:
//!
//! 1. **Extract the `-cc1` line.** `-###` emits a version banner plus
//!    one quoted command line per driver subprocess; the compile is
//!    the line carrying the `-cc1` token.
//!
//! 2. **Sentinel host-local paths.** Roughly half the line is absolute
//!    paths — the CWD (`-fdebug-compilation-dir`), the toolchain
//!    (`-resource-dir`), the SDK (`-isysroot`, `-internal-isystem` …),
//!    the input and output files. Their *effect* on the object is
//!    already keyed elsewhere: header content by the preprocessor
//!    hash, compiler identity by the `--version` probe. So the path
//!    *strings* are pure machine-local noise — each is replaced with a
//!    [`PATH_SENTINEL`]. This makes the key portable across machines
//!    and worktrees.
//!
//!    The sentinel pass is **safe by construction**: a path is only
//!    recognised where a path can legally start — token start, just
//!    after `=`, or just after the `-I` prefix — and only as an
//!    absolute path: POSIX `/…`, or (when `windows_aware`) a Windows
//!    drive (`C:\…` / `C:/…`) or UNC (`\\…`) path. A codegen-semantic
//!    `-cc1` token is never an absolute path (they are `-flag`,
//!    `-flag=word`, `+feature`, or short bare words; none start `/`,
//!    `\\`, or `<letter>:<sep>`). After `=` a path is blanked only for
//!    the flags in [`PATH_NOISE_FLAGS`]: the value of a `-D` or a prefix
//!    map reaches the object, so the caller has to key it.
//!
//!    `windows_aware` is **dialect-gated by the caller**: it is off for
//!    clang-cl, whose objects keep raw native paths (it ignores
//!    `-ffile-prefix-map`), so its key must stay path-literal /
//!    machine-local (#299/#312). gnu/clang remap the object's paths via
//!    `-ffile-prefix-map`, so blanking them in the key is portable and
//!    correct.

/// Replaces every host-local path in the resolved invocation. Two
/// builds that differ only in where their toolchain / SDK / sources
/// live collapse to the same token list — and therefore share a cache
/// entry, which is correct: the paths' *content* is keyed elsewhere.
pub const PATH_SENTINEL: &str = "<path>";

/// Codegen-semantic tokens plus host-local SDK/toolchain paths extracted from
/// a `cc -###` compile line before path sentinelling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedInvocation {
    pub tokens: Vec<String>,
    pub isysroot: Option<String>,
    pub resource_dir: Option<String>,
    /// See [`driver_include_dirs`]. Empty when the line names none for certain.
    pub include_dirs: Vec<String>,
}

/// Extract the last non-empty value of a two-token `-flag <value>` pair from
/// raw (pre-sentinel) `-cc1` / `cc1` tokens.
fn extract_cc1_flag_value(toks: &[String], flag: &str) -> Option<String> {
    let mut value = None;
    let mut iter = toks.iter();
    while let Some(tok) = iter.next() {
        if tok == flag
            && let Some(candidate) = iter.next()
            && !candidate.is_empty()
        {
            value = Some(candidate.clone());
        }
    }
    value
}

/// Find the `-cc1` command line in `cc -###` output, or `None` if
/// there isn't one (a failed or non-compile invocation). The caller
/// then treats the compile as unresolvable — passthrough, not a guess.
pub fn extract_cc1_line(stderr: &str) -> Option<&str> {
    stderr
        .lines()
        .map(str::trim)
        .find(|line| line.contains("\"-cc1\""))
}

/// What a clang driver's `-###` output says about the driver itself.
pub struct DriverIdentity<'a> {
    /// Every line before the first command.
    pub banner: &'a str,
    /// The program of the `-cc1` command. clang runs `-cc1` in its own
    /// executable, so for clang this is the driver.
    pub program: String,
}

/// The banner and `-cc1` program of `-###` output, or `None` when either is
/// missing. gcc has no `-cc1` command: it names a separate `cc1`.
pub fn driver_identity(stderr: &str) -> Option<DriverIdentity<'_>> {
    Some(DriverIdentity {
        banner: driver_banner(stderr)?,
        program: cc1_program(stderr)?,
    })
}

/// Every line before the first command, or `None` when none of them carries a
/// version. clang prints the lines `--version` does, then its commands
/// indented by a space. A warning printed before the commands stays in.
fn driver_banner(stderr: &str) -> Option<&str> {
    let mut end = 0;
    let mut versioned = false;
    for line in stderr.split_inclusive('\n') {
        if line.starts_with(char::is_whitespace) {
            break;
        }
        versioned |= line.contains(" version ");
        end += line.len();
    }
    versioned.then(|| &stderr[..end])
}

/// The program that runs the `-cc1` command: the token right before `-cc1`
/// at the head of its line.
fn cc1_program(stderr: &str) -> Option<String> {
    let mut tokens = tokenize(extract_cc1_line(stderr)?).into_iter();
    let program = tokens.next()?;
    (tokens.next()? == "-cc1").then_some(program)
}

/// Split one `-###` command line into its tokens.
///
/// `-###` quotes every argument with `"`, escaping an embedded `"` or
/// `\` with a backslash. Characters outside quotes (the separating
/// spaces) are ignored.
fn tokenize(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '"' {
            continue;
        }
        let mut tok = String::new();
        while let Some(c) = chars.next() {
            match c {
                '"' => break,
                '\\' => match chars.peek() {
                    Some('"') | Some('\\') => tok.push(chars.next().unwrap()),
                    _ => tok.push('\\'),
                },
                _ => tok.push(c),
            }
        }
        out.push(tok);
    }
    out
}

/// Whether `s` begins with an absolute path.
///
/// POSIX `/…` is always recognised. When `windows_aware`, also recognise
/// the absolute Windows forms a driver emits on Windows: a drive path
/// (`C:\…` / `C:/…`) and a UNC / extended path (`\\server\share`,
/// `\\?\C:\…`). The whole matched path is replaced with a sentinel, so
/// internal case / separator never matters — only the *start* is tested.
///
/// `windows_aware` is gated by dialect at the call site: it is **off for
/// clang-cl**, whose objects keep raw native paths (no `-ffile-prefix-map`
/// remap), so its key must stay path-literal — see the sentinel pass docs
/// and #299/#312. For gnu/clang the object's paths *are* remapped, so
/// blanking them in the key is portable and correct.
fn is_abs_path_start(s: &str, windows_aware: bool) -> bool {
    if s.starts_with('/') {
        return true;
    }
    if !windows_aware {
        return false;
    }
    let b = s.as_bytes();
    // UNC / extended-length (`\\server\share`, `\\?\C:\…`).
    if s.starts_with("\\\\") {
        return true;
    }
    // Drive path: ASCII letter, `:`, then a separator.
    b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && (b[2] == b'\\' || b[2] == b'/')
}

/// The `-flag=<path>` tokens whose path is keyed elsewhere or never reaches
/// the object. Any other value after `=` stays in the token list: a `-D` or
/// prefix-map value ends up in the object, and an unknown flag's may.
const PATH_NOISE_FLAGS: &[&str] = &[
    // The working directory, which the prefix maps rewrite in the object.
    // For clang-cl the key folds it when there is debug info.
    "-fdebug-compilation-dir=",
    "-fcoverage-compilation-dir=",
    // The output path. For clang-cl the key folds it with the directory.
    "-object-file-name=",
    // An extra line of the dependency file, such as the SDK's settings.
    "-fdepfile-entry=",
    // Where gcc looks for plugins.
    "-iplugindir=",
];

/// Split a [`PATH_NOISE_FLAGS`] token after its `=`.
fn path_noise_value(tok: &str) -> Option<(&str, &str)> {
    let (head, value) = tok.split_at(tok.find('=')? + 1);
    PATH_NOISE_FLAGS.contains(&head).then_some((head, value))
}

/// Replace any host-local path inside one token with [`PATH_SENTINEL`].
///
/// A path is recognised only where one can legally begin:
/// - the whole token is an absolute path (`/Applications/…/clang`);
/// - an absolute path is the value of one of [`PATH_NOISE_FLAGS`]
///   (`-fdebug-compilation-dir=/Users/…`);
/// - an absolute path follows the `-I` include prefix (`-I/usr/local/include`).
///
/// "Absolute path" includes Windows drive / UNC forms when `windows_aware`
/// (see [`is_abs_path_start`]). Anything else is returned verbatim — a `/`
/// or `\` elsewhere is not treated as a path, so codegen-semantic tokens
/// are never altered.
fn sentinel_token(tok: &str, windows_aware: bool) -> String {
    if is_abs_path_start(tok, windows_aware) {
        return PATH_SENTINEL.to_string();
    }
    if let Some((head, value)) = path_noise_value(tok)
        && is_abs_path_start(value, windows_aware)
    {
        return format!("{head}{PATH_SENTINEL}");
    }
    if let Some(rest) = tok.strip_prefix("-I")
        && is_abs_path_start(rest, windows_aware)
    {
        return format!("-I{PATH_SENTINEL}");
    }
    tok.to_string()
}

/// Reduce a `-cc1` command line to its codegen-semantic token list:
/// every host-local path replaced with [`PATH_SENTINEL`].
///
/// The final token is the input source file. It is sentinelled
/// unconditionally — the build system may pass it relative or absolute
/// — because the source's *identity* is keyed by the preprocessor
/// hash, not here; this list captures only the *flags*.
///
/// Token order is preserved verbatim from the compiler's `-###`
/// output. It is **meaningful and must not be sorted**: the list
/// interleaves flag/value pairs as adjacent elements (`-target-cpu`,
/// `apple-m1`). The cache key hashes it in order, which is sound only
/// because `-###` is deterministic — see the hashing site in
/// `CcCompiler::cache_key` for the full rationale.
pub fn semantic_tokens(
    cc1_line: &str,
    windows_aware: bool,
    per_tu_paths: &[String],
) -> Vec<String> {
    let toks = tokenize(cc1_line);
    if toks.is_empty() {
        return Vec::new();
    }
    let last = toks.len() - 1;
    let mut out = Vec::with_capacity(toks.len());
    let mut i = 0;
    while i < toks.len() {
        let tok = &toks[i];
        // Drop dependency-info flags (and their value) — see
        // [`dependency_flag_arity`]. `gnu_cc1 = false`: this is the clang
        // `-cc1` shape, where the driver has already lowered `-MD`/`-MMD`.
        // Guarded by `i != last` so we never consume the trailing input source.
        if i != last
            && let Some(skip) = dependency_flag_skip(tok, false)
        {
            i += skip;
            continue;
        }
        if i == last {
            out.push(PATH_SENTINEL.to_string());
        } else if let Some(head) = per_tu_path_head(tok, per_tu_paths) {
            // A per-TU path appearing as a flag value (e.g.
            // `-main-file-name u00.c`, `-o build/u00.o`). Blank it so the
            // SHARED probe record is per-TU-invariant — otherwise a
            // parallel build races over whose paths the record holds and
            // corrupts other TUs' keys (#keyrace).
            out.push(format!("{head}{PATH_SENTINEL}"));
        } else {
            out.push(sentinel_token(tok, windows_aware));
        }
        i += 1;
    }
    out
}

/// The arguments of a command line as clang prints it for `-###`: each one
/// quoted, with `"`, `\` and `$` escaped by a backslash.
///
/// `None` for a line that ends inside an argument or escapes anything else.
/// Unlike [`tokenize`] the arguments come back as the driver was given them,
/// so one that is a path names the file the driver means.
fn clang_printed_args(line: &str) -> Option<Vec<String>> {
    let mut args = Vec::new();
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c != '"' {
            continue;
        }
        let mut arg = String::new();
        loop {
            match chars.next()? {
                '"' => break,
                '\\' => arg.push(chars.next().filter(|c| matches!(c, '"' | '\\' | '$'))?),
                c => arg.push(c),
            }
        }
        args.push(arg);
    }
    Some(args)
}

/// The include directories a `-cc1` line passes as `-internal-isystem` or
/// `-internal-externc-isystem`, in its order: the ones the driver chose
/// itself, and those it was given as `/imsvc`.
///
/// `None` when the line cannot be read for certain. A user flag whose value
/// is one of the two spellings reaches the line as written, and the directory
/// after it would be taken for a flag's value and lost.
pub fn driver_include_dirs(cc1_line: &str) -> Option<Vec<String>> {
    let is_flag = |token: &str| matches!(token, "-internal-isystem" | "-internal-externc-isystem");
    let mut dirs = Vec::new();
    let mut tokens = clang_printed_args(cc1_line)?.into_iter();
    while let Some(token) = tokens.next() {
        if is_flag(&token) {
            dirs.push(tokens.next().filter(|dir| !is_flag(dir))?);
        }
    }
    Some(dirs)
}

/// If `tok` is one of the running TU's per-TU paths — either the whole token
/// or the value of one of [`PATH_NOISE_FLAGS`] — return the head to keep before
/// the sentinel (`""` for a whole-token match, `"flag="` for the attached form).
/// A `-D` may name the output file, and that value is object content.
/// `None` means the token is not a per-TU path and is left to the normal
/// path-sentinel pass.
fn per_tu_path_head<'a>(tok: &'a str, per_tu_paths: &[String]) -> Option<&'a str> {
    if per_tu_paths.iter().any(|p| p == tok) {
        return Some("");
    }
    path_noise_value(tok)
        .filter(|(_, value)| per_tu_paths.iter().any(|path| path == value))
        .map(|(head, _)| head)
}

/// Find the gcc/g++ cc1/cc1plus subprocess line in `gcc -###` output.
///
/// GCC, unlike clang, does NOT emit a `"-cc1"` token. It prints the
/// compile subprocess as ` /usr/lib/gcc/<triple>/<ver>/cc1plus <args> -o
/// /tmp/ccXXXX.s` (cc1 for C, cc1plus for C++). The line is the one whose
/// first whitespace-separated token's file name is `cc1` or `cc1plus`.
/// Returns `None` when there is no such line (a failed, preprocess-only,
/// or link invocation) — the caller treats that as unresolvable, i.e.
/// passthrough rather than a guess, exactly like the clang path.
pub fn extract_gnu_cc1_line(stderr: &str) -> Option<&str> {
    stderr.lines().map(str::trim).find(|line| {
        let first = gnu_program_token(line);
        let base = first.rsplit(['/', '\\']).next().unwrap_or(first);
        // MinGW/MSYS gcc spawns `cc1.exe`. Without stripping the suffix the
        // line is never found, the probe reports "unresolvable", and every
        // `CapturedByProbe` flag refuses to cache on Windows — silently, since
        // refusing is the safe direction. Case-insensitive: Windows paths are
        // case-preserving but not case-sensitive.
        let base = base
            .len()
            .checked_sub(4)
            // `is_char_boundary` so non-ASCII basenames (e.g. `使用内建`
            // from a localized gcc banner) don't panic the slice.
            .filter(|&n| base.is_char_boundary(n) && base[n..].eq_ignore_ascii_case(".exe"))
            .map_or(base, |cut| &base[..cut]);
        base.eq_ignore_ascii_case("cc1") || base.eq_ignore_ascii_case("cc1plus")
    })
}

/// The program path at the head of a gcc `-###` subprocess line.
///
/// gcc quotes the path when it contains a space, which on Windows is the
/// common case (`"C:/Program Files/.../cc1.exe"`). Splitting on whitespace
/// would cut that in half at `C:/Program`, so a quoted head is read up to its
/// closing quote instead.
fn gnu_program_token(line: &str) -> &str {
    match line.strip_prefix('"') {
        Some(rest) => rest.split('"').next().unwrap_or(rest),
        None => line.split_whitespace().next().unwrap_or(""),
    }
}

/// Clang quotes every command. GCC also prints unquoted commands among
/// banners, environment assignments and diagnostic lines.
pub(super) fn programs(stderr: &str) -> impl Iterator<Item = String> + '_ {
    stderr.lines().filter_map(|raw| {
        let line = raw.trim();
        if let Some((name, _)) = line.split_once('=')
            && !name.is_empty()
            && name.bytes().all(|b| b.is_ascii_uppercase() || b == b'_')
        {
            return None;
        }
        if line.starts_with('"') {
            return tokenize_gnu(line).into_iter().next();
        }
        let program = gnu_program_token(line);
        let name = program.rsplit(['/', '\\']).next()?.to_ascii_lowercase();
        let name = name.strip_suffix(".exe").unwrap_or(&name);
        let tool = matches!(
            name,
            "cc1" | "cc1plus" | "collect2" | "as" | "ld" | "lto1" | "lto-wrapper"
        ) || name.ends_with("-as")
            || name.ends_with("-ld")
            || name.starts_with("ld.");
        (tool || (raw.starts_with(' ') && program.contains('/') && !program.ends_with(':')))
            .then(|| program.to_owned())
    })
}

/// Split a gcc cc1 line into tokens: whitespace-separated, honouring `"…"`
/// quoting. Unlike clang's `-###` (which quotes EVERY argument), gcc quotes
/// only args that need it (e.g. `"-mabi=lp64"`, `"-march=armv8-a+…"`), so
/// the split is on UNQUOTED whitespace with quoted runs concatenated into
/// the current token. Escapes (`\"`, `\\`) inside quotes are unescaped.
fn tokenize_gnu(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_tok = false;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            if in_tok {
                out.push(std::mem::take(&mut cur));
                in_tok = false;
            }
            continue;
        }
        in_tok = true;
        if c == '"' {
            while let Some(c) = chars.next() {
                match c {
                    '"' => break,
                    '\\' => match chars.peek() {
                        Some('"') | Some('\\') => cur.push(chars.next().unwrap()),
                        _ => cur.push('\\'),
                    },
                    _ => cur.push(c),
                }
            }
        } else {
            cur.push(c);
        }
    }
    if in_tok {
        out.push(cur);
    }
    out
}

/// gcc/g++ output-management flags whose VALUE (the following token) is a
/// host-local / per-invocation path or name with NO object effect, so the
/// flag and its value are both dropped:
/// - `-o` is the random `/tmp/ccXXXX.s` temp assembly path (changes every
///   invocation — the only token that varied across otherwise-identical
///   clone-a / clone-b / repeat runs);
/// - `-dumpdir` / `-dumpbase` / `-dumpbase-ext` / `-auxbase` /
///   `-auxbase-strip` only name auxiliary outputs (dumps, `.gcno`).
///
/// Safe to drop — verified by oracle, not assumption: compiling identical
/// source+flags to DIFFERENT output names yields BYTE-IDENTICAL objects
/// (anon-namespace symbols included), so the output naming cannot leak into
/// the object and dropping it cannot cause a false hit. An EXPLICIT
/// `-frandom-seed=…` is deliberately NOT here — if a build pins a seed that
/// does affect the object, it stays in the token list and keys correctly.
const GNU_DROP_WITH_VALUE: &[&str] = &[
    "-o",
    "-dumpdir",
    "-dumpbase",
    "-dumpbase-ext",
    "-auxbase",
    "-auxbase-strip",
];

/// How many tokens a dependency-info flag occupies in the resolved cc1
/// stream: just itself, or itself plus a following value token.
#[derive(Clone, Copy)]
enum DepFlagArity {
    Valueless,
    WithValue,
}

/// Classify a dependency-info flag in the resolved cc1 token stream, so it (and
/// its value, if any) can be dropped from the cache key. `None` = not a dep
/// flag; leave it to the normal codegen-token handling.
///
/// Why drop these at all: a dep flag's value is a per-TU output PATH
/// (`-MF`/`-MD`/`-MMD`/`-dependency-file`/`-dependency-dot`) or the `.d`
/// sidecar's internal target (`-MT`/`-MQ`). Neither affects the compiled
/// OBJECT bytes — they only control where the dependency sidecar is written
/// and what it names its target. The dep-info SHAPE that DOES matter (whether
/// a sidecar is emitted, system-header inclusion, phony targets, the target)
/// is keyed independently by the `depinfo:` field in [`crate::compiler::cc`],
/// and stored `.d` blobs are path-rewritten on store/restore — so dropping
/// these here cannot cause a false hit. The resolved-token record is SHARED
/// across a build's TUs (keyed by the config-identifying args), so a per-TU
/// depfile path captured into it leaks into OTHER TUs' keys and races under
/// parallel `ninja -j` / `make -j` builds (a recurrence of the #keyrace class,
/// observed on the LLVM cross-clone bench: TU `blake3_dispatch.c`'s key
/// carried a neighbour's `blake3.c.d`). Dropping is race-proof by construction.
///
/// Arity is cc1-TOKEN arity, NOT driver-argv arity: gcc cc1 receives the
/// depfile path after `-MD`/`-MMD`, whereas clang's driver lowers `-MD`/`-MMD`/
/// `-MF` to `-dependency-file` + shape flags before `-cc1`, so `-MD`/`-MMD`
/// only take a value on the gnu side (`gnu_cc1`). Getting this wrong would
/// either leak a path (treating value-taking as valueless) or eat the next,
/// real, codegen token (the reverse) — hence the explicit per-flag model.
fn dependency_flag_arity(tok: &str, gnu_cc1: bool) -> Option<DepFlagArity> {
    use DepFlagArity::{Valueless, WithValue};
    match tok {
        "-M" | "-MM" | "-MG" | "-MP" | "-sys-header-deps" | "-module-file-deps" => Some(Valueless),
        "-MF" | "-MT" | "-MQ" | "-dependency-file" | "-dependency-dot" => Some(WithValue),
        "-MD" | "-MMD" if gnu_cc1 => Some(WithValue),
        _ => None,
    }
}

/// Tokens to skip for a dependency-info flag (1 = the flag alone, 2 = flag +
/// value), or `None` if `tok` is not a dep flag.
fn dependency_flag_skip(tok: &str, gnu_cc1: bool) -> Option<usize> {
    dependency_flag_arity(tok, gnu_cc1).map(|arity| match arity {
        DepFlagArity::Valueless => 1,
        DepFlagArity::WithValue => 2,
    })
}

/// Reduce a gcc cc1/cc1plus line to its codegen-semantic token list.
///
/// Mirrors [`semantic_tokens`] for the gnu driver shape: drop the leading
/// cc1 binary path, drop the output-management flag/value pairs
/// ([`GNU_DROP_WITH_VALUE`]) and the standalone `-quiet`, then sentinel
/// host-local absolute paths and blank this TU's own source/output paths
/// (so the shared probe record stays per-TU-invariant — the same #keyrace
/// guard the clang path uses). Everything else — `-O2`,
/// `-fno-semantic-interposition`, `-mabi=lp64`, `-march=…`, `-g`, the
/// resolved feature set — is codegen and kept verbatim, order preserved.
fn gnu_semantic_tokens(
    cc1_line: &str,
    windows_aware: bool,
    per_tu_paths: &[String],
) -> Vec<String> {
    let toks = tokenize_gnu(cc1_line);
    let mut out = Vec::new();
    let mut i = 0;
    // Drop the leading cc1/cc1plus binary path token.
    if i < toks.len() {
        i += 1;
    }
    while i < toks.len() {
        let tok = &toks[i];
        if tok == "-quiet" {
            i += 1;
            continue;
        }
        if GNU_DROP_WITH_VALUE.contains(&tok.as_str()) {
            i += 2; // drop the flag and its value
            continue;
        }
        // Drop dependency-info flags (and their value) — see
        // [`dependency_flag_arity`]. `gnu_cc1 = true`: gcc cc1 keeps the
        // depfile path after `-MD`/`-MMD`.
        if let Some(skip) = dependency_flag_skip(tok, true) {
            i += skip;
            continue;
        }
        if let Some(head) = per_tu_path_head(tok, per_tu_paths) {
            out.push(format!("{head}{PATH_SENTINEL}"));
        } else {
            out.push(sentinel_token(tok, windows_aware));
        }
        i += 1;
    }
    out
}

/// Convenience: extract the resolved compile line from raw `-###` output
/// and reduce it to its semantic token list, or `None` if there is no
/// resolvable compile line. Tries the clang `-cc1` shape first, then the
/// gnu `cc1`/`cc1plus` shape, so a single entry point serves both drivers.
/// `windows_aware` is threaded to the path sentinel — see
/// [`is_abs_path_start`] (off for clang-cl).
#[cfg(test)]
pub fn resolved_semantic_tokens(
    stderr: &str,
    windows_aware: bool,
    per_tu_paths: &[String],
) -> Option<Vec<String>> {
    resolved_invocation(stderr, windows_aware, per_tu_paths).map(|resolved| resolved.tokens)
}

/// Extract the resolved compile line from raw `-###` output, capturing
/// `-isysroot` and `-resource-dir` before path sentinelling alongside the
/// reduced semantic token list.
pub fn resolved_invocation(
    stderr: &str,
    windows_aware: bool,
    per_tu_paths: &[String],
) -> Option<ResolvedInvocation> {
    if let Some(line) = extract_cc1_line(stderr) {
        let raw_toks = tokenize(line);
        let flag_toks = &raw_toks[..raw_toks.len().saturating_sub(1)];
        return Some(ResolvedInvocation {
            tokens: semantic_tokens(line, windows_aware, per_tu_paths),
            isysroot: extract_cc1_flag_value(flag_toks, "-isysroot"),
            resource_dir: extract_cc1_flag_value(flag_toks, "-resource-dir"),
            include_dirs: driver_include_dirs(line).unwrap_or_default(),
        });
    }
    extract_gnu_cc1_line(stderr).map(|line| {
        let raw_toks = tokenize_gnu(line);
        let flag_toks = raw_toks.get(1..).unwrap_or(&[]);
        ResolvedInvocation {
            tokens: gnu_semantic_tokens(line, windows_aware, per_tu_paths),
            isysroot: extract_cc1_flag_value(flag_toks, "-isysroot"),
            resource_dir: extract_cc1_flag_value(flag_toks, "-resource-dir"),
            // `cc1` gets none: it has them built in.
            include_dirs: Vec::new(),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // Real `cc -### -O2 -c …` output captured from Apple clang. Frozen
    // fixtures: the parser is tested against actual compiler output
    // with no live compiler at test time.
    const O2: &str = include_str!("testdata/clang_o2.txt");
    const O2_NATIVE: &str = include_str!("testdata/clang_o2_march_native.txt");
    // Real `cc -### -O2 -gdwarf-{2,4} -c …` output captured from Apple
    // clang 21 — the cc-rs Apple debug shape of #838 and the Firefox
    // baseline of #117.
    const O2_GDWARF2: &str = include_str!("testdata/clang_o2_gdwarf2.txt");
    const O2_GDWARF4: &str = include_str!("testdata/clang_o2_gdwarf4.txt");
    // Real `clang-cl -### /Z7 -c …` output captured on Windows — its
    // `-cc1` line is full of `C:\…` drive paths (toolchain, SDK,
    // `-fdebug-compilation-dir`, `-object-file-name`).
    const CL_WIN: &str = include_str!("testdata/clang_cl_windows.txt");
    // Real `g++ -### -O2 -c …` output captured on Debian gcc 12. Unlike
    // clang it has no `"-cc1"` token; the compile is the ` …/cc1plus …`
    // line, mostly unquoted, ending in a random `-o /tmp/ccXXXX.s` temp.
    const GCC_O2: &str = include_str!("testdata/gcc_o2.txt");
    const GCC_O2_NATIVE: &str = include_str!("testdata/gcc_o2_march_native.txt");
    // Real `gcc -### -c … -fwrapv --param ssp-buffer-size=4` output captured
    // on GNU gcc 15.2.0 — the aws-lc-sys jitterentropy flag shape of #580.
    const GCC_WRAPV_PARAM: &str = include_str!("testdata/gcc_wrapv_param.txt");
    // Real `clang -### -c … -fwrapv --param ssp-buffer-size=4
    // -fsanitize-undefined-strip-path-components=-1 -O0` output captured on
    // Apple clang 21.0.0 (arm64 macOS) — the aws-lc-sys 0.44 jitterentropy
    // flag shape of #840.
    const CLANG_UBSAN_STRIP_PATH: &str = include_str!("testdata/clang_ubsan_strip_path.txt");

    #[test]
    fn program_heads_distinguish_assignments_paths_and_diagnostics() {
        let output = "arm-none-eabi-as\narm-none-eabi-ld\n /tmp/custom\n /tmp/error:\n X=/tmp/custom\nCOLLECT_GCC=/usr/bin/x86_64-linux-gnu-as\n /tmp/a=b/custom\n/tmp/custom";
        assert_eq!(
            programs(output).collect::<Vec<_>>(),
            [
                "arm-none-eabi-as",
                "arm-none-eabi-ld",
                "/tmp/custom",
                "/tmp/a=b/custom"
            ]
        );
    }

    #[test]
    fn ubuntu_gcc_link_programs() {
        let output = r#"Using built-in specs.
COLLECT_GCC=gcc
COLLECT_LTO_WRAPPER=/usr/libexec/gcc/x86_64-linux-gnu/13/lto-wrapper
OFFLOAD_TARGET_NAMES=nvptx-none:amdgcn-amdhsa
Target: x86_64-linux-gnu
Configured with: ../src/configure -v --prefix=/usr --enable-default-pie --enable-languages=c,c++
Thread model: posix
Supported LTO compression algorithms: zlib zstd
gcc version 13.3.0 (Ubuntu 13.3.0-6ubuntu2)
COLLECT_GCC_OPTIONS='-o' 'x' '-mtune=generic' '-march=x86-64' '-dumpdir' 'x-'
 /usr/libexec/gcc/x86_64-linux-gnu/13/cc1 -quiet -imultiarch x86_64-linux-gnu x.c -quiet -dumpdir x- -dumpbase x.c -dumpbase-ext .c "-mtune=generic" "-march=x86-64" -fasynchronous-unwind-tables -o /tmp/ccA12b.s
COLLECT_GCC_OPTIONS='-o' 'x' '-mtune=generic' '-march=x86-64' '-dumpdir' 'x-'
 as --64 -o /tmp/ccC34d.o /tmp/ccA12b.s
COMPILER_PATH=/usr/libexec/gcc/x86_64-linux-gnu/13/:/usr/libexec/gcc/x86_64-linux-gnu/
LIBRARY_PATH=/usr/lib/gcc/x86_64-linux-gnu/13/:/lib/x86_64-linux-gnu/:/usr/lib/x86_64-linux-gnu/:/lib/:/usr/lib/
COLLECT_GCC_OPTIONS='-o' 'x' '-mtune=generic' '-march=x86-64' '-dumpdir' 'x.'
 /usr/libexec/gcc/x86_64-linux-gnu/13/collect2 -plugin /usr/libexec/gcc/x86_64-linux-gnu/13/liblto_plugin.so -plugin-opt=/usr/libexec/gcc/x86_64-linux-gnu/13/lto-wrapper --build-id --eh-frame-hdr -m elf_x86_64 --hash-style=gnu --as-needed -dynamic-linker /lib64/ld-linux-x86-64.so.2 -pie -o x /usr/lib/x86_64-linux-gnu/Scrt1.o /usr/lib/x86_64-linux-gnu/crti.o /usr/lib/gcc/x86_64-linux-gnu/13/crtbeginS.o -L/usr/lib/gcc/x86_64-linux-gnu/13 /tmp/ccC34d.o -lgcc --as-needed -lgcc_s --no-as-needed -lc -lgcc --as-needed -lgcc_s --no-as-needed /usr/lib/gcc/x86_64-linux-gnu/13/crtendS.o /usr/lib/x86_64-linux-gnu/crtn.o
COLLECT_GCC_OPTIONS='-o' 'x' '-mtune=generic' '-march=x86-64' '-dumpdir' 'x.'
"#;
        assert_eq!(
            programs(output).collect::<Vec<_>>(),
            [
                "/usr/libexec/gcc/x86_64-linux-gnu/13/cc1",
                "as",
                "/usr/libexec/gcc/x86_64-linux-gnu/13/collect2"
            ]
        );
    }

    #[test]
    fn mingw_gcc_link_programs() {
        let output = r#"Using built-in specs.
COLLECT_GCC=c:/mingw64/bin/gcc.exe
COLLECT_LTO_WRAPPER=c:/mingw64/libexec/gcc/x86_64-w64-mingw32/13.2.0/lto-wrapper.exe
Target: x86_64-w64-mingw32
Configured with: ../configure --prefix=/mingw64 --enable-languages=c,c++
Thread model: posix
gcc version 13.2.0 (Rev3, Built by MSYS2 project)
COLLECT_GCC_OPTIONS='-o' 'x.exe' '-mtune=generic' '-march=x86-64'
 c:/mingw64/libexec/gcc/x86_64-w64-mingw32/13.2.0/cc1.exe -quiet x.c -dumpbase x.c -dumpbase-ext .c -o c:/temp/ccABC.s
COLLECT_GCC_OPTIONS='-o' 'x.exe' '-mtune=generic' '-march=x86-64'
 c:/mingw64/bin/as.exe --64 -o c:/temp/ccDEF.o c:/temp/ccABC.s
COMPILER_PATH=c:/mingw64/libexec/gcc/x86_64-w64-mingw32/13.2.0/;c:/mingw64/bin/
LIBRARY_PATH=c:/mingw64/lib/gcc/x86_64-w64-mingw32/13.2.0/;c:/mingw64/lib/
COLLECT_GCC_OPTIONS='-o' 'x.exe' '-mtune=generic' '-march=x86-64'
 c:/mingw64/libexec/gcc/x86_64-w64-mingw32/13.2.0/collect2.exe -m i386pep -o x.exe c:/mingw64/lib/crt2.o c:/mingw64/lib/gcc/x86_64-w64-mingw32/13.2.0/crtbegin.o -Lc:/mingw64/lib c:/temp/ccDEF.o -lmingw32 -lgcc -lmingwex -lmsvcrt -lkernel32 c:/mingw64/lib/gcc/x86_64-w64-mingw32/13.2.0/crtend.o
COLLECT_GCC_OPTIONS='-o' 'x.exe' '-mtune=generic' '-march=x86-64'
"#;
        assert_eq!(
            programs(output).collect::<Vec<_>>(),
            [
                "c:/mingw64/libexec/gcc/x86_64-w64-mingw32/13.2.0/cc1.exe",
                "c:/mingw64/bin/as.exe",
                "c:/mingw64/libexec/gcc/x86_64-w64-mingw32/13.2.0/collect2.exe"
            ]
        );
    }

    #[test]
    fn command_heads_include_assembler_and_linker_without_banner_noise() {
        let output = r#"Target: test
COLLECT_GCC=/bin/gcc
 "/dir with spaces/clang" "-cc1" "file"
 /gcc/cc1plus -quiet x.cc
 as -o x.o
 /bin/collect2 x.o
 ld.lld x.o
 "C:\\Program Files\\ld.exe" x.o
"#;
        assert_eq!(
            programs(output).collect::<Vec<_>>(),
            [
                "/dir with spaces/clang",
                "/gcc/cc1plus",
                "as",
                "/bin/collect2",
                "ld.lld",
                r"C:\Program Files\ld.exe"
            ]
        );
    }

    #[test]
    fn extract_cc1_line_finds_the_compile_line_past_the_banner() {
        let line = extract_cc1_line(O2).expect("fixture has a -cc1 line");
        assert!(line.contains("\"-cc1\""));
        assert!(line.contains("\"-O2\""));
    }

    #[test]
    fn a_clang_banner_ends_where_its_commands_start() {
        // By line: a Windows checkout gives the fixture CRLF endings.
        let banner = driver_banner(O2).unwrap();
        assert_eq!(
            banner.lines().collect::<Vec<_>>(),
            [
                "Apple clang version 21.0.0 (clang-2100.1.1.101)",
                "Target: arm64-apple-darwin25.5.0",
                "Thread model: posix",
                "InstalledDir: /Applications/Xcode.app/Contents/Developer/Toolchains/XcodeDefault.xctoolchain/usr/bin",
            ]
        );
        assert!(O2[banner.len()..].starts_with(' '), "the commands follow");
        // clang-cl announces an in-process job before the command itself.
        let banner = driver_banner(CL_WIN).unwrap();
        assert!(banner.starts_with("clang version 19.1.5"));
        assert!(banner.trim_end().ends_with("\\Llvm\\x64\\bin"));
    }

    #[test]
    fn the_cc1_program_is_the_token_before_cc1() {
        assert_eq!(
            cc1_program(O2).as_deref(),
            Some(
                "/Applications/Xcode.app/Contents/Developer/Toolchains/XcodeDefault.xctoolchain/usr/bin/clang"
            )
        );
        assert_eq!(
            cc1_program(CL_WIN).as_deref(),
            Some(
                "C:\\Program Files\\Microsoft Visual Studio\\2022\\Community\\VC\\Tools\\Llvm\\x64\\bin\\clang-cl.exe"
            )
        );
        // gcc runs a separate `cc1`, and a launcher is not the driver.
        assert_eq!(cc1_program(GCC_O2), None);
        assert_eq!(cc1_program(" \"launcher\" \"clang\" \"-cc1\"\n"), None);
        assert_eq!(cc1_program(" \"-cc1\"\n"), None);
    }

    #[test]
    fn a_driver_identity_needs_a_banner_and_a_cc1_program() {
        let identity = driver_identity(O2).unwrap();
        assert!(identity.banner.starts_with("Apple clang version 21.0.0"));
        assert!(identity.program.ends_with("/usr/bin/clang"));
        assert!(driver_identity(GCC_O2).is_none());
        assert!(driver_identity(" \"cc\" \"-cc1\"\n").is_none());
        assert!(driver_identity("clang version 19.1.7\nclang: error: no input files\n").is_none());
    }

    #[test]
    fn a_banner_needs_a_version_before_the_first_command() {
        assert_eq!(driver_banner(""), None);
        assert_eq!(
            driver_banner("Using built-in specs.\n /usr/lib/cc1 -quiet\n"),
            None
        );
        assert_eq!(
            driver_banner(" \"cc\" \"-cc1\"\nclang version 19.1.7\n"),
            None
        );
        // A failed dry run prints no command; what it did print still counts.
        let failed = "clang version 19.1.7\nclang: error: no input files\n";
        assert_eq!(driver_banner(failed), Some(failed));
        // A second line that says "version" does not undo the first.
        assert_eq!(
            driver_banner(
                "clang version 19.1.7\nclang: warning: DWARF version 6 is new\n \"cc\" \"-cc1\"\n"
            ),
            Some("clang version 19.1.7\nclang: warning: DWARF version 6 is new\n")
        );
    }

    #[test]
    fn extract_cc1_line_is_none_without_a_compile_line() {
        assert!(extract_cc1_line("clang version 1\nThread model: posix").is_none());
        assert!(extract_cc1_line("").is_none());
    }

    #[test]
    fn tokenize_unquotes_every_argument() {
        let toks = tokenize(r#" "/usr/bin/clang" "-cc1" "-O2" "#);
        assert_eq!(toks, vec!["/usr/bin/clang", "-cc1", "-O2"]);
    }

    #[test]
    fn tokenize_handles_escaped_quote_and_backslash() {
        let toks = tokenize(r#""a\"b" "c\\d""#);
        assert_eq!(toks, vec!["a\"b", "c\\d"]);
    }

    #[test]
    fn sentinel_token_blanks_posix_paths_where_one_can_begin() {
        // Whole-token absolute path, `=`-attached, and `-I`-attached.
        // POSIX `/…` is blanked regardless of `windows_aware`.
        for wa in [false, true] {
            assert_eq!(
                sentinel_token("/Applications/Xcode/clang", wa),
                PATH_SENTINEL
            );
            assert_eq!(
                sentinel_token("-fdebug-compilation-dir=/Users/x/proj", wa),
                format!("-fdebug-compilation-dir={PATH_SENTINEL}")
            );
            assert_eq!(
                sentinel_token("-I/usr/local/include", wa),
                format!("-I{PATH_SENTINEL}")
            );
        }
    }

    /// `-D` and prefix-map values reach the object, and so may those of a
    /// flag this list has never seen.
    #[test]
    fn a_path_that_can_reach_the_object_stays_in_the_tokens() {
        for tok in [
            "P=/opt/one",
            "-DP=/opt/one",
            "-ffile-prefix-map=/a=/one",
            "-fmacro-prefix-map=/a=/one",
            "-fdebug-prefix-map=/a=/one",
            "-fcoverage-prefix-map=/a=/one",
            "-frandom-seed=/a",
            "P=C:\\one",
        ] {
            assert_eq!(sentinel_token(tok, true), tok);
        }
        let per_tu = ["a.o".to_string()];
        assert_eq!(per_tu_path_head("P=a.o", &per_tu), None);
        assert_eq!(per_tu_path_head("-DP=a.o", &per_tu), None);
    }

    /// Both drivers print a separate `-D X=...` the same way.
    #[test]
    fn define_and_map_values_separate_the_token_lists() {
        let clang = |value: &str| {
            let line = format!(
                r#" "clang" "-cc1" "-D" "P={value}" "-fmacro-prefix-map=/a={value}" "a.c""#
            );
            semantic_tokens(&line, true, &[])
        };
        assert_ne!(clang("/opt/one"), clang("/opt/two"));
        let gcc = |value: &str| {
            let line =
                format!(r#" /usr/lib/cc1 -D "P={value}" a.c "-ffile-prefix-map=/a={value}""#);
            gnu_semantic_tokens(&line, true, &[])
        };
        assert_ne!(gcc("/opt/one"), gcc("/opt/two"));
    }

    #[test]
    fn every_noise_flag_loses_its_path() {
        for flag in PATH_NOISE_FLAGS {
            assert_eq!(
                sentinel_token(&format!("{flag}/a/b"), false),
                format!("{flag}{PATH_SENTINEL}")
            );
        }
    }

    #[test]
    fn sentinel_token_blanks_windows_paths_only_when_windows_aware() {
        // gnu/clang (windows_aware = true): drive + UNC paths blanked at
        // each legal position. clang-cl (windows_aware = false): kept raw
        // — its key is path-literal (#299/#312).
        let cases = [
            (
                "C:\\Program Files\\LLVM\\bin\\clang-cl.exe",
                PATH_SENTINEL.to_string(),
            ),
            ("c:/users/x/proj/a.c", PATH_SENTINEL.to_string()),
            ("\\\\server\\share\\inc", PATH_SENTINEL.to_string()),
            ("\\\\?\\C:\\Windows Kits\\10", PATH_SENTINEL.to_string()),
            (
                "-fdebug-compilation-dir=C:\\t\\proj",
                format!("-fdebug-compilation-dir={PATH_SENTINEL}"),
            ),
            ("-IC:\\sdk\\include", format!("-I{PATH_SENTINEL}")),
        ];
        for (tok, blanked) in cases {
            assert_eq!(
                sentinel_token(tok, true),
                blanked,
                "windows_aware must blank {tok}"
            );
            assert_eq!(
                sentinel_token(tok, false),
                tok,
                "clang-cl (not windows_aware) must keep {tok} raw"
            );
        }
    }

    #[test]
    fn sentinel_token_leaves_codegen_tokens_untouched() {
        // Includes tokens that superficially resemble Windows paths but
        // are not absolute (`x86-64`, a bare drive `C:` with no
        // separator, an `=value` whose value isn't a path). None must be
        // altered, even under `windows_aware`.
        for wa in [false, true] {
            for tok in [
                "-cc1",
                "-O2",
                "-target-cpu",
                "apple-m1",
                "x86-64",
                "+neon",
                "-ffp-contract=on",
                "-fms-compatibility-version=19.44.35221",
                "-mrelocation-model",
                "pic",
                "C:",    // drive letter, no separator → not a path
                "C:rel", // drive-relative, no separator → not handled
                "-DNAME=1",
            ] {
                assert_eq!(
                    sentinel_token(tok, wa),
                    tok,
                    "must not alter {tok} (wa={wa})"
                );
            }
        }
    }

    #[test]
    fn aligned_new_modes_remain_distinct_in_resolved_tokens() {
        let base = r#" "clang" "-cc1" "-std=c++17" "-o" "foo.o" "foo.cpp""#;
        let enabled =
            r#" "clang" "-cc1" "-std=c++17" "-faligned-allocation" "-o" "foo.o" "foo.cpp""#;
        let disabled =
            r#" "clang" "-cc1" "-std=c++17" "-fno-aligned-allocation" "-o" "foo.o" "foo.cpp""#;

        let base = semantic_tokens(base, false, &[]);
        let enabled = semantic_tokens(enabled, false, &[]);
        let disabled = semantic_tokens(disabled, false, &[]);
        assert_ne!(base, enabled);
        assert_ne!(base, disabled);
        assert_ne!(enabled, disabled);
        assert!(enabled.contains(&"-faligned-allocation".to_string()));
        assert!(disabled.contains(&"-fno-aligned-allocation".to_string()));
    }

    #[test]
    fn semantic_tokens_strips_every_host_local_path() {
        let toks = resolved_semantic_tokens(O2, true, &[]).expect("fixture resolves");
        // No token may be a bare absolute path after sentinelling.
        for tok in &toks {
            assert!(
                !tok.starts_with('/'),
                "absolute path leaked into the key: {tok}"
            );
        }
        // The trailing source token is always sentinelled.
        assert_eq!(toks.last().map(String::as_str), Some(PATH_SENTINEL));
        // Codegen-semantic tokens survive.
        assert!(toks.iter().any(|t| t == "-O2"));
        assert!(toks.iter().any(|t| t == "-target-cpu"));
        assert!(toks.iter().any(|t| t == "apple-m1"));
    }

    /// True if a token still carries an absolute Windows path (drive or
    /// UNC) anywhere — used to assert leaks against the real fixture.
    fn has_windows_path(tok: &str) -> bool {
        let drive = |s: &str| {
            let b = s.as_bytes();
            b.len() >= 3
                && b[0].is_ascii_alphabetic()
                && b[1] == b':'
                && (b[2] == b'\\' || b[2] == b'/')
        };
        tok.contains("\\\\")
            || tok.split('=').any(drive)
            || drive(tok)
            || drive(tok.trim_start_matches("-I"))
    }

    #[test]
    fn semantic_tokens_strips_windows_paths_for_gnu_clang() {
        // Real clang-cl `-###` output, treated as a gnu/clang compile
        // (windows_aware = true): every `C:\…` drive path must be gone.
        let toks = resolved_semantic_tokens(CL_WIN, true, &[]).expect("cl fixture resolves");
        for tok in &toks {
            assert!(
                !has_windows_path(tok),
                "Windows path leaked into the key: {tok}"
            );
        }
        // Codegen-semantic tokens survive the pass.
        assert!(toks.iter().any(|t| t == "-gcodeview"));
        assert!(toks.iter().any(|t| t == "-debug-info-kind=constructor"));
        // The compilation-dir token is blanked but its flag head survives.
        assert!(toks.iter().any(|t| t == "-fdebug-compilation-dir=<path>"));
    }

    #[test]
    fn semantic_tokens_keeps_windows_paths_for_clang_cl() {
        // The path-literal gate: clang-cl (windows_aware = false) keeps
        // its native paths raw, so its key stays machine-local (#299/#312).
        let toks = resolved_semantic_tokens(CL_WIN, false, &[]).expect("cl fixture resolves");
        assert!(
            toks.iter().any(|t| has_windows_path(t)),
            "clang-cl tokens must keep raw Windows paths, none found"
        );
        // And gnu-mode would strip them — proving the gate actually gates.
        let gnu = resolved_semantic_tokens(CL_WIN, true, &[]).unwrap();
        assert_ne!(toks, gnu, "windows_aware must change the cl token list");
    }

    #[test]
    fn semantic_tokens_is_deterministic() {
        assert_eq!(
            semantic_tokens(O2, true, &[]),
            semantic_tokens(O2, true, &[])
        );
    }

    #[test]
    fn march_native_resolves_to_a_different_key_than_plain() {
        // The whole point: `-march=native` is not modeled by hand, yet
        // `-###` expands it into a concrete `-target-feature` set that
        // differs from the plain `-O2` baseline — so the resolved
        // token lists differ, and the cache keys will too.
        let plain = resolved_semantic_tokens(O2, true, &[]).unwrap();
        let native = resolved_semantic_tokens(O2_NATIVE, true, &[]).unwrap();
        assert_ne!(
            plain, native,
            "-march=native must change the resolved invocation"
        );
    }

    /// `-gdwarf-2` (#838) and `-gdwarf-4` (#117) are keyed via the
    /// probe: the resolved cc1 line carries `-dwarf-version=N`, so the
    /// semantic tokens must distinguish DWARF 2 from DWARF 4 and both
    /// from the no-flag baseline.
    #[test]
    fn gdwarf_version_changes_resolved_tokens() {
        let plain_paths = ["main.c".to_string()];
        let dwarf_paths = ["kache-fixture-main.c".to_string()];
        let plain = resolved_semantic_tokens(O2, true, &plain_paths).unwrap();
        let dwarf2 = resolved_semantic_tokens(O2_GDWARF2, true, &dwarf_paths).unwrap();
        let dwarf4 = resolved_semantic_tokens(O2_GDWARF4, true, &dwarf_paths).unwrap();

        assert!(dwarf2.iter().any(|t| t == "-dwarf-version=2"));
        assert!(dwarf4.iter().any(|t| t == "-dwarf-version=4"));
        assert!(
            !plain.iter().any(|t| t.starts_with("-dwarf-version=")),
            "the no-flag baseline must not carry a DWARF version"
        );
        assert_ne!(dwarf2, dwarf4, "DWARF 2 vs 4 must key differently");
        assert_ne!(plain, dwarf2, "-gdwarf-2 must change the resolved key");
        assert_ne!(plain, dwarf4, "-gdwarf-4 must change the resolved key");

        // The captures use different source basenames. Normalize those as
        // per-TU paths, then prove DWARF metadata is the only semantic delta;
        // otherwise the vector inequality above could pass for the wrong
        // reason.
        let without_dwarf_metadata = |tokens: &[String]| {
            tokens
                .iter()
                .filter(|token| {
                    token.as_str() != "-debug-info-kind=standalone"
                        && !token.starts_with("-dwarf-version=")
                })
                .cloned()
                .collect::<Vec<_>>()
        };
        assert_eq!(
            without_dwarf_metadata(&plain),
            without_dwarf_metadata(&dwarf2),
            "the no-flag and DWARF-2 captures must differ only in DWARF metadata"
        );
        assert_eq!(
            without_dwarf_metadata(&dwarf2),
            without_dwarf_metadata(&dwarf4),
            "the DWARF-2 and DWARF-4 captures must differ only in DWARF metadata"
        );
    }

    /// Per-TU paths (this invocation's source/output) are blanked from the
    /// resolved tokens — both the whole-token form (`-o build/u00.o`) and
    /// the basename a cc1 line uses for `-main-file-name`. Codegen tokens
    /// survive. This is what keeps the SHARED probe record per-TU-invariant
    /// so parallel builds don't race on whose paths it holds (#keyrace).
    #[test]
    fn per_tu_paths_are_blanked_from_resolved_tokens() {
        // A synthetic `-cc1` line for two TUs of the same flag set: only the
        // per-TU source/output tokens differ.
        let line_a = r#" "clang" "-cc1" "-O2" "-main-file-name" "a.c" "-o" "build/a.o" "x.c/a.c" "#;
        let line_b = r#" "clang" "-cc1" "-O2" "-main-file-name" "b.c" "-o" "build/b.o" "x.c/b.c" "#;
        let per_a = [
            "x.c/a.c".to_string(),
            "a.c".to_string(),
            "build/a.o".to_string(),
        ];
        let per_b = [
            "x.c/b.c".to_string(),
            "b.c".to_string(),
            "build/b.o".to_string(),
        ];

        let toks_a = semantic_tokens(line_a, true, &per_a);
        let toks_b = semantic_tokens(line_b, true, &per_b);

        // Each TU blanks its OWN paths → the two token lists are identical:
        // a record stored by either TU serves the other with the same key.
        assert_eq!(
            toks_a, toks_b,
            "per-TU paths must blank to an invariant token list"
        );
        // The codegen flag survives; the source basename does not.
        assert!(toks_a.iter().any(|t| t == "-O2"));
        assert!(
            !toks_a.iter().any(|t| t == "a.c" || t == "build/a.o"),
            "per-TU paths leaked: {toks_a:?}"
        );
    }

    /// Dependency-file flags AND their values are dropped from the clang
    /// `-cc1` token list. Two TUs whose ONLY difference is the depfile path /
    /// `-MT` target (including a depfile that belongs to a *different* TU —
    /// the cross-TU leak the shared probe record races on) reduce to an
    /// identical token list, so their keys agree. The depfile path/target does
    /// not affect object bytes; the dep-info shape is keyed separately.
    #[test]
    fn dependency_file_flags_are_dropped_from_clang_tokens() {
        // `-dependency-file <path>` and `-MT <target>` carry per-TU paths; the
        // second line even references a NEIGHBOUR's depfile (the #keyrace leak).
        let line_a = r#" "clang" "-cc1" "-O2" "-dependency-file" "build/a.c.d" "-MT" "build/a.c.o" "-c" "x/a.c" "#;
        let line_b = r#" "clang" "-cc1" "-O2" "-dependency-file" "build/neighbour.c.d" "-MT" "build/b.c.o" "-c" "x/a.c" "#;
        let toks_a = semantic_tokens(line_a, true, &[]);
        let toks_b = semantic_tokens(line_b, true, &[]);
        assert_eq!(
            toks_a, toks_b,
            "depfile path/target must not enter the key: {toks_a:?} vs {toks_b:?}"
        );
        // The flags and their values are gone entirely; codegen survives.
        for gone in [
            "-dependency-file",
            "-MT",
            "build/a.c.d",
            "build/neighbour.c.d",
            "build/a.c.o",
        ] {
            assert!(
                !toks_a.iter().any(|t| t == gone),
                "{gone} must be dropped: {toks_a:?}"
            );
        }
        assert!(toks_a.iter().any(|t| t == "-O2"), "codegen flag dropped");
    }

    /// Same guarantee for the gnu `cc1plus` shape: `-MD/-MF/-MT` and their
    /// values are dropped; codegen flags survive.
    #[test]
    fn dependency_file_flags_are_dropped_from_gnu_tokens() {
        let line_a = r#" /usr/lib/gcc/cc1plus -O2 -MD build/a.c.d -MF build/a.c.d -MT build/a.c.o -MP -mabi=lp64 a.c "#;
        let line_b = r#" /usr/lib/gcc/cc1plus -O2 -MD build/neighbour.c.d -MF build/b.c.d -MT build/b.c.o -MP -mabi=lp64 a.c "#;
        let toks_a = gnu_semantic_tokens(line_a, true, &[]);
        let toks_b = gnu_semantic_tokens(line_b, true, &[]);
        assert_eq!(
            toks_a, toks_b,
            "gnu depfile path/target must not enter the key: {toks_a:?} vs {toks_b:?}"
        );
        for gone in [
            "-MD",
            "-MF",
            "-MT",
            "-MP",
            "build/a.c.d",
            "build/neighbour.c.d",
        ] {
            assert!(
                !toks_a.iter().any(|t| t == gone),
                "{gone} must be dropped: {toks_a:?}"
            );
        }
        // Codegen flags are untouched.
        assert!(toks_a.iter().any(|t| t == "-O2"));
        assert!(toks_a.iter().any(|t| t == "-mabi=lp64"));
    }

    /// Broad coverage (cross-family, from the codex leg): every dep flag is
    /// dropped, and a VALUELESS dep flag must NOT consume the following, real,
    /// codegen token. Clang `-cc1` shape.
    #[test]
    fn semantic_tokens_drops_clang_dependency_sidecar_flags() {
        let line = r#" "/usr/bin/clang" "-cc1" "-O2" "-dependency-file" "build/other-tu.d" "-MT" "obj/other-tu.o" "-MQ" "obj quoted.o" "-dependency-dot" "deps/other-tu.dot" "-MP" "-MG" "-sys-header-deps" "-module-file-deps" "-O3" "src/this-tu.c" "#;
        let toks = semantic_tokens(line, true, &[]);
        for dropped in [
            "-dependency-file",
            "build/other-tu.d",
            "-MT",
            "obj/other-tu.o",
            "-MQ",
            "obj quoted.o",
            "-dependency-dot",
            "deps/other-tu.dot",
            "-MP",
            "-MG",
            "-sys-header-deps",
            "-module-file-deps",
        ] {
            assert!(
                !toks.iter().any(|t| t == dropped),
                "clang dep token leaked into key: {dropped} in {toks:?}"
            );
        }
        assert!(toks.iter().any(|t| t == "-O2"));
        assert!(
            toks.iter().any(|t| t == "-O3"),
            "valueless dep flags must not consume the following codegen token: {toks:?}"
        );
        assert_eq!(toks.last().map(String::as_str), Some(PATH_SENTINEL));
    }

    /// Broad coverage (cross-family, from the codex leg) for the gnu shape,
    /// including valueless `-M`/`-MM` that must not eat the next token.
    #[test]
    fn gnu_semantic_tokens_drops_dependency_sidecar_flags() {
        let line = " /usr/lib/gcc/cc1 -quiet -O2 -MD build/other-tu.d -MMD build/other-tu.mmd -MF deps/other-tu.d -MT obj/other-tu.o -MQ obj/quoted.o -MP -MG -M -O3 -MM -fno-semantic-interposition src/this-tu.c -o /tmp/ccXYZ.s";
        let toks = gnu_semantic_tokens(line, true, &[]);
        for dropped in [
            "-MD",
            "build/other-tu.d",
            "-MMD",
            "build/other-tu.mmd",
            "-MF",
            "deps/other-tu.d",
            "-MT",
            "obj/other-tu.o",
            "-MQ",
            "obj/quoted.o",
            "-MP",
            "-MG",
            "-M",
            "-MM",
        ] {
            assert!(
                !toks.iter().any(|t| t == dropped),
                "gnu dep token leaked into key: {dropped} in {toks:?}"
            );
        }
        assert!(toks.iter().any(|t| t == "-O2"));
        assert!(
            toks.iter().any(|t| t == "-O3"),
            "valueless -M must not consume the following token: {toks:?}"
        );
        assert!(
            toks.iter().any(|t| t == "-fno-semantic-interposition"),
            "valueless -MM must not consume the following token: {toks:?}"
        );
    }

    // ── gnu (gcc/g++) cc1/cc1plus parsing ──

    #[test]
    fn extract_gnu_cc1_line_finds_the_cc1plus_subprocess() {
        // clang's extractor must NOT match gcc output (no "-cc1" token)…
        assert!(extract_cc1_line(GCC_O2).is_none());
        // …and the gnu extractor finds the cc1plus line past the banner.
        let line = extract_gnu_cc1_line(GCC_O2).expect("fixture has a cc1plus line");
        assert!(line.contains("cc1plus"));
        assert!(line.contains("-O2"));
        // The reverse: gnu extractor must not match a clang `-cc1` line.
        assert!(extract_gnu_cc1_line(O2).is_none());
    }

    /// `gcc -###` prints a localized first line in non-English locales
    /// (`LANG=zh_CN.UTF-8` → `使用内建 specs。`); its first whitespace token
    /// is multi-byte non-ASCII, so the `.exe`-suffix strip must guard on a
    /// UTF-8 char boundary.
    #[test]
    fn extract_gnu_cc1_line_handles_non_ascii_chars() {
        // Banner only — must not panic and must not match anything.
        assert!(extract_gnu_cc1_line("使用内建 specs。\n").is_none());

        // Banner with a cc1plus subprocess below it — must resolve to the
        // subprocess line, silently skipping the localized banner header.
        let stderr = "使用内建 specs。\n\
                      COLLECT_GCC=gcc\n\
                       /usr/lib/gcc/cc1plus -quiet -O2 a.c -o /tmp/ccXYZ.s\n";
        let line =
            extract_gnu_cc1_line(stderr).expect("cc1plus line resolves past the localized banner");
        assert!(line.contains("cc1plus"));
        assert!(line.contains("-O2"));
    }

    #[test]
    fn tokenize_gnu_handles_mixed_quoted_and_unquoted() {
        let toks = tokenize_gnu(r#" /usr/lib/gcc/cc1plus -O2 "-mabi=lp64" -D_GNU_SOURCE "#);
        assert_eq!(
            toks,
            vec!["/usr/lib/gcc/cc1plus", "-O2", "-mabi=lp64", "-D_GNU_SOURCE"]
        );
    }

    #[test]
    fn gnu_semantic_tokens_strip_paths_temp_and_output_management() {
        let toks = resolved_semantic_tokens(GCC_O2, true, &[]).expect("gcc fixture resolves");
        // No absolute path (cc1 binary, source, dumpdir, the random temp .s)
        // may survive.
        for tok in &toks {
            assert!(!tok.starts_with('/'), "absolute path leaked: {tok}");
        }
        // Output-management flags and their values are gone entirely.
        for dropped in ["-o", "-dumpdir", "-dumpbase", "-dumpbase-ext", "-quiet"] {
            assert!(
                !toks.iter().any(|t| t == dropped),
                "{dropped} must be dropped from gnu tokens: {toks:?}"
            );
        }
        // No `.s` temp basename survives anywhere.
        assert!(
            !toks.iter().any(|t| t.ends_with(".s")),
            "temp asm path leaked: {toks:?}"
        );
        // Codegen-semantic tokens survive.
        assert!(toks.iter().any(|t| t == "-O2"));
        assert!(toks.iter().any(|t| t == "-fno-semantic-interposition"));
        assert!(toks.iter().any(|t| t == "-mabi=lp64"));
    }

    /// MinGW/MSYS gcc runs `cc1.exe`, and the extractor keyed on a bare `cc1`.
    /// The probe then never resolved on Windows, so every `CapturedByProbe`
    /// flag refused to cache there — invisibly, because refusing is the safe
    /// direction. Surfaced by #580's `-fwrapv` / `--param` rows, which are the
    /// first probe-keyed flags common enough to make it obvious.
    #[test]
    fn gnu_cc1_line_is_found_for_windows_exe_subprocesses() {
        for (label, line) in [
            (
                "mingw cc1.exe",
                r#" C:\msys64\mingw64\lib\gcc\x86_64-w64-mingw32\13.2.0\cc1.exe -quiet -O2 a.c -o C:\Temp\ccABC.s"#,
            ),
            (
                "mingw cc1plus.exe",
                r#" C:\msys64\mingw64\lib\gcc\x86_64-w64-mingw32\13.2.0\cc1plus.exe -quiet -O2 a.cc -o C:\Temp\ccABC.s"#,
            ),
            (
                "uppercase CC1.EXE",
                r#" C:\MINGW64\LIB\GCC\CC1.EXE -quiet -O2 a.c -o C:\Temp\ccABC.s"#,
            ),
            (
                "quoted path with a space",
                r#" "C:\Program Files\mingw64\lib\gcc\cc1.exe" -quiet -O2 a.c -o C:\Temp\ccABC.s"#,
            ),
        ] {
            let stderr = format!("Using built-in specs.\nCOLLECT_GCC=gcc\n{line}\n");
            assert!(
                extract_gnu_cc1_line(&stderr).is_some(),
                "{label} must resolve, or every probe-keyed flag refuses on Windows"
            );
        }

        // Still anchored on the whole basename: a neighbouring tool must not
        // be mistaken for the compile subprocess.
        let stderr = " C:\\mingw64\\bin\\notcc1.exe -quiet a.c\n";
        assert!(extract_gnu_cc1_line(stderr).is_none());
        let stderr = " C:\\mingw64\\bin\\cc1obj.exe -quiet a.m\n";
        assert!(extract_gnu_cc1_line(stderr).is_none());
    }

    /// `-fwrapv` and `--param <name>=<value>` are modeled `CapturedByProbe`
    /// (#580, aws-lc-sys jitterentropy), which means the resolved cc1 tokens
    /// are the ONLY place their codegen effect is keyed — `--param`'s value is
    /// a bare token the flag classifier treats as inert. Pin the premise on
    /// real gcc output: the driver joins the pair into a single
    /// `"--param=<name>=<value>"` cc1 token, so a different value is a
    /// different token list and cannot collide.
    #[test]
    fn gnu_tokens_keep_wrapv_and_param_value_issue_580() {
        let toks = resolved_semantic_tokens(GCC_WRAPV_PARAM, true, &[])
            .expect("gcc -fwrapv --param fixture resolves");
        assert!(
            toks.iter().any(|t| t == "-fwrapv"),
            "-fwrapv must survive into the gnu token list: {toks:?}"
        );
        assert!(
            toks.iter().any(|t| t == "--param=ssp-buffer-size=4"),
            "--param value must survive into the gnu token list: {toks:?}"
        );

        // Same line with only the param value changed → different tokens.
        let other = resolved_semantic_tokens(
            &GCC_WRAPV_PARAM.replace("ssp-buffer-size=4", "ssp-buffer-size=8"),
            true,
            &[],
        )
        .expect("edited fixture resolves");
        assert_ne!(
            toks, other,
            "a changed --param value must change the gnu token list"
        );
    }

    /// `-fsanitize-undefined-strip-path-components=-1` is `CapturedByProbe`
    /// (#840, aws-lc-sys 0.44 jitterentropy), so the resolved `-cc1` token is
    /// the ONLY place its effect is keyed. Pin the premise on real Apple
    /// clang 21 output: the driver forwards the option verbatim, value
    /// included, so presence, absence, and a different value are three
    /// distinct token lists and cannot collide.
    #[test]
    fn clang_tokens_keep_ubsan_strip_path_components_value_issue_840() {
        const TOKEN: &str = "\"-fsanitize-undefined-strip-path-components=-1\"";
        assert!(
            CLANG_UBSAN_STRIP_PATH.contains(TOKEN),
            "fixture must carry the resolved token"
        );
        let toks = resolved_semantic_tokens(CLANG_UBSAN_STRIP_PATH, true, &[])
            .expect("clang -fsanitize-undefined-strip-path-components fixture resolves");
        assert!(
            toks.iter()
                .any(|t| t == "-fsanitize-undefined-strip-path-components=-1"),
            "the path-component value must survive into the token list: {toks:?}"
        );

        // Same compile without the flag → a different token list.
        let without = resolved_semantic_tokens(
            &CLANG_UBSAN_STRIP_PATH.replace(format!("{TOKEN} ").as_str(), ""),
            true,
            &[],
        )
        .expect("edited fixture resolves");
        assert_ne!(
            toks, without,
            "absence of the flag must key apart from its presence"
        );

        // Same compile with a different value → a different token list. The
        // classifier only accepts `=-1` today; this pins the premise that
        // makes widening the row sound later: the resolved token carries the
        // value, so every accepted value keys separately.
        let other = resolved_semantic_tokens(
            &CLANG_UBSAN_STRIP_PATH
                .replace(TOKEN, "\"-fsanitize-undefined-strip-path-components=-2\""),
            true,
            &[],
        )
        .expect("edited fixture resolves");
        assert_ne!(
            toks, other,
            "a changed path-component value must change the token list"
        );
    }

    #[test]
    fn gnu_tokens_are_deterministic_despite_random_temp() {
        // The fixtures differ only in the random `-o /tmp/ccXXXX.s` temp;
        // after normalization the token lists must be identical (the temp
        // is the one token that varied across clone-a/clone-b/repeat runs).
        let a = resolved_semantic_tokens(GCC_O2, true, &[]).unwrap();
        let b = resolved_semantic_tokens(GCC_O2, true, &[]).unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn gnu_march_native_resolves_to_a_different_key_than_plain() {
        // `-march=native` expands to a concrete `-march=armv8-a+…` feature
        // string in the cc1plus line, so it must change the token list —
        // the same probe-captures-codegen guarantee as the clang path.
        let plain = resolved_semantic_tokens(GCC_O2, true, &[]).unwrap();
        let native = resolved_semantic_tokens(GCC_O2_NATIVE, true, &[]).unwrap();
        assert_ne!(plain, native, "-march=native must change gnu tokens");
    }

    #[test]
    fn driver_include_dirs_are_the_values_of_the_internal_flags() {
        let line = r#" "clang" "-cc1" "-isystem" "user" "-internal-isystem" "C:\\vs\\DIA SDK\\include" "-internal-externc-isystem" "/vs/um""#;
        assert_eq!(
            driver_include_dirs(line).unwrap(),
            ["C:\\vs\\DIA SDK\\include", "/vs/um"]
        );
        // The Visual Studio and Windows SDK directories of a real clang-cl.
        let dirs = driver_include_dirs(extract_cc1_line(CL_WIN).unwrap()).unwrap();
        assert_eq!(dirs.len(), 8, "{dirs:?}");
        assert!(dirs[0].ends_with("\\lib\\clang\\19\\include"), "{dirs:?}");
        assert!(dirs.iter().any(|dir| dir.ends_with("\\ucrt")), "{dirs:?}");
        assert_eq!(
            driver_include_dirs(r#" "clang" "-cc1" "-O2""#)
                .unwrap()
                .len(),
            0
        );
    }

    /// The driver escapes `"`, `\` and `$`. A directory read without undoing
    /// that is not the one the driver searches.
    #[test]
    fn driver_include_dirs_are_spelled_as_the_driver_was_given_them() {
        // Printed by clang 21 for `-winsysroot 'a$b "q" c\d'`.
        let line =
            r#" "clang" "-cc1" "-internal-isystem" "a\$b \"q\" c\\d/DIA SDK/include" "unit.c""#;
        assert_eq!(
            driver_include_dirs(line).unwrap(),
            [r#"a$b "q" c\d/DIA SDK/include"#]
        );
        for unreadable in [
            // The line ends inside an argument: a path held a newline.
            r#" "clang" "-cc1" "-internal-isystem" "vs/DIA"#,
            r#" "clang" "-cc1" "-internal-isystem" "vs/DIA\"#,
            // Not an escape clang prints.
            r#" "clang" "-cc1" "-internal-isystem" "vs\nDIA" "unit.c""#,
        ] {
            assert_eq!(driver_include_dirs(unreadable), None, "{unreadable}");
        }
    }

    /// `-I -internal-isystem` reaches the line as written. Read in pairs, the
    /// driver's own flag after it would pass for the value and its directory
    /// would be skipped.
    #[test]
    fn a_line_that_cannot_be_paired_names_no_driver_include_dirs() {
        for line in [
            r#" "clang" "-cc1" "-I" "-internal-isystem" "-internal-isystem" "real""#,
            r#" "clang" "-cc1" "-I" "-internal-isystem" "-internal-externc-isystem" "real""#,
            r#" "clang" "-cc1" "-internal-externc-isystem" "-internal-isystem" "real""#,
            r#" "clang" "-cc1" "-internal-isystem" "real" "-internal-isystem""#,
            r#" "clang" "-cc1" "-internal-externc-isystem""#,
        ] {
            assert_eq!(driver_include_dirs(line), None, "{line}");
        }
    }

    #[test]
    fn per_tu_path_head_matches_whole_and_attached_forms() {
        let per = ["u00.c".to_string(), "build/u00.o".to_string()];
        assert_eq!(per_tu_path_head("u00.c", &per), Some(""));
        assert_eq!(
            per_tu_path_head("-object-file-name=build/u00.o", &per),
            Some("-object-file-name=")
        );
        assert_eq!(
            per_tu_path_head("-object-file-name=build/u01.o", &per),
            None
        );
        assert_eq!(per_tu_path_head("-O2", &per), None);
        assert_eq!(per_tu_path_head("u01.c", &per), None);
    }

    #[test]
    fn resolved_invocation_extracts_isysroot_and_resource_dir_from_apple_clang() {
        let resolved = resolved_invocation(O2, true, &[]).expect("fixture resolves");
        assert_eq!(
            resolved.isysroot.as_deref(),
            Some(
                "/Applications/Xcode.app/Contents/Developer/Platforms/MacOSX.platform/Developer/SDKs/MacOSX.sdk"
            )
        );
        assert_eq!(
            resolved.resource_dir.as_deref(),
            Some(
                "/Applications/Xcode.app/Contents/Developer/Toolchains/XcodeDefault.xctoolchain/usr/lib/clang/21"
            )
        );
        // Sentinelled tokens still blank both paths.
        let pair = |flag: &str| {
            resolved
                .tokens
                .windows(2)
                .find(|w| w[0] == flag)
                .map(|w| w[1].as_str())
        };
        assert_eq!(pair("-isysroot"), Some(PATH_SENTINEL));
        assert_eq!(pair("-resource-dir"), Some(PATH_SENTINEL));
    }

    #[test]
    fn resolved_invocation_extracts_resource_dir_without_isysroot_from_clang_cl() {
        let resolved = resolved_invocation(CL_WIN, false, &[]).expect("cl fixture resolves");
        assert_eq!(resolved.isysroot, None);
        assert_eq!(
            resolved.resource_dir.as_deref(),
            Some(
                r"C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Tools\Llvm\x64\lib\clang\19"
            )
        );
    }

    #[test]
    fn resolved_invocation_extracts_isysroot_from_gcc_and_none_when_absent() {
        let with_sdk =
            resolved_invocation(GCC_WRAPV_PARAM, true, &[]).expect("gcc fixture resolves");
        assert_eq!(
            with_sdk.isysroot.as_deref(),
            Some(
                "/nix/store/mxzgf8zlr2mbxrqp1ami2ixqsqpskv0w-apple-sdk-14.4/Platforms/MacOSX.platform/Developer/SDKs/MacOSX.sdk"
            )
        );
        assert_eq!(with_sdk.resource_dir, None);

        let without = resolved_invocation(GCC_O2, true, &[]).expect("gcc fixture resolves");
        assert_eq!(without.isysroot, None);
        assert_eq!(without.resource_dir, None);
        assert!(without.include_dirs.is_empty());
    }

    #[test]
    fn resolved_invocation_uses_last_non_empty_flag_value_and_ignores_trailing_source() {
        let line = r#" "/usr/bin/clang" "-cc1" "-isysroot" "/first/sdk" "-isysroot" "/second/sdk" "-isysroot" "" "-resource-dir" "/first/res" "-resource-dir" "" "foo.c" "#;
        let resolved = resolved_invocation(line, true, &[]).expect("resolves");
        assert_eq!(resolved.isysroot.as_deref(), Some("/second/sdk"));
        assert_eq!(resolved.resource_dir.as_deref(), Some("/first/res"));

        let trailing = r#" "/usr/bin/clang" "-cc1" "-isysroot" "foo.c" "#;
        let resolved = resolved_invocation(trailing, true, &[]).expect("resolves");
        assert_eq!(resolved.isysroot, None);
    }
}
