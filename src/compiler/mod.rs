//! Compiler abstraction.
//!
//! Each supported compiler adapter (today: rustc and C-family compilers)
//! implements the [`Compiler`] trait and exports a [`CompilerAdapter`]
//! descriptor. Detection walks those descriptors instead of returning a closed
//! enum, so adding an adapter is adding a module-owned descriptor plus wrapper
//! dispatch, not growing a central taxonomy of future tool kinds.
//!
//! **Scope.** The trait covers the operations with a clean generic shape
//! today: `parse`, `refuse_reasons`, `cache_key`, `execute`, and
//! `classify_output` (per-file kind classification used by the wrapper to
//! dispatch link strategy and post-restore processing without filename
//! pattern matching). Storage metadata (crate types, features,
//! target/profile) and the restore loop's path resolution still touch
//! [`crate::args::RustcArgs`] fields directly in [`crate::wrapper`]; those
//! remain compiler-specific. Rust, C-family, and CUDA adapters share the
//! contract while the wrapper coordinates their cache operations.

use anyhow::Result;
use std::path::{Path, PathBuf};

use crate::invocation::InvocationEnv;
use crate::link::LinkStrategy;

pub mod cc;
pub mod debug_bundle;
pub mod flags;
pub mod nvcc;
pub mod platform;
pub mod rustc;
pub mod rustdoc;

pub use platform::{Loadability, Platform};

pub use crate::compile::CompileResult;

/// Stable adapter identifier.
///
/// This is intentionally an open string newtype instead of a closed enum:
/// adapter ids name concrete implementations that exist today, while future
/// adapters bring their own ids without forcing kache to define an abstract
/// "kind" hierarchy up front.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CompilerId(&'static str);

impl CompilerId {
    pub const fn new(id: &'static str) -> Self {
        Self(id)
    }

    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

impl std::fmt::Display for CompilerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

/// Module-owned adapter descriptor used for argv detection.
#[derive(Debug, Clone, Copy)]
pub struct CompilerAdapter {
    id: CompilerId,
    display_name: &'static str,
    recognizes: fn(&[String], &InvocationEnv) -> bool,
}

impl CompilerAdapter {
    pub(crate) const fn new(
        id: CompilerId,
        display_name: &'static str,
        recognizes: fn(&[String], &InvocationEnv) -> bool,
    ) -> Self {
        Self {
            id,
            display_name,
            recognizes,
        }
    }

    pub const fn id(self) -> CompilerId {
        self.id
    }

    pub const fn display_name(self) -> &'static str {
        self.display_name
    }

    #[cfg(test)]
    pub fn recognizes(self, args: &[String]) -> bool {
        self.recognizes_for(args, &InvocationEnv::capture())
    }

    pub(crate) fn recognizes_for(self, args: &[String], env: &InvocationEnv) -> bool {
        (self.recognizes)(args, env)
    }
}

/// Reason an invocation cannot be cached. Empty list = cacheable.
///
/// Two variants:
///
/// - `NotPrimary`: the invocation is a query / probe (`--print`,
///   `-vV`) that exists to provide information to the caller, not to
///   produce a build artifact for downstream consumption. Caching is
///   meaningless — the call is one-shot informational.
/// - `Unsupported`: kache could in principle cache this, but the
///   feature / flag / mode isn't modeled yet. EVERYTHING that's
///   technically cacheable-with-engineering-effort lands here:
///   link-mode caching, multi-source per-source split, preprocessor /
///   assembly variant outputs, output-to-stdout, response-file
///   expansion, PCH / modules, classifier gaps. Message MUST include
///   "(not yet supported)" or equivalent so users reading the bench
///   output can tell it's a deferral, not a permanent limitation.
///
/// There is deliberately no third "won't ever cache" variant. For cc
/// (and rustc) every deterministic input-to-output function IS
/// cacheable in principle — even `-E` preprocessor output, even `-S`
/// assembly output, even stdout bytes. What separates them from `-c`
/// today is engineering priority, not categorical impossibility. The
/// taxonomy reflects that honestly so future work to support any of
/// them can drop a row to `Unsupported` and find this comment
/// describing the deferral, rather than running into a "NotACompile"
/// variant whose name lies about feasibility.
#[derive(Debug, Clone)]
pub enum RefuseReason {
    /// Not a primary compilation (e.g. `--print`, `-vV`, query mode).
    NotPrimary,
    /// Kache could cache this with engineering effort but doesn't yet.
    /// Message should include "(not yet supported)" so the deferral
    /// nature is explicit. Examples: link mode, multi-source compile,
    /// preprocessor / assembly variant outputs, output-to-stdout,
    /// response files, PCH, modules, unmodeled classifier flags.
    Unsupported(&'static str),
}

impl RefuseReason {
    /// Stable, human-readable *detail* of why caching was refused — the
    /// specifics (`cc link mode (whole-program caching) — not yet`). Pairs
    /// with [`category`](Self::category), which gives the coarse class. Used
    /// by the wrapper for the structured passthrough reason and by reporting.
    /// The string is a contract — changing it is observable.
    pub fn description(&self) -> &'static str {
        match self {
            RefuseReason::NotPrimary => "query / probe (--print, -vV)",
            RefuseReason::Unsupported(detail) => detail,
        }
    }

    /// Coarse class of the refusal, for the passthrough report's `category`
    /// column. `not-a-compile` is a query/probe that is conceptually not a
    /// compilation at all; `unsupported` is a real compile kache could cache
    /// with engineering effort but doesn't model yet (its detail reads
    /// "— not yet"). Neither is a failure — the build runs the compiler.
    pub fn category(&self) -> &'static str {
        match self {
            RefuseReason::NotPrimary => "not-a-compile",
            RefuseReason::Unsupported(_) => "unsupported",
        }
    }
}

/// Compiler-agnostic context passed to [`Compiler::cache_key`].
pub struct KeyCtx<'a, 'db> {
    /// Client environment captured for this compilation, including declared key inputs.
    pub invocation_env: &'a crate::invocation::InvocationEnv,
    pub file_hasher: &'a crate::cache_key::FileHasher<'db>,
    /// Strips machine-local path prefixes from key inputs so the same
    /// source produces the same key across hosts and worktrees. Lives
    /// in the context (not as a free function) so future per-compiler
    /// impls can pass a normalizer with extra rules (e.g. cc-family
    /// might know about `$SDKROOT`).
    pub path_normalizer: &'a crate::path_normalizer::PathNormalizer,
    /// kache's cache directory. Compiler-probe results (e.g. the cc
    /// `--version` identity line) are memoized under here so a probe
    /// runs once per build instead of once per translation unit — see
    /// [`crate::probe`].
    pub cache_dir: &'a Path,
    /// Opaque user-declared salt folded into the final key by every
    /// compiler family (see [`crate::cache_key::apply_key_salt`]).
    /// `None` leaves the key byte-identical to the unsalted case.
    pub key_salt: Option<&'a str>,
    /// User-declared env-var name patterns folded into the final key by every
    /// compiler family, for expansion-time reads the compiler never reports
    /// (see [`crate::cache_key::apply_key_env_vars`]). Empty leaves the key
    /// byte-identical to the undeclared case.
    pub key_env_vars: &'a [String],
    /// Digest from the invocation's already-resolved extra-input snapshot.
    /// Rustc folds it into the key; other compiler families currently resolve
    /// their own declaration because Cargo dep-info completion is Rust-only.
    pub extra_inputs_digest: Option<&'a str>,
    /// Digest of the inputs the unit's own build script declared (see
    /// [`crate::build_script_inputs`]). Rustc only; `None` leaves the key
    /// byte-identical to an out-of-scope unit's.
    pub build_script_inputs_digest: Option<&'a str>,
}

/// Categorization of a compiler output file.
///
/// Used by the wrapper to drive two decisions per restored file without
/// scattering filename pattern matching: which [`LinkStrategy`] to use, and
/// which post-restore processing to apply (dep-info path expansion, codesign,
/// etc.). Centralizing the dispatch on `ArtifactKind` is what makes "skip
/// codesign for `.o`" or "rewrite paths in `.d`" structurally enforced
/// instead of dependent on remembering to add a string-suffix check at every
/// call site.
///
/// Open enum: future compilers extend with [`ArtifactKind::Other`] without
/// touching shared code; the safe default for an unrecognized kind is
/// `Hardlink` + no post-processing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactKind {
    /// Linkable static library (`.rlib`, future C/C++ `.a` / `.lib`).
    Library,
    /// Dynamic library (`.dylib`, `.so`, `.dll`). Mutable post-build on
    /// macOS (codesigning).
    DynamicLibrary,
    /// Metadata-only artifact (Rust `.rmeta`).
    Metadata,
    /// Object file (`.o`, `.obj`, `.rcgu.o`). Linker input only — never loaded
    /// directly, never codesigned.
    Object,
    /// Dependency-info file (`.d` / `.pp`). Content references absolute paths
    /// that need rewriting on store/restore for cross-worktree portability.
    DepInfo,
    /// Executable. Mutable post-build (codesigning, stripping).
    Executable,
    /// A wasm target's linked module (`.wasm`) — the shape a `bin` or
    /// `cdylib` built for `wasm32-*` takes (kunobi-ninja/kache#431).
    ///
    /// Deliberately its own kind rather than a [`Self::DynamicLibrary`]:
    /// it shares that kind's *mutation* profile (build tooling such as
    /// substrate's wasm-builder post-processes the emitted module, so it
    /// must restore as an independent file, never a shared inode) but not
    /// its *loader* profile — a wasm module is never mapped by the OS
    /// loader, so it must not pick up the codesign post-restore action.
    WasmModule,
    /// Debug info sidecar (`.dwo`, `.pdb`, `.dSYM`).
    DebugSidecar,
    /// A kache-produced tar of a debug-info bundle *directory* — today the
    /// macOS `.dSYM` baked at store time (kunobi-ninja/kache#319). The store
    /// holds flat files only (single-component artifact names, file-level
    /// hashing/linking), so the bundle is tarred into one flat file at store
    /// time and unpacked next to the binary by
    /// [`PostRestoreAction::UnpackDebugBundle`] on restore. New entries
    /// store [`Self::DebugBundleManifest`] and [`Self::DebugBundleFile`]
    /// instead; this kind remains for older entries and C/C++ links.
    DebugBundle,
    /// Manifest of a debug bundle stored file by file (`<bin>.dsym.json`,
    /// kunobi-ninja/kache#1905). Restore clones the files it names into a
    /// `.dSYM` beside the binary ([`debug_bundle::restore`]).
    DebugBundleManifest,
    /// One regular file of a debug bundle (`<bin>.dsym.<n>`). It is restored
    /// only through its manifest, never as a file of its own.
    DebugBundleFile,
    /// Compiler-specific output that doesn't fit the categories above.
    /// Defaults to immutable handling.
    Other(&'static str),
}

impl ArtifactKind {
    /// Whether this is part of a kache-made debug bundle, in either layout.
    pub fn is_debug_bundle(self) -> bool {
        matches!(
            self,
            ArtifactKind::DebugBundle
                | ArtifactKind::DebugBundleManifest
                | ArtifactKind::DebugBundleFile
        )
    }

    /// Link strategy for restoring this kind. Mutable artifacts (executables,
    /// dynamic libraries, and Rust metadata rewritten by cargo fix) must end
    /// up as independent files without CoW reflink, so mutations cannot reach the
    /// cache blob. Immutable kinds may share an inode (hardlink fallback).
    pub fn link_strategy(self) -> LinkStrategy {
        match self {
            ArtifactKind::Executable | ArtifactKind::DynamicLibrary | ArtifactKind::WasmModule => {
                LinkStrategy::Copy
            }
            ArtifactKind::Metadata => LinkStrategy::WritableCopy,
            _ => LinkStrategy::Hardlink,
        }
    }
}

/// One compiler output artifact.
///
/// `store_name` is the stable filename used inside a cache entry. It is
/// usually the basename of `path`, but it is explicit so adapters can
/// later represent directory/discovered outputs without making the store
/// infer names from paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Artifact {
    pub path: PathBuf,
    pub store_name: String,
    pub kind: ArtifactKind,
    pub required: bool,
}

/// Full output set produced by one compiler invocation.
///
/// Today the store still persists files as `(source_path, store_name)`
/// pairs. Keeping the richer artifact set at the compiler boundary lets
/// C/C++ and Rust grow side-output modeling without changing the cache
/// format in the same PR.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ArtifactSet {
    outputs: Vec<Artifact>,
}

impl ArtifactSet {
    pub fn new(outputs: Vec<Artifact>) -> Self {
        Self { outputs }
    }

    pub fn empty() -> Self {
        Self::default()
    }

    pub fn from_output_files(
        output_files: Vec<(PathBuf, String)>,
        classify: impl Fn(&str) -> ArtifactKind,
    ) -> Self {
        Self::new(
            output_files
                .into_iter()
                .map(|(path, store_name)| {
                    let kind = classify(&store_name);
                    Artifact {
                        path,
                        store_name,
                        kind,
                        required: true,
                    }
                })
                .collect(),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.outputs.is_empty()
    }

    /// Append one artifact kache produced itself (not a compiler output) —
    /// today the store-time debug bundle files (kunobi-ninja/kache#319). The
    /// caller owns keeping `path` alive until the store put has hashed it.
    pub fn push(&mut self, artifact: Artifact) {
        self.outputs.push(artifact);
    }

    pub fn outputs(&self) -> &[Artifact] {
        &self.outputs
    }

    pub fn total_size(&self) -> u64 {
        self.outputs
            .iter()
            .map(|artifact| {
                std::fs::metadata(&artifact.path)
                    .map(|m| m.len())
                    .unwrap_or(0)
            })
            .sum()
    }
}

/// Best-guess classification from filename alone, no compile-context.
///
/// Used by callers that scan a directory of artifacts (e.g. analyzing
/// `target/` from the CLI) where there's no parsed [`Compiler::Parsed`]
/// to disambiguate. Extensionless files return
/// [`ArtifactKind::Other`]`("extensionless")` — callers in target-scan
/// contexts should treat that as `Executable` (the rustc convention for
/// bin output on Unix); callers without that context should fall back
/// to the safe default (immutable, no post-processing).
///
/// This is the single source of truth for "filename → artifact kind"
/// across kache: [`Compiler::classify_output`] implementations delegate
/// to it for the known-extension cases. Adding a new artifact extension
/// happens here, not at every call site that does suffix matching.
pub fn classify_by_filename(name: &str) -> ArtifactKind {
    // kache-produced debug-bundle artifacts (`<bin>.dsym.tar`, see #319;
    // `<bin>.dsym.json` and `<bin>.dsym.<n>`, see #1905). Checked before the
    // extension match because `Path::extension` sees only the last suffix,
    // and restore dispatches off this classification.
    if let Some(kind) = debug_bundle::classify(name) {
        return kind;
    }
    let ext = std::path::Path::new(name)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("");
    match ext {
        "rlib" => ArtifactKind::Library,
        "rmeta" => ArtifactKind::Metadata,
        "d" | "pp" => ArtifactKind::DepInfo,
        // Covers `.o` and compound `.rcgu.o` (Path::extension takes the
        // shortest tail, which is "o" for both).
        "o" | "obj" => ArtifactKind::Object,
        "dylib" | "so" | "dll" => ArtifactKind::DynamicLibrary,
        "wasm" => ArtifactKind::WasmModule,
        "dwo" | "pdb" | "dSYM" => ArtifactKind::DebugSidecar,
        "exe" => ArtifactKind::Executable,
        "" => ArtifactKind::Other("extensionless"),
        _ => ArtifactKind::Other("unknown-ext"),
    }
}

/// Canonical rustc `--emit` kind that a stored output filename satisfies, or
/// `None` if the file is not a recognized emit product (e.g. a `.dSYM` / `.pdb`
/// debug sidecar that no `--emit` kind requests directly).
///
/// This is the "filename → emit kind" sibling of [`classify_by_filename`] and
/// the single source of truth for the emit-coverage gate (kunobi-ninja/kache#325):
/// the store records the set of kinds an entry actually contains, and lookup
/// refuses an entry that doesn't cover what the invocation's `--emit` requested.
///
/// The returned strings match rustc's own `--emit` tokens (and the `emit` field
/// of its `artifact` JSON notifications), so they compare directly against
/// [`crate::args::RustcArgs::emit`]. A lib `--emit=link` legitimately also emits
/// `.rmeta`, so `metadata` may appear in an entry's covered set without having
/// been requested — the gate is superset-tolerant, so that is fine.
/// The canonical rustc `--emit` kinds the coverage gate reasons about — exactly
/// the values [`emit_kind_for_filename`] can return (kunobi-ninja/kache#325). A
/// requested kind outside this set is ignored by the gate so it never refuses on
/// a kind kache can't map to a stored file.
pub use kache_format::GATED_EMIT_KINDS;

pub fn emit_kind_for_filename(name: &str) -> Option<&'static str> {
    let ext = std::path::Path::new(name)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("");
    match ext {
        // Linked output: rlib / staticlib / dylib / cdylib / bin / proc-macro.
        // Linked output, plus `wasm` — a wasm32 target's `bin`/`cdylib`
        // link product (kunobi-ninja/kache#431). Without `wasm` here the
        // coverage gate saw an entry as not covering the `--emit=link` it
        // was built for, so every wasm module refused to store: on the
        // substrate bench that silently blocked the runtime crates, the
        // most expensive compiles in the build.
        "rlib" | "so" | "dylib" | "dll" | "exe" | "a" | "lib" | "wasm" => Some("link"),
        "rmeta" => Some("metadata"),
        "o" | "obj" => Some("obj"),
        "d" | "pp" => Some("dep-info"),
        "s" | "asm" => Some("asm"),
        "ll" => Some("llvm-ir"),
        "bc" => Some("llvm-bc"),
        "mir" => Some("mir"),
        // Extensionless file = bin executable (rustc's Unix convention).
        "" => Some("link"),
        _ => None,
    }
}

/// Why a signature is being applied. Today the only purpose is
/// [`SigningPurpose::OsLoading`], but `Sign(SigningPurpose)` is structured
/// this way so future cases (distribution signing, supply-chain attestation)
/// add a new variant rather than a new action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SigningPurpose {
    /// Re-establish a signature so the OS will load this artifact.
    /// macOS arm64 → ad-hoc codesign. Linux / Windows → no-op today.
    OsLoading,
}

/// One thing that needs to happen to a restored artifact before it's
/// ready for use. The wrapper composes a per-file plan via
/// [`plan_post_restore`].
///
/// An action is one of two kinds, distinguished by
/// [`PostRestoreAction::is_content_transform`]:
///   - a **content transform** — kache computes the new bytes itself
///     ([`PostRestoreAction::transform`]); applied in memory against the
///     store blob *before* the file is materialized, so the restored
///     file is written once already in final form.
///   - an **external mutation** — an OS tool rewrites the file in place
///     ([`PostRestoreAction::apply`]); run after the file is
///     materialized as a private, writable copy the tool can safely mutate.
///
/// Adding a new action variant means: classify it in
/// `is_content_transform`, one arm in `transform` or `apply`, one
/// condition in [`plan_post_restore`]. The wrapper restore loop does not
/// change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostRestoreAction {
    /// Rewrite absolute paths inside a `.d` (dep-info) file so cargo's
    /// freshness stat()s find them in the current worktree's `target/`.
    ExpandDepInfoPaths,

    /// Apply a signature for the given purpose. Cross-platform — no-op on
    /// platforms that don't require it.
    Sign(SigningPurpose),

    /// Unpack a kache-produced debug-bundle tar ([`ArtifactKind::DebugBundle`])
    /// into a sibling bundle directory: `foo.dsym.tar` → `foo.dSYM` next to it,
    /// so lldb finds a UUID-matched `.dSYM` adjacent to the restored binary and
    /// the binary's stale `N_OSO` debug-map records become inert
    /// (kunobi-ninja/kache#319). The tar file itself stays materialized — it IS
    /// the cached artifact (a hardlinked store blob), and deleting it would
    /// break the blob accounting every other restored artifact follows.
    UnpackDebugBundle,
}

/// Compose the post-restore action sequence for an artifact, given its
/// kind. Pure function — testable per kind without filesystem.
///
/// Today the plan only depends on `kind`. When `Platform` lands as a
/// first-class abstraction, this signature gains `&platform` and signing
/// becomes conditional on the platform actually requiring it.
pub fn plan_post_restore(kind: ArtifactKind) -> Vec<PostRestoreAction> {
    let mut plan = Vec::new();
    if matches!(kind, ArtifactKind::DepInfo) {
        plan.push(PostRestoreAction::ExpandDepInfoPaths);
    }
    if matches!(
        kind,
        ArtifactKind::Executable | ArtifactKind::DynamicLibrary
    ) {
        plan.push(PostRestoreAction::Sign(SigningPurpose::OsLoading));
    }
    if matches!(kind, ArtifactKind::DebugBundle) {
        plan.push(PostRestoreAction::UnpackDebugBundle);
    }
    plan
}

impl PostRestoreAction {
    /// True if this action rewrites the artifact's *content*, with kache
    /// computing the new bytes itself (dep-info path expansion).
    ///
    /// Content transforms are applied **in memory against the store
    /// blob, before the file is materialized** ([`Self::transform`]) —
    /// the restore loop writes the result as a fresh file rather than
    /// linking the blob and patching it in place, which would fail on a
    /// read-only or inode-shared restore.
    ///
    /// False for actions that hand the file to an external OS tool
    /// (codesign), which needs a real, writable, private file on disk;
    /// those run via [`Self::apply`] after materialization.
    pub fn is_content_transform(self) -> bool {
        match self {
            PostRestoreAction::ExpandDepInfoPaths => true,
            // Unpacking creates *sibling* files on disk from an
            // already-materialized tar — it does not rewrite the tar's own
            // bytes, so it must run after materialization, not before.
            PostRestoreAction::Sign(_) => false,
            PostRestoreAction::UnpackDebugBundle => false,
        }
    }

    /// Apply this action as an in-memory content transform: store-blob
    /// bytes in, final restored bytes out.
    ///
    /// `anchor` is the directory dep-info (`.d`) relative paths expand
    /// against — cargo's target dir for *this* invocation (see
    /// [`crate::args::RustcArgs::target_dir`]). It MUST be the same kind
    /// of anchor the store side relativized with, or the
    /// relativize→expand round trip produces paths cargo's freshness
    /// `stat()`s cannot find.
    ///
    /// Only meaningful when [`Self::is_content_transform`] is true;
    /// other actions return the input unchanged.
    pub fn transform(self, content: Vec<u8>, anchor: &std::path::Path) -> Vec<u8> {
        match self {
            PostRestoreAction::ExpandDepInfoPaths => {
                // dep-info is UTF-8 text. If a `.d` somehow is not valid
                // UTF-8, pass it through untouched rather than risk
                // corrupting it.
                match String::from_utf8(content) {
                    Ok(text) => crate::link::rewrite_depinfo_content(
                        &text,
                        anchor,
                        crate::link::DepInfoMode::Expand,
                    )
                    .into_bytes(),
                    Err(e) => e.into_bytes(),
                }
            }
            PostRestoreAction::Sign(_) => content,
            PostRestoreAction::UnpackDebugBundle => content,
        }
    }

    /// Execute this action as an external mutation of an
    /// already-materialized file.
    ///
    /// The caller guarantees `path` is a **private, writable** file —
    /// not a shared link to a store blob — because external tools mutate
    /// the file in place and must never reach the cache blob. Only
    /// meaningful when [`Self::is_content_transform`] is false. A restored
    /// loadable may still be a read-only link when
    /// [`Platform::may_share_restored_loadables`] allows it, because that
    /// platform's signing never writes to the file.
    ///
    /// `platform` is the host abstraction for OS-specific concerns
    /// (codesigning today; debug-path rewriting later). Passing it
    /// explicitly — rather than calling `platform::current()` here —
    /// keeps tests deterministic: a unit test can inject a counting /
    /// failing / no-op platform.
    pub fn apply(
        &self,
        path: &std::path::Path,
        platform: &dyn Platform,
        restore_max_size: u64,
    ) -> Result<Loadability> {
        match self {
            PostRestoreAction::Sign(SigningPurpose::OsLoading) => {
                // Verify-then-sign lives inside the platform impl so
                // the kache-fork bug 59866c0 (mutating already-valid
                // signatures) can't be reintroduced from this site.
                platform.ensure_binary_loadable(path)
            }
            PostRestoreAction::UnpackDebugBundle => {
                unpack_debug_bundle_with_cap(path, restore_max_size)
                    .map(|()| Loadability::Unverified)
            }
            PostRestoreAction::ExpandDepInfoPaths => {
                // A content transform — handled in memory via
                // `transform()` before materialization, never here.
                debug_assert!(
                    false,
                    "ExpandDepInfoPaths is a content transform; route it through transform()"
                );
                Ok(Loadability::Unverified)
            }
        }
    }
}

#[cfg(test)]
const MAX_DEBUG_BUNDLE_BYTES: u64 = crate::config::DEFAULT_RESTORE_MAX_SIZE;

/// Unpack a restored `<name>.dsym.tar` into a sibling `<name>.dSYM` bundle
/// directory (kunobi-ninja/kache#319).
///
/// The tar was produced by kache itself at store time
/// ([`Platform::package_debug_bundle`]) with entries relative to the bundle
/// root (`Contents/...`), but for a shared or MITM'd remote bucket the bytes
/// are attacker-influenced, so extraction is hardened like
/// `remote_layout::extract_entry_pack` (#211/#212): reject absolute/rooted
/// paths, `..` components, and links; cap total declared bytes. Extraction
/// goes to a private temp dir sibling first, then renames over the bundle
/// path, so a failed unpack never leaves a half-written `.dSYM` that lldb
/// would trust.
///
/// Errors propagate: the wrapper's restore loop treats any restore failure
/// as a clean miss and recompiles, which is exactly the right response to a
/// tampered or corrupt entry.
fn unpack_debug_bundle_with_cap(tar_path: &std::path::Path, max_bytes: u64) -> Result<()> {
    use anyhow::Context as _;

    let bundle_dir = debug_bundle::bundle_dir_for(tar_path, ".dsym.tar")?;
    let tmp_dir = debug_bundle::new_bundle_staging(&bundle_dir)?;

    let file = std::fs::File::open(tar_path)
        .with_context(|| format!("opening debug bundle {}", tar_path.display()))?;
    let mut archive = tar::Archive::new(file);
    let mut total_bytes = 0u64;
    for entry in archive.entries().context("reading debug bundle tar")? {
        let mut entry = entry.context("reading debug bundle tar entry")?;
        // Bomb guard: the declared entry sizes upper-bound what the tar
        // framing will ever yield, so reject before writing anything.
        total_bytes = total_bytes.saturating_add(entry.size());
        if total_bytes > max_bytes {
            anyhow::bail!("debug bundle exceeds the {max_bytes}-byte extraction cap");
        }
        let path = entry
            .path()
            .context("debug bundle entry path")?
            .to_path_buf();
        // A single portable check: on Unix an absolute path IS a leading
        // RootDir, and on Windows the Prefix arm also catches drive-relative
        // shapes (`C:x`) that `is_absolute()` misses — so the component test
        // subsumes `is_absolute()` on every platform.
        if matches!(
            path.components().next(),
            Some(std::path::Component::RootDir | std::path::Component::Prefix(_))
        ) {
            anyhow::bail!("debug bundle entry has absolute path: {}", path.display());
        }
        if path
            .components()
            .any(|c| c == std::path::Component::ParentDir)
        {
            anyhow::bail!("debug bundle entry has path traversal: {}", path.display());
        }
        let entry_type = entry.header().entry_type();
        if entry_type.is_symlink() || entry_type.is_hard_link() {
            anyhow::bail!(
                "debug bundle entry is a link (rejected): {}",
                path.display()
            );
        }

        let dest = tmp_dir.path().join(&path);
        if entry_type.is_dir() {
            std::fs::create_dir_all(&dest)
                .with_context(|| format!("creating {}", dest.display()))?;
            continue;
        }
        if let Some(dir) = dest.parent() {
            std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        }
        entry
            .unpack(&dest)
            .with_context(|| format!("unpacking debug bundle entry {}", path.display()))?;
    }

    debug_bundle::publish_bundle(tmp_dir, &bundle_dir)
}

/// A cacheable compiler.
///
/// Implementations are state-light. Each owns its native parsed
/// representation as `Self::Parsed` so we don't flatten compiler-specific
/// shapes into one generic struct.
pub trait Compiler {
    type Parsed;

    fn id(&self) -> CompilerId;

    /// Parse raw argv into the compiler's native representation.
    /// Caller has already established this is the right compiler adapter via
    /// [`detect_compiler`].
    fn parse(&self, args: &[String]) -> Result<Self::Parsed>;

    /// Reasons (if any) this invocation must bypass the cache.
    /// Empty Vec = cacheable.
    fn refuse_reasons(&self, parsed: &Self::Parsed) -> Vec<RefuseReason>;

    /// Compute the cache key for a parsed invocation.
    fn cache_key(&self, parsed: &Self::Parsed, ctx: &KeyCtx<'_, '_>) -> Result<String>;

    /// Execute the compilation, capturing exit code, stdout, stderr, and
    /// the list of output files produced.
    fn execute(&self, parsed: &Self::Parsed) -> Result<CompileResult>;

    /// Classify an output file by its filename, given the parsed invocation
    /// for context (e.g. crate type to disambiguate executables from
    /// libraries when both share a no-extension shape).
    ///
    /// `name` is the filename only — no path components. Returns
    /// [`ArtifactKind::Other`] when the file doesn't match any known pattern;
    /// callers default to immutable / no-post-processing behavior in that
    /// case.
    fn classify_output(&self, parsed: &Self::Parsed, name: &str) -> ArtifactKind;
}

/// Adapter descriptors currently supported by kache.
///
/// Registration is deliberately concrete and local: adding an adapter means
/// adding its module-owned descriptor here, with no broad enum of possible
/// future tool kinds.
pub const COMPILER_ADAPTERS: &[CompilerAdapter] =
    &[rustc::ADAPTER, rustdoc::ADAPTER, cc::ADAPTER, nvcc::ADAPTER];

/// Detect which compiler adapter an argv vector is invoking.
///
/// Each compiler impl owns its own `recognizes` rule; this function just walks
/// the descriptor list.
///
/// Returns `None` if no supported compiler matches — caller should
/// fall through to direct execution (or to compiler-family probe
/// handling via [`cc::CcCompiler::recognizes_family_probe`], which is its own
/// concern, not an adapter).
pub fn detect_compiler(args: &[String]) -> Option<&'static CompilerAdapter> {
    detect_compiler_for(args, &InvocationEnv::capture())
}

pub(crate) fn detect_compiler_for(
    args: &[String],
    env: &InvocationEnv,
) -> Option<&'static CompilerAdapter> {
    COMPILER_ADAPTERS
        .iter()
        .find(|adapter| adapter.recognizes_for(args, env))
}

/// Detect a `RUSTC_WRAPPER` + `RUSTC_WORKSPACE_WRAPPER` chain with an
/// unrecognized workspace wrapper. Cargo passes `<wrapper> rustc <args>`;
/// the wrapper may be an absolute path or a bare name resolved via PATH.
/// We match the inner rustc, not the wrapper name.
use kache_shims::is_executable_file as is_executable;

pub(crate) fn is_kache_subcommand_or_flag(s: &str) -> bool {
    if s.starts_with('-') {
        return true;
    }
    use clap::CommandFactory;
    let mut cmd = crate::Cli::command();
    cmd.build();
    cmd.find_subcommand(s).is_some()
}

/// Do these compiler args (argv after the program) form a pure version/info
/// query rather than a compile? Cargo probes a toolchain this way — most
/// notably Kani's `kani-compiler -vV` (kunobi-ninja/kache#656). Such an
/// invocation compiles nothing, so there is nothing to cache; running an
/// *unknown* program just to sniff its `-E` family would add a spurious
/// invocation to a pure passthrough. Detection callers skip the probe for it.
///
/// Requires *every* arg to be a query flag (and at least one): a real compile
/// may carry a `-V`/`--version`-shaped **value** (e.g. an output file named
/// `-V`, `-o -V`, or `-MF --version`), which must still be recognized and
/// probed — matching any single arg would wrongly treat those as queries and
/// pass a cacheable compile through untouched. An empty arg list is a bare
/// invocation, not a query, so unknown compilers still probe.
pub(crate) fn is_version_or_info_query(args: &[String]) -> bool {
    !args.is_empty()
        && args.iter().all(|a| {
            matches!(
                a.as_str(),
                "-vV"
                    | "-V"
                    | "--version"
                    | "-dumpversion"
                    | "-dumpfullversion"
                    | "-dumpmachine"
                    | "-print-search-dirs"
                    | "--print-search-dirs"
            )
        })
}

pub(crate) fn resolve_program_on_path(program: &str) -> Option<std::path::PathBuf> {
    let path = std::env::var_os("PATH");
    let pathext = std::env::var_os("PATHEXT");
    resolve_program_on_path_with(program, path.as_deref(), pathext.as_deref())
}

pub(crate) use kache_shims::resolve_program_on_path_with;

/// Detect a real compiler invocation that must run uncached.
///
/// A `cl` invocation outside Windows keeps the generic passthrough.
/// Cargo preserves `RUSTC` when it invokes `RUSTC_WRAPPER`, which identifies
/// custom drivers such as Kani's `kani-compiler` without maintaining a list of
/// tool names. (`nvcc` used to live here; since kunobi-ninja/kache#1024 it has
/// its own adapter and dispatches to `run_nvcc`, which passes through with a
/// recorded reason until the cache path lands.)
#[cfg(test)]
pub(crate) fn is_passthrough_compiler_invocation(args: &[String]) -> bool {
    is_passthrough_compiler_invocation_for(args, &InvocationEnv::capture())
}

pub(crate) fn is_passthrough_compiler_invocation_for(args: &[String], env: &InvocationEnv) -> bool {
    let rustc = env.var_os("RUSTC");
    is_passthrough_compiler_invocation_with(args, rustc.as_deref())
}

pub(crate) fn is_passthrough_compiler_invocation_with(
    args: &[String],
    configured_rustc: Option<&std::ffi::OsStr>,
) -> bool {
    let Some(program) = args.first() else {
        return false;
    };
    if is_kache_subcommand_or_flag(program) {
        return false;
    }
    (!cfg!(windows)
        && command_basename(program)
            .map(strip_windows_exe_suffix)
            .is_some_and(|name| name.eq_ignore_ascii_case("cl")))
        || configured_rustc.is_some_and(|rustc| rustc == std::ffi::OsStr::new(program.as_str()))
}

/// A workspace-wrapper chain Kache knows how to key: Clippy. `clippy-driver`
/// is rustc plus lints, so its outputs are keyed like rustc's with the Clippy
/// version, configuration and lint arguments folded in (see
/// `cache_key::clippy_identity`). Every other driver stays uncached.
#[cfg(test)]
pub fn is_cacheable_workspace_wrapper_chain(args: &[String]) -> bool {
    is_cacheable_workspace_wrapper_chain_for(args, &InvocationEnv::capture())
}

pub(crate) fn is_cacheable_workspace_wrapper_chain_for(
    args: &[String],
    env: &InvocationEnv,
) -> bool {
    is_workspace_wrapper_chain_for(args, env)
        && args
            .first()
            .is_some_and(|program| is_clippy_driver(program))
}

pub(crate) fn is_clippy_driver(program: &str) -> bool {
    command_basename(program)
        .map(strip_windows_exe_suffix)
        .is_some_and(|name| name == "clippy-driver")
}

pub fn is_workspace_wrapper_chain(args: &[String]) -> bool {
    is_workspace_wrapper_chain_for(args, &InvocationEnv::capture())
}

pub(crate) fn is_workspace_wrapper_chain_for(args: &[String], env: &InvocationEnv) -> bool {
    let workspace_wrapper = env.var_os("RUSTC_WORKSPACE_WRAPPER");
    is_workspace_wrapper_chain_with(args, workspace_wrapper.as_deref(), |program| {
        env.resolve_program(Path::new(program)).is_some()
    })
}

fn is_workspace_wrapper_chain_with(
    args: &[String],
    workspace_wrapper: Option<&std::ffi::OsStr>,
    program_on_path: impl FnOnce(&str) -> bool,
) -> bool {
    if args.len() < 2 || !rustc::RustcCompiler::recognizes(&args[1..]) {
        return false;
    }
    if args[0].contains('/') || args[0].contains('\\') {
        return true;
    }
    if workspace_wrapper.is_some_and(|wrapper| wrapper == std::ffi::OsStr::new(&args[0])) {
        return true;
    }
    !is_kache_subcommand_or_flag(&args[0]) && program_on_path(&args[0])
}

/// Extract the bare command name from an `argv[0]`, splitting on both Unix
/// (`/`) and Windows (`\`) separators regardless of host OS.
///
/// [`std::path::Path::file_name`] is deliberately avoided: off-Windows it does
/// not treat `\` as a separator, so a Windows path like
/// `G:\…\bin\clippy-driver.exe` would come back whole. Every compiler adapter's
/// `recognizes` rule must see the same basename whether it runs on the target
/// platform or in a cross-platform test, so detection of e.g. `clippy-driver`
/// holds for both. Returns `None` when the trailing component is empty.
pub(crate) fn command_basename(arg0: &str) -> Option<&str> {
    arg0.rsplit(['/', '\\'])
        .next()
        .filter(|name| !name.is_empty())
}

/// Strip a trailing, case-insensitive `.exe` suffix (Windows executables) so
/// `rustc.exe` / `clippy-driver.exe` compare equal to their bare names.
pub(crate) fn strip_windows_exe_suffix(name: &str) -> &str {
    let bytes = name.as_bytes();
    if bytes.len() >= 4 && bytes[bytes.len() - 4..].eq_ignore_ascii_case(b".exe") {
        &name[..bytes.len() - 4]
    } else {
        name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn concurrent_dispatch_uses_each_clients_compiler_and_wrapper_selection() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|threads| {
            for (root, marker, expected) in [
                (first.path(), "KACHE_PROBE_GNU", Some(cc::CC_ID)),
                (second.path(), "not-a-compiler", None),
            ] {
                std::fs::create_dir(root.join("bin")).unwrap();
                kache_fs::testutil::write_executable(
                    &root.join("bin/local-driver"),
                    format!("#!/bin/sh\nprintf x >> driver-runs\nprintf '%s\\n' '{marker}'\n"),
                );
                let barrier = &barrier;
                threads.spawn(move || {
                    let mut env = InvocationEnv::from_parts(
                        [
                            ("PATH", "bin"),
                            ("RUSTC", "custom-rustc"),
                            ("RUSTC_WORKSPACE_WRAPPER", "declared-wrapper"),
                        ],
                        Some(root.to_owned()),
                        None,
                        root.to_owned(),
                    );
                    env.set("KACHE_CACHE_DIR", root.join("cache"));
                    let args = [
                        "local-driver".to_string(),
                        "-c".to_string(),
                        "unit.c".to_string(),
                    ];
                    barrier.wait();
                    assert_eq!(
                        detect_compiler_for(&args, &env).map(|adapter| adapter.id()),
                        expected
                    );
                    assert_eq!(
                        detect_compiler_for(&args, &env).map(|adapter| adapter.id()),
                        expected
                    );
                    assert_eq!(
                        std::fs::read(root.join("driver-runs")).unwrap(),
                        b"x",
                        "both positive and negative family results are memoized"
                    );
                    let chain = ["local-driver".into(), "rustc".into(), "unit.rs".into()];
                    assert!(is_workspace_wrapper_chain_for(&chain, &env));
                    assert!(detect_compiler_for(&chain, &env).is_none());
                    let declared = ["declared-wrapper".into(), "rustc".into(), "unit.rs".into()];
                    assert!(is_workspace_wrapper_chain_for(&declared, &env));
                    let mut other = env.clone();
                    other.set("PATH", "missing-bin");
                    other.set("RUSTC_WORKSPACE_WRAPPER", "other-wrapper");
                    other.set("RUSTC", "other-rustc");
                    assert!(!is_workspace_wrapper_chain_for(&chain, &other));
                    assert!(!is_workspace_wrapper_chain_for(&declared, &other));
                    assert!(detect_compiler_for(&args, &other).is_none());
                    let custom = ["custom-rustc".into(), "--version".into()];
                    assert!(is_passthrough_compiler_invocation_for(&custom, &env));
                    assert!(!is_passthrough_compiler_invocation_for(&custom, &other));
                    assert!(
                        detect_compiler_for(&["local-driver".into(), "--version".into()], &env)
                            .is_none()
                    );
                    assert_eq!(
                        std::fs::read(root.join("driver-runs")).unwrap(),
                        b"x",
                        "wrapper chains and info queries must not run detection probes"
                    );
                });
            }
        });
    }

    #[test]
    fn version_or_info_query_needs_every_arg_to_be_a_query_flag() {
        let q = |a: &[&str]| {
            is_version_or_info_query(&a.iter().map(|s| s.to_string()).collect::<Vec<_>>())
        };
        // Pure queries.
        assert!(q(&["-vV"]));
        assert!(q(&["--version"]));
        assert!(q(&["-dumpmachine"]));
        // A compile that merely carries a query-shaped *value* is NOT a query:
        // matching any single arg would wrongly skip recognition/probing and
        // pass a cacheable compile through untouched.
        assert!(!q(&["-c", "hello.c", "-o", "-V"]));
        assert!(!q(&["-MF", "--version"]));
        assert!(!q(&["-vV", "hello.c"]));
        // A bare invocation (no args) is not a query — unknown compilers must
        // still be probed (kunobi-ninja/kache#538).
        assert!(!q(&[]));
    }

    #[test]
    fn test_is_kache_subcommand_or_flag() {
        assert!(is_kache_subcommand_or_flag("help"));
        assert!(is_kache_subcommand_or_flag("-h"));
        assert!(is_kache_subcommand_or_flag("--help"));
        assert!(is_kache_subcommand_or_flag("-V"));
        assert!(is_kache_subcommand_or_flag("--version"));
        assert!(is_kache_subcommand_or_flag("gc"));
        assert!(is_kache_subcommand_or_flag("list"));
        assert!(!is_kache_subcommand_or_flag("not-a-subcommand"));
    }

    fn s(args: &[&str]) -> Vec<String> {
        args.iter().map(|a| a.to_string()).collect()
    }

    #[test]
    fn detect_compiler_returns_none_for_empty_argv() {
        assert!(detect_compiler(&[]).is_none());
    }

    #[test]
    fn detect_compiler_recognizes_rustc_paths() {
        assert_eq!(
            detect_compiler(&s(&["rustc"])).map(|adapter| adapter.id()),
            Some(rustc::RUSTC_ID)
        );
        assert_eq!(
            detect_compiler(&s(&["/usr/bin/rustc", "src/lib.rs"])).map(|adapter| adapter.id()),
            Some(rustc::RUSTC_ID)
        );
        assert_eq!(
            detect_compiler(&s(&["clippy-driver"])).map(|adapter| adapter.id()),
            Some(rustc::RUSTC_ID)
        );
        // Regression for issue #287: the exact argv cargo passes for
        // `cargo clippy` on Windows. Detection must route this to the rustc
        // adapter (wrapper mode) rather than fall through to clap subcommand
        // parsing, which is what surfaced as "unrecognized subcommand".
        assert_eq!(
            detect_compiler(&s(&[
                r"G:\.rustup\toolchains\nightly-x86_64-pc-windows-msvc\bin\clippy-driver.exe",
                "rustc",
                "-vV",
            ]))
            .map(|adapter| adapter.id()),
            Some(rustc::RUSTC_ID)
        );
    }

    #[test]
    fn detect_compiler_recognizes_cc_paths() {
        assert_eq!(
            detect_compiler(&s(&["cc"])).map(|adapter| adapter.id()),
            Some(cc::CC_ID)
        );
        assert_eq!(
            detect_compiler(&s(&["gcc"])).map(|adapter| adapter.id()),
            Some(cc::CC_ID)
        );
        assert_eq!(
            detect_compiler(&s(&["clang++"])).map(|adapter| adapter.id()),
            Some(cc::CC_ID)
        );
        assert_eq!(
            detect_compiler(&s(&["/usr/bin/cc", "-c", "foo.c"])).map(|adapter| adapter.id()),
            Some(cc::CC_ID)
        );
        // Regression for issue #514: target-prefixed cross compilers must enter
        // wrapper mode instead of falling through to clap as unknown commands.
        assert_eq!(
            detect_compiler(&s(&[
                "/opt/cross/bin/arm-linux-gnueabihf-gcc",
                "-c",
                "foo.c",
            ]))
            .map(|adapter| adapter.id()),
            Some(cc::CC_ID)
        );
        assert!(detect_compiler(&s(&["arm-linux-gnueabihf-gcc-ar"])).is_none());
    }

    #[test]
    fn detect_compiler_returns_none_for_cc_probe_shape() {
        // The cc-crate compiler-family probe (`kache -E <file>`) is
        // intentionally NOT a compiler adapter — it's a non-compiler
        // invocation pattern handled separately in run_wrapper_mode
        // via `CcCompiler::recognizes_family_probe`. Asserting None
        // here pins that boundary: detect_compiler must not grow into
        // a grab-bag of "anything kache should passthrough".
        assert!(detect_compiler(&s(&["-E", "/tmp/probe.c"])).is_none());
        assert!(detect_compiler(&s(&["-E", "/tmp/detect_compiler_family.c"])).is_none());
    }

    #[test]
    fn detect_compiler_returns_none_for_unrelated_argv() {
        assert!(detect_compiler(&s(&["cargo", "build"])).is_none());
        assert!(detect_compiler(&s(&["make"])).is_none());
        assert!(detect_compiler(&s(&["ld"])).is_none());
        assert!(detect_compiler(&s(&["--crate-name"])).is_none());
    }

    #[test]
    fn workspace_wrapper_chain_detects_unrecognized_drivers() {
        // Issue #505: dylint-driver and any future RUSTC_WORKSPACE_WRAPPER
        // tool. Cargo passes `kache <wrapper-path> rustc <args>`.
        assert!(is_workspace_wrapper_chain(&s(&[
            "/Users/dev/.dylint_drivers/nightly/dylint-driver",
            "rustc",
            "--crate-name",
        ])));
        // Windows backslash path (host-OS-independent).
        assert!(is_workspace_wrapper_chain(&s(&[
            r"C:\tools\custom-driver.exe",
            "rustc",
        ])));
    }

    #[test]
    fn workspace_wrapper_chain_detects_bare_name_via_env() {
        // Cargo may pass a bare wrapper name (resolved via PATH) when
        // RUSTC_WORKSPACE_WRAPPER is set without a path separator.
        let args = s(&["mydriver", "rustc"]);
        assert!(is_workspace_wrapper_chain_with(
            &args,
            Some(std::ffi::OsStr::new("mydriver")),
            |_| false,
        ));
        assert!(!is_workspace_wrapper_chain_with(
            &args,
            Some(std::ffi::OsStr::new("other-driver")),
            |_| false,
        ));
    }

    #[test]
    fn workspace_wrapper_chain_detects_bare_name_via_path() {
        use std::fs::File;
        let temp_dir = tempfile::TempDir::new().unwrap();
        let wrapper_name = "custom-wrapper-test-executable";
        #[cfg(windows)]
        {
            let wrapper_path_exe = temp_dir.path().join(format!("{}.exe", wrapper_name));
            File::create(&wrapper_path_exe).unwrap();
        }
        #[cfg(not(windows))]
        {
            let wrapper_path = temp_dir.path().join(wrapper_name);
            File::create(&wrapper_path).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mut perms = std::fs::metadata(&wrapper_path).unwrap().permissions();
                perms.set_mode(0o755);
                std::fs::set_permissions(&wrapper_path, perms).unwrap();
            }
        }

        let test_path = std::env::join_paths([temp_dir.path()]).unwrap();
        assert!(is_workspace_wrapper_chain_with(
            &s(&[wrapper_name, "rustc"]),
            None,
            |program| {
                resolve_program_on_path_with(program, Some(test_path.as_os_str()), None).is_some()
            },
        ));
    }

    #[test]
    fn workspace_wrapper_chain_rejects_non_paths() {
        // No path separator and not RUSTC_WORKSPACE_WRAPPER → CLI subcommand.
        for subcommand in ["init", "gc", "doctor", "config", "report"] {
            assert!(!is_workspace_wrapper_chain_with(
                &s(&[subcommand, "rustc"]),
                None,
                |_| true,
            ));
        }

        // Non-existent executable name
        assert!(!is_workspace_wrapper_chain_with(
            &s(&["nonexistentwrappername12345", "rustc"]),
            None,
            |_| false,
        ));

        // Inner arg not rustc.
        assert!(!is_workspace_wrapper_chain(&s(&["/usr/bin/cc", "file.c"])));
        assert!(!is_workspace_wrapper_chain(&s(&["cargo", "build"])));

        // Too few args.
        assert!(!is_workspace_wrapper_chain(&s(&["/usr/bin/rustc"])));
    }

    #[test]
    fn passthrough_compiler_accepts_configured_rustc() {
        assert!(is_passthrough_compiler_invocation_with(
            &s(&["/home/user/.kani/kani-0.67.0/bin/kani-compiler", "-vV"]),
            Some(std::ffi::OsStr::new(
                "/home/user/.kani/kani-0.67.0/bin/kani-compiler",
            )),
        ));
        assert!(is_passthrough_compiler_invocation_with(
            &s(&["custom-rustc-driver", "--crate-name", "demo"]),
            Some(std::ffi::OsStr::new("custom-rustc-driver")),
        ));
        // nvcc has its own adapter since #1024: it dispatches to run_nvcc,
        // not to the generic passthrough.
        assert!(!is_passthrough_compiler_invocation_with(
            &s(&[r"C:\CUDA\bin\nvcc.exe", "-c", "kernel.cu"]),
            None,
        ));
        assert!(!is_passthrough_compiler_invocation_with(
            &s(&["nvcc", "-c", "kernel.cu"]),
            None,
        ));
    }

    #[test]
    fn msvc_is_a_cc_adapter_on_windows() {
        for program in [
            "cl",
            "cl.exe",
            "CL.EXE",
            "/toolchain/bin/cl.exe",
            r"C:\Program Files\Microsoft Visual Studio\VC\bin\cl.exe",
        ] {
            assert_eq!(cc::CcCompiler::recognizes_name(program), cfg!(windows));
            assert_eq!(
                is_passthrough_compiler_invocation_with(&s(&[program, "-c", "file.c"]), None),
                !cfg!(windows),
                "{program}"
            );
        }
        for program in [
            "clang-cl",
            "clang-cl.exe",
            "link.exe",
            "my-cl.exe",
            "cl.exe.bak",
        ] {
            assert!(
                !is_passthrough_compiler_invocation_with(&s(&[program]), None),
                "{program}"
            );
        }
    }

    #[test]
    fn passthrough_compiler_rejects_unrelated_programs() {
        // Exercise the environment-reading facade too. A Kache command must
        // never become a compiler invocation, even if RUSTC has the same name.
        assert!(!is_passthrough_compiler_invocation(&s(&["gc"])));
        assert!(!is_passthrough_compiler_invocation_with(&[], None));
        assert!(!is_passthrough_compiler_invocation_with(
            &s(&["stat"]),
            None,
        ));
        assert!(!is_passthrough_compiler_invocation_with(
            &s(&["/usr/bin/stat"]),
            Some(std::ffi::OsStr::new("/usr/bin/other-driver")),
        ));
        assert!(!is_passthrough_compiler_invocation_with(
            &s(&["gc"]),
            Some(std::ffi::OsStr::new("gc")),
        ));
    }

    #[test]
    fn only_the_clippy_chain_is_cacheable() {
        let clippy = s(&[
            "/toolchain/bin/clippy-driver",
            "/toolchain/bin/rustc",
            "--crate-name",
            "foo",
            "src/lib.rs",
        ]);
        assert!(is_workspace_wrapper_chain(&clippy));
        assert!(is_cacheable_workspace_wrapper_chain(&clippy));
        let dylint = s(&[
            "/toolchain/bin/dylint-driver",
            "/toolchain/bin/rustc",
            "--crate-name",
            "foo",
            "src/lib.rs",
        ]);
        assert!(is_workspace_wrapper_chain(&dylint));
        assert!(!is_cacheable_workspace_wrapper_chain(&dylint));
        assert!(is_clippy_driver(r"C:\toolchain\bin\clippy-driver.exe"));
        assert!(!is_clippy_driver("rustc"));
    }

    #[test]
    fn command_basename_splits_both_separators() {
        assert_eq!(command_basename("rustc"), Some("rustc"));
        assert_eq!(command_basename("/usr/bin/rustc"), Some("rustc"));
        // Windows backslash paths resolve identically on every host OS —
        // std::path::Path::file_name would not split these off-Windows.
        assert_eq!(
            command_basename(r"G:\bin\clippy-driver.exe"),
            Some("clippy-driver.exe")
        );
        assert_eq!(command_basename(r"C:\a/b\c.exe"), Some("c.exe"));
        // A trailing separator leaves no command name.
        assert_eq!(command_basename("/usr/bin/"), None);
        assert_eq!(command_basename(r"C:\bin\"), None);
        assert_eq!(command_basename(""), None);
    }

    #[test]
    fn strip_windows_exe_suffix_is_case_insensitive_and_optional() {
        assert_eq!(strip_windows_exe_suffix("rustc.exe"), "rustc");
        assert_eq!(
            strip_windows_exe_suffix("clippy-driver.EXE"),
            "clippy-driver"
        );
        // No suffix: returned unchanged.
        assert_eq!(strip_windows_exe_suffix("rustc"), "rustc");
        // `.exe` is only stripped from the end, never mid-name.
        assert_eq!(strip_windows_exe_suffix("a.exe.b"), "a.exe.b");
        // Too short to carry a `.exe` suffix.
        assert_eq!(strip_windows_exe_suffix(".ex"), ".ex");
    }

    #[test]
    fn plan_post_restore_dep_info_expands_paths() {
        assert_eq!(
            plan_post_restore(ArtifactKind::DepInfo),
            vec![PostRestoreAction::ExpandDepInfoPaths]
        );
    }

    #[test]
    fn plan_post_restore_executable_signs_for_os_loading() {
        assert_eq!(
            plan_post_restore(ArtifactKind::Executable),
            vec![PostRestoreAction::Sign(SigningPurpose::OsLoading)]
        );
    }

    #[test]
    fn plan_post_restore_dynamic_library_signs_for_os_loading() {
        // Same plan as Executable: dylibs are loaded by the dynamic linker
        // and need an OS-acceptable signature on macOS arm64. Encoded as a
        // single condition in `plan_post_restore` so adding a third
        // OS-loaded kind requires changing one place.
        assert_eq!(
            plan_post_restore(ArtifactKind::DynamicLibrary),
            vec![PostRestoreAction::Sign(SigningPurpose::OsLoading)]
        );
    }

    #[test]
    fn plan_post_restore_object_is_empty() {
        // Regression guard: `.o` / `.rcgu.o` files must not pick up any
        // post-restore action — in particular not codesign (kache-fork
        // bug 572f321).
        assert!(plan_post_restore(ArtifactKind::Object).is_empty());
    }

    #[test]
    fn plan_post_restore_passive_kinds_are_empty() {
        // DebugBundle is deliberately NOT in this list: it is the one
        // non-executable kind with a post-restore action (the unpack,
        // see #319) — pinned separately below.
        for kind in [
            ArtifactKind::Library,
            ArtifactKind::Metadata,
            ArtifactKind::DebugSidecar,
            // A wasm module is never OS-loaded, so it must NOT pick up the
            // codesign action its Copy-strategy siblings get (#431).
            ArtifactKind::WasmModule,
            ArtifactKind::Other("test"),
        ] {
            assert!(
                plan_post_restore(kind).is_empty(),
                "{kind:?} should have no post-restore actions"
            );
        }
    }

    #[test]
    fn plan_post_restore_debug_bundle_unpacks_exactly() {
        // kunobi-ninja/kache#319: the bundle tar gets exactly the unpack —
        // in particular NOT codesign (it is not a loadable binary) and NOT
        // dep-info expansion.
        assert_eq!(
            plan_post_restore(ArtifactKind::DebugBundle),
            vec![PostRestoreAction::UnpackDebugBundle]
        );
    }

    // ── transform() / apply() ────────────────────────────────────
    //
    // Coverage for the action executors. ExpandDepInfoPaths is a content
    // transform: it maps store-blob bytes to final bytes in memory.
    // Sign(OsLoading) is an external mutation routed through the
    // injected Platform.

    #[test]
    fn expand_dep_info_paths_is_a_content_transform() {
        // The classification that routes an action to `transform` (in
        // memory, pre-materialization) vs `apply` (external, post-).
        assert!(PostRestoreAction::ExpandDepInfoPaths.is_content_transform());
        assert!(!PostRestoreAction::Sign(SigningPurpose::OsLoading).is_content_transform());
        // The unpack needs the tar materialized on disk first, so it is an
        // external (post-materialization) action, and its transform leg
        // passes the tar bytes through untouched.
        assert!(!PostRestoreAction::UnpackDebugBundle.is_content_transform());
        let bytes = b"tar bytes".to_vec();
        assert_eq!(
            PostRestoreAction::UnpackDebugBundle
                .transform(bytes.clone(), std::path::Path::new("/anchor")),
            bytes
        );
    }

    #[test]
    fn transform_expand_dep_info_paths_roots_relative_paths_at_anchor() {
        // The sentinel-path shape `rewrite_depinfo_content`'s Relativize
        // mode produces; Expand (the restore-side transform) reverses it.
        // The anchor is the restoring build's target dir — NOT the
        // process cwd.
        let blob = b"__kache_root__/target/debug/foo: __kache_root__/src/lib.rs".to_vec();
        let anchor = std::path::Path::new("/restored/worktree");

        let out = PostRestoreAction::ExpandDepInfoPaths.transform(blob, anchor);
        let content = String::from_utf8(out).unwrap();
        let sep = std::path::MAIN_SEPARATOR;

        assert!(
            content.contains(&format!("/restored/worktree/target{sep}debug{sep}foo")),
            "expected anchor-rooted target path, got: {content}"
        );
        assert!(
            content.contains(&format!("/restored/worktree/src{sep}lib.rs")),
            "expected anchor-rooted source path, got: {content}"
        );
        assert!(
            !content.contains("__kache_root__/"),
            "no kache dep-info markers should remain, got: {content}"
        );
    }

    #[test]
    fn transform_expand_dep_info_paths_preserves_parent_relative_deps() {
        let blob =
            b"foo.o: ../../src/foo.cc ../include/foo.h __kache_root__/generated/header.h".to_vec();
        let anchor = std::path::Path::new("/restored/worktree/obj");

        let out = PostRestoreAction::ExpandDepInfoPaths.transform(blob, anchor);
        let content = String::from_utf8(out).unwrap();

        assert!(
            content.contains("../../src/foo.cc"),
            "compiler-emitted parent-relative source paths must survive: {content}"
        );
        assert!(
            content.contains("../include/foo.h"),
            "compiler-emitted parent-relative header paths must survive: {content}"
        );
        let sep = std::path::MAIN_SEPARATOR;
        assert!(
            content.contains(&format!("/restored/worktree/obj/generated{sep}header.h")),
            "kache sentinel paths should still expand: {content}"
        );
    }

    #[test]
    fn transform_expand_dep_info_paths_passes_through_non_utf8() {
        // A `.d` is always UTF-8 in practice, but the transform must
        // never corrupt bytes it can't interpret — it returns them
        // unchanged rather than panicking.
        let blob = vec![0xff, 0xfe, 0x00, 0x42];
        let out = PostRestoreAction::ExpandDepInfoPaths
            .transform(blob.clone(), std::path::Path::new("/anchor"));
        assert_eq!(out, blob);
    }

    #[test]
    fn apply_sign_os_loading_routes_through_platform() {
        // The dispatch contract: Sign(OsLoading) must hand off to the
        // platform's ensure_binary_loadable, not re-implement codesign
        // logic in-line. CountingPlatform proves the call happened
        // exactly once per apply().
        use crate::compiler::platform::tests::CountingPlatform;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("not-actually-a-binary");
        std::fs::write(&path, b"definitely not Mach-O").unwrap();

        let platform = CountingPlatform::new();
        PostRestoreAction::Sign(SigningPurpose::OsLoading)
            .apply(&path, &platform, MAX_DEBUG_BUNDLE_BYTES)
            .expect("apply must not error even when the platform impl is a no-op");
        assert_eq!(
            platform.ensure_calls(),
            1,
            "Sign(OsLoading) must dispatch to platform.ensure_binary_loadable exactly once"
        );
    }

    // ── UnpackDebugBundle (kunobi-ninja/kache#319) ───────────────

    /// Build an in-memory tar with the given `(path, content)` regular-file
    /// entries — both well-formed bundles and malicious shapes for the
    /// hardening tests.
    fn synthetic_tar(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        for (path, content) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            header.set_mtime(0);
            header.set_entry_type(tar::EntryType::Regular);
            builder
                .append_data(&mut header, path, &content[..])
                .unwrap();
        }
        builder.into_inner().unwrap()
    }

    #[test]
    fn apply_unpack_debug_bundle_creates_sibling_dsym_dir() {
        use crate::compiler::platform::tests::CountingPlatform;
        let dir = tempfile::tempdir().unwrap();
        let tar_path = dir.path().join("foo-abc123.dsym.tar");
        std::fs::write(
            &tar_path,
            synthetic_tar(&[
                ("Contents/Info.plist", b"plist"),
                ("Contents/Resources/DWARF/foo-abc123", b"dwarf bytes"),
            ]),
        )
        .unwrap();

        PostRestoreAction::UnpackDebugBundle
            .apply(&tar_path, &CountingPlatform::new(), MAX_DEBUG_BUNDLE_BYTES)
            .unwrap();

        // `foo-abc123.dsym.tar` → sibling `foo-abc123.dSYM` bundle dir.
        let bundle = dir.path().join("foo-abc123.dSYM");
        assert_eq!(
            std::fs::read(bundle.join("Contents/Resources/DWARF/foo-abc123")).unwrap(),
            b"dwarf bytes"
        );
        assert_eq!(
            std::fs::read(bundle.join("Contents/Info.plist")).unwrap(),
            b"plist"
        );
        // The tar stays materialized: it IS the cached artifact (a
        // hardlinked store blob) and blob accounting expects it on disk.
        assert!(tar_path.is_file(), "the restored tar must not be deleted");
    }

    #[test]
    fn apply_unpack_debug_bundle_replaces_stale_bundle() {
        use crate::compiler::platform::tests::CountingPlatform;
        let dir = tempfile::tempdir().unwrap();
        let bundle = dir.path().join("foo.dSYM");
        std::fs::create_dir_all(bundle.join("Contents")).unwrap();
        std::fs::write(bundle.join("Contents/stale"), b"old").unwrap();

        let tar_path = dir.path().join("foo.dsym.tar");
        std::fs::write(
            &tar_path,
            synthetic_tar(&[("Contents/Resources/DWARF/foo", b"new dwarf")]),
        )
        .unwrap();

        PostRestoreAction::UnpackDebugBundle
            .apply(&tar_path, &CountingPlatform::new(), MAX_DEBUG_BUNDLE_BYTES)
            .unwrap();

        assert!(
            !bundle.join("Contents/stale").exists(),
            "a stale bundle must be replaced wholesale, not merged — lldb \
             would otherwise trust leftover files from another build"
        );
        assert_eq!(
            std::fs::read(bundle.join("Contents/Resources/DWARF/foo")).unwrap(),
            b"new dwarf"
        );
    }

    /// A tar whose single entry carries a raw (hostile) name that
    /// `tar::Builder` itself refuses to write — forged by patching the
    /// header's name field and re-checksumming, exactly what an attacker
    /// controlling a shared bucket would serve.
    fn forged_tar_with_entry_name(name: &[u8]) -> Vec<u8> {
        let mut header = tar::Header::new_gnu();
        header.set_size(5);
        header.set_mode(0o644);
        header.set_entry_type(tar::EntryType::Regular);
        let mut builder = tar::Builder::new(Vec::new());
        builder
            .append_data(&mut header, "placeholder", &b"pwned"[..])
            .unwrap();
        let mut bytes = builder.into_inner().unwrap();
        assert!(name.len() < 100, "GNU tar name field is 100 bytes");
        bytes[..name.len()].copy_from_slice(name);
        bytes[name.len()..100].fill(0);
        // Recompute the header checksum the tar reader validates.
        let mut patched = tar::Header::new_gnu();
        patched.as_mut_bytes().copy_from_slice(&bytes[..512]);
        patched.set_cksum();
        bytes[..512].copy_from_slice(patched.as_bytes());
        bytes
    }

    #[test]
    fn apply_unpack_debug_bundle_rejects_path_traversal() {
        use crate::compiler::platform::tests::CountingPlatform;
        let dir = tempfile::tempdir().unwrap();
        let outdir = dir.path().join("deps");
        std::fs::create_dir_all(&outdir).unwrap();
        let tar_path = outdir.join("evil.dsym.tar");
        std::fs::write(&tar_path, forged_tar_with_entry_name(b"../escaped-file")).unwrap();

        let err = PostRestoreAction::UnpackDebugBundle
            .apply(&tar_path, &CountingPlatform::new(), MAX_DEBUG_BUNDLE_BYTES)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("path traversal"),
            "a `..` entry must be rejected, got: {err}"
        );
        assert!(
            !dir.path().join("escaped-file").exists(),
            "nothing may be written outside the temp extraction dir"
        );
        assert!(
            !outdir.join("evil.dSYM").exists(),
            "a rejected archive must not publish a bundle"
        );
    }

    #[test]
    fn apply_unpack_debug_bundle_rejects_absolute_entry() {
        use crate::compiler::platform::tests::CountingPlatform;
        let dir = tempfile::tempdir().unwrap();
        let tar_path = dir.path().join("abs.dsym.tar");
        std::fs::write(
            &tar_path,
            forged_tar_with_entry_name(b"/tmp/kache-absolute-escape"),
        )
        .unwrap();

        let err = PostRestoreAction::UnpackDebugBundle
            .apply(&tar_path, &CountingPlatform::new(), MAX_DEBUG_BUNDLE_BYTES)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("absolute path"),
            "an absolute entry must be rejected, got: {err}"
        );
    }

    #[test]
    fn apply_unpack_debug_bundle_rejects_non_dsym_tar_name() {
        use crate::compiler::platform::tests::CountingPlatform;
        // Structural misuse — the action planned for a file that is not a
        // `.dsym.tar` cannot derive a bundle path, and silently unpacking
        // somewhere would be worse than a clean restore failure.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("foo.tar");
        std::fs::write(&path, synthetic_tar(&[("Contents/x", b"y")])).unwrap();
        let err = PostRestoreAction::UnpackDebugBundle
            .apply(&path, &CountingPlatform::new(), MAX_DEBUG_BUNDLE_BYTES)
            .unwrap_err()
            .to_string();
        assert!(err.contains(".dsym.tar"), "got: {err}");
    }

    /// Symlink and hardlink entries are each rejected ON THEIR OWN — the
    /// two link kinds are independent smuggling vectors, so neither may
    /// depend on the other also being present (kunobi-ninja/kache#319).
    #[test]
    fn apply_unpack_debug_bundle_rejects_each_link_kind_alone() {
        use crate::compiler::platform::tests::CountingPlatform;
        for entry_type in [tar::EntryType::Symlink, tar::EntryType::Link] {
            let dir = tempfile::tempdir().unwrap();
            let tar_path = dir.path().join("linky.dsym.tar");
            let mut header = tar::Header::new_gnu();
            header.set_size(0);
            header.set_mode(0o644);
            header.set_entry_type(entry_type);
            let mut builder = tar::Builder::new(Vec::new());
            builder
                .append_link(&mut header, "Contents/evil", "/etc/passwd")
                .unwrap();
            std::fs::write(&tar_path, builder.into_inner().unwrap()).unwrap();

            let err = PostRestoreAction::UnpackDebugBundle
                .apply(&tar_path, &CountingPlatform::new(), MAX_DEBUG_BUNDLE_BYTES)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("is a link"),
                "{entry_type:?} alone must be rejected, got: {err}"
            );
        }
    }

    /// The extraction cap rejects strictly past the limit and accepts a
    /// bundle landing exactly ON it — the boundary a corrupt-size header
    /// would probe (kunobi-ninja/kache#319).
    #[test]
    fn unpack_debug_bundle_cap_boundary_is_exact() {
        let payload = vec![b'x'; 100];
        let dir = tempfile::tempdir().unwrap();
        let tar_path = dir.path().join("capped.dsym.tar");
        std::fs::write(
            &tar_path,
            synthetic_tar(&[("Contents/blob", payload.as_slice())]),
        )
        .unwrap();

        let err = unpack_debug_bundle_with_cap(&tar_path, 99)
            .unwrap_err()
            .to_string();
        assert!(err.contains("extraction cap"), "got: {err}");
        assert!(!dir.path().join("capped.dSYM").exists());

        unpack_debug_bundle_with_cap(&tar_path, 100)
            .expect("a bundle exactly at the cap is within budget");
        assert!(dir.path().join("capped.dSYM/Contents/blob").exists());
    }

    /// GNU sparse entries exercise the real multi-GiB extraction boundary
    /// with filesystem holes rather than allocating or streaming GiBs of data.
    #[cfg(unix)]
    fn synthetic_sparse_tar(entries: &[(&str, u64)]) -> Vec<u8> {
        let mut bytes = Vec::new();
        for (path, size) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_path(path).unwrap();
            header.set_mode(0o644);
            header.set_mtime(0);
            header.set_entry_type(tar::EntryType::GNUSparse);
            header.set_size(0);
            let gnu = header.as_gnu_mut().unwrap();
            gnu.set_real_size(*size);
            gnu.sparse[0].set_offset(*size);
            gnu.sparse[0].set_length(0);
            header.set_cksum();
            bytes.extend_from_slice(header.as_bytes());
        }
        bytes.extend_from_slice(&[0; 1024]);
        bytes
    }

    #[cfg(unix)]
    #[test]
    fn debug_bundles_above_two_gib_and_at_eight_gib_restore() {
        use crate::compiler::platform::tests::CountingPlatform;

        for size in [3_u64 << 30, 8_u64 << 30] {
            let dir = tempfile::tempdir().unwrap();
            let tar_path = dir.path().join("large.dsym.tar");
            let archive = synthetic_sparse_tar(&[("Contents/Resources/DWARF/large", size)]);
            assert_eq!(archive.len(), 1536);
            std::fs::write(&tar_path, archive).unwrap();

            PostRestoreAction::UnpackDebugBundle
                .apply(&tar_path, &CountingPlatform::new(), MAX_DEBUG_BUNDLE_BYTES)
                .unwrap();

            let dwarf = dir.path().join("large.dSYM/Contents/Resources/DWARF/large");
            assert_eq!(std::fs::metadata(dwarf).unwrap().len(), size);
        }
        assert_eq!(MAX_DEBUG_BUNDLE_BYTES, 8_589_934_592);
    }

    #[cfg(unix)]
    #[test]
    fn debug_bundle_cap_counts_all_entries_and_preserves_the_previous_bundle() {
        use crate::compiler::platform::tests::CountingPlatform;

        let dir = tempfile::tempdir().unwrap();
        let bundle = dir.path().join("large.dSYM");
        std::fs::create_dir(&bundle).unwrap();
        std::fs::write(bundle.join("kept"), b"previous bundle").unwrap();
        let tar_path = dir.path().join("large.dsym.tar");
        std::fs::write(
            &tar_path,
            synthetic_sparse_tar(&[
                ("Contents/Resources/DWARF/first", 4_u64 << 30),
                ("Contents/Resources/DWARF/second", (4_u64 << 30) + 1),
            ]),
        )
        .unwrap();

        let error = PostRestoreAction::UnpackDebugBundle
            .apply(&tar_path, &CountingPlatform::new(), MAX_DEBUG_BUNDLE_BYTES)
            .unwrap_err();
        assert!(error.to_string().contains("8589934592-byte extraction cap"));
        assert_eq!(
            std::fs::read(bundle.join("kept")).unwrap(),
            b"previous bundle"
        );
        assert!(!bundle.join("Contents").exists());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    /// `ArtifactSet::push` genuinely appends — the store-time debug bundle
    /// rides on it (kunobi-ninja/kache#319).
    #[test]
    fn artifact_set_push_appends_the_artifact() {
        let mut set = ArtifactSet::empty();
        set.push(Artifact {
            path: std::path::PathBuf::from("/tmp/x.dsym.tar"),
            store_name: "x.dsym.tar".to_string(),
            kind: ArtifactKind::DebugBundle,
            required: false,
        });
        assert_eq!(set.outputs().len(), 1);
        assert_eq!(set.outputs()[0].store_name, "x.dsym.tar");
        assert_eq!(set.outputs()[0].kind, ArtifactKind::DebugBundle);
    }

    // ── classify → plan integration ──────────────────────────────
    //
    // The wrapper does `compiler.classify_output(...) → plan_post_restore(...)`
    // per cached file. These tests exercise that chain end-to-end so a
    // mistake in either side (e.g. `.rcgu.o` getting classified as
    // Executable, or a kind silently picking up the wrong actions) is
    // caught here without needing wrapper-level integration plumbing.

    #[test]
    fn rustc_classify_to_plan_chain_for_typical_lib_build() {
        use crate::compiler::rustc::RustcCompiler;
        let compiler = RustcCompiler::new();
        let lib_args = compiler
            .parse(&[
                "rustc".into(),
                "src/lib.rs".into(),
                "--crate-name".into(),
                "foo".into(),
                "--crate-type".into(),
                "lib".into(),
            ])
            .unwrap();

        let cases: &[(&str, Vec<PostRestoreAction>)] = &[
            ("libfoo-abc.rlib", vec![]),
            ("libfoo-abc.rmeta", vec![]),
            ("foo-abc.d", vec![PostRestoreAction::ExpandDepInfoPaths]),
            ("foo-abc.rcgu.o", vec![]),
            ("foo-abc.dwo", vec![]),
        ];

        for (name, expected) in cases {
            let kind = compiler.classify_output(&lib_args, name);
            assert_eq!(
                &plan_post_restore(kind),
                expected,
                "for {name}: kind = {kind:?}"
            );
        }
    }

    #[test]
    fn classify_by_filename_recognizes_known_extensions() {
        // Single source of truth — every caller in the codebase that does
        // suffix matching should delegate here. Locking the mapping in.
        assert_eq!(
            classify_by_filename("libfoo-abc.rlib"),
            ArtifactKind::Library
        );
        assert_eq!(
            classify_by_filename("libfoo-abc.rmeta"),
            ArtifactKind::Metadata
        );
        assert_eq!(classify_by_filename("foo-abc.d"), ArtifactKind::DepInfo);
        assert_eq!(
            classify_by_filename("host_pathsub.o.pp"),
            ArtifactKind::DepInfo
        );
        assert_eq!(classify_by_filename("foo.o"), ArtifactKind::Object);
        assert_eq!(
            classify_by_filename("foo-abc.123.rcgu.o"),
            ArtifactKind::Object
        );
        assert_eq!(classify_by_filename("foo.obj"), ArtifactKind::Object);
        assert_eq!(
            classify_by_filename("libfoo.dylib"),
            ArtifactKind::DynamicLibrary
        );
        assert_eq!(
            classify_by_filename("libfoo.so"),
            ArtifactKind::DynamicLibrary
        );
        assert_eq!(
            classify_by_filename("rococo_runtime.wasm"),
            ArtifactKind::WasmModule
        );
        assert_eq!(
            classify_by_filename("foo.dll"),
            ArtifactKind::DynamicLibrary
        );
        assert_eq!(
            classify_by_filename("foo-abc.dwo"),
            ArtifactKind::DebugSidecar
        );
        assert_eq!(classify_by_filename("foo.pdb"), ArtifactKind::DebugSidecar);
        assert_eq!(classify_by_filename("foo.exe"), ArtifactKind::Executable);
        // kache's own store-time debug bundle tar (#319): the compound
        // `.dsym.tar` suffix must win over the bare "tar" extension, which
        // would otherwise classify Other("unknown-ext") and lose the
        // restore-side unpack dispatch.
        assert_eq!(
            classify_by_filename("foo-abc123.dsym.tar"),
            ArtifactKind::DebugBundle
        );
        assert_eq!(
            classify_by_filename("foo.tar"),
            ArtifactKind::Other("unknown-ext")
        );
        assert_eq!(
            ArtifactKind::Metadata.link_strategy(),
            LinkStrategy::WritableCopy
        );
        // DebugBundle restores via hardlink like every immutable kind — the
        // tar is never mutated in place (the unpack writes siblings).
        assert_eq!(
            ArtifactKind::DebugBundle.link_strategy(),
            LinkStrategy::Hardlink
        );
    }

    #[test]
    fn classify_by_filename_distinguishes_extensionless_from_unknown() {
        // Two distinct "Other" tags so callers can choose what convention
        // to apply: target/-scan callers treat extensionless as bin output;
        // others fall back to safe defaults.
        match classify_by_filename("my_bin-abc123") {
            ArtifactKind::Other("extensionless") => {}
            other => panic!("expected Other(extensionless), got {other:?}"),
        }
        match classify_by_filename("foo.lock") {
            ArtifactKind::Other("unknown-ext") => {}
            other => panic!("expected Other(unknown-ext), got {other:?}"),
        }
    }

    /// kunobi-ninja/kache#325: filename → canonical `--emit` kind, the SSOT for
    /// the emit-coverage gate. Every mapped value is in [`GATED_EMIT_KINDS`];
    /// unmapped sidecars return `None`.
    #[test]
    fn emit_kind_for_filename_maps_outputs() {
        let cases = [
            ("libfoo-abc.rlib", Some("link")),
            ("libfoo.so", Some("link")),
            ("libfoo.dylib", Some("link")),
            ("foo.dll", Some("link")),
            ("foo.exe", Some("link")),
            // A wasm32 target's link product (#431): before this, the
            // coverage gate saw a `--emit=link` wasm entry as covering
            // nothing, so every wasm module refused to store.
            ("rococo_runtime.wasm", Some("link")),
            ("my_bin-abc123", Some("link")), // extensionless bin
            ("libfoo-abc.rmeta", Some("metadata")),
            ("foo-abc.123.rcgu.o", Some("obj")),
            ("foo.obj", Some("obj")),
            ("foo-abc.d", Some("dep-info")),
            ("foo.s", Some("asm")),
            ("foo.ll", Some("llvm-ir")),
            ("foo.bc", Some("llvm-bc")),
            ("foo.mir", Some("mir")),
            ("foo.dwo", None),
            ("foo.pdb", None),
            ("foo.lock", None),
            // The store-time debug bundle (#319) satisfies no `--emit` kind —
            // it must never make the emit-coverage gate think an entry covers
            // something it doesn't.
            ("foo-abc.dsym.tar", None),
        ];
        for (name, expected) in cases {
            assert_eq!(emit_kind_for_filename(name), expected, "for {name}");
            if let Some(kind) = expected {
                assert!(
                    GATED_EMIT_KINDS.contains(&kind),
                    "{kind} (from {name}) must be in GATED_EMIT_KINDS"
                );
            }
        }
    }

    #[test]
    fn rustc_classify_to_plan_chain_for_typical_bin_build() {
        use crate::compiler::rustc::RustcCompiler;
        let compiler = RustcCompiler::new();
        let bin_args = compiler
            .parse(&[
                "rustc".into(),
                "src/main.rs".into(),
                "--crate-name".into(),
                "foo".into(),
                "--crate-type".into(),
                "bin".into(),
            ])
            .unwrap();

        let cases: &[(&str, Vec<PostRestoreAction>)] = &[
            // Extensionless binary on Unix → Executable → must sign.
            (
                "foo-abc",
                vec![PostRestoreAction::Sign(SigningPurpose::OsLoading)],
            ),
            // Dep-info still rewrites paths even in a bin build.
            ("foo-abc.d", vec![PostRestoreAction::ExpandDepInfoPaths]),
            // Per-codegen-unit object files must NEVER pick up codesign
            // (kache-fork bug 572f321). This case is the regression guard
            // for the whole bug class.
            ("foo-abc.rcgu.o", vec![]),
            // Debug sidecars are passive too.
            ("foo-abc.dwo", vec![]),
            // The store-time macOS debug bundle (#319): classified through
            // the same chain restore uses, so a cached `.dsym.tar` picks up
            // exactly the unpack — and never codesign.
            (
                "foo-abc.dsym.tar",
                vec![PostRestoreAction::UnpackDebugBundle],
            ),
        ];

        for (name, expected) in cases {
            let kind = compiler.classify_output(&bin_args, name);
            assert_eq!(
                &plan_post_restore(kind),
                expected,
                "for {name}: kind = {kind:?}"
            );
        }
    }
}

/// Compiler-name shim support (kunobi-ninja/kache#310).
///
/// A directory of symlinks named after the compilers, each pointing at the
/// `kache` binary, prepended to `PATH`, routes every build's compiler calls
/// through kache with no `CC`/`CXX` edits and no per-project build-system
/// changes. That is the lowest-friction way to put kache in front of arbitrary
/// builds, which matters most for people supporting many differently
/// structured projects where editing each build's compiler config is not
/// practical.
///
/// kache otherwise decides it is wrapping a compiler purely from `argv[1..]`,
/// so under a shim (`argv[0] = gcc`, `argv[1] = foo.c`) it would find no
/// compiler at `argv[1]`, fall through to CLI mode, and fail parsing `foo.c`
/// as a subcommand.
pub(crate) mod shim {
    use kache_shims::farm;
    use std::collections::BTreeSet;
    use std::path::{Path, PathBuf};

    /// Whether `argv[0]` names a compiler, meaning kache is being invoked
    /// through a shim rather than as itself.
    pub(crate) fn invoked_as_compiler(arg0: &str) -> bool {
        invoked_as_compiler_for(arg0, &super::InvocationEnv::capture())
    }

    fn invoked_as_compiler_for(arg0: &str, env: &super::InvocationEnv) -> bool {
        if names_kache(arg0) {
            return false;
        }
        let argv = [arg0.to_owned()];
        kache_shims::compiler_launcher_driver(arg0).is_some()
            || super::rustdoc::RustdocCompiler::recognizes(&argv)
            || super::cc::CcCompiler::recognizes_for(&argv, env)
    }

    /// Whether `arg0` is kache's own frontend or engine by name: kache run as
    /// itself, never a compiler. Without this every `kache <command>`, even
    /// `kache --help`, ran the C-family probe on kache and left its negative
    /// memo in the default cache folder.
    pub(crate) fn names_kache(arg0: &str) -> bool {
        super::command_basename(arg0)
            .map(super::strip_windows_exe_suffix)
            .is_some_and(|name| {
                name.eq_ignore_ascii_case("kache") || name.eq_ignore_ascii_case("kache-engine")
            })
    }

    /// The real compiler behind a shim: the first `name` on `PATH` that is not
    /// a kache shim.
    ///
    /// Skipping by *resolved identity* rather than by directory is what makes
    /// this safe. It finds every shim wherever the user put them, tolerates
    /// several shim directories, and cannot be defeated by a relative or
    /// symlinked `PATH` entry — all of which would otherwise re-select the
    /// shim and recurse.
    ///
    /// Shims of a *different* kache install are skipped too: two installs on
    /// the same PATH would otherwise each pick the other's shim as the real
    /// compiler and run each other in a loop. They are recognized by the
    /// directory marker, or by resolving to a binary named `kache`.
    pub(crate) fn resolve_real_compiler(
        name: &str,
        path_dirs: &[PathBuf],
        self_exe: Option<&Path>,
        is_candidate: &dyn Fn(&Path) -> bool,
        resolve: &dyn Fn(&Path) -> Option<PathBuf>,
        is_marked: &dyn Fn(&Path) -> bool,
    ) -> Option<PathBuf> {
        resolve_real_compiler_with_extensions(
            name,
            path_dirs,
            self_exe,
            executable_extensions(cfg!(windows)),
            is_candidate,
            resolve,
            is_marked,
        )
    }

    /// Supply the suffix policy so Windows resolution is tested on every OS.
    pub(crate) fn resolve_real_compiler_with_extensions(
        name: &str,
        path_dirs: &[PathBuf],
        self_exe: Option<&Path>,
        extensions: &[&str],
        is_candidate: &dyn Fn(&Path) -> bool,
        resolve: &dyn Fn(&Path) -> Option<PathBuf>,
        is_marked: &dyn Fn(&Path) -> bool,
    ) -> Option<PathBuf> {
        let self_real = self_exe.and_then(resolve);
        let names = candidate_names(Path::new(""), name, extensions);
        for dir in path_dirs {
            // Rust tries an appended .exe before a bare path on Windows.
            // Check the file it will launch. If that file is a shim, skip
            // this directory: its bare sibling would launch that .exe again.
            let Some(candidate) = names
                .iter()
                .rev()
                .map(|name| dir.join(name))
                .find(|candidate| is_candidate(candidate))
            else {
                continue;
            };
            if is_marked(dir) {
                continue;
            }
            if farm::resolves_to_kache(&candidate, self_real.as_deref(), resolve) {
                continue;
            }
            return Some(candidate);
        }
        None
    }

    /// Executable suffixes to try before the bare name. Windows toolchains
    /// ship `cargo.exe`, not `cargo`; elsewhere the bare name is the only
    /// candidate. Use only `.exe`: a `.bat`/`.cmd` must never be
    /// selected as the real compiler behind a shim.
    pub(crate) fn executable_extensions(windows: bool) -> &'static [&'static str] {
        if windows { &[".exe"] } else { &[] }
    }

    /// File names to try for `name` in one directory: the bare name first,
    /// then with each extension appended. An extension `name` already
    /// carries is not appended twice, case-insensitively for `FOO.EXE`.
    pub(crate) fn candidate_names(dir: &Path, name: &str, extensions: &[&str]) -> Vec<PathBuf> {
        let mut out = vec![dir.join(name)];
        let lower = name.to_ascii_lowercase();
        for ext in extensions {
            // An empty extension matches everything via `ends_with("")`,
            // so it is skipped the same way as a duplicate.
            if lower.ends_with(&ext.to_ascii_lowercase()) {
                continue;
            }
            out.push(dir.join(format!("{name}{ext}")));
        }
        out
    }

    /// [`resolve_real_compiler`] against the real filesystem.
    pub(crate) fn resolve_real_compiler_on(
        name: &str,
        path_dirs: &[PathBuf],
        self_exe: Option<&Path>,
    ) -> Option<PathBuf> {
        resolve_real_compiler(
            name,
            path_dirs,
            self_exe,
            &|candidate| super::is_executable(candidate),
            &|path| std::fs::canonicalize(path).ok(),
            &|dir| farm::has_marker(dir),
        )
    }

    /// mise searches PATH again when the current project has no active compiler.
    /// Hide Kache's marked farms from that search while preserving mise activation.
    #[cfg(unix)]
    pub(crate) fn prepare_mise_path(compiler: &str, env: &mut super::InvocationEnv) -> bool {
        if !kache_shims::is_cc_compiler_name(compiler) {
            return false;
        }
        let path = env.var_os("PATH");
        let program = Path::new(compiler);
        let resolved = if program.components().count() == 1 {
            path.as_ref().and_then(|path| {
                let dirs = std::env::split_paths(path)
                    .filter_map(|dir| env.resolve(&dir))
                    .collect::<Vec<_>>();
                resolve_real_compiler_on(compiler, &dirs, None)
            })
        } else {
            env.resolve(program)
        };
        let real = resolved.and_then(|p| p.canonicalize().ok());
        if real.as_deref().and_then(Path::file_name) != Some("mise".as_ref()) {
            return false;
        }
        if let Some(path) = path {
            let dirs = std::env::split_paths(&path)
                .filter(|dir| !env.resolve(dir).is_some_and(|dir| farm::has_marker(&dir)));
            if let Ok(filtered) = std::env::join_paths(dirs) {
                env.set("PATH", filtered);
            }
        }
        true
    }

    /// Live wiring for [`resolve_real_compiler`].
    pub(crate) fn resolve_real_compiler_from_env(name: &str) -> Option<PathBuf> {
        let path = std::env::var_os("PATH")?;
        let dirs: Vec<PathBuf> = std::env::split_paths(&path).collect();
        let self_exe = crate::platform::frontend_executable().ok();
        resolve_real_compiler_on(name, &dirs, self_exe.as_deref())
    }

    pub(crate) fn real_tool_override(name: &str) -> Option<&'static str> {
        let name = super::strip_windows_exe_suffix(name);
        if let Some(driver) =
            kache_shims::toolchain::drivers().find(|driver| driver.name.eq_ignore_ascii_case(name))
        {
            Some(driver.real_env)
        } else if name.eq_ignore_ascii_case("rustdoc") {
            Some("KACHE_REAL_RUSTDOC")
        } else {
            None
        }
    }

    /// [`real_tool_with`] for a tool kache knows by name: its variable from
    /// [`real_tool_override`], and the pick of the driver registered under
    /// that name.
    pub(crate) fn real_tool_for(
        name: &str,
        env: &super::InvocationEnv,
        executable: Option<&Path>,
    ) -> Result<Option<PathBuf>, String> {
        let select = crate::toolchain::driver_shim(name).and_then(|shim| shim.select);
        real_tool_with(name, env, executable, real_tool_override(name), select)
    }

    /// Select a shim's tool without changing a rustup proxy's invocation name.
    /// Diagnostics use this same snapshot-based selection as the runtime shim.
    /// The tool is the one `real_env` names, then the pick of `select`, then
    /// the first on `PATH` that is not kache.
    pub(crate) fn real_tool_with(
        name: &str,
        env: &super::InvocationEnv,
        executable: Option<&Path>,
        real_env: Option<&'static str>,
        select: Option<fn(&super::InvocationEnv) -> Option<std::ffi::OsString>>,
    ) -> Result<Option<PathBuf>, String> {
        let selected = real_env
            .and_then(|key| env.var_os(key))
            .or_else(|| select.and_then(|select| select(env)));
        let path = if let Some(selected) = selected {
            env.resolve_program(Path::new(&selected))
                .and_then(|path| env.resolve(&path))
                .ok_or_else(|| format!("cannot resolve the selected {name} program {selected:?}"))?
        } else {
            let paths = env.var_os("PATH").unwrap_or_default();
            let dirs = std::env::split_paths(&paths)
                .filter_map(|path| env.resolve(&path))
                .collect::<Vec<_>>();
            let Some(path) = resolve_real_compiler_on(name, &dirs, executable) else {
                return Ok(None);
            };
            path
        };
        let resolved = std::fs::canonicalize(&path).map_err(|error| {
            format!("cannot resolve selected {name} {}: {error}", path.display())
        })?;
        let current = std::env::current_exe()
            .ok()
            .and_then(|p| p.canonicalize().ok());
        let frontend = executable.and_then(|path| path.canonicalize().ok());
        if current.as_ref() == Some(&resolved)
            || farm::resolves_to_kache(&path, frontend.as_deref(), &|p| p.canonicalize().ok())
            || path.parent().is_some_and(farm::has_marker)
        {
            return Err(format!(
                "the selected {name} program {} points back to a Kache shim; set {} to the real tool",
                path.display(),
                real_env.unwrap_or("the tool path"),
            ));
        }
        Ok(Some(path))
    }

    /// Whether a real `name`, not a kache shim, is in the directories of `path`.
    #[cfg(unix)]
    pub(crate) fn real_compiler_on(path: &std::ffi::OsStr, name: &str) -> bool {
        let dirs: Vec<PathBuf> = std::env::split_paths(path).collect();
        let self_exe = crate::platform::frontend_executable().ok();
        resolve_real_compiler_on(name, &dirs, self_exe.as_deref()).is_some()
    }

    /// User-level farm created by `kache install-shims` with no directory argument.
    /// `None` without a home directory.
    pub(crate) fn default_shim_dir() -> Option<PathBuf> {
        dirs::home_dir().map(|home| farm::default_dir(&home))
    }

    /// Names already on PATH that `wanted` accepts and [`farm::SHIM_NAMES`]
    /// lacks.
    ///
    /// `kache install-shims` links the versioned drivers this finds
    /// (`clang-19`, `g++-13`), and with `--from-path` every compiler name
    /// (`x86_64-pc-linux-gnu-gcc`), without a second hardcoded list. Shims are
    /// skipped by the same rules as [`resolve_real_compiler`], otherwise a
    /// re-run would treat a farm, this one or another install's, as compilers.
    pub(crate) fn extra_compiler_names(
        path_dirs: &[PathBuf],
        self_exe: Option<&Path>,
        wanted: &dyn Fn(&str) -> bool,
        is_candidate: &dyn Fn(&Path) -> bool,
        resolve: &dyn Fn(&Path) -> Option<PathBuf>,
        is_marked: &dyn Fn(&Path) -> bool,
    ) -> Vec<String> {
        let self_real = self_exe.and_then(resolve);
        let mut names = BTreeSet::new();
        for dir in path_dirs {
            if is_marked(dir) {
                continue;
            }
            let Ok(entries) = std::fs::read_dir(dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if !is_candidate(&path) {
                    continue;
                }
                if farm::resolves_to_kache(&path, self_real.as_deref(), resolve) {
                    continue;
                }
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if farm::SHIM_NAMES.contains(&name) {
                    continue;
                }
                if wanted(name) {
                    names.insert(name.to_string());
                }
            }
        }
        names.into_iter().collect()
    }

    /// What `kache install-shims` and `kache init` link besides
    /// [`farm::SHIM_NAMES`], found in the directories of `path`: versioned
    /// drivers (`gcc-13`), or with `from_path` every name
    /// [`kache_shims::is_cc_compiler_name`] already accepts
    /// (`x86_64-linux-gnu-gcc-13`). Both checks are lexical. An unknown
    /// basename is not a compiler to link, and it is not executed.
    #[cfg_attr(not(unix), allow(dead_code))]
    pub(crate) fn names_on_path(path: &std::ffi::OsStr, from_path: bool) -> Vec<String> {
        let dirs: Vec<PathBuf> = std::env::split_paths(path).collect();
        let self_exe = crate::platform::frontend_executable().ok();
        let wanted: &dyn Fn(&str) -> bool = if from_path {
            &kache_shims::is_cc_compiler_name
        } else {
            &farm::is_versioned_driver
        };
        extra_compiler_names(
            &dirs,
            self_exe.as_deref(),
            wanted,
            &|candidate| super::is_executable(candidate),
            &|path| std::fs::canonicalize(path).ok(),
            &|dir| farm::has_marker(dir),
        )
    }

    /// Where the compiler shims stand for this process's PATH, checking the
    /// default and system farms for one that is broken or not on PATH.
    pub(crate) fn live_shim_status() -> kache_shims::Status {
        let path = std::env::var_os("PATH").unwrap_or_default();
        let dirs: Vec<PathBuf> = std::env::split_paths(&path).collect();
        let self_exe = crate::platform::frontend_executable().ok();
        let known: Vec<PathBuf> = default_shim_dir()
            .into_iter()
            .chain([farm::system_dir()])
            .collect();
        farm::status(&dirs, self_exe.as_deref(), &known, &kache_shims::RealFs)
    }

    /// Rewrite a shim invocation into the wrapper-mode argv kache already
    /// understands: the resolved real compiler followed by the original
    /// arguments. `None` when this is not a shim invocation.
    pub(crate) fn wrapper_args(argv: &[String]) -> Option<Result<Vec<String>, String>> {
        wrapper_args_for(
            argv,
            &super::InvocationEnv::capture(),
            crate::platform::frontend_executable().ok().as_deref(),
        )
    }

    #[cfg(unix)]
    fn clang_cl_aliases_clang_shim(
        arg0: &str,
        env: &super::InvocationEnv,
        executable: Option<&Path>,
    ) -> bool {
        let target = env.resolve_program(Path::new(arg0)).and_then(|alias| {
            let link = std::fs::read_link(&alias).ok()?;
            Some(alias.parent()?.join(link))
        });
        let Some(target) = target else {
            return false;
        };
        let self_real = executable.and_then(|path| path.canonicalize().ok());
        target.file_name() == Some("clang".as_ref())
            && farm::resolves_to_kache(&target, self_real.as_deref(), &|path| {
                path.canonicalize().ok()
            })
    }

    pub(crate) fn wrapper_args_for(
        argv: &[String],
        env: &super::InvocationEnv,
        executable: Option<&Path>,
    ) -> Option<Result<Vec<String>, String>> {
        let arg0 = argv.first()?;
        if !invoked_as_compiler_for(arg0, env) {
            return None;
        }
        let launcher_driver = kache_shims::compiler_launcher_driver(arg0);
        let name = launcher_driver.or_else(|| super::command_basename(arg0))?;
        // An alias to the clang shim selects the clang toolchain even when a
        // separate clang-cl is on PATH. Resolve clang and keep the alias mode.
        #[cfg(unix)]
        let clang_cl_alias = name == "clang-cl"
            && launcher_driver.is_none()
            && clang_cl_aliases_clang_shim(arg0, env, executable);
        #[cfg(not(unix))]
        let clang_cl_alias = false;
        let compiler_name = if clang_cl_alias { "clang" } else { name };
        let paths = env.var_os("PATH").unwrap_or_default();
        let paths = std::env::split_paths(&paths)
            .filter_map(|path| env.resolve(&path))
            .collect::<Vec<_>>();
        let real = if super::rustdoc::RustdocCompiler::recognizes(argv) {
            match real_tool_for(name, env, executable) {
                Ok(real) => real,
                Err(error) => return Some(Err(error)),
            }
        } else {
            resolve_real_compiler_on(compiler_name, &paths, executable)
        };
        let Some(real) = real else {
            let message = match launcher_driver {
                Some("cl") => {
                    "`kache-cl` found no real `cl` compiler on PATH. Open a Visual Studio \
                    Developer Command Prompt or run its environment setup script, then retry."
                        .to_owned()
                }
                Some(_) => {
                    "`kache-clang-cl` found no real `clang-cl` compiler on PATH. Install LLVM \
                    and add its bin directory to PATH, then retry."
                        .to_owned()
                }
                None => format!(
                    "kache was invoked through a compiler shim named `{name}`, but no real `{compiler_name}` \
                     was found on PATH behind it. Every `{compiler_name}` on PATH resolves to kache itself, \
                     so there is nothing to run. Check that the real toolchain is still on PATH \
                     after the shim directory."
                ),
            };
            return Some(Err(message));
        };
        let Some(real) = real.to_str() else {
            return Some(Err(format!(
                "the real `{name}` behind the shim has a non-UTF-8 path and cannot be wrapped \
                 safely"
            )));
        };
        let mut rewritten = Vec::with_capacity(argv.len());
        rewritten.push(real.to_string());
        if clang_cl_alias
            && !argv[1..]
                .iter()
                .take_while(|arg| arg.as_str() != "--")
                .any(|arg| arg.starts_with("--driver-mode="))
        {
            rewritten.push("--driver-mode=cl".to_string());
        }
        rewritten.extend_from_slice(&argv[1..]);
        Some(Ok(rewritten))
    }
}

#[cfg(test)]
mod shim_tests {
    use super::shim::*;
    use std::path::{Path, PathBuf};

    #[cfg(unix)]
    #[test]
    fn only_mise_compiler_shims_hide_marked_farms_from_the_child_path() {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path();
        std::fs::create_dir(cwd.join("farm")).unwrap();
        std::fs::write(cwd.join("farm/.kache-shims"), "").unwrap();
        std::fs::write(cwd.join("mise"), "").unwrap();
        std::fs::write(cwd.join("gcc"), "").unwrap();
        for name in ["clang", "cargo"] {
            std::os::unix::fs::symlink("mise", cwd.join(name)).unwrap();
        }
        for (program, expected) in [
            ("clang", "extras::bin"),
            ("cargo", "extras:farm::bin"),
            ("gcc", "extras:farm::bin"),
        ] {
            let mut env = super::InvocationEnv::from_parts(
                [("PATH", "extras:farm::bin")],
                Some(cwd.into()),
                None,
                cwd.into(),
            );
            prepare_mise_path(cwd.join(program).to_str().unwrap(), &mut env);
            assert_eq!(env.var("PATH").unwrap(), expected, "{program}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn default_rust_tool_paths_reject_the_current_engine_alias() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let current = std::env::current_exe().unwrap();
        let frontend = root.join("separate-frontend");
        std::fs::write(&frontend, "frontend identity fixture").unwrap();
        let fallback = root.join("fallback");
        std::fs::create_dir(&fallback).unwrap();
        let path = std::env::join_paths([&root, &fallback]).unwrap();
        let env = super::InvocationEnv::from_parts(
            [("PATH", path)],
            Some(root.clone()),
            None,
            root.clone(),
        );
        for name in ["cargo", "rustdoc"] {
            // Only inspect this link. Executing it would run the test binary
            // as a tool, which is exactly the invalid selection being rejected.
            std::os::unix::fs::symlink(&current, root.join(name)).unwrap();
            use std::os::unix::fs::PermissionsExt;
            let other = fallback.join(name);
            std::fs::write(&other, "fallback tool fixture").unwrap();
            std::fs::set_permissions(&other, std::fs::Permissions::from_mode(0o755)).unwrap();
            let error = real_tool_for(name, &env, Some(&frontend)).unwrap_err();
            assert!(error.contains("points back"), "{error}");
            assert!(error.contains(real_tool_override(name).unwrap()), "{error}");
            std::fs::remove_file(root.join(name)).unwrap();
            std::fs::remove_file(other).unwrap();
            assert_eq!(real_tool_for(name, &env, Some(&frontend)).unwrap(), None);
        }
    }

    #[test]
    fn rust_tool_overrides_use_the_snapshot_and_reject_shims_without_falling_back() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let toolchain = root.join("real tools");
        let shims = root.join("shims");
        std::fs::create_dir(&toolchain).unwrap();
        std::fs::create_dir(&shims).unwrap();
        kache_shims::farm::write_marker(&shims).unwrap();
        let tool = |dir: &Path, name: &str| {
            let path = dir.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
            std::fs::write(&path, "first-party tool fixture").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
            path
        };
        let path = std::env::join_paths([&shims, &toolchain]).unwrap();
        let routed_cargo = tool(&toolchain, "routed-cargo");
        for name in ["cargo", "rustdoc"] {
            let real = tool(&toolchain, name);
            let shim = tool(&shims, name);
            let override_key = real_tool_override(name).unwrap();
            let snapshot = |selected: Option<&Path>| {
                let mut vars: Vec<(std::ffi::OsString, std::ffi::OsString)> =
                    vec![("PATH".into(), path.clone())];
                if let Some(selected) = selected {
                    vars.push((override_key.into(), selected.as_os_str().to_owned()));
                }
                super::InvocationEnv::from_parts(vars, Some(root.clone()), None, root.clone())
            };
            assert_eq!(
                real_tool_for(name, &snapshot(None), None).unwrap(),
                Some(real.clone())
            );
            assert_eq!(
                real_tool_for(name, &snapshot(Some(&real)), None).unwrap(),
                Some(real.clone())
            );
            let mut routed = snapshot(None);
            routed.set("KACHE_BLAZE_ROUTED", "1");
            routed.set("CARGO", shims.join("cargo"));
            routed.set("KACHE_BLAZE_CARGO_SHIM", shims.join("cargo"));
            routed.set("KACHE_BLAZE_REAL_CARGO", routed_cargo.as_os_str());
            assert_eq!(
                real_tool_for(name, &routed, None).unwrap(),
                Some(if name == "cargo" {
                    routed_cargo.clone()
                } else {
                    real.clone()
                })
            );
            routed.set(override_key, real.as_os_str());
            assert_eq!(
                real_tool_for(name, &routed, None).unwrap(),
                Some(real.clone())
            );
            let relative_path = super::InvocationEnv::from_parts(
                [("PATH", "real tools"), (override_key, name)],
                Some(root.clone()),
                None,
                root.clone(),
            );
            assert_eq!(
                real_tool_for(name, &relative_path, None).unwrap(),
                Some(real.clone())
            );
            assert!(
                real_tool_for(name, &snapshot(Some(&shim)), None)
                    .unwrap_err()
                    .contains(override_key)
            );
            assert!(
                real_tool_for(name, &snapshot(Some(&root.join("missing"))), None)
                    .unwrap_err()
                    .contains("cannot resolve")
            );
            assert!(
                real_tool_for(name, &snapshot(Some(&real)), Some(&real))
                    .unwrap_err()
                    .contains("points back")
            );
            // Cargo/rustdoc proxies inspect their invoked basename. Keep the
            // symlink path instead of replacing it with the shared proxy binary.
            #[cfg(unix)]
            {
                let proxy = toolchain.join(format!("proxy-for-{name}"));
                std::fs::rename(&real, &proxy).unwrap();
                std::os::unix::fs::symlink(&proxy, &real).unwrap();
                assert_eq!(
                    real_tool_for(name, &snapshot(Some(&real)), None).unwrap(),
                    Some(real.clone())
                );
                assert_eq!(
                    real_tool_for(name, &snapshot(None), None).unwrap(),
                    Some(real.clone())
                );
            }
            if name == "rustdoc" {
                let env = snapshot(Some(&real));
                for alias in ["rustdoc", "rustdoc.exe", "RUSTDOC.EXE"] {
                    let argv = vec![alias.to_string(), "--version".to_string()];
                    let rewritten = wrapper_args_for(&argv, &env, None).unwrap().unwrap();
                    assert_eq!(rewritten, [real.to_str().unwrap(), "--version"]);
                }
            }
        }
        assert_eq!(real_tool_override("cc"), None);
        assert_eq!(real_tool_override("CARGO.EXE"), Some("KACHE_REAL_CARGO"));
        assert_eq!(real_tool_override("rustdoc"), Some("KACHE_REAL_RUSTDOC"));
    }

    #[cfg(unix)]
    #[test]
    fn clang_cl_alias_to_clang_shim_keeps_cl_mode() {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().canonicalize().unwrap();
        let farm = cwd.join("farm");
        let tools = cwd.join("tools");
        for dir in [&farm, &tools] {
            std::fs::create_dir(dir).unwrap();
        }
        kache_shims::farm::write_marker(&farm).unwrap();
        let kache = cwd.join("kache");
        kache_fs::testutil::write_executable(&kache, "#!/bin/sh\nexit 1\n");
        let clang = tools.join("clang");
        kache_fs::testutil::write_executable(&clang, "#!/bin/sh\nexit 0\n");
        symlink(&kache, farm.join("clang")).unwrap();

        let alias = cwd.join("clang-cl");
        symlink("farm/clang", &alias).unwrap();
        let env = super::InvocationEnv::from_parts(
            [("PATH", ".:farm:tools")],
            Some(cwd.clone()),
            None,
            cwd,
        );
        for name in [alias.to_str().unwrap(), "./clang-cl", "clang-cl"] {
            let argv = [name.to_string(), "/c".to_string(), "unit.c".to_string()];
            let got = wrapper_args_for(&argv, &env, Some(&kache))
                .unwrap()
                .unwrap();
            assert_eq!(
                got,
                [clang.to_str().unwrap(), "--driver-mode=cl", "/c", "unit.c"]
            );
        }

        for (args, expected) in [
            (
                vec!["--driver-mode=gcc", "-c", "unit.c"],
                vec!["--driver-mode=gcc", "-c", "unit.c"],
            ),
            (
                vec!["/c", "--", "--driver-mode=gcc"],
                vec!["--driver-mode=cl", "/c", "--", "--driver-mode=gcc"],
            ),
        ] {
            let argv = std::iter::once("clang-cl")
                .chain(args)
                .map(str::to_string)
                .collect::<Vec<_>>();
            let got = wrapper_args_for(&argv, &env, Some(&kache))
                .unwrap()
                .unwrap();
            assert_eq!(got[0], clang.to_str().unwrap());
            assert_eq!(&got[1..], expected);
        }

        let clang_cl = tools.join("clang-cl");
        kache_fs::testutil::write_executable(&clang_cl, "#!/bin/sh\nexit 0\n");
        let argv = [
            "clang-cl".to_string(),
            "/c".to_string(),
            "unit.c".to_string(),
        ];
        let got = wrapper_args_for(&argv, &env, Some(&kache))
            .unwrap()
            .unwrap();
        assert_eq!(
            got[0],
            clang.to_str().unwrap(),
            "follow the alias's toolchain"
        );

        let launcher = alias.with_file_name("kache-clang-cl");
        symlink("farm/clang", &launcher).unwrap();
        let launcher_args = [launcher.to_str().unwrap().to_string(), "/c".to_string()];
        let got = wrapper_args_for(&launcher_args, &env, Some(&kache))
            .unwrap()
            .unwrap();
        assert_eq!(got, [clang_cl.to_str().unwrap(), "/c"]);

        std::fs::remove_file(&alias).unwrap();
        symlink(&clang, &alias).unwrap();
        let got = wrapper_args_for(&argv, &env, Some(&kache))
            .unwrap()
            .unwrap();
        assert_eq!(Path::new(&got[0]), alias);
        assert_eq!(&got[1..], ["/c", "unit.c"]);

        std::fs::remove_file(&alias).unwrap();
        symlink(&kache, &alias).unwrap();
        let got = wrapper_args_for(&argv, &env, Some(&kache))
            .unwrap()
            .unwrap();
        assert_eq!(got, [clang_cl.to_str().unwrap(), "/c", "unit.c"]);
    }

    #[test]
    fn native_launchers_resolve_the_selected_driver_in_the_clients_path() {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().canonicalize().unwrap();
        let marked = cwd.join("marked shims");
        let toolchain = cwd.join("real toolchain");
        std::fs::create_dir(&marked).unwrap();
        std::fs::create_dir(&toolchain).unwrap();
        kache_shims::farm::write_marker(&marked).unwrap();
        let paths =
            std::env::join_paths([Path::new("marked shims"), Path::new("real toolchain")]).unwrap();
        let env = super::InvocationEnv::from_parts(
            [("PATH", paths)],
            Some(cwd.clone()),
            None,
            cwd.clone(),
        );
        for (launcher, driver) in [("kache-clang-cl", "clang-cl"), ("kache-cl", "cl")] {
            let filename = format!("{driver}{}", std::env::consts::EXE_SUFFIX);
            let real = toolchain.join(&filename);
            for path in [marked.join(&filename), real.clone()] {
                std::fs::write(&path, b"compiler fixture").unwrap();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
                        .unwrap();
                }
            }
            // A same-named program is a trap: the launcher must drop its prefix.
            std::fs::copy(&real, toolchain.join(launcher)).unwrap();
            let argv = vec![
                launcher.to_owned(),
                "/c".to_owned(),
                "source with spaces.c".to_owned(),
                "--help".to_owned(),
            ];
            let rewritten = wrapper_args_for(&argv, &env, None).unwrap().unwrap();
            assert_eq!(rewritten[0], real.to_str().unwrap());
            assert_eq!(&rewritten[1..], &argv[1..]);
            assert_eq!(
                super::is_passthrough_compiler_invocation_for(&rewritten, &env),
                driver == "cl" && !cfg!(windows)
            );
            std::fs::remove_file(&real).unwrap();
            let error = wrapper_args_for(&argv, &env, None).unwrap().unwrap_err();
            assert!(error.contains(&format!("no real `{driver}`")), "{error}");
            assert!(error.contains(launcher), "{error}");
            assert!(
                error.contains(if driver == "cl" {
                    "Visual Studio Developer Command Prompt"
                } else {
                    "Install LLVM"
                }),
                "{error}"
            );
            assert!(!error.contains("Every"), "{error}");
        }
    }

    #[test]
    fn windows_driver_resolution_skips_another_installs_native_launcher() {
        for (driver, launcher) in [("clang-cl", "kache-clang-cl.exe"), ("cl", "kache-cl.exe")] {
            let dirs = [PathBuf::from("other shims"), PathBuf::from("toolchain")];
            let found = resolve_real_compiler_with_extensions(
                driver,
                &dirs,
                None,
                &[".exe"],
                &|_| true,
                &|path| {
                    Some(if path.starts_with("other shims") {
                        Path::new("other install").join(launcher)
                    } else {
                        path.to_owned()
                    })
                },
                &|_| false,
            );
            assert_eq!(
                found,
                Some(Path::new("toolchain").join(format!("{driver}.exe")))
            );
        }
    }

    #[test]
    fn compiler_shaped_argv0_is_recognized_but_kache_itself_is_not() {
        for name in [
            "cc",
            "gcc",
            "g++",
            "clang++",
            "/usr/local/bin/gcc",
            "rustdoc",
            "/usr/bin/rustdoc",
            "rustdoc.exe",
        ] {
            assert!(invoked_as_compiler(name), "{name} should look like a shim");
        }
        // Versioned and target-prefixed shims work without a second list.
        assert!(invoked_as_compiler("x86_64-linux-gnu-gcc"));
        assert!(invoked_as_compiler("gcc-13"));
        // kache invoked normally, and companion tools, must NOT be shims:
        // treating `kache` as a compiler would recurse, and `gcc-ar` is not a
        // compiler at all.
        assert!(!invoked_as_compiler("kache"));
        assert!(!invoked_as_compiler("/usr/local/bin/kache"));
        assert!(!invoked_as_compiler("gcc-ar"));
    }

    /// kache run as itself is never sent to the C-family probe: the probe
    /// would start kache with `-E` and write a memo for every new working
    /// directory and environment. A stand-in that answers the probe as GCC
    /// shows the probe would run for any other unknown name.
    #[cfg(unix)]
    #[test]
    fn kache_by_its_own_name_is_never_probed_as_a_compiler() {
        let root = tempfile::tempdir().unwrap();
        let bin = root.path().join("bin");
        let runs = root.path().join("runs");
        std::fs::create_dir(&bin).unwrap();
        for name in ["kache", "kache-engine", "local-driver"] {
            kache_fs::testutil::write_executable(
                &bin.join(name),
                format!(
                    "#!/bin/sh\nprintf '{name} ' >> '{}'\nprintf '%s\\n' KACHE_PROBE_GNU\n",
                    runs.display()
                ),
            );
        }
        let mut env = super::InvocationEnv::from_parts(
            [("PATH", "bin")],
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        );
        env.set("KACHE_CACHE_DIR", root.path().join("cache"));
        let kache = bin.join("kache");
        for arg0 in ["kache", "kache-engine", kache.to_str().unwrap()] {
            let argv = [arg0.to_string(), "--help".to_string()];
            assert!(wrapper_args_for(&argv, &env, None).is_none(), "{arg0}");
        }
        assert!(
            !runs.exists(),
            "probed {:?}",
            std::fs::read_to_string(&runs)
        );

        let argv = ["local-driver".to_string(), "-c".to_string()];
        assert!(wrapper_args_for(&argv, &env, None).is_some());
        assert_eq!(std::fs::read_to_string(&runs).unwrap(), "local-driver ");
    }

    #[test]
    fn kache_is_known_by_name_with_or_without_a_path_or_exe() {
        for arg0 in [
            "kache",
            "kache-engine",
            "/usr/local/bin/kache",
            r"C:\tools\KACHE.EXE",
            "Kache-Engine.exe",
        ] {
            assert!(names_kache(arg0), "{arg0}");
        }
        for arg0 in [
            "gcc",
            "kache-cc",
            "kache-cl",
            "kache-clang-cl.exe",
            "/opt/kache/bin/cc",
            "kachex",
        ] {
            assert!(!names_kache(arg0), "{arg0}");
        }
    }

    /// The shim must be skipped by RESOLVED IDENTITY, not by directory: that
    /// is what survives several shim dirs, relative PATH entries, and a
    /// symlinked PATH entry, each of which would otherwise re-select the shim
    /// and recurse forever.
    #[test]
    fn resolve_skips_every_path_entry_that_is_kache_itself() {
        let kache = PathBuf::from("/opt/kache/bin/kache");
        let shim_a = PathBuf::from("/shims-a");
        let shim_b = PathBuf::from("/shims-b");
        let real = PathBuf::from("/usr/bin");

        // Both shim dirs hold a `cc` that resolves to the kache binary.
        let resolve = |path: &Path| -> Option<PathBuf> {
            if path.starts_with("/shims-a") || path.starts_with("/shims-b") {
                Some(kache.clone())
            } else {
                Some(path.to_path_buf())
            }
        };
        let exists = |candidate: &Path| candidate.extension().is_none();

        let found = resolve_real_compiler(
            "cc",
            &[shim_a, shim_b, real],
            Some(&kache),
            &exists,
            &resolve,
            &|_| false,
        );
        assert_eq!(found, Some(PathBuf::from("/usr/bin/cc")));
    }

    #[test]
    fn resolve_returns_none_when_only_shims_are_on_path() {
        let kache = PathBuf::from("/opt/kache/bin/kache");
        let found = resolve_real_compiler(
            "cc",
            &[PathBuf::from("/shims")],
            Some(&kache),
            &|candidate| candidate.extension().is_none(),
            &|_| Some(kache.clone()),
            &|_| false,
        );
        assert_eq!(found, None, "must report no real compiler, not recurse");
    }

    /// A non-executable file with the right name must not be selected as the
    /// compiler; PATH lookup semantics, and picking one would fail the build
    /// with a confusing exec error.
    #[test]
    fn resolve_skips_non_executable_candidates() {
        let kache = PathBuf::from("/opt/kache/bin/kache");
        let found = resolve_real_compiler(
            "cc",
            &[PathBuf::from("/not-exec"), PathBuf::from("/usr/bin")],
            Some(&kache),
            &|path: &Path| path.starts_with("/usr/bin") && path.extension().is_none(),
            &|path: &Path| Some(path.to_path_buf()),
            &|_| false,
        );
        assert_eq!(found, Some(PathBuf::from("/usr/bin/cc")));
    }

    /// Resolution with nothing named `kache` and no marker, so only the
    /// identity rule can skip the first entry.
    #[test]
    fn resolve_skips_this_binary_even_when_it_is_not_named_kache() {
        let me = PathBuf::from("/opt/dev/bin/kache-dev");
        let resolve = |path: &Path| -> Option<PathBuf> {
            if path.starts_with("/shims") {
                Some(me.clone())
            } else {
                Some(path.to_path_buf())
            }
        };
        let found = resolve_real_compiler(
            "cc",
            &[PathBuf::from("/shims"), PathBuf::from("/usr/bin")],
            Some(&me),
            &|candidate| candidate.extension().is_none(),
            &resolve,
            &|_| false,
        );
        assert_eq!(found, Some(PathBuf::from("/usr/bin/cc")));
    }

    /// Two kache installs on one PATH: the other install's shim resolves to a
    /// different binary, so identity alone would pick it and the two would run
    /// each other forever. Its `kache` file name is what skips it.
    #[test]
    fn resolve_skips_the_shim_of_another_kache_install() {
        let me = PathBuf::from("/home/me/.cargo/bin/kache-dev");
        for other in ["/usr/bin/kache", "C:/kache/kache.exe", "C:/Kache/KACHE.EXE"] {
            let resolve = |path: &Path| -> Option<PathBuf> {
                if path.starts_with("/usr/lib/kache") {
                    Some(PathBuf::from(other))
                } else {
                    Some(path.to_path_buf())
                }
            };
            let found = resolve_real_compiler(
                "cc",
                &[PathBuf::from("/usr/lib/kache"), PathBuf::from("/usr/bin")],
                Some(&me),
                &|candidate| candidate.extension().is_none(),
                &resolve,
                &|_| false,
            );
            assert_eq!(found, Some(PathBuf::from("/usr/bin/cc")), "{other}");
        }
    }

    /// The name rule must not need to know this binary's own path.
    #[test]
    fn resolve_skips_another_kache_without_knowing_its_own_path() {
        let resolve = |path: &Path| -> Option<PathBuf> {
            if path.starts_with("/usr/lib/kache") {
                Some(PathBuf::from("/usr/bin/kache"))
            } else {
                Some(path.to_path_buf())
            }
        };
        let found = resolve_real_compiler(
            "cc",
            &[PathBuf::from("/usr/lib/kache"), PathBuf::from("/usr/bin")],
            None,
            &|candidate| candidate.extension().is_none(),
            &resolve,
            &|_| false,
        );
        assert_eq!(found, Some(PathBuf::from("/usr/bin/cc")));
    }

    /// A shim that is a copy of kache under the compiler's name (the Windows
    /// setup) resolves to itself, so neither identity nor name can tell it
    /// from a compiler. The directory marker does.
    #[test]
    fn resolve_skips_every_entry_in_a_marked_directory() {
        let me = PathBuf::from("/opt/dev/bin/kache-dev");
        let dirs = [PathBuf::from("/copies"), PathBuf::from("/usr/bin")];
        let identity = |path: &Path| Some(path.to_path_buf());
        let marked = |dir: &Path| dir == Path::new("/copies");

        let found = resolve_real_compiler(
            "cc",
            &dirs,
            Some(&me),
            &|candidate| candidate.extension().is_none(),
            &identity,
            &marked,
        );
        assert_eq!(found, Some(PathBuf::from("/usr/bin/cc")));

        let unmarked = resolve_real_compiler(
            "cc",
            &dirs,
            Some(&me),
            &|candidate| candidate.extension().is_none(),
            &identity,
            &|_| false,
        );
        assert_eq!(
            unmarked,
            Some(PathBuf::from("/copies/cc")),
            "without the marker the copy is indistinguishable from a compiler"
        );
    }

    /// Candidate file names: the bare name first, then one per extension.
    /// This is the `.exe` fallback a Windows PATH scan needs, where
    /// toolchains ship `cargo.exe` instead of `cargo`.
    #[test]
    fn candidate_names_try_bare_first_then_suffixed() {
        let dir = Path::new("/tools");
        assert_eq!(
            candidate_names(dir, "cargo", &[".exe"]),
            vec![
                PathBuf::from("/tools/cargo"),
                PathBuf::from("/tools/cargo.exe")
            ]
        );
        assert_eq!(
            candidate_names(dir, "cargo", &[]),
            vec![PathBuf::from("/tools/cargo")]
        );
    }

    /// An empty extension and an extension the name already carries add no
    /// candidate: no second `cargo` probe, no `cargo.exe.exe`.
    #[test]
    fn candidate_names_skip_empty_and_duplicate_extensions() {
        let dir = Path::new("/tools");
        assert_eq!(
            candidate_names(dir, "cargo", &["", ".exe"]),
            vec![
                PathBuf::from("/tools/cargo"),
                PathBuf::from("/tools/cargo.exe")
            ]
        );
        assert_eq!(
            candidate_names(dir, "cargo.exe", &["", ".exe"]),
            vec![PathBuf::from("/tools/cargo.exe")]
        );
    }

    /// The duplicate-extension check is case-insensitive: `GO.EXE` with
    /// `.EXE` configured adds no `GO.EXE.exe`.
    #[test]
    fn candidate_names_suffix_match_is_case_insensitive() {
        assert_eq!(
            candidate_names(Path::new("/tools"), "GO.EXE", &[".EXE"]),
            vec![PathBuf::from("/tools/GO.EXE")]
        );
    }

    #[test]
    fn windows_resolution_checks_the_exe_before_its_bare_sibling() {
        let dirs = [PathBuf::from("first"), PathBuf::from("later")];
        let found = resolve_real_compiler_with_extensions(
            "cargo",
            &dirs,
            None,
            &[".exe"],
            &|_| true,
            &|path| Some(path.to_path_buf()),
            &|_| false,
        );
        assert_eq!(found, Some(PathBuf::from("first/cargo.exe")));
    }

    #[test]
    fn windows_resolution_keeps_directory_order_and_bare_fallback() {
        let dirs = [PathBuf::from("first"), PathBuf::from("later")];
        let exists =
            |path: &Path| path == Path::new("first/cargo") || path == Path::new("later/cargo.exe");
        let found = resolve_real_compiler_with_extensions(
            "cargo",
            &dirs,
            None,
            &[".exe"],
            &exists,
            &|path| Some(path.to_path_buf()),
            &|_| false,
        );
        assert_eq!(found, Some(PathBuf::from("first/cargo")));
    }

    #[test]
    fn windows_resolution_never_returns_the_bare_sibling_of_a_rejected_exe() {
        let me = PathBuf::from("install/kache-dev.exe");
        let dirs = [PathBuf::from("shim"), PathBuf::from("real")];
        for other in [
            me.as_path(),
            Path::new("other/kache.exe"),
            Path::new("other/KACHE.EXE"),
        ] {
            let resolve = |path: &Path| {
                Some(if path == Path::new("shim/cargo.exe") {
                    other.to_path_buf()
                } else {
                    path.to_path_buf()
                })
            };
            let found = resolve_real_compiler_with_extensions(
                "cargo",
                &dirs,
                Some(&me),
                &[".exe"],
                &|_| true,
                &resolve,
                &|_| false,
            );
            assert_eq!(found, Some(PathBuf::from("real/cargo.exe")), "{other:?}");
        }
    }

    #[test]
    fn windows_resolution_skips_marked_copies_and_reports_no_real_compiler() {
        let dirs = [PathBuf::from("copies"), PathBuf::from("real")];
        let marked = |dir: &Path| dir == Path::new("copies");
        let identity = |path: &Path| Some(path.to_path_buf());
        let found = resolve_real_compiler_with_extensions(
            "cargo",
            &dirs,
            None,
            &[".exe"],
            &|_| true,
            &identity,
            &marked,
        );
        assert_eq!(found, Some(PathBuf::from("real/cargo.exe")));
        let none = resolve_real_compiler_with_extensions(
            "cargo",
            &dirs[..1],
            None,
            &[".exe"],
            &|_| true,
            &identity,
            &marked,
        );
        assert_eq!(none, None);
    }

    #[test]
    fn windows_resolution_does_not_try_batch_scripts_or_double_exe_suffixes() {
        let dirs = [PathBuf::from("tools")];
        let none = resolve_real_compiler_with_extensions(
            "cargo",
            &dirs,
            None,
            &[".exe"],
            &|path| path == Path::new("tools/cargo.bat") || path == Path::new("tools/cargo.cmd"),
            &|path| Some(path.to_path_buf()),
            &|_| false,
        );
        assert_eq!(none, None);
        let found = resolve_real_compiler_with_extensions(
            "cargo.EXE",
            &dirs,
            None,
            &[".exe"],
            &|path| path == Path::new("tools/cargo.EXE"),
            &|path| Some(path.to_path_buf()),
            &|_| false,
        );
        assert_eq!(found, Some(PathBuf::from("tools/cargo.EXE")));
    }

    #[test]
    fn unix_resolution_does_not_use_a_windows_exe_candidate() {
        let dirs = [PathBuf::from("tools")];
        let none = resolve_real_compiler_with_extensions(
            "cargo",
            &dirs,
            None,
            &[],
            &|path| path == Path::new("tools/cargo.exe"),
            &|path| Some(path.to_path_buf()),
            &|_| false,
        );
        assert_eq!(none, None);
    }

    /// Both policies run on every platform, including Linux mutation CI.
    #[test]
    fn executable_suffix_policy_uses_only_exe_on_windows() {
        assert_eq!(executable_extensions(true), &[".exe"]);
        assert!(executable_extensions(false).is_empty());
    }

    #[cfg(unix)]
    fn write_executable(path: &Path, contents: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    /// Two kache installs, each with its own shim farm on PATH, against the
    /// real filesystem. Before the fix install A resolved to B's shim and B
    /// resolved back to A's, and each ran the other.
    #[cfg(unix)]
    #[test]
    fn two_installs_on_path_both_reach_the_real_compiler() {
        let root = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(root.path()).unwrap();
        let kache_a = root.join("install-a/bin/kache");
        let kache_b = root.join("install-b/lib/kache");
        write_executable(&kache_a, "#!/bin/sh\nexit 1\n");
        write_executable(&kache_b, "#!/bin/sh\nexit 1\n");
        let shims_a = root.join("shims-a");
        let shims_b = root.join("shims-b");
        std::fs::create_dir_all(&shims_a).unwrap();
        std::fs::create_dir_all(&shims_b).unwrap();
        std::os::unix::fs::symlink(&kache_a, shims_a.join("cc")).unwrap();
        std::os::unix::fs::symlink(&kache_b, shims_b.join("cc")).unwrap();
        let real = root.join("real/cc");
        write_executable(&real, "#!/bin/sh\nexit 0\n");

        let path = [shims_a.clone(), shims_b.clone(), root.join("real")];
        for (me, other) in [(&kache_a, &shims_b), (&kache_b, &shims_a)] {
            let found = resolve_real_compiler_on("cc", &path, Some(me));
            assert_eq!(
                found.as_deref(),
                Some(real.as_path()),
                "{} must skip {} and reach the real compiler",
                me.display(),
                other.display()
            );
        }
    }

    /// The same situation when the other farm holds copies rather than
    /// symlinks. Only its marker identifies it.
    #[cfg(unix)]
    #[test]
    fn a_marked_farm_of_copies_is_skipped_on_the_real_filesystem() {
        let root = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(root.path()).unwrap();
        let me = root.join("install-a/bin/kache");
        write_executable(&me, "#!/bin/sh\nexit 1\n");
        let copies = root.join("copies");
        write_executable(&copies.join("cc"), "#!/bin/sh\nexit 1\n");
        let real = root.join("real/cc");
        write_executable(&real, "#!/bin/sh\nexit 0\n");
        let path = [copies.clone(), root.join("real")];

        assert_eq!(
            resolve_real_compiler_on("cc", &path, Some(&me)).as_deref(),
            Some(copies.join("cc").as_path()),
            "an unmarked copy looks like a compiler"
        );
        kache_shims::farm::write_marker(&copies).unwrap();
        assert_eq!(
            resolve_real_compiler_on("cc", &path, Some(&me)).as_deref(),
            Some(real.as_path())
        );
    }

    /// `--from-path` must not list shims: this install's own, another
    /// install's found by its `kache` target, or anything in a marked farm.
    #[cfg(unix)]
    #[test]
    fn extra_names_skip_marked_dirs_and_other_installs() {
        let root = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(root.path()).unwrap();
        let me = root.join("mine/kache-dev");
        write_executable(&me, "#!/bin/sh\nexit 1\n");
        let other_kache = root.join("other/kache");
        write_executable(&other_kache, "#!/bin/sh\nexit 1\n");

        let own = root.join("own-shims");
        std::fs::create_dir_all(&own).unwrap();
        std::os::unix::fs::symlink(&me, own.join("gcc-12")).unwrap();
        let other = root.join("other-shims");
        std::fs::create_dir_all(&other).unwrap();
        std::os::unix::fs::symlink(&other_kache, other.join("gcc-13")).unwrap();
        let marked = root.join("marked");
        write_executable(&marked.join("gcc-14"), "#!/bin/sh\nexit 1\n");
        kache_shims::farm::write_marker(&marked).unwrap();
        let real = root.join("real");
        write_executable(&real.join("gcc-15"), "#!/bin/sh\nexit 0\n");

        let names = extra_compiler_names(
            &[own, other, marked, real],
            Some(&me),
            &kache_shims::is_cc_compiler_name,
            &|candidate| super::is_executable(candidate),
            &|path| std::fs::canonicalize(path).ok(),
            &|dir| kache_shims::farm::has_marker(dir),
        );
        assert_eq!(names, vec!["gcc-15".to_string()]);
    }

    /// Runs one fixture below alone in a child test process. The fixtures put
    /// a `cc` that is this test binary first on PATH, so any test in the same
    /// process that spawns `cc` meanwhile would run the test harness instead.
    #[cfg(unix)]
    fn run_path_fixture(name: &str) {
        // The child inherits the environment, so take it while no config
        // test has swapped `KACHE_CONFIG`.
        let _lock = crate::config::tests::config_path_lock();
        let fixture = format!("compiler::shim_tests::{name}");
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", &fixture, "--test-threads=1"])
            .output()
            .expect("spawn PATH fixture");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{fixture} did not pass:\nstdout:\n{stdout}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    /// Drives the LIVE wiring against a real PATH, not the injected core.
    ///
    /// The tests above inject their own PATH list and resolver, so they leave
    /// the half that reads the process's actual PATH and `current_exe`
    /// unproven: a `wrapper_args` that always returned `None` would silently
    /// stop treating anything as a shim — the whole feature off — and still
    /// pass them.
    #[cfg(unix)]
    #[test]
    fn live_resolution_finds_the_real_compiler_behind_a_real_shim() {
        run_path_fixture("live_resolution_behind_a_real_shim_fixture");
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "run in a child process by live_resolution_finds_the_real_compiler_behind_a_real_shim"]
    fn live_resolution_behind_a_real_shim_fixture() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let shim_dir = dir.path().join("shims");
        let real_dir = dir.path().join("real");
        std::fs::create_dir_all(&shim_dir).unwrap();
        std::fs::create_dir_all(&real_dir).unwrap();

        // A real `cc` that is a genuine executable...
        let real_cc = real_dir.join("cc");
        std::fs::write(&real_cc, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&real_cc, std::fs::Permissions::from_mode(0o755)).unwrap();
        // ...shadowed on PATH by a `cc` symlink to this binary, exactly as
        // `kache install-shims` creates.
        let exe = std::env::current_exe().unwrap();
        std::os::unix::fs::symlink(&exe, shim_dir.join("cc")).unwrap();

        // SAFETY: this fixture runs alone in its own process.
        unsafe {
            std::env::set_var(
                "PATH",
                format!("{}:{}", shim_dir.display(), real_dir.display()),
            )
        };

        let found = resolve_real_compiler_from_env("cc").expect("the real cc must be found");
        assert_eq!(
            std::fs::canonicalize(&found).unwrap(),
            std::fs::canonicalize(&real_cc).unwrap(),
            "must skip the shim and select the real compiler"
        );

        let rewritten = wrapper_args(&["cc".to_string(), "foo.c".to_string()])
            .expect("a compiler-shaped argv0 is a shim invocation")
            .expect("resolution succeeds");
        assert_eq!(
            std::fs::canonicalize(&rewritten[0]).unwrap(),
            std::fs::canonicalize(&real_cc).unwrap(),
            "the rewritten argv must run the real compiler"
        );
        assert_eq!(
            &rewritten[1..],
            &["foo.c".to_string()],
            "the original arguments must be preserved verbatim"
        );
    }

    /// With only the shim on PATH there is nothing to run, so this must report
    /// the condition rather than resolve back to itself and recurse.
    #[cfg(unix)]
    #[test]
    fn live_resolution_reports_when_only_the_shim_is_on_path() {
        run_path_fixture("live_resolution_with_only_the_shim_fixture");
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "run in a child process by live_resolution_reports_when_only_the_shim_is_on_path"]
    fn live_resolution_with_only_the_shim_fixture() {
        let dir = tempfile::tempdir().unwrap();
        let shim_dir = dir.path().join("shims");
        std::fs::create_dir_all(&shim_dir).unwrap();
        let exe = std::env::current_exe().unwrap();
        std::os::unix::fs::symlink(&exe, shim_dir.join("cc")).unwrap();

        // SAFETY: this fixture runs alone in its own process.
        unsafe { std::env::set_var("PATH", format!("{}", shim_dir.display())) };

        assert_eq!(resolve_real_compiler_from_env("cc"), None);
        let err = wrapper_args(&["cc".to_string(), "foo.c".to_string()])
            .expect("still a shim invocation")
            .expect_err("but with no compiler to run");
        assert!(err.contains("no real `cc`"), "unexpected message: {err}");
    }

    #[test]
    fn non_shim_argv_is_left_alone() {
        // Normal `kache <compiler> …` and plain CLI use must not be rewritten.
        assert!(wrapper_args(&["kache".into(), "gcc".into(), "a.c".into()]).is_none());
        assert!(wrapper_args(&["kache".into(), "stats".into()]).is_none());
        assert!(wrapper_args(&[]).is_none());
    }

    #[test]
    fn default_shim_dir_is_the_documented_location() {
        let home = default_shim_dir().expect("tests run with a home directory");
        assert!(
            home.ends_with(".local/lib/kache/shims"),
            "user farm must be ~/.local/lib/kache/shims, got {}",
            home.display()
        );
    }

    proptest::proptest! {
        /// `shim_names` rejects a name `invoked_as_compiler` does not accept,
        /// so a versioned driver found on PATH that failed here would make
        /// `kache init` fail outright.
        #[test]
        fn every_versioned_driver_is_a_compiler_name(
            driver in proptest::sample::select(&["cc", "c++", "gcc", "g++", "clang", "clang++"][..]),
            version in "[0-9.]{0,8}",
        ) {
            let name = format!("{driver}-{version}");
            proptest::prop_assert!(
                !kache_shims::farm::is_versioned_driver(&name) || invoked_as_compiler(&name),
                "{name}"
            );
        }
    }

    /// Without `--from-path` only versioned drivers join the canonical names;
    /// with it, every compiler name. Neither lists this binary's own shims.
    #[cfg(unix)]
    #[test]
    fn names_on_path_are_versioned_drivers_unless_every_name_is_asked_for() {
        let dir = tempfile::tempdir().unwrap();
        let shim_dir = dir.path().join("shims");
        let real_dir = dir.path().join("real");
        std::fs::create_dir_all(&shim_dir).unwrap();

        let exe = std::env::current_exe().unwrap();
        std::os::unix::fs::symlink(&exe, shim_dir.join("gcc")).unwrap();
        std::os::unix::fs::symlink(&exe, shim_dir.join("clang-18")).unwrap();
        // Canonical names are already in SHIM_NAMES; neither mode re-lists
        // them just because a real gcc sits later on PATH.
        for name in ["gcc", "gcc-13", "clang++-19", "x86_64-linux-gnu-gcc-13"] {
            write_executable(&real_dir.join(name), "#!/bin/sh\nexit 0\n");
        }
        let path = std::env::join_paths([&shim_dir, &real_dir]).unwrap();

        assert_eq!(names_on_path(&path, false), ["clang++-19", "gcc-13"]);
        assert_eq!(
            names_on_path(&path, true),
            ["clang++-19", "gcc-13", "x86_64-linux-gnu-gcc-13"]
        );
    }

    /// `--from-path` must not spawn a PATH entry to decide what it is. `ssh`
    /// treats `-P` as a file to create.
    #[cfg(unix)]
    #[test]
    fn names_on_path_with_from_path_does_not_execute_unknown_names() {
        run_path_fixture("names_on_path_with_from_path_does_not_execute_unknown_names_fixture");
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "run in a child process by names_on_path_with_from_path_does_not_execute_unknown_names"]
    fn names_on_path_with_from_path_does_not_execute_unknown_names_fixture() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        let marker = dir.path().join("ssh-ran");
        let quoted = marker.display().to_string().replace('\'', "'\\''");
        write_executable(
            &bin.join("ssh"),
            &format!("#!/bin/sh\n: > '{quoted}'\nexit 0\n"),
        );

        // SAFETY: this fixture runs alone in its own process. A probe resolves
        // the bare name `ssh` through the process PATH, so the marker script
        // has to be the one that would run.
        unsafe { std::env::set_var("PATH", &bin) };

        let path = std::env::join_paths([&bin]).unwrap();
        let names = names_on_path(&path, true);
        assert!(
            !names.iter().any(|name| name == "ssh"),
            "ssh was treated as a compiler: {names:?}"
        );
        assert!(
            !marker.exists(),
            "names_on_path executed ssh ({})",
            marker.display()
        );
    }
}
