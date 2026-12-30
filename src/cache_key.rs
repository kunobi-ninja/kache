use crate::args::RustcArgs;
use crate::invocation::InvocationEnv;
use crate::invocation::process::CommandExt as _;
use crate::path_normalizer::{PathNormalizer, check_for_path_leak};
use anyhow::{Context, Result};
pub(crate) use kache_format::{is_valid_cache_key, is_valid_crate_name};
pub(crate) use kache_store::file_hash::*;
use std::borrow::Cow;
use std::cell::{Cell, OnceCell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use crate::key_env::KeyEnv;

mod apple_install_name;
mod search_path_crates;

/// Bump this when cache key logic changes in a way that could have produced
/// incorrect entries. All entries from previous versions become unreachable.
///
/// v3: PathNormalizer replaces the ad-hoc `normalize_flags` (CWD-only,
/// fooled by macOS `/tmp` ↔ `/private/tmp` symlinks). Strips $HOME,
/// $CARGO_HOME, $CARGO_TARGET_DIR and the workspace root with stable
/// sentinels.
///
/// v4: `--remap-path-prefix` injection switched from a single
/// CWD-based mapping to multi-prefix using PathNormalizer's full rule
/// set. Output binaries now embed sentinel paths in DWARF / PDB
/// instead of machine-local prefixes — bytes are byte-incompatible
/// with v3 single-prefix outputs, so the bump invalidates v3 entries.
///
/// v5: `--emit` is now hashed. `cargo check` emits `metadata`
/// (`.rmeta`); `cargo build` emits `link` (`.rlib`). Same crate with
/// everything else the key hashed identical → same key, so a check's
/// metadata-only entry could be served to a build needing the
/// `.rlib`. The composition changed, so v4 entries are invalidated.
///
/// v6: `PathNormalizer` gained a rule for the rustc working directory
/// → `<WORKSPACE>`, so `--remap-path-prefix` now also rewrites DWARF
/// `DW_AT_comp_dir` (rustc records the raw CWD there). Debug builds
/// previously leaked the build path through `comp_dir`; the remapped
/// output is byte-incompatible with v5, so the bump invalidates it.
///
/// v7: `-Clinker=<path>` is no longer part of the key. mozbuild (and any
/// build that points rustc at a bootstrapped toolchain) sets
/// `-Clinker=/abs/path/to/clang++`, which previously baked the
/// machine-local path into the key — every clone produced a distinct
/// key for the same crate (Firefox bench measured 0.2% cross-clone key
/// stability). The linker's *identity* is still hashed via
/// `linker:<--version output>` (see `get_linker_identity`), which is
/// path-independent. Existing v6 entries become unreachable.
///
/// v8: `RUSTFLAGS` is whitespace-normalized before hashing. Cargo / mach
/// assemble the env value with cosmetically-varying whitespace across
/// compile profiles (extra spaces between flags, trailing spaces); the
/// raw string previously produced different cache keys for
/// semantically-identical flag sets. Observed on the Firefox bench as
/// the dominant source of "leaf" cache-key divergence — fixing it
/// stabilizes ~18 leaf crates and their non-mozbuild dependents.
///
/// v9: dep-info blobs use an explicit kache sentinel instead of `./`
/// for stored project-root paths. The old marker was ambiguous with
/// ordinary make depfile paths such as `../foo.h`, whose second dot
/// contains a `./` substring and could be expanded incorrectly on
/// restore.
///
/// v10: source files are hashed in content-hash order instead of
/// absolute-path order (a build-script-generated file under `OUT_DIR`
/// sorted differently once the build tree moved, leaking path-order into
/// the key and breaking relocated cache hits — #201). The update order
/// changes on EVERY platform, not just Windows, so the same crate hashes
/// to a different key; bump to invalidate v9 entries cleanly rather than
/// leave a silent partial invalidation. (Env-dep values are also now
/// un-escaped, which can change Windows OUT_DIR keys.)
///
/// v11: previously-unkeyed codegen-affecting inputs are now folded in —
/// `--sysroot`, native link flags (`-L`/`-l`), `-Z` flags, and the
/// CONTENTS of a custom `--target` JSON spec. Also unifies the cc recipe
/// onto this same constant (was a separate `CC_CACHE_KEY_VERSION`).
///
/// v12: cc resolved `-###` tokens are path-normalized through the same
/// prefix maps as the preprocessor stdout before hashing (were hashed
/// raw). Absolute build paths in those tokens — `-I` dirs, `-D` defines
/// like `FIREFOX_ICO="/abs/.../firefox.ico"`, input/`-o` paths — made the
/// cc key path-dependent, so two builds of the same TU at different paths
/// missed cross-machine / cross-clone (Firefox bench: `resolved_token`
/// was a top cross-clone divergence).
///
/// v13: cc prefix-map roots now also derive from the `-I` include dirs,
/// not just (cwd, source-dir). Objdir-generated TUs (`Unified_cpp_*`)
/// compile a source that lives IN the build dir, so the old derivation
/// collapsed to a narrow objdir subdir and leaked `__FILE__` paths into
/// `dist/include` + the source tree (Firefox bench: `preprocessed` was the
/// top cross-clone divergence, ~1000 TUs). The include dirs span the repo,
/// so their common ancestor with cwd reaches the repo root, making
/// cross-checkout cc caching work automatically. (`KACHE_BASE_DIR` is an
/// explicit override; `KACHE_CC_PATH_NORMALIZE=0` disables it all.)
///
/// v14: the per-checkout `from` side of `--remap-path-prefix` (and the clang
/// `-f*-prefix-map` family) is collapsed to a `<REMAP_FROM>` sentinel in the
/// RUSTFLAGS / CARGO_ENCODED_RUSTFLAGS key inputs. A build system's own path
/// remapping (Firefox `--enable-path-remapping`) emits
/// `--remap-path-prefix=/abs/clone-a/=/topsrcdir/` — the flag that makes the
/// *artifact* path-portable was itself making the *key* path-dependent, since
/// FROM is the checkout path. Keying on the stable TO target (and scrubbing
/// FROM) lets the build's declared remap and kache's key agree (Firefox bench:
/// `RUSTFLAGS` was the top cross-clone divergence, 392 crates, after remapping
/// fixed the source/include! leak).
///
/// Single source of truth for both the rustc recipe (this module) and
/// the cc recipe ([`crate::compiler::cc`]). The two hash distinct labels
/// (`key_version:` vs `cc_key_version:`) and disjoint field layouts, so
/// their entries never collide regardless of this number — the version
/// only controls *invalidation*. One constant, one bump.
// v16 (kunobi-ninja/kache#324): length-prefix the free-text key fields (cfg,
// env-dep, codegen flag args) so a value containing the old `\n`/`=` delimiter
// can't be confused with an adjacent field's boundary.
//
// v17 (kunobi-ninja/kache#399): the `--remap-path-prefix` SENTINEL SET is no
// longer folded into the key — only the remap on/off choice (multi-prefix vs
// none) is. The set's membership depended on which machine-local dirs existed
// relative to the build, so it varied across machines and across relocations
// when the build tree lived inside one of those dirs (an out-of-tree build
// under the system tempdir dropped the <TMPDIR> rule by de-dupe, diverging the
// key). It was also redundant with the already-keyed normalized path fields.
// Dropping it fixes out-of-tree relocate misses on Windows and improves
// cross-machine key stability. Removing the per-sentinel fold changes the key
// bytes for every crate, so bump to invalidate v16 entries cleanly.
//
// v18 (kunobi-ninja/kache#431): a build-script `cargo:rustc-env=VAR=<path under
// OUT_DIR>` used purely as an `include!(env!("VAR"))` locator (e.g. typenum's
// TYPENUM_BUILD_CONSTS → `$OUT_DIR/consts.rs`) is now path-normalized in the
// key, like OUT_DIR itself. Previously only the literal var `OUT_DIR` (or a
// user-allowlisted name) qualified, so typenum — a foundational dep of the
// whole substrate/crypto stack — kept an absolute build path in its key and
// re-keyed per checkout, missing cross-clone. Normalizing it changes typenum's
// (and any such crate's) key bytes, so bump to invalidate v17 entries cleanly.
//
// v19 (kunobi-ninja/kache#471): a `-l static=` GNU archive is now folded via a
// build-path-PORTABLE member-content hash ([`crate::native_archive`]) instead of
// a whole-file hash. The `cc` crate names archive members by a hash of the
// absolute build path (`cafca65b…-quickjs.o` vs `4af22b2a…`) while the object
// bytes are identical, so the whole-file hash re-keyed per checkout and missed
// cross-clone (rquickjs-sys, wasm-opt-cc, …). The portable hash ignores those
// names; at v19, non-GNU/unparseable archives fell back to the whole-file hash.
// v24 revises that identity definition and adds bounded BSD parsing. Either way
// the static-lib key bytes changed here, so v19 invalidated v18 entries cleanly.
//
// v20 (kunobi-ninja/kache#480 follow-up): coverage builds now fold the raw local
// path identity into the key, like the `KACHE_RUSTC_PATH_NORMALIZE=0` opt-out
// already did. Coverage skips `--remap-path-prefix` (llvm-cov / tarpaulin need
// real paths in the profraw), so it bakes machine-local paths into DWARF while
// the rest of the key normalized its path inputs — two checkouts computed the
// same `remap:none` key and a shared cache could serve one checkout's real-path
// coverage artifact to another. Folding [`fold_unremapped_path_identity`] for
// coverage (not just the opt-out) changes coverage key bytes, so bump to
// invalidate v19 coverage entries cleanly.
//
// v21 (kunobi-ninja/kache#485): remap-path-prefix TARGETS changed from
// angle-bracket sentinels (`<WORKSPACE>`, `<CARGO_HOME>`, `<CC_ROOT>`, …) to
// resolvable absolute paths (`/proc/self/cwd` on Linux, `/rustc/<hash>`,
// `/kache/*`) so samply / the Firefox Profiler and debuggers can resolve cached
// sources without configuration. The targets are baked into DWARF/PDB and into
// functional bytes (rustc `file!()` / `#[track_caller]` / panic locations; the
// clang/gcc `__FILE__` via `-ffile-prefix-map`), so the produced artifacts
// differ even though the cache-key `normalize()` sentinels are unchanged. The
// rustc sentinel set is not folded into the key (v17/#399) and the cc target
// strings ARE hashed, so a single bump covers both and prevents new builds from
// being served old-sentinel artifacts. Bump to invalidate v20 entries cleanly.
//
// v22 (kunobi-ninja/kache#521): target_dir and workspace_root derivation for
// cross-compilation. Stripping the target triple from target_dir() when cross-compiling
// alters the path remapping prefix and dep-info rewriting anchor. Bumping the key version
// invalidates v21 cross-compiled cache entries cleanly.
//
// #647 deliberately needs no bump: rustc response files were refused under
// every existing version, while their expanded effective arguments key exactly
// like the equivalent inline argv and leave ordinary invocation keys unchanged.
//
// v23 (kunobi-ninja/kache#330): env-dep values under the build's own OUT_DIR
// (the literal OUT_DIR and typenum-style locator vars) now normalize to an
// `<OUT_DIR:{unit-dir}>`-relative sentinel instead of running through the
// generic prefix rules. The generic rules kept per-location components inside
// the value when `CARGO_TARGET_DIR` sits outside the workspace (the derived
// workspace root is the target dir's parent, so `<WORKSPACE>` swallowed the
// target path), diverging keys across build locations for content-identical
// compiles. Cargo's per-unit directory component stays in the sentinel — a
// generated file can observe its own remapped path via `file!()`, so units
// differing only by unit hash must not collide. Bump so v22 entries with the
// old spelling invalidate cleanly.
//
// v24 (kunobi-ninja/kache#691): BSD / Darwin archives gain a bounded structural
// parser, while both GNU and BSD digests now retain exact effective member
// names and timestamps. rustc preserves member names when bundling archives
// into rlibs, and linkers can observe `archive-path(member)`, so ignoring `cc`'s
// path-derived prefixes was not safe across producer/consumer invocations.
// Unsupported non-thin archives use a lexical-path-bound digest; thin archives
// make the invocation uncacheable because their external bytes are absent from
// the container. This intentionally gives up #471/#691 cross-clone reuse when
// member names differ, preferring false misses over false hits.
//
// v25 (kunobi-ninja/kache#730): the Windows dep-info rewrite (#733) is escape-
// aware per line, but the entries the OLD rewrite already stored under v24 stay
// reachable, and they are not merely stale — they are build-breakers. The old
// whole-content `Relativize` could split an escaped `\\` pair while anchoring,
// so the CORRUPTION IS BAKED INTO THE STORED BYTES: the fixed `Expand` cannot
// repair an orphan escape, and cargo hard-rejects the restored `.d` with
// "unknown escape character", failing the compile on every hit (the nightly
// Firefox/Windows bench reproduced exactly this). The mixed fleet is exposed
// both ways too — a pre-#733 client restoring a correctly stored entry runs the
// old unescaped `Expand` and re-corrupts it. Both directions share key v24, so
// only a bump makes them unreachable. Cost is one cold rebuild, which v0.13.0
// users (key v22) already pay crossing to this release regardless.
//
// v26 (kunobi-ninja/kache#760): source identity now folds each normalized path
// together with its content hash. v25 retained only the sorted multiset of
// contents, so swapping two module bodies (or renaming an include_dir asset)
// could preserve the key while changing the compiled program. The same bump
// also makes old dep-info blobs that retain donor-worktree absolute paths
// unreachable; v26 stores separate target/cwd sentinels and re-roots both.
//
// v27 (kunobi-ninja/kache#808): generated dep-info sources beneath an
// in-workspace Cargo target now belong to the effective target before the
// higher-ranked workspace source root. v26 could store
// `__kache_workspace__/target_1/.../OUT_DIR/private.rs`; another concurrent
// Cargo process using target_2 expanded that donor suffix, failed
// validate-on-hit, evicted the entry, and recompiled. The stored dep-info bytes
// change, so the bump makes every incorrectly owned v26 blob unreachable.
//
// v28: every rustc lint-setting flag and `--check-cfg` now participates in
// the outcome key. v27 ignored `-W`/`-A` and check-cfg expectation sets, so a
// successful compile could be replayed after an allow was removed, a warning
// was enabled beneath a deny group, or accepted cfg values were tightened.
// v0.16.0 shipped v27, so the bump also protects mixed fleets from consuming
// already-persisted false-success entries.
//
// v29: native host-loaded links now pin the objects the driver actually
// places (Linux CRT/startup + libc hashes) and the macOS SDK identity
// (version + build), failing closed to passthrough when those essentials
// cannot be resolved. macOS debug links also inject ld64 `-oso_prefix` so
// `N_OSO` paths are relative to `--out-dir` rather than checkout-local.
// WASM admission is explicit for rustc-bundled self-contained targets.
// Shared with the cc recipe, so local and remote Rust/C entries from v28
// are unreachable; `kache gc --stale-schema` reclaims them.
//
// v30: native Windows MSVC links now pin the validated link.exe/lld-link and
// cl banners, selected architecture, MSVC/SDK/UCRT versions, and hashes of
// the selected CRT/UCRT libraries and of every `-l` library resolved through
// `-L`/`/LIBPATH`/LIB. Explicit `-C link-arg` input files (`.lib`, `.a`,
// `.obj`, `.o`, `.res`, `.def`, `.exp`, `.manifest`) and file-carrying LINK
// options (`/DEF`, `/DEFAULTLIB`, `/MANIFESTINPUT`, `/MANIFESTFILE`,
// `/PDBSTRIPPED`, ...) are keyed only as text, so they fail closed to
// passthrough. Windows GNU, cross-target, and metadata invocations remain
// unprobed. Existing Windows linked-output keys did not contain this
// identity, so invalidate them rather than mix schemas.
//
// v32: target_dir() now recognizes Cargo's new build-dir layout, where
// `--out-dir` is `<target>/<profile>/build/<pkg>/<hash>/out`. Before, it
// walked up two levels to `<target>/<profile>/build/<pkg>`, so `<TARGET>`
// missed other packages' OUT_DIR paths in `-L native=` and dep-info was
// anchored one package deep. The path remapping prefix and dep-info anchor
// change for every new-layout unit, as they did for cross builds in v22.
// Unreleased with it, the rest of kache learned the same layout: a cc
// compile maps its own and other units' OUT_DIRs, a macOS link strips the
// profile directory from N_OSO paths, and native archives under the target
// dir are keyed by their portable digest. Each changes new-layout keys only.
//
// v33: native Linux links also key the linker the driver runs (#1663).
// `cc --version` names the driver, so a mold or binutils upgrade behind an
// unchanged driver kept the key. The link's `-fuse-ld`, `--ld-path` and `-B`
// arguments pick the linker, the driver places it (`-print-prog-name`, then
// the client's PATH), and its content hash is folded. A linker that cannot be
// placed fails closed to passthrough. Every native Linux link key changes.
//
// v34: source paths inside the unit's Cargo profile directory,
// `<target>/[<triple>/]<profile>`, key as `<PROFILE>` and remap to
// `/kache/profile`. Custom profiles that inherit `dev` compile identically and
// share Cargo's metadata hash, but a crate that `include!`s from `OUT_DIR`
// kept the profile name in its source identity and in `file!()` and debug
// info, so it and everything downstream missed under the other profile.
// Dep-info stores those sources against the profile root, and an rlib's
// `-L native=` directory in its own `OUT_DIR` is keyed below the profile
// directory instead of the target directory.
//
// No bump: a native Linux link through a driver other than the PATH's `cc`
// also folds that driver's bytes (`link_driver` among the CRT objects), so a
// wrapper script named by `-C linker` keys by its content, not only by the
// banner it forwards. Links through `cc` keep their keys; those through
// another driver change once. A native macOS link folds such a driver's bytes
// the same way, after its SDK identity (#1966), also with no bump. Every other
// link but a native Windows MSVC one, such as a link for another target, folds
// the driver's file name and bytes (`link_driver`), again with no bump: links
// through the PATH's `cc` keep their keys and those through another driver
// change once.
//
// #1190 needs no bump. A trybuild unit folds a raw prefix only when the
// working directory, the crate source, or an `OUT_DIR` the compile reads from
// sits under it. Those are the paths rustc writes into the rmeta; `--out-dir`
// reaches dep-info, which restore already rewrites. Coverage and
// `KACHE_RUSTC_PATH_NORMALIZE=0` still fold every prefix. Only the trybuild
// `remap:none` bytes change, so a previous trybuild entry misses and every
// other key stays valid.
//
// Keying adjacent cc `-I` operands in a canonical order needs no bump either.
// A compile with such a run folds a new marker into its resolution digest, so
// its earlier entries miss once; a compile without one keys as before.
//
// Keying a `.dll` or `.dylib` extern by its `extern-unstamped-v1` digest
// needs no bump: that digest is domain-separated from a whole-file hash, so
// no earlier key can recur and no stale entry can be served. Crates with such
// an extern miss once; every other key stays valid.
pub(crate) use kache_format::CACHE_KEY_VERSION;

/// Collapse runs of ASCII whitespace into single spaces and trim
/// leading / trailing whitespace.
///
/// `RUSTFLAGS` is whitespace-tokenized by rustc when it interprets the
/// env var, so `"-C a    -C b"` and `"-C a -C b"` produce the same
/// compile result. But cargo / mach assemble the value with
/// cosmetically-varying whitespace across compile profiles, and the
/// raw string would otherwise hash to different cache keys for
/// semantically-identical flag sets — observed on the Firefox bench
/// as the dominant source of "leaf" cache-key divergence (~18 crates
/// missing in warm despite cold having cached them).
///
/// Order is preserved: `-Cfoo=a -Cfoo=b` and `-Cfoo=b -Cfoo=a` produce
/// distinct strings because later flags override earlier ones in
/// rustc's parser, so they MUST keep distinct keys.
pub(crate) fn normalize_rustflags(rustflags: &str) -> String {
    rustflags.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Sentinel that replaces the volatile "from" path of a compiler path-remap
/// flag in the cache key.
const REMAP_FROM_SENTINEL: &str = "<REMAP_FROM>";

/// Collapse the per-checkout "from" side of compiler path-remap flags to a
/// fixed sentinel so two builds at different checkout paths hash identically.
///
/// `--remap-path-prefix=FROM=TO` (and the clang `-f*-prefix-map` family, which
/// can ride in RUSTFLAGS via `-Clink-arg`) carry a FROM that is the per-checkout
/// build path — e.g. Firefox's `--enable-path-remapping` emits
/// `--remap-path-prefix=/abs/clone-a/=/topsrcdir/`. FROM is *exactly* the path
/// the remap erases from the compiler's output, so it must not make the key
/// path-dependent; otherwise the very flag that makes the artifact portable
/// makes the key un-portable (Firefox bench: `--remap-path-prefix` left a
/// `clone-a`/`clone-b` residual that diverged 392 crates). We keep the flag and
/// the stable TO target and replace only FROM with [`REMAP_FROM_SENTINEL`], so
/// adding/removing a remap or changing TO still diverges the key. This mirrors
/// the cc recipe, which keys on the prefix-map `to` sentinel and scrubs the
/// `from` build path ([`crate::compiler::cc`]).
pub(crate) fn scrub_remap_from_prefixes<'a, I>(tokens: I) -> Vec<String>
where
    I: IntoIterator<Item = &'a str>,
{
    // Equals-form flags whose value is `FROM=TO`.
    const EQ_FLAGS: [&str; 4] = [
        "--remap-path-prefix=",
        "-ffile-prefix-map=",
        "-fdebug-prefix-map=",
        "-fmacro-prefix-map=",
    ];
    let mut out = Vec::new();
    let mut iter = tokens.into_iter();
    while let Some(tok) = iter.next() {
        if let Some(flag) = EQ_FLAGS.iter().find(|f| tok.starts_with(**f)) {
            out.push(format!("{flag}{}", scrub_remap_value(&tok[flag.len()..])));
        } else if tok == "--remap-path-prefix" {
            // Space-separated form: the value is the next token.
            out.push(tok.to_string());
            if let Some(value) = iter.next() {
                out.push(scrub_remap_value(value));
            }
        } else {
            out.push(tok.to_string());
        }
    }
    out
}

/// Replace the FROM half of a `FROM=TO` remap value with [`REMAP_FROM_SENTINEL`],
/// keeping TO. Splits on the LAST `=` to match rustc/clang (both let FROM
/// contain `=`). A value with no `=` is malformed and left untouched.
fn scrub_remap_value(value: &str) -> String {
    match value.rsplit_once('=') {
        Some((_from, to)) => format!("{REMAP_FROM_SENTINEL}={to}"),
        None => value.to_string(),
    }
}

/// Normalize only machine-local prefixes known to [`PathNormalizer`] on the
/// FROM side of a direct rustc remap. Unlike environment-provided build-system
/// remaps, an arbitrary direct FROM may not match this invocation at all, so
/// erasing it unconditionally would collide with a mapping that does match.
pub(crate) fn normalize_direct_remap_value(
    value: &str,
    path_normalizer: &PathNormalizer,
) -> String {
    match value.rsplit_once('=') {
        Some((from, to)) => format!("{}={to}", path_normalizer.normalize(from)),
        None => value.to_string(),
    }
}

/// Fold a user-declared salt into an already-computed cache key.
///
/// The salt captures toolchain divergence kache cannot observe from the
/// invocation itself — a glibc/mold/linker bump, a Nix store rebuild,
/// anything that changes compiled output without changing a tool's
/// `--version` banner (which is all the linker identity the key sees,
/// see [`get_linker_identity`]). Hashing the base key together with the
/// salt yields a distinct key per salt value while leaving the unsalted
/// case **byte-identical** to today: `None`/empty returns `base`
/// untouched, so no `CACHE_KEY_VERSION` bump is needed and a project
/// that never sets it is unaffected.
///
/// Shared by every compiler family (rustc and cc) so the salt applies
/// uniformly regardless of which adapter produced `base`.
///
/// `label` is the crate/source name used in the `[key:…]` trace line so a
/// salt-induced miss is visible under `KACHE_LOG=trace` alongside the other key
/// components — previously the salt was the one key part that folded silently,
/// so a miss caused by a (stray or rotated) salt was invisible to the
/// `why-miss` grep recipe.
pub(crate) fn apply_key_salt(base: String, salt: Option<&str>, label: &str) -> String {
    match salt {
        Some(salt) if !salt.is_empty() => {
            let keyed = fold_labeled(base, "key_salt", salt);
            tracing::trace!(
                "[key:{label}] key_salt={salt:?} -> {}",
                &keyed[..keyed.len().min(16)]
            );
            keyed
        }
        _ => base,
    }
}

/// Fold user-declared environment variables into an already-computed key
/// (kunobi-ninja/kache#635).
///
/// rustc records an env var in dep-info only when the crate reads it through
/// `env!`/`option_env!`. A **proc macro** that branches on `std::env::var`
/// while expanding is invisible to every input kache observes: the rustc
/// command line, the source hashes, and the `--extern` set are byte-identical
/// whether or not the var is set, yet the emitted artifact differs. Both
/// compiles then key the same and the second one restores the first one's
/// expansion. `proc_macro::tracked_env` would surface this properly, but it is
/// still unstable, so the var has to be declared.
///
/// Matching is by exact name, or by prefix when the pattern ends in `*`
/// (`BOLTFFI_*`), ASCII case-insensitive so a Windows environment — where the
/// OS itself treats names case-insensitively — behaves the same as a Unix one.
/// A `*` anywhere but the end is a literal character (a Unix process *can*
/// carry a variable named `A*B`), so `A*B` matches only that exact name.
///
/// Two things are folded, and both are load-bearing:
/// - the declared patterns, so *turning the feature on re-keys the crate*.
///   Without this, the build that leaves the vars unset would fold nothing,
///   land on its old key, and restore the very entry the declaration was meant
///   to escape — the poisoned entry is already in the cache by the time anyone
///   notices they need this setting. `Config::load` upper-cases and sorts the
///   patterns first, so two spellings that select the same variables cannot
///   split the cache.
/// - the matched `NAME=VALUE` pairs, which is what separates the two modes from
///   each other going forward.
///
/// Values are folded **exactly**, as their raw OS bytes — deliberately *not*
/// through the [`PathNormalizer`], and not via a lossy UTF-8 conversion. A
/// declared variable is an opaque semantic input: a macro is free to paste its
/// value straight into the code it emits, so two checkout paths that normalize
/// to the same sentinel can still produce different artifacts, and two distinct
/// non-UTF-8 values that both lossy-convert to `U+FFFD` can too. Either
/// shortcut trades the exact miscompile this function exists to prevent for hit
/// rate. The cost is real and is the right way round: a declared variable
/// holding a machine-local path makes that crate's key machine-specific. Declare
/// the switch a macro actually branches on, not a glob that sweeps in path
/// variables. This matches the policy [`env_dep_path_only_decision`] already
/// applies to reported `env!` deps — normalize only where a value is *proven*
/// to be nothing but a locator.
///
/// Empty pattern list = feature off, key byte-identical to the undeclared case.
/// The fold is union-only: a misdeclared pattern can cost a cache miss, never
/// restore a wrong artifact.
#[cfg(test)]
pub(crate) fn apply_key_env_vars(base: String, patterns: &[String], label: &str) -> String {
    apply_key_env_vars_in(
        base,
        patterns,
        label,
        &crate::invocation::InvocationEnv::capture(),
    )
}

pub(crate) fn apply_key_env_vars_in(
    base: String,
    patterns: &[String],
    label: &str,
    env: &crate::invocation::InvocationEnv,
) -> String {
    if patterns.is_empty() {
        return base;
    }

    let (matched, matched_names) = matching_key_env_vars(patterns, env.vars_os());
    let keyed = fold_labeled(base, "key_env_vars", &key_env_digest(patterns, matched));
    // Names only, never values: a declared var may legitimately hold a token or
    // another secret, and the trace log is what users paste into bug reports.
    tracing::trace!(
        "[key:{label}] key_env_vars patterns={patterns:?} matched={matched_names:?} -> {}",
        &keyed[..keyed.len().min(16)]
    );
    keyed
}

/// Digest the configured `key_env_vars` patterns and their current raw values
/// for an adaptive-incremental unit identity. A changed value must select a new
/// rustc state directory before the full artifact key is computed.
pub(crate) fn key_env_guard(patterns: &[String]) -> Option<String> {
    key_env_guard_in(patterns, &crate::invocation::InvocationEnv::capture())
}

pub(crate) fn key_env_guard_in(
    patterns: &[String],
    env: &crate::invocation::InvocationEnv,
) -> Option<String> {
    (!patterns.is_empty()).then(|| {
        let (matched, _) = matching_key_env_vars(patterns, env.vars_os());
        key_env_digest(patterns, matched)
    })
}

type RawEnvPair = (Vec<u8>, Vec<u8>);

fn matching_key_env_vars(
    patterns: &[String],
    vars: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> (Vec<RawEnvPair>, Vec<String>) {
    // Matching runs on the lossy name because patterns are UTF-8; folding runs
    // on the raw bytes below, so a lossy collision here can only mis-select a
    // variable (a miss), never merge two variables into one key component.
    let mut matched: Vec<RawEnvPair> = Vec::new();
    let mut matched_names: Vec<String> = Vec::new();
    for (name, value) in vars {
        let lossy = name.to_string_lossy();
        if !key_env_var_matches(patterns, &lossy) {
            continue;
        }
        matched_names.push(lossy.into_owned());
        matched.push((env_name_key_bytes(&name), env_os_key_bytes(&value)));
    }
    (matched, matched_names)
}

/// Digest the declared patterns plus the matched `(name, value)` byte pairs.
///
/// Split out from [`apply_key_env_vars`] because the ordering rules here decide
/// whether two environments key the same, and they are only testable if they
/// don't require rewriting the process environment to exercise.
fn key_env_digest(patterns: &[String], mut matched: Vec<RawEnvPair>) -> String {
    // `vars_os` iteration order is platform-defined, so sort for a digest that
    // is stable across processes and hosts. The exception is a process whose
    // environment carries the same name twice — only constructible by handing
    // execve a hand-built envp, since the `set_var` APIs replace. `getenv` then
    // returns the *first* occurrence, which makes the order semantically
    // observable, and sorting would erase it. Keep environ order in that case.
    let mut names_seen = std::collections::HashSet::new();
    let has_duplicate_names = matched
        .iter()
        .any(|(name, _)| !names_seen.insert(name.clone()));
    if !has_duplicate_names {
        matched.sort();
    }

    let mut hasher = blake3::Hasher::new();
    for pattern in patterns {
        fold_field(&mut hasher, b"key_env_pattern:", pattern.as_bytes());
    }
    for (name, value) in &matched {
        fold_field(&mut hasher, b"key_env_name:", name);
        fold_field(&mut hasher, b"key_env_val:", value);
    }
    hasher.finalize().to_hex().to_string()
}

/// An env var *value* as key bytes: the OS's own representation, losslessly.
/// The cc preprocessor memo encodes its paths and values the same way.
///
/// `to_string_lossy` would map every distinct invalid sequence onto `U+FFFD`,
/// merging values a macro reading `var_os` can still tell apart.
pub(crate) fn env_os_key_bytes(value: &std::ffi::OsStr) -> Vec<u8> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        value.as_bytes().to_vec()
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        value.encode_wide().flat_map(u16::to_le_bytes).collect()
    }
    #[cfg(not(any(unix, windows)))]
    {
        value.to_string_lossy().into_owned().into_bytes()
    }
}

/// An env var *name* as key bytes.
///
/// Same lossless rule as [`env_os_key_bytes`], plus case folding on Windows:
/// there `PATH` and `Path` are one variable, so folding whichever casing the OS
/// happened to report would split the cache between two machines describing the
/// same environment. On Unix the two are genuinely different variables and the
/// case is preserved.
///
/// Windows compares names by an *uppercase* mapping, and that mapping is not
/// ASCII-only, so fold through `str::to_uppercase` (full Unicode) whenever the
/// name is representable — which is every name the OS actually produces. The
/// fallback for an unpaired surrogate keeps the raw units; it can only cost a
/// miss, and getting there at all means the name is not a real Windows name.
/// Both arms emit UTF-16LE so the two encodings can never be confused.
pub(crate) fn env_name_key_bytes(name: &std::ffi::OsStr) -> Vec<u8> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        // Tail expression, not `return`: on Windows the `cfg(not(windows))` arm
        // below is compiled out, so this block IS the function body and clippy
        // rejects the `return` under `-D warnings`.
        match name.to_str() {
            Some(name) => name
                .to_uppercase()
                .encode_utf16()
                .flat_map(u16::to_le_bytes)
                .collect(),
            None => name.encode_wide().flat_map(u16::to_le_bytes).collect(),
        }
    }
    #[cfg(not(windows))]
    env_os_key_bytes(name)
}

/// Env text as key bytes: the exact UTF-8 bytes when the text is valid
/// UTF-8, or `0xFF`-tagged lossless OS bytes when it isn't.
///
/// The valid arm is byte-identical to hashing the `String` that
/// `std::env::vars()` used to yield, so keys for all-UTF-8 environments
/// (every one cargo itself constructs) are unchanged. The tag byte never
/// occurs in valid UTF-8, so the two arms cannot collide — and unlike
/// `to_string_lossy`, distinct invalid sequences stay distinct instead
/// of merging under U+FFFD (see [`env_os_key_bytes`]).
fn env_text_key_bytes(text: &std::ffi::OsStr) -> Vec<u8> {
    match text.to_str() {
        Some(utf8) => utf8.as_bytes().to_vec(),
        None => {
            let mut bytes = vec![0xff];
            bytes.extend(env_os_key_bytes(text));
            bytes
        }
    }
}

/// The `CARGO_CFG_*` pairs of an environment, sorted by name.
///
/// Takes `vars_os` pairs rather than `vars()`, which panics if *any*
/// environment variable holds non-UTF-8 — even one this filter would
/// discard. Pairs stay `OsString` so the hasher can fold them
/// losslessly via [`env_text_key_bytes`].
///
/// The primary sort key is the lossy name — the same order the old
/// `String` sort produced for every valid-UTF-8 environment. The
/// lossless tiebreak pins two names that collide under U+FFFD to a
/// deterministic order instead of platform iteration order.
pub(crate) fn cargo_cfg_pairs(
    vars: impl Iterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> Vec<(std::ffi::OsString, std::ffi::OsString)> {
    let mut pairs: Vec<(std::ffi::OsString, std::ffi::OsString)> = vars
        .filter(|(name, _)| name.to_string_lossy().starts_with("CARGO_CFG_"))
        .collect();
    pairs.sort_by_cached_key(|(name, _)| {
        (name.to_string_lossy().into_owned(), env_os_key_bytes(name))
    });
    pairs
}

/// Does any `key_env_vars` pattern select the env var `name`?
///
/// Exact match, or prefix match when the pattern ends in `*`. ASCII
/// case-insensitive (see [`apply_key_env_vars`]).
fn key_env_var_matches(patterns: &[String], name: &str) -> bool {
    // Byte slicing, not `&name[..n]`: a lossy `vars_os` conversion can leave a
    // multi-byte replacement char in the name, and a prefix length landing
    // mid-character would panic on a str slice.
    let name = name.as_bytes();
    patterns
        .iter()
        .any(|pattern| match pattern.strip_suffix('*') {
            Some(prefix) => {
                let prefix = prefix.as_bytes();
                name.len() >= prefix.len() && name[..prefix.len()].eq_ignore_ascii_case(prefix)
            }
            None => name.eq_ignore_ascii_case(pattern.as_bytes()),
        })
}

/// Fold a labeled `value` into an already-computed key by re-hashing
/// `label:value\x1f base`. Used by post-hoc key components (the salt,
/// user-declared extra inputs) folded after [`compute_cache_key`] at the
/// per-compiler seam rather than inside it. Distinct labels can never
/// collide, and a component that produces no value simply isn't folded —
/// leaving the key byte-identical to the unaugmented case.
pub(crate) fn fold_labeled(base: String, label: &str, value: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(label.as_bytes());
    hasher.update(b":");
    hasher.update(value.as_bytes());
    hasher.update(b"\x1f");
    hasher.update(base.as_bytes());
    hasher.finalize().to_hex().to_string()
}

/// Fold `label` followed by a length-prefixed `value` into the cache-key hasher.
/// The length prefix removes field-boundary ambiguity: a free-text value that
/// contains the old `\n`/`=` delimiter (build-script cfgs, env-dep values,
/// codegen flag arguments) can no longer be confused with an adjacent field
/// (kunobi-ninja/kache#324).
fn fold_field<H: KeyFold>(hasher: &mut H, label: &[u8], value: &[u8]) {
    hasher.update(label);
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

/// The entries of `test_paths` that a key holding `keyed_env` does not
/// settle. Cargo names a binary's file after its variable, so a key with the
/// path of one binary also settles the others in that directory.
fn unreported_test_paths<'a>(
    test_paths: &'a [(String, std::ffi::OsString)],
    keyed_env: &HashMap<&str, &str>,
) -> Vec<&'a (String, std::ffi::OsString)> {
    let keyed_dirs: Vec<_> = test_paths
        .iter()
        .filter(|(name, value)| keyed_env.get(name.as_str()).copied() == value.to_str())
        .map(|(_, value)| Path::new(value).parent())
        .collect();
    test_paths
        .iter()
        .filter(|(_, value)| !keyed_dirs.contains(&Path::new(value).parent()))
        .collect()
}

fn fold_test_paths<H: KeyFold>(hasher: &mut H, paths: &[&(String, std::ffi::OsString)]) {
    for (name, value) in paths {
        fold_field(hasher, b"test_path_var:", name.as_bytes());
        fold_field(hasher, b"test_path_val:", value.as_encoded_bytes());
    }
}

fn fold_build_script_artifact_recipe<H: KeyFold>(hasher: &mut H, launcher: bool) {
    if launcher {
        hasher.update(b"build_script_artifact.v2\n");
    }
}

/// rustc reads these while resolving Apple target specs, without recording
/// them in dep-info. This applies to libraries too, before any native link.
/// Custom specs can select Apple platforms without an Apple triple.
fn fold_apple_deployment_targets<H: KeyFold>(
    hasher: &mut H,
    target: Option<&str>,
    custom_target: bool,
    env: &KeyEnv,
) {
    if target.is_some_and(|target| target.split('-').nth(1) != Some("apple")) && !custom_target {
        return;
    }
    // Retire old entries even when every variable is unset: an old key may
    // have stored objects built with an explicit minimum OS version.
    hasher.update(b"apple_deployment_targets.v1\n");
    for name in [
        "MACOSX_DEPLOYMENT_TARGET",
        "IPHONEOS_DEPLOYMENT_TARGET",
        "TVOS_DEPLOYMENT_TARGET",
        "WATCHOS_DEPLOYMENT_TARGET",
        "XROS_DEPLOYMENT_TARGET",
    ] {
        if let Some(value) = env.var_os(name) {
            fold_field(hasher, name.as_bytes(), value.as_encoded_bytes());
        }
    }
}

/// The byte-fold surface shared by [`blake3::Hasher`] and [`GroupedHasher`],
/// so the key-fold helpers (and their tests, which drive a plain hasher) stay
/// agnostic to whether per-group tee-hashing is active.
trait KeyFold {
    fn update(&mut self, bytes: &[u8]);

    fn update_variants(&mut self, raw: &[u8], _loose: &[u8]) {
        self.update(raw);
    }
}

impl KeyFold for blake3::Hasher {
    fn update(&mut self, bytes: &[u8]) {
        blake3::Hasher::update(self, bytes);
    }
}

impl KeyFold for GroupedHasher {
    fn update(&mut self, bytes: &[u8]) {
        GroupedHasher::update(self, bytes);
    }

    fn update_variants(&mut self, raw: &[u8], loose: &[u8]) {
        let alternate = self
            .loose_coff
            .get_or_insert_with(|| Box::new(self.main.clone()));
        alternate.update(loose);
        if let Some(alternate) = &mut self.literal_paths {
            alternate.update(raw);
        }
        self.main.update(raw);
        self.groups.entry(self.current).or_default().update(raw);
        self.scan_paths(raw);
    }
}

/// Hex-prefix length persisted per key-field group — enough to make an
/// accidental collision between "changed" and "unchanged" implausible while
/// keeping the per-event cost ~a couple hundred bytes.
pub(crate) const KEY_FIELD_HEX: usize = 16;

/// A blake3 hasher that TEES every update into the current key-field group's
/// sub-hasher alongside the main key hasher (kunobi-ninja/kache#131). The
/// main digest is byte-for-byte what a plain `blake3::Hasher` fed the same
/// update sequence produces — grouping cannot change the cache key by
/// construction (`grouped_hasher_main_digest_matches_plain_blake3` pins it).
///
/// The per-group digests power the `explain_miss` diagnostics: persisted on
/// each event, then diffed on a miss to name WHICH input group changed.
/// `set_group` may name the same group across non-contiguous segments; the
/// sub-hasher just keeps accumulating.
struct GroupedHasher {
    loose_coff: Option<Box<blake3::Hasher>>,
    /// The key with every [`SharedUnlessEmbedded`] path folded as rustc saw
    /// it.
    ///
    /// [`SharedUnlessEmbedded`]: EnvDepNormalizationDecision::SharedUnlessEmbedded
    literal_paths: Option<Box<blake3::Hasher>>,
    main: blake3::Hasher,
    groups: std::collections::BTreeMap<&'static str, blake3::Hasher>,
    current: &'static str,
    /// Looks for this checkout's paths in what each group hashes.
    path_taint: Option<crate::path_taint::TaintScan>,
}

impl GroupedHasher {
    fn new(initial_group: &'static str) -> Self {
        GroupedHasher {
            loose_coff: None,
            literal_paths: None,
            main: blake3::Hasher::new(),
            groups: std::collections::BTreeMap::new(),
            current: initial_group,
            path_taint: None,
        }
    }

    fn set_group(&mut self, group: &'static str) {
        self.current = group;
    }

    fn update(&mut self, bytes: &[u8]) {
        self.main.update(bytes);
        for alternate in [&mut self.loose_coff, &mut self.literal_paths]
            .into_iter()
            .flatten()
        {
            alternate.update(bytes);
        }
        self.groups.entry(self.current).or_default().update(bytes);
        self.scan_paths(bytes);
    }

    fn scan_paths(&mut self, bytes: &[u8]) {
        if let Some(scan) = &mut self.path_taint {
            scan.scan(self.current, bytes);
        }
    }

    /// Stop or resume the checkout-path scan, around values whose path the
    /// key holds on purpose.
    fn pause_path_scan(&mut self, paused: bool) {
        if let Some(scan) = &mut self.path_taint {
            scan.pause(paused);
        }
    }

    /// Fold an env value whose path the outputs may or may not embed:
    /// `shared` into the key, `literal` into the alternate key. The label
    /// keeps entries stored without the output check out of reach.
    fn fold_unproven_path(&mut self, shared: &str, literal: &str) {
        let mut alternate = self.take_literal_paths();
        fold_field(&mut *alternate, b"env_dep_val:", literal.as_bytes());
        fold_field(self, b"env_dep_unembedded.v1:", shared.as_bytes());
        self.literal_paths = Some(alternate);
    }

    /// Fold `paths`, which a macro can read without rustc reporting it, into
    /// the alternate key. The shared key gets a label only, which keeps
    /// entries stored without the output check out of reach.
    fn fold_unreported_paths(&mut self, paths: &[&(String, std::ffi::OsString)]) {
        let mut alternate = self.take_literal_paths();
        fold_test_paths(&mut *alternate, paths);
        fold_field(self, b"test_paths_unembedded.v1:", b"");
        self.literal_paths = Some(alternate);
    }

    fn take_literal_paths(&mut self) -> Box<blake3::Hasher> {
        self.literal_paths
            .take()
            .unwrap_or_else(|| Box::new(self.main.clone()))
    }

    /// Final key digest + the per-group hex prefixes for event persistence.
    fn finalize_with_fields(self) -> (blake3::Hash, std::collections::BTreeMap<String, String>) {
        let fields = self
            .groups
            .into_iter()
            .map(|(group, hasher)| {
                (
                    group.to_string(),
                    hasher.finalize().to_hex()[..KEY_FIELD_HEX].to_string(),
                )
            })
            .collect();
        (self.main.finalize(), fields)
    }
}

/// What a rustc key computation learned besides the key.
///
/// Returned by [`compute_cache_key_with_outputs`] even when the key is not:
/// a deferred discovery still carries the tree digest it took, and a key that
/// failed late still names the externs it hashed. Every field starts empty or
/// `false` and is filled only on the paths that produce it.
#[derive(Debug, Default)]
pub struct KeyOutputs {
    /// Secondary lookup for a previously verified, loose COFF bundle.
    pub(crate) loose_coff_key: Option<String>,
    /// The key with [`KeyOutputs::unproven_paths`] and
    /// [`KeyOutputs::unreported_paths`] as rustc saw them. A compile whose
    /// outputs name one of them is stored here, not under the shared key.
    pub(crate) literal_paths_key: Option<String>,
    /// Env values the shared key holds in normalized form on condition that
    /// no output names them (see [`EnvDepNormalizationDecision`]).
    pub(crate) unproven_paths: Vec<PathBuf>,
    /// Paths Cargo gave an integration test that the shared key does not
    /// hold, on condition that no output names them.
    pub(crate) unreported_paths: Vec<PathBuf>,
    /// Per-group digests of the key, for the event log and `explain_miss`
    /// (kunobi-ninja/kache#131). Set only once the whole key was hashed.
    pub fields: Option<BTreeMap<String, String>>,
    /// The groups in `fields` that hold one of this checkout's paths, each
    /// with the names of its roots ([`crate::path_taint`]). Set with `fields`.
    pub path_tainted_fields: BTreeMap<String, Vec<String>>,
    /// Hashes of normalized compiler-reported environment values, keyed by
    /// variable name. Values are never written to the event log.
    pub env_deps: Option<BTreeMap<String, String>>,
    /// Per-extern artifact digests (kunobi-ninja/kache#609).
    ///
    /// The `externs` group digest says only THAT some dependency's artifact
    /// changed. In an `extern:` cascade — one native `-sys` crate's `.a`
    /// diverging and re-keying everything above it — every downstream crate
    /// reports the same undifferentiated "externs changed". Keeping the
    /// per-dependency hashes lets `why-miss` name WHICH dependency moved, then
    /// follow that dependency's own events to the root of the chain.
    ///
    /// The value is the dependency artifact's own content hash (the same bytes
    /// folded into the key), truncated to [`KEY_FIELD_HEX`] — not a digest of
    /// the folded segment. A dependency passed twice under one name has both
    /// digests, joined by [`EXTERN_DIGEST_SEPARATOR`]. `Some` once the externs group was hashed, even
    /// when the map is empty (a crate with no dependencies).
    pub externs: Option<BTreeMap<String, String>>,
    /// Producing-unit identity per extern, teed off the same loop that fills
    /// [`KeyOutputs::externs`] and set with it (kunobi-ninja/kache#627).
    ///
    /// Keyed by the name the CONSUMER used, which under Cargo's
    /// `package = "..."` renaming is an alias (`foo_old` for a crate whose own
    /// events say `foo`). The value is the producer's `-C extra-filename`,
    /// recovered from the artifact path — the one identity visible from both
    /// sides, so `why-miss` can join a changed dependency to the exact unit
    /// that produced it instead of guessing by name.
    ///
    /// Absent for an extern whose path carries no such suffix (sysroot crates,
    /// non-cargo invocations); the walk then falls back to matching by name.
    pub extern_units: Option<BTreeMap<String, String>>,
    /// The compiling unit's own identity: its `-C extra-filename`, `None`
    /// when cargo passed none. Set however the computation ends.
    pub unit_id: Option<String>,
    /// The compile's `-C metadata`, `None` when cargo passed none. For the
    /// event log only, set with [`KeyOutputs::unit_id`].
    pub unit_metadata: Option<String>,
    /// The native archives the key hashed, for the wrapper's store-time
    /// bundle audit.
    pub native_archives: Option<KeyedNativeArchives>,
    /// The input closure the key folded. The wrapper records it as a
    /// prediction only once the compile or restore it belongs to has
    /// succeeded. `None` when the invocation has no source file, or the
    /// computation stopped before the closure was resolved.
    pub dep_info: Option<DepInfo>,
    /// The tree guard a guarded computation used: the workspace or package
    /// tree of a unit under the tree guard ([`needs_tree_guard`]), or the
    /// `OUT_DIR` guard of a registry unit that looked for a relocated record.
    /// A record made from this invocation must carry its digest.
    pub tree_guard: Option<TreeGuard>,
    /// Did the key keep an OUT_DIR path (OUT_DIR itself, or a value under it)
    /// as a literal? A lib whose key does is one whose consumers are worth
    /// recording (see `out_dir_alias`).
    pub bakes_out_dir: bool,
    /// Did the key derive its input set from a record rather than from the
    /// pre-pass? A derived key that misses locally must be recomputed the
    /// slow way before anything reaches the remote, the scheduler or the
    /// store.
    pub used_prediction: bool,
}

impl KeyOutputs {
    /// The other keys an entry for this compile can be under, in lookup order.
    pub(crate) fn alternate_keys(&self) -> Vec<&str> {
        self.loose_coff_key
            .as_deref()
            .into_iter()
            .chain(self.literal_paths_key.as_deref())
            .collect()
    }
}

/// The tree guard a key computation took before rustc ran: a digest of the
/// files a proc macro could read ([`needs_tree_guard`]), and the stat walks
/// behind it, so a record can check that the trees have not moved since
/// ([`TreeGuard::held`]).
#[derive(Debug, Clone)]
pub struct TreeGuard {
    pub digest: String,
    walks: Vec<GuardWalk>,
}

impl TreeGuard {
    /// Does every tree this guard read still have the stamp it had? The
    /// closure rustc reports is what it saw during the compile, after the
    /// digest was taken. A listed file removed meanwhile is missing from the
    /// closure, and once it is back the digest matches again; its stamp does
    /// not, as it has a new inode or new times. A guard with no walk to
    /// repeat does not hold.
    pub(crate) fn held(&self) -> bool {
        let _trace = crate::phase_trace::phase("tree_recheck");
        let held = !self.walks.is_empty() && self.walks.iter().all(GuardWalk::holds);
        crate::phase_trace::decision("tree_recheck", if held { "held" } else { "moved" });
        held
    }

    /// What a discovery flight's holder notes about its tree: the digest,
    /// then each root the guard walked, one per line
    /// ([`crate::scheduler::is_another_tree`]).
    pub(crate) fn flight_note(&self) -> String {
        let mut note = self.digest.clone();
        for walk in &self.walks {
            note.push('\n');
            note.push_str(&walk.root.path.to_string_lossy());
        }
        note
    }
}

/// The note a unit leaves beside a discovery flight it holds (see
/// [`crate::scheduler::is_another_tree`]). A guarded unit notes its guard. A
/// workspace unit without a guard (its tree is past the entry budget or
/// cannot be walked) notes an empty digest and its workspace root, so
/// waiters in other checkouts leave after the grace and waiters in this
/// checkout still wait for its entry. Other units note nothing.
fn discovery_flight_note(
    args: &RustcArgs,
    file_hasher: &FileHasher<'_>,
    guard: Option<&TreeGuard>,
    prediction: &std::result::Result<DepInfo, Rejection>,
) -> Option<String> {
    if let Some(guard) = guard {
        return Some(guard.flight_note());
    }
    if !matches!(prediction, Err(Rejection::NotEligible)) {
        return None;
    }
    let vars: Vec<_> = file_hasher.invocation_env.vars_os().collect();
    let root = file_hasher
        .invocation_env
        .resolve(&workspace_roots(args, &vars)?.root)?;
    Some(format!("\n{}", root.to_string_lossy()))
}

#[cfg(test)]
impl TreeGuard {
    /// A guard carrying `digest`, with a walk of `root` as it is now.
    pub(crate) fn stamping(digest: &str, root: &Path) -> Self {
        let root = TreeRoot::new(root.to_path_buf(), b"root", &[]).walked();
        let stamp = stamp_root(&root, CRATE_TREE_MAX_ENTRIES).expect("a tree to stamp");
        Self {
            digest: digest.to_string(),
            walks: vec![GuardWalk {
                root,
                max_entries: CRATE_TREE_MAX_ENTRIES,
                stamp,
            }],
        }
    }
}

/// One stat walk behind a tree guard: the root it covered, its entry budget,
/// and the stamp it gave.
#[derive(Debug, Clone)]
struct GuardWalk {
    root: WalkedRoot,
    max_entries: usize,
    stamp: crate::tree_stamp::TreeStamp,
}

impl GuardWalk {
    /// Does a walk of the root give the same stamp again?
    fn holds(&self) -> bool {
        stamp_root(&self.root, self.max_entries).is_some_and(|stamp| stamp.holds_since(&self.stamp))
    }
}

/// One root of a [`GuardWalk`], as [`stamp_roots`] walks it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct WalkedRoot {
    path: PathBuf,
    role: Vec<u8>,
    excluded: Vec<PathBuf>,
    /// Directory names left out at any depth below the root.
    excluded_dirs: Vec<std::ffi::OsString>,
    rules: crate::tree_stamp::StampRules,
}

/// What a guard walk leaves out below its root: `paths`, and every
/// directory named in `dir_names` ([`names_guard_excluded`]). A symlink is
/// never a directory here.
#[derive(Clone, Copy)]
struct GuardSkips<'a> {
    paths: &'a [PathBuf],
    dir_names: &'a [std::ffi::OsString],
}

impl GuardSkips<'_> {
    fn skips(&self, path: &Path, entry: &std::fs::DirEntry) -> bool {
        self.paths
            .iter()
            .any(|skipped| skipped.file_name() == path.file_name() && skipped == path)
            || (!self.dir_names.is_empty()
                && names_guard_excluded(&entry.file_name(), self.dir_names)
                && entry.file_type().is_ok_and(|kind| kind.is_dir()))
    }
}

/// Is `name` one of `excluded`? Compared without ASCII case, as a
/// case-insensitive filesystem would match it.
pub(crate) fn names_guard_excluded(name: &OsStr, excluded: &[std::ffi::OsString]) -> bool {
    excluded.iter().any(|excluded| {
        excluded
            .as_encoded_bytes()
            .eq_ignore_ascii_case(name.as_encoded_bytes())
    })
}

/// Why [`stamp_roots`] gave no stamps.
#[derive(Debug)]
enum StampRefusal {
    /// The root at this index alone holds more entries than the budget.
    TooLarge(usize),
    /// Each root fits, but together they hold more.
    TooLargeTogether,
    /// A root could not be walked.
    Unwalkable,
}

#[derive(Clone)]
struct StampedRoot {
    stamp: crate::tree_stamp::TreeStamp,
    entries: usize,
    small_files: std::sync::Arc<Vec<FileFingerprint>>,
}

// A weak identity can survive replacement while the containing tree changes.
// In particular NTFS can preserve creation time and has no inode here.
fn guard_file_memo_eligible(size: i64, inode: i64) -> bool {
    #[cfg(unix)]
    {
        size < MIN_PERSISTED_HASH_BYTES && inode != 0
    }
    #[cfg(not(unix))]
    {
        let _ = (size, inode);
        false
    }
}

/// One stat walk per root, each of them and all of them together within
/// `max_entries`: the stamp of each, with the entries it holds.
fn stamp_roots(
    roots: &[WalkedRoot],
    max_entries: usize,
) -> std::result::Result<Vec<StampedRoot>, StampRefusal> {
    let mut stamps = Vec::with_capacity(roots.len());
    for (index, root) in roots.iter().enumerate() {
        #[cfg(test)]
        BEFORE_STAMP.with(|hook| {
            if let Some(hook) = hook.borrow_mut().as_mut() {
                hook(&root.path);
            }
        });
        match stamp_one_root(root, max_entries) {
            Ok(stamped) => stamps.push(stamped),
            Err(crate::tree_stamp::WalkOutcome::TooLarge) => {
                return Err(StampRefusal::TooLarge(index));
            }
            Err(
                crate::tree_stamp::WalkOutcome::Unreadable | crate::tree_stamp::WalkOutcome::Fits,
            ) => return Err(StampRefusal::Unwalkable),
        }
    }
    if stamps.iter().map(|root| root.entries).sum::<usize>() > max_entries {
        return Err(StampRefusal::TooLargeTogether);
    }
    Ok(stamps)
}

/// Concurrent walks of one root, as units of one workspace stamp it and
/// check the stamp a guard took ([`GuardWalk::holds`]).
static STAMP_WALKS: std::sync::LazyLock<
    crate::walk_flight::NextFlight<(WalkedRoot, usize), StampOutcome>,
> = std::sync::LazyLock::new(crate::walk_flight::NextFlight::new);

type StampOutcome = std::result::Result<StampedRoot, crate::tree_stamp::WalkOutcome>;

/// The stamp of `root` from a walk that started after this call, shared with
/// the units that asked for the same walk meanwhile ([`crate::walk_flight`]).
fn stamp_one_root(root: &WalkedRoot, max_entries: usize) -> StampOutcome {
    let _trace = crate::phase_trace::phase("stamp_flight");
    STAMP_WALKS.run(&(root.clone(), max_entries), || {
        let _trace = crate::phase_trace::phase("stamp_walk");
        walk_one_root(root, max_entries)
    })
}

/// One walk of `root`: its stamp, and the small files a content fold looks
/// up in the file-hash memo. Every walk lists them, though only a fold uses
/// them: a guard's check then asks for the walk a unit stamping the root
/// asks for, and the two share one.
fn walk_one_root(root: &WalkedRoot, max_entries: usize) -> StampOutcome {
    let mut stamper = crate::tree_stamp::Stamper::new();
    let mut budget = max_entries;
    stamper.label(&root.role);
    let mut small_files = Vec::new();
    let mut observe = |path: PathBuf, metadata: &std::fs::Metadata| {
        let size = i64::try_from(metadata.len()).unwrap_or(i64::MAX);
        let inode = metadata_inode(metadata);
        if metadata.is_file() && guard_file_memo_eligible(size, inode) {
            // The memo stores UTF-8 paths. Lossy spellings could merge
            // distinct names in the path-keyed batch result.
            if !path.is_absolute() {
                return;
            }
            let Ok(path) = path.into_os_string().into_string() else {
                return;
            };
            small_files.push(FileFingerprint {
                path,
                size,
                mtime_ns: metadata_mtime_ns(metadata),
                ctime_ns: metadata_ctime_ns(metadata),
                inode,
                refs_id: None,
            });
        }
    };
    let skips = GuardSkips {
        paths: &root.excluded,
        dir_names: &root.excluded_dirs,
    };
    match stamper.walk_skipping_observing(
        &root.path,
        &|path, entry| skips.skips(path, entry),
        root.rules,
        &mut budget,
        &mut observe,
    ) {
        crate::tree_stamp::WalkOutcome::Fits => Ok(StampedRoot {
            stamp: stamper.finish(),
            entries: max_entries - budget,
            small_files: std::sync::Arc::new(small_files),
        }),
        outcome => Err(outcome),
    }
}

/// [`stamp_roots`] for one root.
fn stamp_root(root: &WalkedRoot, max_entries: usize) -> Option<crate::tree_stamp::TreeStamp> {
    let stamped = stamp_roots(std::slice::from_ref(root), max_entries)
        .ok()?
        .pop()?;
    Some(stamped.stamp)
}

/// Run by [`stamp_roots`] with each root before it walks, so a test can
/// change a tree just before it is stamped.
#[cfg(test)]
type BeforeStamp = Box<dyn FnMut(&Path)>;

#[cfg(test)]
thread_local! {
    static BEFORE_STAMP: std::cell::RefCell<Option<BeforeStamp>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn set_before_stamp(hook: Option<BeforeStamp>) {
    BEFORE_STAMP.with(|slot| *slot.borrow_mut() = hook);
}

/// `digest`, a tree digest computed with `file_hasher`, as a guard with the
/// walks behind it.
fn tree_guard_of(
    file_hasher: &FileHasher<'_>,
    digest: impl FnOnce() -> Option<String>,
) -> Option<TreeGuard> {
    file_hasher.take_tree_walks();
    let digest = digest()?;
    Some(TreeGuard {
        digest,
        walks: file_hasher.take_tree_walks(),
    })
}

/// The native archives a key hashed, with the unit's native search dirs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeyedNativeArchives {
    /// Archives whose content the key folded.
    pub archives: Vec<PathBuf>,
    /// The keyed archives the unit's rlib carries, through a bundled `-l
    /// static` spec. The other keyed archives are not in the rlib.
    pub bundled: Vec<BundledArchive>,
    /// On an rlib, the unit's `native=`, `all=` and bare `-L` dirs outside
    /// Cargo's packages, without repeats: where the bundle audit looks for
    /// unkeyed archives. Empty on other units.
    pub dirs: Vec<PathBuf>,
}

/// A keyed archive an rlib bundles, and how rustc stores it there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BundledArchive {
    pub path: PathBuf,
    /// Stored as one member named after the archive file (`+whole-archive`)
    /// rather than member by member.
    pub packed: bool,
}

/// Marker recorded for an extern whose artifact could not be hashed — a
/// sysroot crate (`std`, `core`), whose identity rides on rustc version + name
/// instead. Distinct from any real hash, so it never reads as a content match.
pub const EXTERN_UNREADABLE: &str = "(sysroot)";

/// Between the digests of a dependency passed more than once under one name.
pub(crate) const EXTERN_DIGEST_SEPARATOR: char = '+';

/// Cap on entries digested for the tree guard. A crate directory past this is
/// a build tree or a monorepo root, and the pre-pass stays cheaper than
/// digesting it. The workspace guard's default: a project whose workspace is
/// larger can raise it ([`workspace_guard_max_entries`]).
pub(crate) const CRATE_TREE_MAX_ENTRIES: usize = 20_000;

/// A content digest of everything under the crate directory and its
/// `OUT_DIR`, the two places a proc macro reads from by convention
/// (`CARGO_MANIFEST_DIR`-relative paths and generated files).
///
/// Content rather than metadata, so a fresh checkout matches a record made
/// from another one. Every file hashes through the persistent content cache,
/// so an unchanged tree costs stats, not reads. `None` when the crate
/// directory is unknown, unreadable, or too large to digest, which leaves the
/// unit on the pre-pass.
pub(crate) fn crate_tree_digest(file_hasher: &FileHasher<'_>) -> Option<String> {
    let env = &file_hasher.invocation_env;
    let manifest_dir = env.resolve(Path::new(&env.var_os("CARGO_MANIFEST_DIR")?))?;
    let out_dir = env
        .var_os("OUT_DIR")
        .and_then(|path| env.resolve(Path::new(&path)));
    crate_tree_digest_in(manifest_dir, out_dir, file_hasher)
}

/// [`crate_tree_digest`] for the package at `manifest_dir`.
fn crate_tree_digest_in(
    manifest_dir: PathBuf,
    out_dir: Option<PathBuf>,
    file_hasher: &FileHasher<'_>,
) -> Option<String> {
    // Only for published crates, whose package directory is immutable and
    // self-contained: a macro in one can only read files under the package or
    // its OUT_DIR. A workspace crate can point a macro at `../assets`, which
    // no digest of its own directory would notice, so it keeps the pre-pass.
    if !is_registry_package(&manifest_dir) {
        return None;
    }
    let mut roots = vec![TreeRoot::new(
        manifest_dir,
        b"manifest_dir",
        MANIFEST_DIR_SKIPPED,
    )];
    if let Some(out_dir) = out_dir {
        roots.push(TreeRoot::new(out_dir, b"out_dir", &[]));
    }
    tree_digest(roots, file_hasher, CRATE_TREE_MAX_ENTRIES)
}

/// Names the tree guard skips directly under the crate directory. A build
/// directory or a git checkout there is not what a macro reads, and `target`
/// in particular is rewritten by the build this key belongs to. `OUT_DIR`
/// skips nothing: a build script wrote all of it before this unit, and a
/// macro scanning it reads a nested `target` like any other file.
const MANIFEST_DIR_SKIPPED: &[&str] = &["target", ".git"];

/// Cap on entries digested for the `OUT_DIR` guard. Generated code is a few
/// files; a directory past this is a build tree, and the pre-pass stays
/// cheaper than digesting it.
const OUT_DIR_TREE_MAX_ENTRIES: usize = 256;

/// A content digest of `out_dir` alone: the guard for a relocated record of
/// a unit with no proc-macro dependency. Such a unit reads nothing it does
/// not name, so the package needs no digest; `OUT_DIR` does, because the
/// record says which generated files were read, not what else was generated.
pub(crate) fn out_dir_tree_digest(out_dir: &Path, file_hasher: &FileHasher<'_>) -> Option<String> {
    tree_digest(
        vec![TreeRoot::new(out_dir.to_path_buf(), b"out_dir", &[])],
        file_hasher,
        OUT_DIR_TREE_MAX_ENTRIES,
    )
}

/// One directory a tree digest folds.
struct TreeRoot<'a> {
    path: PathBuf,
    /// What the directory is to the unit. Roots are named by role, not by
    /// path: the identity the record is filed under already knows the path,
    /// and the guard is about content.
    role: &'a [u8],
    /// Names directly under the root that the digest leaves out.
    skipped: &'a [&'a str],
    /// Leave out what a directory below the root holds, its tag aside, when
    /// Cargo tagged it as a build directory: a stale `target`, or the target
    /// directory of another build.
    skips_build_dirs: bool,
    /// Kache's own directories, and what Cargo writes in its home, below the
    /// root ([`own_dirs_within`]), left out wherever they lie.
    own: Vec<PathBuf>,
    /// Directory names left out at any depth below the root
    /// ([`WorkspaceRoots::guard_excluded`]).
    excluded_dirs: Vec<std::ffi::OsString>,
}

impl<'a> TreeRoot<'a> {
    fn new(path: PathBuf, role: &'a [u8], skipped: &'a [&'a str]) -> Self {
        Self {
            path,
            role,
            skipped,
            skips_build_dirs: false,
            own: Vec::new(),
            excluded_dirs: Vec::new(),
        }
    }

    fn skipping_build_dirs(self) -> Self {
        Self {
            skips_build_dirs: true,
            ..self
        }
    }

    fn excluding_dirs(self, names: &[std::ffi::OsString]) -> Self {
        Self {
            excluded_dirs: names.to_vec(),
            ..self
        }
    }

    fn excluded(&self) -> Vec<PathBuf> {
        self.skipped
            .iter()
            .map(|name| self.path.join(name))
            .chain(self.own.iter().cloned())
            .collect()
    }

    /// The fold never follows a link, so the stamp may record its text, and
    /// it counts what it cannot read as unreadable. The root's own times show
    /// a name that came and went while the fold ran.
    fn stamp_rules(&self) -> crate::tree_stamp::StampRules {
        crate::tree_stamp::StampRules {
            link_text: true,
            skip_build_dirs: self.skips_build_dirs,
            root_metadata: true,
            unreadable_entries: true,
            top_files_only: false,
            unsearchable_dirs: false,
        }
    }

    fn walked(&self) -> WalkedRoot {
        WalkedRoot {
            path: self.path.clone(),
            role: self.role.to_vec(),
            excluded: self.excluded(),
            excluded_dirs: self.excluded_dirs.clone(),
            rules: self.stamp_rules(),
        }
    }
}

fn tree_digest(
    roots: Vec<TreeRoot<'_>>,
    file_hasher: &FileHasher<'_>,
    max_entries: usize,
) -> Option<String> {
    tree_digest_memoised(
        roots,
        file_hasher,
        max_entries,
        &crate::config::probe_memo_dir_for(&file_hasher.invocation_env).ok()?,
        std::time::SystemTime::now(),
    )
}

/// How long a root that ran past its entry budget is taken to still be past
/// it. The answer only ever withholds a digest, which leaves the unit on the
/// pre-pass, so a stale answer costs a shortcut, never a wrong key.
pub(crate) const OVERSIZED_TREE_TTL: std::time::Duration = std::time::Duration::from_secs(60 * 60);

/// The marker recording that `root` holds more than `max_entries` entries
/// once the directories named in `excluded_dirs` are left out.
fn oversized_tree_marker(
    memo_dir: &Path,
    root: &Path,
    excluded_dirs: &[std::ffi::OsString],
    max_entries: usize,
) -> PathBuf {
    let mut hasher = blake3::Hasher::new();
    hasher.update(root.as_os_str().as_encoded_bytes());
    hasher.update(&max_entries.to_le_bytes());
    for name in excluded_dirs {
        fold_field(&mut hasher, b"excluded_dir:", name.as_encoded_bytes());
    }
    memo_dir
        .join("oversized-trees")
        .join(&hasher.finalize().to_hex()[..32])
}

/// The marker recording that `roots` together hold more than `max_entries`
/// entries, though each of them fits: a workspace and a unit's `OUT_DIR`.
fn oversized_roots_marker(memo_dir: &Path, roots: &[WalkedRoot], max_entries: usize) -> PathBuf {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"kache-oversized-roots-v1\n");
    for root in roots {
        fold_field(
            &mut hasher,
            b"root:",
            root.path.as_os_str().as_encoded_bytes(),
        );
        for name in &root.excluded_dirs {
            fold_field(&mut hasher, b"excluded_dir:", name.as_encoded_bytes());
        }
    }
    hasher.update(&max_entries.to_le_bytes());
    memo_dir
        .join("oversized-trees")
        .join(&hasher.finalize().to_hex()[..32])
}

/// Whether `marker` was written less than [`OVERSIZED_TREE_TTL`] before
/// `now`. A marker from the future counts as fresh.
pub(crate) fn marked_recently(marker: &Path, now: std::time::SystemTime) -> bool {
    std::fs::metadata(marker)
        .and_then(|metadata| metadata.modified())
        .is_ok_and(|marked| {
            now.duration_since(marked)
                .map_or(true, |age| age < OVERSIZED_TREE_TTL)
        })
}

/// Write `marker`, if it can be written.
fn write_marker(marker: &Path) {
    if let Some(parent) = marker.parent() {
        let _ = std::fs::create_dir_all(parent).and_then(|()| std::fs::write(marker, b""));
    }
}

/// The version of [`crate_tree_fold`]'s digest, which a memoised digest is
/// recorded for.
const TREE_DIGEST_VERSION: &[u8] = b"kache-crate-tree-v1\n";

/// The version of the digest of several roots, folded from the digest of
/// each.
const TREE_ROOTS_VERSION: &[u8] = b"kache-crate-tree-roots-v1\n";

/// [`tree_digest`] with its memos in `memo_dir`.
///
/// One stat walk per root stamps it and enforces the budget without reading
/// a file. A root that alone runs past the budget is remembered for
/// [`OVERSIZED_TREE_TTL`]: a workspace root can be a whole monorepo. So are
/// roots that only together run past it, without marking either one.
///
/// Each root is memoised alone: a new target directory gives every `OUT_DIR`
/// a new stamp, and the workspace beside it keeps its memo. While a root has
/// the stamp its digest was recorded under
/// ([`crate::tree_stamp::TreeStamp::memo_key`]), that digest is the answer;
/// otherwise every file in it is hashed, and the digest is recorded
/// once the root has settled ([`crate::tree_stamp::TreeStamp::settled_at`]).
/// Several roots' digests fold into one. The walks go to `file_hasher` for
/// the guard ([`tree_guard_of`]).
fn tree_digest_memoised(
    mut roots: Vec<TreeRoot<'_>>,
    file_hasher: &FileHasher<'_>,
    max_entries: usize,
    memo_dir: &Path,
    now: std::time::SystemTime,
) -> Option<String> {
    for root in &mut roots {
        root.path = file_hasher.invocation_env.resolve(&root.path)?;
        root.own = own_dirs_within(&root.path, &file_hasher.own_dirs);
    }
    if roots.iter().any(|root| {
        marked_recently(
            &oversized_tree_marker(memo_dir, &root.path, &root.excluded_dirs, max_entries),
            now,
        )
    }) {
        return None;
    }
    let walked: Vec<WalkedRoot> = roots.iter().map(TreeRoot::walked).collect();
    let together = oversized_roots_marker(memo_dir, &walked, max_entries);
    if marked_recently(&together, now) {
        return None;
    }
    let stamps = match stamp_roots(&walked, max_entries) {
        Ok(stamps) => stamps,
        Err(StampRefusal::TooLarge(index)) => {
            write_marker(&oversized_tree_marker(
                memo_dir,
                &walked[index].path,
                &walked[index].excluded_dirs,
                max_entries,
            ));
            return None;
        }
        Err(StampRefusal::TooLargeTogether) => {
            write_marker(&together);
            return None;
        }
        Err(StampRefusal::Unwalkable) => return None,
    };
    let total: usize = stamps.iter().map(|root| root.entries).sum();
    let mut digests = Vec::with_capacity(roots.len());
    let mut walks = Vec::with_capacity(roots.len());
    for ((root, walked), stamped) in roots.iter().zip(walked).zip(stamps) {
        let walk = GuardWalk {
            root: walked,
            max_entries,
            stamp: stamped.stamp.clone(),
        };
        // A read may spend what the other roots leave of the budget.
        let budget = max_entries - (total - stamped.entries);
        digests.push(root_digest(
            root,
            &walk,
            &stamped,
            budget,
            file_hasher,
            memo_dir,
            now,
        )?);
        walks.push(walk);
    }
    for walk in walks {
        file_hasher.note_tree_walk(walk);
    }
    if let [digest] = digests.as_slice() {
        return Some(digest.clone());
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(TREE_ROOTS_VERSION);
    for digest in &digests {
        fold_field(&mut hasher, b"digest:", digest.as_bytes());
    }
    Some(hasher.finalize().to_hex().to_string())
}

/// The digest of `root`, which `walk` stamped: the memoised one while the
/// stamp holds, otherwise a hash of every file within `budget` entries.
fn root_digest(
    root: &TreeRoot<'_>,
    walk: &GuardWalk,
    stamped: &StampedRoot,
    budget: usize,
    file_hasher: &FileHasher<'_>,
    memo_dir: &Path,
    now: std::time::SystemTime,
) -> Option<String> {
    let stamp = &stamped.stamp;
    let memo = tree_digest_memo(memo_dir, root);
    let trace_lookup = crate::phase_trace::phase("tree_memo_lookup");
    let memoised = crate::tree_stamp::memoised_digest(&memo, stamp.memo_key());
    drop(trace_lookup);
    if let Some(digest) = memoised
        .filter(|digest| digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        crate::phase_trace::decision("tree_memo", "hit");
        return Some(digest);
    }
    crate::phase_trace::decision("tree_memo", "miss");
    let fold_key = (memo.clone(), stamp.memo_key().to_owned(), budget);
    let fold = move || -> TreeFold {
        let mut budget = budget;
        // A batch result is keyed by path; retain the exact queried fingerprint
        // as well, so the later content walk cannot use a row for another stamp.
        let trace_batch = crate::phase_trace::phase("tree_memo_batch");
        let mut hashes = file_hasher.memoised_hashes(stamped.small_files.iter());
        drop(trace_batch);
        let memoised: HashMap<FileFingerprint, String> = stamped
            .small_files
            .iter()
            .filter_map(|stamp| hashes.remove(&stamp.path).map(|hash| (stamp.clone(), hash)))
            .collect();
        let mut hasher = blake3::Hasher::new();
        hasher.update(TREE_DIGEST_VERSION);
        fold_field(&mut hasher, b"root:", root.role);
        // Only when set, so a tree without exclusions keeps its digest.
        for name in &root.excluded_dirs {
            fold_field(&mut hasher, b"excluded_dir:", name.as_encoded_bytes());
        }
        let excluded = root.excluded();
        let _trace_fold = crate::phase_trace::phase("tree_fold");
        let Some(unread) = crate_tree_fold(
            &root.path,
            &root.path,
            GuardSkips {
                paths: &excluded,
                dir_names: &root.excluded_dirs,
            },
            root.skips_build_dirs,
            &GuardFileHashes {
                hasher: file_hasher,
                memoised,
            },
            &mut hasher,
            &mut budget,
        ) else {
            return TreeFold {
                digest: None,
                recorded: false,
            };
        };
        let digest = hasher.finalize().to_hex().to_string();
        // The stamp counts what its walk could not list or stat, and changes
        // once that can be read. It shows neither a failure the fold alone
        // met, nor a file becoming readable where there is no change time.
        let stamped = Unread {
            entries: stamp.unreadable,
            files: 0,
        };
        let recorded = unread == stamped && memoise_tree_digest(&memo, walk, stamp, &digest, now);
        TreeFold {
            digest: Some(digest),
            recorded,
        }
    };
    // Units of one workspace miss together when its tree changes, and each
    // would fold the same bytes. A unit that arrives while another folds
    // waits for that fold and takes its digest when the memo took it too: the
    // memo would have answered the unit with the same digest a moment later.
    // A fold the memo refused, of a tree that moved or of something the stamp
    // walk had read and the fold could not, is its unit's alone, and the
    // others fold as they always have.
    let folded = if stamp.settled_at(now) {
        TREE_FOLDS.run(&fold_key, fold, |folded| folded.recorded)
    } else {
        fold()
    };
    folded.digest
}

/// What one content fold of a root gave.
#[derive(Clone)]
struct TreeFold {
    /// `None` when the root could not be listed or ran past its budget.
    digest: Option<String>,
    /// Whether the digest was one for the memo ([`memoise_tree_digest`]):
    /// the fold read what the stamp walk had and every file, and the tree
    /// kept its stamp meanwhile.
    recorded: bool,
}

/// Content folds under way, keyed by memo file, stamp and entry budget.
static TREE_FOLDS: std::sync::LazyLock<
    crate::walk_flight::JoinFlight<(PathBuf, String, usize), TreeFold>,
> = std::sync::LazyLock::new(crate::walk_flight::JoinFlight::new);

/// Record `digest` at `memo` under the memo key of `stamp`, the stamp `walk`
/// gave before the files were read. A tree written in the last moments could
/// be written again within the same timestamp tick, keeping its stamp with
/// other bytes, so it has to have settled. A tree that moved while it was
/// read has a digest of no state it was in, so the walk has to give the same
/// stamp again, the root's own times included: they show a name that came
/// and went meanwhile.
///
/// On Unix a lookup needs only the same entries. The root's own times also
/// move when a name it leaves out, such as the target directory, is created
/// or removed, and every entry the digest read stays as it was.
///
/// Returns whether the digest met that rule, and so was recorded.
fn memoise_tree_digest(
    memo: &Path,
    walk: &GuardWalk,
    stamp: &crate::tree_stamp::TreeStamp,
    digest: &str,
    now: std::time::SystemTime,
) -> bool {
    let recorded = stamp.settled_at(now) && walk.holds();
    if recorded {
        crate::tree_stamp::record_digest(memo, stamp.memo_key(), digest);
    }
    recorded
}

/// Where the digest of `root` is memoised: one file per root, so every unit
/// of a workspace shares one for the workspace.
fn tree_digest_memo(memo_dir: &Path, root: &TreeRoot<'_>) -> PathBuf {
    let mut hasher = blake3::Hasher::new();
    hasher.update(TREE_DIGEST_VERSION);
    fold_field(
        &mut hasher,
        b"path:",
        root.path.as_os_str().as_encoded_bytes(),
    );
    fold_field(&mut hasher, b"role:", root.role);
    for name in root.skipped {
        fold_field(&mut hasher, b"skipped:", name.as_bytes());
    }
    for name in &root.excluded_dirs {
        fold_field(&mut hasher, b"excluded_dir:", name.as_encoded_bytes());
    }
    fold_field(
        &mut hasher,
        b"build_dirs:",
        if root.skips_build_dirs { b"1" } else { b"0" },
    );
    memo_dir
        .join("tree-digests")
        .join(&hasher.finalize().to_hex()[..32])
}

/// The paths of `own`, Kache's own directories and what Cargo writes in its
/// home, that lie below `root`, spelled as a walk of `root` meets them. A
/// build writes to them while units compile, and GitLab CI caches only paths
/// inside the project, so a guard that walked them would move with every
/// store and could run past its budget. A path spelled through a link is
/// matched by its resolved path.
fn own_dirs_within(root: &Path, own: &[PathBuf]) -> Vec<PathBuf> {
    if own.is_empty() {
        return Vec::new();
    }
    let resolved_root = std::fs::canonicalize(root).ok();
    own.iter()
        .filter_map(|dir| {
            let rest = dir
                .strip_prefix(root)
                .ok()
                .or_else(|| dir.strip_prefix(resolved_root.as_deref()?).ok())?;
            (!rest.as_os_str().is_empty()).then(|| root.join(rest))
        })
        .collect()
}

/// Is `manifest_dir` an extracted registry package (`<CARGO_HOME>/registry/src/<index>/<pkg>`)?
pub(crate) fn is_registry_package(manifest_dir: &Path) -> bool {
    let mut components = manifest_dir.components().rev();
    let _package = components.next();
    let _index = components.next();
    let src = components.next();
    let registry = components.next();
    matches!(
        (src, registry),
        (Some(std::path::Component::Normal(src)), Some(std::path::Component::Normal(registry)))
            if src == "src" && registry == "registry"
    )
}

/// `<CARGO_HOME>/registry/src` for a registry package, the directory every
/// extracted package lives under whichever checkout builds it.
fn registry_src_root(manifest_dir: &Path) -> Option<&Path> {
    if !is_registry_package(manifest_dir) {
        return None;
    }
    manifest_dir.parent()?.parent()
}

struct GuardFileHashes<'a, 'db> {
    hasher: &'a FileHasher<'db>,
    memoised: HashMap<FileFingerprint, String>,
}

/// What a content fold of a tree could not read.
#[derive(Debug, Default, PartialEq, Eq)]
struct Unread {
    /// Directories it could not list and entries it could not stat, as the
    /// stamp walk counts them ([`crate::tree_stamp::TreeStamp::unreadable`]).
    entries: usize,
    /// Files whose content it could not read. A stamp walk opens none.
    files: usize,
}

/// Fold the entries under `directory` by path, kind and content. A symlink
/// counts by its text and is not followed. With `skips_build_dirs`, a
/// directory below `root` that Cargo tagged as its build directory counts by
/// its tag alone. Below `root`, what cannot be read counts as unreadable: a
/// proc macro this process starts cannot read it either. The fold says how
/// much that was, and gives `None` for a root it could not list or a tree
/// past `budget`.
fn crate_tree_fold(
    root: &Path,
    directory: &Path,
    excluded: GuardSkips<'_>,
    skips_build_dirs: bool,
    files: &GuardFileHashes<'_, '_>,
    hasher: &mut blake3::Hasher,
    budget: &mut usize,
) -> Option<Unread> {
    let listed = std::fs::read_dir(directory)
        .and_then(|entries| entries.collect::<std::io::Result<Vec<_>>>());
    let mut entries = match listed {
        Ok(entries) => entries,
        Err(_) if directory != root => {
            fold_field(hasher, b"unreadable:", b"");
            return Some(Unread {
                entries: 1,
                files: 0,
            });
        }
        Err(_) => return None,
    };
    entries.sort_by_key(std::fs::DirEntry::file_name);
    if skips_build_dirs && directory != root {
        crate::tree_stamp::keep_only_build_tag(&mut entries);
    }
    let mut unread = Unread::default();
    for entry in entries {
        let path = entry.path();
        if excluded.skips(&path, &entry) {
            continue;
        }
        *budget = budget.checked_sub(1)?;
        let relative = path.strip_prefix(root).ok()?;
        fold_field(hasher, b"path:", relative.as_os_str().as_encoded_bytes());
        // A memo row settles against the clock before this content walk's
        // fresh stat, never against metadata from the earlier stamp walk.
        let observed_ns = wall_clock_ns();
        // An entry's stat and link read fail as one, as the stamp walk counts
        // them.
        let read = std::fs::symlink_metadata(&path).and_then(|metadata| {
            let link = metadata
                .file_type()
                .is_symlink()
                .then(|| std::fs::read_link(&path))
                .transpose()?;
            Ok((metadata, link))
        });
        let Ok((metadata, link)) = read else {
            fold_field(hasher, b"unreadable:", b"");
            unread.entries += 1;
            continue;
        };
        if let Some(target) = link {
            fold_field(hasher, b"symlink:", target.as_os_str().as_encoded_bytes());
        } else if metadata.is_dir() {
            fold_field(hasher, b"dir:", b"");
            let below = crate_tree_fold(
                root,
                &path,
                excluded,
                skips_build_dirs,
                files,
                hasher,
                budget,
            )?;
            unread.entries += below.entries;
            unread.files += below.files;
        } else if metadata.is_file() {
            match files.hasher.guard_file_hash_from_metadata(
                &path,
                &metadata,
                observed_ns,
                &files.memoised,
            ) {
                Ok(hash) => fold_field(hasher, b"file:", hash.as_bytes()),
                Err(_) => {
                    fold_field(hasher, b"unreadable:", b"");
                    unread.files += 1;
                }
            }
        } else {
            fold_field(hasher, b"other:", b"");
        }
    }
    Some(unread)
}

thread_local! {
    /// May the key refuse to discover a closure it has no record of, so the
    /// wrapper compiles first and keys from the dep-info rustc emits?
    static DEFER_DISCOVERY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// May the key also defer when a hit is possible, because the wrapper
    /// will stop the compile if the emitted closure keys to a stored entry?
    static COMPILE_WHILE_KEYING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A closure handed in by the wrapper after such a compile: the next key
    /// computation uses it instead of a record or a pre-pass.
    static PROVIDED_DEP_INFO: std::cell::RefCell<Option<(DepInfo, Option<TreeGuard>)>> = const { std::cell::RefCell::new(None) };
}

/// Own discovery state for one synchronous compiler invocation on this thread.
/// Nested scopes restore their parent on drop, including during unwinding.
/// Keep the scope on its thread and outside async suspension points.
pub(crate) struct InvocationKeyScope {
    defer_discovery: bool,
    compile_while_keying: bool,
    provided_dep_info: Option<(DepInfo, Option<TreeGuard>)>,
    remote_rows: Option<RemoteRows>,
    compiled_remaps: Option<CompiledRemaps>,
    _thread_bound: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl InvocationKeyScope {
    pub(crate) fn enter() -> Self {
        Self {
            defer_discovery: DEFER_DISCOVERY.with(|cell| cell.replace(false)),
            compile_while_keying: COMPILE_WHILE_KEYING.with(|cell| cell.replace(false)),
            provided_dep_info: PROVIDED_DEP_INFO.with(|cell| cell.replace(None)),
            remote_rows: REMOTE_ROWS.with(|cell| cell.replace(None)),
            compiled_remaps: COMPILED_REMAPS.with(|cell| cell.replace(None)),
            _thread_bound: std::marker::PhantomData,
        }
    }
}

impl Drop for InvocationKeyScope {
    fn drop(&mut self) {
        DEFER_DISCOVERY.with(|cell| cell.set(self.defer_discovery));
        COMPILE_WHILE_KEYING.with(|cell| cell.set(self.compile_while_keying));
        let discarded_dep_info =
            PROVIDED_DEP_INFO.with(|cell| cell.replace(self.provided_dep_info.take()));
        let discarded_remote = REMOTE_ROWS.with(|cell| cell.replace(self.remote_rows.take()));
        COMPILED_REMAPS.with(|cell| *cell.borrow_mut() = self.compiled_remaps.take());
        // Release callback captures after every slot has been restored and
        // outside the RefCell borrow, so their destructors can observe it.
        drop((discarded_dep_info, discarded_remote));
    }
}

/// The key stopped before discovering the closure, and the wrapper compiles
/// first (see [`set_defer_discovery`]). With `miss_certain`, no entry for the
/// unit can exist; without it, the wrapper keys from the dep-info the compile
/// writes early and stops the compile on a hit ([`set_compile_while_keying`]).
#[derive(Debug)]
pub struct DeferredDiscovery {
    pub miss_certain: bool,
}

impl std::fmt::Display for DeferredDiscovery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("closure discovery deferred until after the compile")
    }
}

impl std::error::Error for DeferredDiscovery {}

/// Allow (or forbid) deferring closure discovery for keys computed on this
/// thread. With no record and no remote to consult, a miss is certain, so
/// the dep-info pre-pass would only repeat what the compile is about to
/// emit; the wrapper compiles, hands the emitted closure to
/// [`provide_dep_info`] and keys again.
pub fn set_defer_discovery(allowed: bool) {
    DEFER_DISCOVERY.with(|cell| cell.set(allowed));
}

/// Also defer when an entry could exist: the pre-pass would take as long as
/// the compile takes to write its own dep-info, so the wrapper starts the
/// compile, keys from that dep-info, and stops the compile if the key hits.
/// Only meaningful with [`set_defer_discovery`] on.
pub fn set_compile_while_keying(allowed: bool) {
    COMPILE_WHILE_KEYING.with(|cell| cell.set(allowed));
}

/// Use `dep_info` for the next key computed on this thread.
///
/// `tree` is the tree guard the deferred computation took before the
/// compile ([`KeyOutputs::tree_guard`]). It rides with the emitted closure,
/// so a changed tree still rejects that prediction rather than blessing old
/// inputs with a new digest.
pub fn provide_dep_info(dep_info: DepInfo, tree: Option<TreeGuard>) {
    PROVIDED_DEP_INFO.with(|cell| *cell.borrow_mut() = Some((dep_info, tree)));
}

/// Is a closure from [`provide_dep_info`] waiting for the next key? It came
/// from a compile, so that key must arm the too-new guard: an input written
/// since may not be what the compiler read.
pub fn dep_info_provided() -> bool {
    PROVIDED_DEP_INFO.with(|cell| cell.borrow().is_some())
}

/// The files of the closure [`provide_dep_info`] left for the next key,
/// spelled as [`FileFingerprint`] records their paths.
pub(crate) fn provided_dep_info_sources_for(
    file_hasher: &FileHasher<'_>,
) -> Option<std::collections::HashSet<String>> {
    PROVIDED_DEP_INFO.with(|cell| {
        cell.borrow().as_ref().and_then(|(dep_info, _)| {
            dep_info
                .source_files
                .iter()
                .map(|path| {
                    Some(
                        file_hasher
                            .resolve_path(path)
                            .ok()?
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect::<Option<_>>()
        })
    })
}

/// The closure rustc wrote to `path` during the compile whose crate root is
/// `source_file`: the same content the pre-pass reads from its own output.
#[cfg(test)]
pub fn dep_info_from_emitted(path: &Path, source_file: &Path) -> Result<DepInfo> {
    dep_info_from_emitted_for(path, source_file, &InvocationEnv::capture())
}

pub(crate) fn dep_info_from_emitted_for(
    path: &Path,
    source_file: &Path,
    env: &InvocationEnv,
) -> Result<DepInfo> {
    let path = env
        .resolve(path)
        .context("dep-info path requires the invocation working directory")?;
    let content = read_dep_info_file(&path)?;
    let mut source_files = parse_dep_info(&content);
    if source_files.is_empty() {
        source_files.push(source_file.to_path_buf());
    }
    let env_deps = parse_env_dep_info(&content);
    Ok(DepInfo {
        source_files,
        env_deps,
    })
}

/// Stable identity for one dep-info source path.
///
/// Cargo/worktree-local roots use the same rule rustc receives through
/// `--remap-path-prefix`. Keep the dep-info spelling intact: canonicalizing a
/// symlink would merge two spellings even though rustc may embed them
/// differently through `file!()` or debug info. An unmodeled spelling stays
/// deliberately path-local through an opaque, lossless-OS-byte digest.
pub(crate) fn source_path_identity(
    file: &Path,
    path_normalizer: &PathNormalizer,
) -> Result<Vec<u8>> {
    if let Some(identity) = path_normalizer.source_path_identity(file) {
        return Ok(identity);
    }

    // Preserve the exact dep-info OS representation before hashing. Lossy
    // UTF-8, NFC normalization, or canonicalization can merge distinct source
    // spellings and recreate #760.
    let mut opaque = blake3::Hasher::new();
    opaque.update(b"kache-source-path-v1\0");
    opaque.update(&env_os_key_bytes(file.as_os_str()));
    Ok(format!("<OPAQUE_PATH>/{}", opaque.finalize().to_hex()).into_bytes())
}

/// One rustc unit's dependency closure, as far as a cross-host registry key
/// needs to see it. Paths keep the spelling dep-info recorded.
pub(crate) struct UnitClosure<'a> {
    pub(crate) crate_name: Option<&'a str>,
    pub(crate) crate_types: &'a [String],
    pub(crate) externs: &'a [crate::args::ExternDep],
    pub(crate) sources: &'a [PathBuf],
    pub(crate) manifest_dir: Option<&'a Path>,
    pub(crate) out_dir: Option<&'a Path>,
    pub(crate) skip_remap: bool,
}

/// `registry/src` for a registry package whose closure can share a key across
/// hosts. `None` keeps today's path identity: a build script, a proc-macro,
/// an empty closure, or a source that is not a file inside an extracted
/// package.
pub(crate) fn host_neutral_registry_root(unit: &UnitClosure<'_>) -> Option<PathBuf> {
    if unit.skip_remap || unit.out_dir.is_some() {
        return None;
    }
    if unit.crate_name == Some("build_script_build") {
        return None;
    }
    if unit.crate_types.iter().any(|ty| ty == "proc-macro") {
        return None;
    }
    if has_dylib_extern(unit.externs) {
        return None;
    }
    let manifest_dir = unit.manifest_dir?;
    let registry = registry_src_root(manifest_dir)?.to_path_buf();
    if unit.sources.is_empty() {
        return None;
    }
    for source in unit.sources {
        if source_carries_build_script(source)
            || registry_relative_slash(source, &registry).is_none()
        {
            return None;
        }
    }
    Some(registry)
}

/// Host-neutral only when the closure qualifies and this key can publish the
/// remaps the compiler will actually apply. An emitted closure was compiled
/// with the ordinary remap set.
pub(crate) fn applicable_host_neutral_root(
    emitted: bool,
    names_unit: bool,
    unit: &UnitClosure<'_>,
) -> Option<PathBuf> {
    if emitted || !names_unit {
        return None;
    }
    host_neutral_registry_root(unit)
}

pub(crate) fn unit_can_publish_remaps(
    crate_name: Option<&str>,
    source_file: Option<&Path>,
) -> bool {
    crate_name.is_some() && source_file.is_some()
}

fn slash_form(path: &Path) -> Option<String> {
    Some(path.to_str()?.replace('\\', "/"))
}

/// Slash-separated path of `file` under `registry_src` (`index/pkg/src/lib.rs`).
/// `None` unless the path is a file at least one directory inside a package,
/// with no `.`, `..`, or empty component. Separators in either spelling match.
fn registry_relative_slash(file: &Path, registry_src: &Path) -> Option<String> {
    let file = slash_form(file)?;
    let mut root = slash_form(registry_src)?;
    while root.ends_with('/') {
        root.pop();
    }
    if root.is_empty() {
        return None;
    }
    let rest = file.strip_prefix(&root)?;
    let rest = rest.strip_prefix('/')?;
    if rest.is_empty() {
        return None;
    }
    let parts: Vec<&str> = rest.split('/').collect();
    if parts.len() < 3 {
        return None;
    }
    if parts
        .iter()
        .any(|part| part.is_empty() || *part == "." || *part == "..")
    {
        return None;
    }
    Some(rest.to_string())
}

fn source_carries_build_script(file: &Path) -> bool {
    let Some(slash) = slash_form(file) else {
        return false;
    };
    let parts: Vec<&str> = slash.split('/').filter(|part| !part.is_empty()).collect();
    if parts.last() == Some(&"build.rs") {
        return true;
    }
    // `out` anywhere after a `build` directory, not that directory itself.
    parts
        .split(|part| *part == "build")
        .skip(1)
        .any(|tail| tail.contains(&"out"))
}

fn registry_source_key_material(file: &Path, registry_src: &Path) -> Option<Vec<u8>> {
    let relative = registry_relative_slash(file, registry_src)?;
    let mut material = b"registry-src/".to_vec();
    material.extend_from_slice(relative.as_bytes());
    Some(material)
}

/// Key material for one source. A registry unit that qualifies uses the slash
/// path under `registry/src`. Anything else keeps [`source_path_identity`].
pub(crate) fn keyed_source_path(
    file: &Path,
    registry_src: Option<&Path>,
    normalizer: &PathNormalizer,
) -> Result<Vec<u8>> {
    if let Some(registry_src) = registry_src
        && let Some(material) = registry_source_key_material(file, registry_src)
    {
        return Ok(material);
    }
    source_path_identity(file, normalizer)
}

/// `rustc -vV` text folded into the key. `drop_host` removes lines whose
/// first non-space text is `host:`.
pub(crate) fn rustc_version_key_text(version: &str, drop_host: bool) -> String {
    if !drop_host {
        return version.to_string();
    }
    let mut out = String::new();
    for line in version.split_inclusive('\n') {
        if line.trim_start().starts_with("host:") {
            continue;
        }
        out.push_str(line);
    }
    out
}

fn hash_rustc_version_for_unit<H: KeyFold>(
    hasher: &mut H,
    version: &str,
    drop_host: bool,
    namespace: bool,
) {
    let text = rustc_version_key_text(version, drop_host);
    hasher.update(b"rustc_version:");
    hasher.update(text.as_bytes());
    hasher.update(b"\n");
    if namespace {
        fold_field(hasher, b"host_neutral_sources.v2:", b"1");
    }
}

/// `(drop host line, fold host_neutral_sources.v2)`. The namespace stays when
/// remaps were already applied, even if this key does not drop the host line.
pub(crate) fn host_neutral_version_flags(neutral: bool, provisional_remaps: bool) -> (bool, bool) {
    (neutral, neutral || provisional_remaps)
}

/// `--remap-path-prefix` for every directory from `registry_src` down to each
/// source's parent. `FROM` uses `host_sep` and ends with it. `TO` is
/// `/kache/.cargo/registry/src/.../`, the shape the base remaps give a
/// registry path, so the matched separator is consumed. Longest last.
pub(crate) fn registry_directory_remaps(
    registry_src: &Path,
    sources: &[PathBuf],
    host_sep: char,
) -> Vec<String> {
    let Some(root_slash) = slash_form(registry_src) else {
        return Vec::new();
    };
    let root_slash = root_slash.trim_end_matches('/').to_string();
    let mut dirs = std::collections::BTreeSet::<(usize, String, String)>::new();
    for source in sources {
        let Some(relative) = registry_relative_slash(source, registry_src) else {
            continue;
        };
        push_registry_dir(&mut dirs, &root_slash, "", host_sep);
        let parts: Vec<&str> = relative.split('/').collect();
        let mut rel_dir = String::new();
        for part in parts.iter().take(parts.len().saturating_sub(1)) {
            if !rel_dir.is_empty() {
                rel_dir.push('/');
            }
            rel_dir.push_str(part);
            push_registry_dir(&mut dirs, &root_slash, &rel_dir, host_sep);
        }
    }
    dirs.into_iter()
        .map(|(_, from, to)| format!("--remap-path-prefix={from}={to}"))
        .collect()
}

/// Where registry sources land in debug info and panic paths: the same place
/// the base `<CARGO_HOME>` remap puts them, which samply resolves to crates.io.
const REGISTRY_REMAP_TARGET: &str = "/kache/.cargo/registry/src";

fn push_registry_dir(
    dirs: &mut std::collections::BTreeSet<(usize, String, String)>,
    root_slash: &str,
    rel_dir: &str,
    host_sep: char,
) {
    let from_rel = rel_dir.replace('/', &host_sep.to_string());
    let mut from = root_slash.replace('/', &host_sep.to_string());
    if !from.ends_with(host_sep) {
        from.push(host_sep);
    }
    if !from_rel.is_empty() {
        from.push_str(&from_rel);
        if !from.ends_with(host_sep) {
            from.push(host_sep);
        }
    }
    let to = if rel_dir.is_empty() {
        format!("{REGISTRY_REMAP_TARGET}/")
    } else {
        format!("{REGISTRY_REMAP_TARGET}/{rel_dir}/")
    };
    dirs.insert((from.len(), from, to));
}

/// Give a `/rustc/<hash>` remap a trailing slash on both sides, using the
/// separator `FROM` already uses. Other arguments stay as they are.
pub(crate) fn slash_terminate_rust_src_remap(arg: &str) -> String {
    let Some(body) = arg.strip_prefix("--remap-path-prefix=") else {
        return arg.to_string();
    };
    let Some((from, to)) = body.split_once('=') else {
        return arg.to_string();
    };
    if !to.starts_with("/rustc/") {
        return arg.to_string();
    }
    let mut to = to.to_string();
    if !to.ends_with('/') {
        to.push('/');
    }
    let mut from = from.to_string();
    let sep = if from.contains('\\') { '\\' } else { '/' };
    if !from.ends_with(sep) {
        from.push(sep);
    }
    format!("--remap-path-prefix={from}={to}")
}

pub(crate) fn host_neutral_remap_list(
    base: Vec<String>,
    registry_remaps: &[String],
) -> Vec<String> {
    let mut out: Vec<String> = base
        .into_iter()
        .map(|arg| slash_terminate_rust_src_remap(&arg))
        .collect();
    out.extend(registry_remaps.iter().cloned());
    out
}

/// Remap arguments for one rustc invocation. `skip_remap` injects nothing.
/// `host_neutral_extra` of `Some` slash-terminates rust-src and appends the
/// registry directories, including when that list is empty.
pub(crate) fn rustc_remap_args(
    skip_remap: bool,
    base: Vec<String>,
    host_neutral_extra: Option<&[String]>,
) -> Vec<String> {
    if skip_remap {
        return Vec::new();
    }
    match host_neutral_extra {
        Some(extra) => host_neutral_remap_list(base, extra),
        None => base,
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HostNeutralDecision {
    Unknown,
    Off,
    Remaps(Vec<String>),
}

struct HostNeutralPlan {
    crate_name: String,
    source_file: PathBuf,
    decision: HostNeutralDecision,
}

thread_local! {
    static HOST_NEUTRAL_PLAN: RefCell<Option<HostNeutralPlan>> = const { RefCell::new(None) };
}

pub(crate) fn clear_host_neutral_decision() {
    HOST_NEUTRAL_PLAN.with(|cell| *cell.borrow_mut() = None);
}

/// `None` records that this unit keeps today's remaps. `Some` records the
/// registry directory remaps. No plan is published when the unit has no
/// crate name or source file to match at compile time.
pub(crate) fn publish_host_neutral_decision(args: &RustcArgs, remaps: Option<Vec<String>>) {
    let (Some(crate_name), Some(source_file)) =
        (args.crate_name.as_deref(), args.source_file.as_deref())
    else {
        return;
    };
    let decision = match remaps {
        Some(remaps) => HostNeutralDecision::Remaps(remaps),
        None => HostNeutralDecision::Off,
    };
    HOST_NEUTRAL_PLAN.with(|cell| {
        *cell.borrow_mut() = Some(HostNeutralPlan {
            crate_name: crate_name.to_string(),
            source_file: source_file.to_path_buf(),
            decision,
        });
    });
}

pub(crate) fn take_host_neutral_decision(args: &RustcArgs) -> HostNeutralDecision {
    let (Some(crate_name), Some(source_file)) =
        (args.crate_name.as_deref(), args.source_file.as_deref())
    else {
        return HostNeutralDecision::Unknown;
    };
    HOST_NEUTRAL_PLAN.with(|cell| {
        let matches = cell
            .borrow()
            .as_ref()
            .is_some_and(|plan| plan.crate_name == crate_name && plan.source_file == source_file);
        if !matches {
            return HostNeutralDecision::Unknown;
        }
        cell.borrow_mut()
            .take()
            .map(|plan| plan.decision)
            .unwrap_or(HostNeutralDecision::Unknown)
    })
}

pub(crate) fn host_neutral_extra_remaps(decision: HostNeutralDecision) -> Option<Vec<String>> {
    match decision {
        HostNeutralDecision::Remaps(remaps) => Some(remaps),
        HostNeutralDecision::Off | HostNeutralDecision::Unknown => None,
    }
}

/// Remaps for this compile. Skipping remap does not consume a plan that
/// belongs to a later compile of the same unit.
///
/// A compile that starts before its key has no plan. It repeats what an
/// earlier compile of the unit applied, or else takes the remaps of its whole
/// registry package, so the key its emitted closure gets can match a key
/// computed before compiling.
pub(crate) fn take_execute_remaps(args: &RustcArgs, skip_remap: bool) -> Option<Vec<String>> {
    if skip_remap {
        record_compiled_remaps(args, None);
        return None;
    }
    let remaps = match take_host_neutral_decision(args) {
        HostNeutralDecision::Unknown => match compiled_remaps(args) {
            Some(applied) => applied,
            None => provisional_registry_remaps(args),
        },
        decision => host_neutral_extra_remaps(decision),
    };
    record_compiled_remaps(args, remaps.clone());
    remaps
}

/// Most entries a package walk reads. Every key of a registry unit walks its
/// package, cache hits included; a larger package compiles without registry
/// remaps in every lane. About 99% of crates.io packages are smaller.
const MAX_PACKAGE_ENTRIES: usize = 1024;

struct CompiledRemaps {
    crate_name: String,
    source_file: PathBuf,
    remaps: Option<Vec<String>>,
}

thread_local! {
    static COMPILED_REMAPS: RefCell<Option<CompiledRemaps>> = const { RefCell::new(None) };
}

fn record_compiled_remaps(args: &RustcArgs, remaps: Option<Vec<String>>) {
    let (Some(crate_name), Some(source_file)) =
        (args.crate_name.as_deref(), args.source_file.as_deref())
    else {
        return;
    };
    COMPILED_REMAPS.with(|cell| {
        *cell.borrow_mut() = Some(CompiledRemaps {
            crate_name: crate_name.to_string(),
            source_file: source_file.to_path_buf(),
            remaps,
        });
    });
}

/// What the last compile of this unit applied, when one ran here.
fn compiled_remaps(args: &RustcArgs) -> Option<Option<Vec<String>>> {
    let (Some(crate_name), Some(source_file)) =
        (args.crate_name.as_deref(), args.source_file.as_deref())
    else {
        return None;
    };
    COMPILED_REMAPS.with(|cell| {
        cell.borrow()
            .as_ref()
            .filter(|seen| seen.crate_name == crate_name && seen.source_file == source_file)
            .map(|seen| seen.remaps.clone())
    })
}

/// The registry remaps the compile that emitted this unit's closure applied.
pub(crate) fn applied_registry_remaps(args: &RustcArgs) -> Option<Vec<String>> {
    compiled_remaps(args).flatten()
}

/// Whether `applied` holds every remap a key-first compile of this closure
/// would pass. Only then did each source take the same remap.
pub(crate) fn remaps_cover_closure(
    registry: &Path,
    sources: &[PathBuf],
    applied: &[String],
) -> bool {
    let applied: std::collections::HashSet<&str> = applied.iter().map(String::as_str).collect();
    registry_directory_remaps(registry, sources, std::path::MAIN_SEPARATOR)
        .iter()
        .all(|remap| applied.contains(remap.as_str()))
}

/// Registry remaps for every directory of the unit's package, for a compile
/// that starts before its closure is known. Extra directories change nothing
/// rustc writes: each path still takes its deepest directory's remap.
pub(crate) fn provisional_registry_remaps(args: &RustcArgs) -> Option<Vec<String>> {
    let (registry, manifest_dir) = registry_remap_unit(args)?;
    let placeholders: Vec<PathBuf> = package_directories(&manifest_dir, MAX_PACKAGE_ENTRIES)?
        .into_iter()
        .map(|dir| dir.join("_"))
        .collect();
    Some(registry_directory_remaps(
        &registry,
        &placeholders,
        std::path::MAIN_SEPARATOR,
    ))
}

/// `(registry/src, package)` for a unit that compiles with registry remaps
/// in every lane: a registry package that is not a build script or
/// proc-macro, has no `OUT_DIR` and no dylib extern. Whether its key is also
/// host-neutral depends on the closure.
pub(crate) fn registry_remap_unit(args: &RustcArgs) -> Option<(PathBuf, PathBuf)> {
    if args.skip_path_remap()
        || !unit_can_publish_remaps(args.crate_name.as_deref(), args.source_file.as_deref())
        || args.crate_name.as_deref() == Some("build_script_build")
        || args.crate_types.iter().any(|ty| ty == "proc-macro")
        || has_dylib_extern(&args.externs)
    {
        return None;
    }
    let env = args.invocation_env();
    if env.var_os("OUT_DIR").is_some() {
        return None;
    }
    let manifest_dir = PathBuf::from(env.var_os("CARGO_MANIFEST_DIR")?);
    let registry = registry_src_root(&manifest_dir)?.to_path_buf();
    Some((registry, manifest_dir))
}

/// `root` and every directory below it, without following links. `None`
/// past `limit` entries read or on any read error.
fn package_directories(root: &Path, limit: usize) -> Option<Vec<PathBuf>> {
    let mut found = vec![root.to_path_buf()];
    let mut next = 0;
    let mut read = 0;
    while let Some(dir) = found.get(next).cloned() {
        next += 1;
        for entry in std::fs::read_dir(&dir).ok()? {
            read += 1;
            if read > limit {
                return None;
            }
            let entry = entry.ok()?;
            if entry.file_type().ok()?.is_dir() {
                found.push(entry.path());
            }
        }
    }
    Some(found)
}

/// Identity of an explicit native search directory an rlib can bundle from.
///
/// Rlib native inputs beneath this unit's OUT_DIR are all content-keyed by
/// `native_scan_dirs`, including archive member names and timestamps. Rustc
/// bundles those members without recording their absolute search directory.
/// Linked outputs and framework/all search paths keep their normalized path,
/// profile name included.
/// Source files always use `source_path_identity`: rustc can expose their
/// spelling through file!(), caller locations and debug information.
pub(crate) fn out_dir_native_search_identity(
    args: &RustcArgs,
    path: &Path,
    out_dir: Option<&OsStr>,
) -> Option<Vec<u8>> {
    if args.is_test || !args.emits_rlib() || args.links_native_closure() || args.skip_path_remap() {
        return None;
    }
    // Below the profile directory when Cargo's layout names one, so a custom
    // profile shares the key; the search path itself is never baked.
    let root = args.profile_dir().or_else(|| args.target_dir())?;
    let out_dir = Path::new(out_dir?);
    if !out_dir.is_absolute() {
        return None;
    }
    // The root is resolved against the invocation, so this prefix match
    // also requires an absolute search path.
    let rest = path.strip_prefix(&root).ok()?;
    if rest.as_os_str().is_empty()
        || rest
            .components()
            .any(|c| !matches!(c, std::path::Component::Normal(_)))
    {
        return None;
    }
    // Use the same resolved containment as the native archive scan. A lexical
    // child can be a symlink to an unscanned directory outside this OUT_DIR.
    if dirs_under_for(&[path.to_path_buf()], out_dir, args.invocation_env()).is_empty() {
        return None;
    }
    Some(env_os_key_bytes(rest.as_os_str()))
}

/// The key spelling of a `-L` path.
///
/// A linker copies a shared library's SONAME and symbol versions into its
/// output, and the key reads no shared library but Apple's. A linked output
/// whose dir may hold one is keyed by the path alone, so two target dirs in
/// one workspace stay apart. The dir is read only when that changes the
/// spelling.
pub(crate) fn link_search_spelling(
    args: &RustcArgs,
    path: &str,
    path_normalizer: &PathNormalizer,
) -> String {
    let normalized = path_normalizer.normalize(path);
    if !args.invokes_linker() && !args.is_test {
        return normalized;
    }
    let path_only = path_normalizer.normalize_path_only(path);
    if path_only != normalized
        && args
            .resolve_invocation_path(Path::new(path))
            .is_none_or(|dir| may_hold_shared_library(&dir))
    {
        path_only
    } else {
        normalized
    }
}

/// Whether `dir` holds a file a linker could take as a shared library: one
/// named `*.so` or `*.so.*`, which can be a linker script or a dangling link,
/// an ELF shared object under any name, or a `*.dll`, which MinGW linkers
/// accept without an import library. What cannot be read counts.
fn may_hold_shared_library(dir: &Path) -> bool {
    let Ok(entries) = native_dir_entries(dir) else {
        return true;
    };
    entries.iter().any(|path| has_shared_library_name(path))
        || entries
            .iter()
            .any(|path| path.is_file() && is_elf_shared_object(path).unwrap_or(true))
}

fn has_shared_library_name(path: &Path) -> bool {
    path.file_name().is_some_and(|name| {
        let name = name.to_string_lossy();
        name.ends_with(".so")
            || name.contains(".so.")
            || name.to_ascii_lowercase().ends_with(".dll")
    })
}

/// Whether the file at `path` is an ELF file of type `ET_DYN`, in either byte
/// order.
fn is_elf_shared_object(path: &Path) -> std::io::Result<bool> {
    use std::io::Read;

    let mut header = Vec::new();
    std::fs::File::open(path)?
        .take(18)
        .read_to_end(&mut header)?;
    Ok(header.starts_with(b"\x7fELF") && matches!(header.get(16..), Some([3, 0] | [0, 3])))
}

/// The prediction identity of one rustc invocation, or `None` when there is
/// nothing to predict.
///
/// `None` when the invocation names no source file (no closure to discover),
/// or when the compiler's own version cannot be read — without it two
/// toolchains would share one record, and their closures need not match.
pub(crate) fn rustc_prediction_identity(args: &RustcArgs) -> Option<String> {
    rustc_prediction_identity_in_env(args, args.invocation_env().vars_os().collect())
}

fn rustc_prediction_identity_in_env(
    args: &RustcArgs,
    vars: Vec<(std::ffi::OsString, std::ffi::OsString)>,
) -> Option<String> {
    rustc_prediction_identity_with_args(args, vars, None)
}

fn rustc_prediction_identity_with_args(
    args: &RustcArgs,
    vars: Vec<(std::ffi::OsString, std::ffi::OsString)>,
    closure_args: Option<Vec<String>>,
) -> Option<String> {
    let source_file = args.source_file.as_ref()?;
    let rustc_version = get_rustc_version_for(&args.rustc, args.invocation_env()).ok()?;
    Some(prediction_identity_in_env(
        &PredictionIdentityParts {
            rustc_version: &rustc_version,
            inner_rustc: args.inner_rustc.as_deref(),
            current_dir: args.invocation_env().cwd(),
            source_file,
            closure_args: &closure_args
                .unwrap_or_else(|| closure_shaping_args(source_file, &args.all_args)),
            skip_path_remap: args.skip_path_remap(),
        },
        vars,
    ))
}

/// Share a prediction across Cargo target directories without relocating any
/// source. Only dependency-search and extern paths are virtualized; cwd,
/// source paths, cfg values and environment retain their original identity.
/// A record containing a source under target is never published here.
pub(crate) fn rustc_shared_prediction_identity(args: &RustcArgs) -> Option<String> {
    rustc_shared_prediction_identity_in(args, args.invocation_env().vars_os().collect())
}

/// [`rustc_shared_prediction_identity`] against an environment snapshot.
fn rustc_shared_prediction_identity_in(
    args: &RustcArgs,
    vars: Vec<(std::ffi::OsString, std::ffi::OsString)>,
) -> Option<String> {
    let target = args.target_dir_from_args()?;
    let manifest_dir = env_var_in(&vars, "CARGO_MANIFEST_DIR").map(Path::new);
    if !target.is_absolute() || !shared_prediction_eligible(&args.externs, manifest_dir) {
        return None;
    }
    let source = args.source_file.as_ref()?;
    let closure_args =
        shared_prediction_args(&closure_shaping_args(source, &args.all_args), &target);
    let identity = rustc_prediction_identity_with_args(
        args,
        shared_prediction_vars(vars.into_iter(), &target),
        Some(closure_args),
    )?;
    Some(format!("{SHARED_PREDICTION_PREFIX}{identity}"))
}

const SHARED_PREDICTION_PREFIX: &str = "shared-target-v2:";

/// Rows whose `OUT_DIR` sources are written relative to `OUT_DIR`
/// ([`PortablePrediction`]). The hash is the shared one, so a row here and
/// a row there always describe the same unit.
const RELOCATABLE_PREDICTION_PREFIX: &str = "shared-out-dir-v1:";

/// May a unit's record be shared across target directories?
///
/// A unit with no proc-macro dependency of its own can. A workspace unit's
/// row carries the workspace guard ([`needs_tree_guard`]), which also covers
/// a macro an rlib re-exports, and a registry package holds the same files
/// in every checkout. A registry unit with a proc-macro dependency can too,
/// because a macro there reads its package and `OUT_DIR`, and the record
/// carries a digest of both that the reader checks before use. The target
/// paths that differ between checkouts only reach the key as extern content,
/// which the key hashes.
fn shared_prediction_eligible(
    externs: &[crate::args::ExternDep],
    manifest_dir: Option<&Path>,
) -> bool {
    !has_dylib_extern(externs) || manifest_dir.is_some_and(is_registry_package)
}

/// The value of `name` in an environment snapshot.
fn env_var_in<'a>(
    vars: &'a [(std::ffi::OsString, std::ffi::OsString)],
    name: &str,
) -> Option<&'a std::ffi::OsStr> {
    vars.iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_os_str())
}

/// The identity of a registry unit's relocated record: the shared hash
/// under its own prefix. `None` for any other unit, and for one with no
/// `OUT_DIR` to relocate.
fn relocatable_prediction_identity(
    args: &RustcArgs,
    vars: Vec<(std::ffi::OsString, std::ffi::OsString)>,
) -> Option<String> {
    let manifest_dir = Path::new(env_var_in(&vars, "CARGO_MANIFEST_DIR")?);
    if !is_registry_package(manifest_dir) || env_var_in(&vars, "OUT_DIR").is_none() {
        return None;
    }
    let shared = rustc_shared_prediction_identity_in(args, vars)?;
    let hash = shared.strip_prefix(SHARED_PREDICTION_PREFIX)?;
    Some(format!("{RELOCATABLE_PREDICTION_PREFIX}{hash}"))
}

/// The environment a shared record is identified by, with this build's own
/// `OUT_DIR` written relative to the target directory.
///
/// A build script's `OUT_DIR` is `<target>/<profile>/build/<unit>/out`, so
/// folding it verbatim gave one unit a different record in every build
/// directory: six Cargo jobs sharing a store each discovered `libc` from
/// scratch, and a warm build in another checkout found nothing. Relative, the
/// same unit keeps one record wherever it is built. The unit part still
/// carries Cargo's metadata hash, so two feature sets stay apart.
///
/// A value outside the target directory is left alone: it is not this
/// build's own output and nothing says another checkout would spell it the
/// same way.
fn shared_prediction_vars(
    vars: impl Iterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
    target: &Path,
) -> Vec<(std::ffi::OsString, std::ffi::OsString)> {
    vars.map(|(name, value)| {
        if name != "OUT_DIR" {
            return (name, value);
        }
        let relative = target_relative_env_value(&value, target);
        (name, relative.unwrap_or(value))
    })
    .collect()
}

/// `value` rewritten relative to `target`, tagged so a literal value cannot
/// impersonate a rewritten one. `None` when it does not sit under `target`.
fn target_relative_env_value(value: &std::ffi::OsStr, target: &Path) -> Option<std::ffi::OsString> {
    let relative = Path::new(value).strip_prefix(target).ok()?;
    if relative
        .components()
        .any(|component| !matches!(component, std::path::Component::Normal(_)))
    {
        return None;
    }
    Some(std::ffi::OsString::from(format!(
        "kache-target-relative:{}",
        relative.to_str()?
    )))
}

fn shared_prediction_args(args: &[String], target: &Path) -> Vec<String> {
    let mut kind = None;
    args.iter()
        .map(|arg| {
            let path_arg = match kind.take() {
                Some(flag) => Some((flag, arg.as_str())),
                None => {
                    if arg == "--extern" || arg == "-L" {
                        kind = Some(arg.as_str());
                    }
                    arg.strip_prefix("--extern=")
                        .map(|value| ("--extern=", value))
                        .or_else(|| {
                            arg.strip_prefix("-L")
                                .filter(|s| !s.is_empty())
                                .map(|value| ("-L", value))
                        })
                }
            };
            let mapped = path_arg.and_then(|(flag, value)| {
                let (name, path) = value.split_once('=').unwrap_or(("", value));
                let relative = Path::new(path).strip_prefix(target).ok()?;
                if relative
                    .components()
                    .any(|c| !matches!(c, std::path::Component::Normal(_)))
                {
                    return None;
                }
                Some(("target", flag, name, relative.to_str()?))
            });
            // Tag every argument, including literals, so a user-supplied path
            // or cfg string cannot impersonate an encoded target-relative one.
            serde_json::to_string(&mapped.unwrap_or(("literal", "", "", arg))).unwrap()
        })
        .collect()
}

pub(crate) fn shared_prediction_can_record(args: &RustcArgs, dep_info: &DepInfo) -> bool {
    let manifest_dir = args
        .invocation_env()
        .var_os("CARGO_MANIFEST_DIR")
        .map(PathBuf::from);
    shared_prediction_can_record_in(args, dep_info, manifest_dir.as_deref())
}

/// [`shared_prediction_can_record`] for the package at `manifest_dir`.
fn shared_prediction_can_record_in(
    args: &RustcArgs,
    dep_info: &DepInfo,
    manifest_dir: Option<&Path>,
) -> bool {
    args.target_dir().is_some_and(|target| {
        shared_sources_can_record(&dep_info.source_files, &target, manifest_dir)
    })
}

/// No source under `target`, and for a registry unit, every source under the
/// registry. A registry file is the same file for every checkout; anything
/// else a registry unit read, such as a workspace file a macro found through
/// a target path, may name a different file in the next checkout, so that
/// record stays with this one.
fn shared_sources_can_record(
    sources: &[PathBuf],
    target: &Path,
    manifest_dir: Option<&Path>,
) -> bool {
    let registry_src = manifest_dir.and_then(registry_src_root);
    sources.iter().all(|source| {
        !source.starts_with(target)
            && registry_src.is_none_or(|root| under_registry_src(source, root))
    })
}

/// Is `source` spelled as a file under the registry? A `..` may climb back
/// up inside the package the path names, as in the `<pkg>/src/../README.md`
/// rustc reports for `include_str!("../README.md")`, but not out of it. The
/// index and the package are the two levels below the root it has to stay in.
fn under_registry_src(source: &Path, registry_src: &Path) -> bool {
    suffix_within(source.as_os_str(), registry_src, 2).is_some_and(|suffix| !suffix.is_empty())
}

/// The bytes of `value` after `root`, for a path that stays inside `root`.
fn out_dir_suffix(value: &std::ffi::OsStr, root: &Path) -> Option<String> {
    suffix_within(value, root, 0)
}

/// The bytes of `value` after `root`, when `value` is `root` itself (an
/// empty suffix) or `root`, a separator, and components that never leave the
/// directory `floor` levels below `root` ([`stays_below`]). `None` for a
/// longer name that merely starts the same (`/o2` against `/o`), an empty
/// component, a `..` that climbs too far, or a suffix that is not UTF-8. The
/// suffix keeps its `.` and `..`, because a record has to reproduce the
/// spelling rustc reported.
///
/// `\` separates components on Windows only ([`walk_stays_below`]).
fn suffix_within(value: &std::ffi::OsStr, root: &Path, floor: usize) -> Option<String> {
    let rest = value
        .as_encoded_bytes()
        .strip_prefix(root.as_os_str().as_encoded_bytes())?;
    let suffix = std::str::from_utf8(rest).ok()?;
    let Some(components) = suffix.strip_prefix(['/', '\\']) else {
        return suffix.is_empty().then(String::new);
    };
    walk_stays_below(components, floor).then(|| suffix.to_string())
}

/// [`stays_below`] for `components` as this system reads them. `\`
/// separates components on Windows and is part of a name elsewhere: from
/// `root`, `a\b/..` is one level down on Windows and back at `root` on Unix.
/// Off Windows the walk has to stay inside both ways, as before. On Windows
/// only its own reading counts, which is how Windows resolves the path:
/// rustc there reports `include_str!("../../../../web/a.js")` in
/// `crates/c/src/media/mod.rs` as `crates\c\src\media\../../../../web/a.js`.
fn walk_stays_below(components: &str, floor: usize) -> bool {
    stays_below(components.split(['/', '\\']), floor)
        && (cfg!(windows) || stays_below(components.split('/'), floor))
}

/// Does a walk down `components` stay inside the directory it reaches after
/// the first `floor` of them? A `..` is only taken from deeper than that. A
/// `.` stays where it is, as in the `src/./init.js` rustc reports for
/// `include_str!("./init.js")`.
///
/// The walk is lexical. It asks which directory the spelling names, and
/// rustc and the key both open the recorded spelling itself, so a symlink
/// inside an unpacked package resolves the same way for both. The link is
/// part of the package, the same in every checkout that shares the Cargo
/// home, just as it is for a path with no `..`. Resolving links here would
/// cost a syscall per path without changing what either one reads.
fn stays_below<'a>(components: impl IntoIterator<Item = &'a str>, floor: usize) -> bool {
    let mut depth = 0usize;
    components.into_iter().all(|component| match component {
        "" => false,
        "." => true,
        ".." if depth > floor => {
            depth -= 1;
            true
        }
        ".." => false,
        _ => {
            depth += 1;
            true
        }
    })
}

/// How often to check a prediction against the pre-pass it replaced.
///
/// The rules in [`validate_prediction`] are an argument, and this is the
/// measurement of that argument on real code. `sampled` pays one pre-pass per
/// [`VERIFY_PREDICTION_RATE`] units to keep the argument honest; `always` is
/// for a nightly, where the point is to count disagreements rather than to be
/// fast. Any disagreement means the prediction is used nowhere: the pre-pass
/// result wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VerifyPredictions {
    Off,
    Sampled,
    Always,
}

/// One in this many predictions is checked under `sampled`.
const VERIFY_PREDICTION_RATE: usize = 64;

fn parse_verify_predictions(value: Option<&str>) -> VerifyPredictions {
    match value {
        Some(v) if v.eq_ignore_ascii_case("sampled") => VerifyPredictions::Sampled,
        Some(v)
            if v.eq_ignore_ascii_case("always") || v == "1" || v.eq_ignore_ascii_case("true") =>
        {
            VerifyPredictions::Always
        }
        _ => VerifyPredictions::Off,
    }
}

/// Does THIS prediction get checked against the pre-pass it replaced?
///
/// Sampling is decided from the unit's own identity, not from a counter. A
/// rolling counter is what the restore verifier uses, and it works there
/// because the daemon is one long-lived process. The wrapper is not: it is a
/// fresh process per compile, so a process-global counter starts at zero every
/// time and `0 % rate == 0` makes every unit verify. That turned `sampled`
/// into `always`, and a nightly measured the cost of both paths at once
/// instead of the saving.
///
/// Hashing the identity also makes the sample stable: the same units are
/// checked on every build, so a disagreement is reproducible rather than a
/// one-off nobody can chase. Different units are covered across a graph
/// because the identities differ, not because a counter advanced.
/// [`verifies_prediction`] passes [`prediction_sample_identity`], so every
/// checkout of a project checks the same units too.
fn should_verify_this_prediction(mode: VerifyPredictions, identity: &str) -> bool {
    match mode {
        VerifyPredictions::Off => false,
        VerifyPredictions::Always => true,
        VerifyPredictions::Sampled => sampled_by_identity(identity, VERIFY_PREDICTION_RATE),
    }
}

/// One identity in `rate` selects, decided by its own bytes so that no shared
/// state and no ordering is involved.
fn sampled_by_identity(identity: &str, rate: usize) -> bool {
    if rate <= 1 {
        return true;
    }
    let digest = blake3::hash(identity.as_bytes());
    let bucket = u64::from_le_bytes(digest.as_bytes()[..8].try_into().unwrap_or([0; 8]));
    bucket % (rate as u64) == 0
}

/// Is this validated prediction checked against the pre-pass it replaced?
///
/// The caller reads the working directory and the environment; everything
/// that turns them into the decision is here, where tests reach it.
fn verifies_prediction(
    mode: VerifyPredictions,
    args: &RustcArgs,
    current_dir: Option<&Path>,
    env: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> bool {
    should_verify_this_prediction(mode, &prediction_sample_identity(args, current_dir, env))
}

/// The unit as every checkout of the project names it. The sample is drawn
/// by this.
///
/// Not the prediction identity: that folds the working directory and the
/// absolute extern and search paths, so two checkouts of one project checked
/// different units. A perf gate builds base and head in separate checkouts,
/// so it counted pre-passes that the change under test did not cause.
///
/// Cargo's package name and version separate units that share a crate name,
/// such as every `build_script_build`. Its `-C metadata` would too, but that
/// folds the absolute path of a path dependency outside the workspace root,
/// and every unit depending on one inherits it. A target spec is folded by
/// name because Cargo passes its absolute path.
fn prediction_sample_identity(
    args: &RustcArgs,
    current_dir: Option<&Path>,
    env: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> String {
    let manifest_dir = env("CARGO_MANIFEST_DIR").map(PathBuf::from);
    let source = args.source_file.as_deref().map(|source| {
        checkout_relative(source, &[manifest_dir.as_deref(), current_dir]).to_string_lossy()
    });
    let package = ["CARGO_PKG_NAME", "CARGO_PKG_VERSION"]
        .map(|var| env(var).map(|value| value.to_string_lossy().into_owned()));
    serde_json::to_string(&(
        args.crate_name.as_deref(),
        &args.crate_types,
        args.is_test,
        args.target.as_deref().map(target_name),
        package,
        &args.cfgs,
        source,
    ))
    .unwrap()
}

/// The manifest fields Cargo hands a compile, less the name and version, which
/// `-C metadata` covers.
const PACKAGE_METADATA_VARS: [&str; 8] = [
    "CARGO_PKG_AUTHORS",
    "CARGO_PKG_DESCRIPTION",
    "CARGO_PKG_HOMEPAGE",
    "CARGO_PKG_LICENSE",
    "CARGO_PKG_LICENSE_FILE",
    "CARGO_PKG_README",
    "CARGO_PKG_REPOSITORY",
    "CARGO_PKG_RUST_VERSION",
];

/// The manifest fields set for a workspace or path package. A proc macro can
/// read them through `std::env`, which rustc does not report. The identity in
/// `-C metadata` fixes those of a registry, Git or vendored package. An empty
/// field counts: without it, a package that lost its description would match
/// an entry from before the key held any.
pub(crate) fn package_metadata(
    args: &RustcArgs,
    env: &KeyEnv,
) -> Vec<(&'static str, std::ffi::OsString)> {
    let var = |name: &str| args.invocation_env().var_os(name);
    if var("CARGO_MANIFEST_DIR").is_none_or(|dir| {
        crate::build_script_inputs::is_immutable_package(args, &var, env.cwd(), Path::new(&dir))
    }) {
        return Vec::new();
    }
    PACKAGE_METADATA_VARS
        .into_iter()
        .filter_map(|name| Some((name, env.var_os(name)?)))
        .collect()
}

/// The name rustc knows a target by: a spec file goes by its stem.
fn target_name(target: &str) -> &str {
    target
        .strip_suffix(".json")
        .and_then(|spec| Path::new(spec).file_name()?.to_str())
        .unwrap_or(target)
}

/// `path` relative to the first of `roots` it lies under.
///
/// Cargo runs rustc from the workspace root for a member, whose source is
/// already relative, and from the package root for a dependency, whose source
/// is absolute. Both come out the same in every checkout. The roots include
/// Cargo's package root because Cargo spells it as it spells the source,
/// while the working directory comes back with symlinks resolved (`/tmp`
/// reads as `/private/tmp` on macOS).
fn checkout_relative<'a>(path: &'a Path, roots: &[Option<&Path>]) -> &'a Path {
    roots
        .iter()
        .flatten()
        .find_map(|root| path.strip_prefix(root).ok())
        .unwrap_or(path)
}

/// Do the two closures agree on what rustc reads?
///
/// Source order is not compared: the key sorts sources before folding them,
/// so two orderings of the same set produce the same key. Env deps are
/// compared as a set for the same reason.
fn closures_agree(predicted: &DepInfo, discovered: &DepInfo) -> bool {
    let mut a = predicted.source_files.clone();
    let mut b = discovered.source_files.clone();
    a.sort();
    b.sort();
    let mut ea = predicted.env_deps.clone();
    let mut eb = discovered.env_deps.clone();
    ea.sort();
    eb.sort();
    a == b && ea == eb
}

/// The closure a prior build recorded for this unit, if every rule still
/// holds against the tree as it is now.
///
/// Nothing here is trusted on its word: the record supplies candidate paths
/// and env values, and each one is re-checked. Any doubt is a `Rejection`,
/// and every `Rejection` means the same thing to the caller — spawn the
/// pre-pass and discover the closure for real.
fn predicted_key_inputs(
    args: &RustcArgs,
    file_hasher: &FileHasher<'_>,
    tree_guard: &mut Option<TreeGuard>,
) -> std::result::Result<DepInfo, Rejection> {
    let _trace = crate::phase_trace::phase("prediction_validate");
    *tree_guard = None;
    if !file_hasher.uses_input_predictions() {
        return Err(Rejection::Disabled);
    }
    let vars: Vec<_> = file_hasher.invocation_env.vars_os().collect();
    let workspace = workspace_roots(args, &vars);
    let manifest_dir = env_var_in(&vars, "CARGO_MANIFEST_DIR").map(Path::new);
    // A unit under the tree guard is predictable only while the record carries
    // the tree digest and the digest still matches. The tree is the package
    // for a registry or vendored unit and the whole workspace for any other
    // workspace or path one. Computed here and handed back in `tree_guard`,
    // because the same digest is what a record made from this invocation has
    // to carry.
    let tree = if needs_tree_guard(&args.externs, manifest_dir) {
        let _trace = crate::phase_trace::phase(if workspace.is_some() {
            "workspace_tree"
        } else {
            "crate_tree"
        });
        let guard = tree_guard_of(file_hasher, || match &workspace {
            Some(workspace) => workspace_tree_digest(workspace, file_hasher),
            None => crate_tree_digest(file_hasher),
        })
        .ok_or(Rejection::NotEligible)?;
        let digest = guard.digest.clone();
        *tree_guard = Some(guard);
        Some(digest)
    } else {
        None
    };
    let identity = rustc_prediction_identity(args).ok_or(Rejection::Disabled)?;
    // A checkout-local hit can skip normalizing the arguments and environment
    // for the shared identity. Preserve lookup order for the fallback.
    let mut from_remote = None;
    let Some(record) = file_hasher.input_prediction(&identity).or_else(|| {
        let shared = rustc_shared_prediction_identity(args)?;
        file_hasher.input_prediction(&shared).or_else(|| {
            let record = remote_plain_row(&shared, &registry_src_of(&vars)?)?;
            from_remote = Some(shared);
            Some(record)
        })
    }) else {
        return match &workspace {
            Some(workspace) => workspace_key_inputs(args, file_hasher, workspace, vars, tree),
            None => relocated_key_inputs(args, file_hasher, tree, tree_guard),
        };
    };
    if let Some(tree) = &tree {
        match &record.tree {
            Some(recorded) if recorded == tree => {}
            Some(_) => return Err(Rejection::TreeChanged),
            None => return Err(Rejection::NoRecord),
        }
    }
    // The digest only vouches for files its walk sees. A shared row written
    // before this check carries the digest whatever its closure names.
    if let Some(workspace) = &workspace
        && !guard_covers(&record.sources, workspace)
    {
        return Err(Rejection::NoRecord);
    }
    let validated = validate_prediction(
        &record,
        |path| {
            file_hasher
                .invocation_env
                .resolve(path)
                .and_then(|path| std::fs::metadata(path).ok())
        },
        |path| {
            file_hasher
                .invocation_env
                .resolve(path)
                .is_some_and(|path| path.exists())
        },
        |var| file_hasher.invocation_env.var_os(var),
    );
    if let Some(shared) = from_remote.as_deref() {
        keep_remote_plain_row(file_hasher, shared, args, &record, &validated);
    }
    validated
}

/// Keep a registry unit's shared row that came from the remote and checked
/// out, so the next build finds it locally.
fn keep_remote_plain_row(
    file_hasher: &FileHasher<'_>,
    identity: &str,
    args: &RustcArgs,
    record: &InputPrediction,
    validated: &std::result::Result<DepInfo, Rejection>,
) {
    crate::phase_trace::decision(
        "remote_prediction",
        if validated.is_ok() { "used" } else { "refused" },
    );
    if let Ok(dep_info) = validated {
        file_hasher.record_input_prediction(
            identity,
            args.crate_name.as_deref(),
            dep_info,
            record.tree.clone(),
        );
    }
}

/// The third lookup, after this checkout's row and the shared one both
/// missed: a registry unit's record from another target directory, with
/// `OUT_DIR` relocated to this one.
///
/// The guard is `tree` for a proc-macro dependent and a digest of `OUT_DIR`
/// otherwise. It goes into `tree_guard` before the lookup, so a record made
/// from this invocation, after a deferred compile included, carries the
/// digest taken before rustc ran. Only this row is checked against it.
fn relocated_key_inputs(
    args: &RustcArgs,
    file_hasher: &FileHasher<'_>,
    tree: Option<String>,
    tree_guard: &mut Option<TreeGuard>,
) -> std::result::Result<DepInfo, Rejection> {
    let vars: Vec<_> = file_hasher.invocation_env.vars_os().collect();
    let out_dir = env_var_in(&vars, "OUT_DIR")
        .and_then(|value| file_hasher.invocation_env.resolve(Path::new(value)))
        .and_then(|path| path.into_os_string().into_string().ok());
    let registry = registry_src_of(&vars);
    let identity = relocatable_prediction_identity(args, vars).ok_or(Rejection::NoRecord)?;
    let out_dir = out_dir.ok_or(Rejection::NoRecord)?;
    // A `tree` is already in `tree_guard`.
    let guard = match tree {
        Some(tree) => tree,
        None => {
            let _trace = crate::phase_trace::phase("out_dir_tree");
            let guard = tree_guard_of(file_hasher, || {
                out_dir_tree_digest(Path::new(&out_dir), file_hasher)
            })
            .ok_or(Rejection::NoRecord)?;
            let digest = guard.digest.clone();
            *tree_guard = Some(guard);
            digest
        }
    };
    let places = Places {
        out_dir: Some(&out_dir),
        workspace: None,
        registry: registry.as_deref().and_then(Path::to_str),
    };
    portable_key_inputs(file_hasher, &identity, args, &guard, &places)
}

/// Use this machine's row for `identity`, or failing that the remote's
/// ([`set_remote_rows`]), checked the same way. A remote row that passes is
/// kept locally, so the next build does not ask again.
fn portable_key_inputs(
    file_hasher: &FileHasher<'_>,
    identity: &str,
    args: &RustcArgs,
    guard: &str,
    places: &Places<'_>,
) -> std::result::Result<DepInfo, Rejection> {
    let validate = |record: &PortablePrediction| {
        validate_portable_prediction(
            record,
            guard,
            places,
            |path| {
                file_hasher
                    .invocation_env
                    .resolve(path)
                    .and_then(|path| std::fs::metadata(path).ok())
            },
            |path| {
                file_hasher
                    .invocation_env
                    .resolve(path)
                    .is_some_and(|path| path.exists())
            },
            |var| file_hasher.invocation_env.var_os(var),
        )
    };
    if let Some(record) = file_hasher.portable_prediction(identity) {
        return validate(&record);
    }
    let record = remote_portable_row(identity).ok_or(Rejection::NoRecord)?;
    let validated = validate(&record);
    crate::phase_trace::decision(
        "remote_prediction",
        if validated.is_ok() { "used" } else { "refused" },
    );
    if validated.is_ok() {
        file_hasher.record_portable_prediction(identity, args.crate_name.as_deref(), &record);
    }
    validated
}

thread_local! {
    /// Where a portable row comes from when this machine has none: the
    /// daemon's remote, installed by the wrapper when a remote is configured.
    static REMOTE_ROWS: std::cell::RefCell<Option<RemoteRows>> =
        const { std::cell::RefCell::new(None) };
}

/// Asks the remote for the row filed under an identity.
pub(crate) type RemoteRows = Box<dyn Fn(&str) -> Option<crate::prediction_share::SharedPrediction>>;

/// Let the key ask `rows` for a portable row this machine lacks, or stop
/// asking with `None` (kunobi-ninja/kache#1011).
pub(crate) fn set_remote_rows(rows: Option<RemoteRows>) {
    REMOTE_ROWS.with(|slot| *slot.borrow_mut() = rows);
}

fn remote_row(identity: &str) -> Option<crate::prediction_share::SharedPrediction> {
    REMOTE_ROWS.with(|slot| slot.borrow().as_ref().and_then(|rows| rows(identity)))
}

fn remote_portable_row(identity: &str) -> Option<PortablePrediction> {
    match remote_row(identity)? {
        crate::prediction_share::SharedPrediction::Portable(row) => Some(row),
        crate::prediction_share::SharedPrediction::Plain(_) => None,
    }
}

fn remote_plain_row(identity: &str, registry: &Path) -> Option<InputPrediction> {
    match remote_row(identity)? {
        crate::prediction_share::SharedPrediction::Plain(row) => {
            crate::prediction_share::plain_from_remote(&row, registry)
        }
        crate::prediction_share::SharedPrediction::Portable(_) => None,
    }
}

/// The bytes of `value` after `registry`, for a path inside one package under
/// it ([`under_registry_src`]), or `None`.
pub(crate) fn registry_suffix(value: &str, registry: &Path) -> Option<String> {
    suffix_within(std::ffi::OsStr::new(value), registry, 2).filter(|suffix| !suffix.is_empty())
}

/// Is a shared row filed under `identity`? A registry unit's may travel
/// (see [`crate::prediction_share`]).
pub(crate) fn is_shared_target_identity(identity: &str) -> bool {
    identity.starts_with(SHARED_PREDICTION_PREFIX)
}

/// `<CARGO_HOME>/registry/src` for a registry unit, from its
/// `CARGO_MANIFEST_DIR`.
pub(crate) fn registry_src_of(
    vars: &[(std::ffi::OsString, std::ffi::OsString)],
) -> Option<PathBuf> {
    registry_src_root(Path::new(env_var_in(vars, "CARGO_MANIFEST_DIR")?)).map(Path::to_path_buf)
}

/// Is a row filed under `identity` free of machine-specific paths, so that it
/// may travel through the remote? The workspace and relocated `OUT_DIR` rows.
pub(crate) fn is_portable_identity(identity: &str) -> bool {
    identity.starts_with(WORKSPACE_PREDICTION_PREFIX)
        || identity.starts_with(RELOCATABLE_PREDICTION_PREFIX)
}

/// The fourth lookup, for a workspace or path unit (kunobi-ninja/kache#1005):
/// a record made in another checkout of the same workspace, with its sources
/// written relative to the workspace root and `OUT_DIR`.
///
/// The guard is `tree`, the digest of the whole workspace (less the target
/// directory and `.git`) and of `OUT_DIR` that the caller took before rustc
/// runs. A record is used only when both are byte for byte what the recorder
/// had, so a macro that scans the workspace, even one reached through an
/// rlib rather than a direct proc-macro dependency, finds the same files
/// here.
fn workspace_key_inputs(
    args: &RustcArgs,
    file_hasher: &FileHasher<'_>,
    workspace: &WorkspaceRoots,
    vars: Vec<(std::ffi::OsString, std::ffi::OsString)>,
    tree: Option<String>,
) -> std::result::Result<DepInfo, Rejection> {
    let identity =
        workspace_prediction_identity(args, vars, workspace).ok_or(Rejection::NoRecord)?;
    let guard = tree.ok_or(Rejection::NoRecord)?;
    let places = workspace.places().ok_or(Rejection::NoRecord)?;
    let dep_info = portable_key_inputs(file_hasher, &identity, args, &guard, &places)?;
    if !guard_covers(&dep_info.source_files, workspace) {
        return Err(Rejection::NoRecord);
    }
    Ok(dep_info)
}

/// For each of `args`, the argument with the workspace root in a linker path
/// (`-C linker=`) or a link argument's path (`-C link-arg=`, where the path
/// starts the value or follows a `:`, `=` or `,`) written relative to it,
/// or `None` where there is none. Neither changes which files rustc reads to
/// build the crate, so two checkouts that differ only there share a record;
/// the cache key itself still sees the argument as it is. Firefox points
/// Cargo's linker at `<checkout>/build/cargo-linker`, which otherwise kept
/// every unit's record to its own checkout, as did a build script's
/// `/MANIFESTINPUT:<checkout>/app.xml`. Anything else naming the checkout
/// (an `--extern` outside the target directory, a `-L` search path, which
/// can change which library resolves, or a `-C link-args` list) still keeps
/// two checkouts apart.
fn workspace_neutral_link_args(args: &[String], workspace: &WorkspaceRoots) -> Vec<Option<String>> {
    let neutral = |path: &str| {
        [&workspace.root, &workspace.canonical_root]
            .iter()
            .find_map(|root| suffix_within(std::ffi::OsStr::new(path), root, 0))
            .map(|relative| format!("kache-workspace:{relative}"))
    };
    let codegen = |option: &str| match option.strip_prefix("linker=") {
        Some(path) => Some(format!("linker={}", neutral(path)?)),
        None if option.starts_with("link-arg=") => option
            .match_indices([':', '=', ','])
            .find_map(|(at, _)| Some(format!("{}{}", &option[..=at], neutral(&option[at + 1..])?))),
        None => None,
    };
    let mut previous: Option<&str> = None;
    args.iter()
        .map(|arg| {
            let flag = previous.replace(arg.as_str());
            match flag {
                Some("-C" | "--codegen") => codegen(arg),
                _ => ["-C", "--codegen="].iter().find_map(|prefix| {
                    Some(format!("{prefix}{}", codegen(arg.strip_prefix(prefix)?)?))
                }),
            }
        })
        .collect()
}

/// The directories a workspace unit's record is relocated against.
#[derive(Debug, Clone)]
pub(crate) struct WorkspaceRoots {
    pub(crate) root: PathBuf,
    /// The working directory rustc resolves relative paths against, as the
    /// bytes after `root` (`""` at the root itself).
    pub(crate) cwd: String,
    pub(crate) canonical_root: PathBuf,
    pub(crate) target: PathBuf,
    pub(crate) canonical_target: PathBuf,
    pub(crate) out_dir: Option<PathBuf>,
    /// The package directory, for a vendored package ([`is_vendored_package`]):
    /// its guard is the package, not the workspace.
    pub(crate) vendored_package: Option<PathBuf>,
    /// Directory names the workspace guard leaves out at any depth
    /// ([`workspace_guard_excluded`]).
    pub(crate) guard_excluded: Vec<std::ffi::OsString>,
    /// How many entries the workspace guard walks before it gives up
    /// ([`workspace_guard_max_entries`]).
    pub(crate) guard_max_entries: usize,
}

impl WorkspaceRoots {
    /// Where this invocation puts a record's relative entries.
    fn places(&self) -> Option<Places<'_>> {
        Some(Places {
            out_dir: match &self.out_dir {
                Some(out_dir) => Some(out_dir.to_str()?),
                None => None,
            },
            workspace: Some(self.root.to_str()?),
            registry: None,
        })
    }
}

/// This invocation's workspace, when its package is a workspace or path
/// package inside the workspace Cargo builds.
///
/// `None` for a registry package (see [`relocated_key_inputs`]), a package
/// outside the workspace, and any root that
/// cannot be canonicalized: those units keep checkout-local records.
fn workspace_roots(
    args: &RustcArgs,
    vars: &[(std::ffi::OsString, std::ffi::OsString)],
) -> Option<WorkspaceRoots> {
    workspace_roots_in(args, vars, args.invocation_env().cwd()?)
}

/// The target directory of `args`, which a workspace unit's guard leaves
/// out. Cargo's legacy layout compiles a build script into
/// `<profile>/build/<unit>`, where [`RustcArgs::target_dir`] reads the
/// profile directory.
fn workspace_target_dir(args: &RustcArgs) -> Option<PathBuf> {
    let build_script_profile = args
        .out_dir
        .as_deref()
        .filter(|dir| crate::cargo_layout::per_unit_out_dir(dir).is_none())
        .and_then(crate::cargo_layout::build_script_dir_profile);
    match build_script_profile {
        Some(profile) => args.invocation_env().resolve(profile.parent()?),
        None => args.target_dir(),
    }
}

/// [`workspace_roots`] for rustc running in `current_dir`. The root is
/// [`RustcArgs::verified_workspace_root`] for an in-workspace target, or
/// Cargo's compiler working directory when it holds a manifest. An external
/// target's parent is never treated as a source root.
fn workspace_roots_in(
    args: &RustcArgs,
    vars: &[(std::ffi::OsString, std::ffi::OsString)],
    current_dir: &Path,
) -> Option<WorkspaceRoots> {
    let manifest_dir = joined_under(
        Some(current_dir),
        Path::new(env_var_in(vars, "CARGO_MANIFEST_DIR")?),
    );
    let manifest_dir = manifest_dir.as_path();
    if is_registry_package(manifest_dir) {
        return None;
    }
    let root = args.verified_workspace_root(current_dir).or_else(|| {
        manifest_dir
            .ancestors()
            .find(|root| root.join("Cargo.toml").is_file() && same_dir(root, current_dir))
            .map(Path::to_path_buf)
    })?;
    let target = workspace_target_dir(args)?;
    suffix_within(manifest_dir.as_os_str(), &root, 0)?;
    let canonical_root = std::fs::canonicalize(&root).ok()?;
    // Cargo and the working directory can use different spellings: macOS
    // resolves `/var` to `/private/var`, and Windows canonicalization adds
    // a verbatim prefix and normalizes separators.
    let cwd = suffix_within(current_dir.as_os_str(), &root, 0).or_else(|| {
        let canonical_cwd = std::fs::canonicalize(current_dir).ok()?;
        suffix_within(canonical_cwd.as_os_str(), &canonical_root, 0)
    })?;
    let guard = workspace_guard_settings(&root);
    Some(WorkspaceRoots {
        cwd,
        canonical_root,
        canonical_target: std::fs::canonicalize(&target).ok()?,
        out_dir: env_var_in(vars, "OUT_DIR")
            .map(|path| joined_under(Some(current_dir), Path::new(path))),
        vendored_package: vendored_source(args, manifest_dir, current_dir)
            .then(|| manifest_dir.to_path_buf()),
        guard_excluded: guard_directory_names(&root, guard.guard_exclude),
        guard_max_entries: workspace_guard_max_entries(&root, guard.guard_max_entries),
        root,
        target,
    })
}

// Read both settings from one snapshot. Validate them independently so a
// malformed budget cannot disable valid exclusions, or vice versa.
#[derive(serde::Deserialize, Default)]
struct WorkspaceGuardSettings {
    guard_exclude: Option<toml::Value>,
    guard_max_entries: Option<toml::Value>,
}

fn workspace_guard_settings(root: &Path) -> WorkspaceGuardSettings {
    #[derive(serde::Deserialize)]
    struct Envelope {
        workspace: WorkspaceGuardSettings,
    }
    std::fs::read_to_string(root.join(".kache.toml"))
        .ok()
        .and_then(|text| toml::from_str::<Envelope>(&text).ok())
        .map(|envelope| envelope.workspace)
        .unwrap_or_default()
}

/// The directory names `[workspace] guard_exclude` lists in the `.kache.toml`
/// at the workspace root. The file is part of the tree the guard digests, so
/// two checkouts whose guards match leave out the same names.
///
/// Leaving a directory out is the project's promise that nothing reads it
/// while Rust compiles, which Kache cannot check. A closure that names a file
/// there keeps no guard ([`guard_covers`]), but an unreported read there goes
/// unseen.
/// Empty when the file is missing or the setting is not a list of plain
/// names, so the guard then reads the whole tree.
pub(crate) fn workspace_guard_excluded(root: &Path) -> Vec<std::ffi::OsString> {
    guard_directory_names(root, workspace_guard_settings(root).guard_exclude)
}

fn guard_directory_names(root: &Path, value: Option<toml::Value>) -> Vec<std::ffi::OsString> {
    let Some(names) = value.and_then(|v| v.try_into::<Vec<String>>().ok()) else {
        return Vec::new();
    };
    let plain = |name: &str| {
        !name.contains(['/', '\\'])
            && matches!(
                Path::new(name).components().collect::<Vec<_>>().as_slice(),
                [std::path::Component::Normal(_)]
            )
    };
    if !names.iter().all(|name| plain(name)) {
        tracing::warn!(
            "ignoring [workspace] guard_exclude in {}: each entry must be one directory name",
            root.join(".kache.toml").display()
        );
        return Vec::new();
    }
    names.into_iter().map(Into::into).collect()
}

/// The entry budget `[workspace] guard_max_entries` sets in the `.kache.toml`
/// at the workspace root, or [`CRATE_TREE_MAX_ENTRIES`]. A workspace past
/// the budget gets no guard, so each of its units runs the pre-pass. The
/// guard's stat walk takes time in proportion to the tree, up to once per
/// guarded unit (units that check at once share a walk), so a project
/// raises the budget when that stays cheaper than the pre-pass of its
/// crates. The budget is not part of the digest: a tree within both
/// budgets digests the same under either.
///
/// [`CRATE_TREE_MAX_ENTRIES`] when the setting is missing or is not a
/// positive whole number.
fn workspace_guard_max_entries(root: &Path, value: Option<toml::Value>) -> usize {
    let Some(value) = value else {
        return CRATE_TREE_MAX_ENTRIES;
    };
    match value
        .as_integer()
        .and_then(|entries| usize::try_from(entries).ok())
        .filter(|&entries| entries > 0)
    {
        Some(entries) => entries,
        None => {
            tracing::warn!(
                "ignoring [workspace] guard_max_entries in {}: it must be a positive whole number",
                root.join(".kache.toml").display()
            );
            CRATE_TREE_MAX_ENTRIES
        }
    }
}

/// Rows of workspace and path units, filed under an identity with the
/// checkout taken out ([`workspace_prediction_identity`]).
const WORKSPACE_PREDICTION_PREFIX: &str = "shared-workspace-v1:";

/// The identity of a workspace unit's relocated record: the ordinary
/// identity with the working directory, the crate root and
/// `CARGO_MANIFEST_DIR` written relative to the workspace root, and target
/// paths relative to the target directory as the shared identity writes
/// them. Everything else stays as spelled, so an argument or variable that
/// still names the checkout only keeps two checkouts apart.
fn workspace_prediction_identity(
    args: &RustcArgs,
    vars: Vec<(std::ffi::OsString, std::ffi::OsString)>,
    workspace: &WorkspaceRoots,
) -> Option<String> {
    let source = args.source_file.as_ref()?;
    let root = &workspace.root;
    let within = |path: &Path| suffix_within(path.as_os_str(), root, 0);
    let source_spelling = if source.is_absolute() {
        format!("kache-workspace:{}", within(source)?)
    } else {
        format!("kache-cwd:{}", source.to_str()?)
    };
    let current_dir = format!("kache-workspace:{}", workspace.cwd);
    let raw_args = closure_shaping_args(source, &args.all_args);
    let mut closure_args = shared_prediction_args(&raw_args, &workspace.target);
    // A linker or link argument in the checkout, under its own tag.
    for (arg, neutral) in closure_args
        .iter_mut()
        .zip(workspace_neutral_link_args(&raw_args, workspace))
    {
        if let Some(neutral) = neutral
            && arg.starts_with("[\"literal\"")
        {
            *arg = serde_json::to_string(&("workspace-link", "", "", neutral.as_str())).ok()?;
        }
    }
    // The crate root leads the closure arguments; spell it as above.
    *closure_args.first_mut()? =
        serde_json::to_string(&("source", "", "", source_spelling.as_str())).ok()?;
    let vars = shared_prediction_vars(vars.into_iter(), &workspace.target)
        .into_iter()
        .map(|(name, value)| {
            if name != "CARGO_MANIFEST_DIR" {
                return Some((name, value));
            }
            let relative = within(Path::new(&value))?;
            Some((name, format!("kache-workspace:{relative}").into()))
        })
        .collect::<Option<Vec<_>>>()?;
    let rustc_version = get_rustc_version_for(&args.rustc, args.invocation_env()).ok()?;
    let identity = prediction_identity_in_env(
        &PredictionIdentityParts {
            rustc_version: &rustc_version,
            inner_rustc: args.inner_rustc.as_deref(),
            current_dir: Some(Path::new(&current_dir)),
            source_file: Path::new(&source_spelling),
            closure_args: &closure_args,
            skip_path_remap: args.skip_path_remap(),
        },
        vars,
    );
    Some(format!("{WORKSPACE_PREDICTION_PREFIX}{identity}"))
}

/// The guard for a workspace unit's records: a content digest of the
/// workspace, less its target directory and `.git`, and of `OUT_DIR`. A
/// vendored package is guarded by its own directory and `OUT_DIR` instead.
fn workspace_tree_digest(
    workspace: &WorkspaceRoots,
    file_hasher: &FileHasher<'_>,
) -> Option<String> {
    if let Some(package) = &workspace.vendored_package {
        return vendored_package_digest(
            package,
            workspace.out_dir.as_deref(),
            &workspace.root,
            file_hasher,
        );
    }
    workspace_tree_digest_within(workspace, file_hasher, workspace.guard_max_entries)
}

/// Is `manifest_dir` a vendored package: a crate `cargo vendor` copied into
/// the tree, as Firefox does for every crates.io and git dependency under
/// `third_party/rust`? Cargo writes `.cargo-checksum.json` into each one and
/// checks it before building from a vendored source. The file alone could
/// be a leftover in an ordinary member; [`vendored_source`] also asks how
/// Cargo invoked rustc.
///
/// A vendored package is a published crate, copied alone: the same package a
/// registry holds, so what [`crate_tree_digest`] relies on holds here too. A
/// macro in it can only read the package and its `OUT_DIR`, and nothing else
/// of the tree it was copied into. Its guard is that package, which costs a
/// few files instead of the whole workspace.
pub(crate) fn is_vendored_package(manifest_dir: &Path) -> bool {
    manifest_dir.join(".cargo-checksum.json").is_file()
}

/// Did Cargo build this unit from a vendored source, not a path package
/// that happens to hold a checksum file? Cargo hands rustc a path package
/// inside the workspace (a member, or a `[patch]` to a path) as a source path
/// relative to the workspace root, run from there. Any other source gets an
/// absolute path, run from the package's own directory, and only Cargo
/// decides which. A path package whose `[lib] path` leaves the workspace gets
/// an absolute path too, so the source must also sit inside the package, as
/// a vendored crate's always does. The lint cap Cargo gives non-path packages is required
/// too; `cargo -vv` omits it, and the unit then keeps the workspace guard.
pub(crate) fn vendored_source(args: &RustcArgs, manifest_dir: &Path, current_dir: &Path) -> bool {
    args.cargo_capped_lints()
        && args
            .source_file
            .as_deref()
            .is_some_and(|source| source.is_absolute() && source.starts_with(manifest_dir))
        && same_dir(current_dir, manifest_dir)
        && is_vendored_package(manifest_dir)
}

/// Whether `a` and `b` name one directory: spelled the same, or resolving to
/// the same place.
fn same_dir(a: &Path, b: &Path) -> bool {
    a == b
        || std::fs::canonicalize(a)
            .ok()
            .zip(std::fs::canonicalize(b).ok())
            .is_some_and(|(a, b)| a == b)
}

/// The guard of a vendored package: its directory (less `target` and `.git`,
/// as for a registry package) and `OUT_DIR`, and what a search upward from
/// the package could find on the way to the workspace root: the files and
/// dot-directories at the top of each directory in between (a `.env`, a
/// `.sqlx`, a config file). A crate built from a registry finds nothing
/// there; vendored into a tree, a lookup that falls back when nothing is
/// found could read one of them, so they count. Other directories on the
/// way (sibling packages, the rest of the tree) do not.
fn vendored_package_digest(
    package: &Path,
    out_dir: Option<&Path>,
    workspace_root: &Path,
    file_hasher: &FileHasher<'_>,
) -> Option<String> {
    let mut roots = vec![TreeRoot::new(
        package.to_path_buf(),
        b"vendored_package",
        MANIFEST_DIR_SKIPPED,
    )];
    if let Some(out_dir) = out_dir {
        roots.push(TreeRoot::new(out_dir.to_path_buf(), b"out_dir", &[]));
    }
    let package_digest = tree_digest(roots, file_hasher, CRATE_TREE_MAX_ENTRIES)?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"kache-vendored-guard-v1\n");
    fold_field(&mut hasher, b"package:", package_digest.as_bytes());
    let mut ancestor = package.parent();
    while let Some(directory) = ancestor.filter(|directory| directory.starts_with(workspace_root)) {
        fold_field(
            &mut hasher,
            b"ancestor:",
            ancestor_top_digest(directory, file_hasher)?.as_bytes(),
        );
        ancestor = directory.parent();
    }
    Some(hasher.finalize().to_hex().to_string())
}

/// The files, symlinks and dot-directories (less `.git`, of either kind) at the top of
/// `directory`, by name and content. A symlink to a file counts by its
/// target and by the content read through it.
fn ancestor_top_digest(directory: &Path, file_hasher: &FileHasher<'_>) -> Option<String> {
    // The guard's walk of the files and symlinks read here, and of the
    // directory's own times, taken before the listing: a name that appears
    // after the stamp, or comes and goes before the record is written, moves
    // those times. A dot-directory's own digest walks that directory.
    let top = WalkedRoot {
        path: directory.to_path_buf(),
        role: b"ancestor".to_vec(),
        excluded: vec![directory.join(".git")],
        excluded_dirs: Vec::new(),
        rules: crate::tree_stamp::StampRules {
            link_text: true,
            skip_build_dirs: false,
            root_metadata: true,
            unreadable_entries: true,
            top_files_only: true,
            unsearchable_dirs: false,
        },
    };
    let stamp = stamp_root(&top, CRATE_TREE_MAX_ENTRIES)?;
    let mut entries: Vec<_> = std::fs::read_dir(directory)
        .ok()?
        .collect::<std::io::Result<_>>()
        .ok()?;
    entries.sort_by_key(std::fs::DirEntry::file_name);
    file_hasher.note_tree_walk(GuardWalk {
        root: top,
        max_entries: CRATE_TREE_MAX_ENTRIES,
        stamp,
    });
    let own = own_dirs_within(directory, &file_hasher.own_dirs);
    let mut hasher = blake3::Hasher::new();
    for entry in entries {
        let name = entry.file_name();
        // A directory in a clone, a file naming the repository in a git
        // worktree: either way it is not what a macro reads, and it differs
        // between checkouts.
        if name == ".git" {
            continue;
        }
        let path = entry.path();
        // Kache's own directories, and what Cargo writes in its home, change
        // while units build.
        if own.contains(&path) {
            continue;
        }
        // What this process cannot read, a macro it starts cannot read either.
        let unreadable = || "unreadable".to_string();
        let content = match std::fs::symlink_metadata(&path) {
            Err(_) => unreadable(),
            Ok(metadata) if metadata.file_type().is_symlink() => match std::fs::read_link(&path) {
                // Where it points, and what a read through it would find.
                Ok(target) => {
                    let found = if path.is_file() {
                        file_hasher
                            .hash_unkeyed(&path)
                            .unwrap_or_else(|_| unreadable())
                    } else {
                        String::new()
                    };
                    format!("symlink:{}:{found}", target.display())
                }
                Err(_) => unreadable(),
            },
            Ok(metadata) if metadata.is_file() => match file_hasher.hash_unkeyed(&path) {
                Ok(hash) => format!("file:{hash}"),
                Err(_) => unreadable(),
            },
            Ok(metadata)
                if metadata.is_dir()
                    && name.as_encoded_bytes().starts_with(b".")
                    && name != ".git" =>
            {
                let roots = vec![TreeRoot::new(path.clone(), b"dot_dir", &[])];
                format!(
                    "dir:{}",
                    tree_digest(roots, file_hasher, CRATE_TREE_MAX_ENTRIES)?
                )
            }
            Ok(_) => continue,
        };
        fold_field(&mut hasher, b"name:", name.as_encoded_bytes());
        fold_field(&mut hasher, b"entry:", content.as_bytes());
    }
    Some(hasher.finalize().to_hex().to_string())
}

/// [`workspace_tree_digest`] with its entry budget supplied.
fn workspace_tree_digest_within(
    workspace: &WorkspaceRoots,
    file_hasher: &FileHasher<'_>,
    max_entries: usize,
) -> Option<String> {
    let target =
        suffix_within(workspace.target.as_os_str(), &workspace.root, 0).unwrap_or_default();
    let target = target.trim_start_matches(['/', '\\']);
    let skipped = [target, ".git"];
    let mut roots = vec![
        TreeRoot::new(workspace.root.clone(), b"workspace", &skipped)
            .skipping_build_dirs()
            .excluding_dirs(&workspace.guard_excluded),
    ];
    if let Some(out_dir) = &workspace.out_dir {
        roots.push(TreeRoot::new(out_dir.clone(), b"out_dir", &[]));
    }
    tree_digest(roots, file_hasher, max_entries)
}

/// Join only when an eligible unit needs discovery. A peer holds the lock
/// until it has published a successful prediction and artifacts; this caller
/// then validates the record and computes its own complete key as usual.
fn prediction_discovery_identity(args: &RustcArgs, file_hasher: &FileHasher<'_>) -> Option<String> {
    if !file_hasher.uses_input_predictions() || has_dylib_extern(&args.externs) {
        return None;
    }
    rustc_shared_prediction_identity(args).or_else(|| rustc_prediction_identity(args))
}

/// Wait under the portable workspace record's identity when one applies,
/// so another checkout can read the record the owner publishes. Registry
/// and standalone units retain their shared-target or local identities.
/// This only coordinates discovery: every waiter validates its own inputs
/// and computes its complete cache key before restoring anything.
fn discovery_flight_identity(args: &RustcArgs, file_hasher: &FileHasher<'_>) -> Option<String> {
    let vars: Vec<_> = args.invocation_env().vars_os().collect();
    workspace_roots(args, &vars)
        .and_then(|workspace| workspace_prediction_identity(args, vars, &workspace))
        .or_else(|| prediction_discovery_identity(args, file_hasher))
        .or_else(|| rustc_shared_prediction_identity(args))
        .or_else(|| rustc_prediction_identity(args))
}

/// Discover the source closure that feeds the key.
///
/// The dep-info pre-pass enumerates the real closure. If it fails we must NOT
/// fabricate a crate-root-only `DepInfo` and key off it: that under-specifies
/// the inputs, so a later build whose transitive sources (`#[path]`,
/// `include_str!`, generated files) changed would produce the same key and
/// restore a stale artifact (kunobi-ninja/kache#323). Propagate the error so
/// the wrapper passes through to the real compiler and never stores under an
/// incomplete input set.
///
/// `None` when the invocation names no source file: there is no closure to
/// discover, and the key simply folds no source or env-dep group.
fn resolve_key_inputs(
    args: &RustcArgs,
    file_hasher: &FileHasher<'_>,
    crate_name: &str,
    env: &KeyEnv,
    out: &mut KeyOutputs,
) -> Result<Option<DepInfo>> {
    if let Some((provided, tree)) = PROVIDED_DEP_INFO.with(|cell| cell.borrow_mut().take()) {
        out.tree_guard = tree;
        crate::phase_trace::decision("prediction", "emitted");
        tracing::trace!("[key:{}] inputs=emitted-dep-info", crate_name);
        return Ok(Some(provided));
    }
    if args.source_file.is_some() {
        let mut prediction = predicted_key_inputs(args, file_hasher, &mut out.tree_guard);
        // Whether this process holds the unit's discovery flight. Only the
        // holder may compile before keying: a peer that also found nothing
        // would compile the same unit a second time instead of waiting for
        // the entry the holder stores.
        let mut owns_flight = false;
        if prediction.is_err()
            && let Some(cache_dir) = &file_hasher.prediction_flight_dir
            && let Some(identity) = discovery_flight_identity(args, file_hasher)
        {
            let tree =
                discovery_flight_note(args, file_hasher, out.tree_guard.as_ref(), &prediction);
            let flight = crate::scheduler::join_discovery_flight_of_tree(
                cache_dir,
                &identity,
                tree.as_deref(),
            );
            let mut lock = flight.lock;
            // The previous owner may have published while this process
            // waited; a flight taken at once had no owner to publish. The
            // tree is digested again: the owner's record carries the digest
            // from before its compile, and the tree may have changed since.
            if flight.waited {
                prediction = predicted_key_inputs(args, file_hasher, &mut out.tree_guard);
                // The owner left nothing this process can use, typically a
                // record of another checkout's tree. Owning the flight would
                // queue every later checkout behind this compile too, one
                // compile at a time. Release it and key the way a peer
                // without the flight does: a peer with the same key restores
                // the entry once it is stored (a holder that compiles before
                // keying holds no compile flight to wait on).
                if let Err(reason) = &prediction
                    && lock.take().is_some()
                {
                    crate::phase_trace::decision("discovery_flight", "released");
                    tracing::debug!(
                        "[key:{}] discovery flight released: the owner's result is unusable here ({})",
                        crate_name,
                        reason.as_str()
                    );
                }
            }
            owns_flight = lock.is_some();
            *file_hasher.discovery_flight.borrow_mut() = lock;
        }
        match prediction {
            Ok(dep_info) => {
                crate::phase_trace::decision("prediction", "validated");
                let mode =
                    parse_verify_predictions(env.var("KACHE_VERIFY_INPUT_PREDICTIONS").as_deref());
                // Verification is the exceptional path: it runs the pre-pass
                // anyway and uses ITS answer, so a disagreement is reported
                // rather than acted on.
                if verifies_prediction(mode, args, env.cwd(), |var| env.var_os(var)) {
                    crate::phase_trace::decision("prediction", "verify-sampled");
                    let discovered = dep_info_pre_pass_for(args, &file_hasher.invocation_env)?;
                    if discovered
                        .as_ref()
                        .is_some_and(|discovered| closures_agree(&dep_info, discovered))
                    {
                        tracing::trace!("[key:{}] inputs=predicted(verified)", crate_name);
                    } else {
                        tracing::warn!(
                            "[key:{}] input prediction disagreed with the dep-info pass; \
                             using the pass. Please report this with the crate and its \
                             dependencies (kunobi-ninja/kache).",
                            crate_name
                        );
                        crate::opcounts::record_prediction_mismatch();
                    }
                    return Ok(discovered);
                }
                tracing::trace!("[key:{}] inputs=predicted", crate_name);
                out.used_prediction = true;
                return Ok(Some(dep_info));
            }
            // A missing prediction only describes this checkout. Another
            // checkout may have stored a portable entry, so compile first
            // only when the store has never held this unit.
            Err(Rejection::NoRecord | Rejection::Disabled | Rejection::NotEligible)
                if owns_flight
                    && DEFER_DISCOVERY.with(std::cell::Cell::get)
                    && file_hasher.store_lacks_unit(
                        crate_name,
                        args.get_codegen_opt("metadata").unwrap_or(""),
                    ) =>
            {
                crate::phase_trace::decision("prediction", "deferred-new-crate");
                tracing::trace!("[key:{}] inputs=deferred(new crate)", crate_name);
                return Err(anyhow::Error::new(DeferredDiscovery { miss_certain: true }));
            }
            Err(reason)
                if owns_flight
                    && DEFER_DISCOVERY.with(std::cell::Cell::get)
                    && COMPILE_WHILE_KEYING.with(std::cell::Cell::get) =>
            {
                crate::phase_trace::decision("prediction", reason.as_str());
                tracing::trace!(
                    "[key:{}] inputs=compile-while-keying({})",
                    crate_name,
                    reason.as_str()
                );
                return Err(anyhow::Error::new(DeferredDiscovery {
                    miss_certain: false,
                }));
            }
            Err(reason) => {
                crate::phase_trace::decision("prediction", reason.as_str());
                tracing::trace!("[key:{}] inputs=dep-info({})", crate_name, reason.as_str())
            }
        }
    }
    dep_info_pre_pass_for(args, &file_hasher.invocation_env)
}

/// Spawn rustc to enumerate the closure. The slow, authoritative answer.
fn dep_info_pre_pass_for(args: &RustcArgs, env: &InvocationEnv) -> Result<Option<DepInfo>> {
    let _trace = crate::phase_trace::phase("dep-info");
    args.source_file
        .as_ref()
        .map(|source| {
            run_dep_info_pass_for(
                &args.rustc,
                args.inner_rustc.as_deref(),
                source,
                &args.all_args,
                args.has_expanded_argfiles(),
                env,
            )
            .with_context(|| {
                format!(
                    "dep-info pre-pass failed for {} — refusing to cache from an \
                     incomplete input set",
                    source.display()
                )
            })
        })
        .transpose()
}

/// Whether this invocation can produce an EXE whose external debug database
/// must pass the pairing audit. Libraries and known non-Windows outputs keep
/// their previous keys. A custom spec's output format is not inferred here.
fn executable_pdb_admission(args: &RustcArgs, rustc_version: &str, custom_target: bool) -> bool {
    args.is_user_facing_executable()
        && args.emits_link()
        && (custom_target
            || args
                .target
                .as_deref()
                .or_else(|| rustc_host_triple(rustc_version))
                .is_none_or(|target| target.split('-').any(|part| part == "windows")))
}

/// Whether this executable's entry stores a macOS `.dSYM`. Since
/// kunobi-ninja/kache#1905 it is stored file by file. An older client would
/// restore such an entry without its bundle, and its own entries hold a
/// `.dsym.tar` this layout replaces, so these executables take a key
/// namespace of their own. Other executables keep their keys.
fn macos_debug_bundle_admission(args: &RustcArgs, target: Option<&str>) -> bool {
    args.is_user_facing_executable()
        && args.emits_link()
        && args.debuginfo_enabled()
        && args.get_codegen_opt("split-debuginfo") != Some("off")
        && target.is_some_and(|target| target.contains("-apple-"))
}

fn checkout_archive_admission(args: &RustcArgs, target: Option<&str>, custom_target: bool) -> bool {
    // With -o the caller chooses the primary file's extension, even for a
    // metadata-only build. Older clients classified archive names as unknown.
    if args.output.as_deref().is_some_and(is_native_archive_path) {
        return true;
    }
    if !args.emits_link() {
        return false;
    }
    let may_emit_import_lib =
        custom_target || target.is_none_or(|triple| triple.contains("windows"));
    // Without --crate-type, a crate-level attribute can request a staticlib.
    // A Windows executable with exports can also produce an import library,
    // including a --test harness built from a library crate.
    args.crate_types.is_empty()
        || (args.is_test && may_emit_import_lib)
        || args
            .crate_types
            .iter()
            .flat_map(|arg| arg.split(','))
            .any(|kind| match kind {
                "staticlib" => true,
                "bin" | "cdylib" | "dylib" | "proc-macro" => may_emit_import_lib,
                _ => false,
            })
}

/// Compute the blake3 cache key for a rustc invocation, with what the
/// computation learned on the way ([`KeyOutputs`]).
///
/// The key captures everything that affects compilation output:
/// - rustc version (full verbose string)
/// - target triple
/// - crate name and type
/// - emit kinds (metadata vs link — distinguishes check from build)
/// - codegen options (opt-level, lto, codegen-units, panic, etc.)
/// - feature flags (sorted)
/// - source file hash
/// - dependency artifact hashes
/// - RUSTFLAGS and relevant env vars
/// - linker identity (for bin/dylib caching)
///
/// The outputs come back whether or not the key does, and belong to this
/// computation alone: nothing carries over from an earlier one (#609).
pub fn compute_cache_key_with_outputs(
    args: &RustcArgs,
    file_hasher: &FileHasher<'_>,
    path_normalizer: &PathNormalizer,
    env: &KeyEnv,
) -> (Result<String>, KeyOutputs) {
    let mut out = KeyOutputs {
        unit_id: args.unit_id(),
        unit_metadata: args.get_codegen_opt("metadata").map(str::to_string),
        ..KeyOutputs::default()
    };
    let key = compute_key_into(args, file_hasher, path_normalizer, env, &mut out);
    (key, out)
}

/// [`compute_cache_key_with_outputs`], for tests that need only the key.
#[cfg(test)]
pub(crate) fn compute_cache_key(
    args: &RustcArgs,
    file_hasher: &FileHasher<'_>,
    path_normalizer: &PathNormalizer,
    env: &KeyEnv,
) -> Result<String> {
    compute_cache_key_with_outputs(args, file_hasher, path_normalizer, env).0
}

fn compute_key_into(
    args: &RustcArgs,
    file_hasher: &FileHasher<'_>,
    path_normalizer: &PathNormalizer,
    env: &KeyEnv,
    out: &mut KeyOutputs,
) -> Result<String> {
    let _trace = crate::phase_trace::phase("key");
    // A key that never reaches compile must not leave remaps for the next unit.
    clear_host_neutral_decision();
    let invocation = &file_hasher.invocation_env;
    // Grouped: the main digest is identical to a plain hasher's; the group
    // tee powers `explain_miss` (kunobi-ninja/kache#131).
    let mut hasher = GroupedHasher::new("compiler");
    let crate_name = args.crate_name.as_deref().unwrap_or("unknown");

    // The unit's OUT_DIR, read here once and passed to everything below that
    // needs it.
    let out_dir = env.var_os("OUT_DIR");
    hasher.path_taint = Some(crate::path_taint::TaintScan::new(
        path_normalizer.checkout_roots(out_dir.as_deref().map(Path::new)),
    ));

    // key version — bump CACHE_KEY_VERSION to invalidate all prior entries
    hasher.update(b"key_version:");
    hasher.update(CACHE_KEY_VERSION.to_string().as_bytes());
    hasher.update(b"\n");
    tracing::trace!("[key:{}] key_version={}", crate_name, CACHE_KEY_VERSION);

    // Older entries can carry arbitrary explicit-emit filenames under a default key.
    fold_field(&mut hasher, b"emit_placement.v1:", b"compiler-owned");

    // Older build-script entries may contain installed launcher bytes instead
    // of compiler output. Retire that namespace without discarding library keys.
    fold_build_script_artifact_recipe(
        &mut hasher,
        crate::build_script::is_launcher_compilation(args),
    );

    // Distinguish configured from unconfigured clients of this same release.
    // Only the stable sentinel/target SET (represented by its deterministic
    // count) is folded — never the machine-local prefix spellings — so two
    // hosts that relocate corresponding configured roots still share keys.
    let configured_base_dirs = path_normalizer.configured_base_dir_count();
    if configured_base_dirs != 0 {
        fold_field(
            &mut hasher,
            b"configured_base_dirs.v1:",
            configured_base_dirs.to_string().as_bytes(),
        );
        tracing::trace!(
            "[key:{}] configured_base_dirs={}",
            crate_name,
            configured_base_dirs
        );
    }

    // rustc version. The closure is resolved first so a registry unit with
    // no build script and no proc-macro can omit the host line. The bytes
    // stay in this position: configured roots, then the version, then clippy.
    let rustc_version = get_rustc_version_for(&args.rustc, invocation)?;
    let emitted = dep_info_provided();
    // A registry unit compiles with the remaps of its whole package in every
    // lane, and its key carries their namespace. An emitted closure follows
    // what its compile applied; a key-first one, what its compile will.
    let remap_set = if emitted {
        applied_registry_remaps(args)
    } else {
        provisional_registry_remaps(args)
    };
    let dep_info = resolve_key_inputs(args, file_hasher, crate_name, env, out)?;
    // Hand the closure back to the wrapper, which records it as a prediction
    // only once the invocation it belongs to has succeeded. The clone is one
    // allocation per closure file against a whole rustc spawn.
    out.dep_info = dep_info.clone();
    let manifest_dir = args
        .invocation_env()
        .var_os("CARGO_MANIFEST_DIR")
        .map(PathBuf::from);
    let sources = dep_info
        .as_ref()
        .map(|info| info.source_files.as_slice())
        .unwrap_or(&[]);
    // Host-neutral only where those remaps reach every source.
    let host_neutral_root = remap_set.as_deref().and_then(|remaps| {
        applicable_host_neutral_root(
            false,
            unit_can_publish_remaps(args.crate_name.as_deref(), args.source_file.as_deref()),
            &UnitClosure {
                crate_name: args.crate_name.as_deref(),
                crate_types: &args.crate_types,
                externs: &args.externs,
                sources,
                manifest_dir: manifest_dir.as_deref(),
                out_dir: out_dir.as_deref().map(Path::new),
                skip_remap: args.skip_path_remap(),
            },
        )
        .filter(|root| remaps_cover_closure(root, sources, remaps))
    });
    let (drop_host, namespace) =
        host_neutral_version_flags(host_neutral_root.is_some(), remap_set.is_some());
    if !emitted {
        publish_host_neutral_decision(args, remap_set);
    }
    hash_rustc_version_for_unit(&mut hasher, &rustc_version, drop_host, namespace);
    tracing::trace!(
        "[key:{}] rustc_version={}",
        crate_name,
        rustc_version.lines().next().unwrap_or("?")
    );

    // Clippy: the driver's own version, its configuration file and the lint
    // arguments Cargo hands it through the environment all change what a
    // successful compile prints, and hits replay diagnostics.
    if args.is_clippy_chain() {
        let identity = clippy_identity_for(&args.rustc, env, invocation)?;
        fold_field(&mut hasher, b"clippy.v1:", identity.as_bytes());
        tracing::trace!(
            "[key:{}] clippy={}",
            crate_name,
            identity.lines().next().unwrap_or("?")
        );
    }

    // target triple
    let target = args
        .target
        .as_deref()
        .unwrap_or_else(|| host_target_triple());
    // `--target=` can be a path to a custom target JSON spec (Firefox /
    // embedded toolchains do this) — flag any absolute machine-local path
    // that lands here unsentinelized.
    check_for_path_leak(target, "target");
    hasher.update(b"target:");
    hasher.update(target.as_bytes());
    hasher.update(b"\n");
    tracing::trace!("[key:{}] target={}", crate_name, target);

    // A `--target` value can be a path to a custom target JSON spec
    // (Firefox / embedded toolchains). That spec encodes data-layout,
    // target-cpu/features, linker, panic strategy, code-model — all
    // codegen-affecting — yet the dep-info pass never lists it, so only
    // the path string above would distinguish two builds. Hash the file
    // CONTENTS too, so editing the spec in place (or a different spec at
    // the same path on another machine) diverges the key. Built-in
    // triples aren't files, so they're unaffected.
    let target_path = Path::new(target);
    let custom_target_file = target_path.is_file();
    if custom_target_file {
        match hash_file(target_path) {
            Ok(spec_hash) => {
                hasher.update(b"target_spec:");
                hasher.update(spec_hash.as_bytes());
                hasher.update(b"\n");
                tracing::trace!("[key:{}] target_spec={}", crate_name, &spec_hash[..16]);
            }
            Err(e) => {
                tracing::warn!(
                    "[key:{}] failed to hash target spec {}: {}",
                    crate_name,
                    target,
                    e
                );
            }
        }
    }

    let compiler_target = args
        .target
        .as_deref()
        .or_else(|| rustc_host_triple(&rustc_version));

    // Pre-audit clients can store an EXE-only entry under the old key. Keep
    // those entries out of every local/remote lookup and committed-peer
    // recheck. Custom specs can choose PE without saying so in
    // their filename, so their linked executables take the same namespace.
    let custom_target = custom_target_file
        || args.target.as_deref().is_some_and(|target| {
            target.contains(['/', '\\'])
                || target.ends_with(".json")
                || invocation.var_os("RUST_TARGET_PATH").is_some()
        });
    fold_apple_deployment_targets(&mut hasher, compiler_target, custom_target, env);
    if executable_pdb_admission(args, &rustc_version, custom_target) {
        hasher.set_group("pe_pdb_admission");
        fold_field(&mut hasher, b"executable_pdb_pairing.v1:", b"verified");
    }
    if macos_debug_bundle_admission(args, compiler_target) {
        hasher.set_group("debug_bundle_layout");
        fold_field(&mut hasher, b"debug_bundle_layout.v2:", b"per-file");
    }

    // Older producers did not scan static archives or Windows import
    // libraries. Their shared entries can contain another checkout's path.
    if checkout_archive_admission(args, compiler_target, custom_target) {
        hasher.set_group("checkout_archive");
        fold_field(&mut hasher, b"checkout_archive.v1:", b"scanned");
    }

    // crate identity
    hasher.set_group("crate");
    if let Some(name) = &args.crate_name {
        hasher.update(b"crate_name:");
        hasher.update(name.as_bytes());
        hasher.update(b"\n");
        tracing::trace!("[key:{}] crate_name={}", crate_name, name);
    }

    // crate types
    for ct in &args.crate_types {
        hasher.update(b"crate_type:");
        hasher.update(ct.as_bytes());
        hasher.update(b"\n");
        tracing::trace!("[key:{}] crate_type={}", crate_name, ct);
    }

    // edition
    if let Some(edition) = &args.edition {
        hasher.update(b"edition:");
        hasher.update(edition.as_bytes());
        hasher.update(b"\n");
        tracing::trace!("[key:{}] edition={}", crate_name, edition);
    }

    hasher.set_group("args");
    // emit kinds (sorted for determinism)
    //
    // `cargo check` runs `rustc --emit=metadata` (produces `.rmeta`);
    // `cargo build` runs `--emit=link` (produces `.rlib`). With every
    // other hashed input identical the two invocations would collide,
    // letting a check's metadata-only entry be served to a build that
    // needs the `.rlib` — a miscache. Hashing `emit` keeps the two
    // keyed apart by design rather than by cargo's incidental per-unit
    // `-C metadata` differing between the two.
    let mut emit: Vec<&String> = args.emit.iter().collect();
    emit.sort();
    for kind in &emit {
        hasher.update(b"emit:");
        hasher.update(kind.as_bytes());
        hasher.update(b"\n");
        tracing::trace!("[key:{}] emit:{}", crate_name, kind);
    }

    // Codegen options grouped by name for determinism. This is a stable sort,
    // so repeated last-wins options retain argv order. Rustc's `-O` and `-g`
    // shorthands are normalized into this same list during parsing.
    let mut codegen_opts: Vec<_> = args
        .codegen_opts
        .iter()
        .filter(|(k, _)| {
            // Skip incremental as it's path-dependent.
            // Skip linker because its value is a machine-local absolute
            // path on toolchain-bootstrapping builds (Firefox/mozbuild
            // sets `-Clinker=/abs/path/to/clang++`). The linker's
            // semantic identity is captured separately via
            // `get_linker_identity` (its `--version` output) which is
            // path-independent.
            k != "incremental" && k != "linker"
        })
        .collect();
    codegen_opts.sort_by_key(|(k, _)| k.as_str());
    // A native MSVC link keys a compiled resource or a manifest named alone
    // by its bytes and place in the MSVC identity below, so its path stays
    // out here ([`codegen_link_argument`]).
    let native_windows_msvc =
        is_native_windows_msvc_link(args, &rustc_version, cfg!(target_os = "windows"), |rustc| {
            get_rustc_version_for(rustc, invocation)
        })?;
    // rustc reads link arguments only when it runs the linker: not for an
    // rlib, a staticlib or a check (`--emit=dep-info,metadata`, which
    // `cargo check --tests` uses). `invokes_linker` fails closed: it splits
    // comma-joined crate types and counts an omitted `--crate-type` as a link.
    let links = args.emits_link() && (args.is_test || args.invokes_linker());
    for (key, value) in &codegen_opts {
        fold_field(&mut hasher, b"codegen_key:", key.as_bytes());
        if let Some(v) = value {
            let v = codegen_link_argument(key, v, native_windows_msvc, links);
            // `-Clink-arg=`, `-Clink-args=…`, `-Cprofile-use=…`, etc. can
            // carry absolute paths. None of these go through
            // PathNormalizer (they're rustc-controlled flags, not env);
            // flag any leaked path so the field is identifiable.
            check_for_path_leak(v, &format!("codegen:{key}"));
            fold_field(&mut hasher, b"codegen_val:", v.as_bytes());
            tracing::trace!("[key:{}] codegen:{}={}", crate_name, key, v);
        } else {
            tracing::trace!("[key:{}] codegen:{}", crate_name, key);
        }
    }

    // `native` reads the same on every machine but compiles for this one.
    let target_spec = crate::host_cpu::target_spec_path(target, invocation);
    if crate::host_cpu::requests_native(
        &args.codegen_opts,
        &args.unstable_flags,
        target_spec.as_deref(),
    ) {
        let identity = crate::host_cpu::native_identity()?;
        fold_field(&mut hasher, b"native_cpu.v1:", identity.as_bytes());
        tracing::trace!("[key:{}] native_cpu={}", crate_name, identity);
    }

    // feature flags (already sorted in args parsing)
    for feat in &args.features {
        hasher.update(b"feature:");
        hasher.update(feat.as_bytes());
        hasher.update(b"\n");
        tracing::trace!("[key:{}] feature:{}", crate_name, feat);
    }

    // cfg flags (non-feature, sorted)
    let mut cfgs: Vec<_> = args
        .cfgs
        .iter()
        .filter(|c| !c.starts_with("feature="))
        .collect();
    cfgs.sort();
    for cfg in &cfgs {
        // Build-script `cargo:rustc-cfg=…` lines reach us as raw strings;
        // mozbuild / embedded crates sometimes emit cfgs that embed
        // generated paths. None go through PathNormalizer — flag leaks.
        check_for_path_leak(cfg, "cfg");
        fold_field(&mut hasher, b"cfg:", cfg.as_bytes());
        tracing::trace!("[key:{}] cfg:{}", crate_name, cfg);
    }

    let mut externs: Vec<_> = args.externs.iter().filter(|e| e.path.is_some()).collect();
    externs.sort_by_key(|e| &e.name);

    let mut hash_paths = Vec::new();
    if let Some(dep_info) = &dep_info {
        hash_paths.extend(dep_info.source_files.iter().map(|p| p.as_path()));
    }
    hash_paths.extend(externs.iter().filter_map(|ext| ext.path.as_deref()));
    file_hasher.prefetch(&hash_paths);

    let outputs_show_paths = !args.skip_path_remap() && !args.may_pack_strings();

    // ── Group A: source files + env deps (from dep-info pre-pass) ──
    hasher.set_group("sources");
    // The reported variables whose value the key holds as rustc saw it.
    let mut keyed_env = HashMap::new();
    if let Some(dep_info) = &dep_info {
        // A source is identified by its stable normalized path and bytes.
        // Hashing only a sorted content multiset lets swapping modules/assets
        // preserve the key while changing semantics (#760). Matched paths use
        // stable sentinels for relocation (#201); unmatched paths stay local
        // rather than risk a false hit.
        let mut hashed: Vec<(Vec<u8>, String)> = Vec::with_capacity(dep_info.source_files.len());
        for file in &dep_info.source_files {
            let file_hash = file_hasher
                .hash(file)
                .with_context(|| format!("hashing source identity {}", file.display()))?;
            let normalized_path =
                keyed_source_path(file, host_neutral_root.as_deref(), path_normalizer)?;
            hashed.push((normalized_path, file_hash));
        }
        hashed.sort();
        for (normalized_path, file_hash) in &hashed {
            fold_field(&mut hasher, b"source_path:", normalized_path);
            fold_field(&mut hasher, b"source_hash:", file_hash.as_bytes());
            tracing::trace!(
                "[key:{}] source:{}={}",
                crate_name,
                String::from_utf8_lossy(normalized_path),
                &file_hash[..16]
            );
        }

        hasher.set_group("env_deps");
        let aliased_out_dir = crate::out_dir_alias::active_alias();
        // Without remapping rustc writes local paths of its own, and a search
        // of the outputs would find those.
        let env_dep_paths = EnvDepPaths::new(out_dir.as_deref(), &dep_info.source_files)
            .with_checked_outputs(outputs_show_paths);
        let mut bakes_out_dir = false;
        let mut env_fields = BTreeMap::new();
        for (var, val) in &dep_info.env_deps {
            fold_field(&mut hasher, b"env_dep_var:", var.as_bytes());
            fold_field(
                &mut hasher,
                b"env_dep_presence.v1:",
                &[u8::from(val.is_some())],
            );
            let Some(val) = val else {
                // NUL cannot occur in an environment value.
                env_fields.insert(
                    var.clone(),
                    blake3::hash(b"\0").to_hex()[..KEY_FIELD_HEX].to_string(),
                );
                tracing::trace!("[key:{}] env_dep:{} (unset)", crate_name, var);
                continue;
            };
            let value = EnvDepValue::new(val);
            let normalized_env_dep = normalize_env_dep_value_with_hasher(
                crate_name,
                var,
                &value,
                &env_dep_paths,
                file_hasher,
                path_normalizer,
                aliased_out_dir.as_deref(),
            );
            bakes_out_dir |= env_dep_bakes_out_dir(var, normalized_env_dep.decision, || {
                env_dep_paths.value_is_under_out_dir(&value)
            });
            env_fields.insert(
                var.clone(),
                blake3::hash(normalized_env_dep.value.as_bytes()).to_hex()[..KEY_FIELD_HEX]
                    .to_string(),
            );
            // A path kache leaves in the value on purpose is no leak.
            hasher.pause_path_scan(normalized_env_dep.decision.keeps_literal_value());
            if normalized_env_dep.decision == EnvDepNormalizationDecision::SharedUnlessEmbedded {
                hasher.fold_unproven_path(&normalized_env_dep.value, val);
                out.unproven_paths.push(PathBuf::from(val));
            } else {
                fold_field(
                    &mut hasher,
                    b"env_dep_val:",
                    normalized_env_dep.value.as_bytes(),
                );
            }
            hasher.pause_path_scan(false);
            if normalized_env_dep.value == *val {
                keyed_env.insert(var.as_str(), val.as_str());
            }
            // Earlier entries hold this value in their dep-info, and earlier
            // releases cannot write it back.
            if crate::env_values::withheld(var, val, args.invocation_env()) {
                fold_field(&mut hasher, b"env_dep_withheld.v1:", b"");
            }
            tracing::trace!(
                "[key:{}] env_dep:{}={} ({})",
                crate_name,
                var,
                normalized_env_dep.value,
                normalized_env_dep.decision.as_str()
            );
        }
        out.env_deps = Some(env_fields);
        out.bakes_out_dir = bakes_out_dir;
    }

    // A macro can read a path Cargo gave this test without rustc reporting it.
    hasher.set_group("env_deps");
    let unreported = unreported_test_paths(env.test_paths(), &keyed_env);
    // Optimized code can use a path without holding it in one piece.
    if !unreported.is_empty() && outputs_show_paths && !args.is_optimized() {
        hasher.fold_unreported_paths(&unreported);
        out.unreported_paths = unreported.iter().map(|(_, path)| path.into()).collect();
    } else {
        hasher.pause_path_scan(true);
        fold_test_paths(&mut hasher, &unreported);
        hasher.pause_path_scan(false);
    }

    // ── Group B: extern crate artifacts ──
    hasher.set_group("externs");
    // Per-dependency digests teed off the same hashes folded below, for
    // `why-miss`'s extern-chain walk (#609). Recording happens unconditionally
    // — it is one map insert per extern, no extra I/O, since the hash is
    // already in hand — while the decision to PERSIST it stays with the
    // wrapper's `explain_miss` gate.
    let mut extern_digests = std::collections::BTreeMap::new();
    // Producing-unit ids, from the artifact filename rather than the extern
    // name, so a renamed or duplicated dependency still joins to its producer
    // (kunobi-ninja/kache#627).
    let mut extern_units = std::collections::BTreeMap::new();
    for ext in &externs {
        if let Some(path) = &ext.path {
            if let Some(unit) = crate::args::unit_id_from_artifact_path(path) {
                extern_units.insert(ext.name.clone(), unit);
            }
            match file_hasher.hash_extern(path) {
                Ok(dep_hash) => {
                    hasher.update(b"extern:");
                    hasher.update(ext.name.as_bytes());
                    hasher.update(b"=");
                    hasher.update(dep_hash.as_bytes());
                    hasher.update(b"\n");
                    record_extern_digest(
                        &mut extern_digests,
                        &ext.name,
                        dep_hash.get(..KEY_FIELD_HEX).unwrap_or(&dep_hash),
                    );
                    tracing::trace!(
                        "[key:{}] extern:{}={}",
                        crate_name,
                        ext.name,
                        &dep_hash[..16]
                    );
                }
                Err(_) => {
                    // Sysroot crate (std, core, etc.) — identity is determined by
                    // rustc version + name, both already in the hash. Use a sentinel
                    // instead of the absolute path to enable cross-machine sharing.
                    hasher.update(b"extern_unreadable:");
                    hasher.update(ext.name.as_bytes());
                    hasher.update(b"\n");
                    record_extern_digest(&mut extern_digests, &ext.name, EXTERN_UNREADABLE);
                    tracing::trace!("[key:{}] extern_unreadable:{}", crate_name, ext.name);
                }
            }
        }
    }
    out.externs = Some(extern_digests);
    out.extern_units = Some(extern_units);
    search_path_crates::fold(
        &mut hasher,
        args,
        dep_info.as_ref().map(|info| info.source_files.as_slice()),
        file_hasher,
    )?;

    hasher.set_group("package_metadata");
    for (name, value) in package_metadata(args, env) {
        fold_field(&mut hasher, b"package_metadata.v1:", name.as_bytes());
        fold_field(
            &mut hasher,
            b"package_metadata_value:",
            value.as_encoded_bytes(),
        );
        tracing::trace!("[key:{}] package_metadata:{}={:?}", crate_name, name, value);
    }

    // RUSTFLAGS — normalize via PathNormalizer (canonical-prefix
    // sentinel substitution; supersedes the older CWD-only
    // `normalize_flags` for cache-key purposes), then collapse runs of
    // whitespace into single spaces. Cargo / mach assemble the env
    // value with cosmetically-varying whitespace (multiple spaces
    // between flags, trailing spaces) across compile profiles, which
    // produced different hash inputs for semantically-identical flag
    // sets. Order is preserved — `-Cfoo=a -Cfoo=b` differs from
    // `-Cfoo=b -Cfoo=a` because later flags override earlier ones in
    // rustc's parser.
    hasher.set_group("args");
    if let Some(rustflags) = env.var("RUSTFLAGS") {
        // Scrub the per-checkout `from` of any `--remap-path-prefix` BEFORE
        // sentinel normalization, so a checkout path the PathNormalizer would
        // only partially rewrite collapses to a single sentinel and clones
        // converge.
        let scrubbed = scrub_remap_from_prefixes(rustflags.split_whitespace()).join(" ");
        let normalized = normalize_rustflags(&path_normalizer.normalize(&scrubbed));
        hasher.update(b"RUSTFLAGS:");
        hasher.update(normalized.as_bytes());
        hasher.update(b"\n");
        tracing::trace!("[key:{}] RUSTFLAGS={}", crate_name, normalized);
    }

    // CARGO_ENCODED_RUSTFLAGS (cargo's way of passing flags)
    if let Some(flags) = env.var("CARGO_ENCODED_RUSTFLAGS") {
        // Same scrub as RUSTFLAGS; the encoded form is `\x1f`-separated, so
        // tokenize on that (a space-form `--remap-path-prefix` is its own unit
        // with the value in the next unit).
        let scrubbed = scrub_remap_from_prefixes(flags.split('\x1f')).join("\x1f");
        let normalized = path_normalizer.normalize(&scrubbed);
        hasher.update(b"CARGO_ENCODED_RUSTFLAGS:");
        hasher.update(normalized.as_bytes());
        hasher.update(b"\n");
        tracing::trace!(
            "[key:{}] CARGO_ENCODED_RUSTFLAGS={}",
            crate_name,
            normalized
        );
    }

    // Direct argv remaps are codegen inputs too: they alter `file!()`, panic
    // locations, and debug paths. Normalize known machine-local prefixes on
    // FROM, but retain unrelated FROM values because matching vs non-matching
    // mappings are semantically different. Keep TO verbatim because it is
    // embedded in the artifact, and preserve order because overlapping remaps
    // are order-sensitive.
    for value in &args.remap_path_prefixes {
        let normalized = normalize_direct_remap_value(value, path_normalizer);
        fold_field(
            &mut hasher,
            b"argv_remap_path_prefix.v1:",
            normalized.as_bytes(),
        );
        tracing::trace!(
            "[key:{}] argv --remap-path-prefix={}",
            crate_name,
            normalized
        );
    }

    // The scope decides which outputs path remaps apply to, Kache's own remaps
    // included, so it decides whether metadata, debug info or diagnostics keep
    // the checkout path. Fold every occurrence as passed: rustc refuses a
    // repeated flag. Only builds that pass the flag fold anything, so there is
    // no CACHE_KEY_VERSION bump.
    for scope in &args.remap_path_scopes {
        fold_field(&mut hasher, b"argv_remap_path_scope.v1:", scope.as_bytes());
        tracing::trace!("[key:{}] argv --remap-path-scope={}", crate_name, scope);
    }

    // RUSTC_BOOTSTRAP changes what rustc accepts — nightly-only
    // `#![feature(...)]` and unstable `-Z` flags on a stable/beta toolchain —
    // so byte-identical source can compile differently (or succeed vs fail)
    // purely because this var is set. It's consumed by the driver and never
    // surfaces as a source env-dep, so the `-Z`/`#![feature]` bytes are keyed
    // but the var's presence was not. Fold it in only when set, so the key is
    // byte-identical for the common case (var unset): no CACHE_KEY_VERSION bump
    // and no cache invalidation for existing users.
    if let Some(bootstrap) = env.var("RUSTC_BOOTSTRAP")
        && !bootstrap.is_empty()
    {
        hasher.update(b"RUSTC_BOOTSTRAP:");
        hasher.update(bootstrap.as_bytes());
        hasher.update(b"\n");
        tracing::trace!("[key:{}] RUSTC_BOOTSTRAP={}", crate_name, bootstrap);
    }

    // Sysroot override (`--sysroot`). Selects which std/core/proc-macro
    // libs rustc links against, so two builds of the same rustc binary
    // with different sysroots (custom-built std, `-Zbuild-std`) must not
    // collide. Normalized so a standard rustup layout still shares
    // across machines while a genuinely different path diverges. Only the
    // path is keyed, so one inside a target dir keeps that dir's name.
    hasher.set_group("link");
    if let Some(sysroot) = &args.sysroot {
        let normalized = path_normalizer.normalize_path_only(sysroot.to_string_lossy());
        hasher.update(b"sysroot:");
        hasher.update(normalized.as_bytes());
        hasher.update(b"\n");
        tracing::trace!("[key:{}] sysroot={}", crate_name, normalized);
    }

    // Native link search paths (`-L [KIND=]PATH`). `dependency=`/`crate=`
    // entries hold no native library and are machine-local, so their paths
    // are skipped: the content-hashed `--extern` rlibs and
    // `search_path_crates` above stand for the crates in them.
    // Build-script-supplied `native=`/`framework=`/bare paths
    // DO change a linked artifact and are kept (path-normalized for
    // cross-machine stability). Order is preserved — link order is
    // significant, and a stable argv from cargo keeps the key stable.
    // Real (un-normalized) build-script search dirs, kept for resolving `-l`
    // static libs to a content hash below (#421). `native=`/bare entries are the
    // OUT_DIR dirs a `cc`/`cmake` build script emits; `dependency=`/`crate=` are
    // cargo's own rlib dirs (redundant with content-hashed externs).
    let mut native_search_dirs: Vec<PathBuf> = Vec::new();
    // `framework=` dirs, the only ones rustc hands the linker as `-F`.
    let mut framework_search_dirs: Vec<PathBuf> = Vec::new();
    for spec in &args.link_search {
        let (kind, path) = link_search_kind(spec);
        if matches!(kind, Some("dependency") | Some("crate")) {
            continue;
        }
        // `all=` and bare/`native=` dirs all search native libs (rustc's `-L`
        // default kind is `all`); a `static=` lib can resolve in any of them.
        if matches!(kind, None | Some("native") | Some("all")) {
            native_search_dirs.push(file_hasher.resolve_path(Path::new(path))?);
        }
        if kind == Some("framework") {
            framework_search_dirs.push(file_hasher.resolve_path(Path::new(path))?);
        }
        if kind == Some("native")
            && let Some(identity) =
                out_dir_native_search_identity(args, Path::new(path), out_dir.as_deref())
        {
            // A separate length-prefixed namespace avoids both old key-only
            // aliases and separator ambiguity in a literal Unix filename.
            fold_field(&mut hasher, b"link_search_native_out_dir.v1:", &identity);
            tracing::trace!(
                "[key:{}] link_search_native_out_dir:{}",
                crate_name,
                String::from_utf8_lossy(&identity).escape_debug()
            );
            continue;
        }
        let normalized = link_search_spelling(args, path, path_normalizer);
        hasher.update(b"link_search:");
        if let Some(k) = kind {
            hasher.update(k.as_bytes());
            hasher.update(b"=");
        }
        hasher.update(normalized.as_bytes());
        hasher.update(b"\n");
        tracing::trace!(
            "[key:{}] link_search:{}{}{}",
            crate_name,
            kind.unwrap_or(""),
            if kind.is_some() { "=" } else { "" },
            normalized
        );
    }

    // Native libraries to link (`-l`). The name alone (machine-independent;
    // a build script repointing `-l` to a different lib is caught here) is
    // hashed raw, order preserved (static link order is significant).
    //
    // The name does NOT capture a `static=` lib whose *content* changed in
    // place — same `-l` name, same `-L` path, different bytes. rustc bundles a
    // `static=` archive INTO the produced rlib/binary, so its bytes are part of
    // the output: an unchanged key there is a stale-artifact false hit (#421).
    // [`fold_native_link_inputs`] hashes the archives a unit's output carries:
    // its `static` specs, the archives a Unix link picks for its other `-l`
    // specs, files named in its link arguments, and every archive in its `-L`
    // dirs outside Cargo's packages and the system library dirs. A `:RENAME`
    // or unknown modifier is uncacheable.
    // Direct command-line native Windows MSVC libraries are handled separately
    // below: their import-library bytes affect the executable and are hashed
    // as part of the host link identity. That identity also hashes compiled
    // resources; other raw files and explicit manifest inputs stay refused.
    // Linker order/section-order/map files and opaque response files require
    // side-input/output handling beyond the archive key. Fail closed instead
    // of caching an invocation whose auxiliary behavior cannot be reproduced.
    if native_linker_side_files_are_unmodeled(args) {
        anyhow::bail!("native linker order/map/response side files are not cacheable");
    }
    // Only a link searches for libraries, so only a link reads the host.
    let link_rustc_version = if args.invokes_linker() {
        Some(rustc_version_for_native_link(
            args,
            &rustc_version,
            |rustc| get_rustc_version_for(rustc, invocation),
        )?)
    } else {
        None
    };
    let rustc_host = link_rustc_version.as_deref().and_then(rustc_host_triple);
    let target = link_target(args.target.as_deref(), rustc_host);
    let unit_out_dir = out_dir
        .map(|path| file_hasher.resolve_path(Path::new(&path)))
        .transpose()?;
    let msvc = args
        .target
        .as_deref()
        .map_or(cfg!(all(windows, target_env = "msvc")), |t| {
            t.ends_with("-windows-msvc")
        });
    let loose_coff = msvc
        && !native_search_dirs.is_empty()
        && args.emits_rlib()
        && !args.links_native_closure()
        && !args.is_test
        && !packs_bundled_libs(&args.unstable_flags);
    let native_archives = fold_native_link_inputs(
        &mut hasher,
        args,
        &NativeSearchDirs {
            native: &native_search_dirs,
            framework: &framework_search_dirs,
        },
        &NativeLinkContext {
            native_windows_msvc,
            target,
            default_dirs: default_library_dirs(
                target,
                rustc_host,
                env.var_os("LIBRARY_PATH").as_deref(),
            )
            .iter()
            .map(|path| file_hasher.resolve_path(path))
            .collect::<Result<Vec<_>>>()?,
            out_dir: unit_out_dir.as_deref(),
            build_tree: build_tree_roots(args),
            system_dirs: system_library_dirs(),
            path_normalizer,
        },
        file_hasher,
        loose_coff,
    )?;
    // An rlib that bundles nothing keeps the variant: the wrapper's bundle
    // audit certifies it only when the rlib holds no member besides rustc's own.
    if native_archives.bundled.iter().any(|b| b.packed) {
        hasher.loose_coff = None;
    }
    // An rlib that bundles an archive the key did not hash is refused at
    // store time (see the wrapper's bundle audit). Entries stored by clients
    // without that audit must not serve this one.
    if needs_native_bundle_audit(args, &native_archives.dirs) {
        hasher.set_group("native_bundle_audit");
        fold_field(&mut hasher, b"native_bundle_audit.v3", b"");
        tracing::trace!("[key:{}] native_bundle_audit", crate_name);
    }
    out.native_archives = Some(native_archives);

    // Unstable `-Z` flags arriving on argv outside RUSTFLAGS. Can change
    // codegen (`-Zsanitizer`, `-Zshare-generics`, …); hashed raw, except
    // `-Z threads`, which only sets front-end parallelism (#1856).
    hasher.set_group("args");
    let backend_dylib = args.codegen_backend_dylib();
    for z in &args.unstable_flags {
        // Artifact bytes do not depend on the parallel front end's thread
        // count. `-Zthreads=8` and `-Z threads=8` both parse as `threads=8`.
        // A different name, including one that merely contains `threads`,
        // stays keyed.
        if is_threads_unstable_flag(z) {
            continue;
        }
        // A backend dylib is keyed by its content, not its path: the wrapper
        // only reaches here for one when the user trusts it, and rebuilding
        // the backend in place must change the key while another checkout's
        // identical backend must not.
        if let Some(path) = z
            .strip_prefix("codegen-backend=")
            .filter(|path| Some(*path) == backend_dylib)
        {
            let content = file_hasher
                .hash(Path::new(path))
                .with_context(|| format!("hashing codegen backend {path}"))?;
            fold_field(
                &mut hasher,
                b"codegen_backend_content.v1:",
                content.as_bytes(),
            );
            tracing::trace!("[key:{}] codegen_backend_content:{}", crate_name, content);
            continue;
        }
        hasher.update(b"unstable:");
        hasher.update(z.as_bytes());
        hasher.update(b"\n");
        tracing::trace!("[key:{}] unstable:{}", crate_name, z);
    }
    // A backend selected by name (`cranelift`, `gcc`) is a library in the
    // toolchain that `rustc -vV` does not describe: a toolchain built from
    // source can replace it without reporting a new version.
    if let Some(backend) = args.codegen_backend_name() {
        for (library, content) in
            toolchain_codegen_backends_for(args, &rustc_version, backend, file_hasher, invocation)?
        {
            fold_field(
                &mut hasher,
                b"codegen_backend_library.v1:",
                library.as_bytes(),
            );
            fold_field(
                &mut hasher,
                b"codegen_backend_content.v1:",
                content.as_bytes(),
            );
            tracing::trace!(
                "[key:{}] codegen_backend_library:{} {}",
                crate_name,
                library,
                content
            );
        }
    }

    // Parallel frontend compilation changes the compiler execution mode and
    // can affect emitted artifacts. Preserve occurrence order because rustc
    // applies repeated values last-wins.
    for jobs in &args.frontend_jobs {
        fold_field(&mut hasher, b"frontend_jobs.v1:", jobs.as_bytes());
        tracing::trace!("[key:{}] frontend_jobs:{}", crate_name, jobs);
    }

    // Residual argv tokens (kunobi-ninja/kache#324): flags kache does not model
    // explicitly still reach rustc and can affect codegen (for example a
    // future flag), yet were previously invisible to the key — the `_ => {}`
    // catch-all in `args.rs` dropped them. Fold the NORMALIZED, sorted residual
    // under a versioned tag so an unmodeled codegen-affecting flag changes the
    // key. Modeled diagnostics / lint / query / path flags are stripped
    // during arg parsing, so they never reach here. Normalize via PathNormalizer
    // (a residual token can embed a machine-local path, keyed by that path
    // alone) and sort so argv order and host paths don't perturb the key.
    // Folded only when non-empty, so the
    // common case (no residual) is byte-identical and needs no
    // CACHE_KEY_VERSION bump (same precedent as RUSTC_BOOTSTRAP above).
    if !args.residual_args.is_empty() {
        let mut residual: Vec<String> = args
            .residual_args
            .iter()
            .map(|tok| path_normalizer.normalize_path_only(tok))
            .collect();
        residual.sort();
        for tok in &residual {
            check_for_path_leak(tok, "residual_arg");
            fold_field(&mut hasher, b"residual_args.v1:", tok.as_bytes());
            tracing::trace!("[key:{}] residual_arg:{}", crate_name, tok);
        }
        // Surface unmodeled ("exotic") rustc flags so it is visible which ones
        // appear in real builds (kunobi-ninja/kache#183). They are already folded
        // into the key above, so they cannot cause a false hit; this is a prompt
        // to model them explicitly for precise keying (or to report them). Raw
        // tokens (not the path-normalized form) so they match what was passed.
        // Fires per cacheable invocation, which is rare: direct-argv unmodeled
        // flags only, since -C/-Z and RUSTFLAGS are already modeled.
        let mut raw: Vec<&str> = args.residual_args.iter().map(String::as_str).collect();
        raw.sort_unstable();
        raw.dedup();
        tracing::warn!(
            "[key:{}] {} unmodeled rustc flag(s) folded into the cache key \
             (kache does not model these; keyed defensively so they cannot cause \
             a false hit, but model them for precise keying): {}",
            crate_name,
            raw.len(),
            raw.join(" "),
        );
    }

    // Always fold the version tag, including when no format was explicit:
    // older clients stored arbitrary diagnostic formats under that default key.
    //
    // A unit whose lints are all capped at `allow` (Cargo's dependencies) keys
    // only what rustc emits besides rendered text, and none of its lint levels:
    // see `RustcArgs::capped_presentation` for why neither changes its
    // artifacts or its outcome. Its own tag keeps these entries apart from
    // every key an older client computes. Rendered text is stored under a key
    // derived from the dropped flags (`wrapper::rustc_diagnostics`).
    let capped = args.capped_presentation();
    hasher.set_group("diagnostics");
    if let Some(capped) = &capped {
        fold_field(
            &mut hasher,
            b"diagnostics.capped.v1:",
            capped.emission.as_bytes(),
        );
        tracing::trace!(
            "[key:{}] diagnostics_capped:{}",
            crate_name,
            capped.emission
        );
    } else {
        fold_field(&mut hasher, b"diagnostics.v1:", b"");
        for flag in args.cache_key_diagnostic_flags() {
            fold_field(&mut hasher, b"diagnostic_arg:", flag.as_bytes());
        }
    }

    // Outcome-affecting lint configuration (-A/-W/-D/-F, their long forms,
    // --force-warn, --cap-lints, and --check-cfg): two invocations differing
    // only here can disagree about whether compilation succeeded while
    // producing identical object bytes on success. In particular, allow/warn
    // levels interact with deny groups, and --check-cfg feeds unexpected_cfgs.
    // A hit replays success, which would flip a build that `-D warnings`
    // should have failed to green. The flags are captured during parsing
    // (see `OUTCOME_AFFECTING_VALUE_FLAGS` in args.rs) and folded here. v28
    // invalidates prior entries because v27 was released with these inputs
    // missing and old clients can still populate that shared schema.
    //
    // Folded in ARGV ORDER, deliberately unsorted. The captured vector is a
    // flat token stream (`-D`, `warnings`, `--force-warn`, `deprecated`), so
    // sorting would both break the flag↔value pairing — `-D unsafe_code -F
    // warnings` and `-F unsafe_code -D warnings` share a sorted multiset but
    // not an outcome — and erase order, which rustc itself treats as
    // meaningful (the last level named for a lint wins). A stable argv order
    // for a given build config means keeping it costs no hits.
    if let Some(capped) = &capped {
        // Every lint is `allow` under the single cap, so the levels named
        // around it decide nothing; `--check-cfg` stays, as rustc rejects a
        // malformed one.
        hasher.set_group("outcome_lints");
        fold_field(&mut hasher, b"outcome_lint.capped.v1:", b"allow");
        for tok in &capped.kept_outcome_flags {
            check_for_path_leak(tok, "outcome_lint");
            fold_field(&mut hasher, b"outcome_lint.v1:", tok.as_bytes());
            tracing::trace!("[key:{}] outcome_lint:{}", crate_name, tok);
        }
    } else if !args.outcome_lint_flags.is_empty() {
        hasher.set_group("outcome_lints");
        for tok in &args.outcome_lint_flags {
            // Fold raw: check-cfg accepts arbitrary string values, including
            // path-looking text. Path normalization could collapse two
            // distinct accepted-value sets and reopen a false hit.
            // The leak check is observability-only; it never rewrites the key.
            check_for_path_leak(tok, "outcome_lint");
            fold_field(&mut hasher, b"outcome_lint.v1:", tok.as_bytes());
            tracing::trace!("[key:{}] outcome_lint:{}", crate_name, tok);
        }
    }

    // Relevant CARGO_CFG_* env vars (sorted for determinism —
    // environment iteration order is platform-defined and not stable)
    hasher.set_group("env_cfg");
    let cargo_cfgs = cargo_cfg_pairs(env.cargo_cfgs());
    tracing::trace!("[key:{}] cargo_cfg_count={}", crate_name, cargo_cfgs.len());
    for (key, value) in &cargo_cfgs {
        // Cargo derives CARGO_CFG_* from `--cfg` flags. Build scripts (and
        // mozbuild specifically) emit cfgs that can embed absolute paths;
        // those land here uncensored. Flag leaks so the offending var
        // name is visible in the warn. The lossy forms are diagnostic
        // only; the hash folds the lossless bytes.
        let key_lossy = key.to_string_lossy();
        check_for_path_leak(&value.to_string_lossy(), &format!("cargo_cfg:{key_lossy}"));
        hasher.update(&env_text_key_bytes(key));
        hasher.update(b"=");
        hasher.update(&env_text_key_bytes(value));
        hasher.update(b"\n");
    }

    // Linker identity for bin/dylib targets
    hasher.set_group("link");
    fold_generic_linker_identity(&mut hasher, args, native_windows_msvc, |args| {
        get_linker_identity_for(args, invocation)
    });
    if !native_windows_msvc {
        fold_cross_link_driver_for(
            &mut hasher,
            args,
            &rustc_version,
            cfg!(target_os = "linux"),
            cfg!(target_os = "macos"),
            |driver| file_hasher.hash(driver),
            invocation,
        )?;
    }

    // A native Linux linked artifact also depends on the host libc ABI. The
    // rustc host triple does not include the libc version, so two machines with
    // the same rustc/linker versions could otherwise share an incompatible
    // bin/dylib through a remote cache (kunobi-ninja/kache#127). Cross targets
    // deliberately skip this HOST signal: their libc comes from the target
    // sysroot/toolchain, and poisoning those keys with the build host would
    // only destroy valid cross-machine hits without identifying that sysroot.
    // Probe failure is an error, making the wrapper pass through instead of
    // risking a shared-cache false hit.
    fold_native_host_libc_signature_for(
        &mut hasher,
        args,
        &rustc_version,
        cfg!(target_os = "linux"),
        |family| probe_linux_libc_signature_for(family, invocation),
        invocation,
    )?;

    // Stronger than the version string above: hash the CRT/startup objects and
    // libc the driver actually places (Linux), and the SDK identity (macOS).
    // Two hosts with the same `cc --version` / libc version banner and
    // different object bytes then miss instead of sharing. If none of the
    // essentials resolve, fail closed — passthrough rather than a key that
    // claims to have pinned a runtime neither host identified. v29.
    let search = crate::native_link_key::DriverSearch::default();
    fold_native_link_runtime_identity_for(
        &mut hasher,
        args,
        &rustc_version,
        cfg!(target_os = "linux"),
        cfg!(target_os = "macos"),
        |driver| {
            // Placements come from the memo while the searched directories
            // are unchanged; content hashes are still reused only with an
            // unchanged file fingerprint, through the same guards as other
            // key inputs.
            native_linux_link_objects_for(
                &crate::config::probe_memo_dir_for(invocation)?,
                driver,
                |path| file_hasher.hash(path),
                &search,
                invocation,
            )
        },
        |driver, rustc_version| {
            let memo_dir = crate::config::probe_memo_dir_for(invocation)?;
            let memo = Some((memo_dir.as_path(), &search));
            let linker = native_linker_for(args, rustc_version, driver, memo, invocation)?;
            file_hasher.hash(&linker)
        },
        |sdkroot| match crate::native_link_key::sdk_identity_for_invocation(sdkroot, invocation)? {
            Some(identity) => native_macos_link_identity_for(
                identity,
                args,
                |path| file_hasher.hash(path),
                invocation,
            ),
            None => anyhow::bail!("the macOS SDK could not be identified"),
        },
        env,
        invocation,
    )?;

    // Native Windows MSVC links depend on the selected COFF linker/compiler,
    // the architecture-specific MSVC/SDK/UCRT environment, and the runtime
    // import/static libraries. The probe is strictly host-native: metadata,
    // cross-target links, and windows-gnu links must remain portable and must
    // not execute or inspect host tools. A failed probe bubbles out so the
    // wrapper passes through rather than sharing an unidentified executable;
    // so does any `-C link-arg` that names an input file the identity does
    // not hash (see `windows_native_link_search_dirs`).
    fold_native_windows_msvc_identity_for(
        &mut hasher,
        args,
        &rustc_version,
        cfg!(target_os = "windows"),
        file_hasher,
        |linker, architecture, host, search_dirs| {
            probe_native_windows_msvc_identity_for(
                linker,
                architecture,
                &rustc_tool_dirs_for(args, host, invocation)?,
                search_dirs,
                args,
                file_hasher,
                invocation,
            )
        },
        invocation,
    )?;

    // Path remapping status: kache injects multi-prefix
    // `--remap-path-prefix` flags (one per PathNormalizer rule) for
    // reproducible builds across machines — but skips them under
    // coverage instrumentation (tarpaulin / llvm-cov need original
    // paths in profraw to map coverage back to source) or when the user
    // opts out via `KACHE_RUSTC_PATH_NORMALIZE=0` (local profiler /
    // debugger source lookup needs real paths, kunobi-ninja/kache#480).
    // Since this produces different binaries, the key must reflect the
    // choice — the opt-out namespace hashes `remap:none`, so a build with
    // remapping disabled never collides with a default remapped artifact.
    // This uses the SAME `args.skip_path_remap()` decision (a parse-time
    // snapshot) that `RustcCompiler::execute` uses to gate injection, so the
    // key can never claim one remap state while the binary was built with the
    // other, breaking the byte-for-byte cache invariant.
    //
    // We hash the SENTINEL set (not the prefix paths) so the key
    // stays portable across machines — different hosts have
    // different `$HOME` / `$CARGO_HOME` prefixes but the same
    // sentinel categories, so the key is identical.
    hasher.set_group("remap");
    let remap = if args.skip_path_remap() {
        hasher.update(b"remap:none\n");
        // Whenever remap injection is skipped — the `KACHE_RUSTC_PATH_NORMALIZE=0`
        // opt-out OR a coverage build (llvm-cov / tarpaulin need real paths in
        // the profraw) — rustc bakes real machine-local paths into DWARF instead
        // of sentinels. Those paths are NOT otherwise in the key (path-bearing
        // inputs are still normalized and source is hashed by content), so
        // without this fold two different checkouts compute the same `remap:none`
        // key and a shared cache would serve one checkout's real-path artifact to
        // another (kunobi-ninja/kache#480 for the opt-out; the same hazard for
        // coverage). Fold the raw local prefixes that would have been remapped so
        // the key is path-local, matching the cc `KACHE_CC_PATH_NORMALIZE=0`
        // "keys become path-literal" contract.
        let sources = dep_info
            .as_ref()
            .map_or(&[][..], |dep_info| &dep_info.source_files[..]);
        // These paths make the key path-local on purpose.
        hasher.pause_path_scan(true);
        fold_unremapped_path_identity(
            &mut hasher,
            args,
            path_normalizer,
            env,
            sources,
            out.bakes_out_dir,
        );
        hasher.pause_path_scan(false);
        "none".to_string()
    } else {
        hasher.update(b"remap:multi-prefix\n");
        // Only the remap on/off choice is keyed (above) — it is the
        // binary-affecting bit: coverage builds skip remapping because
        // tarpaulin / llvm-cov need original paths in the profraw. The
        // SPECIFIC sentinel set is deliberately NOT folded into the key.
        // Its membership depends on which machine-local dirs exist relative
        // to the build ($TMPDIR, %PROGRAMFILES%, $CARGO_HOME, …), so it
        // varied across machines and — when the build tree sat INSIDE one of
        // those dirs — across relocations: an out-of-tree build under the
        // system tempdir dropped the <TMPDIR> rule via the prefix de-dupe,
        // diverging the key and missing on relocate (kunobi-ninja/kache#399).
        // The set is also redundant: any path that actually reaches the
        // compile is already keyed through its normalized env-dep / source /
        // link field (rewritten to these same sentinels), and
        // `--remap-path-prefix` only neutralizes rustc-emitted file paths,
        // never `env!` runtime values (those are keyed separately). Rendered
        // here for the diagnostic trace only.
        let remap_args = path_normalizer.remap_args();
        let mut targets: Vec<String> = remap_args
            .iter()
            .filter_map(|a| a.split('=').next_back().map(str::to_string))
            .collect();
        targets.sort();
        targets.dedup();
        format!("multi-prefix({})", targets.join(","))
    };
    tracing::trace!("[key:{}] remap={}", crate_name, remap);

    out.loose_coff_key = hasher
        .loose_coff
        .as_ref()
        .map(|alternate| alternate.finalize().to_hex().to_string());
    out.literal_paths_key = hasher
        .literal_paths
        .as_ref()
        .map(|alternate| alternate.finalize().to_hex().to_string());
    out.path_tainted_fields = hasher
        .path_taint
        .take()
        .map(crate::path_taint::TaintScan::into_fields)
        .unwrap_or_default();
    let (hash, fields) = hasher.finalize_with_fields();
    out.fields = Some(fields);
    let key = hash.to_hex().to_string();
    tracing::trace!("[key:{}] final={}", crate_name, &key[..16]);
    complete_key(env, key)
}

/// Record one `--extern` digest for the event log. Cargo can pass a dependency
/// twice under one name, as `.rlib` and `.rmeta`; both digests are kept, in
/// key order, so a change in either shows.
fn record_extern_digest(digests: &mut BTreeMap<String, String>, name: &str, digest: &str) {
    digests
        .entry(name.to_string())
        .and_modify(|seen| {
            seen.push(EXTERN_DIGEST_SEPARATOR);
            seen.push_str(digest);
        })
        .or_insert_with(|| digest.to_string());
}

/// `key`, unless key computation read a variable its snapshot does not hold.
/// That input would have folded as unset whatever its value, so two builds
/// that differ in it could share the key; the invocation runs uncached.
fn complete_key(env: &KeyEnv, key: String) -> Result<String> {
    anyhow::ensure!(
        !env.read_undeclared(),
        "key computation read an environment variable missing from KEY_ENV_VARS"
    );
    Ok(key)
}

/// Fold the raw, un-normalized machine-local path prefixes into the key so any
/// unremapped (`remap:none`) build's key is path-local — both the
/// `KACHE_RUSTC_PATH_NORMALIZE=0` opt-out and coverage builds.
///
/// With remapping disabled rustc bakes real paths into DWARF (`comp_dir` = the
/// working directory; `decl_file`s under the workspace / `$CARGO_TARGET_DIR` /
/// `$CARGO_HOME` / `$RUSTUP_HOME` / `$HOME` / the tempdir / a build-script
/// `OUT_DIR`). Without this fold the rest of `compute_cache_key` normalizes
/// those path inputs to sentinels and hashes source by normalized path/content,
/// `remap:none` key path-independent and letting a shared cache hand one
/// checkout's real-path artifact to another (kunobi-ninja/kache#480 for the
/// opt-out; the same hazard for coverage).
///
/// The discriminator set is the normalizer's OWN [`PathNormalizer::raw_prefixes`]
/// — precisely the prefixes it would have remapped, so the key diverges whenever
/// the baked paths would, and the fold stays complete as normalizer rules evolve
/// (`<TARGET>`, `<BASE_DIR>`, the Windows roots, path-only env vars, …) rather
/// than tracking a hand-maintained env subset. cwd and the crate source path are
/// folded explicitly too: cargo passes a *relative* crate source, so `comp_dir`
/// (the cwd) is the load-bearing per-checkout discriminator, and this keeps the
/// fold meaningful even under a normalizer with no rules (tests / degraded env).
/// A path baked into DWARF that lies OUTSIDE every prefix is not normalized in
/// the key either, so it already reaches the key raw via its dep-info field — no
/// separate handling needed here.
///
/// trybuild is the exception (kunobi-ninja/kache#1190). It skips remapping so
/// its diagnostics still match the snapshots, and every crate it builds,
/// including registry dependencies, takes that path. A registry rmeta records
/// the package directory and the source file, not `--out-dir`. Folding the
/// per-worktree target prefix anyway made those dependencies miss in every
/// checkout. A trybuild unit therefore folds a prefix only when the working
/// directory, the source, or an `OUT_DIR` the compile reads is under it.
/// Cargo sets `OUT_DIR` for every crate with a build script, but the rmeta
/// records that path only when the crate reads from it: a dep-info `sources`
/// file under it (an `include!`d generated file), or an env dep that keeps an
/// `OUT_DIR` path as its value (`bakes_out_dir`). Coverage and the normalize
/// opt-out keep folding every prefix: their artifacts carry the paths the
/// profraw and the debugger look up.
fn fold_unremapped_path_identity<H: KeyFold>(
    hasher: &mut H,
    args: &RustcArgs,
    path_normalizer: &PathNormalizer,
    env: &KeyEnv,
    sources: &[PathBuf],
    bakes_out_dir: bool,
) {
    hasher.update(b"unremapped_path_identity:v1\n");

    if let Some(cwd) = env.cwd() {
        fold_field(
            hasher,
            b"unremapped:cwd:",
            cwd.as_os_str().as_encoded_bytes(),
        );
    }
    if let Some(source) = &args.source_file {
        fold_field(
            hasher,
            b"unremapped:source:",
            source.as_os_str().as_encoded_bytes(),
        );
    }
    // Sort so the fold is order-stable regardless of rule-construction order.
    let mut prefixes: Vec<&str> = path_normalizer.raw_prefixes().collect();
    if args.is_trybuild_unit()
        && !args.has_coverage_instrumentation()
        && !args.path_normalize_disabled
    {
        let reached = trybuild_paths_in_the_artifact(args, env, sources, bakes_out_dir);
        prefixes.retain(|prefix| reached.iter().any(|path| path_is_under(path, prefix)));
    }
    prefixes.sort_unstable();
    prefixes.dedup();
    for prefix in prefixes {
        fold_field(hasher, b"unremapped:prefix:", prefix.as_bytes());
    }
}

/// Paths an unremapped trybuild compile writes into the rmeta.
///
/// A relative source or `OUT_DIR` is resolved against the working directory,
/// which is where rustc records it. An empty `OUT_DIR` is not a path.
/// `OUT_DIR` counts only when one of the dep-info `sources` is under it or
/// `bakes_out_dir` says an env dep keeps it.
fn trybuild_paths_in_the_artifact(
    args: &RustcArgs,
    env: &KeyEnv,
    sources: &[PathBuf],
    bakes_out_dir: bool,
) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    if let Some(cwd) = env.cwd() {
        paths.push(cwd.to_path_buf());
    }
    if let Some(source) = &args.source_file {
        paths.push(joined_under(env.cwd(), source));
    }
    if let Some(out_dir) = env.var_os("OUT_DIR").filter(|value| !value.is_empty()) {
        let out_dir = joined_under(env.cwd(), Path::new(&out_dir));
        let owner = collapse_lexical(&out_dir);
        let canonical_owner = OnceCell::new();
        if bakes_out_dir
            || sources.iter().any(|source| {
                // Dep-info preserves relative paths and parent components.
                // Resolve only containment; keep the original OUT_DIR below.
                let source = joined_under(env.cwd(), source);
                // A raw spelling can be embedded even if `..` resolves outside.
                // Without absolute anchors, retain the previous guard too.
                path_is_under(&source, &out_dir)
                    || !source.is_absolute()
                    || !out_dir.is_absolute()
                    || path_is_under(&collapse_lexical(&source), &owner)
                    // Normalization knows canonical aliases, such as macOS's
                    // /var and /private/var. Preserve their raw guard too.
                    || match canonical_owner.get_or_init(|| std::fs::canonicalize(&out_dir)) {
                        Ok(owner) => std::fs::canonicalize(&source)
                            .map_or(true, |source| path_is_under(&source, owner)),
                        Err(_) => true,
                    }
            })
        {
            paths.push(out_dir);
        }
    }
    paths
}

fn joined_under(cwd: Option<&Path>, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else if let Some(cwd) = cwd {
        cwd.join(path)
    } else {
        path.to_path_buf()
    }
}

fn path_is_under(path: &Path, prefix: impl AsRef<Path>) -> bool {
    path.starts_with(prefix)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnvDepNormalizationDecision {
    Unchanged,
    NormalizedPathOnly,
    /// Kept absolute: the var is not OUT_DIR, not allowlisted, and its value
    /// is not under OUT_DIR.
    KeptAbsoluteNotPathOnly,
    /// Kept absolute: CARGO_MANIFEST_DIR, which no allowlist entry can make
    /// path-only.
    KeptAbsoluteManifestDir,
    /// Kept absolute: dep-info lists no include under the value, or no Rust
    /// source shows the var inside an include argument and the outputs of
    /// this compile cannot be checked for it.
    KeptAbsoluteNoIncludeProof,
    /// Kept absolute: a source uses the var outside an include argument, or
    /// has an env macro whose var name the scanner cannot read.
    KeptAbsoluteRuntimeUse,
    /// Kept absolute: a source could not be read, or changed during the scan.
    KeptAbsoluteScanError,
    /// Normalized because the var (optionally crate-scoped) is in the
    /// user-asserted force list, bypassing the source scans.
    ForcedPathOnly,
    /// Normalized on one condition. Dep-info lists a file under the value,
    /// but no source of this crate shows the include, as when a macro from
    /// another crate reads the var. The outputs show whether the value was
    /// stored, and a compile whose outputs name the path goes under a key that
    /// holds it ([`KeyOutputs::literal_paths_key`]). A macro that only derives
    /// something from the value, such as its length, goes unnoticed.
    SharedUnlessEmbedded,
    /// Kept raw: the value is at or under the shared read-only OUT_DIR this
    /// unit compiles with (see `out_dir_alias`), the same string in every
    /// checkout.
    AliasedOutDir,
}

impl EnvDepNormalizationDecision {
    /// Can the key hold the value as rustc sees it, rather than a sentinel?
    fn keeps_literal_value(self) -> bool {
        !matches!(self, Self::NormalizedPathOnly | Self::ForcedPathOnly)
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Unchanged => "unchanged",
            Self::NormalizedPathOnly => "normalized path-only",
            Self::KeptAbsoluteNotPathOnly => "kept absolute: not a path-only var",
            Self::KeptAbsoluteManifestDir => "kept absolute: CARGO_MANIFEST_DIR is never path-only",
            Self::KeptAbsoluteNoIncludeProof => "kept absolute: no include proof",
            Self::KeptAbsoluteRuntimeUse => "kept absolute: value use in source",
            Self::KeptAbsoluteScanError => "kept absolute: source scan failed",
            Self::ForcedPathOnly => "forced path-only (user-asserted)",
            Self::SharedUnlessEmbedded => "normalized unless an output names the path",
            Self::AliasedOutDir => "aliased OUT_DIR",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NormalizedEnvDep {
    value: String,
    decision: EnvDepNormalizationDecision,
}

/// Lexically collapse `.` / `..` components and unify path separators, without
/// touching the filesystem. Splits on BOTH `/` and `\` so it handles
/// Windows-style paths on any host, preserves a leading root / drive / UNC
/// anchor that `..` cannot escape, and rejoins with the platform separator so
/// the result lines up with the host-canonical rule prefixes the cache key
/// matches against.
///
/// Why: Windows cargo joins a relative `CARGO_TARGET_DIR` (`../oot-target`) onto
/// the package dir literally, so `OUT_DIR` arrives as
/// `C:\proj\pkg\..\oot-target\...` with mixed separators and an unresolved
/// `..`. The workspace-root prefix then only matches up to `C:\proj\pkg`,
/// leaving a `\..`-bearing residual that differs by build location and breaks
/// out-of-tree cross-location convergence (kunobi-ninja/kache#399). Resolving
/// the `..` first yields `C:\proj\oot-target\...`, which normalizes
/// consistently. On Linux cargo already resolves the target dir, so this is a
/// no-op there.
fn lexically_resolve_path(input: &str) -> String {
    let is_sep = |c: char| c == '/' || c == '\\';
    let sep = std::path::MAIN_SEPARATOR;
    let chars: Vec<char> = input.chars().collect();
    let n = chars.len();

    // Split off the un-poppable anchor (root / drive / UNC) and the index where
    // the resolvable component list starts.
    let (anchor, start) = if n >= 2 && is_sep(chars[0]) && is_sep(chars[1]) {
        // UNC: \\server\share — keep `\\` plus the next two components as root.
        let mut root = String::from(r"\\");
        let mut i = 2;
        let mut taken = 0;
        while i < n && taken < 2 {
            while i < n && is_sep(chars[i]) {
                i += 1;
            }
            let comp_start = i;
            while i < n && !is_sep(chars[i]) {
                i += 1;
            }
            if comp_start == i {
                break;
            }
            if taken == 1 {
                root.push(sep);
            }
            root.extend(&chars[comp_start..i]);
            taken += 1;
        }
        root.push(sep);
        (root, i)
    } else if n >= 2 && chars[1] == ':' && chars[0].is_ascii_alphabetic() {
        // Windows drive: `C:` optionally followed by a separator (absolute).
        let mut root: String = chars[..2].iter().collect();
        let mut i = 2;
        if i < n && is_sep(chars[i]) {
            root.push(sep);
            i += 1;
        }
        (root, i)
    } else if n >= 1 && is_sep(chars[0]) {
        (String::from(sep), 1) // Unix absolute
    } else {
        (String::new(), 0) // relative
    };

    let absolute = anchor.ends_with(sep);
    let tail: String = chars[start..].iter().collect();
    let mut stack: Vec<&str> = Vec::new();
    for comp in tail.split(is_sep).filter(|c| !c.is_empty()) {
        match comp {
            "." => {}
            ".." => match stack.last() {
                Some(&top) if top != ".." => {
                    stack.pop();
                }
                _ if absolute => {} // cannot escape the root
                _ => stack.push(".."),
            },
            other => stack.push(other),
        }
    }

    let joined = stack.join(&sep.to_string());
    match (anchor.is_empty(), joined.is_empty()) {
        (true, true) => ".".to_string(),
        (true, false) => joined,
        (false, true) => anchor,
        (false, false) => format!("{anchor}{joined}"),
    }
}

/// Collapse `.`, `..`, and repeated separators without asking the filesystem.
/// Components follow the platform: on Unix `\` is a filename character, so
/// `a\b.rs` stays one file. `..` that would climb past the root is dropped.
fn collapse_lexical(path: &Path) -> PathBuf {
    use std::path::Component;

    let mut collapsed = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(
                    collapsed.components().next_back(),
                    Some(Component::Normal(_))
                ) {
                    collapsed.pop();
                }
            }
            Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {
                collapsed.push(component.as_os_str());
            }
        }
    }
    collapsed
}

/// Resolve a `-l` spec to a `static` archive in one of `search_dirs` and
/// return `(path, content_hash)`, or `None` when it is not a `static` kind, no
/// candidate is found, or the unit neither links (`links`) nor bundles it
/// (`-bundle`). A `static` spec whose file cannot be modelled (`:RENAME`,
/// unknown modifier) is an error. Ambiguous/read/identity failures return an
/// error so the invocation passes through uncached; candidates with the same
/// bytes are not ambiguous. `usage` picks the digest for the archive found.
/// Used to fold a native static lib's content into the cache key so an in-place
/// rebuild of `lib<name>.a` (same name, same path, changed bytes) no longer
/// produces a stale hit (#421).
fn resolve_native_static_lib(
    spec: &str,
    search_dirs: &[PathBuf],
    file_hasher: &FileHasher<'_>,
    links: bool,
    usage: impl Fn(&Path) -> StaticLibUse,
) -> Result<Option<(PathBuf, String)>> {
    let file_names = match static_lib_spec(spec) {
        StaticLibSpec::NotStatic => return Ok(None),
        // An rlib or staticlib leaves a `-bundle` archive out of its output;
        // the unit that links it later hashes it.
        StaticLibSpec::Archive { bundle: false, .. } if !links => return Ok(None),
        StaticLibSpec::Archive { files, .. } => files,
        // The archive is bundled or linked, but we cannot tell which file.
        StaticLibSpec::Unmodeled(spec) => {
            anyhow::bail!("native static library spec {spec:?} is not cacheable")
        }
    };
    // Probe the common platform conventions by existence (host-agnostic; the
    // file only exists where the build produced it). Build scripts can emit the
    // same search directory more than once (for example, one `cc::Build::compile`
    // call per archive), so repeated sightings of the same candidate are not
    // ambiguous. Nor are distinct candidates with the same bytes: for an MSVC
    // target `cc` hard-links or copies each `lib<name>.a` it builds to
    // `<name>.lib`, and whichever one rustc or the linker takes, it reads the
    // same contents. The first one found is hashed. Which copy rustc takes is
    // target-specific, and a bundling output records that file's name, so
    // where the copies are is part of the key. If candidates differ —
    // `lib<name>.a` and `<name>.lib`, or hits in two dirs — the choice is
    // target-specific, so fail the cache key rather than risk hashing the
    // wrong file.
    let mut found: Option<PathBuf> = None;
    // Each distinct candidate, with its search-dir index and file name.
    let mut copies: Vec<(PathBuf, String)> = Vec::new();
    for (index, dir) in search_dirs.iter().enumerate() {
        for filename in &file_names {
            let candidate = dir.join(filename);
            if candidate.is_file() {
                if copies.iter().any(|(path, _)| path == &candidate) {
                    continue;
                }
                if let Some(first) = &found
                    && file_hasher.hash(first)? != file_hasher.hash(&candidate)?
                {
                    anyhow::bail!("ambiguous native static library {spec:?}");
                }
                copies.push((candidate.clone(), format!("{index}:{filename}")));
                found.get_or_insert(candidate);
            }
        }
    }
    let Some(path) = found else {
        return Ok(None);
    };
    // Every parse/read failure is uncacheable, never name-only: this archive is
    // bundled into the output, so omitting an existing file would be a false hit.
    let mut hash = file_hasher.hash_static_lib_for(&path, usage(&path))?;
    // One candidate keys as before; identical copies add where they are.
    if copies.len() > 1 {
        let places: Vec<&str> = copies.iter().map(|(_, place)| place.as_str()).collect();
        let suffix = format!(";copies={}", places.join(","));
        hash = match hash.split_once('\0') {
            Some((raw, loose)) => format!("{raw}{suffix}\0{loose}{suffix}"),
            None => format!("{hash}{suffix}"),
        };
    }
    Ok(Some((path, hash)))
}

/// How an invocation uses a `static=` archive. It decides whether an archive
/// with DWARF-bearing Mach-O members may share its structural digest across
/// checkouts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StaticLibUse {
    /// An rlib-only compile copies the archive's members or packs the archive
    /// itself. Both forms can expose names and bytes, but not its parent path.
    Rlib,
    /// Probe the member-wise digest of an unpacked MSVC archive.
    LooseCoff,
    /// The archive's path never reaches the output: rustc bundles it into its
    /// rlib (or staticlib) output, or ld64 strips it through the
    /// `-oso_prefix` kache injects. A later cached debug link names rlib
    /// members `<rlib>(member)` under `--out-dir`, which that prefix makes
    /// relative.
    Bundled,
    /// The invocation links the archive itself (bin, test, dylib, cdylib,
    /// proc-macro). ld64 writes the archive's absolute path into the `N_OSO`
    /// entry of every DWARF-bearing member.
    Linked,
    /// [`Self::Linked`] by a unit that also writes an rlib or staticlib
    /// (`--crate-type lib --crate-type cdylib`, say), which copies the
    /// archive's members into its output. Hashed as [`Self::Linked`], except
    /// that an MSVC library stays bound to its path.
    LinkedAndBundled,
}

impl StaticLibUse {
    /// Memo namespace. Uses can hash one file differently, so they never share
    /// a row.
    fn memo_namespace(self) -> &'static str {
        match self {
            Self::Rlib => "static-ar-v1-rlib",
            Self::LooseCoff => "static-ar-v2-loose-coff",
            Self::Bundled => "static-ar-v8-bundled",
            Self::Linked => "static-ar-v10",
            Self::LinkedAndBundled => "static-ar-v9-linked-bundled",
        }
    }
}

/// Whether `archive` is reached under the `-oso_prefix` root as spelled but
/// resolves into a sealed hermetic build-script `OUT_DIR`. The linker names
/// it by the spelled path, which the prefix strips, and the directory it
/// resolves to is read-only and has the same path in every target directory
/// that shares it, so its bytes decide the link as much as a copy under the
/// profile directory would.
#[cfg(all(test, unix))]
fn hermetic_archive_under(archive: &Path, resolved: &Path, spelled_root: &Path) -> bool {
    hermetic_archive_under_for(archive, resolved, spelled_root, &InvocationEnv::capture())
}

fn hermetic_archive_under_for(
    archive: &Path,
    resolved: &Path,
    spelled_root: &Path,
    env: &InvocationEnv,
) -> bool {
    env.resolve(archive)
        .is_some_and(|spelled| spelled.starts_with(spelled_root))
        && !resolved.starts_with(spelled_root)
        && crate::build_script::in_sealed_out_dir(resolved)
}

/// [`linked_archive_use`] for a link that gets `-oso_prefix` at
/// `spelled_root`, which resolves to `root`. Compared resolved, like OUT_DIR
/// in [`dirs_under`], except for an archive in a sealed hermetic `OUT_DIR`.
fn oso_archive_use(
    args: &RustcArgs,
    archive: &Path,
    spelled_root: &Path,
    root: &Path,
) -> StaticLibUse {
    let resolved =
        resolved_path_for(archive, args.invocation_env()).unwrap_or_else(|| archive.to_path_buf());
    if hermetic_archive_under_for(archive, &resolved, spelled_root, args.invocation_env()) {
        linked_archive_use(args, archive, Some(spelled_root))
    } else {
        linked_archive_use(args, &resolved, Some(root))
    }
}

/// How this invocation uses `archive`. Called only when the unit emits
/// `link`; no other compile reads a static archive. A unit that does not link
/// bundles it. A link keeps the archive's path in its debug map unless the
/// `-oso_prefix` kache injects (`oso_root`, from
/// [`crate::compiler::rustc::oso_prefix_root_for_key`]) strips it.
fn linked_archive_use(args: &RustcArgs, archive: &Path, oso_root: Option<&Path>) -> StaticLibUse {
    if !args.is_test && args.emits_rlib() && !args.links_native_closure() {
        StaticLibUse::Rlib
    } else if !args.is_executable_output() || oso_root.is_some_and(|root| archive.starts_with(root))
    {
        StaticLibUse::Bundled
    } else if !args.is_test
        && (args.emits_rlib()
            || (args.emits_link() && args.has_crate_type(|kind| kind == "staticlib")))
    {
        StaticLibUse::LinkedAndBundled
    } else {
        StaticLibUse::Linked
    }
}

/// Whether a `static` spec that resolves in none of the unit's dirs refuses
/// the key. A linking unit hands the name to the linker, which may take a
/// copy from a system dir the key does not see; rustc itself fails an rlib or
/// staticlib that bundles a missing archive. Native MSVC links resolve the
/// name through `LIB` in their own identity.
fn unresolved_static_lib_is_error(links: bool, native_windows_msvc: bool) -> bool {
    links && !native_windows_msvc
}

/// The name and `+verbatim` flag of a kindless or `dylib` `-l` spec, which a
/// Unix linker may still satisfy with an archive. `None` for other kinds.
fn unix_library_request(spec: &str) -> Option<(&str, bool)> {
    let (kind, name) = spec.split_once('=').unwrap_or(("dylib", spec));
    let (kind, modifiers) = kind.split_once(':').unwrap_or((kind, ""));
    if kind != "dylib" || name.is_empty() {
        return None;
    }
    let verbatim = modifiers
        .split(',')
        .fold(false, |verbatim, modifier| match modifier {
            "+verbatim" => true,
            "-verbatim" => false,
            _ => verbatim,
        });
    Some((name, verbatim))
}

/// The archive a Unix linker takes for `-l name`, if it takes one. The first
/// dir with a candidate wins. It supplies the archive when it holds no shared
/// library for the name (`lib{name}.{ext}` for each of `shared_extensions`),
/// or when the link is static (`prefer_static`), where shared libraries are
/// not candidates. A verbatim name is its own only candidate.
fn resolve_unix_library(
    name: &str,
    verbatim: bool,
    dirs: &[PathBuf],
    prefer_static: bool,
    shared_extensions: &[&str],
    is_file: impl Fn(&Path) -> bool,
) -> Option<PathBuf> {
    let (archive, shared) = if verbatim {
        if !is_native_archive_name(name) {
            return None;
        }
        (name.to_string(), Vec::new())
    } else if prefer_static {
        (format!("lib{name}.a"), Vec::new())
    } else {
        let shared = shared_extensions
            .iter()
            .map(|extension| format!("lib{name}.{extension}"))
            .collect();
        (format!("lib{name}.a"), shared)
    };
    for dir in dirs {
        let has_archive = is_file(&dir.join(&archive));
        let has_shared = shared.iter().any(|file| is_file(&dir.join(file)));
        if has_archive || has_shared {
            return (!has_shared).then(|| dir.join(&archive));
        }
    }
    None
}

/// The shared libraries a Unix linker for `target` prefers to `lib{name}.a`
/// in the same dir: ld64 also reads `.tbd` and `.dylib`, ELF linkers only
/// `.so`.
fn shared_library_extensions(target: &str) -> &'static [&'static str] {
    if target.contains("-apple-") {
        &["tbd", "dylib", "so"]
    } else {
        &["so"]
    }
}

/// Whether the linker takes only archives for `-l`: the last `crt-static`
/// target feature is on, or none is given for a musl target, where it is on
/// by default.
fn prefers_static_libraries(target_features: &[&str], target: &str) -> bool {
    target_features
        .iter()
        .flat_map(|features| features.split(','))
        .filter_map(|feature| match feature.trim() {
            "+crt-static" => Some(true),
            "-crt-static" => Some(false),
            _ => None,
        })
        .next_back()
        .unwrap_or_else(|| target.contains("musl"))
}

/// The target a unit links for: `--target`, or else the wrapped rustc's host
/// (from `rustc -vV`), never the target kache itself was built for.
fn link_target<'a>(target: Option<&'a str>, rustc_host: Option<&'a str>) -> &'a str {
    target.or(rustc_host).unwrap_or("unknown")
}

/// The dirs a host-native Unix linker searches for `-l` after the `-L` dirs,
/// in its order: `LIBRARY_PATH`, then the system and local install dirs,
/// where a library the build names only by `-l` may live. A cross link
/// searches its own sysroot, and other targets resolve libraries elsewhere,
/// so both get none. The compiler's private library dir is left to its
/// identity.
fn default_library_dirs(
    target: &str,
    rustc_host: Option<&str>,
    library_path: Option<&std::ffi::OsStr>,
) -> Vec<PathBuf> {
    if rustc_host != Some(target) {
        return Vec::new();
    }
    let fixed: Vec<String> = if target.contains("-apple-") {
        vec!["/usr/lib".into(), "/usr/local/lib".into()]
    } else if target.contains("-linux-") {
        let multiarch = multiarch_name(target);
        vec![
            format!("/usr/local/lib/{multiarch}"),
            format!("/lib/{multiarch}"),
            format!("/usr/lib/{multiarch}"),
            "/usr/local/lib64".into(),
            "/lib64".into(),
            "/usr/lib64".into(),
            "/usr/local/lib".into(),
            "/lib".into(),
            "/usr/lib".into(),
        ]
    } else {
        return Vec::new();
    };
    library_path
        .map(std::env::split_paths)
        .into_iter()
        .flatten()
        .filter(|dir| !dir.as_os_str().is_empty())
        .chain(fixed.into_iter().map(PathBuf::from))
        .collect()
}

/// A Debian-style multiarch dir name: the triple without its vendor
/// (`x86_64-unknown-linux-gnu` is `x86_64-linux-gnu`).
fn multiarch_name(target: &str) -> String {
    match target.split('-').collect::<Vec<_>>()[..] {
        [arch, _vendor, os, env] => format!("{arch}-{os}-{env}"),
        _ => target.to_string(),
    }
}

pub(crate) fn is_native_archive_path(path: &Path) -> bool {
    path.file_name()
        .is_some_and(|name| is_native_archive_name(&name.to_string_lossy()))
}

/// Whether a file name marks a native archive: `*.a` or `*.lib`, in any case.
fn is_native_archive_name(name: &str) -> bool {
    crate::native_link_key::ends_with_ignore_ascii_case(name, ".a")
        || crate::native_link_key::ends_with_ignore_ascii_case(name, ".lib")
}

/// Whether a path, in the key's normalized spelling, lies inside a Cargo
/// registry package or git checkout. Cargo treats both as fixed for the
/// version or revision the path names, and so does the scan: the key holds
/// that path, so an archive shipped in such a package is not read.
fn is_cargo_package_dir(normalized: &str) -> bool {
    let Some(rest) = normalized.strip_prefix("<CARGO_HOME>") else {
        return false;
    };
    let mut parts = rest.split(['/', '\\']).filter(|part| !part.is_empty());
    matches!(
        (parts.next(), parts.next()),
        (Some("registry"), Some("src")) | (Some("git"), Some("checkouts"))
    )
}

/// `dirs` in order, without repeats.
fn unique_dirs<'a>(dirs: impl IntoIterator<Item = &'a PathBuf>) -> Vec<PathBuf> {
    let mut kept: Vec<PathBuf> = Vec::new();
    for dir in dirs {
        if !kept.contains(dir) {
            kept.push(dir.clone());
        }
    }
    kept
}

/// The dirs among `dirs` outside Cargo packages (see [`is_cargo_package_dir`]),
/// each spelled for the key by `normalize`.
fn dirs_outside_packages<'a>(
    dirs: &'a [PathBuf],
    normalize: impl Fn(&str) -> String + 'a,
) -> impl Iterator<Item = &'a PathBuf> {
    dirs.iter()
        .filter(move |dir| !is_cargo_package_dir(&normalize(&dir.to_string_lossy())))
}

/// The dirs among `dirs` inside `root`. Both are compared resolved: a build
/// script can spell its OUT_DIR through a symlink the environment does not,
/// and macOS reaches `/var` as `/private/var`.
#[cfg(test)]
fn dirs_under(dirs: &[PathBuf], root: &Path) -> Vec<PathBuf> {
    dirs_under_for(dirs, root, &InvocationEnv::capture())
}

fn dirs_under_for(dirs: &[PathBuf], root: &Path, env: &InvocationEnv) -> Vec<PathBuf> {
    if dirs.is_empty() {
        return Vec::new();
    }
    let Some(root) = resolved_path_for(root, env) else {
        return Vec::new();
    };
    dirs.iter()
        .filter(|dir| resolved_path_for(dir, env).is_some_and(|path| path.starts_with(&root)))
        .cloned()
        .collect()
}

/// Whether `path` lies inside one of `roots`, compared as spelled.
fn is_under_any(path: &Path, roots: &[PathBuf]) -> bool {
    roots.iter().any(|root| path.starts_with(root))
}

/// Where the OS, system package managers and Apple's SDKs install libraries.
/// A `-L` dir under one of these and outside the build tree is not scanned
/// (see [`native_scan_dirs`]). Windows has none, so every dir outside Cargo's
/// packages is scanned there.
const SYSTEM_LIBRARY_DIRS: &[&str] = &[
    // The OS and its distribution packages.
    "/lib",
    "/lib32",
    "/lib64",
    "/libx32",
    "/usr/lib",
    "/usr/lib32",
    "/usr/lib64",
    "/usr/libx32",
    "/usr/local/lib",
    "/usr/local/lib64",
    // Homebrew, MacPorts, Nix and Guix.
    "/opt/homebrew",
    "/usr/local/Cellar",
    "/usr/local/opt",
    "/home/linuxbrew/.linuxbrew",
    "/opt/local",
    "/nix/store",
    "/gnu/store",
    // macOS and its frameworks, and Xcode with its SDKs and toolchains.
    "/System",
    "/Library",
    "/Applications",
];

/// [`SYSTEM_LIBRARY_DIRS`] as paths.
fn system_library_dirs() -> Vec<PathBuf> {
    SYSTEM_LIBRARY_DIRS.iter().map(PathBuf::from).collect()
}

/// The roots of this unit's build tree: Cargo's target dir above the profile
/// dir that holds `--out-dir`, and the workspace root the key normalizes
/// paths against. The scan reads a dir inside them even under a system
/// library dir (see [`NativeLinkContext::scanned_dirs`]).
fn build_tree_roots(args: &RustcArgs) -> Vec<PathBuf> {
    build_tree_roots_of(
        args.out_dir.as_deref(),
        args.target.as_deref(),
        args.path_normalization_root(),
    )
    .into_iter()
    .filter_map(|path| args.resolve_invocation_path(&path))
    .collect()
}

/// [`build_tree_roots`] from a unit's `--out-dir`, `--target` and workspace
/// root. An `--out-dir` outside Cargo's layout adds no root.
fn build_tree_roots_of(
    out_dir: Option<&Path>,
    target: Option<&str>,
    workspace: Option<&Path>,
) -> Vec<PathBuf> {
    out_dir
        .and_then(crate::compiler::platform::cargo_profile_dir)
        .map(|profile| cargo_target_dir(&profile, target))
        .into_iter()
        .chain(workspace.map(Path::to_path_buf))
        .collect()
}

/// Cargo's target dir above `profile`: its parent, or its grandparent when
/// the parent is the dir Cargo names after `--target`
/// (`<target>/<triple>/<profile>`). A target spec file names that dir by
/// its stem.
fn cargo_target_dir(profile: &Path, target: Option<&str>) -> PathBuf {
    let Some(parent) = profile.parent() else {
        return profile.to_path_buf();
    };
    let target_name = target.map(|target| match target.strip_suffix(".json") {
        Some(spec) => Path::new(spec).file_name().unwrap_or_default(),
        None => std::ffi::OsStr::new(target),
    });
    match (parent.parent(), target_name) {
        (Some(grandparent), Some(name)) if parent.file_name() == Some(name) => {
            grandparent.to_path_buf()
        }
        _ => parent.to_path_buf(),
    }
}

/// The regular `*.a` and `*.lib` files directly in `dir`, sorted. A missing
/// dir holds none; any other read failure is an error.
fn native_dir_archives(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut archives = Vec::new();
    for path in native_dir_entries(dir)? {
        if is_native_archive_path(&path) && path.is_file() {
            archives.push(path);
        }
    }
    Ok(archives)
}

/// Every `ar` archive directly in `dir`, sorted, whatever its file name: a
/// `+verbatim` library needs no `.a` or `.lib`. An `.rlib` is rustc's own
/// output, and a dir can hold the audited one or an older build of it.
pub(crate) fn native_dir_ar_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut archives = Vec::new();
    for path in native_dir_entries(dir)? {
        if path.extension().is_none_or(|extension| extension != "rlib")
            && path.is_file()
            && crate::native_archive::has_archive_magic(&path)?
        {
            archives.push(path);
        }
    }
    Ok(archives)
}

/// The static frameworks directly in `dir`, sorted: `Name.framework/Name`
/// when it is an `ar` archive. ld64 links such a framework into the output
/// like an archive; a dynamic one is referenced by name.
fn native_dir_static_frameworks(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut frameworks = Vec::new();
    for path in native_dir_entries(dir)? {
        let Some(name) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix(".framework"))
        else {
            continue;
        };
        let binary = path.join(name);
        if binary.is_file() && crate::native_archive::has_archive_magic(&binary)? {
            frameworks.push(binary);
        }
    }
    Ok(frameworks)
}

/// The framework a `framework` `-l` spec links: its rename when it has one.
/// `None` for other kinds.
fn framework_request(spec: &str) -> Option<&str> {
    let (kind, name) = spec.split_once('=')?;
    let kind = kind.split_once(':').map_or(kind, |(kind, _)| kind);
    let name = name.split_once(':').map_or(name, |(_, rename)| rename);
    (kind == "framework" && !name.is_empty()).then_some(name)
}

/// Whether a `-l` spec is of the `link-arg` kind (`-Z unstable-options`),
/// whose value rustc hands the linker as a raw argument.
fn is_link_arg_spec(spec: &str) -> bool {
    spec.split_once('=')
        .is_some_and(|(kind, _)| kind.split_once(':').map_or(kind, |(kind, _)| kind) == "link-arg")
}

/// The static framework ld64 takes for `-framework name` from `dirs`: the
/// first `name.framework/name` found, when it is an `ar` archive.
fn resolve_static_framework(name: &str, dirs: &[PathBuf]) -> Result<Option<PathBuf>> {
    for dir in dirs {
        let binary = dir.join(format!("{name}.framework")).join(name);
        if binary.is_file() {
            return Ok(crate::native_archive::has_archive_magic(&binary)?.then_some(binary));
        }
    }
    Ok(None)
}

/// The kind and path of a `-L [KIND=]PATH`. Only a kind rustc knows splits, so
/// a path that contains `=` stays whole.
pub(crate) fn link_search_kind(spec: &str) -> (Option<&str>, &str) {
    const KINDS: [&str; 5] = ["dependency", "crate", "native", "framework", "all"];
    match spec.split_once('=') {
        Some((kind, path)) if KINDS.contains(&kind) => (Some(kind), path),
        _ => (None, spec),
    }
}

/// The entries of `dir`, sorted. A missing dir has none; any other read
/// failure is an error.
fn native_dir_entries(dir: &Path) -> Result<Vec<PathBuf>> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("reading native search dir {}", dir.display()));
        }
    };
    let mut paths = Vec::new();
    for entry in entries {
        paths.push(
            entry
                .with_context(|| format!("reading native search dir {}", dir.display()))?
                .path(),
        );
    }
    paths.sort();
    Ok(paths)
}

/// Fold every archive `list` finds in `dirs` as `<dir index>/<path in the
/// dir>=<digest>`, and return the archives hashed.
fn fold_native_dir_archives<H: KeyFold>(
    hasher: &mut H,
    dirs: &[PathBuf],
    list: impl Fn(&Path) -> Result<Vec<PathBuf>>,
    hash: impl Fn(&Path) -> Result<String>,
) -> Result<Vec<PathBuf>> {
    let mut hashed = Vec::new();
    for (index, dir) in dirs.iter().enumerate() {
        for archive in list(dir)? {
            let digest = hash(&archive)?;
            let name = archive
                .strip_prefix(dir)
                .unwrap_or(&archive)
                .to_string_lossy();
            let label = b"native_dir_archive.v1:";
            match digest.split_once('\0') {
                Some((raw, loose)) => {
                    let raw = format!("{index}/{name}={raw}");
                    let loose = format!("{index}/{name}={loose}");
                    hasher.update(label);
                    hasher.update_variants(
                        &(raw.len() as u64).to_le_bytes(),
                        &(loose.len() as u64).to_le_bytes(),
                    );
                    hasher.update_variants(raw.as_bytes(), loose.as_bytes());
                }
                None => fold_field(hasher, label, format!("{index}/{name}={digest}").as_bytes()),
            }
            hashed.push(archive);
        }
    }
    Ok(hashed)
}

/// `path` with symlinks resolved, or made absolute when it does not exist.
#[cfg(test)]
fn resolved_path(path: &Path) -> PathBuf {
    resolved_path_for(path, &InvocationEnv::capture()).unwrap_or_else(|| path.to_path_buf())
}

fn resolved_path_for(path: &Path, env: &InvocationEnv) -> Option<PathBuf> {
    let path = env.resolve(path).filter(|path| path.is_absolute())?;
    Some(std::fs::canonicalize(&path).unwrap_or(path))
}

/// Whether an rlib compile must pass the store-time bundle audit: it writes
/// an rlib and has a native dir rustc could bundle from.
pub(crate) fn needs_native_bundle_audit(args: &RustcArgs, native_dirs: &[PathBuf]) -> bool {
    args.emits_rlib() && !native_dirs.is_empty()
}

/// Whether `flag` is rustc's `-Z threads` option.
///
/// The name is the text before the first `=`. Both `-Zthreads=8` and
/// `-Z threads=8` are stored as `threads=8`. `threads-count` and
/// `share-generics` are different flags.
fn is_threads_unstable_flag(flag: &str) -> bool {
    let name = flag.split_once('=').map_or(flag, |(name, _)| name);
    name == "threads"
}

/// Whether `-Z packed-bundled-libs` makes rustc store every bundled archive
/// as one member. Its value is not read: counting the flag as on only
/// credits an rlib less (see the wrapper's bundle audit).
fn packs_bundled_libs(unstable_flags: &[String]) -> bool {
    unstable_flags.iter().any(|flag| {
        let name = flag.split_once('=').map_or(flag.as_str(), |(name, _)| name);
        name.replace('_', "-") == "packed-bundled-libs"
    })
}

/// Whether an rlib this compile writes (`emits_rlib`) carries the archive a
/// `static` `spec` resolves to, and if so whether packed as one member
/// (`Some(true)`) or member by member (`Some(false)`). `packs_all` is
/// [`packs_bundled_libs`].
fn rlib_bundle(spec: &StaticLibSpec<'_>, emits_rlib: bool, packs_all: bool) -> Option<bool> {
    match spec {
        StaticLibSpec::Archive {
            bundle: true,
            whole_archive,
            ..
        } if emits_rlib => Some(*whole_archive || packs_all),
        _ => None,
    }
}

/// The file names a `static` `spec` can resolve to in `dirs`, for a unit that
/// does not emit `link`. `None` when rustc does not look the archive up.
///
/// Up to 1.98, rustc looks up an archive it would pack whole even when it only
/// writes metadata: it fails when the archive is missing and records its file
/// name in the `.rmeta`. It reads neither the bytes nor the directory into its
/// output. Every version keys the same, at the cost of a miss on a later one.
///
/// Which name rustc prefers depends on the target, so each name is listed once,
/// grouped by the first dir that holds it. An argument cannot hold a NUL byte,
/// so the separators are unambiguous. An empty string means no dir has one.
fn metadata_archive_names(
    args: &RustcArgs,
    spec: &StaticLibSpec<'_>,
    dirs: &[PathBuf],
    packs_all: bool,
) -> Option<String> {
    // With no `--crate-type`, the source can ask for an rlib by attribute.
    let can_bundle = !args.is_test
        && (args.crate_types.is_empty()
            || args.has_crate_type(|kind| matches!(kind, "lib" | "rlib" | "staticlib")));
    if rlib_bundle(spec, can_bundle, packs_all) != Some(true) {
        return None;
    }
    let StaticLibSpec::Archive { files, .. } = spec else {
        return None;
    };
    let mut remaining: Vec<&str> = files.iter().map(String::as_str).collect();
    let mut groups: Vec<String> = Vec::new();
    for dir in dirs {
        // rustc takes anything that exists under the name, not only a file.
        let (here, absent): (Vec<&str>, Vec<&str>) = remaining
            .into_iter()
            .partition(|name| dir.join(name).exists());
        remaining = absent;
        if !here.is_empty() {
            groups.push(here.join("\0"));
        }
    }
    Some(groups.join("\0\0"))
}

/// The `-L` dirs, input files and `-l` libraries of this unit's
/// `link-arg`/`link-args` values.
fn unix_link_arguments(args: &RustcArgs) -> Result<crate::native_link_key::LinkArgInputs> {
    let mut inputs = crate::native_link_key::LinkArgInputs::default();
    for (key, value) in &args.codegen_opts {
        if let ("link-arg" | "link-args", Some(value)) = (key.as_str(), value.as_deref()) {
            let parsed = crate::native_link_key::unix_link_arg_inputs(key, value)?;
            inputs.files.extend(parsed.files);
            inputs.dirs.extend(parsed.dirs);
            inputs.libs.extend(parsed.libs);
        }
    }
    Ok(inputs)
}

/// A unit's `-L` dirs that name native libraries: `native=`, `all=` and bare
/// (`native`), and `framework=` (`framework`).
struct NativeSearchDirs<'a> {
    native: &'a [PathBuf],
    framework: &'a [PathBuf],
}

/// What [`fold_native_link_inputs`] knows about a unit beyond its argv.
struct NativeLinkContext<'a> {
    /// A native Windows MSVC link, whose libraries and link-argument files
    /// the MSVC identity keys instead.
    native_windows_msvc: bool,
    /// The target the unit links for (see [`link_target`]).
    target: &'a str,
    /// Where a Unix linker looks for `-l` after the `-L` dirs (see
    /// [`default_library_dirs`]).
    default_dirs: Vec<PathBuf>,
    /// The unit's own OUT_DIR, which Cargo sets for a package with a build
    /// script.
    out_dir: Option<&'a Path>,
    /// The roots of the unit's build tree (see [`build_tree_roots`]).
    build_tree: Vec<PathBuf>,
    /// Where system libraries live (see [`SYSTEM_LIBRARY_DIRS`]), compared
    /// as spelled with a dir's resolved path.
    system_dirs: Vec<PathBuf>,
    /// Gives dirs their key spelling (see [`is_cargo_package_dir`]).
    path_normalizer: &'a PathNormalizer,
}

impl NativeLinkContext<'_> {
    /// Apple dylibs can reach the linker through dependency metadata, so
    /// inspect custom search dirs even when this unit has no `-l`.
    fn apple_dynamic_dirs_for(&self, dirs: &[PathBuf], env: &InvocationEnv) -> Vec<PathBuf> {
        let build_tree = std::cell::OnceCell::new();
        unique_dirs(dirs)
            .into_iter()
            .filter(|dir| {
                let Some(resolved) = resolved_path_for(dir, env) else {
                    return false;
                };
                !is_under_any(&resolved, &self.system_dirs)
                    || is_under_any(
                        &resolved,
                        build_tree.get_or_init(|| {
                            self.build_tree
                                .iter()
                                .filter_map(|root| resolved_path_for(root, env))
                                .collect::<Vec<_>>()
                        }),
                    )
            })
            .collect()
    }

    /// The dirs among `dirs` whose every archive can key the unit, without
    /// repeats: those outside Cargo's packages and outside the system library
    /// dirs, or inside the build tree. Each dir is compared resolved, and the
    /// build tree is resolved only for a dir under a system library dir.
    #[cfg(test)]
    fn scanned_dirs(&self, dirs: &[PathBuf]) -> Vec<PathBuf> {
        self.scanned_dirs_for(dirs, &InvocationEnv::capture())
    }

    fn scanned_dirs_for(&self, dirs: &[PathBuf], env: &InvocationEnv) -> Vec<PathBuf> {
        let unique = unique_dirs(dirs);
        let build_tree = std::cell::OnceCell::new();
        let resolved_build_tree = || {
            build_tree.get_or_init(|| {
                self.build_tree
                    .iter()
                    .filter_map(|root| resolved_path_for(root, env))
                    .collect::<Vec<_>>()
            })
        };
        dirs_outside_packages(&unique, |dir| self.path_normalizer.normalize(dir))
            .filter(|dir| {
                let Some(dir) = resolved_path_for(dir, env) else {
                    return false;
                };
                !is_under_any(&dir, &self.system_dirs) || is_under_any(&dir, resolved_build_tree())
            })
            .cloned()
            .collect()
    }

    /// The dirs among `dirs` that only a symlink leads to a system library
    /// dir, by position, with the dir each resolves to. The scan leaves them
    /// out (see [`Self::scanned_dirs`]), and their own path does not say which
    /// system dir they stand for.
    fn linked_system_dirs<'a>(
        &self,
        dirs: impl Iterator<Item = &'a PathBuf>,
        env: &InvocationEnv,
    ) -> Vec<(usize, PathBuf)> {
        dirs.enumerate()
            .filter(|(_, dir)| !is_under_any(dir, &self.system_dirs))
            .filter_map(|(index, dir)| Some((index, resolved_path_for(dir, env)?)))
            .filter(|(_, resolved)| {
                is_under_any(resolved, &self.system_dirs)
                    && !self.build_tree.iter().any(|root| {
                        resolved_path_for(root, env).is_some_and(|root| resolved.starts_with(root))
                    })
            })
            .collect()
    }
}

/// The `-L` dirs (`dirs`) whose every archive keys this unit. A unit whose
/// output carries the native closure (see [`RustcArgs::links_native_closure`])
/// takes those [`NativeLinkContext::scanned_dirs`] keeps. An rlib takes those
/// under its own OUT_DIR, which a `#[link(kind = "static")]` attribute can
/// bundle from with no `-l` on argv. Other units take none.
///
/// Every dir outside Cargo's packages is scanned, wherever it is: the build
/// tree, a sibling build, a monorepo's native build above the workspace, a
/// path dependency beside it, a vcpkg or conda install. The exception is a
/// dir under a system library dir (`/usr/lib`, `/opt/homebrew`, see
/// [`SYSTEM_LIBRARY_DIRS`]) outside the build tree: a package upgrade there
/// would re-key every link, and one thin archive would make every link
/// uncacheable. There only what an `-l` of this unit resolves to is keyed,
/// so an archive that reaches the output with no such `-l` (through a
/// dependency's rlib, a `#[link]` attribute or a `-bundle` spec) is not. The
/// store-time bundle audit refuses an rlib that carries one.
fn native_scan_dirs(
    args: &RustcArgs,
    dirs: &[PathBuf],
    context: &NativeLinkContext<'_>,
) -> Vec<PathBuf> {
    if args.links_native_closure() {
        context.scanned_dirs_for(dirs, args.invocation_env())
    } else if args.emits_rlib()
        && let Some(out_dir) = context.out_dir
    {
        dirs_under_for(&unique_dirs(dirs), out_dir, args.invocation_env())
    } else {
        Vec::new()
    }
}

/// Fold the native inputs that reach this unit's output and return what was
/// hashed, for the store-time bundle audit:
///
/// - each `-l` spec by name, and the archive a `static` spec names (a linking
///   unit that finds it in no `-L` dir refuses the key, since the linker may
///   take a system copy). A unit that does not emit `link` keys at most the
///   archive's file name (see [`metadata_archive_names`]);
/// - on a Unix link, the archive the linker picks for a kindless or `dylib`
///   spec, and the files and `-l` libraries its link arguments name, looked
///   up in the `-L` dirs and then the linker's default dirs;
/// - on a linking unit, the static framework a `framework` spec names;
/// - on Apple links, raw install names from custom native and framework
///   search dirs, including libraries named only by dependency metadata;
/// - every archive in the `-L` dirs [`native_scan_dirs`] picks, and on a
///   linking unit every static framework in the `framework=` dirs
///   [`NativeLinkContext::scanned_dirs`] keeps. Cargo hands a build script's
///   `-L` to every dependent, so this keys archives that reach the output
///   only through a dependency's rlib, whose own bytes no `--extern` of this
///   unit covers;
/// - on a linking unit, the system library dir a symlinked `-L` dir leads to.
///
/// A linking unit with a `link-arg` `-l` spec is refused: rustc hands its
/// value to the linker as is, and no rule here reads it.
///
/// The scan keys a linked output to every archive its scanned `-L` dirs
/// hold, so an archive a build script rebuilds with different bytes each run
/// (a build date, say) re-keys every linked unit downstream, as its output
/// changes too. A recognized MSVC library keys by its content without the
/// directory it was built in. An archive whose members no portable digest
/// admits (wasm objects, LTO bitcode, a COFF library without linker indexes)
/// keys with its path, so a linked output that finds one in a build-tree dir
/// hits only in the checkout that stored it.
///
/// Not keyed: a library a dependency's metadata names and the linker finds
/// only in its default dirs, which no argv of this unit shows, and the
/// compiler's own library dirs, which its identity stands for.
fn fold_native_link_inputs<H: KeyFold>(
    hasher: &mut H,
    args: &RustcArgs,
    search: &NativeSearchDirs<'_>,
    context: &NativeLinkContext<'_>,
    file_hasher: &FileHasher<'_>,
    loose_coff: bool,
) -> Result<KeyedNativeArchives> {
    let crate_name = args.crate_name.as_deref().unwrap_or("unknown");
    let emits_link = args.emits_link();
    let links = args.invokes_linker();
    let unix_link = links && !context.native_windows_msvc;
    let mut link_arguments = if unix_link {
        unix_link_arguments(args)?
    } else {
        crate::native_link_key::LinkArgInputs::default()
    };
    for path in link_arguments
        .dirs
        .iter_mut()
        .chain(&mut link_arguments.files)
    {
        *path = file_hasher.resolve_path(path)?;
    }
    let spelled_oso_root = crate::compiler::rustc::oso_prefix_root_for_key(args)
        .and_then(|path| args.resolve_invocation_path(&path));
    let oso_root = spelled_oso_root
        .as_deref()
        .and_then(|path| resolved_path_for(path, args.invocation_env()));
    let archive_use = |path: &Path| {
        if loose_coff {
            return StaticLibUse::LooseCoff;
        }
        match (spelled_oso_root.as_deref(), oso_root.as_deref()) {
            (Some(spelled_root), Some(root)) => oso_archive_use(args, path, spelled_root, root),
            _ => linked_archive_use(args, path, None),
        }
    };
    let hash_archive = |path: &Path| {
        let usage = archive_use(path);
        let digest = file_hasher.hash_static_lib_for(path, usage)?;
        tracing::trace!(
            "[key:{}] native_archive:{}={} ({usage:?})",
            crate_name,
            path.display(),
            digest
        );
        Ok::<_, anyhow::Error>(digest)
    };
    let mut lib_dirs = search.native.to_vec();
    lib_dirs.extend(link_arguments.dirs.iter().cloned());
    // Where a Unix linker looks for an `-l`: the `-L` dirs, then its own.
    let mut library_dirs = lib_dirs.clone();
    library_dirs.extend(context.default_dirs.iter().cloned());
    let target_features: Vec<&str> = args
        .codegen_opts
        .iter()
        .filter(|(key, _)| key == "target-feature")
        .filter_map(|(_, value)| value.as_deref())
        .collect();
    let prefer_static = prefers_static_libraries(&target_features, context.target);
    let shared_extensions = shared_library_extensions(context.target);
    let packs_all = packs_bundled_libs(&args.unstable_flags);

    if unix_link && context.target.contains("-apple-") {
        // Older entries did not inspect install names, even when a native
        // library is now missing from its search directory.
        fold_field(hasher, b"apple_install_names.v1:", b"");
        // ld64 embeds LC_ID_DYLIB (or a stub's install-name) verbatim. A
        // normalized -L path cannot identify an absolute build-tree name.
        for (index, dir) in context
            .apple_dynamic_dirs_for(&library_dirs, args.invocation_env())
            .iter()
            .enumerate()
        {
            for path in native_dir_entries(dir)? {
                if path.is_file()
                    && path
                        .extension()
                        .is_some_and(|ext| matches!(ext.to_str(), Some("tbd" | "dylib" | "so")))
                {
                    fold_apple_install_name(hasher, &path, dir, index, crate_name)?;
                }
            }
        }
        for (index, dir) in context
            .apple_dynamic_dirs_for(search.framework, args.invocation_env())
            .iter()
            .enumerate()
        {
            for path in native_dir_entries(dir)? {
                let Some(name) = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.strip_suffix(".framework"))
                else {
                    continue;
                };
                for binary in [path.join(format!("{name}.tbd")), path.join(name)] {
                    if binary.is_file() && !crate::native_archive::has_archive_magic(&binary)? {
                        fold_apple_install_name(hasher, &binary, dir, index, crate_name)?;
                    }
                }
            }
        }
        // +verbatim and linker -l:file can name an extensionless dylib,
        // which the directory scan above cannot recognize.
        let requests = args
            .link_libs
            .iter()
            .filter_map(|spec| unix_library_request(spec))
            .chain(
                link_arguments
                    .libs
                    .iter()
                    .map(|(name, verbatim)| (name.as_str(), *verbatim)),
            );
        for (index, (name, verbatim)) in requests.enumerate() {
            if !verbatim {
                continue;
            }
            for dir in &library_dirs {
                let path = dir.join(name);
                if path.is_file() {
                    if !context
                        .apple_dynamic_dirs_for(std::slice::from_ref(dir), args.invocation_env())
                        .is_empty()
                        && !crate::native_archive::has_archive_magic(&path)?
                    {
                        fold_apple_install_name(hasher, &path, dir, index, crate_name)?;
                    }
                    break;
                }
            }
        }
    }

    let mut archives = Vec::new();
    let mut bundled = Vec::new();
    let effective_libs = effective_native_libraries(&args.link_libs);
    for (index, lib) in args.link_libs.iter().enumerate() {
        hasher.update(b"link_lib:");
        hasher.update(lib.as_bytes());
        hasher.update(b"\n");
        tracing::trace!("[key:{}] link_lib:{}", crate_name, lib);
        // Every mention counts: rustc looks the archive up at the first one,
        // before a later mention of the name replaces its kind.
        if !emits_link
            && let Some(names) =
                metadata_archive_names(args, &static_lib_spec(lib), search.native, packs_all)
        {
            fold_field(hasher, b"metadata_archive.v1:", names.as_bytes());
            tracing::trace!("[key:{}] metadata_archive:{}={:?}", crate_name, lib, names);
        }
        let Some(&lib) = effective_libs.get(&index) else {
            continue;
        };
        if links && is_link_arg_spec(lib) {
            anyhow::bail!(
                "native library spec {lib:?} hands the linker a raw argument the key does not \
                 model"
            );
        }

        let dirs = if unix_link { &lib_dirs } else { search.native };
        let spec = static_lib_spec(lib);
        // Without `link` rustc never reads a static archive, so its content
        // stays out of the key. Still reject a spec that is not modeled.
        let mut resolved = if emits_link {
            resolve_native_static_lib(lib, dirs, file_hasher, links, archive_use)?
        } else if matches!(spec, StaticLibSpec::Unmodeled(_)) {
            anyhow::bail!("native static library spec {lib:?} is not cacheable");
        } else {
            None
        };
        let is_static = matches!(spec, StaticLibSpec::Archive { .. });
        if resolved.is_none()
            && is_static
            && unresolved_static_lib_is_error(links, context.native_windows_msvc)
        {
            anyhow::bail!(
                "native static library {lib:?} is in no -L directory; the linker could take \
                 a copy the key does not hash"
            );
        }
        if let Some((path, _)) = &resolved
            && let Some(packed) = rlib_bundle(&spec, args.emits_rlib(), packs_all)
        {
            bundled.push(BundledArchive {
                path: path.clone(),
                packed,
            });
        }
        if resolved.is_none()
            && unix_link
            && let Some((name, verbatim)) = unix_library_request(lib)
            && let Some(path) = resolve_unix_library(
                name,
                verbatim,
                &library_dirs,
                prefer_static,
                shared_extensions,
                Path::is_file,
            )
        {
            let hash = hash_archive(&path)?;
            resolved = Some((path, hash));
        }
        if links
            && let Some(name) = framework_request(lib)
            && let Some(path) = resolve_static_framework(name, search.framework)?
        {
            let hash = hash_archive(&path)?;
            resolved = Some((path, hash));
        }
        if let Some((path, content_hash)) = resolved {
            hasher.update(b"link_lib_content:");
            match content_hash.split_once('\0') {
                Some((raw, loose)) => hasher.update_variants(raw.as_bytes(), loose.as_bytes()),
                None => hasher.update(content_hash.as_bytes()),
            }
            hasher.update(b"\n");
            tracing::trace!(
                "[key:{}] link_lib_content:{}={} ({})",
                crate_name,
                lib,
                content_hash,
                path.display()
            );
            archives.push(path);
        }
    }

    for (index, file) in link_arguments.files.iter().enumerate() {
        if !file.is_file() {
            anyhow::bail!("linker input {} is not a regular file", file.display());
        }
        let digest = if is_native_archive_name(&file.to_string_lossy()) {
            hash_archive(file)?
        } else {
            file_hasher
                .hash(file)
                .with_context(|| format!("hashing linker input {}", file.display()))?
        };
        fold_field(
            hasher,
            b"link_arg_input.v1:",
            format!("{index}={digest}").as_bytes(),
        );
        tracing::trace!("[key:{}] link_arg_input:{index}={digest}", crate_name);
    }

    // A `-Bstatic` in the link arguments can make the linker skip a shared
    // library, so the first archive for the name counts.
    for (index, (name, verbatim)) in link_arguments.libs.iter().enumerate() {
        if let Some(path) = resolve_unix_library(
            name,
            *verbatim,
            &library_dirs,
            true,
            shared_extensions,
            Path::is_file,
        ) {
            let digest = hash_archive(&path)?;
            fold_field(
                hasher,
                b"link_arg_library.v1:",
                format!("{index}={digest}").as_bytes(),
            );
            tracing::trace!("[key:{}] link_arg_library:{index}={digest}", crate_name);
            archives.push(path);
        }
    }

    let scan_dirs = native_scan_dirs(args, &lib_dirs, context);
    archives.extend(fold_native_dir_archives(
        hasher,
        &scan_dirs,
        native_dir_archives,
        hash_archive,
    )?);
    if links {
        archives.extend(fold_native_dir_archives(
            hasher,
            &context.scanned_dirs_for(search.framework, args.invocation_env()),
            native_dir_static_frameworks,
            hash_archive,
        )?);
    }
    if args.links_native_closure() {
        for (index, resolved) in context.linked_system_dirs(
            lib_dirs.iter().chain(search.framework),
            args.invocation_env(),
        ) {
            let mut value = format!("{index}=").into_bytes();
            value.extend(env_os_key_bytes(resolved.as_os_str()));
            fold_field(hasher, b"link_search_system_dir.v1:", &value);
            tracing::trace!(
                "[key:{}] link_search_system_dir:{index}={}",
                crate_name,
                resolved.display()
            );
        }
    }
    // Only an rlib's store runs the bundle audit. It reads the system library
    // dirs too, and only for an rlib with a member nothing accounts for. A
    // Cargo package is fixed for the version its path names.
    let audit_dirs = if args.emits_rlib() {
        let unique = unique_dirs(search.native);
        dirs_outside_packages(&unique, |dir| context.path_normalizer.normalize(dir))
            .cloned()
            .collect()
    } else {
        Vec::new()
    };

    Ok(KeyedNativeArchives {
        archives,
        bundled,
        dirs: audit_dirs,
    })
}

/// rustc merges libraries by name at their last mention. An explicit kind
/// replaces the previous kind and its modifiers; a kindless spec keeps it.
fn effective_native_libraries(libraries: &[String]) -> BTreeMap<usize, &str> {
    let mut by_name: BTreeMap<&str, (usize, &str)> = BTreeMap::new();
    for (index, library) in libraries.iter().enumerate() {
        let (kind, name) = library.split_once('=').unwrap_or(("", library));
        let spec = if kind.is_empty() {
            by_name
                .get(name)
                .map_or(library.as_str(), |(_, spec)| *spec)
        } else {
            library.as_str()
        };
        by_name.insert(name, (index, spec));
    }
    by_name.into_values().collect()
}

fn fold_apple_install_name<H: KeyFold>(
    hasher: &mut H,
    path: &Path,
    dir: &Path,
    index: usize,
    crate_name: &str,
) -> Result<()> {
    let file = path.strip_prefix(dir).unwrap_or(path).to_string_lossy();
    if let Some(name) = apple_install_name::read(path)? {
        let entry = format!("{index}/{file}={name}");
        fold_field(hasher, b"apple_install_name.v1:", entry.as_bytes());
        tracing::trace!("[key:{}] apple_install_name:{}", crate_name, entry);
    } else {
        // ld64 can find a bundle before another dylib with the same name
        // and reject the link. Key its presence so a hit cannot hide that.
        let entry = format!("{index}/{file}");
        fold_field(hasher, b"apple_bundle.v1:", entry.as_bytes());
        tracing::trace!("[key:{}] apple_bundle:{}", crate_name, entry);
    }
    Ok(())
}

/// Auxiliary linker files are not yet captured/restored as cache artifacts.
/// Refuse the native-static-lib invocation rather than guess at their content.
fn native_linker_side_files_are_unmodeled(args: &RustcArgs) -> bool {
    let apple_target = match args.target.as_deref() {
        Some(target) => is_builtin_apple_target(target),
        None => cfg!(target_vendor = "apple"),
    };
    args.codegen_opts.iter().any(|(key, value)| {
        matches!(key.as_str(), "link-arg" | "link-args")
            && value
                .as_deref()
                .is_some_and(|value| linker_value_has_unmodeled_file(value, apple_target))
    })
}

fn is_builtin_apple_target(target: &str) -> bool {
    // Rust 1.95's built-in Apple targets. Unknown names can resolve arbitrary
    // JSON through RUST_TARGET_PATH, so additions must fail closed until
    // reviewed rather than inheriting ld64 token semantics from their spelling.
    matches!(
        target,
        "aarch64-apple-darwin"
            | "aarch64-apple-ios"
            | "aarch64-apple-ios-macabi"
            | "aarch64-apple-ios-sim"
            | "aarch64-apple-tvos"
            | "aarch64-apple-tvos-sim"
            | "aarch64-apple-visionos"
            | "aarch64-apple-visionos-sim"
            | "aarch64-apple-watchos"
            | "aarch64-apple-watchos-sim"
            | "arm64_32-apple-watchos"
            | "arm64e-apple-darwin"
            | "arm64e-apple-ios"
            | "arm64e-apple-tvos"
            | "armv7k-apple-watchos"
            | "armv7s-apple-ios"
            | "i386-apple-ios"
            | "i686-apple-darwin"
            | "x86_64-apple-darwin"
            | "x86_64-apple-ios"
            | "x86_64-apple-ios-macabi"
            | "x86_64-apple-tvos"
            | "x86_64-apple-watchos-sim"
            | "x86_64h-apple-darwin"
    )
}

fn linker_value_has_unmodeled_file(value: &str, apple_target: bool) -> bool {
    value.split([',', '=', ' ', '\t', '\n', '\r']).any(|token| {
        matches!(
            token,
            "-map"
                | "-Map"
                | "--Map"
                | "-order_file"
                | "-sectorder"
                | "--symbol-ordering-file"
                | "--call-graph-ordering-file"
                | "--section-ordering-file"
        ) || token.eq_ignore_ascii_case("/map")
            || ascii_prefix_eq_ignore_case(token, "/map:")
            || ascii_prefix_eq_ignore_case(token, "/mapinfo:")
            || ascii_prefix_eq_ignore_case(token, "/order:")
            || ascii_prefix_eq_ignore_case(token, "/call-graph-ordering-file:")
            || (token.starts_with('@')
                && !(apple_target
                    && (token == "@loader_path"
                        || token.starts_with("@loader_path/")
                        || token == "@rpath"
                        || token.starts_with("@rpath/")
                        || token == "@executable_path"
                        || token.starts_with("@executable_path/"))))
    })
}

fn ascii_prefix_eq_ignore_case(value: &str, prefix: &str) -> bool {
    value
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
}

/// How a `-l` spec maps to an archive the cache key must hash.
#[derive(Debug, PartialEq, Eq)]
enum StaticLibSpec<'a> {
    /// Not a `static` kind (`dylib=`, `framework=`, bare `-l name`). Archive
    /// fallback and Apple dynamic install names are handled separately.
    NotStatic,
    /// A `static` archive rustc looks up under these file names in the `-L`
    /// dirs. `+whole-archive` and `+as-needed` change how the archive is
    /// linked, not which file it is; the raw spec already keys them. `bundle`
    /// is the last `±bundle`: an rlib or staticlib leaves a `-bundle` archive
    /// out of its output. `whole_archive` is the last `±whole-archive`, under
    /// which an rlib stores the archive as one member.
    Archive {
        files: Vec<String>,
        bundle: bool,
        whole_archive: bool,
    },
    /// A `:RENAME` or an unknown modifier. Which file rustc reads is not
    /// modelled, so the invocation must not be cached on the name alone.
    Unmodeled(&'a str),
}

/// Classify a `-l` spec (`[KIND[:MODIFIERS]=]NAME[:RENAME]`). A rename is
/// unmodeled for every kind but `framework`: a kindless or `dylib` rename can
/// retarget a `#[link(kind = "static")]` attribute, which bundles.
fn static_lib_spec(spec: &str) -> StaticLibSpec<'_> {
    let (kind, name) = spec.split_once('=').unwrap_or(("", spec));
    let (kind, modifiers) = kind.split_once(':').unwrap_or((kind, ""));
    if kind != "framework" && name.contains(':') {
        return StaticLibSpec::Unmodeled(spec);
    }
    if kind != "static" {
        return StaticLibSpec::NotStatic;
    }
    if name.is_empty() {
        return StaticLibSpec::Unmodeled(spec);
    }
    let mut verbatim = false;
    let mut bundle = true;
    let mut whole_archive = false;
    for modifier in modifiers.split(',').filter(|m| !m.is_empty()) {
        match modifier {
            "+verbatim" => verbatim = true,
            "-verbatim" => verbatim = false,
            "+bundle" => bundle = true,
            "-bundle" => bundle = false,
            "+whole-archive" => whole_archive = true,
            "-whole-archive" => whole_archive = false,
            "+as-needed" | "-as-needed" => {}
            _ => return StaticLibSpec::Unmodeled(spec),
        }
    }
    let files = if verbatim {
        vec![name.to_string()]
    } else {
        vec![format!("lib{name}.a"), format!("{name}.lib")]
    };
    StaticLibSpec::Archive {
        files,
        bundle,
        whole_archive,
    }
}

/// The normalized key value for a path-only env dep: the `<OUT_DIR:unit>`
/// sentinel form when the value lives under the build's own OUT_DIR
/// (kunobi-ninja/kache#330 — the unit-hash component stays observable), else
/// the generic prefix-rule normalization.
fn sentinelized_env_dep_value(
    paths: &EnvDepPaths<'_>,
    resolved: &EnvDepValue<'_>,
    normalized: &str,
) -> String {
    if let Some(rel) = paths.out_dir_suffix(resolved) {
        let unit = out_dir_unit(paths.out_dir);
        if rel.is_empty() {
            format!("<OUT_DIR:{unit}>")
        } else {
            format!("<OUT_DIR:{unit}>/{}", rel.trim_start_matches('/'))
        }
    } else {
        normalized.to_string()
    }
}

fn normalize_env_dep_value_with_hasher(
    crate_name: &str,
    var: &str,
    value: &EnvDepValue<'_>,
    paths: &EnvDepPaths<'_>,
    file_hasher: &FileHasher<'_>,
    path_normalizer: &PathNormalizer,
    aliased_out_dir: Option<&Path>,
) -> NormalizedEnvDep {
    let val = value.raw;
    // The shared OUT_DIR is one string on this machine whatever the checkout,
    // and the artifact bakes exactly that string. A sentinel from a rule that
    // happens to cover the cache dir (`<HOME>`) would give one key to
    // artifacts that bake different strings, so the value stays raw.
    if aliased_out_dir.is_some_and(|dir| value_at_or_under(val, dir)) {
        return NormalizedEnvDep {
            value: val.to_string(),
            decision: EnvDepNormalizationDecision::AliasedOutDir,
        };
    }
    // Resolve the value to the SAME canonical form the rule prefixes use
    // (kunobi-ninja/kache#399). Windows cargo joins a relative CARGO_TARGET_DIR
    // literally, so an out-of-tree `OUT_DIR` arrives as `...\pkg\..\oot-target\...`
    // with mixed separators and an unresolved `..`. The PathNormalizer rules are
    // `canonicalize()`d (symlinks + `..` resolved, `\\?\` stripped, OS-native
    // separators, NFC), and `normalize` is a byte-literal substring replace — so
    // the raw value matches no rule and the build location stays in the key,
    // missing on relocate. Running the value through the rules' own
    // `canonical_string` puts it in matchable shape (an out-of-tree OUT_DIR
    // under the workspace / `$CARGO_TARGET_DIR` collapses to its
    // `<WORKSPACE>`/`<TARGET>` sentinel, converging across build locations). The
    // dir exists at key time (the build script already
    // wrote into it). Fall back to a lexical `.`/`..` collapse when the path is
    // absent. A no-op on Linux/macOS with a relative target dir, which cargo
    // canonicalizes before invoking rustc.
    let resolved = value
        .canonical()
        .and_then(crate::path_normalizer::canonical_form)
        .unwrap_or_else(|| lexically_resolve_path(val));
    let normalized = path_normalizer.normalize(&resolved);

    // Unchanged: resolution was a no-op AND no rule prefix matched. The value is
    // not a path kache models, so it enters the key verbatim.
    if resolved == val && normalized == val {
        return NormalizedEnvDep {
            value: val.to_string(),
            decision: EnvDepNormalizationDecision::Unchanged,
        };
    }

    // A `crate_name:VAR` entry in the path-only allowlist is the user-asserted
    // FORCE form: it bypasses the include-proof and runtime-value scans for
    // exactly that (crate, var) pair. Plain entries keep the scan-gated
    // semantics below. rustc crate-name form (underscores).
    // CARGO_MANIFEST_DIR is never forceable: rustc can embed it in crate
    // metadata and generated code, so erasing it from the key can restore an
    // rlib containing another checkout's path (#167).
    let forced = forced_path_only_env(path_normalizer.path_only_env_vars(), crate_name, var);
    // The checks below read the resolved form. It is the raw value, and so
    // shares its canonical path, unless resolution changed the string.
    let resolved_value = (resolved != val).then(|| EnvDepValue::new(&resolved));
    let resolved_value = resolved_value.as_ref().unwrap_or(value);
    if forced {
        return NormalizedEnvDep {
            value: sentinelized_env_dep_value(paths, resolved_value, &normalized),
            decision: EnvDepNormalizationDecision::ForcedPathOnly,
        };
    }

    let decision = env_dep_path_only_decision(
        var,
        resolved_value,
        paths,
        path_normalizer.path_only_env_vars(),
        file_hasher,
    );
    if matches!(
        decision,
        EnvDepNormalizationDecision::NormalizedPathOnly
            | EnvDepNormalizationDecision::SharedUnlessEmbedded
    ) {
        // A value under the build's own OUT_DIR normalizes relative to
        // OUT_DIR itself (kunobi-ninja/kache#330): the generic prefix rules
        // keep per-LOCATION path components inside the sentinel'd value
        // (see `out_dir_relative_suffix`), diverging keys across build
        // locations, while the include'd CONTENT the locator points at is
        // already content-hashed through the source list. Cargo's per-unit
        // directory (`<pkg>-<unit hash>`) stays IN the sentinel: a
        // generated file can observe its own path (`file!()`, panic
        // locations), and rustc's remap keeps the unit component in that
        // observable value, so two units whose OUT_DIRs differ only by
        // unit hash are not interchangeable (cross-model review finding).
        return NormalizedEnvDep {
            value: sentinelized_env_dep_value(paths, resolved_value, &normalized),
            decision,
        };
    }

    // Keep-absolute branch: by design the raw path stays in the key
    // because the compiled artifact may embed it via `env!`. Do not
    // warn here: this is an intentional key discriminator, and Cargo
    // fingerprints RUSTC_WRAPPER stderr for build freshness. The decision
    // names the reason for the trace.
    NormalizedEnvDep {
        value: val.to_string(),
        decision,
    }
}

#[cfg(test)]
fn normalize_env_dep_value(
    crate_name: &str,
    var: &str,
    val: &str,
    source_files: &[std::path::PathBuf],
    path_normalizer: &PathNormalizer,
) -> NormalizedEnvDep {
    normalize_env_dep_value_in(crate_name, var, val, source_files, path_normalizer, None)
}

/// [`normalize_env_dep_value`] for a unit whose `OUT_DIR` is `out_dir`.
#[cfg(test)]
fn normalize_env_dep_value_in(
    crate_name: &str,
    var: &str,
    val: &str,
    source_files: &[std::path::PathBuf],
    path_normalizer: &PathNormalizer,
    out_dir: Option<&OsStr>,
) -> NormalizedEnvDep {
    normalize_env_dep_value_with_hasher(
        crate_name,
        var,
        &EnvDepValue::new(val),
        &EnvDepPaths::new(out_dir, source_files),
        &FileHasher::new(),
        path_normalizer,
        None,
    )
}

/// Is `value` the path `dir` or a path under it, by components?
pub(crate) fn value_at_or_under(value: &str, dir: &Path) -> bool {
    Path::new(value).starts_with(dir)
}

/// Does this env dep leave an OUT_DIR path in the key as a literal? `under`
/// answers whether the value sits under the unit's OUT_DIR; it is only asked
/// when the rest cannot settle it.
fn env_dep_bakes_out_dir(
    var: &str,
    decision: EnvDepNormalizationDecision,
    under: impl FnOnce() -> bool,
) -> bool {
    decision.keeps_literal_value() && (var == "OUT_DIR" || under())
}

/// Whether `var`'s value may be path-normalized in the cache key:
/// [`EnvDepNormalizationDecision::NormalizedPathOnly`], or the reason it stays
/// absolute. `allowlist` is the user-configured opt-in set
/// (`KACHE_PATH_ONLY_ENV_VARS` / `[cache] path_only_env_vars`); OUT_DIR is
/// always included.
fn env_dep_path_only_decision(
    var: &str,
    value: &EnvDepValue<'_>,
    paths: &EnvDepPaths<'_>,
    allowlist: &[String],
    file_hasher: &FileHasher<'_>,
) -> EnvDepNormalizationDecision {
    // OUT_DIR is the built-in path-only exception:
    //
    //   include!(concat!(env!("OUT_DIR"), "/foo"))
    //
    // splices file content into the AST and dep-info lists the generated
    // file under OUT_DIR. That dep-info shape is necessary but not sufficient:
    // a crate can also use `env!("OUT_DIR")` as a runtime value. Normalize only
    // when source inspection shows an env macro use inside an `include*!(...)`
    // path-locator context and no use outside one (see
    // [`env_dep_source_decision`]). Other vars with the same property —
    // e.g. a generated build-config path, or an objdir base used by an
    // `include!` macro — can be opted into `allowlist` by the build.
    //
    // It must stay an explicit allowlist: for CARGO_MANIFEST_DIR and arbitrary
    // user vars the path-only test alone is not valid (normal crate sources
    // already live under the manifest dir, so normalizing it would recreate
    // #167). The `path_is_only_used_for_includes` gate is then applied on top,
    // so an allowlisted var is still kept absolute when it is baked as a value
    // rather than used to locate a source file.
    //
    // Third built-in case (kunobi-ninja/kache#431): a build script can set
    // `cargo:rustc-env=VAR=<absolute path under OUT_DIR>` and the crate then does
    // `include!(env!("VAR"))` — e.g. typenum's TYPENUM_BUILD_CONSTS points at
    // `$OUT_DIR/consts.rs`. Such a var is functionally identical to OUT_DIR: its
    // value is build-generated, ephemeral, and only locates a generated include,
    // so it is exactly as safe to normalize. Keeping it absolute makes the crate
    // (typenum, a foundational substrate/crypto dep) re-key per checkout path,
    // missing cross-clone. We gate it on the value living UNDER the build's
    // OUT_DIR — the precise property that makes OUT_DIR safe and that
    // CARGO_MANIFEST_DIR (the #167 hazard) does NOT have — so it widens
    // eligibility without re-opening #167. The same include-only proof below
    // still applies, so a VAR pointing under OUT_DIR but baked as a runtime
    // value is still kept absolute.
    // CARGO_MANIFEST_DIR is refused in every form, listed or not: rustc can
    // embed it in crate metadata and generated code, and a crate's own sources
    // always live under it, so the include proof below is trivially satisfied
    // and normalizing it restores another checkout's path (#167).
    if is_manifest_dir_var(var) {
        return EnvDepNormalizationDecision::KeptAbsoluteManifestDir;
    }
    if !(var == "OUT_DIR"
        || allowlist.iter().any(|v| v == var)
        || paths.value_is_under_out_dir(value))
    {
        return EnvDepNormalizationDecision::KeptAbsoluteNotPathOnly;
    }
    if !path_is_only_used_for_includes(value.probe(), paths.source_probes()) {
        return EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof;
    }
    match env_dep_source_decision(var, paths.source_files, file_hasher) {
        EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof if paths.checks_outputs => {
            EnvDepNormalizationDecision::SharedUnlessEmbedded
        }
        decision => decision,
    }
}

/// A scoped entry asserts that this crate only uses the variable as a locator.
pub(crate) fn forced_path_only_env(entries: &[String], crate_name: &str, var: &str) -> bool {
    !is_manifest_dir_var(var)
        && entries
            .iter()
            .any(|entry| entry.split_once(':') == Some((crate_name, var)))
}

/// Whether `var` names Cargo's manifest dir. Windows matches environment
/// names case-insensitively, so dep-info can carry any spelling of it; on
/// Unix a differently-cased name is a different variable, and refusing it
/// costs misses only.
pub(crate) use kache_config::invocation::is_manifest_dir_var;

/// The form a path is compared in: canonical when it resolves, else as given.
///
/// Canonical comparison keeps the macOS `/tmp` ↔ `/private/tmp` symlink from
/// producing a spurious mismatch. A path that cannot be canonicalized (file
/// moved, etc.) falls back to its raw components, and `Path::starts_with`
/// still compares whole components without requiring lexical matching.
fn path_probe(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// The probe form of `OUT_DIR`, or `None` when it is unset or its probe is
/// not absolute. An empty or relative OUT_DIR cannot anchor a meaningful
/// "under" test.
fn out_dir_probe(out_dir: Option<&OsStr>) -> Option<PathBuf> {
    let probe = path_probe(Path::new(out_dir?));
    probe.is_absolute().then_some(probe)
}

/// Cargo's per-unit directory name (`<pkg>-<unit hash>`), the parent of
/// `OUT_DIR`; empty when it has none.
fn out_dir_unit(out_dir: Option<&OsStr>) -> String {
    out_dir
        .map(Path::new)
        .and_then(Path::parent)
        .and_then(Path::file_name)
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// An env-dep value and its canonical path, resolved at most once however
/// many checks read it (kunobi-ninja/kache#560).
struct EnvDepValue<'a> {
    raw: &'a str,
    canonical: OnceCell<Option<PathBuf>>,
}

impl<'a> EnvDepValue<'a> {
    fn new(raw: &'a str) -> Self {
        Self {
            raw,
            canonical: OnceCell::new(),
        }
    }

    fn canonical(&self) -> Option<&Path> {
        self.canonical
            .get_or_init(|| std::fs::canonicalize(self.raw).ok())
            .as_deref()
    }

    /// The value in [`path_probe`] form.
    fn probe(&self) -> &Path {
        self.canonical().unwrap_or(Path::new(self.raw))
    }
}

/// The paths env-dep values are compared against, resolved once per key
/// computation rather than once per env dep (kunobi-ninja/kache#560).
///
/// `out_dir` is the invocation's `OUT_DIR`, passed in rather than read from
/// the process environment. Both probes resolve on first use, so a unit
/// whose env deps never reach a path check canonicalizes nothing.
struct EnvDepPaths<'a> {
    out_dir: Option<&'a OsStr>,
    out_probe: OnceCell<Option<PathBuf>>,
    source_files: &'a [PathBuf],
    source_probes: OnceCell<Vec<PathBuf>>,
    /// Whether the compile's outputs are checked for the values before they
    /// are stored.
    checks_outputs: bool,
}

impl<'a> EnvDepPaths<'a> {
    fn new(out_dir: Option<&'a OsStr>, source_files: &'a [PathBuf]) -> Self {
        Self {
            out_dir,
            out_probe: OnceCell::new(),
            source_files,
            source_probes: OnceCell::new(),
            checks_outputs: false,
        }
    }

    fn with_checked_outputs(mut self, checks_outputs: bool) -> Self {
        self.checks_outputs = checks_outputs;
        self
    }

    fn out_probe(&self) -> Option<&Path> {
        self.out_probe
            .get_or_init(|| out_dir_probe(self.out_dir))
            .as_deref()
    }

    /// The dep-info source files in [`path_probe`] form, in the same order.
    fn source_probes(&self) -> &[PathBuf] {
        self.source_probes
            .get_or_init(|| self.source_files.iter().map(|f| path_probe(f)).collect())
    }

    /// The value's path relative to the build's own `OUT_DIR`; see
    /// [`out_dir_relative_suffix`]. `None` when `OUT_DIR` cannot anchor the
    /// test, which then never resolves the value.
    fn out_dir_suffix(&self, value: &EnvDepValue<'_>) -> Option<String> {
        out_dir_relative_suffix(value.probe(), self.out_probe()?)
    }

    /// True when the value is a path located under the current build's
    /// `OUT_DIR`. A build-script `cargo:rustc-env` var whose value points
    /// here (typenum's `TYPENUM_BUILD_CONSTS` → `$OUT_DIR/consts.rs`) is
    /// build-generated and ephemeral, so it shares OUT_DIR's safety for key
    /// path-normalization (kunobi-ninja/kache#431).
    ///
    /// False when `OUT_DIR` is unset (the crate has no build script, so no
    /// such var exists) or the value is not under it. In particular
    /// `CARGO_MANIFEST_DIR`, which lives above OUT_DIR, never qualifies here.
    fn value_is_under_out_dir(&self, value: &EnvDepValue<'_>) -> bool {
        self.out_dir_suffix(value).is_some()
    }
}

/// The value's path relative to the build's own `OUT_DIR`, when it lives
/// under it (`Some("")` for `OUT_DIR` itself). Both arguments are in
/// [`path_probe`] form. This is the anchor for the
/// `<OUT_DIR>` sentinel (kunobi-ninja/kache#330): an OUT_DIR-locator value
/// must normalize relative to OUT_DIR, not through the generic prefix rules
/// — an out-of-workspace `CARGO_TARGET_DIR` makes the derived workspace
/// root the target dir's PARENT, so the generic `<WORKSPACE>` rule matches
/// first and keeps the per-location target-dir component inside the
/// sentinel'd value, diverging the key across build locations. Anchoring on
/// OUT_DIR itself also drops cargo's per-unit hash from the value, which
/// the generic rules preserve.
fn out_dir_relative_suffix(value_probe: &Path, out_probe: &Path) -> Option<String> {
    value_probe
        .strip_prefix(out_probe)
        .ok()
        .map(|rel| rel.to_string_lossy().replace('\\', "/"))
}

/// Decide whether dep-info shows the env_dep value acting as the parent dir
/// of one or more `include!()`'d source files. This is only the path-shape
/// half of the proof; [`env_dep_source_decision`] rejects dual-pattern
/// crates that also bake the env value into the compiled artifact.
///
/// Background and contract: see the OUT_DIR comment in
/// [`compute_cache_key`] and issue kunobi-ninja/kache#75.
///
/// Both arguments are in [`path_probe`] form.
fn path_is_only_used_for_includes(value_probe: &Path, source_probes: &[PathBuf]) -> bool {
    source_probes.iter().any(|f| f.starts_with(value_probe))
}

/// Normalizes only when source text proves `var` is only an `include*!(...)`
/// path locator: at least one Rust file shows `env!(var)` / `option_env!(var)`
/// inside an include argument, and no file shows a use the scanner cannot
/// place there.
///
/// The proof must be positive. An env macro expanded from another crate's
/// `macro_rules!` resolves in this crate, so dep-info reports the env dep while
/// this crate's sources never name the var; without a visible include use, its
/// value may be baked into the artifact. Such crates share an entry only once
/// their outputs were checked for the path
/// ([`EnvDepNormalizationDecision::SharedUnlessEmbedded`]), and otherwise keep
/// the absolute value.
/// Proof comes only from UTF-8 files whose path ends in `.rs`, so an `include_str!`'d
/// README that quotes an include is not proof. The test is the path, not what
/// rustc did with the file: a `.rs` file read as text (`include_str!` of a
/// codegen template or a UI-test fixture) still counts. Every file, whatever
/// its extension or encoding, still counts AGAINST the var.
///
/// Residual gaps, where the text looks like a locator but the compiled crate
/// can still bake the value:
/// - another crate's macro, invoked alongside a visible include use, that
///   expands to a value use of the same var;
/// - a macro named `include`, `include_str` or `include_bytes` that is not the
///   builtin (a local `macro_rules!`, an import, or a path like
///   `mycrate::include!`);
/// - an include inside another macro's arguments, or on an item under an
///   attribute macro, which can move the tokens out of the include;
/// - a concat! binding generated by a procedural macro, with no definition
///   or import of that name visible in these source files;
/// - a `.rs` file rustc only read as text, whose quoted include reads as proof.
///
/// The `.rs` rule also costs hits: an `include!`'d fragment named `.in`,
/// `.txt` or without an extension supplies no proof, so its crate keeps the
/// absolute value.
///
/// Missing or changed files fail closed.
fn env_dep_source_decision(
    var: &str,
    source_files: &[std::path::PathBuf],
    file_hasher: &FileHasher<'_>,
) -> EnvDepNormalizationDecision {
    let mut proven = false;
    let mut concat_prefix = false;
    let mut concat_binding = false;
    for file in source_files {
        match file_hasher.env_dep_use(file, var) {
            Ok(SourceEnvDepUse::Unused) => {}
            Ok(SourceEnvDepUse::IncludeLocator) => {
                proven |= file.extension().is_some_and(|ext| ext == "rs");
            }
            Ok(SourceEnvDepUse::ConcatPrefix { include_locator }) => {
                concat_prefix = true;
                proven |= include_locator && file.extension().is_some_and(|ext| ext == "rs");
            }
            Ok(SourceEnvDepUse::ConcatBinding { include_locator }) => {
                concat_binding = true;
                proven |= include_locator && file.extension().is_some_and(|ext| ext == "rs");
            }
            Ok(SourceEnvDepUse::RuntimeValue) => {
                return EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse;
            }
            Err(e) => {
                tracing::debug!(
                    "keeping env dep {var} absolute: failed to inspect source {}: {}",
                    file.display(),
                    e
                );
                return EnvDepNormalizationDecision::KeptAbsoluteScanError;
            }
        }
        // A macro imported or defined in another source can shadow concat!.
        // Combine the content-addressed file answers before trusting a prefix.
        if concat_prefix && concat_binding {
            return EnvDepNormalizationDecision::KeptAbsoluteRuntimeUse;
        }
    }
    if proven {
        EnvDepNormalizationDecision::NormalizedPathOnly
    } else {
        EnvDepNormalizationDecision::KeptAbsoluteNoIncludeProof
    }
}

/// Version of [`source_env_dep_use`] answers in the persistent memo. Bump it
/// whenever the scanner can classify unchanged source text differently;
/// otherwise wrappers keep reusing the old answer for every file that did not
/// change.
///
/// 2: computed env var names, `[`/`{` delimiters, comments between tokens,
/// lifetimes, nested block comments and raw C strings; answers gained the
/// include-locator state that the positive proof needs.
///
/// 3: number suffixes, non-ASCII identifier bytes, and the non-ASCII
/// whitespace and byte-order mark rustc accepts between tokens.
///
/// 4: exclude computed env names by their literal concat! prefix.
///
/// 5: retain prefix reliance and possible concat! bindings in the memo so
/// imports and definitions in any source can invalidate that exclusion.
///
/// 6: a file that is not UTF-8 is unused instead of scanned as lossy text.
///
/// 7: scan bytes without a lossy allocation; non-UTF-8 files can veto
/// normalization but cannot supply include proof.
const SOURCE_ENV_DEP_SCANNER_VERSION: u32 = 7;

/// How one source file's text uses an env var.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SourceEnvDepUse {
    /// No env use supplies include proof or a runtime-value veto. Include-only
    /// uses in a file that is not UTF-8 supply no proof.
    Unused,
    /// At least one `env!(var)` / `option_env!(var)` inside an `include*!`
    /// argument, and no use outside one.
    IncludeLocator,
    /// A computed env name was excluded by its concat! prefix. This answer
    /// needs the other files' binding information before normalization.
    ConcatPrefix { include_locator: bool },
    /// A definition, import, or macro_use attribute could bind concat!.
    /// Only prefix-based answers need to fail closed because of it.
    ConcatBinding { include_locator: bool },
    /// `env!(var)` / `option_env!(var)` outside an include argument, or an env
    /// macro outside one whose computed name cannot exclude this var.
    /// Such a macro may read the var, so its value stays in the key.
    RuntimeValue,
}

impl SourceEnvDepUse {
    fn memo_code(self) -> i64 {
        match self {
            Self::Unused => 0,
            Self::IncludeLocator => 1,
            Self::RuntimeValue => 2,
            Self::ConcatPrefix {
                include_locator: false,
            } => 3,
            Self::ConcatPrefix {
                include_locator: true,
            } => 4,
            Self::ConcatBinding {
                include_locator: false,
            } => 5,
            Self::ConcatBinding {
                include_locator: true,
            } => 6,
        }
    }

    fn from_memo_code(code: i64) -> Option<Self> {
        match code {
            0 => Some(Self::Unused),
            1 => Some(Self::IncludeLocator),
            2 => Some(Self::RuntimeValue),
            3 => Some(Self::ConcatPrefix {
                include_locator: false,
            }),
            4 => Some(Self::ConcatPrefix {
                include_locator: true,
            }),
            5 => Some(Self::ConcatBinding {
                include_locator: false,
            }),
            6 => Some(Self::ConcatBinding {
                include_locator: true,
            }),
            _ => None,
        }
    }
}

fn source_env_dep_use(source: &str, var: &str) -> SourceEnvDepUse {
    source_env_dep_use_bytes(source.as_bytes(), var)
}

fn source_env_dep_use_bytes(bytes: &[u8], var: &str) -> SourceEnvDepUse {
    let mut i = 0usize;
    // One entry per open delimiter, true when it opens an `include*!`
    // argument. Tracking every delimiter kind keeps `include!{..}` and
    // `env![..]` in step with their closing token; the depth counter keeps
    // the include test constant-time however deep the nesting goes.
    let mut groups: Vec<bool> = Vec::new();
    let mut include_depth = 0usize;
    let mut include_locator = false;
    let mut concat_prefix = false;
    let mut concat_binding = false;
    let mut use_item = false;

    // Every pass consumes at least one byte, so a scan needs no more passes
    // than the source has bytes. Each loop in the scanner carries that bound:
    // it makes a change that stops advancing end with a wrong answer instead
    // of running forever, which is the difference between a test that fails
    // and a test that never finishes.
    for _ in 0..bytes.len() {
        let Some(&byte) = bytes.get(i) else { break };
        let whitespace = rust_whitespace_len(bytes, i);
        if whitespace > 0 {
            i += whitespace;
            continue;
        }
        match byte {
            b'/' if comment_starts_at(bytes, i) => i = skip_comment(bytes, i),
            b'"' => i = skip_quoted_string(bytes, i + 1),
            b'\'' => i = skip_char_literal_or_lifetime(bytes, i),
            b'b' | b'c' | b'r' if raw_string_starts_at(bytes, i).is_some() => {
                i = skip_raw_string(bytes, i);
            }
            b';' => {
                use_item = false;
                i += 1;
            }
            b'*' if use_item => {
                concat_binding = true;
                i += 1;
            }
            b'(' | b'[' | b'{' => {
                groups.push(false);
                i += 1;
            }
            b')' | b']' | b'}' => {
                if groups.pop() == Some(true) {
                    include_depth -= 1;
                }
                i += 1;
            }
            // A number with its suffix (`1u8`, `1r`), so a suffix cannot
            // start a raw string that hides the code after it.
            b'0'..=b'9' => i = skip_ident_bytes(bytes, i),
            b if is_ident_start(b) => {
                let ident_start = i;
                i = skip_ident_bytes(bytes, i);
                let ident = &bytes[ident_start..i];
                use_item |= ident == b"use";
                // A concat token outside a call covers macro_rules!, macro
                // definitions and explicit imports, including renamed ones.
                // Glob imports and macro_use can hide the name altogether.
                concat_binding |= ident == b"macro_use"
                    || (ident == b"concat" && parse_macro_open(bytes, i).is_none());
                let Some(open) = parse_macro_open(bytes, i) else {
                    continue;
                };

                if matches!(ident, b"env" | b"option_env") {
                    match parse_env_macro_name(bytes, open + 1) {
                        Some(name) if name != var => {}
                        Some(_) if include_depth > 0 => include_locator = true,
                        None if include_depth > 0 => {}
                        None if parse_concat_prefix(bytes, open + 1)
                            .is_some_and(|prefix| !var.starts_with(prefix)) =>
                        {
                            concat_prefix = true;
                        }
                        _ => return SourceEnvDepUse::RuntimeValue,
                    }
                }
                let include = is_include_macro(ident);
                groups.push(include);
                include_depth += usize::from(include);
                i = open + 1;
            }
            _ => i += 1,
        }
    }

    if concat_prefix && concat_binding {
        SourceEnvDepUse::RuntimeValue
    } else if concat_prefix {
        SourceEnvDepUse::ConcatPrefix { include_locator }
    } else if concat_binding {
        SourceEnvDepUse::ConcatBinding { include_locator }
    } else if include_locator {
        SourceEnvDepUse::IncludeLocator
    } else {
        SourceEnvDepUse::Unused
    }
}

fn is_include_macro(name: &[u8]) -> bool {
    matches!(name, b"include" | b"include_str" | b"include_bytes")
}

/// The var an env macro names, when its first token is a plain string literal
/// without escapes. `None` means the name is computed or spelled in a form the
/// scanner does not decode (`concat!`, `$v`, `"OUT\x5FDIR"`, raw strings).
fn parse_env_macro_name(bytes: &[u8], after_open: usize) -> Option<&str> {
    let start = skip_trivia(bytes, after_open);
    if bytes.get(start) != Some(&b'"') {
        return None;
    }
    let len = bytes[start + 1..]
        .iter()
        .position(|b| matches!(b, b'"' | b'\\'))?;
    let end = start + 1 + len;
    (bytes[end] == b'"')
        .then(|| std::str::from_utf8(&bytes[start + 1..end]).ok())
        .flatten()
}

/// The leading literal of an env macro name spelled `concat!("literal", ..)`,
/// unqualified, with a literal the scanner decodes. Only the builtin concat!
/// guarantees this prefix; binding information is checked across all sources.
fn parse_concat_prefix(bytes: &[u8], after_open: usize) -> Option<&str> {
    let start = skip_trivia(bytes, after_open);
    let end = skip_ident_bytes(bytes, start);
    if &bytes[start..end] != b"concat" {
        return None;
    }
    let open = parse_macro_open(bytes, end)?;
    parse_env_macro_name(bytes, open + 1)
}

/// Position of the opening delimiter when `after_ident` starts `! (`, `! [`
/// or `! {`, with whitespace or comments allowed between the tokens.
fn parse_macro_open(bytes: &[u8], after_ident: usize) -> Option<usize> {
    let bang = skip_trivia(bytes, after_ident);
    if bytes.get(bang) != Some(&b'!') {
        return None;
    }
    let open = skip_trivia(bytes, bang + 1);
    matches!(bytes.get(open), Some(b'(' | b'[' | b'{')).then_some(open)
}

fn skip_trivia(bytes: &[u8], mut i: usize) -> usize {
    for _ in 0..bytes.len() {
        let whitespace = rust_whitespace_len(bytes, i);
        if whitespace > 0 {
            i += whitespace;
        } else if comment_starts_at(bytes, i) {
            i = skip_comment(bytes, i);
        } else {
            break;
        }
    }
    i
}

fn comment_starts_at(bytes: &[u8], i: usize) -> bool {
    bytes.get(i) == Some(&b'/') && matches!(bytes.get(i + 1), Some(b'/' | b'*'))
}

/// Byte length of the Rust whitespace character at `i`, or 0. Rust also
/// accepts vertical tab and a few non-ASCII `Pattern_White_Space` characters
/// between tokens; reading those as identifier bytes would hide `env` from
/// the scanner. A byte-order mark counts as whitespace wherever it appears:
/// rustc strips one only at the head of a file and rejects the rest, so the
/// extra reach concerns files that do not compile.
fn rust_whitespace_len(bytes: &[u8], i: usize) -> usize {
    match bytes.get(i..).unwrap_or_default() {
        [b'\t' | b'\n' | b'\x0B' | b'\x0C' | b'\r' | b' ', ..] => 1,
        // U+0085
        [0xC2, 0x85, ..] => 2,
        // U+200E, U+200F, U+2028, U+2029
        [0xE2, 0x80, 0x8E | 0x8F | 0xA8 | 0xA9, ..] => 3,
        // U+FEFF, which rustc strips from the head of a file.
        // See the note above on accepting it anywhere.
        [0xEF, 0xBB, 0xBF, ..] => 3,
        _ => 0,
    }
}

/// Skip the comment starting at `i`. Block comments nest in Rust, so an inner
/// `*/` must not end the outer comment.
fn skip_comment(bytes: &[u8], mut i: usize) -> usize {
    if bytes.get(i + 1) == Some(&b'/') {
        for _ in 0..bytes.len() {
            match bytes.get(i) {
                Some(b'\n') | None => break,
                Some(_) => i += 1,
            }
        }
        return i;
    }
    let mut depth = 1usize;
    i += 2;
    for _ in 0..bytes.len() {
        match (bytes.get(i), bytes.get(i + 1)) {
            (Some(b'/'), Some(b'*')) => {
                depth += 1;
                i += 2;
            }
            (Some(b'*'), Some(b'/')) => {
                depth -= 1;
                i += 2;
                if depth == 0 {
                    return i;
                }
            }
            (Some(_), _) => i += 1,
            (None, _) => break,
        }
    }
    bytes.len()
}

fn skip_quoted_string(bytes: &[u8], mut i: usize) -> usize {
    for _ in 0..bytes.len() {
        match bytes.get(i) {
            Some(b'\\') => i += 2,
            Some(b'"') => return i + 1,
            Some(_) => i += 1,
            None => break,
        }
    }
    bytes.len()
}

/// Skip the char literal starting at the quote `quote`, or only the quote
/// when it starts a lifetime or label (`'a`, `'static`). Skipping to the next
/// quote after a lifetime would hide the code in between from the scanner.
fn skip_char_literal_or_lifetime(bytes: &[u8], quote: usize) -> usize {
    if bytes.get(quote + 1) == Some(&b'\\') {
        return skip_char_literal(bytes, quote + 1);
    }
    let Some(width) = first_lossy_char_len(&bytes[quote + 1..]) else {
        return bytes.len();
    };
    let close = quote + 1 + width;
    if bytes.get(close) == Some(&b'\'') {
        close + 1
    } else {
        quote + 1
    }
}

/// How many input bytes one lossy-decoded character consumes. Inspect at most
/// four bytes so a char literal never validates the rest of a binary file.
fn first_lossy_char_len(bytes: &[u8]) -> Option<usize> {
    let prefix = &bytes[..bytes.len().min(4)];
    match std::str::from_utf8(prefix) {
        Ok(text) => text.chars().next().map(char::len_utf8),
        Err(error) if error.valid_up_to() > 0 => {
            std::str::from_utf8(&prefix[..error.valid_up_to()])
                .ok()?
                .chars()
                .next()
                .map(char::len_utf8)
        }
        Err(error) => Some(error.error_len().unwrap_or(prefix.len())),
    }
}

/// Skip a char literal from its first content byte through the closing quote.
fn skip_char_literal(bytes: &[u8], mut i: usize) -> usize {
    for _ in 0..bytes.len() {
        match bytes.get(i) {
            Some(b'\\') => i += 2,
            Some(b'\'') => return i + 1,
            Some(_) => i += 1,
            None => break,
        }
    }
    bytes.len()
}

fn raw_string_starts_at(bytes: &[u8], i: usize) -> Option<usize> {
    let mut cursor = i;
    if matches!(bytes.get(cursor), Some(b'b' | b'c')) {
        cursor += 1;
    }
    if bytes.get(cursor) != Some(&b'r') {
        return None;
    }
    cursor += 1;
    for _ in 0..bytes.len() {
        if bytes.get(cursor) != Some(&b'#') {
            break;
        }
        cursor += 1;
    }
    if bytes.get(cursor) == Some(&b'"') {
        Some(cursor)
    } else {
        None
    }
}

fn skip_raw_string(bytes: &[u8], i: usize) -> usize {
    let Some(open_quote) = raw_string_starts_at(bytes, i) else {
        return i + 1;
    };
    let hashes = open_quote - i - usize::from(bytes[i] != b'r') - 1;
    for cursor in open_quote + 1..bytes.len() {
        if bytes[cursor] == b'"'
            && cursor + hashes < bytes.len()
            && bytes[cursor + 1..cursor + 1 + hashes]
                .iter()
                .all(|b| *b == b'#')
        {
            return cursor + hashes + 1;
        }
    }
    bytes.len()
}

/// Non-ASCII bytes count as identifier bytes: reading `éinclude` as
/// `include` would invent an include context.
fn is_ident_start(byte: u8) -> bool {
    byte == b'_' || byte.is_ascii_alphabetic() || !byte.is_ascii()
}

/// Consume identifier bytes from `i`, which the caller has already read as
/// an identifier start or a digit.
fn skip_ident_bytes(bytes: &[u8], mut i: usize) -> usize {
    for _ in 0..bytes.len() {
        let Some(&byte) = bytes.get(i) else { break };
        if !(is_ident_start(byte) || byte.is_ascii_digit()) || rust_whitespace_len(bytes, i) > 0 {
            break;
        }
        i += 1;
    }
    i
}

// `normalize_flags` (CWD-only literal-replace) used to live here.
// Replaced by `PathNormalizer` (canonical-prefix sentinel
// substitution). The ad-hoc helper had two failure modes — see
// the `path_normalizer` module docs for the full story.

/// Compute a linked `static=` archive's cache-key digest. A proven GNU/BSD
/// archive gets the structural member-identity hash, unless the invocation
/// links an archive with DWARF-bearing Mach-O members itself. A recognized
/// MSVC library that a unit links without copying it into an rlib or
/// staticlib gets
/// [`crate::native_archive::portable_coff_archive_digest`], which leaves out
/// the directory it was built in. The fallback hashes the raw bytes and
/// filename for a regular archive bundled by an rlib-only compile; a
/// [`StaticLibUse::LooseCoff`] archive adds a variant with the same
/// directory-free digest, which the rlib may be stored under once the store
/// proves it unpacked the archive's members. Other uses retain the lexical
/// absolute path because linkers can expose `archive-path(member)`. Thin
/// archives have external members and are uncacheable.
fn compute_static_lib_hash_for(
    path: &Path,
    usage: StaticLibUse,
    env: &InvocationEnv,
) -> Result<String> {
    let absolute = env
        .resolve(path)
        .filter(|path| path.is_absolute())
        .context("static library requires the invocation working directory")?;
    let path = absolute.as_path();
    let bytes = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    if bytes.starts_with(b"!<thin>\n") {
        anyhow::bail!(
            "thin static archive {} has external members that are not modeled",
            path.display()
        );
    }
    if let Some(identity) = crate::native_archive::portable_static_archive_identity(&bytes)
        && !(matches!(usage, StaticLibUse::Linked | StaticLibUse::LinkedAndBundled)
            && identity.macho_dwarf_members)
    {
        return Ok(identity.digest);
    }

    // LINK reads an MSVC library's members, not its path. `cc` writes the
    // directory it built the objects in into them, so the digest leaves that
    // directory out. An rlib or staticlib copies those members, paths included,
    // into its output, so a unit that writes one stays bound to them; an rlib
    // that unpacks them gets the directory-free digest only as its certified
    // loose variant (below).
    if usage == StaticLibUse::Linked
        && let Some(dir) = path.parent()
        && let Some(digest) = crate::native_archive::portable_coff_archive_digest(
            &bytes,
            dir.as_os_str().as_encoded_bytes(),
        )
    {
        let mut hasher = blake3::Hasher::new();
        fold_field(
            &mut hasher,
            b"coff-dir-free-members.v1",
            path.file_name()
                .context("missing archive filename")?
                .as_encoded_bytes(),
        );
        hasher.update(digest.as_bytes());
        return Ok(format!("coff-ar-v1:{}", hasher.finalize().to_hex()));
    }

    // The ordered search paths are already keyed. Preserve the basename too:
    // a packed rlib can contain an archive named foo.lib or libfoo.a.
    let (name, identity, prefix) = if matches!(usage, StaticLibUse::Rlib | StaticLibUse::LooseCoff)
        && bytes.starts_with(b"!<arch>\n")
    {
        (
            path.file_name().context("missing archive filename")?,
            b"kache.native-ar.rlib.v1\0".as_slice(),
            "rlib-ar-v1",
        )
    } else {
        (
            absolute.as_os_str(),
            b"kache.native-ar.path-bound-fallback.v1\0".as_slice(),
            "path-ar-v1",
        )
    };
    let encoded_path = name.as_encoded_bytes();
    let mut hasher = blake3::Hasher::new();
    hasher.update(identity);
    hasher.update(&(encoded_path.len() as u64).to_le_bytes());
    hasher.update(encoded_path);
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(&bytes);
    let raw = format!("{prefix}:{}", hasher.finalize().to_hex());
    if usage == StaticLibUse::LooseCoff && is_native_archive_path(path) {
        // Leave the library's own directory out, as a linking unit does; a
        // library that digest cannot read keeps the date-free digest.
        let file_name = path
            .file_name()
            .context("missing archive filename")?
            .as_encoded_bytes();
        let portable = path.parent().and_then(|dir| {
            crate::native_archive::portable_coff_archive_digest(
                &bytes,
                dir.as_os_str().as_encoded_bytes(),
            )
        });
        let (domain, prefix, digest) = match portable {
            Some(digest) => (b"coff-rlib-members.v2".as_slice(), "coff-rlib-v2", digest),
            None => match crate::native_archive::loose_coff_digest(&bytes) {
                Some(digest) => (b"coff-rlib-members.v1".as_slice(), "coff-rlib-v1", digest),
                None => return Ok(raw),
            },
        };
        let mut hasher = blake3::Hasher::new();
        fold_field(&mut hasher, domain, file_name);
        hasher.update(digest.as_bytes());
        return Ok(format!("{raw}\0{prefix}:{}", hasher.finalize().to_hex()));
    }
    Ok(raw)
}

/// Result of a dep-info pre-pass. Contains all information discovered by
/// running `rustc --emit=dep-info`.
///
/// This is a struct (not a tuple) so we can add fields later without
/// breaking call sites. Future candidates: `target_json_hash`, timing metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepInfo {
    /// All source files the crate depends on, as spelled in dep-info.
    /// Paths may be relative to the invocation's working directory.
    /// Includes the crate root, module files, `include!()` targets, etc.
    pub source_files: Vec<std::path::PathBuf>,
    /// Environment variables tracked by rustc (`env!()` / `option_env!()`).
    /// `None` means unset; `Some("")` means present with an empty value.
    /// Values are RAW — `compute_cache_key` decides whether to
    /// path-normalize each one based on per-var safety (see
    /// `env_dep_path_only_decision`). Storing raw values keeps that
    /// decision available to the consumer; pre-normalizing here
    /// would erase the absolute-path information the discriminator
    /// needs to read.
    pub env_deps: Vec<(String, Option<String>)>,
}

/// Version of the prediction record's own logic and encoding.
///
/// Folded into the identity AND stored in the row, so changing how a closure
/// is recorded or validated orphans the old rows without touching
/// [`CACHE_KEY_VERSION`] and therefore without invalidating a single cache
/// entry. Precedent: `STATE_SCHEMA` / `POLICY_VERSION` in
/// `incremental_policy.rs`.
pub(crate) const PREDICTION_SCHEMA: u32 = 2;

/// The input closure a previous build of one unit discovered, remembered so a
/// later build of the same unit can skip re-discovering it.
///
/// This is a *prediction*, never an authority. It records what the dep-info
/// pre-pass found, and every field has to be re-validated against the current
/// tree before a key may be derived from it. Recording is all this commit
/// does; nothing reads a record back yet.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct InputPrediction {
    /// The [`PREDICTION_SCHEMA`] that wrote the row. A reader that does not
    /// recognise it must treat the record as absent.
    pub(crate) schema: u32,
    /// Exactly the spellings [`DepInfo::source_files`] carried, so a
    /// prediction reproduces the key's `sources` group byte for byte.
    pub(crate) sources: Vec<PathBuf>,
    /// `# env-dep:` pairs as raw values. The key normalises some of them
    /// (OUT_DIR-like values collapse to a sentinel), so the raw value is the
    /// only signal that an included file moved.
    pub(crate) env_deps: Vec<(String, Option<String>)>,
    /// The tree digest of a unit under the tree guard ([`needs_tree_guard`]):
    /// the workspace for a workspace or path unit, the package for a registry
    /// unit with a proc-macro dependency. A macro can read any file there
    /// without it entering the closure, so the closure alone cannot say
    /// whether the record still applies; the tree can. Absent on records made
    /// for units that need no such guard, on rows whose closure the guard
    /// does not cover, and on rows written before it existed, which the
    /// guard then treats as unusable. A registry unit with no proc macro may
    /// carry its `OUT_DIR` guard here, which nothing checks on this row.
    #[serde(default)]
    pub(crate) tree: Option<String>,
}

impl InputPrediction {
    pub(crate) fn from_dep_info(dep_info: &DepInfo, tree: Option<String>) -> Self {
        Self {
            schema: PREDICTION_SCHEMA,
            sources: dep_info.source_files.clone(),
            env_deps: dep_info
                .env_deps
                .iter()
                .map(|(name, value)| {
                    let value = value
                        .as_deref()
                        .map(|value| crate::env_values::recorded(name, value).into_owned());
                    (name.clone(), value)
                })
                .collect(),
            tree,
        }
    }
}

/// Version of [`PortablePrediction`]. Far from [`PREDICTION_SCHEMA`] so the
/// two decoders can never accept each other's rows.
pub(crate) const PORTABLE_PREDICTION_SCHEMA: u32 = 102;

/// A registry unit's closure with its own `OUT_DIR` written as a placeholder,
/// so another target directory can use it.
///
/// Only a registry unit, whose other inputs are the same files in every
/// checkout, and only when `OUT_DIR` holds what it held for the recorder:
/// `tree` is a digest of it, and the reader refuses the row without an equal
/// one.
pub(crate) use kache_protocol::PortablePrediction;

/// One recorded path or env value: as spelled, or as the bytes after
/// `OUT_DIR` ([`out_dir_suffix`]) or after the workspace root.
pub(crate) use kache_protocol::Portable;

/// Where a portable record's relative entries land for this invocation. A
/// record with an entry whose place this invocation lacks is not used.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Places<'a> {
    pub(crate) out_dir: Option<&'a str>,
    pub(crate) workspace: Option<&'a str>,
    pub(crate) registry: Option<&'a str>,
}

/// The directories a portable record is written against.
#[derive(Debug, Clone)]
pub(crate) struct PortableRoots {
    pub(crate) out_dir: PathBuf,
    pub(crate) target: PathBuf,
    pub(crate) canonical_target: PathBuf,
    pub(crate) registry_src: PathBuf,
}

/// The closure with `OUT_DIR` made relative, or `None` when any part of it
/// could name a different file in another target directory.
///
/// A source is either under `OUT_DIR` or under the registry. Anything else
/// is refused: another unit's output, a canonical spelling of the target, a
/// checkout path, a relative path, a `..` that leaves `OUT_DIR` or the
/// package. At least one source must be under `OUT_DIR`, or the plain shared
/// record already covers the unit. An env value under `OUT_DIR` is relocated
/// too; any other value spelling the target is refused, and the rest are
/// kept as they are.
pub(crate) fn portable_prediction(
    dep_info: &DepInfo,
    roots: &PortableRoots,
    tree: Option<&str>,
) -> Option<PortablePrediction> {
    let tree = tree?;
    let sources = dep_info
        .source_files
        .iter()
        .map(|source| portable_source(source, roots))
        .collect::<Option<Vec<_>>>()?;
    if !sources
        .iter()
        .any(|source| matches!(source, Portable::OutDir(_)))
    {
        return None;
    }
    let env_deps = dep_info
        .env_deps
        .iter()
        .map(|(name, value)| {
            let value = match value {
                Some(value) => Some(portable_env_value(name, value, roots)?),
                None => None,
            };
            Some((name.clone(), value))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(PortablePrediction {
        schema: PORTABLE_PREDICTION_SCHEMA,
        sources,
        env_deps,
        tree: tree.to_string(),
    })
}

fn portable_source(source: &Path, roots: &PortableRoots) -> Option<Portable> {
    if let Some(suffix) = out_dir_suffix(source.as_os_str(), &roots.out_dir) {
        return Some(Portable::OutDir(suffix));
    }
    if !under_registry_src(source, &roots.registry_src) {
        return None;
    }
    Some(Portable::Literal(source.to_str()?.to_string()))
}

fn portable_env_value(name: &str, value: &str, roots: &PortableRoots) -> Option<Portable> {
    if let Some(suffix) = out_dir_suffix(std::ffi::OsStr::new(value), &roots.out_dir) {
        return Some(Portable::OutDir(suffix));
    }
    let spells = |root: &Path| {
        value
            .as_bytes()
            .starts_with(root.as_os_str().as_encoded_bytes())
    };
    if spells(&roots.target) || spells(&roots.canonical_target) {
        return None;
    }
    let value = crate::env_values::recorded(name, value);
    Some(Portable::Literal(value.into_owned()))
}

trait ResolvePortablePrediction {
    fn resolve(&self, places: &Places<'_>) -> Option<InputPrediction>;
}

impl ResolvePortablePrediction for PortablePrediction {
    /// The record this invocation would have made: each relocated entry gets
    /// its root's bytes in front of its suffix. The result is then checked
    /// like any other record, raw env values included. `None` when an entry
    /// is relative to a root `places` does not have.
    fn resolve(&self, places: &Places<'_>) -> Option<InputPrediction> {
        let place = |portable: &Portable| match portable {
            Portable::Literal(value) => Some(value.clone()),
            Portable::OutDir(suffix) => Some(format!("{}{suffix}", places.out_dir?)),
            Portable::Workspace(suffix) => Some(format!("{}{suffix}", places.workspace?)),
            Portable::Registry(suffix) => Some(format!("{}{suffix}", places.registry?)),
        };
        Some(InputPrediction {
            schema: PREDICTION_SCHEMA,
            sources: self
                .sources
                .iter()
                .map(|source| place(source).map(PathBuf::from))
                .collect::<Option<_>>()?,
            env_deps: self
                .env_deps
                .iter()
                .map(|(name, value)| {
                    let value = match value {
                        Some(value) => Some(place(value)?),
                        None => None,
                    };
                    Some((name.clone(), value))
                })
                .collect::<Option<_>>()?,
            tree: Some(self.tree.clone()),
        })
    }
}

/// Use a relocated record: its digest must equal the guard this invocation
/// computed, and the resolved closure must pass [`validate_prediction`].
fn validate_portable_prediction(
    record: &PortablePrediction,
    guard: &str,
    places: &Places<'_>,
    stat: impl Fn(&Path) -> Option<std::fs::Metadata>,
    exists: impl Fn(&Path) -> bool,
    env_value: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> std::result::Result<DepInfo, Rejection> {
    if record.tree != guard {
        return Err(Rejection::TreeChanged);
    }
    let resolved = record.resolve(places).ok_or(Rejection::NoRecord)?;
    validate_prediction(&resolved, stat, exists, env_value)
}

/// Does `content` spell any of `roots`, as-is or with each `\` doubled the
/// way a string literal escapes it, or hold one of `short`, their
/// [`crate::path_normalizer::short_spellings`]?
///
/// A generated file that names the target could make rustc read a file
/// relocation does not move, so such an `OUT_DIR` is not relocated.
pub(crate) fn mentions_root(content: &[u8], roots: &[&Path], short: &[String]) -> bool {
    let holds = |needle: &[u8]| crate::build_script::find_bytes(content, needle).is_some();
    roots.iter().any(|root| {
        let raw = root.as_os_str().as_encoded_bytes();
        let doubled: Vec<u8> = raw
            .iter()
            .flat_map(|&byte| std::iter::repeat_n(byte, if byte == b'\\' { 2 } else { 1 }))
            .collect();
        holds(raw) || holds(&doubled)
    }) || short.iter().any(|name| holds(name.as_bytes()))
}

/// True only when every entry under `out_dir` was read and none spells any
/// of `roots`: file content and symlink text alike. Past
/// [`OUT_DIR_TREE_MAX_ENTRIES`], or on any read error, the answer is false.
fn out_dir_spells_no_root(out_dir: &Path, roots: &[&Path]) -> bool {
    let short: Option<Vec<_>> = roots
        .iter()
        .map(|root| crate::path_normalizer::short_spellings(root))
        .collect();
    short.is_some_and(|short| out_dir_spells_none_of(out_dir, roots, &short.concat()))
}

/// [`out_dir_spells_no_root`], given the 8.3 spellings of `roots`.
fn out_dir_spells_none_of(out_dir: &Path, roots: &[&Path], short: &[String]) -> bool {
    fn walk(directory: &Path, roots: &[&Path], short: &[String], budget: &mut usize) -> Option<()> {
        for entry in std::fs::read_dir(directory).ok()? {
            let path = entry.ok()?.path();
            *budget = budget.checked_sub(1)?;
            let metadata = std::fs::symlink_metadata(&path).ok()?;
            let content = if metadata.file_type().is_symlink() {
                std::fs::read_link(&path)
                    .ok()?
                    .into_os_string()
                    .into_encoded_bytes()
            } else if metadata.is_dir() {
                walk(&path, roots, short, budget)?;
                continue;
            } else if metadata.is_file() {
                std::fs::read(&path).ok()?
            } else {
                return None;
            };
            if mentions_root(&content, roots, short) {
                return None;
            }
        }
        Some(())
    }
    let mut budget = OUT_DIR_TREE_MAX_ENTRIES;
    walk(out_dir, roots, short, &mut budget).is_some()
}

/// The relocated record for this invocation and the identity to file it
/// under, or `None` when the unit or its closure is not relocatable.
pub(crate) fn relocatable_record(
    args: &RustcArgs,
    dep_info: &DepInfo,
    tree: Option<&str>,
) -> Option<(String, PortablePrediction)> {
    relocatable_record_in(
        args,
        dep_info,
        tree,
        args.invocation_env().vars_os().collect(),
    )
}

/// [`relocatable_record`] against an environment snapshot.
fn relocatable_record_in(
    args: &RustcArgs,
    dep_info: &DepInfo,
    tree: Option<&str>,
    vars: Vec<(std::ffi::OsString, std::ffi::OsString)>,
) -> Option<(String, PortablePrediction)> {
    let roots = portable_roots(args, &vars)?;
    let identity = relocatable_prediction_identity(args, vars)?;
    let record = portable_prediction(dep_info, &roots, tree)?;
    out_dir_spells_no_root(&roots.out_dir, &[&roots.target, &roots.canonical_target])
        .then_some((identity, record))
}

/// The guard this checkout's own rows carry, the local row and the shared
/// one ([`same_tree_guard`]).
pub(crate) fn same_checkout_guard(
    args: &RustcArgs,
    dep_info: &DepInfo,
    tree: Option<String>,
) -> Option<String> {
    let workspace = workspace_roots(args, &args.invocation_env().vars_os().collect::<Vec<_>>());
    same_tree_guard(
        tree,
        workspace.is_some(),
        workspace.is_some_and(|workspace| guard_covers(&dep_info.source_files, &workspace)),
    )
}

/// A workspace unit whose closure the guard does not cover (`covered` false,
/// see [`guard_covers`]) keeps no guard: a macro that scans a directory the
/// guard does not see could find a new file there with the guard unchanged.
/// Without a guard, the row of a workspace unit is never used, and the unit
/// keeps discovering its closure. This checkout's rows are never relocated,
/// so a generated file naming the checkout costs nothing here.
fn same_tree_guard(tree: Option<String>, workspace_unit: bool, covered: bool) -> Option<String> {
    if workspace_unit && !covered {
        None
    } else {
        tree
    }
}

/// A workspace unit's record for another checkout and the identity to file it
/// under (kunobi-ninja/kache#1005), or `None` when the unit or its closure is
/// not relocatable, or the guard does not see every file the closure names
/// ([`guard_covers`]). `tree` is the workspace guard taken before rustc ran.
pub(crate) fn workspace_record(
    args: &RustcArgs,
    dep_info: &DepInfo,
    tree: Option<&str>,
) -> Option<(String, PortablePrediction)> {
    let vars: Vec<_> = args.invocation_env().vars_os().collect();
    let workspace = workspace_roots(args, &vars)?;
    let record = workspace_portable_prediction(dep_info, &workspace, tree)?;
    if !guard_covers(&dep_info.source_files, &workspace) {
        return None;
    }
    let identity = workspace_prediction_identity(args, vars, &workspace)?;
    let named = [
        workspace.root.as_path(),
        &workspace.canonical_root,
        &workspace.target,
        &workspace.canonical_target,
    ];
    if let Some(out_dir) = &workspace.out_dir
        && !out_dir_spells_no_root(out_dir, &named)
    {
        return None;
    }
    Some((identity, record))
}

/// Does the workspace guard see every file of `sources`? It sees a file its
/// walk reaches: one under `OUT_DIR`, or under the workspace root and outside
/// the target directory, with no symlinked directory on the way (the walk
/// does not follow one) and no directory Cargo tagged as its build directory
/// (the walk leaves those out). A relative source must stay inside the root.
/// A macro that lists a directory the guard does not see could find a new
/// file there with the digest unchanged.
fn guard_covers(sources: &[PathBuf], workspace: &WorkspaceRoots) -> bool {
    let mut entered = HashMap::new();
    sources.iter().all(|source| {
        guard_place(source, workspace).is_some_and(|(root, below, skips_build_dirs)| {
            // Only the workspace walk, the one that skips build dirs, leaves
            // directory names out.
            let excluded: &[std::ffi::OsString] = if skips_build_dirs {
                &workspace.guard_excluded
            } else {
                &[]
            };
            walk_reaches(root, &below, skips_build_dirs, excluded, &mut entered)
        })
    })
}

/// The root the guard's walk reaches `source` from, the path below it, and
/// whether that walk leaves Cargo's build directories out. `None` for a
/// source no walk reaches: outside the workspace, under the target
/// directory, or relative and leaving the root.
fn guard_place<'a>(
    source: &Path,
    workspace: &'a WorkspaceRoots,
) -> Option<(&'a Path, String, bool)> {
    if !source.has_root() {
        workspace_relative_source(source, workspace)?;
        let below = format!("{}/{}", workspace.cwd, source.to_str()?);
        return Some((&workspace.root, below, true));
    }
    match workspace_portable_value(source.as_os_str(), workspace)? {
        Portable::OutDir(below) => Some((workspace.out_dir.as_deref()?, below, false)),
        Portable::Workspace(below) => Some((&workspace.root, below, true)),
        Portable::Literal(_) | Portable::Registry(_) => None,
    }
}

/// Does a walk from `root` that follows no symlink reach the file at
/// `below`, a lexical path inside `root`? With `skips_build_dirs`, not
/// through a directory Cargo tagged as its build directory either, and never
/// through one named in `excluded_dirs` ([`names_guard_excluded`]).
/// `entered` keeps the answer for each directory checked.
fn walk_reaches(
    root: &Path,
    below: &str,
    skips_build_dirs: bool,
    excluded_dirs: &[std::ffi::OsString],
    entered: &mut HashMap<(PathBuf, bool), bool>,
) -> bool {
    use std::path::Component;
    let components: Vec<Component<'_>> = Path::new(below)
        .components()
        .filter(|component| matches!(component, Component::Normal(_) | Component::ParentDir))
        .collect();
    let Some((_, directories)) = components.split_last() else {
        return true;
    };
    let mut directory = root.to_path_buf();
    let mut depth = 0usize;
    for component in directories {
        if *component == Component::ParentDir {
            let Some(up) = depth.checked_sub(1) else {
                return false;
            };
            depth = up;
            directory.pop();
            continue;
        }
        if names_guard_excluded(component.as_os_str(), excluded_dirs) {
            return false;
        }
        directory.push(component);
        depth += 1;
        let walked = *entered
            .entry((directory.clone(), skips_build_dirs))
            .or_insert_with(|| {
                std::fs::symlink_metadata(&directory).is_ok_and(|metadata| metadata.is_dir())
                    && !(skips_build_dirs && crate::tree_stamp::holds_cargo_build_tag(&directory))
            });
        if !walked {
            return false;
        }
    }
    true
}

/// The closure with every source written relative to `OUT_DIR` or the
/// workspace root, or `None` when any part could name a different file in
/// another checkout: a file outside the workspace, another unit's output
/// under the target directory, a `..` that leaves the workspace.
fn workspace_portable_prediction(
    dep_info: &DepInfo,
    workspace: &WorkspaceRoots,
    tree: Option<&str>,
) -> Option<PortablePrediction> {
    let tree = tree?;
    let sources = dep_info
        .source_files
        .iter()
        .map(|source| {
            if !source.has_root() {
                return workspace_relative_source(source, workspace);
            }
            let relocated = workspace_portable_value(source.as_os_str(), workspace)?;
            (!matches!(relocated, Portable::Literal(_))).then_some(relocated)
        })
        .collect::<Option<Vec<_>>>()?;
    let env_deps = dep_info
        .env_deps
        .iter()
        .map(|(name, value)| {
            let value = match value {
                Some(value) => {
                    let placed = workspace_portable_value(std::ffi::OsStr::new(value), workspace)?;
                    Some(match placed {
                        Portable::Literal(value) => Portable::Literal(
                            crate::env_values::recorded(name, &value).into_owned(),
                        ),
                        placed => placed,
                    })
                }
                None => None,
            };
            Some((name.clone(), value))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(PortablePrediction {
        schema: PORTABLE_PREDICTION_SCHEMA,
        sources,
        env_deps,
        tree: tree.to_string(),
    })
}

/// A source rustc reported relative to its working directory, as Cargo does
/// for a workspace member: kept as spelled, because the identity pins that
/// directory relative to the workspace root, when a lexical walk from it
/// never leaves the workspace.
fn workspace_relative_source(source: &Path, workspace: &WorkspaceRoots) -> Option<Portable> {
    let spelled = source.to_str()?;
    let from_root = format!("{}/{spelled}", workspace.cwd);
    let components = from_root.strip_prefix(['/', '\\'])?;
    walk_stays_below(components, 0).then(|| Portable::Literal(spelled.to_string()))
}

/// One path or env value of a workspace unit: under `OUT_DIR`, under the
/// workspace (either spelling of its root), refused when it names the target
/// directory any other way, and otherwise kept as spelled.
fn workspace_portable_value(
    value: &std::ffi::OsStr,
    workspace: &WorkspaceRoots,
) -> Option<Portable> {
    if let Some(out_dir) = &workspace.out_dir
        && let Some(suffix) = out_dir_suffix(value, out_dir)
    {
        return Some(Portable::OutDir(suffix));
    }
    let bytes = value.as_encoded_bytes();
    let spells = |root: &Path| bytes.starts_with(root.as_os_str().as_encoded_bytes());
    if spells(&workspace.target) || spells(&workspace.canonical_target) {
        return None;
    }
    if let Some(suffix) = suffix_within(value, &workspace.root, 0)
        .or_else(|| suffix_within(value, &workspace.canonical_root, 0))
    {
        return Some(Portable::Workspace(suffix));
    }
    Some(Portable::Literal(value.to_str()?.to_string()))
}

/// This invocation's roots: its `OUT_DIR`, a target directory that exists,
/// and a registry package.
fn portable_roots(
    args: &RustcArgs,
    vars: &[(std::ffi::OsString, std::ffi::OsString)],
) -> Option<PortableRoots> {
    let out_dir = args.resolve_invocation_path(Path::new(env_var_in(vars, "OUT_DIR")?))?;
    let target = args.target_dir()?;
    let registry_src = registry_src_root(Path::new(env_var_in(vars, "CARGO_MANIFEST_DIR")?))?;
    Some(PortableRoots {
        canonical_target: std::fs::canonicalize(&target).ok()?,
        registry_src: registry_src.to_path_buf(),
        out_dir,
        target,
    })
}

/// Why a recorded closure could not be used for this invocation.
///
/// Every variant means the same thing operationally — run the pre-pass — but
/// they are distinguished so the trace says which rule fired, and so the
/// tests can name the case they are pinning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rejection {
    /// Predictions are off, or there is no table to read one from. Also the
    /// deliberate case: the re-derivation after a predicted key misses turns
    /// them off so it discovers the closure for real.
    Disabled,
    /// The invocation is not the shape a prediction is sound for.
    NotEligible,
    /// No record, or one this build cannot read.
    NoRecord,
    /// A recorded file is gone. The pre-pass will fail too and the build will
    /// pass through to rustc's own error, which is today's behaviour.
    Missing,
    /// A recorded path is no longer a regular file.
    NotRegular,
    /// A recorded `# env-dep:` value is not what it was.
    EnvChanged,
    /// `mod foo;` now resolves ambiguously: both `foo.rs` and `foo/mod.rs`
    /// exist. rustc rejects that (E0761), and replaying a recorded success
    /// would restore an artifact for a build that should fail.
    Sibling,
    /// The unit depends on a proc macro and the crate tree is not the one the
    /// record was made against, so a file the macro reads may have changed.
    /// Also a relocated record whose `OUT_DIR` held something else.
    TreeChanged,
}

impl Rejection {
    fn as_str(self) -> &'static str {
        match self {
            Rejection::Disabled => "disabled",
            Rejection::NotEligible => "not-eligible",
            Rejection::NoRecord => "no-record",
            Rejection::Missing => "missing",
            Rejection::NotRegular => "not-regular",
            Rejection::EnvChanged => "env-changed",
            Rejection::Sibling => "sibling",
            Rejection::TreeChanged => "tree-changed",
        }
    }
}

/// Must this unit's records carry a tree digest that still matches?
///
/// A proc macro can list a directory and emit `include_str!` per entry, so a
/// file can enter the closure with nothing already in the closure changing.
/// The pre-pass sees the new file; a prediction would not, and would derive
/// the stored key: a false hit. The tree digest is what sees the new file.
///
/// The macro need not be a direct dependency: an rlib can re-export one
/// (`sqlx::migrate!`, `include_dir!`), and rustc is told only about the rlib.
/// So every workspace or path unit takes the guard, whatever it links. A
/// registry unit takes it only with a proc-macro dependency of its own
/// ([`has_dylib_extern`]): its package is the same files wherever it is
/// built. A unit with no `CARGO_MANIFEST_DIR` keeps the dynamic-library
/// rule. A unit that takes the guard but has no tree to digest is not
/// predicted.
fn needs_tree_guard(externs: &[crate::args::ExternDep], manifest_dir: Option<&Path>) -> bool {
    has_dylib_extern(externs) || manifest_dir.is_some_and(|dir| !is_registry_package(dir))
}

/// Does the unit depend on a dynamic library? Cargo hands rustc each
/// proc-macro dependency as one. `dylib` crate-type dependencies get swept in
/// too, which only costs a guard they did not need.
fn has_dylib_extern(externs: &[crate::args::ExternDep]) -> bool {
    externs.iter().any(|ext| {
        ext.path.as_deref().is_some_and(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| {
                    matches!(
                        crate::compiler::classify_by_filename(name),
                        crate::compiler::ArtifactKind::DynamicLibrary
                    )
                })
        })
    })
}

/// The other spelling of the same module, if this file is one half of a
/// `mod foo;` pair.
///
/// `src/foo.rs` and `src/foo/mod.rs` both answer `mod foo;`, and rustc
/// refuses to choose (E0761). A record made when only one existed must not
/// replay success after the other appears.
fn mod_sibling_candidate(file: &Path) -> Option<PathBuf> {
    let stem = file.file_stem()?.to_str()?;
    let parent = file.parent()?;
    if file.extension().and_then(|e| e.to_str()) != Some("rs") {
        return None;
    }
    match stem {
        // `foo/mod.rs`: the other spelling is `foo.rs` beside the directory.
        "mod" => Some(
            parent
                .parent()?
                .join(parent.file_name()?)
                .with_extension("rs"),
        ),
        // A crate root is named by argv, not by a `mod` item, so it has no
        // sibling spelling to be ambiguous with.
        "lib" | "main" => None,
        // `foo.rs`: the other spelling is `foo/mod.rs`.
        stem => Some(parent.join(stem).join("mod.rs")),
    }
}

/// Turn a recorded closure back into a `DepInfo` this invocation may key off,
/// or say why it cannot.
///
/// Everything is re-checked against the tree as it is now. The claim being
/// tested is narrow: *any edit that adds a file to the closure also changes a
/// file already in it*. Where that does not hold, one of the rules above
/// catches it, and where none of them does, the derived key misses and the
/// caller falls back before anything is stored.
pub(crate) fn validate_prediction(
    record: &InputPrediction,
    stat: impl Fn(&Path) -> Option<std::fs::Metadata>,
    exists: impl Fn(&Path) -> bool,
    env_value: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> std::result::Result<DepInfo, Rejection> {
    for file in &record.sources {
        let Some(metadata) = stat(file) else {
            return Err(Rejection::Missing);
        };
        if !metadata.is_file() {
            return Err(Rejection::NotRegular);
        }
        if mod_sibling_candidate(file).is_some_and(|sibling| exists(&sibling)) {
            return Err(Rejection::Sibling);
        }
    }
    let mut env_deps = Vec::with_capacity(record.env_deps.len());
    for (var, recorded) in &record.env_deps {
        // Raw values, because the key normalises OUT_DIR-like ones to a
        // sentinel: the raw value is the only signal that an included file
        // moved. A value that is no longer valid UTF-8 reads as changed,
        // which is the safe direction.
        let current = match (recorded, env_value(var)) {
            (None, None) => None,
            (Some(recorded), Some(current)) => Some(
                crate::env_values::matching(var, recorded, &current)
                    .ok_or(Rejection::EnvChanged)?,
            ),
            _ => return Err(Rejection::EnvChanged),
        };
        env_deps.push((var.clone(), current));
    }
    Ok(DepInfo {
        source_files: record.sources.clone(),
        env_deps,
    })
}

/// The parts of an invocation that decide which closure it will discover.
///
/// Everything here shapes what rustc reads: the compiler, the argv, the
/// directory paths resolve against, and the environment the key already
/// folds. Two invocations agreeing on all of it discover the same files, so
/// they may share a record. Anything that disagrees gets its own row rather
/// than a wrong answer.
///
/// Deliberately absent: extern *content* hashes. A changed dependency changes
/// the derived key on its own, and re-deriving is what refreshes the record.
/// Present but acknowledged: extern *paths*, which make a row target-dir
/// local. A fresh worktree therefore pays one pre-pass per unit until the
/// identity is path-normalised.
pub(crate) struct PredictionIdentityParts<'a> {
    pub(crate) rustc_version: &'a str,
    pub(crate) inner_rustc: Option<&'a Path>,
    pub(crate) current_dir: Option<&'a Path>,
    pub(crate) source_file: &'a Path,
    pub(crate) closure_args: &'a [String],
    pub(crate) skip_path_remap: bool,
}

/// Environment folded into a prediction identity, by name.
///
/// Named rather than wholesale, because the cc preprocessor memo spent a year
/// never hitting once for exactly this mistake: it folded the whole
/// environment, so `_`, `PWD` and the jobserver fds made every key unique
/// (kunobi-ninja/kache#927). Only variables that change what rustc reads
/// belong here.
const PREDICTION_ENV: &[&str] = &[
    "RUSTFLAGS",
    "CARGO_ENCODED_RUSTFLAGS",
    "RUSTC_BOOTSTRAP",
    "OUT_DIR",
    "CARGO_MANIFEST_DIR",
];

/// Identity of the unit whose closure a record describes.
///
/// Length-prefixed like the cache key's own fields, so no combination of
/// values can be re-read as a different combination.
///
/// Takes the environment rather than reading it, so the folding can be tested
/// against a fixed one. `vars_os` would otherwise be read twice in a test
/// binary whose other tests set and unset variables concurrently.
fn prediction_identity_in_env(
    parts: &PredictionIdentityParts<'_>,
    vars: Vec<(std::ffi::OsString, std::ffi::OsString)>,
) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"kache-input-prediction-v1\n");
    fold_field(
        &mut hasher,
        b"prediction_schema:",
        PREDICTION_SCHEMA.to_string().as_bytes(),
    );
    fold_field(
        &mut hasher,
        b"key_version:",
        CACHE_KEY_VERSION.to_string().as_bytes(),
    );
    fold_field(
        &mut hasher,
        b"rustc_version:",
        parts.rustc_version.as_bytes(),
    );
    fold_field(
        &mut hasher,
        b"inner_rustc:",
        &parts
            .inner_rustc
            .map(|path| env_os_key_bytes(path.as_os_str()))
            .unwrap_or_default(),
    );
    // Relative paths in the argv resolve against the working directory, so two
    // directories are two closures even with identical arguments.
    fold_field(
        &mut hasher,
        b"current_dir:",
        &parts
            .current_dir
            .map(|path| env_os_key_bytes(path.as_os_str()))
            .unwrap_or_default(),
    );
    fold_field(
        &mut hasher,
        b"source_file:",
        &env_os_key_bytes(parts.source_file.as_os_str()),
    );
    fold_field(
        &mut hasher,
        b"closure_args_len:",
        parts.closure_args.len().to_string().as_bytes(),
    );
    for arg in parts.closure_args {
        fold_field(&mut hasher, b"closure_arg:", arg.as_bytes());
    }
    let by_name: std::collections::BTreeMap<Vec<u8>, &std::ffi::OsString> = vars
        .iter()
        .map(|(name, value)| (env_text_key_bytes(name), value))
        .collect();
    for name in PREDICTION_ENV {
        fold_field(&mut hasher, b"env_var:", name.as_bytes());
        match by_name.get(name.as_bytes()) {
            Some(value) => {
                fold_field(&mut hasher, b"env_set:", b"1");
                fold_field(&mut hasher, b"env_val:", &env_os_key_bytes(value));
            }
            // An unset variable is not an empty one: `env!` distinguishes them.
            None => fold_field(&mut hasher, b"env_set:", b"0"),
        }
    }
    for (name, value) in cargo_cfg_pairs(vars.iter().cloned()) {
        fold_field(&mut hasher, b"cargo_cfg_name:", &env_text_key_bytes(&name));
        fold_field(&mut hasher, b"cargo_cfg_val:", &env_os_key_bytes(&value));
    }
    fold_field(
        &mut hasher,
        b"skip_path_remap:",
        if parts.skip_path_remap { b"1" } else { b"0" },
    );
    hasher.finalize().to_hex().to_string()
}

/// File observations and tool lookup evidence carried across a compile or restore.
#[derive(Debug, Clone, Default)]
pub struct GuardedInputs {
    files: Vec<ObservedFingerprint>,
    absent_paths: Vec<PathBuf>,
    tool_directories: Vec<(PathBuf, kache_fs::InodeId)>,
}

impl std::ops::Deref for GuardedInputs {
    type Target = [ObservedFingerprint];

    fn deref(&self) -> &Self::Target {
        &self.files
    }
}

impl From<Vec<ObservedFingerprint>> for GuardedInputs {
    fn from(files: Vec<ObservedFingerprint>) -> Self {
        Self {
            files,
            absent_paths: Vec::new(),
            tool_directories: Vec::new(),
        }
    }
}

impl GuardedInputs {
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.files.is_empty() && self.absent_paths.is_empty() && self.tool_directories.is_empty()
    }

    pub(crate) fn extend(&mut self, other: Self) {
        self.files.extend(other.files);
        self.absent_paths.extend(other.absent_paths);
        self.tool_directories.extend(other.tool_directories);
    }

    /// A source-specific proof still depends on all tool lookup evidence.
    pub(crate) fn for_file(&self, file: &ObservedFingerprint) -> Self {
        Self {
            files: vec![file.clone()],
            absent_paths: self.absent_paths.clone(),
            tool_directories: self.tool_directories.clone(),
        }
    }
}

fn paths_still_absent(paths: &[PathBuf]) -> bool {
    paths.iter().all(|path| {
        std::fs::symlink_metadata(path)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    })
}

fn tool_directories_unchanged(directories: &[(PathBuf, kache_fs::InodeId)]) -> bool {
    directories
        .iter()
        .all(|(path, expected)| kache_fs::file_identity(path).is_ok_and(|id| id == *expected))
}

fn confirm_missing_tool_directory(
    error: std::io::Error,
    inspect_link: impl FnOnce() -> std::io::Result<std::fs::Metadata>,
) -> Result<()> {
    if error.kind() != std::io::ErrorKind::NotFound {
        return Err(error.into());
    }
    match inspect_link() {
        Ok(_) => anyhow::bail!("manifest tool search path is not absent"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// A C/C++ memo whose every input still holds the recorded bytes.
pub(crate) struct CcMemoHit {
    pub(crate) preprocessed_hash: String,
    /// The paths that satisfied it here.
    pub(crate) inputs: Vec<PathBuf>,
    pub(crate) shadowing: Option<String>,
    pub(crate) lookups: Option<Vec<u8>>,
}

/// Thin abstraction over file hashing.
///
/// When backed by the persistent index DB, hashes are memoized by
/// `(absolute path, mtime, ctime, size)` across wrapper processes. In a workspace
/// with 30 crates that all depend on `serde`, the serde rlib gets hashed once
/// instead of 30 times.
pub struct FileHasher<'db> {
    pub(crate) invocation_env: InvocationEnv,
    cache: Option<FileHashCache<'db>>,
    daemon_socket: Option<PathBuf>,
    native_runtime_warmup: bool,
    #[cfg(test)]
    native_runtime_warmup_observed_at: Cell<Option<i64>>,
    use_input_predictions: bool,
    prediction_flight_dir: Option<PathBuf>,
    discovery_flight: RefCell<Option<crate::store::StoreLock>>,
    prefetched: RefCell<HashMap<FileFingerprint, PrefetchedHash>>,
    recent_hashes: RefCell<HashMap<PathBuf, RecentHash>>,
    /// The hash and stamp of the first spelling hashed of each file, by its
    /// plain spelling ([`plain_spelling`]): Windows only, empty elsewhere.
    spellings: RefCell<HashMap<PathBuf, (String, ObservedFingerprint)>>,
    env_dep_uses: RefCell<HashMap<(String, String), SourceEnvDepUse>>,
    stats: FileHashStatsCells,
    too_new: TooNewGuard,
    /// Fingerprints of every file hashed, or proved by a memo's stamp, while
    /// the too-new guard was armed, with the time each was observed. Checked
    /// again after the compile so the wrapper can prove clock-independently
    /// that none of them changed mid-build (see
    /// [`FileHasher::inputs_changed_since_keyed`] and
    /// [`FileHasher::guarded_inputs_unchanged_since_hash`]).
    guard_inputs: RefCell<Vec<ObservedFingerprint>>,
    /// Missing tool candidates are rechecked explicitly; directory stamps
    /// cannot prove that an earlier mt.exe stayed absent.
    guard_absent_paths: RefCell<Vec<PathBuf>>,
    /// Kernel identities detect directory replacement even when timestamps match.
    guard_tool_directories: RefCell<Vec<(PathBuf, kache_fs::InodeId)>>,
    /// Memo rows for files hashed in this process, written in one transaction
    /// by [`FileHasher::flush_memo`] (and on drop). One autocommit write per
    /// file made every hit in a six-job cold cell wait for the index's write
    /// lock behind the misses' store transactions: 6 ms of hashing became
    /// 380 ms. Each row keeps the time its file was observed, which alone
    /// decides whether it may be written.
    pending_memo: RefCell<Vec<(ObservedFingerprint, String)>>,
    /// The stat walks behind the tree digests computed since the last
    /// [`FileHasher::take_tree_walks`] (see [`tree_guard_of`]).
    tree_walks: RefCell<Vec<GuardWalk>>,
    /// Kache's own directories and what Cargo writes in its home, in each
    /// spelling, which tree guards leave out ([`FileHasher::with_own_dirs`]).
    own_dirs: Vec<PathBuf>,
}

impl Drop for FileHasher<'_> {
    fn drop(&mut self) {
        self.flush_memo();
    }
}

/// Optional "too-new input" guard (kunobi-ninja/kache#324). When armed, any
/// hashed input whose stamp shows a write at or after `margin_ns` before the
/// build's start ([`stamp_written_since`]) is flagged: its content at hash
/// time may differ from what the compiler reads, so the wrapper treats the
/// invocation as non-cacheable (it still looks up, but refuses to store).
/// Disabled when `invocation_start_ns == 0` (the default).
#[derive(Default)]
struct TooNewGuard {
    invocation_start_ns: i64,
    margin_ns: i64,
    saw_too_new: Cell<bool>,
    /// Tripped by a stamp no later than the wall clock read after its stat:
    /// a write since the start by this host's clock. A stamp still ahead of
    /// the clock then was not written during the build here; it comes from
    /// a skewed file clock or a future-dated file. Only a key taken before
    /// the compile tells the two apart
    /// ([`FileHasher::inputs_changed_since_keyed`]).
    saw_write_since_start: Cell<bool>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct FileHashStats {
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub bytes_hashed: u64,
}

#[derive(Default)]
struct FileHashStatsCells {
    cache_hits: Cell<u64>,
    cache_misses: Cell<u64>,
    bytes_hashed: Cell<u64>,
}

#[derive(Debug, Clone)]
struct PrefetchedHash {
    hash: String,
    cache_hit: bool,
    bytes_hashed: u64,
}

/// The daemon accepted native runtime reads; this compile can run uncached.
#[derive(Debug)]
pub(crate) struct NativeRuntimeHashesWarming;

impl std::fmt::Display for NativeRuntimeHashesWarming {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("native runtime warmup")
    }
}

impl std::error::Error for NativeRuntimeHashesWarming {}

fn native_runtime_fingerprints_can_warm(files: &[FileFingerprint], observed_at: i64) -> bool {
    files.iter().all(|file| {
        (file.inode != 0 || file.refs_id.is_some()) && stamp_is_settled(file, observed_at)
    })
}

#[derive(Clone)]
struct RecentHash {
    hash: String,
    fingerprint: Option<FileFingerprint>,
}

/// The smallest key input whose hash [`FileHasher::hash`] memoises. Other
/// reads, such as a tree guard's, keep [`MIN_PERSISTED_HASH_BYTES`].
const SOURCE_MEMO_MIN_BYTES: i64 = kache_store::file_hash::KEY_INPUT_MEMO_MIN_BYTES;

/// Whether a hash read as `first` vouches for the same file seen again as
/// `now` under another spelling. The file may have been written since, so
/// only a settled first read and the same strong stamp (size, times, file
/// index) carry it over, as a memo row would. The same spelling is the
/// memo's question, not this one.
fn may_carry_over(
    first: &ObservedFingerprint,
    now: &FileFingerprint,
    requires_identity: bool,
) -> bool {
    let was = &first.fingerprint;
    was.path != now.path
        && first.settled()
        && file_stamp_memo_eligible(now.inode, now.refs_id, requires_identity)
        && (now.size, now.mtime_ns, now.ctime_ns, now.inode, now.refs_id)
            == (was.size, was.mtime_ns, was.ctime_ns, was.inode, was.refs_id)
}

/// The Win32 spelling of an absolute `path` on a drive: `\\?\C:\a\b`,
/// `C:\a/b` and `c:\a\b` all give `C:\a\b`, the one file they name. `None`
/// for any other path, and for one whose two spellings could name different
/// files: a `.` or `..` (resolved by Win32, literal after `\\?\`), a name
/// ending in a dot or a space (stripped by Win32 only), a `/` inside a
/// verbatim name, a UNC or device path. Always `None` off Windows.
#[cfg(windows)]
fn plain_spelling(path: &Path) -> Option<PathBuf> {
    use std::path::{Component, Prefix};
    let mut plain = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => match prefix.kind() {
                Prefix::Disk(disk) | Prefix::VerbatimDisk(disk) => {
                    plain.push(format!("{}:", char::from(disk.to_ascii_uppercase())));
                }
                _ => return None,
            },
            Component::RootDir => plain.push("\\"),
            Component::Normal(name) => {
                let name = name.to_str()?;
                if name.ends_with(['.', ' ']) || name.contains('/') {
                    return None;
                }
                plain.push(name);
            }
            Component::CurDir | Component::ParentDir => return None,
        }
    }
    plain.is_absolute().then_some(plain)
}

#[cfg(not(windows))]
fn plain_spelling(_path: &Path) -> Option<PathBuf> {
    None
}

/// [`hash_file`], for a read that follows a stat of the same file.
fn read_file_hash(path: &Path) -> Result<String> {
    #[cfg(test)]
    before_file_read(path);
    hash_file(path)
}

#[cfg(test)]
fn before_file_read(path: &Path) {
    BEFORE_READ.with(|hook| {
        if let Some(hook) = hook.borrow_mut().as_mut() {
            hook(path);
        }
    });
}

/// Run before a file read, so a test can write to a file
/// between a hasher's stat and its read.
#[cfg(test)]
pub(crate) type BeforeRead = Box<dyn FnMut(&Path)>;

#[cfg(test)]
thread_local! {
    static BEFORE_READ: std::cell::RefCell<Option<BeforeRead>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_before_read(hook: Option<BeforeRead>) {
    BEFORE_READ.with(|slot| *slot.borrow_mut() = hook);
}

/// A file's raw blake3 and its blake3 with the prefix maps applied, both
/// from one read, so the raw one shows which bytes the mapped one is of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CcContentHashes {
    pub(crate) raw: String,
    pub(crate) mapped: String,
}

/// Why [`FileHasher::cc_inputs_hide_assembler_input`] gave no verdict: the
/// scan read other bytes than the input was fingerprinted with.
pub(crate) const CC_INPUT_CHANGED_WHILE_SCANNED: &str = "an input changed while it was scanned";

impl FileHasher<'static> {
    #[cfg(test)]
    pub fn new() -> Self {
        Self::new_for(&InvocationEnv::capture())
    }

    pub(crate) fn new_for(env: &InvocationEnv) -> Self {
        FileHasher {
            invocation_env: env.clone(),
            cache: None,
            daemon_socket: None,
            native_runtime_warmup: false,
            #[cfg(test)]
            native_runtime_warmup_observed_at: Cell::new(None),
            use_input_predictions: false,
            prediction_flight_dir: None,
            discovery_flight: RefCell::new(None),
            prefetched: RefCell::new(HashMap::new()),
            recent_hashes: RefCell::new(HashMap::new()),
            spellings: RefCell::new(HashMap::new()),
            env_dep_uses: RefCell::new(HashMap::new()),
            stats: FileHashStatsCells::default(),
            too_new: TooNewGuard::default(),
            guard_inputs: RefCell::new(Vec::new()),
            guard_absent_paths: RefCell::new(Vec::new()),
            guard_tool_directories: RefCell::new(Vec::new()),
            pending_memo: RefCell::new(Vec::new()),
            tree_walks: RefCell::new(Vec::new()),
            own_dirs: Vec::new(),
        }
    }

    #[cfg(test)]
    pub fn persistent(index_db_path: &Path) -> Self {
        match FileHashCache::open(index_db_path) {
            Ok(cache) => FileHasher {
                invocation_env: InvocationEnv::capture(),
                cache: Some(cache),
                daemon_socket: None,
                native_runtime_warmup: false,
                #[cfg(test)]
                native_runtime_warmup_observed_at: Cell::new(None),
                use_input_predictions: false,
                prediction_flight_dir: None,
                discovery_flight: RefCell::new(None),
                prefetched: RefCell::new(HashMap::new()),
                recent_hashes: RefCell::new(HashMap::new()),
                spellings: RefCell::new(HashMap::new()),
                env_dep_uses: RefCell::new(HashMap::new()),
                stats: FileHashStatsCells::default(),
                too_new: TooNewGuard::default(),
                guard_inputs: RefCell::new(Vec::new()),
                guard_absent_paths: RefCell::new(Vec::new()),
                guard_tool_directories: RefCell::new(Vec::new()),
                pending_memo: RefCell::new(Vec::new()),
                tree_walks: RefCell::new(Vec::new()),
                own_dirs: Vec::new(),
            },
            Err(e) => {
                tracing::debug!(
                    "file hash cache disabled for {}: {e}",
                    index_db_path.display()
                );
                FileHasher::new()
            }
        }
    }
}

/// A header scan as a scanner returns it: the raw content hash, the scan
/// stored without its macro definitions, and those as `(name, bodies)`.
pub(crate) type CcScannedHeader = (String, String, Vec<(String, String)>);

impl<'db> FileHasher<'db> {
    pub(crate) fn invocation_env(&self) -> &InvocationEnv {
        &self.invocation_env
    }

    /// Write every memo row hashed so far in one transaction.
    ///
    /// A file that had changed within [`HASH_SETTLE_NS`] of when it was
    /// observed is left out: its hash was right for this process, but a
    /// second write in the same timestamp tick would leave a row that no
    /// stamp check could catch. Flushing later does not change that, since
    /// the bytes were read back then. In the daemon the rows go to one writer
    /// thread that waits out a busy index ([`crate::memo_writer`]). Elsewhere,
    /// or when that queue is full, a busy index (another process holds the
    /// write lock for longer than the short wait here) drops them rather than
    /// stalling a hit; the next process hashes those files again.
    pub fn flush_memo(&self) {
        let mut pending = std::mem::take(&mut *self.pending_memo.borrow_mut());
        pending.retain(|(observed, _)| observed.settled());
        if pending.is_empty() {
            return;
        }
        let _trace = crate::phase_trace::phase("memo_flush");
        let Some(cache) = &self.cache else {
            return;
        };
        let db = cache.db();
        let rows: crate::memo_writer::MemoRows = pending
            .into_iter()
            .map(|(observed, hash)| (observed.fingerprint, hash))
            .collect();
        let rows = match crate::memo_writer::submit(Path::new(db.path().unwrap_or("")), rows) {
            Ok(()) => return,
            Err(rows) => rows,
        };
        let _ = db.busy_timeout(std::time::Duration::from_millis(100));
        let written = crate::memo_writer::write(db, &rows);
        let _ = db.busy_timeout(std::time::Duration::from_millis(5000));
        if let Err(error) = written {
            tracing::debug!(rows = rows.len(), "file hash memo not written: {error}");
        }
    }

    /// Drop the pending memo rows of paths `unrecorded` claims, such as a
    /// unit's own source: no other unit hashes it, and a memo check only
    /// hashes it again when its stamp moved.
    pub(crate) fn forget_pending_memo(&self, unrecorded: &dyn Fn(&Path) -> bool) {
        self.pending_memo
            .borrow_mut()
            .retain(|(observed, _)| !unrecorded(Path::new(&observed.fingerprint.path)));
    }

    /// Flush as if every pending file had been observed one settle window
    /// later, for tests that write a file and then expect its row.
    #[cfg(test)]
    pub(crate) fn flush_memo_as_if_settled(&self) {
        for (observed, _) in self.pending_memo.borrow_mut().iter_mut() {
            observed.observed_ns = observed.observed_ns.saturating_add(HASH_SETTLE_NS);
        }
        self.flush_memo();
    }

    pub(crate) fn from_cache(cache: FileHashCache<'db>) -> Self {
        Self::from_cache_for(cache, &InvocationEnv::capture())
    }

    pub(crate) fn from_cache_for(cache: FileHashCache<'db>, env: &InvocationEnv) -> Self {
        FileHasher {
            invocation_env: env.clone(),
            cache: Some(cache),
            daemon_socket: None,
            native_runtime_warmup: false,
            #[cfg(test)]
            native_runtime_warmup_observed_at: Cell::new(None),
            use_input_predictions: false,
            prediction_flight_dir: None,
            discovery_flight: RefCell::new(None),
            prefetched: RefCell::new(HashMap::new()),
            recent_hashes: RefCell::new(HashMap::new()),
            spellings: RefCell::new(HashMap::new()),
            env_dep_uses: RefCell::new(HashMap::new()),
            stats: FileHashStatsCells::default(),
            too_new: TooNewGuard::default(),
            guard_inputs: RefCell::new(Vec::new()),
            guard_absent_paths: RefCell::new(Vec::new()),
            guard_tool_directories: RefCell::new(Vec::new()),
            pending_memo: RefCell::new(Vec::new()),
            tree_walks: RefCell::new(Vec::new()),
            own_dirs: Vec::new(),
        }
    }

    pub(crate) fn with_daemon(mut self, socket_path: PathBuf) -> Self {
        self.daemon_socket = Some(socket_path);
        self
    }

    pub(crate) fn with_native_runtime_warmup(mut self, enabled: bool) -> Self {
        self.native_runtime_warmup = enabled;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_invocation_env(mut self, env: &InvocationEnv) -> Self {
        self.invocation_env = env.clone();
        self
    }

    fn resolve_path(&self, path: &Path) -> Result<PathBuf> {
        let resolved = self
            .invocation_env
            .resolve(path)
            .filter(|path| path.is_absolute())
            .context("relative input requires the invocation working directory")?;
        Ok(self.collapse_out_dir_spelling(resolved))
    }

    /// One stored path for every spelling of a file under this invocation's
    /// `OUT_DIR`. `Path` already equates `/out/./file` with `/out/file`, so the
    /// recent-hash map has one entry and its fingerprint string is whichever
    /// spelling was hashed. A later relocate then misses the other spelling.
    /// Collapse `.`, `..`, and repeated separators by path component, and only
    /// when the result is still under `OUT_DIR`. On Unix a backslash stays
    /// part of the filename. A crate-relative `src/./init.js` is outside that
    /// directory and stays spelled as rustc recorded it. This does not resolve
    /// symlinks.
    fn collapse_out_dir_spelling(&self, path: PathBuf) -> PathBuf {
        let Some(out_dir) = self.invocation_env.var_os("OUT_DIR") else {
            return path;
        };
        let Some(out_dir) = self.invocation_env.resolve(Path::new(&out_dir)) else {
            return path;
        };
        let collapsed = collapse_lexical(&path);
        let out = collapse_lexical(&out_dir);
        if collapsed.starts_with(&out) {
            collapsed
        } else {
            path
        }
    }

    /// Let key computation derive its input set from a recorded closure
    /// instead of spawning the dep-info pre-pass.
    ///
    /// A property of the hasher because the hasher is what reaches the
    /// prediction table: without an index DB there is nothing to read, and
    /// asking is always allowed to answer "run the pre-pass".
    pub(crate) fn with_input_predictions(mut self, enabled: bool) -> Self {
        self.use_input_predictions = enabled;
        self
    }

    pub(crate) fn with_prediction_flights(mut self, cache_dir: Option<PathBuf>) -> Self {
        self.prediction_flight_dir = cache_dir;
        self
    }

    /// Leave `paths` out of every tree a guard walks ([`own_dirs_within`]):
    /// Kache's cache, runtime and probe directories, and what Cargo writes in
    /// its home. Each comes in every spelling a walk may meet it by
    /// ([`crate::build_script_inputs::excluded_roots`]), and the declared
    /// build-script inputs leave out the same paths.
    pub(crate) fn with_own_dirs(mut self, paths: impl IntoIterator<Item = PathBuf>) -> Self {
        self.own_dirs.extend(paths);
        self
    }

    pub(crate) fn take_discovery_flight(&self) -> Option<crate::store::StoreLock> {
        self.discovery_flight.borrow_mut().take()
    }

    fn note_tree_walk(&self, walk: GuardWalk) {
        self.tree_walks.borrow_mut().push(walk);
    }

    fn take_tree_walks(&self) -> Vec<GuardWalk> {
        std::mem::take(&mut *self.tree_walks.borrow_mut())
    }

    /// May key computation derive its inputs from a record? Only when it was
    /// asked to AND there is a table to read.
    fn uses_input_predictions(&self) -> bool {
        self.use_input_predictions && self.cache.is_some()
    }

    /// Arm the too-new-input guard (kunobi-ninja/kache#324): flag any subsequently
    /// hashed input whose stamp shows a write at or after `margin_ns` before
    /// `invocation_start_ns` (the build's start, read from [`stamp_clock_ns`]),
    /// allowing for coarse file clocks ([`stamp_written_since`]). A `start` of
    /// 0 leaves the guard disabled.
    pub fn arm_too_new_guard(&mut self, invocation_start_ns: i64, margin_ns: i64) {
        self.too_new.invocation_start_ns = invocation_start_ns;
        self.too_new.margin_ns = margin_ns;
    }

    /// Whether any hashed input was "too new" since the guard was armed.
    pub fn too_new(&self) -> bool {
        self.too_new.saw_too_new.get()
    }

    /// Keep `observed` for the post-compile revalidation, when the guard is
    /// armed.
    fn guard_input(&self, observed: &ObservedFingerprint) {
        if self.too_new.invocation_start_ns > 0 {
            self.guard_inputs.borrow_mut().push(observed.clone());
        }
    }

    /// Drain the fingerprints hashed while the guard was armed. The wrapper
    /// carries them past the compile and hands them to
    /// [`FileHasher::guarded_inputs_unchanged_since_hash`].
    pub fn take_guarded_inputs(&self) -> GuardedInputs {
        GuardedInputs {
            files: self.take_guarded_file_observations(),
            absent_paths: std::mem::take(&mut *self.guard_absent_paths.borrow_mut()),
            tool_directories: std::mem::take(&mut *self.guard_tool_directories.borrow_mut()),
        }
    }

    /// Serializable file snapshots do not consume tool lookup evidence.
    pub(crate) fn take_guarded_file_observations(&self) -> Vec<ObservedFingerprint> {
        std::mem::take(&mut *self.guard_inputs.borrow_mut())
    }

    /// Clock-independent proof that guarded inputs did not change since they
    /// were hashed: every recorded fingerprint still matches a fresh stat and
    /// carries a strong identity. Comparing a file's metadata against itself
    /// never orders either side against the host clock, so this stays valid
    /// when the filesystem lives in another clock domain (NFS skew, a fresh
    /// checkout with future mtimes) where the wall-clock guard misfires.
    ///
    /// Fails closed: an empty set, a missing or changed file, or an input
    /// without an inode or Windows file index
    /// never excuses a tripped guard.
    pub fn guarded_inputs_unchanged_since_hash(inputs: &GuardedInputs) -> bool {
        if inputs.files.is_empty()
            || !paths_still_absent(&inputs.absent_paths)
            || !tool_directories_unchanged(&inputs.tool_directories)
        {
            return false;
        }
        inputs.iter().all(|input| {
            let expected = &input.fingerprint;
            (expected.inode != 0 || expected.refs_id.is_some())
                && FileFingerprint::from_path(Path::new(&expected.path))
                    .is_ok_and(|current| current == *expected)
        })
    }

    /// Whether any guarded input visibly changed since it was hashed: it is
    /// gone, or its size, write time or inode differ from the fingerprint
    /// taken then. Unlike [`Self::guarded_inputs_unchanged_since_hash`] this
    /// needs no strong identity, as it only reports what it sees change.
    ///
    /// The change time does not count: linking a dependency's output
    /// elsewhere, as store ingest and Cargo's uplift do while its dependents
    /// compile, moves it and leaves the bytes alone. A rewrite that keeps
    /// the size and write time is missed. Replacement also needs an inode or
    /// Windows file index; a weak filesystem observation cannot prove it.
    pub fn guarded_inputs_moved_since_hash(inputs: &GuardedInputs) -> bool {
        !paths_still_absent(&inputs.absent_paths)
            || !tool_directories_unchanged(&inputs.tool_directories)
            || inputs.iter().any(|input| {
                let expected = &input.fingerprint;
                FileFingerprint::from_path(Path::new(&expected.path)).map_or(true, |current| {
                    current.size != expected.size
                        || current.mtime_ns != expected.mtime_ns
                        || (current.inode, current.refs_id) != (expected.inode, expected.refs_id)
                })
            })
    }

    /// Whether a compile that ran after this key may have read other bytes
    /// than the key hashed. Ask once the compile has run.
    ///
    /// A stamp written since the invocation started refuses: a save between
    /// the preprocessor's read and the key's changes the read set while
    /// every file the key hashed still matches what it saw. A stamp ahead of
    /// the clock when the key took it does not refuse on its own (see
    /// `saw_write_since_start`). Every input the key took in, hashed or
    /// proved by a memo's stamp, must then still match a fresh stat. One
    /// whose stamp had not settled when the invocation started is read again
    /// as well, since a second write in the same timestamp tick keeps the
    /// stamp; only such fresh files pay a read.
    pub(crate) fn inputs_changed_since_keyed(&self) -> bool {
        if self.too_new.saw_write_since_start.get()
            || !paths_still_absent(&self.guard_absent_paths.borrow())
            || !tool_directories_unchanged(&self.guard_tool_directories.borrow())
        {
            return true;
        }
        let start_ns = self.too_new.invocation_start_ns;
        let guarded = self.guard_inputs.borrow();
        let recent = self.recent_hashes.borrow();
        let distinct: std::collections::HashSet<&FileFingerprint> = guarded
            .iter()
            .map(|observed| &observed.fingerprint)
            .collect();
        distinct.into_iter().any(|keyed| {
            let path = Path::new(&keyed.path);
            let holds_hashed_bytes = || {
                recent.get(path).is_some_and(|hashed| {
                    hashed.fingerprint.as_ref() == Some(keyed)
                        && hash_file(path).is_ok_and(|bytes| bytes == hashed.hash)
                })
            };
            !FileFingerprint::from_path(path).is_ok_and(|current| current == *keyed)
                || (!stamp_is_settled(keyed, start_ns) && !holds_hashed_bytes())
        })
    }

    /// Include availability can change the read set even when the newly
    /// available header was not read. Its stamp uses the same write guard.
    pub(crate) fn note_too_new(&self, fingerprint: &FileFingerprint) {
        if self.too_new.invocation_start_ns > 0 {
            let since = self
                .too_new
                .invocation_start_ns
                .saturating_sub(self.too_new.margin_ns);
            if stamp_written_since(fingerprint, since) {
                self.too_new.saw_too_new.set(true);
                // Read after the stat: a write before it cannot carry a later
                // stamp by this host's clock.
                let now_ns = wall_clock_ns();
                if [fingerprint.mtime_ns, fingerprint.ctime_ns]
                    .into_iter()
                    .any(|stamp| {
                        stamp >= since.saturating_sub(stamp_window_ns(stamp)) && stamp <= now_ns
                    })
                {
                    self.too_new.saw_write_since_start.set(true);
                }
            }
        }
    }

    pub fn stats(&self) -> FileHashStats {
        FileHashStats {
            cache_hits: self.stats.cache_hits.get(),
            cache_misses: self.stats.cache_misses.get(),
            bytes_hashed: self.stats.bytes_hashed.get(),
        }
    }

    /// Whether this hasher can persist C/C++ preprocessor memo records.
    pub(crate) fn supports_cc_preprocess_memo(&self) -> bool {
        self.cache.is_some()
    }

    /// Is there anywhere to keep a prediction record? Without the index DB
    /// (the daemon's store-free hasher) there is not, and the caller keeps
    /// running the pre-pass.
    pub(crate) fn supports_input_predictions(&self) -> bool {
        self.cache.is_some()
    }

    /// True only when the local store is known to hold no entry for this
    /// unit: `crate_name` under Cargo's `-C metadata` hash, or any unit of
    /// that name when the hash is absent. No store, or a failed query, is
    /// "unknown": false.
    fn store_lacks_unit(&self, crate_name: &str, unit: &str) -> bool {
        let _trace = crate::phase_trace::phase("crate_presence");
        let Some(cache) = self.cache.as_ref() else {
            return false;
        };
        match cache.has_entry_for_unit(crate_name, unit) {
            Ok(present) => !present,
            Err(error) => {
                tracing::debug!("crate presence lookup failed: {error}");
                false
            }
        }
    }

    /// Remember the closure this build discovered for `identity`.
    ///
    /// Best-effort: a record is an optimisation, so a database that will not
    /// take it costs a future pre-pass and nothing else. Never called with a
    /// closure the pre-pass failed to produce — that is the one input set
    /// that must not be remembered (kunobi-ninja/kache#323).
    pub(crate) fn record_input_prediction(
        &self,
        identity: &str,
        crate_name: Option<&str>,
        dep_info: &DepInfo,
        tree: Option<String>,
    ) {
        let Some(cache) = self.cache.as_ref() else {
            return;
        };
        let record = InputPrediction::from_dep_info(dep_info, tree);
        let json = match serde_json::to_string(&record) {
            Ok(json) => json,
            Err(error) => {
                tracing::debug!("input prediction encode failed: {error}");
                return;
            }
        };
        if let Err(error) = cache.put_input_prediction(identity, record.schema, crate_name, &json) {
            tracing::debug!("input prediction record failed: {error}");
        }
    }

    /// The closure recorded for `identity`, if this build can still read it.
    ///
    /// The Rust prediction path validates this closure before deriving a key.
    /// Missing rows, unknown schemas, and undecodable records return `None`,
    /// so the caller runs the pre-pass.
    ///
    pub(crate) fn input_prediction(&self, identity: &str) -> Option<InputPrediction> {
        let _trace = crate::phase_trace::phase("prediction_read");
        let cache = self.cache.as_ref()?;
        let (schema, json) = match cache.get_input_prediction(identity) {
            Ok(row) => row?,
            Err(error) => {
                tracing::debug!("input prediction lookup failed: {error}");
                return None;
            }
        };
        if schema != PREDICTION_SCHEMA {
            return None;
        }
        match serde_json::from_str::<InputPrediction>(&json) {
            Ok(record) if record.schema == PREDICTION_SCHEMA => Some(record),
            Ok(_) => None,
            Err(error) => {
                tracing::debug!("input prediction decode failed: {error}");
                None
            }
        }
    }

    /// Remember a relocated closure. Best-effort, like
    /// [`FileHasher::record_input_prediction`].
    pub(crate) fn record_portable_prediction(
        &self,
        identity: &str,
        crate_name: Option<&str>,
        record: &PortablePrediction,
    ) {
        let Some(cache) = self.cache.as_ref() else {
            return;
        };
        let json = match serde_json::to_string(record) {
            Ok(json) => json,
            Err(error) => {
                tracing::debug!("portable prediction encode failed: {error}");
                return;
            }
        };
        if let Err(error) = cache.put_input_prediction(identity, record.schema, crate_name, &json) {
            tracing::debug!("portable prediction record failed: {error}");
        }
    }

    /// The relocated closure recorded for `identity`, read under the same
    /// rules as [`FileHasher::input_prediction`].
    pub(crate) fn portable_prediction(&self, identity: &str) -> Option<PortablePrediction> {
        let _trace = crate::phase_trace::phase("prediction_read");
        let cache = self.cache.as_ref()?;
        let (schema, json) = match cache.get_input_prediction(identity) {
            Ok(row) => row?,
            Err(error) => {
                tracing::debug!("portable prediction lookup failed: {error}");
                return None;
            }
        };
        if schema != PORTABLE_PREDICTION_SCHEMA {
            return None;
        }
        match serde_json::from_str::<PortablePrediction>(&json) {
            Ok(record) if record.schema == PORTABLE_PREDICTION_SCHEMA => Some(record),
            Ok(_) => None,
            Err(error) => {
                tracing::debug!("portable prediction decode failed: {error}");
                None
            }
        }
    }

    /// Whether any memo is recorded under `memo_key`, whatever its inputs
    /// say now. Decides between compiling first (nothing recorded) and
    /// rediscovering the read set with the preprocessor (a stale record).
    pub(crate) fn cc_preprocess_memo_recorded(&self, memo_key: &str) -> bool {
        self.cache
            .as_ref()
            .is_some_and(|cache| matches!(cache.get_cc_preprocess_memo(memo_key), Ok(Some(_))))
    }

    /// Reuse a preprocessor-output hash only when every source and header the
    /// probe read still holds the same bytes.
    ///
    /// Metadata first, because identical metadata needs no read. When it
    /// differs the file is hashed and compared, so bytes that merely moved
    /// (another worktree, a fresh checkout) or were rewritten unchanged (a
    /// build script regenerating a header) still hit.
    ///
    /// A recent write alone does not refuse the hit. A recorded stamp is
    /// trusted only because it had settled when it was taken, so any later
    /// write has moved it; an input observed sooner was recorded without a
    /// stamp and is compared by content every time. Any database, decoding,
    /// or metadata uncertainty is still a miss.
    #[cfg(test)]
    pub(crate) fn cc_preprocess_memo_lookup(
        &self,
        memo_key: &str,
        resolve: impl Fn(&str) -> Vec<PathBuf>,
        mapped_content: &impl Fn(&Path) -> Option<CcContentHashes>,
    ) -> Option<(String, Vec<PathBuf>)> {
        self.cc_preprocess_memo_lookup_derived(memo_key, resolve, mapped_content)
            .map(|hit| (hit.preprocessed_hash, hit.inputs))
    }

    /// [`Self::cc_preprocess_memo_lookup`], with what the compiler stored on
    /// the memo row.
    pub(crate) fn cc_preprocess_memo_lookup_derived(
        &self,
        memo_key: &str,
        resolve: impl Fn(&str) -> Vec<PathBuf>,
        mapped_content: &impl Fn(&Path) -> Option<CcContentHashes>,
    ) -> Option<CcMemoHit> {
        let cache = self.cache.as_ref()?;
        let trace_fetch = crate::phase_trace::phase("cc_memo_fetch");
        let record = cache.get_cc_preprocess_memo(memo_key);
        drop(trace_fetch);
        let record = match record {
            Ok(record) => record?,
            Err(error) => {
                tracing::debug!("cc preprocess memo lookup failed: {error}");
                return None;
            }
        };
        // A `pb:` prefix marks a path-bound read set; the digest follows.
        let digest = record
            .preprocessed_hash
            .strip_prefix("pb:")
            .unwrap_or(&record.preprocessed_hash);
        // New C memos append the include-resolution digest after `@`.
        // Older callers still store a single digest. Validate both parts;
        // the compiler checks the resolution before trusting the read set.
        if digest.split('@').count() > 2
            || !digest.split('@').all(|part| {
                part.len() == 64
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            })
        {
            tracing::debug!("cc preprocess memo hash is invalid");
            return None;
        }
        let inputs = record.inputs;
        if inputs.is_empty() {
            return None;
        }
        // The paths that satisfied the memo are the inputs this invocation
        // would have discovered by preprocessing, and the caller needs them to
        // resolve include shadowing without a fresh dependency capture.
        let _trace_verify = crate::phase_trace::phase("cc_memo_verify");
        let mut satisfied = Vec::with_capacity(inputs.len());
        let mut changed = Vec::new();
        let mut ambiguous = Vec::new();
        for expected in &inputs {
            let mut candidates = resolve(&expected.name);
            if candidates.len() != 1 {
                // Overlapping prefix maps require trying candidates in order.
                // Stat the ones that exist now and compare them below.
                let existing: Vec<_> = candidates
                    .into_iter()
                    .filter_map(|path| {
                        let resolved = self.invocation_env.resolve(&path)?;
                        let current = ObservedFingerprint::from_path(&resolved).ok()?;
                        Some((path, resolved, current))
                    })
                    .collect();
                ambiguous.push((satisfied.len(), expected, existing));
                satisfied.push(PathBuf::new());
                continue;
            }
            let path = candidates.pop()?;
            let resolved = self.invocation_env.resolve(&path)?;
            let current = ObservedFingerprint::from_path(&resolved)
                .inspect_err(|error| {
                    tracing::debug!("cc preprocess memo input is unreadable: {error:#}");
                })
                .ok()?;
            if !self.memo_stamp_matches(expected, &resolved, &current) {
                changed.push((expected, resolved, current));
            }
            satisfied.push(path);
        }
        // A new checkout changes nearly every inode. Use the same batched
        // stamp lookup as dependency capture, including for small headers.
        // The batch result is indexed by path. Never let a stamp
        // taken for a second occurrence answer the first one.
        let mut seen = foldhash::HashSet::default();
        if changed
            .iter()
            .any(|(_, _, stamp)| !seen.insert(stamp.fingerprint.path.as_str()))
        {
            return None;
        }
        // Candidates join the lookup under the same rule. A unit generated
        // in the build directory reaches most headers through a root that
        // shares its sentinel with that directory, and reading every
        // candidate cost one read per header per unit. A path named twice
        // keeps that read.
        let batched = ambiguous
            .iter()
            .flat_map(|(_, _, existing)| existing)
            .all(|(_, _, stamp)| seen.insert(stamp.fingerprint.path.as_str()));
        let restamped = ambiguous
            .iter()
            .filter(|_| batched)
            .flat_map(|(_, expected, existing)| {
                existing
                    .iter()
                    .filter(move |(_, _, stamp)| stamp.fingerprint != expected.fingerprint)
            });
        let known = self.memoised_hashes(
            changed
                .iter()
                .map(|(_, _, stamp)| &stamp.fingerprint)
                .chain(restamped.map(|(_, _, stamp)| &stamp.fingerprint)),
        );
        for (expected, path, stamp) in &changed {
            let raw = self.header_hash(path, stamp, &known).ok()?;
            if raw != expected.content {
                let read = mapped_content(path)?;
                if read.raw != raw || read.mapped != expected.mapped {
                    tracing::debug!("cc preprocess memo input {} changed", expected.name);
                    return None;
                }
            }
        }
        for (slot, expected, existing) in &ambiguous {
            let unchanged = existing.iter().find(|(path, resolved, current)| {
                let content = || match batched {
                    true => self.header_hash(resolved, current, &known),
                    false => self.hash(path),
                };
                self.memo_candidate_is_unchanged(
                    expected,
                    resolved,
                    current,
                    content,
                    mapped_content,
                )
            });
            let Some((path, _, _)) = unchanged else {
                tracing::debug!(
                    "cc preprocess memo input {} matched none of {} candidate paths",
                    expected.name,
                    existing.len()
                );
                return None;
            };
            satisfied[*slot] = path.clone();
        }
        if record.needs_touch
            && let Err(error) = cache.touch_cc_preprocess_memo(memo_key)
        {
            tracing::debug!("cc preprocess memo touch failed: {error}");
        }
        Some(CcMemoHit {
            preprocessed_hash: record.preprocessed_hash,
            inputs: satisfied,
            shadowing: record.shadowing,
            lookups: record.lookups,
        })
    }

    /// Store the compiler's include proof on a memo row.
    pub(crate) fn cc_preprocess_memo_set_lookups(
        &self,
        memo_key: &str,
        preprocessed_hash: &str,
        lookups: &[u8],
    ) {
        if let Some(cache) = &self.cache
            && let Err(error) =
                cache.set_cc_preprocess_memo_lookups(memo_key, preprocessed_hash, lookups)
        {
            tracing::debug!("cc preprocess memo proof update failed: {error}");
        }
    }

    /// When the invocation began, on the clock file stamps are taken from;
    /// `None` while the too-new guard is not armed.
    pub(crate) fn invocation_start_ns(&self) -> Option<i64> {
        let start = self.too_new.invocation_start_ns;
        (start > 0).then(|| start.saturating_sub(self.too_new.margin_ns))
    }

    /// Store the compiler's include-shadowing derivation on a memo row.
    pub(crate) fn cc_preprocess_memo_set_shadowing(
        &self,
        memo_key: &str,
        preprocessed_hash: &str,
        shadowing: &str,
    ) {
        if let Some(cache) = &self.cache
            && let Err(error) =
                cache.set_cc_preprocess_memo_shadowing(memo_key, preprocessed_hash, shadowing)
        {
            tracing::debug!("cc preprocess memo shadowing update failed: {error}");
        }
    }

    /// The content hash of each path, from this invocation's validated
    /// stamps where it has one, else by hashing.
    pub(crate) fn cc_input_contents(&self, paths: &[PathBuf]) -> anyhow::Result<Vec<String>> {
        paths
            .iter()
            .map(|path| self.selected_content(path))
            .collect()
    }

    /// Take the content hashes another hasher in this process observed for
    /// a compile's read set, so keying selects those bytes, the ones the
    /// read-set digest names, instead of hashing each input again.
    pub(crate) fn adopt_observed(&self, inputs: &[CcPreprocessMemoInput]) {
        let mut recent = self.recent_hashes.borrow_mut();
        for input in inputs {
            let Ok(resolved) = self.resolve_path(Path::new(input.local_path())) else {
                continue;
            };
            recent.entry(resolved).or_insert_with(|| RecentHash {
                hash: input.content.clone(),
                fingerprint: Some(input.fingerprint.clone()),
            });
        }
    }

    fn selected_content(&self, path: &Path) -> anyhow::Result<String> {
        let recent = {
            let resolved = self.resolve_path(path)?;
            let recent = self.recent_hashes.borrow();
            recent
                .get(&resolved)
                .filter(|recent| recent.fingerprint.is_some())
                .map(|recent| recent.hash.clone())
        };
        match recent {
            Some(content) => Ok(content),
            None => self.hash(path),
        }
    }

    fn memo_stamp_matches(
        &self,
        expected: &CcPreprocessMemoInput,
        resolved: &Path,
        current: &ObservedFingerprint,
    ) -> bool {
        self.note_too_new(&current.fingerprint);
        // Cheapest first: identical metadata needs no read, identical raw
        // bytes come from the content cache, and only a file differing in
        // both is read through the maps.
        if current.fingerprint == expected.fingerprint
            && file_stamp_memo_eligible(
                current.fingerprint.inode,
                current.fingerprint.refs_id,
                cfg!(windows),
            )
        {
            // Unhashed, so registered here with the bytes its stamp
            // proves: the recheck after a compile has to cover it like
            // any input the key hashed.
            self.guard_input(current);
            self.recent_hashes.borrow_mut().insert(
                resolved.to_path_buf(),
                RecentHash {
                    hash: expected.content.clone(),
                    fingerprint: Some(current.fingerprint.clone()),
                },
            );
            return true;
        }
        false
    }

    /// Does this input still hold the bytes the memo was recorded against?
    ///
    /// Identical metadata answers yes without a read; a row recorded without
    /// a stamp matches no file's metadata. Otherwise the file is hashed
    /// through the ordinary content cache, so a header shared by many
    /// translation units is read once per build rather than once per unit.
    fn memo_input_is_unchanged(
        &self,
        expected: &CcPreprocessMemoInput,
        candidates: &[PathBuf],
        mapped_content: &impl Fn(&Path) -> Option<CcContentHashes>,
    ) -> Option<PathBuf> {
        // Only where THIS invocation resolves the recorded name. The path the
        // recording checkout used is not a candidate on its own merit: it may
        // still exist, unmodified, while the tree being compiled now has an
        // edited copy at the same mapped name. Trusting it let a modified
        // source hit, which the relocate-modified e2e phase exists to catch.
        // When the two trees are the same, the resolver returns that path
        // anyway and the metadata comparison below still avoids the read.
        for path in candidates {
            let Some(resolved) = self.invocation_env.resolve(path) else {
                continue;
            };
            let Ok(current) = ObservedFingerprint::from_path(&resolved) else {
                continue;
            };
            if self.memo_candidate_is_unchanged(
                expected,
                &resolved,
                &current,
                || self.hash(path),
                mapped_content,
            ) {
                return Some(path.clone());
            }
        }
        tracing::debug!(
            "cc preprocess memo input {} matched none of {} candidate paths",
            expected.name,
            candidates.len()
        );
        None
    }

    /// One candidate path of [`Self::memo_input_is_unchanged`]. `content`
    /// gives the file's raw hash and runs only when its stamp is not the
    /// recorded one. A file with other raw bytes still matches when one read
    /// of it has that hash and maps to the recorded mapped content.
    fn memo_candidate_is_unchanged(
        &self,
        expected: &CcPreprocessMemoInput,
        resolved: &Path,
        current: &ObservedFingerprint,
        content: impl FnOnce() -> Result<String>,
        mapped_content: &impl Fn(&Path) -> Option<CcContentHashes>,
    ) -> bool {
        self.memo_stamp_matches(expected, resolved, current)
            || content().is_ok_and(|raw| {
                raw == expected.content
                    || (!expected.mapped.is_empty()
                        && mapped_content(resolved)
                            .is_some_and(|read| read.raw == raw && read.mapped == expected.mapped))
            })
    }

    /// Fingerprint every file a preprocessor run or a compile read, under its
    /// mapped name. The caller revalidates this snapshot after a successful
    /// compile or restore before committing it.
    ///
    /// The raw content hash comes from the file-hash memo by stamp. The
    /// mapped hash (the bytes with this invocation's prefix maps applied) is
    /// memoised by raw hash and map set in the same index, so the headers a
    /// build's translation units share are read and rewritten once per map
    /// set rather than once per unit; `maps_key` names the map set. A mapped
    /// hash is learned only from a read whose raw hash is the content hash:
    /// a file written between the two reads fails the whole capture.
    ///
    /// Every input carries the wall clock read before its stamp was taken.
    /// The store keeps a stamp only if it had settled by then.
    pub(crate) fn cc_preprocess_fingerprints(
        &self,
        paths: &[(String, PathBuf)],
        maps_key: &str,
        mapped_content: &impl Fn(&Path) -> Option<CcContentHashes>,
    ) -> Option<Vec<CcPreprocessMemoInput>> {
        self.cc_preprocess_fingerprints_recording(paths, maps_key, mapped_content, &|_| false)
    }

    /// [`Self::cc_preprocess_fingerprints`], not recording the mapped hashes
    /// of paths `unrecorded` claims (a unit's own source, which no other
    /// unit reads).
    pub(crate) fn cc_preprocess_fingerprints_recording(
        &self,
        paths: &[(String, PathBuf)],
        maps_key: &str,
        mut mapped_content: impl FnMut(&Path) -> Option<CcContentHashes>,
        unrecorded: &dyn Fn(&Path) -> bool,
    ) -> Option<Vec<CcPreprocessMemoInput>> {
        let paths = paths
            .iter()
            .map(|(name, path)| Some((name.clone(), self.invocation_env.resolve(path)?)))
            .collect::<Option<Vec<_>>>()?;
        if paths.is_empty() {
            return None;
        }
        let _trace = crate::phase_trace::phase("cc_fingerprints");
        // Every stamp first, then one lookup for all of them. A translation
        // unit reads a couple of hundred headers, most of them the same ones
        // its neighbours read; opening and hashing each again cost more than
        // the compile's own header work did on macOS.
        let mut stamped: Vec<(&String, &PathBuf, ObservedFingerprint)> =
            Vec::with_capacity(paths.len());
        for (name, path) in &paths {
            let observed = match ObservedFingerprint::from_path(path) {
                Ok(observed) => observed,
                Err(error) => {
                    tracing::debug!(
                        "cc preprocess memo input {} could not be fingerprinted: {error}",
                        path.display()
                    );
                    return None;
                }
            };
            self.note_too_new(&observed.fingerprint);
            stamped.push((name, path, observed));
        }
        let memoised = self.memoised_hashes(stamped.iter().map(|(_, _, stamp)| &stamp.fingerprint));
        let mut pending: Vec<(String, ObservedFingerprint, String, PathBuf)> =
            Vec::with_capacity(stamped.len());
        for (name, path, observed) in stamped {
            let content = match self.header_hash(path, &observed, &memoised) {
                Ok(content) => content,
                Err(error) => {
                    tracing::debug!(
                        "cc preprocess memo input {} could not be hashed: {error}",
                        path.display()
                    );
                    return None;
                }
            };
            pending.push((name.clone(), observed, content, path.clone()));
        }
        let memo = self.cache.as_ref().filter(|_| !maps_key.is_empty());
        let known = match memo {
            Some(cache) => {
                let contents: Vec<&str> = pending.iter().map(|p| p.2.as_str()).collect();
                cache
                    .get_cc_mapped_hashes(maps_key, &contents)
                    .unwrap_or_else(|error| {
                        tracing::debug!("cc mapped hash memo lookup failed: {error}");
                        Default::default()
                    })
            }
            None => Default::default(),
        };
        let mut known = known;
        let mut learned: Vec<(String, String)> = Vec::new();
        let mut inputs = Vec::with_capacity(pending.len());
        for (name, observed, content, path) in pending {
            let mapped = match known.get(&content) {
                Some(mapped) => mapped.clone(),
                None => {
                    let read = mapped_content(&path)?;
                    if read.raw != content {
                        // Written since it was hashed: the mapped hash is of
                        // other bytes than the content hash names.
                        tracing::debug!(
                            "cc preprocess memo input {} changed while it was fingerprinted",
                            path.display()
                        );
                        return None;
                    }
                    known.insert(content.clone(), read.mapped.clone());
                    if !unrecorded(&path) {
                        learned.push((content.clone(), read.mapped.clone()));
                    }
                    read.mapped
                }
            };
            inputs.push(CcPreprocessMemoInput {
                name,
                fingerprint: observed.fingerprint,
                content,
                mapped,
                observed_ns: observed.observed_ns,
            });
        }
        if let Some(cache) = memo
            && let Err(error) = cache.put_cc_mapped_hashes(maps_key, &learned)
        {
            tracing::debug!("cc mapped hash memo update failed: {error}");
        }
        inputs.sort_by(|a, b| a.name.cmp(&b.name));
        inputs.dedup_by(|a, b| a.name == b.name);
        Some(inputs)
    }

    #[cfg(test)]
    pub(crate) fn cc_header_scans(
        &self,
        paths: &[PathBuf],
        version: i64,
        scan: &impl Fn(&Path) -> anyhow::Result<(String, String)>,
    ) -> anyhow::Result<Vec<String>> {
        let scan = |path: &Path| scan(path).map(|(raw, json)| (raw, json, Vec::new()));
        Ok(self
            .cc_header_scans_except(paths, version, &mut |_| false, &scan, &|_| false)?
            .into_iter()
            .map(|(_, scan)| scan.expect("nothing is held"))
            .collect())
    }

    /// Scan the input content already selected for this key, reusing results
    /// across wrapper processes. Memo validation and hashing register the
    /// snapshot for the write guard; do not stat every input a second time.
    /// A new scan must report the hash of its bytes so a racing save cannot
    /// poison the content-addressed result.
    ///
    /// Returns each path's content hash with its scan. Contents `held` claims
    /// are scans the caller already has: they are neither loaded nor
    /// computed, and come back as `None`. `scan` also returns the header's
    /// macro definitions as `(name, bodies)`; they are stored apart and read
    /// back by name ([`Self::cc_header_macros`]). Scans of paths
    /// `unrecorded` claims (a unit's own source, read by no other unit) are
    /// not stored: writing them cost more than scanning them again.
    pub(crate) fn cc_header_scans_except(
        &self,
        paths: &[PathBuf],
        version: i64,
        held: &mut dyn FnMut(&str) -> bool,
        scan: &impl Fn(&Path) -> anyhow::Result<CcScannedHeader>,
        unrecorded: &dyn Fn(&Path) -> bool,
    ) -> anyhow::Result<Vec<(String, Option<String>)>> {
        let mut contents = Vec::with_capacity(paths.len());
        for path in paths {
            let content = self.selected_content(path)?;
            let is_held = held(&content);
            contents.push((content, is_held));
        }
        let missing: Vec<_> = contents
            .iter()
            .filter(|(_, is_held)| !is_held)
            .map(|(content, _)| content.as_str())
            .collect();
        let mut known = std::collections::HashMap::new();
        if let Some(cache) = &self.cache
            && !missing.is_empty()
        {
            match cache.get_cc_header_scans(version, &missing) {
                Ok(found) => known.extend(found),
                Err(error) => tracing::debug!("cc header scan lookup failed: {error}"),
            }
        }
        let mut learned = Vec::new();
        let mut results = Vec::with_capacity(paths.len());
        for (path, (content, is_held)) in paths.iter().zip(contents) {
            let result = if is_held {
                None
            } else if let Some(result) = known.get(&content) {
                Some(result.clone())
            } else {
                let (raw, result, macros) = scan(path)?;
                anyhow::ensure!(
                    raw == content,
                    "cc: input changed while scanning header probes: {}",
                    path.display()
                );
                known.insert(content.clone(), result.clone());
                if !unrecorded(path) {
                    learned.push((content.clone(), result.clone(), macros));
                }
                Some(result)
            };
            results.push((content, result));
        }
        if let Some(cache) = &self.cache
            && !learned.is_empty()
            && let Err(error) = cache.put_cc_header_scans_with_macros(version, &learned)
        {
            tracing::debug!("cc header scan update failed: {error}");
        }
        Ok(results)
    }

    /// The macro definitions named `names` in the scans of `contents`, as
    /// `(content, name, bodies)`. Without a store there is nothing recorded,
    /// and every scan was computed with its definitions in hand.
    pub(crate) fn cc_header_macros(
        &self,
        version: i64,
        contents: &[&str],
        names: &[&str],
    ) -> anyhow::Result<Vec<(String, String, String)>> {
        match &self.cache {
            Some(cache) => Ok(cache.get_cc_header_macros(version, contents, names)?),
            None => Ok(Vec::new()),
        }
    }

    /// The first input whose raw text hides a file the assembler would read,
    /// scanning each distinct content once: the verdict is memoised by raw
    /// content hash, so a header shared by many units is read once. `scan`
    /// reads a file once and returns the raw hash of those bytes with
    /// `None` for clean text or the construct found; `None` for a file it
    /// cannot read (skipped, not recorded).
    ///
    /// A verdict counts only for the bytes the input was fingerprinted
    /// with. When the scan read others, nothing is recorded and the inputs
    /// are reported as [`CC_INPUT_CHANGED_WHILE_SCANNED`], since no verdict
    /// covers what the key holds.
    pub(crate) fn cc_inputs_hide_assembler_input(
        &self,
        inputs: &[CcPreprocessMemoInput],
        scan: &impl Fn(&Path) -> Option<(String, Option<&'static str>)>,
        unrecorded: &dyn Fn(&Path) -> bool,
    ) -> Option<String> {
        let _trace = crate::phase_trace::phase("cc_asm_scan");
        let known = match &self.cache {
            Some(cache) => {
                let contents: Vec<&str> = inputs.iter().map(|i| i.content.as_str()).collect();
                cache.get_cc_asm_scans(&contents).unwrap_or_else(|error| {
                    tracing::debug!("cc assembler scan memo lookup failed: {error}");
                    Default::default()
                })
            }
            None => Default::default(),
        };
        let mut known = known;
        let mut learned: Vec<(String, String)> = Vec::new();
        let mut found: Option<String> = None;
        for input in inputs {
            let verdict = match known.get(&input.content) {
                Some(construct) => construct.clone(),
                None => {
                    let Some((raw, scanned)) = scan(Path::new(&input.fingerprint.path)) else {
                        continue;
                    };
                    if raw != input.content {
                        found.get_or_insert_with(|| CC_INPUT_CHANGED_WHILE_SCANNED.to_string());
                        continue;
                    }
                    let construct = scanned.unwrap_or("").to_string();
                    known.insert(input.content.clone(), construct.clone());
                    if !unrecorded(Path::new(&input.fingerprint.path)) {
                        learned.push((input.content.clone(), construct.clone()));
                    }
                    construct
                }
            };
            if !verdict.is_empty() && found.is_none() {
                found = Some(verdict);
            }
        }
        if let Some(cache) = &self.cache
            && let Err(error) = cache.put_cc_asm_scans(&learned)
        {
            tracing::debug!("cc assembler scan memo update failed: {error}");
        }
        found
    }

    /// Commit a pending preprocessor memo after proving its inputs held the
    /// same bytes through the successful compiler/restore boundary.
    ///
    /// An input written during this build does not block the record; the
    /// store decides what its stamp may prove. A stamp that had settled when
    /// the input was observed moves on any later write. One taken sooner can
    /// survive a second write in the same timestamp tick, so the input is
    /// recorded by content alone and every lookup compares that content. For
    /// a file of [`SOURCE_MEMO_MIN_BYTES`] or more (any size on Windows) the
    /// comparison goes through the file-hash memo, which answers by stamp, so
    /// it is only as fresh as that memo's rows. Refusing the record instead would keep a fresh checkout from
    /// memoising anything.
    pub(crate) fn cc_preprocess_memo_record_if_unchanged(
        &self,
        memo_key: &str,
        preprocessed_hash: &str,
        inputs: &[CcPreprocessMemoInput],
        mapped_content: &impl Fn(&Path) -> Option<CcContentHashes>,
    ) {
        let Some(cache) = &self.cache else {
            return;
        };
        if inputs.is_empty() {
            return;
        }
        for expected in inputs {
            // Recording happens in the checkout that just ran the preprocess,
            // so each name resolves to the path it was captured from.
            let recorded_path = PathBuf::from(&expected.fingerprint.path);
            if self
                .memo_input_is_unchanged(expected, &[recorded_path], mapped_content)
                .is_none()
            {
                return;
            }
        }
        match cache.put_cc_preprocess_memo_inputs(memo_key, preprocessed_hash, inputs) {
            Ok(()) => tracing::debug!(memo = %preprocessed_hash, "cc preprocess memo recorded"),
            Err(error) => tracing::debug!("cc preprocess memo update failed: {error}"),
        }
    }

    pub fn prefetch(&self, paths: &[&Path]) {
        let _trace = crate::phase_trace::phase("input_hash_prefetch");
        let Some(socket_path) = &self.daemon_socket else {
            return;
        };

        let mut requests = Vec::new();
        for path in paths {
            let Some(path) = self.invocation_env.resolve(path) else {
                continue;
            };
            let Ok(fingerprint) = FileFingerprint::from_path(&path) else {
                continue;
            };
            if fingerprint.size < MIN_PERSISTED_HASH_BYTES
                || !file_stamp_memo_eligible(fingerprint.inode, fingerprint.refs_id, cfg!(windows))
                || self.prefetched.borrow().contains_key(&fingerprint)
            {
                continue;
            }
            requests.push(crate::daemon::HashFileRequest {
                path: fingerprint.path,
                size: fingerprint.size,
                mtime_ns: fingerprint.mtime_ns,
                ctime_ns: fingerprint.ctime_ns,
                inode: fingerprint.inode,
                refs_id: fingerprint.refs_id,
            });
        }

        if requests.is_empty() {
            return;
        }

        match crate::daemon::send_hash_files_request(socket_path, requests) {
            Ok(results) => {
                let mut prefetched = self.prefetched.borrow_mut();
                for result in results {
                    let Some(hash) = result.hash else {
                        continue;
                    };
                    prefetched.insert(
                        FileFingerprint {
                            path: result.path,
                            size: result.size,
                            mtime_ns: result.mtime_ns,
                            ctime_ns: result.ctime_ns,
                            inode: result.inode,
                            refs_id: result.refs_id,
                        },
                        PrefetchedHash {
                            hash,
                            cache_hit: result.cache_hit,
                            bytes_hashed: result.bytes_hashed,
                        },
                    );
                }
            }
            Err(e) => tracing::debug!("daemon file hash prefetch failed: {e}"),
        }
    }

    pub(crate) fn prepare_windows_runtime_hashes(&self, paths: &[&Path]) -> Result<()> {
        let observed_at = wall_clock_ns();
        #[cfg(test)]
        let observed_at = self
            .native_runtime_warmup_observed_at
            .get()
            .unwrap_or(observed_at);
        self.prepare_windows_runtime_hashes_with(paths, observed_at, |socket, files| {
            crate::daemon::send_hash_files_warmup_request(socket, files)
        })
    }

    fn prepare_windows_runtime_hashes_with<Send>(
        &self,
        paths: &[&Path],
        observed_at: i64,
        send: Send,
    ) -> Result<()>
    where
        Send: FnOnce(
            &Path,
            Vec<crate::daemon::HashFileRequest>,
        ) -> Result<Vec<crate::daemon::HashFileResult>>,
    {
        if !self.native_runtime_warmup {
            return Ok(());
        }
        let (Some(cache), Some(socket)) = (&self.cache, &self.daemon_socket) else {
            return Ok(());
        };
        let mut files = Vec::new();
        for path in paths {
            let resolved = self.resolve_path(path)?;
            // The memo and daemon protocol use UTF-8 path keys. Keep the
            // existing fresh-read path when the actual filename cannot roundtrip.
            if resolved.to_str().is_none() {
                return Ok(());
            }
            let fingerprint = FileFingerprint::from_path(&resolved)?;
            // Small runtimes stay fresh and blocking, after large hashes are
            // ready. They must not disable preparation of the large cohort.
            if fingerprint.size >= MIN_PERSISTED_HASH_BYTES && !files.contains(&fingerprint) {
                files.push(fingerprint);
            }
        }
        if files.is_empty() || !native_runtime_fingerprints_can_warm(&files, observed_at) {
            return Ok(());
        }
        let stamps: Vec<_> = files.iter().collect();
        let memoized = match cache.get_many(&stamps) {
            Ok(hashes) => hashes,
            Err(error) => {
                tracing::debug!(%error, "native runtime hash memo unavailable; hashing synchronously");
                return Ok(());
            }
        };
        let mut ready = HashMap::new();
        let mut missing = std::collections::HashSet::new();
        let mut requests = Vec::new();
        for file in files {
            if let Some(hash) = memoized
                .get(&file.path)
                .filter(|hash| is_valid_cache_key(hash))
            {
                ready.insert(file, hash.clone());
            } else if let Some(hash) = self.prefetched.borrow().get(&file).filter(|hash| {
                hash.cache_hit && hash.bytes_hashed == 0 && is_valid_cache_key(&hash.hash)
            }) {
                ready.insert(file, hash.hash.clone());
            } else {
                requests.push(crate::daemon::HashFileRequest {
                    path: file.path.clone(),
                    size: file.size,
                    mtime_ns: file.mtime_ns,
                    ctime_ns: file.ctime_ns,
                    inode: file.inode,
                    refs_id: file.refs_id,
                });
                missing.insert(file);
            }
        }
        if !missing.is_empty() {
            let results = match send(socket, requests) {
                Ok(results) => results,
                Err(error) => {
                    tracing::debug!(%error, "native runtime warmup unavailable; hashing synchronously");
                    return Ok(());
                }
            };
            let mut seen = std::collections::HashSet::new();
            for result in results {
                let file = FileFingerprint {
                    path: result.path,
                    size: result.size,
                    mtime_ns: result.mtime_ns,
                    ctime_ns: result.ctime_ns,
                    inode: result.inode,
                    refs_id: result.refs_id,
                };
                if !missing.contains(&file) {
                    continue;
                }
                if !seen.insert(file.clone()) {
                    ready.remove(&file);
                    continue;
                }
                if result.error.is_some() {
                    tracing::debug!(error = ?result.error, "native runtime warmup refused a file; hashing synchronously");
                    return Ok(());
                }
                if let Some(hash) = result.hash.filter(|hash| is_valid_cache_key(hash))
                    && result.cache_hit
                    && result.bytes_hashed == 0
                    && FileFingerprint::from_path(Path::new(&file.path))
                        .is_ok_and(|current| current == file)
                {
                    ready.insert(file, hash);
                }
            }
        }
        let pending = missing.iter().any(|file| !ready.contains_key(file));
        let mut prefetched = self.prefetched.borrow_mut();
        for (file, hash) in ready {
            prefetched.insert(
                file,
                PrefetchedHash {
                    hash,
                    cache_hit: true,
                    bytes_hashed: 0,
                },
            );
        }
        if pending {
            return Err(NativeRuntimeHashesWarming.into());
        }
        Ok(())
    }

    /// A second spelling shares the first path's content guard. Also check
    /// that the alias still points at that file after the compile.
    pub(crate) fn guard_tool_alias(&self, path: &Path, id: kache_fs::InodeId) {
        self.guard_tool_directories
            .borrow_mut()
            .push((path.to_owned(), id));
    }

    /// Hash a file's contents, using the persistent cache when available.
    pub fn hash(&self, path: &Path) -> Result<String> {
        self.hash_and_record(path).map(|recent| recent.hash)
    }

    /// Hash a `--extern` artifact. A `.dll` or `.dylib` (a proc macro or a
    /// `dylib` crate) is keyed by [`crate::extern_digest::unstamped_digest`],
    /// without the bytes a relink of the same code rewrites; otherwise a
    /// relinked proc macro would change the key of every crate that uses it.
    /// The file is still hashed and guarded as [`Self::hash`] does, so the
    /// checks after the compile cover it. Any other file, or one that does
    /// not parse, keeps that whole-file hash.
    pub(crate) fn hash_extern(&self, path: &Path) -> Result<String> {
        let recent = self.hash_and_record(path)?;
        if !crate::extern_digest::may_have_link_stamps(path) {
            return Ok(recent.hash);
        }
        Ok(self.unstamped_hash(path, &recent).unwrap_or(recent.hash))
    }

    /// The unstamped digest of the bytes `recent` hashed, from a memo row
    /// for the same stamp or one more read. `None` when the file does not
    /// parse or no longer holds those bytes.
    fn unstamped_hash(&self, path: &Path, recent: &RecentHash) -> Option<String> {
        let resolved = self.resolve_path(path).ok()?;
        let memo_key = recent
            .fingerprint
            .as_ref()
            .filter(|stamp| {
                stamp.size >= MIN_PERSISTED_HASH_BYTES
                    && file_stamp_memo_eligible(stamp.inode, stamp.refs_id, cfg!(windows))
            })
            .map(|stamp| FileFingerprint {
                path: format!("extern-unstamped-v1\0{}", stamp.path),
                ..stamp.clone()
            });
        if let (Some(cache), Some(key)) = (&self.cache, &memo_key)
            && let Ok(Some(hash)) = cache.get(key)
        {
            self.record_hit();
            return Some(hash);
        }
        let observed = ObservedFingerprint::from_path(&resolved).ok()?;
        #[cfg(test)]
        before_file_read(&resolved);
        let mut image = std::fs::read(&resolved).ok()?;
        self.record_miss(image.len() as i64);
        if blake3::hash(&image).to_hex().as_str() != recent.hash {
            return None;
        }
        let hash = crate::extern_digest::unstamped_digest(&mut image)?;
        if let Some(key) = memo_key
            && recent.fingerprint.as_ref() == Some(&observed.fingerprint)
        {
            self.pending_memo.borrow_mut().push((
                ObservedFingerprint {
                    fingerprint: key,
                    observed_ns: observed.observed_ns,
                },
                hash.clone(),
            ));
        }
        Some(hash)
    }

    fn hash_and_record(&self, path: &Path) -> Result<RecentHash> {
        let _trace = crate::phase_trace::phase("input_hash");
        let resolved = self.resolve_path(path)?;
        if let Some(recent) = self.hashed_under_another_spelling(&resolved) {
            return Ok(recent);
        }
        let path = resolved.as_path();
        let (hash, observed, stamp_of_the_read) = self.hash_inner(path, true)?;
        if let Some(observed) = &observed {
            self.guard_input(observed);
            // Only a stamp the bytes belong to may vouch for another
            // spelling, as only such a stamp gets a memo row.
            if stamp_of_the_read && let Some(plain) = plain_spelling(&resolved) {
                self.spellings
                    .borrow_mut()
                    .entry(plain)
                    .or_insert_with(|| (hash.clone(), observed.clone()));
            }
        }
        let recent = RecentHash {
            hash,
            fingerprint: observed.map(|observed| observed.fingerprint),
        };
        self.recent_hashes
            .borrow_mut()
            .insert(resolved, recent.clone());
        Ok(recent)
    }

    /// The hash this process already took of the file `resolved` names,
    /// under another spelling of it. On Windows one closure can name a file
    /// twice: a crate that embeds a folder with rust-embed, which includes
    /// the canonical `\\?\C:\…\assets\a.svg`, and also includes each file
    /// as `concat!(env!("CARGO_MANIFEST_DIR"), "/assets/a.svg")`, which gives
    /// `C:\…\pkg/assets/a.svg`. One that does so for 1,830 icons listed
    /// 3,666 sources and read each file twice per key. This spelling takes the first one's
    /// hash while the file keeps the settled stamp it had then, under its
    /// own path, and joins the too-new guard with it, so the checks after
    /// the compile stat it as they would have.
    fn hashed_under_another_spelling(&self, resolved: &Path) -> Option<RecentHash> {
        let plain = plain_spelling(resolved)?;
        let (hash, first) = self.spellings.borrow().get(&plain).cloned()?;
        let observed = ObservedFingerprint::from_path(resolved).ok()?;
        if !may_carry_over(&first, &observed.fingerprint, cfg!(windows)) {
            return None;
        }
        self.record_hit();
        self.guard_input(&observed);
        let recent = RecentHash {
            hash,
            fingerprint: Some(observed.fingerprint),
        };
        self.recent_hashes
            .borrow_mut()
            .insert(resolved.to_path_buf(), recent.clone());
        Some(recent)
    }

    /// Validate and hash a compiled resource from one open file. Whole-file
    /// memo rows carry no format proof, so these inputs are streamed on every
    /// key rather than accepting an archive renamed to `.res`.
    fn hash_windows_resource(&self, path: &Path) -> Result<String> {
        use std::io::Read as _;

        let _trace = crate::phase_trace::phase("input_hash");
        let resolved = self.resolve_path(path)?;
        let path = resolved.as_path();
        let before = ObservedFingerprint::from_path(path)?;
        self.note_too_new(&before.fingerprint);
        #[cfg(test)]
        before_file_read(path);
        let mut file = std::fs::File::open(path)?;
        // The standard null-resource header starts RC output. Its first 16
        // bytes are LLVM's WinResMagic; the remaining null fields are zero.
        const HEADER: [u8; 32] = [
            0, 0, 0, 0, 32, 0, 0, 0, 255, 255, 0, 0, 255, 255, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0,
        ];
        let mut prefix = [0; 32];
        file.read_exact(&mut prefix)
            .context("reading the compiled resource header")?;
        if prefix != HEADER {
            anyhow::bail!("linker input is not a supported compiled resource");
        }
        let mut digest = blake3::Hasher::new();
        digest.update(&prefix);
        digest.update_reader(file)?;
        let hash = digest.finalize().to_hex().to_string();
        self.record_miss(before.fingerprint.size);
        let (observed, _) = self.restat_after_read(path, before, true);
        self.guard_input(&observed);
        self.recent_hashes.borrow_mut().insert(
            resolved,
            RecentHash {
                hash: hash.clone(),
                fingerprint: Some(observed.fingerprint),
            },
        );
        Ok(hash)
    }

    /// Validate a closed manifest profile and hash the original bytes from
    /// one bounded read. A whole-file memo cannot establish XML admission.
    fn hash_windows_manifest(&self, path: &Path) -> Result<String> {
        use std::io::Read as _;

        let _trace = crate::phase_trace::phase("input_hash");
        let resolved = self.resolve_path(path)?;
        let path = resolved.as_path();
        let before = ObservedFingerprint::from_path(path)?;
        self.note_too_new(&before.fingerprint);
        #[cfg(test)]
        before_file_read(path);
        let file = std::fs::File::open(path)?;
        let mut bytes = Vec::new();
        file.take(crate::windows_manifest::MAX_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .context("reading the manifest")?;
        crate::windows_manifest::validate(&bytes)?;
        let hash = blake3::hash(&bytes).to_hex().to_string();
        self.record_miss(bytes.len() as i64);
        let (observed, _) = self.restat_after_read(path, before, true);
        self.guard_input(&observed);
        self.recent_hashes.borrow_mut().insert(
            resolved,
            RecentHash {
                hash: hash.clone(),
                fingerprint: Some(observed.fingerprint),
            },
        );
        Ok(hash)
    }

    /// A tool's memoized digest does not prove which merger the link will
    /// execute. Stream its original bytes and retain both read observations.
    fn hash_windows_manifest_tool(&self, path: &Path) -> Result<String> {
        let _trace = crate::phase_trace::phase("input_hash");
        let resolved = self.resolve_path(path)?;
        let path = resolved.as_path();
        let before = ObservedFingerprint::from_path(path)?;
        self.note_too_new(&before.fingerprint);
        #[cfg(test)]
        before_file_read(path);
        let file = std::fs::File::open(path)?;
        if !file.metadata()?.is_file() {
            anyhow::bail!("manifest merger is not a regular file");
        }
        let mut digest = blake3::Hasher::new();
        digest.update_reader(file)?;
        let hash = digest.finalize().to_hex().to_string();
        self.record_miss_count();
        self.record_miss_bytes(digest.count());
        let (observed, _) = self.restat_after_read(path, before, true);
        self.guard_input(&observed);
        self.recent_hashes.borrow_mut().insert(
            resolved,
            RecentHash {
                hash: hash.clone(),
                fingerprint: Some(observed.fingerprint),
            },
        );
        Ok(hash)
    }

    /// Called for the selector's exact NotFound observation, without a second
    /// candidate stat that could see a different directory entry.
    fn record_absent_tool_candidate(&self, path: &Path) -> Result<()> {
        let resolved = self.resolve_path(path)?;
        self.guard_absent_paths.borrow_mut().push(resolved);
        Ok(())
    }

    /// Directory identity supplements the selector's explicit absences.
    fn observe_windows_tool_directory(&self, directory: &Path) -> Result<()> {
        let resolved = self.resolve_path(directory)?;
        let mut directory = resolved.as_path();
        loop {
            match std::fs::metadata(directory) {
                Ok(metadata) if metadata.is_dir() => {
                    let identity = kache_fs::file_identity(directory)
                        .context("identifying manifest tool search directory")?;
                    anyhow::ensure!(
                        identity.ino != 0,
                        "manifest tool directory identity is unavailable"
                    );
                    let observed = ObservedFingerprint::from_path(directory)?;
                    self.note_too_new(&observed.fingerprint);
                    self.guard_input(&observed);
                    self.guard_tool_directories
                        .borrow_mut()
                        .push((directory.to_path_buf(), identity));
                    return Ok(());
                }
                Ok(_) => anyhow::bail!(
                    "manifest tool search path {} is not a directory",
                    directory.display()
                ),
                Err(error) => {
                    confirm_missing_tool_directory(error, || std::fs::symlink_metadata(directory))
                        .with_context(|| {
                            format!(
                                "observing manifest tool search directory {}",
                                directory.display()
                            )
                        })?;
                    directory = directory
                        .parent()
                        .context("manifest tool search directory has no existing ancestor")?;
                }
            }
        }
    }

    /// Hash a file that is not a key input, such as one a tree guard reads,
    /// through the persistent cache. It neither trips the too-new guard nor
    /// joins the inputs checked again after the compile: a file saved
    /// anywhere in the workspace while a unit builds must not keep that unit
    /// out of the store. Its memo row follows the same rules as a key
    /// input's: none for a stamp that had not settled when it was observed,
    /// or that moved while the file was read under the guard.
    pub(crate) fn hash_unkeyed(&self, path: &Path) -> Result<String> {
        let _trace = crate::phase_trace::phase("input_hash");
        self.hash_inner(path, false).map(|(hash, _, _)| hash)
    }

    /// Small tree-guard files share one memo lookup per root. The row must
    /// still match the content walk's fresh stat; misses keep the usual settle
    /// and read checks, without making a workspace file a key input.
    fn guard_file_hash_from_metadata(
        &self,
        path: &Path,
        metadata: &std::fs::Metadata,
        observed_ns: i64,
        memoised: &HashMap<FileFingerprint, String>,
    ) -> Result<String> {
        let resolved = self.resolve_path(path)?;
        let path = resolved.as_path();
        #[cfg(unix)]
        {
            if self.cache.is_none() || path.to_str().is_none() {
                return self.hash_unkeyed(path);
            }
            let observed = ObservedFingerprint {
                fingerprint: FileFingerprint {
                    path: path.to_string_lossy().into_owned(),
                    size: i64::try_from(metadata.len()).unwrap_or(i64::MAX),
                    mtime_ns: metadata_mtime_ns(metadata),
                    ctime_ns: metadata_ctime_ns(metadata),
                    inode: metadata_inode(metadata),
                    refs_id: None,
                },
                observed_ns,
            };
            self.guard_file_hash_observed(path, observed, memoised)
        }
        #[cfg(not(unix))]
        {
            let _ = (metadata, observed_ns, memoised);
            self.hash_unkeyed(path)
        }
    }

    #[cfg(test)]
    fn guard_file_hash(
        &self,
        path: &Path,
        memoised: &HashMap<FileFingerprint, String>,
    ) -> Result<String> {
        let resolved = self.resolve_path(path)?;
        let path = resolved.as_path();
        let observed_ns = wall_clock_ns();
        let metadata = std::fs::symlink_metadata(path)?;
        self.guard_file_hash_from_metadata(path, &metadata, observed_ns, memoised)
    }

    #[cfg(any(unix, test))]
    fn guard_file_hash_observed(
        &self,
        path: &Path,
        observed: ObservedFingerprint,
        memoised: &HashMap<FileFingerprint, String>,
    ) -> Result<String> {
        let resolved = self.resolve_path(path)?;
        let path = resolved.as_path();
        if !guard_file_memo_eligible(observed.fingerprint.size, observed.fingerprint.inode) {
            return self.hash_unkeyed(path);
        }
        let _trace = crate::phase_trace::phase("input_hash");
        if let Some(hash) = memoised.get(&observed.fingerprint) {
            self.record_hit();
            return Ok(hash.clone());
        }
        let hash = read_file_hash(path)?;
        self.record_miss(observed.fingerprint.size);
        // These rows also need a post-read check when key-input guarding is
        // unarmed; no workspace file joins that guard's bookkeeping.
        if FileFingerprint::from_path(path).is_ok_and(|after| after == observed.fingerprint) {
            self.pending_memo
                .borrow_mut()
                .push((observed, hash.clone()));
        }
        Ok(hash)
    }

    /// With `keyed`, the file is a key input and the too-new guard sees it.
    /// The hash of `path`, the stamp to report for it, and whether that
    /// stamp belongs to the bytes hashed: it came with the hash (memo or
    /// prefetch), or two stats around the read agreed, the rule a memo row
    /// is written under.
    fn hash_inner(
        &self,
        path: &Path,
        keyed: bool,
    ) -> Result<(String, Option<ObservedFingerprint>, bool)> {
        let resolved = self.resolve_path(path)?;
        let path = resolved.as_path();
        let Some(cache) = &self.cache else {
            // Read before any stat and before the bytes, so it is no later
            // than whichever stamp is returned.
            let observed_ns = wall_clock_ns();
            let observed = |fingerprint| ObservedFingerprint {
                fingerprint,
                observed_ns,
            };
            if !keyed || self.too_new.invocation_start_ns == 0 {
                let hash = hash_file(path)?;
                let after = FileFingerprint::from_path(path).ok().map(observed);
                return Ok((hash, after, false));
            }
            let Ok(before) = FileFingerprint::from_path(path).map(observed) else {
                // No stamp before the read: whatever follows it is too new.
                let hash = read_file_hash(path)?;
                let after = FileFingerprint::from_path(path).ok();
                if after.is_some() {
                    self.too_new.saw_too_new.set(true);
                }
                return Ok((hash, after.map(observed), false));
            };
            self.note_too_new(&before.fingerprint);
            let hash = read_file_hash(path)?;
            let (observed, unchanged) = self.restat_after_read(path, before, true);
            return Ok((hash, Some(observed), unchanged));
        };

        let observed = match ObservedFingerprint::from_path(path) {
            Ok(observed) => observed,
            Err(e) => {
                tracing::debug!(
                    "file hash cache metadata lookup failed for {}: {e}",
                    path.display()
                );
                return hash_file(path).map(|hash| (hash, None, false));
            }
        };
        let fingerprint = &observed.fingerprint;

        if keyed {
            self.note_too_new(fingerprint);
        }

        let memo_floor = if keyed {
            SOURCE_MEMO_MIN_BYTES
        } else {
            MIN_PERSISTED_HASH_BYTES
        };
        if fingerprint.size < memo_floor
            || !file_stamp_memo_eligible(fingerprint.inode, fingerprint.refs_id, cfg!(windows))
        {
            let hash = read_file_hash(path)?;
            self.record_miss(fingerprint.size);
            let (observed, unchanged) = self.restat_after_read(path, observed, keyed);
            return Ok((hash, Some(observed), unchanged));
        }

        // A hash from the daemon or the memo belongs to this stamp; no read
        // here can fall between the stat and the bytes.
        if let Some(prefetched) = self.prefetched.borrow().get(fingerprint) {
            if prefetched.cache_hit {
                self.record_hit();
            } else {
                self.record_miss_count();
                self.record_miss_bytes(prefetched.bytes_hashed);
            }
            return Ok((prefetched.hash.clone(), Some(observed), true));
        }

        match cache.get(fingerprint) {
            Ok(Some(hash)) => {
                self.record_hit();
                return Ok((hash, Some(observed), true));
            }
            Ok(None) => {}
            Err(e) => {
                tracing::debug!("file hash cache lookup failed for {}: {e}", path.display());
            }
        }

        let hash = read_file_hash(path)?;
        self.record_miss(fingerprint.size);
        let (observed, unchanged) = self.restat_after_read(path, observed, keyed);
        if unchanged {
            self.pending_memo
                .borrow_mut()
                .push((observed.clone(), hash.clone()));
        }
        Ok((hash, Some(observed), unchanged))
    }

    /// Stat `path` again after reading the bytes `before` was taken for, when
    /// the guard is armed. A write between the two stats means the bytes may
    /// belong to neither stamp. A key input (`keyed`) then counts as too new,
    /// and `before`, which no longer matches the file, stays among the
    /// guarded inputs so that no later check can excuse it; any other file
    /// only loses its memo row. Returns the fingerprint to report for the
    /// read, the later one when they differ (still observed when `before`
    /// was), and whether they agreed.
    fn restat_after_read(
        &self,
        path: &Path,
        before: ObservedFingerprint,
        keyed: bool,
    ) -> (ObservedFingerprint, bool) {
        if self.too_new.invocation_start_ns == 0 {
            return (before, true);
        }
        match FileFingerprint::from_path(path) {
            Ok(after) if after == before.fingerprint => (before, true),
            Ok(after) => {
                if keyed {
                    self.too_new.saw_too_new.set(true);
                    self.guard_input(&before);
                }
                let observed_ns = before.observed_ns;
                (
                    ObservedFingerprint {
                        fingerprint: after,
                        observed_ns,
                    },
                    false,
                )
            }
            // Gone since the read: `before` fails any later check.
            Err(_) => {
                if keyed {
                    self.too_new.saw_too_new.set(true);
                }
                (before, false)
            }
        }
    }

    /// Classify how this source uses `var` (see [`source_env_dep_use`]).
    /// Decisions are keyed by the already-computed content hash, so warm key
    /// construction can reuse them without opening the source again (#557).
    fn env_dep_use(&self, path: &Path, var: &str) -> Result<SourceEnvDepUse> {
        let path = self.resolve_path(path)?;
        let recent = self.recent_hashes.borrow().get(&path).cloned();
        let recent = match recent {
            Some(recent) => recent,
            None => self.hash_and_record(&path)?,
        };
        if let Some(mut expected) = recent.fingerprint {
            let current = FileFingerprint::from_path(&path)
                .with_context(|| format!("revalidating {} before env-use scan", path.display()))?;
            // The map compares paths by component, so one entry can serve two
            // spellings of a file (`src\decode\x.rs` as a module and
            // `src\decode/x.rs` from `include_str!` on Windows), and it keeps
            // the spelling hashed last. Only the stamp says whether the file
            // changed.
            expected.path.clone_from(&current.path);
            if current != expected {
                anyhow::bail!(
                    "source {} changed between content hashing and env-use scan",
                    path.display()
                );
            }
            return self.env_dep_use_for_hash(&path, var, &recent.hash);
        }

        // Without a trustworthy fingerprint, bypass memo lookup. The scan
        // still verifies the content hash before recording a reusable result.
        self.scan_env_dep_use(&path, var, &recent.hash)
    }

    fn env_dep_use_for_hash(
        &self,
        path: &Path,
        var: &str,
        content_hash: &str,
    ) -> Result<SourceEnvDepUse> {
        let key = (content_hash.to_string(), var.to_string());
        if let Some(result) = self.env_dep_uses.borrow().get(&key) {
            return Ok(*result);
        }

        // Rows written by another scanner version are invisible, so a scanner
        // fix reclassifies files that did not change.
        if let Some(cache) = &self.cache {
            match cache.get_source_env_dep_use(content_hash, var, SOURCE_ENV_DEP_SCANNER_VERSION) {
                Ok(Some(code)) => {
                    if let Some(result) = SourceEnvDepUse::from_memo_code(code) {
                        self.env_dep_uses.borrow_mut().insert(key, result);
                        return Ok(result);
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::debug!("env-use cache lookup failed: {error}");
                }
            }
        }

        self.scan_env_dep_use(path, var, content_hash)
    }

    fn scan_env_dep_use(
        &self,
        path: &Path,
        var: &str,
        content_hash: &str,
    ) -> Result<SourceEnvDepUse> {
        let resolved = self.resolve_path(path)?;
        let path = resolved.as_path();
        let key = (content_hash.to_string(), var.to_string());
        let bytes = std::fs::read(path)
            .with_context(|| format!("reading {} for env-use scan", path.display()))?;
        let observed_hash = blake3::hash(&bytes).to_hex().to_string();
        if observed_hash != content_hash {
            anyhow::bail!(
                "source {} changed between content hashing and env-use scan",
                path.display()
            );
        }

        // A proc macro can decode tracked binary text into Rust. Preserve its
        // runtime/binding vetoes without allocating the whole lossy string.
        // rustc cannot read it directly as Rust, so it supplies no include proof.
        let result = match std::str::from_utf8(&bytes) {
            Ok(source) => source_env_dep_use(source, var),
            Err(_) => match source_env_dep_use_bytes(&bytes, var) {
                SourceEnvDepUse::IncludeLocator => SourceEnvDepUse::Unused,
                SourceEnvDepUse::ConcatPrefix { .. } => SourceEnvDepUse::ConcatPrefix {
                    include_locator: false,
                },
                SourceEnvDepUse::ConcatBinding { .. } => SourceEnvDepUse::ConcatBinding {
                    include_locator: false,
                },
                result => result,
            },
        };
        if let Some(cache) = &self.cache
            && let Err(error) = cache.put_source_env_dep_use(
                content_hash,
                var,
                SOURCE_ENV_DEP_SCANNER_VERSION,
                result.memo_code(),
            )
        {
            tracing::debug!("env-use cache update failed: {error}");
        }
        self.env_dep_uses.borrow_mut().insert(key, result);
        Ok(result)
    }

    /// Hash a linked `-l static=` archive for the cache key. Clean GNU/BSD
    /// archives use a structural digest that retains exact member identity.
    /// Other non-thin inputs use a path-bound fallback; thin archives error so
    /// the wrapper passes through without caching. The too-new guard (#324) is
    /// applied either way, and every scheme is domain-tagged.
    /// Scoped to `static=` (this method) on purpose — `.rlib`s are also `ar`
    /// archives but are hashed whole via [`Self::hash`].
    /// This is the strict [`StaticLibUse::Linked`] reading; rlib bundling
    /// goes through [`Self::hash_static_lib_for`].
    pub fn hash_static_lib(&self, path: &Path) -> Result<String> {
        self.hash_static_lib_for(path, StaticLibUse::Linked)
    }

    /// [`Self::hash_static_lib`] for a known [`StaticLibUse`].
    pub fn hash_static_lib_for(&self, path: &Path, usage: StaticLibUse) -> Result<String> {
        let resolved = self.resolve_path(path)?;
        let path = resolved.as_path();
        // Without a persistent cache (daemonless / tests), compute directly —
        // still honoring the too-new guard.
        let Some(cache) = &self.cache else {
            if let Ok(fingerprint) = FileFingerprint::from_path(path) {
                self.note_too_new(&fingerprint);
            }
            return compute_static_lib_hash_for(path, usage, &self.invocation_env);
        };
        let ObservedFingerprint {
            fingerprint,
            observed_ns,
        } = match ObservedFingerprint::from_path(path) {
            Ok(observed) => observed,
            Err(e) => {
                tracing::debug!(
                    "static-lib hash metadata lookup failed for {}: {e}",
                    path.display()
                );
                return compute_static_lib_hash_for(path, usage, &self.invocation_env);
            }
        };
        self.note_too_new(&fingerprint);

        // Small libs skip the persistent cache (the floor `hash` keeps off
        // Windows); the archive read is cheap and not worth a row.
        let size = fingerprint.size;
        if size < MIN_PERSISTED_HASH_BYTES
            || !file_stamp_memo_eligible(fingerprint.inode, fingerprint.refs_id, cfg!(windows))
        {
            let hash = compute_static_lib_hash_for(path, usage, &self.invocation_env)?;
            self.record_miss(size);
            return Ok(hash);
        }

        // Cache under a SCHEME-NAMESPACED key so a static-lib digest never shares
        // a row with a whole-file hash of the same path (they mean different
        // things — `hash` stores plain blake3, this stores a structural or
        // path-bound archive digest). This restores the warm-build fast path the whole-file
        // hasher had: an unchanged large `static=` archive (e.g. rocksdb) is not
        // re-read on every incremental build. `v8`-`v10`: v1/v2 rows used older
        // identity definitions, v3 predates the fail-closed ELF gate, v4
        // predates the GCC Mach-O LTO gate, v5 predates admitting
        // DWARF-bearing Mach-O members, and v6 predates accepting the blank
        // `//` header GNU `ar` writes (a v5 or v6 row would keep serving the
        // path-bound digest of an unchanged archive). v7 predates accepting
        // ELF members in BSD archives, v8 predates keying a linked MSVC
        // library by its content, and v9 predates reading import libraries.
        // None may be served
        // after the final archive hardening. Each use gets its own rows
        // because one archive can hash differently for each.
        let key = FileFingerprint {
            path: format!("{}\0{}", usage.memo_namespace(), fingerprint.path),
            size: fingerprint.size,
            mtime_ns: fingerprint.mtime_ns,
            ctime_ns: fingerprint.ctime_ns,
            inode: fingerprint.inode,
            refs_id: fingerprint.refs_id,
        };
        match cache.get(&key) {
            Ok(Some(hash)) => {
                self.record_hit();
                return Ok(hash);
            }
            Ok(None) => {}
            Err(e) => tracing::debug!("static-lib hash cache lookup failed: {e}"),
        }
        let hash = compute_static_lib_hash_for(path, usage, &self.invocation_env)?;
        self.record_miss(size);
        self.pending_memo.borrow_mut().push((
            ObservedFingerprint {
                fingerprint: key,
                observed_ns,
            },
            hash.clone(),
        ));
        Ok(hash)
    }

    /// Memoised hashes for many stamps in one lookup, keyed by path. Nothing
    /// memoised, or no index, reads as an empty map: every file is hashed.
    fn memoised_hashes<'a>(
        &self,
        stamps: impl Iterator<Item = &'a FileFingerprint>,
    ) -> HashMap<String, String> {
        let Some(cache) = &self.cache else {
            return HashMap::new();
        };
        let stamps: Vec<&FileFingerprint> = stamps.collect();
        cache.get_many(&stamps).unwrap_or_else(|error| {
            tracing::debug!("file hash memo batch lookup failed: {error}");
            HashMap::new()
        })
    }

    /// A header's content hash, from the daemon's prefetch or the memo when
    /// either has this exact stamp, else read and queued for the memo.
    ///
    /// Unlike [`hash`](Self::hash), small files are memoised too: a header
    /// is read by every unit that includes it, so the lookup is paid back
    /// many times. [`flush_memo`](Self::flush_memo) still holds back any file
    /// changed too recently, when `observed`, to trust its stamp. The
    /// bookkeeping matches `hash`, so the too-new guard and later
    /// revalidation see these files.
    fn header_hash(
        &self,
        path: &Path,
        observed: &ObservedFingerprint,
        memoised: &HashMap<String, String>,
    ) -> Result<String> {
        let resolved = self.resolve_path(path)?;
        let path = resolved.as_path();
        if self.cache.is_none()
            || !file_stamp_memo_eligible(
                observed.fingerprint.inode,
                observed.fingerprint.refs_id,
                cfg!(windows),
            )
        {
            return self.hash(path);
        }
        let fingerprint = &observed.fingerprint;
        let prefetched = self.prefetched.borrow().get(fingerprint).map(|prefetched| {
            (
                prefetched.hash.clone(),
                prefetched.cache_hit,
                prefetched.bytes_hashed,
            )
        });
        let (hash, reported) = if let Some((hash, cache_hit, bytes_hashed)) = prefetched {
            if cache_hit {
                self.record_hit();
            } else {
                self.record_miss_count();
                self.record_miss_bytes(bytes_hashed);
            }
            (hash, observed.clone())
        } else if let Some(hash) = memoised.get(&fingerprint.path) {
            self.record_hit();
            (hash.clone(), observed.clone())
        } else {
            let hash = read_file_hash(path)?;
            self.record_miss(fingerprint.size);
            let (reported, unchanged) = self.restat_after_read(path, observed.clone(), true);
            if unchanged {
                self.pending_memo
                    .borrow_mut()
                    .push((observed.clone(), hash.clone()));
            }
            (hash, reported)
        };
        self.guard_input(&reported);
        self.recent_hashes.borrow_mut().insert(
            resolved.clone(),
            RecentHash {
                hash: hash.clone(),
                fingerprint: Some(reported.fingerprint),
            },
        );
        Ok(hash)
    }

    fn record_hit(&self) {
        self.stats.cache_hits.set(self.stats.cache_hits.get() + 1);
    }

    fn record_miss(&self, size: i64) {
        self.record_miss_count();
        if let Ok(size) = u64::try_from(size) {
            self.record_miss_bytes(size);
        }
    }

    fn record_miss_count(&self) {
        self.stats
            .cache_misses
            .set(self.stats.cache_misses.get() + 1);
    }

    fn record_miss_bytes(&self, bytes: u64) {
        self.stats
            .bytes_hashed
            .set(self.stats.bytes_hashed.get().saturating_add(bytes));
    }
}

/// `-C extra-filename=` in either spelling. rustc normalises `-` and `_` in
/// codegen option names at parse time, so `-C extra_filename=` is the same
/// option and must be dropped from the pre-pass just the same.
fn is_extra_filename_option(value: &str) -> bool {
    value.starts_with("extra-filename=") || value.starts_with("extra_filename=")
}

/// Build the argv for the dep-info pre-pass from the original rustc argv.
///
/// The pre-pass reuses everything that shapes the source closure (features,
/// cfgs, edition, target, `--extern`, codegen opts) and replaces only the
/// output configuration: `--emit dep-info -o <dep_file>`. Dropped on the way:
///
/// - `--emit` / `--out-dir` / `-o`, superseded by the pre-pass's own pair.
///   The joined spellings go too: `-oFILE` (which rustc accepts), a joined
///   `--out-dir=DIR`, and single-dash `-out-dir`, which rustc parses as `-o`
///   plus junk ("option `-o` has no space between flag name and value"). A
///   leftover joins the pre-pass's own `-o` and rustc rejects the pair with
///   "Option 'o' given more than once", exit 1 — a permanent passthrough for
///   every invocation using that spelling (kunobi-ninja/kache#896). The value
///   is inline, so unlike bare `-o` no following argument is consumed, and
///   the match is case-sensitive: `-O` (opt-level) is kept.
/// - `-C extra-filename`, which names output artifacts the pre-pass never
///   produces. rustc warns "ignoring -C extra-filename flag due to -o flag"
///   whenever both are present, and because that warning is emitted while the
///   session is built it lands *first* on stderr — ahead of any real
///   diagnostic. That made a failing pre-pass look like the flag combination
///   was the cause (kunobi-ninja/kache#896). `--out-dir` is the only other flag
///   rustc reports as ignored due to `-o`, and it is already dropped here.
/// - the source file, re-added as the leading positional argument.
/// - `-C incremental`, via the same canonical filter the real compilation path
///   uses.
fn dep_info_pass_args(source_file: &Path, rustc_args: &[String], dep_file: &Path) -> Vec<String> {
    let mut dep_args = closure_shaping_args(source_file, rustc_args);
    dep_args.push("--emit".to_string());
    dep_args.push("dep-info".to_string());
    dep_args.push("-o".to_string());
    dep_args.push(dep_file.to_string_lossy().into_owned());
    dep_args
}

/// The arguments that decide WHICH files rustc reads, with everything that
/// only decides where its output goes removed.
///
/// Shared by the pre-pass argv and the prediction identity, so the two can
/// never disagree about what shapes a closure. Two invocations of one crate
/// that differ only in `-C extra-filename` read the same files, and dropping
/// it is what lets them share a record.
fn closure_shaping_args(source_file: &Path, rustc_args: &[String]) -> Vec<String> {
    let source_str = source_file.to_string_lossy();
    let rustc_args = crate::compile::strip_incremental_flags(rustc_args);
    let mut dep_args = vec![source_str.to_string()];

    let mut remaining = rustc_args.iter().peekable();
    while let Some(arg) = remaining.next() {
        match arg.as_str() {
            "--emit" | "--out-dir" | "-o" => {
                remaining.next(); // drop the flag's value too
            }
            // Two-arg codegen form: `-C extra-filename=<hash>`.
            "-C" | "--codegen"
                if remaining
                    .peek()
                    .is_some_and(|value| is_extra_filename_option(value)) =>
            {
                remaining.next();
            }
            _ if arg.starts_with("--emit=") || arg.starts_with("--out-dir=") => {}
            // Joined output form: `-oFILE`. Value is inline — consume nothing
            // further. (Exact `-o` is handled above, with its value.)
            _ if arg.starts_with("-o") => {}
            // Joined codegen forms: `-Cextra-filename=…`, `--codegen=extra-filename=…`.
            _ if arg
                .strip_prefix("-C")
                .or_else(|| arg.strip_prefix("--codegen="))
                .is_some_and(is_extra_filename_option) => {}
            // Skip the source file — already added as the first positional arg.
            _ if arg.as_str() == source_str.as_ref() => {}
            _ => dep_args.push((*arg).clone()),
        }
    }

    dep_args
}

/// Pick the stderr line that explains why the dep-info pre-pass failed.
///
/// rustc writes diagnostics in the order it produces them, so session-level
/// warnings precede the error that actually aborted the run. Reporting
/// `stderr.lines().next()` therefore blames whichever warning happened to come
/// first: in kunobi-ninja/kache#896 the stated reason a pre-pass exited 1 was
/// "ignoring -C extra-filename flag due to -o flag", a warning that on every
/// rustc from 1.97 to 1.98 leaves the exit status at 0. The real error was
/// never printed, and the crate stayed a passthrough with no way to diagnose
/// it.
///
/// Prefer the first error-level line in either `--error-format=json` or human
/// form, and fall back to the first non-empty line when nothing looks like an
/// error (`rustc` can die on a signal, or a wrapper can fail before rustc runs).
///
/// A compiler panic is the exception. rustc prints the panic first, then a
/// generic "error: the compiler unexpectedly panicked" banner, and only the
/// panic's message says what went wrong, so that message wins.
pub(crate) fn first_rustc_error_line(stderr: &str) -> Option<&str> {
    let mut fallback = None;
    let mut lines = stderr.lines();
    while let Some(line) = lines.next() {
        if line.trim().is_empty() {
            continue;
        }
        if is_panic_header(line)
            && let Some(message) = lines.clone().find(|next| !next.trim().is_empty())
        {
            return Some(message);
        }
        // JSON: `{"$message_type":"diagnostic",…,"level":"error",…}`.
        // Human: `error: …` or `error[E0433]: …` at column 0 — indented lines
        // are snippet/note continuations, never the diagnostic header.
        if line.contains(r#""level":"error""#)
            || line.starts_with("error:")
            || line.starts_with("error[")
        {
            return Some(line);
        }
        fallback.get_or_insert(line);
    }
    fallback
}

/// `thread 'rustc' panicked at compiler/…/source_map.rs:221:14:`, the line
/// before a panic's message. Newer toolchains add the thread id after the name.
fn is_panic_header(line: &str) -> bool {
    line.starts_with("thread '") && line.contains(" panicked at ")
}

/// Run `rustc --emit=dep-info` as a pre-pass to discover source files and env deps.
///
/// This is the I/O layer — it invokes rustc and reads the output file. Building
/// the pre-pass argv is delegated to `dep_info_pass_args()`, and parsing to
/// `parse_dep_info()` / `parse_env_dep_info()` (all pure functions).
///
/// Returns `Err` on any failure (rustc non-zero exit, missing/unreadable dep
/// file, etc.). The caller MUST treat that as non-cacheable: `compute_cache_key`
/// propagates the error so the wrapper passes through to the real compiler and
/// never stores an entry keyed off an incomplete input set (kunobi-ninja/kache#323).
#[cfg(test)]
pub fn run_dep_info_pass(
    rustc: &Path,
    inner_rustc: Option<&Path>,
    source_file: &Path,
    rustc_args: &[String],
    use_response_file: bool,
) -> Result<DepInfo> {
    run_dep_info_pass_for(
        rustc,
        inner_rustc,
        source_file,
        rustc_args,
        use_response_file,
        &InvocationEnv::capture(),
    )
}

pub(crate) fn run_dep_info_pass_for(
    rustc: &Path,
    inner_rustc: Option<&Path>,
    source_file: &Path,
    rustc_args: &[String],
    use_response_file: bool,
    env: &InvocationEnv,
) -> Result<DepInfo> {
    let temp_root = env
        .resolve(env.temp_dir())
        .context("temporary directory requires the invocation working directory")?;
    let temp_dir = tempfile::Builder::new()
        .prefix("kache-depinfo")
        .tempdir_in(&temp_root)
        .context("creating temp dir for dep-info")?;
    let dep_file = temp_dir.path().join("deps.d");

    let mut cmd = env.command(rustc)?;
    if let Some(inner_rustc) = inner_rustc {
        cmd.arg(inner_rustc);
    }

    let dep_args = dep_info_pass_args(source_file, rustc_args, &dep_file);

    let use_response_file = crate::compile::command_needs_response_file(
        use_response_file,
        &cmd,
        dep_args.iter().map(std::string::String::as_str),
    );
    let response_file = if use_response_file {
        let response = crate::compile::RustcResponseFile::new_in(
            &temp_root,
            dep_args.iter().map(std::string::String::as_str),
        )?;
        cmd.arg(response.argument());
        Some(response)
    } else {
        cmd.args(&dep_args);
        None
    };

    tracing::trace!("dep-info pre-pass: {} arguments", dep_args.len());

    let spawned = std::time::Instant::now();
    let output = cmd
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .invocation_capture_with_io(kache_protocol::execution::process::Stdio::STDERR)
        .context("running rustc --emit=dep-info")?;
    // One extra rustc start per invocation, hit or miss. Counted and timed so
    // the event log can show what removing it would buy (`dep_info_runs`,
    // `dep_info_ms`); it stays inside `key_ms` too.
    crate::opcounts::record_dep_info_run(spawned.elapsed());
    drop(response_file);

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        // Do NOT fall back to a crate-root-only DepInfo: that under-specifies the
        // input set, so a later build whose transitive sources changed would hit
        // this key and restore a stale artifact (kunobi-ninja/kache#323). Fail
        // instead — the caller treats the invocation as non-cacheable and passes
        // through to the real compiler (which, for a genuinely broken crate, also
        // fails, so no real hit was being served anyway).
        anyhow::bail!(
            "dep-info pre-pass failed (exit {}): {}",
            output.status.code().unwrap_or(-1),
            first_rustc_error_line(&stderr).unwrap_or("(no output)")
        );
    }

    let dep_content = read_dep_info_file(&dep_file)?;

    let mut source_files = parse_dep_info(&dep_content);
    if source_files.is_empty() {
        source_files.push(source_file.to_path_buf());
    }
    let env_deps = parse_env_dep_info(&dep_content);

    tracing::trace!(
        "dep-info found {} source files, {} env deps for {}",
        source_files.len(),
        env_deps.len(),
        source_file.display()
    );

    Ok(DepInfo {
        source_files,
        env_deps,
    })
}

/// Read a dep-info file rustc just wrote.
///
/// Split out of [`run_dep_info_pass`] so the encoding failure gets its own
/// diagnosis: a non-UTF8 filename or env value in the source closure lands
/// verbatim in this file, and `read_to_string` would refuse it with only
/// "stream did not contain valid UTF-8" — no hint which input set stayed
/// uncached. Fail closed with the cause named, never lossy: a lossy path
/// would hash a filename that exists nowhere on disk.
fn read_dep_info_file(dep_file: &Path) -> Result<String> {
    let bytes = std::fs::read(dep_file).context("reading dep-info output")?;
    String::from_utf8(bytes).context("dep-info output is not valid UTF-8")
}

/// Parse a Makefile-style dep-info file to extract source file paths.
///
/// Format: `target: dep1 dep2 dep3`
/// Handles `\ ` escaped spaces in paths. Returns sorted paths.
pub(crate) fn parse_dep_info(dep_info: &str) -> Vec<std::path::PathBuf> {
    let line = match dep_info.lines().next() {
        Some(l) => l,
        None => return vec![],
    };

    let pos = match line.find(": ") {
        Some(p) => p,
        None => return vec![],
    };

    let mut deps = Vec::new();
    let mut current = String::new();
    let mut chars = line[pos + 2..].chars().peekable();

    loop {
        match chars.next() {
            Some('\\') if chars.peek() == Some(&' ') => {
                current.push(' ');
                chars.next();
            }
            Some('\\') => current.push('\\'),
            Some(' ') => {
                if !current.is_empty() {
                    deps.push(std::path::PathBuf::from(&current));
                    current.clear();
                }
            }
            Some(c) => current.push(c),
            None => {
                if !current.is_empty() {
                    deps.push(std::path::PathBuf::from(&current));
                }
                break;
            }
        }
    }

    deps.sort();
    deps
}

/// Parse `# env-dep:VAR=VALUE` lines from rustc's dep-info output.
///
/// Returns RAW values — does NOT path-normalize them. Normalization
/// is the consumer's call: `compute_cache_key` runs each value through
/// either `PathNormalizer::normalize` (safe-to-share crates, e.g.
/// serde-style `include!()` use of OUT_DIR) or keeps it absolute
/// (env!()-as-value pattern; see `path_is_only_used_for_includes`). Doing the
/// substitution here would erase the information `compute_cache_key`
/// needs to make that distinction.
pub(crate) fn parse_env_dep_info(dep_info: &str) -> Vec<(String, Option<String>)> {
    let mut env_deps = Vec::new();
    for line in dep_info.lines() {
        if let Some(env_dep) = line.strip_prefix("# env-dep:") {
            if let Some((var, val)) = env_dep.split_once('=') {
                env_deps.push((var.to_string(), Some(unescape_env_dep_value(val))));
            } else {
                env_deps.push((env_dep.to_string(), None));
            }
        }
    }
    env_deps.sort_by(|(a, _), (b, _)| a.cmp(b));
    env_deps
}

/// Reverse rustc's `# env-dep:` value escaping.
///
/// rustc writes env-dep values through `escape_dep_env`, which emits
/// `\` as `\\`, newline as `\n`, and carriage return as `\r` so the
/// value stays on one line. Without undoing it, a Windows path arrives
/// doubled (`C:\\foo\\bar`); the cache-key path normalizer's rules use
/// single backslashes, so the value never matched and `OUT_DIR` leaked
/// its absolute path into the key — defeating cross-path cache hits on
/// Windows (kunobi-ninja/kache#201). On Unix, paths rarely contain
/// backslashes, so this was latent.
pub(crate) fn unescape_env_dep_value(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('\\') => out.push('\\'),
            // Unknown escape: keep both bytes so the value round-trips
            // rather than silently dropping the backslash.
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    out
}

#[cfg(test)]
mod invocation_key_scope_tests {
    use super::*;

    fn fresh() -> bool {
        !DEFER_DISCOVERY.with(Cell::get)
            && !COMPILE_WHILE_KEYING.with(Cell::get)
            && !dep_info_provided()
            && remote_row("fixture").is_none()
    }

    fn install(name: &str, defer: bool, while_keying: bool) {
        set_defer_discovery(defer);
        set_compile_while_keying(while_keying);
        provide_dep_info(
            DepInfo {
                source_files: vec![PathBuf::from(format!("{name}.rs"))],
                env_deps: vec![("CLIENT".to_string(), Some(name.to_string()))],
            },
            Some(TreeGuard {
                digest: name.to_string(),
                walks: Vec::new(),
            }),
        );
        let name = name.to_string();
        set_remote_rows(Some(Box::new(move |identity| {
            (identity == "fixture").then(|| {
                crate::prediction_share::SharedPrediction::Portable(PortablePrediction {
                    schema: PORTABLE_PREDICTION_SCHEMA,
                    sources: vec![Portable::Literal(format!("{name}.rs"))],
                    env_deps: Vec::new(),
                    tree: name.clone(),
                })
            })
        })));
    }

    fn consume(name: &str, defer: bool, while_keying: bool) {
        assert_eq!(DEFER_DISCOVERY.with(Cell::get), defer);
        assert_eq!(COMPILE_WHILE_KEYING.with(Cell::get), while_keying);
        assert_eq!(remote_portable_row("fixture").unwrap().tree, name);
        let mut outputs = KeyOutputs::default();
        let dep_info = resolve_key_inputs(
            &RustcArgs::default(),
            &FileHasher::new_for(&InvocationEnv::default()),
            "fixture",
            &KeyEnv::default(),
            &mut outputs,
        )
        .unwrap()
        .unwrap();
        assert_eq!(dep_info.source_files, [PathBuf::from(format!("{name}.rs"))]);
        assert_eq!(
            dep_info.env_deps,
            [("CLIENT".to_string(), Some(name.to_string()))]
        );
        assert_eq!(outputs.tree_guard.unwrap().digest, name);
        assert!(
            !dep_info_provided(),
            "the current closure was consumed once"
        );
    }

    #[test]
    fn nested_key_scopes_restore_the_parent_closure_flags_and_remote() {
        let _parent = InvocationKeyScope::enter();
        install("parent", true, false);
        {
            let _child = InvocationKeyScope::enter();
            assert!(fresh());
            install("child", false, true);
            consume("child", false, true);
            install("unconsumed-child", true, true);
        }
        consume("parent", true, false);
    }

    #[test]
    fn a_panicking_request_restores_the_parent_key_state() {
        let _parent = InvocationKeyScope::enter();
        install("parent", true, true);
        let result = std::panic::catch_unwind(|| -> () {
            let _request = InvocationKeyScope::enter();
            assert!(fresh());
            install("panicking-client", false, false);
            panic!("fixture request failed");
        });
        let panic = result.expect_err("the fixture must unwind through its request scope");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"fixture request failed")
        );
        consume("parent", true, true);
    }

    #[test]
    fn concurrent_reused_workers_discard_each_requests_pending_key_state() {
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let workers: Vec<_> = ["first", "second"]
            .into_iter()
            .map(|worker| {
                let barrier = std::sync::Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let _worker = InvocationKeyScope::enter();
                    for request in 0..3 {
                        let scope = InvocationKeyScope::enter();
                        let starts_fresh = fresh();
                        let name = format!("{worker}-{request}");
                        install(&name, request != 1, request == 1);
                        if request == 0 {
                            barrier.wait();
                        }
                        assert!(starts_fresh);
                        consume(&name, request != 1, request == 1);
                        install(&format!("leftover-{name}"), true, true);
                        drop(scope);
                        assert!(fresh());
                    }
                })
            })
            .collect();
        for worker in workers {
            worker.join().unwrap();
        }
    }

    #[test]
    fn explicit_hashers_keep_the_supplied_client_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let env = InvocationEnv::from_parts(
            [("CLIENT", "fixture")],
            Some(dir.path().to_path_buf()),
            None,
            dir.path().to_path_buf(),
        );
        std::fs::write(dir.path().join("input.rs"), "client bytes").unwrap();
        let hash = blake3::hash(b"client bytes").to_hex().to_string();
        let local = FileHasher::new_for(&env);
        assert_eq!(local.invocation_env.var("CLIENT").unwrap(), "fixture");
        assert_eq!(local.hash(Path::new("input.rs")).unwrap(), hash);
        let cache = FileHashCache::open(&dir.path().join("index.db")).unwrap();
        let persistent = FileHasher::from_cache_for(cache, &env);
        assert_eq!(persistent.invocation_env.cwd(), Some(dir.path()));
        assert_eq!(persistent.invocation_env.var("CLIENT").unwrap(), "fixture");
        assert_eq!(persistent.hash(Path::new("input.rs")).unwrap(), hash);
    }
}

#[cfg(all(test, unix))]
mod invocation_core_tests {
    use super::*;

    #[test]
    fn hashing_relative_inputs_without_request_cwd_fails_closed() {
        let env = InvocationEnv::from_parts(
            Vec::<(std::ffi::OsString, std::ffi::OsString)>::new(),
            None,
            None,
            PathBuf::from("/tmp"),
        );
        let hasher = FileHasher::new().with_invocation_env(&env);
        assert!(hasher.hash(Path::new("Cargo.toml")).is_err());
        assert!(hasher.hash_static_lib(Path::new("Cargo.toml")).is_err());
    }

    #[test]
    fn concurrent_snapshots_keep_keys_predictions_hashes_and_depinfo_separate() {
        let root = tempfile::tempdir().unwrap();
        let root_path = root.path().canonicalize().unwrap();
        let mut workers = Vec::new();
        for (name, normalize, contents) in [
            ("first", "on", "first source"),
            ("second", "off", "second source"),
        ] {
            let cwd = root_path.join(name);
            for directory in ["bin", "src", "tmp", "generated"] {
                std::fs::create_dir_all(cwd.join(directory)).unwrap();
            }
            std::fs::write(cwd.join("src/lib.rs"), contents).unwrap();
            std::fs::write(cwd.join("generated/value"), contents).unwrap();
            kache_fs::testutil::write_executable(
                &cwd.join("bin/rustc"),
                "#!/bin/sh\nif [ \"$1\" = --version ]; then printf 'rustc fixture\\ncommit-hash: fixture\\nhost: x86_64-unknown-linux-gnu\\n'; exit 0; fi\ncase \"$1\" in @*) response=${1#@}; set --; while IFS= read -r arg; do set -- \"$@\" \"$arg\"; done < \"$response\" ;; esac\nprevious=\noutput=\nfor arg do if [ \"$previous\" = -o ]; then output=$arg; break; fi; previous=$arg; done\n[ -n \"$output\" ] || exit 1\nprintf 'artifact: ./src/lib.rs\\n# env-dep:SNAPSHOT_TOKEN=%s\\n' \"$SNAPSHOT_TOKEN\" > \"$output\"\nprintf '%s\\n%s\\n' \"$PWD\" \"$output\" >> probe.log\n",
            );
            let env = InvocationEnv::from_parts(
                [
                    ("PATH", std::ffi::OsString::from("bin")),
                    ("KACHE_CACHE_DIR", root_path.join("cache").into_os_string()),
                    ("CARGO_MANIFEST_DIR", cwd.clone().into_os_string()),
                    ("KACHE_RUSTC_PATH_NORMALIZE", normalize.into()),
                    ("SNAPSHOT_TOKEN", name.into()),
                ],
                Some(cwd.clone()),
                None,
                cwd.join("tmp"),
            );
            workers.push(std::thread::spawn(move || {
                let argv = [
                    "rustc",
                    "--crate-name",
                    "fixture",
                    "--crate-type=lib",
                    "--emit=metadata",
                    "--out-dir",
                    "target/debug/deps",
                    "./src/lib.rs",
                ]
                .map(String::from);
                let parsed = RustcArgs::parse_for(&argv, &env).unwrap();
                let hasher = FileHasher::new().with_invocation_env(&env);
                let digest = hasher.hash(Path::new("./src/lib.rs")).unwrap();
                assert_eq!(
                    digest,
                    blake3::hash(contents.as_bytes()).to_hex().to_string()
                );
                assert_eq!(
                    parsed.source_file.as_deref(),
                    Some(Path::new("./src/lib.rs"))
                );
                assert_eq!(
                    rustc_shared_prediction_identity(&parsed),
                    None,
                    "a relative target spelling is ineligible"
                );
                let prediction = rustc_prediction_identity(&parsed).unwrap();
                let normalizer =
                    PathNormalizer::from_invocation(parsed.path_normalization_root(), &env);
                let (key, outputs) = compute_cache_key_with_outputs(
                    &parsed,
                    &hasher,
                    &normalizer,
                    &KeyEnv::from_invocation(&env),
                );
                let key = key.unwrap();
                let dep_info = outputs.dep_info.unwrap();
                assert_eq!(dep_info.source_files, [PathBuf::from("./src/lib.rs")]);
                assert_eq!(
                    dep_info.env_deps,
                    [("SNAPSHOT_TOKEN".to_owned(), Some(name.to_owned()))]
                );
                let response = run_dep_info_pass_for(
                    Path::new("rustc"),
                    None,
                    Path::new("./src/lib.rs"),
                    &parsed.all_args,
                    true,
                    &env,
                )
                .unwrap();
                assert_eq!(response, dep_info);
                let log = std::fs::read_to_string(cwd.join("probe.log")).unwrap();
                let lines: Vec<_> = log.lines().collect();
                assert_eq!(lines.len(), 4);
                for pair in lines.as_chunks::<2>().0 {
                    assert_eq!(Path::new(pair[0]), cwd);
                    assert!(Path::new(pair[1]).starts_with(cwd.join("tmp")));
                }
                let tree = out_dir_tree_digest(Path::new("generated"), &hasher).unwrap();
                (prediction, digest, key, tree)
            }));
        }
        let first = workers.remove(0).join().unwrap();
        let second = workers.remove(0).join().unwrap();
        assert_ne!(first.0, second.0);
        assert_ne!(first.1, second.1);
        assert_ne!(first.2, second.2);
        assert_ne!(first.3, second.3);
    }
}

/// Get rustc version string, cached to a file keyed by binary mtime.
///
/// Every wrapper invocation needs this, but the output only changes when rustc
/// itself is updated.  A file cache avoids spawning `rustc --version --verbose`
/// 300+ times per parallel build — the first invocation writes the file and the
/// rest read it back in <1 ms.
/// `rustc -vV` of `rustc`, as the cache key reads it (cached per binary), or
/// `None` when it cannot be run.
#[cfg(all(test, unix))]
pub(crate) fn rustc_version_text(rustc: &Path) -> Option<String> {
    get_rustc_version(rustc).ok()
}

pub(crate) fn rustc_version_text_for(rustc: &Path, env: &InvocationEnv) -> Option<String> {
    get_rustc_version_for(rustc, env).ok()
}

/// Whether this compiler accepts cwd remapping for this crate and bootstrap
/// environment. No source is compiled. Transient faults are not memoized.
#[cfg(all(test, unix))]
pub(crate) fn rustc_accepts_cwd_remap(
    rustc: &Path,
    crate_name: &str,
    prefix: &str,
    bootstrap: Option<&OsStr>,
    restrict_features: bool,
) -> Option<bool> {
    rustc_accepts_cwd_remap_for(
        rustc,
        crate_name,
        prefix,
        bootstrap,
        restrict_features,
        &InvocationEnv::capture(),
    )
}

pub(crate) fn rustc_accepts_cwd_remap_for(
    rustc: &Path,
    crate_name: &str,
    prefix: &str,
    bootstrap: Option<&OsStr>,
    restrict_features: bool,
    env: &InvocationEnv,
) -> Option<bool> {
    use std::process::Stdio;
    use std::time::{Duration, Instant};
    let mut material = crate::probe_memo::Material::new("rustc-cwd-remap-v1");
    if let Some(path) = env.resolve_program(rustc)
        && let Ok(meta) = std::fs::metadata(path)
    {
        material.push(&meta.len().to_le_bytes());
        if let Ok(time) = meta.modified()
            && let Ok(time) = time.duration_since(std::time::UNIX_EPOCH)
        {
            material.push(&time.as_nanos().to_le_bytes());
        }
    }
    material.push(crate_name.as_bytes()).push(prefix.as_bytes());
    material.push(if restrict_features {
        b"restrict"
    } else {
        b"unchanged"
    });
    match bootstrap {
        Some(value) => {
            material.push(b"set").push(value.as_encoded_bytes());
        }
        None => {
            material.push(b"unset");
        }
    }
    let memo = format!("rustc-cwd-{}", material.digest());
    match read_tool_version_cache_for(rustc, &memo, env).as_deref() {
        Some("yes") => return Some(true),
        Some("no") => return Some(false),
        _ => {}
    }
    let mut command = env.command(rustc).ok()?;
    crate::toolchain_dylib::apply_for(&mut command, rustc, env);
    command
        .args(["--crate-name", crate_name, "--print", "cfg"])
        .arg(format!("-Zremap-cwd-prefix={prefix}"))
        .env_remove("RUSTC_BOOTSTRAP")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(value) = bootstrap {
        command.env("RUSTC_BOOTSTRAP", value);
    }
    if restrict_features {
        command.arg("-Zallow-features=");
    }
    let mut child = command
        .invocation_spawn_in_group_with_io(kache_protocol::execution::process::Stdio::QUIET)
        .ok()?;
    let start = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                status.code()?;
                let accepted = status.success();
                write_tool_version_cache_for(
                    rustc,
                    &memo,
                    if accepted { "yes" } else { "no" },
                    env,
                );
                return Some(accepted);
            }
            Ok(None) if cwd_remap_probe_within_deadline(start.elapsed()) => {
                std::thread::sleep(Duration::from_millis(10));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

fn cwd_remap_probe_within_deadline(elapsed: std::time::Duration) -> bool {
    elapsed < std::time::Duration::from_secs(2)
}

#[cfg(test)]
fn get_rustc_version(rustc: &Path) -> Result<String> {
    get_rustc_version_for(rustc, &InvocationEnv::capture())
}

pub(crate) fn get_rustc_version_for(rustc: &Path, env: &InvocationEnv) -> Result<String> {
    let _trace = crate::phase_trace::phase("compiler_identity");
    if let Some(cached) = read_tool_version_cache_for(rustc, "rustc-ver", env) {
        return Ok(cached);
    }

    let output = env
        .command(rustc)?
        .arg("--version")
        .arg("--verbose")
        .invocation_output()
        .context("running rustc --version --verbose")?;

    let version = String::from_utf8_lossy(&output.stdout).trim().to_string();
    write_tool_version_cache_for(rustc, "rustc-ver", &version, env);
    Ok(version)
}

/// `clippy-driver --version` (`clippy 0.1.98 (hash date)`), file-cached like
/// the rustc version. `-vV` only reports the underlying rustc.
#[cfg(all(test, unix))]
fn get_clippy_version(driver: &Path) -> Result<String> {
    get_clippy_version_for(driver, &InvocationEnv::capture())
}

fn get_clippy_version_for(driver: &Path, env: &InvocationEnv) -> Result<String> {
    if let Some(cached) = read_tool_version_cache_for(driver, "clippy-ver", env) {
        return Ok(cached);
    }
    let output = env
        .command(driver)?
        .arg("--version")
        .invocation_output()
        .context("running clippy-driver --version")?;
    let version = String::from_utf8_lossy(&output.stdout).trim().to_string();
    anyhow::ensure!(
        !version.is_empty(),
        "clippy-driver --version printed nothing"
    );
    write_tool_version_cache_for(driver, "clippy-ver", &version, env);
    Ok(version)
}

/// Everything about a Clippy invocation that its argv does not carry: the
/// driver version, the configuration file Clippy would load (`.clippy.toml`
/// or `clippy.toml`, searched from `CLIPPY_CONF_DIR`, else the manifest
/// directory, upwards) and the lint arguments `cargo clippy` passes through
/// the environment. Content, not location, so two checkouts share keys.
pub(crate) fn clippy_identity_for(
    driver: &Path,
    env: &KeyEnv,
    invocation: &InvocationEnv,
) -> Result<String> {
    clippy_identity_with_version(
        get_clippy_version_for(driver, invocation)?,
        |name| env.var_os(name),
        invocation.cwd().map(Path::to_path_buf),
    )
}

/// [`clippy_identity_for`] read straight from the caller's environment, for an
/// incremental seed: it enters no artifact key.
pub(crate) fn clippy_seed_identity(driver: &Path, invocation: &InvocationEnv) -> Result<String> {
    clippy_identity_with_version(
        get_clippy_version_for(driver, invocation)?,
        |name| invocation.var_os(name),
        invocation.cwd().map(Path::to_path_buf),
    )
}

#[cfg(all(test, unix))]
fn clippy_identity_in(
    driver: &Path,
    env: impl Fn(&str) -> Option<std::ffi::OsString>,
    current_dir: Option<PathBuf>,
) -> Result<String> {
    clippy_identity_with_version(get_clippy_version(driver)?, env, current_dir)
}

fn clippy_identity_with_version(
    mut identity: String,
    env: impl Fn(&str) -> Option<std::ffi::OsString>,
    current_dir: Option<PathBuf>,
) -> Result<String> {
    identity.push('\n');
    // The `cargo` lint group reads the package manifest, which rustc's
    // dep-info never lists.
    if let Some(manifest_dir) = env("CARGO_MANIFEST_DIR") {
        let manifest = PathBuf::from(manifest_dir).join("Cargo.toml");
        let manifest = if manifest.is_absolute() {
            Some(manifest)
        } else {
            current_dir.as_ref().map(|cwd| cwd.join(manifest))
        };
        match manifest.and_then(|path| std::fs::read(path).ok()) {
            Some(content) => {
                identity.push_str(&format!("manifest:{}\n", blake3::hash(&content).to_hex()))
            }
            None => identity.push_str("manifest:none\n"),
        }
    }
    let start = env("CLIPPY_CONF_DIR")
        .or_else(|| env("CARGO_MANIFEST_DIR"))
        .map(PathBuf::from)
        .map(|path| {
            if path.is_absolute() {
                Some(path)
            } else {
                current_dir.as_ref().map(|cwd| cwd.join(path))
            }
        })
        .unwrap_or(current_dir);
    match start.and_then(|start| selected_clippy_config(&start)) {
        Some(path) => {
            let content = std::fs::read(&path)
                .with_context(|| format!("reading Clippy configuration {}", path.display()))?;
            identity.push_str(&format!(
                "config:{}:{}\n",
                path.file_name()
                    .map(|n| n.to_string_lossy())
                    .unwrap_or_default(),
                blake3::hash(&content).to_hex()
            ));
        }
        None => identity.push_str("config:none\n"),
    }
    for name in ["CLIPPY_ARGS", "CLIPPY_DISABLE_DOCS_LINKS"] {
        match env(name) {
            Some(value) => identity.push_str(&format!("{name}={}\n", value.to_string_lossy())),
            None => identity.push_str(&format!("{name} unset\n")),
        }
    }
    Ok(identity)
}

/// The configuration file Clippy loads: the first `.clippy.toml` or
/// `clippy.toml` from `start` up to the filesystem root.
fn selected_clippy_config(start: &Path) -> Option<PathBuf> {
    let mut directory = std::fs::canonicalize(start).ok()?;
    loop {
        for name in [".clippy.toml", "clippy.toml"] {
            let candidate = directory.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
        if !directory.pop() {
            return None;
        }
    }
}

/// The toolchain commit hash from `rustc -vV`'s `commit-hash:` line, for the
/// `<RUST_SRC>` remap target (`/rustc/<hash>`).
///
/// Reuses the file-cached `-vV` output ([`get_rustc_version`]) — no extra
/// process spawn. Returns `None` for a locally-built rustc whose `commit-hash`
/// is absent or `unknown`; the `<RUST_SRC>` rule is then skipped and std paths
/// stay virtual (see [`crate::path_normalizer::PathNormalizer::with_rust_src_rule`]).
pub(crate) fn get_rustc_commit_hash_for(rustc: &Path, env: &InvocationEnv) -> Option<String> {
    let vv = get_rustc_version_for(rustc, env).ok()?;
    vv.lines()
        .find_map(|l| l.strip_prefix("commit-hash:"))
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty() && h != "unknown")
}

/// The toolchain sysroot, used to locate `{sysroot}/lib/rustlib/src/rust` for
/// the `<RUST_SRC>` remap rule.
///
/// Prefers an explicit `--sysroot` (already parsed into [`RustcArgs::sysroot`]);
/// otherwise runs `rustc --print sysroot` once and file-caches it like the
/// version probe. The cache key folds the binary path + mtime plus the rustup
/// toolchain-selection state, so a shim redirected to another toolchain
/// re-probes instead of serving a stale sysroot (see
/// [`toolchain_selector_fingerprint`]).
#[cfg(test)]
pub(crate) fn get_rustc_sysroot(args: &RustcArgs) -> Option<PathBuf> {
    get_rustc_sysroot_for(args, &InvocationEnv::capture())
}

pub(crate) fn get_rustc_sysroot_for(args: &RustcArgs, env: &InvocationEnv) -> Option<PathBuf> {
    if let Some(sysroot) = &args.sysroot {
        return env.resolve(sysroot);
    }
    default_rustc_sysroot_for(&args.rustc, env)
}

/// `rustc --print sysroot` without `--sysroot`: the toolchain's own sysroot,
/// file-cached like the version probe.
fn default_rustc_sysroot_for(rustc: &Path, env: &InvocationEnv) -> Option<PathBuf> {
    if let Some(cached) = read_tool_version_cache_for(rustc, "rustc-sysroot", env) {
        return Some(PathBuf::from(cached));
    }
    let output = env
        .command(rustc)
        .ok()?
        .arg("--print")
        .arg("sysroot")
        .invocation_output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let sysroot = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if sysroot.is_empty() {
        return None;
    }
    let sysroot = env.resolve(Path::new(&sysroot))?;
    write_tool_version_cache_for(rustc, "rustc-sysroot", &sysroot.to_string_lossy(), env);
    Some(sysroot)
}

/// Where rustc looks first for a linker named without a directory, such as
/// `-C linker=rust-lld.exe`: the tool directory of an explicit `--sysroot`,
/// then that of the toolchain's own sysroot. rustc puts these before `PATH`
/// for the linker it runs. In a double-wrapper invocation the sysroot is
/// the inner rustc's, like the host triple. Without the toolchain's sysroot
/// the lookup could find a different linker than rustc, so that is an error.
#[cfg(test)]
fn rustc_tool_dirs(args: &RustcArgs, host: &str) -> Result<Vec<PathBuf>> {
    rustc_tool_dirs_for(args, host, &InvocationEnv::capture())
}

pub(crate) fn rustc_tool_dirs_for(
    args: &RustcArgs,
    host: &str,
    env: &InvocationEnv,
) -> Result<Vec<PathBuf>> {
    let rustc = args.inner_rustc.as_deref().unwrap_or(&args.rustc);
    let sysroot = default_rustc_sysroot_for(rustc, env).context("rustc --print sysroot failed")?;
    Ok(args
        .sysroot
        .iter()
        .filter_map(|root| env.resolve(root))
        .chain([sysroot])
        .map(|sysroot| crate::native_link_key::rustc_tool_dir(&sysroot, host))
        .collect())
}

/// The libraries rustc may load for the codegen backend `name`, with their
/// content hashes, under an explicit `--sysroot` and under the toolchain's own
/// sysroot. Both are hashed because which one rustc searches first depends on
/// its release. Finding none is an error, so the compile is not cached under a
/// key that describes no backend. In a double-wrapper invocation the host and
/// sysroot are the inner rustc's: `clippy-driver --version --verbose` prints
/// only Clippy's version.
pub(crate) fn toolchain_codegen_backends_for(
    args: &RustcArgs,
    rustc_version: &str,
    name: &str,
    file_hasher: &FileHasher,
    env: &InvocationEnv,
) -> Result<Vec<(String, String)>> {
    let rustc_version = rustc_version_for_native_link(args, rustc_version, |rustc| {
        get_rustc_version_for(rustc, env)
    })?;
    let host = rustc_host_triple(&rustc_version).context("rustc -vV reports no host")?;
    let rustc = args.inner_rustc.as_deref().unwrap_or(&args.rustc);
    let sysroots = args
        .sysroot
        .iter()
        .filter_map(|root| env.resolve(root))
        .chain(default_rustc_sysroot_for(rustc, env));
    let found = codegen_backend_libraries(sysroots, host, name, file_hasher)?;
    anyhow::ensure!(
        !found.is_empty(),
        "codegen backend {name} is not installed in the toolchain"
    );
    Ok(found)
}

/// `{DLL_PREFIX}rustc_codegen_<name>[-<release>]{DLL_SUFFIX}` in each
/// sysroot's `lib/rustlib/<host>/codegen-backends`, where rustc looks for a
/// backend it loads by name, as (file name, content hash) in sysroot order.
fn codegen_backend_libraries(
    sysroots: impl IntoIterator<Item = PathBuf>,
    host: &str,
    name: &str,
    file_hasher: &FileHasher,
) -> Result<Vec<(String, String)>> {
    let stem = format!("rustc_codegen_{name}");
    let mut found = Vec::new();
    for sysroot in sysroots {
        let directory = sysroot
            .join("lib")
            .join("rustlib")
            .join(host)
            .join("codegen-backends");
        let entries = match std::fs::read_dir(&directory) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            entries => entries.with_context(|| format!("listing {}", directory.display()))?,
        };
        let mut libraries = BTreeMap::new();
        for entry in entries {
            let path = entry?.path();
            if let Some(library) = path
                .file_name()
                .and_then(|file| file.to_str())
                .filter(|file| is_codegen_backend_library(file, &stem))
            {
                libraries.insert(library.to_string(), path.clone());
            }
        }
        for (library, path) in libraries {
            let content = file_hasher
                .hash(&path)
                .with_context(|| format!("hashing codegen backend {}", path.display()))?;
            found.push((library, content));
        }
    }
    Ok(found)
}

/// Whether `file` is a library rustc loads for the backend whose library
/// stem is `stem` (`rustc_codegen_cranelift`), bare or release-suffixed.
fn is_codegen_backend_library(file: &str, stem: &str) -> bool {
    file.strip_prefix(std::env::consts::DLL_PREFIX)
        .and_then(|file| file.strip_suffix(std::env::consts::DLL_SUFFIX))
        .and_then(|file| file.strip_prefix(stem))
        .is_some_and(|release| release.is_empty() || release.starts_with('-'))
}

/// Read a cached tool-version string.  Returns `None` on any failure (missing
/// file, stale mtime, I/O error) so the caller falls back to running the tool.
#[cfg(test)]
fn read_tool_version_cache(binary: &Path, prefix: &str) -> Option<String> {
    read_tool_version_cache_for(binary, prefix, &InvocationEnv::capture())
}

fn read_tool_version_cache_for(binary: &Path, prefix: &str, env: &InvocationEnv) -> Option<String> {
    let cache_file = tool_version_cache_path_for(binary, prefix, env)?;
    std::fs::read_to_string(cache_file)
        .ok()
        .filter(|s| !s.is_empty())
}

/// Persist a tool-version string for later reads.  Best-effort — errors are
/// silently ignored because the fallback (running the tool) is always available.
#[cfg(test)]
fn write_tool_version_cache(binary: &Path, prefix: &str, version: &str) {
    write_tool_version_cache_for(binary, prefix, version, &InvocationEnv::capture());
}

fn write_tool_version_cache_for(binary: &Path, prefix: &str, version: &str, env: &InvocationEnv) {
    if let Some(cache_file) = tool_version_cache_path_for(binary, prefix, env) {
        // The cache directory may not exist yet (a fresh machine, or a CI
        // runner whose store lives elsewhere); without it nothing was ever
        // persisted and every process re-ran the probe.
        crate::probe_memo::write_atomic(&cache_file, version);
    }
}

/// Build the cache-file path: `<cache_dir>/probes/<prefix>-<hash>.txt` where the hash
/// is derived from the binary's canonical path + mtime so it auto-invalidates
/// when the toolchain is updated, plus the rustup toolchain-selection state
/// (see [`toolchain_selector_fingerprint`]) and the installed toolchains
/// (see [`installed_toolchains_fingerprint`]).
#[cfg(test)]
fn tool_version_cache_path(binary: &Path, prefix: &str) -> Option<std::path::PathBuf> {
    tool_version_cache_path_for(binary, prefix, &InvocationEnv::capture())
}

/// [`tool_version_cache_path`] with `PATH` given.
#[cfg(all(test, unix))]
fn tool_version_cache_path_in(
    binary: &Path,
    prefix: &str,
    path_var: Option<&OsStr>,
) -> Option<std::path::PathBuf> {
    let mut env = InvocationEnv::capture();
    env.set("PATH", path_var.unwrap_or_else(|| OsStr::new("")));
    let resolved = program_path(binary, path_var)?;
    tool_version_cache_path_for(&resolved, prefix, &env)
}

fn tool_version_cache_path_for(
    binary: &Path,
    prefix: &str,
    env: &InvocationEnv,
) -> Option<PathBuf> {
    env.derived_path(binary, prefix, || {
        derive_tool_version_cache_path(binary, prefix, env)
    })
}

fn derive_tool_version_cache_path(
    binary: &Path,
    prefix: &str,
    env: &InvocationEnv,
) -> Option<PathBuf> {
    let canon = std::fs::canonicalize(env.resolve_program(binary)?).ok()?;
    let mtime = std::fs::metadata(&canon)
        .ok()?
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs();
    let rustup_home = rustup_home_for(env);
    let key = format!(
        "{}:{}:{}:{}",
        canon.display(),
        mtime,
        toolchain_selector_fingerprint(
            env.var_os("RUSTUP_TOOLCHAIN").as_deref(),
            env.cwd(),
            rustup_home
                .as_ref()
                .map(|home| home.join("settings.toml"))
                .as_deref(),
        ),
        installed_toolchains_fingerprint(
            rustup_home
                .as_ref()
                .map(|home| home.join("toolchains"))
                .as_deref()
        )
    );
    let hash = blake3::hash(key.as_bytes()).to_hex();
    Some(crate::config::probe_memo_dir_for(env).ok()?.join(format!(
        "{}-{}.txt",
        prefix,
        &hash[..16]
    )))
}

/// The rustup toolchain-selection state that can redirect an unchanged shim
/// binary (`~/.cargo/bin/rustc` is rustup itself) to a different toolchain:
/// path + mtime alone then serve a stale version, sysroot, or linker string
/// across a `RUSTUP_TOOLCHAIN` change, an edited `rust-toolchain{,.toml}`,
/// or a `rustup default` switch (which rewrites `settings.toml`).
///
/// Selector files fold by content digest, not mtime: these are tiny files,
/// and a digest catches an edit within one mtime second or under a
/// preserved timestamp. The nearest directory with either toolchain-file
/// spelling contributes BOTH spellings, sidestepping rustup's precedence
/// rules entirely — whichever file actually wins, changing it changes the
/// fingerprint. For a non-shim binary all this costs is a cheap re-probe
/// on the rare occasions the selection state changes.
fn toolchain_selector_fingerprint(
    rustup_toolchain: Option<&std::ffi::OsStr>,
    cwd: Option<&Path>,
    rustup_settings: Option<&Path>,
) -> String {
    let mut fp = String::new();
    if let Some(toolchain) = rustup_toolchain {
        fp.push_str("env:");
        fp.push_str(&toolchain.to_string_lossy());
    }
    // Rustup resolves toolchain files from the cwd upward; the nearest
    // directory holding one ends the search.
    if let Some(cwd) = cwd {
        'search: for dir in cwd.ancestors() {
            let mut found = false;
            for name in ["rust-toolchain", "rust-toolchain.toml"] {
                let candidate = dir.join(name);
                if let Some(digest) = file_digest(&candidate) {
                    fp.push_str(";file:");
                    fp.push_str(&candidate.to_string_lossy());
                    fp.push(':');
                    fp.push_str(&digest);
                    found = true;
                }
            }
            if found {
                break 'search;
            }
        }
    }
    if let Some(settings) = rustup_settings
        && let Some(digest) = file_digest(settings)
    {
        fp.push_str(";default:");
        fp.push_str(&digest);
    }
    fp
}

/// Each installed toolchain's own `bin/rustc`, by name, mtime and size.
///
/// `rustup update nightly` replaces the toolchain behind an unchanged shim
/// and an unchanged selection, so neither the shim's mtime nor
/// [`toolchain_selector_fingerprint`] moves, and the old `rustc -vV` would
/// keep keying entries the new compiler cannot read (#1406). Every
/// installed toolchain is folded rather than the selected one, so this
/// needs none of rustup's resolution rules: a directory read and one stat
/// per toolchain. Installing, updating, removing or rebuilding a linked
/// toolchain re-probes every tool once.
fn installed_toolchains_fingerprint(toolchains: Option<&Path>) -> String {
    let Some(entries) = toolchains.and_then(|dir| std::fs::read_dir(dir).ok()) else {
        return String::new();
    };
    let rustc = format!("rustc{}", std::env::consts::EXE_SUFFIX);
    let mut stamps: Vec<String> = entries
        .filter_map(|entry| entry.ok())
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            // `metadata` follows a linked toolchain to its build directory.
            match std::fs::metadata(entry.path().join("bin").join(&rustc)) {
                Ok(meta) => {
                    let mtime = meta
                        .modified()
                        .ok()
                        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                        .map_or(0, |since| since.as_nanos());
                    format!("{name}={mtime}:{}", meta.len())
                }
                Err(_) => format!("{name}=none"),
            }
        })
        .collect();
    stamps.sort();
    stamps.join(";")
}

/// `$RUSTUP_HOME` (or its `~/.rustup` default): `settings.toml` records the
/// `rustup default` toolchain, `toolchains/` holds the installed ones.
#[cfg(test)]
fn rustup_home() -> Option<std::path::PathBuf> {
    rustup_home_for(&InvocationEnv::capture())
}

fn rustup_home_for(env: &InvocationEnv) -> Option<PathBuf> {
    env.var_os("RUSTUP_HOME")
        .map(std::path::PathBuf::from)
        .or_else(|| env.home_dir().map(|home| home.join(".rustup")))
        .and_then(|home| env.resolve(&home))
}

/// Content digest of a small selector file, or `None` if unreadable.
fn file_digest(path: &Path) -> Option<String> {
    let bytes = std::fs::read(path).ok()?;
    Some(blake3::hash(&bytes).to_hex()[..16].to_string())
}

/// Get the host target triple.
pub(crate) fn host_target_triple() -> &'static str {
    option_env!("TARGET").unwrap_or("unknown")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LinuxLibcFamily {
    Gnu,
    Musl,
}

impl LinuxLibcFamily {
    fn key_name(self) -> &'static str {
        match self {
            Self::Gnu => "gnu-libc",
            Self::Musl => "musl",
        }
    }
}

/// Extract the wrapped rustc's native host triple from `rustc -vV`.
///
/// This must not use [`host_target_triple`]: release kache binaries are built
/// for musl, but commonly wrap a GNU rustc on a glibc host.
pub(crate) fn rustc_host_triple(rustc_version: &str) -> Option<&str> {
    rustc_version.lines().find_map(|line| {
        line.strip_prefix("host:")
            .map(str::trim)
            .filter(|host| !host.is_empty())
    })
}

fn linux_libc_family(target: &str) -> Option<LinuxLibcFamily> {
    let mut components = target.split('-');
    if !components.clone().any(|component| component == "linux") {
        return None;
    }
    components.find_map(|component| {
        if component.starts_with("gnu") {
            Some(LinuxLibcFamily::Gnu)
        } else if component.starts_with("musl") {
            Some(LinuxLibcFamily::Musl)
        } else {
            None
        }
    })
}

/// Return the native Linux libc family only when this invocation emits an
/// OS-loaded artifact for the wrapped rustc's own host target.
fn native_linux_libc_family(
    args: &RustcArgs,
    rustc_version: &str,
    running_on_linux: bool,
) -> Result<Option<LinuxLibcFamily>> {
    // An executable-shaped crate under `cargo check` emits metadata only; no
    // OS-loaded file exists and probing libc here would both fragment its key
    // and make a missing host utility disable otherwise-portable caching.
    let emits_link = args.emits_link();
    if !running_on_linux || !args.is_executable_output() || !emits_link {
        return Ok(None);
    }
    let host = rustc_host_triple(rustc_version)
        .context("wrapped rustc -vV output has no host triple; cannot key native Linux libc")?;
    let effective_target = args.target.as_deref().unwrap_or(host);
    if effective_target != host {
        return Ok(None);
    }
    if !host.split('-').any(|component| component == "linux") {
        return Ok(None);
    }
    linux_libc_family(host)
        .map(Some)
        .with_context(|| format!("unsupported native Linux libc in rustc host triple {host}"))
}

fn rustc_version_for_native_link<'a, F>(
    args: &RustcArgs,
    outer_rustc_version: &'a str,
    load_version: F,
) -> Result<Cow<'a, str>>
where
    F: FnOnce(&Path) -> Result<String>,
{
    match args.inner_rustc.as_deref() {
        Some(inner) => load_version(inner)
            .map(Cow::Owned)
            .context("reading the inner rustc version for its host triple"),
        None => Ok(Cow::Borrowed(outer_rustc_version)),
    }
}

/// Fold the native host's libc signature into linked-output keys.
///
/// The injected probe keeps the gating independently testable without running
/// host tools or depending on the test runner's libc.
#[cfg(test)]
fn fold_native_host_libc_signature<H: KeyFold, F>(
    hasher: &mut H,
    args: &RustcArgs,
    rustc_version: &str,
    running_on_linux: bool,
    probe: F,
) -> Result<()>
where
    F: FnOnce(LinuxLibcFamily) -> Result<String>,
{
    fold_native_host_libc_signature_for(
        hasher,
        args,
        rustc_version,
        running_on_linux,
        probe,
        &InvocationEnv::capture(),
    )
}

fn fold_native_host_libc_signature_for<H: KeyFold, F>(
    hasher: &mut H,
    args: &RustcArgs,
    rustc_version: &str,
    running_on_linux: bool,
    probe: F,
    invocation: &InvocationEnv,
) -> Result<()>
where
    F: FnOnce(LinuxLibcFamily) -> Result<String>,
{
    // In a double-wrapper invocation (`clippy-driver rustc ...`), the outer
    // wrapper's version banner may not contain rustc's `host:` line. Read the
    // already-file-cached verbose version of the actual inner rustc, but only
    // for a Linux linked output where the host triple is needed.
    let emits_link = args.emits_link();
    if !running_on_linux || !args.is_executable_output() || !emits_link {
        return Ok(());
    }
    let rustc_version = rustc_version_for_native_link(args, rustc_version, |rustc| {
        get_rustc_version_for(rustc, invocation)
    })?;

    let Some(family) = native_linux_libc_family(args, &rustc_version, running_on_linux)? else {
        return Ok(());
    };
    let signature = probe(family).with_context(|| {
        format!(
            "determining native Linux {} signature for cache key",
            family.key_name()
        )
    })?;
    fold_field(
        hasher,
        b"host_libc.v1:",
        format!("{}:{signature}", family.key_name()).as_bytes(),
    );
    tracing::trace!(
        "[key:{}] host_libc={}:{signature}",
        args.crate_name.as_deref().unwrap_or("unknown"),
        family.key_name()
    );
    Ok(())
}

/// Fold hashed CRT/startup/libc objects (Linux) and SDK identity (macOS)
/// into linked-output keys. Injected probes keep the gating testable without
/// running host tools.
#[cfg(test)]
fn fold_native_link_runtime_identity<H, Crt, Linker, Sdk>(
    hasher: &mut H,
    args: &RustcArgs,
    rustc_version: &str,
    running_on_linux: bool,
    running_on_macos: bool,
    crt_probe: Crt,
    linker_probe: Linker,
    sdk_probe: Sdk,
    env: &KeyEnv,
) -> Result<()>
where
    H: KeyFold,
    Crt: FnOnce(&Path) -> Result<BTreeMap<String, String>>,
    Linker: FnOnce(&Path, &str) -> Result<String>,
    Sdk: FnOnce(Option<String>) -> Result<String>,
{
    fold_native_link_runtime_identity_for(
        hasher,
        args,
        rustc_version,
        running_on_linux,
        running_on_macos,
        crt_probe,
        linker_probe,
        sdk_probe,
        env,
        &InvocationEnv::capture(),
    )
}

fn fold_native_link_runtime_identity_for<H, Crt, Linker, Sdk>(
    hasher: &mut H,
    args: &RustcArgs,
    rustc_version: &str,
    running_on_linux: bool,
    running_on_macos: bool,
    crt_probe: Crt,
    linker_probe: Linker,
    sdk_probe: Sdk,
    env: &KeyEnv,
    invocation: &InvocationEnv,
) -> Result<()>
where
    H: KeyFold,
    Crt: FnOnce(&Path) -> Result<BTreeMap<String, String>>,
    Linker: FnOnce(&Path, &str) -> Result<String>,
    Sdk: FnOnce(Option<String>) -> Result<String>,
{
    let emits_link = args.emits_link();
    if !args.is_executable_output() || !emits_link {
        return Ok(());
    }
    if !running_on_linux && !running_on_macos {
        return Ok(());
    }
    let rustc_version = rustc_version_for_native_link(args, rustc_version, |rustc| {
        get_rustc_version_for(rustc, invocation)
    })?;
    let host = rustc_host_triple(&rustc_version)
        .context("wrapped rustc -vV output has no host triple; cannot key native link runtime")?;
    let effective_target = args.target.as_deref().unwrap_or(host);
    if effective_target != host {
        return Ok(());
    }

    if running_on_linux && host.split('-').any(|component| component == "linux") {
        let driver = resolve_link_driver_for(args, invocation)
            .context("native Linux link has no cc/linker driver; cannot key CRT objects")?;
        let objects = crt_probe(&driver).context("determining native Linux CRT/libc identity")?;
        let encoded = crate::native_link_key::encode_crt_objects(&objects);
        fold_field(hasher, b"host_crt.v1:", encoded.as_bytes());
        tracing::trace!(
            "[key:{}] host_crt={}",
            args.crate_name.as_deref().unwrap_or("unknown"),
            encoded.replace('\n', ",")
        );
        // `cc --version` names the driver, not the linker it runs, so a mold
        // or binutils upgrade behind an unchanged driver kept the key (#1663).
        let linker = linker_probe(&driver, &rustc_version)
            .context("identifying the linker the native Linux link runs")?;
        fold_field(hasher, b"host_linker.v1:", linker.as_bytes());
        tracing::trace!(
            "[key:{}] host_linker={}",
            args.crate_name.as_deref().unwrap_or("unknown"),
            linker
        );
        // A Nix cc-wrapper driver (a nix-shell, a CI shell) hands
        // NIX_LDFLAGS to whichever linker runs (rust-lld, Wild, mold, ld.bfd):
        // its -L directories choose the libraries and its -rpath entries are
        // written into the output's RUNPATH, and no rustc argument names them.
        // Folded only when set, so a link outside such an environment keeps
        // its key.
        if let Some(flags) = env.var_os("NIX_LDFLAGS").filter(|s| !s.is_empty()) {
            fold_field(hasher, b"nix_ldflags.v1:", flags.as_encoded_bytes());
        }
    }

    if running_on_macos && host.split('-').any(|component| component == "darwin") {
        let deployment_target = env.var("MACOSX_DEPLOYMENT_TARGET");
        let identity = sdk_probe(env.var("SDKROOT"))
            .context("determining macOS SDK identity for cache key")?;
        fold_field(hasher, b"host_sdk.v1:", identity.as_bytes());
        tracing::trace!(
            "[key:{}] host_sdk={}",
            args.crate_name.as_deref().unwrap_or("unknown"),
            identity
        );
        if let Some(target) = deployment_target.filter(|value| !value.is_empty()) {
            fold_field(hasher, b"host_deployment_target.v1:", target.as_bytes());
            tracing::trace!(
                "[key:{}] host_deployment_target={}",
                args.crate_name.as_deref().unwrap_or("unknown"),
                target
            );
        }
    }
    Ok(())
}

/// Extract the effective native library search directories that can shadow
/// the MSVC/SDK defaults. `-L native/all` entries are already parsed by rustc;
/// `/LIBPATH` is accepted only in an unambiguous single-argument form.
#[derive(Debug, PartialEq, Eq)]
struct WindowsNativeLinkSearchDirs {
    /// Directories rustc searches before passing a library name to LINK.
    rustc: Vec<PathBuf>,
    /// Directories emitted to LINK before the LIB environment paths.
    linker: Vec<PathBuf>,
    /// Files `-C link-arg` hands LINK by absolute path, which the key hashes
    /// (see `windows_link_argument_input_files`), in argument order.
    files: Vec<crate::native_link_key::WindowsLinkInput>,
    default_libraries: Vec<crate::native_link_key::WindowsDefaultLibrary>,
}

fn windows_link_inputs_need_manifest_tool(
    files: &[crate::native_link_key::WindowsLinkInput],
) -> bool {
    files
        .iter()
        .any(|file| matches!(file, crate::native_link_key::WindowsLinkInput::Manifest(_)))
}

fn probe_native_windows_msvc_identity_for(
    linker: Option<&Path>,
    architecture: &str,
    rustc_tool_dirs: &[PathBuf],
    search_dirs: &WindowsNativeLinkSearchDirs,
    args: &RustcArgs,
    file_hasher: &FileHasher<'_>,
    invocation: &InvocationEnv,
) -> Result<crate::native_link_key::WindowsMsvcIdentity> {
    let prepare = |paths: &[&Path]| file_hasher.prepare_windows_runtime_hashes(paths);
    let hash_tool = |path: &Path| file_hasher.hash_windows_manifest_tool(path);
    let observe_directory = |path: &Path| file_hasher.observe_windows_tool_directory(path);
    let record_absence = |path: &Path| file_hasher.record_absent_tool_candidate(path);
    let manifest = windows_link_inputs_need_manifest_tool(&search_dirs.files).then_some(
        crate::native_link_key::WindowsManifestProbe {
            hash_tool: &hash_tool,
            observe_directory: &observe_directory,
            record_absence: &record_absence,
        },
    );
    crate::native_link_key::probe_windows_msvc_identity_with_library_dirs_for(
        linker,
        architecture,
        rustc_tool_dirs,
        &search_dirs.rustc,
        &search_dirs.linker,
        &args.link_libs,
        &search_dirs.default_libraries,
        |path| file_hasher.hash_static_lib(path),
        |path| file_hasher.hash(path),
        invocation,
        manifest,
        Some(&prepare),
    )
}

fn windows_native_link_search_dirs(args: &RustcArgs) -> Result<WindowsNativeLinkSearchDirs> {
    const KNOWN_L_KINDS: [&str; 5] = ["dependency", "crate", "native", "framework", "all"];
    let mut rustc = Vec::new();
    for spec in &args.link_search {
        let (kind, path) = match spec.split_once('=') {
            Some((kind, path)) if KNOWN_L_KINDS.contains(&kind) => (Some(kind), path),
            _ => (None, spec.as_str()),
        };
        if matches!(kind, Some("dependency") | Some("crate")) {
            continue;
        }
        if matches!(kind, None | Some("native") | Some("all")) {
            rustc.push(PathBuf::from(path));
        }
    }
    let mut linker = rustc.clone();
    let mut files = Vec::new();
    let mut default_libraries = Vec::new();
    for (key, value) in &args.codegen_opts {
        if !matches!(key.as_str(), "link-arg" | "link-args") {
            continue;
        }
        let Some(value) = value.as_deref() else {
            continue;
        };
        // A file in this carrier must not hide an accompanying /LIBPATH.
        // Its existing parser refuses mixed/ambiguous values until both can
        // be modeled together without changing library search order.
        if let Some(path) = windows_libpath_argument(value)? {
            linker.push(PathBuf::from(path));
        }
        let Some(inputs) = crate::native_link_key::windows_link_argument_input_files(key, value)
        else {
            anyhow::bail!(
                "Windows linker inputs require absolute compiled resources or supported /MANIFESTINPUT files; unmodeled file-carrying LINK options are not cacheable"
            );
        };
        let crate::native_link_key::WindowsLinkArgumentInputs {
            files: argument_files,
            default_libraries: argument_libraries,
        } = inputs;
        files.extend(argument_files);
        default_libraries.extend(argument_libraries);
    }
    Ok(WindowsNativeLinkSearchDirs {
        rustc,
        linker,
        files,
        default_libraries,
    })
}

/// Add typed resource/manifest digests to the MSVC identity in argument order.
/// Missing inputs or unsupported formats make the link uncacheable.
fn windows_link_identity_with_argument_files(
    mut identity: String,
    files: &[crate::native_link_key::WindowsLinkInput],
    file_hasher: &FileHasher<'_>,
) -> Result<String> {
    for (index, input) in files.iter().enumerate() {
        let file = input.path();
        let resolved = file_hasher.resolve_path(file)?;
        if !resolved.is_file() {
            anyhow::bail!("linker input {} is not a regular file", file.display());
        }
        let (kind, digest) = match input {
            crate::native_link_key::WindowsLinkInput::Resource(_) => {
                ("resource", file_hasher.hash_windows_resource(file))
            }
            crate::native_link_key::WindowsLinkInput::Manifest(_) => {
                ("manifest", file_hasher.hash_windows_manifest(file))
            }
        };
        let digest = digest.with_context(|| format!("hashing linker input {}", file.display()))?;
        identity.push_str(&format!("\nlink_arg_input.v2={index}={kind}={digest}"));
    }
    Ok(identity)
}

/// Generic codegen hashing sorts by option name. LINK options can override
/// earlier options across link-arg/link-args carriers, so retain that order too.
///
/// A compiled resource or a manifest named alone ([`keyed_windows_link_input`])
/// folds as its constant: its bytes and place are in the identity.
fn fold_windows_link_argument_order<H: KeyFold>(hasher: &mut H, args: &RustcArgs) {
    for (index, (carrier, value)) in args
        .codegen_opts
        .iter()
        .filter(|(key, _)| matches!(key.as_str(), "link-arg" | "link-args"))
        .enumerate()
    {
        let default_library = value
            .as_deref()
            .and_then(crate::native_link_key::WindowsDefaultLibrary::parse);
        let (carrier, value) = match default_library {
            Some(library) => ("defaultlib", library.canonical_name()),
            None => {
                let value = value.as_deref().unwrap_or("");
                match keyed_windows_link_input(carrier, value) {
                    Some(constant) => (carrier.as_str(), constant),
                    None => (carrier.as_str(), value),
                }
            }
        };
        fold_field(
            hasher,
            b"windows_link_arg_index.v1:",
            &(index as u64).to_le_bytes(),
        );
        fold_field(hasher, b"windows_link_arg_carrier.v1:", carrier.as_bytes());
        fold_field(hasher, b"windows_link_arg_value.v1:", value.as_bytes());
    }
}

/// What a native MSVC link, or a unit that runs no linker, keys in place of a
/// compiled resource's path ([`codegen_link_argument`]).
const WINDOWS_RESOURCE_ARGUMENT: &str = "kache-windows-resource";

/// What a native MSVC link, or a unit that runs no linker, keys in place of a
/// `/MANIFESTINPUT` file's path ([`codegen_link_argument`]).
const WINDOWS_MANIFEST_ARGUMENT: &str = "kache-windows-manifest-input";

/// The text a `-C link-arg` value folds as in the generic codegen fields.
///
/// A Windows link input named alone ([`keyed_windows_link_input`]) folds as
/// its constant where its path cannot reach the output: on a native MSVC link,
/// whose identity keys the file's bytes and place instead, and on a compile
/// that runs no linker, where rustc reads no link argument. Every other value
/// folds as spelled.
fn codegen_link_argument<'a>(
    key: &str,
    value: &'a str,
    native_windows_msvc: bool,
    links: bool,
) -> &'a str {
    match keyed_windows_link_input(key, value) {
        Some(constant) if native_windows_msvc || !links => constant,
        _ => value,
    }
}

/// The constant a `-C link-arg` value folds as when it names one Windows link
/// input by absolute path and nothing else: a compiled resource (`.res`) or a
/// `/MANIFESTINPUT:<file>`. A native MSVC link keys that file by its bytes and
/// its place among the link arguments in the MSVC identity
/// ([`windows_link_identity_with_argument_files`]), and the linker reads
/// nothing else of it, so the path itself stays out of the key. winresource
/// and embed-resource print `<OUT_DIR>/resource.res` this way; folded as
/// spelled, that path tied the link's key to one target directory.
fn keyed_windows_link_input(key: &str, value: &str) -> Option<&'static str> {
    use crate::native_link_key::{WindowsLinkInput, windows_link_argument_input_files};
    if key != "link-arg" {
        return None;
    }
    // A `link-arg` value is one argument, so a lone resource is the whole value.
    let inputs = windows_link_argument_input_files(key, value)?;
    match inputs.files.as_slice() {
        [WindowsLinkInput::Resource(_)] => Some(WINDOWS_RESOURCE_ARGUMENT),
        [WindowsLinkInput::Manifest(_)] => Some(WINDOWS_MANIFEST_ARGUMENT),
        _ => None,
    }
}

fn windows_libpath_argument(value: &str) -> Result<Option<String>> {
    let value = value.trim();
    let value = value.strip_prefix("-Wl,").unwrap_or(value);
    let upper = value.to_ascii_uppercase();
    let marker = ["/LIBPATH:", "/LIBPATH=", "-LIBPATH:", "-LIBPATH="]
        .into_iter()
        .find(|marker| upper.starts_with(*marker));
    let Some(marker) = marker else {
        if upper.contains("/LIBPATH") || upper.contains("-LIBPATH") {
            anyhow::bail!("ambiguous Windows /LIBPATH linker argument");
        }
        return Ok(None);
    };
    let path = value[marker.len()..].trim();
    let path = if let Some(quoted) = path.strip_prefix('"') {
        let closing = quoted
            .find('"')
            .context("unterminated quoted Windows /LIBPATH linker argument")?;
        if !quoted[closing + 1..].trim().is_empty() {
            anyhow::bail!("ambiguous Windows /LIBPATH linker argument");
        }
        quoted[..closing].trim()
    } else {
        if path.contains('"') || path.chars().any(char::is_whitespace) {
            anyhow::bail!("ambiguous Windows /LIBPATH linker argument");
        }
        path
    };
    if path.is_empty() {
        anyhow::bail!("empty Windows /LIBPATH linker argument");
    }
    Ok(Some(path.to_string()))
}

fn fold_generic_linker_identity<H, Get>(
    hasher: &mut H,
    args: &RustcArgs,
    native_windows_msvc: bool,
    get_identity: Get,
) where
    H: KeyFold,
    Get: FnOnce(&RustcArgs) -> Option<String>,
{
    if args.is_executable_output()
        && args.emits_link()
        && !native_windows_msvc
        && let Some(linker_id) = get_identity(args)
    {
        hasher.update(b"linker:");
        hasher.update(linker_id.as_bytes());
        hasher.update(b"\n");
        tracing::trace!(
            "[key:{}] linker={}",
            args.crate_name.as_deref().unwrap_or("unknown"),
            linker_id
        );
    }
}

/// The file that runs when rustc starts the driver `linker`.
///
/// One of kache's own shims stands for the compiler it starts, the next one of
/// its name on PATH: the shim's bytes change with every kache release and say
/// nothing about that compiler. CMake records a shim by its full path. A path
/// with a directory gets each of `extensions` appended first, as Windows
/// starts `bin/gcc.exe` for `bin/gcc`.
fn started_link_driver(
    linker: &str,
    invocation: &InvocationEnv,
    extensions: &[&str],
) -> Option<PathBuf> {
    let behind_shims = |name: &str| {
        let dirs: Vec<PathBuf> = std::env::split_paths(&invocation.var_os("PATH")?)
            .filter_map(|dir| invocation.resolve(&dir))
            .collect();
        crate::compiler::shim::resolve_real_compiler_on(name, &dirs, None)
    };
    let path = Path::new(linker);
    if path.components().count() == 1 {
        return behind_shims(linker);
    }
    let path = invocation.resolve(path)?;
    let (dir, name) = (path.parent()?, path.file_name()?.to_str()?);
    if kache_shims::farm::has_marker(dir)
        || kache_shims::farm::resolves_to_kache(&path, None, &|path| path.canonicalize().ok())
    {
        return behind_shims(name);
    }
    crate::compiler::shim::candidate_names(dir, name, extensions)
        .into_iter()
        .rev()
        .find(|candidate| candidate.is_file())
        .or(Some(path))
}

/// Fold the driver `-C linker` names, by file name and content, into a link
/// that [`fold_native_link_runtime_identity_for`] does not describe: one for
/// another target, or on a host without a native identity.
///
/// The key leaves the driver's path out, and `linker:` holds only the first
/// line of its `--version`, which a wrapper script answers as the compiler it
/// runs does. cargo-zigbuild writes the glibc version it links for into its
/// wrapper, so a build for glibc 2.17 restored the program linked for 2.28.
/// The file name is keyed too, because Clang can take its target from the name
/// it is started under.
///
/// The `cc` on PATH adds nothing, so a link through it keeps its key. Another
/// name for the same file does not count as that `cc` here. Nor does a bare
/// name PATH does not hold: rustc has such tools in its sysroot, `rust-lld`
/// for one, and the rustc version stands for them. A driver that cannot be
/// read is an error, and the link passes through.
fn fold_cross_link_driver_for<H: KeyFold>(
    hasher: &mut H,
    args: &RustcArgs,
    rustc_version: &str,
    running_on_linux: bool,
    running_on_macos: bool,
    hash: impl Fn(&Path) -> Result<String>,
    invocation: &InvocationEnv,
) -> Result<()> {
    let Some(linker) = args.get_codegen_opt("linker") else {
        return Ok(());
    };
    if !args.is_executable_output() || !args.emits_link() {
        return Ok(());
    }
    let rustc_version = rustc_version_for_native_link(args, rustc_version, |rustc| {
        get_rustc_version_for(rustc, invocation)
    })?;
    let native_identity = rustc_host_triple(&rustc_version).is_some_and(|host| {
        args.target.as_deref().unwrap_or(host) == host
            && host.split('-').any(|component| {
                (running_on_linux && component == "linux")
                    || (running_on_macos && component == "darwin")
            })
    });
    if native_identity {
        return Ok(());
    }
    let extensions = crate::compiler::shim::executable_extensions(cfg!(windows));
    let Some(driver) = started_link_driver(linker, invocation, extensions) else {
        return Ok(());
    };
    if started_link_driver("cc", invocation, extensions).as_ref() == Some(&driver) {
        return Ok(());
    }
    let name = driver.file_name().unwrap_or_default();
    let digest =
        hash(&driver).with_context(|| format!("hashing the link driver {}", driver.display()))?;
    fold_field(hasher, b"link_driver_name.v1:", name.as_encoded_bytes());
    fold_field(hasher, b"link_driver.v1:", digest.as_bytes());
    tracing::trace!(
        "[key:{}] link_driver={} {}",
        args.crate_name.as_deref().unwrap_or("unknown"),
        name.to_string_lossy(),
        digest
    );
    Ok(())
}

/// Native Windows MSVC links use the complete toolchain/runtime identity below
/// as their sole linker signal. Folding the generic `cc --version` probe too
/// would make the key depend on an unrelated Unix-style driver that happens to
/// be on PATH.
fn is_native_windows_msvc_link<Load>(
    args: &RustcArgs,
    rustc_version: &str,
    running_on_windows: bool,
    load_version: Load,
) -> Result<bool>
where
    Load: FnOnce(&Path) -> Result<String>,
{
    if !running_on_windows || !args.is_executable_output() || !args.emits_link() {
        return Ok(false);
    }
    let rustc_version = rustc_version_for_native_link(args, rustc_version, load_version)?;
    let host = rustc_host_triple(&rustc_version)
        .context("wrapped rustc -vV output has no host triple; cannot key native Windows link")?;
    let effective_target = args.target.as_deref().unwrap_or(host);
    Ok(effective_target == host && crate::native_link_key::is_windows_msvc_target(host))
}

/// Fold the selected native Windows MSVC link identity into a linked-output
/// key. The probe is injected so the admission gate can be tested without a
/// Windows toolchain; production supplies the real tool/library discovery.
/// Argument admission and resource hashing stay in the shared fold.
#[cfg(test)]
fn fold_native_windows_msvc_identity<H, Probe>(
    hasher: &mut H,
    args: &RustcArgs,
    rustc_version: &str,
    running_on_windows: bool,
    probe: Probe,
) -> Result<()>
where
    H: KeyFold,
    Probe: FnOnce(Option<&Path>, &str, &str) -> Result<String>,
{
    let invocation = InvocationEnv::capture();
    fold_native_windows_msvc_identity_for(
        hasher,
        args,
        rustc_version,
        running_on_windows,
        &FileHasher::new_for(&invocation),
        |linker, architecture, host, _| {
            Ok(crate::native_link_key::WindowsMsvcIdentity {
                linker: probe(linker, architecture, host)?,
                compiler: "cl".into(),
                toolset: "14".into(),
                sdk: "10".into(),
                ucrt: "10".into(),
                architecture: architecture.into(),
                wrapper: None,
                manifest_tool: None,
                libraries: BTreeMap::new(),
            })
        },
        &invocation,
    )
}

fn fold_native_windows_msvc_identity_for<H, Probe>(
    hasher: &mut H,
    args: &RustcArgs,
    rustc_version: &str,
    running_on_windows: bool,
    file_hasher: &FileHasher<'_>,
    probe: Probe,
    invocation: &InvocationEnv,
) -> Result<()>
where
    H: KeyFold,
    Probe: FnOnce(
        Option<&Path>,
        &str,
        &str,
        &WindowsNativeLinkSearchDirs,
    ) -> Result<crate::native_link_key::WindowsMsvcIdentity>,
{
    if !running_on_windows || !args.is_executable_output() || !args.emits_link() {
        return Ok(());
    }
    let rustc_version = rustc_version_for_native_link(args, rustc_version, |rustc| {
        get_rustc_version_for(rustc, invocation)
    })?;
    let host = rustc_host_triple(&rustc_version)
        .context("wrapped rustc -vV output has no host triple; cannot key native Windows link")?;
    let effective_target = args.target.as_deref().unwrap_or(host);
    if effective_target != host {
        if crate::native_link_key::is_windows_msvc_target(effective_target) {
            anyhow::bail!(
                "cross-target Windows MSVC link identity is not modeled; passing through"
            );
        }
        return Ok(());
    }
    if !crate::native_link_key::is_windows_msvc_target(host) {
        return Ok(());
    }
    let architecture = crate::native_link_key::windows_msvc_architecture(host)
        .context("native Windows MSVC host has an unsupported architecture")?;
    let linker = args.get_codegen_opt("linker").map(Path::new);
    // rustc runs `rust-lld` as lld-link only for an lld-link flavor: one
    // given with `-C linker-flavor`, or inferred from the file stem, which
    // rustc compares case-sensitively. Otherwise it runs it without
    // `-flavor` and the link fails. The identity is the banner, the same as
    // a real lld-link's, so such a unit must not borrow that key.
    // `-C linker-features` can turn LLD off and is not modeled.
    if let Some(linker) = linker
        && crate::native_link_key::is_rust_lld(linker)
    {
        let as_lld_link = match args.get_codegen_opt("linker-flavor") {
            Some(flavor) => matches!(flavor, "lld-link" | "msvc-lld"),
            None => linker.file_stem().is_some_and(|stem| stem == "rust-lld"),
        };
        if !as_lld_link || args.get_codegen_opt("linker-features").is_some() {
            anyhow::bail!(
                "rustc may not run {} as lld-link; passing through",
                linker.display()
            );
        }
    }
    let search_dirs = windows_native_link_search_dirs(args)?;
    let identity = probe(linker, architecture, host, &search_dirs)
        .context("determining native Windows MSVC link identity")?;
    let identity = identity
        .with_default_libraries(&search_dirs.default_libraries)?
        .encode();
    let identity =
        windows_link_identity_with_argument_files(identity, &search_dirs.files, file_hasher)?;
    fold_windows_link_argument_order(hasher, args);
    fold_field(&mut *hasher, b"host_windows_msvc.v1:", identity.as_bytes());
    tracing::trace!(
        "[key:{}] host_windows_msvc={}",
        args.crate_name.as_deref().unwrap_or("unknown"),
        identity.replace('\n', ",")
    );
    Ok(())
}

/// The files a native Linux link through `driver` depends on beyond its
/// inputs, by content: the CRT objects and libc it places and, for a driver
/// other than the `cc` on PATH, the driver itself. `-C linker` names that
/// driver and the key leaves its path out (`codegen_inputs`), and `linker:`
/// folds only its `--version` banner, which a wrapper script answers as the
/// compiler it wraps does: two wrappers that link differently (one adding
/// `-no-pie`, one asking for RELR relocations) shared one key, and a build
/// restored the programs the other linked. The plain `cc` keeps its key (no
/// key bump: the goldens link through it); another driver's key changes once.
fn native_linux_link_objects_for(
    memo_dir: &Path,
    driver: &Path,
    hash: impl Fn(&Path) -> Result<String>,
    search: &crate::native_link_key::DriverSearch,
    invocation: &InvocationEnv,
) -> Result<BTreeMap<String, String>> {
    let mut objects = crate::native_link_key::probe_linux_crt_objects_memoized_for(
        memo_dir, driver, &hash, search, invocation,
    )?;
    if !is_path_cc(driver, invocation) {
        objects.insert("link_driver".to_owned(), hash(driver)?);
    }
    Ok(objects)
}

/// What a native macOS link folds as its SDK identity: `sdk_identity` and,
/// for a driver other than the `cc` on PATH, the driver's content hash. As on
/// Linux, `-C linker` names the driver, the key leaves its path out, and
/// `linker:` folds only its `--version` banner, which a wrapper script around
/// `cc` forwards unchanged. A build whose wrapper made clang run another
/// linker (`--ld-path`) restored the program the default linker had made
/// (#1966). A driver that does not resolve or hash passes the link through.
/// The plain `cc` keeps its key (no key bump); another driver's key changes
/// once.
fn native_macos_link_identity_for(
    sdk_identity: String,
    args: &RustcArgs,
    hash: impl FnOnce(&Path) -> Result<String>,
    invocation: &InvocationEnv,
) -> Result<String> {
    let driver = resolve_link_driver_for(args, invocation)
        .context("native macOS link has no cc/linker driver; cannot key the link")?;
    let mut identity = sdk_identity;
    if !is_path_cc(&driver, invocation) {
        identity.push_str("\nlink_driver=");
        identity.push_str(&hash(&driver).context("hashing the native macOS link driver")?);
    }
    Ok(identity)
}

/// Whether `driver` is the `cc` a bare name finds on the client's PATH,
/// symlinks followed: the driver a link without `-C linker` runs.
fn is_path_cc(driver: &Path, env: &InvocationEnv) -> bool {
    let Some(cc) = env.resolve_program(Path::new("cc")) else {
        return false;
    };
    // A path that does not resolve is not known to be that `cc`, so its bytes
    // are keyed (or the hash fails and the link passes through).
    match (std::fs::canonicalize(driver), std::fs::canonicalize(&cc)) {
        (Ok(driver), Ok(cc)) => driver == cc,
        _ => false,
    }
}

pub(crate) fn resolve_link_driver_for(args: &RustcArgs, env: &InvocationEnv) -> Option<PathBuf> {
    let linker = args.get_codegen_opt("linker").unwrap_or("cc");
    env.resolve_program(Path::new(linker))
}

fn is_libc_version(version: &str) -> bool {
    let mut parts = version.split('.');
    let Some(major) = parts.next() else {
        return false;
    };
    let Some(minor) = parts.next() else {
        return false;
    };
    !major.is_empty()
        && !minor.is_empty()
        && major.bytes().all(|b| b.is_ascii_digit())
        && minor.bytes().all(|b| b.is_ascii_digit())
        && parts.all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
}

fn parse_getconf_gnu_libc(stdout: &str) -> Option<String> {
    let mut fields = stdout.split_whitespace();
    let family = fields.next()?;
    let version = fields.next()?;
    if family == "glibc" && is_libc_version(version) && fields.next().is_none() {
        Some(version.to_string())
    } else {
        None
    }
}

fn parse_ldd_libc(text: &str) -> Option<(LinuxLibcFamily, String)> {
    let lower = text.to_ascii_lowercase();
    if lower.contains("musl") {
        let version = text.lines().find_map(|line| {
            let mut fields = line.split_whitespace();
            if !fields.next()?.eq_ignore_ascii_case("version") {
                return None;
            }
            let version = fields.next()?;
            is_libc_version(version).then(|| version.to_string())
        })?;
        return Some((LinuxLibcFamily::Musl, version));
    }

    if lower.contains("glibc") || lower.contains("gnu libc") || lower.contains("gnu c library") {
        let first_line = text.lines().find(|line| !line.trim().is_empty())?;
        let version = first_line
            .split_whitespace()
            .rev()
            .find(|field| is_libc_version(field))?;
        return Some((LinuxLibcFamily::Gnu, version.to_string()));
    }
    None
}

/// Probe the runtime libc selected by a native Linux toolchain.
///
/// GNU's `getconf` provides the stable, distro-independent version signal
/// requested by #127. `ldd --version` is a fallback for minimal GNU systems and
/// the primary musl signal. A family mismatch or unparseable result fails
/// closed; the caller then treats the compile as uncacheable.
#[cfg(all(test, target_os = "linux"))]
fn probe_linux_libc_signature(expected: LinuxLibcFamily) -> Result<String> {
    probe_linux_libc_signature_for(expected, &InvocationEnv::capture())
}

fn probe_linux_libc_signature_for(
    expected: LinuxLibcFamily,
    env: &InvocationEnv,
) -> Result<String> {
    let _trace = crate::phase_trace::phase("native_libc_signature");
    if expected == LinuxLibcFamily::Gnu
        && let Ok(mut command) = env.command("getconf")
        && let Ok(output) = command
            .arg("GNU_LIBC_VERSION")
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .invocation_output()
        && output.status.success()
        && let Some(version) = parse_getconf_gnu_libc(&String::from_utf8_lossy(&output.stdout))
    {
        return Ok(version);
    }

    if let Ok(mut command) = env.command("ldd")
        && let Ok(output) = command
            .arg("--version")
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .invocation_output()
    {
        // musl commonly writes its banner to stderr (and may return non-zero),
        // so parse both streams before considering the exit status.
        let text = format!(
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        if let Some((family, version)) = parse_ldd_libc(&text)
            && family == expected
        {
            return Ok(version);
        }
    }

    anyhow::bail!(
        "unable to identify native Linux {} (tried getconf/ldd)",
        expected.key_name()
    )
}

/// The linker a native Linux link runs, placed through its driver (#1663).
///
/// The link's own `-fuse-ld`, `--ld-path` and `-B` arguments select it. When
/// rustc links through its bundled `rust-lld` ([`rustc_defaults_to_bundled_lld`]),
/// rustc's `gcc-ld` directory and `lld` come first, as rustc passes them
/// ahead of the link arguments. `memo` is the directory that remembers the
/// placement and what this driver already answered for this key.
pub(crate) fn native_linker_for(
    args: &RustcArgs,
    rustc_version: &str,
    driver: &Path,
    memo: Option<(&Path, &crate::native_link_key::DriverSearch)>,
    env: &InvocationEnv,
) -> Result<PathBuf> {
    let mut selection = crate::native_link_key::LinkerSelection::of(args)?;
    if rustc_defaults_to_bundled_lld(args, rustc_version)
        && let Some(gcc_ld) = bundled_gcc_ld_dir(args, rustc_version, env)
    {
        selection = selection.with_bundled_lld(gcc_ld);
    }
    match memo {
        Some((dir, search)) => {
            crate::native_link_key::place_linker_memoized_for(dir, driver, &selection, search, env)
        }
        None => crate::native_link_key::place_linker(driver, &selection, env),
    }
}

/// Whether rustc links through its bundled `rust-lld`: the default on
/// x86_64-unknown-linux-gnu since Rust 1.90, unless the invocation sets the
/// linker features, flavor or self-contained mode itself. A wrong guess keys
/// a linker the link does not run: an unused system linker (extra misses),
/// or rustc's bundled one, which the rustc version already pins, in place of
/// the system one, leaving a system linker upgrade unkeyed as before #1663.
fn rustc_defaults_to_bundled_lld(args: &RustcArgs, rustc_version: &str) -> bool {
    args.target
        .as_deref()
        .or_else(|| rustc_host_triple(rustc_version))
        == Some("x86_64-unknown-linux-gnu")
        && rustc_release_at_least(rustc_version, (1, 90))
        && ["linker-features", "linker-flavor", "link-self-contained"]
            .iter()
            .all(|option| args.get_codegen_opt(option).is_none())
}

fn rustc_release_at_least(rustc_version: &str, at_least: (u64, u64)) -> bool {
    rustc_version
        .lines()
        .find_map(|line| line.strip_prefix("release: "))
        .and_then(|release| {
            let mut parts = release.split(['.', '-']);
            Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
        })
        .is_some_and(|release: (u64, u64)| release >= at_least)
}

/// rustc's `gcc-ld` directory, when it holds the `ld.lld` rustc links with.
fn bundled_gcc_ld_dir(
    args: &RustcArgs,
    rustc_version: &str,
    env: &InvocationEnv,
) -> Option<PathBuf> {
    let host = rustc_host_triple(rustc_version)?;
    let dir = get_rustc_sysroot_for(args, env)?
        .join("lib")
        .join("rustlib")
        .join(host)
        .join("bin")
        .join("gcc-ld");
    dir.join("ld.lld").is_file().then_some(dir)
}

/// Get linker identity string for cache key, with file-based caching.
#[cfg(all(test, unix))]
fn get_linker_identity(args: &RustcArgs) -> Option<String> {
    get_linker_identity_for(args, &InvocationEnv::capture())
}

pub(crate) fn get_linker_identity_for(args: &RustcArgs, env: &InvocationEnv) -> Option<String> {
    let _trace = crate::phase_trace::phase("linker_identity");
    let linker = args.get_codegen_opt("linker").unwrap_or("cc");
    let resolved = env.resolve_program(Path::new(linker))?;

    // A forwarding driver can select a different compiler without changing
    // its own binary. Keep the warm path free of version subprocesses.
    let mut selection = blake3::Hasher::new();
    fold_field(
        &mut selection,
        b"driver",
        resolved.as_os_str().as_encoded_bytes(),
    );
    if let Some(cwd) = env.cwd() {
        fold_field(&mut selection, b"cwd", cwd.as_os_str().as_encoded_bytes());
    }
    for name in ["PATH", "CC"] {
        if let Some(value) = env.var_os(name) {
            fold_field(&mut selection, name.as_bytes(), value.as_encoded_bytes());
        }
    }
    let prefix = format!("linker-ver-{}", selection.finalize().to_hex());
    if let Some(cached) = read_tool_version_cache_for(&resolved, &prefix, env) {
        return Some(cached);
    }

    let output = env
        .command(&resolved)
        .ok()?
        .arg("--version")
        .invocation_output()
        .ok()?;

    let version = String::from_utf8_lossy(&output.stdout);
    let first_line = version.lines().next()?.to_string();
    write_tool_version_cache_for(&resolved, &prefix, &first_line, env);
    Some(first_line)
}

/// The first file named `name` in `path_var` that a spawn could run: on
/// Unix, one with an execute bit, as `execvp` skips the others.
#[cfg(all(test, unix))]
fn resolve_in(name: &str, path_var: &OsStr) -> Option<std::path::PathBuf> {
    std::env::split_paths(path_var)
        .map(|dir| dir.join(name))
        .find(|p| runnable_file(p))
}

#[cfg(all(test, unix))]
fn runnable_file(path: &Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        metadata.is_file()
    }
}

/// The file a spawn of `binary` runs: on Unix a bare name is searched on
/// `path_var` as `execvp` would, anything with a directory is left as it is.
/// Cargo hands the wrapper a bare `rustc` when a toolchain's `bin` directory
/// is on PATH without rustup's proxy, and canonicalizing that name against
/// the working directory fails. Windows searches the wrapper's own directory
/// and adds `.exe` first, so a bare name there is not resolved and the
/// caller runs the tool as before.
#[cfg(all(test, unix))]
fn program_path<'a>(binary: &'a Path, path_var: Option<&OsStr>) -> Option<Cow<'a, Path>> {
    let mut components = binary.components();
    match (components.next(), components.next()) {
        (Some(std::path::Component::Normal(name)), None) => {
            bare_program_path(name, path_var).map(Cow::Owned)
        }
        _ => Some(Cow::Borrowed(binary)),
    }
}

/// One function with a cfg block per platform, so the Linux mutation lane
/// mutates the body it compiles and tests.
#[cfg(all(test, unix))]
fn bare_program_path(name: &OsStr, path_var: Option<&OsStr>) -> Option<std::path::PathBuf> {
    #[cfg(unix)]
    {
        resolve_in(name.to_str()?, path_var?)
    }
    #[cfg(not(unix))]
    {
        let _ = (name, path_var);
        None
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, unix))]
mod tool_probe_snapshot_tests {
    use super::*;

    #[test]
    fn relative_path_probes_and_memos_stay_with_their_invocation() {
        let root = tempfile::tempdir().unwrap();
        let cache = root.path().join("cache");
        let mut invocations = Vec::new();
        for name in ["first", "second"] {
            let cwd = root.path().join(name);
            std::fs::create_dir_all(cwd.join("bin")).unwrap();
            kache_fs::testutil::write_executable(
                &cwd.join("bin/rustc"),
                "#!/bin/sh\nprintf 'probe\\n' >> calls.log\ncase \"$1\" in\n--version) printf 'rustc %s\\ncommit-hash: %s-commit\\nhost: fixture-host\\n' \"$PROBE_TOKEN\" \"$PROBE_TOKEN\" ;;\n--print) printf '%s/sysroot-%s\\n' \"$PWD\" \"$PROBE_TOKEN\" ;;\n*) exit 1 ;;\nesac\n",
            );
            let env = InvocationEnv::from_parts(
                [
                    ("PATH", std::ffi::OsString::from("bin")),
                    ("KACHE_CACHE_DIR", cache.clone().into_os_string()),
                    ("RUSTUP_HOME", ".rustup".into()),
                    ("PROBE_TOKEN", name.into()),
                ],
                Some(cwd.clone()),
                Some(cwd.join("home")),
                root.path().to_path_buf(),
            );
            invocations.push((cwd, env, name));
        }
        let argv = ["rustc", "--crate-name", "fixture", "lib.rs"].map(String::from);
        for (cwd, env, name) in &invocations {
            let parsed = RustcArgs::parse_for(&argv, env).unwrap();
            let version = get_rustc_version_for(Path::new("rustc"), env).unwrap();
            assert!(version.starts_with(&format!("rustc {name}\n")));
            assert_eq!(
                get_rustc_commit_hash_for(Path::new("rustc"), env),
                Some(format!("{name}-commit"))
            );
            let sysroot = cwd.canonicalize().unwrap().join(format!("sysroot-{name}"));
            assert_eq!(get_rustc_sysroot_for(&parsed, env), Some(sysroot.clone()));
            assert_eq!(get_rustc_sysroot_for(&parsed, env), Some(sysroot));
            assert_eq!(
                get_rustc_version_for(Path::new("rustc"), env).unwrap(),
                version
            );
            assert_eq!(
                std::fs::read_to_string(cwd.join("calls.log")).unwrap(),
                "probe\nprobe\n"
            );
            assert_eq!(rustup_home_for(env), Some(cwd.join(".rustup")));
        }
        let first = tool_version_cache_path_for(Path::new("rustc"), "rustc-ver", &invocations[0].1)
            .unwrap();
        let second =
            tool_version_cache_path_for(Path::new("rustc"), "rustc-ver", &invocations[1].1)
                .unwrap();
        assert_ne!(first, second);
        assert_eq!(first.parent(), Some(cache.join("probes").as_path()));
        assert_eq!(second.parent(), first.parent());

        // The same compiler path can change selection without its metadata
        // changing. Both client env and nearest toolchain files invalidate it.
        let (cwd, original, _) = &invocations[0];
        let mut changed = original.clone();
        changed.set("RUSTUP_TOOLCHAIN", "nightly");
        changed.set("PROBE_TOKEN", "nightly");
        assert!(
            get_rustc_version_for(Path::new("rustc"), &changed)
                .unwrap()
                .starts_with("rustc nightly\n")
        );
        std::fs::write(
            cwd.join("rust-toolchain.toml"),
            "[toolchain]\nchannel='beta'\n",
        )
        .unwrap();
        changed.set("PROBE_TOKEN", "beta");
        assert!(
            get_rustc_version_for(Path::new("rustc"), &changed)
                .unwrap()
                .starts_with("rustc beta\n")
        );
        assert_eq!(
            std::fs::read_to_string(cwd.join("calls.log")).unwrap(),
            "probe\nprobe\nprobe\nprobe\n"
        );
    }
}
