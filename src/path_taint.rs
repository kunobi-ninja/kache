//! Checkout paths left in a cache key.
//!
//! [`PathNormalizer::normalize`](crate::path_normalizer::PathNormalizer::normalize)
//! replaces the roots it knows with sentinels before a key input is hashed,
//! so another checkout of the same commit computes the same key. An input
//! hashed without it keeps the literal path, and every other checkout misses.
//! [`TaintScan`] looks for this invocation's own roots
//! ([`PathNormalizer::checkout_roots`](crate::path_normalizer::PathNormalizer::checkout_roots))
//! in the bytes each key field hashes, and the event names the fields that
//! hold one (`path_tainted_fields`).
//!
//! Some values keep a checkout path in the key on purpose: an environment
//! variable rustc tracks whose value kache keeps literal, because the crate
//! builds it into its output, such as `env!("CARGO_MANIFEST_DIR")` (#167), or
//! because kache has no proof that it does not. The key then differs per
//! checkout. The scan reports those apart, per variable and with the reason
//! ([`PathTaints::kept`]), so a consumer can tell them from a path that got
//! past the mapping ([`PathTaints::tainted`]).
//!
//! A root is matched as a whole path within one hasher update: the bytes
//! before it must not continue a name or another path, and the byte after it
//! must end the root or start a component below it. The start of an update
//! counts as a boundary, as the key folds each value in an update of its own.

use crate::events::{PathKeptEnvDep, PathKeptReason};
use memchr::memmem::Finder;
use std::collections::{BTreeMap, BTreeSet};

/// One spelling of a checkout root.
struct Spelling {
    finder: Finder<'static>,
    root: &'static str,
}

/// How [`TaintScan::scan`] records the roots it finds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ScanAs {
    /// Under the key field: a path that got past the mapping.
    Tainted,
    /// Under this environment variable: a path the key keeps on purpose, for
    /// this reason.
    Kept(String, PathKeptReason),
    /// Not at all: a value that is the same in every checkout.
    Skipped,
}

/// The checkout roots a key holds after normalization.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PathTaints {
    /// Each key field holding a root that got past the mapping, with its roots.
    pub tainted: BTreeMap<String, Vec<String>>,
    /// Each environment variable whose value the key keeps literal on
    /// purpose, with the reason and the roots it holds.
    pub kept: BTreeMap<String, PathKeptEnvDep>,
}

/// Finds this invocation's checkout roots in the bytes a key hashes.
pub(crate) struct TaintScan {
    /// Longest first, so a path is credited to the most specific root that
    /// holds it.
    spellings: Vec<Spelling>,
    /// No update shorter than the shortest spelling can hold a root.
    shortest: usize,
    found: BTreeMap<&'static str, BTreeSet<&'static str>>,
    kept: BTreeMap<String, (PathKeptReason, BTreeSet<&'static str>)>,
    scan_as: ScanAs,
}

impl TaintScan {
    /// A scan for `roots`, each a spelling and the name of its root. Of two
    /// identical spellings the first names the root.
    pub(crate) fn new(mut roots: Vec<(String, &'static str)>) -> Self {
        roots.retain(|(spelling, _)| !spelling.is_empty());
        roots.sort_by_key(|(spelling, _)| std::cmp::Reverse(spelling.len()));
        let mut seen = std::collections::HashSet::new();
        roots.retain(|(spelling, _)| seen.insert(spelling.clone()));
        let shortest = roots
            .iter()
            .map(|(spelling, _)| spelling.len())
            .min()
            .unwrap_or(usize::MAX);
        Self {
            spellings: roots
                .into_iter()
                .map(|(spelling, root)| Spelling {
                    finder: Finder::new(spelling.as_bytes()).into_owned(),
                    root,
                })
                .collect(),
            shortest,
            found: BTreeMap::new(),
            kept: BTreeMap::new(),
            scan_as: ScanAs::Tainted,
        }
    }

    /// Record what the following updates hold as `scan_as` says, until the
    /// next call.
    pub(crate) fn scan_as(&mut self, scan_as: ScanAs) {
        self.scan_as = scan_as;
    }

    /// Look for a root in `bytes`, which the key hashes into `field`.
    pub(crate) fn scan(&mut self, field: &'static str, bytes: &[u8]) {
        if bytes.len() >= self.shortest && self.scan_as != ScanAs::Skipped {
            // Start offsets already credited to a longer root. A root inside
            // another shares its start, so the outer one is not named too.
            let mut credited: Vec<usize> = Vec::new();
            for spelling in &self.spellings {
                let len = spelling.finder.needle().len();
                for start in spelling.finder.find_iter(bytes) {
                    if credited.contains(&start)
                        || !starts_path(&bytes[..start])
                        || !ends_path(spelling.finder.needle(), bytes.get(start + len).copied())
                    {
                        continue;
                    }
                    credited.push(start);
                    let roots = match &self.scan_as {
                        ScanAs::Kept(var, reason) => {
                            &mut self
                                .kept
                                .entry(var.clone())
                                .or_insert_with(|| (*reason, BTreeSet::new()))
                                .1
                        }
                        _ => self.found.entry(field).or_default(),
                    };
                    roots.insert(spelling.root);
                }
            }
        }
    }

    /// Each field and each kept variable that held a root, with its roots.
    pub(crate) fn into_taints(self) -> PathTaints {
        fn names(roots: BTreeSet<&'static str>) -> Vec<String> {
            roots.into_iter().map(str::to_string).collect()
        }
        PathTaints {
            tainted: self
                .found
                .into_iter()
                .map(|(field, roots)| (field.to_string(), names(roots)))
                .collect(),
            kept: self
                .kept
                .into_iter()
                .map(|(var, (reason, roots))| {
                    let roots = names(roots);
                    (var, PathKeptEnvDep { reason, roots })
                })
                .collect(),
        }
    }
}

/// A byte that continues a file or directory name.
fn is_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(byte, b'.' | b'_' | b'-' | b'~' | b'+')
        || !byte.is_ascii()
}

/// Can a path start after `before`, the bytes of the update ahead of it?
/// Not inside a name or another path (`<WORKSPACE>/w/a`, `/x/w/a`), except
/// right after a joined search-path flag (`-L/w/a`) or a verbatim prefix
/// (`\\?\C:\w`).
fn starts_path(before: &[u8]) -> bool {
    let Some(&previous) = before.last() else {
        return true;
    };
    if !is_name_byte(previous) && !matches!(previous, b'/' | b'\\' | b'>') {
        return true;
    }
    [b"-I", b"-L", b"-F", b"-B"]
        .iter()
        .any(|flag| before.ends_with(*flag))
        || before.ends_with(br"\\?\")
        || before.ends_with(b"//?/")
}

/// Does `root` end before `next`, the byte after it? Only where its last
/// component ends. A root that ends in a separator, such as `/` or `D:\`,
/// ends there whatever follows.
fn ends_path(root: &[u8], next: Option<u8>) -> bool {
    root.ends_with(b"/") || root.ends_with(b"\\") || next.is_none_or(|next| !is_name_byte(next))
}

#[cfg(test)]
mod tests;
