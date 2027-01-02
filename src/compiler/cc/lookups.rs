//! Which file each include of a read set finds.
//!
//! A memo names the files a compile read. Their bytes can all be unchanged
//! while a header that appears in front of one of them takes its place. The
//! proof kept beside a memo holds every include operand of those files, and a
//! digest of the directories that supply each one. The memo stands while the
//! same operands get the same answers. A changed answer does not say that the
//! compile reads something else, only that the preprocessor has to be asked.
//!
//! None of this reaches the artifact key.

use super::*;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

/// Bump when the answers to the same operands change meaning. Proofs of version
/// 1 were also kept for a read set that no answers can vouch for.
const LOOKUPS_SCHEMA: &[u8] = b"cc-include-lookups.v2\0";

/// The include operands of a read set. Depends on the files' bytes alone, so
/// checkouts share it.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct IncludeOperands {
    /// Every name below, once and sorted. The rest refers to it by index.
    names: Vec<String>,
    /// Names looked up through the search path only.
    angled: Vec<u32>,
    /// One per distinct content of the read set, as they first come up in it.
    headers: Vec<HeaderOperands>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct HeaderOperands {
    /// Names that can be found beside the header itself.
    quoted: Vec<u32>,
    /// `#include_next` names, which any search directory can supply.
    next: Vec<u32>,
    computed: Computed,
}

/// Includes whose operand is not a literal name.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
enum Computed {
    #[default]
    None,
    Include,
    /// The header also uses `#include_next`, maybe with that operand.
    IncludeNext,
}

/// The distinct content hashes in `contents`, numbered as they first come up.
/// Their own order would differ between checkouts whose headers spell the
/// checkout's path.
fn distinct(contents: &[String]) -> foldhash::HashMap<&str, usize> {
    let mut numbers = foldhash::HashMap::default();
    for content in contents {
        let next = numbers.len();
        numbers.entry(content.as_str()).or_insert(next);
    }
    numbers
}

impl IncludeOperands {
    /// The operands of the files whose content hashes and scans are `scans`.
    pub(super) fn collect(scans: &[(String, CcParsedScan)]) -> Result<Self> {
        #[derive(Default)]
        struct Named<'a> {
            quoted: BTreeSet<&'a str>,
            next: BTreeSet<&'a str>,
            computed: Computed,
        }
        let mut angled = BTreeSet::new();
        let mut headers = Vec::new();
        let mut seen = HashSet::new();
        for (content, scan) in scans {
            if !seen.insert(content.as_str()) {
                continue;
            }
            let scan = scan
                .as_ref()
                .as_ref()
                .context("cc: the includes of a header cannot be read")?;
            let mut named = Named::default();
            for (name, quoted) in scan.includes.iter().chain(&scan.climbing_includes) {
                if *quoted {
                    named.quoted.insert(name.as_str());
                } else {
                    angled.insert(name.as_str());
                }
            }
            for name in scan.next_includes.iter().chain(&scan.climbing_next) {
                named.next.insert(name.as_str());
                // In a file no search directory led to, such as the source,
                // it is an ordinary include.
                named.quoted.insert(name.as_str());
            }
            named.computed = match (scan.computed_include, scan.searches_next) {
                (false, _) => Computed::None,
                (true, false) => Computed::Include,
                (true, true) => Computed::IncludeNext,
            };
            headers.push(named);
        }
        let names = headers
            .iter()
            .flat_map(|header| &header.quoted)
            .chain(&angled)
            .copied()
            .collect::<BTreeSet<_>>();
        let index = names
            .iter()
            .zip(0u32..)
            .map(|(name, index)| (*name, index))
            .collect::<foldhash::HashMap<_, _>>();
        let indexes = |names: &BTreeSet<&str>| names.iter().map(|name| index[name]).collect();
        Ok(Self {
            angled: indexes(&angled),
            headers: headers
                .iter()
                .map(|header| HeaderOperands {
                    quoted: indexes(&header.quoted),
                    next: indexes(&header.next),
                    computed: header.computed,
                })
                .collect(),
            names: names.into_iter().map(str::to_owned).collect(),
        })
    }

    fn indexes_are_valid(&self) -> bool {
        self.headers
            .iter()
            .flat_map(|header| header.quoted.iter().chain(&header.next))
            .chain(&self.angled)
            .all(|name| (*name as usize) < self.names.len())
    }
}

/// What a memo row keeps.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct Proof {
    pub(super) operands: IncludeOperands,
    /// [`contents_digest`] of the files the operands are from. A memo also
    /// answers for a checkout whose headers spell another path, and their
    /// operands can too.
    pub(super) contents: String,
    /// Digests of the answers under which a compile reads what the memo says.
    /// None when no answers can say so.
    pub(super) answers: Vec<String>,
}

pub(super) fn contents_digest(contents: &[String]) -> String {
    let mut hasher = blake3::Hasher::new();
    for content in contents {
        hasher.update(content.as_bytes());
        hasher.update(b"\0");
    }
    hasher.finalize().to_hex().to_string()
}

/// How many answers a proof keeps. Checkouts share a memo, and ones that
/// differ in a header no unit reads answer differently for the same read set.
const ACCEPTED_ANSWERS: usize = 16;

/// `answers` with `new` first. Each digest covers the memo, the operands and
/// what they find, and was accepted after a run that read the memo's files, so
/// each stands on its own.
pub(super) fn accept(new: &str, answers: &[String]) -> Vec<String> {
    std::iter::once(new)
        .chain(answers.iter().map(String::as_str).filter(|old| *old != new))
        .take(ACCEPTED_ANSWERS)
        .map(str::to_owned)
        .collect()
}

impl Proof {
    /// Compressed, because names and indexes repeat and a large build keeps
    /// tens of thousands of these.
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        Ok(zstd::encode_all(serde_json::to_vec(self)?.as_slice(), 3)?)
    }

    pub(super) fn decode(proof: &[u8]) -> Result<Self> {
        let proof: Self = serde_json::from_slice(&zstd::decode_all(proof)?)?;
        anyhow::ensure!(
            proof.operands.indexes_are_valid(),
            "cc: an include proof names an operand it does not hold"
        );
        Ok(proof)
    }
}

/// Which part of the search path a directory comes from, in search order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Group {
    Quote,
    User,
    UserEnv,
    System,
    /// Environment and driver directories. Compilers differ in which of them
    /// they use and in what order.
    Toolchain,
    After,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SearchDir {
    path: PathBuf,
    /// Names the directory in the answers. Checkouts that pass the same
    /// directories in another order agree on it.
    place: u32,
    group: Group,
    /// The compiler searches it where the command line puts it.
    ordered: bool,
}

/// Where an invocation looks for includes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct IncludeSearch {
    cwd: PathBuf,
    /// `-iquote`, for quoted names only.
    quote: Vec<SearchDir>,
    dirs: Vec<SearchDir>,
    /// `-include`, `-imacros` and `/FI` operands.
    forced: Vec<String>,
    /// A quoted name is also looked up beside every file that is still being
    /// included, as MSVC does.
    include_stack: bool,
    prefix_maps: Vec<CcPrefixMap>,
    sources: Vec<PathBuf>,
    sysroots: Vec<PathBuf>,
    /// The compiler's own directory, if it is one that names a system header
    /// by where its links lead. Empty when it was not found.
    real_names: Option<PathBuf>,
}

impl IncludeSearch {
    /// `canonical` is `parsed` with its `-I` directories in the order the
    /// memo key uses. `driver_dirs` are directories only the driver names. A
    /// header found in one it does not name is taken for one from elsewhere.
    pub(super) fn new(
        parsed: &CcArgs,
        canonical: &CcArgs,
        driver_dirs: &[PathBuf],
        include_stack: bool,
    ) -> Result<Self> {
        let cwd = parsed
            .invocation_env
            .cwd()
            .context("cc invocation has no working directory")?;
        let sysroots = ["-isysroot", "--sysroot"]
            .into_iter()
            .filter_map(|flag| cc_flag_dir_values(&parsed.rest, flag).pop())
            .map(PathBuf::from)
            .chain(parsed.invocation_env.var_os("SDKROOT").map(PathBuf::from))
            .filter(|root| !root.as_os_str().is_empty())
            .map(|root| absolutize_path(cwd, &root))
            .collect::<Vec<_>>();
        let sysroot = sysroots.first().map_or(Path::new("/"), PathBuf::as_path);
        let guessed = std::cell::RefCell::new(HashSet::new());
        let user = |value: &Path| {
            let paths = search_paths(cwd, sysroot, value);
            if paths.len() > 1 {
                guessed.borrow_mut().extend(paths.iter().cloned());
            }
            paths
        };
        let flag = |flags: &[&str]| {
            flags
                .iter()
                .flat_map(|flag| cc_flag_dir_values(&parsed.rest, flag))
                .flat_map(|value| user(Path::new(value)))
                .collect::<Vec<_>>()
        };
        let env = |names: &[&str]| {
            names
                .iter()
                .filter_map(|name| parsed.invocation_env.var_os(name))
                .flat_map(|value| std::env::split_paths(&value).collect::<Vec<_>>())
                .map(|path| absolutize_path(cwd, &path))
                .collect::<Vec<_>>()
        };
        // A compiler ignores an `-I` that names one of its own directories
        // and searches it where it would anyway, so its place in the command
        // line says nothing.
        let ordered = |group: Group, path: &Path| {
            matches!(group, Group::Quote | Group::User | Group::System)
                && !cc_system_path(&path.to_string_lossy())
                && !sysroots.iter().any(|root| path.starts_with(root))
                && !guessed.borrow().contains(path)
        };
        let toolchain = env(&[
            "C_INCLUDE_PATH",
            "CPLUS_INCLUDE_PATH",
            "OBJC_INCLUDE_PATH",
            "OBJCPLUS_INCLUDE_PATH",
        ])
        .into_iter()
        .chain(flag(&["/imsvc", "-imsvc", "/external:I", "-external:I"]))
        .chain(env(&["INCLUDE", "EXTERNAL_INCLUDE"]))
        .chain(driver_dirs.iter().map(|dir| absolutize_path(cwd, dir)))
        .collect();
        let mut places = foldhash::HashMap::<PathBuf, u32>::default();
        let mut place = |path: &Path| {
            let next = places.len() as u32;
            *places.entry(path.to_path_buf()).or_insert(next)
        };
        for include in &canonical.includes {
            for path in user(include) {
                place(&path);
            }
        }
        let mut dirs = Vec::new();
        for (group, paths) in [
            (
                Group::User,
                parsed.includes.iter().flat_map(|dir| user(dir)).collect(),
            ),
            (Group::UserEnv, env(&["CPATH"])),
            (Group::System, flag(&["-isystem"])),
            (Group::Toolchain, toolchain),
            (Group::After, flag(&["-idirafter"])),
        ] {
            let mut seen = HashSet::new();
            for path in paths {
                if seen.insert(path.clone()) {
                    dirs.push(SearchDir {
                        place: place(&path),
                        ordered: ordered(group, &path),
                        group,
                        path,
                    });
                }
            }
        }
        let quote = flag(&["-iquote"])
            .into_iter()
            .zip(0u32..)
            .map(|(path, place)| SearchDir {
                place,
                ordered: ordered(Group::Quote, &path),
                group: Group::Quote,
                path,
            })
            .collect();
        Ok(Self {
            cwd: cwd.to_path_buf(),
            quote,
            dirs,
            forced: forced_includes(&parsed.rest, parsed.family.dialect()),
            include_stack,
            prefix_maps: Vec::new(),
            sources: cc_absolute_sources(parsed, cwd),
            sysroots,
            real_names: None,
        })
    }

    /// `prefix_maps` are those the memo names its inputs under.
    pub(super) fn with_prefix_maps(mut self, prefix_maps: &[CcPrefixMap]) -> Self {
        self.prefix_maps = prefix_maps.to_vec();
        self
    }

    /// GCC names a system header by its real path when that is shorter; Clang
    /// keeps the path it searched.
    pub(super) fn with_compiler(mut self, parsed: &CcArgs, version_line: &str) -> Self {
        if parsed.family.dialect() == Dialect::Gnu && !version_line.contains("clang") {
            let compiler = parsed
                .invocation_env
                .resolve_program(Path::new(&parsed.program))
                .and_then(|program| program.canonicalize().ok());
            let prefix = compiler.as_deref().and_then(|path| path.parent()?.parent());
            self.real_names = Some(prefix.unwrap_or(Path::new("")).to_path_buf());
        }
        self
    }

    /// Whether the toolchain owns `home`. Kache does not know all the
    /// directories a compiler searches by itself.
    fn is_toolchain(&self, home: &Path) -> bool {
        let raw = home.to_string_lossy();
        let compiler = self
            .real_names
            .as_ref()
            .filter(|prefix| !self.cwd.starts_with(prefix));
        (cc_system_path(&raw) && cc_mapped_path(home, &self.prefix_maps) == raw)
            || self
                .sysroots
                .iter()
                .chain(compiler)
                .any(|root| home.starts_with(root))
    }

    /// Whether a file read in `home` has no path below a search directory, and
    /// the memo names the same file for every checkout.
    fn is_elsewhere(&self, home: &Path) -> bool {
        let mut roots = self.quote.iter().chain(&self.dirs);
        let raw = home.to_string_lossy();
        !roots.any(|dir| home.starts_with(&dir.path))
            && !cc_system_path(&raw)
            && cc_mapped_path(home, &self.prefix_maps) == raw
    }

    pub(super) fn cwd(&self) -> &Path {
        &self.cwd
    }

    /// Where every search directory, and the directory of each of `sources`,
    /// leads now.
    pub(super) fn destinations(&self, sources: &[PathBuf]) -> Destinations {
        self.quote
            .iter()
            .chain(&self.dirs)
            .map(|dir| dir.path.as_path())
            .chain(sources.iter().filter_map(|source| source.parent()))
            .map(|path| (path.to_path_buf(), Destination::of(path)))
            .collect()
    }
}

pub(super) type Destinations = BTreeMap<PathBuf, Option<Destination>>;

/// What tells a directory from another put in its place. Writes inside it do
/// not count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Destination {
    path: PathBuf,
    identity: Option<crate::machine::PathIdentity>,
}

impl Destination {
    /// `None` when `path` leads nowhere.
    pub(super) fn of(path: &Path) -> Option<Self> {
        let path = fs::canonicalize(path).ok()?;
        Some(Self {
            identity: crate::machine::directory_identity(&path),
            path,
        })
    }
}

/// How `after` differs from `before`: whether a directory was replaced or
/// went away, and else those that are new.
pub(super) fn moved<'a>(before: &Destinations, after: &'a Destinations) -> Option<Vec<&'a Path>> {
    let mut new = Vec::new();
    for (path, destination) in after {
        match (before.get(path), destination) {
            (Some(None), Some(_)) => new.push(path.as_path()),
            (Some(earlier), now) if earlier == now => {}
            _ => return None,
        }
    }
    Some(new)
}

/// The directories known to be the same `after` as `before`, by the path that
/// was looked at and the one it leads to.
pub(super) fn kept<'a>(before: &'a Destinations, after: &Destinations) -> HashSet<&'a Path> {
    before
        .iter()
        .filter(|(path, destination)| after.get(*path) == Some(*destination))
        .filter_map(|(path, destination)| {
            let destination = destination.as_ref()?;
            destination.identity.as_ref()?;
            Some([path.as_path(), destination.path.as_path()])
        })
        .flatten()
        .collect()
}

/// Whether quoted names are looked up along the include stack. A resolved
/// Clang command line says so; without one, assume it where it can be true.
pub(super) fn searches_include_stack(parsed: &CcArgs, resolved: Option<&[String]>) -> bool {
    let flag = |args: &[String]| args.iter().any(|arg| arg == "-fms-compatibility");
    parsed.family.dialect() != Dialect::Gnu
        || flag(&parsed.rest)
        || resolved.map_or(cfg!(windows), flag)
}

/// The directories a search flag's operand can mean. `=dir` and
/// `$SYSROOT/dir` are below the sysroot for some compilers and flags, and
/// taken as they are written for others.
fn search_paths(cwd: &Path, sysroot: &Path, value: &Path) -> Vec<PathBuf> {
    let below = value.to_str().and_then(|value| {
        value
            .strip_prefix('=')
            .or_else(|| value.strip_prefix("$SYSROOT"))
    });
    below
        .map(|below| sysroot.join(below.trim_start_matches('/')))
        .into_iter()
        .chain([absolutize_path(cwd, value)])
        .collect()
}

/// The files a command line includes before the source.
fn forced_includes(rest: &[String], dialect: Dialect) -> Vec<String> {
    let (separate, joined): (&[&str], &[&str]) = match dialect {
        Dialect::Gnu => (&["-include", "--include", "-imacros"], &[]),
        Dialect::Cl => (
            &["-include", "--include", "-imacros", "/FI", "-FI"],
            &["/FI", "-FI"],
        ),
    };
    let mut names = Vec::new();
    let mut args = rest.iter();
    while let Some(arg) = args.next() {
        if separate.contains(&arg.as_str()) {
            names.extend(args.next().cloned());
        } else if let Some(name) = joined_forced_include(arg)
            .or_else(|| joined.iter().find_map(|flag| arg.strip_prefix(flag)))
        {
            names.push(name.to_owned());
        }
    }
    names
}

/// The includes of one read set, and where its invocation looks for them.
pub(super) struct IncludeLookups {
    search: IncludeSearch,
    operands: IncludeOperands,
    /// Covers `operands` in the answers.
    operands_digest: blake3::Hash,
    reads: Vec<PathBuf>,
    /// The entry of `operands.headers` for each of `reads`.
    headers: Vec<usize>,
}

/// What the includes find now.
pub(super) struct Answers {
    /// Equal digests are equal answers for the same memo.
    pub(super) digest: String,
    /// A macro include may have read a file through a link that nothing names.
    /// Equal answers then prove nothing. Only [`IncludeLookups::recorded`]
    /// says so.
    pub(super) unsettled: bool,
    /// Files an include would find that are not in the read set: the search
    /// directory or includer's directory, and the operand. Includes no branch
    /// took leave some in most units.
    pub(super) unread: Vec<(PathBuf, PathBuf)>,
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) cost: Cost,
}

/// File system work, which must grow with the read set and not faster.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct Cost {
    pub(super) directories: usize,
    pub(super) listings: usize,
    pub(super) files: usize,
    /// Directories followed to where they lead.
    pub(super) resolved: usize,
    /// Names compared in memory.
    pub(super) names: usize,
}

impl IncludeLookups {
    /// `reads` are absolute, `contents` their content hashes. The order of
    /// `reads` has to be the same in every checkout. Fails when `operands`
    /// were collected from other contents.
    pub(super) fn new(
        search: IncludeSearch,
        operands: IncludeOperands,
        reads: Vec<PathBuf>,
        contents: &[String],
    ) -> Result<Self> {
        let known = distinct(contents);
        anyhow::ensure!(
            known.len() == operands.headers.len() && reads.len() == contents.len(),
            "cc: include operands describe another read set"
        );
        let headers = contents
            .iter()
            .map(|content| known[content.as_str()])
            .collect();
        Ok(Self {
            search,
            operands_digest: blake3::hash(&serde_json::to_vec(&operands)?),
            operands,
            reads,
            headers,
        })
    }

    pub(super) fn operands(&self) -> &IncludeOperands {
        &self.operands
    }

    /// Look every include up. `memo` identifies the read set, so a proof left
    /// on a row that was recorded again proves nothing about it.
    pub(super) fn answers(&self, memo: &str) -> Answers {
        self.look_up(memo, false)
    }

    /// [`Self::answers`] for reads the compiler just named, and whether they
    /// can stand for them. A memo's names cannot be asked that: they come back
    /// below the roots of this invocation, not as the compiler spelled them.
    pub(super) fn recorded(&self, memo: &str) -> Answers {
        self.look_up(memo, true)
    }

    fn look_up(&self, memo: &str, recording: bool) -> Answers {
        let mut bases = Bases::default();
        let homes = self
            .reads
            .iter()
            .map(|read| bases.intern(read.parent().unwrap_or(Path::new(""))))
            .collect::<Vec<_>>();
        let literals = self
            .operands
            .names
            .iter()
            .chain(&self.search.forced)
            // Only Windows takes a backslash as a separator by itself.
            .map(|name| match self.search.include_stack && !cfg!(windows) {
                true => Cow::Owned(name.replace('\\', "/")),
                false => Cow::Borrowed(name.as_str()),
            })
            .collect::<Vec<_>>();
        let computed = self.computed_operands(&homes);
        let mut names = OperandPaths::default();
        for name in &literals {
            names.push(Path::new(&**name));
        }
        let first_forced = self.operands.names.len();
        let first_computed = first_forced + self.search.forced.len();
        for (parent, files) in &computed.names {
            for file in files {
                names.push_split(parent, Some(file));
            }
        }
        let computed_names = first_computed..names.names.len();

        let mut lookup = Lookup::new(bases, &names);
        if self.search.real_names.is_some() {
            lookup.literals = 0..first_computed;
        }
        for (read, home) in self.reads.iter().zip(&homes) {
            lookup.note_read(*home, read);
        }
        let mut quote = Vec::new();
        let mut dirs = Vec::new();
        for (from, to) in [
            (&self.search.quote, &mut quote),
            (&self.search.dirs, &mut dirs),
        ] {
            for dir in from {
                let base = lookup.bases.intern(&dir.path);
                let id = lookup.directory(base, OperandPaths::NO_PARENT);
                to.push((dir, base, id));
            }
        }
        // A directory given twice can be searched at either place. GCC and
        // Clang keep the system one of an `-I` and `-isystem` pair, and only
        // GCC drops an `-iquote` that repeats a later directory.
        let mut last = foldhash::HashMap::default();
        for (dir, _, id) in quote.iter().chain(&dirs) {
            last.insert(*id, dir.group);
        }
        let place = |(dir, base, id): &(&SearchDir, u32, Option<u32>)| Place {
            base: *base,
            place: dir.place,
            ends: dir.ordered && last.get(id) == Some(&dir.group),
        };
        let quote = quote.iter().map(place).collect::<Vec<_>>();
        let dirs = dirs.iter().map(place).collect::<Vec<_>>();

        let mut walk = Walk {
            lookup,
            quote: &quote,
            asked: vec![false; names.names.len()],
            answered: Default::default(),
            out: Vec::new(),
        };
        for name in &self.operands.angled {
            walk.asked[*name as usize] = true;
        }
        let mut stacked = BTreeSet::new();
        let mut next = BTreeSet::new();
        for (home, header) in homes.iter().zip(&self.headers) {
            let header = &self.operands.headers[*header];
            for name in &header.quoted {
                if self.search.include_stack {
                    stacked.insert(*name as usize);
                } else {
                    walk.quoted(*home, *name as usize);
                }
            }
            next.extend(header.next.iter().map(|name| *name as usize));
        }
        // The working directory comes first for a file the command line
        // includes, not the source's directory.
        let cwd = walk.lookup.bases.intern(&self.search.cwd);
        for name in first_forced..first_computed {
            walk.quoted(cwd, name);
            if self.search.include_stack {
                stacked.insert(name);
            }
        }
        if computed.continues {
            next.extend(computed_names.clone());
        }
        if self.search.include_stack {
            stacked.extend(computed_names);
            let mut seen = foldhash::HashSet::default();
            let homes = homes
                .iter()
                .copied()
                .filter(|home| seen.insert(*home))
                .collect::<Vec<_>>();
            walk.beside_each(&homes, &stacked.into_iter().collect::<Vec<_>>());
        } else {
            walk.beside_each(&computed.homes, &computed_names.collect::<Vec<_>>());
        }
        for name in next {
            walk.everywhere(&dirs, name);
        }
        walk.search_path(&dirs);

        let Walk {
            mut lookup, out, ..
        } = walk;
        let mut hasher = blake3::Hasher::new();
        hasher.update(LOOKUPS_SCHEMA);
        hasher.update(&CC_HEADER_SCAN_VERSION.to_le_bytes());
        hasher.update(&(memo.len() as u64).to_le_bytes());
        hasher.update(memo.as_bytes());
        hasher.update(self.operands_digest.as_bytes());
        hasher.update(&out);
        // Nothing names what a computed include asked for, and the file it led
        // to may be another checkout's: GCC names a system header by where its
        // links lead. So the answer holds where the search leads now.
        if !computed.homes.is_empty() {
            let mut homes = homes.iter().collect::<BTreeSet<_>>().into_iter();
            // No other checkout may use the memo then.
            let bound = homes.any(|home| self.search.is_elsewhere(lookup.bases.path(*home)));
            let maps = if bound {
                &[][..]
            } else {
                &self.search.prefix_maps
            };
            let real_cwd = canonicalize_or_self(&self.search.cwd);
            let cwds = [real_cwd.as_path(), &self.search.cwd];
            let mut leads = BTreeSet::new();
            leads.insert((0, 0, place_led_to(&real_cwd, maps, cwds)));
            let quote = self.search.quote.iter().map(|dir| (1, dir.place));
            let dirs = self.search.dirs.iter().map(|dir| (2, dir.place));
            for ((list, place), path) in quote.chain(dirs).zip(&computed.leads) {
                leads.insert((list, place, place_led_to(path, maps, cwds)));
            }
            lookup.cost.resolved += 1 + computed.leads.len();
            for (_, _, (path, root)) in leads {
                hasher.update(&path);
                hasher.update(format!("\0{root:?}\0").as_bytes());
            }
        }
        let unsettled = recording && self.has_unnamed_read(&computed, &homes, &mut lookup);
        let mut unread = lookup.unread;
        unread.sort_unstable();
        unread.dedup();
        Answers {
            digest: hasher.finalize().to_hex().to_string(),
            unsettled,
            unread: unread
                .into_iter()
                .map(|(base, name)| (lookup.bases.path(base).to_path_buf(), names.path(name)))
                .collect(),
            cost: lookup.cost,
        }
    }

    /// Whether a computed include may have read a file through a link below a
    /// search directory. The compiler then named it by its real path, which no
    /// search directory has, and no other include leads there.
    fn has_unnamed_read(
        &self,
        computed: &ComputedOperands<'_>,
        homes: &[u32],
        lookup: &mut Lookup<'_>,
    ) -> bool {
        if self.search.real_names.is_none() || computed.homes.is_empty() {
            return false;
        }
        // A computed include can find a file beside its includer, but only one
        // that did not come through such a link itself.
        let mut beside = BTreeSet::new();
        for ((read, home), header) in self.reads.iter().zip(homes).zip(&self.headers) {
            if self.operands.headers[*header].computed != Computed::None
                && (self.search.sources.contains(read) || lookup.found_by_name(*home, read))
            {
                beside.insert(*home);
            }
        }
        // Few directories are left, so the files of the others cost nothing.
        let mut unnamed = foldhash::HashMap::<u32, bool>::default();
        self.reads.iter().zip(homes).any(|(read, home)| {
            let unnamed = *unnamed.entry(*home).or_insert_with(|| {
                let path = lookup.bases.path(*home);
                !computed.named.contains(home)
                    && !beside.contains(home)
                    && !self.search.is_toolchain(path)
            });
            unnamed
                && !self.search.sources.contains(read)
                && !lookup.found_by_name(*home, read)
                && lookup.is_real(read)
        })
    }

    /// Names the computed includes can have used. The operand is not known,
    /// but it led to a file that was read, so it is that file's path below a
    /// search directory. One found beside its includer needs no name: nothing
    /// comes before it.
    fn computed_operands(&self, homes: &[u32]) -> ComputedOperands<'_> {
        let mut operands = ComputedOperands::default();
        for (home, header) in homes.iter().zip(&self.headers) {
            match self.operands.headers[*header].computed {
                Computed::None => continue,
                Computed::Include => {}
                Computed::IncludeNext => operands.continues = true,
            }
            operands.homes.push(*home);
        }
        operands.homes.sort_unstable();
        operands.homes.dedup();
        if operands.homes.is_empty() {
            return operands;
        }
        // Files share few directories, so compare those and not every file.
        let mut inside = BTreeMap::<u32, (&Path, Vec<&OsStr>)>::new();
        for (read, home) in self.reads.iter().zip(homes) {
            if let (Some(parent), Some(file)) = (read.parent(), read.file_name()) {
                let (_, files) = inside.entry(*home).or_insert((parent, Vec::new()));
                files.push(file);
            }
        }
        let mut roots = self
            .search
            .quote
            .iter()
            .chain(&self.search.dirs)
            .map(|dir| dir.path.as_path())
            .collect::<HashSet<_>>();
        let dirs = self.search.quote.iter().chain(&self.search.dirs);
        let leads = dirs
            .map(|dir| canonicalize_or_self(&dir.path))
            .collect::<Vec<_>>();
        roots.extend(leads.iter().map(PathBuf::as_path));
        if self.search.include_stack {
            roots.extend(inside.values().map(|(home, _)| *home));
        }
        for (id, (home, files)) in &inside {
            for root in home.ancestors().filter(|above| roots.contains(above)) {
                if let Ok(parent) = home.strip_prefix(root) {
                    operands.named.insert(*id);
                    operands
                        .names
                        .entry(parent.as_os_str())
                        .or_default()
                        .extend(files);
                }
            }
        }
        operands.leads = leads;
        operands
    }
}

#[derive(Default)]
struct ComputedOperands<'a> {
    /// File names by the path in front of them, numbered in this order.
    names: BTreeMap<&'a OsStr, BTreeSet<&'a OsStr>>,
    /// The directories of the files with such an include.
    homes: Vec<u32>,
    /// The directories with a file that one of `names` stands for.
    named: BTreeSet<u32>,
    /// Where the `-iquote` and the search directories lead, in their order.
    leads: Vec<PathBuf>,
    /// One of them can continue the search with `#include_next`.
    continues: bool,
}

/// Values by the entry name that a directory needs to have for them.
#[derive(Default)]
struct ByEntry<'a> {
    exact: foldhash::HashMap<&'a OsStr, Vec<u32>>,
    folded: std::cell::OnceCell<foldhash::HashMap<String, Vec<u32>>>,
}

impl<'a> ByEntry<'a> {
    fn insert(&mut self, entry: &'a OsStr, value: u32) {
        self.exact.entry(entry).or_default().push(value);
    }

    /// Add the values whose entry `listing` may have, all of them without a
    /// listing. Goes through the shorter side, and returns its length.
    fn matching(&self, listing: Option<&CcDirectoryListing>, out: &mut Vec<u32>) -> usize {
        let Some(listing) = listing else {
            out.extend(self.exact.values().flatten());
            return self.exact.len();
        };
        let Some(entries) = &listing.folded else {
            return common::<_, _, OsStr>(&self.exact, &listing.names, out);
        };
        let folded = self.folded.get_or_init(|| {
            let mut folded = foldhash::HashMap::<String, Vec<u32>>::default();
            for (entry, values) in &self.exact {
                folded
                    .entry(entry.to_string_lossy().to_lowercase())
                    .or_default()
                    .extend(values);
            }
            folded
        });
        common::<_, _, str>(folded, entries, out)
    }
}

/// The values in `keyed` whose key is one of `entries`.
fn common<K, E, Q>(
    keyed: &foldhash::HashMap<K, Vec<u32>>,
    entries: &foldhash::HashSet<E>,
    out: &mut Vec<u32>,
) -> usize
where
    K: std::borrow::Borrow<Q> + Eq + std::hash::Hash,
    E: std::borrow::Borrow<Q> + Eq + std::hash::Hash,
    Q: Eq + std::hash::Hash + ?Sized,
{
    match keyed.len().cmp(&entries.len()) {
        Ordering::Less => {
            for (key, values) in keyed {
                if entries.contains(key.borrow()) {
                    out.extend(values);
                }
            }
            keyed.len()
        }
        _ => {
            for entry in entries {
                out.extend(keyed.get(entry.borrow()).into_iter().flatten());
            }
            entries.len()
        }
    }
}

/// Operands grouped so that a directory's listing leads to the few it can
/// supply. Asking every directory for every name is the product of the two.
struct Grouped<'a> {
    /// Parents by their first directory.
    parents: ByEntry<'a>,
    /// Parents that no listing rules out.
    anywhere: Vec<u32>,
    names: BTreeMap<u32, ByEntry<'a>>,
}

impl<'a> Grouped<'a> {
    fn new(paths: &'a OperandPaths<'a>, names: &[usize]) -> Self {
        let mut grouped = Self {
            parents: ByEntry::default(),
            anywhere: Vec::new(),
            names: BTreeMap::new(),
        };
        for name in names {
            let (parent, Some(file)) = paths.names[*name] else {
                continue;
            };
            let entry = paths.files[file as usize].raw;
            let files = grouped.names.entry(parent).or_insert_with(|| {
                match &paths.parents[parent as usize].first {
                    Some(first) => grouped.parents.insert(first.raw, parent),
                    None => grouped.anywhere.push(parent),
                }
                ByEntry::default()
            });
            files.insert(entry, *name as u32);
        }
        grouped
    }
}

/// Include operands split for lookups in directory listings. Many share a
/// parent or a file name, and each is held once.
struct OperandPaths<'a> {
    names: Vec<(u32, Option<u32>)>,
    parents: Vec<OperandParent<'a>>,
    parent_index: foldhash::HashMap<&'a OsStr, u32>,
    files: Vec<CcLookupName<'a>>,
    file_index: foldhash::HashMap<&'a OsStr, u32>,
}

struct OperandParent<'a> {
    path: &'a Path,
    /// The first directory on the way, below the base. A base without it
    /// leads nowhere.
    first: Option<CcLookupName<'a>>,
}

impl Default for OperandPaths<'_> {
    fn default() -> Self {
        let mut paths = Self {
            names: Vec::new(),
            parents: Vec::new(),
            parent_index: Default::default(),
            files: Vec::new(),
            file_index: Default::default(),
        };
        paths.intern_parent(OsStr::new(""));
        paths
    }
}

impl<'a> OperandPaths<'a> {
    /// The parent of an operand that is only a file name.
    const NO_PARENT: u32 = 0;

    fn push(&mut self, operand: &'a Path) {
        let parent = operand.parent().unwrap_or(Path::new(""));
        self.push_split(parent.as_os_str(), operand.file_name());
    }

    fn push_split(&mut self, parent: &'a OsStr, file: Option<&'a OsStr>) {
        let parent = self.intern_parent(parent);
        let file = file.map(|file| {
            *self.file_index.entry(file).or_insert_with(|| {
                self.files.push(CcLookupName::new(file));
                (self.files.len() - 1) as u32
            })
        });
        self.names.push((parent, file));
    }

    fn intern_parent(&mut self, parent: &'a OsStr) -> u32 {
        *self.parent_index.entry(parent).or_insert_with(|| {
            let path = Path::new(parent);
            // Windows drops `a/..` before it looks for `a`.
            let normal =
                |step: &std::path::Component<'_>| matches!(step, std::path::Component::Normal(_));
            let first = path
                .components()
                .next()
                .filter(|first| {
                    normal(first) && (cfg!(unix) || path.components().all(|s| normal(&s)))
                })
                .map(|first| CcLookupName::new(first.as_os_str()));
            self.parents.push(OperandParent { path, first });
            (self.parents.len() - 1) as u32
        })
    }

    fn path(&self, name: usize) -> PathBuf {
        let (parent, file) = self.names[name];
        let parent = self.parents[parent as usize].path;
        match file {
            Some(file) => parent.join(self.files[file as usize].raw),
            None => parent.to_path_buf(),
        }
    }
}

/// The directories includes are looked up from, each numbered once.
#[derive(Default)]
struct Bases {
    paths: Vec<PathBuf>,
    index: foldhash::HashMap<std::ffi::OsString, u32>,
}

impl Bases {
    fn intern(&mut self, path: &Path) -> u32 {
        if let Some(base) = self.index.get(path.as_os_str()) {
            return *base;
        }
        let base = self.paths.len() as u32;
        self.paths.push(path.to_path_buf());
        self.index.insert(path.into(), base);
        base
    }

    fn path(&self, base: u32) -> &Path {
        &self.paths[base as usize]
    }
}

/// `path` as the prefix maps name it, and which root gave it that name: the
/// index of the working directory in `cwds` below that root, and how far below.
/// `None` when no root matches, or one that is not above a working directory.
/// Nested roots share a name, and checkouts laid out alike agree on both.
fn place_led_to(
    path: &Path,
    maps: &[CcPrefixMap],
    cwds: [&Path; 2],
) -> (Vec<u8>, Option<(usize, usize)>) {
    let raw = path.as_os_str().as_encoded_bytes();
    // The maps apply behind the prefix of a Windows real path, too.
    let plain = raw.strip_prefix(br"\\?\").unwrap_or(raw);
    let root = [raw, plain].into_iter().find_map(|path| {
        maps.iter()
            .map(|map| map.from.as_str())
            .filter(|from| !from.is_empty() && path.starts_with(from.as_bytes()))
            .max_by_key(|from| from.len())
    });
    let below = root.and_then(|root| {
        cwds.iter().enumerate().find_map(|(index, cwd)| {
            let rest = cwd.strip_prefix(root).ok()?;
            Some((index, rest.components().count()))
        })
    });
    (apply_cc_prefix_maps_to_bytes(raw.to_vec(), maps), below)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Found {
    Nothing = 0,
    /// A usable file the compile did not read.
    Unread = 1,
    Read = 2,
}

struct Place {
    base: u32,
    place: u32,
    /// Finding a file that was read here ends the search.
    ends: bool,
}

/// Answers every operand and writes the answers down.
struct Walk<'a> {
    lookup: Lookup<'a>,
    quote: &'a [Place],
    /// Names that reached the search path.
    asked: Vec<bool>,
    /// Where `out` holds the answer for a name beside an includer.
    answered: foldhash::HashMap<(u32, usize), std::ops::Range<usize>>,
    out: Vec<u8>,
}

impl Walk<'_> {
    /// Write the places among `dirs` that supply `name`, in an order of their
    /// own, and whether the file there was read: the memo can name one in
    /// another checkout. Whether one of them ends the search.
    fn supplied(&mut self, dirs: &[Place], name: usize, ends: bool) -> bool {
        let mut places = Vec::new();
        let mut ended = false;
        for dir in dirs {
            let found = self.lookup.find(dir.base, name);
            if found != Found::Nothing {
                places.push((dir.place, found as u8));
            }
            if ends && dir.ends && found == Found::Read {
                ended = true;
                break;
            }
        }
        places.sort_unstable();
        places.dedup();
        self.out
            .extend_from_slice(&(places.len() as u32).to_le_bytes());
        for (place, found) in places {
            self.out.extend_from_slice(&place.to_le_bytes());
            self.out.push(found);
        }
        ended
    }

    /// A quoted include: beside its includer, then `-iquote`, then the
    /// search path.
    fn quoted(&mut self, home: u32, name: usize) {
        if let Some(answer) = self.answered.get(&(home, name)) {
            self.out.extend_from_within(answer.clone());
            return;
        }
        let start = self.out.len();
        let beside = self.lookup.find(home, name);
        self.out.push(beside as u8);
        if beside != Found::Read {
            let quote = self.quote;
            if !self.supplied(quote, name, true) {
                self.asked[name] = true;
            }
        }
        self.answered.insert((home, name), start..self.out.len());
    }

    /// Includes that can be found beside any of `homes` or, whether or not
    /// they are, on the search path: a computed one may be in angle brackets.
    fn beside_each(&mut self, homes: &[u32], names: &[usize]) {
        let paths = self.lookup.names;
        let grouped = Grouped::new(paths, names);
        for home in homes {
            let mut found = self
                .lookup
                .near(*home, &grouped)
                .into_iter()
                .map(|name| (name, self.lookup.find(*home, name as usize)))
                .filter(|(_, found)| *found != Found::Nothing)
                .collect::<Vec<_>>();
            found.sort_unstable_by_key(|(name, _)| *name);
            self.out
                .extend_from_slice(&(found.len() as u32).to_le_bytes());
            for (name, found) in found {
                self.out.extend_from_slice(&name.to_le_bytes());
                self.out.push(found as u8);
            }
        }
        let quote = self.quote;
        for name in names {
            self.supplied(quote, *name, false);
            self.asked[*name] = true;
        }
    }

    /// `#include_next` starts anywhere on the path, so every directory with
    /// the name counts.
    fn everywhere(&mut self, dirs: &[Place], name: usize) {
        let quote = self.quote;
        self.supplied(quote, name, false);
        self.supplied(dirs, name, false);
    }

    fn search_path(&mut self, dirs: &[Place]) {
        for name in 0..self.asked.len() {
            if self.asked[name] {
                self.out.extend_from_slice(&(name as u32).to_le_bytes());
                self.supplied(dirs, name, true);
            }
        }
    }
}

/// Directories by what they are rather than by path: `../` operands lead to
/// the same few under many spellings. Each is listed once.
struct Lookup<'a> {
    names: &'a OperandPaths<'a>,
    bases: Bases,
    /// The directory a base and an operand's parent name, if there is one.
    directories: foldhash::HashMap<(u32, u32), Option<u32>>,
    ids: foldhash::HashMap<DirectoryId, u32>,
    /// `None` when the directory cannot be listed.
    listings: Vec<Option<CcHeldListing>>,
    /// The operand file names that were read, by directory.
    reads: foldhash::HashSet<(u32, u32)>,
    /// The reads in directories that ignore case, in lower case.
    folded_reads: foldhash::HashSet<(u32, String)>,
    files: foldhash::HashMap<(u32, u32), Found>,
    unread: Vec<(u32, usize)>,
    /// The operands that are written out in a file or flag. Empty when nothing
    /// asks what they find.
    literals: std::ops::Range<usize>,
    /// The reads one of those finds.
    found: foldhash::HashSet<(u32, u32)>,
    cost: Cost,
}

impl<'a> Lookup<'a> {
    fn new(bases: Bases, names: &'a OperandPaths<'a>) -> Self {
        Self {
            names,
            bases,
            directories: Default::default(),
            ids: Default::default(),
            listings: Vec::new(),
            reads: Default::default(),
            folded_reads: Default::default(),
            files: Default::default(),
            unread: Vec::new(),
            literals: 0..0,
            found: Default::default(),
            cost: Cost::default(),
        }
    }

    fn directory(&mut self, base: u32, parent: u32) -> Option<u32> {
        if let Some(directory) = self.directories.get(&(base, parent)) {
            return *directory;
        }
        let directory = match self.lacks_first_step(base, parent) {
            true => None,
            false => self.identify(base, parent),
        };
        self.directories.insert((base, parent), directory);
        directory
    }

    /// Whether the listing of `base` rules `parent` out below it. Most search
    /// directories have none of the directories operands name.
    fn lacks_first_step(&mut self, base: u32, parent: u32) -> bool {
        let names = self.names;
        let Some(first) = &names.parents[parent as usize].first else {
            return false;
        };
        let Some(directory) = self.directory(base, OperandPaths::NO_PARENT) else {
            return true;
        };
        self.listings[directory as usize]
            .as_ref()
            .is_some_and(|listing| {
                !listing
                    .provides_name(self.bases.path(base), first)
                    .unwrap_or(true)
            })
    }

    fn identify(&mut self, base: u32, parent: u32) -> Option<u32> {
        let path = self
            .bases
            .path(base)
            .join(self.names.parents[parent as usize].path);
        self.cost.directories += 1;
        let id = directory_id(&path)?;
        Some(*self.ids.entry(id).or_insert_with(|| {
            self.cost.listings += 1;
            self.listings.push(
                CcStampedListing::read(&path)
                    .ok()
                    .and_then(|read| read.listing),
            );
            (self.listings.len() - 1) as u32
        }))
    }

    fn note_read(&mut self, home: u32, read: &Path) {
        if let Some(name) = read.file_name()
            && let Some(directory) = self.directory(home, OperandPaths::NO_PARENT)
        {
            if let Some(file) = self.names.file_index.get(name) {
                self.reads.insert((directory, *file));
            }
            if ignores_case(self.listings[directory as usize].as_deref()) {
                self.folded_reads
                    .insert((directory, name.to_string_lossy().to_lowercase()));
            }
        }
    }

    /// Whether an operand that is written out finds `read`.
    fn found_by_name(&mut self, home: u32, read: &Path) -> bool {
        let file = read
            .file_name()
            .and_then(|name| self.names.file_index.get(name));
        file.zip(self.directory(home, OperandPaths::NO_PARENT))
            .is_some_and(|(file, directory)| self.found.contains(&(directory, *file)))
    }

    /// Whether `read` is spelled as its links lead.
    fn is_real(&mut self, read: &Path) -> bool {
        self.cost.resolved += 1;
        let plain = |path: &Path| match path.to_str() {
            Some(text) => PathBuf::from(&*kache_fs::paths::strip_verbatim_prefix(text)),
            None => path.to_path_buf(),
        };
        read.canonicalize()
            .is_ok_and(|real| plain(&real) == plain(read))
    }

    /// The names in `grouped` that the listings of `home` and of what is
    /// below it may have.
    fn near(&mut self, home: u32, grouped: &Grouped<'_>) -> Vec<u32> {
        let mut parents = grouped.anywhere.clone();
        if let Some(home) = self.directory(home, OperandPaths::NO_PARENT) {
            let listing = self.listings[home as usize].as_deref();
            self.cost.names += grouped.parents.matching(listing, &mut parents);
        }
        let mut names = Vec::new();
        for parent in parents {
            if let Some(directory) = self.directory(home, parent) {
                let listing = self.listings[directory as usize].as_deref();
                self.cost.names += grouped.names[&parent].matching(listing, &mut names);
            }
        }
        names
    }

    /// Whether the operand `name` is a file that can be included from `base`.
    fn find(&mut self, base: u32, name: usize) -> Found {
        self.cost.names += 1;
        let (parent, Some(file)) = self.names.names[name] else {
            return Found::Nothing;
        };
        let Some(directory) = self.directory(base, parent) else {
            return Found::Nothing;
        };
        // A listed read was a usable file moments ago.
        let found = if self.reads.contains(&(directory, file)) {
            Found::Read
        } else if let Some(found) = self.files.get(&(directory, file)) {
            *found
        } else {
            let found = self.find_unlisted(base, directory, name);
            self.files.insert((directory, file), found);
            found
        };
        match found {
            Found::Unread => self.unread.push((base, name)),
            Found::Read if self.literals.contains(&name) => {
                self.found.insert((directory, file));
            }
            _ => {}
        }
        found
    }

    /// [`Self::find`] for a file name that no read in `directory` has.
    fn find_unlisted(&mut self, base: u32, directory: u32, name: usize) -> Found {
        let (parent, Some(file)) = self.names.names[name] else {
            return Found::Nothing;
        };
        let file = &self.names.files[file as usize];
        let path = self
            .bases
            .path(base)
            .join(self.names.parents[parent as usize].path);
        if let Some(listing) = &self.listings[directory as usize]
            && !listing.provides_name(&path, file).unwrap_or(true)
        {
            return Found::Nothing;
        }
        self.cost.files += 1;
        // A directory, or a link that leads nowhere, is passed over. A link
        // to `/dev/null` is an empty header.
        if !fs::metadata(path.join(file.raw)).is_ok_and(|found| !found.is_dir()) {
            return Found::Nothing;
        }
        let folded = file.raw.to_string_lossy().to_lowercase();
        if self.folded_reads.contains(&(directory, folded)) {
            Found::Read
        } else {
            Found::Unread
        }
    }
}

/// Whether the listed directory finds an entry under another case.
fn ignores_case(listing: Option<&CcDirectoryListing>) -> bool {
    listing.is_some_and(|listing| listing.folded.is_some())
}

#[cfg(unix)]
type DirectoryId = (u64, u64);
/// The resolved path. A file index repeats across Windows volumes, and some
/// file systems have none.
#[cfg(not(unix))]
type DirectoryId = PathBuf;

/// What identifies the directory `path` leads to; `None` when it is not one.
fn directory_id(path: &Path) -> Option<DirectoryId> {
    let found = fs::metadata(path).ok().filter(|found| found.is_dir());
    found.map(|_found| {
        #[cfg(unix)]
        let id = {
            use std::os::unix::fs::MetadataExt as _;
            (_found.dev(), _found.ino())
        };
        #[cfg(not(unix))]
        let id = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        id
    })
}

#[cfg(test)]
mod tests;
