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
use std::collections::{BTreeMap, BTreeSet};

/// Bump when the answers to the same operands change meaning.
const LOOKUPS_SCHEMA: &[u8] = b"cc-include-lookups.v1\0";

/// The include operands of a read set. Depends on the files' bytes alone, so
/// checkouts share it.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct IncludeOperands {
    /// Every name below, once and sorted. The rest refers to it by index.
    names: Vec<String>,
    /// Names looked up through the search path only.
    angled: Vec<u32>,
    /// One per distinct content of the read set, in content hash order.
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

/// The distinct content hashes in `contents`, sorted.
fn distinct(contents: &[String]) -> Vec<&str> {
    let mut sorted = contents.iter().map(String::as_str).collect::<Vec<_>>();
    sorted.sort_unstable();
    sorted.dedup();
    sorted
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
        let mut headers = BTreeMap::new();
        for (content, scan) in scans {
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
            headers.insert(content.as_str(), named);
        }
        let names = headers
            .values()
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
                .values()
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
#[derive(serde::Serialize, serde::Deserialize)]
struct Proof<'a> {
    operands: Cow<'a, IncludeOperands>,
    answers: Cow<'a, str>,
}

/// Compressed, because names and indexes repeat and a large build keeps tens
/// of thousands of these.
pub(super) fn encode_proof(operands: &IncludeOperands, answers: &str) -> Result<Vec<u8>> {
    let proof = serde_json::to_vec(&Proof {
        operands: Cow::Borrowed(operands),
        answers: Cow::Borrowed(answers),
    })?;
    Ok(zstd::encode_all(proof.as_slice(), 3)?)
}

/// The operands and the digest of their answers.
pub(super) fn decode_proof(proof: &[u8]) -> Result<(IncludeOperands, String)> {
    let proof: Proof<'_> = serde_json::from_slice(&zstd::decode_all(proof)?)?;
    let operands = proof.operands.into_owned();
    anyhow::ensure!(
        operands.indexes_are_valid(),
        "cc: an include proof names an operand it does not hold"
    );
    Ok((operands, proof.answers.into_owned()))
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
}

impl IncludeSearch {
    /// `canonical` is `parsed` with its `-I` directories in the order the
    /// memo key uses. `driver_dirs` are directories only the driver names.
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
        let user = |value: &Path| search_path(cwd, sysroot, value);
        let flag = |flags: &[&str]| {
            flags
                .iter()
                .flat_map(|flag| cc_flag_dir_values(&parsed.rest, flag))
                .map(|value| absolutize_path(cwd, Path::new(value)))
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
            place(&user(include));
        }
        let mut dirs = Vec::new();
        for (group, paths) in [
            (
                Group::User,
                parsed.includes.iter().map(|dir| user(dir)).collect(),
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
        })
    }

    pub(super) fn cwd(&self) -> &Path {
        &self.cwd
    }
}

/// Whether quoted names are looked up along the include stack. A resolved
/// Clang command line says so; without one, assume it where it can be true.
pub(super) fn searches_include_stack(parsed: &CcArgs, resolved: Option<&[String]>) -> bool {
    let flag = |args: &[String]| args.iter().any(|arg| arg == "-fms-compatibility");
    parsed.family.dialect() != Dialect::Gnu
        || flag(&parsed.rest)
        || resolved.map_or(cfg!(windows), flag)
}

/// An `-I` operand as a directory. `=dir` and `$SYSROOT/dir` are below the
/// sysroot.
fn search_path(cwd: &Path, sysroot: &Path, value: &Path) -> PathBuf {
    let below = value.to_str().and_then(|value| {
        value
            .strip_prefix('=')
            .or_else(|| value.strip_prefix("$SYSROOT"))
    });
    match below {
        Some(below) => sysroot.join(below.trim_start_matches('/')),
        None => absolutize_path(cwd, value),
    }
}

/// The files a command line includes before the source.
fn forced_includes(rest: &[String], dialect: Dialect) -> Vec<String> {
    let (separate, joined): (&[&str], &[&str]) = match dialect {
        Dialect::Gnu => (&["-include", "--include", "-imacros"], &["--include="]),
        Dialect::Cl => (
            &["-include", "--include", "-imacros", "/FI", "-FI"],
            &["--include=", "/FI", "-FI"],
        ),
    };
    let mut names = Vec::new();
    let mut args = rest.iter();
    while let Some(arg) = args.next() {
        if separate.contains(&arg.as_str()) {
            names.extend(args.next().cloned());
        } else if let Some(name) = joined.iter().find_map(|flag| arg.strip_prefix(flag)) {
            names.push(name.to_owned());
        }
    }
    names
}

/// The includes of one read set, and where its invocation looks for them.
pub(super) struct IncludeLookups {
    search: IncludeSearch,
    operands: IncludeOperands,
    reads: Vec<PathBuf>,
    /// The entry of `operands.headers` for each of `reads`.
    headers: Vec<usize>,
}

/// What the includes find now.
pub(super) struct Answers {
    /// Equal digests are equal answers for the same memo.
    pub(super) digest: String,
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
            .filter_map(|content| known.binary_search(&content.as_str()).ok())
            .collect();
        Ok(Self {
            search,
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

        let mut lookup = Lookup::new(bases, &names);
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
        for (home, uses, continues) in computed.uses {
            for name in uses.start + first_computed..uses.end + first_computed {
                if self.search.include_stack {
                    stacked.insert(name);
                } else {
                    walk.quoted(home, name);
                }
                if continues {
                    next.insert(name);
                }
            }
        }
        if !stacked.is_empty() {
            let mut seen = foldhash::HashSet::default();
            let homes = homes
                .iter()
                .copied()
                .filter(|home| seen.insert(*home))
                .collect::<Vec<_>>();
            for name in stacked {
                walk.beside_any(&homes, name);
            }
        }
        for name in next {
            walk.everywhere(&dirs, name);
        }
        walk.search_path(&dirs);

        let Walk { lookup, out, .. } = walk;
        let mut hasher = blake3::Hasher::new();
        hasher.update(LOOKUPS_SCHEMA);
        hasher.update(&CC_HEADER_SCAN_VERSION.to_le_bytes());
        hasher.update(&(memo.len() as u64).to_le_bytes());
        hasher.update(memo.as_bytes());
        hasher.update(&out);
        let mut unread = lookup.unread;
        unread.sort_unstable();
        unread.dedup();
        Answers {
            digest: hasher.finalize().to_hex().to_string(),
            unread: unread
                .into_iter()
                .map(|(base, name)| (lookup.bases.path(base).to_path_buf(), names.path(name)))
                .collect(),
            cost: lookup.cost,
        }
    }

    /// Names the computed includes can have used. The operand is not known,
    /// but it led to a file that was read, so it is that file's path below a
    /// search directory or below the includer's own.
    fn computed_operands(&self, homes: &[u32]) -> ComputedOperands<'_> {
        let mut includers = BTreeMap::<u32, bool>::new();
        for (home, header) in homes.iter().zip(&self.headers) {
            let continues = match self.operands.headers[*header].computed {
                Computed::None => continue,
                Computed::Include => false,
                Computed::IncludeNext => true,
            };
            *includers.entry(*home).or_default() |= continues;
        }
        let mut operands = ComputedOperands::default();
        if includers.is_empty() {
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
        let mut below = |root: &Path| {
            let mut parents = BTreeSet::new();
            for (home, files) in inside.values() {
                if let Ok(parent) = home.strip_prefix(root) {
                    let parent = parent.as_os_str();
                    parents.insert(parent);
                    operands.names.entry(parent).or_default().extend(files);
                }
            }
            parents
        };
        let mut shared = BTreeSet::new();
        for dir in self.search.quote.iter().chain(&self.search.dirs) {
            shared.extend(below(&dir.path));
        }
        if self.search.include_stack {
            for (home, _) in inside.values() {
                shared.extend(below(home));
            }
        }
        let own = includers
            .into_iter()
            .map(|(home, continues)| {
                let mut parents = below(inside[&home].0);
                parents.extend(&shared);
                (home, parents, continues)
            })
            .collect::<Vec<_>>();
        let mut end = 0;
        let ranges = operands
            .names
            .iter()
            .map(|(parent, files)| {
                let start = end;
                end += files.len();
                (*parent, start..end)
            })
            .collect::<BTreeMap<_, _>>();
        for (home, parents, continues) in own {
            for parent in parents {
                operands
                    .uses
                    .push((home, ranges[parent].clone(), continues));
            }
        }
        operands
    }
}

#[derive(Default)]
struct ComputedOperands<'a> {
    /// File names by the path in front of them, numbered in this order.
    names: BTreeMap<&'a OsStr, BTreeSet<&'a OsStr>>,
    /// The includer's directory, names it can have used, and whether it can
    /// have used them in an `#include_next`.
    uses: Vec<(u32, std::ops::Range<usize>, bool)>,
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
    /// own. Whether one of them ends the search.
    fn supplied(&mut self, dirs: &[Place], name: usize, ends: bool) -> bool {
        let mut places = Vec::new();
        let mut ended = false;
        for dir in dirs {
            let found = self.lookup.find(dir.base, name);
            if found != Found::Nothing {
                places.push(dir.place);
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
        for place in places {
            self.out.extend_from_slice(&place.to_le_bytes());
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

    /// A quoted include that can be found beside any of its includers.
    fn beside_any(&mut self, homes: &[u32], name: usize) {
        for home in homes {
            let beside = self.lookup.find(*home, name);
            self.out.push(u8::from(beside != Found::Nothing));
        }
        let quote = self.quote;
        self.supplied(quote, name, false);
        self.asked[name] = true;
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
    /// Every read in lower case, for directories that ignore case.
    folded_reads: foldhash::HashSet<(u32, String)>,
    files: foldhash::HashMap<(u32, u32), Found>,
    unread: Vec<(u32, usize)>,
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

    fn ignores_case(&self, directory: u32) -> bool {
        self.listings[directory as usize]
            .as_ref()
            .is_some_and(|listing| listing.folded.is_some())
    }

    fn note_read(&mut self, home: u32, read: &Path) {
        if let Some(name) = read.file_name()
            && let Some(directory) = self.directory(home, OperandPaths::NO_PARENT)
        {
            if let Some(file) = self.names.file_index.get(name) {
                self.reads.insert((directory, *file));
            }
            if self.ignores_case(directory) {
                self.folded_reads
                    .insert((directory, name.to_string_lossy().to_lowercase()));
            }
        }
    }

    /// Whether the operand `name` is a file that can be included from `base`.
    fn find(&mut self, base: u32, name: usize) -> Found {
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
        if found == Found::Unread {
            self.unread.push((base, name));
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
        // A directory, or a link that leads nowhere, is passed over.
        if !fs::metadata(path.join(file.raw)).is_ok_and(|found| found.is_file()) {
            return Found::Nothing;
        }
        let folded = || file.raw.to_string_lossy().to_lowercase();
        if self.ignores_case(directory) && self.folded_reads.contains(&(directory, folded())) {
            Found::Read
        } else {
            Found::Unread
        }
    }
}

#[cfg(unix)]
type DirectoryId = (u64, u64);
/// The resolved path. A file index repeats across Windows volumes, and some
/// file systems have none.
#[cfg(not(unix))]
type DirectoryId = PathBuf;

/// What identifies the directory `path` leads to; `None` when it is not one.
#[cfg(unix)]
fn directory_id(path: &Path) -> Option<DirectoryId> {
    use std::os::unix::fs::MetadataExt as _;
    let metadata = fs::metadata(path).ok().filter(|found| found.is_dir())?;
    Some((metadata.dev(), metadata.ino()))
}

#[cfg(not(unix))]
fn directory_id(path: &Path) -> Option<DirectoryId> {
    fs::metadata(path).ok().filter(|found| found.is_dir())?;
    Some(fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()))
}

#[cfg(test)]
mod tests;
