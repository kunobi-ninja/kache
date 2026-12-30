use super::*;

fn s(args: &[&str]) -> Vec<String> {
    args.iter().map(|arg| arg.to_string()).collect()
}

/// A working directory with the files of one compile.
struct Tree {
    root: PathBuf,
    env: Vec<(&'static str, String)>,
    include_stack: bool,
    _scratch: tempfile::TempDir,
}

impl Tree {
    fn new(files: &[(&str, &str)]) -> Self {
        let scratch = tempfile::tempdir().unwrap();
        let tree = Self {
            root: scratch.path().to_path_buf(),
            env: Vec::new(),
            include_stack: false,
            _scratch: scratch,
        };
        for (path, text) in files {
            tree.write(path, text);
        }
        tree
    }

    fn path(&self, path: &str) -> PathBuf {
        self.root.join(path)
    }

    fn prefix_maps(&self) -> Vec<CcPrefixMap> {
        [self.root.clone(), canonicalize_or_self(&self.root)]
            .map(|root| CcPrefixMap {
                from: root.to_string_lossy().into_owned(),
                to: "/checkout".to_owned(),
            })
            .to_vec()
    }

    fn write(&self, path: &str, text: &str) {
        let path = self.path(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    fn parse(&self, args: &[&str]) -> CcArgs {
        let env = InvocationEnv::from_parts(
            self.env.iter().map(|(name, value)| (*name, value.as_str())),
            Some(self.root.clone()),
            None,
            self.root.clone(),
        );
        let mut line = s(&["cc", "-c", "unit.c"]);
        line.extend(s(args));
        CcArgs::parse_for(&line, &env).unwrap()
    }

    fn search(&self, args: &[&str]) -> IncludeSearch {
        let parsed = self.parse(args);
        IncludeSearch::new(&parsed, &parsed, &[], self.include_stack).unwrap()
    }

    /// The lookups of a compile that read `reads`.
    fn lookups(&self, args: &[&str], reads: &[&str]) -> IncludeLookups {
        let reads = reads.iter().map(|path| self.path(path)).collect::<Vec<_>>();
        let scans = reads
            .iter()
            .map(|path| scanned(&fs::read_to_string(path).unwrap()))
            .collect::<Vec<_>>();
        let contents = scans
            .iter()
            .map(|(content, _)| content.clone())
            .collect::<Vec<_>>();
        let operands = IncludeOperands::collect(&scans).unwrap();
        IncludeLookups::new(self.search(args), operands, reads, &contents).unwrap()
    }

    /// The unread files the includes find, below the working directory.
    fn unread(&self, lookups: &IncludeLookups) -> Vec<String> {
        lookups
            .answers("memo")
            .unread
            .iter()
            .map(|(dir, name)| {
                let path = dir.join(name);
                let below = path.strip_prefix(&self.root).unwrap();
                below.to_str().unwrap().replace('\\', "/")
            })
            .collect()
    }
}

fn scanned(text: &str) -> (String, CcParsedScan) {
    (
        blake3::hash(text.as_bytes()).to_hex().to_string(),
        std::sync::Arc::new(cc_header_probe_scan(text.as_bytes())),
    )
}

/// Which of `appearing` change the answers when they are created, one at a
/// time, in a tree where nothing else changes.
fn noticed<'a>(tree: &Tree, args: &[&str], reads: &[&str], appearing: &[&'a str]) -> Vec<&'a str> {
    let lookups = tree.lookups(args, reads);
    let before = lookups.answers("memo").digest;
    appearing
        .iter()
        .copied()
        .filter(|path| {
            tree.write(path, "");
            let after = lookups.answers("memo").digest;
            fs::remove_file(tree.path(path)).unwrap();
            assert_eq!(lookups.answers("memo").digest, before, "{path} removed");
            after != before
        })
        .collect()
}

#[test]
fn operands_are_sorted_and_kept_once_per_content() {
    let scans = [
        scanned("#include \"b.h\"\n#include <a.h>\n#include \"../up.h\"\n"),
        scanned("#include_next <n.h>\n#include_next \"../n.h\"\n#include <b.h>\n#include N\n"),
        scanned("#include N\n"),
        scanned("#include N\n"),
    ];
    let operands = IncludeOperands::collect(&scans).unwrap();
    assert_eq!(operands.names, ["../n.h", "../up.h", "a.h", "b.h", "n.h"]);
    // The next names are looked up through the search path too.
    let angled = operands
        .angled
        .iter()
        .map(|name| operands.names[*name as usize].as_str())
        .collect::<Vec<_>>();
    assert!(
        angled.contains(&"a.h") && angled.contains(&"b.h"),
        "{angled:?}"
    );
    assert!(!angled.contains(&"../up.h"), "{angled:?}");
    let expected = [
        (vec![1, 3], vec![], Computed::None),
        (vec![0, 4], vec![0, 4], Computed::IncludeNext),
        (vec![], vec![], Computed::Include),
    ]
    .map(|(quoted, next, computed)| HeaderOperands {
        quoted,
        next,
        computed,
    });
    assert_eq!(operands.headers, expected);
}

#[test]
fn operands_of_a_header_that_cannot_be_scanned_are_refused() {
    let scans = [("content".to_owned(), std::sync::Arc::new(None))];
    assert!(IncludeOperands::collect(&scans).is_err());
}

#[test]
fn a_proof_round_trips_and_an_invalid_one_is_refused() {
    let scan = scanned("#include \"b.h\"\n#include_next <c.h>\n");
    let proof = Proof {
        operands: IncludeOperands::collect(&[scan]).unwrap(),
        contents: contents_digest(&s(&["content"])),
        answers: s(&["one", "two"]),
    };
    let stored = proof.encode().unwrap();
    assert_eq!(Proof::decode(&stored).unwrap(), proof);
    assert!(Proof::decode(b"proof").is_err());
    assert!(Proof::decode(&stored[..stored.len() - 1]).is_err());

    let end = proof.operands.names.len() as u32;
    for damage in [
        |operands: &mut IncludeOperands, end| operands.angled.push(end),
        |operands: &mut IncludeOperands, end| operands.headers[0].quoted.push(end),
        |operands: &mut IncludeOperands, end| operands.headers[0].next.push(end),
    ] {
        let mut damaged = proof.clone();
        damage(&mut damaged.operands, end);
        assert!(Proof::decode(&damaged.encode().unwrap()).is_err());
    }
}

#[test]
fn contents_are_told_apart_with_their_order() {
    let digest = |contents: &[&str]| contents_digest(&s(contents));
    assert_eq!(digest(&["a", "b"]), digest(&["a", "b"]));
    assert_ne!(digest(&["a", "b"]), digest(&["b", "a"]));
    assert_ne!(digest(&["ab"]), digest(&["a", "b"]));
}

#[test]
fn the_latest_answers_are_kept_once_each() {
    assert_eq!(accept("a", &[]), ["a"]);
    assert_eq!(accept("b", &s(&["a", "b", "c"])), ["b", "a", "c"]);
    let old = (0..20).map(|old| old.to_string()).collect::<Vec<_>>();
    let kept = accept("new", &old);
    assert_eq!(
        (kept.len(), kept[0].as_str(), kept[15].as_str()),
        (16, "new", "14")
    );
}

#[test]
fn operands_belong_to_the_contents_they_came_from() {
    let tree = Tree::new(&[]);
    let operands = IncludeOperands::collect(&[scanned("int a;\n"), scanned("int b;\n")]).unwrap();
    let new = |reads: &[&str], contents: &[&str]| {
        IncludeLookups::new(
            tree.search(&[]),
            operands.clone(),
            reads.iter().map(|read| tree.path(read)).collect(),
            &s(contents),
        )
    };
    assert_eq!(
        new(&["a", "b", "c"], &["2", "1", "2"]).unwrap().headers,
        [0, 1, 0]
    );
    assert!(new(&["a"], &["1"]).is_err());
    assert!(new(&["a", "b", "c"], &["1", "2", "3"]).is_err());
    assert!(new(&["a"], &["1", "2"]).is_err());
}

#[test]
fn directories_are_searched_in_the_order_of_the_compiler() {
    let mut tree = Tree::new(&[]);
    tree.env = vec![
        ("CPATH", "cpath".into()),
        ("C_INCLUDE_PATH", "cenv".into()),
        ("INCLUDE", "winenv".into()),
    ];
    let parsed = tree.parse(&[
        "-idirafter",
        "after",
        "-isystem",
        "sys",
        "-Iuser",
        "-iquote",
        "quote",
        "-Iuser",
        "-Isecond",
        "-include",
        "forced.h",
    ]);
    let mut canonical = parsed.clone();
    canonical.includes = vec!["second".into(), "user".into()];
    let search = IncludeSearch::new(&parsed, &canonical, &["driver".into()], true).unwrap();
    let shown = |dirs: &[SearchDir]| {
        dirs.iter()
            .map(|dir| {
                (
                    dir.path
                        .strip_prefix(&tree.root)
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .to_owned(),
                    dir.place,
                    dir.group,
                    dir.ordered,
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        shown(&search.quote),
        [("quote".to_owned(), 0, Group::Quote, true)]
    );
    assert_eq!(
        shown(&search.dirs),
        [
            ("user".to_owned(), 1, Group::User, true),
            ("second".to_owned(), 0, Group::User, true),
            ("cpath".to_owned(), 2, Group::UserEnv, false),
            ("sys".to_owned(), 3, Group::System, true),
            ("cenv".to_owned(), 4, Group::Toolchain, false),
            ("winenv".to_owned(), 5, Group::Toolchain, false),
            ("driver".to_owned(), 6, Group::Toolchain, false),
            ("after".to_owned(), 7, Group::After, false),
        ]
    );
    assert_eq!(search.forced, ["forced.h"]);
    assert_eq!(search.cwd, tree.root);
    assert!(search.include_stack);
}

/// The compiler moves an `-I` that repeats one of its own directories.
#[test]
fn a_directory_of_the_toolchain_is_not_in_command_line_order() {
    let tree = Tree::new(&[]);
    let ordered = |args: &[&str]| {
        tree.search(args)
            .dirs
            .iter()
            .map(|dir| dir.ordered)
            .collect::<Vec<_>>()
    };
    assert_eq!(ordered(&["-Isdk/usr/include", "-Ia"]), [true, true]);
    assert_eq!(
        ordered(&["-isysroot", "sdk", "-Isdk/usr/include", "-Ia"]),
        [false, true]
    );
    // On Windows this is a directory of the current drive, and no compiler's
    // own.
    assert_eq!(ordered(&["-I/usr/include", "-Ia"]), [cfg!(windows), true]);
}

#[test]
fn an_include_operand_can_be_below_the_sysroot() {
    let cwd = Path::new("/cwd");
    let paths = |value: &str| search_paths(cwd, Path::new("/sdk"), Path::new(value));
    assert_eq!(paths("a"), [cwd.join("a")]);
    assert_eq!(
        paths("=/a/b"),
        [PathBuf::from("/sdk/a/b"), cwd.join("=/a/b")]
    );
    assert_eq!(
        paths("$SYSROOT/a"),
        [PathBuf::from("/sdk/a"), cwd.join("$SYSROOT/a")]
    );

    let tree = Tree::new(&[]);
    let first = |args: &[&str]| tree.search(args).dirs[0].path.clone();
    assert_eq!(first(&["-I=/x"]), Path::new("/x"));
    for flag in ["-I", "-isystem", "-idirafter"] {
        let args = [flag, "=/x", "-isysroot", "sdk"];
        assert_eq!(first(&args), tree.path("sdk/x"), "{flag}");
    }
    let quote = tree.search(&["-iquote", "=/x", "-isysroot", "sdk"]).quote;
    assert_eq!(quote[0].path, tree.path("sdk/x"));
    // Which one the compiler takes is not known, so neither ends a search.
    let ordered = |args: &[&str]| tree.search(args).dirs.iter().any(|dir| dir.ordered);
    assert!(ordered(&["-Ix"]));
    assert!(!ordered(&["-I=x"]));
}

#[test]
fn forced_includes_are_read_from_the_command_line() {
    let forced = |args: &[&str], dialect| forced_includes(&s(args), dialect);
    let gnu = [
        "-include",
        "a.h",
        "-DX",
        "--include=b.h",
        "--include",
        "c.h",
        "-imacros",
        "d.h",
        "/FIe.h",
        "-includef.h",
        "-include-pch",
        "g.pch",
    ];
    assert_eq!(
        forced(&gnu, Dialect::Gnu),
        ["a.h", "b.h", "c.h", "d.h", "f.h"]
    );
    let cl = [
        "/FIa.h",
        "/FI",
        "b.h",
        "-FIc.h",
        "-include",
        "d.h",
        "/DX",
        "-includee.h",
        "--include=f.h",
    ];
    assert_eq!(
        forced(&cl, Dialect::Cl),
        ["a.h", "b.h", "c.h", "d.h", "e.h", "f.h"]
    );
    assert!(forced(&["-include"], Dialect::Gnu).is_empty());
}

#[test]
fn msvc_compatibility_searches_the_include_stack() {
    let tree = Tree::new(&[]);
    let gnu = tree.parse(&[]);
    let compatible = s(&["-cc1", "-fms-compatibility"]);
    assert!(!searches_include_stack(&gnu, Some(&s(&["-cc1"]))));
    assert!(searches_include_stack(&gnu, Some(&compatible)));
    assert_eq!(searches_include_stack(&gnu, None), cfg!(windows));
    let explicit = tree.parse(&["-fms-compatibility"]);
    assert!(searches_include_stack(&explicit, Some(&s(&["-cc1"]))));
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(tree.root.clone()),
        None,
        tree.root.clone(),
    );
    let cl = CcArgs::parse_for(&s(&["clang-cl", "/c", "unit.c"]), &env).unwrap();
    assert!(searches_include_stack(&cl, Some(&s(&["-cc1"]))));
}

#[test]
fn only_places_searched_before_the_read_header_count() {
    let tree = Tree::new(&[
        ("unit.c", "#include <x.h>\n#include \"q.h\"\n"),
        ("a/a", ""),
        ("b/x.h", "int x;\n"),
        ("c/c", ""),
        ("q/q", ""),
        ("r/q.h", "int q;\n"),
        ("t/t", ""),
    ]);
    let args = [
        "-iquote", "q", "-iquote", "r", "-iquote", "t", "-Ia", "-Ib", "-Ic",
    ];
    let candidates = [
        "a/x.h",
        "c/x.h",
        "x.h",
        "q/x.h",
        "q.h",
        "q/q.h",
        "t/q.h",
        "a/q.h",
        "a/other.h",
    ];
    assert_eq!(
        noticed(&tree, &args, &["unit.c", "b/x.h", "r/q.h"], &candidates),
        ["a/x.h", "q.h", "q/q.h"]
    );
}

/// A quoted name nobody has read reaches the end of the search path.
#[test]
fn a_quoted_name_that_is_not_beside_its_includer_goes_on_to_the_search_path() {
    let tree = Tree::new(&[
        ("unit.c", "#include \"x.h\"\n"),
        ("a/a", ""),
        ("b/x.h", "int x;\n"),
    ]);
    assert_eq!(
        noticed(
            &tree,
            &["-Ia", "-Ib"],
            &["unit.c", "b/x.h"],
            &["a/x.h", "x.h"]
        ),
        ["a/x.h", "x.h"]
    );
}

/// GCC and Clang drop an `-I` directory given as `-isystem` too, and only one
/// of them drops a repeated `-iquote`.
#[test]
fn a_repeated_directory_does_not_end_the_search_at_its_first_place() {
    let files = [
        ("unit.c", "#include <x.h>\n"),
        ("t/x.h", "int x;\n"),
        ("c/c", ""),
    ];
    let tree = Tree::new(&files);
    let reads = ["unit.c", "t/x.h"];
    let seen = |args: &[&str]| noticed(&tree, args, &reads, &["c/x.h"]).len();
    assert_eq!(seen(&["-It", "-Ic"]), 0);
    assert_eq!(seen(&["-It", "-Ic", "-isystem", "t"]), 1);
    assert_eq!(seen(&["-It", "-Ic", "-isystem", "c/../t"]), 1);
    assert_eq!(seen(&["-It", "-Ic", "-It"]), 0, "the first -I stays");
}

/// Where the compiler searches a directory from the environment is not known
/// for certain, so finding the header there rules nothing out.
#[test]
fn an_environment_directory_does_not_end_the_search() {
    let mut tree = Tree::new(&[
        ("unit.c", "#include <x.h>\n"),
        ("e/x.h", "int x;\n"),
        ("s/s", ""),
    ]);
    tree.env = vec![("CPATH", "e".into())];
    assert_eq!(
        noticed(&tree, &["-isystem", "s"], &["unit.c", "e/x.h"], &["s/x.h"]),
        ["s/x.h"]
    );
}

#[test]
fn include_next_counts_every_directory_with_the_name() {
    let tree = Tree::new(&[
        ("unit.c", "#include <x.h>\n"),
        ("a/x.h", "#include_next <x.h>\n"),
        ("b/b", ""),
        ("c/x.h", "int x;\n"),
        ("d/d", ""),
        ("q/q", ""),
    ]);
    let args = ["-iquote", "q", "-Ia", "-Ib", "-Ic", "-Id"];
    assert_eq!(
        noticed(
            &tree,
            &args,
            &["unit.c", "a/x.h", "c/x.h"],
            &["b/x.h", "d/x.h", "q/x.h", "x.h"]
        ),
        ["b/x.h", "d/x.h", "q/x.h"]
    );
}

/// In the source file `#include_next` is an ordinary include.
#[test]
fn include_next_in_the_source_starts_beside_it() {
    let tree = Tree::new(&[
        ("src/unit.c", "#include_next \"x.h\"\n"),
        ("c/x.h", "int x;\n"),
    ]);
    assert_eq!(
        noticed(
            &tree,
            &["-Ic"],
            &["src/unit.c", "c/x.h"],
            &["src/x.h", "x.h"]
        ),
        ["src/x.h"]
    );
}

#[test]
fn a_forced_include_starts_in_the_working_directory() {
    let tree = Tree::new(&[
        ("src/unit.c", "int unit;\n"),
        ("a/a", ""),
        ("c/x.h", "int x;\n"),
    ]);
    assert_eq!(
        noticed(
            &tree,
            &["-Ia", "-Ic", "-include", "x.h"],
            &["src/unit.c", "c/x.h"],
            &["x.h", "a/x.h", "src/x.h"]
        ),
        ["x.h", "a/x.h"]
    );
}

#[test]
fn the_include_stack_counts_only_where_it_is_searched() {
    let mut tree = Tree::new(&[
        ("unit.c", "#include <lib/w.h>\n"),
        ("a/lib/w.h", "#include \"sub/y.h\"\n"),
        ("a/lib/sub/y.h", "#include \"x.h\"\n"),
        ("c/x.h", "int x;\n"),
        ("q/q", ""),
    ]);
    let args = ["-iquote", "q", "-Ia", "-Ic"];
    let reads = ["unit.c", "a/lib/w.h", "a/lib/sub/y.h", "c/x.h"];
    let appearing = ["a/lib/sub/x.h", "a/lib/x.h", "x.h", "q/x.h", "a/x.h"];
    assert_eq!(
        noticed(&tree, &args, &reads, &appearing),
        ["a/lib/sub/x.h", "q/x.h", "a/x.h"]
    );
    tree.include_stack = true;
    assert_eq!(noticed(&tree, &args, &reads, &appearing), appearing);
    // Also for a file the command line includes.
    let forced = [&args[..], &["-include", "z.h"]].concat();
    assert_eq!(
        noticed(&tree, &forced, &reads, &["a/lib/z.h", "z.h"]),
        ["a/lib/z.h", "z.h"]
    );
}

#[test]
fn a_backslash_separates_directories_for_msvc() {
    let mut tree = Tree::new(&[
        ("unit.c", "#include \"sub\\x.h\"\n"),
        ("c/sub/x.h", "int x;\n"),
    ]);
    tree.include_stack = true;
    assert_eq!(
        noticed(
            &tree,
            &["-Ic"],
            &["unit.c", "c/sub/x.h"],
            &["sub/x.h", "x.h"]
        ),
        ["sub/x.h"]
    );

    // It is part of the name for other compilers.
    #[cfg(unix)]
    {
        tree.include_stack = false;
        let reads = ["unit.c", "c/sub/x.h"];
        let appearing = ["sub/x.h", "sub\\x.h"];
        assert_eq!(noticed(&tree, &["-Ic"], &reads, &appearing), ["sub\\x.h"]);
    }
}

#[test]
fn a_computed_include_is_looked_up_by_what_was_read() {
    let mut tree = Tree::new(&[
        ("unit.c", "#include <m/m.h>\n"),
        ("a/m/m.h", "#include CONFIG\n"),
        ("b/b", ""),
        ("s/sys/o.h", "int o;\n"),
    ]);
    let args = ["-Ia", "-Ib", "-isystem", "s"];
    let reads = ["unit.c", "a/m/m.h", "s/sys/o.h"];
    // `m.h` can stand for itself, found beside the includer.
    let appearing = [
        "a/m/sys/o.h",
        "a/sys/o.h",
        "b/sys/o.h",
        "b/o.h",
        "a/m/m/m.h",
        "sys/o.h",
    ];
    let found = ["a/m/sys/o.h", "a/sys/o.h", "b/sys/o.h", "a/m/m/m.h"];
    assert_eq!(noticed(&tree, &args, &reads, &appearing), found);

    tree.include_stack = true;
    let stacked = noticed(&tree, &args, &reads, &appearing);
    assert!(stacked.contains(&"sys/o.h"), "{stacked:?}");

    // Only the operands of `#include_next` go past the header that was read.
    tree.include_stack = false;
    let late = ["-Ia", "-Is", "-Ib"];
    assert!(noticed(&tree, &late, &reads, &["b/sys/o.h"]).is_empty());
    tree.write("a/m/m.h", "#include_next CONFIG\n");
    assert_eq!(noticed(&tree, &late, &reads, &["b/sys/o.h"]), ["b/sys/o.h"]);
}

#[test]
fn a_computed_include_can_name_what_a_search_directory_supplies() {
    let mut tree = Tree::new(&[
        ("src/unit.c", "#include CONFIG\n"),
        ("inc/m.h", "#include CONFIG\n"),
        ("inc/cfg/a.h", "int a;\n"),
        ("inc/cfg/b.h", "int b;\n"),
    ]);
    let args = ["-Iinc", "-iquote", "inc/cfg"];
    let reads = ["src/unit.c", "inc/m.h", "inc/cfg/b.h", "inc/cfg/a.h"];
    let homes = [0, 1, 2, 2];
    let named = |lookups: &IncludeLookups| {
        let computed = lookups.computed_operands(&homes);
        let names = computed
            .names
            .iter()
            .flat_map(|(parent, files)| files.iter().map(|file| Path::new(parent).join(file)))
            .map(|name| name.to_str().unwrap().replace('\\', "/"))
            .collect::<Vec<_>>();
        (names, computed.homes, computed.continues)
    };
    let names = s(&["a.h", "b.h", "m.h", "cfg/a.h", "cfg/b.h"]);
    let lookups = tree.lookups(&args, &reads);
    assert_eq!(named(&lookups), (names.clone(), vec![0, 1], false));

    // MSVC also finds what is below any includer.
    tree.include_stack = true;
    let mut names = names;
    names.insert(3, "unit.c".to_owned());
    assert_eq!(
        named(&tree.lookups(&args, &reads)),
        (names, vec![0, 1], false)
    );

    tree.include_stack = false;
    tree.write("inc/m.h", "#include_next CONFIG\n");
    assert!(named(&tree.lookups(&args, &reads)).2);
    tree.write("src/unit.c", "");
    tree.write("inc/m.h", "");
    let none = (Vec::new(), Vec::new(), false);
    assert_eq!(named(&tree.lookups(&args, &reads)), none);
}

/// The operand may be in angle brackets, so the copy beside the includer does
/// not settle it.
#[test]
fn a_computed_include_read_beside_its_includer_is_still_searched_for() {
    let tree = Tree::new(&[
        ("unit.c", ""),
        ("b/b", ""),
        ("c/m.h", "#include CONFIG\n"),
        ("c/o.h", "int o;\n"),
        ("d/d", ""),
    ]);
    let reads = ["unit.c", "c/m.h", "c/o.h"];
    for args in [
        &["-Ib", "-Ic", "-Id"][..],
        &["-iquote", "c", "-Ib", "-Ic", "-Id"],
    ] {
        let appearing = ["b/o.h", "d/o.h"];
        assert_eq!(noticed(&tree, args, &reads, &appearing), ["b/o.h"]);
    }
}

/// Each of many directories has a computed include, and what they name is as
/// many files.
#[test]
fn computed_includes_cost_no_more_for_each_directory() {
    let cost = |directories: usize, include_stack: bool| {
        let mut tree = Tree::new(&[("unit.c", "")]);
        tree.include_stack = include_stack;
        let reads = (0..directories)
            .map(|directory| {
                let read = format!("inc/d{directory}/h.h");
                tree.write(&read, &format!("#include H{directory}\n"));
                read
            })
            .collect::<Vec<_>>();
        let reads = reads.iter().map(String::as_str).collect::<Vec<_>>();
        tree.lookups(&["-Iinc"], &reads).answers("memo").cost
    };
    for include_stack in [false, true] {
        let (small, large) = (cost(20, include_stack), cost(40, include_stack));
        assert_eq!(
            small.names,
            if include_stack { 81 } else { 40 },
            "{small:?}"
        );
        assert!(large.names <= small.names * 2 + 10, "{small:?} {large:?}");
        assert!(large.directories <= small.directories * 2 + 10);
        assert!(large.files <= small.files * 2 + 10);
    }
}

#[test]
fn entries_are_matched_from_the_shorter_side() {
    let names = ["a", "b", "c"].map(std::ffi::OsString::from);
    let listing = |count: usize, folded: Option<&[&str]>| CcDirectoryListing {
        names: names[..count].iter().cloned().collect(),
        folded: folded.map(|names| names.iter().map(|name| name.to_string()).collect()),
    };
    let mut keyed = ByEntry::default();
    keyed.insert(OsStr::new("b"), 1);
    keyed.insert(OsStr::new("b"), 2);
    keyed.insert(OsStr::new("D"), 3);
    let matching = |listing: Option<&CcDirectoryListing>| {
        let mut out = Vec::new();
        let looked = keyed.matching(listing, &mut out);
        out.sort_unstable();
        (looked, out)
    };
    assert_eq!(matching(Some(&listing(3, None))), (2, vec![1, 2]));
    assert_eq!(matching(Some(&listing(1, None))), (1, vec![]));
    assert_eq!(matching(Some(&listing(2, None))), (2, vec![1, 2]));
    let folded = listing(3, Some(&["b", "c", "d"]));
    assert_eq!(matching(Some(&folded)), (2, vec![1, 2, 3]));
    assert_eq!(matching(Some(&listing(1, Some(&["d"])))), (1, vec![3]));
    assert_eq!(matching(None), (2, vec![1, 2, 3]));

    assert!(!ignores_case(None));
    assert!(!ignores_case(Some(&listing(1, None))));
    assert!(ignores_case(Some(&folded)));
}

#[test]
fn a_directory_put_in_place_of_another_has_moved() {
    let tree = Tree::new(&[("a/x", ""), ("b/x", ""), ("q/x", ""), ("src/unit.c", "")]);
    let search = tree.search(&["-Ia", "-iquote", "q", "-isystem", "later"]);
    let look = || search.destinations(&[tree.path("src/unit.c")]);
    let before = look();
    let paths = ["a", "later", "q", "src"].map(|path| tree.path(path));
    assert_eq!(before.keys().cloned().collect::<Vec<_>>(), paths);
    tree.write("a/other.o", "");
    assert_eq!(moved(&before, &look()), Some(vec![]));
    let after = look();
    let same = kept(&before, &after);
    for (path, stayed) in paths.iter().zip([true, false, true, true]) {
        let leads = path.canonicalize();
        assert_eq!(same.contains(path.as_path()), stayed, "{path:?}");
        assert!(leads.is_err() || same.contains(leads.unwrap().as_path()));
    }
    assert!(kept(&before, &Destinations::new()).is_empty());
    tree.write("later/x.h", "");
    assert_eq!(moved(&before, &look()), Some(vec![paths[1].as_path()]));
    let with_later = look();
    fs::rename(tree.path("a"), tree.path("old")).unwrap();
    assert_eq!(moved(&with_later, &look()), None, "gone");
    fs::rename(tree.path("b"), tree.path("a")).unwrap();
    assert_eq!(moved(&with_later, &look()), None, "replaced");
    assert!(!kept(&with_later, &look()).contains(paths[0].as_path()));
    assert_eq!(moved(&Destinations::new(), &look()), None);
}

#[test]
fn unread_files_an_include_finds_are_listed() {
    let tree = Tree::new(&[
        (
            "src/unit.c",
            "#ifdef NO\n#include \"no.h\"\n#include <sys/no.h>\n#endif\n#include \"x.h\"\n",
        ),
        ("src/no.h", "int no;\n"),
        ("src/x.h", "int x;\n"),
        ("a/sys/no.h", "int no;\n"),
        ("a/x.h", "int x;\n"),
    ]);
    let lookups = tree.lookups(&["-Ia"], &["src/unit.c", "src/x.h"]);
    assert_eq!(tree.unread(&lookups), ["src/no.h", "a/sys/no.h"]);
    assert_eq!(lookups.answers("memo").cost.files, 2, "one for each");
}

#[test]
fn a_directory_or_a_dangling_link_is_not_a_header() {
    let tree = Tree::new(&[
        ("unit.c", "#include <x.h>\n"),
        ("a/x.h/keep", ""),
        ("b/b", ""),
        ("c/x.h", "int x;\n"),
    ]);
    #[cfg(unix)]
    std::os::unix::fs::symlink("../later/x.h", tree.path("b/x.h")).unwrap();
    let lookups = tree.lookups(&["-Ia", "-Ib", "-Ic"], &["unit.c", "c/x.h"]);
    let before = lookups.answers("memo");
    assert!(before.unread.is_empty());
    #[cfg(unix)]
    {
        tree.write("later/x.h", "");
        let after = lookups.answers("memo");
        assert_ne!(after.digest, before.digest);
        assert_eq!(tree.unread(&lookups), ["b/x.h"]);
        fs::remove_file(tree.path("later/x.h")).unwrap();
    }
    fs::remove_dir_all(tree.path("a/x.h")).unwrap();
    assert_eq!(lookups.answers("memo").digest, before.digest);
    tree.write("a/x.h", "");
    assert_ne!(lookups.answers("memo").digest, before.digest);
}

#[test]
fn a_directory_missing_on_the_way_is_noticed_when_it_appears() {
    let tree = Tree::new(&[
        ("unit.c", "#include <sys/x.h>\n#include \"up/../y.h\"\n"),
        ("a/a", ""),
        ("s/sys/x.h", "int x;\n"),
        ("s/up/up", ""),
        ("s/y.h", "int y;\n"),
    ]);
    let args = ["-Ia", "-Imissing", "-isystem", "s"];
    let reads = ["unit.c", "s/sys/x.h", "s/y.h"];
    assert_eq!(
        noticed(&tree, &args, &reads, &["missing/sys/x.h"]),
        ["missing/sys/x.h"]
    );
    assert_eq!(
        noticed(&tree, &args, &reads, &["a/sys/x.h", "a/sys/y.h"]),
        ["a/sys/x.h"]
    );
    tree.write("a/y.h", "");
    // Only Windows finds `up/../y.h` without an `up`.
    let without = cfg!(windows).then_some("a/up/../y.h");
    let lookups = tree.lookups(&args, &reads);
    assert_eq!(
        tree.unread(&lookups),
        without.into_iter().collect::<Vec<_>>()
    );
    tree.write("a/up/up", "");
    assert_eq!(tree.unread(&lookups), ["a/up/../y.h"]);
}

/// The header that was read is recognised under another spelling.
#[test]
fn a_read_header_is_known_by_its_directory_and_not_its_path() {
    let tree = Tree::new(&[
        ("unit.c", "#include \"a/../inc/x.h\"\n"),
        ("a/a", ""),
        ("inc/x.h", "int x;\n"),
    ]);
    let lookups = tree.lookups(&[], &["unit.c", "inc/x.h"]);
    assert!(lookups.answers("memo").unread.is_empty());
}

#[test]
fn a_read_header_is_known_in_another_case_where_the_file_system_ignores_it() {
    let tree = Tree::new(&[
        ("unit.c", "#include \"X.h\"\n"),
        ("x.h", "int x;\n"),
        ("c/X.h", "int x;\n"),
    ]);
    let lookups = tree.lookups(&["-Ic"], &["unit.c", "x.h"]);
    // Elsewhere only the file in `c` answers to that name.
    let ignores_case = tree.path("X.H").exists();
    let unread: &[&str] = if ignores_case { &[] } else { &["c/X.h"] };
    assert_eq!(tree.unread(&lookups), unread);
}

#[test]
fn answers_belong_to_one_memo() {
    let tree = Tree::new(&[("unit.c", "#include \"x.h\"\n"), ("x.h", "")]);
    let lookups = tree.lookups(&[], &["unit.c", "x.h"]);
    let digest = |memo| lookups.answers(memo).digest;
    assert_eq!(digest("a"), digest("a"));
    assert_ne!(digest("a"), digest("b"));
}

/// Checkouts share a memo, so the answers cannot depend on where one is or on
/// the order it passes its directories in.
#[test]
fn checkouts_get_the_same_answers() {
    let files = [
        ("unit.c", "#include <x.h>\n#include CONFIG\n"),
        ("a/a", ""),
        ("b/x.h", "#include \"../no.h\"\n"),
        ("no.h", "int no;\n"),
    ];
    let reads = ["unit.c", "b/x.h"];
    let [one, two] = [Tree::new(&files), Tree::new(&files)];
    let digest = |tree: &Tree, args: &[&str], canonical: &[&str]| {
        let mut lookups = tree.lookups(args, &reads);
        lookups.search = IncludeSearch::new(&tree.parse(args), &tree.parse(canonical), &[], false)
            .unwrap()
            .with_prefix_maps(&tree.prefix_maps());
        lookups.answers("memo").digest
    };
    let ab = ["-Ia", "-Ib"];
    let expected = digest(&one, &ab, &ab);
    assert_eq!(digest(&two, &ab, &ab), expected);
    assert_eq!(digest(&two, &["-Ib", "-Ia"], &ab), expected);
}

/// The memo can name a file in another checkout, where this one has its own.
#[test]
fn a_file_that_was_not_read_is_another_answer() {
    let tree = Tree::new(&[
        ("unit.c", "#include <x.h>\n"),
        ("a/x.h", "int x;\n"),
        ("elsewhere/x.h", "int x;\n"),
    ]);
    let digest = |args: &[&str], read| {
        let lookups = tree.lookups(args, &["unit.c", read]);
        lookups.answers("memo").digest
    };
    for args in [&["-Ia"][..], &["-iquote", "a", "-Ia"]] {
        assert_ne!(digest(args, "a/x.h"), digest(args, "elsewhere/x.h"));
    }
}

/// A computed include can have read a file that no search directory has.
/// Unless the memo names it for every checkout, only this one may answer.
#[test]
fn a_computed_include_of_a_file_elsewhere_stays_in_its_checkout() {
    let files = |include: &'static str| [("unit.c", include), ("a/a", ""), ("sdk/x.h", "")];
    let digest = |tree: &Tree, args: &[&str], mapped: bool| {
        let mut lookups = tree.lookups(args, &["unit.c", "sdk/x.h"]);
        if mapped {
            lookups.search.prefix_maps = tree.prefix_maps();
        }
        lookups.answers("memo").digest
    };
    let same = |include, args: &[&str], mapped| {
        let [one, two] = [Tree::new(&files(include)), Tree::new(&files(include))];
        let first = digest(&one, args, mapped);
        assert_eq!(digest(&one, args, mapped), first);
        digest(&two, args, mapped) == first
    };
    assert!(!same("#include X\n", &["-Ia"], false));
    assert!(same("#include X\n", &["-Ia"], true));
    assert!(same("#include <x.h>\n", &["-Ia"], false));

    // The maps cover all but the file.
    let sdk = Tree::new(&[("x.h", "")]);
    let read = sdk.path("x.h").to_str().unwrap().to_owned();
    let digest = |include| {
        let tree = Tree::new(&files(include));
        let mut lookups = tree.lookups(&["-Ia"], &["unit.c", &read]);
        lookups.search.prefix_maps = tree.prefix_maps();
        lookups.answers("memo").digest
    };
    assert_ne!(digest("#include X\n"), digest("#include X\n"));
    assert_eq!(digest("#include <x.h>\n"), digest("#include <x.h>\n"));

    let tree = Tree::new(&[]);
    let search = tree.search(&["-Ia", "-iquote", "q"]);
    assert!(search.is_elsewhere(&tree.path("sdk")));
    assert!(!search.is_elsewhere(&tree.path("a/sub")));
    assert!(!search.is_elsewhere(&tree.path("q")));
    assert!(!search.is_elsewhere(Path::new("/usr/include")));
}

/// The memo can name the file by a path that every checkout maps, or that no map
/// has to cover. Only where the search leads tells two of them apart.
#[cfg(unix)]
#[test]
fn a_computed_include_is_looked_up_where_the_search_leads() {
    let digest = |unit: &str, args: &[&str], target: &str| {
        let tree = Tree::new(&[("unit.c", unit), ("v1/x.h", ""), ("v2/x.h", "")]);
        std::os::unix::fs::symlink(target, tree.path("sdk")).unwrap();
        let mut lookups = tree.lookups(args, &["unit.c"]);
        lookups.search.prefix_maps = tree.prefix_maps();
        let answers = lookups.answers("memo");
        (answers.digest, answers.cost.resolved)
    };
    for args in [["-I", "sdk"], ["-iquote", "sdk"]] {
        let computed = |target| digest("#include X\n", &args, target);
        assert_eq!(computed("v1"), computed("v1"), "{args:?}");
        assert_ne!(computed("v1").0, computed("v2").0, "{args:?}");
        assert_eq!(computed("v1").1, 2, "the working directory, too");
        let plain = |target| digest("#include <no.h>\n", &args, target);
        assert_eq!(plain("v1"), plain("v2"), "{args:?}");
        assert_eq!(plain("v1").1, 0, "{args:?}");
    }
}

/// GCC names a system header by its real path, which hides a link below a search
/// directory. The same read is settled where something else accounts for it.
#[test]
fn a_macro_include_through_an_unnamed_link_is_not_settled() {
    let files = [
        ("src/unit.c", "#include X\n"),
        ("src/plain.c", "int plain;\n"),
        ("src/quoting.c", "#include X\n#include \"../p/lib/y.h\"\n"),
        ("src/beside.h", ""),
        ("src/named.c", "#include X\n#include \"../p/lib/w.h\"\n"),
        ("p/lib/w.h", "#include X\n// w\n"),
        ("src/sub/y.h", ""),
        ("inc/lib/z.h", ""),
        ("p/lib/y.h", ""),
        ("tool/bin/gcc", ""),
        ("tool/include/y.h", ""),
        ("work/w", ""),
    ];
    let mut tree = Tree::new(&files);
    // Real, as the working directory of a process is.
    tree.root = canonicalize_or_self(&tree.root);
    if let Some(plain) = tree.root.to_str().unwrap().strip_prefix(r"\\?\") {
        tree.root = PathBuf::from(plain);
    }
    let answers =
        |version: &str, args: &[&str], reads: &[&str], change: &dyn Fn(&mut IncludeSearch)| {
            let mut lookups = tree.lookups(args, reads);
            lookups.search = lookups.search.with_compiler(&tree.parse(args), version);
            lookups.search.sources = vec![tree.path(reads[0])];
            lookups.search.real_names = lookups.search.real_names.map(|_| tree.path("tool"));
            lookups.search.cwd = tree.path("work");
            change(&mut lookups.search);
            lookups.recorded("memo")
        };
    let gcc = "gcc-13 (Debian 13.2.0-4) 13.2.0";
    let as_is = |_: &mut IncludeSearch| {};
    let unsettled = |args: &[&str], reads: &[&str]| answers(gcc, args, reads, &as_is).unsettled;
    let inc = ["-Iinc"];
    let through = ["src/unit.c", "p/lib/y.h"];
    assert!(unsettled(&inc, &through));
    // Clang keeps the path it searched.
    for version in ["Debian clang version 16.0.6", "Apple clang version 21.0.0"] {
        assert!(
            !answers(version, &inc, &through, &as_is).unsettled,
            "{version}"
        );
    }
    // Nothing computed, below a search directory, and beside an includer.
    assert!(!unsettled(&inc, &["src/plain.c", "p/lib/y.h"]));
    assert!(!unsettled(&inc, &["src/unit.c", "inc/lib/z.h"]));
    assert!(!unsettled(&["-Ip"], &through));
    assert!(!unsettled(&["-iquote", "p"], &through));
    assert!(!unsettled(&inc, &["src/unit.c", "src/beside.h"]));
    assert!(unsettled(&inc, &["src/unit.c", "src/sub/y.h"]));
    // An includer vouches for what is beside it when it is accounted for.
    let nested = ["src/unit.c", "p/lib/w.h", "p/lib/y.h"];
    assert!(unsettled(&inc, &nested));
    let named = ["src/named.c", "p/lib/w.h", "p/lib/y.h"];
    assert!(!unsettled(&inc, &named));
    assert!(!unsettled(&["-Ip"], &nested));
    // Another include names it, or the command line does.
    assert!(!unsettled(&inc, &["src/quoting.c", "p/lib/y.h"]));
    let source = |search: &mut IncludeSearch| search.sources.push(tree.path("p/lib/y.h"));
    assert!(!answers(gcc, &inc, &through, &source).unsettled);
    // As it was searched, not as it is.
    assert!(!unsettled(&inc, &["src/unit.c", "src/../p/lib/y.h"]));
    // The compiler's own directory, unless that is where the work is.
    let own = ["src/unit.c", "tool/include/y.h"];
    assert!(!unsettled(&inc, &own));
    let inside = |search: &mut IncludeSearch| search.cwd = tree.path("tool/include");
    assert!(answers(gcc, &inc, &own, &inside).unsettled);
    let unknown = |search: &mut IncludeSearch| search.real_names = Some(PathBuf::new());
    assert!(answers(gcc, &inc, &own, &unknown).unsettled);
    let sysroot = |search: &mut IncludeSearch| search.sysroots = vec![tree.path("p")];
    assert!(!answers(gcc, &inc, &through, &sysroot).unsettled);
    let search = tree.search(&inc);
    assert!(search.is_toolchain(Path::new("/usr/include/bits")));
    let mapped = search.with_prefix_maps(&[CcPrefixMap {
        from: "/opt/work".to_owned(),
        to: "/checkout".to_owned(),
    }]);
    assert!(!mapped.is_toolchain(Path::new("/opt/work/p")));
    assert_eq!(answers(gcc, &inc, &through, &as_is).cost.resolved, 3);
    // Only the names the compiler gave can be asked.
    let mut lookups = tree.lookups(&inc, &through);
    lookups.search = lookups.search.with_compiler(&tree.parse(&inc), gcc);
    let (later, first) = (lookups.answers("memo"), lookups.recorded("memo"));
    assert_eq!((later.unsettled, first.unsettled), (false, true));
    assert_eq!(later.digest, first.digest);
    assert_eq!((later.cost.resolved, first.cost.resolved), (2, 3));
}

/// A name guessed from another read can lead to the same file, but nothing says
/// that the include used it. One that is written out does say so.
#[cfg(unix)]
#[test]
fn a_guessed_name_does_not_settle_a_read_through_an_unnamed_link() {
    let mut tree = Tree::new(&[
        ("src/unit.c", "#include X\n"),
        ("src/naming.c", "#include X\n#include <lib/y.h>\n"),
        ("inc/other.h", ""),
        ("inc2/lib/y.h", ""),
        ("p/lib/y.h", ""),
    ]);
    tree.root = tree.root.canonicalize().unwrap();
    std::os::unix::fs::symlink("../p/lib", tree.path("inc/lib")).unwrap();
    let unsettled = |source: &str| {
        let args = ["-Iinc", "-Iinc2"];
        let mut lookups = tree.lookups(&args, &[source, "inc2/lib/y.h", "p/lib/y.h"]);
        lookups.search = lookups.search.with_compiler(&tree.parse(&args), "gcc 13");
        lookups.search.sources = vec![tree.path(source)];
        lookups.recorded("memo").unsettled
    };
    assert!(unsettled("src/unit.c"));
    assert!(!unsettled("src/naming.c"));
}

/// The compiler's directory is the one above its `bin`.
#[test]
fn a_compiler_that_names_real_paths_is_found() {
    let tree = Tree::new(&[("tool/bin/cc", "")]);
    let mut parsed = tree.parse(&["-Ia"]);
    parsed.program = tree.path("tool/bin/cc").to_str().unwrap().to_owned();
    let named = |parsed: &CcArgs| {
        let search = tree.search(&["-Ia"]).with_compiler(parsed, "cc (GCC) 13");
        search.real_names
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let runs = fs::Permissions::from_mode(0o755);
        fs::set_permissions(tree.path("tool/bin/cc"), runs).unwrap();
        let tool = tree.path("tool").canonicalize().unwrap();
        assert_eq!(named(&parsed), Some(tool));
    }
    parsed.program = tree.path("none").to_str().unwrap().to_owned();
    assert_eq!(named(&parsed), Some(PathBuf::new()));
    parsed.family = ToolFamily::ClangCl;
    assert_eq!(named(&parsed), None);
}

/// A header is named by where its search directory leads. An earlier directory
/// can still get one of that name.
#[cfg(unix)]
#[test]
fn a_computed_include_through_a_linked_search_directory_has_a_name() {
    let mut tree = Tree::new(&[
        ("unit.c", "#include X\n"),
        ("a/a", ""),
        ("real/lib/y.h", ""),
    ]);
    tree.root = tree.root.canonicalize().unwrap();
    std::os::unix::fs::symlink("real", tree.path("link")).unwrap();
    let args = ["-Ia", "-Ilink"];
    let reads = ["unit.c", "real/lib/y.h"];
    assert_eq!(noticed(&tree, &args, &reads, &["a/lib/y.h"]), ["a/lib/y.h"]);
}

/// A map for the build directory and one for the checkout give the same name.
#[test]
fn a_place_is_told_from_one_below_another_root_of_that_name() {
    let led = |checkout: &str, link: &str, path: &str| {
        let maps = ["", "/build", "/build/deep/er"].map(|below| CcPrefixMap {
            from: format!("{checkout}{below}"),
            to: "/root".to_owned(),
        });
        let link_map = CcPrefixMap {
            from: link.to_owned(),
            to: "/root".to_owned(),
        };
        let maps = [&maps[..], &[link_map]].concat();
        let cwds = [checkout, link].map(|root| PathBuf::from(format!("{root}/build")));
        let path = path.replace('@', checkout).replace('~', link);
        place_led_to(Path::new(&path), &maps, [&cwds[0], &cwds[1]])
    };
    let one = |path| led("/c/one", "/links/way/one", path);
    let named = |name: &str, root| (name.as_bytes().to_vec(), root);
    assert_eq!(one("@/v"), named("/root/v", Some((0, 1))));
    assert_eq!(one("@/build/v"), named("/root/v", Some((0, 0))));
    assert_eq!(one("~/v"), named("/root/v", Some((1, 1))));
    // Not above the working directory, and no root at all.
    assert_eq!(one("@/build/deep/er/v"), named("/root/v", None));
    assert_eq!(one("/usr/v"), named("/usr/v", None));
    for path in ["@/v", "@/build/v", "~/v", "/usr/v"] {
        assert_eq!(led("/d/e/two", "/way/two", path), one(path), "{path}");
    }
}

/// Lossy text would give both the same name.
#[cfg(unix)]
#[test]
fn a_place_is_named_by_its_bytes() {
    use std::os::unix::ffi::OsStrExt;
    let led = |name: &[u8]| {
        let path = Path::new("/c").join(OsStr::from_bytes(name));
        place_led_to(&path, &[], [Path::new("/c"); 2])
    };
    assert_ne!(led(b"v\xff"), led(b"v\xfe"));
}

/// Each header of a chain through `../` is one more directory, however long
/// its spelling gets.
#[test]
fn a_chain_of_parent_includes_costs_one_listing_a_directory() {
    let cost = |steps: usize| {
        let tree = Tree::new(&[("unit.c", "#include <m0/h.h>\n")]);
        let mut reads = vec!["unit.c".to_owned()];
        let mut spelling = "inc/m0".to_owned();
        for step in 0..steps {
            let next = format!("#include \"../m{}/h.h\"\n// {step}\n", step + 1);
            tree.write(&format!("inc/m{step}/h.h"), &next);
        }
        for step in 1..=steps {
            reads.push(format!("{spelling}/h.h"));
            spelling = format!("{spelling}/../m{step}");
        }
        let reads = reads.iter().map(String::as_str).collect::<Vec<_>>();
        tree.lookups(&["-Iinc"], &reads).answers("memo").cost
    };
    let (short, long) = (cost(10), cost(20));
    assert_eq!(long.listings - short.listings, 10);
    assert_eq!(long.directories - short.directories, 20);
    assert_eq!(long.files, short.files);
    assert!(long.listings <= 20 + 2, "{long:?}");
}

/// Most search directories have none of the directories operands name.
#[test]
fn a_missing_first_directory_is_seen_in_the_listing() {
    let tree = Tree::new(&[
        ("unit.c", "#include <sys/x.h>\n#include <sys/deep/y.h>\n"),
        ("a/a", ""),
        ("b/sys/x.h", ""),
    ]);
    let lookups = tree.lookups(&["-Ia", "-Ib"], &["unit.c", "b/sys/x.h"]);
    // `unit.c`'s, `a`, `b`, `b/sys` for the read and the operand, and the
    // missing `b/sys/deep`.
    let cost = lookups.answers("memo").cost;
    assert_eq!((cost.directories, cost.listings, cost.files), (6, 4, 0));
}

/// `a/..` needs an `a` everywhere but on Windows, which drops the pair.
#[test]
fn the_first_directory_of_an_operand_can_rule_a_base_out() {
    let mut names = OperandPaths::default();
    for operand in ["a/b/x.h", "a/../x.h", "../a/x.h", "/a/x.h", "x.h"] {
        names.push(Path::new(operand));
    }
    let first = names
        .names
        .iter()
        .map(|(parent, _)| {
            let first = names.parents[*parent as usize].first.as_ref();
            first.and_then(|first| first.raw.to_str())
        })
        .collect::<Vec<_>>();
    let climbing = cfg!(unix).then_some("a");
    assert_eq!(first, [Some("a"), climbing, None, None, None]);
}

#[test]
fn a_directory_is_identified_through_any_path() {
    let tree = Tree::new(&[("a/x", ""), ("b/x", "")]);
    let id = |path: &str| directory_id(&tree.path(path));
    assert!(id("a").is_some());
    assert_eq!(id("a"), id("b/../a"));
    assert_ne!(id("a"), id("b"));
    assert_eq!(id("a/x"), None);
    assert_eq!(id("missing"), None);
}

#[test]
fn msvc_system_directories_are_searched() {
    let tree = Tree::new(&[]);
    let env = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(tree.root.clone()),
        None,
        tree.root.clone(),
    );
    for flag in ["/imsvc", "-imsvc", "/external:I", "-external:I"] {
        let args = s(&["clang-cl", "/c", "unit.c", flag, "sys"]);
        let parsed = CcArgs::parse_for(&args, &env).unwrap();
        let search = IncludeSearch::new(&parsed, &parsed, &[], true).unwrap();
        let dirs = search
            .dirs
            .iter()
            .map(|dir| (dir.path.clone(), dir.group, dir.ordered))
            .collect::<Vec<_>>();
        assert_eq!(
            dirs,
            [(tree.path("sys"), Group::Toolchain, false)],
            "{flag}"
        );
    }
}
