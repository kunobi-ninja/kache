use super::*;

fn roots() -> Vec<(String, &'static str)> {
    vec![
        ("/w/app".to_string(), "workspace"),
        ("/w/app/target".to_string(), "target_dir"),
        ("/w/app/target/debug/build/gen-1/out".to_string(), "out_dir"),
    ]
}

fn fields_of(updates: &[(&'static str, &[u8])]) -> BTreeMap<String, Vec<String>> {
    let mut scan = TaintScan::new(roots());
    for (field, bytes) in updates {
        scan.scan(field, bytes);
    }
    scan.into_taints().tainted
}

fn named(entries: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
    entries
        .iter()
        .map(|(field, roots)| {
            (
                field.to_string(),
                roots.iter().map(|root| root.to_string()).collect(),
            )
        })
        .collect()
}

#[test]
fn a_root_in_a_field_names_the_field_and_the_root() {
    assert_eq!(
        fields_of(&[
            ("args", b"cfg:gen=\"/w/app/gen.rs\""),
            ("sources", b"<WORKSPACE>/src/lib.rs"),
        ]),
        named(&[("args", &["workspace"])])
    );
}

#[test]
fn a_path_is_credited_to_the_most_specific_root_only() {
    assert_eq!(
        fields_of(&[(
            "env_deps",
            b"OUT_DIR=/w/app/target/debug/build/gen-1/out/a.rs"
        )]),
        named(&[("env_deps", &["out_dir"])])
    );
    assert_eq!(
        fields_of(&[("link", b"-L/w/app/target/debug/deps")]),
        named(&[("link", &["target_dir"])])
    );
    assert_eq!(
        fields_of(&[("args", b"/w/app/x /w/app/target/y")]),
        named(&[("args", &["target_dir", "workspace"])]),
        "two paths in one update name both roots"
    );
}

#[test]
fn a_root_matches_only_as_a_whole_path() {
    for text in [
        &b"/w/apps/x"[..],
        b"/w/app.rs",
        b"/w/app-2/x",
        b"/old/w/app/x",
        b"<WORKSPACE>/w/app/x",
        b"x/w/app",
        b"\\/w/app",
        b"x>/w/app",
    ] {
        assert!(
            fields_of(&[("args", text)]).is_empty(),
            "{}",
            String::from_utf8_lossy(text)
        );
    }
    for text in [
        &b"/w/app"[..],
        b"/w/app/x",
        b"/w/app\\x",
        b"=/w/app",
        b" /w/app\"",
        b"-I/w/app/include",
        b"-L/w/app",
        b"-F/w/app",
        b"-B/w/app",
    ] {
        assert_eq!(
            fields_of(&[("args", text)]),
            named(&[("args", &["workspace"])]),
            "{}",
            String::from_utf8_lossy(text)
        );
    }
}

#[test]
fn a_windows_root_matches_after_a_verbatim_prefix() {
    let mut scan = TaintScan::new(vec![(r"C:\w\app".to_string(), "cwd")]);
    scan.scan("args", br"-Lnative=\\?\C:\w\app\lib");
    scan.scan("link", br"//?/C:\w\app");
    scan.scan("sources", br"D:\C:\w\app");
    assert_eq!(
        scan.into_taints().tainted,
        named(&[("args", &["cwd"]), ("link", &["cwd"])])
    );
}

#[test]
fn a_root_that_ends_in_a_separator_matches_the_paths_below_it() {
    let mut scan = TaintScan::new(vec![
        ("/w/".to_string(), "base_dir"),
        (r"D:\".to_string(), "cwd"),
    ]);
    scan.scan("args", b"/w/app/x");
    scan.scan("link", br"-LD:\src\lib");
    scan.scan("crate", b"/v/w/app");
    assert_eq!(
        scan.into_taints().tainted,
        named(&[("args", &["base_dir"]), ("link", &["cwd"])])
    );
}

#[test]
fn each_update_starts_on_a_boundary() {
    assert_eq!(
        fields_of(&[("sources", b"<WORKSPACE>"), ("args", b"/w/app/x")]),
        named(&[("args", &["workspace"])])
    );
}

#[test]
fn a_field_is_named_once_and_its_roots_are_sorted() {
    assert_eq!(
        fields_of(&[
            ("args", b"/w/app/target"),
            ("args", b"/w/app/a"),
            ("args", b"/w/app/b"),
        ]),
        named(&[("args", &["target_dir", "workspace"])])
    );
}

#[test]
fn identical_spellings_keep_the_first_name_and_empty_ones_are_dropped() {
    let mut scan = TaintScan::new(vec![
        (String::new(), "base_dir"),
        ("/w/app".to_string(), "cwd"),
        ("/w/app".to_string(), "workspace"),
    ]);
    scan.scan("args", b"/w/app");
    scan.scan("crate", b"");
    assert_eq!(scan.into_taints().tainted, named(&[("args", &["cwd"])]));
}

#[test]
fn no_roots_find_nothing() {
    let mut scan = TaintScan::new(Vec::new());
    scan.scan("args", b"/w/app");
    assert!(scan.into_taints().tainted.is_empty());
}

#[test]
fn an_update_shorter_than_every_root_is_skipped() {
    let mut scan = TaintScan::new(vec![("/w/app".to_string(), "cwd")]);
    assert_eq!(scan.shortest, 6);
    scan.scan("args", b"/w/ap");
    assert!(scan.found.is_empty());
    scan.scan("args", b"/w/app");
    assert_eq!(scan.into_taints().tainted, named(&[("args", &["cwd"])]));
}

#[test]
fn a_value_kept_on_purpose_is_named_by_its_variable_and_reason_and_a_skipped_one_not_at_all() {
    let mut scan = TaintScan::new(roots());
    scan.scan_as(ScanAs::Kept(
        "CARGO_MANIFEST_DIR".to_string(),
        PathKeptReason::ManifestDir,
    ));
    scan.scan("env_deps", b"/w/app/crates/x");
    scan.scan_as(ScanAs::Kept(
        "CARGO_BIN_EXE_app".to_string(),
        PathKeptReason::NotPathOnly,
    ));
    scan.scan("env_deps", b"/w/app/target/debug/app");
    scan.scan_as(ScanAs::Skipped);
    scan.scan("env_deps", b"/w/app/target/debug/build/gen-1/out");
    scan.scan_as(ScanAs::Tainted);
    scan.scan("env_deps", b"/w/app/target/y");
    let kept = |reason, root: &str| PathKeptEnvDep {
        reason,
        roots: vec![root.to_string()],
    };
    assert_eq!(
        scan.into_taints(),
        PathTaints {
            tainted: named(&[("env_deps", &["target_dir"])]),
            kept: BTreeMap::from([
                (
                    "CARGO_BIN_EXE_app".to_string(),
                    kept(PathKeptReason::NotPathOnly, "target_dir"),
                ),
                (
                    "CARGO_MANIFEST_DIR".to_string(),
                    kept(PathKeptReason::ManifestDir, "workspace"),
                ),
            ]),
        }
    );
}
