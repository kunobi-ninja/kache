use super::*;

fn scan_of(roots: &[(&str, &'static str)]) -> TaintScan {
    TaintScan::new(
        roots
            .iter()
            .map(|(spelling, name)| (spelling.to_string(), *name))
            .collect(),
    )
}

fn fields_of(updates: &[(&'static str, &[u8])]) -> BTreeMap<String, Vec<String>> {
    let mut scan = scan_of(&[
        ("/w/app", "workspace"),
        ("/w/app/target", "target_dir"),
        ("/w/app/target/debug/build/gen-1/out", "out_dir"),
    ]);
    for (field, bytes) in updates {
        scan.scan(field, bytes);
    }
    scan.into_fields()
}

fn named(entries: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
    entries
        .iter()
        .map(|(field, roots)| {
            let roots = roots.iter().map(|root| root.to_string()).collect();
            (field.to_string(), roots)
        })
        .collect()
}

#[test]
fn a_path_is_credited_to_its_field_and_the_most_specific_root() {
    assert_eq!(
        fields_of(&[
            ("args", b"cfg:gen=\"/w/app/gen.rs\""),
            ("args", b"/w/app/b /w/app/target/y"),
            ("env_cfg", b"/w/app/target/debug/build/gen-1/out/a.rs"),
            ("link", b"-L/w/app/target/debug/deps"),
            ("sources", b"<WORKSPACE>/src/lib.rs"),
        ]),
        named(&[
            ("args", &["target_dir", "workspace"]),
            ("env_cfg", &["out_dir"]),
            ("link", &["target_dir"]),
        ])
    );
}

#[test]
fn a_root_matches_only_as_a_whole_path() {
    for text in [
        &b"/w/apps/x"[..],
        b"/w/app.rs",
        b"/w/app-2/x",
        "/w/app\u{e9}/x".as_bytes(),
        b"/old/w/app/x",
        b"<WORKSPACE>/w/app/x",
        b"x/w/app",
        b"\\/w/app",
        b"/w/ap",
    ] {
        let text_lossy = String::from_utf8_lossy(text);
        assert!(fields_of(&[("args", text)]).is_empty(), "{text_lossy}");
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
fn windows_and_trailing_separator_spellings_match() {
    let mut scan = scan_of(&[(r"C:\w\app", "cwd"), ("/w/", "base_dir"), (r"D:\", "cwd")]);
    scan.scan("args", br"-Lnative=\\?\C:\w\app\lib");
    scan.scan("link", br"//?/C:\w\app");
    scan.scan("sources", br"X:\C:\w\app");
    scan.scan("env_cfg", b"/w/app/x");
    scan.scan("env_deps", br"-LD:\src\lib");
    assert_eq!(
        scan.into_fields(),
        named(&[
            ("args", &["cwd"]),
            ("env_cfg", &["base_dir"]),
            ("env_deps", &["cwd"]),
            ("link", &["cwd"]),
        ])
    );
}

#[test]
fn identical_spellings_keep_the_first_name() {
    let mut scan = scan_of(&[
        ("/w/app", "cwd"),
        ("/v", "base_dir"),
        ("/w/app", "workspace"),
    ]);
    scan.scan("args", b"/w/app");
    assert_eq!(scan.into_fields(), named(&[("args", &["cwd"])]));

    let mut none = scan_of(&[]);
    none.scan("args", b"/w/app");
    assert!(none.into_fields().is_empty());
}

#[test]
fn a_paused_scan_reports_nothing_until_it_resumes() {
    let mut scan = scan_of(&[("/w/app", "cwd")]);
    scan.pause(true);
    scan.scan("env_deps", b"/w/app/x");
    scan.pause(false);
    scan.scan("args", b"/w/app/x");
    assert_eq!(scan.into_fields(), named(&[("args", &["cwd"])]));
}
