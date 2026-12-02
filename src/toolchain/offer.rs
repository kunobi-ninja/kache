//! The optional driver shims of `kache init`: which of them a run links, and
//! the lines init prints about them. Architecture: `src/toolchain/README.md`.

#[cfg(unix)]
use std::path::Path;

use super::DriverShim;

/// What `kache init` decides about one optional driver shim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Choice {
    /// A kache link of the driver is in the shim directory, and the real tool
    /// is on PATH.
    Linked,
    /// Asked for by name, but no real tool is on PATH.
    NoTool,
    /// Asked for by name.
    Link,
    /// A run at a terminal that did not ask for it: offer it, default no.
    Ask,
    /// `--yes`, `--check` or input that is not a terminal, without the name:
    /// leave it out.
    Default,
    /// No real tool on PATH and not asked for: init says nothing about it.
    Unoffered,
}

/// One optional driver shim and what this run does about it.
pub(crate) struct Planned {
    pub(crate) driver: &'static DriverShim,
    pub(crate) choice: Choice,
    /// Whether this run links the shim.
    pub(crate) link: bool,
}

/// What a run finds for one optional driver.
struct Found {
    /// A real tool of the driver's name is on PATH.
    real_tool: bool,
    /// A kache link of the driver's name is in the shim directory.
    linked: bool,
}

/// Pure. `--yes` never links a shim: it accepts defaults, and the default is no.
pub(crate) fn choice(asked: bool, yes: bool, check: bool, real_tool: bool, linked: bool) -> Choice {
    if linked {
        Choice::Linked
    } else if !real_tool && asked {
        Choice::NoTool
    } else if !real_tool {
        Choice::Unoffered
    } else if asked {
        Choice::Link
    } else if yes || check {
        Choice::Default
    } else {
        Choice::Ask
    }
}

/// Plan every optional driver shim for one run of `kache init`. `asked` holds
/// the names given with `--with`; a name no driver offers is an error. `yes`
/// says that nobody answers: `--yes`, or input that is not a terminal.
/// `shim_dir` is the directory this run links shims in, none when it links
/// none. `ask` puts the question for one driver.
#[cfg(unix)]
pub(crate) fn plan(
    asked: &[String],
    yes: bool,
    check: bool,
    shim_dir: Option<&Path>,
    ask: impl FnMut(&DriverShim) -> anyhow::Result<bool>,
) -> anyhow::Result<Vec<Planned>> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    let target = crate::platform::frontend_selection()
        .ok()
        .map(|target| target.path);
    let on_disk = |driver: &DriverShim| {
        let name = driver.names.name;
        Found {
            real_tool: crate::compiler::shim::real_compiler_on(&path, name),
            linked: shim_dir.is_some_and(|dir| {
                kache_shims::farm::resolves_to_kache(&dir.join(name), target.as_deref(), &|path| {
                    path.canonicalize().ok()
                })
            }),
        }
    };
    plan_in(
        super::offers(),
        asked,
        yes,
        check,
        shim_dir.is_some(),
        on_disk,
        ask,
    )
}

/// [`plan`] over the given drivers. `ready` says that this run has a shim
/// directory to link in, and `on_disk` what it finds for a driver.
fn plan_in(
    offers: impl Iterator<Item = &'static DriverShim>,
    asked: &[String],
    yes: bool,
    check: bool,
    ready: bool,
    on_disk: impl Fn(&DriverShim) -> Found,
    mut ask: impl FnMut(&DriverShim) -> anyhow::Result<bool>,
) -> anyhow::Result<Vec<Planned>> {
    let offers: Vec<&'static DriverShim> = offers.collect();
    for name in asked {
        anyhow::ensure!(
            offers.iter().any(|driver| driver.names.name == name),
            "unknown optional shim `{name}`; available: {}",
            offers
                .iter()
                .map(|driver| driver.names.name)
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    offers
        .into_iter()
        .map(|driver| {
            let found = on_disk(driver);
            let asked = asked.iter().any(|name| name == driver.names.name);
            // A link with no tool behind it is pruned by the install, so it
            // does not count as linked.
            let choice = choice(
                asked,
                yes,
                check,
                found.real_tool,
                found.linked && found.real_tool,
            );
            let link = match choice {
                Choice::Link => ready && !check,
                Choice::Ask if ready => ask(driver)?,
                _ => false,
            };
            Ok(Planned {
                driver,
                choice,
                link,
            })
        })
        .collect()
}

/// The driver names the shim directory holds once the plan is applied: those
/// this run links, those a preview would link, and those linked before, which
/// a rerun keeps and points at this kache.
pub(crate) fn link_names(planned: &[Planned]) -> Vec<String> {
    planned
        .iter()
        .filter(|planned| planned.link || matches!(planned.choice, Choice::Linked | Choice::Link))
        .map(|planned| planned.driver.names.name.to_owned())
        .collect()
}

/// The shim's name in init's lines: the title of its offer.
fn title(driver: &DriverShim) -> &'static str {
    driver
        .offer
        .as_ref()
        .map_or(driver.names.name, |offer| offer.title)
}

/// The lines that present an offer: what the shim does, then what to know
/// before linking it.
pub(crate) fn pitch_lines(driver: &DriverShim) -> Vec<String> {
    driver
        .offer
        .iter()
        .flat_map(|offer| {
            [
                format!("  {}: {}", offer.title, offer.pitch),
                format!("    {}", offer.note),
            ]
        })
        .collect()
}

/// The question a run at a terminal puts for one driver.
pub(crate) fn question(driver: &DriverShim) -> String {
    format!("Link the {}?", title(driver))
}

/// What a preview says about the shims a run with the same flags would link.
pub(crate) fn preview_lines(planned: &[Planned]) -> Vec<String> {
    planned
        .iter()
        .filter(|planned| planned.choice == Choice::Link)
        .flat_map(|planned| {
            let mut lines = pitch_lines(planned.driver);
            lines.push(format!("    Would link the {}.", title(planned.driver)));
            lines
        })
        .collect()
}

/// One summary line per shim; none for a shim that was neither asked for nor
/// has its tool on PATH. "linked" states the plan, so this is for a run that
/// fails when a planned link is missing.
pub(crate) fn summary_lines(planned: &[Planned]) -> Vec<String> {
    planned.iter().filter_map(summary_line).collect()
}

/// The summary lines of the shims asked for by name whose tool is not on
/// PATH. `kache init --shims` prints these alone: its install report names
/// the links it made and the entries of the same name it left in place.
pub(crate) fn no_tool_lines(planned: &[Planned]) -> Vec<String> {
    planned
        .iter()
        .filter(|planned| planned.choice == Choice::NoTool)
        .filter_map(summary_line)
        .collect()
}

fn summary_line(planned: &Planned) -> Option<String> {
    let title = title(planned.driver);
    let name = planned.driver.names.name;
    match planned.choice {
        _ if planned.link => Some(format!("  ✓ {title}: linked")),
        Choice::Linked => Some(format!("  ✓ {title}: linked")),
        Choice::NoTool => Some(format!("  • {title}: skipped (no {name} on PATH)")),
        Choice::Unoffered => None,
        _ => Some(format!(
            "  • {title}: not linked (pass --with {name} to link it)"
        )),
    }
}

/// Printed in place of the summary when a shim was asked for by name but init
/// sets up no shell, so it links no shims.
pub(crate) fn manual_hints(planned: &[Planned]) -> Vec<String> {
    planned
        .iter()
        .filter(|planned| matches!(planned.choice, Choice::Link | Choice::NoTool))
        .map(|planned| {
            format!(
                "    To link the {}, use kache init --shims --with {}.",
                title(planned.driver),
                planned.driver.names.name
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::super::fake::TOOLCHAINS as FAKE;
    use super::super::{DriverShim, driver_shim_in, offers_in};
    use super::{
        Choice, Found, Planned, choice, link_names, manual_hints, no_tool_lines, pitch_lines,
        plan_in, preview_lines, question, summary_lines,
    };

    /// The two fake drivers with an offer, then the one without.
    fn drivers() -> [&'static DriverShim; 3] {
        let offered: Vec<_> = offers_in(FAKE).collect();
        let [otherc, sparec] = offered[..] else {
            panic!("two fake drivers have an offer");
        };
        [otherc, sparec, driver_shim_in(FAKE, "fakec").unwrap()]
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    fn never(_: &DriverShim) -> anyhow::Result<bool> {
        panic!("nobody is asked")
    }

    /// The same findings for every driver.
    fn found(real_tool: bool, linked: bool) -> impl Fn(&DriverShim) -> Found {
        move |_| Found { real_tool, linked }
    }

    fn outcome(planned: &[Planned]) -> Vec<(&'static str, Choice, bool)> {
        planned
            .iter()
            .map(|planned| (planned.driver.names.name, planned.choice, planned.link))
            .collect()
    }

    fn planned(driver: &'static DriverShim, choice: Choice, link: bool) -> Planned {
        Planned {
            driver,
            choice,
            link,
        }
    }

    #[test]
    fn the_choice_defaults_to_no() {
        use Choice::*;
        // asked, yes, check, real tool, linked
        for (given, expected) in [
            ((true, true, false, true, true), Linked),
            ((false, false, false, true, true), Linked),
            ((true, false, false, false, false), NoTool),
            ((false, false, false, false, false), Unoffered),
            ((false, true, true, false, false), Unoffered),
            ((true, true, true, true, false), Link),
            ((true, false, false, true, false), Link),
            ((false, true, false, true, false), Default),
            ((false, false, true, true, false), Default),
            ((false, false, false, true, false), Ask),
        ] {
            let (asked, yes, check, real_tool, linked) = given;
            assert_eq!(
                choice(asked, yes, check, real_tool, linked),
                expected,
                "{given:?}"
            );
        }
    }

    #[test]
    fn only_drivers_with_an_offer_are_planned() {
        let planned = plan_in(
            offers_in(FAKE),
            &[],
            true,
            false,
            true,
            found(true, false),
            never,
        )
        .unwrap();
        assert_eq!(
            outcome(&planned),
            [
                ("otherc", Choice::Default, false),
                ("sparec", Choice::Default, false)
            ]
        );
    }

    #[test]
    fn a_name_links_with_a_real_tool_and_a_shim_directory() {
        let asked = names(&["otherc"]);
        let run = |check: bool, ready: bool, real_tool: bool| {
            let planned = plan_in(
                offers_in(FAKE),
                &asked,
                true,
                check,
                ready,
                found(real_tool, false),
                never,
            )
            .unwrap();
            outcome(&planned)
        };
        assert_eq!(
            run(false, true, true),
            [
                ("otherc", Choice::Link, true),
                ("sparec", Choice::Default, false)
            ]
        );
        // No tool: nothing links, and the driver that was not named stays out.
        assert_eq!(
            run(false, true, false),
            [
                ("otherc", Choice::NoTool, false),
                ("sparec", Choice::Unoffered, false)
            ]
        );
        // A run that links no shims.
        assert_eq!(run(false, false, true)[0], ("otherc", Choice::Link, false));
        // A preview links nothing.
        assert_eq!(run(true, true, true)[0], ("otherc", Choice::Link, false));
        assert_eq!(run(true, false, true)[0], ("otherc", Choice::Link, false));
    }

    #[test]
    fn a_declined_question_links_nothing() {
        let put = RefCell::new(Vec::new());
        let planned = plan_in(
            offers_in(FAKE),
            &[],
            false,
            false,
            true,
            found(true, false),
            |driver| {
                put.borrow_mut().push(driver.names.name);
                Ok(false)
            },
        )
        .unwrap();
        assert_eq!(
            outcome(&planned),
            [
                ("otherc", Choice::Ask, false),
                ("sparec", Choice::Ask, false)
            ]
        );
        assert_eq!(*put.borrow(), ["otherc", "sparec"]);
    }

    #[test]
    fn an_accepted_question_links() {
        let run = |ready: bool, ask: fn(&DriverShim) -> anyhow::Result<bool>| {
            plan_in(
                offers_in(FAKE),
                &[],
                false,
                false,
                ready,
                found(true, false),
                ask,
            )
        };
        assert_eq!(
            outcome(&run(true, |_| Ok(true)).unwrap()),
            [("otherc", Choice::Ask, true), ("sparec", Choice::Ask, true)]
        );
        // Each answer belongs to the driver it was put for.
        assert_eq!(
            outcome(&run(true, |driver| Ok(driver.names.name == "sparec")).unwrap()),
            [
                ("otherc", Choice::Ask, false),
                ("sparec", Choice::Ask, true)
            ]
        );
        // A run that links no shims puts no question.
        assert_eq!(
            outcome(&run(false, never).unwrap()),
            [
                ("otherc", Choice::Ask, false),
                ("sparec", Choice::Ask, false)
            ]
        );
        let failed = run(true, |_| anyhow::bail!("no answer")).err().unwrap();
        assert_eq!(failed.to_string(), "no answer");
    }

    #[test]
    fn yes_and_a_preview_put_no_question_and_link_nothing() {
        for (yes, check) in [(true, false), (false, true), (true, true)] {
            let planned = plan_in(
                offers_in(FAKE),
                &[],
                yes,
                check,
                true,
                found(true, false),
                never,
            )
            .unwrap();
            assert_eq!(
                outcome(&planned),
                [
                    ("otherc", Choice::Default, false),
                    ("sparec", Choice::Default, false)
                ],
                "yes={yes} check={check}"
            );
        }
    }

    #[test]
    fn a_link_counts_only_with_its_tool_behind_it() {
        let run = |asked: &[&str], on_disk: fn(&DriverShim) -> Found| {
            let planned = plan_in(
                offers_in(FAKE),
                &names(asked),
                false,
                false,
                true,
                on_disk,
                never,
            )
            .unwrap();
            outcome(&planned)
        };
        // Each driver gets its own findings: one is linked, the other is not on PATH.
        assert_eq!(
            run(&[], |driver| Found {
                real_tool: driver.names.name == "otherc",
                linked: driver.names.name == "otherc",
            }),
            [
                ("otherc", Choice::Linked, false),
                ("sparec", Choice::Unoffered, false)
            ]
        );
        // A link whose tool is gone is not kept.
        assert_eq!(
            run(&["otherc"], |_| Found {
                real_tool: false,
                linked: true,
            }),
            [
                ("otherc", Choice::NoTool, false),
                ("sparec", Choice::Unoffered, false)
            ]
        );
    }

    #[test]
    fn an_unknown_name_is_rejected_with_the_names_on_offer() {
        // The second name is a driver, but one without an offer.
        for unknown in ["nope", "fakec"] {
            let error = plan_in(
                offers_in(FAKE),
                &names(&["otherc", unknown]),
                true,
                false,
                true,
                found(true, false),
                never,
            )
            .err()
            .unwrap();
            assert_eq!(
                error.to_string(),
                format!("unknown optional shim `{unknown}`; available: otherc, sparec")
            );
        }
    }

    /// The registered drivers, with no question put and no shim directory.
    /// What is on `PATH` decides only between the two choices that say no.
    #[cfg(unix)]
    #[test]
    fn the_registered_offers_are_planned_and_other_names_rejected() {
        let offered: Vec<&str> = super::super::offers()
            .map(|driver| driver.names.name)
            .collect();
        assert!(!offered.is_empty());
        let planned = super::plan(&[], true, false, None, never).unwrap();
        let rows = outcome(&planned);
        assert_eq!(
            rows.iter().map(|(name, ..)| *name).collect::<Vec<_>>(),
            offered
        );
        for (name, choice, link) in rows {
            assert!(
                matches!(choice, Choice::Default | Choice::Unoffered),
                "{name}: {choice:?}"
            );
            assert!(!link, "{name}");
        }
        let error = super::plan(&names(&["no-such-shim"]), true, false, None, never)
            .err()
            .unwrap();
        assert_eq!(
            error.to_string(),
            format!(
                "unknown optional shim `no-such-shim`; available: {}",
                offered.join(", ")
            )
        );
    }

    #[test]
    fn only_a_shim_without_its_tool_gets_a_no_tool_line() {
        let [otherc, sparec, _] = drivers();
        // A planned link gets no line: the install may leave an entry of
        // that name in place, and its report says which it did.
        for (choice, link) in [
            (Choice::Link, true),
            (Choice::Link, false),
            (Choice::Ask, true),
            (Choice::Ask, false),
            (Choice::Linked, false),
            (Choice::Default, false),
            (Choice::Unoffered, false),
        ] {
            assert!(
                no_tool_lines(&[planned(otherc, choice, link)]).is_empty(),
                "{choice:?} link={link}"
            );
        }
        assert_eq!(
            no_tool_lines(&[
                planned(otherc, Choice::Link, true),
                planned(sparec, Choice::NoTool, false),
            ]),
            ["  • sparec shim: skipped (no sparec on PATH)"]
        );
        assert_eq!(
            no_tool_lines(&[planned(otherc, Choice::NoTool, false)]),
            ["  • otherc shim (EXPERIMENTAL): skipped (no otherc on PATH)"]
        );
    }

    #[test]
    fn link_names_are_the_shims_linked_now_planned_or_kept() {
        let [otherc, sparec, _] = drivers();
        for (choice, link, listed) in [
            (Choice::Ask, true, true),
            (Choice::Link, true, true),
            // A preview of a named shim.
            (Choice::Link, false, true),
            (Choice::Linked, false, true),
            (Choice::Ask, false, false),
            (Choice::Default, false, false),
            (Choice::NoTool, false, false),
            (Choice::Unoffered, false, false),
        ] {
            let names = link_names(&[
                planned(otherc, choice, link),
                planned(sparec, Choice::Default, false),
            ]);
            let expected: &[&str] = if listed { &["otherc"] } else { &[] };
            assert_eq!(names, expected, "{choice:?} link={link}");
        }
        assert_eq!(
            link_names(&[
                planned(otherc, Choice::Linked, false),
                planned(sparec, Choice::Ask, true)
            ]),
            ["otherc", "sparec"]
        );
    }

    #[test]
    fn summaries_use_the_words_of_the_offer() {
        let [otherc, sparec, _] = drivers();
        let line = |choice: Choice, link: bool| summary_lines(&[planned(otherc, choice, link)]);
        for (choice, link) in [
            (Choice::Link, true),
            (Choice::Ask, true),
            (Choice::Linked, false),
        ] {
            assert_eq!(
                line(choice, link),
                ["  ✓ otherc shim (EXPERIMENTAL): linked"],
                "{choice:?}"
            );
        }
        assert_eq!(
            line(Choice::NoTool, false),
            ["  • otherc shim (EXPERIMENTAL): skipped (no otherc on PATH)"]
        );
        for choice in [Choice::Ask, Choice::Default, Choice::Link] {
            assert_eq!(
                line(choice, false),
                ["  • otherc shim (EXPERIMENTAL): not linked (pass --with otherc to link it)"],
                "{choice:?}"
            );
        }
        assert!(line(Choice::Unoffered, false).is_empty());
        assert_eq!(
            summary_lines(&[
                planned(otherc, Choice::Unoffered, false),
                planned(sparec, Choice::Default, false),
            ]),
            ["  • sparec shim: not linked (pass --with sparec to link it)"]
        );
    }

    #[test]
    fn manual_hints_name_the_shims_asked_for() {
        let [otherc, sparec, _] = drivers();
        assert_eq!(
            manual_hints(&[
                planned(otherc, Choice::Link, false),
                planned(sparec, Choice::NoTool, false),
            ]),
            [
                "    To link the otherc shim (EXPERIMENTAL), use kache init --shims --with otherc.",
                "    To link the sparec shim, use kache init --shims --with sparec.",
            ]
        );
        for choice in [
            Choice::Linked,
            Choice::Ask,
            Choice::Default,
            Choice::Unoffered,
        ] {
            assert!(
                manual_hints(&[planned(otherc, choice, false)]).is_empty(),
                "{choice:?}"
            );
        }
    }

    #[test]
    fn a_preview_presents_the_shims_it_would_link() {
        let [otherc, sparec, _] = drivers();
        assert_eq!(
            preview_lines(&[
                planned(otherc, Choice::Link, false),
                planned(sparec, Choice::Default, false),
            ]),
            [
                "  otherc shim (EXPERIMENTAL): otherc builds wait for a slot",
                "    Other support may change.",
                "    Would link the otherc shim (EXPERIMENTAL).",
            ]
        );
        for choice in [
            Choice::Linked,
            Choice::NoTool,
            Choice::Ask,
            Choice::Default,
            Choice::Unoffered,
        ] {
            assert!(
                preview_lines(&[planned(sparec, choice, false)]).is_empty(),
                "{choice:?}"
            );
        }
    }

    #[test]
    fn the_offer_and_the_question_use_the_rows_words() {
        let [otherc, sparec, fakec] = drivers();
        assert_eq!(
            pitch_lines(sparec),
            [
                "  sparec shim: sparec builds wait too",
                "    Spare support is new."
            ]
        );
        assert_eq!(question(otherc), "Link the otherc shim (EXPERIMENTAL)?");
        // A driver without an offer has no words of its own.
        assert!(pitch_lines(fakec).is_empty());
        assert_eq!(question(fakec), "Link the fakec?");
    }
}
