//! Static contracts for the first-public release documentation and gates.

use time::{macros::format_description, Date};

fn dated_field(document: &str, prefix: &str) -> Option<Date> {
    let mut fields = document
        .lines()
        .filter_map(|line| line.strip_prefix(prefix));
    let field = fields.next()?;
    if fields.next().is_some() {
        return None;
    }
    let date = Date::parse(field, format_description!("[year]-[month]-[day]")).ok()?;
    (date
        .format(format_description!("[year]-[month]-[day]"))
        .ok()?
        == field)
        .then_some(date)
}

fn consistent_release_date(changelog: &str, notes: &str, release: &str) -> bool {
    let Some(date) = dated_field(changelog, "## [0.3.5] - ") else {
        return false;
    };
    dated_field(notes, "## v0.3.5 - ") == Some(date)
        && dated_field(release, "**Release Date**: ") == Some(date)
}

#[test]
fn current_release_dates_are_valid_and_consistent() {
    assert!(consistent_release_date(
        include_str!("../CHANGELOG.md"),
        include_str!("../RELEASE_NOTES.md"),
        include_str!("../docs/releases/v0.3.5.md"),
    ));
}

#[test]
fn release_date_validation_rejects_missing_duplicate_invalid_and_mixed_dates() {
    for date in ["2026-12-23", "2026-12-26"] {
        assert!(consistent_release_date(
            &format!("## [0.3.5] - {date}"),
            &format!("## v0.3.5 - {date}"),
            &format!("**Release Date**: {date}"),
        ));
    }
    let valid = [
        "## [0.3.5] - 2026-12-26",
        "## v0.3.5 - 2026-12-26",
        "**Release Date**: 2026-12-26",
    ];
    for index in 0..3 {
        for replacement in [
            String::new(),
            format!("{}\n{}", valid[index], valid[index]),
            valid[index].replace("2026-12-26", "2026-02-30"),
            valid[index].replace("2026-12-26", "2026-1-1"),
            valid[index].replace("2026-12-26", "unreleased"),
            valid[index].replace("2026-12-26", "2026-12-23"),
        ] {
            let mut documents = valid.map(str::to_string);
            documents[index] = replacement;
            assert!(!consistent_release_date(
                &documents[0],
                &documents[1],
                &documents[2]
            ));
        }
    }
}

#[test]
fn release_notes_are_final_dated_and_distribution_honest() {
    let checkpoint = include_str!("../docs/releases/v0.3.0.md");
    assert!(checkpoint.contains("**Checkpoint Date**: 2026-08-27"));
    assert!(checkpoint.contains("Signed development checkpoint"));
    assert!(checkpoint.contains("no GitHub Release"));
    assert!(checkpoint.contains("no crates.io package"));

    let release = include_str!("../docs/releases/v0.3.1.md");
    assert!(release.contains("**Release Date**: 2026-08-27"));
    assert!(release.contains("First public GitHub binary release"));
    assert!(release.contains("not on crates.io"));
    assert!(!release.contains("**Release Date**: unreleased"));
    assert!(release.contains("[`/RELEASE_CHECKLIST.md`](../../RELEASE_CHECKLIST.md)"));
}

#[test]
fn changelog_has_checkpoint_and_first_public_entries() {
    let changelog = include_str!("../CHANGELOG.md");
    assert!(dated_field(changelog, "## [0.3.5] - ").is_some());
    assert!(dated_field(changelog, "## [0.3.4] - ").is_some());
    assert!(dated_field(changelog, "## [0.3.3] - ").is_some());
    assert!(dated_field(changelog, "## [0.3.2] - ").is_some());
    assert!(changelog.contains("## [0.3.1] - 2026-08-27"));
    assert!(changelog.contains("## [0.3.0] - 2026-08-27"));
    assert!(changelog.contains("Signed development checkpoint only"));
    assert!(!changelog.contains("## [0.3.1] - unreleased"));
    assert!(!changelog.contains("## [0.3.0] - unreleased"));
}

#[test]
fn root_release_notes_lead_with_current_and_keep_three() {
    let notes = include_str!("../RELEASE_NOTES.md");
    let current = notes
        .find("## v0.3.5 - ")
        .expect("root notes lead with the current release");
    let previous = notes
        .find("## v0.3.4 - 2026-11-08")
        .expect("root notes include the previous release");
    let two_back = notes
        .find("## v0.3.3 - 2026-10-22")
        .expect("root notes include the third most recent release");
    assert!(current < previous && previous < two_back);
    assert!(notes.contains("docs/releases/v0.3.5.md"));
    assert!(notes.contains("docs/releases/v0.3.3.md"));
    assert!(notes.contains("docs/releases/v0.3.4.md"));
    assert!(notes.contains("profile validate --all") && notes.contains("team_name"));
    assert!(!notes.contains("## v0.3.2"));
    let archived = include_str!("../docs/releases/v0.3.2.md");
    assert!(archived.contains("**Release Date**: 2026-10-10"));
    assert!(archived.contains("default off") || archived.contains("off unless you pass it"));
    assert!(notes.contains("not published"));
    assert!(!notes.contains("## v0.3.1"));
    assert!(!notes.contains("## v0.3.0"));
    // Older releases that rolled out of the root file remain archived.
    let first_public = include_str!("../docs/releases/v0.3.1.md");
    assert!(first_public.contains("First public GitHub binary release"));
    let checkpoint = include_str!("../docs/releases/v0.3.0.md");
    assert!(checkpoint.contains("Signed development checkpoint, not distributed"));
    assert_eq!(
        notes
            .lines()
            .filter(|line| line.starts_with("## v"))
            .count(),
        3,
        "root notes retain only the three most recent releases"
    );
}

#[test]
fn follow_docs_distinguish_output_exit_and_foreground_wake() {
    for document in [
        include_str!("../docs/getting-started.md"),
        include_str!("../docs/operator-guide.md"),
    ] {
        let lower = document.to_ascii_lowercase();
        assert!(lower.contains("emitted") && lower.contains("output"));
        assert!(lower.contains("only process exit"));
        assert!(lower.contains("foreground"));
        assert!(lower.contains("backlog"));
        assert!(lower.contains("live records"));
        assert!(lower.contains("watcher") || lower.contains("doorbell"));
    }
}

#[test]
fn public_license_files_and_registry_blockers_are_explicit() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    for license in ["LICENSE", "LICENSE-MIT", "LICENSE-APACHE"] {
        assert!(root.join(license).is_file(), "missing {license}");
    }

    let manifest = include_str!("../Cargo.toml");
    assert!(manifest.contains("publish = false"));
    assert!(manifest.contains("chanvoy-cli = { path = \"crates/chanvoy-cli\" }"));

    let notes = include_str!("../docs/releases/v0.3.1.md");
    assert!(notes.contains("unpublished workspace crates"));
    assert!(notes.contains("runtime git"));
}
