//! `dfs damage-events` - REQ-RELIABILITY-005 in `requirements/non-functional/reliability.md`.
//! Lists the lasting record of damage findings (DESIGN-INTEGRITY-002 in
//! `docs/design/damaged-data.md`) without mounting.

use std::path::Path;

use crate::time_format::{TimeDisplay, format_time};

/// One event as one line: the time, the check that found the damage, what was done, and the
/// entry's repository path at the time (`-` without one). The two text columns are padded to
/// their longest value, so the paths line up.
pub(crate) fn format_event(event: &db::DamageEvent, display: TimeDisplay) -> String {
    let check = match event.found_by {
        db::DamageCheck::RecoveryCheck => "recovery check",
        db::DamageCheck::Verification => "verification",
        db::DamageCheck::RestoreValidity => "restore check",
    };
    let action = match event.action {
        db::DamageAction::ReplacedByPlaceholder => "replaced by a placeholder",
        db::DamageAction::KeptInTree => "kept unchanged",
        db::DamageAction::AlreadyDeleted => "already deleted",
        db::DamageAction::NoEntry => "no file",
        db::DamageAction::NoLongerDamaged => "no longer damaged",
    };
    format!(
        "{} {check:<14} {action:<25} {}",
        format_time(event.time_millis, display),
        event.path.as_deref().unwrap_or("-")
    )
}

fn try_run(
    repo_path: &Path,
    default_path_used: bool,
    assume_read_only_medium: bool,
    display: TimeDisplay,
) -> Result<String, String> {
    // DESIGN-METADATA-013: validates an explicit --assume-read-only-medium against what actually
    // happens, the same as `dfs list`.
    let repo = match crate::dangerous_option::open_read_only(repo_path, assume_read_only_medium) {
        Ok(repo) => repo,
        Err(db::Error::NoRepositoryHere(_)) if default_path_used => {
            return Err(format!(
                "error: no repository found at the default location ({}).\n\
                 Pass a repository path explicitly instead.",
                repo_path.display()
            ));
        }
        Err(err) => return Err(format!("error: {err}")),
    };
    crate::session_state::warn_if_session_open(&repo);
    let events = repo
        .damage_events()
        .map_err(|err| format!("error: {err}"))?;
    if events.is_empty() {
        return Ok("no damage recorded".to_string());
    }
    Ok(events
        .iter()
        .map(|event| format_event(event, display))
        .collect::<Vec<_>>()
        .join("\n"))
}

pub fn run(
    repo_path: &Path,
    default_path_used: bool,
    assume_read_only_medium: bool,
    display: TimeDisplay,
) {
    match try_run(
        repo_path,
        default_path_used,
        assume_read_only_medium,
        display,
    ) {
        Ok(message) => println!("{message}"),
        Err(message) => {
            eprintln!("{message}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TIME: i64 = 1_700_000_000_000;

    fn event(
        found_by: db::DamageCheck,
        action: db::DamageAction,
        path: Option<&str>,
    ) -> db::DamageEvent {
        db::DamageEvent {
            time_millis: TIME,
            found_by,
            action,
            path: path.map(str::to_string),
            content_id: 7,
        }
    }

    #[test]
    fn format_event_names_the_check_the_action_and_the_path() {
        use db::DamageAction::*;
        use db::DamageCheck::*;
        let cases = [
            (
                event(RecoveryCheck, ReplacedByPlaceholder, Some("/d/a.txt")),
                "2023-11-14T22:13:20Z recovery check replaced by a placeholder /d/a.txt",
            ),
            (
                event(Verification, KeptInTree, Some("/b")),
                "2023-11-14T22:13:20Z verification   kept unchanged            /b",
            ),
            (
                event(RecoveryCheck, AlreadyDeleted, Some("/x/c")),
                "2023-11-14T22:13:20Z recovery check already deleted           /x/c",
            ),
            (
                event(Verification, NoEntry, None),
                "2023-11-14T22:13:20Z verification   no file                   -",
            ),
            (
                event(RestoreValidity, ReplacedByPlaceholder, Some("/r")),
                "2023-11-14T22:13:20Z restore check  replaced by a placeholder /r",
            ),
            (
                event(Verification, NoLongerDamaged, Some("/n")),
                "2023-11-14T22:13:20Z verification   no longer damaged         /n",
            ),
        ];
        for (event, expected) in cases {
            assert_eq!(format_event(&event, TimeDisplay::Utc), expected);
        }
    }

    #[test]
    fn a_repository_without_events_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        db::init_repository(&repo_root, db::RepositorySettings::new(20, TIME)).unwrap();

        let output = try_run(&repo_root, false, false, TimeDisplay::Utc).unwrap();

        assert_eq!(output, "no damage recorded");
    }

    #[test]
    fn a_repository_with_events_lists_one_line_per_event() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        db::init_repository(&repo_root, db::RepositorySettings::new(20, TIME)).unwrap();
        {
            let repo = db::open_repository(&repo_root).unwrap();
            let (chunk, _) = crate::test_support::test_chunk(&repo, 10, &[0x11; 20]).unwrap();
            let content = repo
                .find_or_create_content(10, &[0x22; 20], &[chunk])
                .unwrap();
            repo.settle_file(0, "a.txt", TIME, content).unwrap();
            repo.record_damage(&[chunk], db::DamageCheck::Verification, TIME, content)
                .unwrap();
        }

        let output = try_run(&repo_root, false, false, TimeDisplay::Utc).unwrap();

        assert_eq!(
            output,
            "2023-11-14T22:13:20Z verification   kept unchanged            /a.txt"
        );
    }
}
