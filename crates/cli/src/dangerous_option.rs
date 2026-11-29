//! The one-line warning a command prints at start when it was explicitly given a potentially
//! dangerous option (REQ-OPERABILITY-009 in `requirements/non-functional/operability.md`). The
//! warning names the option, states its consequence, and points to the manual
//! (`docs/manual.md`), which explains it in more detail.

/// The consequence of `--assume-read-only-medium`, the same for every command that has it.
pub const ASSUME_READ_ONLY_MEDIUM: &str = "if another process modifies the repository while this \
                                           command has it open, the result is undefined and can \
                                           include data corruption";

/// Writes the warning for `option` to stderr.
pub fn warn(option: &str, consequence: &str) {
    eprintln!("{}", line(option, consequence));
}

/// [`db::open_repository_read_only_with_medium_assertion`], plus the `--assume-read-only-medium`
/// warning once the repository opened with the option in effect. An unnecessary option is refused
/// by the open itself (DESIGN-METADATA-013), so it never warns.
pub fn open_read_only(
    repo_root: &std::path::Path,
    assume_read_only_medium: bool,
) -> Result<db::Repository, db::Error> {
    let repo =
        db::open_repository_read_only_with_medium_assertion(repo_root, assume_read_only_medium)?;
    if assume_read_only_medium {
        warn("--assume-read-only-medium", ASSUME_READ_ONLY_MEDIUM);
    }
    Ok(repo)
}

fn line(option: &str, consequence: &str) -> String {
    format!(
        "warning: {option}: {consequence} (see \"Potentially dangerous options\" in the manual)"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_the_option_and_states_the_consequence() {
        assert_eq!(
            line("--best-effort", "something happens"),
            "warning: --best-effort: something happens \
             (see \"Potentially dangerous options\" in the manual)"
        );
    }
}
