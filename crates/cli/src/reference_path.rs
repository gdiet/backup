//! The `--reference` path of `dfs ingest`, with the wildcards of REQ-INGEST-010 in
//! `requirements/functional/ingest.md` resolved.

use crate::ignore_rules::matches_segment;

/// The directory that `--reference` stands for.
#[derive(Debug)]
pub(crate) struct Reference {
    pub(crate) id: i64,
    pub(crate) path: String,
    /// Whether the path was found through a wildcard, rather than named on the command line.
    pub(crate) from_wildcard: bool,
}

/// Resolves `reference` to an existing directory of `repo`. Any segment can contain `*` (any run
/// of characters) and `?` (exactly one character). Of all directories that match the whole path
/// and are not empty, the last one in alphabetical order is taken, compared segment by segment.
pub(crate) fn resolve(repo: &db::Repository, reference: &str) -> Result<Reference, String> {
    let segments: Vec<&str> = reference.split('/').filter(|s| !s.is_empty()).collect();
    if !segments.iter().any(|segment| is_pattern(segment)) {
        return match repo.resolve_path(reference) {
            Ok(Some(entry)) if entry.kind == db::EntryKind::Dir => Ok(Reference {
                id: entry.id,
                path: format!("/{}", segments.join("/")),
                from_wildcard: false,
            }),
            Ok(Some(_)) => Err(format!("reference {reference} is not a directory")),
            Ok(None) => Err(format!("no such repository path: {reference}")),
            Err(err) => Err(err.to_string()),
        };
    }
    match last_match(repo, 0, "", &segments) {
        Ok(Some((id, path))) => Ok(Reference {
            id,
            path,
            from_wildcard: true,
        }),
        Ok(None) => Err(format!(
            "reference {reference} matches no directory with content"
        )),
        Err(err) => Err(err.to_string()),
    }
}

fn is_pattern(segment: &str) -> bool {
    segment.contains(['*', '?'])
}

/// The id and path of the last directory with content that matches `segments`, below the directory
/// `id`, whose path is `path` (empty for the root).
fn last_match(
    repo: &db::Repository,
    id: i64,
    path: &str,
    segments: &[&str],
) -> Result<Option<(i64, String)>, db::Error> {
    let Some((segment, deeper)) = segments.split_first() else {
        let has_content = !repo.list_children(id)?.is_empty();
        return Ok(has_content.then(|| (id, path.to_string())));
    };
    // Covers a segment without wildcards, and a directory whose own name contains such characters.
    let exact_path = format!("{path}/{segment}");
    match repo.resolve_path(&exact_path)? {
        Some(entry) if entry.kind == db::EntryKind::Dir => {
            return last_match(repo, entry.id, &exact_path, deeper);
        }
        _ if !is_pattern(segment) => return Ok(None),
        _ => {}
    }
    let mut matches: Vec<(String, db::Entry)> = repo
        .list_children(id)?
        .into_iter()
        .filter(|(name, entry)| entry.kind == db::EntryKind::Dir && name_matches(segment, name))
        .collect();
    matches.sort_by(|(a, _), (b, _)| b.cmp(a));
    for (name, entry) in matches {
        let found = last_match(repo, entry.id, &format!("{path}/{name}"), deeper)?;
        if found.is_some() {
            return Ok(found);
        }
    }
    Ok(None)
}

/// Ignores upper and lower case on Windows only, like the lookup of a literal path.
fn name_matches(pattern: &str, name: &str) -> bool {
    if cfg!(windows) {
        matches_segment(&pattern.to_lowercase(), &name.to_lowercase())
    } else {
        matches_segment(pattern, name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A repository with these directories, in this order. A path that ends in `.txt` is a file.
    fn repo_with(paths: &[&str]) -> (tempfile::TempDir, db::Repository) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("repo");
        db::init_repository(&root, db::RepositorySettings::new(20, 0)).unwrap();
        let repo = db::open_repository(&root).unwrap();
        for path in paths {
            let mut parent = 0;
            let mut current = String::new();
            for name in path.split('/').skip(1) {
                current = format!("{current}/{name}");
                parent = match repo.resolve_path(&current).unwrap() {
                    Some(entry) => entry.id,
                    None if name.ends_with(".txt") => {
                        let content = repo.find_or_create_content(0, &[1u8; 20], &[]).unwrap();
                        repo.settle_file(parent, name, 0, content).unwrap();
                        break;
                    }
                    None => repo.mkdir(parent, name, 0).unwrap(),
                };
            }
        }
        (dir, repo)
    }

    fn resolved(paths: &[&str], reference: &str) -> Result<String, String> {
        let (_dir, repo) = repo_with(paths);
        let found = resolve(&repo, reference)?;
        assert_eq!(
            repo.resolve_path(&found.path).unwrap().unwrap().id,
            found.id
        );
        Ok(found.path)
    }

    #[test]
    fn the_last_match_in_alphabetical_order_is_taken_at_every_level() {
        let paths = [
            "/backup/2025/12.31/docs",
            "/backup/2026/12.30/docs",
            "/backup/2026/12.29/docs",
            "/backup/notes/99/docs",
        ];
        let found = resolved(&paths, "/backup/????/*").unwrap();
        assert_eq!(found, "/backup/2026/12.30");
    }

    #[test]
    fn a_literal_segment_can_follow_a_wildcard() {
        let paths = ["/backup/1/docs/a", "/backup/2/docs/a", "/backup/3/photos/a"];
        assert_eq!(
            resolved(&paths, "backup/*/docs/").unwrap(),
            "/backup/2/docs"
        );
    }

    /// For example, a backup that failed at once in the new year left only empty directories.
    #[test]
    fn a_directory_without_a_usable_match_is_passed_over() {
        let paths = ["/backup/2026/12.30/docs", "/backup/2027/01.01"];
        let found = resolved(&paths, "/backup/*/*").unwrap();
        assert_eq!(found, "/backup/2026/12.30");
    }

    #[test]
    fn files_do_not_match() {
        let paths = ["/backup/1/docs", "/backup/2.txt"];
        assert_eq!(resolved(&paths, "/backup/*").unwrap(), "/backup/1");
    }

    #[test]
    fn a_directory_whose_name_is_the_pattern_itself_wins() {
        let paths = ["/backup/a*/docs", "/backup/ab/docs"];
        assert_eq!(resolved(&paths, "/backup/a*").unwrap(), "/backup/a*");
    }

    #[test]
    fn a_path_without_wildcards_stands_for_itself_even_if_it_is_empty() {
        assert_eq!(resolved(&["/backup/1"], "/backup/1").unwrap(), "/backup/1");
        assert_eq!(resolved(&[], "/").unwrap(), "/");
    }

    #[test]
    fn a_path_that_leads_to_no_directory_is_an_error_that_names_it() {
        let paths = ["/backup/1/docs", "/backup/a.txt"];
        for (reference, reason) in [
            ("/backup/x", "no such repository path: /backup/x"),
            ("/backup/a.txt", "/backup/a.txt is not a directory"),
            ("/backup/x*", "/backup/x* matches no directory with content"),
            ("/x/*", "/x/* matches no directory with content"),
        ] {
            let message = resolved(&paths, reference).unwrap_err();
            assert!(message.contains(reason), "{message}");
        }
    }
}
