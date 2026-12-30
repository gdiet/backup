//! The source paths of `dfs ingest`, with the wildcards of REQ-INGEST-008 in
//! `requirements/functional/ingest.md` resolved.

use std::ffi::OsStr;
use std::path::{Component, Path, PathBuf};

use crate::ignore_rules::matches_segment;

/// One source of an ingest.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Source {
    pub(crate) path: PathBuf,
    /// Whether the path was found through a wildcard, rather than named on the command line.
    pub(crate) from_wildcard: bool,
}

impl Source {
    pub(crate) fn named(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            from_wildcard: false,
        }
    }
}

/// Resolves `*` (any run of characters) and `?` (exactly one character) in the last segment of
/// `source`, ignoring upper and lower case. The result is sorted by name. A path without wildcards
/// stays as it is, whether it exists or not. An error is the warning to show for `source`.
pub(crate) fn expand(source: &Path) -> Result<Vec<Source>, String> {
    let warning = |reason: &dyn std::fmt::Display| format!("{}: {reason}", source.display());
    let is_pattern = |name: &OsStr| name.to_string_lossy().contains(['*', '?']);
    // Looks at normal components only: the prefix of a Windows path such as `\\?\C:\` contains a
    // `?` that is not a wildcard.
    let patterns = source
        .components()
        .filter(|component| matches!(component, Component::Normal(name) if is_pattern(name)))
        .count();
    if patterns == 0 {
        return Ok(vec![Source::named(source)]);
    }
    let pattern = match source.file_name() {
        Some(name) if patterns == 1 && is_pattern(name) => name.to_string_lossy().to_lowercase(),
        _ => {
            return Err(warning(
                &"wildcards are only supported in the last segment of a path",
            ));
        }
    };
    let parent = source.parent().unwrap_or(Path::new(""));
    let listed = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    let mut names = Vec::new();
    for entry in std::fs::read_dir(listed).map_err(|err| warning(&err))? {
        let name = entry.map_err(|err| warning(&err))?.file_name();
        if matches_segment(&pattern, &name.to_string_lossy().to_lowercase()) {
            names.push(name);
        }
    }
    if names.is_empty() {
        return Err(warning(&"matches nothing"));
    }
    names.sort();
    Ok(names
        .into_iter()
        .map(|name| Source {
            path: parent.join(name),
            from_wildcard: true,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir_with(names: &[&str]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for name in names {
            std::fs::write(dir.path().join(name), b"x").unwrap();
        }
        dir
    }

    fn names(sources: &[Source]) -> Vec<&str> {
        sources
            .iter()
            .map(|source| source.path.file_name().unwrap().to_str().unwrap())
            .collect()
    }

    #[test]
    fn a_path_without_wildcards_stays_as_it_is_even_if_nothing_is_there() {
        let path = Path::new("no-such-directory/a.txt");
        assert_eq!(expand(path), Ok(vec![Source::named(path)]));
    }

    #[test]
    fn wildcards_in_the_last_segment_match_files_and_directories_sorted_by_name() {
        let dir = dir_with(&["b1.txt", "a1.txt", "a22.txt", "c.log"]);
        std::fs::create_dir(dir.path().join("a3.txt")).unwrap();
        let found = expand(&dir.path().join("*.txt")).unwrap();
        assert_eq!(names(&found), ["a1.txt", "a22.txt", "a3.txt", "b1.txt"]);
        assert!(found.iter().all(|source| source.from_wildcard));
        assert_eq!(found[0].path, dir.path().join("a1.txt"));
        let found = expand(&dir.path().join("a?.txt")).unwrap();
        assert_eq!(names(&found), ["a1.txt", "a3.txt"]);
    }

    #[test]
    fn wildcards_ignore_upper_and_lower_case() {
        let dir = dir_with(&["photo.JPG"]);
        let found = expand(&dir.path().join("Photo*.jpg")).unwrap();
        assert_eq!(names(&found), ["photo.JPG"]);
    }

    #[test]
    fn a_wildcard_that_matches_nothing_is_reported() {
        let dir = dir_with(&["a.txt"]);
        let message = expand(&dir.path().join("*.log")).unwrap_err();
        assert!(message.ends_with("*.log: matches nothing"), "{message}");
    }

    #[test]
    fn a_wildcard_in_a_directory_that_does_not_exist_is_reported() {
        let dir = dir_with(&[]);
        let message = expand(&dir.path().join("missing").join("*")).unwrap_err();
        assert!(message.contains("missing"), "{message}");
        assert!(!message.contains("matches nothing"), "{message}");
    }

    #[test]
    fn a_wildcard_before_the_last_segment_is_refused() {
        let message = expand(Path::new("a*/b.txt")).unwrap_err();
        assert!(
            message.ends_with("wildcards are only supported in the last segment of a path"),
            "{message}"
        );
    }
}
