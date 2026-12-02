//! The entries whose changes a rolled-back group lost (DESIGN-DURABILITY-006 in
//! `docs/design/durable-group-commit.md`), so that the session can report every affected file.

use rusqlite::{Connection, OptionalExtension, params};

use crate::Error;
use crate::tree::{self, EntryKind};

/// An entry whose change a rolled-back group lost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LostEntry {
    /// The entry's path after the rollback. For an entry that no longer exists, the path it was
    /// created at.
    pub path: String,
    pub kind: EntryKind,
}

/// Where a change of the open group happened: the entry and its place in the tree at the time.
/// An entry that existed before the group is back at that place after a rollback.
#[derive(Debug, Clone)]
pub(crate) struct Touched {
    id: i64,
    parent_id: i64,
    name: String,
    kind: EntryKind,
}

/// The current place of entry `id`, `None` if it does not exist. The change it is taken for then
/// fails on its own, or changes nothing.
pub(crate) fn touched(conn: &Connection, id: i64) -> Result<Option<Touched>, Error> {
    let place: Option<(i64, String, i64)> = conn
        .query_row(
            "SELECT parent_id, name, kind FROM tree_entries WHERE id = ?1",
            params![id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    Ok(place.map(|(parent_id, name, kind)| Touched {
        id,
        parent_id,
        name,
        kind: EntryKind::from_db(kind),
    }))
}

/// The place of the live entry `name` in `parent_id`, `None` if there is none.
pub(crate) fn touched_by_name(
    conn: &Connection,
    parent_id: i64,
    name: &str,
) -> Result<Option<Touched>, Error> {
    let id: Option<i64> = conn
        .query_row(
            "SELECT id FROM tree_entries WHERE parent_id = ?1 AND name = ?2 AND deleted_at IS NULL",
            params![parent_id, name],
            |row| row.get(0),
        )
        .optional()?;
    Ok(id.map(|id| touched(conn, id)).transpose()?.flatten())
}

/// Resolves `touched` into the paths of the lost entries, sorted by path and without duplicates.
/// Runs after the rollback. An entry that still exists is named by its path after the rollback. An
/// entry created in the lost group no longer exists: its path is built from its parent's path and
/// its name, through the records of `touched` where the parent was created in the lost group as
/// well.
pub(crate) fn resolve(conn: &Connection, touched: &[Touched]) -> Vec<LostEntry> {
    let mut seen = std::collections::HashSet::new();
    let mut lost: Vec<LostEntry> = touched
        .iter()
        .filter(|entry| seen.insert(entry.id))
        .map(|entry| LostEntry {
            path: tree::full_path(conn, entry.id).unwrap_or_else(|_| path_of(conn, touched, entry)),
            kind: entry.kind,
        })
        .collect();
    lost.sort_by(|a, b| a.path.cmp(&b.path));
    lost.dedup_by(|a, b| a.path == b.path);
    lost
}

fn path_of(conn: &Connection, touched: &[Touched], entry: &Touched) -> String {
    let parent = parent_path(conn, touched, entry.parent_id);
    format!("{}/{}", parent.trim_end_matches('/'), entry.name)
}

fn parent_path(conn: &Connection, touched: &[Touched], parent_id: i64) -> String {
    if let Ok(path) = tree::full_path(conn, parent_id) {
        return path;
    }
    // The parent no longer exists, so it was created in the lost group, and its first record is
    // its creation. It existed before any entry was created in it, so every step of this search
    // reaches an entry created earlier, and the search ends.
    match touched.iter().find(|entry| entry.id == parent_id) {
        Some(parent) => path_of(conn, touched, parent),
        None => format!("<entry {parent_id}>"),
    }
}
