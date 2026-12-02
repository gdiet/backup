//! The state of the write session in `repository_settings` (DESIGN-DURABILITY-005 in
//! `docs/design/durable-group-commit.md`): whether a write session is open, and the id of its
//! first chunk.

use rusqlite::{Connection, OptionalExtension};

use crate::Error;

/// Sets the flag and records the id that the next new chunk gets. Runs inside the first group of
/// a write session, so the flag becomes durable with that group's commit.
pub(crate) fn mark_open(conn: &Connection) -> Result<(), Error> {
    // With `chunks.id AUTOINCREMENT`, `sqlite_sequence` holds the largest id ever given out, also
    // for chunks deleted since. No row exists before the first chunk was inserted.
    conn.execute(
        "UPDATE repository_settings SET write_session_open = 1, session_first_chunk_id = \
           COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'chunks'), 0) + 1 \
         WHERE id = 1",
        [],
    )?;
    Ok(())
}

/// Clears the flag and the first chunk id.
pub(crate) fn clear(conn: &Connection) -> Result<(), Error> {
    conn.execute(
        "UPDATE repository_settings SET write_session_open = 0, session_first_chunk_id = NULL \
         WHERE id = 1",
        [],
    )?;
    Ok(())
}

/// The id of the open write session's first chunk, `None` while no write session is open.
pub(crate) fn first_chunk_id(conn: &Connection) -> Result<Option<i64>, Error> {
    let first: Option<Option<i64>> = conn
        .query_row(
            "SELECT session_first_chunk_id FROM repository_settings \
             WHERE id = 1 AND write_session_open = 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    Ok(first.flatten())
}
