//! The state of the write session in `repository_settings` (DESIGN-DURABILITY-005 in
//! `docs/design/durable-group-commit.md`): whether a write session is open.

use rusqlite::Connection;

use crate::Error;

/// Sets the flag. Runs in a transaction of its own when the first group of a write session begins,
/// so the flag is durable before the session commits any change.
pub(crate) fn mark_open(conn: &Connection) -> Result<(), Error> {
    conn.execute(
        "UPDATE repository_settings SET write_session_open = 1 WHERE id = 1",
        [],
    )?;
    Ok(())
}

/// Clears the flag.
pub(crate) fn clear(conn: &Connection) -> Result<(), Error> {
    conn.execute(
        "UPDATE repository_settings SET write_session_open = 0 WHERE id = 1",
        [],
    )?;
    Ok(())
}

/// Whether the flag is set.
pub(crate) fn is_open(conn: &Connection) -> Result<bool, Error> {
    let open: i64 = conn.query_row(
        "SELECT write_session_open FROM repository_settings WHERE id = 1",
        [],
        |row| row.get(0),
    )?;
    Ok(open == 1)
}
