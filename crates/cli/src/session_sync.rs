//! The end of a write session: its last group end, with the final store sync (DESIGN-DURABILITY-001
//! in `docs/design/durable-group-commit.md`).

/// Combines a write session's own result, a message for the user either way, with the result of
/// ending its last group. A failure there turns the result into an error, but the session's own
/// message is kept in front of that failure, because it can carry warnings the user still needs,
/// such as the source items an ingest skipped.
pub(crate) fn finish_session(
    result: Result<String, String>,
    session_end: Result<(), db::Error>,
) -> Result<String, String> {
    let Err(err) = session_end else {
        return result;
    };
    let end_error = format!("error: {err}");
    let message = match result {
        Ok(message) | Err(message) => message,
    };
    if message.is_empty() {
        Err(end_error)
    } else {
        Err(format!("{message}\n{end_error}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SYNC_ERROR: &str = "error: could not flush stored data to the storage device: disk gone";

    fn sync_failed() -> Result<(), db::Error> {
        Err(db::Error::GroupSyncFailed(std::io::Error::other(
            "disk gone",
        )))
    }

    #[test]
    fn ok_and_synced_is_ok() {
        assert_eq!(
            finish_session(Ok("done".to_string()), Ok(())),
            Ok("done".to_string())
        );
    }

    #[test]
    fn ok_but_sync_failed_keeps_the_session_message_before_the_sync_error() {
        assert_eq!(
            finish_session(
                Ok("imported 2 file(s) into /x\n1 warning(s):\na: skipped".to_string()),
                sync_failed()
            ),
            Err(format!(
                "imported 2 file(s) into /x\n1 warning(s):\na: skipped\n{SYNC_ERROR}"
            ))
        );
    }

    #[test]
    fn ok_without_a_message_but_sync_failed_is_only_the_sync_error() {
        assert_eq!(
            finish_session(Ok(String::new()), sync_failed()),
            Err(SYNC_ERROR.to_string())
        );
    }

    #[test]
    fn failed_and_synced_keeps_the_session_error() {
        assert_eq!(
            finish_session(Err::<String, _>("error: source gone".to_string()), Ok(())),
            Err("error: source gone".to_string())
        );
    }

    #[test]
    fn failed_and_sync_failed_reports_both() {
        assert_eq!(
            finish_session(
                Err::<String, _>("error: source gone".to_string()),
                sync_failed()
            ),
            Err(format!("error: source gone\n{SYNC_ERROR}"))
        );
    }
}
