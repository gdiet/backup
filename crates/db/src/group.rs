//! The state of a write session's group of changes (DESIGN-DURABILITY-001 to -003 in
//! `docs/design/durable-group-commit.md`): which group is open, whether it is being closed, and
//! when it is due to end.

use std::time::{Duration, Instant};

/// When an open group ends (DESIGN-DURABILITY-002): at the first bound it reaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupBounds {
    /// Bytes of new chunks inserted since the group began.
    pub max_new_chunk_bytes: u64,
    /// Time since the first change of the group.
    pub max_age: Duration,
    /// Time since the latest change of the group.
    pub max_idle: Duration,
}

impl GroupBounds {
    /// The starting values of DESIGN-DURABILITY-002: 256 MiB, 30 s, 5 s.
    pub const DEFAULT: GroupBounds = GroupBounds {
        max_new_chunk_bytes: 256 * 1024 * 1024,
        max_age: Duration::from_secs(30),
        max_idle: Duration::from_secs(5),
    };
}

/// The group state of a repository whose write session commits in groups.
#[derive(Debug, Default)]
pub(crate) struct GroupState {
    /// The open group, `None` while no change was made since the last commit.
    pub(crate) open: Option<OpenGroup>,
    /// Set while `Repository::end_group` syncs without holding the connection lock. No chunk row
    /// enters the group while it is set.
    pub(crate) closing: bool,
    /// The first cause, once a group could not be made durable. The session writes nothing more.
    pub(crate) failure: Option<String>,
    /// Whether a group of this session set the "write session open" flag (DESIGN-DURABILITY-005).
    /// Its regular end clears the flag and this.
    pub(crate) session_marked: bool,
    /// Where each change of the open group happened (DESIGN-DURABILITY-006). Emptied by every
    /// commit.
    pub(crate) touched: Vec<crate::lost::Touched>,
    /// The entries whose changes the rolled-back group lost, once the session failed.
    pub(crate) lost: Vec<crate::lost::LostEntry>,
    /// How often a chunk insert started waiting for a closing group. Lets tests act only once an
    /// insert is really waiting.
    #[cfg(test)]
    pub(crate) insert_waits: usize,
}

/// An open group: one transaction that holds every change since the last commit.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OpenGroup {
    pub(crate) started: Instant,
    pub(crate) last_change: Instant,
    pub(crate) new_chunk_bytes: u64,
}

impl GroupState {
    pub(crate) fn is_failed(&self) -> bool {
        self.failure.is_some()
    }

    /// The error for every change after a failure.
    pub(crate) fn stopped_error(&self) -> Option<crate::Error> {
        self.failure.clone().map(crate::Error::WriteSessionFailed)
    }
}

impl OpenGroup {
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            started: now,
            last_change: now,
            new_chunk_bytes: 0,
        }
    }

    /// Whether this group reached one of `bounds` at `now`.
    pub(crate) fn is_due(&self, now: Instant, bounds: &GroupBounds) -> bool {
        self.new_chunk_bytes >= bounds.max_new_chunk_bytes
            || now.saturating_duration_since(self.started) >= bounds.max_age
            || now.saturating_duration_since(self.last_change) >= bounds.max_idle
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOUNDS: GroupBounds = GroupBounds {
        max_new_chunk_bytes: 1000,
        max_age: Duration::from_secs(30),
        max_idle: Duration::from_secs(5),
    };

    #[test]
    fn an_open_group_is_due_at_each_bound_and_not_before() {
        let start = Instant::now();
        let group = |last_change_after: Duration, new_chunk_bytes: u64| OpenGroup {
            started: start,
            last_change: start + last_change_after,
            new_chunk_bytes,
        };
        let secs = Duration::from_secs;
        let millis = Duration::from_millis;

        // Amount.
        assert!(!group(secs(0), 999).is_due(start, &BOUNDS));
        assert!(group(secs(0), 1000).is_due(start, &BOUNDS));
        // Idle: the latest change 5 s ago.
        assert!(!group(secs(0), 0).is_due(start + secs(5) - millis(1), &BOUNDS));
        assert!(group(secs(0), 0).is_due(start + secs(5), &BOUNDS));
        // Age: changes keep coming, but the first one was 30 s ago.
        assert!(!group(secs(29), 0).is_due(start + secs(30) - millis(1), &BOUNDS));
        assert!(group(secs(29), 0).is_due(start + secs(30), &BOUNDS));
    }
}
