//! SPIKE, throwaway code: group commit for `dfs ingest`, to measure the cost of syncing the store
//! before every group commit. Not for merging.
//!
//! `DFS_SPIKE_GROUP=sync` syncs the store before every commit, `DFS_SPIKE_GROUP=nosync` commits
//! without a sync. Unset keeps the normal commit per operation. A group ends after
//! `DFS_SPIKE_GROUP_MB` (default 256) MiB of ingested file content or `DFS_SPIKE_GROUP_SECS`
//! (default 30) seconds, whichever comes first, checked after each file.
//!
//! Known gap: a chunk row is still inserted before its bytes are written, so a commit can make the
//! row of a chunk durable whose bytes another worker is still writing. This does not change the
//! measured cost, only the crash guarantee.

use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Sync,
    NoSync,
}

struct State {
    bytes: u64,
    started: Instant,
    commits: u64,
    sync_time: Duration,
}

pub(crate) struct GroupCommit {
    mode: Mode,
    max_bytes: u64,
    max_age: Duration,
    state: std::sync::Mutex<State>,
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

impl GroupCommit {
    /// `None` unless `DFS_SPIKE_GROUP` selects a mode.
    pub(crate) fn from_env() -> Option<Self> {
        let mode = match std::env::var("DFS_SPIKE_GROUP").ok()?.as_str() {
            "sync" => Mode::Sync,
            "nosync" => Mode::NoSync,
            _ => return None,
        };
        Some(Self {
            mode,
            max_bytes: env_u64("DFS_SPIKE_GROUP_MB", 256) * 1024 * 1024,
            max_age: Duration::from_secs(env_u64("DFS_SPIKE_GROUP_SECS", 30)),
            state: std::sync::Mutex::new(State {
                bytes: 0,
                started: Instant::now(),
                commits: 0,
                sync_time: Duration::ZERO,
            }),
        })
    }

    pub(crate) fn begin(&self, repo: &db::Repository) -> Result<(), String> {
        repo.migration_begin_batch()
            .map_err(|err| format!("error: {err}"))?;
        self.state.lock().expect("spike: not poisoned").started = Instant::now();
        Ok(())
    }

    /// Ends the open group and starts a new one if `bytes` more file content makes it full.
    pub(crate) fn after_file(
        &self,
        repo: &db::Repository,
        store: &store::ByteStore,
        bytes: u64,
    ) -> Result<(), String> {
        let mut state = self.state.lock().expect("spike: not poisoned");
        state.bytes += bytes;
        if state.bytes < self.max_bytes && state.started.elapsed() < self.max_age {
            return Ok(());
        }
        self.commit(repo, store, &mut state)?;
        repo.migration_begin_batch()
            .map_err(|err| format!("error: {err}"))?;
        state.bytes = 0;
        state.started = Instant::now();
        Ok(())
    }

    /// Ends the last group. The caller runs the session's own final `sync()` before this, so no
    /// extra sync is needed here.
    pub(crate) fn finish(&self, repo: &db::Repository) -> Result<(), String> {
        let mut state = self.state.lock().expect("spike: not poisoned");
        repo.migration_commit_batch()
            .map_err(|err| format!("error: {err}"))?;
        state.commits += 1;
        eprintln!(
            "spike-group: mode={} commits={} sync_seconds={:.3}",
            if self.mode == Mode::Sync {
                "sync"
            } else {
                "nosync"
            },
            state.commits,
            state.sync_time.as_secs_f64()
        );
        Ok(())
    }

    fn commit(
        &self,
        repo: &db::Repository,
        store: &store::ByteStore,
        state: &mut State,
    ) -> Result<(), String> {
        if self.mode == Mode::Sync {
            let started = Instant::now();
            store
                .sync()
                .map_err(|err| format!("error: spike sync failed: {err}"))?;
            state.sync_time += started.elapsed();
        }
        repo.migration_commit_batch()
            .map_err(|err| format!("error: {err}"))?;
        state.commits += 1;
        Ok(())
    }
}
