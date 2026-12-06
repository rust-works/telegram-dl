//! Per-chat checkpoint data.
//!
//! Back-fill walks a chat newest to oldest, so the covered range of message ids
//! is the contiguous span `[oldest_msg_id, newest_msg_id]`. Messages that arrive
//! while the tool is offline extend the top of the chain; a catch-up pass walks
//! down from the new top to the old `newest_msg_id`, and [`CatchUp`] records how
//! far it got so a kill at any point resumes without leaving a hole.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatchUp {
    /// Highest message id seen when the catch-up pass started.
    pub top: i32,
    /// Lowest message id fetched so far in this pass; the next batch starts below it.
    pub cursor: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatCheckpoint {
    /// Lowest message id of the covered span, if anything has been fetched.
    pub oldest_msg_id: Option<i32>,
    /// Highest message id of the covered span.
    pub newest_msg_id: Option<i32>,
    /// A catch-up pass in progress above `newest_msg_id`.
    #[serde(default)]
    pub catch_up: Option<CatchUp>,
    /// True once history has been walked down to the first message.
    #[serde(default)]
    pub backfill_complete: bool,
}

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// File format version of `checkpoint.json`.
const CHECKPOINT_VERSION: u32 = 1;

#[derive(Debug, thiserror::Error)]
pub enum StateError {
    #[error("I/O error on {path}: {source}")]
    Io { path: PathBuf, source: io::Error },
    #[error("cannot parse {path}: {source}")]
    Parse {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error("{path} has version {found}, this build reads version {CHECKPOINT_VERSION}")]
    Version { path: PathBuf, found: u32 },
}

#[derive(Debug, Serialize, Deserialize)]
struct CheckpointFile {
    v: u32,
    #[serde(default)]
    chats: BTreeMap<i64, ChatCheckpoint>,
}

/// The per-chat checkpoints, persisted as `checkpoint.json`.
///
/// Saves are atomic: the new content goes to a temporary file in the same
/// directory, is fsynced, and is renamed over the old file, so a crash leaves
/// either the previous or the next checkpoint, never a torn one.
#[derive(Debug)]
pub struct CheckpointStore {
    path: PathBuf,
    chats: BTreeMap<i64, ChatCheckpoint>,
}

impl CheckpointStore {
    /// Load the checkpoints at `path`; a missing file is an empty store.
    pub fn load(path: impl Into<PathBuf>) -> Result<Self, StateError> {
        let path = path.into();
        let chats = match fs::read_to_string(&path) {
            Ok(text) => {
                let file: CheckpointFile =
                    serde_json::from_str(&text).map_err(|source| StateError::Parse {
                        path: path.clone(),
                        source,
                    })?;
                if file.v != CHECKPOINT_VERSION {
                    return Err(StateError::Version {
                        path,
                        found: file.v,
                    });
                }
                file.chats
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
            Err(source) => return Err(StateError::Io { path, source }),
        };
        Ok(Self { path, chats })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn get(&self, chat_id: i64) -> Option<&ChatCheckpoint> {
        self.chats.get(&chat_id)
    }

    /// A copy of every checkpoint, to seed a source.
    pub fn snapshot(&self) -> BTreeMap<i64, ChatCheckpoint> {
        self.chats.clone()
    }

    pub fn chats(&self) -> impl Iterator<Item = (i64, &ChatCheckpoint)> {
        self.chats.iter().map(|(id, cp)| (*id, cp))
    }

    /// Replace the checkpoints of the given chats. Not durable until [`save`](Self::save).
    pub fn apply(&mut self, updates: &[(i64, ChatCheckpoint)]) {
        for (chat_id, checkpoint) in updates {
            self.chats.insert(*chat_id, checkpoint.clone());
        }
    }

    pub fn save(&self) -> Result<(), StateError> {
        let io_err = |source| StateError::Io {
            path: self.path.clone(),
            source,
        };
        let dir = self.path.parent().filter(|p| !p.as_os_str().is_empty());
        if let Some(dir) = dir {
            fs::create_dir_all(dir).map_err(io_err)?;
        }
        let body = serde_json::to_vec_pretty(&CheckpointFileRef {
            v: CHECKPOINT_VERSION,
            chats: &self.chats,
        })
        .map_err(|e| io_err(io::Error::other(e)))?;

        let tmp = self.path.with_extension("json.tmp");
        {
            let mut file = File::create(&tmp).map_err(io_err)?;
            file.write_all(&body).map_err(io_err)?;
            file.write_all(b"\n").map_err(io_err)?;
            file.sync_all().map_err(io_err)?;
        }
        fs::rename(&tmp, &self.path).map_err(io_err)?;
        if let Some(dir) = dir {
            // Make the rename itself durable.
            File::open(dir).and_then(|d| d.sync_all()).map_err(io_err)?;
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct CheckpointFileRef<'a> {
    v: u32,
    chats: &'a BTreeMap<i64, ChatCheckpoint>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn checkpoint(oldest: i32, newest: i32) -> ChatCheckpoint {
        ChatCheckpoint {
            oldest_msg_id: Some(oldest),
            newest_msg_id: Some(newest),
            ..Default::default()
        }
    }

    #[test]
    fn missing_file_is_an_empty_store() {
        let dir = tempfile::tempdir().unwrap();
        let store = CheckpointStore::load(dir.path().join("state/checkpoint.json")).unwrap();
        assert_eq!(store.chats().count(), 0);
        assert!(store.get(1).is_none());
    }

    #[test]
    fn save_then_load_round_trips_including_catch_up_and_negative_ids() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state/checkpoint.json");
        let mut store = CheckpointStore::load(&path).unwrap();
        let mut mid_catch_up = checkpoint(10, 50);
        mid_catch_up.catch_up = Some(CatchUp {
            top: 90,
            cursor: 70,
        });
        let mut done = checkpoint(1, 20);
        done.backfill_complete = true;
        store.apply(&[(-1001234567890, mid_catch_up.clone()), (42, done.clone())]);
        store.save().unwrap();

        let loaded = CheckpointStore::load(&path).unwrap();
        assert_eq!(loaded.get(-1001234567890), Some(&mid_catch_up));
        assert_eq!(loaded.get(42), Some(&done));
    }

    #[test]
    fn apply_replaces_a_chats_checkpoint_wholesale() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = CheckpointStore::load(dir.path().join("c.json")).unwrap();
        store.apply(&[(1, checkpoint(5, 9))]);
        store.apply(&[(1, checkpoint(2, 9))]);
        assert_eq!(store.get(1), Some(&checkpoint(2, 9)));
    }

    #[test]
    fn save_leaves_no_temporary_file_behind() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.json");
        let mut store = CheckpointStore::load(&path).unwrap();
        store.apply(&[(1, checkpoint(1, 2))]);
        store.save().unwrap();
        store.save().unwrap();
        let names: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(names, ["checkpoint.json"]);
    }

    #[test]
    fn a_stale_temporary_file_from_a_crash_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.json");
        let mut store = CheckpointStore::load(&path).unwrap();
        store.apply(&[(1, checkpoint(1, 2))]);
        store.save().unwrap();
        // A crash mid-save leaves a torn temp file next to the intact checkpoint.
        fs::write(
            path.with_extension("json.tmp"),
            b"{\"v\":1,\"chats\":{\"1\":",
        )
        .unwrap();
        let loaded = CheckpointStore::load(&path).unwrap();
        assert_eq!(loaded.get(1), Some(&checkpoint(1, 2)));
        loaded.save().unwrap();
    }

    #[test]
    fn corrupt_or_newer_files_are_errors_not_silently_reset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.json");
        fs::write(&path, b"not json").unwrap();
        assert!(matches!(
            CheckpointStore::load(&path),
            Err(StateError::Parse { .. })
        ));
        fs::write(&path, br#"{"v":2,"chats":{}}"#).unwrap();
        assert!(matches!(
            CheckpointStore::load(&path),
            Err(StateError::Version { found: 2, .. })
        ));
    }
}
