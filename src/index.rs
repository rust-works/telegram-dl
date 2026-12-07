//! The `(chat_id, msg_id)` index.
//!
//! It serves two purposes:
//!
//! * **Dedupe.** Delivery is at-least-once, so the sink records the
//!   [`DedupeKey`] of every event it stores and drops a key it has seen.
//! * **Resolving deletes.** Telegram reports deletes in private chats and basic
//!   groups without a chat id, so the chat is found by looking the message id up
//!   among messages seen earlier.
//!
//! It also tracks which messages still have a failed attachment download, so a
//! later run knows what to retry. Everything is derived from the events
//! themselves, which keeps it consistent under replays.

use std::collections::HashSet;
use std::path::Path;

use libsql::params;

use crate::event::{AttachmentStatus, DedupeKey, Event, Kind};

/// Channel and supergroup dialog ids are `-100<id>`, so they are at or below this.
const CHANNEL_ID_CEILING: i64 = -1_000_000_000_000;

#[derive(Debug, thiserror::Error)]
#[error("index error: {0}")]
pub struct IndexError(#[from] libsql::Error);

/// Event counts for a chat, as stored.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub messages: u64,
    pub edits: u64,
    pub deletes: u64,
}

/// Cheap to clone: clones share one connection.
#[derive(Clone)]
pub struct Index {
    conn: libsql::Connection,
}

impl Index {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, IndexError> {
        if let Some(dir) = path.as_ref().parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)
                .map_err(|e| libsql::Error::ConnectionFailed(e.to_string()))?;
        }
        let conn = libsql::Builder::new_local(path.as_ref())
            .build()
            .await?
            .connect()?;
        Self::init(conn).await
    }

    pub async fn open_in_memory() -> Result<Self, IndexError> {
        let conn = libsql::Builder::new_local(":memory:")
            .build()
            .await?
            .connect()?;
        Self::init(conn).await
    }

    async fn init(conn: libsql::Connection) -> Result<Self, IndexError> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS seen (
                 chat_id INTEGER NOT NULL,
                 msg_id  INTEGER NOT NULL,
                 kind    TEXT    NOT NULL,
                 ts      INTEGER NOT NULL,
                 PRIMARY KEY (chat_id, msg_id, kind, ts)
             ) WITHOUT ROWID;
             CREATE INDEX IF NOT EXISTS seen_by_msg ON seen (msg_id, kind);
             CREATE TABLE IF NOT EXISTS pending_media (
                 chat_id INTEGER NOT NULL,
                 msg_id  INTEGER NOT NULL,
                 PRIMARY KEY (chat_id, msg_id)
             ) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS totals (
                 chat_id INTEGER PRIMARY KEY,
                 total   INTEGER NOT NULL
             );",
        )
        .await?;
        Ok(Self { conn })
    }

    async fn contains(&self, key: &DedupeKey) -> Result<bool, IndexError> {
        let mut rows = self
            .conn
            .query(
                "SELECT 1 FROM seen WHERE chat_id = ?1 AND msg_id = ?2 AND kind = ?3 AND ts = ?4",
                params![
                    key.chat_id,
                    i64::from(key.msg_id),
                    key.kind.as_str(),
                    key.ts.unwrap_or(0)
                ],
            )
            .await?;
        Ok(rows.next().await?.is_some())
    }

    /// The events not stored yet, in order. A delete event is narrowed to the
    /// message ids not yet recorded as deleted; duplicates within `events`
    /// itself are dropped too.
    pub async fn filter_new(&self, events: &[Event]) -> Result<Vec<Event>, IndexError> {
        let mut pending: HashSet<DedupeKey> = HashSet::new();
        let mut fresh = Vec::with_capacity(events.len());
        for event in events {
            let mut unseen = Vec::new();
            for key in event.dedupe_keys() {
                if !pending.contains(&key) && !self.contains(&key).await? {
                    unseen.push(key);
                }
            }
            if unseen.is_empty() {
                continue;
            }
            pending.extend(unseen.iter().copied());
            match event {
                Event::Delete(d) if unseen.len() < d.msg_ids.len() => {
                    let mut narrowed = d.clone();
                    narrowed.msg_ids = unseen.iter().map(|k| k.msg_id).collect();
                    fresh.push(Event::Delete(narrowed));
                }
                other => fresh.push(other.clone()),
            }
        }
        Ok(fresh)
    }

    /// Record events as stored. Call after they are durable in the sink.
    pub async fn record(&self, events: &[Event]) -> Result<(), IndexError> {
        let tx = self.conn.transaction().await?;
        for event in events {
            for key in event.dedupe_keys() {
                tx.execute(
                    "INSERT OR IGNORE INTO seen (chat_id, msg_id, kind, ts) VALUES (?1, ?2, ?3, ?4)",
                    params![key.chat_id, i64::from(key.msg_id), key.kind.as_str(), key.ts.unwrap_or(0)],
                )
                .await?;
            }
            let attachments = match event {
                Event::Message(m) | Event::Edit(m) => Some((m.msg_id, &m.attachments)),
                Event::Media(m) => Some((m.msg_id, &m.attachments)),
                Event::Delete(_) => None,
            };
            if let Some((msg_id, attachments)) = attachments {
                let failed = attachments
                    .iter()
                    .any(|a| a.status == AttachmentStatus::Failed);
                let sql = if failed {
                    "INSERT OR IGNORE INTO pending_media (chat_id, msg_id) VALUES (?1, ?2)"
                } else {
                    "DELETE FROM pending_media WHERE chat_id = ?1 AND msg_id = ?2"
                };
                tx.execute(sql, params![event.chat_id(), i64::from(msg_id)])
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    /// Chats that hold a stored message with this id, among chats that are not
    /// channels. Used to resolve a delete that arrived without a chat id: ids in
    /// private chats and basic groups are unique per account, so this is
    /// normally a single chat.
    pub async fn chats_for_message(&self, msg_id: i32) -> Result<Vec<i64>, IndexError> {
        let mut rows = self
            .conn
            .query(
                "SELECT DISTINCT chat_id FROM seen
                 WHERE msg_id = ?1 AND kind = 'message' AND chat_id > ?2
                 ORDER BY chat_id",
                params![i64::from(msg_id), CHANNEL_ID_CEILING],
            )
            .await?;
        let mut chats = Vec::new();
        while let Some(row) = rows.next().await? {
            chats.push(row.get::<i64>(0)?);
        }
        Ok(chats)
    }

    /// Messages whose last recorded attachment state includes a failed download.
    pub async fn pending_media(&self) -> Result<Vec<(i64, i32)>, IndexError> {
        let mut rows = self
            .conn
            .query(
                "SELECT chat_id, msg_id FROM pending_media ORDER BY chat_id, msg_id",
                params![],
            )
            .await?;
        let mut pending = Vec::new();
        while let Some(row) = rows.next().await? {
            pending.push((row.get::<i64>(0)?, row.get::<i64>(1)? as i32));
        }
        Ok(pending)
    }

    /// Remember how many messages Telegram last said a chat holds, so progress
    /// can be shown without connecting.
    pub async fn set_total(&self, chat_id: i64, total: u64) -> Result<(), IndexError> {
        let total = i64::try_from(total).unwrap_or(i64::MAX);
        self.conn
            .execute(
                "INSERT OR REPLACE INTO totals (chat_id, total) VALUES (?1, ?2)",
                params![chat_id, total],
            )
            .await?;
        Ok(())
    }

    pub async fn total(&self, chat_id: i64) -> Result<Option<u64>, IndexError> {
        let mut rows = self
            .conn
            .query(
                "SELECT total FROM totals WHERE chat_id = ?1",
                params![chat_id],
            )
            .await?;
        Ok(match rows.next().await? {
            Some(row) => Some(row.get::<i64>(0)? as u64),
            None => None,
        })
    }

    /// Stored event counts for one chat.
    pub async fn counts(&self, chat_id: i64) -> Result<Counts, IndexError> {
        let mut rows = self
            .conn
            .query(
                "SELECT kind, COUNT(*) FROM seen WHERE chat_id = ?1 GROUP BY kind",
                params![chat_id],
            )
            .await?;
        let mut counts = Counts::default();
        while let Some(row) = rows.next().await? {
            let n = row.get::<i64>(1)? as u64;
            match row.get::<String>(0)?.as_str() {
                k if k == Kind::Message.as_str() => counts.messages = n,
                k if k == Kind::Edit.as_str() => counts.edits = n,
                k if k == Kind::Delete.as_str() => counts.deletes = n,
                _ => {}
            }
        }
        Ok(counts)
    }

    /// Chat ids with at least one stored event.
    pub async fn chat_ids(&self) -> Result<Vec<i64>, IndexError> {
        let mut rows = self
            .conn
            .query(
                "SELECT DISTINCT chat_id FROM seen ORDER BY chat_id",
                params![],
            )
            .await?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await? {
            ids.push(row.get::<i64>(0)?);
        }
        Ok(ids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::{MediaUpdate, SchemaVersion};
    use crate::testing::{attachment, delete_event, edit_event, message, message_event, ts};

    async fn index() -> Index {
        Index::open_in_memory().await.unwrap()
    }

    #[tokio::test]
    async fn the_latest_total_of_a_chat_is_kept() {
        let index = index().await;
        assert_eq!(index.total(-5).await.unwrap(), None);
        index.set_total(-5, 10).await.unwrap();
        index.set_total(-5, 12).await.unwrap();
        assert_eq!(index.total(-5).await.unwrap(), Some(12));
    }

    #[tokio::test]
    async fn recorded_events_are_filtered_out_on_replay() {
        let index = index().await;
        let batch = vec![
            message_event(1, 1),
            message_event(1, 2),
            edit_event(1, 2, 50),
        ];
        assert_eq!(index.filter_new(&batch).await.unwrap(), batch);
        index.record(&batch).await.unwrap();
        assert!(index.filter_new(&batch).await.unwrap().is_empty());
        // A different edit of the same message is new.
        let later_edit = vec![edit_event(1, 2, 51)];
        assert_eq!(index.filter_new(&later_edit).await.unwrap(), later_edit);
    }

    #[tokio::test]
    async fn duplicates_inside_one_batch_are_dropped() {
        let index = index().await;
        let batch = vec![
            message_event(1, 1),
            message_event(1, 1),
            message_event(1, 2),
        ];
        let fresh = index.filter_new(&batch).await.unwrap();
        assert_eq!(fresh, vec![message_event(1, 1), message_event(1, 2)]);
    }

    #[tokio::test]
    async fn same_message_id_in_different_chats_is_not_a_duplicate() {
        let index = index().await;
        index.record(&[message_event(1, 5)]).await.unwrap();
        let other = vec![message_event(2, 5)];
        assert_eq!(index.filter_new(&other).await.unwrap(), other);
    }

    #[tokio::test]
    async fn replayed_delete_is_narrowed_to_ids_not_yet_deleted() {
        let index = index().await;
        index.record(&[delete_event(1, &[1, 2])]).await.unwrap();
        let fresh = index
            .filter_new(&[delete_event(1, &[2, 3, 4])])
            .await
            .unwrap();
        assert_eq!(fresh, vec![delete_event(1, &[3, 4])]);
        assert!(
            index
                .filter_new(&[delete_event(1, &[1, 2])])
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn deletes_without_a_chat_id_resolve_through_the_index() {
        let index = index().await;
        let channel = -1_001_234_567_890;
        index
            .record(&[
                message_event(111, 7),     // private chat
                message_event(-4242, 8),   // basic group
                message_event(channel, 7), // a channel reusing id 7: never a candidate
                message_event(channel, 9), // only in a channel
            ])
            .await
            .unwrap();
        assert_eq!(index.chats_for_message(7).await.unwrap(), vec![111]);
        assert_eq!(index.chats_for_message(8).await.unwrap(), vec![-4242]);
        assert!(index.chats_for_message(9).await.unwrap().is_empty());
        assert!(index.chats_for_message(10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_id_seen_in_two_private_chats_resolves_to_both() {
        let index = index().await;
        index
            .record(&[message_event(222, 5), message_event(111, 5)])
            .await
            .unwrap();
        assert_eq!(index.chats_for_message(5).await.unwrap(), vec![111, 222]);
    }

    #[tokio::test]
    async fn pending_media_follows_the_latest_attachment_state() {
        let index = index().await;
        let mut failed = message(1, 3);
        failed.attachments = vec![attachment(AttachmentStatus::Failed)];
        index.record(&[Event::Message(failed)]).await.unwrap();
        assert_eq!(index.pending_media().await.unwrap(), vec![(1, 3)]);

        let fixed = Event::Media(MediaUpdate {
            v: SchemaVersion,
            chat_id: 1,
            msg_id: 3,
            attachments: vec![attachment(AttachmentStatus::Downloaded)],
            observed_at: ts(99),
        });
        index.record(&[fixed]).await.unwrap();
        assert!(index.pending_media().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn counts_group_by_kind() {
        let index = index().await;
        index
            .record(&[
                message_event(1, 1),
                message_event(1, 2),
                edit_event(1, 2, 9),
                delete_event(1, &[1]),
                message_event(2, 1),
            ])
            .await
            .unwrap();
        assert_eq!(
            index.counts(1).await.unwrap(),
            Counts {
                messages: 2,
                edits: 1,
                deletes: 1
            }
        );
        assert_eq!(index.chat_ids().await.unwrap(), vec![1, 2]);
    }

    #[tokio::test]
    async fn the_index_survives_reopening() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state/index.sqlite");
        {
            let index = Index::open(&path).await.unwrap();
            index.record(&[message_event(1, 1)]).await.unwrap();
        }
        let index = Index::open(&path).await.unwrap();
        assert!(
            index
                .filter_new(&[message_event(1, 1)])
                .await
                .unwrap()
                .is_empty()
        );
    }
}
