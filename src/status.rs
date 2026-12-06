//! `telegram-dl status`: what has been archived, from local state only.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use crate::index::{Counts, Index, IndexError};
use crate::sink::file::{ChatInfo, state_dir};
use crate::state::{ChatCheckpoint, CheckpointStore, StateError};

#[derive(Debug, thiserror::Error)]
pub enum StatusError {
    #[error("no archive found at {0}")]
    NoArchive(std::path::PathBuf),
    #[error(transparent)]
    State(#[from] StateError),
    #[error(transparent)]
    Index(#[from] IndexError),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChatStatus {
    pub chat_id: i64,
    pub title: Option<String>,
    pub checkpoint: Option<ChatCheckpoint>,
    pub counts: Counts,
    pub pending_media: usize,
}

pub async fn collect(out: &Path) -> Result<Vec<ChatStatus>, StatusError> {
    let state = state_dir(out);
    if !state.is_dir() {
        return Err(StatusError::NoArchive(out.to_path_buf()));
    }
    let checkpoints = CheckpointStore::load(state.join("checkpoint.json"))?;
    let index = Index::open(state.join("index.sqlite")).await?;
    let pending = index.pending_media().await?;

    let mut ids: BTreeSet<i64> = checkpoints.chats().map(|(id, _)| id).collect();
    ids.extend(index.chat_ids().await?);

    let mut chats = Vec::new();
    for chat_id in ids {
        let title = fs::read_to_string(
            out.join("chats")
                .join(chat_id.to_string())
                .join("chat.json"),
        )
        .ok()
        .and_then(|text| serde_json::from_str::<ChatInfo>(&text).ok())
        .and_then(|info| info.title);
        chats.push(ChatStatus {
            chat_id,
            title,
            checkpoint: checkpoints.get(chat_id).cloned(),
            counts: index.counts(chat_id).await?,
            pending_media: pending.iter().filter(|(c, _)| *c == chat_id).count(),
        });
    }
    Ok(chats)
}

fn describe(cp: &Option<ChatCheckpoint>) -> String {
    let Some(cp) = cp else {
        return "not started".to_string();
    };
    let span = match (cp.oldest_msg_id, cp.newest_msg_id) {
        (Some(o), Some(n)) => format!("ids {o}..{n}"),
        _ => "empty".to_string(),
    };
    let state = if cp.catch_up.is_some() {
        "catching up"
    } else if cp.backfill_complete {
        "complete"
    } else {
        "back-fill in progress"
    };
    format!("{state}, {span}")
}

pub fn render(chats: &[ChatStatus]) -> String {
    if chats.is_empty() {
        return "The archive is empty.\n".to_string();
    }
    let mut out = String::new();
    let mut totals = Counts::default();
    for chat in chats {
        let title = chat.title.as_deref().unwrap_or("(untitled)");
        let _ = writeln!(out, "{}  {title}", chat.chat_id);
        let _ = writeln!(out, "    {}", describe(&chat.checkpoint));
        let _ = write!(
            out,
            "    {} messages, {} edits, {} deletes",
            chat.counts.messages, chat.counts.edits, chat.counts.deletes
        );
        if chat.pending_media > 0 {
            let _ = write!(out, ", {} downloads to retry", chat.pending_media);
        }
        out.push('\n');
        totals.messages += chat.counts.messages;
        totals.edits += chat.counts.edits;
        totals.deletes += chat.counts.deletes;
    }
    let _ = writeln!(
        out,
        "\n{} chats: {} messages, {} edits, {} deletes",
        chats.len(),
        totals.messages,
        totals.edits,
        totals.deletes
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::AttachmentStatus;
    use crate::sink::{FileSink, Sink};
    use crate::state::CatchUp;
    use crate::testing::{attachment, delete_event, edit_event, message, message_event};

    #[tokio::test]
    async fn a_missing_archive_is_reported_not_created() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("nothing-here");
        assert!(matches!(
            collect(&out).await,
            Err(StatusError::NoArchive(_))
        ));
        assert!(!out.exists());
    }

    #[tokio::test]
    async fn status_combines_checkpoints_counts_titles_and_pending_downloads() {
        let dir = tempfile::tempdir().unwrap();
        let mut sink = FileSink::open(dir.path()).await.unwrap();
        let mut failed = message(7, 4);
        failed.attachments = vec![attachment(AttachmentStatus::Failed)];
        sink.write(&[
            message_event(7, 1),
            message_event(7, 2),
            message_event(7, 3),
            Event_::Message(failed),
            edit_event(7, 2, 900),
            delete_event(7, &[1]),
            message_event(8, 1),
        ])
        .await
        .unwrap();
        sink.flush().await.unwrap();

        let mut store = CheckpointStore::load(dir.path().join("state/checkpoint.json")).unwrap();
        store.apply(&[
            (
                7,
                ChatCheckpoint {
                    oldest_msg_id: Some(1),
                    newest_msg_id: Some(4),
                    backfill_complete: true,
                    catch_up: None,
                },
            ),
            (
                8,
                ChatCheckpoint {
                    oldest_msg_id: Some(1),
                    newest_msg_id: Some(1),
                    backfill_complete: false,
                    catch_up: Some(CatchUp { top: 9, cursor: 5 }),
                },
            ),
        ]);
        store.save().unwrap();
        drop(sink);

        let chats = collect(dir.path()).await.unwrap();
        assert_eq!(chats.len(), 2);
        let seven = &chats[0];
        assert_eq!(seven.title.as_deref(), Some("Chat 7"));
        assert_eq!(
            seven.counts,
            Counts {
                messages: 4,
                edits: 1,
                deletes: 1
            }
        );
        assert_eq!(seven.pending_media, 1);

        let text = render(&chats);
        assert!(text.contains("complete, ids 1..4"), "{text}");
        assert!(text.contains("catching up"), "{text}");
        assert!(text.contains("1 downloads to retry"), "{text}");
        assert!(
            text.contains("2 chats: 5 messages, 1 edits, 1 deletes"),
            "{text}"
        );
    }

    #[test]
    fn an_empty_archive_renders_a_message() {
        assert_eq!(render(&[]), "The archive is empty.\n");
    }

    use crate::event::Event as Event_;
}
