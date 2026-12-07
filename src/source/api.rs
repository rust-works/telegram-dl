//! The narrow slice of Telegram that the sync logic needs.
//!
//! Everything above this trait (checkpoints, resuming, catch-up, delete
//! resolution) is plain logic and is tested against a fake. Everything below it
//! is the `grammers` adapter, which converts wire types to [`Message`]s and
//! downloads attachments.

use crate::event::Message;
use crate::source::SourceError;

/// A chat the account can see.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dialog {
    /// Bot API dialog id (see [`crate::event`]).
    pub id: i64,
    pub title: Option<String>,
    pub username: Option<String>,
}

/// A live change.
#[derive(Debug, Clone, PartialEq)]
pub enum LiveUpdate {
    New(Message),
    Edited(Message),
    /// Deleted messages. Private chats and basic groups report no chat id.
    Deleted {
        chat_id: Option<i64>,
        msg_ids: Vec<i32>,
    },
}

pub trait TelegramApi: Send {
    /// Every dialog of the account.
    fn dialogs(&mut self) -> impl Future<Output = Result<Vec<Dialog>, SourceError>> + Send;

    /// Up to `limit` messages of a chat with an id below `before_id`
    /// (`0` means from the latest), newest first. Attachments are already
    /// downloaded according to the attachment policy.
    fn history(
        &mut self,
        chat_id: i64,
        before_id: i32,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<Message>, SourceError>> + Send;

    /// How many messages Telegram says a chat holds. Used only to show
    /// progress, and may be inexact.
    fn count(&mut self, chat_id: i64) -> impl Future<Output = Result<u64, SourceError>> + Send;

    /// Fetch specific messages again (used to retry failed downloads). A
    /// message that no longer exists is `None`.
    fn messages(
        &mut self,
        chat_id: i64,
        ids: &[i32],
    ) -> impl Future<Output = Result<Vec<Option<Message>>, SourceError>> + Send;

    /// Wait for the next live change. Cancel-safe: dropping the future loses
    /// at most an update that has not been committed, and Telegram replays it.
    fn next_update(&mut self) -> impl Future<Output = Result<LiveUpdate, SourceError>> + Send;

    /// Called once every update returned so far is durable in the sink, so the
    /// update state used for gap recovery may advance.
    fn commit_updates(&mut self) -> impl Future<Output = Result<(), SourceError>> + Send;
}
