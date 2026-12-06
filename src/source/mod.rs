//! Where events come from.

pub mod api;
pub mod chat_source;
pub mod filter;

pub use api::{Dialog, LiveUpdate, TelegramApi};
pub use chat_source::{ChatSource, Mode};
pub use filter::ChatFilter;

use crate::event::Event;
use crate::state::ChatCheckpoint;

/// Failure classes the pipeline knows how to react to.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SourceError {
    /// Telegram asked the client to wait. Never retry sooner than `seconds`.
    #[error("flood wait: server asked for {seconds}s")]
    FloodWait { seconds: u64 },
    /// A network blip or temporary server problem; retry with backoff.
    #[error("transient error: {0}")]
    Transient(String),
    /// Not worth retrying (bad credentials, unauthorised, programming error).
    #[error("fatal error: {0}")]
    Fatal(String),
    /// This one chat cannot be read (kicked from a channel, chat deleted). The
    /// source skips the chat and carries on with the others.
    #[error("chat unavailable: {0}")]
    ChatUnavailable(String),
}

/// One unit of progress: events plus the checkpoint state that becomes true
/// once those events are durably in the sink.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Batch {
    pub events: Vec<Event>,
    /// Absolute new checkpoint per chat, applied only after the sink flushed.
    pub checkpoints: Vec<(i64, ChatCheckpoint)>,
}

/// A producer of event batches.
///
/// `next_batch` must be safe to call again after it returned an error: the
/// pipeline retries it according to the error class. `Ok(None)` means the
/// source is finished; a live source simply never returns it.
pub trait Source: Send {
    fn next_batch(
        &mut self,
    ) -> impl std::future::Future<Output = Result<Option<Batch>, SourceError>> + Send;
}
