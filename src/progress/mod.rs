//! How far each chat's back-fill has got.
//!
//! The source records which chats there are, how many messages Telegram says
//! each holds, and which one it is working on. The sink side records how many
//! are durably archived. Nothing here affects what gets downloaded.

pub mod display;
pub mod view;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::event::Event;
use crate::index::Index;
use crate::sink::{Sink, SinkError, WriteReport};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Waiting,
    Active,
    /// History has been walked as far as it goes.
    Done,
    /// Telegram refused access.
    Skipped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chat {
    pub id: i64,
    pub title: Option<String>,
    /// Messages Telegram reports for the chat, once asked. It can be inexact.
    pub total: Option<u64>,
    /// Messages in the archive.
    pub archived: u64,
    pub state: State,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// In the order they are back-filled.
    pub chats: Vec<Chat>,
    /// No more history will be fetched in this run.
    pub finished: bool,
}

/// A shared, cheaply cloned view of the progress of one run.
#[derive(Debug, Clone, Default)]
pub struct Tracker(Arc<Mutex<Snapshot>>);

impl Tracker {
    fn lock(&self) -> MutexGuard<'_, Snapshot> {
        // The data is only counters, so a panic elsewhere cannot corrupt it.
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn snapshot(&self) -> Snapshot {
        self.lock().clone()
    }

    pub fn start(&self, chats: Vec<Chat>) {
        *self.lock() = Snapshot {
            chats,
            finished: false,
        };
    }

    fn update(&self, chat_id: i64, change: impl FnOnce(&mut Chat)) {
        if let Some(chat) = self.lock().chats.iter_mut().find(|c| c.id == chat_id) {
            change(chat);
        }
    }

    pub fn set_total(&self, chat_id: i64, total: u64) {
        self.update(chat_id, |c| c.total = Some(total));
    }

    pub fn set_archived(&self, chat_id: i64, archived: u64) {
        self.update(chat_id, |c| c.archived = archived);
    }

    /// Done and skipped are final: a later catch-up pass does not reopen a chat.
    pub fn set_state(&self, chat_id: i64, state: State) {
        self.update(chat_id, |c| {
            if matches!(c.state, State::Waiting | State::Active) {
                c.state = state;
            }
        });
    }

    pub fn finish(&self) {
        self.lock().finished = true;
    }
}

/// A sink that reports how many messages are archived, but only once a flush
/// has made them durable.
pub struct ProgressSink<K> {
    inner: K,
    index: Index,
    tracker: Option<Tracker>,
    touched: BTreeSet<i64>,
}

impl<K: Sink> ProgressSink<K> {
    /// With no tracker this only passes through to `inner`.
    pub fn new(inner: K, index: Index, tracker: Option<Tracker>) -> Self {
        Self {
            inner,
            index,
            tracker,
            touched: BTreeSet::new(),
        }
    }
}

impl<K: Sink> Sink for ProgressSink<K> {
    async fn write(&mut self, batch: &[Event]) -> Result<WriteReport, SinkError> {
        if self.tracker.is_some() {
            self.touched.extend(batch.iter().map(Event::chat_id));
        }
        self.inner.write(batch).await
    }

    async fn flush(&mut self) -> Result<(), SinkError> {
        self.inner.flush().await?;
        if let Some(tracker) = &self.tracker {
            for &chat_id in &self.touched {
                match self.index.counts(chat_id).await {
                    Ok(counts) => tracker.set_archived(chat_id, counts.messages),
                    Err(error) => tracing::debug!(chat_id, %error, "cannot count the archive"),
                }
            }
            self.touched.clear();
        }
        Ok(())
    }
}
