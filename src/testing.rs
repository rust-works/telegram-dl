//! Fakes and builders for tests. Nothing here talks to Telegram, and every
//! value is synthetic.

use std::collections::VecDeque;

use chrono::{DateTime, TimeZone, Utc};

use crate::event::{
    Attachment, AttachmentKind, AttachmentStatus, Delete, Event, Message, SchemaVersion, Sender,
};
use crate::sink::{Sink, SinkError, WriteReport};
use crate::source::{Batch, Source, SourceError};

/// A fixed, readable timestamp: 2026-01-02 03:04:05 UTC plus `secs`.
pub fn ts(secs: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap() + chrono::Duration::seconds(secs)
}

/// A synthetic text message. `msg_id` doubles as seconds after the base time.
pub fn message(chat_id: i64, msg_id: i32) -> Message {
    Message {
        v: SchemaVersion,
        chat_id,
        chat_title: Some(format!("Chat {chat_id}")),
        msg_id,
        date: ts(i64::from(msg_id)),
        sender: Some(Sender {
            id: 1000,
            name: Some("Alice Example".into()),
            username: Some("alice_example".into()),
        }),
        text: format!("message {msg_id}"),
        entities: vec![],
        reply_to_msg_id: None,
        forward_from: None,
        attachments: vec![],
        edit_date: None,
        observed_at: ts(10_000),
        raw: None,
    }
}

pub fn message_event(chat_id: i64, msg_id: i32) -> Event {
    Event::Message(message(chat_id, msg_id))
}

pub fn edit_event(chat_id: i64, msg_id: i32, edit_secs: i64) -> Event {
    let mut m = message(chat_id, msg_id);
    m.text = format!("message {msg_id} (edited)");
    m.edit_date = Some(ts(edit_secs));
    Event::Edit(m)
}

pub fn delete_event(chat_id: i64, msg_ids: &[i32]) -> Event {
    Event::Delete(Delete {
        v: SchemaVersion,
        chat_id,
        msg_ids: msg_ids.to_vec(),
        observed_at: ts(20_000),
    })
}

pub fn attachment(status: AttachmentStatus) -> Attachment {
    Attachment {
        kind: AttachmentKind::Document,
        file_name: Some("report.pdf".into()),
        mime: Some("application/pdf".into()),
        size: Some(12_345),
        sha256: None,
        path: None,
        status,
        reason: None,
    }
}

/// One scripted step of a [`ScriptedSource`].
#[derive(Debug, Clone)]
pub enum Step {
    Batch(Batch),
    Error(SourceError),
}

/// A source that replays a script. Each `next_batch` consumes one step, so an
/// error step is seen once and the retry reaches the step after it. When the
/// script runs out the source reports it is finished.
#[derive(Debug, Default)]
pub struct ScriptedSource {
    steps: VecDeque<Step>,
    pub calls: usize,
}

impl ScriptedSource {
    pub fn new(steps: impl IntoIterator<Item = Step>) -> Self {
        Self {
            steps: steps.into_iter().collect(),
            calls: 0,
        }
    }
}

impl Source for ScriptedSource {
    async fn next_batch(&mut self) -> Result<Option<Batch>, SourceError> {
        self.calls += 1;
        match self.steps.pop_front() {
            Some(Step::Batch(batch)) => Ok(Some(batch)),
            Some(Step::Error(e)) => Err(e),
            None => Ok(None),
        }
    }
}

/// A sink that keeps everything in memory, optionally failing on demand.
#[derive(Debug, Default)]
pub struct MemorySink {
    pub events: Vec<Event>,
    pub flushes: usize,
    /// When set, the next `flush` fails once with an I/O error.
    pub fail_next_flush: bool,
}

impl Sink for MemorySink {
    async fn write(&mut self, batch: &[Event]) -> Result<WriteReport, SinkError> {
        self.events.extend_from_slice(batch);
        Ok(WriteReport {
            written: batch.len(),
            duplicates: 0,
        })
    }

    async fn flush(&mut self) -> Result<(), SinkError> {
        if std::mem::take(&mut self.fail_next_flush) {
            return Err(SinkError::Io(std::io::Error::other(
                "injected flush failure",
            )));
        }
        self.flushes += 1;
        Ok(())
    }
}

/// Where a [`CrashingSink`] dies. `batch` counts from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Crash {
    /// Part-way through the `batch`th write: half the events are written first.
    DuringWrite { batch: usize },
    /// At the `batch`th flush, before anything is made durable.
    BeforeFlush { batch: usize },
    /// Right after the `batch`th flush succeeded, before the checkpoint is saved.
    AfterFlush { batch: usize },
}

/// Wraps a sink and simulates the process dying at a chosen point. The caller
/// then drops it and reopens the real sink on the same directory, as a restart
/// would.
pub struct CrashingSink<K> {
    pub inner: K,
    crash: Option<Crash>,
    writes: usize,
    flushes: usize,
}

impl<K> CrashingSink<K> {
    pub fn new(inner: K, crash: Crash) -> Self {
        Self {
            inner,
            crash: Some(crash),
            writes: 0,
            flushes: 0,
        }
    }
}

fn crashed(what: &str) -> SinkError {
    SinkError::Io(std::io::Error::other(format!("simulated crash {what}")))
}

impl<K: Sink> Sink for CrashingSink<K> {
    async fn write(&mut self, batch: &[Event]) -> Result<WriteReport, SinkError> {
        self.writes += 1;
        if self.crash == Some(Crash::DuringWrite { batch: self.writes }) {
            self.inner.write(&batch[..batch.len() / 2]).await?;
            return Err(crashed("during write"));
        }
        self.inner.write(batch).await
    }

    async fn flush(&mut self) -> Result<(), SinkError> {
        self.flushes += 1;
        if self.crash
            == Some(Crash::BeforeFlush {
                batch: self.flushes,
            })
        {
            return Err(crashed("before flush"));
        }
        self.inner.flush().await?;
        if self.crash
            == Some(Crash::AfterFlush {
                batch: self.flushes,
            })
        {
            return Err(crashed("after flush"));
        }
        Ok(())
    }
}
