//! Where events go.

use crate::event::Event;

pub mod file;
pub mod links;

pub use file::FileSink;

#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("index error: {0}")]
    Index(String),
    #[error(transparent)]
    Invalid(#[from] crate::event::InvalidEvent),
}

/// What a `write` call did, for logging and tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriteReport {
    pub written: usize,
    /// Events dropped because their dedupe key was already stored.
    pub duplicates: usize,
}

/// A destination for events.
///
/// Contract: after `flush` returns `Ok`, everything passed to earlier `write`
/// calls is durable. The pipeline advances checkpoints only after that.
pub trait Sink: Send {
    fn write(
        &mut self,
        batch: &[Event],
    ) -> impl std::future::Future<Output = Result<WriteReport, SinkError>> + Send;

    fn flush(&mut self) -> impl std::future::Future<Output = Result<(), SinkError>> + Send;
}
