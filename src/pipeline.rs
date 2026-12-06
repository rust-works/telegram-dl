//! The loop that moves batches from a [`Source`] to a [`Sink`].
//!
//! The ordering is the heart of the crash-safety story:
//!
//! 1. fetch a batch (retrying flood waits and transient errors),
//! 2. write it to the sink and **flush** it durably,
//! 3. only then apply and save the batch's checkpoints.
//!
//! A kill before step 3 replays the batch on restart, which the sink's dedupe
//! absorbs. A kill after it resumes after the batch. Nothing is lost either way.

use std::future::Future;

use crate::backoff::{Jitter, Retrier};
use crate::sink::{Sink, SinkError};
use crate::source::{Source, SourceError};
use crate::state::{CheckpointStore, StateError};

#[derive(Debug, thiserror::Error)]
pub enum PipelineError {
    #[error("source: {0}")]
    Source(#[from] SourceError),
    #[error("sink: {0}")]
    Sink(#[from] SinkError),
    #[error("state: {0}")]
    State(#[from] StateError),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Summary {
    pub batches: u64,
    pub written: u64,
    pub duplicates: u64,
    /// True if the run ended because shutdown was requested, not because the
    /// source finished.
    pub interrupted: bool,
}

pub struct Pipeline<S, K, J> {
    pub source: S,
    pub sink: K,
    pub checkpoints: CheckpointStore,
    pub retrier: Retrier<J>,
}

impl<S: Source, K: Sink, J: Jitter> Pipeline<S, K, J> {
    pub fn new(source: S, sink: K, checkpoints: CheckpointStore, retrier: Retrier<J>) -> Self {
        Self {
            source,
            sink,
            checkpoints,
            retrier,
        }
    }

    /// Run until the source is finished or `shutdown` completes.
    ///
    /// Shutdown is checked while waiting for the next batch; a batch already
    /// fetched is always written, flushed and checkpointed first. The source's
    /// `next_batch` must therefore be cancel-safe.
    pub async fn run(
        &mut self,
        shutdown: impl Future<Output = ()>,
    ) -> Result<Summary, PipelineError> {
        let mut summary = Summary::default();
        tokio::pin!(shutdown);
        loop {
            let source = &mut self.source;
            let fetched = tokio::select! {
                biased;
                () = &mut shutdown => {
                    summary.interrupted = true;
                    return Ok(summary);
                }
                batch = self.retrier.run(async || source.next_batch().await) => batch?,
            };
            let Some(batch) = fetched else {
                return Ok(summary);
            };

            let report = self.sink.write(&batch.events).await?;
            self.sink.flush().await?;
            self.checkpoints.apply(&batch.checkpoints);
            self.checkpoints.save()?;

            summary.batches += 1;
            summary.written += report.written as u64;
            summary.duplicates += report.duplicates as u64;
            if report.written > 0 {
                tracing::info!(
                    written = report.written,
                    duplicates = report.duplicates,
                    "batch committed"
                );
            }
        }
    }
}
