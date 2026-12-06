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
