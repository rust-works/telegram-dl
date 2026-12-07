//! Back-fill and live-follow logic, independent of how Telegram is reached.
//!
//! ## Back-fill
//!
//! History is walked newest to oldest in batches. For each chat the checkpoint
//! holds the covered span `[oldest_msg_id, newest_msg_id]`:
//!
//! * **First run:** walk down from the latest message to the first, recording
//!   the span as it grows. The final, empty fetch marks `backfill_complete`.
//! * **Resume:** continue below `oldest_msg_id`.
//! * **Messages that arrived while offline:** a *catch-up* walk goes from the
//!   latest message down to the old `newest_msg_id`. Its progress is stored as
//!   [`CatchUp`], so a kill part-way through leaves no hole.
//!
//! ## Following
//!
//! After the back-fill, a second catch-up pass picks up what arrived while the
//! back-fill was running, and then live updates are turned into `message`,
//! `edit` and `delete` events.

use std::collections::{BTreeMap, HashMap, VecDeque};

use chrono::Utc;

use super::api::{Dialog, LiveUpdate, TelegramApi};
use super::filter::ChatFilter;
use super::{Batch, Source, SourceError};
use crate::backoff::Pacer;
use crate::event::{AttachmentStatus, Delete, Event, MediaUpdate, SchemaVersion};
use crate::index::Index;
use crate::progress::{self, State, Tracker};
use crate::state::{CatchUp, ChatCheckpoint};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Fetch what is missing, then finish.
    Backfill,
    /// Back-fill, then keep following live updates until stopped.
    Follow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Init,
    Media,
    Backfill,
    Live,
    Done,
}

#[derive(Debug, Clone, Copy)]
enum WalkKind {
    /// Walk down to `stop_at` (exclusive) to pick up newer messages.
    CatchUp { stop_at: Option<i32> },
    /// Walk down towards the first message.
    Older,
}

#[derive(Debug, Clone, Copy)]
struct Walk {
    chat_id: i64,
    kind: WalkKind,
    /// Fetch messages with an id below this; `0` means from the latest.
    cursor: i32,
    /// Highest id seen by a catch-up walk.
    top: Option<i32>,
}

/// Counters worth reporting at the end of a run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Chats skipped because Telegram refused access to them.
    pub skipped_chats: u64,
    /// Message ids in a delete that matched no known chat.
    pub unresolved_deletes: u64,
    pub live_events: u64,
}

pub struct ChatSource<A> {
    api: A,
    mode: Mode,
    pacer: Pacer,
    filter: ChatFilter,
    index: Option<Index>,
    batch_size: usize,
    checkpoints: BTreeMap<i64, ChatCheckpoint>,

    phase: Phase,
    dialogs: HashMap<i64, Dialog>,
    selected: Vec<i64>,
    media_queue: VecDeque<(i64, Vec<i32>)>,
    pass: u8,
    chat_queue: VecDeque<i64>,
    walk: Option<Walk>,
    live_dirty: bool,
    progress: Option<Tracker>,
    /// Chats whose size has not been asked for yet.
    count_queue: VecDeque<i64>,
    stats: Stats,
}

impl<A: TelegramApi> ChatSource<A> {
    pub fn new(api: A, mode: Mode, checkpoints: BTreeMap<i64, ChatCheckpoint>) -> Self {
        Self {
            api,
            mode,
            pacer: Pacer::every(std::time::Duration::ZERO),
            filter: ChatFilter::default(),
            index: None,
            batch_size: 100,
            checkpoints,
            phase: Phase::Init,
            dialogs: HashMap::new(),
            selected: Vec::new(),
            media_queue: VecDeque::new(),
            pass: 1,
            chat_queue: VecDeque::new(),
            walk: None,
            live_dirty: false,
            progress: None,
            count_queue: VecDeque::new(),
            stats: Stats::default(),
        }
    }

    pub fn with_pacer(mut self, pacer: Pacer) -> Self {
        self.pacer = pacer;
        self
    }

    pub fn with_filter(mut self, filter: ChatFilter) -> Self {
        self.filter = filter;
        self
    }

    /// The index is used to retry failed downloads and to resolve deletes that
    /// arrive without a chat id.
    pub fn with_index(mut self, index: Index) -> Self {
        self.index = Some(index);
        self
    }

    /// Report progress. This costs one extra request per chat, to learn its size.
    pub fn with_progress(mut self, tracker: Tracker) -> Self {
        self.progress = Some(tracker);
        self
    }

    /// Messages per request. Telegram caps this at 100.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.clamp(1, 100);
        self
    }

    pub fn stats(&self) -> Stats {
        self.stats
    }

    pub fn api(&self) -> &A {
        &self.api
    }

    pub fn checkpoint(&self, chat_id: i64) -> Option<&ChatCheckpoint> {
        self.checkpoints.get(&chat_id)
    }

    async fn init(&mut self) -> Result<(), SourceError> {
        self.pacer.wait().await;
        let dialogs = self.api.dialogs().await?;
        let pending = match &self.index {
            Some(index) => index
                .pending_media()
                .await
                .map_err(|e| SourceError::Fatal(e.to_string()))?,
            None => Vec::new(),
        };

        self.selected = dialogs
            .iter()
            .filter(|d| self.filter.allows(d))
            .map(|d| d.id)
            .collect();
        self.dialogs = dialogs.into_iter().map(|d| (d.id, d)).collect();

        let mut by_chat: BTreeMap<i64, Vec<i32>> = BTreeMap::new();
        for (chat_id, msg_id) in pending {
            if self.selected.contains(&chat_id) {
                by_chat.entry(chat_id).or_default().push(msg_id);
            }
        }
        for (chat_id, ids) in by_chat {
            for chunk in ids.chunks(self.batch_size) {
                self.media_queue.push_back((chat_id, chunk.to_vec()));
            }
        }
        self.start_progress().await?;
        self.phase = Phase::Media;
        Ok(())
    }

    async fn start_progress(&mut self) -> Result<(), SourceError> {
        let Some(tracker) = &self.progress else {
            return Ok(());
        };
        let mut chats = Vec::with_capacity(self.selected.len());
        for &id in &self.selected {
            let archived = match &self.index {
                Some(index) => {
                    index
                        .counts(id)
                        .await
                        .map_err(|e| SourceError::Fatal(e.to_string()))?
                        .messages
                }
                None => 0,
            };
            chats.push(progress::Chat {
                id,
                title: self.dialogs.get(&id).and_then(|d| d.title.clone()),
                total: None,
                archived,
                state: State::Waiting,
            });
        }
        tracker.start(chats);
        self.count_queue = self.selected.iter().copied().collect();
        Ok(())
    }

    /// Ask for the size of one more chat. Done one at a time between history
    /// requests, so a long chat list does not delay the first download.
    async fn count_next(&mut self) -> Result<(), SourceError> {
        let Some(&chat_id) = self.count_queue.front() else {
            return Ok(());
        };
        self.pacer.wait().await;
        match self.api.count(chat_id).await {
            Ok(total) => {
                if let Some(tracker) = &self.progress {
                    tracker.set_total(chat_id, total);
                }
                if let Some(index) = &self.index
                    && let Err(error) = index.set_total(chat_id, total).await
                {
                    tracing::debug!(chat_id, %error, "cannot save the chat size");
                }
            }
            // These must be waited out, so let the pipeline handle them.
            Err(e @ (SourceError::FloodWait { .. } | SourceError::Transient(_))) => return Err(e),
            // Not knowing a size only costs the percentage.
            Err(error) => tracing::debug!(chat_id, %error, "cannot count messages"),
        }
        self.count_queue.pop_front();
        Ok(())
    }

    fn mark(&self, chat_id: i64, state: State) {
        if let Some(tracker) = &self.progress {
            tracker.set_state(chat_id, state);
        }
    }

    /// Retry attachments whose download failed on an earlier run.
    async fn step_media(&mut self) -> Result<Option<Batch>, SourceError> {
        let Some((chat_id, ids)) = self.media_queue.front().cloned() else {
            self.begin_pass();
            self.phase = Phase::Backfill;
            return Ok(None);
        };
        self.pacer.wait().await;
        let fetched = match self.api.messages(chat_id, &ids).await {
            Ok(fetched) => fetched,
            Err(SourceError::ChatUnavailable(reason)) => {
                // Still pending in the index, so it is tried again on a later run.
                tracing::warn!(chat_id, %reason, "cannot retry downloads in an unavailable chat");
                self.stats.skipped_chats += 1;
                self.media_queue.retain(|(chat, _)| *chat != chat_id);
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        self.media_queue.pop_front();

        let events: Vec<Event> = fetched
            .into_iter()
            .flatten()
            .filter(|m| {
                !m.attachments.is_empty()
                    && m.attachments
                        .iter()
                        .all(|a| a.status != AttachmentStatus::Failed)
            })
            .map(|m| {
                Event::Media(MediaUpdate {
                    v: SchemaVersion,
                    chat_id,
                    msg_id: m.msg_id,
                    attachments: m.attachments,
                    observed_at: m.observed_at,
                })
            })
            .collect();
        Ok((!events.is_empty()).then(|| Batch {
            events,
            checkpoints: Vec::new(),
        }))
    }

    fn begin_pass(&mut self) {
        self.chat_queue = self.selected.iter().copied().collect();
        self.walk = None;
    }

    fn plan(&self, chat_id: i64) -> Walk {
        let cp = self.checkpoints.get(&chat_id).cloned().unwrap_or_default();
        match (cp.catch_up, cp.newest_msg_id) {
            (Some(cu), newest) => Walk {
                chat_id,
                kind: WalkKind::CatchUp { stop_at: newest },
                cursor: cu.cursor,
                top: Some(cu.top),
            },
            (None, Some(newest)) => Walk {
                chat_id,
                kind: WalkKind::CatchUp {
                    stop_at: Some(newest),
                },
                cursor: 0,
                top: None,
            },
            (None, None) => Walk {
                chat_id,
                kind: WalkKind::Older,
                cursor: 0,
                top: None,
            },
        }
    }

    async fn step_backfill(&mut self) -> Result<Option<Batch>, SourceError> {
        let walk = match self.walk {
            Some(walk) => walk,
            None => {
                let Some(chat_id) = self.chat_queue.pop_front() else {
                    match (self.mode, self.pass) {
                        (Mode::Follow, 1) => {
                            self.pass = 2;
                            self.begin_pass();
                        }
                        (Mode::Follow, _) => self.phase = Phase::Live,
                        (Mode::Backfill, _) => self.phase = Phase::Done,
                    }
                    if matches!(self.phase, Phase::Live | Phase::Done)
                        && let Some(tracker) = &self.progress
                    {
                        tracker.finish();
                    }
                    return Ok(None);
                };
                let walk = self.plan(chat_id);
                self.walk = Some(walk);
                walk
            }
        };

        self.mark(walk.chat_id, State::Active);
        self.count_next().await?;
        self.pacer.wait().await;
        let mut msgs = match self
            .api
            .history(walk.chat_id, walk.cursor, self.batch_size)
            .await
        {
            Ok(msgs) => msgs,
            Err(SourceError::ChatUnavailable(reason)) => {
                tracing::warn!(chat_id = walk.chat_id, %reason, "skipping unavailable chat");
                self.mark(walk.chat_id, State::Skipped);
                self.stats.skipped_chats += 1;
                self.walk = None;
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        // Newest first, whatever the API did.
        msgs.sort_by_key(|m| std::cmp::Reverse(m.msg_id));

        let before = self.checkpoints.get(&walk.chat_id).cloned();
        let mut cp = before.clone().unwrap_or_default();
        let next_walk: Option<Walk>;

        match walk.kind {
            WalkKind::CatchUp { stop_at } => {
                let fetched = msgs.len();
                if let Some(stop) = stop_at {
                    msgs.retain(|m| m.msg_id > stop);
                }
                let finished = fetched == 0 || msgs.len() < fetched;
                let top = walk.top.or(msgs.first().map(|m| m.msg_id));
                if finished {
                    if let Some(top) = top {
                        cp.newest_msg_id = Some(cp.newest_msg_id.map_or(top, |n| n.max(top)));
                    }
                    cp.catch_up = None;
                    next_walk = (self.pass == 1 && !cp.backfill_complete).then(|| Walk {
                        chat_id: walk.chat_id,
                        kind: WalkKind::Older,
                        cursor: cp.oldest_msg_id.unwrap_or(0),
                        top: None,
                    });
                } else {
                    let cursor = msgs.last().expect("not finished means non-empty").msg_id;
                    let top = top.expect("non-empty has a top");
                    cp.catch_up = Some(CatchUp { top, cursor });
                    next_walk = Some(Walk {
                        cursor,
                        top: Some(top),
                        ..walk
                    });
                }
            }
            WalkKind::Older => match (msgs.first(), msgs.last()) {
                (Some(newest), Some(oldest)) => {
                    cp.newest_msg_id = cp.newest_msg_id.or(Some(newest.msg_id));
                    cp.oldest_msg_id = Some(oldest.msg_id);
                    next_walk = Some(Walk {
                        cursor: oldest.msg_id,
                        ..walk
                    });
                }
                _ => {
                    cp.backfill_complete = true;
                    next_walk = None;
                }
            },
        }

        self.walk = next_walk;
        if next_walk.is_none() {
            self.mark(walk.chat_id, State::Done);
        }
        msgs.reverse(); // oldest first within the batch
        let events: Vec<Event> = msgs.into_iter().map(plain_message).collect();
        if events.is_empty() && before.as_ref() == Some(&cp) {
            return Ok(None);
        }
        self.checkpoints.insert(walk.chat_id, cp.clone());
        Ok(Some(Batch {
            events,
            checkpoints: vec![(walk.chat_id, cp)],
        }))
    }

    fn live_allows(&self, chat_id: i64, title: Option<&str>) -> bool {
        match self.dialogs.get(&chat_id) {
            Some(dialog) => self.filter.allows(dialog),
            None => self.filter.allows(&Dialog {
                id: chat_id,
                title: title.map(str::to_owned),
                username: None,
            }),
        }
    }

    async fn step_live(&mut self) -> Result<Option<Batch>, SourceError> {
        loop {
            if self.live_dirty {
                // The previous batch is durable, so Telegram may forget its updates.
                self.api.commit_updates().await?;
                self.live_dirty = false;
            }
            let update = self.api.next_update().await?;
            self.live_dirty = true;
            if let Some(batch) = self.handle_update(update).await? {
                self.stats.live_events += batch.events.len() as u64;
                return Ok(Some(batch));
            }
        }
    }

    async fn handle_update(&mut self, update: LiveUpdate) -> Result<Option<Batch>, SourceError> {
        match update {
            LiveUpdate::New(m) => {
                if !self.live_allows(m.chat_id, m.chat_title.as_deref()) {
                    return Ok(None);
                }
                let (chat_id, msg_id) = (m.chat_id, m.msg_id);
                let m = without_edit_date(m);
                let mut checkpoints = Vec::new();
                // Telegram delivers live updates in order and without gaps, so a
                // message above the covered span extends it, but only once any
                // catch-up has finished and only for chats that were back-filled.
                if let Some(cp) = self.checkpoints.get_mut(&chat_id)
                    && cp.catch_up.is_none()
                    && cp.newest_msg_id.is_some_and(|n| n < msg_id)
                {
                    cp.newest_msg_id = Some(msg_id);
                    checkpoints.push((chat_id, cp.clone()));
                }
                Ok(Some(Batch {
                    events: vec![Event::Message(m)],
                    checkpoints,
                }))
            }
            LiveUpdate::Edited(m) => {
                // Edits without an edit date are not content edits (poll results,
                // button state), so they are not recorded.
                if m.edit_date.is_none() || !self.live_allows(m.chat_id, m.chat_title.as_deref()) {
                    return Ok(None);
                }
                Ok(Some(Batch {
                    events: vec![Event::Edit(m)],
                    checkpoints: Vec::new(),
                }))
            }
            LiveUpdate::Deleted {
                chat_id: Some(chat_id),
                msg_ids,
            } => {
                if msg_ids.is_empty() || !self.live_allows(chat_id, None) {
                    return Ok(None);
                }
                Ok(Some(Batch {
                    events: vec![delete_event(chat_id, msg_ids)],
                    checkpoints: Vec::new(),
                }))
            }
            LiveUpdate::Deleted {
                chat_id: None,
                msg_ids,
            } => {
                let mut by_chat: BTreeMap<i64, Vec<i32>> = BTreeMap::new();
                for msg_id in msg_ids {
                    let chats = match &self.index {
                        Some(index) => index
                            .chats_for_message(msg_id)
                            .await
                            .map_err(|e| SourceError::Fatal(e.to_string()))?,
                        None => Vec::new(),
                    };
                    if chats.is_empty() {
                        self.stats.unresolved_deletes += 1;
                        tracing::debug!(msg_id, "delete for a message not in the index");
                    }
                    for chat in chats {
                        by_chat.entry(chat).or_default().push(msg_id);
                    }
                }
                let events: Vec<Event> = by_chat
                    .into_iter()
                    .map(|(chat_id, ids)| delete_event(chat_id, ids))
                    .collect();
                Ok((!events.is_empty()).then(|| Batch {
                    events,
                    checkpoints: Vec::new(),
                }))
            }
        }
    }
}

/// A `message` event. History includes an edit date for every message that was
/// ever edited, but only an `edit` event may carry one, so it is dropped here:
/// a back-fill records the current text, and edits are recorded when seen live.
fn plain_message(message: crate::event::Message) -> Event {
    Event::Message(without_edit_date(message))
}

fn without_edit_date(mut message: crate::event::Message) -> crate::event::Message {
    message.edit_date = None;
    message
}

fn delete_event(chat_id: i64, msg_ids: Vec<i32>) -> Event {
    Event::Delete(Delete {
        v: SchemaVersion,
        chat_id,
        msg_ids,
        observed_at: Utc::now(),
    })
}

impl<A: TelegramApi> Source for ChatSource<A> {
    async fn next_batch(&mut self) -> Result<Option<Batch>, SourceError> {
        loop {
            let step = match self.phase {
                Phase::Init => {
                    self.init().await?;
                    None
                }
                Phase::Media => self.step_media().await?,
                Phase::Backfill => self.step_backfill().await?,
                Phase::Live => return self.step_live().await,
                Phase::Done => return Ok(None),
            };
            if step.is_some() {
                return Ok(step);
            }
        }
    }
}
