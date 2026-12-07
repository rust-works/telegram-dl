//! Back-fill, resume and live-follow, driven through the real pipeline and file
//! sink against an in-memory fake of Telegram. No network, no real data.

mod common;

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use common::{checkpoint_path, count_messages, msg_ids_in, read_all, retrier};
use telegram_dl::event::{AttachmentStatus, Event};
use telegram_dl::pipeline::{Pipeline, Summary};
use telegram_dl::progress::{ProgressSink, Snapshot, State, Tracker};
use telegram_dl::sink::FileSink;
use telegram_dl::source::{ChatFilter, ChatSource, LiveUpdate, Mode, SourceError};
use telegram_dl::state::CheckpointStore;
use telegram_dl::testing::{Crash, CrashingSink, FakeApi, attachment, edit_event, message};
use tokio::time::Instant;

const CHAT: i64 = 4242;
const OTHER: i64 = 777;
/// A channel id, which Telegram reports deletes for with the chat id attached.
const CHANNEL: i64 = -1_001_234_567_890;

fn range(n: i32) -> BTreeSet<i32> {
    (1..=n).collect()
}

fn source(
    api: FakeApi,
    out: &Path,
    mode: Mode,
    index: telegram_dl::index::Index,
) -> ChatSource<FakeApi> {
    let store = CheckpointStore::load(checkpoint_path(out)).unwrap();
    ChatSource::new(api, mode, store.snapshot())
        .with_index(index)
        .with_batch_size(100)
}

async fn backfill(out: &Path, api: FakeApi) -> (Summary, ChatSource<FakeApi>) {
    let sink = FileSink::open(out).await.unwrap();
    let source = source(api, out, Mode::Backfill, sink.index().clone());
    let store = CheckpointStore::load(checkpoint_path(out)).unwrap();
    let mut pipeline = Pipeline::new(source, sink, store, retrier());
    let summary = pipeline.run(std::future::pending()).await.unwrap();
    (summary, pipeline.source)
}

fn checkpoint(out: &Path, chat: i64) -> telegram_dl::state::ChatCheckpoint {
    CheckpointStore::load(checkpoint_path(out))
        .unwrap()
        .get(chat)
        .cloned()
        .unwrap_or_else(|| panic!("no checkpoint for {chat}"))
}

#[tokio::test]
async fn a_fresh_run_pulls_the_complete_history_in_batches() {
    let dir = tempfile::tempdir().unwrap();
    let api = FakeApi::default().with_chat(CHAT, "Friends", 250);
    let (summary, source) = backfill(dir.path(), api).await;

    assert_eq!(summary.written, 250);
    assert_eq!(msg_ids_in(&read_all(dir.path()), CHAT), range(250));
    let cp = checkpoint(dir.path(), CHAT);
    assert_eq!((cp.oldest_msg_id, cp.newest_msg_id), (Some(1), Some(250)));
    assert!(cp.backfill_complete);
    assert!(cp.catch_up.is_none());
    // Three full pages walking down, then the empty one that proves the end.
    assert_eq!(
        source.api().history_calls,
        [(CHAT, 0), (CHAT, 151), (CHAT, 51), (CHAT, 1)]
    );
}

#[tokio::test]
async fn a_second_run_with_nothing_new_writes_nothing_and_asks_once() {
    let dir = tempfile::tempdir().unwrap();
    backfill(
        dir.path(),
        FakeApi::default().with_chat(CHAT, "Friends", 30),
    )
    .await;
    let before = read_all(dir.path());

    let (summary, source) = backfill(
        dir.path(),
        FakeApi::default().with_chat(CHAT, "Friends", 30),
    )
    .await;
    assert_eq!((summary.batches, summary.written), (0, 0));
    assert_eq!(read_all(dir.path()), before);
    assert_eq!(source.api().history_calls, [(CHAT, 0)]);
}

#[tokio::test]
async fn an_empty_chat_is_marked_complete() {
    let dir = tempfile::tempdir().unwrap();
    let (summary, _) = backfill(dir.path(), FakeApi::default().with_chat(CHAT, "Quiet", 0)).await;
    assert_eq!(summary.written, 0);
    let cp = checkpoint(dir.path(), CHAT);
    assert!(cp.backfill_complete);
    assert_eq!(cp.newest_msg_id, None);
}

/// Kill the run at every batch and at every point inside it, restart, and
/// check the archive ends up complete. After a flush the replay is exact.
#[tokio::test]
async fn a_kill_at_any_point_resumes_without_loss() {
    let crashes = (1..=4).flat_map(|batch| {
        [
            Crash::DuringWrite { batch },
            Crash::BeforeFlush { batch },
            Crash::AfterFlush { batch },
        ]
    });
    for crash in crashes {
        let dir = tempfile::tempdir().unwrap();
        let first = FileSink::open(dir.path()).await.unwrap();
        let index = first.index().clone();
        let source1 = source(
            FakeApi::default().with_chat(CHAT, "Friends", 250),
            dir.path(),
            Mode::Backfill,
            index,
        );
        let store = CheckpointStore::load(checkpoint_path(dir.path())).unwrap();
        let mut doomed = Pipeline::new(source1, CrashingSink::new(first, crash), store, retrier());
        let outcome = doomed.run(std::future::pending()).await;
        drop(doomed);
        // The fourth batch is the empty "end of history" one; its checkpoint still counts.
        assert!(outcome.is_err(), "{crash:?} should have killed the run");

        let (_, resumed) = backfill(
            dir.path(),
            FakeApi::default().with_chat(CHAT, "Friends", 250),
        )
        .await;

        let events = read_all(dir.path());
        assert_eq!(
            msg_ids_in(&events, CHAT),
            range(250),
            "{crash:?}: lost messages"
        );
        let cp = checkpoint(dir.path(), CHAT);
        assert!(
            cp.backfill_complete && cp.oldest_msg_id == Some(1),
            "{crash:?}: {cp:?}"
        );

        let duplicates = events.len() - 250;
        match crash {
            Crash::AfterFlush { .. } => assert_eq!(duplicates, 0, "{crash:?}: replay is exact"),
            _ => assert!(
                duplicates <= 100,
                "{crash:?}: at most one batch repeats ({duplicates})"
            ),
        }
        // Resuming never re-walks history that is already covered: the only
        // extra request is the one catch-up check from the top.
        let calls = resumed.api().history_calls.len();
        assert!(calls <= 5, "{crash:?}: {calls} requests on resume");
    }
}

#[tokio::test]
async fn messages_that_arrived_while_offline_are_caught_up() {
    let dir = tempfile::tempdir().unwrap();
    backfill(dir.path(), FakeApi::default().with_chat(CHAT, "Friends", 5)).await;

    let mut api = FakeApi::default().with_chat(CHAT, "Friends", 5);
    for id in 6..=8 {
        api.post(CHAT, id);
    }
    let (summary, source) = backfill(dir.path(), api).await;

    assert_eq!(summary.written, 3, "only the new messages are written");
    let events = read_all(dir.path());
    assert_eq!(msg_ids_in(&events, CHAT), range(8));
    assert_eq!(events.len(), 8);
    assert_eq!(checkpoint(dir.path(), CHAT).newest_msg_id, Some(8));
    assert_eq!(source.api().history_calls, [(CHAT, 0)]);
}

#[tokio::test]
async fn a_kill_in_the_middle_of_a_catch_up_leaves_no_hole() {
    let dir = tempfile::tempdir().unwrap();
    backfill(dir.path(), FakeApi::default().with_chat(CHAT, "Friends", 5)).await;

    // 245 messages arrive while offline; the catch-up needs three pages.
    let world = || FakeApi::default().with_chat(CHAT, "Friends", 250);
    let first = FileSink::open(dir.path()).await.unwrap();
    let index = first.index().clone();
    let src = source(world(), dir.path(), Mode::Backfill, index);
    let store = CheckpointStore::load(checkpoint_path(dir.path())).unwrap();
    let mut doomed = Pipeline::new(
        src,
        CrashingSink::new(first, Crash::AfterFlush { batch: 2 }),
        store,
        retrier(),
    );
    doomed.run(std::future::pending()).await.unwrap_err();
    drop(doomed);

    // The first catch-up page was checkpointed; the second was written but not.
    let mid = checkpoint(dir.path(), CHAT);
    assert_eq!(
        mid.newest_msg_id,
        Some(5),
        "the covered span has not moved yet"
    );
    assert_eq!(mid.catch_up.map(|c| (c.top, c.cursor)), Some((250, 151)));

    backfill(dir.path(), world()).await;
    let events = read_all(dir.path());
    assert_eq!(msg_ids_in(&events, CHAT), range(250));
    assert_eq!(events.len(), 250, "no duplicates");
    let cp = checkpoint(dir.path(), CHAT);
    assert_eq!((cp.newest_msg_id, cp.catch_up), (Some(250), None));
}

#[tokio::test]
async fn new_messages_during_an_unfinished_backfill_are_caught_up_before_going_older() {
    let dir = tempfile::tempdir().unwrap();
    let world = || FakeApi::default().with_chat(CHAT, "Friends", 250);
    let first = FileSink::open(dir.path()).await.unwrap();
    let index = first.index().clone();
    let src = source(world(), dir.path(), Mode::Backfill, index);
    let store = CheckpointStore::load(checkpoint_path(dir.path())).unwrap();
    let mut doomed = Pipeline::new(
        src,
        CrashingSink::new(first, Crash::AfterFlush { batch: 2 }),
        store,
        retrier(),
    );
    doomed.run(std::future::pending()).await.unwrap_err();
    drop(doomed);

    let mut api = world();
    for id in 251..=260 {
        api.post(CHAT, id);
    }
    backfill(dir.path(), api).await;
    let events = read_all(dir.path());
    assert_eq!(msg_ids_in(&events, CHAT), range(260));
    assert_eq!(events.len(), 260);
}

#[tokio::test(start_paused = true)]
async fn a_flood_wait_mid_backfill_is_slept_through_and_nothing_is_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let mut api = FakeApi::default().with_chat(CHAT, "Friends", 250);
    api.history_failures
        .insert(2, SourceError::FloodWait { seconds: 45 });
    let start = Instant::now();
    let (summary, source) = backfill(dir.path(), api).await;

    assert!(start.elapsed() >= Duration::from_secs(45));
    assert_eq!(summary.written, 250);
    assert_eq!(msg_ids_in(&read_all(dir.path()), CHAT), range(250));
    // The failed request is repeated for the same page, not skipped.
    assert_eq!(
        &source.api().history_calls[1..3],
        [(CHAT, 151), (CHAT, 151)]
    );
}

#[tokio::test]
async fn only_selected_chats_are_fetched() {
    let dir = tempfile::tempdir().unwrap();
    let api = FakeApi::default()
        .with_chat(CHAT, "Friends", 3)
        .with_chat(OTHER, "Work", 3);
    let sink = FileSink::open(dir.path()).await.unwrap();
    let store = CheckpointStore::load(checkpoint_path(dir.path())).unwrap();
    let src = ChatSource::new(api, Mode::Backfill, store.snapshot())
        .with_filter(ChatFilter::new(&["work"], &[]));
    let mut pipeline = Pipeline::new(src, sink, store, retrier());
    pipeline.run(std::future::pending()).await.unwrap();

    let events = read_all(dir.path());
    assert_eq!(msg_ids_in(&events, OTHER), range(3));
    assert!(msg_ids_in(&events, CHAT).is_empty());
    assert!(
        pipeline
            .source
            .api()
            .history_calls
            .iter()
            .all(|(c, _)| *c == OTHER)
    );
}

/// Runs in follow mode until the scripted updates are used up.
async fn follow(
    out: &Path,
    api: FakeApi,
) -> (
    Pipeline<ChatSource<FakeApi>, FileSink, telegram_dl::backoff::FixedJitter>,
    Summary,
) {
    let sink = FileSink::open(out).await.unwrap();
    let src = source(api, out, Mode::Follow, sink.index().clone());
    let store = CheckpointStore::load(checkpoint_path(out)).unwrap();
    let mut pipeline = Pipeline::new(src, sink, store, retrier());
    let summary = pipeline
        .run(tokio::time::sleep(Duration::from_secs(5)))
        .await
        .unwrap();
    assert!(summary.interrupted, "follow mode only ends on shutdown");
    (pipeline, summary)
}

fn edit_of(chat: i64, msg_id: i32, secs: i64) -> telegram_dl::event::Message {
    match edit_event(chat, msg_id, secs) {
        Event::Edit(m) => m,
        _ => unreachable!(),
    }
}

#[tokio::test(start_paused = true)]
async fn follow_mode_backfills_then_records_new_messages_edits_and_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let api = FakeApi::default()
        .with_chat(CHAT, "Friends", 5)
        .with_updates([
            LiveUpdate::New(message(CHAT, 6)),
            LiveUpdate::Edited(edit_of(CHAT, 2, 900)),
            // A channel delete carries its chat id.
            LiveUpdate::Deleted {
                chat_id: Some(CHANNEL),
                msg_ids: vec![11, 12],
            },
            // A private-chat delete does not: it is resolved through the index.
            LiveUpdate::Deleted {
                chat_id: None,
                msg_ids: vec![3],
            },
        ]);
    let (pipeline, _) = follow(dir.path(), api).await;

    let events = read_all(dir.path());
    assert_eq!(msg_ids_in(&events, CHAT), range(6));
    let edits: Vec<_> = events
        .iter()
        .filter(|e| matches!(e, Event::Edit(m) if m.chat_id == CHAT && m.msg_id == 2))
        .collect();
    assert_eq!(edits.len(), 1);
    let deletes: Vec<(i64, Vec<i32>)> = events
        .iter()
        .filter_map(|e| match e {
            Event::Delete(d) => Some((d.chat_id, d.msg_ids.clone())),
            _ => None,
        })
        .collect();
    assert!(deletes.contains(&(CHANNEL, vec![11, 12])), "{deletes:?}");
    assert!(deletes.contains(&(CHAT, vec![3])), "{deletes:?}");
    // The edit and the delete did not touch the original message record.
    assert_eq!(count_messages(&events, CHAT, 2), 1);
    assert_eq!(count_messages(&events, CHAT, 3), 1);

    assert_eq!(checkpoint(dir.path(), CHAT).newest_msg_id, Some(6));
    assert_eq!(
        pipeline.source.api().commits,
        4,
        "one commit per live batch"
    );
}

#[tokio::test(start_paused = true)]
async fn live_updates_that_do_not_belong_are_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let mut no_date = edit_of(CHAT, 1, 5);
    no_date.edit_date = None; // e.g. a poll result changing, not an edit
    let api = FakeApi::default()
        .with_chat(CHAT, "Friends", 2)
        .with_updates([
            LiveUpdate::Edited(no_date),
            LiveUpdate::Deleted {
                chat_id: None,
                msg_ids: vec![99], // never seen
            },
            LiveUpdate::New(message(5555, 1)), // excluded chat
            LiveUpdate::New(message(CHAT, 3)),
        ]);
    let sink = FileSink::open(dir.path()).await.unwrap();
    let store = CheckpointStore::load(checkpoint_path(dir.path())).unwrap();
    let src = ChatSource::new(api, Mode::Follow, store.snapshot())
        .with_index(sink.index().clone())
        .with_filter(ChatFilter::new::<&str>(&[], &["5555"]));
    let mut pipeline = Pipeline::new(src, sink, store, retrier());
    pipeline
        .run(tokio::time::sleep(Duration::from_secs(5)))
        .await
        .unwrap();

    let events = read_all(dir.path());
    assert_eq!(
        events.len(),
        3,
        "two backfilled messages and one live message: {events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::Edit(_) | Event::Delete(_)))
    );
    assert_eq!(pipeline.source.stats().unresolved_deletes, 1);
}

#[tokio::test(start_paused = true)]
async fn a_replayed_live_update_is_not_written_twice() {
    let dir = tempfile::tempdir().unwrap();
    let api = FakeApi::default()
        .with_chat(CHAT, "Friends", 1)
        .with_updates([
            LiveUpdate::New(message(CHAT, 2)),
            LiveUpdate::New(message(CHAT, 2)),
            LiveUpdate::Edited(edit_of(CHAT, 2, 50)),
            LiveUpdate::Edited(edit_of(CHAT, 2, 50)),
            LiveUpdate::Edited(edit_of(CHAT, 2, 51)),
        ]);
    follow(dir.path(), api).await;
    let events = read_all(dir.path());
    assert_eq!(count_messages(&events, CHAT, 2), 1);
    let edits = events
        .iter()
        .filter(|e| matches!(e, Event::Edit(_)))
        .count();
    assert_eq!(edits, 2, "two distinct edit dates");
}

#[tokio::test(start_paused = true)]
async fn follow_mode_catches_up_on_what_arrived_during_the_backfill() {
    let dir = tempfile::tempdir().unwrap();
    let mut api = FakeApi::default().with_chat(CHAT, "Friends", 5);
    // Message 6 is sent while the first pass is working through history.
    api.post_after_call.insert(2, vec![(CHAT, 6)]);
    let (_, _) = follow(dir.path(), api).await;
    let events = read_all(dir.path());
    assert_eq!(msg_ids_in(&events, CHAT), range(6));
    assert_eq!(events.len(), 6);
    assert_eq!(checkpoint(dir.path(), CHAT).newest_msg_id, Some(6));
}

fn world_with_failed_attachment() -> FakeApi {
    let mut api = FakeApi::default().with_chat(CHAT, "Friends", 3);
    let msg = api.history.get_mut(&CHAT).unwrap().get_mut(&2).unwrap();
    msg.attachments = vec![attachment(AttachmentStatus::Failed)];
    api
}

#[tokio::test]
async fn a_failed_download_is_retried_on_the_next_run_and_recorded_as_a_media_event() {
    let dir = tempfile::tempdir().unwrap();
    backfill(dir.path(), world_with_failed_attachment()).await;
    let sink = FileSink::open(dir.path()).await.unwrap();
    assert_eq!(sink.index().pending_media().await.unwrap(), vec![(CHAT, 2)]);
    drop(sink);

    // Second run: the download works now.
    let mut api = world_with_failed_attachment();
    let mut fixed = message(CHAT, 2);
    fixed.attachments = vec![attachment(AttachmentStatus::Downloaded)];
    api.refetch_overrides.insert((CHAT, 2), fixed);
    let (_, second) = backfill(dir.path(), api).await;
    assert_eq!(second.api().messages_calls, 1);

    let events = read_all(dir.path());
    let media: Vec<_> = events
        .iter()
        .filter(|e| matches!(e, Event::Media(_)))
        .collect();
    assert_eq!(media.len(), 1);
    let Event::Media(update) = media[0] else {
        unreachable!()
    };
    assert_eq!((update.chat_id, update.msg_id), (CHAT, 2));
    assert_eq!(update.attachments[0].status, AttachmentStatus::Downloaded);
    // The original message record still says it failed: history is not rewritten.
    let original = events
        .iter()
        .find_map(|e| match e {
            Event::Message(m) if m.msg_id == 2 => Some(m),
            _ => None,
        })
        .unwrap();
    assert_eq!(original.attachments[0].status, AttachmentStatus::Failed);

    let sink = FileSink::open(dir.path()).await.unwrap();
    assert!(sink.index().pending_media().await.unwrap().is_empty());
    drop(sink);

    // Third run has nothing left to retry.
    let (_, third) = backfill(dir.path(), world_with_failed_attachment()).await;
    assert_eq!(third.api().messages_calls, 0);
}

#[tokio::test]
async fn a_download_that_keeps_failing_stays_pending_without_new_events() {
    let dir = tempfile::tempdir().unwrap();
    backfill(dir.path(), world_with_failed_attachment()).await;
    let before = read_all(dir.path()).len();

    // The refetch still reports a failure.
    let mut api = world_with_failed_attachment();
    let mut still_bad = message(CHAT, 2);
    still_bad.attachments = vec![attachment(AttachmentStatus::Failed)];
    api.refetch_overrides.insert((CHAT, 2), still_bad);
    backfill(dir.path(), api).await;

    assert_eq!(read_all(dir.path()).len(), before);
    let sink = FileSink::open(dir.path()).await.unwrap();
    assert_eq!(sink.index().pending_media().await.unwrap(), vec![(CHAT, 2)]);
}

#[tokio::test]
async fn a_chat_that_cannot_be_read_is_skipped_and_the_others_still_complete() {
    let dir = tempfile::tempdir().unwrap();
    let mut api = FakeApi::default()
        .with_chat(CHAT, "Kicked out", 5)
        .with_chat(OTHER, "Fine", 5);
    api.history_failures
        .insert(1, SourceError::ChatUnavailable("CHANNEL_PRIVATE".into()));
    let (summary, source) = backfill(dir.path(), api).await;

    assert_eq!(summary.written, 5);
    let events = read_all(dir.path());
    assert!(msg_ids_in(&events, CHAT).is_empty());
    assert_eq!(msg_ids_in(&events, OTHER), range(5));
    assert_eq!(source.stats().skipped_chats, 1);
    // No checkpoint is invented for the skipped chat, so a later run tries it again.
    assert!(
        CheckpointStore::load(checkpoint_path(dir.path()))
            .unwrap()
            .get(CHAT)
            .is_none()
    );
}

#[tokio::test]
async fn history_that_includes_previously_edited_messages_is_written_as_plain_messages() {
    // Real history carries an edit date on every message that was ever edited. A
    // `message` event must not (only an `edit` does), and the sink rejects it otherwise.
    let dir = tempfile::tempdir().unwrap();
    let mut api = FakeApi::default().with_chat(CHAT, "Friends", 3);
    api.history
        .get_mut(&CHAT)
        .unwrap()
        .get_mut(&2)
        .unwrap()
        .edit_date = Some(telegram_dl::testing::ts(777));
    let (summary, _) = backfill(dir.path(), api).await;

    assert_eq!(summary.written, 3);
    let events = read_all(dir.path());
    assert_eq!(msg_ids_in(&events, CHAT), range(3));
    assert!(
        events
            .iter()
            .all(|e| matches!(e, Event::Message(m) if m.edit_date.is_none()))
    );
}

#[tokio::test(start_paused = true)]
async fn a_live_new_message_carrying_an_edit_date_is_still_a_plain_message() {
    let dir = tempfile::tempdir().unwrap();
    let mut live = message(CHAT, 2);
    live.edit_date = Some(telegram_dl::testing::ts(5));
    let api = FakeApi::default()
        .with_chat(CHAT, "Friends", 1)
        .with_updates([LiveUpdate::New(live)]);
    follow(dir.path(), api).await;
    assert_eq!(msg_ids_in(&read_all(dir.path()), CHAT), range(2));
}

#[tokio::test]
async fn retrying_a_failed_download_in_a_chat_that_became_unreadable_does_not_abort_the_run() {
    let dir = tempfile::tempdir().unwrap();
    backfill(dir.path(), world_with_failed_attachment()).await;

    // The chat with the failed download is no longer readable; another chat is fine.
    let mut api = world_with_failed_attachment().with_chat(OTHER, "Fine", 3);
    api.messages_failures
        .insert(1, SourceError::ChatUnavailable("CHANNEL_PRIVATE".into()));
    let (summary, source) = backfill(dir.path(), api).await;

    assert_eq!(summary.written, 3, "the other chat is still archived");
    assert_eq!(source.stats().skipped_chats, 1);
    // It stays pending, to be tried again if access returns.
    let sink = FileSink::open(dir.path()).await.unwrap();
    assert_eq!(sink.index().pending_media().await.unwrap(), vec![(CHAT, 2)]);
}

/// A back-fill that reports progress, as `backfill --progress` runs it.
async fn tracked_backfill(out: &Path, api: FakeApi) -> (Snapshot, ChatSource<FakeApi>) {
    let tracker = Tracker::default();
    let sink = FileSink::open(out).await.unwrap();
    let index = sink.index().clone();
    let source = source(api, out, Mode::Backfill, index.clone()).with_progress(tracker.clone());
    let sink = ProgressSink::new(sink, index, Some(tracker.clone()));
    let store = CheckpointStore::load(checkpoint_path(out)).unwrap();
    let mut pipeline = Pipeline::new(source, sink, store, retrier());
    pipeline.run(std::future::pending()).await.unwrap();
    (tracker.snapshot(), pipeline.source)
}

/// `(chat, total, archived, state)` for each chat of a snapshot.
fn rows(snapshot: &Snapshot) -> Vec<(i64, Option<u64>, u64, State)> {
    snapshot
        .chats
        .iter()
        .map(|c| (c.id, c.total, c.archived, c.state))
        .collect()
}

#[tokio::test]
async fn progress_ends_with_every_chat_counted_and_done() {
    let dir = tempfile::tempdir().unwrap();
    let api = FakeApi::default()
        .with_chat(CHAT, "Friends", 250)
        .with_chat(OTHER, "Work", 3);
    let (snapshot, source) = tracked_backfill(dir.path(), api).await;

    assert!(snapshot.finished);
    assert_eq!(
        rows(&snapshot),
        [
            (CHAT, Some(250), 250, State::Done),
            (OTHER, Some(3), 3, State::Done),
        ]
    );
    assert_eq!(snapshot.chats[0].title.as_deref(), Some("Friends"));
    // One extra request per chat, and no more.
    assert_eq!(source.api().count_calls, [CHAT, OTHER]);
}

#[tokio::test]
async fn nothing_is_counted_unless_progress_is_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    let api = FakeApi::default().with_chat(CHAT, "Friends", 30);
    let (_, source) = backfill(dir.path(), api).await;
    assert!(source.api().count_calls.is_empty());
}

#[tokio::test]
async fn progress_starts_from_what_is_already_archived() {
    let dir = tempfile::tempdir().unwrap();
    backfill(
        dir.path(),
        FakeApi::default().with_chat(CHAT, "Friends", 30),
    )
    .await;
    // Nothing new: no batch is written, yet the archive is still reported.
    let api = FakeApi::default().with_chat(CHAT, "Friends", 30);
    let (snapshot, _) = tracked_backfill(dir.path(), api).await;
    assert_eq!(rows(&snapshot), [(CHAT, Some(30), 30, State::Done)]);
}

#[tokio::test(start_paused = true)]
async fn a_flood_wait_while_counting_is_waited_out() {
    let dir = tempfile::tempdir().unwrap();
    let mut api = FakeApi::default().with_chat(CHAT, "Friends", 30);
    api.count_failures
        .insert(1, SourceError::FloodWait { seconds: 40 });
    let started = Instant::now();
    let (snapshot, source) = tracked_backfill(dir.path(), api).await;

    assert!(started.elapsed() >= Duration::from_secs(40));
    assert_eq!(source.api().count_calls, [CHAT, CHAT]);
    assert_eq!(rows(&snapshot), [(CHAT, Some(30), 30, State::Done)]);
    assert_eq!(msg_ids_in(&read_all(dir.path()), CHAT), range(30));
}

#[tokio::test]
async fn a_count_that_fails_costs_only_the_percentage() {
    let dir = tempfile::tempdir().unwrap();
    let mut api = FakeApi::default().with_chat(CHAT, "Friends", 30);
    api.count_failures
        .insert(1, SourceError::Fatal("no".into()));
    let (snapshot, _) = tracked_backfill(dir.path(), api).await;
    assert_eq!(rows(&snapshot), [(CHAT, None, 30, State::Done)]);
}

#[tokio::test]
async fn an_unreadable_chat_shows_as_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let mut api = FakeApi::default()
        .with_chat(CHAT, "Friends", 30)
        .with_chat(OTHER, "Work", 3);
    api.history_failures
        .insert(1, SourceError::ChatUnavailable("kicked".into()));
    let (snapshot, _) = tracked_backfill(dir.path(), api).await;
    let states: Vec<State> = snapshot.chats.iter().map(|c| c.state).collect();
    assert_eq!(states, [State::Skipped, State::Done]);
}
