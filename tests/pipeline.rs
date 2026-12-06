//! Drives the pipeline against the real file sink with a scripted source.
//! No Telegram, no network: every event is synthetic.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::time::Duration;

use telegram_dl::backoff::{FixedJitter, Retrier, RetryPolicy};
use telegram_dl::event::Event;
use telegram_dl::pipeline::{Pipeline, PipelineError};
use telegram_dl::sink::{FileSink, Sink};
use telegram_dl::source::{Batch, Source, SourceError};
use telegram_dl::state::{ChatCheckpoint, CheckpointStore};
use telegram_dl::testing::{
    Crash, CrashingSink, ScriptedSource, Step, delete_event, edit_event, message_event,
};
use tokio::time::Instant;

const CHAT: i64 = 4242;

fn checkpoint_path(out: &Path) -> std::path::PathBuf {
    out.join("state/checkpoint.json")
}

fn batch(ids: std::ops::RangeInclusive<i32>) -> Batch {
    let events: Vec<Event> = ids
        .clone()
        .rev()
        .map(|id| message_event(CHAT, id))
        .collect();
    Batch {
        events,
        checkpoints: vec![(
            CHAT,
            ChatCheckpoint {
                oldest_msg_id: Some(*ids.start()),
                newest_msg_id: Some(*ids.end()),
                ..Default::default()
            },
        )],
    }
}

fn retrier() -> Retrier<FixedJitter> {
    Retrier::with_jitter(RetryPolicy::default(), FixedJitter(0.0))
}

/// Every event in every NDJSON file under `out`, in file order.
fn read_all(out: &Path) -> Vec<Event> {
    let mut files: Vec<_> = glob_ndjson(&out.join("chats"));
    files.sort();
    files
        .iter()
        .flat_map(|f| {
            fs::read_to_string(f)
                .unwrap()
                .lines()
                .map(String::from)
                .collect::<Vec<_>>()
        })
        .map(|line| Event::from_json_line(&line).unwrap())
        .collect()
}

fn glob_ndjson(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return found;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(glob_ndjson(&path));
        } else if path.extension().is_some_and(|e| e == "ndjson") {
            found.push(path);
        }
    }
    found
}

fn msg_ids(events: &[Event]) -> BTreeSet<i32> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::Message(m) => Some(m.msg_id),
            _ => None,
        })
        .collect()
}

async fn run_once<S: Source, K: Sink>(
    out: &Path,
    source: S,
    sink: K,
) -> Result<telegram_dl::pipeline::Summary, PipelineError> {
    let store = CheckpointStore::load(checkpoint_path(out)).unwrap();
    Pipeline::new(source, sink, store, retrier())
        .run(std::future::pending())
        .await
}

#[tokio::test]
async fn batches_reach_the_files_and_the_checkpoint_follows() {
    let dir = tempfile::tempdir().unwrap();
    let source = ScriptedSource::new([Step::Batch(batch(8..=10)), Step::Batch(batch(5..=7))]);
    let sink = FileSink::open(dir.path()).await.unwrap();
    let summary = run_once(dir.path(), source, sink).await.unwrap();

    assert_eq!(
        (summary.batches, summary.written, summary.duplicates),
        (2, 6, 0)
    );
    assert!(!summary.interrupted);
    assert_eq!(msg_ids(&read_all(dir.path())), (5..=10).collect());
    let store = CheckpointStore::load(checkpoint_path(dir.path())).unwrap();
    assert_eq!(store.get(CHAT).unwrap().oldest_msg_id, Some(5));
}

#[tokio::test(start_paused = true)]
async fn a_flood_wait_pauses_then_the_run_carries_on_without_loss() {
    let dir = tempfile::tempdir().unwrap();
    let source = ScriptedSource::new([
        Step::Batch(batch(8..=10)),
        Step::Error(SourceError::FloodWait { seconds: 30 }),
        Step::Batch(batch(5..=7)),
    ]);
    let sink = FileSink::open(dir.path()).await.unwrap();
    let start = Instant::now();
    let summary = run_once(dir.path(), source, sink).await.unwrap();

    assert!(
        start.elapsed() >= Duration::from_secs(30),
        "slept {:?}",
        start.elapsed()
    );
    assert_eq!(summary.batches, 2);
    assert_eq!(msg_ids(&read_all(dir.path())), (5..=10).collect());
}

#[tokio::test(start_paused = true)]
async fn transient_errors_are_retried() {
    let dir = tempfile::tempdir().unwrap();
    let t = || Step::Error(SourceError::Transient("connection reset".into()));
    let source = ScriptedSource::new([t(), t(), Step::Batch(batch(1..=3))]);
    let sink = FileSink::open(dir.path()).await.unwrap();
    run_once(dir.path(), source, sink).await.unwrap();
    assert_eq!(msg_ids(&read_all(dir.path())), (1..=3).collect());
}

#[tokio::test]
async fn a_fatal_error_stops_the_run_but_keeps_what_was_committed() {
    let dir = tempfile::tempdir().unwrap();
    let source = ScriptedSource::new([
        Step::Batch(batch(4..=6)),
        Step::Error(SourceError::Fatal("AUTH_KEY_UNREGISTERED".into())),
        Step::Batch(batch(1..=3)),
    ]);
    let sink = FileSink::open(dir.path()).await.unwrap();
    let err = run_once(dir.path(), source, sink).await.unwrap_err();
    assert!(
        matches!(err, PipelineError::Source(SourceError::Fatal(_))),
        "{err}"
    );

    assert_eq!(msg_ids(&read_all(dir.path())), (4..=6).collect());
    let store = CheckpointStore::load(checkpoint_path(dir.path())).unwrap();
    assert_eq!(store.get(CHAT).unwrap().oldest_msg_id, Some(4));
}

#[tokio::test]
async fn edits_and_deletes_are_separate_events_that_leave_the_original_alone() {
    let dir = tempfile::tempdir().unwrap();
    let live = Batch {
        events: vec![
            message_event(CHAT, 1),
            edit_event(CHAT, 1, 500),
            delete_event(CHAT, &[1]),
        ],
        checkpoints: vec![],
    };
    let source = ScriptedSource::new([Step::Batch(live)]);
    let sink = FileSink::open(dir.path()).await.unwrap();
    run_once(dir.path(), source, sink).await.unwrap();

    let events = read_all(dir.path());
    assert_eq!(
        events,
        vec![
            message_event(CHAT, 1),
            edit_event(CHAT, 1, 500),
            delete_event(CHAT, &[1])
        ]
    );
    // The original record is byte-for-byte what was first written.
    let Event::Message(m) = &events[0] else {
        panic!()
    };
    assert_eq!(m.text, "message 1");
}

#[tokio::test]
async fn a_crash_after_flush_before_the_checkpoint_replays_without_duplicates() {
    let dir = tempfile::tempdir().unwrap();
    let first = ScriptedSource::new([Step::Batch(batch(8..=10)), Step::Batch(batch(5..=7))]);
    let sink = CrashingSink::new(
        FileSink::open(dir.path()).await.unwrap(),
        Crash::AfterFlush { batch: 2 },
    );
    run_once(dir.path(), first, sink).await.unwrap_err();

    // The second batch is durable but the checkpoint stopped at the first.
    let store = CheckpointStore::load(checkpoint_path(dir.path())).unwrap();
    assert_eq!(store.get(CHAT).unwrap().oldest_msg_id, Some(8));

    // Restart: the source resumes from the checkpoint, so it re-sends the second batch.
    let second = ScriptedSource::new([Step::Batch(batch(5..=7)), Step::Batch(batch(1..=4))]);
    let sink = FileSink::open(dir.path()).await.unwrap();
    let summary = run_once(dir.path(), second, sink).await.unwrap();

    assert_eq!(summary.duplicates, 3, "the replayed batch is recognised");
    let events = read_all(dir.path());
    assert_eq!(events.len(), 10, "no duplicates on disk");
    assert_eq!(msg_ids(&events), (1..=10).collect());
}

#[tokio::test]
async fn a_crash_before_flush_loses_nothing() {
    for crash in [
        Crash::BeforeFlush { batch: 2 },
        Crash::DuringWrite { batch: 2 },
    ] {
        let dir = tempfile::tempdir().unwrap();
        let first = ScriptedSource::new([Step::Batch(batch(8..=10)), Step::Batch(batch(5..=7))]);
        let sink = CrashingSink::new(FileSink::open(dir.path()).await.unwrap(), crash);
        run_once(dir.path(), first, sink).await.unwrap_err();

        let store = CheckpointStore::load(checkpoint_path(dir.path())).unwrap();
        assert_eq!(store.get(CHAT).unwrap().oldest_msg_id, Some(8), "{crash:?}");

        let second = ScriptedSource::new([Step::Batch(batch(5..=7)), Step::Batch(batch(1..=4))]);
        let sink = FileSink::open(dir.path()).await.unwrap();
        run_once(dir.path(), second, sink).await.unwrap();

        let events = read_all(dir.path());
        assert_eq!(
            msg_ids(&events),
            (1..=10).collect(),
            "{crash:?}: nothing lost"
        );
        // At-least-once: batch two may appear twice (it was written but never recorded).
        assert!(
            events.len() >= 10 && events.len() <= 13,
            "{crash:?}: {}",
            events.len()
        );
    }
}

#[tokio::test]
async fn a_failed_flush_does_not_advance_the_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let source = ScriptedSource::new([Step::Batch(batch(1..=3))]);
    let sink = CrashingSink::new(
        FileSink::open(dir.path()).await.unwrap(),
        Crash::BeforeFlush { batch: 1 },
    );
    run_once(dir.path(), source, sink).await.unwrap_err();
    assert!(!checkpoint_path(dir.path()).exists());
}

struct NeverReady;

impl Source for NeverReady {
    async fn next_batch(&mut self) -> Result<Option<Batch>, SourceError> {
        std::future::pending().await
    }
}

#[tokio::test]
async fn shutdown_interrupts_a_source_that_is_waiting_for_live_updates() {
    let dir = tempfile::tempdir().unwrap();
    let sink = FileSink::open(dir.path()).await.unwrap();
    let store = CheckpointStore::load(checkpoint_path(dir.path())).unwrap();
    let mut pipeline = Pipeline::new(NeverReady, sink, store, retrier());
    let summary = pipeline
        .run(tokio::time::sleep(Duration::from_millis(20)))
        .await
        .unwrap();
    assert!(summary.interrupted);
    assert_eq!(summary.batches, 0);
}
