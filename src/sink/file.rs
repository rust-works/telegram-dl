//! The local file sink.
//!
//! ```text
//! <out>/
//!   chats/<chat_id>/
//!     events-YYYY-MM-DD.ndjson   one event per line, daily files by UTC date
//!     chat.json                  id, title, type, first/last seen
//!   media/<chat_id>/...          written by the source
//!   by-name/                     links named by chat title, see `links`
//!   state/
//!     checkpoint.json
//!     index.sqlite
//! ```
//!
//! `write` appends; `flush` fsyncs everything written since the last flush and
//! only then records the events in the index. A crash between the two can
//! therefore replay events that are already in a file (at-least-once), but can
//! never lose one, and an event the index knows about is always on disk.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{Sink, SinkError, WriteReport, links};
use crate::event::{DedupeKey, Event};
use crate::index::{Index, IndexError};

impl From<IndexError> for SinkError {
    fn from(e: IndexError) -> Self {
        SinkError::Index(e.to_string())
    }
}

/// Where the state files live under an output directory.
pub fn state_dir(out: &Path) -> PathBuf {
    out.join("state")
}

/// What `chat.json` records about a chat.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatInfo {
    pub id: i64,
    pub title: Option<String>,
    /// `user`, `group` or `channel`, inferred from the dialog id.
    #[serde(rename = "type")]
    pub kind: String,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
}

/// Classify a Bot API dialog id.
pub fn chat_kind(chat_id: i64) -> &'static str {
    if chat_id > 0 {
        "user"
    } else if chat_id <= -1_000_000_000_000 {
        "channel"
    } else {
        "group"
    }
}

pub struct FileSink {
    out: PathBuf,
    index: Index,
    /// Files appended to since the last flush.
    open: BTreeMap<PathBuf, File>,
    /// Events written since the last flush, recorded in the index on flush.
    unflushed: Vec<Event>,
    unflushed_keys: HashSet<DedupeKey>,
    /// Chat metadata touched since the last flush.
    touched: HashMap<i64, ChatInfo>,
}

impl FileSink {
    /// Open (creating if needed) the sink rooted at `out`.
    pub async fn open(out: impl Into<PathBuf>) -> Result<Self, SinkError> {
        let out = out.into();
        fs::create_dir_all(state_dir(&out))?;
        let index = Index::open(state_dir(&out).join("index.sqlite")).await?;
        // Covers chats archived earlier that may get nothing new this run.
        links::link_all(&out);
        Ok(Self::with_index(out, index))
    }

    /// Use an already open index, which is shared with the rest of the program.
    pub fn with_index(out: PathBuf, index: Index) -> Self {
        Self {
            out,
            index,
            open: BTreeMap::new(),
            unflushed: Vec::new(),
            unflushed_keys: HashSet::new(),
            touched: HashMap::new(),
        }
    }

    pub fn index(&self) -> &Index {
        &self.index
    }

    pub fn out_dir(&self) -> &Path {
        &self.out
    }

    pub fn chat_dir(&self, chat_id: i64) -> PathBuf {
        self.out.join("chats").join(chat_id.to_string())
    }

    pub fn events_path(&self, chat_id: i64, date: chrono::NaiveDate) -> PathBuf {
        self.chat_dir(chat_id)
            .join(format!("events-{}.ndjson", date.format("%Y-%m-%d")))
    }

    fn file_for(&mut self, path: PathBuf) -> Result<&mut File, SinkError> {
        if !self.open.contains_key(&path) {
            if let Some(dir) = path.parent() {
                fs::create_dir_all(dir)?;
            }
            let mut file = OpenOptions::new()
                .create(true)
                .read(true)
                .append(true)
                .open(&path)?;
            repair_torn_tail(&mut file)?;
            self.open.insert(path.clone(), file);
        }
        Ok(self.open.get_mut(&path).expect("just inserted"))
    }

    fn note_chat(&mut self, event: &Event) {
        let chat_id = event.chat_id();
        let seen_at = event.observed_at();
        let title = match event {
            Event::Message(m) | Event::Edit(m) => m.chat_title.clone(),
            _ => None,
        };
        self.touched
            .entry(chat_id)
            .and_modify(|info| {
                info.first_seen = info.first_seen.min(seen_at);
                info.last_seen = info.last_seen.max(seen_at);
                if title.is_some() {
                    info.title = title.clone();
                }
            })
            .or_insert(ChatInfo {
                id: chat_id,
                title,
                kind: chat_kind(chat_id).to_string(),
                first_seen: seen_at,
                last_seen: seen_at,
            });
    }

    fn write_chat_json(&self, touched: &ChatInfo) -> Result<ChatInfo, SinkError> {
        let path = self.chat_dir(touched.id).join("chat.json");
        let mut info = touched.clone();
        if let Ok(text) = fs::read_to_string(&path)
            && let Ok(old) = serde_json::from_str::<ChatInfo>(&text)
        {
            info.first_seen = info.first_seen.min(old.first_seen);
            info.last_seen = info.last_seen.max(old.last_seen);
            if info.title.is_none() {
                info.title = old.title;
            }
        }
        let tmp = path.with_extension("json.tmp");
        {
            let mut file = File::create(&tmp)?;
            file.write_all(&serde_json::to_vec_pretty(&info)?)?;
            file.write_all(b"\n")?;
            file.sync_all()?;
        }
        fs::rename(&tmp, &path)?;
        Ok(info)
    }
}

/// A crash can leave the last line without its newline. Appending after it
/// would glue the next record onto the fragment, so cut the file back to the
/// last complete line. The fragment was never recorded in the index, so the
/// event it belonged to is replayed.
fn repair_torn_tail(file: &mut File) -> io::Result<()> {
    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(());
    }
    file.seek(SeekFrom::Start(len - 1))?;
    let mut last = [0u8; 1];
    file.read_exact(&mut last)?;
    if last[0] == b'\n' {
        return Ok(());
    }
    // Scan backwards for the previous newline.
    let mut pos = len;
    let mut buf = [0u8; 8192];
    let keep = loop {
        if pos == 0 {
            break 0;
        }
        let start = pos.saturating_sub(buf.len() as u64);
        let chunk = &mut buf[..(pos - start) as usize];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(chunk)?;
        if let Some(i) = chunk.iter().rposition(|&b| b == b'\n') {
            break start + i as u64 + 1;
        }
        pos = start;
    };
    file.set_len(keep)?;
    file.sync_all()?;
    Ok(())
}

impl Sink for FileSink {
    async fn write(&mut self, batch: &[Event]) -> Result<WriteReport, SinkError> {
        for event in batch {
            event.validate()?;
        }
        // Drop what is stored, then what was written earlier in this flush window.
        let mut fresh = Vec::with_capacity(batch.len());
        for event in self.index.filter_new(batch).await? {
            let keys = event.dedupe_keys();
            let event = match &event {
                Event::Delete(d) => {
                    let msg_ids: Vec<i32> = keys
                        .iter()
                        .filter(|k| !self.unflushed_keys.contains(k))
                        .map(|k| k.msg_id)
                        .collect();
                    if msg_ids.is_empty() {
                        continue;
                    }
                    let mut narrowed = d.clone();
                    narrowed.msg_ids = msg_ids;
                    Event::Delete(narrowed)
                }
                _ if keys.iter().all(|k| self.unflushed_keys.contains(k)) => continue,
                _ => event,
            };
            self.unflushed_keys.extend(event.dedupe_keys());
            fresh.push(event);
        }

        let mut by_file: BTreeMap<PathBuf, Vec<u8>> = BTreeMap::new();
        for event in &fresh {
            let path = self.events_path(event.chat_id(), event.partition_date());
            let buf = by_file.entry(path).or_default();
            buf.extend_from_slice(event.to_json_line()?.as_bytes());
            buf.push(b'\n');
        }
        for (path, bytes) in by_file {
            self.file_for(path)?.write_all(&bytes)?;
        }
        for event in &fresh {
            self.note_chat(event);
        }

        let report = WriteReport {
            written: fresh.len(),
            duplicates: batch.len() - fresh.len(),
        };
        self.unflushed.extend(fresh);
        Ok(report)
    }

    async fn flush(&mut self) -> Result<(), SinkError> {
        // 1. Make the appended bytes durable, including the directory entries.
        for file in self.open.values() {
            file.sync_all()?;
        }
        let dirs: HashSet<&Path> = self.open.keys().filter_map(|p| p.parent()).collect();
        for dir in dirs {
            File::open(dir)?.sync_all()?;
        }
        // 2. Only then tell the index, so it never claims an event that is not on disk.
        self.index.record(&self.unflushed).await?;
        // 3. Chat metadata is best-effort and rewritten atomically.
        for info in self.touched.values() {
            let merged = self.write_chat_json(info)?;
            links::link_or_warn(&self.out, &merged);
        }
        self.open.clear();
        self.unflushed.clear();
        self.unflushed_keys.clear();
        self.touched.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;
    use crate::testing::{delete_event, edit_event, message, message_event, ts};

    fn date(y: i32, m: u32, d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, d).unwrap()
    }

    fn read_lines(path: &Path) -> Vec<Event> {
        fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|l| Event::from_json_line(l).unwrap())
            .collect()
    }

    async fn sink(dir: &Path) -> FileSink {
        FileSink::open(dir).await.unwrap()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn chats_are_linked_by_title_on_flush_and_when_reopened() {
        let dir = tempfile::tempdir().unwrap();
        let mut first = sink(dir.path()).await;
        let mut titled = message(7, 1);
        titled.chat_title = Some("Family".to_string());
        first.write(&[Event::Message(titled)]).await.unwrap();
        first.flush().await.unwrap();
        let link = dir.path().join("by-name/Family (7)/events");
        assert!(link.join("events-2026-01-02.ndjson").is_file());

        // An event without a title keeps the name the chat already has.
        first.write(&[delete_event(7, &[1])]).await.unwrap();
        first.flush().await.unwrap();
        assert!(link.join("chat.json").is_file());
        assert!(!dir.path().join("by-name/untitled (7)").exists());
        drop(first);

        // An archive made before there were links gets them when opened.
        fs::remove_dir_all(dir.path().join("by-name")).unwrap();
        let _second = sink(dir.path()).await;
        assert!(link.join("chat.json").is_file());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_link_that_cannot_be_made_does_not_fail_the_flush() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("by-name"), "in the way").unwrap();
        let mut sink = sink(dir.path()).await;
        sink.write(&[message_event(7, 1)]).await.unwrap();
        sink.flush().await.unwrap();
        assert!(sink.events_path(7, date(2026, 1, 2)).is_file());
    }

    #[tokio::test]
    async fn events_land_in_daily_files_per_chat() {
        let dir = tempfile::tempdir().unwrap();
        let mut sink = sink(dir.path()).await;
        let mut next_day = message(7, 3);
        next_day.date = ts(22 * 3600); // 2026-01-03 01:04:05 UTC
        let batch = vec![
            message_event(7, 1),
            message_event(7, 2),
            Event::Message(next_day.clone()),
            message_event(8, 1),
        ];
        let report = sink.write(&batch).await.unwrap();
        sink.flush().await.unwrap();
        assert_eq!(
            report,
            WriteReport {
                written: 4,
                duplicates: 0
            }
        );

        assert_eq!(
            read_lines(&sink.events_path(7, date(2026, 1, 2))),
            vec![message_event(7, 1), message_event(7, 2)]
        );
        assert_eq!(
            read_lines(&sink.events_path(7, date(2026, 1, 3))),
            vec![Event::Message(next_day)]
        );
        assert_eq!(
            read_lines(&sink.events_path(8, date(2026, 1, 2))),
            vec![message_event(8, 1)]
        );
    }

    #[tokio::test]
    async fn replaying_a_batch_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let mut sink = sink(dir.path()).await;
        let batch = vec![
            message_event(1, 1),
            edit_event(1, 1, 60),
            delete_event(1, &[1]),
        ];
        sink.write(&batch).await.unwrap();
        sink.flush().await.unwrap();
        let path = sink.events_path(1, date(2026, 1, 2));
        let before = fs::read(&path).unwrap();

        let report = sink.write(&batch).await.unwrap();
        sink.flush().await.unwrap();
        assert_eq!(
            report,
            WriteReport {
                written: 0,
                duplicates: 3
            }
        );
        assert_eq!(fs::read(&path).unwrap(), before);
    }

    #[tokio::test]
    async fn replay_is_idempotent_across_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let batch = vec![message_event(1, 1), message_event(1, 2)];
        {
            let mut first = sink(dir.path()).await;
            first.write(&batch).await.unwrap();
            first.flush().await.unwrap();
        }
        let mut second = sink(dir.path()).await;
        let report = second.write(&batch).await.unwrap();
        second.flush().await.unwrap();
        assert_eq!(report.written, 0);
        assert_eq!(
            read_lines(&second.events_path(1, date(2026, 1, 2))).len(),
            2
        );
    }

    #[tokio::test]
    async fn duplicates_within_an_unflushed_window_are_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let mut sink = sink(dir.path()).await;
        sink.write(&[message_event(1, 1), delete_event(1, &[4, 5])])
            .await
            .unwrap();
        let report = sink
            .write(&[
                message_event(1, 1),
                message_event(1, 2),
                delete_event(1, &[5, 6]),
            ])
            .await
            .unwrap();
        sink.flush().await.unwrap();
        assert_eq!(
            report,
            WriteReport {
                written: 2,
                duplicates: 1
            }
        );
        let lines = read_lines(&sink.events_path(1, date(2026, 1, 2)));
        assert_eq!(
            lines,
            vec![
                message_event(1, 1),
                delete_event(1, &[4, 5]),
                message_event(1, 2),
                delete_event(1, &[6]),
            ]
        );
    }

    #[tokio::test]
    async fn a_delete_only_records_ids_not_already_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let mut sink = sink(dir.path()).await;
        sink.write(&[delete_event(1, &[1, 2])]).await.unwrap();
        sink.flush().await.unwrap();
        sink.write(&[delete_event(1, &[2, 3])]).await.unwrap();
        sink.flush().await.unwrap();
        let lines = read_lines(&sink.events_path(1, date(2026, 1, 2)));
        assert_eq!(lines, vec![delete_event(1, &[1, 2]), delete_event(1, &[3])]);
    }

    #[tokio::test]
    async fn a_torn_last_line_is_cut_back_before_appending() {
        let dir = tempfile::tempdir().unwrap();
        let mut sink = sink(dir.path()).await;
        sink.write(&[message_event(1, 1)]).await.unwrap();
        sink.flush().await.unwrap();
        let path = sink.events_path(1, date(2026, 1, 2));
        drop(sink);

        // A crash while appending the next record leaves half a line.
        let torn = message_event(1, 2).to_json_line().unwrap();
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(&torn.as_bytes()[..torn.len() / 2]).unwrap();
        drop(file);

        let mut sink = FileSink::open(dir.path()).await.unwrap();
        // The replay writes the lost event, and a new one, after the repair.
        sink.write(&[message_event(1, 2), message_event(1, 3)])
            .await
            .unwrap();
        sink.flush().await.unwrap();
        assert_eq!(
            read_lines(&path),
            vec![
                message_event(1, 1),
                message_event(1, 2),
                message_event(1, 3)
            ]
        );
    }

    #[tokio::test]
    async fn a_file_that_is_only_a_fragment_is_emptied() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.ndjson");
        fs::write(&path, b"{\"v\":1,\"kind\":\"mess").unwrap();
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .open(&path)
            .unwrap();
        repair_torn_tail(&mut file).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"");
    }

    #[tokio::test]
    async fn a_crash_before_flush_may_duplicate_but_never_loses_events() {
        let dir = tempfile::tempdir().unwrap();
        let batch = vec![message_event(1, 1), message_event(1, 2)];
        {
            let mut sink = sink(dir.path()).await;
            sink.write(&batch).await.unwrap();
            // Killed before flush: the index never heard about these.
        }
        let mut sink = sink(dir.path()).await;
        sink.write(&batch).await.unwrap();
        sink.flush().await.unwrap();
        let lines = read_lines(&sink.events_path(1, date(2026, 1, 2)));
        for event in &batch {
            assert!(lines.contains(event), "lost {event:?}");
        }
        // At-least-once: a replay may repeat an event, and readers dedupe by key.
        assert!(lines.len() >= batch.len());
    }

    #[tokio::test]
    async fn chat_json_tracks_title_type_and_first_and_last_seen() {
        let dir = tempfile::tempdir().unwrap();
        let mut sink = sink(dir.path()).await;
        let mut early = message(-1_001_234_567_890, 1);
        early.observed_at = ts(100);
        early.chat_title = Some("Old name".into());
        let mut late = message(-1_001_234_567_890, 2);
        late.observed_at = ts(300);
        late.chat_title = Some("New name".into());
        sink.write(&[Event::Message(late), Event::Message(early)])
            .await
            .unwrap();
        sink.flush().await.unwrap();

        let info: ChatInfo = serde_json::from_str(
            &fs::read_to_string(sink.chat_dir(-1_001_234_567_890).join("chat.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(info.kind, "channel");
        assert_eq!(info.first_seen, ts(100));
        assert_eq!(info.last_seen, ts(300));
        assert!(info.title.is_some());

        // A later run widens the range and keeps the earlier first_seen.
        let mut later = message(-1_001_234_567_890, 3);
        later.observed_at = ts(900);
        sink.write(&[Event::Message(later)]).await.unwrap();
        sink.flush().await.unwrap();
        let info: ChatInfo = serde_json::from_str(
            &fs::read_to_string(sink.chat_dir(-1_001_234_567_890).join("chat.json")).unwrap(),
        )
        .unwrap();
        assert_eq!((info.first_seen, info.last_seen), (ts(100), ts(900)));
    }

    #[tokio::test]
    async fn chat_kind_is_inferred_from_the_dialog_id() {
        assert_eq!(chat_kind(42), "user");
        assert_eq!(chat_kind(-4242), "group");
        assert_eq!(chat_kind(-1_001_234_567_890), "channel");
    }

    #[tokio::test]
    async fn invalid_events_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let mut sink = sink(dir.path()).await;
        assert!(sink.write(&[delete_event(1, &[])]).await.is_err());
    }

    #[tokio::test]
    async fn the_index_resolves_a_delete_for_something_the_sink_stored() {
        let dir = tempfile::tempdir().unwrap();
        let mut sink = sink(dir.path()).await;
        sink.write(&[message_event(111, 7)]).await.unwrap();
        sink.flush().await.unwrap();
        assert_eq!(sink.index().chats_for_message(7).await.unwrap(), vec![111]);
    }
}
