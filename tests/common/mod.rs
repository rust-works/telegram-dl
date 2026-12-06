//! Helpers shared by the integration tests.
#![allow(dead_code)]

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use telegram_dl::backoff::{FixedJitter, Retrier, RetryPolicy};
use telegram_dl::event::Event;

pub fn checkpoint_path(out: &Path) -> PathBuf {
    out.join("state/checkpoint.json")
}

pub fn retrier() -> Retrier<FixedJitter> {
    Retrier::with_jitter(RetryPolicy::default(), FixedJitter(0.0))
}

fn ndjson_files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return found;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(ndjson_files(&path));
        } else if path.extension().is_some_and(|e| e == "ndjson") {
            found.push(path);
        }
    }
    found
}

/// Every event in every NDJSON file under `out`, in file-name order.
pub fn read_all(out: &Path) -> Vec<Event> {
    let mut files = ndjson_files(&out.join("chats"));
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

/// Message ids of the `message` events for one chat.
pub fn msg_ids_in(events: &[Event], chat_id: i64) -> BTreeSet<i32> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::Message(m) if m.chat_id == chat_id => Some(m.msg_id),
            _ => None,
        })
        .collect()
}

pub fn count_messages(events: &[Event], chat_id: i64, msg_id: i32) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::Message(m) if m.chat_id == chat_id && m.msg_id == msg_id))
        .count()
}
