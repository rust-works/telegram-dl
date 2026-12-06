//! The event schema: one JSON object per line, every record carrying `"v": 1`.
//!
//! `chat_id` is Telegram's "Bot API dialog id": positive for users, negative for
//! basic groups and `-100<id>` for channels and supergroups. Unlike the bare id it
//! is unambiguous across peer kinds.

use std::fmt;

use chrono::{DateTime, NaiveDate, Utc};
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize, Serializer};

/// The schema version written to, and accepted from, every record.
pub const SCHEMA_VERSION: u32 = 1;

/// Marker that serialises as the current schema version and refuses to
/// deserialise any other, so a reader never silently misreads a newer format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SchemaVersion;

impl Serialize for SchemaVersion {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u32(SCHEMA_VERSION)
    }
}

impl<'de> Deserialize<'de> for SchemaVersion {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let v = u32::deserialize(deserializer)?;
        if v == SCHEMA_VERSION {
            Ok(SchemaVersion)
        } else {
            Err(de::Error::custom(format!(
                "unsupported schema version {v} (this build reads version {SCHEMA_VERSION})"
            )))
        }
    }
}

/// A single record. `kind` selects the variant.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    /// A message seen for the first time (live or during back-fill).
    Message(Message),
    /// An edit observed live. Carries the full new content plus `edit_date`.
    Edit(Message),
    /// Messages deleted, observed live.
    Delete(Delete),
    /// Attachment state changed after the message was written, for example a
    /// failed download that succeeded on a later run.
    Media(MediaUpdate),
}

/// Discriminant of [`Event`], used in dedupe keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    Message,
    Edit,
    Delete,
    Media,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Message => "message",
            Kind::Edit => "edit",
            Kind::Delete => "delete",
            Kind::Media => "media",
        }
    }
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// `(chat_id, msg_id, kind, ts)`. `ts` is the edit date for edits, the
/// observation time for media updates and `None` otherwise. Delivery is
/// at-least-once; sinks drop events whose key they have already stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DedupeKey {
    pub chat_id: i64,
    pub msg_id: i32,
    pub kind: Kind,
    pub ts: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Message {
    #[serde(default)]
    pub v: SchemaVersion,
    pub chat_id: i64,
    pub chat_title: Option<String>,
    pub msg_id: i32,
    pub date: DateTime<Utc>,
    pub sender: Option<Sender>,
    pub text: String,
    #[serde(default)]
    pub entities: Vec<Entity>,
    pub reply_to_msg_id: Option<i32>,
    pub forward_from: Option<Forward>,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    /// Present on edits only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edit_date: Option<DateTime<Utc>>,
    /// When this tool saw the message, distinct from the Telegram timestamp.
    pub observed_at: DateTime<Utc>,
    /// Optional unparsed TL object; off by default.
    #[serde(default)]
    pub raw: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Delete {
    #[serde(default)]
    pub v: SchemaVersion,
    pub chat_id: i64,
    pub msg_ids: Vec<i32>,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MediaUpdate {
    #[serde(default)]
    pub v: SchemaVersion,
    pub chat_id: i64,
    pub msg_id: i32,
    pub attachments: Vec<Attachment>,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sender {
    pub id: i64,
    pub name: Option<String>,
    pub username: Option<String>,
}

/// A formatting entity. `offset` and `length` are in UTF-16 code units, as
/// Telegram reports them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entity {
    pub kind: String,
    pub offset: i32,
    pub length: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Forward {
    pub from_id: Option<i64>,
    pub from_name: Option<String>,
    pub date: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentKind {
    Photo,
    Document,
    Video,
    Audio,
    Voice,
    Sticker,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentStatus {
    Downloaded,
    /// Not downloaded on purpose (size cap, type filter or metadata-only).
    Skipped,
    /// Download failed; retried on the next run.
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attachment {
    pub kind: AttachmentKind,
    pub file_name: Option<String>,
    pub mime: Option<String>,
    pub size: Option<u64>,
    pub sha256: Option<String>,
    /// Relative to the output directory, `media/<chat_id>/<msg_id>-<name>`.
    pub path: Option<String>,
    pub status: AttachmentStatus,
    /// Why a download was skipped or failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Problems with a record's shape that serde alone cannot express.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum InvalidEvent {
    #[error("edit event for message {0} has no edit_date")]
    EditWithoutDate(i32),
    #[error("message event for message {0} carries an edit_date")]
    MessageWithEditDate(i32),
    #[error("delete event for chat {0} has no msg_ids")]
    EmptyDelete(i64),
}

#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    #[error("invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Invalid(#[from] InvalidEvent),
}

impl Event {
    pub fn kind(&self) -> Kind {
        match self {
            Event::Message(_) => Kind::Message,
            Event::Edit(_) => Kind::Edit,
            Event::Delete(_) => Kind::Delete,
            Event::Media(_) => Kind::Media,
        }
    }

    pub fn chat_id(&self) -> i64 {
        match self {
            Event::Message(m) | Event::Edit(m) => m.chat_id,
            Event::Delete(d) => d.chat_id,
            Event::Media(m) => m.chat_id,
        }
    }

    pub fn observed_at(&self) -> DateTime<Utc> {
        match self {
            Event::Message(m) | Event::Edit(m) => m.observed_at,
            Event::Delete(d) => d.observed_at,
            Event::Media(m) => m.observed_at,
        }
    }

    /// The instant that decides which daily file the event lands in: the
    /// message date, the edit date, or the observation time for deletes and
    /// media updates.
    pub fn partition_time(&self) -> DateTime<Utc> {
        match self {
            Event::Message(m) => m.date,
            Event::Edit(m) => m.edit_date.unwrap_or(m.observed_at),
            Event::Delete(d) => d.observed_at,
            Event::Media(m) => m.observed_at,
        }
    }

    /// UTC calendar date used to name the daily file.
    pub fn partition_date(&self) -> NaiveDate {
        self.partition_time().date_naive()
    }

    /// One key per message the event concerns; a delete covers many messages.
    pub fn dedupe_keys(&self) -> Vec<DedupeKey> {
        match self {
            Event::Message(m) => vec![DedupeKey {
                chat_id: m.chat_id,
                msg_id: m.msg_id,
                kind: Kind::Message,
                ts: None,
            }],
            Event::Edit(m) => vec![DedupeKey {
                chat_id: m.chat_id,
                msg_id: m.msg_id,
                kind: Kind::Edit,
                ts: m.edit_date.map(|d| d.timestamp()),
            }],
            Event::Delete(d) => d
                .msg_ids
                .iter()
                .map(|&msg_id| DedupeKey {
                    chat_id: d.chat_id,
                    msg_id,
                    kind: Kind::Delete,
                    ts: None,
                })
                .collect(),
            Event::Media(m) => vec![DedupeKey {
                chat_id: m.chat_id,
                msg_id: m.msg_id,
                kind: Kind::Media,
                ts: Some(m.observed_at.timestamp()),
            }],
        }
    }

    pub fn validate(&self) -> Result<(), InvalidEvent> {
        match self {
            Event::Message(m) if m.edit_date.is_some() => {
                Err(InvalidEvent::MessageWithEditDate(m.msg_id))
            }
            Event::Edit(m) if m.edit_date.is_none() => Err(InvalidEvent::EditWithoutDate(m.msg_id)),
            Event::Delete(d) if d.msg_ids.is_empty() => Err(InvalidEvent::EmptyDelete(d.chat_id)),
            _ => Ok(()),
        }
    }

    /// Serialise as a single line, without the trailing newline.
    pub fn to_json_line(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    /// Parse and validate one NDJSON line.
    pub fn from_json_line(line: &str) -> Result<Self, ParseError> {
        let event: Event = serde_json::from_str(line)?;
        event.validate()?;
        Ok(event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{attachment, delete_event, edit_event, message, message_event, ts};

    fn roundtrip(event: &Event) -> Event {
        let line = event.to_json_line().unwrap();
        assert!(!line.contains('\n'), "an event must be a single line");
        Event::from_json_line(&line).unwrap()
    }

    #[test]
    fn every_kind_round_trips() {
        let mut with_attachment = message(7, 3);
        with_attachment.attachments = vec![attachment(AttachmentStatus::Failed)];
        with_attachment.attachments[0].reason = Some("timeout".into());
        with_attachment.forward_from = Some(Forward {
            from_id: Some(5),
            from_name: Some("Bob".into()),
            date: Some(ts(1)),
        });
        with_attachment.entities = vec![Entity {
            kind: "text_url".into(),
            offset: 0,
            length: 4,
            url: Some("https://example.com".into()),
        }];
        with_attachment.raw = Some(serde_json::json!({"k": [1, 2]}));

        for event in [
            message_event(7, 1),
            Event::Message(with_attachment),
            edit_event(7, 1, 500),
            delete_event(7, &[1, 2, 3]),
            Event::Media(MediaUpdate {
                v: SchemaVersion,
                chat_id: 7,
                msg_id: 1,
                attachments: vec![attachment(AttachmentStatus::Downloaded)],
                observed_at: ts(9),
            }),
        ] {
            assert_eq!(roundtrip(&event), event);
        }
    }

    #[test]
    fn message_matches_the_documented_shape() {
        let json: serde_json::Value =
            serde_json::from_str(&message_event(123, 456).to_json_line().unwrap()).unwrap();
        assert_eq!(json["v"], 1);
        assert_eq!(json["kind"], "message");
        assert_eq!(json["chat_id"], 123);
        assert_eq!(json["msg_id"], 456);
        assert_eq!(json["date"], "2026-01-02T03:11:41Z");
        assert_eq!(json["sender"]["username"], "alice_example");
        assert_eq!(json["entities"], serde_json::json!([]));
        assert!(json["reply_to_msg_id"].is_null());
        assert!(json["forward_from"].is_null());
        assert!(json["raw"].is_null());
        assert!(
            json.get("edit_date").is_none(),
            "plain messages omit edit_date"
        );
    }

    #[test]
    fn delete_carries_only_ids_and_observation_time() {
        let json: serde_json::Value =
            serde_json::from_str(&delete_event(5, &[9, 8]).to_json_line().unwrap()).unwrap();
        let mut keys: Vec<_> = json.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        assert_eq!(keys, ["chat_id", "kind", "msg_ids", "observed_at", "v"]);
    }

    #[test]
    fn other_schema_versions_are_rejected() {
        let mut json: serde_json::Value =
            serde_json::from_str(&message_event(1, 1).to_json_line().unwrap()).unwrap();
        json["v"] = serde_json::json!(2);
        let err = Event::from_json_line(&json.to_string()).unwrap_err();
        assert!(
            err.to_string().contains("unsupported schema version 2"),
            "{err}"
        );
    }

    #[test]
    fn unknown_fields_are_ignored_so_additive_changes_stay_readable() {
        let mut json: serde_json::Value =
            serde_json::from_str(&message_event(1, 1).to_json_line().unwrap()).unwrap();
        json["added_later"] = serde_json::json!(true);
        assert!(Event::from_json_line(&json.to_string()).is_ok());
    }

    #[test]
    fn edit_must_have_a_date_and_message_must_not() {
        let Event::Edit(mut edit) = edit_event(1, 1, 5) else {
            unreachable!()
        };
        edit.edit_date = None;
        assert_eq!(
            Event::Edit(edit).validate(),
            Err(InvalidEvent::EditWithoutDate(1))
        );

        let mut plain = message(1, 2);
        plain.edit_date = Some(ts(1));
        assert_eq!(
            Event::Message(plain).validate(),
            Err(InvalidEvent::MessageWithEditDate(2))
        );
        assert_eq!(
            delete_event(1, &[]).validate(),
            Err(InvalidEvent::EmptyDelete(1))
        );
    }

    #[test]
    fn dedupe_keys_distinguish_kind_and_edit_date() {
        let m = message_event(1, 10).dedupe_keys();
        let e1 = edit_event(1, 10, 100).dedupe_keys();
        let e2 = edit_event(1, 10, 101).dedupe_keys();
        assert_eq!(m.len(), 1);
        assert_ne!(m, e1);
        assert_ne!(e1, e2);
        assert_eq!(e1, edit_event(1, 10, 100).dedupe_keys());
        assert_eq!(e1[0].ts, Some(ts(100).timestamp()));
    }

    #[test]
    fn a_delete_yields_one_key_per_message() {
        let keys = delete_event(-1001, &[4, 5, 6]).dedupe_keys();
        assert_eq!(keys.len(), 3);
        assert!(
            keys.iter()
                .all(|k| k.kind == Kind::Delete && k.ts.is_none())
        );
    }

    #[test]
    fn partition_date_follows_the_event_kind() {
        // Message ids are seconds after 2026-01-02T03:04:05Z; push one past midnight UTC.
        let late = 21 * 3600;
        let Event::Message(mut m) = message_event(1, 1) else {
            unreachable!()
        };
        m.date = ts(late);
        assert_eq!(
            Event::Message(m).partition_date(),
            NaiveDate::from_ymd_opt(2026, 1, 3).unwrap()
        );
        assert_eq!(
            edit_event(1, 1, 5).partition_date(),
            NaiveDate::from_ymd_opt(2026, 1, 2).unwrap()
        );
    }
}
