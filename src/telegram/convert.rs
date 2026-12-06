//! Conversions from `grammers` and TL types to the event schema.

use chrono::{DateTime, TimeZone, Utc};
use grammers_client::tl;

use crate::event::{AttachmentKind, Entity, Forward};

/// Channel and supergroup dialog ids are `-100` followed by the bare id.
pub fn channel_dialog_id(bare_id: i64) -> i64 {
    -1_000_000_000_000 - bare_id
}

pub fn timestamp(unix_seconds: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(unix_seconds, 0)
        .single()
        .unwrap_or_default()
}

/// Classify a document from its attributes, falling back to its MIME type.
pub fn document_kind(
    mime: Option<&str>,
    attributes: &[tl::enums::DocumentAttribute],
) -> AttachmentKind {
    use tl::enums::DocumentAttribute as A;
    for attribute in attributes {
        match attribute {
            A::Sticker(_) => return AttachmentKind::Sticker,
            A::Audio(audio) => {
                return if audio.voice {
                    AttachmentKind::Voice
                } else {
                    AttachmentKind::Audio
                };
            }
            A::Video(_) => return AttachmentKind::Video,
            _ => {}
        }
    }
    match mime.and_then(|m| m.split('/').next()) {
        Some("video") => AttachmentKind::Video,
        Some("audio") => AttachmentKind::Audio,
        _ => AttachmentKind::Document,
    }
}

/// A file name for something Telegram sent without one.
pub fn fallback_file_name(kind: AttachmentKind, mime: Option<&str>) -> String {
    let stem = match kind {
        AttachmentKind::Photo => "photo",
        AttachmentKind::Document => "document",
        AttachmentKind::Video => "video",
        AttachmentKind::Audio => "audio",
        AttachmentKind::Voice => "voice",
        AttachmentKind::Sticker => "sticker",
        AttachmentKind::Other => "file",
    };
    match mime.and_then(extension_for) {
        Some(ext) => format!("{stem}.{ext}"),
        None => stem.to_string(),
    }
}

/// A sensible extension for a MIME type; the first one `mime_guess` lists is
/// often an obscure alias (`jpe`), so the common ones are pinned.
pub fn extension_for(mime: &str) -> Option<&'static str> {
    let preferred = match mime {
        "image/jpeg" => "jpg",
        "image/png" => "png",
        "image/webp" => "webp",
        "image/gif" => "gif",
        "video/mp4" => "mp4",
        "audio/mpeg" => "mp3",
        "audio/ogg" => "ogg",
        "application/pdf" => "pdf",
        "application/x-tgsticker" => "tgs",
        "text/plain" => "txt",
        _ => return mime_guess::get_mime_extensions_str(mime)?.first().copied(),
    };
    Some(preferred)
}

/// Formatting entities. Kinds that carry no useful position (and any a future
/// layer adds) are left out rather than recorded with a wrong offset.
pub fn entities(raw: Option<&Vec<tl::enums::MessageEntity>>) -> Vec<Entity> {
    raw.map(|list| list.iter().filter_map(entity).collect())
        .unwrap_or_default()
}

fn entity(entity: &tl::enums::MessageEntity) -> Option<Entity> {
    use tl::enums::MessageEntity as M;
    macro_rules! plain {
        ($($variant:ident => $name:ident),* $(,)?) => {
            match entity {
                $(M::$variant(e) => (stringify!($name), e.offset, e.length, None::<String>),)*
                M::Pre(e) => ("pre", e.offset, e.length, None),
                M::TextUrl(e) => ("text_url", e.offset, e.length, Some(e.url.clone())),
                M::MentionName(e) => ("mention_name", e.offset, e.length, None),
                M::CustomEmoji(e) => ("custom_emoji", e.offset, e.length, None),
                M::Blockquote(e) => ("blockquote", e.offset, e.length, None),
                #[allow(unreachable_patterns)]
                _ => return None,
            }
        };
    }
    let (kind, offset, length, url) = plain! {
        Mention => mention, Hashtag => hashtag, BotCommand => bot_command, Url => url,
        Email => email, Bold => bold, Italic => italic, Code => code, Phone => phone,
        Cashtag => cashtag, Underline => underline, Strike => strike,
        BankCard => bank_card, Spoiler => spoiler,
    };
    Some(Entity {
        kind: kind.to_string(),
        offset,
        length,
        url,
    })
}

pub fn forward(header: Option<tl::enums::MessageFwdHeader>) -> Option<Forward> {
    let tl::enums::MessageFwdHeader::Header(h) = header?;
    let from_id = h.from_id.map(|peer| match peer {
        tl::enums::Peer::User(u) => u.user_id,
        tl::enums::Peer::Chat(c) => -c.chat_id,
        tl::enums::Peer::Channel(c) => channel_dialog_id(c.channel_id),
    });
    Some(Forward {
        from_id,
        from_name: h.from_name,
        date: Some(timestamp(i64::from(h.date))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_ids_get_the_minus_100_prefix() {
        assert_eq!(channel_dialog_id(1_234_567_890), -1_001_234_567_890);
    }

    #[test]
    fn timestamps_are_utc() {
        assert_eq!(timestamp(0).to_rfc3339(), "1970-01-01T00:00:00+00:00");
        assert_eq!(
            timestamp(1_767_323_045).to_rfc3339(),
            "2026-01-02T03:04:05+00:00"
        );
    }

    #[test]
    fn documents_are_classified_by_mime_when_there_are_no_attributes() {
        assert_eq!(document_kind(Some("video/mp4"), &[]), AttachmentKind::Video);
        assert_eq!(
            document_kind(Some("audio/mpeg"), &[]),
            AttachmentKind::Audio
        );
        assert_eq!(
            document_kind(Some("application/pdf"), &[]),
            AttachmentKind::Document
        );
        assert_eq!(document_kind(None, &[]), AttachmentKind::Document);
    }

    #[test]
    fn a_voice_attribute_makes_it_a_voice_note_not_audio() {
        let voice = tl::enums::DocumentAttribute::Audio(tl::types::DocumentAttributeAudio {
            voice: true,
            duration: 3,
            title: None,
            performer: None,
            waveform: None,
        });
        assert_eq!(
            document_kind(Some("audio/ogg"), &[voice]),
            AttachmentKind::Voice
        );
        let song = tl::enums::DocumentAttribute::Audio(tl::types::DocumentAttributeAudio {
            voice: false,
            duration: 200,
            title: Some("Song".into()),
            performer: None,
            waveform: None,
        });
        assert_eq!(
            document_kind(Some("audio/mpeg"), &[song]),
            AttachmentKind::Audio
        );
    }

    #[test]
    fn fallback_names_use_a_known_extension() {
        assert_eq!(
            fallback_file_name(AttachmentKind::Photo, Some("image/jpeg")),
            "photo.jpg"
        );
        assert_eq!(
            fallback_file_name(AttachmentKind::Voice, Some("audio/ogg")),
            "voice.ogg"
        );
        assert_eq!(
            fallback_file_name(AttachmentKind::Document, None),
            "document"
        );
        assert_eq!(
            fallback_file_name(
                AttachmentKind::Document,
                Some("application/x-nonsense-type")
            ),
            "document"
        );
    }

    #[test]
    fn entities_keep_kind_offsets_and_urls() {
        let raw = vec![
            tl::enums::MessageEntity::Bold(tl::types::MessageEntityBold {
                offset: 0,
                length: 4,
            }),
            tl::enums::MessageEntity::TextUrl(tl::types::MessageEntityTextUrl {
                offset: 5,
                length: 3,
                url: "https://example.com".into(),
            }),
        ];
        let got = entities(Some(&raw));
        assert_eq!(got.len(), 2);
        assert_eq!(
            (got[0].kind.as_str(), got[0].offset, got[0].length),
            ("bold", 0, 4)
        );
        assert_eq!(got[1].kind, "text_url");
        assert_eq!(got[1].url.as_deref(), Some("https://example.com"));
        assert!(entities(None).is_empty());
    }

    #[test]
    fn forward_headers_map_the_origin() {
        let header = tl::enums::MessageFwdHeader::Header(tl::types::MessageFwdHeader {
            imported: false,
            saved_out: false,
            from_id: Some(tl::enums::Peer::Channel(tl::types::PeerChannel {
                channel_id: 99,
            })),
            from_name: Some("News".into()),
            date: 100,
            channel_post: None,
            post_author: None,
            saved_from_peer: None,
            saved_from_msg_id: None,
            saved_from_id: None,
            saved_from_name: None,
            saved_date: None,
            psa_type: None,
        });
        let fwd = forward(Some(header)).unwrap();
        assert_eq!(fwd.from_id, Some(-1_000_000_000_099));
        assert_eq!(fwd.from_name.as_deref(), Some("News"));
        assert!(forward(None).is_none());
    }
}
