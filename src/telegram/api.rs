//! [`TelegramApi`] over a real `grammers` client.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::Utc;
use grammers_client::client::UpdateStream;
use grammers_client::media::{Downloadable, Media};
use grammers_client::message::Message as TgMessage;
use grammers_client::peer::Peer;
use grammers_client::sender::{ConnectionParams, NoRetries, SenderPool, UpdatesConfiguration};
use grammers_client::session::types::PeerRef;
use grammers_client::session::updates::UpdatesLike;
use grammers_client::update::Update;
use grammers_client::{Client, tl};
use grammers_session::storages::SqliteSession;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::convert::{
    channel_dialog_id, document_kind, entities, fallback_file_name, forward, timestamp,
};
use super::creds::Credentials;
use super::error::classify;
use crate::backoff::{Pacer, Retrier, RetryPolicy};
use crate::event::{Attachment, AttachmentKind, AttachmentStatus, Message, SchemaVersion, Sender};
use crate::media::{AttachmentPolicy, ChunkSource, Decision, MediaStore, relative_path};
use crate::source::{ChatFilter, Dialog, LiveUpdate, SourceError, TelegramApi};

/// Largest chunk Telegram serves; resuming is aligned to it.
const CHUNK_SIZE: i32 = 512 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("cannot open the session at {path}: {reason}")]
    Session { path: PathBuf, reason: String },
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("not logged in: run `telegram-dl login` first")]
    NotLoggedIn,
    #[error("Telegram request failed: {0}")]
    Request(String),
}

#[derive(Debug, Clone)]
pub struct ApiOptions {
    /// Attachments are stored under `<out_dir>/media/`.
    pub out_dir: PathBuf,
    pub attachments: AttachmentPolicy,
    /// Chunk requests per second while downloading attachments.
    pub download_chunks_per_second: f64,
    pub retry: RetryPolicy,
    /// Store a debug dump of the raw TL message in the `raw` field.
    pub include_raw: bool,
    /// Live updates for chats this rejects are dropped before anything is downloaded.
    pub filter: ChatFilter,
}

impl Default for ApiOptions {
    fn default() -> Self {
        Self {
            out_dir: PathBuf::new(),
            attachments: AttachmentPolicy::default(),
            download_chunks_per_second: 4.0,
            retry: RetryPolicy::default(),
            include_raw: false,
            filter: ChatFilter::default(),
        }
    }
}

/// A live connection: the client, its I/O task and the updates channel.
pub struct Connected {
    pub client: Client,
    updates: Option<mpsc::Receiver<UpdatesLike>>,
    runner: JoinHandle<()>,
}

/// Open the session (created with `0600` permissions) and connect.
pub async fn connect(creds: &Credentials, session_path: &Path) -> Result<Connected, ConnectError> {
    prepare_session_file(session_path)?;
    let session =
        Arc::new(
            SqliteSession::open(session_path)
                .await
                .map_err(|e| ConnectError::Session {
                    path: session_path.to_path_buf(),
                    reason: e.to_string(),
                })?,
        );

    // Retries are handled by this crate, with jitter and a global pace, so the
    // library's own automatic sleeping is switched off.
    let params = ConnectionParams {
        retry_policy: Box::new(NoRetries),
        // The updates receiver is not polled during a long back-fill; when the
        // channel is full the library drops updates (and later recovers the gap).
        // A roomier channel keeps that to a minimum.
        updates_channel_capacity: std::num::NonZeroUsize::new(4096).expect("non-zero"),
        ..Default::default()
    };
    let SenderPool {
        runner,
        handle,
        updates,
    } = SenderPool::with_configuration(session, creds.api_id, params);
    let client = Client::new(handle);
    let runner = tokio::spawn(runner.run());
    Ok(Connected {
        client,
        updates: Some(updates),
        runner,
    })
}

impl Connected {
    pub async fn require_authorized(&self) -> Result<(), ConnectError> {
        match self.client.is_authorized().await {
            Ok(true) => Ok(()),
            Ok(false) => Err(ConnectError::NotLoggedIn),
            Err(e) => Err(ConnectError::Request(e.to_string())),
        }
    }

    /// The API for syncing. Call at most once: it takes the updates channel.
    pub fn api(&mut self, options: ApiOptions) -> GrammersApi {
        GrammersApi::new(
            self.client.clone(),
            self.updates.take().expect("api() was already called"),
            options,
        )
    }

    pub async fn shutdown(self) {
        self.client.disconnect();
        let _ = self.runner.await;
    }
}

#[cfg(unix)]
fn prepare_session_file(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    if let Some(dir) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(path)?;
    // The session grants full access to the account; never leave it loose.
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
}

#[cfg(not(unix))]
fn prepare_session_file(path: &Path) -> io::Result<()> {
    if let Some(dir) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    Ok(())
}

pub struct GrammersApi {
    client: Client,
    peers: HashMap<i64, PeerRef>,
    /// Names from the dialog list. Live short messages (plain text in private
    /// chats and basic groups) arrive without peer details, so titles and
    /// sender names are looked up here.
    names: HashMap<i64, Dialog>,
    updates_rx: Option<mpsc::Receiver<UpdatesLike>>,
    stream: Option<UpdateStream>,
    options: ApiOptions,
    store: MediaStore,
    download_pacer: Pacer,
}

impl GrammersApi {
    fn new(client: Client, updates: mpsc::Receiver<UpdatesLike>, options: ApiOptions) -> Self {
        let download_pacer = Pacer::per_second(options.download_chunks_per_second)
            .unwrap_or_else(|_| Pacer::every(std::time::Duration::from_millis(250)));
        Self {
            client,
            peers: HashMap::new(),
            names: HashMap::new(),
            updates_rx: Some(updates),
            stream: None,
            store: MediaStore::new(options.out_dir.clone()),
            download_pacer,
            options,
        }
    }

    /// The sender of a message that arrived without peer details. The id comes
    /// from the message (never from the "self" placeholder, which is not a real
    /// id); an incoming message in a private chat is from the other person.
    fn sender_from_cache(&self, m: &TgMessage, chat_id: i64) -> Option<Sender> {
        let id = m
            .sender_id()
            .and_then(|id| id.bot_api_dialog_id())
            .or_else(|| (!m.outgoing() && chat_id > 0).then_some(chat_id))?;
        let known = self.names.get(&id);
        Some(Sender {
            id,
            name: known.and_then(|d| d.title.clone()),
            username: known.and_then(|d| d.username.clone()),
        })
    }

    fn wants(&self, m: &TgMessage) -> bool {
        self.wanted(
            m.peer_id().bot_api_dialog_id_unchecked(),
            m.peer().and_then(title_of),
        )
    }

    /// Whether a live update for this chat is wanted, decided before any download.
    fn wanted(&self, chat_id: i64, title: Option<String>) -> bool {
        match self.names.get(&chat_id) {
            Some(dialog) => self.options.filter.allows(dialog),
            None => self.options.filter.allows(&Dialog {
                id: chat_id,
                title,
                username: None,
            }),
        }
    }

    fn peer(&self, chat_id: i64) -> Result<PeerRef, SourceError> {
        self.peers
            .get(&chat_id)
            .copied()
            .ok_or_else(|| SourceError::ChatUnavailable("not in the dialog list".into()))
    }

    async fn convert(&mut self, m: &TgMessage) -> Message {
        let chat_id = m.peer_id().bot_api_dialog_id_unchecked();
        let msg_id = m.id();
        let attachments = self.attachments(chat_id, msg_id, m.media()).await;
        let chat_title = m
            .peer()
            .and_then(title_of)
            .or_else(|| self.names.get(&chat_id).and_then(|d| d.title.clone()));
        let sender = match m.sender() {
            Some(p) => Some(Sender {
                id: p.id().bot_api_dialog_id_unchecked(),
                name: title_of(p),
                username: p.username().map(str::to_owned),
            }),
            None => self.sender_from_cache(m, chat_id),
        };
        Message {
            v: SchemaVersion,
            chat_id,
            chat_title,
            msg_id,
            date: timestamp(m.date().as_second()),
            sender,
            text: m.text().to_string(),
            entities: entities(m.fmt_entities()),
            reply_to_msg_id: m.reply_to_message_id(),
            forward_from: forward(m.forward_header()),
            attachments,
            edit_date: m.edit_date().map(|t| timestamp(t.as_second())),
            observed_at: Utc::now(),
            raw: self
                .options
                .include_raw
                .then(|| serde_json::Value::String(format!("{:?}", m.raw))),
        }
    }

    async fn attachments(
        &mut self,
        chat_id: i64,
        msg_id: i32,
        media: Option<Media>,
    ) -> Vec<Attachment> {
        let Some(media) = media else {
            return Vec::new();
        };
        let Some(info) = describe(&media) else {
            return Vec::new();
        };
        let mut attachment = Attachment {
            kind: info.kind,
            file_name: Some(info.file_name.clone()),
            mime: info.mime,
            size: info.size,
            sha256: None,
            path: None,
            status: AttachmentStatus::Skipped,
            reason: None,
        };
        if !info.downloadable {
            attachment.reason = Some(info.reason.into());
            return vec![attachment];
        }
        if let Decision::Skip(reason) = self.options.attachments.decide(info.kind, info.size) {
            attachment.reason = Some(reason);
            return vec![attachment];
        }

        let relative = relative_path(chat_id, msg_id, &info.file_name);
        let mut chunks = GrammersChunks::new(self.client.clone(), media);
        let mut retrier = Retrier::new(self.options.retry.clone());
        match self
            .store
            .store(
                &relative,
                info.exact_size,
                &mut chunks,
                &mut retrier,
                &self.download_pacer,
            )
            .await
        {
            Ok(stored) => {
                attachment.status = AttachmentStatus::Downloaded;
                attachment.size = Some(stored.size);
                attachment.sha256 = Some(stored.sha256);
                attachment.path = Some(relative);
            }
            Err(e) => {
                tracing::warn!(chat_id, msg_id, error = %e, "attachment download failed");
                attachment.status = AttachmentStatus::Failed;
                attachment.reason = Some(e.to_string());
            }
        }
        vec![attachment]
    }

    async fn ensure_stream(&mut self) -> Result<(), SourceError> {
        if self.stream.is_some() {
            return Ok(());
        }
        let rx = self
            .updates_rx
            .take()
            .ok_or_else(|| SourceError::Fatal("update stream was lost".into()))?;
        // `catch_up` asks Telegram for what was missed since the session's saved
        // update state, which `commit_updates` advances.
        let stream = self
            .client
            .stream_updates(rx, UpdatesConfiguration { catch_up: true })
            .await
            .map_err(|e| SourceError::Fatal(format!("cannot start the update stream: {e}")))?;
        self.stream = Some(stream);
        Ok(())
    }
}

fn title_of(peer: &Peer) -> Option<String> {
    let title = match peer {
        Peer::User(user) => Some(user.full_name()),
        other => other.name().map(str::to_owned),
    };
    title.filter(|t| !t.is_empty())
}

/// What an attachment looks like before anything is downloaded.
struct Described {
    kind: AttachmentKind,
    file_name: String,
    mime: Option<String>,
    size: Option<u64>,
    /// A size the download can be checked against.
    exact_size: Option<u64>,
    downloadable: bool,
    /// Why it is not downloadable, when it is not.
    reason: &'static str,
}

const EXPIRED: &str = "media is no longer available (expired or self-destructed)";
const NOT_A_FILE: &str = "not a downloadable file";

fn describe(media: &Media) -> Option<Described> {
    let document = |doc: &grammers_client::media::Document, force: Option<AttachmentKind>| {
        // A document-less `messageMediaDocument` is expired or self-destructed
        // media; `Document::name()` would panic on it, so it is checked first.
        if !matches!(doc.raw.document, Some(tl::enums::Document::Document(_)))
            || doc.to_raw_input_location().is_none()
        {
            return Described {
                kind: force.unwrap_or(AttachmentKind::Document),
                file_name: fallback_file_name(AttachmentKind::Document, None),
                mime: None,
                size: None,
                exact_size: None,
                downloadable: false,
                reason: EXPIRED,
            };
        }
        let mime = doc.mime_type().map(str::to_owned);
        let attributes = match doc.raw.document.as_ref() {
            Some(tl::enums::Document::Document(d)) => d.attributes.as_slice(),
            _ => &[],
        };
        let kind = force.unwrap_or_else(|| document_kind(mime.as_deref(), attributes));
        let file_name = doc
            .name()
            .filter(|n| !n.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| fallback_file_name(kind, mime.as_deref()));
        let size = doc.size().map(|s| s as u64);
        Described {
            kind,
            file_name,
            mime,
            size,
            exact_size: size,
            downloadable: true,
            reason: "",
        }
    };
    match media {
        Media::Photo(photo) if photo.to_raw_input_location().is_none() => Some(Described {
            kind: AttachmentKind::Photo,
            file_name: fallback_file_name(AttachmentKind::Photo, Some("image/jpeg")),
            mime: None,
            size: None,
            exact_size: None,
            downloadable: false,
            reason: EXPIRED,
        }),
        Media::Photo(photo) => Some(Described {
            kind: AttachmentKind::Photo,
            file_name: fallback_file_name(AttachmentKind::Photo, Some("image/jpeg")),
            mime: Some("image/jpeg".into()),
            size: photo.size().map(|s| s as u64),
            // The reported size is for the largest thumbnail, which is not a
            // guarantee about what gets downloaded, so it is not enforced.
            exact_size: None,
            downloadable: true,
            reason: "",
        }),
        Media::Document(doc) => Some(document(doc, None)),
        Media::Sticker(sticker) => Some(document(&sticker.document, Some(AttachmentKind::Sticker))),
        // A link preview is derived from the message text, not a file.
        Media::WebPage(_) => None,
        other => Some(Described {
            kind: AttachmentKind::Other,
            file_name: format!("{}.json", media_label(other)),
            mime: None,
            size: None,
            exact_size: None,
            downloadable: false,
            reason: NOT_A_FILE,
        }),
    }
}

fn media_label(media: &Media) -> &'static str {
    match media {
        Media::Contact(_) => "contact",
        Media::Poll(_) => "poll",
        Media::Geo(_) | Media::GeoLive(_) => "location",
        Media::Venue(_) => "venue",
        Media::Dice(_) => "dice",
        _ => "media",
    }
}

/// Chunked download of one media item.
///
/// `DownloadIter` is unusable after an error (it gives up its request), so
/// after a failure a fresh iterator is created at the chunk that failed, which
/// makes `next_chunk` safe to call again.
struct GrammersChunks {
    client: Client,
    media: Media,
    done_chunks: u64,
    iter: grammers_client::client::DownloadIter,
}

impl GrammersChunks {
    fn new(client: Client, media: Media) -> Self {
        let iter = Self::iter_at(&client, &media, 0);
        Self {
            client,
            media,
            done_chunks: 0,
            iter,
        }
    }

    fn iter_at(
        client: &Client,
        media: &Media,
        chunks: u64,
    ) -> grammers_client::client::DownloadIter {
        client
            .iter_download(media)
            .chunk_size(CHUNK_SIZE)
            .skip_chunks(chunks as i32)
    }
}

impl ChunkSource for GrammersChunks {
    fn chunk_size(&self) -> usize {
        CHUNK_SIZE as usize
    }

    fn skip_chunks(&mut self, n: u64) {
        self.done_chunks = n;
        self.iter = Self::iter_at(&self.client, &self.media, n);
    }

    async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>, SourceError> {
        match self.iter.next().await {
            Ok(Some(bytes)) => {
                self.done_chunks += 1;
                Ok(Some(bytes))
            }
            Ok(None) => Ok(None),
            Err(e) => {
                self.iter = Self::iter_at(&self.client, &self.media, self.done_chunks);
                Err(classify(&e))
            }
        }
    }
}

impl TelegramApi for GrammersApi {
    async fn dialogs(&mut self) -> Result<Vec<Dialog>, SourceError> {
        // Listing dialogs overwrites the saved per-channel update state with the
        // current one. The update stream snapshots the saved state when it is
        // created, so it must exist first or offline channel edits and deletes
        // would never be replayed.
        self.ensure_stream().await?;
        let mut dialogs = Vec::new();
        let mut iter = self.client.iter_dialogs();
        while let Some(dialog) = iter.next().await.map_err(|e| classify(&e))? {
            let id = dialog.peer_id().bot_api_dialog_id_unchecked();
            self.peers.insert(id, dialog.peer_ref());
            let entry = Dialog {
                id,
                title: title_of(dialog.peer()),
                username: dialog.peer().username().map(str::to_owned),
            };
            self.names.insert(id, entry.clone());
            dialogs.push(entry);
        }
        Ok(dialogs)
    }

    async fn history(
        &mut self,
        chat_id: i64,
        before_id: i32,
        limit: usize,
    ) -> Result<Vec<Message>, SourceError> {
        let peer = self.peer(chat_id)?;
        let mut iter = self
            .client
            .iter_messages(peer)
            .offset_id(before_id)
            .limit(limit);
        let mut raw = Vec::new();
        while let Some(m) = iter.next().await.map_err(|e| classify(&e))? {
            if !matches!(m.raw, tl::enums::Message::Empty(_)) {
                raw.push(m);
            }
        }
        let mut messages = Vec::with_capacity(raw.len());
        for m in &raw {
            messages.push(self.convert(m).await);
        }
        Ok(messages)
    }

    async fn count(&mut self, chat_id: i64) -> Result<u64, SourceError> {
        let peer = self.peer(chat_id)?;
        let mut iter = self.client.iter_messages(peer);
        let total = iter.total().await.map_err(|e| classify(&e))?;
        Ok(total as u64)
    }

    async fn messages(
        &mut self,
        chat_id: i64,
        ids: &[i32],
    ) -> Result<Vec<Option<Message>>, SourceError> {
        let peer = self.peer(chat_id)?;
        let fetched = self
            .client
            .get_messages_by_id(peer, ids)
            .await
            .map_err(|e| classify(&e))?;
        let mut out = Vec::with_capacity(fetched.len());
        for m in fetched {
            out.push(match m {
                // A deleted message comes back as an empty one, not as `None`.
                Some(m) if !matches!(m.raw, tl::enums::Message::Empty(_)) => {
                    Some(self.convert(&m).await)
                }
                _ => None,
            });
        }
        Ok(out)
    }

    async fn next_update(&mut self) -> Result<LiveUpdate, SourceError> {
        self.ensure_stream().await?;
        loop {
            let stream = self.stream.as_mut().expect("stream was just created");
            match stream.next().await.map_err(|e| classify(&e))? {
                Update::NewMessage(m) => {
                    let m = m.into_inner();
                    if matches!(m.raw, tl::enums::Message::Empty(_)) || !self.wants(&m) {
                        continue;
                    }
                    return Ok(LiveUpdate::New(self.convert(&m).await));
                }
                Update::MessageEdited(m) => {
                    let m = m.into_inner();
                    // Edits without an edit date are not content edits, so they
                    // are dropped before anything is downloaded.
                    if matches!(m.raw, tl::enums::Message::Empty(_))
                        || m.edit_date().is_none()
                        || !self.wants(&m)
                    {
                        continue;
                    }
                    return Ok(LiveUpdate::Edited(self.convert(&m).await));
                }
                Update::MessageDeleted(deleted) => {
                    return Ok(LiveUpdate::Deleted {
                        chat_id: deleted.channel_id().map(channel_dialog_id),
                        msg_ids: deleted.into_messages(),
                    });
                }
                _ => continue,
            }
        }
    }

    async fn commit_updates(&mut self) -> Result<(), SourceError> {
        if let Some(stream) = &self.stream {
            stream
                .sync_update_state()
                .await
                .map_err(|e| SourceError::Transient(format!("cannot save update state: {e}")))?;
        }
        Ok(())
    }
}
