//! Attachment download: policy, naming and a crash-safe, resumable store.
//!
//! A file is written to `<name>.part` and renamed into place only once it is
//! complete, its size checked and its bytes fsynced, so a crash never leaves a
//! half file that looks finished. A `.part` left by an earlier run is resumed
//! from the last whole chunk.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::backoff::{Jitter, Pacer, Retrier};
use crate::event::AttachmentKind;
use crate::source::SourceError;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadMode {
    /// Download every attachment that passes the filters.
    #[default]
    All,
    /// Record attachment metadata only.
    MetadataOnly,
}

/// What to download.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AttachmentPolicy {
    pub mode: DownloadMode,
    /// Skip attachments larger than this many bytes.
    pub max_size: Option<u64>,
    /// Download only these kinds; empty means all kinds.
    pub kinds: Vec<AttachmentKind>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Download,
    Skip(String),
}

impl AttachmentPolicy {
    pub fn decide(&self, kind: AttachmentKind, size: Option<u64>) -> Decision {
        if self.mode == DownloadMode::MetadataOnly {
            return Decision::Skip("metadata-only mode".into());
        }
        if !self.kinds.is_empty() && !self.kinds.contains(&kind) {
            return Decision::Skip(format!("type {kind:?} not selected").to_lowercase());
        }
        if let (Some(max), Some(size)) = (self.max_size, size)
            && size > max
        {
            return Decision::Skip(format!("size {size} exceeds limit {max}"));
        }
        Decision::Download
    }
}

/// A file name that is safe to use as one path component.
pub fn sanitize_file_name(name: &str) -> String {
    const MAX_BYTES: usize = 120;
    let cleaned: String = name
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '\0' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    let trimmed = cleaned.trim().trim_start_matches('.');
    let mut out = String::new();
    for c in trimmed.chars() {
        if out.len() + c.len_utf8() > MAX_BYTES {
            break;
        }
        out.push(c);
    }
    if out.is_empty() {
        "file".to_string()
    } else {
        out
    }
}

/// `media/<chat_id>/<msg_id>-<name>`, relative to the output directory.
pub fn relative_path(chat_id: i64, msg_id: i32, file_name: &str) -> String {
    format!("media/{chat_id}/{msg_id}-{}", sanitize_file_name(file_name))
}

/// Chunked access to a remote file.
pub trait ChunkSource: Send {
    /// Size of every chunk but the last, in bytes. Resuming is aligned to it.
    fn chunk_size(&self) -> usize;
    /// Start reading after the first `n` chunks.
    fn skip_chunks(&mut self, n: u64);
    /// The next chunk, or `None` at the end. After an error the call must be
    /// safe to repeat for the same chunk.
    fn next_chunk(
        &mut self,
    ) -> impl std::future::Future<Output = Result<Option<Vec<u8>>, SourceError>> + Send;
}

#[derive(Debug, thiserror::Error)]
pub enum MediaError {
    #[error("download failed: {0}")]
    Source(#[from] SourceError),
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("size mismatch: expected {expected} bytes, got {actual}")]
    SizeMismatch { expected: u64, actual: u64 },
}

/// A file that is now complete on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    pub size: u64,
    pub sha256: String,
    /// True if the file was already there and nothing was downloaded.
    pub reused: bool,
}

pub struct MediaStore {
    root: PathBuf,
}

impl MediaStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn path(&self, relative: &str) -> PathBuf {
        self.root.join(relative)
    }

    /// Download into `relative` (see [`relative_path`]).
    ///
    /// * A complete file already at the path is reused if its size matches.
    /// * A `.part` file is resumed from the last whole chunk.
    /// * On a source error the `.part` is kept for the next run.
    /// * A size mismatch deletes the `.part`, since its content cannot be trusted.
    pub async fn store<S: ChunkSource, J: Jitter>(
        &self,
        relative: &str,
        expected_size: Option<u64>,
        source: &mut S,
        retrier: &mut Retrier<J>,
        pacer: &Pacer,
    ) -> Result<Stored, MediaError> {
        let target = self.path(relative);
        if let Ok(meta) = fs::metadata(&target)
            && meta.is_file()
            && expected_size.is_none_or(|s| s == meta.len())
        {
            return Ok(Stored {
                size: meta.len(),
                sha256: hash_file(&target)?,
                reused: true,
            });
        }

        if let Some(dir) = target.parent() {
            fs::create_dir_all(dir)?;
        }
        let part = part_path(&target);
        let chunk = source.chunk_size() as u64;
        let have = fs::metadata(&part).map(|m| m.len()).unwrap_or(0);
        let whole_chunks = have / chunk;
        let keep = whole_chunks * chunk;

        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&part)?;
        file.set_len(keep)?;
        file.seek(SeekFrom::Start(keep))?;
        source.skip_chunks(whole_chunks);

        loop {
            pacer.wait().await;
            let mut attempts = retrier.attempts();
            let next = loop {
                match source.next_chunk().await {
                    Ok(next) => break next,
                    Err(e) => attempts.failed(e).await?,
                }
            };
            match next {
                Some(bytes) => file.write_all(&bytes)?,
                None => break,
            }
        }
        file.sync_all()?;
        let actual = file.metadata()?.len();
        drop(file);

        if let Some(expected) = expected_size
            && expected != actual
        {
            let _ = fs::remove_file(&part);
            return Err(MediaError::SizeMismatch { expected, actual });
        }
        fs::rename(&part, &target)?;
        if let Some(dir) = target.parent() {
            File::open(dir)?.sync_all()?;
        }
        Ok(Stored {
            size: actual,
            sha256: hash_file(&target)?,
            reused: false,
        })
    }
}

fn part_path(target: &Path) -> PathBuf {
    let mut name = target.file_name().unwrap_or_default().to_os_string();
    name.push(".part");
    target.with_file_name(name)
}

fn hash_file(path: &Path) -> io::Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::backoff::{FixedJitter, RetryPolicy};

    /// A scripted remote file.
    struct Chunks {
        data: Vec<u8>,
        chunk: usize,
        pos: usize,
        /// Fail with this error when the chunk at this index is requested, once.
        fail_at: Option<(usize, SourceError)>,
        skipped: u64,
        served: usize,
    }

    impl Chunks {
        fn new(data: &[u8], chunk: usize) -> Self {
            Self {
                data: data.to_vec(),
                chunk,
                pos: 0,
                fail_at: None,
                skipped: 0,
                served: 0,
            }
        }
    }

    impl ChunkSource for Chunks {
        fn chunk_size(&self) -> usize {
            self.chunk
        }

        fn skip_chunks(&mut self, n: u64) {
            self.skipped = n;
            self.pos = n as usize * self.chunk;
        }

        async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>, SourceError> {
            let index = self.pos / self.chunk;
            if self.fail_at.as_ref().is_some_and(|(i, _)| *i == index) {
                return Err(self.fail_at.take().unwrap().1);
            }
            if self.pos >= self.data.len() {
                return Ok(None);
            }
            let end = (self.pos + self.chunk).min(self.data.len());
            let bytes = self.data[self.pos..end].to_vec();
            self.pos = end;
            self.served += 1;
            Ok(Some(bytes))
        }
    }

    fn retrier() -> Retrier<FixedJitter> {
        Retrier::with_jitter(RetryPolicy::default(), FixedJitter(0.0))
    }

    fn no_pacing() -> Pacer {
        Pacer::every(Duration::ZERO)
    }

    const HELLO: &[u8] = b"hello world";
    const HELLO_SHA: &str = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";

    #[tokio::test]
    async fn a_download_is_hashed_and_leaves_no_part_file() {
        let dir = tempfile::tempdir().unwrap();
        let store = MediaStore::new(dir.path());
        let mut src = Chunks::new(HELLO, 4);
        let stored = store
            .store(
                "media/1/2-hello.txt",
                Some(11),
                &mut src,
                &mut retrier(),
                &no_pacing(),
            )
            .await
            .unwrap();
        assert_eq!(
            stored,
            Stored {
                size: 11,
                sha256: HELLO_SHA.into(),
                reused: false
            }
        );
        assert_eq!(fs::read(store.path("media/1/2-hello.txt")).unwrap(), HELLO);
        assert!(!store.path("media/1/2-hello.txt.part").exists());
    }

    #[tokio::test]
    async fn a_failure_midway_leaves_a_part_file_and_no_final_file() {
        let dir = tempfile::tempdir().unwrap();
        let store = MediaStore::new(dir.path());
        let mut src = Chunks::new(HELLO, 4);
        src.fail_at = Some((2, SourceError::Fatal("connection lost".into())));
        let err = store
            .store(
                "media/1/2-hello.txt",
                Some(11),
                &mut src,
                &mut retrier(),
                &no_pacing(),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, MediaError::Source(SourceError::Fatal(_))));
        assert!(
            !store.path("media/1/2-hello.txt").exists(),
            "nothing that looks complete"
        );
        assert_eq!(
            fs::read(store.path("media/1/2-hello.txt.part")).unwrap(),
            b"hello wo"
        );
    }

    #[tokio::test]
    async fn the_next_run_resumes_from_the_last_whole_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let store = MediaStore::new(dir.path());
        let mut first = Chunks::new(HELLO, 4);
        first.fail_at = Some((2, SourceError::Fatal("killed".into())));
        let _ = store
            .store(
                "media/1/2-hello.txt",
                Some(11),
                &mut first,
                &mut retrier(),
                &no_pacing(),
            )
            .await;

        let mut second = Chunks::new(HELLO, 4);
        let stored = store
            .store(
                "media/1/2-hello.txt",
                Some(11),
                &mut second,
                &mut retrier(),
                &no_pacing(),
            )
            .await
            .unwrap();
        assert_eq!(
            second.skipped, 2,
            "the two chunks already on disk are not fetched again"
        );
        assert_eq!(second.served, 1);
        assert_eq!(stored.sha256, HELLO_SHA);
        assert_eq!(fs::read(store.path("media/1/2-hello.txt")).unwrap(), HELLO);
    }

    #[tokio::test]
    async fn a_torn_chunk_at_the_end_of_a_part_file_is_discarded() {
        let dir = tempfile::tempdir().unwrap();
        let store = MediaStore::new(dir.path());
        let part = store.path("media/1/2-hello.txt.part");
        fs::create_dir_all(part.parent().unwrap()).unwrap();
        fs::write(&part, b"hello w").unwrap(); // one whole chunk plus a torn fragment
        let mut src = Chunks::new(HELLO, 4);
        let stored = store
            .store(
                "media/1/2-hello.txt",
                Some(11),
                &mut src,
                &mut retrier(),
                &no_pacing(),
            )
            .await
            .unwrap();
        assert_eq!(src.skipped, 1);
        assert_eq!(stored.sha256, HELLO_SHA);
    }

    #[tokio::test(start_paused = true)]
    async fn a_flood_wait_on_one_chunk_is_slept_through_and_the_chunk_retried() {
        let dir = tempfile::tempdir().unwrap();
        let store = MediaStore::new(dir.path());
        let mut src = Chunks::new(HELLO, 4);
        src.fail_at = Some((1, SourceError::FloodWait { seconds: 20 }));
        let start = tokio::time::Instant::now();
        let stored = store
            .store(
                "media/1/2-hello.txt",
                Some(11),
                &mut src,
                &mut retrier(),
                &no_pacing(),
            )
            .await
            .unwrap();
        assert!(start.elapsed() >= Duration::from_secs(20));
        assert_eq!(stored.sha256, HELLO_SHA);
    }

    #[tokio::test]
    async fn a_size_mismatch_is_an_error_and_the_part_is_discarded() {
        let dir = tempfile::tempdir().unwrap();
        let store = MediaStore::new(dir.path());
        let mut src = Chunks::new(HELLO, 4);
        let err = store
            .store(
                "media/1/2-hello.txt",
                Some(99),
                &mut src,
                &mut retrier(),
                &no_pacing(),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            MediaError::SizeMismatch {
                expected: 99,
                actual: 11
            }
        ));
        assert!(!store.path("media/1/2-hello.txt").exists());
        assert!(!store.path("media/1/2-hello.txt.part").exists());
    }

    #[tokio::test]
    async fn a_complete_file_is_reused_without_touching_the_source() {
        let dir = tempfile::tempdir().unwrap();
        let store = MediaStore::new(dir.path());
        let target = store.path("media/1/2-hello.txt");
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::write(&target, HELLO).unwrap();
        let mut src = Chunks::new(b"something else entirely", 4);
        let stored = store
            .store(
                "media/1/2-hello.txt",
                Some(11),
                &mut src,
                &mut retrier(),
                &no_pacing(),
            )
            .await
            .unwrap();
        assert!(stored.reused);
        assert_eq!(stored.sha256, HELLO_SHA);
        assert_eq!(src.served, 0);
    }

    #[tokio::test]
    async fn an_existing_file_of_the_wrong_size_is_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let store = MediaStore::new(dir.path());
        let target = store.path("media/1/2-hello.txt");
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::write(&target, b"short").unwrap();
        let mut src = Chunks::new(HELLO, 4);
        let stored = store
            .store(
                "media/1/2-hello.txt",
                Some(11),
                &mut src,
                &mut retrier(),
                &no_pacing(),
            )
            .await
            .unwrap();
        assert!(!stored.reused);
        assert_eq!(fs::read(&target).unwrap(), HELLO);
    }

    #[tokio::test]
    async fn an_empty_file_downloads() {
        let dir = tempfile::tempdir().unwrap();
        let store = MediaStore::new(dir.path());
        let mut src = Chunks::new(b"", 4);
        let stored = store
            .store(
                "media/1/2-empty",
                Some(0),
                &mut src,
                &mut retrier(),
                &no_pacing(),
            )
            .await
            .unwrap();
        assert_eq!(stored.size, 0);
        assert_eq!(
            stored.sha256,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn policy_decisions() {
        let all = AttachmentPolicy::default();
        assert_eq!(
            all.decide(AttachmentKind::Video, Some(u64::MAX)),
            Decision::Download
        );

        let meta = AttachmentPolicy {
            mode: DownloadMode::MetadataOnly,
            ..Default::default()
        };
        assert!(
            matches!(meta.decide(AttachmentKind::Photo, Some(1)), Decision::Skip(r) if r.contains("metadata"))
        );

        let capped = AttachmentPolicy {
            max_size: Some(1000),
            ..Default::default()
        };
        assert_eq!(
            capped.decide(AttachmentKind::Document, Some(1000)),
            Decision::Download
        );
        assert!(
            matches!(capped.decide(AttachmentKind::Document, Some(1001)), Decision::Skip(r) if r.contains("1001"))
        );
        assert_eq!(
            capped.decide(AttachmentKind::Document, None),
            Decision::Download,
            "unknown size is allowed"
        );

        let photos = AttachmentPolicy {
            kinds: vec![AttachmentKind::Photo],
            ..Default::default()
        };
        assert_eq!(
            photos.decide(AttachmentKind::Photo, None),
            Decision::Download
        );
        assert!(matches!(
            photos.decide(AttachmentKind::Video, None),
            Decision::Skip(_)
        ));
    }

    #[test]
    fn file_names_cannot_escape_the_media_directory() {
        assert_eq!(sanitize_file_name("../../etc/passwd"), "_.._etc_passwd");
        assert_eq!(sanitize_file_name("a/b\\c:d"), "a_b_c_d");
        assert_eq!(sanitize_file_name(".hidden"), "hidden");
        assert_eq!(sanitize_file_name("..."), "file");
        assert_eq!(sanitize_file_name(""), "file");
        assert_eq!(sanitize_file_name("tab\tname\n.txt"), "tab_name_.txt");
        let long = "é".repeat(200);
        let cleaned = sanitize_file_name(&long);
        assert!(cleaned.len() <= 120 && cleaned.chars().all(|c| c == 'é'));
        assert_eq!(
            relative_path(-100123, 7, "x/y.png"),
            "media/-100123/7-x_y.png"
        );
    }
}
