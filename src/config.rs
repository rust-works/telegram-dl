//! The TOML configuration file.
//!
//! Every key is optional. Unknown keys are an error, so a typo such as
//! `max_sise` is reported instead of silently ignored. Secrets are never read
//! from here: the `api_id` and `api_hash` come from the environment or the
//! credentials directory (see [`crate::telegram::creds`]).

use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use serde::de::{self, Deserializer, Visitor};

use crate::backoff::RetryPolicy;
use crate::event::AttachmentKind;
use crate::media::{AttachmentPolicy, DownloadMode};

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read {path}: {source}")]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("invalid configuration in {path}: {source}")]
    Parse {
        path: PathBuf,
        source: toml::de::Error,
    },
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub output: Output,
    pub telegram: Telegram,
    pub chats: Chats,
    pub rate: Rate,
    pub attachments: Attachments,
    pub retry: Retry,
    pub debug: Debug,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Output {
    /// Where events, media and state are written.
    pub dir: PathBuf,
}

impl Default for Output {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("out"),
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Telegram {
    /// Directory holding the `api_id` and `api_hash` files. Default `~/.telegram`.
    pub credentials_dir: Option<PathBuf>,
    /// Session file. Default `<credentials_dir>/session.sqlite`.
    pub session: Option<PathBuf>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Chats {
    /// Dialog ids, `@usernames` or titles. Empty means every chat.
    pub include: Vec<String>,
    /// Same forms. An exclude always wins over an include.
    pub exclude: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Rate {
    /// History and metadata requests per second. Keep it low.
    pub requests_per_second: f64,
    /// File chunk requests per second while downloading attachments.
    pub download_chunks_per_second: f64,
    /// Messages per history request (1 to 100).
    pub batch_size: usize,
}

impl Default for Rate {
    fn default() -> Self {
        Self {
            requests_per_second: 1.0,
            download_chunks_per_second: 4.0,
            batch_size: 100,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Attachments {
    pub mode: DownloadMode,
    /// A byte count, or a string such as `"50MB"` or `"1.5GiB"`.
    pub max_size: Option<Size>,
    /// Download only these kinds: `photo`, `document`, `video`, `audio`,
    /// `voice`, `sticker`. Empty means all.
    pub kinds: Vec<AttachmentKind>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Retry {
    /// Failed attempts tolerated for transient errors.
    pub max_attempts: Option<u32>,
    /// First backoff, in seconds. Doubles each attempt.
    pub base_seconds: Option<f64>,
    /// Longest single backoff, in seconds.
    pub cap_seconds: Option<f64>,
    /// A flood wait longer than this many seconds ends the run instead of sleeping.
    pub max_flood_wait_seconds: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Debug {
    /// Store a debug dump of each raw TL message in the `raw` field.
    pub include_raw: bool,
}

/// A size in bytes, written as an integer or as text with a unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Size(pub u64);

impl Size {
    pub fn parse(text: &str) -> Result<Self, String> {
        let text = text.trim();
        let split = text
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(text.len());
        let (number, unit) = text.split_at(split);
        let number: f64 = number
            .parse()
            .map_err(|_| format!("`{text}` is not a size such as 50MB"))?;
        let multiplier: f64 = match unit.trim().to_ascii_lowercase().as_str() {
            "" | "b" => 1.0,
            "kb" => 1e3,
            "mb" => 1e6,
            "gb" => 1e9,
            "kib" => 1024.0,
            "mib" => 1024.0 * 1024.0,
            "gib" => 1024.0 * 1024.0 * 1024.0,
            other => return Err(format!("unknown size unit `{other}` in `{text}`")),
        };
        let bytes = number * multiplier;
        if !bytes.is_finite() || bytes < 0.0 || bytes > u64::MAX as f64 {
            return Err(format!("`{text}` is out of range"));
        }
        Ok(Size(bytes as u64))
    }
}

impl<'de> Deserialize<'de> for Size {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl Visitor<'_> for V {
            type Value = Size;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a byte count or a string such as \"50MB\"")
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Size, E> {
                Ok(Size(v))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Size, E> {
                u64::try_from(v)
                    .map(Size)
                    .map_err(|_| E::custom("a size cannot be negative"))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Size, E> {
                Size::parse(v).map_err(E::custom)
            }
        }
        deserializer.deserialize_any(V)
    }
}

impl Config {
    /// Load a config file, or the defaults when `path` is `None`.
    pub fn load(path: Option<&Path>) -> Result<Self, ConfigError> {
        let Some(path) = path else {
            return Ok(Self::default());
        };
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let config = Self::from_toml(&text).map_err(|e| match e {
            ConfigError::Parse { source, .. } => ConfigError::Parse {
                path: path.to_path_buf(),
                source,
            },
            other => other,
        })?;
        Ok(config)
    }

    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        let config: Config = toml::from_str(text).map_err(|source| ConfigError::Parse {
            path: PathBuf::new(),
            source,
        })?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let bad = |msg: &str| Err(ConfigError::Invalid(msg.to_string()));
        let positive = |v: f64| v.is_finite() && v > 0.0;
        if !positive(self.rate.requests_per_second) {
            return bad("rate.requests_per_second must be greater than zero");
        }
        if !positive(self.rate.download_chunks_per_second) {
            return bad("rate.download_chunks_per_second must be greater than zero");
        }
        if !(1..=100).contains(&self.rate.batch_size) {
            return bad("rate.batch_size must be between 1 and 100");
        }
        if self.retry.max_attempts == Some(0) {
            return bad("retry.max_attempts must be at least 1");
        }
        for (name, value) in [
            ("retry.base_seconds", self.retry.base_seconds),
            ("retry.cap_seconds", self.retry.cap_seconds),
        ] {
            if value.is_some_and(|v| !positive(v)) {
                return Err(ConfigError::Invalid(format!(
                    "{name} must be greater than zero"
                )));
            }
        }
        Ok(())
    }

    pub fn attachment_policy(&self) -> AttachmentPolicy {
        AttachmentPolicy {
            mode: self.attachments.mode,
            max_size: self.attachments.max_size.map(|s| s.0),
            kinds: self.attachments.kinds.clone(),
        }
    }

    pub fn retry_policy(&self) -> RetryPolicy {
        let mut policy = RetryPolicy::default();
        if let Some(n) = self.retry.max_attempts {
            policy.max_attempts = n;
        }
        if let Some(s) = self.retry.base_seconds {
            policy.base = Duration::from_secs_f64(s);
        }
        if let Some(s) = self.retry.cap_seconds {
            policy.cap = Duration::from_secs_f64(s);
        }
        if let Some(s) = self.retry.max_flood_wait_seconds {
            policy.max_flood_wait = Duration::from_secs(s);
        }
        policy
    }

    /// Where to write, with a leading `~` expanded.
    pub fn output_dir(&self) -> PathBuf {
        expand_home(&self.output.dir)
    }

    pub fn credentials_dir(&self) -> Option<PathBuf> {
        self.telegram
            .credentials_dir
            .as_deref()
            .map(expand_home)
            .or_else(crate::telegram::creds::default_dir)
    }

    pub fn session_path(&self) -> Option<PathBuf> {
        match &self.telegram.session {
            Some(path) => Some(expand_home(path)),
            None => self.credentials_dir().map(|d| d.join("session.sqlite")),
        }
    }
}

/// Expand a leading `~/` to the home directory.
pub fn expand_home(path: &Path) -> PathBuf {
    if let Ok(rest) = path.strip_prefix("~")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    path.to_path_buf()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_example_config_in_the_repository_is_valid_and_matches_the_defaults() {
        let example = Config::from_toml(include_str!("../telegram-dl.example.toml")).unwrap();
        assert_eq!(example, Config::default());
    }

    #[test]
    fn an_empty_file_gives_the_defaults() {
        let config = Config::from_toml("").unwrap();
        assert_eq!(config, Config::default());
        assert_eq!(config.output.dir, PathBuf::from("out"));
        assert_eq!(config.rate.requests_per_second, 1.0);
        assert_eq!(config.attachment_policy(), AttachmentPolicy::default());
    }

    #[test]
    fn a_full_file_is_read() {
        let config = Config::from_toml(
            r#"
            [output]
            dir = "/data/telegram"

            [telegram]
            credentials_dir = "/secrets/tg"
            session = "/secrets/tg/me.sqlite"

            [chats]
            include = ["@rustaceans", "-1001234567890", "Family"]
            exclude = ["Spam"]

            [rate]
            requests_per_second = 0.5
            download_chunks_per_second = 2
            batch_size = 50

            [attachments]
            mode = "all"
            max_size = "25MB"
            kinds = ["photo", "voice"]

            [retry]
            max_attempts = 4
            base_seconds = 2
            cap_seconds = 30
            max_flood_wait_seconds = 600

            [debug]
            include_raw = true
            "#,
        )
        .unwrap();
        assert_eq!(config.output.dir, PathBuf::from("/data/telegram"));
        assert_eq!(config.chats.include.len(), 3);
        assert_eq!(config.rate.batch_size, 50);
        let policy = config.attachment_policy();
        assert_eq!(policy.max_size, Some(25_000_000));
        assert_eq!(policy.kinds, [AttachmentKind::Photo, AttachmentKind::Voice]);
        let retry = config.retry_policy();
        assert_eq!(retry.max_attempts, 4);
        assert_eq!(retry.base, Duration::from_secs(2));
        assert_eq!(retry.max_flood_wait, Duration::from_secs(600));
        assert!(config.debug.include_raw);
        assert_eq!(
            config.session_path(),
            Some(PathBuf::from("/secrets/tg/me.sqlite"))
        );
    }

    #[test]
    fn metadata_only_is_a_mode() {
        let config = Config::from_toml("[attachments]\nmode = \"metadata_only\"").unwrap();
        assert_eq!(config.attachment_policy().mode, DownloadMode::MetadataOnly);
    }

    #[test]
    fn unknown_keys_are_errors_so_typos_do_not_pass_silently() {
        for text in [
            "[attachments]\nmax_sise = 5",
            "[rates]\nbatch_size = 5",
            "api_hash = \"0123456789abcdef0123456789abcdef\"",
        ] {
            assert!(
                matches!(Config::from_toml(text), Err(ConfigError::Parse { .. })),
                "{text}"
            );
        }
    }

    #[test]
    fn secrets_have_no_place_in_the_config() {
        let err = Config::from_toml("[telegram]\napi_hash = \"x\"").unwrap_err();
        assert!(err.to_string().contains("api_hash"), "{err}");
    }

    #[test]
    fn nonsense_values_are_rejected() {
        for text in [
            "[rate]\nrequests_per_second = 0",
            "[rate]\nrequests_per_second = -1",
            "[rate]\ndownload_chunks_per_second = 0",
            "[rate]\nbatch_size = 0",
            "[rate]\nbatch_size = 101",
            "[retry]\nmax_attempts = 0",
            "[retry]\nbase_seconds = 0",
        ] {
            assert!(
                matches!(Config::from_toml(text), Err(ConfigError::Invalid(_))),
                "{text}"
            );
        }
    }

    #[test]
    fn sizes_accept_numbers_and_units() {
        assert_eq!(Size::parse("1024").unwrap(), Size(1024));
        assert_eq!(Size::parse("50MB").unwrap(), Size(50_000_000));
        assert_eq!(Size::parse("50 mb").unwrap(), Size(50_000_000));
        assert_eq!(Size::parse("1.5GiB").unwrap(), Size(1_610_612_736));
        assert_eq!(Size::parse("10KiB").unwrap(), Size(10_240));
        assert!(Size::parse("lots").is_err());
        assert!(Size::parse("5 parsecs").is_err());
        assert!(Size::parse("").is_err());
    }

    #[test]
    fn max_size_may_be_a_bare_integer_or_a_string() {
        let a = Config::from_toml("[attachments]\nmax_size = 2048").unwrap();
        let b = Config::from_toml("[attachments]\nmax_size = \"2KiB\"").unwrap();
        assert_eq!(a.attachments.max_size, Some(Size(2048)));
        assert_eq!(a, b);
        assert!(Config::from_toml("[attachments]\nmax_size = -1").is_err());
    }

    #[test]
    fn a_missing_file_is_a_clear_error_and_no_path_means_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let err = Config::load(Some(&dir.path().join("nope.toml"))).unwrap_err();
        assert!(matches!(err, ConfigError::Read { .. }));
        assert_eq!(Config::load(None).unwrap(), Config::default());
    }

    #[test]
    fn parse_errors_name_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.toml");
        std::fs::write(&path, "[rate\n").unwrap();
        let err = Config::load(Some(&path)).unwrap_err();
        assert!(err.to_string().contains("t.toml"), "{err}");
    }

    #[test]
    fn a_leading_tilde_expands_to_home() {
        // Only checks the shape: HOME may or may not be set where tests run.
        let expanded = expand_home(Path::new("~/x/y"));
        if let Some(home) = std::env::var_os("HOME") {
            assert_eq!(expanded, PathBuf::from(home).join("x/y"));
        }
        assert_eq!(
            expand_home(Path::new("/abs/path")),
            PathBuf::from("/abs/path")
        );
        assert_eq!(
            expand_home(Path::new("rel/path")),
            PathBuf::from("rel/path")
        );
    }
}
