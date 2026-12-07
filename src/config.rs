//! Configuration: the user's settings file and the TOML configuration file.
//!
//! Both have the same keys. `~/.telegram-dl/settings.json` holds a user's
//! defaults; a TOML file (`./telegram-dl.toml` or `--config`) overrides it key
//! by key. Every key is optional. Unknown keys are an error, so a typo such as
//! `max_sise` is reported instead of silently ignored. Secrets are never read
//! from either: the `api_id` and `api_hash` come from the environment or the
//! credentials directory (see [`crate::telegram::creds`]).

use std::fmt;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use serde::de::{self, Deserializer, Visitor};
use serde_json::Value;

use crate::backoff::RetryPolicy;
use crate::event::AttachmentKind;
use crate::media::{AttachmentPolicy, DownloadMode};

/// The user's settings file, relative to the home directory.
pub const USER_SETTINGS: &str = ".telegram-dl/settings.json";

/// Paths that must not depend on where the command is run from, as JSON pointers.
const SETTINGS_PATHS: [&str; 3] = [
    "/output/dir",
    "/telegram/credentials_dir",
    "/telegram/session",
];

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
    #[error("invalid settings in {path}: {source}")]
    ParseSettings {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error("cannot write {path}: {source}")]
    Write {
        path: PathBuf,
        source: std::io::Error,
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
    /// The defaults, overridden by the user's settings file if it exists, then
    /// by the TOML file if one is given. Each file is checked on its own, so an
    /// error names the file at fault.
    pub fn load(settings: Option<&Path>, toml_file: Option<&Path>) -> Result<Self, ConfigError> {
        let mut merged = Value::Object(Default::default());
        if let Some(path) = settings
            && let Some(layer) = settings_layer(path)?
        {
            overlay(&mut merged, layer);
        }
        if let Some(path) = toml_file {
            overlay(&mut merged, toml_layer(path)?);
        }
        let config: Config =
            serde_json::from_value(merged).map_err(|e| ConfigError::Invalid(e.to_string()))?;
        config.validate()?;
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

/// The settings file for a home directory, if there is a home directory.
pub fn user_settings_path(home: Option<PathBuf>) -> Option<PathBuf> {
    home.filter(|h| !h.as_os_str().is_empty())
        .map(|h| h.join(USER_SETTINGS))
}

fn read(path: &Path) -> Result<String, ConfigError> {
    std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
        path: path.to_path_buf(),
        source,
    })
}

fn name_file(error: ConfigError, path: &Path) -> ConfigError {
    match error {
        ConfigError::Parse { source, .. } => ConfigError::Parse {
            path: path.to_path_buf(),
            source,
        },
        ConfigError::Invalid(why) => ConfigError::Invalid(format!("{why} (in {})", path.display())),
        other => other,
    }
}

/// The keys a settings file sets, or `None` if there is no such file.
fn settings_layer(path: &Path) -> Result<Option<Value>, ConfigError> {
    let text = match read(path) {
        Ok(text) => text,
        // A dangling symlink is a mistake to report, not an absent file.
        Err(ConfigError::Read { source, .. })
            if source.kind() == std::io::ErrorKind::NotFound
                && path.symlink_metadata().is_err() =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let parse = |source| ConfigError::ParseSettings {
        path: path.to_path_buf(),
        source,
    };
    let value: Value = serde_json::from_str(&text).map_err(parse)?;
    let invalid = |why: String| name_file(ConfigError::Invalid(why), path);
    // serde would also accept an array here and quietly ignore its meaning.
    if !value.is_object() {
        return Err(invalid("the top level must be a JSON object".to_string()));
    }
    // From the text rather than `value`, so errors carry a line and column.
    let config: Config = serde_json::from_str(&text).map_err(parse)?;
    config.validate().map_err(|e| name_file(e, path))?;
    for pointer in SETTINGS_PATHS {
        if let Some(Value::String(dir)) = value.pointer(pointer) {
            let dir = Path::new(dir);
            if !(dir.is_absolute() || dir.starts_with("~")) {
                let key = pointer[1..].replace('/', ".");
                return Err(invalid(format!(
                    "{key} must be an absolute path or start with ~/"
                )));
            }
        }
    }
    Ok(Some(value))
}

/// The keys a TOML file sets.
fn toml_layer(path: &Path) -> Result<Value, ConfigError> {
    let text = read(path)?;
    Config::from_toml(&text).map_err(|e| name_file(e, path))?;
    let table: toml::Table = toml::from_str(&text).map_err(|source| ConfigError::Parse {
        path: path.to_path_buf(),
        source,
    })?;
    serde_json::to_value(table).map_err(|e| name_file(ConfigError::Invalid(e.to_string()), path))
}

/// Set `chats.include` in a settings file, creating the file if needed and
/// keeping every other key. The file is replaced atomically.
pub fn save_include(path: &Path, include: &[String]) -> Result<(), ConfigError> {
    let invalid = |why: &str| name_file(ConfigError::Invalid(why.to_string()), path);
    // Read now rather than trusting an earlier copy, so later edits survive.
    let mut value = settings_layer(path)?.unwrap_or_else(|| Value::Object(Default::default()));
    value
        .as_object_mut()
        .ok_or_else(|| invalid("the top level must be a JSON object"))?
        .entry("chats")
        .or_insert_with(|| Value::Object(Default::default()))
        .as_object_mut()
        .ok_or_else(|| invalid("chats must be a JSON object"))?
        .insert("include".to_string(), include.into());
    let mut text = serde_json::to_string_pretty(&value).map_err(|e| invalid(&e.to_string()))?;
    text.push('\n');
    replace(path, &text).map_err(|source| ConfigError::Write {
        path: path.to_path_buf(),
        source,
    })
}

fn replace(path: &Path, text: &str) -> std::io::Result<()> {
    // Write through a symlink, such as one into a dotfiles repository.
    let target = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if let Some(dir) = target.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = target.with_extension("json.tmp");
    let mut file = std::fs::File::create(&tmp)?;
    if let Ok(old) = std::fs::metadata(&target) {
        file.set_permissions(old.permissions())?;
    }
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&tmp, &target)
}

/// Merge `over` into `base`: tables merge key by key, anything else replaces.
fn overlay(base: &mut Value, over: Value) {
    match (base, over) {
        (Value::Object(base), Value::Object(over)) => {
            for (key, value) in over {
                overlay(base.entry(key).or_insert(Value::Null), value);
            }
        }
        (base, over) => *base = over,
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

    const EXAMPLE: &str = include_str!("../telegram-dl.example.toml");

    #[test]
    fn a_copy_of_the_example_config_overrides_nothing() {
        let table: toml::Table = toml::from_str(EXAMPLE).unwrap();
        for (section, keys) in &table {
            assert!(
                keys.as_table().is_some_and(|t| t.is_empty()),
                "[{section}] sets a key, which would override the user's settings"
            );
        }
        assert_eq!(Config::from_toml(EXAMPLE).unwrap(), Config::default());
    }

    #[test]
    fn every_commented_key_in_the_example_config_is_valid() {
        let uncommented: String = EXAMPLE
            .lines()
            .map(|line| match line.strip_prefix("# ") {
                Some(rest)
                    if rest.split_once(" = ").is_some_and(|(key, _)| {
                        key.chars().all(|c| c.is_ascii_lowercase() || c == '_')
                    }) =>
                {
                    rest
                }
                _ => line,
            })
            .map(|line| format!("{line}\n"))
            .collect();
        let config = Config::from_toml(&uncommented).unwrap();
        assert_eq!(config.output, Output::default());
        assert_eq!(config.rate, Rate::default());
        assert!(config.attachments.max_size.is_some());
        assert!(config.retry.max_attempts.is_some());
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
        let err = Config::load(None, Some(&dir.path().join("nope.toml"))).unwrap_err();
        assert!(matches!(err, ConfigError::Read { .. }));
        assert_eq!(Config::load(None, None).unwrap(), Config::default());
    }

    #[test]
    fn parse_errors_name_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.toml");
        std::fs::write(&path, "[rate\n").unwrap();
        let err = Config::load(None, Some(&path)).unwrap_err();
        assert!(err.to_string().contains("t.toml"), "{err}");
    }

    /// Write the two files and load them. `None` means the file is absent.
    fn layered(settings: Option<&str>, toml_text: Option<&str>) -> Result<Config, ConfigError> {
        let dir = tempfile::tempdir().unwrap();
        let json = dir.path().join("settings.json");
        let file = dir.path().join("t.toml");
        if let Some(text) = settings {
            std::fs::write(&json, text).unwrap();
        }
        if let Some(text) = toml_text {
            std::fs::write(&file, text).unwrap();
        }
        Config::load(Some(&json), toml_text.map(|_| file.as_path()))
    }

    #[test]
    fn the_settings_file_is_optional() {
        assert_eq!(layered(None, None).unwrap(), Config::default());
        assert_eq!(layered(Some("{}"), None).unwrap(), Config::default());
    }

    #[test]
    fn the_settings_file_sets_the_default_output_directory() {
        let config = layered(Some(r#"{"output": {"dir": "/data/tg"}}"#), None).unwrap();
        assert_eq!(config.output_dir(), PathBuf::from("/data/tg"));
        assert_eq!(config.rate, Rate::default());
    }

    #[test]
    fn the_settings_file_takes_every_key_the_toml_file_does() {
        let config = layered(
            Some(
                r#"{
                    "output": {"dir": "~/tg"},
                    "telegram": {"credentials_dir": "~/secrets", "session": "/s/me.sqlite"},
                    "chats": {"include": ["@a"], "exclude": ["b"]},
                    "rate": {"requests_per_second": 0.5, "download_chunks_per_second": 2, "batch_size": 10},
                    "attachments": {"mode": "metadata_only", "max_size": "2KiB", "kinds": ["photo"]},
                    "retry": {"max_attempts": 3, "base_seconds": 2, "cap_seconds": 9, "max_flood_wait_seconds": 60},
                    "debug": {"include_raw": true}
                }"#,
            ),
            None,
        )
        .unwrap();
        assert_eq!(config.output.dir, PathBuf::from("~/tg"));
        assert_eq!(config.chats.include, ["@a"]);
        assert_eq!(config.rate.batch_size, 10);
        assert_eq!(config.attachments.max_size, Some(Size(2048)));
        assert_eq!(config.retry.max_flood_wait_seconds, Some(60));
        assert!(config.debug.include_raw);
    }

    #[test]
    fn a_toml_file_overrides_the_settings_key_by_key() {
        let config = layered(
            Some(
                r#"{
                    "output": {"dir": "/data/tg"},
                    "chats": {"include": ["@a", "@b"]},
                    "rate": {"requests_per_second": 0.5, "batch_size": 10}
                }"#,
            ),
            Some("[chats]\ninclude = [\"@c\"]\n[rate]\nbatch_size = 20\n"),
        )
        .unwrap();
        // Not mentioned in the TOML file: kept from the settings.
        assert_eq!(config.output.dir, PathBuf::from("/data/tg"));
        assert_eq!(config.rate.requests_per_second, 0.5);
        // Mentioned: replaced, lists included.
        assert_eq!(config.rate.batch_size, 20);
        assert_eq!(config.chats.include, ["@c"]);
    }

    #[test]
    fn mistakes_in_the_settings_file_are_reported_with_its_name() {
        for (text, expected) in [
            ("{", "line 1"),
            ("[]", "JSON object"),
            (r#"{"output": {"directory": "/x"}}"#, "directory"),
            (r#"{"telegram": {"api_hash": "x"}}"#, "api_hash"),
            (r#"{"rate": {"batch_size": 0}}"#, "batch_size"),
            (r#"{"output": {"dir": "out"}}"#, "output.dir must be"),
            (r#"{"output": {"dir": ""}}"#, "output.dir must be"),
            (
                r#"{"telegram": {"session": "me.sqlite"}}"#,
                "telegram.session",
            ),
        ] {
            let err = layered(Some(text), None).unwrap_err().to_string();
            assert!(err.contains("settings.json"), "{text}: {err}");
            assert!(err.contains(expected), "{text}: {err}");
        }
    }

    #[test]
    fn a_toml_file_may_still_use_relative_paths() {
        let config = layered(None, Some("[output]\ndir = \"here\"")).unwrap();
        assert_eq!(config.output_dir(), PathBuf::from("here"));
    }

    #[cfg(unix)]
    #[test]
    fn a_settings_link_that_points_nowhere_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let link = dir.path().join("settings.json");
        std::os::unix::fs::symlink(dir.path().join("gone"), &link).unwrap();
        let err = Config::load(Some(&link), None).unwrap_err();
        assert!(matches!(err, ConfigError::Read { .. }), "{err}");
    }

    fn ids(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn saving_a_selection_creates_the_file_and_its_directory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(USER_SETTINGS);
        save_include(&path, &ids(&["-5", "7"])).unwrap();
        let config = Config::load(Some(&path), None).unwrap();
        assert_eq!(config.chats.include, ["-5", "7"]);
    }

    #[test]
    fn saving_a_selection_keeps_every_other_setting() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::write(
            &path,
            r#"{"output": {"dir": "~/tg"}, "chats": {"include": ["1"], "exclude": ["Spam"]},
                "rate": {"batch_size": 10}}"#,
        )
        .unwrap();
        save_include(&path, &ids(&["2"])).unwrap();
        let config = Config::load(Some(&path), None).unwrap();
        assert_eq!(config.chats.include, ["2"]);
        assert_eq!(config.chats.exclude, ["Spam"]);
        assert_eq!(config.output.dir, PathBuf::from("~/tg"));
        assert_eq!(config.rate.batch_size, 10);
        // Defaults are not written out: only what the user or this save set.
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(!text.contains("requests_per_second"), "{text}");
    }

    #[test]
    fn a_file_with_mistakes_is_not_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        for text in ["{ not json", r#"{"outpt": {}}"#, r#"{"chats": []}"#] {
            std::fs::write(&path, text).unwrap();
            assert!(save_include(&path, &ids(&["2"])).is_err(), "{text}");
            assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
        }
    }

    #[cfg(unix)]
    #[test]
    fn saving_keeps_a_symlink_and_the_file_mode() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real.json");
        let link = dir.path().join("settings.json");
        std::fs::write(&real, "{}").unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();

        save_include(&link, &ids(&["2"])).unwrap();
        assert!(link.symlink_metadata().unwrap().file_type().is_symlink());
        assert!(std::fs::read_to_string(&real).unwrap().contains("\"2\""));
        let mode = std::fs::metadata(&real).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn the_settings_file_lives_under_home() {
        assert_eq!(
            user_settings_path(Some("/home/me".into())),
            Some(PathBuf::from("/home/me/.telegram-dl/settings.json"))
        );
        assert_eq!(user_settings_path(Some(PathBuf::new())), None);
        assert_eq!(user_settings_path(None), None);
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
