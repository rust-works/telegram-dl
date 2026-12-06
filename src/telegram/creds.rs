//! Finding the `api_id` and `api_hash`.
//!
//! Resolution order: the `TELEGRAM_API_ID` and `TELEGRAM_API_HASH` environment
//! variables, then the files `api_id` and `api_hash` in the credentials
//! directory (by default `~/.telegram`). Nothing here is ever written to the
//! repository or printed.

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

pub const ENV_API_ID: &str = "TELEGRAM_API_ID";
pub const ENV_API_HASH: &str = "TELEGRAM_API_HASH";

#[derive(Clone, PartialEq, Eq)]
pub struct Credentials {
    pub api_id: i32,
    pub api_hash: String,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("api_id", &self.api_id)
            .field("api_hash", &"<redacted>")
            .finish()
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CredentialsError {
    #[error(
        "no Telegram credentials found: set {ENV_API_ID} and {ENV_API_HASH}, or put api_id and \
         api_hash files in {0}"
    )]
    NotFound(PathBuf),
    #[error("{ENV_API_ID} and {ENV_API_HASH} must both be set (only one is)")]
    HalfSet,
    #[error("api_id is not a number")]
    BadApiId,
    #[error("api_hash must be 32 hexadecimal characters")]
    BadApiHash,
    #[error("cannot read {path}: {reason}")]
    Unreadable { path: PathBuf, reason: String },
}

/// Credentials plus anything the user should be told about.
#[derive(Debug)]
pub struct Resolved {
    pub credentials: Credentials,
    /// For example: the files are readable by other users.
    pub warnings: Vec<String>,
}

/// The default credentials directory, `~/.telegram`.
pub fn default_dir() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".telegram"))
}

pub fn resolve(dir: &Path) -> Result<Resolved, CredentialsError> {
    resolve_with(dir, |name| std::env::var(name).ok())
}

pub fn resolve_with(
    dir: &Path,
    env: impl Fn(&str) -> Option<String>,
) -> Result<Resolved, CredentialsError> {
    let non_empty = |v: Option<String>| v.filter(|s| !s.trim().is_empty());
    match (non_empty(env(ENV_API_ID)), non_empty(env(ENV_API_HASH))) {
        (Some(id), Some(hash)) => {
            return Ok(Resolved {
                credentials: parse(&id, &hash)?,
                warnings: Vec::new(),
            });
        }
        (None, None) => {}
        _ => return Err(CredentialsError::HalfSet),
    }

    let id_path = dir.join("api_id");
    let hash_path = dir.join("api_hash");
    if !id_path.exists() && !hash_path.exists() {
        return Err(CredentialsError::NotFound(dir.to_path_buf()));
    }
    let read = |path: &Path| {
        fs::read_to_string(path).map_err(|e| CredentialsError::Unreadable {
            path: path.to_path_buf(),
            reason: e.kind().to_string(),
        })
    };
    let credentials = parse(&read(&id_path)?, &read(&hash_path)?)?;

    let mut warnings = Vec::new();
    for path in [dir, id_path.as_path(), hash_path.as_path()] {
        if let Some(mode) = loose_mode(path) {
            warnings.push(format!(
                "{} is accessible by other users (mode {mode:o}); run: chmod {} {}",
                path.display(),
                if path.is_dir() { "700" } else { "600" },
                path.display()
            ));
        }
    }
    Ok(Resolved {
        credentials,
        warnings,
    })
}

fn parse(id: &str, hash: &str) -> Result<Credentials, CredentialsError> {
    let api_id = id
        .trim()
        .parse::<i32>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or(CredentialsError::BadApiId)?;
    let api_hash = hash.trim().to_string();
    if api_hash.len() != 32 || !api_hash.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(CredentialsError::BadApiHash);
    }
    Ok(Credentials { api_id, api_hash })
}

/// The mode bits if group or others have any access, otherwise `None`.
#[cfg(unix)]
fn loose_mode(path: &Path) -> Option<u32> {
    use std::os::unix::fs::PermissionsExt;
    let mode = fs::metadata(path).ok()?.permissions().mode() & 0o777;
    (mode & 0o077 != 0).then_some(mode)
}

#[cfg(not(unix))]
fn loose_mode(_path: &Path) -> Option<u32> {
    None
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    const HASH: &str = "0123456789abcdef0123456789ABCDEF";

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name| map.get(name).cloned()
    }

    fn write_creds(dir: &Path, id: &str, hash: &str) {
        fs::write(dir.join("api_id"), id).unwrap();
        fs::write(dir.join("api_hash"), hash).unwrap();
    }

    #[test]
    fn environment_variables_win_over_files() {
        let dir = tempfile::tempdir().unwrap();
        write_creds(dir.path(), "111\n", HASH);
        let resolved = resolve_with(
            dir.path(),
            env(&[(ENV_API_ID, "222"), (ENV_API_HASH, HASH)]),
        )
        .unwrap();
        assert_eq!(resolved.credentials.api_id, 222);
    }

    #[test]
    fn files_are_read_and_whitespace_is_trimmed() {
        let dir = tempfile::tempdir().unwrap();
        write_creds(dir.path(), "  12345 \n", &format!("{HASH}\n"));
        let resolved = resolve_with(dir.path(), env(&[])).unwrap();
        assert_eq!(resolved.credentials.api_id, 12345);
        assert_eq!(resolved.credentials.api_hash, HASH);
    }

    #[test]
    fn nothing_configured_says_where_it_looked() {
        let dir = tempfile::tempdir().unwrap();
        let err = resolve_with(dir.path(), env(&[])).unwrap_err();
        assert_eq!(err, CredentialsError::NotFound(dir.path().to_path_buf()));
        assert!(err.to_string().contains(ENV_API_ID));
    }

    #[test]
    fn only_one_variable_is_an_error_not_a_silent_fallback() {
        let dir = tempfile::tempdir().unwrap();
        write_creds(dir.path(), "1", HASH);
        assert_eq!(
            resolve_with(dir.path(), env(&[(ENV_API_ID, "1")])).unwrap_err(),
            CredentialsError::HalfSet
        );
    }

    #[test]
    fn malformed_values_are_rejected_without_echoing_them() {
        let dir = tempfile::tempdir().unwrap();
        write_creds(dir.path(), "not a number", HASH);
        assert_eq!(
            resolve_with(dir.path(), env(&[])).unwrap_err(),
            CredentialsError::BadApiId
        );
        write_creds(dir.path(), "-5", HASH);
        assert_eq!(
            resolve_with(dir.path(), env(&[])).unwrap_err(),
            CredentialsError::BadApiId
        );
        write_creds(dir.path(), "5", "tooshort");
        let err = resolve_with(dir.path(), env(&[])).unwrap_err();
        assert_eq!(err, CredentialsError::BadApiHash);
        assert!(!err.to_string().contains("tooshort"));
        write_creds(dir.path(), "5", &"g".repeat(32));
        assert_eq!(
            resolve_with(dir.path(), env(&[])).unwrap_err(),
            CredentialsError::BadApiHash
        );
    }

    #[test]
    fn debug_output_never_contains_the_hash() {
        let creds = Credentials {
            api_id: 1,
            api_hash: HASH.into(),
        };
        assert!(!format!("{creds:?}").contains(HASH));
    }

    #[cfg(unix)]
    #[test]
    fn world_readable_credentials_produce_a_warning() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        write_creds(dir.path(), "1", HASH);
        for name in ["api_id", "api_hash"] {
            fs::set_permissions(dir.path().join(name), fs::Permissions::from_mode(0o644)).unwrap();
        }
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let resolved = resolve_with(dir.path(), env(&[])).unwrap();
        assert_eq!(resolved.warnings.len(), 2, "{:?}", resolved.warnings);
        assert!(resolved.warnings[0].contains("chmod 600"));

        for name in ["api_id", "api_hash"] {
            fs::set_permissions(dir.path().join(name), fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert!(
            resolve_with(dir.path(), env(&[]))
                .unwrap()
                .warnings
                .is_empty()
        );
    }
}
