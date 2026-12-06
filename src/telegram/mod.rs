//! The `grammers` adapter: everything that actually talks to Telegram.
//!
//! This module is intentionally thin. The logic that matters (checkpoints,
//! resuming, delete resolution) lives above [`crate::source::TelegramApi`] and
//! is tested against a fake; what is here converts wire types and downloads
//! files, and can only be fully exercised against a live account.

pub mod api;
pub mod convert;
pub mod creds;
pub mod error;
pub mod login;

pub use api::{ApiOptions, Connected, GrammersApi, connect};
pub use creds::Credentials;
