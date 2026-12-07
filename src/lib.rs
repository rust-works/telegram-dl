//! `telegram-dl` reads Telegram chats as a user account and forwards their
//! contents, as versioned NDJSON events, to a local file sink.
//!
//! The pieces are deliberately small and independent:
//!
//! * [`event`] defines the stable, versioned record written to the sink.
//! * [`source`] produces batches of events (from Telegram, or from a script in
//!   tests); [`sink`] consumes them.
//! * [`state`] holds per-chat checkpoints and the `(chat_id, msg_id)` index.

pub mod backoff;
pub mod cli;
pub mod config;
pub mod event;
pub mod index;
pub mod media;
pub mod picker;
pub mod pipeline;
pub mod progress;
pub mod sink;
pub mod source;
pub mod state;
pub mod status;
pub mod telegram;
pub mod testing;

pub use event::Event;
