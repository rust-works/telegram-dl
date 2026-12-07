//! The command line.
//!
//! ```text
//! telegram-dl login                 interactive phone / code / 2FA, writes the session
//! telegram-dl chats                 list dialogs with ids
//! telegram-dl select                choose in a terminal UI what to back-fill
//! telegram-dl backfill [--chat X]   pull history, resumable; --progress for bars
//! telegram-dl run [--chat X]        back-fill anything missing, then follow live updates
//! telegram-dl status                per-chat checkpoint and counts
//! ```

use std::io::IsTerminal;
use std::path::{Path, PathBuf};

use anyhow::Context;
use clap::{Parser, Subcommand};

use crate::backoff::{Pacer, Retrier};
use crate::config::{Config, save_include, user_settings_path};
use crate::picker::{self, Action, Picker};
use crate::pipeline::Pipeline;
use crate::progress::display::{Display, above_bars};
use crate::progress::{ProgressSink, Tracker};
use crate::sink::FileSink;
use crate::sink::file::chat_kind;
use crate::source::{ChatFilter, ChatSource, Dialog, Mode, TelegramApi};
use crate::state::CheckpointStore;
use crate::telegram::api::{ApiOptions, connect};
use crate::telegram::creds;
use crate::telegram::login::{LoginOutcome, StdPrompter, login};

/// Config file looked for in the current directory when `--config` is not given.
pub const DEFAULT_CONFIG: &str = "telegram-dl.toml";

#[derive(Debug, Parser)]
#[command(
    name = "telegram-dl",
    version,
    about = "Back-fill and live-sync Telegram chats, as a user account, to local files",
    long_about = "Back-fill and live-sync Telegram chats, as a user account, to local files.\n\n\
        Automating a user account is a grey area under Telegram's terms of service. Keep the \
        request rate low. The session file grants full access to your account; protect it.",
    after_help = "Defaults, such as where back-fills go, are read from ~/.telegram-dl/settings.json."
)]
pub struct Cli {
    /// Configuration file (default: ./telegram-dl.toml if it exists). Overrides settings.json.
    #[arg(long, short, global = true, env = "TELEGRAM_DL_CONFIG")]
    pub config: Option<PathBuf>,

    /// Output directory (overrides the settings and config files).
    #[arg(long, short, global = true)]
    pub out: Option<PathBuf>,

    /// More logging; repeat for more.
    #[arg(long, short, global = true, action = clap::ArgAction::Count)]
    pub verbose: u8,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Log in with your phone number and store the session.
    Login,
    /// List your chats with their ids.
    Chats,
    /// Tick the chats to back-fill, saved to ~/.telegram-dl/settings.json.
    Select,
    /// Pull history for every chat (or the chosen ones), then stop. Resumable.
    Backfill {
        /// A chat id, @username or title. Repeat to choose several.
        #[arg(long, allow_hyphen_values = true)]
        chat: Vec<String>,
        /// Show a progress bar for each chat instead of logging each batch.
        /// Asks Telegram for each chat's size, one extra request per chat.
        #[arg(long)]
        progress: bool,
    },
    /// Back-fill anything missing, then follow live updates until Ctrl-C.
    Run {
        /// A chat id, @username or title. Repeat to choose several.
        #[arg(long, allow_hyphen_values = true)]
        chat: Vec<String>,
    },
    /// Show per-chat progress and counts from local state.
    Status,
}

/// The config file to use: the explicit one, or `telegram-dl.toml` in `dir`.
pub fn find_config(explicit: Option<&Path>, dir: &Path) -> Option<PathBuf> {
    match explicit {
        Some(path) => Some(path.to_path_buf()),
        None => {
            let default = dir.join(DEFAULT_CONFIG);
            default.is_file().then_some(default)
        }
    }
}

/// `tracing` filter directive for a verbosity count. With progress bars, the
/// line logged for each batch is left out, unless more logging is asked for.
pub fn log_directive(verbose: u8, progress: bool) -> &'static str {
    match verbose {
        0 if progress => "warn,telegram_dl=info,telegram_dl::pipeline=warn",
        0 => "warn,telegram_dl=info",
        1 => "info,telegram_dl=debug",
        _ => "debug,telegram_dl=trace",
    }
}

impl Cli {
    /// Whether this run draws progress bars.
    pub fn shows_progress(&self) -> bool {
        matches!(self.command, Command::Backfill { progress: true, .. })
    }
}

pub async fn run(cli: Cli) -> anyhow::Result<()> {
    let cwd = std::env::current_dir().context("cannot determine the current directory")?;
    let config_path = find_config(cli.config.as_deref(), &cwd);
    let settings = user_settings_path(std::env::var_os("HOME").map(PathBuf::from));
    let config = Config::load(settings.as_deref(), config_path.as_deref())?;
    let out = cli.out.clone().unwrap_or_else(|| config.output_dir());

    match cli.command {
        Command::Login => do_login(&config).await,
        Command::Chats => do_chats(&config).await,
        Command::Select => do_select(&config, settings, config_path).await,
        Command::Backfill { chat, progress } => {
            sync(&config, out, Mode::Backfill, chat, progress).await
        }
        Command::Run { chat } => sync(&config, out, Mode::Follow, chat, false).await,
        Command::Status => do_status(&out).await,
    }
}

fn credentials(config: &Config) -> anyhow::Result<creds::Credentials> {
    let dir = config
        .credentials_dir()
        .context("cannot find the credentials directory; set HOME or telegram.credentials_dir")?;
    let resolved = creds::resolve(&dir)?;
    for warning in &resolved.warnings {
        eprintln!("warning: {warning}");
    }
    Ok(resolved.credentials)
}

fn session_path(config: &Config) -> anyhow::Result<PathBuf> {
    config
        .session_path()
        .context("cannot determine the session path; set HOME or telegram.session")
}

async fn do_login(config: &Config) -> anyhow::Result<()> {
    let creds = credentials(config)?;
    let session = session_path(config)?;
    match login(&creds, &session, &mut StdPrompter).await? {
        LoginOutcome::AlreadyLoggedIn => println!("Already logged in ({}).", session.display()),
        LoginOutcome::SignedIn { name } => {
            println!(
                "Logged in as {name}. Session saved to {}.",
                session.display()
            );
            println!("It grants full access to your account: keep it private.");
        }
    }
    Ok(())
}

async fn list_dialogs(config: &Config) -> anyhow::Result<Vec<Dialog>> {
    let creds = credentials(config)?;
    let mut connected = connect(&creds, &session_path(config)?).await?;
    let outcome = async {
        connected.require_authorized().await?;
        let mut api = connected.api(ApiOptions::default());
        api.dialogs().await.map_err(anyhow::Error::from)
    }
    .await;
    connected.shutdown().await;
    outcome
}

async fn do_chats(config: &Config) -> anyhow::Result<()> {
    for dialog in list_dialogs(config).await? {
        println!(
            "{:>16}  {:<7} {:<24} {}",
            dialog.id,
            chat_kind(dialog.id),
            dialog.username.map(|u| format!("@{u}")).unwrap_or_default(),
            dialog.title.unwrap_or_default(),
        );
    }
    Ok(())
}

async fn do_select(
    config: &Config,
    settings: Option<PathBuf>,
    config_path: Option<PathBuf>,
) -> anyhow::Result<()> {
    if !(std::io::stdin().is_terminal() && std::io::stdout().is_terminal()) {
        anyhow::bail!("select needs an interactive terminal");
    }
    let settings = settings.context("cannot find the settings file; set HOME")?;
    // The selection being edited is the one in the settings file itself.
    let current = Config::load(Some(&settings), None)?.chats.include;

    eprintln!("Fetching your chats...");
    let dialogs = list_dialogs(config).await?;
    if dialogs.is_empty() {
        anyhow::bail!("Telegram listed no chats");
    }
    let mut picker = Picker::new(dialogs, &current, &config.chats.exclude);
    if picker::run(&mut picker).context("the terminal UI failed")? != Action::Save {
        println!("Nothing saved.");
        return Ok(());
    }

    let selection = picker.selection();
    save_include(&settings, &selection)?;
    println!("Saved {} chats to {}.", picker.chosen(), settings.display());
    if !picker.unmatched().is_empty() {
        println!(
            "Kept entries that match none of your chats: {}",
            picker.unmatched().join(", ")
        );
    }
    for dialog in picker.also_matched() {
        println!(
            "warning: chat {} is also included, because its id shares digits with a ticked one",
            dialog.id
        );
    }
    let effective = Config::load(Some(&settings), config_path.as_deref())?;
    match config_path {
        Some(path) if effective.chats.include != selection => println!(
            "warning: {} sets chats.include, which overrides this selection. \
             Remove that line to use it.",
            path.display()
        ),
        _ => println!("Run `telegram-dl backfill` to download them."),
    }
    Ok(())
}

async fn do_status(out: &Path) -> anyhow::Result<()> {
    let chats = crate::status::collect(out).await?;
    print!("{}", crate::status::render(&chats));
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    above_bars(|| {
        eprintln!(
            "Stopping... (work in progress is safe to interrupt; press Ctrl-C again to quit immediately)"
        )
    });
    tokio::spawn(async {
        let _ = tokio::signal::ctrl_c().await;
        std::process::exit(130);
    });
}

async fn sync(
    config: &Config,
    out: PathBuf,
    mode: Mode,
    chats: Vec<String>,
    progress: bool,
) -> anyhow::Result<()> {
    let creds = credentials(config)?;
    let mut connected = connect(&creds, &session_path(config)?).await?;
    connected.require_authorized().await?;

    let include = if chats.is_empty() {
        config.chats.include.clone()
    } else {
        chats
    };
    let filter = ChatFilter::new(&include, &config.chats.exclude);

    let api = connected.api(ApiOptions {
        filter: filter.clone(),
        out_dir: out.clone(),
        attachments: config.attachment_policy(),
        download_chunks_per_second: config.rate.download_chunks_per_second,
        retry: config.retry_policy(),
        include_raw: config.debug.include_raw,
    });
    let sink = FileSink::open(&out).await?;
    let store = CheckpointStore::load(out.join("state").join("checkpoint.json"))?;
    let mut source = ChatSource::new(api, mode, store.snapshot())
        .with_pacer(Pacer::per_second(config.rate.requests_per_second)?)
        .with_filter(filter)
        .with_index(sink.index().clone())
        .with_batch_size(config.rate.batch_size);
    let tracker = progress.then(Tracker::default);
    if let Some(tracker) = &tracker {
        source = source.with_progress(tracker.clone());
    }
    let index = sink.index().clone();
    let sink = ProgressSink::new(sink, index, tracker.clone());
    let mut pipeline = Pipeline::new(source, sink, store, Retrier::new(config.retry_policy()));

    if mode == Mode::Follow {
        eprintln!("Following live updates. Press Ctrl-C to stop.");
    }
    let display = tracker.map(Display::start);
    let result = pipeline.run(shutdown_signal()).await;
    if let Some(display) = display {
        display.stop();
    }
    let stats = pipeline.source.stats();
    connected.shutdown().await;

    let summary = result?;
    println!(
        "{}: {} batches, {} events written, {} duplicates skipped.",
        if summary.interrupted {
            "Stopped"
        } else {
            "Done"
        },
        summary.batches,
        summary.written,
        summary.duplicates
    );
    if stats.skipped_chats > 0 {
        println!(
            "{} chats were skipped because Telegram refused access (see the log).",
            stats.skipped_chats
        );
    }
    if stats.unresolved_deletes > 0 {
        println!(
            "{} deleted messages could not be matched to a chat (not seen by this tool).",
            stats.unresolved_deletes
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("telegram-dl").chain(args.iter().copied())).unwrap()
    }

    #[test]
    fn the_command_line_definition_is_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn every_command_parses() {
        assert!(matches!(parse(&["login"]).command, Command::Login));
        assert!(matches!(parse(&["chats"]).command, Command::Chats));
        assert!(matches!(parse(&["select"]).command, Command::Select));
        assert!(matches!(parse(&["status"]).command, Command::Status));
        assert!(matches!(parse(&["run"]).command, Command::Run { chat } if chat.is_empty()));
    }

    #[test]
    fn chat_can_be_repeated_and_global_flags_go_anywhere() {
        let cli = parse(&[
            "backfill", "--chat", "@news", "--chat", "-1001234", "-vv", "--out", "/tmp/x",
        ]);
        let Command::Backfill { chat, .. } = cli.command else {
            panic!()
        };
        assert_eq!(chat, ["@news", "-1001234"]);
        assert_eq!(cli.verbose, 2);
        assert_eq!(cli.out, Some(PathBuf::from("/tmp/x")));
    }

    #[test]
    fn unknown_commands_and_missing_commands_are_rejected() {
        assert!(Cli::try_parse_from(["telegram-dl", "frobnicate"]).is_err());
        assert!(Cli::try_parse_from(["telegram-dl"]).is_err());
    }

    #[test]
    fn config_discovery_prefers_the_explicit_path_then_the_local_file() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(find_config(None, dir.path()), None);
        std::fs::write(dir.path().join(DEFAULT_CONFIG), "").unwrap();
        assert_eq!(
            find_config(None, dir.path()),
            Some(dir.path().join(DEFAULT_CONFIG))
        );
        assert_eq!(
            find_config(Some(Path::new("/elsewhere.toml")), dir.path()),
            Some(PathBuf::from("/elsewhere.toml"))
        );
    }

    #[test]
    fn progress_is_off_unless_asked_for() {
        assert!(!parse(&["backfill"]).shows_progress());
        assert!(parse(&["backfill", "--progress"]).shows_progress());
        assert!(parse(&["backfill", "--progress", "--chat", "-5"]).shows_progress());
        assert!(Cli::try_parse_from(["telegram-dl", "status", "--progress"]).is_err());
    }

    #[test]
    fn verbosity_maps_to_a_log_filter() {
        assert!(log_directive(0, false).contains("telegram_dl=info"));
        assert!(!log_directive(0, false).contains("pipeline"));
        assert!(log_directive(1, false).contains("debug"));
        assert!(log_directive(5, false).contains("trace"));
        // The bars replace the line per batch, not warnings or -v.
        assert!(log_directive(0, true).contains("telegram_dl::pipeline=warn"));
        assert!(!log_directive(1, true).contains("pipeline"));
    }
}
