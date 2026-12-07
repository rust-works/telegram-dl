//! Runs the real binary for the commands that need no network.

use std::path::Path;
use std::process::{Command, Output};

use telegram_dl::sink::{FileSink, Sink};
use telegram_dl::state::{ChatCheckpoint, CheckpointStore};
use telegram_dl::testing::{delete_event, edit_event, message_event};

fn bin(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_telegram-dl"));
    cmd.env("HOME", home)
        .env_remove("TELEGRAM_API_ID")
        .env_remove("TELEGRAM_API_HASH")
        .env_remove("TELEGRAM_DL_CONFIG")
        .env_remove("RUST_LOG")
        .current_dir(home);
    cmd
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn run(cmd: &mut Command) -> Output {
    cmd.output().expect("the binary runs")
}

#[test]
fn help_lists_every_command_and_the_terms_of_service_warning() {
    let home = tempfile::tempdir().unwrap();
    let out = run(bin(home.path()).arg("--help"));
    assert!(out.status.success());
    let help = text(&out.stdout);
    for command in ["login", "chats", "select", "backfill", "run", "status"] {
        assert!(help.contains(command), "missing {command}:\n{help}");
    }
    assert!(help.contains("terms of service"));
}

#[tokio::test]
async fn status_reports_an_archive_without_touching_the_network() {
    let home = tempfile::tempdir().unwrap();
    let archive = home.path().join("archive");
    let mut sink = FileSink::open(&archive).await.unwrap();
    sink.write(&[
        message_event(7, 1),
        message_event(7, 2),
        edit_event(7, 2, 500),
        delete_event(7, &[1]),
    ])
    .await
    .unwrap();
    sink.flush().await.unwrap();
    let mut store = CheckpointStore::load(archive.join("state/checkpoint.json")).unwrap();
    store.apply(&[(
        7,
        ChatCheckpoint {
            oldest_msg_id: Some(1),
            newest_msg_id: Some(2),
            backfill_complete: true,
            catch_up: None,
        },
    )]);
    store.save().unwrap();
    drop(sink);

    let out = run(bin(home.path()).args(["status", "--out"]).arg(&archive));
    assert!(out.status.success(), "{}", text(&out.stderr));
    let report = text(&out.stdout);
    assert!(report.contains("Chat 7"), "{report}");
    assert!(report.contains("complete, ids 1..2"), "{report}");
    assert!(
        report.contains("2 messages, 1 edits, 1 deletes"),
        "{report}"
    );
}

#[test]
fn status_on_a_missing_archive_fails_with_a_clear_message_and_creates_nothing() {
    let home = tempfile::tempdir().unwrap();
    let missing = home.path().join("nope");
    let out = run(bin(home.path()).args(["status", "--out"]).arg(&missing));
    assert!(!out.status.success());
    assert!(
        text(&out.stderr).contains("no archive found"),
        "{}",
        text(&out.stderr)
    );
    assert!(!missing.exists());
}

#[test]
fn a_tilde_in_the_output_directory_means_home() {
    let home = tempfile::tempdir().unwrap();
    let work = home.path().join("work");
    std::fs::create_dir(&work).unwrap();
    std::fs::write(
        work.join("telegram-dl.toml"),
        "[output]\ndir = \"~/archive\"\n",
    )
    .unwrap();
    // `status` names the directory it looked in when there is no archive.
    let out = run(bin(home.path()).current_dir(&work).arg("status"));
    let err = text(&out.stderr);
    let expected = home.path().join("archive");
    assert!(err.contains(&expected.display().to_string()), "{err}");
}

fn write_settings(home: &Path, json: &str) {
    let dir = home.join(".telegram-dl");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("settings.json"), json).unwrap();
}

/// The directory `status` looked in, read from its "no archive" error.
fn assert_looked_in(cmd: &mut Command, expected: &Path) {
    let err = text(&run(cmd.arg("status")).stderr);
    let message = format!("no archive found at {}", expected.display());
    assert!(err.contains(&message), "wanted `{message}`, got: {err}");
}

#[test]
fn settings_in_home_choose_the_output_directory_unless_overridden() {
    let home = tempfile::tempdir().unwrap();
    let work = home.path().join("work");
    std::fs::create_dir(&work).unwrap();
    write_settings(home.path(), r#"{"output": {"dir": "~/from-settings"}}"#);
    let at_work = || {
        let mut cmd = bin(home.path());
        cmd.current_dir(&work);
        cmd
    };

    assert_looked_in(&mut at_work(), &home.path().join("from-settings"));

    // A config file that says nothing about the output leaves the setting alone.
    std::fs::write(work.join("telegram-dl.toml"), "[rate]\nbatch_size = 5\n").unwrap();
    assert_looked_in(&mut at_work(), &home.path().join("from-settings"));

    std::fs::write(
        work.join("telegram-dl.toml"),
        "[output]\ndir = \"from-toml\"\n",
    )
    .unwrap();
    assert_looked_in(&mut at_work(), Path::new("from-toml"));

    assert_looked_in(
        at_work().args(["--out", "from-flag"]),
        Path::new("from-flag"),
    );
}

#[test]
fn a_bad_settings_file_stops_the_command_and_is_named() {
    let home = tempfile::tempdir().unwrap();
    write_settings(home.path(), r#"{"output": {"dirr": "/x"}}"#);
    let out = run(bin(home.path()).arg("backfill"));
    assert!(!out.status.success());
    let err = text(&out.stderr);
    assert!(
        err.contains("settings.json") && err.contains("dirr"),
        "{err}"
    );
}

#[test]
fn select_without_a_terminal_says_so_and_changes_nothing() {
    let home = tempfile::tempdir().unwrap();
    let json = r#"{"chats": {"include": ["7"]}}"#;
    write_settings(home.path(), json);
    // The test harness gives the child pipes, not a terminal.
    let out = run(bin(home.path()).arg("select"));
    assert!(!out.status.success());
    let err = text(&out.stderr);
    assert!(err.contains("interactive terminal"), "{err}");
    let saved = std::fs::read_to_string(home.path().join(".telegram-dl/settings.json")).unwrap();
    assert_eq!(saved, json);
}

#[test]
fn commands_that_need_telegram_explain_missing_credentials() {
    let home = tempfile::tempdir().unwrap();
    for command in ["login", "chats", "backfill", "run"] {
        let out = run(bin(home.path()).arg(command));
        assert!(!out.status.success(), "{command}");
        let err = text(&out.stderr);
        assert!(
            err.contains("no Telegram credentials found"),
            "{command}: {err}"
        );
        assert!(err.contains("TELEGRAM_API_ID"), "{command}: {err}");
        // Nothing sensitive or half-made is left behind.
        assert!(!home.path().join(".telegram").exists(), "{command}");
    }
}

#[test]
fn a_bad_config_file_is_reported_with_its_name() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("telegram-dl.toml"),
        "[attachments]\nmax_sise = 1\n",
    )
    .unwrap();
    let out = run(bin(home.path()).arg("status"));
    assert!(!out.status.success());
    let err = text(&out.stderr);
    assert!(
        err.contains("telegram-dl.toml") && err.contains("max_sise"),
        "{err}"
    );
}

#[test]
fn credentials_in_the_environment_are_validated_before_any_connection() {
    let home = tempfile::tempdir().unwrap();
    let out = run(bin(home.path())
        .env("TELEGRAM_API_ID", "12345")
        .env("TELEGRAM_API_HASH", "not-a-hash")
        .arg("chats"));
    assert!(!out.status.success());
    let err = text(&out.stderr);
    assert!(err.contains("32 hexadecimal"), "{err}");
    assert!(!err.contains("not-a-hash"), "the value must not be echoed");
}
