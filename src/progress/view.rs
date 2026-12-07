//! Turning a [`Snapshot`] into lines of text.

use std::time::Duration;

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::{Chat, Snapshot, State};

// Chosen so that the lines fit in 80 columns.
const TITLE_WIDTH: usize = 20;
const BAR_WIDTH: usize = 16;
/// A batch full of large files can take minutes. Past this, say how long it has
/// been, so a slow download does not look like a hang.
const QUIET: Duration = Duration::from_secs(10);

/// `12400` as `12,400`.
fn grouped(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// A title cut or padded to exactly [`TITLE_WIDTH`] columns.
fn title_column(chat: &Chat) -> String {
    let title: String = match &chat.title {
        // Other people's text: keep control characters off the terminal.
        Some(t) => t.chars().filter(|c| !c.is_control()).collect(),
        None => chat.id.to_string(),
    };
    let mut out = title.clone();
    if title.width() > TITLE_WIDTH {
        out.clear();
        let mut used = 0;
        for c in title.chars() {
            used += c.width().unwrap_or(0);
            if used > TITLE_WIDTH - 1 {
                break;
            }
            out.push(c);
        }
        out.push('…');
    }
    let pad = TITLE_WIDTH.saturating_sub(out.width());
    out + &" ".repeat(pad)
}

fn bar(got: u64, all: u64) -> String {
    let filled = match all {
        0 => 0,
        _ => (got.min(all) as u128 * BAR_WIDTH as u128 / all as u128) as usize,
    };
    format!("[{}{}]", "█".repeat(filled), "░".repeat(BAR_WIDTH - filled))
}

/// Rounded down, and never 100% before the work is known to be finished.
fn percent(got: u64, all: u64) -> u64 {
    match all {
        0 => 0,
        _ => (got.min(all) as u128 * 100 / all as u128).min(99) as u64,
    }
}

fn chat_line(chat: &Chat, quiet_for: Duration) -> String {
    let title = title_column(chat);
    if chat.state == State::Done {
        let full = bar(1, 1);
        let archived = grouped(chat.archived);
        return format!("{title} {full}  done  {archived}");
    }
    let note = match chat.state {
        State::Waiting => "waiting".to_string(),
        State::Skipped => "no access".to_string(),
        State::Active if quiet_for >= QUIET => {
            // How long since anything was saved. Kept short to fit the line.
            match quiet_for.as_secs() {
                secs @ ..600 => format!("working {secs}s"),
                secs => format!("working {}m", secs / 60),
            }
        }
        State::Active => "downloading".to_string(),
        State::Done => unreachable!("handled above"),
    };
    match chat.total {
        Some(total) => format!(
            "{title} {}  {:>3}%  {} / {}  {note}",
            bar(chat.archived, total),
            percent(chat.archived, total),
            grouped(chat.archived),
            grouped(total),
        ),
        None => format!(
            "{title} {}     ?  {} / ?  {note}",
            bar(0, 1),
            grouped(chat.archived),
        ),
    }
}

/// Totals over the chats that can be measured.
pub fn overall_line(snapshot: &Snapshot) -> String {
    let (mut got, mut all, mut done, mut unknown) = (0u64, 0u64, 0usize, 0usize);
    let chats: Vec<&Chat> = snapshot
        .chats
        .iter()
        .filter(|c| c.state != State::Skipped)
        .collect();
    for chat in &chats {
        match (chat.state, chat.total) {
            // Finished is finished, whatever Telegram's count said.
            (State::Done, _) => {
                done += 1;
                got += chat.archived;
                all += chat.archived;
            }
            (_, Some(total)) => {
                got += chat.archived.min(total);
                all += total;
            }
            (_, None) => unknown += 1,
        }
    }
    let complete = !chats.is_empty() && done == chats.len();
    let pct = if complete { 100 } else { percent(got, all) };
    let filled = if complete { bar(1, 1) } else { bar(got, all) };
    let title = format!("{:<TITLE_WIDTH$}", "Overall");
    let mut line = format!(
        "{title} {filled}  {pct:>3}%  {} / {}  {done}/{} done",
        grouped(got),
        grouped(all),
        chats.len(),
    );
    if unknown > 0 {
        line.push_str(&format!(", {unknown} uncounted"));
    }
    line
}

/// One line per chat, at most `max_rows` of them around the one being worked
/// on, then a note of what is not shown, then the overall line.
pub fn render(snapshot: &Snapshot, max_rows: usize, quiet_for: Duration) -> Vec<String> {
    let chats = &snapshot.chats;
    let rows = max_rows.max(1).min(chats.len());
    let focus = chats
        .iter()
        .position(|c| c.state == State::Active)
        .or_else(|| chats.iter().position(|c| c.state == State::Waiting))
        .unwrap_or(chats.len().saturating_sub(1));
    let start = focus.saturating_sub(2).min(chats.len() - rows);
    let shown = start..start + rows;

    let mut lines: Vec<String> = chats[shown.clone()]
        .iter()
        .map(|c| chat_line(c, quiet_for))
        .collect();
    if rows < chats.len() {
        let hidden = |state| {
            chats
                .iter()
                .enumerate()
                .filter(|(i, c)| !shown.contains(i) && c.state == state)
                .count()
        };
        let parts: Vec<String> = [
            (State::Done, "done"),
            (State::Waiting, "waiting"),
            (State::Skipped, "skipped"),
        ]
        .into_iter()
        .filter_map(|(state, word)| {
            let n = hidden(state);
            (n > 0).then(|| format!("{n} {word}"))
        })
        .collect();
        lines.push(format!("… not shown: {}", parts.join(", ")));
    }
    lines.push(overall_line(snapshot));
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: Duration = Duration::ZERO;

    fn chat(id: i64, title: &str, archived: u64, total: Option<u64>, state: State) -> Chat {
        Chat {
            id,
            title: Some(title.into()),
            total,
            archived,
            state,
        }
    }

    fn snapshot(chats: Vec<Chat>) -> Snapshot {
        Snapshot {
            chats,
            finished: false,
        }
    }

    #[test]
    fn numbers_are_grouped_in_threes() {
        assert_eq!(grouped(0), "0");
        assert_eq!(grouped(999), "999");
        assert_eq!(grouped(1000), "1,000");
        assert_eq!(grouped(1234567), "1,234,567");
    }

    #[test]
    fn each_state_reads_clearly() {
        let lines = render(
            &snapshot(vec![
                chat(1, "Family", 12_400, Some(20_300), State::Active),
                chat(2, "Mum", 3_120, Some(3_120), State::Done),
                chat(3, "Book Club", 0, Some(8_750), State::Waiting),
                chat(4, "Gone", 5, None, State::Skipped),
                chat(5, "New", 0, None, State::Waiting),
            ]),
            10,
            NOW,
        );
        assert_eq!(lines.len(), 6);
        assert!(lines[0].starts_with("Family   "), "{}", lines[0]);
        assert!(lines[0].contains("[█████████░░░░░░░]   61%  12,400 / 20,300  downloading"));
        assert!(lines[1].contains("[████████████████]  done  3,120"));
        assert!(lines[2].contains("  0%  0 / 8,750  waiting"));
        assert!(lines[3].contains("5 / ?  no access"));
        assert!(lines[4].contains("?  0 / ?  waiting"));
        // 12,400 + 3,120 + 0 of 20,300 + 3,120 + 8,750; skipped left out.
        assert!(
            lines[5].contains("48%  15,520 / 32,170  1/4 done, 1 uncounted"),
            "{}",
            lines[5]
        );
    }

    #[test]
    fn a_hundred_percent_waits_for_done() {
        // Telegram's count can be lower than what is archived, after deletes.
        let mut chats = vec![chat(1, "a", 120, Some(100), State::Active)];
        let lines = render(&snapshot(chats.clone()), 10, NOW);
        assert!(lines[0].contains(" 99%"), "{}", lines[0]);
        assert!(lines[1].contains(" 99%  100 / 100"), "{}", lines[1]);

        chats[0].state = State::Done;
        let lines = render(&snapshot(chats), 10, NOW);
        assert!(lines[0].contains("done  120"));
        assert!(lines[1].contains("100%  120 / 120  1/1 done"));
    }

    #[test]
    fn a_long_quiet_spell_is_explained() {
        let s = snapshot(vec![chat(1, "a", 1, Some(10), State::Active)]);
        assert!(render(&s, 5, Duration::from_secs(9))[0].ends_with("downloading"));
        assert!(render(&s, 5, Duration::from_secs(75))[0].ends_with("working 75s"));
        assert!(render(&s, 5, Duration::from_secs(3600))[0].ends_with("working 60m"));
    }

    #[test]
    fn a_long_list_shows_a_window_around_the_active_chat() {
        let chats = (0..30)
            .map(|i| {
                let state = match i {
                    0..10 => State::Done,
                    10 => State::Active,
                    _ => State::Waiting,
                };
                chat(i, &format!("chat{i:02}"), 0, Some(5), state)
            })
            .collect();
        let lines = render(&snapshot(chats), 6, NOW);
        assert_eq!(lines.len(), 8);
        assert!(lines[0].starts_with("chat08"), "{}", lines[0]);
        assert!(lines[2].starts_with("chat10"));
        assert!(lines[5].starts_with("chat13"));
        assert_eq!(lines[6], "… not shown: 8 done, 16 waiting");
    }

    #[test]
    fn titles_line_up_whatever_is_in_them() {
        for title in [
            "",
            "a",
            "No man's KFC 🍗",
            &"漢".repeat(40),
            &"x".repeat(80),
            "a\x1b[2J\nb",
        ] {
            let column = title_column(&chat(1, title, 0, None, State::Waiting));
            // A wide character that does not fit leaves one column spare.
            assert_eq!(column.width(), TITLE_WIDTH, "{title:?}: {column:?}");
            assert!(!column.contains(['\x1b', '\n']));
        }
        let untitled = Chat {
            title: None,
            ..chat(-42, "", 0, None, State::Waiting)
        };
        assert!(title_column(&untitled).starts_with("-42"));
    }

    #[test]
    fn lines_with_large_numbers_fit_an_80_column_terminal() {
        let s = snapshot(vec![
            chat(1, &"x".repeat(80), 123_456, Some(987_654), State::Active),
            chat(2, "b", 0, None, State::Skipped),
            chat(3, "c", 234_567, Some(987_654), State::Waiting),
        ]);
        for quiet in [0, 599, 5000] {
            for line in render(&s, 10, Duration::from_secs(quiet)) {
                assert!(line.width() <= 80, "{}: {line}", line.width());
            }
        }
    }

    #[test]
    fn no_chats_is_just_an_empty_overall_line() {
        let lines = render(&Snapshot::default(), 10, NOW);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("0/0 done"));
    }
}
