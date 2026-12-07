//! The terminal UI of `telegram-dl select`: tick the chats to back-fill.
//!
//! [`Picker`] is plain state driven by key presses and drawn onto a frame, so it
//! is tested without a terminal. [`run`] is the small loop that connects it to
//! one.

use std::io;

use ratatui::Frame;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Modifier, Style};
use ratatui::text::Line;
use ratatui::widgets::{List, ListItem, ListState};

use crate::sink::file::chat_kind;
use crate::source::{ChatFilter, Dialog};

struct Row {
    dialog: Dialog,
    selected: bool,
    /// Matched by `chats.exclude`, which wins over any selection.
    excluded: bool,
}

/// What the caller should do after a key press.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Continue,
    Save,
    Quit,
}

pub struct Picker {
    rows: Vec<Row>,
    /// Include entries that match no listed chat. They are kept as they are.
    unmatched: Vec<String>,
    exclude: Vec<String>,
    initial: Vec<bool>,
    /// Whether there was no selection to begin with.
    unrestricted: bool,
    query: String,
    searching: bool,
    /// Position within the visible rows.
    list: ListState,
    page: usize,
    message: Option<&'static str>,
    discard_armed: bool,
}

const NOTHING_SELECTED: &str =
    "Tick at least one chat: an empty selection would back-fill every chat.";
const UNSAVED: &str = "Unsaved changes. Press q or Esc again to discard them.";

fn matches(entry: &str, dialog: &Dialog) -> bool {
    ChatFilter::new(&[entry], &[]).allows(dialog)
}

/// Chat titles are other people's text: keep control characters off the terminal.
fn printable(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

impl Picker {
    /// `include` is the current selection (empty means none yet) and `exclude`
    /// the exclude list in force.
    pub fn new(dialogs: Vec<Dialog>, include: &[String], exclude: &[String]) -> Self {
        let unmatched = include
            .iter()
            .filter(|entry| !dialogs.iter().any(|d| matches(entry, d)))
            .cloned()
            .collect();
        let rows: Vec<Row> = dialogs
            .into_iter()
            .map(|dialog| Row {
                selected: include.iter().any(|entry| matches(entry, &dialog)),
                excluded: exclude.iter().any(|entry| matches(entry, &dialog)),
                dialog,
            })
            .collect();
        Self {
            initial: rows.iter().map(|r| r.selected).collect(),
            unrestricted: include.is_empty(),
            list: ListState::default().with_selected((!rows.is_empty()).then_some(0)),
            rows,
            unmatched,
            exclude: exclude.to_vec(),
            query: String::new(),
            searching: false,
            page: 10,
            message: None,
            discard_armed: false,
        }
    }

    /// The include list to save: ticked chats by id, which never changes, then
    /// the entries that matched nothing.
    pub fn selection(&self) -> Vec<String> {
        self.rows
            .iter()
            .filter(|r| r.selected)
            .map(|r| r.dialog.id.to_string())
            .chain(self.unmatched.iter().cloned())
            .collect()
    }

    /// How many chats a back-fill of this selection is meant to cover.
    pub fn chosen(&self) -> usize {
        self.rows
            .iter()
            .filter(|r| r.selected && !r.excluded)
            .count()
    }

    pub fn unmatched(&self) -> &[String] {
        &self.unmatched
    }

    /// Chats the saved list would also match although they are not ticked. A
    /// user id can equal the bare id of a channel, which an include accepts.
    pub fn also_matched(&self) -> Vec<&Dialog> {
        let filter = ChatFilter::new(&self.selection(), &self.exclude);
        self.rows
            .iter()
            .filter(|r| !r.selected && filter.allows(&r.dialog))
            .map(|r| &r.dialog)
            .collect()
    }

    fn changed(&self) -> bool {
        self.rows
            .iter()
            .map(|r| r.selected)
            .ne(self.initial.iter().copied())
    }

    /// Indices of the rows matching the search.
    fn visible(&self) -> Vec<usize> {
        let query = self.query.to_lowercase();
        self.rows
            .iter()
            .enumerate()
            .filter(|(_, r)| {
                let d = &r.dialog;
                query.is_empty()
                    || d.id.to_string().contains(&query)
                    || [&d.title, &d.username]
                        .into_iter()
                        .flatten()
                        .any(|text| text.to_lowercase().contains(&query))
            })
            .map(|(i, _)| i)
            .collect()
    }

    fn move_to(&mut self, position: usize) {
        let count = self.visible().len();
        self.list
            .select((count > 0).then(|| position.min(count - 1)));
    }

    fn move_by(&mut self, delta: isize) {
        let at = self.list.selected().unwrap_or(0);
        self.move_to(at.saturating_add_signed(delta));
    }

    fn toggle_current(&mut self) {
        let visible = self.visible();
        if let Some(&i) = self.list.selected().and_then(|at| visible.get(at)) {
            let row = &mut self.rows[i];
            if row.excluded {
                self.message = Some("That chat is in chats.exclude, which wins over a selection.");
            } else {
                row.selected = !row.selected;
            }
        }
    }

    /// Tick every chat shown, or untick them all if they already are.
    fn toggle_visible(&mut self) {
        let visible: Vec<usize> = self
            .visible()
            .into_iter()
            .filter(|&i| !self.rows[i].excluded)
            .collect();
        let on = !visible.iter().all(|&i| self.rows[i].selected);
        for i in visible {
            self.rows[i].selected = on;
        }
    }

    pub fn on_key(&mut self, key: KeyEvent) -> Action {
        if key.kind == KeyEventKind::Release {
            return Action::Continue;
        }
        // Raw mode delivers Ctrl-C as a key, not a signal.
        if key.modifiers.contains(KeyModifiers::CONTROL) {
            return match key.code {
                KeyCode::Char('c') => Action::Quit,
                _ => Action::Continue,
            };
        }
        self.message = None;
        let discard_armed = std::mem::take(&mut self.discard_armed);
        let page = self.page.max(1) as isize;
        match key.code {
            KeyCode::Up => self.move_by(-1),
            KeyCode::Down => self.move_by(1),
            KeyCode::PageUp => self.move_by(-page),
            KeyCode::PageDown => self.move_by(page),
            KeyCode::Home => self.move_to(0),
            KeyCode::End => self.move_to(usize::MAX),
            code if self.searching => match code {
                KeyCode::Char(c) => {
                    self.query.push(c);
                    self.move_to(0);
                }
                KeyCode::Backspace => {
                    self.query.pop();
                    self.move_to(0);
                }
                KeyCode::Enter => self.searching = false,
                KeyCode::Esc => {
                    self.searching = false;
                    self.query.clear();
                    self.move_to(0);
                }
                _ => {}
            },
            KeyCode::Char('k') => self.move_by(-1),
            KeyCode::Char('j') => self.move_by(1),
            KeyCode::Char(' ') => self.toggle_current(),
            KeyCode::Char('a') => self.toggle_visible(),
            KeyCode::Char('/') => self.searching = true,
            KeyCode::Enter => {
                if self.chosen() > 0 {
                    return Action::Save;
                }
                self.message = Some(NOTHING_SELECTED);
            }
            KeyCode::Esc if !self.query.is_empty() => {
                self.query.clear();
                self.move_to(0);
            }
            KeyCode::Esc | KeyCode::Char('q') => {
                if discard_armed || !self.changed() {
                    return Action::Quit;
                }
                self.discard_armed = true;
                self.message = Some(UNSAVED);
            }
            _ => {}
        }
        Action::Continue
    }

    pub fn render(&mut self, frame: &mut Frame) {
        let [header, body, status, help] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Min(1),
            Constraint::Length(1),
            Constraint::Length(1),
        ])
        .areas(frame.area());
        self.page = usize::from(body.height);

        let mut title = format!(
            "Chats to back-fill: {} of {} ticked",
            self.chosen(),
            self.rows.len()
        );
        if self.unrestricted && self.chosen() == 0 {
            title.push_str("  (no selection yet: back-fill takes every chat)");
        }
        frame.render_widget(
            Line::styled(title, Style::new().add_modifier(Modifier::BOLD)),
            header,
        );

        let items: Vec<ListItem> = self
            .visible()
            .into_iter()
            .map(|i| {
                let row = &self.rows[i];
                let mark = match (row.excluded, row.selected) {
                    (true, _) => "[-]",
                    (false, true) => "[x]",
                    (false, false) => "[ ]",
                };
                let d = &row.dialog;
                // The title goes last: wide characters in it cannot skew columns.
                let mut line = format!(
                    "{mark} {:<7} {:>15}  {}",
                    chat_kind(d.id),
                    d.id,
                    printable(d.title.as_deref().unwrap_or("(untitled)")),
                );
                if let Some(user) = &d.username {
                    line.push_str(&format!("  @{}", printable(user)));
                }
                if row.excluded {
                    line.push_str("  (excluded)");
                }
                ListItem::new(line)
            })
            .collect();
        let list = List::new(items)
            .highlight_symbol("> ")
            .highlight_style(Style::new().add_modifier(Modifier::REVERSED));
        frame.render_stateful_widget(list, body, &mut self.list);

        let line = match self.message {
            Some(message) => message.to_string(),
            None if self.searching => format!("Search: {}_", self.query),
            None if !self.query.is_empty() => format!("Showing matches for: {}", self.query),
            None => String::new(),
        };
        frame.render_widget(Line::from(line), status);

        let keys = if self.searching {
            "type to search   Enter keep results   Esc clear"
        } else {
            "↑↓ move  Space tick  a all shown  / search  Enter save  q quit"
        };
        frame.render_widget(
            Line::styled(keys, Style::new().add_modifier(Modifier::DIM)),
            help,
        );
    }
}

/// Show the picker until the user saves or quits. The terminal is restored
/// either way, including after a panic.
pub fn run(picker: &mut Picker) -> io::Result<Action> {
    let mut terminal = ratatui::try_init()?;
    let outcome = loop {
        if let Err(error) = terminal.draw(|frame| picker.render(frame)) {
            break Err(error);
        }
        match event::read() {
            Ok(Event::Key(key)) => match picker.on_key(key) {
                Action::Continue => {}
                done => break Ok(done),
            },
            // A resize needs only the redraw at the top of the loop.
            Ok(_) => {}
            Err(error) => break Err(error),
        }
    };
    ratatui::try_restore()?;
    outcome
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    use super::*;

    fn dialog(id: i64, title: &str, username: Option<&str>) -> Dialog {
        Dialog {
            id,
            title: Some(title.into()),
            username: username.map(Into::into),
        }
    }

    fn chats() -> Vec<Dialog> {
        vec![
            dialog(-5, "Family", None),
            dialog(7, "Mum", Some("mum")),
            dialog(-9, "Family", None),
            dialog(-1_000_000_000_042, "News", Some("news")),
        ]
    }

    fn strings(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    fn picker(include: &[&str], exclude: &[&str]) -> Picker {
        Picker::new(chats(), &strings(include), &strings(exclude))
    }

    fn press(picker: &mut Picker, code: KeyCode) -> Action {
        picker.on_key(KeyEvent::new(code, KeyModifiers::NONE))
    }

    fn type_keys(picker: &mut Picker, keys: &str) {
        for c in keys.chars() {
            press(picker, KeyCode::Char(c));
        }
    }

    fn screen(picker: &mut Picker) -> String {
        let mut terminal = Terminal::new(TestBackend::new(90, 10)).unwrap();
        terminal.draw(|f| picker.render(f)).unwrap();
        let buffer = terminal.backend().buffer();
        buffer
            .content()
            .chunks(usize::from(buffer.area.width))
            .map(|row| row.iter().map(|c| c.symbol()).collect::<String>() + "\n")
            .collect()
    }

    #[test]
    fn ticked_chats_are_saved_by_id() {
        let mut p = picker(&[], &[]);
        press(&mut p, KeyCode::Char(' '));
        press(&mut p, KeyCode::Down);
        press(&mut p, KeyCode::Down);
        press(&mut p, KeyCode::Char(' '));
        assert_eq!(press(&mut p, KeyCode::Enter), Action::Save);
        assert_eq!(p.selection(), ["-5", "-9"]);
        assert!(p.also_matched().is_empty());
    }

    #[test]
    fn the_saved_list_selects_exactly_those_chats() {
        let mut p = picker(&[], &[]);
        press(&mut p, KeyCode::End);
        press(&mut p, KeyCode::Char(' '));
        let filter = ChatFilter::new(&p.selection(), &[]);
        let allowed: Vec<i64> = chats()
            .iter()
            .filter(|d| filter.allows(d))
            .map(|d| d.id)
            .collect();
        assert_eq!(allowed, [-1_000_000_000_042]);
    }

    #[test]
    fn an_existing_selection_starts_ticked_however_it_was_written() {
        let p = picker(&["@mum", "42", "family"], &[]);
        assert_eq!(p.selection(), ["-5", "7", "-9", "-1000000000042"]);
        assert!(!p.changed());
    }

    #[test]
    fn entries_matching_no_listed_chat_are_kept() {
        let mut p = picker(&["7", "@left_long_ago"], &[]);
        assert_eq!(p.unmatched(), ["@left_long_ago"]);
        press(&mut p, KeyCode::Char(' '));
        assert_eq!(p.selection(), ["-5", "7", "@left_long_ago"]);
    }

    #[test]
    fn saving_nothing_is_refused_because_it_would_mean_everything() {
        let mut p = picker(&[], &[]);
        assert_eq!(press(&mut p, KeyCode::Enter), Action::Continue);
        assert!(screen(&mut p).contains("at least one chat"));

        // Even when an entry that matches nothing would keep the list non-empty.
        let mut p = picker(&["@gone"], &[]);
        assert_eq!(press(&mut p, KeyCode::Enter), Action::Continue);
    }

    #[test]
    fn excluded_chats_cannot_be_ticked() {
        let mut p = picker(&[], &["-5"]);
        press(&mut p, KeyCode::Char(' '));
        assert!(p.selection().is_empty());
        assert!(screen(&mut p).contains("[-] group"));
        press(&mut p, KeyCode::Char('a'));
        assert_eq!(p.chosen(), 3);
        assert!(!p.selection().contains(&"-5".to_string()));
    }

    #[test]
    fn search_narrows_the_list_and_ticking_applies_to_what_is_shown() {
        let mut p = picker(&[], &[]);
        press(&mut p, KeyCode::Char('/'));
        // Keys that are commands elsewhere are text while searching.
        type_keys(&mut p, "family");
        press(&mut p, KeyCode::Enter);
        let shown = screen(&mut p);
        assert!(!shown.contains("Mum"), "{shown}");
        press(&mut p, KeyCode::Char('a'));
        assert_eq!(p.selection(), ["-5", "-9"]);
        press(&mut p, KeyCode::Char('a'));
        assert!(p.selection().is_empty());

        // Esc clears the search before it quits.
        assert_eq!(press(&mut p, KeyCode::Esc), Action::Continue);
        assert!(screen(&mut p).contains("Mum"));
    }

    #[test]
    fn a_search_with_no_matches_is_harmless() {
        let mut p = picker(&[], &[]);
        press(&mut p, KeyCode::Char('/'));
        type_keys(&mut p, "zzz");
        press(&mut p, KeyCode::Down);
        press(&mut p, KeyCode::Enter);
        press(&mut p, KeyCode::Char(' '));
        press(&mut p, KeyCode::Char('a'));
        assert!(p.selection().is_empty());
    }

    #[test]
    fn quitting_with_changes_needs_a_second_press() {
        let mut p = picker(&[], &[]);
        assert_eq!(press(&mut p, KeyCode::Char('q')), Action::Quit);

        press(&mut p, KeyCode::Char(' '));
        assert_eq!(press(&mut p, KeyCode::Char('q')), Action::Continue);
        press(&mut p, KeyCode::Down);
        assert_eq!(press(&mut p, KeyCode::Char('q')), Action::Continue);
        assert_eq!(press(&mut p, KeyCode::Esc), Action::Quit);
    }

    #[test]
    fn ctrl_c_quits_at_once() {
        let mut p = picker(&[], &[]);
        press(&mut p, KeyCode::Char(' '));
        let key = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
        assert_eq!(p.on_key(key), Action::Quit);
    }

    #[test]
    fn a_user_sharing_digits_with_a_channel_is_reported() {
        let dialogs = vec![
            dialog(42, "User", None),
            dialog(-1_000_000_000_042, "Channel", None),
        ];
        let mut p = Picker::new(dialogs, &[], &[]);
        press(&mut p, KeyCode::Char(' '));
        let also: Vec<i64> = p.also_matched().iter().map(|d| d.id).collect();
        assert_eq!(also, [-1_000_000_000_042]);
    }

    #[test]
    fn the_screen_shows_each_chat_with_its_id_and_the_keys() {
        let mut p = picker(&["7"], &[]);
        let shown = screen(&mut p);
        assert!(shown.contains("1 of 4 ticked"), "{shown}");
        assert!(shown.contains("[x] user"), "{shown}");
        assert!(shown.contains("Mum  @mum"), "{shown}");
        assert!(shown.contains("-9  Family"), "{shown}");
        assert!(shown.contains("Enter save"), "{shown}");
    }

    #[test]
    fn control_characters_in_titles_never_reach_the_terminal() {
        let mut p = Picker::new(vec![dialog(1, "a\x1b[2Jb\nc", None)], &[], &[]);
        let shown = screen(&mut p);
        assert!(!shown.contains('\x1b'));
        assert!(shown.contains("a [2Jb c"), "{shown}");
    }

    #[test]
    fn a_long_list_scrolls_to_keep_the_cursor_in_view() {
        let dialogs = (1..=50)
            .map(|i| dialog(i, &format!("chat{i:02}"), None))
            .collect();
        let mut p = Picker::new(dialogs, &[], &[]);
        screen(&mut p);
        press(&mut p, KeyCode::PageDown);
        press(&mut p, KeyCode::End);
        let shown = screen(&mut p);
        assert!(
            shown.contains("chat50") && !shown.contains("chat01"),
            "{shown}"
        );
    }
}
