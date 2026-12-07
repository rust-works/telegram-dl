//! Keeping the progress on screen while a back-fill runs.
//!
//! On a terminal the lines are redrawn in place. Log messages must then go
//! through [`LogWriter`], which lifts the bars out of the way. Elsewhere an
//! occasional summary is logged instead.

use std::io::{self, IsTerminal, Write};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use ratatui::crossterm::terminal;
use tokio::task::JoinHandle;

use super::view::{overall_line, render};
use super::{Snapshot, State, Tracker};

const REDRAW: Duration = Duration::from_millis(500);
const LOG_EVERY: Duration = Duration::from_secs(30);
const MOST_ROWS: usize = 20;

static BARS: LazyLock<MultiProgress> = LazyLock::new(MultiProgress::new);

/// Write to stderr without leaving fragments of a progress bar behind.
pub fn above_bars<T>(write: impl FnOnce() -> T) -> T {
    BARS.suspend(write)
}

/// Where log messages go.
#[derive(Debug, Clone, Copy, Default)]
pub struct LogWriter;

impl Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        above_bars(|| io::stderr().write_all(buf))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        io::stderr().flush()
    }
}

struct Painter {
    tracker: Tracker,
    terminal: bool,
    bars: Vec<ProgressBar>,
    /// What had been saved at the last change, and when that was.
    seen: (u64, usize),
    changed: Instant,
    logged: Instant,
    done_logged: usize,
    closed: bool,
}

impl Painter {
    fn rows() -> usize {
        let height = terminal::size().map_or(24, |(_, rows)| usize::from(rows));
        // Leave room for the note, the overall line and the cursor.
        height.saturating_sub(4).clamp(1, MOST_ROWS)
    }

    fn quiet_for(&mut self, snapshot: &Snapshot) -> Duration {
        let archived = snapshot.chats.iter().map(|c| c.archived).sum();
        let active = snapshot
            .chats
            .iter()
            .position(|c| c.state == State::Active)
            .unwrap_or(usize::MAX);
        if (archived, active) != self.seen {
            self.seen = (archived, active);
            self.changed = Instant::now();
        }
        self.changed.elapsed()
    }

    fn paint(&mut self) {
        if self.closed {
            return;
        }
        let snapshot = self.tracker.snapshot();
        if snapshot.finished {
            self.close();
            return;
        }
        // Nothing to show until the chats have been listed.
        if snapshot.chats.is_empty() {
            return;
        }
        let quiet_for = self.quiet_for(&snapshot);
        if self.terminal {
            self.draw(render(&snapshot, Self::rows(), quiet_for));
        } else {
            self.log(&snapshot);
        }
    }

    fn draw(&mut self, lines: Vec<String>) {
        while self.bars.len() < lines.len() {
            let bar = BARS.add(ProgressBar::new(0));
            if let Ok(style) = ProgressStyle::with_template("{wide_msg}") {
                bar.set_style(style);
            }
            self.bars.push(bar);
        }
        while self.bars.len() > lines.len() {
            if let Some(bar) = self.bars.pop() {
                bar.finish_and_clear();
                BARS.remove(&bar);
            }
        }
        for (bar, line) in self.bars.iter().zip(lines) {
            bar.set_message(line);
        }
        // Redraws are rate limited, which would leave the lower lines a tick behind.
        if let Some(bar) = self.bars.last() {
            bar.force_draw();
        }
    }

    fn log(&mut self, snapshot: &Snapshot) {
        let done = snapshot
            .chats
            .iter()
            .filter(|c| c.state == State::Done)
            .count();
        if done > self.done_logged || self.logged.elapsed() >= LOG_EVERY {
            self.done_logged = done;
            self.logged = Instant::now();
            tracing::info!("{}", squeeze(&overall_line(snapshot)));
        }
    }

    /// Remove the bars and leave the final state behind as ordinary text.
    fn close(&mut self) {
        if std::mem::replace(&mut self.closed, true) {
            return;
        }
        for bar in self.bars.drain(..) {
            bar.finish_and_clear();
            BARS.remove(&bar);
        }
        let snapshot = self.tracker.snapshot();
        if snapshot.chats.is_empty() {
            return;
        }
        if self.terminal {
            // Every chat: scrollback has no height limit.
            for line in render(&snapshot, usize::MAX, Duration::ZERO) {
                eprintln!("{line}");
            }
        } else {
            tracing::info!("{}", squeeze(&overall_line(&snapshot)));
        }
    }
}

/// Drop the bar and the padding, which mean nothing in a log.
fn squeeze(line: &str) -> String {
    line.split_whitespace()
        .filter(|word| !word.starts_with('['))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Shows a [`Tracker`] until [`stop`](Display::stop) is called or the history
/// has all been fetched.
pub struct Display {
    painter: Arc<Mutex<Painter>>,
    task: JoinHandle<()>,
}

impl Display {
    /// Must be called inside a Tokio runtime.
    pub fn start(tracker: Tracker) -> Self {
        let now = Instant::now();
        let painter = Arc::new(Mutex::new(Painter {
            tracker,
            terminal: io::stderr().is_terminal(),
            bars: Vec::new(),
            seen: (0, usize::MAX),
            changed: now,
            logged: now,
            done_logged: 0,
            closed: false,
        }));
        let shared = painter.clone();
        let task = tokio::spawn(async move {
            let mut ticks = tokio::time::interval(REDRAW);
            loop {
                ticks.tick().await;
                shared.lock().unwrap_or_else(|e| e.into_inner()).paint();
            }
        });
        Self { painter, task }
    }

    pub fn stop(self) {
        self.task.abort();
        self.painter
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_logged_summary_has_no_bar_or_padding() {
        let line = "Overall        [██░░]   10%  1 / 10  0/1 done";
        assert_eq!(squeeze(line), "Overall 10% 1 / 10 0/1 done");
    }
}
