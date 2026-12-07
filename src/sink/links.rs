//! Readable names for chat folders.
//!
//! ```text
//! <out>/by-name/<title> (<chat_id>)/
//!   events -> ../../chats/<chat_id>
//!   media  -> ../../media/<chat_id>     once the chat has a media folder
//! ```
//!
//! The folders under `chats/` and `media/` keep their ids, which never change
//! and which stored events refer to. These links are only a view of them: they
//! can be deleted at any time and are rebuilt from each `chat.json`. The id in
//! the name keeps chats with the same title apart.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use super::file::ChatInfo;

/// The directory under the output directory that holds the links.
pub const LINKS_DIR: &str = "by-name";

/// Link name and the directory of the archive it points into.
const LINKS: [(&str, &str); 2] = [("events", "chats"), ("media", "media")];

/// Longest title used in a folder name, in bytes. File names are limited to 255.
const MAX_TITLE_BYTES: usize = 120;

/// The folder name for a chat.
pub fn folder_name(chat_id: i64, title: Option<&str>) -> String {
    let cleaned: String = title
        .unwrap_or_default()
        .chars()
        .map(|c| match c {
            // Finder shows `:` as `/`.
            '/' | ':' => '-',
            c if c.is_control() => ' ',
            c => c,
        })
        .collect();
    // A leading dot would hide the folder.
    let trim = |s: &str| {
        s.trim_matches(|c: char| c == '.' || c.is_whitespace())
            .to_string()
    };
    let mut title = trim(&cleaned);
    if title.len() > MAX_TITLE_BYTES {
        let mut end = MAX_TITLE_BYTES;
        while !title.is_char_boundary(end) {
            end -= 1;
        }
        title = trim(&title[..end]);
    }
    if title.is_empty() {
        title = "untitled".to_string();
    }
    format!("{title} ({chat_id})")
}

fn target(source: &str, chat_id: i64) -> PathBuf {
    Path::new("../..").join(source).join(chat_id.to_string())
}

/// Create or update the links for one chat, replacing those under an old title.
#[cfg(unix)]
pub fn link_chat(out: &Path, chat_id: i64, title: Option<&str>) -> io::Result<()> {
    let root = out.join(LINKS_DIR);
    let name = folder_name(chat_id, title);
    fs::create_dir_all(&root)?;
    // Old names go first: on a case-insensitive filesystem, a title that only
    // changed case names the same folder as the new one.
    remove_other_names(&root, chat_id, &name)?;
    let folder = root.join(name);
    fs::create_dir_all(&folder)?;
    for (link, source) in LINKS {
        let path = folder.join(link);
        let present = out.join(source).join(chat_id.to_string()).is_dir();
        // Whatever is already there is left alone.
        if present && path.symlink_metadata().is_err() {
            std::os::unix::fs::symlink(target(source, chat_id), path)?;
        }
    }
    Ok(())
}

/// Symbolic links need privileges elsewhere, so there are none.
#[cfg(not(unix))]
pub fn link_chat(_out: &Path, _chat_id: i64, _title: Option<&str>) -> io::Result<()> {
    Ok(())
}

/// Remove the chat's folders under other names. Only links made here are
/// deleted, so a folder holding anything else survives.
#[cfg(unix)]
fn remove_other_names(root: &Path, chat_id: i64, keep: &str) -> io::Result<()> {
    let suffix = format!(" ({chat_id})");
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if name == keep || !name.ends_with(&suffix) || !entry.file_type()?.is_dir() {
            continue;
        }
        let folder = entry.path();
        let mut ours = false;
        for (link, source) in LINKS {
            let path = folder.join(link);
            if fs::read_link(&path).is_ok_and(|to| to == target(source, chat_id)) {
                fs::remove_file(path)?;
                ours = true;
            }
        }
        if !ours {
            continue;
        }
        // Finder leaves this behind in any folder it has shown.
        let rest: Vec<_> = fs::read_dir(&folder)?.collect::<io::Result<_>>()?;
        if let [only] = rest.as_slice()
            && only.file_name() == ".DS_Store"
        {
            fs::remove_file(only.path())?;
        }
        // Fails, harmlessly, if something of the user's is still inside.
        let _ = fs::remove_dir(folder);
    }
    Ok(())
}

/// Link a chat, logging rather than failing: the archive does not depend on it.
pub(super) fn link_or_warn(out: &Path, info: &ChatInfo) {
    if let Err(error) = link_chat(out, info.id, info.title.as_deref()) {
        tracing::warn!(chat_id = info.id, %error, "cannot link the chat folder by name");
    }
}

/// Link every chat already in the archive.
pub(super) fn link_all(out: &Path) {
    let Ok(entries) = fs::read_dir(out.join("chats")) else {
        return;
    };
    for entry in entries.flatten() {
        let info = fs::read_to_string(entry.path().join("chat.json"))
            .ok()
            .and_then(|text| serde_json::from_str::<ChatInfo>(&text).ok());
        if let Some(info) = info {
            link_or_warn(out, &info);
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    /// An archive with a chat that has events and, optionally, media.
    fn archive(chat_id: i64, media: bool) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let chats = dir.path().join("chats").join(chat_id.to_string());
        fs::create_dir_all(&chats).unwrap();
        fs::write(chats.join("events.ndjson"), "e").unwrap();
        if media {
            add_media(dir.path(), chat_id);
        }
        dir
    }

    fn add_media(out: &Path, chat_id: i64) {
        let media = out.join("media").join(chat_id.to_string());
        fs::create_dir_all(&media).unwrap();
        fs::write(media.join("1-a.txt"), "m").unwrap();
    }

    fn names(out: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(out.join(LINKS_DIR))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn names_are_safe_to_use_as_folders() {
        assert_eq!(folder_name(-5, Some("Family")), "Family (-5)");
        assert_eq!(folder_name(-5, Some("a/b: c\n")), "a-b- c (-5)");
        assert_eq!(folder_name(7, Some("../..")), "- (7)");
        assert_eq!(folder_name(7, Some(" .hidden. ")), "hidden (7)");
        assert_eq!(folder_name(7, Some("...")), "untitled (7)");
        assert_eq!(folder_name(7, None), "untitled (7)");
        let long = folder_name(-1001234567890, Some(&"🍗".repeat(100)));
        assert!(long.len() <= 255, "{}", long.len());
        assert!(long.ends_with("🍗 (-1001234567890)"));
    }

    #[test]
    fn the_links_lead_to_the_events_and_the_media() {
        let dir = archive(-5, true);
        link_chat(dir.path(), -5, Some("Family")).unwrap();
        link_chat(dir.path(), -5, Some("Family")).unwrap();
        let folder = dir.path().join("by-name/Family (-5)");
        assert_eq!(
            fs::read_to_string(folder.join("events/events.ndjson")).unwrap(),
            "e"
        );
        assert_eq!(
            fs::read_to_string(folder.join("media/1-a.txt")).unwrap(),
            "m"
        );
        // Relative, so the archive can be moved.
        assert_eq!(
            fs::read_link(folder.join("events")).unwrap(),
            PathBuf::from("../../chats/-5")
        );
    }

    #[test]
    fn chats_with_the_same_title_stay_apart() {
        let dir = archive(-5, false);
        let other = dir.path().join("chats/-9");
        fs::create_dir_all(&other).unwrap();
        fs::write(other.join("events.ndjson"), "other").unwrap();
        let read = |folder: &str| {
            fs::read_to_string(dir.path().join(folder).join("events/events.ndjson")).unwrap()
        };

        link_chat(dir.path(), -5, Some("Family")).unwrap();
        link_chat(dir.path(), -9, Some("Family")).unwrap();
        assert_eq!(names(dir.path()), ["Family (-5)", "Family (-9)"]);
        assert_eq!(read("by-name/Family (-5)"), "e");
        assert_eq!(read("by-name/Family (-9)"), "other");

        // Renaming one leaves its namesake alone.
        link_chat(dir.path(), -5, Some("Relatives")).unwrap();
        assert_eq!(names(dir.path()), ["Family (-9)", "Relatives (-5)"]);
        assert_eq!(read("by-name/Family (-9)"), "other");
    }

    #[test]
    fn media_is_linked_only_once_it_exists() {
        let dir = archive(7, false);
        let folder = dir.path().join("by-name/Mum (7)");
        link_chat(dir.path(), 7, Some("Mum")).unwrap();
        assert!(folder.join("media").symlink_metadata().is_err());
        add_media(dir.path(), 7);
        link_chat(dir.path(), 7, Some("Mum")).unwrap();
        assert!(folder.join("media/1-a.txt").is_file());
    }

    #[test]
    fn a_rename_replaces_the_old_name_and_leaves_other_chats() {
        let dir = archive(5, true);
        link_chat(dir.path(), 5, Some("Old")).unwrap();
        link_chat(dir.path(), -5, Some("Other")).unwrap();
        link_chat(dir.path(), 15, Some("Another")).unwrap();
        fs::write(dir.path().join("by-name/Old (5)/.DS_Store"), "").unwrap();

        link_chat(dir.path(), 5, Some("New")).unwrap();
        assert_eq!(names(dir.path()), ["Another (15)", "New (5)", "Other (-5)"]);
        // The data itself is untouched.
        assert!(dir.path().join("chats/5/events.ndjson").is_file());
        assert!(dir.path().join("media/5/1-a.txt").is_file());
    }

    #[test]
    fn a_change_of_case_keeps_working_links() {
        let dir = archive(5, false);
        link_chat(dir.path(), 5, Some("family")).unwrap();
        link_chat(dir.path(), 5, Some("Family")).unwrap();
        assert_eq!(names(dir.path()), ["Family (5)"]);
        assert!(
            dir.path()
                .join("by-name/Family (5)/events/events.ndjson")
                .is_file()
        );
    }

    #[test]
    fn a_rename_never_deletes_the_users_own_files() {
        let dir = archive(5, false);
        link_chat(dir.path(), 5, Some("Old")).unwrap();
        fs::write(dir.path().join("by-name/Old (5)/notes.txt"), "mine").unwrap();
        // A folder that merely looks like one of ours.
        fs::create_dir(dir.path().join("by-name/Holiday (5)")).unwrap();

        link_chat(dir.path(), 5, Some("New")).unwrap();
        assert_eq!(names(dir.path()), ["Holiday (5)", "New (5)", "Old (5)"]);
        assert_eq!(
            fs::read_to_string(dir.path().join("by-name/Old (5)/notes.txt")).unwrap(),
            "mine"
        );
    }
}
