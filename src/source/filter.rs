//! Choosing which chats to archive.

use super::api::Dialog;

/// One entry of an include or exclude list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Selector {
    /// A dialog id. Channels may be given with or without the `-100` prefix.
    Id(i64),
    /// A `@username` or a title, compared case-insensitively.
    Name(String),
}

impl Selector {
    pub fn parse(text: &str) -> Self {
        match text.trim().parse::<i64>() {
            Ok(id) => Selector::Id(id),
            Err(_) => Selector::Name(text.trim().trim_start_matches('@').to_lowercase()),
        }
    }

    fn matches(&self, dialog: &Dialog) -> bool {
        match self {
            Selector::Id(id) => {
                *id == dialog.id
                    || (dialog.id <= -1_000_000_000_000 && -dialog.id - 1_000_000_000_000 == *id)
            }
            Selector::Name(name) => {
                dialog
                    .username
                    .as_deref()
                    .is_some_and(|u| u.to_lowercase() == *name)
                    || dialog
                        .title
                        .as_deref()
                        .is_some_and(|t| t.to_lowercase() == *name)
            }
        }
    }
}

/// With an empty include list every chat is archived; an exclude always wins.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChatFilter {
    include: Vec<Selector>,
    exclude: Vec<Selector>,
}

impl ChatFilter {
    pub fn new<I: AsRef<str>>(include: &[I], exclude: &[I]) -> Self {
        Self {
            include: include
                .iter()
                .map(|s| Selector::parse(s.as_ref()))
                .collect(),
            exclude: exclude
                .iter()
                .map(|s| Selector::parse(s.as_ref()))
                .collect(),
        }
    }

    pub fn allows(&self, dialog: &Dialog) -> bool {
        if self.exclude.iter().any(|s| s.matches(dialog)) {
            return false;
        }
        self.include.is_empty() || self.include.iter().any(|s| s.matches(dialog))
    }

    pub fn is_unrestricted(&self) -> bool {
        self.include.is_empty() && self.exclude.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dialog(id: i64, title: &str, username: Option<&str>) -> Dialog {
        Dialog {
            id,
            title: Some(title.into()),
            username: username.map(Into::into),
        }
    }

    #[test]
    fn no_lists_allows_everything() {
        let filter = ChatFilter::default();
        assert!(filter.is_unrestricted());
        assert!(filter.allows(&dialog(1, "Anything", None)));
    }

    #[test]
    fn include_by_id_username_and_title() {
        let filter = ChatFilter::new(&["42", "@Rustaceans", "Book Club"], &[]);
        assert!(filter.allows(&dialog(42, "x", None)));
        assert!(filter.allows(&dialog(7, "x", Some("rustaceans"))));
        assert!(filter.allows(&dialog(8, "book club", None)));
        assert!(!filter.allows(&dialog(9, "Other", Some("other"))));
    }

    #[test]
    fn exclude_wins_over_include() {
        let filter = ChatFilter::new(&["@news"], &["42"]);
        assert!(filter.allows(&dialog(1, "News", Some("news"))));
        assert!(!filter.allows(&dialog(42, "News", Some("news"))));
    }

    #[test]
    fn channels_match_with_or_without_the_minus_100_prefix() {
        let channel = dialog(-1_001_234_567_890, "Chan", None);
        assert!(ChatFilter::new(&["-1001234567890"], &[]).allows(&channel));
        assert!(ChatFilter::new(&["1234567890"], &[]).allows(&channel));
        assert!(!ChatFilter::new(&["1234567891"], &[]).allows(&channel));
    }

    #[test]
    fn a_numeric_id_does_not_match_a_user_with_the_same_digits_as_a_channel() {
        let user = dialog(1_234_567_890, "User", None);
        assert!(!ChatFilter::new(&["-1001234567890"], &[]).allows(&user));
    }
}
