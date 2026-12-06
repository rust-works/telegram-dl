//! Mapping `grammers` errors onto the classes the retry logic understands.

use grammers_client::InvocationError;

use crate::source::SourceError;

/// Errors Telegram returns when one chat is out of reach, not the whole account.
const CHAT_UNAVAILABLE: &[&str] = &[
    "CHANNEL_PRIVATE",
    "CHANNEL_INVALID",
    "CHANNEL_PUBLIC_GROUP_NA",
    "CHAT_FORBIDDEN",
    "CHAT_ID_INVALID",
    "CHAT_INVALID",
    "PEER_ID_INVALID",
    "USER_BANNED_IN_CHANNEL",
    "USER_NOT_PARTICIPANT",
    "MSG_ID_INVALID",
];

pub fn classify(err: &InvocationError) -> SourceError {
    match err {
        InvocationError::Rpc(rpc) => {
            // FLOOD_WAIT_n, SLOWMODE_WAIT_n and FLOOD_PREMIUM_WAIT_n all come as 420.
            if rpc.code == 420
                && let Some(seconds) = rpc.value
            {
                return SourceError::FloodWait {
                    seconds: u64::from(seconds),
                };
            }
            if CHAT_UNAVAILABLE.contains(&rpc.name.as_str()) || rpc.code == 403 {
                return SourceError::ChatUnavailable(rpc.name.clone());
            }
            match rpc.code {
                // Server-side trouble, and timeouts reported as -503.
                500 | 502 | 503 | 504 | -503 => SourceError::Transient(err.to_string()),
                // Migrations are followed inside grammers; one that leaks out is worth a retry.
                303 => SourceError::Transient(err.to_string()),
                _ => SourceError::Fatal(err.to_string()),
            }
        }
        InvocationError::Io(_)
        | InvocationError::Transport(_)
        | InvocationError::Dropped(_)
        | InvocationError::Deserialize(_)
        | InvocationError::Authentication(_) => SourceError::Transient(err.to_string()),
        InvocationError::Session(_) | InvocationError::InvalidDc => {
            SourceError::Fatal(err.to_string())
        }
        // The enum may grow; an unknown failure is not retried blindly.
        #[allow(unreachable_patterns)]
        _ => SourceError::Fatal(err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use grammers_client::sender::RpcError;
    use grammers_client::tl;

    use super::*;

    fn rpc(code: i32, message: &str) -> InvocationError {
        InvocationError::Rpc(RpcError::from(tl::types::RpcError {
            error_code: code,
            error_message: message.into(),
        }))
    }

    #[test]
    fn flood_waits_carry_the_requested_seconds() {
        assert_eq!(
            classify(&rpc(420, "FLOOD_WAIT_31")),
            SourceError::FloodWait { seconds: 31 }
        );
        assert_eq!(
            classify(&rpc(420, "SLOWMODE_WAIT_5")),
            SourceError::FloodWait { seconds: 5 }
        );
        assert_eq!(
            classify(&rpc(420, "FLOOD_PREMIUM_WAIT_900")),
            SourceError::FloodWait { seconds: 900 }
        );
    }

    #[test]
    fn a_420_without_a_value_is_not_treated_as_a_wait() {
        assert!(matches!(
            classify(&rpc(420, "FLOOD")),
            SourceError::Fatal(_)
        ));
    }

    #[test]
    fn server_trouble_is_transient() {
        for code in [500, 502, 503, 504, -503] {
            assert!(
                matches!(classify(&rpc(code, "INTERNAL")), SourceError::Transient(_)),
                "{code}"
            );
        }
    }

    #[test]
    fn io_and_dropped_requests_are_transient() {
        let io = InvocationError::Io(std::io::Error::other("reset"));
        assert!(matches!(classify(&io), SourceError::Transient(_)));
        assert!(matches!(
            classify(&InvocationError::Dropped("pool closed")),
            SourceError::Transient(_)
        ));
    }

    #[test]
    fn a_revoked_session_is_fatal() {
        for name in [
            "AUTH_KEY_UNREGISTERED",
            "SESSION_REVOKED",
            "USER_DEACTIVATED",
        ] {
            assert!(
                matches!(classify(&rpc(401, name)), SourceError::Fatal(_)),
                "{name}"
            );
        }
    }

    #[test]
    fn a_chat_that_cannot_be_read_does_not_stop_the_run() {
        for (code, name) in [
            (400, "CHANNEL_PRIVATE"),
            (400, "PEER_ID_INVALID"),
            (403, "CHAT_WRITE_FORBIDDEN"),
        ] {
            assert!(
                matches!(classify(&rpc(code, name)), SourceError::ChatUnavailable(_)),
                "{name}"
            );
        }
    }

    #[test]
    fn other_bad_requests_are_fatal() {
        assert!(matches!(
            classify(&rpc(400, "API_ID_INVALID")),
            SourceError::Fatal(_)
        ));
    }
}
