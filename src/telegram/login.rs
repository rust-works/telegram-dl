//! Interactive login and the chat listing.

use std::io::{self, BufRead, Write};
use std::path::Path;

use grammers_client::SignInError;

use super::api::{ConnectError, connect};
use super::creds::Credentials;

/// Where answers to login questions come from.
pub trait Prompter {
    fn ask(&mut self, prompt: &str) -> io::Result<String>;
    /// For a secret, such as the 2FA password: no echo.
    fn ask_secret(&mut self, prompt: &str) -> io::Result<String>;
}

pub struct StdPrompter;

impl Prompter for StdPrompter {
    fn ask(&mut self, prompt: &str) -> io::Result<String> {
        let mut stderr = io::stderr().lock();
        write!(stderr, "{prompt}")?;
        stderr.flush()?;
        let mut line = String::new();
        io::stdin().lock().read_line(&mut line)?;
        Ok(line.trim().to_string())
    }

    fn ask_secret(&mut self, prompt: &str) -> io::Result<String> {
        rpassword::prompt_password(prompt)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum LoginOutcome {
    AlreadyLoggedIn,
    SignedIn { name: String },
}

#[derive(Debug, thiserror::Error)]
pub enum LoginError {
    #[error(transparent)]
    Connect(#[from] ConnectError),
    #[error("could not read your answer: {0}")]
    Prompt(#[from] io::Error),
    #[error("Telegram rejected the login: {0}")]
    Rejected(String),
    #[error("this phone number has no Telegram account; sign up with an official app first")]
    SignUpRequired,
    #[error("too many wrong attempts")]
    TooManyAttempts,
}

const MAX_ATTEMPTS: usize = 3;

/// Log in (phone, code, and the 2FA password if set) and store the session.
pub async fn login(
    creds: &Credentials,
    session_path: &Path,
    prompter: &mut impl Prompter,
) -> Result<LoginOutcome, LoginError> {
    let connected = connect(creds, session_path).await?;
    let result = run(&connected.client, creds, prompter).await;
    connected.shutdown().await;
    result
}

async fn run(
    client: &grammers_client::Client,
    creds: &Credentials,
    prompter: &mut impl Prompter,
) -> Result<LoginOutcome, LoginError> {
    let authorized = client
        .is_authorized()
        .await
        .map_err(|e| LoginError::Rejected(e.to_string()))?;
    if authorized {
        return Ok(LoginOutcome::AlreadyLoggedIn);
    }

    let phone = prompter.ask("Phone number (international format, e.g. +14155550123): ")?;
    let token = client
        .request_login_code(&phone, &creds.api_hash)
        .await
        .map_err(|e| LoginError::Rejected(e.to_string()))?;

    let mut attempts = 0;
    let user = loop {
        let code = prompter.ask("Login code Telegram sent you: ")?;
        match client.sign_in(&token, code.trim()).await {
            Ok(user) => break user,
            Err(SignInError::InvalidCode) => {
                attempts += 1;
                if attempts >= MAX_ATTEMPTS {
                    return Err(LoginError::TooManyAttempts);
                }
                eprintln!("That code was not accepted; try again.");
            }
            Err(SignInError::PasswordRequired(mut password_token)) => {
                let mut tries = 0;
                loop {
                    let hint = password_token.hint().unwrap_or("none").to_owned();
                    let password = prompter
                        .ask_secret(&format!("Two-step verification password (hint: {hint}): "))?;
                    match client.check_password(password_token, password.trim()).await {
                        Ok(user) => return finish(user),
                        Err(SignInError::InvalidPassword(next)) => {
                            tries += 1;
                            if tries >= MAX_ATTEMPTS {
                                return Err(LoginError::TooManyAttempts);
                            }
                            eprintln!("Wrong password; try again.");
                            password_token = next;
                        }
                        Err(e) => return Err(LoginError::Rejected(e.to_string())),
                    }
                }
            }
            Err(SignInError::SignUpRequired) => return Err(LoginError::SignUpRequired),
            Err(e) => return Err(LoginError::Rejected(e.to_string())),
        }
    };
    finish(user)
}

fn finish(user: grammers_client::peer::User) -> Result<LoginOutcome, LoginError> {
    Ok(LoginOutcome::SignedIn {
        name: user.full_name(),
    })
}
