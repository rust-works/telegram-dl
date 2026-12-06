# telegram-dl

Back-fill and live-sync Telegram chats, as a **user account**, to local files.

> Status: under construction. See [issue #1](https://github.com/rust-works/telegram-dl/issues/1)
> for the design and milestones.

## Read this first

- **Automating a user account is a grey area under Telegram's terms of
  service.** Telegram may rate-limit or ban accounts that behave like bots. Keep the
  request rate low (the default is deliberately conservative) and consider using a
  secondary account.
- **The session file grants full access to your Telegram account.** Treat it like a
  password. It is created with `0600` permissions; never commit it or share it.
- Your `api_id` / `api_hash` come from <https://my.telegram.org>. Never commit them.

## Licence

MIT. See [LICENSE](LICENSE).
