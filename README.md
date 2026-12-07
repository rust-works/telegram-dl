# telegram-dl

Back-fill and live-sync Telegram chats, as a **user account**, to local files.

It pulls a chat's complete history, then follows new messages, edits and deletes as they
happen, and writes everything as versioned NDJSON, with attachments downloaded alongside.
It runs locally and costs nothing.

> **Status.** Everything that can be tested without a Telegram account is tested (see
> [Testing](#testing)). The code that actually talks to Telegram (`login`, history, downloads,
> live updates) has been compiled and unit-tested but **not yet run against a real account**.
> Expect to find rough edges the first time you use it, and start with a single small chat.

## Read this first

- **Automating a user account is a grey area under Telegram's terms of service.** Telegram
  may rate-limit or ban accounts that behave like bots. The defaults are deliberately gentle
  (one history request per second). Keep them low, and consider using a secondary account.
- **The session file grants full access to your Telegram account.** Treat it like a password.
  It is created with `0600` permissions. Never commit it or share it. If it leaks, end it in
  Telegram under *Settings → Devices*.
- Your `api_id` and `api_hash` come from <https://my.telegram.org> (*API development tools*).
  They identify your app, not your account, but keep them out of the repository anyway.
- The archive holds your private conversations in plain text. Put it somewhere you trust.

## Setup

```bash
cargo build --release

# 1. Credentials: either environment variables ...
export TELEGRAM_API_ID=123456
export TELEGRAM_API_HASH=0123456789abcdef0123456789abcdef
# ... or two files, which should be readable only by you:
mkdir -m 700 ~/.telegram
printf '%s' 123456 > ~/.telegram/api_id
printf '%s' 0123456789abcdef0123456789abcdef > ~/.telegram/api_hash
chmod 600 ~/.telegram/api_id ~/.telegram/api_hash

# 2. Log in once: phone number, the code Telegram sends you, and your 2FA password if set.
telegram-dl login

# 3. See your chats and their ids.
telegram-dl chats
```

## Commands

| Command | What it does |
|---|---|
| `login` | Interactive phone / code / 2FA login; writes the session. |
| `chats` | Lists your dialogs with their ids. |
| `select` | Terminal UI to tick the chats to back-fill; see below. |
| `backfill [--chat X] [--progress]` | Pulls history, then stops. Resumable: kill it at any point and run it again. |
| `run [--chat X]` | Back-fills anything missing, then follows live updates until Ctrl-C. |
| `status` | Per-chat progress and counts, from local state only (no network). |

`--chat` takes a dialog id, an `@username` or a title, and can be repeated. Channels and
supergroups have ids like `-1001234567890`; the bare id (`1234567890`) matches too. Global
flags: `--config`, `--out`, `-v` / `-vv` for more logging.

### Progress bars

```bash
telegram-dl backfill --progress
```

This shows a bar for each chat, and one overall, instead of logging each batch:

```
Family               [█████████░░░░░░░]   61%  12,400 / 20,300  downloading
Mum                  [████████████████]  done  3,120
Book Club            [░░░░░░░░░░░░░░░░]    0%  0 / 8,750  waiting
Overall              [███████░░░░░░░░░]   48%  15,520 / 32,170  1/3 done
```

- The figures are **messages**, not bytes: Telegram does not say how big a chat's attachments
  are, so a bar crawls through media and races through text. `working 45s` means nothing has
  been saved for that long, usually because large files are downloading.
- The totals are Telegram's own counts and can be inexact. A chat shows `done` when its
  history has been walked to the end, not when it reaches 100%.
- Asking for each chat's size costs one extra request per chat, made alongside the first
  downloads. `?` means a chat has not been counted yet.
- Warnings, such as a rate-limit wait, still appear above the bars. `-v` brings back the
  per-batch logging too.
- With many chats, the bars around the current one are shown. When output is not a terminal,
  an overall line is logged now and then instead.
- The totals are saved, so afterwards `telegram-dl status` shows how much of each unfinished
  chat is archived, without connecting.

### Choosing chats

```bash
telegram-dl select     # tick chats, press Enter
telegram-dl backfill   # downloads the ticked chats
```

| Key | Action |
|---|---|
| `↑` `↓` (or `k` `j`), `PgUp` `PgDn`, `Home` `End` | Move |
| `Space` | Tick or untick |
| `a` | Tick all chats shown, or untick them |
| `/` | Search by title, username or id; `Enter` keeps the results, `Esc` clears them |
| `Enter` | Save and exit |
| `q` or `Esc` | Quit without saving (press twice if you changed something) |

The ticked chats are saved by id as `chats.include` in `~/.telegram-dl/settings.json`; other
settings are kept. `backfill` and `run` both use it, and `--chat` overrides it for one run.

- Chats you join later are not included until you tick them.
- Unticking a chat stops future downloads. What is already archived stays.
- To go back to every chat, delete `chats.include` from the settings file. `select` will not
  save an empty list, because that means every chat.
- Chats in `chats.exclude` show as `[-]` and cannot be ticked.
- A `chats.include` in `telegram-dl.toml` overrides the saved selection; `select` warns you.

## Configuration

Everything is optional. Settings come from these, each overriding the one before:

1. `~/.telegram-dl/settings.json`: your defaults, used from any directory.
2. `./telegram-dl.toml`, or the file given by `--config` (or `TELEGRAM_DL_CONFIG`).
3. `--out`, for the output directory.

### Where back-fills go

By default, events, media and state are written to `out/` under the current directory. To
use one place from anywhere, create `~/.telegram-dl/settings.json`:

```json
{
  "output": { "dir": "~/telegram-archive" }
}
```

`backfill`, `run` and `status` all use it. Changing it does not move an existing archive.
To keep one, stop `telegram-dl`, then move the whole directory, including `state/`, to the
new place.

### Other settings

The settings file and the TOML file take the same keys:
[`telegram-dl.example.toml`](telegram-dl.example.toml) lists them all. They cover the output
directory, which chats to include or exclude, the request rate, the attachment policy (all,
metadata-only, a size cap, or only some types) and retry limits. In JSON, a TOML section such
as `[rate]` is an object:

```json
{
  "output": { "dir": "~/telegram-archive" },
  "rate": { "requests_per_second": 0.5 },
  "attachments": { "max_size": "50MB" }
}
```

A TOML file overrides the settings file key by key; a list replaces the whole list. Paths in
`settings.json` must be absolute or start with `~/`. Unknown keys are errors, so typos do not
pass silently. Secrets are never read from either file.

## What gets written

```
<out>/
  chats/<chat_id>/
    events-YYYY-MM-DD.ndjson     one event per line, one file per UTC day
    chat.json                    id, title, type, first and last seen
  media/<chat_id>/<msg_id>-<name>
  by-name/<title> (<chat_id>)/   links with readable names
    events -> ../../chats/<chat_id>
    media  -> ../../media/<chat_id>
  state/
    checkpoint.json              per-chat progress
    index.sqlite                 (chat_id, msg_id) lookup, used for dedupe and deletes
```

`chat_id` is Telegram's Bot API dialog id: positive for users, negative for groups, and
`-100<id>` for channels and supergroups. A message lands in the file for its own date, an
edit in the file for its edit date, and a delete in the file for the day it was observed.

`by-name/` is for browsing. `backfill` and `run` create it, add chats already in the archive
when they start, and follow renames. It holds only relative symbolic links, so the archive can
be moved and `by-name/` deleted at any time. Macs and Linux only. Use the id folders in
scripts, because their names never change.

### Event schema (version 1)

Every record carries `"v": 1` and a `kind`. A reader refuses any other version.

```json
{
  "kind": "message", "v": 1,
  "chat_id": 123, "chat_title": "Friends", "msg_id": 456,
  "date": "2026-01-02T03:04:05Z",
  "sender": { "id": 789, "name": "Alice", "username": "alice" },
  "text": "hello", "entities": [{ "kind": "bold", "offset": 0, "length": 5 }],
  "reply_to_msg_id": null, "forward_from": null,
  "attachments": [
    { "kind": "document", "file_name": "report.pdf", "mime": "application/pdf",
      "size": 12345, "sha256": "…", "path": "media/123/456-report.pdf",
      "status": "downloaded" }
  ],
  "observed_at": "2026-01-02T03:04:09Z",
  "raw": null
}
```

| `kind` | Meaning |
|---|---|
| `message` | A message seen for the first time (during back-fill or live). |
| `edit` | An edit observed live. Same fields as a message, plus `edit_date`. |
| `delete` | Messages deleted, observed live: `chat_id`, `msg_ids`, `observed_at`. |
| `media` | Attachment state changed after the message was written (a failed download that later succeeded). |

Edits and deletes are separate events; earlier records are never rewritten. `observed_at`
is when this tool saw the event, so replays and late arrivals are distinguishable from the
Telegram timestamp. Entity `offset` and `length` are UTF-16 code units, as Telegram reports
them. Attachment `status` is `downloaded`, `skipped` (policy) or `failed`, with a `reason`.
`raw` is a debug dump of the TL message and is off by default.

**Delivery is at-least-once.** The dedupe key is `(chat_id, msg_id, kind, ts)`, where `ts` is
the edit date for edits and the observation time for `media` events. The sink drops keys it
has already stored, so a clean replay writes nothing. After a crash that lands between
writing a batch and recording it, that batch can appear twice in a file; readers that need
exactness should dedupe on the key. Two edits of one message within the same second share a key.

## How it stays safe to kill

For every batch the order is: fetch, write, **fsync**, record in the index, and only then
save the checkpoint. Killing the process at any point therefore loses nothing: a restart
resumes from the last saved checkpoint and the sink absorbs the replay. Checkpoints are
saved atomically (temp file, fsync, rename). A torn last line left in an `.ndjson` file by a
crash is cut back before appending. Attachments are written to `<name>.part`, resumed from
the last whole chunk, size-checked, fsynced and only then renamed into place, so a half file
never looks complete. A failed download is recorded as `failed` and retried on the next run
without blocking the message.

Back-fill walks history newest to oldest. A chat's checkpoint is the contiguous span of
covered message ids; messages that arrived while the tool was off are caught up by walking
down from the latest message, and that walk's own progress is checkpointed too.

## Rate limits

On `FLOOD_WAIT_n` the tool sleeps `n` seconds **plus** jitter, never less, then retries. A
wait longer than a day ends the run instead of sleeping through it. Transient network errors
back off exponentially with jitter up to a cap. A request pacer spaces history requests, and
file chunks have their own, separate budget.

## Limitations

- **Edits and deletes are only recorded when seen live.** Telegram does not report
  deletions that happened while the tool was not running, and a back-fill sees only the
  current text of an edited message.
- Updates that arrive during the *first* back-fill of a fresh session are not replayed as
  edits or deletes; new messages in that window are picked up by a catch-up pass.
- Deletes in private chats and basic groups arrive **without a chat id**. They are resolved
  through the local index of messages this tool has stored, so a delete of a message it never
  saw cannot be placed and is only counted.
- A chat Telegram refuses to serve (for example a channel you were removed from) is skipped
  with a warning and retried on the next run.
- Secret chats are not supported (third-party MTProto clients cannot read them).
- Service messages (joins, pins, …) are recorded with empty text; polls, contacts and
  locations are recorded as skipped `other` attachments without their content.
- Live updates are written one per batch, each with an fsync, which is fine for personal
  chats and unnecessary for firehose channels.

## Known risks in the Telegram layer

An independent read of the `grammers` adapter against the library's source found these.
They are real but could not be fixed or verified without a live account, so treat them as
the first things to check when you try it:

- **Update state can run ahead of what was written.** After a long offline period Telegram
  returns many updates at once; the library records the final position before they have all
  been handed over. A kill part-way through that burst can lose the edits and deletes that
  had not been processed yet. Fixing it means tracking the update position per update
  instead of using the library's `sync_update_state`.
- **`backfill` moves Telegram's saved per-channel update position forward** (listing dialogs
  does this inside the library, so `chats` and `select` do it too). Offline edits and deletes in channels and supergroups are
  only captured by `run` sessions that were already following. Prefer `run` for chats where
  edits and deletes matter.
- **First `run` replays everything since login.** The login stores an update position, so
  the first live phase asks for all updates since then, downloading attachments as it goes.
- **A per-channel difference error can end the live phase** (`CHANNEL_INVALID`,
  `PERSISTENT_TIMESTAMP_INVALID`) and recur on restart.
- **Listing dialogs can panic inside the library** for a dialog whose peer has no access
  hash (for example some deleted accounts).
- **Edited media keeps its old file name**, `media/<chat>/<msg>-<name>`: a photo replaced in
  an edit is not downloaded again, and a document that changed size is overwritten, so an
  older event's `sha256` no longer matches the file on disk.
- **Forum topics:** `reply_to_msg_id` may hold the topic id for ordinary messages in a forum
  supergroup, and cross-chat replies are attributed to the wrong chat.
- Service messages are recorded with empty text and cannot be told apart from empty messages.

## Testing

```bash
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test
```

Live Telegram is never called in CI or by the tests. Tests use synthetic events and an
in-memory fake of Telegram, and cover the schema, backoff and flood-wait handling,
checkpoints, dedupe, the file sink, resumable downloads, and kill-and-resume at every batch
and crash point (including mid-catch-up). What they cannot cover is the `grammers` layer
itself: a short smoke test with your own account is the next step.

## Licence

MIT. See [LICENSE](LICENSE).
