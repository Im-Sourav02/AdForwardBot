# Advanced Forward & Backup Bot

A production-ready, fully async Telegram channel forwarding, worker-fleet scaling, and backup-mirroring bot system built with **Kurigram >= 2.2.27** (`pyrogram`), **TgCrypto**, **Motor (MongoDB)**, and **Docker**.

> **Legal & Compliance Notice:** Restricted-content copying (downloading and re-uploading from channels with protected content enabled) is strictly intended **only for channels you own or have explicit permission to copy and back up**.

---

## Architecture

1. **Manager Bot (`BOT_TOKEN`)**: Admin-only inline UI, job orchestration, chunk tracking, log channel queue, and post-completion deletion controls.
2. **Worker Bot Fleet**: Registered via `Settings → Bots → Add Bot`. Tokens are validated with `getMe`, Fernet-encrypted at rest, and auto-promoted in all destination channels (`can_post_messages`, `can_delete_messages`, `can_pin_messages`) by a logged-in user session.
   - **Fast Mode**: Workers claim 10-message chunks atomically (`find_one_and_update`) and run independent 60s cooldowns without blocking each other.
   - **Ordered Mode**: Strict clockwise rotation (`turn_ptr`) with per-worker cooldowns and a 30s lease timeout; timed-out or crashed turns skip to the next worker and return the chunk to `pending`.
   - **Crash Recovery**: Unfinished `running` jobs automatically reset in-flight chunks and resume on container restart.
3. **Backup User Accounts**: Logged in via phone → OTP → optional 2FA (2FA passwords are **never** stored; only the Fernet-encrypted session string is persisted). A Mongo-backed sequential `channel_queue` creates matching clone channels per destination and mirrors every forwarded batch.

---

## Setup

### 1. Generate a Fernet Encryption Key

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 2. Configure `.env`

```bash
cp .env.example .env
```

Fill in:
- `BOT_TOKEN` — Manager bot token from `@BotFather`
- `API_ID` / `API_HASH` — From [my.telegram.org](https://my.telegram.org)
- `OWNER_ID` — Your numeric Telegram user ID (bootstrapped into `admins`)
- `LOG_CHANNEL_ID` — Channel ID (`-100...`) where the manager bot is admin
- `MONGO_URI` — MongoDB URI (`mongodb://mongo:27017` for Docker Compose)
- `ENCRYPTION_KEY` — Output from step 1
- *(Optional)* `USER_SESSION_STRING` — Dedicated operator user session if you want promotions/restricted reading before adding backup accounts

### 3. Run with Docker Compose

```bash
docker compose up -d --build
```

View logs:
```bash
docker compose logs -f bot
```

### 4. Run Locally (Python 3.11+)

```bash
pip install -r requirements.txt
python -m bot.main
```

---

## Usage

1. Send `/start` to the manager bot from the `OWNER_ID` account.
2. **Accounts → Add Backup Account**: Log in at least one user account (which can also promote worker bots in your destination channels, create clone channels, and handle restricted sources).
3. **Settings → Bots → Add Bot**: Add your worker bot tokens (token messages are deleted immediately after validation).
4. **Channels → Add Channels**: Forward messages from destination channels or send `-100xxxxxxxxxx` IDs, then send `/stop` to bulk-save, auto-promote workers, and queue backup clone creation.
5. **Settings**: Configure an optional custom caption (`Caption`) and toggle `Auto-pin text: ON / OFF`.
6. **Forward**: Send the **FIRST** message link, then the **LAST** message link, multi-select destination channels, choose **Ordered** or **Fast**, and tap **Start**.
7. **Completion & Delete Menu**: Upon completion, optionally select **Forward Details**, **Forwarded Messages**, and/or **Source Messages** to delete (copies in destinations/clones first, then original source messages for fully-done chunks only, then DB details), or tap **Retry failed** if any chunks failed.
8. **Config Workers (`Settings → Config Workers`)**: Owner-only flow using the main Setup user session to bulk-collect ad-hoc channel IDs/forwards (including source channels) until `/stop`, confirm, and promote all enabled worker bots with `post`, `edit`, `delete`, and `pin` rights without saving those channels to destination channels.
9. **Queue Controls (`Settings → Queue`)**: View running, queued, and paused jobs, open any job's detail screen to **Pause** / **Resume** (preserving queue order) or **Delete** (cancelling running/paused-with-progress jobs with the Delete Menu, or deleting waiting jobs cleanly).
10. **Tap-to-Copy Log Chat IDs & Outage Resilience**: Every log line appends destination chat ID as a monospace `<code>` ID (set `LOG_SHOW_SOURCE_ID=true` to include source chat IDs too). Transient MongoDB timeouts retry with exponential backoff; prolonged DB outages automatically pause running jobs (`db_unreachable`) and auto-resume once MongoDB reconnects.

---

## Running Tests

```bash
pip install -r requirements-dev.txt
pytest -v
```
