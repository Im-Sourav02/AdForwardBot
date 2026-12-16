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
2. **Accounts → Add Backup Account**: Log in backup user accounts to create clone channels and promote enabled worker bots inside them (mirror copying is executed by the workers).
3. **Settings → Bots → Add Bot**: Add your worker bot tokens (token messages are deleted immediately after validation).
4. **Channels → Add Channels**: Forward messages from destination channels or send `-100xxxxxxxxxx` IDs, then send `/stop` to bulk-save, auto-promote workers, and queue backup clone creation.
5. **Settings**: Configure an optional custom caption (`Caption`) and toggle `Auto-pin text: ON / OFF`.
6. **Forward**: Choose the sender first (`Bots` or `Userbot` main session from Setup). Then send the **FIRST** and **LAST** message links (if `Bots` detects a restricted source, the bot offers `[Switch to Userbot]`), multi-select destination channels, choose **Ordered** or **Fast** (for `Bots` only; `Userbot` skips mode), review the estimated time, and tap **Start**.
7. **Send Rates & Worker Mirroring**: `Userbot` jobs copy 1 message at a time respecting `USERBOT_SEND_INTERVAL=60` across sends/re-uploads (downloads excluded). `Bots` copy `WORKER_CHUNK_SIZE=10` messages per `WORKER_COOLDOWN=60`. Backup accounts only create clone channels (`CHANNEL_CREATE_INTERVAL=45`) and promote enabled workers in them (`PROMOTE_INTERVAL=3`); workers copy from destinations into clones so restricted/userbot batches mirror cleanly.
8. **Completion & Delete Menu**: Upon completion (including `"Pinned X, failed Y"` when Auto-pin is ON), optionally select **Forward Details**, **Forwarded Messages**, and/or **Source Messages** to delete, or tap **Retry failed** if any chunks failed.
9. **Backup Account Status & Controls (`Accounts → <Account>`)**: Live status screen (5s auto-refresh up to 10m) showing `Running` / `Paused` / `Idle` / `Error`, creation & worker-mirror progress, Telegram restriction/limit/session/FloodWait mapping (admin DM + log channel alerts), **Pause** / **Resume** (pauses both channel creation and worker mirroring to that account's clones), and **Remove** (stops tasks and unlinks mappings without deleting Telegram channels).
10. **Auto-Pin Fix**: Workers receive full channel rights (`can_post_messages`, `can_edit_messages`, `can_delete_messages`, `can_pin_messages`), pin copied text messages using the returned destination IDs rate-limited to `PIN_RATE_LIMIT_SECONDS=3` per chat, and log/report pin failures instead of swallowing errors.
11. **Config Workers (`Settings → Config Workers`)**: Owner-only flow using the main Setup user session to bulk-collect ad-hoc channel IDs/forwards (including source channels) until `/stop`, confirm, and promote all enabled worker bots with full channel rights without saving those channels to destination channels.
12. **Queue Controls & Parallel Slots (`Settings → Queue`)**: One running slot exists for `Bots` (`slot="bots"`) and one independent slot per logged-in Userbot (`slot="userbot:<account_id>"`), so a running Userbot job never blocks a queued Bots job and vice versa. If multiple running jobs target the same destination channel, a one-time interleaving warning is shown. View every running job (green) and queued/paused job labeled by sender (`Bots` or `Userbot <name>`).
13. **Tap-to-Copy Log Chat IDs & Outage Resilience**: Every log line appends destination chat ID as a monospace `<code>` ID (`LOG_SHOW_SOURCE_ID=true` includes source IDs too), and logs `"Userbot <name> - Forwarded from ..."`. Chunk execution enforces atomic `status="claimed"` claiming (`CHUNK_LEASE_SECONDS=300`), per-message & FloodWait lease heartbeats, fenced ownership writes, clockwise turn handoff after completion/release, and a unique `sent_log(job_id, dest_id, source_msg_id)` idempotency guard so messages are never copied twice even if a worker crashes mid-chunk.
14. **Standalone Range Delete (`/delete` or `[Delete]`)**: Admin-only private-chat flow asking `Delete with?` (`Bots` or `Userbot` account picker), collecting FIRST & LAST message links (supports topic links and forwarded posts, automatically swaps reversed bounds), verifying delete-messages admin rights on the chosen sender, confirming permanently, and deleting in batches of 100 (`DELETE_RATE_LIMIT_SECONDS=3.0` per client, spread across enabled workers for Bots, independent of forward slots) with live progress, `[Cancel]`, and log audit.
15. **Multiple Userbots (`/login`, `/logout`, `Settings → Userbots`) & Owner-Only Promotion**:
    - `Settings → Setup` logs in the single **owner** userbot account (`role="userbot", is_owner=True`, marked `👑`).
    - `/login` and `Settings → Userbots → Add Userbot` log in regular userbot accounts (`role="userbot", is_owner=False`, duplicates rejected).
    - **Strict Session Rules**: Destination worker promotions (`Setup → Yes`, `Config Workers`, `Add Bot`, new destinations) use **ONLY the owner session** (no fallback to other userbots or backup accounts). Backup clone promotions use **ONLY that backup account's own session** (failures appear on the account status screen). Forward jobs with `[Userbot]` use ONLY the selected `jobs.account_id`.
    - `Logout` calls `log_out()` on Telegram and deletes the stored session; it is blocked while an active forward job, `/delete` job, or account task uses that account (or while a promotion run is active for the owner session) and warns when logging out the owner session.
16. **Approve-Only Joining (`/approveonly`, `Settings → Approve Only`)**: Owner-only private flow using the **owner session only** to enable "Approve new members" (`channels.ToggleJoinRequest`) across all saved destination channels (never touching backup clones). Supports toggling per-invite updates (`Apply to existing invite links: ON/OFF`), enumerates all admins' active invite links with pagination (`GetAdminsWithInvites` + `GetExportedChatInvites`), enables `request_needed=True`, clears any `usage_limit`, re-verifies every active link, persists `channels.approve_only` + `approve_only_at` (displayed with an `approve-only` marker in `Channels`), and reports + logs failures cleanly (e.g., `CHAT_NOT_MODIFIED` handled as success). Links created later by admins require running `/approveonly` again.
17. **Adaptive Per-Lane Worker Distribution Engine (Change 1)**:
    - **Lanes & Single-Message Execution**: Replaces old clockwise `turn_ptr` and fixed 60s worker cooldowns. Each destination chat (or clone channel) is an independent lane (`main` or `clone`) backed by `lane_chunks` (`(job_id, lane_id, status, from_id)`). Workers claim chunks atomically with lease heartbeats and `sent_log` dedup, copying **message by message** (albums copied atomically as a unit) with one token consumed per item.
    - **Adaptive AIMD Per-Lane Token Bucket + Global Cap**: Each lane starts at `LANE_START_RATE=0.7` msg/s (burst `2`), capped at `LANE_MAX_RATE_CHANNEL=1.0` msg/s for channels or `LANE_MAX_RATE_GROUP=0.33` msg/s for groups/supergroups, guarded by `LANE_GLOBAL_RATE=25.0` sends/s overall. On FloodWait, the lane rate drops (`rate *= 0.7`, floor `LANE_MIN_RATE=0.2`), logs rate before → after, cools down for `wait + 1s`, saves partial chunk progress cleanly, and the bot switches immediately to another ready lane without sleeping. Every `60s` without FloodWait increases the rate by `0.05` (persisted in MongoDB `chat_rates`).
    - **Quota Lending & Ordered/Fast Assignment**: Event-driven (plus 2s/1s tick) scheduler divides healthy bots `H` across `main` and `clone` groups with `ceil(|H|/2)` quota each (unused bots lent freely between groups), prioritizes largest-backlog lanes first, caps each Fast lane at `LANE_MAX_BOTS=2` (if backlog ≥ 2 chunks, else 1) and Ordered lanes strictly at 1 bot (ascending IDs), and keeps sticky affinity per bot between chunks.
    - **Coalesced Non-Blocking Pins & Observability**: Pins use a separate lower-priority per-chat limiter (`PIN_RATE_LIMIT_SECONDS=6.0`), coalesce via `PIN_COALESCE=true` when >3 pins queue for a chat, and never block copying. Every 30s active lanes log `[lane] chat=<id> group=<main|clone> rate=<x>/s bots=<n> backlog=<n> floods_5m=<n>`, while `Queue → Job Details` and `Accounts → <Account>` display `Bots in use: X/Y`.
18. **Userbot Plain & Restricted Rates (Change 2)**: Plain channel-to-channel Userbot copies pace at 1 send per `USERBOT_PLAIN_INTERVAL=10`s per account; restricted (download + re-upload) copies cap at `USERBOT_RESTRICTED_PER_MIN=10` messages/min per account (downloads excluded). Any Userbot FloodWait sleeps cleanly and runs that account at half rate for 10 minutes.
19. **Clone Sync State Machine (Change 3)**: `clone_links` tracks `creating → promoting → catching_up → live` (plus `paused`, `error`, `unlinked`). Backup accounts create clones (`CHANNEL_CREATE_INTERVAL=45`) and promote enabled workers with their own session (`PROMOTE_INTERVAL=3`); workers copy `main → clone` sequentially by ascending cursor IDs up to `head_main_id`. New forwards to main only advance `head_main_id` (refreshed every 60s via owner session) so catching-up clones never receive out-of-order messages before leveling up.
20. **Clone Channel Management (`Accounts → <Account> → Channels`) (Change 4)**: Lists all clones (8/page). Tapping a clone shows live auto-refreshing (5s) `Clone`, `Linked with`, `Level` (`Same` / `Under N messages` + cursor + ETA), `State`, and buttons:
    - `[Unlink]` (DANGER, asks `"Sure?"`) — sets `unlinked` and reveals `[Link to a channel]` (`Level it up` to copy old messages OR `Skip Leveling` to set `cursor = head` for live-only streaming).
    - `[Channel Mode]` (PRIMARY) — toggles `Approve new members: ON/OFF` for that clone using **only that backup account's session** (disabling asks `"Sure?"`).
    - `[Remove]` (DANGER, asks `"Sure?"`) — removes mapping without deleting the Telegram channel.
21. **Rotating Redacted Logs & `/logs` Command (Change 5)**: All logs pass through `SecretRedactionFilter` (masking tokens, sessions, phones, codes, passwords) before writing to `logs/bot.log` (`LOG_FILE_PATH`, rotating `LOG_MAX_BYTES=5242880` × `LOG_BACKUP_COUNT=3` on Docker volume `bot_logs`). Owner-only `/logs`, `/logs <n>` (max 2000), and `/logs errors` send `<pre>` text if ≤4096 chars or a `.txt` document.
22. **Reuse Same-Name Channels Before Creating Clones**:
    - Before creating any clone channel for a backup account (on account login or new destination addition), the account's own session scans all dialogs across folders `0` (main) and `1` (archived) once per run (`FloodWait`-safe) and builds an exact title index (`title -> [{id, kind, role, admin rights, members_count}]`).
    - **Strict Matching**: Requires exact case-sensitive `C.title == M.title` (no trimming/normalization/fuzzy match), matching `broadcast` vs `megagroup` kind, excluding `M` itself, all saved destinations, and all existing `clone_links`, plus creator or admin with `add_admins` rights (candidates failing only rights are logged in the final report).
    - **Decision & Emptiness Policy**: `0` matches create a new clone (`origin="created"`); `1` match checks real non-service messages (`0` messages -> auto catch-up; non-empty -> asks `[Level it up]`, `[Skip Leveling]`, `[Create new instead]` unless `CONNECT_NONEMPTY_DEFAULT=level|skip` overrides); `>1` matches set `state="awaiting_choice"` and DM admins with candidate buttons + `[Create new instead]` while remaining clones continue processing. Connecting skips channel creation completely, so it also succeeds when an account is restricted from creating new channels. Clone details display `Origin: Connected (existing)` or `Origin: Created`, and log lines record each connect/create decision and run summary.

### Tunable Environment Constants
- `CONNECT_NONEMPTY_DEFAULT=ask` (`ask` | `level` | `skip`)
- `LANE_START_RATE=0.7`, `LANE_MAX_RATE_CHANNEL=1.0`, `LANE_MAX_RATE_GROUP=0.33`, `LANE_MIN_RATE=0.2`, `LANE_GLOBAL_RATE=25.0`, `LANE_MAX_BOTS=2`
- `USERBOT_PLAIN_INTERVAL=10`, `USERBOT_RESTRICTED_PER_MIN=10`
- `PIN_RATE_LIMIT_SECONDS=6.0`, `PIN_COALESCE=true`, `DELETE_RATE_LIMIT_SECONDS=3.0`
- `CHUNK_LEASE_SECONDS=300`, `WORKER_CHUNK_SIZE=10`, `CHANNEL_CREATE_INTERVAL=45`, `PROMOTE_INTERVAL=3`
- `LOG_FILE_PATH=logs/bot.log`, `LOG_MAX_BYTES=5242880`, `LOG_BACKUP_COUNT=3`

---

## Running Tests

```bash
pip install -r requirements-dev.txt
pytest -v
```
