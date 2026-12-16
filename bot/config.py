"""Environment-driven configuration for the Advanced Forward & Backup Bot."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from cryptography.fernet import Fernet
from dotenv import load_dotenv


def _require_env(name: str) -> str:
    """Return a non-empty environment variable or raise a clear ValueError."""
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def _int_env(name: str, default: int | None = None) -> int:
    """Parse an integer environment variable."""
    raw = os.getenv(name, "").strip()
    if not raw:
        if default is None:
            raise ValueError(f"Missing required environment variable: {name}")
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be an integer, got {raw!r}") from exc


def _float_env(name: str, default: float) -> float:
    """Parse a float environment variable with a default."""
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be a number, got {raw!r}") from exc


def _bool_env(name: str, default: bool) -> bool:
    """Parse a boolean environment variable with a default."""
    raw = os.getenv(name, "").strip().lower()
    if not raw:
        return default
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    raise ValueError(f"Environment variable {name} must be a boolean, got {raw!r}")


@dataclass(frozen=True, slots=True)
class Config:
    """Immutable application configuration loaded from `.env` / environment."""

    bot_token: str
    api_id: int
    api_hash: str
    mongo_uri: str
    encryption_key: str
    owner_id: int
    log_channel_id: int

    mongo_db_name: str = "advanced_forward_bot"
    user_session_string: str = ""
    chunk_size: int = 10
    worker_chunk_size: int | None = None
    worker_cooldown_seconds: int = 60
    worker_cooldown: int | None = None
    userbot_send_interval: float = 60.0
    userbot_plain_interval: float = 10.0
    userbot_restricted_per_min: float = 10.0
    worker_lease_seconds: int = 300
    chunk_lease_seconds: int | None = None
    channel_create_delay_seconds: float = 45.0
    channel_create_interval: float | None = None
    channel_create_max_attempts: int = 5
    promote_interval: float = 3.0
    connect_nonempty_default: str = "ask"
    lane_start_rate: float = 0.7
    lane_max_rate_channel: float = 1.0
    lane_max_rate_group: float = 0.33
    lane_min_rate: float = 0.2
    lane_global_rate: float = 25.0
    lane_max_bots: int = 2
    pin_rate_limit_seconds: float = 6.0
    pin_coalesce: bool = True
    account_status_refresh_seconds: float = 5.0
    account_status_timeout_seconds: float = 600.0
    restricted_delay_seconds: float = 2.0
    delete_batch_size: int = 100
    delete_batch_delay_seconds: float = 1.5
    delete_rate_limit_seconds: float = 3.0
    callback_rate_limit_seconds: float = 0.4
    log_flush_interval_seconds: float = 3.0
    dest_rate_limit_seconds: float = 3.0
    progress_edit_interval_seconds: float = 10.0
    log_show_source_id: bool = False
    max_chunk_attempts: int = 3
    admins_can_manage_admins: bool = False
    admin_add_timeout_seconds: float = 60.0
    setup_timeout_seconds: float = 300.0
    config_workers_timeout_seconds: float = 300.0
    tmp_download_dir: Path = Path("tmp_downloads")
    log_file_path: Path = Path("logs/bot.log")
    log_max_bytes: int = 5 * 1024 * 1024
    log_backup_count: int = 3

    @property
    def effective_worker_chunk_size(self) -> int:
        """Return configured worker chunk size (WORKER_CHUNK_SIZE or fallback chunk_size)."""
        val = self.worker_chunk_size if self.worker_chunk_size is not None else self.chunk_size
        return max(1, int(val))

    @property
    def effective_worker_cooldown(self) -> int:
        """Return configured worker cooldown in seconds (WORKER_COOLDOWN or fallback)."""
        val = self.worker_cooldown if self.worker_cooldown is not None else self.worker_cooldown_seconds
        return max(0, int(val))

    @property
    def effective_channel_create_interval(self) -> float:
        """Return configured channel creation interval in seconds (CHANNEL_CREATE_INTERVAL or fallback)."""
        val = self.channel_create_interval if self.channel_create_interval is not None else self.channel_create_delay_seconds
        return max(0.0, float(val))

    @property
    def effective_chunk_lease_seconds(self) -> int:
        """Return configured chunk lease duration in seconds (CHUNK_LEASE_SECONDS or fallback)."""
        val = self.chunk_lease_seconds if self.chunk_lease_seconds is not None else self.worker_lease_seconds
        return max(1, int(val))

    @classmethod
    def from_env(cls, env_path: str | Path | None = None) -> Config:
        """Load and validate configuration from environment variables."""
        if env_path is not None:
            load_dotenv(dotenv_path=env_path)
        else:
            load_dotenv()

        encryption_key = _require_env("ENCRYPTION_KEY")
        try:
            Fernet(encryption_key.encode("utf-8"))
        except Exception as exc:
            raise ValueError(
                "ENCRYPTION_KEY must be a valid URL-safe base64-encoded 32-byte Fernet key."
            ) from exc

        worker_chunk = (
            _int_env("WORKER_CHUNK_SIZE", 10)
            if os.getenv("WORKER_CHUNK_SIZE", "").strip()
            else _int_env("CHUNK_SIZE", 10)
        )
        worker_cd = (
            _int_env("WORKER_COOLDOWN", 60)
            if os.getenv("WORKER_COOLDOWN", "").strip()
            else _int_env("WORKER_COOLDOWN_SECONDS", 60)
        )
        create_int = (
            _float_env("CHANNEL_CREATE_INTERVAL", 45.0)
            if os.getenv("CHANNEL_CREATE_INTERVAL", "").strip()
            else _float_env("CHANNEL_CREATE_DELAY_SECONDS", 45.0)
        )
        chunk_lease = (
            _int_env("CHUNK_LEASE_SECONDS", 300)
            if os.getenv("CHUNK_LEASE_SECONDS", "").strip()
            else _int_env("WORKER_LEASE_SECONDS", 300)
        )
        nonempty_default = os.getenv("CONNECT_NONEMPTY_DEFAULT", "ask").strip().lower() or "ask"
        if nonempty_default not in ("ask", "level", "skip"):
            raise ValueError(
                f"CONNECT_NONEMPTY_DEFAULT must be one of ask, level, skip (got {nonempty_default!r})"
            )

        return cls(
            bot_token=_require_env("BOT_TOKEN"),
            api_id=_int_env("API_ID"),
            api_hash=_require_env("API_HASH"),
            mongo_uri=_require_env("MONGO_URI"),
            encryption_key=encryption_key,
            owner_id=_int_env("OWNER_ID"),
            log_channel_id=_int_env("LOG_CHANNEL_ID"),
            mongo_db_name=os.getenv("MONGO_DB_NAME", "advanced_forward_bot").strip()
            or "advanced_forward_bot",
            user_session_string=os.getenv("USER_SESSION_STRING", "").strip(),
            chunk_size=max(1, worker_chunk),
            worker_chunk_size=max(1, worker_chunk),
            worker_cooldown_seconds=max(1, worker_cd),
            worker_cooldown=max(1, worker_cd),
            userbot_send_interval=max(0.0, _float_env("USERBOT_SEND_INTERVAL", 60.0)),
            userbot_plain_interval=max(0.0, _float_env("USERBOT_PLAIN_INTERVAL", 10.0)),
            userbot_restricted_per_min=max(1.0, _float_env("USERBOT_RESTRICTED_PER_MIN", 10.0)),
            worker_lease_seconds=max(5, chunk_lease),
            chunk_lease_seconds=max(5, chunk_lease),
            channel_create_delay_seconds=max(0.0, create_int),
            channel_create_interval=max(0.0, create_int),
            channel_create_max_attempts=max(1, _int_env("CHANNEL_CREATE_MAX_ATTEMPTS", 5)),
            promote_interval=max(0.0, _float_env("PROMOTE_INTERVAL", 3.0)),
            connect_nonempty_default=nonempty_default,
            lane_start_rate=max(0.1, _float_env("LANE_START_RATE", 0.7)),
            lane_max_rate_channel=max(0.2, _float_env("LANE_MAX_RATE_CHANNEL", 1.0)),
            lane_max_rate_group=max(0.2, _float_env("LANE_MAX_RATE_GROUP", 0.33)),
            lane_min_rate=max(0.05, _float_env("LANE_MIN_RATE", 0.2)),
            lane_global_rate=max(1.0, _float_env("LANE_GLOBAL_RATE", 25.0)),
            lane_max_bots=max(1, _int_env("LANE_MAX_BOTS", 2)),
            pin_rate_limit_seconds=max(0.0, _float_env("PIN_RATE_LIMIT_SECONDS", 6.0)),
            pin_coalesce=_bool_env("PIN_COALESCE", True),
            account_status_refresh_seconds=max(1.0, _float_env("ACCOUNT_STATUS_REFRESH_SECONDS", 5.0)),
            account_status_timeout_seconds=max(10.0, _float_env("ACCOUNT_STATUS_TIMEOUT_SECONDS", 600.0)),
            restricted_delay_seconds=max(0.5, _float_env("RESTRICTED_DELAY_SECONDS", 2.0)),
            delete_batch_size=max(1, min(100, _int_env("DELETE_BATCH_SIZE", 100))),
            delete_batch_delay_seconds=max(0.5, _float_env("DELETE_BATCH_DELAY_SECONDS", 1.5)),
            delete_rate_limit_seconds=max(0.0, _float_env("DELETE_RATE_LIMIT_SECONDS", 3.0)),
            callback_rate_limit_seconds=max(0.0, _float_env("CALLBACK_RATE_LIMIT_SECONDS", 0.4)),
            log_flush_interval_seconds=max(3.0, _float_env("LOG_FLUSH_INTERVAL_SECONDS", 3.0)),
            dest_rate_limit_seconds=max(0.0, _float_env("DEST_RATE_LIMIT_SECONDS", 3.0)),
            progress_edit_interval_seconds=max(1.0, _float_env("PROGRESS_EDIT_INTERVAL_SECONDS", 10.0)),
            log_show_source_id=_bool_env("LOG_SHOW_SOURCE_ID", False),
            max_chunk_attempts=max(1, _int_env("MAX_CHUNK_ATTEMPTS", 3)),
            admins_can_manage_admins=_bool_env("ADMINS_CAN_MANAGE_ADMINS", False),
            admin_add_timeout_seconds=max(5.0, _float_env("ADMIN_ADD_TIMEOUT_SECONDS", 60.0)),
            setup_timeout_seconds=max(5.0, _float_env("SETUP_TIMEOUT_SECONDS", 300.0)),
            config_workers_timeout_seconds=max(5.0, _float_env("CONFIG_WORKERS_TIMEOUT_SECONDS", 300.0)),
            tmp_download_dir=Path(os.getenv("TMP_DOWNLOAD_DIR", "tmp_downloads").strip() or "tmp_downloads"),
            log_file_path=Path(os.getenv("LOG_FILE_PATH", "logs/bot.log").strip() or "logs/bot.log"),
            log_max_bytes=max(1024, _int_env("LOG_MAX_BYTES", 5 * 1024 * 1024)),
            log_backup_count=max(1, _int_env("LOG_BACKUP_COUNT", 3)),
        )
