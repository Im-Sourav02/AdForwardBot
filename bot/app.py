"""Application service container tying config, DB, pools, and services together."""

from __future__ import annotations

from dataclasses import dataclass

from pyrogram import Client

from bot.config import Config
from bot.db import Database
from bot.security import SecretCipher
from bot.services.backup import BackupService
from bot.services.clients import UserSessionPool, WorkerPool
from bot.services.deletion import DeletionService
from bot.services.forwarder import ForwarderService
from bot.services.logger import LogService
from bot.services.promoter import PromoterService
from bot.services.queue import ChannelQueueService
from bot.services.workers import WorkerEngine
from bot.state import StateManager
from bot.utils.rate_limit import UserRateLimiter


@dataclass(slots=True)
class AppContext:
    """Shared dependency container passed into all bot handlers."""

    config: Config
    db: Database
    cipher: SecretCipher
    state: StateManager
    rate_limiter: UserRateLimiter
    manager: Client
    worker_pool: WorkerPool
    user_sessions: UserSessionPool
    promoter: PromoterService
    queue_service: ChannelQueueService
    backup_service: BackupService
    logger_service: LogService
    engine: WorkerEngine
    forwarder: ForwarderService
    deletion: DeletionService

    @classmethod
    def create(cls, config: Config, db: Database, manager: Client) -> AppContext:
        """Instantiate all services and wire dependencies."""
        cipher = SecretCipher(config.encryption_key)
        state = StateManager()
        rate_limiter = UserRateLimiter(min_interval=config.callback_rate_limit_seconds)
        worker_pool = WorkerPool(config, db, cipher)
        user_sessions = UserSessionPool(config, db, cipher)
        promoter = PromoterService(db, user_sessions)
        queue_service = ChannelQueueService(config, db, user_sessions, promoter)
        backup_service = BackupService(db, user_sessions, promoter)
        logger_service = LogService(config, db, manager)
        engine = WorkerEngine(
            config=config,
            db=db,
            worker_pool=worker_pool,
            user_sessions=user_sessions,
            backup_service=backup_service,
            logger_service=logger_service,
        )
        forwarder = ForwarderService(
            config=config,
            db=db,
            manager_client=manager,
            worker_pool=worker_pool,
            user_sessions=user_sessions,
            engine=engine,
        )
        deletion = DeletionService(
            config=config,
            db=db,
            manager_client=manager,
            worker_pool=worker_pool,
            user_sessions=user_sessions,
            logger_service=logger_service,
        )
        return cls(
            config=config,
            db=db,
            cipher=cipher,
            state=state,
            rate_limiter=rate_limiter,
            manager=manager,
            worker_pool=worker_pool,
            user_sessions=user_sessions,
            promoter=promoter,
            queue_service=queue_service,
            backup_service=backup_service,
            logger_service=logger_service,
            engine=engine,
            forwarder=forwarder,
            deletion=deletion,
        )
