"""Application service container tying config, DB, pools, and services together."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import AsyncIterator

from pyrogram import Client

from bot.config import Config
from bot.db import Database
from bot.security import SecretCipher
from bot.services.approve_only import ApproveOnlyService
from bot.services.backup import BackupService
from bot.services.clients import UserSessionPool, WorkerPool
from bot.services.clone_sync import CloneSyncService
from bot.services.deletion import DeletionService
from bot.services.forwarder import ForwarderService
from bot.services.logger import LogService
from bot.services.promoter import PromoterService
from bot.services.queue import ChannelQueueService
from bot.services.standalone_delete import StandaloneDeleteService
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
    clone_sync: CloneSyncService
    backup_service: BackupService
    logger_service: LogService
    engine: WorkerEngine
    forwarder: ForwarderService
    deletion: DeletionService
    standalone_delete: StandaloneDeleteService
    approve_only: ApproveOnlyService
    _status_watchers: dict[int, asyncio.Task[None]] = field(default_factory=dict)
    _active_promotions: int = 0

    def is_promotion_running(self) -> bool:
        """Return True while any worker-admin promotion run is active."""
        return self._active_promotions > 0

    @asynccontextmanager
    async def promotion_guard(self) -> AsyncIterator[None]:
        """Track an active promotion run so owner logout is blocked cleanly."""
        self._active_promotions += 1
        try:
            yield
        finally:
            self._active_promotions = max(0, self._active_promotions - 1)

    def register_account_status_watch(self, admin_uid: int, task: asyncio.Task[None]) -> None:
        """Track active 5s auto-refresh watcher for an admin user and cancel any previous one."""
        self.stop_account_status_watch(admin_uid)
        self._status_watchers[int(admin_uid)] = task

    def stop_account_status_watch(self, admin_uid: int) -> None:
        """Stop any running Account Status auto-refresh watcher for admin_uid."""
        task = self._status_watchers.pop(int(admin_uid), None)
        if task is not None and not task.done() and task is not asyncio.current_task():
            task.cancel()

    @classmethod
    def create(cls, config: Config, db: Database, manager: Client) -> AppContext:
        """Instantiate all services and wire dependencies."""
        cipher = SecretCipher(config.encryption_key)
        state = StateManager()
        rate_limiter = UserRateLimiter(min_interval=config.callback_rate_limit_seconds)
        worker_pool = WorkerPool(config, db, cipher)
        user_sessions = UserSessionPool(config, db, cipher)
        promoter = PromoterService(db, user_sessions, config=config)
        logger_service = LogService(config, db, manager)
        backup_service = BackupService(
            db,
            user_sessions,
            promoter,
            config=config,
            worker_pool=worker_pool,
            logger_service=logger_service,
            manager_client=manager,
        )
        queue_service = ChannelQueueService(
            config,
            db,
            user_sessions,
            promoter,
            manager_client=manager,
            logger_service=logger_service,
            backup_service=backup_service,
        )
        clone_sync = CloneSyncService(
            config=config,
            db=db,
            user_sessions=user_sessions,
            promoter=promoter,
        )
        queue_service.attach_runtime(clone_sync=clone_sync)
        engine = WorkerEngine(
            config=config,
            db=db,
            worker_pool=worker_pool,
            user_sessions=user_sessions,
            backup_service=backup_service,
            logger_service=logger_service,
            clone_sync=clone_sync,
        )
        engine.attach_clone_sync(clone_sync)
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
        standalone_delete = StandaloneDeleteService(
            config=config,
            db=db,
            manager_client=manager,
            worker_pool=worker_pool,
            user_sessions=user_sessions,
            logger_service=logger_service,
        )
        approve_only = ApproveOnlyService(
            db=db,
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
            clone_sync=clone_sync,
            backup_service=backup_service,
            logger_service=logger_service,
            engine=engine,
            forwarder=forwarder,
            deletion=deletion,
            standalone_delete=standalone_delete,
            approve_only=approve_only,
        )
