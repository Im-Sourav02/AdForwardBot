"""Application entrypoint: initializes MongoDB, Kurigram clients, recovery, and idle loop."""

from __future__ import annotations

import asyncio
import logging

from pyrogram import Client, idle

from bot.app import AppContext
from bot.config import Config
from bot.db import Database
from bot.handlers.accounts import register_account_handlers
from bot.handlers.admins import register_admin_handlers
from bot.handlers.approve_only import register_approve_only_handlers
from bot.handlers.channels import register_channel_handlers
from bot.handlers.config_workers import register_config_workers_handlers
from bot.handlers.delete import register_delete_handlers
from bot.handlers.forward import register_forward_handlers
from bot.handlers.queue import register_queue_handlers
from bot.handlers.settings import register_settings_handlers
from bot.handlers.setup import register_setup_handlers
from bot.handlers.standalone_delete import register_standalone_delete_handlers
from bot.handlers.start import register_start_and_router_handlers
from bot.handlers.userbots import register_userbot_handlers

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger(__name__)


async def run_bot() -> None:
    """Boot the manager bot, worker fleet, user sessions, background queues, and resume jobs."""
    config = Config.from_env()
    db = Database.connect(config.mongo_uri, config.mongo_db_name)
    try:
        await db.ping()
    except Exception as exc:
        log.critical("MongoDB ping failed on startup (%s). Check MONGO_URI/network and retry.", exc)
        await db.close()
        raise SystemExit(1) from exc
    await db.bootstrap(config.owner_id)

    manager = Client(
        name="manager_bot",
        api_id=config.api_id,
        api_hash=config.api_hash,
        bot_token=config.bot_token,
        in_memory=True,
        sleep_threshold=0,
    )

    ctx = AppContext.create(config=config, db=db, manager=manager)

    register_start_and_router_handlers(manager, ctx)
    register_channel_handlers(manager, ctx)
    register_account_handlers(manager, ctx)
    register_settings_handlers(manager, ctx)
    register_admin_handlers(manager, ctx)
    register_setup_handlers(manager, ctx)
    register_userbot_handlers(manager, ctx)
    register_config_workers_handlers(manager, ctx)
    register_approve_only_handlers(manager, ctx)
    register_queue_handlers(manager, ctx)
    register_forward_handlers(manager, ctx)
    register_delete_handlers(manager, ctx)
    register_standalone_delete_handlers(manager, ctx)

    await manager.start()
    log.info("Manager bot started.")

    await ctx.worker_pool.start_all()
    await ctx.user_sessions.start_all()
    await ctx.logger_service.start()
    await ctx.queue_service.start()
    await ctx.backup_service.start()

    resumed = await ctx.forwarder.resume_unfinished_jobs()
    if resumed:
        log.info("Resumed %s unfinished forwarding job(s) from MongoDB.", resumed)

    try:
        await idle()
    finally:
        log.info("Shutting down Advanced Forward & Backup Bot...")
        for watcher in list(ctx._status_watchers.values()):
            if not watcher.done():
                watcher.cancel()
        ctx._status_watchers.clear()
        await ctx.forwarder.stop_all()
        await ctx.backup_service.stop()
        await ctx.queue_service.stop()
        await ctx.logger_service.stop()
        await ctx.worker_pool.stop_all()
        await ctx.user_sessions.stop_all()
        await manager.stop()
        await db.close()


def main() -> None:
    """Synchronous CLI entrypoint."""
    asyncio.run(run_bot())


if __name__ == "__main__":
    main()
