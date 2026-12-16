"""Runtime pools for worker bot clients and logged-in Telegram user sessions."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from pyrogram import Client, errors

from bot.config import Config
from bot.db import Database
from bot.security import SecretCipher, redact_secrets
from bot.utils.flood import with_flood_wait

log = logging.getLogger(__name__)


async def resolve_channel_safely(client: Client, chat_ref: int | str) -> Any:
    """Resolve and return a Chat object, warming up dialogs on PeerIdInvalid if needed."""
    try:
        return await with_flood_wait(lambda: client.get_chat(chat_ref))
    except (errors.PeerIdInvalid, errors.ChannelInvalid):
        # In-memory user/bot sessions may lack cached access_hash after restart;
        # scanning recent dialogs populates the peer cache when available.
        try:
            async for _ in client.get_dialogs(limit=200):
                pass
        except Exception:
            pass
        return await with_flood_wait(lambda: client.get_chat(chat_ref))


class WorkerPool:
    """Manages active Kurigram Client instances for registered worker bots."""

    def __init__(self, config: Config, db: Database, cipher: SecretCipher) -> None:
        self.config = config
        self.db = db
        self.cipher = cipher
        self._clients: dict[int, Client] = {}
        self._lock = asyncio.Lock()

    async def start_all(self) -> None:
        """Start all worker bot clients registered in MongoDB."""
        bots = await self.db.list_bots(enabled_only=False)
        for bot_doc in bots:
            bot_id = int(bot_doc["bot_id"])
            try:
                token = self.cipher.decrypt(bot_doc["token_enc"])
                await self.add_worker(bot_id, token)
            except Exception as exc:
                log.warning(
                    "Failed to start worker bot %s: %s",
                    bot_id,
                    redact_secrets(str(exc)),
                )

    async def add_worker(self, bot_id: int, token: str) -> Client:
        """Start and register a worker bot client in memory."""
        async with self._lock:
            existing = self._clients.pop(int(bot_id), None)
            if existing is not None:
                await self._safe_stop(existing)

            client = Client(
                name=f"worker_{bot_id}",
                api_id=self.config.api_id,
                api_hash=self.config.api_hash,
                bot_token=token,
                in_memory=True,
                no_updates=True,
                sleep_threshold=0,
            )
            await with_flood_wait(client.start)
            self._clients[int(bot_id)] = client
            return client

    async def remove_worker(self, bot_id: int) -> None:
        """Stop and unregister a worker bot client."""
        async with self._lock:
            client = self._clients.pop(int(bot_id), None)
        if client is not None:
            await self._safe_stop(client)

    def get_client(self, bot_id: int) -> Client | None:
        """Return running Client for bot_id, or None."""
        return self._clients.get(int(bot_id))

    def list_client_ids(self) -> list[int]:
        """Return currently started worker bot IDs."""
        return list(self._clients.keys())

    async def stop_all(self) -> None:
        """Stop all active worker clients cleanly."""
        async with self._lock:
            clients = list(self._clients.values())
            self._clients.clear()
        for client in clients:
            await self._safe_stop(client)

    @staticmethod
    async def _safe_stop(client: Client) -> None:
        try:
            await client.stop()
        except Exception:
            pass


class UserSessionPool:
    """Manages active Kurigram Client instances for user sessions (accounts + optional env session)."""

    def __init__(self, config: Config, db: Database, cipher: SecretCipher) -> None:
        self.config = config
        self.db = db
        self.cipher = cipher
        self._sessions: dict[int, Client] = {}
        self._owner_user_id: int | None = None
        self._main_client: Client | None = None
        self._main_user_id: int | None = None
        self._env_operator: Client | None = None
        self._env_operator_id: int | None = None
        self._lock = asyncio.Lock()

    async def start_all(self) -> None:
        """Start optional .env operator session, owner/userbot accounts, and backup accounts."""
        if self.config.user_session_string:
            try:
                client = Client(
                    name="env_operator_user",
                    api_id=self.config.api_id,
                    api_hash=self.config.api_hash,
                    session_string=self.config.user_session_string,
                    in_memory=True,
                    no_updates=True,
                    sleep_threshold=0,
                )
                await with_flood_wait(client.start)
                me = await with_flood_wait(client.get_me)
                self._env_operator = client
                self._env_operator_id = int(me.id)
                log.info("Started .env operator user session (id=%s)", self._env_operator_id)
            except Exception as exc:
                log.warning("Failed to start USER_SESSION_STRING: %s", redact_secrets(str(exc)))

        accounts = await self.db.list_all_accounts()
        for acc in accounts:
            uid = int(acc["user_id"])
            try:
                session_str = self.cipher.decrypt(acc["session_enc"])
                if acc.get("is_owner") or acc.get("role") == "main":
                    await self.set_owner_session(uid, session_str)
                else:
                    await self.add_session(uid, session_str)
            except Exception as exc:
                log.warning("Failed to start account session %s: %s", uid, redact_secrets(str(exc)))

    async def set_owner_session(self, user_id: int, session_string: str) -> Client:
        """Start and register the unique owner userbot session (Settings > Setup)."""
        uid = int(user_id)
        async with self._lock:
            existing = self._sessions.pop(uid, None)
            if existing is not None:
                await self._safe_stop(existing)

            client = Client(
                name=f"owner_user_{uid}",
                api_id=self.config.api_id,
                api_hash=self.config.api_hash,
                session_string=session_string,
                in_memory=True,
                no_updates=True,
                sleep_threshold=0,
            )
            await with_flood_wait(client.start)
            self._sessions[uid] = client
            self._owner_user_id = uid
            self._main_client = client
            self._main_user_id = uid
            return client

    async def set_main_session(self, user_id: int, session_string: str) -> Client:
        """Backward-compatible alias for set_owner_session()."""
        return await self.set_owner_session(user_id, session_string)

    def get_owner_session(self) -> Client | None:
        """Return ONLY the owner session configured via Setup (never falls back to other accounts)."""
        if self._owner_user_id is not None and self._owner_user_id in self._sessions:
            return self._sessions[self._owner_user_id]
        return self._main_client

    def get_owner_user_id(self) -> int | None:
        """Return the user_id of the active owner session, or None."""
        if self._owner_user_id is not None and self._owner_user_id in self._sessions:
            return self._owner_user_id
        return self._main_user_id

    def get_main_session(self) -> Client | None:
        """Backward-compatible alias for get_owner_session()."""
        return self.get_owner_session()

    async def add_session(self, user_id: int, session_string: str) -> Client:
        """Start and register a logged-in user session client."""
        uid = int(user_id)
        async with self._lock:
            existing = self._sessions.pop(uid, None)
            if existing is not None:
                await self._safe_stop(existing)

            client = Client(
                name=f"user_{uid}",
                api_id=self.config.api_id,
                api_hash=self.config.api_hash,
                session_string=session_string,
                in_memory=True,
                no_updates=True,
                sleep_threshold=0,
            )
            await with_flood_wait(client.start)
            self._sessions[uid] = client
            return client

    async def remove_session(self, user_id: int) -> None:
        """Stop and unregister a user session client."""
        uid = int(user_id)
        async with self._lock:
            client = self._sessions.pop(uid, None)
            if self._owner_user_id == uid:
                self._owner_user_id = None
            if self._main_user_id == uid:
                self._main_user_id = None
                self._main_client = None
        if client is not None:
            await self._safe_stop(client)

    def get_session(self, user_id: int) -> Client | None:
        """Return the started Client for a saved account user_id."""
        uid = int(user_id)
        if uid in self._sessions:
            return self._sessions[uid]
        if self._main_client is not None and self._main_user_id == uid:
            return self._main_client
        if self._env_operator is not None and self._env_operator_id == uid:
            return self._env_operator
        return None

    def all_sessions(self) -> list[Client]:
        """Return all active user sessions (owner/env operator first, then other accounts)."""
        out: list[Client] = []
        seen_ids: set[int] = set()
        owner_client = self.get_owner_session()
        owner_id = self.get_owner_user_id()
        if owner_client is not None and owner_id is not None:
            out.append(owner_client)
            seen_ids.add(owner_id)
        if self._env_operator is not None and self._env_operator_id is not None and self._env_operator_id not in seen_ids:
            out.append(self._env_operator)
            seen_ids.add(self._env_operator_id)
        for uid, client in self._sessions.items():
            if uid not in seen_ids:
                out.append(client)
                seen_ids.add(uid)
        return out

    def get_primary_session(self) -> Client | None:
        """Return the owner session if configured, else None (no cross-account fallback)."""
        return self.get_owner_session()

    async def find_session_for_chat(self, chat_ref: int | str) -> tuple[Client, Any] | None:
        """Find the first active user session that can access chat_ref."""
        for client in self.all_sessions():
            try:
                chat = await resolve_channel_safely(client, chat_ref)
                if chat is not None:
                    return client, chat
            except Exception:
                continue
        return None

    async def stop_all(self) -> None:
        """Stop all user sessions cleanly."""
        async with self._lock:
            sessions = list(self._sessions.values())
            self._sessions.clear()
            main_c = self._main_client
            self._main_client = None
            self._main_user_id = None
            env_op = self._env_operator
            self._env_operator = None
        for client in sessions:
            await self._safe_stop(client)
        if main_c is not None:
            await self._safe_stop(main_c)
        if env_op is not None:
            await self._safe_stop(env_op)

    @staticmethod
    async def _safe_stop(client: Client) -> None:
        try:
            await client.stop()
        except Exception:
            pass
