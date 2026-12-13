"""In-memory conversational state for interactive user flows."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any


@dataclass(slots=True)
class UserFlowState:
    """Tracks multi-step interactive user input per Telegram user ID."""

    flow: str
    data: dict[str, Any] = field(default_factory=dict)
    temp_client: Any = None


class StateManager:
    """Thread/task-safe in-memory store for conversational wizard states."""

    def __init__(self) -> None:
        self._states: dict[int, UserFlowState] = {}
        self._lock = asyncio.Lock()

    async def get(self, user_id: int) -> UserFlowState | None:
        """Return active flow state for a user, or None."""
        async with self._lock:
            return self._states.get(user_id)

    async def set(self, user_id: int, flow: str, data: dict[str, Any] | None = None, temp_client: Any = None) -> UserFlowState:
        """Replace any prior state for a user, disconnecting leftover temp clients."""
        old_client = None
        old_timer = None
        async with self._lock:
            prev = self._states.get(user_id)
            if prev is not None:
                if prev.temp_client is not None and prev.temp_client is not temp_client:
                    old_client = prev.temp_client
                old_timer = prev.data.get("timeout_task")
            state = UserFlowState(flow=flow, data=dict(data or {}), temp_client=temp_client)
            self._states[user_id] = state

        if old_timer is not None and not old_timer.done() and old_timer is not asyncio.current_task():
            old_timer.cancel()
        if old_client is not None:
            await self._safe_disconnect(old_client)
        return state

    async def clear(self, user_id: int) -> None:
        """Clear a user's flow state and clean up any temporary auth client."""
        old_client = None
        old_timer = None
        async with self._lock:
            prev = self._states.pop(user_id, None)
            if prev is not None:
                old_client = prev.temp_client
                old_timer = prev.data.get("timeout_task")
        if old_timer is not None and not old_timer.done() and old_timer is not asyncio.current_task():
            old_timer.cancel()
        if old_client is not None:
            await self._safe_disconnect(old_client)

    @staticmethod
    async def _safe_disconnect(client: Any) -> None:
        """Disconnect or stop a temporary login client without raising."""
        try:
            if getattr(client, "is_connected", False):
                await client.disconnect()
        except Exception:
            pass
