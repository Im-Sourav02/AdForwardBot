"""Shared admin authorization and callback rate-limit guards."""

from __future__ import annotations

from typing import Any

from pyrogram.types import CallbackQuery, Message

from bot.app import AppContext
from bot.ui.sender import answer_ui, reply_ui


def _display_name_from_user(user: Any) -> str | None:
    """Extract a clean human display name from a Kurigram User object."""
    full = " ".join(p for p in [getattr(user, "first_name", None), getattr(user, "last_name", None)] if p).strip()
    if full:
        return full
    uname = getattr(user, "username", None)
    if uname:
        return f"@{uname}"
    return None


async def _sync_unknown_admin_name(ctx: AppContext, admin_doc: dict[str, Any], user: Any) -> None:
    """Fill in the real name automatically the first time an Unknown admin interacts."""
    current = (admin_doc.get("name") or "").strip()
    if current in ("Unknown", "", "Owner"):
        real_name = _display_name_from_user(user)
        if real_name:
            await ctx.db.update_admin_name(int(admin_doc["user_id"]), real_name)


async def can_manage_admins(ctx: AppContext, user_id: int) -> bool:
    """Return True if user_id is authorized to add or remove admins."""
    uid = int(user_id)
    if uid == int(ctx.config.owner_id):
        return True
    if ctx.config.admins_can_manage_admins:
        return await ctx.db.is_admin(uid)
    return False


async def require_admin_message(ctx: AppContext, message: Message) -> int | None:
    """Verify caller against MongoDB admins collection on every incoming message.

    Returns caller user_id if authorized, else sends denial (in private chats) and returns None.
    """
    user = getattr(message, "from_user", None)
    if user is None:
        return None
    uid = int(user.id)
    admin_doc = await ctx.db.get_admin(uid)
    if admin_doc is not None:
        await _sync_unknown_admin_name(ctx, admin_doc, user)
        if hasattr(ctx, "stop_account_status_watch"):
            ctx.stop_account_status_watch(uid)
        return uid
    await reply_ui(message, "Access denied. This bot is restricted to admins.")
    return None


async def require_admin_callback(ctx: AppContext, query: CallbackQuery) -> int | None:
    """Verify caller against MongoDB admins collection and enforce per-user rate limiting."""
    user = getattr(query, "from_user", None)
    if user is None:
        await answer_ui(query, "Access denied.", show_alert=True)
        return None
    uid = int(user.id)
    admin_doc = await ctx.db.get_admin(uid)
    if admin_doc is None:
        await answer_ui(query, "Access denied. Admin only.", show_alert=True)
        return None
    await _sync_unknown_admin_name(ctx, admin_doc, user)
    if not ctx.rate_limiter.allow(uid):
        await answer_ui(query, "Slow down, please wait a moment.")
        return None
    data = str(getattr(query, "data", "") or "")
    if hasattr(ctx, "stop_account_status_watch") and not (
        data.startswith("acc:") or data.startswith("acc_pause:") or data.startswith("acc_resume:")
    ):
        ctx.stop_account_status_watch(uid)
    return uid
