"""Centralized outgoing message/edit/callback helpers enforcing small_caps typography."""

from __future__ import annotations

from typing import Any

from pyrogram import Client, enums, errors
from pyrogram.types import CallbackQuery, InlineKeyboardMarkup, LinkPreviewOptions, Message

from bot.utils.flood import with_flood_wait
from bot.utils.fonts import small_caps


async def send_ui(
    client: Client,
    chat_id: int | str,
    text: str,
    reply_markup: InlineKeyboardMarkup | None = None,
    *,
    disable_web_page_preview: bool = True,
) -> Message:
    """Send a bot message with small_caps typography and FloodWait protection."""
    formatted = small_caps(text)
    preview_opts = LinkPreviewOptions(is_disabled=disable_web_page_preview)
    return await with_flood_wait(
        lambda: client.send_message(
            chat_id=chat_id,
            text=formatted,
            parse_mode=enums.ParseMode.HTML,
            reply_markup=reply_markup,
            link_preview_options=preview_opts,
        )
    )


async def reply_ui(
    message: Message,
    text: str,
    reply_markup: InlineKeyboardMarkup | None = None,
    *,
    disable_web_page_preview: bool = True,
) -> Message:
    """Reply to a message with small_caps typography and FloodWait protection."""
    formatted = small_caps(text)
    preview_opts = LinkPreviewOptions(is_disabled=disable_web_page_preview)
    return await with_flood_wait(
        lambda: message.reply_text(
            text=formatted,
            parse_mode=enums.ParseMode.HTML,
            reply_markup=reply_markup,
            link_preview_options=preview_opts,
        )
    )


async def edit_ui(
    target: CallbackQuery | Message,
    text: str,
    reply_markup: InlineKeyboardMarkup | None = None,
    *,
    disable_web_page_preview: bool = True,
) -> Message | bool | None:
    """Edit an existing bot message with small_caps typography, ignoring MessageNotModified."""
    formatted = small_caps(text)
    preview_opts = LinkPreviewOptions(is_disabled=disable_web_page_preview)
    msg = target.message if hasattr(target, "message") and getattr(target, "message", None) is not None else target
    try:
        return await with_flood_wait(
            lambda: msg.edit_text(
                text=formatted,
                parse_mode=enums.ParseMode.HTML,
                reply_markup=reply_markup,
                link_preview_options=preview_opts,
            )
        )
    except errors.MessageNotModified:
        return None


async def edit_markup_ui(
    target: CallbackQuery | Message,
    reply_markup: InlineKeyboardMarkup | None,
) -> Any:
    """Edit only a message's inline keyboard markup via edit_message_reply_markup."""
    try:
        if hasattr(target, "edit_message_reply_markup"):
            return await with_flood_wait(
                lambda: target.edit_message_reply_markup(reply_markup=reply_markup)
            )
        msg = target.message if hasattr(target, "message") and getattr(target, "message", None) is not None else target
        return await with_flood_wait(
            lambda: msg.edit_reply_markup(reply_markup=reply_markup)
        )
    except errors.MessageNotModified:
        return None


async def answer_ui(
    query: CallbackQuery,
    text: str | None = None,
    *,
    show_alert: bool = False,
) -> bool:
    """Answer a callback query, formatting any alert/toast text with small_caps."""
    formatted = small_caps(text) if text else None
    try:
        return await with_flood_wait(
            lambda: query.answer(text=formatted, show_alert=show_alert)
        )
    except errors.RPCError:
        return False
