"""Inline keyboard button helpers with strict typography and native ButtonStyle."""

from __future__ import annotations

from pyrogram.enums import ButtonStyle
from pyrogram.types import InlineKeyboardButton

from bot.utils.fonts import sans_bold

MAX_CALLBACK_BYTES = 64


def btn(
    text: str,
    data: str,
    style: ButtonStyle | None = None,
) -> InlineKeyboardButton:
    """Create an InlineKeyboardButton with sans_bold text and validated callback_data.

    Args:
        text: Human-readable button label (converted via sans_bold).
        data: Callback payload (must be <= 64 UTF-8 bytes).
        style: Native Telegram ButtonStyle; defaults to ButtonStyle.DEFAULT.
    """
    encoded_len = len(data.encode("utf-8"))
    if encoded_len == 0 or encoded_len > MAX_CALLBACK_BYTES:
        raise ValueError(f"callback_data must be 1..64 UTF-8 bytes, got {encoded_len} bytes: {data!r}")

    return InlineKeyboardButton(
        text=sans_bold(text),
        callback_data=data,
        style=style if style is not None else ButtonStyle.DEFAULT,
    )


def toggle_btn(label: str, is_on: bool, data: str) -> InlineKeyboardButton:
    """Create an ON/OFF toggle button: SUCCESS (green) when on, DANGER (red) when off."""
    return btn(
        label,
        data,
        style=ButtonStyle.SUCCESS if is_on else ButtonStyle.DANGER,
    )


def select_btn(label: str, selected: bool, data: str) -> InlineKeyboardButton:
    """Create a multi-select button: SUCCESS (green) when selected, DEFAULT when unselected."""
    prefix = "✓ " if selected else ""
    return btn(
        f"{prefix}{label}",
        data,
        style=ButtonStyle.SUCCESS if selected else ButtonStyle.DEFAULT,
    )
