"""Telegram message link, channel ID, and forwarded origin parsing helpers."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

# Matches:
#   https://t.me/c/1234567890/42
#   https://t.me/c/1234567890/12/42?single
#   https://t.me/channel_username/42
#   https://telegram.me/channel_username/12/42
_LINK_RE = re.compile(
    r"^(?:https?://)?(?:www\.)?(?:t|telegram)\.(?:me|dog|org)/"
    r"(?:(c)/(\d+)|([A-Za-z][A-Za-z0-9_]{3,}))/"
    r"(?:(\d+)/)?(\d+)/?(?:\?.*)?$",
    re.IGNORECASE,
)

_CHANNEL_ID_RE = re.compile(r"^(-100\d{5,})$")


@dataclass(frozen=True, slots=True)
class ParsedMessageLink:
    """Result of parsing a Telegram channel post URL."""

    chat_ref: int | str
    message_id: int
    is_private: bool


def parse_message_link(text: str) -> ParsedMessageLink:
    """Parse a Telegram message link into (chat_ref, message_id, is_private).

    Raises ValueError with a user-friendly explanation if invalid.
    """
    cleaned = (text or "").strip()
    if not cleaned:
        raise ValueError("Empty link. Please send a valid Telegram post link.")
    if "/+" in cleaned or "joinchat" in cleaned.lower():
        raise ValueError("Invite links are not message links. Send a post link like https://t.me/channel/123.")

    match = _LINK_RE.match(cleaned)
    if not match:
        raise ValueError(
            "Invalid message link. Expected https://t.me/channel/123 or https://t.me/c/1234567890/123."
        )

    is_c, private_id, username, _topic_id, msg_id_str = match.groups()
    msg_id = int(msg_id_str)
    if msg_id <= 0:
        raise ValueError("Message ID must be a positive integer.")

    if is_c and private_id:
        return ParsedMessageLink(
            chat_ref=int(f"-100{private_id}"),
            message_id=msg_id,
            is_private=True,
        )

    assert username is not None
    if username.lower() in {"c", "s", "addstickers", "addemoji", "share", "proxy", "socks"}:
        raise ValueError("Invalid channel username in message link.")

    return ParsedMessageLink(
        chat_ref=username,
        message_id=msg_id,
        is_private=False,
    )


def parse_channel_id_input(text: str) -> int | None:
    """Parse a raw -100xxxxxxxxxx channel ID sent as text, or return None."""
    cleaned = (text or "").strip()
    match = _CHANNEL_ID_RE.match(cleaned)
    if not match:
        return None
    return int(match.group(1))


def extract_forwarded_channel(message: Any) -> tuple[int, str] | None:
    """Extract (channel_id, title) from a forwarded channel message in Kurigram 2.2+."""
    origin = getattr(message, "forward_origin", None)
    if origin is not None:
        chat = getattr(origin, "chat", None) or getattr(origin, "sender_chat", None)
        if chat is not None and getattr(chat, "id", None) is not None:
            cid = int(chat.id)
            title = getattr(chat, "title", None) or str(cid)
            return cid, title

    # Compatibility fallback if a Pyrogram-style mock sets forward_from_chat
    fwd_chat = getattr(message, "forward_from_chat", None)
    if fwd_chat is not None and getattr(fwd_chat, "id", None) is not None:
        cid = int(fwd_chat.id)
        title = getattr(fwd_chat, "title", None) or str(cid)
        return cid, title

    return None


def extract_forwarded_message_ref(message: Any) -> tuple[int, str, int] | None:
    """Extract (chat_id, title, message_id) from a forwarded channel/group post, or None."""
    origin = getattr(message, "forward_origin", None)
    if origin is not None:
        chat = getattr(origin, "chat", None) or getattr(origin, "sender_chat", None)
        msg_id = getattr(origin, "message_id", None) or getattr(message, "forward_from_message_id", None)
        if chat is not None and getattr(chat, "id", None) is not None and msg_id is not None and int(msg_id) > 0:
            cid = int(chat.id)
            title = getattr(chat, "title", None) or str(cid)
            return cid, title, int(msg_id)

    fwd_chat = getattr(message, "forward_from_chat", None)
    fwd_msg_id = getattr(message, "forward_from_message_id", None)
    if fwd_chat is not None and getattr(fwd_chat, "id", None) is not None and fwd_msg_id is not None and int(fwd_msg_id) > 0:
        cid = int(fwd_chat.id)
        title = getattr(fwd_chat, "title", None) or str(cid)
        return cid, title, int(fwd_msg_id)

    return None
