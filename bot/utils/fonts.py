"""Unicode typography helpers (Mathematical Sans-Serif Bold & Small Caps)."""

from __future__ import annotations

import html
import re

_SMALL_CAPS_MAP: dict[str, str] = {
    "a": "\u1d00",  # ᴀ
    "b": "\u0299",  # ʙ
    "c": "\u1d04",  # ᴄ
    "d": "\u1d05",  # ᴅ
    "e": "\u1d07",  # ᴇ
    "f": "\ua730",  # ꜰ
    "g": "\u0262",  # ɢ
    "h": "\u029c",  # ʜ
    "i": "\u026a",  # ɪ
    "j": "\u1d0a",  # ᴊ
    "k": "\u1d0b",  # ᴋ
    "l": "\u029f",  # ʟ
    "m": "\u1d0d",  # ᴍ
    "n": "\u0274",  # ɴ
    "o": "\u1d0f",  # ᴏ
    "p": "\u1d18",  # ᴘ
    "q": "\u01eb",  # ǫ (small caps has no true q glyph)
    "r": "\u0280",  # ʀ
    "s": "\ua731",  # ꜱ
    "t": "\u1d1b",  # ᴛ
    "u": "\u1d1c",  # ᴜ
    "v": "\u1d20",  # ᴠ
    "w": "\u1d21",  # ᴡ
    "x": "x",       # x (left as is)
    "y": "\u028f",  # ʏ
    "z": "\u1d22",  # ᴢ
}

_SMALL_CAPS_TABLE = str.maketrans(
    {
        **{k: v for k, v in _SMALL_CAPS_MAP.items()},
        **{k.upper(): v for k, v in _SMALL_CAPS_MAP.items()},
    }
)

_SANS_BOLD_DICT: dict[str, str] = {
    **{chr(ord("A") + i): chr(0x1D5D4 + i) for i in range(26)},
    **{chr(ord("a") + i): chr(0x1D5EE + i) for i in range(26)},
    **{chr(ord("0") + i): chr(0x1D7EC + i) for i in range(10)},
}
_SANS_BOLD_TABLE = str.maketrans(_SANS_BOLD_DICT)

# Segments that MUST NEVER be transformed by small_caps (or sans_bold where applicable).
_PROTECTED_SMALL_CAPS_RE = re.compile(
    r"("
    r"<pre(?:\s[^>]*)?>[\s\S]*?</pre>"
    r"|<code(?:\s[^>]*)?>[\s\S]*?</code>"
    r"|```[\s\S]*?```"
    r"|`[^`\n]+`"
    r"|<[^>]+>"
    r"|https?://[^\s<>\"')]+"
    r"|(?:www\.|t\.me/|telegram\.me/|telegram\.dog/)[^\s<>\"')]+"
    r"|\b\d{5,15}:[A-Za-z0-9_-]{20,64}\b"
    r"|@[A-Za-z0-9_]{3,}"
    r"|(?<![A-Za-z0-9_/])/[A-Za-z][A-Za-z0-9_]*(?:@[A-Za-z0-9_]+)?"
    r")",
    re.IGNORECASE,
)

_PROTECTED_SANS_BOLD_RE = re.compile(
    r"("
    r"https?://[^\s<>\"')]+"
    r"|(?:t\.me/|telegram\.me/|telegram\.dog/)[^\s<>\"')]+"
    r"|\b\d{5,15}:[A-Za-z0-9_-]{20,64}\b"
    r"|@[A-Za-z0-9_]{3,}"
    r"|(?<![A-Za-z0-9_/])/[A-Za-z][A-Za-z0-9_]*(?:@[A-Za-z0-9_]+)?"
    r")",
    re.IGNORECASE,
)


def small_caps(text: str) -> str:
    """Convert bot message text to Unicode small caps while preserving protected tokens.

    Preserves commands, IDs, @usernames, URLs, tokens, emojis, digits, HTML tags,
    and <code>/<pre>/markdown code blocks verbatim.
    """
    if not text:
        return text
    parts = _PROTECTED_SMALL_CAPS_RE.split(text)
    out: list[str] = []
    for idx, part in enumerate(parts):
        if not part:
            continue
        if idx % 2 == 1:
            out.append(part)
        else:
            out.append(part.translate(_SMALL_CAPS_TABLE))
    return "".join(out)


def sans_bold(text: str) -> str:
    """Convert inline button label text to Unicode Mathematical Sans-Serif Bold."""
    if not text:
        return text
    parts = _PROTECTED_SANS_BOLD_RE.split(text)
    out: list[str] = []
    for idx, part in enumerate(parts):
        if not part:
            continue
        if idx % 2 == 1:
            out.append(part)
        else:
            out.append(part.translate(_SANS_BOLD_TABLE))
    return "".join(out)


def esc(value: object) -> str:
    """HTML-escape dynamic strings before embedding them in ParseMode.HTML messages."""
    return html.escape(str(value), quote=False)
