"""Cryptographic helpers, secret redaction, and logging security filter."""

from __future__ import annotations

import logging
import re

from cryptography.fernet import Fernet, InvalidToken

_BOT_TOKEN_RE = re.compile(r"\b\d{5,15}:[A-Za-z0-9_-]{20,64}\b")
_SESSION_RE = re.compile(r"\b[A-Za-z0-9_-]{120,}=*\b")
_PHONE_RE = re.compile(r"(?<!\d)\+\d{7,15}(?!\d)")
_KV_SECRET_RE = re.compile(
    r"(?i)(\b(?:2fa|password|passwd|pwd|secret|api_hash|encryption_key|session|session_string|session_enc)\s*[:=]\s*)(?:'[^']*'|\"[^\"]*\"|[^\s,;]+)"
)
_KV_CODE_RE = re.compile(
    r"(?i)(\b(?:otp|login_code|phone_code|code)(?:\s*[:=]|\s+))\s*(\d(?:\s*\d){3,7})\b"
)


class SecretCipher:
    """Encrypt and decrypt sensitive credentials using Fernet symmetric encryption."""

    def __init__(self, encryption_key: str) -> None:
        key_bytes = encryption_key.encode("utf-8") if isinstance(encryption_key, str) else encryption_key
        self._fernet = Fernet(key_bytes)

    def encrypt(self, plaintext: str) -> str:
        """Encrypt a plaintext string into a UTF-8 Fernet token."""
        if not plaintext:
            raise ValueError("Cannot encrypt empty secret.")
        return self._fernet.encrypt(plaintext.encode("utf-8")).decode("utf-8")

    def decrypt(self, ciphertext: str) -> str:
        """Decrypt a UTF-8 Fernet token back into plaintext."""
        if not ciphertext:
            raise ValueError("Cannot decrypt empty ciphertext.")
        try:
            return self._fernet.decrypt(ciphertext.encode("utf-8")).decode("utf-8")
        except InvalidToken as exc:
            raise ValueError("Failed to decrypt secret: invalid ENCRYPTION_KEY or corrupted data.") from exc


def generate_encryption_key() -> str:
    """Generate a fresh Fernet key string suitable for `.env`."""
    return Fernet.generate_key().decode("utf-8")


def redact_secrets(text: str) -> str:
    """Scrub bot tokens, session strings, phone numbers, login codes, and 2FA passwords."""
    if not text:
        return text
    cleaned = _BOT_TOKEN_RE.sub("<REDACTED_TOKEN>", text)
    cleaned = _SESSION_RE.sub("<REDACTED_SESSION>", cleaned)
    cleaned = _PHONE_RE.sub("<REDACTED_PHONE>", cleaned)
    cleaned = _KV_CODE_RE.sub(r"\1<REDACTED_CODE>", cleaned)
    cleaned = _KV_SECRET_RE.sub(r"\1<REDACTED_SECRET>", cleaned)
    return cleaned


class SecretRedactionFilter(logging.Filter):
    """Logging filter that masks sensitive secrets in EVERY log record before emission."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            formatted_msg = record.getMessage()
            record.msg = redact_secrets(formatted_msg)
            record.args = ()
        except Exception:
            record.msg = redact_secrets(str(record.msg))
        if record.exc_text:
            record.exc_text = redact_secrets(record.exc_text)
        return True
