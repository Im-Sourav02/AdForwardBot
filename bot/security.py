"""Cryptographic helpers and log secret redaction."""

from __future__ import annotations

import re

from cryptography.fernet import Fernet, InvalidToken

_BOT_TOKEN_RE = re.compile(r"\b\d{5,15}:[A-Za-z0-9_-]{20,64}\b")
_SESSION_RE = re.compile(r"\b[A-Za-z0-9_-]{200,}=*\b")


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
    """Scrub Telegram bot tokens and long session strings from error/log strings."""
    if not text:
        return text
    cleaned = _BOT_TOKEN_RE.sub("<REDACTED_TOKEN>", text)
    cleaned = _SESSION_RE.sub("<REDACTED_SESSION>", cleaned)
    return cleaned
