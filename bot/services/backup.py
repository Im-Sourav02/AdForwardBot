"""Backup mirroring service copying new batches into backup account clone channels."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from pyrogram import enums, errors

from bot.db import Database
from bot.services.clients import UserSessionPool, resolve_channel_safely
from bot.services.promoter import PromoterService
from bot.utils.flood import format_rpc_error, with_flood_wait

log = logging.getLogger(__name__)


@dataclass(slots=True)
class MirrorResult:
    """Result of mirroring one chunk's destination messages into a single backup clone."""

    account_id: int
    account_name: str
    channel_id: int
    msg_ids: list[int]
    error: str | None = None


class BackupService:
    """Mirrors newly copied batches from destination channels into backup clone channels."""

    def __init__(
        self,
        db: Database,
        user_sessions: UserSessionPool,
        promoter: PromoterService,
    ) -> None:
        self.db = db
        self.user_sessions = user_sessions
        self.promoter = promoter

    async def mirror_to_clones(
        self,
        dest_channel_id: int,
        sent_msg_ids: list[int],
    ) -> list[MirrorResult]:
        """Mirror sent_msg_ids from dest_channel_id into all registered clone channels."""
        if not sent_msg_ids:
            return []

        channel_doc = await self.db.get_channel(dest_channel_id)
        if not channel_doc:
            return []

        clones: dict[str, int] = channel_doc.get("clones") or {}
        if not clones:
            return []

        accounts = await self.db.list_accounts()
        acc_names = {int(a["user_id"]): (a.get("name") or str(a["user_id"])) for a in accounts}

        results: list[MirrorResult] = []
        for account_id_str, clone_id in clones.items():
            account_id = int(account_id_str)
            clone_channel_id = int(clone_id)
            account_name = acc_names.get(account_id, str(account_id))
            client = self.user_sessions.get_session(account_id)
            if client is None:
                results.append(
                    MirrorResult(
                        account_id=account_id,
                        account_name=account_name,
                        channel_id=clone_channel_id,
                        msg_ids=[],
                        error="Account session offline",
                    )
                )
                continue

            mirrored_ids, err = await self._mirror_single_account(
                client=client,
                dest_channel_id=dest_channel_id,
                clone_channel_id=clone_channel_id,
                sent_msg_ids=sent_msg_ids,
            )
            results.append(
                MirrorResult(
                    account_id=account_id,
                    account_name=account_name,
                    channel_id=clone_channel_id,
                    msg_ids=mirrored_ids,
                    error=err,
                )
            )
        return results

    async def _mirror_single_account(
        self,
        *,
        client: Any,
        dest_channel_id: int,
        clone_channel_id: int,
        sent_msg_ids: list[int],
    ) -> tuple[list[int], str | None]:
        try:
            await resolve_channel_safely(client, clone_channel_id)
            try:
                await resolve_channel_safely(client, dest_channel_id)
            except (errors.ChannelPrivate, errors.PeerIdInvalid, errors.ChannelInvalid):
                joined = await self.promoter.ensure_session_joined_channel(client, dest_channel_id)
                if not joined:
                    return [], "Backup account is not a member of destination channel"

            copied = await with_flood_wait(
                lambda: client.forward_messages(
                    chat_id=clone_channel_id,
                    from_chat_id=dest_channel_id,
                    message_ids=sent_msg_ids,
                    hide_sender_name=True,
                )
            )
            msgs = copied if isinstance(copied, list) else ([copied] if copied else [])
            return [int(m.id) for m in msgs if m is not None], None
        except errors.ChatForwardsRestricted:
            return await self._mirror_via_download(
                client=client,
                dest_channel_id=dest_channel_id,
                clone_channel_id=clone_channel_id,
                sent_msg_ids=sent_msg_ids,
            )
        except Exception as exc:
            err = format_rpc_error(exc)
            log.warning(
                "Failed mirroring %s msgs from %s to clone %s: %s",
                len(sent_msg_ids),
                dest_channel_id,
                clone_channel_id,
                err,
            )
            return [], err

    @staticmethod
    async def _mirror_via_download(
        *,
        client: Any,
        dest_channel_id: int,
        clone_channel_id: int,
        sent_msg_ids: list[int],
    ) -> tuple[list[int], str | None]:
        """Fallback mirror path if a destination channel itself enables protected content."""
        mirrored_ids: list[int] = []
        try:
            messages = await with_flood_wait(
                lambda: client.get_messages(dest_channel_id, sent_msg_ids)
            )
            msg_list = messages if isinstance(messages, list) else ([messages] if messages else [])
            for msg in msg_list:
                if msg is None or getattr(msg, "empty", False):
                    continue
                if msg.text and not msg.media:
                    sent = await with_flood_wait(
                        lambda m=msg: client.send_message(
                            clone_channel_id,
                            text=m.text,
                            entities=m.entities,
                        )
                    )
                    if sent:
                        mirrored_ids.append(int(sent.id))
                elif msg.media:
                    path = await with_flood_wait(lambda m=msg: client.download_media(m))
                    if path:
                        try:
                            sent = await reupload_downloaded_media(client, clone_channel_id, msg, str(path))
                            if sent:
                                mirrored_ids.append(int(sent.id))
                        finally:
                            import os
                            try:
                                os.remove(str(path))
                            except OSError:
                                pass
            return mirrored_ids, None
        except Exception as exc:
            return mirrored_ids, format_rpc_error(exc)


async def reupload_downloaded_media(
    client: Any,
    chat_id: int,
    orig_msg: Any,
    file_path: str,
    caption_override: str | None = None,
) -> Any:
    """Re-upload a downloaded media file preserving type, metadata, and caption rules."""
    if caption_override is not None:
        caption = caption_override
        parse_mode = enums.ParseMode.HTML
        entities = None
    else:
        caption = orig_msg.caption or ""
        parse_mode = None
        entities = orig_msg.caption_entities

    if orig_msg.photo:
        return await with_flood_wait(
            lambda: client.send_photo(
                chat_id,
                file_path,
                caption=caption,
                parse_mode=parse_mode,
                caption_entities=entities,
            )
        )
    if orig_msg.video:
        return await with_flood_wait(
            lambda: client.send_video(
                chat_id,
                file_path,
                caption=caption,
                parse_mode=parse_mode,
                caption_entities=entities,
                duration=orig_msg.video.duration or 0,
                width=orig_msg.video.width or 0,
                height=orig_msg.video.height or 0,
                supports_streaming=True,
            )
        )
    if orig_msg.audio:
        return await with_flood_wait(
            lambda: client.send_audio(
                chat_id,
                file_path,
                caption=caption,
                parse_mode=parse_mode,
                caption_entities=entities,
                duration=orig_msg.audio.duration or 0,
                performer=orig_msg.audio.performer or "",
                title=orig_msg.audio.title or "",
            )
        )
    if orig_msg.voice:
        return await with_flood_wait(
            lambda: client.send_voice(
                chat_id,
                file_path,
                caption=caption,
                parse_mode=parse_mode,
                caption_entities=entities,
            )
        )
    if orig_msg.animation:
        return await with_flood_wait(
            lambda: client.send_animation(
                chat_id,
                file_path,
                caption=caption,
                parse_mode=parse_mode,
                caption_entities=entities,
            )
        )
    if orig_msg.video_note:
        return await with_flood_wait(lambda: client.send_video_note(chat_id, file_path))
    if orig_msg.sticker:
        return await with_flood_wait(lambda: client.send_sticker(chat_id, file_path))
    return await with_flood_wait(
        lambda: client.send_document(
            chat_id,
            file_path,
            caption=caption,
            parse_mode=parse_mode,
            caption_entities=entities,
        )
    )
