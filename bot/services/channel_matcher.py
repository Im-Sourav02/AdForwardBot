"""Backup-account dialog indexing, strict same-name matching, and real-message counting."""

from __future__ import annotations

import asyncio
import inspect
import logging
from dataclasses import dataclass, field
from typing import Any

from pyrogram import Client, enums, errors, raw, types

from bot.utils.flood import extract_wait_seconds, format_rpc_error, is_session_fatal_error, with_flood_wait

log = logging.getLogger(__name__)


def normalize_main_kind(chat_type: str | None) -> str:
    """Map destination channels.type onto 'broadcast' vs 'megagroup'."""
    t = str(chat_type or "channel").lower()
    if t in ("group", "supergroup", "megagroup", "forum"):
        return "megagroup"
    return "broadcast"


def _chat_kind_from_obj(chat: Any) -> str | None:
    """Return 'broadcast', 'megagroup', or None if not a cloneable channel/supergroup."""
    if getattr(chat, "is_banned", False):
        return None
    ctype = getattr(chat, "type", None)
    if ctype == enums.ChatType.CHANNEL or str(ctype).lower() in ("channel", "chattype.channel"):
        return "broadcast"
    if ctype in (enums.ChatType.SUPERGROUP, enums.ChatType.FORUM, enums.ChatType.GROUP) or str(ctype).lower() in (
        "supergroup",
        "forum",
        "group",
        "megagroup",
        "chattype.supergroup",
        "chattype.forum",
        "chattype.group",
    ):
        return "megagroup"
    return None


@dataclass(slots=True)
class DialogCandidate:
    """Single indexed channel/megagroup owned or joined by a backup user session."""

    id: int
    title: str
    kind: str  # "broadcast" | "megagroup"
    role: str  # "creator" | "admin" | "member"
    can_add_admins: bool | None
    members_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": int(self.id),
            "title": self.title,
            "kind": self.kind,
            "role": self.role,
            "can_add_admins": self.can_add_admins,
            "members_count": int(self.members_count),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DialogCandidate:
        return cls(
            id=int(data["id"]),
            title=str(data["title"]),
            kind=str(data["kind"]),
            role=str(data["role"]),
            can_add_admins=data.get("can_add_admins"),
            members_count=int(data.get("members_count") or 0),
        )


@dataclass(slots=True)
class DialogTitleIndex:
    """Per-run title index (`exact_title -> [DialogCandidate]`) with consumed ID tracking."""

    by_title: dict[str, list[DialogCandidate]] = field(default_factory=dict)
    _seen_ids: set[int] = field(default_factory=set)
    consumed_ids: set[int] = field(default_factory=set)

    def add_candidate(self, cand: DialogCandidate) -> None:
        cid = int(cand.id)
        if cid in self._seen_ids:
            return
        self._seen_ids.add(cid)
        self.by_title.setdefault(cand.title, []).append(cand)

    def mark_consumed(self, chat_id: int) -> None:
        self.consumed_ids.add(int(chat_id))

    def mark_created(self, *, chat_id: int, title: str, kind: str) -> None:
        cid = int(chat_id)
        self.add_candidate(
            DialogCandidate(
                id=cid,
                title=title,
                kind=kind,
                role="creator",
                can_add_admins=True,
                members_count=1,
            )
        )
        self.consumed_ids.add(cid)


def _candidate_from_chat(chat: Any) -> DialogCandidate | None:
    kind = _chat_kind_from_obj(chat)
    if kind is None:
        return None
    title = getattr(chat, "title", None)
    if not isinstance(title, str) or title == "":
        return None

    cid = int(getattr(chat, "id", 0))
    if cid == 0:
        return None

    raw_ch = getattr(chat, "raw", None)
    is_creator = bool(getattr(chat, "is_creator", False))
    explicit_role = getattr(chat, "role", None)
    privs = getattr(chat, "admin_privileges", None) or getattr(chat, "privileges", None)
    raw_rights = getattr(chat, "admin_rights", None) or getattr(raw_ch, "admin_rights", None)

    can_add_admins: bool | None = None
    if is_creator or explicit_role == "creator":
        role = "creator"
        can_add_admins = True
    elif privs is not None:
        role = "admin"
        can_add_admins = bool(getattr(privs, "can_promote_members", getattr(privs, "add_admins", False)))
    elif raw_rights is not None:
        role = "admin"
        can_add_admins = bool(getattr(raw_rights, "add_admins", getattr(raw_rights, "can_promote_members", False)))
    elif getattr(chat, "is_admin", False) or explicit_role == "admin":
        role = "admin"
        can_add_admins = getattr(chat, "can_add_admins", None)
    else:
        role = str(explicit_role or "member")
        can_add_admins = False

    members_count = int(
        getattr(chat, "members_count", None)
        or getattr(raw_ch, "participants_count", None)
        or 0
    )
    return DialogCandidate(
        id=cid,
        title=title,
        kind=kind,
        role=role,
        can_add_admins=can_add_admins,
        members_count=members_count,
    )


async def _scan_folder_raw(
    client: Client,
    folder_id: int,
    index: DialogTitleIndex,
    *,
    bot_name: str,
) -> None:
    """Scan all dialogs in folder_id (0=main, 1=archived) via raw messages.GetDialogs."""
    offset_date = 0
    offset_id = 0
    offset_peer: Any = raw.types.InputPeerEmpty()
    seen_peers: set[int] = set()

    while True:
        res = await with_flood_wait(
            lambda od=offset_date, oi=offset_id, op=offset_peer: client.invoke(
                raw.functions.messages.GetDialogs(
                    offset_date=od,
                    offset_id=oi,
                    offset_peer=op,
                    limit=100,
                    hash=0,
                    folder_id=folder_id,
                )
            ),
            method="messages.GetDialogs",
            bot_name=bot_name,
        )
        if isinstance(res, raw.types.messages.DialogsNotModified) or not getattr(res, "dialogs", None):
            return

        chats_map = {c.id: c for c in getattr(res, "chats", []) or []}
        msg_dates: dict[int, tuple[int, int]] = {}
        for m in getattr(res, "messages", []) or []:
            if isinstance(m, raw.types.MessageEmpty):
                continue
            from pyrogram import utils as p_utils

            pid = p_utils.get_peer_id(m.peer_id)
            msg_dates[pid] = (int(getattr(m, "id", 0)), int(getattr(m, "date", 0)))

        batch_added = 0
        last_peer_id: int | None = None
        for d in res.dialogs:
            if not isinstance(d, raw.types.Dialog):
                continue
            from pyrogram import utils as p_utils

            raw_pid = p_utils.get_raw_peer_id(d.peer)
            if raw_pid in seen_peers:
                continue
            seen_peers.add(raw_pid)
            batch_added += 1

            raw_chat = chats_map.get(raw_pid)
            if isinstance(raw_chat, raw.types.Channel):
                parsed = await types.Chat._parse_channel_chat(client, raw_chat)
                if parsed is not None:
                    last_peer_id = int(parsed.id)
                    cand = _candidate_from_chat(parsed)
                    if cand is not None:
                        index.add_candidate(cand)

        if len(res.dialogs) < 100 or batch_added == 0 or last_peer_id is None:
            return

        last_mid, last_mdate = msg_dates.get(last_peer_id, (0, 0))
        if last_mid == offset_id and last_mdate == offset_date:
            return
        offset_id = last_mid
        offset_date = last_mdate
        offset_peer = await client.resolve_peer(last_peer_id)


async def _scan_mock_dialogs(
    client: Any,
    index: DialogTitleIndex,
    *,
    from_archive: bool | None,
    bot_name: str,
) -> None:
    """Iterate custom/test `get_dialogs` safely handling FloodWait during iteration."""
    while True:
        try:
            if from_archive is not None:
                agen = client.get_dialogs(from_archive=from_archive)
            else:
                agen = client.get_dialogs()
            async for dialog in agen:
                chat = getattr(dialog, "chat", dialog)
                cand = _candidate_from_chat(chat)
                if cand is not None:
                    index.add_candidate(cand)
            return
        except errors.FloodWait as fw:
            wait_s = extract_wait_seconds(fw) or 5
            if wait_s > 600:
                raise
            log.warning(
                "FloodWait (%ss) during get_dialogs for %s; sleeping %ss",
                wait_s,
                bot_name,
                wait_s + 1,
            )
            await asyncio.sleep(wait_s + 1)
        except Exception as exc:
            if is_session_fatal_error(exc):
                raise
            log.warning("Dialog scan failed for %s: %s", bot_name, format_rpc_error(exc))
            return


async def build_dialog_title_index(client: Any, *, bot_name: str = "-") -> DialogTitleIndex:
    """Scan all dialogs (folders 0 and 1, FloodWait-safe) once per queue run and index by exact title."""
    index = DialogTitleIndex()
    if client is None:
        return index

    # Use raw folder-0 + folder-1 GetDialogs on real Kurigram Clients so archive + FloodWait work explicitly
    is_real_client = (
        isinstance(client, Client)
        and type(client).get_dialogs is Client.get_dialogs
    )
    if is_real_client:
        for folder_id in (0, 1):
            try:
                await _scan_folder_raw(client, folder_id, index, bot_name=bot_name)
            except Exception as exc:
                if is_session_fatal_error(exc):
                    raise
                log.warning(
                    "Raw dialog scan failed (folder=%s) for %s: %s",
                    folder_id,
                    bot_name,
                    format_rpc_error(exc),
                )
        return index

    if not hasattr(client, "get_dialogs"):
        return index

    sig = inspect.signature(client.get_dialogs)
    if "from_archive" in sig.parameters:
        for archive_flag in (False, True):
            await _scan_mock_dialogs(client, index, from_archive=archive_flag, bot_name=bot_name)
    else:
        await _scan_mock_dialogs(client, index, from_archive=None, bot_name=bot_name)
    return index


async def _verify_candidate_rights(
    client: Any,
    cand: DialogCandidate,
    *,
    bot_name: str,
) -> bool:
    """Return True if account is creator or admin with add-admins right; resolves lazily if needed."""
    if cand.role == "creator":
        return True
    if cand.role != "admin":
        return False
    if cand.can_add_admins is not None:
        return bool(cand.can_add_admins)

    if not hasattr(client, "get_chat_member"):
        cand.can_add_admins = False
        return False

    try:
        member = await with_flood_wait(
            lambda cid=cand.id: client.get_chat_member(cid, "me"),
            method="get_chat_member",
            chat_id=cand.id,
            bot_name=bot_name,
        )
        status = getattr(member, "status", None)
        if status == enums.ChatMemberStatus.OWNER:
            cand.role = "creator"
            cand.can_add_admins = True
            return True
        if status == enums.ChatMemberStatus.ADMINISTRATOR:
            privs = getattr(member, "privileges", None)
            cand.can_add_admins = bool(
                privs and getattr(privs, "can_promote_members", getattr(privs, "add_admins", False))
            )
            return bool(cand.can_add_admins)
    except Exception as exc:
        log.debug("Failed verifying candidate %s rights for %s: %s", cand.id, bot_name, format_rpc_error(exc))
    cand.can_add_admins = False
    return False


async def match_main_channel(
    index: DialogTitleIndex,
    *,
    main_channel_id: int,
    title: str,
    main_type: str | None,
    excluded_ids: set[int],
    client: Any,
    bot_name: str = "-",
) -> tuple[list[DialogCandidate], list[str]]:
    """Apply strict same-name matching rules and return (eligible_candidates, skipped_no_rights_notes)."""
    target_kind = normalize_main_kind(main_type)
    blocked = set(excluded_ids) | index.consumed_ids | {int(main_channel_id)}

    candidates = index.by_title.get(title, [])
    eligible: list[DialogCandidate] = []
    skipped_notes: list[str] = []

    for cand in candidates:
        # Strict exact case-sensitive string equality, NO trimming/normalization/fuzzy matching
        if cand.title != title:
            continue
        if cand.kind != target_kind:
            continue
        if int(cand.id) in blocked:
            continue

        if await _verify_candidate_rights(client, cand, bot_name=bot_name):
            eligible.append(cand)
        else:
            skipped_notes.append(
                f"found same-name channel {cand.id}, but the account has no admin rights"
            )

    return eligible, skipped_notes


async def count_real_channel_messages(
    client: Any,
    chat_id: int,
    *,
    bot_name: str = "-",
) -> int:
    """Count non-service, non-empty messages in chat_id (FloodWait-safe)."""
    cid = int(chat_id)
    if hasattr(client, "get_chat_history"):
        total_fetched = 0
        real_fetched = 0
        while True:
            try:
                total_fetched = 0
                real_fetched = 0
                async for msg in client.get_chat_history(cid, limit=50):
                    total_fetched += 1
                    if getattr(msg, "service", None) is not None or getattr(msg, "empty", False):
                        continue
                    real_fetched += 1
                break
            except errors.FloodWait as fw:
                wait_s = extract_wait_seconds(fw) or 5
                await asyncio.sleep(wait_s + 1)
            except Exception as exc:
                log.debug("get_chat_history failed for %s: %s", cid, format_rpc_error(exc))
                break

        if total_fetched < 50:
            return real_fetched

        # Larger channel: refine approximate count using get_chat_history_count when available
        if hasattr(client, "get_chat_history_count"):
            try:
                raw_cnt = await with_flood_wait(
                    lambda: client.get_chat_history_count(cid),
                    method="get_chat_history_count",
                    chat_id=cid,
                    bot_name=bot_name,
                )
                service_seen = max(0, total_fetched - real_fetched)
                return max(real_fetched, int(raw_cnt) - service_seen)
            except Exception:
                pass
        return real_fetched

    if hasattr(client, "get_chat_history_count"):
        try:
            raw_cnt = await with_flood_wait(
                lambda: client.get_chat_history_count(cid),
                method="get_chat_history_count",
                chat_id=cid,
                bot_name=bot_name,
            )
            return max(0, int(raw_cnt))
        except Exception:
            pass
    return 0
