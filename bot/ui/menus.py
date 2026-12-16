"""Inline menu builders returning (text, InlineKeyboardMarkup) tuples."""

from __future__ import annotations

from typing import Any

from pyrogram.enums import ButtonStyle
from pyrogram.types import InlineKeyboardMarkup

from bot.ui.buttons import btn, select_btn, toggle_btn
from bot.utils.fonts import esc


def _truncate_label(text: str, max_len: int = 32) -> str:
    """Shorten long channel or bot names cleanly for button labels."""
    clean = (text or "").strip() or "Unnamed"
    if len(clean) <= max_len:
        return clean
    return clean[: max_len - 1] + "…"


# ------------------------------------------------------------------
# Start Menu
# ------------------------------------------------------------------
def start_menu() -> tuple[str, InlineKeyboardMarkup]:
    """Build the admin-only main start menu."""
    text = (
        "<b>Advanced Forward & Backup Bot</b>\n\n"
        "Select an option below to manage channels, backup accounts, "
        "forwarding jobs, or bot settings."
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Channels", "m:ch:0", style=ButtonStyle.PRIMARY),
                btn("Accounts", "m:acc", style=ButtonStyle.PRIMARY),
            ],
            [
                btn("Forward", "m:fwd", style=ButtonStyle.PRIMARY),
                btn("Delete", "del_start", style=ButtonStyle.PRIMARY),
            ],
            [
                btn("Settings", "m:set", style=ButtonStyle.PRIMARY),
            ],
        ]
    )
    return text, markup


def cancel_flow_menu(prompt_text: str) -> tuple[str, InlineKeyboardMarkup]:
    """Build a prompt with a single Cancel button for conversational input states."""
    markup = InlineKeyboardMarkup(
        [[btn("Cancel", "flow:x", style=ButtonStyle.DANGER)]]
    )
    return prompt_text, markup


# ------------------------------------------------------------------
# Channels Menu
# ------------------------------------------------------------------
def channels_menu(
    channels: list[dict[str, Any]],
    page: int,
    total_pages: int,
    total_count: int,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build the paginated destination channels menu (8 channels per page)."""
    text = (
        f"<b>Destination Channels</b>\n"
        f"Saved channels: <code>{total_count}</code>\n\n"
        "Tap a channel to inspect or disconnect it."
    )
    rows = []
    for ch in channels:
        raw_title = str(ch.get("title") or ch["channel_id"])
        if ch.get("approve_only"):
            label = f"{_truncate_label(raw_title, 20)} [approve-only]"
        else:
            label = _truncate_label(raw_title)
        rows.append([btn(label, f"ch:v:{ch['channel_id']}")])

    prev_page = max(0, page - 1)
    next_page = min(total_pages - 1, page + 1)
    rows.append(
        [
            btn("◀", f"ch:p:{prev_page}"),
            btn(f"{page + 1}/{total_pages}", "noop"),
            btn("▶", f"ch:p:{next_page}"),
        ]
    )
    rows.append(
        [
            btn("Add Channels", "ch:add", style=ButtonStyle.PRIMARY),
            btn("Back", "m:home"),
        ]
    )
    return text, InlineKeyboardMarkup(rows)


def channel_detail_menu(channel: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build single destination channel detail screen."""
    cid = channel["channel_id"]
    title = esc(channel.get("title") or str(cid))
    clones = channel.get("clones") or {}
    ao_label = "Yes" if channel.get("approve_only") else "No"
    text = (
        f"<b>Destination Channel</b>\n\n"
        f"Name: <b>{title}</b>\n"
        f"ID: <code>{cid}</code>\n"
        f"Approve-only: <b>{ao_label}</b>\n"
        f"Backup clones: <code>{len(clones)}</code>"
    )
    markup = InlineKeyboardMarkup(
        [
            [btn("Disconnect", f"ch:dc:{cid}", style=ButtonStyle.DANGER)],
            [btn("Back", "m:ch:0")],
        ]
    )
    return text, markup


def channel_disconnect_confirm_menu(channel: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build 'Sure?' confirmation menu for disconnecting a channel."""
    cid = channel["channel_id"]
    title = esc(channel.get("title") or str(cid))
    text = (
        f"<b>Disconnect Channel?</b>\n\n"
        f"Sure? This will remove <b>{title}</b> (<code>{cid}</code>) from the bot "
        "and revoke worker admin rights. The Telegram channel itself will not be deleted."
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Confirm", f"ch:dcc:{cid}", style=ButtonStyle.SUCCESS),
                btn("Cancel", f"ch:v:{cid}", style=ButtonStyle.DANGER),
            ]
        ]
    )
    return text, markup


# ------------------------------------------------------------------
# Accounts Menu
# ------------------------------------------------------------------
def accounts_menu(
    accounts: list[dict[str, Any]],
    pending_queue: int = 0,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build backup user accounts list menu."""
    text = (
        f"<b>Backup Accounts</b>\n"
        f"Connected accounts: <code>{len(accounts)}</code>\n"
        f"Pending clone creations: <code>{pending_queue}</code>\n\n"
        "Backup accounts own clone channels mirrored by workers."
    )
    rows = []
    for acc in accounts:
        raw_name = acc.get("name") or str(acc["user_id"])
        if acc.get("paused"):
            raw_name = f"{raw_name} (Paused)"
        rows.append([btn(_truncate_label(raw_name), f"acc:{acc['user_id']}")])
    rows.append([btn("Add Backup Account", "acc:add", style=ButtonStyle.PRIMARY)])
    rows.append([btn("Back", "m:home")])
    return text, InlineKeyboardMarkup(rows)


def account_status_menu(
    account: dict[str, Any],
    *,
    state_label: str,
    now_line: str,
    last_activity: str,
    clone_count: int = 0,
    error_text: str | None = None,
    disable_resume: bool = False,
    bots_in_use_text: str | None = None,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build live backup account status screen with Pause/Resume, Channels, Remove, and Back."""
    uid = int(account["user_id"])
    name = esc(account.get("name") or str(uid))
    uname = account.get("username")
    uname_line = f" (@{uname})" if uname else ""
    bots_line = f"\nBots in use: <code>{esc(bots_in_use_text)}</code>" if bots_in_use_text else ""
    error_block = f"\nReason: {esc(error_text)}" if error_text else ""
    text = (
        f"<b>Account Status</b>\n\n"
        f"Account: <b>{name}</b>{uname_line} (<code>{uid}</code>)\n"
        f"State: <b>{esc(state_label)}</b>\n"
        f"Now: {esc(now_line)}\n"
        f"Last activity: <code>{esc(last_activity)}</code>\n"
        f"Clone channels: <code>{clone_count}</code>"
        f"{bots_line}"
        f"{error_block}"
    )

    show_resume = state_label in ("Paused", "Error")
    if show_resume:
        if disable_resume:
            row0 = [btn("Remove", f"acc_rm:{uid}", style=ButtonStyle.DANGER)]
        else:
            row0 = [
                btn("Resume", f"acc_resume:{uid}", style=ButtonStyle.SUCCESS),
                btn("Remove", f"acc_rm:{uid}", style=ButtonStyle.DANGER),
            ]
    else:
        row0 = [
            btn("Pause", f"acc_pause:{uid}", style=ButtonStyle.PRIMARY),
            btn("Remove", f"acc_rm:{uid}", style=ButtonStyle.DANGER),
        ]
    markup = InlineKeyboardMarkup(
        [
            row0,
            [btn("Channels", f"acc_ch:{uid}:0", style=ButtonStyle.PRIMARY)],
            [btn("Back", "m:acc")],
        ]
    )
    return text, markup


def account_remove_confirm_menu(account: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build 'Sure?' confirmation before removing a backup account (clones stay on Telegram)."""
    uid = int(account["user_id"])
    name = esc(account.get("name") or str(uid))
    text = (
        f"<b>Remove Backup Account?</b>\n\n"
        f"Sure? This stops tasks for <b>{name}</b> (<code>{uid}</code>), removes its saved session, "
        "and deletes clone mappings. Cloned Telegram channels will NOT be deleted."
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", f"acc_rm_yes:{uid}", style=ButtonStyle.DANGER),
                btn("Cancel", f"acc:{uid}"),
            ]
        ]
    )
    return text, markup


def account_detail_menu(account: dict[str, Any], clone_count: int) -> tuple[str, InlineKeyboardMarkup]:
    """Backward-compatible wrapper around account_status_menu."""
    return account_status_menu(
        account,
        state_label="Paused" if account.get("paused") else "Idle",
        now_line="Idle: all caught up",
        last_activity="Unknown",
        clone_count=clone_count,
    )


# ------------------------------------------------------------------
# Settings Menu
# ------------------------------------------------------------------
def settings_keyboard(settings: dict[str, Any]) -> InlineKeyboardMarkup:
    """Build the Settings inline keyboard (reused for in-place markup flips)."""
    auto_pin = bool(settings.get("auto_pin", False))
    pin_label = f"Auto-pin text: {'ON' if auto_pin else 'OFF'}"
    return InlineKeyboardMarkup(
        [
            [btn("Caption", "st:cap"), btn("Admins", "adm_list:0")],
            [toggle_btn(pin_label, auto_pin, "st:pin")],
            [btn("Bots", "st:bots"), btn("Userbots", "ub_list:0")],
            [
                btn("Queue", "q_list:0"),
                btn("Setup", "set_setup", style=ButtonStyle.PRIMARY),
            ],
            [
                btn("Config Workers", "set_cfgw", style=ButtonStyle.PRIMARY),
                btn("Approve Only", "ao_start", style=ButtonStyle.PRIMARY),
            ],
            [btn("Back", "m:home")],
        ]
    )


def settings_menu(settings: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build the Settings menu screen."""
    caption = settings.get("caption")
    cap_preview = "Set" if caption else "Not set (keep original)"
    text = (
        "<b>Settings</b>\n\n"
        f"Custom caption: {cap_preview}\n"
        "Toggle auto-pinning of text messages or manage your worker bots."
    )
    return text, settings_keyboard(settings)


def caption_menu(caption: str | None) -> tuple[str, InlineKeyboardMarkup]:
    """Build the Caption management submenu."""
    if caption:
        text = f"<b>Custom Caption</b>\n\nCurrent caption:\n<pre>{esc(caption)}</pre>"
    else:
        text = "<b>Custom Caption</b>\n\nNo custom caption set. Original captions will be kept."
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Edit", "st:cap:ed", style=ButtonStyle.PRIMARY),
                btn("Clear", "st:cap:cl", style=ButtonStyle.DANGER),
            ],
            [btn("Back", "m:set")],
        ]
    )
    return text, markup


def bots_menu(bots: list[dict[str, Any]]) -> tuple[str, InlineKeyboardMarkup]:
    """Build the Worker Bots list menu."""
    text = (
        f"<b>Worker Bots</b>\n"
        f"Registered bots: <code>{len(bots)}</code>\n\n"
        "Tap a bot to enable, disable, or delete it."
    )
    rows = [
        [btn(_truncate_label(b.get("name") or f"Bot {b['bot_id']}"), f"bt:v:{b['bot_id']}")]
        for b in bots
    ]
    rows.append([btn("Add Bot", "bt:add", style=ButtonStyle.PRIMARY)])
    rows.append([btn("Back", "m:set")])
    return text, InlineKeyboardMarkup(rows)


def bot_detail_keyboard(bot: dict[str, Any]) -> InlineKeyboardMarkup:
    """Build the single worker bot keyboard (reused for instant toggle flips)."""
    bid = bot["bot_id"]
    enabled = bool(bot.get("enabled", True))
    status_label = "Enabled" if enabled else "Disabled"
    return InlineKeyboardMarkup(
        [
            [toggle_btn(status_label, enabled, f"bt:tg:{bid}")],
            [btn("Delete", f"bt:dl:{bid}", style=ButtonStyle.DANGER)],
            [btn("Back", "st:bots")],
        ]
    )


def bot_detail_menu(bot: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build the single worker bot detail screen."""
    bid = bot["bot_id"]
    name = esc(bot.get("name") or str(bid))
    uname = bot.get("username")
    uname_line = f"\nUsername: @{uname}" if uname else ""
    admin_count = len(bot.get("admin_in") or [])
    text = (
        f"<b>Worker Bot</b>\n\n"
        f"Name: <b>{name}</b>\n"
        f"Bot ID: <code>{bid}</code>"
        f"{uname_line}\n"
        f"Promoted in destinations: <code>{admin_count}</code>"
    )
    return text, bot_detail_keyboard(bot)


def bot_delete_confirm_menu(bot: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build 'Sure?' confirmation menu for deleting a worker bot."""
    bid = bot["bot_id"]
    name = esc(bot.get("name") or str(bid))
    text = (
        f"<b>Delete Worker Bot?</b>\n\n"
        f"Sure? This removes <b>{name}</b> from the bot list and revokes its admin "
        "rights in all saved destination channels."
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Confirm", f"bt:dlc:{bid}", style=ButtonStyle.SUCCESS),
                btn("Cancel", f"bt:v:{bid}", style=ButtonStyle.DANGER),
            ]
        ]
    )
    return text, markup


# ------------------------------------------------------------------
# Admin Management Menus
# ------------------------------------------------------------------
def admins_menu(
    admins: list[dict[str, Any]],
    page: int,
    total_pages: int,
    total_count: int,
    owner_id: int,
    can_manage: bool,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build the paginated Admins list screen (8 per page)."""
    text = (
        f"<b>Admins</b>\n"
        f"Authorized admins: <code>{total_count}</code>\n\n"
        "Tap an admin to view details."
    )
    rows = []
    for adm in admins:
        uid = int(adm["user_id"])
        raw_name = (adm.get("name") or "").strip()
        base_label = raw_name if (raw_name and raw_name != "Unknown") else str(uid)
        is_owner = adm.get("role") == "owner" or uid == int(owner_id)
        label = f"👑 {_truncate_label(base_label, 28)}" if is_owner else _truncate_label(base_label)
        rows.append([btn(label, f"adm:{uid}")])

    prev_page = max(0, page - 1)
    next_page = min(total_pages - 1, page + 1)
    rows.append(
        [
            btn("◀", f"adm_list:{prev_page}"),
            btn(f"{page + 1}/{total_pages}", "noop"),
            btn("▶", f"adm_list:{next_page}"),
        ]
    )

    if can_manage:
        rows.append(
            [
                btn("Add Admin", "adm_add", style=ButtonStyle.PRIMARY),
                btn("Back", "m:set"),
            ]
        )
    else:
        rows.append([btn("Back", "m:set")])
    return text, InlineKeyboardMarkup(rows)


def admin_detail_menu(
    admin: dict[str, Any],
    owner_id: int,
    viewer_id: int,
    can_manage: bool,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build the Admin detail screen with conditional Delete Admin button."""
    uid = int(admin["user_id"])
    raw_name = (admin.get("name") or "").strip() or "Unknown"
    is_owner = admin.get("role") == "owner" or uid == int(owner_id)
    role_label = "Owner" if is_owner else "Admin"
    crown = "👑 " if is_owner else ""
    text = (
        f"<b>Admin Details</b>\n\n"
        f"Name: {crown}<b>{esc(raw_name)}</b>\n"
        f"User ID: <code>{uid}</code>\n"
        f"Role: {role_label}"
    )

    buttons: list[list[Any]] = []
    if can_manage and not is_owner and uid != int(viewer_id):
        buttons.append([btn("Delete Admin", f"adm_del:{uid}", style=ButtonStyle.DANGER)])
    buttons.append([btn("Back", "adm_list:0")])
    return text, InlineKeyboardMarkup(buttons)


def admin_delete_confirm_menu(admin: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build 'Sure?' confirmation prompt for deleting an admin."""
    uid = int(admin["user_id"])
    name = esc((admin.get("name") or "").strip() or str(uid))
    text = (
        f"<b>Delete Admin?</b>\n\n"
        f"Sure? Remove <b>{name}</b> (<code>{uid}</code>) from admins?"
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", f"adm_del_yes:{uid}", style=ButtonStyle.DANGER),
                btn("Cancel", f"adm:{uid}"),
            ]
        ]
    )
    return text, markup


def admin_add_prompt_menu() -> tuple[str, InlineKeyboardMarkup]:
    """Build the Add Admin user ID prompt with DANGER Cancel button."""
    text = "<b>Add Admin</b>\n\nSend the user id of the new admin"
    markup = InlineKeyboardMarkup(
        [[btn("Cancel", "adm_cancel", style=ButtonStyle.DANGER)]]
    )
    return text, markup


# ------------------------------------------------------------------
# Forward Wizard Menus
# ------------------------------------------------------------------
def forward_channels_keyboard(
    channels: list[dict[str, Any]],
    selected_ids: set[int],
) -> InlineKeyboardMarkup:
    """Build the destination multi-select keyboard for the Forward flow."""
    rows = [
        [
            select_btn(
                _truncate_label(ch.get("title") or str(ch["channel_id"])),
                int(ch["channel_id"]) in selected_ids,
                f"fw:ch:{ch['channel_id']}",
            )
        ]
        for ch in channels
    ]
    all_selected = bool(channels) and all(int(ch["channel_id"]) in selected_ids for ch in channels)
    rows.append(
        [
            select_btn(
                "Deselect all" if all_selected else "Select all",
                all_selected,
                "fw:all",
            )
        ]
    )
    rows.append(
        [
            btn("Next", "fw:next", style=ButtonStyle.PRIMARY),
            btn("Cancel", "fw:x", style=ButtonStyle.DANGER),
        ]
    )
    return InlineKeyboardMarkup(rows)


def forward_channels_menu(
    source_title: str,
    first_id: int,
    last_id: int,
    channels: list[dict[str, Any]],
    selected_ids: set[int],
) -> tuple[str, InlineKeyboardMarkup]:
    """Build destination multi-select screen."""
    count = abs(last_id - first_id) + 1
    text = (
        f"<b>Forward Setup (Destinations)</b>\n\n"
        f"Source: <b>{esc(source_title)}</b>\n"
        f"Range: <code>{min(first_id, last_id)}</code> - <code>{max(first_id, last_id)}</code> "
        f"(<code>{count}</code> messages)\n\n"
        "Select one or more destination channels:"
    )
    return text, forward_channels_keyboard(channels, selected_ids)


def forward_mode_menu(
    source_title: str,
    dest_count: int,
    is_restricted: bool,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build the Ordered / Fast mode selection screen."""
    note = (
        "\n\nRestricted source detected: job will run sequentially via user session."
        if is_restricted
        else ""
    )
    text = (
        f"<b>Forward Setup (Mode)</b>\n\n"
        f"Source: <b>{esc(source_title)}</b>\n"
        f"Destinations: <code>{dest_count}</code>\n\n"
        "Choose forwarding mode:\n"
        "• Ordered: strict clockwise worker rotation.\n"
        "• Fast: independent parallel worker cooldowns."
        f"{note}"
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Ordered", "fw:m:o", style=ButtonStyle.PRIMARY),
                btn("Fast", "fw:m:f", style=ButtonStyle.PRIMARY),
            ],
            [
                btn("Back", "fw:back:ch"),
                btn("Cancel", "fw:x", style=ButtonStyle.DANGER),
            ],
        ]
    )
    return text, markup


def forward_sender_menu() -> tuple[str, InlineKeyboardMarkup]:
    """Ask which sender (Bots or Userbot) to use at the start of the Forward flow."""
    text = "<b>Send with?</b>\n\nChoose whether worker bots or a logged-in Userbot account will copy messages."
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Bots", "fw_sender:bots", style=ButtonStyle.PRIMARY),
                btn("Userbot", "fw_sender:userbot"),
            ],
            [btn("Cancel", "fw:x", style=ButtonStyle.DANGER)],
        ]
    )
    return text, markup


def forward_userbots_menu(
    accounts: list[dict[str, Any]],
    *,
    cancel_cb: str = "fw:x",
) -> tuple[str, InlineKeyboardMarkup]:
    """List all logged-in userbot accounts for selection in the Forward wizard."""
    text = "<b>Select Userbot</b>\n\nChoose which logged-in userbot account should send messages:"
    rows: list[list[Any]] = []
    for acc in accounts:
        uid = int(acc["user_id"])
        name = str(acc.get("name") or uid)
        prefix = "👑 " if (acc.get("is_owner") or acc.get("role") == "main") else ""
        rows.append([btn(_truncate_label(f"{prefix}{name}"), f"fw_acc:{uid}")])
    rows.append([btn("Cancel", cancel_cb, style=ButtonStyle.DANGER)])
    return text, InlineKeyboardMarkup(rows)


def forward_restricted_switch_menu(source_title: str) -> tuple[str, InlineKeyboardMarkup]:
    """Prompt to switch to Userbot when Bots was selected for a restricted source."""
    text = (
        f"<b>Restricted Source</b>\n\n"
        f"Source: <b>{esc(source_title)}</b>\n\n"
        "This source is restricted and needs the Userbot"
    )
    markup = InlineKeyboardMarkup(
        [
            [btn("Switch to Userbot", "fw_switch_userbot", style=ButtonStyle.PRIMARY)],
            [btn("Cancel", "fw:x", style=ButtonStyle.DANGER)],
        ]
    )
    return text, markup


def forward_start_menu(
    source_title: str,
    first_id: int,
    last_id: int,
    dest_titles: list[str],
    mode: str,
    caption: str | None,
    is_restricted: bool,
    sender: str = "bots",
    eta_text: str | None = None,
    account_name: str = "",
) -> tuple[str, InlineKeyboardMarkup]:
    """Build the final Start confirmation screen for a Forward job."""
    low, high = min(first_id, last_id), max(first_id, last_id)
    count = high - low + 1
    dest_lines = ", ".join(esc(t) for t in dest_titles)
    cap_label = "Custom caption" if caption else "Original caption"
    if sender == "userbot":
        sender_label = f"Userbot ({esc(account_name)})" if account_name else "Userbot"
    else:
        sender_label = "Bots"
    mode_line = "" if sender == "userbot" else f"\nMode: <b>{'Ordered' if mode == 'ordered' else 'Fast'}</b>"
    eta_line = f"\nEstimated time: <code>~{esc(eta_text)}</code>" if eta_text else ""
    restricted_line = (
        "\nRestricted mode: Yes (download and re-upload)"
        if is_restricted
        else ""
    )
    text = (
        f"<b>Ready to Start</b>\n\n"
        f"Sender: <b>{sender_label}</b>\n"
        f"Source: <b>{esc(source_title)}</b>\n"
        f"Messages: <code>{low}</code> - <code>{high}</code> (<code>{count}</code>)\n"
        f"Destinations (<code>{len(dest_titles)}</code>): {dest_lines}"
        f"{mode_line}\n"
        f"Caption: {cap_label}"
        f"{eta_line}"
        f"{restricted_line}"
    )
    back_cb = "fw:back:ch" if sender == "userbot" else "fw:back:m"
    markup = InlineKeyboardMarkup(
        [
            [btn("Start", "fw:go", style=ButtonStyle.PRIMARY)],
            [
                btn("Back", back_cb),
                btn("Cancel", "fw:x", style=ButtonStyle.DANGER),
            ],
        ]
    )
    return text, markup


# ------------------------------------------------------------------
# Completion + Delete Menu
# ------------------------------------------------------------------
def completion_delete_keyboard(
    job_id: str,
    delete_selection: dict[str, bool],
    has_failures: bool,
) -> InlineKeyboardMarkup:
    """Build the post-completion Delete / Retry inline keyboard."""
    details_sel = bool(delete_selection.get("details", False))
    msgs_sel = bool(delete_selection.get("messages", False))
    src_sel = bool(delete_selection.get("source", False))
    rows = [
        [select_btn("Forward Details", details_sel, f"dl:d:{job_id}")],
        [select_btn("Forwarded Messages", msgs_sel, f"dl:m:{job_id}")],
        [select_btn("Source Messages", src_sel, f"dl:s:{job_id}")],
        [
            btn("Confirm", f"dl:cf:{job_id}", style=ButtonStyle.SUCCESS),
            btn("Cancel", f"dl:no:{job_id}", style=ButtonStyle.DANGER),
        ],
    ]
    if has_failures:
        rows.append([btn("Retry failed", f"dl:rt:{job_id}", style=ButtonStyle.PRIMARY)])
    return InlineKeyboardMarkup(rows)


def completion_delete_menu(
    job: dict[str, Any],
    dest_titles: list[str],
    total_sent: int,
    total_failed: int,
    elapsed_text: str,
    has_failures: bool,
    pin_ok: int = 0,
    pin_failed: int = 0,
    pin_error: str | None = None,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build the batch completion message + delete selection menu."""
    source_title = esc(job.get("source_title") or str(job.get("source")))
    dest_str = ", ".join(esc(t) for t in dest_titles) if dest_titles else str(len(job.get("destinations") or []))
    status_line = (
        f"Copied: <code>{total_sent}</code> | Failed: <code>{total_failed}</code>"
        if total_failed > 0
        else f"Count: <code>{total_sent}</code> messages"
    )
    pin_line = ""
    if job.get("auto_pin") or pin_ok > 0 or pin_failed > 0:
        err_suffix = f" ({esc(pin_error)})" if (pin_failed > 0 and pin_error) else ""
        pin_line = f"\nPinned <code>{pin_ok}</code>, failed <code>{pin_failed}</code>{err_suffix}"
    text = (
        f"<b>Forward Batch Complete</b>\n\n"
        f"Source: <b>{source_title}</b>\n"
        f"{status_line}\n"
        f"Destinations (<code>{len(job.get('destinations') or [])}</code>): {dest_str}\n"
        f"Time taken: <code>{esc(elapsed_text)}</code>"
        f"{pin_line}\n\n"
        "Select the things you want to delete"
    )
    sel = job.get("delete_selection") or {"details": False, "messages": False, "source": False}
    return text, completion_delete_keyboard(job["job_id"], sel, has_failures)


def delete_confirm_menu(
    job_id: str,
    msg_count: int,
    channel_count: int,
    delete_messages: bool,
    delete_details: bool,
    delete_source: bool = False,
    source_count: int = 0,
    source_title: str = "",
) -> tuple[str, InlineKeyboardMarkup]:
    """Build final Yes/Cancel deletion confirmation prompt."""
    lines = ["<b>Confirm Deletion</b>\n"]
    if delete_messages:
        lines.append(f"<code>{msg_count}</code> messages from <code>{channel_count}</code> channels will be deleted.")
    if delete_source:
        src_display = esc(source_title) if source_title else "source channel"
        lines.append(f"<code>{source_count}</code> messages in <b>{src_display}</b> will be permanently deleted.")
    if delete_details:
        lines.append("Forward details (jobs, chunks, logs, job workers) will be deleted.")
    if delete_messages and delete_source:
        lines.append("\nWarning: This removes the originals AND every copy. Nothing will remain.")
    elif delete_details and not delete_messages and not delete_source:
        lines.append(
            "\nWarning: Only forward details are selected. Copied messages in destinations and "
            "clones will remain, and can no longer be deleted via this bot afterwards."
        )
    lines.append("\nDeletion cannot be undone.")
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", f"dl:yes:{job_id}", style=ButtonStyle.DANGER),
                btn("Cancel", f"dl:no:{job_id}", style=ButtonStyle.DANGER),
            ]
        ]
    )
    return "\n".join(lines), markup


# ------------------------------------------------------------------
# Setup Flow Menus (Settings > Setup)
# ------------------------------------------------------------------
def setup_prompt_menu(text: str, *, include_resend: bool = False) -> tuple[str, InlineKeyboardMarkup]:
    """Build a Setup prompt with DANGER Cancel button (and optional Resend code)."""
    rows: list[list[Any]] = []
    if include_resend:
        rows.append([btn("Resend code", "setup_resend", style=ButtonStyle.PRIMARY)])
    rows.append([btn("Cancel", "setup_cancel", style=ButtonStyle.DANGER)])
    return text, InlineKeyboardMarkup(rows)


def setup_promote_menu() -> tuple[str, InlineKeyboardMarkup]:
    """Build Step 6 Setup prompt asking whether to promote all enabled workers everywhere."""
    text = (
        "<b>Main Session Ready</b>\n\n"
        "Do you want to set all the workers as admin in all your destination channels?"
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", "setup_promote_yes", style=ButtonStyle.SUCCESS),
                btn("No", "setup_promote_no", style=ButtonStyle.DANGER),
            ],
            [btn("Cancel", "setup_cancel", style=ButtonStyle.DANGER)],
        ]
    )
    return text, markup


# ------------------------------------------------------------------
# Running Job Cancel & Forward Queue Menus
# ------------------------------------------------------------------
def forward_cancel_confirm_menu(job: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build 'Sure?' confirmation when tapping Cancel on a running forward job."""
    job_id = job["job_id"]
    text = (
        f"<b>Cancel Forward Job?</b>\n\n"
        f"Sure? Job <code>{job_id}</code> will let workers finish their current chunk "
        "and cancel all remaining pending chunks."
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", f"fw_cancel_yes:{job_id}", style=ButtonStyle.DANGER),
                btn("No", f"fw_cancel_no:{job_id}"),
            ]
        ]
    )
    return text, markup


def _build_post_link(job: dict[str, Any], message_id: int) -> str:
    """Construct a Telegram post URL for a job's source channel and message ID."""
    uname = (job.get("source_username") or "").strip().lstrip("@")
    if uname:
        return f"https://t.me/{uname}/{int(message_id)}"
    src_str = str(int(job["source"]))
    if src_str.startswith("-100"):
        return f"https://t.me/c/{src_str[4:]}/{int(message_id)}"
    return f"https://t.me/c/{abs(int(job['source']))}/{int(message_id)}"


def queue_menu(
    jobs: list[dict[str, Any]],
    page: int,
    total_pages: int,
    total_count: int,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build the Settings > Queue paginated screen (8 jobs per page)."""
    if total_count == 0:
        text = "<b>Forward Queue</b>\n\nQueue is empty"
        markup = InlineKeyboardMarkup([[btn("Back", "m:set", style=ButtonStyle.PRIMARY)]])
        return text, markup

    text = (
        f"<b>Forward Queue</b>\n"
        f"Active &amp; queued jobs: <code>{total_count}</code>\n\n"
        "Tap a job for details."
    )
    rows: list[list[Any]] = []
    start_num = page * 8 + 1
    for offset, job in enumerate(jobs):
        num = start_num + offset
        j_sender = str(job.get("sender") or "bots")
        j_acc_name = str(job.get("account_name") or "").strip()
        if j_sender == "userbot":
            sender_tag = f"Userbot {j_acc_name}" if j_acc_name else "Userbot"
        else:
            sender_tag = "Bots"
        suffix = " (Paused)" if job.get("status") == "paused" else ""
        label = _truncate_label(f"{num}. {job['first_id']} - {job['last_id']} [{sender_tag}]{suffix}", 42)
        style = ButtonStyle.SUCCESS if job.get("status") == "running" else ButtonStyle.DEFAULT
        rows.append([btn(label, f"q_job:{job['job_id']}", style=style)])

    prev_page = max(0, page - 1)
    next_page = min(total_pages - 1, page + 1)
    rows.append(
        [
            btn("◀", f"q_list:{prev_page}"),
            btn(f"{page + 1}/{total_pages}", "noop"),
            btn("▶", f"q_list:{next_page}"),
        ]
    )
    rows.append(
        [
            btn("Clear Queue", "q_clear", style=ButtonStyle.DANGER),
            btn("Back", "m:set", style=ButtonStyle.PRIMARY),
        ]
    )
    return text, InlineKeyboardMarkup(rows)


def queue_job_detail_menu(
    job: dict[str, Any],
    dest_titles: list[str],
    done_chunks: int,
    creator_label: str,
    eta_text: str | None = None,
    bots_in_use_text: str | None = None,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build detailed view for a running, queued, or paused job."""
    first_link = _build_post_link(job, int(job["first_id"]))
    last_link = _build_post_link(job, int(job["last_id"]))
    dest_str = ", ".join(esc(t) for t in dest_titles) if dest_titles else str(len(job.get("destinations") or []))
    status_val = str(job.get("status") or "queued")
    status_label = status_val.title()
    sender = str(job.get("sender") or "bots")
    acc_name = str(job.get("account_name") or "").strip()
    if sender == "userbot":
        sender_label = f"Userbot ({esc(acc_name)})" if acc_name else "Userbot"
    else:
        sender_label = "Bots"
    mode_line = (
        ""
        if sender == "userbot"
        else f"\nMode: <b>{esc(str(job.get('mode') or 'fast').title())}</b>"
    )
    eta_line = f"\nEstimated time: <code>~{esc(eta_text)}</code>" if eta_text else ""
    bots_line = f"\nBots in use: <code>{esc(bots_in_use_text)}</code>" if bots_in_use_text else ""
    total_chunks = int(job.get("total_chunks") or 0)
    text = (
        f"<b>Job Details</b>\n\n"
        f"From {first_link} to {last_link} in {dest_str}\n\n"
        f"Sender: <b>{sender_label}</b>\n"
        f"Status: <b>{esc(status_label)}</b>"
        f"{mode_line}"
        f"{eta_line}\n"
        f"Progress: <code>{done_chunks}/{total_chunks}</code> chunks"
        f"{bots_line}\n"
        f"Created by: <b>{esc(creator_label)}</b>"
    )
    action_btn = (
        btn("Resume", f"q_resume:{job['job_id']}", style=ButtonStyle.SUCCESS)
        if status_val == "paused"
        else btn("Pause", f"q_pause:{job['job_id']}", style=ButtonStyle.PRIMARY)
    )
    markup = InlineKeyboardMarkup(
        [
            [action_btn, btn("Delete", f"q_del:{job['job_id']}", style=ButtonStyle.DANGER)],
            [btn("Back", "q_list:0", style=ButtonStyle.PRIMARY)],
        ]
    )
    return text, markup


def queue_clear_confirm_menu(queued_count: int) -> tuple[str, InlineKeyboardMarkup]:
    """Build 'Sure?' confirmation for Clear Queue (removes only waiting jobs)."""
    text = (
        f"<b>Clear Queue?</b>\n\n"
        f"Sure? This will remove <code>{queued_count}</code> queued waiting job(s). "
        "Any running job will NOT be stopped."
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", "q_clear_yes", style=ButtonStyle.DANGER),
                btn("Cancel", "q_list:0"),
            ]
        ]
    )
    return text, markup


def queue_job_delete_confirm_menu(job: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build 'Sure?' confirmation before deleting/cancelling a job from Queue."""
    job_id = str(job["job_id"])
    status = str(job.get("status") or "queued")
    text = (
        f"<b>Delete Job?</b>\n\n"
        f"Sure? Job <code>{job['first_id']} - {job['last_id']}</code> "
        f"(status: <b>{esc(status.title())}</b>)."
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", f"q_del_yes:{job_id}", style=ButtonStyle.DANGER),
                btn("No", f"q_job:{job_id}"),
            ]
        ]
    )
    return text, markup


def config_workers_need_setup_menu() -> tuple[str, InlineKeyboardMarkup]:
    """Build missing-setup prompt for Config Workers."""
    text = "Run Setup first"
    markup = InlineKeyboardMarkup([[btn("Home", "cfgw_home")]])
    return text, markup


def config_workers_prompt_menu(collected_count: int = 0) -> tuple[str, InlineKeyboardMarkup]:
    """Build prompt asking owner for channel IDs or forwarded channel messages."""
    text = "Send the channel id in which you want the workers to be admin"
    if collected_count > 0:
        text += (
            f"\n\nCollected so far: <code>{collected_count}</code>\n"
            "Send more channel IDs/forwards, or /stop when finished."
        )
    else:
        text += (
            "\n\nYou can send <code>-100xxxxxxxxxx</code> IDs or forward messages from channels.\n"
            "Send /stop when finished."
        )
    markup = InlineKeyboardMarkup([[btn("Cancel", "cfgw_cancel", style=ButtonStyle.DANGER)]])
    return text, markup


def config_workers_confirm_menu(
    channels: list[dict[str, Any]],
    worker_count: int,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build confirmation screen listing collected channels and worker count."""
    lines = ["<b>Confirm Config Workers</b>\n"]
    for idx, ch in enumerate(channels, start=1):
        title = esc(str(ch.get("title") or ch["channel_id"]))
        lines.append(f"{idx}. <b>{title}</b> (<code>{ch['channel_id']}</code>)")
    lines.append(
        f"\nPromote <code>{worker_count}</code> enabled worker(s) as admin in "
        f"<code>{len(channels)}</code> channel(s)?"
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", "cfgw_yes", style=ButtonStyle.SUCCESS),
                btn("No", "cfgw_no", style=ButtonStyle.DANGER),
            ],
            [btn("Home", "cfgw_home")],
        ]
    )
    return "\n".join(lines), markup


# ------------------------------------------------------------------
# Userbots Management Menus (/login, /logout, Settings > Userbots)
# ------------------------------------------------------------------
def userbots_menu(
    accounts: list[dict[str, Any]],
    page: int,
    total_pages: int,
    total_count: int,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build the paginated Userbots management screen (owner marked with crown)."""
    text = (
        f"<b>Userbot Accounts</b>\n"
        f"Logged in userbots: <code>{total_count}</code>\n\n"
        "Tap an account for status & logout, or add a new userbot."
    )
    rows: list[list[Any]] = []
    for acc in accounts:
        uid = int(acc["user_id"])
        name = str(acc.get("name") or uid)
        is_owner = bool(acc.get("is_owner") or acc.get("role") == "main")
        prefix = "👑 " if is_owner else ""
        rows.append([btn(_truncate_label(f"{prefix}{name}"), f"ub:{uid}")])

    if total_pages > 1:
        prev_page = max(0, page - 1)
        next_page = min(total_pages - 1, page + 1)
        rows.append(
            [
                btn("◀", f"ub_list:{prev_page}"),
                btn(f"{page + 1}/{total_pages}", "noop"),
                btn("▶", f"ub_list:{next_page}"),
            ]
        )

    rows.append([btn("Add Userbot", "ub_add", style=ButtonStyle.PRIMARY)])
    rows.append([btn("Back", "m:set")])
    return text, InlineKeyboardMarkup(rows)


def userbot_detail_menu(
    acc: dict[str, Any],
    *,
    is_valid: bool,
) -> tuple[str, InlineKeyboardMarkup]:
    """Show name, masked phone, session status, Logout (DANGER), and Back."""
    uid = int(acc["user_id"])
    name = esc(str(acc.get("name") or uid))
    is_owner = bool(acc.get("is_owner") or acc.get("role") == "main")
    role_label = "👑 Owner Session" if is_owner else "Regular Userbot"
    phone = esc(str(acc.get("phone_masked") or "Unknown"))
    status_label = "Valid" if is_valid else "Invalid"
    text = (
        f"<b>Userbot Details</b>\n\n"
        f"Name: <b>{name}</b> ({role_label})\n"
        f"User ID: <code>{uid}</code>\n"
        f"Phone: <code>{phone}</code>\n"
        f"Session status: <b>{status_label}</b>"
    )
    markup = InlineKeyboardMarkup(
        [
            [btn("Logout", f"ub_logout:{uid}", style=ButtonStyle.DANGER)],
            [btn("Back", "ub_list:0")],
        ]
    )
    return text, markup


def userbot_logout_confirm_menu(acc: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build Logout confirmation (with special owner warning when is_owner=True)."""
    uid = int(acc["user_id"])
    name = esc(str(acc.get("name") or uid))
    is_owner = bool(acc.get("is_owner") or acc.get("role") == "main")
    if is_owner:
        text = (
            f"<b>Log Out Owner Account?</b>\n\n"
            f"Account: <b>{name}</b>\n\n"
            "Promoting workers will stop working until you run Setup again.\n\n"
            "Sure?"
        )
    else:
        text = (
            f"<b>Log Out Userbot?</b>\n\n"
            f"Account: <b>{name}</b>\n\n"
            "Sure? This will revoke the session on Telegram and delete it from storage."
        )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", f"ub_logout_yes:{uid}", style=ButtonStyle.DANGER),
                btn("No", f"ub:{uid}"),
            ]
        ]
    )
    return text, markup


# ------------------------------------------------------------------
# Standalone /delete Command Menus
# ------------------------------------------------------------------
def delete_sender_menu() -> tuple[str, InlineKeyboardMarkup]:
    """Ask 'Delete with?' at the start of /delete flow."""
    text = "<b>Delete with?</b>\n\nChoose whether enabled worker bots or a Userbot account will delete messages."
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Bots", "del_sender:bots", style=ButtonStyle.PRIMARY),
                btn("Userbot", "del_sender:userbot"),
            ],
            [btn("Cancel", "del_cancel", style=ButtonStyle.DANGER)],
        ]
    )
    return text, markup


def delete_userbots_menu(accounts: list[dict[str, Any]]) -> tuple[str, InlineKeyboardMarkup]:
    """List logged-in userbot accounts for /delete selection."""
    text = "<b>Select Userbot</b>\n\nChoose which logged-in userbot account will delete the messages:"
    rows: list[list[Any]] = []
    for acc in accounts:
        uid = int(acc["user_id"])
        name = str(acc.get("name") or uid)
        prefix = "👑 " if (acc.get("is_owner") or acc.get("role") == "main") else ""
        rows.append([btn(_truncate_label(f"{prefix}{name}"), f"del_acc:{uid}")])
    rows.append([btn("Cancel", "del_cancel", style=ButtonStyle.DANGER)])
    return text, InlineKeyboardMarkup(rows)


def delete_range_confirm_menu(
    chat_title: str,
    first_id: int,
    last_id: int,
    count: int,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build final permanent confirmation for standalone /delete."""
    text = (
        f"<b>Confirm Delete</b>\n\n"
        f"<code>{count}</code> message ids from <code>{first_id}</code> to <code>{last_id}</code> "
        f"in <b>{esc(chat_title)}</b> will be permanently deleted."
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Confirm", "del_yes", style=ButtonStyle.DANGER),
                btn("Cancel", "del_cancel"),
            ]
        ]
    )
    return text, markup


def delete_progress_cancel_markup() -> InlineKeyboardMarkup:
    """Return [Cancel] (DANGER) markup for standalone delete progress messages."""
    return InlineKeyboardMarkup([[btn("Cancel", "del_cancel", style=ButtonStyle.DANGER)]])


# ------------------------------------------------------------------
# Approve-Only Joining Menus (Settings > Approve Only / /approveonly)
# ------------------------------------------------------------------
def approve_only_need_setup_menu() -> tuple[str, InlineKeyboardMarkup]:
    """Build missing-owner-session prompt for Approve Only."""
    text = "Run Setup first"
    markup = InlineKeyboardMarkup([[btn("Home", "m:home")]])
    return text, markup


def approve_only_confirm_keyboard(apply_to_invites: bool) -> InlineKeyboardMarkup:
    """Build the Approve-Only confirmation keyboard (reused on in-place toggle flip)."""
    toggle_label = f"Apply to existing invite links: {'ON' if apply_to_invites else 'OFF'}"
    return InlineKeyboardMarkup(
        [
            [toggle_btn(toggle_label, apply_to_invites, "ao_links_toggle")],
            [
                btn("Confirm", "ao_confirm", style=ButtonStyle.SUCCESS),
                btn("Cancel", "ao_cancel", style=ButtonStyle.DANGER),
            ],
        ]
    )


def approve_only_confirm_menu(
    channels: list[dict[str, Any]],
    *,
    apply_to_invites: bool = True,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build the confirmation screen listing saved destinations and toggle controls."""
    lines = ["<b>Enable Approve-Only Joining</b>\n"]
    lines.append(
        f"Target destination channels (<code>{len(channels)}</code>):"
    )
    for idx, ch in enumerate(channels[:25], start=1):
        title = esc(str(ch.get("title") or ch["channel_id"]))
        lines.append(f"{idx}. <b>{title}</b> (<code>{ch['channel_id']}</code>)")
    if len(channels) > 25:
        lines.append(f"... and <code>{len(channels) - 25}</code> more channel(s).")

    lines.append(
        "\nLinks that have a usage limit will have the limit removed, because Telegram does "
        "not allow a usage limit together with approval."
    )
    lines.append(
        "\nNote: Links created later by admins do not require approval unless they enable it "
        "themselves, so run /approveonly again after creating new links."
    )
    return "\n".join(lines), approve_only_confirm_keyboard(apply_to_invites)


# ------------------------------------------------------------------
# Account > Channels (Clone Sync Management Menus)
# ------------------------------------------------------------------
def account_clones_menu(
    account: dict[str, Any],
    clones: list[dict[str, Any]],
    page: int,
    total_pages: int,
    total_count: int,
) -> tuple[str, InlineKeyboardMarkup]:
    """List clone channels owned by a backup account (8 per page + pager)."""
    uid = int(account["user_id"])
    acc_name = esc(account.get("name") or str(uid))
    text = (
        f"<b>Clone Channels</b>\n\n"
        f"Account: <b>{acc_name}</b>\n"
        f"Total clones: <code>{total_count}</code>"
    )
    if not clones:
        text += "\n\nNo clone channels found for this account."

    rows: list[list[InlineKeyboardButton]] = []
    for cl in clones:
        cid = int(cl["clone_channel_id"])
        title = cl.get("clone_title") or str(cid)
        st = str(cl.get("state") or "")
        suffix = " (Unlinked)" if st == "unlinked" else (" (Paused)" if st == "paused" else "")
        rows.append([btn(_truncate_label(f"{title}{suffix}"), f"cl:{cid}")])

    if total_pages > 1:
        prev_page = max(0, page - 1)
        next_page = min(total_pages - 1, page + 1)
        rows.append(
            [
                btn("◀", f"acc_ch:{uid}:{prev_page}"),
                btn(f"{page + 1}/{total_pages}", "noop"),
                btn("▶", f"acc_ch:{uid}:{next_page}"),
            ]
        )

    rows.append([btn("Back", f"acc:{uid}")])
    return text, InlineKeyboardMarkup(rows)


def clone_detail_menu(
    clone: dict[str, Any],
    *,
    eta_text: str | None = None,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build detailed Clone channel status screen with Level, ETA, State, Unlink/Link, Mode, Remove."""
    aid = int(clone["account_id"])
    cid = int(clone["clone_channel_id"])
    cname = esc(clone.get("clone_title") or str(cid))
    state = str(clone.get("state") or "live")
    main_cid = clone.get("main_channel_id")
    main_title = esc(clone.get("main_title") or (str(main_cid) if main_cid else "None"))

    cursor = int(clone.get("cursor_main_id") or 0)
    head = int(clone.get("head_main_id") or 0)
    remaining = max(0, head - cursor)

    state_map = {
        "live": "Live",
        "catching_up": "Catching up",
        "paused": "Paused",
        "creating": "Creating",
        "promoting": "Promoting",
        "awaiting_choice": "Waiting for your choice",
        "unlinked": "Unlinked",
    }
    origin_val = str(clone.get("origin") or "created")
    origin_label = "Connected (existing)" if origin_val == "connected" else "Created"
    if state == "error":
        reason = esc(clone.get("error_reason") or "Unknown error")
        state_line = f"Error: {reason}"
    else:
        state_line = state_map.get(state, state.title())

    linked_line = (
        f"Linked with: <b>{main_title}</b> (<code>{int(main_cid)}</code>)"
        if main_cid and state != "unlinked"
        else "Linked with: <b>Unlinked</b>"
    )
    if state == "unlinked":
        level_line = "Level: <code>N/A</code>"
        fwd_line = ""
    elif remaining <= 0:
        level_line = "Level: <b>Same</b>"
        fwd_line = ""
    else:
        level_line = f"Level: <b>Under <code>{remaining}</code> messages</b>"
        eta_disp = eta_text or "..."
        fwd_line = (
            f"\nForwarding now at message <code>{cursor}</code> to <code>{cid}</code>, "
            f"ETA <code>{esc(eta_disp)}</code>"
        )

    text = (
        f"<b>Clone Channel Status</b>\n\n"
        f"Clone: <b>{cname}</b> (<code>{cid}</code>)\n"
        f"Origin: <b>{origin_label}</b>\n"
        f"{linked_line}\n"
        f"{level_line}"
        f"{fwd_line}\n"
        f"State: <b>{state_line}</b>"
    )

    if state == "unlinked":
        rows = [
            [btn("Link to a channel", f"cl_link:{cid}", style=ButtonStyle.PRIMARY)],
            [
                btn("Channel Mode", f"cl_mode:{cid}", style=ButtonStyle.PRIMARY),
                btn("Remove", f"cl_rm:{cid}", style=ButtonStyle.DANGER),
            ],
            [btn("Back", f"acc_ch:{aid}:0")],
        ]
    else:
        rows = [
            [
                btn("Unlink", f"cl_unlink:{cid}", style=ButtonStyle.DANGER),
                btn("Channel Mode", f"cl_mode:{cid}", style=ButtonStyle.PRIMARY),
            ],
            [btn("Remove", f"cl_rm:{cid}", style=ButtonStyle.DANGER)],
            [btn("Back", f"acc_ch:{aid}:0")],
        ]
    return text, InlineKeyboardMarkup(rows)


def clone_unlink_confirm_menu(clone: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build 'Sure?' confirmation before unlinking a clone channel."""
    cid = int(clone["clone_channel_id"])
    cname = esc(clone.get("clone_title") or str(cid))
    main_title = esc(clone.get("main_title") or str(clone.get("main_channel_id") or ""))
    text = (
        f"<b>Unlink Clone Channel?</b>\n\n"
        f"Sure? Syncing between <b>{cname}</b> and <b>{main_title}</b> will stop. "
        "Both Telegram channels will remain intact."
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", f"cl_unlink_yes:{cid}", style=ButtonStyle.DANGER),
                btn("Cancel", f"cl:{cid}"),
            ]
        ]
    )
    return text, markup


def clone_relink_channels_menu(
    clone: dict[str, Any],
    channels: list[dict[str, Any]],
) -> tuple[str, InlineKeyboardMarkup]:
    """List saved destination channels so the user can relink an unlinked clone."""
    cid = int(clone["clone_channel_id"])
    cname = esc(clone.get("clone_title") or str(cid))
    text = (
        f"<b>Link Clone Channel</b>\n\n"
        f"Clone: <b>{cname}</b> (<code>{cid}</code>)\n"
        "Select a saved destination channel to link:"
    )
    if not channels:
        text += "\n\nNo saved destination channels available."
    rows: list[list[InlineKeyboardButton]] = []
    for ch in channels[:24]:
        mid = int(ch["channel_id"])
        title = _truncate_label(ch.get("title") or str(mid))
        rows.append([btn(title, f"cl_pick:{cid}:{mid}")])
    rows.append([btn("Back", f"cl:{cid}")])
    return text, InlineKeyboardMarkup(rows)


def clone_relink_strategy_menu(
    clone: dict[str, Any],
    main_channel: dict[str, Any],
    head_id: int,
) -> tuple[str, InlineKeyboardMarkup]:
    """Ask whether to copy old messages [Level it up] or only stream future messages [Skip Leveling]."""
    cid = int(clone["clone_channel_id"])
    cname = esc(clone.get("clone_title") or str(cid))
    mname = esc(main_channel.get("title") or str(main_channel["channel_id"]))
    text = (
        f"<b>Choose Sync Strategy</b>\n\n"
        f"Clone: <b>{cname}</b>\n"
        f"Target: <b>{mname}</b> (latest message ID: <code>{head_id}</code>)\n\n"
        "• Level it up: copy all old messages from the destination to catch up.\n"
        "• Skip Leveling: mark as current and forward only new real-time messages."
    )
    markup = InlineKeyboardMarkup(
        [
            [btn("Level it up", f"cl_level:{cid}", style=ButtonStyle.PRIMARY)],
            [btn("Skip Leveling", f"cl_skip:{cid}", style=ButtonStyle.SUCCESS)],
            [btn("Cancel", f"cl:{cid}", style=ButtonStyle.DANGER)],
        ]
    )
    return text, markup


def clone_mode_menu(
    clone: dict[str, Any],
    approve_only: bool,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build [Channel Mode] screen with single-clone Approve new members ON/OFF toggle."""
    cid = int(clone["clone_channel_id"])
    cname = esc(clone.get("clone_title") or str(cid))
    text = (
        f"<b>Channel Mode</b>\n\n"
        f"Clone: <b>{cname}</b> (<code>{cid}</code>)\n"
        "Runs using this backup account's own session only."
    )
    label = f"Approve new members: {'ON' if approve_only else 'OFF'}"
    markup = InlineKeyboardMarkup(
        [
            [toggle_btn(label, approve_only, f"cl_apr:{cid}")],
            [btn("Back", f"cl:{cid}")],
        ]
    )
    return text, markup


def clone_mode_off_confirm_menu(clone: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Ask 'Sure?' before disabling Approve new members on a clone channel."""
    cid = int(clone["clone_channel_id"])
    cname = esc(clone.get("clone_title") or str(cid))
    text = (
        f"<b>Disable Approve New Members?</b>\n\n"
        f"Sure? This turns OFF join approval on <b>{cname}</b> (<code>{cid}</code>) "
        "and reverts existing invite links."
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", f"cl_apr:{cid}", style=ButtonStyle.DANGER),
                btn("Cancel", f"cl_mode:{cid}"),
            ]
        ]
    )
    return text, markup


def clone_remove_confirm_menu(clone: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
    """Build 'Sure?' confirmation before deleting a clone mapping."""
    cid = int(clone["clone_channel_id"])
    cname = esc(clone.get("clone_title") or str(cid))
    text = (
        f"<b>Remove Clone Mapping?</b>\n\n"
        f"Sure? Syncing will stop and <b>{cname}</b> (<code>{cid}</code>) will be removed "
        "from MongoDB. The Telegram channel itself will NOT be deleted."
    )
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Yes", f"cl_rm_yes:{cid}", style=ButtonStyle.DANGER),
                btn("Cancel", f"cl:{cid}"),
            ]
        ]
    )
    return text, markup


# ------------------------------------------------------------------
# Clone Connect / Reuse Same-Name Menus
# ------------------------------------------------------------------
def clone_candidates_choice_menu(
    clone_job: str,
    account_name: str,
    main_title: str,
    main_id: int,
    candidates: list[dict[str, Any]],
) -> tuple[str, InlineKeyboardMarkup]:
    """Prompt admins to choose one of multiple existing same-name channels or Create new instead."""
    text = (
        f"<b>Multiple Matching Channels Found</b>\n\n"
        f"Account: <b>{esc(account_name)}</b>\n"
        f"Destination: <b>{esc(main_title)}</b> (<code>{int(main_id)}</code>)\n\n"
        f"Found <code>{len(candidates)}</code> existing channels with this exact title.\n"
        "Select one to connect, or create a new channel instead:"
    )
    rows: list[list[InlineKeyboardButton]] = []
    for c in candidates:
        cid = int(c["id"])
        raw_t = str(c.get("title") or cid)
        short_t = raw_t if len(raw_t) <= 22 else (raw_t[:19] + "...")
        role = str(c.get("role") or "admin")
        members = int(c.get("members_count") or 0)
        label = f"{short_t} | {cid} | {role} | {members}"
        rows.append([btn(label, f"cn_pick:{clone_job}:{cid}")])
    rows.append([btn("Create new instead", f"cn_new:{clone_job}", style=ButtonStyle.PRIMARY)])
    return text, InlineKeyboardMarkup(rows)


def clone_nonempty_choice_menu(
    clone_job: str,
    title: str,
    channel_id: int,
    msg_count: int,
) -> tuple[str, InlineKeyboardMarkup]:
    """Ask how to level an existing non-empty channel before copying messages into it."""
    text = (
        f"<b>Existing Channel Has Messages</b>\n\n"
        f"Found {esc(title)} (<code>{int(channel_id)}</code>) with about "
        f"<code>{int(msg_count)}</code> messages. How should it be levelled?"
    )
    markup = InlineKeyboardMarkup(
        [
            [btn("Level it up", f"cn_level:{clone_job}", style=ButtonStyle.PRIMARY)],
            [btn("Skip Leveling", f"cn_skip:{clone_job}", style=ButtonStyle.SUCCESS)],
            [btn("Create new instead", f"cn_new:{clone_job}")],
        ]
    )
    return text, markup


def clone_connect_failed_menu(
    clone_job: str,
    account_name: str,
    title: str,
    channel_id: int,
    reason: str,
    *,
    can_create: bool,
) -> tuple[str, InlineKeyboardMarkup | None]:
    """Notify admins when connecting an existing channel failed (offer Create new only if allowed)."""
    text = (
        f"<b>Connect Existing Clone Failed</b>\n\n"
        f"Account: <b>{esc(account_name)}</b>\n"
        f"Channel: <b>{esc(title)}</b> (<code>{int(channel_id)}</code>)\n"
        f"Reason: {esc(reason)}"
    )
    if can_create:
        markup = InlineKeyboardMarkup(
            [[btn("Create new instead", f"cn_new:{clone_job}", style=ButtonStyle.PRIMARY)]]
        )
        return text, markup
    return text, None
