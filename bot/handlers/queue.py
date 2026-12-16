"""Settings > Queue screen handlers: paginated active/queued jobs, details, and Clear Queue."""

from __future__ import annotations

from pyrogram import Client, filters
from pyrogram.types import CallbackQuery

from bot.app import AppContext
from bot.handlers.common import require_admin_callback
from bot.services.forwarder import estimate_job_eta_seconds, format_duration
from bot.ui.menus import (
    completion_delete_keyboard,
    queue_clear_confirm_menu,
    queue_job_delete_confirm_menu,
    queue_job_detail_menu,
    queue_menu,
)
from bot.ui.sender import answer_ui, edit_ui
from bot.utils.fonts import esc


async def _show_queue_page(ctx: AppContext, query: CallbackQuery, page: int) -> None:
    jobs, clamped, total_pages, total_count = await ctx.db.list_queue_page(page, page_size=8)
    text, markup = queue_menu(jobs, clamped, total_pages, total_count)
    await edit_ui(query, text, reply_markup=markup)


async def _show_queue_job_detail(ctx: AppContext, query: CallbackQuery, job_id: str) -> bool:
    """Render and display Queue job detail view; return False if missing."""
    job = await ctx.db.get_job(job_id)
    if job is None:
        return False

    dest_docs = await ctx.db.get_channels_by_ids(list(job.get("destinations") or []))
    dest_titles = [d.get("title") or str(d["channel_id"]) for d in dest_docs]
    counts = await ctx.db.get_job_chunk_counts(job_id)
    done_chunks = int(counts.get("done", 0))

    creator_id = int(job["owner_id"])
    creator_adm = await ctx.db.get_admin(creator_id)
    creator_name = (creator_adm.get("name") or "").strip() if creator_adm else ""
    creator_label = f"{creator_name} ({creator_id})" if creator_name else str(creator_id)

    eta_val = job.get("eta_seconds")
    sender = str(job.get("sender") or "bots")
    if eta_val is None:
        workers = await ctx.db.list_bots(enabled_only=True) if sender == "bots" else []
        eta_val = estimate_job_eta_seconds(
            msg_count=abs(int(job["last_id"]) - int(job["first_id"])) + 1,
            dest_count=max(1, len(job.get("destinations") or [])),
            sender=sender,
            config=ctx.config,
            worker_count=max(1, len(workers)),
            is_restricted=bool(job.get("is_restricted", False)),
        )
    eta_text = format_duration(float(eta_val))
    bots_in_use_text: str | None = None
    if sender == "bots" and hasattr(ctx.engine, "get_bots_in_use"):
        in_use, healthy_total = await ctx.engine.get_bots_in_use(job_id=job_id)
        bots_in_use_text = f"{in_use}/{healthy_total}"

    text, markup = queue_job_detail_menu(
        job,
        dest_titles,
        done_chunks,
        creator_label,
        eta_text=eta_text,
        bots_in_use_text=bots_in_use_text,
    )
    await edit_ui(query, text, reply_markup=markup)
    return True


def register_queue_handlers(app: Client, ctx: AppContext) -> None:
    """Register Settings > Queue callbacks."""

    @app.on_callback_query(filters.regex(r"^q_list:(\d+)$"))
    async def cb_queue_list(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        page = int(query.matches[0].group(1))
        await _show_queue_page(ctx, query, page)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^q_job:([a-f0-9]+)$"))
    async def cb_queue_job_detail(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        if not await _show_queue_job_detail(ctx, query, job_id):
            await answer_ui(query, "Job not found.", show_alert=True)
            await _show_queue_page(ctx, query, 0)
            return
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^q_pause:([a-f0-9]+)$"))
    async def cb_queue_pause_job(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        job = await ctx.forwarder.pause_job(job_id)
        if job is None:
            await answer_ui(query, "Job cannot be paused.", show_alert=True)
            await _show_queue_page(ctx, query, 0)
            return
        await answer_ui(query, "Job paused.")
        await _show_queue_job_detail(ctx, query, job_id)

    @app.on_callback_query(filters.regex(r"^q_resume:([a-f0-9]+)$"))
    async def cb_queue_resume_job(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        job, started_now = await ctx.forwarder.resume_job(job_id)
        if job is None:
            await answer_ui(query, "Job is not paused.", show_alert=True)
            await _show_queue_page(ctx, query, 0)
            return
        msg = "Job resumed and starting now." if started_now else "Job resumed at its queue position."
        await answer_ui(query, msg)
        await _show_queue_job_detail(ctx, query, job_id)

    @app.on_callback_query(filters.regex(r"^q_del:([a-f0-9]+)$"))
    async def cb_queue_delete_ask(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        job = await ctx.db.get_job(job_id)
        if job is None or job.get("status") not in ("running", "queued", "paused"):
            await answer_ui(query, "Job not found in queue.", show_alert=True)
            await _show_queue_page(ctx, query, 0)
            return
        text, markup = queue_job_delete_confirm_menu(job)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^q_del_yes:([a-f0-9]+)$"))
    async def cb_queue_delete_confirm(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        actor = await ctx.db.get_admin(uid)
        actor_name = (actor.get("name") or "").strip() if actor else ""
        actor_label = f"{actor_name} ({uid})" if actor_name else str(uid)

        await answer_ui(query, "Processing job deletion...")
        outcome, job, forwarded, expected, has_failures = await ctx.forwarder.delete_queue_job(
            job_id,
            actor_label,
        )
        if outcome == "not_found":
            await _show_queue_page(ctx, query, 0)
            return
        if outcome == "removed":
            await _show_queue_page(ctx, query, 0)
            return

        assert job is not None
        sel = job.get("delete_selection") or {"details": False, "messages": False, "source": False}
        text = (
            f"<b>Cancelled: {forwarded} of {expected} forwarded</b>\n\n"
            f"Job ID: <code>{job_id}</code>\n"
            f"Source: <b>{esc(job.get('source_title') or str(job['source']))}</b>\n\n"
            "Select the things you want to delete"
        )
        markup = completion_delete_keyboard(job_id, sel, has_failures)
        await edit_ui(query, text, reply_markup=markup)
        await ctx.db.set_job_completion_message(
            job_id,
            int(query.message.chat.id),
            int(query.message.id),
        )

    @app.on_callback_query(filters.regex(r"^q_clear$"))
    async def cb_queue_clear_ask(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        queued_count = await ctx.db.count_queued_jobs()
        if queued_count == 0:
            await answer_ui(query, "No queued waiting jobs to clear.", show_alert=True)
            return
        text, markup = queue_clear_confirm_menu(queued_count)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^q_clear_yes$"))
    async def cb_queue_clear_confirm(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        removed = await ctx.db.clear_queued_jobs()
        await answer_ui(query, f"Cleared {removed} queued job(s).")
        await _show_queue_page(ctx, query, 0)
