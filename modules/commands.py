from pyrogram import Client, filters
from pyrogram.types import Message
from config import Config
from database.checkpoints_repo import checkpoints_repo
from database.duplicates_repo import duplicates_repo
from database.jobs_repo import jobs_repo
from database.sources_repo import sources_repo
from modules.forwarder import ForwarderEngine


def register_commands(bot: Client, forwarder: ForwarderEngine, scanner_client: Client) -> None:
    admin_filter = filters.user(list(Config.ADMIN_IDS))

    @bot.on_message(filters.command("start") & admin_filter)
    async def cmd_start(_: Client, message: Message) -> None:
        sources = await sources_repo.get_active_sources()
        dups = await duplicates_repo.count_total()
        await message.reply_text(
            "Multi-Forward Bot Active.\n"
            f"Active Sources: {len(sources)}\n"
            f"Media Targets: {len(Config.MEDIA_TARGET_CHANNELS)} | Link Targets: {len(Config.LINK_TARGET_CHANNELS)}\n"
            f"Scrap Channel: `{Config.SCRAP_CHANNEL_ID}`\n"
            f"Recorded Signatures: {dups}"
        )

    @bot.on_message(filters.command("addsource") & admin_filter)
    async def cmd_addsource(_: Client, message: Message) -> None:
        parts = (message.text or "").split(maxsplit=2)
        if len(parts) < 2:
            await message.reply_text("Usage: `/addsource <channel_id> [default_category]`")
            return
        try:
            cid = int(parts[1])
        except ValueError:
            await message.reply_text("Invalid channel_id.")
            return
        default_cat = parts[2].strip().lower() if len(parts) > 2 else ""
        await sources_repo.upsert_source(channel_id=cid, default_category=default_cat, active=True)
        await message.reply_text(f"Source added/enabled: `{cid}` (category: `{default_cat or 'auto'}`)")

    @bot.on_message(filters.command("delsource") & admin_filter)
    async def cmd_delsource(_: Client, message: Message) -> None:
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            await message.reply_text("Usage: `/delsource <channel_id>`")
            return
        try:
            cid = int(parts[1])
        except ValueError:
            await message.reply_text("Invalid channel_id.")
            return
        await forwarder.cancel_channel_tasks(cid)
        removed = await sources_repo.remove_source(cid)
        await message.reply_text(f"Source `{cid}` stopped & removed (db_deleted={removed}).")

    @bot.on_message(filters.command("sources") & admin_filter)
    async def cmd_sources(_: Client, message: Message) -> None:
        rows = await sources_repo.get_active_sources()
        if not rows:
            await message.reply_text("No active sources configured.")
            return
        lines = [f"• `{r['channel_id']}` ({r.get('default_category') or 'auto'})" for r in rows[:50]]
        extra = f"\n...and {len(rows) - 50} more." if len(rows) > 50 else ""
        await message.reply_text(f"Active Sources ({len(rows)}):\n" + "\n".join(lines) + extra)

    @bot.on_message(filters.command("batch") & admin_filter)
    async def cmd_batch(_: Client, message: Message) -> None:
        # /batch <channel_id> [start_id] [end_id] [category]
        parts = (message.text or "").split()
        if len(parts) < 2:
            await message.reply_text("Usage: `/batch <channel_id> [start_id] [end_id] [category]`")
            return
        try:
            cid = int(parts[1])
            start_id = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
            end_id = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
        except ValueError:
            await message.reply_text("Invalid numeric arguments.")
            return

        cat = parts[4].strip().lower() if len(parts) > 4 else ""
        if not await sources_repo.is_active_source(cid):
            await sources_repo.upsert_source(channel_id=cid, default_category=cat, active=True)

        job_id = await jobs_repo.create_job(
            channel_id=cid,
            start_id=start_id,
            end_id=end_id,
            category_override=cat,
        )
        await forwarder.run_batch_job(
            scanner_client=scanner_client,
            job_id=job_id,
            channel_id=cid,
            start_id=start_id,
            end_id=end_id,
            category_override=cat,
        )
        await message.reply_text(f"Batch job started: `{job_id}` for channel `{cid}` (from `{start_id}` to `{end_id or 'latest'}`).")

    @bot.on_message(filters.command("checkpoint") & admin_filter)
    async def cmd_checkpoint(_: Client, message: Message) -> None:
        parts = (message.text or "").split()
        if len(parts) < 2:
            await message.reply_text("Usage: `/checkpoint <channel_id> [new_last_msg_id]`")
            return
        try:
            cid = int(parts[1])
        except ValueError:
            await message.reply_text("Invalid channel_id.")
            return
        if len(parts) > 2 and parts[2].isdigit():
            val = int(parts[2])
            await checkpoints_repo.reset_checkpoint(cid, val)
            await message.reply_text(f"Checkpoint for `{cid}` set to `{val}`.")
        else:
            val = await checkpoints_repo.get_last_message_id(cid)
            await message.reply_text(f"Checkpoint for `{cid}` is `{val}`.")
  
