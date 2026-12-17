import asyncio
import logging
import re
from typing import List, Optional, Tuple

from pyrogram import Client, filters
from pyrogram.types import Message

from config import Config
from database.checkpoints_repo import checkpoints_repo
from database.jobs_repo import jobs_repo
from database.sources_repo import sources_repo
from modules.forwarder import ForwarderEngine

logger = logging.getLogger("multiforward.commands")

_BATCH_ALL_TASK: Optional[asyncio.Task] = None


def _is_admin(user_id: Optional[int]) -> bool:
    if not user_id:
        return False
    return int(user_id) in Config.ADMIN_IDS


def _destination_ids_set() -> set:
    try:
        return {int(x) for x in Config.all_destination_ids() if x is not None}
    except Exception:
        return set()


def _extract_channel_ids(text: str) -> Tuple[List[int], str]:
    tokens = re.split(r"[\s,;]+", text.strip())
    ids: List[int] = []
    seen = set()
    category_override = "auto"

    valid_categories = (
        set(getattr(Config, "MEDIA_TARGET_CHANNELS", {}).keys())
        | set(getattr(Config, "LINK_TARGET_CHANNELS", {}).keys())
        | {"auto", "scrap"}
    )

    for tok in tokens:
        t = tok.strip()
        if not t or t.startswith("/"):
            continue
        if re.fullmatch(r"-?\d{6,16}", t):
            val = int(t)
            if val not in seen:
                seen.add(val)
                ids.append(val)
        elif t.lower() in valid_categories:
            category_override = t.lower()

    return ids, category_override


def register_commands(
    app: Client,
    forwarder: ForwarderEngine,
    scanner_client: Client,
) -> None:
    @app.on_message(filters.command("start"))
    async def _cmd_start(_client: Client, message: Message) -> None:
        if not _is_admin(message.from_user.id if message.from_user else None):
            return
        await message.reply_text(
            "**Multi-Forward Bot Active**\n\n"
            "• `/addsource <id> [category]` — Single source add karein\n"
            "• `/addsources <id1> <id2> ... [category]` — 200+ IDs ek saath add karein\n"
            "• `/sources` — Active sources ki list dekhein\n"
            "• `/delsource <id>` — Source remove karein\n"
            "• `/batch <id> [start_id] [end_id]` — Channel ka batch chalayein\n"
            "• `/batchall` — Sab active sources ka sequential batch chalayein\n"
            "• `/checkpoint <id> [msg_id]` — Checkpoint dekhein ya set karein"
        )

    @app.on_message(filters.command("addsource"))
    async def _cmd_addsource(_client: Client, message: Message) -> None:
        if not _is_admin(message.from_user.id if message.from_user else None):
            return
        ids, cat = _extract_channel_ids(message.text or "")
        if not ids:
            await message.reply_text("Usage: `/addsource -1001234567890 [category]`")
            return
        cid = ids[0]
        if cid in _destination_ids_set():
            await message.reply_text(f"`{cid}` ek target/destination channel hai, ise source add nahi kar sakte.")
            return
        await sources_repo.add_source(cid, cat)
        await message.reply_text(f"Source added: `{cid}` (`{cat}`)")

    @app.on_message(filters.command(["addsources", "bulkadd"]))
    async def _cmd_addsources(_client: Client, message: Message) -> None:
        if not _is_admin(message.from_user.id if message.from_user else None):
            return
        raw = message.text or ""
        if message.reply_to_message and (message.reply_to_message.text or message.reply_to_message.caption):
            raw = f"{raw}\n{message.reply_to_message.text or message.reply_to_message.caption}"

        ids, cat = _extract_channel_ids(raw)
        if not ids:
            await message.reply_text("Kam se kam ek channel ID do.")
            return

        dest_set = _destination_ids_set()
        filtered_ids = [cid for cid in ids if cid not in dest_set]
        skipped_dest = len(ids) - len(filtered_ids)

        status_msg = await message.reply_text(f"{len(filtered_ids)} channels add ho rahe hain...")
        added = 0
        for cid in filtered_ids:
            try:
                await sources_repo.add_source(cid, cat)
                added += 1
            except Exception as exc:
                logger.error(f"Failed adding source {cid}: {exc}")

        await status_msg.edit_text(
            f"**Bulk Source Add Complete**\n"
            f"• Total parsed: `{len(ids)}`\n"
            f"• Added/Updated: `{added}`\n"
            f"• Skipped (destination IDs): `{skipped_dest}`\n"
            f"• Default category: `{cat}`"
        )

    @app.on_message(filters.command("sources"))
    async def _cmd_sources(_client: Client, message: Message) -> None:
        if not _is_admin(message.from_user.id if message.from_user else None):
            return
        items = await sources_repo.get_active_sources()
        if not items:
            await message.reply_text("Koi active source channel nahi mila.")
            return

        lines: List[str] = []
        for idx, item in enumerate(items, start=1):
            if isinstance(item, dict):
                cid = item.get("channel_id") or item.get("_id")
                cat = item.get("default_category") or item.get("category") or "auto"
            else:
                cid = item
                cat = "auto"
            lines.append(f"{idx}. `{cid}` (`{cat}`)")

        chunk_text = f"**Active Sources ({len(lines)}):**\n"
        for line in lines:
            if len(chunk_text) + len(line) + 1 > 3900:
                await message.reply_text(chunk_text)
                chunk_text = ""
            chunk_text += line + "\n"
        if chunk_text.strip():
            await message.reply_text(chunk_text)

    @app.on_message(filters.command("delsource"))
    async def _cmd_delsource(_client: Client, message: Message) -> None:
        if not _is_admin(message.from_user.id if message.from_user else None):
            return
        ids, _ = _extract_channel_ids(message.text or "")
        if not ids:
            await message.reply_text("Usage: `/delsource -1001234567890`")
            return
        await sources_repo.remove_source(ids[0])
        await message.reply_text(f"Source removed/disabled: `{ids[0]}`")

    @app.on_message(filters.command("checkpoint"))
    async def _cmd_checkpoint(_client: Client, message: Message) -> None:
        if not _is_admin(message.from_user.id if message.from_user else None):
            return
        tokens = (message.text or "").split()
        ids, _ = _extract_channel_ids(message.text or "")
        if not ids:
            await message.reply_text("Usage: `/checkpoint <channel_id> [new_msg_id]`")
            return
        cid = ids[0]
        if len(tokens) >= 3 and re.fullmatch(r"\d+", tokens[2]):
            new_cp = int(tokens[2])
            await checkpoints_repo.set_last_message_id(cid, new_cp)
            await message.reply_text(f"Checkpoint set for `{cid}` -> `{new_cp}`")
            return
        cp = await checkpoints_repo.get_last_message_id(cid)
        await message.reply_text(f"Current checkpoint for `{cid}`: `{cp}`")

    @app.on_message(filters.command("batch"))
    async def _cmd_batch(_client: Client, message: Message) -> None:
        if not _is_admin(message.from_user.id if message.from_user else None):
            return
        tokens = (message.text or "").split()
        ids, cat = _extract_channel_ids(message.text or "")
        if not ids:
            await message.reply_text("Usage: `/batch <channel_id> [start_id] [end_id]`")
            return

        cid = ids[0]
        start_id = await checkpoints_repo.get_last_message_id(cid)
        end_id = 0

        numeric_args = [int(t) for t in tokens[1:] if re.fullmatch(r"-?\d+", t) and int(t) != cid]
        if len(numeric_args) >= 1 and numeric_args[0] >= 0:
            start_id = numeric_args[0]
        if len(numeric_args) >= 2 and numeric_args[1] >= 0:
            end_id = numeric_args[1]

        job_id = await jobs_repo.create_job(cid, start_id, end_id, "" if cat == "auto" else cat)
        await message.reply_text(
            f"Batch job started: `{job_id}`\nChannel: `{cid}` | Start ID: `{start_id}`"
        )
        asyncio.create_task(
            forwarder.run_batch_job(
                scanner_client=scanner_client,
                job_id=job_id,
                channel_id=cid,
                start_id=start_id,
                end_id=end_id,
                category_override="" if cat == "auto" else cat,
            )
        )

    @app.on_message(filters.command("batchall"))
    async def _cmd_batchall(_client: Client, message: Message) -> None:
        global _BATCH_ALL_TASK
        if not _is_admin(message.from_user.id if message.from_user else None):
            return
        if _BATCH_ALL_TASK and not _BATCH_ALL_TASK.done():
            await message.reply_text("`/batchall` pehle se chal raha hai.")
            return

        items = await sources_repo.get_active_sources()
        channel_ids: List[int] = []
        for item in items:
            cid = (item.get("channel_id") or item.get("_id")) if isinstance(item, dict) else item
            if cid is not None:
                channel_ids.append(int(cid))

        if not channel_ids:
            await message.reply_text("Koi active source nahi mila.")
            return

        await message.reply_text(f"`{len(channel_ids)}` active sources ka sequential batch shuru ho raha hai...")

        async def _runner() -> None:
            for idx, cid in enumerate(channel_ids, start=1):
                start_id = await checkpoints_repo.get_last_message_id(cid)
                job_id = await jobs_repo.create_job(cid, start_id, 0, "")
                logger.info(f"BatchAll [{idx}/{len(channel_ids)}] starting on {cid} from {start_id}")
                await forwarder.run_batch_job(
                    scanner_client=scanner_client,
                    job_id=job_id,
                    channel_id=cid,
                    start_id=start_id,
                    end_id=0,
                    category_override="",
                )

        _BATCH_ALL_TASK = asyncio.create_task(_runner())
        
