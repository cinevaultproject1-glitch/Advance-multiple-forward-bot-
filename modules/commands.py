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


def _extract_channel_ids(text: str) -> Tuple[List[int], str]:
    """
    Text se -100... ya negative/numeric channel IDs nikaalta hai,
    aur agar aakhir mein koi valid category word ho toh use return karta hai.
    """
    tokens = re.split(r"[\s,;]+", text.strip())
    ids: List[int] = []
    seen = set()
    category_override = "auto"

    valid_categories = set(Config.MEDIA_TARGET_CHANNELS.keys()) | set(
        Config.LINK_TARGET_CHANNELS.keys()
    ) | {"auto", "scrap"}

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


async def _upsert_source(channel_id: int, default_category: str = "auto") -> None:
    for fn_name in ("add_source", "upsert_source", "set_source", "activate_source"):
        fn = getattr(sources_repo, fn_name, None)
        if callable(fn):
            try:
                res = fn(channel_id, default_category)
            except TypeError:
                res = fn(channel_id)
            if asyncio.iscoroutine(res):
                await res
            return


async def _list_sources() -> List[dict]:
    for fn_name in ("get_active_sources", "get_all_sources", "list_sources"):
        fn = getattr(sources_repo, fn_name, None)
        if callable(fn):
            res = fn()
            items = await res if asyncio.iscoroutine(res) else res
            return list(items or [])
    return []


async def _remove_source(channel_id: int) -> None:
    for fn_name in ("remove_source", "delete_source", "deactivate_source"):
        fn = getattr(sources_repo, fn_name, None)
        if callable(fn):
            res = fn(channel_id)
            if asyncio.iscoroutine(res):
                await res
            return


async def _create_job(
    channel_id: int,
    start_id: int,
    end_id: int = 0,
    category_override: str = "",
) -> str:
    for fn_name in ("create_job", "add_job"):
        fn = getattr(jobs_repo, fn_name, None)
        if callable(fn):
            try:
                res = fn(
                    channel_id=channel_id,
                    start_id=start_id,
                    end_id=end_id,
                    category_override=category_override,
                )
            except TypeError:
                res = fn(channel_id, start_id, end_id)
            job_id = await res if asyncio.iscoroutine(res) else res
            return str(job_id or f"job_{channel_id}_{start_id}")
    return f"job_{channel_id}_{start_id}"


async def _get_checkpoint(channel_id: int) -> int:
    for fn_name in ("get_last_message_id", "get_checkpoint"):
        fn = getattr(checkpoints_repo, fn_name, None)
        if callable(fn):
            res = fn(channel_id)
            val = await res if asyncio.iscoroutine(res) else res
            return int(val or 0)
    return 0


async def _set_checkpoint(channel_id: int, msg_id: int) -> None:
    for fn_name in ("set_last_message_id", "update_checkpoint", "save_checkpoint"):
        fn = getattr(checkpoints_repo, fn_name, None)
        if callable(fn):
            res = fn(channel_id, msg_id)
            if asyncio.iscoroutine(res):
                await res
            return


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
            "**Source Management:**\n"
            "• `/addsource <id> [category]` — Single source add karein\n"
            "• `/addsources <id1> <id2> ... [category]` — 200+ IDs ek saath add karein\n"
            "• `/sources` — Active sources ki list dekhein\n"
            "• `/delsource <id>` — Source remove/disable karein\n\n"
            "**Batch & Checkpoint:**\n"
            "• `/batch <id> [start_id] [end_id]` — Channel ka full batch chalayein\n"
            "• `/batchall` — Sab active sources ka batch ek-ek karke chalayein\n"
            "• `/checkpoint <id> [msg_id]` — Checkpoint dekhein ya set karein"
        )

    @app.on_message(filters.command("addsource"))
    async def _cmd_addsource(_client: Client, message: Message) -> None:
        if not _is_admin(message.from_user.id if message.from_user else None):
            return
        raw = message.text or ""
        ids, cat = _extract_channel_ids(raw)
        if not ids:
            await message.reply_text("Usage: `/addsource -1001234567890 [category]`")
            return
        cid = ids[0]
        await _upsert_source(cid, cat)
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
            await message.reply_text(
                "Kam se kam ek channel ID do.\n"
                "Example: `/addsources -1001111111111 -1002222222222 ...`"
            )
            return

        status_msg = await message.reply_text(f"{len(ids)} channels add ho rahe hain...")
        added = 0
        for cid in ids:
            try:
                await _upsert_source(cid, cat)
                added += 1
            except Exception as exc:
                logger.error(f"Failed adding source {cid}: {exc}")

        await status_msg.edit_text(
            f"**Bulk Source Add Complete**\n"
            f"• Total parsed: `{len(ids)}`\n"
            f"• Added/Updated: `{added}`\n"
            f"• Default category: `{cat}`"
        )

    @app.on_message(filters.command("sources"))
    async def _cmd_sources(_client: Client, message: Message) -> None:
        if not _is_admin(message.from_user.id if message.from_user else None):
            return
        items = await _list_sources()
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

        header = f"**Active Sources ({len(lines)}):**\n"
        # Telegram message length limit (4096 chars) ke hisaab se chunks mein bhejein
        chunk_text = header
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
        await _remove_source(ids[0])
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
            await _set_checkpoint(cid, new_cp)
            await message.reply_text(f"Checkpoint set for `{cid}` -> `{new_cp}`")
            return
        cp = await _get_checkpoint(cid)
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
        start_id = await _get_checkpoint(cid)
        end_id = 0

        numeric_args = [int(t) for t in tokens[1:] if re.fullmatch(r"-?\d+", t) and int(t) != cid]
        if len(numeric_args) >= 1 and numeric_args[0] >= 0:
            start_id = numeric_args[0]
        if len(numeric_args) >= 2 and numeric_args[1] >= 0:
            end_id = numeric_args[1]

        job_id = await _create_job(cid, start_id, end_id, "" if cat == "auto" else cat)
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

        items = await _list_sources()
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
                start_id = await _get_checkpoint(cid)
                job_id = await _create_job(cid, start_id, 0, "")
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
        
