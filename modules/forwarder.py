import asyncio
import gc
import hashlib
import logging
from typing import Any, Dict, List, Optional, Set

from pyrogram import Client
from pyrogram.errors import FloodWait
from pyrogram.types import Message

from config import Config
from database.checkpoints_repo import checkpoints_repo
from database.duplicates_repo import duplicates_repo
from database.jobs_repo import jobs_repo

logger = logging.getLogger("multiforward.forwarder")

CHUNK_SIZE = 200
PROGRESS_EVERY = 50


class ForwarderEngine:
    def __init__(self, sender_client: Client):
        self.sender = sender_client

    @staticmethod
    def _build_signature(msg: Message) -> str:
        parts: List[str] = []
        if msg.video:
            parts.extend(["video", msg.video.file_unique_id or "", str(msg.video.file_size or 0)])
        elif msg.document:
            parts.extend(["doc", msg.document.file_unique_id or "", str(msg.document.file_size or 0)])
        elif msg.audio:
            parts.extend(["audio", msg.audio.file_unique_id or "", str(msg.audio.file_size or 0)])
        elif msg.photo:
            parts.extend(["photo", msg.photo.file_unique_id or ""])
        text = (msg.caption or msg.text or "").strip().lower()
        if text:
            parts.append(text[:250])
        if not parts:
            parts.append(f"msg:{msg.chat.id if msg.chat else 0}:{msg.id}")
        raw = "|".join(parts).encode("utf-8", errors="ignore")
        return hashlib.sha256(raw).hexdigest()

    @staticmethod
    def _resolve_destination(category: Optional[str]) -> Optional[int]:
        if not category:
            return Config.SCRAP_CHANNEL_ID
        if category in Config.MEDIA_TARGET_CHANNELS:
            return Config.MEDIA_TARGET_CHANNELS[category]
        if category in Config.LINK_TARGET_CHANNELS:
            return Config.LINK_TARGET_CHANNELS[category]
        if category == "scrap":
            return Config.SCRAP_CHANNEL_ID
        return Config.SCRAP_CHANNEL_ID

    async def _classify(self, msg: Message, category_override: str = "") -> Optional[str]:
        if category_override and category_override != "auto":
            return category_override
        try:
            from modules import classifier as classifier_mod

            if hasattr(classifier_mod, "classify_message"):
                res = classifier_mod.classify_message(msg)
                return await res if asyncio.iscoroutine(res) else res
            if hasattr(classifier_mod, "ContentClassifier"):
                clf = classifier_mod.ContentClassifier()
                if hasattr(clf, "classify"):
                    res = clf.classify(msg)
                    return await res if asyncio.iscoroutine(res) else res
        except Exception as exc:
            logger.warning(f"Classifier fallback to scrap for msg {msg.id}: {exc}")
        return "scrap"

    async def _is_dup(self, sig: str, seen_in_run: Set[str]) -> bool:
        if sig in seen_in_run:
            return True
        for fn_name in ("is_duplicate", "exists", "has_signature"):
            fn = getattr(duplicates_repo, fn_name, None)
            if callable(fn):
                res = fn(sig)
                if bool(await res if asyncio.iscoroutine(res) else res):
                    seen_in_run.add(sig)
                    return True
        return False

    async def _mark_dup(self, sig: str, seen_in_run: Set[str]) -> None:
        seen_in_run.add(sig)
        for fn_name in ("mark_seen", "add_duplicate", "mark_processed"):
            fn = getattr(duplicates_repo, fn_name, None)
            if callable(fn):
                res = fn(sig)
                if asyncio.iscoroutine(res):
                    await res
                return

    async def _save_checkpoint(self, channel_id: int, msg_id: int) -> None:
        for fn_name in ("set_last_message_id", "update_checkpoint", "save_checkpoint"):
            fn = getattr(checkpoints_repo, fn_name, None)
            if callable(fn):
                res = fn(channel_id, msg_id)
                if asyncio.iscoroutine(res):
                    await res
                return

    async def _update_job(self, job_id: str, data: Dict[str, Any]) -> None:
        for fn_name in ("update_job", "update_progress"):
            fn = getattr(jobs_repo, fn_name, None)
            if callable(fn):
                res = fn(job_id, data)
                if asyncio.iscoroutine(res):
                    await res
                return

    async def _complete_job(self, job_id: str, status: str = "completed", error: str = "") -> None:
        if status == "completed":
            for fn_name in ("mark_completed", "complete_job"):
                fn = getattr(jobs_repo, fn_name, None)
                if callable(fn):
                    res = fn(job_id)
                    if asyncio.iscoroutine(res):
                        await res
                    return
        else:
            for fn_name in ("mark_failed", "fail_job"):
                fn = getattr(jobs_repo, fn_name, None)
                if callable(fn):
                    res = fn(job_id, error)
                    if asyncio.iscoroutine(res):
                        await res
                    return

    async def _copy_with_retry(self, dest_id: int, from_chat_id: int, message_id: int) -> bool:
        while True:
            try:
                await self.sender.copy_message(
                    chat_id=dest_id,
                    from_chat_id=from_chat_id,
                    message_id=message_id,
                )
                return True
            except FloodWait as fw:
                wait_sec = int(getattr(fw, "value", 5)) + 1
                logger.warning(f"FloodWait {wait_sec}s while copying msg {message_id} -> {dest_id}")
                await asyncio.sleep(wait_sec)
            except Exception as exc:
                logger.error(f"Failed to copy msg {message_id} from {from_chat_id} to {dest_id}: {exc}")
                return False

    async def process_single_message(
        self,
        msg: Message,
        category_override: str = "",
        seen_in_run: Optional[Set[str]] = None,
    ) -> str:
        if not msg or not msg.chat or msg.empty or msg.service:
            return "skipped"

        run_cache = seen_in_run if seen_in_run is not None else set()
        sig = self._build_signature(msg)
        if await self._is_dup(sig, run_cache):
            return "duplicate"

        category = await self._classify(msg, category_override=category_override)
        dest_id = self._resolve_destination(category)
        if not dest_id:
            return "no_dest"

        ok = await self._copy_with_retry(
            dest_id=dest_id,
            from_chat_id=msg.chat.id,
            message_id=msg.id,
        )
        if ok:
            await self._mark_dup(sig, run_cache)
            return "scrap" if dest_id == Config.SCRAP_CHANNEL_ID else "forwarded"
        return "failed"

    async def handle_live_message(self, client: Client, message: Message) -> None:
        status = await self.process_single_message(message)
        if status in ("forwarded", "scrap"):
            await self._save_checkpoint(message.chat.id, message.id)
            logger.info(f"Live [{status}] chat={message.chat.id} msg_id={message.id}")

    async def _process_chunk(
        self,
        chunk: List[Message],
        job_id: str,
        channel_id: int,
        category_override: str,
        seen_in_run: Set[str],
        stats: Dict[str, int],
    ) -> None:
        # Chunk ke andar ascending order mein process karein
        chunk.sort(key=lambda x: x.id)
        for msg in chunk:
            status = await self.process_single_message(
                msg,
                category_override=category_override,
                seen_in_run=seen_in_run,
            )
            stats["processed"] += 1
            stats["last_seen_id"] = max(stats["last_seen_id"], msg.id)

            if status == "forwarded":
                stats["forwarded"] += 1
            elif status == "scrap":
                stats["scrapped"] += 1
            elif status == "duplicate":
                stats["duplicates"] += 1

            await self._save_checkpoint(channel_id, stats["last_seen_id"])

            if stats["processed"] % PROGRESS_EVERY == 0:
                await self._update_job(
                    job_id,
                    {
                        "current_id": stats["last_seen_id"],
                        "processed": stats["processed"],
                        "forwarded": stats["forwarded"],
                        "scrapped": stats["scrapped"],
                        "duplicates": stats["duplicates"],
                    },
                )
                logger.info(
                    f"Job {job_id} progress: processed={stats['processed']} | "
                    f"forwarded={stats['forwarded']}, scrap={stats['scrapped']}, "
                    f"dup={stats['duplicates']}, last_id={stats['last_seen_id']}"
                )

            if Config.BATCH_DELAY_SEC > 0:
                await asyncio.sleep(Config.BATCH_DELAY_SEC)

    async def run_batch_job(
        self,
        scanner_client: Client,
        job_id: str,
        channel_id: int,
        start_id: int = 0,
        end_id: int = 0,
        category_override: str = "",
    ) -> None:
        logger.info(
            f"Starting low-mem full batch job={job_id} channel={channel_id} "
            f"start_id={start_id} end_id={end_id or 'ALL'}"
        )
        stats: Dict[str, int] = {
            "processed": 0,
            "forwarded": 0,
            "scrapped": 0,
            "duplicates": 0,
            "last_seen_id": int(start_id or 0),
        }
        seen_in_run: Set[str] = set()
        chunk: List[Message] = []

        try:
            async for m in scanner_client.get_chat_history(channel_id):
                if end_id and m.id > end_id:
                    continue
                if start_id and m.id <= start_id:
                    # get_chat_history newest se oldest jaata hai; start_id ya usse purane par stop kar sakte hain
                    break
                chunk.append(m)
                if len(chunk) >= CHUNK_SIZE:
                    await self._process_chunk(
                        chunk=chunk,
                        job_id=job_id,
                        channel_id=channel_id,
                        category_override=category_override,
                        seen_in_run=seen_in_run,
                        stats=stats,
                    )
                    chunk.clear()
                    gc.collect()

            if chunk:
                await self._process_chunk(
                    chunk=chunk,
                    job_id=job_id,
                    channel_id=channel_id,
                    category_override=category_override,
                    seen_in_run=seen_in_run,
                    stats=stats,
                )
                chunk.clear()
                gc.collect()

            seen_in_run.clear()
            await self._update_job(
                job_id,
                {
                    "current_id": stats["last_seen_id"],
                    "processed": stats["processed"],
                    "forwarded": stats["forwarded"],
                    "scrapped": stats["scrapped"],
                    "duplicates": stats["duplicates"],
                },
            )
            await self._complete_job(job_id, status="completed")
            logger.info(
                f"Completed job={job_id} on {channel_id}: total_processed={stats['processed']}, "
                f"forwarded={stats['forwarded']}, scrap={stats['scrapped']}, duplicates={stats['duplicates']}"
            )
        except Exception as exc:
            logger.error(f"Batch job {job_id} failed on {channel_id}: {exc}")
            await self._complete_job(job_id, status="failed", error=str(exc))
                        
