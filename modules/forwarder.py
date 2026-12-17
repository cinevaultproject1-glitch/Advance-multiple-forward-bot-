import asyncio
import gc
import hashlib
import logging
import os
import re
from typing import Any, Dict, List, Optional, Set

from pyrogram import Client
from pyrogram.errors import FloodWait
from pyrogram.types import Message

from config import Config
from database.checkpoints_repo import checkpoints_repo
from database.duplicates_repo import duplicates_repo
from database.jobs_repo import jobs_repo
from modules.classifier import classify_message

logger = logging.getLogger("multiforward.forwarder")

CHUNK_SIZE = 200
PROGRESS_EVERY = 50
MAX_FALLBACK_DOWNLOAD_BYTES = 450 * 1024 * 1024  # 450 MB safety limit for 512MB RAM Render
_CHANNEL_LOCKS: Dict[int, asyncio.Lock] = {}


def _get_channel_lock(channel_id: int) -> asyncio.Lock:
    lock = _CHANNEL_LOCKS.get(channel_id)
    if lock is None:
        lock = asyncio.Lock()
        _CHANNEL_LOCKS[channel_id] = lock
    return lock


def _to_int(val: Any, default: int = 0) -> int:
    if val is None or isinstance(val, bool):
        return default
    if isinstance(val, int):
        return val
    if isinstance(val, str) and re.fullmatch(r"-?\d+", val.strip()):
        return int(val.strip())
    if isinstance(val, dict):
        for k in ("current_id", "last_message_id", "message_id", "msg_id", "value", "id"):
            if k in val and isinstance(val[k], (int, str)) and not isinstance(val[k], bool):
                return _to_int(val[k], default)
    return default


class ForwarderEngine:
    def __init__(self, sender_client: Client):
        self.sender = sender_client
        self._warmed_peers: Set[int] = set()

    async def _ensure_peer(self, client: Client, chat_id: int) -> None:
        cid = _to_int(chat_id, 0)
        if not cid or cid in self._warmed_peers:
            return
        try:
            await client.get_chat(cid)
            self._warmed_peers.add(cid)
        except Exception as exc:
            logger.debug(f"Peer warmup notice for {cid}: {exc}")

    @staticmethod
    def _signature(msg: Message) -> str:
        media = msg.video or msg.document or msg.audio or msg.photo
        parts: List[str] = []
        if media:
            uid = getattr(media, "file_unique_id", "") or ""
            fsize = _to_int(getattr(media, "file_size", 0), 0)
            parts.append(f"{uid}:{fsize}")
        text = ((msg.caption or msg.text or "")).strip().lower()
        if text:
            parts.append(text[:200])
        if not parts:
            cid = _to_int(getattr(msg.chat, "id", 0), 0)
            mid = _to_int(getattr(msg, "id", 0), 0)
            parts.append(f"{cid}:{mid}")
        return hashlib.sha256("|".join(parts).encode("utf-8", errors="ignore")).hexdigest()

    @staticmethod
    def _destination_for(category: Optional[str]) -> Optional[int]:
        if not category or category == "scrap":
            return Config.SCRAP_CHANNEL_ID
        if category in Config.MEDIA_TARGET_CHANNELS:
            return Config.MEDIA_TARGET_CHANNELS[category]
        if category in Config.LINK_TARGET_CHANNELS:
            return Config.LINK_TARGET_CHANNELS[category]
        return Config.SCRAP_CHANNEL_ID

    async def _classify(self, msg: Message, category_override: str = "") -> str:
        if category_override and category_override != "auto":
            return category_override
        try:
            out = await classify_message(msg)
            if out:
                return str(out)
        except Exception as exc:
            logger.warning(f"Classifier warning on msg {getattr(msg, 'id', '?')}: {exc}")
        return "scrap"

    async def _upload_fallback(self, scanner_client: Client, dest_id: int, msg: Message) -> bool:
        await self._ensure_peer(scanner_client, _to_int(msg.chat.id, 0))
        await self._ensure_peer(self.sender, dest_id)

        media = msg.video or msg.document or msg.audio or msg.photo
        if not media:
            text = msg.caption or msg.text or ""
            if not text.strip():
                logger.warning(f"Fallback skipped for empty/service msg {msg.id}")
                return False
            while True:
                try:
                    await self.sender.send_message(dest_id, text)
                    return True
                except FloodWait as fw:
                    await asyncio.sleep(_to_int(getattr(fw, "value", 5), 5) + 1)
                except Exception as exc:
                    logger.error(f"Text fallback failed for msg {msg.id} -> {dest_id}: {exc}")
                    return False

        fsize = _to_int(getattr(media, "file_size", 0), 0)
        if fsize > MAX_FALLBACK_DOWNLOAD_BYTES:
            logger.warning(f"Skipping fallback download ({fsize} bytes > limit) for msg {msg.id}")
            return False

        file_path: Optional[str] = None
        try:
            while True:
                try:
                    file_path = await scanner_client.download_media(msg)
                    break
                except FloodWait as fw:
                    await asyncio.sleep(_to_int(getattr(fw, "value", 5), 5) + 1)

            if not file_path or not os.path.exists(file_path):
                logger.error(f"download_media returned empty path for msg {msg.id}")
                return False

            caption = msg.caption or ""
            while True:
                try:
                    if msg.video:
                        await self.sender.send_video(dest_id, file_path, caption=caption)
                    elif msg.audio:
                        await self.sender.send_audio(dest_id, file_path, caption=caption)
                    elif msg.photo:
                        await self.sender.send_photo(dest_id, file_path, caption=caption)
                    else:
                        await self.sender.send_document(dest_id, file_path, caption=caption)
                    return True
                except FloodWait as fw:
                    await asyncio.sleep(_to_int(getattr(fw, "value", 5), 5) + 1)
        except Exception as exc:
            logger.error(f"Download/upload fallback failed for msg {msg.id} -> {dest_id}: {exc}")
            return False
        finally:
            if file_path and os.path.exists(file_path):
                try:
                    os.remove(file_path)
                except Exception:
                    pass

    async def _send_message(self, scanner_client: Client, dest_id: int, msg: Message) -> bool:
        src_cid = _to_int(msg.chat.id, 0)
        mid = _to_int(msg.id, 0)
        await self._ensure_peer(self.sender, src_cid)
        await self._ensure_peer(self.sender, dest_id)

        while True:
            try:
                await self.sender.copy_message(
                    chat_id=dest_id,
                    from_chat_id=src_cid,
                    message_id=mid,
                )
                return True
            except FloodWait as fw:
                wait_sec = _to_int(getattr(fw, "value", 5), 5) + 1
                logger.warning(f"FloodWait {wait_sec}s on msg {mid}")
                await asyncio.sleep(wait_sec)
            except Exception as exc:
                logger.warning(f"copy_message failed for msg {mid} ({exc}), trying download fallback")
                return await self._upload_fallback(scanner_client, dest_id, msg)

    async def process_single_message(
        self,
        msg: Message,
        scanner_client: Optional[Client] = None,
        category_override: str = "",
        seen_in_run: Optional[Set[str]] = None,
    ) -> str:
        if not msg or not getattr(msg, "chat", None) or getattr(msg, "empty", False) or getattr(msg, "service", False):
            return "skipped"

        sig = self._signature(msg)
        if seen_in_run is not None and sig in seen_in_run:
            return "duplicate"
        if await duplicates_repo.is_duplicate(sig):
            if seen_in_run is not None:
                seen_in_run.add(sig)
            return "duplicate"

        category = await self._classify(msg, category_override=category_override)
        dest_id = _to_int(self._destination_for(category), 0)
        if not dest_id:
            return "no_dest"

        ok = await self._send_message(scanner_client or self.sender, dest_id, msg)
        if not ok:
            return "failed"

        route_type = "scrap" if dest_id == _to_int(Config.SCRAP_CHANNEL_ID, 0) else "forward"
        await duplicates_repo.mark_seen(
            sig,
            _to_int(msg.chat.id, 0),
            dest_id,
            route_type,
        )
        if seen_in_run is not None:
            seen_in_run.add(sig)
        return "scrap" if route_type == "scrap" else "forwarded"

    async def handle_live_message(self, client: Client, message: Message) -> None:
        status = await self.process_single_message(message, scanner_client=client)
        if status in ("forwarded", "scrap"):
            await checkpoints_repo.set_last_message_id(
                _to_int(message.chat.id, 0),
                _to_int(message.id, 0),
            )

    async def _process_chunk(
        self,
        scanner_client: Client,
        chunk: List[Message],
        job_id: str,
        channel_id: int,
        category_override: str,
        seen_in_run: Set[str],
        stats: Dict[str, int],
    ) -> None:
        chunk.sort(key=lambda m: _to_int(getattr(m, "id", 0), 0))
        for msg in chunk:
            mid = _to_int(getattr(msg, "id", 0), 0)
            status = await self.process_single_message(
                msg,
                scanner_client=scanner_client,
                category_override=category_override,
                seen_in_run=seen_in_run,
            )
            stats["processed"] += 1
            if mid > stats["last_seen_id"]:
                stats["last_seen_id"] = mid

            if status == "forwarded":
                stats["forwarded"] += 1
            elif status == "scrap":
                stats["scrapped"] += 1
            elif status == "duplicate":
                stats["duplicates"] += 1
            elif status == "failed":
                stats["failed"] += 1

            await checkpoints_repo.set_last_message_id(channel_id, stats["last_seen_id"])

            if stats["processed"] % PROGRESS_EVERY == 0:
                await jobs_repo.update_progress(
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
                    f"Job {job_id}: processed={stats['processed']} fwd={stats['forwarded']} "
                    f"scrap={stats['scrapped']} dup={stats['duplicates']} fail={stats['failed']}"
                )

            delay = float(getattr(Config, "BATCH_DELAY_SEC", 1.0) or 0)
            if delay > 0:
                await asyncio.sleep(delay)

    async def run_batch_job(
        self,
        scanner_client: Client,
        job_id: str,
        channel_id: int,
        start_id: int = 0,
        end_id: int = 0,
        category_override: str = "",
    ) -> None:
        cid = _to_int(channel_id, 0)
        s_id = _to_int(start_id, 0)
        e_id = _to_int(end_id, 0)

        lock = _get_channel_lock(cid)
        if lock.locked():
            logger.info(f"Skipping duplicate batch trigger for locked channel {cid} (job={job_id})")
            await jobs_repo.mark_completed(job_id)
            return

        async with lock:
            await self._ensure_peer(scanner_client, cid)
            logger.info(f"Batch start job={job_id} ch={cid} start={s_id} end={e_id or 'ALL'}")

            stats = {
                "processed": 0,
                "forwarded": 0,
                "scrapped": 0,
                "duplicates": 0,
                "failed": 0,
                "last_seen_id": s_id,
            }
            seen_in_run: Set[str] = set()
            chunk: List[Message] = []

            try:
                async for m in scanner_client.get_chat_history(cid):
                    mid = _to_int(getattr(m, "id", 0), 0)
                    if mid <= 0:
                        continue
                    if e_id and mid > e_id:
                        continue
                    if s_id and mid <= s_id:
                        continue
                    chunk.append(m)
                    if len(chunk) >= CHUNK_SIZE:
                        await self._process_chunk(
                            scanner_client, chunk, job_id, cid, category_override, seen_in_run, stats
                        )
                        chunk.clear()
                        gc.collect()

                if chunk:
                    await self._process_chunk(
                        scanner_client, chunk, job_id, cid, category_override, seen_in_run, stats
                    )
                    chunk.clear()
                    gc.collect()

                seen_in_run.clear()
                await jobs_repo.update_progress(
                    job_id,
                    {
                        "current_id": stats["last_seen_id"],
                        "processed": stats["processed"],
                        "forwarded": stats["forwarded"],
                        "scrapped": stats["scrapped"],
                        "duplicates": stats["duplicates"],
                    },
                )
                await jobs_repo.mark_completed(job_id)
                logger.info(
                    f"Batch done job={job_id} ch={cid}: processed={stats['processed']} "
                    f"fwd={stats['forwarded']} scrap={stats['scrapped']} dup={stats['duplicates']} fail={stats['failed']}"
                )
            except Exception as exc:
                logger.error(f"Batch failed job={job_id} ch={cid}: {exc}", exc_info=True)
                await jobs_repo.mark_failed(job_id, str(exc))
        
