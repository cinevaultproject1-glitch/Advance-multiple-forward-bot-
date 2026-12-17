import asyncio
import gc
import hashlib
import inspect
import logging
import os
import re
from typing import Any, Dict, List, Optional, Set

from pyrogram import Client
from pyrogram.errors import ChannelPrivate, ChatForbidden, FloodWait, MessageIdInvalid, PeerIdInvalid
from pyrogram.types import Message

from config import Config
from database.checkpoints_repo import checkpoints_repo
from database.duplicates_repo import duplicates_repo
from database.jobs_repo import jobs_repo
from modules.classifier import classify_message

logger = logging.getLogger("multiforward.forwarder")

CHUNK_SIZE = 250
PROGRESS_EVERY = 50
HISTORY_PAGE_DELAY = 2.0
MAX_FALLBACK_DOWNLOAD_BYTES = 450 * 1024 * 1024  # 450 MB cap for 512 MB RAM Render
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
    if isinstance(val, float):
        return int(val)
    if isinstance(val, str):
        s = val.strip()
        if re.fullmatch(r"-?\d+", s):
            return int(s)
        return default
    if isinstance(val, dict):
        for k in ("current_id", "last_message_id", "message_id", "msg_id", "value", "id", "count"):
            if k in val and val[k] is not None:
                parsed = _to_int(val[k], default=-10**18)
                if parsed != -10**18:
                    return parsed
        return default
    try:
        return int(val)
    except Exception:
        return default


async def _maybe_await(res: Any) -> Any:
    if asyncio.iscoroutine(res) or inspect.isawaitable(res):
        return await res
    return res


class ForwarderEngine:
    def __init__(self, sender_client: Client):
        self.sender = sender_client
        self._warmed_peers: Set[int] = set()

    async def _ensure_peer(self, client: Optional[Client], chat_id: int) -> None:
        cid = _to_int(chat_id, 0)
        if not client or not cid or cid in self._warmed_peers:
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
            return _to_int(getattr(Config, "SCRAP_CHANNEL_ID", 0), 0) or None
        media_map = getattr(Config, "MEDIA_TARGET_CHANNELS", {}) or {}
        link_map = getattr(Config, "LINK_TARGET_CHANNELS", {}) or {}
        if category in media_map:
            return _to_int(media_map[category], 0) or None
        if category in link_map:
            return _to_int(link_map[category], 0) or None
        return _to_int(getattr(Config, "SCRAP_CHANNEL_ID", 0), 0) or None

    async def _classify(self, msg: Message, category_override: str = "") -> str:
        if category_override and category_override != "auto":
            return category_override
        try:
            params = inspect.signature(classify_message).parameters
            if len(params) >= 2:
                out = await _maybe_await(classify_message(self.sender, msg))
            else:
                out = await _maybe_await(classify_message(msg))
            if out:
                return str(out)
        except Exception as exc:
            logger.warning(f"Classifier fallback to scrap for msg {getattr(msg, 'id', '?')}: {exc}")
        return "scrap"

    async def _is_dup(self, sig: str) -> bool:
        for fn_name in ("is_duplicate", "exists", "has_signature"):
            fn = getattr(duplicates_repo, fn_name, None)
            if callable(fn):
                res = await _maybe_await(fn(sig))
                return bool(res)
        return False

    async def _mark_dup(self, sig: str, src_cid: int, dest_cid: int, route_type: str) -> None:
        for fn_name in ("mark_seen", "add_duplicate", "mark_processed"):
            fn = getattr(duplicates_repo, fn_name, None)
            if callable(fn):
                try:
                    await _maybe_await(fn(sig, src_cid, dest_cid, route_type))
                except TypeError:
                    await _maybe_await(fn(sig))
                return

    async def _save_checkpoint(self, channel_id: int, msg_id: int) -> None:
        for fn_name in ("set_last_message_id", "update_checkpoint", "save_checkpoint"):
            fn = getattr(checkpoints_repo, fn_name, None)
            if callable(fn):
                await _maybe_await(fn(_to_int(channel_id, 0), _to_int(msg_id, 0)))
                return

    async def _update_job(self, job_id: str, data: Dict[str, Any]) -> None:
        safe_data = {
            "current_id": _to_int(data.get("current_id"), 0),
            "processed": _to_int(data.get("processed"), 0),
            "forwarded": _to_int(data.get("forwarded"), 0),
            "scrapped": _to_int(data.get("scrapped"), 0),
            "duplicates": _to_int(data.get("duplicates"), 0),
        }
        for fn_name in ("update_progress", "update_job"):
            fn = getattr(jobs_repo, fn_name, None)
            if callable(fn):
                await _maybe_await(fn(job_id, safe_data))
                return

    async def _complete_job(self, job_id: str, status: str = "completed", error: str = "") -> None:
        if status == "completed":
            for fn_name in ("mark_completed", "complete_job"):
                fn = getattr(jobs_repo, fn_name, None)
                if callable(fn):
                    await _maybe_await(fn(job_id))
                    return
        else:
            for fn_name in ("mark_failed", "fail_job"):
                fn = getattr(jobs_repo, fn_name, None)
                if callable(fn):
                    await _maybe_await(fn(job_id, str(error or "")))
                    return

    async def _upload_fallback(self, scanner_client: Client, dest_id: int, msg: Message) -> bool:
        src_cid = _to_int(getattr(msg.chat, "id", 0), 0)
        mid = _to_int(getattr(msg, "id", 0), 0)
        await self._ensure_peer(scanner_client, src_cid)
        await self._ensure_peer(self.sender, dest_id)

        media = msg.video or msg.document or msg.audio or msg.photo
        if not media:
            text = (msg.caption or msg.text or "").strip()
            if not text:
                logger.warning(f"Fallback skipped for empty/unsupported msg {mid} from {src_cid}")
                return False
            while True:
                try:
                    await self.sender.send_message(dest_id, text)
                    return True
                except FloodWait as fw:
                    await asyncio.sleep(_to_int(getattr(fw, "value", 5), 5) + 1)
                except Exception as exc:
                    logger.error(f"Text fallback failed for msg {mid} -> {dest_id}: {exc}")
                    return False

        fsize = _to_int(getattr(media, "file_size", 0), 0)
        if fsize > MAX_FALLBACK_DOWNLOAD_BYTES:
            logger.warning(f"Skipping fallback download ({fsize} bytes > 450MB) for msg {mid}")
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
                logger.error(f"download_media returned no file for msg {mid} from {src_cid}")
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
            logger.error(f"Download/upload fallback failed for msg {mid} -> {dest_id}: {exc}")
            return False
        finally:
            if file_path and os.path.exists(file_path):
                try:
                    os.remove(file_path)
                except Exception:
                    pass

    async def _send_message(self, scanner_client: Client, dest_id: int, msg: Message) -> bool:
        src_cid = _to_int(getattr(msg.chat, "id", 0), 0)
        mid = _to_int(getattr(msg, "id", 0), 0)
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
                logger.warning(f"FloodWait {wait_sec}s on copy_message msg {mid}")
                await asyncio.sleep(wait_sec)
            except (MessageIdInvalid, ChatForbidden, ChannelPrivate, PeerIdInvalid) as exc:
                logger.warning(f"Direct copy not allowed for msg {mid} ({exc}), trying fallback")
                return await self._upload_fallback(scanner_client, dest_id, msg)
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
        if await self._is_dup(sig):
            if seen_in_run is not None:
                seen_in_run.add(sig)
            return "duplicate"

        category = await self._classify(msg, category_override=category_override)
        dest_id = self._destination_for(category)
        if not dest_id:
            return "no_dest"

        ok = await self._send_message(scanner_client or self.sender, dest_id, msg)
        if not ok:
            return "failed"

        src_cid = _to_int(getattr(msg.chat, "id", 0), 0)
        scrap_id = _to_int(getattr(Config, "SCRAP_CHANNEL_ID", 0), 0)
        route_type = "scrap" if dest_id == scrap_id else "forward"
        await self._mark_dup(sig, src_cid, dest_id, route_type)
        if seen_in_run is not None:
            seen_in_run.add(sig)
        return "scrap" if route_type == "scrap" else "forwarded"

    async def handle_live_message(self, client: Client, message: Message) -> None:
        status = await self.process_single_message(message, scanner_client=client)
        if status in ("forwarded", "scrap"):
            await self._save_checkpoint(
                _to_int(getattr(message.chat, "id", 0), 0),
                _to_int(getattr(message, "id", 0), 0),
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
            logger.info(f"Channel {cid} already has an active batch; marking duplicate trigger {job_id} completed")
            await self._complete_job(job_id, status="completed")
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
                        if HISTORY_PAGE_DELAY > 0:
                            await asyncio.sleep(HISTORY_PAGE_DELAY)

                if chunk:
                    await self._process_chunk(
                        scanner_client, chunk, job_id, cid, category_override, seen_in_run, stats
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
                    f"Batch done job={job_id} ch={cid}: processed={stats['processed']} "
                    f"fwd={stats['forwarded']} scrap={stats['scrapped']} "
                    f"dup={stats['duplicates']} fail={stats['failed']}"
                )
            except Exception as exc:
                logger.error(f"Batch failed job={job_id} ch={cid}: {exc}", exc_info=True)
                await self._complete_job(job_id, status="failed", error=str(exc))
            
