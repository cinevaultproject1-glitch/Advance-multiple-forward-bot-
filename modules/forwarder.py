import asyncio
import logging
from typing import Dict, List, Optional
from pyrogram import Client
from pyrogram.types import Message
from config import Config
from database.checkpoints_repo import checkpoints_repo
from database.duplicates_repo import duplicates_repo
from database.jobs_repo import jobs_repo
from database.sources_repo import sources_repo
from modules.classifier import classify_message
from modules.router import resolve_target_channel
from utils.retry import run_with_retry

logger = logging.getLogger("multiforward.forwarder")


class ForwarderEngine:
    def __init__(self, sender_client: Client) -> None:
        self.sender = sender_client
        self._active_tasks: Dict[int, asyncio.Task] = {}
        self._group_locks: Dict[str, asyncio.Lock] = {}

    def _get_group_lock(self, key: str) -> asyncio.Lock:
        if key not in self._group_locks:
            self._group_locks[key] = asyncio.Lock()
        return self._group_locks[key]

    async def cancel_channel_tasks(self, channel_id: int) -> None:
        cid = int(channel_id)
        sources_repo.mark_removed_immediately(cid)
        await jobs_repo.cancel_jobs_for_channel(cid)
        task = self._active_tasks.pop(cid, None)
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        logger.info(f"Cancelled active forwarding tasks for source channel {cid}")

    async def _copy_single_message(self, message: Message, target_chat_id: int) -> bool:
        async def _op():
            return await self.sender.copy_message(
                chat_id=target_chat_id,
                from_chat_id=message.chat.id,
                message_id=message.id,
            )

        copied = await run_with_retry(_op, label=f"copy_msg_{message.chat.id}_{message.id}")
        return copied is not None

    async def _copy_media_group(self, messages: List[Message], target_chat_id: int) -> bool:
        # Keep grouped messages & photos together in order without splitting or dropping photos
        ordered = sorted(messages, key=lambda m: m.id)
        if not ordered:
            return False
        if len(ordered) == 1:
            return await self._copy_single_message(ordered[0], target_chat_id)

        msg_ids = [m.id for m in ordered]

        async def _op():
            return await self.sender.copy_media_group(
                chat_id=target_chat_id,
                from_chat_id=ordered[0].chat.id,
                message_ids=msg_ids,
            )

        res = await run_with_retry(_op, label=f"copy_group_{ordered[0].chat.id}")
        return bool(res)

    async def process_messages_group(
        self,
        scanner_client: Client,
        messages: List[Message],
        category_override: str = "",
    ) -> str:
        if not messages:
            return "skipped"

        ordered = sorted(messages, key=lambda m: m.id)
        first_msg = ordered[0]
        source_cid = first_msg.chat.id

        # Instant check: stop immediately if source was removed/disabled
        if not await sources_repo.is_active_source(source_cid):
            return "stopped_inactive"

        # Skip empty service messages
        if first_msg.service:
            return "skipped"

        source_doc = await sources_repo.get_source(source_cid)
        default_cat = category_override or (source_doc.get("default_category", "") if source_doc else "")

        classification = await classify_message(
            client=scanner_client,
            message=first_msg,
            default_category=default_cat,
        )

        # Re-check active source right before sending
        if not await sources_repo.is_active_source(source_cid):
            return "stopped_inactive"

        if await duplicates_repo.is_duplicate(classification.signature):
            return "duplicate"

        target_id, route_label = resolve_target_channel(classification)
        if not target_id:
            logger.error(f"No valid target or scrap channel configured for {source_cid}:{first_msg.id}")
            return "skipped"

        ok = await self._copy_media_group(ordered, target_id)
        if not ok:
            return "skipped"

        await duplicates_repo.mark_seen(
            signature=classification.signature,
            source_channel_id=source_cid,
            target_channel_id=target_id,
            route_type=route_label,
        )
        return "scrap" if route_label.startswith("scrap:") else "forwarded"

    async def handle_live_message(self, scanner_client: Client, message: Message) -> None:
        if not message or not message.chat:
            return
        source_cid = message.chat.id
        if source_cid in Config.all_destination_ids():
            return
        if not await sources_repo.is_active_source(source_cid):
            return

        group_id = getattr(message, "media_group_id", None)
        if group_id:
            lock_key = f"{source_cid}:{group_id}"
            lock = self._get_group_lock(lock_key)
            async with lock:
                await asyncio.sleep(1.5)
                if not await sources_repo.is_active_source(source_cid):
                    return
                try:
                    group_msgs = await scanner_client.get_media_group(source_cid, message.id)
                except Exception:
                    group_msgs = [message]
                outcome = await self.process_messages_group(scanner_client, group_msgs)
                if outcome in ("forwarded", "scrap", "duplicate", "skipped"):
                    max_id = max(m.id for m in group_msgs)
                    await checkpoints_repo.set_last_message_id(source_cid, max_id)
            self._group_locks.pop(lock_key, None)
        else:
            outcome = await self.process_messages_group(scanner_client, [message])
            if outcome in ("forwarded", "scrap", "duplicate", "skipped"):
                await checkpoints_repo.set_last_message_id(source_cid, message.id)

    async def run_batch_job(
        self,
        scanner_client: Client,
        job_id: str,
        channel_id: int,
        start_id: int = 0,
        end_id: int = 0,
        category_override: str = "",
    ) -> None:
        cid = int(channel_id)

        async def _worker() -> None:
            try:
                if not await sources_repo.is_active_source(cid):
                    await jobs_repo.set_status(job_id, "cancelled")
                    return

                checkpoint_id = await checkpoints_repo.get_last_message_id(cid)
                after_id = max(int(start_id or 0), checkpoint_id)
                limit = int(end_id - after_id) if end_id and end_id > after_id else Config.BATCH_LIMIT_PER_RUN
                if limit <= 0:
                    await jobs_repo.set_status(job_id, "completed")
                    return

                pending_group: List[Message] = []
                pending_gid: Optional[int] = None

                async def _flush_group() -> None:
                    nonlocal pending_group, pending_gid
                    if not pending_group:
                        return
                    if not await sources_repo.is_active_source(cid):
                        await jobs_repo.set_status(job_id, "cancelled")
                        raise asyncio.CancelledError()

                    outcome = await self.process_messages_group(
                        scanner_client=scanner_client,
                        messages=pending_group,
                        category_override=category_override,
                    )
                    max_m = max(m.id for m in pending_group)
                    await checkpoints_repo.set_last_message_id(cid, max_m)
                    await jobs_repo.update_progress(
                        job_id=job_id,
                        current_id=max_m,
                        forwarded_delta=1 if outcome == "forwarded" else 0,
                        scrap_delta=1 if outcome == "scrap" else 0,
                        skipped_delta=1 if outcome in ("duplicate", "skipped") else 0,
                        processed_delta=len(pending_group),
                    )
                    pending_group = []
                    pending_gid = None
                    await asyncio.sleep(Config.BATCH_DELAY_SEC)

                async for msg in scanner_client.get_chat_history(cid, limit=limit):
                    if not await sources_repo.is_active_source(cid):
                        await jobs_repo.set_status(job_id, "cancelled")
                        return

                    job_doc = await jobs_repo.get_job(job_id)
                    if not job_doc or job_doc.get("status") in ("cancelled", "paused"):
                        return

                    if msg.id <= after_id:
                        continue
                    if end_id and msg.id > end_id:
                        continue

                    gid = getattr(msg, "media_group_id", None)
                    if gid:
                        if pending_gid is not None and gid != pending_gid:
                            await _flush_group()
                        pending_gid = gid
                        pending_group.append(msg)
                    else:
                        if pending_group:
                            await _flush_group()
                        outcome = await self.process_messages_group(
                            scanner_client=scanner_client,
                            messages=[msg],
                            category_override=category_override,
                        )
                        await checkpoints_repo.set_last_message_id(cid, msg.id)
                        await jobs_repo.update_progress(
                            job_id=job_id,
                            current_id=msg.id,
                            forwarded_delta=1 if outcome == "forwarded" else 0,
                            scrap_delta=1 if outcome == "scrap" else 0,
                            skipped_delta=1 if outcome in ("duplicate", "skipped") else 0,
                            processed_delta=1,
                        )
                        await asyncio.sleep(Config.BATCH_DELAY_SEC)

                if pending_group:
                    await _flush_group()

                await jobs_repo.set_status(job_id, "completed")
            except asyncio.CancelledError:
                await jobs_repo.set_status(job_id, "cancelled")
            except Exception as exc:
                logger.exception(f"Batch job {job_id} failed on channel {cid}: {exc}")
                await jobs_repo.set_status(job_id, "paused")
            finally:
                if self._active_tasks.get(cid) is asyncio.current_task():
                    self._active_tasks.pop(cid, None)

        task = asyncio.create_task(_worker())
        self._active_tasks[cid] = task
