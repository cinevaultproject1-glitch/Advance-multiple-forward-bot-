import asyncio
import gc
import hashlib
import logging
import re
from typing import Any, Dict, List, Optional, Set
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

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
SEEN_CACHE_RESET_EVERY = 5000

_URL_RE = re.compile(r"https?://[^\s<>'\"]+", re.IGNORECASE)
_MENTION_RE = re.compile(r"@\w+")
_NOISE_RE = re.compile(
    r"\b(join|channel|group|backup|link|links|free|download|watch|online|hd|cam|rip|web-?dl|webrip|bluray|hevc|x264|x265|10bit|aac|esub|sub|hindi|english|dual|audio|mkv|mp4)\b",
    re.IGNORECASE,
)


def _safe_int(val: Any, default: int = 0) -> int:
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
        for key in ("last_message_id", "message_id", "msg_id", "checkpoint", "value", "id", "count"):
            if key in val and val[key] is not None:
                extracted = _safe_int(val[key], default=None)  # type: ignore[arg-type]
                if extracted is not None:
                    return extracted
        for v in val.values():
            if isinstance(v, (int, str)) and not isinstance(v, bool):
                extracted = _safe_int(v, default=None)  # type: ignore[arg-type]
                if extracted is not None:
                    return extracted
        return default
    try:
        return int(val)
    except Exception:
        return default


class ForwarderEngine:
    def __init__(self, sender_client: Client):
        self.sender = sender_client

    @staticmethod
    def _sha256(raw: str) -> str:
        return hashlib.sha256(raw.encode("utf-8", errors="ignore")).hexdigest()

    @staticmethod
    def _normalize_url(raw_url: str) -> str:
        try:
            cleaned = raw_url.strip().rstrip(".,);]}>\"'")
            parsed = urlparse(cleaned)
            host = (parsed.netloc or "").lower().removeprefix("www.")
            path = re.sub(r"/+", "/", parsed.path or "").rstrip("/")
            kept_qs = [
                (k, v)
                for k, v in parse_qsl(parsed.query, keep_blank_values=False)
                if not k.lower().startswith(("utm_", "ref", "fbclid", "gclid"))
            ]
            query = urlencode(sorted(kept_qs))
            if not host:
                return ""
            return urlunparse(("", host, path, "", query, "")).lstrip("/")
        except Exception:
            return ""

    @staticmethod
    def _normalize_title_key(text: str) -> str:
        if not text:
            return ""
        t = _URL_RE.sub(" ", text)
        t = _MENTION_RE.sub(" ", t)
        t = t.lower()

        years = re.findall(r"\b(?:19|20)\d{2}\b", t)
        episodes = re.findall(r"\bs\d{1,2}\s*e\d{1,2}\b|\bseason\s*\d+\b", t)
        qualities = re.findall(r"\b(?:360p|480p|720p|1080p|2160p|4k)\b", t)

        t = _NOISE_RE.sub(" ", t)
        t = re.sub(r"[^a-z0-9\s]+", " ", t)
        t = re.sub(r"\s+", " ", t).strip()

        words = [w for w in t.split() if len(w) > 1 and not w.isdigit()]
        base = " ".join(words[:6])
        if not base:
            return ""

        extras: List[str] = [base]
        if years:
            extras.append(years[0])
        if episodes:
            extras.append(re.sub(r"\s+", "", episodes[0]))
        if qualities:
            extras.append(qualities[0])
        return "|".join(extras)

    @classmethod
    def _build_signatures(cls, msg: Message) -> List[str]:
        sigs: List[str] = []

        media = msg.video or msg.document or msg.audio
        if media:
            uid = getattr(media, "file_unique_id", "") or ""
            fsize = _safe_int(getattr(media, "file_size", 0), 0)
            if uid:
                sigs.append(cls._sha256(f"media:{uid}:{fsize}"))
            fname = getattr(media, "file_name", "") or ""
            norm_fname = cls._normalize_title_key(fname)
            if norm_fname:
                sigs.append(cls._sha256(f"fname:{norm_fname}:{fsize // (1024 * 1024)}mb"))
        elif msg.photo and getattr(msg.photo, "file_unique_id", ""):
            sigs.append(cls._sha256(f"photo:{msg.photo.file_unique_id}"))

        combined_text = " ".join(
            part for part in (msg.caption or "", msg.text or "") if part and part.strip()
        )

        if combined_text:
            for m in _URL_RE.findall(combined_text):
                norm_u = cls._normalize_url(m)
                if norm_u:
                    sigs.append(cls._sha256(f"url:{norm_u}"))

            norm_title = cls._normalize_title_key(combined_text)
            if norm_title and len(norm_title) >= 4:
                sigs.append(cls._sha256(f"title:{norm_title}"))

        if not sigs:
            cid = _safe_int(getattr(msg.chat, "id", 0), 0)
            mid = _safe_int(getattr(msg, "id", 0), 0)
            sigs.append(cls._sha256(f"msg:{cid}:{mid}"))

        deduped: List[str] = []
        seen: Set[str] = set()
        for s in sigs:
            if s not in seen:
                seen.add(s)
                deduped.append(s)
        return deduped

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
            logger.warning(f"Classifier fallback to scrap for msg {getattr(msg, 'id', '?')}: {exc}")
        return "scrap"

    async def _is_dup(self, sigs: List[str], seen_in_run: Set[str]) -> bool:
        for sig in sigs:
            if sig in seen_in_run:
                return True
        for fn_name in ("is_duplicate", "exists", "has_signature"):
            fn = getattr(duplicates_repo, fn_name, None)
            if callable(fn):
                for sig in sigs:
                    res = fn(sig)
                    if bool(await res if asyncio.iscoroutine(res) else res):
                        seen_in_run.add(sig)
                        return True
                return False
        return False

    async def _mark_dup(self, sigs: List[str], seen_in_run: Set[str]) -> None:
        for sig in sigs:
            seen_in_run.add(sig)
        for fn_name in ("mark_seen", "add_duplicate", "mark_processed"):
            fn = getattr(duplicates_repo, fn_name, None)
            if callable(fn):
                for sig in sigs:
                    res = fn(sig)
                    if asyncio.iscoroutine(res):
                        await res
                return

    async def _save_checkpoint(self, channel_id: int, msg_id: int) -> None:
        cp_val = _safe_int(msg_id, 0)
        for fn_name in ("set_last_message_id", "update_checkpoint", "save_checkpoint"):
            fn = getattr(checkpoints_repo, fn_name, None)
            if callable(fn):
                res = fn(channel_id, cp_val)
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
                wait_sec = _safe_int(getattr(fw, "value", 5), 5) + 1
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
        if not msg or not getattr(msg, "chat", None) or getattr(msg, "empty", False) or getattr(msg, "service", False):
            return "skipped"

        run_cache = seen_in_run if seen_in_run is not None else set()
        sigs = self._build_signatures(msg)
        if await self._is_dup(sigs, run_cache):
            return "duplicate"

        category = await self._classify(msg, category_override=category_override)
        dest_id = self._resolve_destination(category)
        if not dest_id:
            return "no_dest"

        ok = await self._copy_with_retry(
            dest_id=dest_id,
            from_chat_id=_safe_int(msg.chat.id, 0),
            message_id=_safe_int(msg.id, 0),
        )
        if ok:
            await self._mark_dup(sigs, run_cache)
            return "scrap" if dest_id == Config.SCRAP_CHANNEL_ID else "forwarded"
        return "failed"

    async def handle_live_message(self, client: Client, message: Message) -> None:
        status = await self.process_single_message(message)
        if status in ("forwarded", "scrap"):
            cid = _safe_int(getattr(message.chat, "id", 0), 0)
            mid = _safe_int(getattr(message, "id", 0), 0)
            await self._save_checkpoint(cid, mid)
            logger.info(f"Live [{status}] chat={cid} msg_id={mid}")

    async def _process_chunk(
        self,
        chunk: List[Message],
        job_id: str,
        channel_id: int,
        category_override: str,
        seen_in_run: Set[str],
        stats: Dict[str, int],
    ) -> None:
        chunk.sort(key=lambda x: _safe_int(getattr(x, "id", 0), 0))
        for msg in chunk:
            msg_id = _safe_int(getattr(msg, "id", 0), 0)
            status = await self.process_single_message(
                msg,
                category_override=category_override,
                seen_in_run=seen_in_run,
            )
            stats["processed"] += 1
            if msg_id > stats["last_seen_id"]:
                stats["last_seen_id"] = msg_id

            if status == "forwarded":
                stats["forwarded"] += 1
            elif status == "scrap":
                stats["scrapped"] += 1
            elif status == "duplicate":
                stats["duplicates"] += 1

            await self._save_checkpoint(channel_id, stats["last_seen_id"])

            if len(seen_in_run) >= SEEN_CACHE_RESET_EVERY:
                seen_in_run.clear()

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

            delay_sec = float(getattr(Config, "BATCH_DELAY_SEC", 1.2) or 0)
            if delay_sec > 0:
                await asyncio.sleep(delay_sec)

    async def run_batch_job(
        self,
        scanner_client: Client,
        job_id: str,
        channel_id: int,
        start_id: int = 0,
        end_id: int = 0,
        category_override: str = "",
    ) -> None:
        cid = _safe_int(channel_id, 0)
        s_id = _safe_int(start_id, 0)
        e_id = _safe_int(end_id, 0)

        logger.info(
            f"Starting low-mem full batch job={job_id} channel={cid} "
            f"start_id={s_id} end_id={e_id or 'ALL'}"
        )
        stats: Dict[str, int] = {
            "processed": 0,
            "forwarded": 0,
            "scrapped": 0,
            "duplicates": 0,
            "last_seen_id": s_id,
        }
        seen_in_run: Set[str] = set()
        chunk: List[Message] = []

        try:
            async for m in scanner_client.get_chat_history(cid):
                m_id = _safe_int(getattr(m, "id", 0), 0)
                if m_id <= 0:
                    continue
                if e_id and m_id > e_id:
                    continue
                if s_id and m_id <= s_id:
                    break
                chunk.append(m)
                if len(chunk) >= CHUNK_SIZE:
                    await self._process_chunk(
                        chunk=chunk,
                        job_id=job_id,
                        channel_id=cid,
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
                    channel_id=cid,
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
                f"Completed job={job_id} on {cid}: total_processed={stats['processed']}, "
                f"forwarded={stats['forwarded']}, scrap={stats['scrapped']}, duplicates={stats['duplicates']}"
            )
        except Exception as exc:
            logger.error(f"Batch job {job_id} failed on {cid}: {exc}", exc_info=True)
            await self._complete_job(job_id, status="failed", error=str(exc))
    
