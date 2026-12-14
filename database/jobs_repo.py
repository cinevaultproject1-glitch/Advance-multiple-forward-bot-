import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from bson import ObjectId
from database.mongo import mongo_manager

logger = logging.getLogger("multiforward.jobs")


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
        for key in ("current_id", "last_message_id", "message_id", "msg_id", "value", "id", "count"):
            if key in val and val[key] is not None:
                parsed = _safe_int(val[key], default=-10**18)
                if parsed != -10**18:
                    return parsed
        for v in val.values():
            if isinstance(v, (int, str)) and not isinstance(v, bool):
                parsed = _safe_int(v, default=-10**18)
                if parsed != -10**18:
                    return parsed
        return default
    try:
        return int(val)
    except Exception:
        return default


class JobsRepository:
    COLLECTION = "jobs"

    @property
    def col(self):
        return mongo_manager.db[self.COLLECTION]

    async def create_job(
        self,
        channel_id: int,
        start_id: int = 0,
        end_id: int = 0,
        category_override: str = "",
    ) -> str:
        doc = {
            "channel_id": _safe_int(channel_id, 0),
            "start_id": _safe_int(start_id, 0),
            "current_id": _safe_int(start_id, 0),
            "end_id": _safe_int(end_id, 0),
            "category_override": category_override or "",
            "status": "running",
            "processed": 0,
            "forwarded": 0,
            "scrapped": 0,
            "duplicates": 0,
            "error": "",
            "created_at": datetime.now(timezone.utc),
            "updated_at": datetime.now(timezone.utc),
        }
        res = await self.col.insert_one(doc)
        return str(res.inserted_id)

    async def update_progress(self, job_id: str, progress: Optional[Dict[str, Any]] = None, **kwargs: Any) -> None:
        data: Dict[str, Any] = {}
        if isinstance(progress, dict):
            data.update(progress)
        data.update(kwargs)

        query_id: Any = job_id
        if isinstance(job_id, str) and ObjectId.is_valid(job_id):
            query_id = ObjectId(job_id)

        update_fields: Dict[str, Any] = {
            "updated_at": datetime.now(timezone.utc),
        }
        if "current_id" in data:
            update_fields["current_id"] = _safe_int(data.get("current_id"), 0)
        for counter in ("processed", "forwarded", "scrapped", "duplicates"):
            if counter in data:
                update_fields[counter] = _safe_int(data.get(counter), 0)

        await self.col.update_one({"_id": query_id}, {"$set": update_fields})

    async def update_job(self, job_id: str, data: Optional[Dict[str, Any]] = None, **kwargs: Any) -> None:
        await self.update_progress(job_id, progress=data, **kwargs)

    async def mark_completed(self, job_id: str) -> None:
        query_id: Any = ObjectId(job_id) if isinstance(job_id, str) and ObjectId.is_valid(job_id) else job_id
        await self.col.update_one(
            {"_id": query_id},
            {"$set": {"status": "completed", "updated_at": datetime.now(timezone.utc)}},
        )

    async def mark_failed(self, job_id: str, error: str = "") -> None:
        query_id: Any = ObjectId(job_id) if isinstance(job_id, str) and ObjectId.is_valid(job_id) else job_id
        await self.col.update_one(
            {"_id": query_id},
            {"$set": {"status": "failed", "error": str(error or ""), "updated_at": datetime.now(timezone.utc)}},
        )

    async def get_resumable_jobs(self) -> List[Dict[str, Any]]:
        cursor = self.col.find({"status": {"$in": ["running", "paused"]}})
        return [doc async for doc in cursor]


jobs_repo = JobsRepository()
