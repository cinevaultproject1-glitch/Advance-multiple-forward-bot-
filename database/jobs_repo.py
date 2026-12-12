from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from bson import ObjectId
from database.mongo import mongo_manager


class JobsRepository:
    @property
    def col(self):
        return mongo_manager.db["jobs"]

    async def create_job(
        self,
        channel_id: int,
        start_id: int = 0,
        end_id: int = 0,
        category_override: str = "",
    ) -> str:
        now = datetime.now(timezone.utc)
        doc = {
            "channel_id": int(channel_id),
            "start_id": int(start_id),
            "end_id": int(end_id),
            "current_id": int(start_id),
            "category_override": (category_override or "").strip().lower(),
            "status": "running",  # running | paused | cancelled | completed
            "processed_count": 0,
            "forwarded_count": 0,
            "scrap_count": 0,
            "skipped_count": 0,
            "created_at": now,
            "updated_at": now,
        }
        res = await self.col.insert_one(doc)
        return str(res.inserted_id)

    async def update_progress(
        self,
        job_id: str,
        current_id: int,
        forwarded_delta: int = 0,
        scrap_delta: int = 0,
        skipped_delta: int = 0,
        processed_delta: int = 1,
    ) -> None:
        try:
            oid = ObjectId(job_id)
        except Exception:
            return
        await self.col.update_one(
            {"_id": oid},
            {
                "$set": {
                    "current_id": int(current_id),
                    "updated_at": datetime.now(timezone.utc),
                },
                "$inc": {
                    "processed_count": processed_delta,
                    "forwarded_count": forwarded_delta,
                    "scrap_count": scrap_delta,
                    "skipped_count": skipped_delta,
                },
            },
        )

    async def set_status(self, job_id: str, status: str) -> None:
        try:
            oid = ObjectId(job_id)
        except Exception:
            return
        await self.col.update_one(
            {"_id": oid},
            {"$set": {"status": status, "updated_at": datetime.now(timezone.utc)}},
        )

    async def cancel_jobs_for_channel(self, channel_id: int) -> int:
        res = await self.col.update_many(
            {"channel_id": int(channel_id), "status": {"$in": ["running", "paused"]}},
            {"$set": {"status": "cancelled", "updated_at": datetime.now(timezone.utc)}},
        )
        return res.modified_count

    async def get_resumable_jobs(self) -> List[Dict[str, Any]]:
        cursor = self.col.find({"status": {"$in": ["running", "paused"]}})
        return await cursor.to_list(length=500)

    async def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        try:
            oid = ObjectId(job_id)
        except Exception:
            return None
        return await self.col.find_one({"_id": oid})


jobs_repo = JobsRepository()
  
