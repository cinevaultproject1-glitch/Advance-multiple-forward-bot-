import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict, List

from database.mongo import mongo_manager

logger = logging.getLogger("multiforward.sources")


def _to_int(val: Any, default: int = 0) -> int:
    if val is None or isinstance(val, bool):
        return default
    if isinstance(val, int):
        return val
    if isinstance(val, str) and re.fullmatch(r"-?\d+", val.strip()):
        return int(val.strip())
    if isinstance(val, dict):
        for k in ("channel_id", "chat_id", "id", "value"):
            if k in val:
                parsed = _to_int(val[k], default=0)
                if parsed:
                    return parsed
    return default


class SourcesRepository:
    COLLECTION = "sources"

    @property
    def col(self):
        return mongo_manager.db[self.COLLECTION]

    async def add_source(self, channel_id: int, default_category: str = "auto") -> None:
        cid = _to_int(channel_id, 0)
        if not cid:
            raise ValueError(f"Invalid source channel_id: {channel_id}")
        cat = (default_category or "auto").strip() or "auto"
        now = datetime.now(timezone.utc)
        await self.col.update_one(
            {"channel_id": cid},
            {
                "$set": {
                    "channel_id": cid,
                    "default_category": cat,
                    "active": True,
                    "updated_at": now,
                },
                "$setOnInsert": {"created_at": now},
            },
            upsert=True,
        )

    async def upsert_source(self, channel_id: int, default_category: str = "auto") -> None:
        await self.add_source(channel_id, default_category)

    async def set_source(self, channel_id: int, default_category: str = "auto") -> None:
        await self.add_source(channel_id, default_category)

    async def activate_source(self, channel_id: int, default_category: str = "auto") -> None:
        await self.add_source(channel_id, default_category)

    async def is_active_source(self, channel_id: int) -> bool:
        cid = _to_int(channel_id, 0)
        if not cid:
            return False
        doc = await self.col.find_one(
            {
                "$or": [{"channel_id": cid}, {"chat_id": cid}, {"_id": cid}],
                "active": {"$ne": False},
            },
            {"_id": 1},
        )
        return doc is not None

    async def get_active_sources(self) -> List[Dict[str, Any]]:
        cursor = self.col.find({"active": {"$ne": False}})
        return [doc async for doc in cursor]

    async def remove_source(self, channel_id: int) -> None:
        cid = _to_int(channel_id, 0)
        if not cid:
            return
        await self.col.update_one(
            {"$or": [{"channel_id": cid}, {"chat_id": cid}, {"_id": cid}]},
            {"$set": {"active": False, "updated_at": datetime.now(timezone.utc)}},
        )

    async def delete_source(self, channel_id: int) -> None:
        await self.remove_source(channel_id)

    async def deactivate_source(self, channel_id: int) -> None:
        await self.remove_source(channel_id)


sources_repo = SourcesRepository()
