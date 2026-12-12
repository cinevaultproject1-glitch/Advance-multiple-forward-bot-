from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set
from database.mongo import mongo_manager


class SourcesRepository:
    def __init__(self) -> None:
        self._deleted_in_memory: Set[int] = set()

    @property
    def col(self):
        return mongo_manager.db["sources"]

    def mark_removed_immediately(self, channel_id: int) -> None:
        self._deleted_in_memory.add(int(channel_id))

    def clear_removed_flag(self, channel_id: int) -> None:
        self._deleted_in_memory.discard(int(channel_id))

    async def upsert_source(
        self,
        channel_id: int,
        title: str = "",
        default_category: str = "",
        active: bool = True,
    ) -> Dict[str, Any]:
        cid = int(channel_id)
        if active:
            self.clear_removed_flag(cid)
        now = datetime.now(timezone.utc)
        doc = {
            "channel_id": cid,
            "title": title or f"Channel {cid}",
            "default_category": (default_category or "").strip().lower(),
            "active": bool(active),
            "updated_at": now,
        }
        await self.col.update_one(
            {"channel_id": cid},
            {"$set": doc, "$setOnInsert": {"created_at": now}},
            upsert=True,
        )
        return doc

    async def remove_source(self, channel_id: int) -> bool:
        cid = int(channel_id)
        self.mark_removed_immediately(cid)
        res = await self.col.delete_one({"channel_id": cid})
        return res.deleted_count > 0

    async def set_active(self, channel_id: int, active: bool) -> bool:
        cid = int(channel_id)
        if not active:
            self.mark_removed_immediately(cid)
        else:
            self.clear_removed_flag(cid)
        res = await self.col.update_one(
            {"channel_id": cid},
            {"$set": {"active": bool(active), "updated_at": datetime.now(timezone.utc)}},
        )
        return res.matched_count > 0

    async def is_active_source(self, channel_id: int) -> bool:
        cid = int(channel_id)
        if cid in self._deleted_in_memory:
            return False
        doc = await self.col.find_one({"channel_id": cid}, {"active": 1})
        if not doc or not bool(doc.get("active", False)):
            self._deleted_in_memory.add(cid)
            return False
        return True

    async def get_active_sources(self) -> List[Dict[str, Any]]:
        cursor = self.col.find({"active": True}).sort("channel_id", 1)
        rows = await cursor.to_list(length=2000)
        return [r for r in rows if int(r["channel_id"]) not in self._deleted_in_memory]

    async def get_all_sources(self) -> List[Dict[str, Any]]:
        cursor = self.col.find({}).sort("channel_id", 1)
        return await cursor.to_list(length=2000)

    async def get_source(self, channel_id: int) -> Optional[Dict[str, Any]]:
        return await self.col.find_one({"channel_id": int(channel_id)})


sources_repo = SourcesRepository()
