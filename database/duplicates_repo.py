from datetime import datetime, timezone
from typing import Optional
from database.mongo import mongo_manager


class DuplicatesRepository:
    @property
    def col(self):
        return mongo_manager.db["duplicates"]

    async def is_duplicate(self, signature: str) -> bool:
        if not signature:
            return False
        doc = await self.col.find_one({"signature": signature}, {"_id": 1})
        return doc is not None

    async def mark_seen(
        self,
        signature: str,
        source_channel_id: int,
        target_channel_id: int,
        route_type: str,
    ) -> None:
        if not signature:
            return
        now = datetime.now(timezone.utc)
        await self.col.update_one(
            {"signature": signature},
            {
                "$setOnInsert": {
                    "signature": signature,
                    "source_channel_id": int(source_channel_id),
                    "target_channel_id": int(target_channel_id),
                    "route_type": route_type,
                    "created_at": now,
                }
            },
            upsert=True,
        )

    async def count_total(self) -> int:
        return await self.col.count_documents({})


duplicates_repo = DuplicatesRepository()
