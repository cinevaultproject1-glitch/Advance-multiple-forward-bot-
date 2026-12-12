from datetime import datetime, timezone
from typing import Optional
from database.mongo import mongo_manager


class CheckpointsRepository:
    @property
    def col(self):
        return mongo_manager.db["checkpoints"]

    async def get_last_message_id(self, channel_id: int) -> int:
        doc = await self.col.find_one({"channel_id": int(channel_id)}, {"last_message_id": 1})
        if not doc:
            return 0
        return int(doc.get("last_message_id", 0) or 0)

    async def set_last_message_id(self, channel_id: int, message_id: int) -> None:
        cid = int(channel_id)
        mid = int(message_id)
        now = datetime.now(timezone.utc)
        existing = await self.get_last_message_id(cid)
        new_val = max(existing, mid)
        await self.col.update_one(
            {"channel_id": cid},
            {
                "$set": {"last_message_id": new_val, "updated_at": now},
                "$setOnInsert": {"created_at": now},
            },
            upsert=True,
        )

    async def reset_checkpoint(self, channel_id: int, message_id: int = 0) -> None:
        now = datetime.now(timezone.utc)
        await self.col.update_one(
            {"channel_id": int(channel_id)},
            {
                "$set": {"last_message_id": int(message_id), "updated_at": now},
                "$setOnInsert": {"created_at": now},
            },
            upsert=True,
        )

    async def get_checkpoint_doc(self, channel_id: int) -> Optional[dict]:
        return await self.col.find_one({"channel_id": int(channel_id)})


checkpoints_repo = CheckpointsRepository()
