import logging
from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase
from config import Config

logger = logging.getLogger("multiforward.mongo")


class MongoManager:
    def __init__(self) -> None:
        self._client: AsyncIOMotorClient | None = None
        self._db: AsyncIOMotorDatabase | None = None

    async def connect(self) -> AsyncIOMotorDatabase:
        if self._db is not None:
            return self._db
        if not Config.MONGO_URI:
            raise RuntimeError("MONGO_URI is not configured")
        self._client = AsyncIOMotorClient(Config.MONGO_URI)
        self._db = self._client[Config.MONGO_DB_NAME]

        await self._db["sources"].create_index("channel_id", unique=True)
        await self._db["sources"].create_index("active")
        await self._db["checkpoints"].create_index("channel_id", unique=True)
        await self._db["duplicates"].create_index("signature", unique=True)
        await self._db["jobs"].create_index([("status", 1), ("channel_id", 1)])

        logger.info(f"Connected to MongoDB database '{Config.MONGO_DB_NAME}'")
        return self._db

    @property
    def db(self) -> AsyncIOMotorDatabase:
        if self._db is None:
            raise RuntimeError("MongoManager not connected yet")
        return self._db

    async def close(self) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None
            self._db = None


mongo_manager = MongoManager()
