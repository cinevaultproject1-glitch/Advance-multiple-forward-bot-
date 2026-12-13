import asyncio
import logging
import signal
from typing import List

try:
    asyncio.get_running_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

from pyrogram import Client, filters
from pyrogram.types import Message
from config import Config
from database.checkpoints_repo import checkpoints_repo
from database.jobs_repo import jobs_repo
from database.mongo import mongo_manager
from database.sources_repo import sources_repo
from modules.commands import register_commands
from modules.forwarder import ForwarderEngine
from utils.web_server import HealthWebServer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("multiforward.main")


async def main() -> None:
    if not Config.API_ID or not Config.API_HASH or not Config.BOT_TOKEN:
        raise RuntimeError("API_ID, API_HASH, and BOT_TOKEN are required")

    await mongo_manager.connect()

    web_server = HealthWebServer(host="0.0.0.0", port=Config.PORT)
    await web_server.start()

    main_bot = Client(
        name="cinevault_multiforward_bot",
        api_id=Config.API_ID,
        api_hash=Config.API_HASH,
        bot_token=Config.BOT_TOKEN,
        in_memory=True,
    )

    userbot_1: Client | None = None
    if Config.USERBOT_1_SESSION:
        userbot_1 = Client(
            name="cinevault_userbot_1",
            api_id=Config.API_ID,
            api_hash=Config.API_HASH,
            session_string=Config.USERBOT_1_SESSION,
            in_memory=True,
        )

    userbot_2: Client | None = None
    if Config.USERBOT_2_SESSION:
        userbot_2 = Client(
            name="cinevault_userbot_2",
            api_id=Config.API_ID,
            api_hash=Config.API_HASH,
            session_string=Config.USERBOT_2_SESSION,
            in_memory=True,
        )

    primary_scanner: Client = userbot_1 or main_bot
    forwarder = ForwarderEngine(sender_client=primary_scanner)

    register_commands(main_bot, forwarder, primary_scanner)

    listeners: List[Client] = [main_bot]
    if userbot_1:
        listeners.append(userbot_1)
    if userbot_2 and userbot_2 is not userbot_1:
        listeners.append(userbot_2)

    for idx, client_obj in enumerate(listeners):
        worker_count = len(listeners)

        @client_obj.on_message(filters.channel)
        async def _on_channel_msg(
            client: Client,
            message: Message,
            w_idx: int = idx,
            w_cnt: int = worker_count,
        ) -> None:
            if not message or not message.chat:
                return
            cid = message.chat.id
            if cid in Config.all_destination_ids():
                return
            if not await sources_repo.is_active_source(cid):
                return
            if w_cnt > 1 and (abs(cid) % w_cnt) != w_idx:
                return
            await forwarder.handle_live_message(client, message)

    for c in listeners:
        await c.start()
        try:
            async for _ in c.get_dialogs():
                pass
        except Exception as exc:
            logger.warning(f"Dialog warmup warning for {c.name}: {exc}")
        logger.info(f"Started client: {c.name}")

    resumable_jobs = await jobs_repo.get_resumable_jobs()
    for job in resumable_jobs:
        cid = int(job["channel_id"])
        if await sources_repo.is_active_source(cid):
            cp = await checkpoints_repo.get_last_message_id(cid)
            start_from = max(int(job.get("current_id", 0) or 0), cp)
            logger.info(f"Resuming job {job['_id']} on channel {cid} from message_id={start_from}")
            await forwarder.run_batch_job(
                scanner_client=primary_scanner,
                job_id=str(job["_id"]),
                channel_id=cid,
                start_id=start_from,
                end_id=int(job.get("end_id", 0) or 0),
                category_override=job.get("category_override", ""),
            )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    logger.info("Multi-Forward Bot is up and running.")
    await stop_event.wait()

    for c in reversed(listeners):
        try:
            await c.stop()
        except Exception:
            pass
    await web_server.stop()
    await mongo_manager.close()


if __name__ == "__main__":
    asyncio.run(main())
        
