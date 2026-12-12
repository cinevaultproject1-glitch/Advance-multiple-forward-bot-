import asyncio
import logging
from typing import Any, Callable, Coroutine, TypeVar
from pyrogram.errors import FloodWait, RPCError

logger = logging.getLogger("multiforward.retry")
T = TypeVar("T")


async def run_with_retry(
    coro_factory: Callable[[], Coroutine[Any, Any, T]],
    max_retries: int = 5,
    base_delay: float = 1.5,
    label: str = "telegram_op",
) -> T:
    attempt = 0
    while True:
        try:
            return await coro_factory()
        except FloodWait as exc:
            attempt += 1
            wait_sec = int(getattr(exc, "value", 5)) + 2
            if attempt > max_retries:
                raise
            logger.warning(f"FloodWait on {label}: sleeping {wait_sec}s (attempt {attempt}/{max_retries})")
            await asyncio.sleep(wait_sec)
        except RPCError as exc:
            attempt += 1
            if attempt > max_retries:
                raise
            sleep_for = base_delay * (2 ** (attempt - 1))
            logger.warning(f"RPCError on {label} ({exc}): retrying in {sleep_for:.1f}s ({attempt}/{max_retries})")
            await asyncio.sleep(sleep_for)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            attempt += 1
            if attempt > max_retries:
                raise
            sleep_for = base_delay * (2 ** (attempt - 1))
            logger.warning(f"Error on {label} ({exc}): retrying in {sleep_for:.1f}s ({attempt}/{max_retries})")
            await asyncio.sleep(sleep_for)
          
