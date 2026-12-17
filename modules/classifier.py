import logging
from typing import Any

from config import Config
from modules.imdb_lookup import extract_title_info, lookup_imdb

logger = logging.getLogger("multiforward.classifier")


def _pick_category(preferred_keys: list[str], fallback: str = "scrap") -> str:
    media_keys = set(getattr(Config, "MEDIA_TARGET_CHANNELS", {}).keys())
    link_keys = set(getattr(Config, "LINK_TARGET_CHANNELS", {}).keys())
    all_keys = media_keys | link_keys
    for k in preferred_keys:
        if k in all_keys:
            return k
    if media_keys:
        return next(iter(media_keys))
    if link_keys:
        return next(iter(link_keys))
    return fallback


async def classify_message(msg: Any) -> str:
    media_obj = (
        getattr(msg, "video", None)
        or getattr(msg, "document", None)
        or getattr(msg, "audio", None)
    )
    text = " ".join(
        part
        for part in (
            getattr(msg, "caption", None) or "",
            getattr(msg, "text", None) or "",
            getattr(media_obj, "file_name", None) or "",
        )
        if isinstance(part, str) and part.strip()
    ).strip()

    if not text:
        return "scrap"

    info = extract_title_info(text)
    imdb_info = await lookup_imdb(text)

    kind = ""
    if isinstance(imdb_info, dict):
        kind = str(imdb_info.get("kind") or "").lower()

    is_series = bool(info.get("has_series_tag")) or any(
        token in kind for token in ("tvseries", "tvminiseries", "tvepisode", "tv")
    )

    if is_series:
        return _pick_category(
            ["web_series", "series", "tv_shows", "shows", "movies"],
            fallback="scrap",
        )

    if imdb_info or info.get("title"):
        return _pick_category(
            ["movies", "bollywood", "hollywood", "web_series", "series"],
            fallback="scrap",
        )

    return "scrap"
    
