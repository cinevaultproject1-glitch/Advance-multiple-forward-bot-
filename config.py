import json
import os
from typing import Dict, List, Set


def _parse_int_list(raw: str) -> List[int]:
    if not raw:
        return []
    result: List[int] = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            result.append(int(part))
        except ValueError:
            continue
    return result


def _parse_str_set(raw: str, defaults: List[str]) -> Set[str]:
    items = [x.strip().lower() for x in (raw or "").split(",") if x.strip()]
    base = [x.lower() for x in defaults]
    combined = set(items + base)
    return combined


def _parse_channel_map(raw: str, fallback_map: Dict[str, int]) -> Dict[str, int]:
    if not raw:
        return dict(fallback_map)
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            cleaned: Dict[str, int] = {}
            for k, v in parsed.items():
                try:
                    cleaned[str(k).strip().lower()] = int(v)
                except (ValueError, TypeError):
                    continue
            if cleaned:
                return cleaned
    except json.JSONDecodeError:
        pass
    return dict(fallback_map)


class Config:
    API_ID: int = int(os.getenv("API_ID", "0"))
    API_HASH: str = os.getenv("API_HASH", "").strip()
    BOT_TOKEN: str = os.getenv("BOT_TOKEN", "").strip()

    USERBOT_1_SESSION: str = os.getenv("USERBOT_1_SESSION", "").strip()
    USERBOT_2_SESSION: str = os.getenv("USERBOT_2_SESSION", "").strip()

    OWNER_ID: int = int(os.getenv("OWNER_ID", "8874980751"))
    ADMIN_IDS: Set[int] = set(_parse_int_list(os.getenv("ADMIN_IDS", "")) + [OWNER_ID])

    MONGO_URI: str = os.getenv("MONGO_URI", "").strip()
    MONGO_DB_NAME: str = os.getenv("MONGO_DB_NAME", "cinevault_multiforward").strip()

    # 12 Media/File Target Channels (category key -> channel_id)
    DEFAULT_MEDIA_TARGETS: Dict[str, int] = {
        "hollywood_movies": int(os.getenv("TARGET_MEDIA_HOLLYWOOD_MOVIES", "-1004318181323")),
        "hollywood_series": int(os.getenv("TARGET_MEDIA_HOLLYWOOD_SERIES", "-1004396854353")),
        "bollywood_movies": int(os.getenv("TARGET_MEDIA_BOLLYWOOD_MOVIES", "-1004295997371")),
        "bollywood_series": int(os.getenv("TARGET_MEDIA_BOLLYWOOD_SERIES", "-1004426593765")),
        "south_movies": int(os.getenv("TARGET_MEDIA_SOUTH_MOVIES", "-1004416378935")),
        "south_series": int(os.getenv("TARGET_MEDIA_SOUTH_SERIES", "-1003967859106")),
        "regional_movies": int(os.getenv("TARGET_MEDIA_REGIONAL_MOVIES", "-1003982915245")),
        "regional_series": int(os.getenv("TARGET_MEDIA_REGIONAL_SERIES", "-1004409856960")),
        "world_movies": int(os.getenv("TARGET_MEDIA_WORLD_MOVIES", "-1004421181494")),
        "world_series": int(os.getenv("TARGET_MEDIA_WORLD_SERIES", "-1004353995278")),
        "animation_anime": int(os.getenv("TARGET_MEDIA_ANIMATION_ANIME", "-1003273932544")),
        "adults_18": int(os.getenv("TARGET_MEDIA_ADULTS_18", "-1004424985937")),
    }

    # 5 Links Target Channels (category key -> channel_id)
    DEFAULT_LINK_TARGETS: Dict[str, int] = {
        "hollywood_links": int(os.getenv("TARGET_LINK_HOLLYWOOD", "-1004430308870")),
        "bollywood_links": int(os.getenv("TARGET_LINK_BOLLYWOOD", "-1004457763881")),
        "south_regional_links": int(os.getenv("TARGET_LINK_SOUTH_REGIONAL", "-1004377668569")),
        "animation_world_links": int(os.getenv("TARGET_LINK_ANIMATION_WORLD", "-1004469130095")),
        "adults_links": int(os.getenv("TARGET_LINK_ADULTS", "-1004291137812")),
    }

    MEDIA_TARGET_CHANNELS: Dict[str, int] = _parse_channel_map(
        os.getenv("MEDIA_TARGET_CHANNELS", ""), DEFAULT_MEDIA_TARGETS
    )
    LINK_TARGET_CHANNELS: Dict[str, int] = _parse_channel_map(
        os.getenv("LINK_TARGET_CHANNELS", ""), DEFAULT_LINK_TARGETS
    )

    SCRAP_CHANNEL_ID: int = int(os.getenv("SCRAP_CHANNEL_ID", "-1006045649822"))
    LOG_CHANNEL_ID: int = int(os.getenv("LOG_CHANNEL_ID", "-1003926852453"))

    # File size & duration thresholds
    MIN_VIDEO_SIZE_MB: float = float(os.getenv("MIN_VIDEO_SIZE_MB", "50"))
    MIN_VIDEO_DURATION_SEC: int = int(os.getenv("MIN_VIDEO_DURATION_SEC", "300"))  # 5 minutes

    # OCR fallback for missing title
    ENABLE_OCR_TITLE: bool = os.getenv("ENABLE_OCR_TITLE", "true").strip().lower() in ("1", "true", "yes")

    # Approved TeraBox & streaming domains
    ALLOWED_LINK_DOMAINS: Set[str] = _parse_str_set(
        os.getenv("ALLOWED_LINK_DOMAINS", ""),
        [
            "terabox.com",
            "www.terabox.com",
            "teraboxapp.com",
            "www.teraboxapp.com",
            "1024terabox.com",
            "freeterabox.com",
            "teraboxlink.com",
            "teraboxshare.com",
            "nephobox.com",
            "dm.nephobox.com",
            "mirrobox.com",
            "streamnet",
            "diskwala.com",
            "mdisk.me",
            "doodstream",
            "filemoon",
            "streamtape",
            "voe.sx",
        ],
    )

    # Blocked/spam/promo domains (never valid as streaming/download target links)
    BLOCKED_LINK_DOMAINS: Set[str] = _parse_str_set(
        os.getenv("BLOCKED_LINK_DOMAINS", ""),
        [
            "t.me",
            "telegram.me",
            "telegram.dog",
            "youtube.com",
            "youtu.be",
            "instagram.com",
            "facebook.com",
            "fb.watch",
            "twitter.com",
            "x.com",
            "amazon.in",
            "amazon.com",
            "flipkart.com",
            "myntra.com",
            "bit.ly",
            "tinyurl.com",
            "cutt.ly",
            "shorte.st",
            "adf.ly",
        ],
    )

    # Web server & worker settings
    PORT: int = int(os.getenv("PORT", os.getenv("WEB_PORT", "10000")))
    BATCH_DELAY_SEC: float = float(os.getenv("BATCH_DELAY_SEC", "1.2"))
    BATCH_LIMIT_PER_RUN: int = int(os.getenv("BATCH_LIMIT_PER_RUN", "500"))
    STRIP_FORWARD_TAG: bool = True

    @classmethod
    def all_destination_ids(cls) -> Set[int]:
        ids: Set[int] = set(cls.MEDIA_TARGET_CHANNELS.values())
        ids.update(cls.LINK_TARGET_CHANNELS.values())
        if cls.SCRAP_CHANNEL_ID:
            ids.add(cls.SCRAP_CHANNEL_ID)
        if cls.LOG_CHANNEL_ID:
            ids.add(cls.LOG_CHANNEL_ID)
        return ids
  
