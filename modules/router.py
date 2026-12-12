from typing import Tuple
from config import Config
from modules.classifier import ClassificationResult


def resolve_target_channel(result: ClassificationResult) -> Tuple[int, str]:
    if result.route_kind == "media" and result.category_key in Config.MEDIA_TARGET_CHANNELS:
        return Config.MEDIA_TARGET_CHANNELS[result.category_key], f"media:{result.category_key}"

    if result.route_kind == "link" and result.category_key in Config.LINK_TARGET_CHANNELS:
        return Config.LINK_TARGET_CHANNELS[result.category_key], f"link:{result.category_key}"

    return Config.SCRAP_CHANNEL_ID, f"scrap:{result.reason or 'fallback'}"
  
