import hashlib
import io
import logging
import re
from dataclasses import dataclass, field
from typing import Any, List, Optional
from urllib.parse import urlparse, urlunparse
from pyrogram import Client
from pyrogram.types import Message
from config import Config

logger = logging.getLogger("multiforward.classifier")

URL_REGEX = re.compile(r"https?://[^\s<>()\"']+", re.IGNORECASE)
YEAR_REGEX = re.compile(r"\b(19[5-9]\d|20[0-2]\d)\b")

NOISE_TITLE_TERMS = {
    "photo",
    "image",
    "pic",
    "picture",
    "poster",
    "quality",
    "480p",
    "720p",
    "1080p",
    "1440p",
    "2k",
    "4k",
    "ep 01",
    "ep01",
    "episode",
    "auto deleting",
    "auto delete",
    "5 minutes",
    "join",
    "forward",
    "channel",
    "click here",
    "tutorial",
    "how to",
    "sample",
    "promo",
}

TUTORIAL_KEYWORDS = (
    "how to open",
    "how to download",
    "tutorial",
    "guide",
    "kaise download kare",
    "kaise khole",
    "sample clip",
    "promo video",
    "backup channel",
)

LANGUAGE_MAP = {
    "hindi": "Hindi",
    "english": "English",
    "eng": "English",
    "tamil": "Tamil",
    "telugu": "Telugu",
    "malayalam": "Malayalam",
    "kannada": "Kannada",
    "bengali": "Bengali",
    "marathi": "Marathi",
    "punjabi": "Punjabi",
    "gujarati": "Gujarati",
    "bhojpuri": "Bhojpuri",
    "japanese": "Japanese",
    "korean": "Korean",
    "spanish": "Spanish",
    "french": "French",
    "dual audio": "Dual Audio",
    "multi audio": "Multi Audio",
}


@dataclass
class ClassificationResult:
    route_kind: str  # "media" | "link" | "scrap"
    category_key: str = ""
    title: str = ""
    media_type: str = ""  # "movie" | "series" | ""
    year: str = ""  # empty unless explicitly present
    languages: List[str] = field(default_factory=list)  # empty unless explicitly present
    allowed_links: List[str] = field(default_factory=list)
    has_valid_file: bool = False
    is_short_or_tutorial: bool = False
    reason: str = ""
    signature: str = ""


def normalize_url(raw_url: str) -> str:
    cleaned = raw_url.strip().rstrip(".,;!?)]}")
    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "https").lower()
    netloc = (parsed.netloc or "").lower()
    if netloc.startswith("www."):
        netloc = netloc[4:]
    # Strip utm / tracking query params
    kept_params: List[str] = []
    if parsed.query:
        for pair in parsed.query.split("&"):
            key = pair.split("=", 1)[0].lower()
            if not key.startswith("utm_") and key not in {"ref", "fbclid", "gclid"}:
                kept_params.append(pair)
    query = "&".join(kept_params)
    path = parsed.path.rstrip("/") if parsed.path != "/" else "/"
    return urlunparse((scheme, netloc, path, "", query, ""))


def extract_domain(url: str) -> str:
    try:
        host = (urlparse(url).netloc or "").lower()
        if host.startswith("www."):
            host = host[4:]
        return host
    except Exception:
        return ""


def is_blocked_domain(domain: str) -> bool:
    if not domain:
        return True
    for bad in Config.BLOCKED_LINK_DOMAINS:
        if domain == bad or domain.endswith("." + bad) or bad in domain:
            return True
    return False


def is_allowed_link_domain(domain: str) -> bool:
    if not domain or is_blocked_domain(domain):
        return False
    for good in Config.ALLOWED_LINK_DOMAINS:
        if domain == good or domain.endswith("." + good) or good in domain:
            return True
    return False


def _is_noise_line(line: str) -> bool:
    low = line.strip().lower()
    if not low or len(low) < 2:
        return True
    if URL_REGEX.search(low):
        return True
    if low in NOISE_TITLE_TERMS:
        return True
    if re.fullmatch(r"[\W\d_]+", low):
        return True
    for term in ("auto deleting", "auto delete", "5 minutes", "join our", "forward this", "click here"):
        if term in low:
            return True
    return False


def _clean_candidate_title(raw: str) -> str:
    text = raw.strip()
    # Remove leading bullets/numbering/emojis/brackets noise
    text = re.sub(r"^[\s\-•★☆▶►🔹🔸▪▫📌🎬🎥🔥⚡✅❌\d\.\)\]]+", "", text).strip()
    text = re.sub(r"\s{2,}", " ", text)
    if not text or _is_noise_line(text):
        return ""
    if len(text) > 140:
        text = text[:140].strip()
    return text


def extract_title_from_text(text: str, filename: str = "") -> str:
    # Title can be at top, middle, or bottom; do not assume first line
    if text:
        lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
        # Prefer explicit Title: / Movie: / Series: / Name: lines anywhere
        for line in lines:
            m = re.match(r"^(?:title|movie|series|web\s*series|name)\s*[:\-]\s*(.+)$", line, re.IGNORECASE)
            if m:
                cand = _clean_candidate_title(m.group(1))
                if cand:
                    return cand

        # Otherwise scan lines from top, middle, bottom skipping noise/links/tags
        for line in lines:
            if re.match(r"^(?:quality|resolution|audio|language|lang|size|year|season|episode|ep)\s*[:\-]", line, re.IGNORECASE):
                continue
            cand = _clean_candidate_title(line)
            if cand:
                return cand

    if filename:
        stem = re.sub(r"\.[a-z0-9]{2,5}$", "", filename, flags=re.IGNORECASE)
        stem = stem.replace(".", " ").replace("_", " ")
        cand = _clean_candidate_title(stem)
        if cand:
            return cand

    return ""


async def extract_title_via_ocr(client: Client, message: Message) -> str:
    if not Config.ENABLE_OCR_TITLE or not message.photo:
        return ""
    try:
        import pytesseract
        from PIL import Image

        buf = io.BytesIO()
        await client.download_media(message, file_name=buf)
        buf.seek(0)
        with Image.open(buf) as img:
            ocr_text = pytesseract.image_to_string(img)
        if not ocr_text:
            return ""
        for line in ocr_text.splitlines():
            cand = _clean_candidate_title(line)
            if cand:
                return cand
    except Exception as exc:
        logger.debug(f"OCR fallback skipped/failed: {exc}")
    return ""


def extract_year_if_present(text: str) -> str:
    if not text:
        return ""
    match = YEAR_REGEX.search(text)
    return match.group(1) if match else ""


def extract_languages_if_present(text: str) -> List[str]:
    if not text:
        return []
    low = text.lower()
    found: List[str] = []
    for token, label in LANGUAGE_MAP.items():
        if re.search(r"\b" + re.escape(token) + r"\b", low):
            if label not in found:
                found.append(label)
    return found


def detect_media_type(text: str, filename: str = "") -> str:
    combined = f"{text} {filename}".lower()
    if re.search(r"\b(season|s\d{1,2}|episode|ep\s*\d{1,3}|e\d{1,3}|series|web\s*series)\b", combined):
        return "series"
    if re.search(r"\b(movie|film|camrip|web-?dl|bluray|hdrip|dvdrip)\b", combined):
        return "movie"
    return ""


def detect_category_key(
    route_kind: str,
    text: str,
    filename: str = "",
    default_category: str = "",
) -> str:
    combined = f"{default_category} {text} {filename}".lower()
    is_series = detect_media_type(text, filename) == "series"

    if any(k in combined for k in ("18+", "adult", "erotic", "nsfw")):
        return "adults_links" if route_kind == "link" else "adults_18"

    if any(k in combined for k in ("anime", "animation", "cartoon")):
        return "animation_world_links" if route_kind == "link" else "animation_anime"

    if any(k in combined for k in ("south", "tamil", "telugu", "malayalam", "kannada")):
        if route_kind == "link":
            return "south_regional_links"
        return "south_series" if is_series else "south_movies"

    if any(k in combined for k in ("regional", "marathi", "bengali", "punjabi", "gujarati", "bhojpuri", "rajasthani")):
        if route_kind == "link":
            return "south_regional_links"
        return "regional_series" if is_series else "regional_movies"

    if any(k in combined for k in ("bollywood", "hindi")):
        if route_kind == "link":
            return "bollywood_links"
        return "bollywood_series" if is_series else "bollywood_movies"

    if any(k in combined for k in ("hollywood", "english", "eng")):
        if route_kind == "link":
            return "hollywood_links"
        return "hollywood_series" if is_series else "hollywood_movies"

    if any(k in combined for k in ("world", "korean", "japanese", "spanish", "french", "chinese", "turkish")):
        if route_kind == "link":
            return "animation_world_links"
        return "world_series" if is_series else "world_movies"

    # Fallback to source default_category if valid
    valid_map = Config.LINK_TARGET_CHANNELS if route_kind == "link" else Config.MEDIA_TARGET_CHANNELS
    if default_category and default_category.lower() in valid_map:
        return default_category.lower()

    return ""


def build_signature(
    source_channel_id: int,
    message_id: int,
    media_group_id: Optional[int],
    allowed_links: List[str],
    file_unique_id: str,
) -> str:
    if media_group_id:
        base = f"group:{source_channel_id}:{media_group_id}"
    elif file_unique_id:
        base = f"file:{file_unique_id}"
    elif allowed_links:
        joined = "|".join(sorted(set(allowed_links)))
        base = f"links:{joined}"
    else:
        base = f"msg:{source_channel_id}:{message_id}"
    return hashlib.sha256(base.encode("utf-8")).hexdigest()


async def classify_message(
    client: Client,
    message: Message,
    default_category: str = "",
) -> ClassificationResult:
    text = (message.text or message.caption or "").strip()
    lower_text = text.lower()

    file_size = 0
    duration = 0
    filename = ""
    file_unique_id = ""
    has_media_obj = False

    if message.video:
        has_media_obj = True
        file_size = int(getattr(message.video, "file_size", 0) or 0)
        duration = int(getattr(message.video, "duration", 0) or 0)
        filename = getattr(message.video, "file_name", "") or ""
        file_unique_id = getattr(message.video, "file_unique_id", "") or ""
    elif message.document:
        has_media_obj = True
        file_size = int(getattr(message.document, "file_size", 0) or 0)
        duration = int(getattr(message.document, "duration", 0) or 0)
        filename = getattr(message.document, "file_name", "") or ""
        file_unique_id = getattr(message.document, "file_unique_id", "") or ""

    # Extract & filter URLs
    raw_urls = URL_REGEX.findall(text)
    allowed_links: List[str] = []
    for u in raw_urls:
        norm = normalize_url(u)
        dom = extract_domain(norm)
        if is_allowed_link_domain(dom) and norm not in allowed_links:
            allowed_links.append(norm)

    title = extract_title_from_text(text, filename=filename)
    if not title and message.photo:
        title = await extract_title_via_ocr(client, message)

    year = extract_year_if_present(f"{text} {filename}")
    languages = extract_languages_if_present(f"{text} {filename}")
    media_type = detect_media_type(text, filename=filename)

    min_bytes = int(Config.MIN_VIDEO_SIZE_MB * 1024 * 1024)
    is_tutorial_text = any(kw in lower_text for kw in TUTORIAL_KEYWORDS)
    is_too_short = False
    if has_media_obj:
        if duration > 0 and duration < Config.MIN_VIDEO_DURATION_SEC:
            is_too_short = True
        elif file_size > 0 and file_size < min_bytes and duration == 0:
            is_too_short = True

    sig = build_signature(
        source_channel_id=message.chat.id,
        message_id=message.id,
        media_group_id=getattr(message, "media_group_id", None),
        allowed_links=allowed_links,
        file_unique_id=file_unique_id,
    )

    # 1. Valid media file -> Media target (even if caption contains t.me / promo links)
    if has_media_obj and not is_tutorial_text and not is_too_short:
        cat_key = detect_category_key("media", text, filename=filename, default_category=default_category)
        if cat_key and cat_key in Config.MEDIA_TARGET_CHANNELS:
            return ClassificationResult(
                route_kind="media",
                category_key=cat_key,
                title=title,
                media_type=media_type,
                year=year,
                languages=languages,
                allowed_links=allowed_links,
                has_valid_file=True,
                reason="valid_media_file",
                signature=sig,
            )
        return ClassificationResult(
            route_kind="scrap",
            title=title,
            media_type=media_type,
            year=year,
            languages=languages,
            has_valid_file=True,
            reason="unmatched_media_category",
            signature=sig,
        )

    # Short or tutorial file -> Scrap channel
    if has_media_obj and (is_tutorial_text or is_too_short):
        return ClassificationResult(
            route_kind="scrap",
            title=title,
            media_type=media_type,
            year=year,
            languages=languages,
            has_valid_file=True,
            is_short_or_tutorial=True,
            reason="short_or_tutorial_video",
            signature=sig,
        )

    # 2. Approved TeraBox / streaming links -> Links target
    if allowed_links:
        cat_key = detect_category_key("link", text, filename=filename, default_category=default_category)
        if cat_key and cat_key in Config.LINK_TARGET_CHANNELS:
            return ClassificationResult(
                route_kind="link",
                category_key=cat_key,
                title=title,
                media_type=media_type,
                year=year,
                languages=languages,
                allowed_links=allowed_links,
                reason="approved_links",
                signature=sig,
            )
        return ClassificationResult(
            route_kind="scrap",
            title=title,
            media_type=media_type,
            year=year,
            languages=languages,
            allowed_links=allowed_links,
            reason="unmatched_link_category",
            signature=sig,
        )

    # 3. Any other links (non-approved/spam/promo) or unmatched post -> Scrap channel
    return ClassificationResult(
        route_kind="scrap",
        title=title,
        media_type=media_type,
        year=year,
        languages=languages,
        reason="unmatched_or_non_approved_link",
        signature=sig,
  )
  
