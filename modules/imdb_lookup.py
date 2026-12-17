import logging
import os
import re
from typing import Any, Dict, Optional
from urllib.parse import quote

import aiohttp

logger = logging.getLogger("multiforward.imdb")

_CACHE: Dict[str, Optional[Dict[str, Any]]] = {}
_CACHE_MAX = 2500

_CLEAN_SPLIT_RE = re.compile(
    r"\b(?:s\d{1,2}|season\s*\d+|ep?\s*\d+|e\d{1,2}|360p|480p|720p|1080p|2160p|4k|"
    r"web-?dl|webrip|bluray|brrip|hdrip|dvdrip|camrip|amzn|nf|netflix|dsnp|disney|"
    r"hulu|jc|jiocinema|zee5|sonyliv|dual|hindi|english|tamil|telugu|malayalam|kannada|"
    r"aac\d*(?:\.\d+)?|ddp?\d*(?:\.\d+)?|x264|x265|hevc|10bit|esub|sub|mkv|mp4|avi)\b",
    re.IGNORECASE,
)


def extract_title_info(raw_text: str) -> Dict[str, Any]:
    text = (raw_text or "").strip()
    years = re.findall(r"\b(?:19|20)\d{2}\b", text)
    year = int(years[0]) if years else None

    has_series_tag = bool(
        re.search(
            r"\b(?:s\d{1,2}(?:\s*e\d{1,2})?|season\s*\d+|episode\s*\d+|ep\s*\d+)\b",
            text,
            re.IGNORECASE,
        )
    )

    cleaned = re.sub(r"https?://\S+", " ", text)
    cleaned = re.sub(r"@\w+", " ", cleaned)
    cleaned = re.sub(r"~[^~]*~", " ", cleaned)
    cleaned = re.sub(r"\[[^\]]*\]|\([^\)]*\)", " ", cleaned)
    cleaned = _CLEAN_SPLIT_RE.split(cleaned)[0]
    cleaned = re.sub(r"[._\-]+", " ", cleaned)
    cleaned = re.sub(r"[^a-zA-Z0-9\s]+", " ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()

    words = cleaned.split()
    while words and re.fullmatch(r"(?:19|20)\d{2}|\d+", words[-1]):
        words.pop()
    title = " ".join(words).strip()

    return {
        "title": title,
        "year": year,
        "has_series_tag": has_series_tag,
    }


async def lookup_imdb(raw_text: str) -> Optional[Dict[str, Any]]:
    info = extract_title_info(raw_text)
    title = info["title"]
    if not title or len(title) < 2:
        return None

    cache_key = f"{title.lower()}|{info['year'] or ''}"
    if cache_key in _CACHE:
        return _CACHE[cache_key]

    api_url = (os.getenv("IMDB_API_URL") or "").strip()
    api_key = (os.getenv("IMDB_API_KEY") or "").strip()

    result: Optional[Dict[str, Any]] = None
    timeout = aiohttp.ClientTimeout(total=6)

    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            if api_url:
                params: Dict[str, str] = {"q": title}
                if info["year"]:
                    params["year"] = str(info["year"])
                headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
                async with session.get(api_url, params=params, headers=headers) as resp:
                    if resp.status == 200:
                        data = await resp.json(content_type=None)
                        if isinstance(data, dict):
                            items = data.get("results") or data.get("organic_results") or data.get("d") or []
                            if isinstance(items, list) and items:
                                first = items[0]
                                if isinstance(first, dict):
                                    result = {
                                        "title": first.get("title") or first.get("l") or title,
                                        "year": first.get("year") or first.get("y") or info["year"],
                                        "kind": str(first.get("type") or first.get("q") or "").lower(),
                                        "imdb_id": first.get("id") or first.get("title_id") or "",
                                    }
            else:
                first_char = re.sub(r"[^a-z0-9]", "", title.lower())[:1] or "a"
                slug = quote(re.sub(r"[^a-z0-9]+", "_", title.lower()).strip("_") or "title")
                url = f"https://v2.sg.media-imdb.com/suggestion/{first_char}/{slug}.json"
                async with session.get(url) as resp:
                    if resp.status == 200:
                        data = await resp.json(content_type=None)
                        entries = data.get("d") if isinstance(data, dict) else []
                        if isinstance(entries, list) and entries:
                            chosen = None
                            for item in entries:
                                if isinstance(item, dict) and info["year"] and item.get("y") == info["year"]:
                                    chosen = item
                                    break
                            if not chosen:
                                for item in entries:
                                    if isinstance(item, dict):
                                        chosen = item
                                        break
                            if isinstance(chosen, dict):
                                result = {
                                    "title": chosen.get("l") or title,
                                    "year": chosen.get("y") or info["year"],
                                    "kind": str(chosen.get("qid") or chosen.get("q") or "").lower(),
                                    "imdb_id": chosen.get("id") or "",
                                }
    except Exception as exc:
        logger.debug(f"IMDb lookup skipped for '{title}': {exc}")
        result = None

    if len(_CACHE) >= _CACHE_MAX:
        _CACHE.clear()
    _CACHE[cache_key] = result
    return result
                                    
