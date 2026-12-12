#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Poll public X profiles through FxTwitter and forward new posts to Telegram."""

from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import threading
import time
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlparse

import requests
from dotenv import load_dotenv


APP_VERSION = "2.6"
BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("CHAT_ID", "").strip()
INITIAL_ACCOUNTS = [x.strip().lstrip("@").lower() for x in os.getenv("ACCOUNTS", "").split(",") if x.strip()]
INITIAL_CHECK_INTERVAL = int(os.getenv("CHECK_INTERVAL", "600"))  # 10 minutes by default
# Public FxTwitter instances commonly cap the page size at 20, and a larger
# value can be answered with 404. Override with FETCH_COUNT in the environment.
FETCH_COUNT = int(os.getenv("FETCH_COUNT", "20"))
MAX_PAGES_PER_CHECK = 5
WITH_REPLIES = os.getenv("WITH_REPLIES", "false").lower() in {"1", "true", "yes", "on"}
SEND_STARTUP_MESSAGE = os.getenv("SEND_STARTUP_MESSAGE", "true").lower() in {"1", "true", "yes", "on"}
DB_PATH = BASE_DIR / "fxtwitter_monitor.sqlite3"
FETCH_RETRIES = 3
FETCH_RETRY_DELAY = 2.0
# Pause between accounts so FxTwitter is not hit with a burst of requests.
ACCOUNT_DELAY = float(os.getenv("ACCOUNT_DELAY", "3"))
# Translation: DeepL is used when DEEPL_API_KEY is set (free plan keys end with
# ":fx"); otherwise, or if DeepL fails, Google Translate (no key needed).
DEEPL_API_KEY = os.getenv("DEEPL_API_KEY", "").strip()
DEFAULT_TRANSLATE_LANG = os.getenv("TRANSLATE_LANG", "ru").strip().lower() or "ru"
GOOGLE_TRANSLATE_URL = "https://translate.googleapis.com/translate_a/single"
TRANSLATE_CHUNK_LIMIT = 1800
# After this many failed cycles in a row for one account, tell the admin once.
FAILURE_ALERT_THRESHOLD = 6

# Telegram Bot API cloud upload limits are 50 MB for video/other files and
# 10 MB for photos. Keep a little margin below those limits.
MAX_VIDEO_BYTES = 49_000_000
MAX_PHOTO_BYTES = 9_000_000

FX_BASE = "https://api.fxtwitter.com"
TG_BASE = f"https://api.telegram.org/bot{BOT_TOKEN}"

class RedactingFormatter(logging.Formatter):
    """Never let the bot token appear in logs (Telegram URLs contain it)."""

    def format(self, record: logging.LogRecord) -> str:
        text = super().format(record)
        return text.replace(BOT_TOKEN, "***") if BOT_TOKEN else text


_log_handler = logging.StreamHandler()
_log_handler.setFormatter(
    RedactingFormatter("%(asctime)s | %(levelname)s | %(message)s", "%Y-%m-%d %H:%M:%S")
)
logging.basicConfig(level=logging.INFO, handlers=[_log_handler])
log = logging.getLogger("x-monitor")

session = requests.Session()
session.headers.update(
    {
        "User-Agent": "Mozilla/5.0 (compatible; PersonalXMonitor/1.0)",
        "Accept": "application/json",
    }
)

tg_session = requests.Session()


def tg_request(http_method: str, url: str, **kwargs: Any) -> requests.Response:
    """Telegram request that retries on dropped connections (e.g. TLS reset)."""
    attempts = 3
    last_exc: requests.ConnectionError | None = None
    for attempt in range(1, attempts + 1):
        try:
            return tg_session.request(http_method, url, **kwargs)
        except requests.ConnectionError as exc:
            last_exc = exc
            if attempt < attempts:
                log.warning("Telegram connection dropped (attempt %d/%d): %s", attempt, attempts, exc)
                time.sleep(attempt)
    assert last_exc is not None
    raise last_exc


@dataclass
class DownloadedMedia:
    kind: str  # "photo" or "video"
    filename: str
    content_type: str
    data: bytes


# --------------------------------------------------------------------------
# Database
# --------------------------------------------------------------------------

def db_connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS account_state (
               handle TEXT PRIMARY KEY,
               initialized INTEGER NOT NULL DEFAULT 0
           )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS seen_posts (
               handle TEXT NOT NULL,
               post_id TEXT NOT NULL,
               PRIMARY KEY (handle, post_id)
           )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS monitored_accounts (
               handle TEXT PRIMARY KEY,
               active INTEGER NOT NULL DEFAULT 1
           )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS user_ids (
               handle TEXT PRIMARY KEY,
               user_id TEXT NOT NULL
           )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS bot_settings (
               key TEXT PRIMARY KEY,
               value TEXT NOT NULL
           )"""
    )

    # Import .env defaults only once. Later changes made through Telegram stay
    # in SQLite and are not overwritten on restart.
    bootstrapped = conn.execute(
        "SELECT value FROM bot_settings WHERE key = 'bootstrapped'"
    ).fetchone()
    if not bootstrapped:
        conn.execute(
            "INSERT OR REPLACE INTO bot_settings(key, value) VALUES('check_interval', ?)",
            (str(max(60, INITIAL_CHECK_INTERVAL)),),
        )
        for handle in INITIAL_ACCOUNTS:
            conn.execute(
                "INSERT OR IGNORE INTO monitored_accounts(handle, active) VALUES(?, 1)",
                (handle,),
            )
        conn.execute(
            "INSERT OR REPLACE INTO bot_settings(key, value) VALUES('bootstrapped', '1')"
        )
    conn.commit()
    return conn


def get_monitoring_config() -> tuple[list[str], int]:
    with sqlite3.connect(DB_PATH, timeout=30) as conn:
        rows = conn.execute(
            "SELECT handle FROM monitored_accounts WHERE active = 1 ORDER BY handle COLLATE NOCASE"
        ).fetchall()
        interval_row = conn.execute(
            "SELECT value FROM bot_settings WHERE key = 'check_interval'"
        ).fetchone()
    handles = [row[0] for row in rows]
    interval = int(interval_row[0]) if interval_row else max(60, INITIAL_CHECK_INTERVAL)
    return handles, max(60, interval)


def add_account(handle: str) -> bool:
    with sqlite3.connect(DB_PATH, timeout=30) as conn:
        existing = conn.execute(
            "SELECT active FROM monitored_accounts WHERE handle = ? COLLATE NOCASE", (handle,)
        ).fetchone()
        conn.execute(
            "INSERT INTO monitored_accounts(handle, active) VALUES(?, 1) "
            "ON CONFLICT(handle) DO UPDATE SET active = 1",
            (handle,),
        )
        # A newly added (or re-added) account starts with a baseline, so old
        # posts are not dumped into Telegram.
        conn.execute(
            "INSERT INTO account_state(handle, initialized) VALUES(?, 0) "
            "ON CONFLICT(handle) DO UPDATE SET initialized = 0",
            (handle,),
        )
        conn.commit()
    return not existing or not bool(existing[0])


def remove_account(handle: str) -> bool:
    with sqlite3.connect(DB_PATH, timeout=30) as conn:
        row = conn.execute(
            "SELECT active FROM monitored_accounts WHERE handle = ? COLLATE NOCASE", (handle,)
        ).fetchone()
        if not row or not row[0]:
            return False
        conn.execute("UPDATE monitored_accounts SET active = 0 WHERE handle = ? COLLATE NOCASE", (handle,))
        conn.commit()
    return True


def set_check_interval(seconds: int) -> None:
    with sqlite3.connect(DB_PATH, timeout=30) as conn:
        conn.execute(
            "INSERT INTO bot_settings(key, value) VALUES('check_interval', ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (str(seconds),),
        )
        conn.commit()


def get_setting(key: str, default: str) -> str:
    with sqlite3.connect(DB_PATH, timeout=30) as conn:
        row = conn.execute("SELECT value FROM bot_settings WHERE key = ?", (key,)).fetchone()
    return row[0] if row else default


def set_setting(key: str, value: str) -> None:
    with sqlite3.connect(DB_PATH, timeout=30) as conn:
        conn.execute(
            "INSERT INTO bot_settings(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )
        conn.commit()


def get_translation_settings() -> tuple[bool, str]:
    enabled = get_setting("translate_enabled", "1") == "1"
    lang = get_setting("translate_lang", DEFAULT_TRANSLATE_LANG)
    return enabled, lang


def is_initialized(conn: sqlite3.Connection, handle: str) -> bool:
    row = conn.execute(
        "SELECT initialized FROM account_state WHERE handle = ?", (handle,)
    ).fetchone()
    return bool(row and row[0])


def set_initialized(conn: sqlite3.Connection, handle: str) -> None:
    conn.execute(
        "INSERT INTO account_state(handle, initialized) VALUES(?, 1) "
        "ON CONFLICT(handle) DO UPDATE SET initialized = 1",
        (handle,),
    )
    conn.commit()


def has_seen(conn: sqlite3.Connection, handle: str, post_id: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM seen_posts WHERE handle = ? AND post_id = ?",
        (handle, post_id),
    ).fetchone()
    return row is not None


def mark_seen(conn: sqlite3.Connection, handle: str, post_id: str) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO seen_posts(handle, post_id) VALUES(?, ?)",
        (handle, post_id),
    )
    conn.commit()


# --------------------------------------------------------------------------
# FxTwitter
# --------------------------------------------------------------------------

def parse_statuses(data: dict[str, Any]) -> list[dict[str, Any]]:
    out = []
    for item in data.get("results") or []:
        if item.get("type") == "status" and item.get("id"):
            out.append(item)
    return out


def get_cached_user_id(handle: str) -> str | None:
    with sqlite3.connect(DB_PATH, timeout=30) as conn:
        row = conn.execute("SELECT user_id FROM user_ids WHERE handle = ?", (handle,)).fetchone()
    return row[0] if row else None


def save_user_id(handle: str, user_id: str) -> None:
    with sqlite3.connect(DB_PATH, timeout=30) as conn:
        conn.execute(
            "INSERT INTO user_ids(handle, user_id) VALUES(?, ?) "
            "ON CONFLICT(handle) DO UPDATE SET user_id = excluded.user_id",
            (handle, user_id),
        )
        conn.commit()


def remember_user_id(handle: str, payload: dict[str, Any]) -> None:
    """Learn the numeric user id for free from any successful timeline response."""
    try:
        for post in parse_statuses(payload):
            author = post.get("author") or {}
            if str(author.get("screen_name", "")).lower() == handle.lower() and author.get("id"):
                user_id = str(author["id"])
                if user_id != get_cached_user_id(handle):
                    save_user_id(handle, user_id)
                return
    except sqlite3.Error as exc:
        log.warning("Could not cache user id for @%s: %s", handle, exc)


def resolve_user_id(handle: str) -> str | None:
    """Ask FxTwitter for the profile to get the numeric id (fallback only)."""
    url = f"{FX_BASE}/2/profile/{quote(handle, safe='')}"
    try:
        response = session.get(url, timeout=(15, 45))
        response.raise_for_status()
        payload = response.json()
    except (requests.RequestException, ValueError) as exc:
        log.warning("Could not resolve numeric id for @%s: %s", handle, exc)
        return None
    for key in ("user", "profile", "result"):
        obj = payload.get(key)
        if isinstance(obj, dict) and obj.get("id"):
            user_id = str(obj["id"])
            save_user_id(handle, user_id)
            return user_id
    log.warning("Profile response for @%s has no recognizable user id", handle)
    return None


def _request_timeline(path_handle: str, label: str, cursor: str | None, retries: int) -> dict[str, Any]:
    """One timeline request with retries. path_handle is 'name' or 'id:<number>'."""
    encoded_handle = quote(path_handle, safe=":")
    url = f"{FX_BASE}/2/profile/{encoded_handle}/statuses"
    params: dict[str, Any] = {"count": FETCH_COUNT}
    if cursor:
        params["cursor"] = cursor
    if WITH_REPLIES:
        params["with_replies"] = "1"

    retry_codes = {404, 429, 500, 502, 503, 504}
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            response = session.get(url, params=params, timeout=(15, 45))
            if response.status_code == 204:
                return {"code": 204, "results": []}
            # FxTwitter sometimes returns transient 404/5xx for busy accounts.
            if response.status_code in retry_codes and attempt < retries:
                log.warning(
                    "FxTwitter temporary %s for @%s via %s (attempt %d/%d)",
                    response.status_code,
                    label,
                    path_handle,
                    attempt,
                    retries,
                )
                time.sleep(FETCH_RETRY_DELAY * attempt)
                continue
            response.raise_for_status()
            payload = response.json()
            api_code = payload.get("code", response.status_code)
            if api_code != 200:
                if api_code in retry_codes and attempt < retries:
                    log.warning(
                        "FxTwitter api code=%s for @%s via %s (attempt %d/%d)",
                        api_code,
                        label,
                        path_handle,
                        attempt,
                        retries,
                    )
                    time.sleep(FETCH_RETRY_DELAY * attempt)
                    continue
                raise RuntimeError(f"FxTwitter returned code={api_code}: {payload}")
            return payload
        except (requests.RequestException, ValueError, RuntimeError) as exc:
            last_error = exc
            if attempt < retries:
                log.warning(
                    "FxTwitter request failed for @%s via %s (attempt %d/%d): %s",
                    label,
                    path_handle,
                    attempt,
                    retries,
                    exc,
                )
                time.sleep(FETCH_RETRY_DELAY * attempt)
                continue
            raise
    raise RuntimeError(f"FxTwitter failed for @{label} after {retries} attempts: {last_error}")


def fetch_page(handle: str, cursor: str | None = None) -> dict[str, Any]:
    """Fetch a timeline page by username; if that fails, retry by numeric user id."""
    try:
        payload = _request_timeline(handle, handle, cursor, FETCH_RETRIES)
    except (requests.RequestException, ValueError, RuntimeError) as primary_exc:
        user_id = get_cached_user_id(handle) or resolve_user_id(handle)
        if not user_id:
            raise
        log.warning("@%s: request by name failed (%s); trying id:%s", handle, primary_exc, user_id)
        try:
            payload = _request_timeline(f"id:{user_id}", handle, cursor, 2)
        except (requests.RequestException, ValueError, RuntimeError) as fallback_exc:
            log.warning("@%s: fallback by id also failed: %s", handle, fallback_exc)
            raise primary_exc
        log.info("@%s: timeline loaded via id:%s fallback", handle, user_id)
    remember_user_id(handle, payload)
    return payload


def get_new_posts(conn: sqlite3.Connection, handle: str) -> list[dict[str, Any]]:
    # On first launch, take a baseline and do not dump old posts into Telegram.
    if not is_initialized(conn, handle):
        first_page = fetch_page(handle)
        baseline = parse_statuses(first_page)
        for post in baseline:
            mark_seen(conn, handle, str(post["id"]))
        set_initialized(conn, handle)
        log.info("@%s: first run — saved %d recent posts as baseline; no old posts sent", handle, len(baseline))
        return []

    found: list[dict[str, Any]] = []
    cursor = None
    for _page_number in range(MAX_PAGES_PER_CHECK):
        payload = fetch_page(handle, cursor)
        posts = parse_statuses(payload)
        if not posts:
            break

        found_known_post = False
        for post in posts:
            post_id = str(post["id"])
            if has_seen(conn, handle, post_id):
                found_known_post = True
            else:
                found.append(post)

        # Timelines are newest-first. Once a previously processed ID appears,
        # older pages are normally outside the new-post window.
        if found_known_post:
            break

        cursor_obj = payload.get("cursor") or {}
        next_cursor = cursor_obj.get("bottom")
        if not next_cursor or next_cursor == cursor:
            break
        cursor = next_cursor

    # De-duplicate in case the upstream timeline repeats an item across pages.
    unique: dict[str, dict[str, Any]] = {}
    for post in found:
        unique[str(post["id"])] = post
    # Send oldest first so a burst of posts arrives in the correct order.
    return sorted(unique.values(), key=lambda p: float(p.get("created_timestamp") or 0))


def choose_video_urls(video: dict[str, Any]) -> list[str]:
    formats = video.get("formats") or []
    mp4_formats = [f for f in formats if f.get("container") == "mp4" and f.get("url")]
    mp4_formats.sort(
        key=lambda f: (
            1 if f.get("codec") == "h264" else 0,
            int(f.get("bitrate") or 0),
        ),
        reverse=True,
    )
    urls = [str(f["url"]) for f in mp4_formats]
    direct_url = video.get("url")
    if direct_url and direct_url not in urls and ".m3u8" not in str(direct_url).lower():
        urls.append(str(direct_url))
    return urls


def extract_media_descriptors(status: dict[str, Any]) -> list[tuple[str, str, list[str]]]:
    """Return ordered (kind, preferred_url, fallback_urls) media descriptors."""
    media = status.get("media") or {}
    descriptors: list[tuple[str, str, list[str]]] = []

    # "all" preserves the order of attachments in the original post.
    all_items = media.get("all") or []
    if all_items:
        for item in all_items:
            item_type = str(item.get("type") or "").lower()
            if item_type == "photo":
                url = item.get("url")
                if url:
                    descriptors.append(("photo", str(url), [str(url)]))
            elif item_type in {"video", "gif"}:
                urls = choose_video_urls(item)
                if urls:
                    descriptors.append(("video", urls[0], urls))
        return descriptors

    # Fallback for older or partial API responses.
    for photo in media.get("photos") or []:
        url = photo.get("url")
        if url:
            descriptors.append(("photo", str(url), [str(url)]))
    for video in media.get("videos") or []:
        urls = choose_video_urls(video)
        if urls:
            descriptors.append(("video", urls[0], urls))
    return descriptors


def infer_photo_extension(url: str, content_type: str) -> tuple[str, str]:
    content_type = (content_type or "").split(";", 1)[0].strip().lower()
    if content_type == "image/png":
        return ".png", content_type
    if content_type == "image/webp":
        return ".webp", content_type
    if content_type == "image/gif":
        return ".gif", content_type
    if content_type in {"image/jpeg", "image/jpg"}:
        return ".jpg", "image/jpeg"

    path = urlparse(url).path.lower()
    if path.endswith(".png"):
        return ".png", "image/png"
    if path.endswith(".webp"):
        return ".webp", "image/webp"
    if path.endswith(".gif"):
        return ".gif", "image/gif"
    return ".jpg", "image/jpeg"


def download_media(kind: str, urls: list[str], index: int) -> DownloadedMedia | None:
    max_bytes = MAX_PHOTO_BYTES if kind == "photo" else MAX_VIDEO_BYTES
    for url in urls:
        try:
            with session.get(url, stream=True, timeout=(15, 90)) as response:
                response.raise_for_status()
                content_length = response.headers.get("Content-Length")
                if content_length and int(content_length) > max_bytes:
                    log.warning("Skipping %s: file is larger than upload limit", url)
                    continue

                buffer = BytesIO()
                total = 0
                for chunk in response.iter_content(chunk_size=1024 * 256):
                    if not chunk:
                        continue
                    total += len(chunk)
                    if total > max_bytes:
                        log.warning("Skipping %s: downloaded file is larger than upload limit", url)
                        buffer.close()
                        break
                    buffer.write(chunk)
                else:
                    data = buffer.getvalue()
                    content_type = response.headers.get("Content-Type", "").split(";", 1)[0].lower()
                    if kind == "photo":
                        extension, content_type = infer_photo_extension(url, content_type)
                    else:
                        extension, content_type = ".mp4", "video/mp4"
                    return DownloadedMedia(
                        kind=kind,
                        filename=f"media_{index}{extension}",
                        content_type=content_type,
                        data=data,
                    )
        except requests.RequestException as exc:
            log.warning("Could not download media (%s): %s", url, exc)
        except (ValueError, TypeError) as exc:
            log.warning("Invalid media response (%s): %s", url, exc)
    return None


# --------------------------------------------------------------------------
# Telegram
# --------------------------------------------------------------------------

def telegram_call(method: str, data: dict[str, Any], files: dict[str, Any] | None = None) -> Any:
    url = f"{TG_BASE}/{method}"
    if files is None:
        # Text-only Bot API requests go out as JSON, which is always UTF-8.
        response = tg_request("POST", url, json=data, timeout=(20, 120))
    else:
        # For multipart requests, encode all textual fields as UTF-8 bytes.
        # Binary uploads remain unchanged.
        multipart: dict[str, Any] = {
            key: (None, str(value).encode("utf-8")) for key, value in data.items()
        }
        multipart.update(files)
        response = tg_request("POST", url, files=multipart, timeout=(20, 120))
    response.raise_for_status()
    payload = response.json()
    if not payload.get("ok"):
        raise RuntimeError(f"Telegram {method} failed: {payload}")
    return payload.get("result")


def clean_news_text(status: dict[str, Any]) -> str:
    """Return only the news text, without author labels, source credits or X links."""
    text = str(status.get("text") or "").strip()
    # Remove standalone source/credit lines and common parenthesized credits.
    text = re.sub(
        r"(?im)^\s*[\[(]?\s*(?:source|via|credit)\s*:\s*.*?[\)\]]?\s*$",
        "",
        text,
    )
    text = re.sub(r"(?i)\s*[\[(]\s*(?:source|via|credit)\s*:\s*[^)\]]*[)\]]", "", text)
    # Remove X/Twitter post links if they were included in the post text.
    text = re.sub(r"https?://(?:www\.)?(?:x\.com|twitter\.com)/\S+", "", text, flags=re.IGNORECASE)
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


# --------------------------------------------------------------------------
# Translation
# --------------------------------------------------------------------------

def _chunk_text(text: str, limit: int = TRANSLATE_CHUNK_LIMIT) -> list[str]:
    """Split text on line boundaries into chunks of at most `limit` characters."""
    chunks: list[str] = []
    current = ""
    for line in text.split("\n"):
        while len(line) > limit:
            cut = line.rfind(" ", 0, limit)
            cut = cut if cut > 0 else limit
            piece, line = line[:cut], line[cut:].lstrip()
            if current:
                chunks.append(current)
                current = ""
            chunks.append(piece)
        candidate = f"{current}\n{line}" if current else line
        if len(candidate) > limit and current:
            chunks.append(current)
            current = line
        else:
            current = candidate
    if current:
        chunks.append(current)
    return chunks


def _deepl_target(lang: str) -> str:
    base = lang.split("-")[0].lower()
    return {"en": "EN-US", "pt": "PT-BR"}.get(base, base.upper())


def _translate_deepl(text: str, target: str) -> tuple[str, str | None]:
    host = "api-free.deepl.com" if DEEPL_API_KEY.endswith(":fx") else "api.deepl.com"
    response = requests.post(
        f"https://{host}/v2/translate",
        headers={"Authorization": f"DeepL-Auth-Key {DEEPL_API_KEY}"},
        json={"text": [text], "target_lang": _deepl_target(target)},
        timeout=(10, 30),
    )
    response.raise_for_status()
    item = response.json()["translations"][0]
    detected = str(item.get("detected_source_language") or "").lower() or None
    return item["text"], detected


def _translate_google(text: str, target: str) -> tuple[str, str | None]:
    response = requests.post(
        GOOGLE_TRANSLATE_URL,
        params={"client": "gtx", "sl": "auto", "tl": target, "dt": "t"},
        data={"q": text},
        timeout=(10, 30),
    )
    response.raise_for_status()
    data = response.json()
    translated = "".join(seg[0] for seg in data[0] if seg and seg[0])
    detected = data[2].lower() if len(data) > 2 and isinstance(data[2], str) else None
    return translated, detected


def translate_text(text: str, target: str) -> tuple[str | None, str]:
    """Translate text. Returns (translation, note).

    translation is None when nothing should be replaced; note is the provider name
    on success, "same_language" if the text is already in the target language,
    or "failed" if every provider failed.
    """
    if not text.strip():
        return None, "same_language"
    providers = []
    if DEEPL_API_KEY:
        providers.append(("DeepL", _translate_deepl))
    providers.append(("Google", _translate_google))

    target_base = target.split("-")[0].lower()
    for name, func in providers:
        try:
            parts: list[str] = []
            for index, chunk in enumerate(_chunk_text(text)):
                if not chunk.strip():
                    parts.append(chunk)
                    continue
                translated, detected = func(chunk, target)
                if index == 0 and detected and detected.split("-")[0] == target_base:
                    return None, "same_language"
                parts.append(translated)
            result = "\n".join(parts).strip()
            if result:
                return result, name
        except Exception as exc:
            log.warning("%s translation failed: %s", name, exc)
    return None, "failed"


def maybe_translate(text: str) -> str:
    """Translate if enabled; on any problem return the original text."""
    if not text:
        return text
    try:
        enabled, lang = get_translation_settings()
        if not enabled:
            return text
        translated, _note = translate_text(text, lang)
        return translated or text
    except Exception:
        log.exception("Translation step failed; sending original text")
        return text


def send_text(text: str) -> None:
    if len(text) > 4000:
        text = text[:3980].rstrip() + "…"
    telegram_call("sendMessage", {"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True})


def send_one_media(media: DownloadedMedia, caption: str) -> None:
    method = "sendPhoto" if media.kind == "photo" else "sendVideo"
    field = "photo" if media.kind == "photo" else "video"
    files = {field: (media.filename, media.data, media.content_type)}
    data: dict[str, Any] = {"chat_id": CHAT_ID, "caption": caption}
    if media.kind == "video":
        data["supports_streaming"] = "true"
    telegram_call(method, data, files)


def send_media_group(media_items: list[DownloadedMedia], caption: str) -> None:
    # Telegram albums accept 2–10 items. X posts normally have fewer than 10.
    for start in range(0, len(media_items), 10):
        chunk = media_items[start : start + 10]
        if len(chunk) == 1:
            chunk_caption = caption if start == 0 else ""
            send_one_media(chunk[0], chunk_caption)
            continue

        description = []
        files = {}
        for idx, item in enumerate(chunk):
            attach_name = f"file{idx}"
            entry: dict[str, Any] = {
                "type": item.kind,
                "media": f"attach://{attach_name}",
            }
            if idx == 0 and start == 0 and caption:
                entry["caption"] = caption
            if item.kind == "video":
                entry["supports_streaming"] = True
            description.append(entry)
            files[attach_name] = (item.filename, item.data, item.content_type)

        telegram_call(
            "sendMediaGroup",
            {"chat_id": CHAT_ID, "media": json.dumps(description, ensure_ascii=False)},
            files,
        )


def forward_post(status: dict[str, Any], handle: str) -> None:
    # Deliberately do not include the X account name or permalink in Telegram.
    caption = maybe_translate(clean_news_text(status))
    descriptors = extract_media_descriptors(status)
    downloaded: list[DownloadedMedia] = []

    for index, (kind, _preferred, urls) in enumerate(descriptors):
        item = download_media(kind, urls, index)
        if item:
            downloaded.append(item)

    if not downloaded:
        if caption:
            send_text(caption)
        else:
            log.info("Post %s from @%s has no text or downloadable media; skipped", status.get("id"), handle)
        return

    # Telegram media captions are limited to 1024 characters. Preserve longer
    # news text by sending it as a separate message before the media.
    media_caption = caption
    if len(media_caption) > 1000:
        send_text(media_caption)
        media_caption = ""

    try:
        if len(downloaded) == 1:
            send_one_media(downloaded[0], media_caption)
        else:
            send_media_group(downloaded, media_caption)
    except Exception as exc:
        # If Telegram rejects the media, still send the cleaned news text only
        # (unless it was already sent above as a separate message).
        log.exception("Media upload failed for X post %s: %s", status.get("id"), exc)
        if caption and media_caption:
            send_text(caption)


def send_admin_message(text: str) -> None:
    send_text(text)


# --------------------------------------------------------------------------
# Bot commands
# --------------------------------------------------------------------------

def parse_interval_argument(value: str) -> int:
    """Parse /interval value. A bare number means minutes; suffixes s/m/h work too."""
    match = re.fullmatch(r"\s*(\d+)\s*(s|sec|m|min|h|hour|hours)?\s*", value.lower())
    if not match:
        raise ValueError("Укажи интервал числом минут, например /interval 15")
    amount = int(match.group(1))
    unit = match.group(2) or "m"
    multiplier = 1 if unit in {"s", "sec"} else 60 if unit in {"m", "min"} else 3600
    seconds = amount * multiplier
    if seconds < 60:
        raise ValueError("Минимальный интервал — 1 минута")
    if seconds > 86400:
        raise ValueError("Максимальный интервал — 24 часа")
    return seconds


def _extract_handle(argument: str) -> str:
    return argument.strip().lstrip("@").split()[0].lower() if argument.strip() else ""


def handle_bot_command(message: dict[str, Any]) -> None:
    chat = message.get("chat") or {}
    incoming_chat_id = str(chat.get("id", ""))
    # Only the configured destination/admin chat can control this monitor.
    if incoming_chat_id != CHAT_ID:
        log.warning("Ignoring bot command from unauthorized chat %s", incoming_chat_id)
        return

    raw_text = str(message.get("text") or "").strip()
    if not raw_text.startswith("/"):
        return
    parts = raw_text.split(maxsplit=1)
    command = parts[0].split("@", 1)[0].lower()
    argument = parts[1].strip() if len(parts) > 1 else ""

    if command in {"/start", "/help"}:
        send_admin_message(
            "Команды управления X-мониторингом:\n\n"
            "/add USERNAME — добавить аккаунт X\n"
            "/remove USERNAME — убрать аккаунт\n"
            "/list — показать аккаунты\n"
            "/interval 15 — проверять каждые 15 минут\n"
            "/interval 30m или /interval 1h — другие интервалы\n"
            "/translate on / off — включить или выключить перевод\n"
            "/translate lang ru — язык перевода (ru, uk, en, de ...)\n"
            "/translate test TEXT — проверить перевод\n"
            "/translate — состояние перевода\n"
            "/status — состояние мониторинга\n"
            "/help — эта справка\n\n"
            "Новые аккаунты сначала сохраняют последние публикации как исходную историю; "
            "старые посты не пересылаются."
        )
        return

    if command == "/add":
        handle = _extract_handle(argument)
        if not re.fullmatch(r"[A-Za-z0-9_]{1,15}", handle):
            send_admin_message("Формат: /add USERNAME\nНапример: /add PopCrave")
            return
        if add_account(handle):
            send_admin_message(
                f"✅ Добавлен аккаунт @{handle}. При следующей проверке сохраню его текущие посты "
                "как исходную историю; старые новости отправляться не будут."
            )
        else:
            send_admin_message(f"ℹ️ @{handle} уже был в списке. Мониторинг включён.")
        return

    if command == "/remove":
        handle = _extract_handle(argument)
        if not re.fullmatch(r"[A-Za-z0-9_]{1,15}", handle):
            send_admin_message("Формат: /remove USERNAME\nНапример: /remove PopCrave")
            return
        if remove_account(handle):
            send_admin_message(f"🗑 @{handle} удалён из активного мониторинга.")
        else:
            send_admin_message(f"Аккаунт @{handle} не найден в активном списке.")
        return

    if command == "/list":
        accounts, interval = get_monitoring_config()
        if not accounts:
            send_admin_message(
                f"Список аккаунтов пуст.\nИнтервал: {interval // 60} мин.\n"
                "Добавь аккаунт командой /add USERNAME"
            )
        else:
            lines = [f"• @{name}" for name in accounts]
            send_admin_message(
                "📡 Активные аккаунты:\n"
                + "\n".join(lines)
                + f"\n\nВсего: {len(accounts)}\nИнтервал: {interval // 60} мин."
            )
        return

    if command == "/interval":
        try:
            seconds = parse_interval_argument(argument)
        except ValueError as exc:
            send_admin_message(f"❌ {exc}\nПример: /interval 15")
            return
        set_check_interval(seconds)
        if seconds % 3600 == 0:
            display = f"{seconds // 3600} ч."
        elif seconds % 60 == 0:
            display = f"{seconds // 60} мин."
        else:
            display = f"{seconds} сек."
        send_admin_message(f"✅ Интервал проверки изменён: {display}. Настройка сохранена и переживёт перезапуск.")
        return

    if command in {"/translate", "/tr"}:
        sub_parts = argument.split(maxsplit=1)
        sub = sub_parts[0].lower() if sub_parts else ""
        rest = sub_parts[1].strip() if len(sub_parts) > 1 else ""
        enabled, lang = get_translation_settings()
        provider = "DeepL (запасной — Google)" if DEEPL_API_KEY else "Google Translate"

        if sub in {"on", "1", "вкл"}:
            set_setting("translate_enabled", "1")
            send_admin_message(f"✅ Перевод включён. Язык: {lang}. Сервис: {provider}.")
        elif sub in {"off", "0", "выкл"}:
            set_setting("translate_enabled", "0")
            send_admin_message("⏸ Перевод выключен. Новости приходят на языке оригинала.")
        elif sub == "lang":
            code = rest.lower().replace("_", "-")
            if not re.fullmatch(r"[a-z]{2,3}(-[a-z]{2,4})?", code):
                send_admin_message("Формат: /translate lang ru\nПримеры: ru, uk, en, de, es, zh-CN")
                return
            if "-" in code:
                base, region = code.split("-", 1)
                code = f"{base}-{region.upper()}"
            set_setting("translate_lang", code)
            send_admin_message(f"✅ Язык перевода: {code}.")
        elif sub == "test":
            if not rest:
                send_admin_message("Формат: /translate test TEXT\nНапример: /translate test Hello, world")
                return
            translated, note = translate_text(rest, lang)
            if translated:
                send_admin_message(f"🌐 Тест перевода ({note}, → {lang}):\n\n{translated}")
            elif note == "same_language":
                send_admin_message(f"ℹ️ Текст уже на языке перевода ({lang}) — переводить нечего.")
            else:
                send_admin_message("❌ Не удалось перевести: сервисы не ответили. Подробности в логах.")
        elif sub in {"", "status"}:
            state = "включён" if enabled else "выключен"
            send_admin_message(
                f"🌐 Перевод: {state}\nЯзык: {lang}\nСервис: {provider}\n\n"
                "/translate on / off — вкл/выкл\n/translate lang ru — сменить язык"
            )
        else:
            send_admin_message("Неизвестная подкоманда. Используй: /translate on, off, lang ru, test TEXT")
        return

    if command == "/status":
        accounts, interval = get_monitoring_config()
        enabled, lang = get_translation_settings()
        translation = f"включён ({lang})" if enabled else "выключен"
        send_admin_message(
            "🟢 Мониторинг запущен.\n"
            f"Аккаунтов: {len(accounts)}\n"
            f"Интервал: {interval // 60} мин.\n"
            f"Перевод: {translation}\n"
            "Формат уведомлений: только текст новости и медиа, без имени X-аккаунта и ссылки на пост."
        )
        return

    send_admin_message("Неизвестная команда. Напиши /help для списка команд.")


def bot_updates_loop() -> None:
    """Long-poll Telegram for management commands."""
    offset: int | None = None
    url = f"{TG_BASE}/getUpdates"
    log.info("Telegram command listener started")
    while True:
        try:
            params: dict[str, Any] = {"timeout": 20, "allowed_updates": json.dumps(["message"])}
            if offset is not None:
                params["offset"] = offset
            response = tg_request("GET", url, params=params, timeout=(10, 30))
            response.raise_for_status()
            payload = response.json()
            if not payload.get("ok"):
                raise RuntimeError(f"Telegram getUpdates failed: {payload}")
            for update in payload.get("result") or []:
                offset = int(update.get("update_id", 0)) + 1
                message = update.get("message")
                if message:
                    try:
                        handle_bot_command(message)
                    except Exception:
                        log.exception("Could not process Telegram command")
        except requests.RequestException as exc:
            log.warning("Telegram polling network error: %s; retrying in 5 seconds", exc)
            time.sleep(5)
        except Exception:
            log.exception("Telegram command polling failed; retrying in 5 seconds")
            time.sleep(5)


# --------------------------------------------------------------------------
# Monitor loop
# --------------------------------------------------------------------------

def monitor_loop() -> None:
    conn = db_connect()
    log.info("X monitor worker started")
    if SEND_STARTUP_MESSAGE:
        try:
            accounts, interval = get_monitoring_config()
            send_text(
                "✅ X-мониторинг запущен.\n"
                f"Аккаунтов: {len(accounts)}\n"
                f"Интервал: {interval // 60} мин.\n\n"
                "Управление: /help"
            )
        except Exception as exc:
            log.warning("Could not send startup message: %s", exc)

    # Consecutive failed cycles per account, to avoid log/chat spam.
    failures: dict[str, int] = {}

    while True:
        cycle_started = time.time()
        try:
            accounts, interval = get_monitoring_config()
        except Exception:
            log.exception("Could not read monitoring settings")
            accounts, interval = [], INITIAL_CHECK_INTERVAL

        for handle in accounts:
            try:
                new_posts = get_new_posts(conn, handle)
                if failures.pop(handle, 0) >= FAILURE_ALERT_THRESHOLD:
                    try:
                        send_admin_message(f"✅ @{handle}: доступ к FxTwitter восстановлен.")
                    except Exception:
                        log.warning("Could not send recovery message for @%s", handle)
                if new_posts:
                    log.info("@%s: found %d new post(s)", handle, len(new_posts))
                for post in new_posts:
                    post_id = str(post["id"])
                    try:
                        forward_post(post, handle)
                        mark_seen(conn, handle, post_id)
                        log.info("Forwarded post %s from @%s", post_id, handle)
                    except Exception:
                        # Do not mark as seen: the next cycle can retry it.
                        log.exception("Failed to forward post %s from @%s", post_id, handle)
            except requests.HTTPError as exc:
                # API-side errors (404/5xx): one short line instead of a traceback.
                count = failures.get(handle, 0) + 1
                failures[handle] = count
                log_fn = log.error if count >= FAILURE_ALERT_THRESHOLD else log.warning
                log_fn("Could not check @%s (%d in a row): %s", handle, count, exc)
                if count == FAILURE_ALERT_THRESHOLD:
                    try:
                        send_admin_message(
                            f"⚠️ @{handle}: FxTwitter не отвечает уже {count} проверок подряд "
                            f"(последняя ошибка: {exc.response.status_code if exc.response is not None else '?'}). "
                            "Бот продолжит пробовать."
                        )
                    except Exception:
                        log.warning("Could not send failure alert for @%s", handle)
            except Exception:
                failures[handle] = failures.get(handle, 0) + 1
                log.exception("Could not check @%s", handle)
            time.sleep(ACCOUNT_DELAY)

        # Check settings every 5 seconds so /interval changes take effect
        # promptly rather than waiting for the old full interval.
        while True:
            try:
                current_accounts, current_interval = get_monitoring_config()
            except Exception:
                current_accounts, current_interval = accounts, interval
            # Apply additions/removals promptly instead of waiting for the old
            # polling interval to expire.
            if current_accounts != accounts:
                break
            remaining = current_interval - (time.time() - cycle_started)
            if remaining <= 0:
                break
            time.sleep(min(5, remaining))


def main() -> None:
    log.info("FxTwitter Telegram Monitor v%s starting", APP_VERSION)
    if not BOT_TOKEN or not CHAT_ID:
        raise SystemExit("Заполни BOT_TOKEN и CHAT_ID в переменных окружения Bothost.")
    if INITIAL_CHECK_INTERVAL < 60:
        log.warning("Initial interval is below 60 seconds; using a minimum of 60 seconds.")

    # Create/migrate persistent SQLite settings before either worker starts.
    conn = db_connect()
    conn.close()
    monitor_thread = threading.Thread(target=monitor_loop, name="x-monitor", daemon=True)
    monitor_thread.start()
    bot_updates_loop()


if __name__ == "__main__":
    main()



