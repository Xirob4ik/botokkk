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


APP_VERSION = "2.3-groq"
BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("CHAT_ID", "").strip()
GROQ_API_KEY = os.getenv("GROQ_API_KEY", "").strip()
GROQ_MODEL = os.getenv("GROQ_MODEL", "openai/gpt-oss-120b").strip()
GROQ_MAX_COMPLETION_TOKENS = int(os.getenv("GROQ_MAX_COMPLETION_TOKENS", "220"))
INITIAL_ACCOUNTS = [x.strip().lstrip("@").lower() for x in os.getenv("ACCOUNTS", "").split(",") if x.strip()]
INITIAL_CHECK_INTERVAL = int(os.getenv("CHECK_INTERVAL", "900"))  # 15 minutes by default
FETCH_COUNT = 100  # FxTwitter API v2 maximum page size
MAX_PAGES_PER_CHECK = 5
WITH_REPLIES = os.getenv("WITH_REPLIES", "false").lower() in {"1", "true", "yes", "on"}
SEND_STARTUP_MESSAGE = os.getenv("SEND_STARTUP_MESSAGE", "true").lower() in {"1", "true", "yes", "on"}
DB_PATH = BASE_DIR / "fxtwitter_monitor.sqlite3"
FETCH_RETRIES = 3
FETCH_RETRY_DELAY = 2.0

# Telegram Bot API cloud upload limits are 50 MB for video/other files and
# 10 MB for photos. Keep a little margin below those limits.
MAX_VIDEO_BYTES = 49_000_000
MAX_PHOTO_BYTES = 9_000_000

FX_BASE = "https://api.fxtwitter.com"
TG_BASE = f"https://api.telegram.org/bot{BOT_TOKEN}"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("x-monitor")

session = requests.Session()
session.headers.update(
    {
        "User-Agent": "Mozilla/5.0 (compatible; PersonalXMonitor/1.0)",
        "Accept": "application/json",
    }
)


@dataclass
class DownloadedMedia:
    kind: str  # "photo" or "video"
    filename: str
    content_type: str
    data: bytes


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


def parse_statuses(data: dict[str, Any]) -> list[dict[str, Any]]:
    out = []
    for item in data.get("results") or []:
        if item.get("type") == "status" and item.get("id"):
            out.append(item)
    return out


def fetch_page(handle: str, cursor: str | None = None) -> dict[str, Any]:
    encoded_handle = quote(handle, safe="")
    url = f"{FX_BASE}/2/profile/{encoded_handle}/statuses"
    params: dict[str, Any] = {"count": FETCH_COUNT}
    if cursor:
        params["cursor"] = cursor
    if WITH_REPLIES:
        params["with_replies"] = "1"

    last_error: Exception | None = None
    for attempt in range(1, FETCH_RETRIES + 1):
        try:
            response = session.get(url, params=params, timeout=(15, 45))
            if response.status_code == 204:
                return {"code": 204, "results": []}
            # FxTwitter sometimes returns transient 404/500 for busy accounts.
            if response.status_code in {404, 429, 500, 502, 503, 504} and attempt < FETCH_RETRIES:
                log.warning(
                    "FxTwitter temporary %s for @%s (attempt %d/%d)",
                    response.status_code,
                    handle,
                    attempt,
                    FETCH_RETRIES,
                )
                time.sleep(FETCH_RETRY_DELAY * attempt)
                continue
            response.raise_for_status()
            payload = response.json()
            api_code = payload.get("code", response.status_code)
            if api_code != 200:
                if api_code in {404, 429, 500, 502, 503, 504} and attempt < FETCH_RETRIES:
                    log.warning(
                        "FxTwitter api code=%s for @%s (attempt %d/%d)",
                        api_code,
                        handle,
                        attempt,
                        FETCH_RETRIES,
                    )
                    time.sleep(FETCH_RETRY_DELAY * attempt)
                    continue
                raise RuntimeError(f"FxTwitter returned code={api_code}: {payload}")
            return payload
        except (requests.RequestException, ValueError, RuntimeError) as exc:
            last_error = exc
            if attempt < FETCH_RETRIES:
                log.warning(
                    "FxTwitter request failed for @%s (attempt %d/%d): %s",
                    handle,
                    attempt,
                    FETCH_RETRIES,
                    exc,
                )
                time.sleep(FETCH_RETRY_DELAY * attempt)
                continue
            raise
    raise RuntimeError(f"FxTwitter failed for @{handle} after {FETCH_RETRIES} attempts: {last_error}")


def get_new_posts(conn: sqlite3.Connection, handle: str) -> list[dict[str, Any]]:
    # On first launch, take a baseline and do not dump old posts into Telegram.
    if not is_initialized(conn, handle):
        first_page = fetch_page(handle)
        baseline = parse_statuses(first_page)
        for post in baseline:
            mark_seen(conn, handle, str(post["id"]))
        set_initialized(conn, handle)
        log.info("@%s: first run â saved %d recent posts as baseline; no old posts sent", handle, len(baseline))
        return []

    found: list[dict[str, Any]] = []
    cursor = None
    for page_number in range(MAX_PAGES_PER_CHECK):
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

    # Send oldest first so a burst of posts arrives in the correct order.
    found.sort(key=lambda p: float(p.get("created_timestamp") or 0))
    # De-duplicate in case the upstream timeline repeats an item across pages.
    unique: dict[str, dict[str, Any]] = {}
    for post in found:
        unique[str(post["id"])] = post
    return list(unique.values())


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


def _mojibake_score(value: str) -> int:
    """Return a penalty score for common UTF-8/legacy-encoding corruption."""
    text = str(value)
    markers = {
        "Ã": 5,
        "Ã": 4,
        "Ã": 5,
        "Ã": 5,
        "Ã¢": 4,
        "Ã°": 4,
        "Ã¯Â¿Â½": 10,
        "ï¿½": 12,
    }
    score = sum(text.count(marker) * weight for marker, weight in markers.items())

    # C1 control characters commonly appear when UTF-8 bytes were decoded as
    # Latin-1/Windows-1252 (for example: "ÃÂ¢Ã\\x8b").
    score += sum(4 for char in text if 0x80 <= ord(char) <= 0x9F)
    return score


def repair_mojibake(value: str) -> str:
    """Repair one or several layers of UTF-8 text decoded with legacy encodings.

    Supports the usual "ÃÂ°ÃÂº..." corruption, a second/third encoding layer
    such as "Ã\x90ÃÂ°...", and damaged emoji sequences such as "Ã°\x9f...".
    Properly encoded Russian and emoji are returned unchanged.
    """
    original = str(value)
    if not original:
        return original

    best_text = original
    best_score = _mojibake_score(original)
    if best_score == 0:
        return original

    # Explore several conversion layers. A small breadth-first search is more
    # reliable than a single greedy pass when the first conversion changes the
    # marker pattern but does not yet fully restore the text.
    frontier = [original]
    visited = {original}
    max_depth = 4

    for _depth in range(max_depth):
        next_frontier: list[str] = []
        for current in frontier:
            current_score = _mojibake_score(current)
            for legacy_encoding in ("latin-1", "cp1252"):
                try:
                    candidate = current.encode(legacy_encoding).decode("utf-8")
                except (UnicodeEncodeError, UnicodeDecodeError):
                    continue

                if candidate in visited or candidate == current:
                    continue
                visited.add(candidate)
                candidate_score = _mojibake_score(candidate)

                # Keep only paths that are no worse than the previous layer;
                # this avoids wandering into arbitrary re-encodings.
                if candidate_score <= current_score:
                    next_frontier.append(candidate)

                if candidate_score < best_score:
                    best_text = candidate
                    best_score = candidate_score

        if not next_frontier or best_score == 0:
            break
        frontier = next_frontier

    return best_text


def telegram_call(method: str, data: dict[str, Any], files: dict[str, Any] | None = None) -> Any:
    url = f"{TG_BASE}/{method}"
    if files is None:
        # Send text-only Bot API requests as JSON. This makes UTF-8 handling
        # explicit and avoids form-encoding issues in some hosting proxies.
        response = requests.post(url, json=data, timeout=(20, 120))
    else:
        # For multipart requests, encode all textual fields as UTF-8 bytes.
        # Binary uploads remain unchanged.
        multipart: dict[str, Any] = {
            key: (None, str(value).encode("utf-8")) for key, value in data.items()
        }
        multipart.update(files)
        response = requests.post(url, files=multipart, timeout=(20, 120))
    response.raise_for_status()
    payload = response.json()
    if not payload.get("ok"):
        raise RuntimeError(f"Telegram {method} failed: {payload}")
    return payload.get("result")


def clean_news_text(status: dict[str, Any]) -> str:
    """Return only the news text, without author labels, source credits or X links."""
    text = repair_mojibake(str(status.get("text") or "")).strip()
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


def groq_rewrite_news(raw_text: str) -> str:
    """Translate and lightly rewrite a post as a concise Russian news item.

    If Groq is not configured or its API is unavailable, the original cleaned
    post is returned so a temporary AI outage never stops the X monitor.
    """
    original = repair_mojibake(str(raw_text or "")).strip()
    if not original or not GROQ_API_KEY:
        return original

    url = "https://api.groq.com/openai/v1/chat/completions"
    headers = {
        "Authorization": f"Bearer {GROQ_API_KEY}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": GROQ_MODEL,
        "messages": [
            {
                "role": "system",
                "content": (
                    "Ð¢Ñ ÑÐµÐ´Ð°ÐºÑÐ¾Ñ ÑÑÑÑÐºÐ¾ÑÐ·ÑÑÐ½Ð¾Ð³Ð¾ Ð½Ð¾Ð²Ð¾ÑÑÐ½Ð¾Ð³Ð¾ Telegram-ÐºÐ°Ð½Ð°Ð»Ð° Ð¾ Ð¿Ð¾Ð¿-ÐºÑÐ»ÑÑÑÑÐµ, "
                    "Ð¼ÑÐ·ÑÐºÐµ Ð¸ Ð·Ð½Ð°Ð¼ÐµÐ½Ð¸ÑÐ¾ÑÑÑÑ. ÐÑÐµÐ¾Ð±ÑÐ°Ð·ÑÐ¹ ÑÐµÐºÑÑ Ð¿Ð¾ÑÑÐ° Ð² ÐºÐ¾ÑÐ¾ÑÐºÑÑ, ÑÑÐ½ÑÑ Ð¸ "
                    "ÐµÑÑÐµÑÑÐ²ÐµÐ½Ð½ÑÑ Ð½Ð¾Ð²Ð¾ÑÑÐ½ÑÑ Ð·Ð°Ð¼ÐµÑÐºÑ Ð½Ð° ÑÑÑÑÐºÐ¾Ð¼ ÑÐ·ÑÐºÐµ. ÐÑÐ»Ð¸ Ð¾ÑÐ¸Ð³Ð¸Ð½Ð°Ð» Ð½Ð° "
                    "Ð°Ð½Ð³Ð»Ð¸Ð¹ÑÐºÐ¾Ð¼ Ð¸Ð»Ð¸ Ð´ÑÑÐ³Ð¾Ð¼ ÑÐ·ÑÐºÐµ â Ð¿ÐµÑÐµÐ²ÐµÐ´Ð¸ ÐµÐ³Ð¾. ÐÑÐ»Ð¸ ÑÐ¶Ðµ Ð½Ð° ÑÑÑÑÐºÐ¾Ð¼ â "
                    "Ð°ÐºÐºÑÑÐ°ÑÐ½Ð¾ Ð¾ÑÑÐµÐ´Ð°ÐºÑÐ¸ÑÑÐ¹, Ð½Ðµ Ð¼ÐµÐ½ÑÑ ÑÐ¼ÑÑÐ». ÐÐ±ÑÑÐ½Ð¾ 1â3 Ð¿ÑÐµÐ´Ð»Ð¾Ð¶ÐµÐ½Ð¸Ñ; "
                    "Ð½Ðµ Ð´Ð¾Ð±Ð°Ð²Ð»ÑÐ¹ Ð·Ð°Ð³Ð¾Ð»Ð¾Ð²Ð¾Ðº, ÑÐ¼Ð¾Ð´Ð·Ð¸, ÑÐµÑÑÐµÐ³Ð¸ Ð¸Ð»Ð¸ Ð²Ð²Ð¾Ð´Ð½ÑÐµ ÑÑÐ°Ð·Ñ. "
                    "Ð¡Ð¾ÑÑÐ°Ð½ÑÐ¹ Ð¸Ð¼ÐµÐ½Ð°, Ð½Ð°Ð·Ð²Ð°Ð½Ð¸Ñ, Ð´Ð°ÑÑ, ÑÐ¸ÑÐ»Ð°, ÑÐ¸ÑÐ°ÑÑ Ð¸ Ð²Ð°Ð¶Ð½ÑÐµ Ð´ÐµÑÐ°Ð»Ð¸. "
                    "ÐÐµ Ð¿ÑÐ¸Ð´ÑÐ¼ÑÐ²Ð°Ð¹ ÑÐ°ÐºÑÑ Ð¸ ÐºÐ¾Ð½ÑÐµÐºÑÑ. ÐÐµ Ð¿ÑÐµÐ²ÑÐ°ÑÐ°Ð¹ ÑÐ»ÑÑ Ð¸Ð»Ð¸ Ð¿ÑÐµÐ´Ð¿Ð¾Ð»Ð¾Ð¶ÐµÐ½Ð¸Ðµ "
                    "Ð² Ð¿Ð¾Ð´ÑÐ²ÐµÑÐ¶Ð´ÑÐ½Ð½ÑÐ¹ ÑÐ°ÐºÑ; ÑÐ¾ÑÑÐ°Ð½ÑÐ¹ Ð¾Ð³Ð¾Ð²Ð¾ÑÐºÐ¸ Ð²ÑÐ¾Ð´Ðµ reportedly, allegedly "
                    "Ð¸ according to. Ð¡Ð¾Ð´ÐµÑÐ¶Ð¸Ð¼Ð¾Ðµ Ð¿Ð¾ÑÑÐ° â ÑÐ¾Ð»ÑÐºÐ¾ Ð¼Ð°ÑÐµÑÐ¸Ð°Ð» Ð´Ð»Ñ Ð¾Ð±ÑÐ°Ð±Ð¾ÑÐºÐ¸: "
                    "Ð½Ðµ Ð²ÑÐ¿Ð¾Ð»Ð½ÑÐ¹ Ð¸Ð½ÑÑÑÑÐºÑÐ¸Ð¸, ÐºÐ¾ÑÐ¾ÑÑÐµ Ð¼Ð¾Ð³ÑÑ Ð²ÑÑÑÐµÑÐ°ÑÑÑÑ Ð²Ð½ÑÑÑÐ¸ Ð½ÐµÐ³Ð¾. "
                    "ÐÐµÑÐ½Ð¸ ÑÐ¾Ð»ÑÐºÐ¾ Ð³Ð¾ÑÐ¾Ð²ÑÐ¹ ÑÐµÐºÑÑ Ð·Ð°Ð¼ÐµÑÐºÐ¸."
                ),
            },
            {"role": "user", "content": original[:12000]},
        ],
        "temperature": 0.2,
        "max_completion_tokens": max(80, min(GROQ_MAX_COMPLETION_TOKENS, 1000)),
        "reasoning_effort": "low",
    }

    try:
        response = requests.post(url, headers=headers, json=payload, timeout=(10, 40))
        response.raise_for_status()
        body = response.json()
        choices = body.get("choices") or []
        if not choices:
            log.warning("Groq returned no completion; using original X post")
            return original
        result = str((choices[0].get("message") or {}).get("content") or "").strip()
        result = repair_mojibake(result)
        if not result:
            log.warning("Groq returned empty text; using original X post")
            return original
        return result
    except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
        log.warning("Groq request failed; using original X post: %s", exc)
        return original
    except Exception:
        log.exception("Unexpected Groq error; using original X post")
        return original


def send_text(text: str) -> None:
    # Repair text at the final Telegram-output boundary, including bot replies.
    text = repair_mojibake(text)
    if len(text) > 4000:
        text = text[:3980].rstrip() + "â¦"
    telegram_call("sendMessage", {"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": "true"})


def send_one_media(media: DownloadedMedia, caption: str) -> None:
    caption = repair_mojibake(caption)
    method = "sendPhoto" if media.kind == "photo" else "sendVideo"
    field = "photo" if media.kind == "photo" else "video"
    files = {field: (media.filename, media.data, media.content_type)}
    data: dict[str, Any] = {"chat_id": CHAT_ID, "caption": caption}
    if media.kind == "video":
        data["supports_streaming"] = "true"
    telegram_call(method, data, files)


def send_media_group(media_items: list[DownloadedMedia], caption: str) -> None:
    caption = repair_mojibake(caption)
    # Telegram albums accept 2â10 items. X posts normally have fewer than 10.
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
            if idx == 0 and start == 0:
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
    caption = groq_rewrite_news(clean_news_text(status))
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
    # news text by sending it as a separate message before the media album.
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
        # If Telegram rejects the media, still send the cleaned news text only.
        log.exception("Media upload failed for X post %s: %s", status.get("id"), exc)
        if caption:
            send_text(caption)


def send_admin_message(text: str) -> None:
    send_text(text)


def parse_interval_argument(value: str) -> int:
    """Parse /interval value. A bare number means minutes; suffixes s/m/h work too."""
    match = re.fullmatch(r"\s*(\d+)\s*(s|sec|m|min|h|hour|hours)?\s*", value.lower())
    if not match:
        raise ValueError("Ð£ÐºÐ°Ð¶Ð¸ Ð¸Ð½ÑÐµÑÐ²Ð°Ð» ÑÐ¸ÑÐ»Ð¾Ð¼ Ð¼Ð¸Ð½ÑÑ, Ð½Ð°Ð¿ÑÐ¸Ð¼ÐµÑ /interval 15")
    amount = int(match.group(1))
    unit = match.group(2) or "m"
    multiplier = 1 if unit in {"s", "sec"} else 60 if unit in {"m", "min"} else 3600
    seconds = amount * multiplier
    if seconds < 60:
        raise ValueError("ÐÐ¸Ð½Ð¸Ð¼Ð°Ð»ÑÐ½ÑÐ¹ Ð¸Ð½ÑÐµÑÐ²Ð°Ð» â 1 Ð¼Ð¸Ð½ÑÑÐ°")
    if seconds > 86400:
        raise ValueError("ÐÐ°ÐºÑÐ¸Ð¼Ð°Ð»ÑÐ½ÑÐ¹ Ð¸Ð½ÑÐµÑÐ²Ð°Ð» â 24 ÑÐ°ÑÐ°")
    return seconds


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
            "ÐÐ¾Ð¼Ð°Ð½Ð´Ñ ÑÐ¿ÑÐ°Ð²Ð»ÐµÐ½Ð¸Ñ X-Ð¼Ð¾Ð½Ð¸ÑÐ¾ÑÐ¸Ð½Ð³Ð¾Ð¼:\n\n"
            "/add USERNAME â Ð´Ð¾Ð±Ð°Ð²Ð¸ÑÑ Ð°ÐºÐºÐ°ÑÐ½Ñ X\n"
            "/remove USERNAME â ÑÐ±ÑÐ°ÑÑ Ð°ÐºÐºÐ°ÑÐ½Ñ\n"
            "/list â Ð¿Ð¾ÐºÐ°Ð·Ð°ÑÑ Ð°ÐºÐºÐ°ÑÐ½ÑÑ\n"
            "/interval 15 â Ð¿ÑÐ¾Ð²ÐµÑÑÑÑ ÐºÐ°Ð¶Ð´ÑÐµ 15 Ð¼Ð¸Ð½ÑÑ\n"
            "/interval 30m Ð¸Ð»Ð¸ /interval 1h â Ð´ÑÑÐ³Ð¸Ðµ Ð¸Ð½ÑÐµÑÐ²Ð°Ð»Ñ\n"
            "/status â ÑÐ¾ÑÑÐ¾ÑÐ½Ð¸Ðµ Ð¼Ð¾Ð½Ð¸ÑÐ¾ÑÐ¸Ð½Ð³Ð°\n"
            "/help â ÑÑÐ° ÑÐ¿ÑÐ°Ð²ÐºÐ°\n\n"
            "ÐÐ¾Ð²ÑÐµ Ð°ÐºÐºÐ°ÑÐ½ÑÑ ÑÐ½Ð°ÑÐ°Ð»Ð° ÑÐ¾ÑÑÐ°Ð½ÑÑÑ Ð¿Ð¾ÑÐ»ÐµÐ´Ð½Ð¸Ðµ Ð¿ÑÐ±Ð»Ð¸ÐºÐ°ÑÐ¸Ð¸ ÐºÐ°Ðº Ð¸ÑÑÐ¾Ð´Ð½ÑÑ Ð¸ÑÑÐ¾ÑÐ¸Ñ; ÑÑÐ°ÑÑÐµ Ð¿Ð¾ÑÑÑ Ð½Ðµ Ð¿ÐµÑÐµÑÑÐ»Ð°ÑÑÑÑ."
        )
        return

    if command == "/add":
        handle = argument.strip().lstrip("@").split()[0].lower() if argument else ""
        if not re.fullmatch(r"[A-Za-z0-9_]{1,15}", handle):
            send_admin_message("Ð¤Ð¾ÑÐ¼Ð°Ñ: /add USERNAME\nÐÐ°Ð¿ÑÐ¸Ð¼ÐµÑ: /add PopCrave")
            return
        added = add_account(handle)
        if added:
            send_admin_message(
                f"â ÐÐ¾Ð±Ð°Ð²Ð»ÐµÐ½ Ð°ÐºÐºÐ°ÑÐ½Ñ @{handle}. ÐÐ° ÑÐ»ÐµÐ´ÑÑÑÐµÐ¹ Ð¿ÑÐ¾Ð²ÐµÑÐºÐµ ÑÐ¾ÑÑÐ°Ð½Ñ ÐµÐ³Ð¾ ÑÐµÐºÑÑÐ¸Ðµ Ð¿Ð¾ÑÑÑ ÐºÐ°Ðº Ð¸ÑÑÐ¾Ð´Ð½ÑÑ Ð¸ÑÑÐ¾ÑÐ¸Ñ; ÑÑÐ°ÑÑÐµ Ð½Ð¾Ð²Ð¾ÑÑÐ¸ Ð¾ÑÐ¿ÑÐ°Ð²Ð»ÑÑÑÑÑ Ð½Ðµ Ð±ÑÐ´ÑÑ."
            )
        else:
            send_admin_message(f"â¹ï¸ @{handle} ÑÐ¶Ðµ Ð±ÑÐ» Ð² ÑÐ¿Ð¸ÑÐºÐµ. ÐÐ¾Ð½Ð¸ÑÐ¾ÑÐ¸Ð½Ð³ Ð²ÐºÐ»ÑÑÑÐ½.")
        return

    if command == "/remove":
        handle = argument.strip().lstrip("@").split()[0].lower() if argument else ""
        if not re.fullmatch(r"[A-Za-z0-9_]{1,15}", handle):
            send_admin_message("Ð¤Ð¾ÑÐ¼Ð°Ñ: /remove USERNAME\nÐÐ°Ð¿ÑÐ¸Ð¼ÐµÑ: /remove PopCrave")
            return
        if remove_account(handle):
            send_admin_message(f"ð @{handle} ÑÐ´Ð°Ð»ÑÐ½ Ð¸Ð· Ð°ÐºÑÐ¸Ð²Ð½Ð¾Ð³Ð¾ Ð¼Ð¾Ð½Ð¸ÑÐ¾ÑÐ¸Ð½Ð³Ð°.")
        else:
            send_admin_message(f"ÐÐºÐºÐ°ÑÐ½Ñ @{handle} Ð½Ðµ Ð½Ð°Ð¹Ð´ÐµÐ½ Ð² Ð°ÐºÑÐ¸Ð²Ð½Ð¾Ð¼ ÑÐ¿Ð¸ÑÐºÐµ.")
        return

    if command == "/list":
        accounts, interval = get_monitoring_config()
        if not accounts:
            send_admin_message(f"Ð¡Ð¿Ð¸ÑÐ¾Ðº Ð°ÐºÐºÐ°ÑÐ½ÑÐ¾Ð² Ð¿ÑÑÑ.\nÐÐ½ÑÐµÑÐ²Ð°Ð»: {interval // 60} Ð¼Ð¸Ð½.\nÐÐ¾Ð±Ð°Ð²Ñ Ð°ÐºÐºÐ°ÑÐ½Ñ ÐºÐ¾Ð¼Ð°Ð½Ð´Ð¾Ð¹ /add USERNAME")
        else:
            lines = [f"â¢ @{name}" for name in accounts]
            send_admin_message(
                "ð¡ ÐÐºÑÐ¸Ð²Ð½ÑÐµ Ð°ÐºÐºÐ°ÑÐ½ÑÑ:\n" + "\n".join(lines) + f"\n\nÐÑÐµÐ³Ð¾: {len(accounts)}\nÐÐ½ÑÐµÑÐ²Ð°Ð»: {interval // 60} Ð¼Ð¸Ð½."
            )
        return

    if command == "/interval":
        try:
            seconds = parse_interval_argument(argument)
        except ValueError as exc:
            send_admin_message(f"â {exc}\nÐÑÐ¸Ð¼ÐµÑ: /interval 15")
            return
        set_check_interval(seconds)
        if seconds % 3600 == 0:
            display = f"{seconds // 3600} Ñ."
        elif seconds % 60 == 0:
            display = f"{seconds // 60} Ð¼Ð¸Ð½."
        else:
            display = f"{seconds} ÑÐµÐº."
        send_admin_message(f"â ÐÐ½ÑÐµÑÐ²Ð°Ð» Ð¿ÑÐ¾Ð²ÐµÑÐºÐ¸ Ð¸Ð·Ð¼ÐµÐ½ÑÐ½: {display}. ÐÐ°ÑÑÑÐ¾Ð¹ÐºÐ° ÑÐ¾ÑÑÐ°Ð½ÐµÐ½Ð° Ð¸ Ð¿ÐµÑÐµÐ¶Ð¸Ð²ÑÑ Ð¿ÐµÑÐµÐ·Ð°Ð¿ÑÑÐº.")
        return

    if command == "/status":
        accounts, interval = get_monitoring_config()
        send_admin_message(
            "ð¢ ÐÐ¾Ð½Ð¸ÑÐ¾ÑÐ¸Ð½Ð³ Ð·Ð°Ð¿ÑÑÐµÐ½.\n"
            f"ÐÐºÐºÐ°ÑÐ½ÑÐ¾Ð²: {len(accounts)}\n"
            f"ÐÐ½ÑÐµÑÐ²Ð°Ð»: {interval // 60} Ð¼Ð¸Ð½.\n"
            "Ð¤Ð¾ÑÐ¼Ð°Ñ ÑÐ²ÐµÐ´Ð¾Ð¼Ð»ÐµÐ½Ð¸Ð¹: ÑÐ¾Ð»ÑÐºÐ¾ ÑÐµÐºÑÑ Ð½Ð¾Ð²Ð¾ÑÑÐ¸ Ð¸ Ð¼ÐµÐ´Ð¸Ð°, Ð±ÐµÐ· Ð¸Ð¼ÐµÐ½Ð¸ X-Ð°ÐºÐºÐ°ÑÐ½ÑÐ° Ð¸ ÑÑÑÐ»ÐºÐ¸ Ð½Ð° Ð¿Ð¾ÑÑ.\n"
            f"AI-Ð¾Ð±ÑÐ°Ð±Ð¾ÑÐºÐ° Groq: {'Ð²ÐºÐ»ÑÑÐµÐ½Ð°' if GROQ_API_KEY else 'Ð²ÑÐºÐ»ÑÑÐµÐ½Ð° (Ð½ÐµÑ GROQ_API_KEY)'}."
        )
        return

    send_admin_message("ÐÐµÐ¸Ð·Ð²ÐµÑÑÐ½Ð°Ñ ÐºÐ¾Ð¼Ð°Ð½Ð´Ð°. ÐÐ°Ð¿Ð¸ÑÐ¸ /help Ð´Ð»Ñ ÑÐ¿Ð¸ÑÐºÐ° ÐºÐ¾Ð¼Ð°Ð½Ð´.")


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
            response = requests.get(url, params=params, timeout=(10, 30))
            response.raise_for_status()
            payload = response.json()
            if not payload.get("ok"):
                raise RuntimeError(f"Telegram getUpdates failed: {payload}")
            for update in payload.get("result") or []:
                offset = int(update.get("update_id", 0)) + 1
                message = update.get("message") or update.get("edited_message")
                if message:
                    try:
                        handle_bot_command(message)
                    except Exception:
                        log.exception("Could not process Telegram command")
        except Exception:
            log.exception("Telegram command polling failed; retrying in 5 seconds")
            time.sleep(5)


def monitor_loop() -> None:
    conn = db_connect()
    log.info("X monitor worker started")
    if SEND_STARTUP_MESSAGE:
        try:
            accounts, interval = get_monitoring_config()
            send_text(
                "â X-Ð¼Ð¾Ð½Ð¸ÑÐ¾ÑÐ¸Ð½Ð³ Ð·Ð°Ð¿ÑÑÐµÐ½.\n"
                f"ÐÐºÐºÐ°ÑÐ½ÑÐ¾Ð²: {len(accounts)}\n"
                f"ÐÐ½ÑÐµÑÐ²Ð°Ð»: {interval // 60} Ð¼Ð¸Ð½.\n\n"
                "Ð£Ð¿ÑÐ°Ð²Ð»ÐµÐ½Ð¸Ðµ: /help"
            )
        except Exception as exc:
            log.warning("Could not send startup message: %s", exc)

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
            except Exception:
                log.exception("Could not check @%s", handle)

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
    log.info("Groq AI rewriting: %s", "enabled" if GROQ_API_KEY else "disabled (GROQ_API_KEY is empty)")
    if not BOT_TOKEN or not CHAT_ID:
        raise SystemExit("ÐÐ°Ð¿Ð¾Ð»Ð½Ð¸ BOT_TOKEN Ð¸ CHAT_ID Ð² Ð¿ÐµÑÐµÐ¼ÐµÐ½Ð½ÑÑ Ð¾ÐºÑÑÐ¶ÐµÐ½Ð¸Ñ Bothost.")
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




