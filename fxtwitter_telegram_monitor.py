#!/usr/bin/env python3
"""Poll public X profiles through FxTwitter and forward new posts to Telegram."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import time
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlparse

import requests
from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("CHAT_ID", "").strip()
ACCOUNTS = [x.strip().lstrip("@") for x in os.getenv("ACCOUNTS", "").split(",") if x.strip()]
CHECK_INTERVAL = int(os.getenv("CHECK_INTERVAL", "600"))  # 10 minutes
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
    conn = sqlite3.connect(DB_PATH)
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
    conn.commit()
    return conn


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
        log.info("@%s: first run — saved %d recent posts as baseline; no old posts sent", handle, len(baseline))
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


def telegram_call(method: str, data: dict[str, Any], files: dict[str, Any] | None = None) -> Any:
    url = f"{TG_BASE}/{method}"
    response = requests.post(url, data=data, files=files, timeout=(20, 120))
    response.raise_for_status()
    payload = response.json()
    if not payload.get("ok"):
        raise RuntimeError(f"Telegram {method} failed: {payload}")
    return payload.get("result")


def post_caption(status: dict[str, Any], fallback_handle: str) -> str:
    author = status.get("author") or {}
    name = author.get("name") or f"@{fallback_handle}"
    screen_name = author.get("screen_name") or fallback_handle
    text = str(status.get("text") or "").strip()
    post_url = status.get("url") or f"https://x.com/{screen_name}/status/{status.get('id', '')}"

    caption = f"{name} (@{screen_name})\n\n{text}\n\n{post_url}".strip()
    # Telegram captions have a 1024-character limit.
    if len(caption) > 1000:
        caption = caption[:990].rstrip() + "…\n" + post_url
    return caption


def send_text(text: str) -> None:
    if len(text) > 4000:
        text = text[:3980].rstrip() + "…"
    telegram_call("sendMessage", {"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": "false"})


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
    caption = post_caption(status, handle)
    descriptors = extract_media_descriptors(status)
    downloaded: list[DownloadedMedia] = []

    for index, (kind, _preferred, urls) in enumerate(descriptors):
        item = download_media(kind, urls, index)
        if item:
            downloaded.append(item)

    if not downloaded:
        send_text(caption)
        return

    try:
        if len(downloaded) == 1:
            send_one_media(downloaded[0], caption)
        else:
            send_media_group(downloaded, caption)
    except Exception as exc:
        # Still deliver the post URL/text even if a media upload fails.
        log.exception("Media upload failed for X post %s: %s", status.get("id"), exc)
        send_text(caption + "\n\n[Не удалось приложить медиа; открой пост по ссылке выше.] ")


def main() -> None:
    if not BOT_TOKEN or not CHAT_ID or not ACCOUNTS:
        raise SystemExit(
            "Заполни BOT_TOKEN, CHAT_ID и ACCOUNTS в .env. "
            "Шаблон находится в .env.example."
        )
    if CHECK_INTERVAL < 60:
        log.warning("Check interval is below 60 seconds; be considerate with polling frequency.")

    conn = db_connect()
    log.info("Monitoring %d X account(s), every %d seconds", len(ACCOUNTS), CHECK_INTERVAL)
    if SEND_STARTUP_MESSAGE:
        try:
            send_text(
                "✅ X-мониторинг запущен.\n"
                f"Аккаунтов: {len(ACCOUNTS)}\n"
                f"Интервал: {CHECK_INTERVAL // 60} мин."
            )
        except Exception as exc:
            log.warning("Could not send startup message: %s", exc)

    while True:
        cycle_started = time.time()
        for handle in ACCOUNTS:
            try:
                new_posts = get_new_posts(conn, handle)
                if new_posts:
                    log.info("@%s: found %d new post(s)", handle, len(new_posts))
                for post in new_posts:
                    post_id = str(post["id"])
                    try:
                        forward_post(post, handle)
                        mark_seen(conn, handle, post_id)
                        log.info("Forwarded @%s / %s", handle, post_id)
                    except Exception:
                        # Do not mark as seen: the next cycle can retry it.
                        log.exception("Failed to forward @%s / %s", handle, post_id)
            except Exception:
                log.exception("Could not check @%s", handle)

        elapsed = time.time() - cycle_started
        time.sleep(max(5, CHECK_INTERVAL - elapsed))


if __name__ == "__main__":
    main()
