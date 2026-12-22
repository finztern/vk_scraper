import asyncio
from datetime import datetime, timedelta, timezone
import os
import random
import re
from curl_cffi.requests import AsyncSession

from vkscraper import config
from vkscraper.collect.discovery import discoverer
from vkscraper.storage.state import state_tracker
from vkscraper.vk.api import make_vk_url, vk_api_post


def extract_domain_or_id(line: str) -> str:
    cleaned = line.strip().split("?")[0].rstrip("/")
    cleaned = re.sub(r"^https?://(?:m\.)?vk\.(?:ru|com)/", "", cleaned)
    return cleaned


def load_public_slugs(publics_file: str = config.PUBLICS_FILE) -> list[str]:
    if not os.path.exists(publics_file):
        raise FileNotFoundError(f"Файл {publics_file} не найден.")

    with open(publics_file, "r", encoding="utf-8") as f:
        slugs = [
            extract_domain_or_id(line)
            for line in f
            if line.strip() and not line.strip().startswith("#")
        ]
    random.shuffle(slugs)
    return slugs


async def stream_publics_to_queue(
    http: AsyncSession,
    posts_queue: asyncio.Queue,
    stop_event: asyncio.Event,
    publics_file: str = config.PUBLICS_FILE,
) -> int:
    """
    Продюсер этапа 1: обходит паблики и кладёт в posts_queue
    только посты, где появились новые комментарии.
    """
    slugs = load_public_slugs(publics_file)
    total = len(slugs)
    publics_in_queue: asyncio.Queue[str] = asyncio.Queue()
    for slug in slugs:
        publics_in_queue.put_nowait(slug)

    seen_posts: set[str] = set()
    seen_lock = asyncio.Lock()
    stats = {"scanned": 0, "enqueued": 0, "skipped_unchanged": 0}

    print(
        f"[Stage 1: Walls] Запускаю сканирование {total} пабликов "
        f"({config.VK_DOMAIN}) в {config.PUBLICS_WORKERS} корутин..."
    )

    async def wall_scanner_worker():
        while not stop_event.is_set():
            try:
                slug = publics_in_queue.get_nowait()
            except asyncio.QueueEmpty:
                break

            try:
                await asyncio.sleep(random.uniform(*config.DELAY_BETWEEN_PUBLICS))
                if stop_event.is_set():
                    break

                params = {"count": "20", "filter": "owner"}
                num_match = re.fullmatch(r"(?:club|public)(\d+)", slug)
                if num_match:
                    params["owner_id"] = f"-{num_match.group(1)}"
                else:
                    params["domain"] = slug

                data = await vk_api_post(http, "wall.get", params)
                stats["scanned"] += 1

                if "error" in data:
                    continue

                items = (data.get("response") or {}).get("items", [])
                now = datetime.now(timezone.utc)

                for post in items:
                    if stop_event.is_set():
                        break

                    for hist in post.get("copy_history") or []:
                        orig_owner = hist.get("owner_id")
                        if orig_owner and orig_owner < 0:
                            discoverer.add_repost_candidate(orig_owner)

                    owner_id = post.get("owner_id")
                    post_id = post.get("id")
                    ts = post.get("date")
                    if not all([owner_id, post_id, ts]):
                        continue

                    comments_info = post.get("comments") or {}
                    current_count = int(comments_info.get("count", 0))
                    if comments_info.get("can_post") == 0 and current_count == 0:
                        continue

                    dt = datetime.fromtimestamp(int(ts), tz=timezone.utc)
                    if config.ONLY_LAST_24H and (now - dt) > timedelta(hours=24):
                        if post.get("is_pinned"):
                            continue
                        break

                    post_key = f"{owner_id}_{post_id}"
                    delta = state_tracker.check_and_get_delta(post_key, current_count)
                    if delta == 0:
                        stats["skipped_unchanged"] += 1
                        continue

                    post_url = make_vk_url(f"wall{post_key}")
                    async with seen_lock:
                        if post_url in seen_posts:
                            continue
                        seen_posts.add(post_url)

                    # Запрашиваем ровно столько свежих комментариев, сколько нужно (от 20 до 100)
                    fetch_count = min(100, max(20, delta + 10))
                    task_payload = (post_url, current_count, fetch_count)

                    while not stop_event.is_set():
                        try:
                            await asyncio.wait_for(
                                posts_queue.put(task_payload), timeout=0.5
                            )
                            stats["enqueued"] += 1
                            break
                        except asyncio.TimeoutError:
                            continue
            finally:
                publics_in_queue.task_done()

    workers = [
        asyncio.create_task(wall_scanner_worker())
        for _ in range(min(config.PUBLICS_WORKERS, max(1, total)))
    ]
    await asyncio.gather(*workers, return_exceptions=True)
    print(
        f"[Stage 1: Walls] Пабликов: {stats['scanned']}/{total} | "
        f"в очередь: {stats['enqueued']} | "
        f"пропущено без новых комм.: {stats['skipped_unchanged']}"
    )
    return stats["enqueued"]
