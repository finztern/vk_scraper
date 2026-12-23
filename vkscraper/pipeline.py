import asyncio
import random
import time
from curl_cffi.requests import AsyncSession

import orjson

from vkscraper import config
from vkscraper.collect.mapper import parse_comments_response, parse_post_url
from vkscraper.storage.dedup import UrlDeduplicator
from vkscraper.storage.state import state_tracker
from vkscraper.storage.transmitter import BatchTransmitter
from vkscraper.vk.api import fetch_raw_comments
from vkscraper.collect.walls import stream_publics_to_queue


async def run_pipeline_pass(
    http: AsyncSession,
    transmitter: BatchTransmitter,
    target_limit: int | None,
    single_urls: list[str],
    deduplicator: UrlDeduplicator,
) -> tuple[int, int, int]:
    """Один полный прогон потокового конвейера (Walls -> Comments + Deep Threads -> Transmitter)."""
    t0 = time.perf_counter()
    await transmitter.flush_failed_batches(deduplicator)

    posts_queue: asyncio.Queue[tuple[str, int, int] | None] = asyncio.Queue(
        maxsize=config.POSTS_QUEUE_MAXSIZE
    )
    send_queue: asyncio.Queue[dict | None] = asyncio.Queue(
        maxsize=config.SEND_QUEUE_MAXSIZE
    )
    dedup_queue: asyncio.Queue[dict | None] = asyncio.Queue(
        maxsize=config.SEND_QUEUE_MAXSIZE
    )
    stop_event = asyncio.Event()

    metrics = {
        "posts_done": 0,
        "deep_threads_done": 0,
        "valid_comments": 0,
        "accepted_comments": 0,
        "sample_printed": False,
        "duplicates": 0,
        "unchecked": 0,
        "last_activity": time.monotonic(),
    }

    async def producer_supervisor():
        try:
            if single_urls:
                for u in single_urls:
                    await posts_queue.put((u.strip(), 0, 100))
            else:
                await stream_publics_to_queue(
                    http, posts_queue, stop_event, config.PUBLICS_FILE
                )
        finally:
            for _ in range(config.POSTS_WORKERS):
                while not stop_event.is_set():
                    try:
                        posts_queue.put_nowait(None)
                        break
                    except asyncio.QueueFull:
                        await asyncio.sleep(0.05)

    async def comment_fetcher_worker():
        while not stop_event.is_set():
            try:
                task_item = await asyncio.wait_for(posts_queue.get(), timeout=0.5)
            except asyncio.TimeoutError:
                continue

            if task_item is None:
                posts_queue.task_done()
                break

            post_url, expected_total_count, fetch_count = task_item
            try:
                if stop_event.is_set():
                    continue
                await asyncio.sleep(random.uniform(*config.DELAY_BETWEEN_POSTS))
                if stop_event.is_set():
                    continue

                owner_id, post_id = parse_post_url(post_url)
                raw_response = await fetch_raw_comments(
                    http, owner_id=owner_id, post_id=post_id, count=fetch_count
                )
                if stop_event.is_set():
                    continue

                actual_count = int(raw_response.get("count", expected_total_count))
                if actual_count > 0:
                    state_tracker.mark_processed(f"{owner_id}_{post_id}", actual_count)

                items, deep_threads = parse_comments_response(raw_response)

                if deep_threads and not stop_event.is_set():
                    seen_in_post = {it["external_id"] for it in items}
                    for root_cid, thread_total in deep_threads[:5]:
                        if stop_event.is_set():
                            break
                        await asyncio.sleep(random.uniform(*config.DELAY_BETWEEN_POSTS))
                        deep_resp = await fetch_raw_comments(
                            http,
                            owner_id=owner_id,
                            post_id=post_id,
                            count=min(100, thread_total),
                            comment_id=root_cid,
                        )
                        deep_items, _ = parse_comments_response(
                            deep_resp, forced_root_thread_id=root_cid
                        )
                        metrics["deep_threads_done"] += 1
                        for d_it in deep_items:
                            if d_it["external_id"] not in seen_in_post:
                                seen_in_post.add(d_it["external_id"])
                                items.append(d_it)

                metrics["posts_done"] += 1
                metrics["valid_comments"] += len(items)
                metrics["last_activity"] = time.monotonic()

                if items:
                    if not metrics["sample_printed"]:
                        metrics["sample_printed"] = True
                        print("\n--- Пример первого валидного комментария ---")
                        print(orjson.dumps(items[0], option=orjson.OPT_INDENT_2).decode())
                        print("--------------------------------------------\n")

                    for item in items:
                        if stop_event.is_set():
                            break
                        while not stop_event.is_set():
                            try:
                                await asyncio.wait_for(
                                    dedup_queue.put(item), timeout=0.5
                                )
                                break
                            except asyncio.TimeoutError:
                                continue
            finally:
                posts_queue.task_done()

    async def dedup_worker():
        batch: list[dict] = []
        finished = False
        while not finished and not stop_event.is_set():
            idle = False
            try:
                item = await asyncio.wait_for(
                    dedup_queue.get(), timeout=config.DEDUP_FLUSH_SEC
                )
                if item is None:
                    finished = True
                else:
                    batch.append(item)
            except asyncio.TimeoutError:
                idle = True

            if not batch or not (
                finished or idle or len(batch) >= config.DEDUP_BATCH_SIZE
            ):
                continue

            unique = list({it["url"]: it for it in batch}.values())
            metrics["duplicates"] += len(batch) - len(unique)
            batch = []

            duplicates = await deduplicator.find_duplicates([it["url"] for it in unique])
            if duplicates is None:
                metrics["unchecked"] += len(unique)
                transmitter.save_for_later(unique)
                continue
            fresh = [it for it in unique if it["url"] not in duplicates]
            metrics["duplicates"] += len(unique) - len(fresh)

            for item in fresh:
                while not stop_event.is_set():
                    try:
                        await asyncio.wait_for(send_queue.put(item), timeout=0.5)
                        break
                    except asyncio.TimeoutError:
                        continue

    async def transmitter_worker():
        buffer: list[dict] = []
        while not stop_event.is_set():
            try:
                item = await asyncio.wait_for(send_queue.get(), timeout=0.5)
            except asyncio.TimeoutError:
                if buffer and posts_queue.empty() and send_queue.empty():
                    to_send = (
                        buffer[: max(0, target_limit - metrics["accepted_comments"])]
                        if target_limit is not None
                        else buffer
                    )
                    buffer = []
                    if to_send:
                        metrics["accepted_comments"] += await transmitter.send_batch(
                            to_send
                        )
                        if (
                            target_limit is not None
                            and metrics["accepted_comments"] >= target_limit
                        ):
                            stop_event.set()
                            break
                continue

            if item is None:
                send_queue.task_done()
                break

            buffer.append(item)
            send_queue.task_done()

            should_flush = len(buffer) >= config.SEND_CHUNK_SIZE
            if target_limit is not None:
                rem = max(0, target_limit - metrics["accepted_comments"])
                if rem == 0:
                    stop_event.set()
                    break
                if len(buffer) >= min(config.SEND_CHUNK_SIZE, rem):
                    buffer = buffer[:rem]
                    should_flush = True

            if should_flush:
                metrics["accepted_comments"] += await transmitter.send_batch(buffer)
                buffer = []
                if target_limit is not None:
                    print(
                        f"  [Статус лимита] Принято (to_gpu): "
                        f"{metrics['accepted_comments']}/{target_limit}"
                    )
                    if metrics["accepted_comments"] >= target_limit:
                        print(
                            f"\n[!] Целевой лимит ({target_limit}) достигнут. Останавливаю конвейер."
                        )
                        stop_event.set()
                        break

        if buffer and not stop_event.is_set():
            to_send = (
                buffer[: max(0, target_limit - metrics["accepted_comments"])]
                if target_limit is not None
                else buffer
            )
            if to_send:
                metrics["accepted_comments"] += await transmitter.send_batch(to_send)

    producer_task = asyncio.create_task(producer_supervisor())
    fetcher_tasks = [
        asyncio.create_task(comment_fetcher_worker())
        for _ in range(config.POSTS_WORKERS)
    ]
    dedup_tasks = [
        asyncio.create_task(dedup_worker())
        for _ in range(config.DEDUP_WORKERS)
    ]
    transmitter_task = asyncio.create_task(transmitter_worker())

    async def wait_workers():
        await asyncio.gather(producer_task, *fetcher_tasks, return_exceptions=True)

    done_monitor = asyncio.create_task(wait_workers())
    last_heartbeat = time.monotonic()

    while not done_monitor.done():
        now = time.monotonic()
        if stop_event.is_set():
            producer_task.cancel()
            for t in fetcher_tasks:
                t.cancel()
            break

        if producer_task.done() and (now - metrics["last_activity"]) > 20.0:
            print("  [~] Завершаю оставшиеся медленные запросы...")
            for t in fetcher_tasks:
                t.cancel()
            break

        if now - last_heartbeat >= 5.0:
            last_heartbeat = now
            active_fetchers = sum(1 for t in fetcher_tasks if not t.done())
            print(
                f"  [Статус] Постов: {metrics['posts_done']} | "
                f"глубоких веток: {metrics['deep_threads_done']} | "
                f"в очереди: {posts_queue.qsize()} | "
                f"воркеров: {active_fetchers} | "
                f"собрано комм.: {metrics['valid_comments']}"
            )
        await asyncio.sleep(0.2)

    await done_monitor
    async def put_sentinel(queue: asyncio.Queue):
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(queue.put(None), timeout=0.5)
                return
            except asyncio.TimeoutError:
                continue

    # сначала дедуп дочищает свою очередь, затем останавливаем отправщика
    for _ in dedup_tasks:
        await put_sentinel(dedup_queue)
    await asyncio.gather(*dedup_tasks)
    await put_sentinel(send_queue)
    await asyncio.gather(transmitter_task, return_exceptions=True)

    state_tracker.save()
    elapsed = time.perf_counter() - t0
    speed = metrics["valid_comments"] / elapsed if elapsed > 0 else 0
    print(
        f"\n[Прогон завершён за {elapsed:.2f} сек | {speed:.1f} комм./сек] "
        f"Постов: {metrics['posts_done']}, глубоких веток: {metrics['deep_threads_done']}, "
        f"валидных комм.: {metrics['valid_comments']}, принято (to_gpu): {metrics['accepted_comments']}, "
        f"дублей отсеяно: {metrics['duplicates']}, отложено без проверки: {metrics['unchecked']}"
    )
    return (
        metrics["posts_done"],
        metrics["valid_comments"],
        metrics["accepted_comments"],
    )
