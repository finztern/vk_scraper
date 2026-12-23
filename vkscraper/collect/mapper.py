from datetime import datetime, timedelta, timezone
import re

import orjson

from vkscraper import config
from vkscraper.vk.api import make_vk_url


# Канонический домен item для Exorde: не зависит от VK_DOMAIN (домена запросов к API)
EXORDE_DOMAIN = "vk.ru"


def comment_external_id(post_key: str, comment_id: int) -> str:
    return f"{post_key}:reply:{comment_id}"


def parse_post_url(url: str) -> tuple[int, int]:
    match = re.search(r"wall(-?\d+)_(\d+)", url)
    if not match:
        raise ValueError(f"Неверный формат ссылки: {url}")
    return int(match.group(1)), int(match.group(2))


def has_enough_meaningful_text(
    text: str, min_len: int = config.MIN_MEANINGFUL_CHARS
) -> bool:
    if not text:
        return False
    cleaned = re.sub(r"https?://[^\s\]\)\"'<>]+", "", text)
    cleaned = re.sub(r"\[(?:id|club)\d+\|([^\]]+)\]", r"\1", cleaned)
    cleaned = config.EMOJI_PATTERN.sub("", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return len(cleaned) >= min_len


def extract_links_from_comment(comment: dict) -> list[str]:
    urls = []
    text = comment.get("text") or ""
    urls.extend(re.findall(r"https?://[^\s\]\)\"'<>]+", text))

    for att in comment.get("attachments", []):
        atype = att.get("type")
        obj = att.get(atype) or {}
        if atype == "link" and obj.get("url"):
            urls.append(obj["url"])
        elif atype == "photo":
            sizes = obj.get("sizes") or []
            if sizes:
                best = max(sizes, key=lambda s: s.get("width", 0) * s.get("height", 0))
                if best.get("url"):
                    urls.append(best["url"])
        elif atype == "video" and obj.get("owner_id") and obj.get("id"):
            urls.append(make_vk_url(f"video{obj['owner_id']}_{obj['id']}"))
        elif atype == "doc" and obj.get("url"):
            urls.append(obj["url"])

    return list(dict.fromkeys(urls))


def map_single_comment(
    comment: dict,
    profiles_map: dict,
    groups_map: dict,
    root_thread_id: int | None = None,
) -> dict | None:
    owner_id = comment.get("owner_id")
    post_id = comment.get("post_id")
    cid = comment.get("id")
    ts = comment.get("date")
    from_id = comment.get("from_id")

    if not all([owner_id, post_id, cid, ts, from_id]):
        return None

    dt = datetime.fromtimestamp(int(ts), tz=timezone.utc)
    now = datetime.now(timezone.utc)
    if dt > now or (config.ONLY_LAST_24H and (now - dt) > timedelta(hours=24)):
        return None

    raw_text = (comment.get("text") or "").strip()
    if not has_enough_meaningful_text(raw_text):
        return None

    created_at = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    # Корневой комментарий ветки не может быть ответом на самого себя
    if root_thread_id == cid:
        root_thread_id = None

    post_key = f"{owner_id}_{post_id}"
    url = f"https://{EXORDE_DOMAIN}/wall{post_key}?reply={cid}"
    if root_thread_id:
        url += f"&thread={root_thread_id}"

    parent_cid = comment.get("reply_to_comment") or root_thread_id
    external_parent_id = comment_external_id(post_key, parent_cid) if parent_cid else post_key

    if from_id > 0:
        username = profiles_map.get(from_id, {}).get("screen_name") or f"id{from_id}"
    else:
        username = (
            groups_map.get(abs(from_id), {}).get("screen_name") or f"club{abs(from_id)}"
        )

    links = extract_links_from_comment(comment)
    content = f"{raw_text} -- {' '.join(links)}" if links else raw_text

    summary_dict = {}
    if (likes := (comment.get("likes") or {}).get("count")) is not None:
        summary_dict["likes"] = likes
    if (replies := (comment.get("thread") or {}).get("count")) is not None:
        summary_dict["reply_count"] = replies

    return {
        "created_at": created_at,
        "domain": EXORDE_DOMAIN,
        "url": url,
        "content": content,
        "external_id": comment_external_id(post_key, cid),
        "external_parent_id": external_parent_id,
        "author": str(from_id),
        "username": username,
        "summary": orjson.dumps(summary_dict).decode(),
    }


def parse_comments_response(
    response_obj: dict, forced_root_thread_id: int | None = None
) -> tuple[list[dict], list[tuple[int, int]]]:
    """
    Разбирает ответ API.
    Возвращает:
      1) список валидных комментариев (items);
      2) список веток (comment_id, thread_count), где > 10 ответов и есть свежая активность.
    """
    if not response_obj:
        return [], []

    profiles_map = {p["id"]: p for p in response_obj.get("profiles", [])}
    groups_map = {g["id"]: g for g in response_obj.get("groups", [])}
    now = datetime.now(timezone.utc)

    items = []
    deep_threads: list[tuple[int, int]] = []

    for top_comment in response_obj.get("items", []):
        if mapped := map_single_comment(
            top_comment, profiles_map, groups_map, root_thread_id=forced_root_thread_id
        ):
            items.append(mapped)

        if forced_root_thread_id is None:
            thread_obj = top_comment.get("thread") or {}
            thread_items = thread_obj.get("items") or []
            thread_count = int(thread_obj.get("count", 0))
            has_recent_in_thread = False

            for reply in thread_items:
                r_ts = reply.get("date")
                if r_ts:
                    r_dt = datetime.fromtimestamp(int(r_ts), tz=timezone.utc)
                    if not config.ONLY_LAST_24H or (now - r_dt) <= timedelta(hours=24):
                        has_recent_in_thread = True

                mapped_reply = map_single_comment(
                    reply,
                    profiles_map,
                    groups_map,
                    root_thread_id=top_comment.get("id"),
                )
                if mapped_reply:
                    items.append(mapped_reply)

            # Если в ветке > 10 ответов и в ней были свежие сообщения — ставим ветку на добор
            if thread_count > 10 and (has_recent_in_thread or not config.ONLY_LAST_24H):
                cid = top_comment.get("id")
                if cid:
                    deep_threads.append((int(cid), thread_count))

    return items, deep_threads
