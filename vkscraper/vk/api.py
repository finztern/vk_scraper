import asyncio

import orjson
from curl_cffi.requests import AsyncSession

from vkscraper import config
from vkscraper.vk.proxy_pool import AsyncProxySessionManager

proxy_manager = AsyncProxySessionManager()


def make_vk_url(path: str, host: str | None = None) -> str:
    target_host = host or config.VK_DOMAIN
    return "https://" + target_host + "/" + path.lstrip("/")


async def vk_api_post(
    http: AsyncSession, method: str, params: dict, referer_path: str = ""
) -> dict:
    domain = config.VK_DOMAIN
    api_url = (
        "https://"
        + f"api.{domain}"
        + f"/method/{method}?v=5.291&client_id={config.VK_CLIENT_ID}&vk_platform=web2"
    )
    origin_url = "https://" + domain
    referer = make_vk_url(referer_path) if referer_path else origin_url + "/"

    for _ in range(4):
        proxy_url = proxy_manager.pick_proxy()
        session = await proxy_manager.get_session_for_proxy(http, proxy_url)
        if not session:
            proxy_manager.mark_failure(proxy_url, cooldown_sec=60.0)
            continue

        proxies = (
            None if proxy_url == "DIRECT" else {"http": proxy_url, "https": proxy_url}
        )
        payload = {
            **params,
            "access_token": session["access_token"],
        }
        headers = {
            "origin": origin_url,
            "referer": referer,
            "x-requested-with": "XMLHttpRequest",
        }

        try:
            resp = await asyncio.wait_for(
                http.post(
                    api_url,
                    data=payload,
                    headers=headers,
                    cookies=session.get("cookies"),
                    proxies=proxies,
                    timeout=12,
                ),
                timeout=14.0,
            )
            data = orjson.loads(resp.content)
        except Exception:
            proxy_manager.mark_failure(proxy_url, cooldown_sec=90.0)
            continue

        if "error" not in data:
            proxy_manager.mark_success(proxy_url)
            return data

        err_code = data["error"].get("error_code")
        if err_code in (5, 28):
            refreshed = await proxy_manager.get_session_for_proxy(
                http, proxy_url, force_refresh=True
            )
            if not refreshed:
                proxy_manager.mark_failure(proxy_url, cooldown_sec=180.0)
            continue

        if err_code in (6, 29):
            proxy_manager.mark_failure(proxy_url, cooldown_sec=60.0)
            continue

        proxy_manager.mark_success(proxy_url)
        return data

    return {"error": {"error_msg": "Превышено число попыток через пул прокси"}}


async def fetch_raw_comments(
    http: AsyncSession,
    owner_id: int,
    post_id: int,
    count: int = 100,
    comment_id: int | None = None,
) -> dict:
    """
    Асинхронно запрашивает комментарии (sort=desc) через пул прокси.
    При EXTENDED_USER_INFO=False не запрашивает профили юзеров (экономия трафика ~50%).
    """
    params = {
        "owner_id": str(owner_id),
        "post_id": str(post_id),
        "count": str(count),
        "sort": "desc",
        "need_likes": "1",
    }
    if config.EXTENDED_USER_INFO:
        params["extended"] = "1"
        params["fields"] = "screen_name"

    if comment_id is not None:
        params["comment_id"] = str(comment_id)
    else:
        params["thread_items_count"] = "10"

    data = await vk_api_post(
        http, "wall.getComments", params, referer_path=f"wall{owner_id}_{post_id}"
    )
    if "error" in data:
        return {}
    return data.get("response") or {}
