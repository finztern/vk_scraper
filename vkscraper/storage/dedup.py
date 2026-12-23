import asyncio
import itertools

import orjson
from curl_cffi.requests import AsyncSession

from vkscraper import config


class UrlDeduplicator:
    """
    Проверка URL через Exorde pre-check API перед отправкой в коллектор.

    Каждая пачка уходит DEDUP_HEDGE одинаковыми параллельными запросами через разные
    прокси, берётся первый успешный ответ. Если упали все, попытка повторяется до DEDUP_ATTEMPTS
    раз. Непроверенные комментарии в коллектор не отправляются.
    Сбои этого API не отправляют прокси в карантин пула VK.
    """

    def __init__(self, proxy_urls: list[str]):
        proxies = [p for p in proxy_urls if p != "DIRECT"]
        if not proxies:
            raise SystemExit(
                f"Дедуп работает только через прокси: заполните {config.PROXIES_FILE}"
            )
        self._proxies = itertools.cycle(proxies)
        self._http: AsyncSession | None = None

    async def __aenter__(self) -> "UrlDeduplicator":
        self._http = AsyncSession(
            max_clients=config.DEDUP_WORKERS * config.DEDUP_HEDGE
        )
        return self

    async def __aexit__(self, *exc) -> None:
        await self._http.close()

    async def _request(self, urls: list[str], proxy_url: str) -> set[str]:
        proxies = {"http": proxy_url, "https": proxy_url}
        resp = await self._http.post(
            config.DEDUP_URL,
            data=orjson.dumps({"urls": urls}),
            headers={"Content-Type": "application/json"},
            proxies=proxies,
            timeout=config.DEDUP_TIMEOUT_SEC,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"HTTP {resp.status_code}")
        data = orjson.loads(resp.content)
        if not isinstance(data, list):
            raise RuntimeError(f"неожиданный ответ: {str(data)[:200]}")
        return set(data)

    async def find_duplicates(self, urls: list[str]) -> set[str] | None:
        """Множество уже виденных URL или None, если проверить не удалось."""
        for attempt in range(1, config.DEDUP_ATTEMPTS + 1):
            result = await self._hedged_request(urls)
            if result is not None:
                return result
            if attempt < config.DEDUP_ATTEMPTS:
                await asyncio.sleep(attempt)
        return None

    async def _hedged_request(self, urls: list[str]) -> set[str] | None:
        tasks = [
            asyncio.create_task(self._request(urls, next(self._proxies)))
            for _ in range(config.DEDUP_HEDGE)
        ]
        error = None
        try:
            for next_done in asyncio.as_completed(tasks):
                try:
                    return await next_done
                except Exception as e:
                    error = e
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        print(f"  [Dedup] Все запросы упали: {error}")
        return None
