import asyncio
import time
from curl_cffi.requests import AsyncSession

import orjson

from vkscraper import config


class AsyncProxySessionManager:
    """
    Асинхронный менеджер пула прокси:
    - выбирает самый «отдохнувший» прокси (Least-Recently-Used);
    - плавно прогревает и заранее обновляет anonym-токены до истечения expired_at;
    - отправляет сбойные прокси во временный карантин.
    """

    def __init__(
        self, filepath: str = config.PROXIES_FILE, scheme: str = config.PROXY_SCHEME
    ):
        self.proxy_urls: list[str] = []
        self._sessions: dict[str, dict] = {}
        self._cooldown_until: dict[str, float] = {}
        self._last_used_at: dict[str, float] = {}
        self._fail_counts: dict[str, int] = {}
        self._locks: dict[str, asyncio.Lock] = {}

        if filepath:
            try:
                with open(filepath, "r", encoding="utf-8") as f:
                    for idx, line in enumerate(f):
                        line = line.strip()
                        if not line or line.startswith("#"):
                            continue
                        if "://" not in line:
                            line = f"{scheme}://{line}"
                        self.proxy_urls.append(line)
                        self._last_used_at[line] = float(idx) * 1e-6
            except FileNotFoundError:
                pass

        if not self.proxy_urls:
            self.proxy_urls = ["DIRECT"]
            self._last_used_at["DIRECT"] = 0.0

        print(
            f"[ProxyPool] Инициализировано каналов (режим LRU): {len(self.proxy_urls)}"
        )

    def _get_lock(self, proxy_url: str) -> asyncio.Lock:
        lock = self._locks.get(proxy_url)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[proxy_url] = lock
        return lock

    def pick_proxy(self) -> str:
        now = time.monotonic()
        healthy = [
            p for p in self.proxy_urls if self._cooldown_until.get(p, 0.0) <= now
        ]
        if not healthy:
            chosen = min(
                self.proxy_urls, key=lambda p: self._cooldown_until.get(p, 0.0)
            )
        else:
            chosen = min(healthy, key=lambda p: self._last_used_at.get(p, 0.0))

        self._last_used_at[chosen] = now
        return chosen

    def mark_success(self, proxy_url: str) -> None:
        self._fail_counts[proxy_url] = 0

    def mark_failure(self, proxy_url: str, cooldown_sec: float = 120.0) -> None:
        fails = self._fail_counts.get(proxy_url, 0) + 1
        self._fail_counts[proxy_url] = fails
        if fails >= 3:
            self._cooldown_until[proxy_url] = time.monotonic() + cooldown_sec
            self._fail_counts[proxy_url] = 0

    async def _request_anonym_token(
        self, http: AsyncSession, proxy_url: str
    ) -> dict | None:
        proxies = (
            None if proxy_url == "DIRECT" else {"http": proxy_url, "https": proxy_url}
        )
        domain = config.VK_DOMAIN
        login_url = "https://" + f"login.{domain}" + "/?act=get_anonym_token"
        origin_url = "https://" + domain
        referer_url = origin_url + "/"

        headers = {
            "origin": origin_url,
            "referer": referer_url,
            "content-type": "application/x-www-form-urlencoded",
            "accept-language": "ru-RU,ru;q=0.9",
        }
        payload = {
            "client_secret": config.VK_CLIENT_SECRET,
            "client_id": config.VK_CLIENT_ID,
            "scopes": "audio_anonymous,video_anonymous,photos_anonymous,profile_anonymous",
            "isApiOauthAnonymEnabled": "false",
            "version": "1",
            "app_id": config.VK_CLIENT_ID,
        }

        try:
            resp = await asyncio.wait_for(
                http.post(
                    login_url,
                    data=payload,
                    headers=headers,
                    proxies=proxies,
                    timeout=10,
                ),
                timeout=12.0,
            )
            data = orjson.loads(resp.content)
            if data.get("type") == "okay" and "data" in data:
                token_info = data["data"]
                return {
                    "vk_domain": domain,
                    "access_token": token_info["access_token"],
                    "expired_at": int(
                        token_info.get("expired_at", time.time() + 80000)
                    ),
                    "cookies": dict(resp.cookies),
                }
        except Exception:
            pass
        return None

    async def get_session_for_proxy(
        self, http: AsyncSession, proxy_url: str, force_refresh: bool = False
    ) -> dict | None:
        lock = self._get_lock(proxy_url)
        async with lock:
            existing = self._sessions.get(proxy_url)
            now = time.time()
            if (
                not force_refresh
                and existing
                and existing.get("vk_domain") == config.VK_DOMAIN
                and existing.get("expired_at", 0) - 300 > now
            ):
                return existing

            new_sess = await self._request_anonym_token(http, proxy_url)
            if new_sess:
                self._sessions[proxy_url] = new_sess
                return new_sess
            return None

    async def prewarm_pool(self, http: AsyncSession, batch_size: int = 15) -> int:
        """Плавно прогревает токены для всех здоровых прокси пачками без пиковой нагрузки."""
        now_mono = time.monotonic()
        now_unix = time.time()
        to_warm = []

        for p in self.proxy_urls:
            if self._cooldown_until.get(p, 0.0) > now_mono:
                continue
            sess = self._sessions.get(p)
            # Прогреваем, если токена нет, сменился домен или до истечения осталось < 45 минут
            if (
                not sess
                or sess.get("vk_domain") != config.VK_DOMAIN
                or (sess.get("expired_at", 0) - now_unix) < 2700
            ):
                to_warm.append(p)

        if not to_warm:
            return len(self._sessions)

        for i in range(0, len(to_warm), batch_size):
            chunk = to_warm[i : i + batch_size]
            tasks = [
                asyncio.create_task(
                    self.get_session_for_proxy(http, p, force_refresh=True)
                )
                for p in chunk
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for p, res in zip(chunk, results):
                if isinstance(res, dict):
                    self.mark_success(p)
                else:
                    self.mark_failure(p, cooldown_sec=90.0)
            if i + batch_size < len(to_warm):
                await asyncio.sleep(0.25)

        return len(self._sessions)

    async def token_maintainer_loop(
        self, http: AsyncSession, stop_event: asyncio.Event
    ) -> None:
        """Фоновая задача для режима 24/7: раз в 5 минут проверяет и обновляет истекающие токены."""
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=300.0)
                break
            except asyncio.TimeoutError:
                refreshed_total = await self.prewarm_pool(http, batch_size=10)
                print(
                    f"[TokenMaintainer] Активных прогретых токенов в пуле: {refreshed_total}/{len(self.proxy_urls)}"
                )
