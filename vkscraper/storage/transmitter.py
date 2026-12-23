import asyncio
import os
import aiohttp

import orjson

from vkscraper import config
from vkscraper.storage.dedup import UrlDeduplicator


class BatchTransmitter:
    """
    Высокоскоростной отправщик батчей в локальный коллектор через aiohttp (Keep-Alive):
    - не тратит ресурсы curl_cffi и браузерных TLS-отпечатков на локальную сеть;
    - парсит ответ {"results": {"to_gpu": N}};
    - при сбое сохраняет неотправленный батч на диск и доотправляет позже.
    """

    def __init__(self, store_url: str = config.STORE_URL, send_enabled: bool = True):
        self.store_url = store_url
        self.send_enabled = send_enabled
        self._session: aiohttp.ClientSession | None = None

    async def __aenter__(self) -> "BatchTransmitter":
        if self.send_enabled and self._session is None:
            connector = aiohttp.TCPConnector(limit=10, keepalive_timeout=60)
            timeout = aiohttp.ClientTimeout(total=15)
            self._session = aiohttp.ClientSession(connector=connector, timeout=timeout)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def send_batch(self, buffer: list[dict], save_on_fail: bool = True) -> int | None:
        """Число принятых (to_gpu); при save_on_fail=False и сбое доставки — None."""
        if not buffer:
            return 0

        if not self.send_enabled:
            print(f"  [DRY-RUN] Собрано {len(buffer)} комм. (отправка отключена)")
            return len(buffer)

        if self._session is None:
            connector = aiohttp.TCPConnector(limit=10, keepalive_timeout=60)
            self._session = aiohttp.ClientSession(
                connector=connector, timeout=aiohttp.ClientTimeout(total=15)
            )

        payload_bytes = orjson.dumps(buffer)
        for attempt in range(1, 3):
            try:
                async with self._session.post(
                    self.store_url,
                    data=payload_bytes,
                    headers={"Content-Type": "application/json"},
                ) as res:
                    resp_bytes = await res.read()
                    resp_text = resp_bytes.decode("utf-8", errors="replace")
                    print(
                        f"  [>>] Отправлено {len(buffer)} комм. -> HTTP {res.status}: {resp_text}"
                    )
                    if res.status == 200:
                        resp_json = orjson.loads(resp_bytes)
                        results_obj = resp_json.get("results") or {}
                        accepted = results_obj.get("to_gpu", resp_json.get("to_gpu", 0))
                        return int(accepted)
            except Exception as e:
                print(
                    f"  [!] Попытка {attempt}/2 отправки на store_items не удалась: {e}"
                )
                await asyncio.sleep(0.5)

        if save_on_fail:
            self._save_failed_batch(payload_bytes)
            return 0
        return None

    def save_for_later(self, batch: list[dict]) -> None:
        """Откладывает непроверенную пачку: перед отправкой она пройдёт дедуп."""
        if self.send_enabled:
            self._save_failed_batch(orjson.dumps(batch))

    def _save_failed_batch(self, payload_bytes: bytes) -> None:
        try:
            with open(config.FAILED_BATCHES_FILE, "ab") as f:
                f.write(payload_bytes + b"\n")
            print(f"  [!] Батч сохранён в резервный файл {config.FAILED_BATCHES_FILE}")
        except Exception as e:
            print(f"  [!] Не удалось сохранить резервный батч: {e}")

    async def flush_failed_batches(self, deduplicator: UrlDeduplicator) -> int:
        """Доотправляет сохранённые батчи, заново проверяя каждый на дубли."""
        tmp_file = config.FAILED_BATCHES_FILE + ".processing"
        if not self.send_enabled:
            return 0
        # .processing остаётся после прерванного запуска: сначала разбираем его
        if not os.path.exists(tmp_file):
            try:
                os.replace(config.FAILED_BATCHES_FILE, tmp_file)
            except OSError:
                return 0

        total_recovered = 0
        still_failed: list[bytes] = []

        check_available = True

        with open(tmp_file, "rb") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                batch = orjson.loads(line)
                duplicates = (
                    await deduplicator.find_duplicates([it["url"] for it in batch])
                    if check_available
                    else None
                )
                if duplicates is None:
                    # API недоступен: остальное тоже оставляем до следующего прохода
                    check_available = False
                    still_failed.append(line)
                    continue
                batch = [it for it in batch if it["url"] not in duplicates]
                if not batch:
                    continue
                line = orjson.dumps(batch)
                acc = await self.send_batch(batch, save_on_fail=False)
                if acc is not None:
                    total_recovered += acc
                else:
                    still_failed.append(line)

        os.remove(tmp_file)
        if still_failed:
            with open(config.FAILED_BATCHES_FILE, "ab") as f:
                for line in still_failed:
                    f.write(line + b"\n")

        if total_recovered:
            print(
                f"[Transmitter] Восстановлено из резерва и принято: {total_recovered} комм."
            )
        return total_recovered
