import asyncio
import os
import tempfile
import time

import pytest

os.environ.setdefault("VK_CLIENT_SECRET", "test")
os.environ.setdefault("DATA_DIR", tempfile.mkdtemp())

from vkscraper import config, pipeline
from vkscraper.storage.dedup import UrlDeduplicator


def test_hedge_survives_one_failure():
    async def run():
        dedup = UrlDeduplicator(["a", "b"])
        used = []

        async def request(urls, proxy):
            used.append(proxy)
            if proxy == "a":
                raise RuntimeError("boom")
            await asyncio.sleep(0.01)
            return {"u1"}

        dedup._request = request
        assert await dedup.find_duplicates(["u1", "u2"]) == {"u1"}
        assert used == ["a", "b"]

    asyncio.run(run())


def test_pipeline_filters_in_batches(monkeypatch):
    sizes, sent = [], []

    class Dedup:
        async def find_duplicates(self, urls):
            sizes.append(len(urls))
            await asyncio.sleep(0.01)
            return {u for u in urls if u.endswith("reply=1")}

    class Transmitter:
        async def flush_failed_batches(self, deduplicator):
            return 0

        async def send_batch(self, batch):
            sent.extend(batch)
            return len(batch)

    async def fetch(http, **kwargs):
        base = {"owner_id": -1, "post_id": 2, "from_id": 5, "date": int(time.time()) - 60}
        return {
            "count": 120,
            "items": [
                {**base, "id": i, "text": "нормальный комментарий"}
                for i in range(1, 121)
            ],
        }

    monkeypatch.setattr(pipeline, "fetch_raw_comments", fetch)
    monkeypatch.setattr(config, "DEDUP_BATCH_SIZE", 50)
    monkeypatch.setattr(config, "DEDUP_FLUSH_SEC", 1)
    monkeypatch.setattr(config, "POSTS_WORKERS", 2)

    asyncio.run(
        pipeline.run_pipeline_pass(
            None, Transmitter(), None, ["https://vk.ru/wall-1_2"], Dedup()
        )
    )
    assert len(sent) == 119
    assert sum(sizes) == 120 and max(sizes) == 50


def test_unchecked_items_are_never_sent(monkeypatch, tmp_path):
    from vkscraper.storage.transmitter import BatchTransmitter

    path = tmp_path / "failed.jsonl"
    monkeypatch.setattr(config, "FAILED_BATCHES_FILE", str(path))

    class Dedup:
        result = None

        async def find_duplicates(self, urls):
            return self.result

    async def run():
        sent = []
        transmitter, dedup = BatchTransmitter(), Dedup()

        async def send_batch(batch, save_on_fail=True):
            sent.extend(batch)
            return len(batch)

        transmitter.send_batch = send_batch
        transmitter.save_for_later([{"url": "u1"}, {"url": "u2"}])

        await transmitter.flush_failed_batches(dedup)
        assert sent == [] and path.exists()

        dedup.result = {"u1"}
        await transmitter.flush_failed_batches(dedup)
        assert sent == [{"url": "u2"}] and not path.exists()

    asyncio.run(run())


def test_dedup_requires_proxy():
    with pytest.raises(SystemExit):
        UrlDeduplicator(["DIRECT"])
