import os
import tempfile
import time

os.environ.setdefault("VK_CLIENT_SECRET", "test")
os.environ.setdefault("DATA_DIR", tempfile.mkdtemp())

from vkscraper.collect.mapper import parse_comments_response, parse_post_url


def test_parse_post_url():
    assert parse_post_url("https://vk.ru/wall-1_2") == (-1, 2)


def test_parse_comments_filters_short_text():
    base = {"owner_id": -1, "post_id": 2, "from_id": 5, "date": int(time.time()) - 60}
    items, deep = parse_comments_response(
        {"items": [{**base, "id": 3, "text": "нормальный комментарий"}, {**base, "id": 4, "text": "ок"}]}
    )
    assert [i["external_id"] for i in items] == ["-1_3"]
    assert deep == []
