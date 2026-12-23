import os
import tempfile
import time

import pytest

os.environ.setdefault("VK_CLIENT_SECRET", "test")
os.environ.setdefault("DATA_DIR", tempfile.mkdtemp())

from vkscraper import config
from vkscraper.collect.mapper import (
    map_single_comment,
    parse_comments_response,
    parse_post_url,
)


def test_parse_post_url():
    assert parse_post_url("https://vk.ru/wall-1_2") == (-1, 2)


def test_parse_comments_filters_short_text():
    base = {"owner_id": -1, "post_id": 2, "from_id": 5, "date": int(time.time()) - 60}
    items, deep = parse_comments_response(
        {"items": [{**base, "id": 3, "text": "нормальный комментарий"}, {**base, "id": 4, "text": "ок"}]}
    )
    assert [i["external_id"] for i in items] == ["-1_2:reply:3"]
    assert deep == []


def _comment(**extra):
    return {
        "owner_id": -1,
        "post_id": 2,
        "id": 3,
        "from_id": -5,
        "date": int(time.time()) - 60,
        "text": "нормальный комментарий",
        **extra,
    }


def test_comment_exorde_format(monkeypatch):
    monkeypatch.setattr(config, "VK_DOMAIN", "vk.com")
    item = map_single_comment(_comment(), {}, {})
    assert item["url"] == "https://vk.ru/wall-1_2?reply=3"
    assert item["domain"] == "vk.ru"
    assert item["external_id"] == "-1_2:reply:3"
    assert item["external_parent_id"] == "-1_2"
    assert item["author"] == "-5"
    assert "platform" not in item


@pytest.mark.parametrize(
    "extra, root, parent",
    [
        ({}, 10, "-1_2:reply:10"),
        ({"reply_to_comment": 11}, 10, "-1_2:reply:11"),
        ({"reply_to_comment": 11}, None, "-1_2:reply:11"),
        ({}, 3, "-1_2"),
    ],
)
def test_thread_parent(extra, root, parent):
    item = map_single_comment(_comment(**extra), {}, {}, root_thread_id=root)
    assert item["external_id"] == "-1_2:reply:3"
    assert item["external_parent_id"] == parent
    assert ("&thread=10" in item["url"]) == (root == 10)
