"""Все настройки берутся из переменных окружения (см. .env.example)."""

import os
import re
import shutil
from pathlib import Path


def _str(name: str, default: str) -> str:
    return os.getenv(name, "").strip() or default


def _int(name: str, default: int) -> int:
    return int(_str(name, str(default)))


def _bool(name: str, default: bool) -> bool:
    return _str(name, str(default)).lower() in ("1", "true", "yes", "on")


def _range(name: str, default: str) -> tuple[float, float]:
    low, high = _str(name, default).split(",")
    return float(low), float(high)


VK_DOMAIN = _str("VK_DOMAIN", "vk.ru")
VK_CLIENT_ID = _str("VK_CLIENT_ID", "6287487")
VK_CLIENT_SECRET = _str("VK_CLIENT_SECRET", "")
EXTENDED_USER_INFO = _bool("EXTENDED_USER_INFO", False)

DATA_DIR = Path(_str("DATA_DIR", "data"))
PUBLICS_FILE = str(DATA_DIR / "publics.txt")
PROXIES_FILE = str(DATA_DIR / "proxies.txt")
STATE_FILE = str(DATA_DIR / "post_state.json")
FAILED_BATCHES_FILE = str(DATA_DIR / "failed_batches.v2.jsonl")
PROXY_SCHEME = _str("PROXY_SCHEME", "http")

STORE_URL = _str("STORE_URL", "http://127.0.0.1:9000/store_items")
SEND_TO_COLLECTOR = _bool("SEND_TO_COLLECTOR", True)
# 0 — без лимита
TARGET_ACCEPTED_COUNT = _int("TARGET_ACCEPTED_COUNT", 50) or None

ONLY_LAST_24H = _bool("ONLY_LAST_24H", True)
MIN_MEANINGFUL_CHARS = _int("MIN_MEANINGFUL_CHARS", 7)
SEND_CHUNK_SIZE = _int("SEND_CHUNK_SIZE", 50)

PUBLICS_WORKERS = _int("PUBLICS_WORKERS", 20)
POSTS_WORKERS = _int("POSTS_WORKERS", 50)
POSTS_QUEUE_MAXSIZE = _int("POSTS_QUEUE_MAXSIZE", 1000)
SEND_QUEUE_MAXSIZE = _int("SEND_QUEUE_MAXSIZE", 1000)

DELAY_BETWEEN_PUBLICS = _range("DELAY_BETWEEN_PUBLICS", "0.05,0.2")
DELAY_BETWEEN_POSTS = _range("DELAY_BETWEEN_POSTS", "0.05,0.2")
DAEMON_CYCLE_PAUSE_SEC = _int("DAEMON_CYCLE_PAUSE_SEC", 60)

DEDUP_URL = _str("DEDUP_URL", "https://url-check.exorde.network/v1/check")
DEDUP_BATCH_SIZE = max(1, _int("DEDUP_BATCH_SIZE", 50))
DEDUP_WORKERS = max(1, _int("DEDUP_WORKERS", 5))
DEDUP_HEDGE = max(1, _int("DEDUP_HEDGE", 2))
# сколько раз повторять проверку, прежде чем отложить пачку на диск
DEDUP_ATTEMPTS = max(1, _int("DEDUP_ATTEMPTS", 3))
DEDUP_TIMEOUT_SEC = _int("DEDUP_TIMEOUT_SEC", 10)
# через сколько секунд простоя проверять неполную пачку
DEDUP_FLUSH_SEC = _int("DEDUP_FLUSH_SEC", 2)

MIN_MEMBERS_COUNT = _int("MIN_MEMBERS_COUNT", 15000)
MAX_CANDIDATES_PER_RUN = _int("MAX_CANDIDATES_PER_RUN", 150)

if not VK_CLIENT_SECRET:
    raise SystemExit("Не задан VK_CLIENT_SECRET (см. .env.example)")

# При первом запуске берём стартовый список пабликов из репозитория
DATA_DIR.mkdir(parents=True, exist_ok=True)
_SEED = Path(__file__).resolve().parent.parent / "defaults" / "publics.txt"
if not Path(PUBLICS_FILE).exists() and _SEED.exists():
    shutil.copy(_SEED, PUBLICS_FILE)

EMOJI_PATTERN = re.compile(
    "["
    "\U0001f600-\U0001f64f"
    "\U0001f300-\U0001f5ff"
    "\U0001f680-\U0001f6ff"
    "\U0001f1e0-\U0001f1ff"
    "\U0001f900-\U0001f9ff"
    "\U0001fa00-\U0001fa6f"
    "\U0001fa70-\U0001faff"
    "\U00002702-\U000027b0"
    "\U000024c2-\U0001f251"
    "\U00002600-\U000026ff"
    "\U00002b00-\U00002bff"
    "\U0000fe00-\U0000fe0f"
    "\U0000200d"
    "]+",
    flags=re.UNICODE,
)
