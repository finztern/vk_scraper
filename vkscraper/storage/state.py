import os
import threading
import time

import orjson

from vkscraper import config

STATE_TTL_SEC = 26 * 3600  # чуть больше 24-часового окна


class PostStateTracker:
    """
    Лёгкий файловый трекер счётчиков комментариев (без БД):
    - пропускает посты, где comments.count не вырос с прошлого прохода;
    - сохраняет состояние на диск через orjson, переживая перезапуски.
    """

    def __init__(self, filepath: str = config.STATE_FILE):
        self.filepath = filepath
        self._lock = threading.Lock()
        # Формат: { "owner_post": [last_comments_count, last_seen_unix_ts] }
        self._data: dict[str, list[int]] = {}
        self._dirty = False
        self.persist = True  # False в dry-run: не помечать посты на диске
        self.load()

    def load(self) -> None:
        if not os.path.exists(self.filepath):
            return
        try:
            with open(self.filepath, "rb") as f:
                raw = f.read()
            if not raw:
                return
            loaded = orjson.loads(raw)

            now = int(time.time())
            # Сразу отбрасываем устаревшие посты старше 26 часов
            self._data = {
                k: v
                for k, v in loaded.items()
                if isinstance(v, list) and len(v) == 2 and (now - v[1]) <= STATE_TTL_SEC
            }
            print(
                f"[State] Загружено активных постов из {self.filepath}: {len(self._data)}"
            )
        except Exception as e:
            print(
                f"[State] Не удалось прочитать {self.filepath}, начинаю с чистого листа: {e}"
            )
            self._data = {}

    def check_and_get_delta(self, post_key: str, current_count: int) -> int:
        """
        Проверяет, выросло ли число комментариев под постом.
        Возвращает:
          0 — новых комментариев нет (пост можно пропустить);
         >0 — сколько новых комментариев появилось с прошлого раза.
        """
        with self._lock:
            entry = self._data.get(post_key)
            if entry is None:
                # Новый пост — возвращаем всё текущее количество (минимум 1, если ветка открыта)
                return max(1, current_count)

            prev_count = entry[0]
            if current_count <= prev_count:
                return 0

            return current_count - prev_count

    def mark_processed(self, post_key: str, current_count: int) -> None:
        """Обновляет счётчик комментариев поста после его успешного опроса."""
        with self._lock:
            self._data[post_key] = [current_count, int(time.time())]
            self._dirty = True

    def save(self) -> None:
        """Атомарно сохраняет состояние на диск."""
        with self._lock:
            if not self._dirty or not self.persist:
                return
            now = int(time.time())
            cleaned = {
                k: v for k, v in self._data.items() if (now - v[1]) <= STATE_TTL_SEC
            }
            self._data = cleaned

            payload = orjson.dumps(cleaned)

            tmp_path = self.filepath + ".tmp"
            try:
                with open(tmp_path, "wb") as f:
                    f.write(payload)
                os.replace(tmp_path, self.filepath)
                self._dirty = False
            except Exception as e:
                print(f"[State] Ошибка сохранения {self.filepath}: {e}")


state_tracker = PostStateTracker()
