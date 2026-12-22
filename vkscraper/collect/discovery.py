import asyncio
import os
import random
import re
import threading
from curl_cffi.requests import AsyncSession

from vkscraper import config
from vkscraper.vk.api import vk_api_post

# Базовый словарь тем для автоматического поиска крупных открытых пабликов
DEFAULT_SEARCH_QUERIES = [
    "новости",
    "игры",
    "кино",
    "фильмы",
    "музыка",
    "технологии",
    "наука",
    "авто",
    "спорт",
    "футбол",
    "юмор",
    "мемы",
    "книги",
    "история",
    "путешествия",
    "еда",
    "рецепты",
    "психология",
    "дизайн",
    "бизнес",
    "криптовалюта",
    "инвестиции",
    "аниме",
    "сериалы",
    "компьютеры",
    "гаджеты",
    "космос",
    "природа",
    "животные",
    "искусство",
    "культура",
    "образование",
]



class PublicsAutoDiscoverer:
    """
    Потокобезопасный автопополнитель базы пабликов (publics.txt):
    - собирает кандидатов из репостов (copy_history) при обходе ленты;
    - ищет новые сообщества через groups.search по ключевым словам;
    - фильтрует только открытые крупные паблики и дописывает в publics.txt.
    """

    def __init__(self, publics_file: str = config.PUBLICS_FILE):
        self.publics_file = publics_file
        self._known_ids: set[int] = set()
        self._known_slugs: set[str] = set()
        self._candidate_ids: set[int] = set()
        self._file_lock = threading.Lock()
        self._reload_known_from_file()

    def _reload_known_from_file(self) -> None:
        if not os.path.exists(self.publics_file):
            return
        with open(self.publics_file, "r", encoding="utf-8") as f:
            for line in f:
                cleaned = line.strip().split("?")[0].rstrip("/")
                if not cleaned or cleaned.startswith("#"):
                    continue
                cleaned = re.sub(r"^https?://(?:m\.)?vk\.(?:ru|com)/", "", cleaned)
                m = re.fullmatch(r"(?:club|public)(\d+)", cleaned)
                if m:
                    self._known_ids.add(int(m.group(1)))
                else:
                    self._known_slugs.add(cleaned.lower())

    def add_repost_candidate(self, from_owner_id: int) -> None:
        """Регистрирует ID паблика из репоста (owner_id < 0) для последующей проверки."""
        if from_owner_id < 0:
            group_id = abs(from_owner_id)
            if group_id not in self._known_ids:
                self._candidate_ids.add(group_id)

    def _append_new_publics(self, new_entries: list[str]) -> int:
        if not new_entries:
            return 0
        with self._file_lock:
            self._reload_known_from_file()
            actually_new = []
            for entry in new_entries:
                m = re.fullmatch(r"club(\d+)", entry)
                if m:
                    gid = int(m.group(1))
                    if gid not in self._known_ids:
                        self._known_ids.add(gid)
                        actually_new.append(entry)

            if actually_new:
                with open(self.publics_file, "a", encoding="utf-8") as f:
                    for item in actually_new:
                        f.write(f"\n{item}")
            return len(actually_new)

    async def validate_and_save_candidates(
        self, http: AsyncSession, group_ids: list[int]
    ) -> int:
        """Проверяет список ID групп через groups.getById и сохраняет подходящие."""
        if not group_ids:
            return 0

        valid_entries = []
        # groups.getById принимает до 500 ID за один запрос
        for i in range(0, len(group_ids), 200):
            chunk = group_ids[i : i + 200]
            params = {
                "group_ids": ",".join(str(gid) for gid in chunk),
                "fields": "members_count,wall,can_post,is_closed",
            }
            data = await vk_api_post(http, "groups.getById", params)
            resp_obj = data.get("response")
            # В новых версиях API ответ лежит в response.groups, в старых — прямо в response
            if isinstance(resp_obj, dict):
                groups = resp_obj.get("groups") or []
            elif isinstance(resp_obj, list):
                groups = resp_obj
            else:
                groups = []

            for grp in groups:
                gid = grp.get("id")
                is_closed = grp.get("is_closed", 1)
                members = grp.get("members_count", 0)
                wall_mode = grp.get("wall", 0)
                screen_name = (grp.get("screen_name") or "").lower()

                if (
                    gid
                    and is_closed == 0
                    and wall_mode != 0
                    and members >= config.MIN_MEMBERS_COUNT
                    and gid not in self._known_ids
                    and screen_name not in self._known_slugs
                ):
                    valid_entries.append(f"club{gid}")

        added = self._append_new_publics(valid_entries)
        if added:
            print(
                f"[Discovery] В {self.publics_file} добавлено новых пабликов: +{added}"
            )
        return added

    async def run_discovery_cycle(
        self, http: AsyncSession, queries_per_run: int = 3
    ) -> int:
        """
        Выполняет один цикл автопополнения:
        1. Проверяет накопленных кандидатов из репостов.
        2. Ищет новые паблики через groups.search по случайным темам.
        """
        candidates = set()

        # 1. Забираем кандидатов из репостов
        while self._candidate_ids and len(candidates) < config.MAX_CANDIDATES_PER_RUN:
            candidates.add(self._candidate_ids.pop())

        # 2. Добираем кандидатов через groups.search
        chosen_queries = random.sample(
            DEFAULT_SEARCH_QUERIES, k=min(queries_per_run, len(DEFAULT_SEARCH_QUERIES))
        )
        for q in chosen_queries:
            params = {
                "q": q,
                "type": "page,group",
                "sort": "6",  # Сортировка по количеству участников
                "count": "50",
            }
            data = await vk_api_post(http, "groups.search", params)
            items = (data.get("response") or {}).get("items", [])
            for grp in items:
                gid = grp.get("id")
                if gid and grp.get("is_closed", 1) == 0 and gid not in self._known_ids:
                    candidates.add(gid)
            await asyncio.sleep(random.uniform(0.2, 0.5))

        if not candidates:
            return 0

        return await self.validate_and_save_candidates(
            http, list(candidates)[:config.MAX_CANDIDATES_PER_RUN]
        )


discoverer = PublicsAutoDiscoverer()
