# vk_scraper

Асинхронный сборщик свежих комментариев из открытых пабликов VK с отправкой батчами в HTTP-коллектор.

## Запуск

```bash
cp .env.example .env                              # заполнить VK_CLIENT_SECRET и STORE_URL
cp data/proxies.txt.example data/proxies.txt      # вписать прокси (обязательно)
docker compose up -d --build
docker compose logs -f
```

`VK_CLIENT_SECRET` — секрет веб-клиента VK (`client_id` 6287487), его видно в запросе `get_anonym_token` в DevTools.

Разовые запуски:

```bash
docker compose run --rm vk-scraper --dry-run                      # без отправки
docker compose run --rm vk-scraper --limit 200                    # один круг с лимитом
docker compose run --rm vk-scraper https://vk.ru/wall-1_2         # конкретный пост
```

## Настройка

Все параметры — в `.env`, описания в `.env.example`. После изменений: `docker compose up -d`.

Коллектор на хосте доступен как `host.docker.internal`. На Linux он должен слушать не только `127.0.0.1`
(например, `0.0.0.0` за файрволом или адрес docker-моста). Иначе добавьте сервису `network_mode: host`
и укажите `STORE_URL=http://127.0.0.1:9000/store_items`.

## Данные (`./data`, не коммитится)

| Файл | Назначение |
|---|---|
| `proxies.txt` | прокси |
| `publics.txt` | список пабликов, создаётся из `defaults/publics.txt` и пополняется сам |
| `failed_batches.v2.jsonl` | батчи, не доставленные в коллектор или ждущие проверки на дубли |

## Формат item для Exorde

`domain` и host в `url` всегда `vk.ru` (независимо от `VK_DOMAIN`), поле `platform` не отправляется,
`author` — сырой `from_id` строкой. Сборщик отправляет только комментарии, посты не отправляются.

Комментарий (`owner=-123456`, `post=789`, `comment=4567`):

```json
{
  "url": "https://vk.ru/wall-123456_789?reply=4567",
  "domain": "vk.ru",
  "external_id": "-123456_789:reply:4567",
  "external_parent_id": "-123456_789"
}
```

Пост:

```json
{
  "url": "https://vk.ru/wall-123456_789",
  "domain": "vk.ru",
  "external_id": "-123456_789",
  "external_parent_id": null
}
```

У ответа в ветке к `url` добавляется `&thread={root_id}`, а `external_parent_id` равен
`-123456_789:reply:{id родительского комментария}`.

**При обновлении:** старый `data/failed_batches.jsonl` содержит item в прежнем формате и больше не
досылается, его можно удалить.

## Дедуп

Дубли определяет только Exorde pre-check API, запросы к нему идут строго через прокси: без
`data/proxies.txt` сборщик не запустится. Локальной истории постов и комментариев нет, каждый проход
заново собирает всё свежее. Старый `data/post_state.json` больше не читается.

## Структура

```
vkscraper/
  cli.py, config.py, pipeline.py
  vk/        пул прокси и токенов, вызовы API
  collect/   обход стен, разбор комментариев, поиск пабликов
  storage/   дедуп URL и отправка в коллектор
```

## Тесты

```bash
pip install -r requirements.txt pytest && python -m pytest
```
