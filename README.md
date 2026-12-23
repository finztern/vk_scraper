# vk_scraper

Асинхронный сборщик свежих комментариев из открытых пабликов VK с отправкой батчами в HTTP-коллектор.

## Запуск

```bash
cp .env.example .env                              # заполнить VK_CLIENT_SECRET и STORE_URL
cp data/proxies.txt.example data/proxies.txt      # вписать прокси (необязательно)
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
| `post_state.json` | счётчики обработанных постов |
| `failed_batches.jsonl` | батчи, не доставленные в коллектор или ждущие проверки на дубли |

## Структура

```
vkscraper/
  cli.py, config.py, pipeline.py
  vk/        пул прокси и токенов, вызовы API
  collect/   обход стен, разбор комментариев, поиск пабликов
  storage/   состояние, дедуп URL и отправка в коллектор
```

## Тесты

```bash
pip install -r requirements.txt pytest && python -m pytest
```
