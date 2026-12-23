import asyncio
import contextlib
import signal
import sys
import time
from curl_cffi.requests import AsyncSession

try:
    import uvloop

    uvloop.install()
except ImportError:
    pass

from vkscraper import config
from vkscraper.pipeline import run_pipeline_pass
from vkscraper.collect.discovery import discoverer
from vkscraper.storage.dedup import UrlDeduplicator
from vkscraper.storage.state import state_tracker
from vkscraper.storage.transmitter import BatchTransmitter
from vkscraper.vk.api import proxy_manager


def parse_cli_args(args: list[str]) -> tuple[bool, bool, list[str]]:
    dry_run = False
    daemon = False
    url_args = []
    i = 0
    while i < len(args):
        arg = args[i]
        if arg == "--dry-run":
            dry_run = True
        elif arg == "--daemon":
            daemon = True
        elif arg == "--domain" and i + 1 < len(args):
            dom = args[i + 1].strip().lower()
            if dom in ("vk.ru", "vk.com"):
                config.VK_DOMAIN = dom
            else:
                raise ValueError("Домен должен быть vk.ru или vk.com")
            i += 1
        elif arg == "--limit" and i + 1 < len(args):
            config.TARGET_ACCEPTED_COUNT = int(args[i + 1])
            i += 1
        elif not arg.startswith("--"):
            url_args.append(arg)
        i += 1
    return dry_run, daemon, url_args


async def async_main():
    dry_run, daemon, url_args = parse_cli_args(sys.argv[1:])
    send_enabled = config.SEND_TO_COLLECTOR and not dry_run
    target_limit = config.TARGET_ACCEPTED_COUNT
    state_tracker.persist = not dry_run

    # docker stop шлёт SIGTERM: отменяем задачу, чтобы отработал finally и сохранил состояние
    loop = asyncio.get_running_loop()
    main_task = asyncio.current_task()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, main_task.cancel)

    print(f"Активный домен ВК: {config.VK_DOMAIN}")
    print(
        f"Режим extended (профили юзеров): {'ВКЛЮЧЕН' if config.EXTENDED_USER_INFO else 'ВЫКЛЮЧЕН (экономия трафика)'}"
    )
    print(
        f"Отправка в коллектор ({config.STORE_URL}): {'ВКЛЮЧЕНА' if send_enabled else 'ВЫКЛЮЧЕН (dry-run)'}"
    )
    print(f"Режим работы: {'24/7 DAEMON' if daemon else 'ОДИНОЧНЫЙ ПРОГОН'}")
    print(
        f"Лимит принятых комментариев (to_gpu): {target_limit if target_limit is not None else 'БЕЗ ЛИМИТА'}\n"
    )

    max_clients = config.PUBLICS_WORKERS + config.POSTS_WORKERS + 20
    async with (
        AsyncSession(impersonate="chrome131", max_clients=max_clients) as http,
        BatchTransmitter(config.STORE_URL, send_enabled) as transmitter,
        (
            UrlDeduplicator(proxy_manager.proxy_urls)
            if config.DEDUP_ENABLED
            else contextlib.nullcontext()
        ) as deduplicator,
    ):
        t_warm = time.perf_counter()
        print("[Prewarm] Прогреваю пул токенов для прокси...")
        warmed = await proxy_manager.prewarm_pool(
            http, min_ready=(len(proxy_manager.proxy_urls) + 1) // 2
        )
        print(
            f"[Prewarm] Готово за {time.perf_counter() - t_warm:.2f} сек! Активных токенов: {warmed}/{len(proxy_manager.proxy_urls)}, остальные в фоне\n"
        )

        global_stop = asyncio.Event()
        maintainer_task = None
        if daemon:
            maintainer_task = asyncio.create_task(
                proxy_manager.token_maintainer_loop(http, global_stop)
            )

        cycle_num = 0
        try:
            while True:
                cycle_num += 1
                if daemon:
                    print(f"\n================ ЦИКЛ #{cycle_num} ================")

                await run_pipeline_pass(
                    http, transmitter, target_limit, url_args, deduplicator
                )

                if not url_args:
                    print("\n[Discovery] Запускаю поиск и проверку новых пабликов...")
                    await discoverer.run_discovery_cycle(http, queries_per_run=4)

                if not daemon:
                    break

                print(
                    f"\n[Daemon] Пауза {config.DAEMON_CYCLE_PAUSE_SEC} сек перед следующим кругом..."
                )
                await asyncio.sleep(config.DAEMON_CYCLE_PAUSE_SEC)
        finally:
            global_stop.set()
            if maintainer_task:
                maintainer_task.cancel()
                await asyncio.gather(maintainer_task, return_exceptions=True)
            await proxy_manager.close()
            state_tracker.save()


def main() -> None:
    try:
        asyncio.run(async_main())
    except (KeyboardInterrupt, asyncio.CancelledError):
        state_tracker.save()
        print("\nОстановка по сигналу. Состояние сохранено.")
