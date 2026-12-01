"""Асинхронный клиент: aiohttp + TaskGroup + Semaphore + asyncio.timeout.

Флаг --client httpx переключает на httpx.AsyncClient — для сравнения
библиотек (см. раздел «Эксперимент» в README).
"""
import argparse
import asyncio
import time

import aiohttp
import httpx

BASE_URL = "http://127.0.0.1:8080"


def make_url(base_url: str, i: int, delay_ms: int, fail_every: int) -> str:
    url = f"{base_url}/delay?ms={delay_ms}"
    if fail_every and (i + 1) % fail_every == 0:
        url += "&status=500"
    return url


async def fetch_aiohttp(session: aiohttp.ClientSession, sem: asyncio.Semaphore,
                        url: str, timeout: float) -> bool:
    # Семафор ограничивает число запросов «в полёте». Без него все n
    # корутин стартуют разом: на 10 000 запросах это 10 000 соединений,
    # и сервер (или чужой API) нас просто забанит.
    async with sem:
        try:
            # Таймаут включается ПОСЛЕ входа в семафор: время ожидания
            # своей очереди не должно считаться временем запроса.
            async with asyncio.timeout(timeout):
                async with session.get(url) as response:
                    await response.read()
                    return response.status == 200
        except (TimeoutError, aiohttp.ClientError):
            # Исключение не выпускаем наружу: в TaskGroup упавшая задача
            # отменила бы все остальные, и прогон оборвался бы целиком.
            return False


async def fetch_httpx(client: httpx.AsyncClient, sem: asyncio.Semaphore,
                      url: str, timeout: float) -> bool:
    # Та же логика, что и выше, — отличается только библиотека.
    async with sem:
        try:
            async with asyncio.timeout(timeout):
                response = await client.get(url)
            return response.status_code == 200
        except (TimeoutError, httpx.HTTPError):
            return False


async def run_async(n: int, delay_ms: int, limit: int = 100, timeout: float = 5.0,
                    fail_every: int = 0, base_url: str = BASE_URL,
                    client: str = "aiohttp") -> tuple[int, int, float]:
    urls = [make_url(base_url, i, delay_ms, fail_every) for i in range(n)]
    sem = asyncio.Semaphore(limit)

    start = time.perf_counter()
    if client == "aiohttp":
        # У aiohttp свой лимит соединений (по умолчанию 100). Выставляем его
        # равным limit, чтобы параллельность ограничивал именно наш семафор.
        # total=None: за время отвечает asyncio.timeout, а не встроенный таймаут.
        connector = aiohttp.TCPConnector(limit=limit)
        no_timeout = aiohttp.ClientTimeout(total=None)
        async with aiohttp.ClientSession(connector=connector, timeout=no_timeout) as session:
            # TaskGroup дожидается всех задач при выходе из блока
            # и не даёт задачам «потеряться» без await.
            async with asyncio.TaskGroup() as tg:
                tasks = [tg.create_task(fetch_aiohttp(session, sem, url, timeout)) for url in urls]
    else:
        # Пул httpx без ограничений (по умолчанию максимум 100 соединений),
        # чтобы сравнивать сами библиотеки, а не их настройки по умолчанию.
        limits = httpx.Limits(max_connections=None, max_keepalive_connections=None)
        async with httpx.AsyncClient(limits=limits, timeout=None) as http:
            async with asyncio.TaskGroup() as tg:
                tasks = [tg.create_task(fetch_httpx(http, sem, url, timeout)) for url in urls]
    elapsed = time.perf_counter() - start

    ok = sum(task.result() for task in tasks)
    return ok, n - ok, elapsed


def run(n: int, delay_ms: int, limit: int = 100, timeout: float = 5.0,
        fail_every: int = 0, base_url: str = BASE_URL,
        client: str = "aiohttp") -> tuple[int, int, float]:
    """Обычная функция-обёртка, чтобы benchmark.py вызывал все клиенты одинаково."""
    return asyncio.run(run_async(n, delay_ms, limit, timeout, fail_every, base_url, client))


def print_summary(mode: str, n: int, ok: int, failed: int, seconds: float) -> None:
    print(f"[{mode}] n={n} ok={ok} failed={failed} "
          f"время={seconds:.2f} с, {n / seconds:.1f} запр/с")


def main() -> None:
    parser = argparse.ArgumentParser(description="Асинхронный клиент (aiohttp или httpx + asyncio)")
    parser.add_argument("--n", type=int, default=10, help="число запросов")
    parser.add_argument("--delay-ms", type=int, default=500, help="задержка сервера, мс")
    parser.add_argument("--limit", type=int, default=100, help="лимит семафора")
    parser.add_argument("--timeout", type=float, default=5.0, help="таймаут запроса, с")
    parser.add_argument("--fail-every", type=int, default=0,
                        help="каждый K-й запрос получает ошибку 500 (0 — выкл.)")
    parser.add_argument("--client", choices=("aiohttp", "httpx"), default="aiohttp",
                        help="HTTP-библиотека")
    parser.add_argument("--url", default=BASE_URL, help="адрес сервера")
    args = parser.parse_args()

    ok, failed, seconds = run(args.n, args.delay_ms, args.limit, args.timeout,
                              args.fail_every, args.url, args.client)
    print_summary(f"async {args.client} limit={args.limit}", args.n, ok, failed, seconds)


if __name__ == "__main__":
    main()
