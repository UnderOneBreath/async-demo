"""Ловушка: один блокирующий вызов внутри корутины убивает весь выигрыш asyncio.

Код почти такой же, как в client_async.py. Разница одна: перед запросом
корутина «обрабатывает данные» 0,5 с. По умолчанию это time.sleep —
блокирующий вызов. С флагом --fixed вместо него await asyncio.sleep.

Ожидание при n=10:
  time.sleep          → ~10 × 0,5 + 0,5 ≈ 5,5 с  (корутины идут по очереди)
  await asyncio.sleep →        0,5 + 0,5 ≈ 1,0 с  (все ждут одновременно)

Побочный эффект: пока цикл событий заблокирован, он не забирает уже готовые
ответы, и таймауты срабатывают «ложно». Попробуйте --timeout 3: запросы
упадут, хотя сервер отвечал за 0,5 с.
"""
import argparse
import asyncio
import time

import aiohttp

BASE_URL = "http://127.0.0.1:8080"


async def fetch(session: aiohttp.ClientSession, sem: asyncio.Semaphore, url: str,
                timeout: float, block_s: float, fixed: bool) -> bool:
    if fixed:
        # Правильно: корутина отдаёт управление циклу событий,
        # и пока она «спит», работают остальные.
        await asyncio.sleep(block_s)
    else:
        # ЛОВУШКА: time.sleep останавливает весь поток, а вместе с ним
        # и цикл событий. Ни одна другая корутина не сдвинется с места,
        # пока этот вызов не закончится. То же самое делают requests.get,
        # синхронный драйвер БД, тяжёлые вычисления и т. п.
        time.sleep(block_s)

    async with sem:
        try:
            async with asyncio.timeout(timeout):
                async with session.get(url) as response:
                    await response.read()
                    return response.status == 200
        except (TimeoutError, aiohttp.ClientError):
            return False


async def run_async(n: int, delay_ms: int, limit: int = 100, timeout: float = 10.0,
                    block_ms: int = 500, fixed: bool = False,
                    base_url: str = BASE_URL) -> tuple[int, int, float]:
    url = f"{base_url}/delay?ms={delay_ms}"
    sem = asyncio.Semaphore(limit)
    connector = aiohttp.TCPConnector(limit=limit)
    no_timeout = aiohttp.ClientTimeout(total=None)

    start = time.perf_counter()
    async with aiohttp.ClientSession(connector=connector, timeout=no_timeout) as session:
        async with asyncio.TaskGroup() as tg:
            tasks = [tg.create_task(fetch(session, sem, url, timeout, block_ms / 1000, fixed))
                     for _ in range(n)]
    elapsed = time.perf_counter() - start

    ok = sum(task.result() for task in tasks)
    return ok, n - ok, elapsed


def run(n: int, delay_ms: int, limit: int = 100, timeout: float = 10.0,
        block_ms: int = 500, fixed: bool = False,
        base_url: str = BASE_URL) -> tuple[int, int, float]:
    return asyncio.run(run_async(n, delay_ms, limit, timeout, block_ms, fixed, base_url))


def main() -> None:
    parser = argparse.ArgumentParser(description="Блокирующий вызов внутри корутины")
    parser.add_argument("--n", type=int, default=10, help="число запросов")
    parser.add_argument("--delay-ms", type=int, default=500, help="задержка сервера, мс")
    parser.add_argument("--limit", type=int, default=100, help="лимит семафора")
    parser.add_argument("--timeout", type=float, default=10.0, help="таймаут запроса, с")
    parser.add_argument("--block-ms", type=int, default=500,
                        help="сколько корутина «обрабатывает данные», мс")
    parser.add_argument("--fixed", action="store_true",
                        help="заменить time.sleep на await asyncio.sleep")
    parser.add_argument("--url", default=BASE_URL, help="адрес сервера")
    args = parser.parse_args()

    ok, failed, seconds = run(args.n, args.delay_ms, args.limit, args.timeout,
                              args.block_ms, args.fixed, args.url)
    mode = "async + asyncio.sleep" if args.fixed else "async + time.sleep (ловушка)"
    print(f"[{mode}] n={args.n} ok={ok} failed={failed} "
          f"время={seconds:.2f} с, {args.n / seconds:.1f} запр/с")


if __name__ == "__main__":
    main()
