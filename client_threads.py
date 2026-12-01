"""Клиент на потоках: тот же requests, но запросы идут параллельно в пуле потоков."""
import argparse
import time
from concurrent.futures import ThreadPoolExecutor

import requests

BASE_URL = "http://127.0.0.1:8080"


def make_url(base_url: str, i: int, delay_ms: int, fail_every: int) -> str:
    url = f"{base_url}/delay?ms={delay_ms}"
    if fail_every and (i + 1) % fail_every == 0:
        url += "&status=500"
    return url


def fetch(url: str, timeout: float) -> bool:
    try:
        response = requests.get(url, timeout=timeout)
        return response.status_code == 200
    except requests.RequestException:
        return False


def run(n: int, delay_ms: int, workers: int = 100, timeout: float = 5.0,
        fail_every: int = 0, base_url: str = BASE_URL) -> tuple[int, int, float]:
    """Возвращает (успешных, неудачных, секунд)."""
    urls = [make_url(base_url, i, delay_ms, fail_every) for i in range(n)]
    start = time.perf_counter()
    # GIL здесь не мешает: пока поток ждёт ответа по сети, он отпускает GIL,
    # и другие потоки работают. Но каждый поток — это настоящий поток ОС
    # со своим стеком, поэтому тысячи потоков обходятся дорого.
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(fetch, urls, [timeout] * n))
    elapsed = time.perf_counter() - start
    ok = sum(results)
    return ok, n - ok, elapsed


def print_summary(mode: str, n: int, ok: int, failed: int, seconds: float) -> None:
    print(f"[{mode}] n={n} ok={ok} failed={failed} "
          f"время={seconds:.2f} с, {n / seconds:.1f} запр/с")


def main() -> None:
    parser = argparse.ArgumentParser(description="Клиент на потоках (requests + ThreadPoolExecutor)")
    parser.add_argument("--n", type=int, default=10, help="число запросов")
    parser.add_argument("--delay-ms", type=int, default=500, help="задержка сервера, мс")
    parser.add_argument("--workers", type=int, default=100, help="число потоков")
    parser.add_argument("--timeout", type=float, default=5.0, help="таймаут запроса, с")
    parser.add_argument("--fail-every", type=int, default=0,
                        help="каждый K-й запрос получает ошибку 500 (0 — выкл.)")
    parser.add_argument("--url", default=BASE_URL, help="адрес сервера")
    args = parser.parse_args()

    ok, failed, seconds = run(args.n, args.delay_ms, args.workers, args.timeout,
                              args.fail_every, args.url)
    print_summary(f"threads x{args.workers}", args.n, ok, failed, seconds)


if __name__ == "__main__":
    main()
