"""Синхронный клиент: запросы строго по очереди."""
import argparse
import time

import requests

# 127.0.0.1, а не localhost: на Windows localhost сначала пробует IPv6 (::1),
# и каждое соединение может «терять» до пары секунд — замеры будут врать.
BASE_URL = "http://127.0.0.1:8080"


def make_url(base_url: str, i: int, delay_ms: int, fail_every: int) -> str:
    url = f"{base_url}/delay?ms={delay_ms}"
    # Каждый fail_every-й запрос просит у сервера ошибку 500 —
    # детерминированно, чтобы прогоны были воспроизводимы.
    if fail_every and (i + 1) % fail_every == 0:
        url += "&status=500"
    return url


def fetch(url: str, timeout: float) -> bool:
    # Ошибка одного запроса не должна ронять весь прогон:
    # возвращаем False и считаем его неудачным.
    try:
        response = requests.get(url, timeout=timeout)
        return response.status_code == 200
    except requests.RequestException:
        return False


def run(n: int, delay_ms: int, timeout: float = 5.0, fail_every: int = 0,
        base_url: str = BASE_URL) -> tuple[int, int, float]:
    """Возвращает (успешных, неудачных, секунд)."""
    urls = [make_url(base_url, i, delay_ms, fail_every) for i in range(n)]
    start = time.perf_counter()
    # Пока ждём ответ, процессор простаивает: следующий запрос
    # не начнётся, пока не закончится предыдущий.
    results = [fetch(url, timeout) for url in urls]
    elapsed = time.perf_counter() - start
    ok = sum(results)
    return ok, n - ok, elapsed


def print_summary(mode: str, n: int, ok: int, failed: int, seconds: float) -> None:
    print(f"[{mode}] n={n} ok={ok} failed={failed} "
          f"время={seconds:.2f} с, {n / seconds:.1f} запр/с")


def main() -> None:
    parser = argparse.ArgumentParser(description="Синхронный клиент (requests)")
    parser.add_argument("--n", type=int, default=10, help="число запросов")
    parser.add_argument("--delay-ms", type=int, default=500, help="задержка сервера, мс")
    parser.add_argument("--timeout", type=float, default=5.0, help="таймаут запроса, с")
    parser.add_argument("--fail-every", type=int, default=0,
                        help="каждый K-й запрос получает ошибку 500 (0 — выкл.)")
    parser.add_argument("--url", default=BASE_URL, help="адрес сервера")
    args = parser.parse_args()

    ok, failed, seconds = run(args.n, args.delay_ms, args.timeout, args.fail_every, args.url)
    print_summary("sync", args.n, ok, failed, seconds)


if __name__ == "__main__":
    main()
