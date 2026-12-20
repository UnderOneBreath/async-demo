"""Быстрая проверка, что все режимы работают (около 10 секунд). Запускается в CI.

    python smoke_test.py

Это не бенчмарк: задержки маленькие, а проверяем мы не точные цифры,
а поведение — всё ли скачалось, считаются ли ошибки, видна ли ловушка.
"""
import urllib.error
import urllib.request

import benchmark
import blocking_trap
import client_async
import client_sync
import client_threads
import cpu_bound

PORT = 8765
URL = f"http://127.0.0.1:{PORT}"
DELAY_MS = 200


def check(name: str, condition: bool, details: str) -> None:
    print(f"{'OK  ' if condition else 'FAIL'} {name}: {details}")
    if not condition:
        raise SystemExit(1)


def http_status(path: str) -> int:
    try:
        return urllib.request.urlopen(URL + path, timeout=5).status
    except urllib.error.HTTPError as e:
        return e.code


def test_server() -> None:
    check("server /health", http_status("/health") == 200, "200")
    check("server bad ms", http_status("/delay?ms=abc") == 400, "400 на ms=abc")
    check("server ms limit", http_status("/delay?ms=999999") == 400, "400 на ms=999999")
    check("server status=500", http_status("/delay?ms=0&status=500") == 500, "500")


def test_clients() -> None:
    ok, failed, s = client_sync.run(3, DELAY_MS, base_url=URL)
    check("sync", ok == 3 and s >= 0.6, f"ok={ok} время={s:.2f} с (подряд ≥ 0,6 с)")

    ok, failed, s = client_threads.run(20, DELAY_MS, workers=20, base_url=URL)
    check("threads", ok == 20 and s < 2, f"ok={ok} время={s:.2f} с (параллельно < 2 с)")

    for client in ("aiohttp", "httpx"):
        ok, failed, s = client_async.run(50, DELAY_MS, limit=50, base_url=URL, client=client)
        check(f"async {client}", ok == 50 and s < 2, f"ok={ok} время={s:.2f} с")

    ok, failed, s = client_async.run(10, DELAY_MS, timeout=0.05, base_url=URL)
    check("async timeout", failed == 10, f"failed={failed} из 10, прогон не упал")

    ok, failed, s = client_async.run(10, DELAY_MS, fail_every=5, base_url=URL)
    check("async fail-every", failed == 2, f"failed={failed} из 10 (ожидаем 2)")


def test_trap() -> None:
    _, _, blocked = blocking_trap.run(5, DELAY_MS, block_ms=200, base_url=URL)
    _, _, fixed = blocking_trap.run(5, DELAY_MS, block_ms=200, fixed=True, base_url=URL)
    check("blocking trap", blocked > fixed * 1.8,
          f"time.sleep {blocked:.2f} с против asyncio.sleep {fixed:.2f} с")


def test_cpu() -> None:
    counts = {mode: cpu_bound.run(mode, upto=100_000, chunks=4)[0] for mode in cpu_bound.MODES}
    # Простых чисел до 100 000 ровно 9592 — все режимы должны дать одно и то же.
    check("cpu_bound", set(counts.values()) == {9592}, str(counts))


def main() -> None:
    server = benchmark.start_server(PORT)
    try:
        test_server()
        test_clients()
        test_trap()
    finally:
        benchmark.stop_server(server)
    test_cpu()
    print("Все проверки пройдены")


# Защита нужна из-за ProcessPoolExecutor в test_cpu (spawn на Windows/macOS).
if __name__ == "__main__":
    main()
