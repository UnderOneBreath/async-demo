"""Прогон всех экспериментов: CSV в results/results.csv и графики в results/*.png.

Сам поднимает server.py в фоне и гасит его в конце.
Полный прогон идёт около 35 минут; с --skip-slow — около 8.
"""
import argparse
import csv
import math
import os
import platform
import statistics
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # рисуем в файл, окно не нужно
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker

import blocking_trap
import client_async
import client_sync
import client_threads
import cpu_bound

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
DELAY_MS = 500
CONCURRENCY = 100          # workers = limit в эксперименте 1: сравниваем модели, а не уровень параллельности
SCALE_NS = [10, 50, 100, 500]
LIMITS = [1, 5, 20, 100]
SEMAPHORE_N = 500

ACCENT = "#2563eb"         # asyncio
GRAY = "#9ca3af"           # всё остальное

CSV_FIELDS = ["experiment", "mode", "n", "limit", "workers", "delay_ms",
              "median_s", "rps", "failed", "python", "os", "cpu_count"]


# ---------- сервер ----------

def start_server(port: int) -> subprocess.Popen:
    proc = subprocess.Popen([sys.executable, str(ROOT / "server.py"), "--port", str(port)],
                            stdout=subprocess.DEVNULL)
    # Ждём, пока сервер начнёт отвечать: иначе первые запросы упадут
    # с «connection refused» и испортят замер.
    for _ in range(50):
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1)
            return proc
        except OSError:
            time.sleep(0.2)
    proc.terminate()
    raise RuntimeError("сервер не поднялся за 10 секунд")


def stop_server(proc: subprocess.Popen) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()


# ---------- замеры ----------

def measure(label: str, fn, repeats: int) -> tuple[float, int]:
    """Запускает fn() repeats раз. Возвращает медиану времени и
    наибольшее число неудачных запросов среди повторов."""
    times, worst_failed = [], 0
    print(f"  {label:<28}", end="", flush=True)
    for i in range(repeats):
        _ok, failed, seconds = fn()
        times.append(seconds)
        worst_failed = max(worst_failed, failed)
        # Печатаем каждый повтор сразу: sync на 500 запросах идёт 4 минуты,
        # и без этого кажется, что программа зависла.
        print(f" {seconds:.2f}", end="", flush=True)
    # Медиана, а не среднее: один «залипший» прогон (антивирус, GC,
    # фоновое обновление) не должен сдвигать результат.
    median = statistics.median(times)
    print(f"  → медиана {median:.2f} с, failed={worst_failed}", flush=True)
    return median, worst_failed


def make_row(experiment, mode, n, seconds, failed=0, limit="", workers="", delay_ms=DELAY_MS):
    return {
        "experiment": experiment, "mode": mode, "n": n, "limit": limit,
        "workers": workers, "delay_ms": delay_ms,
        "median_s": round(seconds, 3), "rps": round(n / seconds, 2), "failed": failed,
        "python": platform.python_version(),
        # platform.version(), а не release(): release() называет Windows 11 «10».
        "os": f"{platform.system()} {platform.version()}",
        "cpu_count": os.cpu_count(),
    }


def experiment_scale(url: str, repeats: int, skip_slow: bool) -> list[dict]:
    rows = []
    for n in SCALE_NS:
        if not (skip_slow and n == 500):
            s, f = measure(f"sync n={n}", lambda: client_sync.run(n, DELAY_MS, base_url=url), repeats)
            rows.append(make_row("scale", "sync", n, s, f))
        s, f = measure(f"threads n={n}",
                       lambda: client_threads.run(n, DELAY_MS, CONCURRENCY, base_url=url), repeats)
        rows.append(make_row("scale", "threads", n, s, f, workers=CONCURRENCY))
        s, f = measure(f"async_aiohttp n={n}",
                       lambda: client_async.run(n, DELAY_MS, CONCURRENCY, base_url=url), repeats)
        rows.append(make_row("scale", "async_aiohttp", n, s, f, limit=CONCURRENCY))
        # Та же асинхронная программа, но с httpx: показывает, что при большом
        # числе одновременных запросов узким местом становится сама библиотека.
        s, f = measure(f"async_httpx n={n}",
                       lambda: client_async.run(n, DELAY_MS, CONCURRENCY, base_url=url,
                                                client="httpx"), repeats)
        rows.append(make_row("scale", "async_httpx", n, s, f, limit=CONCURRENCY))
    return rows


def experiment_semaphore(url: str, repeats: int, skip_slow: bool) -> list[dict]:
    rows = []
    for limit in LIMITS:
        if skip_slow and limit == 1:
            continue
        s, f = measure(f"async n={SEMAPHORE_N} limit={limit}",
                       lambda: client_async.run(SEMAPHORE_N, DELAY_MS, limit, base_url=url), repeats)
        rows.append(make_row("semaphore", "async", SEMAPHORE_N, s, f, limit=limit))
    return rows


def experiment_trap(url: str, repeats: int) -> list[dict]:
    rows = []
    for fixed, mode in [(False, "async+time.sleep"), (True, "async+asyncio.sleep")]:
        s, f = measure(f"{mode} n=10",
                       lambda: blocking_trap.run(10, DELAY_MS, fixed=fixed, base_url=url), repeats)
        rows.append(make_row("trap", mode, 10, s, f, limit=CONCURRENCY))
    return rows


def experiment_cpu(repeats: int, upto: int) -> list[dict]:
    rows = []
    chunks = 8
    for mode in cpu_bound.MODES:
        # cpu_bound.run возвращает (простых, секунд); подгоняем под формат measure.
        s, _ = measure(f"cpu {mode}",
                       lambda: (0, 0, cpu_bound.run(mode, upto, chunks)[1]), repeats)
        workers = cpu_bound.default_workers(chunks) if mode == "processes" else 1
        rows.append(make_row("cpu", mode, chunks, s, workers=workers, delay_ms=""))
    return rows


# ---------- графики ----------

def style_axes(ax) -> None:
    # Минимум «чернил»: без рамки сверху и справа, только горизонтальная сетка.
    ax.spines[["top", "right"]].set_visible(False)
    ax.yaxis.grid(True, color="#e5e7eb", linewidth=0.8)
    ax.xaxis.grid(False)
    ax.set_axisbelow(True)


def label_line_end(ax, x, y, text, color, dy: float = 0) -> None:
    # Подпись прямо у конца линии вместо легенды: глазу не нужно бегать
    # между графиком и легендой. dy — сдвиг в пунктах, если линии сошлись.
    ax.annotate(text, xy=(x, y), xytext=(6, dy), textcoords="offset points",
                va="center", color=color, fontsize=10, fontweight="bold")


def plain_log_ticks(ax) -> None:
    # На лог-шкале matplotlib пишет 10⁰, 10¹; обычные числа читать проще.
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:g}"))


def plot_scale(rows: list[dict]) -> None:
    fig, ax = plt.subplots(figsize=(8, 5))
    # threads и aiohttp на 500 запросах почти совпадают — разводим подписи по вертикали.
    series = [("sync", "sync", GRAY, 0), ("threads", "threads", GRAY, 9),
              ("async_httpx", "asyncio + httpx", GRAY, 0),
              ("async_aiohttp", "asyncio + aiohttp", ACCENT, -9)]
    for mode, label, color, dy in series:
        points = [(r["n"], r["median_s"]) for r in rows if r["experiment"] == "scale" and r["mode"] == mode]
        if not points:
            continue
        xs, ys = zip(*points)
        ax.plot(xs, ys, marker="o", color=color, linewidth=2.5 if color == ACCENT else 1.5,
                linestyle="--" if mode == "async_httpx" else "-")
        label_line_end(ax, xs[-1], ys[-1], label, color, dy)
    ax.set_xscale("log")
    ax.set_yscale("log")
    plain_log_ticks(ax)
    ax.set_xticks(SCALE_NS, [str(n) for n in SCALE_NS])
    ax.set_xlim(right=SCALE_NS[-1] * 4)  # место справа под подписи линий
    ax.set_xlabel("число запросов")
    ax.set_ylabel("время, с (лог. шкала)")
    ax.set_title(f"Время на n запросов, задержка {DELAY_MS} мс, workers = limit = {CONCURRENCY}")
    style_axes(ax)
    fig.tight_layout()
    fig.savefig(RESULTS / "scale.png", dpi=150)
    plt.close(fig)


def plot_semaphore(rows: list[dict]) -> None:
    points = [(r["limit"], r["median_s"]) for r in rows if r["experiment"] == "semaphore"]
    if not points:
        return
    fig, ax = plt.subplots(figsize=(8, 5))
    # Теоретический минимум: запросы идут «волнами» по limit штук,
    # каждая волна длится DELAY_MS. Серым — для сравнения с реальностью.
    theory_x = LIMITS
    theory_y = [math.ceil(SEMAPHORE_N / lim) * DELAY_MS / 1000 for lim in LIMITS]
    ax.plot(theory_x, theory_y, linestyle="--", color=GRAY, linewidth=1.5)
    label_line_end(ax, theory_x[-1], theory_y[-1], "теория", GRAY, dy=-9)

    xs, ys = zip(*points)
    ax.plot(xs, ys, marker="o", color=ACCENT, linewidth=2.5)
    label_line_end(ax, xs[-1], ys[-1], "asyncio", ACCENT, dy=9)

    ax.set_xscale("log")
    ax.set_yscale("log")
    plain_log_ticks(ax)
    ax.set_xticks(LIMITS, [str(x) for x in LIMITS])
    ax.set_xlim(right=LIMITS[-1] * 3)  # место справа под подписи линий
    ax.set_ylim(bottom=min(theory_y) / 1.6)  # и снизу — под подпись «теория»
    ax.set_xlabel("лимит семафора")
    ax.set_ylabel("время, с (лог. шкала)")
    ax.set_title(f"{SEMAPHORE_N} запросов при разном лимите семафора")
    style_axes(ax)
    fig.tight_layout()
    fig.savefig(RESULTS / "semaphore.png", dpi=150)
    plt.close(fig)


def plot_cpu(rows: list[dict]) -> None:
    cpu_rows = [r for r in rows if r["experiment"] == "cpu"]
    if not cpu_rows:
        return
    fig, ax = plt.subplots(figsize=(8, 3.5))
    names = [r["mode"] for r in cpu_rows]
    values = [r["median_s"] for r in cpu_rows]
    colors = [ACCENT if name == "asyncio" else GRAY for name in names]
    positions = range(len(names))
    ax.barh(positions, values, color=colors)
    ax.set_yticks(positions, names)
    for y, value, color in zip(positions, values, colors):
        label_line_end(ax, value, y, f"{value:.2f} с", color)
    ax.invert_yaxis()  # порядок сверху вниз как в коде
    ax.set_xlabel("время, с")
    ax.set_title("CPU-задача (8 кусков): asyncio не ускоряет вычисления")
    ax.spines[["top", "right"]].set_visible(False)
    ax.xaxis.grid(True, color="#e5e7eb", linewidth=0.8)
    ax.set_axisbelow(True)
    ax.set_xlim(0, max(values) * 1.2)
    fig.tight_layout()
    fig.savefig(RESULTS / "cpu.png", dpi=150)
    plt.close(fig)


# ---------- main ----------

def main() -> None:
    parser = argparse.ArgumentParser(description="Прогон всех экспериментов")
    parser.add_argument("--skip-slow", action="store_true",
                        help="пропустить sync при n=500 и limit=1 (по ~4 мин на повтор)")
    parser.add_argument("--repeats", type=int, default=3, help="повторов на каждый замер")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--cpu-upto", type=int, default=3_000_000,
                        help="размер CPU-задачи (простые числа до этого значения)")
    args = parser.parse_args()

    RESULTS.mkdir(exist_ok=True)
    url = f"http://127.0.0.1:{args.port}"
    rows: list[dict] = []

    server = start_server(args.port)
    try:
        for title, run_experiment in [
            ("1. Масштаб", lambda: experiment_scale(url, args.repeats, args.skip_slow)),
            ("2. Лимит семафора", lambda: experiment_semaphore(url, args.repeats, args.skip_slow)),
            ("Ловушка: блокирующий вызов", lambda: experiment_trap(url, args.repeats)),
        ]:
            print(f"\n=== {title} ===  (время каждого повтора, с)")
            rows += run_experiment()
    finally:
        stop_server(server)

    # Вычисления сервер не нужен — гоняем после его остановки,
    # чтобы он не отнимал процессорное время.
    print("\n=== 3. Вычисления ===  (время каждого повтора, с)")
    rows += experiment_cpu(args.repeats, args.cpu_upto)

    csv_path = RESULTS / "results.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        writer.writeheader()
        writer.writerows(rows)

    plot_scale(rows)
    plot_semaphore(rows)
    plot_cpu(rows)
    print(f"\nГотово: {csv_path}, scale.png, semaphore.png, cpu.png в {RESULTS}")


if __name__ == "__main__":
    main()
