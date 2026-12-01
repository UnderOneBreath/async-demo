"""Вычисления (CPU-bound): где asyncio НЕ помогает.

Задача: посчитать простые числа до --upto, разбив диапазон на --chunks кусков.
Три режима:
  sequential — куски по очереди в одном потоке;
  asyncio    — каждый кусок в своей корутине (спойлер: время то же);
  processes  — куски в ProcessPoolExecutor на разных ядрах.
"""
import argparse
import asyncio
import os
import time
from concurrent.futures import ProcessPoolExecutor

MODES = ("sequential", "asyncio", "processes")


def is_prime(x: int) -> bool:
    if x < 2:
        return False
    if x % 2 == 0:
        return x == 2
    d = 3
    while d * d <= x:
        if x % d == 0:
            return False
        d += 2
    return True


def count_primes(lo: int, hi: int) -> int:
    """Сколько простых чисел в полуинтервале [lo, hi)."""
    return sum(1 for x in range(lo, hi) if is_prime(x))


def make_chunks(upto: int, chunks: int) -> list[tuple[int, int]]:
    step = upto // chunks
    bounds = [i * step for i in range(chunks)] + [upto]
    return list(zip(bounds[:-1], bounds[1:]))


def run_sequential(parts: list[tuple[int, int]]) -> int:
    return sum(count_primes(lo, hi) for lo, hi in parts)


async def count_primes_async(lo: int, hi: int) -> int:
    # Внутри нет ни одного await: корутина ни разу не отдаёт управление
    # циклу событий. Поэтому корутины выполняются строго по очереди —
    # это тот же последовательный код, только с лишними накладными расходами.
    return count_primes(lo, hi)


async def run_asyncio(parts: list[tuple[int, int]]) -> int:
    async with asyncio.TaskGroup() as tg:
        tasks = [tg.create_task(count_primes_async(lo, hi)) for lo, hi in parts]
    return sum(task.result() for task in tasks)


def run_processes(parts: list[tuple[int, int]], workers: int) -> int:
    # Потоки здесь не помогли бы из-за GIL: в каждый момент байт-код Python
    # исполняет только один поток. У каждого процесса свой интерпретатор
    # и свой GIL, поэтому процессы действительно считают параллельно.
    los = [lo for lo, _ in parts]
    his = [hi for _, hi in parts]
    with ProcessPoolExecutor(max_workers=workers) as pool:
        return sum(pool.map(count_primes, los, his))


def default_workers(chunks: int) -> int:
    # Больше процессов, чем кусков, бессмысленно: лишние только стартуют впустую.
    return min(chunks, os.cpu_count() or 1)


def run(mode: str, upto: int = 3_000_000, chunks: int = 8,
        workers: int | None = None) -> tuple[int, float]:
    """Возвращает (найдено простых, секунд). Время включает запуск пула процессов —
    это честно: в реальной программе его тоже придётся заплатить."""
    parts = make_chunks(upto, chunks)
    start = time.perf_counter()
    if mode == "sequential":
        total = run_sequential(parts)
    elif mode == "asyncio":
        total = asyncio.run(run_asyncio(parts))
    elif mode == "processes":
        total = run_processes(parts, workers or default_workers(chunks))
    else:
        raise ValueError(f"неизвестный режим: {mode}")
    return total, time.perf_counter() - start


def main() -> None:
    parser = argparse.ArgumentParser(description="CPU-bound задача: подряд, asyncio, процессы")
    parser.add_argument("--mode", choices=MODES + ("all",), default="all")
    parser.add_argument("--upto", type=int, default=3_000_000, help="искать простые до этого числа")
    parser.add_argument("--chunks", type=int, default=8, help="на сколько кусков делить задачу")
    parser.add_argument("--workers", type=int, default=None,
                        help="число процессов (по умолчанию — min(chunks, число ядер))")
    args = parser.parse_args()

    modes = MODES if args.mode == "all" else (args.mode,)
    for mode in modes:
        total, seconds = run(mode, args.upto, args.chunks, args.workers)
        print(f"[cpu {mode}] задач={args.chunks} простых={total} "
              f"время={seconds:.2f} с, {args.chunks / seconds:.2f} задач/с")


# Защита обязательна: на Windows (и на macOS) дочерние процессы стартуют
# через spawn и заново импортируют этот модуль. Без if __name__ каждый
# из них снова запустил бы main() — получился бы бесконечный каскад процессов.
if __name__ == "__main__":
    main()
