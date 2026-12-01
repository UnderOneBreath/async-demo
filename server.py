"""Локальный «медленный» сервер для демонстрации.

GET /delay?ms=500            — ответ через 500 мс
GET /delay?ms=500&status=500 — ответ через 500 мс с кодом 500 (имитация сбоя)
GET /health                  — мгновенный ответ, нужен benchmark.py, чтобы
                               понять, что сервер уже поднялся
"""
import argparse
import asyncio

from aiohttp import web


async def delay(request: web.Request) -> web.Response:
    try:
        ms = int(request.query.get("ms", "500"))
        status = int(request.query.get("status", "200"))
    except ValueError:
        raise web.HTTPBadRequest(text="ms и status должны быть целыми числами")

    # Сервер сам асинхронный: пока один запрос «ждёт», цикл событий
    # обслуживает остальные. Поэтому один поток держит сотни соединений,
    # и узким местом в замерах будет клиент, а не сервер.
    await asyncio.sleep(ms / 1000)
    return web.json_response({"delay_ms": ms}, status=status)


async def health(request: web.Request) -> web.Response:
    return web.Response(text="ok")


def make_app() -> web.Application:
    app = web.Application()
    app.router.add_get("/delay", delay)
    app.router.add_get("/health", health)
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Локальный сервер с искусственной задержкой")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()

    print(f"Сервер слушает http://{args.host}:{args.port} (Ctrl+C — остановить)")
    # backlog=1024: при сотнях одновременных подключений очередь ОС
    # по умолчанию (128) может переполниться, и замеры станут нечестными.
    # access_log=None: 500 строк лога на каждый прогон только мешают.
    web.run_app(make_app(), host=args.host, port=args.port,
                backlog=1024, access_log=None, print=None)


if __name__ == "__main__":
    main()
