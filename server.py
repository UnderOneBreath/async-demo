"""Локальный «медленный» сервер для демонстрации.

GET /delay?ms=500            — ответ через 500 мс
GET /delay?ms=500&status=500 — ответ через 500 мс с кодом 500 (имитация сбоя)
GET /health                  — мгновенный ответ, нужен benchmark.py и Railway,
                               чтобы понять, что сервер уже поднялся

Хост и порт берутся из аргументов или из переменных окружения HOST и PORT
(Railway сам задаёт PORT).
"""
import argparse
import asyncio
import os

from aiohttp import web

# Сервер может быть доступен из интернета (Railway), поэтому ограничиваем
# задержку: иначе один запрос с ms=10^9 держал бы соединение вечно.
MAX_DELAY_MS = 10_000

USAGE = """async-demo: сервер с искусственной задержкой

GET /delay?ms=500             ответ через 500 мс (максимум 10000)
GET /delay?ms=500&status=500  то же, но с кодом 500
GET /health                   проверка, что сервер жив

Клиенты: python client_async.py --n 100 --url <адрес этого сервера>
"""


async def index(request: web.Request) -> web.Response:
    return web.Response(text=USAGE)


async def delay(request: web.Request) -> web.Response:
    try:
        ms = int(request.query.get("ms", "500"))
        status = int(request.query.get("status", "200"))
    except ValueError:
        raise web.HTTPBadRequest(text="ms и status должны быть целыми числами")
    if not 0 <= ms <= MAX_DELAY_MS:
        raise web.HTTPBadRequest(text=f"ms должно быть от 0 до {MAX_DELAY_MS}")
    if not 200 <= status <= 599:
        raise web.HTTPBadRequest(text="status должен быть от 200 до 599")

    # Сервер сам асинхронный: пока один запрос «ждёт», цикл событий
    # обслуживает остальные. Поэтому один поток держит сотни соединений,
    # и узким местом в замерах будет клиент, а не сервер.
    await asyncio.sleep(ms / 1000)
    return web.json_response({"delay_ms": ms}, status=status)


async def health(request: web.Request) -> web.Response:
    return web.Response(text="ok")


def make_app() -> web.Application:
    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/delay", delay)
    app.router.add_get("/health", health)
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Локальный сервер с искусственной задержкой")
    # Локально слушаем только 127.0.0.1; в контейнере Railway задаём HOST=0.0.0.0,
    # иначе снаружи до сервера не достучаться.
    parser.add_argument("--host", default=os.environ.get("HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8080")))
    args = parser.parse_args()

    print(f"Сервер слушает http://{args.host}:{args.port} (Ctrl+C — остановить)")
    # backlog=1024: при сотнях одновременных подключений очередь ОС
    # по умолчанию (128) может переполниться, и замеры станут нечестными.
    # access_log=None: 500 строк лога на каждый прогон только мешают.
    web.run_app(make_app(), host=args.host, port=args.port,
                backlog=1024, access_log=None, print=None)


if __name__ == "__main__":
    main()
