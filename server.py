import asyncio
import json
import os
from datetime import datetime
from aiohttp import web
SOCKETS = []
NEWS_STORAGE = []
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
HTML_PATH = os.path.join(BASE_DIR, "static", "index.html")


async def ping_handler(ws):
    try:
        while True:
            await asyncio.sleep(30)
            if not ws.closed:
                await ws.send_str(json.dumps({"type": "ping"}))
    except Exception:
        pass


async def broadcast_news(news):
    message = json.dumps({"type": "news", "data": news}, ensure_ascii=False)
    for ws in SOCKETS[:]:
        try:
            if not ws.closed:
                await ws.send_str(message)
        except Exception:
            if ws in SOCKETS:
                SOCKETS.remove(ws)


async def websocket_handler(request):
    ws = web.WebSocketResponse()
    await ws.prepare(request)

    SOCKETS.append(ws)
    print(f"Client connected. Total: {len(SOCKETS)}")

    if NEWS_STORAGE:
        await ws.send_str(json.dumps({
            "type": "history",
            "data": NEWS_STORAGE
        }, ensure_ascii=False))
    else:
        await ws.send_str(json.dumps({
            "type": "info",
            "message": "Connected. No news yet."
        }, ensure_ascii=False))

    ping_task = asyncio.create_task(ping_handler(ws))

    try:
        async for msg in ws:
            if msg.type == web.WSMsgType.TEXT:
                try:
                    data = json.loads(msg.data)
                    if data.get("type") == "pong":
                        print("Pong received")
                except json.JSONDecodeError:
                    print(f"Invalid JSON: {msg.data}")
            elif msg.type == web.WSMsgType.ERROR:
                print(f"WebSocket error: {ws.exception()}")
            elif msg.type == web.WSMsgType.CLOSE:
                break
    finally:
        ping_task.cancel()
        if ws in SOCKETS:
            SOCKETS.remove(ws)
        print(f"Client disconnected. Total: {len(SOCKETS)}")

    return ws


async def news_handler(request):
    try:
        data = await request.json()
        text = data.get("text")
        title = data.get("title", "Breaking News")

        if not text:
            return web.json_response(
                {"error": "Text is required"},
                status=400,
                headers={"Content-Type": "application/json; charset=utf-8"}
            )

        news_item = {
            "id": len(NEWS_STORAGE) + 1,
            "title": title,
            "text": text,
            "timestamp": datetime.now().isoformat(),
        }

        NEWS_STORAGE.append(news_item)
        await broadcast_news(news_item)

        print(f"News show: {title}")

        return web.json_response(
            {"status": "ok", "news": news_item},
            headers={"Content-Type": "application/json; charset=utf-8"}
        )

    except json.JSONDecodeError:
        return web.json_response(
            {"error": "Invalid JSON"},
            status=400,
            headers={"Content-Type": "application/json; charset=utf-8"}
        )
    except Exception as e:
        return web.json_response(
            {"error": str(e)},
            status=500,
            headers={"Content-Type": "application/json; charset=utf-8"}
        )


async def index_handler(request):
    try:
        with open(HTML_PATH, "r", encoding="utf-8") as fp:
            return web.Response(
                body=fp.read(),
                content_type="text/html; charset=utf-8"
            )
    except FileNotFoundError:
        return web.Response(
            body="<h1>Index page not found</h1>",
            content_type="text/html; charset=utf-8",
            status=404
        )


async def health_handler(request):
    return web.json_response({
        "status": "ok",
        "clients": len(SOCKETS),
        "news_count": len(NEWS_STORAGE)
    }, headers={"Content-Type": "application/json; charset=utf-8"})


async def on_shutdown(app):
    for ws in SOCKETS:
        if not ws.closed:
            await ws.close()
    SOCKETS.clear()
    print("Server shutting down")


def init():
    app = web.Application()
    app.router.add_get("/", index_handler)
    app.router.add_get("/ws", websocket_handler)
    app.router.add_post("/news", news_handler)
    app.router.add_get("/health", health_handler)
    app.on_shutdown.append(on_shutdown)
    return app


if __name__ == "__main__":
    web.run_app(init(), host="0.0.0.0", port=8080)