import asyncio
import os
import secrets
import time
from collections import deque
from urllib.parse import quote, urlsplit
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse, PlainTextResponse

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
lock = asyncio.Lock()
MAX_BYTES = 48 * 1024 * 1024

def authorize(token):
    expected = os.getenv("ACCESS_TOKEN", "")
    if not expected or not secrets.compare_digest(token.encode(), expected.encode()):
        raise HTTPException(403)

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.get("/")
async def home():
    return PlainTextResponse("StreamBuffer prototype. Configure STREAM_URL and ACCESS_TOKEN in Render. Use /playlist.m3u?token=YOUR_TOKEN.")

@app.get("/playlist.m3u")
async def playlist(token: str):
    authorize(token)
    base = os.getenv("RENDER_EXTERNAL_URL", "http://localhost:8000").rstrip("/")
    return PlainTextResponse("#EXTM3U\n#EXTINF:-1,StreamBuffer\n" + base + "/stream?token=" + quote(token, safe="") + "\n", media_type="audio/x-mpegurl", headers={"Cache-Control":"no-store"})

@app.get("/stream")
async def stream(token: str):
    authorize(token)
    url = os.getenv("STREAM_URL", "")
    if urlsplit(url).scheme not in ("http", "https"):
        raise HTTPException(503, "Configure an authorised MPEG-TS stream URL")
    if lock.locked():
        raise HTTPException(429, "One viewer supported")
    delay = max(5, min(60, int(os.getenv("BUFFER_SECONDS", "15"))))
    await lock.acquire()
    queue = deque()
    size = 0
    done = False
    condition = asyncio.Condition()

    async def producer():
        nonlocal size, done
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(10, read=15), follow_redirects=False) as client:
                for attempt in range(4):
                    try:
                        async with client.stream("GET", url) as response:
                            response.raise_for_status()
                            async for chunk in response.aiter_bytes(188 * 64):
                                async with condition:
                                    if size + len(chunk) > MAX_BYTES:
                                        return
                                    queue.append((time.monotonic(), chunk))
                                    size += len(chunk)
                                    condition.notify_all()
                    except httpx.HTTPError:
                        pass
                    await asyncio.sleep(1)
        finally:
            async with condition:
                done = True
                condition.notify_all()

    async def output():
        nonlocal size
        task = asyncio.create_task(producer())
        try:
            while True:
                async with condition:
                    await condition.wait_for(lambda: queue or done)
                    if not queue:
                        break
                    stamp, chunk = queue.popleft()
                    size -= len(chunk)
                await asyncio.sleep(max(0, stamp + delay - time.monotonic()))
                yield chunk
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            lock.release()

    return StreamingResponse(output(), media_type="video/mp2t", headers={"Cache-Control":"no-store"})
