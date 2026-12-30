import asyncio
import os
import time
import unittest
from contextlib import asynccontextmanager
from unittest.mock import patch

import httpx
from fastapi import HTTPException
import app as sb


class ConnectionLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.env = patch.dict(os.environ, {"ACCESS_TOKEN": "test", "STREAM_URL": "https://example.com/live.ts", "RELAY_MODE": "direct", "DAILY_LIMIT_GB": "0", "MONTHLY_LIMIT_GB": "0"})
        self.env.start()
        self.addCleanup(self.env.stop)
        sb.lock = asyncio.Lock()
        sb.provider_cooldown_until = 0
        sb.connection_events.update(local_busy=0, provider_429=0, cooldown_rejections=0, last_connection_event="None")

    async def invoke(self, response, send):
        async def receive():
            await asyncio.Event().wait()
        await response({"type": "http", "asgi": {"spec_version": "2.4"}}, receive, send)

    async def test_header_failure_releases_unstarted_session(self):
        response = await sb.stream_response("test", "")
        async def fail(message):
            raise OSError("disconnected")
        with self.assertRaises(Exception):
            await self.invoke(response, fail)
        self.assertFalse(sb.lock.locked())
        self.assertFalse(sb.metrics["active"])

    async def test_local_busy_is_distinguished(self):
        async with sb.lock:
            with self.assertRaises(HTTPException) as ctx:
                await sb.stream_response("test", "")
            self.assertEqual(ctx.exception.status_code, 429)
            self.assertEqual(ctx.exception.headers["X-StreamBuffer-Error"], "local-busy")
        self.assertEqual(sb.connection_events["local_busy"], 1)
        self.assertEqual(sb.connection_events["provider_429"], 0)

    async def test_provider_429_closes_and_enforces_cooldown(self):
        @asynccontextmanager
        async def upstream(client, url):
            yield httpx.Response(429, headers={"Retry-After": "90"}, request=httpx.Request("GET", url))
        async def send(message):
            pass
        with patch.object(sb, "upstream_stream", upstream):
            response = await sb.stream_response("test", "")
            await self.invoke(response, send)
        self.assertFalse(sb.lock.locked())
        self.assertEqual(sb.connection_events["provider_429"], 1)
        self.assertGreater(sb.provider_cooldown_until - time.monotonic(), 85)
        with self.assertRaises(HTTPException) as ctx:
            await sb.stream_response("test", "")
        self.assertEqual(ctx.exception.status_code, 503)
        self.assertEqual(sb.connection_events["cooldown_rejections"], 1)

    async def test_body_failure_closes_upstream(self):
        closed = asyncio.Event()
        class Source:
            def raise_for_status(self):
                pass
            async def aiter_bytes(self, size):
                yield b"x" * 188
                await asyncio.Event().wait()
        @asynccontextmanager
        async def upstream(client, url):
            try:
                yield Source()
            finally:
                closed.set()
        async def send(message):
            if message["type"] == "http.response.body":
                raise OSError("disconnected")
        with patch.object(sb, "upstream_stream", upstream):
            response = await sb.stream_response("test", "")
            with self.assertRaises(Exception):
                await asyncio.wait_for(self.invoke(response, send), 3)
        self.assertTrue(closed.is_set())
        self.assertFalse(sb.lock.locked())
