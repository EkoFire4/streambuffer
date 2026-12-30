import asyncio
import os
import unittest
from unittest.mock import patch, AsyncMock
from fastapi import HTTPException
import app

class StreamBufferTests(unittest.IsolatedAsyncioTestCase):
    async def test_health(self):
        self.assertEqual(await app.health(), {"status": "ok"})

    async def test_auth(self):
        with patch.dict(os.environ, {"ACCESS_TOKEN": "test-token"}):
            app.authorize("test-token")
            with self.assertRaises(HTTPException):
                app.authorize("wrong")

    async def test_recover_channel_mapping(self):
        with patch.dict(os.environ, {"ACCESS_TOKEN": "test-token"}), patch.object(app, "channels", {}), patch.object(app, "playlist", new_callable=AsyncMock) as refresh:
            with self.assertRaises(HTTPException):
                await app.stream_response("test-token", "missing")
            refresh.assert_awaited_once_with("test-token")

    async def test_idle_metrics(self):
        with patch.dict(os.environ, {"ACCESS_TOKEN": "test-token"}), patch.object(app, "metrics", {"active": False}):
            result = await app.live_metrics("Bearer test-token")
            self.assertEqual(result["average_incoming_mbps"], 0)
            self.assertIsNone(result["seconds_since_data"])

    async def test_budget(self):
        with patch.dict(os.environ, {"DAILY_LIMIT_GB": "1", "MONTHLY_LIMIT_GB": "0"}), patch.object(app, "usage", {"day": "", "month": "", "daily_bytes": 0, "monthly_bytes": 0}):
            app.record_usage(100)
            self.assertEqual(app.budget_remaining(), 999999900)
