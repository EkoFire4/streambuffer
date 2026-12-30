import asyncio
import anyio
import os
import secrets
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import resource
from collections import deque
from urllib.parse import quote, urlsplit, urljoin
import hashlib
import ipaddress
import socket
from contextlib import asynccontextmanager
import html
import httpx
from fastapi import FastAPI, HTTPException, Header
from fastapi.responses import StreamingResponse, PlainTextResponse, HTMLResponse

class TimedStreamingResponse(StreamingResponse):
    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            with anyio.CancelScope(shield=True):
                try:
                    await self.body_iterator.aclose()
                finally:
                    metrics.update(active=False, buffer_bytes=0, ended=time.monotonic())
                    metrics.setdefault("end_reason", "Response closed or viewer disconnected")
                    lock.release()

    async def stream_response(self, send):
        async def timed_send(message):
            await asyncio.wait_for(send(message), timeout=15)
        try:
            await super().stream_response(timed_send)
        except TimeoutError:
            metrics["end_reason"] = "Downstream send timed out"
            raise
        finally:
            close = getattr(self.body_iterator, "aclose", None)
            if close:
                with anyio.CancelScope(shield=True):
                    await close()

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
lock = asyncio.Lock()
provider_cooldown_until = 0.0
connection_events = {"local_busy": 0, "provider_429": 0, "cooldown_rejections": 0, "last_connection_event": "None"}

def retry_delay(value, minimum):
    try:
        return max(minimum, float(int(value)))
    except (ValueError, TypeError):
        try:
            return max(minimum, (parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds())
        except (ValueError, TypeError, OverflowError):
            return minimum
metrics = {"active": False}
usage = {"day": "", "month": "", "daily_bytes": 0, "monthly_bytes": 0}
def usage_snapshot():
    now = datetime.now(timezone.utc)
    day, month = now.strftime("%Y-%m-%d"), now.strftime("%Y-%m")
    if usage["day"] != day:
        usage.update(day=day, daily_bytes=0)
    if usage["month"] != month:
        usage.update(month=month, monthly_bytes=0)
    return usage

def budget_remaining():
    u = usage_snapshot()
    limits = []
    for env, key in (("DAILY_LIMIT_GB", "daily_bytes"), ("MONTHLY_LIMIT_GB", "monthly_bytes")):
        limit = float(os.getenv(env, "0"))
        if limit > 0:
            limits.append(max(0, int(limit * 1e9) - u[key]))
    return min(limits) if limits else None

def record_usage(n):
    u = usage_snapshot()
    u["daily_bytes"] += n
    u["monthly_bytes"] += n


MAX_BYTES = 48 * 1024 * 1024
channels = {}
channel_names = {}
playlist_lock = asyncio.Lock()
cache = {"body": "", "expires": 0, "token": "", "source": ""}


@asynccontextmanager
async def upstream_stream(client, url):
    for hop in range(6):
        parsed = urlsplit(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
            raise HTTPException(502, "Unsafe upstream URL")
        try:
            addresses = await asyncio.get_running_loop().getaddrinfo(parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80), type=socket.SOCK_STREAM)
            if not addresses or any(not ipaddress.ip_address(a[4][0]).is_global for a in addresses):
                raise HTTPException(502, "Non-public upstream destination blocked")
        except (OSError, ValueError):
            raise HTTPException(502, "Upstream DNS validation failed")
        async with client.stream("GET", url, follow_redirects=False) as response:
            if response.status_code in (301, 302, 303, 307, 308):
                location = response.headers.get("location")
                if not location or hop == 5:
                    raise HTTPException(502, "Invalid redirect or redirect limit exceeded")
                target = urljoin(url, location)
                if parsed.scheme == "https" and urlsplit(target).scheme != "https" and os.getenv("ALLOW_HTTP_REDIRECTS", "false").lower() != "true":
                    raise HTTPException(502, "HTTPS downgrade blocked. Enable ALLOW_HTTP_REDIRECTS only if you accept unencrypted upstream traffic.")
                url = target
                continue
            yield response
            return

def authorize(token):
    expected = os.getenv("ACCESS_TOKEN", "")
    if not expected or not secrets.compare_digest(token.encode(), expected.encode()):
        raise HTTPException(403)

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.get("/")
async def home():
    return HTMLResponse("""<!doctype html><meta name="viewport" content="width=device-width, initial-scale=1"><title>StreamBuffer</title><style>body{font:16px system-ui;background:#101820;color:#eef4f8;max-width:600px;margin:48px auto;padding:20px}input,button{font:inherit;padding:12px;margin:8px 0;max-width:100%;box-sizing:border-box}input{width:100%}a{color:#8ce0ca}pre{white-space:pre-wrap;overflow-wrap:anywhere}</style><h1>StreamBuffer <small>1.5.2-dev</small></h1><p>Private MPEG-TS playlist gateway</p><p>Set STREAM_URL to your authorised M3U playlist or channel in Render Environment. Use your access token below to generate a player URL.</p><input id="token" type="password" placeholder="Access token" autocomplete="off"><button id="generate">Generate playlist URL</button><pre id="result"></pre><button id="copy">Copy URL</button><hr><h2>Playlist diagnostics</h2><button id="diagnose">Test playlist connection</button><pre id="diagnostic" role="status"></pre><h2>Stream sample</h2><p>Tests incoming data for up to 30 seconds or 16 MiB, not playback.</p><h3>Find a channel</h3><input id="query" placeholder="Channel name"><button id="search">Search channels</button><div id="matches" role="status"></div><label for="entry">Entry number</label><input id="entry" type="number" min="1" max="30000" value="1"><button id="sample">Test selected stream</button><pre id="sampleResult" role="status"></pre><h2>Browser playback test</h2><p>Experimental native MPEG-TS playback. Select a channel above. Stops after 60 seconds or 100 MB. Some browsers, including Safari, may require HLS instead.</p><video id="player" controls playsinline preload="none" style="width:100%;background:black"></video><button id="playTest">Play selected channel</button><button id="stopTest">Stop playback</button><pre id="playerStatus" role="status"></pre><h2>Live buffer monitor</h2><canvas id="bufferChart" width="560" height="140" style="width:100%;background:#172630" aria-label="Recent buffer occupancy graph"></canvas><p>Start playback in your IPTV player first. Monitoring does not open another stream.</p><button id="monitor">Start monitoring</button><pre id="live" role="status"></pre><script>const t=document.getElementById('token'),r=document.getElementById('result');document.getElementById('generate').onclick=()=>{r.textContent='Private playlist URL ready to copy'};document.getElementById('copy').onclick=()=>navigator.clipboard.writeText(location.origin+'/playlist.m3u?token='+encodeURIComponent(t.value));document.getElementById('diagnose').onclick=async()=>{const d=document.getElementById('diagnostic');d.textContent='Checking playlist...';try{const res=await fetch('/diagnostics',{method:'POST',headers:{Authorization:'Bearer '+t.value}});const data=await res.json();d.textContent=res.ok?'Playlist reachable. Supported entries: '+data.channels+' | Import time: '+data.elapsed_ms+' ms. '+(data.limit_reached?'30,000 entry limit reached. ':'')+'Playback not tested.':(typeof data.detail==='string'?data.detail:'Check your token and source configuration.')}catch(e){d.textContent='Connection failed. Try again.'}};document.getElementById("sample").onclick=async()=>{const d=document.getElementById("sampleResult");d.textContent="Testing incoming data...";try{const res=await fetch("/sample?entry="+encodeURIComponent(document.getElementById("entry").value),{method:"POST",headers:{Authorization:"Bearer "+t.value}});const v=await res.json();d.textContent=res.ok?["Data received: "+(v.bytes_received/1048576).toFixed(2)+" MiB","Duration: "+v.sample_seconds+" s","Incoming throughput: "+v.average_mbps+" Mbps","MPEG-TS detected: "+(v.mpeg_ts_detected?"Yes":"No"),"First data: "+(v.first_data_seconds??"Not received")+" s","Longest observed gap: "+v.longest_data_gap_seconds+" s","Gaps of at least one second: "+v.gaps_over_one_second,"Sample ended: "+v.end_reason,"Playback not tested"].join(String.fromCharCode(10)):v.detail}catch(e){d.textContent="Connection failed"}};document.getElementById("search").onclick=async()=>{const d=document.getElementById("matches");d.textContent="Searching...";try{const res=await fetch("/channel-search?q="+encodeURIComponent(document.getElementById("query").value),{method:"POST",headers:{Authorization:"Bearer "+t.value}});const v=await res.json();d.textContent="";if(!res.ok){d.textContent=v.detail;return}if(!v.items.length){d.textContent="No matches";return}for(const item of v.items){const b=document.createElement("button");b.textContent=item.entry+" — "+item.name;b.style.display="block";b.onclick=()=>{document.getElementById("entry").value=item.entry;document.getElementById("sampleResult").textContent="Selected: "+item.name};d.appendChild(b)}}catch(e){d.textContent="Search failed"}};const video=document.getElementById("player"),ps=document.getElementById("playerStatus");let playTimer=null,playGeneration=0;function stopVideo(message){playGeneration++;clearTimeout(playTimer);video.pause();video.removeAttribute("src");video.load();ps.textContent=message}document.getElementById("stopTest").onclick=()=>stopVideo("Stopped");document.getElementById("playTest").onclick=async()=>{stopVideo("Preparing playback...");const generation=playGeneration;try{const res=await fetch("/browser-ticket?entry="+encodeURIComponent(document.getElementById("entry").value),{method:"POST",headers:{Authorization:"Bearer "+t.value}});const v=await res.json();if(generation!==playGeneration)return;if(!res.ok){ps.textContent=v.detail;return}video.src="/browser-stream?ticket="+encodeURIComponent(v.ticket);playTimer=setTimeout(()=>stopVideo("60-second test finished"),60000);await video.play()}catch(e){if(generation===playGeneration)stopVideo("Native MPEG-TS playback failed or is unsupported. HLS conversion may be needed.")}};video.addEventListener("playing",()=>{ps.textContent="Playing"});video.addEventListener("waiting",()=>{if(video.hasAttribute("src"))ps.textContent="Buffering..."});video.addEventListener("error",()=>{if(video.hasAttribute("src"))stopVideo("Playback failed: browser format or stream error")});const history=[];function drawBuffer(v){const c=document.getElementById("bufferChart"),ctx=c.getContext("2d");history.push(Math.max(0,Math.min(48,(v.buffer_bytes??0)/1048576)));if(history.length>60)history.shift();ctx.clearRect(0,0,c.width,c.height);ctx.strokeStyle="#8ce0ca";ctx.lineWidth=2;ctx.beginPath();history.forEach((n,i)=>{const x=i*c.width/59,y=c.height-10-n*(c.height-20)/48;i?ctx.lineTo(x,y):ctx.moveTo(x,y)});ctx.stroke();ctx.fillStyle="#eef4f8";ctx.fillText("Queue occupancy (0–48 MiB)",8,14)}let monitorTimer=null;const mb=document.getElementById("monitor");mb.onclick=()=>{if(monitorTimer!==null){clearInterval(monitorTimer);monitorTimer=null;mb.textContent="Start monitoring";return}let busy=false;const poll=async()=>{if(busy)return;busy=true;try{const res=await fetch("/live-metrics",{method:"POST",headers:{Authorization:"Bearer "+t.value}});const v=await res.json();if(res.ok)drawBuffer(v);document.getElementById("live").textContent=res.ok?["State: "+(v.session_state??"Idle"),"Uptime: "+(v.uptime_seconds??0)+" s","Queued data: "+((v.buffer_bytes??0)/1048576).toFixed(2)+" MiB","Buffer target: "+(v.target_seconds??0)+" s","Reconnect attempts: "+(v.reconnect_attempts??0),"Reconnects receiving data: "+(v.reconnect_successes??0),"Starvations: "+(v.starvations??0),"Average incoming bitrate: "+(v.average_incoming_mbps??0)+" Mbps","Target delivery bitrate: "+(v.pacing_mbps??0)+" Mbps","Average outgoing bitrate: "+(v.average_outgoing_mbps??0)+" Mbps","Last successful send: "+(v.seconds_since_sent??"N/A")+" s","End reason: "+(v.end_reason??"N/A"),"Provider cooldown: "+(v.cooldown_seconds??0)+" s","Session lock: "+(v.session_lock_held?"Held":"Free"),"Local busy rejections: "+(v.local_busy??0),"Provider HTTP 429: "+(v.provider_429??0),"Cooldown rejections: "+(v.cooldown_rejections??0),"Last connection event: "+(v.last_connection_event??"None"),"Last data: "+(v.seconds_since_data??"N/A")+" s","Upstream status: "+(v.last_upstream_error??(v.active&&v.seconds_since_data>10?"No recent data":"No recorded error")),"Received: "+((v.received_bytes??0)/1048576).toFixed(2)+" MiB","Sent: "+((v.sent_bytes??0)/1048576).toFixed(2)+" MiB","Daily stream usage: "+(v.daily_bytes/1e9).toFixed(3)+" GB","Monthly stream usage: "+(v.monthly_bytes/1e9).toFixed(3)+" GB","Remaining budget: "+(v.remaining_bytes===null?"Unlimited by app":(v.remaining_bytes/1e9).toFixed(3)+" GB"),"Estimated hours at 8 Mbps: "+(v.remaining_bytes===null?"Not limited":(v.remaining_bytes/3.6e9).toFixed(2)),"Peak process memory: "+v.peak_memory_mib+" MiB","Usage resets on service restart; excludes playlist and diagnostic traffic."].join(String.fromCharCode(10)):"Access denied"}catch(e){document.getElementById("live").textContent="Monitoring connection failed"}finally{busy=false}};monitorTimer=setInterval(poll,2000);mb.textContent="Stop monitoring";poll()};</script>""", headers={"Cache-Control":"no-store","Referrer-Policy":"no-referrer"})

@app.get("/playlist.m3u")
async def playlist(token: str):
    authorize(token)
    base = os.getenv("RENDER_EXTERNAL_URL", "http://localhost:8000").rstrip("/")
    source = os.getenv("STREAM_URL", "")
    if urlsplit(source).scheme not in ("http", "https"):
        raise HTTPException(503, "Configure STREAM_URL in Render")
    async with playlist_lock:
        if cache["expires"] > time.monotonic() and cache["token"] == token and cache["source"] == source:
            return PlainTextResponse(cache["body"], media_type="audio/x-mpegurl", headers={"Cache-Control":"no-store"})
        new_channels = {}
        new_names = {}
        lines = ["#EXTM3U"]
        if urlsplit(source).path.lower().endswith((".ts", ".mpegts")):
            entries = [("#EXTINF:-1,StreamBuffer", source)]
        else:
            try:
                async with httpx.AsyncClient(timeout=20, follow_redirects=False) as client:
                    async with upstream_stream(client, source) as response:
                        response.raise_for_status()
                        entries = []
                        title = "#EXTINF:-1,Channel"
                        total = 0
                        first = True
                        pending = b""
                        async for chunk in response.aiter_bytes(65536):
                            total += len(chunk)
                            if total > 128 * 1024 * 1024:
                                raise HTTPException(413, "Source exceeds 128 MB safety limit")
                            pending += chunk
                            if first and len(pending) >= 188 and pending[0] == 0x47:
                                entries = [("#EXTINF:-1,StreamBuffer", source)]
                                first = False
                                break
                            parts = pending.split(b"\n")
                            pending = parts.pop()
                            if len(pending) > 65536:
                                raise HTTPException(415, "Invalid playlist line")
                            for part in parts:
                                line = part.decode("utf-8-sig", errors="replace").strip()
                                if first:
                                    if not line.startswith("#EXTM3U"):
                                        raise HTTPException(415, "Expected M3U playlist")
                                    first = False
                                if line.startswith("#EXT-X-"):
                                    raise HTTPException(415, "HLS not supported")
                                if line.startswith("#EXTINF:"):
                                    title = line[:2048]
                                elif line and not line.startswith("#"):
                                    url = urljoin(source, line)
                                    if urlsplit(url).scheme in ("http", "https") and not urlsplit(url).path.lower().endswith(".m3u8"):
                                        entries.append((title, url))
                                    title = "#EXTINF:-1,Channel"
                                if len(entries) >= 30000:
                                    break
                            if len(entries) >= 30000:
                                break
                        if pending and len(entries) < 30000 and not first and not pending.startswith(b"#"):
                            line = pending.decode("utf-8", errors="replace").strip()
                            if line and not line.startswith("#") and not entries == [("#EXTINF:-1,StreamBuffer", source)]:
                                url = urljoin(source, line)
                                if urlsplit(url).scheme in ("http", "https") and not urlsplit(url).path.lower().endswith(".m3u8"):
                                    entries.append((title, url))
            except httpx.HTTPError:
                raise HTTPException(502, "Source unavailable")
        for title, url in entries:
            key = hashlib.sha256(url.encode()).hexdigest()[:32]
            new_channels[key] = url
            new_names[key] = title.rsplit(",", 1)[-1][:200]
            lines.extend([title, base + "/stream?channel=" + key + "&token=" + quote(token, safe="")])
        if not new_channels:
            raise HTTPException(415, "No supported channels found")
        channels.clear()
        channels.update(new_channels)
        channel_names.clear()
        channel_names.update(new_names)
        body = "\n".join(lines) + "\n"
        cache.update(body=body, expires=time.monotonic()+600, token=token, source=source)
    return PlainTextResponse(body, media_type="audio/x-mpegurl", headers={"Cache-Control":"no-store"})

@app.get("/stream")
async def stream(token: str, channel: str = ""):
    return await stream_response(token, channel)

async def stream_response(token, channel, test=False):
    authorize(token)
    if channel and channel not in channels:
        await playlist(token)
    url = channels.get(channel, "") if channel else os.getenv("STREAM_URL", "")
    if urlsplit(url).scheme not in ("http", "https"):
        raise HTTPException(503, "Configure an authorised MPEG-TS stream URL")
    if time.monotonic() < provider_cooldown_until:
        connection_events["cooldown_rejections"] += 1
        connection_events["last_connection_event"] = "Playback rejected: provider cooldown"
        raise HTTPException(503, "Upstream cooldown active", headers={"Retry-After": str(max(1, int(provider_cooldown_until-time.monotonic())+1))})
    if lock.locked():
        connection_events["local_busy"] += 1
        connection_events["last_connection_event"] = "Local HTTP 429: session occupied"
        raise HTTPException(429, "One viewer supported", headers={"Retry-After":"15", "X-StreamBuffer-Error":"local-busy"})
    if budget_remaining() == 0:
        raise HTTPException(429, "Streaming data budget exhausted")
    delay = max(5, min(60, int(os.getenv("BUFFER_SECONDS", "15"))))
    direct = os.getenv("RELAY_MODE", "buffered").lower() == "direct"
    await lock.acquire()
    metrics.clear()
    metrics.update(active=True, started=time.monotonic(), buffer_bytes=0, target_seconds=delay, reconnect_attempts=0, reconnect_successes=0, starvations=0, received_bytes=0, sent_bytes=0)
    queue = deque()
    size = 0
    done = False
    condition = asyncio.Condition()

    async def producer():
        nonlocal size, done
        global provider_cooldown_until
        failures = 0
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(10, read=8), follow_redirects=False) as client:
                while failures < 4:
                    started = time.monotonic()
                    first_chunk = True
                    received_this_attempt = 0
                    try:
                        async with upstream_stream(client, url) as response:
                            response.raise_for_status()
                            async for chunk in response.aiter_bytes(188 * 64):
                                if first_chunk:
                                    if metrics["reconnect_attempts"]:
                                        metrics["reconnect_successes"] += 1
                                    first_chunk = False
                                received_this_attempt += len(chunk)
                                metrics["received_bytes"] += len(chunk)
                                metrics["last_data_at"] = time.monotonic()
                                metrics.pop("last_upstream_error", None)
                                async with condition:
                                    await condition.wait_for(lambda: size + len(chunk) <= MAX_BYTES)
                                    queue.append((time.monotonic(), chunk))
                                    size += len(chunk)
                                    metrics["buffer_bytes"] = size
                                    condition.notify_all()
                    except httpx.HTTPStatusError as exc:
                        metrics["last_upstream_error"] = f"HTTP {exc.response.status_code}"
                        if exc.response.status_code in (429, 503):
                            if exc.response.status_code == 429:
                                connection_events["provider_429"] += 1
                            connection_events["last_connection_event"] = f"Provider HTTP {exc.response.status_code}"
                            cooldown = retry_delay(exc.response.headers.get("Retry-After"), 60 if exc.response.status_code == 429 else 30)
                            provider_cooldown_until = time.monotonic() + cooldown
                            metrics["end_reason"] = f"Upstream HTTP {exc.response.status_code}; cooldown active"
                            break
                        if 400 <= exc.response.status_code < 500:
                            break
                    except HTTPException as exc:
                        metrics["last_upstream_error"] = str(exc.detail)
                        break
                    except httpx.RequestError as exc:
                        metrics["last_upstream_error"] = type(exc).__name__
                    if received_this_attempt > 0 and time.monotonic() - started >= 30:
                        failures = 0
                    failures += 1
                    if failures < 4:
                        await asyncio.sleep(min(8, 2 ** (failures - 1)))
                        metrics["reconnect_attempts"] += 1
        finally:
            async with condition:
                done = True
                condition.notify_all()

    async def output():
        nonlocal size
        task = asyncio.create_task(producer())
        target = delay
        buffering = not direct
        last_starvation = time.monotonic()
        rate = 0.0
        next_send = 0.0
        try:
            while True:
                async with condition:
                    await condition.wait_for(lambda: queue or done)
                    if not queue:
                        metrics.setdefault("end_reason", "Upstream finished; buffer drained")
                        break
                    if buffering:
                        deadline = time.monotonic() + min(3, target)
                        while not done and size < MAX_BYTES * 0.8 and queue:
                            span = max(0.001, queue[-1][0] - queue[0][0])
                            remaining_wait = min(target - span, deadline - time.monotonic())
                            if remaining_wait <= 0:
                                break
                            try:
                                await asyncio.wait_for(condition.wait(), timeout=remaining_wait)
                            except asyncio.TimeoutError:
                                break
                        span = max(1.0, queue[-1][0] - queue[0][0])
                        if rate == 0:
                            rate = max(32000.0, size / span)
                        next_send = time.monotonic()
                        buffering = False
                    stamp, chunk = queue.popleft()
                    size -= len(chunk)
                    metrics["buffer_bytes"] = size
                    condition.notify_all()
                if time.monotonic() - last_starvation >= 120 and target > delay:
                    target = max(delay, target - 1)
                    metrics["target_seconds"] = target
                    last_starvation = time.monotonic()
                # Pace by bytes, not upstream arrival gaps. Adjust gently using queue depth.
                if not direct:
                    elapsed = time.monotonic() - metrics["started"]
                    if elapsed >= 20 and size < MAX_BYTES * 0.5:
                        observed = metrics["received_bytes"] / elapsed
                        rate = max(32000.0, rate * 0.995 + observed * 0.005)
                desired = max(1.0, min(MAX_BYTES * 0.8, rate * target))
                factor = max(0.85, min(1.15, 1 + 0.15 * (size / desired - 1)))
                now = time.monotonic()
                if not direct:
                    await asyncio.sleep(max(0, next_send - now))
                next_send = max(next_send, now) + len(chunk) / max(32000.0, rate * factor)
                metrics["pacing_mbps"] = 0 if direct else round(rate * factor * 8 / 1e6, 2)
                if test and (time.monotonic() - metrics["started"] >= 60 or metrics["sent_bytes"] + len(chunk) > 100_000_000):
                    metrics["end_reason"] = "Browser test limit reached"
                    break
                remaining = budget_remaining()
                if remaining is not None and len(chunk) > remaining:
                    metrics["end_reason"] = "Streaming data budget exhausted"
                    break
                record_usage(len(chunk))
                yield chunk
                metrics["sent_bytes"] += len(chunk)
                metrics["last_sent_at"] = time.monotonic()
                async with condition:
                    if not queue and not done:
                        target = min(60, target + 5)
                        last_starvation = time.monotonic()
                        metrics["starvations"] += 1
                        metrics["target_seconds"] = target
                        buffering = not direct
        finally:
            with anyio.CancelScope(shield=True):
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                metrics.setdefault("end_reason", "Stream ended or viewer disconnected")

    async def bounded_output():
        generator = output()
        try:
            async with asyncio.timeout(60):
                async for chunk in generator:
                    yield chunk
        except TimeoutError:
            pass
        finally:
            await generator.aclose()
    return TimedStreamingResponse(bounded_output() if test else output(), media_type="video/mp2t", headers={"Cache-Control":"no-store","Referrer-Policy":"no-referrer"})

@app.post("/diagnostics")
async def diagnostics(authorization: str = Header(default="")):
    if not authorization.startswith("Bearer "):
        raise HTTPException(403, "Access token required")
    token = authorization[7:]
    authorize(token)
    start = time.monotonic()
    await playlist(token)
    return {"channels": len(channels), "limit_reached": len(channels) >= 30000, "elapsed_ms": round((time.monotonic()-start)*1000), "playback_tested": False}

@app.post("/sample")
async def sample(authorization: str = Header(default=""), entry: int = 1):
    if not authorization.startswith("Bearer "):
        raise HTTPException(403, "Access token required")
    token = authorization[7:]
    authorize(token)
    await playlist(token)
    if lock.locked():
        raise HTTPException(429, "Stream already in use")
    async with lock:
        if not 1 <= entry <= len(channels):
            raise HTTPException(400, "Entry number outside imported playlist")
        url = next(url for i, url in enumerate(channels.values(), 1) if i == entry)
        count = 0
        prefix = bytearray()
        start = time.monotonic()
        last = start
        longest_gap = 0.0
        gaps = 0
        first_byte = None
        end_reason = "upstream ended response"
        try:
            async with asyncio.timeout(30):
                async with httpx.AsyncClient(timeout=httpx.Timeout(8, read=10), follow_redirects=False) as client:
                    async with upstream_stream(client, url) as response:
                        response.raise_for_status()
                        async for chunk in response.aiter_bytes(16384):
                            now = time.monotonic()
                            if first_byte is None:
                                first_byte = now - start
                            else:
                                gap = now - last
                                longest_gap = max(longest_gap, gap)
                                gaps += int(gap >= 1)
                            last = now
                            count += len(chunk)
                            if len(prefix) < 1024:
                                prefix.extend(chunk[:1024-len(prefix)])
                            if count >= 16*1024*1024:
                                end_reason = "data limit reached"
                                break
        except TimeoutError:
            end_reason = "time limit reached"
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            raise HTTPException(502, f"Upstream HTTP {status}: " + ("unsupported redirect received" if 300 <= status < 400 else "provider rejected or could not serve this entry"))
        except httpx.RequestError as exc:
            raise HTTPException(502, "Upstream connection error: " + type(exc).__name__)
        elapsed = max(time.monotonic()-start, 0.001)
        ts = any(all(prefix[i+j*188] == 71 for j in range(3)) for i in range(min(188,max(0,len(prefix)-376))))
        return {"bytes_received": count, "sample_seconds": round(elapsed,2), "average_mbps": round(count*8/elapsed/1000000,2), "mpeg_ts_detected": ts, "first_data_seconds": round(first_byte, 2) if first_byte is not None else None, "longest_data_gap_seconds": round(longest_gap, 2), "gaps_over_one_second": gaps, "end_reason": end_reason, "playback_tested": False}

@app.post("/channel-search")
async def channel_search(q: str = "", authorization: str = Header(default="")):
    if not authorization.startswith("Bearer "):
        raise HTTPException(403, "Access token required")
    token = authorization[7:]
    authorize(token)
    await playlist(token)
    query = q.strip().casefold()[:200]
    items = []
    for i, key in enumerate(channels, 1):
        name = channel_names.get(key, "Channel")
        if query in name.casefold():
            items.append({"entry": i, "name": name})
            if len(items) >= 50:
                break
    return {"items": items}

@app.post("/live-metrics")
async def live_metrics(authorization: str = Header(default="")):
    if not authorization.startswith("Bearer "):
        raise HTTPException(403, "Access token required")
    authorize(authorization[7:])
    result = dict(metrics)
    last_data = result.pop("last_data_at", None)
    result["seconds_since_data"] = round(time.monotonic() - last_data, 2) if last_data is not None else None
    last_sent = result.pop("last_sent_at", None)
    started = result.pop("started", None)
    now = time.monotonic()
    result["seconds_since_sent"] = round(now - last_sent, 2) if last_sent is not None else None
    result["session_state"] = ("Idle" if not result.get("active") else "Stalled" if now - (last_sent or started or now) > 35 else "Buffering" if last_sent is None else "Reconnecting" if last_data is not None and now - last_data > 10 else "Streaming")
    ended = result.pop("ended", None)
    result["uptime_seconds"] = round((ended if ended is not None else time.monotonic()) - started, 1) if started is not None else 0
    result["average_incoming_mbps"] = round(result.get("received_bytes", 0)*8/max(result["uptime_seconds"], 0.001)/1e6, 2)
    result["average_outgoing_mbps"] = round(result.get("sent_bytes", 0)*8/max(result["uptime_seconds"], 0.001)/1e6, 2)
    result["cooldown_seconds"] = max(0, round(provider_cooldown_until-time.monotonic()))
    result.update(connection_events)
    result["session_lock_held"] = lock.locked()
    result.update(usage_snapshot())
    result["remaining_bytes"] = budget_remaining()
    result["peak_memory_mib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
    return result


browser_tickets = {}
@app.post("/browser-ticket")
async def browser_ticket(entry: int = 1, authorization: str = Header(default="")):
    if not authorization.startswith("Bearer "):
        raise HTTPException(403)
    token = authorization[7:]
    authorize(token)
    await playlist(token)
    if not 1 <= entry <= len(channels):
        raise HTTPException(400, "Entry number outside imported playlist")
    now = time.monotonic()
    for key in list(browser_tickets):
        if browser_tickets[key][0] < now:
            browser_tickets.pop(key, None)
    if len(browser_tickets) >= 32:
        raise HTTPException(429, "Too many pending tests")
    ticket = secrets.token_urlsafe(32)
    channel = next(key for i, key in enumerate(channels, 1) if i == entry)
    browser_tickets[ticket] = (now + 30, channel)
    return {"ticket": ticket}

@app.get("/browser-stream")
async def browser_stream(ticket: str):
    item = browser_tickets.pop(ticket, None)
    if not item or item[0] < time.monotonic():
        raise HTTPException(403, "Playback ticket expired or already used")
    return await stream_response(os.getenv("ACCESS_TOKEN", ""), item[1], test=True)
