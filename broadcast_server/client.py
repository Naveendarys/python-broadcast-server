"""Terminal client with automatic reconnect and exponential backoff."""
import asyncio
import json
import random
import sys
from urllib.parse import quote

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from .protocol import encode

HELP = "Commands: /join <room>  /dm <user> <text>  /who  /quit"


def to_frame(line: str):
    """Turns a typed line into a protocol frame, or None if there is nothing to send."""
    line = line.strip()
    if not line:
        return None
    if line == "/who":
        return encode("who")
    if line.startswith("/join "):
        return encode("join", room=line[6:].strip())
    if line.startswith("/dm "):
        to, _, text = line[4:].strip().partition(" ")
        return encode("dm", to=to, text=text) if text else None
    if line.startswith("/"):
        return None
    return encode("msg", text=line)


def clean(value) -> str:
    """Strips control characters so another user cannot inject terminal escape sequences."""
    return "".join(ch for ch in str(value) if ch.isprintable())


def render(frame: dict) -> str:
    kind = frame["type"]
    if kind == "msg":
        return f"[{clean(frame['room'])}] {clean(frame['from'])}: {clean(frame['text'])}"
    if kind == "dm":
        return f"(dm from {clean(frame['from'])}) {clean(frame['text'])}"
    if kind == "dm_sent":
        return f"(dm to {clean(frame['to'])}) {clean(frame['text'])}"
    if kind == "history":
        return "\n".join(f"  earlier {clean(m['from'])}: {clean(m['text'])}" for m in frame["messages"])
    if kind == "who":
        return "online: " + ", ".join(map(clean, frame["users"]))
    if kind in ("welcome", "joined"):
        return f"* you are in {clean(frame['room'])}"
    if kind == "system":
        return f"* {clean(frame['text'])}"
    return f"! {clean(frame.get('reason', frame))}"


def backoff(attempt: int) -> float:
    """1, 2, 4 ... capped at 30 seconds, with jitter so clients do not reconnect all at once."""
    return min(30, 2 ** attempt) * random.uniform(0.5, 1.0)


async def _stdin_lines(queue: asyncio.Queue):
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
    while line := await reader.readline():
        await queue.put(line.decode(errors="replace"))
    await queue.put("/quit")


async def _queue_lines_from_thread(queue: asyncio.Queue):
    """Fallback for Windows and redirected files, where pipes cannot be watched by the event loop."""
    loop = asyncio.get_running_loop()
    import threading

    def read():
        for line in sys.stdin:
            loop.call_soon_threadsafe(queue.put_nowait, line)
        loop.call_soon_threadsafe(queue.put_nowait, "/quit")

    threading.Thread(target=read, daemon=True).start()


async def _input(queue):
    try:
        if sys.platform == "win32":
            raise NotImplementedError
        await _stdin_lines(queue)
    except (NotImplementedError, ValueError, OSError):
        await _queue_lines_from_thread(queue)


async def _session(ws, lines: asyncio.Queue) -> bool:
    """Returns True when the user quits, False when the connection is lost."""
    async def receive():
        async for raw in ws:
            text = render(json.loads(raw))
            if text:
                print(text, flush=True)

    async def send():
        while True:
            line = await lines.get()
            if line.strip() == "/quit":
                return
            frame = to_frame(line)
            if frame:
                await ws.send(frame)
            elif line.strip():
                print(HELP)

    tasks = [asyncio.create_task(receive()), asyncio.create_task(send())]
    done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for t in pending:
        t.cancel()
    await asyncio.gather(*pending, return_exceptions=True)
    quit_requested = tasks[1] in done and tasks[1].exception() is None
    for t in done:
        t.exception()  # mark as retrieved
    return quit_requested


async def run_client(url: str, name: str, token=None):
    headers = {"Authorization": f"Bearer {token}"} if token else None
    if not token:
        url = f"{url}/?name={quote(name)}"
    lines: asyncio.Queue = asyncio.Queue()
    reader = asyncio.create_task(_input(lines))
    attempt = 0
    print(HELP)
    try:
        while True:
            try:
                async with connect(url, additional_headers=headers) as ws:
                    attempt = 0
                    if await _session(ws, lines):
                        return 0
                print("! connection lost")
            except InvalidStatus as e:
                if e.response.status_code in (400, 401):
                    print(f"! rejected: {e.response.body.decode(errors='replace').strip()}")
                    return 1
                print(f"! server returned {e.response.status_code}")
            except (OSError, ConnectionClosed, TimeoutError) as e:
                print(f"! cannot connect: {e}")
            delay = backoff(attempt)
            attempt += 1
            print(f"! retrying in {delay:.1f}s (Ctrl+C to stop)", flush=True)
            await asyncio.sleep(delay)
    finally:
        reader.cancel()
