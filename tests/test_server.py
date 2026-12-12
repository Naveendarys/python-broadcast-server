import asyncio
import json
import os
import shutil
import socket
import subprocess
import time

import pytest
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from broadcast_server.auth import AuthError, issue_token, verify_token
from broadcast_server.client import render, to_frame
from broadcast_server.protocol import ProtocolError, encode, parse_client_frame
from broadcast_server.ratelimit import TokenBucket
from broadcast_server.server import BroadcastServer, Client, Config

SECRET = "test-secret-test-secret-test-secret"


def run(coro):
    return asyncio.run(asyncio.wait_for(coro, 20))


class Server:
    def __init__(self, backplane=None, **kw):
        kw.setdefault("port", 0)
        self.server = BroadcastServer(Config(**kw), backplane)

    async def __aenter__(self):
        await self.server.start()
        self.url = f"ws://127.0.0.1:{self.server.port}"
        return self

    async def __aexit__(self, *exc):
        await self.server.stop()

    def user(self, name):
        return connect(f"{self.url}/?name={name}")


async def until(ws, type_, **match):
    """Reads frames until one of the wanted type and fields arrives."""
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), 3))
        if frame["type"] == type_ and all(frame.get(k) == v for k, v in match.items()):
            return frame


def test_message_reaches_every_client_including_sender():
    async def go():
        async with Server() as s, s.user("a") as a, s.user("b") as b, s.user("c") as c:
            await until(c, "welcome")
            await a.send(encode("msg", text="hello"))
            for ws in (a, b, c):
                assert (await until(ws, "msg"))["from"] == "a"
    run(go())


def test_rooms_are_isolated():
    async def go():
        async with Server() as s, s.user("a") as a, s.user("b") as b:
            await b.send(encode("join", room="dev"))
            await until(b, "joined", room="dev")
            await a.send(encode("msg", text="lobby only"))
            await until(a, "msg", text="lobby only")
            await b.send(encode("msg", text="dev only"))
            assert (await until(b, "msg"))["text"] == "dev only"
    run(go())


def test_direct_message_only_reaches_target():
    async def go():
        async with Server() as s, s.user("a") as a, s.user("b") as b, s.user("c") as c:
            await until(c, "welcome")
            await a.send(encode("dm", to="b", text="secret"))
            assert (await until(b, "dm"))["text"] == "secret"
            await a.send(encode("msg", text="marker"))
            seen = []
            while (f := json.loads(await asyncio.wait_for(c.recv(), 3))).get("text") != "marker":
                seen.append(f["type"])
            assert "dm" not in seen
    run(go())


def test_history_is_replayed_to_late_joiners():
    async def go():
        async with Server(history_size=2) as s, s.user("a") as a:
            for i in range(3):
                await a.send(encode("msg", text=f"m{i}"))
                await until(a, "msg", text=f"m{i}")
            async with s.user("late") as late:
                history = await until(late, "history")
                assert [m["text"] for m in history["messages"]] == ["m1", "m2"]
    run(go())


def test_history_survives_restart(tmp_path):
    db = str(tmp_path / "h.db")

    async def go():
        async with Server(history_path=db) as s, s.user("a") as a:
            await a.send(encode("msg", text="persisted"))
            await until(a, "msg")
        async with Server(history_path=db) as s, s.user("b") as b:
            assert (await until(b, "history"))["messages"][0]["text"] == "persisted"
    run(go())


def test_disconnect_is_cleaned_up_and_announced():
    async def go():
        async with Server() as s, s.user("a") as a:
            async with s.user("b") as b:
                await until(b, "welcome")
            await until(a, "system", text="b left")
            await a.send(encode("who"))
            assert (await until(a, "who"))["users"] == ["a"]
            assert len(s.server.clients) == 1
    run(go())


def test_bad_frames_get_an_error_and_keep_the_connection():
    async def go():
        async with Server() as s, s.user("a") as a:
            for bad in ("nope", "[]", '{"type":"msg","text":""}', b"\x00"):
                await a.send(bad)
                await until(a, "error")
            await a.send(encode("msg", text="still here"))
            await until(a, "msg", text="still here")
    run(go())


def test_flooding_is_rate_limited():
    async def go():
        async with Server(rate=1, burst=3) as s, s.user("a") as a:
            for i in range(6):
                await a.send(encode("msg", text=str(i)))
            assert "rate limit" in (await until(a, "error"))["reason"]
    run(go())


def test_oversized_frame_closes_connection():
    async def go():
        async with Server() as s, s.user("a") as a:
            await a.send("x" * 20000)
            with pytest.raises(ConnectionClosed):
                while True:
                    await a.recv()
            assert a.close_code == 1009
    run(go())


def test_slow_client_is_dropped_without_blocking_others():
    class StuckSocket:
        closed = None

        async def close(self, code, reason):
            self.closed = code

    async def go():
        ws = StuckSocket()
        client = Client(ws, "slow", Config(queue_size=3))
        for i in range(10):
            client.send(str(i))
        await client.closing
        assert client.dropped and ws.closed == 1013 and client.queue.qsize() == 3
    run(go())


def test_shutdown_closes_clients_with_going_away():
    async def go():
        s = await Server().__aenter__()
        async with s.user("a") as a:
            await until(a, "welcome")
            stopping = asyncio.create_task(s.server.stop())
            with pytest.raises(ConnectionClosed):
                while True:
                    await a.recv()
            await stopping
            assert a.close_code == 1001
    run(go())


def test_jwt_is_required_when_secret_is_set():
    async def go():
        async with Server(secret=SECRET) as s:
            expired = issue_token(SECRET, "a", ttl_seconds=-10)
            forged = issue_token("x" * 40, "a")
            for headers in ({}, {"Authorization": f"Bearer {expired}"}, {"Authorization": f"Bearer {forged}"}):
                with pytest.raises(InvalidStatus) as e:
                    async with connect(s.url, additional_headers=headers):
                        pass
                assert e.value.response.status_code == 401
            good = {"Authorization": f"Bearer {issue_token(SECRET, 'naveen')}"}
            async with connect(f"{s.url}/?name=admin", additional_headers=good) as ws:
                assert (await until(ws, "welcome"))["name"] == "naveen"  # name comes from the token
    run(go())


def test_auth_guards():
    with pytest.raises(AuthError):
        BroadcastServer(Config(host="0.0.0.0"))
    with pytest.raises(AuthError):
        BroadcastServer(Config(secret="short"))
    with pytest.raises(AuthError):
        verify_token(SECRET, "garbage")


def test_token_bucket_refills():
    now = [0.0]
    bucket = TokenBucket(rate=2, burst=2, clock=lambda: now[0])
    assert [bucket.allow(), bucket.allow(), bucket.allow()] == [True, True, False]
    now[0] = 0.5
    assert bucket.allow() and not bucket.allow()


def test_client_commands_and_escape_stripping():
    assert parse_client_frame(to_frame("/dm bob hi there")) == {"type": "dm", "to": "bob", "text": "hi there"}
    assert parse_client_frame(to_frame("/join dev"))["room"] == "dev"
    assert to_frame("   ") is None and to_frame("/bogus") is None
    with pytest.raises(ProtocolError):
        parse_client_frame(encode("join", room="bad room!"))
    assert "\x1b" not in render({"type": "msg", "room": "r", "from": "x", "text": "\x1b[2Jboo"})


@pytest.fixture
def redis_url():
    if not shutil.which("redis-server"):
        pytest.skip("redis-server not installed")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    proc = subprocess.Popen(["redis-server", "--port", str(port), "--save", ""], stdout=subprocess.DEVNULL)
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), 0.1).close()
            break
        except OSError:
            time.sleep(0.05)
    yield f"redis://127.0.0.1:{port}"
    proc.terminate()
    proc.wait()


def test_two_instances_share_messages_through_redis(redis_url):
    from broadcast_server.backplane import RedisBackplane

    async def go():
        async with Server(RedisBackplane(redis_url)) as one, Server(RedisBackplane(redis_url)) as two:
            async with one.user("a") as a, two.user("b") as b:
                await until(a, "welcome")
                await until(b, "welcome")
                await a.send(encode("msg", text="across"))
                assert (await until(b, "msg"))["from"] == "a"
                await b.send(encode("dm", to="a", text="back"))
                assert (await until(a, "dm"))["text"] == "back"
            async with two.user("late") as late:
                assert (await until(late, "history"))["messages"][0]["text"] == "across"
    run(go())
