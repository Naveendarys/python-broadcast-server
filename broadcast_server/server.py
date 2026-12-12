"""WebSocket broadcast server with rooms, direct messages, auth, history and back pressure."""
import asyncio
import logging
import time
from dataclasses import dataclass
from http import HTTPStatus
from typing import Optional
from urllib.parse import parse_qs, urlsplit

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from .auth import AuthError, check_secret, verify_token
from .backplane import LocalBackplane
from .history import History
from .protocol import NAME_RE, ProtocolError, encode, parse_client_frame
from .ratelimit import TokenBucket

log = logging.getLogger(__name__)
DEFAULT_ROOM = "lobby"


@dataclass
class Config:
    host: str = "127.0.0.1"
    port: int = 8765
    secret: Optional[str] = None      # None means open mode: any name, local use only
    history_path: str = ":memory:"
    history_size: int = 20
    rate: float = 5.0                 # messages per second per client
    burst: int = 10
    queue_size: int = 100             # pending frames before a slow client is dropped
    ping_interval: float = 20.0
    ping_timeout: float = 20.0


class Client:
    """One connection. All writes go through a bounded queue drained by a single writer task,
    so one slow reader can never stall delivery to everyone else."""

    def __init__(self, ws, name: str, config: Config):
        self.ws, self.name, self.room = ws, name, DEFAULT_ROOM
        self.queue: asyncio.Queue = asyncio.Queue(config.queue_size)
        self.bucket = TokenBucket(config.rate, config.burst)
        self.dropped = False
        self.closing = None

    def send(self, frame: str) -> None:
        if self.dropped:
            return
        try:
            self.queue.put_nowait(frame)
        except asyncio.QueueFull:
            self.dropped = True
            log.warning("dropping slow client %s", self.name)
            self.closing = asyncio.create_task(self.ws.close(1013, "client too slow"))

    async def writer(self):
        try:
            while True:
                await self.ws.send(await self.queue.get())
        except ConnectionClosed:
            pass


class BroadcastServer:
    def __init__(self, config: Config, backplane=None):
        if config.secret is not None:
            check_secret(config.secret)
        elif config.host not in ("127.0.0.1", "localhost", "::1"):
            raise AuthError("refusing to listen on a public address without a secret")
        self.config = config
        self.backplane = backplane or LocalBackplane()
        self.clients: set = set()
        self.history = History(config.history_path)
        self._server = None

    @property
    def port(self) -> int:
        return self._server.sockets[0].getsockname()[1]

    async def start(self):
        await self.backplane.start(self._deliver)
        self._server = await serve(
            self._handle, self.config.host, self.config.port, process_request=self._authenticate,
            max_size=16 * 1024, ping_interval=self.config.ping_interval, ping_timeout=self.config.ping_timeout)
        log.info("listening on ws://%s:%s (%s)", self.config.host, self.port,
                 "JWT required" if self.config.secret else "open mode")

    async def stop(self):
        """Closes every connection with code 1001 (going away), then releases resources."""
        self._server.close()
        await self._server.wait_closed()
        await self.backplane.stop()
        self.history.close()

    def _authenticate(self, connection, request):
        """Runs before the WebSocket upgrade, so bad credentials never get a connection."""
        if self.config.secret is None:
            name = parse_qs(urlsplit(request.path).query).get("name", ["guest"])[0]
            if not NAME_RE.match(name):
                return connection.respond(HTTPStatus.BAD_REQUEST, "invalid name\n")
        else:
            scheme, _, token = request.headers.get("Authorization", "").partition(" ")
            try:
                if scheme.lower() != "bearer":
                    raise AuthError("missing bearer token")
                name = verify_token(self.config.secret, token)
            except AuthError as e:
                return connection.respond(HTTPStatus.UNAUTHORIZED, f"{e}\n")
        connection.username = name
        return None

    async def _handle(self, ws):
        client = Client(ws, ws.username, self.config)
        self.clients.add(client)
        writer = asyncio.create_task(client.writer())
        try:
            client.send(encode("welcome", name=client.name, room=client.room))
            self._send_history(client)
            await self._system(client.room, f"{client.name} joined")
            async for raw in ws:
                await self._on_frame(client, raw)
        except ConnectionClosed:
            pass
        finally:
            self.clients.discard(client)
            writer.cancel()
            await self._system(client.room, f"{client.name} left")

    async def _on_frame(self, client: Client, raw):
        if not client.bucket.allow():
            client.send(encode("error", reason="rate limit exceeded, slow down"))
            return
        try:
            frame = parse_client_frame(raw)
        except ProtocolError as e:
            client.send(encode("error", reason=str(e)))
            return
        kind = frame["type"]
        if kind == "msg":
            await self.backplane.publish(
                {"kind": "msg", "room": client.room, "from": client.name, "text": frame["text"], "ts": time.time()})
        elif kind == "dm":
            await self.backplane.publish(
                {"kind": "dm", "to": frame["to"], "from": client.name, "text": frame["text"], "ts": time.time()})
            client.send(encode("dm_sent", to=frame["to"], text=frame["text"]))
        elif kind == "join" and frame["room"] != client.room:
            old, client.room = client.room, frame["room"]
            await self._system(old, f"{client.name} left")
            client.send(encode("joined", room=client.room))
            self._send_history(client)
            await self._system(client.room, f"{client.name} joined")
        elif kind == "who":
            names = sorted({c.name for c in self.clients if c.room == client.room})
            client.send(encode("who", room=client.room, users=names))

    def _send_history(self, client: Client):
        messages = self.history.recent(client.room, self.config.history_size)
        client.send(encode("history", room=client.room, messages=messages))

    async def _system(self, room: str, text: str):
        await self.backplane.publish({"kind": "system", "room": room, "text": text, "ts": time.time()})

    def _deliver(self, event: dict):
        """Sends one backplane event to the matching local clients. Never blocks."""
        kind = event["kind"]
        if kind == "msg":  # every instance receives every message, so each keeps a full history
            self.history.add(event["room"], event["from"], event["text"], event["ts"])
        fields = {k: v for k, v in event.items() if k != "kind"}
        frame = encode(kind, **fields)
        for c in list(self.clients):
            if (kind == "dm" and c.name == event["to"]) or (kind != "dm" and c.room == event["room"]):
                c.send(frame)
