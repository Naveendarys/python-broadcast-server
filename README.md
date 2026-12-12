# Broadcast Server

A real time chat server and CLI client built on asyncio and WebSockets.

## Features
- Rooms, direct messages and `/who`
- JWT authentication, checked before the WebSocket upgrade
- Message history in SQLite, replayed when you join a room
- Back pressure: each client has a bounded send queue, so a slow reader is dropped instead of stalling everyone
- Token bucket rate limiting and a 16 KB frame limit
- Heartbeat pings, client auto reconnect with exponential backoff and jitter
- Graceful shutdown with close code 1001
- Optional Redis pub/sub to run several server instances
- 16 tests and a GitHub Actions workflow

## Quick start
```
pip install -e .
broadcast-server start                  # terminal 1
broadcast-server connect --name asha    # terminal 2
broadcast-server connect --name ravi    # terminal 3
```
Client commands: `/join <room>`, `/dm <user> <text>`, `/who`, `/quit`.

Without a secret the server runs in open mode and only listens on localhost.

## With authentication
```
export BROADCAST_SECRET=$(python -c "import secrets; print(secrets.token_hex(32))")
broadcast-server start
broadcast-server connect --token "$(broadcast-server token asha)"   # same secret in this shell
```

## Architecture
```
client --ws--> server instance --publish--> backplane (in process or Redis)
client <--ws-- per client queue <--deliver--+
```

## Load test
`python scripts/load_test.py 200 100` on one Linux cloud machine, clients and server in one process:
200 clients, 20,000 deliveries, p50 about 9 ms, p95 about 14 ms, p99 about 117 ms. Your numbers will differ.

## Tests
```
pip install -e ".[dev]"
pytest
```
The Redis test is skipped if `redis-server` is not installed.

## Limitations
- History is per instance. An instance that was down misses the messages sent meanwhile.
- `/who` lists only users on the same instance.
- TLS is expected to be handled by a reverse proxy. Do not send tokens over plain `ws://` on a public network.
