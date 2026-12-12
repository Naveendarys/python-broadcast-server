"""broadcast-server start | connect | token"""
import argparse
import asyncio
import logging
import os
import signal
import sys

from .auth import AuthError, issue_token
from .client import run_client
from .server import BroadcastServer, Config

SECRET_ENV = "BROADCAST_SECRET"


async def serve_forever(config: Config, redis_url=None):
    backplane = None
    if redis_url:
        from .backplane import RedisBackplane
        backplane = RedisBackplane(redis_url)
    server = BroadcastServer(config, backplane)
    await server.start()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows: Ctrl+C cancels the task instead
            pass
    try:
        await stop.wait()
    finally:
        logging.info("shutting down")
        await server.stop()


def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="broadcast-server")
    sub = ap.add_subparsers(dest="command", required=True)
    s = sub.add_parser("start", help="start the server")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8765)
    s.add_argument("--db", default="history.db", help="history file")
    s.add_argument("--redis", help="redis URL, to run several instances behind a load balancer")
    c = sub.add_parser("connect", help="connect as a client")
    c.add_argument("--url", default="ws://127.0.0.1:8765")
    c.add_argument("--name", default=f"user{os.getpid()}", help="used only when the server has no secret")
    c.add_argument("--token", default=os.environ.get("BROADCAST_TOKEN"))
    t = sub.add_parser("token", help=f"issue a login token, needs {SECRET_ENV}")
    t.add_argument("name")
    t.add_argument("--ttl", type=int, default=3600, help="seconds")
    return ap


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    secret = os.environ.get(SECRET_ENV) or None
    try:
        if args.command == "start":
            asyncio.run(serve_forever(Config(args.host, args.port, secret, args.db), args.redis))
        elif args.command == "connect":
            return asyncio.run(run_client(args.url, args.name, args.token))
        else:
            if not secret:
                raise AuthError(f"set {SECRET_ENV} first")
            print(issue_token(secret, args.name, args.ttl))
    except KeyboardInterrupt:
        pass
    except AuthError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    return 0
