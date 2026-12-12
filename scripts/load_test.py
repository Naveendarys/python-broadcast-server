"""Measures fan-out latency. Starts its own server.  Usage: python scripts/load_test.py [clients] [messages]"""
import asyncio
import json
import statistics
import sys
import time

from websockets.asyncio.client import connect

from broadcast_server.protocol import encode
from broadcast_server.server import BroadcastServer, Config


async def main(n_clients: int, n_messages: int):
    server = BroadcastServer(Config(port=0, rate=1000, burst=1000, queue_size=10000))
    await server.start()
    url = f"ws://127.0.0.1:{server.port}"
    clients = [await connect(f"{url}/?name=u{i}") for i in range(n_clients)]
    latencies = []

    async def reader(ws):
        seen = 0
        while seen < n_messages:
            frame = json.loads(await ws.recv())
            if frame["type"] == "msg":
                latencies.append((time.perf_counter() - float(frame["text"])) * 1000)
                seen += 1

    readers = [asyncio.create_task(reader(ws)) for ws in clients]
    start = time.perf_counter()
    for _ in range(n_messages):
        await clients[0].send(encode("msg", text=repr(time.perf_counter())))
        await asyncio.sleep(0.02)
    await asyncio.wait_for(asyncio.gather(*readers), 60)
    elapsed = time.perf_counter() - start
    for ws in clients:
        await ws.close()
    await server.stop()
    q = statistics.quantiles(latencies, n=100)
    print(f"{n_clients} clients, {n_messages} messages, {len(latencies)} deliveries in {elapsed:.1f}s")
    print(f"latency p50 {q[49]:.1f} ms, p95 {q[94]:.1f} ms, p99 {q[98]:.1f} ms")


if __name__ == "__main__":
    args = [int(a) for a in sys.argv[1:]]
    asyncio.run(main(*(args + [200, 100][len(args):])))
