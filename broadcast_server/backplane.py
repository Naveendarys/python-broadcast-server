"""Fan-out between server instances.

LocalBackplane delivers inside one process. RedisBackplane publishes through Redis pub/sub so that
clients connected to different instances still see each other's messages."""
import asyncio
import json
import logging

log = logging.getLogger(__name__)


class LocalBackplane:
    async def start(self, deliver):
        self.deliver = deliver

    async def publish(self, event: dict):
        self.deliver(event)

    async def stop(self):
        pass


class RedisBackplane:
    CHANNEL = "broadcast-server"

    def __init__(self, url: str):
        from redis import asyncio as redis
        self.redis = redis.from_url(url, decode_responses=True)

    async def start(self, deliver):
        self.deliver = deliver
        self.pubsub = self.redis.pubsub()
        await self.pubsub.subscribe(self.CHANNEL)
        self.task = asyncio.create_task(self._listen())

    async def _listen(self):
        while True:
            try:
                async for item in self.pubsub.listen():
                    if item["type"] == "message":
                        self.deliver(json.loads(item["data"]))
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("redis listener failed, retrying")
                await asyncio.sleep(1)

    async def publish(self, event: dict):
        await self.redis.publish(self.CHANNEL, json.dumps(event))

    async def stop(self):
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        await self.pubsub.aclose()
        await self.redis.aclose()
