"""
Streaming pipeline — pure Python asyncio version.

Replaces Apache Flink for local development and portfolio demos.
Same dual-write logic (Kafka → Redis + MinIO), no JVM, no .jar file.

Production path: swap this for a real Flink job using PyFlink or the
Java Flink SDK. The online_store and offline_store interfaces are identical.

Run standalone:
    python -m featurestore.pipeline_runner
"""

import asyncio
import json
import signal
import structlog
import redis.asyncio as aioredis

from featurestore.config import get_settings
from featurestore.online_store import OnlineStore
from featurestore.offline_store import OfflineStore
from featurestore.pipeline import FeaturePipeline

logger = structlog.get_logger(__name__)


async def run():
    s = get_settings()
    redis_client = aioredis.from_url(s.redis_url, decode_responses=True)
    online  = OnlineStore(redis_client)
    offline = OfflineStore()
    pipeline = FeaturePipeline(online, offline)

    loop = asyncio.get_event_loop()
    loop.add_signal_handler(signal.SIGINT,  pipeline.stop)
    loop.add_signal_handler(signal.SIGTERM, pipeline.stop)

    logger.info("pipeline_starting", broker=s.kafka_bootstrap_servers)
    await pipeline.run_kafka_consumer()
    await redis_client.aclose()
    logger.info("pipeline_stopped")


if __name__ == "__main__":
    asyncio.run(run())
