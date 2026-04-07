"""
Feature pipeline — consumes events from Kafka, computes features,
and writes to both the online (Redis) and offline (Iceberg/MinIO) store.

In production this would be a Flink job. For local dev it's an asyncio
consumer that demonstrates the same dual-write pattern.
"""

import asyncio
import json
from datetime import datetime, timezone
import structlog
from aiokafka import AIOKafkaConsumer

from featurestore.online_store import OnlineStore
from featurestore.offline_store import OfflineStore
from featurestore.config import get_settings

logger = structlog.get_logger(__name__)

FEATURE_TOPIC = "feature-events"


class FeaturePipeline:
    """
    Dual-write pipeline: every feature event goes to:
    1. Redis (online store)  — for low-latency serving
    2. MinIO/Iceberg (offline store) — for training + point-in-time queries

    This is what prevents training/serving skew: both stores are written
    from the same pipeline event, so they are always in sync.
    """

    def __init__(self, online: OnlineStore, offline: OfflineStore) -> None:
        self._online = online
        self._offline = offline
        self._running = False

    async def ingest_event(self, event: dict) -> None:
        """
        Process a single feature event.
        Expected format:
        {
            "feature_set": "user_features",
            "entity_id": "user_123",
            "features": {"age": 28, "spend_30d": 142.5},
            "event_timestamp": "2024-06-01T12:00:00Z"  (optional)
        }
        """
        feature_set = event["feature_set"]
        entity_id = event["entity_id"]
        features = event["features"]
        ts_str = event.get("event_timestamp")
        ts = datetime.fromisoformat(ts_str) if ts_str else datetime.now(timezone.utc)

        # Dual write — both stores updated atomically (best-effort, not transactional)
        await self._online.write(feature_set, entity_id, features)
        self._offline.write(feature_set, entity_id, features, event_timestamp=ts)

        logger.info(
            "feature_ingested",
            feature_set=feature_set,
            entity_id=entity_id,
            timestamp=ts.isoformat(),
        )

    async def run_kafka_consumer(self) -> None:
        """Consume feature events from Kafka indefinitely."""
        s = get_settings()
        consumer = AIOKafkaConsumer(
            FEATURE_TOPIC,
            bootstrap_servers=s.kafka_bootstrap_servers,
            group_id="feature-pipeline",
            auto_offset_reset="earliest",
        )
        await consumer.start()
        self._running = True
        logger.info("feature_pipeline_started", topic=FEATURE_TOPIC)

        try:
            async for msg in consumer:
                if not self._running:
                    break
                event = json.loads(msg.value)
                await self.ingest_event(event)
        finally:
            await consumer.stop()

    def stop(self) -> None:
        self._running = False
