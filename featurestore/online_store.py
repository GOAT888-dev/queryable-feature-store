"""
Online Store — Redis-backed low-latency feature serving.

Serves pre-computed features at inference time with sub-millisecond latency.
Features are written here by the Flink streaming pipeline and read by the
serving API.

Key schema: {feature_set}:{entity_id} → JSON dict of feature values

Design decision (see docs/adr/002-online-offline-split.md):
The online store holds only the LATEST feature value per entity. Historical
values live in the offline Iceberg store. This matches the training/serving
pattern: training needs history, serving needs current state.
"""

import json
import redis.asyncio as aioredis
import structlog
from featurestore.config import get_settings

logger = structlog.get_logger(__name__)

DEFAULT_TTL = 86400  # 24h — features stale after 1 day


class OnlineStore:
    def __init__(self, client: aioredis.Redis) -> None:
        self._redis = client

    def _key(self, feature_set: str, entity_id: str) -> str:
        return f"fs:{feature_set}:{entity_id}"

    async def write(
        self,
        feature_set: str,
        entity_id: str,
        features: dict,
        ttl: int = DEFAULT_TTL,
    ) -> None:
        key = self._key(feature_set, entity_id)
        await self._redis.setex(key, ttl, json.dumps(features))
        logger.debug("online_write", feature_set=feature_set, entity_id=entity_id)

    async def read(self, feature_set: str, entity_id: str) -> dict | None:
        key = self._key(feature_set, entity_id)
        raw = await self._redis.get(key)
        if raw is None:
            logger.debug("online_miss", feature_set=feature_set, entity_id=entity_id)
            return None
        return json.loads(raw)

    async def read_batch(
        self, feature_set: str, entity_ids: list[str]
    ) -> dict[str, dict | None]:
        """Batch read via pipeline — single round-trip for N entities."""
        keys = [self._key(feature_set, eid) for eid in entity_ids]
        async with self._redis.pipeline() as pipe:
            for k in keys:
                pipe.get(k)
            results = await pipe.execute()
        return {
            eid: json.loads(raw) if raw else None
            for eid, raw in zip(entity_ids, results)
        }

    async def delete(self, feature_set: str, entity_id: str) -> None:
        await self._redis.delete(self._key(feature_set, entity_id))
