import pytest
from datetime import datetime, timezone, timedelta
from unittest.mock import AsyncMock, MagicMock, patch
import fakeredis.aioredis as fakeredis

from featurestore.online_store import OnlineStore
from featurestore.pipeline import FeaturePipeline


@pytest.fixture
def fake_redis():
    return fakeredis.FakeRedis(decode_responses=True)


@pytest.fixture
def online_store(fake_redis):
    return OnlineStore(client=fake_redis)


@pytest.mark.asyncio
async def test_online_write_and_read(online_store):
    await online_store.write("user_features", "user_1", {"age": 28, "spend": 142.5})
    result = await online_store.read("user_features", "user_1")
    assert result == {"age": 28, "spend": 142.5}


@pytest.mark.asyncio
async def test_online_read_miss_returns_none(online_store):
    result = await online_store.read("user_features", "nonexistent")
    assert result is None


@pytest.mark.asyncio
async def test_online_batch_read(online_store):
    await online_store.write("user_features", "u1", {"score": 0.9})
    await online_store.write("user_features", "u2", {"score": 0.5})

    results = await online_store.read_batch("user_features", ["u1", "u2", "u3"])
    assert results["u1"] == {"score": 0.9}
    assert results["u2"] == {"score": 0.5}
    assert results["u3"] is None


@pytest.mark.asyncio
async def test_pipeline_dual_write(online_store):
    mock_offline = MagicMock()
    pipeline = FeaturePipeline(online=online_store, offline=mock_offline)

    event = {
        "feature_set": "user_features",
        "entity_id": "user_42",
        "features": {"age": 30, "city": "Bengaluru"},
        "event_timestamp": "2024-06-01T10:00:00+00:00",
    }
    await pipeline.ingest_event(event)

    # Online store should have the feature
    result = await online_store.read("user_features", "user_42")
    assert result["age"] == 30

    # Offline store should have been called
    mock_offline.write.assert_called_once()
    args = mock_offline.write.call_args
    assert args[0][0] == "user_features"
    assert args[0][1] == "user_42"


@pytest.mark.asyncio
async def test_namespace_isolation(online_store):
    """Features in different feature sets don't cross-contaminate."""
    await online_store.write("set_a", "entity_1", {"x": 1})
    await online_store.write("set_b", "entity_1", {"x": 99})

    a = await online_store.read("set_a", "entity_1")
    b = await online_store.read("set_b", "entity_1")
    assert a["x"] == 1
    assert b["x"] == 99
