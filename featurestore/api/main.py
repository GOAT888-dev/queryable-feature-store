from contextlib import asynccontextmanager
from datetime import datetime
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import make_asgi_app
from pydantic import BaseModel
from typing import Any
import structlog

from featurestore.config import get_settings
from featurestore.registry import FeatureRegistry
from featurestore.online_store import OnlineStore
from featurestore.offline_store import OfflineStore
from featurestore.pipeline import FeaturePipeline

logger = structlog.get_logger(__name__)
registry = FeatureRegistry()
offline = OfflineStore()


@asynccontextmanager
async def lifespan(app: FastAPI):
    s = get_settings()
    app.state.redis = aioredis.from_url(s.redis_url, decode_responses=True)
    await registry.init_db()
    logger.info("feature_store_ready")
    yield
    await app.state.redis.aclose()


app = FastAPI(
    title="Queryable Feature Store",
    description="A lightweight feature store with online (Redis) + offline (Iceberg/MinIO) stores and point-in-time correct queries.",
    version="1.0.0",
    lifespan=lifespan,
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.mount("/metrics", make_asgi_app())


# ── Schemas ───────────────────────────────────────────────────────────────────

class IngestRequest(BaseModel):
    feature_set: str
    entity_id: str
    features: dict[str, Any]
    event_timestamp: str | None = None


class OnlineReadRequest(BaseModel):
    feature_set: str
    entity_ids: list[str]


class PITQueryRequest(BaseModel):
    feature_set: str
    entity_ids: list[str]
    as_of: str   # ISO 8601 timestamp


class RegisterRequest(BaseModel):
    name: str
    version: int
    schema: dict[str, str]
    owner: str
    tags: list[str] = []
    description: str = ""


# ── Routes ────────────────────────────────────────────────────────────────────

@app.post("/features/ingest", tags=["features"])
async def ingest(body: IngestRequest, request=None):
    from fastapi import Request
    online = OnlineStore(app.state.redis)
    pipeline = FeaturePipeline(online, offline)
    await pipeline.ingest_event(body.model_dump())
    return {"status": "ok", "entity_id": body.entity_id}


@app.post("/features/online", tags=["features"])
async def read_online(body: OnlineReadRequest):
    online = OnlineStore(app.state.redis)
    results = await online.read_batch(body.feature_set, body.entity_ids)
    return {"feature_set": body.feature_set, "results": results}


@app.post("/features/pit-query", tags=["features"])
async def pit_query(body: PITQueryRequest):
    """
    Point-in-time correct query — returns feature values as they were at `as_of`.
    This is the core feature that prevents training/serving skew.
    """
    as_of = datetime.fromisoformat(body.as_of)
    df = offline.point_in_time_query(body.feature_set, body.entity_ids, as_of)
    return {
        "feature_set": body.feature_set,
        "as_of": body.as_of,
        "rows": df.to_dict(orient="records"),
    }


@app.post("/registry/register", tags=["registry"])
async def register_feature_set(body: RegisterRequest):
    record = await registry.register(**body.model_dump())
    return {"name": record.name, "version": record.version}


@app.get("/registry/features", tags=["registry"])
async def list_features():
    records = await registry.list_all()
    return [{"name": r.name, "version": r.version, "owner": r.owner} for r in records]


@app.get("/health", tags=["health"])
async def health():
    return {"status": "ok"}
