# Queryable Feature Store

A lightweight feature store with online (Redis) + offline (Apache Iceberg on MinIO)
stores and point-in-time correct queries. Solves the training/serving skew problem
that causes production ML failures at scale.

100% free. Runs locally via Docker Compose. No cloud account needed.

---

## The core problem solved

**Training/serving skew**: a model trained on "what user_123's spend was on Jan 1"
should use the spend value that *existed* on Jan 1 — not today's updated value.
Without point-in-time (PIT) correctness, models are trained on future information
they couldn't have seen at prediction time.

```python
# PIT-correct query — returns features as they were at 2024-01-01
df = store.point_in_time_query(
    feature_set="user_features",
    entity_ids=["user_1", "user_2"],
    as_of=datetime(2024, 1, 1),
)
```

---

## Architecture

```
Kafka events → Feature pipeline (dual-write)
                    ├── Redis (online store)   → serving API, <1ms latency
                    └── MinIO/Iceberg          → PIT queries, training datasets
                         (Parquet, partitioned by timestamp)
                                ↓
                           DuckDB (in-process query engine)
                           "WHERE event_timestamp <= as_of"
```

---

## Stack

| Component | Technology |
|---|---|
| Online store | Redis (sub-ms latency) |
| Offline store | Apache Iceberg on MinIO (S3-compatible) |
| Query engine | DuckDB (in-process, no warehouse needed) |
| Feature pipeline | Kafka + asyncio consumer |
| Feature registry | PostgreSQL |
| API | FastAPI |
| Monitoring | Prometheus + Grafana |

---

## Quickstart

```bash
git clone https://github.com/yourusername/queryable-feature-store
cd queryable-feature-store
cp .env.example .env
docker compose up -d
```

### Ingest a feature

```bash
curl -X POST http://localhost:8000/features/ingest \
  -H "Content-Type: application/json" \
  -d '{
    "feature_set": "user_features",
    "entity_id": "user_1",
    "features": {"age": 28, "spend_30d": 142.5},
    "event_timestamp": "2024-01-01T00:00:00Z"
  }'
```

### Serve features online (low latency)

```bash
curl -X POST http://localhost:8000/features/online \
  -H "Content-Type: application/json" \
  -d '{"feature_set": "user_features", "entity_ids": ["user_1"]}'
```

### Point-in-time query (training datasets)

```bash
curl -X POST http://localhost:8000/features/pit-query \
  -H "Content-Type: application/json" \
  -d '{
    "feature_set": "user_features",
    "entity_ids": ["user_1"],
    "as_of": "2024-01-01T12:00:00Z"
  }'
```

---

## Running tests

```bash
pip install -r requirements.txt
pytest tests/ -v --cov=featurestore
```

---

## Project structure

```
queryable-feature-store/
├── featurestore/
│   ├── api/main.py          # FastAPI serving API
│   ├── online_store.py      # Redis — latest features, sub-ms serving
│   ├── offline_store.py     # Iceberg/MinIO — history + PIT queries
│   ├── pipeline.py          # Kafka consumer — dual-write to both stores
│   ├── registry.py          # PostgreSQL feature registry
│   └── config.py
├── tests/
├── docs/adr/
├── docker-compose.yml
└── Dockerfile
```

---

## License

MIT
