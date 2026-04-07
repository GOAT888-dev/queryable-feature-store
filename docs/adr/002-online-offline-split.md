# ADR 002 — Online/offline store split

**Date**: 2024-06  
**Status**: Accepted

## Decision

Two separate stores with different characteristics:
- **Online store** (Redis): latest feature value per entity, sub-ms read latency
- **Offline store** (Iceberg/MinIO): full history, PIT queries, training datasets

Both are written from the same pipeline event (dual-write).

## Rationale

A single store can't serve both use cases optimally:
- Training needs full history with time-travel → Iceberg
- Serving needs current state at <5ms → Redis

The dual-write pattern ensures both stores are always in sync. The same
pipeline event goes to both, so training and serving features derive from
the same source — eliminating skew at the pipeline level.

## Consequences

- **Positive**: Sub-ms serving latency, full historical PIT queries
- **Positive**: No skew — both stores written from identical events
- **Negative**: Dual-write complexity — partial failure possible
- **Mitigation**: Offline write is synchronous, online is best-effort;
  offline is the source of truth for backfills
