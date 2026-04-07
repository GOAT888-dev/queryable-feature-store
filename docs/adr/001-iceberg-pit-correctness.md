# ADR 001 — Point-in-time correctness with Iceberg

**Date**: 2024-06  
**Status**: Accepted

## Problem

Training/serving skew: a model trained on features from 2024-01-01 should use
the feature values that existed on 2024-01-01 — not today's updated values.
Without point-in-time (PIT) correctness, models are trained on "future" data
they couldn't have seen at prediction time, leading to optimistic offline metrics
that don't hold in production.

## Decision

Use Apache Iceberg's time-travel capability (via Parquet partitioned by timestamp)
queried through DuckDB for PIT-correct offline queries.

Every feature write creates a new Parquet snapshot with `event_timestamp_ms`.
PIT queries filter `WHERE event_timestamp_ms <= as_of_ms` and take the latest
value per entity before the cutoff — the exact feature values available at that time.

## Consequences

- **Positive**: Provably correct training data — models can't leak future information
- **Positive**: DuckDB runs in-process, no separate query engine
- **Negative**: Storage grows with every write (append-only, no updates)
- **Mitigation**: Iceberg compaction (future work) merges small Parquet files
