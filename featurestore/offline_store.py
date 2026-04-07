"""
Offline Store — Apache Iceberg on MinIO (S3-compatible), queried via DuckDB.

Key capability: point-in-time correct joins.
Given an entity_id and a timestamp T, return the feature values that were
available at exactly time T — not the current values, not future values.

This solves training/serving skew: the model is trained on the same feature
values it would have seen at prediction time, even for historical data.

Design (see docs/adr/001-iceberg-pit-correctness.md):
- Every feature write is appended as a new Iceberg snapshot with a timestamp
- DuckDB reads Parquet files directly from MinIO with time-travel WHERE clause
- No separate query engine needed — DuckDB runs in-process
"""

import io
import json
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
import pyarrow as pa
import duckdb
import boto3
import structlog

from featurestore.config import get_settings

logger = structlog.get_logger(__name__)


class OfflineStore:
    """
    Iceberg-style offline store backed by Parquet files on MinIO.

    Simplified Iceberg: each write creates a new Parquet partition under
    s3://bucket/warehouse/{feature_set}/dt={date}/ts={timestamp_ms}.parquet

    Point-in-time query: DuckDB reads all partitions for the feature set
    and filters WHERE event_timestamp <= as_of_timestamp, returning the
    latest value per entity before the cutoff.
    """

    def __init__(self) -> None:
        s = get_settings()
        self._s3 = boto3.client(
            "s3",
            endpoint_url=s.minio_endpoint,
            aws_access_key_id=s.minio_access_key,
            aws_secret_access_key=s.minio_secret_key,
        )
        self._bucket = s.minio_bucket
        self._ensure_bucket()

    def _ensure_bucket(self) -> None:
        try:
            self._s3.head_bucket(Bucket=self._bucket)
        except Exception:
            self._s3.create_bucket(Bucket=self._bucket)
            logger.info("minio_bucket_created", bucket=self._bucket)

    def _prefix(self, feature_set: str) -> str:
        return f"warehouse/{feature_set}"

    def write(
        self,
        feature_set: str,
        entity_id: str,
        features: dict,
        event_timestamp: datetime | None = None,
    ) -> None:
        """Append a new feature snapshot to the offline store."""
        ts = event_timestamp or datetime.now(timezone.utc)
        ts_ms = int(ts.timestamp() * 1000)
        date_str = ts.strftime("%Y-%m-%d")

        row = {
            "entity_id": entity_id,
            "event_timestamp": ts.isoformat(),
            "event_timestamp_ms": ts_ms,
            **features,
        }
        df = pd.DataFrame([row])
        table = pa.Table.from_pandas(df)

        buf = io.BytesIO()
        import pyarrow.parquet as pq
        pq.write_table(table, buf)
        buf.seek(0)

        key = f"{self._prefix(feature_set)}/dt={date_str}/ts={ts_ms}.parquet"
        self._s3.put_object(Bucket=self._bucket, Key=key, Body=buf.read())
        logger.debug("offline_write", feature_set=feature_set, entity_id=entity_id, key=key)

    def point_in_time_query(
        self,
        feature_set: str,
        entity_ids: list[str],
        as_of: datetime,
    ) -> pd.DataFrame:
        """
        Return feature values as they were at `as_of` timestamp.

        This is the core capability that prevents training/serving skew.
        A model trained on data from 2024-01-01 gets the features that
        existed on 2024-01-01 — not today's values.
        """
        as_of_ms = int(as_of.timestamp() * 1000)
        prefix = self._prefix(feature_set)

        # List all Parquet files for this feature set
        response = self._s3.list_objects_v2(Bucket=self._bucket, Prefix=prefix)
        if "Contents" not in response:
            return pd.DataFrame()

        # Generate presigned URLs for DuckDB to read directly
        urls = []
        for obj in response["Contents"]:
            if obj["Key"].endswith(".parquet"):
                url = self._s3.generate_presigned_url(
                    "get_object",
                    Params={"Bucket": self._bucket, "Key": obj["Key"]},
                    ExpiresIn=300,
                )
                urls.append(url)

        if not urls:
            return pd.DataFrame()

        # DuckDB point-in-time query — reads Parquet directly, no warehouse needed
        entity_list = ", ".join(f"'{e}'" for e in entity_ids)
        url_list = ", ".join(f"'{u}'" for u in urls)

        query = f"""
        WITH ranked AS (
            SELECT *,
                   ROW_NUMBER() OVER (
                       PARTITION BY entity_id
                       ORDER BY event_timestamp_ms DESC
                   ) as rn
            FROM read_parquet([{url_list}])
            WHERE entity_id IN ({entity_list})
              AND event_timestamp_ms <= {as_of_ms}
        )
        SELECT * EXCLUDE (rn, event_timestamp_ms)
        FROM ranked
        WHERE rn = 1
        """

        con = duckdb.connect()
        result = con.execute(query).df()
        con.close()

        logger.info(
            "pit_query",
            feature_set=feature_set,
            entity_count=len(entity_ids),
            as_of=as_of.isoformat(),
            rows_returned=len(result),
        )
        return result
