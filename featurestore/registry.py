"""
Feature Registry — single source of truth for feature definitions.

Every feature set (name, version, schema, owner, tags) lives here.
Workers and consumers look up feature metadata from the registry before
reading from the online (Redis) or offline (Iceberg) store.

Design: PostgreSQL-backed with asyncpg. Simple but durable — avoids
the complexity of a distributed config store for v1.0.
"""

from datetime import datetime, timezone
from typing import Any
import structlog
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker
from sqlalchemy import String, DateTime, JSON, select
from featurestore.config import get_settings

logger = structlog.get_logger(__name__)


class Base(DeclarativeBase):
    pass


class FeatureSetRecord(Base):
    __tablename__ = "feature_sets"

    name:        Mapped[str]      = mapped_column(String(128), primary_key=True)
    version:     Mapped[int]      = mapped_column(primary_key=True)
    schema:      Mapped[dict]     = mapped_column(JSON)
    owner:       Mapped[str]      = mapped_column(String(128))
    tags:        Mapped[list]     = mapped_column(JSON, default=list)
    created_at:  Mapped[datetime] = mapped_column(DateTime(timezone=True),
                                    default=lambda: datetime.now(timezone.utc))
    description: Mapped[str]      = mapped_column(String(512), default="")


class FeatureRegistry:
    def __init__(self) -> None:
        s = get_settings()
        self._engine = create_async_engine(s.database_url, echo=False)
        self._session = sessionmaker(self._engine, class_=AsyncSession, expire_on_commit=False)

    async def init_db(self) -> None:
        async with self._engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    async def register(
        self,
        name: str,
        version: int,
        schema: dict[str, str],
        owner: str,
        tags: list[str] | None = None,
        description: str = "",
    ) -> FeatureSetRecord:
        async with self._session() as session:
            record = FeatureSetRecord(
                name=name,
                version=version,
                schema=schema,
                owner=owner,
                tags=tags or [],
                description=description,
            )
            session.add(record)
            await session.commit()
            logger.info("feature_registered", name=name, version=version)
            return record

    async def get(self, name: str, version: int | None = None) -> FeatureSetRecord | None:
        async with self._session() as session:
            if version is not None:
                result = await session.get(FeatureSetRecord, (name, version))
                return result
            # Latest version
            stmt = (
                select(FeatureSetRecord)
                .where(FeatureSetRecord.name == name)
                .order_by(FeatureSetRecord.version.desc())
                .limit(1)
            )
            result = await session.execute(stmt)
            return result.scalar_one_or_none()

    async def list_all(self) -> list[FeatureSetRecord]:
        async with self._session() as session:
            result = await session.execute(select(FeatureSetRecord))
            return list(result.scalars().all())
