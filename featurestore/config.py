from pydantic_settings import BaseSettings, SettingsConfigDict
from functools import lru_cache


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", case_sensitive=False)

    minio_endpoint: str = "http://localhost:9000"
    minio_access_key: str = "minioadmin"
    minio_secret_key: str = "minioadmin"
    minio_bucket: str = "feature-store"

    redis_url: str = "redis://localhost:6379"
    database_url: str = "postgresql+asyncpg://fs:fs_secret@localhost/featurestore"
    kafka_bootstrap_servers: str = "localhost:9092"
    iceberg_warehouse: str = "s3://feature-store/warehouse"

    log_level: str = "INFO"
    app_env: str = "development"


@lru_cache
def get_settings() -> Settings:
    return Settings()
