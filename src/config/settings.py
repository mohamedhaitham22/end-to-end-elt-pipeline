from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


ROOT_DIR = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    # ==========================================================
    # Logging
    # ==========================================================
    LOG_LEVEL: str
    LOG_FILE_PATH: str

    # ==========================================================
    # PostgreSQL
    # ==========================================================
    POSTGRES_HOST: str
    POSTGRES_PORT: int
    POSTGRES_DB: str
    POSTGRES_USER: str
    POSTGRES_PASSWORD: str

    # SQLAlchemy connection URL for the source PostgreSQL database.
    # Preferred over constructing the URL manually from individual fields.
    # Example: postgresql+psycopg2://user:password@host:5432/dbname
    DATABASE_URL: str

    # ==========================================================
    # Snowflake
    # ==========================================================
    SNOWFLAKE_ACCOUNT: str
    SNOWFLAKE_USER: str
    SNOWFLAKE_PASSWORD: str
    SNOWFLAKE_WAREHOUSE: str
    SNOWFLAKE_DATABASE: str
    SNOWFLAKE_SCHEMA: str
    SNOWFLAKE_ROLE: str

    model_config = SettingsConfigDict(
        env_file=ROOT_DIR / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()