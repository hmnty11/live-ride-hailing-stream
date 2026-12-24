from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore",
        frozen=True,
        env_file_encoding="utf-8",
        hide_input_in_errors=True,
    )

    # kafka
    KAFKA_BOOTSTRAP_SERVERS: str = Field(min_length=1)
    KAFKA_TOPIC: str = Field(min_length=1)
    KAFKA_DLQ_TOPIC: str = Field(min_length=1)

    # postgres
    POSTGRES_HOST: str = Field(min_length=1)
    POSTGRES_HOST_PORT: int = Field(ge=1, le=65535)
    POSTGRES_DB: str = Field(min_length=1)
    POSTGRES_USER: str = Field(min_length=1)
    POSTGRES_PASSWORD: SecretStr = Field(min_length=1)

    # ---------
    LOG_LEVEL: Literal["INFO", "DEBUG", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO"
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
