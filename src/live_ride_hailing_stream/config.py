from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and ``.env``.

    Strips surrounding whitespace from string values, ignores unknown
    environment variables (such as Docker Compose settings), and hides raw
    input values in validation errors.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore",
        frozen=True,
        env_file_encoding="utf-8",
        hide_input_in_errors=True,
        str_strip_whitespace=True,
    )

    # kafka
    KAFKA_BOOTSTRAP_SERVERS: str = Field(min_length=1)
    KAFKA_TOPIC: str = Field(min_length=1)
    KAFKA_DLQ_TOPIC: str = Field(min_length=1)

    # postgres
    POSTGRES_HOST: str = Field(min_length=1, default="127.0.0.1")
    POSTGRES_HOST_PORT: int = Field(ge=1, le=65535)
    POSTGRES_DB: str = Field(min_length=1)
    POSTGRES_USER: str = Field(min_length=1)
    POSTGRES_PASSWORD: SecretStr = Field(min_length=1)

    # ---------
    LOG_LEVEL: Literal["INFO", "DEBUG", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO"
    )

    @field_validator("LOG_LEVEL", mode="before")
    @classmethod
    def default_empty_log_level(cls, value: object) -> object:
        """Normalize empty or missing log levels to the default ``INFO``.

        Parameters
        ----------
        value : object
            Raw ``LOG_LEVEL`` value from environment variables or kwargs.

        Returns
        -------
        object
            ``"INFO"`` when ``value`` is ``None`` or blank, uppercased string
            when non-empty string, or the original value otherwise.
        """
        if value is None:
            return "INFO"
        if isinstance(value, str):
            cleaned = value.strip()
            if not cleaned:
                return "INFO"
            return cleaned.upper()
        return value


@lru_cache
def get_settings() -> Settings:
    """Return a cached ``Settings`` instance.

    Returns
    -------
    Settings
        Singleton validated configuration loaded from the environment.
    """
    return Settings()
