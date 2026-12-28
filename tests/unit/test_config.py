import pytest
from pydantic import SecretStr, ValidationError

from live_ride_hailing_stream.config import Settings, get_settings


@pytest.fixture(autouse=True)
def mock_env(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "127.123.12")
    monkeypatch.setenv("KAFKA_TOPIC", "hailing1")
    monkeypatch.setenv("KAFKA_DLQ_TOPIC", "hailing_dlq")
    monkeypatch.setenv("POSTGRES_HOST", "127.0.0.1:9092")
    monkeypatch.setenv("POSTGRES_HOST_PORT", "1239")
    monkeypatch.setenv("POSTGRES_DB", "hailing")
    monkeypatch.setenv("POSTGRES_PASSWORD", "Testing1234445")
    monkeypatch.setenv("POSTGRES_USER", "hmnty")


@pytest.fixture
def mock_missing_env_postgres_password(monkeypatch):
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)


@pytest.fixture(autouse=True)
def clear_settings_cache():
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def test_credentials_not_in_log():
    settings = get_settings()

    assert settings.POSTGRES_PASSWORD.get_secret_value() == "Testing1234445"
    assert "Testing1234445" not in str(settings)
    assert "Testing1234445" not in repr(settings)
    assert "Testing1234445" not in str(settings.POSTGRES_PASSWORD)


def test_postgres_password_missing_in_env(mock_missing_env_postgres_password):
    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None)

    assert any(
        err["loc"] == ("POSTGRES_PASSWORD",) and err["type"] == "missing"
        for err in exc_info.value.errors()
    )


def test_credentials_types_and_credentials_valid(monkeypatch):
    monkeypatch.setenv("LOG_LEVEL", " ")
    settings = get_settings()
    assert isinstance(settings.POSTGRES_HOST_PORT, int)
    assert isinstance(settings.POSTGRES_PASSWORD, SecretStr)

    assert settings.LOG_LEVEL == "INFO"
    assert isinstance(settings.LOG_LEVEL, str)


@pytest.mark.parametrize("raw_level", ["", " ", "   "])
def test_log_level_blank_env_defaults_to_info(
    monkeypatch: pytest.MonkeyPatch, raw_level: str
) -> None:
    monkeypatch.setenv("LOG_LEVEL", raw_level)
    settings = get_settings()
    assert settings.LOG_LEVEL == "INFO"


def test_log_level_none_defaults_to_info() -> None:
    settings = Settings(LOG_LEVEL=None)  # type: ignore[arg-type]
    assert settings.LOG_LEVEL == "INFO"


def test_log_level_normalizes_case_and_whitespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LOG_LEVEL", " debug ")
    settings = get_settings()
    assert settings.LOG_LEVEL == "DEBUG"


def test_log_level_invalid_value_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LOG_LEVEL", "INVALID")
    with pytest.raises(ValidationError) as exc_info:
        get_settings()

    assert any(err["loc"] == ("LOG_LEVEL",) for err in exc_info.value.errors())
