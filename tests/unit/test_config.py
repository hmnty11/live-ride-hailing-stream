import pytest
from pydantic import SecretStr, ValidationError

from live_ride_hailing_stream.config import Settings, get_settings


@pytest.fixture(autouse=True)
def mock_env(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    monkeypatch.setenv("KAFKA_TOPIC", "hailing1")
    monkeypatch.setenv("KAFKA_DLQ_TOPIC", "hailing_dlq")
    monkeypatch.setenv("POSTGRES_HOST", "127.0.0.1")
    monkeypatch.setenv("POSTGRES_HOST_PORT", "5433")
    monkeypatch.setenv("POSTGRES_DB", "hailing")
    monkeypatch.setenv("POSTGRES_PASSWORD", "Testing1234445")
    monkeypatch.setenv("POSTGRES_USER", "hmnty")
    monkeypatch.delenv("LOG_LEVEL", raising=False)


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
    assert "**********" in str(settings.POSTGRES_PASSWORD)


def test_postgres_password_missing_in_env(mock_missing_env_postgres_password):
    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None)

    assert any(
        err["loc"] == ("POSTGRES_PASSWORD",) and err["type"] == "missing"
        for err in exc_info.value.errors()
    )


def test_credentials_types_and_credentials_valid(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LOG_LEVEL", " ")
    settings = Settings(_env_file=None)
    assert isinstance(settings.POSTGRES_HOST_PORT, int)
    assert isinstance(settings.POSTGRES_PASSWORD, SecretStr)

    assert settings.LOG_LEVEL == "INFO"
    assert settings.POSTGRES_HOST_PORT == 5433


@pytest.mark.parametrize("raw_level", ["", " ", "   "])
def test_log_level_blank_env_defaults_to_info(
    monkeypatch: pytest.MonkeyPatch, raw_level: str
) -> None:
    monkeypatch.setenv("LOG_LEVEL", raw_level)
    settings = get_settings()
    assert settings.LOG_LEVEL == "INFO"


def test_log_level_none_defaults_to_info() -> None:
    settings = Settings(_env_file=None, LOG_LEVEL=None)  # type: ignore[arg-type]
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

    assert any(
        err["loc"] == ("LOG_LEVEL",) and err["type"] == "literal_error"
        for err in exc_info.value.errors()
    )


def test_ignore_docker_variable(monkeypatch):
    monkeypatch.setenv("KAFKA_CLUSTER_ID", "12627381318298")
    monkeypatch.setenv("KAFKA_HOST_PORT", "9092")
    settings = Settings(_env_file=None)

    assert not hasattr(settings, "KAFKA_CLUSTER_ID")
    assert not hasattr(settings, "KAFKA_HOST_PORT")
    assert "KAFKA_CLUSTER_ID" not in settings.model_dump()
    assert "KAFKA_HOST_PORT" not in settings.model_dump()
    assert settings.model_extra is None


@pytest.mark.parametrize(
    "port,expected",
    [("0", "greater_than_equal"), ("65536", "less_than_equal"), ("abc", "int_parsing")],
)
def test_not_valid_port(port, expected, monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST_PORT", port)
    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None)

    assert any(
        err["loc"] == ("POSTGRES_HOST_PORT",) and err["type"] == expected
        for err in exc_info.value.errors()
    )
