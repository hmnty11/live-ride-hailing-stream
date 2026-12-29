from collections.abc import Iterator
from pathlib import Path

import pytest
from pydantic import SecretStr, ValidationError

from live_ride_hailing_stream.config import Settings, get_settings


@pytest.fixture(autouse=True)
def mock_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    monkeypatch.setenv("KAFKA_TOPIC", "hailing1")
    monkeypatch.setenv("KAFKA_DLQ_TOPIC", "hailing_dlq")
    monkeypatch.setenv("POSTGRES_HOST", "127.0.0.1")
    monkeypatch.setenv("POSTGRES_HOST_PORT", "5433")
    monkeypatch.setenv("POSTGRES_DB", "hailing")
    monkeypatch.setenv("POSTGRES_PASSWORD", "Testing1234445")
    monkeypatch.setenv("POSTGRES_USER", "hmnty")
    monkeypatch.delenv("LOG_LEVEL", raising=False)


@pytest.fixture(autouse=True)
def clear_settings_cache() -> Iterator[None]:
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def test_credentials_not_in_log() -> None:
    settings = Settings(_env_file=None)

    assert settings.POSTGRES_PASSWORD.get_secret_value() == "Testing1234445"
    assert "Testing1234445" not in str(settings)
    assert "Testing1234445" not in repr(settings)
    assert "Testing1234445" not in str(settings.POSTGRES_PASSWORD)
    assert "**********" in str(settings.POSTGRES_PASSWORD)


def test_get_settings_caches_instance_until_cleared(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = get_settings()
    second = get_settings()
    assert first is second

    monkeypatch.setenv("KAFKA_TOPIC", "updated_topic")
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")

    cached = get_settings()
    assert cached is first
    assert cached.KAFKA_TOPIC == "hailing1"
    assert cached.LOG_LEVEL == "INFO"

    get_settings.cache_clear()

    refreshed = get_settings()
    assert refreshed is not first
    assert refreshed.KAFKA_TOPIC == "updated_topic"
    assert refreshed.LOG_LEVEL == "DEBUG"


@pytest.mark.parametrize(
    "field",
    [
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_TOPIC",
        "KAFKA_DLQ_TOPIC",
        "POSTGRES_HOST_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
    ],
)
def test_required_field_missing_raises(
    monkeypatch: pytest.MonkeyPatch, field: str
) -> None:
    monkeypatch.delenv(field, raising=False)

    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None)

    assert any(
        err["loc"] == (field,) and err["type"] == "missing"
        for err in exc_info.value.errors()
    )


def test_optional_fields_use_defaults_when_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("POSTGRES_HOST", raising=False)
    monkeypatch.delenv("LOG_LEVEL", raising=False)

    settings = Settings(_env_file=None)

    assert settings.POSTGRES_HOST == "127.0.0.1"
    assert settings.LOG_LEVEL == "INFO"


def test_credentials_types_and_credentials_valid(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LOG_LEVEL", " ")
    settings = Settings(_env_file=None)
    assert isinstance(settings.POSTGRES_HOST_PORT, int)
    assert isinstance(settings.POSTGRES_PASSWORD, SecretStr)

    assert settings.LOG_LEVEL == "INFO"
    assert settings.POSTGRES_HOST_PORT == 5433


def test_string_fields_strip_surrounding_whitespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("KAFKA_TOPIC", "  hailing1  ")
    monkeypatch.setenv("POSTGRES_USER", "  hmnty  ")

    settings = Settings(_env_file=None)

    assert settings.KAFKA_TOPIC == "hailing1"
    assert settings.POSTGRES_USER == "hmnty"


@pytest.mark.parametrize("raw_level", ["", " ", "   "])
def test_log_level_blank_env_defaults_to_info(
    monkeypatch: pytest.MonkeyPatch, raw_level: str
) -> None:
    monkeypatch.setenv("LOG_LEVEL", raw_level)
    settings = Settings(_env_file=None)
    assert settings.LOG_LEVEL == "INFO"


def test_log_level_none_defaults_to_info() -> None:
    settings = Settings(_env_file=None, LOG_LEVEL=None)  # type: ignore[arg-type]
    assert settings.LOG_LEVEL == "INFO"


@pytest.mark.parametrize(
    ("raw_level", "expected_level"),
    [
        ("info", "INFO"),
        ("DEBUG", "DEBUG"),
        ("warning", "WARNING"),
        ("Error", "ERROR"),
        ("  critical  ", "CRITICAL"),
    ],
)
def test_log_level_accepts_all_valid_levels(
    monkeypatch: pytest.MonkeyPatch, raw_level: str, expected_level: str
) -> None:
    monkeypatch.setenv("LOG_LEVEL", raw_level)
    settings = Settings(_env_file=None)
    assert expected_level == settings.LOG_LEVEL


def test_log_level_normalizes_case_and_whitespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LOG_LEVEL", " debug ")
    settings = Settings(_env_file=None)
    assert settings.LOG_LEVEL == "DEBUG"


def test_log_level_invalid_value_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LOG_LEVEL", "INVALID")
    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None)

    assert any(
        err["loc"] == ("LOG_LEVEL",) and err["type"] == "literal_error"
        for err in exc_info.value.errors()
    )


def test_log_level_non_string_raises() -> None:
    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None, LOG_LEVEL=123)  # type: ignore[arg-type]

    assert any(
        err["loc"] == ("LOG_LEVEL",) and err["type"] == "literal_error"
        for err in exc_info.value.errors()
    )


def test_validation_error_hides_raw_input(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LOG_LEVEL", "SECRET_INVALID_LEVEL_999")
    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None)

    assert "SECRET_INVALID_LEVEL_999" not in str(exc_info.value)


def test_ignore_docker_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_CLUSTER_ID", "12627381318298")
    monkeypatch.setenv("KAFKA_HOST_PORT", "9092")
    settings = Settings(_env_file=None)

    assert not hasattr(settings, "KAFKA_CLUSTER_ID")
    assert not hasattr(settings, "KAFKA_HOST_PORT")
    assert "KAFKA_CLUSTER_ID" not in settings.model_dump()
    assert "KAFKA_HOST_PORT" not in settings.model_dump()
    assert settings.model_extra is None


@pytest.mark.parametrize(
    ("port", "expected_port"),
    [("1", 1), ("65535", 65535)],
)
def test_valid_port_boundaries(
    monkeypatch: pytest.MonkeyPatch, port: str, expected_port: int
) -> None:
    monkeypatch.setenv("POSTGRES_HOST_PORT", port)
    settings = Settings(_env_file=None)
    assert expected_port == settings.POSTGRES_HOST_PORT


@pytest.mark.parametrize(
    ("port", "expected"),
    [
        ("-1", "greater_than_equal"),
        ("0", "greater_than_equal"),
        ("65536", "less_than_equal"),
        ("abc", "int_parsing"),
    ],
)
def test_not_valid_port(
    port: str, expected: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("POSTGRES_HOST_PORT", port)
    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None)

    assert any(
        err["loc"] == ("POSTGRES_HOST_PORT",) and err["type"] == expected
        for err in exc_info.value.errors()
    )


@pytest.mark.parametrize("raw_value", ["", "   "])
@pytest.mark.parametrize(
    ("loc", "expected_type"),
    [
        ("KAFKA_BOOTSTRAP_SERVERS", "string_too_short"),
        ("KAFKA_TOPIC", "string_too_short"),
        ("KAFKA_DLQ_TOPIC", "string_too_short"),
        ("POSTGRES_HOST", "string_too_short"),
        ("POSTGRES_DB", "string_too_short"),
        ("POSTGRES_USER", "string_too_short"),
        ("POSTGRES_PASSWORD", "too_short"),
    ],
)
def test_empty_string_triggers_error_loglevel_excluded(
    monkeypatch: pytest.MonkeyPatch,
    loc: str,
    expected_type: str,
    raw_value: str,
) -> None:
    monkeypatch.setenv(loc, raw_value)

    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None)

    assert any(
        err["loc"] == (loc,) and err["type"] == expected_type
        for err in exc_info.value.errors()
    )


def test_env_file_loading_and_os_env_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for var in (
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_TOPIC",
        "KAFKA_DLQ_TOPIC",
        "POSTGRES_HOST",
        "POSTGRES_HOST_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "LOG_LEVEL",
    ):
        monkeypatch.delenv(var, raising=False)

    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092",
                "KAFKA_TOPIC=from_dotenv",
                "KAFKA_DLQ_TOPIC=hailing_dlq",
                "POSTGRES_HOST=127.0.0.1",
                "POSTGRES_HOST_PORT=5432",
                "POSTGRES_DB=hailing",
                "POSTGRES_USER=hmnty",
                "POSTGRES_PASSWORD=dotenv_secret",
                "LOG_LEVEL=warning",
            ]
        ),
        encoding="utf-8",
    )

    loaded = Settings(_env_file=env_file)
    assert loaded.KAFKA_TOPIC == "from_dotenv"
    assert loaded.LOG_LEVEL == "WARNING"

    monkeypatch.setenv("KAFKA_TOPIC", "from_os_env")
    overridden = Settings(_env_file=env_file)
    assert overridden.KAFKA_TOPIC == "from_os_env"
    assert overridden.LOG_LEVEL == "WARNING"


@pytest.mark.parametrize(
    ("var", "value"),
    [
        ("POSTGRES_HOST", "12324.213"),
        ("POSTGRES_HOST_PORT", 1244),
        ("POSTGRES_DB", "agusan_live"),
        ("POSTGRES_USER", "susi"),
        ("POSTGRES_PASSWORD", SecretStr("new_secret")),
        ("KAFKA_BOOTSTRAP_SERVERS", "125.12.1.1:1912"),
        ("KAFKA_TOPIC", "agusan"),
        ("KAFKA_DLQ_TOPIC", "agusan_dlq"),
        ("LOG_LEVEL", "DEBUG"),
    ],
)
def test_immutability(var: str, value: object) -> None:
    settings = Settings(_env_file=None)
    with pytest.raises(ValidationError) as exc_info:
        setattr(settings, var, value)

    assert any(
        err["loc"] == (var,) and err["type"] == "frozen_instance"
        for err in exc_info.value.errors()
    )
