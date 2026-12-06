"""Tests for validating the PostgreSQL COPY configuration."""

import pytest
from sqlalchemy.engine import make_url

from target_postgres.target import TargetPostgres


@pytest.mark.parametrize(
    "connection_settings",
    [
        {"sqlalchemy_url": "postgresql+psycopg2://example.invalid/test"},
        {
            "dialect+driver": "postgresql+psycopg2",
            "host": "example.invalid",
            "port": 5432,
            "user": "test",
            "password": "test",
            "ssl_enable": False,
            "ssl_client_certificate_enable": False,
        },
    ],
)
def test_copy_rejects_psycopg2_at_configuration_time(connection_settings) -> None:
    """Report an incompatible COPY driver before connecting to PostgreSQL."""
    with pytest.raises(
        ValueError, match="use_copy requires the postgresql\\+psycopg driver"
    ):
        TargetPostgres(config={**connection_settings, "use_copy": True})


@pytest.mark.parametrize(
    ("driver", "use_copy"),
    [("psycopg", True), ("psycopg2", False)],
)
def test_copy_driver_validation_accepts_supported_modes(driver, use_copy) -> None:
    """Accept psycopg 3 for COPY and continue supporting psycopg2 for INSERT."""
    TargetPostgres(
        config={
            "sqlalchemy_url": f"postgresql+{driver}://example.invalid/test",
            "use_copy": use_copy,
        },
    )


def test_copy_uses_the_sqlalchemy_url_over_the_legacy_driver() -> None:
    """Check the effective URL when both driver settings are supplied."""
    TargetPostgres(
        config={
            "sqlalchemy_url": "postgresql+psycopg://example.invalid/test",
            "dialect+driver": "postgresql+psycopg2",
            "use_copy": True,
        },
    )


def test_copy_uses_sqlalchemy_default_driver_for_an_unqualified_url() -> None:
    """Follow the installed SQLAlchemy version's default PostgreSQL DBAPI."""
    url = "postgresql://example.invalid/test"
    config = {"sqlalchemy_url": url, "use_copy": True}
    if make_url(url).get_driver_name() == "psycopg":
        TargetPostgres(config=config)
    else:
        with pytest.raises(ValueError, match="use_copy requires"):
            TargetPostgres(config=config)
