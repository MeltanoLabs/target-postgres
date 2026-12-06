"""Tests for connection reuse during version activation."""

from unittest.mock import Mock

from sqlalchemy import create_engine, text
from sqlalchemy.pool import QueuePool

from target_postgres.sinks import PostgresSink


def test_activate_version_reuses_the_open_connection() -> None:
    """Reflect the table while the only pool connection is checked out."""
    engine = create_engine(
        "sqlite://",
        poolclass=QueuePool,
        pool_size=1,
        max_overflow=0,
        pool_timeout=0,
    )
    try:
        with engine.begin() as connection:
            connection.execute(text("CREATE TABLE records (version INTEGER)"))
            connection.execute(text("INSERT INTO records VALUES (1), (2)"))
        sink = Mock(
            config={"activate_version": True, "hard_delete": True},
            table_name="records",
            schema_name=None,
            version_column_name="version",
            _pending_batch=None,
        )
        sink.connector._connect.side_effect = engine.connect

        PostgresSink.activate_version(sink, 2)

        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT version FROM records")
            ).scalars().all() == [2]
    finally:
        engine.dispose()
