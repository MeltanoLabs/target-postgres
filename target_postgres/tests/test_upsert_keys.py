"""Tests for choosing which records to stage for upsert."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from target_postgres.sinks import PostgresSink


@pytest.mark.parametrize("use_copy", [False, True])
def test_upsert_deduplicates_by_sanitized_primary_key(*, use_copy: bool) -> None:
    """Keep the latest row per key that PostgreSQL will actually receive."""
    sink = Mock(append_only=False, config={"use_copy": use_copy})
    sink.connector.sanitize_null_text_characters = True
    sink.sanitize_null_text_characters.side_effect = PostgresSink.__new__(
        PostgresSink
    ).sanitize_null_text_characters
    columns = [SimpleNamespace(name="id"), SimpleNamespace(name="value")]
    sink.column_representation.return_value = columns
    table = Mock()
    connection = Mock()

    PostgresSink.bulk_insert_records(
        sink,
        table,
        {},
        [{"id": "A\0B", "value": "old"}, {"id": "A\ufffdB", "value": "new"}],
        ["id"],
        connection,
    )

    expected = [{"id": "A\ufffdB", "value": "new"}]
    if use_copy:
        sink._do_copy.assert_called_once_with(
            connection, sink.generate_copy_statement.return_value, columns, expected
        )
    else:
        connection.execute.assert_called_once_with(
            sink.generate_insert_statement.return_value, expected
        )
