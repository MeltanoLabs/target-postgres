"""Tests for sanitizing text in PostgreSQL records."""

from target_postgres.sinks import PostgresSink


def test_sanitize_null_characters_in_nested_values() -> None:
    """Remove NULs from values nested in dictionaries and lists."""
    sink = PostgresSink.__new__(PostgresSink)
    value = {
        "object": {"items": [{"name": "A\0B"}, ["C\0D", None]]},
        "list": [["E\0F"], {"name": "G\0H"}],
        "unchanged": [42, True, "\\u0000"],
    }

    assert sink.sanitize_null_text_characters(value) == {
        "object": {"items": [{"name": "A\ufffdB"}, ["C\ufffdD", None]]},
        "list": [["E\ufffdF"], {"name": "G\ufffdH"}],
        "unchanged": [42, True, "\\u0000"],
    }
