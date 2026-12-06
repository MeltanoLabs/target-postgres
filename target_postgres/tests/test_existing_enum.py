"""Regression coverage for copies of PostgreSQL tables with existing enums."""

from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import ARRAY, ENUM

from target_postgres.connector import PostgresConnector


@pytest.mark.parametrize("dimensions", [0, 1, 2])
def test_copy_table_reuses_existing_enum(dimensions: int) -> None:
    """Create the staging table without creating or dropping the destination enum."""
    statements: list[str] = []

    def capture(statement: sa.Executable, *_args: object, **_kwargs: object) -> None:
        statements.append(str(statement.compile(dialect=connection.dialect)))

    connection = sa.create_mock_engine("postgresql+psycopg://", capture)
    enum = ENUM("ONE", "TWO", name="companycategory", schema="public")
    column_type = ARRAY(enum, dimensions=dimensions) if dimensions else enum
    destination = sa.Table(
        "destination",
        sa.MetaData(),
        sa.Column("category", column_type, nullable=False),
    )
    connector = Mock(spec=PostgresConnector)
    connector.parse_full_table_name.return_value = (None, None, "staging")
    connector.table_exists.return_value = False

    staging = PostgresConnector.copy_table_structure(
        connector,
        "staging",
        destination,
        connection,
        as_temp_table=True,
    )
    staging.drop(bind=connection)

    assert [sql.strip().splitlines()[0] for sql in statements] == [
        "CREATE TEMPORARY TABLE staging (",
        "DROP TABLE staging",
    ]
    expected_type = "public.companycategory" + "[]" * dimensions
    assert f"category {expected_type} NOT NULL" in statements[0]
    assert enum.create_type is True
