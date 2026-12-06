"""Regression coverage for copies of PostgreSQL tables with existing enums."""

from unittest.mock import Mock

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import ENUM

from target_postgres.connector import PostgresConnector


def test_copy_table_reuses_existing_enum() -> None:
    """Create the staging table without creating or dropping the destination enum."""
    statements: list[str] = []

    def capture(statement: sa.Executable, *_args: object, **_kwargs: object) -> None:
        statements.append(str(statement.compile(dialect=connection.dialect)))

    connection = sa.create_mock_engine("postgresql+psycopg://", capture)
    enum = ENUM("ONE", "TWO", name="companycategory", schema="public")
    destination = sa.Table(
        "destination",
        sa.MetaData(),
        sa.Column("category", enum),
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
    assert "public.companycategory" in statements[0]
    assert enum.create_type is True
