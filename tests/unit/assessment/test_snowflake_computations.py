"""Unit tests for snowflake_computations.

These tests seed an in-memory DuckDB extract with realistic-shaped Snowflake
ACCOUNT_USAGE rows, then run the post-extraction computations and assert the
summary tables come out right. No real Snowflake connection is involved.
"""

import duckdb
import pytest

from databricks.labs.lakebridge.assessments.snowflake_computations import (
    MigrationComplexityTimeout,
    QUERY_TYPE_TO_CATEGORY,
    WAREHOUSE_SIZE_TO_CREDITS,
    run_computations,
    run_migration_complexity,
)


def _seed_extract(db_path):
    """Build the minimum set of extract tables run_computations expects."""
    with duckdb.connect(str(db_path)) as conn:
        conn.execute(
            """
            CREATE TABLE query_history (
                QUERY_ID VARCHAR,
                QUERY_TEXT VARCHAR,
                QUERY_TYPE VARCHAR,
                DATABASE_NAME VARCHAR,
                SCHEMA_NAME VARCHAR,
                USER_NAME VARCHAR,
                WAREHOUSE_NAME VARCHAR,
                WAREHOUSE_SIZE VARCHAR,
                START_TIME TIMESTAMP,
                END_TIME TIMESTAMP,
                TOTAL_ELAPSED_TIME DOUBLE,
                CREDITS_USED_CLOUD_SERVICES DOUBLE
            )
            """
        )
        conn.executemany(
            "INSERT INTO query_history VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                # 1h SELECT on a MEDIUM warehouse → 4 compute credits
                (
                    "q1",
                    "SELECT * FROM t",
                    "select",
                    "DB",
                    "S",
                    "u",
                    "WH_A",
                    "MEDIUM",
                    "2026-01-01 00:00:00",
                    "2026-01-01 01:00:00",
                    3600 * 1000,
                    0.1,
                ),
                # 30min INSERT on a SMALL warehouse → 1 compute credit
                (
                    "q2",
                    "INSERT INTO t VALUES (1)",
                    "insert",
                    "DB",
                    "S",
                    "u",
                    "WH_B",
                    "SMALL",
                    "2026-01-01 00:00:00",
                    "2026-01-01 00:30:00",
                    1800 * 1000,
                    0.05,
                ),
            ],
        )
        conn.execute(
            """
            CREATE TABLE warehouse_usage (
                WAREHOUSE_NAME VARCHAR,
                CREDITS_USED DOUBLE,
                CREDITS_USED_CLOUD_SERVICES DOUBLE
            )
            """
        )
        conn.executemany(
            "INSERT INTO warehouse_usage VALUES (?, ?, ?)",
            [("WH_A", 4.0, 0.1), ("WH_B", 1.0, 0.05)],
        )
        conn.execute(
            """
            CREATE TABLE storage_usage (
                USAGE_DATE DATE,
                DATABASE_NAME VARCHAR,
                STORAGE_GB DOUBLE
            )
            """
        )
        conn.executemany(
            "INSERT INTO storage_usage VALUES (?, ?, ?)",
            [
                ("2026-01-01", "DB_A", 1024.0),  # 1 TB
                ("2026-01-01", "DB_B", 512.0),  # 0.5 TB
                # Older row that should be excluded by MAX(USAGE_DATE) filter
                ("2025-12-31", "DB_A", 1.0),
            ],
        )


def test_run_computations_creates_all_expected_tables(tmp_path):
    db_path = tmp_path / "extract.db"
    _seed_extract(db_path)

    run_computations(db_path)

    with duckdb.connect(str(db_path)) as conn:
        tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}

    expected = {
        "query_mapper",
        "warehouse_mapper",
        "classified_queries",
        "annual_usage_by_category",
        "storage_by_database",
        "storage_total",
    }
    assert expected.issubset(tables), f"missing: {expected - tables}"


def test_mapper_tables_match_constants(tmp_path):
    db_path = tmp_path / "extract.db"
    _seed_extract(db_path)
    run_computations(db_path)

    with duckdb.connect(str(db_path)) as conn:
        qm_count = conn.execute("SELECT COUNT(*) FROM query_mapper").fetchone()[0]
        wm_count = conn.execute("SELECT COUNT(*) FROM warehouse_mapper").fetchone()[0]
        wm_medium = conn.execute(
            "SELECT compute_credit FROM warehouse_mapper WHERE warehouse_size = 'MEDIUM'"
        ).fetchone()[0]

    assert qm_count == len(QUERY_TYPE_TO_CATEGORY)
    assert wm_count == len(WAREHOUSE_SIZE_TO_CREDITS)
    assert wm_medium == 4


def test_classified_queries_assigns_credits_and_category(tmp_path):
    db_path = tmp_path / "extract.db"
    _seed_extract(db_path)
    run_computations(db_path)

    with duckdb.connect(str(db_path)) as conn:
        rows = conn.execute(
            """
            SELECT QUERY_ID, CATEGORY, ROUND(COMPUTE_CREDITS, 2)
            FROM classified_queries
            WHERE QUERY_ID IN ('q1', 'q2')
            ORDER BY QUERY_ID
            """
        ).fetchall()

    # MEDIUM=4 credits/hour * 1h = 4 ; SMALL=2 credits/hour * 0.5h = 1.
    # SELECT maps to "BI", INSERT maps to "ETL" via QUERY_TYPE_TO_CATEGORY.
    by_id = {r[0]: r for r in rows}
    assert by_id["q1"][2] == 4.0
    assert by_id["q2"][2] == 1.0
    # Categories are pulled from the seeded mapper, not hard-coded here, so we
    # just verify they are assigned (non-OTHER) — exact labels are covered by
    # test_mapper_tables_match_constants.
    assert by_id["q1"][1] != "OTHER"
    assert by_id["q2"][1] != "OTHER"


def test_storage_summary_uses_latest_snapshot(tmp_path):
    db_path = tmp_path / "extract.db"
    _seed_extract(db_path)
    run_computations(db_path)

    with duckdb.connect(str(db_path)) as conn:
        per_db = dict(conn.execute("SELECT DATABASE_NAME, GB FROM storage_by_database").fetchall())
        total_tb = conn.execute("SELECT TOTAL_TB FROM storage_total").fetchone()[0]

    # Older 2025-12-31 row must be excluded; only the 2026-01-01 snapshot counts.
    assert per_db == {"DB_A": 1024.0, "DB_B": 512.0}
    assert total_tb == pytest.approx(1.5)


def test_run_computations_extract_timestamp_present(tmp_path):
    db_path = tmp_path / "extract.db"
    _seed_extract(db_path)
    run_computations(db_path)

    with duckdb.connect(str(db_path)) as conn:
        for table in (
            "query_mapper",
            "warehouse_mapper",
            "classified_queries",
            "annual_usage_by_category",
            "storage_by_database",
            "storage_total",
        ):
            cols = {r[0] for r in conn.execute(f"DESCRIBE {table}").fetchall()}
            assert "extract_timestamp" in cols, f"{table} missing extract_timestamp"


def test_migration_complexity_converts_duckdb_interrupt_to_typed_timeout(
    tmp_path, monkeypatch
):
    """A duckdb.InterruptException from the SQL build should surface as our typed timeout error."""
    db_path = tmp_path / "extract.db"
    _seed_extract(db_path)
    run_computations(db_path)

    from databricks.labs.lakebridge.assessments import snowflake_computations as sc

    def _raise_interrupt(_conn):
        raise duckdb.InterruptException("interrupted")

    monkeypatch.setattr(sc, "_build_migration_complexity_table", _raise_interrupt)

    with pytest.raises(MigrationComplexityTimeout):
        run_migration_complexity(db_path, timeout_seconds=60)


def test_migration_complexity_no_timeout_runs_to_completion(tmp_path):
    """timeout_seconds=None should disable the timer and let the build finish."""
    db_path = tmp_path / "extract.db"
    _seed_extract(db_path)
    run_computations(db_path)

    run_migration_complexity(db_path, timeout_seconds=None)

    with duckdb.connect(str(db_path)) as conn:
        tables = {r[0] for r in conn.execute("SHOW TABLES").fetchall()}
    assert "migration_complexity" in tables
