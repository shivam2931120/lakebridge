"""
Post-extraction DuckDB computations for Snowflake profiler.

After raw data is extracted from Snowflake ACCOUNT_USAGE into DuckDB,
this module creates computed summary tables used for TCO analysis:
- query_mapper: static mapping of Snowflake query_type -> workload category
- warehouse_mapper: static mapping of warehouse_size -> compute credits/hour
- classified_queries: queries joined with mappers to assign categories and credit costs
- annual_usage_by_category: aggregated usage by workload category
- storage_summary: per-database and total storage in GB/TB
- migration_complexity: per-unique-query classification (native/simple/medium/complex)

Migration complexity is opt-in with a wall-clock timeout because function
extraction over large QUERY_HISTORYs can take hours.
"""

import json
import logging
import threading
from datetime import datetime, timezone
from importlib.resources import files
from pathlib import Path

import duckdb

from databricks.labs.blueprint.tui import Prompts

logger = logging.getLogger(__name__)

DEFAULT_MIGRATION_TIMEOUT_SECONDS = 6 * 60 * 60  # 6 hours


class MigrationComplexityTimeout(TimeoutError):
    """Raised when the migration complexity analysis exceeds its wall-clock budget."""


# Snowflake query type to workload category mapping
# From the original Databricks notebook query_mapper
QUERY_TYPE_TO_CATEGORY = [
    ("alter_account", "SYSTEM"),
    ("alter_api_integration", "Ingress/Egress"),
    ("alter_database", "ETL"),
    ("alter_external_function", "ETL"),
    ("alter_external_table", "Ingress/Egress"),
    ("alter_file_format", "ETL"),
    ("alter_function", "ETL"),
    ("alter_integration", "Ingress/Egress"),
    ("alter_masking_policy", "ETL"),
    ("alter_materialized_view", "ETL"),
    ("alter_network_policy", "SYSTEM"),
    ("alter_notification_integration", "SYSTEM"),
    ("alter_pipe", "Ingress/Egress"),
    ("alter_procedure", "ETL"),
    ("alter_resource_monitor", "SYSTEM"),
    ("alter_role", "SYSTEM"),
    ("alter_row_access_policy", "ETL"),
    ("alter_schema", "ETL"),
    ("alter_security_integration", "SYSTEM"),
    ("alter_sequence", "ETL"),
    ("alter_session", "session"),
    ("alter_share", "Ingress/Egress"),
    ("alter_stage", "Ingress/Egress"),
    ("alter_storage_integration", "Ingress/Egress"),
    ("alter_stream", "ETL"),
    ("alter_table", "ETL"),
    ("alter_column", "ETL"),
    ("alter_tag", "ETL"),
    ("alter_task", "ETL"),
    ("alter_user", "SYSTEM"),
    ("alter_view", "ETL"),
    ("alter_warehouse", "SYSTEM"),
    ("begin", "ETL"),
    ("call", "ETL"),
    ("comment", "SYSTEM"),
    ("commit", "ETL"),
    ("copy", "ETL"),
    ("copy_into", "ETL"),
    ("create_account", "SYSTEM"),
    ("create_api_integration", "Ingress/Egress"),
    ("create_clone", "ETL"),
    ("create_database", "ETL"),
    ("create_external_function", "ETL"),
    ("create_external_table", "Ingress/Egress"),
    ("create_file_format", "ETL"),
    ("create_function", "ETL"),
    ("create_integration", "Ingress/Egress"),
    ("create_managed_account", "SYSTEM"),
    ("create_masking_policy", "ETL"),
    ("create_materialized_view", "ETL"),
    ("create_network_policy", "SYSTEM"),
    ("create_notification_integration", "SYSTEM"),
    ("create_pipe", "Ingress/Egress"),
    ("create_procedure", "ETL"),
    ("create_resource_monitor", "SYSTEM"),
    ("create_role", "SYSTEM"),
    ("create_row_access_policy", "SYSTEM"),
    ("create_schema", "ETL"),
    ("create_security_integration", "SYSTEM"),
    ("create_sequence", "ETL"),
    ("create_share", "Ingress/Egress"),
    ("create_stage", "Ingress/Egress"),
    ("create_storage_integration", "Ingress/Egress"),
    ("create_stream", "ETL"),
    ("create_table", "ETL"),
    ("create_table_as_select", "ETL"),
    ("create_tag", "ETL"),
    ("create_task", "ETL"),
    ("create_user", "SYSTEM"),
    ("create_view", "ETL"),
    ("create_warehouse", "SYSTEM"),
    ("delete", "ETL"),
    ("describe_external_table", "Ingress/Egress"),
    ("describe_file_format", "Ingress/Egress"),
    ("describe_function", "ETL"),
    ("describe_integration", "Ingress/Egress"),
    ("describe_masking_policy", "ETL"),
    ("describe_materialized_view", "ETL"),
    ("describe_network_policy", "SYSTEM"),
    ("describe_pipe", "Ingress/Egress"),
    ("describe_procedure", "ETL"),
    ("describe_result", "ETL"),
    ("describe_row_access_policy", "SYSTEM"),
    ("describe_query", "SYSTEM"),
    ("describe_sequence", "ETL"),
    ("describe_share", "Ingress/Egress"),
    ("describe_stage", "Ingress/Egress"),
    ("describe_stream", "ETL"),
    ("describe_table", "ETL"),
    ("describe_task", "ETL"),
    ("describe_user", "SYSTEM"),
    ("describe_view", "ETL"),
    ("drop_database", "ETL"),
    ("drop_external_table", "Ingress/Egress"),
    ("drop_file_format", "ETL"),
    ("drop_function", "ETL"),
    ("drop_integration", "Ingress/Egress"),
    ("drop_managed_account", "SYSTEM"),
    ("drop_masking_policy", "ETL"),
    ("drop_materialized_view", "ETL"),
    ("drop_network_policy", "SYSTEM"),
    ("drop_pipe", "Ingress/Egress"),
    ("drop_procedure", "ETL"),
    ("drop_resource_monitor", "SYSTEM"),
    ("drop_role", "SYSTEM"),
    ("drop_row_access_policy", "SYSTEM"),
    ("drop_schema", "ETL"),
    ("drop_sequence", "ETL"),
    ("drop_share", "Ingress/Egress"),
    ("drop_stage", "Ingress/Egress"),
    ("drop_stream", "ETL"),
    ("drop_table", "ETL"),
    ("drop_tag", "ETL"),
    ("drop_task", "ETL"),
    ("drop_user", "SYSTEM"),
    ("drop_view", "ETL"),
    ("drop_warehouse", "SYSTEM"),
    ("grant", "SYSTEM"),
    ("get_files", "Ingress/Egress"),
    ("explain", "SYSTEM"),
    ("get", "Egress"),
    ("grant_ownership", "SYSTEM"),
    ("grant_to_role", "SYSTEM"),
    ("insert", "ETL"),
    ("list", "BI"),
    ("merge", "ETL"),
    ("put", "Egress"),
    ("put_files", "Egress"),
    ("remove", "Ingress/Egress"),
    ("revoke_role", "SYSTEM"),
    ("rollback", "ETL"),
    ("select", "BI"),
    ("set", "ETL"),
    ("show_columns", "ETL"),
    ("show_databases", "ETL"),
    ("show_delegated_authorizations", "SYSTEM"),
    ("show_external_functions", "ETL"),
    ("show_external_tables", "Ingress/Egress"),
    ("show_file_formats", "Ingress/Egress"),
    ("show_functions", "ETL"),
    ("show_global_accounts", "SYSTEM"),
    ("show_grants", "SYSTEM"),
    ("show_integrations", "Ingress/Egress"),
    ("show_locks", "SYSTEM"),
    ("show_managed_accounts", "SYSTEM"),
    ("show_masking_policies", "ETL"),
    ("show_materialized_views", "ETL"),
    ("show_network_policies", "SYSTEM"),
    ("show_objects", "SYSTEM"),
    ("show_organization_accounts", "SYSTEM"),
    ("show_parameters", "SYSTEM"),
    ("show_pipes", "Ingress/Egress"),
    ("show_procedures", "ETL"),
    ("show_regions", "SYSTEM"),
    ("show_replications_accounts", "SYSTEM"),
    ("show_replication_databases", "SYSTEM"),
    ("show_resource_monitors", "SYSTEM"),
    ("show_roles", "SYSTEM"),
    ("show_row_access_policies", "SYSTEM"),
    ("show_schemas", "ETL"),
    ("show_sequences", "ETL"),
    ("show_shares", "Ingress/Egress"),
    ("show_stages", "Ingress/Egress"),
    ("show_streams", "ETL"),
    ("show_tables", "ETL"),
    ("show_tags", "ETL"),
    ("show_tasks", "ETL"),
    ("show_transactions", "ETL"),
    ("show_user_functions", "ETL"),
    ("show_users", "SYSTEM"),
    ("show_variables", "ETL"),
    ("show_views", "ETL"),
    ("show_warehouses", "SYSTEM"),
    ("truncate_materialized_view", "ETL"),
    ("truncate_table", "ETL"),
    ("undrop_database", "ETL"),
    ("undrop_schema", "ETL"),
    ("undrop_table", "ETL"),
    ("unload", "Egress"),
    ("unset", "ETL"),
    ("update", "ETL"),
    ("use_database", "session"),
    ("use_role", "session"),
    ("use_schema", "session"),
    ("use_warehouse", "session"),
    ("unknown", "Unknown"),
]

# Snowflake warehouse size to credits per hour mapping
WAREHOUSE_SIZE_TO_CREDITS = [
    ("X-SMALL", 1),
    ("SMALL", 2),
    ("MEDIUM", 4),
    ("LARGE", 8),
    ("X-LARGE", 16),
    ("2X-LARGE", 32),
    ("3X-LARGE", 64),
    ("4X-LARGE", 128),
    ("5X-LARGE", 256),
    ("6X-LARGE", 512),
]


def run_computations(db_path: str | Path) -> None:
    """Run all post-extraction computations on the DuckDB file."""
    db_path = str(db_path)
    logger.info(f"Running post-extraction computations on {db_path}")

    with duckdb.connect(db_path) as conn:
        _create_mapper_tables(conn)
        _create_classified_queries(conn)
        _create_annual_usage_by_category(conn)
        _create_storage_summary(conn)

    logger.info("Post-extraction computations complete.")


def run_post_extraction(
    db_path: str | Path,
    *,
    timeout_seconds: int = DEFAULT_MIGRATION_TIMEOUT_SECONDS,
    prompts: Prompts | None = None,
) -> None:
    """Run all post-extraction work for a Snowflake profiler run.

    Builds the summary tables, then runs the migration complexity analysis
    with a default 6h timeout. On timeout, prompt the user once: if they
    opt in, rerun without a limit; otherwise skip so the rest of the
    extract is still usable.
    """
    db_path = Path(db_path)
    run_computations(db_path)
    try:
        run_migration_complexity(db_path, timeout_seconds=timeout_seconds)
        return
    except MigrationComplexityTimeout:
        hours = timeout_seconds / 3600
        logger.warning(f"Migration complexity analysis hit the {timeout_seconds}s ({hours:.1f}h) timeout.")
    prompts = prompts or Prompts()
    logger.warning(
        "This step classifies every unique query as native/simple/medium/complex "
        "by parsing function calls against Snowflake + Photon function lists. "
        "Large query histories can legitimately take many hours. "
        "Retrying without a timeout lets it run to completion; the rest of the "
        "extract is already saved so you can cancel (Ctrl+C) anytime."
    )
    if not prompts.confirm("Retry migration complexity analysis without a timeout?"):
        logger.warning("Skipped migration complexity analysis; `migration_complexity` table will be missing.")
        return
    run_migration_complexity(db_path, timeout_seconds=None)


def _create_mapper_tables(conn: duckdb.DuckDBPyConnection) -> None:
    """Create the static query_mapper and warehouse_mapper lookup tables."""
    extract_ts = datetime.now(timezone.utc)

    # Query type to category mapper
    conn.execute(
        "CREATE OR REPLACE TABLE query_mapper (query_type VARCHAR, category VARCHAR, extract_timestamp TIMESTAMP)"
    )
    conn.executemany(
        "INSERT INTO query_mapper VALUES (?, ?, ?)",
        [(qt, cat, extract_ts) for qt, cat in QUERY_TYPE_TO_CATEGORY],
    )

    # Warehouse size to credits mapper
    conn.execute(
        "CREATE OR REPLACE TABLE warehouse_mapper "
        "(warehouse_size VARCHAR, compute_credit INTEGER, extract_timestamp TIMESTAMP)"
    )
    conn.executemany(
        "INSERT INTO warehouse_mapper VALUES (?, ?, ?)",
        [(ws, cc, extract_ts) for ws, cc in WAREHOUSE_SIZE_TO_CREDITS],
    )


def _create_classified_queries(conn: duckdb.DuckDBPyConnection) -> None:
    """
    Create the classified_queries table by joining query_history
    with query_mapper and warehouse_mapper.

    Adapted from the original Databricks notebook (Cell 32).
    Assigns a workload category and calculates credit consumption per query.
    """
    extract_ts = datetime.now(timezone.utc)

    # First create intermediate views for warehouse-level aggregates
    conn.execute(
        """
        CREATE OR REPLACE VIEW _classified_usage AS
        SELECT WAREHOUSE_NAME,
               SUM(CAST(TOTAL_ELAPSED_TIME AS DOUBLE) / 1000) AS TOTAL_DURATION_SECONDS
        FROM query_history
        GROUP BY WAREHOUSE_NAME
    """
    )

    conn.execute(
        """
        CREATE OR REPLACE VIEW _classified_warehouse AS
        SELECT WAREHOUSE_NAME,
               SUM(CAST(CREDITS_USED AS DOUBLE)) AS TOTAL_CREDITS,
               SUM(CAST(CREDITS_USED_CLOUD_SERVICES AS DOUBLE)) AS CREDITS_CLOUD
        FROM warehouse_usage
        GROUP BY WAREHOUSE_NAME
    """
    )

    # Now create the classified queries table
    conn.execute(
        f"""
        CREATE OR REPLACE TABLE classified_queries AS
        SELECT
            A.QUERY_ID,
            A.QUERY_TEXT,
            A.QUERY_TYPE,
            A.DATABASE_NAME,
            A.SCHEMA_NAME,
            A.USER_NAME,
            A.WAREHOUSE_NAME,
            A.WAREHOUSE_SIZE,
            A.START_TIME,
            A.END_TIME,
            COALESCE(B.category, 'OTHER') AS CATEGORY,
            CAST(A.TOTAL_ELAPSED_TIME AS DOUBLE) / 1000 AS QUERY_TIME_SECONDS,
            COALESCE(
                CAST(C.compute_credit AS DOUBLE) * CAST(A.TOTAL_ELAPSED_TIME AS DOUBLE) / 3600000,
                0
            ) AS COMPUTE_CREDITS,
            COALESCE(CAST(A.CREDITS_USED_CLOUD_SERVICES AS DOUBLE), 0) AS CLOUD_CREDITS,
            CASE
                WHEN E.TOTAL_DURATION_SECONDS > 0 AND D.TOTAL_CREDITS IS NOT NULL
                THEN (CAST(A.TOTAL_ELAPSED_TIME AS DOUBLE) / 1000 / E.TOTAL_DURATION_SECONDS) * D.TOTAL_CREDITS
                ELSE 0
            END AS TOTAL_CREDITS,
            COALESCE(
                CAST(C.compute_credit AS DOUBLE) * CAST(A.TOTAL_ELAPSED_TIME AS DOUBLE) / 3600000,
                0
            ) + COALESCE(CAST(A.CREDITS_USED_CLOUD_SERVICES AS DOUBLE), 0) AS CALCULATED_TOTAL_CREDITS,
            TIMESTAMP '{extract_ts.isoformat()}' AS extract_timestamp
        FROM query_history A
        LEFT JOIN query_mapper B
            ON LOWER(A.QUERY_TYPE) = B.query_type
        LEFT JOIN warehouse_mapper C
            ON UPPER(A.WAREHOUSE_SIZE) = C.warehouse_size
        LEFT JOIN _classified_warehouse D
            ON A.WAREHOUSE_NAME = D.WAREHOUSE_NAME
        LEFT JOIN _classified_usage E
            ON A.WAREHOUSE_NAME = E.WAREHOUSE_NAME
    """
    )

    _append_background_service_credits(conn, extract_ts)


# Background-service usage tables billed outside query_history. Mirrors the
# UNION ALL blocks in the legacy notebook (Cell 32). Each entry: (extract table,
# CATEGORY label, QUERY_TEXT-style identifier column).
_BACKGROUND_SERVICE_TABLES: list[tuple[str, str, str]] = [
    ("pipe_usage", "SNOWPIPE", "PIPE_NAME"),
    ("automatic_clustering", "AUTOCLUSTERING", "TABLE_NAME"),
    ("materialized_view_refresh", "MATERIALIZED_VIEW", "TABLE_NAME"),
]


def _table_exists(conn: duckdb.DuckDBPyConnection, table: str) -> bool:
    return bool(
        conn.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = 'main' AND table_name = ?",
            [table],
        ).fetchone()
    )


def _append_background_service_credits(conn: duckdb.DuckDBPyConnection, extract_ts: datetime) -> None:
    """Append SNOWPIPE / AUTOCLUSTERING / MATERIALIZED_VIEW rows to classified_queries.

    Each source table is optional in pipeline_config.yml — accounts that don't
    use the feature simply won't have the table, and we skip silently.
    """
    for table_name, category, name_column in _BACKGROUND_SERVICE_TABLES:
        if not _table_exists(conn, table_name):
            continue
        # Schema-aware: only AUTOCLUSTERING and MATERIALIZED_VIEW sources have
        # database/schema columns; PIPE_USAGE_HISTORY does not.
        has_db = name_column == "TABLE_NAME"
        database_expr = "DATABASE_NAME" if has_db else "NULL"
        schema_expr = "SCHEMA_NAME" if has_db else "NULL"
        conn.execute(
            f"""
            INSERT INTO classified_queries
            SELECT
                NULL                                                     AS QUERY_ID,
                {name_column}                                            AS QUERY_TEXT,
                '{category}'                                             AS QUERY_TYPE,
                {database_expr}                                          AS DATABASE_NAME,
                {schema_expr}                                            AS SCHEMA_NAME,
                NULL                                                     AS USER_NAME,
                NULL                                                     AS WAREHOUSE_NAME,
                NULL                                                     AS WAREHOUSE_SIZE,
                START_TIME,
                END_TIME,
                '{category}'                                             AS CATEGORY,
                EPOCH(END_TIME) - EPOCH(START_TIME)                      AS QUERY_TIME_SECONDS,
                COALESCE(CAST(CREDITS_USED AS DOUBLE), 0)                AS COMPUTE_CREDITS,
                0                                                        AS CLOUD_CREDITS,
                COALESCE(CAST(CREDITS_USED AS DOUBLE), 0)                AS TOTAL_CREDITS,
                COALESCE(CAST(CREDITS_USED AS DOUBLE), 0)                AS CALCULATED_TOTAL_CREDITS,
                TIMESTAMP '{extract_ts.isoformat()}'                     AS extract_timestamp
            FROM {table_name}
        """
        )


def _create_annual_usage_by_category(conn: duckdb.DuckDBPyConnection) -> None:
    """
    Create annual_usage_by_category from classified_queries.
    Adapted from the original Databricks notebook (Cell 39).
    """
    extract_ts = datetime.now(timezone.utc)

    conn.execute(
        f"""
        CREATE OR REPLACE TABLE annual_usage_by_category AS
        SELECT
            CATEGORY,
            SUM(COMPUTE_CREDITS) AS COMPUTE_CREDITS,
            SUM(CLOUD_CREDITS) AS CLOUD_CREDITS,
            SUM(CALCULATED_TOTAL_CREDITS) AS CALCULATED_TOTAL_CREDITS,
            SUM(TOTAL_CREDITS) AS TOTAL_CREDITS,
            TIMESTAMP '{extract_ts.isoformat()}' AS extract_timestamp
        FROM classified_queries
        GROUP BY CATEGORY
    """
    )


def _create_storage_summary(conn: duckdb.DuckDBPyConnection) -> None:
    """
    Create storage_summary tables from storage_usage.
    Adapted from the original Databricks notebook (Cells 64 and 66).
    """
    extract_ts = datetime.now(timezone.utc)

    # Per-database storage (Cell 64)
    # storage_usage.sql extracts AVERAGE_DATABASE_BYTES and computes STORAGE_GB
    conn.execute(
        f"""
        CREATE OR REPLACE TABLE storage_by_database AS
        SELECT
            DATABASE_NAME,
            CAST(STORAGE_GB AS DOUBLE) AS GB,
            CAST(STORAGE_GB AS DOUBLE) / 1024 AS TB,
            TIMESTAMP '{extract_ts.isoformat()}' AS extract_timestamp
        FROM storage_usage
        WHERE USAGE_DATE = (SELECT MAX(USAGE_DATE) FROM storage_usage)
        ORDER BY GB DESC
    """
    )

    # Total storage (Cell 66)
    conn.execute(
        f"""
        CREATE OR REPLACE TABLE storage_total AS
        SELECT
            SUM(CAST(STORAGE_GB AS DOUBLE) / 1024) AS TOTAL_TB,
            TIMESTAMP '{extract_ts.isoformat()}' AS extract_timestamp
        FROM storage_usage
        WHERE USAGE_DATE = (SELECT MAX(USAGE_DATE) FROM storage_usage)
    """
    )


def _load_function_list(filename: str) -> list[str]:
    resource = files("databricks.labs.lakebridge.resources.assessments.snowflake.function_lists").joinpath(filename)
    return json.loads(resource.read_text())


def _create_function_lookup_tables(conn: duckdb.DuckDBPyConnection) -> None:
    """Load snowflake / photon / databricks function lists as DuckDB tables.

    The photon list doubles as the Databricks SQL baseline: functions in use that
    aren't Photon-accelerated are flagged as 'unsupported', which produces a
    conservative (over-) estimate of migration complexity. Users who want a
    sharper answer can run `SHOW FUNCTIONS` in a Databricks SQL warehouse and
    replace `databricks_sql_functions.json` in the resources directory.
    """
    snowflake_fns = _load_function_list("snowflake_functions.json")
    photon_fns = _load_function_list("photon_functions.json")
    # For now, databricks_sql baseline == photon list (see docstring above).
    databricks_fns = photon_fns

    for table_name, fns in (
        ("_fn_snowflake", snowflake_fns),
        ("_fn_photon", photon_fns),
        ("_fn_databricks_sql", databricks_fns),
    ):
        conn.execute(f"CREATE OR REPLACE TABLE {table_name} (fn VARCHAR PRIMARY KEY)")
        conn.executemany(f"INSERT INTO {table_name} VALUES (?)", [(f,) for f in sorted(set(fns))])


def run_migration_complexity(
    db_path: str | Path,
    *,
    timeout_seconds: int | None = DEFAULT_MIGRATION_TIMEOUT_SECONDS,
) -> None:
    """Build `migration_complexity` table from `classified_queries`.

    For each unique QUERY_TEXT, extract candidate function calls via regex,
    match them against Snowflake + Photon function lists, flag the ones that
    aren't in the Databricks SQL baseline, and bucket the query into
    native / simple / medium / complex.

    Args:
        db_path: path to the DuckDB profiler extract.
        timeout_seconds: wall-clock budget; on exceed, the DuckDB connection is
            interrupted and `MigrationComplexityTimeout` is raised. Pass None
            to run without any limit.
    """
    db_path = str(db_path)
    timeout_label = "none" if timeout_seconds is None else f"{timeout_seconds}s"
    logger.info(f"Running migration complexity analysis on {db_path} (timeout={timeout_label})")
    conn = duckdb.connect(db_path)
    timer: threading.Timer | None = None
    interrupted = threading.Event()

    def _interrupt() -> None:
        interrupted.set()
        logger.warning("Migration complexity analysis exceeded timeout; interrupting DuckDB query")
        conn.interrupt()

    if timeout_seconds is not None:
        timer = threading.Timer(timeout_seconds, _interrupt)
        timer.daemon = True
        timer.start()

    try:
        _create_function_lookup_tables(conn)
        _build_migration_complexity_table(conn)
    except duckdb.InterruptException as e:
        raise MigrationComplexityTimeout(f"Migration complexity analysis timed out after {timeout_seconds}s") from e
    except Exception as exc:
        # If the timer fired concurrently with another error, prefer the timeout message.
        if interrupted.is_set():
            raise MigrationComplexityTimeout(
                f"Migration complexity analysis timed out after {timeout_seconds}s"
            ) from exc
        raise
    finally:
        if timer is not None:
            timer.cancel()
        conn.close()

    logger.info("Migration complexity analysis complete.")


def _build_migration_complexity_table(conn: duckdb.DuckDBPyConnection) -> None:
    """Build the per-unique-query complexity table. Pure DuckDB SQL.

    Ported from parse_queries_for_functions() in the legacy Databricks
    notebook (lib/function_parser.python).
    """
    extract_ts = datetime.now(timezone.utc)
    # Word-then-open-paren extraction, lowercase for case-insensitive function matching.
    conn.execute(
        f"""
        CREATE OR REPLACE TABLE migration_complexity AS
        WITH unique_queries AS (
            SELECT
                QUERY_TEXT,
                ANY_VALUE(CATEGORY)        AS CATEGORY,
                ANY_VALUE(WAREHOUSE_NAME)  AS WAREHOUSE_NAME,
                COUNT(*)                   AS RUN_COUNTS,
                SUM(QUERY_TIME_SECONDS)    AS QUERY_TIME_SECONDS,
                SUM(TOTAL_CREDITS)         AS TOTAL_CREDITS
            FROM classified_queries
            WHERE QUERY_TEXT IS NOT NULL
            GROUP BY QUERY_TEXT
        ),
        candidates AS (
            SELECT
                *,
                regexp_extract_all(LOWER(QUERY_TEXT), '([a-z_][a-z0-9_]*)\\s*\\(', 1) AS _raw_fns
            FROM unique_queries
        ),
        -- Keep only candidates that match at least one known function list.
        exploded AS (
            SELECT
                c.QUERY_TEXT,
                c.CATEGORY,
                c.WAREHOUSE_NAME,
                c.RUN_COUNTS,
                c.QUERY_TIME_SECONDS,
                c.TOTAL_CREDITS,
                t.fn                        AS fn,
                sf.fn IS NOT NULL           AS fn_sf,
                ph.fn IS NOT NULL           AS fn_ph,
                dbx.fn IS NOT NULL          AS fn_dbx
            FROM candidates c,
                 UNNEST(c._raw_fns) AS t(fn)
                 LEFT JOIN _fn_snowflake      sf  ON sf.fn  = t.fn
                 LEFT JOIN _fn_photon         ph  ON ph.fn  = t.fn
                 LEFT JOIN _fn_databricks_sql dbx ON dbx.fn = t.fn
        ),
        matched AS (
            SELECT
                QUERY_TEXT,
                CATEGORY,
                WAREHOUSE_NAME,
                RUN_COUNTS,
                QUERY_TIME_SECONDS,
                TOTAL_CREDITS,
                array_agg(DISTINCT fn) FILTER (WHERE fn_sf OR fn_ph)                  AS FUNCTIONS,
                array_agg(DISTINCT fn) FILTER (WHERE (fn_sf OR fn_ph) AND NOT fn_dbx) AS UNSUPPORTED_FUNCTIONS,
                array_agg(DISTINCT fn) FILTER (WHERE fn_ph)                           AS PHOTON_FUNCTIONS
            FROM exploded
            GROUP BY QUERY_TEXT, CATEGORY, WAREHOUSE_NAME, RUN_COUNTS,
                     QUERY_TIME_SECONDS, TOTAL_CREDITS
        )
        SELECT
            QUERY_TEXT, CATEGORY, WAREHOUSE_NAME,
            RUN_COUNTS, QUERY_TIME_SECONDS, TOTAL_CREDITS,
            COALESCE(UNSUPPORTED_FUNCTIONS, []) AS UNSUPPORTED_FUNCTIONS,
            COALESCE(PHOTON_FUNCTIONS, [])      AS PHOTON_FUNCTIONS,
            contains(LOWER(QUERY_TEXT), 'with ')      AS CTE_FLAG,
            contains(LOWER(QUERY_TEXT), 'over')       AS WINDOW_FLAG,
            contains(LOWER(QUERY_TEXT), 'pivot')      AS PIVOT_FLAG,
            contains(LOWER(QUERY_TEXT), 'group by')   AS AGGREGATION_FLAG,
            contains(LOWER(QUERY_TEXT), 'cross join') AS CROSS_JOIN_FLAG,
            CASE
                WHEN len(COALESCE(UNSUPPORTED_FUNCTIONS, [])) > 4 THEN 'complex'
                WHEN len(COALESCE(UNSUPPORTED_FUNCTIONS, [])) > 2 THEN 'medium'
                WHEN len(COALESCE(UNSUPPORTED_FUNCTIONS, [])) > 0 THEN 'simple'
                ELSE 'native'
            END AS MIGRATION_COMPLEXITY,
            sha256(
                concat_ws('|',
                    array_to_string(COALESCE(UNSUPPORTED_FUNCTIONS, []), ','),
                    array_to_string(COALESCE(PHOTON_FUNCTIONS, []), ',')
                )
            ) AS FINGERPRINT,
            TIMESTAMP '{extract_ts.isoformat()}' AS extract_timestamp
        FROM matched
    """
    )
