-- Automatic clustering credit usage
-- Background reclustering service. Billed via AUTOMATIC_CLUSTERING_HISTORY,
-- not query_history, so it would otherwise be invisible to the profiler.

SELECT
    DATABASE_NAME,
    SCHEMA_NAME,
    TABLE_NAME,
    START_TIME,
    END_TIME,
    CREDITS_USED,
    NUM_BYTES_RECLUSTERED,
    NUM_ROWS_RECLUSTERED
FROM SNOWFLAKE.ACCOUNT_USAGE.AUTOMATIC_CLUSTERING_HISTORY
WHERE START_TIME >= DATEADD('day', -{lookback_days}, CURRENT_TIMESTAMP())
ORDER BY START_TIME DESC;
