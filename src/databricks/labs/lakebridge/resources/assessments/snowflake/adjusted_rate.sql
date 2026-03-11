-- Adjusted Snowflake Compute Rate
-- Calculates the effective $/credit rate based on the last 90 days of billing
-- This query requires ORGANIZATION_USAGE access (contract accounts only)
-- If the account has no contract, this will fail and a default of $2.00/credit is assumed

SELECT (SUM(USAGE_IN_CURRENCY) / NULLIF(SUM(USAGE), 0)) AS ADJUSTED_RATE
FROM SNOWFLAKE.ORGANIZATION_USAGE.USAGE_IN_CURRENCY_DAILY
WHERE USAGE_DATE >= DATEADD('DAY', -{lookback_days}, CURRENT_TIMESTAMP())
  AND LOWER(USAGE_TYPE) = 'compute';
