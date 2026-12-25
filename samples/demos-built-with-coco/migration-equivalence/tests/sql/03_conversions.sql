-- returns 0 rows when correct
SELECT 'conversions' WHERE (SELECT COUNT(*) FROM CONVERSIONS) <> 24
UNION ALL SELECT 'empty sql' WHERE EXISTS (SELECT 1 FROM CONVERSIONS WHERE snowflake_sql IS NULL OR LENGTH(snowflake_sql) < 10)
UNION ALL SELECT 'both strategies' WHERE (SELECT COUNT(DISTINCT strategy) FROM CONVERSIONS) <> 2;
