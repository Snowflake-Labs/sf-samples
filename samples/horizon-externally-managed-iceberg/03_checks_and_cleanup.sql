-- Companion code: Snowflake-side checks from the post, then cleanup.

-- See Spark's commits in Snowflake
SELECT * FROM hz_std.sales.orders ORDER BY id;      -- earlier state until refresh
ALTER ICEBERG TABLE hz_std.sales.orders REFRESH;
SELECT * FROM hz_std.sales.orders ORDER BY id;      -- now matches Spark
-- Or keep it current automatically, polled at the integration's REFRESH_INTERVAL_SECONDS:
ALTER ICEBERG TABLE hz_std.sales.orders SET AUTO_REFRESH = TRUE;

-- Same in the catalog-linked database. The table created there through Snowflake (00_glue_table.sql)
-- had auto-refresh off in my run, so refresh it by hand or turn auto-refresh on.
SELECT SYSTEM$AUTO_REFRESH_STATUS('hz_cld."<glue_database>"."orders"');
ALTER ICEBERG TABLE hz_cld."<glue_database>"."orders" REFRESH;
SELECT * FROM hz_cld."<glue_database>"."orders" ORDER BY id;

-- Settings sync to Iceberg properties
ALTER ICEBERG TABLE hz_std.sales.orders SET TARGET_FILE_SIZE = '64MB';
SELECT SYSTEM$READ_ICEBERG_TABLE_PROPERTY('hz_std.sales.orders', 'write.target-file-size-bytes');
-- 67108864

-- Audit: every Spark call through Horizon is in ACCESS_HISTORY (account usage views can lag a few hours).
SELECT query_start_time, user_name,
       additional_properties:irc_event_type::STRING AS operation,   -- LoadTable, PlanTableScan, UpdateTable (Spark writes), ...
       direct_objects_accessed[0]:objectName::STRING AS table_name,
       policies_referenced                                          -- row access and masking policies applied
FROM snowflake.account_usage.access_history
WHERE event_source = 'horizon_irc'
ORDER BY query_start_time DESC;

-- DROP in a standard database removes only the Snowflake object.
-- After this, the table is still listed in Glue (check with: aws glue get-tables --database-name <glue_database>).
DROP ICEBERG TABLE hz_std.sales.orders;

-- In a catalog-linked database, DROP also removes the table from Glue.
-- Only try this on a throwaway table:
-- DROP ICEBERG TABLE hz_cld."<glue_database>"."<throwaway_table>";
-- RENAME through the CLD is sent to Glue, which returns HTTP 406
-- ("RenameTable endpoint is not supported for Glue Catalog").

-- Cleanup
DROP USER IF EXISTS hz_svc;
DROP NETWORK POLICY IF EXISTS hz_np;
DROP ROLE IF EXISTS hz_engine_role;
DROP DATABASE IF EXISTS hz_std;
DROP DATABASE IF EXISTS hz_cld;          -- afterwards, check Glue and remove leftover test tables there if needed
DROP CATALOG INTEGRATION IF EXISTS glue_rest_int;
DROP EXTERNAL VOLUME IF EXISTS hz_vol;
