-- Companion code: Snowflake policies enforced when Spark reads the table through Horizon.
-- Public Preview for externally managed tables. Tested 2026-12-15.
-- Needs: Enterprise edition; Iceberg 1.11.0+ in Spark (Scan Plan API); vending on for the database;
-- USAGE on the external volume for each engine role.
-- Run after 01_setup.sql and before the writes in 02_spark_horizon.py, so the table still holds
-- the four rows from 00_glue_table.sql. Uses the standard database table; works the same on a CLD table.

CREATE ROLE IF NOT EXISTS hz_full_role;                -- sees everything
GRANT USAGE ON DATABASE hz_std TO ROLE hz_full_role;
GRANT USAGE ON SCHEMA hz_std.sales TO ROLE hz_full_role;
GRANT SELECT ON TABLE hz_std.sales.orders TO ROLE hz_full_role;
GRANT USAGE ON EXTERNAL VOLUME hz_vol TO ROLE hz_full_role;
GRANT USAGE ON EXTERNAL VOLUME hz_vol TO ROLE hz_engine_role;   -- restricted role from 01_setup.sql
GRANT ROLE hz_full_role TO USER hz_svc;
ALTER USER hz_svc ADD PAT hz_pat_full DAYS_TO_EXPIRY = 1 ROLE_RESTRICTION = 'HZ_FULL_ROLE';  -- copy the token now

CREATE DATABASE IF NOT EXISTS hz_pol;

-- Column masking: region shows *** unless the role is hz_full_role
CREATE OR REPLACE MASKING POLICY hz_pol.public.mask_region AS (val STRING) RETURNS STRING ->
  CASE WHEN CURRENT_ROLE() IN ('HZ_FULL_ROLE') THEN val ELSE '***' END;

-- Row access: restricted roles see only orders under 50
CREATE OR REPLACE ROW ACCESS POLICY hz_pol.public.rap_small_orders AS (amount FLOAT) RETURNS BOOLEAN ->
  CURRENT_ROLE() IN ('HZ_FULL_ROLE') OR amount < 50;

ALTER ICEBERG TABLE hz_std.sales.orders MODIFY COLUMN region SET MASKING POLICY hz_pol.public.mask_region;
ALTER ICEBERG TABLE hz_std.sales.orders ADD ROW ACCESS POLICY hz_pol.public.rap_small_orders ON (amount);

-- hz_full_role has SELECT only, so keep READ_ONLY=1 for both runs; writes are covered in 02_spark_horizon.py.
-- Now run 02_spark_horizon.py twice with READ_ONLY=1:
--   SNOWFLAKE_ROLE=HZ_ENGINE_ROLE with the hz_pat token, then SNOWFLAKE_ROLE=HZ_FULL_ROLE with hz_pat_full.
-- Result in my run (4 rows: amounts 10, 20, 30, 80):
--   HZ_ENGINE_ROLE -> 3 rows (amount < 50), region = ***
--   HZ_FULL_ROLE   -> all 4 rows, real region values

-- Cleanup for this file
ALTER ICEBERG TABLE hz_std.sales.orders MODIFY COLUMN region UNSET MASKING POLICY;
ALTER ICEBERG TABLE hz_std.sales.orders DROP ROW ACCESS POLICY hz_pol.public.rap_small_orders;
DROP DATABASE IF EXISTS hz_pol;
DROP ROLE IF EXISTS hz_full_role;
