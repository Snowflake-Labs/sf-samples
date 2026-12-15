-- Companion code: externally managed Iceberg tables through Horizon Catalog
-- Snowflake setup. Replace every <placeholder> before running.
-- Tested 2026-12-15 (AWS us-east-1, AWS Glue Iceberg REST catalog).
-- Order: steps 1, 2, 3b here -> 00_glue_table.sql (creates the Glue table) -> steps 3a, 4, 5, 6 here.
-- Run as a role that can create integrations, databases, roles and users (for example ACCOUNTADMIN).

-- 1. External volume for the table data (S3 prefix that Glue tables point to)
CREATE EXTERNAL VOLUME hz_vol
  STORAGE_LOCATIONS = ((
    NAME = 'hz_s3'
    STORAGE_PROVIDER = 'S3'
    STORAGE_BASE_URL = 's3://<bucket>/<prefix>/'
    STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<aws_account_id>:role/<storage_role>'
    STORAGE_AWS_EXTERNAL_ID = '<external_id>'
  ))
  ALLOW_WRITES = TRUE;

-- 2. Catalog integration to the AWS Glue Iceberg REST endpoint.
--    ACCESS_DELEGATION_MODE = EXTERNAL_VOLUME_CREDENTIALS is required for credential vending to engines.
CREATE CATALOG INTEGRATION glue_rest_int
  CATALOG_SOURCE = ICEBERG_REST
  TABLE_FORMAT = ICEBERG
  CATALOG_NAMESPACE = '<glue_database>'
  REST_CONFIG = (
    CATALOG_URI = 'https://glue.<region>.amazonaws.com/iceberg'
    CATALOG_API_TYPE = AWS_GLUE
    CATALOG_NAME = '<aws_account_id>'
    ACCESS_DELEGATION_MODE = EXTERNAL_VOLUME_CREDENTIALS
  )
  REST_AUTHENTICATION = (
    TYPE = SIGV4
    SIGV4_IAM_ROLE = 'arn:aws:iam::<aws_account_id>:role/<glue_role>'
    SIGV4_SIGNING_REGION = '<region>'
  )
  REFRESH_INTERVAL_SECONDS = 30   -- the default; how often AUTO_REFRESH tables poll Glue
  ENABLED = TRUE;

-- Then add the API_AWS_IAM_USER_ARN and API_AWS_EXTERNAL_ID from this output
-- to the trust policy of <glue_role> in AWS.
DESCRIBE CATALOG INTEGRATION glue_rest_int;

-- 3a. Option A: standard database. Reads and DML reach Glue; DROP, RENAME and CREATE stay in Snowflake.
--     The Glue table must already exist (00_glue_table.sql creates it through the CLD).
--     Identifiers follow Snowflake rules, so Spark sees SALES.ORDERS in upper case.
CREATE DATABASE hz_std;
CREATE SCHEMA hz_std.sales;
CREATE ICEBERG TABLE hz_std.sales.orders
  EXTERNAL_VOLUME = 'hz_vol'
  CATALOG = 'glue_rest_int'
  CATALOG_NAMESPACE = '<glue_database>'
  CATALOG_TABLE_NAME = 'orders';

-- 3b. Option B: catalog-linked database. Catalog operations, including CREATE and DROP, go to Glue.
--     RENAME also goes to Glue, which does not support it: it returns HTTP 406.
--     Glue names stay lowercase here.
CREATE DATABASE hz_cld
  LINKED_CATALOG = (
    CATALOG = 'glue_rest_int',
    ALLOWED_NAMESPACES = ('<glue_database>')
  )
  EXTERNAL_VOLUME = 'hz_vol';

-- 4. Turn on credential vending for the database the engine will use (off by default)
ALTER DATABASE hz_std SET ENABLE_HORIZON_IRC_UNMANAGED_CREDENTIAL_VENDING = TRUE;

-- 5. Engine role: what Spark is allowed to do
CREATE ROLE hz_engine_role;
GRANT USAGE ON DATABASE hz_std TO ROLE hz_engine_role;
GRANT USAGE ON SCHEMA hz_std.sales TO ROLE hz_engine_role;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLE hz_std.sales.orders TO ROLE hz_engine_role;

-- 6. Service user with a programmatic access token (PAT).
--    Service users with a PAT need a network policy. Use the IP Snowflake sees;
--    behind a corporate proxy that may not be your machine's IP.
CREATE NETWORK POLICY hz_np ALLOWED_IP_LIST = ('<your_egress_ip>');
CREATE USER hz_svc TYPE = SERVICE DEFAULT_ROLE = hz_engine_role NETWORK_POLICY = hz_np;
GRANT ROLE hz_engine_role TO USER hz_svc;
ALTER USER hz_svc ADD PAT hz_pat DAYS_TO_EXPIRY = 1 ROLE_RESTRICTION = 'HZ_ENGINE_ROLE';
-- Copy the token from the output now; it is shown only once.
