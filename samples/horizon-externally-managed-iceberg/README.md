# Externally managed Iceberg tables through Snowflake Horizon Catalog

Companion code for the Snowflake Developers Blog post *One endpoint for every engine: a hands-on guide to externally managed Iceberg tables through Horizon Catalog* [link TBD].

It exposes an AWS Glue Iceberg table through Snowflake Horizon Catalog. Spark then reads and writes it under a Snowflake role, gets storage keys scoped to the table, and has Snowflake masking and row access policies applied to what it reads.

## Tested with

- AWS us-east-1, AWS Glue Iceberg REST catalog
- Spark 4.0.1, JDK 17, `pyspark==4.0.1`. Point `JAVA_HOME` at JDK 17 explicitly. On a newer JDK, Spark fails at startup with `UnsupportedOperationException: getSubject is not supported`.
- Apache Iceberg Spark runtime 1.11.0. On 1.10.0, set `spark.sql.iceberg.vectorization.enabled=false`.
- Last full run: 2026-12-15

## Before you start

- An S3 bucket and prefix for the table data, plus IAM roles for the external volume and for Glue (SigV4).
- A Snowflake role that can create integrations, databases, roles and users (for example ACCOUNTADMIN).
- For the policy demo: Enterprise edition. Policies on externally managed tables through Horizon are in Public Preview.
- Replace every `<placeholder>` in the SQL.

## Run order

| Step | File | What it does |
| --- | --- | --- |
| 1 | `01_setup.sql` steps 1, 2, 3b | External volume, catalog integration to Glue, catalog-linked database `hz_cld` |
| 2 | `00_glue_table.sql` | Creates the `orders` table in Glue through the CLD and loads 4 rows |
| 3 | `01_setup.sql` steps 3a, 4, 5, 6 | Standard database `hz_std` linked to the Glue table, credential vending on, engine role, service user and PAT |
| 4 | `04_policies.sql` (optional) | Masking and row access policies. Run `02_spark_horizon.py` twice with `READ_ONLY=1` (restricted role, then full role), then run the cleanup at the end of the file |
| 5 | `02_spark_horizon.py` | Spark connects to Horizon, lists, reads, and writes (INSERT, UPDATE, DELETE) |
| 6 | `03_checks_and_cleanup.sql` | Refresh in Snowflake, property sync, ACCESS_HISTORY audit, DROP behavior, cleanup |

```bash
export SNOWFLAKE_ACCOUNT_URL=https://<org>-<account>.snowflakecomputing.com   # underscores -> hyphens
export SNOWFLAKE_PAT=<token from 01_setup.sql step 6>
export SNOWFLAKE_ROLE=HZ_ENGINE_ROLE
python 02_spark_horizon.py
```

## Cleanup

`03_checks_and_cleanup.sql` drops the Snowflake objects it created. Afterwards, check Glue and remove leftover test tables there if needed.
