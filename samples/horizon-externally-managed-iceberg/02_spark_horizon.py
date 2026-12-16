"""
Companion code: connect local Spark to Snowflake Horizon Catalog and run the checks from the post.

Requirements (as tested on 2026-12-15):
  - Spark 4.0.1, JDK 17 (set JAVA_HOME)
  - Apache Iceberg Spark runtime 1.11.0 or later. On 1.10.0, set
    spark.sql.iceberg.vectorization.enabled=false (see the Iceberg version tip in the post).
  - pip install pyspark==4.0.1

Environment variables:
  SNOWFLAKE_ACCOUNT_URL  e.g. https://<org>-<account>.snowflakecomputing.com  (underscores -> hyphens)
  SNOWFLAKE_PAT          token from 01_setup.sql step 6 (or the hz_full_role token from 04_policies.sql)
  SNOWFLAKE_ROLE         optional, default HZ_ENGINE_ROLE; must match the PAT's ROLE_RESTRICTION
  READ_ONLY              optional; set to 1 to skip the writes (used by 04_policies.sql)
"""
import os

from pyspark.sql import SparkSession

ICEBERG_VERSION = "1.11.0"
ACCOUNT_URL = os.environ["SNOWFLAKE_ACCOUNT_URL"].rstrip("/")
PAT = os.environ["SNOWFLAKE_PAT"]

# Database name exactly as SHOW DATABASES prints it. A lowercase name returns a 404.
WAREHOUSE = "HZ_STD"
ROLE = os.environ.get("SNOWFLAKE_ROLE", "HZ_ENGINE_ROLE")
READ_ONLY = os.environ.get("READ_ONLY") == "1"

spark = (
    SparkSession.builder.appName("horizon-externally-managed")
    .config("spark.driver.host", "127.0.0.1")
    .config(
        "spark.jars.packages",
        f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICEBERG_VERSION},"
        f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
    )
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.horizon", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.horizon.type", "rest")
    .config("spark.sql.catalog.horizon.uri", f"{ACCOUNT_URL}/polaris/api/catalog")
    .config("spark.sql.catalog.horizon.warehouse", WAREHOUSE)
    .config("spark.sql.catalog.horizon.credential", PAT)
    .config("spark.sql.catalog.horizon.scope", f"session:role:{ROLE}")
    # Ask Horizon for table-scoped storage credentials (see "Storage keys for one table, one role")
    .config("spark.sql.catalog.horizon.header.X-Iceberg-Access-Delegation", "vended-credentials")
    .getOrCreate()
)

# Names are the Snowflake names (schema SALES, table ORDERS), not the Glue names.
# A standard database follows Snowflake identifier rules: horizon.SALES.orders fails with
# TABLE_OR_VIEW_NOT_FOUND, horizon.SALES.ORDERS works.
spark.sql("SHOW NAMESPACES IN horizon").show()
spark.sql("SHOW TABLES IN horizon.SALES").show()

# Read. Works because 01_setup.sql step 4 turned credential vending on. If you skipped that step,
# the read fails with HTTP 405: "Credential vending via Horizon IRC is disabled for this database. ...
# enable ENABLE_HORIZON_IRC_UNMANAGED_CREDENTIAL_VENDING at the database level ..."
spark.sql("SELECT * FROM horizon.SALES.ORDERS").show()

# Writes commit to Glue through Horizon. Snowflake sees them after a refresh (see "When Snowflake sees what Spark wrote").
if not READ_ONLY:
    spark.sql("INSERT INTO horizon.SALES.ORDERS VALUES (5, 40.0, 'west')")
    spark.sql("UPDATE horizon.SALES.ORDERS SET amount = amount + 1 WHERE id = 1")
    spark.sql("DELETE FROM horizon.SALES.ORDERS WHERE id = 2")
    spark.sql("SELECT * FROM horizon.SALES.ORDERS ORDER BY id").show()

# Note: a CREATE TABLE from Spark in a catalog-linked database needs an explicit LOCATION,
# for example ... USING iceberg LOCATION 's3://<bucket>/<prefix>/<namespace>/<table>'.
# Without it Glue returns "Location information cannot be null while creating an iceberg table".
# In this standard database, a Spark CREATE makes a Snowflake-managed table instead.

spark.stop()
