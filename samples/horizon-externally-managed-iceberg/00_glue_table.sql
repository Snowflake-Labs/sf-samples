-- Companion code: the starting table in AWS Glue, created from Snowflake.
-- Run this after steps 1, 2 and 3b of 01_setup.sql (external volume, catalog integration,
-- catalog-linked database hz_cld). A CREATE in a catalog-linked database creates the table in Glue.
-- The standard database (step 3a of 01_setup.sql) then links to this same Glue table.
-- Tested 2026-12-15 (AWS us-east-1, AWS Glue Iceberg REST catalog).

CREATE ICEBERG TABLE hz_cld."<glue_database>"."orders" (
  id INT,
  amount DOUBLE,
  region STRING
);

-- Four rows. Three are under 50 and one is not, so the row access policy in 04_policies.sql
-- has something to filter.
INSERT INTO hz_cld."<glue_database>"."orders" VALUES
  (1, 10.0, 'east'),
  (2, 20.0, 'west'),
  (3, 30.0, 'north'),
  (4, 80.0, 'south');

-- Glue stores names in lowercase. With Glue's default case-insensitive mode the quotes are optional.
SELECT * FROM hz_cld."<glue_database>"."orders" ORDER BY id;
