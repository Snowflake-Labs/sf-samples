USE DATABASE AIM_DB;

-- <copyright file="DATETIME_FUNCTIONS_UDF.sql" company="Snowflake Inc">
--        Copyright (c) 2019-2025 Snowflake Inc. All rights reserved.
-- </copyright>

-- ======================================================================
-- FUNCTION TO ROUND THE MILISECONDS TO INCREMENTS OF 0, 3 OR 7 MILISECONDS
-- PARAMETERS:
--     INPUT: TIMESTAMP_TZ
-- RETURNS THE SAME TIMESTAMP_TZ VALUE BUT WITH THE MILISECONDS ROUNDED
-- EQUIVALENT:
--     TRANSACT AUTOMATICALLY ROUNDS THE MILISECONDS OF DATETIME VALUES
-- EXAMPLE:
--     SELECT PUBLIC.ROUND_MILISECONDS_UDF('1900-01-01 00:00:00.995 +0100')
--     RETURNS '1900-01-01 00:00:00.997 +0100'
-- ======================================================================

CREATE OR REPLACE FUNCTION AIM_DB.PUBLIC.ROUND_MILISECONDS_UDF(INPUT TIMESTAMP_TZ)
RETURNS TIMESTAMP_TZ
LANGUAGE SQL
IMMUTABLE
COMMENT = '{ "origin": "sf_sc", "name": "snowconvert", "version": {  "major": 2,  "minor": 56,  "patch": "0" }, "attributes": {  "component": "udf",  "convertedOn": "12/25/2026",  "domain": "no-domain-provided",  "migrationid": "p66iAT56V3OV1OE6AdPoRw==" }}'
AS
$$
TIMEADD(ns, (CASE WHEN EXTRACT(ns FROM INPUT)%10000000 >= 8500000 THEN 10000000
      WHEN EXTRACT(ns FROM INPUT)%10000000 >= 5000000 THEN 7000000
      WHEN EXTRACT(ns FROM INPUT)%10000000 >= 1500000 THEN 3000000
      ELSE 0 END) - EXTRACT(ns FROM INPUT)%10000000, INPUT)
$$;
       
-- ======================================================================
-- GETS THE CURRENT SESSION OR SYSTEM TIMEZONE AS A LITERAL
-- RETURNS A LITERAL VALUE
-- EXAMPLE:
--     ALTER SESSION SET TIMEZONE = 'Europe/London'
--     SELECT PUBLIC.GET_CURRENT_TIMEZONE_UDF()
--     RETURNS 'Europe/London'
-- ======================================================================
CREATE OR REPLACE FUNCTION AIM_DB.PUBLIC.GET_CURRENT_TIMEZONE_UDF()
RETURNS STRING
LANGUAGE JAVASCRIPT
COMMENT = '{ "origin": "sf_sc", "name": "snowconvert", "version": {  "major": 2,  "minor": 56,  "patch": "0" }, "attributes": {  "component": "udf",  "convertedOn": "12/25/2026",  "domain": "no-domain-provided",  "migrationid": "p66iAT56V3OV1OE6AdPoRw==" }}'
as
$$
    return Intl.DateTimeFormat().resolvedOptions().timeZone;
$$;
       
-- ======================================================================
-- IT CONVERTS BOTH INPUTS TO THE SYSTEM OR SESSION TIMEZONE AND 
-- SUBTRACTS THE DATES (FIRST_DATE - SECOND_DATE) TAKING 1900-01-01 00:00:00.000 AS THE ZERO VALUE. 
-- PARAMETERS:
--     INPUT: TWO TIMESTAMP_TZ VALUES THE FIRST_DATE IS THE MINUEND, AND SECOND_DATE IS THE SUBTRAHEND. IF SOME VALUE DOES NOT INCLUDE TIMEZONE, THE CURRENT SESSION TIMEZONE IS USED
-- RETURNS THE DIFFERENCE BETWEEN THE TWO INPUT DATES
-- EQUIVALENT:
--     TRANSACT DIFFERENCE BETWEEN DATETIMES
-- EXAMPLE:
--     ALTER SESSION SET TIMEZONE = 'Europe/London'
--     SELECT SUBTRACT_TIMESTAMP_TZ_UDF('1900-01-01 00:00:00.000 +0100', '1900-01-01 00:00:00.003 -0100')
--     RETURNS 1899-12-31 21:59:59.997 +0000
-- ======================================================================

CREATE OR REPLACE FUNCTION AIM_DB.PUBLIC.SUBTRACT_TIMESTAMP_TZ_UDF(FIRST_DATE TIMESTAMP_TZ, SECOND_DATE TIMESTAMP_TZ)
RETURNS TIMESTAMP_TZ
LANGUAGE SQL
COMMENT = '{ "origin": "sf_sc", "name": "snowconvert", "version": {  "major": 2,  "minor": 56,  "patch": "0" }, "attributes": {  "component": "udf",  "convertedOn": "12/25/2026",  "domain": "no-domain-provided",  "migrationid": "p66iAT56V3OV1OE6AdPoRw==" }}'
AS
$$ 
PUBLIC.ROUND_MILISECONDS_UDF(CONVERT_TIMEZONE(PUBLIC.GET_CURRENT_TIMEZONE_UDF(),
            TIMEADD( ms, -TIMEDIFF( ms, time_from_parts(0, 0, 0), CONVERT_TIMEZONE('UTC', SECOND_DATE) :: time), 
            TIMEADD(day, -DATEDIFF(day, DATE_FROM_PARTS(1900, 1, 1), CONVERT_TIMEZONE('UTC', SECOND_DATE)), CONVERT_TIMEZONE('UTC', FIRST_DATE)))
            ))
$$;

-- ======================================================================
-- IT CONVERTS BOTH INPUTS TO THE SYSTEM OR SESSION TIMEZONE AND 
-- SUM THE DATES TAKING 1900-01-01 00:00:00.000 AS THE ZERO VALUE. 
-- PARAMETERS:
--     INPUT: TWO TIMESTAMP_TZ, IF SOME VALUE DOES NOT INCLUDE TIMEZONE, THE CURRENT SESSION TIMEZONE IS USED
-- RETURNS THE SUM BETWEEN THE TWO INPUT DATES
-- EQUIVALENT:
--     TRANSACT SUM BETWEEN DATETIMES
-- EXAMPLE:
--     ALTER SESSION SET TIMEZONE = 'Europe/London'
--     SELECT SUM_TIMESTAMP_TZ_UDF('1900-01-01 00:00:00.000 +0100', '1900-01-01 00:00:00.003 -0100')
--     RETURNS 1900-01-01 00:00:00.003 +0000
-- ======================================================================

CREATE OR REPLACE FUNCTION AIM_DB.PUBLIC.SUM_TIMESTAMP_TZ_UDF(FIRST_DATE TIMESTAMP_TZ, SECOND_DATE TIMESTAMP_TZ)
RETURNS TIMESTAMP_TZ
LANGUAGE SQL
COMMENT = '{ "origin": "sf_sc", "name": "snowconvert", "version": {  "major": 2,  "minor": 56,  "patch": "0" }, "attributes": {  "component": "udf",  "convertedOn": "12/25/2026",  "domain": "no-domain-provided",  "migrationid": "p66iAT56V3OV1OE6AdPoRw==" }}'
AS
$$ 
PUBLIC.ROUND_MILISECONDS_UDF(CONVERT_TIMEZONE(PUBLIC.GET_CURRENT_TIMEZONE_UDF(),
            TIMEADD( ms, TIMEDIFF( ms, time_from_parts(0, 0, 0), CONVERT_TIMEZONE('UTC', SECOND_DATE) :: time), 
            TIMEADD(day, DATEDIFF(day, DATE_FROM_PARTS(1900, 1, 1), CONVERT_TIMEZONE('UTC', SECOND_DATE)), CONVERT_TIMEZONE('UTC', FIRST_DATE)))
            ))
$$;

-- ======================================================================
-- FUNCTION TO CAST TIME TO TIMESTAMP_TZ
-- PARAMETERS:
--     INPUT: TIME
-- RETURNS A TIMESTAMP_TZ WITH DATE AS 1900-01-01 AND THE SAME TIME AS THE INPUT
-- EQUIVALENT:
--     TRANSACT CAST TIME TO DATETIME ADDING 1900-01-01 AS THE DATE PART
-- EXAMPLE:
--     SELECT PUBLIC.CAST_TIME_TO_TIMESTAMP_TZ_UDF('00:00:00.995')
--     RETURNS '1900-01-01 00:00:00.997'
-- ======================================================================
CREATE OR REPLACE FUNCTION AIM_DB.PUBLIC.CAST_TIME_TO_TIMESTAMP_TZ_UDF(INPUT TIME)
RETURNS TIMESTAMP_TZ
LANGUAGE SQL
COMMENT = '{ "origin": "sf_sc", "name": "snowconvert", "version": {  "major": 2,  "minor": 56,  "patch": "0" }, "attributes": {  "component": "udf",  "convertedOn": "12/25/2026",  "domain": "no-domain-provided",  "migrationid": "p66iAT56V3OV1OE6AdPoRw==" }}'
AS
$$
PUBLIC.ROUND_MILISECONDS_UDF(CONVERT_TIMEZONE(PUBLIC.GET_CURRENT_TIMEZONE_UDF(), TIMESTAMP_TZ_FROM_PARTS(1900, 1, 1, HOUR(INPUT), MINUTE(INPUT), SECOND(INPUT), DATE_PART(ns ,INPUT), 'UTC')))
$$; 

-- ======================================================================
-- FUNCTION TO CAST NUMERIC TO TIMESTAMP_TZ
-- PARAMETERS:
--     INPUT: NUMBER
-- RETURNS A TIMESTAMP_TZ WITH CURRENT TIMEZONE
-- EQUIVALENT:
--     TRANSACT CAST NUMERIC FLOAT TO DATETIME
-- EXAMPLE:
--     SELECT PUBLIC.CAST_NUMERIC_TO_TIMESTAMP_TZ_UDF(0)
--     RETURNS '1900-01-01 01:00:00.000 +0100'
-- ======================================================================
CREATE OR REPLACE FUNCTION AIM_DB.PUBLIC.CAST_NUMERIC_TO_TIMESTAMP_TZ_UDF(INPUT NUMBER)
RETURNS TIMESTAMP_TZ
LANGUAGE SQL
IMMUTABLE
COMMENT = '{ "origin": "sf_sc", "name": "snowconvert", "version": {  "major": 2,  "minor": 56,  "patch": "0" }, "attributes": {  "component": "udf",  "convertedOn": "12/25/2026",  "domain": "no-domain-provided",  "migrationid": "p66iAT56V3OV1OE6AdPoRw==" }}'
AS
$$
PUBLIC.ROUND_MILISECONDS_UDF(CONVERT_TIMEZONE(PUBLIC.GET_CURRENT_TIMEZONE_UDF(), TIMESTAMP_TZ_FROM_PARTS( 1900, 1, TRUNC(INPUT)+1,  0, 0, 0, (INPUT%1)*86400000000000, 'UTC')))
$$;  

-- ======================================================================
-- FUNCTION TO CAST TIMESTAMP_TZ TO NUMERIC, IT CONVERT THE CURRENT TIMEZONE TO UTC BECAUSE THE NUMERIC VALUE CANNOT SAVE THE TIMESTAMP INFORMATION
-- PARAMETERS:
--     INPUT: TIMESTAMP_TZ
-- RETURNS A NUMERIC WITH DECIMAL POINTS, THE INTEGER PART REPRESENT THE NUMBER OF DAYS FROM 1900-01-01 AND THE DECIMAL PART IS THE PERCENTAGE OF MILLISECONDS IN 24 HOURS
-- EQUIVALENT:
--     TRANSACT CAST DATETIME TO FLOAT
-- EXAMPLE:
--     SELECT PUBLIC.CAST_TIMESTAMP_TZ_TO_NUMERIC_UDF('1900-01-01 01:00:00.000 +0100')
--     RETURNS 0
-- ======================================================================
CREATE OR REPLACE FUNCTION AIM_DB.PUBLIC.CAST_TIMESTAMP_TZ_TO_NUMERIC_UDF(INPUT TIMESTAMP_TZ)
RETURNS NUMBER
LANGUAGE SQL
IMMUTABLE
COMMENT = '{ "origin": "sf_sc", "name": "snowconvert", "version": {  "major": 2,  "minor": 56,  "patch": "0" }, "attributes": {  "component": "udf",  "convertedOn": "12/25/2026",  "domain": "no-domain-provided",  "migrationid": "p66iAT56V3OV1OE6AdPoRw==" }}'
AS
$$
DATEDIFF(day, DATE_FROM_PARTS(1900, 1, 1), DATE(CONVERT_TIMEZONE('UTC', INPUT))) + TRUNC(TIMEDIFF(ms, TIME_FROM_PARTS(0,0,0), TIME(CONVERT_TIMEZONE('UTC', INPUT)))::NUMBER(20,8)/86400000, 8)
$$;

-- ======================================================================
-- FUNCTION TO GET THE WEEK START CONFIGURATION VALUE, THIS IS A EQUIVALENCE BETWEEN @@FIRSTDATE AND WEEK_START.
-- RETURNS A NUMBER REPRESENTING THE FIRST DAY OF THE WEEK.
-- TO ENSURE CONSISTENCY ACROSS PLATFORMS, PLEASE SET THE 'WEEK_START' PARAMETER TO THE SAME VALUE AS THE 'DATEFIRST' setting IN TRANSACT-SQL.
-- EQUIVALENT:
--     TRANSACT-SQL @@DATEFIRST GLOBAL VARIABLE
-- EXAMPLE:
--     SELECT PUBLIC.GET_WEEK_START_UDF()
--     RETURNS A NUMBER
-- ======================================================================

CREATE OR REPLACE FUNCTION AIM_DB.PUBLIC.GET_WEEK_START_UDF()
RETURNS NUMBER
LANGUAGE SQL
IMMUTABLE
COMMENT = '{ "origin": "sf_sc", "name": "snowconvert", "version": {  "major": 2,  "minor": 56,  "patch": "0" }, "attributes": {  "component": "udf",  "convertedOn": "12/25/2026",  "domain": "no-domain-provided",  "migrationid": "p66iAT56V3OV1OE6AdPoRw==" }}'
AS
$$
    WITH DayInfo AS (
        SELECT
          CURRENT_DATE() AS date_val,
          NEXT_DAY(date_val, 'su') AS sunday,
          DATE_PART(dayofweek, sunday) sundayPart,
          DAYOFWEEK(date_val) AS dow,
          DAYOFWEEKISO(date_val) AS dow_iso
      )
    SELECT CASE sundayPart WHEN 0 THEN 7 ELSE MOD(dow_iso - dow + 7, 7) + 1 END
    FROM DayInfo
$$;

-- ======================================================================
-- FUNCTION TO GET THE DAY OF THE WEEK AS A NUMBER (1-7)
-- TO ENSURE CONSISTENCY ACROSS PLATFORMS, PLEASE SET THE 'WEEK_START' PARAMETER TO THE SAME VALUE AS THE 'DATEFIRST' setting IN TRANSACT-SQL.
-- PARAMETERS:
--     INPUT: DATE
-- RETURNS A NUMBER REPRESENTING THE DAY OF THE WEEK WHERE MONDAY=1, TUESDAY=2, ..., SUNDAY=7
-- EQUIVALENT:
--     TRANSACT-SQL DATEPART(WEEKDAY, DATE) WITH MONDAY AS FIRST DAY OF THE WEEK
-- EXAMPLE:
--     SELECT PUBLIC.DATE_PART_WEEK_DAY_UDF('2023-01-01')
--     RETURNS 7
--     SELECT PUBLIC.DATE_PART_WEEK_DAY_UDF('2023-01-02')
--     RETURNS 1
-- ======================================================================

CREATE OR REPLACE FUNCTION AIM_DB.PUBLIC.DATE_PART_WEEK_DAY_UDF(INPUT DATE)
RETURNS NUMBER
LANGUAGE SQL
IMMUTABLE
COMMENT = '{ "origin": "sf_sc", "name": "snowconvert", "version": {  "major": 2,  "minor": 56,  "patch": "0" }, "attributes": {  "component": "udf",  "convertedOn": "12/25/2026",  "domain": "no-domain-provided",  "migrationid": "p66iAT56V3OV1OE6AdPoRw==" }}'
AS
$$
    WITH DayInfo AS (
        SELECT CURRENT_DATE() AS date_val,
        NEXT_DAY(date_val, 'su') AS sunday,
        DATE_PART(dayofweek, sunday) sundayPart,
        DATE_PART(dayofweek, INPUT) numberOfDate
      )
SELECT CASE sundayPart WHEN 0 THEN numberOfDate + 1 ELSE numberOfDate END
FROM DayInfo
$$;


-- SQL Server (T-SQL) source for AIM / SnowConvert AI: the two tables the routines read, then the 12 legacy routines.
-- Convert with: scai code convert -l SqlServer --input aim/ --output aim/out   (see README "Convert with AIM")
CREATE OR REPLACE TABLE dbo.customers (
customer_id INT NOT NULL PRIMARY KEY,
first_name NVARCHAR(50),
middle_name NVARCHAR(50),
last_name NVARCHAR(50),
region NVARCHAR(20),
code CHAR(6)
)
COMMENT = '{ "origin": "sf_sc", "name": "snowconvert", "version": {  "major": 2,  "minor": 56,  "patch": "0" }, "attributes": {  "component": "transact",  "convertedOn": "12/25/2026",  "domain": "no-domain-provided",  "migrationid": "p66iAT56V3OV1OE6AdPoRw==" }}'
;

CREATE OR REPLACE TABLE dbo.orders (
order_id INT NOT NULL PRIMARY KEY,
customer_id INT,
order_date DATE,
status NVARCHAR(20),
qty INT,
unit_price DECIMAL(10, 2),
discount DECIMAL(10, 2),
sku NVARCHAR(30)
)
COMMENT = '{ "origin": "sf_sc", "name": "snowconvert", "version": {  "major": 2,  "minor": 56,  "patch": "0" }, "attributes": {  "component": "transact",  "convertedOn": "12/25/2026",  "domain": "no-domain-provided",  "migrationid": "p66iAT56V3OV1OE6AdPoRw==" }}'
;
-- R01
SELECT
c.region,
TRUNC(SUM(o.qty) / COUNT(*)) AS avg_units
FROM
dbo.orders o
JOIN
dbo.customers c
ON o.customer_id = c.customer_id
GROUP BY
--** SSC-FDM-TS0191 - TEXT COMPARISON ON A COLUMN DECLARED WITHOUT COLLATE IS CASE AND ACCENT SENSITIVE IN SNOWFLAKE; RESULTS DIFFER IF THE SOURCE DEFAULT COLLATION IS CASE OR ACCENT INSENSITIVE **
c.region;
-- R02
SELECT
COUNT(*) AS shipped_orders
FROM
dbo.orders
WHERE
--** SSC-FDM-TS0191 - TEXT COMPARISON ON A COLUMN DECLARED WITHOUT COLLATE IS CASE AND ACCENT SENSITIVE IN SNOWFLAKE; RESULTS DIFFER IF THE SOURCE DEFAULT COLLATION IS CASE OR ACCENT INSENSITIVE **
status = 'shipped';
-- R03
SELECT TOP 5
customer_id,
last_name
FROM
dbo.customers
ORDER BY last_name NULLS FIRST, customer_id NULLS FIRST;
-- R04
SELECT
customer_id,
LENGTH(RTRIM(code)) AS code_len
FROM
dbo.customers;
-- R05
SELECT
customer_id,
DATEDIFF(month, MIN(order_date), MAX(order_date)) AS active_months
FROM
dbo.orders
GROUP BY
customer_id;
-- R06
SELECT
SUM(qty * unit_price - NVL(discount, 0)) AS net_revenue
FROM
dbo.orders;
-- R07
SELECT
order_id,
LEFT(sku, CHARINDEX('-', sku) - 1) AS family
FROM
dbo.orders;
-- R08
SELECT
order_id, CAST(TRUNC(unit_price) AS INT) AS whole_dollars
FROM
dbo.orders;
-- R09
SELECT
COUNT(*) AS vip_customers
FROM
dbo.customers
WHERE
--** SSC-FDM-TS0191 - TEXT COMPARISON ON A COLUMN DECLARED WITHOUT COLLATE IS CASE AND ACCENT SENSITIVE IN SNOWFLAKE; RESULTS DIFFER IF THE SOURCE DEFAULT COLLATION IS CASE OR ACCENT INSENSITIVE **
code = 'VIP';
-- R10
SELECT
AIM_DB.PUBLIC.DATE_PART_WEEK_DAY_UDF(order_date) AS weekday_no,
COUNT(*) AS orders
FROM
dbo.orders
GROUP BY
AIM_DB.PUBLIC.DATE_PART_WEEK_DAY_UDF(order_date);
-- R11
SELECT
c.region,
COUNT(DISTINCT o.customer_id) AS buyers
FROM
dbo.orders o
JOIN
dbo.customers c
ON o.customer_id = c.customer_id
GROUP BY
--** SSC-FDM-TS0191 - TEXT COMPARISON ON A COLUMN DECLARED WITHOUT COLLATE IS CASE AND ACCENT SENSITIVE IN SNOWFLAKE; RESULTS DIFFER IF THE SOURCE DEFAULT COLLATION IS CASE OR ACCENT INSENSITIVE **
c.region;
-- R12
SELECT
customer_id,
AVG(qty) AS avg_units
FROM
dbo.orders
GROUP BY
customer_id;