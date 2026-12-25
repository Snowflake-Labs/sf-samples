USE WAREHOUSE COCO_DEMOS_WH;
CREATE SCHEMA IF NOT EXISTS COCO_DEMOS.MIGRATION_EQUIVALENCE;
USE SCHEMA COCO_DEMOS.MIGRATION_EQUIVALENCE;

-- Fictional retailer "Northwind Parts": 24 customers, 120 orders, written with SQL Server habits (mixed case, padded codes)
CREATE TABLE IF NOT EXISTS CUSTOMERS AS
SELECT seq4()+1 AS customer_id,
  ARRAY_CONSTRUCT('Ava','Ben','Cara','Dev','Eli','Fay')[seq4() % 6]::VARCHAR AS first_name,
  IFF(seq4() % 3 = 0, NULL, ARRAY_CONSTRUCT('J','M','R')[seq4() % 3]::VARCHAR) AS middle_name,
  ARRAY_CONSTRUCT('adams','Baker','Zhou','baker','Young','abbott','Cole','zane')[seq4() % 8]::VARCHAR AS last_name,
  ARRAY_CONSTRUCT('North','South','East','West')[seq4() % 4]::VARCHAR AS region,
  ARRAY_CONSTRUCT('VIP','VIP  ','vip','STD','STD ','NEW')[seq4() % 6]::VARCHAR AS code
FROM TABLE(GENERATOR(ROWCOUNT => 24));

CREATE TABLE IF NOT EXISTS ORDERS AS
SELECT seq4()+1 AS order_id,
  (seq4() * 7) % 24 + 1 AS customer_id,
  DATEADD(day, seq4() * 3, '2026-01-04'::DATE) AS order_date,
  ARRAY_CONSTRUCT('Shipped','shipped','SHIPPED','Pending','Cancelled')[seq4() % 5]::VARCHAR AS status,
  (seq4() % 9) + 1 AS qty,
  (9.75 + (seq4() % 7) * 3.5)::NUMBER(10,2) AS unit_price,
  IFF(seq4() % 3 = 0, NULL, ((seq4() % 4) * 1.5)::NUMBER(10,2)) AS discount,
  ARRAY_CONSTRUCT('BRK','FLT','HOS')[seq4() % 3]::VARCHAR || '-' || LPAD((seq4()+100)::VARCHAR, 4, '0') AS sku
FROM TABLE(GENERATOR(ROWCOUNT => 120));

-- 12 legacy routines: T-SQL as written on SQL Server, plus a reference query that reproduces SQL Server's answer
CREATE TABLE IF NOT EXISTS LEGACY_ROUTINES (routine_id VARCHAR, purpose VARCHAR, tsql VARCHAR, reference_sql VARCHAR, trap VARCHAR);
INSERT INTO LEGACY_ROUTINES
SELECT * FROM VALUES
('R01','Average units per order by region',
 'SELECT c.region, SUM(o.qty) / COUNT(*) AS avg_units FROM orders o JOIN customers c ON o.customer_id = c.customer_id GROUP BY c.region',
 'SELECT c.region, TRUNC(SUM(o.qty) / COUNT(*)) AS avg_units FROM orders o JOIN customers c ON o.customer_id = c.customer_id GROUP BY c.region',
 'integer division'),
('R02','Shipped order count',
 'SELECT COUNT(*) AS shipped_orders FROM orders WHERE status = ''shipped''',
 'SELECT COUNT(*) AS shipped_orders FROM orders WHERE LOWER(status) = ''shipped''',
 'case-insensitive collation'),
('R03','First five customers alphabetically',
 'SELECT TOP 5 customer_id, last_name FROM customers ORDER BY last_name, customer_id',
 'SELECT customer_id, last_name FROM customers ORDER BY LOWER(last_name), customer_id LIMIT 5',
 'case-insensitive sort'),
('R04','Customer code length',
 'SELECT customer_id, LEN(code) AS code_len FROM customers',
 'SELECT customer_id, LENGTH(RTRIM(code)) AS code_len FROM customers',
 'LEN ignores trailing spaces'),
('R05','Months between first and last order',
 'SELECT customer_id, DATEDIFF(month, MIN(order_date), MAX(order_date)) AS active_months FROM orders GROUP BY customer_id',
 'SELECT customer_id, DATEDIFF(month, MIN(order_date), MAX(order_date)) AS active_months FROM orders GROUP BY customer_id',
 'none'),
('R06','Net revenue',
 'SELECT SUM(qty * unit_price - ISNULL(discount, 0)) AS net_revenue FROM orders',
 'SELECT SUM(qty * unit_price - COALESCE(discount, 0)) AS net_revenue FROM orders',
 'none'),
('R07','Product family from SKU',
 'SELECT order_id, LEFT(sku, CHARINDEX(''-'', sku) - 1) AS family FROM orders',
 'SELECT order_id, LEFT(sku, CHARINDEX(''-'', sku) - 1) AS family FROM orders',
 'none'),
('R08','Whole-dollar unit price',
 'SELECT order_id, CAST(unit_price AS INT) AS whole_dollars FROM orders',
 'SELECT order_id, TRUNC(unit_price)::INT AS whole_dollars FROM orders',
 'CAST to INT truncates'),
('R09','VIP customer count',
 'SELECT COUNT(*) AS vip_customers FROM customers WHERE code = ''VIP''',
 'SELECT COUNT(*) AS vip_customers FROM customers WHERE UPPER(RTRIM(code)) = ''VIP''',
 'padded, case-insensitive compare'),
('R10','Orders by weekday number',
 'SELECT DATEPART(weekday, order_date) AS weekday_no, COUNT(*) AS orders FROM orders GROUP BY DATEPART(weekday, order_date)',
 'SELECT DAYOFWEEKISO(order_date) % 7 + 1 AS weekday_no, COUNT(*) AS orders FROM orders GROUP BY 1',
 'DATEFIRST 7 (Sunday = 1)'),
('R11','Buyers per region',
 'SELECT c.region, COUNT(DISTINCT o.customer_id) AS buyers FROM orders o JOIN customers c ON o.customer_id = c.customer_id GROUP BY c.region',
 'SELECT c.region, COUNT(DISTINCT o.customer_id) AS buyers FROM orders o JOIN customers c ON o.customer_id = c.customer_id GROUP BY c.region',
 'none'),
('R12','Average units per customer',
 'SELECT customer_id, AVG(qty) AS avg_units FROM orders GROUP BY customer_id',
 'SELECT customer_id, TRUNC(AVG(qty)) AS avg_units FROM orders GROUP BY customer_id',
 'integer AVG')
WHERE NOT EXISTS (SELECT 1 FROM LEGACY_ROUTINES);
