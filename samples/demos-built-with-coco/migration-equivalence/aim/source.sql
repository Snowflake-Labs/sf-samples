-- SQL Server (T-SQL) source for AIM / SnowConvert AI: the two tables the routines read, then the 12 legacy routines.
-- Convert with: scai code convert -l SqlServer --input aim/ --output aim/out   (see README "Convert with AIM")
CREATE TABLE dbo.customers (customer_id INT NOT NULL PRIMARY KEY, first_name NVARCHAR(50), middle_name NVARCHAR(50), last_name NVARCHAR(50), region NVARCHAR(20), code CHAR(6));
CREATE TABLE dbo.orders (order_id INT NOT NULL PRIMARY KEY, customer_id INT, order_date DATE, status NVARCHAR(20), qty INT, unit_price DECIMAL(10,2), discount DECIMAL(10,2), sku NVARCHAR(30));
-- R01
SELECT c.region, SUM(o.qty) / COUNT(*) AS avg_units FROM orders o JOIN customers c ON o.customer_id = c.customer_id GROUP BY c.region;
-- R02
SELECT COUNT(*) AS shipped_orders FROM orders WHERE status = 'shipped';
-- R03
SELECT TOP 5 customer_id, last_name FROM customers ORDER BY last_name, customer_id;
-- R04
SELECT customer_id, LEN(code) AS code_len FROM customers;
-- R05
SELECT customer_id, DATEDIFF(month, MIN(order_date), MAX(order_date)) AS active_months FROM orders GROUP BY customer_id;
-- R06
SELECT SUM(qty * unit_price - ISNULL(discount, 0)) AS net_revenue FROM orders;
-- R07
SELECT order_id, LEFT(sku, CHARINDEX('-', sku) - 1) AS family FROM orders;
-- R08
SELECT order_id, CAST(unit_price AS INT) AS whole_dollars FROM orders;
-- R09
SELECT COUNT(*) AS vip_customers FROM customers WHERE code = 'VIP';
-- R10
SELECT DATEPART(weekday, order_date) AS weekday_no, COUNT(*) AS orders FROM orders GROUP BY DATEPART(weekday, order_date);
-- R11
SELECT c.region, COUNT(DISTINCT o.customer_id) AS buyers FROM orders o JOIN customers c ON o.customer_id = c.customer_id GROUP BY c.region;
-- R12
SELECT customer_id, AVG(qty) AS avg_units FROM orders GROUP BY customer_id;
