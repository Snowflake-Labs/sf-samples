-- Shared setup for every demo in samples/demos-built-with-coco.
-- Run once with a role that can create a database and a warehouse.
-- Each demo then creates its own schema in COCO_DEMOS (see the demo's README).
CREATE DATABASE IF NOT EXISTS COCO_DEMOS COMMENT = 'Demos built with CoCo (Cortex Code), from Snowflake-Labs/sf-samples';
CREATE WAREHOUSE IF NOT EXISTS COCO_DEMOS_WH
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;
USE DATABASE COCO_DEMOS;
USE WAREHOUSE COCO_DEMOS_WH;
