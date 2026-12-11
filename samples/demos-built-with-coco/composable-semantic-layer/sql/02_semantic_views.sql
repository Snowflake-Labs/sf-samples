-- 02: the shared core semantic view, two composed domain views, and a copy-pasted view for contrast.
USE WAREHOUSE COCO_DEMOS_WH;
USE SCHEMA COCO_DEMOS.COMPOSABLE_SEMANTIC_LAYER;

-- Owned by central analytics: the one definition of net revenue.
CREATE SEMANTIC VIEW IF NOT EXISTS SV_CORE_REVENUE
  TABLES (
    customer AS CUSTOMER PRIMARY KEY (CUSTOMER_ID) COMMENT = 'Buying accounts',
    sales_order AS RECOGNIZED_ORDER PRIMARY KEY (ORDER_ID) COMMENT = 'Orders with the revenue rule applied'
  )
  RELATIONSHIPS (order_to_customer AS sales_order (CUSTOMER_ID) REFERENCES customer)
  FACTS (sales_order.recognized_amount AS RECOGNIZED_AMOUNT, sales_order.order_key AS ORDER_ID)
  DIMENSIONS (
    customer.region AS REGION COMMENT = 'AMER, EMEA or APJ',
    customer.segment AS SEGMENT,
    sales_order.order_quarter AS 'Q' || QUARTER(ORDER_DATE) COMMENT = 'Calendar quarter of 2026, Q1-Q4',
    sales_order.order_status AS ORDER_STATUS
  )
  METRICS (
    sales_order.net_revenue AS SUM(sales_order.recognized_amount) COMMENT = 'Net revenue: gross minus discount, only for statuses the revenue rule counts',
    sales_order.order_count AS COUNT(sales_order.order_key)
  )
  COMMENT = 'Shared revenue layer: the single definition of net revenue'
  AI_SQL_GENERATION 'Net revenue always means the net_revenue metric. Round currency to whole dollars.';

-- Finance imports everything and adds its own cost table and gross margin.
CREATE SEMANTIC VIEW IF NOT EXISTS SV_FINANCE
  IMPORTS (SV_CORE_REVENUE)
  TABLES (order_cost AS ORDER_COST PRIMARY KEY (ORDER_ID))
  RELATIONSHIPS (cost_to_order AS order_cost (ORDER_ID) REFERENCES sales_order)
  FACTS (order_cost.cost_amount AS COST_AMOUNT)
  METRICS (
    order_cost.recognized_cost AS SUM(IFF(sales_order.recognized_amount > 0, order_cost.cost_amount, 0)),
    order_cost.gross_margin AS sales_order.net_revenue - order_cost.recognized_cost COMMENT = 'Net revenue minus cost of recognized orders'
  )
  COMMENT = 'Finance view: imports the shared revenue layer, adds cost and margin';

-- Sales imports only what it needs and adds a local metric on the imported entity.
CREATE SEMANTIC VIEW IF NOT EXISTS SV_SALES
  IMPORTS (SV_CORE_REVENUE
    DIMENSIONS (customer.region, sales_order.order_quarter)
    METRICS (sales_order.net_revenue, sales_order.order_count))
  METRICS (sales_order.avg_deal_size AS sales_order.net_revenue / NULLIF(sales_order.order_count, 0) COMMENT = 'Average net revenue per order')
  COMMENT = 'Sales view: selective import of region, quarter and revenue';

-- The old way: a copy-pasted view with its own (drifted) revenue rule on the raw table.
CREATE SEMANTIC VIEW IF NOT EXISTS SV_SALES_COPIED
  TABLES (
    customer AS CUSTOMER PRIMARY KEY (CUSTOMER_ID),
    sales_order AS SALES_ORDER PRIMARY KEY (ORDER_ID)
  )
  RELATIONSHIPS (order_to_customer AS sales_order (CUSTOMER_ID) REFERENCES customer)
  FACTS (sales_order.net_amount AS GROSS_AMOUNT - DISCOUNT_AMOUNT, sales_order.order_key AS ORDER_ID)
  DIMENSIONS (customer.region AS REGION, sales_order.order_quarter AS 'Q' || QUARTER(ORDER_DATE))
  METRICS (
    sales_order.net_revenue AS SUM(sales_order.net_amount) COMMENT = 'Copied last year; never picked up the revenue rule',
    sales_order.order_count AS COUNT(sales_order.order_key)
  )
  COMMENT = 'Copy-paste baseline: duplicated definitions, no imports';
