-- RisingWave CDC Demo: Schema and Materialized View Setup
-- Run this SQL via: psql -h localhost -p 4566 -d dev -U root -f sql/schema_and_mv.sql

-- ============================================
-- Step 1: Create Kafka Sources
-- ============================================

-- Source for customers topic
CREATE SOURCE customers_source (
    cus_id VARCHAR,
    name VARCHAR,
    phone VARCHAR,
    event_time TIMESTAMPTZ
) WITH (
    connector = 'kafka',
    topic = 'customers',
    properties.bootstrap.server = 'broker:29092',
    scan.startup.mode = 'earliest'
) FORMAT PLAIN ENCODE JSON;

-- Source for orders topic
CREATE SOURCE orders_source (
    ord_id VARCHAR,
    cus_id VARCHAR,
    product_id VARCHAR,
    quantity INTEGER,
    amount DECIMAL,
    producer_ts_ms BIGINT,
    event_time TIMESTAMPTZ
) WITH (
    connector = 'kafka',
    topic = 'orders',
    properties.bootstrap.server = 'broker:29092',
    scan.startup.mode = 'earliest'
) FORMAT PLAIN ENCODE JSON;

-- ============================================
-- Step 2: Create Materialized View - Customers Table
-- ============================================

DROP MATERIALIZED VIEW IF EXISTS customers_table CASCADE;
CREATE MATERIALIZED VIEW customers_table AS
SELECT 
    cus_id,
    name,
    phone,
    event_time
FROM customers_source;

-- ============================================
-- Step 3: Create Materialized View - Orders with Customer Join
-- ============================================

DROP MATERIALIZED VIEW IF EXISTS orders_with_customers CASCADE;
CREATE MATERIALIZED VIEW orders_with_customers AS
SELECT 
    o.ord_id,
    o.cus_id,
    c.name AS customer_name,
    c.phone AS customer_phone,
    o.product_id,
    o.quantity,
    o.amount,
    o.producer_ts_ms,
    o.event_time AS order_time
FROM orders_source o
LEFT JOIN customers_table c
ON o.cus_id = c.cus_id;

-- ============================================
-- Step 4: Create Materialized View - Aggregations
-- ============================================

DROP MATERIALIZED VIEW IF EXISTS customer_order_stats CASCADE;
CREATE MATERIALIZED VIEW customer_order_stats AS
SELECT 
    cus_id,
    customer_name,
    COUNT(*) AS total_orders,
    SUM(amount) AS total_revenue,
    AVG(amount) AS avg_order_value,
    MAX(order_time) AS last_order_time
FROM orders_with_customers
WHERE cus_id IS NOT NULL
GROUP BY cus_id, customer_name;

DROP MATERIALIZED VIEW IF EXISTS global_stats CASCADE;
CREATE MATERIALIZED VIEW global_stats AS
SELECT 
    COUNT(*) AS total_orders,
    SUM(amount) AS total_revenue,
    AVG(amount) AS avg_order_value,
    COUNT(DISTINCT cus_id) AS unique_customers
FROM orders_with_customers
WHERE cus_id IS NOT NULL;
