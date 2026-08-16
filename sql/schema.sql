-- E-Commerce Analytical Warehouse Schema
-- Run this against PostgreSQL

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS curated;

-- ======================
-- STAGING TABLES
-- ======================

DROP TABLE IF EXISTS staging.customers CASCADE;
CREATE TABLE staging.customers (
    customer_id         VARCHAR(50),
    first_name          VARCHAR(100),
    last_name           VARCHAR(100),
    email               VARCHAR(150),
    phone               VARCHAR(30),
    city                VARCHAR(100),
    state               VARCHAR(100),
    country             VARCHAR(100),
    signup_date         DATE,
    ingested_at         TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

DROP TABLE IF EXISTS staging.products CASCADE;
CREATE TABLE staging.products (
    product_id          VARCHAR(50),
    product_name        VARCHAR(200),
    category            VARCHAR(100),
    subcategory         VARCHAR(100),
    brand               VARCHAR(100),
    price               DECIMAL(12,2),
    cost                DECIMAL(12,2),
    ingested_at         TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

DROP TABLE IF EXISTS staging.orders CASCADE;
CREATE TABLE staging.orders (
    order_id            VARCHAR(50),
    customer_id         VARCHAR(50),
    order_date          TIMESTAMP,
    status              VARCHAR(50),
    payment_method      VARCHAR(50),
    shipping_address    TEXT,
    total_amount        DECIMAL(12,2),
    ingested_at         TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

DROP TABLE IF EXISTS staging.order_items CASCADE;
CREATE TABLE staging.order_items (
    order_item_id       VARCHAR(50),
    order_id            VARCHAR(50),
    product_id          VARCHAR(50),
    quantity            INTEGER,
    unit_price          DECIMAL(12,2),
    discount            DECIMAL(12,2),
    ingested_at         TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ======================
-- CURATED DIMENSIONS
-- ======================

DROP TABLE IF EXISTS curated.dim_customer CASCADE;
CREATE TABLE curated.dim_customer (
    customer_sk         SERIAL PRIMARY KEY,
    customer_id         VARCHAR(50) UNIQUE NOT NULL,
    full_name           VARCHAR(200),
    email               VARCHAR(150),
    phone               VARCHAR(30),
    city                VARCHAR(100),
    state               VARCHAR(100),
    country             VARCHAR(100),
    signup_date         DATE,
    is_active           BOOLEAN DEFAULT TRUE,
    effective_from      DATE DEFAULT CURRENT_DATE,
    effective_to        DATE DEFAULT '9999-12-31',
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

DROP TABLE IF EXISTS curated.dim_product CASCADE;
CREATE TABLE curated.dim_product (
    product_sk          SERIAL PRIMARY KEY,
    product_id          VARCHAR(50) UNIQUE NOT NULL,
    product_name        VARCHAR(200),
    category            VARCHAR(100),
    subcategory         VARCHAR(100),
    brand               VARCHAR(100),
    current_price       DECIMAL(12,2),
    current_cost        DECIMAL(12,2),
    is_active           BOOLEAN DEFAULT TRUE,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

DROP TABLE IF EXISTS curated.dim_date CASCADE;
CREATE TABLE curated.dim_date (
    date_sk             INTEGER PRIMARY KEY,          -- YYYYMMDD
    full_date           DATE NOT NULL,
    day                 INTEGER,
    month               INTEGER,
    month_name          VARCHAR(20),
    quarter             INTEGER,
    year                INTEGER,
    day_of_week         INTEGER,
    day_name            VARCHAR(20),
    is_weekend          BOOLEAN
);

-- ======================
-- CURATED FACTS
-- ======================

DROP TABLE IF EXISTS curated.fact_orders CASCADE;
CREATE TABLE curated.fact_orders (
    order_sk            SERIAL PRIMARY KEY,
    order_id            VARCHAR(50) UNIQUE NOT NULL,
    customer_sk         INTEGER REFERENCES curated.dim_customer(customer_sk),
    order_date_sk       INTEGER REFERENCES curated.dim_date(date_sk),
    order_timestamp     TIMESTAMP,
    status              VARCHAR(50),
    payment_method      VARCHAR(50),
    total_amount        DECIMAL(12,2),
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

DROP TABLE IF EXISTS curated.fact_order_items CASCADE;
CREATE TABLE curated.fact_order_items (
    order_item_sk       SERIAL PRIMARY KEY,
    order_item_id       VARCHAR(50) UNIQUE NOT NULL,
    order_sk            INTEGER REFERENCES curated.fact_orders(order_sk),
    product_sk          INTEGER REFERENCES curated.dim_product(product_sk),
    quantity            INTEGER,
    unit_price          DECIMAL(12,2),
    discount_amount     DECIMAL(12,2),
    net_amount          DECIMAL(12,2),
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for performance
CREATE INDEX idx_fact_orders_customer ON curated.fact_orders(customer_sk);
CREATE INDEX idx_fact_orders_date ON curated.fact_orders(order_date_sk);
CREATE INDEX idx_fact_items_product ON curated.fact_order_items(product_sk);
CREATE INDEX idx_fact_items_order ON curated.fact_order_items(order_sk);

-- Populate dim_date for 2020-2030
INSERT INTO curated.dim_date (date_sk, full_date, day, month, month_name, quarter, year, day_of_week, day_name, is_weekend)
SELECT 
    TO_CHAR(d, 'YYYYMMDD')::INTEGER,
    d,
    EXTRACT(DAY FROM d)::INTEGER,
    EXTRACT(MONTH FROM d)::INTEGER,
    TO_CHAR(d, 'Month'),
    EXTRACT(QUARTER FROM d)::INTEGER,
    EXTRACT(YEAR FROM d)::INTEGER,
    EXTRACT(DOW FROM d)::INTEGER,
    TO_CHAR(d, 'Day'),
    EXTRACT(DOW FROM d) IN (0,6)
FROM generate_series('2020-01-01'::DATE, '2030-12-31'::DATE, '1 day'::INTERVAL) d;
