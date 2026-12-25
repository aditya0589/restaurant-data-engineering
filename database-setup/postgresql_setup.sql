
-- ============================================================
-- RESTAURANT DATA ENGINEERING PROJECT
-- PostgreSQL Database Setup
-- Database: restaurant_db
-- Provider: Neon PostgreSQL
-- ============================================================

-- ============================================================
-- STEP 1: CREATE SOURCE TABLES
-- ============================================================

-- Restaurants table

CREATE TABLE IF NOT EXISTS public.restaurants (
    restaurant_id VARCHAR(50) PRIMARY KEY,
    name TEXT,
    city TEXT,
    country TEXT,
    address TEXT,
    opening_date DATE,
    phone TEXT
);


-- Customers table

CREATE TABLE IF NOT EXISTS public.customers (
    customer_id VARCHAR(50) PRIMARY KEY,
    name TEXT,
    email TEXT,
    phone TEXT,
    city TEXT,
    join_date DATE
);


-- Menu items table

CREATE TABLE IF NOT EXISTS public.menu_items (
    restaurant_id VARCHAR(50),
    item_id VARCHAR(50),
    name TEXT,
    category TEXT,
    price NUMERIC(10, 2),
    ingredients TEXT,
    is_vegetarian BOOLEAN,
    spice_level TEXT,
    PRIMARY KEY (restaurant_id, item_id)
);


-- Historical orders table

CREATE TABLE IF NOT EXISTS public.historical_orders (
    order_id VARCHAR(50) PRIMARY KEY,
    order_timestamp TIMESTAMP,
    restaurant_id VARCHAR(50),
    customer_id VARCHAR(50),
    order_type TEXT,
    items TEXT,
    total_amount NUMERIC(12, 2),
    payment_method TEXT,
    order_status TEXT,
    created_at TIMESTAMP
);


-- Customer reviews table

CREATE TABLE IF NOT EXISTS public.reviews (
    review_id VARCHAR(50) PRIMARY KEY,
    order_id VARCHAR(50),
    customer_id VARCHAR(50),
    restaurant_id VARCHAR(50),
    review_text TEXT,
    rating INTEGER,
    review_timestamp TIMESTAMP
);


-- ============================================================
-- STEP 2: VERIFY TABLE CREATION
-- ============================================================

SELECT
    table_schema,
    table_name
FROM information_schema.tables
WHERE table_schema = 'public'
    AND table_type = 'BASE TABLE'
ORDER BY table_name;


-- ============================================================
-- STEP 3: LOAD HISTORICAL DATA FROM CSV FILES
-- ============================================================

-- These commands must be executed using psql.
-- CSV files are stored in the AWS CloudShell home directory.
-- Each \copy command must remain on a single line.

\copy public.restaurants (restaurant_id, name, city, country, address, opening_date, phone) FROM '/home/cloudshell-user/restaurants.csv' WITH (FORMAT CSV, HEADER TRUE);

\copy public.customers (customer_id, name, email, phone, city, join_date) FROM '/home/cloudshell-user/customers.csv' WITH (FORMAT CSV, HEADER TRUE);

\copy public.menu_items (restaurant_id, item_id, name, category, price, ingredients, is_vegetarian, spice_level) FROM '/home/cloudshell-user/menu_items.csv' WITH (FORMAT CSV, HEADER TRUE);

\copy public.historical_orders (order_id, order_timestamp, restaurant_id, customer_id, order_type, items, total_amount, payment_method, order_status, created_at) FROM '/home/cloudshell-user/historical_orders.csv' WITH (FORMAT CSV, HEADER TRUE);

\copy public.reviews (review_id, order_id, customer_id, restaurant_id, review_text, rating, review_timestamp) FROM '/home/cloudshell-user/customer_reviews.csv' WITH (FORMAT CSV, HEADER TRUE);


-- ============================================================
-- STEP 4: VALIDATE SOURCE DATA
-- ============================================================

SELECT 'restaurants' AS table_name, COUNT(*) AS row_count
FROM public.restaurants

UNION ALL

SELECT 'customers', COUNT(*)
FROM public.customers

UNION ALL

SELECT 'menu_items', COUNT(*)
FROM public.menu_items

UNION ALL

SELECT 'historical_orders', COUNT(*)
FROM public.historical_orders

UNION ALL

SELECT 'reviews', COUNT(*)
FROM public.reviews;


-- Preview source records

SELECT * FROM public.restaurants LIMIT 5;

SELECT * FROM public.customers LIMIT 5;

SELECT * FROM public.menu_items LIMIT 5;

SELECT * FROM public.historical_orders LIMIT 5;

SELECT * FROM public.reviews LIMIT 5;


-- ============================================================
-- STEP 5: CREATE DATABRICKS INGESTION USER
-- ============================================================

-- Prompt for a password without displaying it.
\prompt - 'Enter a strong Databricks user password: ' db_password

CREATE ROLE databricks_user
WITH LOGIN
PASSWORD :'db_password';

\unset db_password


-- ============================================================
-- STEP 6: CONFIGURE DATABASE PERMISSIONS
-- ============================================================

-- Grant database connection permission

GRANT CONNECT
ON DATABASE restaurant_db
TO databricks_user;


-- Grant schema access

GRANT USAGE
ON SCHEMA public
TO databricks_user;


-- Grant read access to existing tables

GRANT SELECT
ON ALL TABLES IN SCHEMA public
TO databricks_user;


-- Grant read access to future tables created by the owner

ALTER DEFAULT PRIVILEGES
FOR ROLE neondb_owner
IN SCHEMA public
GRANT SELECT ON TABLES
TO databricks_user;


-- ============================================================
-- STEP 7: ADD CURSOR COLUMNS FOR INCREMENTAL INGESTION
-- ============================================================

ALTER TABLE public.restaurants
ADD COLUMN IF NOT EXISTS updated_at
TIMESTAMPTZ NOT NULL DEFAULT NOW();


ALTER TABLE public.customers
ADD COLUMN IF NOT EXISTS updated_at
TIMESTAMPTZ NOT NULL DEFAULT NOW();


ALTER TABLE public.menu_items
ADD COLUMN IF NOT EXISTS updated_at
TIMESTAMPTZ NOT NULL DEFAULT NOW();


ALTER TABLE public.historical_orders
ADD COLUMN IF NOT EXISTS updated_at
TIMESTAMPTZ NOT NULL DEFAULT NOW();


ALTER TABLE public.reviews
ADD COLUMN IF NOT EXISTS updated_at
TIMESTAMPTZ NOT NULL DEFAULT NOW();


-- ============================================================
-- STEP 8: VERIFY CURSOR COLUMNS
-- ============================================================

SELECT
    table_name,
    column_name,
    data_type,
    is_nullable,
    column_default
FROM information_schema.columns
WHERE table_schema = 'public'
    AND column_name = 'updated_at'
ORDER BY table_name;


-- Verify that no cursor values are NULL

SELECT 'restaurants' AS table_name, COUNT(*) AS null_count
FROM public.restaurants
WHERE updated_at IS NULL

UNION ALL

SELECT 'customers', COUNT(*)
FROM public.customers
WHERE updated_at IS NULL

UNION ALL

SELECT 'menu_items', COUNT(*)
FROM public.menu_items
WHERE updated_at IS NULL

UNION ALL

SELECT 'historical_orders', COUNT(*)
FROM public.historical_orders
WHERE updated_at IS NULL

UNION ALL

SELECT 'reviews', COUNT(*)
FROM public.reviews
WHERE updated_at IS NULL;


-- ============================================================
-- STEP 9: VERIFY DATABRICKS USER PERMISSIONS
-- ============================================================

SELECT
    grantee,
    table_schema,
    table_name,
    privilege_type
FROM information_schema.role_table_grants
WHERE grantee = 'databricks_user'
    AND table_schema = 'public'
ORDER BY table_name;


-- ============================================================
-- STEP 10: FINAL DATABASE VALIDATION
-- ============================================================

WITH table_counts AS (

    SELECT 'restaurants' AS table_name,
           COUNT(*) AS actual_count,
           5 AS expected_count
    FROM public.restaurants

    UNION ALL

    SELECT 'customers', COUNT(*), 500
    FROM public.customers

    UNION ALL

    SELECT 'menu_items', COUNT(*), 145
    FROM public.menu_items

    UNION ALL

    SELECT 'historical_orders', COUNT(*), 8000
    FROM public.historical_orders

    UNION ALL

    SELECT 'reviews', COUNT(*), 78
    FROM public.reviews

)

SELECT
    table_name,
    expected_count,
    actual_count,
    actual_count - expected_count AS difference,
    CASE
        WHEN actual_count = expected_count THEN 'PASSED'
        ELSE 'FAILED'
    END AS validation_status
FROM table_counts;


-- ============================================================
-- STEP 11: VERIFY TOTAL RECORD COUNT
-- ============================================================

SELECT
    (
        (SELECT COUNT(*) FROM public.restaurants) +
        (SELECT COUNT(*) FROM public.customers) +
        (SELECT COUNT(*) FROM public.menu_items) +
        (SELECT COUNT(*) FROM public.historical_orders) +
        (SELECT COUNT(*) FROM public.reviews)
    ) AS total_records;


-- ============================================================
-- END OF POSTGRESQL DATABASE SETUP
-- ============================================================
