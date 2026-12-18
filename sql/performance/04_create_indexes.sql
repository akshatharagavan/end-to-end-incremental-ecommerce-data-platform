
USE olist_warehouse;

-- INDEX 1:
-- Supports filtering orders by status and date.

CREATE INDEX idx_fact_orders_status_date
ON fact_orders (order_status, purchase_date_key);


-- INDEX 2:
-- Supports joins from order items to orders.
-- Create only if an equivalent order_sk index
-- does not already exist.

CREATE INDEX idx_fact_order_items_order_sk
ON fact_order_items (order_sk);


-- INDEX 3:
-- Supports category-oriented product lookups.
-- Create only if an equivalent index does not exist.

CREATE INDEX idx_dim_product_category_sk
ON dim_product (product_category_english, product_sk);


-- Refresh table statistics after index creation.

ANALYZE TABLE fact_orders;
ANALYZE TABLE fact_order_items;
ANALYZE TABLE dim_product;
