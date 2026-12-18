
USE olist_warehouse;

-- =====================================================
-- 1. CUSTOMER DIMENSION (SCD TYPE 2)
-- =====================================================

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_sk BIGINT AUTO_INCREMENT PRIMARY KEY,
    customer_id VARCHAR(100) NOT NULL,
    customer_unique_id VARCHAR(100),
    customer_zip_code_prefix VARCHAR(20),
    customer_city VARCHAR(150),
    customer_state VARCHAR(10),

    attribute_hash CHAR(64) NOT NULL,

    effective_from DATETIME NOT NULL,
    effective_to DATETIME NOT NULL,
    is_current TINYINT(1) NOT NULL DEFAULT 1,

    INDEX idx_customer_natural (customer_id),
    INDEX idx_customer_current (customer_id, is_current)
) ENGINE=InnoDB;


-- =====================================================
-- 2. PRODUCT DIMENSION (SCD TYPE 1)
-- =====================================================

CREATE TABLE IF NOT EXISTS dim_product (
    product_sk BIGINT AUTO_INCREMENT PRIMARY KEY,
    product_id VARCHAR(100) NOT NULL UNIQUE,

    product_category_name VARCHAR(150),
    product_category_english VARCHAR(150),

    product_name_length INT,
    product_description_length INT,
    product_photos_qty INT,
    product_weight_g DECIMAL(12,2),
    product_length_cm DECIMAL(12,2),
    product_height_cm DECIMAL(12,2),
    product_width_cm DECIMAL(12,2),

    INDEX idx_product_category (product_category_english)
) ENGINE=InnoDB;


-- =====================================================
-- 3. SELLER DIMENSION (SCD TYPE 1)
-- =====================================================

CREATE TABLE IF NOT EXISTS dim_seller (
    seller_sk BIGINT AUTO_INCREMENT PRIMARY KEY,
    seller_id VARCHAR(100) NOT NULL UNIQUE,

    seller_zip_code_prefix VARCHAR(20),
    seller_city VARCHAR(150),
    seller_state VARCHAR(10)
) ENGINE=InnoDB;


-- =====================================================
-- 4. DATE DIMENSION
-- =====================================================

CREATE TABLE IF NOT EXISTS dim_date (
    date_key INT PRIMARY KEY,
    full_date DATE UNIQUE,

    calendar_year INT,
    calendar_quarter INT,
    calendar_month INT,
    month_name VARCHAR(20),

    day_of_month INT,
    day_of_week INT,
    day_name VARCHAR(20),

    is_weekend TINYINT(1)
) ENGINE=InnoDB;


-- =====================================================
-- 5. ORDER FACT
-- Grain: one row per order
-- =====================================================

CREATE TABLE IF NOT EXISTS fact_orders (
    order_sk BIGINT AUTO_INCREMENT PRIMARY KEY,

    order_id VARCHAR(100) NOT NULL UNIQUE,

    customer_sk BIGINT NOT NULL,

    purchase_date_key INT NOT NULL,
    approved_date_key INT NOT NULL,
    carrier_date_key INT NOT NULL,
    delivered_date_key INT NOT NULL,
    estimated_delivery_date_key INT NOT NULL,

    order_status VARCHAR(50),

    purchase_timestamp DATETIME,
    approved_timestamp DATETIME,
    carrier_timestamp DATETIME,
    delivered_timestamp DATETIME,
    estimated_delivery_timestamp DATETIME,

    delivery_days DECIMAL(12,2),
    approval_to_carrier_days DECIMAL(12,2),

    is_delivered TINYINT(1),
    is_canceled TINYINT(1),

    CONSTRAINT fk_fact_orders_customer
        FOREIGN KEY (customer_sk)
        REFERENCES dim_customer(customer_sk),

    CONSTRAINT fk_fact_orders_purchase_date
        FOREIGN KEY (purchase_date_key)
        REFERENCES dim_date(date_key),

    CONSTRAINT fk_fact_orders_approved_date
        FOREIGN KEY (approved_date_key)
        REFERENCES dim_date(date_key),

    CONSTRAINT fk_fact_orders_carrier_date
        FOREIGN KEY (carrier_date_key)
        REFERENCES dim_date(date_key),

    CONSTRAINT fk_fact_orders_delivered_date
        FOREIGN KEY (delivered_date_key)
        REFERENCES dim_date(date_key),

    CONSTRAINT fk_fact_orders_estimated_date
        FOREIGN KEY (estimated_delivery_date_key)
        REFERENCES dim_date(date_key),

    INDEX idx_fact_orders_status (order_status)
) ENGINE=InnoDB;


-- =====================================================
-- 6. ORDER ITEM FACT
-- Grain: one row per order item
-- =====================================================

CREATE TABLE IF NOT EXISTS fact_order_items (
    order_item_sk BIGINT AUTO_INCREMENT PRIMARY KEY,

    order_sk BIGINT NOT NULL,
    order_id VARCHAR(100) NOT NULL,
    order_item_id INT NOT NULL,

    product_sk BIGINT NOT NULL,
    seller_sk BIGINT NOT NULL,

    shipping_limit_date_key INT NOT NULL,

    price DECIMAL(12,2),
    freight_value DECIMAL(12,2),
    total_item_value DECIMAL(12,2),

    quantity INT NOT NULL DEFAULT 1,

    CONSTRAINT uq_order_item
        UNIQUE (order_id, order_item_id),

    CONSTRAINT fk_items_order
        FOREIGN KEY (order_sk)
        REFERENCES fact_orders(order_sk),

    CONSTRAINT fk_items_product
        FOREIGN KEY (product_sk)
        REFERENCES dim_product(product_sk),

    CONSTRAINT fk_items_seller
        FOREIGN KEY (seller_sk)
        REFERENCES dim_seller(seller_sk),

    CONSTRAINT fk_items_shipping_date
        FOREIGN KEY (shipping_limit_date_key)
        REFERENCES dim_date(date_key),

    INDEX idx_items_order (order_id)
) ENGINE=InnoDB;
