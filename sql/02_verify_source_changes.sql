# A. Verify new synthetic orders
USE olist_source;

SELECT *
FROM orders
WHERE order_id LIKE 'SIMPHASE4BATCH001ORDER%';

# B. Verify the change log
SELECT
    change_id,
    batch_id,
    entity_type,
    entity_id,
    operation,
    changed_at
FROM source_change_log
ORDER BY change_id;

# C. Count the operations
SELECT
    operation,
    COUNT(*) AS event_count
FROM source_change_log
WHERE batch_id = 'PHASE4_BATCH_001'
GROUP BY operation;

# D. Verify total orders
SELECT COUNT(*) AS total_orders
FROM orders;