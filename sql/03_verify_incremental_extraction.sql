USE olist_source;

-- Check current watermark
SELECT *
FROM pipeline_watermarks;

-- Check change-log events
SELECT
    COUNT(*) AS total_events,
    MIN(change_id) AS first_change_id,
    MAX(change_id) AS last_change_id
FROM source_change_log
WHERE entity_type = 'orders';

-- Check the simulation batch
SELECT
    operation,
    COUNT(*) AS event_count
FROM source_change_log
WHERE batch_id = 'PHASE4_BATCH_001'
GROUP BY operation;