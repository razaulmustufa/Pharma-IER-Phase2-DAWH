SELECT batch_id, period_start, period_end, manufacturing_rows, delivery_rows, snapshot_rows, status FROM ops.refresh_log ORDER BY batch_id;
SELECT (SELECT COUNT(*) FROM mart.fact_manufacturing) AS manufacturing, (SELECT COUNT(*) FROM mart.fact_delivery) AS delivery, (SELECT COUNT(*) FROM mart.fact_inventory_snapshot) AS inventory;
