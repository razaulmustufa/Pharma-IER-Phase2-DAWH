-- inventory_by_warehouse
WITH day AS (SELECT MAX(snapshot_date) AS d FROM mart.fact_inventory_snapshot),
x AS (SELECT warehouse_key, SUM(closing_quantity_packs) AS closing, SUM(available_quantity_packs) AS available,
MAX(warehouse_total_capacity_packs) AS capacity FROM mart.fact_inventory_snapshot, day WHERE snapshot_date=d GROUP
BY warehouse_key)
SELECT w.warehouse_name, closing, available, capacity, ROUND(100.0*closing/NULLIF(capacity,0),2) AS utilization_pct
FROM x JOIN mart.dim_warehouse w USING (warehouse_key) ORDER BY closing DESC;

-- expiry_risk_matrix
SELECT w.warehouse_name, CASE WHEN f.days_to_expiry<0 THEN 'Expired' WHEN f.days_to_expiry<=30 THEN '0-30' WHEN
f.days_to_expiry<=60 THEN '31-60' WHEN f.days_to_expiry<=90 THEN '61-90' ELSE '90+' END AS expiry_band,
SUM(f.closing_quantity_packs) AS packs, SUM(f.closing_value_usd) AS cost_at_risk_usd, COUNT(*) FILTER (WHERE
f.unit_cost_usd IS NULL AND f.closing_quantity_packs>0) AS unvalued_lots
FROM mart.fact_inventory_snapshot f JOIN mart.dim_warehouse w USING (warehouse_key)
WHERE f.snapshot_date=(SELECT MAX(snapshot_date) FROM mart.fact_inventory_snapshot) GROUP BY 1,2 ORDER BY 1,2;

-- fefo_by_warehouse
SELECT w.warehouse_name,
ROUND(100.0*COUNT(*) FILTER (WHERE picked_quantity_packs>0 AND fefo_compliance_flag IS TRUE)/NULLIF(COUNT(*) FILTER
(WHERE picked_quantity_packs>0 AND fefo_compliance_flag IS NOT NULL),0),2) AS fefo_pct,
ROUND(100.0*COUNT(*) FILTER (WHERE stockout_flag IS TRUE)/NULLIF(COUNT(stockout_flag),0),2) AS stockout_pct,
ROUND(AVG(order_picking_accuracy_pct),2) AS picking_accuracy_pct
FROM mart.fact_inventory_snapshot f JOIN mart.dim_warehouse w USING (warehouse_key) GROUP BY 1 ORDER BY fefo_pct;

-- replenishment_priority
WITH d AS (SELECT MAX(snapshot_date) AS as_of FROM mart.fact_inventory_snapshot),
a AS (SELECT warehouse_key, medicine_key, SUM(available_quantity_packs) AS available FROM
mart.fact_inventory_snapshot,d WHERE snapshot_date=as_of GROUP BY 1,2),
b AS (SELECT warehouse_key, medicine_key, SUM(shipped_quantity_packs)/30.0 AS daily_rate FROM
mart.fact_inventory_snapshot,d WHERE snapshot_date BETWEEN as_of-29 AND as_of GROUP BY 1,2)
SELECT a.warehouse_key,a.medicine_key,a.available,b.daily_rate, a.available/NULLIF(b.daily_rate,0) AS days_cover,
CASE WHEN b.daily_rate>0 THEN
GREATEST(0,CEIL(b.daily_rate*(m.safety_stock_days+m.manufacturing_lead_time_days+m.reorder_review_cycle_days)-a.available))
END AS reorder_packs,
CASE WHEN b.daily_rate IS NULL OR b.daily_rate<=0 THEN 'No-rate review' WHEN
a.available/NULLIF(b.daily_rate,0)<m.safety_stock_days THEN 'At risk' WHEN
a.available/NULLIF(b.daily_rate,0)>m.safety_stock_days+m.manufacturing_lead_time_days+m.reorder_review_cycle_days
THEN 'Overstock' ELSE 'Within policy' END AS risk
FROM a LEFT JOIN b USING (warehouse_key,medicine_key) JOIN mart.dim_medicine m USING (medicine_key) ORDER BY
reorder_packs DESC NULLS LAST;

-- manufacturing_yield
SELECT d.year_number,d.month_number,SUM(f.actual_quantity_packs) actual_packs,SUM(f.released_quantity_packs)
released_packs,ROUND(100.0*SUM(f.released_quantity_packs)/NULLIF(SUM(f.actual_quantity_packs),0),2)
yield_pct,SUM(f.total_manufacturing_cost_usd) total_cost_usd FROM mart.fact_manufacturing f JOIN mart.dim_date d ON
d.date_key=f.order_date_key GROUP BY 1,2 ORDER BY 1,2;

-- inbound_performance
SELECT w.warehouse_name,COUNT(*) lines,COUNT(DISTINCT f.shipment_id) shipments,SUM(f.received_quantity_packs)
received_packs,ROUND(100.0*COUNT(*) FILTER(WHERE f.otif_flag IS TRUE)/NULLIF(COUNT(f.otif_flag),0),2)
otif_line_pct,SUM(f.freight_cost_usd)/NULLIF(SUM(f.received_quantity_packs),0) freight_per_pack FROM
mart.fact_delivery f JOIN mart.dim_warehouse w USING (warehouse_key) GROUP BY 1 ORDER BY 1;

-- daily_inventory_trend
SELECT snapshot_date,SUM(closing_quantity_packs) closing_packs,SUM(available_quantity_packs)
available_packs,SUM(expired_quantity_packs) expired_flow_packs FROM mart.fact_inventory_snapshot GROUP BY 1 ORDER
BY 1;

-- stale_positive_lots
WITH x AS (SELECT DISTINCT ON (warehouse_lot_key) warehouse_lot_key,snapshot_date,closing_quantity_packs FROM
mart.fact_inventory_snapshot ORDER BY warehouse_lot_key,snapshot_date DESC) SELECT * FROM x WHERE
closing_quantity_packs>0 AND snapshot_date<(SELECT MAX(snapshot_date) FROM mart.fact_inventory_snapshot);
