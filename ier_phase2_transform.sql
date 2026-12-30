-- All transformation statements execute in a single transaction.
INSERT INTO mart.dim_date (date_key, full_date, year_number, quarter_number, month_number, month_name, day_of_month)
SELECT to_char(d,'YYYYMMDD')::int,d::date,extract(year from d)::int,extract(quarter from d)::int,
extract(month from d)::int,to_char(d,'Mon'),extract(day from d)::int
FROM generate_series(date '2022-01-01',date '2035-12-31',interval '1 day') d
WHERE TRUE ON CONFLICT DO NOTHING;
INSERT INTO mart.dim_medicine (medicine_key, medicine_id, internal_sku, generic_name, disease_category, therapeutic_class, cold_chain_flag, storage_min_temp_c, storage_max_temp_c, gtin14, pack_size, safety_stock_days, reorder_review_cycle_days, manufacturing_lead_time_days, minimum_remaining_shelf_life_days, unit_manufacturing_cost_usd, shelf_life_months)
SELECT k.medicine_key, NULLIF(BTRIM(s."MedicineID"), ''), NULLIF(BTRIM(s."InternalSKU"), ''), NULLIF(BTRIM(s."GenericName"), ''), NULLIF(BTRIM(s."DiseaseCategory"), ''), NULLIF(BTRIM(s."TherapeuticClass"), ''), NULLIF(BTRIM(s."ColdChainFlag"), ''), NULLIF(BTRIM(s."StorageMinTempC"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."StorageMaxTempC"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."GTIN14"), ''), NULLIF(BTRIM(s."PackSize"), '')::INTEGER, NULLIF(BTRIM(s."SafetyStockDays"), '')::INTEGER, NULLIF(BTRIM(s."ReorderReviewCycleDays"), '')::INTEGER, NULLIF(BTRIM(s."ManufacturingLeadTimeDays"), '')::INTEGER, NULLIF(BTRIM(s."MinimumRemainingShelfLifeDays"), '')::INTEGER, NULLIF(BTRIM(s."UnitManufacturingCostUSD"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."ShelfLifeMonths"), '')::INTEGER
FROM staging.master_data s JOIN phase1_medicine k ON k.medicine_id=s."MedicineID"
ON CONFLICT (medicine_id) DO UPDATE SET internal_sku=EXCLUDED.internal_sku, generic_name=EXCLUDED.generic_name, disease_category=EXCLUDED.disease_category, therapeutic_class=EXCLUDED.therapeutic_class, cold_chain_flag=EXCLUDED.cold_chain_flag, storage_min_temp_c=EXCLUDED.storage_min_temp_c, storage_max_temp_c=EXCLUDED.storage_max_temp_c, gtin14=EXCLUDED.gtin14, pack_size=EXCLUDED.pack_size, safety_stock_days=EXCLUDED.safety_stock_days, reorder_review_cycle_days=EXCLUDED.reorder_review_cycle_days, manufacturing_lead_time_days=EXCLUDED.manufacturing_lead_time_days, minimum_remaining_shelf_life_days=EXCLUDED.minimum_remaining_shelf_life_days, unit_manufacturing_cost_usd=EXCLUDED.unit_manufacturing_cost_usd, shelf_life_months=EXCLUDED.shelf_life_months;

-- Import Phase 1 locations, then allocate new Phase 2 warehouse locations above all known keys.
INSERT INTO mart.dim_location SELECT * FROM phase1_location WHERE TRUE ON CONFLICT (natural_location_key) DO NOTHING;
WITH loc AS (
 SELECT DISTINCT COALESCE(NULLIF(UPPER(BTRIM(s."DestinationCountryCode")), ''), 'UNKNOWN') || '|' || COALESCE(NULLIF(UPPER(BTRIM(s."DestinationState")), ''), 'UNKNOWN') || '|' || COALESCE(NULLIF(UPPER(BTRIM(s."DestinationCity")), ''), 'UNKNOWN') AS nk,
 UPPER(BTRIM(s."DestinationCity")) AS city, UPPER(BTRIM(s."DestinationState")) AS state,
 UPPER(BTRIM(s."DestinationCountryCode")) AS country_code
 FROM staging.manufacturer_delivery s
), new_loc AS (
 SELECT * FROM loc WHERE NOT EXISTS (SELECT 1 FROM mart.dim_location d WHERE d.natural_location_key=loc.nk)
)
INSERT INTO mart.dim_location(location_key,natural_location_key,city,state,country_code)
SELECT ((SELECT COALESCE(MAX(location_key),0) FROM mart.dim_location)+row_number() OVER (ORDER BY nk))::int,nk,city,state,country_code
FROM new_loc WHERE TRUE ON CONFLICT (natural_location_key) DO NOTHING;
INSERT INTO mart.dim_plant (plant_id, plant_name, plant_gln)
SELECT NULLIF(BTRIM(s."OriginPlantID"), ''), NULLIF(BTRIM(s."OriginPlantName"), ''), NULLIF(BTRIM(s."OriginPlantGLN"), '')
FROM (SELECT DISTINCT ON ("OriginPlantID") * FROM staging.manufacturer_delivery ORDER BY "OriginPlantID") s
ON CONFLICT (plant_id) DO NOTHING;
INSERT INTO mart.dim_warehouse (warehouse_id, warehouse_name, warehouse_gln)
SELECT NULLIF(BTRIM(s."DestinationWarehouseID"), ''), NULLIF(BTRIM(s."DestinationWarehouseName"), ''), NULLIF(BTRIM(s."DestinationWarehouseGLN"), '')
FROM (SELECT DISTINCT ON ("DestinationWarehouseID") * FROM staging.manufacturer_delivery ORDER BY "DestinationWarehouseID") s
ON CONFLICT (warehouse_id) DO NOTHING;
INSERT INTO mart.dim_carrier (carrier_id, carrier_name)
SELECT NULLIF(BTRIM(s."CarrierID"), ''), NULLIF(BTRIM(s."CarrierName"), '')
FROM (SELECT DISTINCT ON ("CarrierID") * FROM staging.manufacturer_delivery ORDER BY "CarrierID") s
ON CONFLICT (carrier_id) DO NOTHING;
INSERT INTO mart.dim_batch (production_batch_id, manufacturing_order_id, expiry_date)
SELECT NULLIF(BTRIM(s."ProductionBatchID"), ''), NULLIF(BTRIM(s."ManufacturingOrderID"), ''), NULLIF(BTRIM(s."ExpiryDate"), '')::DATE
FROM (SELECT DISTINCT ON ("ProductionBatchID") * FROM staging.manufacturing ORDER BY "ProductionBatchID") s
ON CONFLICT (production_batch_id) DO NOTHING;
INSERT INTO mart.dim_warehouse_lot (warehouse_lot_id, inbound_shipment_id, inbound_shipment_line_number)
SELECT NULLIF(BTRIM(s."WarehouseLotID"), ''), NULLIF(BTRIM(s."InboundShipmentID"), ''), NULLIF(BTRIM(s."InboundShipmentLineNumber"), '')::INTEGER
FROM (SELECT DISTINCT ON ("WarehouseLotID") * FROM staging.warehouse ORDER BY "WarehouseLotID") s
ON CONFLICT (warehouse_lot_id) DO NOTHING;

DO $$ BEGIN
IF EXISTS (SELECT 1 FROM staging.master_data s LEFT JOIN phase1_medicine k ON k.medicine_id=s."MedicineID" WHERE k.medicine_key IS NULL) THEN RAISE EXCEPTION 'Missing Phase 1 medicine key'; END IF;
IF EXISTS (SELECT 1 FROM phase1_location p JOIN mart.dim_location d ON d.location_key=p.location_key WHERE d.natural_location_key<>p.natural_location_key) THEN RAISE EXCEPTION 'Conformed location key collision'; END IF;
IF EXISTS (SELECT 1 FROM phase1_medicine p JOIN mart.dim_medicine d ON d.medicine_id=p.medicine_id WHERE d.medicine_key<>p.medicine_key) THEN RAISE EXCEPTION 'Conformed medicine key drift'; END IF;
IF EXISTS (SELECT 1 FROM staging.manufacturing GROUP BY "ProductionBatchID" HAVING COUNT(*)>1) THEN RAISE EXCEPTION 'Duplicate production batch'; END IF;
IF EXISTS (SELECT 1 FROM staging.manufacturer_delivery d LEFT JOIN staging.manufacturing m ON m."ProductionBatchID"=d."ProductionBatchID" AND m."MedicineID"=d."MedicineID" AND m."ManufacturingOrderID"=d."ManufacturingOrderID" WHERE m."ProductionBatchID" IS NULL) THEN RAISE EXCEPTION 'Delivery lineage mismatch'; END IF;
IF EXISTS (SELECT 1 FROM staging.warehouse w LEFT JOIN staging.manufacturer_delivery d ON d."ShipmentID"=w."InboundShipmentID" AND d."ShipmentLineNumber"=w."InboundShipmentLineNumber" AND d."ProductionBatchID"=w."ProductionBatchID" AND d."MedicineID"=w."MedicineID" AND d."DestinationWarehouseID"=w."WarehouseID" WHERE d."ShipmentID" IS NULL) THEN RAISE EXCEPTION 'Inventory lineage mismatch'; END IF;
IF EXISTS (SELECT 1 FROM staging.warehouse w WHERE w."ClosingQuantityPacks"::bigint <> w."OpeningQuantityPacks"::bigint+w."ReceivedQuantityPacks"::bigint+w."TransferInQuantityPacks"::bigint-w."ShippedQuantityPacks"::bigint-w."TransferOutQuantityPacks"::bigint-w."DamagedQuantityPacks"::bigint-w."ExpiredQuantityPacks"::bigint+w."AdjustmentQuantityPacks"::bigint) THEN RAISE EXCEPTION 'Inventory balance mismatch'; END IF;
END $$;
INSERT INTO mart.fact_manufacturing (manufacturing_order_id, medicine_key, plant_key, batch_key, order_date_key, planned_start_date_key, planned_completion_date_key, actual_start_date_key, actual_completion_date_key, quality_sample_date_key, release_date_key, expiry_date_key, planned_quantity_packs, actual_quantity_packs, rejected_quantity_packs, released_quantity_packs, standard_batch_size_packs, manufacturing_lead_time_days, setup_hours, run_hours, downtime_hours, delay_days, labor_cost_usd, material_cost_usd, overhead_cost_usd, total_manufacturing_cost_usd, cost_per_released_pack_usd, yield_pct, batch_status, quality_test_status, demand_signal_source, planning_run_type, manufacturing_priority, delay_reason, deviation_flag, deviation_category)
SELECT NULLIF(BTRIM(s."ManufacturingOrderID"), ''), m.medicine_key, p.plant_key, b.batch_key, TO_CHAR(s."OrderDate"::date,'YYYYMMDD')::integer, TO_CHAR(s."PlannedStartDate"::date,'YYYYMMDD')::integer, TO_CHAR(s."PlannedCompletionDate"::date,'YYYYMMDD')::integer, TO_CHAR(s."ActualStartDate"::date,'YYYYMMDD')::integer, TO_CHAR(s."ActualCompletionDate"::date,'YYYYMMDD')::integer, TO_CHAR(s."QualitySampleDate"::date,'YYYYMMDD')::integer, TO_CHAR(s."BatchReleaseDate"::date,'YYYYMMDD')::integer, TO_CHAR(s."ExpiryDate"::date,'YYYYMMDD')::integer, NULLIF(BTRIM(s."PlannedQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."ActualQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."RejectedQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."ReleasedQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."StandardBatchSizePacks"), '')::BIGINT, NULLIF(BTRIM(s."ManufacturingLeadTimeDays"), '')::BIGINT, NULLIF(BTRIM(s."SetupHours"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."RunHours"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."DowntimeHours"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."DelayDays"), '')::BIGINT, NULLIF(BTRIM(s."LaborCostUSD"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."MaterialCostUSD"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."OverheadCostUSD"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."TotalManufacturingCostUSD"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."CostPerReleasedPackUSD"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."YieldPct"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."BatchStatus"), ''), NULLIF(BTRIM(s."QualityTestStatus"), ''), NULLIF(BTRIM(s."DemandSignalSource"), ''), NULLIF(BTRIM(s."PlanningRunType"), ''), NULLIF(BTRIM(s."ManufacturingPriority"), ''), NULLIF(BTRIM(s."DelayReason"), ''), NULLIF(BTRIM(s."DeviationFlag"), '')::boolean, NULLIF(BTRIM(s."DeviationCategory"), '')
FROM staging.manufacturing s
JOIN mart.dim_medicine m ON m.medicine_id=s."MedicineID"
JOIN mart.dim_plant p ON p.plant_id=s."PlantID"
JOIN mart.dim_batch b ON b.production_batch_id=s."ProductionBatchID"
ON CONFLICT DO NOTHING;
INSERT INTO mart.fact_delivery (shipment_id, shipment_line_number, medicine_key, plant_key, batch_key, warehouse_key, carrier_key, location_key, dispatch_date_key, promised_date_key, actual_delivery_date_key, manufacturing_order_id, s_s_c_c18, transport_mode, cold_chain_required_flag, shipment_status, shipped_quantity_packs, received_quantity_packs, damaged_quantity_packs, short_quantity_packs, distance_miles, transit_hours, on_time_delivery_flag, in_full_delivery_flag, otif_flag, freight_cost_usd, freight_cost_per_pack_usd, seal_number, temperature_monitoring_required_flag, temperature_excursion_flag, proof_of_delivery_flag, delivery_exception_reason, e_p_c_i_s_event_type)
SELECT NULLIF(BTRIM(s."ShipmentID"), ''), NULLIF(BTRIM(s."ShipmentLineNumber"), '')::INTEGER, m.medicine_key, p.plant_key, b.batch_key, w.warehouse_key, c.carrier_key, l.location_key, TO_CHAR(s."DispatchDate"::date,'YYYYMMDD')::integer, TO_CHAR(s."PromisedDeliveryDate"::date,'YYYYMMDD')::integer, TO_CHAR(s."ActualDeliveryDate"::date,'YYYYMMDD')::integer, NULLIF(BTRIM(s."ManufacturingOrderID"), ''), NULLIF(BTRIM(s."SSCC18"), ''), NULLIF(BTRIM(s."TransportMode"), ''), NULLIF(BTRIM(s."ColdChainRequiredFlag"), '')::boolean, NULLIF(BTRIM(s."ShipmentStatus"), ''), NULLIF(BTRIM(s."ShippedQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."ReceivedQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."DamagedQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."ShortQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."DistanceMiles"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."TransitHours"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."OnTimeDeliveryFlag"), '')::boolean, NULLIF(BTRIM(s."InFullDeliveryFlag"), '')::boolean, NULLIF(BTRIM(s."OTIFFlag"), '')::boolean, NULLIF(BTRIM(s."FreightCostUSD"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."FreightCostPerPackUSD"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."SealNumber"), ''), NULLIF(BTRIM(s."TemperatureMonitoringRequiredFlag"), '')::boolean, NULLIF(BTRIM(s."TemperatureExcursionFlag"), '')::boolean, NULLIF(BTRIM(s."ProofOfDeliveryFlag"), '')::boolean, NULLIF(BTRIM(s."DeliveryExceptionReason"), ''), NULLIF(BTRIM(s."EPCISEventType"), '')
FROM staging.manufacturer_delivery s
JOIN mart.dim_medicine m ON m.medicine_id=s."MedicineID"
JOIN mart.dim_plant p ON p.plant_id=s."OriginPlantID"
JOIN mart.dim_batch b ON b.production_batch_id=s."ProductionBatchID"
JOIN mart.dim_warehouse w ON w.warehouse_id=s."DestinationWarehouseID"
JOIN mart.dim_carrier c ON c.carrier_id=s."CarrierID"
JOIN mart.dim_location l ON l.natural_location_key=COALESCE(NULLIF(UPPER(BTRIM(s."DestinationCountryCode")), ''), 'UNKNOWN') || '|' || COALESCE(NULLIF(UPPER(BTRIM(s."DestinationState")), ''), 'UNKNOWN') || '|' || COALESCE(NULLIF(UPPER(BTRIM(s."DestinationCity")), ''), 'UNKNOWN')
ON CONFLICT DO NOTHING;
INSERT INTO mart.fact_inventory_snapshot (snapshot_date, inventory_snapshot_id, medicine_key, batch_key, warehouse_key, warehouse_lot_key, location_key, snapshot_date_key, expiry_date_key, storage_zone_id, storage_condition, inventory_status, opening_quantity_packs, received_quantity_packs, putaway_quantity_packs, quarantine_quantity_packs, available_quantity_packs, reserved_quantity_packs, picked_quantity_packs, shipped_quantity_packs, transfer_in_quantity_packs, transfer_out_quantity_packs, damaged_quantity_packs, expired_quantity_packs, adjustment_quantity_packs, closing_quantity_packs, stockout_flag, near_expiry_flag, fefo_compliance_flag, cycle_count_performed_flag, cycle_count_variance_packs, dock_to_stock_hours, order_picking_accuracy_pct, allocated_bin_capacity_packs, warehouse_total_capacity_packs, warehouse_activity_status, days_to_expiry, unit_cost_usd, closing_value_usd)
SELECT NULLIF(BTRIM(s."SnapshotDate"), '')::DATE, NULLIF(BTRIM(s."InventorySnapshotID"), ''), m.medicine_key, b.batch_key, w.warehouse_key, wl.warehouse_lot_key, l.location_key, TO_CHAR(s."SnapshotDate"::date,'YYYYMMDD')::integer, TO_CHAR(s."BatchExpiryDate"::date,'YYYYMMDD')::integer, NULLIF(BTRIM(s."StorageZoneID"), ''), NULLIF(BTRIM(s."StorageCondition"), ''), NULLIF(BTRIM(s."InventoryStatus"), ''), NULLIF(BTRIM(s."OpeningQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."ReceivedQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."PutawayQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."QuarantineQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."AvailableQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."ReservedQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."PickedQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."ShippedQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."TransferInQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."TransferOutQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."DamagedQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."ExpiredQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."AdjustmentQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."ClosingQuantityPacks"), '')::BIGINT, NULLIF(BTRIM(s."StockoutFlag"), '')::boolean, NULLIF(BTRIM(s."NearExpiryFlag"), '')::boolean, NULLIF(BTRIM(s."FEFOComplianceFlag"), '')::boolean, NULLIF(BTRIM(s."CycleCountPerformedFlag"), '')::boolean, NULLIF(BTRIM(s."CycleCountVariancePacks"), '')::BIGINT, NULLIF(BTRIM(s."DockToStockHours"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."OrderPickingAccuracyPct"), '')::NUMERIC(18,4), NULLIF(BTRIM(s."AllocatedBinCapacityPacks"), '')::BIGINT, NULLIF(BTRIM(s."WarehouseTotalCapacityPacks"), '')::BIGINT, NULLIF(BTRIM(s."WarehouseActivityStatus"), ''), s."BatchExpiryDate"::date-s."SnapshotDate"::date, NULLIF(mf."CostPerReleasedPackUSD",'')::numeric(18,4), s."ClosingQuantityPacks"::bigint*NULLIF(mf."CostPerReleasedPackUSD",'')::numeric(18,4)
FROM staging.warehouse s
JOIN mart.dim_medicine m ON m.medicine_id=s."MedicineID"
JOIN mart.dim_batch b ON b.production_batch_id=s."ProductionBatchID"
JOIN mart.dim_warehouse w ON w.warehouse_id=s."WarehouseID"
JOIN mart.dim_warehouse_lot wl ON wl.warehouse_lot_id=s."WarehouseLotID"
JOIN staging.manufacturer_delivery d ON d."ShipmentID"=s."InboundShipmentID" AND d."ShipmentLineNumber"=s."InboundShipmentLineNumber"
JOIN mart.dim_location l ON l.natural_location_key=COALESCE(NULLIF(UPPER(BTRIM(d."DestinationCountryCode")), ''), 'UNKNOWN') || '|' || COALESCE(NULLIF(UPPER(BTRIM(d."DestinationState")), ''), 'UNKNOWN') || '|' || COALESCE(NULLIF(UPPER(BTRIM(d."DestinationCity")), ''), 'UNKNOWN')
JOIN staging.manufacturing mf ON mf."ProductionBatchID"=s."ProductionBatchID"
ON CONFLICT DO NOTHING;

INSERT INTO mart.inventory_id_registry (inventory_snapshot_id,snapshot_date)
SELECT inventory_snapshot_id,snapshot_date FROM mart.fact_inventory_snapshot WHERE TRUE ON CONFLICT DO NOTHING;
DO $$ BEGIN
IF (SELECT COUNT(*) FROM staging.manufacturing)<>(SELECT COUNT(*) FROM mart.fact_manufacturing) OR
(SELECT COUNT(*) FROM staging.manufacturer_delivery)<>(SELECT COUNT(*) FROM mart.fact_delivery) OR
(SELECT COUNT(*) FROM staging.warehouse)<>(SELECT COUNT(*) FROM mart.fact_inventory_snapshot) OR
(SELECT COUNT(*) FROM mart.inventory_id_registry)<>(SELECT COUNT(*) FROM mart.fact_inventory_snapshot)
THEN RAISE EXCEPTION 'Fact count mismatch: transaction rolled back'; END IF;
END $$;
ANALYZE mart.fact_manufacturing;
ANALYZE mart.fact_delivery;
ANALYZE mart.fact_inventory_snapshot;
