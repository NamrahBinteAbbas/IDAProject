-- =====================================================================
-- 06  Pre-aggregated summary tables (rebuilt only for the dates this load touched)
-- =====================================================================
CREATE OR REPLACE TEMP TABLE tmp_agg_from AS
SELECT affected_from AS from_d
FROM etl_run WHERE finished_at IS NULL AND affected_from IS NOT NULL
ORDER BY started_at DESC LIMIT 1;

-- one row per warehouse per day: how many medicines are in each stock status,
-- how full the warehouse is and how much money is tied up in excess stock
DELETE FROM agg_warehouse_daily WHERE SnapshotDate >= (SELECT from_d FROM tmp_agg_from);

INSERT INTO agg_warehouse_daily
SELECT p.SnapshotDateKey, p.SnapshotDate, p.WarehouseKey,
       count(*) FILTER (WHERE p.StockStatus <> 'In quarantine')         AS ActiveSKUs,
       count(*) FILTER (WHERE p.StockStatus = 'Stockout')               AS StockoutSKUs,
       count(*) FILTER (WHERE p.StockStatus = 'Below safety stock')     AS CriticalSKUs,
       count(*) FILTER (WHERE p.StockStatus = 'Below reorder point')    AS ReorderSKUs,
       count(*) FILTER (WHERE p.StockStatus = 'Healthy')                AS HealthySKUs,
       count(*) FILTER (WHERE p.StockStatus = 'Overstock')              AS OverstockSKUs,
       sum(p.OnHandPacks)                                               AS OnHandPacks,
       any_value(w.TotalCapacityPacks)                                  AS CapacityPacks,
       round(100.0 * sum(p.OnHandPacks) / nullif(any_value(w.TotalCapacityPacks), 0), 2),
       sum(p.InventoryCostValueUSD),
       sum(p.ExcessCostValueUSD),
       sum(p.NearExpiryPacks)
FROM Fact_Inventory_Position p
JOIN DimWarehouse w ON w.WarehouseKey = p.WarehouseKey
WHERE p.SnapshotDate >= (SELECT from_d FROM tmp_agg_from)
GROUP BY p.SnapshotDateKey, p.SnapshotDate, p.WarehouseKey
ORDER BY p.SnapshotDate, p.WarehouseKey;

-- FEFO compliance per warehouse per month. A pick line is one lot shipping
-- stock on one day; the flag comes from the warehouse system (FEFOComplianceFlag
-- in the DimInventoryStatus junk dimension).
DELETE FROM agg_fefo_monthly
WHERE MonthStart >= (SELECT date_trunc('month', from_d) FROM tmp_agg_from);

INSERT INTO agg_fefo_monthly
SELECT strftime(date_trunc('month', f.SnapshotDate), '%Y-%m')           AS YearMonth,
       CAST(date_trunc('month', f.SnapshotDate) AS DATE)                AS MonthStart,
       f.WarehouseKey,
       count(*)                                                         AS PickLines,
       count(*) FILTER (WHERE st.FEFOComplianceFlag = 'Y')                    AS CompliantPickLines,
       sum(f.ShippedQuantityPacks)                                      AS PacksShipped,
       sum(f.ShippedQuantityPacks) FILTER (WHERE st.FEFOComplianceFlag = 'Y') AS CompliantPacksShipped
FROM Fact_Inventory_Snapshot f
JOIN DimInventoryStatus st ON st.InventoryStatusKey = f.InventoryStatusKey
WHERE f.ShippedQuantityPacks > 0
  AND f.SnapshotDate >= (SELECT date_trunc('month', from_d) FROM tmp_agg_from)
GROUP BY ALL
ORDER BY MonthStart, f.WarehouseKey;
