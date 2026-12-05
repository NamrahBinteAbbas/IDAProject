-- =====================================================================
-- 07  Analytical query layer: the views the BI dashboards read
--
-- Dashboard 1  Regional stockout vs overstock monitoring
--   vw_bi_stock_position_latest   every warehouse + medicine on the latest snapshot day
--   vw_bi_stock_status_daily      daily status counts, capacity and excess value per warehouse
-- Dashboard 2  Near-expiry risk matrix (30/60/90 days) and financial at-risk value
--   vw_bi_expiry_risk_lots        every lot in stock on the latest snapshot day
--   vw_bi_expiry_risk_monthly     at-risk value at each month end (trend)
-- Dashboard 3  FEFO compliance score per warehouse
--   vw_bi_fefo_compliance_monthly
-- Supporting   vw_bi_replenishment_monthly (inbound deliveries), vw_bi_refresh_info
-- =====================================================================

CREATE OR REPLACE VIEW vw_bi_stock_position_latest AS
WITH latest AS (SELECT max(SnapshotDate) AS d FROM Fact_Inventory_Position)
SELECT p.SnapshotDate,
       w.Region, w.WarehouseID, w.WarehouseName, w.WarehouseType, loc.City, loc.State,
       m.MedicineID, m.MedName, m.TherapeuticClass, m.DiseaseCategory, m.ColdChainFlag,
       p.StockStatus, p.StockStatusSort, p.StockoutRiskLevel,
       p.OnHandPacks, p.UsablePacks, p.AvailablePacks, p.QuarantinePacks, p.LotsOnHand,
       p.AvgDailyDemandPacks, p.DaysOfCover,
       p.SafetyStockPacks, p.ReorderPointPacks, p.OverstockThresholdPacks,
       p.ShortfallPacks, p.ExcessPacks, p.ProjectedStockoutDate,
       p.NearestExpiryDays, p.NearExpiryPacks,
       p.InventoryCostValueUSD, p.ExcessCostValueUSD
FROM Fact_Inventory_Position p
JOIN latest l ON p.SnapshotDate = l.d
JOIN DimWarehouse w ON w.WarehouseKey = p.WarehouseKey
JOIN DimLocation loc ON loc.LocationKey = w.LocationKey
JOIN DimMedicine m  ON m.MedicineKey = p.MedicineKey;

CREATE OR REPLACE VIEW vw_bi_stock_status_daily AS
SELECT a.SnapshotDate, d.YearMonth, d.Year, d.Quarter,
       w.Region, w.WarehouseID, w.WarehouseName, w.WarehouseType,
       a.ActiveSKUs, a.StockoutSKUs, a.CriticalSKUs, a.ReorderSKUs, a.HealthySKUs, a.OverstockSKUs,
       round(100.0 * a.StockoutSKUs  / nullif(a.ActiveSKUs, 0), 2) AS StockoutRatePct,
       round(100.0 * a.OverstockSKUs / nullif(a.ActiveSKUs, 0), 2) AS OverstockRatePct,
       a.OnHandPacks, a.CapacityPacks, a.CapacityUtilisationPct,
       a.InventoryCostValueUSD, a.ExcessCostValueUSD, a.NearExpiryPacks,
       a.SnapshotDate = (SELECT max(SnapshotDate) FROM agg_warehouse_daily) AS IsLatestSnapshot
FROM agg_warehouse_daily a
JOIN DimDate d      ON d.DateKey = a.SnapshotDateKey
JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey;

-- Projected write-off: stock is shipped FEFO, so a lot only sells once every
-- lot of the same medicine in the same warehouse that expires before it has
-- gone. Packs that cannot be sold at the current demand rate before the
-- expiry date are expected to be written off.
CREATE OR REPLACE VIEW vw_bi_expiry_risk_lots AS
WITH latest AS (SELECT max(SnapshotDate) AS d FROM Fact_Inventory_Snapshot),
lots AS (
  SELECT f.*, w.WarehouseID, m.MedicineID,
         sum(f.UsableQuantityPacks) OVER (
           PARTITION BY w.WarehouseID, m.MedicineID
           ORDER BY f.DaysRemainingShelfLife, f.WarehouseLotID
           ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)          AS PacksAheadInFEFOQueue
  FROM Fact_Inventory_Snapshot f
  JOIN latest l ON f.SnapshotDate = l.d
  JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
  JOIN DimMedicine m  ON m.MedicineKey = f.MedicineKey
  WHERE f.ClosingQuantityPacks > 0
)
SELECT l.SnapshotDate, w.Region, w.WarehouseID, w.WarehouseName,
       m.MedicineID, m.MedName, m.TherapeuticClass, m.DiseaseCategory, m.ColdChainFlag,
       l.WarehouseLotID, b.ProductionBatchID, b.BatchExpiryDate, z.StorageZoneID, z.ZoneType,
       l.DaysToExpiry, l.DaysRemainingShelfLife, l.ShelfLifeRemainingPct, l.ExpiryBucket, l.ExpiryBucketSort,
       l.ClosingQuantityPacks AS OnHandPacks, l.UsableQuantityPacks AS UsablePacks,
       l.UnitCostUSD, l.InventoryCostValueUSD, l.InventoryWholesaleValueUSD,
       l.DaysRemainingShelfLife <= (SELECT value FROM ref_inventory_policy WHERE parameter = 'expiry_risk_days')
                                                                       AS IsFinancialAtRisk,
       COALESCE(p.AvgDailyDemandPacks, 0)                               AS AvgDailyDemandPacks,
       COALESCE(l.PacksAheadInFEFOQueue, 0)                             AS PacksAheadInFEFOQueue,
       GREATEST(l.UsableQuantityPacks - GREATEST(COALESCE(p.AvgDailyDemandPacks, 0) * l.DaysRemainingShelfLife
                                                 - COALESCE(l.PacksAheadInFEFOQueue, 0), 0), 0)::INTEGER
                                                                       AS ProjectedUnsoldPacks,
       round(GREATEST(l.UsableQuantityPacks - GREATEST(COALESCE(p.AvgDailyDemandPacks, 0) * l.DaysRemainingShelfLife
                                                       - COALESCE(l.PacksAheadInFEFOQueue, 0), 0), 0)
             * l.UnitCostUSD, 2)                                        AS ProjectedWriteOffValueUSD
FROM lots l
JOIN DimWarehouse w ON w.WarehouseKey = l.WarehouseKey
JOIN DimMedicine m  ON m.MedicineKey = l.MedicineKey
LEFT JOIN DimBatch b ON b.BatchKey = l.BatchKey
LEFT JOIN DimStorageZone z ON z.StorageZoneKey = l.StorageZoneKey
LEFT JOIN Fact_Inventory_Position p
       ON p.SnapshotDate = l.SnapshotDate AND p.WarehouseKey = l.WarehouseKey AND p.MedicineKey = l.MedicineKey;

CREATE OR REPLACE VIEW vw_bi_expiry_risk_monthly AS
WITH month_end AS (
  SELECT max(SnapshotDate) AS SnapshotDate
  FROM Fact_Inventory_Snapshot
  GROUP BY date_trunc('month', SnapshotDate)
)
SELECT f.SnapshotDate, d.YearMonth, d.Year, d.Quarter,
       w.Region, w.WarehouseName, m.TherapeuticClass, m.ColdChainFlag,
       f.ExpiryBucket, f.ExpiryBucketSort,
       count(*)                       AS Lots,
       sum(f.ClosingQuantityPacks)    AS OnHandPacks,
       sum(f.InventoryCostValueUSD)   AS InventoryCostValueUSD,
       sum(f.InventoryWholesaleValueUSD) AS InventoryWholesaleValueUSD
FROM Fact_Inventory_Snapshot f
JOIN month_end me   ON me.SnapshotDate = f.SnapshotDate
JOIN DimDate d      ON d.DateKey = f.SnapshotDateKey
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
JOIN DimMedicine m  ON m.MedicineKey = f.MedicineKey
WHERE f.ClosingQuantityPacks > 0
GROUP BY ALL;

CREATE OR REPLACE VIEW vw_bi_fefo_compliance_monthly AS
SELECT a.YearMonth, a.MonthStart, year(a.MonthStart) AS Year, 'Q' || quarter(a.MonthStart) AS Quarter,
       w.Region, w.WarehouseID, w.WarehouseName,
       sum(a.PickLines)                AS PickLines,
       sum(a.CompliantPickLines)       AS CompliantPickLines,
       sum(a.PickLines) - sum(a.CompliantPickLines) AS NonCompliantPickLines,
       sum(a.PacksShipped)             AS PacksShipped,
       sum(a.CompliantPacksShipped)    AS CompliantPacksShipped,
       round(100.0 * sum(a.CompliantPickLines) / nullif(sum(a.PickLines), 0), 2)       AS FEFOCompliancePct,
       round(100.0 * sum(a.CompliantPacksShipped) / nullif(sum(a.PacksShipped), 0), 2) AS FEFOCompliancePacksPct
FROM agg_fefo_monthly a
JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
GROUP BY ALL;

CREATE OR REPLACE VIEW vw_bi_replenishment_monthly AS
SELECT d.YearMonth, d.Year, d.Quarter, w.Region, w.WarehouseName,
       m.TherapeuticClass, m.ColdChainFlag, c.CarrierName, c.TransportMode,
       count(*)                          AS ShipmentLines,
       sum(f.ShippedQuantityPacks)       AS ShippedPacks,
       sum(f.ReceivedQuantityPacks)      AS ReceivedPacks,
       sum(f.DamagedQuantityPacks + f.ShortQuantityPacks) AS LostPacks,
       count(*) FILTER (WHERE fl.OnTimeDeliveryFlag = 'Y') AS OnTimeLines,
       count(*) FILTER (WHERE fl.OTIFFlag = 'Y')           AS OTIFLines,
       round(100.0 * count(*) FILTER (WHERE fl.OTIFFlag = 'Y') / count(*), 2) AS OTIFPct,
       round(avg(f.DeliveryDelayDays), 2)            AS AvgDeliveryDelayDays,
       round(avg(f.ReleaseToReceiptDays), 2)         AS AvgReleaseToReceiptDays,
       sum(f.FreightCostUSD)             AS FreightCostUSD,
       round(sum(f.FreightCostUSD) / nullif(sum(f.ShippedQuantityPacks), 0), 4) AS FreightCostPerPackUSD
FROM Fact_Shipment f
JOIN DimShipmentFlags fl ON fl.ShipmentFlagsKey = f.ShipmentFlagsKey
JOIN DimDate d      ON d.DateKey = f.ActualDeliveryDateKey
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
JOIN DimMedicine m  ON m.MedicineKey = f.MedicineKey
JOIN DimCarrier c   ON c.CarrierKey = f.CarrierKey
GROUP BY ALL;

CREATE OR REPLACE VIEW vw_bi_refresh_info AS
SELECT (SELECT max(finished_at) FROM etl_run)                  AS LastRefreshedAt,
       (SELECT min(SnapshotDate) FROM Fact_Inventory_Snapshot) AS FirstSnapshotDate,
       (SELECT max(SnapshotDate) FROM Fact_Inventory_Snapshot) AS LatestSnapshotDate,
       (SELECT count(*) FROM Fact_Inventory_Snapshot)          AS LotSnapshotRows,
       (SELECT count(*) FROM Fact_Inventory_Position)          AS PositionRows,
       (SELECT count(*) FROM Fact_Shipment)                    AS ShipmentLines,
       (SELECT count(*) FROM Fact_Manufacturing)               AS ManufacturingBatches;
