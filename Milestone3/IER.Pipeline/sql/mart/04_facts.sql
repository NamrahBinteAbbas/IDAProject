-- =====================================================================
-- 04  Fact loads (incremental; a row that is already loaded is never loaded twice)
-- =====================================================================

-- --------------------------------------------- Fact_Inventory_Snapshot
-- Rows are inserted in SnapshotDate order, so DuckDB's row groups line up
-- with snapshot dates and its min/max indexes skip whole dates on filters
-- (this is how the "partition by snapshot date" works inside DuckDB; the
-- Parquet lake copy is partitioned into one folder per date).
CREATE OR REPLACE TEMP TABLE tmp_snapshot AS
SELECT s.*,
       CAST(strftime(s.SnapshotDate, '%Y%m%d') AS INTEGER)              AS SnapshotDateKey,
       w.WarehouseKey,
       m.MedicineKey,
       b.BatchKey,
       sh.ShipmentKey                                                    AS InboundShipmentKey,
       z.StorageZoneKey,
       b.CostPerReleasedPackUSD,
       b.TotalShelfLifeDays,
       st.InventoryStatusKey,
       pr.UnitManufacturingCostUSD,
       pr.WholesalePriceUSD
FROM stg_warehouse s
LEFT JOIN DimWarehouse w ON w.WarehouseID = s.WarehouseID
                        AND s.SnapshotDate BETWEEN w.EffectiveFrom AND w.EffectiveTo
LEFT JOIN DimMedicine m  ON m.MedicineID = s.MedicineID
                        AND s.SnapshotDate BETWEEN m.EffectiveFrom AND m.EffectiveTo
LEFT JOIN DimBatch b     ON b.ProductionBatchID = s.ProductionBatchID
LEFT JOIN DimShipment sh ON sh.ShipmentID = s.InboundShipmentID
LEFT JOIN DimStorageZone z ON z.StorageZoneID = s.StorageZoneID
LEFT JOIN DimInventoryStatus st
       ON st.InventoryStatus IS NOT DISTINCT FROM s.InventoryStatus
      AND st.StockoutFlag = s.StockoutFlag
      AND st.NearExpiryFlag = s.NearExpiryFlag
      AND st.FEFOComplianceFlag = s.FEFOComplianceFlag
      AND st.CycleCountPerformedFlag = s.CycleCountPerformedFlag
      AND st.WarehouseActivityStatus IS NOT DISTINCT FROM s.WarehouseActivityStatus
LEFT JOIN ref_medicine_price pr ON pr.MedicineID = s.MedicineID
                               AND s.SnapshotDate BETWEEN pr.EffectiveFrom AND pr.EffectiveTo
WHERE s.SnapshotDate IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM Fact_Inventory_Snapshot f WHERE f.InventorySnapshotID = s.InventorySnapshotID);

-- remember which snapshot dates this load touches: the position fact and the
-- summary tables are rebuilt from the earliest of them onwards
UPDATE etl_run SET
  affected_from = LEAST(COALESCE(affected_from, DATE '9999-12-31'), (SELECT min(SnapshotDate) FROM tmp_snapshot)),
  affected_to   = GREATEST(COALESCE(affected_to, DATE '1900-01-01'), (SELECT max(SnapshotDate) FROM tmp_snapshot))
WHERE finished_at IS NULL AND (SELECT count(*) FROM tmp_snapshot) > 0;

-- a row whose medicine, batch, shipment, warehouse or zone is not in the
-- dimensions is rejected and logged (Transform.OLTP rule 54)
CREATE OR REPLACE TEMP VIEW tmp_snapshot_missing AS
SELECT InventorySnapshotID,
       CASE WHEN WarehouseKey IS NULL THEN 'no matching warehouse for the snapshot date'
            WHEN MedicineKey IS NULL THEN 'no matching medicine for the snapshot date'
            WHEN BatchKey IS NULL THEN 'batch ' || ProductionBatchID || ' not in DimBatch'
            WHEN InboundShipmentKey IS NULL THEN 'shipment ' || InboundShipmentID || ' not in DimShipment'
            WHEN StorageZoneKey IS NULL THEN 'zone ' || StorageZoneID || ' not in DimStorageZone'
            ELSE 'no matching inventory status' END AS reason
FROM tmp_snapshot
WHERE WarehouseKey IS NULL OR MedicineKey IS NULL OR BatchKey IS NULL OR InboundShipmentKey IS NULL
   OR StorageZoneKey IS NULL OR InventoryStatusKey IS NULL;

INSERT INTO etl_rejects
SELECT 'Fact_Inventory_Snapshot', InventorySnapshotID, reason, now() FROM tmp_snapshot_missing;

INSERT INTO Fact_Inventory_Snapshot (
  SnapshotDateKey, SnapshotDate, MedicineKey, BatchKey, InboundShipmentKey, WarehouseKey, StorageZoneKey,
  InventoryStatusKey, InventorySnapshotID, WarehouseLotID, InboundShipmentLineNumber, DaysToExpiry,
  OpeningQuantityPacks, ReceivedQuantityPacks, PutawayQuantityPacks, QuarantineQuantityPacks,
  AvailableQuantityPacks, ReservedQuantityPacks, PickedQuantityPacks, ShippedQuantityPacks,
  TransferInQuantityPacks, TransferOutQuantityPacks, DamagedQuantityPacks, ExpiredQuantityPacks,
  AdjustmentQuantityPacks, ClosingQuantityPacks, CycleCountVariancePacks, DockToStockHours,
  OrderPickingAccuracyPct, AllocatedBinCapacityPacks, UsableQuantityPacks, DaysRemainingShelfLife,
  ShelfLifeRemainingPct,
  ExpiryBucket, ExpiryBucketSort, UnitCostUSD, UnitWholesalePriceUSD, InventoryCostValueUSD,
  InventoryWholesaleValueUSD, LoadBatchID)
SELECT
  SnapshotDateKey, SnapshotDate, MedicineKey, BatchKey, InboundShipmentKey, WarehouseKey, StorageZoneKey,
  InventoryStatusKey, InventorySnapshotID, WarehouseLotID, InboundShipmentLineNumber,
  DaysToExpiry,
  OpeningQuantityPacks, ReceivedQuantityPacks, PutawayQuantityPacks, QuarantineQuantityPacks,
  AvailableQuantityPacks, ReservedQuantityPacks, PickedQuantityPacks, ShippedQuantityPacks,
  TransferInQuantityPacks, TransferOutQuantityPacks, DamagedQuantityPacks, ExpiredQuantityPacks,
  AdjustmentQuantityPacks, ClosingQuantityPacks, CycleCountVariancePacks, DockToStockHours,
  OrderPickingAccuracyPct, AllocatedBinCapacityPacks,
  ClosingQuantityPacks - QuarantineQuantityPacks                          AS UsableQuantityPacks,
  days_left                                                                AS DaysRemainingShelfLife,
  round(100.0 * days_left / nullif(TotalShelfLifeDays, 0), 2)              AS ShelfLifeRemainingPct,
  CASE WHEN days_left = 0  THEN 'Expired'
       WHEN days_left <= 30 THEN '0-30 days'
       WHEN days_left <= 60 THEN '31-60 days'
       WHEN days_left <= 90 THEN '61-90 days'
       WHEN days_left <= 180 THEN '91-180 days'
       ELSE 'Over 180 days' END                                            AS ExpiryBucket,
  CASE WHEN days_left = 0  THEN 0
       WHEN days_left <= 30 THEN 1
       WHEN days_left <= 60 THEN 2
       WHEN days_left <= 90 THEN 3
       WHEN days_left <= 180 THEN 4
       ELSE 5 END                                                          AS ExpiryBucketSort,
  unit_cost                                                                AS UnitCostUSD,
  WholesalePriceUSD                                                        AS UnitWholesalePriceUSD,
  round(ClosingQuantityPacks * unit_cost, 2)                               AS InventoryCostValueUSD,
  round(ClosingQuantityPacks * WholesalePriceUSD, 2)                       AS InventoryWholesaleValueUSD,
  LoadBatchID
FROM (
  -- days remaining shelf life is worked out here from the batch expiry date
  -- (a check in quality.py confirms it agrees with the source DaysToExpiry)
  SELECT *,
         GREATEST(CAST(BatchExpiryDate - SnapshotDate AS INTEGER), 0)      AS days_left,
         COALESCE(CostPerReleasedPackUSD, UnitManufacturingCostUSD)        AS unit_cost
  FROM tmp_snapshot
  WHERE InventorySnapshotID NOT IN (SELECT InventorySnapshotID FROM tmp_snapshot_missing)
) x
ORDER BY SnapshotDate, WarehouseKey, MedicineKey, WarehouseLotID;

-- -------------------------------------------------- Fact_Manufacturing
-- Accumulating snapshot: if an order is sent again (e.g. its status changed)
-- the old row is replaced by the new one. An order whose medicine, plant,
-- batch or profile cannot be found is rejected (Transform.OLTP rule 36).
DELETE FROM Fact_Manufacturing
WHERE ManufacturingOrderID IN (SELECT ManufacturingOrderID FROM stg_manufacturing);

INSERT INTO Fact_Manufacturing (OrderDateKey, PlannedStartDateKey, PlannedCompletionDateKey,
  ActualStartDateKey, ActualCompletionDateKey, QualitySampleDateKey, BatchReleaseDateKey,
  MedicineKey, PlantKey, BatchKey, MfgProfileKey, ManufacturingOrderID,
  PlannedQuantityPacks, ActualQuantityPacks, RejectedQuantityPacks, ReleasedQuantityPacks, YieldPct,
  ManufacturingLeadTimeDays, SetupHours, RunHours, DowntimeHours, DelayDays, LaborCostUSD,
  MaterialCostUSD, OverheadCostUSD, TotalManufacturingCostUSD, CostPerReleasedPackUSD)
SELECT d1.DateKey, d2.DateKey, d3.DateKey, d4.DateKey, d5.DateKey, d6.DateKey, d7.DateKey,
       m.MedicineKey, p.PlantKey, b.BatchKey, mp.MfgProfileKey,
       s.ManufacturingOrderID,
       s.PlannedQuantityPacks, s.ActualQuantityPacks, s.RejectedQuantityPacks, s.ReleasedQuantityPacks,
       s.YieldPct, s.ManufacturingLeadTimeDays, s.SetupHours, s.RunHours, s.DowntimeHours, s.DelayDays,
       s.LaborCostUSD, s.MaterialCostUSD, s.OverheadCostUSD, s.TotalManufacturingCostUSD,
       s.CostPerReleasedPackUSD
FROM stg_manufacturing s
JOIN DimMedicine m     ON m.MedicineID = s.MedicineID AND s.OrderDate BETWEEN m.EffectiveFrom AND m.EffectiveTo
JOIN DimMfgProfile mp  ON mp.DemandSignalSource IS NOT DISTINCT FROM s.DemandSignalSource
                      AND mp.PlanningRunType IS NOT DISTINCT FROM s.PlanningRunType
                      AND mp.ManufacturingPriority IS NOT DISTINCT FROM s.ManufacturingPriority
                      AND mp.DelayReason = s.DelayReason
                      AND mp.DeviationFlag = s.DeviationFlag
                      AND mp.DeviationCategory = s.DeviationCategory
                      AND mp.QualityTestStatus IS NOT DISTINCT FROM s.QualityTestStatus
                      AND mp.BatchStatus IS NOT DISTINCT FROM s.BatchStatus
JOIN DimBatch b        ON b.ProductionBatchID = s.ProductionBatchID
JOIN DimPlant p        ON p.PlantID = s.PlantID
LEFT JOIN DimDate d1   ON d1.FullDate = s.OrderDate
LEFT JOIN DimDate d2   ON d2.FullDate = s.PlannedStartDate
LEFT JOIN DimDate d3   ON d3.FullDate = s.PlannedCompletionDate
LEFT JOIN DimDate d4   ON d4.FullDate = s.ActualStartDate
LEFT JOIN DimDate d5   ON d5.FullDate = s.ActualCompletionDate
LEFT JOIN DimDate d6   ON d6.FullDate = s.QualitySampleDate
LEFT JOIN DimDate d7   ON d7.FullDate = s.BatchReleaseDate
WHERE s.ManufacturingOrderID <> ''
QUALIFY row_number() OVER (PARTITION BY s.ManufacturingOrderID ORDER BY s.OrderDate DESC) = 1
ORDER BY s.OrderDate, s.ManufacturingOrderID;

INSERT INTO etl_rejects
SELECT 'Fact_Manufacturing', s.ManufacturingOrderID, 'medicine, plant, batch or profile not found', now()
FROM stg_manufacturing s
WHERE NOT EXISTS (SELECT 1 FROM Fact_Manufacturing f WHERE f.ManufacturingOrderID = s.ManufacturingOrderID);

-- ------------------------------------------------------- Fact_Shipment
CREATE OR REPLACE TEMP TABLE tmp_shipment AS
SELECT s.*, m.MedicineKey, w.WarehouseKey, b.BatchKey, b.ReleaseDate,
       sh.ShipmentKey, COALESCE(l.LocationKey, -1) AS DestinationLocationKey,
       p.PlantKey, c.CarrierKey,
       fl.ShipmentFlagsKey,
       d1.DateKey AS DispatchDateKey, d2.DateKey AS PromisedDeliveryDateKey, d3.DateKey AS ActualDeliveryDateKey
FROM stg_delivery s
LEFT JOIN DimMedicine m  ON m.MedicineID = s.MedicineID
                        AND s.ActualDeliveryDate BETWEEN m.EffectiveFrom AND m.EffectiveTo
LEFT JOIN DimWarehouse w ON w.WarehouseID = s.WarehouseID
                        AND s.ActualDeliveryDate BETWEEN w.EffectiveFrom AND w.EffectiveTo
LEFT JOIN DimBatch b     ON b.ProductionBatchID = s.ProductionBatchID
LEFT JOIN DimShipment sh ON sh.ShipmentID = s.ShipmentID
LEFT JOIN DimLocation l  ON l.City = s.City AND l.State = s.State AND l.Country = s.Country
LEFT JOIN DimPlant p     ON p.PlantID = s.OriginPlantID
LEFT JOIN DimCarrier c   ON c.CarrierID = s.CarrierID
LEFT JOIN DimShipmentFlags fl
       ON fl.ColdChainRequiredFlag = s.ColdChainRequiredFlag AND fl.OnTimeDeliveryFlag = s.OnTimeDeliveryFlag
      AND fl.InFullDeliveryFlag = s.InFullDeliveryFlag AND fl.OTIFFlag = s.OTIFFlag
      AND fl.DeliveryExceptionReason = s.DeliveryExceptionReason
      AND fl.ShipmentStatus IS NOT DISTINCT FROM s.ShipmentStatus
      AND fl.TemperatureExcursionFlag = s.TemperatureExcursionFlag
      AND fl.ProofOfDeliveryFlag = s.ProofOfDeliveryFlag
LEFT JOIN DimDate d1     ON d1.FullDate = s.DispatchDate
LEFT JOIN DimDate d2     ON d2.FullDate = s.PromisedDeliveryDate
LEFT JOIN DimDate d3     ON d3.FullDate = s.ActualDeliveryDate
WHERE NOT EXISTS (SELECT 1 FROM Fact_Shipment f
                  JOIN DimShipment x ON x.ShipmentKey = f.ShipmentKey
                  WHERE x.ShipmentID = s.ShipmentID AND f.ShipmentLineNumber = s.ShipmentLineNumber);

-- a line whose medicine, batch, plant, warehouse or carrier is missing is
-- rejected and logged (Transform.OLTP rule 45)
INSERT INTO etl_rejects
SELECT 'Fact_Shipment', ShipmentID || '/' || ShipmentLineNumber,
       CASE WHEN MedicineKey IS NULL THEN 'no matching medicine for the delivery date'
            WHEN WarehouseKey IS NULL THEN 'no matching warehouse for the delivery date'
            WHEN BatchKey IS NULL THEN 'batch ' || ProductionBatchID || ' not in DimBatch'
            WHEN PlantKey IS NULL THEN 'plant ' || OriginPlantID || ' not in DimPlant'
            WHEN CarrierKey IS NULL THEN 'carrier ' || CarrierID || ' not in DimCarrier'
            ELSE 'no matching shipment or shipment flags' END, now()
FROM tmp_shipment
WHERE MedicineKey IS NULL OR WarehouseKey IS NULL OR BatchKey IS NULL OR PlantKey IS NULL
   OR CarrierKey IS NULL OR ShipmentKey IS NULL OR ShipmentFlagsKey IS NULL;

INSERT INTO Fact_Shipment (DispatchDateKey, PromisedDeliveryDateKey, ActualDeliveryDateKey,
  MedicineKey, BatchKey, ShipmentKey, PlantKey, WarehouseKey, DestinationLocationKey, CarrierKey,
  ShipmentFlagsKey, ShipmentLineNumber, ShippedQuantityPacks, ReceivedQuantityPacks,
  DamagedQuantityPacks, ShortQuantityPacks, DistanceMiles, TransitHours, FreightCostUSD,
  FreightCostPerPackUSD, DeliveryDelayDays, ReleaseToReceiptDays)
SELECT DispatchDateKey, PromisedDeliveryDateKey, ActualDeliveryDateKey,
       MedicineKey, BatchKey, ShipmentKey, PlantKey, WarehouseKey, DestinationLocationKey, CarrierKey,
       ShipmentFlagsKey, ShipmentLineNumber, ShippedQuantityPacks, ReceivedQuantityPacks,
       DamagedQuantityPacks, ShortQuantityPacks, DistanceMiles, TransitHours, FreightCostUSD,
       FreightCostPerPackUSD,
       CAST(ActualDeliveryDate - PromisedDeliveryDate AS INTEGER),
       CAST(ActualDeliveryDate - ReleaseDate AS INTEGER)
FROM tmp_shipment
WHERE MedicineKey IS NOT NULL AND WarehouseKey IS NOT NULL AND BatchKey IS NOT NULL AND PlantKey IS NOT NULL
  AND CarrierKey IS NOT NULL AND ShipmentKey IS NOT NULL AND ShipmentFlagsKey IS NOT NULL
ORDER BY DispatchDate, ShipmentID, ShipmentLineNumber;
