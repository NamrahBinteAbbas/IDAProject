-- =====================================================================
-- 05  Cold chain context (batch pipeline, after the batch facts)
--
-- What medicines were in each zone on each day, and on each truck, with the
-- strictest storage limits among them. This is what makes the range check
-- "dynamic": a reading is judged against the limits of the medicines that
-- were actually exposed, not a fixed number.
-- Both tables are small (zones x days, one row per shipment), so they are
-- rebuilt in full on every batch load; that also picks up late corrections.
-- =====================================================================

-- ------------------------------------------------- agg_zone_stock_daily
-- A lot counts as stored in the zone on a day when it had stock at the start
-- or at the end of that day.
CREATE OR REPLACE TEMP TABLE tmp_zone_stock AS
SELECT z.StorageZoneID,
       f.SnapshotDate,
       count(*)                                                AS Lots,
       count(DISTINCT m.MedicineID)                            AS Medicines,
       count(DISTINCT CASE WHEN r.ColdChainFlag = 'Y' THEN m.MedicineID END) AS ColdChainMedicines,
       sum(f.ClosingQuantityPacks)                             AS OnHandPacks,
       sum(f.InventoryCostValueUSD)                            AS StockValueUSD,
       max(r.StorageMinTempC)                                  AS AllowedMinTempC,
       min(r.StorageMaxTempC)                                  AS AllowedMaxTempC,
       min(r.MaxHumidityPct)                                   AS AllowedMaxHumidityPct
FROM Fact_Inventory_Snapshot f
JOIN DimStorageZone z ON z.StorageZoneKey = f.StorageZoneKey
JOIN DimMedicine m    ON m.MedicineKey = f.MedicineKey
LEFT JOIN ref_medicine_storage r ON r.MedicineID = m.MedicineID
WHERE f.OpeningQuantityPacks > 0 OR f.ClosingQuantityPacks > 0
GROUP BY z.StorageZoneID, f.SnapshotDate;

DELETE FROM agg_zone_stock_daily;
INSERT INTO agg_zone_stock_daily
SELECT StorageZoneID, SnapshotDate, Lots, Medicines, ColdChainMedicines, OnHandPacks, StockValueUSD,
       AllowedMinTempC, AllowedMaxTempC, AllowedMaxHumidityPct,
       -- e.g. a cold chain vaccine stored with an ambient tablet: no
       -- temperature satisfies both, which is itself a finding
       COALESCE(AllowedMinTempC > AllowedMaxTempC, FALSE) AS IncompatibleMix
FROM tmp_zone_stock
ORDER BY StorageZoneID, SnapshotDate;

-- --------------------------------------------------- agg_shipment_cargo
DELETE FROM agg_shipment_cargo;
INSERT INTO agg_shipment_cargo
SELECT s.ShipmentID,
       f.ShipmentKey,
       arg_min(f.CarrierKey, f.ShipmentLineNumber),
       arg_min(f.PlantKey, f.ShipmentLineNumber),
       arg_min(f.WarehouseKey, f.ShipmentLineNumber),
       min(dd.FullDate),
       max(ad.FullDate),
       max(f.TransitHours),
       count(*),
       count(DISTINCT m.MedicineID),
       max(fl.ColdChainRequiredFlag),
       sum(f.ShippedQuantityPacks),
       sum(f.ShippedQuantityPacks * COALESCE(b.CostPerReleasedPackUSD, 0)),
       max(r.StorageMinTempC),
       min(r.StorageMaxTempC),
       min(r.MaxHumidityPct)
FROM Fact_Shipment f
JOIN DimShipment s        ON s.ShipmentKey = f.ShipmentKey
JOIN DimMedicine m        ON m.MedicineKey = f.MedicineKey
JOIN DimBatch b           ON b.BatchKey = f.BatchKey
JOIN DimShipmentFlags fl  ON fl.ShipmentFlagsKey = f.ShipmentFlagsKey
LEFT JOIN DimDate dd      ON dd.DateKey = f.DispatchDateKey
LEFT JOIN DimDate ad      ON ad.DateKey = f.ActualDeliveryDateKey
LEFT JOIN ref_medicine_storage r ON r.MedicineID = m.MedicineID
GROUP BY s.ShipmentID, f.ShipmentKey
ORDER BY s.ShipmentID;
