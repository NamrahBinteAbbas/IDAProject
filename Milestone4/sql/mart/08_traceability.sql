-- =====================================================================
-- 08  Fact_Lot_Traceability (accumulating snapshot, rebuilt on every load)
--
-- One row per warehouse lot. A lot is exactly one shipment line received
-- into one zone (checked on the data: 964 lots, 964 shipment lines, every
-- lot stays in one zone), so the chain is
--     batch (02) -> plant -> truck + carrier (03, 07) -> warehouse -> zone (04, 07)
-- and the row carries the dates of every step and the conditions the packs
-- saw on the way: in the truck (the shipment's GPS logger) and in storage
-- (the zone logger, from the day the lot arrived until it left).
-- =====================================================================

CREATE OR REPLACE TEMP TABLE tmp_lot AS
SELECT WarehouseLotID,
       arg_min(MedicineKey, SnapshotDate)                    AS MedicineKey,
       arg_min(BatchKey, SnapshotDate)                       AS BatchKey,
       arg_min(InboundShipmentKey, SnapshotDate)             AS ShipmentKey,
       arg_min(InboundShipmentLineNumber, SnapshotDate)      AS ShipmentLineNumber,
       arg_max(WarehouseKey, SnapshotDate)                   AS WarehouseKey,
       arg_max(StorageZoneKey, SnapshotDate)                 AS StorageZoneKey,
       min(SnapshotDate)                                     AS FirstStockDate,
       min(CASE WHEN AvailableQuantityPacks > 0 THEN SnapshotDate END) AS AvailableDate,
       max(SnapshotDate)                                     AS LastSnapshotDate,
       arg_max(ClosingQuantityPacks, SnapshotDate)           AS CurrentOnHandPacks,
       sum(ReceivedQuantityPacks)                            AS ReceivedPacks,
       sum(ShippedQuantityPacks)                             AS PacksShippedOut,
       sum(ExpiredQuantityPacks)                             AS PacksExpired,
       count(*) FILTER (WHERE QuarantineQuantityPacks > 0)   AS QuarantineDays
FROM Fact_Inventory_Snapshot
GROUP BY WarehouseLotID;

-- conditions in the truck, per shipment
CREATE OR REPLACE TEMP TABLE tmp_transit AS
SELECT h.ShipmentKey,
       sum(h.ReadingsTaken)               AS Readings,
       min(h.MinTempC)                    AS MinTempC,
       max(h.MaxTempC)                    AS MaxTempC,
       sum(h.MKTSumExp)                   AS MKTSumExp,
       sum(h.MinutesMonitored)            AS Minutes,
       sum(h.MinutesOutOfRange)           AS MinutesOutOfRange,
       max(h.MaxShockG)                   AS MaxShockG,
       sum(h.ShockAlertReadings)          AS ShockAlerts
FROM Fact_Thermal_Exposure_Hourly h
WHERE h.ShipmentKey <> -1
GROUP BY h.ShipmentKey;

-- conditions in each zone per day (a small rollup of the hourly fact)
CREATE OR REPLACE TEMP TABLE tmp_zone_day AS
SELECT h.StorageZoneKey, d.FullDate,
       sum(h.ReadingsTaken)      AS Readings,
       min(h.MinTempC)           AS MinTempC,
       max(h.MaxTempC)           AS MaxTempC,
       sum(h.MKTSumExp)          AS MKTSumExp,
       sum(h.MinutesMonitored)   AS Minutes,
       sum(h.MinutesOutOfRange)  AS MinutesOutOfRange
FROM Fact_Thermal_Exposure_Hourly h
JOIN DimDate d ON d.DateKey = h.EventDateKey
WHERE h.StorageZoneKey <> -1
GROUP BY h.StorageZoneKey, d.FullDate;

CREATE OR REPLACE TEMP TABLE tmp_storage AS
SELECT l.WarehouseLotID,
       sum(z.Readings)            AS Readings,
       min(z.MinTempC)            AS MinTempC,
       max(z.MaxTempC)            AS MaxTempC,
       sum(z.MKTSumExp)           AS MKTSumExp,
       sum(z.Minutes)             AS Minutes,
       sum(z.MinutesOutOfRange)   AS MinutesOutOfRange
FROM tmp_lot l
JOIN tmp_zone_day z ON z.StorageZoneKey = l.StorageZoneKey
                   AND z.FullDate BETWEEN l.FirstStockDate AND l.LastSnapshotDate
GROUP BY l.WarehouseLotID;

-- temperature and humidity excursions the lot was exposed to: its truck's,
-- and its zone's while it was there. Shocks are handling events, not cold
-- chain breaks: they are kept in the Transit shock columns and do not set
-- the cold chain status.
CREATE OR REPLACE TEMP TABLE tmp_lot_excursion AS
SELECT l.WarehouseLotID, count(*) AS Excursions, max(e.SeveritySort) AS WorstSort
FROM tmp_lot l
JOIN Fact_Excursion_Event e
  ON e.ExcursionType <> 'Shock' AND
   ((e.ShipmentKey = l.ShipmentKey AND l.ShipmentKey <> -1)
  OR (e.StorageZoneKey = l.StorageZoneKey AND l.StorageZoneKey <> -1
      AND CAST(e.StartUTC AS DATE) <= l.LastSnapshotDate
      AND CAST(e.EndUTC AS DATE) >= l.FirstStockDate))
GROUP BY l.WarehouseLotID;

DELETE FROM Fact_Lot_Traceability;
INSERT INTO Fact_Lot_Traceability
SELECT l.WarehouseLotID,
       l.MedicineKey, l.BatchKey,
       COALESCE(fs.PlantKey, -1), l.ShipmentKey, COALESCE(fs.CarrierKey, -1),
       l.WarehouseKey, l.StorageZoneKey,
       CAST(strftime(b.ReleaseDate, '%Y%m%d') AS INTEGER),
       fs.DispatchDateKey, fs.ActualDeliveryDateKey,
       CAST(strftime(l.FirstStockDate, '%Y%m%d') AS INTEGER),
       CAST(strftime(l.AvailableDate, '%Y%m%d') AS INTEGER),
       CAST(strftime(l.LastSnapshotDate, '%Y%m%d') AS INTEGER),
       CASE WHEN l.CurrentOnHandPacks = 0 THEN CAST(strftime(l.LastSnapshotDate, '%Y%m%d') AS INTEGER) END,
       l.ShipmentLineNumber,
       fs.ShippedQuantityPacks, l.ReceivedPacks, fs.DamagedQuantityPacks,
       l.CurrentOnHandPacks, l.PacksShippedOut, l.PacksExpired,
       CAST(l.FirstStockDate - b.ReleaseDate AS INTEGER)                     AS ReleaseToStockDays,
       l.QuarantineDays,
       CAST(l.LastSnapshotDate - l.FirstStockDate AS INTEGER) + 1             AS StorageDays,
       fs.TransitHours,
       COALESCE(t.Readings, 0),
       t.MinTempC, t.MaxTempC,
       round({{mkt_delta_h_over_r}} / -ln(t.MKTSumExp / nullif(t.Minutes, 0)) - 273.15, 2),
       t.MinutesOutOfRange, t.MaxShockG, t.ShockAlerts,
       CASE WHEN z.HasLogger THEN 'Y' ELSE 'N' END,
       COALESCE(s.Readings, 0),
       s.MinTempC, s.MaxTempC,
       round({{mkt_delta_h_over_r}} / -ln(s.MKTSumExp / nullif(s.Minutes, 0)) - 273.15, 2),
       s.MinutesOutOfRange,
       COALESCE(x.Excursions, 0),
       CASE x.WorstSort WHEN 3 THEN 'Critical' WHEN 2 THEN 'Major' WHEN 1 THEN 'Minor' END,
       CASE WHEN COALESCE(t.Readings, 0) = 0 AND COALESCE(s.Readings, 0) = 0 THEN 'Not monitored'
            WHEN x.WorstSort = 3 THEN 'Quarantine review'
            WHEN x.WorstSort = 2 THEN 'Review required'
            WHEN x.WorstSort = 1 THEN 'Minor excursion'
            ELSE 'Intact' END                                                 AS ColdChainStatus,
       b.CostPerReleasedPackUSD,
       round(l.CurrentOnHandPacks * b.CostPerReleasedPackUSD, 2),
       CASE WHEN x.WorstSort >= 2 THEN round(l.CurrentOnHandPacks * b.CostPerReleasedPackUSD, 2) ELSE 0 END
FROM tmp_lot l
JOIN DimBatch b        ON b.BatchKey = l.BatchKey
JOIN DimStorageZone z  ON z.StorageZoneKey = l.StorageZoneKey
LEFT JOIN Fact_Shipment fs ON fs.ShipmentKey = l.ShipmentKey AND fs.ShipmentLineNumber = l.ShipmentLineNumber
LEFT JOIN tmp_transit t    ON t.ShipmentKey = l.ShipmentKey
LEFT JOIN tmp_storage s    ON s.WarehouseLotID = l.WarehouseLotID
LEFT JOIN tmp_lot_excursion x ON x.WarehouseLotID = l.WarehouseLotID
ORDER BY l.FirstStockDate, l.WarehouseLotID;
