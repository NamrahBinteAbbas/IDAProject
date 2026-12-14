-- =====================================================================
-- 06b  Dynamic range validation
--
-- Judges every reading in tmp_limit_scope against the limits of the
-- medicines that were actually exposed:
--   zone logger  -> the medicines stored in that zone on that day
--                   (agg_zone_stock_daily)
--   truck logger -> the medicines on that shipment (agg_shipment_cargo)
-- The allowed range is the strictest one: the highest minimum, the lowest
-- maximum and the lowest humidity limit of those medicines.
--
-- When the stock or cargo is not known, the logger's own configured limits
-- are used and LimitSource says why:
--   'Logger - empty zone'                file 04 covers that day, the zone held nothing
--   'Logger - awaiting stock data'       file 04 has not reached that day yet
--   'Logger - awaiting delivery record'  file 03 for that shipment has not arrived
-- The two "awaiting" kinds are judged again by the batch pipeline as soon
-- as the missing file arrives (scope built in mart.py), so a reading can
-- move from 'Logger - ...' to 'Medicine'.
--
-- Run by both pipelines. The stream pipeline passes the readings it has
-- just loaded; the batch pipeline passes the readings whose context changed.
-- =====================================================================

CREATE OR REPLACE TEMP TABLE tmp_limits AS
WITH coverage AS (
  SELECT max(SnapshotDate) AS stock_until FROM Fact_Inventory_Snapshot
)
SELECT f.SensorReadingKey,
       f.DeviceKey,
       f.EventTimestampUTC,
       f.TemperatureC,
       f.RelativeHumidityPct,
       f.ShockG,
       CASE
         WHEN dv.AssetType = 'WarehouseZone' AND zs.StorageZoneID IS NOT NULL AND NOT zs.IncompatibleMix
              AND zs.AllowedMaxTempC IS NOT NULL                       THEN 'Medicine'
         WHEN dv.AssetType = 'WarehouseZone' AND zs.IncompatibleMix   THEN 'Logger - incompatible stock'
         WHEN dv.AssetType = 'WarehouseZone'
              AND CAST(f.EventTimestampUTC AS DATE) <= c.stock_until  THEN 'Logger - empty zone'
         WHEN dv.AssetType = 'WarehouseZone'                          THEN 'Logger - awaiting stock data'
         WHEN sc.ShipmentID IS NOT NULL AND sc.AllowedMaxTempC IS NOT NULL THEN 'Medicine'
         ELSE 'Logger - awaiting delivery record'
       END AS NewLimitSource,
       -- without medicine limits, the limits configured on the logger (DimDevice)
       CASE WHEN dv.AssetType = 'WarehouseZone' AND zs.StorageZoneID IS NOT NULL AND NOT zs.IncompatibleMix
                 AND zs.AllowedMaxTempC IS NOT NULL THEN zs.AllowedMinTempC
            WHEN dv.AssetType = 'Shipment' AND sc.AllowedMaxTempC IS NOT NULL THEN sc.AllowedMinTempC
            ELSE COALESCE(dv.ConfiguredMinTempC, f.AllowedMinTempC) END        AS NewMinTempC,
       CASE WHEN dv.AssetType = 'WarehouseZone' AND zs.StorageZoneID IS NOT NULL AND NOT zs.IncompatibleMix
                 AND zs.AllowedMaxTempC IS NOT NULL THEN zs.AllowedMaxTempC
            WHEN dv.AssetType = 'Shipment' AND sc.AllowedMaxTempC IS NOT NULL THEN sc.AllowedMaxTempC
            ELSE COALESCE(dv.ConfiguredMaxTempC, f.AllowedMaxTempC) END        AS NewMaxTempC,
       CASE WHEN dv.AssetType = 'WarehouseZone' AND zs.StorageZoneID IS NOT NULL AND NOT zs.IncompatibleMix
                 AND zs.AllowedMaxTempC IS NOT NULL THEN zs.AllowedMaxHumidityPct
            WHEN dv.AssetType = 'Shipment' AND sc.AllowedMaxTempC IS NOT NULL THEN sc.AllowedMaxHumidityPct
            ELSE COALESCE(dv.ConfiguredMaxHumidityPct, f.AllowedMaxHumidityPct) END AS NewMaxHumidityPct
FROM tmp_limit_scope sc0
JOIN Fact_Sensor_Reading f ON f.SensorReadingKey = sc0.SensorReadingKey
JOIN DimDevice dv          ON dv.DeviceKey = f.DeviceKey
LEFT JOIN DimStorageZone z ON z.StorageZoneKey = f.StorageZoneKey AND f.StorageZoneKey <> -1
LEFT JOIN agg_zone_stock_daily zs ON zs.StorageZoneID = z.StorageZoneID
                                 AND zs.SnapshotDate = CAST(f.EventTimestampUTC AS DATE)
LEFT JOIN DimShipment sh   ON sh.ShipmentKey = f.ShipmentKey AND f.ShipmentKey <> -1
LEFT JOIN agg_shipment_cargo sc ON sc.ShipmentID = sh.ShipmentID
CROSS JOIN coverage c;

CREATE OR REPLACE TEMP TABLE tmp_judged AS
SELECT l.*,
       CAST(CASE WHEN l.TemperatureC > l.NewMaxTempC THEN l.TemperatureC - l.NewMaxTempC
                 WHEN l.TemperatureC < l.NewMinTempC THEN l.TemperatureC - l.NewMinTempC
                 ELSE 0 END AS DECIMAL(5,2))                                       AS NewTempDeviationC,
       CAST(GREATEST(COALESCE(l.RelativeHumidityPct - l.NewMaxHumidityPct, 0), 0) AS DECIMAL(5,2)) AS NewHumidityDeviationPct,
       CAST(COALESCE(l.ShockG >= {{shock_major_g}}, FALSE) AS SMALLINT)            AS NewShockAlert
FROM tmp_limits l;

-- devices whose readings were judged differently than before: their hourly
-- exposure and excursions are rebuilt from the earliest changed reading
INSERT INTO etl_sensor_affected
SELECT j.DeviceKey, min(j.EventTimestampUTC)
FROM tmp_judged j
JOIN Fact_Sensor_Reading f ON f.SensorReadingKey = j.SensorReadingKey
WHERE f.LimitSource = 'Pending'
   OR f.LimitSource IS DISTINCT FROM j.NewLimitSource
   OR f.AllowedMinTempC IS DISTINCT FROM j.NewMinTempC
   OR f.AllowedMaxTempC IS DISTINCT FROM j.NewMaxTempC
   OR f.AllowedMaxHumidityPct IS DISTINCT FROM j.NewMaxHumidityPct
   OR f.TempDeviationC IS DISTINCT FROM j.NewTempDeviationC
   OR f.HumidityDeviationPct IS DISTINCT FROM j.NewHumidityDeviationPct
   OR f.ShockAlert IS DISTINCT FROM j.NewShockAlert
GROUP BY j.DeviceKey;

UPDATE Fact_Sensor_Reading SET
  AllowedMinTempC       = j.NewMinTempC,
  AllowedMaxTempC       = j.NewMaxTempC,
  AllowedMaxHumidityPct = j.NewMaxHumidityPct,
  LimitSource           = j.NewLimitSource,
  TempDeviationC        = j.NewTempDeviationC,
  HumidityDeviationPct  = j.NewHumidityDeviationPct,
  TempOutOfRange        = CAST(j.NewTempDeviationC <> 0 AS SMALLINT),
  HumidityOutOfRange    = CAST(j.NewHumidityDeviationPct > 0 AS SMALLINT),
  ShockAlert            = j.NewShockAlert
FROM tmp_judged j
WHERE Fact_Sensor_Reading.SensorReadingKey = j.SensorReadingKey
  AND (Fact_Sensor_Reading.LimitSource = 'Pending'
    OR Fact_Sensor_Reading.LimitSource IS DISTINCT FROM j.NewLimitSource
    OR Fact_Sensor_Reading.AllowedMinTempC IS DISTINCT FROM j.NewMinTempC
    OR Fact_Sensor_Reading.AllowedMaxTempC IS DISTINCT FROM j.NewMaxTempC
    OR Fact_Sensor_Reading.AllowedMaxHumidityPct IS DISTINCT FROM j.NewMaxHumidityPct
    OR Fact_Sensor_Reading.TempDeviationC IS DISTINCT FROM j.NewTempDeviationC
    OR Fact_Sensor_Reading.HumidityDeviationPct IS DISTINCT FROM j.NewHumidityDeviationPct
    OR Fact_Sensor_Reading.ShockAlert IS DISTINCT FROM j.NewShockAlert);
