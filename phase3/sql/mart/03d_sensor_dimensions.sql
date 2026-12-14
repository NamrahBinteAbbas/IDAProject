-- =====================================================================
-- 03d  Sensor dimensions, loaded by the stream pipeline from the new
--      IoT readings (file 07)
--
--   DimDevice         one row per logger (Type 0, interval Type 1)
--   DimSensorStatus   junk dimension of the logger's own flags
--   DimShipment       inferred member when a truck reports before its
--                     delivery record (file 03) has arrived
--   DimWarehouse      inferred member when a zone logger reports from a
--                     warehouse that file 04 has not shown yet
--   DimStorageZone    zones that have a logger (design: zones from 04 + 07)
-- =====================================================================

-- ------------------------------------------------------------ DimDevice
-- The reporting interval starts at the usual value for the asset type and is
-- corrected from the readings themselves further down.
INSERT INTO DimDevice (DeviceID, DeviceType, AssetType, ReportingIntervalMinutes)
SELECT DeviceID, arg_min(DeviceType, EventTimestampUTC), arg_min(AssetType, EventTimestampUTC),
       CASE WHEN arg_min(AssetType, EventTimestampUTC) = 'WarehouseZone' THEN 180 ELSE 30 END
FROM stg_iot s
WHERE NOT EXISTS (SELECT 1 FROM DimDevice d WHERE d.DeviceID = s.DeviceID)
GROUP BY DeviceID
ORDER BY DeviceID;

-- Type 1: the limits configured on the logger, from its latest reading
UPDATE DimDevice SET ConfiguredMinTempC = c.MinT, ConfiguredMaxTempC = c.MaxT, ConfiguredMaxHumidityPct = c.MaxRH
FROM (SELECT DeviceID, arg_max(LoggerMinTempC, EventTimestampUTC) AS MinT,
             arg_max(LoggerMaxTempC, EventTimestampUTC) AS MaxT,
             arg_max(LoggerMaxHumidityPct, EventTimestampUTC) AS MaxRH,
             max(EventTimestampUTC) AS LastSeen
      FROM stg_iot GROUP BY DeviceID) c
WHERE DimDevice.DeviceID = c.DeviceID
  AND (DimDevice.LastReadingUTC IS NULL OR c.LastSeen >= DimDevice.LastReadingUTC)
  AND (DimDevice.ConfiguredMinTempC IS DISTINCT FROM c.MinT OR DimDevice.ConfiguredMaxTempC IS DISTINCT FROM c.MaxT
       OR DimDevice.ConfiguredMaxHumidityPct IS DISTINCT FROM c.MaxRH);

-- ------------------------------------------------------ DimSensorStatus
INSERT INTO DimSensorStatus (TemperatureBreachFlag, HumidityBreachFlag, ThresholdBreachFlag,
                             AlertSeverity, ReadingQuality, LateArrivalFlag, DoorOpenFlag)
SELECT DISTINCT TemperatureBreachFlag, HumidityBreachFlag, ThresholdBreachFlag,
       AlertSeverity, ReadingQuality, LateArrivalFlag, DoorOpenFlag
FROM stg_iot s
WHERE NOT EXISTS (
  SELECT 1 FROM DimSensorStatus d
  WHERE d.TemperatureBreachFlag = s.TemperatureBreachFlag AND d.HumidityBreachFlag = s.HumidityBreachFlag
    AND d.ThresholdBreachFlag = s.ThresholdBreachFlag AND d.AlertSeverity = s.AlertSeverity
    AND d.ReadingQuality = s.ReadingQuality AND d.LateArrivalFlag = s.LateArrivalFlag
    AND d.DoorOpenFlag = s.DoorOpenFlag);

-- -------------------------------------------- inferred DimShipment rows
-- The logger knows the shipment ID and the SSCC; the seal number and the
-- delivery facts come later with file 03 (03_dimensions.sql completes the row).
INSERT INTO DimShipment (ShipmentID, SSCC18, SealNumber, IsInferred)
SELECT ShipmentID, min(SSCC18), NULL, TRUE
FROM stg_iot s
WHERE AssetType = 'Shipment' AND ShipmentID IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM DimShipment d WHERE d.ShipmentID = s.ShipmentID)
GROUP BY ShipmentID
ORDER BY ShipmentID;

-- ------------------------------------------- inferred DimWarehouse rows
INSERT INTO DimWarehouse (WarehouseID, WarehouseGLN, WarehouseName, Region, WarehouseType, LocationKey,
                          TotalCapacityPacks, EffectiveFrom, EffectiveTo, IsCurrent)
SELECT DISTINCT WarehouseID, NULL, WarehouseID, 'Unknown', 'Unknown', -1, NULL,
       DATE '2023-01-01', DATE '9999-12-31', TRUE
FROM stg_iot s
WHERE AssetType = 'WarehouseZone' AND WarehouseID IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM DimWarehouse d WHERE d.WarehouseID = s.WarehouseID);

-- ------------------------------------------------------- DimStorageZone
-- Logger zones. StorageMaxTempC comes from the logger (design rule), the
-- storage condition is written the same way file 04 writes it ('2-8 C').
CREATE OR REPLACE TEMP TABLE tmp_logger_zone AS
SELECT StorageZoneID,
       arg_min(WarehouseID, EventTimestampUTC)          AS WarehouseID,
       CAST(min(EventTimestampUTC) AS DATE)             AS FirstSeen,
       arg_max(LoggerMinTempC, EventTimestampUTC)       AS MinTempC,
       arg_max(LoggerMaxTempC, EventTimestampUTC)       AS MaxTempC
FROM stg_iot
WHERE AssetType = 'WarehouseZone' AND StorageZoneID IS NOT NULL
GROUP BY StorageZoneID;

INSERT INTO DimStorageZone (StorageZoneID, WarehouseKey, ZoneType, StorageCondition, StorageMaxTempC, HasLogger)
SELECT z.StorageZoneID,
       COALESCE(w.WarehouseKey, -1),
       CASE split_part(z.StorageZoneID, '-', 2) WHEN 'COLD' THEN 'Cold'
                                                WHEN 'AMB'  THEN 'Ambient' ELSE 'Other' END,
       CAST(CAST(z.MinTempC AS INTEGER) AS VARCHAR) || '-' || CAST(CAST(z.MaxTempC AS INTEGER) AS VARCHAR) || ' C',
       CAST(z.MaxTempC AS SMALLINT),
       TRUE
FROM tmp_logger_zone z
LEFT JOIN DimWarehouse w ON w.WarehouseID = z.WarehouseID
                        AND z.FirstSeen BETWEEN w.EffectiveFrom AND w.EffectiveTo
WHERE NOT EXISTS (SELECT 1 FROM DimStorageZone d WHERE d.StorageZoneID = z.StorageZoneID)
ORDER BY z.StorageZoneID;

-- a stock zone that now turns out to have a logger: mark it and take the
-- logger's maximum temperature (Type 1)
UPDATE DimStorageZone SET HasLogger = TRUE, StorageMaxTempC = CAST(z.MaxTempC AS SMALLINT)
FROM tmp_logger_zone z
WHERE DimStorageZone.StorageZoneID = z.StorageZoneID
  AND (NOT DimStorageZone.HasLogger OR DimStorageZone.StorageMaxTempC IS DISTINCT FROM CAST(z.MaxTempC AS SMALLINT));
