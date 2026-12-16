-- =====================================================================
-- 06  Fact_Sensor_Reading (stream pipeline)
--
-- One row per new reading (Transform.OLTP rules 59-62):
--   * SensorReadingID is unique: a reading that is already in the fact is
--     skipped, so a resent message never counts twice
--   * EventDateKey = YYYYMMDD, EventTimeKey = hour 0-23 of the event (UTC)
--   * DeviceKey always found (03d adds new devices first); a blank shipment,
--     warehouse or zone points to the -1 member
--   * telemetry is cast to the design types; every reading is kept, the
--     quality flag from the logger goes to DimSensorStatus
-- The allowed limits are filled in by 06b straight after this file.
-- =====================================================================

CREATE OR REPLACE TEMP TABLE tmp_new_reading AS
SELECT s.*,
       dv.DeviceKey,
       st.SensorStatusKey,
       CASE WHEN s.AssetType = 'Shipment' THEN COALESCE(sh.ShipmentKey, -1) ELSE -1 END   AS ShipmentKey,
       CASE WHEN s.AssetType = 'WarehouseZone' THEN COALESCE(w.WarehouseKey, -1) ELSE -1 END AS WarehouseKey,
       CASE WHEN s.AssetType = 'WarehouseZone' THEN COALESCE(z.StorageZoneKey, -1) ELSE -1 END AS StorageZoneKey
FROM stg_iot s
JOIN DimDevice dv ON dv.DeviceID = s.DeviceID
LEFT JOIN DimSensorStatus st
       ON st.TemperatureBreachFlag = s.TemperatureBreachFlag AND st.HumidityBreachFlag = s.HumidityBreachFlag
      AND st.ThresholdBreachFlag = s.ThresholdBreachFlag AND st.AlertSeverity = s.AlertSeverity
      AND st.ReadingQuality = s.ReadingQuality AND st.LateArrivalFlag = s.LateArrivalFlag
      AND st.DoorOpenFlag = s.DoorOpenFlag
LEFT JOIN DimShipment sh ON sh.ShipmentID = s.ShipmentID
LEFT JOIN DimWarehouse w ON w.WarehouseID = s.WarehouseID
                        AND CAST(s.EventTimestampUTC AS DATE) BETWEEN w.EffectiveFrom AND w.EffectiveTo
LEFT JOIN DimStorageZone z ON z.StorageZoneID = s.StorageZoneID
WHERE NOT EXISTS (SELECT 1 FROM Fact_Sensor_Reading f WHERE f.SensorReadingID = s.SensorReadingID);

INSERT INTO etl_rejects
SELECT 'Fact_Sensor_Reading', SensorReadingID, 'no matching sensor status combination', now()
FROM tmp_new_reading WHERE SensorStatusKey IS NULL;

INSERT INTO Fact_Sensor_Reading (
  EventDateKey, EventTimeKey, DeviceKey, ShipmentKey, WarehouseKey, StorageZoneKey,
  SensorReadingID, EventSequenceNumber, TemperatureC, RelativeHumidityPct, ShockG, BatteryLevelPct,
  SignalStrengthDbm, DataLatencySeconds, Latitude, Longitude,
  SensorStatusKey, EventTimestampUTC, AllowedMinTempC, AllowedMaxTempC, AllowedMaxHumidityPct,
  LimitSource, TempDeviationC, HumidityDeviationPct, TempOutOfRange, HumidityOutOfRange, ShockAlert,
  ExposureMinutes, EmittedAtUTC, StagedAtUTC, MartLoadedAtUTC, LoadBatchID)
SELECT CAST(strftime(EventTimestampUTC, '%Y%m%d') AS INTEGER),
       CAST(hour(EventTimestampUTC) AS SMALLINT),
       DeviceKey, ShipmentKey, WarehouseKey, StorageZoneKey,
       SensorReadingID, EventSequenceNumber, TemperatureC, RelativeHumidityPct, ShockG, BatteryLevelPct,
       SignalStrengthDbm,
       -- the design measure: how long the reading took to reach the platform
       COALESCE(DataLatencySeconds,
                CAST(date_diff('second', EventTimestampUTC, IngestionTimestampUTC) AS INTEGER)),
       Latitude, Longitude,
       SensorStatusKey, EventTimestampUTC,
       -- until 06b runs, the logger's own configured limits
       LoggerMinTempC, LoggerMaxTempC, LoggerMaxHumidityPct, 'Pending',
       0, 0, 0, 0, 0, NULL,
       EmittedAtUTC, StagedAtUTC, now()::TIMESTAMP, LoadBatchID
FROM tmp_new_reading
WHERE SensorStatusKey IS NOT NULL
ORDER BY EventTimestampUTC, DeviceKey;

-- the readings 06b has to judge: the ones just loaded
CREATE OR REPLACE TEMP TABLE tmp_limit_scope AS
SELECT f.SensorReadingKey
FROM Fact_Sensor_Reading f
WHERE f.LimitSource = 'Pending';
