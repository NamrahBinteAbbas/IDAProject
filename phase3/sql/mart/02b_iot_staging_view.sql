-- =====================================================================
-- 02b  Cleansing view over the newly arrived IoT readings (stream pipeline)
-- =====================================================================

-- IoT readings (file 07). Staging already rejected rows that cannot be used
-- (no ID, no device, bad timestamp, impossible values), so here the rows are
-- only trimmed and typed. Timestamps come out of Postgres in UTC and are kept
-- as plain UTC timestamps.
CREATE OR REPLACE VIEW stg_iot AS
SELECT
  trim(SensorReadingID)                                      AS SensorReadingID,
  upper(trim(DeviceID))                                      AS DeviceID,
  trim(DeviceType)                                           AS DeviceType,
  trim(AssetType)                                            AS AssetType,
  NULLIF(trim(ShipmentID), '')                               AS ShipmentID,
  NULLIF(trim(SSCC18), '')                                   AS SSCC18,
  NULLIF(upper(trim(WarehouseID)), '')                       AS WarehouseID,
  NULLIF(upper(trim(StorageZoneID)), '')                     AS StorageZoneID,
  CAST(regexp_replace(EventTimestampUTC, '[+-]\d\d(:\d\d)?$', '') AS TIMESTAMP)     AS EventTimestampUTC,
  CAST(regexp_replace(IngestionTimestampUTC, '[+-]\d\d(:\d\d)?$', '') AS TIMESTAMP) AS IngestionTimestampUTC,
  TRY_CAST(EventSequenceNumber AS INTEGER)                   AS EventSequenceNumber,
  TRY_CAST(TemperatureC AS DECIMAL(5,2))                     AS TemperatureC,
  TRY_CAST(RelativeHumidityPct AS DECIMAL(5,2))              AS RelativeHumidityPct,
  TRY_CAST(Latitude AS DECIMAL(8,4))                         AS Latitude,
  TRY_CAST(Longitude AS DECIMAL(8,4))                        AS Longitude,
  CASE WHEN upper(trim(DoorOpenFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS DoorOpenFlag,
  TRY_CAST(ShockG AS DECIMAL(6,3))                           AS ShockG,
  TRY_CAST(BatteryLevelPct AS DECIMAL(5,1))                  AS BatteryLevelPct,
  TRY_CAST(SignalStrengthDbm AS SMALLINT)                    AS SignalStrengthDbm,
  TRY_CAST(StorageMinTempC AS DECIMAL(5,1))                  AS LoggerMinTempC,
  TRY_CAST(StorageMaxTempC AS DECIMAL(5,1))                  AS LoggerMaxTempC,
  TRY_CAST(MaxHumidityPct AS DECIMAL(5,1))                   AS LoggerMaxHumidityPct,
  CASE WHEN upper(trim(TemperatureBreachFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS TemperatureBreachFlag,
  CASE WHEN upper(trim(HumidityBreachFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS HumidityBreachFlag,
  CASE WHEN upper(trim(ThresholdBreachFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS ThresholdBreachFlag,
  COALESCE(NULLIF(trim(AlertSeverity), ''), 'Normal')        AS AlertSeverity,
  COALESCE(NULLIF(trim(ReadingQuality), ''), 'Valid')        AS ReadingQuality,
  TRY_CAST(DataLatencySeconds AS INTEGER)                    AS DataLatencySeconds,
  CASE WHEN upper(trim(LateArrivalFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS LateArrivalFlag,
  CAST(regexp_replace(NULLIF(emitted_at, ''), '[+-]\d\d(:\d\d)?$', '') AS TIMESTAMP) AS EmittedAtUTC,
  CAST(regexp_replace(loaded_at, '[+-]\d\d(:\d\d)?$', '') AS TIMESTAMP)          AS StagedAtUTC,
  batch_id                                                   AS LoadBatchID
FROM delta_iot
QUALIFY row_number() OVER (PARTITION BY trim(SensorReadingID) ORDER BY loaded_at) = 1;
