-- =====================================================================
-- 07  Thermal exposure and excursions (both pipelines)
--
-- Works only on the devices listed in etl_sensor_affected (new readings, or
-- readings judged again by 06b), from the earliest changed reading onwards.
--
-- How long a reading "lasts": a reading stands for the time until the
-- device's next reading (the usual GDP convention: an excursion lasts from
-- the first reading outside the range until the first reading back inside).
-- The gap is capped at {{max_gap_factor}} x the logger's normal interval, so a
-- logger that went quiet is not counted as hours of exposure. The device's
-- latest reading counts for one normal interval until the next one arrives.
--
--   1. DimDevice: reporting interval, first and last reading
--   2. Fact_Sensor_Reading.ExposureMinutes
--   3. Fact_Thermal_Exposure_Hourly: each reading's time is split over the
--      clock hours it covers, so every hour of a zone logger that reports
--      every 3 hours still gets a row (needed for a gap-free heatmap)
--   4. Fact_Excursion_Event: runs of consecutive readings outside the limits
-- =====================================================================

CREATE OR REPLACE TEMP TABLE tmp_aff AS
SELECT DeviceKey, min(FromUTC) AS FromUTC
FROM etl_sensor_affected
GROUP BY DeviceKey;

-- --------------------------------------------- 1. device statistics
UPDATE DimDevice SET
  ReportingIntervalMinutes = COALESCE(x.IntervalMin, DimDevice.ReportingIntervalMinutes),
  FirstReadingUTC = x.FirstTs,
  LastReadingUTC  = x.LastTs
FROM (
  SELECT DeviceKey,
         CAST(round(median(gap)) AS SMALLINT) AS IntervalMin,
         min(EventTimestampUTC) AS FirstTs,
         max(EventTimestampUTC) AS LastTs
  FROM (SELECT f.DeviceKey, f.EventTimestampUTC,
               date_diff('minute', lag(f.EventTimestampUTC) OVER (PARTITION BY f.DeviceKey ORDER BY f.EventTimestampUTC),
                         f.EventTimestampUTC) AS gap
        FROM Fact_Sensor_Reading f
        WHERE f.DeviceKey IN (SELECT DeviceKey FROM tmp_aff)) g
  GROUP BY DeviceKey
) x
WHERE DimDevice.DeviceKey = x.DeviceKey;

-- start of the work per device: the last reading BEFORE the first changed
-- one (its duration changes when a new reading arrives after it)
CREATE OR REPLACE TEMP TABLE tmp_start AS
SELECT a.DeviceKey,
       COALESCE((SELECT max(f.EventTimestampUTC) FROM Fact_Sensor_Reading f
                 WHERE f.DeviceKey = a.DeviceKey AND f.EventTimestampUTC < a.FromUTC), a.FromUTC) AS StartUTC
FROM tmp_aff a;

-- ------------------------------------------------ 2. ExposureMinutes
CREATE OR REPLACE TEMP TABLE tmp_minutes AS
SELECT f.SensorReadingKey,
       CAST(LEAST(COALESCE(date_diff('second', f.EventTimestampUTC,
                                     lead(f.EventTimestampUTC) OVER (PARTITION BY f.DeviceKey ORDER BY f.EventTimestampUTC, f.SensorReadingID)) / 60.0,
                           dv.ReportingIntervalMinutes),
                  {{max_gap_factor}} * dv.ReportingIntervalMinutes) AS DECIMAL(6,1)) AS ExposureMinutes
FROM Fact_Sensor_Reading f
JOIN tmp_start s ON s.DeviceKey = f.DeviceKey AND f.EventTimestampUTC >= s.StartUTC
JOIN DimDevice dv ON dv.DeviceKey = f.DeviceKey;

UPDATE Fact_Sensor_Reading SET ExposureMinutes = m.ExposureMinutes
FROM tmp_minutes m
WHERE Fact_Sensor_Reading.SensorReadingKey = m.SensorReadingKey
  AND Fact_Sensor_Reading.ExposureMinutes IS DISTINCT FROM m.ExposureMinutes;

-- --------------------------------------- 3. hourly thermal exposure
-- the hours to rebuild start at the hour of StartUTC; readings up to
-- {{max_gap_factor}} intervals earlier can still reach into that hour
CREATE OR REPLACE TEMP TABLE tmp_hour_from AS
SELECT s.DeviceKey, date_trunc('hour', s.StartUTC) AS HourFrom,
       date_trunc('hour', s.StartUTC) - to_minutes(CAST({{max_gap_factor}} * dv.ReportingIntervalMinutes AS BIGINT)) AS ReadFrom
FROM tmp_start s JOIN DimDevice dv ON dv.DeviceKey = s.DeviceKey;

CREATE OR REPLACE TEMP TABLE tmp_piece AS
SELECT r.*,
       h.hour_start,
       date_diff('second', GREATEST(r.EventTimestampUTC, h.hour_start),
                 LEAST(r.EndUTC, h.hour_start + INTERVAL 1 HOUR)) / 60.0 AS mins,
       date_trunc('hour', r.EventTimestampUTC) = h.hour_start               AS taken_here
FROM (
  SELECT f.*, st.DoorOpenFlag,
         f.EventTimestampUTC + to_microseconds(CAST(f.ExposureMinutes * 60000000 AS BIGINT)) AS EndUTC,
         hf.HourFrom
  FROM Fact_Sensor_Reading f
  JOIN tmp_hour_from hf ON hf.DeviceKey = f.DeviceKey AND f.EventTimestampUTC >= hf.ReadFrom
  JOIN DimSensorStatus st ON st.SensorStatusKey = f.SensorStatusKey
  WHERE f.ExposureMinutes > 0
) r,
LATERAL (SELECT unnest(generate_series(date_trunc('hour', r.EventTimestampUTC),
                                       date_trunc('hour', r.EndUTC - INTERVAL 1 SECOND),
                                       INTERVAL 1 HOUR)) AS hour_start) h
WHERE h.hour_start >= r.HourFrom;

DELETE FROM Fact_Thermal_Exposure_Hourly
WHERE EXISTS (SELECT 1 FROM tmp_hour_from h
              WHERE h.DeviceKey = Fact_Thermal_Exposure_Hourly.DeviceKey
                AND Fact_Thermal_Exposure_Hourly.HourStartUTC >= h.HourFrom);

INSERT INTO Fact_Thermal_Exposure_Hourly
SELECT CAST(strftime(hour_start, '%Y%m%d') AS INTEGER)                    AS EventDateKey,
       CAST(hour(hour_start) AS SMALLINT)                                 AS EventTimeKey,
       hour_start                                                         AS HourStartUTC,
       DeviceKey,
       arg_max(ShipmentKey, EventTimestampUTC),
       arg_max(WarehouseKey, EventTimestampUTC),
       arg_max(StorageZoneKey, EventTimestampUTC),
       sum(CASE WHEN taken_here THEN 1 ELSE 0 END)                        AS ReadingsTaken,
       round(sum(TemperatureC * mins) / nullif(sum(mins), 0), 2)          AS AvgTempC,
       min(TemperatureC), max(TemperatureC),
       round(sum(RelativeHumidityPct * mins) / nullif(sum(mins), 0), 2)   AS AvgHumidityPct,
       max(RelativeHumidityPct),
       max(CASE WHEN taken_here THEN ShockG END)                          AS MaxShockG,
       min(CASE WHEN taken_here THEN BatteryLevelPct END)                 AS MinBatteryPct,
       sum(CASE WHEN taken_here AND DoorOpenFlag = 'Y' THEN 1 ELSE 0 END) AS DoorOpenReadings,
       max(AllowedMinTempC), min(AllowedMaxTempC), min(AllowedMaxHumidityPct),
       sum(CASE WHEN taken_here THEN TempOutOfRange ELSE 0 END)           AS TempOutOfRangeReadings,
       sum(CASE WHEN taken_here THEN HumidityOutOfRange ELSE 0 END)       AS HumidityOutOfRangeReadings,
       sum(CASE WHEN taken_here THEN ShockAlert ELSE 0 END)               AS ShockAlertReadings,
       round(sum(mins), 1)                                                AS MinutesMonitored,
       round(sum(CASE WHEN TempOutOfRange = 1 THEN mins ELSE 0 END), 1)   AS MinutesOutOfRange,
       round(sum(CASE WHEN HumidityOutOfRange = 1 THEN mins ELSE 0 END), 1) AS MinutesHumidityOutOfRange,
       round(sum(abs(TempDeviationC) * mins), 1)                          AS DegreeMinutesOutOfRange,
       arg_max(TempDeviationC, abs(TempDeviationC))                       AS MaxTempDeviationC,
       -- mean kinetic temperature, time weighted, kept as a sum so it rolls up
       sum(mins * exp(-{{mkt_delta_h_over_r}} / (TemperatureC + 273.15)))  AS MKTSumExp,
       round({{mkt_delta_h_over_r}} / -ln(sum(mins * exp(-{{mkt_delta_h_over_r}} / (TemperatureC + 273.15))) / sum(mins)) - 273.15, 2) AS MKTC,
       CASE WHEN sum(CASE WHEN TempOutOfRange = 1 THEN mins ELSE 0 END) > 0 THEN 'Temperature excursion'
            WHEN sum(CASE WHEN HumidityOutOfRange = 1 THEN mins ELSE 0 END) > 0 THEN 'Humidity excursion'
            WHEN sum(CASE WHEN taken_here THEN ShockAlert ELSE 0 END) > 0 THEN 'Shock'
            ELSE 'In range' END                                           AS ExposureStatus
FROM tmp_piece
WHERE mins > 0
GROUP BY DeviceKey, hour_start
ORDER BY hour_start, DeviceKey;

-- ------------------------------------------------- 4. excursion events
-- Each reading can start or extend up to four kinds of excursion. A run of
-- readings of one kind is found with the usual "row number minus row number"
-- trick: readings in one run share the same difference.
CREATE OR REPLACE TEMP TABLE tmp_flagged AS
WITH r AS (
  SELECT f.*, st.AlertSeverity AS DeviceSeverity,
         row_number() OVER (PARTITION BY f.DeviceKey ORDER BY f.EventTimestampUTC, f.SensorReadingID) AS rn_all,
         max(f.EventTimestampUTC) OVER (PARTITION BY f.DeviceKey) AS device_last_ts
  FROM Fact_Sensor_Reading f
  JOIN DimSensorStatus st ON st.SensorStatusKey = f.SensorStatusKey
  WHERE f.DeviceKey IN (SELECT DeviceKey FROM tmp_aff)
),
u AS (
  SELECT *, 'High temperature' AS ExcursionType, TemperatureC AS val, TempDeviationC AS dev,
            AllowedMinTempC AS lim_min, AllowedMaxTempC AS lim_max
  FROM r WHERE TempDeviationC > 0
  UNION ALL
  SELECT *, 'Low temperature', TemperatureC, -TempDeviationC, AllowedMinTempC, AllowedMaxTempC
  FROM r WHERE TempDeviationC < 0
  UNION ALL
  SELECT *, 'Humidity', RelativeHumidityPct, HumidityDeviationPct, NULL, AllowedMaxHumidityPct
  FROM r WHERE HumidityOutOfRange = 1
  UNION ALL
  SELECT *, 'Shock', ShockG, ShockG - {{shock_major_g}}, NULL, {{shock_major_g}}
  FROM r WHERE ShockAlert = 1
)
SELECT *, rn_all - row_number() OVER (PARTITION BY DeviceKey, ExcursionType ORDER BY EventTimestampUTC, SensorReadingID) AS island
FROM u;

CREATE OR REPLACE TEMP TABLE tmp_event AS
WITH e AS (
  SELECT DeviceKey, ExcursionType, island,
         min(EventTimestampUTC)                         AS StartUTC,
         max(EventTimestampUTC)                         AS LastReadingUTC,
         max(EventTimestampUTC + to_microseconds(CAST(COALESCE(ExposureMinutes, 0) * 60000000 AS BIGINT))) AS EndUTC,
         count(*)                                       AS ReadingCount,
         sum(COALESCE(ExposureMinutes, 0))              AS DurationMinutes,
         CASE WHEN ExcursionType = 'Low temperature' THEN min(val) ELSE max(val) END AS PeakValue,
         max(lim_min)                                   AS AllowedMin,
         min(lim_max)                                   AS AllowedMax,
         max(dev)                                       AS PeakDeviation,
         CASE WHEN ExcursionType = 'Shock' THEN NULL
              ELSE sum(dev * COALESCE(ExposureMinutes, 0)) END AS DegreeMinutes,
         CASE max(CASE DeviceSeverity WHEN 'Critical' THEN 3 WHEN 'Warning' THEN 2 ELSE 1 END)
              WHEN 3 THEN 'Critical' WHEN 2 THEN 'Warning' ELSE 'Normal' END AS DeviceAlertSeverity,
         arg_max(LimitSource, dev)                      AS LimitSource,
         max(EventTimestampUTC) = max(device_last_ts)   AS IsOngoing,
         arg_min(ShipmentKey, EventTimestampUTC)        AS ShipmentKey,
         arg_min(WarehouseKey, EventTimestampUTC)       AS WarehouseKey,
         arg_min(StorageZoneKey, EventTimestampUTC)     AS StorageZoneKey,
         min(EmittedAtUTC)                              AS FirstEmittedAtUTC
  FROM tmp_flagged
  GROUP BY DeviceKey, ExcursionType, island
),
s AS (
  SELECT e.*,
         CASE
           WHEN ExcursionType IN ('High temperature', 'Low temperature') THEN
             CASE WHEN PeakDeviation >= {{critical_temp_deviation_c}} OR ReadingCount >= {{critical_consecutive_readings}} THEN 3
                  WHEN PeakDeviation >= {{major_temp_deviation_c}} OR ReadingCount >= {{major_consecutive_readings}} THEN 2
                  ELSE 1 END
           WHEN ExcursionType = 'Humidity' THEN
             CASE WHEN PeakDeviation >= {{critical_humidity_deviation_pct}} THEN 3
                  WHEN PeakDeviation >= {{major_humidity_deviation_pct}} OR ReadingCount >= {{critical_consecutive_readings}} THEN 2
                  ELSE 1 END
           ELSE CASE WHEN PeakValue >= {{shock_critical_g}} THEN 3 ELSE 2 END
         END AS SeveritySort
  FROM e
)
SELECT dv.DeviceID || '|' ||
         CASE s.ExcursionType WHEN 'High temperature' THEN 'TH' WHEN 'Low temperature' THEN 'TL'
                              WHEN 'Humidity' THEN 'RH' ELSE 'SH' END || '|' ||
         strftime(s.StartUTC, '%Y%m%dT%H%M%S')                               AS ExcursionID,
       CAST(strftime(s.StartUTC, '%Y%m%d') AS INTEGER)                         AS StartDateKey,
       CAST(hour(s.StartUTC) AS SMALLINT)                                      AS StartTimeKey,
       CAST(strftime(s.EndUTC, '%Y%m%d') AS INTEGER)                           AS EndDateKey,
       s.DeviceKey, s.ShipmentKey, s.WarehouseKey, s.StorageZoneKey,
       s.ExcursionType, s.StartUTC, s.EndUTC, s.ReadingCount,
       round(s.DurationMinutes, 1)                                             AS DurationMinutes,
       s.PeakValue, s.AllowedMin, s.AllowedMax,
       round(s.PeakDeviation, 3)                                               AS PeakDeviation,
       round(s.DegreeMinutes, 1)                                               AS DegreeMinutes,
       CASE s.SeveritySort WHEN 3 THEN 'Critical' WHEN 2 THEN 'Major' ELSE 'Minor' END AS Severity,
       s.SeveritySort,
       CASE WHEN s.ExcursionType = 'Shock' THEN
              CASE s.SeveritySort WHEN 3 THEN 'Inspect cargo on receipt and quarantine damaged packs'
                                  ELSE 'Inspect cargo on receipt' END
            ELSE CASE s.SeveritySort WHEN 3 THEN 'Quarantine affected stock and open a QA investigation'
                                     WHEN 2 THEN 'QA assessment against stability data before release'
                                     ELSE 'Record and monitor' END
       END                                                                     AS ActionRequired,
       s.DeviceAlertSeverity, s.LimitSource, s.IsOngoing,
       COALESCE(zs.Lots, sc.Lines)                                             AS AffectedLots,
       COALESCE(zs.OnHandPacks, sc.ShippedPacks)                               AS PacksAtRisk,
       COALESCE(zs.StockValueUSD, sc.CargoValueUSD)                            AS ValueAtRiskUSD,
       s.FirstEmittedAtUTC
FROM s
JOIN DimDevice dv ON dv.DeviceKey = s.DeviceKey
LEFT JOIN DimStorageZone z ON z.StorageZoneKey = s.StorageZoneKey AND s.StorageZoneKey <> -1
LEFT JOIN agg_zone_stock_daily zs ON zs.StorageZoneID = z.StorageZoneID
                                 AND zs.SnapshotDate = CAST(s.StartUTC AS DATE)
LEFT JOIN DimShipment sh ON sh.ShipmentKey = s.ShipmentKey AND s.ShipmentKey <> -1
LEFT JOIN agg_shipment_cargo sc ON sc.ShipmentID = sh.ShipmentID;

-- merge: keep the key and the detection time of excursions already known
DELETE FROM Fact_Excursion_Event
WHERE DeviceKey IN (SELECT DeviceKey FROM tmp_aff)
  AND ExcursionID NOT IN (SELECT ExcursionID FROM tmp_event);

UPDATE Fact_Excursion_Event SET
  EndDateKey = t.EndDateKey, ShipmentKey = t.ShipmentKey, WarehouseKey = t.WarehouseKey,
  StorageZoneKey = t.StorageZoneKey, EndUTC = t.EndUTC, ReadingCount = t.ReadingCount,
  DurationMinutes = t.DurationMinutes, PeakValue = t.PeakValue, AllowedMin = t.AllowedMin,
  AllowedMax = t.AllowedMax, PeakDeviation = t.PeakDeviation, DegreeMinutes = t.DegreeMinutes,
  Severity = t.Severity, SeveritySort = t.SeveritySort, ActionRequired = t.ActionRequired,
  DeviceAlertSeverity = t.DeviceAlertSeverity, LimitSource = t.LimitSource, IsOngoing = t.IsOngoing,
  AffectedLots = t.AffectedLots, PacksAtRisk = t.PacksAtRisk, ValueAtRiskUSD = t.ValueAtRiskUSD,
  FirstEmittedAtUTC = t.FirstEmittedAtUTC
FROM tmp_event t
WHERE Fact_Excursion_Event.ExcursionID = t.ExcursionID
  AND (Fact_Excursion_Event.EndUTC IS DISTINCT FROM t.EndUTC
    OR Fact_Excursion_Event.ReadingCount IS DISTINCT FROM t.ReadingCount
    OR Fact_Excursion_Event.PeakDeviation IS DISTINCT FROM t.PeakDeviation
    OR Fact_Excursion_Event.Severity IS DISTINCT FROM t.Severity
    OR Fact_Excursion_Event.IsOngoing IS DISTINCT FROM t.IsOngoing
    OR Fact_Excursion_Event.LimitSource IS DISTINCT FROM t.LimitSource
    OR Fact_Excursion_Event.DurationMinutes IS DISTINCT FROM t.DurationMinutes
    OR Fact_Excursion_Event.PacksAtRisk IS DISTINCT FROM t.PacksAtRisk
    OR Fact_Excursion_Event.ValueAtRiskUSD IS DISTINCT FROM t.ValueAtRiskUSD);

INSERT INTO Fact_Excursion_Event (ExcursionID, StartDateKey, StartTimeKey, EndDateKey, DeviceKey,
  ShipmentKey, WarehouseKey, StorageZoneKey, ExcursionType, StartUTC, EndUTC, ReadingCount,
  DurationMinutes, PeakValue, AllowedMin, AllowedMax, PeakDeviation, DegreeMinutes, Severity,
  SeveritySort, ActionRequired, DeviceAlertSeverity, LimitSource, IsOngoing, AffectedLots,
  PacksAtRisk, ValueAtRiskUSD, FirstEmittedAtUTC, DetectedAtUTC)
SELECT t.*, now()::TIMESTAMP
FROM tmp_event t
WHERE NOT EXISTS (SELECT 1 FROM Fact_Excursion_Event e WHERE e.ExcursionID = t.ExcursionID)
ORDER BY t.StartUTC;

-- months of the lake to write again, then the queue is done
INSERT INTO etl_lake_dirty
SELECT DISTINCT strftime(f.EventTimestampUTC, '%Y-%m')
FROM Fact_Sensor_Reading f
JOIN tmp_hour_from h ON h.DeviceKey = f.DeviceKey AND f.EventTimestampUTC >= h.ReadFrom;

DELETE FROM etl_sensor_affected;

SELECT count(*) FROM tmp_aff;
