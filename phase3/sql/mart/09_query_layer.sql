-- =====================================================================
-- 09  Analytical query layer: the views the BI dashboards read
--
-- "Now" in this project is the time of the latest sensor reading in the mart
-- (the stream replays sensor time faster than real time), so the live views
-- are relative to that, not to the clock on the server.
--
-- Dashboard 1  Live excursion heatmaps
--   vw_bi_zone_heatmap_hourly       every warehouse zone x hour (full history;
--                                   exported as Parquet, the CSV has the last 90 days)
--   vw_bi_zone_heatmap_daily        every warehouse zone x day (full history)
--   vw_bi_transit_heatmap_hourly    every truck x hour, with hour of the trip
--   vw_bi_live_heatmap              zones and trucks, last {{live_window_hours}} hours
--   vw_bi_live_device_status        latest reading of every logger
--   vw_bi_excursion_events          one row per excursion, with severity and value at risk
-- Dashboard 2  Carrier OTIF and freight cost efficiency
--   vw_bi_carrier_otif_monthly      carrier x month
--   vw_bi_lane_performance          plant -> warehouse lane x carrier
--   vw_bi_shipment_cold_chain       one row per shipment: delivery + cold chain
-- Traceability
--   vw_bi_lot_traceability          one row per lot, batch -> truck -> zone
-- Supporting   vw_bi_refresh_info
-- =====================================================================

CREATE OR REPLACE VIEW vw_sensor_now AS
SELECT max(EventTimestampUTC) AS now_utc FROM Fact_Sensor_Reading;

-- one row per shipment with the delivery facts (lines rolled up)
CREATE OR REPLACE VIEW vw_shipment AS
SELECT s.ShipmentKey, s.ShipmentID, s.SSCC18, s.IsInferred,
       c.CarrierID, c.CarrierName, c.TransportMode,
       p.PlantID, p.PlantName,
       w.WarehouseID, w.WarehouseName, w.Region,
       p.PlantID || ' -> ' || w.WarehouseID                            AS Lane,
       min(dd.FullDate)                                                AS DispatchDate,
       min(pd.FullDate)                                                AS PromisedDeliveryDate,
       max(ad.FullDate)                                                AS ActualDeliveryDate,
       count(*)                                                        AS Lines,
       sum(f.ShippedQuantityPacks)                                     AS ShippedPacks,
       sum(f.ReceivedQuantityPacks)                                    AS ReceivedPacks,
       sum(f.DamagedQuantityPacks)                                     AS DamagedPacks,
       sum(f.ShortQuantityPacks)                                       AS ShortPacks,
       max(f.DistanceMiles)                                            AS DistanceMiles,
       max(f.TransitHours)                                             AS TransitHours,
       sum(f.FreightCostUSD)                                           AS FreightCostUSD,
       max(f.DeliveryDelayDays)                                        AS DeliveryDelayDays,
       -- a shipment is on time / in full / OTIF only if every line is
       CASE WHEN bool_and(fl.OnTimeDeliveryFlag = 'Y') THEN 1 ELSE 0 END AS OnTime,
       CASE WHEN bool_and(fl.InFullDeliveryFlag = 'Y') THEN 1 ELSE 0 END AS InFull,
       CASE WHEN bool_and(fl.OTIFFlag = 'Y') THEN 1 ELSE 0 END           AS OTIF,
       max(fl.ColdChainRequiredFlag)                                   AS ColdChainRequired,
       string_agg(DISTINCT CASE WHEN fl.DeliveryExceptionReason <> 'None'
                                THEN fl.DeliveryExceptionReason END, ', ') AS ExceptionReasons
FROM Fact_Shipment f
JOIN DimShipment s        ON s.ShipmentKey = f.ShipmentKey
JOIN DimCarrier c         ON c.CarrierKey = f.CarrierKey
JOIN DimPlant p           ON p.PlantKey = f.PlantKey
JOIN DimWarehouse w       ON w.WarehouseKey = f.WarehouseKey
JOIN DimShipmentFlags fl  ON fl.ShipmentFlagsKey = f.ShipmentFlagsKey
LEFT JOIN DimDate dd      ON dd.DateKey = f.DispatchDateKey
LEFT JOIN DimDate pd      ON pd.DateKey = f.PromisedDeliveryDateKey
LEFT JOIN DimDate ad      ON ad.DateKey = f.ActualDeliveryDateKey
GROUP BY ALL;

-- transit conditions per shipment, from the hourly fact and the excursions
CREATE OR REPLACE VIEW vw_shipment_transit AS
SELECT h.ShipmentKey,
       sum(h.ReadingsTaken)                                            AS TransitReadings,
       min(h.MinTempC)                                                 AS TransitMinTempC,
       max(h.MaxTempC)                                                 AS TransitMaxTempC,
       round({{mkt_delta_h_over_r}} / -ln(sum(h.MKTSumExp) / sum(h.MinutesMonitored)) - 273.15, 2) AS TransitMKTC,
       sum(h.MinutesMonitored)                                         AS MinutesMonitored,
       sum(h.MinutesOutOfRange)                                        AS MinutesOutOfRange,
       sum(h.MinutesHumidityOutOfRange)                                AS MinutesHumidityOutOfRange,
       max(h.MaxShockG)                                                AS MaxShockG,
       sum(h.ShockAlertReadings)                                       AS ShockAlerts,
       sum(h.DoorOpenReadings)                                         AS DoorOpenReadings
FROM Fact_Thermal_Exposure_Hourly h
WHERE h.ShipmentKey <> -1
GROUP BY h.ShipmentKey;

CREATE OR REPLACE VIEW vw_shipment_excursions AS
SELECT ShipmentKey, count(*) AS Excursions,
       count(*) FILTER (WHERE ExcursionType LIKE '%temperature') AS TempExcursions,
       count(*) FILTER (WHERE ExcursionType = 'Shock')           AS ShockEvents,
       -- the cold chain status follows temperature / humidity only (a shock is a handling event)
       max(SeveritySort) FILTER (WHERE ExcursionType <> 'Shock') AS WorstSort,
       max(SeveritySort) FILTER (WHERE ExcursionType = 'Shock')  AS WorstShockSort
FROM Fact_Excursion_Event
WHERE ShipmentKey <> -1
GROUP BY ShipmentKey;

-- ------------------------------------------------------ dashboard 1
CREATE OR REPLACE VIEW vw_bi_zone_heatmap_hourly AS
SELECT h.HourStartUTC, d.FullDate AS EventDate, d.YearMonth, d.Year, d.MonthName, d.DayName,
       t.TimeKey AS HourOfDay, t.HourLabel, t.DayPart,
       w.Region, w.WarehouseID, w.WarehouseName,
       z.StorageZoneID, z.ZoneType, z.StorageCondition,
       w.Region || ' / ' || z.StorageZoneID                             AS ZoneLabel,
       dv.DeviceID,
       h.ReadingsTaken, h.AvgTempC, h.MinTempC, h.MaxTempC, h.AvgHumidityPct, h.MaxHumidityPct,
       h.AllowedMinTempC, h.AllowedMaxTempC, h.AllowedMaxHumidityPct,
       h.MaxTempDeviationC, h.MinutesMonitored, h.MinutesOutOfRange, h.MinutesHumidityOutOfRange,
       h.DegreeMinutesOutOfRange, h.DoorOpenReadings, h.MKTC,
       h.MKTSumExp,   -- MKT of any group = 10000 / -ln(sum(MKTSumExp) / sum(MinutesMonitored)) - 273.15
       h.ExposureStatus,
       CASE h.ExposureStatus WHEN 'Temperature excursion' THEN 3 WHEN 'Humidity excursion' THEN 2
                             WHEN 'Shock' THEN 1 ELSE 0 END                AS ExposureStatusSort
FROM Fact_Thermal_Exposure_Hourly h
JOIN DimDate d          ON d.DateKey = h.EventDateKey
JOIN DimTimeOfDay t     ON t.TimeKey = h.EventTimeKey
JOIN DimDevice dv       ON dv.DeviceKey = h.DeviceKey
JOIN DimStorageZone z   ON z.StorageZoneKey = h.StorageZoneKey
JOIN DimWarehouse w     ON w.WarehouseKey = h.WarehouseKey
WHERE h.StorageZoneKey <> -1;

CREATE OR REPLACE VIEW vw_bi_zone_heatmap_recent AS
SELECT * FROM vw_bi_zone_heatmap_hourly
WHERE HourStartUTC > (SELECT now_utc FROM vw_sensor_now) - INTERVAL 90 DAY;

CREATE OR REPLACE VIEW vw_bi_zone_heatmap_daily AS
SELECT EventDate, YearMonth, Year, MonthName, DayName,
       Region, WarehouseID, WarehouseName, StorageZoneID, ZoneType, StorageCondition, ZoneLabel, DeviceID,
       sum(ReadingsTaken)                                                  AS Readings,
       round(sum(AvgTempC * MinutesMonitored) / nullif(sum(MinutesMonitored), 0), 2) AS AvgTempC,
       min(MinTempC) AS MinTempC, max(MaxTempC) AS MaxTempC,
       round(sum(AvgHumidityPct * MinutesMonitored) / nullif(sum(MinutesMonitored), 0), 2) AS AvgHumidityPct,
       max(MaxHumidityPct) AS MaxHumidityPct,
       max(AllowedMinTempC) AS AllowedMinTempC, min(AllowedMaxTempC) AS AllowedMaxTempC,
       sum(MinutesMonitored) AS MinutesMonitored,
       sum(MinutesOutOfRange) AS MinutesOutOfRange,
       sum(MinutesHumidityOutOfRange) AS MinutesHumidityOutOfRange,
       round(100.0 * sum(MinutesOutOfRange) / nullif(sum(MinutesMonitored), 0), 2) AS PctTimeOutOfRange,
       sum(DegreeMinutesOutOfRange) AS DegreeMinutesOutOfRange,
       arg_max(MaxTempDeviationC, abs(MaxTempDeviationC)) AS MaxTempDeviationC,
       sum(DoorOpenReadings) AS DoorOpenReadings,
       sum(MKTSumExp) AS MKTSumExp,
       round({{mkt_delta_h_over_r}} / -ln(sum(MKTSumExp) / sum(MinutesMonitored)) - 273.15, 2) AS MKTC,
       max(ExposureStatusSort) AS WorstStatusSort,
       CASE max(ExposureStatusSort) WHEN 3 THEN 'Temperature excursion' WHEN 2 THEN 'Humidity excursion'
                                    ELSE 'In range' END                   AS WorstStatus
FROM vw_bi_zone_heatmap_hourly
GROUP BY ALL;

CREATE OR REPLACE VIEW vw_bi_transit_heatmap_hourly AS
SELECT h.HourStartUTC, d.FullDate AS EventDate, d.YearMonth, d.Year,
       t.TimeKey AS HourOfDay, t.HourLabel, t.DayPart,
       s.ShipmentID, dv.DeviceID AS VehicleLoggerID,
       COALESCE(v.CarrierName, 'Not delivered yet')                     AS CarrierName,
       COALESCE(v.TransportMode, 'Unknown')                             AS TransportMode,
       COALESCE(v.Lane, 'Unknown')                                      AS Lane,
       v.ColdChainRequired,
       CAST(date_diff('hour', dv.FirstReadingUTC, h.HourStartUTC) AS INTEGER) AS HourOfTrip,
       h.ReadingsTaken, h.AvgTempC, h.MinTempC, h.MaxTempC, h.AvgHumidityPct, h.MaxHumidityPct,
       h.AllowedMinTempC, h.AllowedMaxTempC, h.MaxTempDeviationC,
       h.MinutesMonitored, h.MinutesOutOfRange, h.MinutesHumidityOutOfRange, h.DegreeMinutesOutOfRange,
       h.MaxShockG, h.ShockAlertReadings, h.DoorOpenReadings, h.MinBatteryPct, h.MKTC, h.ExposureStatus
FROM Fact_Thermal_Exposure_Hourly h
JOIN DimDate d       ON d.DateKey = h.EventDateKey
JOIN DimTimeOfDay t  ON t.TimeKey = h.EventTimeKey
JOIN DimDevice dv    ON dv.DeviceKey = h.DeviceKey
JOIN DimShipment s   ON s.ShipmentKey = h.ShipmentKey
LEFT JOIN vw_shipment v ON v.ShipmentKey = h.ShipmentKey
WHERE h.ShipmentKey <> -1;

CREATE OR REPLACE VIEW vw_bi_live_heatmap AS
SELECT h.HourStartUTC, t.HourLabel,
       CAST(date_diff('hour', h.HourStartUTC, n.now_utc) AS INTEGER) AS HoursAgo,
       dv.AssetType,
       CASE WHEN h.StorageZoneKey <> -1 THEN w.Region || ' / ' || z.StorageZoneID
            ELSE s.ShipmentID || ' (' || COALESCE(v.CarrierName, 'in transit') || ')' END AS AssetLabel,
       dv.DeviceID, h.AvgTempC, h.MaxTempC, h.MinTempC, h.AvgHumidityPct,
       h.AllowedMinTempC, h.AllowedMaxTempC, h.MaxTempDeviationC,
       h.MinutesOutOfRange, h.MinutesHumidityOutOfRange, h.MaxShockG, h.ExposureStatus
FROM Fact_Thermal_Exposure_Hourly h
CROSS JOIN vw_sensor_now n
JOIN DimTimeOfDay t     ON t.TimeKey = h.EventTimeKey
JOIN DimDevice dv       ON dv.DeviceKey = h.DeviceKey
JOIN DimStorageZone z   ON z.StorageZoneKey = h.StorageZoneKey
JOIN DimWarehouse w     ON w.WarehouseKey = h.WarehouseKey
JOIN DimShipment s      ON s.ShipmentKey = h.ShipmentKey
LEFT JOIN vw_shipment v ON v.ShipmentKey = h.ShipmentKey
WHERE h.HourStartUTC > n.now_utc - to_hours(CAST({{live_window_hours}} AS BIGINT))
  AND h.HourStartUTC <= n.now_utc;

CREATE OR REPLACE VIEW vw_bi_live_device_status AS
WITH last_reading AS (
  SELECT f.*
  FROM Fact_Sensor_Reading f
  QUALIFY row_number() OVER (PARTITION BY f.DeviceKey ORDER BY f.EventTimestampUTC DESC, f.SensorReadingID DESC) = 1
),
open_exc AS (
  SELECT DeviceKey, max(SeveritySort) AS sev, count(*) AS n
  FROM Fact_Excursion_Event WHERE IsOngoing GROUP BY DeviceKey
)
SELECT dv.DeviceID, dv.DeviceType, dv.AssetType,
       CASE WHEN dv.AssetType = 'WarehouseZone' THEN z.StorageZoneID ELSE s.ShipmentID END AS AssetID,
       COALESCE(w.Region, v.Region)                                     AS Region,
       COALESCE(w.WarehouseID, v.WarehouseID)                           AS WarehouseID,
       v.CarrierName, v.TransportMode, v.Lane,
       r.EventTimestampUTC                                              AS LastReadingUTC,
       round(date_diff('second', r.EventTimestampUTC, n.now_utc) / 60.0, 1) AS MinutesSinceLastReading,
       CASE WHEN dv.AssetType = 'Shipment' AND v.ActualDeliveryDate IS NOT NULL
                 AND CAST(r.EventTimestampUTC AS DATE) <= v.ActualDeliveryDate
                 AND date_diff('minute', r.EventTimestampUTC, n.now_utc) > 2 * dv.ReportingIntervalMinutes
                 THEN 'Trip finished'
            WHEN date_diff('minute', r.EventTimestampUTC, n.now_utc) > 2 * dv.ReportingIntervalMinutes
                 THEN 'Silent'
            ELSE 'Reporting' END                                        AS ConnectionStatus,
       r.TemperatureC, r.RelativeHumidityPct, r.ShockG, r.BatteryLevelPct, r.SignalStrengthDbm,
       r.Latitude, r.Longitude,
       r.AllowedMinTempC, r.AllowedMaxTempC, r.AllowedMaxHumidityPct, r.LimitSource,
       r.TempDeviationC,
       CASE WHEN r.TempOutOfRange = 1 THEN 'Temperature out of range'
            WHEN r.HumidityOutOfRange = 1 THEN 'Humidity out of range'
            WHEN r.ShockAlert = 1 THEN 'Shock'
            ELSE 'In range' END                                         AS CurrentStatus,
       COALESCE(oe.n, 0)                                                AS OpenExcursions,
       CASE oe.sev WHEN 3 THEN 'Critical' WHEN 2 THEN 'Major' WHEN 1 THEN 'Minor' END AS OpenExcursionSeverity,
       COALESCE(zs.StockValueUSD, sc.CargoValueUSD)                     AS ValueOnBoardUSD,
       COALESCE(zs.OnHandPacks, sc.ShippedPacks)                        AS PacksOnBoard
FROM last_reading r
CROSS JOIN vw_sensor_now n
JOIN DimDevice dv       ON dv.DeviceKey = r.DeviceKey
JOIN DimStorageZone z   ON z.StorageZoneKey = r.StorageZoneKey
LEFT JOIN DimWarehouse w ON w.WarehouseKey = r.WarehouseKey AND r.WarehouseKey <> -1
JOIN DimShipment s      ON s.ShipmentKey = r.ShipmentKey
LEFT JOIN vw_shipment v ON v.ShipmentKey = r.ShipmentKey AND r.ShipmentKey <> -1
LEFT JOIN open_exc oe   ON oe.DeviceKey = r.DeviceKey
LEFT JOIN agg_zone_stock_daily zs ON zs.StorageZoneID = z.StorageZoneID
                                 AND zs.SnapshotDate = CAST(r.EventTimestampUTC AS DATE)
LEFT JOIN agg_shipment_cargo sc ON sc.ShipmentID = s.ShipmentID AND r.ShipmentKey <> -1;

CREATE OR REPLACE VIEW vw_bi_excursion_events AS
SELECT e.ExcursionID, e.ExcursionType, e.Severity, e.SeveritySort, e.ActionRequired,
       e.StartUTC, e.EndUTC, d.FullDate AS StartDate, d.YearMonth, d.Year, t.HourLabel AS StartHour, t.DayPart,
       e.ReadingCount, e.DurationMinutes, round(e.DurationMinutes / 60.0, 2) AS DurationHours,
       e.PeakValue, e.AllowedMin, e.AllowedMax, e.PeakDeviation, e.DegreeMinutes,
       e.DeviceAlertSeverity, e.LimitSource, e.IsOngoing,
       dv.DeviceID, dv.AssetType,
       CASE WHEN dv.AssetType = 'WarehouseZone' THEN 'Warehouse zone' ELSE 'In transit' END AS Location,
       COALESCE(w.Region, v.Region)                                       AS Region,
       COALESCE(w.WarehouseID, v.WarehouseID)                             AS WarehouseID,
       CASE WHEN e.StorageZoneKey <> -1 THEN z.StorageZoneID END          AS StorageZoneID,
       CASE WHEN e.ShipmentKey <> -1 THEN s.ShipmentID END                AS ShipmentID,
       v.CarrierName, v.TransportMode, v.Lane,
       e.AffectedLots, e.PacksAtRisk, e.ValueAtRiskUSD,
       e.FirstEmittedAtUTC, e.DetectedAtUTC
FROM Fact_Excursion_Event e
JOIN DimDate d          ON d.DateKey = e.StartDateKey
JOIN DimTimeOfDay t     ON t.TimeKey = e.StartTimeKey
JOIN DimDevice dv       ON dv.DeviceKey = e.DeviceKey
JOIN DimStorageZone z   ON z.StorageZoneKey = e.StorageZoneKey
LEFT JOIN DimWarehouse w ON w.WarehouseKey = e.WarehouseKey AND e.WarehouseKey <> -1
JOIN DimShipment s      ON s.ShipmentKey = e.ShipmentKey
LEFT JOIN vw_shipment v ON v.ShipmentKey = e.ShipmentKey AND e.ShipmentKey <> -1;

-- ------------------------------------------------------ dashboard 2
CREATE OR REPLACE VIEW vw_bi_shipment_cold_chain AS
SELECT v.ShipmentID, v.SSCC18, v.CarrierID, v.CarrierName, v.TransportMode,
       v.PlantID, v.PlantName, v.WarehouseID, v.WarehouseName, v.Region, v.Lane,
       v.DispatchDate, v.PromisedDeliveryDate, v.ActualDeliveryDate,
       strftime(v.DispatchDate, '%Y-%m') AS DispatchMonth,
       v.Lines, v.ShippedPacks, v.ReceivedPacks, v.DamagedPacks, v.ShortPacks,
       v.DistanceMiles, v.TransitHours, v.FreightCostUSD,
       round(v.FreightCostUSD / nullif(v.ShippedPacks, 0), 4)            AS FreightCostPerPackUSD,
       round(v.FreightCostUSD / nullif(v.DistanceMiles, 0), 2)           AS FreightCostPerMileUSD,
       v.DeliveryDelayDays, v.OnTime, v.InFull, v.OTIF, v.ColdChainRequired, v.ExceptionReasons,
       CASE WHEN tr.ShipmentKey IS NULL THEN 'N' ELSE 'Y' END             AS LoggerData,
       tr.TransitReadings, tr.TransitMinTempC, tr.TransitMaxTempC, tr.TransitMKTC,
       tr.MinutesOutOfRange, tr.MinutesHumidityOutOfRange, tr.MaxShockG, tr.ShockAlerts,
       COALESCE(x.Excursions, 0) AS Excursions, COALESCE(x.TempExcursions, 0) AS TempExcursions,
       COALESCE(x.ShockEvents, 0) AS ShockEvents,
       CASE x.WorstShockSort WHEN 3 THEN 'Critical' WHEN 2 THEN 'Major' ELSE 'None' END AS WorstShockSeverity,
       CASE x.WorstSort WHEN 3 THEN 'Critical' WHEN 2 THEN 'Major' WHEN 1 THEN 'Minor' ELSE 'None' END AS WorstSeverity,
       CASE WHEN tr.ShipmentKey IS NULL THEN 'Not monitored'
            WHEN x.WorstSort = 3 THEN 'Quarantine review'
            WHEN x.WorstSort = 2 THEN 'Review required'
            WHEN x.WorstSort = 1 THEN 'Minor excursion'
            ELSE 'Intact' END                                            AS ColdChainStatus,
       sc.CargoValueUSD
FROM vw_shipment v
LEFT JOIN vw_shipment_transit tr   ON tr.ShipmentKey = v.ShipmentKey
LEFT JOIN vw_shipment_excursions x ON x.ShipmentKey = v.ShipmentKey
LEFT JOIN agg_shipment_cargo sc    ON sc.ShipmentID = v.ShipmentID;

CREATE OR REPLACE VIEW vw_bi_carrier_otif_monthly AS
SELECT DispatchMonth, CarrierID, CarrierName, TransportMode,
       count(*)                                                    AS Shipments,
       sum(Lines)                                                  AS Lines,
       sum(OnTime)                                                 AS OnTimeShipments,
       sum(InFull)                                                 AS InFullShipments,
       sum(OTIF)                                                   AS OTIFShipments,
       round(100.0 * sum(OnTime) / count(*), 2)                    AS OnTimePct,
       round(100.0 * sum(InFull) / count(*), 2)                    AS InFullPct,
       round(100.0 * sum(OTIF) / count(*), 2)                      AS OTIFPct,
       round(avg(DeliveryDelayDays), 2)                            AS AvgDelayDays,
       sum(ShippedPacks)                                           AS ShippedPacks,
       sum(DamagedPacks)                                           AS DamagedPacks,
       sum(ShortPacks)                                             AS ShortPacks,
       round(100.0 * sum(DamagedPacks) / nullif(sum(ShippedPacks), 0), 3) AS DamagedPct,
       round(100.0 * sum(ShortPacks) / nullif(sum(ShippedPacks), 0), 3)   AS ShortPct,
       sum(DistanceMiles)                                          AS Miles,
       sum(ShippedPacks * DistanceMiles)                           AS PackMiles,
       sum(FreightCostUSD)                                         AS FreightCostUSD,
       round(sum(FreightCostUSD) / nullif(sum(ShippedPacks), 0), 4) AS FreightCostPerPackUSD,
       round(sum(FreightCostUSD) / nullif(sum(DistanceMiles), 0), 2) AS FreightCostPerMileUSD,
       -- cost to move 1,000 packs one mile: compares carriers on different lanes fairly
       round(1000.0 * sum(FreightCostUSD) / nullif(sum(ShippedPacks * DistanceMiles), 0), 4) AS CostPer1000PackMilesUSD,
       sum(CASE WHEN ColdChainRequired = 'Y' THEN 1 ELSE 0 END)   AS ColdChainShipments,
       sum(CASE WHEN LoggerData = 'Y' THEN 1 ELSE 0 END)          AS MonitoredShipments,
       sum(COALESCE(MinutesOutOfRange, 0))                         AS TransitMinutesOutOfRange,
       sum(TempExcursions)                                         AS TempExcursions,
       sum(ShockEvents)                                            AS ShockEvents,
       round(100.0 * sum(ShockEvents) / nullif(sum(CASE WHEN LoggerData = 'Y' THEN 1 ELSE 0 END), 0), 2) AS ShockEventsPer100Shipments,
       sum(CASE WHEN ColdChainStatus IN ('Review required', 'Quarantine review') THEN 1 ELSE 0 END) AS ShipmentsNeedingReview
FROM vw_bi_shipment_cold_chain
GROUP BY ALL;

CREATE OR REPLACE VIEW vw_bi_lane_performance AS
SELECT Lane, PlantID, PlantName, WarehouseID, Region, CarrierID, CarrierName, TransportMode,
       count(*)                                                    AS Shipments,
       round(avg(DistanceMiles), 0)                                AS AvgDistanceMiles,
       round(avg(TransitHours), 1)                                 AS AvgTransitHours,
       round(100.0 * sum(OTIF) / count(*), 2)                      AS OTIFPct,
       round(100.0 * sum(OnTime) / count(*), 2)                    AS OnTimePct,
       sum(FreightCostUSD)                                         AS FreightCostUSD,
       round(sum(FreightCostUSD) / nullif(sum(ShippedPacks), 0), 4) AS FreightCostPerPackUSD,
       round(sum(FreightCostUSD) / nullif(sum(DistanceMiles), 0), 2) AS FreightCostPerMileUSD,
       round(avg(TransitMKTC), 2)                                  AS AvgTransitMKTC,
       sum(ShockEvents)                                            AS ShockEvents,
       sum(TempExcursions)                                         AS TempExcursions
FROM vw_bi_shipment_cold_chain
GROUP BY ALL;

-- ------------------------------------------------------- traceability
CREATE OR REPLACE VIEW vw_bi_lot_traceability AS
SELECT l.WarehouseLotID,
       m.MedicineID, m.MedName, m.TherapeuticClass, m.ColdChainFlag,
       b.ProductionBatchID, b.ManufactureDate, b.ReleaseDate, b.BatchExpiryDate,
       p.PlantID, p.PlantName,
       s.ShipmentID, l.ShipmentLineNumber, c.CarrierName, c.TransportMode,
       dd.FullDate AS DispatchDate, ad.FullDate AS DeliveryDate,
       w.Region, w.WarehouseID, w.WarehouseName, z.StorageZoneID, z.ZoneType,
       fs.FullDate AS FirstStockDate, av.FullDate AS AvailableDate,
       ls.FullDate AS LastSnapshotDate, ex.FullDate AS ExitDate,
       l.ReleaseToStockDays, l.QuarantineDays, l.StorageDays, l.TransitHours,
       l.ShippedPacks, l.ReceivedPacks, l.DamagedInTransitPacks, l.CurrentOnHandPacks,
       l.PacksShippedOut, l.PacksExpired,
       l.TransitReadings, l.TransitMinTempC, l.TransitMaxTempC, l.TransitMKTC,
       l.TransitMinutesOutOfRange, l.TransitMaxShockG, l.TransitShockAlerts,
       l.ZoneMonitored, l.StorageReadings, l.StorageMinTempC, l.StorageMaxTempC, l.StorageMKTC,
       l.StorageMinutesOutOfRange, l.ExcursionCount, l.WorstSeverity, l.ColdChainStatus,
       l.UnitCostUSD, l.CurrentValueUSD, l.ValueUnderReviewUSD
FROM Fact_Lot_Traceability l
JOIN DimMedicine m      ON m.MedicineKey = l.MedicineKey
JOIN DimBatch b         ON b.BatchKey = l.BatchKey
JOIN DimPlant p         ON p.PlantKey = l.PlantKey
JOIN DimShipment s      ON s.ShipmentKey = l.ShipmentKey
JOIN DimCarrier c       ON c.CarrierKey = l.CarrierKey
JOIN DimWarehouse w     ON w.WarehouseKey = l.WarehouseKey
JOIN DimStorageZone z   ON z.StorageZoneKey = l.StorageZoneKey
LEFT JOIN DimDate dd    ON dd.DateKey = l.DispatchDateKey
LEFT JOIN DimDate ad    ON ad.DateKey = l.DeliveryDateKey
LEFT JOIN DimDate fs    ON fs.DateKey = l.FirstStockDateKey
LEFT JOIN DimDate av    ON av.DateKey = l.AvailableDateKey
LEFT JOIN DimDate ls    ON ls.DateKey = l.LastSnapshotDateKey
LEFT JOIN DimDate ex    ON ex.DateKey = l.ExitDateKey;

CREATE OR REPLACE VIEW vw_bi_refresh_info AS
SELECT (SELECT max(EventTimestampUTC) FROM Fact_Sensor_Reading)        AS LatestSensorTimeUTC,
       (SELECT max(MartLoadedAtUTC) FROM Fact_Sensor_Reading)          AS LatestStreamLoadUTC,
       (SELECT max(SnapshotDate) FROM Fact_Inventory_Snapshot)         AS LatestStockSnapshot,
       (SELECT max(FullDate) FROM Fact_Shipment f JOIN DimDate d ON d.DateKey = f.ActualDeliveryDateKey) AS LatestDelivery,
       (SELECT count(*) FROM Fact_Sensor_Reading)                      AS SensorReadings,
       (SELECT count(*) FROM Fact_Thermal_Exposure_Hourly)             AS ExposureHours,
       (SELECT count(*) FROM Fact_Excursion_Event)                     AS Excursions,
       (SELECT count(*) FROM Fact_Excursion_Event WHERE IsOngoing)     AS OngoingExcursions,
       (SELECT count(*) FROM Fact_Lot_Traceability)                    AS Lots,
       (SELECT count(*) FROM Fact_Shipment)                            AS ShipmentLines,
       (SELECT count(*) FROM DimDevice)                                AS Devices;
