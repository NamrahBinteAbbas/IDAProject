-- =====================================================================
-- Phase 3: End-to-End Traceability & Cold Chain Performance Data Mart, DuckDB
-- 01  Tables, sequences, reference data
--
-- Table and column names follow the Phase 3 design in our Milestone 1
-- workbook (Fact_Sensor_Reading, DimDevice, DimTimeOfDay, DimStorageZone
-- built from files 04 and 07). Tables shared with Phase 2 keep exactly the
-- Phase 2 structure, so the two marts can later be joined into one
-- constellation.
--
--   Fact_Sensor_Reading          transaction, 1 row = 1 IoT reading            (design)
--   Fact_Thermal_Exposure_Hourly periodic snapshot, 1 row = 1 device + hour    (added)
--   Fact_Excursion_Event         1 row = 1 continuous excursion of a device    (added)
--   Fact_Lot_Traceability        accumulating snapshot, 1 row = 1 warehouse lot,
--                                batch -> shipment -> warehouse -> zone       (added)
--   Fact_Shipment                transaction, 1 row = 1 shipment line          (Phase 2)
--   Fact_Inventory_Snapshot      periodic snapshot, 1 row = 1 lot on 1 day     (Phase 2)
--
--   Conformed: DimDate (role-playing), DimMedicine, DimLocation, DimWarehouse
--   (SCD 2), DimStorageZone, DimBatch, DimPlant, DimCarrier, DimShipment,
--   DimShipmentFlags, DimInventoryStatus
--   Phase 3: DimDevice, DimTimeOfDay, junk DimSensorStatus
-- Safe to run on every load: nothing here deletes data.
-- =====================================================================

CREATE SEQUENCE IF NOT EXISTS seq_medicine START 1;
CREATE SEQUENCE IF NOT EXISTS seq_location START 1;
CREATE SEQUENCE IF NOT EXISTS seq_warehouse START 1;
CREATE SEQUENCE IF NOT EXISTS seq_storage_zone START 1;
CREATE SEQUENCE IF NOT EXISTS seq_batch START 1;
CREATE SEQUENCE IF NOT EXISTS seq_plant START 1;
CREATE SEQUENCE IF NOT EXISTS seq_carrier START 1;
CREATE SEQUENCE IF NOT EXISTS seq_shipment START 1;
CREATE SEQUENCE IF NOT EXISTS seq_shipment_flags START 1;
CREATE SEQUENCE IF NOT EXISTS seq_inventory_status START 1;
CREATE SEQUENCE IF NOT EXISTS seq_inventory_snapshot START 1;
CREATE SEQUENCE IF NOT EXISTS seq_shipment_line START 1;
CREATE SEQUENCE IF NOT EXISTS seq_device START 1;
CREATE SEQUENCE IF NOT EXISTS seq_sensor_status START 1;
CREATE SEQUENCE IF NOT EXISTS seq_sensor_reading START 1;
CREATE SEQUENCE IF NOT EXISTS seq_excursion START 1;

-- ------------------------------------------------- conformed dimensions
-- Same structure and range as Phase 1 and 2 (2023-2029).
CREATE TABLE IF NOT EXISTS DimDate (
  DateKey      INTEGER PRIMARY KEY,
  FullDate     DATE NOT NULL,
  DayOfMonth   SMALLINT,
  DayName      VARCHAR,
  IsWeekend    BOOLEAN,
  WeekOfYear   SMALLINT,
  MonthNum     SMALLINT,
  MonthName    VARCHAR,
  YearMonth    VARCHAR,
  Quarter      VARCHAR,
  Year         SMALLINT,
  Season       VARCHAR
);

-- Hour of the day (design: Dim.Tables, 24 generated rows). Readings come on
-- the hour or half hour, so the hour is the finest grain the heatmaps need.
CREATE TABLE IF NOT EXISTS DimTimeOfDay (
  TimeKey    SMALLINT PRIMARY KEY,
  HourLabel  VARCHAR(5),
  DayPart    VARCHAR
);

-- Identical to Phase 1 and 2 (columns, SCD rules).
CREATE TABLE IF NOT EXISTS DimMedicine (
  MedicineKey       INTEGER PRIMARY KEY DEFAULT nextval('seq_medicine'),
  MedicineID        VARCHAR NOT NULL,
  InternalSKU       VARCHAR,
  GTIN14            VARCHAR,
  MedName           VARCHAR,
  ICD10Category     VARCHAR,
  DiseaseCategory   VARCHAR,
  TherapeuticClass  VARCHAR,
  DosageStrength    VARCHAR,
  Route             VARCHAR,
  PackSizeBand      VARCHAR,
  BaseUOM           VARCHAR,
  PrescriptionClass VARCHAR,
  ColdChainFlag     BOOLEAN,
  ShelfLifeBand     VARCHAR,
  ProductStatus     VARCHAR,
  EffectiveFrom     DATE,
  EffectiveTo       DATE,
  IsCurrent         BOOLEAN
);

CREATE TABLE IF NOT EXISTS DimLocation (
  LocationKey  INTEGER PRIMARY KEY DEFAULT nextval('seq_location'),
  City         VARCHAR,
  State        VARCHAR,
  Country      VARCHAR
);

-- As in Phase 2: SCD Type 2 on capacity, Type 1 on name and GLN.
CREATE TABLE IF NOT EXISTS DimWarehouse (
  WarehouseKey        INTEGER PRIMARY KEY DEFAULT nextval('seq_warehouse'),
  WarehouseID         VARCHAR NOT NULL,
  WarehouseGLN        VARCHAR,
  WarehouseName       VARCHAR,
  Region              VARCHAR,
  WarehouseType       VARCHAR,
  LocationKey         INTEGER,
  TotalCapacityPacks  INTEGER,
  EffectiveFrom       DATE,
  EffectiveTo         DATE,
  IsCurrent           BOOLEAN
);

-- Outrigger of DimWarehouse. Built from 04 and 07 together (94 zones, as in
-- the design): 84 zones hold stock in 04, 24 zones have a logger in 07, and
-- 14 appear in both. StorageMaxTempC comes from 07 where the zone has a logger.
-- HasLogger is added so the dashboards can tell monitored zones apart.
CREATE TABLE IF NOT EXISTS DimStorageZone (
  StorageZoneKey    INTEGER PRIMARY KEY DEFAULT nextval('seq_storage_zone'),
  StorageZoneID     VARCHAR NOT NULL,
  WarehouseKey      INTEGER,
  ZoneType          VARCHAR,
  StorageCondition  VARCHAR,
  StorageMaxTempC   SMALLINT,
  HasLogger         BOOLEAN DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS DimBatch (
  BatchKey               INTEGER PRIMARY KEY DEFAULT nextval('seq_batch'),
  ProductionBatchID      VARCHAR NOT NULL,
  BatchExpiryDate        DATE,
  StandardBatchSizePacks INTEGER,
  ManufactureDate        DATE,
  ReleaseDate            DATE,
  TotalShelfLifeDays     INTEGER,
  CostPerReleasedPackUSD DECIMAL(12,4)
);

CREATE TABLE IF NOT EXISTS DimPlant (
  PlantKey   INTEGER PRIMARY KEY DEFAULT nextval('seq_plant'),
  PlantID    VARCHAR NOT NULL,
  PlantGLN   VARCHAR,
  PlantName  VARCHAR
);

CREATE TABLE IF NOT EXISTS DimCarrier (
  CarrierKey     INTEGER PRIMARY KEY DEFAULT nextval('seq_carrier'),
  CarrierID      VARCHAR NOT NULL,
  CarrierName    VARCHAR,
  TransportMode  VARCHAR
);

-- Type 0 as in Phase 2. IsInferred is added for late-arriving shipments: a
-- GPS logger starts sending readings when the truck leaves, but the delivery
-- record (file 03) only arrives once the shipment is delivered. The reading is
-- loaded straight away against an "inferred" shipment row (ID and SSCC from the
-- logger), and the row is completed when 03 arrives. Live in-transit alerts
-- would be impossible if readings had to wait for the delivery record.
CREATE TABLE IF NOT EXISTS DimShipment (
  ShipmentKey  INTEGER PRIMARY KEY DEFAULT nextval('seq_shipment'),
  ShipmentID   VARCHAR NOT NULL,
  SSCC18       VARCHAR,
  SealNumber   VARCHAR,
  IsInferred   BOOLEAN DEFAULT FALSE
);

-- Design: DeviceID, DeviceType, AssetType, all Type 0.
-- Added (Type 1): how often the logger reports (180 min in the zones, 30 or
-- 60 min on a truck), used to turn readings into minutes of exposure, and the
-- alarm limits configured on the logger (StorageMin/MaxTempC, MaxHumidityPct
-- in file 07). The configured limits are the fallback when the medicines in
-- the zone or on the truck are not known yet.
CREATE TABLE IF NOT EXISTS DimDevice (
  DeviceKey                 INTEGER PRIMARY KEY DEFAULT nextval('seq_device'),
  DeviceID                  VARCHAR NOT NULL,
  DeviceType                VARCHAR,
  AssetType                 VARCHAR,
  ReportingIntervalMinutes  SMALLINT,
  ConfiguredMinTempC        DECIMAL(5,1),
  ConfiguredMaxTempC        DECIMAL(5,1),
  ConfiguredMaxHumidityPct  DECIMAL(5,1),
  FirstReadingUTC           TIMESTAMP,
  LastReadingUTC            TIMESTAMP
);

-- Junk dimensions. Flags are kept as Y / N text, as in the source.
CREATE TABLE IF NOT EXISTS DimShipmentFlags (
  ShipmentFlagsKey          INTEGER PRIMARY KEY DEFAULT nextval('seq_shipment_flags'),
  ColdChainRequiredFlag     VARCHAR,
  OnTimeDeliveryFlag        VARCHAR,
  InFullDeliveryFlag        VARCHAR,
  OTIFFlag                  VARCHAR,
  DeliveryExceptionReason   VARCHAR,
  ShipmentStatus            VARCHAR,
  TemperatureExcursionFlag  VARCHAR,
  ProofOfDeliveryFlag       VARCHAR
);

CREATE TABLE IF NOT EXISTS DimInventoryStatus (
  InventoryStatusKey       INTEGER PRIMARY KEY DEFAULT nextval('seq_inventory_status'),
  InventoryStatus          VARCHAR,
  StockoutFlag             VARCHAR,
  NearExpiryFlag           VARCHAR,
  FEFOComplianceFlag       VARCHAR,
  CycleCountPerformedFlag  VARCHAR,
  WarehouseActivityStatus  VARCHAR
);

-- Added in Phase 3: the logger's own status flags on each reading, packed
-- into one junk dimension (same idea as DimInventoryStatus for file 04).
-- These are what the DEVICE said; the mart's own breach check against the
-- medicine limits is stored on the fact.
CREATE TABLE IF NOT EXISTS DimSensorStatus (
  SensorStatusKey        INTEGER PRIMARY KEY DEFAULT nextval('seq_sensor_status'),
  TemperatureBreachFlag  VARCHAR,
  HumidityBreachFlag     VARCHAR,
  ThresholdBreachFlag    VARCHAR,
  AlertSeverity          VARCHAR,
  ReadingQuality         VARCHAR,
  LateArrivalFlag        VARCHAR,
  DoorOpenFlag           VARCHAR
);

-- Unknown members (key -1). Fact_Sensor_Reading points here when a value is
-- blank by nature: a zone logger has no shipment, a truck logger has no
-- warehouse or zone (Transform.OLTP rule 61).
INSERT INTO DimBatch (BatchKey, ProductionBatchID)
SELECT -1, 'UNKNOWN' WHERE NOT EXISTS (SELECT 1 FROM DimBatch WHERE BatchKey = -1);
INSERT INTO DimPlant (PlantKey, PlantID, PlantName)
SELECT -1, 'UNKNOWN', 'Unknown' WHERE NOT EXISTS (SELECT 1 FROM DimPlant WHERE PlantKey = -1);
INSERT INTO DimCarrier (CarrierKey, CarrierID, CarrierName, TransportMode)
SELECT -1, 'UNKNOWN', 'Unknown', 'Unknown' WHERE NOT EXISTS (SELECT 1 FROM DimCarrier WHERE CarrierKey = -1);
INSERT INTO DimShipment (ShipmentKey, ShipmentID)
SELECT -1, 'NONE (warehouse logger)' WHERE NOT EXISTS (SELECT 1 FROM DimShipment WHERE ShipmentKey = -1);
INSERT INTO DimStorageZone (StorageZoneKey, StorageZoneID, WarehouseKey, ZoneType)
SELECT -1, 'NONE (in transit)', -1, 'In transit' WHERE NOT EXISTS (SELECT 1 FROM DimStorageZone WHERE StorageZoneKey = -1);
INSERT INTO DimLocation (LocationKey, City, State, Country)
SELECT -1, 'Unknown', 'Unknown', 'Unknown' WHERE NOT EXISTS (SELECT 1 FROM DimLocation WHERE LocationKey = -1);
INSERT INTO DimWarehouse (WarehouseKey, WarehouseID, WarehouseName, Region, WarehouseType, LocationKey,
                          EffectiveFrom, EffectiveTo, IsCurrent)
SELECT -1, 'NONE (in transit)', 'In transit', 'In transit', 'In transit', -1,
       DATE '1900-01-01', DATE '9999-12-31', TRUE
WHERE NOT EXISTS (SELECT 1 FROM DimWarehouse WHERE WarehouseKey = -1);

-- ------------------------------------------------------ reference data
-- Price history from the product master (a new master row = a new price)
CREATE TABLE IF NOT EXISTS ref_medicine_price (
  MedicineID                VARCHAR,
  EffectiveFrom             DATE,
  EffectiveTo               DATE,
  UnitManufacturingCostUSD  DECIMAL(12,4),
  WholesalePriceUSD         DECIMAL(12,4),
  RecommendedRetailPriceUSD DECIMAL(12,4),
  PRIMARY KEY (MedicineID, EffectiveFrom)
);

-- Storage limits per medicine from the product master (Type 1: latest values).
-- Kept outside DimMedicine so the conformed Phase 1 dimension stays unchanged.
-- These are the "medicine allowed limits" the dynamic range check uses.
CREATE TABLE IF NOT EXISTS ref_medicine_storage (
  MedicineID       VARCHAR NOT NULL,   -- unique, but no PK constraint (see Fact_Lot_Traceability)
  ColdChainFlag    VARCHAR,
  StorageMinTempC  DECIMAL(5,1),
  StorageMaxTempC  DECIMAL(5,1),
  MaxHumidityPct   DECIMAL(5,1)
);

-- All cold chain thresholds in one place, so they can be changed without
-- touching any SQL. Read by mart.py and written into the SQL as {{name}}.
CREATE TABLE IF NOT EXISTS ref_cold_chain_policy (
  parameter    VARCHAR PRIMARY KEY,
  value        DOUBLE,
  description  VARCHAR
);
INSERT INTO ref_cold_chain_policy
SELECT * FROM (VALUES
  ('major_temp_deviation_c', 1.0, 'An excursion that goes 1 C or more outside the allowed range is at least Major'),
  ('critical_temp_deviation_c', 3.0, 'An excursion that goes 3 C or more outside the allowed range is Critical (the loggers use the same 3 C step)'),
  ('major_consecutive_readings', 2, 'Two readings in a row outside the range = at least Major (it lasted)'),
  ('critical_consecutive_readings', 3, 'Three readings in a row outside the range = Critical'),
  ('major_humidity_deviation_pct', 5.0, 'Humidity 5 points or more above the limit = Major'),
  ('critical_humidity_deviation_pct', 10.0, 'Humidity 10 points or more above the limit = Critical'),
  ('shock_major_g', 2.5, 'Shock of 2.5 g or more = Major (the loggers raise a Warning from 2.5 g)'),
  ('shock_critical_g', 3.5, 'Shock of 3.5 g or more = Critical (the loggers raise Critical from 3.5 g)'),
  ('max_gap_factor', 2, 'A reading stands for at most 2x the logger interval (a logger that went quiet is not counted as hours out of range)'),
  ('mkt_delta_h_over_r', 10000, 'Mean kinetic temperature: activation energy / gas constant in kelvin (83.144 kJ/mol, the ICH default)'),
  ('alert_min_severity', 2, 'Raise an alert for Major (2) and Critical (3) excursions; Minor ones are only logged'),
  ('live_window_hours', 48, 'The "live" dashboard pages show the last N hours of sensor time')
) v(parameter, value, description)
WHERE NOT EXISTS (SELECT 1 FROM ref_cold_chain_policy r WHERE r.parameter = v.parameter);

-- -------------------------------------------------------------- facts
-- Phase 2 facts, unchanged. In Phase 3 they give each reading its context:
-- what was in a zone on a given day, and what was on a truck.
CREATE TABLE IF NOT EXISTS Fact_Inventory_Snapshot (
  InventorySnapshotKey      BIGINT PRIMARY KEY DEFAULT nextval('seq_inventory_snapshot'),
  SnapshotDateKey           INTEGER NOT NULL,
  SnapshotDate              DATE NOT NULL,
  MedicineKey               INTEGER NOT NULL,
  BatchKey                  INTEGER NOT NULL,
  InboundShipmentKey        INTEGER NOT NULL,
  WarehouseKey              INTEGER NOT NULL,
  StorageZoneKey            INTEGER NOT NULL,
  InventoryStatusKey        INTEGER NOT NULL,
  InventorySnapshotID       VARCHAR NOT NULL,
  WarehouseLotID            VARCHAR NOT NULL,
  InboundShipmentLineNumber SMALLINT,
  DaysToExpiry              INTEGER,
  OpeningQuantityPacks      INTEGER,
  ReceivedQuantityPacks     INTEGER,
  PutawayQuantityPacks      INTEGER,
  QuarantineQuantityPacks   INTEGER,
  AvailableQuantityPacks    INTEGER,
  ReservedQuantityPacks     INTEGER,
  PickedQuantityPacks       INTEGER,
  ShippedQuantityPacks      INTEGER,
  TransferInQuantityPacks   INTEGER,
  TransferOutQuantityPacks  INTEGER,
  DamagedQuantityPacks      INTEGER,
  ExpiredQuantityPacks      INTEGER,
  AdjustmentQuantityPacks   INTEGER,
  ClosingQuantityPacks      INTEGER,
  CycleCountVariancePacks   INTEGER,
  DockToStockHours          DECIMAL(6,2),
  OrderPickingAccuracyPct   DECIMAL(5,2),
  AllocatedBinCapacityPacks INTEGER,
  UsableQuantityPacks       INTEGER,
  DaysRemainingShelfLife    INTEGER,
  ShelfLifeRemainingPct     DECIMAL(6,2),
  ExpiryBucket              VARCHAR,
  ExpiryBucketSort          SMALLINT,
  UnitCostUSD               DECIMAL(12,4),
  UnitWholesalePriceUSD     DECIMAL(12,4),
  InventoryCostValueUSD     DECIMAL(14,2),
  InventoryWholesaleValueUSD DECIMAL(14,2),
  LoadBatchID               VARCHAR
);

CREATE TABLE IF NOT EXISTS Fact_Shipment (
  ShipmentLineKey          BIGINT PRIMARY KEY DEFAULT nextval('seq_shipment_line'),
  DispatchDateKey          INTEGER,
  PromisedDeliveryDateKey  INTEGER,
  ActualDeliveryDateKey    INTEGER,
  MedicineKey              INTEGER NOT NULL,
  BatchKey                 INTEGER NOT NULL,
  ShipmentKey              INTEGER NOT NULL,
  PlantKey                 INTEGER NOT NULL,
  WarehouseKey             INTEGER NOT NULL,
  DestinationLocationKey   INTEGER NOT NULL,
  CarrierKey               INTEGER NOT NULL,
  ShipmentFlagsKey         INTEGER NOT NULL,
  ShipmentLineNumber       SMALLINT NOT NULL,
  ShippedQuantityPacks     INTEGER,
  ReceivedQuantityPacks    INTEGER,
  DamagedQuantityPacks     INTEGER,
  ShortQuantityPacks       INTEGER,
  DistanceMiles            INTEGER,
  TransitHours             INTEGER,
  FreightCostUSD           DECIMAL(12,2),
  FreightCostPerPackUSD    DECIMAL(8,4),
  DeliveryDelayDays        SMALLINT,
  ReleaseToReceiptDays     SMALLINT
);

-- Fact_Sensor_Reading: columns 1-17 of the design, then the added columns.
-- EventTimestampUTC is kept next to the keys: readings are written in that
-- order (DuckDB skips whole row groups on time filters) and it is the
-- partition column of the Parquet lake (one folder per month).
CREATE TABLE IF NOT EXISTS Fact_Sensor_Reading (
  SensorReadingKey      BIGINT PRIMARY KEY DEFAULT nextval('seq_sensor_reading'),
  EventDateKey          INTEGER NOT NULL,
  EventTimeKey          SMALLINT NOT NULL,
  DeviceKey             INTEGER NOT NULL,
  ShipmentKey           INTEGER NOT NULL,
  WarehouseKey          INTEGER NOT NULL,
  StorageZoneKey        INTEGER NOT NULL,
  SensorReadingID       VARCHAR NOT NULL,
  EventSequenceNumber   INTEGER,
  TemperatureC          DECIMAL(5,2),
  RelativeHumidityPct   DECIMAL(5,2),
  ShockG                DECIMAL(6,3),
  BatteryLevelPct       DECIMAL(5,1),
  SignalStrengthDbm     SMALLINT,
  DataLatencySeconds    INTEGER,
  Latitude              DECIMAL(8,4),
  Longitude             DECIMAL(8,4),
  -- added in Phase 3 --------------------------------------------------
  SensorStatusKey       INTEGER NOT NULL,   -- junk dimension: the logger's own flags
  EventTimestampUTC     TIMESTAMP NOT NULL,
  AllowedMinTempC       DECIMAL(5,1),       -- dynamic range: strictest limits of the
  AllowedMaxTempC       DECIMAL(5,1),       -- medicines in the zone that day / on the truck
  AllowedMaxHumidityPct DECIMAL(5,1),
  LimitSource           VARCHAR,            -- 'Medicine' or 'Logger' (no stock known yet)
  TempDeviationC        DECIMAL(5,2),       -- degrees outside the allowed range, 0 inside
  HumidityDeviationPct  DECIMAL(5,2),
  TempOutOfRange        SMALLINT,           -- 1 / 0, so it can be summed
  HumidityOutOfRange    SMALLINT,
  ShockAlert            SMALLINT,
  ExposureMinutes       DECIMAL(6,1),       -- time this reading stands for
  EmittedAtUTC          TIMESTAMP,          -- lineage for the streaming latency KPIs
  StagedAtUTC           TIMESTAMP,
  MartLoadedAtUTC       TIMESTAMP,
  LoadBatchID           VARCHAR
);

-- Added: hourly thermal exposure (the brief asks for hourly exposure tables).
-- Every measure can be rolled up: counts and minutes add up, averages are
-- re-weighted with ReadingCount, and mean kinetic temperature is rolled up
-- from MKTSumExp: MKT = (dH/R) / -ln(sum(MKTSumExp) / sum(ReadingCount)) - 273.15
CREATE TABLE IF NOT EXISTS Fact_Thermal_Exposure_Hourly (
  EventDateKey               INTEGER NOT NULL,
  EventTimeKey               SMALLINT NOT NULL,
  HourStartUTC               TIMESTAMP NOT NULL,
  DeviceKey                  INTEGER NOT NULL,
  ShipmentKey                INTEGER NOT NULL,
  WarehouseKey               INTEGER NOT NULL,
  StorageZoneKey             INTEGER NOT NULL,
  ReadingsTaken              INTEGER,   -- readings taken in this hour (a 3-hourly logger: 0 or 1)
  AvgTempC                   DECIMAL(5,2),
  MinTempC                   DECIMAL(5,2),
  MaxTempC                   DECIMAL(5,2),
  AvgHumidityPct             DECIMAL(5,2),
  MaxHumidityPct             DECIMAL(5,2),
  MaxShockG                  DECIMAL(6,3),
  MinBatteryPct              DECIMAL(5,1),
  DoorOpenReadings           INTEGER,
  AllowedMinTempC            DECIMAL(5,1),
  AllowedMaxTempC            DECIMAL(5,1),
  AllowedMaxHumidityPct      DECIMAL(5,1),
  TempOutOfRangeReadings     INTEGER,
  HumidityOutOfRangeReadings INTEGER,
  ShockAlertReadings         INTEGER,
  MinutesMonitored           DECIMAL(8,1),
  MinutesOutOfRange          DECIMAL(8,1),
  MinutesHumidityOutOfRange  DECIMAL(8,1),
  DegreeMinutesOutOfRange    DECIMAL(10,1),
  MaxTempDeviationC          DECIMAL(5,2),
  MKTSumExp                  DOUBLE,
  MKTC                       DECIMAL(5,2),
  ExposureStatus             VARCHAR
);

-- Added: one row per excursion (a run of consecutive readings of one device
-- outside its limits). Severity and the required action follow
-- ref_cold_chain_policy. Rebuilt for a device whenever new readings arrive,
-- so an excursion that is still going on keeps growing.
CREATE TABLE IF NOT EXISTS Fact_Excursion_Event (
  ExcursionKey          BIGINT PRIMARY KEY DEFAULT nextval('seq_excursion'),
  ExcursionID           VARCHAR NOT NULL,   -- DeviceID + type + start time
  StartDateKey          INTEGER,            -- DimDate role: excursion start
  StartTimeKey          SMALLINT,
  EndDateKey            INTEGER,            -- DimDate role: excursion end
  DeviceKey             INTEGER NOT NULL,
  ShipmentKey           INTEGER NOT NULL,
  WarehouseKey          INTEGER NOT NULL,
  StorageZoneKey        INTEGER NOT NULL,
  ExcursionType         VARCHAR,            -- High temperature, Low temperature, Humidity, Shock
  StartUTC              TIMESTAMP,
  EndUTC                TIMESTAMP,
  ReadingCount          INTEGER,
  DurationMinutes       DECIMAL(8,1),
  PeakValue             DECIMAL(7,3),
  AllowedMin            DECIMAL(5,1),
  AllowedMax            DECIMAL(5,1),
  PeakDeviation         DECIMAL(7,3),
  DegreeMinutes         DECIMAL(10,1),
  Severity              VARCHAR,
  SeveritySort          SMALLINT,
  ActionRequired        VARCHAR,
  DeviceAlertSeverity   VARCHAR,            -- the worst severity the logger itself reported
  LimitSource           VARCHAR,
  IsOngoing             BOOLEAN,            -- the device's latest reading is still outside
  AffectedLots          INTEGER,
  PacksAtRisk           INTEGER,
  ValueAtRiskUSD        DECIMAL(14,2),
  FirstEmittedAtUTC     TIMESTAMP,
  DetectedAtUTC         TIMESTAMP
);

-- Added: end-to-end traceability. One row per warehouse lot (= one shipment
-- line received), following it from the batch through the truck into the
-- zone, with the cold chain exposure at every step. Rebuilt on every load
-- (about a thousand lots), so its milestones always reflect the latest data.
-- (No PRIMARY KEY constraint on tables that are deleted and refilled in one
-- transaction: DuckDB cannot delete and re-insert the same key in one
-- transaction. quality.py checks that the keys are unique instead.)
CREATE TABLE IF NOT EXISTS Fact_Lot_Traceability (
  WarehouseLotID              VARCHAR NOT NULL,
  MedicineKey                 INTEGER,
  BatchKey                    INTEGER,
  PlantKey                    INTEGER,
  ShipmentKey                 INTEGER,
  CarrierKey                  INTEGER,
  WarehouseKey                INTEGER,
  StorageZoneKey              INTEGER,
  ReleaseDateKey              INTEGER,    -- DimDate roles: the milestones
  DispatchDateKey             INTEGER,
  DeliveryDateKey             INTEGER,
  FirstStockDateKey           INTEGER,
  AvailableDateKey            INTEGER,
  LastSnapshotDateKey         INTEGER,
  ExitDateKey                 INTEGER,    -- depleted or expired, NULL while in stock
  ShipmentLineNumber          SMALLINT,
  ShippedPacks                INTEGER,
  ReceivedPacks               INTEGER,
  DamagedInTransitPacks       INTEGER,
  CurrentOnHandPacks          INTEGER,
  PacksShippedOut             INTEGER,
  PacksExpired                INTEGER,
  ReleaseToStockDays          INTEGER,
  QuarantineDays              INTEGER,
  StorageDays                 INTEGER,
  TransitHours                INTEGER,
  TransitReadings             INTEGER,
  TransitMinTempC             DECIMAL(5,2),
  TransitMaxTempC             DECIMAL(5,2),
  TransitMKTC                 DECIMAL(5,2),
  TransitMinutesOutOfRange    DECIMAL(8,1),
  TransitMaxShockG            DECIMAL(6,3),
  TransitShockAlerts          INTEGER,
  ZoneMonitored               VARCHAR,    -- Y if the lot's zone has a logger
  StorageReadings             INTEGER,
  StorageMinTempC             DECIMAL(5,2),
  StorageMaxTempC             DECIMAL(5,2),
  StorageMKTC                 DECIMAL(5,2),
  StorageMinutesOutOfRange    DECIMAL(8,1),
  ExcursionCount              INTEGER,    -- temperature + humidity excursions (shocks are counted in TransitShockAlerts)
  WorstSeverity               VARCHAR,
  ColdChainStatus             VARCHAR,    -- Intact / Minor excursion / Review required / Quarantine review / Not monitored
  UnitCostUSD                 DECIMAL(12,4),
  CurrentValueUSD             DECIMAL(14,2),
  ValueUnderReviewUSD         DECIMAL(14,2)
);

-- ---------------------------------------------- helper / summary tables
-- What was stored in each zone on each day (from the lot snapshots), with the
-- strictest storage limits of those medicines. Drives the dynamic range check
-- for zone loggers and the value at risk of a zone excursion.
CREATE TABLE IF NOT EXISTS agg_zone_stock_daily (
  StorageZoneID          VARCHAR,
  SnapshotDate           DATE,
  Lots                   INTEGER,
  Medicines              INTEGER,
  ColdChainMedicines     INTEGER,
  OnHandPacks            BIGINT,
  StockValueUSD          DECIMAL(16,2),
  AllowedMinTempC        DECIMAL(5,1),
  AllowedMaxTempC        DECIMAL(5,1),
  AllowedMaxHumidityPct  DECIMAL(5,1),
  IncompatibleMix        BOOLEAN
);

-- What was on each truck (from the shipment lines), with the strictest limits.
CREATE TABLE IF NOT EXISTS agg_shipment_cargo (
  ShipmentID             VARCHAR NOT NULL,
  ShipmentKey            INTEGER,
  CarrierKey             INTEGER,
  PlantKey               INTEGER,
  WarehouseKey           INTEGER,
  DispatchDate           DATE,
  ActualDeliveryDate     DATE,
  TransitHours           INTEGER,
  Lines                  INTEGER,
  Medicines              INTEGER,
  ColdChainCargo         VARCHAR,
  ShippedPacks           BIGINT,
  CargoValueUSD          DECIMAL(16,2),
  AllowedMinTempC        DECIMAL(5,1),
  AllowedMaxTempC        DECIMAL(5,1),
  AllowedMaxHumidityPct  DECIMAL(5,1)
);

-- ------------------------------------------------------- ETL bookkeeping
-- pipeline = 'batch' (files 01-04) or 'stream' (file 07); the two pipelines
-- keep separate watermarks so they never wait for each other.
CREATE TABLE IF NOT EXISTS etl_watermark (
  source_table     VARCHAR PRIMARY KEY,
  pipeline         VARCHAR,
  loaded_until     TIMESTAMPTZ,
  pending_until    TIMESTAMPTZ,
  pending_rows     BIGINT
);

CREATE TABLE IF NOT EXISTS etl_run (
  run_id           VARCHAR,
  pipeline         VARCHAR,
  started_at       TIMESTAMP,
  affected_from    DATE,
  affected_to      DATE,
  finished_at      TIMESTAMP
);

-- devices whose readings changed in the current load, and from when; the
-- hourly exposure and the excursions are rebuilt for exactly these
CREATE TABLE IF NOT EXISTS etl_sensor_affected (
  DeviceKey   INTEGER,
  FromUTC     TIMESTAMP
);

-- months of the Parquet lake that need to be written again
CREATE TABLE IF NOT EXISTS etl_lake_dirty (
  YearMonth   VARCHAR
);

CREATE TABLE IF NOT EXISTS etl_rejects (
  source_table VARCHAR,
  record_id    VARCHAR,
  reason       VARCHAR,
  logged_at    TIMESTAMP
);

CREATE OR REPLACE TABLE map_dosage_form (raw_form VARCHAR, abbr VARCHAR);
INSERT INTO map_dosage_form VALUES
  ('Tablet', 'Tab'),
  ('Capsule', 'Cap'),
  ('Modified-release tablet', 'MR Tab'),
  ('Gastro-resistant tablet', 'GR Tab'),
  ('Gastro-resistant capsule', 'GR Cap'),
  ('Effervescent tablet', 'Eff Tab'),
  ('Solution for injection', 'Inj Sol'),
  ('Pre-filled pen', 'Pen'),
  ('Metered-dose inhaler', 'MDI'),
  ('Dry-powder inhaler', 'DPI'),
  ('Inhalation capsule', 'Inh Cap'),
  ('Oral solution', 'Oral Sol'),
  ('Nebulizer solution', 'Neb Sol');

-- DimDate (2023-01-01 to 2029-12-31, same as Phase 1 and 2)
INSERT INTO DimDate
SELECT CAST(strftime(d, '%Y%m%d') AS INTEGER),
       d, day(d), dayname(d), isodow(d) >= 6, weekofyear(d), month(d), monthname(d),
       strftime(d, '%Y-%m'), 'Q' || quarter(d), year(d),
       CASE WHEN month(d) IN (12, 1, 2) THEN 'Winter'
            WHEN month(d) IN (3, 4, 5)  THEN 'Spring'
            WHEN month(d) IN (6, 7, 8)  THEN 'Summer'
            ELSE 'Autumn' END
FROM (SELECT CAST(ts AS DATE) AS d
      FROM generate_series(DATE '2023-01-01', DATE '2029-12-31', INTERVAL 1 DAY) AS t(ts)) c
WHERE NOT EXISTS (SELECT 1 FROM DimDate x WHERE x.FullDate = c.d);

-- DimTimeOfDay (24 rows; day parts as in the design)
INSERT INTO DimTimeOfDay
SELECT h, lpad(CAST(h AS VARCHAR), 2, '0') || ':00',
       CASE WHEN h < 6 THEN 'Night' WHEN h < 12 THEN 'Morning'
            WHEN h < 18 THEN 'Afternoon' ELSE 'Evening' END
FROM range(24) t(h)
WHERE NOT EXISTS (SELECT 1 FROM DimTimeOfDay x WHERE x.TimeKey = t.h);
