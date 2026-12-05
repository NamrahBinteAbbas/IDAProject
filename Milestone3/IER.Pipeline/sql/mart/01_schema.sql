-- =====================================================================
-- Phase 2: Inventory, Expiry & Replenishment (IER) Data Mart, DuckDB
-- 01  Tables, sequences, reference data
--
-- Table and column names follow the Phase 2 design in our Milestone 1
-- workbook (Fact.Table and Dim.Tables sheets).
--
--   Fact_Inventory_Snapshot   periodic snapshot, 1 row = 1 lot on 1 day
--   Fact_Inventory_Position   periodic snapshot, 1 row = 1 warehouse + medicine on 1 day
--                             (derived from the lot snapshot, holds the stockout risk)
--   Fact_Manufacturing        accumulating snapshot, 1 row = 1 manufacturing order / batch
--   Fact_Shipment             transaction, 1 row = 1 plant-to-warehouse shipment line
--
--   Conformed with Phase 1: DimDate (role-playing), DimMedicine, DimLocation
--   Phase 2: DimWarehouse (SCD 2 on capacity), DimStorageZone (outrigger),
--            DimBatch, DimPlant, DimCarrier, DimShipment,
--            junk: DimInventoryStatus, DimShipmentFlags, DimMfgProfile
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
CREATE SEQUENCE IF NOT EXISTS seq_mfg_profile START 1;
CREATE SEQUENCE IF NOT EXISTS seq_inventory_status START 1;
CREATE SEQUENCE IF NOT EXISTS seq_inventory_snapshot START 1;
CREATE SEQUENCE IF NOT EXISTS seq_manufacturing START 1;
CREATE SEQUENCE IF NOT EXISTS seq_shipment_line START 1;

-- ------------------------------------------------- conformed dimensions
-- Same structure and range as Phase 1 (2023-2029, as in the workbook).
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

-- Identical to Phase 1 (columns, SCD rules), so the two marts join on it.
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

-- Same as Phase 1 (City + State + Country is the natural key). Here it is
-- filled from the delivery destinations, i.e. the warehouse role.
CREATE TABLE IF NOT EXISTS DimLocation (
  LocationKey  INTEGER PRIMARY KEY DEFAULT nextval('seq_location'),
  City         VARCHAR,
  State        VARCHAR,
  Country      VARCHAR
);

-- --------------------------------------------------- Phase 2 dimensions
-- SCD Type 2 on capacity (a capacity change starts a new version on the first
-- snapshot date that shows it), Type 1 on name and GLN.
-- Region and WarehouseType are our additions (worked out from the warehouse
-- name) for the regional dashboard; LocationKey is an outrigger to DimLocation
-- so a warehouse's city and state can be shown without going through a shipment.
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

-- Snowflaked (outrigger): each zone points to its warehouse. The key is the
-- warehouse version that was current when the zone first appeared; zones do
-- not change when a warehouse gets a new capacity version.
CREATE TABLE IF NOT EXISTS DimStorageZone (
  StorageZoneKey    INTEGER PRIMARY KEY DEFAULT nextval('seq_storage_zone'),
  StorageZoneID     VARCHAR NOT NULL,
  WarehouseKey      INTEGER,
  ZoneType          VARCHAR,
  StorageCondition  VARCHAR,
  StorageMaxTempC   SMALLINT
);

-- BatchExpiryDate and StandardBatchSizePacks as designed. ManufactureDate,
-- ReleaseDate, TotalShelfLifeDays and CostPerReleasedPackUSD are added because
-- the shelf-life % and the stock value need them on every lot snapshot.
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

CREATE TABLE IF NOT EXISTS DimShipment (
  ShipmentKey  INTEGER PRIMARY KEY DEFAULT nextval('seq_shipment'),
  ShipmentID   VARCHAR NOT NULL,
  SSCC18       VARCHAR,
  SealNumber   VARCHAR
);

-- Junk dimensions: small flag and reason columns packed into one table each.
-- Flags are kept as Y / N text, the same as the source and the design.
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

CREATE TABLE IF NOT EXISTS DimMfgProfile (
  MfgProfileKey          INTEGER PRIMARY KEY DEFAULT nextval('seq_mfg_profile'),
  DemandSignalSource     VARCHAR,
  PlanningRunType        VARCHAR,
  ManufacturingPriority  VARCHAR,
  DelayReason            VARCHAR,
  DeviationFlag          VARCHAR,
  DeviationCategory      VARCHAR,
  QualityTestStatus      VARCHAR,
  BatchStatus            VARCHAR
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

-- Unknown members (key -1). Phase 2 facts reject a row with a missing key (as in
-- the Transform.OLTP sheet); these rows are for the Phase 3 sensor readings,
-- which the workbook points at 'Unknown' when a shipment or zone is blank.
INSERT INTO DimBatch (BatchKey, ProductionBatchID)
SELECT -1, 'UNKNOWN' WHERE NOT EXISTS (SELECT 1 FROM DimBatch WHERE BatchKey = -1);
INSERT INTO DimPlant (PlantKey, PlantID, PlantName)
SELECT -1, 'UNKNOWN', 'Unknown' WHERE NOT EXISTS (SELECT 1 FROM DimPlant WHERE PlantKey = -1);
INSERT INTO DimCarrier (CarrierKey, CarrierID, CarrierName)
SELECT -1, 'UNKNOWN', 'Unknown' WHERE NOT EXISTS (SELECT 1 FROM DimCarrier WHERE CarrierKey = -1);
INSERT INTO DimShipment (ShipmentKey, ShipmentID)
SELECT -1, 'UNKNOWN' WHERE NOT EXISTS (SELECT 1 FROM DimShipment WHERE ShipmentKey = -1);
INSERT INTO DimStorageZone (StorageZoneKey, StorageZoneID, ZoneType)
SELECT -1, 'UNKNOWN', 'Unknown' WHERE NOT EXISTS (SELECT 1 FROM DimStorageZone WHERE StorageZoneKey = -1);
INSERT INTO DimLocation (LocationKey, City, State, Country)
SELECT -1, 'Unknown', 'Unknown', 'Unknown' WHERE NOT EXISTS (SELECT 1 FROM DimLocation WHERE LocationKey = -1);

-- ------------------------------------------------------ reference data
-- Replenishment rules per medicine, straight from the product master
-- (Type 1: always the latest values).
CREATE TABLE IF NOT EXISTS ref_replenishment_policy (
  MedicineID                    VARCHAR PRIMARY KEY,
  SafetyStockDays               INTEGER,
  ReorderReviewCycleDays        INTEGER,
  ManufacturingLeadTimeDays     INTEGER,
  MinimumRemainingShelfLifeDays INTEGER,
  ShelfLifeMonths               INTEGER,
  StandardBatchSizePacks        INTEGER
);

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

-- Thresholds used by the inventory metrics, kept in one place so they can be
-- changed without touching any SQL.
CREATE TABLE IF NOT EXISTS ref_inventory_policy (
  parameter    VARCHAR PRIMARY KEY,
  value        INTEGER,
  description  VARCHAR
);
INSERT INTO ref_inventory_policy
SELECT * FROM (VALUES
  ('demand_window_days', 30, 'Average daily demand = packs shipped over the last N days / N'),
  ('stockout_min_daily_demand', 1, 'An empty shelf only counts as a stockout if average demand is at least N packs a day'),
  ('overstock_cover_days', 180, 'More than N days of cover = overstock (same 180 days the source uses for near expiry)'),
  ('near_expiry_days', 180, 'Lots with N days or less to expiry are near expiry (matches the source NearExpiryFlag)'),
  ('expiry_risk_days', 90, 'Stock expiring within N days counts as financial at-risk value')
) v(parameter, value, description)
WHERE NOT EXISTS (SELECT 1 FROM ref_inventory_policy r WHERE r.parameter = v.parameter);

-- -------------------------------------------------------------- facts
-- Columns 1-30 of the design, plus (marked "added") the calculated measures
-- the Phase 2 brief asks for. SnapshotDate is kept next to the key because it
-- is the partition column of the Parquet lake and DuckDB prunes on it.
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
  DaysToExpiry              INTEGER,       -- as sent by the warehouse system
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
  UsableQuantityPacks       INTEGER,       -- added: closing stock that is not in quarantine
  DaysRemainingShelfLife    INTEGER,       -- added: BatchExpiryDate - SnapshotDate, 0 once expired
  ShelfLifeRemainingPct     DECIMAL(6,2),  -- added: days to expiry / total shelf life of the batch
  ExpiryBucket              VARCHAR,       -- added: Expired, 0-30, 31-60, 61-90, 91-180, Over 180 days
  ExpiryBucketSort          SMALLINT,
  UnitCostUSD               DECIMAL(12,4), -- added: actual batch cost per pack, master cost if unknown
  UnitWholesalePriceUSD     DECIMAL(12,4),
  InventoryCostValueUSD     DECIMAL(14,2),
  InventoryWholesaleValueUSD DECIMAL(14,2),
  LoadBatchID               VARCHAR        -- lineage: which ingestion batch the row came from
);

CREATE TABLE IF NOT EXISTS Fact_Inventory_Position (
  SnapshotDateKey          INTEGER NOT NULL,
  SnapshotDate             DATE NOT NULL,
  WarehouseKey             INTEGER NOT NULL,
  MedicineKey              INTEGER NOT NULL,
  OnHandPacks              INTEGER,
  UsablePacks              INTEGER,
  AvailablePacks           INTEGER,
  QuarantinePacks          INTEGER,
  ShippedPacks             INTEGER,
  LotsOnHand               INTEGER,
  AvgDailyDemandPacks      DECIMAL(12,2),
  DaysOfCover              DECIMAL(12,1),
  SafetyStockPacks         INTEGER,
  ReorderPointPacks        INTEGER,
  OverstockThresholdPacks  INTEGER,
  ShortfallPacks           INTEGER,       -- packs needed to get back to the reorder point
  ExcessPacks              INTEGER,       -- packs above the overstock threshold
  StockStatus              VARCHAR,
  StockStatusSort          SMALLINT,
  StockoutRiskLevel        VARCHAR,
  ProjectedStockoutDate    DATE,
  NearestExpiryDays        INTEGER,
  NearExpiryPacks          INTEGER,
  InventoryCostValueUSD    DECIMAL(14,2),
  ExcessCostValueUSD       DECIMAL(14,2)
);

CREATE TABLE IF NOT EXISTS Fact_Manufacturing (
  ManufacturingKey           BIGINT PRIMARY KEY DEFAULT nextval('seq_manufacturing'),
  OrderDateKey               INTEGER,
  PlannedStartDateKey        INTEGER,
  PlannedCompletionDateKey   INTEGER,
  ActualStartDateKey         INTEGER,
  ActualCompletionDateKey    INTEGER,
  QualitySampleDateKey       INTEGER,
  BatchReleaseDateKey        INTEGER,
  MedicineKey                INTEGER NOT NULL,
  PlantKey                   INTEGER NOT NULL,
  BatchKey                   INTEGER NOT NULL,
  MfgProfileKey              INTEGER NOT NULL,
  ManufacturingOrderID       VARCHAR NOT NULL,
  PlannedQuantityPacks       INTEGER,
  ActualQuantityPacks        INTEGER,
  RejectedQuantityPacks      INTEGER,
  ReleasedQuantityPacks      INTEGER,
  YieldPct                   DECIMAL(5,2),
  ManufacturingLeadTimeDays  SMALLINT,
  SetupHours                 DECIMAL(6,1),
  RunHours                   DECIMAL(6,1),
  DowntimeHours              DECIMAL(6,1),
  DelayDays                  SMALLINT,
  LaborCostUSD               DECIMAL(12,2),
  MaterialCostUSD            DECIMAL(12,2),
  OverheadCostUSD            DECIMAL(12,2),
  TotalManufacturingCostUSD  DECIMAL(12,2),
  CostPerReleasedPackUSD     DECIMAL(8,4)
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
  DeliveryDelayDays        SMALLINT,      -- actual - promised delivery (negative = early)
  ReleaseToReceiptDays     SMALLINT       -- added: batch release -> arrival at the warehouse
);

-- ------------------------------------------- pre-aggregated summary tables
CREATE TABLE IF NOT EXISTS agg_warehouse_daily (
  SnapshotDateKey          INTEGER,
  SnapshotDate             DATE,
  WarehouseKey             INTEGER,
  ActiveSKUs               INTEGER,
  StockoutSKUs             INTEGER,
  CriticalSKUs             INTEGER,
  ReorderSKUs              INTEGER,
  HealthySKUs              INTEGER,
  OverstockSKUs            INTEGER,
  OnHandPacks              BIGINT,
  CapacityPacks            INTEGER,
  CapacityUtilisationPct   DECIMAL(6,2),
  InventoryCostValueUSD    DECIMAL(16,2),
  ExcessCostValueUSD       DECIMAL(16,2),
  NearExpiryPacks          BIGINT
);

CREATE TABLE IF NOT EXISTS agg_fefo_monthly (
  YearMonth                VARCHAR,
  MonthStart               DATE,
  WarehouseKey             INTEGER,
  PickLines                INTEGER,
  CompliantPickLines       INTEGER,
  PacksShipped             BIGINT,
  CompliantPacksShipped    BIGINT
);

-- ------------------------------------------------------- ETL bookkeeping
CREATE TABLE IF NOT EXISTS etl_watermark (
  source_table     VARCHAR PRIMARY KEY,
  loaded_until     TIMESTAMPTZ,
  pending_until    TIMESTAMPTZ,
  pending_rows     BIGINT
);

-- Which snapshot dates the current load touched (drives the partition rebuilds)
CREATE TABLE IF NOT EXISTS etl_run (
  run_id           VARCHAR,
  started_at       TIMESTAMP,
  affected_from    DATE,
  affected_to      DATE,
  finished_at      TIMESTAMP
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

-- DimDate (2023-01-01 to 2029-12-31, same as Phase 1)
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
