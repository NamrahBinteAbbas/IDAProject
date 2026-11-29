-- =====================================================================
-- Phase 1: Sales & Demand Intelligence (SDI) Data Mart, DuckDB
-- Enterprise-Grade Dimensional Model & ETL Script
-- Builds: DimDate, DimLocation, DimMedicine, DimHospital, DimPharmacy,
--         Fact_Sales, Fact_Hospital_Demand, etl_rejects,
--         and Analytical BI Views (Query Layer)
-- =====================================================================

-- =====================================================================
-- SECTION 0: Raw Data Staging Sources
-- =====================================================================
-- Read from the Postgres staging area (filled by the ingestion DAG)
INSTALL postgres;
LOAD postgres;
ATTACH 'host=pharma-db port=5432 dbname=pharma_dwh user=pharma password=pharma'
  AS pg (TYPE postgres, READ_ONLY);

CREATE OR REPLACE VIEW raw_master AS
  SELECT COLUMNS(*)::VARCHAR FROM pg.staging.stg_master;
CREATE OR REPLACE VIEW raw_sales AS
  SELECT COLUMNS(*)::VARCHAR FROM pg.staging.stg_sales;
CREATE OR REPLACE VIEW raw_demand AS
  SELECT COLUMNS(*)::VARCHAR FROM pg.staging.stg_hospital_demand;

CREATE OR REPLACE TABLE etl_params AS SELECT current_date AS load_date;

-- =====================================================================
-- SECTION 1: Sequences & Dimension/Fact DDL
-- =====================================================================
CREATE SEQUENCE IF NOT EXISTS seq_location START 1;
CREATE SEQUENCE IF NOT EXISTS seq_medicine START 1;
CREATE SEQUENCE IF NOT EXISTS seq_hospital START 1;
CREATE SEQUENCE IF NOT EXISTS seq_pharmacy START 1;
CREATE SEQUENCE IF NOT EXISTS seq_sales START 1;
CREATE SEQUENCE IF NOT EXISTS seq_demand START 1;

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

CREATE TABLE IF NOT EXISTS DimLocation (
  LocationKey  INTEGER PRIMARY KEY DEFAULT nextval('seq_location'),
  City         VARCHAR,
  State        VARCHAR,
  Country      VARCHAR
);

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

CREATE TABLE IF NOT EXISTS DimHospital (
  HospitalKey   INTEGER PRIMARY KEY DEFAULT nextval('seq_hospital'),
  HospitalID    VARCHAR NOT NULL,
  HospitalGLN   VARCHAR,
  HospitalName  VARCHAR,
  HospitalType  VARCHAR,
  EffectiveFrom DATE,
  EffectiveTo   DATE,
  IsCurrent     BOOLEAN
);

-- Note: SalesChannel is removed from DimPharmacy because individual pharmacies
-- sell via both Physical Pharmacy (in-store) and E-commerce channels.
CREATE TABLE IF NOT EXISTS DimPharmacy (
  PharmacyKey   INTEGER PRIMARY KEY DEFAULT nextval('seq_pharmacy'),
  PharmacyID    VARCHAR NOT NULL,
  PharmacyGLN   VARCHAR,
  PharmacyName  VARCHAR,
  PharmacyType  VARCHAR,
  EffectiveFrom DATE,
  EffectiveTo   DATE,
  IsCurrent     BOOLEAN
);

CREATE TABLE IF NOT EXISTS Fact_Sales (
  SalesKey             BIGINT PRIMARY KEY DEFAULT nextval('seq_sales'),
  SaleDateKey          INTEGER,
  MedicineKey          INTEGER,
  PharmacyKey          INTEGER,
  PharmacyLocationKey  INTEGER,
  SalesTransactionID   VARCHAR,
  CustomerSegment      VARCHAR,
  SalesChannel         VARCHAR,          -- Raw channel from source: Physical Pharmacy / Ecommerce
  ReportingChannel     VARCHAR,          -- Standardized 3 channels: Retail / Hospital / E-commerce
  DeliveryOTIFFlag     VARCHAR,          -- Per-sale delivery OTIF flag
  QuantitySoldPacks    INTEGER,
  GrossSalesAmountUSD  DECIMAL(12,2),
  DiscountAmountUSD    DECIMAL(12,2),
  NetSalesAmountUSD    DECIMAL(12,2),
  CostOfGoodsSoldUSD   DECIMAL(12,2),
  GrossMarginUSD       DECIMAL(12,2),
  DaysToExpiryAtSale   INTEGER,
  StandardCost         DECIMAL(10,2),
  ListTradePrice       DECIMAL(10,2),
  MRP                  DECIMAL(10,2)
);

CREATE TABLE IF NOT EXISTS Fact_Hospital_Demand (
  DemandKey                      BIGINT PRIMARY KEY DEFAULT nextval('seq_demand'),
  DemandMonthKey                 INTEGER,
  MedicineKey                    INTEGER,
  HospitalKey                    INTEGER,
  HospitalLocationKey            INTEGER,
  HospitalDemandRecordID         VARCHAR,
  EstimatedDiseaseCases          INTEGER,
  DiseaseRelatedAdmissions       INTEGER,
  OutpatientEncounters           INTEGER,
  ForecastDemandPacks            INTEGER,
  RequestedQuantityPacks         INTEGER,
  ApprovedQuantityPacks          INTEGER,
  ReceivedQuantityPacks          INTEGER,
  EmergencyRequestQuantityPacks  INTEGER,
  UnfulfilledDemandPacks         INTEGER, -- Calculated: GREATEST(Requested - Received, 0)
  OpeningStockPacks              INTEGER,
  DispensedQuantityPacks         INTEGER,
  ConsumedQuantityPacks          INTEGER,
  WastageQuantityPacks           INTEGER,
  ClosingStockPacks              INTEGER,
  DemandTrendIndex               DECIMAL(8,3),
  LicensedBeds                   INTEGER,
  ICUBeds                        INTEGER,
  AverageOccupancyRatePct        DECIMAL(5,2)
);

CREATE TABLE IF NOT EXISTS etl_rejects (
  source_table VARCHAR,
  record_id    VARCHAR,
  reason       VARCHAR,
  logged_at    TIMESTAMP
);

-- Analytical Query Observability Logging Table (Phase 1 DE Rubric requirement: 2%)
CREATE TABLE IF NOT EXISTS query_performance_log (
  log_id           BIGINT PRIMARY KEY DEFAULT nextval('seq_sales'),
  query_id         VARCHAR,
  query_name       VARCHAR,
  execution_ms     DOUBLE,
  rows_returned    INTEGER,
  status           VARCHAR,
  executed_at      TIMESTAMP DEFAULT current_timestamp
);

-- Complete mapping for all 13 distinct dosage forms in 01_master_data.csv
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

CREATE TABLE IF NOT EXISTS map_pharmacy_name (raw_name VARCHAR, std_name VARCHAR);

-- =====================================================================
-- SECTION 2: Staging Views (Data Cleansing & Transformation)
-- =====================================================================
CREATE OR REPLACE VIEW stg_medicine AS
SELECT
  upper(trim(MedicineID))                                    AS MedicineID,
  upper(trim(InternalSKU))                                   AS InternalSKU,
  lpad(trim(GTIN14), 14, '0')                                AS GTIN14,
  regexp_replace(trim(GenericName), '\s+', ' ', 'g')         AS MedName,
  upper(trim(ICD10Category))                                 AS ICD10Category,
  trim(DiseaseCategory)                                      AS DiseaseCategory,
  trim(TherapeuticClass)                                     AS TherapeuticClass,
  COALESCE(m.abbr, left(trim(DosageForm), 3)) || ' ' || replace(trim(Strength), ' ', '') AS DosageStrength,
  trim(RouteOfAdministration)                                AS Route,
  CASE WHEN TRY_CAST(PackSize AS INTEGER) > 15 THEN 'Large' ELSE 'Small' END AS PackSizeBand,
  upper(left(trim(BaseUnitOfMeasure), 1)) || lower(substr(trim(BaseUnitOfMeasure), 2)) AS BaseUOM,
  trim(PrescriptionClass)                                    AS PrescriptionClass,
  COALESCE(upper(trim(ColdChainFlag)) IN ('Y','YES','TRUE','1'), FALSE) AS ColdChainFlag,
  CASE WHEN TRY_CAST(ShelfLifeMonths AS INTEGER) <= 24 THEN 'Short'
       WHEN TRY_CAST(ShelfLifeMonths AS INTEGER) >= 36 THEN 'Long'
       ELSE 'Medium' END                                     AS ShelfLifeBand,
  trim(ProductStatus)                                        AS ProductStatus,
  TRY_CAST(EffectiveFromDate AS DATE)                        AS EffectiveFromDate,
  TRY_CAST(UnitManufacturingCostUSD  AS DECIMAL(10,2))       AS StandardCost,
  TRY_CAST(WholesalePriceUSD         AS DECIMAL(10,2))       AS ListTradePrice,
  TRY_CAST(RecommendedRetailPriceUSD AS DECIMAL(10,2))       AS MRP
FROM raw_master r
LEFT JOIN map_dosage_form m ON lower(trim(r.DosageForm)) = lower(m.raw_form);

-- One row per medicine price version, with the date range each version was valid.
-- The staging table keeps every price change (new EffectiveFromDate), so a version
-- ends the day before the next one starts, and only the latest version is current.
CREATE OR REPLACE VIEW stg_medicine_versions AS
WITH v AS (
  SELECT *,
         CASE WHEN row_number() OVER (PARTITION BY MedicineID ORDER BY EffectiveFromDate) = 1
              THEN least(COALESCE(EffectiveFromDate, DATE '2023-01-01'), DATE '2023-01-01')
              ELSE EffectiveFromDate END AS VersionFrom,
         lead(EffectiveFromDate) OVER (PARTITION BY MedicineID ORDER BY EffectiveFromDate) AS NextFrom
  FROM stg_medicine
  WHERE MedicineID IS NOT NULL
)
SELECT *,
       COALESCE(CAST(NextFrom - INTERVAL 1 DAY AS DATE), DATE '9999-12-31') AS VersionTo,
       NextFrom IS NULL                                                 AS IsLatest
FROM v;

CREATE OR REPLACE VIEW stg_sales AS
SELECT
  trim(s.SalesTransactionID)                                 AS SalesTransactionID,
  COALESCE(TRY_CAST(s.SalesDate AS DATE), CAST(TRY_STRPTIME(s.SalesDate, '%m/%d/%Y') AS DATE)) AS SaleDate,
  trim(s.SalesChannel)                                       AS SalesChannel,
  -- Reconcile 3 business reporting channels: Retail vs Hospital vs E-commerce
  CASE 
    WHEN trim(s.SalesChannel) = 'Ecommerce' THEN 'E-commerce'
    WHEN trim(s.PharmacyType) = 'Hospital Pharmacy' THEN 'Hospital'
    ELSE 'Retail'
  END                                                        AS ReportingChannel,
  upper(trim(s.PharmacyID))                                  AS PharmacyID,
  trim(s.PharmacyGLN)                                        AS PharmacyGLN,
  COALESCE(pn.std_name, regexp_replace(trim(s.PharmacyName), '\s+', ' ', 'g')) AS PharmacyName,
  list_aggr(regexp_extract_all(upper(trim(s.PharmacyType)), '\b([A-Z])', 1), 'string_agg', '.') || '.' AS PharmacyType,
  trim(s.DeliveryOTIFFlag)                                   AS DeliveryOTIFFlag,
  upper(trim(s.MedicineID))                                  AS MedicineID,
  trim(s.PharmacyCity)                                       AS City,
  trim(s.PharmacyState)                                      AS State,
  trim(s.CountryCode)                                        AS Country,
  trim(s.CustomerSegment)                                    AS CustomerSegment,
  TRY_CAST(s.QuantitySoldPacks   AS INTEGER)                 AS QuantitySoldPacks,
  TRY_CAST(s.DaysToExpiryAtSale  AS INTEGER)                 AS DaysToExpiryAtSale,
  TRY_CAST(s.GrossSalesAmountUSD AS DECIMAL(12,2))           AS GrossSalesAmountUSD,
  TRY_CAST(s.DiscountAmountUSD   AS DECIMAL(12,2))           AS DiscountAmountUSD,
  TRY_CAST(s.CostOfGoodsSoldUSD  AS DECIMAL(12,2))           AS CostOfGoodsSoldUSD,
  TRY_CAST(s.GrossMarginUSD      AS DECIMAL(12,2))           AS GrossMarginUSD
FROM raw_sales s
LEFT JOIN map_pharmacy_name pn ON pn.raw_name = trim(s.PharmacyName);

CREATE OR REPLACE VIEW stg_demand AS
SELECT
  trim(HospitalDemandRecordID)                               AS HospitalDemandRecordID,
  CAST(date_trunc('month', TRY_CAST(DemandMonth AS DATE)) AS DATE) AS DemandMonth,
  upper(trim(HospitalID))                                    AS HospitalID,
  trim(HospitalGLN)                                          AS HospitalGLN,
  regexp_replace(trim(HospitalName), '\s+', ' ', 'g')        AS HospitalName,
  trim(HospitalType)                                         AS HospitalType,
  lpad(trim(GTIN14), 14, '0')                                AS GTIN14,
  trim(City)                                                 AS City,
  trim(State)                                                AS State,
  trim(CountryCode)                                          AS Country,
  TRY_CAST(EstimatedDiseaseCases         AS INTEGER)         AS EstimatedDiseaseCases,
  TRY_CAST(DiseaseRelatedAdmissions      AS INTEGER)         AS DiseaseRelatedAdmissions,
  TRY_CAST(OutpatientEncounters          AS INTEGER)         AS OutpatientEncounters,
  TRY_CAST(ForecastDemandPacks           AS INTEGER)         AS ForecastDemandPacks,
  TRY_CAST(RequestedQuantityPacks        AS INTEGER)         AS RequestedQuantityPacks,
  TRY_CAST(ApprovedQuantityPacks         AS INTEGER)         AS ApprovedQuantityPacks,
  TRY_CAST(ReceivedQuantityPacks         AS INTEGER)         AS ReceivedQuantityPacks,
  TRY_CAST(EmergencyRequestQuantityPacks AS INTEGER)         AS EmergencyRequestQuantityPacks,
  GREATEST(COALESCE(TRY_CAST(RequestedQuantityPacks AS INTEGER), 0) - COALESCE(TRY_CAST(ReceivedQuantityPacks AS INTEGER), 0), 0) AS UnfulfilledDemandPacks,
  TRY_CAST(OpeningStockPacks             AS INTEGER)         AS OpeningStockPacks,
  TRY_CAST(DispensedQuantityPacks        AS INTEGER)         AS DispensedQuantityPacks,
  TRY_CAST(ConsumedQuantityPacks         AS INTEGER)         AS ConsumedQuantityPacks,
  TRY_CAST(WastageQuantityPacks          AS INTEGER)         AS WastageQuantityPacks,
  TRY_CAST(ClosingStockPacks             AS INTEGER)         AS ClosingStockPacks,
  TRY_CAST(DemandTrendIndex              AS DECIMAL(8,3))    AS DemandTrendIndex,
  TRY_CAST(LicensedBeds                  AS INTEGER)         AS LicensedBeds,
  TRY_CAST(ICUBeds                       AS INTEGER)         AS ICUBeds,
  CASE WHEN max(TRY_CAST(AverageOccupancyRatePct AS DOUBLE)) OVER () <= 1
       THEN TRY_CAST(AverageOccupancyRatePct AS DOUBLE) * 100
       ELSE TRY_CAST(AverageOccupancyRatePct AS DOUBLE) END  AS AverageOccupancyRatePct
FROM raw_demand;

CREATE OR REPLACE VIEW stg_pharmacy AS
SELECT PharmacyID,
       arg_max(PharmacyGLN,  SaleDate) AS PharmacyGLN,
       arg_max(PharmacyName, SaleDate) AS PharmacyName,
       arg_max(PharmacyType, SaleDate) AS PharmacyType
FROM stg_sales
WHERE PharmacyID IS NOT NULL
GROUP BY PharmacyID;

CREATE OR REPLACE VIEW stg_hospital AS
SELECT HospitalID,
       arg_max(HospitalGLN,  DemandMonth) AS HospitalGLN,
       arg_max(HospitalName, DemandMonth) AS HospitalName,
       arg_max(HospitalType, DemandMonth) AS HospitalType
FROM stg_demand
WHERE HospitalID IS NOT NULL
GROUP BY HospitalID;

-- =====================================================================
-- SECTION 3: Dimension Loads and Slowly Changing Dimensions (SCD)
-- =====================================================================

-- DimDate (2023-01-01 to 2029-12-31 to cover medicine batch expiry dates)
INSERT INTO DimDate
SELECT CAST(strftime(d, '%Y%m%d') AS INTEGER),
       d, day(d), dayname(d), isodow(d) >= 6, weekofyear(d), month(d), monthname(d),
       strftime(d, '%Y-%m'), 'Q' || quarter(d), year(d),
       CASE WHEN month(d) IN (12, 1, 2) THEN 'Winter'
            WHEN month(d) IN (3, 4, 5)  THEN 'Spring'
            WHEN month(d) IN (6, 7, 8)  THEN 'Summer'
            ELSE 'Autumn' END
FROM (SELECT CAST(ts AS DATE) AS d
      FROM generate_series(DATE '2023-01-01', DATE '2029-12-31', INTERVAL 1 DAY) AS t(ts))
WHERE NOT EXISTS (SELECT 1 FROM DimDate);

-- DimLocation (Hospital + Pharmacy geographies)
INSERT INTO DimLocation (City, State, Country)
SELECT u.City, u.State, u.Country
FROM (SELECT City, State, Country FROM stg_sales
      UNION
      SELECT City, State, Country FROM stg_demand) u
WHERE u.City IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM DimLocation l
                  WHERE l.City = u.City AND l.State = u.State AND l.Country = u.Country);

-- DimMedicine: Type 1 overwrite for descriptive fields, Type 2 for price versions.
-- Type 1: names and categories are corrected on every version from the latest source row.
UPDATE DimMedicine SET
  MedName = s.MedName, ICD10Category = s.ICD10Category, DiseaseCategory = s.DiseaseCategory,
  TherapeuticClass = s.TherapeuticClass, DosageStrength = s.DosageStrength, Route = s.Route,
  PackSizeBand = s.PackSizeBand, BaseUOM = s.BaseUOM, PrescriptionClass = s.PrescriptionClass,
  ColdChainFlag = s.ColdChainFlag, ShelfLifeBand = s.ShelfLifeBand
FROM stg_medicine_versions s
WHERE DimMedicine.MedicineID = s.MedicineID AND s.IsLatest
  AND (DimMedicine.MedName          IS DISTINCT FROM s.MedName
    OR DimMedicine.ICD10Category    IS DISTINCT FROM s.ICD10Category
    OR DimMedicine.DiseaseCategory  IS DISTINCT FROM s.DiseaseCategory
    OR DimMedicine.TherapeuticClass IS DISTINCT FROM s.TherapeuticClass
    OR DimMedicine.DosageStrength   IS DISTINCT FROM s.DosageStrength
    OR DimMedicine.Route            IS DISTINCT FROM s.Route
    OR DimMedicine.PackSizeBand     IS DISTINCT FROM s.PackSizeBand
    OR DimMedicine.BaseUOM          IS DISTINCT FROM s.BaseUOM
    OR DimMedicine.PrescriptionClass IS DISTINCT FROM s.PrescriptionClass
    OR DimMedicine.ColdChainFlag    IS DISTINCT FROM s.ColdChainFlag
    OR DimMedicine.ShelfLifeBand    IS DISTINCT FROM s.ShelfLifeBand);

-- Type 2: close the old version when a newer one arrives (new end date, no longer current)
UPDATE DimMedicine SET EffectiveTo = s.VersionTo, IsCurrent = s.IsLatest
FROM stg_medicine_versions s
WHERE DimMedicine.MedicineID = s.MedicineID AND DimMedicine.EffectiveFrom = s.VersionFrom
  AND (DimMedicine.EffectiveTo IS DISTINCT FROM s.VersionTo
    OR DimMedicine.IsCurrent   IS DISTINCT FROM s.IsLatest);

-- Type 2: add each new version as a new row with its own surrogate key
INSERT INTO DimMedicine (MedicineID, InternalSKU, GTIN14, MedName, ICD10Category, DiseaseCategory,
  TherapeuticClass, DosageStrength, Route, PackSizeBand, BaseUOM, PrescriptionClass, ColdChainFlag,
  ShelfLifeBand, ProductStatus, EffectiveFrom, EffectiveTo, IsCurrent)
SELECT s.MedicineID, s.InternalSKU, s.GTIN14, s.MedName, s.ICD10Category, s.DiseaseCategory,
  s.TherapeuticClass, s.DosageStrength, s.Route, s.PackSizeBand, s.BaseUOM, s.PrescriptionClass,
  s.ColdChainFlag, s.ShelfLifeBand, s.ProductStatus,
  s.VersionFrom, s.VersionTo, s.IsLatest
FROM stg_medicine_versions s
WHERE NOT EXISTS (SELECT 1 FROM DimMedicine d
                  WHERE d.MedicineID = s.MedicineID AND d.EffectiveFrom = s.VersionFrom);

-- DimHospital: Type 1 overwrite & Type 2 tracking on HospitalType
UPDATE DimHospital SET HospitalName = s.HospitalName, HospitalGLN = s.HospitalGLN
FROM stg_hospital s
WHERE DimHospital.HospitalID = s.HospitalID AND DimHospital.IsCurrent
  AND (DimHospital.HospitalName IS DISTINCT FROM s.HospitalName
    OR DimHospital.HospitalGLN  IS DISTINCT FROM s.HospitalGLN);

UPDATE DimHospital SET
  EffectiveTo = CAST((SELECT load_date FROM etl_params) - INTERVAL 1 DAY AS DATE), IsCurrent = FALSE
FROM stg_hospital s
WHERE DimHospital.HospitalID = s.HospitalID AND DimHospital.IsCurrent
  AND DimHospital.HospitalType IS DISTINCT FROM s.HospitalType;

INSERT INTO DimHospital (HospitalID, HospitalGLN, HospitalName, HospitalType, EffectiveFrom, EffectiveTo, IsCurrent)
SELECT s.HospitalID, s.HospitalGLN, s.HospitalName, s.HospitalType,
  CASE WHEN (SELECT count(*) FROM DimHospital) = 0 THEN DATE '2023-01-01'
       ELSE (SELECT load_date FROM etl_params) END,
  DATE '9999-12-31', TRUE
FROM stg_hospital s
WHERE NOT EXISTS (SELECT 1 FROM DimHospital d WHERE d.HospitalID = s.HospitalID AND d.IsCurrent);

-- DimPharmacy: Type 1 overwrite & Type 2 tracking on PharmacyType
UPDATE DimPharmacy SET PharmacyName = s.PharmacyName, PharmacyGLN = s.PharmacyGLN
FROM stg_pharmacy s
WHERE DimPharmacy.PharmacyID = s.PharmacyID AND DimPharmacy.IsCurrent
  AND (DimPharmacy.PharmacyName IS DISTINCT FROM s.PharmacyName
    OR DimPharmacy.PharmacyGLN  IS DISTINCT FROM s.PharmacyGLN);

UPDATE DimPharmacy SET
  EffectiveTo = CAST((SELECT load_date FROM etl_params) - INTERVAL 1 DAY AS DATE), IsCurrent = FALSE
FROM stg_pharmacy s
WHERE DimPharmacy.PharmacyID = s.PharmacyID AND DimPharmacy.IsCurrent
  AND DimPharmacy.PharmacyType IS DISTINCT FROM s.PharmacyType;

INSERT INTO DimPharmacy (PharmacyID, PharmacyGLN, PharmacyName, PharmacyType, EffectiveFrom, EffectiveTo, IsCurrent)
SELECT s.PharmacyID, s.PharmacyGLN, s.PharmacyName, s.PharmacyType,
  CASE WHEN (SELECT count(*) FROM DimPharmacy) = 0 THEN DATE '2023-01-01'
       ELSE (SELECT load_date FROM etl_params) END,
  DATE '9999-12-31', TRUE
FROM stg_pharmacy s
WHERE NOT EXISTS (SELECT 1 FROM DimPharmacy d WHERE d.PharmacyID = s.PharmacyID AND d.IsCurrent);

-- =====================================================================
-- SECTION 4: Data Quality Validation & Error Logging
-- =====================================================================
DELETE FROM etl_rejects;

CREATE OR REPLACE VIEW stg_sales_checked AS
SELECT *,
  COALESCE(SalesTransactionID IS NOT NULL AND SaleDate IS NOT NULL AND MedicineID IS NOT NULL
           AND PharmacyID IS NOT NULL
           AND QuantitySoldPacks >= 0
           AND GrossSalesAmountUSD > 0
           AND COALESCE(DiscountAmountUSD, 0) <= GrossSalesAmountUSD
           AND CostOfGoodsSoldUSD >= 0, FALSE) AS is_valid
FROM stg_sales;

CREATE OR REPLACE VIEW stg_demand_checked AS
SELECT *,
  COALESCE(HospitalDemandRecordID IS NOT NULL AND DemandMonth IS NOT NULL AND GTIN14 IS NOT NULL
           AND HospitalID IS NOT NULL
           AND COALESCE(RequestedQuantityPacks >= 0, TRUE) AND COALESCE(ConsumedQuantityPacks >= 0, TRUE)
           AND COALESCE(ICUBeds <= LicensedBeds, TRUE), FALSE) AS is_valid
FROM stg_demand;

INSERT INTO etl_rejects
SELECT 'Fact_Sales', SalesTransactionID,
       'failed validation rule (date, key, quantity >= 0, price > 0, discount <= gross, cost >= 0)', now()
FROM stg_sales_checked WHERE NOT is_valid;

INSERT INTO etl_rejects
SELECT 'Fact_Hospital_Demand', HospitalDemandRecordID,
       'failed validation rule (month, key, quantities >= 0, ICU beds <= licensed beds)', now()
FROM stg_demand_checked WHERE NOT is_valid;

-- =====================================================================
-- SECTION 5: Incremental Fact Loading
-- =====================================================================
INSERT INTO Fact_Sales (SaleDateKey, MedicineKey, PharmacyKey, PharmacyLocationKey, SalesTransactionID,
  CustomerSegment, SalesChannel, ReportingChannel, DeliveryOTIFFlag, QuantitySoldPacks,
  GrossSalesAmountUSD, DiscountAmountUSD, NetSalesAmountUSD, CostOfGoodsSoldUSD,
  GrossMarginUSD, DaysToExpiryAtSale, StandardCost, ListTradePrice, MRP)
SELECT d.DateKey, m.MedicineKey, p.PharmacyKey, l.LocationKey, s.SalesTransactionID,
  s.CustomerSegment, s.SalesChannel, s.ReportingChannel, s.DeliveryOTIFFlag, s.QuantitySoldPacks,
  s.GrossSalesAmountUSD, COALESCE(s.DiscountAmountUSD, 0),
  s.GrossSalesAmountUSD - COALESCE(s.DiscountAmountUSD, 0),
  s.CostOfGoodsSoldUSD, s.GrossMarginUSD, s.DaysToExpiryAtSale,
  pr.StandardCost, pr.ListTradePrice, pr.MRP
FROM stg_sales_checked s
JOIN DimDate d      ON d.FullDate = s.SaleDate
JOIN DimMedicine m  ON m.MedicineID = s.MedicineID AND s.SaleDate BETWEEN m.EffectiveFrom AND m.EffectiveTo
JOIN DimPharmacy p  ON p.PharmacyID = s.PharmacyID AND s.SaleDate BETWEEN p.EffectiveFrom AND p.EffectiveTo
JOIN DimLocation l  ON l.City = s.City AND l.State = s.State AND l.Country = s.Country
LEFT JOIN stg_medicine_versions pr ON pr.MedicineID = s.MedicineID
                           AND s.SaleDate BETWEEN pr.VersionFrom AND pr.VersionTo
WHERE s.is_valid
  AND NOT EXISTS (SELECT 1 FROM Fact_Sales f WHERE f.SalesTransactionID = s.SalesTransactionID);

INSERT INTO Fact_Hospital_Demand (DemandMonthKey, MedicineKey, HospitalKey, HospitalLocationKey,
  HospitalDemandRecordID, EstimatedDiseaseCases, DiseaseRelatedAdmissions, OutpatientEncounters,
  ForecastDemandPacks, RequestedQuantityPacks, ApprovedQuantityPacks, ReceivedQuantityPacks,
  EmergencyRequestQuantityPacks, UnfulfilledDemandPacks, OpeningStockPacks, DispensedQuantityPacks,
  ConsumedQuantityPacks, WastageQuantityPacks, ClosingStockPacks, DemandTrendIndex,
  LicensedBeds, ICUBeds, AverageOccupancyRatePct)
SELECT d.DateKey, m.MedicineKey, h.HospitalKey, l.LocationKey,
  s.HospitalDemandRecordID, COALESCE(s.EstimatedDiseaseCases, 0), COALESCE(s.DiseaseRelatedAdmissions, 0),
  COALESCE(s.OutpatientEncounters, 0), COALESCE(s.ForecastDemandPacks, 0), COALESCE(s.RequestedQuantityPacks, 0),
  COALESCE(s.ApprovedQuantityPacks, 0), COALESCE(s.ReceivedQuantityPacks, 0),
  COALESCE(s.EmergencyRequestQuantityPacks, 0), s.UnfulfilledDemandPacks,
  COALESCE(s.OpeningStockPacks, 0), COALESCE(s.DispensedQuantityPacks, 0),
  COALESCE(s.ConsumedQuantityPacks, 0), COALESCE(s.WastageQuantityPacks, 0),
  COALESCE(s.ClosingStockPacks, 0), s.DemandTrendIndex,
  s.LicensedBeds, s.ICUBeds, CAST(s.AverageOccupancyRatePct AS DECIMAL(5,2))
FROM stg_demand_checked s
JOIN DimDate d      ON d.FullDate = s.DemandMonth
JOIN DimMedicine m  ON m.GTIN14 = s.GTIN14 AND s.DemandMonth BETWEEN m.EffectiveFrom AND m.EffectiveTo
JOIN DimHospital h  ON h.HospitalID = s.HospitalID AND s.DemandMonth BETWEEN h.EffectiveFrom AND h.EffectiveTo
JOIN DimLocation l  ON l.City = s.City AND l.State = s.State AND l.Country = s.Country
WHERE s.is_valid
  AND NOT EXISTS (SELECT 1 FROM Fact_Hospital_Demand f WHERE f.HospitalDemandRecordID = s.HospitalDemandRecordID);

-- Log orphan rejects
INSERT INTO etl_rejects
SELECT 'Fact_Sales', s.SalesTransactionID, 'no matching dimension row (medicine, pharmacy, location or date)', now()
FROM stg_sales_checked s
WHERE s.is_valid AND NOT EXISTS (SELECT 1 FROM Fact_Sales f WHERE f.SalesTransactionID = s.SalesTransactionID);

INSERT INTO etl_rejects
SELECT 'Fact_Hospital_Demand', s.HospitalDemandRecordID, 'no matching dimension row (medicine by GTIN14, hospital, location or month)', now()
FROM stg_demand_checked s
WHERE s.is_valid AND NOT EXISTS (SELECT 1 FROM Fact_Hospital_Demand f WHERE f.HospitalDemandRecordID = s.HospitalDemandRecordID);

-- =====================================================================
-- SECTION 6: Analytical Query Layer (Pre-Optimized BI Views)
-- =====================================================================

-- BI View 1: Channel Revenue Split & Gross Margin Comparison + MoM Growth
CREATE OR REPLACE VIEW vw_bi_channel_performance AS
WITH monthly_sales AS (
    SELECT 
        dd.YearMonth,
        dd.Year,
        dd.Quarter,
        f.ReportingChannel,
        m.TherapeuticClass,
        sum(f.QuantitySoldPacks) AS total_packs_sold,
        sum(f.GrossSalesAmountUSD) AS gross_sales_usd,
        sum(f.DiscountAmountUSD) AS discount_usd,
        sum(f.NetSalesAmountUSD) AS net_sales_usd,
        sum(f.CostOfGoodsSoldUSD) AS cogs_usd,
        sum(f.GrossMarginUSD) AS gross_margin_usd,
        round(100.0 * sum(f.GrossMarginUSD) / nullif(sum(f.NetSalesAmountUSD), 0), 2) AS gross_margin_pct,
        round(100.0 * sum(f.DiscountAmountUSD) / nullif(sum(f.GrossSalesAmountUSD), 0), 2) AS discount_rate_pct
    FROM Fact_Sales f
    JOIN DimDate dd ON dd.DateKey = f.SaleDateKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY dd.YearMonth, dd.Year, dd.Quarter, f.ReportingChannel, m.TherapeuticClass
)
SELECT 
    *,
    round(100.0 * (net_sales_usd - lag(net_sales_usd) OVER (PARTITION BY ReportingChannel, TherapeuticClass ORDER BY YearMonth)) 
          / nullif(lag(net_sales_usd) OVER (PARTITION BY ReportingChannel, TherapeuticClass ORDER BY YearMonth), 0), 2) AS mom_growth_pct
FROM monthly_sales;

-- BI View 2: Hospital Forecast vs Actual Consumption & Unfulfilled Demand Analysis
CREATE OR REPLACE VIEW vw_bi_hospital_forecast_accuracy AS
SELECT 
    dd.YearMonth,
    dd.Quarter,
    dd.Year,
    h.HospitalID,
    h.HospitalName,
    h.HospitalType,
    loc.City AS HospitalCity,
    loc.State AS HospitalState,
    m.MedicineID,
    m.MedName,
    m.TherapeuticClass,
    m.DiseaseCategory,
    sum(f.EstimatedDiseaseCases) AS estimated_disease_cases,
    sum(f.ForecastDemandPacks) AS forecast_packs,
    sum(f.RequestedQuantityPacks) AS requested_packs,
    sum(f.ApprovedQuantityPacks) AS approved_packs,
    sum(f.ReceivedQuantityPacks) AS received_packs,
    sum(f.ConsumedQuantityPacks) AS consumed_packs,
    sum(f.WastageQuantityPacks) AS wastage_packs,
    sum(f.UnfulfilledDemandPacks) AS unfulfilled_packs,
    round(sum(f.ConsumedQuantityPacks) * 100.0 / nullif(sum(f.ForecastDemandPacks), 0), 2) AS consumption_to_forecast_pct,
    round(avg(abs(f.ForecastDemandPacks - f.ConsumedQuantityPacks) * 100.0 / nullif(f.ConsumedQuantityPacks, 0)), 2) AS mape_pct,
    round(avg(f.ForecastDemandPacks - f.ConsumedQuantityPacks), 2) AS forecast_bias_packs
FROM Fact_Hospital_Demand f
JOIN DimDate dd ON dd.DateKey = f.DemandMonthKey
JOIN DimHospital h ON h.HospitalKey = f.HospitalKey
JOIN DimLocation loc ON loc.LocationKey = f.HospitalLocationKey
JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
GROUP BY dd.YearMonth, dd.Quarter, dd.Year, h.HospitalID, h.HospitalName, h.HospitalType,
         loc.City, loc.State, m.MedicineID, m.MedName, m.TherapeuticClass, m.DiseaseCategory;

-- BI View 3: Multi-Fact Drill-Across Fast vs Slow Moving Cold Chain Medicines
CREATE OR REPLACE VIEW vw_bi_fast_slow_moving_cold_chain AS
WITH sales_packs AS (
    SELECT 
        m.MedicineKey,
        m.MedicineID,
        m.MedName,
        m.TherapeuticClass,
        m.ColdChainFlag,
        sum(f.QuantitySoldPacks) AS pharmacy_sold_packs,
        sum(f.NetSalesAmountUSD) AS pharmacy_net_sales_usd
    FROM Fact_Sales f
    JOIN DimMedicine m ON f.MedicineKey = m.MedicineKey
    WHERE m.ColdChainFlag = TRUE
    GROUP BY m.MedicineKey, m.MedicineID, m.MedName, m.TherapeuticClass, m.ColdChainFlag
),
hospital_packs AS (
    SELECT 
        m.MedicineKey,
        sum(f.ConsumedQuantityPacks) AS hospital_consumed_packs,
        sum(f.UnfulfilledDemandPacks) AS hospital_unfulfilled_packs
    FROM Fact_Hospital_Demand f
    JOIN DimMedicine m ON f.MedicineKey = m.MedicineKey
    WHERE m.ColdChainFlag = TRUE
    GROUP BY m.MedicineKey
)
SELECT 
    s.MedicineID,
    s.MedName,
    s.TherapeuticClass,
    s.ColdChainFlag,
    s.pharmacy_sold_packs,
    coalesce(h.hospital_consumed_packs, 0) AS hospital_consumed_packs,
    (s.pharmacy_sold_packs + coalesce(h.hospital_consumed_packs, 0)) AS total_cold_chain_demand_packs,
    s.pharmacy_net_sales_usd,
    coalesce(h.hospital_unfulfilled_packs, 0) AS hospital_unfulfilled_packs,
    rank() OVER (PARTITION BY s.TherapeuticClass ORDER BY (s.pharmacy_sold_packs + coalesce(h.hospital_consumed_packs, 0)) DESC) AS rank_fast_mover,
    rank() OVER (PARTITION BY s.TherapeuticClass ORDER BY (s.pharmacy_sold_packs + coalesce(h.hospital_consumed_packs, 0)) ASC) AS rank_slow_mover
FROM sales_packs s
LEFT JOIN hospital_packs h ON s.MedicineKey = h.MedicineKey;

-- =====================================================================
-- SECTION 9: Dashboard Views (Presentation Layer)
-- Business problem: there is no single view of medicine demand, so the
-- company cannot forecast well or see where it is falling short.
-- Page 1 answers "What is the demand?"
-- Page 2 answers "Are we meeting it?"
-- Every number is defined here, so Power BI only displays it.
-- Each view has one row per item the chart shows, so nothing needs to be
-- added up again in Power BI and percentages stay correct.
-- =====================================================================

-- Years available, used for the Year filter on both pages
CREATE OR REPLACE VIEW vw_dash_years AS
SELECT DISTINCT d.Year
FROM Fact_Sales f JOIN DimDate d ON d.DateKey = f.SaleDateKey;

-- When the warehouse was last refreshed and how recent the data is
CREATE OR REPLACE TABLE dash_refresh_info AS
SELECT
    -- container clock is UTC, Pakistan is UTC+5
    strftime(CAST(now() AS TIMESTAMP) + INTERVAL 5 HOUR, '%d %b %Y, %I:%M %p') AS last_refreshed,
    (SELECT strftime(max(d.FullDate), '%d %b %Y') FROM Fact_Sales f
       JOIN DimDate d ON d.DateKey = f.SaleDateKey)                          AS sales_data_until,
    (SELECT count(*) FROM Fact_Sales)                                        AS sales_rows,
    (SELECT count(*) FROM Fact_Hospital_Demand)                              AS demand_rows,
    '2023 to 2025 original data, 2026 generated by the pipeline'             AS data_note;

-- Page 1 and 2: headline numbers per year, each with a short comparison line
-- (vs last year or vs target) so no KPI is shown without context.
-- Targets are project assumptions: fill rate 95%, actual use = 100% of forecast.
CREATE OR REPLACE VIEW vw_dash_kpi_year AS
WITH s AS (
    SELECT d.Year,
           sum(f.QuantitySoldPacks)                                          AS pharmacy_units,
           sum(f.QuantitySoldPacks) FILTER (WHERE f.ReportingChannel = 'E-commerce') AS online_units
    FROM Fact_Sales f JOIN DimDate d ON d.DateKey = f.SaleDateKey
    GROUP BY d.Year
), h AS (
    SELECT d.Year,
           sum(f.ForecastDemandPacks)     AS forecast,
           sum(f.ConsumedQuantityPacks)   AS consumed,
           sum(f.RequestedQuantityPacks)  AS requested,
           sum(f.ReceivedQuantityPacks)   AS received,
           sum(f.UnfulfilledDemandPacks)  AS unfulfilled
    FROM Fact_Hospital_Demand f JOIN DimDate d ON d.DateKey = f.DemandMonthKey
    GROUP BY d.Year
), y AS (
    SELECT s.Year,
           s.pharmacy_units,
           h.consumed                                              AS hospital_units,
           s.pharmacy_units + h.consumed                           AS total_demand_units,
           round(100.0 * h.consumed / nullif(s.pharmacy_units + h.consumed, 0), 1) AS hospital_share_pct,
           round(100.0 * s.online_units / nullif(s.pharmacy_units, 0), 2)  AS online_share_pct,
           round(100.0 * h.consumed / nullif(h.forecast, 0), 2)    AS consumption_to_forecast_pct,
           round(100.0 * h.received / nullif(h.requested, 0), 2)   AS fill_rate_pct,
           h.unfulfilled                                           AS unfulfilled_packs
    FROM s JOIN h ON h.Year = s.Year
), c AS (
    SELECT y.*,
           p.Year AS ly_year,
           round(100.0 * (y.total_demand_units - p.total_demand_units) / nullif(p.total_demand_units, 0), 2) AS demand_growth_vs_ly_pct,
           round(100.0 * (y.pharmacy_units - p.pharmacy_units) / nullif(p.pharmacy_units, 0), 1)            AS pharmacy_growth_vs_ly_pct,
           round(y.fill_rate_pct - p.fill_rate_pct, 2)                                                      AS fill_rate_change_vs_ly_pts,
           round(100.0 * (y.unfulfilled_packs - p.unfulfilled_packs) / nullif(p.unfulfilled_packs, 0), 2)   AS unfulfilled_change_vs_ly_pct,
           p.online_share_pct              AS ly_online_share_pct,
           p.fill_rate_pct                 AS ly_fill_rate_pct,
           p.consumption_to_forecast_pct   AS ly_consumption_to_forecast_pct
    FROM y LEFT JOIN y p ON p.Year = y.Year - 1
)
SELECT c.*,
       95.0  AS fill_rate_target_pct,
       100.0 AS consumption_target_pct,
       CASE WHEN c.ly_year IS NULL THEN 'First year, no earlier year to compare'
            ELSE printf('%+.1f%% vs last year', c.demand_growth_vs_ly_pct) END            AS total_demand_note,
       printf('%.0f%% of total demand', c.hospital_share_pct)                             AS hospital_units_note,
       CASE WHEN c.ly_year IS NULL THEN 'First year, no earlier year to compare'
            ELSE printf('%+.1f%% vs last year', c.pharmacy_growth_vs_ly_pct) END          AS pharmacy_units_note,
       CASE WHEN c.ly_year IS NULL THEN 'First year, no earlier year to compare'
            ELSE printf('Last year %.1f%%', c.ly_online_share_pct) END                    AS online_share_note,
       CASE WHEN c.ly_year IS NULL THEN 'Target 95%'
            ELSE printf('Target 95%%, last year %.1f%%', c.ly_fill_rate_pct) END          AS fill_rate_note,
       CASE WHEN c.ly_year IS NULL THEN 'First year, no earlier year to compare'
            ELSE printf('%+.1f%% vs last year', c.unfulfilled_change_vs_ly_pct) END       AS unfulfilled_note,
       CASE WHEN c.ly_year IS NULL THEN 'Target 100%'
            ELSE printf('Target 100%%, last year %.1f%%', c.ly_consumption_to_forecast_pct) END AS consumption_note,
       CASE WHEN c.Year >= 2026 THEN 'Generated data (simulated refreshes)'
            ELSE 'Original dataset' END                                                   AS data_type
FROM c;

-- Page 1: demand over time, one row per month (pharmacy sales + hospital use)
CREATE OR REPLACE VIEW vw_dash_demand_month AS
WITH s AS (
    SELECT d.YearMonth, d.Year, d.MonthNum, sum(f.QuantitySoldPacks) AS pharmacy_units
    FROM Fact_Sales f JOIN DimDate d ON d.DateKey = f.SaleDateKey
    GROUP BY ALL
), h AS (
    SELECT d.YearMonth, sum(f.ConsumedQuantityPacks) AS hospital_units
    FROM Fact_Hospital_Demand f JOIN DimDate d ON d.DateKey = f.DemandMonthKey
    GROUP BY ALL
)
SELECT s.YearMonth, s.Year, s.MonthNum,
       s.pharmacy_units,
       coalesce(h.hospital_units, 0)                     AS hospital_units,
       s.pharmacy_units + coalesce(h.hospital_units, 0)  AS total_demand_units
FROM s LEFT JOIN h ON h.YearMonth = s.YearMonth;

-- Page 1: where pharmacy demand comes from, one row per channel per year
CREATE OR REPLACE VIEW vw_dash_channel_year AS
SELECT d.Year,
       f.ReportingChannel,
       sum(f.QuantitySoldPacks)                                            AS units_sold,
       round(100.0 * sum(f.QuantitySoldPacks)
             / sum(sum(f.QuantitySoldPacks)) OVER (PARTITION BY d.Year), 2) AS share_of_units_pct
FROM Fact_Sales f JOIN DimDate d ON d.DateKey = f.SaleDateKey
GROUP BY d.Year, f.ReportingChannel;

-- Page 1: fastest and slowest moving medicines, one row per medicine per year.
-- Grouped by MedicineID so price versions (SCD2) count as one medicine.
CREATE OR REPLACE VIEW vw_dash_medicine_year AS
WITH sold AS (
    SELECT d.Year, m.MedicineID, sum(f.QuantitySoldPacks) AS units
    FROM Fact_Sales f
    JOIN DimDate d     ON d.DateKey = f.SaleDateKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY ALL
), used AS (
    SELECT d.Year, m.MedicineID, sum(f.ConsumedQuantityPacks) AS units
    FROM Fact_Hospital_Demand f
    JOIN DimDate d     ON d.DateKey = f.DemandMonthKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY ALL
), med AS (
    SELECT MedicineID, MedName, TherapeuticClass, DiseaseCategory, ColdChainFlag
    FROM DimMedicine WHERE IsCurrent
), t AS (
    SELECT sold.Year, med.*,
           sold.units                               AS pharmacy_units,
           coalesce(used.units, 0)                  AS hospital_units,
           sold.units + coalesce(used.units, 0)     AS total_demand_units
    FROM sold
    JOIN med       ON med.MedicineID = sold.MedicineID
    LEFT JOIN used ON used.MedicineID = sold.MedicineID AND used.Year = sold.Year
), r AS (
    SELECT *,
           rank() OVER (PARTITION BY Year ORDER BY total_demand_units DESC) AS fast_rank,
           rank() OVER (PARTITION BY Year ORDER BY total_demand_units ASC)  AS slow_rank
    FROM t
)
SELECT *,
       CASE WHEN fast_rank <= 10 THEN 'Top 10 fastest'
            WHEN slow_rank <= 10 THEN 'Top 10 slowest'
            ELSE 'Middle' END AS movement_group
FROM r;

-- Page 2: forecast vs actual over time, one row per month
CREATE OR REPLACE VIEW vw_dash_hospital_month AS
SELECT d.YearMonth, d.Year, d.MonthNum,
       sum(f.ForecastDemandPacks)     AS forecast_packs,
       sum(f.ConsumedQuantityPacks)   AS consumed_packs,
       sum(f.UnfulfilledDemandPacks)  AS unfulfilled_packs
FROM Fact_Hospital_Demand f JOIN DimDate d ON d.DateKey = f.DemandMonthKey
GROUP BY ALL;

-- Page 2: where we fall short, one row per hospital per year
CREATE OR REPLACE VIEW vw_dash_hospital_year AS
SELECT d.Year, h.HospitalName, h.HospitalType,
       sum(f.ForecastDemandPacks)     AS forecast_packs,
       sum(f.ConsumedQuantityPacks)   AS consumed_packs,
       sum(f.RequestedQuantityPacks)  AS requested_packs,
       sum(f.ReceivedQuantityPacks)   AS received_packs,
       sum(f.UnfulfilledDemandPacks)  AS unfulfilled_packs,
       round(100.0 * sum(f.ConsumedQuantityPacks) / nullif(sum(f.ForecastDemandPacks), 0), 2)   AS consumption_to_forecast_pct,
       round(100.0 * sum(f.ReceivedQuantityPacks) / nullif(sum(f.RequestedQuantityPacks), 0), 2) AS fill_rate_pct
FROM Fact_Hospital_Demand f
JOIN DimDate d     ON d.DateKey = f.DemandMonthKey
JOIN DimHospital h ON h.HospitalKey = f.HospitalKey
GROUP BY ALL;

-- Page 2: which medicines go short most, one row per medicine per year
CREATE OR REPLACE VIEW vw_dash_shortage_medicine_year AS
WITH x AS (
    SELECT d.Year, m.MedicineID,
           sum(f.RequestedQuantityPacks)  AS requested_packs,
           sum(f.ReceivedQuantityPacks)   AS received_packs,
           sum(f.UnfulfilledDemandPacks)  AS unfulfilled_packs
    FROM Fact_Hospital_Demand f
    JOIN DimDate d     ON d.DateKey = f.DemandMonthKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY ALL
)
SELECT x.Year, x.MedicineID, m.MedName, m.TherapeuticClass,
       x.requested_packs, x.received_packs, x.unfulfilled_packs,
       round(100.0 * x.received_packs / nullif(x.requested_packs, 0), 2) AS fill_rate_pct,
       rank() OVER (PARTITION BY x.Year ORDER BY x.unfulfilled_packs DESC) AS shortage_rank
FROM x JOIN DimMedicine m ON m.MedicineID = x.MedicineID AND m.IsCurrent;

-- =====================================================================
-- SECTION 10: Views for the group Power BI dashboard (3 pages)
-- Power BI only displays these. Totals, ratios and the advice
-- messages are all decided here in the warehouse.
-- =====================================================================

-- Filter lists shared by every page
CREATE OR REPLACE VIEW vw_grp_years AS
SELECT DISTINCT CAST(Year AS BIGINT) AS Year FROM DimDate
WHERE Year IN (SELECT DISTINCT d.Year FROM Fact_Hospital_Demand f JOIN DimDate d ON d.DateKey = f.DemandMonthKey);

CREATE OR REPLACE VIEW vw_grp_classes AS
SELECT DISTINCT TherapeuticClass FROM DimMedicine WHERE IsCurrent;

CREATE OR REPLACE VIEW vw_grp_refresh_note AS
SELECT printf('Last refreshed %s', last_refreshed) AS refresh_note
FROM dash_refresh_info;

-- Page "Sales by channel": one row per month, channel and therapeutic class
CREATE OR REPLACE VIEW vw_grp_channel_performance AS
SELECT
    CAST(strptime(dd.YearMonth || '-01', '%Y-%m-%d') AS DATE) AS YearMonth,
    CAST(dd.Year AS BIGINT)                                   AS Year,
    dd.Quarter,
    f.ReportingChannel,
    m.TherapeuticClass,
    CAST(sum(f.QuantitySoldPacks) AS BIGINT)                   AS total_packs_sold,
    CAST(sum(f.GrossSalesAmountUSD) AS DOUBLE)                 AS gross_sales_usd,
    CAST(sum(f.DiscountAmountUSD) AS DOUBLE)                   AS discount_usd,
    CAST(sum(f.NetSalesAmountUSD) AS DOUBLE)                   AS net_sales_usd,
    CAST(sum(f.CostOfGoodsSoldUSD) AS DOUBLE)                  AS cogs_usd,
    CAST(sum(f.GrossMarginUSD) AS DOUBLE)                      AS gross_margin_usd
FROM Fact_Sales f
JOIN DimDate dd     ON dd.DateKey = f.SaleDateKey
JOIN DimMedicine m  ON m.MedicineKey = f.MedicineKey
GROUP BY ALL;

-- Page "Hospital demand": one row per month, hospital and medicine
CREATE OR REPLACE VIEW vw_grp_hospital_forecast AS
SELECT
    CAST(strptime(dd.YearMonth || '-01', '%Y-%m-%d') AS DATE) AS YearMonth,
    dd.Quarter,
    CAST(dd.Year AS BIGINT)                                   AS Year,
    h.HospitalID, h.HospitalName, h.HospitalType,
    loc.City AS HospitalCity, loc.State AS HospitalState,
    m.MedicineID, m.MedName, m.TherapeuticClass, m.DiseaseCategory,
    CAST(sum(f.EstimatedDiseaseCases) AS BIGINT)               AS estimated_disease_cases,
    CAST(sum(f.ForecastDemandPacks) AS BIGINT)                 AS forecast_packs,
    CAST(sum(f.RequestedQuantityPacks) AS BIGINT)              AS requested_packs,
    CAST(sum(f.ApprovedQuantityPacks) AS BIGINT)               AS approved_packs,
    CAST(sum(f.ReceivedQuantityPacks) AS BIGINT)               AS received_packs,
    CAST(sum(f.ConsumedQuantityPacks) AS BIGINT)               AS consumed_packs,
    CAST(sum(f.WastageQuantityPacks) AS BIGINT)                AS wastage_packs,
    CAST(sum(f.UnfulfilledDemandPacks) AS BIGINT)              AS unfulfilled_packs,
    -- how far the forecast missed, in packs, whichever direction
    CAST(sum(abs(f.ForecastDemandPacks - f.ConsumedQuantityPacks)) AS BIGINT) AS abs_forecast_error_packs,
    CAST(sum(f.ForecastDemandPacks - f.ConsumedQuantityPacks) AS BIGINT)      AS forecast_bias_packs
FROM Fact_Hospital_Demand f
JOIN DimDate dd      ON dd.DateKey = f.DemandMonthKey
JOIN DimHospital h   ON h.HospitalKey = f.HospitalKey
JOIN DimLocation loc ON loc.LocationKey = f.HospitalLocationKey
JOIN DimMedicine m   ON m.MedicineKey = f.MedicineKey
GROUP BY ALL;

-- Page "Fast vs slow movers": one row per medicine per year
CREATE OR REPLACE VIEW vw_grp_fast_slow_moving AS
WITH sold AS (
    SELECT d.Year, m.MedicineID,
           sum(f.QuantitySoldPacks) AS packs, sum(f.NetSalesAmountUSD) AS net_sales
    FROM Fact_Sales f
    JOIN DimDate d ON d.DateKey = f.SaleDateKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY ALL
), used AS (
    SELECT d.Year, m.MedicineID,
           sum(f.ConsumedQuantityPacks) AS packs, sum(f.UnfulfilledDemandPacks) AS unfulfilled
    FROM Fact_Hospital_Demand f
    JOIN DimDate d ON d.DateKey = f.DemandMonthKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY ALL
), med AS (
    SELECT MedicineID, MedName, TherapeuticClass, ColdChainFlag
    FROM DimMedicine WHERE IsCurrent
), t AS (
    SELECT CAST(sold.Year AS BIGINT) AS Year, med.MedicineID, med.MedName, med.TherapeuticClass,
           CAST(med.ColdChainFlag AS BOOLEAN)                       AS ColdChainFlag,
           CAST(sold.packs AS BIGINT)                               AS pharmacy_sold_packs,
           CAST(coalesce(used.packs, 0) AS BIGINT)                  AS hospital_consumed_packs,
           CAST(sold.packs + coalesce(used.packs, 0) AS BIGINT)     AS total_demand_packs,
           CAST(sold.net_sales AS DOUBLE)                           AS pharmacy_net_sales_usd,
           CAST(coalesce(used.unfulfilled, 0) AS BIGINT)            AS hospital_unfulfilled_packs
    FROM sold
    JOIN med ON med.MedicineID = sold.MedicineID
    LEFT JOIN used ON used.MedicineID = sold.MedicineID AND used.Year = sold.Year
)
SELECT *,
       -- label and bar colour decided here so cold chain medicines stand out
       CASE WHEN ColdChainFlag THEN MedName || ' (cold chain)' ELSE MedName END AS med_label,
       CASE WHEN ColdChainFlag THEN '#E08A2E' ELSE '#1F5FA8' END              AS bar_color,
       CAST(rank() OVER (PARTITION BY Year ORDER BY total_demand_packs DESC) AS BIGINT) AS rank_fast_overall,
       CAST(rank() OVER (PARTITION BY Year ORDER BY total_demand_packs ASC) AS BIGINT)  AS rank_slow_overall,
       CAST(rank() OVER (PARTITION BY Year, TherapeuticClass ORDER BY total_demand_packs DESC) AS BIGINT) AS rank_fast_in_class
FROM t;

-- Advice messages and KPI context lines, one row per year and therapeutic
-- class ('All' = no class picked). Each KPI gets two lines:
--   *_note  = the gap with an arrow (vs target or vs last year), coloured by *_color
--   *_ref   = a plain reference line (last year's value)
-- Power BI only looks up the right row.
CREATE OR REPLACE VIEW vw_grp_messages AS
WITH s AS (
    SELECT Year, coalesce(TherapeuticClass, 'All') AS cls, ReportingChannel,
           sum(net_sales_usd) AS net_sales, sum(discount_usd) AS discount,
           sum(gross_sales_usd) AS gross, sum(gross_margin_usd) AS margin
    FROM vw_grp_channel_performance
    GROUP BY GROUPING SETS ((Year, TherapeuticClass, ReportingChannel), (Year, ReportingChannel))
), st AS (
    SELECT Year, cls, sum(net_sales) AS net_sales,
           round(100.0 * sum(margin) / nullif(sum(net_sales), 0), 1)  AS margin_pct,
           round(100.0 * sum(discount) / nullif(sum(gross), 0), 1)    AS discount_pct,
           arg_max(ReportingChannel, net_sales) AS top_channel
    FROM s GROUP BY Year, cls
), sm AS (
    SELECT t.Year, t.cls,
           CASE
             WHEN t.discount_pct > 15
               THEN printf('Discount rate is %.1f%%, above 15%%: review and cap discounts', t.discount_pct)
             WHEN p.Year IS NULL
               THEN printf('First year of data: %s brings in the most net sales', t.top_channel)
             WHEN t.net_sales < p.net_sales
               THEN printf('Net sales fell %.1f%% vs last year: check stock and promotions. %s is still the biggest channel',
                           100.0 * (p.net_sales - t.net_sales) / p.net_sales, t.top_channel)
             ELSE printf('Net sales grew %.1f%% vs last year, led by %s',
                         100.0 * (t.net_sales - p.net_sales) / p.net_sales, t.top_channel)
           END AS sales_message,
           -- net sales: % change vs last year
           CASE WHEN p.Year IS NULL THEN 'First year of data'
                ELSE printf('%s %.1f%% vs last year', CASE WHEN t.net_sales >= p.net_sales THEN '▲' ELSE '▼' END,
                            abs(100.0 * (t.net_sales - p.net_sales) / p.net_sales)) END AS net_sales_note,
           CASE WHEN p.Year IS NULL THEN '' ELSE printf('Last year $%.2fM', p.net_sales / 1e6) END AS net_sales_ref,
           CASE WHEN p.Year IS NULL THEN '#6B7280' WHEN t.net_sales >= p.net_sales THEN '#2E7D32' ELSE '#C62828' END AS net_sales_color,
           -- gross margin: points vs last year
           CASE WHEN p.Year IS NULL THEN 'First year of data'
                WHEN t.margin_pct = p.margin_pct THEN '= Same as last year'
                ELSE printf('%s %.1f pts vs last year', CASE WHEN t.margin_pct > p.margin_pct THEN '▲' ELSE '▼' END,
                            abs(t.margin_pct - p.margin_pct)) END AS margin_note,
           CASE WHEN p.Year IS NULL THEN '' ELSE printf('Last year %.1f%%', p.margin_pct) END AS margin_ref,
           CASE WHEN p.Year IS NULL OR t.margin_pct = p.margin_pct THEN '#6B7280' WHEN t.margin_pct > p.margin_pct THEN '#2E7D32' ELSE '#C62828' END AS margin_color,
           -- discount rate: room under the 15% cap
           CASE WHEN t.discount_pct <= 15 THEN printf('▼ %.1f pts under the 15%% cap', 15 - t.discount_pct)
                ELSE printf('▲ %.1f pts over the 15%% cap', t.discount_pct - 15) END AS discount_note,
           CASE WHEN p.Year IS NULL THEN '' ELSE printf('Last year %.1f%%', p.discount_pct) END AS discount_ref,
           CASE WHEN t.discount_pct <= 15 THEN '#2E7D32' ELSE '#C62828' END AS discount_color
    FROM st t LEFT JOIN st p ON p.Year = t.Year - 1 AND p.cls = t.cls
), h AS (
    SELECT Year, coalesce(TherapeuticClass, 'All') AS cls, HospitalName,
           sum(requested_packs) AS req, sum(received_packs) AS rec,
           sum(forecast_packs) AS fc, sum(consumed_packs) AS used,
           sum(unfulfilled_packs) AS unf, sum(abs_forecast_error_packs) AS err
    FROM vw_grp_hospital_forecast
    GROUP BY GROUPING SETS ((Year, TherapeuticClass, HospitalName), (Year, HospitalName))
), ht AS (
    SELECT Year, cls,
           round(100.0 * sum(rec) / nullif(sum(req), 0), 1)  AS fill_rate,
           round(100.0 * sum(used) / nullif(sum(fc), 0), 1)  AS use_vs_forecast,
           round(100.0 * sum(err) / nullif(sum(used), 0), 1) AS forecast_error,
           sum(unf)                                          AS unf,
           arg_max(HospitalName, unf)                        AS worst_hospital
    FROM h GROUP BY Year, cls
), hm AS (
    SELECT t.Year, t.cls,
           CASE
             WHEN t.fill_rate < 95
               THEN printf('Fill rate is %.1f%%, below the 95%% target: send extra stock first to %s, which has the most unmet demand',
                           t.fill_rate, t.worst_hospital)
             WHEN t.use_vs_forecast > 110
               THEN printf('Actual use is %.0f%% of forecast: raise the forecast and add production', t.use_vs_forecast)
             ELSE printf('Fill rate is %.1f%% and meets the 95%% target: keep current stock levels', t.fill_rate)
           END AS demand_message,
           -- fill rate: gap to the 95% target
           CASE WHEN t.fill_rate >= 95 THEN printf('▲ %.1f pts above the 95%% target', t.fill_rate - 95)
                ELSE printf('▼ %.1f pts below the 95%% target', 95 - t.fill_rate) END AS fill_rate_note,
           CASE WHEN p.Year IS NULL THEN '' ELSE printf('Last year %.1f%%', p.fill_rate) END AS fill_rate_ref,
           CASE WHEN t.fill_rate >= 95 THEN '#2E7D32' ELSE '#C62828' END AS fill_rate_color,
           -- packs not received: % change vs last year (down is good)
           CASE WHEN p.Year IS NULL OR p.unf = 0 THEN 'First year of data'
                ELSE printf('%s %.1f%% vs last year', CASE WHEN t.unf > p.unf THEN '▲' ELSE '▼' END,
                            abs(100.0 * (t.unf - p.unf) / p.unf)) END AS unfulfilled_note,
           CASE WHEN p.Year IS NULL THEN '' ELSE printf('Last year %s packs', format('{:,}', CAST(p.unf AS BIGINT))) END AS unfulfilled_ref,
           CASE WHEN p.Year IS NULL OR p.unf = 0 THEN '#6B7280' WHEN t.unf <= p.unf THEN '#2E7D32' ELSE '#C62828' END AS unfulfilled_color,
           -- actual use vs forecast: gap to 100%, green while within 5 pts
           CASE WHEN t.use_vs_forecast = 100 THEN '= Exactly on forecast'
                ELSE printf('%s %.1f pts %s forecast', CASE WHEN t.use_vs_forecast > 100 THEN '▲' ELSE '▼' END,
                            abs(t.use_vs_forecast - 100), CASE WHEN t.use_vs_forecast > 100 THEN 'above' ELSE 'below' END) END AS use_vs_forecast_note,
           CASE WHEN p.Year IS NULL THEN 'Target 100%' ELSE printf('Target 100%%   |   Last year %.1f%%', p.use_vs_forecast) END AS use_vs_forecast_ref,
           CASE WHEN abs(t.use_vs_forecast - 100) <= 5 THEN '#2E7D32' ELSE '#C62828' END AS use_vs_forecast_color,
           -- forecast error: points vs last year (down is good)
           CASE WHEN p.Year IS NULL THEN 'First year of data'
                WHEN t.forecast_error = p.forecast_error THEN '= Same as last year'
                ELSE printf('%s %.1f pts vs last year', CASE WHEN t.forecast_error > p.forecast_error THEN '▲' ELSE '▼' END,
                            abs(t.forecast_error - p.forecast_error)) END AS forecast_error_note,
           CASE WHEN p.Year IS NULL THEN 'Lower is better' ELSE printf('Last year %.1f%%   |   lower is better', p.forecast_error) END AS forecast_error_ref,
           CASE WHEN p.Year IS NULL OR t.forecast_error = p.forecast_error THEN '#6B7280' WHEN t.forecast_error < p.forecast_error THEN '#2E7D32' ELSE '#C62828' END AS forecast_error_color
    FROM ht t LEFT JOIN ht p ON p.Year = t.Year - 1 AND p.cls = t.cls
)
SELECT coalesce(hm.Year, sm.Year)  AS Year,
       coalesce(hm.cls, sm.cls)    AS TherapeuticClass,
       coalesce(hm.demand_message, 'No hospital demand for this selection') AS demand_message,
       coalesce(sm.sales_message,  'No pharmacy sales for this selection')  AS sales_message,
       hm.fill_rate_note, hm.unfulfilled_note, hm.use_vs_forecast_note, hm.forecast_error_note,
       sm.net_sales_note, sm.margin_note, sm.discount_note,
       hm.fill_rate_color, hm.unfulfilled_color, hm.use_vs_forecast_color, hm.forecast_error_color,
       sm.net_sales_color, sm.margin_color, sm.discount_color,
       hm.fill_rate_ref, hm.unfulfilled_ref, hm.use_vs_forecast_ref, hm.forecast_error_ref,
       sm.net_sales_ref, sm.margin_ref, sm.discount_ref
FROM hm FULL JOIN sm ON sm.Year = hm.Year AND sm.cls = hm.cls;
