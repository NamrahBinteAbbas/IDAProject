-- Runs automatically the first time the pharma-db container starts.
-- staging = validated copies of the Phase 2 source files (the ODS)
-- ops     = pipeline monitoring tables (feed the DE dashboards)
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS ops;

-- Same layout as Phase 1, so Dim_Medicine is built from identical input.
CREATE TABLE IF NOT EXISTS staging.stg_master (
    "MedicineID" VARCHAR(150),
    "InternalSKU" VARCHAR(150),
    "GTIN14" VARCHAR(20),
    "GenericName" VARCHAR(150),
    "FictionalBrandName" VARCHAR(150),
    "DiseaseCategory" VARCHAR(150),
    "ICD10Category" VARCHAR(150),
    "ATCCode" VARCHAR(150),
    "TherapeuticClass" VARCHAR(150),
    "DosageForm" VARCHAR(150),
    "Strength" VARCHAR(150),
    "RouteOfAdministration" VARCHAR(150),
    "PackSize" INTEGER,
    "BaseUnitOfMeasure" VARCHAR(150),
    "PrescriptionClass" VARCHAR(150),
    "ControlledMedicineFlag" VARCHAR(20),
    "ColdChainFlag" VARCHAR(20),
    "StorageMinTempC" INTEGER,
    "StorageMaxTempC" INTEGER,
    "MaxHumidityPct" INTEGER,
    "ShelfLifeMonths" INTEGER,
    "MinimumRemainingShelfLifeDays" INTEGER,
    "PrimarySupplierID" VARCHAR(150),
    "PrimaryPlantID" VARCHAR(150),
    "ManufacturingLeadTimeDays" INTEGER,
    "StandardBatchSizePacks" INTEGER,
    "SafetyStockDays" INTEGER,
    "ReorderReviewCycleDays" INTEGER,
    "UnitManufacturingCostUSD" NUMERIC(14,4),
    "WholesalePriceUSD" NUMERIC(14,4),
    "RecommendedRetailPriceUSD" NUMERIC(14,4),
    "ProductStatus" VARCHAR(150),
    "EffectiveFromDate" DATE,
    "SourceSystem" VARCHAR(150),
    batch_id VARCHAR(40) NOT NULL,
    source_file VARCHAR(200) NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY ("MedicineID", "EffectiveFromDate")
);

CREATE TABLE IF NOT EXISTS staging.stg_manufacturing (
    "ManufacturingOrderID" VARCHAR(40),
    "ProductionBatchID" VARCHAR(40),
    "MedicineID" VARCHAR(20),
    "GTIN14" VARCHAR(20),
    "PlantID" VARCHAR(20),
    "OrderDate" DATE,
    "DemandSignalSource" VARCHAR(100),
    "PlanningRunType" VARCHAR(100),
    "ManufacturingPriority" VARCHAR(30),
    "PlannedStartDate" DATE,
    "PlannedCompletionDate" DATE,
    "ActualStartDate" DATE,
    "ActualCompletionDate" DATE,
    "PlannedQuantityPacks" INTEGER,
    "ActualQuantityPacks" INTEGER,
    "RejectedQuantityPacks" INTEGER,
    "ReleasedQuantityPacks" INTEGER,
    "YieldPct" NUMERIC(7,2),
    "BatchStatus" VARCHAR(30),
    "QualityTestStatus" VARCHAR(30),
    "QualitySampleDate" DATE,
    "BatchReleaseDate" DATE,
    "ExpiryDate" DATE,
    "StandardBatchSizePacks" INTEGER,
    "ManufacturingLeadTimeDays" INTEGER,
    "SetupHours" NUMERIC(8,2),
    "RunHours" NUMERIC(8,2),
    "DowntimeHours" NUMERIC(8,2),
    "DelayDays" INTEGER,
    "DelayReason" VARCHAR(100),
    "LaborCostUSD" NUMERIC(14,2),
    "MaterialCostUSD" NUMERIC(14,2),
    "OverheadCostUSD" NUMERIC(14,2),
    "TotalManufacturingCostUSD" NUMERIC(14,2),
    "CostPerReleasedPackUSD" NUMERIC(14,4),
    "DeviationFlag" VARCHAR(5),
    "DeviationCategory" VARCHAR(60),
    "SourceSystem" VARCHAR(60),
    "RecordCreatedTimestampUTC" TIMESTAMPTZ,
    batch_id VARCHAR(40) NOT NULL,
    source_file VARCHAR(200) NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY ("ManufacturingOrderID")
);

CREATE TABLE IF NOT EXISTS staging.stg_mfr_delivery (
    "ShipmentID" VARCHAR(40),
    "ShipmentLineNumber" INTEGER,
    "SSCC18" VARCHAR(20),
    "ManufacturingOrderID" VARCHAR(40),
    "ProductionBatchID" VARCHAR(40),
    "MedicineID" VARCHAR(20),
    "GTIN14" VARCHAR(20),
    "OriginPlantID" VARCHAR(20),
    "OriginPlantGLN" VARCHAR(20),
    "OriginPlantName" VARCHAR(100),
    "DestinationWarehouseID" VARCHAR(20),
    "DestinationWarehouseGLN" VARCHAR(20),
    "DestinationWarehouseName" VARCHAR(100),
    "DestinationCity" VARCHAR(60),
    "DestinationState" VARCHAR(10),
    "DestinationCountryCode" VARCHAR(5),
    "CarrierID" VARCHAR(20),
    "CarrierName" VARCHAR(100),
    "TransportMode" VARCHAR(40),
    "ColdChainRequiredFlag" VARCHAR(5),
    "DispatchDate" DATE,
    "PromisedDeliveryDate" DATE,
    "ActualDeliveryDate" DATE,
    "ShipmentStatus" VARCHAR(30),
    "ShippedQuantityPacks" INTEGER,
    "ReceivedQuantityPacks" INTEGER,
    "DamagedQuantityPacks" INTEGER,
    "ShortQuantityPacks" INTEGER,
    "DistanceMiles" INTEGER,
    "TransitHours" INTEGER,
    "OnTimeDeliveryFlag" VARCHAR(5),
    "InFullDeliveryFlag" VARCHAR(5),
    "OTIFFlag" VARCHAR(5),
    "FreightCostUSD" NUMERIC(14,2),
    "FreightCostPerPackUSD" NUMERIC(14,4),
    "SealNumber" VARCHAR(40),
    "TemperatureMonitoringRequiredFlag" VARCHAR(5),
    "TemperatureExcursionFlag" VARCHAR(5),
    "ProofOfDeliveryFlag" VARCHAR(5),
    "DeliveryExceptionReason" VARCHAR(100),
    "EPCISEventType" VARCHAR(60),
    "SourceSystem" VARCHAR(60),
    batch_id VARCHAR(40) NOT NULL,
    source_file VARCHAR(200) NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY ("ShipmentID", "ShipmentLineNumber")
);

-- Daily lot snapshots. Partitioned by SnapshotDate (one partition per year),
-- so each refresh only touches the newest partition and old years can be
-- archived or dropped on their own. Postgres needs the partition column in
-- the primary key, hence (InventorySnapshotID, SnapshotDate).
CREATE TABLE IF NOT EXISTS staging.stg_warehouse (
    "InventorySnapshotID" VARCHAR(30),
    "SnapshotDate" DATE NOT NULL,
    "WarehouseLotID" VARCHAR(30),
    "InboundShipmentID" VARCHAR(40),
    "InboundShipmentLineNumber" INTEGER,
    "ProductionBatchID" VARCHAR(40),
    "MedicineID" VARCHAR(20),
    "GTIN14" VARCHAR(20),
    "WarehouseID" VARCHAR(20),
    "WarehouseGLN" VARCHAR(20),
    "WarehouseName" VARCHAR(100),
    "StorageZoneID" VARCHAR(30),
    "StorageCondition" VARCHAR(20),
    "BatchExpiryDate" DATE,
    "DaysToExpiry" INTEGER,
    "InventoryStatus" VARCHAR(30),
    "OpeningQuantityPacks" INTEGER,
    "ReceivedQuantityPacks" INTEGER,
    "PutawayQuantityPacks" INTEGER,
    "QuarantineQuantityPacks" INTEGER,
    "AvailableQuantityPacks" INTEGER,
    "ReservedQuantityPacks" INTEGER,
    "PickedQuantityPacks" INTEGER,
    "ShippedQuantityPacks" INTEGER,
    "TransferInQuantityPacks" INTEGER,
    "TransferOutQuantityPacks" INTEGER,
    "DamagedQuantityPacks" INTEGER,
    "ExpiredQuantityPacks" INTEGER,
    "AdjustmentQuantityPacks" INTEGER,
    "ClosingQuantityPacks" INTEGER,
    "StockoutFlag" VARCHAR(5),
    "NearExpiryFlag" VARCHAR(5),
    "FEFOComplianceFlag" VARCHAR(5),
    "CycleCountPerformedFlag" VARCHAR(5),
    "CycleCountVariancePacks" INTEGER,
    "DockToStockHours" NUMERIC(8,2),
    "OrderPickingAccuracyPct" NUMERIC(7,2),
    "AllocatedBinCapacityPacks" INTEGER,
    "WarehouseTotalCapacityPacks" INTEGER,
    "WarehouseActivityStatus" VARCHAR(60),
    "SourceSystem" VARCHAR(60),
    batch_id VARCHAR(40) NOT NULL,
    source_file VARCHAR(200) NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY ("InventorySnapshotID", "SnapshotDate")
) PARTITION BY RANGE ("SnapshotDate");

CREATE TABLE IF NOT EXISTS staging.stg_warehouse_2023 PARTITION OF staging.stg_warehouse
    FOR VALUES FROM ('2023-01-01') TO ('2024-01-01');
CREATE TABLE IF NOT EXISTS staging.stg_warehouse_2024 PARTITION OF staging.stg_warehouse
    FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
CREATE TABLE IF NOT EXISTS staging.stg_warehouse_2025 PARTITION OF staging.stg_warehouse
    FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
CREATE TABLE IF NOT EXISTS staging.stg_warehouse_2026 PARTITION OF staging.stg_warehouse
    FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
CREATE TABLE IF NOT EXISTS staging.stg_warehouse_2027 PARTITION OF staging.stg_warehouse
    FOR VALUES FROM ('2027-01-01') TO ('2028-01-01');
CREATE TABLE IF NOT EXISTS staging.stg_warehouse_other PARTITION OF staging.stg_warehouse DEFAULT;

CREATE INDEX IF NOT EXISTS ix_stg_wh_loaded   ON staging.stg_warehouse (loaded_at);
CREATE INDEX IF NOT EXISTS ix_stg_wh_lot      ON staging.stg_warehouse ("WarehouseLotID");
CREATE INDEX IF NOT EXISTS ix_stg_wh_med      ON staging.stg_warehouse ("WarehouseID", "MedicineID");
CREATE INDEX IF NOT EXISTS ix_stg_mfg_loaded  ON staging.stg_manufacturing (loaded_at);
CREATE INDEX IF NOT EXISTS ix_stg_mfg_batch   ON staging.stg_manufacturing ("ProductionBatchID");
CREATE INDEX IF NOT EXISTS ix_stg_del_loaded  ON staging.stg_mfr_delivery (loaded_at);
CREATE INDEX IF NOT EXISTS ix_stg_del_batch   ON staging.stg_mfr_delivery ("ProductionBatchID");
CREATE INDEX IF NOT EXISTS ix_stg_master_load ON staging.stg_master (loaded_at);

-- ---------------------------------------------------------------- ops
-- One row per file load (batch ingestion dashboard: duration, rows, success rate)
CREATE TABLE IF NOT EXISTS ops.batch_load_log (
    log_id          SERIAL PRIMARY KEY,
    batch_id        VARCHAR(40),
    source_name     VARCHAR(50),
    file_name       VARCHAR(200),
    started_at      TIMESTAMPTZ,
    ended_at        TIMESTAMPTZ,
    duration_sec    NUMERIC(10,3),
    rows_read       INTEGER,
    rows_loaded     INTEGER,
    rows_rejected   INTEGER,
    rows_duplicate  INTEGER,
    status          VARCHAR(10),   -- SUCCESS / FAILED
    error_message   TEXT
);
CREATE INDEX IF NOT EXISTS ix_load_log_started ON ops.batch_load_log (started_at);

-- Rows that failed validation, with the reason
CREATE TABLE IF NOT EXISTS ops.rejected_rows (
    reject_id    SERIAL PRIMARY KEY,
    batch_id     VARCHAR(40),
    source_name  VARCHAR(50),
    record_id    VARCHAR(80),
    reason       VARCHAR(200),
    rejected_at  TIMESTAMPTZ DEFAULT now()
);

-- One row per generated file (oversampling report statistics)
CREATE TABLE IF NOT EXISTS ops.generation_log (
    gen_id         SERIAL PRIMARY KEY,
    refresh_no     INTEGER,
    source_name    VARCHAR(50),
    period_start   DATE,
    period_end     DATE,
    rows_generated INTEGER,
    file_name      VARCHAR(200),
    generated_at   TIMESTAMPTZ DEFAULT now()
);

-- Row counts, size and date coverage per table, captured after every run
CREATE TABLE IF NOT EXISTS ops.storage_metrics (
    metric_id      SERIAL PRIMARY KEY,
    captured_at    TIMESTAMPTZ DEFAULT now(),
    batch_id       VARCHAR(40),
    layer          VARCHAR(20),     -- staging / mart / lake / total
    table_name     VARCHAR(80),
    row_count      BIGINT,
    size_mb        NUMERIC(12,3),
    first_date     DATE,
    last_date      DATE,
    coverage_days  INTEGER
);

-- One row per transformation step (how long each part of the mart load took)
CREATE TABLE IF NOT EXISTS ops.transform_log (
    log_id        SERIAL PRIMARY KEY,
    batch_id      VARCHAR(40),
    step_name     VARCHAR(60),
    started_at    TIMESTAMPTZ,
    duration_sec  NUMERIC(10,3),
    rows_affected BIGINT,
    status        VARCHAR(10),
    error_message TEXT
);

-- Data quality checks run after each mart load
CREATE TABLE IF NOT EXISTS ops.dq_results (
    check_id     SERIAL PRIMARY KEY,
    batch_id     VARCHAR(40),
    checked_at   TIMESTAMPTZ DEFAULT now(),
    check_name   VARCHAR(100),
    expected     VARCHAR(60),
    actual       VARCHAR(60),
    passed       BOOLEAN,
    severity     VARCHAR(10)       -- ERROR stops the pipeline, WARN only reports
);

-- Query layer monitoring: one row per executed analytical query
CREATE TABLE IF NOT EXISTS ops.query_log (
    query_log_id  SERIAL PRIMARY KEY,
    batch_id      VARCHAR(40),
    executed_at   TIMESTAMPTZ DEFAULT now(),
    query_id      VARCHAR(20),
    dashboard     VARCHAR(80),
    widget        VARCHAR(120),
    duration_ms   NUMERIC(12,3),
    rows_returned INTEGER,
    status        VARCHAR(10),
    error_message TEXT
);
CREATE INDEX IF NOT EXISTS ix_query_log_time ON ops.query_log (executed_at);
