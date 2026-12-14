-- =====================================================================
-- 02  Cleansing views over the newly arrived staging rows
--
-- delta_* tables hold only the rows that reached Postgres staging since the
-- last successful mart load (all text, exactly as stored). These views trim,
-- standardise and type them, the same way Phase 1 and 2 do.
-- These views cover files 01-04 (batch pipeline); file 07 has its own view
-- in 02b (stream pipeline).
-- =====================================================================

-- latest master row per medicine (a medicine can have several price rows)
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
  TRY_CAST(EffectiveFromDate AS DATE)                        AS EffectiveFromDate
FROM delta_master r
LEFT JOIN map_dosage_form m ON lower(trim(r.DosageForm)) = lower(m.raw_form)
WHERE trim(MedicineID) <> ''
QUALIFY row_number() OVER (PARTITION BY upper(trim(MedicineID)) ORDER BY TRY_CAST(EffectiveFromDate AS DATE) DESC) = 1;

CREATE OR REPLACE VIEW stg_medicine_price AS
SELECT DISTINCT
  upper(trim(MedicineID))                                    AS MedicineID,
  TRY_CAST(EffectiveFromDate AS DATE)                        AS EffectiveFrom,
  TRY_CAST(UnitManufacturingCostUSD  AS DECIMAL(12,4))       AS UnitManufacturingCostUSD,
  TRY_CAST(WholesalePriceUSD         AS DECIMAL(12,4))       AS WholesalePriceUSD,
  TRY_CAST(RecommendedRetailPriceUSD AS DECIMAL(12,4))       AS RecommendedRetailPriceUSD
FROM delta_master
WHERE trim(MedicineID) <> '' AND TRY_CAST(EffectiveFromDate AS DATE) IS NOT NULL;

-- storage limits per medicine (latest master row). Used for the dynamic
-- range check: a zone or truck must stay inside the limits of every medicine in it.
CREATE OR REPLACE VIEW stg_medicine_storage AS
SELECT
  upper(trim(MedicineID))                                    AS MedicineID,
  CASE WHEN upper(trim(ColdChainFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS ColdChainFlag,
  TRY_CAST(StorageMinTempC AS DECIMAL(5,1))                  AS StorageMinTempC,
  TRY_CAST(StorageMaxTempC AS DECIMAL(5,1))                  AS StorageMaxTempC,
  TRY_CAST(MaxHumidityPct AS DECIMAL(5,1))                   AS MaxHumidityPct
FROM delta_master
WHERE trim(MedicineID) <> ''
QUALIFY row_number() OVER (PARTITION BY upper(trim(MedicineID)) ORDER BY TRY_CAST(EffectiveFromDate AS DATE) DESC) = 1;

-- File 02 is only used for DimBatch in this mart (dates and cost per pack of
-- each batch, for traceability and value at risk).
CREATE OR REPLACE VIEW stg_manufacturing AS
SELECT
  trim(ManufacturingOrderID)                                 AS ManufacturingOrderID,
  upper(trim(ProductionBatchID))                             AS ProductionBatchID,
  upper(trim(MedicineID))                                    AS MedicineID,
  upper(trim(PlantID))                                       AS PlantID,
  TRY_CAST(OrderDate AS DATE)                                AS OrderDate,
  TRY_CAST(PlannedStartDate AS DATE)                         AS PlannedStartDate,
  TRY_CAST(PlannedCompletionDate AS DATE)                    AS PlannedCompletionDate,
  TRY_CAST(ActualStartDate AS DATE)                          AS ActualStartDate,
  TRY_CAST(ActualCompletionDate AS DATE)                     AS ActualCompletionDate,
  TRY_CAST(QualitySampleDate AS DATE)                        AS QualitySampleDate,
  TRY_CAST(BatchReleaseDate AS DATE)                         AS BatchReleaseDate,
  TRY_CAST(ExpiryDate AS DATE)                               AS ExpiryDate,
  trim(DemandSignalSource)                                   AS DemandSignalSource,
  trim(PlanningRunType)                                      AS PlanningRunType,
  trim(ManufacturingPriority)                                AS ManufacturingPriority,
  trim(BatchStatus)                                          AS BatchStatus,
  trim(QualityTestStatus)                                    AS QualityTestStatus,
  COALESCE(NULLIF(trim(DelayReason), ''), 'None')            AS DelayReason,
  CASE WHEN upper(trim(DeviationFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS DeviationFlag,
  COALESCE(NULLIF(trim(DeviationCategory), ''), 'None')      AS DeviationCategory,
  TRY_CAST(PlannedQuantityPacks AS INTEGER)                  AS PlannedQuantityPacks,
  TRY_CAST(ActualQuantityPacks AS INTEGER)                   AS ActualQuantityPacks,
  TRY_CAST(RejectedQuantityPacks AS INTEGER)                 AS RejectedQuantityPacks,
  TRY_CAST(ReleasedQuantityPacks AS INTEGER)                 AS ReleasedQuantityPacks,
  TRY_CAST(StandardBatchSizePacks AS INTEGER)                AS StandardBatchSizePacks,
  TRY_CAST(YieldPct AS DECIMAL(5,2))                         AS YieldPct,
  TRY_CAST(ManufacturingLeadTimeDays AS SMALLINT)            AS ManufacturingLeadTimeDays,
  TRY_CAST(SetupHours AS DECIMAL(6,1))                       AS SetupHours,
  TRY_CAST(RunHours AS DECIMAL(6,1))                         AS RunHours,
  TRY_CAST(DowntimeHours AS DECIMAL(6,1))                    AS DowntimeHours,
  TRY_CAST(DelayDays AS SMALLINT)                            AS DelayDays,
  TRY_CAST(LaborCostUSD AS DECIMAL(12,2))                    AS LaborCostUSD,
  TRY_CAST(MaterialCostUSD AS DECIMAL(12,2))                 AS MaterialCostUSD,
  TRY_CAST(OverheadCostUSD AS DECIMAL(12,2))                 AS OverheadCostUSD,
  TRY_CAST(TotalManufacturingCostUSD AS DECIMAL(12,2))       AS TotalManufacturingCostUSD,
  TRY_CAST(CostPerReleasedPackUSD AS DECIMAL(8,4))           AS CostPerReleasedPackUSD
FROM delta_manufacturing;

CREATE OR REPLACE VIEW stg_delivery AS
SELECT
  trim(ShipmentID)                                           AS ShipmentID,
  TRY_CAST(ShipmentLineNumber AS SMALLINT)                   AS ShipmentLineNumber,
  trim(SSCC18)                                               AS SSCC18,
  trim(SealNumber)                                           AS SealNumber,
  upper(trim(ProductionBatchID))                             AS ProductionBatchID,
  upper(trim(MedicineID))                                    AS MedicineID,
  upper(trim(OriginPlantID))                                 AS OriginPlantID,
  trim(OriginPlantGLN)                                       AS OriginPlantGLN,
  regexp_replace(trim(OriginPlantName), '\s+', ' ', 'g')     AS OriginPlantName,
  upper(trim(DestinationWarehouseID))                        AS WarehouseID,
  trim(DestinationCity)                                      AS City,
  trim(DestinationState)                                     AS State,
  trim(DestinationCountryCode)                               AS Country,
  upper(trim(CarrierID))                                     AS CarrierID,
  regexp_replace(trim(CarrierName), '\s+', ' ', 'g')         AS CarrierName,
  -- Title Case: 'Refrigerated road' -> 'Refrigerated Road'
  array_to_string(list_transform(string_split(lower(trim(TransportMode)), ' '),
                                 w -> upper(w[1]) || w[2:]), ' ') AS TransportMode,
  TRY_CAST(DispatchDate AS DATE)                             AS DispatchDate,
  TRY_CAST(PromisedDeliveryDate AS DATE)                     AS PromisedDeliveryDate,
  TRY_CAST(ActualDeliveryDate AS DATE)                       AS ActualDeliveryDate,
  CASE WHEN upper(trim(ColdChainRequiredFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS ColdChainRequiredFlag,
  CASE WHEN upper(trim(OnTimeDeliveryFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS OnTimeDeliveryFlag,
  CASE WHEN upper(trim(InFullDeliveryFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS InFullDeliveryFlag,
  CASE WHEN upper(trim(OTIFFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS OTIFFlag,
  COALESCE(NULLIF(trim(DeliveryExceptionReason), ''), 'None') AS DeliveryExceptionReason,
  trim(ShipmentStatus)                                       AS ShipmentStatus,
  CASE WHEN upper(trim(TemperatureExcursionFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS TemperatureExcursionFlag,
  CASE WHEN upper(trim(ProofOfDeliveryFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS ProofOfDeliveryFlag,
  TRY_CAST(ShippedQuantityPacks AS INTEGER)                  AS ShippedQuantityPacks,
  TRY_CAST(ReceivedQuantityPacks AS INTEGER)                 AS ReceivedQuantityPacks,
  TRY_CAST(DamagedQuantityPacks AS INTEGER)                  AS DamagedQuantityPacks,
  TRY_CAST(ShortQuantityPacks AS INTEGER)                    AS ShortQuantityPacks,
  TRY_CAST(DistanceMiles AS INTEGER)                         AS DistanceMiles,
  TRY_CAST(TransitHours AS INTEGER)                          AS TransitHours,
  TRY_CAST(FreightCostUSD AS DECIMAL(12,2))                  AS FreightCostUSD,
  TRY_CAST(FreightCostPerPackUSD AS DECIMAL(8,4))            AS FreightCostPerPackUSD
FROM delta_delivery;


CREATE OR REPLACE VIEW stg_warehouse AS
SELECT
  trim(InventorySnapshotID)                                  AS InventorySnapshotID,
  TRY_CAST(SnapshotDate AS DATE)                             AS SnapshotDate,
  upper(trim(WarehouseLotID))                                AS WarehouseLotID,
  trim(InboundShipmentID)                                    AS InboundShipmentID,
  TRY_CAST(InboundShipmentLineNumber AS SMALLINT)            AS InboundShipmentLineNumber,
  upper(trim(ProductionBatchID))                             AS ProductionBatchID,
  upper(trim(MedicineID))                                    AS MedicineID,
  upper(trim(WarehouseID))                                   AS WarehouseID,
  trim(WarehouseGLN)                                         AS WarehouseGLN,
  regexp_replace(trim(WarehouseName), '\s+', ' ', 'g')       AS WarehouseName,
  upper(trim(StorageZoneID))                                 AS StorageZoneID,
  trim(StorageCondition)                                     AS StorageCondition,
  TRY_CAST(BatchExpiryDate AS DATE)                          AS BatchExpiryDate,
  TRY_CAST(DaysToExpiry AS INTEGER)                          AS DaysToExpiry,
  trim(InventoryStatus)                                      AS InventoryStatus,
  trim(WarehouseActivityStatus)                              AS WarehouseActivityStatus,
  CASE WHEN upper(trim(NearExpiryFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS NearExpiryFlag,
  CASE WHEN upper(trim(StockoutFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS StockoutFlag,
  CASE WHEN upper(trim(FEFOComplianceFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS FEFOComplianceFlag,
  CASE WHEN upper(trim(CycleCountPerformedFlag)) IN ('Y','YES','TRUE','1') THEN 'Y' ELSE 'N' END AS CycleCountPerformedFlag,
  TRY_CAST(OpeningQuantityPacks AS INTEGER)                  AS OpeningQuantityPacks,
  TRY_CAST(ReceivedQuantityPacks AS INTEGER)                 AS ReceivedQuantityPacks,
  TRY_CAST(PutawayQuantityPacks AS INTEGER)                  AS PutawayQuantityPacks,
  TRY_CAST(QuarantineQuantityPacks AS INTEGER)               AS QuarantineQuantityPacks,
  TRY_CAST(AvailableQuantityPacks AS INTEGER)                AS AvailableQuantityPacks,
  TRY_CAST(ReservedQuantityPacks AS INTEGER)                 AS ReservedQuantityPacks,
  TRY_CAST(PickedQuantityPacks AS INTEGER)                   AS PickedQuantityPacks,
  TRY_CAST(ShippedQuantityPacks AS INTEGER)                  AS ShippedQuantityPacks,
  TRY_CAST(TransferInQuantityPacks AS INTEGER)               AS TransferInQuantityPacks,
  TRY_CAST(TransferOutQuantityPacks AS INTEGER)              AS TransferOutQuantityPacks,
  TRY_CAST(DamagedQuantityPacks AS INTEGER)                  AS DamagedQuantityPacks,
  TRY_CAST(ExpiredQuantityPacks AS INTEGER)                  AS ExpiredQuantityPacks,
  TRY_CAST(AdjustmentQuantityPacks AS INTEGER)               AS AdjustmentQuantityPacks,
  TRY_CAST(ClosingQuantityPacks AS INTEGER)                  AS ClosingQuantityPacks,
  TRY_CAST(CycleCountVariancePacks AS INTEGER)               AS CycleCountVariancePacks,
  TRY_CAST(DockToStockHours AS DECIMAL(6,2))                 AS DockToStockHours,
  TRY_CAST(OrderPickingAccuracyPct AS DECIMAL(5,2))          AS OrderPickingAccuracyPct,
  TRY_CAST(AllocatedBinCapacityPacks AS INTEGER)             AS AllocatedBinCapacityPacks,
  TRY_CAST(WarehouseTotalCapacityPacks AS INTEGER)           AS WarehouseTotalCapacityPacks,
  batch_id                                                   AS LoadBatchID
FROM delta_warehouse;
