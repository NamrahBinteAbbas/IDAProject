-- =====================================================================
-- 03  Dimension loads from files 01-04 (only rows that arrived since the
--     last batch load). Same rules as Phase 2; the stream pipeline adds the
--     sensor dimensions in 03d.
-- =====================================================================
CREATE OR REPLACE TABLE etl_params AS SELECT current_date AS load_date;

-- ---------------------------------------------------------- DimMedicine
-- Unchanged from Phase 1: Type 1 overwrite on descriptive attributes,
-- Type 2 (new version) when ProductStatus changes.
UPDATE DimMedicine SET
  MedName = s.MedName, ICD10Category = s.ICD10Category, DiseaseCategory = s.DiseaseCategory,
  TherapeuticClass = s.TherapeuticClass, DosageStrength = s.DosageStrength, Route = s.Route,
  PackSizeBand = s.PackSizeBand, BaseUOM = s.BaseUOM, PrescriptionClass = s.PrescriptionClass,
  ColdChainFlag = s.ColdChainFlag, ShelfLifeBand = s.ShelfLifeBand
FROM stg_medicine s
WHERE DimMedicine.MedicineID = s.MedicineID AND DimMedicine.IsCurrent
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

UPDATE DimMedicine SET
  EffectiveTo = CAST((SELECT load_date FROM etl_params) - INTERVAL 1 DAY AS DATE), IsCurrent = FALSE
FROM stg_medicine s
WHERE DimMedicine.MedicineID = s.MedicineID AND DimMedicine.IsCurrent
  AND DimMedicine.ProductStatus IS DISTINCT FROM s.ProductStatus;

INSERT INTO DimMedicine (MedicineID, InternalSKU, GTIN14, MedName, ICD10Category, DiseaseCategory,
  TherapeuticClass, DosageStrength, Route, PackSizeBand, BaseUOM, PrescriptionClass, ColdChainFlag,
  ShelfLifeBand, ProductStatus, EffectiveFrom, EffectiveTo, IsCurrent)
SELECT s.MedicineID, s.InternalSKU, s.GTIN14, s.MedName, s.ICD10Category, s.DiseaseCategory,
  s.TherapeuticClass, s.DosageStrength, s.Route, s.PackSizeBand, s.BaseUOM, s.PrescriptionClass,
  s.ColdChainFlag, s.ShelfLifeBand, s.ProductStatus,
  CASE WHEN (SELECT count(*) FROM DimMedicine) = 0 THEN COALESCE(s.EffectiveFromDate, DATE '2023-01-01')
       ELSE (SELECT load_date FROM etl_params) END,
  DATE '9999-12-31', TRUE
FROM stg_medicine s
WHERE s.MedicineID IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM DimMedicine d WHERE d.MedicineID = s.MedicineID AND d.IsCurrent);

-- ---------------------------------------------- medicine storage limits
-- Type 1: the latest limits from the product master
DELETE FROM ref_medicine_storage
WHERE MedicineID IN (SELECT MedicineID FROM stg_medicine_storage);
INSERT INTO ref_medicine_storage
SELECT MedicineID, ColdChainFlag, StorageMinTempC, StorageMaxTempC, MaxHumidityPct
FROM stg_medicine_storage;

-- --------------------------------------------------------- price history
INSERT INTO ref_medicine_price (MedicineID, EffectiveFrom, EffectiveTo, UnitManufacturingCostUSD,
                                WholesalePriceUSD, RecommendedRetailPriceUSD)
SELECT s.MedicineID, s.EffectiveFrom, DATE '9999-12-31', s.UnitManufacturingCostUSD,
       s.WholesalePriceUSD, s.RecommendedRetailPriceUSD
FROM stg_medicine_price s
WHERE NOT EXISTS (SELECT 1 FROM ref_medicine_price p
                  WHERE p.MedicineID = s.MedicineID AND p.EffectiveFrom = s.EffectiveFrom);

UPDATE ref_medicine_price SET EffectiveTo = x.EffectiveTo
FROM (SELECT MedicineID, EffectiveFrom,
             COALESCE(lead(EffectiveFrom) OVER (PARTITION BY MedicineID ORDER BY EffectiveFrom) - 1,
                      DATE '9999-12-31') AS EffectiveTo
      FROM ref_medicine_price) x
WHERE ref_medicine_price.MedicineID = x.MedicineID
  AND ref_medicine_price.EffectiveFrom = x.EffectiveFrom
  AND ref_medicine_price.EffectiveTo IS DISTINCT FROM x.EffectiveTo;

-- ---------------------------------------------------------- DimLocation
-- Same table as Phase 1 (City + State + Country). In Phase 2 it plays the
-- warehouse / delivery destination role.
INSERT INTO DimLocation (City, State, Country)
SELECT DISTINCT City, State, Country
FROM stg_delivery s
WHERE City <> '' AND NOT EXISTS (
  SELECT 1 FROM DimLocation l
  WHERE l.City = s.City AND l.State = s.State AND l.Country = s.Country);

-- --------------------------------------------------------- DimWarehouse
-- One row per warehouse + capacity seen in the new data, with the first day
-- that capacity appears and the latest descriptive values.
CREATE OR REPLACE TEMP TABLE tmp_warehouse_versions AS
SELECT WarehouseID,
       WarehouseTotalCapacityPacks AS TotalCapacityPacks,
       min(SnapshotDate)           AS FirstSeen,
       arg_max(WarehouseGLN, SnapshotDate)  AS WarehouseGLN,
       arg_max(WarehouseName, SnapshotDate) AS WarehouseName
FROM stg_warehouse
WHERE WarehouseID <> '' AND SnapshotDate IS NOT NULL AND WarehouseTotalCapacityPacks > 0
GROUP BY WarehouseID, WarehouseTotalCapacityPacks;

-- new warehouses: first version starts at the beginning of the calendar
INSERT INTO DimWarehouse (WarehouseID, WarehouseGLN, WarehouseName, Region, WarehouseType,
                          LocationKey, TotalCapacityPacks, EffectiveFrom, EffectiveTo, IsCurrent)
SELECT v.WarehouseID, v.WarehouseGLN, v.WarehouseName,
       trim(replace(replace(v.WarehouseName, ' Distribution Center', ''), ' Cold Chain Hub', '')),
       CASE WHEN v.WarehouseName ILIKE '%cold chain%' THEN 'Cold chain hub' ELSE 'Distribution center' END,
       -1, v.TotalCapacityPacks, DATE '2023-01-01', DATE '9999-12-31', TRUE
FROM tmp_warehouse_versions v
WHERE NOT EXISTS (SELECT 1 FROM DimWarehouse d WHERE d.WarehouseID = v.WarehouseID)
QUALIFY row_number() OVER (PARTITION BY v.WarehouseID ORDER BY v.FirstSeen) = 1;

-- Type 1: name and GLN are corrected on every version
UPDATE DimWarehouse SET
  WarehouseGLN  = v.WarehouseGLN,
  WarehouseName = v.WarehouseName,
  Region        = trim(replace(replace(v.WarehouseName, ' Distribution Center', ''), ' Cold Chain Hub', '')),
  WarehouseType = CASE WHEN v.WarehouseName ILIKE '%cold chain%' THEN 'Cold chain hub' ELSE 'Distribution center' END
FROM (SELECT WarehouseID, arg_max(WarehouseGLN, FirstSeen) AS WarehouseGLN,
             arg_max(WarehouseName, FirstSeen) AS WarehouseName
      FROM tmp_warehouse_versions GROUP BY WarehouseID) v
WHERE DimWarehouse.WarehouseID = v.WarehouseID
  AND (DimWarehouse.WarehouseGLN IS DISTINCT FROM v.WarehouseGLN
    OR DimWarehouse.WarehouseName IS DISTINCT FROM v.WarehouseName);

-- A warehouse first seen by a zone logger (inferred member, see 03d) has no
-- capacity yet: it takes the capacity of its first version from file 04.
UPDATE DimWarehouse SET TotalCapacityPacks = v.TotalCapacityPacks
FROM (SELECT WarehouseID, arg_min(TotalCapacityPacks, FirstSeen) AS TotalCapacityPacks
      FROM tmp_warehouse_versions GROUP BY WarehouseID) v
WHERE DimWarehouse.WarehouseID = v.WarehouseID AND DimWarehouse.TotalCapacityPacks IS NULL;

-- location: the destination city of the latest delivery to the warehouse
UPDATE DimWarehouse SET LocationKey = l.LocationKey
FROM (SELECT WarehouseID, arg_max(City, ActualDeliveryDate) AS City,
             arg_max(State, ActualDeliveryDate) AS State, arg_max(Country, ActualDeliveryDate) AS Country
      FROM stg_delivery WHERE WarehouseID <> '' GROUP BY WarehouseID) d
JOIN DimLocation l ON l.City = d.City AND l.State = d.State AND l.Country = d.Country
WHERE DimWarehouse.WarehouseID = d.WarehouseID
  AND DimWarehouse.LocationKey IS DISTINCT FROM l.LocationKey;

-- ------------------------------------------------------------- DimPlant
INSERT INTO DimPlant (PlantID, PlantGLN, PlantName)
SELECT p.PlantID, NULL, NULL
FROM (SELECT DISTINCT PlantID FROM stg_manufacturing WHERE PlantID <> ''
      UNION SELECT DISTINCT OriginPlantID FROM stg_delivery WHERE OriginPlantID <> '') p
WHERE NOT EXISTS (SELECT 1 FROM DimPlant d WHERE d.PlantID = p.PlantID);

UPDATE DimPlant SET PlantGLN = s.OriginPlantGLN, PlantName = s.OriginPlantName
FROM (SELECT OriginPlantID, arg_max(OriginPlantGLN, DispatchDate) AS OriginPlantGLN,
             arg_max(OriginPlantName, DispatchDate) AS OriginPlantName
      FROM stg_delivery GROUP BY OriginPlantID) s
WHERE DimPlant.PlantID = s.OriginPlantID
  AND (DimPlant.PlantName IS DISTINCT FROM s.OriginPlantName OR DimPlant.PlantGLN IS DISTINCT FROM s.OriginPlantGLN);

-- ----------------------------------------------------------- DimCarrier
INSERT INTO DimCarrier (CarrierID, CarrierName, TransportMode)
SELECT CarrierID, arg_max(CarrierName, DispatchDate), arg_max(TransportMode, DispatchDate)
FROM stg_delivery s
WHERE CarrierID <> '' AND NOT EXISTS (SELECT 1 FROM DimCarrier d WHERE d.CarrierID = s.CarrierID)
GROUP BY CarrierID;

UPDATE DimCarrier SET CarrierName = s.CarrierName, TransportMode = s.TransportMode
FROM (SELECT CarrierID, arg_max(CarrierName, DispatchDate) AS CarrierName,
             arg_max(TransportMode, DispatchDate) AS TransportMode
      FROM stg_delivery GROUP BY CarrierID) s
WHERE DimCarrier.CarrierID = s.CarrierID
  AND (DimCarrier.CarrierName IS DISTINCT FROM s.CarrierName
    OR DimCarrier.TransportMode IS DISTINCT FROM s.TransportMode);

-- ---------------------------------------------------------- DimShipment
-- Type 0: one row per shipment, SSCC and seal never change.
-- A shipment that the GPS logger reported before its delivery record came in
-- (inferred member, see 03d) is completed here and stops being inferred.
UPDATE DimShipment SET SSCC18 = COALESCE(s.SSCC18, DimShipment.SSCC18), SealNumber = s.SealNumber,
                       IsInferred = FALSE
FROM (SELECT ShipmentID, min(SSCC18) AS SSCC18, min(SealNumber) AS SealNumber
      FROM stg_delivery WHERE ShipmentID <> '' GROUP BY ShipmentID) s
WHERE DimShipment.ShipmentID = s.ShipmentID AND DimShipment.IsInferred;

INSERT INTO DimShipment (ShipmentID, SSCC18, SealNumber)
SELECT ShipmentID, min(SSCC18), min(SealNumber)
FROM stg_delivery s
WHERE ShipmentID <> '' AND NOT EXISTS (SELECT 1 FROM DimShipment d WHERE d.ShipmentID = s.ShipmentID)
GROUP BY ShipmentID
ORDER BY ShipmentID;

-- ------------------------------------------------------------- DimBatch
-- Expiry date and standard size never change. The extra columns are kept up
-- to date (Type 1) in case a batch is sent again.
CREATE OR REPLACE TEMP TABLE tmp_batch AS
SELECT ProductionBatchID, ExpiryDate AS BatchExpiryDate, StandardBatchSizePacks,
       ActualCompletionDate AS ManufactureDate, BatchReleaseDate AS ReleaseDate,
       CAST(ExpiryDate - ActualCompletionDate AS INTEGER) AS TotalShelfLifeDays,
       CostPerReleasedPackUSD
FROM stg_manufacturing
WHERE ProductionBatchID <> ''
QUALIFY row_number() OVER (PARTITION BY ProductionBatchID ORDER BY OrderDate DESC) = 1;

UPDATE DimBatch SET
  BatchExpiryDate = t.BatchExpiryDate, StandardBatchSizePacks = t.StandardBatchSizePacks,
  ManufactureDate = t.ManufactureDate, ReleaseDate = t.ReleaseDate,
  TotalShelfLifeDays = t.TotalShelfLifeDays, CostPerReleasedPackUSD = t.CostPerReleasedPackUSD
FROM tmp_batch t
WHERE DimBatch.ProductionBatchID = t.ProductionBatchID;

INSERT INTO DimBatch (ProductionBatchID, BatchExpiryDate, StandardBatchSizePacks, ManufactureDate,
                      ReleaseDate, TotalShelfLifeDays, CostPerReleasedPackUSD)
SELECT t.* FROM tmp_batch t
WHERE NOT EXISTS (SELECT 1 FROM DimBatch d WHERE d.ProductionBatchID = t.ProductionBatchID)
ORDER BY t.ProductionBatchID;

-- ---------------------------------------------------- junk dimensions
-- A new combination of flags gets a new row; existing ones are reused.
INSERT INTO DimShipmentFlags (ColdChainRequiredFlag, OnTimeDeliveryFlag, InFullDeliveryFlag, OTIFFlag,
                              DeliveryExceptionReason, ShipmentStatus, TemperatureExcursionFlag, ProofOfDeliveryFlag)
SELECT DISTINCT ColdChainRequiredFlag, OnTimeDeliveryFlag, InFullDeliveryFlag, OTIFFlag,
       DeliveryExceptionReason, ShipmentStatus, TemperatureExcursionFlag, ProofOfDeliveryFlag
FROM stg_delivery s
WHERE NOT EXISTS (
  SELECT 1 FROM DimShipmentFlags f
  WHERE f.ColdChainRequiredFlag = s.ColdChainRequiredFlag AND f.OnTimeDeliveryFlag = s.OnTimeDeliveryFlag
    AND f.InFullDeliveryFlag = s.InFullDeliveryFlag AND f.OTIFFlag = s.OTIFFlag
    AND f.DeliveryExceptionReason = s.DeliveryExceptionReason
    AND f.ShipmentStatus IS NOT DISTINCT FROM s.ShipmentStatus
    AND f.TemperatureExcursionFlag = s.TemperatureExcursionFlag AND f.ProofOfDeliveryFlag = s.ProofOfDeliveryFlag);

INSERT INTO DimInventoryStatus (InventoryStatus, StockoutFlag, NearExpiryFlag, FEFOComplianceFlag,
                                CycleCountPerformedFlag, WarehouseActivityStatus)
SELECT DISTINCT InventoryStatus, StockoutFlag, NearExpiryFlag, FEFOComplianceFlag,
       CycleCountPerformedFlag, WarehouseActivityStatus
FROM stg_warehouse s
WHERE NOT EXISTS (
  SELECT 1 FROM DimInventoryStatus d
  WHERE d.InventoryStatus IS NOT DISTINCT FROM s.InventoryStatus
    AND d.StockoutFlag = s.StockoutFlag AND d.NearExpiryFlag = s.NearExpiryFlag
    AND d.FEFOComplianceFlag = s.FEFOComplianceFlag
    AND d.CycleCountPerformedFlag = s.CycleCountPerformedFlag
    AND d.WarehouseActivityStatus IS NOT DISTINCT FROM s.WarehouseActivityStatus);
