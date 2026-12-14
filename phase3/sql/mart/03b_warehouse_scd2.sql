-- =====================================================================
-- 03b  DimWarehouse SCD Type 2 on capacity
--
-- A new capacity starts a new version on the first snapshot date that shows
-- it (not on the day the pipeline happens to run), so every daily snapshot
-- joins to the capacity that was true on that day.
-- The pipeline runs this file until it changes nothing, so several capacity
-- changes arriving in one load are applied one after the other.
-- =====================================================================
CREATE OR REPLACE TEMP TABLE tmp_capacity_change AS
SELECT d.WarehouseKey, v.WarehouseID, v.TotalCapacityPacks, v.FirstSeen
FROM DimWarehouse d
JOIN tmp_warehouse_versions v
  ON v.WarehouseID = d.WarehouseID
 AND v.TotalCapacityPacks IS DISTINCT FROM d.TotalCapacityPacks
 AND v.FirstSeen > d.EffectiveFrom
WHERE d.IsCurrent
QUALIFY row_number() OVER (PARTITION BY v.WarehouseID ORDER BY v.FirstSeen) = 1;

UPDATE DimWarehouse SET EffectiveTo = c.FirstSeen - 1, IsCurrent = FALSE
FROM tmp_capacity_change c
WHERE DimWarehouse.WarehouseKey = c.WarehouseKey;

INSERT INTO DimWarehouse (WarehouseID, WarehouseGLN, WarehouseName, Region, WarehouseType, LocationKey,
                          TotalCapacityPacks, EffectiveFrom, EffectiveTo, IsCurrent)
SELECT d.WarehouseID, d.WarehouseGLN, d.WarehouseName, d.Region, d.WarehouseType, d.LocationKey,
       c.TotalCapacityPacks, c.FirstSeen, DATE '9999-12-31', TRUE
FROM tmp_capacity_change c
JOIN DimWarehouse d ON d.WarehouseKey = c.WarehouseKey;

SELECT count(*) AS changes FROM tmp_capacity_change;
