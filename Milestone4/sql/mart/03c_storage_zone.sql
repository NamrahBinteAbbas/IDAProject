-- =====================================================================
-- 03c  DimStorageZone (outrigger of DimWarehouse)
--
-- Runs after the warehouse SCD 2 step so a zone points to the warehouse
-- version that was valid on the day the zone first appeared.
-- ZoneType comes from the zone ID (WH006-COLD-01 -> Cold), the maximum
-- temperature from the storage condition ('2-8 C' -> 8, '15-25 C' -> 25).
-- Zones that only have a logger (no stock in 04) are added by 03d.
-- =====================================================================
CREATE OR REPLACE TEMP TABLE tmp_zone AS
SELECT StorageZoneID,
       arg_min(WarehouseID, SnapshotDate)       AS WarehouseID,
       min(SnapshotDate)                        AS FirstSeen,
       arg_max(StorageCondition, SnapshotDate)  AS StorageCondition
FROM stg_warehouse
WHERE StorageZoneID <> '' AND SnapshotDate IS NOT NULL
GROUP BY StorageZoneID;

INSERT INTO DimStorageZone (StorageZoneID, WarehouseKey, ZoneType, StorageCondition, StorageMaxTempC)
SELECT z.StorageZoneID,
       COALESCE(w.WarehouseKey, -1),
       CASE split_part(z.StorageZoneID, '-', 2) WHEN 'COLD' THEN 'Cold'
                                                WHEN 'AMB'  THEN 'Ambient' ELSE 'Other' END,
       z.StorageCondition,
       TRY_CAST(regexp_extract(z.StorageCondition, '-\s*(\d+)', 1) AS SMALLINT)
FROM tmp_zone z
LEFT JOIN DimWarehouse w ON w.WarehouseID = z.WarehouseID
                        AND z.FirstSeen BETWEEN w.EffectiveFrom AND w.EffectiveTo
WHERE NOT EXISTS (SELECT 1 FROM DimStorageZone d WHERE d.StorageZoneID = z.StorageZoneID)
ORDER BY z.StorageZoneID;

-- Type 1 on the storage condition. A zone with a logger keeps the maximum
-- temperature configured on the logger (file 07 wins, as in the design).
UPDATE DimStorageZone SET
  StorageCondition = z.StorageCondition,
  StorageMaxTempC  = CASE WHEN DimStorageZone.HasLogger THEN DimStorageZone.StorageMaxTempC
                          ELSE TRY_CAST(regexp_extract(z.StorageCondition, '-\s*(\d+)', 1) AS SMALLINT) END
FROM tmp_zone z
WHERE DimStorageZone.StorageZoneID = z.StorageZoneID
  AND DimStorageZone.StorageCondition IS DISTINCT FROM z.StorageCondition;
