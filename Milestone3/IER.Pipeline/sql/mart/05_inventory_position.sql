-- =====================================================================
-- 05  Fact_Inventory_Position: daily stock position per warehouse + medicine
--
-- Built from the lot snapshots. Only the snapshot dates touched by this load
-- (and everything after them) are rebuilt: those day-partitions are deleted
-- and written again, so a re-run gives the same result.
--
-- Metrics (thresholds come from the product master and ref_inventory_policy):
--   Average daily demand  = packs shipped over the last 30 days / 30
--   Days of cover         = usable packs / average daily demand
--   Safety stock          = demand x SafetyStockDays
--   Reorder point         = demand x (SafetyStockDays + ManufacturingLeadTimeDays + ReorderReviewCycleDays)
--   Overstock threshold   = demand x 180 days
--   Stockout              nothing usable on the shelf while demand is at least 1 pack a day
--   Status                Stockout | Below safety stock | Below reorder point | Healthy | Overstock | In quarantine
--   Stockout risk         Stocked out | High | Medium | Low
-- =====================================================================
CREATE OR REPLACE TEMP TABLE tmp_params AS
SELECT
  (SELECT affected_from FROM etl_run WHERE finished_at IS NULL ORDER BY started_at DESC LIMIT 1) AS from_d,
  (SELECT max(SnapshotDate) FROM Fact_Inventory_Snapshot)                                        AS to_d,
  (SELECT value FROM ref_inventory_policy WHERE parameter = 'demand_window_days')                AS win,
  (SELECT value FROM ref_inventory_policy WHERE parameter = 'overstock_cover_days')              AS overstock_days,
  (SELECT value FROM ref_inventory_policy WHERE parameter = 'near_expiry_days')                  AS near_days,
  (SELECT value FROM ref_inventory_policy WHERE parameter = 'stockout_min_daily_demand')         AS min_demand;

-- daily totals per warehouse + medicine (lots added together)
CREATE OR REPLACE TEMP TABLE tmp_daily AS
SELECT f.SnapshotDate, w.WarehouseID, m.MedicineID,
       sum(f.ClosingQuantityPacks)                                            AS OnHandPacks,
       sum(f.UsableQuantityPacks)                                             AS UsablePacks,
       sum(f.AvailableQuantityPacks)                                          AS AvailablePacks,
       sum(f.QuarantineQuantityPacks)                                         AS QuarantinePacks,
       sum(f.ShippedQuantityPacks)                                            AS ShippedPacks,
       count(*) FILTER (WHERE f.ClosingQuantityPacks > 0)                     AS LotsOnHand,
       min(f.DaysRemainingShelfLife) FILTER (WHERE f.UsableQuantityPacks > 0) AS NearestExpiryDays,
       sum(f.UsableQuantityPacks) FILTER (WHERE f.DaysRemainingShelfLife <= p.near_days) AS NearExpiryPacks,
       sum(f.InventoryCostValueUSD)                                           AS InventoryCostValueUSD
FROM Fact_Inventory_Snapshot f
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
JOIN DimMedicine m  ON m.MedicineKey = f.MedicineKey
CROSS JOIN tmp_params p
WHERE p.from_d IS NOT NULL
  AND f.SnapshotDate BETWEEN p.from_d - (p.win - 1) AND p.to_d
GROUP BY ALL;

-- every warehouse + medicine that has ever held stock, on every day from its
-- first delivery, so days with no stock at all are visible as stockouts
CREATE OR REPLACE TEMP TABLE tmp_grid AS
WITH pairs AS (
  SELECT w.WarehouseID, m.MedicineID, min(f.SnapshotDate) AS first_d
  FROM Fact_Inventory_Snapshot f
  JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
  JOIN DimMedicine m  ON m.MedicineKey = f.MedicineKey
  GROUP BY ALL
),
cal AS (
  SELECT CAST(ts AS DATE) AS d
  FROM tmp_params p, generate_series(p.from_d - (p.win - 1), p.to_d, INTERVAL 1 DAY) AS t(ts)
  WHERE p.from_d IS NOT NULL
)
SELECT c.d AS SnapshotDate, pr.WarehouseID, pr.MedicineID,
       COALESCE(x.OnHandPacks, 0)      AS OnHandPacks,
       COALESCE(x.UsablePacks, 0)      AS UsablePacks,
       COALESCE(x.AvailablePacks, 0)   AS AvailablePacks,
       COALESCE(x.QuarantinePacks, 0)  AS QuarantinePacks,
       COALESCE(x.ShippedPacks, 0)     AS ShippedPacks,
       COALESCE(x.LotsOnHand, 0)       AS LotsOnHand,
       x.NearestExpiryDays,
       COALESCE(x.NearExpiryPacks, 0)  AS NearExpiryPacks,
       COALESCE(x.InventoryCostValueUSD, 0) AS InventoryCostValueUSD
FROM pairs pr
JOIN cal c ON c.d >= pr.first_d
LEFT JOIN tmp_daily x ON x.SnapshotDate = c.d AND x.WarehouseID = pr.WarehouseID AND x.MedicineID = pr.MedicineID;

CREATE OR REPLACE TEMP TABLE tmp_position AS
WITH demand AS (
  SELECT g.*,
         -- the window size is filled in from ref_inventory_policy before this runs
         sum(ShippedPacks) OVER (PARTITION BY WarehouseID, MedicineID ORDER BY SnapshotDate
                                 ROWS BETWEEN {{demand_window_days_minus_1}} PRECEDING AND CURRENT ROW)
           / {{demand_window_days}}.0                                       AS adu
  FROM tmp_grid g
),
calc AS (
  SELECT d.*,
         rp.SafetyStockDays, rp.ManufacturingLeadTimeDays, rp.ReorderReviewCycleDays,
         CASE WHEN d.adu > 0 THEN d.UsablePacks / d.adu END                 AS doc,
         ceil(d.adu * rp.SafetyStockDays)                                    AS ss,
         ceil(d.adu * (rp.SafetyStockDays + rp.ManufacturingLeadTimeDays + rp.ReorderReviewCycleDays)) AS rop,
         ceil(d.adu * (SELECT overstock_days FROM tmp_params))               AS ost
  FROM demand d
  JOIN ref_replenishment_policy rp ON rp.MedicineID = d.MedicineID
  WHERE d.SnapshotDate >= (SELECT from_d FROM tmp_params)
    -- an empty shelf is only tracked while the medicine still has real demand here
    AND (d.OnHandPacks > 0 OR d.adu >= (SELECT min_demand FROM tmp_params))
)
SELECT c.*,
       CASE WHEN UsablePacks = 0 AND adu >= (SELECT min_demand FROM tmp_params) THEN 'Stockout'
            WHEN UsablePacks = 0             THEN 'In quarantine'
            WHEN adu = 0                     THEN 'Overstock'
            WHEN UsablePacks < ss            THEN 'Below safety stock'
            WHEN UsablePacks < rop           THEN 'Below reorder point'
            WHEN UsablePacks > ost           THEN 'Overstock'
            ELSE 'Healthy' END                                               AS status
FROM calc c;

DELETE FROM Fact_Inventory_Position
WHERE SnapshotDate >= (SELECT from_d FROM tmp_params);

INSERT INTO Fact_Inventory_Position
SELECT CAST(strftime(p.SnapshotDate, '%Y%m%d') AS INTEGER), p.SnapshotDate,
       w.WarehouseKey, m.MedicineKey,
       p.OnHandPacks, p.UsablePacks, p.AvailablePacks, p.QuarantinePacks, p.ShippedPacks, p.LotsOnHand,
       round(p.adu, 2), round(p.doc, 1),
       p.ss, p.rop, p.ost,
       CASE WHEN p.status IN ('Stockout', 'Below safety stock', 'Below reorder point')
            THEN GREATEST(p.rop - p.UsablePacks, 0) ELSE 0 END,
       CASE WHEN p.adu = 0 THEN p.UsablePacks ELSE GREATEST(p.UsablePacks - p.ost, 0) END,
       p.status,
       CASE p.status WHEN 'Stockout' THEN 1 WHEN 'Below safety stock' THEN 2
                     WHEN 'Below reorder point' THEN 3 WHEN 'Healthy' THEN 4
                     WHEN 'Overstock' THEN 5 ELSE 6 END,
       CASE p.status WHEN 'Stockout' THEN 'Stocked out' WHEN 'Below safety stock' THEN 'High'
                     WHEN 'Below reorder point' THEN 'Medium' ELSE 'Low' END,
       CASE WHEN p.adu > 0 AND p.UsablePacks > 0 THEN p.SnapshotDate + CAST(floor(p.doc) AS INTEGER) END,
       p.NearestExpiryDays, p.NearExpiryPacks, round(p.InventoryCostValueUSD, 2),
       round(CASE WHEN p.OnHandPacks > 0
                  THEN (CASE WHEN p.adu = 0 THEN p.UsablePacks ELSE GREATEST(p.UsablePacks - p.ost, 0) END)
                       * p.InventoryCostValueUSD / p.OnHandPacks
                  ELSE 0 END, 2)
FROM tmp_position p
JOIN DimWarehouse w ON w.WarehouseID = p.WarehouseID AND p.SnapshotDate BETWEEN w.EffectiveFrom AND w.EffectiveTo
JOIN DimMedicine m  ON m.MedicineID = p.MedicineID AND p.SnapshotDate BETWEEN m.EffectiveFrom AND m.EffectiveTo
ORDER BY p.SnapshotDate, w.WarehouseKey, m.MedicineKey;
