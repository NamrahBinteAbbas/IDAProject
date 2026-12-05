"""
Data quality checks, run after every mart load and before the watermark moves.

ERROR checks stop the pipeline (the load is not committed and the dashboards
keep showing the last good data). WARN checks are only reported.
Every result goes to ops.dq_results.
"""
from inv_lib import mart


def _pg_value(pg_conn, sql):
    with pg_conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()[0]


def run_checks(pg_conn, batch_id):
    con = mart.connect()
    results = []

    def check(name, expected, actual, passed, severity="ERROR"):
        results.append((batch_id, name, str(expected), str(actual), bool(passed), severity))

    def one(sql):
        return con.execute(sql).fetchone()[0]

    try:
        # --- reconciliation: every staged row is either in the mart or logged as a reject
        stg_rows = _pg_value(pg_conn, "SELECT count(*) FROM staging.stg_warehouse")
        fact_rows = one("SELECT count(*) FROM Fact_Inventory_Snapshot")
        rejects = one("SELECT count(DISTINCT record_id) FROM etl_rejects WHERE source_table = 'Fact_Inventory_Snapshot'")
        check("Lot snapshots: staging rows = mart rows + mart rejects", stg_rows, fact_rows + rejects,
              stg_rows == fact_rows + rejects)

        stg_stock = _pg_value(pg_conn, 'SELECT coalesce(sum("ClosingQuantityPacks"), 0) FROM staging.stg_warehouse')
        fact_stock = one("SELECT coalesce(sum(ClosingQuantityPacks), 0) FROM Fact_Inventory_Snapshot")
        check("Closing stock (packs): staging = mart", stg_stock, fact_stock,
              rejects > 0 or stg_stock == fact_stock)

        stg_lines = _pg_value(pg_conn, "SELECT count(*) FROM staging.stg_mfr_delivery")
        fact_lines = one("SELECT count(*) FROM Fact_Shipment")
        line_rejects = one("SELECT count(DISTINCT record_id) FROM etl_rejects WHERE source_table = 'Fact_Shipment'")
        check("Shipment lines: staging rows = mart rows + mart rejects", stg_lines, fact_lines + line_rejects,
              stg_lines == fact_lines + line_rejects)

        stg_batches = _pg_value(pg_conn, "SELECT count(*) FROM staging.stg_manufacturing")
        fact_batches = one("SELECT count(*) FROM Fact_Manufacturing")
        batch_rejects = one("SELECT count(DISTINCT record_id) FROM etl_rejects WHERE source_table = 'Fact_Manufacturing'")
        check("Manufacturing orders: staging rows = mart rows + mart rejects", stg_batches,
              fact_batches + batch_rejects, stg_batches == fact_batches + batch_rejects)

        # --- referential integrity
        orphans = one("""
            SELECT count(*) FROM Fact_Inventory_Snapshot f
            WHERE NOT EXISTS (SELECT 1 FROM DimWarehouse d WHERE d.WarehouseKey = f.WarehouseKey)
               OR NOT EXISTS (SELECT 1 FROM DimMedicine d WHERE d.MedicineKey = f.MedicineKey)
               OR NOT EXISTS (SELECT 1 FROM DimBatch d WHERE d.BatchKey = f.BatchKey)
               OR NOT EXISTS (SELECT 1 FROM DimInventoryStatus d WHERE d.InventoryStatusKey = f.InventoryStatusKey)
               OR NOT EXISTS (SELECT 1 FROM DimStorageZone d WHERE d.StorageZoneKey = f.StorageZoneKey)
               OR NOT EXISTS (SELECT 1 FROM DimShipment d WHERE d.ShipmentKey = f.InboundShipmentKey)
               OR NOT EXISTS (SELECT 1 FROM DimDate d WHERE d.DateKey = f.SnapshotDateKey)""")
        check("Lot snapshots with a missing dimension row", 0, orphans, orphans == 0)

        orphans = one("""
            SELECT count(*) FROM Fact_Shipment f
            WHERE NOT EXISTS (SELECT 1 FROM DimShipment d WHERE d.ShipmentKey = f.ShipmentKey)
               OR NOT EXISTS (SELECT 1 FROM DimShipmentFlags d WHERE d.ShipmentFlagsKey = f.ShipmentFlagsKey)
               OR NOT EXISTS (SELECT 1 FROM DimLocation d WHERE d.LocationKey = f.DestinationLocationKey)
               OR NOT EXISTS (SELECT 1 FROM DimCarrier d WHERE d.CarrierKey = f.CarrierKey)
               OR NOT EXISTS (SELECT 1 FROM DimWarehouse d WHERE d.WarehouseKey = f.WarehouseKey)""")
        check("Shipment lines with a missing dimension row", 0, orphans, orphans == 0)

        orphans = one("""
            SELECT count(*) FROM Fact_Manufacturing f
            WHERE NOT EXISTS (SELECT 1 FROM DimMfgProfile d WHERE d.MfgProfileKey = f.MfgProfileKey)
               OR NOT EXISTS (SELECT 1 FROM DimBatch d WHERE d.BatchKey = f.BatchKey)
               OR NOT EXISTS (SELECT 1 FROM DimPlant d WHERE d.PlantKey = f.PlantKey)""")
        check("Manufacturing orders with a missing dimension row", 0, orphans, orphans == 0)

        orphans = one("""
            SELECT count(*) FROM Fact_Inventory_Position f
            WHERE NOT EXISTS (SELECT 1 FROM DimWarehouse d WHERE d.WarehouseKey = f.WarehouseKey)
               OR NOT EXISTS (SELECT 1 FROM DimMedicine d WHERE d.MedicineKey = f.MedicineKey)""")
        check("Stock positions with a missing dimension row", 0, orphans, orphans == 0)

        reject_pct = round(100.0 * rejects / stg_rows, 2) if stg_rows else 0
        check("Lot snapshots rejected by the mart (% of staging)", "< 1", reject_pct, reject_pct < 1, "WARN")

        # --- business rules
        negative = one("SELECT count(*) FROM Fact_Inventory_Snapshot WHERE ClosingQuantityPacks < 0 "
                       "OR UsableQuantityPacks < 0")
        check("Lot snapshots with negative stock", 0, negative, negative == 0)

        unbalanced = one("""
            SELECT count(*) FROM Fact_Inventory_Snapshot
            WHERE ClosingQuantityPacks <> OpeningQuantityPacks + ReceivedQuantityPacks - ShippedQuantityPacks
                  + TransferInQuantityPacks - TransferOutQuantityPacks - DamagedQuantityPacks
                  - ExpiredQuantityPacks + AdjustmentQuantityPacks""")
        check("Lot snapshots where stock does not balance", 0, unbalanced, unbalanced == 0)

        dupes = one("""SELECT count(*) FROM (SELECT SnapshotDate, WarehouseKey, MedicineKey FROM Fact_Inventory_Position
                       GROUP BY ALL HAVING count(*) > 1)""")
        check("Duplicate warehouse + medicine + day positions", 0, dupes, dupes == 0)

        dupes = one("SELECT count(*) - count(DISTINCT InventorySnapshotID) FROM Fact_Inventory_Snapshot")
        check("Duplicate lot snapshots", 0, dupes, dupes == 0)

        # days remaining shelf life is calculated in the mart; it must agree with
        # the DaysToExpiry the warehouse system sent
        mismatch = one("SELECT count(*) FROM Fact_Inventory_Snapshot "
                       "WHERE DaysToExpiry IS DISTINCT FROM DaysRemainingShelfLife")
        check("Calculated days to expiry differs from the source", 0, mismatch, mismatch == 0, "WARN")

        # --- slowly changing dimensions
        bad = one("SELECT count(*) FROM (SELECT WarehouseID FROM DimWarehouse WHERE IsCurrent "
                  "GROUP BY 1 HAVING count(*) <> 1)")
        check("Warehouses without exactly one current version", 0, bad, bad == 0)
        overlap = one("""SELECT count(*) FROM DimWarehouse a JOIN DimWarehouse b
                         ON a.WarehouseID = b.WarehouseID AND a.WarehouseKey < b.WarehouseKey
                        AND a.EffectiveFrom <= b.EffectiveTo AND b.EffectiveFrom <= a.EffectiveTo""")
        check("Overlapping warehouse versions", 0, overlap, overlap == 0)
        bad = one("SELECT count(*) FROM (SELECT MedicineID FROM DimMedicine WHERE IsCurrent "
                  "GROUP BY 1 HAVING count(*) <> 1)")
        check("Medicines without exactly one current version", 0, bad, bad == 0)

        # --- freshness and plausibility
        stg_last = _pg_value(pg_conn, 'SELECT max("SnapshotDate") FROM staging.stg_warehouse')
        mart_last = one("SELECT max(SnapshotDate) FROM Fact_Inventory_Position")
        check("Latest snapshot date: staging = mart", stg_last, mart_last, stg_last == mart_last)

        fefo = one("SELECT round(100.0 * sum(CompliantPickLines) / nullif(sum(PickLines), 0), 2) FROM agg_fefo_monthly")
        check("Overall FEFO compliance (%) is plausible", "80-100", fefo, fefo is not None and 80 <= fefo <= 100, "WARN")
    finally:
        con.close()

    with pg_conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO ops.dq_results (batch_id, check_name, expected, actual, passed, severity)
               VALUES (%s,%s,%s,%s,%s,%s)""", results)
    pg_conn.commit()

    for r in results:
        print(f"[dq] {'PASS' if r[4] else 'FAIL'} {r[5]:5s} {r[1]}: expected {r[2]}, got {r[3]}")
    failed = [r[1] for r in results if not r[4] and r[5] == "ERROR"]
    if failed:
        raise RuntimeError(f"{len(failed)} data quality check(s) failed: {failed}")
    return results
