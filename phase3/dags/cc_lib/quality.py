"""
Data quality checks, run after every mart load and before the watermark moves.

ERROR checks stop the pipeline (the load is not committed and the dashboards
keep showing the last good data). WARN checks are only reported.
Every result goes to ops.dq_results.

The stream pipeline runs the sensor checks (fast enough for every minute);
the batch pipeline runs the sensor checks plus the stock, shipment and
traceability checks.
"""
from cc_lib import mart


def _pg_value(pg_conn, sql):
    with pg_conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()[0]


def _sensor_checks(pg_conn, one, check):
    # --- reconciliation: every staged reading is in the mart or logged as a reject
    stg = _pg_value(pg_conn, "SELECT count(*) FROM staging.stg_iot")
    fact = one("SELECT count(*) FROM Fact_Sensor_Reading")
    rejects = one("SELECT count(DISTINCT record_id) FROM etl_rejects WHERE source_table = 'Fact_Sensor_Reading'")
    check("Sensor readings: staging rows = mart rows + mart rejects", stg, fact + rejects, stg == fact + rejects)

    dupes = one("SELECT count(*) - count(DISTINCT SensorReadingID) FROM Fact_Sensor_Reading")
    check("Duplicate sensor readings (same SensorReadingID)", 0, dupes, dupes == 0)

    orphans = one("""
        SELECT count(*) FROM Fact_Sensor_Reading f
        WHERE NOT EXISTS (SELECT 1 FROM DimDevice d WHERE d.DeviceKey = f.DeviceKey)
           OR NOT EXISTS (SELECT 1 FROM DimDate d WHERE d.DateKey = f.EventDateKey)
           OR NOT EXISTS (SELECT 1 FROM DimTimeOfDay d WHERE d.TimeKey = f.EventTimeKey)
           OR NOT EXISTS (SELECT 1 FROM DimShipment d WHERE d.ShipmentKey = f.ShipmentKey)
           OR NOT EXISTS (SELECT 1 FROM DimWarehouse d WHERE d.WarehouseKey = f.WarehouseKey)
           OR NOT EXISTS (SELECT 1 FROM DimStorageZone d WHERE d.StorageZoneKey = f.StorageZoneKey)
           OR NOT EXISTS (SELECT 1 FROM DimSensorStatus d WHERE d.SensorStatusKey = f.SensorStatusKey)""")
    check("Sensor readings with a missing dimension row", 0, orphans, orphans == 0)

    wrong_unknown = one("""
        SELECT count(*) FROM Fact_Sensor_Reading f JOIN DimDevice d ON d.DeviceKey = f.DeviceKey
        WHERE (d.AssetType = 'Shipment' AND (f.ShipmentKey = -1 OR f.StorageZoneKey <> -1))
           OR (d.AssetType = 'WarehouseZone' AND (f.StorageZoneKey = -1 OR f.WarehouseKey = -1 OR f.ShipmentKey <> -1))""")
    check("Readings pointing to the wrong asset (zone vs truck)", 0, wrong_unknown, wrong_unknown == 0)

    pending = one("SELECT count(*) FROM Fact_Sensor_Reading WHERE LimitSource = 'Pending' OR ExposureMinutes IS NULL")
    check("Readings not yet judged against their limits", 0, pending, pending == 0)

    # --- the hourly exposure table and the excursions must agree with the readings
    diff = one("""SELECT round(abs((SELECT coalesce(sum(ExposureMinutes), 0) FROM Fact_Sensor_Reading)
                               - (SELECT coalesce(sum(MinutesMonitored), 0) FROM Fact_Thermal_Exposure_Hourly)), 1)""")
    check("Monitored minutes: readings = hourly exposure (difference)", "< 1", diff, diff < 1)

    diff = one("""SELECT round(abs((SELECT coalesce(sum(ExposureMinutes), 0) FROM Fact_Sensor_Reading WHERE TempOutOfRange = 1)
                               - (SELECT coalesce(sum(MinutesOutOfRange), 0) FROM Fact_Thermal_Exposure_Hourly)), 1)""")
    check("Minutes out of range: readings = hourly exposure (difference)", "< 1", diff, diff < 1)

    dupes = one("""SELECT count(*) FROM (SELECT DeviceKey, HourStartUTC FROM Fact_Thermal_Exposure_Hourly
                   GROUP BY ALL HAVING count(*) > 1)""")
    check("Duplicate device + hour rows in the hourly exposure", 0, dupes, dupes == 0)

    readings = one("SELECT count(*) FROM Fact_Sensor_Reading WHERE TempOutOfRange = 1")
    in_events = one("SELECT coalesce(sum(ReadingCount), 0) FROM Fact_Excursion_Event "
                    "WHERE ExcursionType LIKE '%temperature'")
    check("Out-of-range readings = readings inside temperature excursions", readings, in_events,
          readings == in_events)

    dupes = one("SELECT count(*) - count(DISTINCT ExcursionID) FROM Fact_Excursion_Event")
    check("Duplicate excursion IDs", 0, dupes, dupes == 0)

    # --- warnings: things to look at, not reasons to stop
    waiting = one("SELECT count(*) FROM Fact_Sensor_Reading WHERE LimitSource LIKE 'Logger - awaiting%'")
    check("Readings judged on logger limits while stock / delivery data is on its way", "info", waiting,
          True, "WARN")

    disagree = one("""
        SELECT count(*) FROM Fact_Sensor_Reading f JOIN DimSensorStatus s ON s.SensorStatusKey = f.SensorStatusKey
        WHERE (f.TempOutOfRange = 1) <> (s.TemperatureBreachFlag = 'Y')""")
    check("Readings where our range check and the logger's breach flag disagree", 0, disagree,
          disagree == 0, "WARN")

    mismatch = one("""
        SELECT count(DISTINCT dv.DeviceID) FROM Fact_Sensor_Reading f JOIN DimDevice dv ON dv.DeviceKey = f.DeviceKey
        WHERE f.LimitSource = 'Medicine'
          AND (f.AllowedMinTempC <> dv.ConfiguredMinTempC OR f.AllowedMaxTempC <> dv.ConfiguredMaxTempC)""")
    check("Loggers whose alarm limits differ from the medicines they watch", 0, mismatch, mismatch == 0, "WARN")

    mixed = one("SELECT count(*) FROM agg_zone_stock_daily WHERE IncompatibleMix")
    check("Zone-days storing medicines with incompatible temperature ranges", 0, mixed, mixed == 0, "WARN")

    late = one("SELECT round(100.0 * count(*) FILTER (WHERE DataLatencySeconds > 300) / nullif(count(*), 0), 2) "
               "FROM Fact_Sensor_Reading")
    check("Readings that reached the platform more than 5 minutes late (%)", "< 5", late,
          late is None or late < 5, "WARN")


def _batch_checks(pg_conn, one, check):
    stg_rows = _pg_value(pg_conn, "SELECT count(*) FROM staging.stg_warehouse")
    fact_rows = one("SELECT count(*) FROM Fact_Inventory_Snapshot")
    rejects = one("SELECT count(DISTINCT record_id) FROM etl_rejects WHERE source_table = 'Fact_Inventory_Snapshot'")
    check("Lot snapshots: staging rows = mart rows + mart rejects", stg_rows, fact_rows + rejects,
          stg_rows == fact_rows + rejects)

    stg_lines = _pg_value(pg_conn, "SELECT count(*) FROM staging.stg_mfr_delivery")
    fact_lines = one("SELECT count(*) FROM Fact_Shipment")
    line_rejects = one("SELECT count(DISTINCT record_id) FROM etl_rejects WHERE source_table = 'Fact_Shipment'")
    check("Shipment lines: staging rows = mart rows + mart rejects", stg_lines, fact_lines + line_rejects,
          stg_lines == fact_lines + line_rejects)

    orphans = one("""
        SELECT count(*) FROM Fact_Shipment f
        WHERE NOT EXISTS (SELECT 1 FROM DimShipment d WHERE d.ShipmentKey = f.ShipmentKey)
           OR NOT EXISTS (SELECT 1 FROM DimShipmentFlags d WHERE d.ShipmentFlagsKey = f.ShipmentFlagsKey)
           OR NOT EXISTS (SELECT 1 FROM DimCarrier d WHERE d.CarrierKey = f.CarrierKey)
           OR NOT EXISTS (SELECT 1 FROM DimPlant d WHERE d.PlantKey = f.PlantKey)
           OR NOT EXISTS (SELECT 1 FROM DimWarehouse d WHERE d.WarehouseKey = f.WarehouseKey)""")
    check("Shipment lines with a missing dimension row", 0, orphans, orphans == 0)

    orphans = one("""
        SELECT count(*) FROM Fact_Inventory_Snapshot f
        WHERE NOT EXISTS (SELECT 1 FROM DimWarehouse d WHERE d.WarehouseKey = f.WarehouseKey)
           OR NOT EXISTS (SELECT 1 FROM DimMedicine d WHERE d.MedicineKey = f.MedicineKey)
           OR NOT EXISTS (SELECT 1 FROM DimBatch d WHERE d.BatchKey = f.BatchKey)
           OR NOT EXISTS (SELECT 1 FROM DimStorageZone d WHERE d.StorageZoneKey = f.StorageZoneKey)
           OR NOT EXISTS (SELECT 1 FROM DimShipment d WHERE d.ShipmentKey = f.InboundShipmentKey)""")
    check("Lot snapshots with a missing dimension row", 0, orphans, orphans == 0)

    negative = one("SELECT count(*) FROM Fact_Inventory_Snapshot WHERE ClosingQuantityPacks < 0")
    check("Lot snapshots with negative stock", 0, negative, negative == 0)

    # --- traceability: every lot is traced, and traced back to its shipment line
    lots = one("SELECT count(DISTINCT WarehouseLotID) FROM Fact_Inventory_Snapshot")
    traced = one("SELECT count(*) FROM Fact_Lot_Traceability")
    check("Lots in stock history = lots in the traceability fact", lots, traced, lots == traced)

    dupes = one("SELECT count(*) - count(DISTINCT WarehouseLotID) FROM Fact_Lot_Traceability")
    check("Duplicate lots in the traceability fact", 0, dupes, dupes == 0)
    dupes = one("""SELECT (SELECT count(*) - count(DISTINCT ShipmentID) FROM agg_shipment_cargo)
                        + (SELECT count(*) FROM (SELECT StorageZoneID, SnapshotDate FROM agg_zone_stock_daily
                                                 GROUP BY ALL HAVING count(*) > 1))""")
    check("Duplicate rows in the zone stock / truck cargo tables", 0, dupes, dupes == 0)

    no_line = one("SELECT count(*) FROM Fact_Lot_Traceability WHERE DispatchDateKey IS NULL")
    check("Lots whose inbound shipment line was rejected (see etl_rejects)", "info", no_line, True, "WARN")

    # cargo is built from Fact_Shipment: every shipment with loaded lines must have it
    no_cargo = one("""SELECT count(DISTINCT s.ShipmentID) FROM Fact_Shipment f
                      JOIN DimShipment s USING (ShipmentKey)
                      WHERE NOT EXISTS (SELECT 1 FROM agg_shipment_cargo c WHERE c.ShipmentID = s.ShipmentID)""")
    check("Shipments with loaded lines but no cargo limits", 0, no_cargo, no_cargo == 0)
    # a shipment whose every line was rejected (e.g. its batch row was broken and rejected
    # at ingestion) has no cargo; its readings stay on the logger limits. Logged in etl_rejects.
    no_lines = one("""SELECT count(*) FROM DimShipment s
                      WHERE s.ShipmentKey > 0 AND NOT s.IsInferred
                        AND NOT EXISTS (SELECT 1 FROM Fact_Shipment f WHERE f.ShipmentKey = s.ShipmentKey)""")
    check("Shipments whose lines were all rejected (see etl_rejects)", "info", no_lines, True, "WARN")

    # --- slowly changing dimensions
    bad = one("SELECT count(*) FROM (SELECT WarehouseID FROM DimWarehouse WHERE IsCurrent "
              "GROUP BY 1 HAVING count(*) <> 1)")
    check("Warehouses without exactly one current version", 0, bad, bad == 0)
    overlap = one("""SELECT count(*) FROM DimWarehouse a JOIN DimWarehouse b
                     ON a.WarehouseID = b.WarehouseID AND a.WarehouseKey < b.WarehouseKey
                    AND a.EffectiveFrom <= b.EffectiveTo AND b.EffectiveFrom <= a.EffectiveTo""")
    check("Overlapping warehouse versions", 0, overlap, overlap == 0)

    inferred = one("SELECT count(*) FROM DimShipment WHERE IsInferred")
    check("Trucks reporting whose delivery record has not arrived yet (inferred shipments)", "info",
          inferred, True, "WARN")


def run_checks(pg_conn, batch_id, pipeline):
    con = mart.connect()
    results = []

    def check(name, expected, actual, passed, severity="ERROR"):
        results.append((batch_id, name, str(expected), str(actual), bool(passed), severity))

    def one(sql):
        return con.execute(sql).fetchone()[0]

    try:
        _sensor_checks(pg_conn, one, check)
        if pipeline == "batch":
            _batch_checks(pg_conn, one, check)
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
