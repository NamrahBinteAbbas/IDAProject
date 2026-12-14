"""
Storage layer monitoring.

After every run, records for each table in each layer:
  * row count            (SELECT COUNT(*))
  * storage size in MB   (Postgres table + indexes; DuckDB file; Parquet folder)
  * date coverage        (first date, last date, number of days covered)
Results go to ops.storage_metrics, which feeds the storage dashboard.
"""
import calendar
import os

import duckdb

from cc_lib import mart, publish

# staging table -> its main date column
STAGING_TABLES = {
    "staging.stg_master": "EffectiveFromDate",
    "staging.stg_manufacturing": "OrderDate",
    "staging.stg_mfr_delivery": "ActualDeliveryDate",
    "staging.stg_warehouse": "SnapshotDate",
    "staging.stg_iot": "EventTimestampUTC",
}

MART_TABLES = {
    "Fact_Sensor_Reading": "EventTimestampUTC",
    "Fact_Thermal_Exposure_Hourly": "HourStartUTC",
    "Fact_Excursion_Event": "StartUTC",
    "Fact_Lot_Traceability": None,
    "Fact_Shipment": None,
    "Fact_Inventory_Snapshot": "SnapshotDate",
    "DimDevice": None,
    "DimSensorStatus": None,
    "DimTimeOfDay": None,
    "DimWarehouse": None,
    "DimStorageZone": None,
    "DimMedicine": None,
    "DimBatch": None,
    "DimShipment": None,
    "DimCarrier": None,
    "agg_zone_stock_daily": "SnapshotDate",
    "agg_shipment_cargo": "DispatchDate",
}


def _folder_mb(path):
    total = 0
    for root, _, files in os.walk(path):
        total += sum(os.path.getsize(os.path.join(root, f)) for f in files)
    return total / 1024 / 1024


def record_staging(pg_conn, batch_id):
    rows = []
    with pg_conn.cursor() as cur:
        for table, date_col in STAGING_TABLES.items():
            # a partitioned table's size is the sum of its partitions
            cur.execute(f"""
                SELECT count(*),
                       (SELECT coalesce(sum(pg_total_relation_size(c.oid)), 0)
                        FROM pg_class c
                        WHERE c.oid = '{table}'::regclass
                           OR c.oid IN (SELECT inhrelid FROM pg_inherits WHERE inhparent = '{table}'::regclass)
                       ) / 1024.0 / 1024.0,
                       min("{date_col}"), max("{date_col}")
                FROM {table}""")
            count, size_mb, first, last = cur.fetchone()
            if hasattr(first, "date"):
                first, last = first.date(), last.date()
            days = (last - first).days if first and last else None
            rows.append((batch_id, "staging", table, count, size_mb, first, last, days))
        cur.execute("SELECT pg_database_size(current_database()) / 1024.0 / 1024.0")
        rows.append((batch_id, "staging", "POSTGRES DATABASE TOTAL", None, cur.fetchone()[0], None, None, None))
    _save(pg_conn, rows)
    return rows


def record_mart(pg_conn, batch_id):
    rows = []
    con = mart.connect()
    try:
        for table, date_col in MART_TABLES.items():
            if date_col:
                count, first, last = con.execute(f"SELECT count(*), min({date_col}), max({date_col}) FROM {table}").fetchone()
            else:
                count, first, last = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0], None, None
            if hasattr(first, "date"):
                first, last = first.date(), last.date()
            days = (last - first).days if first and last else None
            rows.append((batch_id, "mart", table, count, None, first, last, days))
    finally:
        con.close()
    rows.append((batch_id, "mart", "DUCKDB FILE TOTAL", None, os.path.getsize(mart.MART_FILE) / 1024 / 1024,
                 None, None, None))
    for folder in publish.LAKE_TABLES:
        base = os.path.join(publish.LAKE_DIR, folder)
        if not os.path.isdir(base):
            continue
        months = sorted(d.split("=", 1)[1] for d in os.listdir(base) if d.startswith("event_month="))
        lake_rows = None
        if months:
            q = duckdb.connect()
            try:
                lake_rows = q.execute(f"SELECT count(*) FROM read_parquet('{base}/*/*.parquet')").fetchone()[0]
            finally:
                q.close()
        first = f"{months[0]}-01" if months else None
        last = None
        if months:
            y, m = map(int, months[-1].split("-"))
            last = f"{y}-{m:02d}-{calendar.monthrange(y, m)[1]:02d}"
        rows.append((batch_id, "lake", f"{folder} (parquet, {len(months)} monthly partitions)", lake_rows,
                     _folder_mb(base), first, last, None))
    _save(pg_conn, rows)
    return rows


def _save(pg_conn, rows):
    with pg_conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO ops.storage_metrics (batch_id, layer, table_name, row_count, size_mb,
                                                first_date, last_date, coverage_days)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""", rows)
    pg_conn.commit()
    for r in rows:
        size = f"{float(r[4]):.2f} MB" if r[4] is not None else ""
        print(f"[storage] {r[1]:8s} {r[2]:36s} rows={r[3]} {size} {r[5] or ''} -> {r[6] or ''}")
