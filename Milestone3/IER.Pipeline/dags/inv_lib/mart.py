"""
Transformation & Dimensional Modelling layer - Phase 2

Moves rows from the Postgres staging area into the DuckDB inventory mart.

Only rows that reached staging since the last successful load are processed
(a watermark on staging.loaded_at per table). Each step runs one SQL file from
sql/mart and is timed into ops.transform_log:

    pull_new_rows      staging rows newer than the watermark -> delta_* tables
    load_dimensions    02 cleansing views, 03 dimensions, 03b warehouse SCD 2,
                       03c storage zones
    load_facts         04 lot snapshots, manufacturing orders, shipment lines
    build_positions    05 daily stock position per warehouse + medicine
    build_aggregates   06 summary tables, 07 BI views
    commit_load        moves the watermark forward (only after the checks pass)

If any step fails the watermark does not move, so the next run picks up the
same rows again. Every step is safe to repeat.
"""
import os
import time
from datetime import datetime, timezone

import duckdb

DATA_DIR = os.environ.get("INV_DATA_DIR", "/opt/airflow/data")
SQL_DIR = os.environ.get("INV_SQL_DIR", "/opt/airflow/sql/mart")
MART_FILE = os.path.join(DATA_DIR, "warehouse", "inventory_mart.duckdb")
TMP_DIR = os.path.join(DATA_DIR, "tmp")

# staging table -> delta table in DuckDB
STAGING_TABLES = {
    "staging.stg_master": "delta_master",
    "staging.stg_manufacturing": "delta_manufacturing",
    "staging.stg_mfr_delivery": "delta_delivery",
    "staging.stg_warehouse": "delta_warehouse",
}


def connect():
    os.makedirs(os.path.dirname(MART_FILE), exist_ok=True)
    return duckdb.connect(MART_FILE)


def _sql(name, con=None):
    text = open(os.path.join(SQL_DIR, name), encoding="utf-8").read()
    if con is not None:
        params = dict(con.execute("SELECT parameter, value FROM ref_inventory_policy").fetchall())
        for key, value in params.items():
            text = text.replace("{{" + key + "}}", str(value))
            text = text.replace("{{" + key + "_minus_1}}", str(value - 1))
    return text


def _log_step(pg_conn, batch_id, step, started, seconds, rows, status, error=None):
    if pg_conn is None:
        return
    with pg_conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.transform_log (batch_id, step_name, started_at, duration_sec,
                                              rows_affected, status, error_message)
               VALUES (%s,%s,%s,%s,%s,%s,%s)""",
            (batch_id, step, started, round(seconds, 3), rows, status, error),
        )
    pg_conn.commit()


def _count(con, tables):
    return sum(con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in tables)


def _step(pg_conn, batch_id, name, tables, work):
    """Run `work(con)` in one DuckDB transaction and log how long it took and
    how many rows the target tables gained (or were rebuilt with)."""
    started = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    con = connect()
    try:
        before = _count(con, tables)
        con.execute("BEGIN")
        rows = work(con)
        con.execute("COMMIT")
        if rows is None:
            rows = _count(con, tables) - before
        seconds = time.perf_counter() - t0
        _log_step(pg_conn, batch_id, name, started, seconds, rows, "SUCCESS")
        print(f"[mart] {name:20s} rows={rows:,} {seconds:.2f}s")
        return rows
    except Exception as e:  # noqa: BLE001
        con.execute("ROLLBACK")
        _log_step(pg_conn, batch_id, name, started, time.perf_counter() - t0, 0, "FAILED", str(e)[:2000])
        raise
    finally:
        con.close()


# ----------------------------------------------------------------- steps
def pull_new_rows(pg_conn, batch_id):
    """Copy staging rows newer than the watermark into delta_* tables."""
    os.makedirs(TMP_DIR, exist_ok=True)

    def work(con):
        con.execute(_sql("01_schema.sql"))
        if not con.execute("SELECT count(*) FROM etl_run WHERE finished_at IS NULL").fetchone()[0]:
            con.execute("INSERT INTO etl_run (run_id, started_at) VALUES (?, now())", [batch_id])
        total = 0
        for table, delta in STAGING_TABLES.items():
            row = con.execute("SELECT loaded_until FROM etl_watermark WHERE source_table = ?", [table]).fetchone()
            since = row[0] if row and row[0] else datetime(1900, 1, 1, tzinfo=timezone.utc)
            with pg_conn.cursor() as cur:
                cur.execute(f"SELECT max(loaded_at) FROM {table}")
                until = cur.fetchone()[0] or since
                path = os.path.join(TMP_DIR, f"{delta}.csv")
                with open(path, "w", encoding="utf-8", newline="") as f:
                    query = cur.mogrify(f"SELECT * FROM {table} WHERE loaded_at > %s AND loaded_at <= %s",
                                        (since, until)).decode()
                    cur.copy_expert(f"COPY ({query}) TO STDOUT WITH (FORMAT csv, HEADER true)", f)
            con.execute(f"CREATE OR REPLACE TABLE {delta} AS "
                        f"SELECT * FROM read_csv('{path}', header = true, all_varchar = true)")
            n = con.execute(f"SELECT count(*) FROM {delta}").fetchone()[0]
            con.execute("""INSERT OR REPLACE INTO etl_watermark (source_table, loaded_until, pending_until, pending_rows)
                           VALUES (?, ?, ?, ?)""", [table, since, until, n])
            os.remove(path)
            print(f"[mart] {table:28s} {n:>9,} new rows since {since}")
            total += n
        return total

    return _step(pg_conn, batch_id, "pull_new_rows", [], work)


def has_new_rows():
    con = connect()
    try:
        return con.execute("SELECT coalesce(sum(pending_rows), 0) FROM etl_watermark").fetchone()[0] > 0
    finally:
        con.close()


def load_dimensions(pg_conn, batch_id):
    dims = ["DimMedicine", "DimLocation", "DimWarehouse", "DimStorageZone", "DimBatch", "DimPlant",
            "DimCarrier", "DimShipment", "DimShipmentFlags", "DimMfgProfile", "DimInventoryStatus"]

    def work(con):
        con.execute(_sql("02_staging_views.sql"))
        con.execute(_sql("03_dimensions.sql"))
        for _ in range(10):  # one capacity change per warehouse per pass
            changes = con.execute(_sql("03b_warehouse_scd2.sql")).fetchone()[0]
            if not changes:
                break
        con.execute(_sql("03c_storage_zone.sql"))

    return _step(pg_conn, batch_id, "load_dimensions", dims, work)


def load_facts(pg_conn, batch_id):
    facts = ["Fact_Inventory_Snapshot", "Fact_Manufacturing", "Fact_Shipment"]
    return _step(pg_conn, batch_id, "load_facts", facts, lambda con: con.execute(_sql("04_facts.sql", con)) and None)


def build_positions(pg_conn, batch_id):
    def work(con):
        con.execute(_sql("05_inventory_position.sql", con))
        return con.execute("""SELECT count(*) FROM Fact_Inventory_Position
                              WHERE SnapshotDate >= (SELECT coalesce(min(affected_from), DATE '9999-12-31')
                                                     FROM etl_run WHERE finished_at IS NULL)""").fetchone()[0]

    return _step(pg_conn, batch_id, "build_positions", [], work)


def build_aggregates(pg_conn, batch_id):
    def work(con):
        con.execute(_sql("06_aggregates.sql", con))
        con.execute(_sql("07_query_layer.sql", con))
        return con.execute("""SELECT count(*) FROM agg_warehouse_daily
                              WHERE SnapshotDate >= (SELECT coalesce(min(affected_from), DATE '9999-12-31')
                                                     FROM etl_run WHERE finished_at IS NULL)""").fetchone()[0]

    return _step(pg_conn, batch_id, "build_aggregates", [], work)


def affected_dates_last_load():
    """(from, to) snapshot dates touched by the most recent finished load."""
    con = connect()
    try:
        row = con.execute("""SELECT affected_from, affected_to FROM etl_run
                             WHERE finished_at IS NOT NULL ORDER BY finished_at DESC LIMIT 1""").fetchone()
        return row if row else (None, None)
    finally:
        con.close()


def commit_load(pg_conn, batch_id):
    def work(con):
        con.execute("UPDATE etl_watermark SET loaded_until = pending_until, pending_rows = 0")
        con.execute("UPDATE etl_run SET finished_at = now() WHERE finished_at IS NULL")
        return 0

    return _step(pg_conn, batch_id, "commit_load", [], work)
