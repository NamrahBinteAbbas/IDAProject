"""
Transformation & Dimensional Modelling layer - Phase 3

Moves rows from the Postgres staging area into the DuckDB cold chain mart.
Two pipelines write to the same mart:

  batch  (files 01-04, every 5 minutes)        stream (file 07, every minute)
  -----------------------------------------    -----------------------------------------
  pull_new_rows('batch')                       pull_new_rows('stream')
  load_dimensions   02, 03, 03b, 03c           load_sensor_readings  02b, 03d, 06, 06b
  load_facts        04                         build_exposure        07, 08, 09
  build_context     05, 06b (judge again),     commit_load('stream')
                    07, 08, 09
  commit_load('batch')

Each pipeline keeps its own watermark on staging.loaded_at, so the minute-by-
minute sensor stream never waits for a batch file and the other way round.
Each step runs one or more SQL files from sql/mart in ONE DuckDB transaction
and is timed into ops.transform_log. If a step fails the watermark does not
move and the next run picks up the same rows again; every step is safe to repeat.

DuckDB allows one writer at a time. All Airflow tasks that open the mart use
the pool "cc_duckdb" (1 slot), and connect() also waits and retries if the
file is busy, so the two pipelines take turns instead of failing.
"""
import os
import random
import time
from datetime import datetime, timezone

import duckdb

DATA_DIR = os.environ.get("CC_DATA_DIR", "/opt/airflow/data")
SQL_DIR = os.environ.get("CC_SQL_DIR", "/opt/airflow/sql/mart")
MART_FILE = os.path.join(DATA_DIR, "warehouse", "cold_chain_mart.duckdb")
TMP_DIR = os.path.join(DATA_DIR, "tmp")

# staging table -> delta table in DuckDB, per pipeline
STAGING_TABLES = {
    "batch": {
        "staging.stg_master": "delta_master",
        "staging.stg_manufacturing": "delta_manufacturing",
        "staging.stg_mfr_delivery": "delta_delivery",
        "staging.stg_warehouse": "delta_warehouse",
    },
    "stream": {
        "staging.stg_iot": "delta_iot",
    },
}

LIMIT_RECHECK = ("'Pending', 'Logger - awaiting stock data', 'Logger - awaiting delivery record'")


def connect(retries=120):
    """Open the mart. If the other pipeline is writing, wait and try again
    (up to about 4 minutes) instead of failing."""
    os.makedirs(os.path.dirname(MART_FILE), exist_ok=True)
    for attempt in range(retries):
        try:
            con = duckdb.connect(MART_FILE)
            con.execute("SET TimeZone = 'UTC'")
            return con
        except duckdb.IOException as e:
            if "lock" not in str(e).lower() or attempt == retries - 1:
                raise
            time.sleep(1 + random.random())


def _sql(name, con=None):
    text = open(os.path.join(SQL_DIR, name), encoding="utf-8").read()
    if con is not None:
        params = dict(con.execute("SELECT parameter, value FROM ref_cold_chain_policy").fetchall())
        for key, value in params.items():
            text = text.replace("{{" + key + "}}", f"{value:g}")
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
    how many rows the target tables gained (or the number `work` returns)."""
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
        print(f"[mart] {name:22s} rows={rows:,} {seconds:.2f}s")
        return rows
    except Exception as e:  # noqa: BLE001
        con.execute("ROLLBACK")
        _log_step(pg_conn, batch_id, name, started, time.perf_counter() - t0, 0, "FAILED", str(e)[:2000])
        raise
    finally:
        con.close()


def _ensure_schema():
    con = connect()
    try:
        con.execute(_sql("01_schema.sql"))
    finally:
        con.close()


# ----------------------------------------------------------- both pipelines
def pull_new_rows(pg_conn, batch_id, pipeline):
    """Copy staging rows newer than this pipeline's watermark into delta_* tables."""
    os.makedirs(TMP_DIR, exist_ok=True)
    _ensure_schema()

    def work(con):
        if not con.execute("SELECT count(*) FROM etl_run WHERE finished_at IS NULL AND pipeline = ?",
                           [pipeline]).fetchone()[0]:
            con.execute("INSERT INTO etl_run (run_id, pipeline, started_at) VALUES (?, ?, now()::TIMESTAMP)",
                        [batch_id, pipeline])
        total = 0
        for table, delta in STAGING_TABLES[pipeline].items():
            row = con.execute("SELECT loaded_until FROM etl_watermark WHERE source_table = ?", [table]).fetchone()
            since = row[0] if row and row[0] else datetime(1900, 1, 1, tzinfo=timezone.utc)
            with pg_conn.cursor() as cur:
                cur.execute("SET TIME ZONE 'UTC'")
                cur.execute(f"SELECT max(loaded_at) FROM {table}")
                until = cur.fetchone()[0] or since
                path = os.path.join(TMP_DIR, f"{delta}_{os.getpid()}.csv")
                with open(path, "w", encoding="utf-8", newline="") as f:
                    query = cur.mogrify(f"SELECT * FROM {table} WHERE loaded_at > %s AND loaded_at <= %s",
                                        (since, until)).decode()
                    cur.copy_expert(f"COPY ({query}) TO STDOUT WITH (FORMAT csv, HEADER true)", f)
            pg_conn.commit()
            con.execute(f"CREATE OR REPLACE TABLE {delta} AS "
                        f"SELECT * FROM read_csv('{path}', header = true, all_varchar = true)")
            n = con.execute(f"SELECT count(*) FROM {delta}").fetchone()[0]
            con.execute("""INSERT OR REPLACE INTO etl_watermark
                           (source_table, pipeline, loaded_until, pending_until, pending_rows)
                           VALUES (?, ?, ?, ?, ?)""", [table, pipeline, since, until, n])
            os.remove(path)
            print(f"[mart] {table:28s} {n:>9,} new rows since {since}")
            total += n
        return total

    return _step(pg_conn, batch_id, f"pull_new_rows_{pipeline}", [], work)


def has_new_rows(pipeline):
    con = connect()
    try:
        return con.execute("SELECT coalesce(sum(pending_rows), 0) FROM etl_watermark WHERE pipeline = ?",
                           [pipeline]).fetchone()[0] > 0
    finally:
        con.close()


def commit_load(pg_conn, batch_id, pipeline):
    def work(con):
        con.execute("UPDATE etl_watermark SET loaded_until = pending_until, pending_rows = 0 WHERE pipeline = ?",
                    [pipeline])
        con.execute("UPDATE etl_run SET finished_at = now()::TIMESTAMP WHERE finished_at IS NULL AND pipeline = ?",
                    [pipeline])
        return 0

    return _step(pg_conn, batch_id, f"commit_load_{pipeline}", [], work)


def _exposure_and_marts(con):
    """07 exposure + excursions for the queued devices, 08 traceability, 09 views."""
    devices = con.execute(_sql("07_exposure.sql", con)).fetchone()[0]
    con.execute(_sql("08_traceability.sql", con))
    con.execute(_sql("09_query_layer.sql", con))
    return devices


# ------------------------------------------------------------ batch pipeline
def load_dimensions(pg_conn, batch_id):
    dims = ["DimMedicine", "DimLocation", "DimWarehouse", "DimStorageZone", "DimBatch", "DimPlant",
            "DimCarrier", "DimShipment", "DimShipmentFlags", "DimInventoryStatus"]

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
    facts = ["Fact_Inventory_Snapshot", "Fact_Shipment"]
    return _step(pg_conn, batch_id, "load_facts", facts,
                 lambda con: con.execute(_sql("04_facts.sql", con)) and None)


def build_context(pg_conn, batch_id):
    """Zone stock and truck cargo (05), then judge again every sensor reading
    whose context this load changed (06b) and rebuild what depends on it."""

    def work(con):
        con.execute(_sql("05_cold_chain_context.sql", con))
        master_changed = con.execute("SELECT count(*) FROM delta_master").fetchone()[0] > 0
        if master_changed:
            # new medicine limits: every reading is judged again
            scope = "SELECT SensorReadingKey FROM Fact_Sensor_Reading"
        else:
            scope = f"""
                SELECT SensorReadingKey FROM Fact_Sensor_Reading WHERE LimitSource IN ({LIMIT_RECHECK})
                UNION
                SELECT f.SensorReadingKey FROM Fact_Sensor_Reading f,
                       (SELECT min(affected_from) AS a, max(affected_to) AS b
                        FROM etl_run WHERE finished_at IS NULL AND pipeline = 'batch') r
                WHERE f.StorageZoneKey <> -1 AND CAST(f.EventTimestampUTC AS DATE) BETWEEN r.a AND r.b
                UNION
                SELECT f.SensorReadingKey FROM Fact_Sensor_Reading f
                JOIN DimShipment s ON s.ShipmentKey = f.ShipmentKey
                WHERE s.ShipmentID IN (SELECT trim(ShipmentID) FROM delta_delivery)"""
        con.execute(f"CREATE OR REPLACE TEMP TABLE tmp_limit_scope AS {scope}")
        judged = con.execute("SELECT count(*) FROM tmp_limit_scope").fetchone()[0]
        con.execute(_sql("06b_apply_limits.sql", con))
        changed = con.execute("SELECT count(*) FROM etl_sensor_affected").fetchone()[0]
        print(f"[mart] readings judged again: {judged:,} (devices with changes: {changed:,})")
        _exposure_and_marts(con)
        return judged

    return _step(pg_conn, batch_id, "build_context", [], work)


# ----------------------------------------------------------- stream pipeline
def load_sensor_readings(pg_conn, batch_id):
    tables = ["Fact_Sensor_Reading"]

    def work(con):
        con.execute(_sql("02b_iot_staging_view.sql"))
        con.execute(_sql("03d_sensor_dimensions.sql"))
        con.execute(_sql("06_sensor_readings.sql", con))
        con.execute(_sql("06b_apply_limits.sql", con))

    return _step(pg_conn, batch_id, "load_sensor_readings", tables, work)


def build_exposure(pg_conn, batch_id):
    return _step(pg_conn, batch_id, "build_exposure", [], _exposure_and_marts)


# ------------------------------------------------------------------ helpers
def batch_latency(batch_ids):
    """Per stream batch: when its readings reached the mart and the average
    latency from emission at the gateway to the mart."""
    if not batch_ids:
        return []
    con = connect()
    try:
        marks = ",".join("?" for _ in batch_ids)
        return con.execute(f"""
            SELECT LoadBatchID, max(MartLoadedAtUTC),
                   round(avg(date_diff('millisecond', EmittedAtUTC, MartLoadedAtUTC)) / 1000.0, 3),
                   round(max(date_diff('millisecond', EmittedAtUTC, MartLoadedAtUTC)) / 1000.0, 3)
            FROM Fact_Sensor_Reading WHERE LoadBatchID IN ({marks})
            GROUP BY LoadBatchID""", batch_ids).fetchall()
    finally:
        con.close()
