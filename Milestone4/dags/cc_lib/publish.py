"""
Publishes the mart after a successful load.

  data/bi_exports/live/*.csv   small "live" files, rewritten by the stream
                               pipeline every minute (device status, last 48 h
                               heatmap, open alerts, stream metrics)
  data/bi_exports/*.csv        the full BI views and the pipeline monitoring
                               tables, rewritten after every batch load and by
                               the publish DAG (only when the mart has changed).
                               The full zone x hour heatmap (630k+ rows) is a
                               Parquet file; its CSV holds the last 90 days.
  data/lake/<table>/event_month=YYYY-MM/
                               Fact_Sensor_Reading and Fact_Thermal_Exposure_Hourly
                               as Parquet, one folder per month of the event
                               (the partitioning in our Fact.Table design).
                               Only the months touched by a load are rewritten.

Power BI reads the CSV files (Get data > Text/CSV, then Refresh). Every file
is written to a temporary name first and then renamed, so Power BI never sees
a half-written file.
"""
import json
import os
import shutil
from datetime import datetime, timezone

from cc_lib import mart

EXPORT_DIR = os.path.join(mart.DATA_DIR, "bi_exports")
LIVE_DIR = os.path.join(EXPORT_DIR, "live")
LAKE_DIR = os.path.join(mart.DATA_DIR, "lake")

LAKE_TABLES = {
    "fact_sensor_reading": ("Fact_Sensor_Reading", "EventTimestampUTC"),
    "fact_thermal_exposure_hourly": ("Fact_Thermal_Exposure_Hourly", "HourStartUTC"),
}

BI_VIEWS = {
    "vw_bi_zone_heatmap_recent": "bi_zone_heatmap_hourly_last90d.csv",
    "vw_bi_zone_heatmap_daily": "bi_zone_heatmap_daily.csv",
    "vw_bi_transit_heatmap_hourly": "bi_transit_heatmap_hourly.csv",
    "vw_bi_excursion_events": "bi_excursion_events.csv",
    "vw_bi_shipment_cold_chain": "bi_shipment_cold_chain.csv",
    "vw_bi_carrier_otif_monthly": "bi_carrier_otif_monthly.csv",
    "vw_bi_lane_performance": "bi_lane_performance.csv",
    "vw_bi_lot_traceability": "bi_lot_traceability.csv",
    "vw_bi_live_device_status": "bi_device_status.csv",
    "vw_bi_refresh_info": "bi_refresh_info.csv",
}

# big views: full history as Parquet (Power BI: Get data > Parquet)
PARQUET_VIEWS = {
    "vw_bi_zone_heatmap_hourly": "bi_zone_heatmap_hourly_full.parquet",
}

LIVE_VIEWS = {
    "vw_bi_live_device_status": "live_device_status.csv",
    "vw_bi_live_heatmap": "live_heatmap.csv",
    "vw_bi_refresh_info": "live_refresh_info.csv",
}

OPS_TABLES = {
    "ops.batch_load_log": "de_batch_load_log.csv",
    "ops.stream_batch_log": "de_stream_batch_log.csv",
    "ops.excursion_alerts": "de_excursion_alerts.csv",
    "ops.storage_metrics": "de_storage_metrics.csv",
    "ops.query_log": "de_query_log.csv",
    "ops.transform_log": "de_transform_log.csv",
    "ops.dq_results": "de_dq_results.csv",
    "ops.generation_log": "de_generation_log.csv",
}

# streaming KPIs per minute: throughput, latency, malformed (the DE dashboard)
STREAM_METRICS_SQL = """
    SELECT date_trunc('minute', started_at) AS minute,
           count(*) AS micro_batches,
           sum(rows_received) AS rows_received,
           sum(rows_loaded) AS rows_loaded,
           sum(rows_malformed) AS rows_malformed,
           sum(rows_duplicate) AS rows_duplicate,
           sum(rows_late) AS rows_late_arrival,
           round(100.0 * sum(rows_malformed) / nullif(sum(rows_received), 0), 3) AS malformed_pct,
           round(sum(rows_loaded) / nullif(sum(duration_sec), 0), 1) AS throughput_eps,
           round(sum(latency_avg_sec * rows_loaded) / nullif(sum(rows_loaded), 0), 3) AS staging_latency_avg_sec,
           max(latency_max_sec) AS staging_latency_max_sec,
           round(sum(mart_latency_avg_sec * rows_loaded) / nullif(sum(rows_loaded), 0), 3) AS mart_latency_avg_sec,
           bool_or(is_backfill) AS includes_backfill,
           sum(CASE WHEN status <> 'SUCCESS' THEN 1 ELSE 0 END) AS failed_batches
    FROM ops.stream_batch_log
    GROUP BY 1 ORDER BY 1"""


def _copy_view(con, view, path):
    tmp = path + ".tmp"
    con.execute(f"COPY (SELECT * FROM {view}) TO '{tmp}' (HEADER, DELIMITER ',')")
    os.replace(tmp, path)
    return con.execute(f"SELECT count(*) FROM {view}").fetchone()[0]


def _copy_pg(pg_conn, query, path):
    with pg_conn.cursor() as cur, open(path + ".tmp", "w", encoding="utf-8", newline="") as f:
        cur.execute("SET TIME ZONE 'UTC'")
        cur.copy_expert(f"COPY ({query}) TO STDOUT WITH (FORMAT csv, HEADER true)", f)
    os.replace(path + ".tmp", path)


def _fingerprint(con):
    return str(con.execute("""SELECT (SELECT count(*) FROM Fact_Sensor_Reading), (SELECT max(MartLoadedAtUTC) FROM Fact_Sensor_Reading),
                                     (SELECT count(*) FROM Fact_Excursion_Event), (SELECT count(*) FROM Fact_Shipment),
                                     (SELECT count(*) FROM Fact_Inventory_Snapshot),
                                     (SELECT sum(DurationMinutes) FROM Fact_Excursion_Event)""").fetchone())


def export_live(pg_conn=None):
    os.makedirs(LIVE_DIR, exist_ok=True)
    con = mart.connect()
    try:
        con.execute(mart._sql("09_query_layer.sql", con))
        files = {f: _copy_view(con, v, os.path.join(LIVE_DIR, f)) for v, f in LIVE_VIEWS.items()}
    finally:
        con.close()
    if pg_conn is not None:
        _copy_pg(pg_conn, "SELECT * FROM ops.excursion_alerts WHERE status IN ('Active', 'Ended - review') "
                          "ORDER BY raised_at DESC", os.path.join(LIVE_DIR, "live_open_alerts.csv"))
        _copy_pg(pg_conn, STREAM_METRICS_SQL, os.path.join(LIVE_DIR, "live_stream_metrics.csv"))
    print("[export] live: " + ", ".join(f"{k} ({v:,})" for k, v in files.items()))
    return files


def export_bi(pg_conn=None, force=False):
    """Full exports. Skipped when nothing in the mart changed since the last one."""
    os.makedirs(EXPORT_DIR, exist_ok=True)
    marker = os.path.join(EXPORT_DIR, "refresh_summary.json")
    summary = {"exported_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "files": {}}
    con = mart.connect()
    try:
        fp = _fingerprint(con)
        if not force and os.path.exists(marker):
            with open(marker, encoding="utf-8") as f:
                if json.load(f).get("fingerprint") == fp:
                    print("[export] mart unchanged since the last export, nothing to do")
                    return None
        con.execute(mart._sql("09_query_layer.sql", con))
        for view, file_name in BI_VIEWS.items():
            rows = _copy_view(con, view, os.path.join(EXPORT_DIR, file_name))
            summary["files"][file_name] = rows
            print(f"[export] {view:32s} {rows:>9,} rows -> {file_name}")
        for view, file_name in PARQUET_VIEWS.items():
            path = os.path.join(EXPORT_DIR, file_name)
            con.execute(f"COPY (SELECT * FROM {view}) TO '{path}.tmp' (FORMAT PARQUET)")
            os.replace(path + ".tmp", path)
            rows = con.execute(f"SELECT count(*) FROM {view}").fetchone()[0]
            summary["files"][file_name] = rows
            print(f"[export] {view:32s} {rows:>9,} rows -> {file_name}")
        info = con.execute("SELECT * FROM vw_bi_refresh_info").fetchdf().iloc[0].to_dict()
        summary["mart"] = {k: str(v) for k, v in info.items()}
        summary["fingerprint"] = fp
    finally:
        con.close()

    if pg_conn is not None:
        reject_sql = ("SELECT source_name, reason, count(*) AS rows_rejected, max(rejected_at) AS last_seen "
                      "FROM ops.rejected_rows GROUP BY 1, 2 ORDER BY 1, 3 DESC")
        extra = [(reject_sql, "de_rejected_rows_summary.csv"), (STREAM_METRICS_SQL, "de_stream_metrics.csv")]
        for table, file_name in [(f"SELECT * FROM {t}", f) for t, f in OPS_TABLES.items()] + extra:
            _copy_pg(pg_conn, table, os.path.join(EXPORT_DIR, file_name))
            summary["files"][file_name] = "ops"

    with open(marker + ".tmp", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    os.replace(marker + ".tmp", marker)
    return summary


def write_lake():
    """Rewrite the monthly Parquet partitions listed in etl_lake_dirty. A
    partition always holds the whole month."""
    con = mart.connect()
    try:
        months = [r[0] for r in con.execute("SELECT DISTINCT YearMonth FROM etl_lake_dirty ORDER BY 1").fetchall()]
        if not months:
            print("[lake] nothing new")
            return 0
        for folder, (table, ts_col) in LAKE_TABLES.items():
            base = os.path.join(LAKE_DIR, folder)
            os.makedirs(base, exist_ok=True)
            for m in months:
                shutil.rmtree(os.path.join(base, f"event_month={m}"), ignore_errors=True)
            month_list = ", ".join(f"'{m}'" for m in months)
            con.execute(f"""
                COPY (SELECT *, strftime({ts_col}, '%Y-%m') AS event_month FROM {table}
                      WHERE strftime({ts_col}, '%Y-%m') IN ({month_list})
                      ORDER BY {ts_col})
                TO '{base}' (FORMAT PARQUET, PARTITION_BY (event_month), OVERWRITE_OR_IGNORE true)""")
        con.execute("DELETE FROM etl_lake_dirty")
    finally:
        con.close()
    print(f"[lake] rewrote {len(months)} month(s) x {len(LAKE_TABLES)} tables: {months[0]} -> {months[-1]}")
    return len(months)
