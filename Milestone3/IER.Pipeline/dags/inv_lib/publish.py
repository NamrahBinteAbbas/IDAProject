"""
Publishes the mart after a successful load:

  * data/bi_exports/*.csv        one file per BI view + the pipeline monitoring
                                 tables. Power BI reads these (Get data > Text/CSV,
                                 then Refresh after every pipeline run).
  * data/lake/fact_inventory_snapshot/snapshot_month=YYYY-MM/
                                 the lot snapshot fact as Parquet, partitioned by
                                 month of SnapshotDate (as in our Fact.Table design).
                                 Only the months touched by this load are rewritten.
"""
import json
import os
import shutil
from datetime import datetime, timezone

from inv_lib import mart

EXPORT_DIR = os.path.join(mart.DATA_DIR, "bi_exports")
LAKE_DIR = os.path.join(mart.DATA_DIR, "lake", "fact_inventory_snapshot")

BI_VIEWS = {
    "vw_bi_stock_position_latest": "bi_stock_position_latest.csv",
    "vw_bi_stock_status_daily": "bi_stock_status_daily.csv",
    "vw_bi_expiry_risk_lots": "bi_expiry_risk_lots.csv",
    "vw_bi_expiry_risk_monthly": "bi_expiry_risk_monthly.csv",
    "vw_bi_fefo_compliance_monthly": "bi_fefo_compliance_monthly.csv",
    "vw_bi_replenishment_monthly": "bi_replenishment_monthly.csv",
    "vw_bi_refresh_info": "bi_refresh_info.csv",
}

OPS_TABLES = {
    "ops.batch_load_log": "de_batch_load_log.csv",
    "ops.storage_metrics": "de_storage_metrics.csv",
    "ops.query_log": "de_query_log.csv",
    "ops.transform_log": "de_transform_log.csv",
    "ops.dq_results": "de_dq_results.csv",
    "ops.generation_log": "de_generation_log.csv",
}


def export_bi(pg_conn=None):
    os.makedirs(EXPORT_DIR, exist_ok=True)
    summary = {"exported_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "files": {}}
    con = mart.connect()
    try:
        for view, file_name in BI_VIEWS.items():
            path = os.path.join(EXPORT_DIR, file_name)
            tmp = path + ".tmp"
            con.execute(f"COPY (SELECT * FROM {view}) TO '{tmp}' (HEADER, DELIMITER ',')")
            os.replace(tmp, path)   # Power BI never sees a half-written file
            rows = con.execute(f"SELECT count(*) FROM {view}").fetchone()[0]
            summary["files"][file_name] = rows
            print(f"[export] {view:32s} {rows:>8,} rows -> {file_name}")
        info = con.execute("SELECT * FROM vw_bi_refresh_info").fetchdf().iloc[0].to_dict()
        summary["mart"] = {k: str(v) for k, v in info.items()}
    finally:
        con.close()

    if pg_conn is not None:
        reject_sql = ("SELECT source_name, reason, count(*) AS rows_rejected, max(rejected_at) AS last_seen "
                      "FROM ops.rejected_rows GROUP BY 1, 2 ORDER BY 1, 3 DESC")
        for table, file_name in list(OPS_TABLES.items()) + [(reject_sql, "de_rejected_rows_summary.csv")]:
            query = f"SELECT * FROM {table}" if table.startswith("ops.") else table
            path = os.path.join(EXPORT_DIR, file_name)
            with pg_conn.cursor() as cur, open(path + ".tmp", "w", encoding="utf-8", newline="") as f:
                cur.copy_expert(f"COPY ({query}) TO STDOUT WITH (FORMAT csv, HEADER true)", f)
            os.replace(path + ".tmp", path)
            summary["files"][file_name] = "ops"

    with open(os.path.join(EXPORT_DIR, "refresh_summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    return summary


def write_lake_partitions(date_from, date_to):
    """Rewrite the monthly Parquet partitions that contain snapshot dates in
    [date_from, date_to]. A partition always holds the whole month, so a month
    that was only partly loaded before is rewritten complete."""
    if date_from is None:
        print("[lake] no new snapshot dates")
        return 0
    os.makedirs(LAKE_DIR, exist_ok=True)
    con = mart.connect()
    try:
        months = [r[0] for r in con.execute(
            """SELECT DISTINCT strftime(SnapshotDate, '%Y-%m') FROM Fact_Inventory_Snapshot
               WHERE SnapshotDate BETWEEN ? AND ? ORDER BY 1""", [date_from, date_to]).fetchall()]
        for m in months:
            shutil.rmtree(os.path.join(LAKE_DIR, f"snapshot_month={m}"), ignore_errors=True)
        con.execute(f"""
            COPY (SELECT *, strftime(SnapshotDate, '%Y-%m') AS snapshot_month FROM Fact_Inventory_Snapshot
                  WHERE SnapshotDate >= date_trunc('month', DATE '{date_from}')
                    AND SnapshotDate <= DATE '{date_to}'
                  ORDER BY SnapshotDate)
            TO '{LAKE_DIR}' (FORMAT PARQUET, PARTITION_BY (snapshot_month), OVERWRITE_OR_IGNORE true)""")
    finally:
        con.close()
    print(f"[lake] rewrote {len(months)} monthly partition(s): {months[0]} -> {months[-1]}")
    return len(months)
