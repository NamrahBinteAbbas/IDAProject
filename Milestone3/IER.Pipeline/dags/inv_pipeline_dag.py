"""
DAG 2 - Inventory, Expiry & Replenishment pipeline (Phase 2)

Runs every 5 minutes. One run takes new files all the way to the dashboards:

  watch_incoming_folder     file watcher: waits for a new CSV in data/incoming
                            (the run is skipped quietly if nothing arrives)
  ingest.*                  validate + load each file into Postgres staging
                            master first, then manufacturing and delivery in
                            parallel, then the daily warehouse snapshots
  record_staging_storage    row counts, MB and date coverage of staging
  transform.*               DuckDB star schema, only the newly arrived rows:
                              pull_new_rows > load_dimensions > load_facts
                              > build_inventory_positions > build_summary_tables
  run_quality_checks        reconciliation, orphan keys, stock balance, SCD checks
                            (a failure stops here: dashboards keep the last good data)
  commit_load               moves the watermark: these rows count as loaded
  benchmark_query_layer     times every dashboard query -> ops.query_log
  write_snapshot_partitions lot snapshot fact as Parquet, one folder per SnapshotDate month
  publish_bi_exports        CSV files Power BI refreshes from
  record_mart_storage       row counts and sizes of the mart and the Parquet lake

Every loaded file is moved to data/processed (or data/failed if it broke).
"""
import glob
import os
import shutil
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup

from inv_lib import mart, publish, quality, query_layer, storage_metrics
from inv_lib.ingest import SOURCES, load_file

DATA_DIR = os.environ.get("INV_DATA_DIR", "/opt/airflow/data")
INCOMING_DIR = f"{DATA_DIR}/incoming"
PROCESSED_DIR = f"{DATA_DIR}/processed"
FAILED_DIR = f"{DATA_DIR}/failed"


def _conn():
    return PostgresHook(postgres_conn_id="pharma_db").get_conn()


def _batch_id(context):
    return context["run_id"][-40:]


def with_pg(func):
    """Run func(pg_conn, batch_id) with a fresh Postgres connection."""
    def task(**context):
        conn = _conn()
        try:
            return func(conn, _batch_id(context))
        finally:
            conn.close()
    task.__name__ = func.__name__
    return task


# ------------------------------------------------------------- ingestion
def new_files_waiting():
    files = glob.glob(os.path.join(INCOMING_DIR, "*.csv"))
    if files:
        print(f"[file watcher] found {len(files)} new file(s): {[os.path.basename(f) for f in files]}")
    return bool(files)


def ingest_source(source_name, **context):
    prefix = SOURCES[source_name].file_prefix
    files = sorted(glob.glob(os.path.join(INCOMING_DIR, f"{prefix}*.csv")))
    if not files:
        print(f"[ingest] no new {source_name} files")
        return
    conn = _conn()
    failed = []
    try:
        for path in files:
            try:
                load_file(conn, source_name, path, _batch_id(context))
                shutil.move(path, os.path.join(PROCESSED_DIR, os.path.basename(path)))
            except Exception as e:  # noqa: BLE001
                print(f"[ingest] FAILED {os.path.basename(path)}: {e}")
                shutil.move(path, os.path.join(FAILED_DIR, os.path.basename(path)))
                failed.append(os.path.basename(path))
    finally:
        conn.close()
    if failed:
        raise RuntimeError(f"{len(failed)} file(s) failed: {failed}")


# ------------------------------------------------------------ mart steps
def anything_new(**context):
    has_new = mart.has_new_rows()
    print("[mart] new staging rows found" if has_new else "[mart] nothing new in staging - skipping the mart load")
    return has_new


def write_partitions(**context):
    date_from, date_to = mart.affected_dates_last_load()
    publish.write_lake_partitions(date_from, date_to)


default_args = {"retries": 1, "retry_delay": timedelta(minutes=1)}

with DAG(
    dag_id="inv_pipeline",
    description="File watcher -> Postgres staging -> DuckDB inventory mart -> BI exports",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["inventory", "phase2", "ingestion", "transformation"],
) as dag:
    watch = PythonSensor(
        task_id="watch_incoming_folder",
        python_callable=new_files_waiting,
        poke_interval=30,
        timeout=4 * 60,
        mode="reschedule",
        soft_fail=True,
    )

    with TaskGroup("ingest") as ingest:
        master = PythonOperator(task_id="ingest_master", python_callable=ingest_source,
                                op_kwargs={"source_name": "master"})
        manufacturing = PythonOperator(task_id="ingest_manufacturing", python_callable=ingest_source,
                                       op_kwargs={"source_name": "manufacturing"})
        delivery = PythonOperator(task_id="ingest_delivery", python_callable=ingest_source,
                                  op_kwargs={"source_name": "delivery"})
        warehouse = PythonOperator(task_id="ingest_warehouse_snapshots", python_callable=ingest_source,
                                   op_kwargs={"source_name": "warehouse"})
        master >> [manufacturing, delivery] >> warehouse

    staging_storage = PythonOperator(task_id="record_staging_storage",
                                     python_callable=with_pg(storage_metrics.record_staging))

    with TaskGroup("transform") as transform:
        pull = PythonOperator(task_id="pull_new_rows", python_callable=with_pg(mart.pull_new_rows))
        check_new = ShortCircuitOperator(task_id="anything_new", python_callable=anything_new)
        dims = PythonOperator(task_id="load_dimensions", python_callable=with_pg(mart.load_dimensions))
        facts = PythonOperator(task_id="load_facts", python_callable=with_pg(mart.load_facts))
        positions = PythonOperator(task_id="build_inventory_positions",
                                   python_callable=with_pg(mart.build_positions))
        aggregates = PythonOperator(task_id="build_summary_tables",
                                    python_callable=with_pg(mart.build_aggregates))
        pull >> check_new >> dims >> facts >> positions >> aggregates

    checks = PythonOperator(task_id="run_quality_checks", python_callable=with_pg(quality.run_checks))
    commit = PythonOperator(task_id="commit_load", python_callable=with_pg(mart.commit_load))
    queries = PythonOperator(task_id="benchmark_query_layer",
                             python_callable=with_pg(lambda conn, batch: query_layer.run_all(conn, batch)))
    partitions = PythonOperator(task_id="write_snapshot_partitions", python_callable=write_partitions)
    exports = PythonOperator(task_id="publish_bi_exports",
                             python_callable=with_pg(lambda conn, batch: publish.export_bi(conn)))
    mart_storage = PythonOperator(task_id="record_mart_storage",
                                  python_callable=with_pg(storage_metrics.record_mart))

    watch >> ingest >> staging_storage >> transform >> checks >> commit
    commit >> [queries, partitions] >> exports >> mart_storage
