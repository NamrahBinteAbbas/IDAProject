"""
DAG 4 - Cold chain BATCH pipeline (files 01-04, every 5 minutes)

  watch_incoming_folder     file watcher: waits for a new CSV in data/incoming
                            (the run is skipped quietly if nothing arrives).
                            It also starts a run when the last load stopped at
                            the quality gate, so those rows are tried again
  ingest.*                  validate + load each file into Postgres staging
                            (same loader and rules as Phase 2)
  record_staging_storage    row counts, MB and date coverage of staging
  transform.*               DuckDB, only the newly arrived rows:
                              pull_new_rows > load_dimensions > load_facts
                              > build_context: zone stock + truck cargo, then
                                every sensor reading whose medicines are now
                                known is judged again against their limits,
                                and the exposure, excursions and lot
                                traceability are rebuilt where that changed
  run_quality_checks        sensor + stock + shipment + traceability checks
  commit_load               moves the batch watermark
  benchmark_query_layer     times every dashboard query -> ops.query_log
  write_lake_partitions     monthly Parquet folders that changed
  publish_bi_exports        the full CSV files Power BI refreshes from
  record_mart_storage       row counts and sizes of the mart and the Parquet lake

Every loaded file is moved to data/processed (or data/failed if it broke).
"""
import glob
import os
import shutil
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup

from cc_lib import mart, publish, quality, query_layer, storage_metrics
from cc_lib.dag_utils import (DUCKDB_POOL, FAILED_DIR, INCOMING_DIR, PROCESSED_DIR, batch_id, conn,
                              load_unfinished, with_pg)
from cc_lib.ingest import SOURCES, load_file


def new_files_waiting():
    files = glob.glob(os.path.join(INCOMING_DIR, "*.csv"))
    if files:
        print(f"[file watcher] found {len(files)} new file(s): {[os.path.basename(f) for f in files]}")
        return True
    if load_unfinished("batch"):
        print("[file watcher] the last load stopped before commit_load - trying the same rows again")
        return True
    return False


def ingest_source(source_name, **context):
    prefix = SOURCES[source_name].file_prefix
    files = sorted(glob.glob(os.path.join(INCOMING_DIR, f"{prefix}*.csv")))
    if not files:
        print(f"[ingest] no new {source_name} files")
        return
    c = conn()
    failed = []
    try:
        for path in files:
            try:
                load_file(c, source_name, path, batch_id(context))
                shutil.move(path, os.path.join(PROCESSED_DIR, os.path.basename(path)))
            except Exception as e:  # noqa: BLE001
                print(f"[ingest] FAILED {os.path.basename(path)}: {e}")
                shutil.move(path, os.path.join(FAILED_DIR, os.path.basename(path)))
                failed.append(os.path.basename(path))
    finally:
        c.close()
    if failed:
        raise RuntimeError(f"{len(failed)} file(s) failed: {failed}")


def anything_new(**context):
    has_new = mart.has_new_rows("batch")
    print("[mart] new staging rows found" if has_new else "[mart] nothing new in staging - skipping the mart load")
    return has_new


default_args = {"retries": 1, "retry_delay": timedelta(minutes=1)}

with DAG(
    dag_id="cc_batch_pipeline",
    description="File watcher -> Postgres staging -> DuckDB cold chain mart (stock, shipments, re-validation)",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["cold-chain", "phase3", "ingestion", "transformation"],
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
        pull = PythonOperator(task_id="pull_new_rows", pool=DUCKDB_POOL,
                              python_callable=with_pg(lambda c, b: mart.pull_new_rows(c, b, "batch")))
        check_new = ShortCircuitOperator(task_id="anything_new", python_callable=anything_new, pool=DUCKDB_POOL)
        dims = PythonOperator(task_id="load_dimensions", pool=DUCKDB_POOL,
                              python_callable=with_pg(mart.load_dimensions))
        facts = PythonOperator(task_id="load_facts", pool=DUCKDB_POOL, python_callable=with_pg(mart.load_facts))
        context = PythonOperator(task_id="build_context_and_revalidate", pool=DUCKDB_POOL,
                                 python_callable=with_pg(mart.build_context))
        pull >> check_new >> dims >> facts >> context

    checks = PythonOperator(task_id="run_quality_checks", pool=DUCKDB_POOL,
                            python_callable=with_pg(lambda c, b: quality.run_checks(c, b, "batch")))
    commit = PythonOperator(task_id="commit_load", pool=DUCKDB_POOL,
                            python_callable=with_pg(lambda c, b: mart.commit_load(c, b, "batch")))
    queries = PythonOperator(task_id="benchmark_query_layer", pool=DUCKDB_POOL,
                             python_callable=with_pg(lambda c, b: query_layer.run_all(c, b)))
    lake = PythonOperator(task_id="write_lake_partitions", pool=DUCKDB_POOL,
                          python_callable=lambda **_: publish.write_lake())
    exports = PythonOperator(task_id="publish_bi_exports", pool=DUCKDB_POOL,
                             python_callable=with_pg(lambda c, b: publish.export_bi(c, force=True)))
    mart_storage = PythonOperator(task_id="record_mart_storage", pool=DUCKDB_POOL,
                                  python_callable=with_pg(storage_metrics.record_mart))

    watch >> ingest >> staging_storage >> transform >> checks >> commit
    commit >> [queries, lake] >> exports >> mart_storage
