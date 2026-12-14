"""
DAG 3 - Cold chain STREAM pipeline (micro-batch, every minute)

  watch_stream_folder      any micro-batch files in data/stream/incoming, or rows
                           left over from a run that failed its checks? (skip if not)
  ingest_micro_batches     validate + load every file into staging.stg_iot, one
                           row per file in ops.stream_batch_log: throughput,
                           latency (staging insert - emission), malformed and
                           duplicate readings
  transform.*              DuckDB, only the new readings:
                             pull_new_rows > load_sensor_readings (devices, sensor
                             status, inferred trucks, dynamic range check)
                             > build_exposure (reading durations, hourly thermal
                             exposure, excursions, lot traceability)
  run_quality_checks       reconciliation, keys, exposure = readings, excursions
                           (a failure stops here: dashboards keep the last good data)
  commit_load              moves the stream watermark
  raise_alerts             new / escalated Major and Critical excursions ->
                           ops.excursion_alerts + data/alerts/*.jsonl
  record_mart_latency      emission -> mart latency per micro-batch
  write_lake_partitions    monthly Parquet folders that changed
  publish_live_exports     small CSVs for the live dashboard page

Every task that opens the DuckDB mart uses the pool cc_duckdb (1 slot), so
this pipeline and the batch pipeline take turns on the mart file.
"""
import glob
import os
import shutil
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.utils.task_group import TaskGroup

from cc_lib import alerts, mart, publish, quality
from cc_lib.dag_utils import (DUCKDB_POOL, STREAM_FAILED_DIR, STREAM_INCOMING_DIR, STREAM_PROCESSED_DIR,
                              conn, load_unfinished, with_pg)
from cc_lib.ingest import load_stream_file

MAX_FILES_PER_RUN = 60


def files_waiting():
    files = sorted(glob.glob(os.path.join(STREAM_INCOMING_DIR, "*.csv")))
    if files:
        print(f"[stream watcher] {len(files)} micro-batch file(s) waiting")
        return True
    if load_unfinished("stream"):
        print("[stream watcher] the last load stopped before commit_load - trying the same rows again")
        return True
    return False


def ingest_micro_batches(**context):
    files = sorted(glob.glob(os.path.join(STREAM_INCOMING_DIR, "*.csv")))[:MAX_FILES_PER_RUN]
    c = conn()
    loaded, failed = [], []
    try:
        for path in files:
            name = os.path.basename(path)
            batch_id = name[:-4][-40:]
            try:
                load_stream_file(c, path, batch_id, is_backfill=name.startswith("iot_backfill"))
                shutil.move(path, os.path.join(STREAM_PROCESSED_DIR, name))
                loaded.append(batch_id)
            except Exception as e:  # noqa: BLE001
                print(f"[stream] FAILED {name}: {e}")
                shutil.move(path, os.path.join(STREAM_FAILED_DIR, name))
                failed.append(name)
    finally:
        c.close()
    if failed:
        raise RuntimeError(f"{len(failed)} micro-batch file(s) failed: {failed}")
    return loaded


def anything_new(**context):
    has_new = mart.has_new_rows("stream")
    print("[mart] new readings in staging" if has_new else "[mart] nothing new in staging - skipping")
    return has_new


def record_mart_latency(**context):
    batch_ids = context["ti"].xcom_pull(task_ids="ingest_micro_batches") or []
    rows = mart.batch_latency(batch_ids)
    c = conn()
    try:
        with c.cursor() as cur:
            for batch_id, loaded_at, avg_s, max_s in rows:
                cur.execute("SET TIME ZONE 'UTC'")
                cur.execute("""UPDATE ops.stream_batch_log SET mart_loaded_at = %s, mart_latency_avg_sec = %s
                               WHERE batch_id = %s""", (loaded_at, avg_s, batch_id))
                if avg_s is not None:
                    print(f"[latency] {batch_id}: emission -> mart avg {avg_s}s, max {max_s}s")
        c.commit()
    finally:
        c.close()


default_args = {"retries": 1, "retry_delay": timedelta(seconds=30)}

with DAG(
    dag_id="cc_stream_pipeline",
    description="Micro-batch sensor stream -> Postgres staging -> DuckDB cold chain mart -> alerts",
    start_date=datetime(2026, 1, 1),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["cold-chain", "phase3", "streaming", "transformation"],
) as dag:
    watch = ShortCircuitOperator(task_id="watch_stream_folder", python_callable=files_waiting)
    ingest = PythonOperator(task_id="ingest_micro_batches", python_callable=ingest_micro_batches)

    with TaskGroup("transform") as transform:
        pull = PythonOperator(task_id="pull_new_rows", pool=DUCKDB_POOL,
                              python_callable=with_pg(lambda c, b: mart.pull_new_rows(c, b, "stream")))
        check_new = ShortCircuitOperator(task_id="anything_new", python_callable=anything_new, pool=DUCKDB_POOL)
        load = PythonOperator(task_id="load_sensor_readings", pool=DUCKDB_POOL,
                              python_callable=with_pg(mart.load_sensor_readings))
        exposure = PythonOperator(task_id="build_exposure", pool=DUCKDB_POOL,
                                  python_callable=with_pg(mart.build_exposure))
        pull >> check_new >> load >> exposure

    checks = PythonOperator(task_id="run_quality_checks", pool=DUCKDB_POOL,
                            python_callable=with_pg(lambda c, b: quality.run_checks(c, b, "stream")))
    commit = PythonOperator(task_id="commit_load", pool=DUCKDB_POOL,
                            python_callable=with_pg(lambda c, b: mart.commit_load(c, b, "stream")))
    raise_alerts = PythonOperator(task_id="raise_alerts", pool=DUCKDB_POOL,
                                  python_callable=with_pg(lambda c, b: alerts.sync_alerts(c)))
    latency = PythonOperator(task_id="record_mart_latency", pool=DUCKDB_POOL, python_callable=record_mart_latency)
    lake = PythonOperator(task_id="write_lake_partitions", pool=DUCKDB_POOL,
                          python_callable=lambda **_: publish.write_lake())
    live = PythonOperator(task_id="publish_live_exports", pool=DUCKDB_POOL,
                          python_callable=with_pg(lambda c, b: publish.export_live(c)))

    watch >> ingest >> transform >> checks >> commit >> [raise_alerts, latency, lake]
    [raise_alerts, latency, lake] >> live
