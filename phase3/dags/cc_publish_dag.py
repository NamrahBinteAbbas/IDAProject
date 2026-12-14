"""
DAG 5 - Publish & monitor (every 10 minutes)

The stream pipeline only writes the small "live" files every minute. This DAG
keeps the full Power BI files, the query timings and the storage numbers up to
date while the stream is running:

  publish_bi_exports      full CSV exports, only if the mart changed since the
                          last export (otherwise it does nothing)
  benchmark_query_layer   times every dashboard query -> ops.query_log
  record_storage          row counts, MB and date coverage of staging, mart and lake
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

from cc_lib import mart, publish, query_layer, storage_metrics
from cc_lib.dag_utils import DUCKDB_POOL, with_pg


def mart_exists():
    import os
    return os.path.exists(mart.MART_FILE)


def export_if_changed(pg_conn, batch_id):
    return publish.export_bi(pg_conn) is not None


def storage(pg_conn, batch_id):
    storage_metrics.record_staging(pg_conn, batch_id)
    storage_metrics.record_mart(pg_conn, batch_id)


with DAG(
    dag_id="cc_publish_and_monitor",
    description="Full BI exports (when the mart changed), query timings, storage metrics",
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["cold-chain", "phase3", "monitoring"],
) as dag:
    ready = ShortCircuitOperator(task_id="mart_exists", python_callable=mart_exists)
    exports = ShortCircuitOperator(task_id="publish_bi_exports", pool=DUCKDB_POOL,
                                   python_callable=with_pg(export_if_changed))
    queries = PythonOperator(task_id="benchmark_query_layer", pool=DUCKDB_POOL,
                             python_callable=with_pg(lambda c, b: query_layer.run_all(c, b)))
    store = PythonOperator(task_id="record_storage", pool=DUCKDB_POOL, python_callable=with_pg(storage))
    ready >> exports >> [queries, store]
