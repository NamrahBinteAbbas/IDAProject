"""
Runs the dashboard queries of the query layer against the DuckDB mart and
prints how long each one takes. Same queries as the benchmark_query_layer task
in Airflow, but without writing to ops.query_log.

Run from the project folder (needs Python with duckdb installed):
    python scripts/run_queries.py
or inside Docker:
    docker exec -w /opt/airflow/dags ida-coldchain-pipeline-airflow-scheduler-1 python -c "from cc_lib import query_layer; query_layer.run_all()"

Add --show to also print the first rows of every query.
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.dirname(HERE)
os.environ.setdefault("CC_DATA_DIR", os.path.join(PROJECT, "data"))
os.environ.setdefault("CC_SQL_DIR", os.path.join(PROJECT, "sql", "mart"))
sys.path.insert(0, os.path.join(PROJECT, "dags"))

from cc_lib import mart, query_layer  # noqa: E402

if not os.path.exists(mart.MART_FILE):
    sys.exit(f"No mart found at {mart.MART_FILE}. Run the cc_stream_pipeline / cc_batch_pipeline DAGs first.")

results = query_layer.run_all()
total = sum(r[4] for r in results)
print(f"\n{len(results)} queries, total {total:.1f} ms, slowest {max(r[4] for r in results):.1f} ms")

if "--show" in sys.argv:
    con = mart.connect()
    try:
        for qid, dashboard, widget, sql in query_layer.QUERIES:
            print(f"\n== {qid}  {dashboard} / {widget}")
            print(con.sql(sql).limit(10))  # duckdb relation API prints a table
    finally:
        con.close()
