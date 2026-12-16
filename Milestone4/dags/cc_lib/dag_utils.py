"""Small helpers shared by the Phase 3 DAGs."""
import os

from airflow.providers.postgres.hooks.postgres import PostgresHook

DATA_DIR = os.environ.get("CC_DATA_DIR", "/opt/airflow/data")
SOURCE_DIR = f"{DATA_DIR}/source"
INCOMING_DIR = f"{DATA_DIR}/incoming"
PROCESSED_DIR = f"{DATA_DIR}/processed"
FAILED_DIR = f"{DATA_DIR}/failed"
STREAM_INCOMING_DIR = f"{DATA_DIR}/stream/incoming"
STREAM_OUTBOX_DIR = f"{DATA_DIR}/stream/outbox"
STREAM_PROCESSED_DIR = f"{DATA_DIR}/stream/processed"
STREAM_FAILED_DIR = f"{DATA_DIR}/stream/failed"

# every task that opens the DuckDB mart runs in this pool (1 slot)
DUCKDB_POOL = "cc_duckdb"


def hook():
    return PostgresHook(postgres_conn_id="pharma_db")


def conn():
    return hook().get_conn()


def batch_id(context):
    return context["run_id"][-40:]


def with_pg(func):
    """Run func(pg_conn, batch_id) with a fresh Postgres connection."""
    def task(**context):
        c = conn()
        try:
            return func(c, batch_id(context))
        finally:
            c.close()
    task.__name__ = getattr(func, "__name__", "task")
    return task


def load_unfinished(pipeline):
    """True if the last mart load of this pipeline pulled new rows but never
    reached commit_load (e.g. a quality check failed). The watcher then starts
    a run even without new files, so the same rows are tried again."""
    row = hook().get_first(
        """SELECT (SELECT max(started_at) FROM ops.transform_log
                   WHERE step_name = %s AND status = 'SUCCESS' AND rows_affected > 0),
                  (SELECT max(started_at) FROM ops.transform_log
                   WHERE step_name = %s AND status = 'SUCCESS')""",
        parameters=(f"pull_new_rows_{pipeline}", f"commit_load_{pipeline}"))
    last_pull, last_commit = row
    return last_pull is not None and (last_commit is None or last_pull > last_commit)
