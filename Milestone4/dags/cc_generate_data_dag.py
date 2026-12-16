"""
DAG 1 - Data Oversampling Layer (Phase 3, runs automatically)

Every 30 minutes this DAG checks whether the pipeline is ready for new data:

  refresh 0 (staging still empty)
      * the original files 01-04 go to data/incoming (batch pipeline)
      * the original sensor file 07 is split into one backfill file per month
        in data/stream/incoming (stream pipeline)
  refresh n (1 = Jan-Mar 2026, 2 = Apr-Jun 2026, ...)
      * the quarter's sensor readings go to data/stream/outbox, where the
        producer DAG sends them on minute by minute
      * the quarter's batch extracts (02, 03, 04) are made with the Phase 2
        generator and held in data/stream/outbox/batch_R<n>/ until all of the
        quarter's readings have been streamed (end-of-period extract)

It waits (skips) while anything from the previous refresh is still on its way,
and stops after the number of refreshes in the Airflow Variable
cc_auto_refreshes (default 2, the number the brief asks for).

Manual use: Trigger DAG w/ config and set refresh_no to 0-4 to force a
specific refresh. Leave it at -1 for the automatic "next refresh" logic.
"""
import glob
import os
import shutil
from datetime import datetime

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from cc_lib import generate_batch, generate_iot, stream
from cc_lib.dag_utils import (INCOMING_DIR, SOURCE_DIR, STREAM_INCOMING_DIR, STREAM_OUTBOX_DIR, hook)

ORIGINAL_FILES = {
    "master": generate_batch.MASTER_FILE,
    "manufacturing": generate_batch.MFG_FILE,
    "delivery": generate_batch.DELIVERY_FILE,
    "warehouse": generate_batch.WAREHOUSE_FILE,
}
AUTO = -1


def _log(stats):
    for s in stats:
        hook().run(
            """INSERT INTO ops.generation_log
               (refresh_no, source_name, period_start, period_end, rows_generated, file_name)
               VALUES (%s,%s,%s,%s,%s,%s)""",
            parameters=(s["refresh_no"], s["source_name"], s["period_start"],
                        s["period_end"], s["rows_generated"], s["file_name"]),
        )


def copy_original_files():
    """Refresh 0: send the original data through the pipelines once."""
    stamp = datetime.now().strftime("%Y%m%d%H%M%S")
    stats = []
    for source, f in ORIGINAL_FILES.items():
        name = f.replace(".csv", f"_R0_{stamp}.csv")
        tmp = os.path.join(INCOMING_DIR, name + ".tmp")
        shutil.copyfile(os.path.join(SOURCE_DIR, f), tmp)
        os.replace(tmp, os.path.join(INCOMING_DIR, name))
        with open(os.path.join(INCOMING_DIR, name), encoding="utf-8") as fh:
            rows = sum(1 for _ in fh) - 1
        stats.append({"refresh_no": 0, "source_name": source, "period_start": "2023-01-01",
                      "period_end": "2025-12-31", "rows_generated": rows, "file_name": name})
        print(f"[initial load] copied {f} -> {name} ({rows:,} rows)")
    stats += generate_iot.split_history(SOURCE_DIR, STREAM_INCOMING_DIR)
    return stats


def still_busy():
    """Anything from the previous refresh not yet loaded or not yet streamed?"""
    reasons = []
    if glob.glob(os.path.join(INCOMING_DIR, "*.csv")):
        reasons.append("batch files waiting in data/incoming")
    if glob.glob(os.path.join(STREAM_INCOMING_DIR, "*.csv")):
        reasons.append("micro-batches waiting in data/stream/incoming")
    if stream.pending_outbox(STREAM_OUTBOX_DIR):
        reasons.append("sensor readings still being streamed by the producer")
    if stream.held_batches(STREAM_OUTBOX_DIR):
        reasons.append("batch extracts held until the end of the streamed period")
    return reasons


def next_refresh_no():
    loaded = hook().get_first("SELECT count(*) FROM staging.stg_warehouse")[0]
    if loaded == 0:
        return 0
    last = hook().get_first("SELECT max(refresh_no) FROM ops.generation_log WHERE refresh_no > 0")[0]
    return (last or 0) + 1


def run_generator(**context):
    chosen = int(context["params"]["refresh_no"])
    if chosen == AUTO:
        busy = still_busy()
        if busy:
            raise AirflowSkipException("Previous refresh not finished: " + "; ".join(busy))
        chosen = next_refresh_no()
        limit = int(Variable.get("cc_auto_refreshes", default_var=2))
        if chosen > limit:
            raise AirflowSkipException(f"All {limit} automatic refreshes done - nothing to generate "
                                       f"(set the Variable cc_auto_refreshes to go further, max "
                                       f"{generate_batch.MAX_REFRESH})")
    print(f"[generator] running refresh {chosen}")
    if chosen == 0:
        _log(copy_original_files())
        return
    parts = generate_batch.build(chosen, SOURCE_DIR)
    held = os.path.join(STREAM_OUTBOX_DIR, f"batch_R{chosen}")
    _log(generate_batch.run(chosen, SOURCE_DIR, held, parts=parts))
    stats, events = generate_iot.run(chosen, SOURCE_DIR, STREAM_OUTBOX_DIR, batch_parts=parts)
    _log(stats)
    print(f"[generator] batch extracts held in {held} until the quarter has been streamed")


with DAG(
    dag_id="cc_generate_data",
    description="Oversampling layer: batch extracts + sensor readings for the next quarter",
    start_date=datetime(2026, 1, 1),
    schedule="*/30 * * * *",
    catchup=False,
    max_active_runs=1,
    params={"refresh_no": Param(AUTO, type="integer", minimum=-1, maximum=generate_batch.MAX_REFRESH,
                                description="-1 = automatic (next quarter), 0 = original data, "
                                            "1-4 = a specific quarter of 2026")},
    tags=["cold-chain", "phase3", "oversampling"],
) as dag:
    PythonOperator(task_id="generate_source_data", python_callable=run_generator)
