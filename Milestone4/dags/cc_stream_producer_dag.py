"""
DAG 2 - IoT stream producer (stands in for the MQTT gateway)

Every minute it sends the next slice of the generated sensor readings (by the
time they reached the gateway) as one micro-batch file into
data/stream/incoming, stamped with EmittedAtUTC. See cc_lib/stream.py.

  Variable cc_stream_sim_hours_per_tick   hours of sensor time per minute (default 72)
  Trigger w/ config {"ticks": 10}         send 10 slices now (fast-forward)

When a quarter has been fully sent, its batch extracts are released to
data/incoming for the batch pipeline.
"""
from datetime import datetime

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from cc_lib import stream
from cc_lib.dag_utils import INCOMING_DIR, STREAM_INCOMING_DIR, STREAM_OUTBOX_DIR


def produce(**context):
    if not stream.pending_outbox(STREAM_OUTBOX_DIR) and not stream.held_batches(STREAM_OUTBOX_DIR):
        raise AirflowSkipException("Nothing to stream right now")
    hours = float(Variable.get("cc_stream_sim_hours_per_tick", default_var=72))
    sent = stream.emit(STREAM_OUTBOX_DIR, STREAM_INCOMING_DIR, INCOMING_DIR,
                       sim_hours=hours, ticks=int(context["params"]["ticks"]))
    return sent


with DAG(
    dag_id="cc_stream_producer",
    description="Sends the next micro-batch of sensor readings every minute",
    start_date=datetime(2026, 1, 1),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    params={"ticks": Param(1, type="integer", minimum=1, maximum=200,
                           description="How many slices to send in this run")},
    tags=["cold-chain", "phase3", "streaming"],
) as dag:
    PythonOperator(task_id="emit_micro_batch", python_callable=produce)
