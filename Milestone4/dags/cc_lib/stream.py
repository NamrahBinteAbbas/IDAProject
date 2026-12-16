"""
IoT stream producer (stands in for the MQTT gateway).

The generator writes a quarter of sensor readings to data/stream/outbox. Every
minute the producer sends the next slice of them, by the time each reading
reached the gateway (IngestionTimestampUTC), as one micro-batch file into
data/stream/incoming, the folder the stream pipeline watches. Every row gets
EmittedAtUTC = the moment the file was written, which is the starting point of
the end-to-end latency measured in the pipeline.

Readings that arrived late at the gateway (LateArrivalFlag = Y) therefore land
in a later micro-batch than their event time, exactly as in a real stream.

Speed: Airflow Variable cc_stream_sim_hours_per_tick (default 72 hours of
sensor time per minute, so a quarter takes about half an hour). Trigger the
producer DAG with {"ticks": 10} to send 10 slices at once.

The quarter's batch extracts (files 02, 03, 04) are held in
data/stream/outbox/batch_R<n>/ and only released to data/incoming once all of
the quarter's readings have been sent: the warehouse and transport systems
deliver their extract at the end of the period, the sensors report live.
Until then, zone readings are judged against the logger's own limits and
trucks report under an inferred shipment; the batch pipeline re-judges them
when the extract arrives.
"""
import glob
import json
import os
import shutil
from datetime import datetime, timezone

import pandas as pd

TS_FMT = "%Y-%m-%dT%H:%M:%SZ"


def _cursor_path(outbox_file):
    return outbox_file.replace(".csv", ".cursor.json")


def pending_outbox(outbox_dir):
    """Readings files that still have readings to send, oldest refresh first."""
    files = sorted(glob.glob(os.path.join(outbox_dir, "iot_R*.csv")))
    pending = []
    for f in files:
        cur = _cursor_path(f)
        if os.path.exists(cur):
            with open(cur, encoding="utf-8") as fh:
                if json.load(fh).get("done"):
                    continue
        pending.append(f)
    return pending


def held_batches(outbox_dir):
    return sorted(d for d in glob.glob(os.path.join(outbox_dir, "batch_R*")) if os.path.isdir(d))


def _release_batch(outbox_dir, refresh_tag, incoming_dir):
    folder = os.path.join(outbox_dir, f"batch_{refresh_tag}")
    if not os.path.isdir(folder):
        return []
    moved = []
    for f in sorted(os.listdir(folder)):
        shutil.move(os.path.join(folder, f), os.path.join(incoming_dir, f))
        moved.append(f)
    os.rmdir(folder)
    print(f"[producer] end of period: released the {refresh_tag} batch extracts {moved}")
    return moved


def emit(outbox_dir, stream_incoming_dir, batch_incoming_dir, sim_hours=72, ticks=1):
    """Send the next `ticks` slices. Returns a summary of what was sent."""
    sent = []
    for _ in range(ticks):
        pending = pending_outbox(outbox_dir)
        if not pending:
            # nothing left to stream: make sure no batch extract is still held back
            for d in held_batches(outbox_dir):
                _release_batch(outbox_dir, os.path.basename(d).replace("batch_", ""), batch_incoming_dir)
            break
        path = pending[0]
        refresh_tag = os.path.basename(path).split("_")[1]           # 'R1'
        df = pd.read_csv(path, dtype=str, keep_default_na=False)
        arrival = pd.to_datetime(df["IngestionTimestampUTC"], format=TS_FMT, errors="coerce")
        cur_path = _cursor_path(path)
        state = {"sent_until": None, "slices": 0, "done": False}
        if os.path.exists(cur_path):
            with open(cur_path, encoding="utf-8") as fh:
                state = json.load(fh)
        start = pd.Timestamp(state["sent_until"]) if state["sent_until"] else arrival.min().floor("D")
        stop = start + pd.Timedelta(hours=sim_hours)
        part = df[(arrival >= start) & (arrival < stop)]
        last = stop >= arrival.max()
        if last:
            part = df[arrival >= start]

        state["slices"] += 1
        now = datetime.now(timezone.utc)
        name = f"iot_stream_{refresh_tag}_{state['slices']:04d}_{now:%Y%m%d%H%M%S}.csv"
        part = part.assign(EmittedAtUTC=now.strftime("%Y-%m-%dT%H:%M:%S.%fZ"))
        tmp = os.path.join(stream_incoming_dir, name + ".tmp")
        part.to_csv(tmp, index=False)
        os.replace(tmp, os.path.join(stream_incoming_dir, name))

        state["sent_until"] = stop.isoformat()
        state["done"] = bool(last)
        with open(cur_path + ".tmp", "w", encoding="utf-8") as fh:
            json.dump(state, fh)
        os.replace(cur_path + ".tmp", cur_path)
        print(f"[producer] {name}: {len(part):,} readings that reached the gateway "
              f"{start:%Y-%m-%d %H:%M} -> {min(stop, arrival.max()):%Y-%m-%d %H:%M} UTC")
        sent.append({"file": name, "rows": len(part), "from": str(start), "to": str(stop)})
        if last:
            print(f"[producer] all {refresh_tag} readings sent")
            _release_batch(outbox_dir, refresh_tag, batch_incoming_dir)
    return sent
