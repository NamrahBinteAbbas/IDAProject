"""
Data Ingestion API - Phase 3

The entry point for new data. A source system (or a person, through the web
page at http://localhost:8002/docs) sends data to the API, the API checks it
and drops it into the folder an Airflow pipeline watches.

  Batch files (01-04): a CSV upload, written to data/incoming. The batch
  pipeline loads it within 5 minutes.
  Sensor readings (07): a small JSON list of readings (what an IoT gateway
  posts every few seconds), written as one micro-batch file to
  data/stream/incoming. The stream pipeline loads it within a minute.

Endpoints
  GET  /health                 is the API running?
  POST /ingest/{source}        upload a CSV (master, manufacturing, delivery, warehouse)
  GET  /ingest/pending         files waiting to be loaded by Airflow
  GET  /ingest/status          latest load results from ops.batch_load_log
  POST /stream/iot             post sensor readings (JSON list), one micro-batch
  GET  /stream/status          latest micro-batches: throughput, latency, malformed rows
  GET  /alerts/open            excursion alerts that still need action
  GET  /mart/refresh           when the mart was last refreshed
"""
import csv
import io
import json
import os
from datetime import datetime

import psycopg2
from fastapi import Body, FastAPI, File, HTTPException, UploadFile

DATA_DIR = os.environ.get("DATA_DIR", "/data")
INCOMING_DIR = os.path.join(DATA_DIR, "incoming")
STREAM_DIR = os.path.join(DATA_DIR, "stream", "incoming")
SOURCE_DIR = os.path.join(DATA_DIR, "source")
EXPORT_DIR = os.path.join(DATA_DIR, "bi_exports")
DB_URL = os.environ.get("PHARMA_DB_URL", "postgresql://pharma:pharma@pharma-db:5432/pharma_dwh")

# source name -> (file name prefix, original file used to check the columns)
SOURCES = {
    "master": ("01_master_data", "01_master_data.csv"),
    "manufacturing": ("02_manufacturing_data", "02_manufacturing_data.csv"),
    "delivery": ("03_manufacturer_delivery_data", "03_manufacturer_delivery_data.csv"),
    "warehouse": ("04_warehouse_data", "04_warehouse_data.csv"),
}

IOT_FILE = "07_iot_streaming_data.csv"
IOT_REQUIRED = ["SensorReadingID", "DeviceID", "AssetType", "EventTimestampUTC", "TemperatureC"]

app = FastAPI(
    title="Pharma Cold Chain Ingestion API",
    description="Send new source files or live sensor readings into the pipeline. "
                "Airflow loads them into Postgres staging.",
    version="2.0",
)


def _expected_columns(source):
    with open(os.path.join(SOURCE_DIR, SOURCES[source][1]), newline="", encoding="utf-8") as f:
        return next(csv.reader(f))


@app.get("/health")
def health():
    return {"status": "ok", "time": datetime.now().isoformat(timespec="seconds")}


@app.post("/ingest/{source}")
async def ingest(source: str, file: UploadFile = File(...)):
    if source not in SOURCES:
        raise HTTPException(404, f"Unknown source '{source}'. Use one of {list(SOURCES)}")
    if not file.filename.lower().endswith(".csv"):
        raise HTTPException(400, "Only .csv files are accepted")

    content = await file.read()
    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise HTTPException(400, "File must be UTF-8 text")
    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if header is None:
        raise HTTPException(400, "File is empty")

    expected = _expected_columns(source)
    missing = [c for c in expected if c not in header]
    if missing:
        raise HTTPException(422, {"error": "Columns missing", "missing": missing})
    rows = sum(1 for _ in reader)
    if rows == 0:
        raise HTTPException(400, "File has a header but no rows")

    # write under a temp name, then rename, so the file watcher never sees a half-written file
    stamp = datetime.now().strftime("%Y%m%d%H%M%S%f")
    name = f"{SOURCES[source][0]}_API_{stamp}.csv"
    os.makedirs(INCOMING_DIR, exist_ok=True)
    tmp = os.path.join(INCOMING_DIR, name + ".tmp")
    with open(tmp, "wb") as f:
        f.write(content)
    os.replace(tmp, os.path.join(INCOMING_DIR, name))

    return {
        "status": "accepted",
        "source": source,
        "stored_as": name,
        "rows_received": rows,
        "next_step": "the batch pipeline file watcher loads it into staging within 5 minutes",
    }


@app.get("/ingest/pending")
def pending():
    files = sorted(f for f in os.listdir(INCOMING_DIR) if f.endswith(".csv")) if os.path.isdir(INCOMING_DIR) else []
    return {"waiting_to_load": files, "count": len(files)}


@app.get("/ingest/status")
def status(limit: int = 20):
    try:
        with psycopg2.connect(DB_URL) as conn, conn.cursor() as cur:
            cur.execute(
                """SELECT source_name, file_name, rows_read, rows_loaded, rows_rejected,
                          duration_sec, status, ended_at
                   FROM ops.batch_load_log ORDER BY log_id DESC LIMIT %s""",
                (limit,),
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]
    except psycopg2.Error as e:
        raise HTTPException(503, f"Database not reachable: {e}")


@app.post("/stream/iot")
def stream_iot(readings: list[dict] = Body(..., description="Sensor readings with the columns of file 07")):
    """One call = one micro-batch. Readings are not judged here (the pipeline
    does that and keeps the bad ones with a reason); only the shape is checked."""
    if not readings:
        raise HTTPException(400, "No readings in the request")
    if len(readings) > 50000:
        raise HTTPException(413, "At most 50,000 readings per call")
    with open(os.path.join(SOURCE_DIR, IOT_FILE), newline="", encoding="utf-8") as f:
        columns = next(csv.reader(f))
    missing = [c for c in IOT_REQUIRED if c not in readings[0]]
    if missing:
        raise HTTPException(422, {"error": "Fields missing", "missing": missing})
    emitted = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    name = f"iot_api_{datetime.utcnow():%Y%m%d%H%M%S%f}.csv"
    os.makedirs(STREAM_DIR, exist_ok=True)
    tmp = os.path.join(STREAM_DIR, name + ".tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns + ["EmittedAtUTC"], extrasaction="ignore")
        w.writeheader()
        for r in readings:
            w.writerow({**{c: r.get(c, "") for c in columns}, "EmittedAtUTC": emitted})
    os.replace(tmp, os.path.join(STREAM_DIR, name))
    return {"status": "accepted", "stored_as": name, "readings": len(readings), "emitted_at": emitted,
            "next_step": "the stream pipeline loads it within about a minute"}


def _query(sql, params=()):
    try:
        with psycopg2.connect(DB_URL) as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]
    except psycopg2.Error as e:
        raise HTTPException(503, f"Database not reachable: {e}")


@app.get("/stream/status")
def stream_status(limit: int = 20):
    return _query("""SELECT file_name, rows_received, rows_loaded, rows_malformed, rows_duplicate, rows_late,
                            throughput_eps, latency_avg_sec, mart_latency_avg_sec, is_backfill, status, ended_at
                     FROM ops.stream_batch_log ORDER BY log_id DESC LIMIT %s""", (limit,))


@app.get("/alerts/open")
def open_alerts(limit: int = 50):
    return _query("""SELECT excursion_id, severity, excursion_type, asset_type, asset_id, warehouse_id,
                            started_at, ended_at, peak_value, allowed_range, action_required,
                            packs_at_risk, value_at_risk_usd, status, raised_at, alert_latency_sec
                     FROM ops.excursion_alerts WHERE status IN ('Active', 'Ended - review')
                     ORDER BY raised_at DESC LIMIT %s""", (limit,))


@app.get("/mart/refresh")
def mart_refresh():
    path = os.path.join(EXPORT_DIR, "refresh_summary.json")
    if not os.path.exists(path):
        raise HTTPException(404, "The mart has not been exported yet")
    with open(path, encoding="utf-8") as f:
        return json.load(f)
