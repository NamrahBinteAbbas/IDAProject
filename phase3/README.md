# IDA Project – Phase 3: End-to-End Traceability & Cold Chain Performance

> **Building the dashboards?** Open `DASHBOARDS_START_HERE.md`. The data files are already in `data/bi_exports`, no Docker needed.

Phase 3 of the pharma cold-chain DWH. It joins the IoT sensor stream (file 07)
with the delivery (03) and warehouse (04) data, so every reading of every
warehouse zone and every truck is checked against the limits of the medicines
that were actually inside at that moment.

**generator → stream producer (every minute) + file watcher / ingestion API → Postgres staging → DuckDB cold chain mart → alerts, query layer, BI exports**

Everything runs in Airflow. The Power BI dashboards read the files in `data/bi_exports`.

It uses different ports from Phases 1 and 2, so all three projects can run at the same time.

| | Phase 1 | Phase 2 | Phase 3 (this folder) |
|---|---|---|---|
| Airflow | http://localhost:8080 | http://localhost:8081 | http://localhost:8082 |
| Postgres (`pharma_dwh`) | port 5433 | port 5434 | port 5435 |
| Ingestion API | http://localhost:8000/docs | http://localhost:8001/docs | http://localhost:8002/docs |

## What's in here

| Path | What it does |
|---|---|
| `docker-compose.yaml` | Starts Airflow, the project Postgres database (`pharma-db`) and the ingestion API |
| `data/source/` | The original files `01`–`04` and `07_iot_streaming_data.csv` |
| `dags/cc_generate_data_dag.py` | DAG 1, the oversampling layer. Every 30 min: makes the next quarter of sensor readings + batch extracts |
| `dags/cc_stream_producer_dag.py` | DAG 2, the stream producer. Every minute: sends the next micro-batch of readings (stands in for the MQTT gateway) |
| `dags/cc_stream_pipeline_dag.py` | DAG 3, the **micro-batch pipeline**. Every minute: staging → range check → hourly exposure → excursions → alerts → live exports |
| `dags/cc_batch_pipeline_dag.py` | DAG 4, the batch pipeline. Every 5 min: file watcher for 01–04 → staging → dimensions + facts → re-checks readings against the new stock / cargo data |
| `dags/cc_publish_dag.py` | DAG 5. Every 10 min: full BI exports (only when the mart changed), query timings, storage metrics |
| `dags/cc_lib/generate_iot.py` | Sensor generator (zone + truck readings, two simulated failures, faults) |
| `dags/cc_lib/generate_batch.py` | Batch generator from Phase 2 (deliveries + daily warehouse stock) |
| `dags/cc_lib/stream.py` | The producer logic (time slices, EmittedAtUTC, releasing the held batch files) |
| `dags/cc_lib/ingest.py` | Validation and loading into Postgres staging, stream metrics per micro-batch |
| `dags/cc_lib/mart.py` | Runs the DuckDB SQL files in order, incremental (only new rows), one watermark per pipeline |
| `dags/cc_lib/quality.py` | Data quality checks after every load |
| `dags/cc_lib/alerts.py` | Major / Critical excursions → `ops.excursion_alerts` + `data/alerts/*.jsonl` |
| `dags/cc_lib/query_layer.py` | Dashboard queries with timing |
| `dags/cc_lib/publish.py` | Live + full BI exports and the Parquet lake |
| `dags/cc_lib/storage_metrics.py` | Row counts and sizes of staging, mart and lake |
| `sql/init_staging.sql` | Postgres `staging` and `ops` schemas (runs automatically the first time) |
| `sql/mart/01..09_*.sql` | DuckDB star schema: tables, staging views, dimensions, facts, zone stock + truck cargo, sensor readings, range check, exposure + excursions, traceability, BI views |
| `api/main.py` | Ingestion API (FastAPI) |
| `scripts/run_queries.py` | Runs the dashboard queries against the mart and prints the timings |
| `docs/` | Design decisions, data generation report, Phase 3 Excel workbook, star schema picture |

## Setup (once)

1. **Docker Desktop** must be installed and running (bottom-left corner says **Engine running**).
   Same as Phase 2.
2. Open PowerShell in this folder. In File Explorer, open `projectida_phase3`,
   click the address bar, type `powershell` and press Enter.
3. Start everything:
   ```powershell
   docker compose up -d
   ```
   The first start takes about 5–10 minutes (downloads + installs duckdb into Airflow).
4. Check that it's running:
   ```powershell
   docker compose ps
   ```
   `airflow-webserver`, `airflow-scheduler`, `pharma-db` and `ingest-api` should say `running` (or `healthy`).
   `airflow-init` should say `exited (0)`. That's normal, it only runs once.
5. Open http://localhost:8082 and log in with user `airflow`, password `airflow`.

The source CSV files are already in `data/source`, so nothing needs to be copied.

## Running the pipeline

### Option A – automatic (nothing to click)
All five DAGs are switched on when Airflow starts. What happens:

1. **cc_generate_data** (first run) sends the original data: files 01–04 to
   `data/incoming`, and the 293k historical sensor readings as 36 monthly files to
   `data/stream/incoming`.
2. **cc_stream_pipeline** loads the sensor history (about 1 minute), **cc_batch_pipeline**
   loads 01–04 and re-checks all readings against the medicines in each zone / truck.
3. Next **cc_generate_data** run (within 30 min) makes **Refresh 1 (Jan–Mar 2026)**.
   The readings are queued in `data/stream/outbox`.
4. **cc_stream_producer** sends 72 hours of sensor time per minute, so the quarter
   streams in about 30 minutes. You can watch the live files change every minute.
   When the last slice is sent, the quarter's batch files (02, 03, 04) are released to
   `data/incoming` and the batch pipeline loads them.
5. Then **Refresh 2 (Apr–Jun 2026)** the same way. After that it stops (the brief asks
   for 2 refreshes; set the Airflow Variable `cc_auto_refreshes` to 4 to go to Dec 2026).

The whole thing takes about 1.5 hours by itself.

### Option B – manual (for the demo, much faster)
1. **cc_generate_data** → ▶ → **Trigger DAG w/ config**, `refresh_no` = `0` → Trigger.
2. Wait 1–2 minutes: cc_stream_pipeline and cc_batch_pipeline pick it up by themselves
   (or trigger them with ▶).
3. **cc_generate_data** again with `refresh_no` = `1`.
4. **cc_stream_producer** → ▶ → **Trigger DAG w/ config**, `ticks` = `40` → Trigger.
   This sends the whole quarter at once (40 × 72 h > 90 days) and releases the batch files.
5. cc_stream_pipeline takes up to 60 files per run, so it needs 1–2 runs; cc_batch_pipeline
   loads the batch files. Trigger them with ▶ if you don't want to wait.
6. Do 3–5 again with `refresh_no` = `2`.

Each refresh only **adds** data; nothing that was loaded before is deleted.

### Showing the live stream in the demo
Do step 3 of Option B, but **don't** fast-forward the producer. Every minute:
- a new `iot_stream_R1_….csv` appears in `data/stream/incoming` and is gone a few seconds later
- `ops.stream_batch_log` gets a row with throughput, latency and malformed rows
- `data/bi_exports/live/*.csv` are rewritten (live heatmap, device status, open alerts)

Refresh 1 has a **cooling failure** in zone WH004-AMB-02 on 17 Feb 2026 (06:00–15:00 UTC),
Refresh 2 has a **reefer failure** on a refrigerated truck in May 2026. Both show up as
Critical excursions and alerts when the producer reaches that date.

### What the pipelines look like
```
cc_stream_pipeline (every minute)
  watch_stream_folder → ingest_micro_batches
  → transform (pull_new_rows → anything_new → load_sensor_readings → build_exposure)
  → run_quality_checks → commit_load
  → raise_alerts + record_mart_latency + write_lake_partitions → publish_live_exports

cc_batch_pipeline (every 5 minutes)
  watch_incoming_folder → ingest (master → manufacturing + delivery → warehouse)
  → record_staging_storage
  → transform (pull_new_rows → anything_new → load_dimensions → load_facts
               → build_context_and_revalidate)
  → run_quality_checks → commit_load
  → benchmark_query_layer + write_lake_partitions → publish_bi_exports → record_mart_storage
```
If nothing arrived, the run is skipped (pink boxes). That's expected and happens a lot,
because the stream pipeline checks every minute.
If a quality check fails, the run stops before `commit_load`. The dashboards keep the
last good data, and the next run tries the same rows again.

The two pipelines share one DuckDB file. Every task that opens it uses the Airflow pool
`cc_duckdb` (1 slot), so they take turns instead of blocking each other.

## Ingestion API
Open http://localhost:8002/docs to try every endpoint in the browser.

| Endpoint | What it does |
|---|---|
| `GET /health` | Checks the API is running |
| `POST /ingest/{source}` | Upload a CSV (`master`, `manufacturing`, `delivery` or `warehouse`) into `data/incoming` |
| `GET /ingest/pending` | Files waiting for Airflow |
| `GET /ingest/status` | Latest batch load results |
| `POST /stream/iot` | Post sensor readings as a JSON list. One call = one micro-batch file in `data/stream/incoming` |
| `GET /stream/status` | Latest micro-batches: rows, malformed, duplicates, throughput, latency |
| `GET /alerts/open` | Excursion alerts that still need action |
| `GET /mart/refresh` | When the mart was last refreshed and what it holds |

## Where the data ends up

| Layer | Where | What |
|---|---|---|
| Staging | Postgres `pharma_dwh`, schema `staging` | Raw rows plus `batch_id`, `source_file`, `loaded_at`. `stg_iot` is partitioned by month of the event time, `stg_warehouse` by year |
| Monitoring | Postgres, schema `ops` | `stream_batch_log`, `excursion_alerts`, `batch_load_log`, `rejected_rows`, `generation_log`, `transform_log`, `dq_results`, `query_log`, `storage_metrics` |
| Mart | `data/warehouse/cold_chain_mart.duckdb` | Star schema (see below) |
| Lake | `data/lake/fact_sensor_reading/event_month=YYYY-MM/`, `data/lake/fact_thermal_exposure_hourly/…` | Parquet, one folder per month |
| Alerts | `data/alerts/alerts_YYYY-MM-DD.jsonl` | One line per new / escalated alert (what a notification service would read) |
| BI | `data/bi_exports/` and `data/bi_exports/live/` | What Power BI reads |

Connect pgAdmin, DBeaver or Power BI to Postgres with:
host `localhost`, port `5435`, database `pharma_dwh`, user `pharma`, password `pharma`.

### Star schema (names as in our Milestone 1 workbook)

| Fact | Grain | Type |
|---|---|---|
| `Fact_Sensor_Reading` | one reading of one logger | transaction (the Milestone 1 design + the dynamic limits it was judged against) |
| `Fact_Thermal_Exposure_Hourly` | one logger in one clock hour | periodic snapshot (minutes in / out of range, degree-minutes, MKT) |
| `Fact_Excursion_Event` | one continuous excursion of one logger | accumulating snapshot (start, end, peak, severity, packs and value at risk) |
| `Fact_Lot_Traceability` | one warehouse lot | accumulating snapshot: batch → truck → zone, with the cold chain status at every step |
| `Fact_Shipment` | one shipment line | transaction (from Phase 2, feeds carrier OTIF + freight) |
| `Fact_Inventory_Snapshot` | one lot in one warehouse on one day | periodic snapshot (from Phase 2, tells us what was in each zone) |

Dimensions:
- Conformed: `DimDate` (role-playing: event, dispatch, delivery, snapshot …), `DimMedicine`, `DimLocation`, `DimWarehouse` (SCD Type 2), `DimStorageZone`, `DimBatch`, `DimCarrier`, `DimShipment`.
- Phase 3: `DimDevice` (the loggers, zone and truck), `DimTimeOfDay`, `DimSensorStatus` (junk: the logger's breach flags, alert severity, reading quality, late arrival, door open).
- The design's `Dim_Vehicle` is the truck's GPS logger + carrier + transport mode (there is no vehicle ID in the data; see `docs/decisions.md`).

### BI files for the dashboards

| Dashboard | File |
|---|---|
| Live excursion heatmap (zones + trucks) | `live/live_heatmap.csv`, `live/live_device_status.csv`, `live/live_open_alerts.csv`, `live/live_refresh_info.csv` |
| Zone heatmap (history) | `bi_zone_heatmap_daily.csv`, `bi_zone_heatmap_hourly_last90d.csv`, full hourly history: `bi_zone_heatmap_hourly_full.parquet` |
| In-transit heatmap | `bi_transit_heatmap_hourly.csv` |
| Excursion list | `bi_excursion_events.csv` |
| Carrier OTIF + freight cost | `bi_carrier_otif_monthly.csv`, `bi_lane_performance.csv`, `bi_shipment_cold_chain.csv` |
| Traceability | `bi_lot_traceability.csv` |
| DE dashboards (stream / ingestion / storage / query) | `de_stream_metrics.csv`, `de_stream_batch_log.csv`, `live/live_stream_metrics.csv`, `de_batch_load_log.csv`, `de_storage_metrics.csv`, `de_query_log.csv`, `de_transform_log.csv`, `de_dq_results.csv`, `de_generation_log.csv`, `de_rejected_rows_summary.csv`, `de_excursion_alerts.csv` |
| Refresh info | `bi_refresh_info.csv`, `refresh_summary.json` |

In Power BI: Get data → Text/CSV (or Folder) → `data/bi_exports`. The Parquet file:
Get data → Parquet. For the live page, set the page to refresh automatically
(Format → Page refresh) or just click **Refresh**.

## Useful check commands (run in this folder)

Stream throughput and latency per micro-batch:
```powershell
docker exec ida-coldchain-pipeline-pharma-db-1 psql -U pharma -d pharma_dwh -c "select file_name, rows_received, rows_loaded, rows_malformed, rows_duplicate, throughput_eps, latency_avg_sec, mart_latency_avg_sec from ops.stream_batch_log order by log_id desc limit 15"
```
Open alerts:
```powershell
docker exec ida-coldchain-pipeline-pharma-db-1 psql -U pharma -d pharma_dwh -c "select severity, excursion_type, asset_id, started_at, peak_value, allowed_range, status from ops.excursion_alerts where status in ('Active','Ended - review') order by raised_at desc"
```
Why rows were rejected:
```powershell
docker exec ida-coldchain-pipeline-pharma-db-1 psql -U pharma -d pharma_dwh -c "select source_name, reason, count(*) from ops.rejected_rows group by 1,2 order by 1,2"
```
Data quality results of the latest load:
```powershell
docker exec ida-coldchain-pipeline-pharma-db-1 psql -U pharma -d pharma_dwh -c "select check_name, passed, expected, actual from ops.dq_results where batch_id = (select batch_id from ops.dq_results order by checked_at desc limit 1)"
```
Dashboard query timings:
```powershell
docker exec -w /opt/airflow/dags ida-coldchain-pipeline-airflow-scheduler-1 python -c "from cc_lib import query_layer; query_layer.run_all()"
```

## Stop / reset
- Stop: `docker compose down` (all data is kept)
- Start again: `docker compose up -d`
- Wipe everything and start from zero:
  ```powershell
  docker compose down -v
  ```
  Then delete the contents of `data/warehouse`, `data/lake`, `data/processed`, `data/alerts`,
  `data/bi_exports` and the four folders in `data/stream` (keep the `.gitkeep` files).

## Documents
- `docs/decisions.md`: every design decision and why it was made
- `docs/data_generation_report.md` / `.pdf`: generation logic, statistics and ingestion method
- `docs/Phase3.ColdChain.DWH.Excel.xlsx`: Phase 3 planning workbook (same sheets as Milestone 1)
- `docs/star_schema_phase3.png`: the star schema
