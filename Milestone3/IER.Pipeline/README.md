# IDA Project – Phase 2: Inventory, Expiry & Replenishment (IER) pipeline

Phase 2 of the pharma cold-chain DWH. It takes the manufacturing, delivery and
daily warehouse files through the full pipeline:

**data generator → file watcher / ingestion API → Postgres staging → DuckDB star schema → query layer → BI exports**

Everything runs in Airflow. The Power BI dashboards read the CSV files in `data/bi_exports`.

It uses different ports from Phase 1, so both projects can run at the same time.

| | Phase 1 | Phase 2 (this folder) |
|---|---|---|
| Airflow | http://localhost:8080 | http://localhost:8081 |
| Postgres (`pharma_dwh`) | port 5433 | port 5434 |
| Ingestion API | http://localhost:8000/docs | http://localhost:8001/docs |

## What's in here

| Path | What it does |
|---|---|
| `docker-compose.yaml` | Starts Airflow, the project Postgres database (`pharma-db`) and the ingestion API |
| `data/source/` | The original files: `01_master_data.csv`, `02_manufacturing_data.csv`, `03_manufacturer_delivery_data.csv`, `04_warehouse_data.csv` |
| `dags/inv_generate_data_dag.py` | DAG 1, the oversampling layer. Runs every 30 min and makes the next quarter of data |
| `dags/inv_pipeline_dag.py` | DAG 2, the main pipeline. Runs every 5 min: file watcher → staging → mart → checks → exports |
| `dags/inv_lib/generate_data.py` | Generator logic (day-by-day warehouse simulation, FEFO picking) |
| `dags/inv_lib/ingest.py` | Validation and loading into Postgres staging |
| `dags/inv_lib/mart.py` | Runs the DuckDB SQL files in order, incremental (only new rows) |
| `dags/inv_lib/quality.py` | Data quality checks after every load |
| `dags/inv_lib/query_layer.py` | Dashboard queries with timing |
| `dags/inv_lib/publish.py` | BI CSV exports and the Parquet lake (one folder per month of SnapshotDate) |
| `dags/inv_lib/storage_metrics.py` | Row counts and sizes of staging, mart and lake |
| `sql/init_staging.sql` | Postgres `staging` and `ops` schemas (runs automatically the first time) |
| `sql/mart/01..07_*.sql` | DuckDB star schema: tables, cleansing, dimensions, facts, stock positions, summaries, BI views |
| `api/main.py` | Ingestion API (FastAPI) |
| `scripts/run_queries.py` | Runs the dashboard queries against the mart and prints the timings |
| `docs/` | Design decisions, data generation report, Phase 2 Excel workbook |

## Setup (once)

1. **Install Docker Desktop** from https://www.docker.com/products/docker-desktop/.
   During install keep the "Use WSL 2" option ticked. Restart the laptop if it asks.
2. Open Docker Desktop and wait until the bottom-left corner says **Engine running**.
3. Open PowerShell in this folder. In File Explorer, open `projectida_phase2`,
   click the address bar, type `powershell` and press Enter.
4. Start everything:
   ```powershell
   docker compose up -d
   ```
   The first start takes about 5–10 minutes because it downloads Airflow and Postgres.
5. Check that it's running:
   ```powershell
   docker compose ps
   ```
   `airflow-webserver`, `airflow-scheduler`, `pharma-db` and `ingest-api` should say `running` (or `healthy`).
   `airflow-init` should say `exited (0)`. That's normal, it only runs once.
6. Open http://localhost:8081 and log in with user `airflow`, password `airflow`.

The source CSV files are already in `data/source`, so nothing needs to be copied.

## Running the pipeline

### Option A – automatic (nothing to click)
Both DAGs are switched on when Airflow starts:
- **inv_generate_data** runs every 30 minutes. The first run sends the original data
  (2023–2025). After that, each run makes one new quarter: Jan–Mar 2026, then Apr–Jun,
  Jul–Sep and Oct–Dec. It waits while earlier files are still in `data/incoming`, and
  stops after Oct–Dec 2026.
- **inv_pipeline** checks `data/incoming` every 5 minutes and takes any new file all
  the way to the BI exports.

### Option B – manual (for the demo)
1. In Airflow, click **inv_generate_data**, then the ▶ button, then **Trigger DAG w/ config**.
2. Set `refresh_no` to `0` and click Trigger. This sends the original data.
3. Click **inv_pipeline**, then ▶ **Trigger DAG**. Wait until every box is dark green
   (about 2–3 minutes for the original data).
4. Do the same with `refresh_no` = `1` (Refresh 1, Jan–Mar 2026), then run inv_pipeline again.
5. Do the same with `refresh_no` = `2` (Refresh 2, Apr–Jun 2026), then run inv_pipeline again.

After step 5 the warehouse has been refreshed twice. Each refresh only **adds** data;
nothing that was loaded before is deleted.

`refresh_no` = `-1` (the default) means "make the next refresh".

### What a pipeline run looks like
```
watch_incoming_folder → ingest (master → manufacturing + delivery → warehouse)
  → record_staging_storage
  → transform (pull_new_rows → anything_new → load_dimensions → load_facts
               → build_inventory_positions → build_summary_tables)
  → run_quality_checks → commit_load
  → benchmark_query_layer + write_snapshot_partitions
  → publish_bi_exports → record_mart_storage
```
If no file arrived, the run is skipped (pink boxes). That's expected.
If a quality check fails, the run stops before `commit_load`. The dashboards then keep
the last good data, and the next run tries the same rows again.

## Ingestion API
Open http://localhost:8001/docs to try every endpoint in the browser.

| Endpoint | What it does |
|---|---|
| `GET /health` | Checks the API is running |
| `POST /ingest/{source}` | Upload a CSV (`master`, `manufacturing`, `delivery` or `warehouse`). The API checks the columns and puts the file in `data/incoming` |
| `GET /ingest/pending` | Files waiting for Airflow |
| `GET /ingest/status` | Latest load results (rows read / loaded / rejected, time, status) |
| `GET /mart/refresh` | When the mart was last refreshed and what it holds |

## Where the data ends up

| Layer | Where | What |
|---|---|---|
| Staging | Postgres `pharma_dwh`, schema `staging` | Raw rows plus `batch_id`, `source_file`, `loaded_at`. `stg_warehouse` is partitioned by year of `SnapshotDate` |
| Monitoring | Postgres, schema `ops` | `batch_load_log`, `rejected_rows`, `generation_log`, `transform_log`, `dq_results`, `query_log`, `storage_metrics` |
| Mart | `data/warehouse/inventory_mart.duckdb` | Star schema (see below) |
| Lake | `data/lake/fact_inventory_snapshot/snapshot_month=YYYY-MM/` | Lot snapshot fact as Parquet, one folder per month of SnapshotDate |
| BI | `data/bi_exports/*.csv` | What Power BI reads |

Connect pgAdmin, DBeaver or Power BI to Postgres with:
host `localhost`, port `5434`, database `pharma_dwh`, user `pharma`, password `pharma`.

### Star schema (names as in our Milestone 1 workbook)

| Fact | Grain | Type |
|---|---|---|
| `Fact_Inventory_Snapshot` | one lot in one warehouse on one day | periodic snapshot |
| `Fact_Inventory_Position` | one medicine in one warehouse on one day (stockout risk lives here) | periodic snapshot, built from the lot fact |
| `Fact_Manufacturing` | one manufacturing order (= one batch) | accumulating snapshot, 7 date roles |
| `Fact_Shipment` | one plant-to-warehouse shipment line | transaction |

Dimensions:
- Shared with Phase 1: `DimDate` (role-playing), `DimMedicine` and `DimLocation`.
- Phase 2: `DimWarehouse` (SCD Type 2 on capacity), `DimStorageZone` (outrigger to warehouse), `DimBatch`, `DimPlant`, `DimCarrier` and `DimShipment`.
- Junk dimensions: `DimInventoryStatus`, `DimShipmentFlags` and `DimMfgProfile`.

### BI files for the dashboards (`data/bi_exports`)

| Dashboard | File |
|---|---|
| Regional stockout vs overstock | `bi_stock_position_latest.csv`, `bi_stock_status_daily.csv` |
| Near-expiry risk matrix + money at risk | `bi_expiry_risk_lots.csv`, `bi_expiry_risk_monthly.csv` |
| FEFO compliance per warehouse | `bi_fefo_compliance_monthly.csv` |
| Replenishment (supporting) | `bi_replenishment_monthly.csv` |
| DE dashboards (ingestion / storage / query) | `de_batch_load_log.csv`, `de_storage_metrics.csv`, `de_query_log.csv`, `de_transform_log.csv`, `de_dq_results.csv`, `de_generation_log.csv`, `de_rejected_rows_summary.csv` |
| Refresh info | `bi_refresh_info.csv`, `refresh_summary.json` |

In Power BI: Get data → Text/CSV (or Folder) → `data/bi_exports`. After each refresh, click **Refresh** in Power BI.

## Useful check commands (run in this folder)

Load results per file:
```powershell
docker exec ida-inventory-pipeline-pharma-db-1 psql -U pharma -d pharma_dwh -c "select source_name, file_name, rows_read, rows_loaded, rows_rejected, rows_duplicate, duration_sec, status from ops.batch_load_log order by started_at"
```
Why rows were rejected:
```powershell
docker exec ida-inventory-pipeline-pharma-db-1 psql -U pharma -d pharma_dwh -c "select source_name, reason, count(*) from ops.rejected_rows group by 1,2 order by 1,2"
```
Data quality results of the latest load:
```powershell
docker exec ida-inventory-pipeline-pharma-db-1 psql -U pharma -d pharma_dwh -c "select check_name, passed, expected, actual from ops.dq_results where batch_id = (select batch_id from ops.dq_results order by checked_at desc limit 1)"
```
Dashboard query timings:
```powershell
docker exec -w /opt/airflow/dags ida-inventory-pipeline-airflow-scheduler-1 python -c "from inv_lib import query_layer; query_layer.run_all()"
```
(If you have Python with `duckdb` on the laptop, `python scripts/run_queries.py --show` does the same and also prints the results.)

## Stop / reset
- Stop: `docker compose down` (all data is kept)
- Start again: `docker compose up -d`
- Wipe everything and start from zero:
  ```powershell
  docker compose down -v
  ```
  Then delete the contents of `data/warehouse`, `data/lake`, `data/processed` and `data/bi_exports`.

## Documents
- `docs/decisions.md`: every design decision and why it was made
- `docs/data_generation_report.md` / `.pdf`: generation logic, statistics and ingestion method
- `docs/Phase2.IER.DWH.Excel.xlsx`: Phase 2 planning workbook (same sheets as Milestone 1)
