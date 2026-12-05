# Data Generation & Ingestion Report: Phase 2 (IER Data Mart)

<p style="text-align:center;margin-top:0">Intelligent Data Architectures, Fall 2026<br>Pharma Cold Chain DWH + BI Pipeline · Inventory, Expiry &amp; Replenishment</p>

## 1. Goal

Phase 2 uses three source files: manufacturing (02), manufacturer deliveries (03) and the daily warehouse snapshot (04). DimMedicine is shared with Phase 1. The data ends on 31 Dec 2025.

To show a live pipeline, new data has to keep arriving so the mart and dashboards can be refreshed. Each refresh only adds rows; nothing already loaded is replaced.

## 2. Generation logic

| Rule | Why |
|---|---|
| Same refresh periods as Phase 1: R1 = Jan–Mar 2026, R2 = Apr–Jun, R3 = Jul–Sep, R4 = Oct–Dec | At least two refreshes over different periods, and the two phases stay in step |
| Runs **automatically every 30 minutes**. It waits while earlier files are still waiting to load, and stops after R4 | A hands-off, always-on pipeline |
| Manufacturing orders and deliveries copy **the same quarter one year earlier**, moved forward a year, with IDs that continue the real sequences (MO-2026-…, B26-PLT02-…, MFG-SHP-…) | Keeps seasonality and the real mix of medicines, plants and carriers. IDs never clash |
| The warehouse file is **simulated day by day** from the stock on hand on 31 Dec 2025: deliveries arrive as new lots, spend 1–3 days in quarantine, are put away, then picked to meet each warehouse's historical demand | Copying old rows would break the stock balance and the lot histories. The simulation keeps every rule of the source true: Opening + Received − Shipped ± Transfers − Damaged − Expired + Adjustment = Closing |
| Picking follows FEFO (earliest expiry first). A non-FEFO pick happens at each warehouse's own historical rate | FEFO compliance stays realistic and differs between warehouses |
| Damage, transfers, cycle counts and expiry write-offs use the original rates | Same behaviour as the real data |
| WH006 (cold chain hub) is expanded from 280,000 to 340,000 packs on 1 Apr 2026 | Tests SCD Type 2 on DimWarehouse. It shows up in refresh 2 |
| A record is only sent in the refresh in which it is complete. For example, a batch released in April goes out with refresh 2 | A real system can't send what hasn't happened yet |
| ~0.2% of rows broken on purpose: empty MedicineID, impossible date (2026-13-45), negative quantity | Proves the validation step catches bad data |

## 3. Data generated (statistics)

Generated rows (rows loaded after validation in brackets):

| Source | Original 2023–2025 | R1 Jan–Mar 2026 | R2 Apr–Jun 2026 | R3 Jul–Sep 2026 | R4 Oct–Dec 2026 |
|---|---|---|---|---|---|
| Manufacturing orders | 561 | 46 (45) | 32 (31) | 40 (39) | 56 (55) |
| Delivery lines | 999 | 75 (74) | 52 (51) | 78 (77) | 94 (93) |
| Warehouse lot-days | 112,184 | 12,861 (12,836) | 11,070 (11,048) | 10,340 (10,320) | 11,714 (11,691) |

**Does the new data look like the old data?** Each refresh compared with the same quarter of 2025:

| Quarter | Lots in stock | Packs shipped | FEFO compliance |
|---|---|---|---|
| Q1 2025 → R1 | 240 → 242 | 963,100 → 1,035,389 | 96.3% → 96.4% |
| Q2 2025 → R2 | 191 → 193 | 768,002 → 751,389 | 96.3% → 95.8% |
| Q3 2025 → R3 | 182 → 181 | 560,680 → 545,056 | 96.5% → 94.3% |
| Q4 2025 → R4 | 219 → 211 | 858,494 → 843,251 | 96.6% → 95.0% |

The original delivery file already contains 35 deliveries dated January 2026 that had not reached the warehouse file yet. R1 receives them as lots, so they are not generated again.

**Rows rejected by validation (R1–R4):**

| Source | Reason | Count |
|---|---|---|
| Warehouse | MedicineID is empty | 32 |
| Warehouse | Invalid SnapshotDate | 30 |
| Warehouse | ClosingQuantityPacks is negative | 28 |
| Manufacturing | MedicineID is empty | 4 |
| Delivery | MedicineID is empty | 4 |

When a broken manufacturing or delivery row is rejected, the lots that came from that batch or shipment can't find their batch or shipment in the mart. The design (Transform.OLTP) says such fact rows are **rejected and logged**, not loaded half-linked. After R1 and R2 that was 261 lot-days and 4 shipment lines, all listed in `etl_rejects`. The reconciliation check still balances: staging rows = mart rows + mart rejects.

## 4. Ingestion method

0. **Ingestion API** (FastAPI, `http://localhost:8001`). `POST /ingest/{source}` takes a CSV for master, manufacturing, delivery or warehouse, checks the columns and drops it in `data/incoming`. `GET /ingest/status` shows recent loads, `GET /ingest/pending` shows waiting files and `GET /mart/refresh` shows when the mart was last refreshed.
1. **Generator** (DAG `inv_generate_data`). Writes the next quarter's three files into `data/incoming` under a temporary name, then renames them, so a half-written file is never read. It can also be triggered by hand with `refresh_no` 0–4.
2. **File watcher** (DAG `inv_pipeline`, every 5 min). A sensor looks for new files; the run is skipped if there are none. Master loads first, then manufacturing and deliveries in parallel, then the warehouse snapshots, so a lot's batch is always loaded before the lot. Each file is validated row by row and loaded into Postgres with `COPY`. Rows already in staging are skipped, so re-sending a file is safe: re-sending R1's warehouse file loaded 0 rows and skipped 12,836 duplicates.
3. **Transform** (same DAG). Only the rows that arrived since the last load go into the DuckDB star schema. The stock positions and summary tables are recalculated from the earliest new date onwards.
4. **Quality checks**: 19 checks (reconciliation, orphan keys, stock balance, duplicates, SCD, freshness). Only after they pass does the load count as done.
5. **Publish**: the 10 dashboard queries are timed, the lot fact is written to the Parquet lake (one folder per month of SnapshotDate), and the BI CSV files are refreshed.

Load times measured on our laptop:

| Load | Warehouse rows | Ingest to staging | Mart load (all steps) | Status |
|---|---|---|---|---|
| Original | 112,184 | 7.4 s | 6.4 s | SUCCESS |
| Refresh 1 | 12,861 | 0.8 s | 1.5 s | SUCCESS |
| Refresh 2 | 11,070 | 0.8 s | 1.6 s | SUCCESS |

Each of the 10 dashboard queries takes 5–32 ms. Loading the same three periods incrementally gives exactly the same stock positions as building them in one go (138,188 rows, 0 differences).

## 5. Storage

- **Postgres `pharma_dwh`**: schema `staging` has one table per file plus `batch_id`, `source_file` and `loaded_at`; `stg_warehouse` is **partitioned by year of SnapshotDate**. Schema `ops` holds the monitoring tables.
- **DuckDB mart** (`data/warehouse/inventory_mart.duckdb`): the star schema. The lot fact is written in SnapshotDate order, so date filters skip whole blocks.
- **Parquet lake** (`data/lake/fact_inventory_snapshot/snapshot_month=YYYY-MM/`): partitioned by month of SnapshotDate, as in our Fact.Table design. A refresh only rewrites the months it changed (3 per quarter).

After the original load and two refreshes:

| Layer | Object | Rows | Size |
|---|---|---|---|
| Staging | stg_warehouse | 136,068 | 68.0 MB |
| Staging | whole Postgres database | | 77.2 MB |
| Mart | Fact_Inventory_Snapshot / Fact_Inventory_Position | 135,807 / 138,188 | 29.8 MB (whole DuckDB file) |
| Lake | Parquet partitions | 42 monthly folders | 8.3 MB |

## 6. Assumptions

- Phase 2 uses files 01–04 only. The IoT file (07) belongs to Phase 3.
- Demand in the simulation is each warehouse's average daily shipments of that medicine in the same calendar month of 2025 (or earlier years if 2025 has none).
- No new medicines, plants, carriers or warehouses are created, only new orders, deliveries, lots and one capacity change.
- One refresh every 30 minutes speeds up the demo. In a real company the warehouse snapshot would arrive daily.
- Rejected rows are kept for review, not fixed automatically.
