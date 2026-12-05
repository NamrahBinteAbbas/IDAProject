# Phase 2 – Design decisions

Intelligent Data Architectures, Fall 2026 · Pharma Cold Chain DWH + BI Pipeline
Phase 2: Inventory, Expiry & Replenishment (IER) Data Mart

This file lists every decision we made in Phase 2 and the reason for it.
The rule we followed: **anything already decided in Phase 1 or in our Milestone 1
workbook stays as it is.** Phase 2 only adds to it.

---

## 1. Kept exactly as in Phase 1

| Item | What we kept |
|---|---|
| Tools | Docker Compose, Airflow 2.10.5 (LocalExecutor), Postgres 16 for staging, DuckDB for the mart, FastAPI for the ingestion API |
| Two DAGs | A generator DAG (every 30 min) and a pipeline DAG with a file watcher (every 5 min), same as `sdi_generate_data` / `sdi_ingest_pipeline` |
| Refresh periods | Refresh 0 = original data, 1 = Jan–Mar 2026, 2 = Apr–Jun, 3 = Jul–Sep, 4 = Oct–Dec 2026. The generator stops after refresh 4 |
| Loading | Validate in Python → `COPY` into a temp table → `INSERT … ON CONFLICT DO NOTHING`. Loading the same file twice is safe |
| Bad rows | About 0.2% of generated rows are broken on purpose (empty MedicineID, impossible date, negative quantity) to prove validation works |
| Monitoring | Same `ops` tables (`batch_load_log`, `rejected_rows`, `generation_log`, `storage_metrics`) with the same columns |
| Lineage | Every staging row has `batch_id`, `source_file`, `loaded_at` |
| `DimMedicine` | Same columns, same cleaning (dosage form short names, PackSizeBand, ShelfLifeBand) and same SCD rules (Type 1 on descriptions, Type 2 on ProductStatus). This is what lets the Phase 1 and Phase 2 marts join |
| `DimDate` | Same columns, same range (2023-01-01 to 2029-12-31), YYYYMMDD key |
| `DimLocation` | Same columns (City, State, Country) and the same cleaning (trim only). In Phase 2 it plays the warehouse / delivery destination role |
| History | New data is only ever added. Nothing in staging or the mart is truncated |

## 2. Following the Milestone 1 workbook

Our Milestone 1 workbook already designed the Phase 2 tables in the Dim.Tables,
Fact.Table, Transform.OLTP and Bus.Matrix sheets. We built them as designed.

**Facts**

| Table | Grain | Type |
|---|---|---|
| `Fact_Inventory_Snapshot` | one row per warehouse lot per day | periodic snapshot |
| `Fact_Manufacturing` | one row per manufacturing order (= one batch) | accumulating snapshot, seven DimDate roles (order, planned start, planned completion, actual start, actual completion, quality sample, batch release) |
| `Fact_Shipment` | one row per shipment line | transaction, three DimDate roles (dispatch, promised, actual delivery) |

**Dimensions**
- `DimWarehouse`: SCD Type 2 on TotalCapacityPacks, Type 1 on name and GLN.
- `DimStorageZone`: an outrigger (snowflaked) to DimWarehouse. ZoneType comes from the zone ID (AMB → Ambient, COLD → Cold). StorageMaxTempC comes from the storage condition (15–25 C → 25, 2–8 C → 8).
- `DimBatch`, `DimPlant`, `DimCarrier` (with TransportMode in Title Case) and `DimShipment` (ShipmentID, SSCC18, SealNumber).
- Three junk dimensions with Y/N flags kept as text and 'None' kept as text:
  - `DimInventoryStatus`: the 6 status columns of file 04, 25 combinations in the original data.
  - `DimShipmentFlags`: 8 flag columns of file 03, 16 combinations.
  - `DimMfgProfile`: 8 status and reason columns of file 02, 101 combinations.

**Transformation rules from the Transform.OLTP sheet**
- A fact row whose medicine, batch, shipment, plant, warehouse, carrier or storage zone cannot be found is **rejected and logged** (in `etl_rejects`), not loaded against a dummy row. The "Unknown" (−1) rows exist only because the workbook uses them for the Phase 3 sensor readings.
- `DaysToExpiry` is taken from the source as it is (the sheet allows it to go negative once a lot has expired).
- Rows are rejected at ingestion when:
  - Released + Rejected is more than Actual quantity
  - YieldPct is outside 0–100
  - Labor + Material + Overhead differs from the total cost by more than 0.01
  - hours, delays, costs or freight are negative
  - DistanceMiles or TransitHours is 0 or less
  - picking accuracy is outside 0–100
  - warehouse capacity is 0 or less
  - delivery is before dispatch

  The original files pass every one of these rules (0 rows rejected). The generated files only fail on the rows we broke on purpose.

## 3. What we added, and why

| Addition | Why |
|---|---|
| `Fact_Inventory_Position` (warehouse + medicine + day) | The brief asks for **stockout risk**. A lot never "stocks out" on its own; a medicine in a warehouse does. This fact adds up the lots of a medicine and compares the stock against its demand. It is built from the lot fact, so the two always agree |
| `DaysRemainingShelfLife` on the lot fact | The brief asks us to **calculate** days remaining shelf life. We work it out from BatchExpiryDate − SnapshotDate (never below 0). A quality check confirms it matches the source DaysToExpiry on every row |
| `UsableQuantityPacks`, `ShelfLifeRemainingPct`, `ExpiryBucket`, unit cost and stock value on the lot fact | Needed by the near-expiry risk matrix (30/60/90 days) and its money-at-risk figure |
| `Region` and `WarehouseType` on DimWarehouse | The first dashboard is "regional". The region is the first part of the warehouse name (e.g. "Midwest Distribution Center" → Midwest). WH006 is the only cold chain hub |
| `LocationKey` on DimWarehouse | So a warehouse's city and state can be shown without going through a shipment. It points to the same DimLocation |
| Extra columns on DimBatch (manufacture date, release date, total shelf life, cost per pack) | Shelf-life % needs the total shelf life of the batch. Stock value needs the real cost of the batch |
| `ReleaseToReceiptDays` on Fact_Shipment | Shows how long a released batch takes to reach a warehouse |
| `ref_replenishment_policy` | SafetyStockDays, ReorderReviewCycleDays and ManufacturingLeadTimeDays from the product master, needed for safety stock and reorder point |
| `ref_medicine_price` | Price history from the master file. Used for the stock value of lots whose batch cost is missing |
| `ref_inventory_policy` | All thresholds in one small table (see section 4). They can be changed without touching any SQL |
| `agg_warehouse_daily`, `agg_fefo_monthly` | Small summary tables so dashboard queries stay fast |
| `vw_bi_*` views | One view per dashboard visual. Power BI reads their CSV exports |

## 4. How the inventory metrics are calculated

All thresholds live in `ref_inventory_policy`:

| Parameter | Value | Meaning |
|---|---|---|
| demand_window_days | 30 | Average daily demand = packs shipped in the last 30 days ÷ 30 |
| stockout_min_daily_demand | 1 | An empty shelf only counts as a stockout if the medicine still sells at least 1 pack a day there |
| overstock_cover_days | 180 | More than 180 days of stock = overstock |
| near_expiry_days | 180 | 180 days or less to expiry = near expiry. This matches the source NearExpiryFlag |
| expiry_risk_days | 90 | Stock expiring within 90 days counts as money at risk |

**Stock status** of each medicine in each warehouse, each day. The first rule that matches wins:

| Status | Rule | Stockout risk level |
|---|---|---|
| Stockout | usable stock = 0 and demand ≥ 1 pack/day | Stocked out |
| In quarantine | usable stock = 0, but some stock is still in quarantine | Low |
| Overstock (no demand) | stock on hand but nothing shipped in 30 days | Low |
| Below safety stock | usable < demand × SafetyStockDays | High |
| Below reorder point | usable < demand × (SafetyStockDays + ManufacturingLeadTimeDays + ReorderReviewCycleDays) | Medium |
| Overstock | usable > demand × 180 | Low |
| Healthy | everything else | Low |

"Usable" means closing stock minus stock in quarantine.

- Safety stock, lead time and review cycle come from the product master. The reorder point is the textbook one: cover the lead time and one review cycle, plus the safety stock.
- **Days of cover** = usable stock ÷ average daily demand.
- **Projected stockout date** = today + days of cover.
- **Shortfall** = packs needed to get back to the reorder point.
- **Excess** = packs above the overstock line, valued at batch cost.

Why the 1 pack/day floor: without it, a medicine that sold 1 pack a month ago and has nothing left shows as a "stockout". The dashboard filled up with these and hid the real ones.

**FEFO compliance %** = pick lines where the warehouse system's FEFOComplianceFlag is Y ÷ all pick lines. A pick line is one lot shipping stock on one day. We also give a pack-weighted version. We use the source flag rather than re-checking the picks ourselves, because the flag is the warehouse system's own record. Across 2023–2025 it is 96.4%.

**Near-expiry risk matrix**: every lot in stock on the latest day goes into a bucket (Expired, 0–30, 31–60, 61–90, 91–180, Over 180 days) using DaysRemainingShelfLife.
- **Money at risk** = cost value of lots expiring within 90 days.
- **Projected write-off** = packs that will not sell before they expire. It looks at the medicine's current demand and the stock queued ahead of the lot in FEFO order.

**Not used**: the master's MinimumRemainingShelfLifeDays (270 / 180 days). The warehouse data ships stock right up to its expiry date, so using this as a "can't ship any more" rule would mark stock as unusable that the data shows being shipped.

## 5. Data generation decisions

| Decision | Why |
|---|---|
| Manufacturing and delivery rows copy the same quarter one year earlier, moved forward one year, with new IDs that continue the existing sequences (MO-2026-…, B26-PLT02-…, MFG-SHP-…, WHLOT-…) | Keeps real seasonality, the same approach as Phase 1. IDs never clash |
| SSCC18 numbers get a correct GS1 check digit | They look and validate like real shipping codes |
| The warehouse file is **simulated day by day** from the stock on 31 Dec 2025, not copied | A copy would break the stock balance (Opening + In − Out = Closing) and the lot history. The simulation keeps every source rule true |
| Picking follows FEFO; a non-FEFO pick happens at each warehouse's own historical rate | The FEFO dashboard then shows realistic, slightly different scores per warehouse (94–96% in the generated quarters against 96.4% historically) |
| New lots spend 1–3 days in quarantine, then are put away | Same pattern as the original data |
| Damage, transfers, cycle counts and expiry write-offs are simulated at the original rates | Same reason |
| The 35 deliveries dated January 2026 in the original file that have no lot yet become lots in refresh 1 | That's what a warehouse would do when they arrive |
| WH006 (cold chain hub) gets bigger on 1 Apr 2026: capacity 280,000 → 340,000 packs | Real data has no capacity change, so without this SCD Type 2 on DimWarehouse is never tested. It shows up in refresh 2 |
| The master file is not regenerated in Phase 2 | Medicine prices belong to Phase 1. DimMedicine is shared, not changed here |
| A record is only published in the refresh where it is complete (e.g. a batch released in April goes in refresh 2, not 1) | A real source system can't send something that hasn't happened yet |
| The generator is deterministic (fixed seeds) | Re-running a refresh gives exactly the same file, so tests can be repeated |

## 6. Pipeline decisions

| Decision | Why |
|---|---|
| The mart loads **only rows that arrived since the last load** (a watermark on `staging.loaded_at` per table) | Refreshes take seconds instead of rebuilding everything |
| The watermark only moves after the quality checks pass (`commit_load`) | If anything fails, the next run picks up the same rows again and the dashboards keep the last good data |
| Each step runs in one DuckDB transaction | A failed step leaves nothing half-done |
| The position fact and summary tables are rebuilt from the earliest snapshot date the load touched | Their 30-day demand windows reach back in time, so they must be recalculated from there. We tested this: building incrementally over 3 loads gives exactly the same result as building everything in one go (0 rows differ) |
| SCD Type 2 dates come from the data (the first snapshot day showing the new capacity), not the day the pipeline ran | Every daily snapshot then joins to the capacity that was true on that day, however late the data arrives |
| Partitioning by SnapshotDate | Three layers. **Postgres:** `stg_warehouse` is range-partitioned by year. **DuckDB:** the lot fact is written in SnapshotDate order, so its min/max indexes skip whole dates. **Lake:** the lot fact is written as Parquet, one folder per month of SnapshotDate (`snapshot_month=YYYY-MM`), which is the partitioning in our Fact.Table sheet. Only the months a load touched are rewritten |
| Monthly rather than daily folders | Our workbook already chose month of SnapshotDateKey. Daily folders would mean about 1,300 tiny files for 136k rows; monthly gives 42 folders of a few thousand rows each, which Parquet handles much better. Fact_Shipment (month of dispatch) and Fact_Manufacturing (year of order) are written in that order inside DuckDB, since DuckDB tables have no physical partitions |
| 19 data quality checks after every load | **ERROR checks:** row and stock reconciliation staging ↔ mart, orphan keys, negative stock, stock balance, duplicates, SCD integrity, freshness. **WARN checks:** FEFO plausibility, reject rate, days-to-expiry agreement. Results go to `ops.dq_results` for the DE dashboard |
| The query layer runs 10 dashboard queries after every load and times them into `ops.query_log` | Feeds the "query metrics" DE dashboard |
| BI exports are written to a temp file and renamed | Power BI never reads a half-written file |
| Ports 8081 / 5434 / 8001 | Phase 1 and Phase 2 can run at the same time |

## 7. Known limitations

- Demand for the stock status is what the warehouse shipped, not what hospitals asked for. During a stockout, shipped demand drops to 0, so the 30-day average falls. The "1 pack/day" floor keeps real stockouts visible for about a month after the shelf empties.
- Stock value uses the batch's own cost per pack. Five original batches have no cost; these use the master's unit cost.
- Capacity utilisation is low (8–19%) because that's what the source data says: the warehouses are far from full.
