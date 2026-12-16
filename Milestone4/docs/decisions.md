# Phase 3 – Design decisions

Intelligent Data Architectures, Fall 2026 · Pharma Cold Chain DWH + BI Pipeline
Phase 3: End-to-End Traceability & Cold Chain Performance Data Mart

This file lists every decision we made in Phase 3 and the reason for it.
The rule stays the same as in Phase 2: **anything already decided in Phase 1, Phase 2
or our Milestone 1 workbook stays as it is.** Phase 3 only adds to it.

---

## 1. Kept exactly as in Phases 1 and 2

| Item | What we kept |
|---|---|
| Tools | Docker Compose, Airflow 2.10.5 (LocalExecutor), Postgres 16 staging, DuckDB mart, FastAPI ingestion API |
| Generator | Refresh 0 = original data, 1 = Jan–Mar 2026, 2 = Apr–Jun 2026 (up to 4 = Oct–Dec). Runs every 30 min and waits while the previous refresh is still being processed |
| Batch files 01–04 | Loaded with the **same** Phase 2 loader, same validation rules, same rejected-row logging |
| Batch generator | The Phase 2 day-by-day warehouse simulation (FEFO picking, deliveries, expiry) is reused unchanged. Phase 3 only changes *when* its files are released (see 4.3) |
| Conformed dimensions | `DimDate`, `DimMedicine` (SCD Type 1 + Type 2 on ProductStatus), `DimLocation`, `DimWarehouse` (SCD Type 2 on capacity), `DimStorageZone`, `DimBatch`, `DimCarrier`, `DimShipment`: same columns, same keys, same cleaning. A Phase 2 and a Phase 3 report can be put side by side |
| Facts from Phase 2 | `Fact_Inventory_Snapshot` and `Fact_Shipment` are built exactly as in Phase 2. Phase 3 needs them to know which medicines were in which zone / truck |
| Loading pattern | Validate → `COPY` to a temp table → `INSERT … ON CONFLICT DO NOTHING`. Loading the same file twice is safe |
| Lineage | Every staging row has `batch_id`, `source_file`, `loaded_at` |
| History | Append only. Nothing in staging is truncated; facts only get new rows (or, for the accumulating snapshots, updated rows) |
| Quality gate | If an ERROR check fails the run stops before `commit_load`, so the dashboards keep the last good data. New in Phase 3: the watchers also start a run when the last load stopped at the gate, so the same rows are retried without waiting for new files |
| Rejected rows cascade | As in Phase 2, a fact row whose batch / medicine / shipment is missing is rejected and logged in `etl_rejects`, not loaded against a dummy row. So when the generator breaks a manufacturing row on purpose, that batch's delivery lines and lot snapshots are rejected too, and the truck keeps the logger limits. This is reported as a WARN check, not an error |

## 2. Following the Milestone 1 workbook

The Milestone 1 workbook designed `Fact_Sensor_Reading` (grain: one reading of one IoT
logger) with the conformed dimensions + a device dimension, and asked for dynamic range
validation against the medicine limits and an hourly thermal exposure table. We kept
every column of that design (columns 1–17 in the Fact.Table sheet) and **added** columns
after them; nothing was renamed.

| Table | Grain | Type |
|---|---|---|
| `Fact_Sensor_Reading` | one reading of one logger | transaction |
| `Fact_Thermal_Exposure_Hourly` | one logger in one clock hour | periodic snapshot |
| `Fact_Excursion_Event` | one continuous excursion of one logger | accumulating snapshot |
| `Fact_Lot_Traceability` | one warehouse lot (= one shipment line received) | accumulating snapshot |

New dimensions: `DimDevice` (one row per logger: zone or truck, reporting interval, the logger's
own alarm limits), `DimTimeOfDay` (24 hours: hour label and day part) and the junk dimension
`DimSensorStatus` (the logger's temperature / humidity / threshold breach flags, alert severity,
reading quality, late arrival flag, door open flag: one row per combination that occurs).

The design's Unknown (−1) rows are used **only** where the workbook says so: a reading whose
truck has no delivery record yet. All other missing keys are rejected and logged, as in Phase 2.

## 3. Things the data forced us to decide

### 3.1 There is no vehicle ID → "vehicle" = the truck's logger + carrier + mode
The brief talks about "in-transit vehicles" and our design has a `Dim_Vehicle`, but none of the
files has a vehicle or trailer ID. File 07 has one GPS logger per shipment
(`IOT-TRN-<shipment no>`), and file 03 has the carrier and transport mode.
So the "vehicle" in the heatmaps is that logger, labelled with the carrier and mode
(`DimDevice` + `DimShipment` + `DimCarrier`). We did **not** invent truck IDs, because any
analysis by made-up truck would be meaningless.

### 3.2 Which limits a reading is checked against (dynamic range validation)
The brief: "dynamic range validation per medicine limits". A zone or truck holds many
medicines with different limits, so:

| Reading | Limits used | `LimitSource` |
|---|---|---|
| Warehouse zone | The **strictest** limits of all medicines with stock in that zone on that day (highest min, lowest max, lowest max humidity), from `Fact_Inventory_Snapshot` | `Medicine` |
| Truck | The strictest limits of the medicines on that shipment, from `Fact_Shipment` | `Medicine` |
| Zone with no stock that day | The logger's own alarm limits (columns in file 07) | `Logger - empty zone` |
| Reading arrived before the stock / delivery file | The logger's limits for now, re-checked later | `Logger - awaiting stock data` / `Logger - awaiting delivery record` |
| Medicines in the zone can't share a range (e.g. 2–8 and 15–25 together) | The logger's limits, and a WARN check | `Logger - incompatible stock` |

Strictest = safest: if any medicine in the zone would be harmed, it counts.

**Re-checking:** sensor readings arrive every minute, but the stock file only at the end of
the quarter. When the batch pipeline loads new stock / deliveries, every reading still waiting
for them (and every reading of a zone-day or shipment that changed) is judged again, and the
exposure, excursions and traceability are rebuilt for those loggers. So the numbers always end
up based on the real medicine limits. No reading is left "pending".

### 3.3 How long a reading counts for (exposure minutes)
A logger only reports every 3 hours (zones) or 30–60 minutes (trucks). Following GDP practice,
a reading is taken to hold **until the logger's next reading**, i.e. an excursion lasts until the
first reading back in range. Two limits on that:
- a gap is capped at 2 × the logger's normal interval (`max_gap_factor`), so a logger that stops
  reporting doesn't create days of fake exposure;
- the newest reading counts for one normal interval.

The hourly table then splits each reading's time over the clock hours it covers, so a zone
has all 24 hours filled even though it reports 8 times a day. Check: the minutes in the hourly
table add up exactly to the minutes of the readings (ERROR check).

**MKT (mean kinetic temperature)** per hour is time-weighted with ΔH/R = 10,000 K (the usual
value for pharma). We store the sum of the exponential terms (`MKTSumExp`), so MKT can be
correctly combined over days, months or zones in Power BI (MKT can't be averaged).

### 3.4 What counts as an excursion and how bad it is
An excursion = consecutive out-of-range readings of one logger, per type (high temperature,
low temperature, humidity, shock). The rules are stored in `ref_cold_chain_policy`, so they can be
changed in one place:

| Type | Critical | Major | Minor |
|---|---|---|---|
| Temperature | ≥ 3 °C outside, or ≥ 3 readings in a row | ≥ 1 °C outside, or 2 readings | anything less |
| Humidity | ≥ 10 % over | ≥ 5 % over, or ≥ 3 readings | anything less |
| Shock | ≥ 3.5 g | ≥ 2.5 g | – |

Each severity has a fixed action: Critical → quarantine the stock and open a QA investigation,
Major → QA assessment against stability data before release, Minor → record and monitor.
Shocks → inspect the cargo on receipt (and quarantine damaged packs if Critical).
An excursion keeps its ID while it grows: if the next micro-batch shows the zone is still too
warm, the same event gets longer and may be escalated, it is not counted twice.

**Shocks are not cold chain breaks.** They are kept as their own excursion type (and in the
carrier dashboard as shocks per 100 shipments), but they do not change a lot's or a shipment's
cold chain status. That status only follows temperature and humidity.

### 3.5 Alerts
Major and Critical excursions are written to `ops.excursion_alerts` (and one JSON line per alert to
`data/alerts/`), which is what a notification service would read. Status: `Active` (still going),
`Ended - review`, `Superseded` (the re-check with medicine limits made it go away), or
`Historical` (found in the 2023–2025 backfill, never "sent"). The alert latency (emission →
alert) is stored, so we can show how fast an excursion is noticed.

### 3.6 Lot status (traceability)
Each lot gets one status from the worst excursion on its truck or in its zone while it was there:
`Quarantine review` (Critical), `Review required` (Major), `Minor excursion`, `Intact`, or
`Not monitored` (no logger readings at all, e.g. a cold zone without a logger). The value under
review = packs × batch cost.

### 3.7 OTIF and freight are per shipment line in the source
Freight cost is per shipment line, and for 11 shipments the lines disagree on OTIF. We keep the
line grain in `Fact_Shipment` (as in Phase 2) and in the carrier view a **shipment is OTIF only if
every line is**. Freight efficiency is shown two ways: cost per pack and cost per 1,000
pack-miles (so long lanes aren't punished).

### 3.8 One mart, two pipelines
Sensor readings are a stream, files 01–04 are batches. They are two DAGs with their own
watermark (`etl_watermark.pipeline`) but **one** DuckDB file, so the traceability joins work.
DuckDB allows one writer, so every task that opens it uses the Airflow pool `cc_duckdb`
(1 slot) and `connect()` waits and retries if the file is busy.

### 3.9 Tables without a PRIMARY KEY constraint
DuckDB can't delete and re-insert the same key inside one transaction. The small tables we rebuild
in full each load (`Fact_Lot_Traceability`, `agg_zone_stock_daily`, `agg_shipment_cargo`,
`ref_medicine_storage`) therefore have no PK constraint; uniqueness is an ERROR check in
`quality.py` instead.

### 3.10 Timestamps
All times are stored in UTC (the source is UTC). DuckDB sessions run with `TimeZone = 'UTC'`.

## 4. How the data is generated and streamed

### 4.1 Sensor readings
`generate_iot.py` makes the readings of the new quarter in the same style as file 07:
- **zone loggers (24):** the same quarter one year earlier is repeated a year later on the same
  3-hour grid, with small random noise (±0.15 °C, ±0.5 humidity points) and the battery 0.67
  points lower (the yearly drain we measured). The logger's breach flags are recalculated with
  the rules we measured on the history (outside its limits = breach, 3 °C or more = Critical);
- **truck loggers:** every shipment on the road during the quarter gets one logger
  (`IOT-TRN-<shipment no>`). Its trip is copied from a real trip on the same lane, transport mode
  and cold chain type: readings from dispatch to dispatch + TransitHours at the template's
  interval (30 or 60 min), with its GPS track (moved to end at the warehouse), temperature
  (±0.3 °C), humidity, shocks and door openings. This includes the 30 January 2026 shipments that
  are already in file 03 but had no readings yet;
- **arrival time:** event time + the template's network delay, so about 1.6% of readings arrive
  late, as in the history. Reading IDs continue after IOTR-0000293425.
- Everything is seeded, so the same refresh always gives the same readings.

### 4.2 Simulated events (so the dashboards have something to show)
- Refresh 1: a **cooling failure** in the ambient zone with the most stock, 17 Feb 2026 06:00–15:00
  (up to 29 °C) → Critical excursion, quarantine review for the lots in that zone.
- Refresh 2: a **reefer failure** on the first refrigerated 2–8 °C road shipment of May 2026, 10 h
  into the trip (up to 11 °C) → Critical in-transit excursion.

### 4.3 Release order
The quarter's readings go to an outbox. The producer DAG sends them in time order, 72 hours of
sensor time per minute, as micro-batch files (each row stamped with `EmittedAtUTC`). The
quarter's batch files (02, 03, 04) are only released **after** the last slice, because in reality
the warehouse/delivery extract comes at the end of the period. This is exactly the situation
3.2 handles: the readings are first judged on logger limits, then re-judged when the extract
arrives.

### 4.4 Bad data on purpose
About 0.2% of generated readings are broken (empty DeviceID, impossible timestamp, 999.9 °C,
empty temperature) and about 0.1% are sent twice. Validation rejects the broken ones with a
reason (`ops.rejected_rows`), and the duplicates are dropped by the primary key. Both are
counted in `ops.stream_batch_log` (malformed / duplicate).

## 5. Streaming metrics
Per micro-batch in `ops.stream_batch_log`:
- **throughput** = rows loaded ÷ load seconds (events/sec);
- **latency** = time the row reached staging − `EmittedAtUTC` (avg and max), plus the
  emission → mart latency once the mart load is done;
- **malformed**, **duplicate** and **late** (> 5 min between event and ingestion) row counts.
`de_stream_metrics.csv` sums these per refresh for the DE dashboard.

## 6. Storage and query metrics
Same as Phase 2: row counts, MB and date coverage of staging (per partition), mart tables and
the Parquet lake (`ops.storage_metrics`), and 12 timed dashboard queries (`ops.query_log`).
Staging `stg_iot` is partitioned by month of the event time; the lake is partitioned by
`event_month`.
