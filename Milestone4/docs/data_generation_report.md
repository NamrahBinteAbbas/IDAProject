# Data Generation & Ingestion Report: Phase 3 (Cold Chain Data Mart)

<p style="text-align:center;margin-top:0">Intelligent Data Architectures, Fall 2026<br>Pharma Cold Chain DWH + BI Pipeline · End-to-End Traceability &amp; Cold Chain Performance</p>

## 1. Goal

Phase 3 uses the IoT sensor stream (07) together with deliveries (03) and the daily warehouse snapshot (04). The original data ends on 31 Dec 2025: 293,425 readings from 891 loggers (24 warehouse zones, 867 truck GPS loggers). To show a live pipeline the readings must keep arriving **as a stream**, while 03 and 04 keep arriving as batch extracts. Each refresh only adds rows.

## 2. Generation logic

| Rule | Why |
|---|---|
| Same refresh periods as Phases 1–2: R1 = Jan–Mar 2026, R2 = Apr–Jun 2026. Runs automatically every 30 min, waits while the previous refresh is still on its way, stops after 2 refreshes (Airflow Variable) | The brief asks for at least 2 refreshes; stream and batch data describe the same weeks |
| **Zone loggers:** the same quarter one year earlier is repeated on the same 3-hour grid, ±0.15 °C / ±0.5 %RH noise, battery 0.67 points lower. Breach flags recalculated with the logger rules measured on the history | Keeps the seasonality and the behaviour of each zone |
| **Truck loggers:** every shipment on the road gets a logger; its trip is copied from a real trip on the same lane, mode and cold chain type (interval, GPS track ending at the warehouse, temperature ±0.3 °C, shocks, doors) | Realistic trips without inventing routes. Includes the 30 January 2026 shipments already in file 03 |
| Arrival time = event time + the template's network delay (~1.6% late) | Same lateness as the history |
| Batch files 02/03/04 made by the Phase 2 generator (FEFO day-by-day simulation), unchanged | Stock and deliveries stay consistent with Phase 2 |
| **Release order:** a producer DAG sends the readings in time order, 72 sensor hours per minute, as micro-batch files with `EmittedAtUTC`. The quarter's batch extracts are held back until the last slice is sent | A warehouse / delivery extract arrives at the end of the period; the stream does not wait for it |
| Two simulated events: R1 cooling failure in the zone with the most stock (17 Feb 2026, 06:00–15:00); R2 reefer failure on the first refrigerated cold shipment of May 2026, 10 h into the trip | The history has almost only one-reading excursions and none in transit |
| ~0.2% broken readings (empty DeviceID, impossible timestamp, 999.9 °C fault code, empty temperature) and ~0.1% resends | Proves validation and de-duplication work |

## 3. Data generated (statistics)

| Source | Original 2023–2025 | R1 Jan–Mar 2026 | R2 Apr–Jun 2026 |
|---|---|---|---|
| Sensor readings (zone + truck) | 293,425 | 26,352 (17,299 + 9,053) | 22,250 (17,486 + 4,764) |
| – loaded / malformed / duplicate | 293,425 / 0 / 0 | 26,274 / 52 / 26 | 22,184 / 44 / 22 |
| – arrived > 5 min late | 4,632 (1.58%) | 450 (1.71%) | 327 (1.47%) |
| Micro-batch files | 36 monthly backfill files | 30 | 31 |
| Delivery lines / warehouse lot-days | 999 / 112,184 | 75 / 12,861 | 52 / 11,070 |

**Does the new data look like the old data?** Average zone temperature Q1 2025 → R1: 12.92 → 12.92 °C, readings out of range 0.43% → 0.46%; Q2 2025 → R2: 14.38 → 14.37 °C. Average truck shock: 0.166 g history → 0.165 g new trips.

**Excursions found (Critical / Major / Minor):**

| | High temp | Low temp | Humidity | Shock |
|---|---|---|---|---|
| Original | 203 / 246 / 95 | 38 / 99 / 97 | 0 / 28 / 108 | 167 / 153 / – |
| R1 | 20 / 25 / 6 | 3 / 10 / 12 | 0 / 2 / 10 | 18 / 18 / – |
| R2 | 15 / 21 / 9 | 3 / 7 / 4 | 1 / 2 / 10 | 5 / 7 / – |

The simulated events were found as intended: the R1 cooling failure (WH004-AMB-02) as a Critical excursion of 4 readings, peak 29.1 °C against a 25 °C limit, 2 lots / 13,575 packs / $78,598 at risk; the R2 reefer failure (MFG-SHP-0000988) as a Critical excursion of 6 readings, peak 11.2 °C against 8 °C, 7,217 packs / $106,472 at risk. Both raised an alert in the micro-batch that delivered them.

## 4. Ingestion method

1. **Stream:** micro-batch files arrive in `data/stream/incoming` from the producer DAG or the API (`POST /stream/iot`). The stream pipeline (every minute) validates each file, rejects broken rows with a reason (`ops.rejected_rows`), and inserts the rest into `staging.stg_iot` (partitioned by month) with `INSERT … ON CONFLICT DO NOTHING`, so resends are counted, not loaded twice.
2. **Batch:** files 01–04 arrive in `data/incoming` (generator or `POST /ingest/{source}`); a file watcher in the batch pipeline (every 5 minutes) loads them with the Phase 2 loader.
3. Each pipeline then moves only the new staging rows (own watermark) into the DuckDB mart, checks every reading against the limits of the medicines in the zone that day / on the truck, re-checks waiting readings when the batch data arrives, builds the hourly exposure, excursions and lot traceability, runs the quality checks, and publishes alerts, the Parquet lake and the BI files.

**Stream metrics** (`ops.stream_batch_log`, per micro-batch): average throughput ~13,500 readings/s for live files and ~23,400 for backfill files; emission → staging latency 0.05–0.06 s on average (max 0.11 s). On the test machine the mart was loaded 0.6–0.8 s after emission; under Airflow the one-minute schedule adds up to a minute. Malformed share: 0.20%. All 12 dashboard queries run in 16–68 ms.
