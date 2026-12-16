# Building the Phase 3 dashboards – start here

All the data the dashboards need is already in **`data/bi_exports`**. It comes from a full test
run of the pipeline: the original data plus both refreshes (sensor data up to **30 Jun 2026**).
You can open Power BI straight away. **No Docker needed** to build the dashboards.

(Docker is only needed to run the pipeline live, e.g. for the demo. See `README.md`. When the
pipeline runs it rewrites these same files with the same columns, so dashboards built now
keep working: just click **Refresh** in Power BI.)

## 1. Load the files into Power BI
1. Power BI Desktop → **Get data → Text/CSV** → pick a file from `data/bi_exports` → **Load**.
   Repeat for each file you need (list below).
2. For the full hourly zone history: **Get data → Parquet** → `bi_zone_heatmap_hourly_full.parquet`
   (735k rows; only needed if you want hourly detail older than 90 days).
3. All times are **UTC**. Check that date columns came in as Date / Date-time (Transform data → change type).
4. You don't need relationships between most files: each one is already a ready, flat table for one
   dashboard. If you want one date slicer across pages, make a date table and join it on
   `EventDate` / `DispatchDate` / `StartDate`.

## 2. Which file feeds which dashboard

### Dashboard 1 – Live temperature / humidity excursion heatmaps
| What to show | File | Tips |
|---|---|---|
| **Zone heatmap** (zones × hour or day) | `bi_zone_heatmap_daily.csv` (full history by day), `bi_zone_heatmap_hourly_last90d.csv` (last 90 days by hour) | Matrix visual: rows `ZoneLabel`, columns `HourLabel` or `EventDate`, values `% time out of range` (measure below). Conditional formatting → background colour. Slicers: `Region`, `ZoneType`, `YearMonth` |
| **In-transit heatmap** (trucks) | `bi_transit_heatmap_hourly.csv` | Matrix: rows `CarrierName` (or `Lane`), columns `HourOfTrip`, values minutes out of range. `VehicleLoggerID` = the truck's logger |
| **Live status of every logger** | `live/live_device_status.csv` | Table or map (`Latitude`, `Longitude`), colour by `CurrentStatus`. Cards: loggers in excursion, open excursions |
| **Last 48 hours heatmap** | `live/live_heatmap.csv` | Matrix: rows `AssetLabel`, columns `HourLabel` (sort by `HoursAgo`), colour by `ExposureStatus` |
| **Excursion list / drill-through** | `bi_excursion_events.csv` | Bar by `Severity` and `ExcursionType`; table with `ActionRequired`, `PacksAtRisk`, `ValueAtRiskUSD` |
| **Open alerts** | `live/live_open_alerts.csv` | Table sorted by `raised_at` |

### Dashboard 2 – Carrier OTIF & freight cost efficiency
| What to show | File | Tips |
|---|---|---|
| OTIF % and cost per carrier, trend by month | `bi_carrier_otif_monthly.csv` | Line chart: `DispatchMonth` × OTIF % per `CarrierName`. Use the measures below, **not** an average of `OTIFPct` |
| Lane × carrier scorecard | `bi_lane_performance.csv` | Matrix: `Lane` × `CarrierName` |
| Shipment detail / drill-through | `bi_shipment_cold_chain.csv` | One row per shipment: OTIF, freight, transit temps, shocks, `ColdChainStatus` |

### Traceability (supporting page)
| What to show | File |
|---|---|
| Lot journey batch → plant → carrier → truck → zone, status and value under review | `bi_lot_traceability.csv` (one row per lot; `ColdChainStatus`, `ValueUnderReviewUSD`) |

### DE dashboards (stream / ingestion / storage / queries)
| What to show | File |
|---|---|
| Stream throughput, latency, malformed rows per micro-batch | `de_stream_batch_log.csv` (`throughput_eps`, `latency_avg_sec`, `rows_malformed`, `rows_duplicate`), summary in `de_stream_metrics.csv` |
| Batch file loads | `de_batch_load_log.csv` |
| Why rows were rejected | `de_rejected_rows_summary.csv` |
| Storage (rows, MB per table / layer) | `de_storage_metrics.csv` (`layer` = staging / mart / lake) |
| Query speed | `de_query_log.csv` (`duration_ms` per `query_id`) |
| Data quality checks | `de_dq_results.csv` |
| Pipeline steps and timings | `de_transform_log.csv` |
| Generated data per refresh | `de_generation_log.csv` |
| Alerts history | `de_excursion_alerts.csv` |
| "Data as of" card | `bi_refresh_info.csv` (`LatestSensorTimeUTC` etc.) |

## 3. Measures to create (Power BI → New measure)
Use these instead of averaging the % columns, so totals stay correct when you filter.

```
% Time Out of Range = DIVIDE(SUM('bi_zone_heatmap_daily'[MinutesOutOfRange]), SUM('bi_zone_heatmap_daily'[MinutesMonitored]))

MKT (C) = 10000 / -LN( DIVIDE(SUM('bi_zone_heatmap_daily'[MKTSumExp]), SUM('bi_zone_heatmap_daily'[MinutesMonitored])) ) - 273.15

OTIF % = DIVIDE(SUM('bi_carrier_otif_monthly'[OTIFShipments]), SUM('bi_carrier_otif_monthly'[Shipments]))

Freight per Pack = DIVIDE(SUM('bi_carrier_otif_monthly'[FreightCostUSD]), SUM('bi_carrier_otif_monthly'[ShippedPacks]))

Cost per 1000 Pack-Miles = DIVIDE(SUM('bi_carrier_otif_monthly'[FreightCostUSD]) * 1000, SUM('bi_carrier_otif_monthly'[PackMiles]))

Shocks per 100 Shipments = DIVIDE(SUM('bi_carrier_otif_monthly'[ShockEvents]) * 100, SUM('bi_carrier_otif_monthly'[MonitoredShipments]))
```
The same `% Time Out of Range` / `MKT` formulas work on the hourly zone file (it has the same columns).
MKT must never be averaged; the formula above combines it correctly over any period.

## 4. Things worth showing in the demo
- **17 Feb 2026, zone WH004-AMB-02**: simulated cooling failure. Critical excursion, peak 29.1 °C vs a 25 °C limit,
  13,575 packs / about $78.6k at risk.
- **May 2026, shipment MFG-SHP-0000988**: simulated reefer failure on a refrigerated truck. Critical, peak 11.2 °C vs 8 °C,
  7,217 packs / about $106k at risk.
- `LimitSource` shows which limits a reading was judged against (`Medicine` = the medicines actually in the zone / on the truck).
- `ColdChainStatus` values: Intact, Minor excursion, Review required, Quarantine review, Not monitored.

## 5. Where to read more
- `README.md`: how to run the whole pipeline
- `docs/decisions.md`: why every rule is the way it is (severity, exposure minutes, "vehicle", OTIF per shipment...)
- `docs/star_schema_phase3.png` and `docs/Phase3.ColdChain.DWH.Excel.xlsx`: the data model
