# Phase 3 Power BI dashboards – guide

**Files (this folder)**

| File | What it is |
|---|---|
| `IER_Phase3_Dashboards.pbix` | Ready to open: report + data already loaded. Easiest for the demo and for sharing. |
| `IER_Phase3_Dashboards.pbip` (+ `.Report`, `.SemanticModel` folders) | Same report as a Power BI Project, for Git. |
| `build_phase3_pbip.py` | Script that generated the project from `data/bi_exports` (see "Rebuilding" below). |

All pages read the CSV files in `data/bi_exports` (and `data/bi_exports/live`) through one
Power BI parameter, **ExportFolder**.

## Opening it on another laptop
1. Open the `.pbix` (or `.pbip`).
2. **Transform data → Edit parameters → ExportFolder** → paste the full path of *your*
   `projectida_phase3\data\bi_exports\` folder (keep the trailing `\`) → OK → **Apply changes**.
3. Click **Refresh**. When the pipeline runs (refresh 1 and refresh 2) it rewrites the same
   CSVs, so in the demo you just click **Refresh** again and the dashboards change.

## Pages (13) and the story each tells

Every page has a navy header, a "data as of" stamp (latest sensor time + when the mart was
loaded), a row of slicers and a row of KPI cards. Region, Warehouse, Carrier and Transport
mode slicers are put in sync groups across pages (View → Sync slicers to check or change).
The date range slicers are per page.

### Business dashboards (Traceability & IoT telemetry mart)
| # | Page | Slicers | Story |
|---|---|---|---|
| 1 | **Cold Chain Overview** | Date, Region, Warehouse, Carrier, Severity, Location | One screen summary: 1,442 excursions (473 critical), about $21M value at risk, zone time out of range, carrier OTIF and lots needing QA review. |
| 2 | **Live Excursion Monitor** | Asset type, Region, Warehouse, Carrier, Logger connection, Current status | Last 48 h heatmap for every active zone and truck logger (green in range, purple shock, cyan humidity, red temperature). Open alerts and logger health. Uses the `live/` files the stream pipeline rewrites every minute. |
| 3 | **Zone Heatmap (History)** | Date, Region, Warehouse, Zone type, Zone, Heatmap measure (Temperature / Humidity) | Zone x month heatmap of % monitored time out of range. Shows MKT for cold vs ambient zones and hours out of range by region. Look at WH004-AMB-02 in Feb 2026 (simulated cooling failure). |
| 4 | **Zone Heatmap (Hour of Day)** | Date, Region, Warehouse, Zone type, Day of week, Heatmap measure | Last 90 days by hour of day. Shows which zones drift at which hours (door openings, shift changes). |
| 5 | **In-Transit Heatmap** | Date, Carrier, Transport mode, Lane, Cargo type, Region | Carrier x hours-into-trip temperature heatmap and lane x hour shock heatmap. Shocks per 1,000 trip hours by carrier. Look at the May 2026 reefer failure (MFG-SHP-0000988). |
| 6 | **Excursions & Value at Risk** | Date, Region, Carrier, Severity, Type, Where, Ongoing/ended | Excursions by type, severity and start hour. Value at risk by warehouse and the full excursion log with the QA action required. |
| 7 | **Carrier OTIF & Freight Cost** | Date, Carrier, Transport mode, Region, Lane, Cargo type | OTIF / on-time / in-full per shipment, freight per pack, cost per 1,000 pack-miles, shocks per 100 shipments. Includes a lane scorecard (OTIF coloured) and the reasons shipments missed OTIF. |
| 8 | **Lot Traceability** | Stocked date, Region, Warehouse, Carrier, Cold chain status, Product type, Therapeutic class | Every lot traced batch → plant → carrier → truck → zone with its cold chain status. Shows value under review by medicine. |

### Data engineering dashboards
| # | Page | Slicers | Metrics |
|---|---|---|---|
| 9 | **DE: Streaming Ingestion** | Refresh, Batch type, Status | Throughput (events/s) per micro-batch (the recommended line chart), latency to staging and to mart, malformed / duplicate rows, rejection reasons. |
| 10 | **DE: Batch Ingestion** | Refresh, Source file, Status | Load duration per source file (the recommended horizontal bar), rows read/loaded/rejected, batch success rate, load speed. |
| 11 | **DE: Storage & Staging** | Layer, Object kind, Source domain | Rows in staging / mart / lake, Postgres / DuckDB / Parquet MB, date coverage. Storage breakdown donut by source domain and footprint growth at every capture. |
| 12 | **DE: Query Layer** | Benchmark run, Dashboard, Status | Average execution time per dashboard widget (the recommended column chart), slowest query, error rate, % under 1 s. |
| 13 | **DE: Quality, Alerts & Refreshes** | Refresh, Pipeline, DQ severity, Alert raised by | Rows generated per refresh (R0 / R1 / R2), time per transformation step, DQ checks and pass rate, alert latency. |

## Measures worth knowing
- `% Time Out of Range` and `MKT (C)` are computed from minute totals and the MKT exponent sum,
  never averaged, so they stay correct for any filter (as `DASHBOARDS_START_HERE.md` asks).
- `OTIF %` = OTIF shipments ÷ shipments (computed per shipment, not averaged per month).
- Heatmap colours come from colour measures (`Zone Heat Colour`, `Transit Temp Colour`,
  `Shock Colour`, `Live Cell Colour`, `OTIF Colour`) so they update on refresh.

## Rebuilding from scratch (optional)
`python build_phase3_pbip.py [path\to\data\bi_exports]` regenerates the project.
Power BI saved the project in its newer report format, so **delete the
`IER_Phase3_Dashboards.Report` and `.SemanticModel` folders first**. Note that rebuilding
throws away any edits made in Power BI Desktop.
