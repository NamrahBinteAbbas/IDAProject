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

## Pages (6)

Every page has the same layout: a menu, a row of filters, five key numbers and three or four visuals.
Filters that appear on more than one page (date, region, warehouse, carrier) carry over between pages.
In Power BI Desktop, hold Ctrl while clicking a menu button.

### Business dashboards
| # | Page | Filters | What it shows |
|---|---|---|---|
| 1 | **Overview** | Date, Region, Warehouse, Carrier, Severity | 1,442 excursions (473 critical), about $21M value at risk, excursions per month, value at risk by region and the excursion log with the action required. |
| 2 | **Live Heatmaps** | Region, Warehouse, Carrier, Zone type, Temperature / Humidity | Last 48 hours for every zone and truck logger, storage zones by quarter and trucks by year (% of time out of range). |
| 3 | **Carrier OTIF** | Date, Carrier, Transport mode, Region, Cargo type | On time in full by quarter and by carrier, freight cost per pack, and a lane scorecard. |
| 4 | **Lot Traceability** | Date, Region, Carrier, Cold chain status, Product type | Every lot from batch to plant, carrier, warehouse and zone, with its cold chain status and value under review. |

### Data engineering dashboards
| # | Page | Filters | What it shows |
|---|---|---|---|
| 5 | **DE Ingestion** | Stream refresh, Stream batch type, File refresh, Source file | Streaming throughput and latency per micro-batch, and load time per source file for each refresh. |
| 6 | **DE Storage & Queries** | Storage layer, Benchmark run, Dashboard | Rows and size of staging, mart and lake, query times per dashboard and visual, and the data quality pass rate. |

## Measures worth knowing
- `% Time Out of Range` and `MKT (C)` are computed from minute totals and the MKT exponent sum,
  never averaged, so they stay correct for any filter (as `DASHBOARDS_START_HERE.md` asks).
- `OTIF %` = OTIF shipments ÷ shipments (computed per shipment, not averaged per month).
- Heatmap colours come from colour measures (`Zone Heat Colour`, `Transit Temp Colour`,
  `Live Cell Colour`, `OTIF Colour`) so they update on refresh.

## Rebuilding from scratch (optional)
`python build_phase3_pbip.py [path\to\data\bi_exports]` regenerates the project. If Power BI has
saved the project since, **delete the `IER_Phase3_Dashboards.Report` and `.SemanticModel` folders
first**. Rebuilding throws away any edits made in Power BI Desktop.
