# IDA Project, Fall 2026: Pharma Cold Chain DWH + BI Pipeline

Course project for Intelligent Data Architectures (IBA Karachi).
We build an automated data warehouse and BI pipeline for a pharmaceutical cold supply chain, using Apache Airflow, PostgreSQL, DuckDB and Power BI.

## Group members

| Name | ERP | GitHub |
|---|---|---|
| Raviha Ahmed | 29116 | [raviha699](https://github.com/raviha699) |
| Aafia Farooq | 28595 | [aafiafarooq](https://github.com/aafiafarooq) |
| Namrah Binte Abbas | 27896 | [NamrahBinteAbbas](https://github.com/NamrahBinteAbbas) |

## Milestones

| Milestone | Phase | What is in it | Where |
|---|---|---|---|
| 1 | Sales and Demand Intelligence (SDI) mart, up to the query layer | Report, Excel, demo video, Airflow pipeline, oversampled data | `Milestone1/`, with the pipeline in `ida-sdi-pipeline/` (see Milestone 1 details below) |
| 2 | SDI mart with BI dashboard and refreshes | Power BI dashboard, demo video, screenshots | `Milestone2/` |
| 3 | Inventory, Expiry and Replenishment (IER) mart | Report, Excel files, star schemas, pipeline, dashboard, demo video | `Milestone3/` |
| 4 | End-to-End Traceability and Cold Chain Performance | Report, Excel, star schema, pipeline, Power BI dashboards, demo video | `Milestone4/` |

## How to run the Phase 1 pipeline

See `ida-sdi-pipeline/README.md`. In short:

1. Install Docker Desktop.
2. Put `01_master_data.csv`, `05_pharmacy_sales_data.csv` and `06_hospital_demand_data.csv` in `ida-sdi-pipeline/data/source/`.
3. From `ida-sdi-pipeline`, run `docker compose up -d`.
4. Open Airflow at http://localhost:8080 (user `airflow`, password `airflow`) and Grafana at http://localhost:3000.

The raw source files are not in the repo because the sales file is over GitHub's 100 MB limit.

---

## Milestone 1 details

### 1. Project Overview & Architecture
This repository implements the **Sales & Demand Intelligence (SDI) Data Mart** for an enterprise-level Pharmaceutical Supply Chain using **DuckDB** and **Kimball Dimensional Modeling**.

The platform unifies 3 siloed operational systems:
1. **Medicine Master Data (`01_master_data.csv`):** 63 medicines across 7 therapeutic categories.
2. **Pharmacy POS & E-commerce Sales (`05_pharmacy_sales_data.csv`):** 500,000 retail, hospital, and e-commerce transactions.
3. **Hospital Demand & Inventory Logs (`06_hospital_demand_data.csv`):** 27,216 monthly logs across 12 hospitals.

```
                      +-----------------------------+
                      | Raw Sources (01, 05, 06)   |
                      +--------------+--------------+
                                     |
                                     v
                      +-----------------------------+
                      | Staging Views & Data Quality|
                      | (stg_sales, stg_demand...)  |
                      +--------------+--------------+
                                     |
                    +----------------+----------------+
                    |                                 |
                    v                                 v
       +--------------------------+     +--------------------------+
       |   Dimension Tables (SCD) |     |       Fact Tables        |
       |--------------------------|     |--------------------------|
       | DimDate (2023-2029)      |     | Fact_Sales (500K rows)   |
       | DimMedicine (SCD 1 & 2)  |     | Fact_Hospital_Demand     |
       | DimHospital (SCD 2)      |     |  (27,216 rows)           |
       | DimPharmacy (SCD 2)      |     +-------------+------------+
       | DimLocation (Role-play)  |                   |
       +------------+-------------+                   |
                    |                                 |
                    +----------------+----------------+
                                     |
                                     v
                      +-----------------------------+
                      | Analytical BI Views (<100ms)|
                      | - vw_bi_channel_performance |
                      | - vw_bi_hospital_forecast   |
                      | - vw_bi_fast_slow_moving    |
                      +-----------------------------+
```

---

### 2. Core Deliverables & Repository Structure

| File | Type | Description |
| :--- | :--- | :--- |
| **`Milestone1/Milestone.1.SDI.DWH.Report.pdf`** | Report | Project report for Milestone 1. |
| **`Milestone1/Milestone.1.SDI.DWH.Excel.xlsx`** | Excel Workbook | DWH planning template (`ReadMe`, `Business.Req.XRay`, `OLTP.XRay`, `Transform.OLTP`, `Dim.Tables`, `Fact.Table`, `Star.Schema`, `Bus.Matrix`). |
| **`Milestone1/Milestone.1.SDI.DWH.Video.mp4`** | Video | Demo of the Milestone 1 work. |
| **`ida-sdi-pipeline/`** | Airflow pipeline | Data generator, file watcher, ingestion API, Postgres staging, DuckDB star schema and Grafana dashboards. Also used in Milestone 2. |
| **`Milestone1/oversampled_data/`** | Data | Generated data for refresh 1 and 2, with `data_dictionary.md`. |
| **`Milestone1/phase1_sdi_duckdb.sql`** | SQL Script | Complete DDL, SCD Type 1 & 2 upsert logic, sequences, validation rules, fact loading, and analytical views. |
| **`Milestone1/run_etl.py`** | Python Script | Runs the SQL script and builds the DuckDB data mart (`dwh.duckdb`). Supports `--rebuild`. |
| **`Milestone1/check_etl.py`** | Python Script | Checks financial reconciliation and foreign key integrity, runs the 3 dimensional queries and logs their timing. |
| **`Milestone1/test_queries/`** | Directory | Standalone scripts for the 3 dimensional queries (`test_query1.py`, `test_query2.py`, `test_query3.py`). |
| **`Milestone1/screenshots/`** | Directory | Terminal screenshots of the 3 queries running in DuckDB. |
| **`.gitignore`** | Config | Leaves out the 218 MB raw sales CSV, which is over GitHub's 100 MB file limit. |

---

### 3. Key Pipeline Achievements & Integrity Checks

* **Data Reconciliation:**
  * Raw Sales: **500,000** → Loaded in `Fact_Sales`: **500,000** (0 rejects).
  * Raw Demand: **27,216** → Loaded in `Fact_Hospital_Demand`: **27,216** (0 rejects).
* **Financial Reconciliation:**
  * Raw CSV Gross Sales: **\$6,038,281.59**
  * Fact Table Gross Sales: **\$6,038,281.59**
  * Variance: **\$0.00**
* **Foreign Key Integrity:** **0 orphan keys** across all dimension lookups.
* **SCD Consistency:** **0 duplicate active records** (`IsCurrent = TRUE`).
* **Channel Modeling Resolution:** Transaction-level channels (`Retail` [305,048], `Hospital` [109,192], `E-commerce` [85,760]) correctly modeled in `Fact_Sales`.

---

### 4. Analytical Query Layer & Observability (Phase 1 BI Dashboards)

All 3 core queries execute with sub-second latency in DuckDB:

| Query ID | Dashboard Name | Analytical Purpose | Execution Latency | Status |
| :--- | :--- | :--- | :---: | :---: |
| **`Q1_SDI`** | Channel Performance & MoM Growth | Evaluates revenue split, gross margin %, discount leakage, and MoM growth across Retail, Hospital, and E-commerce. | **46.80 ms** | Passed |
| **`Q2_SDI`** | Hospital Forecast vs Consumed | Evaluates forecast accuracy (MAPE %, bias) and ranks hospitals by unfulfilled demand packs. | **49.98 ms** | Passed |
| **`Q3_SDI`** | Fast vs Slow Moving Cold Chain | Multi-fact drill-across combining pharmacy sales and hospital consumption to rank fast/slow movers. | **17.33 ms** | Passed |

#### Live Execution Screenshots:

* **Query 1 (`Milestone1/test_queries/test_query1.py`): Channel Revenue Split & MoM Growth:**
  ![Query 1](Milestone1/screenshots/query1_channel_performance.jpg)

* **Query 2 (`Milestone1/test_queries/test_query2.py`): Hospital Forecast vs. Consumption & Shortages:**
  ![Query 2](Milestone1/screenshots/query2_hospital_shortages.jpg)

* **Query 3 (`Milestone1/test_queries/test_query3.py`): Multi-Fact Drill-Across Fast vs. Slow Movers:**
  ![Query 3](Milestone1/screenshots/query3_cold_chain_fast_movers.png)

---

### 5. How to Run the First Version (outside Airflow)

1. **Install Prerequisites:**
   ```bash
   pip install duckdb openpyxl
   ```

2. **Put the 3 source CSV files in `Milestone1/data/`, then run the ETL from the `Milestone1` folder:**
   ```bash
   cd Milestone1
   python run_etl.py --rebuild
   ```

3. **Run the Verification & Query Test Suite (also from `Milestone1`):**
   ```bash
   python check_etl.py
   ```
