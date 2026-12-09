# NYC Mobility Lakehouse

Fleet operations analytics on **80.9 million NYC taxi trips** (2023-2024), built as a Databricks lakehouse that combines a public trip feed, on-prem SQL Server master data and an SAP billing extract.

[![ci](https://github.com/AlyDk/nyc-mobility-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/AlyDk/nyc-mobility-lakehouse/actions/workflows/ci.yml)
[![docs](https://github.com/AlyDk/nyc-mobility-lakehouse/actions/workflows/docs.yml/badge.svg)](https://alydk.github.io/nyc-mobility-lakehouse/)

**dbt docs and lineage:** https://alydk.github.io/nyc-mobility-lakehouse/

**Stack:** Databricks (Spark, Delta Lake, Unity Catalog, Auto Loader, Workflows, Asset Bundles), dbt-databricks, SQL Server 2025, Azure SQL Database, T-SQL, Python, Dagster, GitHub Actions, Power BI.

## Business questions
- Where and when is demand highest (zone, hour, weekday)?
- What does a trip and an hour earn, and how do tips and surcharges behave?
- How do airport trips and Flex Fare (upfront price) trips differ?
- What do corporate accounts generate, and does SAP billing match the trips behind it?
- How trustworthy is the data, and what was excluded and why?

## The dashboard

![Executive overview](docs/dashboard/01_executive.png)

Six pages, each answering one business question and ending with a "so what". Every chart title is a DAX measure that states the finding for the current filters. Full PDF: [nyc_mobility_dashboard.pdf](docs/dashboard/nyc_mobility_dashboard.pdf).

| Page | Question | Finding (2023-2024, all services) |
|---|---|---|
| [Executive overview](docs/dashboard/01_executive.png) | Is the business growing, and where does the money come from? | 2024 trips +6.3% vs 2023, revenue per trip -0.9%. Airports are 10.6% of trips but 28.9% of revenue. |
| [Demand and zones](docs/dashboard/02_demand.png) | Where and when do people take taxis? | JFK Airport is the busiest pickup zone; the top 10 zones carry 38% of trips; Manhattan is 88% of pickups; demand peaks at 18:00. |
| [Revenue and pricing](docs/dashboard/03_revenue.png) | What does a trip earn, and which segments pay more? | $28.70 per trip; an airport trip earns $78 vs $23 in the city; card tips average 22.2% of fare; Flex Fare is 6.0% of trips. |
| [Operations and utilisation](docs/dashboard/04_operations.png) | How fast do cars move, and when is driving time worth most? | Speed falls to 10.1 mph at 17:00 vs 21.9 mph at 05:00; revenue per driving hour peaks at $134 around 05:00. |
| [Data quality and freshness](docs/dashboard/05_data_quality.png) | Can the numbers be trusted? | 96.72% of 80.9M loaded trips pass every rule; 48 of 48 monthly loads reconcile source to target; the top issue is zero distance. |
| [How to read this dashboard](docs/dashboard/06_how_to_read.png) | Definitions and navigation | |

A hidden **Zone detail** page is reached by right-click, Drill through, on any zone.

## Architecture

```mermaid
flowchart LR
  TLC[NYC TLC monthly Parquet] --> B[Bronze Delta]
  SQL[SQL Server 2025 / Azure SQL<br/>T-SQL master data] -->|Python extract<br/>orchestrated by Dagster| L[Landing volume]
  SAP[SAP SD extract<br/>synthetic CSV] --> L
  L -->|Auto Loader / full reload| B
  B --> S[Silver Delta<br/>trips: DQ flags, MERGE incremental<br/>vendors: SCD Type 2]
  S --> G[Gold dbt<br/>star schema, 32 tests]
  G --> PBI[Power BI<br/>import star schema, 6 pages]
```

Orchestration: **Dagster** (on-prem) extracts SQL Server, then triggers the **Databricks job** (8 tasks: 5 Bronze loads in parallel, 2 Silver, dbt Gold).

![Pipeline run](docs/screenshots/pipeline_run.png)

## Data volumes

| Layer | Table | Rows |
|---|---|---|
| Bronze | `bronze.yellow_trips` | 79,479,946 |
| Bronze | `bronze.green_trips` | 1,447,278 |
| Silver | `silver.trips` | 80,927,217 |
| Gold | `gold.fct_trips` (valid trips) | 78,270,141 |
| Gold | `gold.agg_trips_zone_hour` (Power BI grain) | 5,528,650 |
| Gold | `gold.fct_billing_items` (SAP invoices) | 2,880 items, 960 invoices |

## Engineering highlights

**Lakehouse**
- **Schema drift:** source files change column case and types between years; Bronze normalises them to one schema.
- **Idempotent loads:** each month is replaced with Delta `replaceWhere` and logged in `ops.ingest_manifest`; re-running a month never duplicates.
- **Incremental Silver:** only changed months are processed with `MERGE`. Reloading one month updated 2,964,624 rows, inserted 0, deleted 0.
- **Quality by flagging, not deleting:** invalid rows keep a `dq_flags` array, so Silver always reconciles to Bronze.
- **Reconciliation tests:** fact equals valid Silver trips; aggregate equals fact to the cent. This caught a $0.01 floating-point drift across 78M rows, fixed with `DECIMAL`.

**SQL Server and Azure SQL (T-SQL)**
- Database-neutral scripts deployed to **SQL Server 2025** and **Azure SQL Database** with `sqlcmd`.
- `ref.usp_set_vendor_fee`: validated (`THROW`), transactional (`XACT_ABORT`, `TRY/CATCH`, `UPDLOCK`) and audited into `ref.vendor_change_log`.
- Extract views are the stable contract the lakehouse reads.

**On-prem to cloud, with history**
- Python extracts the views to timestamped Parquet snapshots; **Auto Loader** ingests each file exactly once.
- `silver.dim_vendor_scd2`: **SCD Type 2** with Delta `MERGE` (close the changed row, insert the new version, close missing vendors) and a watermark so reruns only apply new snapshots.

**SAP (synthetic extract, real conventions)**
- Simulated SAP SD extract: `KNA1` customers, `MARA`/`MAKT` materials, `VBRK`/`VBRP` billing documents, with client `MANDT`, zero-padded keys, `YYYYMMDD` dates and semicolon CSV.
- dbt staging converts SAP formats; Gold adds `dim_customer`, `dim_material`, `fct_billing_items`.
- Tests prove every invoice header equals its items, and **SAP billing equals the corporate trips it was billed from, to the cent** ($71,543,629.15, 2,904,075 trips).

**Power BI (PBIP in Git)**
- Saved as a Power BI Project: the semantic model is TMDL and the report is PBIR JSON, so every change is reviewable in a diff.
- Import-mode star schema on the Gold layer: `agg_trips_zone_hour` (5.5M rows) with date, zone and payment type dimensions; SAP billing fact with customer, material and date; DQ and freshness report tables. Six single-direction relationships, auto date/time off, `dim_date` marked as the date table.
- `_Measures` table with 40+ measures in display folders, each with a description; implicit measures disabled; a `Time Calc` calculation group (Current, PY, YoY, YoY %, YTD).
- Narrative measures write the chart titles and takeaways, so the text stays true when filters change.
- Performance Analyzer (all visuals on two pages): slowest visual 290 ms, median 203 ms, no DAX query above 15 ms. The 5.5M-row aggregate instead of the 78M-row fact is what keeps it fast.

**Orchestration, CI, docs**
- Databricks Asset Bundle defines the job as code; monthly schedule (paused).
- Dagster assets: `sqlserver_snapshots` → `lakehouse_refresh` (triggers the job, fails on any non-success).
- CI validates the bundle, parses dbt and blocks data files; dbt docs publish automatically.

![Dagster lineage](docs/screenshots/dagster_lineage.png)

![dbt lineage](docs/screenshots/dbt_lineage.png)

## Data quality findings

| Rule | Yellow | Green | Treatment |
|---|---|---|---|
| Negative fare or total | 1,117,350 | 4,437 | Invalid |
| Zero distance | 1,549,760 | 74,068 | Invalid |
| Distance over 200 miles | 2,131 | 802 | Invalid |
| Drop-off not after pickup | 29,079 | 1,695 | Invalid |
| Duration over 24 hours | 442 | 0 | Invalid |
| Pickup outside the file's month | 1,150 | 305 | Invalid |
| Passenger count 0 | 984,359 | 12,936 | Flag only |
| Unknown zone (264/265) | 1,059,251 | 18,203 | Flag only |
| Exact duplicates | 7 | 0 | Removed |

**Finding:** 5.4M yellow trips have no passenger count. They are exactly the trips with payment type 0, which the TLC data dictionary (March 2025) defines as **Flex Fare** (app-based upfront price). They are valid trips and are marked `is_flex_fare`.

## What is real and what is synthetic
- **Real:** all trip data (NYC TLC public trip records) and the TLC zone, vendor and rate code reference values.
- **Synthetic:** vendor platform fees and their change history (to demonstrate SCD2), and the SAP extract (corporate customers and invoices, derived from real trips by a documented rule). No real SAP system was used.

## Repository layout
- `databricks/` Bronze and Silver notebooks (source format)
- `dbt/` Gold models, tests and docs
- `sqlserver/` T-SQL for SQL Server and Azure SQL
- `scripts/` SQL Server extract
- `orchestration/` Dagster definitions
- `sap/` SAP SD extract simulator
- `powerbi/` Power BI project (TMDL semantic model, PBIR report)
- `docs/dashboard/` dashboard PDF, page images, Performance Analyzer export
- `databricks.yml` Databricks Asset Bundle (job definition)
- `.github/workflows/` CI and docs publishing

## Run it yourself
1. Databricks Free Edition workspace, Databricks CLI, Python 3.12, SQL Server (or Azure SQL).
2. Set `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_HTTP_PATH`.
3. Run `databricks/00_setup.sql` once. Deploy SQL Server objects: `sqlserver/00` (on-prem only), then `01` and `02` with `sqlcmd -d <database> -i <file>`.
4. Initial history: run `10_bronze_ingest` with `start_month=2023-01`, `end_month=2024-12` for each service; run `sap/generate_sap_extract` once.
5. `databricks bundle deploy`, then either `databricks bundle run nyc_mobility_pipeline` or `dagster dev -f orchestration/dagster_pipeline.py` and materialize all.
6. Open `powerbi/nyc_mobility.pbip` in Power BI Desktop, enter a Databricks personal access token when asked, and Refresh.

## Handover notes
- **Refresh:** the Databricks job runs monthly (schedule paused in this demo). After it succeeds, refresh the Power BI model; the Data quality page shows the last load time and whether every month reconciled.
- **Adding a month:** run the job with `start_month` and `end_month` set to that month. Loads are idempotent, so a rerun replaces the month instead of duplicating it.
- **Changing a rule:** data quality rules live in `databricks/20_silver_trips.py`; the reconciliation tests in `dbt/tests/` fail if Gold stops matching Silver.
- **Known limits:** idle time between trips is not in TLC data, so utilisation is measured per driving hour, not per shift. Cash tips are not recorded. Corporate billing is synthetic.
- **Not included:** row-level security (no real audience to secure), a published Power BI service workspace, mobile layout, bookmarks and field parameters.
