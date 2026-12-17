# NYC Taxi Analytics on Databricks

An incremental Spark pipeline that turns NYC taxi CSV batches into validated, governed analytics tables on Databricks.

## Overview

This project demonstrates a small medallion pipeline using Lakeflow Spark Declarative Pipelines, Auto Loader, and Unity Catalog. It simulates daily file arrivals from Databricks' sample taxi data and serves daily KPIs and the busiest pickup ZIP codes.

## Pipeline

```text
CSV batches → Auto Loader → Bronze → Silver quality checks → Gold KPI views
```

The pipeline keeps raw records in Bronze, casts and validates data in Silver, and builds daily KPI and top-pickup-ZIP views in Gold.

## Results

- Auto Loader reads only newly added files on the incremental run.
- Three deliberately invalid rows are dropped by Silver expectations; rows with an unknown pickup ZIP are flagged but retained.
- Gold views provide daily trip, revenue, and fare metrics, plus the top 10 pickup ZIP codes.

These are results reported by the project walkthrough, not production-scale benchmarks. The source data is a small 2016 sample.

## Quick start

1. Import the repository into a Databricks workspace as a Git folder.
2. Run `lab/00_setup.py` to create the catalog objects and initial CSV batch.
3. Create an ETL pipeline with `lab/pipeline/nyc_taxi_pipeline.py` as its source and run it.
4. Run `lab/02_new_data_arrives.py`, rerun the pipeline, and inspect the Silver expectations and Gold views.

The notebooks use Databricks-specific compute and Unity Catalog. The optional `lab/99_reset.py` script restores the lab to its initial state.

## Project files

- `lab/01_spark_under_the_hood.py` — Spark execution, lazy evaluation, and query plans.
- `lab/03_unity_catalog.sql` — inspect tables, expectations, grants, and lineage.
- `lab/pipeline/nyc_taxi_pipeline.py` — declarative Bronze, Silver, and Gold pipeline.

## Limitations

The sample is intentionally small and ZIP-level. Production scheduling, alerting, automated tests, and CI/CD are not included.

## Tech stack

Apache Spark · Lakeflow Spark Declarative Pipelines · Auto Loader · Delta Lake · Unity Catalog · PySpark · SQL

<details>
<summary>Original detailed guide</summary>

# NYC Taxi Analytics on Databricks 🚕

**End-to-end data engineering project**: raw CSV trip files arrive every day → they are ingested incrementally, validated, and served as governed, business-ready tables. Built with **Apache Spark**, **Lakeflow Spark Declarative Pipelines** (Auto Loader, medallion architecture) and **Unity Catalog** on Databricks.

> Author: Yassine Boumhand · Data & Software Engineering @ ENSAKH

## 🗂️ Portfolio project card

| Field | Details |
|---|---|
| **Problem** | A taxi operations team receives raw trip files daily and needs per-day KPIs — number of trips, revenue, average fare — plus the busiest pickup zones. Some rows arrive corrupted (negative fares, zero distances, impossible timestamps), and analysts must only access the final, validated tables. |
| **Data** | `samples.nyctaxi.trips` — 21,932 NYC TLC yellow-taxi trips (Jan 1 → Feb 29 2016, 128 pickup ZIP codes), available in every Databricks workspace. The setup notebook exports it as CSV *batches* into a Unity Catalog Volume to simulate real daily file drops — nothing to download. Limits: a small 6-column sample, ZIP-level geography only, 2016 data. |
| **Method** | Medallion architecture on Lakeflow Spark Declarative Pipelines: Auto Loader ingests CSVs into a **bronze** streaming table; a **silver** streaming table casts types, derives features and enforces data-quality expectations (`expect_or_drop`); two **gold** materialized views serve daily KPIs and top pickup ZIPs. Unity Catalog governs everything (catalog → schema → volume → tables, GRANTs, lineage). |
| **Result** | Incremental end-to-end: on the second run, Auto Loader read **only the newly arrived files** (none of batch 01 was reprocessed) and the expectations quarantined **3/3 of the deliberately corrupted rows**, while the gold views refreshed automatically — bad data never reached the analytics layer. |
| **Limitations** | Sample dataset at learning scale; no production orchestration schedule or alerting yet; no CI/CD (Declarative Automation Bundles) or automated tests; geography limited to ZIP codes. |
| **Learning** | Lazy evaluation, jobs/stages/shuffles and how to read `explain()`; why Auto Loader is incremental by design; how declarative pipelines build the DAG from declared tables; data-quality expectations vs. fail-fast; Unity Catalog governance and lineage in practice. |

## 🏗️ System design

```mermaid
flowchart LR
    CSV["Raw CSV drops<br/>batch_01 / batch_02"]

    subgraph UC["Unity Catalog · live_spark_lab.nyc_taxi"]
        VOL[("UC Volume<br/>raw/trips/")]
        BRONZE["🥉 bronze_trips<br/>streaming table · Auto Loader"]
        SILVER["🥈 silver_trips<br/>streaming table<br/>+ data-quality expectations"]
        KPI["🥇 gold_daily_kpis<br/>materialized view"]
        TOP["🥇 gold_top_pickup_zips<br/>materialized view"]
    end

    ANA["Analysts & dashboards<br/>GRANT SELECT on gold only"]

    CSV --> VOL -->|"cloudFiles — reads only new files"| BRONZE --> SILVER
    SILVER --> KPI
    SILVER --> TOP
    ANA --> KPI
    ANA --> TOP
```

**Medallion layers**

* 🥉 **Bronze** — raw data exactly as it arrived, plus lineage metadata (`source_file`, `ingested_at`).
* 🥈 **Silver** — typed columns, derived features (`trip_minutes`, `pickup_date`) and 4 expectations: invalid rows are **dropped** (negative fare, zero distance, dropoff before pickup) or flagged (missing ZIP, warn-only).
* 🥇 **Gold** — two materialized views refreshed by the pipeline: daily KPIs and the top-10 pickup ZIPs.

## 📁 Project structure

```text
lab/
├── 00_setup.py                    # creates catalog, schema, volume; lands batch 01
├── 01_spark_under_the_hood.py     # lazy evaluation, explain(), jobs & stages, shuffles
├── 02_new_data_arrives.py         # lands batch 02 (new data + dirty rows); incremental demo
├── 03_unity_catalog.sql           # query gold, inspect expectations, GRANTs, lineage
├── 99_reset.py                    # optional: reset the lab to day 1
└── pipeline/
    └── nyc_taxi_pipeline.py       # the declarative pipeline (source of the ETL pipeline)
cover/                             # project visuals
```

## 🚀 Run it yourself

Everything runs on serverless compute, so it works with the free **Databricks Free Edition**.

1. Import this repo: **Workspace → Create → Git folder**, paste this repository's URL.
2. Run **`lab/00_setup`** — creates `live_spark_lab.nyc_taxi` and lands batch 01.
   *No permission to create a catalog? Use an existing one (e.g. `workspace`) and update the name in the notebooks and the pipeline file.*
3. Explore Spark internals in **`lab/01_spark_under_the_hood`**.
4. Create the pipeline: **Jobs & Pipelines → Create → ETL pipeline** — default catalog `live_spark_lab`, schema `nyc_taxi`, source code = `lab/pipeline/nyc_taxi_pipeline`. Then **Run pipeline**.
5. Run **`lab/02_new_data_arrives`** (lands batch 02 + 3 dirty rows), then **Run pipeline** again — watch Auto Loader read only the new files and the expectations drop the bad rows (see the *Data quality* tab of `silver_trips`).
6. Finish with **`lab/03_unity_catalog`**: query the gold tables, inspect the data-quality event log, try `GRANT`s and open the lineage graph.
7. Optional: **`lab/99_reset`** puts the project back to day 1 so you can run it again.

💡 **Bonus**: in `lab/pipeline/nyc_taxi_pipeline`, switch `@dp.expect_or_drop` to `@dp.expect_or_fail` and run a full refresh — the pipeline **fails fast** instead of letting bad data through.

## 🧰 Tech stack

`Apache Spark` · `Delta Lake` · `Lakeflow Spark Declarative Pipelines` · `Auto Loader` · `Unity Catalog` · `PySpark` · `SQL` · `Databricks Free Edition`

</details>
