# ⚡ Apache Spark & Databricks: 

![Architecture](Architecture/pipline.png)


An end-to-end **medallion pipeline** (bronze → silver → gold) built with **Lakeflow Declarative Pipelines**, **Auto Loader**, **Delta Lake** and **Unity Catalog**, running on **serverless compute** (Databricks Free Edition).

---

## 📑 Table of contents

1. [Problem & goals](#-problem--goals)
2. [Architecture](#-architecture)
3. [Repository structure](#-repository-structure)
4. [How to run it](#-how-to-run-it)
5. [Lab walkthrough (with screenshots)](#-lab-walkthrough)
6. [Results summary](#-results-summary)
7. [Key concepts](#-key-concepts)
8. [Next steps](#-next-steps)


---

## 🎯 Problem & goals

**Problem:** the NYC taxi operations team gets raw trip files every day and wants, per day: **trips, revenue, average fare**, plus the **busiest pickup zones**. Some rows are dirty, and analysts should only see the final tables.

| Constraint | How the project handles it |
|---|---|
| New files arrive every day | **Incremental** loading with Auto Loader (only new files are read) |
| Some rows are dirty (negative fares, zero distance…) | **Data quality** with `@dp.expect_or_drop` expectations |
| Analysts must only see final tables | **Governance** with Unity Catalog `GRANT` (gold only) |

**Data:** `samples.nyctaxi.trips` (21,932 rows, built into every Databricks workspace). `00_setup` exports it as CSV files into a Unity Catalog Volume to simulate daily file drops, so there is nothing to download.

---

## 🏗️ Architecture

```
/Volumes/live_spark_lab/nyc_taxi/raw/trips/batch_*/*.csv
        │  Auto Loader
        ▼
bronze_trips (streaming table) ─► silver_trips (streaming table + expectations)
                                        ├─► gold_daily_kpis       (materialized view)
                                        └─► gold_top_pickup_zips  (materialized view)

All objects live in Unity Catalog: live_spark_lab.nyc_taxi
```

| Layer | Object | Type | Role |
|---|---|---|---|
| Source | `raw/trips/batch_01`, `batch_02` | Volume (CSV files) | Simulated daily file drops |
| 🥉 Bronze | `bronze_trips` | Streaming table (Auto Loader) | Raw data, loaded incrementally |
| 🥈 Silver | `silver_trips` | Streaming table + `@dp.expect_or_drop` | Clean, typed, validated rows |
| 🥇 Gold | `gold_daily_kpis` | Materialized view | Daily trips, revenue, avg fare, avg distance, avg duration |
| 🥇 Gold | `gold_top_pickup_zips` | Materialized view | Top 10 pickup ZIP codes |

**Batches**

| Batch | Content | Approx. rows |
|---|---|---|
| `batch_01` | Historical data, before the cutoff (all but the last 7 days) | ~19K |
| `batch_02` | The last 7 days + **3 deliberately corrupted rows** | ~3K |

**Tech stack:** Apache Spark (PySpark) · Photon · Delta Lake · Lakeflow Declarative Pipelines · Auto Loader · Unity Catalog · Databricks Serverless.

---

## 📂 Repository structure

```
nyc-taxi-lakeflow-pipeline/
├── README.md
├── Architecture/
│   └── pipline.png              # architecture diagram
├── demo/                         # screenshots used in this README
└── Notebooks/
    ├── 00_setup                 # catalog, schema, volume + lands batch 01
    ├── 01_spark_under_the_hood  # lazy evaluation, explain(), shuffles
    ├── 02_new_data_arrives      # lands batch 02 (+3 dirty rows)
    ├── 03_unity_catalog         # query gold, event log, GRANT, lineage
    ├── 99_reset                 # back to day 1 (optional)
    └── pipeline/
        └── nyc_taxi_pipeline    # bronze / silver / gold definitions
```

---

## 🚀 How to run it

Import this repo into your workspace (**Workspace → Create → Git folder**, paste the repo URL), then:

1. **`00_setup`**: creates the catalog `live_spark_lab`, schema `nyc_taxi` and volume `raw`, then lands batch 01.
   *No permission to create a catalog? Use an existing one (e.g. `workspace`) and update the name in the notebooks and the pipeline file.*
2. **`01_spark_under_the_hood`**: lazy evaluation, `explain()`, shuffles, jobs and stages.
3. **Create the pipeline**: **Jobs & Pipelines → Create → ETL pipeline**
   - Default catalog: `live_spark_lab`, default schema: `nyc_taxi`
   - Source code: the notebook `pipeline/nyc_taxi_pipeline` (**Add existing assets**, or **Settings → Source code**). Don't run its cells yourself: the pipeline runs it.
   - Serverless compute → **Run pipeline**
4. **`02_new_data_arrives`**: lands batch 02. **Run the pipeline again**: only the new files are read and the dirty rows are dropped.
5. **`03_unity_catalog`**: query gold, check expectations in the event log, read the volume, `GRANT`, open the lineage graph.
6. **`99_reset`** (optional): puts the lab back to day 1 so you can run it again.

Everything runs on serverless compute, so it works with the free **Databricks Free Edition**.

---

## 🔬 Lab walkthrough

### Step 1: Workspace & Unity Catalog setup (`00_setup`)

The repo is imported as a Git folder in the workspace (`Architecture/`, `Notebooks/`, `README.md`).

![Workspace](demo/workspace.png)

`00_setup` creates the catalog `live_spark_lab` with the schema `nyc_taxi`.

![Catalog creation](demo/catalog_creation.png)

Batch 01 lands in the Volume as CSV files (written by Spark: `part-*.csv` plus `_SUCCESS` / `_committed` / `_started` marker files, which Auto Loader ignores thanks to the `*.csv` glob filter).

![batch_01 files](demo/nyc_taxi_raw.png)

---

### Step 2: Spark under the hood (`01_spark_under_the_hood`)

#### 2.1 Lazy evaluation

Three DataFrames are defined and **nothing is executed yet**:

| DataFrame | Operations | Type |
|---|---|---|
| `trips` | `spark.read.table("samples.nyctaxi.trips")` | Transformation |
| `clean` | `filter("fare_amount > 0")` + `select(...)` | **Narrow** (no data movement) |
| `by_zip` | `groupBy("pickup_zip").agg(count, avg)` | **Wide** (requires a **shuffle**) |

![Lazy transformations](demo/transformation_lazy.png)

> Spark only **built a plan**. No data was processed. (The few seconds shown come from resolving the table metadata, not from reading data.) Work starts only when an **action** (`show`, `count`, `write`, `display`) is called.

#### 2.2 Physical plan of a narrow transformation: `clean.explain()`

![Physical plan](demo/physical_plan.png)

What to notice in the plan:

- **`PhotonScan parquet`** reads the table with **column pruning**: only `fare_amount` and `pickup_zip` are read (`ReadSchema`).
- **Filter pushdown**: `fare_amount > 0.0` and `isnotnull(fare_amount)` are pushed **into the scan** (`DataFilters`, `RequiredDataFilters`), so unneeded rows are skipped early.
- **`PhotonProject` → `PhotonColumnarToRow` → `PhotonResultStage`**: the whole query runs on the **Photon** engine ("The query is fully supported by Photon").
- **No `Exchange`** node: narrow transformations need no shuffle.
- The optimizer note about missing statistics suggests running `ANALYZE TABLE ... COMPUTE STATISTICS` to help the cost-based optimizer.

#### 2.3 Extended plans and the wide transformation

`by_zip.explain(mode="extended")` (and the equivalent SQL query) shows the four plans produced by **Catalyst**:

1. Parsed logical plan
2. Analyzed logical plan
3. Optimized logical plan
4. **Physical plan**: an `AdaptiveSparkPlan` with **`PhotonGroupingAgg`** (partial aggregate → **shuffle / Exchange** → final aggregate)

<!-- Add your screenshot here, then uncomment:
![Extended plan](img/extended_plan.png)
-->

> Same optimizer for SQL and DataFrames, so both give the same plan. The `groupBy` is a **wide** transformation: it introduces an `Exchange` (shuffle) that splits the job into **two stages**.

---

### Step 3: Create and run the pipeline on `batch_01`

The ETL pipeline `nyc_taxi_pipeline` is created in **Jobs & Pipelines** (serverless compute, source: `pipeline/nyc_taxi_pipeline`).

![Pipeline created](demo/etl_pipline_databricks.png)

First run (`Refresh all`):

![Pipeline running](demo/running_etl_pipline.png)

Result of the **initial run**:

![Pipeline completed](demo/Pipeline_completed.png)

| Table | Output rows | Notes |
|---|---|---|
| `bronze_trips` | ~19K | Raw rows loaded by Auto Loader |
| `silver_trips` | ~19K | Expectations: **1 met \| 3 unmet**, **75 rows dropped** |
| `gold_daily_kpis` | **52** | `Full recompute` |
| `gold_top_pickup_zips` | **10** | `Full recompute` |

> The 75 dropped rows come from the **source data itself** (negative fares, zero distances…): even the "clean" sample dataset contains invalid rows, and the pipeline catches them.

---

### Step 4: New data arrives: incremental run on `batch_02` (`02_new_data_arrives`)

The notebook lands **batch 02**: the last 7 days of trips **+ 3 corrupted rows** (negative fare, zero distance, drop-off before pick-up).

![batch_01 and batch_02 in the volume](demo/btach_0_1.png)

After **running the pipeline again**:

![Incremental run](demo/new_data_arrives_running.png)

| Table | Output rows | Notes |
|---|---|---|
| `bronze_trips` | **~3K** | Only the **new** files are read (batch 01 is not re-read) |
| `silver_trips` | **~3K** | Expectations: **1 met \| 3 unmet**, **13 dropped rows** (the 3 injected bad rows + 10 invalid rows from the source) |
| `gold_daily_kpis` | **60** | **`Incremental`** refresh (52 → 60 days) |
| `gold_top_pickup_zips` | **10** | `Full recompute` |

> **Why is this incremental?** Streaming tables remember what they already processed (checkpoint), so only new files are ingested. `gold_daily_kpis` can be refreshed incrementally because each new row only affects its own day, while `gold_top_pickup_zips` (a global top 10) is fully recomputed.

---

### Step 5: Unity Catalog, results and lineage (`03_unity_catalog`)

#### 5.1 Medallion objects in Unity Catalog

`live_spark_lab.nyc_taxi` now holds the **4 tables** (bronze, silver, 2 gold) and the **1 volume** (`raw`).

![Medallion tables](demo/unity_catalog_medallion_tables.png)

#### 5.2 Data visualizations (from the gold layer)

**Daily revenue trend** (`gold_daily_kpis`, `SUM(revenue)` by `pickup_date`, January–February 2016):

![Revenue per day](demo/revenue_per_pickup.png)

> Revenue is fairly stable (around 4,000–6,000 per day) with one sharp drop in late January. This is most likely the **January 2016 blizzard** that paralyzed New York, a nice example of how a gold table surfaces real-world events.

**Revenue vs. number of trips:**

![Revenue vs trips](demo/revenue_per_trips.png)

> Revenue generally grows with the number of trips, with noisy points at high volumes (days with a higher average fare). A **scatter plot** would suit this relationship better than a line chart.

#### 5.3 Data lineage

Unity Catalog captures lineage **automatically**, down to the column level:

![Lineage](demo/lineage.png)

`bronze_trips` → `silver_trips` → `gold_daily_kpis` and `gold_top_pickup_zips`

- **Traceability**: where does this number come from?
- **Impact analysis**: which gold tables break if I change `silver_trips`?
- **Column-level**: e.g. `fare_amount` → `revenue`.

#### 5.4 Access control: analysts see gold only

A reader needs `USE CATALOG` + `USE SCHEMA` + `SELECT`.

![Access control code](demo/permissions.png)

```sql
GRANT USE CATALOG ON CATALOG live_spark_lab TO `account users`;
GRANT USE SCHEMA  ON SCHEMA  live_spark_lab.nyc_taxi TO `account users`;
GRANT SELECT ON TABLE live_spark_lab.nyc_taxi.gold_daily_kpis TO `account users`;
GRANT SELECT ON TABLE live_spark_lab.nyc_taxi.gold_top_pickup_zips TO `account users`;

SHOW GRANTS ON TABLE live_spark_lab.nyc_taxi.gold_daily_kpis;
```

![SHOW GRANTS result](demo/access_control.png)

Bronze and silver are **not** granted: analysts cannot read raw or intermediate data.

> **Production note:** replace `account users` (every user of the account) with a dedicated group such as `data_analysts`, and manage permissions as code.

---

## 📊 Results summary

| Metric | `batch_01` (initial run) | `batch_02` (incremental run) |
|---|---|---|
| `bronze_trips` rows processed | ~19K | ~3K (new files only) |
| `silver_trips` rows processed | ~19K | ~3K |
| Rows dropped by expectations | **75** | **13** (incl. the 3 injected bad rows) |
| Expectations status | 1 met \| 3 unmet | 1 met \| 3 unmet |
| `gold_daily_kpis` | 52 rows · `Full recompute` | 60 rows · **`Incremental`** |
| `gold_top_pickup_zips` | 10 rows · `Full recompute` | 10 rows · `Full recompute` |
| Total source rows | 21,932 (`samples.nyctaxi.trips`) | + 3 injected dirty rows |

---

## 💡 Key concepts

| Concept | In this project |
|---|---|
| **Lazy evaluation** | Transformations build a plan; actions trigger execution |
| **Narrow vs wide** | `filter`/`select` stay local; `groupBy`/`join` cause a **shuffle** (`Exchange`) |
| **Catalyst + Photon** | Optimizes the plan (pushdown, pruning) and executes it with a vectorized engine |
| **Streaming table** | Append-only, processes each new row **once** → bronze and silver |
| **Materialized view** | Pre-computed query result, kept up to date → gold aggregations |
| **Expectations** | Declarative data-quality rules (`expect_or_drop`) |
| **Unity Catalog** | One place for governance: permissions, lineage, volumes, audit |

---

## 🔭 Next steps

- **Break it on purpose:** change `@dp.expect_or_drop` to `@dp.expect_or_fail` in `silver_trips`, land batch 02 again and watch the update **fail** on the first bad row instead of dropping it.
- **Governance (`03_unity_catalog`):** grant to a dedicated group (e.g. `data_analysts`), test with a second non-owner user, and explore row filters / column masks.
- **Cleanup (`99_reset`):** removes batch 02 and re-lands batch 01. Then run the pipeline with **Full refresh all** to go back to day 1.
- **Productionize:** schedule the pipeline (**Schedule** button), run it as a **service principal**, add dev/staging/prod environments and deploy with **Databricks Asset Bundles**.
- **Serve the results:** build a **dashboard** on the gold tables using a SQL Warehouse.

---

