# E-commerce Streaming Pipeline on Databricks

A config-driven **incremental streaming pipeline** that follows the **medallion architecture** (Bronze → Silver → Gold) on Databricks, Delta Lake and Spark Structured Streaming.

New files are picked up by **Auto Loader**, processed **exactly once** through checkpoints, validated and quarantined in Silver, kept as **SCD Type 2** history, and published as a **star schema**. New datasets are onboarded by adding a row to a config table, so the same Bronze and Silver notebooks serve every dataset.

> This is the **streaming** half of a two-project portfolio. A companion **batch** project covers the same domain with date-partitioned loads and `replaceWhere`. See [Batch vs streaming](#batch-vs-streaming).

---

## Architecture

```mermaid
flowchart LR
    SRC["📄 Source files<br/>orders.csv<br/>order_items.csv<br/>products.csv"]
    STG["📂 Staging (Volume)<br/>staging/"]
    LAND["📂 Landing (Volume)<br/>source/&lt;dataset&gt;/"]
    CFG[("⚙️ config_table<br/>path · format · options<br/>schema · keys")]
    CKP[("🔖 Checkpoints (Volume)<br/>checkpoint/&lt;dataset&gt;/<br/>bronze · silver · schema")]

    subgraph BRONZE["🥉 BRONZE · raw, append-only"]
        B["&lt;dataset&gt;_bronze<br/>• Auto Loader (cloudFiles)<br/>• raw columns + file metadata<br/>• schema evolution<br/>• trigger availableNow"]
    end

    subgraph SILVER["🥈 SILVER · cleaned & conformed"]
        S["&lt;dataset&gt;_silver<br/>• foreachBatch per micro-batch<br/>• typed columns<br/>• SCD Type 2 MERGE"]
        BAD["&lt;dataset&gt;_bad_record<br/>• quarantined rows<br/>• array of failure reasons"]
    end

    subgraph GOLD["🥇 GOLD · business-ready"]
        F["fact_sales"]
        DP["dim_product"]
        DD["dim_date"]
    end

    USE["📊 BI / SQL analytics"]

    SRC --> STG -->|"move new file"| LAND -->|"new files only"| B
    CFG -. drives .-> B
    CFG -. drives .-> S
    CKP -. "exactly-once<br/>progress" .- B
    CKP -. "exactly-once<br/>progress" .- S
    B -->|"stream · DQ passed"| S
    B -->|"stream · DQ failed"| BAD
    S -->|"DQ gate<br/>warn / fail"| F & DP & DD
    F & DP & DD --> USE

    classDef bronze fill:#f3e0cc,stroke:#a0522d,color:#000
    classDef silver fill:#eceff1,stroke:#78909c,color:#000
    classDef gold fill:#fff4c2,stroke:#c9a400,color:#000
    classDef quarantine fill:#fde2e2,stroke:#c0392b,color:#000
    class B bronze
    class S silver
    class BAD quarantine
    class F,DP,DD gold
```

| Layer | Purpose | How it runs |
|---|---|---|
| 🥉 **Bronze** | Keep every incoming file exactly as received, plus where and when it came from | Auto Loader stream, append-only, own checkpoint |
| 🥈 **Silver** | Validate, cast types, quarantine bad rows, track history (SCD2) | Stream from Bronze, `foreachBatch` per micro-batch, own checkpoint |
| 🥇 **Gold** | Star schema modeled for analytics questions | Batch rebuild from current Silver rows |

---

## Repository structure

```
.
├── ddl.py                       # Step 1–2: schema, volumes, file landing helpers
├── register_fw_streaming.py     # Step 3: config_table DDL + RegisterConfig (onboard datasets)
├── initial_pipeline_name.py     # Step 4: builds the dataset list for the Job's for-each tasks
├── fw_streaming.py              # Framework: BronzeLayer, SilverLayer, SCD2 helpers
├── bronze_streaming/
│   └── bronze_fw_clsmethod.py   # Step 5: Bronze task (param: pipeline_name)
├── silver_streaming/
│   └── silver_fw_clsmethod.py   # Step 6–7: Silver task (param: pipeline_name)
├── gold/
│   └── gold.py                  # Step 8–9: star schema + DQ gate
├── query.py                     # Step 11: business questions answered with SQL window functions
├── run_process_streaming.py     # Manual runner for debugging (dbutils.notebook.run)
└── file_to_volume/              # Sample source data, including small incremental batches
```

---

## Step-by-step

### Step 1 — Create the schema and volumes

**Notebook:** `ddl.py`

| Object | Purpose |
|---|---|
| Schema `workspace.ecommerce_streaming` | Holds every table of the project |
| Volume `staging` | Where a new file is placed before it is registered |
| Volume `source` | Landing area that Auto Loader watches, one folder per dataset |
| Volume `checkpoint` | Streaming checkpoints and Auto Loader schema tracking |
| Volume `archive` | Reserved for processed files |
| Volume `schemalocation` | Reserved for schema tracking |

### Step 2 — Land new files: staging → source

**Notebook:** `ddl.py`

A new file moves through two steps:

1. `copy_file_to_volume(file_name)` copies the file from the repo's `file_to_volume/` folder into `staging/`.
2. `move_staging_to_source(pipeline_name, file_name)` looks up the dataset folder in `config_table` and moves the file into it:

```
/Volumes/workspace/ecommerce_streaming/source/
├── orders/        orders.csv, orders_batch_36493_100rows.csv, ...
├── order_items/   order_items.csv
└── products/      products.csv
```

The move **refuses to overwrite** an existing file name. Auto Loader tracks files by path, so a file rewritten under the same name would not be read again. Every new delivery must arrive as a new file.

The sample data includes small follow-up files (`orders_batch_36493_100rows.csv`, `orders_batch_mixed_update_insert_100rows.csv`) to simulate incremental arrivals with both new and updated orders.

### Step 3 — Register each dataset in the config table

**Notebook:** `register_fw_streaming.py`

Each dataset is one row in `workspace.ecommerce_streaming.config_table`:

| Column | Example | Used for |
|---|---|---|
| `pipeline_name` | `orders` | Dataset identifier passed to every task |
| `file_path` | `/Volumes/workspace/ecommerce_streaming/source/orders` | Folder that Auto Loader watches |
| `file_format` | `csv` | `cloudFiles.format` |
| `header`, `delimiter` | `true`, `,` | CSV reader options |
| `table_name` | `workspace.ecommerce_streaming.orders` | Prefix for the `_bronze`, `_silver` and `_bad_record` tables |
| `schema_detail` | `{"id": "int", "unit_price": "double"}` | Target types, used for validation and casting in Silver |
| `keys` | `["id"]` | Business key for null-key checks, duplicate checks and SCD2 |
| `write_mode` | `append` | Bronze stream output mode |

Onboarding a dataset runs in this order:

1. `copy_file_to_volume(file)` puts the file in `staging/`.
2. `RegisterConfig.from_file(...)` builds the config row (CSV defaults: `header=true`, `delimiter=,`, `write_mode=append`).
3. **`validate()` checks the config before anything is written** (fail fast):

   | Check | Fails when |
   |---|---|
   | Supported types | A type in `schema_detail` is not one Silver can validate (`string`, `int`, `double`, `boolean`, `timestamp`, `decimal(18,2)`) |
   | Keys exist | A column in `keys` is not in `schema_detail` |
   | File staged | The file is not in `staging/` |

4. `merge_to_table()` upserts the row (`MERGE` on `pipeline_name`), so re-registering updates instead of duplicating.
5. `move_staging_to_source(...)` moves the file into the folder that Auto Loader watches.

A bad config is rejected at registration with a clear message, instead of failing later inside the Silver stream. Because validation runs before the merge and the move, nothing reaches `config_table` or `source/` until the config is valid.

**Onboarding a new dataset is a data change, not a code change.**

### Step 4 — Build the list of datasets to process

**Notebook:** `initial_pipeline_name.py`

The first task of the Databricks Job. It reads every registered dataset from `config_table` and publishes two task values:

- `pipeline_lists` — the datasets for the for-each tasks to iterate over
- `path_exists` — consumed by the `check_if_exists` condition task

### Step 5 — Bronze: Auto Loader ingestion

**Notebook:** `bronze_streaming/bronze_fw_clsmethod.py` → `BronzeLayer` in `fw_streaming.py`

1. `BronzeLayer.from_config_table(pipeline_name)` loads the dataset's config and derives two paths:
   - checkpoint: `checkpoint/<dataset>/bronze`
   - schema location: `checkpoint/<dataset>/schema`
2. `read_from_path()` opens an **Auto Loader** stream (`cloudFiles`) on the dataset folder:
   - `cloudFiles.schemaEvolutionMode = addNewColumnsWithTypeWidening`, so a new column in a later file is added instead of breaking the stream
   - Lineage columns: `_load_dt`, `_processing_time`, `_file_name`, `_file_path`, `_file_size`, `_file_mod`
3. `load_to_bronze_table()` writes with `outputMode("append")`, `mergeSchema`, the checkpoint, and **`trigger(availableNow=True)`**, then waits for the stream to finish.

**Why this design:**

| Feature | What it gives |
|---|---|
| Auto Loader + checkpoint | Each file is processed **exactly once**. Re-running the task reads only files it has not seen. |
| `availableNow` trigger | The stream processes everything new, then stops. Streaming semantics at batch cost, scheduled by a Job. |
| Append-only Bronze | Raw history is never modified. Cleaning and de-duplication happen downstream. |

### Step 6 — Silver: stream from Bronze, process each micro-batch

**Notebook:** `silver_streaming/silver_fw_clsmethod.py` → `SilverLayer` in `fw_streaming.py`

`SilverLayer.run()` streams the Bronze table with its own checkpoint (`checkpoint/<dataset>/silver`) and hands every micro-batch to `process_batch()` via **`foreachBatch`**.

**Why `foreachBatch`:** window functions, duplicate detection and `MERGE` are not supported directly on a streaming DataFrame in append mode. Inside `foreachBatch` each micro-batch is a **static DataFrame**, so the full batch toolkit is available while the stream still guarantees each Bronze row is processed once.

Each micro-batch:

1. Is skipped if empty.
2. Gets a surrogate `_sk` per row.
3. Runs four data quality checks:

| Check | Rule | Reason tag |
|---|---|---|
| Invalid type | Value must match a regex for its declared type (`int`, `double`, `boolean`, `timestamp`, `decimal(18,2)`) | `_is_<col>_invalid` |
| Null key | Business key columns must not be null | `_is_<key>_null` |
| Row duplicate | Fully identical rows: keep the first, flag the rest | `_row_duplicate` |
| Key duplicate | Same business key with different values | `_key_duplicate` |

4. Combines the failures. A row that fails several checks keeps **all** of its reasons in one array.
5. Appends failing rows to `<dataset>_bad_record`. Nothing is dropped silently.

### Step 7 — Silver: casting and SCD Type 2

1. Clean rows are cast to the types in `schema_detail`. Timestamps are parsed against several source formats (`d/M/yyyy H:mm`, `MMM d, yyyy H:mm`, ISO 8601, `yyyy-MM-dd`) with `try_to_timestamp` + `coalesce`.
2. Every row gets `hash_key = xxhash64(keys)` and `hash_value = xxhash64(all columns)`.
3. `load_to_silver_layer()`:
   - **First micro-batch ever:** writes the initial load.
   - **Later micro-batches:** compares incoming rows with the **current** Silver versions (`end_date = 9000-12-31`), then applies one Delta `MERGE`.

| Incoming row | Action |
|---|---|
| New `hash_key` | Insert with `end_date = 9000-12-31` |
| Same key, different `hash_value` | Close the current version (`end_date = current_date()`) and insert the new one |
| Same key, same `hash_value` | No change |

The single `MERGE` uses the **merge-key trick**: changed rows appear twice in the source, once with `merge_key = hash_key` (matches and closes the old version) and once with `merge_key = NULL` (never matches, so it is inserted as the new version). MERGE metrics are printed for every micro-batch.

### Step 8 — Gold: build the star schema

**Notebook:** `gold/gold.py`

**Grain of `fact_sales`: one row per order item.**

| Table | Built from | Notes |
|---|---|---|
| `fact_sales` | `order_items_silver` + `orders_silver` | Current SCD2 rows only (`end_date = 9000-12-31`), so changed orders are not double-counted. `order_id` stays in the fact as a degenerate dimension. |
| `dim_product` | `products_silver` | Current product attributes, plus inferred and unknown members (below) |
| `dim_date` | Generated | One row per day between the first and last order; `date_key = yyyyMMdd` |

Measures and labels in `fact_sales`:

- `sales_amount = quantity × unit_price`
- `sales_status`: `valid`, `missing_order`, `invalid_quantity`, `invalid_unit_price`, `missing_data`. Analysts filter explicitly instead of losing rows.
- `sales_category`: `low` / `medium` / `high` by sales amount

Handling products that are missing from the product master:

- **Inferred member:** an order item that references a product id not in `dim_product` gets an `"Unknown product #<id>"` row with `is_inferred = true`. Revenue stays attributable to the product id instead of disappearing in a join.
- **Unknown member (`-1`):** catches order items with no product id at all.

### Step 9 — Gold: data quality gate

Before writing, the share of order items that point at inferred products is checked against two thresholds:

| Inferred-product ratio | Result |
|---|---|
| ≤ 1% | Pass |
| > 1% | Warning is logged; the job continues |
| > 15% | Fail threshold: the source has degraded |

### Step 10 — Orchestrate with a Databricks Job

```
initial_pipeline_name → check_if_exists → bronze (for-each) → silver (for-each) → gold
```

- The for-each tasks iterate over `pipeline_lists` and pass `pipeline_name` to the **same** parameterized notebook. One notebook serves every dataset.
- Because Bronze and Silver use `availableNow` with checkpoints, running the Job again processes **only the files that arrived since the last run**.
- For debugging without the Job, `run_process_streaming.py` runs Bronze and Silver for each dataset with `dbutils.notebook.run`.

### Step 11 — Verify and query

**Exactly-once:** run the Job twice without adding files. The second run must add **0 rows** to Bronze. Then move one new file into `source/<dataset>/` and run again: Bronze grows by exactly that file's rows.

```sql
SELECT _file_name, COUNT(*) AS rows
FROM workspace.ecommerce_streaming.orders_bronze
GROUP BY _file_name;
```

**SCD2 history:** after loading `orders_batch_mixed_update_insert_100rows.csv`, changed orders have a closed version and a current version.

```sql
SELECT end_date, COUNT(*) AS rows
FROM workspace.ecommerce_streaming.orders_silver
GROUP BY end_date
ORDER BY end_date;
```

**Business questions** (`query.py`), each answered with CTEs and window functions:

| Question | Technique |
|---|---|
| Monthly revenue and month-over-month growth | `LAG`, `try_divide` |
| Top 3 products per month | `ROW_NUMBER` with `PARTITION BY year, month` and a tie-breaker |
| Year-to-date cumulative revenue | `SUM ... ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, partitioned by year |
| Each product's share of its brand's revenue | `SUM ... OVER (PARTITION BY brand_id)` without `ORDER BY` |

---

## Data quality finding: a debugging story

The first version of the gold DQ check **failed**: 9.1% of order items (9,153 of 100,780) pointed at products missing from `dim_product`.

Instead of raising the threshold, I traced the data **layer by layer** (source file → Bronze → Silver) and found two causes:

| Cause | Order-item rows | Distinct products |
|---|---|---|
| 25 products have a **null `id` in the source file**, so Silver correctly quarantined them | 8,659 (8.6%) | 25 |
| Product ids **not present in the source file at all** | 494 (0.5%) | 376 |

The pipeline was behaving correctly; the problem was **source data quality**. Rejecting one master-data row removed sales from thousands of transaction rows. The fix was **inferred members** plus **warn / fail** thresholds, and in production the issue would be escalated to the source owner.

---

## Design decisions

| Decision | Why |
|---|---|
| Auto Loader instead of listing files manually | Checkpointed file tracking gives exactly-once ingestion without a hand-written "processed files" table |
| `availableNow` instead of an always-on stream | Incremental, exactly-once processing at batch cost; works on serverless compute and is scheduled by a Job |
| Validate config at registration (fail fast) | An unsupported type or a misspelled key is caught with a clear message before it can break the Silver stream |
| Separate checkpoints for Bronze and Silver | Each layer can be restarted or replayed on its own |
| `foreachBatch` in Silver | Window functions, de-duplication and `MERGE` need a static DataFrame; the stream still guarantees each Bronze row is processed once |
| Append-only Bronze with schema evolution | Raw history is never rewritten; a new source column does not break ingestion |
| Quarantine with reasons instead of dropping | Bad data stays auditable and fixable; one row can carry several reasons |
| Hash-based SCD2 compared against current versions only | One comparison detects any column change; closed versions are never re-matched |
| Inferred members instead of one `-1` bucket | Hundreds of missing product ids would otherwise collapse into a single unknown row |
| Full rebuild in Gold | Tables are small enough to rebuild quickly, and a rebuild is always correct |

---

## Batch vs streaming

| | Batch project | This project (streaming) |
|---|---|---|
| Unit of work | One `ingest_date` partition | New files since the last run |
| "What has been processed?" | The `process_date` parameter | Auto Loader / streaming checkpoints |
| Idempotency | `overwrite` + `replaceWhere` | Exactly-once via checkpoints |
| Reprocessing | Re-run any date (backfill) | Reset or replay a checkpoint |
| Silver input | Bronze table snapshot | Bronze table as a stream, per micro-batch |

---

## Roadmap

- [ ] Event-time features: watermarks, late-data handling and `dropDuplicatesWithinWatermark`
- [ ] File-arrival trigger on `source/` so the Job starts when a file lands
- [ ] Move processed files to the `archive` volume (for example with Auto Loader `cloudFiles.cleanSource`)
- [ ] Incremental Gold from Silver's Change Data Feed instead of a full rebuild
- [ ] Liquid clustering on Silver (`id`, `end_date`) and `fact_sales` (`order_date`, `product_id`)
- [ ] Unity Catalog grants per role (analysts read Gold only; engineers write Bronze/Silver)
- [ ] Persist DQ metrics per run to a `dq_results` table
- [ ] Unit tests for the framework classes

---

## Tech stack

Databricks · Delta Lake · Spark Structured Streaming · Auto Loader · PySpark · Spark SQL · Unity Catalog (Volumes) · Databricks Jobs (for-each, condition tasks, task values)
