# Telecom CDR Pipeline

This is an end-to-end batch processing pipeline for telecom **Call Detail Records (CDRs)** on **Databricks** (PySpark, Delta Lake, Unity Catalog), using the medallion architecture (bronze → silver → gold).

The idea comes from my work as a Care Engineer supporting Session Border Controller product: CDRs and the KPIs built from them (ASR, ACD) are what VoIP operators use to monitor call quality.
This pipeline is supposed to combine my current work with my future career pursue in data engineering.

## Architecture

```mermaid
flowchart LR
    GEN["CDR.py<br/>synthetic CDR generator<br/>(dirty data injected)"] --> RAW[("Unity Catalog volume<br/>raw/*.csv")]
    RAW --> BRONZE["bronze_cdrs<br/>raw strings + _ingested_at, _source_file"]
    BRONZE --> VALID{"validate +<br/>deduplicate"}
    VALID -- valid --> SILVER["silver_cdrs<br/>typed, one row per call_id"]
    VALID -- rejected --> QUAR["quarantine_cdrs<br/>raw row + _reject_reason"]
    SILVER --> GOLD1["gold_caller_kpis"]
    SILVER --> GOLD2["gold_hourly_kpis"]

    subgraph JOB["Databricks Workflow: cdr_pipeline"]
        direction LR
        T1["task: incremental<br/>04_incremental"] --> T2["task: gold<br/>03_gold"]
    end
```

## What it does

| Layer | Notebook | What happens |
|--------|----------|-------------|
| Source | `CDR.py` | Generates CDRs with a fixed seed and injects on purpose 5% bad rows (null caller, bad timestamp, negative duration, answered with 0 s, duplicates) |
| Bronze | `02_silver` (day 1), `04_incremental` (later files) | Raw CSV → Delta with an explicit all-string schema, plus ingestion time and source file |
| Silver | `02_silver`, `04_incremental` | `try_cast` typing, validation rules, deduplication on `call_id` with `row_number()`; bad rows go to quarantine with a reason |
| Gold   | `03_gold` | Per-caller and per-hour KPIs: attempts, answered, ASR, ACD |

## Incremental loading (re-run safe)

New daily files go through `04_incremental`, which takes the file path as a job parameter (`source_path`):

- **Silver:** `MERGE INTO silver_cdrs ... WHEN NOT MATCHED THEN INSERT *` on `call_id`. Only new calls are inserted, so re-running the same file inserts 0 rows.
- **Bronze and quarantine:** these tables have no unique key (bronze keeps raw duplicates on purpose), so they use **replace by source file**: a Delta overwrite with `replaceWhere _source_file = '<file>'`. A re-run replaces that file's rows instead of adding them again.

Verified with day 2 (1005 raw rows):

| Run | Silver inserted | Quarantine from day 2 | Totals (bronze / silver / quarantine) |
|-----|-----|----|------|
| 1st | 948 | 57 | 2017 / 1896 / 121 |
| 2nd |  0  | 57 | 2017 / 1896 / 121 |

## Data quality checks

Every notebook ends with asserts, so a bad run fails with a notification, instead of writing wrong numbers:

- **No rows lost:** `bronze = silver + quarantine`, per file and across all files
- **MERGE:** rows inserted = new `call_id`s counted *before* the merge (independent `left_anti` join)
- **Quarantine:** rows from this file = rejects in this run; other files' rows unchanged
- **Gold:** gold totals (attempts, answered) = silver totals

Quarantine counts reconcile with what the generator injected. On day 1, two duplicates copied rows that were already invalid; validation errors take priority over `duplicate`, so those 2 rows are counted under their validation error. On day 2 the counts match exactly.

## Orchestration

`jobs/cdr_pipeline.yml` defines the Databricks Workflow: `incremental` → `gold`. `gold` only runs if `incremental` succeeds, so gold is never built from a half-loaded silver table.

## Gold KPIs

 `gold_caller_kpis` - one row per caller  attempts, answered, answered seconds, ASR %, ACD (s) 
 `gold_hourly_kpis` - one row per hour  attempts, answered, ASR %, ACD (s) 

- **ASR** (Answer-Seizure Ratio) = answered / attempts × 100: the share of attempts that reached the called party
- **ACD** (Average Call Duration) = answered seconds / answered calls
- Over both days: 1896 attempts, 1460 answered, overall ASR 77.0%

With this data, most hours have only a few calls, so hourly ASR does not reflect real-life numbers too well. 
In production with thousands of calls taking place each minute, I would widen the window or only report hours with a minimum number of attempts.

## Repository layout

```
CDR.py                         generator + pure-Python per-caller stats
notebooks/01_bronze_and_stats  first Spark version of the stats
notebooks/02_silver            initial load: bronze, silver, quarantine (day 1)
notebooks/03_gold              gold KPI tables
notebooks/04_incremental       parameterized daily load (MERGE / replaceWhere)
jobs/cdr_pipeline.yml          Databricks Workflow definition
```

## How to run

1. `python CDR.py`: writes `cdrs.csv` (clean), `cdrs_dirty.csv` (day 1) and `cdrs_day2.csv` (day 2), using only the standard library.
2. Upload the CSVs to a Unity Catalog volume (`/Volumes/workspace/default/raw/`).
3. Run `02_silver` once for the initial load.
4. Run the `cdr_pipeline` job with `source_path` set to each new file.

Note: `call_id` uses `uuid.uuid4()`, so files are not byte-for-byte reproducible, but every other attribute and all results are (fixed seeds).

## Python baseline (`CDR.py`)

The project started as pure Python; the Spark version reproduces the same numbers.

```
Top 5 callers by answered duration:
Caller             Answered Duration (s)    Failure Rate    Call Count
+48123451014                       48431          8.77%            57
+48123451007                       42938          8.89%            45
+48123451021                       37006          4.35%            46
+48123451020                       33031         10.64%            47
+48123451002                       31714         18.75%            48
```

Failure = `FAILED` only; `BUSY` is not counted as a failure.

## Roadmap

- [x] Bronze: raw CSV in a Unity Catalog volume → Delta table with explicit schema
- [x] Silver: dedupe, validate, quarantine bad rows
- [x] Gold: telecom KPIs per caller and per hour (ASR, ACD)
- [x] Incremental loads: `MERGE` into silver, `replaceWhere` for bronze and quarantine, safe to re-run
- [x] Orchestration: Databricks Workflow `incremental` → `gold`
- [ ] Unit tests for the validation rules (pytest)
- [ ] File arrival trigger instead of a manual `source_path`
