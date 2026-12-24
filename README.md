# FHIR Data Pipeline on Microsoft Fabric

Incremental ingestion of Patient, Encounter, Observation and Condition from the public HAPI FHIR R4 server
(https://hapi.fhir.org/baseR4), modelled with a medallion architecture. Data loaded: 20-22 Dec 2026.

## Architecture

    HAPI FHIR API
        -> Raw     lh_bronze Files/raw/{resource}/load_date=/run_id=/   (JSON as received + .meta sidecar)
        -> Bronze  lh_bronze bronze_{resource}                          (Delta, partitioned by load_date)
        -> Silver  lh_silver silver_{resource}                          (flattened, deduplicated, SCD2)
        -> Gold    fhir_warehouse gold.* views

    Orchestration: pl_fhir_daily -> nb_orchestrator -> nb_01 -> nb_02 -> nb_03, per resource
    Order: Patient -> Encounter -> Observation -> Condition

## Contents

| Path | Purpose |
|---|---|
| fabric/02_notebooks/nb_00_common | Shared functions: config, logging, parsing, flattening, SCD2 |
| fabric/02_notebooks/nb_01_ingest_raw | API calls with pagination and retry; writes Raw |
| fabric/02_notebooks/nb_02_bronze | Raw JSON to Delta |
| fabric/02_notebooks/nb_03_silver_scd2 | Cleaning, deduplication, SCD2 |
| fabric/02_notebooks/nb_orchestrator | Runs the three steps for each resource |
| fabric/05_pipelines/pl_fhir_daily | Fabric pipeline definition |
| fabric/04_warehouse/fhir_warehouse | Warehouse, synced from Fabric |
| sql/gold_views.sql | Gold views as one script |
| config/config.json | API settings, resources and column mappings |
| fabric/01_lakehouses | Lakehouse definitions |
| screenshots/ | Evidence of runs |

The `fabric/` folder is synced from the workspace with Fabric Git integration.

## Setup

1. Create a workspace and lakehouses `lh_bronze` and `lh_silver` (schemas disabled), and warehouse `fhir_warehouse`.
2. Upload `config.json` to `lh_bronze` at `Files/config/`.
3. Sync the `fabric/` folder into the workspace with Git integration, attach `lh_bronze` as default lakehouse, and check that the first cell of
   nb_01, nb_02, nb_03 and nb_orchestrator is marked as the parameter cell.
4. Check that the pipeline points to the notebook in your workspace.
5. Run `sql/gold_views.sql` in the warehouse (the CREATE SCHEMA statement is needed only once).

## Running

`pl_fhir_daily` takes an optional `load_date` (yyyy-MM-dd). Blank means yesterday (UTC), so it can be
scheduled daily. A schedule was not enabled because the capacity is paused when idle. Backfill oldest date first.

## Design

- **Incremental:** `_lastUpdated` window of one day, sorted, 100 records per page, following the `next` link.
- **Config driven:** adding a column means editing config.json; no code change.
- **Reliability:** up to 4 attempts with increasing waits; failures are logged and re-raised.
- **Re-runs:** Raw keeps every run; Bronze replaces only that date's partition (using the latest run);
  Silver adds a version only when the hash of business columns changes. Re-running a date creates no duplicates.
- **SCD2:** `valid_from`, `valid_to`, `is_current`, `row_hash`, `version_id`. Changes are staged
  (`stg_{resource}`), the old version is closed by MERGE, then the new version is appended.
- **One pipeline activity:** the orchestrator loop keeps the order in one place and reuses one set of notebooks.
- **Silver in Spark:** the same config-driven code serves all four resources, so Dataflow Gen2 was not used.

## Metadata

| Where | Columns |
|---|---|
| Raw `.meta` | api_url_or_params, extraction_timestamp |
| Bronze | api_url_or_params, extraction_timestamp, version_id, last_updated, load_date, saved_at |
| Silver | the above identifiers plus valid_from, valid_to, is_current, row_hash, saved_at |
| meta_pipeline_log | logged_at, resource, load_date, step, status, rows, detail |

`gold.vw_load_audit` sums all logged events, so dates that were re-run show higher totals than the table row counts.

## Table relationships

    dim_patient (patient_id)
      |-- fact_encounter   (encounter_id, patient_id)
      |-- fact_observation (observation_id, patient_id, encounter_id -> fact_encounter)
      |-- fact_condition   (condition_id, patient_id, encounter_id -> fact_encounter)

Other views: vw_patient_summary, vw_observation_frequency, vw_patient_history, vw_load_audit.

## Results (current records after 20-22 Dec)

| Entity | Rows |
|---|---|
| Patient | 2230 |
| Encounter | 160 |
| Observation | 2546 |
| Condition | 105 |

## Known limitations

- A cap of 20 pages per resource per day protects the small (F2) capacity. Observation on 20 Dec reached it,
  so that day is partial; it is logged as `truncated_at_page_cap`.
- Clinical records can reference patients or encounters not updated in the loaded window.
- The API search returns only the latest version of a resource, and deletes are not tracked. History builds up
  only when a record changes between loads; little or none is expected from a three-day sample.
- All request errors are retried, including 4xx errors that cannot succeed.
- The Silver lakehouse name is written in the code and could move to config.
- Optional items (XML extraction, Power BI report) are not included.
