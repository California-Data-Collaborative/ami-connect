# Operating the AMI Connect Data Pipeline

**AMI Connect** is a Python-based ETL pipeline for ingesting, transforming, and loading Advanced Metering Infrastructure (AMI) data into standardized formats for analysis and storage. It is designed for production use with Airflow but can also be run as a standalone script.  

---

## Overview

AMI Connect follows a **common ETL pattern**:

```mermaid
flowchart LR
    A[Extract] --> B[Transform GeneralMeter + GeneralMeterRead]
    B --> C[Load to Sinks]
    C --> C1[Raw Data]
    C --> C2[Transformed Data]
```

1. **Extract**  
   - Uses *adapters* to connect to AMI data sources.  
   - Each adapter inherits from the `BaseAMIAdapter` class.

2. **Transform**  
   - Adapters convert extracted source data into a **generalized format**.  
   - This format is defined by two Python dataclasses:
     - `GeneralMeter`
     - `GeneralMeterRead`  

3. **Load**  
   - Data is loaded into one or more *storage sinks*.  
   - Each sink inherits from `BaseAMIStorageSink`.  
   - Currently, **Snowflake** is the only supported sink, but more can be added.  
   - Both **raw data** (from extraction) and **transformed data** are loaded.

---

## Intermediate Outputs

- Extracted and transformed outputs are stored in an implementation of `BaseTaskOutputController`.  
- Supported controllers:
  - **S3** (recommended for production)
  - **Local file system** (useful for development/testing)  

This allows outputs from each stage to be inspected, reused, or (someday!) replayed without re-extracting from the source.

---

## Configuration

Users control the pipeline via the CLI, which alters tables in the Snowflake database. Secrets are managed in a AWS Secrets Manager.

Each AMI source defined in configuration becomes its own set of pipeline DAGs in Airflow.

Every source has a `max_extract_days` setting, the most days of data one manual run or backfill chunk may extract for it (`cli.py config update-source <org_id> --config max_extract_days=<n>`; `add-source` requires it). A run holds its whole payload in memory through transform and load, and the Airflow host has no swap, so a payload that does not fit freezes the host instead of failing the task. Size the setting from the largest run of the source, or of a comparable source, that has completed on the host. A source's manual DAG takes a start date and a number of days; Airflow rejects more days than the setting allows before it creates a run, so a longer range is run as consecutive manual runs, each started after the previous one finishes. A source without the setting gets no manual DAG. `cli.py config update-backfill` rejects an `interval_days` above it. Scheduled runs are not affected.

A source may have an `irrigation_district_override` setting, a positive number of cubic feet: a jump of at least that much above a meter's baseline is irrigation in any season. A source without it gets no irrigation detection from ami-connect. Set it with `cli.py config update-source <org_id> --config irrigation_district_override=<cf>` and remove it with `cli.py config update-source <org_id> --unset irrigation_district_override`. 0 is refused, because the detection rule reads 0 as 16. Deploy the code before setting it: a server running older code cannot parse a source with a setting it does not know, and would load no DAGs. For the same reason, unset it before rolling the code back.

To onboard a district to irrigation detection, once its source is loading readings:

1. Look at its readings and choose an override: `python cli.py irrigation-profile --org-id <org_id>`. It only reads.
2. Classify its history and build its events: `python cli.py backfill-irrigation-detection --org-id <org_id> --override <cf>`. It writes the production detection table, from the first reading through today unless `--start-date` or `--end-date` say otherwise, in windows of 30 days. If it fails, run it again. It refuses an org that already has an override and, while the detection mode is `snowflake_task` or `shadow`, a district listed in the Snowflake task's `IRRIGATION_DISTRICT_OVERRIDES`, which that task already writes; it also refuses when it cannot read that list. Check the printed shares against the other districts.
3. Set the override: `python cli.py config update-source <org_id> --config irrigation_district_override=<cf>`. What this starts depends on the pipeline's irrigation detection mode: in `live` it turns on the daily detection into the production table, and in `shadow` it only feeds the shadow table. Afterwards, recompute a range with the event-resync DAG (`recompute_detection`).

Until the mode is `live`, the production table is written by the Snowflake task, so a new district also has to be added to its list: `IRRIGATION_DISTRICT_OVERRIDES` in `sql/irrigation_detection_profile.sql`, with that function replaced in Snowflake. Until then it gets no daily production detection, and the event-resync DAG cannot recompute it either.

The data quality check `snowflake-irrigation-detection-coverage` notifies when a reading of the last 29 full Pacific days, of an org with an override, has no detection row. Older readings without one, back to 200 days, are logged as needing a recompute and do not fail it. Enable it (`cli.py config add-data-quality-checks <sink_id> snowflake-irrigation-detection-coverage`) only once the detection mode is `live`: while the Snowflake task runs at 06:00 Pacific, readings loaded after it wait until the next morning, and the check would notify every night. Even when live it can fail for a harmless reason: readings loaded after the org's daily detection, by a manual or backfill run or an extract that finishes late, stay unclassified until the next daily run. It does not cover Water Town, which is not a configured source; its demo DAG makes its own comparison every day.

To move detection from the Snowflake task to the DAGs, or back, follow the [cutover runbook](irrigation-detection-cutover.md).

---

## Airflow Integration

While the pipeline can be run directly as a Python script, **AMI Connect is designed for Airflow**.  
For each configured AMI source, the system generates **three Airflow DAGs**:

1. **Standard Daily DAG**  
   - Runs the ETL daily for that source.  

2. **Manual DAG**  
   - Allows on-demand runs: a start date and a number of days, up to the source's `max_extract_days`.  

3. **Backfill DAGs** (optional)  
   - Created when automated backfills are specified in configuration.  
   - Allow historical data to be ingested systematically.  

---

## Package Structure

All ETL logic lives in the **`amiadapters`** package:  

- **Adapters** – implementations of `BaseAMIAdapter` for each data source.  
- **Models** – dataclasses such as `GeneralMeter` and `GeneralMeterRead`.  
- **Storage Sinks** – implementations of `BaseAMIStorageSink` (e.g., Snowflake).  
- **Outputs** – implementations of `BaseTaskOutputController` (e.g., S3, local).  
- **Config** – lives in `config.py`. More complex than your average config parser because our config files determine how the entire pipeline will run. Remember, the code is open source, but the config files are proprietary. So the config files must drive anything that's specific to a user of AMI Connect.

---

## Example Workflow

1. Download the repo to your development environment. Set it up using instructions in the main `README.md`.
2. Ensure you have AWS credentials in `~/.aws/credentials` under a profile name like `my_aws_profile`. The credentials need to grant you access to AWS Secrets Manager.
3. Run the pipeline with our CLI: `python cli.py run --profile my_aws_profile`

---

## Extensibility

- **New Adapters** – create by subclassing `BaseAMIAdapter`.  
- **New Sinks** – create by subclassing `BaseAMIStorageSink`.  
- **New Output Controllers** – implement `BaseTaskOutputController`.  

This makes AMI Connect flexible for new data sources, destinations, or workflows.
