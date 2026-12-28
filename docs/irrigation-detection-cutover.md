# Moving irrigation detection out of the Snowflake task

This runbook moves irrigation detection from the Snowflake task `IRRIGATION_DETECTION_DAILY` to the Airflow DAGs, through the pipeline setting `irrigation_detection_mode`:

| Mode | Daily detection | Writes | Meter profiles renewed by |
| --- | --- | --- | --- |
| `snowflake_task` (also when unset) | the Snowflake task | `CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION` | the task |
| `shadow` | the Snowflake task, and the org DAGs beside it | the DAGs write `..._IRRIGATION_DETECTION_SHADOW` | the task |
| `live` | the org DAGs, with the task suspended | `CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION` | the DAGs |

Irrigation events are always built from the production detection table.

Follow the steps in order, and do not go on until a step shows what it says you should see. Items marked **to confirm** could not be established from this repository: look them up.

## Who and where

| Work | Who | Where |
| --- | --- | --- |
| `cli.py` commands | CaDC staff, with their own AWS credentials | a checkout of the deployed version, `<profile>` is the AWS profile |
| SQL | CaDC staff, as the role each step names | Snowflake |
| Airflow server commands and deploys | whoever holds the server's SSH key and Terraform outputs | see [amideploy](../amideploy/README.md) |

To open a shell on the server:

```
ssh -i amideploy/configuration/<environment>-airflow-key.pem ec2-user@<public hostname>
```

Two checks are used several times below.

**Current mode and settings**:

```
python cli.py config get --profile <profile>
```

Look at `pipeline.irrigation_detection_mode`, `pipeline.should_run_post_processor`, each source's `irrigation_district_override` and each sink's `checks`. Do not add `--show-secrets`.

**Nothing in progress in Airflow** (on the server):

```
sudo docker exec -i airflow-scheduler python -P - < /home/ec2-user/build/repo/amideploy/auto-deploy/active_dag_runs.py
```

It prints one line per DAG with a run or task in progress, and the total on the last line. "No run in progress" below means none of the meter read DAGs, `event-resync` and `WATERTOWNWATERDISTRICT-demo-data-dag` is listed. Times: the demo DAG starts at 09:00 UTC, lagged extracts between 08:00 and 11:00 UTC, standard extracts between 12:00 and 16:30 UTC, the Snowflake task at 06:00 Pacific.

## 1. Before shadow

### 1.1 The behavior test passed on GitHub

The `behavior` check (workflow `snowflake_behavior_tests`) must be green on the pull request that brings this code, and its log must show that the test ran, not "nothing to run". It compares the rows of the new detection code with the rows of the Snowflake procedures. **Stop here if it has not passed.** It is the only comparison of the two on controlled data.

### 1.2 What production looks like now

As `AMI_CONNECT_ADMIN_ROLE` (**to confirm** that this is the owning role):

```sql
SHOW TASKS LIKE 'IRRIGATION_DETECTION_DAILY' IN SCHEMA CADC_AMI.WAVELET;
SHOW PROCEDURES LIKE '%IRRIGATION%' IN SCHEMA CADC_AMI.WAVELET;
SHOW USER FUNCTIONS LIKE '%IRRIGATION%' IN SCHEMA CADC_AMI.WAVELET;
SELECT SOURCE, MAX(PROFILE_DATE), COUNT(*) FROM CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE GROUP BY 1 ORDER BY 1;
```

Expected: the task is `started`; the procedures and functions of `sql/irrigation_detection_profile.sql` exist; every district has profiles. Note the task's `definition`, `owner`, `schedule` and `predecessors`. **To confirm**: that nothing else calls the procedures (another task, a schedule outside this repository).

### 1.3 Grants

Find the role ami-connect connects with: it is the `role` of the Snowflake sink's secret. Below it is `<ami_connect_role>`.

```sql
SHOW GRANTS ON TABLE CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION;
SHOW GRANTS ON TABLE CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE;
SHOW GRANTS ON FUNCTION CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES();
SHOW TABLES LIKE 'configuration%' IN ACCOUNT;
SHOW GRANTS TO ROLE <ami_connect_role>;
```

The role, itself or through a role it inherits, needs:

| Object | Needs |
| --- | --- |
| `GLOBAL_IRRIGATION_DETECTION` | `SELECT`, `INSERT`, `DELETE` |
| `IRRIGATION_METER_PROFILE` | `SELECT`, `INSERT` |
| the shadow table (step 1.6) | `SELECT`, `INSERT` |
| `configuration_sources` | `SELECT` |
| `IRRIGATION_DISTRICT_OVERRIDES()` | `USAGE` |

CaDC read on 2026-11-25 that this role owns the detection table and the procedures (**to confirm** that it still does, and for the profile table). Then, as that role, both of these return without an error:

```sql
USE ROLE <ami_connect_role>;
SELECT * FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES());
SELECT COUNT(*) FROM <database>.<schema>.configuration_sources;
```

### 1.4 The configuration column

In the database and schema that hold the configuration tables (from `SHOW TABLES` above):

```sql
ALTER TABLE configuration_pipeline ADD COLUMN IF NOT EXISTS irrigation_detection_mode STRING;
```

`DESC TABLE configuration_pipeline;` lists the column. Code from before this change ignores it.

### 1.5 Deploy the code

Deploy **before** setting any override: older code cannot parse a source with a setting it does not know, and would load no DAGs.

On the server, see whether it deploys `main` by itself:

```
systemctl is-enabled ami-connect-auto-deploy.timer
```

If it does, it refuses this version because `sql/` changed, sends one alert, and holds every later version too. Either way, once step 1.4 is done, deploy by hand from your checkout:

```
bash ./deploy.sh <environment>
```

No restart is needed: no dependency or deploy file changed. Then, on the server, `git -C /home/ec2-user/build/repo log -1 --oneline` shows the expected commit of `main`, and the Airflow UI shows the DAGs without import errors. The mode is still `snowflake_task`, so nothing about detection changes.

### 1.6 The shadow table

As `<ami_connect_role>`, so that it owns the copy (it needs `CREATE TABLE` on the schema; if it lacks it, `GRANT CREATE TABLE ON SCHEMA CADC_AMI.WAVELET TO ROLE <ami_connect_role>;` as `ACCOUNTADMIN`):

```sql
CREATE TABLE CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION_SHADOW
  CLONE CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION;
```

It must succeed. If the table already exists, find out what wrote it before replacing it. **Write down the Pacific date of the clone**: the comparison starts the day after.

### 1.7 The pool

On the server:

```
sudo docker exec airflow-scheduler airflow pools set irrigation_detection 1 "One writer of irrigation detection at a time"
sudo docker exec airflow-scheduler airflow pools get irrigation_detection
```

Expected: one slot. **The pool must exist before the mode leaves `snowflake_task`**: Airflow never schedules a task whose pool does not exist, so detection would never run and the org DAG runs would stall before post processing.

The pool is apart from `default_pool`, whose limit protects the host's memory: the host has no swap, and `amideploy/deploy/docker-compose.yml` starts `default_pool` with 3 slots. With detection in its own pool, a fourth task can run. Look at the live value, which may differ, and at the host's memory before shadow, on the server:

```
sudo docker exec airflow-scheduler airflow pools get default_pool
free -h
sudo docker stats --no-stream
```

Note the slots, the total and available memory, and what the scheduler container uses on a normal day. If there is no room for one more task, take a slot from `default_pool` before going on (Airflow UI, Admin, Pools), which makes the daily runs take longer.

### 1.8 The overrides

Compare what production uses with the values below, which are those of `sql/irrigation_detection_profile.sql`:

```sql
SELECT * FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES()) ORDER BY ORG;
```

Expected: these eight, and `WATERTOWNWATERDISTRICT` with 12. If anything differs, stop: find out which is right, and use production's value for the district. A district listed there and not below also needs its override set, or it loses detection at the switch.

```
python cli.py config update-source cadc_moulton_niguel --config irrigation_district_override=16 --profile <profile>
python cli.py config update-source cadc_long_beach --config irrigation_district_override=9 --profile <profile>
python cli.py config update-source cadc_thousand_oaks --config irrigation_district_override=11 --profile <profile>
python cli.py config update-source cadc_valley_county --config irrigation_district_override=9.5 --profile <profile>
python cli.py config update-source cadc_crescent --config irrigation_district_override=19 --profile <profile>
python cli.py config update-source cadc_hills --config irrigation_district_override=22 --profile <profile>
python cli.py config update-source cadc_roseville --config irrigation_district_override=25 --profile <profile>
python cli.py config update-source cadc_south_tahoe --config irrigation_district_override=21 --profile <profile>
```

`WATERTOWNWATERDISTRICT` is not a source: its override (12) is in `amicontrol/dags/demo_data_dags.py`.

`config get` shows the eight values, and `should_run_post_processor` is true (when false, detection is skipped). The DAGs still load.

## 2. Shadow

### 2.1 Turn it on

With no run in progress (the check in "Who and where"):

```
python cli.py config update-irrigation-detection shadow --profile <profile>
```

`config get` shows `shadow`. Within a few minutes the graph of each of the eight districts' standard DAG (or first scheduled one) in the Airflow UI has a `detect-irrigation-*` task between the loads and `post-process-*`.

After the next daily runs, each of those tasks succeeded and its log has `Irrigation detection for <org_id>: N rows added to wavelet.global_irrigation_detection_shadow`.

During the first days, watch the host's memory while detection tasks run beside other tasks (`free -h` and `sudo docker stats --no-stream`, on the server). Go back to `snowflake_task` (see "Going back") if available memory falls below 15% of the total, if a task is killed or ends without an error of its own, or if the Airflow site or the server stops answering. The 15% is a starting point, not a measured limit.

### 2.2 Compare, for one to two weeks

Do not recompute anything during the comparison (no `event-resync` with `recompute_detection`, no call to `RECOMPUTE_IRRIGATION`): it changes production only.

Run these for each of the eight districts. `<from>` is midnight Pacific of the day after the clone, or later, and `<to>` is midnight Pacific three days before today, both with their offset (`'YYYY-MM-DD 00:00 -08:00'`, `-07:00` during daylight saving time). Rows from before the clone are copies and prove nothing.

Rows written, and no hour written twice. Expected: `HOURS` above 0 in both tables and equal to `ROWS_STORED`:

```sql
SELECT 'production' AS SIDE, COUNT(*) AS ROWS_STORED, COUNT(DISTINCT DEVICE_ID, FLOWTIME) AS HOURS
  FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION
 WHERE SOURCE = '<org_id>' AND FLOWTIME >= '<from>'::TIMESTAMP_TZ AND FLOWTIME < '<to>'::TIMESTAMP_TZ
UNION ALL
SELECT 'shadow', COUNT(*), COUNT(DISTINCT DEVICE_ID, FLOWTIME)
  FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION_SHADOW
 WHERE SOURCE = '<org_id>' AND FLOWTIME >= '<from>'::TIMESTAMP_TZ AND FLOWTIME < '<to>'::TIMESTAMP_TZ;
```

Rows in one table only, both directions:

```sql
WITH p AS (
    SELECT DEVICE_ID, FLOWTIME FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION
     WHERE SOURCE = '<org_id>' AND FLOWTIME >= '<from>'::TIMESTAMP_TZ AND FLOWTIME < '<to>'::TIMESTAMP_TZ
), s AS (
    SELECT DEVICE_ID, FLOWTIME FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION_SHADOW
     WHERE SOURCE = '<org_id>' AND FLOWTIME >= '<from>'::TIMESTAMP_TZ AND FLOWTIME < '<to>'::TIMESTAMP_TZ
)
SELECT IFF(s.DEVICE_ID IS NULL, 'only_production', 'only_shadow') AS SIDE,
       COALESCE(p.DEVICE_ID, s.DEVICE_ID) AS DEVICE_ID,
       COALESCE(p.FLOWTIME, s.FLOWTIME) AS FLOWTIME
  FROM p FULL OUTER JOIN s ON p.DEVICE_ID = s.DEVICE_ID AND p.FLOWTIME = s.FLOWTIME
 WHERE p.DEVICE_ID IS NULL OR s.DEVICE_ID IS NULL
 ORDER BY 1, 3, 2;
```

Rows in both with different values:

```sql
WITH p AS (
    SELECT * FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION
     WHERE SOURCE = '<org_id>' AND FLOWTIME >= '<from>'::TIMESTAMP_TZ AND FLOWTIME < '<to>'::TIMESTAMP_TZ
), s AS (
    SELECT * FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION_SHADOW
     WHERE SOURCE = '<org_id>' AND FLOWTIME >= '<from>'::TIMESTAMP_TZ AND FLOWTIME < '<to>'::TIMESTAMP_TZ
)
SELECT CASE
           WHEN p.TOTAL_READING IS DISTINCT FROM s.TOTAL_READING THEN 'reading_changed'
           WHEN p.PROFILE_DATE IS DISTINCT FROM s.PROFILE_DATE THEN 'other_profile'
           ELSE 'rule_differs'
       END AS KIND,
       p.DEVICE_ID, p.FLOWTIME, p.PROFILE_DATE, s.PROFILE_DATE AS SHADOW_PROFILE_DATE,
       p.TOTAL_READING, s.TOTAL_READING AS SHADOW_TOTAL,
       p.IRRIGATION_READING, s.IRRIGATION_READING AS SHADOW_IRRIGATION
  FROM p JOIN s ON p.DEVICE_ID = s.DEVICE_ID AND p.FLOWTIME = s.FLOWTIME
 WHERE p.TOTAL_READING IS DISTINCT FROM s.TOTAL_READING
    OR p.NON_IRRIGATION_READING IS DISTINCT FROM s.NON_IRRIGATION_READING
    OR p.IRRIGATION_READING IS DISTINCT FROM s.IRRIGATION_READING
    OR p.TIMESTAMP IS DISTINCT FROM s.TIMESTAMP
 ORDER BY 1, 3, 2;
```

Differences that are expected, because the two run at different times (each org DAG after its own load, the task at 06:00 Pacific):

- Hours loaded between the two runs, or of a day still in progress, are on one side until the other side's next run.
- A reading loaded about 30 days late can fall inside one run's window and outside the other's, and stays on one side.
- A meter seen for the first time has no profile until the task builds one, so the two can gain its rows on different days.
- Profiles can be renewed between the two runs, above all on the first day of a month (`other_profile`).
- A reading corrected between the two runs (`reading_changed`).
- A day on which the shadow detection or the task failed.

**Passing**: every district has rows; no hour is stored twice; no `rule_differs` row; every row on one side only, or `other_profile` or `reading_changed` row, is explained by one of the reasons above. A row that is on one side only because of timing is gone when the query is run again after both have run. An unexplained difference stops the cutover.

Also note the duration of each `detect-irrigation-*` task. The task's limit is 2 hours, and Snowflake cancels any of its statements after 35 minutes.

### What shadow does not exercise

- The profile renewal by ami-connect: shadow reads the profiles the task builds.
- `event-resync` and the demo DAG on the new code: until `live` they call the Snowflake procedure.
- `WATERTOWNWATERDISTRICT`: it gets no shadow rows.

## 3. Switch to live

### 3.1 The monthly profile renewal fits the time limit

On the first run of a month every active meter's profile is renewed, and from `live` on the detection task does it. **Shadow does not measure this**: it renews no profiles. Snowflake cancels each statement of the daily detection after 35 minutes (`IRRIGATION_STATEMENT_TIMEOUT_SECONDS`), so see how long the Snowflake task's latest full monthly renewal took for each district.

The profiles say when each district's renewal ran:

```sql
SELECT SOURCE, PROFILE_DATE, COMPUTED_AT, COUNT(*) AS METERS
  FROM CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE
 WHERE PROFILE_DATE >= DATE_TRUNC('month', CURRENT_DATE())
 GROUP BY 1, 2, 3
 ORDER BY 3;
```

Take the date with the most meters per district, and match each `COMPUTED_AT` to the start of an insert in the query history (a role with access to `SNOWFLAKE.ACCOUNT_USAGE`; **to confirm** which):

```sql
SELECT START_TIME, TOTAL_ELAPSED_TIME / 1000 AS SECONDS, QUEUED_OVERLOAD_TIME / 1000 AS SECONDS_QUEUED,
       WAREHOUSE_NAME, WAREHOUSE_SIZE
  FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
 WHERE QUERY_TYPE = 'INSERT'
   AND QUERY_TEXT ILIKE '%IRRIGATION_METER_PROFILE%'
   AND START_TIME >= DATE_TRUNC('month', CURRENT_DATE())
 ORDER BY START_TIME;
```

Then look at the warehouse ami-connect uses, the `warehouse` of the sink's secret:

```sql
SHOW WAREHOUSES LIKE '<warehouse>';
SHOW PARAMETERS LIKE 'STATEMENT_TIMEOUT_IN_SECONDS' IN WAREHOUSE <warehouse>;
```

A lower limit on the warehouse applies instead of the 35 minutes. Go on only if every district's renewal took less than half the limit that applies, on a warehouse no larger than ami-connect's. If not, or if ami-connect's warehouse is smaller than the task's and the margin is not clear, change the warehouse or the limit first: a renewal that is always cancelled makes the task fail every day.

### 3.2 The switch

Pick a time after the day's DAG runs have finished and well away from 06:00 Pacific. The order matters: at no point may two things write the production table.

1. No run in progress (the check in "Who and where"), and nobody is calling the procedures by hand.
2. Repeat the comparison of the overrides of step 1.8, now: the function in Snowflake may have changed since. `config get` must show the same value for every district it lists but `WATERTOWNWATERDISTRICT`.
3. Suspend the task (as its owner, **to confirm**):

   ```sql
   ALTER TASK CADC_AMI.WAVELET.IRRIGATION_DETECTION_DAILY SUSPEND;
   SHOW TASKS LIKE 'IRRIGATION_DETECTION_DAILY' IN SCHEMA CADC_AMI.WAVELET;
   ```

   Expected: `suspended`.
4. A run that had already started goes on after the suspend. Expected here: no row in state `EXECUTING`.

   ```sql
   SELECT SCHEDULED_TIME, COMPLETED_TIME, STATE, ERROR_MESSAGE
     FROM TABLE(CADC_AMI.INFORMATION_SCHEMA.TASK_HISTORY(
              TASK_NAME => 'IRRIGATION_DETECTION_DAILY',
              SCHEDULED_TIME_RANGE_START => DATEADD('day', -1, CURRENT_TIMESTAMP())))
    ORDER BY SCHEDULED_TIME DESC;
   ```

5. Check again that no run is in progress, then:

   ```
   python cli.py config update-irrigation-detection live --profile <profile>
   ```

   `config get` shows `live`.
6. Confirm the DAGs were rebuilt: the graphs look the same as in shadow, so open the trigger form of `event-resync`. The description of `recompute_detection` now says it takes the `irrigation_detection` pool. Wait until it does.

Hours not yet classified at the switch are picked up by the first live runs, which look back 30 days.

## 4. The next day

- Every district's `detect-irrigation-*` task succeeded, within 2 hours, with `... rows added to wavelet.global_irrigation_detection` in its log.
- The same logs have `Irrigation profiles for <org_id>: N written`. 0 is normal in the middle of a month; on the first run of a month every active meter gets one.
- `SELECT SOURCE, MAX(FLOWTIME), MAX(PROFILE_DATE) FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION WHERE TIMESTAMP >= DATEADD('day', -7, CURRENT_TIMESTAMP()) GROUP BY 1 ORDER BY 1;` shows every district current.
- Check 4b of `sql/irrigation_detection_profile.sql` shows only readings loaded after their district's detection.
- `WATERTOWNWATERDISTRICT-demo-data-dag` succeeded, and its `detect_irrigation` task shows pool `irrigation_detection`.
- One small recompute: trigger `event-resync` for one district with `event_types` irrigation, `start_date` a few days ago, `end_date` empty, `recompute_detection` true, `environments` dev, and a reason. Expected: all three tasks succeed and the recompute logs `irrigation recompute complete for <org_id>: X rows deleted, Y inserted`. This also asks the dev Wavelet environment to resync that range.

### Enable the coverage check

Only after that first complete daily cycle in `live`. The sink id is under `sinks` in `config get`.

```
python cli.py config add-data-quality-checks <sink_id> snowflake-irrigation-detection-coverage --profile <profile>
```

The DAG `ami_data_quality_checks_dag` then has a task of that name (it runs at 04:00 UTC). See [pipeline.md](pipeline.md) for what it can report harmlessly.

### The first run of the next month

It is the first renewal of every profile by ami-connect. Watch each district's `detect-irrigation-*` task: its duration, `Irrigation profiles for <org_id>: N written`, and that its log has no `Could not renew irrigation profiles`. That message means the renewal failed, cancelled at the time limit or otherwise: the hours are classified with the older profiles and the renewal is tried once more, and if it fails again the task fails. If a renewal is cancelled at the limit, it will be every day: change the warehouse or the limit, or go back.

## Going back

### From shadow to snowflake_task

With no run in progress:

```
python cli.py config update-irrigation-detection snowflake_task --profile <profile>
```

The task was never suspended. Before trying shadow again, drop and clone the shadow table anew, and restart the comparison.

### From live to snowflake_task

1. No run in progress, so that no detection task is running or queued.
2. `python cli.py config update-irrigation-detection snowflake_task --profile <profile>`
3. Confirm the DAGs were rebuilt: the `detect-irrigation-*` tasks are gone from the graphs. Check once more that none is still running: a task that was running goes on writing.
4. If the coverage check was enabled, disable it:

   ```
   python cli.py config remove-data-quality-checks <sink_id> snowflake-irrigation-detection-coverage --profile <profile>
   ```

5. Resume the task:

   ```sql
   ALTER TASK CADC_AMI.WAVELET.IRRIGATION_DETECTION_DAILY RESUME;
   SHOW TASKS LIKE 'IRRIGATION_DETECTION_DAILY' IN SCHEMA CADC_AMI.WAVELET;
   ```

   Expected: `started`. The next morning its history shows `SUCCEEDED`. It classifies what has no row in the last 30 days and leaves the rows written in `live` as they are.

A district onboarded while live is not in `IRRIGATION_DISTRICT_OVERRIDES`, so the task does not detect it until it is added there.

### Rolling the code back

Only in `snowflake_task`. Older code loads **no DAGs** if a source still has an override, or a sink still has the coverage check.

1. Remove the coverage check (step 4 above).
2. For every source with an override: `python cli.py config update-source <org_id> --unset irrigation_district_override --profile <profile>`
3. `config get` shows no override and no such check.
4. Revert on `main` and deploy. The server deploys `main`, and a revert that touches `sql/` has to be deployed by hand (step 1.5).

The configuration column, the pool and the shadow table can stay.

## Things to know while operating

- Snowflake cancels a statement of the daily detection after 35 minutes, so that none goes on after the task's 2 hour limit. A cancelled profile renewal leaves the hours classified with the older profiles. The recompute (event-resync and demo DAG) has no such limit: it commits in one transaction of its own.
- When detection fails and the loads succeeded, post processing still runs and the DAG run is marked **success**. The alert is still sent: act on it, not on the run's color.
- When a load fails in a DAG with detection, two alerts are sent: one for the load, one from post processing, which refuses to run.
- A mode change while runs are in progress: going from `snowflake_task` to `shadow` or `live` adds the detection task to running runs, and it can run beside or after a post processing that had already started. Going back marks an unstarted detection task as removed; a queued one fails with an alert; a running one finishes writing. Between `shadow` and `live`, a task uses the mode in force when it starts. This comes from reading the code and Airflow's, and has not been tried.
- Only one detection, recompute or demo detection runs at a time (the pool). The demo task retries 3 times with a 2 hour limit each, so if it hangs it can hold the pool for about 8 hours in total. A recompute can hold it for 6.
- `backfill-irrigation-detection` with a past `--end-date`, on a district whose readings are stored in UTC: the events build selects days by the stored clock time, so the hours of the last Pacific evening, which have the next day's date there, are left out of it. Daily runs cover the last 30 days; for an older end date run `python cli.py backfill-irrigation --org-ids <org_id> --start-date <a day before the end date> --profile <profile>`, which runs through today.

## Clean-up, later and as a separate change

Only after the cutover is signed off. **Once the task and procedures are dropped, going back to `snowflake_task` is no longer possible.**

First change the code, in a pull request, until none of these users remain (search again, for example `git grep -in 'irrigation_district_overrides\|recompute_irrigation\|run_all_irrigation\|refresh_irrigation_profiles\|irrigation_amount\|detect_irrigation_v4\|irrigation_detection_daily'`):

| Object | Used by |
| --- | --- |
| task `IRRIGATION_DETECTION_DAILY` | `recompute_irrigation_detection` in `amiadapters/storage/snowflake.py` |
| `RUN_ALL_IRRIGATION` | the task; the behavior test |
| `RECOMPUTE_IRRIGATION` | `recompute_irrigation_detection` (event-resync); `amiadapters/demo_data.py` and `demo_data_dags.py`; the behavior test |
| `REFRESH_IRRIGATION_PROFILES` | the other two procedures; the behavior test |
| `IRRIGATION_AMOUNT` | the procedures; check 4a of the SQL file; the behavior test |
| `IRRIGATION_DISTRICT_OVERRIDES` | the procedures; `is_detected_by_snowflake_task` (`backfill-irrigation-detection`); checks 4a to 4e; the behavior test |
| `DETECT_IRRIGATION_V4` | the behavior test; kept to reproduce rows written before the profiles (decide whether that is still needed) |
| `GLOBAL_IRRIGATION_DETECTION_SHADOW` | `detect_irrigation` in `amiadapters/adapters/base.py`, in `shadow` |

One thing the procedure can do and the `event-resync` DAG cannot: recompute only a range that ended more than 28 days ago. The DAG refuses such an end date, so there it means recomputing from the first day through today. **Decide on a replacement before dropping `RECOMPUTE_IRRIGATION`**, or accept the longer recompute.

The behavior test builds its schema from `sql/irrigation_detection_profile.sql` and calls these objects, so **it changes first**, or its check fails. Unit tests and `docs/pipeline.md` mention them too. In the same change, or after it, remove the `snowflake_task` and `shadow` code paths.

Then, in production, keep a copy of each definition (`SELECT GET_DDL(...)`; `DETECT_IRRIGATION_V4` is not in this repository), check that nothing outside this repository uses them (**to confirm**), and drop:

```sql
DROP TASK CADC_AMI.WAVELET.IRRIGATION_DETECTION_DAILY;
DROP PROCEDURE CADC_AMI.WAVELET.RUN_ALL_IRRIGATION();
DROP PROCEDURE CADC_AMI.WAVELET.RECOMPUTE_IRRIGATION(VARCHAR, DATE, DATE, BOOLEAN);
DROP PROCEDURE CADC_AMI.WAVELET.REFRESH_IRRIGATION_PROFILES(VARCHAR, TIMESTAMP_TZ, TIMESTAMP_TZ);
DROP FUNCTION CADC_AMI.WAVELET.IRRIGATION_AMOUNT(FLOAT, FLOAT, BOOLEAN, FLOAT);
DROP FUNCTION CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES();
DROP TABLE CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION_SHADOW;
-- with the argument types SHOW USER FUNCTIONS reports
DROP FUNCTION CADC_AMI.WAVELET.DETECT_IRRIGATION_V4(<argument types>);
```

Keep `GLOBAL_IRRIGATION_DETECTION` and `IRRIGATION_METER_PROFILE`: the pipeline uses them.
