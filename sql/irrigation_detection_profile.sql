-- Irrigation detection: judge every hour against a stored profile of its meter, and classify every hour that has a
-- reading and no detection row yet.
--
-- Before this script the daily procedure gave the detector (DETECT_IRRIGATION_V4) about two weeks of each meter's
-- readings, and the detector worked out the meter's baseline and its summer-against-winter comparison from those two
-- weeks. So the rule depended on the date of the run: a slice from November has no summer hours and no meter passes the
-- seasonal gate, a slice from July has no winter hours and almost every meter passes. The one-pass runs that loaded each
-- agency's history saw both seasons, so their rows follow a different rule from the daily rows. Separately, a reading
-- that arrived more than 15 days late was never classified.
--
-- After this script:
--   * IRRIGATION_METER_PROFILE holds, per meter, the figures the detector derives from a meter's history (baseline,
--     winter and summer medians, whether the gate passes), computed from the meter's readings of the two years before
--     the run and renewed on the first run of each calendar month. Two years always hold two summers and two winters,
--     and the window does not grow. A meter with less history is judged on what it has.
--   * IRRIGATION_AMOUNT is the detector's row rule as one SQL expression over a reading and its meter's profile. The
--     daily run, the recompute and the checks below all call it, so they cannot disagree. DETECT_IRRIGATION_V4 is no
--     longer called; it stays in place for reproducing rows written before this script.
--   * RUN_ALL_IRRIGATION classifies every reading of the last 30 days that has no detection row, instead of a window
--     behind the newest classified hour, and records on each row the profile date it used and when it was written.
--     Thirty days is what the post-processor rebuilds leaks and irrigation events over after every load, so the
--     pipeline has one rule: a reading up to 30 days late is handled by the daily runs, a later one needs a backfill.
--   * RECOMPUTE_IRRIGATION replaces an agency's detection rows for a range of days in one transaction, with the same
--     rule and the meter's current profile. It is how history is brought under the rule (the 2026 rebuild) and how
--     readings loaded further back than 30 days get classified (followed by the irrigation event backfill).
--   * IRRIGATION_DISTRICT_OVERRIDES is the list of agencies and their override, in one place. Adding an agency means
--     replacing that function only.
--
-- Run as the role that owns the detection table and procedure (USE ROLE AMI_CONNECT_ADMIN_ROLE as PRIMARY), in this
-- order. Nothing in ami-connect's code changes: the post-processor names the detection columns it reads.
--
-- 0. Once, as ACCOUNTADMIN (the owning role can create functions, procedures and tasks in the schema, not tables):
--      GRANT CREATE TABLE ON SCHEMA CADC_AMI.WAVELET TO ROLE AMI_CONNECT_ADMIN_ROLE;
-- 1. The profile table: run sql/irrigation_meter_profile.sql with the session's schema set to CADC_AMI.WAVELET.
-- 2. The two columns on the detection table (below). Existing rows keep them empty.
-- 3. The functions and the three procedures (below), RUN_ALL_IRRIGATION last and after the day's 06:00 Pacific run of
--    the task IRRIGATION_DETECTION_DAILY, so the next morning's run is the first under the new procedure.
--    Before replacing RUN_ALL_IRRIGATION, build the profiles one agency at a time, smallest first, and note how long
--    each takes (the daily run then finds them in place):
--      CALL CADC_AMI.WAVELET.REFRESH_IRRIGATION_PROFILES('<org_id>', DATEADD('day', -32, CURRENT_TIMESTAMP()), CURRENT_TIMESTAMP());
-- 4. The checks at the end, the morning after.
--
-- Do not run RECOMPUTE_IRRIGATION for an agency while the daily task is running: both write the same table, and the
-- daily run could classify an hour the recompute is about to write.

-- 2. The columns. PROFILE_DATE names the profile a row was classified with; INSERTED_AT is when the row was written.
ALTER TABLE CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION ADD COLUMN IF NOT EXISTS PROFILE_DATE DATE;
ALTER TABLE CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION ADD COLUMN IF NOT EXISTS INSERTED_AT TIMESTAMP_TZ;

-- 3a. The agencies the detection runs for, each with its override: a jump of at least this size above the meter's
--     baseline counts as irrigation whatever the season. Same values as the list the procedure carried until now.
CREATE OR REPLACE FUNCTION CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES()
RETURNS TABLE (ORG VARCHAR, OVERRIDE FLOAT)
AS
$$
    SELECT 'cadc_moulton_niguel', 16.0::FLOAT UNION ALL
    SELECT 'cadc_long_beach',     9.0::FLOAT  UNION ALL
    SELECT 'cadc_thousand_oaks',  11.0::FLOAT UNION ALL
    SELECT 'cadc_valley_county',  9.5::FLOAT  UNION ALL
    SELECT 'cadc_crescent',       19.0::FLOAT UNION ALL
    SELECT 'cadc_hills',          22.0::FLOAT UNION ALL
    SELECT 'cadc_roseville',      25.0::FLOAT UNION ALL
    SELECT 'cadc_south_tahoe',    21.0::FLOAT
$$;

-- 3b. The row rule of DETECT_IRRIGATION_V4, for one reading and its meter's profile. The hour is a spike when the
--     reading is at least 3 times the baseline (taken as at least 0.1) and its jump above the baseline is at least
--     baseline + 3. A spike is irrigation when its jump reaches the district override, or when the meter passes the
--     seasonal gate. The irrigation amount is the jump, capped at 100; otherwise 0. A negative reading counts as 0, and
--     a missing or zero override is 16, as in the detector.
CREATE OR REPLACE FUNCTION CADC_AMI.WAVELET.IRRIGATION_AMOUNT(READING FLOAT, BASELINE FLOAT, PASSES_GATE BOOLEAN, DISTRICT_OVERRIDE FLOAT)
RETURNS FLOAT
AS
$$
    IFF(
        GREATEST(READING, 0) >= 3 * GREATEST(BASELINE, 0.1::FLOAT)
        AND GREATEST(READING, 0) - BASELINE >= GREATEST(BASELINE + 3, 3)
        AND (
            GREATEST(READING, 0) - BASELINE >= IFF(COALESCE(DISTRICT_OVERRIDE, 0) = 0, 16.0::FLOAT, DISTRICT_OVERRIDE)
            OR COALESCE(PASSES_GATE, FALSE)
        ),
        LEAST(GREATEST(READING, 0) - BASELINE, 100),
        0
    )::FLOAT
$$;

-- 3c. Profiles. Every meter of the listed agencies (one agency when ONLY_ORG is given) that has a reading since
--     ACTIVE_SINCE and no profile dated in RUN_AT's calendar month (Pacific) gets one, computed from its readings of
--     the two years up to RUN_AT, or from what it has when its history is shorter. The figures are the ones
--     DETECT_IRRIGATION_V4 derives from the rows it is given:
--       baseline       10th percentile of the non-zero readings; their median when there are 10 or fewer; 0 when none
--       winter median  median of the readings in January and February (Pacific months), 0 when there are none
--       summer median  the same for July and August
--       gate           passes when the summer median is at least 30 percent above the winter median; with a winter
--                      median under 0.1 the comparison is summer median / 0.1 instead
--     Running it twice in a month adds nothing the second time.
CREATE OR REPLACE PROCEDURE CADC_AMI.WAVELET.REFRESH_IRRIGATION_PROFILES(ONLY_ORG VARCHAR, ACTIVE_SINCE TIMESTAMP_TZ, RUN_AT TIMESTAMP_TZ)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
    history_start TIMESTAMP_TZ;
    profile_date DATE;
    profiles_written INTEGER DEFAULT 0;
BEGIN
    history_start := DATEADD('year', -2, RUN_AT);
    profile_date := CONVERT_TIMEZONE('America/Los_Angeles', RUN_AT)::DATE;
    INSERT INTO CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE
        (SOURCE, DEVICE_ID, PROFILE_DATE, HISTORY_START, HISTORY_END, N_READINGS, N_NONZERO, BASELINE,
         N_WINTER, WINTER_MEDIAN, N_SUMMER, SUMMER_MEDIAN, PASSES_GATE, COMPUTED_AT)
    WITH orgs AS (
        SELECT ORG
        FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES())
        WHERE :ONLY_ORG IS NULL OR ORG = :ONLY_ORG
    ),
    active AS (
        SELECT DISTINCT r.ORG_ID, r.DEVICE_ID
        FROM CADC_AMI.AMI_CONNECT.READINGS r
        JOIN orgs o ON o.ORG = r.ORG_ID
        WHERE r.INTERVAL_VALUE IS NOT NULL
          AND r.FLOWTIME >= :ACTIVE_SINCE
          AND r.FLOWTIME < :RUN_AT
    ),
    profiled_this_month AS (
        SELECT DISTINCT SOURCE, DEVICE_ID
        FROM CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE
        WHERE PROFILE_DATE >= DATE_TRUNC('month', :profile_date)
    ),
    due AS (
        SELECT a.ORG_ID, a.DEVICE_ID
        FROM active a
        LEFT JOIN profiled_this_month p ON p.SOURCE = a.ORG_ID AND p.DEVICE_ID = a.DEVICE_ID
        WHERE p.DEVICE_ID IS NULL
    ),
    history AS (
        SELECT r.ORG_ID, r.DEVICE_ID,
               GREATEST(r.INTERVAL_VALUE, 0) AS reading,
               MONTH(CONVERT_TIMEZONE('America/Los_Angeles', r.FLOWTIME)) AS month_num
        FROM CADC_AMI.AMI_CONNECT.READINGS r
        JOIN due d ON d.ORG_ID = r.ORG_ID AND d.DEVICE_ID = r.DEVICE_ID
        WHERE r.INTERVAL_VALUE IS NOT NULL
          AND r.FLOWTIME >= :history_start
          AND r.FLOWTIME < :RUN_AT
    ),
    figures AS (
        SELECT ORG_ID, DEVICE_ID,
               COUNT(*) AS n_readings,
               COUNT_IF(reading > 0) AS n_nonzero,
               PERCENTILE_CONT(0.1) WITHIN GROUP (ORDER BY IFF(reading > 0, reading, NULL)) AS p10_nonzero,
               MEDIAN(IFF(reading > 0, reading, NULL)) AS median_nonzero,
               COUNT_IF(month_num IN (1, 2)) AS n_winter,
               COALESCE(MEDIAN(IFF(month_num IN (1, 2), reading, NULL)), 0)::FLOAT AS winter_median,
               COUNT_IF(month_num IN (7, 8)) AS n_summer,
               COALESCE(MEDIAN(IFF(month_num IN (7, 8), reading, NULL)), 0)::FLOAT AS summer_median
        FROM history
        GROUP BY ORG_ID, DEVICE_ID
    )
    SELECT ORG_ID, DEVICE_ID, :profile_date, :history_start, :RUN_AT, n_readings, n_nonzero,
           (CASE WHEN n_nonzero > 10 THEN p10_nonzero WHEN n_nonzero > 0 THEN median_nonzero ELSE 0 END)::FLOAT,
           n_winter, winter_median, n_summer, summer_median,
           IFF(winter_median < 0.1::FLOAT,
               summer_median / 0.1::FLOAT,
               (summer_median - winter_median) / NULLIF(winter_median, 0)) >= 0.30::FLOAT,
           CURRENT_TIMESTAMP()::TIMESTAMP_TZ
    FROM figures;
    profiles_written := SQLROWCOUNT;
    RETURN 'irrigation profiles: ' || profiles_written || ' written';
END;
$$;

-- 3d. The recompute. Replaces the agency's detection rows whose clock day is from FROM_DAY up to, not including, TO_DAY
--     with the classification of every reading of those days under the rule above and each meter's current profile.
--     Meters of the range without a profile this month get one first. One transaction: when the rows written do not
--     equal the readings of the range, nothing is changed and the call fails.
CREATE OR REPLACE PROCEDURE CADC_AMI.WAVELET.RECOMPUTE_IRRIGATION(TARGET_ORG VARCHAR, FROM_DAY DATE, TO_DAY DATE)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
    run_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()::TIMESTAMP_TZ;
    scan_from TIMESTAMP_TZ;
    scan_to TIMESTAMP_TZ;
    known INTEGER DEFAULT 0;
    expected INTEGER DEFAULT 0;
    rows_deleted INTEGER DEFAULT 0;
    rows_inserted INTEGER DEFAULT 0;
    unknown_org EXCEPTION (-20001, 'RECOMPUTE_IRRIGATION: the org is not listed in IRRIGATION_DISTRICT_OVERRIDES');
    count_mismatch EXCEPTION (-20002, 'RECOMPUTE_IRRIGATION: nothing changed, the rows written did not equal the readings of the range');
BEGIN
    SELECT COUNT(*) INTO :known
    FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES())
    WHERE ORG = :TARGET_ORG;
    IF (known = 0) THEN
        RAISE unknown_org;
    END IF;

    -- Instants two days either side of the range, whatever the session's time zone: they only narrow the scan, the
    -- day tests below decide
    scan_from := DATEADD('day', -2, FROM_DAY)::TIMESTAMP_TZ;
    scan_to := DATEADD('day', 2, TO_DAY)::TIMESTAMP_TZ;

    CALL CADC_AMI.WAVELET.REFRESH_IRRIGATION_PROFILES(:TARGET_ORG, :scan_from, :run_at);

    SELECT COUNT(*) INTO :expected
    FROM CADC_AMI.AMI_CONNECT.READINGS r
    WHERE r.ORG_ID = :TARGET_ORG
      AND r.INTERVAL_VALUE IS NOT NULL
      AND r.FLOWTIME >= :scan_from AND r.FLOWTIME < :scan_to AND r.FLOWTIME < :run_at
      AND r.FLOWTIME::DATE >= :FROM_DAY AND r.FLOWTIME::DATE < :TO_DAY;

    BEGIN TRANSACTION;

    DELETE FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION
    WHERE SOURCE = :TARGET_ORG
      AND TIMESTAMP >= TO_TIMESTAMP_NTZ(:FROM_DAY)
      AND TIMESTAMP < TO_TIMESTAMP_NTZ(:TO_DAY);
    rows_deleted := SQLROWCOUNT;

    INSERT INTO CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION
        (SOURCE, DEVICE_ID, TIMESTAMP, FLOWTIME, TOTAL_READING, NON_IRRIGATION_READING, IRRIGATION_READING,
         PROFILE_DATE, INSERTED_AT)
    WITH overrides AS (
        SELECT ORG, OVERRIDE
        FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES())
    ),
    current_profile AS (
        SELECT SOURCE, DEVICE_ID, PROFILE_DATE, BASELINE, PASSES_GATE
        FROM CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE
        WHERE SOURCE = :TARGET_ORG
        QUALIFY ROW_NUMBER() OVER (PARTITION BY SOURCE, DEVICE_ID ORDER BY PROFILE_DATE DESC, COMPUTED_AT DESC) = 1
    ),
    judged AS (
        SELECT r.ORG_ID, r.DEVICE_ID, r.FLOWTIME,
               GREATEST(r.INTERVAL_VALUE, 0) AS reading,
               p.PROFILE_DATE,
               CADC_AMI.WAVELET.IRRIGATION_AMOUNT(r.INTERVAL_VALUE, p.BASELINE, p.PASSES_GATE, o.OVERRIDE) AS irrigation
        FROM CADC_AMI.AMI_CONNECT.READINGS r
        JOIN current_profile p ON p.SOURCE = r.ORG_ID AND p.DEVICE_ID = r.DEVICE_ID
        JOIN overrides o ON o.ORG = r.ORG_ID
        WHERE r.ORG_ID = :TARGET_ORG
          AND r.INTERVAL_VALUE IS NOT NULL
          AND r.FLOWTIME >= :scan_from AND r.FLOWTIME < :scan_to AND r.FLOWTIME < :run_at
          AND r.FLOWTIME::DATE >= :FROM_DAY AND r.FLOWTIME::DATE < :TO_DAY
    )
    SELECT ORG_ID, DEVICE_ID, FLOWTIME::TIMESTAMP_NTZ, FLOWTIME,
           ROUND(reading, 4), ROUND(reading - irrigation, 4), ROUND(irrigation, 4),
           PROFILE_DATE, :run_at
    FROM judged;
    rows_inserted := SQLROWCOUNT;

    IF (rows_inserted <> expected) THEN
        ROLLBACK;
        RAISE count_mismatch;
    END IF;
    COMMIT;
    RETURN 'irrigation recompute complete for ' || TARGET_ORG || ': ' || rows_deleted || ' rows deleted, ' || rows_inserted || ' inserted';
END;
$$;

-- 3e. The daily run, called by the task IRRIGATION_DETECTION_DAILY. Renews the profiles that are due, then classifies
--     every reading of the last 30 days that has no detection row, the same 30 days the post-processor covers after
--     every load. Readings that arrive later than that (Thousand Oaks pulls each day again after 180 days) are left to
--     RECOMPUTE_IRRIGATION, as late leaks are left to the leak backfill. It first counts readings and
--     detection rows per agency and clock day, and looks for unclassified readings only in the days whose counts
--     differ. A reading and its detection row are the same hour when their FLOWTIME is equal; the clock TIMESTAMP is
--     ambiguous in the daylight-saving fall-back hour. Calling it again adds nothing.
CREATE OR REPLACE PROCEDURE CADC_AMI.WAVELET.RUN_ALL_IRRIGATION()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
    run_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()::TIMESTAMP_TZ;
    scan_from TIMESTAMP_TZ;
    first_day DATE;
    rows_inserted INTEGER DEFAULT 0;
BEGIN
    -- The window is the last 30 clock days counted from today's date in Pacific time. scan_from is an instant two
    -- days before it that only narrows the scan of the readings, whatever offset an agency's readings are stored in
    first_day := DATEADD('day', -30, CONVERT_TIMEZONE('America/Los_Angeles', run_at)::DATE);
    scan_from := DATEADD('day', -32, run_at);

    CALL CADC_AMI.WAVELET.REFRESH_IRRIGATION_PROFILES(NULL::VARCHAR, :scan_from, :run_at);

    INSERT INTO CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION
        (SOURCE, DEVICE_ID, TIMESTAMP, FLOWTIME, TOTAL_READING, NON_IRRIGATION_READING, IRRIGATION_READING,
         PROFILE_DATE, INSERTED_AT)
    WITH overrides AS (
        SELECT ORG, OVERRIDE
        FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES())
    ),
    reading_days AS (
        SELECT r.ORG_ID, r.FLOWTIME::DATE AS clock_day, COUNT(*) AS n
        FROM CADC_AMI.AMI_CONNECT.READINGS r
        JOIN overrides o ON o.ORG = r.ORG_ID
        WHERE r.INTERVAL_VALUE IS NOT NULL
          AND r.FLOWTIME >= :scan_from AND r.FLOWTIME < :run_at
          AND r.FLOWTIME::DATE >= :first_day
        GROUP BY r.ORG_ID, r.FLOWTIME::DATE
    ),
    detection_days AS (
        SELECT g.SOURCE, g.TIMESTAMP::DATE AS clock_day, COUNT(*) AS n
        FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION g
        JOIN overrides o ON o.ORG = g.SOURCE
        WHERE g.TIMESTAMP >= TO_TIMESTAMP_NTZ(:first_day)
        GROUP BY g.SOURCE, g.TIMESTAMP::DATE
    ),
    -- Days with a different number of readings and detection rows, in either direction: a day can hold detection
    -- rows whose reading has since lost its value, so fewer readings than rows does not mean nothing is missing
    open_days AS (
        SELECT r.ORG_ID, r.clock_day
        FROM reading_days r
        LEFT JOIN detection_days d ON d.SOURCE = r.ORG_ID AND d.clock_day = r.clock_day
        WHERE r.n <> COALESCE(d.n, 0)
    ),
    classified AS (
        SELECT g.SOURCE, g.DEVICE_ID, g.FLOWTIME
        FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION g
        JOIN open_days od ON od.ORG_ID = g.SOURCE AND od.clock_day = g.TIMESTAMP::DATE
        WHERE g.TIMESTAMP >= TO_TIMESTAMP_NTZ(:first_day)
          AND g.FLOWTIME IS NOT NULL
    ),
    unclassified AS (
        SELECT r.ORG_ID, r.DEVICE_ID, r.FLOWTIME, r.INTERVAL_VALUE
        FROM CADC_AMI.AMI_CONNECT.READINGS r
        JOIN open_days od ON od.ORG_ID = r.ORG_ID AND od.clock_day = r.FLOWTIME::DATE
        LEFT JOIN classified c ON c.SOURCE = r.ORG_ID AND c.DEVICE_ID = r.DEVICE_ID AND c.FLOWTIME = r.FLOWTIME
        WHERE r.INTERVAL_VALUE IS NOT NULL
          AND r.FLOWTIME >= :scan_from AND r.FLOWTIME < :run_at
          AND c.DEVICE_ID IS NULL
    ),
    current_profile AS (
        SELECT SOURCE, DEVICE_ID, PROFILE_DATE, BASELINE, PASSES_GATE
        FROM CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE
        QUALIFY ROW_NUMBER() OVER (PARTITION BY SOURCE, DEVICE_ID ORDER BY PROFILE_DATE DESC, COMPUTED_AT DESC) = 1
    ),
    judged AS (
        SELECT u.ORG_ID, u.DEVICE_ID, u.FLOWTIME,
               GREATEST(u.INTERVAL_VALUE, 0) AS reading,
               p.PROFILE_DATE,
               CADC_AMI.WAVELET.IRRIGATION_AMOUNT(u.INTERVAL_VALUE, p.BASELINE, p.PASSES_GATE, o.OVERRIDE) AS irrigation
        FROM unclassified u
        JOIN current_profile p ON p.SOURCE = u.ORG_ID AND p.DEVICE_ID = u.DEVICE_ID
        JOIN overrides o ON o.ORG = u.ORG_ID
    )
    SELECT ORG_ID, DEVICE_ID, FLOWTIME::TIMESTAMP_NTZ, FLOWTIME,
           ROUND(reading, 4), ROUND(reading - irrigation, 4), ROUND(irrigation, 4),
           PROFILE_DATE, :run_at
    FROM judged;
    rows_inserted := SQLROWCOUNT;
    RETURN 'irrigation detection complete: ' || rows_inserted || ' new rows inserted';
END;
$$;

-- 4. Checks.

-- 4a. Every row the new procedures wrote can be recomputed from its reading and the profile named on it. Per agency,
--     over a range of clock time, on a sample of meters (every meter when the divisor is 1). Expected: differing = 0.
--     reading_missing counts rows whose reading no longer has a value; they are listed, not a difference.
WITH stored AS (
    SELECT g.SOURCE, g.DEVICE_ID, g.FLOWTIME, g.IRRIGATION_READING, g.PROFILE_DATE
      FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION g
     WHERE g.SOURCE = '<org_id>' AND g.TIMESTAMP >= '<from>' AND g.TIMESTAMP < '<to>'
       AND g.PROFILE_DATE IS NOT NULL
       AND ABS(HASH(g.DEVICE_ID)) % 100 = 0
), overrides AS (
    SELECT ORG, OVERRIDE FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES())
)
SELECT COUNT(*) AS rows_checked,
       COUNT_IF(r.DEVICE_ID IS NULL) AS reading_missing,
       COUNT_IF(r.DEVICE_ID IS NOT NULL
                AND s.IRRIGATION_READING <> ROUND(CADC_AMI.WAVELET.IRRIGATION_AMOUNT(r.INTERVAL_VALUE, p.BASELINE, p.PASSES_GATE, o.OVERRIDE), 4)) AS differing,
       COUNT_IF(s.IRRIGATION_READING > 0) AS irrigating_stored
  FROM stored s
  JOIN CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE p
    ON p.SOURCE = s.SOURCE AND p.DEVICE_ID = s.DEVICE_ID AND p.PROFILE_DATE = s.PROFILE_DATE
  JOIN overrides o ON o.ORG = s.SOURCE
  LEFT JOIN CADC_AMI.AMI_CONNECT.READINGS r
    ON r.ORG_ID = s.SOURCE AND r.DEVICE_ID = s.DEVICE_ID AND r.FLOWTIME = s.FLOWTIME AND r.INTERVAL_VALUE IS NOT NULL;

-- 4b. No reading of the last 30 days is left unclassified. One row per agency and clock day whose counts differ.
--     Expected: no row with diff > 0 other than the current day. Rows with diff < 0 are detection rows whose reading
--     has since lost its value or been removed.
WITH overrides AS (
    SELECT ORG FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES())
), reading_days AS (
    SELECT r.ORG_ID AS org, r.FLOWTIME::DATE AS clock_day, COUNT(*) AS n
      FROM CADC_AMI.AMI_CONNECT.READINGS r JOIN overrides o ON o.ORG = r.ORG_ID
     WHERE r.INTERVAL_VALUE IS NOT NULL AND r.FLOWTIME::DATE >= DATEADD('day', -30, CURRENT_DATE())
       AND r.FLOWTIME < CURRENT_TIMESTAMP()
     GROUP BY 1, 2
), detection_days AS (
    SELECT g.SOURCE AS org, g.TIMESTAMP::DATE AS clock_day, COUNT(*) AS n
      FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION g JOIN overrides o ON o.ORG = g.SOURCE
     WHERE g.TIMESTAMP::DATE >= DATEADD('day', -30, CURRENT_DATE())
     GROUP BY 1, 2
)
SELECT COALESCE(r.org, d.org) AS org, COALESCE(r.clock_day, d.clock_day) AS clock_day,
       COALESCE(r.n, 0) AS readings, COALESCE(d.n, 0) AS detections, COALESCE(r.n, 0) - COALESCE(d.n, 0) AS diff
  FROM reading_days r FULL OUTER JOIN detection_days d ON d.org = r.org AND d.clock_day = r.clock_day
 WHERE COALESCE(r.n, 0) <> COALESCE(d.n, 0)
 ORDER BY 1, 2;

-- 4c. Every row the new procedures wrote carries its instant. Check 4a selects rows by clock time and joins readings on
--     FLOWTIME, so a row without FLOWTIME would only show there as a missing reading. Expected: without_flowtime = 0.
SELECT SOURCE, COUNT(*) AS rows_written, COUNT_IF(FLOWTIME IS NULL) AS without_flowtime
  FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION
 WHERE PROFILE_DATE IS NOT NULL
 GROUP BY 1 ORDER BY 1;
