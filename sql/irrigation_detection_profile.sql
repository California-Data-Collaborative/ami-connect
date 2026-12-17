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
--     winter and summer medians, whether the gate passes), computed from the meter's readings of the two years up to
--     its last reading and renewed on the first run of each calendar month. Two years always hold two summers and two
--     winters, and the window does not grow. A meter with less history is judged on what it has, and a meter seen for
--     the first time has its figures rebuilt every day for its first 15 days.
--   * IRRIGATION_AMOUNT is the detector's row rule as one SQL expression over a reading and its meter's profile. The
--     daily run, the recompute and the checks below all call it, so they cannot disagree. DETECT_IRRIGATION_V4 is no
--     longer called; it stays in place for reproducing rows written before this script.
--   * RUN_ALL_IRRIGATION classifies every reading of the last 30 days that has no detection row, instead of a window
--     behind the newest classified hour, and records on each row the date of the profile it used. Thirty days is what
--     the post-processor rebuilds leaks and irrigation events over after every load, so the pipeline has one rule: a
--     reading up to about 30 days late is handled by the daily runs, a later one needs a backfill. (At the edge the two
--     windows are counted from different moments of the day, so a reading 29 or 30 days late can miss the events.)
--     The same holds after an outage: hours that are loaded more than 30 days after they happened wait for the
--     recompute. Check 4c lists them. As before this script, a detection row is never rewritten: a reading whose value
--     is corrected after it was classified keeps its row until its day is recomputed (check 4a counts those).
--   * RECOMPUTE_IRRIGATION replaces an agency's detection rows for a range of Pacific days in one transaction, with the same
--     rule and the meter's current profile. It is how history is brought under the rule (the 2026 rebuild) and how
--     readings loaded further back than 30 days get classified (followed by the irrigation event backfill). It is
--     also what follows a repair that removes or re-keys readings: the daily run only adds rows, it never removes
--     the row of a reading that is gone.
--   * IRRIGATION_DISTRICT_OVERRIDES is the list of agencies and their override, in one place. Adding an agency means
--     replacing that function only.
--
-- Nothing in ami-connect's code changes. The post-processor reads the detection table with "select distinct *" and
-- then uses the columns it names; the new column holds the same value on any two rows written for the same hour in
-- the same month, so rows that were exact duplicates before are still exact duplicates.
--
-- Run as the role that owns the detection table and procedure (USE ROLE AMI_CONNECT_ADMIN_ROLE as PRIMARY), in this
-- order, and only once the FLOWTIME backfill of sql/irrigation_detection_flowtime.sql has finished for every agency
-- (its step 4): a detection row counts as classified by its FLOWTIME, so a row still without one would be written
-- again.
--
-- 0. Once, as ACCOUNTADMIN (the owning role can create functions, procedures and tasks in the schema, not tables):
--      GRANT CREATE TABLE ON SCHEMA CADC_AMI.WAVELET TO ROLE AMI_CONNECT_ADMIN_ROLE;
-- 1. The profile table: run sql/irrigation_meter_profile.sql with the session's schema set to CADC_AMI.WAVELET.
-- 2. The column on the detection table (below). Existing rows keep it empty.
-- 3. The functions and the three procedures (below), RUN_ALL_IRRIGATION last and after the day's 06:00 Pacific run of
--    the task IRRIGATION_DETECTION_DAILY, so the next morning's run is the first under the new procedure.
--    Before replacing RUN_ALL_IRRIGATION, build the profiles one agency at a time, smallest first, and note how long
--    each takes. Build them in the Pacific calendar month of the first run under the new procedure: a profile dated
--    in an earlier month is due again, and the daily run would then build every agency's inside the task.
--    Also run check 4e first: the daily run writes nothing while an agency is over its limit of rows without FLOWTIME.
--      CALL CADC_AMI.WAVELET.REFRESH_IRRIGATION_PROFILES('<org_id>', DATEADD('day', -32, CURRENT_TIMESTAMP()), CURRENT_TIMESTAMP());
-- 4. The checks at the end, the morning after.
--
-- Do not run RECOMPUTE_IRRIGATION for an agency while the daily task is running, and do not call RUN_ALL_IRRIGATION by
-- hand while it runs: both write the same table, and two writers can each write the same hour.
--
-- An agency's override is not stored on its rows or profiles. After changing one in IRRIGATION_DISTRICT_OVERRIDES,
-- recompute that agency's history; until then check 4a reports the rows the old override decided as differing.

-- 2. The column. PROFILE_DATE names the profile a row was classified with.
ALTER TABLE CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION ADD COLUMN IF NOT EXISTS PROFILE_DATE DATE;

-- 3a. The agencies the detection runs for, each with its override: a jump of at least this size above the meter's
--     baseline counts as irrigation whatever the season. Same values as the list the procedure carried until now.
--     WATERTOWNWATERDISTRICT is the demo agency: its readings are copied forward from its 2025 readings, not
--     loaded by an adapter.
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
    SELECT 'cadc_south_tahoe',    21.0::FLOAT UNION ALL
    SELECT 'WATERTOWNWATERDISTRICT', 12.0::FLOAT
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

-- 3c. Profiles. A meter of the listed agencies (one agency when ONLY_ORG is given) that has a reading since
--     ACTIVE_SINCE gets a new profile, dated RUN_AT's Pacific date, when
--       it has none, or
--       its newest one is dated before RUN_AT's calendar month, or
--       its newest one is from an earlier day and thin: fewer than 360 readings (15 days of hours, about what the
--       detector was given before this script), on a meter whose first profile is less than 15 days old.
--     The profile is computed from the meter's readings of the two years up to its last reading, or from what it has
--     when its history is shorter. For a meter that is reporting that is the two years before the run, give or take
--     the days since its last reading; for a meter that has stopped (it is only asked about by a recompute) it is its
--     own last two years, whenever the recompute runs.
--     The figures are the ones DETECT_IRRIGATION_V4 derives from the rows it is given:
--       baseline       10th percentile of the non-zero readings; their median when there are 10 or fewer; 0 when none
--       winter median  median of the readings in January and February (Pacific months), 0 when there are none
--       summer median  the same for July and August
--       gate           passes when the summer median is at least 30 percent above the winter median; with a winter
--                      median under 0.1 the comparison is summer median / 0.1 instead
--     Running it twice on a day adds nothing the second time.
CREATE OR REPLACE PROCEDURE CADC_AMI.WAVELET.REFRESH_IRRIGATION_PROFILES(ONLY_ORG VARCHAR, ACTIVE_SINCE TIMESTAMP_TZ, RUN_AT TIMESTAMP_TZ)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
    scan_floor TIMESTAMP_TZ;
    profile_date DATE;
    profiles_written INTEGER DEFAULT 0;
BEGIN
    -- No history window starts before this: a meter's last reading is at or after ACTIVE_SINCE. It only narrows the
    -- scan of the readings; each meter's own window decides.
    scan_floor := DATEADD('year', -2, ACTIVE_SINCE);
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
        SELECT r.ORG_ID, r.DEVICE_ID, MAX(r.FLOWTIME) AS last_flowtime
        FROM CADC_AMI.AMI_CONNECT.READINGS r
        JOIN orgs o ON o.ORG = r.ORG_ID
        WHERE r.INTERVAL_VALUE IS NOT NULL
          AND r.FLOWTIME >= :ACTIVE_SINCE
          AND r.FLOWTIME < :RUN_AT
        GROUP BY r.ORG_ID, r.DEVICE_ID
    ),
    newest AS (
        SELECT p.SOURCE, p.DEVICE_ID, p.PROFILE_DATE, p.N_READINGS,
               MIN(p.PROFILE_DATE) OVER (PARTITION BY p.SOURCE, p.DEVICE_ID) AS first_profile_date
        FROM CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE p
        JOIN orgs o ON o.ORG = p.SOURCE
        QUALIFY ROW_NUMBER() OVER (PARTITION BY p.SOURCE, p.DEVICE_ID ORDER BY p.PROFILE_DATE DESC, p.COMPUTED_AT DESC) = 1
    ),
    due AS (
        SELECT a.ORG_ID, a.DEVICE_ID, DATEADD('year', -2, a.last_flowtime) AS history_start
        FROM active a
        LEFT JOIN newest n ON n.SOURCE = a.ORG_ID AND n.DEVICE_ID = a.DEVICE_ID
        WHERE n.DEVICE_ID IS NULL
           OR n.PROFILE_DATE < DATE_TRUNC('month', :profile_date)
           OR (n.PROFILE_DATE < :profile_date
               AND n.N_READINGS < 360
               AND n.first_profile_date > DATEADD('day', -15, :profile_date))
    ),
    history AS (
        SELECT r.ORG_ID, r.DEVICE_ID, d.history_start,
               GREATEST(r.INTERVAL_VALUE, 0) AS reading,
               MONTH(CONVERT_TIMEZONE('America/Los_Angeles', r.FLOWTIME)) AS month_num
        FROM CADC_AMI.AMI_CONNECT.READINGS r
        JOIN due d ON d.ORG_ID = r.ORG_ID AND d.DEVICE_ID = r.DEVICE_ID
        WHERE r.INTERVAL_VALUE IS NOT NULL
          AND r.FLOWTIME >= :scan_floor
          AND r.FLOWTIME >= d.history_start
          AND r.FLOWTIME < :RUN_AT
    ),
    figures AS (
        SELECT ORG_ID, DEVICE_ID, MIN(history_start) AS history_start,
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
    SELECT ORG_ID, DEVICE_ID, :profile_date, history_start, :RUN_AT, n_readings, n_nonzero,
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

-- 3d. The recompute. Replaces the agency's detection rows of the Pacific calendar days from FROM_DAY up to, not
--     including, TO_DAY with the classification of every reading of those days under the rule above and each meter's
--     current profile. Meters of the range that are due a profile get one first.
--     The days are Pacific days whatever offset the agency's readings are stored in, and both the rows removed and the
--     readings written are chosen by their instant (FLOWTIME), so readings re-stored under another offset are neither
--     doubled nor dropped at the ends of the range. A detection row without FLOWTIME has no reading; it is chosen by
--     its clock and removed.
--     One transaction, and two cases in which nothing is changed:
--       the range holds detection rows that have no reading with a value at their instant and ALLOW_REMOVAL is not
--       TRUE: the call returns a text starting NOTHING CHANGED with their number, split into rows without FLOWTIME,
--       rows whose reading has lost its value since it was classified, and rows whose reading is gone (removed, or
--       the row never came from READINGS). Call it again with TRUE once those numbers are understood; the rows are
--       then gone.
--       a reading of the range belongs to a meter that has no profile, and so was not written: the call fails.
CREATE OR REPLACE PROCEDURE CADC_AMI.WAVELET.RECOMPUTE_IRRIGATION(TARGET_ORG VARCHAR, FROM_DAY DATE, TO_DAY DATE, ALLOW_REMOVAL BOOLEAN)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
    run_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()::TIMESTAMP_TZ;
    range_start TIMESTAMP_TZ;
    range_end TIMESTAMP_TZ;
    known INTEGER DEFAULT 0;
    without_flowtime INTEGER DEFAULT 0;
    value_lost INTEGER DEFAULT 0;
    reading_gone INTEGER DEFAULT 0;
    unprofiled INTEGER DEFAULT 0;
    rows_deleted INTEGER DEFAULT 0;
    rows_inserted INTEGER DEFAULT 0;
    unknown_org EXCEPTION (-20001, 'RECOMPUTE_IRRIGATION: the org is not listed in IRRIGATION_DISTRICT_OVERRIDES');
    no_profile EXCEPTION (-20002, 'RECOMPUTE_IRRIGATION: nothing changed, the range holds readings of meters that have no profile');
BEGIN
    SELECT COUNT(*) INTO :known
    FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES())
    WHERE ORG = :TARGET_ORG;
    IF (known = 0) THEN
        RAISE unknown_org;
    END IF;

    -- Midnight Pacific of the two days, as instants
    range_start := TIMESTAMP_TZ_FROM_PARTS(YEAR(FROM_DAY), MONTH(FROM_DAY), DAY(FROM_DAY), 0, 0, 0, 0, 'America/Los_Angeles');
    range_end := TIMESTAMP_TZ_FROM_PARTS(YEAR(TO_DAY), MONTH(TO_DAY), DAY(TO_DAY), 0, 0, 0, 0, 'America/Los_Angeles');

    CALL CADC_AMI.WAVELET.REFRESH_IRRIGATION_PROFILES(:TARGET_ORG, :range_start, :run_at);

    BEGIN TRANSACTION;

    SELECT COUNT_IF(g.FLOWTIME IS NULL),
           COUNT_IF(g.FLOWTIME IS NOT NULL AND r.DEVICE_ID IS NOT NULL),
           COUNT_IF(g.FLOWTIME IS NOT NULL AND r.DEVICE_ID IS NULL)
      INTO :without_flowtime, :value_lost, :reading_gone
    FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION g
    LEFT JOIN (
        SELECT DEVICE_ID, FLOWTIME, MAX(INTERVAL_VALUE) AS value
        FROM CADC_AMI.AMI_CONNECT.READINGS
        WHERE ORG_ID = :TARGET_ORG AND FLOWTIME >= :range_start AND FLOWTIME < :range_end
        GROUP BY DEVICE_ID, FLOWTIME
    ) r ON r.DEVICE_ID = g.DEVICE_ID AND r.FLOWTIME = g.FLOWTIME
    WHERE g.SOURCE = :TARGET_ORG
      AND ((g.FLOWTIME >= :range_start AND g.FLOWTIME < :range_end)
           OR (g.FLOWTIME IS NULL AND g.TIMESTAMP >= TO_TIMESTAMP_NTZ(:FROM_DAY) AND g.TIMESTAMP < TO_TIMESTAMP_NTZ(:TO_DAY)))
      AND (r.DEVICE_ID IS NULL OR r.value IS NULL);
    IF (without_flowtime + value_lost + reading_gone > 0 AND NOT COALESCE(ALLOW_REMOVAL, FALSE)) THEN
        ROLLBACK;
        RETURN 'NOTHING CHANGED for ' || TARGET_ORG || ': ' || (without_flowtime + value_lost + reading_gone) || ' detection rows of the range would be removed (' || without_flowtime || ' without FLOWTIME, ' || value_lost || ' whose reading has lost its value, ' || reading_gone || ' whose reading is gone); call again with ALLOW_REMOVAL TRUE to remove them';
    END IF;

    DELETE FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION
    WHERE SOURCE = :TARGET_ORG
      AND ((FLOWTIME >= :range_start AND FLOWTIME < :range_end)
           OR (FLOWTIME IS NULL AND TIMESTAMP >= TO_TIMESTAMP_NTZ(:FROM_DAY) AND TIMESTAMP < TO_TIMESTAMP_NTZ(:TO_DAY)));
    rows_deleted := SQLROWCOUNT;

    INSERT INTO CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION
        (SOURCE, DEVICE_ID, TIMESTAMP, FLOWTIME, TOTAL_READING, NON_IRRIGATION_READING, IRRIGATION_READING, PROFILE_DATE)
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
          AND r.FLOWTIME >= :range_start AND r.FLOWTIME < :range_end AND r.FLOWTIME < :run_at
    )
    SELECT ORG_ID, DEVICE_ID, FLOWTIME::TIMESTAMP_NTZ, FLOWTIME,
           ROUND(reading, 4), ROUND(reading - irrigation, 4), ROUND(irrigation, 4),
           PROFILE_DATE
    FROM judged;
    rows_inserted := SQLROWCOUNT;

    -- The insert leaves out a reading whose meter has no profile. Any such reading means the range is not whole.
    SELECT COUNT(*) INTO :unprofiled
    FROM CADC_AMI.AMI_CONNECT.READINGS r
    LEFT JOIN (
        SELECT DISTINCT DEVICE_ID
        FROM CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE
        WHERE SOURCE = :TARGET_ORG
    ) p ON p.DEVICE_ID = r.DEVICE_ID
    WHERE r.ORG_ID = :TARGET_ORG
      AND r.INTERVAL_VALUE IS NOT NULL
      AND r.FLOWTIME >= :range_start AND r.FLOWTIME < :range_end AND r.FLOWTIME < :run_at
      AND p.DEVICE_ID IS NULL;
    IF (unprofiled > 0) THEN
        ROLLBACK;
        RAISE no_profile;
    END IF;
    COMMIT;
    RETURN 'irrigation recompute complete for ' || TARGET_ORG || ': ' || rows_deleted || ' rows deleted, ' || rows_inserted || ' inserted';
END;
$$;

-- 3e. The daily run, called by the task IRRIGATION_DETECTION_DAILY. Renews the profiles that are due, one agency at a
--     time, then classifies every reading since midnight Pacific 30 days back that has no detection row, the same 30
--     days the post-processor covers after every load. Readings that arrive later than that (Thousand Oaks pulls each
--     day again after 180 days) are left to RECOMPUTE_IRRIGATION, as late leaks are left to the leak backfill.
--     A reading and its detection row are the same hour when their FLOWTIME is equal; the clock TIMESTAMP is ambiguous
--     in the daylight-saving fall-back hour, and differs from the reading's clock when an agency's readings were
--     re-stored under another offset. So both sides are bounded by the same instant, not by the clock.
--     A detection row without FLOWTIME is one whose reading did not exist when FLOWTIME was filled; the post-processor
--     leaves such rows out, so if that reading appears later its hour is written as a new row. If more than 1 percent
--     of an agency's rows of the window have no FLOWTIME, the run writes nothing for any agency and fails, because it
--     would write that agency's hours a second time: either the FLOWTIME backfill was not finished before this
--     procedure went live, or readings of the window were removed after it. Check 4e names the agency; the remedy for
--     removed readings is RECOMPUTE_IRRIGATION with ALLOW_REMOVAL. Rows without FLOWTIME can only date from before
--     2026-11-30, so the guard has nothing to find once the window has moved past that day.
--     When an agency's profiles cannot be renewed, the run goes on: that agency's hours are judged with the newest
--     profiles it has and meters without any wait for the next run. After the rows are written the renewal is tried
--     once more for each agency it failed for, this time without catching the error, so a renewal that keeps failing
--     ends the run as failed with its own error text.
--     Calling it again adds nothing.
CREATE OR REPLACE PROCEDURE CADC_AMI.WAVELET.RUN_ALL_IRRIGATION()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
    run_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()::TIMESTAMP_TZ;
    first_day DATE;
    window_start TIMESTAMP_TZ;
    agency_org VARCHAR;
    profiles_failed VARCHAR DEFAULT ' ';
    not_filled INTEGER DEFAULT 0;
    rows_inserted INTEGER DEFAULT 0;
    listed CURSOR FOR
        SELECT ORG FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES()) ORDER BY ORG;
    listed_again CURSOR FOR
        SELECT ORG FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES()) ORDER BY ORG;
    flowtime_not_filled EXCEPTION (-20003, 'RUN_ALL_IRRIGATION: nothing written, more than 1 percent of an agency''s detection rows of the window have no FLOWTIME; check 4e of sql/irrigation_detection_profile.sql names the agency');
BEGIN
    -- The window starts at midnight Pacific, 30 days before today's Pacific date
    first_day := DATEADD('day', -30, CONVERT_TIMEZONE('America/Los_Angeles', run_at)::DATE);
    window_start := TIMESTAMP_TZ_FROM_PARTS(YEAR(first_day), MONTH(first_day), DAY(first_day), 0, 0, 0, 0, 'America/Los_Angeles');

    SELECT COUNT(*) INTO :not_filled
    FROM (
        SELECT g.SOURCE
        FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION g
        WHERE g.SOURCE IN (SELECT ORG FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES()))
          AND g.TIMESTAMP >= TO_TIMESTAMP_NTZ(:first_day)
        GROUP BY g.SOURCE
        HAVING COUNT_IF(g.FLOWTIME IS NULL) > 0.01 * COUNT(*)
    );
    IF (not_filled > 0) THEN
        RAISE flowtime_not_filled;
    END IF;

    FOR agency IN listed DO
        agency_org := agency.ORG;
        BEGIN
            CALL CADC_AMI.WAVELET.REFRESH_IRRIGATION_PROFILES(:agency_org, :window_start, :run_at);
        EXCEPTION
            WHEN OTHER THEN
                profiles_failed := profiles_failed || agency_org || ' ';
        END;
    END FOR;

    INSERT INTO CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION
        (SOURCE, DEVICE_ID, TIMESTAMP, FLOWTIME, TOTAL_READING, NON_IRRIGATION_READING, IRRIGATION_READING, PROFILE_DATE)
    WITH overrides AS (
        SELECT ORG, OVERRIDE
        FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES())
    ),
    classified AS (
        SELECT g.SOURCE, g.DEVICE_ID, g.FLOWTIME
        FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION g
        JOIN overrides o ON o.ORG = g.SOURCE
        WHERE g.FLOWTIME >= :window_start
    ),
    unclassified AS (
        SELECT r.ORG_ID, r.DEVICE_ID, r.FLOWTIME, r.INTERVAL_VALUE
        FROM CADC_AMI.AMI_CONNECT.READINGS r
        JOIN overrides o ON o.ORG = r.ORG_ID
        LEFT JOIN classified c ON c.SOURCE = r.ORG_ID AND c.DEVICE_ID = r.DEVICE_ID AND c.FLOWTIME = r.FLOWTIME
        WHERE r.INTERVAL_VALUE IS NOT NULL
          AND r.FLOWTIME >= :window_start AND r.FLOWTIME < :run_at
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
           PROFILE_DATE
    FROM judged;
    rows_inserted := SQLROWCOUNT;

    FOR agency IN listed_again DO
        agency_org := agency.ORG;
        IF (CONTAINS(profiles_failed, ' ' || agency_org || ' ')) THEN
            CALL CADC_AMI.WAVELET.REFRESH_IRRIGATION_PROFILES(:agency_org, :window_start, :run_at);
        END IF;
    END FOR;
    RETURN 'irrigation detection complete: ' || rows_inserted || ' new rows inserted';
END;
$$;

-- 4. Checks. The two statements below fix the moment the checks are taken at and the start of the daily run's window
--    (midnight Pacific 30 days back) as session variables, so the scans are limited to their days.
SET IRRIGATION_CHECK_AT = CURRENT_TIMESTAMP()::TIMESTAMP_TZ;
SET IRRIGATION_WINDOW_START = (
    SELECT TIMESTAMP_TZ_FROM_PARTS(YEAR(d), MONTH(d), DAY(d), 0, 0, 0, 0, 'America/Los_Angeles')
      FROM (SELECT DATEADD('day', -30, CONVERT_TIMEZONE('America/Los_Angeles', $IRRIGATION_CHECK_AT)::DATE) AS d));

-- 4a. Every row the new procedures wrote can be recomputed from its reading, the profile named on it and the agency's
--     override (the current one: see the note on overrides at the top). Per agency, over a range of clock time, on a
--     sample of meters (every meter when the divisor is 1). Expected: differing = 0 and no_profile = 0.
--     A detection row is never rewritten, so a reading that changed after it was classified (a re-pull that corrects a
--     value, or one that loses its value) is counted apart, as reading_changed, and is not a difference of the rule.
WITH stored AS (
    SELECT g.SOURCE, g.DEVICE_ID, g.FLOWTIME, g.TOTAL_READING, g.IRRIGATION_READING, g.PROFILE_DATE
      FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION g
     WHERE g.SOURCE = '<org_id>' AND g.TIMESTAMP >= '<from>' AND g.TIMESTAMP < '<to>'
       AND g.PROFILE_DATE IS NOT NULL
       AND ABS(HASH(g.DEVICE_ID)) % 100 = 0
), profiles AS (
    SELECT SOURCE, DEVICE_ID, PROFILE_DATE, BASELINE, PASSES_GATE
      FROM CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE
     WHERE SOURCE = '<org_id>'
   QUALIFY ROW_NUMBER() OVER (PARTITION BY SOURCE, DEVICE_ID, PROFILE_DATE ORDER BY COMPUTED_AT DESC) = 1
), overrides AS (
    SELECT ORG, OVERRIDE FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES())
)
SELECT COUNT(*) AS rows_checked,
       COUNT_IF(p.DEVICE_ID IS NULL) AS no_profile,
       COUNT_IF(r.DEVICE_ID IS NULL OR s.TOTAL_READING <> ROUND(GREATEST(r.INTERVAL_VALUE, 0), 4)) AS reading_changed,
       COUNT_IF(p.DEVICE_ID IS NOT NULL AND r.DEVICE_ID IS NOT NULL
                AND s.TOTAL_READING = ROUND(GREATEST(r.INTERVAL_VALUE, 0), 4)
                AND s.IRRIGATION_READING <> ROUND(CADC_AMI.WAVELET.IRRIGATION_AMOUNT(r.INTERVAL_VALUE, p.BASELINE, p.PASSES_GATE, o.OVERRIDE), 4)) AS differing,
       COUNT_IF(s.IRRIGATION_READING > 0) AS irrigating_stored
  FROM stored s
  JOIN overrides o ON o.ORG = s.SOURCE
  LEFT JOIN profiles p
    ON p.SOURCE = s.SOURCE AND p.DEVICE_ID = s.DEVICE_ID AND p.PROFILE_DATE = s.PROFILE_DATE
  LEFT JOIN CADC_AMI.AMI_CONNECT.READINGS r
    ON r.ORG_ID = s.SOURCE AND r.DEVICE_ID = s.DEVICE_ID AND r.FLOWTIME = s.FLOWTIME AND r.INTERVAL_VALUE IS NOT NULL
   AND r.FLOWTIME >= DATEADD('day', -2, '<from>'::TIMESTAMP_TZ) AND r.FLOWTIME < DATEADD('day', 2, '<to>'::TIMESTAMP_TZ);

-- 4b. Readings of the daily run's window that have no detection row, per agency and clock day. Right after a run of
--     the daily task there are none. Later in the day there are the readings loaded since that run; the next run
--     classifies them.
WITH overrides AS (
    SELECT ORG FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES())
), classified AS (
    SELECT g.SOURCE, g.DEVICE_ID, g.FLOWTIME
      FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION g JOIN overrides o ON o.ORG = g.SOURCE
     WHERE g.FLOWTIME >= $IRRIGATION_WINDOW_START
)
SELECT r.ORG_ID AS org, r.FLOWTIME::DATE AS clock_day, COUNT(*) AS readings_without_a_detection_row
  FROM CADC_AMI.AMI_CONNECT.READINGS r JOIN overrides o ON o.ORG = r.ORG_ID
  LEFT JOIN classified c ON c.SOURCE = r.ORG_ID AND c.DEVICE_ID = r.DEVICE_ID AND c.FLOWTIME = r.FLOWTIME
 WHERE r.INTERVAL_VALUE IS NOT NULL
   AND r.FLOWTIME >= $IRRIGATION_WINDOW_START AND r.FLOWTIME < $IRRIGATION_CHECK_AT
   AND c.DEVICE_ID IS NULL
 GROUP BY 1, 2
 ORDER BY 1, 2;

-- 4c. Readings older than the daily run's window, back to 200 days, that have no detection row, per agency and clock
--     day: hours loaded more than 30 days after they happened (an outage, a long lagged pull such as Thousand Oaks's
--     at 180 days). The daily run does not look at them; classify them with RECOMPUTE_IRRIGATION for those days, then
--     run the irrigation event backfill.
WITH overrides AS (
    SELECT ORG FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES())
), classified AS (
    SELECT g.SOURCE, g.DEVICE_ID, g.FLOWTIME
      FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION g JOIN overrides o ON o.ORG = g.SOURCE
     WHERE g.FLOWTIME >= DATEADD('day', -200, $IRRIGATION_CHECK_AT) AND g.FLOWTIME < $IRRIGATION_WINDOW_START
)
SELECT r.ORG_ID AS org, r.FLOWTIME::DATE AS clock_day, COUNT(*) AS readings_without_a_detection_row
  FROM CADC_AMI.AMI_CONNECT.READINGS r JOIN overrides o ON o.ORG = r.ORG_ID
  LEFT JOIN classified c ON c.SOURCE = r.ORG_ID AND c.DEVICE_ID = r.DEVICE_ID AND c.FLOWTIME = r.FLOWTIME
 WHERE r.INTERVAL_VALUE IS NOT NULL
   AND r.FLOWTIME >= DATEADD('day', -200, $IRRIGATION_CHECK_AT) AND r.FLOWTIME < $IRRIGATION_WINDOW_START
   AND c.DEVICE_ID IS NULL
 GROUP BY 1, 2
 ORDER BY 1, 2;

-- 4d. Every row the new procedures wrote carries its instant. Expected: without_flowtime = 0.
SELECT SOURCE, COUNT(*) AS rows_written, COUNT_IF(FLOWTIME IS NULL) AS without_flowtime
  FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION
 WHERE PROFILE_DATE IS NOT NULL
 GROUP BY 1 ORDER BY 1;

-- 4e. Detection rows of the daily run's window without FLOWTIME, per agency: what the daily run looks at before it
--     writes. It writes nothing for any agency while one of them has more than 1 percent.
SELECT g.SOURCE, COUNT(*) AS rows_in_window, COUNT_IF(g.FLOWTIME IS NULL) AS without_flowtime
  FROM CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION g
 WHERE g.SOURCE IN (SELECT ORG FROM TABLE(CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES()))
   AND g.TIMESTAMP >= TO_TIMESTAMP_NTZ(DATEADD('day', -30, CONVERT_TIMEZONE('America/Los_Angeles', $IRRIGATION_CHECK_AT)::DATE))
 GROUP BY 1 ORDER BY 1;
