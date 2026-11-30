-- The irrigation detection table, CADC_AMI.WAVELET.GLOBAL_IRRIGATION_DETECTION: one row per meter and hour, written by the
-- detection procedure (sql/irrigation_detection_profile.sql) and read by the post-processor to build irrigation events.
-- Columns as in production on 2026-11-25, plus FLOWTIME from PR #239, plus PROFILE_DATE and INSERTED_AT. TIMESTAMP is the
-- reading's clock time without its offset; FLOWTIME is the same hour as an instant, time zone included. PROFILE_DATE names
-- the meter profile the row was classified with (IRRIGATION_METER_PROFILE) and INSERTED_AT is when the row was written;
-- both are empty on rows written before the profile was introduced.
-- The behavior test (test/integration/snowflake_postprocessor_behavior_test.py) creates its copy from this file.
CREATE TABLE IF NOT EXISTS GLOBAL_IRRIGATION_DETECTION (
	SOURCE VARCHAR(16777216),
	DEVICE_ID VARCHAR(16777216),
	TIMESTAMP TIMESTAMP_NTZ(9),
	TOTAL_READING FLOAT,
	NON_IRRIGATION_READING FLOAT,
	IRRIGATION_READING FLOAT,
	FLOWTIME TIMESTAMP_TZ(9),
	PROFILE_DATE DATE,
	INSERTED_AT TIMESTAMP_TZ(9)
);
