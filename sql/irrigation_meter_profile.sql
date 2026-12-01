-- The irrigation meter profile table, CADC_AMI.WAVELET.IRRIGATION_METER_PROFILE: one row per meter and profile date, written
-- by REFRESH_IRRIGATION_PROFILES (sql/irrigation_detection_profile.sql). A profile holds the figures the detector compares
-- every hour of the meter against: the baseline (the meter's normal use) and whether the meter passes the seasonal gate
-- (summer use above winter use). They are computed from all the meter's readings from HISTORY_START to HISTORY_END, so a
-- row classified with a profile can be recomputed later from its reading, the profile and the agency's override.
-- Append-only. The current profile of a meter is its row with the newest PROFILE_DATE.
-- The behavior test (test/integration/snowflake_postprocessor_behavior_test.py) creates its copy from this file.
CREATE TABLE IF NOT EXISTS IRRIGATION_METER_PROFILE (
	SOURCE VARCHAR(16777216),
	DEVICE_ID VARCHAR(16777216),
	PROFILE_DATE DATE,
	HISTORY_START TIMESTAMP_TZ(9),
	HISTORY_END TIMESTAMP_TZ(9),
	N_READINGS NUMBER(38,0),
	N_NONZERO NUMBER(38,0),
	BASELINE FLOAT,
	N_WINTER NUMBER(38,0),
	WINTER_MEDIAN FLOAT,
	N_SUMMER NUMBER(38,0),
	SUMMER_MEDIAN FLOAT,
	PASSES_GATE BOOLEAN,
	COMPUTED_AT TIMESTAMP_TZ(9)
);
