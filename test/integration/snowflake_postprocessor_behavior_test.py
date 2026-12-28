"""
Behavior test for irrigation detection and leak and irrigation event building, on made-up meters.

Loads a few meters' hourly readings into a scratch schema in a separate test database, runs the
detection procedures from sql/irrigation_detection_profile.sql and the post-processor's leak and
irrigation steps on them, and checks:
- detection: every reading is classified once, readings that arrive late are classified too, each
  meter is judged against a profile of its last two years (so a daily run, a recompute and a single
  pass of the detector DETECT_IRRIGATION_V4 over those two years give the same rows), and each hour
  keeps its real moment (UTC-stored and Pacific-stored meters, the daylight-saving fall-back hour);
- the sink's detection: classify_irrigation_hours and replace_irrigation_hours, run after each procedure
  call at the same moment on their own copies of the detection and profile tables, leave the same rows;
  and the sink's row rule gives what the function IRRIGATION_AMOUNT gives over a grid of values around
  each of its limits (irrigation_amount_grid);
- the coverage check: it passes when every reading is classified, and fails once a recent detection row is
  gone;
- events: those that cross the seam between two post-processor windows stay whole, and leaks are
  not stacked.

Runs in GitHub's checks (.github/workflows/snowflake_behavior_tests.yml) as the test user
AMI_CONNECT_CI_SVC, whose role owns the test database CADC_AMI_CI and can use the production
detection function CADC_AMI.WAVELET.DETECT_IRRIGATION_V4, and nothing else in CADC_AMI.
The default unittest discovery (test*.py) skips this file.

Usage:
    AMI_CONNECT__SNOWFLAKE_CI_ACCOUNT=<account> \\
    AMI_CONNECT__SNOWFLAKE_CI_PRIVATE_KEY="$(cat <key.p8>)" \\
    python -m test.integration.snowflake_postprocessor_behavior_test

Optional: AMI_CONNECT__SNOWFLAKE_CI_USER, _ROLE, _WAREHOUSE, _DATABASE (defaults below) and
AMI_CONNECT__SNOWFLAKE_CI_RUN_ID (names the scratch schema; the workflow sets the GitHub run id) and
AMI_CONNECT__SNOWFLAKE_CI_KEEP=1 (keeps the scratch schema after the run, to inspect a failure).
"""

import datetime
import getpass
import logging
import operator
import os
import re
import unittest

import pytz

from amiadapters.configuration.base import create_snowflake_connection
from amiadapters.configuration.models import ConfiguredStorageSink, SnowflakeSecrets
from amiadapters.metrics.base import NOOP_METRICS
from amiadapters.storage.snowflake import (
    IRRIGATION_AMOUNT_SQL,
    SnowflakeIrrigationDetectionCoverageCheck,
    SnowflakeStorageSink,
)

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ENV = "AMI_CONNECT__SNOWFLAKE_CI_"
DEFAULTS = {
    "USER": "AMI_CONNECT_CI_SVC",
    "ROLE": "AMI_CONNECT_CI_ROLE",
    "WAREHOUSE": "AMI_CONNECT_CI_WH",
    "DATABASE": "CADC_AMI_CI",
}

ORG = "cadc_int_test"
OVERRIDE = 9.0
UTC = pytz.UTC
PACIFIC = pytz.timezone("America/Los_Angeles")

# The fixture: every hour from 2026-10-14 00:00 UTC to 2026-11-23 23:00 UTC (41 days). It contains the
# 2026-11-01 fall-back hour and the seam between the two post-processor windows below.
FIRST_HOUR = datetime.datetime(2026, 10, 14, 0, tzinfo=UTC)
LAST_HOUR = datetime.datetime(2026, 11, 23, 23, tzinfo=UTC)
FIRST_WINDOW = (
    datetime.datetime(2026, 10, 15, tzinfo=UTC),
    datetime.datetime(2026, 11, 13, tzinfo=UTC),
)
SECOND_WINDOW = (
    datetime.datetime(2026, 11, 14, tzinfo=UTC),
    datetime.datetime(2026, 11, 23, tzinfo=UTC),
)

# The detector's rule the values rely on (DETECT_IRRIGATION_V4): the baseline is the 10th percentile of a
# meter's nonzero readings; an hour is a spike when it is at least 3 times the baseline and at least
# baseline + 3 above it; a spike whose jump reaches the district override (9.0) is irrigation in any month.
# So a steady 1.0 CF with 20.0 CF hours classifies the 20.0 hours as irrigation and nothing else.
STEADY = 1.0
WATERING = 20.0
# A jump of 5.0 above the steady 1.0: a spike (it reaches baseline + 3) that stays under the district
# override (9.0), so it is irrigation only for a meter that passes the seasonal gate, which compares the
# meter's readings of July and August with those of January and February.
SMALL_JUMP = 6.0

# The procedures' "now". The test puts these in place of the current time in the SQL, so the 30-day window
# and the profile's calendar month do not depend on the day the test runs. The fixture is 41 days long, so
# it takes two runs two weeks apart to classify it, as the daily runs would.
FIRST_RUN_AT = "2026-11-10 06:00:00 -08:00"
SECOND_RUN_AT = "2026-11-24 06:00:00 -08:00"
DAY_AFTER_RUN_AT = "2026-11-25 06:00:00 -08:00"
NEXT_MONTH_RUN_AT = "2026-12-01 06:00:00 -08:00"


# The sink's own copies of the tables the procedures write
SINK_DETECTION = "sink_irrigation_detection"
SINK_PROFILE = "sink_irrigation_meter_profile"
# The tables' columns, without COMPUTED_AT. Instants are compared with the offset they are stored with.
_WITH_OFFSET = "TO_CHAR({}, 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM')"
COMPARED_TABLES = {
    "detection": (
        "GLOBAL_IRRIGATION_DETECTION",
        SINK_DETECTION,
        f"""SOURCE, DEVICE_ID, TIMESTAMP, {_WITH_OFFSET.format("FLOWTIME")}, TOTAL_READING,
            NON_IRRIGATION_READING, IRRIGATION_READING, PROFILE_DATE""",
    ),
    "profile": (
        "IRRIGATION_METER_PROFILE",
        SINK_PROFILE,
        f"""SOURCE, DEVICE_ID, PROFILE_DATE, {_WITH_OFFSET.format("HISTORY_START")},
            {_WITH_OFFSET.format("HISTORY_END")}, N_READINGS, N_NONZERO, BASELINE, N_WINTER, WINTER_MEDIAN,
            N_SUMMER, SUMMER_MEDIAN, PASSES_GATE""",
    ),
}


def _instant(run_at):
    return datetime.datetime.strptime(run_at, "%Y-%m-%d %H:%M:%S %z")


def _in(instant, start, end):
    return start <= instant <= end


def _seam_run(clock_tz, start_hour):
    """A 6-hour watering run that crosses midnight between 11/13 and 11/14 in the meter's own clock."""
    start = clock_tz.localize(datetime.datetime(2026, 11, 13, start_hour))
    return start, start + datetime.timedelta(hours=5)


# 22:00 to 03:00 UTC, and 21:00 to 02:00 Pacific, so neither run touches the meter's regular
# watering at 12:00 and 13:00 UTC (4 and 5 AM Pacific standard time) and each stays its own event
UTC_SEAM = _seam_run(UTC, 22)
PACIFIC_SEAM = _seam_run(PACIFIC, 21)
LEAK_ACROSS_WINDOW = (
    PACIFIC.localize(datetime.datetime(2026, 11, 12, 12)),
    PACIFIC.localize(datetime.datetime(2026, 11, 15, 11)),
)
LEAK_TWO_WINDOWS = (
    datetime.datetime(2026, 10, 16, 0, tzinfo=UTC),
    datetime.datetime(2026, 11, 20, 23, tzinfo=UTC),
)


def _irrigates(seam):
    def value(instant):
        if instant.hour in (12, 13) or _in(instant, *seam):  # instant is in UTC here
            return WATERING
        return STEADY

    return value


def _small_jumps(instant):
    return SMALL_JUMP if instant.hour == 18 else STEADY


def _waters_at_six(instant):
    return WATERING if instant.hour == 6 else STEADY


# Readings with more decimals than a detection row keeps, so its rounding shows. The baseline is the steady
# one, the hour at 8:00 UTC is irrigation and the one at 9:00 is no spike.
FRACTION_STEADY = 1.2345678
FRACTION_WATERING = 20.7654321
FRACTION_OTHER = 3.3333333


def _fractions(instant):
    return {8: FRACTION_WATERING, 9: FRACTION_OTHER}.get(instant.hour, FRACTION_STEADY)


NEGATIVE_HOUR = datetime.datetime(2026, 10, 20, 3, tzinfo=UTC)

# device id -> (stored offset, value for each UTC hour)
METERS = {
    "utc-irrigates": (UTC, _irrigates(UTC_SEAM)),
    "pacific-irrigates": (PACIFIC, _irrigates(PACIFIC_SEAM)),
    "leak-across-window": (
        PACIFIC,
        lambda instant: 1.0 if _in(instant, *LEAK_ACROSS_WINDOW) else 0.0,
    ),
    "leak-two-windows": (
        UTC,
        lambda instant: 0.5 if _in(instant, *LEAK_TWO_WINDOWS) else 0.0,
    ),
    "missing-flowtime": (PACIFIC, _irrigates(PACIFIC_SEAM)),
    "fractional": (PACIFIC, _fractions),
    "quiet": (UTC, lambda instant: 0.0),
    # A small jump every day. Whether it is irrigation depends on the meter's summer against its winter,
    # which come from the SEASONS readings below. gate-fails also has one negative reading.
    "gate-passes": (PACIFIC, _small_jumps),
    "gate-fails": (
        UTC,
        lambda instant: -1.0 if instant == NEGATIVE_HOUR else _small_jumps(instant),
    ),
    "no-winter": (PACIFIC, _small_jumps),
    "old-summer": (UTC, _small_jumps),
    # The readings of two of its days arrive after the first runs (LATE_FIRST, LATE_SECOND)
    "late-hours": (UTC, _waters_at_six),
}

# Readings from earlier in a meter's history, outside the days the procedure classifies: (year, month,
# value), twelve hours a day on the 10th to the 14th. They only feed the meter's profile, which is computed
# from the two years before the run.
SEASONS = {
    "gate-passes": [(2025, 7, 2.0), (2026, 1, 1.0)],  # summer twice the winter
    "gate-fails": [(2025, 7, 2.0), (2026, 1, 2.0)],  # no difference
    "no-winter": [(2025, 7, 2.0)],  # nothing to compare the summer with
    # Its only summer is more than two years back, so the profile does not see it
    "old-summer": [(2023, 7, 2.0), (2026, 1, 1.0)],
}

# Hours of late-hours that are loaded after the first runs, and after the first run of the next month
LATE_FIRST = (
    datetime.datetime(2026, 11, 10, 0, tzinfo=UTC),
    datetime.datetime(2026, 11, 10, 23, tzinfo=UTC),
)
LATE_SECOND = (
    datetime.datetime(2026, 11, 12, 0, tzinfo=UTC),
    datetime.datetime(2026, 11, 12, 23, tzinfo=UTC),
)
# Hours of late-hours that are loaded only before the run of the next month, when they are more than 30 days
# old: the daily run leaves them, the recompute classifies them
TOO_LATE = (
    datetime.datetime(2026, 10, 20, 0, tzinfo=UTC),
    datetime.datetime(2026, 10, 20, 5, tzinfo=UTC),
)
# A meter first seen with the late readings. Eight readings, so its baseline is their median (1.0), and the
# 30.0 hour is 29.0 above it.
FEW_READINGS_FROM = datetime.datetime(2026, 11, 22, 0, tzinfo=UTC)
FEW_READINGS = [1.0, 1.0, 1.0, 1.0, 30.0, 1.0, 1.0, 1.0]

# Readings of quiet (all 0.0) that lose their value before the run of the next month: as many as the readings
# of late-hours that arrive then, on the same clock day, so that day's count of readings does not change
NULLED = LATE_SECOND
# A meter whose only readings are more than two years before the runs: a day in 2024, one hour of watering
RETIRED_FROM = datetime.datetime(2024, 10, 20, 0, tzinfo=UTC)
RETIRED = [WATERING if hour == 6 else STEADY for hour in range(24)]

# Detection rows of missing-flowtime whose FLOWTIME the test removes: 150 hours inside the first window,
# about 2% of that window's detection rows for the org, above the post-processor's 1% guard.
MISSING_FROM = "2026-10-20 00:00"
MISSING_TO = "2026-10-26 06:00"


# The values the row rule of the sink and the function IRRIGATION_AMOUNT are compared on. 2.375 is a
# fraction a float holds exactly, so that a reading can equal a limit. Above a baseline of 3, "3 times the
# baseline" is the stricter of the two spike conditions, which the baseline of 5 is for.
GRID_BASELINES = (0.0, 0.05, 1.0, 2.375, 5.0)
GRID_OVERRIDES = (9.0, 0.0, None)
GRID_GATES = (True, False, None)


def irrigation_amount_grid():
    """(reading, baseline, passes_gate, override) around each limit of the row rule."""
    rows = []
    for baseline in GRID_BASELINES:
        for override in GRID_OVERRIDES:
            limits = (
                3 * max(baseline, 0.1),
                baseline + baseline + 3,
                baseline + (override or 16.0),
                baseline + 100,
            )
            readings = [-5.0, -0.5, 0.0, 0.123456789, baseline + 150.25]
            for limit in limits:
                readings += [limit - 0.001, limit, limit + 0.001]
            rows += [
                (reading, baseline, gate, override)
                for reading in readings
                for gate in GRID_GATES
            ]
    return rows


def modelled_irrigation_amount(
    reading,
    baseline,
    passes_gate,
    override,
    times=3,
    plus=3,
    cap=100,
    floor=0.0,
    reaches_times=operator.ge,
    reaches_plus=operator.ge,
    reaches_override=operator.ge,
):
    """
    The row rule in Python. The arguments after override are its parts, so that a test can change one and
    see that the grid notices.
    """
    if floor is not None:
        reading = max(reading, floor)
    jump = reading - baseline
    irrigating = (
        reaches_times(reading, times * max(baseline, 0.1))
        and reaches_plus(jump, max(baseline + plus, plus))
        and (reaches_override(jump, override or 16.0) or bool(passes_gate))
    )
    return float(min(jump, cap)) if irrigating else 0.0


def _float_sql(value):
    """The float as SQL text that reads back as the same float."""
    return "NULL" if value is None else f"'{value!r}'"


def _row(device_id, stored_tz, hour, value):
    return (device_id, hour.astimezone(stored_tz).isoformat(), value)


def _fixture_rows():
    """
    (device id, the reading's moment as ISO text with its stored offset, interval value), in four batches:
    the readings present from the start, those that arrive after the first runs, those that arrive
    before the run in the next month, and among the last those for hours more than 30 days back.
    """
    on_time, late_first, late_second, too_late = [], [], [], []
    hour = FIRST_HOUR
    while hour <= LAST_HOUR:
        for device_id, (stored_tz, value) in METERS.items():
            batch = on_time
            if device_id == "late-hours" and _in(hour, *LATE_FIRST):
                batch = late_first
            elif device_id == "late-hours" and _in(hour, *LATE_SECOND):
                batch = late_second
            elif device_id == "late-hours" and _in(hour, *TOO_LATE):
                batch = too_late
            batch.append(_row(device_id, stored_tz, hour, value(hour)))
        hour += datetime.timedelta(hours=1)
    for device_id, blocks in SEASONS.items():
        for year, month, value in blocks:
            for day in range(10, 15):
                for hour_of_day in range(12):
                    hour = datetime.datetime(year, month, day, hour_of_day, tzinfo=UTC)
                    on_time.append(_row(device_id, METERS[device_id][0], hour, value))
    for offset, value in enumerate(FEW_READINGS):
        hour = FEW_READINGS_FROM + datetime.timedelta(hours=offset)
        late_first.append(_row("few-readings", PACIFIC, hour, value))
    for offset, value in enumerate(RETIRED):
        hour = RETIRED_FROM + datetime.timedelta(hours=offset)
        on_time.append(_row("retired", UTC, hour, value))
    return on_time, late_first, late_second, too_late


def _insert_readings(cursor, rows):
    """
    Insert the fixture readings with each moment written out as text with its offset, so the stored offset
    is exactly the one an adapter would store (UTC or Pacific). Binding timezone-aware datetimes through the
    Python connector is not used: depending on its version and the batch size, it stores them in UTC or
    reinterprets them in the session time zone.
    """
    for i in range(0, len(rows), 500):
        values = ",\n".join(
            f"('{ORG}', '{d}', 'account-{d}', 'location-{d}', '{t}', {v}, 'CF', 0)"
            for d, t, v in rows[i : i + 500]
        )
        cursor.execute(f"""
            INSERT INTO READINGS (ORG_ID, DEVICE_ID, ACCOUNT_ID, LOCATION_ID, FLOWTIME, INTERVAL_VALUE, INTERVAL_UNIT, ESTIMATED)
            SELECT column1, column2, column3, column4,
                   TO_TIMESTAMP_TZ(column5, 'YYYY-MM-DD"T"HH24:MI:SSTZH:TZM'), column6, column7, column8
            FROM VALUES {values}
        """)


def _read_sql(name):
    with open(os.path.join(REPO_ROOT, "sql", name)) as f:
        return f.read()


RUN_AT_DEFAULT = "DEFAULT CURRENT_TIMESTAMP()::TIMESTAMP_TZ;"


def _detection_objects(qualified_schema, run_at):
    """
    The functions and procedures of sql/irrigation_detection_profile.sql, pointed at the scratch tables,
    given one district (the test org) and run_at in place of the current time.
    """
    sql = _read_sql("irrigation_detection_profile.sql")
    statements = re.findall(
        r"^CREATE OR REPLACE (?:FUNCTION|PROCEDURE) .*?^\$\$;",
        sql,
        flags=re.DOTALL | re.MULTILINE,
    )
    names = [
        re.match(r"CREATE OR REPLACE \w+ ([\w.]+)", s).group(1) for s in statements
    ]
    expected = [
        "CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES",
        "CADC_AMI.WAVELET.IRRIGATION_AMOUNT",
        "CADC_AMI.WAVELET.REFRESH_IRRIGATION_PROFILES",
        "CADC_AMI.WAVELET.RECOMPUTE_IRRIGATION",
        "CADC_AMI.WAVELET.RUN_ALL_IRRIGATION",
    ]
    if names != expected:
        raise AssertionError(
            f"sql/irrigation_detection_profile.sql defines {names}, the test expects {expected}"
        )
    # The district list becomes the test org alone
    statements[0], replaced = re.subn(
        r"(\nAS\n\$\$\n).*?(\n\$\$;)",
        lambda m: m.group(1) + f"    SELECT '{ORG}', {OVERRIDE}::FLOAT" + m.group(2),
        statements[0],
        count=1,
        flags=re.DOTALL,
    )
    if replaced != 1:
        raise AssertionError(
            "IRRIGATION_DISTRICT_OVERRIDES no longer has its list between 'AS', '$$' and '$$;'"
        )
    if sum(s.count(RUN_AT_DEFAULT) for s in statements) != 2:
        raise AssertionError(
            f"expected '{RUN_AT_DEFAULT}' once in RECOMPUTE_IRRIGATION and once in RUN_ALL_IRRIGATION"
        )
    return [
        s.replace("CADC_AMI.WAVELET.", f"{qualified_schema}.")
        .replace("CADC_AMI.AMI_CONNECT.READINGS", f"{qualified_schema}.READINGS")
        .replace(RUN_AT_DEFAULT, f"DEFAULT '{run_at}'::TIMESTAMP_TZ;")
        for s in statements
    ]


def _sources_table():
    """The statement of sql/configuration.sql that creates the table of configured sources."""
    return re.search(
        r"^CREATE TABLE if not exists configuration_sources \(.*?^\);",
        _read_sql("configuration.sql"),
        flags=re.DOTALL | re.MULTILINE,
    ).group(0)


def _shipped_district_list(qualified_schema):
    """The district list exactly as the SQL file has it, under another name, to see that it compiles."""
    sql = _read_sql("irrigation_detection_profile.sql")
    statement = re.search(
        r"^CREATE OR REPLACE FUNCTION CADC_AMI\.WAVELET\.IRRIGATION_DISTRICT_OVERRIDES\(\).*?^\$\$;",
        sql,
        flags=re.DOTALL | re.MULTILINE,
    ).group(0)
    return statement.replace(
        "CADC_AMI.WAVELET.IRRIGATION_DISTRICT_OVERRIDES",
        f"{qualified_schema}.IRRIGATION_DISTRICT_OVERRIDES_AS_SHIPPED",
    )


def _check_statements(qualified_schema, check_at):
    """
    The statements of section 4 of sql/irrigation_detection_profile.sql (the two SETs, then checks 4a to 4e),
    pointed at the scratch tables, taken at check_at, for the test org over the fixture's 2026 days, every meter.
    """
    sql = _read_sql("irrigation_detection_profile.sql")
    section = re.sub(
        r"^--.*\n", "", sql[sql.index("-- 4. Checks.") :], flags=re.MULTILINE
    )
    statements = [s.strip() for s in section.split(";\n") if s.strip()]
    now = "CURRENT_TIMESTAMP()::TIMESTAMP_TZ"
    if len(statements) != 7 or statements[0].count(now) != 1:
        raise AssertionError(
            f"section 4 of the SQL file no longer has two SET statements and five checks ({len(statements)} statements)"
        )
    statements[0] = statements[0].replace(now, f"'{check_at}'::TIMESTAMP_TZ")
    return [
        s.replace("CADC_AMI.WAVELET.", f"{qualified_schema}.")
        .replace("CADC_AMI.AMI_CONNECT.READINGS", f"{qualified_schema}.READINGS")
        .replace("'<org_id>'", f"'{ORG}'")
        .replace("'<from>'", "'2026-10-01'")
        .replace("'<to>'", "'2026-12-02'")
        .replace("% 100 = 0", "% 1 = 0")
        for s in statements
    ]


class _ListHandler(logging.Handler):
    def __init__(self):
        super().__init__(level=logging.ERROR)
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


class SnowflakePostprocessorBehaviorTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        settings = {}
        for name in ("ACCOUNT", "PRIVATE_KEY"):
            settings[name] = os.environ.get(ENV + name)
            if not settings[name]:
                raise AssertionError(f"{ENV}{name} is not set")
        for name, default in DEFAULTS.items():
            settings[name] = os.environ.get(ENV + name) or default
        run_id = os.environ.get(ENV + "RUN_ID") or f"LOCAL_{getpass.getuser()}"
        schema = "RUN_" + re.sub(r"[^A-Za-z0-9_]", "_", run_id).upper()
        cls.qualified_schema = f"{settings['DATABASE']}.{schema}"

        def connect(schema_name):
            conn = create_snowflake_connection(
                account=settings["ACCOUNT"],
                user=settings["USER"],
                ssh_key=settings["PRIVATE_KEY"],
                warehouse=settings["WAREHOUSE"],
                database=settings["DATABASE"],
                schema=schema_name,
                role=settings["ROLE"],
            )
            # The production procedure runs under America/Los_Angeles; fix it so date and time
            # literals in the test mean the same on every machine
            conn.cursor().execute("ALTER SESSION SET TIMEZONE = 'America/Los_Angeles'")
            return conn

        admin = connect(None)
        admin.cursor().execute(
            f"CREATE OR REPLACE TRANSIENT SCHEMA {cls.qualified_schema} DATA_RETENTION_TIME_IN_DAYS = 0"
        )
        cls.addClassCleanup(admin.close)
        # AMI_CONNECT__SNOWFLAKE_CI_KEEP=1 leaves the scratch schema in place to inspect a failure
        if os.environ.get(ENV + "KEEP") != "1":
            cls.addClassCleanup(
                lambda: admin.cursor().execute(
                    f"DROP SCHEMA IF EXISTS {cls.qualified_schema} CASCADE"
                )
            )

        cls.conn = connect(schema)
        cls.addClassCleanup(cls.conn.close)
        cursor = cls.conn.cursor()
        cursor.execute(_read_sql("readings.sql"))
        cursor.execute(_read_sql("global_irrigation_detection.sql"))
        cursor.execute(_read_sql("irrigation_meter_profile.sql"))
        for statement in _detection_objects(cls.qualified_schema, FIRST_RUN_AT):
            cursor.execute(statement)

        cls.sink = SnowflakeStorageSink(
            ORG,
            UTC,
            ConfiguredStorageSink(
                type="snowflake",
                id="ci",
                secrets=SnowflakeSecrets(
                    account=settings["ACCOUNT"],
                    user=settings["USER"],
                    role=settings["ROLE"],
                    warehouse=settings["WAREHOUSE"],
                    database=settings["DATABASE"],
                    schema=schema,
                    ssh_key=settings["PRIVATE_KEY"],
                ),
            ),
            raw_loader=None,
            metrics=NOOP_METRICS,
            detection_table="global_irrigation_detection",
            readings_table="readings",
        )
        # A second sink for detection, writing its own copies of the two tables
        detection_sink = SnowflakeStorageSink(
            ORG,
            UTC,
            cls.sink.sink_config,
            raw_loader=None,
            metrics=NOOP_METRICS,
            detection_table=SINK_DETECTION,
            readings_table="readings",
            profile_table=SINK_PROFILE,
        )
        cursor.execute(
            f"CREATE TABLE {SINK_DETECTION} LIKE GLOBAL_IRRIGATION_DETECTION"
        )
        cursor.execute(f"CREATE TABLE {SINK_PROFILE} LIKE IRRIGATION_METER_PROFILE")
        # step -> what differs between the procedures' tables and the sink's after it
        cls.sink_differences = {}

        def compare(step):
            differences = {}
            for name, (procedure_table, sink_table, columns) in COMPARED_TABLES.items():
                theirs, ours = (
                    f"SELECT {columns} FROM {table}"
                    for table in (procedure_table, sink_table)
                )
                counts = tuple(
                    cls._query(f"SELECT COUNT(*) FROM {table}")[0][0]
                    for table in (procedure_table, sink_table)
                )
                rows = cls._query(f"""
                    (SELECT 'procedure only', * FROM ({theirs} MINUS {ours}) LIMIT 5)
                    UNION ALL
                    (SELECT 'sink only', * FROM ({ours} MINUS {theirs}) LIMIT 5)
                """)
                if counts[0] != counts[1] or rows:
                    differences[name] = (counts, rows)
            cls.sink_differences[step] = differences

        def classify_from_sink(step, run_at, procedure_result):
            added = detection_sink.classify_irrigation_hours(
                OVERRIDE, refresh_profiles=True, run_at=_instant(run_at)
            )
            compare(step)
            if not procedure_result.endswith(f": {added} new rows inserted"):
                cls.sink_differences[step]["result"] = (procedure_result, added)

        def replace_from_sink(first_day, last_day, allow_removal):
            return detection_sink.replace_irrigation_hours(
                OVERRIDE,
                first_day,
                last_day,
                allow_removal,
                run_at=_instant(NEXT_MONTH_RUN_AT),
            )

        on_time, late_first, late_second, too_late = _fixture_rows()
        cls.late_first_rows = len(late_first)
        cls.late_second_rows = len(late_second)
        cls.too_late_rows = len(too_late)

        def run_daily():
            cursor.execute(f"CALL {cls.qualified_schema}.RUN_ALL_IRRIGATION()")
            return cursor.fetchone()[0]

        def set_run_at(run_at):
            for statement in _detection_objects(cls.qualified_schema, run_at):
                cursor.execute(statement)

        # A run classifies the last 30 days and the fixture is 41 days long: a run on November 10 and one on
        # November 24, each made twice
        _insert_readings(cursor, on_time)
        cls.call_results = []
        for step, run_at in (("first run", FIRST_RUN_AT), ("second", SECOND_RUN_AT)):
            set_run_at(run_at)
            for call in (1, 2):
                cls.call_results.append(run_daily())
                classify_from_sink(f"{step}, call {call}", run_at, cls.call_results[-1])
        cls.profiles_after_first_runs = tuple(
            cls._query(
                "SELECT COUNT(*), COUNT(DISTINCT DEVICE_ID) FROM IRRIGATION_METER_PROFILE"
            )[0]
        )
        # Readings that arrive late, for hours two weeks back, and a meter not seen before
        _insert_readings(cursor, late_first)
        cls.late_call_results = []
        for call in (1, 2):
            cls.late_call_results.append(run_daily())
            classify_from_sink(
                f"late readings, call {call}",
                SECOND_RUN_AT,
                cls.late_call_results[-1],
            )
        # The next day: nothing new to classify; the new meter's thin profile is rebuilt
        set_run_at(DAY_AFTER_RUN_AT)
        cls.day_after_call_result = run_daily()
        classify_from_sink("day after", DAY_AFTER_RUN_AT, cls.day_after_call_result)
        # A run in the next calendar month, after more late readings: some for hours more than 30 days back, and
        # some on a clock day where as many readings of another meter lost their value
        set_run_at(NEXT_MONTH_RUN_AT)
        _insert_readings(cursor, late_second + too_late)
        cursor.execute(f"""
            UPDATE READINGS SET INTERVAL_VALUE = NULL
            WHERE DEVICE_ID = 'quiet'
              AND FLOWTIME >= '{NULLED[0].strftime("%Y-%m-%d %H:%M")} +00:00'::TIMESTAMP_TZ
              AND FLOWTIME <= '{NULLED[1].strftime("%Y-%m-%d %H:%M")} +00:00'::TIMESTAMP_TZ
        """)
        cls.nulled_rows = cursor.rowcount
        cls.next_month_call_result = run_daily()
        classify_from_sink("next month", NEXT_MONTH_RUN_AT, cls.next_month_call_result)
        # Facts about the detection rows as the daily runs wrote them, before the recompute replaces them
        # and before missing-flowtime loses some
        cls.detection_facts = cls._detection_facts()

        # The checks of the SQL file, taken at the moment of the last run
        checks = _check_statements(cls.qualified_schema, NEXT_MONTH_RUN_AT)
        cursor.execute(checks[0])
        cursor.execute(checks[1])
        cls.check_results = [cls._query(check) for check in checks[2:]]

        # The recompute over every fixture day of 2026. It writes back the rows of the daily runs, adds the hours
        # that arrived more than 30 days late and drops the rows of the readings that lost their value (late-hours
        # and quiet are stored in UTC, so their TIMESTAMP is the UTC clock)
        too_late_hours = f"""DEVICE_ID = 'late-hours'
                  AND TIMESTAMP >= '{TOO_LATE[0].strftime("%Y-%m-%d %H:%M")}'
                  AND TIMESTAMP <= '{TOO_LATE[1].strftime("%Y-%m-%d %H:%M")}'"""
        nulled_hours = f"""DEVICE_ID = 'quiet'
                  AND TIMESTAMP >= '{NULLED[0].strftime("%Y-%m-%d %H:%M")}'
                  AND TIMESTAMP <= '{NULLED[1].strftime("%Y-%m-%d %H:%M")}'"""
        fingerprint = f"""
            SELECT COUNT(*),
                   HASH_AGG(DEVICE_ID, FLOWTIME, TIMESTAMP, TOTAL_READING, NON_IRRIGATION_READING, IRRIGATION_READING)
            FROM GLOBAL_IRRIGATION_DETECTION
            WHERE NOT ({too_late_hours}) AND NOT ({nulled_hours})
        """
        cls.rows_before_recompute = tuple(cls._query(fingerprint)[0])
        # The range holds 24 rows whose reading lost its value: the recompute would remove them, so it asks first
        cursor.execute(
            f"CALL {cls.qualified_schema}.RECOMPUTE_IRRIGATION('{ORG}', '2026-10-01'::DATE, '2026-12-02'::DATE, FALSE)"
        )
        cls.refused_recompute_result = cursor.fetchone()[0]
        year_range = (datetime.date(2026, 10, 1), datetime.date(2026, 12, 1))
        try:
            replace_from_sink(*year_range, allow_removal=False)
            cls.sink_refusal = None
        except Exception as error:
            cls.sink_refusal = str(error)
        compare("refused recompute")
        cls.rows_after_refused_recompute = tuple(cls._query(fingerprint)[0])
        cls.too_late_rows_after_refused_recompute = cls._query(
            f"SELECT COUNT(*) FROM GLOBAL_IRRIGATION_DETECTION WHERE {too_late_hours}"
        )[0][0]
        cursor.execute(
            f"CALL {cls.qualified_schema}.RECOMPUTE_IRRIGATION('{ORG}', '2026-10-01'::DATE, '2026-12-02'::DATE, TRUE)"
        )
        cls.recompute_result = cursor.fetchone()[0]
        cls.sink_recompute_result = replace_from_sink(*year_range, allow_removal=True)
        compare("recompute")
        cls.rows_after_recompute = tuple(cls._query(fingerprint)[0])
        cls.too_late_rows_after_recompute = cls._query(
            f"SELECT COUNT(*) FROM GLOBAL_IRRIGATION_DETECTION WHERE {too_late_hours}"
        )[0][0]
        cls.nulled_rows_after_recompute = cls._query(
            f"SELECT COUNT(*) FROM GLOBAL_IRRIGATION_DETECTION WHERE {nulled_hours}"
        )[0][0]
        cls.profile_dates_after_recompute = [
            row[0]
            for row in cls._query(
                "SELECT DISTINCT TO_CHAR(PROFILE_DATE, 'YYYY-MM-DD') FROM GLOBAL_IRRIGATION_DETECTION ORDER BY 1"
            )
        ]

        # The recompute of a range more than two years back, for a meter silent since. Only that meter gets a
        # profile, from the two years up to its last reading.
        profiles_before = cls._query("SELECT COUNT(*) FROM IRRIGATION_METER_PROFILE")[
            0
        ][0]
        cursor.execute(
            f"CALL {cls.qualified_schema}.RECOMPUTE_IRRIGATION('{ORG}', '2024-10-01'::DATE, '2024-11-01'::DATE, FALSE)"
        )
        cls.old_range_recompute_result = cursor.fetchone()[0]
        cls.sink_old_range_recompute_result = replace_from_sink(
            datetime.date(2024, 10, 1), datetime.date(2024, 10, 31), allow_removal=False
        )
        compare("recompute of an old range")
        cls.profiles_added_by_old_range = (
            cls._query("SELECT COUNT(*) FROM IRRIGATION_METER_PROFILE")[0][0]
            - profiles_before
        )
        cls.retired = tuple(cls._query("""
                SELECT (SELECT COUNT(*) FROM IRRIGATION_METER_PROFILE
                        WHERE DEVICE_ID = 'retired' AND BASELINE = 1.0 AND N_READINGS = 24
                          AND HISTORY_START = '2022-10-20 23:00 +00:00'::TIMESTAMP_TZ),
                       COUNT(*), COUNT_IF(IRRIGATION_READING > 0), MAX(IRRIGATION_READING)
                FROM GLOBAL_IRRIGATION_DETECTION WHERE DEVICE_ID = 'retired'
            """)[0])

        # The coverage check, while every reading has its row, on a copy of the detection table. Its day is the
        # fixture's last run, whatever day the test runs.
        cursor.execute(_sources_table())
        cursor.execute(f"""
            INSERT INTO configuration_sources (type, org_id, timezone, config)
            SELECT 'test', '{ORG}', 'UTC', PARSE_JSON('{{"irrigation_district_override": {OVERRIDE}}}')
        """)
        cursor.execute(
            "CREATE TABLE coverage_detection AS SELECT * FROM GLOBAL_IRRIGATION_DETECTION"
        )
        coverage = SnowflakeIrrigationDetectionCoverageCheck(
            cls.conn,
            readings_table_name="READINGS",
            detection_table_name="coverage_detection",
            today=_instant(SECOND_RUN_AT).date(),
        )
        cls.coverage_passed = coverage.check()
        cursor.execute("""
            DELETE FROM coverage_detection
            WHERE DEVICE_ID = 'utc-irrigates' AND FLOWTIME = '2026-11-20 12:00 +00:00'::TIMESTAMP_TZ
        """)
        cls.coverage_rows_deleted = cursor.rowcount
        cls.coverage_passed_without_the_row = coverage.check()

        cursor.execute(f"""
            UPDATE GLOBAL_IRRIGATION_DETECTION SET FLOWTIME = NULL
            WHERE DEVICE_ID = 'missing-flowtime'
              AND TIMESTAMP >= '{MISSING_FROM}' AND TIMESTAMP < '{MISSING_TO}'
        """)
        cls.flowtime_rows_removed = cursor.rowcount

        # Two consecutive post-processor windows, as backfill_irrigation_detection and
        # backfill_leak_detection run them and as consecutive daily 30-day windows overlap
        handler = _ListHandler()
        snowflake_logger = logging.getLogger("amiadapters.storage.snowflake")
        snowflake_logger.addHandler(handler)
        try:
            cls.sink.exec_irrigation_detection("behavior-test", *FIRST_WINDOW)
        finally:
            snowflake_logger.removeHandler(handler)
        cls.first_window_errors = handler.messages
        cls.sink.exec_leak_detection("behavior-test", *FIRST_WINDOW)
        handler = _ListHandler()
        snowflake_logger.addHandler(handler)
        try:
            cls.sink.exec_irrigation_detection("behavior-test", *SECOND_WINDOW)
        finally:
            snowflake_logger.removeHandler(handler)
        cls.second_window_errors = handler.messages
        cls.sink.exec_leak_detection("behavior-test", *SECOND_WINDOW)

        # --- The procedures' error paths, last: they change the detection table and replace a procedure.
        cursor.execute(_shipped_district_list(cls.qualified_schema))
        cls.shipped_districts = tuple(
            cls._query(
                "SELECT COUNT(*), COUNT(DISTINCT ORG), MIN(OVERRIDE), MAX(OVERRIDE) "
                "FROM TABLE(IRRIGATION_DISTRICT_OVERRIDES_AS_SHIPPED())"
            )[0]
        )

        def detection_rows():
            return cls._query("SELECT COUNT(*) FROM GLOBAL_IRRIGATION_DETECTION")[0][0]

        def replace_profile_renewal(statement):
            cursor.execute(f"""
                CREATE OR REPLACE PROCEDURE {cls.qualified_schema}.REFRESH_IRRIGATION_PROFILES(
                    ONLY_ORG VARCHAR, ACTIVE_SINCE TIMESTAMP_TZ, RUN_AT TIMESTAMP_TZ)
                RETURNS VARCHAR
                LANGUAGE SQL
                EXECUTE AS OWNER
                AS
                $$
                DECLARE
                    number_ FLOAT;
                BEGIN
                    {statement}
                    RETURN 'replaced for the test';
                END;
                $$
            """)

        def error_of(call):
            try:
                cursor.execute(call)
            except Exception as error:
                return str(error)
            return None

        # 1. The renewal of the profiles fails: the run still writes its rows, then fails with the renewal's error
        replace_profile_renewal("number_ := 1 / 0;")
        after_the_last_hour = [
            _row("late-hours", UTC, LAST_HOUR + datetime.timedelta(hours=n), STEADY)
            for n in (1, 2, 3)
        ]
        _insert_readings(cursor, after_the_last_hour)
        before = detection_rows()
        cls.failed_renewal_error = error_of(
            f"CALL {cls.qualified_schema}.RUN_ALL_IRRIGATION()"
        )
        cls.rows_written_despite_failed_renewal = detection_rows() - before

        # 2. A recompute whose range holds a meter that gets no profile: nothing changes and the call fails
        replace_profile_renewal("number_ := 1;")
        _insert_readings(
            cursor,
            [
                _row(
                    "no-profile",
                    UTC,
                    datetime.datetime(2024, 3, 5, n, tzinfo=UTC),
                    STEADY,
                )
                for n in (0, 1)
            ],
        )
        before = detection_rows()
        cls.no_profile_error = error_of(
            f"CALL {cls.qualified_schema}.RECOMPUTE_IRRIGATION('{ORG}', '2024-03-01'::DATE, '2024-04-01'::DATE, FALSE)"
        )
        cls.rows_changed_by_failed_recompute = detection_rows() - before
        set_run_at(NEXT_MONTH_RUN_AT)  # the procedures of the SQL file again

        # 3. More than 1 percent of the window's rows have no FLOWTIME: the daily run writes nothing and fails
        cursor.execute("""
            UPDATE GLOBAL_IRRIGATION_DETECTION SET FLOWTIME = NULL
            WHERE DEVICE_ID = 'utc-irrigates' AND TIMESTAMP >= '2026-11-05'
        """)
        before = detection_rows()
        cls.flowtime_guard_error = error_of(
            f"CALL {cls.qualified_schema}.RUN_ALL_IRRIGATION()"
        )
        cls.rows_written_by_refused_run = detection_rows() - before

    @classmethod
    def _query(cls, sql):
        cursor = cls.conn.cursor()
        cursor.execute(sql)
        return cursor.fetchall()

    @classmethod
    def _detection_facts(cls):
        return {
            "rows": cls._query("SELECT COUNT(*) FROM GLOBAL_IRRIGATION_DETECTION")[0][
                0
            ],
            # The season readings of 2023, 2025 and January 2026 are far outside the 30 days a run classifies
            "readings": cls._query(
                "SELECT COUNT(*) FROM READINGS WHERE INTERVAL_VALUE IS NOT NULL AND FLOWTIME >= '2026-10-01'"
            )[0][0],
            # The stored rows against one pass of the detector over each meter's last two years of readings
            "one_pass": tuple(cls._query(f"""
                WITH fed AS (
                    SELECT ORG_ID, DEVICE_ID, FLOWTIME, INTERVAL_VALUE,
                           MONTH(CONVERT_TIMEZONE('America/Los_Angeles', FLOWTIME)) AS MONTH_NUM,
                           HOUR(CONVERT_TIMEZONE('America/Los_Angeles', FLOWTIME)) AS HOUR_NUM
                    FROM READINGS
                    WHERE INTERVAL_VALUE IS NOT NULL AND FLOWTIME >= '2024-12-01'
                ), one_pass AS (
                    SELECT res.DEVICE_ID, res.TIMESTAMP AS FLOWTIME, res.TOTAL_READING,
                           res.NON_IRRIGATION_READING, res.IRRIGATION_READING
                    FROM fed,
                         TABLE(CADC_AMI.WAVELET.DETECT_IRRIGATION_V4(
                                 fed.DEVICE_ID, fed.FLOWTIME, fed.INTERVAL_VALUE,
                                 fed.MONTH_NUM, fed.HOUR_NUM, {OVERRIDE}::FLOAT
                               ) OVER (PARTITION BY fed.ORG_ID, fed.DEVICE_ID)) res
                )
                SELECT COUNT(*),
                       COUNT_IF(o.DEVICE_ID IS NULL),
                       COUNT_IF(ABS(d.TOTAL_READING - o.TOTAL_READING) > 0.00005
                                OR ABS(d.NON_IRRIGATION_READING - o.NON_IRRIGATION_READING) > 0.00005
                                OR ABS(d.IRRIGATION_READING - o.IRRIGATION_READING) > 0.00005)
                FROM GLOBAL_IRRIGATION_DETECTION d
                LEFT JOIN one_pass o ON o.DEVICE_ID = d.DEVICE_ID AND o.FLOWTIME = d.FLOWTIME
            """)[0]),
            "profiles": {
                row[0]: {
                    "dates": row[1],
                    "passes_gate": row[2],
                    "baseline": row[3],
                    "n_nonzero": row[4],
                    "n_winter": row[5],
                    "n_summer": row[6],
                }
                for row in cls._query("""
                    SELECT DEVICE_ID,
                           LISTAGG(TO_CHAR(PROFILE_DATE, 'YYYY-MM-DD'), ',') WITHIN GROUP (ORDER BY PROFILE_DATE),
                           MAX_BY(PASSES_GATE, PROFILE_DATE), MAX_BY(BASELINE, PROFILE_DATE),
                           MAX_BY(N_NONZERO, PROFILE_DATE), MAX_BY(N_WINTER, PROFILE_DATE),
                           MAX_BY(N_SUMMER, PROFILE_DATE)
                    FROM IRRIGATION_METER_PROFILE
                    GROUP BY 1
                """)
            },
            "rows_by_profile_date": dict(cls._query("""
                    SELECT TO_CHAR(PROFILE_DATE, 'YYYY-MM-DD'), COUNT(*)
                    FROM GLOBAL_IRRIGATION_DETECTION GROUP BY 1
                """)),
            # per device: irrigating hours, their smallest and largest irrigation amount
            "irrigation_amounts": {
                row[0]: (row[1], row[2], row[3]) for row in cls._query("""
                    SELECT DEVICE_ID, COUNT_IF(IRRIGATION_READING > 0),
                           MIN(IFF(IRRIGATION_READING > 0, IRRIGATION_READING, NULL)), MAX(IRRIGATION_READING)
                    FROM GLOBAL_IRRIGATION_DETECTION
                    WHERE DEVICE_ID IN ('gate-passes', 'gate-fails', 'no-winter', 'old-summer', 'few-readings')
                    GROUP BY 1
                """)
            },
            "fraction_rows": sorted(tuple(row) for row in cls._query("""
                    SELECT DISTINCT TOTAL_READING, NON_IRRIGATION_READING, IRRIGATION_READING
                    FROM GLOBAL_IRRIGATION_DETECTION
                    WHERE DEVICE_ID = 'fractional'
                """)),
            "negative_hour": tuple(cls._query(f"""
                SELECT TOTAL_READING, NON_IRRIGATION_READING, IRRIGATION_READING
                FROM GLOBAL_IRRIGATION_DETECTION
                WHERE DEVICE_ID = 'gate-fails'
                  AND FLOWTIME = '{NEGATIVE_HOUR.strftime("%Y-%m-%d %H:%M")} +00:00'::TIMESTAMP_TZ
            """)[0]),
            "clocks_disagree": cls._query("""
                SELECT COUNT_IF(FLOWTIME IS NULL OR FLOWTIME::TIMESTAMP_NTZ <> TIMESTAMP)
                FROM GLOBAL_IRRIGATION_DETECTION
            """)[0][0],
            "without_reading": cls._query("""
                SELECT COUNT(*) FROM GLOBAL_IRRIGATION_DETECTION d
                LEFT JOIN READINGS r ON r.DEVICE_ID = d.DEVICE_ID AND r.FLOWTIME = d.FLOWTIME
                WHERE r.DEVICE_ID IS NULL
            """)[0][0],
            "irrigation_hours": dict(cls._query(f"""
                    SELECT DEVICE_ID || '|' || IFF(TIMESTAMP < '2026-11-01', 'before', 'after'),
                           LISTAGG(DISTINCT HOUR(TIMESTAMP), ',') WITHIN GROUP (ORDER BY HOUR(TIMESTAMP))
                    FROM GLOBAL_IRRIGATION_DETECTION
                    WHERE DEVICE_ID IN ('utc-irrigates', 'pacific-irrigates')
                      AND IRRIGATION_READING > 0
                      -- leave out the seam runs (21:00 to 02:00 Pacific, 22:00 to 03:00 UTC)
                      AND NOT (TIMESTAMP >= '2026-11-13 21:00' AND TIMESTAMP <= '2026-11-14 03:00')
                    GROUP BY 1
                """)),
            "fall_back_offsets": [row[0] for row in cls._query("""
                    SELECT TO_CHAR(FLOWTIME, 'TZH:TZM') FROM GLOBAL_IRRIGATION_DETECTION
                    WHERE DEVICE_ID = 'pacific-irrigates' AND TIMESTAMP = '2026-11-01 01:00'
                    ORDER BY 1
                """)],
            "utc_clock_of_first_watering": cls._query("""
                SELECT TO_CHAR(MIN(TIMESTAMP), 'YYYY-MM-DD HH24:MI') FROM GLOBAL_IRRIGATION_DETECTION
                WHERE DEVICE_ID = 'utc-irrigates' AND IRRIGATION_READING > 0
            """)[0][0],
        }

    def _events(self, table, device_id, flag):
        """Events of a device as (start in UTC, hours), oldest first."""
        return [(row[0], row[1]) for row in self._query(f"""
                SELECT TO_CHAR(CONVERT_TIMEZONE('UTC', EVENT_START_TS), 'YYYY-MM-DD HH24:MI'), EVENT_HRS
                FROM {table}
                WHERE DEVICE_ID = '{device_id}' AND {flag}
                ORDER BY EVENT_START_TS
            """)]

    # --- detection ---

    def test_procedure_classifies_every_reading_once_and_another_call_adds_nothing(
        self,
    ):
        # A row for every reading of the fixture's 2026 days but the ones that arrived more than 30 days late,
        # and still a row for each reading that lost its value after it was classified
        self.assertEqual(
            self.detection_facts["readings"] - self.too_late_rows + self.nulled_rows,
            self.detection_facts["rows"],
        )
        for result in (self.call_results[1], self.call_results[3]):
            self.assertTrue(result.endswith(": 0 new rows inserted"), self.call_results)

    def test_late_reading_is_classified_on_a_day_whose_count_of_readings_did_not_change(
        self,
    ):
        # On November 12 (UTC clock) 24 readings arrived late while 24 others lost their value
        self.assertEqual(self.late_second_rows, self.nulled_rows)
        self.assertTrue(
            self.next_month_call_result.endswith(
                f": {self.late_second_rows} new rows inserted"
            ),
            self.next_month_call_result,
        )

    def test_readings_more_than_30_days_late_wait_for_the_recompute(self):
        # The run of December 1 wrote the readings of November 12 and left those of October 20
        self.assertTrue(
            self.next_month_call_result.endswith(
                f": {self.late_second_rows} new rows inserted"
            ),
            self.next_month_call_result,
        )
        self.assertEqual(self.too_late_rows, self.too_late_rows_after_recompute)

    def test_rows_equal_one_pass_of_the_detector_over_each_meters_history(self):
        # A daily run sees a meter's profile, the detector DETECT_IRRIGATION_V4 sees its two years at once
        compared, missing_from_one_pass, differing = self.detection_facts["one_pass"]
        self.assertEqual(self.detection_facts["rows"], compared)
        # The detector is not given the readings that lost their value; their rows stay as they were written
        self.assertEqual(self.nulled_rows, missing_from_one_pass)
        self.assertEqual(0, differing)

    def test_small_jumps_are_irrigation_only_when_the_summer_is_above_the_winter(self):
        amounts = self.detection_facts["irrigation_amounts"]
        # One small jump a day on the fixture's 41 days, 5.0 above the baseline of 1.0
        self.assertEqual((41, 5.0, 5.0), amounts["gate-passes"])
        self.assertEqual((41, 5.0, 5.0), amounts["no-winter"])
        self.assertEqual((0, None, 0.0), amounts["gate-fails"])
        self.assertEqual((0, None, 0.0), amounts["old-summer"])

    def test_profiles_hold_the_figures_of_the_meters_history(self):
        profiles = self.detection_facts["profiles"]
        for device_id, passes, n_winter, n_summer in (
            ("gate-passes", True, 60, 60),
            ("gate-fails", False, 60, 60),
            ("no-winter", True, 0, 60),
            # The summer of 2023 is outside the profile's two years
            ("old-summer", False, 60, 0),
            ("quiet", False, 0, 0),
        ):
            with self.subTest(device_id=device_id):
                profile = profiles[device_id]
                self.assertEqual(
                    (passes, n_winter, n_summer),
                    (profile["passes_gate"], profile["n_winter"], profile["n_summer"]),
                )
        # Ten or fewer non-zero readings: the baseline is their median
        self.assertEqual(
            (8, 1.0),
            (
                profiles["few-readings"]["n_nonzero"],
                profiles["few-readings"]["baseline"],
            ),
        )
        self.assertEqual(
            (0, 0.0), (profiles["quiet"]["n_nonzero"], profiles["quiet"]["baseline"])
        )

    def test_one_profile_per_meter_and_calendar_month(self):
        # Four runs in November on the meters that had readings: one profile each
        self.assertEqual((len(METERS), len(METERS)), self.profiles_after_first_runs)
        profiles = self.detection_facts["profiles"]
        self.assertEqual(set(METERS) | {"few-readings"}, set(profiles))
        for device_id, profile in profiles.items():
            # few-readings was first seen by the run of November 24. Its eight readings make a thin profile,
            # so the run of the next day rebuilt it; no other meter got a second profile in November.
            first = (
                "2026-11-24,2026-11-25" if device_id == "few-readings" else "2026-11-10"
            )
            with self.subTest(device_id=device_id):
                self.assertEqual(f"{first},2026-12-01", profile["dates"])
        self.assertTrue(
            self.day_after_call_result.endswith(": 0 new rows inserted"),
            self.day_after_call_result,
        )

    def test_late_readings_are_classified_and_name_the_profile_used(self):
        self.assertTrue(
            self.late_call_results[0].endswith(
                f": {self.late_first_rows} new rows inserted"
            ),
            self.late_call_results,
        )
        self.assertTrue(
            self.late_call_results[1].endswith(": 0 new rows inserted"),
            self.late_call_results,
        )
        self.assertTrue(
            self.next_month_call_result.endswith(
                f": {self.late_second_rows} new rows inserted"
            ),
            self.next_month_call_result,
        )
        self.assertEqual(
            {
                "2026-11-10": self.detection_facts["rows"]
                - len(FEW_READINGS)
                - self.late_second_rows,
                "2026-11-24": len(FEW_READINGS),
                "2026-12-01": self.late_second_rows,
            },
            self.detection_facts["rows_by_profile_date"],
        )
        # The meter first seen late: one hour of irrigation, 29.0 above the median of its eight readings
        self.assertEqual(
            (1, 29.0, 29.0), self.detection_facts["irrigation_amounts"]["few-readings"]
        )

    def test_negative_reading_counts_as_zero(self):
        self.assertEqual((0.0, 0.0, 0.0), self.detection_facts["negative_hour"])

    def test_recompute_removes_rows_without_a_reading_only_when_allowed(self):
        self.assertEqual(
            f"NOTHING CHANGED for {ORG}: {self.nulled_rows} detection rows of the range would be removed "
            f"(0 without FLOWTIME, {self.nulled_rows} whose reading has lost its value, 0 whose reading is gone); "
            "call again with ALLOW_REMOVAL TRUE to remove them",
            self.refused_recompute_result,
        )
        self.assertEqual(self.rows_before_recompute, self.rows_after_refused_recompute)
        self.assertEqual(0, self.too_late_rows_after_refused_recompute)

    def test_recompute_writes_back_the_rows_of_the_daily_runs(self):
        rows = self.detection_facts["rows"]
        self.assertEqual(self.rows_before_recompute, self.rows_after_recompute)
        self.assertTrue(
            self.recompute_result.endswith(
                f"{rows} rows deleted, {rows + self.too_late_rows - self.nulled_rows} inserted"
            ),
            self.recompute_result,
        )
        self.assertEqual(0, self.nulled_rows_after_recompute)
        self.assertEqual(["2026-12-01"], self.profile_dates_after_recompute)

    def test_recompute_of_an_old_range_profiles_a_meter_silent_for_two_years(self):
        self.assertTrue(
            self.old_range_recompute_result.endswith(
                f"0 rows deleted, {len(RETIRED)} inserted"
            ),
            self.old_range_recompute_result,
        )
        # One profile, from the two years up to its last reading, a baseline of 1.0; 24 rows, one hour of 19.0
        self.assertEqual((1, len(RETIRED), 1, 19.0), self.retired)
        self.assertEqual(1, self.profiles_added_by_old_range)

    def test_checks_of_the_sql_file_on_the_daily_runs(self):
        rows = self.detection_facts["rows"]
        recomputed, unclassified, too_old, with_instant, without_flowtime = (
            self.check_results
        )
        # 4a: every row is reproduced; the rows of the readings that lost their value are counted apart
        checked, no_profile, reading_changed, differing, irrigating = recomputed[0]
        self.assertEqual(
            (rows, 0, self.nulled_rows, 0),
            (checked, no_profile, reading_changed, differing),
        )
        self.assertGreater(irrigating, 0)
        # 4b: nothing of the window is left unclassified right after a run
        self.assertEqual([], unclassified)
        # 4c: the hours that arrived more than 30 days late are listed
        self.assertEqual(
            [(ORG, TOO_LATE[0].date(), self.too_late_rows)],
            [tuple(row) for row in too_old],
        )
        # 4d and 4e: every row carries its instant
        self.assertEqual([(ORG, rows, 0)], [tuple(row) for row in with_instant])
        self.assertEqual([0], [row[2] for row in without_flowtime])

    def test_sink_detection_leaves_the_same_rows_as_the_procedures(self):
        self.assertEqual(11, len(self.sink_differences))
        for step, differences in self.sink_differences.items():
            with self.subTest(step=step):
                self.assertEqual({}, differences)

    def test_coverage_check_fails_once_a_recent_detection_row_is_gone(self):
        self.assertTrue(self.coverage_passed)
        self.assertEqual(1, self.coverage_rows_deleted)
        self.assertFalse(self.coverage_passed_without_the_row)

    def test_sink_row_rule_gives_what_the_function_gives(self):
        grid = irrigation_amount_grid()
        values = ",\n".join(
            f"({i}, {_float_sql(reading)}, {_float_sql(baseline)}, "
            f"{'NULL' if gate is None else gate}, {_float_sql(override)})"
            for i, (reading, baseline, gate, override) in enumerate(grid)
        )
        # The sink's expression names the reading u, the profile p and the district override o
        judged = self._query(f"""
            WITH grid AS (
                SELECT column1 AS id, column2::FLOAT AS interval_value, column3::FLOAT AS baseline,
                       column4::BOOLEAN AS passes_gate, column5::FLOAT AS override
                FROM VALUES {values}
            )
            SELECT u.id,
                   {self.qualified_schema}.IRRIGATION_AMOUNT(
                       u.interval_value, p.baseline, p.passes_gate, o.override),
                   {IRRIGATION_AMOUNT_SQL}
            FROM grid u
            JOIN grid p ON p.id = u.id
            JOIN grid o ON o.id = u.id
        """)
        self.assertEqual(len(grid), len(judged))
        different = [
            (grid[i], of_function, of_sink)
            for i, of_function, of_sink in judged
            if of_function != of_sink
            or abs(of_function - modelled_irrigation_amount(*grid[i])) > 1e-9
        ]
        self.assertEqual([], different[:10], f"{len(different)} values differ")

    def test_fractional_readings_are_rounded_to_four_decimals(self):
        # The non-irrigation part is rounded after the subtraction: 20.7654 - 19.5309 would be 1.2345
        self.assertEqual(
            [(1.2346, 1.2346, 0.0), (3.3333, 3.3333, 0.0), (20.7654, 1.2346, 19.5309)],
            self.detection_facts["fraction_rows"],
        )

    def test_sink_recompute_answers_as_the_procedure_does(self):
        self.assertIsNotNone(self.sink_refusal)
        self.assertIn(
            f"(0 without FLOWTIME, {self.nulled_rows} whose reading has lost its value, "
            "0 whose reading is gone)",
            self.sink_refusal,
        )
        # Both end with the rows deleted and inserted
        for theirs, ours in (
            (self.recompute_result, self.sink_recompute_result),
            (self.old_range_recompute_result, self.sink_old_range_recompute_result),
        ):
            self.assertEqual(theirs.split(": ")[1], ours.split(": ")[1])

    def test_district_list_as_shipped(self):
        # Eight agencies and the demo agency; Long Beach has the lowest override and Roseville the highest
        self.assertEqual((9, 9, 9.0, 25.0), self.shipped_districts)

    def test_failed_profile_renewal_still_writes_the_rows_and_then_fails_the_run(self):
        self.assertIsNotNone(self.failed_renewal_error)
        self.assertIn("ivision by zero", self.failed_renewal_error)
        self.assertEqual(3, self.rows_written_despite_failed_renewal)

    def test_recompute_changes_nothing_when_a_meter_of_the_range_has_no_profile(self):
        self.assertIsNotNone(self.no_profile_error)
        self.assertIn("have no profile", self.no_profile_error)
        self.assertEqual(0, self.rows_changed_by_failed_recompute)

    def test_daily_run_writes_nothing_while_rows_of_its_window_have_no_flowtime(self):
        self.assertIsNotNone(self.flowtime_guard_error)
        self.assertIn("have no FLOWTIME", self.flowtime_guard_error)
        self.assertEqual(0, self.rows_written_by_refused_run)

    def test_recompute_refuses_an_org_outside_the_district_list(self):
        with self.assertRaises(Exception) as raised:
            self._query(
                f"CALL {self.qualified_schema}.RECOMPUTE_IRRIGATION('cadc_not_listed', '2026-10-01'::DATE, '2026-12-02'::DATE, FALSE)"
            )
        self.assertIn("not listed", str(raised.exception))

    def test_detection_rows_carry_the_readings_instant(self):
        # FLOWTIME is the reading's own instant, and TIMESTAMP is that instant's clock in its own offset
        self.assertEqual(0, self.detection_facts["clocks_disagree"])
        self.assertEqual(0, self.detection_facts["without_reading"])

    def test_utc_meter_keeps_its_utc_clock(self):
        self.assertEqual(
            "12,13", self.detection_facts["irrigation_hours"]["utc-irrigates|before"]
        )
        self.assertEqual(
            "12,13", self.detection_facts["irrigation_hours"]["utc-irrigates|after"]
        )
        self.assertEqual(
            "2026-10-14 12:00", self.detection_facts["utc_clock_of_first_watering"]
        )

    def test_pacific_meter_keeps_its_pacific_clock_across_the_fall_back(self):
        # 12:00 and 13:00 UTC are 5 and 6 AM in daylight time, 4 and 5 AM in standard time. The
        # fall-back day itself is in standard time by 12:00 UTC.
        self.assertEqual(
            "5,6", self.detection_facts["irrigation_hours"]["pacific-irrigates|before"]
        )
        self.assertEqual(
            "4,5", self.detection_facts["irrigation_hours"]["pacific-irrigates|after"]
        )
        # Both readings of the repeated 1 AM hour have a detection row with their own offset
        self.assertEqual(
            ["-07:00", "-08:00"], self.detection_facts["fall_back_offsets"]
        )

    # --- irrigation events ---

    def test_irrigation_rows_keep_the_readings_instant(self):
        unmatched = self._query("""
            SELECT COUNT(*) FROM IRRIGATION_CADC_INT_TEST i
            LEFT JOIN READINGS r ON r.DEVICE_ID = i.DEVICE_ID AND r.FLOWTIME = i.FLOWTIME_TS
            WHERE r.DEVICE_ID IS NULL
        """)[0][0]
        self.assertEqual(0, unmatched)

    def test_watering_across_the_window_seam_is_one_event(self):
        # Seam runs in UTC: 22:00 to 03:00 UTC, and 21:00 to 02:00 Pacific standard time
        for device_id, seam in (
            ("utc-irrigates", UTC_SEAM),
            ("pacific-irrigates", PACIFIC_SEAM),
            ("missing-flowtime", PACIFIC_SEAM),
        ):
            first, last = (t.astimezone(UTC).strftime("%Y-%m-%d %H:%M") for t in seam)
            events = self._events(
                "IRRIGATION_CADC_INT_TEST_AGG", device_id, "IS_IRRIGATION"
            )
            with self.subTest(device_id=device_id):
                # One event of 6 hours from the run's first hour, and no piece of it on its own
                self.assertEqual(
                    [(first, 6)], [e for e in events if first <= e[0] <= last]
                )

    def test_daily_watering_is_two_hour_events_at_the_readings_time(self):
        utc_events = self._events(
            "IRRIGATION_CADC_INT_TEST_AGG", "utc-irrigates", "IS_IRRIGATION"
        )
        pacific_events = self._events(
            "IRRIGATION_CADC_INT_TEST_AGG", "pacific-irrigates", "IS_IRRIGATION"
        )
        for events in (utc_events, pacific_events):
            daily = [e for e in events if e[1] == 2]
            # One per clock day of the two windows, 2026-10-15 to 2026-11-23, all at 12:00 UTC
            self.assertEqual(40, len(daily))
            self.assertEqual({"12:00"}, {e[0][11:] for e in daily})

    def test_no_irrigation_for_a_quiet_meter(self):
        self.assertEqual(
            [], self._events("IRRIGATION_CADC_INT_TEST_AGG", "quiet", "IS_IRRIGATION")
        )

    def test_rows_without_flowtime_are_left_out_and_reported(self):
        self.assertEqual(150, self.flowtime_rows_removed)
        kept = self._query(f"""
            SELECT COUNT(*) FROM IRRIGATION_CADC_INT_TEST
            WHERE DEVICE_ID = 'missing-flowtime'
              AND FLOWTIME_TS::TIMESTAMP_NTZ >= '{MISSING_FROM}' AND FLOWTIME_TS::TIMESTAMP_NTZ < '{MISSING_TO}'
        """)[0][0]
        self.assertEqual(0, kept)
        self.assertTrue(
            any(
                "detection rows" in m and "kept" in m for m in self.first_window_errors
            ),
            self.first_window_errors,
        )
        self.assertEqual([], self.second_window_errors)

    # --- leak events ---

    def test_leak_across_the_window_seam_is_one_event(self):
        self.assertEqual(
            [("2026-11-12 20:00", 72)],  # 12:00 Pacific standard time
            self._events("LEAKS_CADC_INT_TEST_AGG", "leak-across-window", "IS_LEAK"),
        )

    def test_leak_through_two_windows_is_one_event(self):
        self.assertEqual(
            [("2026-10-16 00:00", 864)],
            self._events("LEAKS_CADC_INT_TEST_AGG", "leak-two-windows", "IS_LEAK"),
        )

    def test_no_leak_for_a_quiet_meter(self):
        self.assertEqual(
            0,
            self._query(
                "SELECT COUNT(*) FROM LEAKS_CADC_INT_TEST WHERE DEVICE_ID = 'quiet'"
            )[0][0],
        )

    # --- both tables ---

    def test_no_overlapping_events(self):
        for table, flag in (
            ("IRRIGATION_CADC_INT_TEST_AGG", "IS_IRRIGATION"),
            ("LEAKS_CADC_INT_TEST_AGG", "IS_LEAK"),
        ):
            overlapping = self._query(f"""
                SELECT COUNT(*) FROM {table} a
                JOIN {table} b
                  ON a.DEVICE_ID = b.DEVICE_ID AND a.EVENT_ID <> b.EVENT_ID
                 AND a.EVENT_START_TS < b.EVENT_END_TS AND b.EVENT_START_TS < a.EVENT_END_TS
                WHERE a.{flag} AND b.{flag}
            """)[0][0]
            with self.subTest(table=table):
                self.assertEqual(0, overlapping)


if __name__ == "__main__":
    unittest.main()
