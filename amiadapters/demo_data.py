"""
Keep a demo agency's AMI data current.

A demo agency has one real year of hourly readings (its base year) and no source that delivers new ones. Each
day the days that are over and not yet loaded get the readings of the same calendar days of the base year, and
everything derived from readings is then built the way it is for an agency with a real source: irrigation
detection with RECOMPUTE_IRRIGATION (or the sink's port of it, once detection is live), then the storage
sink's post processor over the last 30 days (meter scores, leak events, irrigation events), the window
BaseAMIAdapter.post_process uses.

Copying always from the base year, rather than from one year before each day, means a day that is never loaded
does not leave a gap in later years. A target day without a source day (February 29) gets no readings.

Each step works out what it has to do from the tables, not from the step before it, so a run that fails part
way is completed by the next run. That holds because a run never copies more than MAX_CATCH_UP_DAYS days: every
day a run can have copied lies inside the 30 days that the detection step checks and the post processor rebuilds.
A longer gap is refused and filled by hand.

Days are Pacific calendar days: RECOMPUTE_IRRIGATION and the detection task work in Pacific days.
"""

import calendar
from dataclasses import dataclass
from datetime import date, datetime, timedelta
import logging

import pytz

from amiadapters.storage.snowflake import SnowflakeStorageSink

logger = logging.getLogger(__name__)

PACIFIC = "America/Los_Angeles"

# The window of the sink's post processor in every agency's daily run (BaseAMIAdapter.post_process)
POST_PROCESS_DAYS = 30

# The most days one run copies. Kept under POST_PROCESS_DAYS so the detection check and the post processor of
# this run, or of the next one after a failure, cover every copied day.
MAX_CATCH_UP_DAYS = 28

# How far back the readings step looks for the last loaded day. A bound that keeps Snowflake pruning the
# readings table.
LAST_LOADED_LOOKBACK_DAYS = 400

# The detection task IRRIGATION_DETECTION_DAILY starts at 06:00 Pacific and runs for about ten minutes;
# RECOMPUTE_IRRIGATION must not run beside it.
DETECTION_TASK_HOUR_PACIFIC = 6


@dataclass(frozen=True)
class DemoAgency:
    org_id: str
    base_year: int
    # The agency has no configured source to take its irrigation_district_override from
    irrigation_district_override: float = None

    def __post_init__(self):
        # dateadd('year', n, ...) moves February 29 onto February 28, which would double that day's readings
        if calendar.isleap(self.base_year):
            raise ValueError(
                f"A demo agency's base year cannot be a leap year: {self.base_year}"
            )


class DemoDataExtender:

    def __init__(
        self,
        agency: DemoAgency,
        sink: SnowflakeStorageSink,
        meters_table: str,
        recompute_procedure: str,
        detects_from_sink: bool = False,
    ):
        """
        The readings and detection tables are the sink's. meters_table and recompute_procedure have no default:
        the procedure writes to the detection table it was created for, so a sink pointed at copies of the tables
        needs the copies' meters table and procedure named with it. With detects_from_sink, the sink recomputes
        detection instead of the procedure.
        """
        self.agency = agency
        self.sink = sink
        self.readings_table = sink.readings_table
        self.detection_table = sink.detection_table
        self.meters_table = meters_table
        self.recompute_procedure = recompute_procedure
        self.detects_from_sink = detects_from_sink

    def copy_readings(self, now: datetime = None):
        """
        Copy the base year's readings into every day after the last loaded day up to yesterday. The last loaded
        day is looked for among the days that are over, so a reading dated today or later does not make the
        days before it look loaded.
        """
        today = pacific_date(now)
        cur = self.sink.sink_config.connection().cursor()
        cur.execute(f"""
            select to_char(convert_timezone('{PACIFIC}', max(flowtime))::date, 'YYYY-MM-DD')
            from {self.readings_table}
            where org_id = '{self.agency.org_id}'
            and flowtime >= dateadd(day, -{LAST_LOADED_LOOKBACK_DAYS}, current_timestamp())
            and flowtime < {midnight(today)}
        """)
        row = cur.fetchone()
        if not row or not row[0]:
            raise Exception(
                f"No readings for {self.agency.org_id} in the last {LAST_LOADED_LOOKBACK_DAYS} days: "
                "the first copy is done by hand"
            )
        last_loaded = date.fromisoformat(row[0])
        ranges = days_to_copy(last_loaded, today)
        if not ranges:
            logger.info(
                f"{self.agency.org_id}: readings are loaded through {last_loaded}"
            )
            return
        missing = (today - last_loaded).days - 1
        if missing > MAX_CATCH_UP_DAYS:
            raise Exception(
                f"{self.agency.org_id} has no readings for the {missing} days after {last_loaded}. A run copies at "
                f"most {MAX_CATCH_UP_DAYS} days, so that the detection check and the post processor cover every "
                "copied day; a longer gap is filled by hand (readings, RECOMPUTE_IRRIGATION, then the sink's "
                "leak and irrigation backfills). Nothing written"
            )
        cur.execute(f"select * from {self.readings_table} limit 0")
        columns = [d[0] for d in cur.description]
        for first, last in ranges:
            self._copy_range(cur, columns, first, last)

    def detect_irrigation(self, now: datetime = None):
        """
        Classify the readings of the last 30 days that have no detection row yet. A day whose readings all have
        a detection row is left alone, so a profile renewed at the start of a month never rewrites a day that is
        already classified (and an irrigation event that Wavelet already holds keeps its start).
        """
        now = now or datetime.now(pytz.utc)
        pacific_now = now.astimezone(pytz.timezone(PACIFIC))
        # From the sink, detection is live: the task is suspended and the DAG's pool keeps writers apart
        if (
            not self.detects_from_sink
            and pacific_now.hour == DETECTION_TASK_HOUR_PACIFIC
            and pacific_now.minute < 30
        ):
            raise Exception(
                "The irrigation detection task runs at 06:00 Pacific; run this after 06:30"
            )
        today = pacific_now.date()
        check_from = today - timedelta(days=POST_PROCESS_DAYS)
        cur = self.sink.sink_config.connection().cursor()
        cur.execute(f"""
            with readings as (
                select convert_timezone('{PACIFIC}', flowtime)::date as day, count(*) as n
                from {self.readings_table}
                where org_id = '{self.agency.org_id}'
                and interval_value is not null
                and flowtime >= {midnight(check_from)}
                and flowtime < {midnight(today)}
                group by 1
            ), detected as (
                select convert_timezone('{PACIFIC}', flowtime)::date as day, count(*) as n
                from {self.detection_table}
                where source = '{self.agency.org_id}'
                and flowtime >= {midnight(check_from)}
                and flowtime < {midnight(today)}
                group by 1
            )
            select to_char(r.day, 'YYYY-MM-DD')
            from readings r left join detected d on d.day = r.day
            where coalesce(d.n, 0) <> r.n
            order by 1
        """)
        unclassified = [date.fromisoformat(row[0]) for row in cur.fetchall()]
        if not unclassified:
            logger.info(
                f"{self.agency.org_id}: every reading since {check_from} has a detection row"
            )
            return
        # One call per run of consecutive days, so no classified day between two unclassified ones is rewritten
        for first, last in consecutive_ranges(unclassified):
            if self.detects_from_sink:
                self.sink.replace_irrigation_hours(
                    self.agency.irrigation_district_override,
                    first,
                    last,
                    allow_removal=False,
                )
                continue
            cur.execute(
                f"call {self.recompute_procedure}('{self.agency.org_id}', '{first}'::date, "
                f"'{last + timedelta(days=1)}'::date, false)"
            )
            result = cur.fetchone()[0]
            logger.info(f"{self.agency.org_id} {first}..{last}: {result}")
            if not result.startswith("irrigation recompute complete"):
                raise Exception(f"Irrigation detection changed nothing: {result}")

    def post_process(self, run_id: str, now: datetime = None):
        """
        The sink's post processor over the last 30 days, the window every agency's daily run uses. Rebuilding the
        same rolling window every day is what keeps each leak's start where Wavelet first saw it.
        """
        end = (now or datetime.now(pytz.utc)).replace(tzinfo=None)
        start = end - timedelta(days=POST_PROCESS_DAYS)
        logger.info(
            f"Running post processor for {self.agency.org_id} from {start} to {end}"
        )
        self.sink.exec_postprocessor(run_id, start, end)

    def _copy_range(self, cur, columns: list[str], first: date, last: date):
        years = first.year - self.agency.base_year
        start, end = midnight(first), midnight(last + timedelta(days=1))
        cur.execute(f"""
            select count(*) from {self.readings_table}
            where org_id = '{self.agency.org_id}' and flowtime >= {start} and flowtime < {end}
        """)
        existing = cur.fetchone()[0]
        if existing:
            raise Exception(
                f"{existing} readings of {self.agency.org_id} already exist in {first}..{last}; nothing written"
            )
        select_columns = ", ".join(
            f"dateadd('year', {years}, flowtime)" if c.lower() == "flowtime" else c
            for c in columns
        )
        # The meters that belong to an account: Wavelet joins events to meters, so other meters' events never arrive
        source = f"""
            from {self.readings_table}
            where org_id = '{self.agency.org_id}'
            and flowtime >= {midnight(date(self.agency.base_year, 1, 1))}
            and flowtime < {midnight(date(self.agency.base_year + 1, 1, 1))}
            and dateadd('year', {years}, flowtime) >= {start}
            and dateadd('year', {years}, flowtime) < {end}
            and device_id in (
                select device_id from {self.meters_table}
                where org_id = '{self.agency.org_id}' and row_active_until is null
            )
        """
        cur.execute(f"select count(*) {source}")
        expected = cur.fetchone()[0]
        if expected == 0 and has_source_day(first, last):
            raise Exception(
                f"The base year {self.agency.base_year} has no readings to copy into {first}..{last} for the "
                f"meters of {self.agency.org_id} that belong to an account; nothing written"
            )
        cur.execute("begin")
        try:
            cur.execute(
                f"insert into {self.readings_table} ({', '.join(columns)}) select {select_columns} {source}"
            )
            inserted = cur.rowcount
            if inserted != expected:
                raise Exception(f"Inserted {inserted} readings, expected {expected}")
            cur.execute("commit")
        except Exception:
            cur.execute("rollback")
            raise
        logger.info(
            f"{self.agency.org_id} {first}..{last}: {inserted} readings copied from {self.agency.base_year}"
        )


def pacific_date(now: datetime = None) -> date:
    return (now or datetime.now(pytz.utc)).astimezone(pytz.timezone(PACIFIC)).date()


def days_to_copy(last_loaded: date, today: date) -> list[tuple[date, date]]:
    """
    The days after last_loaded up to yesterday, as (first, last) ranges that each stay inside one calendar year
    (each year is copied from the base year with its own offset).
    """
    first, yesterday = last_loaded + timedelta(days=1), today - timedelta(days=1)
    ranges = []
    while first <= yesterday:
        last = min(yesterday, date(first.year, 12, 31))
        ranges.append((first, last))
        first = last + timedelta(days=1)
    return ranges


def consecutive_ranges(days: list[date]) -> list[tuple[date, date]]:
    """Sorted days as (first, last) runs of consecutive days."""
    ranges = []
    for day in days:
        if ranges and day == ranges[-1][1] + timedelta(days=1):
            ranges[-1] = (ranges[-1][0], day)
        else:
            ranges.append((day, day))
    return ranges


def has_source_day(first: date, last: date) -> bool:
    """Whether a day of first..last exists in a base year, that is, is not February 29."""
    day = first
    while day <= last:
        if (day.month, day.day) != (2, 29):
            return True
        day += timedelta(days=1)
    return False


def midnight(day: date) -> str:
    """Snowflake expression for the start of a Pacific calendar day."""
    return f"timestamp_tz_from_parts({day.year}, {day.month}, {day.day}, 0, 0, 0, 0, '{PACIFIC}')"
