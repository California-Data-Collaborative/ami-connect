"""
Keep a demo agency's AMI data current.

A demo agency has one real year of hourly readings (its base year) and no source that delivers new ones. Each
day the days that are over and not yet loaded get the readings of the same calendar days of the base year, and
everything derived from readings is then built the way it is for an agency with a real source: irrigation
detection with RECOMPUTE_IRRIGATION, then the storage sink's post processor over the last 30 days (meter scores,
leak events, irrigation events), as BaseAMIAdapter.post_process runs it.

Copying always from the base year, rather than from one year before each day, means a day that is never loaded
does not leave a gap in later years. A target day without a source day (February 29) gets no readings.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta
import logging

import pytz

from amiadapters.storage.snowflake import SnowflakeStorageSink

logger = logging.getLogger(__name__)

# The days the readings step looks back for the last loaded day, and the detection step for unclassified days.
# Bounds that keep Snowflake pruning the readings table.
LAST_LOADED_LOOKBACK_DAYS = 400
DETECTION_CHECK_DAYS = 7

# The detection task IRRIGATION_DETECTION_DAILY starts at 06:00 Pacific and runs for about ten minutes;
# RECOMPUTE_IRRIGATION must not run beside it.
DETECTION_TASK_HOUR_PACIFIC = 6


@dataclass(frozen=True)
class DemoAgency:
    org_id: str
    base_year: int
    timezone: str

    @property
    def tz(self):
        return pytz.timezone(self.timezone)


class DemoDataExtender:

    def __init__(
        self,
        agency: DemoAgency,
        sink: SnowflakeStorageSink,
        meters_table: str = "ami_connect.meters",
        recompute_procedure: str = "wavelet.recompute_irrigation",
    ):
        self.agency = agency
        self.sink = sink
        self.readings_table = sink.readings_table
        self.detection_table = sink.detection_table
        self.meters_table = meters_table
        self.recompute_procedure = recompute_procedure

    def copy_readings(self, now: datetime = None) -> str | None:
        """
        Copy the base year's readings into every day after the last loaded day up to yesterday in the agency's
        time zone. Returns the first day written (ISO date), or None when every day that is over is loaded.
        """
        today = self._today(now)
        conn = self.sink.sink_config.connection()
        cur = conn.cursor()
        cur.execute(f"""
            select to_char(convert_timezone('{self.agency.timezone}', max(flowtime))::date, 'YYYY-MM-DD')
            from {self.readings_table}
            where org_id = '{self.agency.org_id}'
            and flowtime >= dateadd(day, -{LAST_LOADED_LOOKBACK_DAYS}, current_timestamp())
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
            return None
        cur.execute(f"select * from {self.readings_table} limit 0")
        columns = [d[0] for d in cur.description]
        for first, last in ranges:
            self._copy_range(cur, columns, first, last)
        return ranges[0][0].isoformat()

    def detect_irrigation(self, first_new_day: str | None = None, now: datetime = None):
        """
        Classify the readings that have no detection row yet, from the last few days or from the first day the
        readings step copied, whichever is earlier. Days whose readings all have a detection row are left alone,
        so a profile renewed at the start of a month never rewrites a day that is already classified (and an
        irrigation event that Wavelet already holds keeps its start).
        """
        now = now or datetime.now(pytz.utc)
        local_now = now.astimezone(self.agency.tz)
        if local_now.hour == DETECTION_TASK_HOUR_PACIFIC and local_now.minute < 30:
            raise Exception(
                "The irrigation detection task runs at 06:00 Pacific; run this after 06:30"
            )
        today = local_now.date()
        check_from = today - timedelta(days=DETECTION_CHECK_DAYS)
        if first_new_day:
            check_from = min(check_from, date.fromisoformat(first_new_day))
        cur = self.sink.sink_config.connection().cursor()
        cur.execute(f"""
            with readings as (
                select convert_timezone('{self.agency.timezone}', flowtime)::date as day, count(*) as n
                from {self.readings_table}
                where org_id = '{self.agency.org_id}'
                and interval_value is not null
                and flowtime >= {midnight(check_from, self.agency.timezone)}
                and flowtime < {midnight(today, self.agency.timezone)}
                group by 1
            ), detected as (
                select convert_timezone('{self.agency.timezone}', flowtime)::date as day, count(*) as n
                from {self.detection_table}
                where source = '{self.agency.org_id}'
                and flowtime >= {midnight(check_from, self.agency.timezone)}
                and flowtime < {midnight(today, self.agency.timezone)}
                group by 1
            )
            select to_char(min(r.day), 'YYYY-MM-DD'), to_char(max(r.day), 'YYYY-MM-DD')
            from readings r left join detected d on d.day = r.day
            where coalesce(d.n, 0) <> r.n
        """)
        first, last = cur.fetchone() or (None, None)
        if not first:
            logger.info(
                f"{self.agency.org_id}: every reading since {check_from} has a detection row"
            )
            return
        to_day = date.fromisoformat(last) + timedelta(days=1)
        cur.execute(
            f"call {self.recompute_procedure}('{self.agency.org_id}', '{first}'::date, '{to_day}'::date, false)"
        )
        result = cur.fetchone()[0]
        logger.info(f"{self.agency.org_id} {first}..{last}: {result}")
        if not result.startswith("irrigation recompute complete"):
            raise Exception(f"Irrigation detection changed nothing: {result}")

    def post_process(
        self, run_id: str, first_new_day: str | None, now: datetime = None
    ):
        """
        The sink's post processor over the last 30 days, the window every agency's daily run uses. Rebuilding the
        same rolling window every day is what keeps each leak's start where Wavelet first saw it. When the
        readings step filled days older than that, the window starts at the first of them.
        """
        end = (now or datetime.now(pytz.utc)).replace(tzinfo=None)
        start = end - timedelta(days=30)
        if first_new_day:
            start = min(start, datetime.fromisoformat(first_new_day))
        logger.info(
            f"Running post processor for {self.agency.org_id} from {start} to {end}"
        )
        self.sink.exec_postprocessor(run_id, start, end)

    def _today(self, now: datetime = None) -> date:
        return (now or datetime.now(pytz.utc)).astimezone(self.agency.tz).date()

    def _copy_range(self, cur, columns: list[str], first: date, last: date):
        years = first.year - self.agency.base_year
        tz = self.agency.timezone
        start, end = midnight(first, tz), midnight(last + timedelta(days=1), tz)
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
            and flowtime >= {midnight(date(self.agency.base_year, 1, 1), tz)}
            and flowtime < {midnight(date(self.agency.base_year + 1, 1, 1), tz)}
            and dateadd('year', {years}, flowtime) >= {start}
            and dateadd('year', {years}, flowtime) < {end}
            and device_id in (
                select device_id from {self.meters_table}
                where org_id = '{self.agency.org_id}' and row_active_until is null
            )
        """
        cur.execute(f"select count(*) {source}")
        expected = cur.fetchone()[0]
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


def midnight(day: date, timezone: str) -> str:
    """Snowflake expression for the start of a calendar day in a time zone."""
    return f"timestamp_tz_from_parts({day.year}, {day.month}, {day.day}, 0, 0, 0, 0, '{timezone}')"
