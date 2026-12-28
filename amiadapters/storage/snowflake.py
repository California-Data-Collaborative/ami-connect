from abc import ABC, abstractmethod
from datetime import date, datetime, time as clock_time, timedelta
import logging
import time
from typing import List, Set

import pytz
from pytz.tzinfo import DstTzInfo

from amiadapters.metrics.base import Metrics, seconds_since
from amiadapters.models import GeneralMeterRead
from amiadapters.models import GeneralMeter
from amiadapters.configuration.models import ConfiguredStorageSink
from amiadapters.outputs.base import ExtractOutput
from amiadapters.storage.base import BaseAMIStorageSink, BaseAMIDataQualityCheck

logger = logging.getLogger(__name__)

# Size of each window when recomputing leak history
LEAK_BACKFILL_WINDOW_DAYS = 30
# How far back irrigation detection looks for the start of an event that is still running
IRRIGATION_MAX_LOOKBACK_DAYS = 365
# Tables read by leak and irrigation event building, relative to the sink's database
DETECTION_TABLE = "wavelet.global_irrigation_detection"
READINGS_TABLE = "ami_connect.readings"
# Written instead of DETECTION_TABLE while detection from the DAGs is being compared with the
# Snowflake task
SHADOW_DETECTION_TABLE = "wavelet.global_irrigation_detection_shadow"
PROFILE_TABLE = "wavelet.irrigation_meter_profile"
# The Snowflake task's own list of the orgs it detects, to be dropped with the task
TASK_DISTRICTS_FUNCTION = "wavelet.irrigation_district_overrides"
# Size of each window when recomputing irrigation history
IRRIGATION_BACKFILL_WINDOW_DAYS = 30

# Wavelet reads this table every night: each environment resyncs its leak or irrigation events
# with the event tables for the rows addressed to it (one row per org, event type and environment).
EVENT_RESYNC_REQUESTS_TABLE = "ami_connect.event_resync_requests"
EVENT_RESYNC_ENVIRONMENTS = ("dev", "staging", "production")
EVENT_TYPES = ("leak", "irrigation")

# Recomputing irrigation detection while the daily detection task runs can store an hour twice:
# both write the detection table (see sql/irrigation_detection_profile.sql)
DAILY_DETECTION_TASK = "IRRIGATION_DETECTION_DAILY"
DAILY_DETECTION_TASK_DATABASE = "CADC_AMI"
DAILY_DETECTION_TASK_SCHEMA = "WAVELET"
# A recompute does not start while the daily task runs or is due within this many hours
DETECTION_TASK_MARGIN_HOURS = 2
DETECTION_TASK_POLL_SECONDS = 60
DETECTION_TASK_MAX_POLLS = 180

# The irrigation detection coverage check: full Pacific days before today that must be
# classified, how far back older gaps are looked for, and most gaps of each kind it logs
COVERAGE_CHECK_DAYS = 29
COVERAGE_BACKFILL_LOOKBACK_DAYS = 200
COVERAGE_MAX_LOGGED = 30

# Irrigation detection, ported from sql/irrigation_detection_profile.sql, which documents the rules
PACIFIC = pytz.timezone("America/Los_Angeles")
# The daily run classifies the readings since midnight Pacific this many days back
IRRIGATION_DETECTION_WINDOW_DAYS = 30
# Snowflake cancels a statement of the daily detection after this long. Otherwise one could go on
# after the task's time limit released the pool, and commit beside the next writer. Three can
# follow one another (renewal, rows, renewal again) and must fit in IRRIGATION_DETECTION_TIMEOUT.
IRRIGATION_STATEMENT_TIMEOUT_SECONDS = 35 * 60
# The function IRRIGATION_AMOUNT of that file, over a reading u, its meter's profile p and the
# district override o. It must give the same result.
IRRIGATION_AMOUNT_SQL = """IFF(
                    GREATEST(u.interval_value, 0) >= 3 * GREATEST(p.baseline, 0.1::FLOAT)
                    AND GREATEST(u.interval_value, 0) - p.baseline >= GREATEST(p.baseline + 3, 3)
                    AND (
                        GREATEST(u.interval_value, 0) - p.baseline
                            >= IFF(COALESCE(o.override, 0) = 0, 16.0::FLOAT, o.override)
                        OR COALESCE(p.passes_gate, FALSE)
                    ),
                    LEAST(GREATEST(u.interval_value, 0) - p.baseline, 100),
                    0
                )::FLOAT"""


class RawSnowflakeTableLoader(ABC):
    """
    Abstraction used during raw Snowflake loads to keep code DRY.
    """

    @abstractmethod
    def table_name(self) -> str:
        """
        Name of the raw data table, e.g. "subeca_account_base
        """
        pass

    @abstractmethod
    def columns(self) -> List[str]:
        """
        List of column names for the Snowflake table. Should match the order of the data in the tuples from `prepare_raw_data`.
        Omit org_id and created_time, those are added automatically.
        """
        pass

    @abstractmethod
    def unique_by(self) -> List[str]:
        """
        List of column names that constitute the unique key on the Snowflake table. For a device/meter table, often the device ID field.
        For readings tables, often the device ID plus the flowtime field.
        """
        pass

    @abstractmethod
    def prepare_raw_data(self, extract_outputs: ExtractOutput) -> List[tuple]:
        """
        Defines how to get the raw data for this table out of the ExtractOutput object.
        Return as list of tuples that will be inserted into Snowflake table.
        """
        pass


class RawSnowflakeLoader:
    """
    An adapter must define how it stores raw data in Snowflake because, by nature,
    raw data schemas are specific to the adapter. This abstract class
    allows an adapter to define its implementation, then pass it up to
    the Snowflake sink abstractions during instantiation.
    """

    def __init__(self, table_loaders: List[RawSnowflakeTableLoader] = None):
        self.table_loaders = table_loaders

    @classmethod
    def with_table_loaders(
        cls, table_loaders: List[RawSnowflakeTableLoader]
    ) -> "RawSnowflakeLoader":
        """
        Factory method to create a RawSnowflakeLoader with specified table loaders.
        """
        return cls(table_loaders=table_loaders)

    def load(
        self,
        run_id: str,
        org_id: str,
        org_timezone: DstTzInfo,
        extract_outputs: ExtractOutput,
        snowflake_conn,
    ):
        """
        Using a Snowflake connection and output controller, get the raw
        data and store it in Snowflake.
        """
        for table_loader in self.table_loaders:
            raw_data = table_loader.prepare_raw_data(extract_outputs)
            self._load_raw_data_for_table(
                run_id=run_id,
                org_id=org_id,
                org_timezone=org_timezone,
                snowflake_conn=snowflake_conn,
                raw_data=raw_data,
                columns=table_loader.columns(),
                table=table_loader.table_name(),
                unique_by=table_loader.unique_by(),
            )

    def _load_raw_data_for_table(
        self,
        run_id: str,
        org_id: str,
        org_timezone: DstTzInfo,
        snowflake_conn,
        raw_data: List,
        table: str,
        unique_by: List[str],
        columns: Set[str] = None,
    ) -> None:
        """
        Extracts raw data from intermediate outputs and loads it into a Snowflake raw data table using an upsert (MERGE) operation.
        Args:
            run_id (str): Unique identifier for the current run or job.
            org_id (str): Organization identifier. Used to scope data to a specific organization in the Snowflake table.
            org_timezone (DstTzInfo): Timezone information for the organization. Used to correctly localize datetime fields during data load.
            snowflake_conn: Active Snowflake connection object.
            raw_data (List): List of dataclass instances representing the raw data to be loaded.
            fields (Set[str]): Set of dataclass field names to include in the load. Must match Snowflake table column names.
            table (str): Name of the target raw data table in Snowflake.
            unique_by (List[str]): List of field names (in addition to org_id) that uniquely identify a row in the base table.
            columns (Set[str], optional): Set of Snowflake table column names. If not provided, defaults to `fields`.
        Notes:
            - Assumes the target table includes 'org_id' and 'created_time' columns.
            - Performs upsert by creating a temporary table and executing a MERGE query.
        """
        temp_table = f"temp_{table}"
        unique_by = [u.lower() for u in unique_by]
        self._create_temp_table_with_raw_data(
            snowflake_conn,
            temp_table,
            table,
            org_timezone,
            org_id,
            raw_data,
            columns,
        )
        self._merge_raw_data_from_temp_table(
            snowflake_conn,
            table,
            temp_table,
            columns,
            unique_by,
        )

    def _create_temp_table_with_raw_data(
        self,
        snowflake_conn,
        temp_table,
        table,
        org_timezone,
        org_id,
        raw_data,
        columns=None,
    ) -> None:
        """
        Insert every object in raw_data into a temp copy of the table.
        """
        logger.info(f"Prepping for raw load to table {table}")

        # Create the temp table
        create_temp_table_sql = (
            f"CREATE OR REPLACE TEMPORARY TABLE {temp_table} LIKE {table};"
        )
        snowflake_conn.cursor().execute(create_temp_table_sql)

        # Insert raw data
        columns_as_comma_str = ", ".join(columns)
        qmarks = "?, " * (len(columns) - 1) + "?"
        insert_temp_data_sql = f"""
            INSERT INTO {temp_table} (org_id, created_time, {columns_as_comma_str}) 
                VALUES (?, ?, {qmarks})
        """
        created_time = datetime.now(tz=org_timezone)
        # Prepend org_id and created_time to each data tuple
        rows = [
            (
                org_id,
                created_time,
            )
            + i
            for i in raw_data
        ]
        snowflake_conn.cursor().executemany(insert_temp_data_sql, rows)

    def _merge_raw_data_from_temp_table(
        self,
        snowflake_conn,
        table: str,
        temp_table: str,
        columns: Set[str],
        unique_by: List[str],
    ) -> None:
        """
        Merge data from temp table into the base table using the unique_by keys
        """
        columns_lower = list(column.lower() for column in columns)
        logger.info(f"Merging {temp_table} into {table}")
        merge_sql = f"""
            MERGE INTO {table} AS target
            USING (
                -- Use GROUP BY to ensure there are no duplicate rows before merge
                SELECT 
                    org_id,
                    {", ".join(unique_by)},
                    {", ".join([f"max({name}) as {name}" for name in columns_lower if name not in unique_by])}, 
                    max(created_time) as created_time
                FROM {temp_table} t
                GROUP BY org_id, {", ".join(unique_by)}
            ) AS source
            ON source.org_id = target.org_id 
                {" ".join(f"AND source.{i} = target.{i}" for i in unique_by)}
            WHEN MATCHED THEN
                UPDATE SET
                    target.created_time = source.created_time,
                    {",".join([f"target.{name} = source.{name}" for name in columns_lower])}
            WHEN NOT MATCHED THEN
                INSERT (org_id, {", ".join(name for name in columns_lower)}, created_time) 
                        VALUES (source.org_id, {", ".join(f"source.{name}" for name in columns_lower)}, source.created_time)
        """
        snowflake_conn.cursor().execute(merge_sql)


class SnowflakeStorageSink(BaseAMIStorageSink):
    """
    AMI Storage Sink for Snowflake database.
    """

    def __init__(
        self,
        org_id: str,
        org_timezone: DstTzInfo,
        sink_config: ConfiguredStorageSink,
        raw_loader: RawSnowflakeLoader,
        metrics: Metrics,
        detection_table: str = DETECTION_TABLE,
        readings_table: str = READINGS_TABLE,
        profile_table: str = PROFILE_TABLE,
    ):
        self.org_id = org_id
        self.org_timezone = org_timezone
        self.raw_loader = raw_loader
        # The tables leak and irrigation event building read. Tests point them at their own copies.
        self.detection_table = detection_table
        self.readings_table = readings_table
        self.profile_table = profile_table
        super().__init__(sink_config, metrics)

    def store_raw(self, run_id: str, extract_outputs: ExtractOutput):
        """
        Store raw data using the specified RawSnowflakeLoader.
        """
        with self.metrics.timed_task(
            "snowflake_storage_sink.store_raw",
            tags={"org_id": self.org_id},
        ):
            # Adapter may choose not to specify a raw data loader. If so, skip it.
            if self.raw_loader is None:
                return
            conn = self.sink_config.connection()
            return self.raw_loader.load(
                run_id, self.org_id, self.org_timezone, extract_outputs, conn
            )

    def store_transformed(
        self, run_id: str, meters: List[GeneralMeter], reads: List[GeneralMeterRead]
    ):
        """
        Store transformed data into our generalized tables in Snowflake.
        """
        with self.metrics.timed_task(
            "snowflake_storage_sink.store_transformed",
            tags={"org_id": self.org_id},
        ):
            conn = self.sink_config.connection()
            self._upsert_meters(meters, conn)
            self._upsert_reads(reads, conn)
            self.metrics.incr(
                "snowflake_storage_sink.meters_stored",
                len(meters),
                tags={"org_id": self.org_id},
            )
            self.metrics.incr(
                "snowflake_storage_sink.reads_stored",
                len(reads),
                tags={"org_id": self.org_id},
            )

    def _upsert_meters(
        self,
        meters: List[GeneralMeter],
        conn,
        row_active_from=None,
        table_name="meters",
    ):
        self._verify_no_duplicate_meters(meters)

        if row_active_from is None:
            row_active_from = datetime.now(tz=pytz.UTC)

        temp_table_name = f"temp_{table_name}"
        create_temp_table_sql = (
            f"CREATE OR REPLACE TEMPORARY TABLE {temp_table_name} LIKE {table_name};"
        )
        conn.cursor().execute(create_temp_table_sql)

        insert_to_temp_table_sql = f"""
            INSERT INTO {temp_table_name} (
                org_id, device_id, account_id, location_id, meter_id, 
                endpoint_id, meter_install_date, meter_size, meter_manufacturer, 
                multiplier, location_address, location_city, location_state, location_zip,
                row_active_from
            ) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        rows = [self._meter_tuple(m, row_active_from) for m in meters]
        conn.cursor().executemany(insert_to_temp_table_sql, rows)

        # We use a Type 2 Slowly Changing Dimension pattern for our meters table
        # Our implementation follows a pattern in this blog post: https://medium.com/@amit-jsr/implementing-scd2-in-snowflake-slowly-changing-dimension-type-2-7ff793647150
        # It's extremely important that the source table has no duplicates on the "merge_key"!
        # Also, if new columns are added, be careful to update this query in each place column names are referenced.
        merge_sql = f"""
            MERGE INTO {table_name} AS target
            USING(
                SELECT CONCAT(tm.org_id, '|', tm.device_id) as merge_key, tm.*
                FROM {temp_table_name} tm
                
                UNION ALL
                
                SELECT NULL as merge_key, tm2.*
                FROM {temp_table_name} tm2
                JOIN {table_name} m2 ON tm2.org_id = m2.org_id AND tm2.device_id = m2.device_id
                WHERE m2.row_active_until IS NULL AND
                    ARRAY_CONSTRUCT(tm2.account_id, tm2.location_id, tm2.meter_id, tm2.endpoint_id, tm2.meter_install_date, tm2.meter_size, tm2.meter_manufacturer, tm2.multiplier, tm2.location_address, tm2.location_city, tm2.location_state, tm2.location_zip)
                    <>
                    ARRAY_CONSTRUCT(m2.account_id, m2.location_id, m2.meter_id, m2.endpoint_id, m2.meter_install_date, m2.meter_size, m2.meter_manufacturer, m2.multiplier, m2.location_address, m2.location_city, m2.location_state, m2.location_zip)
            ) AS source

            ON CONCAT(target.org_id, '|', target.device_id) = source.merge_key
            WHEN MATCHED
                AND target.row_active_until IS NULL
                AND ARRAY_CONSTRUCT(target.account_id, target.location_id, target.meter_id, target.endpoint_id, target.meter_install_date, target.meter_size, target.meter_manufacturer, target.multiplier, target.location_address, target.location_city, target.location_state, target.location_zip)
                    <>
                    ARRAY_CONSTRUCT(source.account_id, source.location_id, source.meter_id, source.endpoint_id, source.meter_install_date, source.meter_size, source.meter_manufacturer, source.multiplier, source.location_address, source.location_city, source.location_state, source.location_zip)
            THEN
                UPDATE SET
                    target.row_active_until = '{row_active_from.isoformat()}'
            WHEN NOT MATCHED THEN
                INSERT (org_id, device_id, account_id, location_id, meter_id, 
                        endpoint_id, meter_install_date, meter_size, meter_manufacturer, 
                        multiplier, location_address, location_city, location_state, location_zip,
                        row_active_from)
                VALUES (source.org_id, source.device_id, source.account_id, source.location_id, source.meter_id, 
                        source.endpoint_id, source.meter_install_date, source.meter_size, source.meter_manufacturer, 
                        source.multiplier, source.location_address, source.location_city, source.location_state, source.location_zip,
                        '{row_active_from.isoformat()}');
        """
        conn.cursor().execute(merge_sql)

    def exec_postprocessor(self, run_id: str, min_date: datetime, max_date: datetime):
        with self.metrics.timed_task(
            "snowflake_storage_sink.exec_postprocessor",
            tags={"org_id": self.org_id},
        ):

            conn = self.sink_config.connection()

            # Ensure meters_score table exists (no-op after first run)
            conn.cursor().execute(f"""
                create table if not exists meters_score_{self.org_id} (
                    org_id              text,
                    device_id           text,
                    class_full_name     text,
                    first_read          timestamp_ntz,
                    last_read           timestamp_ntz,
                    last_read_hours     float,
                    observations        number(18,0),
                    hours_in_period     float,
                    read_freq           float,
                    unread_freq         float,
                    stuck_events        number(18,0),
                    stuck_hours         float,
                    duration_hours_thr  float,
                    total_usage         float,
                    used_hours          float,
                    idle_hours          float,
                    avg_hourly_usage    float,
                    unaccounted         float,
                    z_last_read         float,
                    z_unread_freq       float,
                    z_stuck_hours       float,
                    z_stuck_events      float,
                    z_unaccounted       float,
                    score_last_read     float,
                    score_unread_freq   float,
                    score_stuck_hours   float,
                    score_stuck_events  float,
                    score_unaccounted   float,
                    score               float
                )
            """)

            # Delete existing rows for this org, then insert fresh results
            conn.cursor().execute(f"""
                delete from meters_score_{self.org_id}
                where org_id = '{self.org_id}'
            """)

            ami_meters_score_sql = f"""
            insert into meters_score_{self.org_id}
            with cte as
            (
                select org_id
                    , device_id
                    , flowtime::timestamp_ntz as flowtime
                    , lag(flowtime) over(partition by org_id, device_id order by flowtime)::timestamp_ntz as flowtime0
                    , datediff(second, flowtime0, flowtime::timestamp_ntz) as flowinterval
                    , interval_value
                    , register_value
                    , coalesce(estimated::boolean, false) as estimated
                    , case when not coalesce(estimated::boolean, false) and flowinterval = 3600 and interval_value > 0 then interval_value end as interval_value_clean
                from ami_connect.readings
                where 1=1
                and org_id = '{self.org_id}'
                and flowtime::timestamp_ntz::date >= '{min_date.isoformat()}'
                and flowtime::timestamp_ntz::date <= '{max_date.isoformat()}'
            )
            , cte2 as
            (
                 select *
                    , conditional_change_event(coalesce(interval_value, 0) = 0) over(partition by org_id, device_id order by flowtime desc) as grp
                from cte
                where flowinterval is not null
            )
            , failing_meters_0 as
            (
                select r.*
                    -- , count(interval_value) over(partition by r.org_id, r.device_id, grp) as observations
                    , sum(flowinterval) over(partition by r.org_id, r.device_id, grp) / 3600 as duration_hours
                    , c.class_full_name
                from cte2 r
                join ami_connect.meters m on r.org_id = m.org_id and r.device_id = m.device_id and m.row_active_until is null
                join wavelet.customer_location_data c on m.account_id = c.cust_id_from_utility and m.location_id = c.location_id_from_utility
            )
            , failing_meters_thresholds as
            (
                select org_id
                    , class_full_name
                    , percentile_cont(0.99999) within group (order by duration_hours) as duration_hours_thr
                    , duration_hours_thr / 24 as duration_days_thr
                from
                (
                    select distinct org_id, class_full_name, duration_hours, device_id, grp
                    from failing_meters_0
                    where coalesce(interval_value, 0) = 0
                )
                group by all
            )
            , failing_meters_score_0 as
            (
                select
                    a.org_id
                    , a.device_id
                    , a.class_full_name
                    , min(a.flowtime) as first_read
                    , max(a.flowtime) as last_read
                    , datediff(hour, last_read::date, '{max_date.isoformat()}') as last_read_hours
                    --
                    , count(interval_value) as observations
                    , datediff(hour, '{min_date.isoformat()}', '{max_date.isoformat()}') + 24 as hours_in_period
                    , observations / hours_in_period as read_freq
                    , 1 - read_freq as unread_freq
                    --
                    , count(distinct case when duration_hours > duration_hours_thr and coalesce(interval_value, 0) = 0 then grp end) stuck_events
                    , sum(case when duration_hours > duration_hours_thr and coalesce(interval_value, 0) = 0 then flowinterval else 0 end)/3600 stuck_hours
                    , duration_hours_thr
                    --
                    ,sum(case when coalesce(interval_value,0) > 0 then interval_value end) as total_usage
                    ,sum(case when coalesce(interval_value,0) > 0 then flowinterval end)/3600 as used_hours
                    ,sum(case when coalesce(interval_value,0) = 0 then flowinterval end)/3600 as idle_hours
                    ,total_usage / used_hours as avg_hourly_usage
                    ,avg_hourly_usage * stuck_hours as unaccounted
                from failing_meters_0 a
                join failing_meters_thresholds b on a.org_id = b.org_id and a.class_full_name = b.class_full_name
                group by all
            )
            , z_scores as
            (
                select *
                    , (last_read_hours - avg(last_read_hours) over(partition by org_id, class_full_name)) / nullif(stddev(last_read_hours) over(partition by org_id, class_full_name), 0) as z_last_read
                    , (unread_freq     - avg(unread_freq    ) over(partition by org_id, class_full_name)) / nullif(stddev(unread_freq    ) over(partition by org_id, class_full_name), 0) as z_unread_freq
                    , (stuck_hours     - avg(stuck_hours    ) over(partition by org_id, class_full_name)) / nullif(stddev(stuck_hours    ) over(partition by org_id, class_full_name), 0) as z_stuck_hours
                    , (stuck_events    - avg(stuck_events   ) over(partition by org_id, class_full_name)) / nullif(stddev(stuck_events   ) over(partition by org_id, class_full_name), 0) as z_stuck_events
                    , (unaccounted     - avg(unaccounted    ) over(partition by org_id, class_full_name)) / nullif(stddev(unaccounted    ) over(partition by org_id, class_full_name), 0) as z_unaccounted
                from failing_meters_score_0
            )
            select *
                ,1+4*((z_last_read   -min(z_last_read)    over(partition by org_id, class_full_name))/nullif((max(z_last_read)    over(partition by org_id, class_full_name)-min(z_last_read)    over(partition by org_id, class_full_name)),0)) as score_last_read
                ,1+4*((z_unread_freq -min(z_unread_freq)  over(partition by org_id, class_full_name))/nullif((max(z_unread_freq)  over(partition by org_id, class_full_name)-min(z_unread_freq)  over(partition by org_id, class_full_name)),0)) as score_unread_freq
                ,1+4*((z_stuck_hours -min(z_stuck_hours)  over(partition by org_id, class_full_name))/nullif((max(z_stuck_hours)  over(partition by org_id, class_full_name)-min(z_stuck_hours)  over(partition by org_id, class_full_name)),0)) as score_stuck_hours
                ,1+4*((z_stuck_events-min(z_stuck_events) over(partition by org_id, class_full_name))/nullif((max(z_stuck_events) over(partition by org_id, class_full_name)-min(z_stuck_events) over(partition by org_id, class_full_name)),0)) as score_stuck_events
                ,1+4*((z_unaccounted -min(z_unaccounted)  over(partition by org_id, class_full_name))/nullif((max(z_unaccounted)  over(partition by org_id, class_full_name)-min(z_unaccounted)  over(partition by org_id, class_full_name)),0)) as score_unaccounted
                ,(1 * coalesce(score_last_read,    0)
                + 1 * coalesce(score_unread_freq,  0)
                + 1 * coalesce(score_stuck_hours,  0)
                + 1 * coalesce(score_stuck_events, 0)
                + 1 * coalesce(score_unaccounted,  0)
                ) / (1 + 1 + 1 + 1 + 1)::float as score
            from z_scores
            """
            conn.cursor().execute(ami_meters_score_sql)

            ami_meters_score_agg_sql = f"""
                create or replace table meters_score_{self.org_id}_agg
                as
                select
                    org_id
                    , class_full_name
                    , array_agg(device_id)          as device_ids
                    , array_agg(score)              as scores
                    , array_agg(score_last_read)    as scores_last_read
                    , array_agg(score_unread_freq)  as scores_unread_freq
                    , array_agg(score_stuck_hours)  as scores_stuck_hours
                    , array_agg(score_stuck_events) as scores_stuck_events
                    , array_agg(score_unaccounted)  as scores_unaccounted
                    , avg(score)                    as avg_score
                    , stddev(score)                 as stddev_score
                    , avg(score_last_read)          as avg_score_last_read
                    , avg(score_unread_freq)        as avg_score_unread_freq
                    , avg(score_stuck_hours)        as avg_score_stuck_hours
                    , avg(score_stuck_events)       as avg_score_stuck_events
                    , avg(score_unaccounted)        as avg_score_unaccounted
                from meters_score_{self.org_id}
                group by org_id, class_full_name
            """
            conn.cursor().execute(ami_meters_score_agg_sql)

            self._exec_leak_detection(conn, min_date, max_date)

            self._exec_irrigation_detection(conn, min_date, max_date)

    def exec_leak_detection(self, run_id: str, min_date: datetime, max_date: datetime):
        """
        Recompute leak events for the min_date..max_date window without the rest of the
        post processor, e.g. to backfill leak history.
        """
        with self.metrics.timed_task(
            "snowflake_storage_sink.exec_leak_detection",
            tags={"org_id": self.org_id},
        ):
            conn = self.sink_config.connection()
            self._exec_leak_detection(conn, min_date, max_date)

    def backfill_leak_detection(
        self,
        run_id: str,
        start_date: datetime,
        end_date: datetime,
        window_days: int = LEAK_BACKFILL_WINDOW_DAYS,
    ):
        """
        Recompute leak history from start_date to end_date in consecutive windows, oldest first,
        so each window continues the leaks that were still active at the end of the previous one.
        """
        window_start = start_date
        while window_start.date() <= end_date.date():
            window_end = min(window_start + timedelta(days=window_days - 1), end_date)
            logger.info(
                f"Recomputing leaks for {self.org_id} from {window_start.date()} to {window_end.date()}"
            )
            self.exec_leak_detection(run_id, window_start, window_end)
            window_start = window_end + timedelta(days=1)

    def _exec_leak_detection(self, conn, min_date: datetime, max_date: datetime):
        """
        Detect leaks in the readings and store them per hour in leaks_{org_id}, then rebuild
        the per event leaks_{org_id}_agg table.

        Only the min_date..max_date window is recomputed, except for meters with a leak still
        active when the window starts. Those are recomputed from the stored start of that leak,
        however long ago, so a long leak is stored as one event instead of being cut. A capped
        read back restarted such a leak at the cap and left the older rows stored, so every run
        stacked another overlapping copy of it.
        """
        window_start = min_date.date().isoformat()
        window_end = max_date.date().isoformat()

        # Ensure leaks table exists (no-op after first run)
        conn.cursor().execute(f"""
            create table if not exists leaks_{self.org_id} (
                org_id text,
                device_id text,
                flowtime_ts timestamp_tz,
                flowinterval_sec number(18,0),
                raw_register_value_cf float,
                raw_interval_value_cf float,
                clean_interval_value_cf float,
                is_estimated boolean,
                is_leak boolean,
                minflow_prev24h_cf float,
                minflow_lead24h_cf float,
                leak_calculated_cf float,
                leak_average_cf float,
                leak_stdev_cf float,
                leak_clean_cf float,
                event_seq number(18,0),
                event_start_ts timestamp_tz,
                event_end_ts timestamp_tz,
                event_hrs number(10,0),
                event_id text,
                final_leak_cf float,
                final_usage_cf float,
                final_est_usage_cf float
            )
        """)

        # Meters that were leaking the day before the window starts, with the stored start of
        # that leak. Their leak may still be active, so we read their readings back from that start.
        # The earliest start covers copies of a leak stacked by older runs, so they are replaced too.
        conn.cursor().execute(f"""
            create or replace temporary table leaks_{self.org_id}_ongoing
            as
            select org_id, device_id, min(event_start_ts) as event_start_ts
            from leaks_{self.org_id}
            where is_leak
            and flowtime_ts::date = dateadd(day, -1, '{window_start}'::date)
            group by org_id, device_id
        """)

        # How far back the readings query reaches: one day before the earliest of those starts,
        # or one day before the window when no meter is leaking at its start. A literal date
        # keeps Snowflake pruning the readings table.
        window_read_start = (min_date - timedelta(days=1)).date().isoformat()
        start_cursor = conn.cursor()
        start_cursor.execute(f"""
            select to_char(dateadd(day, -1, min(event_start_ts)::date), 'YYYY-MM-DD')
            from leaks_{self.org_id}_ongoing
        """)
        start_row = start_cursor.fetchone()
        stored_start = start_row[0] if start_row and start_row[0] else None
        lookback_start = min(stored_start or window_read_start, window_read_start)

        # Detect leaks into a temporary table first: which stored rows we replace depends on
        # where the recomputed leaks start.
        ami_leaks_sql = f"""
            create or replace temporary table leaks_{self.org_id}_recomputed
            as
            with data0_readings as
            (
                select r.org_id
                    ,r.device_id
                    ,r.flowtime
                    ,datediff(second, lag(r.flowtime) over(partition by r.org_id, r.device_id order by r.flowtime), r.flowtime) as flowinterval
                    ,r.interval_value
                    ,r.register_value
                    ,coalesce(r.estimated::boolean, false) as estimated
                    ,case when not coalesce(r.estimated::boolean, false) and flowinterval = 3600 and r.interval_value > 0 then r.interval_value end as interval_value_clean
                from {self.readings_table} r
                left join leaks_{self.org_id}_ongoing o on r.org_id = o.org_id and r.device_id = o.device_id
                where 1=1
                and r.org_id = '{self.org_id}'
                and r.flowtime::date >= '{lookback_start}'
                and r.flowtime::date <= '{window_end}'
                -- One extra day before the window, or before an active leak's start, so the first hour
                -- has a previous reading to compare against
                and (
                    r.flowtime::date >= dateadd(day, -1, '{window_start}'::date)
                    or r.flowtime::date >= dateadd(day, -1, o.event_start_ts::date)
                )
            )
            ,leaks_groups0 as
            (
                select
                    org_id
                    ,device_id
                    ,min(flowtime) as stime0
                    ,max(flowtime) as etime0
                    ,datediff(hour, stime0, etime0) + 1 as duration0
                from
                (
                    select
                        org_id
                        ,device_id
                        ,flowtime
                        ,date_part(epoch_second, flowtime) / 3600 - row_number() over (partition by org_id, device_id order by flowtime) as grp
                    from data0_readings
                    where interval_value_clean is not null
                )
                group by org_id, device_id, grp
            )
            ,leaks_groups1 as
            (
                select
                    a.org_id
                    ,a.device_id
                    ,a.stime0 as stime1
                    ,ifnull(b.etime0, a.etime0) as etime1
                    ,datediff(hour, stime1, etime1) + 1 as duration1
                from leaks_groups0 a
                left join leaks_groups0 b on a.org_id = b.org_id and a.device_id = b.device_id and datediff(hour, a.etime0, b.stime0) = 2
                where duration1 >= 24
            )
            ,leaks_groups2 as
            (
                with cte as
                (
                    select *
                        ,row_number() over(partition by org_id, device_id order by stime1, etime1) as rn
                    from leaks_groups1
                )
                ,rec as
                (
                    select *
                        ,rn as rn2
                    from cte
                    where rn = 1
                    union all
                    select a.*
                        ,case when b.etime1 between a.stime1 and a.etime1 then b.rn2 else a.rn end
                    from cte a
                    join rec b on a.org_id = b.org_id and a.device_id = b.device_id and a.rn = b.rn + 1
                )
                select
                    org_id
                    ,device_id
                    ,min(stime1) as stime2
                    ,max(etime1) as etime2
                    ,datediff(hour, stime2, etime2) + 1 as duration2
                from rec
                group by org_id, device_id, rn2
            )
            ,leaks as
            (
                with cte as
                (
                    select a.*
                        ,(b.device_id is not null) as is_leak
                        ,conditional_change_event(is_leak) over(partition by a.org_id, a.device_id order by flowtime) as grp
                    from data0_readings a
                    left join leaks_groups2 b on a.org_id = b.org_id and a.device_id = b.device_id and flowtime between stime2 and etime2
                    where concat_ws('-', a.org_id, a.device_id) in (select distinct concat_ws('-', org_id, device_id) from leaks_groups2)
                )
                ,cte2 as
                (
                    select *
                        ,min(flowtime) over(partition by org_id, device_id, grp) as stime
                        ,max(flowtime) over(partition by org_id, device_id, grp) as etime
                        ,datediff(hour, stime, etime) + 1 as duration
                        ,min(case when is_leak then interval_value_clean end) over (partition by org_id, device_id, grp order by flowtime rows between 23 preceding and current row) as min_leak_bck
                        ,min(case when is_leak then interval_value_clean end) over (partition by org_id, device_id, grp order by flowtime rows between current row and 23 following) as min_leak_fwd
                        ,greatest(min_leak_bck, min_leak_fwd) as leak_calc
                    from cte
                )
                select *
                    ,avg(leak_calc) over(partition by org_id, device_id, stime, etime) as leak_avg
                    ,stddev(leak_calc) over(partition by org_id, device_id, stime, etime) as leak_stdev
                    ,case when leak_calc > leak_avg + leak_stdev then leak_avg else leak_calc end as leak_clean
                    ,to_varchar(stime, 'yyyy/mm/dd@hh - ') || duration || iff(is_leak, 'h', 'h*') as event_id
                    ,case when estimated then 0 when leak_clean <= interval_value then leak_clean else 0 end as leak
                    ,case when estimated then 0 when leak_clean <= interval_value then interval_value - leak_clean else ifnull(interval_value, 0) end as usage
                    ,case when estimated then interval_value else 0 end as est_usage
                from cte2
            )
            -- Start of the leak that is still active when the window starts, per meter
            ,leaks_keep_from as
            (
                select org_id
                    ,device_id
                    ,min(stime) as keep_from
                from leaks
                where is_leak
                and stime::date < '{window_start}'
                and etime::date >= '{window_start}'
                group by org_id, device_id
            )
            select
                l.org_id
                ,l.device_id
                ,l.flowtime                as flowtime_ts
                ,l.flowinterval            as flowinterval_sec
                ,l.register_value          as raw_register_value_cf
                ,l.interval_value          as raw_interval_value_cf
                ,l.interval_value_clean    as clean_interval_value_cf
                ,l.estimated               as is_estimated
                ,l.is_leak                 as is_leak
                ,l.min_leak_bck            as minflow_prev24h_cf
                ,l.min_leak_fwd            as minflow_lead24h_cf
                ,l.leak_calc               as leak_calculated_cf
                ,l.leak_avg                as leak_average_cf
                ,l.leak_stdev              as leak_stdev_cf
                ,l.leak_clean              as leak_clean_cf
                ,l.grp                     as event_seq
                ,l.stime                   as event_start_ts
                ,l.etime                   as event_end_ts
                ,l.duration                as event_hrs
                ,l.event_id                as event_id
                ,l.leak                    as final_leak_cf
                ,l.usage                   as final_usage_cf
                ,l.est_usage               as final_est_usage_cf
            from leaks l
            left join leaks_keep_from k on l.org_id = k.org_id and l.device_id = k.device_id
            -- Keep the window, plus the earlier part of a leak that is still active when it starts
            where iff(k.keep_from is not null, l.flowtime >= k.keep_from, l.flowtime::date >= '{window_start}')
        """
        conn.cursor().execute(ami_leaks_sql)

        # Replace the stored rows in one transaction, so a failure part way through leaves
        # the stored rows in place instead of a hole the next run cannot see past.
        # The scratch tables above and the agg table below stay outside it: creating a
        # table commits an open transaction.
        conn.cursor().execute("begin")
        try:
            # Delete existing rows in the window, then insert fresh results
            conn.cursor().execute(f"""
                delete from leaks_{self.org_id}
                where flowtime_ts::date >= '{window_start}'
                and flowtime_ts::date <= '{window_end}'
            """)

            # Also delete the stored rows of leaks that we recomputed from before the window
            conn.cursor().execute(f"""
                delete from leaks_{self.org_id} t
                using (
                    select org_id, device_id, min(flowtime_ts) as keep_from
                    from leaks_{self.org_id}_recomputed
                    group by org_id, device_id
                ) k
                where t.org_id = k.org_id
                and t.device_id = k.device_id
                and t.flowtime_ts >= k.keep_from
                and t.flowtime_ts::date < '{window_start}'
            """)

            conn.cursor().execute(f"""
                insert into leaks_{self.org_id}
                select * from leaks_{self.org_id}_recomputed
            """)
            conn.cursor().execute("commit")
        except Exception:
            # An error leaves the transaction open and the table locked until it is rolled back
            try:
                conn.cursor().execute("rollback")
            except Exception:
                logger.exception(
                    f"Could not roll back the leaks rewrite for {self.org_id}"
                )
            raise

        ami_leaks_agg_sql = f"""
            create or replace table leaks_{self.org_id}_agg
            as
            select
                org_id
                , device_id
                , event_id
                , event_start_ts
                , event_end_ts
                , event_hrs
                , is_leak
                , array_agg(flowtime_ts) as flowtime_ts
                , array_agg(flowinterval_sec) as flowinterval_sec
                , array_agg(ifnull(is_estimated, 'NaN')) as is_estimated
                , array_agg(ifnull(raw_interval_value_cf, 'NaN')) as raw_interval_value_cf
                , array_agg(ifnull(clean_interval_value_cf, 'NaN')) as clean_interval_value_cf
                , array_agg(ifnull(leak_calculated_cf, 'NaN')) as leak_calculated_cf
                , avg(leak_calculated_cf) as leak_average_cf
                , stddev(leak_calculated_cf) as leak_stdev_cf
                , array_agg(ifnull(leak_clean_cf, 'NaN')) as leak_clean_cf
                , avg(final_leak_cf) as final_leak_rate_cfph
                , array_agg(ifnull(final_leak_cf, 'NaN')) as final_leak_cf
                , array_agg(ifnull(final_usage_cf, 'NaN')) as final_usage_cf
                , array_agg(ifnull(final_est_usage_cf, 'NaN')) as final_est_usage_cf
                , sum(final_leak_cf) as final_leak_sum_cf
                , sum(final_usage_cf) as final_usage_sum_cf
                , sum(final_est_usage_cf) as final_est_usage_sum_cf
                , sum(raw_interval_value_cf) as raw_interval_value_sum_cf
            from leaks_{self.org_id}
            group by org_id, device_id, event_id, event_start_ts, event_end_ts, event_hrs, is_leak
        """
        conn.cursor().execute(ami_leaks_agg_sql)

    def exec_irrigation_detection(
        self,
        run_id: str,
        min_date: datetime,
        max_date: datetime,
        rebuild_agg: bool = True,
    ):
        """
        Recompute irrigation events for the min_date..max_date window without the rest of the
        post processor, e.g. to backfill irrigation history.
        """
        with self.metrics.timed_task(
            "snowflake_storage_sink.exec_irrigation_detection",
            tags={"org_id": self.org_id},
        ):
            conn = self.sink_config.connection()
            self._exec_irrigation_detection(conn, min_date, max_date, rebuild_agg)

    def backfill_irrigation_detection(
        self,
        run_id: str,
        start_date: datetime,
        end_date: datetime,
        window_days: int = IRRIGATION_BACKFILL_WINDOW_DAYS,
    ):
        """
        Recompute irrigation history from start_date to end_date in consecutive windows, oldest
        first, so each window continues the events that were still running at the end of the
        previous one. The per event table is rebuilt once, after the last window.
        """
        window_start = start_date
        while window_start.date() <= end_date.date():
            window_end = min(window_start + timedelta(days=window_days - 1), end_date)
            logger.info(
                f"Recomputing irrigation events for {self.org_id} from {window_start.date()} to {window_end.date()}"
            )
            self.exec_irrigation_detection(
                run_id, window_start, window_end, rebuild_agg=False
            )
            window_start = window_end + timedelta(days=1)
        self._rebuild_irrigation_agg(self.sink_config.connection())

    def _exec_irrigation_detection(
        self, conn, min_date: datetime, max_date: datetime, rebuild_agg: bool = True
    ):
        """
        Group the hourly rows of wavelet.global_irrigation_detection into irrigation events,
        store them per hour in irrigation_{org_id}, then rebuild the per event
        irrigation_{org_id}_agg table.

        Only the min_date..max_date window is recomputed, except for meters whose last stored
        hour before the window is irrigating: their event may run into the window, so it is
        recomputed from its stored start, up to IRRIGATION_MAX_LOOKBACK_DAYS back, and stored as
        one event instead of being cut at the window start.
        """
        window_start = min_date.date().isoformat()
        window_end = max_date.date().isoformat()
        lookback_cap = (
            (min_date - timedelta(days=IRRIGATION_MAX_LOOKBACK_DAYS)).date().isoformat()
        )

        # Ensure irrigation detail table exists (no-op after first run)
        conn.cursor().execute(f"""
            create table if not exists irrigation_{self.org_id} (
                org_id text,
                device_id text,
                flowtime_ts timestamp_tz,
                total_reading_cf float,
                irrigation_reading_cf float,
                non_irrigation_reading_cf float,
                is_irrigation boolean,
                event_seq number(18,0),
                event_start_ts timestamp_tz,
                event_end_ts timestamp_tz,
                event_hrs number(10,0),
                event_id text
            )
        """)

        # Meters still irrigating in their last stored hour before the window starts. Their event
        # may run into the window, so we read their detection rows further back to find where it
        # really started. Most irrigation events last an hour or two, so this is the few meters
        # watering at the boundary, not every meter that watered the day before.
        conn.cursor().execute(f"""
            create or replace temporary table irrigation_{self.org_id}_ongoing
            as
            select org_id, device_id, event_start_ts
            from (
                select org_id, device_id, is_irrigation, event_start_ts
                from irrigation_{self.org_id}
                where flowtime_ts::date = dateadd(day, -1, '{window_start}'::date)
                qualify row_number() over (partition by org_id, device_id order by flowtime_ts desc) = 1
            )
            where is_irrigation
        """)

        # Yesterday's run already stored those events from their start, so read back only as far
        # as the earliest of those starts, within the cap. Nothing to read back when no meter is
        # irrigating at the boundary.
        start_cursor = conn.cursor()
        start_cursor.execute(f"""
            select to_char(min(event_start_ts)::date, 'YYYY-MM-DD')
            from irrigation_{self.org_id}_ongoing
        """)
        start_row = start_cursor.fetchone()
        stored_start = start_row[0] if start_row and start_row[0] else None
        lookback_start = (
            max(stored_start, lookback_cap) if stored_start else window_start
        )

        # Detection rows in the window: the rewrite below should keep (almost) all of them. Counted
        # first so a join that drops rows is reported; the rewrite still runs.
        count_cursor = conn.cursor()
        count_cursor.execute(f"""
            select count(*) from (
                select distinct *
                from {self.detection_table}
                where source = '{self.org_id}'
                and timestamp::date >= '{window_start}'
                and timestamp::date <= '{window_end}'
            )
        """)
        count_row = count_cursor.fetchone()
        detection_rows = count_row[0] if count_row else 0

        # Group the detection rows into events in a temporary table first: which stored rows we
        # replace depends on where the recomputed events start.
        ami_irrigation_sql = f"""
            create or replace temporary table irrigation_{self.org_id}_recomputed
            as
            with window_rows as
            (
                select distinct *
                from {self.detection_table}
                where source = '{self.org_id}'
                and timestamp::date >= '{window_start}'
                and timestamp::date <= '{window_end}'
            )
            -- The earlier rows of meters whose event may still be running when the window starts
            , earlier_rows as
            (
                select distinct d.*
                from {self.detection_table} d
                join irrigation_{self.org_id}_ongoing o
                    on d.source = o.org_id
                    and d.device_id = o.device_id
                    and d.timestamp::date >= o.event_start_ts::date
                where d.source = '{self.org_id}'
                and d.timestamp::date >= '{lookback_start}'
                and d.timestamp::date < '{window_start}'
            )
            , source_data as
            (
                select * from window_rows
                union all
                select * from earlier_rows
            )
            -- global_irrigation_detection.flowtime is the hour's real moment, time zone included
            -- (written by the detection procedure; see sql/irrigation_detection_profile.sql).
            -- timestamp is that moment's clock reading without its offset and only serves as the
            -- table's key. A row without flowtime is a detection row whose reading no longer exists.
            , with_flowtime as
            (
                select d.*
                    , d.flowtime as flowtime_ts
                from source_data d
                where d.flowtime is not null
            )
            , with_events as
            (
                select
                    source                                as org_id
                    , device_id
                    , flowtime_ts
                    , total_reading                       as total_reading_cf
                    , irrigation_reading                  as irrigation_reading_cf
                    , non_irrigation_reading              as non_irrigation_reading_cf
                    , coalesce(irrigation_reading, 0) > 0 as is_irrigation
                    , conditional_change_event(coalesce(irrigation_reading, 0) = 0)
                          over (partition by source, device_id order by flowtime_ts) as event_seq
                from with_flowtime
            )
            , with_event_bounds as
            (
                select *
                    , min(flowtime_ts) over (partition by org_id, device_id, event_seq) as event_start_ts
                    , max(flowtime_ts) over (partition by org_id, device_id, event_seq) as event_end_ts
                    , datediff(hour, event_start_ts, event_end_ts) + 1                  as event_hrs
                    , to_varchar(event_start_ts, 'yyyy/mm/dd@hh - ')
                          || event_hrs
                          || iff(max(is_irrigation::int) over (partition by org_id, device_id, event_seq) = 1, 'h', 'h*') as event_id
                from with_events
            )
            -- Start of the event that is still running when the window starts, per meter
            , irrigation_keep_from as
            (
                select org_id
                    , device_id
                    , min(event_start_ts) as keep_from
                from with_event_bounds
                where is_irrigation
                and event_start_ts::date < '{window_start}'
                and event_end_ts::date >= '{window_start}'
                group by org_id, device_id
            )
            select
                b.org_id
                , b.device_id
                , b.flowtime_ts
                , b.total_reading_cf
                , b.irrigation_reading_cf
                , b.non_irrigation_reading_cf
                , b.is_irrigation
                , b.event_seq
                , b.event_start_ts
                , b.event_end_ts
                , b.event_hrs
                , b.event_id
            from with_event_bounds b
            left join irrigation_keep_from k on b.org_id = k.org_id and b.device_id = k.device_id
            -- Keep the window, plus the earlier part of an event that is still running when it starts
            where iff(k.keep_from is not null, b.flowtime_ts >= k.keep_from, b.flowtime_ts::date >= '{window_start}')
        """
        conn.cursor().execute(ami_irrigation_sql)

        # Rows the rewrite keeps for the window itself, checked against the detection rows above
        kept_cursor = conn.cursor()
        kept_cursor.execute(f"""
            select count(*) from irrigation_{self.org_id}_recomputed
            where flowtime_ts::date >= '{window_start}'
        """)
        kept_row = kept_cursor.fetchone()
        kept_rows = kept_row[0] if kept_row else 0
        if detection_rows and kept_rows < 0.99 * detection_rows:
            logger.error(
                f"irrigation_{self.org_id}: kept {kept_rows} of {detection_rows} detection rows for "
                f"{window_start}..{window_end}; the rest have no flowtime (reading gone)"
            )

        # Replace the stored rows in one transaction, so a failure part way through leaves
        # the stored rows in place instead of a hole the next run cannot see past.
        # The scratch tables above and the agg table below stay outside it: creating a
        # table commits an open transaction.
        conn.cursor().execute("begin")
        try:
            # Delete existing rows in the window, then insert fresh results
            conn.cursor().execute(f"""
                delete from irrigation_{self.org_id}
                where flowtime_ts::date >= '{window_start}'
                and flowtime_ts::date <= '{window_end}'
            """)

            # Also delete the stored rows of events that we recomputed from before the window
            conn.cursor().execute(f"""
                delete from irrigation_{self.org_id} t
                using (
                    select org_id, device_id, min(flowtime_ts) as keep_from
                    from irrigation_{self.org_id}_recomputed
                    group by org_id, device_id
                ) k
                where t.org_id = k.org_id
                and t.device_id = k.device_id
                and t.flowtime_ts >= k.keep_from
                and t.flowtime_ts::date < '{window_start}'
            """)

            conn.cursor().execute(f"""
                insert into irrigation_{self.org_id}
                select * from irrigation_{self.org_id}_recomputed
            """)
            conn.cursor().execute("commit")
        except Exception:
            # An error leaves the transaction open and the table locked until it is rolled back
            try:
                conn.cursor().execute("rollback")
            except Exception:
                logger.exception(
                    f"Could not roll back the irrigation rewrite for {self.org_id}"
                )
            raise

        if rebuild_agg:
            self._rebuild_irrigation_agg(conn)

    def _rebuild_irrigation_agg(self, conn):
        """Rebuild the per event irrigation_{org_id}_agg table from the detail table."""
        ami_irrigation_agg_sql = f"""
            create or replace table irrigation_{self.org_id}_agg
            as
            select
                org_id
                , device_id
                , event_id
                , event_start_ts
                , event_end_ts
                , event_hrs
                , max(is_irrigation)                                                           as is_irrigation
                , array_agg(flowtime_ts) within group (order by flowtime_ts)                   as flowtime_ts
                , array_agg(total_reading_cf) within group (order by flowtime_ts)              as total_reading_cf
                , array_agg(irrigation_reading_cf) within group (order by flowtime_ts)         as irrigation_reading_cf
                , array_agg(non_irrigation_reading_cf) within group (order by flowtime_ts)     as non_irrigation_reading_cf
                , sum(total_reading_cf)                                                        as total_reading_sum_cf
                , sum(irrigation_reading_cf)                                                   as irrigation_reading_sum_cf
            from irrigation_{self.org_id}
            group by org_id, device_id, event_id, event_start_ts, event_end_ts, event_hrs
        """
        conn.cursor().execute(ami_irrigation_agg_sql)

    def recompute_irrigation_detection(
        self,
        first_day: date,
        last_day: date,
        allow_removal: bool,
        sleep=time.sleep,
    ) -> str:
        """
        Recompute this org's irrigation detection for the Pacific days first_day..last_day with
        the existing procedure, once the daily detection task is neither running nor due within
        DETECTION_TASK_MARGIN_HOURS: both write the detection table and can store an hour twice.

        The procedure returns a message starting with NOTHING CHANGED, without an error, when it
        would have to remove detection rows and allow_removal is false. That is a failure here.
        """
        cursor = self.sink_config.connection().cursor()
        for _ in range(DETECTION_TASK_MAX_POLLS):
            cursor.execute(
                f"""
                select count(*)
                from table({DAILY_DETECTION_TASK_DATABASE}.information_schema.task_history(
                    task_name => ?,
                    scheduled_time_range_start => dateadd('day', -1, current_timestamp()),
                    result_limit => 1000
                ))
                where database_name = ? and schema_name = ?
                  and (state = 'EXECUTING'
                       or (state = 'SCHEDULED'
                           and scheduled_time <= dateadd('hour', ?, current_timestamp())))
                """,
                [
                    DAILY_DETECTION_TASK,
                    DAILY_DETECTION_TASK_DATABASE,
                    DAILY_DETECTION_TASK_SCHEMA,
                    DETECTION_TASK_MARGIN_HOURS,
                ],
            )
            if cursor.fetchone()[0] == 0:
                break
            logger.info(
                f"{DAILY_DETECTION_TASK} is running or due soon, waiting to recompute {self.org_id}"
            )
            sleep(DETECTION_TASK_POLL_SECONDS)
        else:
            raise Exception(
                f"{DAILY_DETECTION_TASK} was running or due within {DETECTION_TASK_MARGIN_HOURS} hours "
                f"for {DETECTION_TASK_MAX_POLLS} checks; irrigation detection for {self.org_id} was not recomputed"
            )

        # The procedure's last day is not itself recomputed
        cursor.execute(
            "call wavelet.recompute_irrigation(?, ?, ?, ?)",
            [self.org_id, first_day, last_day + timedelta(days=1), allow_removal],
        )
        message = cursor.fetchone()[0]
        if message.startswith("NOTHING CHANGED"):
            raise Exception(message)
        logger.info(f"Recomputed irrigation detection for {self.org_id}: {message}")
        return message

    def classify_irrigation_hours(
        self,
        district_override: float,
        refresh_profiles: bool,
        target_table: str = None,
        run_at: datetime = None,
    ) -> int:
        """
        The procedure RUN_ALL_IRRIGATION for this org: add to the target table a detection row
        for every reading since midnight Pacific 30 days back that has none there. Returns the
        number of rows added.

        When the profiles cannot be renewed, the readings are still classified with the ones there
        are, and the renewal is then tried once more, letting its error out.
        """
        self._require_district_override(district_override)
        target_table = target_table or self.detection_table
        run_at = run_at or datetime.now(PACIFIC)
        first_day = run_at.astimezone(PACIFIC).date() - timedelta(
            days=IRRIGATION_DETECTION_WINDOW_DAYS
        )
        window_start = self._pacific_midnight(first_day)

        with self.metrics.timed_task(
            "snowflake_storage_sink.classify_irrigation_hours",
            tags={"org_id": self.org_id},
        ):
            cursor = self.sink_config.connection().cursor()

            # A limit Snowflake applies to each statement of this session. Unlike the task's time
            # limit, it stops the statement in Snowflake and raises an ordinary error, which the
            # fallback below handles.
            cursor.execute(
                f"alter session set statement_timeout_in_seconds = {IRRIGATION_STATEMENT_TIMEOUT_SECONDS}"
            )
            try:
                # A row without FLOWTIME cannot be matched to its reading, which would be written again
                cursor.execute(
                    f"""
                    select count(*)
                    from (
                        select g.source
                        from {target_table} g
                        where g.source = ?
                          and g.timestamp >= to_timestamp_ntz(?::date)
                        group by g.source
                        having count_if(g.flowtime is null) > 0.01 * count(*)
                    )
                    """,
                    [self.org_id, first_day.isoformat()],
                )
                if cursor.fetchone()[0] > 0:
                    raise Exception(
                        f"Nothing written: more than 1 percent of {self.org_id}'s rows in {target_table} "
                        f"since {first_day} have no FLOWTIME"
                    )

                refresh_failed = False
                if refresh_profiles:
                    try:
                        self._refresh_irrigation_profiles(cursor, window_start, run_at)
                    except Exception:
                        logger.exception(
                            f"Could not renew irrigation profiles of {self.org_id}, classifying with the ones there are"
                        )
                        refresh_failed = True

                rows = self._insert_irrigation_rows(
                    cursor,
                    target_table,
                    district_override,
                    readings_ctes=f"""
                    classified as (
                        select g.source, g.device_id, g.flowtime
                        from {target_table} g
                        where g.source = ?
                          and g.flowtime >= ?::timestamp_tz
                    ),
                    to_classify as (
                        select r.org_id, r.device_id, r.flowtime, r.interval_value
                        from {self.readings_table} r
                        left join classified c
                          on c.source = r.org_id and c.device_id = r.device_id and c.flowtime = r.flowtime
                        where r.org_id = ?
                          and r.interval_value is not null
                          and r.flowtime >= ?::timestamp_tz and r.flowtime < ?::timestamp_tz
                          and c.device_id is null
                    )""",
                    readings_params=[
                        self.org_id,
                        window_start.isoformat(),
                        self.org_id,
                        window_start.isoformat(),
                        run_at.isoformat(),
                    ],
                )
                logger.info(
                    f"Irrigation detection for {self.org_id}: {rows} rows added to {target_table}"
                )

                if refresh_failed:
                    self._refresh_irrigation_profiles(cursor, window_start, run_at)
                return rows
            finally:
                cursor.execute("alter session unset statement_timeout_in_seconds")

    def replace_irrigation_hours(
        self,
        district_override: float,
        first_day: date,
        last_day: date,
        allow_removal: bool,
        run_at: datetime = None,
    ) -> str:
        """
        The procedure RECOMPUTE_IRRIGATION for this org: replace the detection rows of the
        Pacific days first_day..last_day (both included) with the classification of their
        readings, in one transaction.

        Raises, having changed nothing, when rows without a reading would be removed and
        allow_removal is false, or when a reading of the range belongs to a meter without a
        profile.
        """
        self._require_district_override(district_override)
        run_at = run_at or datetime.now(PACIFIC)
        end_day = last_day + timedelta(days=1)
        range_start = self._pacific_midnight(first_day)
        range_end = self._pacific_midnight(end_day)
        range_bounds = [range_start.isoformat(), range_end.isoformat()]
        # A reading of the range: org, value, its instant in the range and before the run
        in_range = """r.org_id = ?
                      and r.interval_value is not null
                      and r.flowtime >= ?::timestamp_tz and r.flowtime < ?::timestamp_tz
                      and r.flowtime < ?::timestamp_tz"""
        in_range_params = [self.org_id, *range_bounds, run_at.isoformat()]
        # A detection row of the range. One without FLOWTIME is placed by its clock.
        row_in_range = """source = ?
                      and ((flowtime >= ?::timestamp_tz and flowtime < ?::timestamp_tz)
                           or (flowtime is null
                               and timestamp >= to_timestamp_ntz(?::date)
                               and timestamp < to_timestamp_ntz(?::date)))"""
        row_in_range_params = [
            self.org_id,
            *range_bounds,
            first_day.isoformat(),
            end_day.isoformat(),
        ]

        with self.metrics.timed_task(
            "snowflake_storage_sink.replace_irrigation_hours",
            tags={"org_id": self.org_id},
        ):
            cursor = self.sink_config.connection().cursor()
            self._refresh_irrigation_profiles(cursor, range_start, run_at)

            cursor.execute("BEGIN")
            try:
                cursor.execute(
                    f"""
                    select count_if(g.flowtime is null),
                           count_if(g.flowtime is not null and r.device_id is not null),
                           count_if(g.flowtime is not null and r.device_id is null)
                    from (
                        select device_id, flowtime
                        from {self.detection_table}
                        where {row_in_range}
                    ) g
                    left join (
                        select device_id, flowtime, max(interval_value) as value
                        from {self.readings_table}
                        where org_id = ? and flowtime >= ?::timestamp_tz and flowtime < ?::timestamp_tz
                        group by device_id, flowtime
                    ) r on r.device_id = g.device_id and r.flowtime = g.flowtime
                    where r.device_id is null or r.value is null
                    """,
                    [*row_in_range_params, self.org_id, *range_bounds],
                )
                # Snowflake's count_if gives null, not 0, when no row is left to count
                without_flowtime, value_lost, reading_gone = (
                    count or 0 for count in cursor.fetchone()
                )
                removed = without_flowtime + value_lost + reading_gone
                if removed > 0 and not allow_removal:
                    raise Exception(
                        f"NOTHING CHANGED for {self.org_id}: {removed} detection rows of the range would be "
                        f"removed ({without_flowtime} without FLOWTIME, {value_lost} whose reading has lost its "
                        f"value, {reading_gone} whose reading is gone); allow removal to remove them"
                    )

                cursor.execute(
                    f"""
                    delete from {self.detection_table}
                    where {row_in_range}
                    """,
                    row_in_range_params,
                )
                rows_deleted = cursor.rowcount

                rows_inserted = self._insert_irrigation_rows(
                    cursor,
                    self.detection_table,
                    district_override,
                    readings_ctes=f"""
                    to_classify as (
                        select r.org_id, r.device_id, r.flowtime, r.interval_value
                        from {self.readings_table} r
                        where {in_range}
                    )""",
                    readings_params=in_range_params,
                )

                # The insert leaves out a reading whose meter has no profile
                cursor.execute(
                    f"""
                    select count(*)
                    from {self.readings_table} r
                    left join (
                        select distinct device_id
                        from {self.profile_table}
                        where source = ?
                    ) p on p.device_id = r.device_id
                    where {in_range}
                      and p.device_id is null
                    """,
                    [self.org_id, *in_range_params],
                )
                if cursor.fetchone()[0] > 0:
                    raise Exception(
                        f"Nothing changed for {self.org_id}: the range holds readings of meters that have no profile"
                    )
                cursor.execute("COMMIT")
            except BaseException:
                # Includes a task timeout, which must not leave the table locked
                cursor.execute("ROLLBACK")
                raise

        message = (
            f"irrigation recompute complete for {self.org_id}: "
            f"{rows_deleted} rows deleted, {rows_inserted} inserted"
        )
        logger.info(message)
        return message

    def _refresh_irrigation_profiles(
        self, cursor, active_since: datetime, run_at: datetime
    ) -> int:
        """
        The procedure REFRESH_IRRIGATION_PROFILES for this org: a new profile for each meter with
        a reading since active_since that has none, has one of an earlier month, or has a thin one
        of an earlier day. Returns the number of profiles written.
        """
        profile_date = run_at.astimezone(PACIFIC).date().isoformat()
        active_since = active_since.isoformat()
        run_at = run_at.isoformat()
        cursor.execute(
            f"""
            insert into {self.profile_table}
                (source, device_id, profile_date, history_start, history_end, n_readings, n_nonzero, baseline,
                 n_winter, winter_median, n_summer, summer_median, passes_gate, computed_at)
            with active as (
                select r.org_id, r.device_id, max(r.flowtime) as last_flowtime
                from {self.readings_table} r
                where r.org_id = ?
                  and r.interval_value is not null
                  and r.flowtime >= ?::timestamp_tz
                  and r.flowtime < ?::timestamp_tz
                group by r.org_id, r.device_id
            ),
            newest as (
                select p.source, p.device_id, p.profile_date, p.n_readings,
                       min(p.profile_date) over (partition by p.source, p.device_id) as first_profile_date
                from {self.profile_table} p
                where p.source = ?
                qualify row_number() over (partition by p.source, p.device_id order by p.profile_date desc, p.computed_at desc) = 1
            ),
            due as (
                select a.org_id, a.device_id, dateadd('year', -2, a.last_flowtime) as history_start
                from active a
                left join newest n on n.source = a.org_id and n.device_id = a.device_id
                where n.device_id is null
                   or n.profile_date < date_trunc('month', ?::date)
                   or (n.profile_date < ?::date
                       and n.n_readings < 360
                       and n.first_profile_date > dateadd('day', -15, ?::date))
            ),
            history as (
                select r.org_id, r.device_id, d.history_start,
                       greatest(r.interval_value, 0) as reading,
                       month(convert_timezone('America/Los_Angeles', r.flowtime)) as month_num
                from {self.readings_table} r
                join due d on d.org_id = r.org_id and d.device_id = r.device_id
                where r.org_id = ?
                  and r.interval_value is not null
                  and r.flowtime >= dateadd('year', -2, ?::timestamp_tz)
                  and r.flowtime >= d.history_start
                  and r.flowtime < ?::timestamp_tz
            ),
            figures as (
                select org_id, device_id, min(history_start) as history_start,
                       count(*) as n_readings,
                       count_if(reading > 0) as n_nonzero,
                       percentile_cont(0.1) within group (order by iff(reading > 0, reading, null)) as p10_nonzero,
                       median(iff(reading > 0, reading, null)) as median_nonzero,
                       count_if(month_num in (1, 2)) as n_winter,
                       coalesce(median(iff(month_num in (1, 2), reading, null)), 0)::float as winter_median,
                       count_if(month_num in (7, 8)) as n_summer,
                       coalesce(median(iff(month_num in (7, 8), reading, null)), 0)::float as summer_median
                from history
                group by org_id, device_id
            )
            select org_id, device_id, ?::date, history_start, ?::timestamp_tz, n_readings, n_nonzero,
                   (case when n_nonzero > 10 then p10_nonzero when n_nonzero > 0 then median_nonzero else 0 end)::float,
                   n_winter, winter_median, n_summer, summer_median,
                   iff(winter_median < 0.1::float,
                       summer_median / 0.1::float,
                       (summer_median - winter_median) / nullif(winter_median, 0)) >= 0.30::float,
                   current_timestamp()::timestamp_tz
            from figures
            """,
            [
                self.org_id,
                active_since,
                run_at,
                self.org_id,
                profile_date,
                profile_date,
                profile_date,
                self.org_id,
                active_since,
                run_at,
                profile_date,
                run_at,
            ],
        )
        profiles_written = cursor.rowcount
        logger.info(
            f"Irrigation profiles for {self.org_id}: {profiles_written} written"
        )
        return profiles_written

    def _insert_irrigation_rows(
        self,
        cursor,
        target_table: str,
        district_override: float,
        readings_ctes: str,
        readings_params: list,
    ) -> int:
        """
        Judge the readings of the to_classify expression against their meters' current profiles
        and add their rows to target_table. The daily run and the recompute both write through
        here, so they cannot disagree. A reading of a meter without a profile gets no row.
        """
        cursor.execute(
            f"""
            insert into {target_table}
                (source, device_id, timestamp, flowtime, total_reading, non_irrigation_reading, irrigation_reading, profile_date)
            with overrides as (
                select ?::varchar as org, ?::float as override
            ),
            {readings_ctes},
            current_profile as (
                select source, device_id, profile_date, baseline, passes_gate
                from {self.profile_table}
                where source = ?
                qualify row_number() over (partition by source, device_id order by profile_date desc, computed_at desc) = 1
            ),
            judged as (
                select u.org_id, u.device_id, u.flowtime,
                       greatest(u.interval_value, 0) as reading,
                       p.profile_date,
                       {IRRIGATION_AMOUNT_SQL} as irrigation
                from to_classify u
                join current_profile p on p.source = u.org_id and p.device_id = u.device_id
                join overrides o on o.org = u.org_id
            )
            select org_id, device_id, flowtime::timestamp_ntz, flowtime,
                   round(reading, 4), round(reading - irrigation, 4), round(irrigation, 4),
                   profile_date
            from judged
            """,
            [self.org_id, district_override, *readings_params, self.org_id],
        )
        return cursor.rowcount

    def _require_district_override(self, district_override: float):
        # The rule would read a missing or zero override as 16
        if not district_override:
            raise ValueError(
                f"Irrigation detection for {self.org_id} needs a district override"
            )

    def _pacific_midnight(self, day: date) -> datetime:
        return PACIFIC.localize(datetime.combine(day, clock_time()))

    def irrigation_reading_profile(self) -> dict:
        """
        What this org's readings look like, to judge whether irrigation can be detected on them
        and to choose its district override. Reads only.
        """
        cursor = self.sink_config.connection().cursor()
        cursor.execute(
            f"""
            select count(*), count(distinct device_id),
                   to_char(min(flowtime), 'YYYY-MM-DD HH24:MI TZH:TZM'),
                   to_char(max(flowtime), 'YYYY-MM-DD HH24:MI TZH:TZM')
            from {self.readings_table}
            where org_id = ?
            """,
            [self.org_id],
        )
        rows, devices, first_reading, last_reading = cursor.fetchone()
        cursor.execute(
            f"""
            select count(*), datediff('day', min(day), max(day)) + 1, median(devices)
            from (
                select convert_timezone('America/Los_Angeles', flowtime)::date as day,
                       count(distinct device_id) as devices
                from {self.readings_table}
                where org_id = ?
                group by 1
            )
            """,
            [self.org_id],
        )
        days_with_readings, days_spanned, median_devices_per_day = cursor.fetchone()
        cursor.execute(
            f"""
            select minutes, count(*) / sum(count(*)) over ()
            from (
                select datediff(
                           'minute', lag(flowtime) over (partition by device_id order by flowtime), flowtime
                       ) as minutes
                from {self.readings_table}
                where org_id = ?
            )
            where minutes is not null
            group by minutes
            order by 2 desc
            limit 3
            """,
            [self.org_id],
        )
        intervals = [(minutes, float(share)) for minutes, share in cursor.fetchall()]
        cursor.execute(
            f"""
            select to_char(flowtime, 'TZH:TZM') as utc_offset, count(*)
            from {self.readings_table}
            where org_id = ?
            group by 1
            order by 2 desc
            """,
            [self.org_id],
        )
        offsets = [(offset, count) for offset, count in cursor.fetchall()]
        return {
            "rows": rows,
            "devices": devices,
            "first_reading": first_reading,
            "last_reading": last_reading,
            "days_with_readings": days_with_readings,
            "days_spanned": days_spanned,
            "median_devices_per_day": median_devices_per_day,
            "intervals": intervals,
            "offsets": offsets,
        }

    def interval_value_percentiles(self, org_ids: List[str]) -> dict:
        """
        org_id -> (P10, P50, P90, P99) of its interval values above 0, for the given orgs that
        have any. Reads only.
        """
        cursor = self.sink_config.connection().cursor()
        cursor.execute(
            f"""
            select org_id,
                   percentile_cont(0.1) within group (order by interval_value),
                   percentile_cont(0.5) within group (order by interval_value),
                   percentile_cont(0.9) within group (order by interval_value),
                   percentile_cont(0.99) within group (order by interval_value)
            from {self.readings_table}
            where org_id in ({", ".join("?" for _ in org_ids)})
              and interval_value > 0
            group by org_id
            """,
            list(org_ids),
        )
        return {row[0]: tuple(row[1:]) for row in cursor.fetchall()}

    def is_detected_by_snowflake_task(self) -> bool:
        """
        Whether the Snowflake task's district list names this org. Reads only.
        """
        cursor = self.sink_config.connection().cursor()
        cursor.execute(
            f"select count(*) from table({TASK_DISTRICTS_FUNCTION}()) where org = ?",
            [self.org_id],
        )
        return cursor.fetchone()[0] > 0

    def first_reading_day(self) -> date:
        """
        Pacific day of this org's first reading with a value, or None without any. Reads only.
        """
        cursor = self.sink_config.connection().cursor()
        cursor.execute(
            f"""
            select to_char(convert_timezone('America/Los_Angeles', min(flowtime))::date, 'YYYY-MM-DD')
            from {self.readings_table}
            where org_id = ? and interval_value is not null
            """,
            [self.org_id],
        )
        day = cursor.fetchone()[0]
        return date.fromisoformat(day) if day else None

    def count_readings(self, first_day: date, last_day: date) -> int:
        """
        This org's readings with a value on the Pacific days first_day..last_day. Reads only.
        """
        cursor = self.sink_config.connection().cursor()
        cursor.execute(
            f"""
            select count(*)
            from {self.readings_table}
            where org_id = ? and interval_value is not null
              and flowtime >= ?::timestamp_tz and flowtime < ?::timestamp_tz
            """,
            [
                self.org_id,
                self._pacific_midnight(first_day).isoformat(),
                self._pacific_midnight(last_day + timedelta(days=1)).isoformat(),
            ],
        )
        return cursor.fetchone()[0]

    def irrigation_shares(self, org_ids: List[str]) -> dict:
        """
        org_id -> (hours, irrigating hours, hours at the 100 cap) of all its detection rows, for
        the given orgs that have any. Reads only.
        """
        cursor = self.sink_config.connection().cursor()
        cursor.execute(
            f"""
            select source, count(*),
                   count_if(irrigation_reading > 0),
                   count_if(irrigation_reading >= 100)
            from {self.detection_table}
            where source in ({", ".join("?" for _ in org_ids)})
            group by source
            """,
            list(org_ids),
        )
        return {row[0]: tuple(row[1:]) for row in cursor.fetchall()}

    def request_event_resync(
        self,
        environments: List[str],
        event_types: List[str],
        first_day: date,
        last_day: date,
        allow_mass_delete: bool,
        reason: str,
        requested_by: str,
    ):
        """
        Ask the given Wavelet environments to resync this org's events for first_day..last_day
        (both included): one row per environment and event type. A retried run does not add the
        rows it already added.
        """
        cursor = self.sink_config.connection().cursor()
        cursor.execute(f"""
            create table if not exists {EVENT_RESYNC_REQUESTS_TABLE} (
                id integer autoincrement,
                environment varchar not null,
                org_id varchar not null,
                event_type varchar not null,
                start_date date not null,
                end_date date not null,
                allow_mass_delete boolean not null default false,
                reason varchar,
                requested_by varchar,
                requested_at timestamp_tz not null default current_timestamp(),
                cancelled_at timestamp_tz
            )
        """)
        for environment in environments:
            for event_type in event_types:
                cursor.execute(
                    f"""
                    insert into {EVENT_RESYNC_REQUESTS_TABLE}
                        (environment, org_id, event_type, start_date, end_date, allow_mass_delete, reason, requested_by)
                    select ?, ?, ?, ?, ?, ?, ?, ?
                    from (select 1)
                    where not exists (
                        select 1 from {EVENT_RESYNC_REQUESTS_TABLE}
                        where requested_by = ? and environment = ? and org_id = ? and event_type = ?
                    )
                    """,
                    [
                        environment,
                        self.org_id,
                        event_type,
                        first_day,
                        last_day,
                        allow_mass_delete,
                        reason,
                        requested_by,
                        requested_by,
                        environment,
                        self.org_id,
                        event_type,
                    ],
                )
        logger.info(
            f"Requested a {'/'.join(event_types)} resync of {self.org_id} from {first_day} to {last_day} "
            f"in {', '.join(environments)}"
        )

    def _meter_tuple(self, meter: GeneralMeter, row_active_from: datetime):
        result = [
            meter.org_id,
            meter.device_id,
            meter.account_id,
            meter.location_id,
            meter.meter_id,
            meter.endpoint_id,
            meter.meter_install_date,
            meter.meter_size,
            meter.meter_manufacturer,
            meter.multiplier,
            meter.location_address,
            meter.location_city,
            meter.location_state,
            meter.location_zip,
            row_active_from,
        ]
        return tuple(result)

    def _upsert_reads(self, reads: List[GeneralMeterRead], conn, table_name="readings"):
        oldest_flowtime = self._verify_no_duplicate_reads_and_return_oldest_flowtime(
            reads
        )

        temp_table_name = f"temp_{table_name}"
        create_temp_table_sql = (
            f"CREATE OR REPLACE TEMPORARY TABLE {temp_table_name} LIKE {table_name};"
        )
        conn.cursor().execute(create_temp_table_sql)

        insert_to_temp_table_sql = f"""
            INSERT INTO {temp_table_name} (
                org_id, device_id, account_id, location_id, flowtime, 
                register_value, register_unit, interval_value, interval_unit,
                battery, install_date, connection, estimated
            ) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        rows = [self._meter_read_tuple(m) for m in reads]
        conn.cursor().executemany(insert_to_temp_table_sql, rows)

        merge_sql = f"""
            MERGE INTO {table_name} AS target
            USING (
                -- Use GROUP BY to ensure there are no duplicate rows before merge
                SELECT org_id, device_id, flowtime, 
                    max(account_id) as account_id, max(location_id) as location_id, 
                    max(register_value) as register_value, max(register_unit) as register_unit,
                    max(interval_value) as interval_value, max(interval_unit) as interval_unit,
                    max(battery) as battery, max(install_date) as install_date,
                    max(connection) as connection, max(estimated) as estimated
                FROM {temp_table_name}
                GROUP BY org_id, device_id, flowtime
            ) AS source
            ON source.org_id = target.org_id 
                AND source.device_id = target.device_id
                AND source.flowtime = target.flowtime
            WHEN MATCHED THEN
                UPDATE SET
                    target.account_id = source.account_id,
                    target.location_id = source.location_id,
                    target.register_value = source.register_value,
                    target.register_unit = source.register_unit,
                    target.interval_value = source.interval_value,
                    target.interval_unit = source.interval_unit,
                    target.battery = source.battery,
                    target.install_date = source.install_date,
                    target.connection = source.connection,
                    target.estimated = source.estimated
            WHEN NOT MATCHED THEN
                INSERT (org_id, device_id, account_id, location_id, flowtime, 
                        register_value, register_unit, interval_value, interval_unit, battery, install_date, connection, estimated) 
                    VALUES (source.org_id, source.device_id, source.account_id, source.location_id, source.flowtime, 
                            source.register_value, source.register_unit, source.interval_value, source.interval_unit,
                            source.battery, source.install_date, source.connection, source.estimated)
        """
        conn.cursor().execute(merge_sql)
        if oldest_flowtime is not None:
            self.metrics.gauge(
                "snowflake_storage_sink.oldest_flowtime_stored",
                seconds_since(oldest_flowtime),
                unit="Seconds",
                tags={"org_id": self.org_id},
            )

    def _meter_read_tuple(self, read: GeneralMeterRead):
        result = [
            read.org_id,
            read.device_id,
            read.account_id,
            read.location_id,
            read.flowtime,
            read.register_value,
            read.register_unit,
            read.interval_value,
            read.interval_unit,
            read.battery,
            read.install_date,
            read.connection,
            read.estimated,
        ]
        return tuple(result)

    def _verify_no_duplicate_meters(self, meters: List[GeneralMeter]):
        seen = set()
        for meter in meters:
            key = (meter.org_id, meter.device_id)
            if key in seen:
                raise ValueError(
                    f"Encountered duplicate meter in data for Snowflake: {key}"
                )
            seen.add(key)

    def _verify_no_duplicate_reads_and_return_oldest_flowtime(
        self, reads: List[GeneralMeterRead]
    ):
        seen = set()
        oldest_flowtime = None
        for read in reads:
            key = (read.org_id, read.device_id, read.flowtime)
            if key in seen:
                raise ValueError(
                    f"Encountered duplicate read in data for Snowflake: {key}"
                )
            seen.add(key)
            if oldest_flowtime is None or read.flowtime > oldest_flowtime:
                oldest_flowtime = read.flowtime
        return oldest_flowtime

    def calculate_end_of_backfill_range(
        self, org_id: str, min_date: datetime, max_date: datetime
    ) -> datetime:
        """
        Find the end day of the range we should backfill. Try to automatically calculate
        the oldest day in the range that we've already backfilled.

        org_id: organization's ID
        min_date: earliest possible date that we might backfill
        max_date: oldest possible date that we might backfill
        """
        conn = self.sink_config.connection()

        # Temporary hack for Thousand Oaks backfill, remove after finished
        if org_id == "cadc_thousand_oaks":
            earliest = (
                conn.cursor()
                .execute(
                    "select earliest from backfills where org_id = 'cadc_thousand_oaks'"
                )
                .fetchall()[0][0]
            )
            logger.info(f"Earliest end date of backfill for {org_id} is {earliest}")
            from datetime import timedelta

            next_end = earliest - timedelta(days=1)
            conn.cursor().execute(
                f"update backfills set earliest = '{next_end}' where org_id = 'cadc_thousand_oaks'"
            ).fetchall()[0][0]
            logger.info(f"Set earliest to {next_end.isoformat()}")
            return earliest

        # Use MIN(flowtime) as the leading edge of already-backfilled data.
        # Each successful chunk pushes MIN earlier, so the next chunk
        # advances naturally. Replaces an earlier percentile-threshold
        # heuristic that got stuck on orgs whose leading edge had
        # below-threshold per-day read volume (legitimate ramp-up at the
        # start of vendor data).
        cursor = conn.cursor()
        cursor.execute(
            """
            SELECT MIN(flowtime) FROM readings
            WHERE org_id = ? AND flowtime > ? AND flowtime < ?
            """,
            (org_id, min_date, max_date),
        )
        row = cursor.fetchone()
        if row is None or row[0] is None:
            return max_date
        return row[0]


class SnowflakeMetersUniqueByDeviceIdCheck(BaseAMIDataQualityCheck):
    """
    Assert that meters are unique by org_id and device_id when their row_active_until is null.
    """

    def __init__(
        self,
        connection,
        meter_table_name: str = "meters",
    ):
        self.connection = connection
        self.meter_table_name = meter_table_name

    def name(self) -> str:
        return "snowflake-meters-unique-by-device-id"

    def notify_on_failure(self) -> bool:
        return True

    def check(self) -> bool:
        """
        Run the check.

        :return: True if check passes, else False.
        """
        sql = f"""
            SELECT distinct(deduped.device_id)
            FROM (
                SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY org_id, device_id
                    ORDER BY row_active_from
                ) AS row_num
                FROM {self.meter_table_name}
                WHERE row_active_until is null
            ) as deduped
            WHERE row_num > 1
            """
        logger.info("Running meter uniqueness check")
        result = self.connection.cursor().execute(sql).fetchall()
        row_count = len(result)
        logger.info(f"Found {row_count} non-unique meters. First 10: {result[:10]}")
        return row_count == 0


class SnowflakeReadingsUniqueByDeviceIdAndFlowtimeCheck(BaseAMIDataQualityCheck):
    """
    Assert that readings are unique by org_id, device_id, and flowtime.
    """

    def __init__(
        self,
        connection,
        readings_table_name: str = "readings",
    ):
        super().__init__(connection)
        self.readings_table_name = readings_table_name

    def name(self) -> str:
        return "snowflake-readings-unique-by-device-id-and-flowtime"

    def notify_on_failure(self) -> bool:
        return True

    def check(self) -> bool:
        sql = f"""
            SELECT org_id, device_id, flowtime
            FROM (
                SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY org_id, device_id, flowtime
                    ORDER BY interval_value, register_value
                ) AS row_num
                FROM {self.readings_table_name}
            ) as deduped
            WHERE row_num > 1
            """
        logger.info("Running readings uniqueness check")
        result = self.connection.cursor().execute(sql).fetchall()
        row_count = len(result)
        logger.info(f"Found non-unique readings. First 10: {result[:10]}")
        return row_count == 0


class SnowflakeReadingsHaveNoDataGapsCheck(BaseAMIDataQualityCheck):
    """
    For each org, report days of readings data that fall below the org's normal amount of daily readings.
    """

    def __init__(
        self,
        connection,
        readings_table_name: str = "readings",
    ):
        super().__init__(connection)
        self.readings_table_name = readings_table_name

    def name(self) -> str:
        return "snowflake-readings-have-no-data-gaps"

    def notify_on_failure(self) -> bool:
        """
        Gaps are occasionally caused by the source, which we can't control, so we just log the gaps
        and we don't notify.
        """
        return False

    def check(self) -> bool:
        threshold_percentile = 0.99
        percent_of_threshold_before_reporting_gap = 0.7
        month_window_size = 2

        # Generate every day between org's min and max flowtime and report row counts that are below threshold
        # Threshold is calculated by finding Nth percentile of row counts for preceeding and following X months
        sql = f"""
            WITH daily_counts AS (
                SELECT
                    org_id,
                    TO_DATE (flowtime) AS day,
                    COUNT(*) AS row_count
                FROM
                    {self.readings_table_name}
                GROUP BY
                    org_id,
                    day
            ),
            org_ranges AS (
                SELECT
                    org_id,
                    MIN(TO_DATE (flowtime)) AS min_day,
                    MAX(TO_DATE (flowtime)) - INTERVAL '2 DAY' AS max_day
                FROM
                    {self.readings_table_name}
                GROUP BY
                    org_id
            ),
            calendar as (
                select r.org_id, r.min_day, r.max_day, c.generated_date
                from org_ranges r
                cross join (
                        select -1 + row_number() over(order by 0) as i, start_date + i as generated_date 
                            from (select MIN(TO_DATE (flowtime)) AS start_date, MAX(TO_DATE (flowtime)) AS end_date from {self.readings_table_name})
                            join table(generator(rowcount => 10000 )) x
                            qualify i < 1 + end_date - start_date
                    ) c
                    where c.generated_date between r.min_day and r.max_day
                    order by org_id, generated_date 
            ),
            filled AS (
                SELECT
                    c.org_id,
                    c.generated_date as day,
                    COALESCE(d.row_count, 0) AS row_count
                FROM
                    calendar AS c
                    LEFT JOIN daily_counts AS d ON c.org_id = d.org_id
                    AND c.generated_date = d.day
            ),
            baselines AS (
                SELECT
                    f1.org_id,
                    f1.day,
                    PERCENTILE_CONT({threshold_percentile}) WITHIN GROUP (
                    ORDER BY
                        f2.row_count
                    ) AS local_threshold
                FROM
                    filled AS f1
                    JOIN filled AS f2 ON f1.org_id = f2.org_id
                    AND f2.day BETWEEN DATEADD (MONTH, -{month_window_size}, f1.day)
                    AND DATEADD (MONTH, {month_window_size}, f1.day)
                    AND f2.day <> f1.day
                GROUP BY
                    f1.org_id,
                    f1.day
            )
            SELECT
                f.org_id,
                f.day,
                f.row_count,
                b.local_threshold,
                CAST(f.row_count AS FLOAT) / NULLIF(b.local_threshold, 0) AS pct_of_local
            FROM filled AS f
            JOIN baselines AS b ON f.org_id = b.org_id
                AND f.day = b.day
            WHERE
                f.row_count = 0
                OR f.row_count < b.local_threshold * {percent_of_threshold_before_reporting_gap}
            ORDER BY f.org_id, f.day
            ;
            """
        logger.info(
            f"Running readings gap check on table {self.readings_table_name}. Will report counts below {percent_of_threshold_before_reporting_gap} * {threshold_percentile}th percentile of surrounding {month_window_size * 2} months"
        )
        result = self.connection.cursor().execute(sql).fetchall()
        count = 0
        for row in result:
            # Example row: ('my_org', datetime.date(2025, 8, 25), 100448, Decimal('299104.800'), 0.335828779745427)
            count += 1
            org_id = row[0]
            date = row[1]
            number_of_rows = row[2]
            local_threshold = row[3]
            logger.info(
                f"Org {org_id} has {number_of_rows} rows on {date}. Reporting threshold is {float(local_threshold) * float(percent_of_threshold_before_reporting_gap)}."
            )
        return count == 0


class SnowflakeIrrigationDetectionCoverageCheck(BaseAMIDataQualityCheck):
    """
    Assert that every recent reading of the orgs with an irrigation_district_override has a
    detection row. To be enabled only once detection is live (see docs/pipeline.md).
    """

    def __init__(
        self,
        connection,
        readings_table_name: str = "readings",
        detection_table_name: str = DETECTION_TABLE,
        sources_table_name: str = "configuration_sources",
        today: date = None,
    ):
        super().__init__(connection)
        self.readings_table_name = readings_table_name
        self.detection_table_name = detection_table_name
        self.sources_table_name = sources_table_name
        # Pacific date; the day the check runs when not given
        self.today = today

    def name(self) -> str:
        return "snowflake-irrigation-detection-coverage"

    def notify_on_failure(self) -> bool:
        return True

    def check(self) -> bool:
        cursor = self.connection.cursor()
        cursor.execute(f"""
            select org_id
            from {self.sources_table_name}
            where config:irrigation_district_override::float is not null
            order by org_id
            """)
        orgs = [row[0] for row in cursor.fetchall()]
        if not orgs:
            logger.info(
                "No org has an irrigation_district_override, no irrigation detection to check"
            )
            return True

        today = self.today or datetime.now(PACIFIC).date()
        recent_start = today - timedelta(days=COVERAGE_CHECK_DAYS)
        start, end = (
            PACIFIC.localize(datetime.combine(day, clock_time())).isoformat()
            for day in (today - timedelta(days=COVERAGE_BACKFILL_LOOKBACK_DAYS), today)
        )
        placeholders = ", ".join("?" for _ in orgs)
        cursor.execute(
            f"""
            select r.org_id,
                   convert_timezone('America/Los_Angeles', r.flowtime)::date as day,
                   count(*)
            from {self.readings_table_name} r
            left join (
                select source, device_id, flowtime
                from {self.detection_table_name}
                where source in ({placeholders})
                  and flowtime >= ?::timestamp_tz and flowtime < ?::timestamp_tz
            ) d on d.source = r.org_id and d.device_id = r.device_id and d.flowtime = r.flowtime
            where r.org_id in ({placeholders})
              and r.interval_value is not null
              and r.flowtime >= ?::timestamp_tz and r.flowtime < ?::timestamp_tz
              and d.device_id is null
            group by 1, 2
            order by 2 desc, 1
            """,
            [*orgs, start, end, *orgs, start, end],
        )
        gaps = cursor.fetchall()
        recent = [gap for gap in gaps if gap[1] >= recent_start]
        older = [gap for gap in gaps if gap[1] < recent_start]
        self._log_gaps(recent, f"since {recent_start} without a detection row")
        # The daily detection does not go back this far, so these do not fail the check
        self._log_gaps(
            older,
            f"before {recent_start} without a detection row; they need a backfill: the event-resync "
            "DAG with recompute_detection from the first of these days",
        )
        return not recent

    def _log_gaps(self, gaps: list, description: str):
        """gaps: (org_id, day, count) rows, newest day first."""
        if not gaps:
            return
        total = sum(count for _, _, count in gaps)
        logger.info(
            f"{total} readings on {len(gaps)} org days {description}. Newest first:"
        )
        for org_id, day, count in gaps[:COVERAGE_MAX_LOGGED]:
            logger.info(f"  {org_id} {day}: {count}")
        if len(gaps) > COVERAGE_MAX_LOGGED:
            logger.info(f"  and {len(gaps) - COVERAGE_MAX_LOGGED} more org days")
