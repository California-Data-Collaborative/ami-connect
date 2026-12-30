from datetime import datetime, timedelta
import logging

from airflow.decorators import dag, task
from airflow.notifications.basenotifier import BaseNotifier
import pytz

from amiadapters.configuration.models import (
    ConfiguredStorageSinkType,
    IrrigationDetectionMode,
)
from amiadapters.demo_data import PACIFIC, DemoAgency, DemoDataExtender
from amiadapters.metrics.base import NOOP_METRICS
from amiadapters.storage.snowflake import SnowflakeStorageSink
from amicontrol.dags.meter_read_dags import (
    IRRIGATION_DETECTION_POOL,
    IRRIGATION_DETECTION_TIMEOUT,
)

logger = logging.getLogger(__name__)

# The demo agency shown in Wavelet. Its one real year of readings is 2025.
WATER_TOWN = DemoAgency(
    org_id="WATERTOWNWATERDISTRICT",
    base_year=2025,
    irrigation_district_override=12.0,
)

# 09:00 UTC is 01:00 or 02:00 Pacific: the day before is over, and the run is done long before the irrigation
# detection task (06:00 Pacific) and the meter read DAGs (from 12:00 UTC) start.
DEMO_DATA_SCHEDULE = "0 9 * * *"

# The production tables and procedure beside the sink's readings and detection tables
METERS_TABLE = "ami_connect.meters"
RECOMPUTE_PROCEDURE = "wavelet.recompute_irrigation"


def demo_data_dag_factory(
    agency: DemoAgency,
    sinks: list,
    should_run_post_processor: bool,
    schedule: str,
    on_failure_sns_notifier: BaseNotifier,
    irrigation_detection_mode: IrrigationDetectionMode = IrrigationDetectionMode.SNOWFLAKE_TASK,
):
    """
    Daily DAG that keeps a demo agency's readings, irrigation detection, events and meter scores current
    (amiadapters/demo_data.py). It is not a configured source: a source would take a slot in the meter read
    DAGs' staggered schedule and send a copy that Snowflake does in one statement through extract and transform.

    The post processor runs only when post processors are on for the pipeline, as in the meter read DAGs.

    Built only when there is exactly one Snowflake sink; it logs an error and builds nothing otherwise, so a
    configuration problem never stops the other DAGs from loading.
    """
    snowflake_sinks = [
        s for s in sinks if s.type == ConfiguredStorageSinkType.SNOWFLAKE.value
    ]
    if len(snowflake_sinks) != 1:
        logger.error(
            f"No demo data DAG for {agency.org_id}: expected one Snowflake sink, found {len(snowflake_sinks)}"
        )
        return None
    sink_config = snowflake_sinks[0]
    live = irrigation_detection_mode == IrrigationDetectionMode.LIVE

    def extender() -> DemoDataExtender:
        sink = SnowflakeStorageSink(
            agency.org_id, pytz.timezone(PACIFIC), sink_config, None, NOOP_METRICS
        )
        return DemoDataExtender(
            agency, sink, METERS_TABLE, RECOMPUTE_PROCEDURE, detects_from_sink=live
        )

    @dag(
        dag_id=f"{agency.org_id}-demo-data-dag",
        schedule=schedule,
        catchup=False,
        max_active_runs=1,
        start_date=datetime(2024, 1, 1),
        tags=["ami"],
        default_args={
            "on_failure_callback": on_failure_sns_notifier,
            # Each step works from the tables and is safe to repeat, so a passing Snowflake or network failure is
            # retried instead of costing the demo a day
            "retries": 3,
            "retry_delay": timedelta(minutes=5),
        },
    )
    def demo_data_dag():

        @task()
        def copy_readings():
            extender().copy_readings()

        @task()
        def detect_irrigation():
            extender().detect_irrigation()

        @task()
        def post_process(**context):
            if not should_run_post_processor:
                logger.info("Skipping sink post processor as configured")
                return
            extender().post_process(context["dag_run"].run_id)

        # The pool is named only when live: see IRRIGATION_DETECTION_POOL
        detect = (
            detect_irrigation.override(
                pool=IRRIGATION_DETECTION_POOL,
                execution_timeout=IRRIGATION_DETECTION_TIMEOUT,
            )
            if live
            else detect_irrigation
        )
        copy_readings() >> detect() >> post_process()

    return demo_data_dag()
