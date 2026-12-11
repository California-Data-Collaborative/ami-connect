from datetime import datetime
import logging

from airflow.decorators import dag, task
from airflow.notifications.basenotifier import BaseNotifier

from amiadapters.configuration.models import ConfiguredStorageSinkType
from amiadapters.demo_data import DemoAgency, DemoDataExtender
from amiadapters.metrics.base import NOOP_METRICS
from amiadapters.storage.snowflake import SnowflakeStorageSink

logger = logging.getLogger(__name__)

# The demo agency shown in Wavelet. Its one real year of readings is 2025.
WATER_TOWN = DemoAgency(
    org_id="WATERTOWNWATERDISTRICT",
    base_year=2025,
    timezone="America/Los_Angeles",
)

# 09:00 UTC is 01:00 or 02:00 Pacific: the day before is over, and the run is done long before the irrigation
# detection task (06:00 Pacific) and the meter read DAGs (from 12:00 UTC) start.
DEMO_DATA_SCHEDULE = "0 9 * * *"


def demo_data_dag_factory(
    agency: DemoAgency,
    sinks: list,
    schedule: str,
    on_failure_sns_notifier: BaseNotifier,
):
    """
    Daily DAG that keeps a demo agency's readings, irrigation detection, events and meter scores current
    (amiadapters/demo_data.py). It is not a configured source: a source would take a slot in the meter read
    DAGs' staggered schedule and send a copy that Snowflake does in one statement through extract and transform.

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

    def extender() -> DemoDataExtender:
        sink = SnowflakeStorageSink(
            agency.org_id, agency.tz, sink_config, None, NOOP_METRICS
        )
        return DemoDataExtender(agency, sink)

    @dag(
        dag_id=f"{agency.org_id}-demo-data-dag",
        schedule=schedule,
        catchup=False,
        max_active_runs=1,
        start_date=datetime(2024, 1, 1),
        tags=["ami"],
        default_args={
            "on_failure_callback": on_failure_sns_notifier,
        },
    )
    def demo_data_dag():

        @task()
        def copy_readings():
            return extender().copy_readings()

        @task()
        def detect_irrigation(first_new_day):
            extender().detect_irrigation(first_new_day)

        @task()
        def post_process(first_new_day, **context):
            extender().post_process(context["dag_run"].run_id, first_new_day)

        first_new_day = copy_readings()
        detect_irrigation(first_new_day) >> post_process(first_new_day)

    return demo_data_dag()
