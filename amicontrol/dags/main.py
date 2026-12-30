"""
Configure all DAGs in this file so that we can reuse results of
SQL queries to get configuration.
"""

from datetime import datetime
import logging

from amiadapters.config import AMIAdapterConfiguration
from amiadapters.configuration.env import set_global_aws_region
from amicontrol.dags.administration_dags import log_cleanup_dag_factory
from amicontrol.dags.data_quality_check_dags import data_quality_check_dag_factory
from amicontrol.dags.demo_data_dags import (
    DEMO_DATA_SCHEDULE,
    WATER_TOWN,
    demo_data_dag_factory,
)
from amicontrol.dags.event_resync_dags import event_resync_dag_factory
from amicontrol.dags.meter_read_dags import (
    ami_control_dag_factory,
    irrigation_detection_extract_name,
    manual_run_params,
    staggered_schedule,
)

logger = logging.getLogger(__name__)


# Load configuration. By default, Airflow calls this twice for DAG refreshes
# every min_file_process_interval = 30 seconds: Once for the scheduler, once for the webserver.
# We configure all DAGs in this file to limit the number of config loads every DAG refresh.
set_global_aws_region("us-west-2")
config = AMIAdapterConfiguration.from_database()

#######################################################
# AMI Meter Read ETL DAGs
#######################################################
utility_adapters = config.adapters()
backfills = config.backfills()
on_failure_sns_notifier = config.on_failure_sns_notifier()

# Create DAGs for each configured utility. Sorted by org_id so each org's
# staggered schedule slot is deterministic across DAG refreshes.
for org_index, adapter in enumerate(sorted(utility_adapters, key=lambda a: a.org_id)):
    # Manual runs, at most max_extract_days per run (checked by Airflow at trigger time)
    if adapter.max_extract_days:
        ami_control_dag_factory(
            f"{adapter.org_id}-ami-meter-read-dag-manual",
            None,
            manual_run_params(adapter.max_extract_days),
            adapter,
            on_failure_sns_notifier,
        )
    else:
        logger.error(
            f"No manual run DAG for {adapter.org_id}: its max_extract_days is not set. "
            f"Set it with `cli.py config update-source {adapter.org_id} --config max_extract_days=<n>`."
        )

    # Scheduled runs
    detecting_extract = irrigation_detection_extract_name(
        config.irrigation_detection_mode(), adapter
    )
    for scheduled_extract in adapter.scheduled_extracts():
        ami_control_dag_factory(
            f"{adapter.org_id}-ami-meter-read-dag-{scheduled_extract.name}",
            schedule=staggered_schedule(
                scheduled_extract.schedule_crontab, org_index, len(utility_adapters)
            ),
            interval=scheduled_extract.interval,
            lag=scheduled_extract.lag,
            params={},
            adapter=adapter,
            on_failure_sns_notifier=on_failure_sns_notifier,
            detects_irrigation=scheduled_extract.name == detecting_extract,
        )

# Create DAGs for configured backfill runs
for backfill in backfills:
    matching_adapters = [a for a in utility_adapters if a.org_id == backfill.org_id]
    if len(matching_adapters) != 1:
        continue
    ami_control_dag_factory(
        f"{backfill.org_id}-ami-meter-read-dag-backfill-{datetime.strftime(backfill.start_date, "%Y-%m-%d")}-{datetime.strftime(backfill.end_date, "%Y-%m-%d")}",
        backfill.schedule,
        {},
        matching_adapters[0],
        on_failure_sns_notifier,
        backfill_params=backfill,
    )

#######################################################
# Event resync DAG: rebuild events for a range and ask Wavelet to resync them
#######################################################
event_resync_dag_factory(
    utility_adapters,
    on_failure_sns_notifier,
    irrigation_detection_mode=config.irrigation_detection_mode(),
)

#######################################################
# Data quality check DAG
#######################################################
checks = [check for storage_sink in config.sinks() for check in storage_sink.checks()]
if checks:
    data_quality_check_dag_factory(
        checks,
        schedule="0 4 * * *",
        on_failure_sns_notifier=on_failure_sns_notifier,
    )

#######################################################
# Demo agency data DAG
#######################################################
demo_data_dag_factory(
    WATER_TOWN,
    config.sinks(),
    config.should_run_post_processor(),
    schedule=DEMO_DATA_SCHEDULE,
    on_failure_sns_notifier=on_failure_sns_notifier,
    irrigation_detection_mode=config.irrigation_detection_mode(),
)

#######################################################
# Log cleanup DAG
#######################################################
log_cleanup_dag_factory(
    schedule="0 1 * * *",
    on_failure_sns_notifier=on_failure_sns_notifier,
)
