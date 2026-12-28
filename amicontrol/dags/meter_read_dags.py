from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.notifications.basenotifier import BaseNotifier
from airflow.utils.state import TaskInstanceState
from airflow.utils.trigger_rule import TriggerRule

from amiadapters.adapters.base import (
    DEFAULT_SCHEDULE_CRONTAB,
    BaseAMIAdapter,
)
from amiadapters.configuration.models import IrrigationDetectionMode

# Window over which default-scheduled extracts are spread, divided evenly
# by the number of configured orgs. Sized to give ~30-minute spacing at
# nine orgs — enough that one org's memory-heavy extract+transform phase
# finishes before the next org's begins (observed heavy phases run up to
# ~23 minutes, except two extract-bound orgs whose multi-hour vendor pulls
# no spacing can serialize). Spacing tightens as orgs are added; widen the
# window when it gets too tight for the observed heavy-phase durations.
STAGGER_WINDOW_START_HOUR = 12
STAGGER_WINDOW_MINUTES = 270

# One slot, so only one task writes irrigation detection at a time. Created by hand: Airflow
# never schedules a task whose pool does not exist, so no task may name it until detection
# runs from the DAGs.
IRRIGATION_DETECTION_POOL = "irrigation_detection"
IRRIGATION_DETECTION_TIMEOUT = timedelta(hours=2)


def staggered_schedule(schedule_crontab: str, org_index: int, org_count: int) -> str:
    """
    Spread default-scheduled extracts evenly across a fixed daily window.

    Extracts that inherit ScheduledExtract's default crontab would otherwise
    all start at exactly 12:00 UTC, running every org's memory-heavy extract
    and transform tasks simultaneously and letting them compete for the
    host's memory. Each org gets an evenly spaced start time in the window
    by its position in the sorted org list, and the spacing adapts as orgs
    are added or removed. Explicitly configured crontabs (e.g. Beacon's
    lagged extracts) pass through unchanged.
    """
    if schedule_crontab != DEFAULT_SCHEDULE_CRONTAB:
        return schedule_crontab
    offset_minutes = (STAGGER_WINDOW_MINUTES // max(org_count, 1)) * org_index
    hour = (STAGGER_WINDOW_START_HOUR + offset_minutes // 60) % 24
    minute = offset_minutes % 60
    return f"{minute} {hour} * * *"


def irrigation_detection_extract_name(
    mode: IrrigationDetectionMode, adapter: BaseAMIAdapter
) -> str | None:
    """
    Name of the one scheduled extract of an org whose DAG detects irrigation: standard, or the
    first when none has that name. None when the org's DAGs do not detect it.
    """
    if (
        mode == IrrigationDetectionMode.SNOWFLAKE_TASK
        or adapter.irrigation_district_override is None
    ):
        return None
    names = [extract.name for extract in adapter.scheduled_extracts()]
    return "standard" if "standard" in names else names[0]


def manual_run_params(max_extract_days: int) -> dict:
    """
    Inputs of a source's manual run DAG: a start date and a number of days, at most the
    source's max_extract_days. Both are required and have no default. Airflow checks them
    before it creates a run, so a request without them (such as the older start and end
    date form) or with more days is rejected at the trigger form (or the API or CLI
    trigger) and no run starts.
    """
    return {
        "extract_range_start": Param(
            type="string",
            format="date",
            description="First day to extract, YYYY-MM-DD.",
        ),
        "extract_range_days": Param(
            type="integer",
            minimum=1,
            maximum=max_extract_days,
            description=(
                f"Number of days to extract from the start date, at most {max_extract_days} "
                f"for this source (its max_extract_days setting). For a longer range, run "
                f"consecutive manual runs, starting each after the previous one finishes."
            ),
        ),
    }


def ami_control_dag_factory(
    dag_id: str,
    schedule: str,
    params: dict,
    adapter: BaseAMIAdapter,
    on_failure_sns_notifier: BaseNotifier,
    interval=timedelta(days=2),
    lag=timedelta(days=0),
    backfill_params=None,
    detects_irrigation=False,
):
    """
    Factory for AMI control meter read DAGs that run on different schedules:
    - The regular run, which refreshes recent data
    - The backfill runs, which run more frequently and attempt to backfill data
    - Manual runs whose range can be parameterized in the Airflow UI

    With detects_irrigation, irrigation is detected between the load and the post processing.
    """

    # Only a manual DAG (built with manual_run_params) takes a start date and a number of
    # days; every other DAG reads its range exactly as before.
    takes_days = "extract_range_days" in (params or {})

    @dag(
        dag_id=dag_id,
        schedule=schedule,
        params=params,
        catchup=False,
        start_date=datetime(2024, 1, 1),
        tags=["ami"],
        default_args={
            "on_failure_callback": on_failure_sns_notifier,
        },
    )
    def ami_control_dag():

        @task()
        def extract(adapter: BaseAMIAdapter, **context):
            run_id = context["dag_run"].run_id
            start, end = _calculate_extract_range(adapter, context, interval, lag)
            adapter.extract_and_output(run_id, start, end)

        @task()
        def transform(adapter: BaseAMIAdapter, **context):
            run_id = context["dag_run"].run_id
            adapter.transform_and_output(run_id)

        @task()
        def load_raw(adapter: BaseAMIAdapter, **context):
            run_id = context["dag_run"].run_id
            adapter.load_raw(run_id)

        @task()
        def load_transformed(adapter: BaseAMIAdapter, **context):
            run_id = context["dag_run"].run_id
            adapter.load_transformed(run_id)

        @task()
        def detect_irrigation(adapter: BaseAMIAdapter, **context):
            run_id = context["dag_run"].run_id
            adapter.detect_irrigation(run_id)

        @task()
        def post_process(**context):
            if detects_irrigation:
                # This task then runs however its upstream tasks ended, so that a failed
                # detection does not stop it. A failed load still must.
                _require_success(context["dag_run"], load_task_ids)
            run_id = context["dag_run"].run_id
            start, end = _calculate_extract_range(adapter, context, interval, lag)
            adapter.post_process(run_id, start, end)

        # Set sequence of tasks for this utility
        transformed = extract.override(task_id=f"extract-{adapter.name()}")(
            adapter
        ) >> transform.override(task_id=f"transform-{adapter.name()}")(adapter)
        load_task_ids = [
            f"load-raw-{adapter.name()}",
            f"load-transformed-{adapter.name()}",
        ]
        # Run load tasks in parallel
        loads = [
            load_raw.override(task_id=load_task_ids[0])(adapter),
            load_transformed.override(task_id=load_task_ids[1])(adapter),
        ]
        transformed >> loads

        post_process_id = f"post-process-{adapter.name()}"
        if detects_irrigation:
            (
                loads
                >> detect_irrigation.override(
                    task_id=f"detect-irrigation-{adapter.name()}",
                    pool=IRRIGATION_DETECTION_POOL,
                    execution_timeout=IRRIGATION_DETECTION_TIMEOUT,
                )(adapter)
                >> post_process.override(
                    task_id=post_process_id, trigger_rule=TriggerRule.ALL_DONE
                )()
            )
        else:
            loads >> post_process.override(task_id=post_process_id)()

        def _calculate_extract_range(
            adapter: BaseAMIAdapter,
            context: dict,
            interval: timedelta,
            lag: timedelta,
        ) -> tuple[datetime, datetime]:
            """
            Given the DAG's inputs, figure out the start and end range for the pipeline's extract.
            Could come from DAG params, from backfill configuration, or could rely on default values.
            """
            if takes_days:
                # Manual run: a start date and a number of days, checked by Airflow against
                # the source's max_extract_days when the run was created. Airflow checks them
                # again when each task starts and passes None for a value that no longer
                # passes, e.g. after the source's limit was lowered.
                start = context["params"].get("extract_range_start")
                days = context["params"].get("extract_range_days")
                if not start or not days:
                    raise Exception(
                        f"This run's start date ({start}) or number of days ({days}) is "
                        f"missing or no longer allowed by {adapter.org_id}'s max_extract_days "
                        f"of {adapter.max_extract_days}. Trigger a new run."
                    )
                start = datetime.fromisoformat(str(start))
                days = timedelta(days=int(days))
                return adapter.calculate_extract_range(start, start + days, days, lag)
            # start and end dates from Airflow UI, if specified
            start_from_params = context["params"].get("extract_range_start")
            end_from_params = context["params"].get("extract_range_end")
            return adapter.calculate_extract_range(
                start_from_params,
                end_from_params,
                interval,
                lag,
                backfill_params=backfill_params,
            )

    return ami_control_dag()


def _require_success(dag_run, task_ids: list[str]):
    states = {}
    for task_id in task_ids:
        task_instance = dag_run.get_task_instance(task_id)
        states[task_id] = task_instance.state if task_instance else None
    not_loaded = {
        task_id: state
        for task_id, state in states.items()
        if state != TaskInstanceState.SUCCESS
    }
    if not_loaded:
        raise Exception(
            "Not post processing, the load did not succeed: "
            + ", ".join(
                f"{task_id} is {state}" for task_id, state in not_loaded.items()
            )
        )
