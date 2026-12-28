from datetime import date, datetime, timedelta
from typing import List

import pytz

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.notifications.basenotifier import BaseNotifier

from amiadapters.adapters.base import BaseAMIAdapter
from amiadapters.configuration.models import IrrigationDetectionMode
from amiadapters.storage.snowflake import (
    EVENT_RESYNC_ENVIRONMENTS,
    EVENT_TYPES,
    SnowflakeStorageSink,
)
from amicontrol.dags.meter_read_dags import IRRIGATION_DETECTION_POOL

PACIFIC = pytz.timezone("America/Los_Angeles")

# The daily runs rewrite only the last 30 days of events (BaseAMIAdapter.post_process). A rebuild
# that ends before that leaves an event crossing its last day cut in two, and no later run joins it.
# The limit keeps two days in hand, for a rebuild that finishes a day or two after it was triggered.
MAX_END_DATE_AGE_DAYS = 28

# Once detection is live the recompute holds the only slot of the detection pool, so it has
# to end. Longer than the daily task's limit, as long ranges are legitimate here.
RECOMPUTE_TIMEOUT = timedelta(hours=6)


def event_resync_params(org_ids: List[str], live: bool = False) -> dict:
    if live:
        recompute_note = (
            f"It takes the {IRRIGATION_DETECTION_POOL} pool, so it never runs beside the daily "
            "detection. Every org requested needs an irrigation_district_override. It stops after "
            f"{RECOMPUTE_TIMEOUT // timedelta(hours=1)} hours; orgs already finished keep their result. "
            "Meanwhile the daily detection of every org with an override waits, and so does its post "
            "processing."
        )
    else:
        recompute_note = (
            "It waits while the daily detection task (06:00 Pacific) runs or is due within two hours; "
            "a recompute longer than that can still overlap it, so trigger long ones in the afternoon."
        )
    return {
        "org_ids": Param(
            type="array",
            items={"type": "string", "enum": org_ids},
            minItems=1,
            description="Orgs to resync.",
        ),
        "event_types": Param(
            list(EVENT_TYPES),
            type="array",
            items={"type": "string", "enum": list(EVENT_TYPES)},
            minItems=1,
            description="Event types to rebuild and resync.",
        ),
        "start_date": Param(
            type="string",
            format="date",
            description=(
                "First day, YYYY-MM-DD. The detection recompute counts Pacific days; the event rebuild "
                "counts days of each reading's stored time (UTC for Moulton Niguel and Valley County). "
                "An irrigation event running across this day is rebuilt from its stored start, so start "
                "at the beginning of the history or on a day no event crosses."
            ),
        ),
        "end_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description=(
                "Last day, YYYY-MM-DD. Defaults to the day the run was triggered, in Pacific time. "
                f"Unless handoff_only, it must be within the last {MAX_END_DATE_AGE_DAYS} days: an event "
                "crossing the last day stays cut there until a daily run rewrites it, and the daily "
                "runs rewrite only the last 30 days."
            ),
        ),
        "recompute_detection": Param(
            False,
            type="boolean",
            description=(
                "Recompute irrigation detection for the range first (needs irrigation in event_types). "
                + recompute_note
            ),
        ),
        "allow_removal": Param(
            False,
            type="boolean",
            description=(
                "Let the detection recompute remove detection rows whose reading is gone or has lost its "
                "value. Without it, the recompute fails when there are any; check its message first."
            ),
        ),
        "environments": Param(
            ["dev"],
            type="array",
            items={"type": "string", "enum": list(EVENT_RESYNC_ENVIRONMENTS)},
            minItems=1,
            description=(
                "Wavelet environments that resync the range, each on its next nightly run. Start with dev; "
                "once it looks right, trigger again with handoff_only for staging, then production."
            ),
        ),
        "handoff_only": Param(
            False,
            type="boolean",
            description="Only request the resync: skip the detection recompute and the event rebuild (to promote a range already rebuilt).",
        ),
        "allow_mass_delete": Param(
            False,
            type="boolean",
            description="Let Wavelet delete more than a quarter of the stored events in the range with nothing in their place.",
        ),
        "reason": Param(
            type="string",
            minLength=1,
            description="Why: kept with the request.",
        ),
    }


def event_resync_dag_factory(
    adapters: List[BaseAMIAdapter],
    on_failure_sns_notifier: BaseNotifier,
    irrigation_detection_mode: IrrigationDetectionMode = IrrigationDetectionMode.SNOWFLAKE_TASK,
):
    """
    A manually triggered DAG that propagates a change in AMI data or event logic: recompute
    irrigation detection (optional), rebuild the leak and irrigation event tables for a range, and
    ask Wavelet to resync those events, environment by environment.
    """
    adapters_by_org = {adapter.org_id: adapter for adapter in adapters}
    # Once detection is live, the recompute writes what the daily DAGs write
    live = irrigation_detection_mode == IrrigationDetectionMode.LIVE

    @dag(
        dag_id="event-resync",
        schedule=None,
        params=event_resync_params(sorted(adapters_by_org), live),
        catchup=False,
        # One run at a time: a later run waits its turn, so this DAG never takes more than one
        # task slot from the daily runs
        max_active_runs=1,
        start_date=datetime(2024, 1, 1),
        tags=["ami"],
        default_args={
            "on_failure_callback": on_failure_sns_notifier,
        },
    )
    def event_resync_dag():

        @task()
        def recompute_detection(**context):
            request = EventResyncRequest.from_context(context)
            if request.handoff_only or not request.recompute_detection:
                return
            if not live:
                for sink in request.sinks(adapters_by_org):
                    sink.recompute_irrigation_detection(
                        request.first_day, request.last_day, request.allow_removal
                    )
                return
            # Every org is checked before any is written
            without_override = [
                org_id
                for org_id in request.org_ids
                if adapters_by_org[org_id].irrigation_district_override is None
            ]
            if without_override:
                raise ValueError(
                    f"No irrigation_district_override for {', '.join(without_override)}: "
                    "nothing was recomputed for any org"
                )
            for org_id, sink in request.org_sinks(adapters_by_org):
                sink.replace_irrigation_hours(
                    adapters_by_org[org_id].irrigation_district_override,
                    request.first_day,
                    request.last_day,
                    request.allow_removal,
                )

        @task()
        def rebuild_events(**context):
            request = EventResyncRequest.from_context(context)
            if request.handoff_only:
                return
            run_id = context["dag_run"].run_id
            first, last = request.backfill_range()
            for sink in request.sinks(adapters_by_org):
                if "leak" in request.event_types:
                    sink.backfill_leak_detection(run_id, first, last)
                if "irrigation" in request.event_types:
                    sink.backfill_irrigation_detection(run_id, first, last)

        @task()
        def request_wavelet_resync(**context):
            request = EventResyncRequest.from_context(context)
            for sink in request.sinks(adapters_by_org):
                sink.request_event_resync(
                    request.environments,
                    request.event_types,
                    request.first_day,
                    request.last_day,
                    request.allow_mass_delete,
                    request.reason,
                    requested_by=context["dag_run"].run_id,
                )

        # The pool is named only when live: see IRRIGATION_DETECTION_POOL
        recompute = (
            recompute_detection.override(
                pool=IRRIGATION_DETECTION_POOL, execution_timeout=RECOMPUTE_TIMEOUT
            )
            if live
            else recompute_detection
        )
        recompute() >> rebuild_events() >> request_wavelet_resync()

    return event_resync_dag()


class EventResyncRequest:
    """The DAG's params, checked once more when each task runs."""

    def __init__(self, params: dict, today: date):
        self.org_ids = list(params["org_ids"])
        self.event_types = list(params["event_types"])
        self.first_day = date.fromisoformat(str(params["start_date"]))
        end = params.get("end_date")
        self.last_day = date.fromisoformat(str(end)) if end else today
        self.recompute_detection = bool(params.get("recompute_detection"))
        self.allow_removal = bool(params.get("allow_removal"))
        self.environments = list(params["environments"])
        self.handoff_only = bool(params.get("handoff_only"))
        self.allow_mass_delete = bool(params.get("allow_mass_delete"))
        self.reason = params["reason"]
        if self.first_day > self.last_day:
            raise ValueError(
                f"start_date {self.first_day} is after end_date {self.last_day}"
            )
        if not self.handoff_only and self.last_day < today - timedelta(
            days=MAX_END_DATE_AGE_DAYS
        ):
            raise ValueError(
                f"end_date {self.last_day} is more than {MAX_END_DATE_AGE_DAYS} days before {today}: "
                "an event crossing it would stay cut in two. Leave end_date empty to rebuild "
                "through today."
            )
        if self.recompute_detection and "irrigation" not in self.event_types:
            raise ValueError(
                "recompute_detection only applies to irrigation; add it to event_types"
            )

    @classmethod
    def from_context(cls, context: dict) -> "EventResyncRequest":
        # Every task of a run resolves the default end day the same way, from the run's own date
        triggered_on = context["dag_run"].logical_date.astimezone(PACIFIC).date()
        return cls(context["params"], today=triggered_on)

    def backfill_range(self) -> tuple[datetime, datetime]:
        return (
            datetime.combine(self.first_day, datetime.min.time()),
            datetime.combine(self.last_day, datetime.min.time()),
        )

    def sinks(self, adapters_by_org: dict) -> List[SnowflakeStorageSink]:
        return [sink for _, sink in self.org_sinks(adapters_by_org)]

    def org_sinks(self, adapters_by_org: dict) -> list:
        """(org_id, sink) for every Snowflake sink of the requested orgs."""
        sinks = []
        for org_id in self.org_ids:
            org_sinks = [
                sink
                for sink in adapters_by_org[org_id].storage_sinks
                if isinstance(sink, SnowflakeStorageSink)
            ]
            if not org_sinks:
                raise ValueError(f"{org_id} has no Snowflake sink")
            sinks.extend((org_id, sink) for sink in org_sinks)
        return sinks
