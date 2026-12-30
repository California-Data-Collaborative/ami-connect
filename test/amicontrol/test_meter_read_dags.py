from amiadapters.adapters.base import DEFAULT_SCHEDULE_CRONTAB, ScheduledExtract
import datetime
import unittest
from unittest.mock import MagicMock

from airflow.exceptions import ParamValidationError
from airflow.models.dagrun import DagRun
from airflow.models.param import ParamsDict
from airflow.utils.state import TaskInstanceState

from amiadapters.storage.snowflake import IRRIGATION_STATEMENT_TIMEOUT_SECONDS
from amicontrol.dags.meter_read_dags import (
    IRRIGATION_DETECTION_TIMEOUT,
    ami_control_dag_factory,
    irrigation_detection_extract_name,
    manual_run_params,
    STAGGER_WINDOW_MINUTES,
    STAGGER_WINDOW_START_HOUR,
    staggered_schedule,
)
from test.base_test_case import BaseTestCase


class TestStaggeredSchedule(BaseTestCase):

    def test_nine_orgs_get_thirty_minute_spacing(self):
        # 270-minute window / 9 orgs = 30-minute spacing from 12:00
        self.assertEqual(
            "0 12 * * *", staggered_schedule(DEFAULT_SCHEDULE_CRONTAB, 0, 9)
        )
        self.assertEqual(
            "30 12 * * *", staggered_schedule(DEFAULT_SCHEDULE_CRONTAB, 1, 9)
        )
        self.assertEqual(
            "0 16 * * *", staggered_schedule(DEFAULT_SCHEDULE_CRONTAB, 8, 9)
        )

    def test_spacing_tightens_as_orgs_are_added(self):
        # 270 / 10 = 27-minute spacing
        self.assertEqual(
            "0 12 * * *", staggered_schedule(DEFAULT_SCHEDULE_CRONTAB, 0, 10)
        )
        self.assertEqual(
            "27 12 * * *", staggered_schedule(DEFAULT_SCHEDULE_CRONTAB, 1, 10)
        )
        self.assertEqual(
            "3 16 * * *", staggered_schedule(DEFAULT_SCHEDULE_CRONTAB, 9, 10)
        )

    def test_all_starts_fall_inside_the_window(self):
        window_end = STAGGER_WINDOW_START_HOUR * 60 + STAGGER_WINDOW_MINUTES
        for org_count in range(1, 17):
            for org_index in range(org_count):
                crontab = staggered_schedule(
                    DEFAULT_SCHEDULE_CRONTAB, org_index, org_count
                )
                minute, hour = (int(part) for part in crontab.split()[:2])
                start = hour * 60 + minute
                self.assertGreaterEqual(start, STAGGER_WINDOW_START_HOUR * 60)
                self.assertLess(start, window_end)

    def test_explicit_crontab_passes_through_unchanged(self):
        # Beacon's lagged extracts choose their own hours; they must not move.
        self.assertEqual("0 10 * * *", staggered_schedule("0 10 * * *", 3, 8))
        self.assertEqual("0 11 * * *", staggered_schedule("0 11 * * *", 5, 8))

    def test_scheduled_extract_default_matches_exported_constant(self):
        # staggered_schedule recognizes defaults by equality with the exported
        # constant; if the dataclass default ever diverges, staggering silently
        # stops applying.
        self.assertEqual(DEFAULT_SCHEDULE_CRONTAB, ScheduledExtract().schedule_crontab)


class TestManualRunForm(unittest.TestCase):
    def _validate(self, max_days, conf):
        params = ParamsDict(manual_run_params(max_days))
        params.update(conf)
        params.validate()

    def test_accepts_days_up_to_the_source_limit(self):
        self._validate(
            6, {"extract_range_start": "2026-01-01", "extract_range_days": 6}
        )

    def test_rejects_more_days_than_the_source_limit(self):
        with self.assertRaises(ParamValidationError):
            self._validate(
                6, {"extract_range_start": "2026-01-01", "extract_range_days": 7}
            )

    def test_rejects_zero_days(self):
        with self.assertRaises(ParamValidationError):
            self._validate(
                6, {"extract_range_start": "2026-01-01", "extract_range_days": 0}
            )

    def test_requires_a_start_date_and_a_number_of_days(self):
        with self.assertRaises(ParamValidationError):
            self._validate(6, {})

    def test_rejects_the_old_start_and_end_form(self):
        with self.assertRaises(ParamValidationError):
            self._validate(
                6,
                {
                    "extract_range_start": "2026-01-01",
                    "extract_range_end": "2026-01-20",
                },
            )

    def test_rejects_a_start_that_is_not_a_date(self):
        for start in [" ", "", "2026-1-1", "January 1"]:
            with self.assertRaises(ParamValidationError, msg=start):
                self._validate(
                    6, {"extract_range_start": start, "extract_range_days": 3}
                )

    def _extract_call(self, params, dag_params):
        adapter = MagicMock()
        adapter.name.return_value = "vendor-my_org"
        adapter.calculate_extract_range.return_value = ("start", "end")
        dag = ami_control_dag_factory(
            dag_id="my_org-ami-meter-read-dag",
            schedule=None,
            params=dag_params,
            adapter=adapter,
            on_failure_sns_notifier=None,
        )
        dag.get_task("extract-vendor-my_org").python_callable(
            adapter, params=params, dag_run=MagicMock(run_id="r")
        )
        return adapter.calculate_extract_range.call_args.args

    def test_start_and_days_become_the_extract_range(self):
        start, end, *_ = self._extract_call(
            {"extract_range_start": "2026-01-01", "extract_range_days": 5},
            manual_run_params(6),
        )
        self.assertEqual(datetime.datetime(2026, 1, 1), start)
        self.assertEqual(datetime.datetime(2026, 1, 6), end)

    def test_end_date_in_run_config_is_ignored_by_the_manual_dag(self):
        start, end, *_ = self._extract_call(
            {
                "extract_range_start": "2026-01-01",
                "extract_range_days": 5,
                "extract_range_end": "2026-12-31",
            },
            manual_run_params(6),
        )
        self.assertEqual(datetime.datetime(2026, 1, 6), end)

    def test_run_whose_days_are_no_longer_allowed_fails_with_a_clear_message(self):
        # Airflow passes None for a value that fails its check when a task starts,
        # e.g. after the source's limit was lowered
        with self.assertRaises(Exception) as ctx:
            self._extract_call(
                {"extract_range_start": "2026-01-01", "extract_range_days": None},
                manual_run_params(6),
            )
        self.assertIn("Trigger a new run", str(ctx.exception))

    def test_other_dags_ignore_days_and_read_start_and_end_as_before(self):
        start, end, *_ = self._extract_call(
            {
                "extract_range_start": "2026-10-01",
                "extract_range_end": "2026-10-04",
                "extract_range_days": 365,
            },
            {},
        )
        self.assertEqual(("2026-10-01", "2026-10-04"), (start, end))


def build_meter_read_dag(**kwargs):
    adapter = MagicMock()
    adapter.name.return_value = "vendor-my_org"
    adapter.calculate_extract_range.return_value = ("start", "end")
    dag = ami_control_dag_factory(
        dag_id="my_org-ami-meter-read-dag-standard",
        schedule=None,
        params={},
        adapter=adapter,
        on_failure_sns_notifier=None,
        **kwargs,
    )
    return dag, adapter


def graph(dag):
    """task id -> (downstream ids, trigger rule, pool, execution timeout)"""
    return {
        task.task_id: (
            sorted(task.downstream_task_ids),
            str(task.trigger_rule),
            task.pool,
            task.execution_timeout,
        )
        for task in dag.tasks
    }


def expected_task(downstream, trigger_rule="all_success", pool="default_pool"):
    return (downstream, trigger_rule, pool, None)


GRAPH_WITHOUT_DETECTION = {
    "extract-vendor-my_org": expected_task(["transform-vendor-my_org"]),
    "transform-vendor-my_org": expected_task(
        ["load-raw-vendor-my_org", "load-transformed-vendor-my_org"]
    ),
    "load-raw-vendor-my_org": expected_task(["post-process-vendor-my_org"]),
    "load-transformed-vendor-my_org": expected_task(["post-process-vendor-my_org"]),
    "post-process-vendor-my_org": expected_task([]),
}


class TestIrrigationDetectionInMeterReadDag(BaseTestCase):

    def post_process(self, load_raw_state, load_transformed_state):
        dag, adapter = build_meter_read_dag(detects_irrigation=True)
        states = {
            "load-raw-vendor-my_org": load_raw_state,
            "load-transformed-vendor-my_org": load_transformed_state,
        }
        dag_run = MagicMock(spec=DagRun)
        dag_run.run_id = "r"
        # A task id that is not a load task raises KeyError
        dag_run.get_task_instance.side_effect = lambda task_id: (
            None if states[task_id] == "missing" else MagicMock(state=states[task_id])
        )
        dag.get_task("post-process-vendor-my_org").python_callable(
            dag_run=dag_run, params={}
        )
        return adapter

    def test_graph_without_detection(self):
        dag, _ = build_meter_read_dag()
        self.assertEqual(GRAPH_WITHOUT_DETECTION, graph(dag))

    def test_graph_with_detection(self):
        dag, _ = build_meter_read_dag(detects_irrigation=True)
        self.assertEqual(
            GRAPH_WITHOUT_DETECTION
            | {
                "load-raw-vendor-my_org": expected_task(
                    ["detect-irrigation-vendor-my_org"]
                ),
                "load-transformed-vendor-my_org": expected_task(
                    ["detect-irrigation-vendor-my_org"]
                ),
                "detect-irrigation-vendor-my_org": (
                    ["post-process-vendor-my_org"],
                    "all_success",
                    "irrigation_detection",
                    datetime.timedelta(hours=2),
                ),
                "post-process-vendor-my_org": expected_task([], "all_done"),
            },
            graph(dag),
        )

    def test_detection_task_detects_for_the_run(self):
        dag, adapter = build_meter_read_dag(detects_irrigation=True)
        dag.get_task("detect-irrigation-vendor-my_org").python_callable(
            adapter, dag_run=MagicMock(run_id="r")
        )
        adapter.detect_irrigation.assert_called_once_with("r")

    def test_post_process_runs_when_both_loads_succeeded(self):
        # Whatever became of the detection, which it does not look at
        adapter = self.post_process(
            TaskInstanceState.SUCCESS, TaskInstanceState.SUCCESS
        )
        adapter.post_process.assert_called_once_with("r", "start", "end")

    def test_post_process_refuses_unless_both_loads_succeeded(self):
        states = [s for s in TaskInstanceState if s != TaskInstanceState.SUCCESS]
        for state in states + [None, "missing"]:
            for loads in (
                (state, TaskInstanceState.SUCCESS),
                (TaskInstanceState.SUCCESS, state),
            ):
                with self.subTest(loads=loads):
                    with self.assertRaisesRegex(Exception, "load did not succeed"):
                        self.post_process(*loads)


class TestIrrigationDetectionTimeLimit(BaseTestCase):

    def test_the_statements_that_can_follow_one_another_fit_in_the_task_limit(self):
        # Renewal of the profiles, the rows, and the renewal again
        self.assertLess(
            3 * IRRIGATION_STATEMENT_TIMEOUT_SECONDS,
            IRRIGATION_DETECTION_TIMEOUT.total_seconds(),
        )


class TestIrrigationDetectionExtract(BaseTestCase):

    def name_for(self, mode, extract_names, override=12.0):
        adapter = MagicMock()
        adapter.irrigation_district_override = override
        adapter.scheduled_extracts.return_value = [
            ScheduledExtract(name=name) for name in extract_names
        ]
        return irrigation_detection_extract_name(mode, adapter)

    def test_the_standard_extract_or_else_the_first(self):
        for mode in ("shadow", "live"):
            self.assertEqual("standard", self.name_for(mode, ["lagged", "standard"]))
            self.assertEqual("daily", self.name_for(mode, ["daily", "lagged"]))

    def test_none_without_an_override_or_while_the_snowflake_task_runs_it(self):
        self.assertIsNone(self.name_for("live", ["standard"], override=None))
        self.assertIsNone(self.name_for("snowflake_task", ["standard"]))
