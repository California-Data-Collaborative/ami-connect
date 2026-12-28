import datetime
from unittest.mock import MagicMock

from amiadapters.configuration.models import IrrigationDetectionMode
from amiadapters.storage.snowflake import SnowflakeStorageSink
from amicontrol.dags.event_resync_dags import (
    EventResyncRequest,
    event_resync_dag_factory,
)
from test.base_test_case import BaseTestCase

TODAY = datetime.date(2026, 4, 15)


def params(**overrides) -> dict:
    return {
        "org_ids": ["org-a"],
        "event_types": ["leak", "irrigation"],
        "start_date": "2026-03-01",
        "end_date": "2026-03-31",
        "recompute_detection": False,
        "allow_removal": False,
        "environments": ["dev"],
        "handoff_only": False,
        "allow_mass_delete": False,
        "reason": "adapter fix",
        **overrides,
    }


def adapter_with_sink(org_id: str) -> tuple[MagicMock, MagicMock]:
    sink = MagicMock(spec=SnowflakeStorageSink)
    adapter = MagicMock()
    adapter.org_id = org_id
    adapter.storage_sinks = [sink]
    return adapter, sink


class TestEventResyncRequest(BaseTestCase):

    def test_end_date_defaults_to_the_pacific_day_the_run_was_triggered(self):
        dag_run = MagicMock()
        # 03:00 UTC on 12/8 is still 12/7 in Pacific time
        dag_run.logical_date = datetime.datetime(
            2026, 12, 8, 3, tzinfo=datetime.timezone.utc
        )
        request = EventResyncRequest.from_context(
            {"params": params(end_date=None), "dag_run": dag_run}
        )
        self.assertEqual(datetime.date(2026, 12, 7), request.last_day)

    def test_start_after_end_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "after end_date"):
            EventResyncRequest(params(start_date="2026-04-01"), today=TODAY)

    def test_end_date_more_than_28_days_old_is_rejected(self):
        EventResyncRequest(params(end_date="2026-03-18"), today=TODAY)
        with self.assertRaisesRegex(ValueError, "more than 28 days before"):
            EventResyncRequest(params(end_date="2026-03-17"), today=TODAY)

    def test_handoff_only_accepts_an_old_end_date(self):
        request = EventResyncRequest(
            params(end_date="2026-01-31", start_date="2026-01-01", handoff_only=True),
            today=TODAY,
        )
        self.assertEqual(datetime.date(2026, 1, 31), request.last_day)

    def test_detection_recompute_needs_irrigation(self):
        with self.assertRaisesRegex(ValueError, "only applies to irrigation"):
            EventResyncRequest(
                params(event_types=["leak"], recompute_detection=True), today=TODAY
            )


class TestEventResyncDag(BaseTestCase):

    def setUp(self):
        self.adapter, self.sink = adapter_with_sink("org-a")
        other_adapter, self.other_sink = adapter_with_sink("org-b")
        self.dag = event_resync_dag_factory([self.adapter, other_adapter], None)

    def run_task(self, task_id: str, **overrides):
        dag_run = MagicMock()
        dag_run.run_id = "manual__2026-04-15"
        dag_run.logical_date = datetime.datetime(
            2026, 4, 15, 18, tzinfo=datetime.timezone.utc
        )
        self.dag.get_task(task_id).python_callable(
            params=params(**overrides), dag_run=dag_run
        )

    def test_tasks_run_in_order(self):
        self.assertEqual("event-resync", self.dag.dag_id)
        self.assertIsNone(self.dag.schedule_interval)
        self.assertEqual(
            {"rebuild_events"},
            self.dag.get_task("recompute_detection").downstream_task_ids,
        )
        self.assertEqual(
            {"request_wavelet_resync"},
            self.dag.get_task("rebuild_events").downstream_task_ids,
        )

    def test_one_run_at_a_time(self):
        self.assertEqual(1, self.dag.max_active_runs)

    def test_org_ids_are_limited_to_configured_orgs(self):
        self.assertEqual(
            ["org-a", "org-b"],
            self.dag.params.get_param("org_ids").schema["items"]["enum"],
        )

    def test_recompute_detection_only_when_asked(self):
        self.run_task("recompute_detection")
        self.sink.recompute_irrigation_detection.assert_not_called()

        self.run_task(
            "recompute_detection", recompute_detection=True, allow_removal=True
        )
        self.sink.recompute_irrigation_detection.assert_called_once_with(
            datetime.date(2026, 3, 1), datetime.date(2026, 3, 31), True
        )
        self.other_sink.recompute_irrigation_detection.assert_not_called()

    def test_rebuild_events_backfills_each_requested_type(self):
        self.run_task("rebuild_events", event_types=["irrigation"])

        self.sink.backfill_leak_detection.assert_not_called()
        self.sink.backfill_irrigation_detection.assert_called_once_with(
            "manual__2026-04-15",
            datetime.datetime(2026, 3, 1),
            datetime.datetime(2026, 3, 31),
        )

    def test_handoff_only_skips_the_recompute_and_the_rebuild(self):
        overrides = {
            "handoff_only": True,
            "recompute_detection": True,
            "environments": ["staging"],
        }
        self.run_task("recompute_detection", **overrides)
        self.run_task("rebuild_events", **overrides)
        self.run_task("request_wavelet_resync", **overrides)

        self.sink.recompute_irrigation_detection.assert_not_called()
        self.sink.backfill_leak_detection.assert_not_called()
        self.sink.backfill_irrigation_detection.assert_not_called()
        self.sink.request_event_resync.assert_called_once_with(
            ["staging"],
            ["leak", "irrigation"],
            datetime.date(2026, 3, 1),
            datetime.date(2026, 3, 31),
            False,
            "adapter fix",
            requested_by="manual__2026-04-15",
        )

    def test_every_requested_org_gets_a_request(self):
        self.run_task("request_wavelet_resync", org_ids=["org-a", "org-b"])

        self.sink.request_event_resync.assert_called_once()
        self.other_sink.request_event_resync.assert_called_once()


class TestEventResyncDagWhenDetectionIsLive(BaseTestCase):

    def setUp(self):
        self.adapter, self.sink = adapter_with_sink("org-a")
        self.adapter.irrigation_district_override = 12.0
        self.other_adapter, self.other_sink = adapter_with_sink("org-b")
        self.other_adapter.irrigation_district_override = 9.0
        self.dag = event_resync_dag_factory(
            [self.adapter, self.other_adapter],
            None,
            irrigation_detection_mode=IrrigationDetectionMode.LIVE,
        )

    def recompute(self, **overrides):
        dag_run = MagicMock()
        dag_run.logical_date = datetime.datetime(
            2026, 4, 15, 18, tzinfo=datetime.timezone.utc
        )
        self.dag.get_task("recompute_detection").python_callable(
            params=params(recompute_detection=True, **overrides), dag_run=dag_run
        )

    def test_replaces_from_the_sink_with_each_orgs_override(self):
        self.recompute(org_ids=["org-a", "org-b"], allow_removal=True)

        first, last = datetime.date(2026, 3, 1), datetime.date(2026, 3, 31)
        self.sink.replace_irrigation_hours.assert_called_once_with(
            12.0, first, last, True
        )
        self.other_sink.replace_irrigation_hours.assert_called_once_with(
            9.0, first, last, True
        )
        # Which would wait for the suspended Snowflake task
        self.sink.recompute_irrigation_detection.assert_not_called()
        self.other_sink.recompute_irrigation_detection.assert_not_called()

    def test_an_org_without_an_override_stops_the_run_before_any_write(self):
        self.other_adapter.irrigation_district_override = None

        with self.assertRaisesRegex(ValueError, "org-b"):
            self.recompute(org_ids=["org-a", "org-b"])

        self.sink.replace_irrigation_hours.assert_not_called()

    def test_only_the_recompute_takes_the_pool(self):
        self.assertEqual(
            {
                "recompute_detection": "irrigation_detection",
                "rebuild_events": "default_pool",
                "request_wavelet_resync": "default_pool",
            },
            {task.task_id: task.pool for task in self.dag.tasks},
        )
        self.assertEqual(
            {
                "recompute_detection": datetime.timedelta(hours=6),
                "rebuild_events": None,
                "request_wavelet_resync": None,
            },
            {task.task_id: task.execution_timeout for task in self.dag.tasks},
        )
        self.assertIn(
            "stops after 6 hours",
            self.dag.params.get_param("recompute_detection").description,
        )

    def test_the_other_modes_name_no_pool(self):
        for mode in (
            IrrigationDetectionMode.SNOWFLAKE_TASK,
            IrrigationDetectionMode.SHADOW,
        ):
            dag = event_resync_dag_factory(
                [self.adapter], None, irrigation_detection_mode=mode
            )
            with self.subTest(mode=mode):
                self.assertEqual({"default_pool"}, {t.pool for t in dag.tasks})
                self.assertEqual({None}, {t.execution_timeout for t in dag.tasks})

    def test_shadow_mode_recomputes_with_the_procedure(self):
        self.dag = event_resync_dag_factory(
            [self.adapter],
            None,
            irrigation_detection_mode=IrrigationDetectionMode.SHADOW,
        )
        self.recompute()

        self.sink.recompute_irrigation_detection.assert_called_once()
        self.sink.replace_irrigation_hours.assert_not_called()
