import datetime
from unittest.mock import MagicMock, Mock, patch

from amiadapters.configuration.models import IrrigationDetectionMode
from amicontrol.dags.demo_data_dags import (
    DEMO_DATA_SCHEDULE,
    WATER_TOWN,
    demo_data_dag_factory,
)
from test.base_test_case import BaseTestCase


def sink_of_type(type):
    sink = Mock()
    sink.type = type
    return sink


def build(
    sinks,
    should_run_post_processor=True,
    mode=IrrigationDetectionMode.SNOWFLAKE_TASK,
):
    return demo_data_dag_factory(
        WATER_TOWN,
        sinks,
        should_run_post_processor,
        DEMO_DATA_SCHEDULE,
        None,
        irrigation_detection_mode=mode,
    )


class TestDemoDataDag(BaseTestCase):

    def test_one_snowflake_sink_builds_the_dag(self):
        dag = build([sink_of_type("snowflake")])
        self.assertEqual("WATERTOWNWATERDISTRICT-demo-data-dag", dag.dag_id)
        self.assertEqual(
            {"copy_readings", "detect_irrigation", "post_process"}, set(dag.task_ids)
        )
        self.assertEqual(
            {"detect_irrigation"}, dag.get_task("copy_readings").downstream_task_ids
        )
        self.assertEqual(
            {"post_process"}, dag.get_task("detect_irrigation").downstream_task_ids
        )

    def test_a_failed_step_is_retried(self):
        dag = build([sink_of_type("snowflake")])
        for task_id in ("copy_readings", "detect_irrigation", "post_process"):
            self.assertEqual(3, dag.get_task(task_id).retries)

    def test_no_dag_without_exactly_one_snowflake_sink(self):
        self.assertIsNone(build([]))
        self.assertIsNone(build([sink_of_type("snowflake"), sink_of_type("snowflake")]))

    def test_runs_away_from_the_detection_task_and_the_meter_read_dags(self):
        minute, hour = (int(p) for p in DEMO_DATA_SCHEDULE.split()[:2])
        # 06:00 Pacific is 13:00 or 14:00 UTC; the meter read DAGs start from 12:00 UTC
        self.assertLess(hour * 60 + minute, 12 * 60)

    @patch("amicontrol.dags.demo_data_dags.DemoDataExtender")
    def test_the_post_processor_runs_when_post_processors_are_on(self, extender_class):
        dag = build([sink_of_type("snowflake")], should_run_post_processor=True)
        dag.get_task("post_process").python_callable(dag_run=MagicMock(run_id="r"))
        extender_class.return_value.post_process.assert_called_once_with("r")

    @patch("amicontrol.dags.demo_data_dags.DemoDataExtender")
    def test_the_post_processor_is_skipped_when_post_processors_are_off(
        self, extender_class
    ):
        dag = build([sink_of_type("snowflake")], should_run_post_processor=False)
        dag.get_task("post_process").python_callable(dag_run=MagicMock(run_id="r"))
        extender_class.return_value.post_process.assert_not_called()

    @patch("amicontrol.dags.demo_data_dags.DemoDataExtender")
    def test_the_job_uses_the_production_meters_table_and_procedure(
        self, extender_class
    ):
        dag = build([sink_of_type("snowflake")])
        dag.get_task("copy_readings").python_callable()
        args = extender_class.call_args.args
        self.assertEqual(WATER_TOWN, args[0])
        self.assertEqual(
            ("ami_connect.meters", "wavelet.recompute_irrigation"), args[2:]
        )
        extender_class.return_value.copy_readings.assert_called_once_with()

    @patch("amicontrol.dags.demo_data_dags.DemoDataExtender")
    def test_detects_from_the_sink_and_takes_the_pool_only_when_live(
        self, extender_class
    ):
        for mode in IrrigationDetectionMode:
            live = mode == IrrigationDetectionMode.LIVE
            with self.subTest(mode=mode):
                dag = build([sink_of_type("snowflake")], mode=mode)
                dag.get_task("detect_irrigation").python_callable()

                self.assertEqual(
                    live, extender_class.call_args.kwargs["detects_from_sink"]
                )
                self.assertEqual(
                    {
                        "copy_readings": "default_pool",
                        "detect_irrigation": (
                            "irrigation_detection" if live else "default_pool"
                        ),
                        "post_process": "default_pool",
                    },
                    {task.task_id: task.pool for task in dag.tasks},
                )
                self.assertEqual(
                    datetime.timedelta(hours=2) if live else None,
                    dag.get_task("detect_irrigation").execution_timeout,
                )

    def test_the_demo_agency_has_its_own_override(self):
        self.assertEqual(12.0, WATER_TOWN.irrigation_district_override)
