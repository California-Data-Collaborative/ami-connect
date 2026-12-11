from unittest.mock import Mock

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


class TestDemoDataDag(BaseTestCase):

    def test_one_snowflake_sink_builds_the_dag(self):
        dag = demo_data_dag_factory(
            WATER_TOWN, [sink_of_type("snowflake")], DEMO_DATA_SCHEDULE, None
        )
        self.assertEqual("WATERTOWNWATERDISTRICT-demo-data-dag", dag.dag_id)
        self.assertEqual(
            {"copy_readings", "detect_irrigation", "post_process"}, set(dag.task_ids)
        )
        self.assertEqual(
            {"detect_irrigation", "post_process"},
            dag.get_task("copy_readings").downstream_task_ids,
        )
        self.assertEqual(
            {"post_process"}, dag.get_task("detect_irrigation").downstream_task_ids
        )

    def test_no_dag_without_exactly_one_snowflake_sink(self):
        self.assertIsNone(
            demo_data_dag_factory(WATER_TOWN, [], DEMO_DATA_SCHEDULE, None)
        )
        self.assertIsNone(
            demo_data_dag_factory(
                WATER_TOWN,
                [sink_of_type("snowflake"), sink_of_type("snowflake")],
                DEMO_DATA_SCHEDULE,
                None,
            )
        )

    def test_runs_away_from_the_detection_task_and_the_meter_read_dags(self):
        minute, hour = (int(p) for p in DEMO_DATA_SCHEDULE.split()[:2])
        # 06:00 Pacific is 13:00 or 14:00 UTC; the meter read DAGs start from 12:00 UTC
        self.assertLess(hour * 60 + minute, 12 * 60)
