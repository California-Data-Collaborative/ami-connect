"""
The DAGs amicontrol/dags/main.py builds in each irrigation detection mode, from one
configuration with sources that have several scheduled extracts, a backfill and manual runs.
"""

from pathlib import Path
from unittest.mock import MagicMock, patch

from airflow.models.dagbag import DagBag

from amiadapters.config import AMIAdapterConfiguration
from amiadapters.configuration.models import (
    ConfiguredStorageSink,
    IrrigationDetectionMode,
)
from test.base_test_case import BaseTestCase

MAIN = Path(__file__).resolve().parents[2] / "amicontrol" / "dags" / "main.py"


class TestMainIrrigationDetection(BaseTestCase):

    def build(self, mode):
        """The DAGs of main.py, and the orgs that have an override: every one but the first."""
        configuration = AMIAdapterConfiguration.from_yaml(
            self.get_fixture_path("all-config.yaml"),
            self.get_fixture_path("all-secrets.yaml"),
        )
        # The adapters share this object
        configuration._pipeline_configuration.irrigation_detection_mode = mode
        adapters = configuration.adapters()
        with_override = sorted(a.org_id for a in adapters)[1:]
        for adapter in adapters:
            adapter.max_extract_days = 7
            if adapter.org_id in with_override:
                adapter.irrigation_district_override = 12.0
        with (
            patch.object(
                AMIAdapterConfiguration, "from_database", return_value=configuration
            ),
            patch.object(configuration, "adapters", return_value=adapters),
            patch.object(ConfiguredStorageSink, "connection", return_value=MagicMock()),
            patch("amiadapters.configuration.env.set_global_aws_region"),
        ):
            bag = DagBag(dag_folder=str(MAIN), include_examples=False)
        self.assertEqual({}, bag.import_errors)
        return bag.dags, with_override

    def detection_tasks(self, dags):
        return {
            dag_id: task.task_id
            for dag_id, dag in dags.items()
            for task in dag.tasks
            if task.task_id.startswith("detect-irrigation")
        }

    def test_snowflake_task_mode_leaves_every_dag_as_it_was(self):
        dags, _ = self.build(IrrigationDetectionMode.SNOWFLAKE_TASK)

        kinds = set()
        for dag_id, dag in dags.items():
            for task in dag.tasks:
                self.assertEqual("default_pool", task.pool, dag_id)
                self.assertEqual("all_success", str(task.trigger_rule), dag_id)
                self.assertIsNone(task.execution_timeout, dag_id)
            if "-ami-meter-read-dag-" not in dag_id:
                continue
            kinds.add(dag_id.split("-ami-meter-read-dag-")[1].split("-")[0])
            name = dag.task_ids[0].removeprefix("extract-")
            self.assertEqual(
                {
                    f"extract-{name}": {f"transform-{name}"},
                    f"transform-{name}": {
                        f"load-raw-{name}",
                        f"load-transformed-{name}",
                    },
                    f"load-raw-{name}": {f"post-process-{name}"},
                    f"load-transformed-{name}": {f"post-process-{name}"},
                    f"post-process-{name}": set(),
                },
                {task.task_id: task.downstream_task_ids for task in dag.tasks},
                dag_id,
            )
        self.assertLessEqual({"standard", "lagged", "manual", "backfill"}, kinds)

    def test_shadow_and_live_detect_once_per_org_with_an_override(self):
        for mode in (IrrigationDetectionMode.SHADOW, IrrigationDetectionMode.LIVE):
            with self.subTest(mode=mode):
                dags, with_override = self.build(mode)
                self.assertEqual(
                    [f"{org}-ami-meter-read-dag-standard" for org in with_override],
                    sorted(self.detection_tasks(dags)),
                )

    def test_resync_and_demo_recompute_take_the_pool_only_when_live(self):
        for mode in IrrigationDetectionMode:
            with self.subTest(mode=mode):
                dags, _ = self.build(mode)
                pooled = {
                    (dag_id, task.task_id)
                    for dag_id, dag in dags.items()
                    for task in dag.tasks
                    if task.pool == "irrigation_detection"
                    and not task.task_id.startswith("detect-irrigation")
                }
                expected = set()
                if mode == IrrigationDetectionMode.LIVE:
                    expected = {
                        ("event-resync", "recompute_detection"),
                        ("WATERTOWNWATERDISTRICT-demo-data-dag", "detect_irrigation"),
                    }
                self.assertEqual(expected, pooled)
