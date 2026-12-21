import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from test.base_test_case import BaseTestCase

REPO_ROOT = Path(__file__).resolve().parents[2]
CHECK_SCRIPT = Path(__file__).with_name("dag_folder_check.py")


class TestDagFolderLoads(BaseTestCase):
    """
    The Airflow server mounts only amicontrol/dags and amiadapters. A file there that fails to
    import on the server, e.g. because it imports a module from elsewhere in the repo, removes
    every org's DAGs. This loads the folder from a copy laid out the same way.
    """

    def test_dag_folder_loads_as_deployed(self):
        with tempfile.TemporaryDirectory() as root:
            shutil.copytree(REPO_ROOT / "amiadapters", Path(root) / "amiadapters")
            shutil.copytree(
                REPO_ROOT / "amicontrol" / "dags", Path(root) / "amicontrol" / "dags"
            )
            env = {
                **os.environ,
                "AIRFLOW_HOME": str(Path(root) / "airflow_home"),
                "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
            }
            # The copy must be the only place the DAG files can import from
            env.pop("PYTHONPATH", None)
            result = subprocess.run(
                [sys.executable, str(CHECK_SCRIPT), root],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=600,
            )
        self.assertEqual(0, result.returncode, result.stderr[-4000:])
        report = json.loads(result.stdout.strip().splitlines()[-1])

        self.assertEqual({}, report["import_errors"])
        dag_ids = report["dag_ids"]
        for org_id in ["org_a", "org_b", "org_c"]:
            self.assertIn(f"{org_id}-ami-meter-read-dag-manual", dag_ids)
            self.assertIn(f"{org_id}-ami-meter-read-dag-standard", dag_ids)
        self.assertIn("org_b-ami-meter-read-dag-lagged", dag_ids)
        self.assertIn(
            "org_a-ami-meter-read-dag-backfill-2026-01-01-2026-02-01", dag_ids
        )
        self.assertIn("event-resync", dag_ids)
        # Every factory main.py calls made its DAG: the per org ones above, plus the event
        # resync, data quality check, demo data and log cleanup DAGs
        self.assertEqual(12, len(dag_ids), dag_ids)
