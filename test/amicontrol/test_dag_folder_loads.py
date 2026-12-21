import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import yaml

from test.base_test_case import BaseTestCase

REPO_ROOT = Path(__file__).resolve().parents[2]
CHECK_SCRIPT = Path(__file__).with_name("dag_folder_check.py")

# What main.py builds from test/fixtures/all-config.yaml: for each source a standard DAG and
# one per extra scheduled extract of its adapter, the first source's manual DAG, the
# configured backfill, and the four DAGs that do not belong to one org
EXPECTED_DAG_IDS = [
    "WATERTOWNWATERDISTRICT-demo-data-dag",
    "airflow-log-cleanup",
    "ami_data_quality_checks_dag",
    "event-resync",
    "my_aclara_utility-ami-meter-read-dag-backfill-2023-01-01-2025-07-05",
    "my_aclara_utility-ami-meter-read-dag-standard",
    "my_beacon_utility-ami-meter-read-dag-half-year-lagged",
    "my_beacon_utility-ami-meter-read-dag-lagged",
    "my_beacon_utility-ami-meter-read-dag-manual",
    "my_beacon_utility-ami-meter-read-dag-standard",
    "my_itron_roseville_utility-ami-meter-read-dag-standard",
    "my_metersense_utility-ami-meter-read-dag-lagged",
    "my_metersense_utility-ami-meter-read-dag-standard",
    "my_sentryx_utility-ami-meter-read-dag-standard",
    "my_subeca_utility-ami-meter-read-dag-standard",
    "my_xylem_moulton_niguel_utility-ami-meter-read-dag-lagged",
    "my_xylem_moulton_niguel_utility-ami-meter-read-dag-standard",
    "my_xylem_sensus_utility-ami-meter-read-dag-standard",
]


class TestDagFolderLoads(BaseTestCase):
    """
    The Airflow server mounts only amicontrol/dags and amiadapters. A file there that fails to
    import on the server, e.g. because it imports a module from elsewhere in the repo, removes
    every org's DAGs. This loads the folder from a copy laid out the same way, with a
    configuration that has one source of each type.

    Out of its reach: adapters loaded from outside this repo, and package versions on the
    server that differ from the ones installed here.
    """

    # Show the whole difference when the DAG list changes
    maxDiff = None

    def test_dag_folder_loads_as_deployed(self):
        with tempfile.TemporaryDirectory() as root:
            shutil.copytree(REPO_ROOT / "amiadapters", Path(root) / "amiadapters")
            dags_folder = Path(root) / "amicontrol" / "dags"
            shutil.copytree(REPO_ROOT / "amicontrol" / "dags", dags_folder)

            # One source with a limit on days per run, so main.py builds a manual DAG too
            config = yaml.safe_load(
                self.get_fixture_path("all-config.yaml").read_text()
            )
            config["sources"][0]["max_extract_days"] = 21
            config_yaml = Path(root) / "config.yaml"
            config_yaml.write_text(yaml.safe_dump(config))

            env = {
                **os.environ,
                "AIRFLOW_HOME": str(Path(root) / "airflow_home"),
                # As on the server, where Airflow puts the DAG folder on the path
                "AIRFLOW__CORE__DAGS_FOLDER": str(dags_folder),
            }
            # The copy, not this checkout, is what the DAG files import from
            env.pop("PYTHONPATH", None)
            result = subprocess.run(
                [
                    sys.executable,
                    "-P",
                    str(CHECK_SCRIPT),
                    root,
                    str(config_yaml),
                    str(self.get_fixture_path("all-secrets.yaml")),
                ],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
            )
        self.assertEqual(0, result.returncode, result.stderr[-4000:])
        report = json.loads(result.stdout.strip().splitlines()[-1])

        errors = report["import_errors"]
        if errors:
            self.fail(
                "The DAG folder did not load:\n\n"
                + "\n\n".join(f"{name}:\n{error}" for name, error in errors.items())
            )
        # Every DAG main.py builds from that configuration. A new or renamed DAG shows up
        # here as a difference: add it to the list.
        self.assertEqual(EXPECTED_DAG_IDS, report["dag_ids"])
