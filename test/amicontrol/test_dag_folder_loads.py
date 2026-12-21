import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import yaml

from amiadapters.configuration.models import ConfiguredAMISourceTypes
from test.base_test_case import BaseTestCase

REPO_ROOT = Path(__file__).resolve().parents[2]
CHECK_SCRIPT = Path(__file__).with_name("dag_folder_check.py")

# Source types whose adapter is not in this repo
SOURCE_TYPES_FROM_ELSEWHERE = {"neptune"}

# What main.py builds from the test configuration: for each source a standard DAG and one per
# extra scheduled extract of its adapter, the first source's manual DAG, the configured
# backfill, and the four DAGs that do not belong to one org
EXPECTED_DAG_IDS = [
    "WATERTOWNWATERDISTRICT-demo-data-dag",
    "airflow-log-cleanup",
    "ami_data_quality_checks_dag",
    "cadc_hillsborough-ami-meter-read-dag-standard",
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
    every org's DAGs. This loads each file of the folder from a copy laid out the same way,
    in a process of its own as Airflow does, with a configuration that has one source of each
    type in this repo.

    Out of its reach: adapters loaded from outside this repo, package versions on the server
    that differ from the ones installed here, and the read of the configuration from
    Snowflake and AWS, which is replaced here by a read from YAML files.
    """

    # Show the whole difference when the DAG list changes
    maxDiff = None

    def test_dag_folder_loads_as_deployed(self):
        with (
            tempfile.TemporaryDirectory() as root,
            tempfile.TemporaryDirectory() as config_folder,
        ):
            shutil.copytree(REPO_ROOT / "amiadapters", Path(root) / "amiadapters")
            dags_folder = Path(root) / "amicontrol" / "dags"
            shutil.copytree(REPO_ROOT / "amicontrol" / "dags", dags_folder)
            # Kept outside the copy: the server has no configuration file among the code
            config_yaml, secrets_yaml = self._write_configuration(Path(config_folder))

            env = {
                **os.environ,
                "AIRFLOW_HOME": str(Path(config_folder) / "airflow_home"),
                # As on the server, where Airflow puts the DAG folder on the path
                "AIRFLOW__CORE__DAGS_FOLDER": str(dags_folder),
                # The adapters create AWS clients, which would look for credentials
                "AWS_EC2_METADATA_DISABLED": "true",
            }
            # The copy, not this checkout, is what the DAG files import from; and no AWS
            # profile of this machine decides whether the folder loads
            for name in ["PYTHONPATH", "AWS_PROFILE", "AMI_CONNECT__AWS_PROFILE"]:
                env.pop(name, None)

            errors = {}
            dag_ids = []
            for dag_file in sorted(p.name for p in dags_folder.glob("*.py")):
                command = [sys.executable, "-P", str(CHECK_SCRIPT), root, dag_file]
                if dag_file == "main.py":
                    command += [str(config_yaml), str(secrets_yaml)]
                result = subprocess.run(
                    command,
                    cwd=root,
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=120,
                )
                if result.returncode != 0:
                    errors[dag_file] = result.stderr[-4000:]
                    continue
                report = json.loads(result.stdout.strip().splitlines()[-1])
                errors.update(report["import_errors"])
                dag_ids += report["dag_ids"]

        if errors:
            self.fail(
                "The DAG folder did not load:\n\n"
                + "\n\n".join(f"{name}:\n{error}" for name, error in errors.items())
            )
        # Every DAG main.py builds from that configuration. A new or renamed DAG shows up
        # here as a difference: add it to the list.
        self.assertEqual(EXPECTED_DAG_IDS, sorted(dag_ids))

    def _write_configuration(self, folder: Path) -> tuple[Path, Path]:
        """
        The fixtures' configuration with one source of each type, written to folder.
        """
        config = yaml.safe_load(self.get_fixture_path("all-config.yaml").read_text())
        secrets = yaml.safe_load(self.get_fixture_path("all-secrets.yaml").read_text())
        # all-config.yaml has no Xylem Data Lake source: take it from that type's own fixture
        datalake_config = yaml.safe_load(
            self.get_fixture_path("xylem-datalake-config.yaml").read_text()
        )
        datalake_secrets = yaml.safe_load(
            self.get_fixture_path("xylem-datalake-secrets.yaml").read_text()
        )
        config["sources"] += datalake_config["sources"]
        secrets["sources"].update(datalake_secrets["sources"])
        # One source with a limit on days per run, so main.py builds a manual DAG too
        config["sources"][0]["max_extract_days"] = 21

        # A source type added to this repo has to be added here, or its adapter goes untested
        self.assertEqual(
            {t.value.type for t in ConfiguredAMISourceTypes}
            - SOURCE_TYPES_FROM_ELSEWHERE,
            {source["type"] for source in config["sources"]},
        )

        config_yaml = folder / "config.yaml"
        config_yaml.write_text(yaml.safe_dump(config))
        secrets_yaml = folder / "secrets.yaml"
        secrets_yaml.write_text(yaml.safe_dump(secrets))
        return config_yaml, secrets_yaml
