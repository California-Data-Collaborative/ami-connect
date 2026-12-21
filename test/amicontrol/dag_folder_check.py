"""
Loads one file of the DAG folder from a copy laid out like the Airflow server (only
amicontrol/dags and amiadapters) and prints one line of JSON: the import errors and the DAG
ids.

Run by test_dag_folder_loads.py once per file, each time in its own process, as Airflow
parses each file in its own process: nothing from this repo is imported before the file is.
The one exception is main.py, which needs a configuration. It gets a real
AMIAdapterConfiguration, so it runs the same adapter and configuration code it runs on the
server, with two things replaced: the configuration is read from YAML files where the server
reads it from Snowflake and AWS, and the Snowflake connection is a stand-in. No Snowflake,
no AWS.

Usage: dag_folder_check.py <copy root> <file in amicontrol/dags> [<config yaml> <secrets yaml>]
"""

from contextlib import ExitStack
import json
import sys
from unittest.mock import MagicMock, patch

root, dag_file = sys.argv[1:3]
sys.path[:0] = [root, f"{root}/amicontrol"]

from airflow.models.dagbag import DagBag
from airflow.serialization.serialized_objects import SerializedDAG

with ExitStack() as patches:
    if len(sys.argv) > 3:
        config_yaml, secrets_yaml = sys.argv[3:5]
        # main.py's own first import from this repo, so the order of imports stays the same
        from amiadapters.config import AMIAdapterConfiguration
        from amiadapters.configuration.models import ConfiguredStorageSink

        configuration = AMIAdapterConfiguration.from_yaml(config_yaml, secrets_yaml)
        patches.enter_context(
            patch.object(
                AMIAdapterConfiguration, "from_database", return_value=configuration
            )
        )
        patches.enter_context(
            patch.object(ConfiguredStorageSink, "connection", return_value=MagicMock())
        )
    bag = DagBag(
        dag_folder=f"{root}/amicontrol/dags/{dag_file}",
        include_examples=False,
        read_dags_from_db=False,
    )

errors = dict(bag.import_errors)
for dag_id, dag in bag.dags.items():
    try:
        SerializedDAG.from_dict(SerializedDAG.to_dict(dag))
    except Exception as e:
        errors[dag_id] = f"does not serialize: {e!r}"

print(json.dumps({"import_errors": errors, "dag_ids": sorted(bag.dags)}))
