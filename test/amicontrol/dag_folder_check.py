"""
Loads the DAG folder from a copy laid out like the Airflow server (only amicontrol/dags and
amiadapters) and prints one line of JSON: the import errors and the DAG ids.

Run by test_dag_folder_loads.py in its own process, with the copy first on the path. The
configuration is a real AMIAdapterConfiguration built from YAML files, so main.py runs the
same adapter and configuration code it runs on the server; only the Snowflake connection is
replaced. No Snowflake, no AWS.

Usage: dag_folder_check.py <copy root> <config yaml> <secrets yaml>
"""

import json
import sys
from unittest.mock import MagicMock, patch

root, config_yaml, secrets_yaml = sys.argv[1:4]
sys.path[:0] = [root, f"{root}/amicontrol"]

from airflow.models.dagbag import DagBag
from airflow.serialization.serialized_objects import SerializedDAG

# main.py imports amiadapters.config before any other amiadapters module; keep that order
# here, so an import cycle that only breaks in that order breaks this too
from amiadapters.config import AMIAdapterConfiguration
from amiadapters.configuration.models import ConfiguredStorageSink

configuration = AMIAdapterConfiguration.from_yaml(config_yaml, secrets_yaml)

with (
    patch.object(AMIAdapterConfiguration, "from_database", return_value=configuration),
    patch.object(ConfiguredStorageSink, "connection", return_value=MagicMock()),
):
    bag = DagBag(
        dag_folder=f"{root}/amicontrol/dags",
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
