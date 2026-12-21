"""
Loads the DAG folder from a copy laid out like the Airflow server (only amicontrol/dags and
amiadapters on the path) and prints one line of JSON: the import errors and the DAG ids.

Run by test_dag_folder_loads.py in its own process, so the copy is the only code it can import.
The configuration comes from fakes: no Snowflake, no AWS.
"""

from datetime import datetime, timedelta
import json
import sys
from unittest.mock import MagicMock

root = sys.argv[1]
sys.path[:0] = [root, f"{root}/amicontrol"]

from airflow.models.dagbag import DagBag
from airflow.serialization.serialized_objects import SerializedDAG

from amiadapters.adapters.base import ScheduledExtract
import amiadapters.config
import amiadapters.configuration.env
from amiadapters.configuration.models import BackfillConfiguration
from amiadapters.storage.snowflake import SnowflakeStorageSink

ORG_IDS = ["org_a", "org_b", "org_c"]


class FakeAdapter:
    def __init__(self, org_id: str, lagged: bool):
        self.org_id = org_id
        self.max_extract_days = 7
        self.storage_sinks = [MagicMock(spec=SnowflakeStorageSink)]
        self._lagged = lagged

    def name(self) -> str:
        return f"fake-{self.org_id}"

    def scheduled_extracts(self) -> list:
        extracts = [ScheduledExtract()]
        if self._lagged:
            extracts.append(
                ScheduledExtract(
                    name="lagged", lag=timedelta(days=7), schedule_crontab="0 10 * * *"
                )
            )
        return extracts


class FakeConfiguration:
    def adapters(self) -> list:
        return [FakeAdapter(org_id, lagged=org_id == "org_b") for org_id in ORG_IDS]

    def backfills(self) -> list:
        return [
            BackfillConfiguration(
                org_id="org_a",
                start_date=datetime(2026, 1, 1),
                end_date=datetime(2026, 2, 1),
                interval_days="2",
                schedule="15 * * * *",
            )
        ]

    def on_failure_sns_notifier(self):
        return None

    def sinks(self) -> list:
        check = MagicMock()
        check.name.return_value = "fake-check"
        sink = MagicMock()
        sink.type = "snowflake"
        sink.checks.return_value = [check]
        return [sink]

    def should_run_post_processor(self) -> bool:
        return True


amiadapters.configuration.env.set_global_aws_region = lambda region: None
amiadapters.config.AMIAdapterConfiguration.from_database = classmethod(
    lambda cls: FakeConfiguration()
)

bag = DagBag(
    dag_folder=f"{root}/amicontrol/dags",
    include_examples=False,
    read_dags_from_db=False,
)
errors = dict(bag.import_errors)
for dag_id, dag in bag.dags.items():
    try:
        SerializedDAG.validate_schema(SerializedDAG.to_dict(dag))
    except Exception as e:
        errors[dag_id] = f"does not serialize: {e}"

print(json.dumps({"import_errors": errors, "dag_ids": sorted(bag.dags)}))
