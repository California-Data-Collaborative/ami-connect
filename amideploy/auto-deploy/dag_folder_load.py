"""
Loads a DAG folder inside the scheduler container, the way the scheduler does, and writes
nothing to Airflow's database. Between two marker lines it prints each error and then how
many DAGs loaded. A DAG that loads and does not serialize counts as an error, because the
scheduler records it as one. So does a module of this repository that was loaded from outside
<root>: the live version is also on the path, and a staged copy must not borrow from it.

The exit status is 0 when the folder loads, and 1 when a file fails to import, a DAG does not
serialize, a module came from outside <root> or no DAG loads. Any other status means the
check itself did not finish.

Usage: python -P - <root> < dag_folder_load.py
<root> holds amicontrol/dags and amiadapters: a staged copy, or /opt/airflow for the live one.
"""

import sys

from airflow.models.dagbag import DagBag
from airflow.serialization.serialized_objects import SerializedDAG

root = sys.argv[1]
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
for name, module in sorted(sys.modules.items()):
    path = getattr(module, "__file__", None) or ""
    if name.split(".")[0] in ("amiadapters", "amicontrol", "dags") and path:
        if not path.startswith(f"{root}/"):
            errors[name] = f"was loaded from {path}, not from {root}"

print("=== DAG FOLDER LOAD ===")
for where, error in errors.items():
    print(f"{where}:\n{error}")
print(f"{len(bag.dags)} DAGs load, {len(errors)} error(s)")
print("=== END ===", flush=True)
sys.exit(1 if errors or not bag.dags else 0)
