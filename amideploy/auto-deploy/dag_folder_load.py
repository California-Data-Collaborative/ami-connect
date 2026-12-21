"""
Loads a copy of the DAG folder inside the scheduler container. Between two marker lines it
prints each import error and then how many DAGs loaded. The exit status is 1 when a file
fails to import or no DAG loads.

Usage: python -P - <stage folder> < dag_folder_load.py
"""

import sys

from airflow.models.dagbag import DagBag

stage = sys.argv[1]
bag = DagBag(
    dag_folder=f"{stage}/amicontrol/dags",
    include_examples=False,
    read_dags_from_db=False,
)
print("=== DAG FOLDER LOAD ===")
for path, error in bag.import_errors.items():
    print(f"{path}:\n{error}")
print(f"{len(bag.dags)} DAGs load, {len(bag.import_errors)} file(s) fail to import")
print("=== END ===", flush=True)
sys.exit(1 if bag.import_errors or not bag.dags else 0)
