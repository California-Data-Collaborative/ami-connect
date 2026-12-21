"""
Prints what is in progress on this Airflow server, from Airflow's own database: one line per
DAG that has something in progress, then the total on the last line.

What counts:
- DAG runs that are running or queued, on DAGs that still exist and are not paused. A run of
  a DAG that was removed can stay marked as running forever, and a run of a paused DAG does
  not move until someone unpauses it.
- Task instances that are running, queued or restarting, on DAGs that still exist, paused or
  not. This covers a task that is still executing on a DAG paused after its run started. A task
  of a DAG that was removed can stay marked as running forever, like its run.
"""

from collections import Counter

from airflow.models import DagModel, DagRun, TaskInstance
from airflow.utils.session import create_session

in_progress = Counter()
with create_session() as session:
    runs = (
        session.query(DagRun.dag_id)
        .join(DagModel, DagModel.dag_id == DagRun.dag_id)
        .filter(DagModel.is_active.is_(True))
        .filter(DagModel.is_paused.is_(False))
        .filter(DagRun.state.in_(["running", "queued"]))
    )
    for (dag_id,) in runs:
        in_progress[dag_id] += 1
    tasks = (
        session.query(TaskInstance.dag_id)
        .join(DagModel, DagModel.dag_id == TaskInstance.dag_id)
        .filter(DagModel.is_active.is_(True))
        .filter(TaskInstance.state.in_(["running", "queued", "restarting"]))
    )
    for (dag_id,) in tasks:
        in_progress[dag_id] += 1

for dag_id in sorted(in_progress):
    print(f"in progress: {dag_id}")
print(sum(in_progress.values()))
