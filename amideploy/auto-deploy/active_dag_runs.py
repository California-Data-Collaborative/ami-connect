"""
Prints how many DAG runs are running or queued, from Airflow's own database.

Only runs of DAGs that still exist count: a run of a DAG that was removed can stay marked
as running forever.
"""

from airflow.models import DagModel, DagRun
from airflow.utils.session import create_session

with create_session() as session:
    print(
        session.query(DagRun)
        .join(DagModel, DagModel.dag_id == DagRun.dag_id)
        .filter(DagModel.is_active.is_(True))
        .filter(DagRun.state.in_(["running", "queued"]))
        .count()
    )
