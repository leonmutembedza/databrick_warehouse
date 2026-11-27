from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator

SOURCES = ("bidmc", "butppg", "vitaldb", "circor", "icbhi", "nih_cxr14")
CLI = "PYTHONPATH=/opt/thesis-ingest/src python -m thesis_ingest"


def source_is_selected(source: str, **context: object) -> bool:
    """Keep only the requested source branch active for a dashboard-triggered run."""
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    requested = conf.get("dataset")
    return requested in (None, "all", source)


with DAG("thesis_ingestion", start_date=datetime(2024, 1, 1), schedule=None, catchup=False, max_active_tasks=2) as dag:
    for source in SOURCES:
        is_selected = ShortCircuitOperator(
            task_id=f"select_{source}",
            python_callable=source_is_selected,
            op_kwargs={"source": source},
        )
        ingest = BashOperator(task_id=f"ingest_{source}", bash_command=f"{CLI} run {source}", retries=2)
        silver = BashOperator(task_id=f"silver_{source}", bash_command=f"{CLI} process-silver {source}", retries=2)
        gold = BashOperator(task_id=f"gold_{source}", bash_command=f"{CLI} process-gold {source}", retries=2)
        is_selected >> ingest >> silver >> gold
