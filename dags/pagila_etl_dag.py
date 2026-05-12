from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


def read_sql_file(path):
    with open(path, "r", encoding="utf-8") as f:
        return f.read()


with DAG(
    dag_id="pagila_transform_dag",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["pagila", "dw", "etl"],
) as dag:

    transform_dimension = SQLExecuteQueryOperator(
        task_id="transform_dimension",
        conn_id="dw_target",
        sql=read_sql_file("/opt/airflow/config/transform_dimension.conf"),
    )

    transform_fact = SQLExecuteQueryOperator(
        task_id="transform_fact",
        conn_id="dw_target",
        sql=read_sql_file("/opt/airflow/config/transform_fact.conf"),
    )

    transform_dimension >> transform_fact