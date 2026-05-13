import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="mon_premier_dag",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["initiation"],
) as dag:

    debut = BashOperator(
        task_id="debut",
        bash_command="echo 'Debut du pipeline'"
    )

    traitement = BashOperator(
        task_id="traitement",
        bash_command="echo 'Traitement en cours...' && sleep 5"
    )

    fin = BashOperator(
        task_id="fin",
        bash_command="echo 'Fin du pipeline'"
    )

    debut >> traitement >> fin