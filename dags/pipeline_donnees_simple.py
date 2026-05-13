import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import timedelta

with DAG(
    dag_id="pipeline_donnees_simple",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["data-pipeline"],
) as dag:

    extraction = BashOperator(
        task_id="extraction",
        bash_command="echo '1. Extraction des donnees'"
    )

    validation = BashOperator(
        task_id="validation",
        bash_command="echo '2. Validation des donnees'"
    )

    transformation = BashOperator(
        task_id="transformation",
        bash_command="echo '3. Transformation des donnees'"
    )

    chargement = BashOperator(
        task_id="chargement",
        bash_command="echo '4. Chargement des resultats'"
    )

    rapport = BashOperator(
        task_id="rapport_final",
        bash_command="echo '5. Generation du rapport final'"
    )

    extraction >> validation >> transformation >> chargement >> rapport