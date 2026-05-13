import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="pipeline_parallele",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["parallelisme"],
) as dag:

    extraction = BashOperator(
        task_id="extraction", 
        bash_command="echo 'Extraction'"
        )
    validation = BashOperator(
        task_id="validation", 
        bash_command="echo 'Validation'"
        )
    traitement_ville = BashOperator(
        task_id="traitement_par_ville", 
        bash_command="echo 'Calcul par ville'"
        )
    traitement_produit = BashOperator(
        task_id="traitement_par_produit", 
        bash_command="echo 'Calcul par produit'"
        )
    rapport = BashOperator(
        task_id="rapport_final", 
        bash_command="echo 'Rapport final'"
        )

    extraction >> validation
    validation >> [traitement_ville, traitement_produit]
    [traitement_ville, traitement_produit] >> rapport