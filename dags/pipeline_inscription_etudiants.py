import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="pipeline_inscription_etudiants",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["mini-projet"],
) as dag:

    reception = BashOperator(
        task_id="reception_fichier", 
        bash_command="echo 'Réception du fichier étudiants'"
        )
    validation = BashOperator(
        task_id="validation_fichier", 
        bash_command="echo 'Validation du fichier'"
        )
    nettoyage = BashOperator(
        task_id="nettoyage_donnees", 
        bash_command="echo 'Nettoyage des données'"
        )

    affectation = BashOperator(
        task_id="affectation_groupes", 
        bash_command="echo 'Affectation aux groupes'"
        )
    statistiques = BashOperator(
        task_id="generation_statistiques", 
        bash_command="echo 'Génération des statistiques'"
        )

    rapport = BashOperator(
        task_id="rapport_final", 
        bash_command="echo 'Rapport final généré'"
        )

    reception >> validation >> nettoyage
    nettoyage >> [affectation, statistiques]
    [affectation, statistiques] >> rapport