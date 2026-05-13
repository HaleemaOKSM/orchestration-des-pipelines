# Atelier Apache Airflow
### Orchestration des Pipelines Big Data · Filière II-BDDC · Module Big Data

---

## Vue d'ensemble

Cet atelier introduit **Apache Airflow** comme outil d'orchestration de workflows dans une architecture Big Data. En utilisant Docker et Docker Compose, vous allez installer Airflow, créer des pipelines sous forme de DAGs et les exécuter depuis l'interface Web.

```
Sources → Data Lake → Traitement → Data Warehouse → Dashboard
              ↑ orchestré par Apache Airflow ↑
```

---


##  Prérequis

| Outil | Version recommandée |
|---|---|
| Docker Desktop | Dernière version stable |
| Docker Compose | Inclus avec Docker Desktop |
| Éditeur de code | VS Code ou équivalent |
| Navigateur Web | Chrome, Firefox, Edge |
| RAM disponible | ≥ 4 Go |

---

##  Installation et démarrage

### 1. Cloner / créer le dossier de travail

```bash
mkdir atelier-airflow
cd atelier-airflow
mkdir cloner
```

### 2. Initialiser Airflow

```bash
docker compose run airflow-webserver airflow db init
```

### 3. Créer l'utilisateur admin

```bash
docker compose run airflow-webserver airflow users create \
  --username airflow \
  --password airflow \
  --firstname Airflow \
  --lastname Admin \
  --role Admin \
  --email admin@airflow.local
```

### 4. Lancer Airflow

```bash
docker compose up -d
```

### 5. Vérifier que les conteneurs sont actifs

```bash
docker ps
```

Vous devez voir **3 conteneurs** actifs : `postgres`, `airflow-webserver`, `airflow-scheduler`.

### 6. Accéder à l'interface Web

Ouvrez votre navigateur : **http://localhost:8080**

| Identifiant | Valeur |
|---|---|
| Utilisateur | `airflow` |
| Mot de passe | `airflow` |

---

## DAGs de l'atelier

### DAG 1 : Premier pipeline (`mon_premier_dag.py`)

Pipeline de 3 tâches séquentielles pour comprendre la logique d'Airflow.

```
début → traitement → fin
```
<img width="1526" height="445" alt="Screenshot 2026-05-13 220926" src="https://github.com/user-attachments/assets/34d3edde-8b6c-449e-b707-39ab0f6511ec" />

---

### DAG 2 : Pipeline de données (`pipeline_donnees_simple.py`)

Simulation d'un pipeline Big Data classique en 5 étapes.

```
extraction → validation → transformation → chargement → rapport_final
```

| Tâche | Rôle |
|---|---|
| `extraction` | Récupérer les données depuis une source |
| `validation` | Vérifier disponibilité et cohérence |
| `transformation` | Nettoyer et transformer |
| `chargement` | Stocker dans une base ou Data Lake |
| `rapport_final` | Générer le résumé ou alimenter le dashboard |

<img width="1821" height="442" alt="Screenshot 2026-05-13 221055" src="https://github.com/user-attachments/assets/a79227ec-b2ba-476b-a773-5b107d61e8d2" />


> **Planification automatique** : remplacer `schedule=None` par `schedule="@daily"` pour une exécution quotidienne.

---

### DAG 3 : Pipeline parallèle (`pipeline_parallele.py`)

Démonstration des dépendances parallèles.

```
extraction → validation → traitement_par_ville  ↘
                        → traitement_par_produit → rapport_final
```

```python
extraction >> validation
validation >> [traitement_ville, traitement_produit]
[traitement_ville, traitement_produit] >> rapport
```
<img width="1788" height="545" alt="Screenshot 2026-05-13 221132" src="https://github.com/user-attachments/assets/ee503c33-7b0f-4c21-b6e2-59c5d5d659fe" />

---

### DAG 4 : Mini-projet inscriptions (`pipeline_inscription_etudiants.py`)

Pipeline complet simulant la gestion des inscriptions étudiantes avec traitements parallèles.

```
reception_fichier → validation_fichier → nettoyage_donnees → affectation_groupes    ↘
                                                           → generation_statistiques → rapport_final
```
<img width="1835" height="699" alt="Screenshot 2026-05-13 221249" src="https://github.com/user-attachments/assets/189c2cd9-f834-4227-87b6-62986cbf156f" />

---

##  Options de planification

| Paramètre | Fréquence |
|---|---|
| `None` | Manuel uniquement |
| `"@hourly"` | Toutes les heures |
| `"@daily"` | Tous les jours à minuit |
| `"@weekly"` | Toutes les semaines |
| `"0 2 * * *"` | Tous les jours à 2h00 (CRON) |

---

##  Retries automatiques

```python
from datetime import timedelta

with DAG(
    dag_id="mon_dag",
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    ...
) as dag:
```

Airflow relancera automatiquement toute tâche échouée jusqu'à 2 fois avec 1 minute d'attente.

---

##  Tester une erreur volontaire

Pour comprendre le comportement d'Airflow en cas d'échec, modifier temporairement une tâche :

```python
validation = BashOperator(
    task_id="validation",
    bash_command="exit 1"   # provoque une erreur
)
```

Observer dans la vue Graph : la tâche passe en rouge, et toutes les tâches suivantes restent grises (`upstream_failed`).
<img width="1906" height="716" alt="Screenshot 2026-05-13 210853" src="https://github.com/user-attachments/assets/243f7f5f-9ea8-4fd8-87bf-5442051745f8" />

---

## Commandes utiles

| Commande | Rôle |
|---|---|
| `docker compose up -d` | Lancer Airflow en arrière-plan |
| `docker compose down` | Arrêter Airflow |
| `docker ps` | Voir les conteneurs actifs |
| `docker compose logs airflow-scheduler` | Logs du scheduler |
| `docker compose run airflow-webserver airflow dags list` | Lister les DAGs |
| `docker compose run airflow-webserver airflow tasks list mon_premier_dag` | Lister les tâches d'un DAG |
| `docker compose down --volumes --remove-orphans` | Supprimer l'environnement complet |

---

##  Concepts clés

| Terme | Définition |
|---|---|
| **DAG** | Directed Acyclic Graph — graphe orienté sans cycle représentant un pipeline |
| **Task** | Étape individuelle dans un pipeline Airflow |
| **Operator** | Modèle de tâche (`BashOperator`, `PythonOperator`, `EmptyOperator`...) |
| **Scheduler** | Composant qui décide quand les DAGs et tâches doivent s'exécuter |
| **Worker** | Composant qui exécute réellement les tâches |
| **Web UI** | Interface Web de supervision accessible sur `http://localhost:8080` |
| **Catchup** | Mécanisme de rattrapage des exécutions passées manquées |
| **Retries** | Nombre de tentatives automatiques en cas d'échec |

---


##  Remarque importante

> Apache Airflow **ne remplace pas** les outils Big Data (Spark, Hadoop, Hive…).  
> Son rôle est de les **coordonner** dans un pipeline cohérent et automatisé.  
> Airflow = **chef d'orchestre** des workflows.
