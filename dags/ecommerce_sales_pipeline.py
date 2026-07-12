from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule
import pandas as pd
import pymongo
import os
import json

# ============================================================
# CONFIGURATION GLOBALE
# ============================================================

# Chemin vers le fichier CSV dans le conteneur Airflow
FILE_PATH = '/opt/airflow/data/dataset.csv'

# Connexion MongoDB
MONGO_URI = 'mongodb://mongodb:27017'
DB_NAME = 'ecommerce_analytics'
COLLECTION_NAME = 'sales_metrics'

# Arguments par défaut du DAG
default_args = {
    'owner': 'clement',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# ============================================================
# DÉFINITION DU DAG
# ============================================================

dag = DAG(
    dag_id='ecommerce_sales_pipeline',
    default_args=default_args,
    description='Pipeline e-commerce : extraction, transformation, KPIs, stockage MongoDB',
    schedule_interval='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['ecommerce', 'pipeline', 'kpi'],
)

# ============================================================
# TÂCHE 1 : ATTENDRE LE FICHIER CSV (FileSensor)
# ============================================================

wait_for_file = FileSensor(
    task_id='wait_for_file',
    filepath=FILE_PATH,
    poke_interval=30,
    timeout=300,
    dag=dag,
)

# ============================================================
# TÂCHE 2 : VÉRIFIER L'EXISTENCE ET LA VALIDITÉ DU FICHIER
# ============================================================

def check_file(**kwargs):
    """Vérifie que le fichier existe et n'est pas vide."""
    if not os.path.exists(FILE_PATH):
        raise FileNotFoundError(f"Fichier introuvable : {FILE_PATH}")
    if os.path.getsize(FILE_PATH) == 0:
        raise ValueError("Le fichier CSV est vide.")
    print(f"Fichier détecté et non vide : {FILE_PATH}")

check_file_task = PythonOperator(
    task_id='check_file',
    python_callable=check_file,
    dag=dag,
)

# ============================================================
# TÂCHE 3 : CONTRÔLE QUALITÉ DES DONNÉES
# ============================================================

def control_quality(**kwargs):
    """Vérifie la qualité des données et isole les lignes invalides."""
    df = pd.read_csv(FILE_PATH)

    # Lignes invalides : montant négatif ou quantité nulle/négative
    invalid = df[
        (df['Montant'] < 0) |
        (df['Quantité'] <= 0)
    ]

    valid = df.drop(invalid.index)

    # Sauvegarde des erreurs dans un fichier séparé
    error_path = '/opt/airflow/data/errors.csv'
    invalid.to_csv(error_path, index=False)

    print(f"Lignes valides : {len(valid)}")
    print(f"Lignes invalides : {len(invalid)}")

    # Transmission des métriques qualité via XCom
    kwargs['ti'].xcom_push(key='valid_rows', value=len(valid))
    kwargs['ti'].xcom_push(key='invalid_rows', value=len(invalid))
    kwargs['ti'].xcom_push(key='error_file', value=error_path)

control_quality_task = PythonOperator(
    task_id='control_quality',
    python_callable=control_quality,
    provide_context=True,
    dag=dag,
)

# ============================================================
# TÂCHE 4 : BRANCHEMENT (fichier valide ou non ?)
# ============================================================

def branch_on_quality(**kwargs):
    """Choisit le chemin d'exécution selon la qualité des données."""
    valid_rows = kwargs['ti'].xcom_pull(key='valid_rows', task_ids='control_quality')
    if valid_rows > 0:
        return 'load_data'
    else:
        return 'stop_pipeline'

branch_task = BranchPythonOperator(
    task_id='branch_on_quality',
    python_callable=branch_on_quality,
    provide_context=True,
    dag=dag,
)

# Tâche d'arrêt propre si aucune ligne valide
stop_pipeline = DummyOperator(
    task_id='stop_pipeline',
    dag=dag,
)

# ============================================================
# TÂCHE 5 : CHARGEMENT DES DONNÉES
# ============================================================

def load_data(**kwargs):
    """Charge les données valides en mémoire."""
    df = pd.read_csv(FILE_PATH)
    df = df[
        (df['Montant'] >= 0) &
        (df['Quantité'] > 0)
    ]
    # Transmission du dataset via XCom (converti en JSON)
    kwargs['ti'].xcom_push(key='dataset', value=df.to_json())
    print(f"Données chargées : {len(df)} lignes")

load_data_task = PythonOperator(
    task_id='load_data',
    python_callable=load_data,
    provide_context=True,
    dag=dag,
)

# ============================================================
# TÂCHE 6 : CALCUL DES KPIs