# Pipeline E-commerce — Airflow, Jenkins, MongoDB, Docker

> Projet réalisé dans le cadre de mon apprentissage — 2025/2026  
> Clément Ferry MAMA, Etudiant en Data Engineering

---

## Contexte métier

Une entreprise de commerce électronique souhaitait moderniser son système d'analyse
des ventes. Les données étaient exportées manuellement sous forme de fichiers CSV,
ce qui engendrait des erreurs humaines, des indicateurs tardifs et une absence de
traçabilité.

Ce projet met en place une plateforme automatisée permettant de collecter, transformer,
analyser et stocker les données de ventes afin de produire des indicateurs décisionnels
fiables et historisés.

---

## Architecture technique

Développeur
│
▼
GitHub (versionnement du code)
│
▼
Jenkins (CI/CD)
 ├── Tests Python (pytest)
├── Validation DAG Airflow
├── Déploiement DAG
└── Trigger DAG
│
▼
Apache Airflow (orchestration)
   ├── FileSensor (attente du CSV)
├── Contrôle qualité des données
├── BranchPythonOperator (aiguillage)
  ├── Calcul des KPIs
├── Génération du rapport
└── Stockage MongoDB
│
▼
MongoDB (stockage des métriques)

---

## Stack technique

| Outil | Rôle | Version |
|---|---|---|
| Apache Airflow | Orchestration du pipeline | 2.8.1 |
| Jenkins | Intégration et déploiement continus | LTS |
| MongoDB | Stockage des métriques | 6.0 |
| PostgreSQL | Base de données interne Airflow | 15 |
| Docker | Conteneurisation des services | - |
| pandas | Manipulation et analyse des données | 2.1.4 |
| pymongo | Connexion Python → MongoDB | 4.6.1 |
| pytest | Tests unitaires automatisés | 7.4.4 |

---

## Structure du projet

airflow-ecommerce-project/
│
├── dags/
│   └── ecommerce_sales_pipeline.py   # DAG Airflow principal
│
├── tests/
│   └── test_pipeline.py              # Tests unitaires pytest
│
├── data/
│   └── dataset.csv                   # Dataset e-commerce (non versionné)
│
├── scripts/
│   └── check_mongodb.py              # Vérification des données MongoDB
│
├── docker/                           # Fichiers Docker additionnels
│
├── Jenkinsfile                       # Pipeline CI/CD Jenkins
├── docker-compose.yml                # Orchestration des conteneurs Docker
├── requirements.txt                  # Dépendances Python
└── README.md                         # Documentation du projet

---

## Dataset utilisé

**Olist Brazilian E-Commerce Dataset**  
Source : [Kaggle — Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

Le dataset contient plus de 100 000 commandes réelles avec :
- clients et identifiants uniques
- commandes et dates de transaction
- produits, quantités et prix unitaires
- paiements et montants totaux
- régions et localisations des clients
- évaluations clients

---

## KPIs calculés

Le pipeline calcule automatiquement les indicateurs suivants :

- Nombre total de commandes
- Nombre de clients uniques
- Chiffre d'affaires total
- Panier moyen
- Top 10 des produits les plus vendus
- Chiffre d'affaires par région
- Chiffre d'affaires par catégorie
- Évolution des ventes par mois
- Nombre de lignes valides / invalides

---

## Règles de gestion métier

- Une ligne avec un montant négatif est rejetée
- Une quantité nulle ou négative est considérée invalide
- Si le fichier est vide, le workflow s'arrête proprement
- Les lignes invalides sont isolées dans `data/errors.csv`
- Chaque exécution est historisée dans MongoDB
- Le statut du traitement est enregistré : `success`, `failed` ou `partial`

---

## Lancement du projet

### 1. Cloner le dépôt

```bash
git clone https://github.com/clementmamapro-creator/airflow-ecommerce-project.git
cd airflow-ecommerce-project
```

### 2. Démarrer les conteneurs Docker

```bash
docker-compose up -d
```

### 3. Accéder aux interfaces

| Service | URL | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| Jenkins | http://localhost:82 | admin / (défini à l'install) |
| MongoDB | mongodb://localhost:27017 | - |

### 4. Placer le dataset

Télécharger le dataset Olist depuis Kaggle et placer le fichier dans :
data/dataset.csv

### 5. Lancer les tests manuellement

```bash
pip install -r requirements.txt
pytest tests/test_pipeline.py -v
```

---

## Structure du DAG Airflow

wait_for_file
│
▼
check_file
│
▼
control_quality
│
▼
branch_on_quality
├── (lignes valides)──► load_data ──► calculate_kpis ──► generate_report ──► store_in_mongodb
└── (aucune ligne valide)──► stop_pipeline

---

## Document MongoDB — Exemple

```json
{
  "execution_date": "2026-06-01",
  "dag_id": "ecommerce_sales_pipeline",
  "dataset": "olist",
  "source_file": "/opt/airflow/data/dataset.csv",
  "status": "success",
  "global_metrics": {
    "nb_commandes": 105000,
    "nb_clients": 99441,
    "chiffre_affaires": 12500000,
    "panier_moyen": 119.04
  },
  "quality": {
    "valid_rows": 100000,
    "invalid_rows": 500,
    "error_file": "errors.csv"
  }
}
```

---

## Difficultés rencontrées

- Configuration du réseau Docker entre Jenkins et Airflow
- Gestion des XComs pour transmettre des DataFrames volumineux
- Synchronisation entre le FileSensor et le dépôt du CSV
- Paramétrage du port Jenkins (82) pour éviter les conflits

---

## Auteur

**Clément Ferry MAMA, Etudiant en Data Engineering**  
Master M2 Data Engineering  
GitHub : [github.com/clementmamapro-creator](https://github.com/clementmamapro-creator)  

---

*Projet réalisé dans le cadre de mon apprentissage — 2025/2026*