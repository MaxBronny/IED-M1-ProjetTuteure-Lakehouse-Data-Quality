# Lakehouse Bronze/Silver/Gold + Data Quality as Code

Projet tuteuré Master 1 Big Data — mise en œuvre d'un Lakehouse multi-couches
(Bronze / Silver / Gold) alimenté par trois sources hétérogènes (CSV, JSON,
Parquet) et gouverné par des contrats de données et des tests de qualité
versionnés avec le code.

## Stack

- **Ingestion / orchestration** : Airflow, Spark (PySpark)
- **Stockage** : MinIO (S3-compatible), Delta Lake
- **Qualité** : Great Expectations, contrats YAML
- **Dataviz** : Superset
- **Infrastructure** : Docker Compose

## Structure du dépôt

```
lakehouse-data-quality/
├── airflow/                 # DAGs et plugins Airflow
│   ├── dags/
│   └── plugins/
├── spark/                   # Jobs PySpark Bronze/Silver/Gold
│   ├── jobs/
│   └── conf/
├── contracts/               # Contrats de données par source (YAML)
├── great_expectations/      # Suites d'expectations et checkpoints
│   ├── expectations/
│   └── checkpoints/
├── scripts/                 # Scripts utilitaires
│   ├── generate_data.py     # Génère 3 sources à partir des CSV Olist
│   ├── requirements.txt
│   ├── init_minio.sh        # (à venir) bootstrap MinIO
│   └── inject_corruptions.py# (à venir) injection de corruptions
├── superset/                # Dashboards exportés
│   └── dashboards/
├── tests/                   # Tests Pytest (contrats, quality gates)
├── docs/
│   ├── cahier_des_charges/
│   └── documentation_technique/
└── data/
    ├── initial/             # Fichiers Olist bruts
    │   ├── source_a/        # CSV (orders, items, payments, customers)
    │   ├── source_b/        # (vide — entièrement synthétique)
    │   └── source_c/        # CSV (products + traduction)
    └── generated/           # Sortie de generate_data.py (gitignored)
        ├── source_a/        # CSV transactions journaliers
        ├── source_b/        # JSONL événements journaliers
        └── source_c/        # Parquet produits mensuels
```

## Démarrage rapide

```bash
# 1. Créer l'environnement Python
python3 -m venv .venv
.venv/bin/pip install -r scripts/requirements.txt

# 2. Générer les données Bronze-ready
.venv/bin/python scripts/generate_data.py --scale 1 --seed 42
```

Le paramètre `--scale` contrôle le facteur d'augmentation
(`1` ≈ 430 Mo, `20` ≈ 8.5 Go).
