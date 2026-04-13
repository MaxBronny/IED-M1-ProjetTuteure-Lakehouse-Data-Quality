# Lakehouse Bronze/Silver/Gold + Data Quality as Code

Projet tuteuré Master 1 Informatique, spécialité Big Data — Université Paris 8.

MVP de plateforme Big Data reposant sur une architecture Lakehouse en trois
couches (Bronze / Silver / Gold) sur stockage objet local, avec contrats de
données et tests de qualité « as code » capables de bloquer le pipeline
(quality gates) en cas de non-conformité.

## Stack

- **Stockage objet** : MinIO (S3-compatible)
- **Traitement** : Apache Spark (standalone, master + worker)
- **Orchestration** : Apache Airflow (LocalExecutor)
- **Métadonnées** : PostgreSQL 15
- **Qualité** : Great Expectations + contrats YAML
- **Restitution** : Apache Superset
- **Infrastructure** : Docker Compose

## Prérequis

- Linux (testé sur Ubuntu 24.04) ou macOS
- Docker Engine 24+ et Docker Compose v2
- `make`, `curl`, `git`
- ~10 Go d'espace disque libre (images Docker + volumes)
- 8 Go de RAM minimum

## Démarrage en une commande

```bash
cp .env.example .env       # une seule fois, ajuster les secrets si besoin
make up                    # démarre les 7 services en arrière-plan
make init                  # initialise MinIO (bucket lakehouse) et Superset
make ingest                # ingère les 3 sources dans la couche Bronze (S2)
```

À l'issue de ces commandes :

| Service           | URL                       | Identifiants par défaut          |
|-------------------|---------------------------|----------------------------------|
| MinIO console     | http://localhost:9001     | `minioadmin` / `minioadmin`      |
| Airflow           | http://localhost:8082     | `admin` / `admin`                |
| Superset          | http://localhost:8088     | `admin` / `admin`                |
| Spark master UI   | http://localhost:8080     | -                                |
| Spark worker UI   | http://localhost:8081     | -                                |

> Le fichier `.env` n'est jamais versionné (cf. `.gitignore`). Modifier les
> mots de passe par défaut avant toute exposition réseau.

## Commandes Make disponibles

| Cible            | Effet                                                              |
|------------------|--------------------------------------------------------------------|
| `make up`        | Démarre tous les services en arrière-plan                          |
| `make down`      | Arrête les services (volumes préservés)                            |
| `make logs`      | Suit les logs de tous les services                                 |
| `make ps`        | Affiche l'état des services                                        |
| `make init`      | Initialise MinIO (bucket `lakehouse`) puis Superset (db + admin)   |
| `make ingest`    | Lance le job Spark d'ingestion Bronze (3 sources)                  |
| `make clean`     | Arrête tout et supprime les volumes nommés du projet               |
| `make help`      | Liste les cibles disponibles                                       |

## Génération des données

Les jeux de données initiaux (sources Olist) sont versionnés sous
`data/initial/`. La génération des trois sources hétérogènes utilisées par
le pipeline se fait via :

```bash
python3 -m venv .venv
.venv/bin/pip install -r scripts/requirements.txt
.venv/bin/python scripts/generate_data.py --scale 1 --seed 42
```

Le paramètre `--scale` contrôle le facteur d'augmentation (`1` ≈ 430 Mo,
`20` ≈ 8.5 Go). Les fichiers générés sont écrits dans `data/generated/`
(ignoré par Git).

## Structure du dépôt

```
.
├── docker-compose.yml         # Stack Docker (MinIO, Spark, Airflow, Postgres, Superset)
├── Makefile                   # Cibles up/down/logs/ps/init/clean
├── .env.example               # Variables d'environnement (template)
├── README.md                  # Ce fichier
├── airflow/
│   ├── dags/                  # DAGs Airflow (à venir)
│   └── plugins/
├── spark/
│   ├── jobs/                  # Jobs PySpark Bronze/Silver/Gold (à venir)
│   └── conf/
├── contracts/                 # Contrats de données YAML (à venir)
├── great_expectations/
│   ├── expectations/          # Suites de tests (à venir)
│   └── checkpoints/
├── scripts/
│   ├── generate_data.py       # Génération des sources A/B/C à partir d'Olist
│   ├── init_minio.sh          # Bootstrap du bucket lakehouse + préfixes
│   ├── init_superset.sh       # Bootstrap Superset (db upgrade + admin + init)
│   └── requirements.txt
├── superset/
│   └── dashboards/            # Exports JSON des dashboards (à venir)
├── tests/                     # Tests Pytest (à venir)
├── data/
│   ├── initial/               # CSV bruts Olist (versionnés)
│   └── generated/             # Sortie de generate_data.py (gitignored)
└── docs/
    ├── cahier_des_charges/
    ├── documentation_technique/
    └── plan_travail_operationnel/
```

## État d'avancement

Le projet est en phase PI2 (avril - juin 2026). Le plan de travail détaillé
semaine par semaine se trouve dans
`docs/plan_travail_operationnel/plan_travail_operationnel_projet_tutore.pdf`.

À ce jour, l'environnement Docker est fonctionnel (jalon J1) et le job
d'ingestion Bronze (`spark/jobs/ingest_bronze.py`, S2) écrit les trois
sources sur MinIO sous `s3a://lakehouse/bronze/source_{a,b,c}/` avec un
partitionnement Hive (par jour pour A et B, par mois pour C). Les schémas
des sources sont documentés dans [`docs/schemas_sources.md`](docs/schemas_sources.md).
Les contrats de données, les quality gates, les couches Silver/Gold et les
dashboards seront livrés au fil des semaines suivantes selon le planning
du cahier des charges.

## Documentation

- **Cahier des charges** : `docs/cahier_des_charges/`
- **Documentation technique** : `docs/documentation_technique/`
- **Plan de travail opérationnel** : `docs/plan_travail_operationnel/`

## Auteur

Maxime Bronny — Master 1 Informatique, spécialité Big Data, Université Paris 8.
