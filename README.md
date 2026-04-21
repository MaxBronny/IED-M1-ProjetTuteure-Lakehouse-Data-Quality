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
- **Qualité** : Great Expectations (suites JSON) + contrats YAML
- **Restitution** : Apache Superset (stack prête, dashboards à venir)
- **Infrastructure** : Docker Compose

## Prérequis

- Linux (testé sur Ubuntu 24.04) ou macOS
- Docker Engine 24+ et Docker Compose v2
- `make`, `curl`, `git`
- ~10 Go d'espace disque libre (images Docker + volumes)
- 8 Go de RAM minimum pour un run `--scale 1`
- 16 Go de RAM recommandés si le dataset complet est généré (la source B
  JSONL pèse ~8 Go et dépasse 4 Go en pandas lors de la validation Bronze)

### Prérequis d'environnement avancés

Ces points ne sont pas bloquants pour démarrer la stack, mais deviennent
nécessaires dès qu'on exécute le DAG Airflow complet (Bronze → Silver → Gold +
audit PostgreSQL).

- **`DOCKER_GID`** (dans `.env`). Le scheduler Airflow accède au socket
  Docker (`/var/run/docker.sock`) pour lancer `spark-submit` sur le
  conteneur `spark-master`. La valeur par défaut `128` convient à Ubuntu ;
  sur d'autres hôtes, récupérer le GID réel via
  `stat -c '%g' /var/run/docker.sock` et l'adapter dans `.env`.
- **Dossier `reports/`**. Le scheduler Airflow tourne en UID 50000 et doit
  pouvoir écrire les rapports qualité dans le bind-mount `./reports`.
  Si le dossier est créé par un autre utilisateur, ajuster les permissions
  (par exemple `chmod 0777 reports/`) avant le premier déclenchement du
  DAG. Les cibles `make validate-*` créent ce dossier si absent.
- **Mémoire du conteneur scheduler**. Le `docker-compose.yml` fixe
  `mem_limit: 16g` sur le scheduler. À baisser sur une machine plus
  modeste (8 Go par exemple) en acceptant un run `--scale` plus petit.

## Démarrage en une commande

```bash
cp .env.example .env       # une seule fois, ajuster les secrets si besoin
make up                    # démarre les services en arrière-plan
make init                  # initialise MinIO (bucket lakehouse) et Superset
make ingest                # ingère les 3 sources dans la couche Bronze
make validate-bronze       # exécute le quality gate Bronze (rapports dans reports/)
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

Pour déclencher le **pipeline complet bout-en-bout** (Bronze → QG → Silver
→ QG → Gold + audit PostgreSQL), soit depuis l'UI Airflow
(`http://localhost:8082`, DAG `lakehouse_pipeline`, bouton « Trigger DAG »),
soit en ligne de commande :

```bash
docker exec lakehouse_airflow_scheduler airflow dags trigger \
    --run-id "e2e_$(date -u +%Y%m%d_%H%M%S)" lakehouse_pipeline
```

Suivi de l'exécution :

```bash
# État de chaque tâche
docker exec lakehouse_airflow_scheduler \
    airflow tasks states-for-dag-run lakehouse_pipeline <RUN_ID>

# Dernière ligne audit_runs
docker exec -e PGPASSWORD=airflow lakehouse_postgres \
    psql -U airflow -d airflow \
    -c "SELECT run_id, status, bronze_rows, silver_rows, gold_rows FROM audit_runs ORDER BY started_at DESC LIMIT 1;"
```

## Commandes Make disponibles

| Cible                  | Effet                                                              |
|------------------------|--------------------------------------------------------------------|
| `make up`              | Démarre tous les services en arrière-plan                          |
| `make down`            | Arrête les services (volumes préservés)                            |
| `make logs`            | Suit les logs de tous les services                                 |
| `make ps`              | Affiche l'état des services                                        |
| `make init`            | Initialise MinIO (bucket `lakehouse`) puis Superset (db + admin)   |
| `make ingest`          | Lance le job Spark d'ingestion Bronze (3 sources)                  |
| `make validate-bronze` | Exécute le quality gate Bronze sur les données locales (rapports)  |
| `make validate-silver` | Exécute le quality gate Silver (lit les Parquet Silver depuis MinIO) |
| `make test-qg-corrupted` | Prouve que le QG Bronze bloque sur données corrompues            |
| `make test-qg-silver-differential` | Prouve in-memory qu'une FK orpheline passe Bronze mais est bloquée par Silver |
| `make test-audit-runs-failure` | Vérifie qu'`audit_runs` reçoit bien une ligne même si une étape échoue (stack active requise) |
| `make upload-reports`  | Upload les rapports locaux vers `s3a://lakehouse/quality_reports/` |
| `make clean`           | Arrête tout et supprime les volumes nommés du projet               |
| `make help`            | Liste les cibles disponibles                                       |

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
`20` ≈ 8,5 Go). Les fichiers générés sont écrits dans `data/generated/`
(ignoré par Git).

## Pipeline actuel (fin S5)

```
                    [data/generated]
                           │
                           ▼
   init_audit_runs  (DDL idempotente audit_runs en PostgreSQL)
                           │
                           ▼
   register_run_start      (run_id, commit_hash, status='running')
                           │
                           ▼
   ingest_bronze           (spark/jobs/ingest_bronze.py)
                           │   s3a://lakehouse/bronze/source_{a,b,c}/
                           ▼
   qg_bronze               (scripts/validate_bronze.py, suites bronze_source_*.json)
                           │   rapports JSON + HTML dans reports/
                           ▼
   transform_silver        (spark/jobs/transform_silver.py)
                           │   s3a://lakehouse/silver/source_{a,b,c}/ (Parquet partitionné)
                           ▼
   qg_silver               (scripts/validate_silver.py, suites silver_source_*.json)
                           │   FK product_id → source_c résolue dynamiquement
                           ▼
   aggregate_gold          (spark/jobs/aggregate_gold.py)
                           │   s3a://lakehouse/gold/{dim_produit,dim_client,
                           │                          fact_transactions,fact_evenements}/
                           ▼
          ┌────────────────┴────────────────┐
          ▼                                 ▼
 upload_qg_reports                    register_run_end
 (rapports vers MinIO,                (UPSERT audit_runs : status final,
  trigger_rule=all_done)               volumes Bronze/Silver/Gold, details JSONB,
                                       trigger_rule=all_done)
```

Ce pipeline est orchestré par le DAG Airflow
`airflow/dags/lakehouse_pipeline.py` (9 tâches). La table PostgreSQL
`audit_runs` trace chaque exécution (`run_id`, `commit_hash`, statut,
volumes par couche, détails JSONB) — une ligne est garantie même en cas
d'échec d'une étape grâce à l'UPSERT de `register_run_end` (sémantique
vérifiée par `make test-audit-runs-failure`).

Les KPI métier produits en Gold sont figés et documentés dans
[`docs/kpis_gold.md`](docs/kpis_gold.md). Superset est démarré mais les
dashboards sont prévus en S6.

## Structure du dépôt

```
.
├── docker-compose.yml         # Stack Docker (MinIO, Spark, Airflow, Postgres, Superset)
├── Makefile                   # Cibles up/down/init/ingest/validate-bronze/...
├── .env.example               # Variables d'environnement (template)
├── README.md                  # Ce fichier
├── airflow/
│   └── dags/
│       └── lakehouse_pipeline.py  # DAG 9 tâches : Bronze → QG → Silver → QG → Gold + audit_runs
├── spark/
│   └── jobs/
│       ├── ingest_bronze.py        # Ingestion Bronze des 3 sources
│       ├── transform_silver.py     # Nettoyage et dédup vers Silver
│       └── aggregate_gold.py       # 4 tables métier Gold (S5)
├── contracts/
│   ├── source_{a,b,c}.yaml         # Contrats Bronze
│   └── silver/
│       └── source_{a,b,c}.yaml     # Contrats Silver (S4)
├── great_expectations/
│   ├── great_expectations.yml
│   ├── expectations/
│   │   ├── bronze_source_{a,b,c}.json
│   │   └── silver_source_{a,b,c}.json
│   └── checkpoints/
│       ├── bronze_checkpoint.yml
│       └── silver_checkpoint.yml
├── scripts/
│   ├── generate_data.py               # Génération des sources A/B/C
│   ├── init_minio.sh                  # Bootstrap bucket lakehouse
│   ├── init_superset.sh               # Bootstrap Superset
│   ├── validate_bronze.py             # Moteur QG Bronze (pandas + rapports)
│   ├── validate_silver.py             # QG Silver (lecture Parquet MinIO + FK)
│   ├── test_qg_corrupted.py           # Test corruption Bronze
│   ├── test_qg_silver_differential.py # Preuve Bronze passe / Silver bloque
│   ├── test_audit_runs_failure.py     # Preuve audit_runs écrite même sur échec (S5)
│   ├── upload_reports_minio.py        # Upload des rapports vers MinIO
│   └── requirements.txt
├── superset/
│   └── dashboards/                 # Exports à venir (S6)
├── data/
│   ├── initial/                    # CSV Olist (versionnés)
│   └── generated/                  # Sortie de generate_data.py (gitignored)
├── reports/                        # Rapports QG locaux (gitignored)
└── docs/
    ├── cahier_des_charges/
    ├── documentation_technique/
    ├── memoire_pi2/                   # (gitignored)
    ├── plan_travail_operationnel/     # (gitignored)
    ├── schemas_sources.md
    ├── kpis_gold.md                   # KPI métier Gold figés (S5)
    ├── etat_avancement_S1_S5.md       # Audit d'avancement strict
    ├── etat_avancement_S1_S5_guide.md # Audit + guide pédagogique
    └── bilan_session_*.md             # Bilans hebdomadaires de reprise
```

## État d'avancement

Projet en phase PI2 (avril - juin 2026). Plan détaillé (hors dépôt) :
`docs/plan_travail_operationnel/plan_travail_operationnel_projet_tutore.pdf`.
Audit d'avancement S1 → S5 consolidé :
[`docs/etat_avancement_S1_S5_guide.md`](docs/etat_avancement_S1_S5_guide.md).

**Livré à ce jour (S1 → S5)** :

- **S1** : environnement Docker Compose fonctionnel (7 services),
  `.env.example`, Makefile, scripts `init_minio.sh` et `init_superset.sh`.
- **S2** : job `spark/jobs/ingest_bronze.py` écrit les trois sources sous
  `s3a://lakehouse/bronze/source_{a,b,c}/` avec partitionnement par jour
  (A, B) ou par mois (C), mode d'écriture idempotent
  (`partitionOverwriteMode=dynamic`).
- **S3** : contrats Bronze (`contracts/source_{a,b,c}.yaml`), suites
  `bronze_source_*.json`, checkpoint Bronze, `validate_bronze.py` avec
  sévérités critical/warning, rapports JSON + HTML intégrant le `run_id`
  Airflow, upload vers MinIO. Jalon **J2** atteint.
- **S4** : contrats Silver (`contracts/silver/source_{a,b,c}.yaml`),
  `spark/jobs/transform_silver.py` (déduplication par clé métier, gestion
  des nulls critiques, normalisation des types et des chaînes, écriture
  Parquet partitionnée), suites `silver_source_*.json` avec intégrité
  référentielle `product_id → source_c`, `silver_checkpoint.yml`,
  `validate_silver.py`, DAG Airflow étendu jusqu'à `qg_silver`, et
  `test_qg_silver_differential.py` qui prouve qu'une transaction orpheline
  passe Bronze mais est bloquée par le QG Silver.
- **S5** : couche Gold (`spark/jobs/aggregate_gold.py`) produisant 4 tables
  métier (`dim_produit`, `dim_client`, `fact_transactions`,
  `fact_evenements`) avec KPI figés dans
  [`docs/kpis_gold.md`](docs/kpis_gold.md). DAG Airflow complet 9 tâches
  bout-en-bout. Table PostgreSQL `audit_runs` (`run_id`, `commit_hash`,
  volumes par couche, statut, `details` JSONB) alimentée par UPSERT dans
  `register_run_end` + DDL de filet de sécurité : une ligne existe même
  en cas d'échec d'une étape, sémantique vérifiée par
  `make test-audit-runs-failure`. Run e2e réel sur 31 M lignes Bronze
  → 2,35 M lignes Gold (`e2e_20260417_183142`, status `success`).
  Jalon **J3** atteint.

**Prochaines étapes (hors S1 → S5)** :

- **S6** : dashboards Superset (KPI métier et KPI qualité) branchés sur
  Gold, export JSON versionné sous `superset/dashboards/`, test
  d'intégration bout-en-bout.
- **S7** : protocole expérimental (corruptions injectées via
  `scripts/inject_corruptions.py`, comparaison baseline sans QG vs
  pipeline gouverné, collecte des métriques de détection).

## Documentation

- **Cahier des charges** : `docs/cahier_des_charges/`
- **Documentation technique** : `docs/documentation_technique/`
- **Mémoire PI2** : `docs/memoire_pi2/` (chapitre 4 en cours de rédaction)
- **Plan de travail opérationnel** : `docs/plan_travail_operationnel/`
- **Schémas des sources** : `docs/schemas_sources.md`
- **KPI de la couche Gold** : `docs/kpis_gold.md` (tables métier, grain,
  jointures employées, liste figée des KPI à mesurer en S7)

## Auteur

Maxime Bronny — Master 1 Informatique, spécialité Big Data, Université Paris 8.
