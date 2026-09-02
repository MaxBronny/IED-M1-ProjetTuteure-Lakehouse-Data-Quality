# Lakehouse Bronze/Silver/Gold + Data Quality as Code

Projet tuteuré de Master 1 Informatique, spécialité Big Data, Université Paris 8.

## Problématique du mémoire

Dans la plupart des organisations, les tableaux de bord et les décisions
métier reposent sur des pipelines de données alimentés par des sources
hétérogènes (CSV, JSON, Parquet) dont la qualité varie : valeurs manquantes,
doublons, dérive de schéma, clés orphelines, retards de livraison. Ces
défauts se propagent dans les couches de transformation et aboutissent à
des indicateurs BI erronés, souvent sans être détectés à temps.

Le projet cherche à répondre à la question suivante :

> Comment mettre en place un Lakehouse Bronze/Silver/Gold intégrant des
> contrôles de qualité "as code" bloquants, de façon reproductible et
> mesurable, afin de réduire la propagation d'erreurs de données vers les
> couches analytiques (BI), tout en maîtrisant le coût et la latence du
> pipeline ?

La réponse proposée est un MVP de gouvernance Big Data, conteneurisé avec
Docker Compose, dans lequel chaque couche est protégée par un *quality
gate* capable de stopper le pipeline dès qu'un contrat de données n'est
plus respecté. Le protocole expérimental qui mesure effectivement
l'impact des *quality gates* (comparaison baseline sans contrôle vs
pipeline gouverné, sur sept types de corruption injectés) a été exécuté
en S7 ; ses résultats sont consolidés dans `experiments/results.csv`.

## Présentation du projet

Le dépôt contient un MVP de plateforme Big Data reposant sur une
architecture Lakehouse en trois couches (Bronze, Silver, Gold) sur
stockage objet local. Les données transitent d'une couche à l'autre sous
le contrôle de contrats YAML et de suites de tests Great Expectations.
Un *quality gate* est posé en sortie de Bronze et en sortie de Silver :
en cas de non-conformité critique, le pipeline s'arrête avant de
contaminer la couche suivante. Chaque exécution est tracée dans une
table PostgreSQL `audit_runs` qui enregistre le `run_id`, le commit Git,
les volumes par couche et le statut final.

En aval, Apache Superset fournit deux dashboards : un dashboard KPI
métier alimenté par la couche Gold, et un dashboard KPI qualité alimenté
par les métadonnées d'exécution (`audit_runs` + rapports des *quality
gates*).

Le projet s'inscrit dans la phase PI2 (avril à juin 2026). La phase PI1
avait produit le cahier des charges, l'état de l'art et la problématique
(chapitres 1 à 3 du mémoire). PI2 porte la conception, l'implémentation,
le protocole expérimental, les résultats et la conclusion (chapitres 4
à 8).

## Objectifs

- Construire un pipeline Lakehouse en trois couches (Bronze, Silver,
  Gold) déployable en une commande sur un poste local.
- Formaliser la qualité attendue à chaque couche via des contrats YAML
  versionnés et des suites Great Expectations.
- Démontrer qu'un *quality gate* peut bloquer un pipeline lorsqu'un
  contrat n'est plus respecté, avec une preuve reproductible pour
  Bronze et pour Silver.
- Tracer chaque exécution bout-en-bout dans une table d'audit
  PostgreSQL, même en cas d'échec.
- Restituer les KPI métier et les KPI qualité dans Superset, puis
  versionner les dashboards sous forme d'archives réimportables.
- Mesurer l'apport réel des *quality gates* par un protocole
  expérimental : comparer le comportement du pipeline avec et sans
  contrôles face à sept types de corruptions injectées.

## Stack technique

| Composant | Rôle | Image / version |
|---|---|---|
| MinIO | Stockage objet S3-compatible | `minio/minio:latest` |
| Apache Spark | Traitement distribué (Bronze, Silver, Gold) | `apache/spark:3.5.3` |
| Apache Airflow | Orchestration du pipeline | `apache/airflow:2.9.3-python3.11` |
| PostgreSQL | Métadonnées Airflow + table `audit_runs` + tables `gold.*` | `postgres:15` |
| Great Expectations | Tests qualité "as code" (suites JSON) | via `scripts/validate_*.py` |
| Apache Superset | Dashboards KPI métier et KPI qualité | image custom `lakehouse-superset:latest` (base `apache/superset:latest` + driver `psycopg2`, voir `docker/superset/Dockerfile`) |
| Docker Compose | Infrastructure locale | v2 |

## Architecture et pipeline de données

Le pipeline S6 complet est orchestré par le DAG Airflow
`airflow/dags/lakehouse_pipeline.py` (9 tâches) et alimente en aval la
restitution Superset via la matérialisation Gold -> PostgreSQL.

```
                    data/generated/ (sources A, B, C)
                                │
                                ▼
   init_audit_runs         (DDL idempotente audit_runs en PostgreSQL)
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
                                │   FK product_id -> source_c résolue dynamiquement
                                ▼
   aggregate_gold          (spark/jobs/aggregate_gold.py)
                                │   s3a://lakehouse/gold/{dim_produit,dim_client,
                                │                          fact_transactions,fact_evenements}/
                                ▼
          ┌─────────────────────┴─────────────────────┐
          ▼                                           ▼
 upload_qg_reports                              register_run_end
 (rapports -> s3a://lakehouse/quality_reports/, (UPSERT audit_runs : status final,
  trigger_rule=all_done)                         volumes Bronze/Silver/Gold, details JSONB,
                                                 trigger_rule=all_done)

                            │   (hors DAG, déclenché à la main ou via make)
                            ▼
   export_gold_to_postgres.py      (materialise les 4 tables Gold -> schema PG 'gold')
   export_quality_to_postgres.py   (materialise audit_runs + rapports -> schema PG 'gold.qa_*')
                            │
                            ▼
   Superset : dashboards "KPI metier" et "KPI qualite"
```

Le `run_id` Airflow est propagé à tous les jobs Spark et à tous les
rapports produits. La table `audit_runs` enregistre une ligne par run :
`run_id`, `commit_hash`, `started_at`, `finished_at`, `status`,
`bronze_rows`, `silver_rows`, `gold_rows`, `details` JSONB. La ligne
est garantie même en cas d'échec d'une étape, grâce à l'UPSERT de
`register_run_end` et à son `trigger_rule='all_done'` (comportement
vérifié par `make test-audit-runs-failure`).

Les KPI métier et qualité produits en Gold sont figés et documentés dans
la section « KPI de la couche Gold » plus bas dans ce README.

## État d'avancement

Le projet a été suivi semaine par semaine dans le plan de travail
opérationnel (`docs/plan_travail_operationnel/`). Les dix semaines sont
livrées : S1 à S8 couvrent la construction du pipeline et la campagne
expérimentale (jalons J1 à J4 atteints), S9 la consolidation du mémoire
et S10 la préparation de la soutenance.

### S1 à S5 (livré, jalons J1-J2-J3 atteints)

- **S1** : stack Docker Compose à 8 services, `.env.example`, Makefile,
  scripts `init_minio.sh` et `init_superset.sh`. Jalon **J1** atteint.
- **S2** : `spark/jobs/ingest_bronze.py` écrit les trois sources sous
  `s3a://lakehouse/bronze/source_{a,b,c}/` avec partitionnement par
  jour (A, B) ou par mois (C) et mode d'écriture idempotent
  (`partitionOverwriteMode=dynamic`).
- **S3** : contrats Bronze (`contracts/source_{a,b,c}.yaml`), suites
  `bronze_source_*.json`, checkpoint Bronze, `validate_bronze.py` avec
  sévérités critical/warning, rapports JSON + HTML intégrant le
  `run_id` Airflow, upload vers MinIO. Jalon **J2** atteint.
- **S4** : contrats Silver (`contracts/silver/source_{a,b,c}.yaml`),
  `spark/jobs/transform_silver.py` (déduplication par clé métier,
  gestion des nulls critiques, normalisation, écriture Parquet
  partitionnée), suites `silver_source_*.json` avec intégrité
  référentielle `product_id -> source_c`, `silver_checkpoint.yml`,
  `validate_silver.py`. `test_qg_silver_differential.py` prouve qu'une
  transaction orpheline passe Bronze mais est bloquée par Silver.
- **S5** : couche Gold (`spark/jobs/aggregate_gold.py`) produisant 4
  tables (`dim_produit`, `dim_client`, `fact_transactions`,
  `fact_evenements`), DAG Airflow 9 tâches bout-en-bout, table
  PostgreSQL `audit_runs` avec UPSERT dans `register_run_end`. Run
  e2e de référence sur données propres : `e2e_20260417_183142`, 31 M
  lignes Bronze -> 2,35 M lignes Gold, statut `success`. Jalon **J3**
  atteint.

### S6 (livré)

- **Matérialisation Gold -> PostgreSQL**. Le script
  `scripts/export_gold_to_postgres.py` (idempotent) copie les 4 tables
  Parquet de `s3a://lakehouse/gold/` dans le schéma PostgreSQL `gold`.
  Ce choix a été préféré à une connexion Trino, qui n'est pas présente
  dans la stack.
- **Dashboard KPI métier** dans Superset, accessible sur
  `http://localhost:8088` après `make kpi-metier`. Quatre charts
  alimentés par `gold.fact_transactions` : CA total, nombre de
  transactions, répartition du CA par catégorie, évolution temporelle
  du CA. Configuration automatisée via
  `scripts/setup_superset_kpi_metier.py` (API REST v1 Superset,
  idempotent).
- **Matérialisation des métriques qualité -> PostgreSQL**. Le script
  `scripts/export_quality_to_postgres.py` construit deux tables dans
  le schéma `gold` : `qa_source_volumes` (volumes quotidiens par
  source) et `qa_checks` (taux de complétude, de duplicats, taux
  d'échec des tests par couche et par source).
- **Dashboard KPI qualité** dans Superset, via `make kpi-qualite`.
  Cinq charts : fraîcheur du pipeline, volume ingéré par jour, taux
  de complétude par source, taux de duplicats par source, taux
  d'échec des tests par couche et par source.
- **Export versionné des dashboards**. `make export-dashboards`
  produit `superset/dashboards/kpi_metier.zip` (format natif
  Superset 6, auto-suffisant) et `superset/dashboards/kpi_qualite.zip`.
  Réimport via l'UI Superset (Settings -> Import dashboards) ou l'API ;
  les ZIP embarquent métadonnées, datasets et charts.
- **Test d'intégration bout-en-bout** (`tests/test_e2e_pipeline.py`,
  cible `make test-e2e`). Deux modes : `check-only` (valide le dernier
  run existant + les KPI Superset sans rien déclencher) et `--trigger`
  (déclenche un run Airflow, attend son succès, réexporte Gold vers
  PostgreSQL, vérifie que les KPI Superset sont cohérents).
- **Plan B Superset** (`scripts/kpi_metier_fallback.py`, cible
  `make kpi-metier-fallback`). Regénère les quatre KPI métier en PNG
  via matplotlib si Superset est indisponible. Lit directement
  `gold.fact_transactions` dans PostgreSQL, donc autonome vis-à-vis
  de Superset.
- **Réconciliation des KPI** (`tests/test_kpi_metier_values.py`,
  cible `make test-kpi-values`). Compare pour chaque KPI deux sources
  de vérité indépendantes : la valeur servie par Superset, et la
  valeur recalculée en direct sur les Parquet Gold dans MinIO via
  `pyarrow.fs.S3FileSystem`. Si les deux divergent, la chaîne
  Gold Parquet -> PostgreSQL -> Superset est suspecte.

### S7 (livré, jalon J4 atteint)

- **Injection de corruptions contrôlée** (`scripts/inject_corruptions.py`).
  Sept types couverts (schema drift, null spikes, duplicats, outliers,
  late data, valeurs impossibles, types invalides). Manifeste JSONL de
  vérité terrain produit pour chaque dataset corrompu. Les sources non
  ciblées par un type sont exposées en hardlink vers `data/generated/`,
  ce qui rend chaque dataset auto-suffisant sans duplication disque.
- **Configurations baseline et governed**. Le DAG
  `lakehouse_pipeline.py` expose deux paramètres
  (`enable_quality_gates`, `data_subdir`). Une exécution baseline saute
  les *quality gates* ; une exécution governed les déclenche. Le
  `dag_run.conf` est persisté dans `audit_runs.details` pour la
  traçabilité.
- **Orchestration séquentielle** (`scripts/run_experiments.py`). Sept
  types × deux configurations = 14 runs déclenchés un à un (mode
  `--sequential`), avec polling de complétion dans `audit_runs`.
- **Agrégation des résultats** (`scripts/collect_results.py`). Produit
  `experiments/results.csv` (39 colonnes par run : volumes
  Bronze/Silver/Gold, durées, sévérité, *detection layer*, deltas KPI
  BI vs run de référence). Conserve uniquement la dernière campagne
  par couple `(type, config)`.
- **Tableau final 14 runs**. Les sept baselines se terminent en
  `success` (le pipeline tolère silencieusement la corruption et la
  propage jusqu'à Gold). Six governed se terminent en `failed` avec
  détection structurée : quatre en Bronze (`schema_drift`,
  `null_spike`, `impossible_value`, `invalid_type`) et deux en Silver
  (`outlier`, `late_data`). Le septième (`duplicate`) termine en
  `success` : la corruption est corrigée par la déduplication Silver
  avant le quality gate (voir S8 et la section Limites).
- **Six campagnes successives** ont été nécessaires pour aboutir.
  Chacune a révélé un obstacle distinct (OOM parallèle, pollution
  inter-runs des couches MinIO, OOM séquentiel, écrasement de schéma
  `metadata` par Spark JSON, intolérance aux types incompatibles dans
  `validate_bronze`, parsing pyarrow strict sur JSONL hétérogène). Le
  journal détaillé des six campagnes et des fixes appliqués est repris
  dans les chapitres 6 à 8 du mémoire.
- **Fixes pipeline issus de la campagne**.
  `spark/jobs/transform_silver.py` rend l'extraction de `metadata`
  défensive (vérification `StructType` avant accès, fallback sur
  colonnes plates à `null`). `scripts/validate_bronze.py` étend
  `expect_column_values_to_be_between` aux types non numériques et
  aux bornes datetime, et capture les erreurs de loader pyarrow comme
  des violations contractuelles structurées plutôt que comme un
  crash. Les contrats Silver
  (`silver_source_a.json`, `silver_source_b.json`) ont été enrichis
  d'un `max_value` sur les champs numériques et d'une fenêtre
  temporelle, sans modification des règles existantes.

### S8 (livré)

Tâches S8 du plan opérationnel découpées en deux blocs : *analyse
des résultats* et *corrections mineures du pipeline*.

- **Analyse quantitative des 14 runs** (`scripts/analyze_s8_results.py`).
  Recalcule par type de corruption : taux de détection binaire (DAG
  bloqué par la QG), détection vraie (la QG voit la corruption
  injectée, pas un effet de bord), volume de violations critiques
  rapportées, écart relatif des KPI métier baseline vs run de
  référence, durée relative governed vs baseline. Produit
  `experiments/analysis/metrics_summary.csv` (33 colonnes par type)
  et 4 graphiques dans `experiments/figures/`
  (`detection_per_type.png`, `kpi_delta_baseline.png`,
  `duration_compare.png`, `violations_count.png`). L'analyse cas par
  cas des 7 types est développée dans le chapitre 7 du mémoire.
- **Corrections mineures du pipeline post-analyse** (4 fixes
  ciblés). `scripts/validate_bronze.py` : (1) la branche datetime de
  `expect_column_values_to_be_between` accumule maintenant les
  findings au lieu de court-circuiter sur la première
  non-parseabilité (corrige la détection de `late_data`) ; (2) la
  branche numérique remonte la cardinalité (`N valeurs < seuil
  (min observed: ...)`) au lieu d'un message sans compte (corrige
  l'extractibilité quantitative pour `outlier`) ; (3)
  `expect_table_columns_to_match_set` respecte désormais
  `exact_match` et signale les colonnes inattendues. Suites
  `bronze_source_a.json` et `bronze_source_b.json` passées en
  `exact_match: true` (détecte la portion *extra column* de
  `schema_drift`). `scripts/analyze_s8_results.py` lit en complément
  `silver_counts_<run_id>.json` pour calculer
  `excess_silver_dropped_dedup_a` (signal quantitatif post-dedup
  pour `duplicate`, que les QG ne peuvent pas voir directement).
- **Procédure d'hygiène de campagne**. `scripts/clean_experiments.sh`
  encapsule le nettoyage des couches MinIO `bronze/silver/gold/`
  (résidus de campagnes antérieures qui produisaient des faux
  positifs) et des logs `experiments/logs/`. Cible Make associée :
  `make clean-experiments` (dry-run par défaut, `ARGS="--yes"` pour
  appliquer). Préserve explicitement `quality_reports/`,
  `data/generated/`, `data/corrupted_exp/`, `experiments/results.csv`
  et tous les rapports `e2e_*` ou `test_*` historiques.
- **Campagne 7 confirmant les fixes**. Une nouvelle campagne
  séquentielle de 14 runs a été exécutée après nettoyage
  préalable. Lecture honnête : 6/7 corruptions détectées par les
  QG (vs 7/7 *apparent* en campagne 6, où `duplicate` produisait
  un faux positif sur des partitions Silver fantômes). Le 7e cas
  (`duplicate`) est mesuré post-dedup avec
  `excess_silver_dropped_dedup_a = 44 853` (= manifest exact). Le
  bilan détaillé, les trois statuts possibles d'une corruption
  (détectée par QG, corrigée silencieusement, non détectée), et
  la décision retenue pour `late_data` (fenêtre conservée, règle
  plus stricte documentée en perspective) sont développés dans les
  chapitres 7 et 8 du mémoire.

### S9 et S10 (livré)

- **S9** : consolidation du mémoire PI2 (`docs/memoire_pi2/`), huit
  chapitres : introduction, problématique, état de l'art, conception,
  implémentation, expérimentations, résultats, conclusion. Les
  captures d'écran utilisées dans le mémoire sont versionnées sous
  `docs/figures_memoire/`.
- **S10** : préparation de la soutenance. Diaporama Beamer dans
  `presentation/` (16 slides principales et 9 annexes, avec le texte
  d'oral `discours_oral.pdf`).

## Prérequis

- Linux (testé sur Ubuntu 24.04) ou macOS.
- Docker Engine 24+ et Docker Compose v2.
- `make`, `curl`, `git`, `python3` (3.10+).
- Environ 10 Go d'espace disque libre (images Docker + volumes).
- 8 Go de RAM minimum pour un run `--scale 1`.
- 16 Go de RAM recommandés si le dataset complet est généré (la source B
  JSONL pèse environ 8 Go et dépasse 4 Go en pandas lors de la
  validation Bronze).

### Prérequis d'environnement avancés

Ces points ne bloquent pas le démarrage de la stack, mais deviennent
nécessaires pour exécuter le DAG Airflow complet ou les cibles S6.

- **`DOCKER_GID`** (dans `.env`). Le scheduler Airflow appelle
  `spark-submit` via `docker exec` sur le conteneur `spark-master` et
  monte le socket Docker (`/var/run/docker.sock`). La valeur par
  défaut `128` convient à Ubuntu. Sur un autre hôte, récupérer le GID
  réel via `stat -c '%g' /var/run/docker.sock` et l'ajuster dans
  `.env`.
- **Dossier `reports/`**. Le scheduler Airflow tourne en UID 50000 et
  doit pouvoir écrire les rapports qualité dans le bind-mount
  `./reports`. Si le dossier est créé par un autre utilisateur,
  ajuster les permissions (par exemple `chmod 0777 reports/`) avant
  le premier déclenchement du DAG. Les cibles `make validate-*`
  créent ce dossier si absent.
- **Mémoire du conteneur scheduler**. `docker-compose.yml` fixe
  `mem_limit: 16g` sur le scheduler. À baisser sur une machine plus
  modeste (8 Go par exemple), en acceptant de réduire le paramètre
  `--scale` lors de la génération des données. La campagne
  expérimentale S7 charge en pic environ 25 Go en RAM (les trois
  sources Bronze validées ensemble) ; un fichier
  `docker-compose.override.yml` non versionné permet de porter la
  limite à `48g` pour les machines disposant d'au moins 48 Go de
  RAM disponible. Voir le chapitre 6 du mémoire pour le détail des
  campagnes expérimentales.
- **Dépendances Python des scripts hôte**. Les cibles `make
  validate-bronze`, `make test-qg-silver-differential` et plusieurs
  scripts S6 s'exécutent depuis l'hôte et utilisent
  `scripts/requirements.txt`. L'installation se fait une fois avec
  `python3 -m venv .venv && .venv/bin/pip install -r
  scripts/requirements.txt`.

## Démarrage

Installation initiale et premier run de la stack :

```bash
cp .env.example .env        # une seule fois, ajuster les secrets si besoin
make up                     # démarre les services en arrière-plan
make init                   # initialise MinIO (bucket lakehouse) et Superset
make ingest                 # ingère les 3 sources dans la couche Bronze
make validate-bronze        # quality gate Bronze (rapports dans reports/)
```

Une fois les services démarrés :

| Service         | URL                   | Identifiants par défaut       |
|-----------------|-----------------------|-------------------------------|
| MinIO console   | http://localhost:9001 | `minioadmin` / `minioadmin`   |
| Airflow         | http://localhost:8082 | `admin` / `admin`             |
| Superset        | http://localhost:8088 | `admin` / `admin`             |
| Spark master UI | http://localhost:8080 | -                             |
| Spark worker UI | http://localhost:8081 | -                             |

Le fichier `.env` n'est jamais versionné (voir `.gitignore`). Les mots
de passe doivent être changés avant toute exposition réseau.

### Exécution du pipeline complet

Depuis l'UI Airflow (`http://localhost:8082`, DAG `lakehouse_pipeline`,
bouton "Trigger DAG"), ou en ligne de commande :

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
    -c "SELECT run_id, status, bronze_rows, silver_rows, gold_rows \
        FROM audit_runs ORDER BY started_at DESC LIMIT 1;"
```

### Génération des données

Les CSV Olist d'origine sont versionnés sous `data/initial/`. Les trois
sources hétérogènes utilisées par le pipeline sont générées par :

```bash
python3 -m venv .venv
.venv/bin/pip install -r scripts/requirements.txt
.venv/bin/python scripts/generate_data.py --scale 1 --seed 42
```

Le paramètre `--scale` contrôle le facteur d'augmentation
(`1` -> environ 430 Mo, `20` -> environ 8,5 Go). Les fichiers générés
sont écrits dans `data/generated/`, ignoré par Git.

### Reproduction depuis zéro (récapitulatif)

Du dépôt cloné aux dashboards, en 6 étapes. Il n'existe pas de cible
`make all` : la stack doit être prête avant la génération des données, le
pipeline passe par Airflow (30 à 60 min selon `--scale`) et les dashboards
supposent la couche Gold déjà produite.

```bash
# 1. Configuration (une seule fois)
cp .env.example .env

# 2. Stack Docker
make up && make init

# 3. Données (depuis l'hôte)
python3 -m venv .venv
.venv/bin/pip install -r scripts/requirements.txt
.venv/bin/python scripts/generate_data.py --scale 1 --seed 42

# 4. Pipeline complet : déclencher le DAG lakehouse_pipeline depuis
#    http://localhost:8082 (recommandé), puis attendre la fin du run

# 5. Dashboards (une fois le DAG en succès)
make kpi-metier && make kpi-qualite

# 6. Validation (optionnel)
make test-e2e
```

Arrêt sans perte de données : `make down` (volumes préservés).
Réinitialisation complète : `make clean` (supprime les volumes nommés).

## Commandes Make disponibles

### Stack et pipeline

| Cible                | Effet                                                             |
|----------------------|-------------------------------------------------------------------|
| `make up`            | Démarre tous les services en arrière-plan                         |
| `make down`          | Arrête les services (volumes préservés)                           |
| `make logs`          | Suit les logs de tous les services                                |
| `make ps`            | Affiche l'état des services                                       |
| `make init`          | Initialise MinIO (bucket `lakehouse`) puis Superset               |
| `make ingest`        | Job Spark d'ingestion Bronze (3 sources)                          |
| `make clean`         | Arrête tout et supprime les volumes nommés du projet              |

### Quality gates et tests

| Cible                               | Effet                                                                                                   |
|-------------------------------------|---------------------------------------------------------------------------------------------------------|
| `make validate-bronze`              | Quality gate Bronze sur `data/generated/` (rapports locaux)                                             |
| `make validate-silver`              | Quality gate Silver (lit les Parquet Silver depuis MinIO, stack active)                                 |
| `make test-qg-corrupted`            | Preuve que le QG Bronze bloque sur fichier corrompu                                                     |
| `make test-qg-silver-differential`  | Preuve in-memory qu'une FK orpheline passe Bronze mais est bloquée par Silver                           |
| `make test-audit-runs-failure`      | Preuve que `audit_runs` reçoit une ligne même si une étape échoue (stack active)                        |
| `make upload-reports`               | Upload des rapports locaux vers `s3a://lakehouse/quality_reports/`                                      |

### S6 - restitution et validation

| Cible                     | Effet                                                                                                |
|---------------------------|------------------------------------------------------------------------------------------------------|
| `make export-gold`        | Matérialise les 4 tables Gold (MinIO Parquet) dans le schéma PostgreSQL `gold`                       |
| `make setup-superset-kpi` | Configure Superset + dashboard "KPI métier" (4 charts)                                               |
| `make kpi-metier`         | Tout-en-un : `export-gold` puis `setup-superset-kpi`                                                 |
| `make export-qa`          | Matérialise les métriques qualité (audit_runs + rapports) dans `gold.qa_*`                           |
| `make setup-superset-qa`  | Configure Superset + dashboard "KPI qualité" (5 charts)                                              |
| `make kpi-qualite`        | Tout-en-un : `export-qa` puis `setup-superset-qa`                                                    |
| `make export-dashboards`  | Exporte les dashboards Superset en ZIP versionnables (`superset/dashboards/`)                        |
| `make test-e2e`           | Test d'intégration bout-en-bout (mode `check-only` par défaut, `ARGS='--trigger'` pour déclencher)   |
| `make kpi-metier-fallback`| Plan B matplotlib : regénère les 4 KPI métier en PNG si Superset est indisponible                    |
| `make test-kpi-values`    | Réconcilie les KPI servis par Superset avec un calcul direct sur Gold Parquet                        |
| `make clean-experiments`  | Nettoyage MinIO `bronze/silver/gold` + logs de campagne (S8, dry-run par défaut, `ARGS="--yes"` pour appliquer) |
| `make help`               | Liste toutes les cibles                                                                              |

## Dashboards et validation

Deux dashboards Superset sont livrés à la fin S6. Ils sont installables
à partir du dépôt en deux commandes :

```bash
make kpi-metier     # export Gold -> PG + création du dashboard KPI metier
make kpi-qualite    # export metriques qualité -> PG + dashboard KPI qualite
```

### Dashboard "KPI métier"

Source : `gold.fact_transactions` (matérialisée depuis
`s3a://lakehouse/gold/fact_transactions/`).

| Chart                       | Mesure                                                                           |
|-----------------------------|----------------------------------------------------------------------------------|
| CA total                    | Somme de `revenue` sur toute la période                                          |
| Nombre de transactions      | Somme de `nb_orders` sur toute la période                                        |
| CA par catégorie            | `revenue` agrégé par `category` (top 10)                                         |
| Évolution du CA             | `revenue` agrégé par mois (`date_trunc('month', date)`)                          |

### Dashboard "KPI qualité"

Source : tables `gold.qa_*` construites à partir d'`audit_runs` et des
rapports JSON des *quality gates*.

| Chart                                         | Mesure                                                                              |
|-----------------------------------------------|-------------------------------------------------------------------------------------|
| Fraîcheur du pipeline                         | Âge (en heures) du dernier run `success` par couche                                 |
| Volume ingéré par jour                        | Lignes Bronze écrites par jour, par source                                          |
| Taux de complétude par source                 | Proportion de non-nulls sur les colonnes critiques, par source                      |
| Taux de duplicats par source                  | Proportion de doublons détectés avant déduplication Silver, par source              |
| Taux d'échec des tests par couche et par source | Ratio d'*expectations* en échec sur le total, par couche et par source            |

### Test d'intégration bout-en-bout

`make test-e2e` tourne par défaut en **check-only** : il vérifie
qu'`audit_runs` contient bien une ligne `success` récente et que les
charts du dashboard "KPI métier" renvoient des valeurs non vides
cohérentes avec Gold. Ce mode ne déclenche aucun run.

`make test-e2e ARGS='--trigger'` déclenche un run réel du DAG, attend
son succès (timeout configurable, 30 à 60 minutes selon `--scale`),
réexécute `export_gold_to_postgres.py`, ré-authentifie Superset puis
rejoue toutes les vérifications. Ce second mode est long et requiert
la stack complète.

### Réconciliation des KPI

`make test-kpi-values` compare, pour chaque KPI métier, la valeur
servie par Superset et la valeur recalculée en direct sur les Parquet
Gold dans MinIO (via `pyarrow.fs.S3FileSystem`). La réconciliation est
indépendante du chemin `Gold -> PostgreSQL -> Superset`, elle ne partage
aucun code avec la configuration Superset. Sur le run de référence
`e2e_20260417_183142`, les deux calculs concordent : environ 270,8 M€
de chiffre d'affaires sur 2,2 M de transactions réparties en 10
catégories et 23 périodes mensuelles.

### Plan B si Superset est indisponible

`make kpi-metier-fallback` regénère les quatre KPI métier en PNG
(`reports/kpi_metier_fallback.png`) via matplotlib, en lisant
directement `gold.fact_transactions` dans PostgreSQL. Cette cible est
là pour ne pas perdre la capacité de démonstration si Superset est
cassé le jour de la soutenance.

## KPI de la couche Gold

Cette section fige les KPI et attributs réellement produits par
`spark/jobs/aggregate_gold.py` et écrits sous `s3a://lakehouse/gold/`
(Parquet, écriture `overwrite` en `partitionOverwriteMode=dynamic`,
rejouable). Ce sont les indicateurs mesurés lors du protocole expérimental
S7 (baseline sans quality gate vs pipeline gouverné) ; leur sens métier est
figé depuis S5. Les volumes par run sont écrits dans
`reports/gold_counts_<run_id>.json` puis agrégés dans `audit_runs.gold_rows`.

### `fact_transactions` — agrégats commerciaux

Chemin `s3a://lakehouse/gold/fact_transactions/`, partitionné `year/month`.
Grain : une ligne par `(date, category, region)` — `date` =
`to_date(order_purchase_timestamp)`, `category` = `category_name_english`
(fallback `"unknown"`), `region` = `customer_state` (fallback `"UNK"`).

| Colonne | Type | Définition métier | Expression PySpark |
|---|---|---|---|
| `nb_orders` | bigint | Commandes distinctes du triplet | `countDistinct("order_id")` |
| `nb_items` | bigint | Lignes de commande (items) | `count(lit(1))` |
| `revenue` | double | CA produits (hors port) | `coalesce(sum("price"), 0.0)` |
| `freight_total` | double | Total frais de port | `coalesce(sum("freight_value"), 0.0)` |
| `payment_total` | double | Total payé (produits + frais + taxes) | `coalesce(sum("payment_value"), 0.0)` |
| `year`, `month` | int | Partitions dérivées de `date` | `year(date)`, `month(date)` |

`revenue` (prix catalogue), `payment_total` (montant réellement payé) et
`freight_total` (livraison) sont distincts volontairement, conformément à la
structure du dataset Olist.

### `fact_evenements` — agrégats web / comportement

Chemin `s3a://lakehouse/gold/fact_evenements/`, partitionné `year/month`.
Grain : une ligne par `date` (`to_date(timestamp)`).

| Colonne | Type | Définition |
|---|---|---|
| `nb_events` | bigint | Événements du jour |
| `nb_users` | bigint | Utilisateurs distincts |
| `nb_page_views` | bigint | Événements `page_view` |
| `nb_add_to_cart` | bigint | Événements `add_to_cart` |
| `nb_purchases` | bigint | Événements `purchase` |
| `nb_sessions` | bigint | Sessions distinctes |
| `nb_sessions_with_cart` | bigint | Sessions avec au moins un `add_to_cart` |
| `nb_sessions_with_purchase` | bigint | Sessions avec au moins un `purchase` |
| `cart_abandon_rate` | double | Taux d'abandon panier : `1 - (nb_sessions_with_purchase / nb_sessions_with_cart)`, borné `[0,1]`, `null` si aucun panier ce jour |
| `year`, `month` | int | Partitions |

`cart_abandon_rate` est le seul KPI composite ; un `null` signale l'absence
de session avec panier, pas une erreur.

### `dim_produit` — dimension produit (SCD2 → état courant)

Chemin `s3a://lakehouse/gold/dim_produit/`, non partitionné, une ligne par
`product_id`. On garde la version la plus récente via
`Window.partitionBy("product_id").orderBy(valid_to DESC NULLS FIRST, valid_from DESC)`
(`NULLS FIRST` priorise l'enregistrement actif `valid_to IS NULL`).
Colonnes : `product_id`, `product_category_name` (portugais),
`category_name_english` (utilisée par `fact_transactions.category`),
`unit_price`, `product_weight_g`, dimensions physiques,
`valid_from`/`valid_to`.

### `dim_client` — dimension client enrichie

Chemin `s3a://lakehouse/gold/dim_client/`, non partitionné, une ligne par
`customer_id` (`groupBy` sur Silver source A, sans jointure).
Colonnes : `customer_id`, `customer_city`, `customer_state`, `nb_orders`
(commandes distinctes), `first_order_ts`, `last_order_ts`, `total_spent`
(somme `payment_value`).

### Jointures employées (volontairement minimales)

- `build_fact_transactions` : `df_a LEFT JOIN dim_produit ON product_id`
  (seulement `product_id`, `category_name_english`) — `dim_produit` est en
  cache et broadcasté (quelques Mo), donc sans shuffle.
- `build_fact_evenements` : `event_agg OUTER JOIN session_agg ON date`
  (agrégats journaliers, coût négligeable).

`dim_produit` et `dim_client` ne font aucune jointure. Les croisements
inter-sources massifs (transactions × événements, × catalogue complet) sont
volontairement écartés (critère « éviter les jointures coûteuses » du plan).

### KPI mesurés en expérimentation (S7)

Comparés en baseline (sans QG) vs gouverné (QG actifs) :

- **Commerciaux** (`fact_transactions`) : CA quotidien (`sum(revenue)` par
  `date`), commandes quotidiennes (`sum(nb_orders)`), CA par `category`, CA
  par `region`.
- **Comportementaux** (`fact_evenements`) : sessions/jour (`nb_sessions`),
  taux d'abandon panier (`cart_abandon_rate`), conversions
  (`nb_purchases / nb_sessions`).
- **Clients** (`dim_client`) : clients uniques (`count(customer_id)`), panier
  moyen (moyenne `total_spent`).
- **Produits** (`dim_produit` + `fact_transactions`) : produits actifs
  distincts, top catégories par `sum(nb_items)`.

## Structure du dépôt

```
.
├── docker-compose.yml           # Stack Docker : MinIO, Spark, Airflow, Postgres, Superset
├── Makefile                     # Cibles de pilotage : stack, pipeline, quality gates, dashboards BI, tests
├── .env.example                 # Gabarit des variables d'environnement (à copier en .env)
├── README.md                    # Documentation unique du dépôt (présentation, install, pipeline, KPI, structure)
├── docker/
│   └── superset/
│       └── Dockerfile               # Image Superset du projet : ajoute le driver PostgreSQL psycopg2 (persistant)
├── airflow/
│   ├── dags/
│   │   └── lakehouse_pipeline.py    # DAG orchestrateur : enchaîne Bronze, Silver, Gold avec quality gates et journal audit_runs
│   └── plugins/                     # Plugins Airflow montés dans le conteneur (vide par défaut)
├── spark/
│   ├── conf/                        # Configuration Spark montée dans le conteneur (vide par défaut)
│   └── jobs/
│       ├── ingest_bronze.py         # Ingère les 3 sources vers s3a://lakehouse/bronze/ en conservant le format d'origine, partitionné par date
│       ├── transform_silver.py      # Déduplication par clé métier, nettoyage des nulls critiques, normalisation des types, écriture Parquet Silver
│       └── aggregate_gold.py        # Construit 4 tables métier : dim_produit, dim_client, fact_transactions, fact_evenements
├── contracts/
│   ├── source_{a,b,c}.yaml          # Contrats Bronze : schéma, contraintes, clés primaires, règles de fraîcheur
│   └── silver/
│       └── source_{a,b,c}.yaml      # Contrats Silver : unicité composite, intégrité référentielle product_id vers source_c
├── great_expectations/
│   ├── great_expectations.yml
│   ├── expectations/
│   │   ├── bronze_source_{a,b,c}.json  # Suites d'expectations appliquées par le quality gate Bronze
│   │   └── silver_source_{a,b,c}.json  # Suites d'expectations Silver, avec FK dynamique résolue à l'exécution
│   └── checkpoints/
│       ├── bronze_checkpoint.yml       # Checkpoint Bronze (3 validations, ordre libre)
│       └── silver_checkpoint.yml       # Checkpoint Silver (source_c validée en premier pour la résolution FK)
├── scripts/
│   ├── generate_data.py                   # Génère les 3 sources A/B/C à partir des CSV Olist (Faker, seed reproductible, paramètre --scale)
│   ├── init_minio.sh                      # Crée le bucket lakehouse et les préfixes bronze/silver/gold/quality_reports dans MinIO
│   ├── init_superset.sh                   # Initialise la base Superset et crée l'utilisateur admin
│   ├── validate_bronze.py                 # Moteur du quality gate Bronze : charge les suites JSON et évalue les expectations en pandas, produit un rapport JSON + HTML
│   ├── validate_silver.py                 # Moteur du quality gate Silver : lit les Parquet depuis MinIO, résout les FK vers source_c dynamiquement
│   ├── upload_reports_minio.py            # Uploade les rapports JSON/HTML des quality gates vers s3a://lakehouse/quality_reports/
│   ├── export_gold_to_postgres.py         # Copie les 4 tables Gold Parquet (MinIO) dans le schéma PostgreSQL 'gold' utilisé par Superset
│   ├── export_quality_to_postgres.py      # Agrège audit_runs et les rapports JSON vers gold.qa_source_volumes et gold.qa_checks
│   ├── setup_superset_kpi_metier.py       # Crée la connexion Gold (PostgreSQL), le dataset et les 4 charts du dashboard KPI métier via l'API REST Superset
│   ├── setup_superset_kpi_qualite.py      # Crée les 3 datasets qualité et les 5 charts du dashboard KPI qualité via l'API REST Superset
│   ├── export_superset_dashboards.py      # Exporte les dashboards Superset au format ZIP versionnable (métadonnées, datasets, charts inclus)
│   ├── kpi_metier_fallback.py             # Regénère les 4 KPI métier en PNG via matplotlib, plan B utilisable si Superset est indisponible
│   ├── inject_corruptions.py              # S7 : produit data/corrupted_exp/<type>/ pour les 7 types + manifest JSONL de vérité terrain ; hardlinks pour les sources non ciblées
│   ├── run_experiments.py                 # S7 : orchestration séquentielle des 14 runs (7 types × {baseline, governed}), polling audit_runs, journal experiments/runs.csv
│   ├── collect_results.py                 # S7 : agrège les runs et produit experiments/results.csv (39 colonnes par run, dernière campagne par couple)
│   ├── analyze_s8_results.py              # S8 : analyse quantitative par type, écrit metrics_summary.csv et 4 figures matplotlib
│   ├── clean_experiments.sh               # S8 : nettoyage hygiène de campagne (MinIO bronze/silver/gold + logs locaux), dry-run par défaut
│   ├── requirements.txt                   # Dépendances Python des scripts exécutés depuis l'hôte
│   └── preuve/
│       └── spark_ui_proof.py              # Job Spark de preuve (lecture seule) soumis au cluster standalone pour la capture Spark UI du mémoire
├── superset/
│   └── dashboards/
│       ├── kpi_metier.zip                 # Dashboard KPI métier exporté (format natif Superset, réimportable)
│       └── kpi_qualite.zip                # Dashboard KPI qualité exporté (format natif Superset, réimportable)
├── tests/                                 # Tests et validations (lancés via le Makefile, voir « Commandes Make disponibles »)
│   ├── test_qg_corrupted.py               # Démonstration : supprime volontairement une colonne de source A et vérifie que le quality gate Bronze bloque le pipeline
│   ├── test_qg_silver_differential.py     # Démonstration : une transaction avec product_id orphelin passe Bronze mais est bloquée par le quality gate Silver
│   ├── test_audit_runs_failure.py         # Vérification : la table audit_runs reçoit une ligne complète même quand une étape du DAG échoue
│   ├── test_e2e_pipeline.py               # Test d'intégration : déclenche un run Airflow, attend sa complétion, puis vérifie les KPI servis par Superset
│   └── test_kpi_metier_values.py          # Réconcilie les KPI Superset avec un calcul direct sur les Parquet Gold via pyarrow.fs.S3FileSystem
├── data/
│   ├── initial/                           # CSV Olist d'origine (versionnés)
│   ├── generated/                         # Sortie de generate_data.py (gitignored)
│   └── corrupted_exp/                     # Datasets corrompus par inject_corruptions.py, un sous-dossier par type (gitignored)
├── experiments/
│   ├── results.csv                        # S7 : 14 lignes (7 types × {baseline, governed}), 39 colonnes par run
│   ├── runs.csv                           # S7 : journal de déclenchement (run_id, severity, rate_used, seed)
│   ├── analysis/
│   │   └── metrics_summary.csv            # S8 : métriques par type (33 colonnes : détection binaire, true positive, cardinalités, KPI deltas, durées, dedup excess)
│   ├── figures/                           # S8 : 4 graphiques matplotlib comparatifs (detection, KPI delta, durée, violations)
│   └── logs/                              # S7 : logs des campagnes orchestrées par run_experiments.py (gitignored)
├── reports/                               # Rapports locaux des quality gates (gitignored)
├── presentation/
│   ├── presentation.tex                   # Diaporama de soutenance (Beamer) : 16 slides principales + 9 annexes
│   ├── sections/                          # Une section LaTeX par partie du diaporama
│   ├── figures/                           # Captures et graphiques utilisés dans les slides
│   └── discours_oral.tex                  # Texte à dire à l'oral, slide par slide
└── docs/
    ├── cahier_des_charges/                # Cahier des charges PI1 (sources LaTeX + PDF compilé)
    ├── documentation_technique/           # Documentation technique complémentaire
    ├── memoire_pi2/                       # Mémoire PI2 (sources LaTeX + PDF)
    ├── figures_memoire/                   # Captures d'écran intégrées au mémoire (MinIO, Airflow, Superset, Spark UI)
    ├── plan_travail_operationnel/         # Plan opérationnel semaine par semaine
    ├── schema_execution_scripts_v3.pdf    # Schéma chronologique d'exécution des scripts du pipeline Lakehouse (vectoriel, intégré au mémoire)
    ├── schema_execution_scripts_v3.png    # Idem, rendu PNG haute résolution
    └── schema_execution_scripts_v3.svg    # Idem, rendu SVG
```

## Limites actuelles et suite prévue

Le projet est un MVP pédagogique. Les limites suivantes sont connues et
assumées :

- **Pas d'intégration continue**. Deux runs complets sur données
  propres servent de référence (`e2e_20260417_183142` pour la chaîne
  S5, `e2e_test_20260421_181824` pour les KPI de la campagne). La
  reproductibilité n'est pas testée en CI : les cibles `test-qg-*`,
  `test-audit-runs-failure` et `test-e2e` ne sont exécutées qu'à la
  main.
- **Fragilité environnementale**. Le run de référence n'a pu aboutir
  qu'après plusieurs ajustements runtime : OOM killer sur le
  scheduler, permissions sur `reports/`, GID du socket Docker. Les
  correctifs structurels (`mem_limit`, `group_add`, `DOCKER_GID`)
  sont versionnés, mais certaines étapes (`chmod 0777 reports/`)
  restent manuelles. La section "Prérequis d'environnement avancés"
  documente ces points.
- **Périmètre du quality gate Bronze**. `validate_bronze.py` lit
  `data/generated/` (le bind-mount pré-ingestion) plutôt que
  `s3a://lakehouse/bronze/` directement. Comme Bronze conserve le
  format d'origine, le comportement est identique, mais il existe un
  léger écart de sémantique avec la formulation initiale du plan.
- **Stack de restitution non fédérée**. Superset lit une copie
  matérialisée des tables Gold dans PostgreSQL, produite à la main
  via `make export-gold`. Trino (qui aurait permis de requêter les
  Parquet sans duplication) n'a pas été ajouté à la stack.
- **Score de détection réel : 6/7 corruptions vraiment détectées par
  les QG**, après l'analyse S8 et la campagne 7 post-nettoyage. Le
  7e cas (`duplicate`) est mécaniquement corrigé par la
  déduplication métier de `transform_silver` avant d'atteindre la
  QG Silver et n'est donc pas bloqué par la gouvernance. Une
  mesure quantitative complémentaire
  (`excess_silver_dropped_dedup_a`, signal post-dedup) permet de
  chiffrer la corruption a posteriori : 44 853 sur le run baseline
  duplicate, exactement le nombre injecté selon le manifest. Cette
  distinction entre *violation contractuelle bloquante* et
  *correction silencieuse par transformation* est développée en
  détail dans le chapitre 8 du mémoire.
- **Détection partielle de `late_data`**. La fenêtre temporelle
  `[2023-04-01, 2025-04-30]` calibrée pour ne pas casser le golden
  path n'attrape que ~1.5 % des décalages (8 515 sur 560 255).
  Le DAG est bien bloqué (suffisant pour le livrable binaire) mais
  la quantification est sous-évaluée. Une règle plus stricte
  (`year(timestamp) == year_partition`) est documentée comme
  amélioration post-analyse non activée — l'activer changerait le
  protocole expérimental et ne pourrait pas être comparé aux
  résultats actuels.
- **Contamination entre runs de campagne**. Les 14 runs écrivent
  dans le même bucket et `partitionOverwriteMode=dynamic` n'écrase
  que les partitions reproduites par le run courant. Des partitions
  résiduelles (année 2022, laissées par le baseline `late_data`) ont
  été relues par les deux baselines suivants et faussent leur écart
  KPI sur `fact_evenements` (`impossible_value`, `invalid_type`).
  `make clean-experiments` corrige le problème mais n'a pas été
  appliqué entre chaque run de la campagne 7, par manque de temps.
- **Pas de métrique CPU/RAM par run**. Le coût de la gouvernance
  est mesuré uniquement par la durée DAG (`relative_duration_pct`
  dans `metrics_summary.csv`). Mesures système hors périmètre PI2.

Ces limites, le surcoût du dispositif et les perspectives (quality gate
avant déduplication, format Lakehouse natif type Delta Lake ou Iceberg,
Trino, observabilité) sont discutés dans le chapitre 8 du mémoire.

## Documentation

Toute la documentation du dépôt est centralisée dans **ce README**. Les
documents LaTeX et les artefacts d'expérimentation complètent l'ensemble :

- **Mémoire PI2** : `docs/memoire_pi2/` (sources LaTeX + PDF). C'est le
  document de référence : conception (chapitre 4), implémentation (5),
  protocole expérimental (6), résultats (7), conclusion avec limites et
  perspectives (8). Les captures d'écran qu'il intègre sont dans
  `docs/figures_memoire/`.
- **Diaporama de soutenance** : `presentation/` (sources Beamer +
  `presentation.pdf`, texte d'oral slide par slide dans
  `discours_oral.pdf`).
- **Cahier des charges (PI1)** : `docs/cahier_des_charges/` (PDF + LaTeX).
- **Documentation technique** : `docs/documentation_technique/`.
- **Plan de travail opérationnel** : `docs/plan_travail_operationnel/` (PDF + `.tex`).
- **KPI de la couche Gold** : section « KPI de la couche Gold » plus haut
  dans ce README (tables, grain, colonnes, jointures, KPI mesurés en
  expérimentation).
- **Schéma chronologique d'exécution des scripts** :
  [`docs/schema_execution_scripts_v3.pdf`](docs/schema_execution_scripts_v3.pdf)
  (PNG et SVG également disponibles ; intégré au mémoire en figure 9).
- **Résultats expérimentaux (données brutes)** : `experiments/results.csv`,
  `experiments/analysis/metrics_summary.csv`, et les figures
  `experiments/figures/{detection_per_type,kpi_delta_baseline,duration_compare,violations_count}.png`.
  Lecture analysée : chapitres 7 et 8 du mémoire et sections S7/S8
  ci-dessus.
- **Dashboards Superset** : ZIP réimportables
  `superset/dashboards/kpi_metier.zip` et `kpi_qualite.zip` (réimport via
  l'UI Superset, *Settings -> Import dashboards*, ou l'API).

## Auteur

Maxime Bronny, Master 1 Informatique, spécialité Big Data, Université
Paris 8 (année universitaire 2025-2026).
