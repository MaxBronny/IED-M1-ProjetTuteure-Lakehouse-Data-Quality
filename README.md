# Lakehouse Bronze / Silver / Gold avec Quality Gates

<p align="center">
  <img src="docs/Page_de_presentation_memoire.png" alt="Page de présentation du mémoire" width="450">
</p>

Projet tuteuré de Master 1 Informatique, parcours Big Data (Université Paris 8, année 2025-2026).
Auteur : Maxime Bronny.

## 1. Présentation du projet

Dans un pipeline de données classique, une donnée défectueuse (colonne renommée, valeur manquante,
doublon, montant aberrant, fichier arrivé en retard) traverse les traitements sans les faire échouer.
Les indicateurs produits en bout de chaîne sont faux et personne n'est prévenu.

Ce projet est un MVP de plateforme de données organisée en trois couches (Bronze, Silver, Gold),
avec des contrôles de qualité placés entre les couches. Ces contrôles, appelés quality gates,
sont écrits sous forme de règles versionnées avec le code. Quand une règle critique n'est pas
respectée, le pipeline s'arrête avant que la donnée n'atteigne la couche métier et les dashboards.

Le projet tourne entièrement en local avec Docker Compose. Les données d'entrée sont construites
à partir du jeu de données public Olist (commerce en ligne brésilien), fourni dans `data/initial/`.

Source des données : [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce),
publié sur Kaggle sous licence CC BY-NC-SA 4.0.

## 2. Objectifs du projet

- Ingérer trois sources de formats différents (CSV, JSON Lines, Parquet).
- Stocker les données dans un stockage objet compatible S3, en trois couches Bronze / Silver / Gold.
- Nettoyer et transformer les données avec Spark (typage, normalisation, dédoublonnage).
- Décrire chaque source par un contrat de données (YAML) et le traduire en règles exécutables.
- Vérifier ces règles après Bronze et après Silver, et bloquer le pipeline sur une règle critique.
- Orchestrer l'ensemble avec Airflow et garder une trace d'audit de chaque exécution.
- Produire des tables agrégées (faits et dimensions) pour l'analyse.
- Exposer des indicateurs métier et des indicateurs de qualité dans Superset.
- Mesurer l'apport des quality gates par une campagne d'injection de corruptions.

## 3. Architecture générale

Le cheminement d'une exécution est le suivant :

```mermaid
flowchart LR
    S[Sources<br>CSV / JSONL / Parquet] --> B[Bronze<br>MinIO]
    B --> QB{Quality gate<br>Bronze}
    QB -->|OK| SV[Silver<br>MinIO]
    QB -->|échec critique| STOP1[Pipeline arrêté]
    SV --> QS{Quality gate<br>Silver}
    QS -->|OK| G[Gold<br>MinIO]
    QS -->|échec critique| STOP2[Pipeline arrêté]
    G --> PG[(PostgreSQL<br>schéma gold + audit_runs)]
    PG --> SU[Superset<br>KPI métier / KPI qualité]
```

- Airflow orchestre les étapes dans un seul DAG, `lakehouse_pipeline`.
- Spark exécute l'ingestion Bronze, la transformation Silver et l'agrégation Gold.
- MinIO héberge les trois couches dans un seul bucket `lakehouse` (préfixes `bronze/`, `silver/`,
  `gold/`, `quality_reports/`).
- PostgreSQL stocke les métadonnées d'Airflow, la table d'audit `audit_runs` et une copie des tables
  Gold lue par Superset.
- Superset affiche deux dashboards, un pour les KPI métier et un pour les KPI qualité.

Chaque quality gate est un script Python. Un code retour différent de 0 fait échouer la tâche
Airflow et les tâches suivantes ne sont pas lancées.

## 4. Stack technique

| Technologie | Utilisation dans le projet |
|---|---|
| Python 3 | scripts de génération de données, quality gates, exports, tests, campagne expérimentale |
| Apache Spark 3.5.3 (PySpark) | jobs Bronze, Silver et Gold, lecture et écriture S3A vers MinIO |
| Apache Airflow 2.9.3 | orchestration du DAG et écriture de la table d'audit |
| MinIO | stockage objet compatible S3 pour les trois couches et l'archivage des rapports |
| PostgreSQL 15 | base d'Airflow, table `audit_runs`, schéma `gold` exposé à Superset |
| Apache Superset | dashboards KPI métier et KPI qualité |
| Docker / Docker Compose | déploiement local des 8 services |
| Great Expectations (format) | écriture des règles de qualité en suites JSON au format Great Expectations |
| Pandas / PyArrow | moteur d'évaluation des règles dans les quality gates, lecture des Parquet |
| Faker | génération de données synthétiques à partir des CSV Olist |
| Make | point d'entrée des commandes (`make help`) |

Le paquet Great Expectations lui-même n'est pas installé dans les conteneurs. Les suites sont
lues et évaluées par un moteur léger écrit dans le projet (voir la section 6).

## 5. Architecture Bronze / Silver / Gold

### Bronze

Zone d'ingestion brute. Le job `spark/jobs/ingest_bronze.py` lit les fichiers de
`data/generated/` et les écrit dans `s3a://lakehouse/bronze/<source>/` sans transformation,
en conservant le format d'origine et en découpant par date.

| Source | Contenu | Format | Partitionnement |
|---|---|---|---|
| `source_a` | transactions e-commerce (commande x article x paiement x client) | CSV journalier | year / month / day |
| `source_b` | événements de navigation (login, page_view, add_to_cart, purchase, logout) | JSON Lines journalier | year / month / day |
| `source_c` | référentiel produits avec historique (`valid_from` / `valid_to`) | Parquet mensuel | year / month |

### Silver

Le job `spark/jobs/transform_silver.py` relit Bronze et écrit des Parquet nettoyés dans
`s3a://lakehouse/silver/<source>/`, avec le même partitionnement. Traitements réalisés :

- typage : montants en `double`, horodatages en `timestamp` ;
- normalisation des chaînes : suppression des espaces, chaîne vide remplacée par null,
  ville et type de paiement en minuscules, état en majuscules, catégories en minuscules ;
- aplatissement du champ `metadata` des événements en colonnes `device`, `browser`, `page` ;
- rejet des lignes dont une colonne critique est nulle (identifiants, horodatage) ;
- dédoublonnage sur la clé métier de chaque source (on garde une seule ligne par clé) ;
- ajout des colonnes de partition `year`, `month`, `day`.

Le job écrit aussi un fichier `reports/silver_counts_<run_id>.json` avec les volumes avant et
après nettoyage, réutilisé par l'audit et par la campagne expérimentale.

### Gold

Le job `spark/jobs/aggregate_gold.py` construit quatre tables dans `s3a://lakehouse/gold/` :

| Table | Contenu |
|---|---|
| `fact_transactions` | achats de `source_a` agrégés par date, catégorie de produit et région (état du client), partitionnée year / month |
| `fact_evenements` | événements de `source_b` agrégés par jour : sessions, pages vues, paniers, achats, taux d'abandon, partitionnée year / month |
| `dim_produit` | une ligne par produit dans son état le plus récent, à partir de l'historique de `source_c` |
| `dim_client` | une ligne par client : nombre de commandes, première et dernière commande, montant total |

Les écritures Spark utilisent `partitionOverwriteMode=dynamic` : relancer un job ne réécrit que
les partitions concernées. Un fichier `reports/gold_counts_<run_id>.json` donne le nombre de lignes
de chaque table.

## 6. Qualité des données

### Contrats de données

Chaque source a un contrat YAML dans `contracts/` (Bronze) et `contracts/silver/` (Silver). Un
contrat décrit la source (format, cadence, chemin, partitionnement), son schéma (colonnes, types,
nullabilité, bornes, énumérations, expressions régulières) et ses règles de qualité. Les contrats
ne sont pas lus à l'exécution : ils sont la référence lisible, et les suites d'expectations en sont
la traduction exécutable. Chaque suite indique son contrat dans `meta.contract`.

### Suites d'expectations

Les règles sont écrites dans `great_expectations/expectations/` au format des suites Great
Expectations (un fichier JSON par source et par couche) :

| Suite | Règles | Exemples |
|---|---|---|
| `bronze_source_a.json` | 17 | colonnes attendues, non-nullité, bornes de prix, regex sur l'état, énumération des types de paiement |
| `bronze_source_b.json` | 12 | colonnes attendues, unicité de `event_id`, énumération des types d'événement |
| `bronze_source_c.json` | 12 | colonnes attendues, bornes des dimensions produit |
| `silver_source_a.json` | 13 | unicité de la clé composée, bornes, intégrité référentielle vers le catalogue |
| `silver_source_b.json` | 12 | unicité de `event_id`, fenêtre temporelle, énumérations |
| `silver_source_c.json` | 9 | unicité de la clé composée, bornes |

Chaque règle porte une sévérité dans `meta.severity` :

- `critical` (valeur par défaut) : un échec bloque le pipeline ;
- `warning` : l'échec est signalé dans le rapport mais ne bloque pas.

### Moteur d'évaluation

Point important : le runtime Great Expectations n'est pas utilisé. Les suites sont au format Great
Expectations, mais leur évaluation est faite par un moteur écrit dans le projet
(`scripts/validate_bronze.py`), basé sur pandas et PyArrow. Il prend en charge huit types de
règles : `expect_table_columns_to_match_set`, `expect_column_to_exist`,
`expect_column_values_to_not_be_null`, `expect_column_values_to_be_between`,
`expect_column_values_to_be_in_set`, `expect_column_values_to_match_regex`,
`expect_column_values_to_be_unique` et `expect_compound_columns_to_be_unique`.

Ce choix évite d'installer Great Expectations dans les conteneurs Airflow tout en gardant un format
de règles standard. En contrepartie, les fonctionnalités du runtime complet (checkpoints, data docs,
profiling) ne sont pas disponibles. Les fichiers `great_expectations/checkpoints/` et
`great_expectations.yml` sont présents pour respecter la structure d'un projet Great Expectations
mais ne sont lus par aucun script.

### Les deux quality gates

| Quality gate | Script | Ce qu'il lit | Ce qu'il vérifie |
|---|---|---|---|
| Bronze | `scripts/validate_bronze.py` | les fichiers sources du run, dans `data/<sous-dossier>/` | schéma, types, valeurs nulles, bornes, énumérations, regex |
| Silver | `scripts/validate_silver.py` | les Parquet Silver téléchargés depuis MinIO | unicité, bornes, fenêtre temporelle, intégrité référentielle |

Le quality gate Silver résout les références entre sources : un `value_set` de la forme
`$ref:source_c.product_id` est remplacé par les identifiants réels du catalogue, ce qui permet de
détecter une clé produit orpheline dans les transactions ou les événements.

Code retour des deux scripts : 0 si toutes les règles critiques passent, 1 si au moins une échoue,
2 en cas d'erreur technique (fichier absent, connexion MinIO impossible). Chaque exécution produit
un rapport JSON et un rapport HTML dans `reports/`.

Les deux scripts peuvent être lancés à la main : `make validate-bronze` (sur `data/generated/`)
et `make validate-silver` (stack active requise).

## 7. Orchestration du pipeline

Le DAG `lakehouse_pipeline` (`airflow/dags/lakehouse_pipeline.py`) enchaîne neuf tâches. Il n'a
pas de planification (`schedule=None`) : il est déclenché à la main ou par les scripts de campagne.

```text
init_audit_runs -> register_run_start -> ingest_bronze -> qg_bronze
    -> transform_silver -> qg_silver -> aggregate_gold -> upload_qg_reports
                                                       -> register_run_end
```

| Tâche | Type | Rôle |
|---|---|---|
| `init_audit_runs` | Python | crée la table `audit_runs` dans PostgreSQL si elle n'existe pas |
| `register_run_start` | Python | insère la ligne du run (`run_id`, date de début, statut `running`) |
| `ingest_bronze` | Bash | `spark-submit` du job Bronze dans le conteneur Spark |
| `qg_bronze` | Bash | quality gate Bronze sur les fichiers sources |
| `transform_silver` | Bash | `spark-submit` du job Silver |
| `qg_silver` | Bash | quality gate Silver sur les Parquet Silver |
| `aggregate_gold` | Bash | `spark-submit` du job Gold |
| `upload_qg_reports` | Bash | envoie les rapports de `reports/` vers `quality_reports/` dans MinIO |
| `register_run_end` | Python | complète la ligne d'audit : date de fin, statut, volumes Bronze / Silver / Gold |

Les tâches Bash lancent `spark-submit` par `docker exec` dans le conteneur `lakehouse_spark_master`,
en mode `local[2]`. Le scheduler Airflow a pour cela accès au socket Docker de la machine.

Les deux dernières tâches ont `trigger_rule="all_done"` : elles s'exécutent même si un quality gate
a échoué, pour que les rapports soient archivés et que l'audit soit complet.

Deux paramètres peuvent être modifiés au déclenchement :

- `enable_quality_gates` : `false` désactive le blocage (mode baseline de la campagne) ;
- `data_subdir` : sous-dossier de `data/` à ingérer, `generated` par défaut, par exemple
  `corrupted_exp/null_spike` pour un jeu corrompu.

## 8. Structure du projet

```text
.
├── airflow/dags/lakehouse_pipeline.py   DAG Airflow (9 tâches)
├── spark/jobs/                          ingest_bronze.py, transform_silver.py, aggregate_gold.py
├── scripts/
│   ├── generate_data.py                 construit les sources A / B / C à partir des CSV Olist
│   ├── validate_bronze.py               quality gate Bronze et moteur d'évaluation des suites
│   ├── validate_silver.py               quality gate Silver (Parquet MinIO, références $ref)
│   ├── upload_reports_minio.py          archivage des rapports dans MinIO
│   ├── export_gold_to_postgres.py       copie des tables Gold dans PostgreSQL
│   ├── export_quality_to_postgres.py    métriques qualité (audit + rapports) dans PostgreSQL
│   ├── setup_superset_kpi_metier.py     création du dashboard KPI métier par l'API Superset
│   ├── setup_superset_kpi_qualite.py    création du dashboard KPI qualité
│   ├── export_superset_dashboards.py    export des dashboards en ZIP
│   ├── kpi_metier_fallback.py           KPI métier en PNG (matplotlib) si Superset est indisponible
│   ├── inject_corruptions.py            injection des 7 types de corruption dans les données
│   ├── run_experiments.py               campagne : injection puis déclenchement des runs
│   ├── collect_results.py               consolidation des runs dans experiments/results.csv
│   ├── analyze_s8_results.py            métriques de synthèse et figures
│   ├── run_all.sh                       enchaînement complet appelé par make all
│   ├── clean_experiments.sh             nettoyage des couches MinIO avant une campagne
│   ├── init_minio.sh, init_superset.sh  initialisation du bucket et du compte Superset
│   └── requirements.txt                 dépendances Python côté machine hôte
├── contracts/                           contrats de données Bronze (source_*.yaml) et Silver (silver/)
├── great_expectations/expectations/     suites de règles JSON (bronze_*.json, silver_*.json)
├── tests/                               tests lancés par le Makefile (5 scripts)
├── data/initial/                        CSV Olist d'origine, seules données livrées
├── experiments/                         résultats, analyse, figures et journaux de la campagne
├── reports/                             rapports JSON / HTML des quality gates des runs livrés
├── superset/dashboards/                 exports réimportables des deux dashboards
├── docs/                                cahier des charges, documentation technique, mémoire et sa page de présentation, schéma d'exécution
├── presentation/                        diaporama de soutenance
├── docker/superset/Dockerfile           image Superset avec le driver PostgreSQL
├── docker-compose.yml                   les 8 services
├── Makefile                             toutes les commandes (make help, make all)
└── .env.example                         variables d'environnement à copier en .env
```

## 9. Installation et prérequis

- Linux ou macOS, Docker Engine avec Docker Compose v2, `make`.
- Python 3.10 ou plus sur la machine hôte : la génération des données, la configuration de
  Superset, les tests et la campagne expérimentale s'exécutent hors conteneurs.
- Espace disque : environ 10 Go pour un run à `--scale 1`. La volumétrie de la campagne
  (`--scale 20`) occupe 8,5 Go de données générées, 53 Go de jeux corrompus et une dizaine de Go
  dans MinIO.
- Mémoire : le quality gate Bronze charge chaque source en mémoire avec pandas. À `--scale 20`,
  la source B dépasse 16 Go. Le scheduler Airflow est limité à 48 Go dans `docker-compose.yml`
  (`mem_limit`), valeur à adapter à la machine.
- Le scheduler utilise le socket Docker : `DOCKER_GID` dans `.env` doit être le GID du groupe
  `docker` de la machine (`stat -c '%g' /var/run/docker.sock`).

Dépendances Python côté hôte (`scripts/requirements.txt`) : pandas, pyarrow, faker, tqdm,
minio, requests, matplotlib.

## 10. Lancement du projet

Tout en une commande, depuis la racine du projet :

```bash
cp .env.example .env            # ajuster DOCKER_GID si besoin
make all                        # stack, init, données (SCALE=1), run du DAG, dashboards
```

`make all` appelle `scripts/run_all.sh`, qui enchaîne les étapes détaillées ci-dessous, attend la
fin du run en affichant l'état des tâches, puis construit les deux dashboards. `make all SCALE=20`
reproduit la volumétrie de la campagne. Le code retour vaut 1 si un quality gate a bloqué le
pipeline.

Les mêmes étapes, une par une :

```bash
# 1. Configuration et démarrage des services
cp .env.example .env            # ajuster DOCKER_GID si besoin
make up                         # démarre les 8 services (crée aussi reports/)
make init                       # bucket MinIO + compte admin Superset

# 2. Génération des données d'entrée (dans data/generated/)
python3 -m venv .venv
.venv/bin/pip install -r scripts/requirements.txt
.venv/bin/python scripts/generate_data.py --scale 1 --seed 42

# 3. Déclenchement du pipeline
docker exec lakehouse_airflow_scheduler airflow dags unpause lakehouse_pipeline
docker exec lakehouse_airflow_scheduler airflow dags trigger \
    --run-id "run_$(date -u +%Y%m%d_%H%M%S)" lakehouse_pipeline

# 4. Une fois le run terminé : dashboards Superset
make kpi-metier                 # tables Gold dans PostgreSQL + dashboard KPI métier
make kpi-qualite                # métriques qualité dans PostgreSQL + dashboard KPI qualité
make test-kpi-values            # vérifie que Superset affiche les valeurs calculées sur Gold
```

Le DAG peut aussi être déclenché depuis l'interface Airflow (bouton *Trigger DAG*). Le suivi des
tâches se fait dans cette interface. À `--scale 20`, un run complet dure environ 35 minutes sur la
machine de test (16 cœurs, 62 Go), dont une vingtaine pour la transformation Silver.

Le job Bronze peut être lancé seul avec `make ingest`. La première exécution Spark télécharge les
connecteurs `hadoop-aws`, ce qui prend environ une minute.

Arrêt :

```bash
make down       # arrête les services, les volumes sont conservés
make clean      # arrête et supprime les volumes (remise à zéro)
```

Campagne expérimentale (environ 7 heures à `--scale 20`) :

```bash
make clean-experiments ARGS="--yes"                        # vide bronze/, silver/, gold/ dans MinIO
.venv/bin/python scripts/run_experiments.py --sequential   # 7 injections puis 14 runs en série
.venv/bin/python scripts/collect_results.py                # -> experiments/results.csv
python3 scripts/analyze_s8_results.py                      # -> metrics_summary.csv et figures
```

Un run propre sur `data/generated/` doit avoir réussi sur des couches MinIO vides avant
`collect_results.py` : il sert de référence pour calculer les écarts de KPI des runs sans
quality gates.

## 11. Accès aux services

| Service | Adresse | Identifiants (valeurs de `.env.example`) |
|---|---|---|
| Airflow | http://localhost:8082 | `admin` / `admin` |
| MinIO console | http://localhost:9001 | `minioadmin` / `minioadmin` |
| MinIO API S3 | http://localhost:9000 | mêmes identifiants |
| Superset | http://localhost:8088 | `admin` / `admin` |
| Spark master UI | http://localhost:8080 | aucun |
| Spark worker UI | http://localhost:8081 | aucun |
| PostgreSQL | localhost:5432 | `airflow` / `airflow`, base `airflow` |

Ces identifiants sont ceux du gabarit `.env.example`. Ils sont à changer avant toute exposition
en dehors de la machine.

## 12. Déroulement du pipeline

Ce qui se passe quand un run est déclenché :

1. Airflow crée la ligne du run dans `audit_runs` avec le statut `running`.
2. Spark lit les fichiers de `data/generated/` (ou du sous-dossier indiqué) et les copie dans
   Bronze, découpés par date, sans les modifier.
3. Le quality gate Bronze vérifie les fichiers sources contre les suites Bronze. Une règle critique
   en échec produit un rapport, met la tâche en erreur et arrête le run.
4. Spark lit Bronze, nettoie, dédoublonne et écrit Silver en Parquet.
5. Le quality gate Silver télécharge les Parquet Silver et vérifie unicité, bornes, fenêtre
   temporelle et références vers le catalogue produits. Même logique de blocage.
6. Spark construit les deux tables de faits et les deux dimensions dans Gold.
7. Les rapports de `reports/` sont archivés dans MinIO sous `quality_reports/`.
8. La ligne d'audit est complétée : statut final (`success` ou `failed`), date de fin, nombre de
   lignes Bronze, Silver et Gold lus dans les fichiers de comptage écrits par les jobs.

Les étapes 7 et 8 ont lieu dans tous les cas. Un run bloqué en Bronze prend environ 7 minutes à
`--scale 20`, contre 35 pour un run complet : la détection se fait avant les traitements coûteux.

Les dashboards ne sont pas rafraîchis par le DAG. `make kpi-metier` et `make kpi-qualite` copient
les données dans PostgreSQL et recréent les dashboards par l'API Superset.

## 13. Résultats produits

| Résultat | Où | Contenu |
|---|---|---|
| Bronze | `lakehouse/bronze/<source>/` | copie brute des sources, format d'origine, partitions par date |
| Silver | `lakehouse/silver/<source>/` | Parquet nettoyés et dédoublonnés |
| Gold | `lakehouse/gold/<table>/` | `fact_transactions`, `fact_evenements`, `dim_produit`, `dim_client` |
| Rapports de qualité | `reports/` et `lakehouse/quality_reports/` | `bronze_report_*` et `silver_report_*` (JSON et HTML), `silver_counts_*.json`, `gold_counts_*.json` |
| Audit | table `audit_runs` (PostgreSQL) | `run_id`, `commit_hash`, dates, `status`, `bronze_rows`, `silver_rows`, `gold_rows`, `details` |
| Tables PostgreSQL | schéma `gold` | copie des 4 tables Gold, plus `qa_checks` et `qa_source_volumes` pour la qualité |
| Dashboard KPI métier | Superset | CA total, nombre de transactions, CA par catégorie, évolution du CA |
| Dashboard KPI qualité | Superset | fraîcheur du pipeline, volume ingéré par jour, taux de complétude, taux de doublons, taux d'échec des règles par couche et par source |
| Campagne expérimentale | `experiments/` | `results.csv` (14 runs), `runs.csv`, `analysis/metrics_summary.csv`, `analysis/detection_analysis.md`, 4 figures, journaux |

Les exports des deux dashboards sont dans `superset/dashboards/` et peuvent être réimportés dans
Superset.

La campagne livrée dans `experiments/` a été rejouée les 4 et 5 septembre 2026 sur une installation
neuve de ce dépôt. Sept types de corruption (`schema_drift`, `null_spike`, `duplicate`, `outlier`,
`late_data`, `impossible_value`, `invalid_type`) ont été injectés, chacun exécuté avec et sans
quality gates. Six corruptions sur sept sont bloquées avant Gold, quatre en Bronze et deux en
Silver ; le cas `duplicate` est corrigé silencieusement par le dédoublonnage Silver. Aucun faux
positif sur les runs sans corruption. Ces résultats reproduisent ceux de la campagne du 28 avril
2026 présentée dans le mémoire (mêmes couches de détection, mêmes volumes).

## 14. Limites du MVP

- Environnement local en Docker Compose, sans haute disponibilité ni reprise sur panne.
- Spark tourne en mode `local[2]` dans le conteneur master. Le worker déclaré dans le compose
  n'est pas utilisé par le DAG : le passage en mode cluster n'a pas été fait.
- Pas de format de table transactionnel (Delta Lake, Iceberg, Hudi) : les couches sont des fichiers
  Parquet, CSV et JSON partitionnés. Pas de gestion de versions ni de transactions ACID.
- Le runtime Great Expectations n'est pas embarqué. Le moteur maison ne couvre que huit types de
  règles et charge chaque source entièrement en mémoire avec pandas, ce qui limite la volumétrie
  (48 Go alloués au scheduler pour `--scale 20`).
- Le quality gate Bronze lit les fichiers sources locaux, pas la couche Bronze dans MinIO. Les deux
  contiennent les mêmes données, mais ce n'est pas une lecture de la couche elle-même.
- Le DAG n'a pas de planification : les runs sont déclenchés à la main.
- Sécurité simplifiée : identifiants par défaut dans `.env.example`, pas de chiffrement, socket
  Docker monté dans le scheduler.
- Les dashboards sont recréés par script après chaque run, pas mis à jour automatiquement.
- Les données sont synthétiques, générées à partir d'Olist. Les volumes de la campagne
  (`--scale 20`) sont artificiellement gonflés pour tester le comportement à l'échelle.

## 15. Contexte académique

Projet réalisé dans le cadre du Master 1 Informatique, parcours Big Data, Université Paris 8,
année 2025-2026. Les documents associés (cahier des charges, documentation technique, mémoire,
schéma d'exécution) sont dans `docs/` et le diaporama de soutenance dans `presentation/`.
