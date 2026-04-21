# Bilan de session — S5 (Lakehouse Bronze/Silver/Gold)

Date : 2026-04-17
Branche : `S4` (non encore poussée, modifs S5 non committées à la clôture de cette session)
Dernier commit parent : `e953e42 docs(S4): mettre le README a jour avec l'etat reel fin S4`

---

## Résumé en 5 lignes

Cette session a bouclé la semaine S5 du plan : couche Gold opérationnelle
(job Spark `aggregate_gold.py` + 4 tables métier), DAG Airflow complet
bout-en-bout (`ingest_bronze → qg_bronze → transform_silver → qg_silver
→ aggregate_gold`), table d'audit PostgreSQL `audit_runs` alimentée avec
`run_id` / `commit_hash` / volumes par couche, exécution bout-en-bout
réelle validée (DagRun `success`, 31 M lignes Bronze → 2,35 M lignes Gold),
sections mémoire Gold / Orchestration / Audit enrichies.

---

## Ce qui a été livré

### 1. Couche Gold (code Spark) — `spark/jobs/aggregate_gold.py`

Job PySpark MVP, rejouable, qui lit Silver et écrit 4 tables Gold sous
`s3a://lakehouse/gold/` :

- **`fact_transactions/`** (Parquet partitionné `year/month`) — grain
  `(date, category, region)`. Métriques : `nb_orders`, `nb_items`,
  `revenue`, `freight_total`, `payment_total`. Jointure gauche sur
  `dim_produit` pour la catégorie ; valeur `unknown` / `UNK` par défaut.
- **`dim_produit/`** (Parquet) — une ligne par `product_id`, état le plus
  récent via fenêtre `row_number` ordonnée `valid_to DESC NULLS FIRST,
  valid_from DESC`. Robuste même quand les données générées n'ont aucun
  enregistrement actif `valid_to IS NULL` (cas du MVP).
- **`dim_client/`** (Parquet) — par `customer_id`, enrichie de
  `nb_orders`, `first_order_ts`, `last_order_ts`, `total_spent`,
  `customer_city`, `customer_state`.
- **`fact_evenements/`** (Parquet partitionné `year/month`) — grain `date`,
  indicateurs quotidiens (`nb_events`, `nb_users`, `nb_page_views`,
  `nb_add_to_cart`, `nb_purchases`, `nb_sessions`, `nb_sessions_with_cart`,
  `nb_sessions_with_purchase`) et KPI composé `cart_abandon_rate`
  (null si dénominateur 0).

Extensions techniques :

- CLI `--run-id` pour nommer le rapport volumes `gold_counts_<run_id>.json`.
- Mode `overwrite` dynamique aligné sur Bronze/Silver.
- Credentials lus via env (`MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`),
  pas de valeur en dur.

### 2. DAG Airflow complet — `airflow/dags/lakehouse_pipeline.py`

Passé de 5 tâches (S4) à **9 tâches** (S5), réécrit :

```
init_audit_runs
  → register_run_start
    → ingest_bronze → qg_bronze
    → transform_silver → qg_silver → aggregate_gold
        ↘ upload_qg_reports  (trigger_rule=all_done)
        ↘ register_run_end   (trigger_rule=all_done)
```

- Les 5 tâches métier (`BashOperator`) utilisent un préfixe `spark-submit`
  factorisé `_SPARK_SUBMIT_PREFIX` qui propage
  `MINIO_ROOT_USER`/`MINIO_ROOT_PASSWORD`, `AIRFLOW_RUN_ID` et
  `REPORT_DIR=/opt/reports` via `docker exec -e`.
- Les 3 tâches d'audit (`PythonOperator`) parlent directement à
  PostgreSQL via `psycopg2` (déjà présent dans l'image Airflow).
- `register_run_end` et `upload_qg_reports` sont en `trigger_rule=all_done`
  pour tracer même les runs en échec.

### 3. Table d'audit PostgreSQL — `audit_runs`

Créée idempotement par la tâche `init_audit_runs` (DDL
`CREATE TABLE IF NOT EXISTS`) :

```sql
CREATE TABLE IF NOT EXISTS audit_runs (
    run_id       TEXT PRIMARY KEY,
    commit_hash  TEXT,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at  TIMESTAMPTZ,
    status       TEXT NOT NULL DEFAULT 'running',
    bronze_rows  BIGINT,
    silver_rows  BIGINT,
    gold_rows    BIGINT,
    details      JSONB
);
```

- `commit_hash` lu au runtime depuis `/opt/airflow/git/HEAD` (avec
  déréférencement de ref ou lecture de `packed-refs`), sans dépendance
  shell.
- `bronze_rows` / `silver_rows` agrégés depuis
  `reports/silver_counts_<run_id>.json` ; `gold_rows` depuis
  `reports/gold_counts_<run_id>.json`.
- `details` JSONB : dictionnaire complet par source (Silver) et par
  table (Gold), plus chemins des fichiers de rapport.
- Cohérence assurée par le nommage `_<run_id>` des rapports, sans XCom.

### 4. Adaptations des scripts existants

- `spark/jobs/transform_silver.py` : ajout CLI `--run-id`,
  rapport renommé `silver_counts_<run_id>.json`, lecture optionnelle de
  `AIRFLOW_RUN_ID` en env.
- `scripts/validate_bronze.py` : **load_source_b** réécrit avec
  `pyarrow.json.read_json` (parser C++, représentation colonnaire).
  L'ancienne version construisait une liste Python de 28 M dicts →
  explosion de RAM. Contrat Bronze conservé : la colonne `metadata`
  reste présente (le flatten est la responsabilité de Silver).
- `scripts/validate_silver.py` : **load_silver_source** reconstruit
  les colonnes de partitionnement `year/month/day` depuis le chemin
  MinIO (regex `(year|month|day)=(\d+)`). Sans ce patch, les
  expectations Silver échouent avec `colonnes manquantes :
  {'month', 'year', 'day'}` parce que `pd.read_parquet(BytesIO)` perd
  les partitions encodées dans le path.

### 5. Infrastructure — `docker-compose.yml` + `.env.example` / `.env`

Scheduler et webserver Airflow :

- Env ajoutés : `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`,
  `POSTGRES_HOST`, `POSTGRES_PORT`.
- Volume ajouté : `./.git:/opt/airflow/git:ro` (lecture commit hash).

Scheduler spécifiquement :

- `group_add: [${DOCKER_GID:-128}]` (accès au socket Docker pour
  `docker exec` vers `spark-master` ; sans ça, permission denied).
- `mem_limit: 16g` (chargement de 8,2 GB JSONL en pandas dépasse
  largement 4 GB).

Spark-master :

- Volume ajouté `./reports:/opt/reports` pour écrire `silver_counts_*.json`
  et `gold_counts_*.json` au même endroit que les autres rapports.

`.env` et `.env.example` : nouvelle variable `DOCKER_GID=128`
(à ajuster si l'hôte utilise un autre GID pour le groupe `docker`).

### 6. Documentation (non versionnée — voir §Limites)

- **Plan opérationnel** (`docs/plan_travail_operationnel/*.tex`) :
  7 cases S5 cochées (toutes prouvées) :
  - Ecrire le DAG Airflow complet
  - Configurer le DAG pour écrire `run_id` / commit / volumes dans `audit_runs`
  - Vérifier qu'une exécution complète bout-en-bout réussit sur données propres
  - Avancer le chapitre implementation mémoire (Gold + orchestration)
  - Job Spark Gold versionné
  - DAG Airflow complet et fonctionnel
  - Table `audit_runs` alimentée à chaque exécution
  PDF recompilé (17 pages).
- **Mémoire PI2** (`docs/memoire_pi2/plan_detaille_memoire_PI2.tex`) :
  §4.8 Gold étoffée (rôle, 4 tables, granularité/partitionnement,
  cohérence référentielle) ; §4.9 Orchestration mise à jour S5
  (9 tâches, PythonOperator audit, propagation run_id généralisée,
  nouvelles dépendances runtime) ; §4.11 Audit rédigée complètement
  (rôle, schéma colonne par colonne, alimentation). PDF 22 pages.

---

## Validation bout-en-bout (preuve réelle)

DagRun `e2e_20260417_183142` → **state = success** (toutes tâches success).
Ligne `audit_runs` correspondante en DB :

| Champ | Valeur |
|---|---|
| `run_id` | `e2e_20260417_183142` |
| `commit_hash` | `e953e42d7681d5411fc2bcbf50df44c7c36050f3` |
| `status` | `success` |
| `started_at` | 2026-04-17 18:31:45 UTC |
| `finished_at` | 2026-04-17 19:16:55 UTC |
| `bronze_rows` | **31 060 663** |
| `silver_rows` | **31 050 438** (∼ 10k retirés par dedup) |
| `gold_rows` | **2 358 645** (somme des 4 tables) |

MinIO : `s3a://lakehouse/gold/` → 119 MiB / 274 objets répartis sur
`dim_client/`, `dim_produit/`, `fact_evenements/`, `fact_transactions/`.

Rapports nommés par run_id dans `./reports/` :
`silver_counts_e2e_20260417_183142.json`,
`gold_counts_e2e_20260417_183142.json`,
`silver_report_e2e_20260417_183142.{json,html}`.

---

## Obstacles rencontrés et résolus (ordre chronologique)

1. **`permission denied on docker.sock`** dans le scheduler (uid=50000 vs
   GID docker=128 sur l'hôte). → `group_add: [128]` + variable
   `DOCKER_GID` dans `.env`.
2. **`SIGKILL` sur `qg_bronze`** (OOM killer). La boucle Python qui
   charge 620 JSONL (8,2 GB, 28 M événements) en liste de dicts
   dépasse 20 GB d'overhead. → `mem_limit: 16g` (nécessaire mais pas
   suffisant) + bascule sur `pyarrow.json.read_json` + `concat_tables`
   + `to_pandas()`. Validation passe désormais en < 1 min.
3. **`PermissionError` sur `/opt/reports/`** (uid scheduler 50000 ≠
   owner 1000 du dossier hôte). → `chmod 0777 reports/` côté hôte.
4. **Scheduler cassé silencieusement** : `PermissionError` sur
   `/opt/airflow/logs/scheduler/...`, le `DagFileProcessor` plantait en
   boucle et plus aucune tâche n'était re-schedulée (les retries
   `up_for_retry` restaient bloqués indéfiniment). → `chown -R
   airflow:root /opt/airflow/logs` en root dans le conteneur, puis
   restart du scheduler.
5. **`qg_silver` : `colonnes manquantes : {'month', 'year', 'day'}`**.
   `pd.read_parquet(BytesIO)` ne récupère pas les colonnes de
   partitionnement encodées dans le path Parquet. → patch
   `load_silver_source` dans `validate_silver.py` pour parser le path
   via regex et réinjecter les colonnes avant concaténation.

Ces 5 obstacles étaient **préexistants et latents** : le DAG S4 n'avait
jamais été exécuté bout-en-bout avant cette session. Ils ont été
révélés par la première vraie exécution e2e demandée par S5.

---

## Fichiers modifiés (récap)

### Versionnés (`git status` voit les changements)

- `airflow/dags/lakehouse_pipeline.py` (réécrit : 9 tâches + audit)
- `spark/jobs/transform_silver.py` (+ `--run-id`)
- `scripts/validate_bronze.py` (loader pyarrow pour source_b)
- `scripts/validate_silver.py` (reconstruction partitions)
- `docker-compose.yml` (env POSTGRES_*, volumes .git et reports,
  mem_limit, group_add)
- `.env.example` (+ `DOCKER_GID`)

### Nouveaux fichiers versionnés

- `spark/jobs/aggregate_gold.py` (créé)
- `docs/bilan_session_S5.md` (ce fichier)

### Non versionnés (dans `.gitignore`)

- `docs/memoire_pi2/plan_detaille_memoire_PI2.tex` (sections 4.8 / 4.9 / 4.11)
- `docs/memoire_pi2/plan_detaille_memoire_PI2.pdf` (22 p., 331 KB)
- `docs/plan_travail_operationnel/plan_travail_operationnel_projet_tutore.tex`
  (7 cases S5 cochées)
- `docs/plan_travail_operationnel/plan_travail_operationnel_projet_tutore.pdf`
  (17 p.)

### Non versionné — environnement local

- `.env` (modifié avec `DOCKER_GID`, pas destiné au dépôt)

---

## Ce qui reste à faire (prochaine session)

### Avant de commit

1. Relire `docker-compose.yml` : `mem_limit: 16g` est calibré sur la
   machine de développement (62 GB RAM). Pour un environnement plus
   modeste, baisser à 8 GB et vérifier la stabilité.
2. `chmod 0777 reports/` n'est pas versionnable. Envisager de gérer la
   création du dossier `reports/` à 0777 dans un Makefile (`make init`)
   ou documenter explicitement dans le README.
3. Vérifier que le commit à la racine du plan opérationnel (cases
   cochées) est reflété dans le PDF le plus récent.

### Commits à prévoir (suggestions)

- `feat(S5): job Spark aggregate_gold et 4 tables metier` (juste Gold)
- `feat(S5): DAG Airflow complet et table audit_runs` (DAG +
  docker-compose + env + scripts adaptés)
- `fix(S5): chargement source_b via pyarrow pour eviter l'OOM`
- `fix(S5): reconstruire year/month/day depuis le path MinIO dans
  validate_silver`
- `docs(S5): bilan de session S5`

### S6 (prochaine semaine du plan)

- Brancher Superset sur la couche Gold (connexion, datasets).
- Créer les 2 dashboards prévus (KPI métier, KPI qualité).
- Exporter la définition des dashboards (JSON versionné sous
  `superset/dashboards/`).
- Test d'intégration bout-en-bout documenté.

### Pistes d'optimisation identifiées (non bloquantes)

- **`transform_silver` lent (19 min sur source_b)** : 41 k fichiers
  Parquet créés par la partition dynamique `year/month/day` via S3A.
  Pistes : `coalesce(N)` avant write, partitionnement `year/month`
  seulement, magic committer S3A.
- **`qg_silver` : 3 min** sur 31 M lignes en pandas. Migration vers
  Great Expectations natif sur Spark ou pyarrow pourrait améliorer.
- **Accumulation MinIO** (34 GB observés sur un bucket « propre » de 9 GB
  utiles) : runs échoués laissent des `.spark-staging-*` orphelins.
  Prévoir une tâche de cleanup ou relancer l'init MinIO à intervalle
  régulier.

---

## Commandes utiles pour reprendre

```bash
# Démarrer la stack
make up

# Déclencher un run avec un run_id lisible
docker exec lakehouse_airflow_scheduler airflow dags trigger \
  --run-id "e2e_$(date -u +%Y%m%d_%H%M%S)" lakehouse_pipeline

# Suivre l'état des tâches
docker exec lakehouse_airflow_scheduler \
  airflow tasks states-for-dag-run lakehouse_pipeline <RUN_ID>

# Lire la dernière ligne audit_runs
docker exec -e PGPASSWORD=airflow lakehouse_postgres \
  psql -U airflow -d airflow -c "SELECT * FROM audit_runs ORDER BY started_at DESC LIMIT 1;"

# Consulter les tables Gold
docker exec lakehouse_minio mc ls -r local/lakehouse/gold/
```

---

## État de la stack à la clôture de session

- MinIO : up, bucket `lakehouse` peuplé Bronze+Silver+Gold (~34 GB total,
  dont artefacts de runs échoués à nettoyer).
- PostgreSQL : up, table `audit_runs` présente avec 3 lignes
  historiques (dont le run success `e2e_20260417_183142`).
- Airflow scheduler + webserver : up (mem_limit 16 GB, group_add docker).
- Spark master + worker : up.
- Superset : up, non configuré (S6).
- Branche git : `S4`, modifs S5 non committées, non poussées.
