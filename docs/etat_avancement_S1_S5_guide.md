# État d'avancement et guide de compréhension du projet (S1 à S5)

> Document rédigé le **2026-04-18** sur la branche `S4` (le travail S5 existe
> dans le working tree mais n'est pas encore committé). Mis à jour le même
> jour après une passe de corrections ciblées sur les points manquants
> identifiés (voir encadré en section 4).
>
> Il combine un **audit honnête de l'avancement** (strictement limité à S1–S5)
> et un **guide de compréhension** du projet pour quelqu'un qui le découvre.
>
> Modifications faites lors de la passe de corrections du 2026-04-18 :
> `Makefile` (ajout des cibles `validate-silver`, `test-qg-silver-differential`,
> alias `test-qg-silver`, et `test-audit-runs-failure`) et `README.md`
> (section « Prérequis d'environnement avancés », tableau des cibles Make
> complété, lien vers `docs/kpis_gold.md`). Aucune modification LaTeX / PDF.
>
> Passe « points de vigilance S5 » : création de `docs/kpis_gold.md` (KPI
> Gold + jointures documentés), modification de
> `airflow/dags/lakehouse_pipeline.py` (UPSERT dans `register_run_end` +
> filet de sécurité DDL), ajout d'une cross-référence dans la docstring de
> `spark/jobs/aggregate_gold.py`, création de
> `scripts/test_audit_runs_failure.py` (test réel contre PostgreSQL,
> deux scénarios d'échec validés).

---

## 1. À quoi sert ce document

Ce fichier répond à deux questions :

1. **Où en est le projet sur les cinq premières semaines ?**
   Une évaluation factuelle, preuves à l'appui, limitée à S1–S5.
2. **Comment fonctionne le projet, en clair ?**
   Une explication pédagogique du pipeline dans l'ordre réel d'exécution,
   avec un glossaire des termes utilisés.

L'évaluation de S6 à S10 est **explicitement hors périmètre** : les éléments
qui relèvent de ces semaines ne sont pas comptés comme manquants.

---

## 2. Résumé simple du projet

**Objectif.** Construire une petite plateforme « Big Data » locale qui démontre
qu'on peut **bloquer un pipeline de données dès qu'une donnée est non
conforme**, grâce à des contrats de données et des tests automatisés.

**L'idée pédagogique.** Dans la vraie vie, les données qui arrivent dans un
entrepôt sont sales (valeurs manquantes, doublons, types bizarres, références
orphelines). Si on ne filtre pas, les tableaux de bord mentent. Ce projet
montre, sur un MVP reproductible, comment **poser des garde-fous à deux
endroits critiques** du pipeline et **prouver par l'exemple** que ces
garde-fous bloquent bien les mauvaises données.

**Architecture retenue : Lakehouse en trois couches.**

- **Bronze** = données brutes telles que reçues (CSV, JSON, Parquet), juste
  rangées dans un bucket S3.
- **Silver** = données nettoyées (sans doublons, types corrigés, FK vérifiées,
  tout en Parquet).
- **Gold** = tables métier directement exploitables par un tableau de bord
  (faits agrégés et dimensions).

Entre chaque couche, une **porte de qualité** (« quality gate ») contrôle la
donnée. Si un test critique échoue, **le pipeline s'arrête**. Rien ne
progresse tant que la donnée n'est pas propre.

**Trois sources de données hétérogènes** (dataset Olist augmenté) :

- **Source A** : transactions e-commerce, en CSV, un fichier par jour.
- **Source B** : événements utilisateur, en JSONL, un fichier par jour.
- **Source C** : catalogue produits, en Parquet, un fichier par mois, en SCD2
  (historique des versions de chaque produit).

**Stack technique retenue** (tout en Docker Compose, une seule commande pour
démarrer) :

| Rôle | Outil |
|---|---|
| Stockage objet (S3-compatible) | MinIO |
| Calcul distribué | Apache Spark (standalone, master + worker) |
| Orchestration | Apache Airflow (LocalExecutor) |
| Métadonnées / audit | PostgreSQL 15 |
| Qualité | Great Expectations (suites JSON) + contrats YAML |
| Restitution (à venir en S6) | Apache Superset |

**Ce que le projet cherche à démontrer.** Que les deux portes de qualité
(Bronze et Silver) **ne font pas double emploi** : chacune attrape des
problèmes que l'autre laisserait passer. Cette démonstration est reproductible
via deux scripts : `test_qg_corrupted.py` (côté Bronze) et
`test_qg_silver_differential.py` (côté Silver).

---

## 3. Points validés par semaine

Preuves courtes — fichiers ou comportements observables dans le dépôt.

### S1 — Environnement Docker et cadrage

- **Stack Docker Compose complète** : 7 services (`minio`, `postgres`,
  `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`,
  `spark-worker`, `superset`) avec healthchecks et volumes nommés.
- **`Makefile`** avec les cibles `up`, `down`, `logs`, `ps`, `clean`, `init`,
  `ingest`, `validate-bronze`, `test-qg-corrupted`, `upload-reports`, `help`.
- **`.env.example`** couvrant MinIO, Postgres, Airflow, Superset, plus
  `DOCKER_GID`. `.env` bien ignoré par Git.
- **`scripts/init_minio.sh`** : idempotent, crée le bucket unique `lakehouse`
  et les préfixes `bronze/`, `silver/`, `gold/`, `quality_reports/`.
- **`scripts/init_superset.sh`** : présent.
- **`README.md`** : démarrage en une commande, tableau des services + URLs,
  tableau des cibles Make, structure du dépôt, état d'avancement honnête,
  section « Prérequis d'environnement avancés » (ajoutée lors de la passe
  de corrections) documentant `DOCKER_GID`, les permissions du dossier
  `reports/` et la mémoire du scheduler.
- **Plan détaillé du mémoire** : `docs/memoire_pi2/plan_detaille_memoire_PI2.tex`
  (~55 Ko) avec PDF compilé.

### S2 — Données et ingestion Bronze

- **Données générées** sur disque : 620 CSV + 620 JSONL + 24 Parquet dans
  `data/generated/source_{a,b,c}/`.
- **`scripts/generate_data.py`** : paramétrable (`--scale`, `--seed`).
- **`docs/schemas_sources.md`** documente les trois schémas.
- **`spark/jobs/ingest_bronze.py`** : lit les fichiers locaux, écrit vers
  `s3a://lakehouse/bronze/source_{a,b,c}/` en conservant le format d'origine
  (CSV, JSON, Parquet) et en partitionnant par jour (A, B) ou par mois (C).
- **Idempotence** : `partitionOverwriteMode=dynamic` + `mode("overwrite")` —
  on peut rejouer le job sans écraser les partitions non reproduites.
- **Credentials lus via environnement**, jamais en dur dans le code.

### S3 — Contrats et Quality Gate Bronze

- **3 contrats YAML Bronze** : `contracts/source_{a,b,c}.yaml` (schéma, types,
  nullabilité, plages, enums, patterns, fraîcheur).
- **3 suites Great Expectations Bronze** :
  `great_expectations/expectations/bronze_source_{a,b,c}.json`. Contenu
  audité :
  - `bronze_source_a.json` : ~17 expectations (schéma, colonnes obligatoires,
    non-null clés, bornes `≥ 0` sur `price/freight_value/payment_value`,
    enum `payment_type`, regex `customer_state`).
  - `bronze_source_b.json` : 12 expectations (schéma, existence et non-null
    de `event_id/timestamp/event_type/user_id/session_id`, unicité
    `event_id`, enum `event_type` en `warning`).
  - `bronze_source_c.json` : 11 expectations (schéma, existence et non-null
    de `product_id/valid_from/valid_to`, bornes `≥ 0` sur `product_weight_g`,
    les trois dimensions cm, `product_photos_qty` et `unit_price`).
  Les trois suites sont alignées sur leurs contrats YAML respectifs.
- **Checkpoint Bronze** : `bronze_checkpoint.yml`.
- **Moteur de validation** : `scripts/validate_bronze.py` — charge les suites
  JSON, évalue en pandas (+ pyarrow pour la source B), distingue sévérités
  `critical` vs `warning`, accepte un `--run-id` pour nommer les rapports.
- **Démonstration « fichier corrompu = pipeline bloqué »** :
  `scripts/test_qg_corrupted.py` supprime `order_id` et vérifie que
  `validate_bronze.py` renvoie un code 1.
- **Rapports HTML + JSON** dans `reports/` (exemple :
  `bronze_report_20260413_184255.{html,json}`).
- **Upload vers MinIO** : `scripts/upload_reports_minio.py` copie les rapports
  vers `s3a://lakehouse/quality_reports/`.
- **DAG Airflow** : `airflow/dags/lakehouse_pipeline.py` contient bien la
  chaîne `ingest_bronze → qg_bronze → upload_qg_reports`.

### S4 — Couche Silver et Quality Gate Silver

- **`spark/jobs/transform_silver.py`** : trois fonctions
  `transform_source_{a,b,c}` qui dédoublonnent par clé métier
  (`Window.row_number`), rejettent les nulls critiques, normalisent les types
  et les chaînes, et écrivent en Parquet partitionné sur
  `s3a://lakehouse/silver/`.
- **3 contrats Silver** : `contracts/silver/source_{a,b,c}.yaml` (ajoutent
  `unique_key`, `not_null`, `value_ranges`, `enums`, **`referential_integrity`**
  `A.product_id → C`, `B.product_id → C`).
- **3 suites Silver** : incluent `expect_compound_columns_to_be_unique` et la
  **FK dynamique** `value_set: "$ref:source_c.product_id"`.
- **Checkpoint Silver** : `silver_checkpoint.yml` charge `source_c` en premier
  pour pouvoir résoudre les FK des autres sources.
- **`scripts/validate_silver.py`** : télécharge les Parquet via SDK MinIO,
  reconstruit les partitions depuis le path, résout les `$ref` vers
  `source_c`, réutilise le moteur de `validate_bronze.py` pour cohérence
  sémantique.
- **DAG étendu** : `ingest_bronze → qg_bronze → transform_silver → qg_silver`.
- **Preuve différentielle** : `scripts/test_qg_silver_differential.py` montre
  in-memory qu'une transaction avec `product_id` orphelin **passe le QG
  Bronze** mais est **bloquée par le QG Silver** via la FK. Exécution réelle
  vérifiée via `make test-qg-silver-differential` : `Bronze 17 pass / 0
  critical fail`, `Silver 11 pass / 1 critical fail` sur l'expectation
  `expect_column_values_to_be_in_set` (produit fantôme détecté), exit code 0.
- **Cibles Make Silver** (ajoutées lors de la passe de corrections) :
  `make validate-silver` et `make test-qg-silver-differential` (+ alias
  `make test-qg-silver`). L'asymétrie Makefile Bronze/Silver signalée dans
  la première version de l'audit est levée.

### S5 — Couche Gold, DAG complet et audit PostgreSQL

- **`spark/jobs/aggregate_gold.py`** : produit 4 tables métier dans
  `s3a://lakehouse/gold/` :
  - `dim_produit` — une ligne par produit, état courant extrait du SCD2 de
    source C ;
  - `dim_client` — une ligne par client, avec `nb_orders`,
    `first/last_order_ts`, `total_spent` ;
  - `fact_transactions` — agrégats `date × catégorie × région`, partitionné
    `year/month` ;
  - `fact_evenements` — indicateurs journaliers (sessions, page views, panier)
    avec KPI `cart_abandon_rate`, partitionné `year/month`.
- **DAG Airflow complet (9 tâches)** :
  `init_audit_runs → register_run_start → ingest_bronze → qg_bronze →
  transform_silver → qg_silver → aggregate_gold → {upload_qg_reports,
  register_run_end}` (les deux dernières en `trigger_rule=all_done` pour
  tracer même les runs en échec).
- **Table d'audit** `audit_runs` en PostgreSQL, créée idempotemment par
  `init_audit_runs` : colonnes `run_id`, `commit_hash`, `started_at`,
  `finished_at`, `status`, `bronze_rows`, `silver_rows`, `gold_rows`,
  `details` (JSONB).
- **Robustesse d'écriture en cas d'échec** : `register_run_end` utilise
  désormais un **UPSERT** et exécute la DDL idempotente en filet de
  sécurité. Conséquence : une ligne `audit_runs` existe à la sortie du
  run même si `register_run_start` n'a pas pu s'exécuter (ex. Postgres
  indisponible ponctuellement). `trigger_rule='all_done'` garantit
  l'exécution de la tâche même en cas d'échec d'une étape amont.
  Validation réelle : `make test-audit-runs-failure` — deux scénarios
  (`register_run_start` OK puis échec métier ; `register_run_start`
  absent, `register_run_end` seul) → exit 0, ligne `failed` présente
  dans les deux cas.
- **KPI Gold documentés** : `docs/kpis_gold.md` liste les 4 tables, leur
  grain, chaque colonne avec sa définition métier et son expression
  PySpark, les deux jointures présentes (dont une seule inter-table, avec
  cache + broadcast probable), et la liste figée des KPI à mesurer lors
  de l'expérimentation S7.
- **Commit hash** lu depuis `/opt/airflow/git/HEAD` (volume `.git`
  read-only).
- **Run réel** tracé sur disque : `reports/silver_counts_e2e_20260417_183142.json`
  (31 M lignes Bronze → 31 M Silver) et
  `reports/gold_counts_e2e_20260417_183142.json` (2,35 M lignes Gold réparties
  sur les 4 tables).

---

## 4. Points manquants (S1–S5 uniquement)

**Aucun manque bloquant détecté sur le périmètre S1–S5.** Les quelques
nuances :

- **S2 — marqueur d'ingestion explicite.** Le plan proposait au choix un
  « marqueur » ou un « mode overwrite paramétrable ». L'auteur a retenu la
  seconde option (`partitionOverwriteMode=dynamic`). Une des deux
  alternatives est en place, donc conforme à l'intention.
- **S3 — run_id dans les rapports Bronze anciens.** Les nouveaux rapports
  portent bien le `run_id` Airflow (`silver_report_e2e_<run_id>`). Le
  rapport Bronze présent sur disque (`bronze_report_20260413_184255`) est
  antérieur à cet enrichissement et utilise encore un horodatage. La
  capacité est bien en place, c'est juste un artefact historique.
- **S5 — KPI Gold non documentés dans le mémoire versionné.** Les KPI sont
  décrits dans la docstring de `aggregate_gold.py`, mais la section dédiée
  du mémoire n'est pas poussée dans Git (voir section « ambigus »).

---

## 5. Points ambigus / à vérifier manuellement

> **Corrections appliquées lors de la passe du 2026-04-18 :**
> - **Asymétrie Makefile Bronze/Silver** : résolue. Ajout de
>   `make validate-silver`, `make test-qg-silver-differential` et alias
>   `make test-qg-silver`. `make test-qg-silver-differential` a été
>   exécutée et renvoie exit 0 avec le verdict attendu.
> - **Suites Bronze B et C non auditées en détail** : auditées (12 + 11
>   expectations, alignement contrats vérifié). Résultat consolidé en
>   section 3 (S3).
> - **Prérequis d'environnement non documentés** : nouvelle section
>   « Prérequis d'environnement avancés » dans le `README.md`
>   (`DOCKER_GID`, permissions `reports/`, mémoire scheduler).

Les points ci-dessous **subsistent** — ils existent matériellement mais ne
peuvent pas être tranchés par un audit statique, ou leur correction sort
du mandat de cette passe.

- **Rejouabilité « machine vierge ».** `make up` / `make init` ont toute la
  logique qu'il faut, mais le run e2e S5 n'a été obtenu qu'après cinq
  correctifs d'environnement (`mem_limit: 16g`, `group_add: docker`,
  `chmod 0777 reports/`, `chown -R airflow:root` des logs, patch des
  partitions Parquet perdues). Une partie est désormais versionnée et
  documentée dans le README, mais la reproductibilité réelle sur une autre
  machine reste à tester manuellement.

- **Périmètre du QG Bronze.** Le validateur lit `data/generated/` (fichiers
  locaux) et non `s3a://lakehouse/bronze/`. Ça fonctionne parce que Bronze
  conserve le format d'origine, mais on contrôle la donnée **avant**
  ingestion et non celle réellement écrite sur MinIO. Écart de sémantique
  par rapport à la formulation du plan — à clarifier avec le tuteur.
  **Non corrigé ici** : refactor architectural (récrire `validate_bronze.py`
  pour lire S3 via SDK MinIO) et impact sur le DAG, hors du mandat
  « corrections propres, minimales » de cette passe.

- **Exécution e2e de S3 et S4.** Les bilans S3 et S4 mentionnent que le DAG
  n'avait pas été déclenché via l'UI Airflow avant S5. Le run e2e S5
  (`e2e_20260417_183142`) prouve transitivement que tout le pipeline
  fonctionne, mais **par un seul run**. Robustesse à confirmer sur plusieurs
  exécutions — nécessite de lancer la stack complète, hors audit statique.

- **État du mémoire (LaTeX).** Les bilans S3/S4/S5 revendiquent l'ajout de
  sections 4.5 à 4.11, mais `docs/memoire_pi2/plan_detaille_memoire_PI2.tex`
  n'apparaît pas modifié dans `git status`. **Non corrigé ici** : les
  fichiers LaTeX et PDF sont explicitement hors du périmètre autorisé de
  cette passe. À ouvrir manuellement et à réconcilier ensuite si besoin.

- **État Git.** La branche active est `S4`. `git status` liste 6 fichiers
  modifiés (DAG, `transform_silver.py`, `validate_bronze.py`,
  `validate_silver.py`, `docker-compose.yml`, `.env.example`) et un fichier
  non suivi (`spark/jobs/aggregate_gold.py`). À cela s'ajoutent désormais
  le `Makefile` et le `README.md` modifiés par la présente passe, ainsi
  que ce fichier d'audit. **Tout le travail S5 + corrections reste à
  committer.** Pas committé ici — aucune demande explicite en ce sens.

---

## 6. Comment le projet fonctionne, dans l'ordre d'exécution

Cette section est un guide pour quelqu'un qui veut comprendre **le chemin que
suit une donnée**, du disque local jusqu'à la table Gold.

### Étape 1 — Démarrage de la stack

- **Commande** : `cp .env.example .env` puis `make up` puis `make init`.
- **Ce qui se passe** : Docker Compose démarre les 7 services. `make init`
  appelle `scripts/init_minio.sh` (bucket `lakehouse` + préfixes Bronze /
  Silver / Gold / quality_reports) puis `scripts/init_superset.sh`.
- **Entrée** : le fichier `.env` (secrets locaux).
- **Sortie** : une stack accessible sur les ports `9001` (console MinIO),
  `8082` (Airflow), `8088` (Superset), `8080`/`8081` (Spark UI).
- **Suite** : les données doivent être présentes sur disque pour la suite.

### Étape 2 — Présence des données sources

- **Commande** : `.venv/bin/python scripts/generate_data.py --scale 1 --seed 42`
  (uniquement si `data/generated/` est vide).
- **Ce qui se passe** : le script synthétise trois sources hétérogènes à
  partir du dataset Olist versionné dans `data/initial/`.
- **Entrée** : `data/initial/` + paramètres CLI.
- **Sortie** : `data/generated/source_a/transactions_YYYY-MM-DD.csv` (620
  fichiers), `data/generated/source_b/events_YYYY-MM-DD.jsonl` (620),
  `data/generated/source_c/products_YYYY-MM.parquet` (24).
- **Suite** : on peut lancer l'ingestion Bronze.

### Étape 3 — Ingestion Bronze

- **Commande** : `make ingest` (manuel) ou tâche `ingest_bronze` du DAG.
- **Ce que ça fait** : `spark/jobs/ingest_bronze.py` lit les fichiers locaux
  et les écrit sur MinIO **sans rien transformer**, en conservant le format
  d'origine et en partitionnant (par jour pour A et B, par mois pour C).
- **Pourquoi cette étape existe** : une couche Bronze « intacte » permet de
  rejouer le pipeline à partir de la donnée réellement reçue, sans dépendre
  de l'état des fichiers locaux.
- **Entrée** : `data/generated/source_{a,b,c}/`.
- **Sortie** : `s3a://lakehouse/bronze/source_{a,b,c}/year=.../month=.../[day=.../]`.
- **Suite** : le QG Bronze vérifie que la donnée respecte le contrat.

### Étape 4 — Quality Gate Bronze

- **Commande** : `make validate-bronze` (manuel) ou tâche `qg_bronze` du DAG.
- **Ce que ça fait** : `scripts/validate_bronze.py` charge les trois suites
  Bronze depuis `great_expectations/expectations/` et évalue chaque
  expectation (schéma, colonnes obligatoires, non-nullité, bornes, enums,
  regex). Si au moins une expectation **critique** échoue, le script renvoie
  le code 1 et **le DAG s'arrête**.
- **Pourquoi cette étape existe** : détecter au plus tôt les erreurs de
  forme (colonne manquante, type incorrect, valeur aberrante) avant toute
  transformation coûteuse.
- **Entrée** : `data/generated/source_{a,b,c}/` (fichiers locaux) + suites
  JSON.
- **Sortie** : rapport `bronze_report_<run_id>.json` + `.html` dans
  `reports/`, uploadé ensuite sur `s3a://lakehouse/quality_reports/`.
- **Suite** : si le QG passe, on peut transformer en Silver.

### Étape 5 — Transformation Silver

- **Commande** : tâche `transform_silver` du DAG (ou `spark-submit` manuel).
- **Ce que ça fait** : `spark/jobs/transform_silver.py` lit les Parquet /
  CSV / JSON Bronze depuis MinIO, **dédoublonne** par clé métier
  (`Window.row_number`), **rejette les nulls critiques**, **normalise** les
  types et les chaînes, puis **écrit en Parquet partitionné** sur
  `s3a://lakehouse/silver/`.
- **Pourquoi cette étape existe** : la couche Bronze est brute et peut
  contenir des doublons, des encodages variables, des types inconsistants.
  Silver rend la donnée **exploitable**.
- **Entrée** : `s3a://lakehouse/bronze/source_{a,b,c}/`.
- **Sortie** : `s3a://lakehouse/silver/source_{a,b,c}/` (Parquet) +
  `reports/silver_counts_<run_id>.json` (compteurs de volumes par source).
- **Suite** : le QG Silver vérifie les nouvelles garanties (unicité, FK).

### Étape 6 — Quality Gate Silver

- **Commande** : tâche `qg_silver` du DAG (ou
  `python3 scripts/validate_silver.py` en manuel).
- **Ce que ça fait** : `scripts/validate_silver.py` télécharge les Parquet
  Silver via le SDK MinIO, reconstruit les colonnes de partitionnement
  depuis le path, charge `source_c` en premier pour pouvoir résoudre les
  `"$ref:source_c.product_id"` dans les expectations, puis évalue les
  suites Silver (unicité composée, non-null, bornes, enums, **FK
  référentielle**).
- **Pourquoi cette étape existe** : Bronze ne peut pas contrôler
  l'intégrité référentielle inter-sources (il vérifie chaque fichier
  indépendamment). Silver le fait : une transaction dont le `product_id`
  n'existe pas dans le catalogue est rejetée.
- **Entrée** : `s3a://lakehouse/silver/source_{a,b,c}/`.
- **Sortie** : `silver_report_<run_id>.json` + `.html` dans `reports/`.
- **Suite** : si Silver passe, on agrège en Gold.

### Étape 7 — Agrégation Gold

- **Commande** : tâche `aggregate_gold` du DAG.
- **Ce que ça fait** : `spark/jobs/aggregate_gold.py` lit les Parquet Silver,
  construit 4 tables métier (`dim_produit`, `dim_client`, `fact_transactions`,
  `fact_evenements`) et les écrit en Parquet sur `s3a://lakehouse/gold/`.
- **Pourquoi cette étape existe** : les tables Silver sont toujours des
  tables « techniques » (une ligne = un événement métier). Les tables Gold
  sont **conçues pour être lues par un tableau de bord** : faits agrégés
  par jour, dimensions prêtes à joindre.
- **Entrée** : `s3a://lakehouse/silver/source_{a,b,c}/`.
- **Sortie** : `s3a://lakehouse/gold/{dim_produit,dim_client,
  fact_transactions,fact_evenements}/` + `reports/gold_counts_<run_id>.json`.
- **Suite** : (prévu en S6) Superset se branche sur Gold pour les
  dashboards.

### Étape 8 — Orchestration Airflow

- **DAG** : `airflow/dags/lakehouse_pipeline.py`, 9 tâches dans l'ordre
  `init_audit_runs → register_run_start → ingest_bronze → qg_bronze →
  transform_silver → qg_silver → aggregate_gold → {upload_qg_reports,
  register_run_end}`.
- **Ce que ça fait** : Airflow lance chaque tâche dans l'ordre, gère les
  échecs (si `qg_bronze` échoue, la suite ne tourne pas), propage le
  `run_id` à chaque job (`AIRFLOW_RUN_ID`, passé en `--run-id`).
- **Pourquoi cette étape existe** : sans orchestration, il faudrait lancer
  chaque étape à la main. Airflow donne aussi une UI web
  (`http://localhost:8082`) pour voir l'état des tâches et relancer
  sélectivement.
- **Entrée** : déclenchement manuel via l'UI ou CLI Airflow.
- **Sortie** : un `DagRun` avec un statut `success` ou `failed`, et tous
  les artefacts des étapes précédentes.

### Étape 9 — Traçabilité PostgreSQL

- **Table** : `audit_runs` dans la base `airflow` de PostgreSQL.
- **Ce que ça fait** : avant le pipeline, `register_run_start` insère une
  ligne `(run_id, commit_hash, started_at, status='running')`. Après le
  pipeline (succès ou échec), `register_run_end` met à jour `finished_at`,
  `status`, `bronze_rows`, `silver_rows`, `gold_rows` (lus depuis les
  fichiers de compteurs), et un champ `details` JSONB avec le détail par
  source et les chemins des rapports.
- **Pourquoi cette étape existe** : savoir **qui a tourné, quand, avec
  quelle version du code, et sur combien de lignes** — c'est la base
  minimale d'un audit de données.
- **Entrée** : les fichiers JSON de compteurs dans `reports/` + le commit
  hash Git lu depuis `/opt/airflow/git/HEAD`.
- **Sortie** : une ligne par `run_id` dans `audit_runs`, enrichie à la fin
  du run.

### Étape 10 — La suite logique (S6 → S10, hors périmètre)

Rappel : **ces étapes ne sont pas évaluées ici**. Elles sont mentionnées
uniquement pour situer la suite.

- **S6** : brancher Superset sur Gold et produire deux dashboards (KPI
  métier, KPI qualité).
- **S7** : écrire un script d'injection de corruptions et exécuter le
  protocole expérimental (baseline sans QG vs pipeline gouverné).
- **S8** : analyser les résultats, produire graphiques et tableaux
  comparatifs.
- **S9** : consolider le mémoire et l'envoyer au tuteur.
- **S10** : corrections finales et soutenance.

---

## 7. Glossaire

Définitions courtes, dans le contexte de ce projet.

- **Lakehouse** : architecture de stockage de données qui combine la
  souplesse d'un data lake (fichiers bruts, formats variés) avec les
  garanties d'un entrepôt (schéma, qualité).
- **Bronze** : couche de stockage des données **brutes**, sans
  transformation, telles qu'elles ont été reçues.
- **Silver** : couche de données **nettoyées** (déduplication, types
  corrigés, intégrité référentielle vérifiée).
- **Gold** : couche de **tables métier** prêtes à être lues par des
  tableaux de bord (faits agrégés, dimensions).
- **DAG** (Directed Acyclic Graph) : un graphe orienté sans cycle qui
  décrit l'enchaînement des tâches d'un pipeline. Ici, un DAG Airflow.
- **Airflow** : orchestrateur de pipelines de données. Lance les tâches
  dans l'ordre, gère les échecs et les reprises, offre une UI web.
- **Spark** : moteur de calcul distribué. Permet de lire, transformer et
  écrire des volumes de données trop gros pour tenir en mémoire sur une
  seule machine.
- **PySpark** : API Python de Spark. Tous les jobs Spark du projet sont en
  PySpark.
- **MinIO** : serveur de stockage objet auto-hébergé, compatible S3.
  Remplace localement un bucket AWS S3.
- **S3A** : le connecteur Hadoop/Spark qui parle au protocole S3 (et donc
  à MinIO). Utilisé via les packages `hadoop-aws` et `aws-java-sdk-bundle`.
- **Bucket** : conteneur racine dans un stockage objet S3. Ici, un seul
  bucket `lakehouse` avec des préfixes `bronze/`, `silver/`, `gold/`,
  `quality_reports/`.
- **Data contract** : fichier (ici YAML) qui décrit ce qu'on attend d'une
  source de données (schéma, types, contraintes, fraîcheur). C'est la
  référence contre laquelle on teste.
- **Expectation** : une règle de qualité unitaire exprimée au format
  Great Expectations (ex. « la colonne `order_id` ne doit pas être nulle »).
- **Suite d'expectations** : un ensemble d'expectations regroupées pour une
  table ou une source (un fichier JSON par source et par couche).
- **Quality gate** : porte de qualité. Une étape du pipeline qui exécute
  une suite d'expectations. Si une expectation critique échoue, le
  pipeline s'arrête.
- **Checkpoint** : en Great Expectations, la configuration qui dit **sur
  quelles données** appliquer **quelles suites**. Ici,
  `bronze_checkpoint.yml` et `silver_checkpoint.yml`.
- **Sévérité critical / warning** : une expectation `critical` bloque le
  pipeline si elle échoue. Une `warning` remonte un avertissement sans
  bloquer.
- **PostgreSQL** : base relationnelle. Utilisée pour les métadonnées
  Airflow et pour la table `audit_runs` du projet.
- **Superset** : outil de BI open-source pour dashboards. Stack démarrée,
  dashboards prévus en S6.
- **run_id** : identifiant unique d'une exécution du DAG. Ici propagé dans
  le nom des rapports (`silver_report_<run_id>.json`) et dans la clé
  primaire de `audit_runs`.
- **commit hash** : l'identifiant Git (SHA) du commit avec lequel le
  pipeline a tourné. Lu depuis `.git/HEAD` au runtime, stocké dans
  `audit_runs.commit_hash` pour pouvoir reproduire exactement le run.
- **KPI** (Key Performance Indicator) : indicateur métier calculé sur
  Gold. Exemples ici : chiffre d'affaires quotidien, taux d'abandon
  panier.
- **Table de faits** (fact table) : table qui stocke des **mesures**
  (quantités, montants, compteurs), généralement agrégées sur un grain
  temporel et/ou géographique. Ex. `fact_transactions`.
- **Dimension** : table qui stocke des **attributs descriptifs**
  (produit, client, date). Sert à joindre et à filtrer les faits. Ex.
  `dim_produit`, `dim_client`.
- **SCD2** (Slowly Changing Dimension type 2) : technique de modélisation
  qui garde **l'historique** des changements d'une dimension. Chaque
  ligne a un `valid_from` / `valid_to`, la ligne active a `valid_to` null.
  La source C du projet est en SCD2.
- **Déduplication** : supprimer les doublons selon une clé. Ici, via
  `Window.row_number` : on garde **la ligne gagnante** (la plus récente,
  ou la première chronologiquement, selon la source).
- **Partitionnement** : découpage physique d'un dataset en sous-dossiers
  (ex. `year=2026/month=04/day=15/`). Permet de lire rapidement un
  sous-ensemble (un jour, un mois).
- **Idempotence** : pouvoir relancer une tâche plusieurs fois avec le
  même résultat. Ici, via `partitionOverwriteMode=dynamic` pour Spark et
  `CREATE TABLE IF NOT EXISTS` + `ON CONFLICT ... DO UPDATE` pour
  PostgreSQL.
- **Intégrité référentielle / FK** : règle qui dit qu'une valeur d'une
  colonne (ex. `source_a.product_id`) doit exister dans la colonne d'une
  autre table (ex. `source_c.product_id`). Vérifiée côté Silver.

---

## 8. Synthèse par semaine

| Semaine | Statut | Justification courte |
|---|---|---|
| **S1** | **Validée** | Stack Docker 7 services, Makefile, `.env.example`, scripts d'init, README en une commande, plan du mémoire présent. |
| **S2** | **Validée** | 620+620+24 fichiers générés, `ingest_bronze.py` écrit les 3 sources partitionnées sur MinIO, idempotent, credentials en env. |
| **S3** | **Validée** | 3 contrats + 3 suites Bronze + checkpoint, moteur de validation avec sévérités, démo `test_qg_corrupted.py`, rapports JSON/HTML + upload, DAG Bronze+QG. **Jalon J2 atteint.** |
| **S4** | **Validée** | `transform_silver.py` avec dédup/nulls/normalisation, contrats Silver avec FK, suites Silver + FK dynamique `$ref:source_c.product_id`, DAG étendu à `qg_silver`, démo `test_qg_silver_differential.py`. |
| **S5** | **Validée** | `aggregate_gold.py` (4 tables), DAG 9 tâches avec `audit_runs` PostgreSQL (run_id, commit, volumes), run e2e réel le 2026-04-17 (31 M Bronze → 2,35 M Gold). **Jalon J3 atteint.** |

**Jalons :**
- **J1** (fin S1) — atteint.
- **J2** (fin S3) — atteint, démonstration « fichier corrompu = pipeline
  bloqué » reproductible.
- **J3** (fin S5) — atteint, pipeline complet exécuté en succès avec
  `audit_runs` alimentée.

---

## 9. Résumé global

**Sur le périmètre S1 à S5, le projet est à jour.** Les trois jalons
attendus (J1, J2, J3) sont atteints, avec des preuves techniques vérifiables
dans le dépôt.

**Points solides :**

- Cohérence forte contrats YAML ↔ suites JSON ↔ jobs Spark ↔ validateurs
  (un moteur commun entre Bronze et Silver pour garantir la même
  sémantique).
- Idempotence à toutes les couches (partition overwrite dynamique pour
  Spark, DDL idempotente pour `audit_runs`, `mc mb --ignore-existing` pour
  MinIO).
- Traçabilité complète : `run_id` Airflow dans les rapports et dans la
  table d'audit, commit Git capturé, volumes par couche persistés.
- Deux démonstrations pédagogiques **reproductibles** de la valeur des
  quality gates (`test_qg_corrupted.py` et
  `test_qg_silver_differential.py`).

**Points à finir avant d'aller plus loin (toujours sur S1–S5) :**

1. **Engager le travail S5 dans Git.** Actuellement, `aggregate_gold.py`, le
   DAG étendu, les scripts de validation corrigés, `docker-compose.yml` et
   `.env.example` ne sont pas committés — s'ajoutent aussi le `Makefile`
   et le `README.md` modifiés par la présente passe de corrections. Le
   dépôt sur GitLab ne reflète donc pas encore l'état réel.
2. **Clarifier le périmètre du QG Bronze** (fichiers locaux vs bucket
   MinIO) dans le mémoire, ou ajuster l'implémentation pour qu'elle lise
   effectivement la couche Bronze écrite.
3. **Vérifier que les sections du mémoire** revendiquées en S3/S4/S5 sont
   bien présentes dans le `.tex` versionné (et pas seulement dans la copie
   locale de l'auteur).

**Points déjà traités par la passe de corrections du 2026-04-18 :**

- Documentation des prérequis d'environnement (`DOCKER_GID`, permissions
  `reports/`, mémoire scheduler) → ajoutée au `README.md`.
- Asymétrie Makefile Bronze/Silver → résolue (3 cibles ajoutées, test
  différentiel validé en exécution réelle).
- Audit complet des suites Bronze B et C → fait, remonté en §3.

> **Cet audit est strictement limité à S1–S5.** S6 (Superset), S7
> (corruptions + protocole expérimental), S8 (analyse), S9 (mémoire final)
> et S10 (soutenance) **ne sont pas évaluées ici**, et ne sont pas comptées
> comme des manques.
