# Audit d'avancement du projet tuteuré (S1 à S5)

> Audit réalisé le **2026-04-18** sur la branche `S4` (modifications S5 présentes
> mais non encore committées à la racine du dépôt), à partir du dépôt réel et
> du fichier `docs/plan_travail_operationnel/plan_travail_operationnel_projet_tutore.tex`
> comme référence d'avancement.

---

## 1. Méthode d'évaluation

- **Périmètre strict : S1 à S5.** Les semaines S6 (Superset / tests e2e), S7
  (injection de corruptions + protocole expérimental), S8 (analyse des
  résultats), S9 (consolidation du mémoire) et S10 (soutenance) ne sont pas
  évaluées ici. Tout élément qui appartient à ces semaines, même absent, n'est
  **pas** considéré comme manquant.
- **Source de vérité technique : le dépôt réel.** L'audit s'appuie sur la
  lecture directe des fichiers (`docker-compose.yml`, `Makefile`,
  `.env.example`, `scripts/`, `spark/jobs/`, `contracts/`,
  `great_expectations/`, `airflow/dags/`, `reports/`, `docs/`), pas sur les
  bilans de session rédigés par l'auteur.
- **Référentiel d'avancement attendu :**
  `docs/plan_travail_operationnel/plan_travail_operationnel_projet_tutore.tex`,
  sections S1 à S5 et jalons J1 à J3.
- **Règles strictes appliquées.** Un élément n'est considéré « validé » que si
  sa preuve est observable dans le dépôt (fichier non vide, logique cohérente,
  traces d'exécution). Un élément dont l'existence ne suffit pas à prouver le
  fonctionnement est rangé en section « ambigus ». Les commentaires de
  l'auteur dans `docs/bilan_session_SX.md` sont utilisés comme indice, pas
  comme preuve.
- **Aucune modification du projet.** L'audit est non intrusif : aucun code,
  DAG, contrat, rapport LaTeX, PDF, README ou configuration n'a été altéré.
  Seul le présent fichier Markdown a été créé.

---

## 2. Points validés

### S1 — Cadrage et environnement Docker

| Élément attendu | Preuve observée |
|---|---|
| Arborescence du dépôt conforme | Répertoires `airflow/dags/`, `spark/jobs/`, `contracts/`, `great_expectations/{expectations,checkpoints}/`, `scripts/`, `docs/`, `data/{initial,generated}`, `superset/dashboards/` présents. |
| `docker-compose.yml` avec la stack attendue | 7 services définis (`minio`, `postgres`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker`, `superset`) avec healthchecks, volumes nommés (`minio_data`, `postgres_data`, `airflow_logs`, `superset_home`) et réseau `lakehouse_net`. |
| Ports exposés attendus | `9000`/`9001` (MinIO), `5432` (Postgres), `8080` (Spark master), `8081` (Spark worker), `8082` (Airflow), `8088` (Superset) — conformes au plan. |
| `Makefile` avec cibles de base | `up`, `down`, `logs`, `ps`, `clean` présentes (+ `init`, `ingest`, `validate-bronze`, `test-qg-corrupted`, `upload-reports`, `help`). |
| `.env.example` | Variables MinIO (`MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`), Postgres (`POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`), Airflow (`AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_SECRET_KEY`), Superset (`SUPERSET_SECRET_KEY`), et `DOCKER_GID`. `.env` ignoré par `.gitignore` (vérifié). |
| Script d'init MinIO | `scripts/init_minio.sh` : idempotent (`set -euo pipefail`, `mc mb --ignore-existing`), crée le bucket unique `lakehouse` et les quatre préfixes `bronze/`, `silver/`, `gold/`, `quality_reports/` via `.keep` objets. Attente sur `/minio/health/live` avec timeout. **Note :** le plan S1 évoque textuellement « buckets bronze/silver/gold/quality-reports », mais la convention retenue est bien un seul bucket `lakehouse` + préfixes, conforme au cahier des charges §8.2. |
| Script d'init Superset | `scripts/init_superset.sh` présent. |
| README avec instructions de démarrage | `README.md` de 206 lignes, bloc `## Démarrage en une commande` (`cp .env.example .env` → `make up` → `make init` → `make ingest` → `make validate-bronze`), tableau des services + URLs, tableau complet des cibles Make, section « Structure du dépôt », section « État d'avancement » honnête sur S1→S4. |
| Plan détaillé du mémoire PI2 | `docs/memoire_pi2/plan_detaille_memoire_PI2.tex` (55 061 octets), PDF compilé `.pdf` présent (331 KB). |

### S2 — Données et ingestion Bronze

| Élément attendu | Preuve observée |
|---|---|
| `scripts/generate_data.py` opérationnel | Script de 20 104 octets présent. `data/generated/source_a/` contient **620 CSV** `transactions_YYYY-MM-DD.csv`, `source_b/` contient **620 JSONL** `events_YYYY-MM-DD.jsonl`, `source_c/` contient **24 Parquet** `products_*.parquet`. Cohérent avec la cadence attendue (~2 ans de données journalières + 24 mois mensuels). |
| Documentation des schémas | `docs/schemas_sources.md` (5 282 octets) documente les trois sources. |
| `spark/jobs/ingest_bronze.py` 3 sources partitionnées | Job de 11 674 octets : lit `data/generated/source_a/transactions_*.csv` et écrit `s3a://lakehouse/bronze/source_a/` partitionné `year/month/day` dérivé de `order_purchase_timestamp` ; lit `source_b/events_*.jsonl` et écrit `bronze/source_b/` partitionné `year/month/day` dérivé de `timestamp` ; lit `source_c/products_*.parquet` et écrit `bronze/source_c/` partitionné `year/month` dérivé de `valid_from`. Format d'origine conservé (CSV, JSON, Parquet). |
| Mode d'écriture idempotent | `spark.sql.sources.partitionOverwriteMode = dynamic` + `.mode("overwrite")` : ré-exécution sans effet de bord sur les partitions non reproduites. |
| Credentials non codés en dur | `_read_env()` lit `MINIO_ROOT_USER`/`MINIO_ROOT_PASSWORD` (fallback `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`), lève `KeyError` si absent. |
| Configuration S3A MinIO | `fs.s3a.endpoint`, `fs.s3a.path.style.access=true`, `fs.s3a.connection.ssl.enabled=false`, `SimpleAWSCredentialsProvider`. |
| Cible `make ingest` | Lance `spark-submit` avec les packages `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` dans le conteneur `spark-master`. |

### S3 — Contrats de données et Quality Gate Bronze

| Élément attendu | Preuve observée |
|---|---|
| 3 contrats YAML Bronze | `contracts/source_a.yaml` (2 374 o), `contracts/source_b.yaml` (2 352 o), `contracts/source_c.yaml` (2 663 o). Chacun définit `schema` (type, nullable, description), contraintes (`min`, `pattern`, `enum`), `quality.primary_key`, `quality.freshness`. |
| Initialisation Great Expectations | `great_expectations/great_expectations.yml` (config_version 3.0, stores FilesystemBackend, data_docs_sites local). |
| Suites d'expectations Bronze | `great_expectations/expectations/bronze_source_{a,b,c}.json`. Suite A : ~17 expectations (schema, existence colonnes, non-null sur clés `order_id`/`customer_id`/`order_purchase_timestamp`/`product_id`, bornes `price/freight_value/payment_value ≥ 0`, enum `payment_type`, regex `customer_state`). |
| Checkpoint Bronze | `great_expectations/checkpoints/bronze_checkpoint.yml` : 3 validations (source_a, source_b, source_c) avec `StoreValidationResultAction` + `UpdateDataDocsAction`. |
| Moteur de validation Bronze | `scripts/validate_bronze.py` (18 074 o) : charge les suites JSON, évalue chaque expectation en pandas (+ pyarrow pour JSONL de source_b), gère sévérité `critical`/`warning`, accepte `--run-id` (Airflow) pour nommer les rapports, code retour 0/1/2. |
| Démonstration « fichier corrompu = pipeline bloqué » | `scripts/test_qg_corrupted.py` : supprime la colonne `order_id` de source_a, relance `validate_bronze.py` sur le jeu corrompu, vérifie `returncode == 1` et liste les expectations échouées dans le rapport JSON. Logique correcte et reproductible. |
| Rapports HTML + JSON avec `run_id` | `scripts/validate_bronze.py` produit `bronze_report_<run_id>.{json,html}` dans `reports/`. Exemple réel dans `reports/` : `bronze_report_20260413_184255.{html,json}` (horodatage en fallback). Les rapports Silver S5 utilisent bien le `run_id` Airflow (`silver_report_e2e_20260417_183142.{json,html}`). |
| Upload des rapports vers MinIO | `scripts/upload_reports_minio.py` (4 057 o) : upload vers `s3a://lakehouse/quality_reports/` (prefix Bronze + Silver). Cible `make upload-reports`. |
| DAG Airflow minimal Bronze + QG | `airflow/dags/lakehouse_pipeline.py` existe. La chaîne exacte incluse dans le DAG est désormais plus riche (S5), mais contient bien le segment `ingest_bronze → qg_bronze → upload_qg_reports` requis en S3. |

### S4 — Couche Silver et Quality Gate Silver

| Élément attendu | Preuve observée |
|---|---|
| `spark/jobs/transform_silver.py` | Job de 19 233 octets : 3 fonctions `transform_source_{a,b,c}`. Lit Bronze depuis `s3a://lakehouse/bronze/`, applique déduplication par clé métier via `Window.row_number`, gestion des nulls critiques (`dropna`), cast de types, normalisation de chaînes, écrit Parquet partitionné sous `s3a://lakehouse/silver/`. Émet un rapport volumes (`silver_counts_<run_id>.json`) avec `bronze_count`, `after_nulls`, `silver_count`, `dropped_nulls`, `dropped_dedup` par source. CLI `--run-id`. |
| Clés de dédup Silver cohérentes avec les contrats | A : `(order_id, product_id)` garde le timestamp le plus récent ; B : `event_id` garde la première occurrence chronologique ; C : `(product_id, valid_from)` garde `valid_to` le plus récent (null = actif). |
| Contrats Silver | `contracts/silver/source_a.yaml` (3 680 o), `b.yaml` (3 522 o), `c.yaml` (3 547 o). Ajoutent `unique_key`, `not_null`, `value_ranges`, `enums`, et **`referential_integrity`** (A.product_id → C, B.product_id → C). |
| Expectations Silver | `great_expectations/expectations/silver_source_{a,b,c}.json`. Suite A : schema étendu (inclut `year/month/day`), non-null clés, `expect_compound_columns_to_be_unique` sur `(order_id, product_id)`, bornes ≥ 0, enum `payment_type` + null, regex `customer_state` en **warning**, et **`expect_column_values_to_be_in_set` avec `value_set: "$ref:source_c.product_id"`** (FK dynamique). |
| Checkpoint Silver | `great_expectations/checkpoints/silver_checkpoint.yml` : 3 validations (source_c d'abord, puis source_a et source_b avec `depends_on: [source_c]`), conforme à l'ordre attendu pour la résolution FK. |
| Validateur Silver | `scripts/validate_silver.py` (13 474 o) : télécharge les Parquet Silver via SDK `minio`, reconstruit les colonnes de partitionnement depuis le path (regex `(year\|month\|day)=(\d+)`), charge `source_c` en premier, résout les `"$ref:..."` en `value_set` effectif, réutilise le moteur d'évaluation commun à `validate_bronze.py` pour garantir la cohérence sémantique Bronze↔Silver. |
| DAG Airflow étendu jusqu'à Silver | `lakehouse_pipeline.py` contient le segment `ingest_bronze → qg_bronze → transform_silver → qg_silver` (avec aussi `upload_qg_reports` en `trigger_rule=all_done`). Run_id propagé en env `AIRFLOW_RUN_ID` et en `--run-id` aux scripts. |
| Preuve « Bronze passe / Silver bloque » | `scripts/test_qg_silver_differential.py` (8 093 o) : mini jeu synthétique avec une transaction portant un `product_id = "ghost_product_does_not_exist"` absent du catalogue. Montre que la suite Bronze ne contient pas de règle FK (Bronze passe) et que la suite Silver avec FK résolue rejette (`expect_column_values_to_be_in_set` échoue). Verdict final `exit 0` si le comportement attendu est observé, `exit 1` sinon. |

### S5 — Couche Gold et DAG complet

| Élément attendu | Preuve observée |
|---|---|
| `spark/jobs/aggregate_gold.py` | Job de 17 906 octets. Construit 4 tables Gold à partir des Parquet Silver : `dim_produit` (SCD2 → état courant via `Window.row_number` sur `valid_to DESC NULLS FIRST, valid_from DESC`), `dim_client` (agrégats par `customer_id` : `nb_orders`, `first/last_order_ts`, `total_spent`, `customer_city/state`), `fact_transactions` (grain `date × category × region`, partitionné `year/month`), `fact_evenements` (grain `date`, partitionné `year/month`, KPI `cart_abandon_rate`). CLI `--run-id`. Mode `overwrite` dynamique. Credentials MinIO en env. |
| DAG Airflow complet bout-en-bout | `airflow/dags/lakehouse_pipeline.py` (14 500 o) — chaîne **9 tâches** : `init_audit_runs → register_run_start → ingest_bronze → qg_bronze → transform_silver → qg_silver → aggregate_gold` puis en parallèle `{upload_qg_reports, register_run_end}` (tous deux en `trigger_rule=all_done`). `AIRFLOW_RUN_ID` propagé à chaque job Spark. |
| Table `audit_runs` en PostgreSQL | DDL embarquée dans `lakehouse_pipeline.py` : `audit_runs (run_id PK, commit_hash, started_at, finished_at, status, bronze_rows, silver_rows, gold_rows, details JSONB)`. Créée idempotement par `init_audit_runs`. Alimentation : `register_run_start` (`status='running'`), `register_run_end` (finalise status + volumes depuis `silver_counts_<run_id>.json` et `gold_counts_<run_id>.json`, sérialise `details`). |
| Lecture du commit hash | `_read_commit_hash()` : lit `/opt/airflow/git/HEAD`, déréférence la ref et gère les `packed-refs`. Volume `.git` monté read-only dans le scheduler. Fallback `"unknown"` silencieux. |
| Exécution complète bout-en-bout sur données propres | **Preuve réelle** dans `reports/` : `silver_counts_e2e_20260417_183142.json` (bronze_count A : 2 253 000 ; B : 28 016 839 ; C : 790 824 ; silver dédup A : ‑10 225 lignes) et `gold_counts_e2e_20260417_183142.json` (`dim_produit`: 32 951 ; `dim_client`: 2 239 016 ; `fact_transactions`: 86 052 ; `fact_evenements`: 626). Rapport Silver JSON volumineux (3,3 Mo). Nommage `e2e_<horodatage>` cohérent avec un `run_id` Airflow. |
| Configuration pour écrire run_id / commit / volumes | Implémentée dans les deux callables `PythonOperator` via `psycopg2`. `details` JSONB contient les chemins de rapports et les contenus complets des compteurs. |

---

## 3. Points manquants

Seuls les éléments attendus **dans le plan S1–S5** sont listés ici.

### S1

- **Aucun manque détecté sur S1.**

### S2

- Dans les « Points de vigilance » du plan S2, la case « prévoir un mécanisme
  de marqueur ou un mode overwrite contrôlé par paramètre » est cochée. Le job
  repose effectivement sur `partitionOverwriteMode=dynamic`, ce qui évite la
  re-ingestion duplicante mais **n'implémente pas un marqueur explicite**. Ce
  n'est pas demandé comme livrable ; il est seulement signalé qu'une des deux
  options prévues a été retenue.

### S3

- **Aucun manque bloquant détecté sur S3.**
- Le plan S3 requiert que les rapports aient un nom « incluant le `run_id`
  Airflow ». C'est effectif via la propagation de `AIRFLOW_RUN_ID`/`--run-id`
  dans le DAG et dans `validate_bronze.py`, mais le rapport Bronze historique
  présent sur disque (`bronze_report_20260413_184255.{html,json}`) porte
  encore un horodatage et non un run_id Airflow — il date d'avant
  l'enrichissement. Non bloquant (la capacité est en place).

### S4

- **Aucun manque bloquant détecté sur S4.**
- L'exigence « vérifier qu'une corruption introduite uniquement en Bronze
  passe Bronze mais est bloquée par Silver » est prouvée **in memory** par
  `test_qg_silver_differential.py` (pas de stack requise). Une démonstration
  bout-en-bout via Airflow sur données MinIO réelles n'est pas rejouable
  automatiquement, mais le plan n'exige pas ce niveau de preuve.

### S5

- **Aucun manque bloquant détecté sur S5.** Les livrables principaux (job Gold,
  DAG complet, table `audit_runs`) sont présents et ont été exercés au moins
  une fois bout-en-bout avec succès (rapports `e2e_20260417_183142` sur
  disque).
- Le plan S5 mentionne en « Points de vigilance » (non cochés) : documenter
  précisément les KPI Gold choisis (documenté dans la docstring de
  `aggregate_gold.py` mais pas encore dans un chapitre mémoire versionné — voir
  section 4), éviter les jointures trop coûteuses (une seule jointure
  `df_a × dim_produit`, acceptable), valider que `audit_runs` est écrite
  même en cas d'échec (implémenté via `trigger_rule=all_done` sur
  `register_run_end`).

---

## 4. Points ambigus / à vérifier manuellement

Ces points existent matériellement dans le dépôt mais ne peuvent pas être
tranchés par un simple audit statique.

- **DAG rejouable en une commande sur machine vierge (S1).** Le critère de
  validation S1 est : « `make up` suivi de l'ouverture des consoles
  fonctionne sur une machine vierge ». Le `docker-compose.yml`, le `Makefile`
  et le `init_minio.sh` contiennent toute la logique nécessaire, mais aucun
  test automatisé (CI ou script de bring-up) ne prouve la reproductibilité.
  Le bilan S5 signale d'ailleurs deux ajustements environnement (`mem_limit:
  16g` calibré sur une machine 62 Go RAM, `chmod 0777 reports/` non
  versionné) qui peuvent ne pas reproduire tels quels sur une autre machine.
  **À vérifier manuellement.**

- **Périmètre de contrôle du Quality Gate Bronze (S3).** Le plan demande que
  le QG Bronze s'exerce sur « les données du bucket Bronze ». L'implémentation
  `validate_bronze.py` et la cible `make validate-bronze` lisent
  `data/generated/` (fichiers locaux, pré-ingestion), pas
  `s3a://lakehouse/bronze/`. Dans le DAG Airflow, `qg_bronze` est placée
  **après** `ingest_bronze` et lit `/opt/data/generated/` (bind-mount du même
  répertoire local). Cela fonctionne parce que Bronze conserve le format
  d'origine, mais on ne contrôle pas la donnée effectivement écrite sur
  MinIO ; on contrôle celle qui va l'être. **Écart de sémantique à vérifier
  avec le tuteur.**

- **Exécution bout-en-bout S3/S4 via l'UI Airflow.** Les bilans de session
  S3 et S4 mentionnent explicitement que le DAG n'avait pas été déclenché
  depuis l'UI Airflow avant S5. Le run `e2e_20260417_183142` (S5) a bien
  validé l'ensemble de la chaîne, donc le critère S4 « le DAG s'exécute
  jusqu'à Silver » est transitivement prouvé — mais par un seul run, et avec
  5 obstacles environnementaux contournés à la volée (OOM killer, docker.sock
  permissions, partitions Parquet perdues, scheduler silencieusement cassé).
  **Robustesse à re-vérifier sur plusieurs exécutions indépendantes.**

- **Chapitre conception / implémentation du mémoire.** Le plan S1→S5 exige des
  avancées successives du mémoire (parties Bronze, contrats, QG, Silver,
  Gold, orchestration). Le fichier `docs/memoire_pi2/plan_detaille_memoire_PI2.tex`
  existe bien et a été compilé (PDF 22 pages selon le bilan S5), et plusieurs
  bilans revendiquent l'ajout de sections (4.5, 4.6, 4.7, 4.8, 4.9, 4.11).
  **Toutefois, `docs/memoire_pi2/plan_detaille_memoire_PI2.tex` n'apparaît
  pas en modifié dans `git status`** (il est suivi par un commit, mais le
  bilan S5 note que les modifications TeX S5 ne sont pas versionnées). Impossible
  de confirmer par audit statique l'état réel du mémoire au-delà de la version
  committée en S3. **À vérifier manuellement : quelles sections sont dans le
  TeX actuel du dépôt vs. quelles sections sont seulement dans la copie
  locale de l'auteur.**

- **Version des expectations Bronze.** L'audit a vérifié la suite `bronze_source_a.json`
  en détail (~17 expectations, cohérentes avec le contrat). Les suites
  `bronze_source_b.json` et `bronze_source_c.json` n'ont pas été ouvertes
  intégralement — leur alignement sur les contrats B et C est présumé mais
  non démontré par cet audit. **Lecture croisée rapide recommandée.**

- **Cible `make validate-silver` et `make test-qg-silver`.** Le `Makefile`
  expose `validate-bronze` et `test-qg-corrupted`, mais **pas d'équivalent
  Silver** (ni `validate-silver`, ni `test-qg-silver-differential`). La
  validation Silver n'est accessible que via le DAG ou via
  `python3 scripts/test_qg_silver_differential.py`. Non bloquant, mais crée
  une asymétrie ergonomique Bronze/Silver que l'auteur peut vouloir combler.

- **État Git.** La branche courante est `S4`, et `git status` liste 6 fichiers
  modifiés non committés (`.env.example`, `airflow/dags/lakehouse_pipeline.py`,
  `docker-compose.yml`, `scripts/validate_bronze.py`, `scripts/validate_silver.py`,
  `spark/jobs/transform_silver.py`) plus 4 fichiers non suivis (`docs/bilan_session_S{3,4,5}.md`,
  `spark/jobs/aggregate_gold.py`). **Autrement dit, tout le travail S5
  (code + bilan) n'est pas encore engagé dans l'historique.** Le dépôt
  « reflète » l'état S4 committé, mais l'audit s'appuie sur le contenu réel
  du working tree — qui est bien à jour S5.

---

## 5. Synthèse par semaine

| Semaine | Statut | Justification courte |
|---|---|---|
| **S1** | **Validée** | Stack Docker complète (7 services), Makefile, `.env.example`, scripts d'init MinIO et Superset, README en une commande, plan détaillé du mémoire présent. Aucune carence bloquante. |
| **S2** | **Validée** | `generate_data.py` a produit 620+620+24 fichiers exploitables dans `data/generated/`, `ingest_bronze.py` écrit les 3 sources partitionnées sur `s3a://lakehouse/bronze/` avec idempotence (`partitionOverwriteMode=dynamic`). Format d'origine conservé. |
| **S3** | **Validée** | 3 contrats YAML, 3 suites d'expectations Bronze, `bronze_checkpoint.yml`, moteur `validate_bronze.py` avec sévérités, `test_qg_corrupted.py` qui prouve le blocage sur colonne manquante, rapports HTML/JSON + upload MinIO, DAG minimal opérationnel. Jalon J2 tenu. |
| **S4** | **Validée** | `transform_silver.py` avec dédup par clé/nulls/normalisation, contrats Silver avec FK référentielle, suites Silver incluant `expect_compound_columns_to_be_unique` et FK dynamique `$ref:source_c.product_id`, `validate_silver.py` résolvant les FK, DAG étendu à `qg_silver`, et `test_qg_silver_differential.py` prouvant que la transaction orpheline passe Bronze mais est bloquée par Silver. |
| **S5** | **Validée** | `aggregate_gold.py` produit 4 tables (dim_produit, dim_client, fact_transactions, fact_evenements) avec partitionnement cohérent. DAG Airflow 9 tâches bout-en-bout avec table `audit_runs` (run_id, commit_hash, started/finished, volumes par couche, JSONB details). Exécution réelle `e2e_20260417_183142` en succès tracée dans `reports/` (31 M lignes Bronze → 2,35 M lignes Gold). Jalon J3 tenu. |

**Statut des jalons :**
- **J1** (fin S1, environnement et périmètre) : **atteint.**
- **J2** (fin S3, Bronze + QG opérationnels, « fichier corrompu = pipeline
  bloqué ») : **atteint.**
- **J3** (fin S5, pipeline complet bout-en-bout + `audit_runs`) : **atteint**,
  avec une preuve d'exécution réelle (run success le 2026-04-17).

---

## 6. Résumé global

**Sur le périmètre S1→S5, le projet est en avance nette sur la feuille de route
minimale du plan.** L'intégralité des livrables techniques attendus pour J1,
J2 et J3 est présente dans le dépôt avec des preuves exploitables : 7 services
Docker, pipeline Bronze/Silver/Gold versionné, contrats YAML et suites
Great Expectations aux deux couches, quality gates distincts avec démonstration
reproductible de leur valeur ajoutée (`test_qg_corrupted.py` en Bronze,
`test_qg_silver_differential.py` en Silver), orchestration Airflow bout-en-bout
et table d'audit PostgreSQL alimentée par un run e2e réel.

**Points solides :**

- Cohérence forte entre les contrats YAML, les suites JSON, les jobs Spark et
  les moteurs de validation (un moteur commun réutilisé entre Bronze et
  Silver pour garantir la sémantique).
- Idempotence et rejouabilité correctement conçues à toutes les couches
  (partitionOverwriteMode dynamique, DDL `CREATE TABLE IF NOT EXISTS`,
  `ON CONFLICT (run_id) DO UPDATE`, scripts d'init en `set -euo pipefail`).
- Traçabilité de bout en bout : `run_id` Airflow propagé dans les rapports
  et dans PostgreSQL, commit hash Git capturé, volumes par couche écrits sur
  disque **et** dans `audit_runs.details` (JSONB).
- Preuve pédagogique pertinente de la différence Bronze/Silver
  (`test_qg_silver_differential.py`) : la couche Silver ajoute une garantie
  d'intégrité référentielle absente du Bronze, et c'est démontré.

**Points de vigilance avant d'aller plus loin (vers S6) :**

1. **Engager S5 dans Git.** Plusieurs fichiers centraux (DAG, `aggregate_gold.py`,
   `transform_silver.py`, `validate_*.py`, `docker-compose.yml`, `.env.example`)
   sont en « modifié » ou « non suivi » dans `git status`. Tant qu'un commit
   S5 n'est pas poussé, le dépôt lu par un tiers ne reflète **pas** ce qui est
   effectivement exécutable localement.
2. **Clarifier la sémantique du QG Bronze.** Le validateur lit `data/generated/`
   (fichiers locaux) et non `s3a://lakehouse/bronze/`. Ça tient parce que
   Bronze conserve le format d'origine, mais l'écart avec la formulation du
   plan mérite une mention explicite dans le mémoire (ou un ajustement).
3. **Fragilité environnementale.** Le run e2e S5 n'a été possible qu'après cinq
   correctifs runtime (OOM, docker.sock GID, permissions `reports/`, logs
   scheduler, partitions Parquet perdues). Certains correctifs sont versionnés
   (`mem_limit`, `group_add`, `DOCKER_GID`), d'autres non (`chmod 0777
   reports/`, `chown -R airflow:root` des logs). Documenter explicitement ces
   prérequis dans le README évitera un blocage lors d'une démonstration sur
   une autre machine.
4. **Version mémoire vs. dépôt.** Les sections 4.7, 4.8, 4.9, 4.11 du mémoire
   sont revendiquées dans les bilans mais ne sont pas versionnées. Ce n'est
   pas bloquant pour le périmètre S1→S5, mais cela deviendra critique en
   approche J5 (fin S9) où le tuteur doit pouvoir relire la version du dépôt.

> **Cet audit est strictement limité à S1–S5.** Les semaines S6 (Superset et
> tests e2e), S7 (injection de corruptions et protocole expérimental), S8
> (analyse des résultats), S9 (consolidation du mémoire) et S10 (soutenance)
> **ne sont pas évaluées** et les éléments qui en relèvent ne comptent pas
> comme manques dans la section 3.
