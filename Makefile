# =====================================================================
# Nom : Makefile
# Rôle : Point d'entrée de pilotage du projet : stack Docker, pipeline, quality gates, dashboards BI et tests.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make <cible> (ex. make help, make up, make ingest)
# =====================================================================

# =====================================================================
# Makefile - Lakehouse Bronze/Silver/Gold + Data Quality
# Point d'entree pour piloter l'environnement Docker Compose local.
# =====================================================================

COMPOSE := docker compose

# Charge les variables de .env (identifiants MinIO/PostgreSQL) pour les cibles
# qui les passent aux conteneurs via docker exec ou aux scripts Python.
-include .env
export

.PHONY: all help up down logs ps clean init ingest validate-bronze validate-silver test-qg-corrupted test-qg-silver test-qg-silver-differential test-audit-runs-failure upload-reports export-gold setup-superset-kpi kpi-metier export-qa setup-superset-qa kpi-qualite export-dashboards test-e2e kpi-metier-fallback test-kpi-values clean-experiments

help: ## Affiche la liste des cibles disponibles
	@echo "Cibles disponibles :"
	@echo "  make all [SCALE=1]              - tout en une commande : stack, init, donnees, run du DAG, dashboards"
	@echo "  make up                         - demarre l'environnement en arriere-plan"
	@echo "  make down                       - arrete l'environnement (conteneurs + reseau)"
	@echo "  make logs                       - affiche les logs de tous les services en suivi"
	@echo "  make ps                         - affiche l'etat des services"
	@echo "  make init                       - initialise MinIO (bucket lakehouse) puis Superset (db + admin)"
	@echo "  make ingest                     - lance le job Spark d'ingestion Bronze (3 sources)"
	@echo "  make validate-bronze            - execute le quality gate Bronze sur les donnees locales"
	@echo "  make validate-silver            - execute le quality gate Silver (lit Parquet depuis MinIO)"
	@echo "  make test-qg-corrupted          - teste que le quality gate Bronze bloque sur donnees corrompues"
	@echo "  make test-qg-silver-differential - prouve que Bronze passe mais Silver bloque une FK orpheline"
	@echo "  make test-audit-runs-failure    - verifie qu'audit_runs est ecrite meme si une etape echoue"
	@echo "  make export-gold                - materialise Gold (MinIO Parquet) dans le schema PG 'gold' (S6)"
	@echo "  make setup-superset-kpi         - configure Superset + dashboard KPI metier (S6)"
	@echo "  make kpi-metier                 - export-gold puis setup-superset-kpi (cible tout-en-un S6)"
	@echo "  make export-qa                  - materialise les metriques qualite (audit_runs + rapports) en PG (S6)"
	@echo "  make setup-superset-qa          - configure Superset + dashboard KPI qualite (S6)"
	@echo "  make kpi-qualite                - export-qa puis setup-superset-qa (cible tout-en-un S6)"
	@echo "  make export-dashboards          - exporte les dashboards Superset dans superset/dashboards/ (S6)"
	@echo "  make test-e2e                   - test d'integration bout-en-bout (mode check-only par defaut)"
	@echo "  make kpi-metier-fallback        - plan B Python matplotlib : regenere les 4 KPI metier en PNG (S6)"
	@echo "  make test-kpi-values            - reconcile KPI Superset vs Gold Parquet direct (S6)"
	@echo "  make upload-reports             - uploade les rapports locaux vers MinIO (stack active)"
	@echo "  make clean                      - arrete l'environnement et supprime les volumes nommes"
	@echo "  make clean-experiments          - dry-run du nettoyage MinIO/reports/logs experimentaux (S8)"
	@echo "                                    appliquer reellement : make clean-experiments ARGS=\"--yes\""

SCALE ?= 1
TIMEOUT ?= 3600

all: ## Tout en une commande : stack, init, donnees (SCALE=1), run du DAG, dashboards
	./scripts/run_all.sh $(SCALE) $(TIMEOUT)

up: ## Demarre l'environnement en arriere-plan
	@mkdir -p reports && chmod a+rwx reports
	$(COMPOSE) up -d

down: ## Arrete l'environnement (conteneurs + reseau, volumes preserves)
	$(COMPOSE) down

logs: ## Affiche les logs de tous les services en mode suivi
	$(COMPOSE) logs -f --tail=100

ps: ## Affiche l'etat des services
	$(COMPOSE) ps

init: ## Initialise MinIO (bucket lakehouse + prefixes) puis Superset (db + admin)
	./scripts/init_minio.sh
	./scripts/init_superset.sh

ingest: ## Lance le job Spark d'ingestion Bronze (3 sources vers s3a://lakehouse/bronze/)
	@echo ">>> Lancement du job ingest_bronze.py dans le conteneur spark-master."
	@echo ">>> Premiere execution : telechargement des JARs hadoop-aws (~1 min)."
	$(COMPOSE) exec \
	  -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD \
	  spark-master \
	  /opt/spark/bin/spark-submit \
	    --master 'local[2]' \
	    --conf spark.jars.ivy=/tmp/.ivy2 \
	    --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
	    /opt/spark-jobs/ingest_bronze.py

validate-bronze: ## Execute le quality gate Bronze sur les donnees locales (avec rapports)
	@echo ">>> Validation Bronze avec generation de rapports."
	@mkdir -p reports
	python3 scripts/validate_bronze.py \
	  --data-dir data/generated \
	  --ge-dir great_expectations \
	  --report-dir reports

validate-silver: ## Execute le quality gate Silver (lit les Parquet Silver depuis MinIO, stack active requise)
	@echo ">>> Validation Silver : lecture des Parquet depuis MinIO et execution des expectations."
	@mkdir -p reports
	python3 scripts/validate_silver.py \
	  --ge-dir great_expectations \
	  --report-dir reports \
	  --endpoint http://localhost:9000

test-qg-corrupted: ## Teste que le quality gate bloque sur donnees corrompues
	@echo ">>> Test du quality gate Bronze avec donnees corrompues."
	python3 tests/test_qg_corrupted.py \
	  --data-dir data/generated \
	  --ge-dir great_expectations

test-qg-silver-differential: ## Prouve in-memory qu'une FK orpheline passe Bronze mais est bloquee par Silver
	@echo ">>> Test differentiel Bronze/Silver sur un product_id orphelin (pas de stack requise)."
	python3 tests/test_qg_silver_differential.py

# Alias court pour la symetrie avec test-qg-corrupted
test-qg-silver: test-qg-silver-differential ## Alias de test-qg-silver-differential

test-audit-runs-failure: ## Verifie que audit_runs est bien ecrite meme en cas d'echec d'une etape (stack active requise)
	@echo ">>> Test de robustesse audit_runs : scenarios de succes et d'echec simules en PG reel."
	python3 tests/test_audit_runs_failure.py

export-gold: ## Materialise les 4 tables Gold (Parquet MinIO) dans le schema PG 'gold' (S6)
	@echo ">>> Export Gold -> PostgreSQL (schema gold). Stack active requise."
	docker exec \
	  -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD \
	  -e POSTGRES_USER -e POSTGRES_PASSWORD -e POSTGRES_DB \
	  -e POSTGRES_HOST=postgres \
	  lakehouse_airflow_scheduler \
	  python /opt/scripts/export_gold_to_postgres.py

setup-superset-kpi: ## Configure Superset : connexion Gold, datasets, 4 charts, dashboard "KPI metier" (S6)
	@echo ">>> Configuration Superset + dashboard KPI metier. Stack active requise."
	POSTGRES_USER=$${POSTGRES_USER:-airflow} \
	POSTGRES_PASSWORD=$${POSTGRES_PASSWORD:-airflow} \
	POSTGRES_DB=$${POSTGRES_DB:-airflow} \
	python3 scripts/setup_superset_kpi_metier.py

kpi-metier: export-gold setup-superset-kpi ## Cible tout-en-un S6 : export Gold puis setup Superset

export-qa: ## Materialise les metriques qualite (audit_runs + rapports) dans gold.qa_* (S6)
	@echo ">>> Export des metriques qualite vers PostgreSQL (schema gold)."
	docker exec \
	  -e POSTGRES_USER -e POSTGRES_PASSWORD -e POSTGRES_DB \
	  -e POSTGRES_HOST=postgres \
	  lakehouse_airflow_scheduler \
	  python /opt/scripts/export_quality_to_postgres.py

setup-superset-qa: ## Configure Superset + dashboard "KPI qualite" (5 charts) (S6)
	@echo ">>> Configuration Superset + dashboard KPI qualite."
	POSTGRES_USER=$${POSTGRES_USER:-airflow} \
	POSTGRES_PASSWORD=$${POSTGRES_PASSWORD:-airflow} \
	POSTGRES_DB=$${POSTGRES_DB:-airflow} \
	python3 scripts/setup_superset_kpi_qualite.py

kpi-qualite: export-qa setup-superset-qa ## Cible tout-en-un S6 : export QA puis setup Superset QA

export-dashboards: ## Exporte les dashboards Superset (ZIP YAML) dans superset/dashboards/ (S6)
	@echo ">>> Export des dashboards vers superset/dashboards/."
	python3 scripts/export_superset_dashboards.py

test-e2e: ## Test d'integration bout-en-bout (check-only par defaut; ajouter ARGS='--trigger' pour declenchement reel)
	@echo ">>> Test d'integration bout-en-bout (audit_runs + KPI metier Superset)."
	python3 tests/test_e2e_pipeline.py $(ARGS)

kpi-metier-fallback: ## Plan B Python matplotlib : regenere les 4 KPI metier en PNG si Superset est KO (S6)
	@echo ">>> Generation du fallback KPI metier (PNG) via matplotlib."
	@mkdir -p reports
	docker exec \
	  -e POSTGRES_USER -e POSTGRES_PASSWORD -e POSTGRES_DB \
	  -e POSTGRES_HOST=postgres \
	  lakehouse_airflow_scheduler \
	  python /opt/scripts/kpi_metier_fallback.py

test-kpi-values: ## Reconcile les KPI Superset vs calcul direct sur Gold Parquet (verifie KPI = valeurs attendues) (S6)
	@echo ">>> Reconciliation KPI metier : Superset vs Gold Parquet direct."
	python3 tests/test_kpi_metier_values.py

upload-reports: ## Uploade les rapports locaux vers MinIO (stack Docker active requise)
	@echo ">>> Upload des rapports vers s3a://lakehouse/quality_reports/bronze/"
	python3 scripts/upload_reports_minio.py \
	  --report-dir reports \
	  --endpoint http://localhost:9000

clean: ## Arrete l'environnement et supprime les volumes nommes du projet
	@echo ">>> Suppression des conteneurs, du reseau et des volumes nommes du projet."
	@echo ">>> Les bind mounts (./data, ./airflow/dags, ./spark/jobs) sont preserves."
	$(COMPOSE) down --volumes --remove-orphans

clean-experiments: ## Nettoie l'etat experimental (MinIO bronze/silver/gold + reports exp__* + logs) avant nouvelle campagne (S8)
	@echo ">>> Nettoyage experimental. Mode dry-run par defaut."
	@echo ">>> Pour appliquer reellement : make clean-experiments ARGS=\"--yes\""
	@echo ">>> Pour aussi supprimer reports/{bronze,silver}_report_exp__* : ARGS=\"--yes --reports\""
	./scripts/clean_experiments.sh $(ARGS)
