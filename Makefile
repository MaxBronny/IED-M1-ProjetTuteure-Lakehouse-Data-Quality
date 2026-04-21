# =====================================================================
# Makefile - Lakehouse Bronze/Silver/Gold + Data Quality
# Point d'entree pour piloter l'environnement Docker Compose local.
# =====================================================================

COMPOSE := docker compose

.PHONY: help up down logs ps clean init ingest validate-bronze validate-silver test-qg-corrupted test-qg-silver test-qg-silver-differential test-audit-runs-failure upload-reports

help: ## Affiche la liste des cibles disponibles
	@echo "Cibles disponibles :"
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
	@echo "  make upload-reports             - uploade les rapports locaux vers MinIO (stack active)"
	@echo "  make clean                      - arrete l'environnement et supprime les volumes nommes"

up: ## Demarre l'environnement en arriere-plan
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
	python3 scripts/test_qg_corrupted.py \
	  --data-dir data/generated \
	  --ge-dir great_expectations

test-qg-silver-differential: ## Prouve in-memory qu'une FK orpheline passe Bronze mais est bloquee par Silver
	@echo ">>> Test differentiel Bronze/Silver sur un product_id orphelin (pas de stack requise)."
	python3 scripts/test_qg_silver_differential.py

# Alias court pour la symetrie avec test-qg-corrupted
test-qg-silver: test-qg-silver-differential ## Alias de test-qg-silver-differential

test-audit-runs-failure: ## Verifie que audit_runs est bien ecrite meme en cas d'echec d'une etape (stack active requise)
	@echo ">>> Test de robustesse audit_runs : scenarios de succes et d'echec simules en PG reel."
	python3 scripts/test_audit_runs_failure.py

upload-reports: ## Uploade les rapports locaux vers MinIO (stack Docker active requise)
	@echo ">>> Upload des rapports vers s3a://lakehouse/quality_reports/bronze/"
	python3 scripts/upload_reports_minio.py \
	  --report-dir reports \
	  --endpoint http://localhost:9000

clean: ## Arrete l'environnement et supprime les volumes nommes du projet
	@echo ">>> Suppression des conteneurs, du reseau et des volumes nommes du projet."
	@echo ">>> Les bind mounts (./data, ./airflow/dags, ./spark/jobs) sont preserves."
	$(COMPOSE) down --volumes --remove-orphans
