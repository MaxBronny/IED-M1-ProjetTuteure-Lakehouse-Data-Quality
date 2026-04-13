# =====================================================================
# Makefile - Lakehouse Bronze/Silver/Gold + Data Quality
# Point d'entree pour piloter l'environnement Docker Compose local.
# =====================================================================

COMPOSE := docker compose

.PHONY: help up down logs ps clean init ingest validate-bronze test-qg-corrupted upload-reports

help: ## Affiche la liste des cibles disponibles
	@echo "Cibles disponibles :"
	@echo "  make up                 - demarre l'environnement en arriere-plan"
	@echo "  make down               - arrete l'environnement (conteneurs + reseau)"
	@echo "  make logs               - affiche les logs de tous les services en suivi"
	@echo "  make ps                 - affiche l'etat des services"
	@echo "  make init               - initialise MinIO (bucket lakehouse) puis Superset (db + admin)"
	@echo "  make ingest             - lance le job Spark d'ingestion Bronze (3 sources)"
	@echo "  make validate-bronze    - execute le quality gate Bronze sur les donnees locales"
	@echo "  make test-qg-corrupted  - teste que le quality gate bloque sur donnees corrompues"
	@echo "  make upload-reports     - uploade les rapports locaux vers MinIO (stack active)"
	@echo "  make clean              - arrete l'environnement et supprime les volumes nommes"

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

test-qg-corrupted: ## Teste que le quality gate bloque sur donnees corrompues
	@echo ">>> Test du quality gate Bronze avec donnees corrompues."
	python3 scripts/test_qg_corrupted.py \
	  --data-dir data/generated \
	  --ge-dir great_expectations

upload-reports: ## Uploade les rapports locaux vers MinIO (stack Docker active requise)
	@echo ">>> Upload des rapports vers s3a://lakehouse/quality_reports/bronze/"
	python3 scripts/upload_reports_minio.py \
	  --report-dir reports \
	  --endpoint http://localhost:9000

clean: ## Arrete l'environnement et supprime les volumes nommes du projet
	@echo ">>> Suppression des conteneurs, du reseau et des volumes nommes du projet."
	@echo ">>> Les bind mounts (./data, ./airflow/dags, ./spark/jobs) sont preserves."
	$(COMPOSE) down --volumes --remove-orphans
