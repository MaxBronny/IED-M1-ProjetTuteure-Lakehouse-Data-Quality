# =====================================================================
# Makefile - Lakehouse Bronze/Silver/Gold + Data Quality
# Point d'entree pour piloter l'environnement Docker Compose local.
# =====================================================================

COMPOSE := docker compose

.PHONY: help up down logs ps clean init

help: ## Affiche la liste des cibles disponibles
	@echo "Cibles disponibles :"
	@echo "  make up      - demarre l'environnement en arriere-plan"
	@echo "  make down    - arrete l'environnement (conteneurs + reseau)"
	@echo "  make logs    - affiche les logs de tous les services en suivi"
	@echo "  make ps      - affiche l'etat des services"
	@echo "  make init    - initialise MinIO (bucket lakehouse) puis Superset (db + admin)"
	@echo "  make clean   - arrete l'environnement et supprime les volumes nommes"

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

clean: ## Arrete l'environnement et supprime les volumes nommes du projet
	@echo ">>> Suppression des conteneurs, du reseau et des volumes nommes du projet."
	@echo ">>> Les bind mounts (./data, ./airflow/dags, ./spark/jobs) sont preserves."
	$(COMPOSE) down --volumes --remove-orphans
