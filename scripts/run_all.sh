#!/usr/bin/env bash
# =====================================================================
# Nom : scripts/run_all.sh
# Rôle : Enchaîne tout le projet en une commande : stack Docker, initialisation, génération des données, run du DAG, dashboards.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make all [SCALE=1] [TIMEOUT=3600]   (ou ./scripts/run_all.sh 1 3600)
# =====================================================================
#
# Etapes :
#   1. .env cree depuis .env.example s'il manque
#   2. make up  : demarrage des 8 services, attente des healthchecks
#   3. make init : bucket MinIO + compte admin Superset
#   4. venv .venv + dependances, generation des donnees (--scale SCALE)
#   5. depause et declenchement du DAG lakehouse_pipeline, attente de la fin
#   6. make kpi-metier et make kpi-qualite (dashboards Superset)
#
# Code retour : 0 = run complet et dashboards crees ; 1 = un quality gate a
# bloque le pipeline ou une etape a echoue ; 2 = delai d'attente depasse.

set -euo pipefail

SCALE="${1:-1}"
TIMEOUT="${2:-3600}"
DAG="lakehouse_pipeline"
SCHEDULER="lakehouse_airflow_scheduler"

cd "$(dirname "$0")/.."

step() { echo; echo ">>> [$(date +%H:%M:%S)] $*"; }

# 1. configuration
if [ ! -f .env ]; then
  cp .env.example .env
  step ".env cree depuis .env.example (verifier DOCKER_GID : $(stat -c '%g' /var/run/docker.sock 2>/dev/null || echo '?') attendu)"
fi

# 2. stack
step "Demarrage des services"
make up
step "Attente des healthchecks (MinIO, PostgreSQL, Airflow webserver, Superset)"
for i in $(seq 1 60); do
  n=$(docker ps --format '{{.Names}} {{.Status}}' | grep -c 'healthy)' || true)
  [ "$n" -ge 4 ] && break
  sleep 5
done
docker ps --format '  {{.Names}}  {{.Status}}' | grep lakehouse

# 3. initialisation
step "Initialisation MinIO et Superset"
make init

# 4. donnees
if [ ! -x .venv/bin/python ]; then
  step "Creation de l'environnement virtuel .venv"
  python3 -m venv .venv
fi
.venv/bin/pip install -q -r scripts/requirements.txt
step "Generation des donnees (--scale $SCALE)"
.venv/bin/python scripts/generate_data.py --scale "$SCALE" --seed 42

# 5. DAG
step "Attente de l'enregistrement du DAG par le scheduler"
for i in $(seq 1 36); do
  docker exec "$SCHEDULER" airflow dags list -o json 2>/dev/null | grep -q '"is_paused": "\(True\|False\)"' && break
  sleep 5
done
docker exec "$SCHEDULER" airflow dags unpause "$DAG" >/dev/null
RUN_ID="all_$(date -u +%Y%m%d_%H%M%S)"
step "Declenchement du DAG ($RUN_ID)"
docker exec "$SCHEDULER" airflow dags trigger --run-id "$RUN_ID" "$DAG" >/dev/null
echo "    suivi : http://localhost:8082 (DAG $DAG)"

T0=$(date +%s)
prev=""
while true; do
  sleep 20
  states=$(docker exec "$SCHEDULER" airflow tasks states-for-dag-run "$DAG" "$RUN_ID" -o json 2>/dev/null \
    | python3 -c "import sys, json; print(' '.join(r['task_id'] + '=' + str(r['state']) for r in json.load(sys.stdin)))" 2>/dev/null || true)
  if [ "$states" != "$prev" ]; then
    echo "    [$(date +%H:%M:%S)] $states"
    prev="$states"
  fi
  case " $states " in
    *" register_run_end=success "*|*" register_run_end=failed "*) break ;;
  esac
  if [ $(( $(date +%s) - T0 )) -ge "$TIMEOUT" ]; then
    echo "!!! Delai de $TIMEOUT s depasse, le run $RUN_ID tourne encore."
    exit 2
  fi
done

case " $states " in
  *" aggregate_gold=success "*)
    step "Run $RUN_ID termine avec succes en $(( ($(date +%s) - T0) / 60 )) min" ;;
  *)
    echo
    echo "!!! Run $RUN_ID arrete : un quality gate a bloque le pipeline ou une tache a echoue."
    echo "    Rapports dans reports/, detail des taches dans Airflow (http://localhost:8082)."
    exit 1 ;;
esac

# 6. dashboards
step "Dashboards Superset"
make kpi-metier
make kpi-qualite

step "Termine. Airflow : http://localhost:8082  Superset : http://localhost:8088  MinIO : http://localhost:9001"
