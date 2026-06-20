#!/usr/bin/env bash
# =====================================================================
# Nom : scripts/init_superset.sh
# Rôle : Initialise Superset : base de métadonnées et compte administrateur.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make init (ou ./scripts/init_superset.sh)
# =====================================================================

# =====================================================================
# init_superset.sh - Initialisation de Superset
#
# Execute les trois etapes obligatoires apres le premier demarrage
# du conteneur Superset :
#   1. superset db upgrade        (creation des tables)
#   2. superset fab create-admin  (creation du user admin)
#   3. superset init              (chargement des roles et permissions)
#
# Le script est idempotent : Superset detecte automatiquement les
# migrations deja appliquees et la creation d'admin echoue silencieusement
# si l'utilisateur existe deja.
#
# Prerequis :
#   - Le service `superset` du compose est lance (`make up`)
#   - Variables AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD definies
#     dans .env (reutilisees pour Superset par simplicite)
#
# Usage :
#   ./scripts/init_superset.sh
# =====================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

if [[ -f "${PROJECT_ROOT}/.env" ]]; then
  # shellcheck disable=SC1091
  set -a
  source "${PROJECT_ROOT}/.env"
  set +a
fi

ADMIN_USER="${SUPERSET_ADMIN_USER:-admin}"
ADMIN_PASSWORD="${SUPERSET_ADMIN_PASSWORD:-admin}"
ADMIN_EMAIL="${SUPERSET_ADMIN_EMAIL:-admin@example.com}"

COMPOSE="docker compose"

# --- Attendre que le conteneur Superset soit lance -------------------
echo ">>> Verification du conteneur superset ..."
if ! ${COMPOSE} ps --status running --services 2>/dev/null | grep -q '^superset$'; then
  echo "ERREUR : le service 'superset' n'est pas en cours d'execution." >&2
  echo "        Lancer 'make up' avant d'executer ce script." >&2
  exit 1
fi

# --- 1. Migration de la base ----------------------------------------
echo ">>> superset db upgrade ..."
${COMPOSE} exec -T superset superset db upgrade >/dev/null

# --- 2. Creation de l'utilisateur admin ------------------------------
echo ">>> superset fab create-admin ..."
${COMPOSE} exec -T superset superset fab create-admin \
  --username "${ADMIN_USER}" \
  --firstname Admin \
  --lastname User \
  --email "${ADMIN_EMAIL}" \
  --password "${ADMIN_PASSWORD}" >/dev/null || true

# --- 3. Initialisation des roles et permissions ----------------------
echo ">>> superset init ..."
${COMPOSE} exec -T superset superset init >/dev/null

echo ">>> Initialisation Superset terminee."
echo "    UI : http://localhost:8088   (login : ${ADMIN_USER} / ${ADMIN_PASSWORD})"
