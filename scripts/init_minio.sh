#!/usr/bin/env bash
# =====================================================================
# Nom : scripts/init_minio.sh
# Rôle : Initialise le stockage objet MinIO : crée le bucket lakehouse et les préfixes bronze/silver/gold/quality_reports.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make init (ou ./scripts/init_minio.sh)
# =====================================================================

# =====================================================================
# init_minio.sh - Initialisation du stockage MinIO du projet Lakehouse
#
# Cree le bucket unique `lakehouse` et les quatre prefixes attendus
# par le cahier des charges :
#
#   s3://lakehouse/
#   |- bronze/
#   |- silver/
#   |- gold/
#   |- quality_reports/
#
# Le script est idempotent : il peut etre relance sans effet de bord.
# Il utilise le client `mc` (image minio/mc) via `docker run`, ce qui
# evite d'imposer une installation locale de mc.
#
# Prerequis :
#   - Docker disponible
#   - Le service `minio` du compose est lance (`make up`)
#   - Un fichier `.env` (ou variables d'environnement) fournit
#     MINIO_ROOT_USER et MINIO_ROOT_PASSWORD
#
# Usage :
#   ./scripts/init_minio.sh
# =====================================================================

set -euo pipefail

# --- Repertoire racine du projet -------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

# --- Chargement des variables d'environnement ------------------------
if [[ -f "${PROJECT_ROOT}/.env" ]]; then
  # shellcheck disable=SC1091
  set -a
  source "${PROJECT_ROOT}/.env"
  set +a
fi

MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://localhost:9000}"
MINIO_USER="${MINIO_ROOT_USER:-}"
MINIO_PASSWORD="${MINIO_ROOT_PASSWORD:-}"
BUCKET="${MINIO_BUCKET:-lakehouse}"
PREFIXES=(bronze silver gold quality_reports)

if [[ -z "${MINIO_USER}" || -z "${MINIO_PASSWORD}" ]]; then
  echo "ERREUR : MINIO_ROOT_USER et MINIO_ROOT_PASSWORD doivent etre definis." >&2
  echo "        Copier .env.example en .env puis ajuster." >&2
  exit 1
fi

# --- Attente de la disponibilite de MinIO ----------------------------
echo ">>> Attente de MinIO sur ${MINIO_ENDPOINT} ..."
HEALTH_URL="${MINIO_ENDPOINT}/minio/health/live"
ATTEMPTS=0
MAX_ATTEMPTS=30   # 30 x 2s = 60s max
until curl -fsS "${HEALTH_URL}" >/dev/null 2>&1; do
  ATTEMPTS=$((ATTEMPTS + 1))
  if [[ ${ATTEMPTS} -ge ${MAX_ATTEMPTS} ]]; then
    echo "ERREUR : MinIO n'a pas repondu apres ${MAX_ATTEMPTS} tentatives." >&2
    echo "        Verifier que 'make up' a bien lance le service minio." >&2
    exit 1
  fi
  sleep 2
done
echo ">>> MinIO est disponible."

# --- Helper : execution de mc dans un container jetable --------------
# `--network host` permet d'atteindre localhost:9000 expose par le compose
# sans avoir a connaitre le nom genere du reseau Docker du projet.
mc_run() {
  docker run --rm --network host \
    --entrypoint /bin/sh \
    minio/mc:latest \
    -c "mc alias set local '${MINIO_ENDPOINT}' '${MINIO_USER}' '${MINIO_PASSWORD}' >/dev/null && $*"
}

# --- Creation du bucket (idempotent) ---------------------------------
echo ">>> Creation du bucket '${BUCKET}' (si absent)."
mc_run "mc mb --ignore-existing local/${BUCKET}"

# --- Creation des prefixes via objets .keep vides --------------------
# S3 / MinIO ne stocke pas de "dossiers" : un prefixe n'existe que s'il
# y a au moins un objet derriere. On uploade un .keep vide par prefixe.
echo ">>> Creation des prefixes ${PREFIXES[*]}."
TMP_KEEP="$(mktemp)"
trap 'rm -f "${TMP_KEEP}"' EXIT
: > "${TMP_KEEP}"

for prefix in "${PREFIXES[@]}"; do
  docker run --rm --network host \
    -v "${TMP_KEEP}:/tmp/.keep:ro" \
    --entrypoint /bin/sh \
    minio/mc:latest \
    -c "mc alias set local '${MINIO_ENDPOINT}' '${MINIO_USER}' '${MINIO_PASSWORD}' >/dev/null && \
        mc cp --quiet /tmp/.keep local/${BUCKET}/${prefix}/.keep >/dev/null"
  echo "    [OK] ${BUCKET}/${prefix}/"
done

# --- Verification ----------------------------------------------------
echo ">>> Contenu du bucket '${BUCKET}' :"
mc_run "mc ls --recursive local/${BUCKET}"

echo ">>> Initialisation MinIO terminee."
