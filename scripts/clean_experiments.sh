#!/usr/bin/env bash
# =====================================================================
# Nom : scripts/clean_experiments.sh
# Rôle : Nettoyage d'hygiène de campagne expérimentale (MinIO bronze/silver/gold, rapports et logs), dry-run par défaut.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make clean-experiments (réel : make clean-experiments ARGS="--yes")
# =====================================================================

# Nettoie l'etat experimental avant une nouvelle campagne.
#
# Supprime : les couches MinIO bronze/silver/gold, les logs de campagne
# (experiments/logs/) et, avec --reports, les rapports locaux exp__*.
# Preserve : quality_reports/ dans MinIO, data/*, experiments/results.csv,
# runs.csv et analysis/, les rapports e2e_* et les manifests JSONL.
#
# Usage :
#   scripts/clean_experiments.sh           # dry-run : montre ce qui serait supprime
#   scripts/clean_experiments.sh --yes     # execution reelle
#   scripts/clean_experiments.sh --reports # rapports exp__* aussi
# (make clean-experiments est un wrapper dry-run ; passer ARGS="--yes").
#
# MinIO doit tourner (mc via docker exec lakehouse_minio) ; sinon cette
# partie est sautee avec un avertissement.

set -euo pipefail

DRY_RUN=true
INCLUDE_REPORTS=false
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --yes|-y)
      DRY_RUN=false
      shift
      ;;
    --reports)
      INCLUDE_REPORTS=true
      shift
      ;;
    -h|--help)
      grep '^#' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      echo "Argument inconnu : $1"
      exit 2
      ;;
  esac
done

if $DRY_RUN; then
  echo "Mode dry-run actif. Ajouter --yes pour declencher reellement."
  echo
fi

# ---------------------------------------------------------------------------
# 1. Couches MinIO experimentales
# ---------------------------------------------------------------------------

echo "[1/3] Couches MinIO bronze/silver/gold (residus de campagnes anterieures)"
if ! docker ps --format '{{.Names}}' | grep -q '^lakehouse_minio$'; then
  echo "  conteneur lakehouse_minio non actif, etape sautee."
else
  # L'alias "local" du client mc embarque n'a pas d'identifiants sur un
  # conteneur neuf : on le (re)declare avec ceux du conteneur.
  docker exec lakehouse_minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null' 2>/dev/null || true
  for prefix in bronze silver gold; do
    if $DRY_RUN; then
      du_line=$(docker exec lakehouse_minio mc du "local/lakehouse/$prefix" 2>/dev/null || echo "0B  0 objects  $prefix")
      echo "  [dry-run] mc rm --recursive --force local/lakehouse/$prefix/  ($du_line)"
    else
      echo "  mc rm --recursive --force local/lakehouse/$prefix/"
      docker exec lakehouse_minio mc rm --recursive --force "local/lakehouse/$prefix/" 2>&1 | tail -3 || true
    fi
  done
  if $DRY_RUN; then
    echo "  [preserve] local/lakehouse/quality_reports/  (rapports archives)"
  else
    echo "  preserve : local/lakehouse/quality_reports/"
  fi
fi
echo

# ---------------------------------------------------------------------------
# 2. Logs de campagne
# ---------------------------------------------------------------------------

echo "[2/3] experiments/logs/ (logs des campagnes orchestrees)"
LOGS_DIR="$PROJECT_ROOT/experiments/logs"
if [[ -d "$LOGS_DIR" ]]; then
  count=$(find "$LOGS_DIR" -maxdepth 1 -type f -name 'campaign_*.log' 2>/dev/null | wc -l | tr -d ' ')
  if [[ "$count" == "0" ]]; then
    echo "  aucun log a nettoyer."
  else
    if $DRY_RUN; then
      echo "  [dry-run] suppression de $count fichiers campaign_*.log"
    else
      find "$LOGS_DIR" -maxdepth 1 -type f -name 'campaign_*.log' -delete
      echo "  $count fichiers campaign_*.log supprimes."
    fi
  fi
else
  echo "  $LOGS_DIR n'existe pas, etape sautee."
fi
echo

# ---------------------------------------------------------------------------
# 3. Rapports exp__* (optionnel, --reports)
# ---------------------------------------------------------------------------

echo "[3/3] reports/{bronze,silver}_report_exp__* + silver_counts_exp__* + gold_counts_exp__*"
REPORTS_DIR="$PROJECT_ROOT/reports"
if [[ -d "$REPORTS_DIR" ]]; then
  if ! $INCLUDE_REPORTS; then
    echo "  saute par defaut. Passer --reports pour nettoyer aussi."
  else
    # Tres explicite : on ne touche jamais aux fichiers e2e_* ni aux fichiers test_qg_*
    patterns=(
      "bronze_report_exp__*.json"
      "bronze_report_exp__*.html"
      "silver_report_exp__*.json"
      "silver_report_exp__*.html"
      "silver_counts_exp__*.json"
      "gold_counts_exp__*.json"
    )
    total=0
    for pat in "${patterns[@]}"; do
      count=$(find "$REPORTS_DIR" -maxdepth 1 -type f -name "$pat" 2>/dev/null | wc -l | tr -d ' ')
      total=$((total + count))
    done
    if [[ "$total" == "0" ]]; then
      echo "  aucun rapport exp__* a nettoyer."
    else
      if $DRY_RUN; then
        echo "  [dry-run] suppression de $total fichiers exp__* (e2e_* et test_* preserves)"
      else
        for pat in "${patterns[@]}"; do
          find "$REPORTS_DIR" -maxdepth 1 -type f -name "$pat" -delete 2>/dev/null || true
        done
        echo "  $total fichiers supprimes."
      fi
    fi
  fi
else
  echo "  $REPORTS_DIR n'existe pas, etape sautee."
fi
echo

# ---------------------------------------------------------------------------
# Synthese
# ---------------------------------------------------------------------------

echo "Termine."
if $DRY_RUN; then
  echo "Aucune modification effectuee. Pour appliquer : --yes"
fi

# Note : ne touche pas a :
#  - data/generated/, data/initial/, data/corrupted_exp/
#  - experiments/results.csv, experiments/runs.csv, experiments/analysis/*
#  - audit_runs en PostgreSQL (collect_results.py filtre sur le dernier run par couple)
