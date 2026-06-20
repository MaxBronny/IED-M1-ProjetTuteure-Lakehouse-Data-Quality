# =====================================================================
# Nom : scripts/kpi_metier_fallback.py
# Rôle : Plan B matplotlib : régénère les quatre KPI métier en PNG si Superset est indisponible.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make kpi-metier-fallback
# =====================================================================

"""Plan B pour le dashboard KPI metier (S6, point de vigilance).

Genere les quatre KPI metier en matplotlib a partir de la table
``gold.fact_transactions`` materialisee dans PostgreSQL. Ce script
sert de **fallback** au cas ou Superset ne serait pas disponible
(bug, image cassee, indisponibilite de la stack BI), conformement au
point de vigilance S6 du plan operationnel :

    "Superset peut etre penible a configurer : prevoir une marge et
    avoir un plan B (graphiques generes en Python si Superset bloque)."

Les quatre KPI metier produits sont strictement identiques a ceux du
dashboard Superset "KPI metier" :

  * Chiffre d'affaires total        (big number)
  * Nombre de transactions          (big number)
  * Repartition du CA par categorie (top 10, bar chart)
  * Evolution du CA dans le temps   (line chart par mois)

Sortie : une image PNG combinee dans ``reports/kpi_metier_fallback.png``
(chemin configurable via ``--output``).

Conception deliberement minimaliste :
  - aucune dependance reseau (pas d'API Superset), seulement PostgreSQL
  - stack-independant : si Superset est KO, le reste de la stack
    (Postgres, MinIO, scheduler) suffit pour regenerer ces graphiques
  - pas de donnees inventees : les requetes SQL sont exactement celles
    que Superset execute (extraites de /api/v1/chart/<id>/data/)

Lancement typique (depuis le scheduler Airflow qui dispose deja de
psycopg2, pandas ; installe matplotlib a la volee si absent) :

    docker exec \
        -e POSTGRES_USER -e POSTGRES_PASSWORD -e POSTGRES_DB \
        -e POSTGRES_HOST=postgres \
        lakehouse_airflow_scheduler \
        python /opt/scripts/kpi_metier_fallback.py

Code retour :
    0  fichier PNG produit avec des donnees non vides
    1  table gold.fact_transactions vide ou inaccessible
    2  configuration manquante
"""

from __future__ import annotations

import argparse
import logging
import os
import subprocess
import sys
from pathlib import Path


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("kpi_metier_fallback")


def _ensure_matplotlib() -> None:
    """Install matplotlib dans le venv courant si absent. Idempotent."""
    try:
        import matplotlib  # noqa: F401
        return
    except ImportError:
        log.info("matplotlib absent, installation a la volee ...")
    r = subprocess.run(
        [sys.executable, "-m", "pip", "install", "--quiet", "matplotlib"],
        capture_output=True, text=True,
    )
    if r.returncode != 0:
        raise RuntimeError(
            f"Impossible d'installer matplotlib (pip exit {r.returncode}) : "
            f"{r.stderr[-300:]}"
        )


def _pg_conn_str() -> str:
    required = ["POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        raise KeyError(
            "Variables d'environnement manquantes : " + ", ".join(missing)
        )
    return (
        f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:"
        f"{os.environ['POSTGRES_PASSWORD']}@"
        f"{os.environ.get('POSTGRES_HOST', 'postgres')}:"
        f"{os.environ.get('POSTGRES_PORT', '5432')}/"
        f"{os.environ['POSTGRES_DB']}"
    )


# ---------------------------------------------------------------------------
# Requetes SQL (identiques a celles executees par Superset pour le dashboard
# KPI metier, vues dans /api/v1/chart/<id>/data/)
# ---------------------------------------------------------------------------

SQL_CA_TOTAL = 'SELECT SUM(revenue) AS ca FROM gold.fact_transactions'
SQL_NB_TRANSACTIONS = 'SELECT SUM(nb_orders) AS nb FROM gold.fact_transactions'
SQL_CA_PAR_CATEGORIE = (
    'SELECT category AS category, SUM(revenue) AS ca '
    'FROM gold.fact_transactions GROUP BY category '
    'ORDER BY ca DESC LIMIT 10'
)
SQL_EVOLUTION = (
    "SELECT DATE_TRUNC('month', date) AS month, SUM(revenue) AS ca "
    "FROM gold.fact_transactions "
    "GROUP BY DATE_TRUNC('month', date) "
    "ORDER BY month"
)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Fallback Python pour le dashboard KPI metier.",
    )
    parser.add_argument(
        "--output", default="/opt/reports/kpi_metier_fallback.png",
        help="Chemin du PNG en sortie (defaut : /opt/reports/kpi_metier_fallback.png)",
    )
    args = parser.parse_args()

    try:
        _ensure_matplotlib()
    except Exception as exc:
        log.error("%s", exc)
        return 2

    try:
        conn_str = _pg_conn_str()
    except KeyError as exc:
        log.error("%s", exc)
        return 2

    import matplotlib
    matplotlib.use("Agg")  # backend non-interactif (headless)
    import matplotlib.pyplot as plt
    import pandas as pd
    from sqlalchemy import create_engine

    engine = create_engine(conn_str)

    with engine.connect() as conn:
        ca_total_df = pd.read_sql(SQL_CA_TOTAL, conn)
        nb_tx_df = pd.read_sql(SQL_NB_TRANSACTIONS, conn)
        cat_df = pd.read_sql(SQL_CA_PAR_CATEGORIE, conn)
        evo_df = pd.read_sql(SQL_EVOLUTION, conn)

    ca_total = float(ca_total_df["ca"].iloc[0] or 0)
    nb_tx = int(nb_tx_df["nb"].iloc[0] or 0)

    if ca_total <= 0 or nb_tx <= 0:
        log.error("gold.fact_transactions vide ou incoherente (CA=%.2f nb=%d). "
                  "Relancer `make export-gold`.", ca_total, nb_tx)
        return 1

    log.info("CA total           : %.2f EUR", ca_total)
    log.info("Nombre de transactions : %d", nb_tx)
    log.info("Categories top 10      : %d lignes", len(cat_df))
    log.info("Evolution              : %d points temporels", len(evo_df))

    # --- Figure 2x2 ---------------------------------------------------------
    fig, axes = plt.subplots(2, 2, figsize=(14, 9))
    fig.suptitle("KPI metier - fallback Python (plan B Superset)",
                 fontsize=14, fontweight="bold")

    # 1. CA total (big number)
    ax = axes[0, 0]
    ax.text(0.5, 0.55, f"{ca_total:,.0f} EUR".replace(",", " "),
            ha="center", va="center", fontsize=32, fontweight="bold",
            transform=ax.transAxes)
    ax.text(0.5, 0.2, "Chiffre d'affaires total",
            ha="center", va="center", fontsize=12,
            transform=ax.transAxes)
    ax.set_axis_off()

    # 2. Nombre de transactions (big number)
    ax = axes[0, 1]
    ax.text(0.5, 0.55, f"{nb_tx:,}".replace(",", " "),
            ha="center", va="center", fontsize=32, fontweight="bold",
            transform=ax.transAxes)
    ax.text(0.5, 0.2, "Nombre de transactions",
            ha="center", va="center", fontsize=12,
            transform=ax.transAxes)
    ax.set_axis_off()

    # 3. CA par categorie (bar chart horizontal)
    ax = axes[1, 0]
    cats = cat_df["category"].astype(str).tolist()
    vals = cat_df["ca"].astype(float).tolist()
    ax.barh(cats[::-1], vals[::-1])
    ax.set_title("Top 10 categories par CA")
    ax.set_xlabel("CA (EUR)")
    ax.tick_params(axis="y", labelsize=8)
    ax.ticklabel_format(style="plain", axis="x")

    # 4. Evolution du CA
    ax = axes[1, 1]
    ax.plot(pd.to_datetime(evo_df["month"]), evo_df["ca"].astype(float),
            marker="o", linewidth=1.5)
    ax.set_title("Evolution du CA par mois")
    ax.set_ylabel("CA (EUR)")
    ax.set_xlabel("Date")
    ax.grid(True, alpha=0.3)
    ax.ticklabel_format(style="plain", axis="y")
    fig.autofmt_xdate()

    plt.tight_layout(rect=(0, 0, 1, 0.95))

    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(str(out), dpi=110, bbox_inches="tight")
    log.info("=" * 60)
    log.info("Fallback genere : %s", out)
    log.info("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
