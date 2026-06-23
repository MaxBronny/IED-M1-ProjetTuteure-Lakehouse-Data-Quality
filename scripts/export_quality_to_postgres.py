# =====================================================================
# Nom : scripts/export_quality_to_postgres.py
# Rôle : Agrège audit_runs et les rapports de qualité dans les tables PostgreSQL gold.qa_source_volumes et gold.qa_checks.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make export-qa
# =====================================================================

"""Materialise les donnees de qualite dans PostgreSQL pour le dashboard QA.

Deux sources de verite dans le projet alimentent ce script :

1. La table ``audit_runs`` (PostgreSQL) : une ligne par execution du DAG,
   contenant run_id, commit_hash, timestamps, volumes par couche, et un
   champ JSONB ``details`` qui embarque par source :
     * bronze_count, after_nulls, silver_count, dropped_nulls, dropped_dedup

2. Les rapports JSON de quality gates (``reports/bronze_report_*.json``
   et ``reports/silver_report_*.json``) produits par
   ``scripts/validate_bronze.py`` et ``scripts/validate_silver.py``.
   Contiennent par source le detail des expectations :
     * passed, critical_failed, warning_failed (et l'ancien format
       passed/failed pour les rapports Bronze d'avant S3).

Deux tables sont ecrites dans le schema ``gold`` (choix pragmatique :
reutiliser la DB connection Superset deja configuree pour la couche
Gold, pas de nouveau secret a gerer) :

  * ``gold.qa_source_volumes`` : volumes Bronze -> Silver par run x source,
    avec taux de completude et de duplicats derives.
  * ``gold.qa_checks`` : pass/fail des expectations par run x couche x source,
    avec taux d'echec derive.

Script idempotent : chaque table est droppee puis recreee et remplie.

Lancement typique (depuis le scheduler Airflow qui dispose de psycopg2,
pandas, sqlalchemy) :

    docker exec \
        -e POSTGRES_USER -e POSTGRES_PASSWORD -e POSTGRES_DB \
        lakehouse_airflow_scheduler \
        python /opt/scripts/export_quality_to_postgres.py

Code retour :
    0  les deux tables ont ete materialisees
    1  erreur d'ecriture / lecture
    2  configuration manquante
"""

from __future__ import annotations

import csv
import io
import json
import logging
import os
import re
import sys
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("export_quality_to_postgres")


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

REPORTS_DIR_DEFAULT = "/opt/reports"
GOLD_SCHEMA = "gold"


def _read_env() -> dict:
    required = ["POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        raise KeyError("Variables d'environnement manquantes : " + ", ".join(missing))
    return {
        "pg_user": os.environ["POSTGRES_USER"],
        "pg_password": os.environ["POSTGRES_PASSWORD"],
        "pg_db": os.environ["POSTGRES_DB"],
        "pg_host": os.environ.get("POSTGRES_HOST", "postgres"),
        "pg_port": os.environ.get("POSTGRES_PORT", "5432"),
        "reports_dir": os.environ.get("REPORTS_DIR", REPORTS_DIR_DEFAULT),
    }


def _pg_engine(cfg: dict):
    uri = (
        f"postgresql+psycopg2://{cfg['pg_user']}:{cfg['pg_password']}@"
        f"{cfg['pg_host']}:{cfg['pg_port']}/{cfg['pg_db']}"
    )
    return create_engine(uri, future=True)


def _pg_copy_method(table, conn, keys, data_iter):
    """Bulk insert via PostgreSQL COPY (rapide sur gros volumes)."""
    dbapi_conn = conn.connection
    with dbapi_conn.cursor() as cur:
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerows(data_iter)
        buf.seek(0)
        columns = ", ".join(f'"{k}"' for k in keys)
        schema = table.schema or "public"
        sql = f'COPY "{schema}"."{table.name}" ({columns}) FROM STDIN WITH CSV'
        cur.copy_expert(sql=sql, file=buf)


# ---------------------------------------------------------------------------
# Extraction 1 : qa_source_volumes depuis audit_runs.details
# ---------------------------------------------------------------------------

def build_qa_source_volumes(engine) -> pd.DataFrame:
    """Depli les compteurs Bronze/Silver par source depuis audit_runs.details.

    Ne retient que les runs ayant un details.silver.sources non vide. Calcule
    completeness_rate = 1 - dropped_nulls / bronze_count et
    duplicate_rate = dropped_dedup / bronze_count (0 si bronze_count = 0).
    """
    sql = text(
        """
        SELECT
            run_id,
            started_at,
            finished_at,
            status,
            src.key          AS source,
            (src.value ->> 'bronze_count')::bigint AS bronze_count,
            (src.value ->> 'silver_count')::bigint AS silver_count,
            (src.value ->> 'dropped_nulls')::bigint AS dropped_nulls,
            (src.value ->> 'dropped_dedup')::bigint AS dropped_dedup
        FROM audit_runs
        CROSS JOIN LATERAL jsonb_each(
            COALESCE(details -> 'silver' -> 'sources', '{}'::jsonb)
        ) AS src
        WHERE details -> 'silver' -> 'sources' IS NOT NULL
        """
    )
    with engine.connect() as conn:
        df = pd.read_sql(sql, conn)

    if df.empty:
        log.warning("audit_runs ne contient aucun details.silver.sources.")
        return df

    # Taux derives. Gardes : bronze_count = 0 -> rates = NaN pour eviter division par zero.
    df["completeness_rate"] = 1.0 - (df["dropped_nulls"] / df["bronze_count"].replace(0, pd.NA))
    df["duplicate_rate"] = df["dropped_dedup"] / df["bronze_count"].replace(0, pd.NA)
    # Arrondi a 6 decimales pour lisibilite
    for c in ("completeness_rate", "duplicate_rate"):
        df[c] = df[c].astype(float).round(6)
    log.info("qa_source_volumes : %d lignes extraites (%d runs x %d sources moyen)",
             len(df), df["run_id"].nunique(),
             len(df) / max(df["run_id"].nunique(), 1))
    return df


# ---------------------------------------------------------------------------
# Extraction 2 : qa_checks depuis les fichiers reports/*_report_*.json
# ---------------------------------------------------------------------------

RE_REPORT = re.compile(r"^(?P<layer>bronze|silver)_report_(?P<tag>.+)\.json$")


def _parse_source_stats(block: dict) -> dict:
    """Normalise un bloc source du rapport de QG entre ancien et nouveau format."""
    rows = int(block.get("rows", 0) or 0)
    passed = int(block.get("passed", 0) or 0)
    critical_failed = int(block.get("critical_failed", 0) or 0)
    warning_failed = int(block.get("warning_failed", 0) or 0)
    # Ancien format (bronze_report avant S3): 'failed' seul, pas de sev.
    if "failed" in block and "critical_failed" not in block and "warning_failed" not in block:
        critical_failed = int(block.get("failed", 0) or 0)
        warning_failed = 0
    total = passed + critical_failed + warning_failed
    failure_rate = (
        (critical_failed + warning_failed) / total if total > 0 else 0.0
    )
    return {
        "rows": rows,
        "passed": passed,
        "critical_failed": critical_failed,
        "warning_failed": warning_failed,
        "failure_rate": round(failure_rate, 6),
    }


def build_qa_checks(reports_dir: str) -> pd.DataFrame:
    """Parse tous les rapports JSON de QG sous reports_dir."""
    rows: list[dict] = []
    directory = Path(reports_dir)
    if not directory.is_dir():
        log.warning("Repertoire des rapports absent : %s", reports_dir)
        return pd.DataFrame(rows)

    for f in sorted(directory.glob("*_report_*.json")):
        m = RE_REPORT.match(f.name)
        if not m:
            continue
        layer = m.group("layer")
        tag = m.group("tag")  # run_id Airflow assaini ou horodatage heritage
        try:
            payload = json.loads(f.read_text())
        except Exception as exc:
            log.warning("Rapport illisible %s : %s", f, exc)
            continue
        # run_id : si la cle est presente (silver_report nouveau format), on l'utilise
        # tel quel. Sinon, on retombe sur le tag du nom de fichier.
        run_id = payload.get("run_id", tag)
        run_ts = payload.get("run_timestamp")
        sources = payload.get("sources") or {}
        for src_name, block in sources.items():
            parsed = _parse_source_stats(block)
            rows.append({
                "run_id": run_id,
                "run_ts": run_ts,
                "layer": layer,
                "source": src_name,
                **parsed,
            })
    df = pd.DataFrame(rows)
    log.info("qa_checks : %d lignes extraites depuis %d rapports",
             len(df), len({r["run_id"] for r in rows}) if rows else 0)
    return df


# ---------------------------------------------------------------------------
# Ecriture
# ---------------------------------------------------------------------------

def write_table(engine, schema: str, name: str, df: pd.DataFrame) -> int:
    """Drop + Create + Insert dans schema.name. Retourne le nombre de lignes."""
    if df.empty:
        # Cree la table vide pour que Superset puisse introspecter.
        # Utilise to_sql qui gere le DDL pour nous.
        log.warning("[%s.%s] DataFrame vide, on ecrit un squelette.", schema, name)
    df.to_sql(
        name, engine, schema=schema, if_exists="replace",
        index=False, method=_pg_copy_method, chunksize=50_000,
    )
    log.info("[%s.%s] %d lignes ecrites.", schema, name, len(df))
    return len(df)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    try:
        cfg = _read_env()
    except KeyError as exc:
        log.error("%s", exc)
        return 2

    engine = _pg_engine(cfg)

    # S'assurer que le schema gold existe (partage avec export_gold_to_postgres).
    with engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{GOLD_SCHEMA}"'))

    try:
        df_vols = build_qa_source_volumes(engine)
        n_vols = write_table(engine, GOLD_SCHEMA, "qa_source_volumes", df_vols)
    except Exception as exc:
        log.error("qa_source_volumes : echec %s", exc)
        return 1

    try:
        df_checks = build_qa_checks(cfg["reports_dir"])
        n_checks = write_table(engine, GOLD_SCHEMA, "qa_checks", df_checks)
    except Exception as exc:
        log.error("qa_checks : echec %s", exc)
        return 1

    log.info("=" * 60)
    log.info("%s.qa_source_volumes : %d lignes", GOLD_SCHEMA, n_vols)
    log.info("%s.qa_checks         : %d lignes", GOLD_SCHEMA, n_checks)
    return 0


if __name__ == "__main__":
    sys.exit(main())
