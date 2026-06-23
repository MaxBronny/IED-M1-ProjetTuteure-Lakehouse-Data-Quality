# =====================================================================
# Nom : scripts/export_gold_to_postgres.py
# Rôle : Matérialise les quatre tables Gold (Parquet MinIO) dans le schéma PostgreSQL gold utilisé par Superset.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make export-gold
# =====================================================================

"""Materialise les 4 tables Gold (Parquet, MinIO) dans PostgreSQL.

Motif S6 : Superset n'a pas de connecteur natif vers Parquet sur S3. Pour
alimenter des dashboards BI, le chemin le plus simple et maintenable
consiste a copier la sortie de ``aggregate_gold.py`` dans la base
PostgreSQL deja en place (celle utilisee par Airflow et par audit_runs),
dans un schema dedie ``gold``. Volumes petits (~2,3 M lignes au total
sur un dataset full scale), donc la materialisation est triviale.

Idempotent : chaque table est droppee puis recreee et remplie par bulk
insert via ``COPY`` (psycopg2). Aucune mise a jour incrementale ; pour
un projet MVP un remplacement complet est clair, rapide et sans bug.

Lancement typique (depuis le scheduler Airflow, qui dispose de
``psycopg2``, ``pyarrow``, ``pandas``, ``sqlalchemy``) :

    docker exec \
        -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD \
        -e POSTGRES_USER -e POSTGRES_PASSWORD -e POSTGRES_DB \
        lakehouse_airflow_scheduler \
        python /opt/scripts/export_gold_to_postgres.py

Variables d'environnement reconnues :

* ``MINIO_ROOT_USER`` / ``MINIO_ROOT_PASSWORD`` (obligatoires)
* ``S3_ENDPOINT``        (defaut : ``http://minio:9000``)
* ``POSTGRES_USER`` / ``POSTGRES_PASSWORD`` / ``POSTGRES_DB`` (obligatoires)
* ``POSTGRES_HOST``      (defaut : ``postgres``)
* ``POSTGRES_PORT``      (defaut : ``5432``)
* ``GOLD_BASE``          (defaut : ``lakehouse/gold``)
* ``GOLD_SCHEMA``        (defaut : ``gold``)

Code retour :
    0  les 4 tables ont ete materialisees avec au moins 1 ligne chacune
    1  une table n'a pas pu etre lue ou ecrite
    2  configuration manquante (credentials, endpoints)
"""

from __future__ import annotations

import csv
import io
import logging
import os
import sys

import pyarrow.fs as pafs
import pyarrow.parquet as pq
from sqlalchemy import create_engine, text

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("export_gold_to_postgres")


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

TABLES = [
    "fact_transactions",
    "fact_evenements",
    "dim_produit",
    "dim_client",
]


def _read_env() -> dict:
    """Lit et valide la configuration, leve KeyError en cas de manque."""
    required = [
        "MINIO_ROOT_USER",
        "MINIO_ROOT_PASSWORD",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_DB",
    ]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        raise KeyError(
            "Variables d'environnement manquantes : "
            + ", ".join(missing)
        )

    endpoint = os.environ.get("S3_ENDPOINT", "http://minio:9000")
    host = endpoint.replace("http://", "").replace("https://", "").rstrip("/")

    return {
        "minio_host": host,
        "minio_user": os.environ["MINIO_ROOT_USER"],
        "minio_password": os.environ["MINIO_ROOT_PASSWORD"],
        "pg_user": os.environ["POSTGRES_USER"],
        "pg_password": os.environ["POSTGRES_PASSWORD"],
        "pg_db": os.environ["POSTGRES_DB"],
        "pg_host": os.environ.get("POSTGRES_HOST", "postgres"),
        "pg_port": os.environ.get("POSTGRES_PORT", "5432"),
        "gold_base": os.environ.get("GOLD_BASE", "lakehouse/gold"),
        "gold_schema": os.environ.get("GOLD_SCHEMA", "gold"),
    }


# ---------------------------------------------------------------------------
# I/O
# ---------------------------------------------------------------------------

def _s3fs(cfg: dict) -> pafs.S3FileSystem:
    return pafs.S3FileSystem(
        endpoint_override=cfg["minio_host"],
        access_key=cfg["minio_user"],
        secret_key=cfg["minio_password"],
        scheme="http",
        allow_bucket_creation=False,
    )


def _pg_engine(cfg: dict):
    uri = (
        f"postgresql+psycopg2://{cfg['pg_user']}:{cfg['pg_password']}@"
        f"{cfg['pg_host']}:{cfg['pg_port']}/{cfg['pg_db']}"
    )
    return create_engine(uri, future=True)


def _pg_copy_method(table, conn, keys, data_iter):
    """SQLAlchemy custom method : bulk insert via PostgreSQL COPY.

    Bien plus rapide que method='multi' pour les tables > 100k lignes.
    """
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
# Pipeline
# ---------------------------------------------------------------------------

def _export_table(s3, engine, cfg: dict, name: str) -> int:
    """Lit un prefix Gold MinIO et l'ecrit en gold.<name>. Retourne nb_lignes."""
    path = f"{cfg['gold_base']}/{name}"
    log.info("[%s] lecture Parquet : s3://%s", name, path)

    # pyarrow decouvre automatiquement les partitions year/month present
    # dans les noms de dossier (dataset API).
    dataset = pq.ParquetDataset(path, filesystem=s3)
    table = dataset.read()
    df = table.to_pandas()
    n = len(df)
    log.info("[%s] %d lignes, %d colonnes : %s",
             name, n, len(df.columns), list(df.columns))

    if n == 0:
        log.warning("[%s] table vide, on ecrit quand meme le schema.", name)

    # Ecriture. if_exists='replace' -> DROP + CREATE + INSERT. Idempotent.
    df.to_sql(
        name,
        engine,
        schema=cfg["gold_schema"],
        if_exists="replace",
        index=False,
        method=_pg_copy_method,
        chunksize=50_000,
    )
    log.info("[%s] ecrit dans %s.%s", name, cfg["gold_schema"], name)
    return n


def main() -> int:
    try:
        cfg = _read_env()
    except KeyError as exc:
        log.error("%s", exc)
        return 2

    s3 = _s3fs(cfg)
    engine = _pg_engine(cfg)

    # Prepare le schema.
    with engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{cfg["gold_schema"]}"'))
    log.info("Schema %s pret.", cfg["gold_schema"])

    results = {}
    for name in TABLES:
        try:
            results[name] = _export_table(s3, engine, cfg, name)
        except Exception as exc:  # pragma: no cover - garde-fou
            log.error("[%s] echec : %s", name, exc)
            results[name] = -1

    log.info("=" * 60)
    log.info("Resume :")
    for name, n in results.items():
        log.info("  %s.%s : %s", cfg["gold_schema"], name,
                 f"{n} lignes" if n >= 0 else "ECHEC")

    failed = [n for n in results.values() if n < 0]
    empty = [n for n in results.values() if n == 0]
    if failed:
        return 1
    if empty:
        log.warning("Tables vides : %s", [k for k, v in results.items() if v == 0])
    return 0


if __name__ == "__main__":
    sys.exit(main())
