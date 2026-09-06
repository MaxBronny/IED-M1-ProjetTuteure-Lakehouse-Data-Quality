# =====================================================================
# Nom : spark/jobs/ingest_bronze.py
# Rôle : Job PySpark d'ingestion Bronze : charge les trois sources vers s3a://lakehouse/bronze/ en conservant le format d'origine.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make ingest (spark-submit dans le conteneur spark-master) ; aussi déclenché par le DAG Airflow.
# =====================================================================

"""Job Spark d'ingestion : copie les trois sources dans la couche Bronze.

Le job lit les fichiers produits par scripts/generate_data.py (dossier monte
dans le conteneur Spark) et les ecrit tels quels dans MinIO, via le
connecteur S3A, dans le bucket lakehouse :

* Source A (CSV journaliers)  -> bronze/source_a/year=YYYY/month=MM/day=DD/
  (date prise dans order_purchase_timestamp)
* Source B (JSON Lines)       -> bronze/source_b/year=YYYY/month=MM/day=DD/
  (date prise dans timestamp)
* Source C (Parquet mensuels) -> bronze/source_c/year=YYYY/month=MM/
  (date prise dans valid_from)

Le format d'origine est conserve (CSV, JSON, Parquet) : c'est Silver qui
convertira tout en Parquet. Le job peut etre relance sans creer de doublon :
en mode overwrite avec partitionOverwriteMode=dynamic, Spark ne reecrit que
les sous-dossiers (partitions) presents dans les donnees lues, les autres
restent en place.

Lancement depuis le conteneur Spark master :

    docker compose exec \\
        -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD \\
        spark-master /opt/spark/bin/spark-submit \\
        --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \\
        /opt/spark-jobs/ingest_bronze.py

--packages est obligatoire : l'image apache/spark:3.5.3 n'embarque pas le
connecteur S3A (les JARs sont telecharges au premier lancement puis gardes
en cache). Le declarer seulement dans la SparkSession ne suffit pas : la JVM
est deja demarree a ce moment-la.

Variables d'environnement : S3_ENDPOINT (defaut http://minio:9000),
MINIO_ROOT_USER / MINIO_ROOT_PASSWORD (obligatoires, ou AWS_ACCESS_KEY_ID /
AWS_SECRET_ACCESS_KEY), BRONZE_BASE (defaut s3a://lakehouse/bronze),
INPUT_BASE (defaut /opt/data/generated).
"""


from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("ingest_bronze")


# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

# Versions des JARs S3A : Hadoop 3.3.4 est la version qui va avec Spark 3.5.x.
HADOOP_AWS_VERSION = "3.3.4"
AWS_SDK_VERSION = "1.12.262"

SPARK_PACKAGES = ",".join(
    [
        f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION}",
        f"com.amazonaws:aws-java-sdk-bundle:{AWS_SDK_VERSION}",
    ]
)


# ---------------------------------------------------------------------------
# Configuration depuis l'environnement
# ---------------------------------------------------------------------------

def _read_env() -> dict:
    """Lit la configuration dans les variables d'environnement (rien en dur).
    S'arrete avec un message clair si les identifiants MinIO manquent.
    """
    access_key = os.environ.get("MINIO_ROOT_USER") or os.environ.get(
        "AWS_ACCESS_KEY_ID"
    )
    secret_key = os.environ.get("MINIO_ROOT_PASSWORD") or os.environ.get(
        "AWS_SECRET_ACCESS_KEY"
    )
    if not access_key or not secret_key:
        raise KeyError(
            "Credentials MinIO manquants : definir MINIO_ROOT_USER et "
            "MINIO_ROOT_PASSWORD (ou AWS_ACCESS_KEY_ID / "
            "AWS_SECRET_ACCESS_KEY) dans l'environnement du conteneur."
        )

    return {
        "endpoint": os.environ.get("S3_ENDPOINT", "http://minio:9000"),
        "access_key": access_key,
        "secret_key": secret_key,
        "bronze_base": os.environ.get("BRONZE_BASE", "s3a://lakehouse/bronze"),
        "input_base": Path(os.environ.get("INPUT_BASE", "/opt/data/generated")),
    }


# ---------------------------------------------------------------------------
# SparkSession
# ---------------------------------------------------------------------------

def build_spark(cfg: dict) -> SparkSession:
    """Construit une SparkSession configuree pour parler a MinIO via S3A."""
    log.info("Initialisation SparkSession (packages : %s)", SPARK_PACKAGES)
    return (
        SparkSession.builder.appName("bronze_ingest")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.hadoop.fs.s3a.endpoint", cfg["endpoint"])
        .config("spark.hadoop.fs.s3a.access.key", cfg["access_key"])
        .config("spark.hadoop.fs.s3a.secret.key", cfg["secret_key"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Helpers communs
# ---------------------------------------------------------------------------

def _has_files(directory: Path, pattern: str) -> bool:
    """Renvoie True ssi au moins un fichier matche le pattern donne."""
    if not directory.exists():
        return False
    return any(directory.glob(pattern))


def _write_partitioned(
    df: DataFrame,
    output_path: str,
    fmt: str,
    partition_cols: list[str],
) -> None:
    """Ecrit df au format fmt, decoupe en partitions. Seules les partitions
    presentes dans df sont reecrites, les anciennes restent : on peut relancer
    le job sans doublon ni perte.
    """
    writer = df.write.mode("overwrite").partitionBy(*partition_cols).format(fmt)

    # Pour CSV, on conserve l'en-tete pour rester fidele au format d'origine.
    if fmt == "csv":
        writer = writer.option("header", "true")

    writer.save(output_path)


# ---------------------------------------------------------------------------
# Source A : CSV journaliers
# ---------------------------------------------------------------------------

def ingest_source_a(spark: SparkSession, cfg: dict) -> bool:
    """Ingere la source A (transactions CSV) en Bronze, partitionnee par jour."""
    src_dir = cfg["input_base"] / "source_a"
    pattern = "transactions_*.csv"

    if not _has_files(src_dir, pattern):
        log.warning("[source_a] Aucun fichier %s sous %s, source ignoree.",
                    pattern, src_dir)
        return False

    log.info("[source_a] Lecture de %s/%s", src_dir, pattern)
    df = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(str(src_dir / pattern))
    )

    df_part = (
        df.withColumn("year", F.year("order_purchase_timestamp"))
        .withColumn("month", F.month("order_purchase_timestamp"))
        .withColumn("day", F.dayofmonth("order_purchase_timestamp"))
    )

    out = f"{cfg['bronze_base']}/source_a"
    log.info("[source_a] Ecriture vers %s (partitionBy year/month/day)", out)
    _write_partitioned(df_part, out, fmt="csv",
                       partition_cols=["year", "month", "day"])
    log.info("[source_a] OK")
    return True


# ---------------------------------------------------------------------------
# Source B : JSON Lines journaliers
# ---------------------------------------------------------------------------

def ingest_source_b(spark: SparkSession, cfg: dict) -> bool:
    """Ingere la source B (evenements JSONL) en Bronze, partitionnee par jour."""
    src_dir = cfg["input_base"] / "source_b"
    pattern = "events_*.jsonl"

    if not _has_files(src_dir, pattern):
        log.warning("[source_b] Aucun fichier %s sous %s, source ignoree.",
                    pattern, src_dir)
        return False

    log.info("[source_b] Lecture de %s/%s", src_dir, pattern)
    # Spark deduit lui-meme les colonnes d'un JSONL (un objet JSON par ligne).
    df = spark.read.json(str(src_dir / pattern))

    df_part = (
        df.withColumn("_ts", F.to_timestamp("timestamp"))
        .withColumn("year", F.year("_ts"))
        .withColumn("month", F.month("_ts"))
        .withColumn("day", F.dayofmonth("_ts"))
        .drop("_ts")
    )

    out = f"{cfg['bronze_base']}/source_b"
    log.info("[source_b] Ecriture vers %s (partitionBy year/month/day)", out)
    _write_partitioned(df_part, out, fmt="json",
                       partition_cols=["year", "month", "day"])
    log.info("[source_b] OK")
    return True


# ---------------------------------------------------------------------------
# Source C : Parquet mensuels
# ---------------------------------------------------------------------------

def ingest_source_c(spark: SparkSession, cfg: dict) -> bool:
    """Ingere la source C (catalogue produits Parquet) en Bronze, par mois."""
    src_dir = cfg["input_base"] / "source_c"
    pattern = "products_*.parquet"

    if not _has_files(src_dir, pattern):
        log.warning("[source_c] Aucun fichier %s sous %s, source ignoree.",
                    pattern, src_dir)
        return False

    log.info("[source_c] Lecture de %s/%s", src_dir, pattern)
    df = spark.read.parquet(str(src_dir / pattern))

    df_part = (
        df.withColumn("year", F.year("valid_from"))
        .withColumn("month", F.month("valid_from"))
    )

    out = f"{cfg['bronze_base']}/source_c"
    log.info("[source_c] Ecriture vers %s (partitionBy year/month)", out)
    _write_partitioned(df_part, out, fmt="parquet",
                       partition_cols=["year", "month"])
    log.info("[source_c] OK")
    return True


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

def main() -> int:
    cfg = _read_env()
    log.info("Bronze base : %s", cfg["bronze_base"])
    log.info("Input base  : %s", cfg["input_base"])

    spark = build_spark(cfg)
    spark.sparkContext.setLogLevel("WARN")

    results: dict[str, bool] = {}
    try:
        results["source_a"] = ingest_source_a(spark, cfg)
        results["source_b"] = ingest_source_b(spark, cfg)
        results["source_c"] = ingest_source_c(spark, cfg)
    finally:
        spark.stop()

    ok = sum(1 for v in results.values() if v)
    skipped = [k for k, v in results.items() if not v]
    log.info("Resume : %d/3 sources ingerees. Ignorees : %s",
             ok, skipped or "aucune")

    # Code retour : 0 si au moins une source ingeree, 2 si toutes ignorees.
    return 0 if ok > 0 else 2


if __name__ == "__main__":
    sys.exit(main())
