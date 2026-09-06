# =====================================================================
# Nom : spark/jobs/transform_silver.py
# Rôle : Job PySpark de transformation Silver : déduplication, nettoyage des nulls critiques et normalisation des types vers Parquet Silver.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : Déclenché par le DAG Airflow (spark-submit /opt/spark-jobs/transform_silver.py).
# =====================================================================

"""Job Spark de transformation Silver : nettoie les trois sources Bronze.

Pour chaque source, le job :
1. lit Bronze dans s3a://lakehouse/bronze/<source>/ ;
2. nettoie : conversion des types, suppression des espaces autour des
   chaines, rejet des lignes dont une colonne critique est vide,
   suppression des doublons sur la cle metier ;
3. ecrit le resultat en Parquet, decoupe par date, dans
   s3a://lakehouse/silver/<source>/.

Meme bucket lakehouse que Bronze (prefixes bronze/, silver/, gold/,
quality_reports/), pas de bucket separe. Partitions identiques a Bronze :
year/month/day pour A (order_purchase_timestamp) et B (timestamp),
year/month pour C (valid_from).

Lancement :

    docker compose exec \\
        -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD \\
        spark-master /opt/spark/bin/spark-submit \\
        --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \\
        /opt/spark-jobs/transform_silver.py [--date 2026-04-15]

Variables d'environnement : S3_ENDPOINT (defaut http://minio:9000),
MINIO_ROOT_USER / MINIO_ROOT_PASSWORD (obligatoires), BRONZE_BASE et
SILVER_BASE (defauts s3a://lakehouse/bronze et s3a://lakehouse/silver),
REPORT_DIR (optionnel : ecrit un recap JSON des volumes traites).
"""


from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType
from pyspark.sql.window import Window


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("transform_silver")


# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

HADOOP_AWS_VERSION = "3.3.4"
AWS_SDK_VERSION = "1.12.262"

SPARK_PACKAGES = ",".join(
    [
        f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION}",
        f"com.amazonaws:aws-java-sdk-bundle:{AWS_SDK_VERSION}",
    ]
)


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

def _read_env() -> dict:
    """Lit la configuration depuis l'environnement, sans valeurs en dur."""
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
        "silver_base": os.environ.get("SILVER_BASE", "s3a://lakehouse/silver"),
        "report_dir": os.environ.get("REPORT_DIR"),
    }


def build_spark(cfg: dict) -> SparkSession:
    """Construit une SparkSession configuree pour parler a MinIO via S3A."""
    log.info("Initialisation SparkSession (packages : %s)", SPARK_PACKAGES)
    return (
        SparkSession.builder.appName("silver_transform")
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
# Helpers
# ---------------------------------------------------------------------------

def _trim_or_null(col: str):
    """Retourne une expression qui trime la colonne et remplace "" par null."""
    trimmed = F.trim(F.col(col))
    return F.when(trimmed == "", None).otherwise(trimmed)


def _apply_date_filter(df: DataFrame, date: str | None, has_day: bool) -> DataFrame:
    """Ne garde qu'une journee (YYYY-MM-DD) si --date est fourni, via les
    colonnes de partition : year/month/day si has_day, sinon year/month
    (source_c).
    """
    if date is None:
        return df
    try:
        dt = datetime.strptime(date, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError(
            f"--date doit etre au format YYYY-MM-DD (recu : {date!r})"
        ) from exc

    filtered = df.where((F.col("year") == dt.year) & (F.col("month") == dt.month))
    if has_day:
        filtered = filtered.where(F.col("day") == dt.day)
    return filtered


def _write_silver(
    df: DataFrame,
    output_path: str,
    partition_cols: list[str],
) -> None:
    """Ecrit en Parquet, partitionne, overwrite dynamique (rejouable)."""
    (
        df.write.mode("overwrite")
        .partitionBy(*partition_cols)
        .format("parquet")
        .save(output_path)
    )


# ---------------------------------------------------------------------------
# Source A : Transactions (CSV -> Parquet Silver)
# ---------------------------------------------------------------------------

# Cle metier pour reperer les doublons : une ligne = une ligne de commande.
SOURCE_A_DEDUP_KEYS = ["order_id", "product_id"]

# Colonnes critiques : une ligne avec une valeur vide ici est rejetee.
SOURCE_A_CRITICAL = [
    "order_id",
    "customer_id",
    "product_id",
    "order_purchase_timestamp",
]


def transform_source_a(df: DataFrame) -> tuple[DataFrame, dict]:
    """Nettoie source_a et retourne (df_silver, stats)."""
    bronze_count = df.count()

    df = (
        df
        # Conversion explicite des types (Bronze avait laisse Spark les deviner).
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("freight_value", F.col("freight_value").cast("double"))
        .withColumn("payment_value", F.col("payment_value").cast("double"))
        .withColumn(
            "order_purchase_timestamp",
            F.to_timestamp("order_purchase_timestamp"),
        )
        # Nettoyage des chaines : espaces retires, vide -> null, casse uniforme.
        .withColumn("order_id", _trim_or_null("order_id"))
        .withColumn("customer_id", _trim_or_null("customer_id"))
        .withColumn("product_id", _trim_or_null("product_id"))
        .withColumn("customer_city", F.lower(_trim_or_null("customer_city")))
        .withColumn("customer_state", F.upper(_trim_or_null("customer_state")))
        .withColumn("payment_type", F.lower(_trim_or_null("payment_type")))
    )

    df = df.dropna(subset=SOURCE_A_CRITICAL)
    after_nulls = df.count()

    # Doublons : pour chaque couple (order_id, product_id), on garde la ligne
    # la plus recente. Un fichier rejoue ne cree donc pas de doublon, et les
    # couples differents sont tous conserves.
    window = Window.partitionBy(*SOURCE_A_DEDUP_KEYS).orderBy(
        F.col("order_purchase_timestamp").desc_nulls_last()
    )
    df = (
        df.withColumn("_rn", F.row_number().over(window))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )
    silver_count = df.count()

    # Memes partitions qu'en Bronze.
    df = (
        df.withColumn("year", F.year("order_purchase_timestamp"))
        .withColumn("month", F.month("order_purchase_timestamp"))
        .withColumn("day", F.dayofmonth("order_purchase_timestamp"))
    )

    stats = {
        "bronze_count": bronze_count,
        "after_nulls": after_nulls,
        "silver_count": silver_count,
        "dropped_nulls": bronze_count - after_nulls,
        "dropped_dedup": after_nulls - silver_count,
    }
    return df, stats


# ---------------------------------------------------------------------------
# Source B : Evenements (JSONL -> Parquet Silver)
# ---------------------------------------------------------------------------

SOURCE_B_DEDUP_KEYS = ["event_id"]

SOURCE_B_CRITICAL = [
    "event_id",
    "timestamp",
    "event_type",
    "user_id",
    "session_id",
]


def transform_source_b(df: DataFrame) -> tuple[DataFrame, dict]:
    """Nettoie source_b et retourne (df_silver, stats). Le sous-objet metadata
    (device, browser, page) est mis a plat en trois colonnes.
    """
    bronze_count = df.count()

    # metadata est un sous-objet JSON (device, browser, page) : on le met a
    # plat en trois colonnes. Attention : si une partition Bronze a ete ecrite
    # sans structure (tous les metadata vides), Spark lit la colonne comme du
    # texte et l'acces metadata.device planterait. Dans ce cas on cree les
    # trois colonnes vides pour garder le schema attendu par les tests Silver.
    has_metadata = "metadata" in df.columns
    metadata_is_struct = (
        has_metadata
        and isinstance(df.schema["metadata"].dataType, StructType)
    )
    if metadata_is_struct:
        df = (
            df.withColumn("device", F.col("metadata.device"))
            .withColumn("browser", F.col("metadata.browser"))
            .withColumn("page", F.col("metadata.page"))
            .drop("metadata")
        )
    elif has_metadata:
        df = (
            df.withColumn("device", F.lit(None).cast("string"))
            .withColumn("browser", F.lit(None).cast("string"))
            .withColumn("page", F.lit(None).cast("string"))
            .drop("metadata")
        )

    df = (
        df.withColumn("_ts", F.to_timestamp("timestamp"))
        .withColumn("event_id", _trim_or_null("event_id"))
        .withColumn("user_id", _trim_or_null("user_id"))
        .withColumn("session_id", _trim_or_null("session_id"))
        .withColumn("product_id", _trim_or_null("product_id"))
        .withColumn("event_type", F.lower(_trim_or_null("event_type")))
    )
    if has_metadata:
        df = (
            df.withColumn("device", F.lower(_trim_or_null("device")))
            .withColumn("browser", F.lower(_trim_or_null("browser")))
            .withColumn("page", _trim_or_null("page"))
        )

    df = df.dropna(subset=SOURCE_B_CRITICAL)
    after_nulls = df.count()

    # Doublons sur event_id (cle primaire du contrat) : on garde la premiere
    # occurrence dans l'ordre chronologique.
    window = Window.partitionBy(*SOURCE_B_DEDUP_KEYS).orderBy(
        F.col("_ts").asc_nulls_last()
    )
    df = (
        df.withColumn("_rn", F.row_number().over(window))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )
    silver_count = df.count()

    df = (
        df.withColumn("year", F.year("_ts"))
        .withColumn("month", F.month("_ts"))
        .withColumn("day", F.dayofmonth("_ts"))
        .drop("_ts")
    )

    stats = {
        "bronze_count": bronze_count,
        "after_nulls": after_nulls,
        "silver_count": silver_count,
        "dropped_nulls": bronze_count - after_nulls,
        "dropped_dedup": after_nulls - silver_count,
    }
    return df, stats


# ---------------------------------------------------------------------------
# Source C : Catalogue produits SCD2 (Parquet -> Parquet Silver)
# ---------------------------------------------------------------------------

SOURCE_C_DEDUP_KEYS = ["product_id", "valid_from"]

SOURCE_C_CRITICAL = ["product_id", "valid_from"]

# Colonnes numeriques a convertir en double.
SOURCE_C_NUMERIC = [
    "product_name_lenght",
    "product_description_lenght",
    "product_photos_qty",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm",
    "unit_price",
]


def transform_source_c(df: DataFrame) -> tuple[DataFrame, dict]:
    """Nettoie source_c et retourne (df_silver, stats)."""
    bronze_count = df.count()

    df = (
        df.withColumn("product_id", _trim_or_null("product_id"))
        .withColumn(
            "product_category_name",
            F.lower(_trim_or_null("product_category_name")),
        )
        .withColumn(
            "category_name_english",
            F.lower(_trim_or_null("category_name_english")),
        )
        .withColumn("valid_from", F.to_timestamp("valid_from"))
        .withColumn("valid_to", F.to_timestamp("valid_to"))
    )
    for col in SOURCE_C_NUMERIC:
        if col in df.columns:
            df = df.withColumn(col, F.col(col).cast("double"))

    df = df.dropna(subset=SOURCE_C_CRITICAL)
    after_nulls = df.count()

    # Doublons sur (product_id, valid_from) : on garde la ligne dont valid_to
    # est le plus recent ; un valid_to vide signifie "enregistrement actif"
    # (SCD2) et passe en premier pour etre conserve.
    window = Window.partitionBy(*SOURCE_C_DEDUP_KEYS).orderBy(
        F.col("valid_to").desc_nulls_first()
    )
    df = (
        df.withColumn("_rn", F.row_number().over(window))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )
    silver_count = df.count()

    df = (
        df.withColumn("year", F.year("valid_from"))
        .withColumn("month", F.month("valid_from"))
    )

    stats = {
        "bronze_count": bronze_count,
        "after_nulls": after_nulls,
        "silver_count": silver_count,
        "dropped_nulls": bronze_count - after_nulls,
        "dropped_dedup": after_nulls - silver_count,
    }
    return df, stats


# ---------------------------------------------------------------------------
# Pipeline par source
# ---------------------------------------------------------------------------

def _read_bronze(spark: SparkSession, path: str, fmt: str) -> DataFrame:
    """Lit Bronze selon le format reel de la source (heterogene en Bronze)."""
    reader = spark.read
    if fmt == "csv":
        return reader.option("header", "true").option("inferSchema", "true").csv(path)
    if fmt == "json":
        return reader.json(path)
    if fmt == "parquet":
        return reader.parquet(path)
    raise ValueError(f"Format Bronze non supporte : {fmt}")


def _process_source(
    spark: SparkSession,
    cfg: dict,
    name: str,
    bronze_fmt: str,
    transform_fn,
    partition_cols: list[str],
    date: str | None,
) -> dict:
    """Lit Bronze, applique la transformation, ecrit Silver. Retourne les stats."""
    bronze_path = f"{cfg['bronze_base']}/{name}"
    silver_path = f"{cfg['silver_base']}/{name}"

    log.info("[%s] Lecture Bronze (%s) : %s", name, bronze_fmt, bronze_path)
    try:
        df = _read_bronze(spark, bronze_path, bronze_fmt)
    except Exception as exc:
        log.warning("[%s] Bronze illisible (%s), source ignoree.", name, exc)
        return {"status": "skipped", "reason": str(exc)}

    df = _apply_date_filter(df, date, has_day="day" in df.columns)

    df_silver, stats = transform_fn(df)

    log.info(
        "[%s] bronze=%d -> nulls_drop=%d -> dedup_drop=%d -> silver=%d",
        name, stats["bronze_count"], stats["dropped_nulls"],
        stats["dropped_dedup"], stats["silver_count"],
    )

    if stats["silver_count"] == 0:
        log.warning("[%s] 0 ligne a ecrire, ecriture ignoree.", name)
        stats["status"] = "empty"
        return stats

    log.info("[%s] Ecriture Silver : %s (partitionBy %s)",
             name, silver_path, "/".join(partition_cols))
    _write_silver(df_silver, silver_path, partition_cols)
    stats["status"] = "ok"
    return stats


# ---------------------------------------------------------------------------
# Trace des volumes
# ---------------------------------------------------------------------------

def _write_volume_report(
    report_dir: str, all_stats: dict, run_tag: str, file_tag: str
) -> None:
    """Ecrit un recap JSON des volumes Bronze -> Silver. run_tag = horodatage du
    job ; file_tag = run_id Airflow rendu utilisable en nom de fichier (sinon
    run_tag), pour relier le rapport a une execution precise.
    """
    out = Path(report_dir)
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"silver_counts_{file_tag}.json"
    payload = {"run_tag": run_tag, "file_tag": file_tag, "sources": all_stats}
    with path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False, default=str)
    log.info("Recap volumes : %s", path)


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

SOURCES = [
    ("source_a", "csv", transform_source_a, ["year", "month", "day"]),
    ("source_b", "json", transform_source_b, ["year", "month", "day"]),
    ("source_c", "parquet", transform_source_c, ["year", "month"]),
]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Transformation Silver pour les 3 sources Bronze."
    )
    parser.add_argument(
        "--date", default=None,
        help="Date YYYY-MM-DD a traiter (filtre de partition). Defaut : toutes.",
    )
    parser.add_argument(
        "--run-id", default=None,
        help="Identifiant logique de run (typiquement Airflow run_id). "
             "Utilise pour nommer le rapport JSON de volumes.",
    )
    args = parser.parse_args()

    cfg = _read_env()
    log.info("Bronze base : %s", cfg["bronze_base"])
    log.info("Silver base : %s", cfg["silver_base"])
    if args.date:
        log.info("Filtre date  : %s", args.date)

    spark = build_spark(cfg)
    spark.sparkContext.setLogLevel("WARN")

    run_tag = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_id = args.run_id or os.environ.get("AIRFLOW_RUN_ID") or run_tag
    file_tag = re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("_") or run_tag
    log.info("Run ID : %s", run_id)
    all_stats: dict[str, dict] = {}

    try:
        for name, fmt, fn, parts in SOURCES:
            log.info("=" * 60)
            all_stats[name] = _process_source(
                spark, cfg, name, fmt, fn, parts, args.date,
            )
    finally:
        spark.stop()

    ok = sum(1 for s in all_stats.values() if s.get("status") == "ok")
    log.info("=" * 60)
    log.info("Resume : %d/%d sources ecrites en Silver.", ok, len(SOURCES))
    for name, stats in all_stats.items():
        log.info("  %s : %s", name, stats)

    if cfg["report_dir"]:
        _write_volume_report(cfg["report_dir"], all_stats, run_tag, file_tag)

    # Code retour : 0 si au moins une source ecrite, 2 sinon.
    return 0 if ok > 0 else 2


if __name__ == "__main__":
    sys.exit(main())
