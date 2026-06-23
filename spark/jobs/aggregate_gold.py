# =====================================================================
# Nom : spark/jobs/aggregate_gold.py
# Rôle : Job PySpark d'agrégation Gold : construit les tables dim_produit, dim_client, fact_transactions et fact_evenements.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : Déclenché par le DAG Airflow (spark-submit /opt/spark-jobs/aggregate_gold.py).
# =====================================================================

"""Job PySpark d'agregation Gold du Lakehouse (S5 MVP).

Ce job construit les tables metier Gold a partir des Parquet Silver
ecrits par ``transform_silver.py``. Il suit la convention de stockage
du projet : bucket unique ``lakehouse``, prefixes
``bronze/``, ``silver/``, ``gold/``, ``quality_reports/``.

Tables produites
----------------

Quatre objets metier MVP, definis pour etre crediblement derivables
des donnees reellement disponibles (cf. ``contracts/silver/*.yaml``).
La specification complete des KPI produits, de leur grain et des
jointures employees est maintenue dans la section "KPI de la couche
Gold" du ``README.md``.

* ``gold/fact_transactions/`` (Parquet, partitionne ``year/month``) :
  agregats jour x categorie x region des achats source_a, enrichi de
  la dimension produit source_c pour la categorie et de la region via
  ``customer_state``. Grain ligne : ``(date, category, region)``.

* ``gold/dim_produit/`` (Parquet) : dimension produit derivee de la
  source_c SCD2, filtree sur l'enregistrement actif
  (``valid_to IS NULL``). Grain : ``product_id``.

* ``gold/dim_client/`` (Parquet) : dimension client derivee de
  source_a, enrichie d'agregats simples (nb_orders, first/last_order,
  total_spent). Grain : ``customer_id``.

* ``gold/fact_evenements/`` (Parquet, partitionne ``year/month``) :
  agregats journaliers des evenements source_b (sessions, page_views,
  add_to_cart, purchases, taux d'abandon panier). Grain : ``date``.

Convention d'ecriture
---------------------

Toutes les ecritures utilisent ``overwrite`` avec
``spark.sql.sources.partitionOverwriteMode = dynamic`` : le job est
rejouable sans effet de bord sur les partitions non reproduites.

Lancement typique
-----------------

::

    docker compose exec \\
        -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD \\
        spark-master /opt/spark/bin/spark-submit \\
        --master 'local[2]' \\
        --conf spark.jars.ivy=/tmp/.ivy2 \\
        --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \\
        /opt/spark-jobs/aggregate_gold.py

Variables d'environnement reconnues :

* ``S3_ENDPOINT``        (defaut : ``http://minio:9000``)
* ``MINIO_ROOT_USER``    (obligatoire, ou ``AWS_ACCESS_KEY_ID``)
* ``MINIO_ROOT_PASSWORD``(obligatoire, ou ``AWS_SECRET_ACCESS_KEY``)
* ``SILVER_BASE``        (defaut : ``s3a://lakehouse/silver``)
* ``GOLD_BASE``          (defaut : ``s3a://lakehouse/gold``)
* ``REPORT_DIR``         (optionnel : ecrit un recap JSON des volumes)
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
from pyspark.sql.window import Window


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("aggregate_gold")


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
        "silver_base": os.environ.get("SILVER_BASE", "s3a://lakehouse/silver"),
        "gold_base": os.environ.get("GOLD_BASE", "s3a://lakehouse/gold"),
        "report_dir": os.environ.get("REPORT_DIR"),
    }


def build_spark(cfg: dict) -> SparkSession:
    """Construit une SparkSession configuree pour parler a MinIO via S3A."""
    log.info("Initialisation SparkSession (packages : %s)", SPARK_PACKAGES)
    return (
        SparkSession.builder.appName("gold_aggregate")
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
# Helpers I/O
# ---------------------------------------------------------------------------

def _read_silver(spark: SparkSession, silver_base: str, name: str) -> DataFrame:
    """Lit une source Silver Parquet depuis ``silver_base/name/``."""
    path = f"{silver_base}/{name}"
    log.info("[%s] Lecture Silver : %s", name, path)
    return spark.read.parquet(path)


def _write_gold(
    df: DataFrame,
    gold_base: str,
    name: str,
    partition_cols: list[str] | None = None,
) -> None:
    """Ecrit en Parquet overwrite (dynamique si partitionne) sous gold/<name>/."""
    out = f"{gold_base}/{name}"
    writer = df.write.mode("overwrite").format("parquet")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    log.info(
        "[%s] Ecriture Gold : %s%s",
        name,
        out,
        f" (partitionBy {'/'.join(partition_cols)})" if partition_cols else "",
    )
    writer.save(out)


# ---------------------------------------------------------------------------
# Dimension produit (source_c SCD2 -> enregistrement actif)
# ---------------------------------------------------------------------------

def build_dim_produit(df_c: DataFrame) -> DataFrame:
    """Construit la dimension produit a partir de source_c SCD2.

    Regle : une ligne par product_id, correspondant a son etat le
    plus recent connu (enregistrement "courant" SCD2). Pour chaque
    product_id on garde la ligne avec :
      1. valid_to NULL si presente (enregistrement actif), sinon
      2. valid_from le plus recent.
    Cela reste correct si les donnees ne contiennent que des
    snapshots fermes (cas des donnees generees MVP, ou toutes les
    lignes ont un valid_to non null).
    """
    window = Window.partitionBy("product_id").orderBy(
        F.col("valid_to").desc_nulls_first(),
        F.col("valid_from").desc_nulls_last(),
    )
    return (
        df_c.withColumn("_rn", F.row_number().over(window))
        .where(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            "product_id",
            "product_category_name",
            "category_name_english",
            "unit_price",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
            "valid_from",
            "valid_to",
        )
    )


# ---------------------------------------------------------------------------
# Dimension client (source_a -> agregats par customer_id)
# ---------------------------------------------------------------------------

def build_dim_client(df_a: DataFrame) -> DataFrame:
    """Construit la dimension client a partir de source_a.

    Enrichie d'agregats simples pour en faire une dimension utile :
    nb_orders (distinct order_id), first/last_order_ts, total_spent
    (somme payment_value non null).
    """
    return (
        df_a.groupBy("customer_id")
        .agg(
            F.max("customer_city").alias("customer_city"),
            F.max("customer_state").alias("customer_state"),
            F.countDistinct("order_id").alias("nb_orders"),
            F.min("order_purchase_timestamp").alias("first_order_ts"),
            F.max("order_purchase_timestamp").alias("last_order_ts"),
            F.coalesce(F.sum("payment_value"), F.lit(0.0)).alias("total_spent"),
        )
    )


# ---------------------------------------------------------------------------
# Fait transactions (achats jour x categorie x region)
# ---------------------------------------------------------------------------

def build_fact_transactions(df_a: DataFrame, dim_produit: DataFrame) -> DataFrame:
    """Agrege les transactions par (date, category, region).

    * date    : date(order_purchase_timestamp)
    * category: category_name_english de la dimension produit (fallback
                'unknown' si produit absent du referentiel)
    * region  : customer_state (code BR 2 lettres)
    """
    joined = df_a.join(
        dim_produit.select("product_id", "category_name_english"),
        on="product_id",
        how="left",
    )

    fact = (
        joined.withColumn("date", F.to_date("order_purchase_timestamp"))
        .withColumn(
            "category",
            F.coalesce(F.col("category_name_english"), F.lit("unknown")),
        )
        .withColumn(
            "region",
            F.coalesce(F.col("customer_state"), F.lit("UNK")),
        )
        .groupBy("date", "category", "region")
        .agg(
            F.countDistinct("order_id").alias("nb_orders"),
            F.count(F.lit(1)).alias("nb_items"),
            F.coalesce(F.sum("price"), F.lit(0.0)).alias("revenue"),
            F.coalesce(F.sum("freight_value"), F.lit(0.0)).alias("freight_total"),
            F.coalesce(F.sum("payment_value"), F.lit(0.0)).alias("payment_total"),
        )
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
    )
    return fact


# ---------------------------------------------------------------------------
# Fait evenements (sessions / jour, taux d'abandon panier)
# ---------------------------------------------------------------------------

def build_fact_evenements(df_b: DataFrame) -> DataFrame:
    """Agrege les evenements par jour avec KPI sessions et abandon panier.

    * Colonne ``timestamp`` est une chaine ISO en Silver ; on parse en
      to_timestamp puis date().
    * Taux d'abandon panier = 1 - (sessions ayant converti / sessions
      ayant ajoute au panier). Null si le denominateur est 0 (aucune
      session n'a ajoute au panier ce jour-la, le KPI n'a pas de sens).
    """
    df = df_b.withColumn("_ts", F.to_timestamp("timestamp")).withColumn(
        "date", F.to_date("_ts")
    )

    # Sessions distinctes ayant au moins un add_to_cart / purchase.
    per_session = (
        df.groupBy("date", "session_id")
        .agg(
            F.max(
                F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)
            ).alias("has_cart"),
            F.max(
                F.when(F.col("event_type") == "purchase", 1).otherwise(0)
            ).alias("has_purchase"),
        )
    )
    session_agg = per_session.groupBy("date").agg(
        F.countDistinct("session_id").alias("nb_sessions"),
        F.sum("has_cart").alias("nb_sessions_with_cart"),
        F.sum("has_purchase").alias("nb_sessions_with_purchase"),
    )

    # Compteurs d'evenements (indicateurs bruts).
    event_agg = df.groupBy("date").agg(
        F.count(F.lit(1)).alias("nb_events"),
        F.countDistinct("user_id").alias("nb_users"),
        F.sum(
            F.when(F.col("event_type") == "page_view", 1).otherwise(0)
        ).alias("nb_page_views"),
        F.sum(
            F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)
        ).alias("nb_add_to_cart"),
        F.sum(
            F.when(F.col("event_type") == "purchase", 1).otherwise(0)
        ).alias("nb_purchases"),
    )

    fact = event_agg.join(session_agg, on="date", how="outer")

    fact = fact.withColumn(
        "cart_abandon_rate",
        F.when(
            F.col("nb_sessions_with_cart") > 0,
            F.lit(1.0) - F.col("nb_sessions_with_purchase")
            / F.col("nb_sessions_with_cart"),
        ).otherwise(F.lit(None).cast("double")),
    )

    fact = (
        fact.withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
    )
    return fact


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------

def _safe_count(df: DataFrame) -> int:
    """Renvoie le count d'un DataFrame, ou -1 en cas d'erreur."""
    try:
        return df.count()
    except Exception as exc:  # pragma: no cover - garde-fou
        log.warning("count() a echoue : %s", exc)
        return -1


def run_pipeline(spark: SparkSession, cfg: dict) -> dict:
    """Execute le pipeline Gold complet et renvoie les stats par table."""
    silver_base = cfg["silver_base"]
    gold_base = cfg["gold_base"]

    df_a = _read_silver(spark, silver_base, "source_a")
    df_b = _read_silver(spark, silver_base, "source_b")
    df_c = _read_silver(spark, silver_base, "source_c")

    stats: dict[str, dict] = {}

    # Dimension produit (utilisee par fact_transactions)
    log.info("=" * 60)
    log.info("Construction dim_produit")
    dim_produit = build_dim_produit(df_c).cache()
    n_produit = _safe_count(dim_produit)
    log.info("dim_produit : %d lignes", n_produit)
    _write_gold(dim_produit, gold_base, "dim_produit")
    stats["dim_produit"] = {"rows": n_produit, "status": "ok"}

    # Dimension client
    log.info("=" * 60)
    log.info("Construction dim_client")
    dim_client = build_dim_client(df_a)
    n_client = _safe_count(dim_client)
    log.info("dim_client : %d lignes", n_client)
    _write_gold(dim_client, gold_base, "dim_client")
    stats["dim_client"] = {"rows": n_client, "status": "ok"}

    # Fait transactions (jointure dim_produit pour la categorie)
    log.info("=" * 60)
    log.info("Construction fact_transactions")
    fact_tx = build_fact_transactions(df_a, dim_produit)
    n_tx = _safe_count(fact_tx)
    log.info("fact_transactions : %d lignes agregees", n_tx)
    _write_gold(fact_tx, gold_base, "fact_transactions",
                partition_cols=["year", "month"])
    stats["fact_transactions"] = {"rows": n_tx, "status": "ok"}

    # Fait evenements
    log.info("=" * 60)
    log.info("Construction fact_evenements")
    fact_ev = build_fact_evenements(df_b)
    n_ev = _safe_count(fact_ev)
    log.info("fact_evenements : %d lignes agregees", n_ev)
    _write_gold(fact_ev, gold_base, "fact_evenements",
                partition_cols=["year", "month"])
    stats["fact_evenements"] = {"rows": n_ev, "status": "ok"}

    dim_produit.unpersist()
    return stats


# ---------------------------------------------------------------------------
# Rapport
# ---------------------------------------------------------------------------

def _write_volume_report(
    report_dir: str, stats: dict, run_tag: str, file_tag: str
) -> None:
    """Ecrit un recap JSON des volumes Silver -> Gold.

    ``run_tag`` est l'horodatage interne du job ; ``file_tag`` est un
    identifiant stable (run_id Airflow assaini si fourni, sinon run_tag)
    utilise dans le nom de fichier.
    """
    out = Path(report_dir)
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"gold_counts_{file_tag}.json"
    payload = {"run_tag": run_tag, "file_tag": file_tag, "tables": stats}
    with path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False, default=str)
    log.info("Recap volumes : %s", path)


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(
        description="Agregation Gold a partir des Parquet Silver."
    )
    parser.add_argument(
        "--run-id", default=None,
        help="Identifiant logique de run (typiquement Airflow run_id). "
             "Utilise pour nommer le rapport JSON de volumes.",
    )
    args = parser.parse_args()

    cfg = _read_env()
    log.info("Silver base : %s", cfg["silver_base"])
    log.info("Gold base   : %s", cfg["gold_base"])

    spark = build_spark(cfg)
    spark.sparkContext.setLogLevel("WARN")

    run_tag = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_id = args.run_id or os.environ.get("AIRFLOW_RUN_ID") or run_tag
    file_tag = re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("_") or run_tag
    log.info("Run ID : %s", run_id)

    try:
        stats = run_pipeline(spark, cfg)
    finally:
        spark.stop()

    log.info("=" * 60)
    log.info("Resume Gold :")
    for name, s in stats.items():
        log.info("  %s : %s", name, s)

    if cfg["report_dir"]:
        _write_volume_report(cfg["report_dir"], stats, run_tag, file_tag)

    # Code retour : 0 si les 4 tables ont ete ecrites avec au moins
    # une ligne, 2 sinon.
    any_empty = any(s.get("rows", 0) <= 0 for s in stats.values())
    return 0 if not any_empty else 2


if __name__ == "__main__":
    sys.exit(main())
