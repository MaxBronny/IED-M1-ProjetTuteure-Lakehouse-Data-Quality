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

"""Job Spark d'agregation Gold : construit les quatre tables metier.

Le job lit les Parquet Silver ecrits par transform_silver.py et produit,
dans s3a://lakehouse/gold/ (meme bucket lakehouse) :

* fact_transactions/ (partitionne year/month) : achats de source_a agreges
  par (date, categorie, region) ; la categorie vient de la dimension produit,
  la region de customer_state.
* dim_produit/ : une ligne par product_id, dans son etat le plus recent
  (source_c, historique SCD2).
* dim_client/ : une ligne par customer_id avec quelques agregats
  (nb_orders, premiere/derniere commande, total_spent).
* fact_evenements/ (partitionne year/month) : evenements de source_b
  agreges par jour (sessions, pages vues, paniers, achats, taux d'abandon).

La definition detaillee des KPI (colonnes, niveau de detail, jointures) est
dans la section "KPI de la couche Gold" du README.md.

Toutes les ecritures sont en overwrite avec partitionOverwriteMode=dynamic :
relancer le job ne touche que les partitions reproduites.

Lancement :

    docker compose exec \\
        -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD \\
        spark-master /opt/spark/bin/spark-submit \\
        --master 'local[2]' \\
        --conf spark.jars.ivy=/tmp/.ivy2 \\
        --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \\
        /opt/spark-jobs/aggregate_gold.py

Variables d'environnement : S3_ENDPOINT (defaut http://minio:9000),
MINIO_ROOT_USER / MINIO_ROOT_PASSWORD (obligatoires), SILVER_BASE et
GOLD_BASE (defauts s3a://lakehouse/silver et s3a://lakehouse/gold),
REPORT_DIR (optionnel : recap JSON des volumes).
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
    """Lit une source Silver Parquet depuis silver_base/name/."""
    path = f"{silver_base}/{name}"
    log.info("[%s] Lecture Silver : %s", name, path)
    return spark.read.parquet(path)


def _write_gold(
    df: DataFrame,
    gold_base: str,
    name: str,
    partition_cols: list[str] | None = None,
) -> None:
    """Ecrit la table en Parquet sous gold/<name>/ (partitionnee si demande)."""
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
    """Dimension produit : une ligne par product_id, dans son etat le plus
    recent. On garde en priorite la ligne dont valid_to est vide (enregistrement
    actif SCD2), sinon celle au valid_from le plus recent. Fonctionne aussi
    quand toutes les lignes ont un valid_to (cas des donnees generees).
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
    """Dimension client (une ligne par customer_id) avec quelques agregats :
    nb_orders (commandes distinctes), premiere et derniere commande,
    total_spent (somme de payment_value).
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
    """Agrege les achats par (date, category, region) : date = jour de la
    commande ; category = categorie anglaise de la dimension produit
    ('unknown' si le produit est absent du catalogue) ; region =
    customer_state (code etat sur 2 lettres).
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
    """Agrege les evenements par jour, avec les indicateurs de sessions et le
    taux d'abandon panier. timestamp est une chaine en Silver : on la
    convertit en date. Taux d'abandon = 1 - (sessions avec achat / sessions
    avec panier) ; vide si aucune session n'a mis d'article au panier ce jour.
    """
    df = df_b.withColumn("_ts", F.to_timestamp("timestamp")).withColumn(
        "date", F.to_date("_ts")
    )

    # Pour chaque session du jour : a-t-elle eu un ajout au panier ? un achat ?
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

    # Compteurs simples par jour (nombre d'evenements, d'utilisateurs, etc.).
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
    except Exception as exc:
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
    """Ecrit un recap JSON des volumes Silver -> Gold. run_tag = horodatage du
    job ; file_tag = run_id Airflow rendu utilisable en nom de fichier (sinon
    run_tag).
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
