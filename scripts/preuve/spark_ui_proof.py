#!/usr/bin/env python3
# =====================================================================
# Nom : scripts/preuve/spark_ui_proof.py
# Role : Mini job Spark de PREUVE d'execution, destine a faire apparaitre
#        une application dans la Spark UI (Master standalone, port 8080)
#        pour la capture du chapitre Implementation du memoire.
# Auteur : Maxime BRONNY
# Particularites :
#   - 100% NON DESTRUCTIF : aucune ecriture, lecture seule uniquement.
#   - A soumettre au cluster standalone (et NON en local[*]) pour etre
#     visible dans la Spark UI :
#       spark-submit --master spark://spark-master:7077 \
#                    --name lakehouse_spark_ui_proof spark_ui_proof.py
# =====================================================================
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("lakehouse_spark_ui_proof")
    .getOrCreate()
)

# 1) Calcul Spark distribue minimal (toujours valide, sans aucune E/S).
n_pairs = spark.range(0, 5_000_000).filter("id % 2 = 0").count()
print(f"[proof] count distribue (entiers pairs sur 5M) = {n_pairs}")

# 2) Lecture seule d'une source projet, si disponible (aucune ecriture).
try:
    df = spark.read.option("header", True).csv("/opt/data/initial/source_a")
    print(f"[proof] data/initial/source_a : {df.count()} lignes, {len(df.columns)} colonnes")
except Exception as exc:  # noqa: BLE001 - lecture best-effort
    print(f"[proof] lecture source_a ignoree ({type(exc).__name__})")

spark.stop()
print("[proof] termine - application visible dans la Spark UI (Completed Applications).")
