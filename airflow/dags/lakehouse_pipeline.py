"""DAG Airflow — Pipeline Lakehouse Bronze.

Premier DAG du projet : ingestion Bronze puis quality gate Bronze.
Les taches utilisent BashOperator pour appeler les commandes Docker
sur les conteneurs de la stack (spark-master pour l'ingestion,
airflow-scheduler pour la validation).

Apres chaque execution du quality gate, les rapports JSON et HTML
sont uploades dans ``s3a://lakehouse/quality_reports/bronze/`` via
le client ``mc`` (MinIO Client) lance dans un conteneur jetable.
L'upload est execute meme en cas d'echec du quality gate
(``trigger_rule=all_done``), ce qui garantit la tracabilite.

Prerequis runtime :
  - Volume Docker socket monte dans les conteneurs Airflow
    (/var/run/docker.sock:/var/run/docker.sock)
  - Variables d'environnement MINIO_ROOT_USER et MINIO_ROOT_PASSWORD
    accessibles dans le conteneur Airflow
  - Volumes ./data, ./scripts, ./great_expectations, ./reports
    montes dans le conteneur Airflow scheduler
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

#: Commande spark-submit executee dans le conteneur spark-master.
SPARK_SUBMIT_CMD = (
    "docker exec"
    " -e MINIO_ROOT_USER=$MINIO_ROOT_USER"
    " -e MINIO_ROOT_PASSWORD=$MINIO_ROOT_PASSWORD"
    " lakehouse_spark_master"
    " /opt/spark/bin/spark-submit"
    " --master 'local[2]'"
    " --conf spark.jars.ivy=/tmp/.ivy2"
    " --packages org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
    " /opt/spark-jobs/ingest_bronze.py"
)

#: Commande de validation Bronze (genere les rapports dans /opt/reports/).
#: Le ``run_id`` Airflow est injecte via la variable ``AIRFLOW_RUN_ID``
#: et transmis explicitement au script pour que les rapports JSON/HTML
#: soient nommes ``bronze_report_<run_id>.{json,html}``.
VALIDATE_BRONZE_CMD = (
    "python /opt/scripts/validate_bronze.py"
    " --data-dir /opt/data/generated"
    " --ge-dir /opt/great_expectations"
    " --report-dir /opt/reports"
    ' --run-id "$AIRFLOW_RUN_ID"'
)

#: Upload des rapports vers s3a://lakehouse/quality_reports/bronze/.
#: Utilise le SDK Python ``minio`` (installe a la volee si absent).
#: Le script lit MINIO_ROOT_USER / MINIO_ROOT_PASSWORD depuis l'env.
UPLOAD_REPORTS_CMD = (
    "pip install --quiet minio"
    " && python /opt/scripts/upload_reports_minio.py"
    " --report-dir /opt/reports"
    " --endpoint http://minio:9000"
)

# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="lakehouse_pipeline",
    default_args=default_args,
    description="Pipeline Lakehouse : ingestion Bronze + quality gate Bronze",
    start_date=datetime(2025, 4, 1),
    schedule=None,
    catchup=False,
    tags=["lakehouse", "bronze", "quality"],
) as dag:

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=SPARK_SUBMIT_CMD,
    )

    qg_bronze = BashOperator(
        task_id="qg_bronze",
        bash_command=VALIDATE_BRONZE_CMD,
        env={"AIRFLOW_RUN_ID": "{{ run_id }}"},
        append_env=True,
    )

    upload_qg_reports = BashOperator(
        task_id="upload_qg_reports",
        bash_command=UPLOAD_REPORTS_CMD,
        trigger_rule="all_done",
    )

    ingest_bronze >> qg_bronze >> upload_qg_reports
