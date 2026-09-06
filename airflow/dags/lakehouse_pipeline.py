# =====================================================================
# Nom : airflow/dags/lakehouse_pipeline.py
# Rôle : DAG Airflow orchestrant le pipeline Bronze -> Silver -> Gold avec quality gates et journalisation dans audit_runs.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : Déployé dans Airflow et déclenché par l'ordonnanceur ou l'interface web ; non exécuté directement.
# =====================================================================

"""DAG Airflow du pipeline Lakehouse : Bronze, Silver, Gold et audit.

Neuf taches enchainees :

    init_audit_runs -> register_run_start
        -> ingest_bronze -> qg_bronze
        -> transform_silver -> qg_silver
        -> aggregate_gold
            -> upload_qg_reports  (trigger_rule=all_done)
            -> register_run_end   (trigger_rule=all_done)

Les jobs Spark et les quality gates sont des commandes shell (BashOperator).
Un quality gate qui renvoie un code different de 0 fait echouer sa tache et
Airflow n'execute pas la suite : c'est ce qui bloque le pipeline. Les deux
dernieres taches tournent quoi qu'il arrive (all_done) : les rapports des
quality gates sont envoyes dans s3a://lakehouse/quality_reports/ et la ligne
audit_runs du run est completee (fin, statut, volumes Bronze/Silver/Gold lus
dans les fichiers de comptes nommes d'apres le run_id).

Deux parametres modifiables au declenchement : enable_quality_gates (false =
les quality gates ne font rien, mode baseline) et data_subdir (sous-dossier
de /opt/data/ a ingerer, par exemple corrupted_exp/schema_drift).

Prerequis (voir docker-compose.yml) : socket Docker monte dans le scheduler
(pour lancer spark-submit dans le conteneur Spark), .git monte en lecture
seule sous /opt/airflow/git (lecture du commit), variables MINIO_ROOT_USER /
MINIO_ROOT_PASSWORD et POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_DB,
dossiers ./data, ./scripts, ./great_expectations et ./reports montes.
"""


from __future__ import annotations

import json
import logging
import os
import re
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constantes - commandes Bash
# ---------------------------------------------------------------------------

# Debut de commande commun aux trois jobs Spark : docker exec dans le
# conteneur spark-master, puis spark-submit en mode local. REPORT_DIR indique
# aux jobs Silver et Gold ou ecrire leurs fichiers de comptes (./reports,
# monte dans le conteneur sous /opt/reports).
_SPARK_SUBMIT_PREFIX = (
    "docker exec"
    " -e MINIO_ROOT_USER=$MINIO_ROOT_USER"
    " -e MINIO_ROOT_PASSWORD=$MINIO_ROOT_PASSWORD"
    ' -e AIRFLOW_RUN_ID="$AIRFLOW_RUN_ID"'
    " -e REPORT_DIR=/opt/reports"
    " -e INPUT_BASE=/opt/data/{{ params.data_subdir }}"
    " lakehouse_spark_master"
    " /opt/spark/bin/spark-submit"
    " --master 'local[2]'"
    " --conf spark.jars.ivy=/tmp/.ivy2"
    " --packages org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)

# Job 1 : ingestion Bronze.
SPARK_SUBMIT_CMD = f"{_SPARK_SUBMIT_PREFIX} /opt/spark-jobs/ingest_bronze.py"

# Job 2 : transformation Silver. Le run_id sert a nommer le fichier de comptes.
SPARK_SILVER_CMD = (
    f"{_SPARK_SUBMIT_PREFIX} /opt/spark-jobs/transform_silver.py"
    ' --run-id "$AIRFLOW_RUN_ID"'
)

# Job 3 : agregation Gold. Meme principe pour le fichier de comptes.
SPARK_GOLD_CMD = (
    f"{_SPARK_SUBMIT_PREFIX} /opt/spark-jobs/aggregate_gold.py"
    ' --run-id "$AIRFLOW_RUN_ID"'
)

# Quality gate Bronze (rapports ecrits dans /opt/reports/). Si le DAG est
# declenche avec enable_quality_gates=false (mode baseline), la commande se
# reduit a un echo : la tache reussit sans rien verifier. Par defaut le
# parametre vaut true.
VALIDATE_BRONZE_CMD = (
    'if [ "{{ params.enable_quality_gates | string | lower }}" = "true" ]; then '
    "python /opt/scripts/validate_bronze.py"
    " --data-dir /opt/data/{{ params.data_subdir }}"
    " --ge-dir /opt/great_expectations"
    " --report-dir /opt/reports"
    ' --run-id "$AIRFLOW_RUN_ID"'
    '; else echo "[baseline] quality gate Bronze desactive (enable_quality_gates=false)"; fi'
)

# Quality gate Silver : lit les Parquet Silver dans MinIO et applique les
# suites Silver. Meme bascule baseline / gouvernee qu'en Bronze.
VALIDATE_SILVER_CMD = (
    'if [ "{{ params.enable_quality_gates | string | lower }}" = "true" ]; then '
    "pip install --quiet minio pyarrow"
    " && python /opt/scripts/validate_silver.py"
    " --ge-dir /opt/great_expectations"
    " --report-dir /opt/reports"
    " --endpoint http://minio:9000"
    ' --run-id "$AIRFLOW_RUN_ID"'
    '; else echo "[baseline] quality gate Silver desactive (enable_quality_gates=false)"; fi'
)

# Envoi des rapports vers s3a://lakehouse/quality_reports/.
UPLOAD_REPORTS_CMD = (
    "pip install --quiet minio"
    " && python /opt/scripts/upload_reports_minio.py"
    " --report-dir /opt/reports"
    " --endpoint http://minio:9000"
)


# ---------------------------------------------------------------------------
# Audit - fonctions utilitaires (executees dans le conteneur scheduler)
# ---------------------------------------------------------------------------

AUDIT_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS audit_runs (
    run_id         TEXT PRIMARY KEY,
    commit_hash    TEXT,
    started_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at    TIMESTAMPTZ,
    status         TEXT NOT NULL DEFAULT 'running',
    bronze_rows    BIGINT,
    silver_rows    BIGINT,
    gold_rows      BIGINT,
    details        JSONB
);
"""

# Chemins par defaut dans le conteneur (montes par docker-compose).
GIT_DIR_DEFAULT = "/opt/airflow/git"
REPORTS_DIR_DEFAULT = "/opt/reports"


def _pg_connect():
    """Ouvre une connexion psycopg2 vers le PostgreSQL du projet."""
    import psycopg2  # type: ignore

    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "airflow"),
        user=os.environ.get("POSTGRES_USER", "airflow"),
        password=os.environ.get("POSTGRES_PASSWORD", "airflow"),
    )


def _read_commit_hash(git_dir: str = GIT_DIR_DEFAULT) -> str:
    """Lit le commit Git courant dans le dossier .git monte. Renvoie "unknown" si
    rien n'est lisible et ne leve jamais d'erreur : le pipeline ne doit pas
    echouer pour un commit manquant.
    """
    try:
        head_file = Path(git_dir) / "HEAD"
        if not head_file.is_file():
            return "unknown"
        content = head_file.read_text().strip()
        if content.startswith("ref:"):
            ref = content.split(" ", 1)[1].strip()
            ref_path = Path(git_dir) / ref
            if ref_path.is_file():
                return ref_path.read_text().strip()
            # la reference peut aussi etre dans packed-refs
            packed = Path(git_dir) / "packed-refs"
            if packed.is_file():
                for line in packed.read_text().splitlines():
                    line = line.strip()
                    if not line or line.startswith("#") or line.startswith("^"):
                        continue
                    parts = line.split(" ", 1)
                    if len(parts) == 2 and parts[1] == ref:
                        return parts[0]
            return "unknown"
        return content
    except Exception as exc:
        log.warning("Lecture commit hash echouee : %s", exc)
        return "unknown"


def _sanitize_run_id(run_id: str) -> str:
    """Transforme un run_id en nom de fichier valide (remplace ':' '+' etc.)."""
    return re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("_") or "run"


# ---------------------------------------------------------------------------
# Audit - fonctions appelees par les PythonOperator
# ---------------------------------------------------------------------------

def init_audit_runs() -> None:
    """Cree la table audit_runs si elle n'existe pas encore."""
    log.info("Initialisation de la table audit_runs si absente.")
    with _pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(AUDIT_TABLE_DDL)
        conn.commit()
    log.info("Table audit_runs prete.")


def register_run_start(**context) -> None:
    """Ecrit la ligne audit_runs du run avec status='running'."""
    run_id = context["run_id"]
    commit_hash = _read_commit_hash()
    log.info("Enregistrement du debut du run : run_id=%s commit=%s",
             run_id, commit_hash)
    with _pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO audit_runs
                    (run_id, commit_hash, started_at, status)
                VALUES (%s, %s, NOW(), 'running')
                ON CONFLICT (run_id) DO UPDATE SET
                    commit_hash = EXCLUDED.commit_hash,
                    started_at  = EXCLUDED.started_at,
                    status      = 'running',
                    finished_at = NULL,
                    bronze_rows = NULL,
                    silver_rows = NULL,
                    gold_rows   = NULL,
                    details     = NULL
                """,
                (run_id, commit_hash),
            )
        conn.commit()


def _load_json_if_exists(path: Path) -> dict | None:
    """Charge un JSON si le fichier existe, sinon None."""
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        log.warning("JSON illisible %s : %s", path, exc)
        return None


def _compute_volumes(run_id: str, reports_dir: str) -> dict:
    """Volumes Bronze / Silver / Gold du run, lus dans les fichiers de comptes
    silver_counts_<run>.json et gold_counts_<run>.json ecrits par les jobs.
    """
    file_tag = _sanitize_run_id(run_id)
    d = Path(reports_dir)

    silver_path = d / f"silver_counts_{file_tag}.json"
    gold_path = d / f"gold_counts_{file_tag}.json"
    silver = _load_json_if_exists(silver_path) or {}
    gold = _load_json_if_exists(gold_path) or {}

    bronze_rows = 0
    silver_rows = 0
    for stats in (silver.get("sources") or {}).values():
        bronze_rows += int(stats.get("bronze_count") or 0)
        silver_rows += int(stats.get("silver_count") or 0)

    gold_rows = 0
    for stats in (gold.get("tables") or {}).values():
        gold_rows += max(int(stats.get("rows") or 0), 0)

    details = {
        "silver_report": str(silver_path),
        "gold_report": str(gold_path),
        "silver": silver,
        "gold": gold,
    }
    return {
        "bronze_rows": bronze_rows,
        "silver_rows": silver_rows,
        "gold_rows": gold_rows,
        "details": details,
    }


def register_run_end(**context) -> None:
    """Complete la ligne audit_runs : fin, statut, volumes, details.

    Insertion ou mise a jour : si register_run_start n'a pas pu inserer la
    ligne (PostgreSQL indisponible, tache sautee), elle est creee ici ; sinon
    seules les colonnes de fin sont mises a jour et started_at / commit_hash
    sont conserves. S'execute meme si une tache amont a echoue
    (trigger_rule='all_done').
    """
    run_id = context["run_id"]
    dag_run = context.get("dag_run")

    # Statut du run : 'success' seulement si les six taches metier ont
    # reussi ; sinon 'failed'. On ne regarde ni init_audit_runs ni
    # register_run_end elle-meme.
    critical = [
        "register_run_start",
        "ingest_bronze",
        "qg_bronze",
        "transform_silver",
        "qg_silver",
        "aggregate_gold",
    ]
    status = "success"
    if dag_run is not None:
        for task_id in critical:
            state = dag_run.get_task_instance(task_id).state if \
                dag_run.get_task_instance(task_id) else None
            if state != "success":
                status = "failed"
                break

    commit_hash = _read_commit_hash()
    volumes = _compute_volumes(run_id, REPORTS_DIR_DEFAULT)
    # On garde aussi la configuration du run (baseline ou gouvernee, dossier
    # de donnees) dans audit_runs.details : la campagne experimentale peut
    # ainsi distinguer les runs sans se fier au seul run_id.
    conf = {}
    if dag_run is not None and getattr(dag_run, "conf", None):
        conf = dict(dag_run.conf)
    volumes["details"]["conf"] = conf
    log.info("Cloture du run %s : status=%s volumes=%s conf=%s",
             run_id, status,
             {k: volumes[k] for k in ("bronze_rows", "silver_rows", "gold_rows")},
             conf)

    with _pg_connect() as conn:
        with conn.cursor() as cur:
            # Securite : on recree la table si besoin, au cas ou
            # init_audit_runs aurait ete sautee ou aurait echoue.
            cur.execute(AUDIT_TABLE_DDL)
            # Insertion ou mise a jour : a la sortie, une ligne existe pour ce
            # run_id, que register_run_start ait tourne ou non.
            cur.execute(
                """
                INSERT INTO audit_runs
                    (run_id, commit_hash, started_at, finished_at, status,
                     bronze_rows, silver_rows, gold_rows, details)
                VALUES (%s, %s, NOW(), NOW(), %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (run_id) DO UPDATE SET
                    finished_at = EXCLUDED.finished_at,
                    status      = EXCLUDED.status,
                    bronze_rows = EXCLUDED.bronze_rows,
                    silver_rows = EXCLUDED.silver_rows,
                    gold_rows   = EXCLUDED.gold_rows,
                    details     = EXCLUDED.details,
                    commit_hash = COALESCE(audit_runs.commit_hash,
                                           EXCLUDED.commit_hash)
                """,
                (
                    run_id,
                    commit_hash,
                    status,
                    volumes["bronze_rows"],
                    volumes["silver_rows"],
                    volumes["gold_rows"],
                    json.dumps(volumes["details"], ensure_ascii=False,
                               default=str),
                ),
            )
        conn.commit()


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# Parametres du DAG, modifiables au declenchement. Ils permettent de comparer
# le pipeline sans controle (baseline) et avec controle (gouverne) avec un
# seul et meme DAG :
# * enable_quality_gates (defaut True) : si False, qg_bronze et qg_silver ne
#   font qu'un echo et reussissent toujours.
# * data_subdir (defaut "generated") : sous-dossier de /opt/data/ lu par
#   l'ingestion et le quality gate Bronze ; permet de pointer sur un jeu
#   corrompu produit par scripts/inject_corruptions.py
#   (par exemple corrupted_exp/schema_drift).
# Avec les valeurs par defaut, le DAG se comporte exactement comme avant.
DAG_PARAMS = {
    "enable_quality_gates": True,
    "data_subdir": "generated",
}

with DAG(
    dag_id="lakehouse_pipeline",
    default_args=default_args,
    description=(
        "Pipeline Lakehouse complet : Bronze -> QG -> Silver -> QG -> "
        "Gold, avec journal d'audit PostgreSQL. Bascule baseline "
        "(params.enable_quality_gates=false) / gouvernee pour S7."
    ),
    start_date=datetime(2025, 4, 1),
    schedule=None,
    catchup=False,
    params=DAG_PARAMS,
    tags=["lakehouse", "bronze", "silver", "gold", "quality", "audit"],
) as dag:

    init_audit = PythonOperator(
        task_id="init_audit_runs",
        python_callable=init_audit_runs,
    )

    register_start = PythonOperator(
        task_id="register_run_start",
        python_callable=register_run_start,
    )

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=SPARK_SUBMIT_CMD,
        env={"AIRFLOW_RUN_ID": "{{ run_id }}"},
        append_env=True,
    )

    qg_bronze = BashOperator(
        task_id="qg_bronze",
        bash_command=VALIDATE_BRONZE_CMD,
        env={"AIRFLOW_RUN_ID": "{{ run_id }}"},
        append_env=True,
    )

    transform_silver = BashOperator(
        task_id="transform_silver",
        bash_command=SPARK_SILVER_CMD,
        env={"AIRFLOW_RUN_ID": "{{ run_id }}"},
        append_env=True,
    )

    qg_silver = BashOperator(
        task_id="qg_silver",
        bash_command=VALIDATE_SILVER_CMD,
        env={"AIRFLOW_RUN_ID": "{{ run_id }}"},
        append_env=True,
    )

    aggregate_gold = BashOperator(
        task_id="aggregate_gold",
        bash_command=SPARK_GOLD_CMD,
        env={"AIRFLOW_RUN_ID": "{{ run_id }}"},
        append_env=True,
    )

    upload_qg_reports = BashOperator(
        task_id="upload_qg_reports",
        bash_command=UPLOAD_REPORTS_CMD,
        trigger_rule="all_done",
    )

    register_end = PythonOperator(
        task_id="register_run_end",
        python_callable=register_run_end,
        trigger_rule="all_done",
    )

    (
        init_audit
        >> register_start
        >> ingest_bronze
        >> qg_bronze
        >> transform_silver
        >> qg_silver
        >> aggregate_gold
    )
    aggregate_gold >> upload_qg_reports
    aggregate_gold >> register_end
