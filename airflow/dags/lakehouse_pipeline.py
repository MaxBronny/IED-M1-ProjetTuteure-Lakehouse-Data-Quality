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

"""DAG Airflow - Pipeline Lakehouse Bronze + Silver + Gold + Audit.

Pipeline S5 complet : ingestion Bronze, quality gate Bronze, transformation
Silver, quality gate Silver, agregation Gold, et journal d'audit
PostgreSQL. L'execution est tracee de bout en bout dans la table
``audit_runs`` (run_id, commit hash, volumes traites par couche).

Ordre execute :
    init_audit_runs
        -> register_run_start
        -> ingest_bronze -> qg_bronze
        -> transform_silver -> qg_silver
        -> aggregate_gold
            \\
             -> upload_qg_reports  (trigger_rule=all_done)
             -> register_run_end   (trigger_rule=all_done)

Apres chaque execution, les rapports JSON/HTML produits par les quality
gates sont uploades dans ``s3a://lakehouse/quality_reports/`` et la
ligne ``audit_runs`` correspondante est completee avec l'horodatage de
fin, le statut global et les volumes Bronze/Silver/Gold (lus depuis les
rapports JSON nommes par le run_id).

Prerequis runtime :
  - Volume Docker socket monte dans les conteneurs Airflow
    (/var/run/docker.sock:/var/run/docker.sock).
  - Montage ``.git`` read-only sous ``/opt/airflow/git`` pour permettre
    la lecture du commit hash courant.
  - Variables d'environnement ``MINIO_ROOT_USER`` / ``MINIO_ROOT_PASSWORD``
    et ``POSTGRES_USER`` / ``POSTGRES_PASSWORD`` / ``POSTGRES_DB``
    accessibles dans le conteneur Airflow.
  - Volumes ``./data``, ``./scripts``, ``./great_expectations``,
    ``./reports`` montes dans le conteneur Airflow scheduler.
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

#: Prefixe spark-submit commun aux jobs Spark. La variable env
#: REPORT_DIR est positionnee pour que les jobs Silver et Gold
#: ecrivent leurs recaps volumes au bon endroit (repertoire
#: ``./reports/`` monte dans le conteneur spark-master via le bind
#: mount ``./data:/opt/data``; on reutilise ce montage pour y placer
#: un sous-dossier ``reports``).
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

#: Ingestion Bronze (Spark).
SPARK_SUBMIT_CMD = f"{_SPARK_SUBMIT_PREFIX} /opt/spark-jobs/ingest_bronze.py"

#: Transformation Silver (Spark). Ecrit le rapport volumes avec le run_id.
SPARK_SILVER_CMD = (
    f"{_SPARK_SUBMIT_PREFIX} /opt/spark-jobs/transform_silver.py"
    ' --run-id "$AIRFLOW_RUN_ID"'
)

#: Agregation Gold (Spark). Ecrit le rapport volumes avec le run_id.
SPARK_GOLD_CMD = (
    f"{_SPARK_SUBMIT_PREFIX} /opt/spark-jobs/aggregate_gold.py"
    ' --run-id "$AIRFLOW_RUN_ID"'
)

#: Commande de validation Bronze (genere les rapports dans /opt/reports/).
#: Wrappee dans un test shell pour le mode baseline : lorsque le DAG est
#: declenche avec ``params.enable_quality_gates = false`` (configuration
#: baseline du protocole experimental S7), la commande retourne un simple
#: ``echo`` et la tache reussit sans evaluer aucune expectation. Par
#: defaut le flag vaut ``true`` (version gouvernee).
VALIDATE_BRONZE_CMD = (
    'if [ "{{ params.enable_quality_gates | string | lower }}" = "true" ]; then '
    "python /opt/scripts/validate_bronze.py"
    " --data-dir /opt/data/{{ params.data_subdir }}"
    " --ge-dir /opt/great_expectations"
    " --report-dir /opt/reports"
    ' --run-id "$AIRFLOW_RUN_ID"'
    '; else echo "[baseline] quality gate Bronze desactive (enable_quality_gates=false)"; fi'
)

#: Validation Silver : telecharge les Parquet Silver depuis MinIO et
#: applique les expectations Silver. Meme bascule baseline/gouvernee
#: qu'en Bronze.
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

#: Upload des rapports vers s3a://lakehouse/quality_reports/.
UPLOAD_REPORTS_CMD = (
    "pip install --quiet minio"
    " && python /opt/scripts/upload_reports_minio.py"
    " --report-dir /opt/reports"
    " --endpoint http://minio:9000"
)


# ---------------------------------------------------------------------------
# Audit - helpers (executes dans le conteneur Airflow scheduler)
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

#: Emplacements runtime par defaut (montes par docker-compose).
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
    """Lit le commit SHA courant a partir d'un repertoire ``.git`` monte.

    Retourne ``"unknown"`` si aucune trace Git n'est disponible. Ne
    leve jamais : la tracabilite Git est best-effort, le pipeline ne
    doit pas echouer faute de commit hash.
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
            # Peut etre packed-refs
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
    except Exception as exc:  # pragma: no cover - garde-fou
        log.warning("Lecture commit hash echouee : %s", exc)
        return "unknown"


def _sanitize_run_id(run_id: str) -> str:
    """Assainit un run_id pour en faire un nom de fichier valide."""
    return re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("_") or "run"


# ---------------------------------------------------------------------------
# Audit - callables Python
# ---------------------------------------------------------------------------

def init_audit_runs() -> None:
    """Cree la table audit_runs si necessaire (idempotent)."""
    log.info("Initialisation de la table audit_runs si absente.")
    with _pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(AUDIT_TABLE_DDL)
        conn.commit()
    log.info("Table audit_runs prete.")


def register_run_start(**context) -> None:
    """Insere la ligne audit_runs pour ce run avec status='running'."""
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
    """Calcule les volumes traites Bronze/Silver/Gold pour ce run.

    Lit les rapports produits par les jobs : ``silver_counts_*.json``
    pour Bronze+Silver et ``gold_counts_*.json`` pour Gold. Les noms
    incluent le run_id assaini (voir ``_sanitize_run_id``).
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
    """Finalise la ligne audit_runs : statut, volumes, details.

    Ecrit la ligne en UPSERT : si ``register_run_start`` a echoue avant
    d'inserer une ligne (ex. PostgreSQL indisponible a ce moment-la, ou
    ``init_audit_runs`` skippe), la ligne est creee ici avec les
    meilleures informations disponibles. Si elle existe deja, seules les
    colonnes de cloture sont mises a jour (``started_at`` et
    ``commit_hash`` deja stockes sont preserves).

    Execution garantie meme en echec d'une etape amont grace au
    ``trigger_rule='all_done'`` defini sur l'operator.
    """
    run_id = context["run_id"]
    dag_run = context.get("dag_run")

    # Le statut global est derive de l'etat des taches metier (hors
    # register_run_end lui-meme et init_audit_runs). Si au moins une
    # tache critique n'a pas reussi, le run est marque 'failed'.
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
    # Persister la configuration du run (baseline vs gouvernee, sous-repertoire
    # de donnees) dans audit_runs.details pour que le protocole experimental
    # S7 puisse distinguer les runs sans s'appuyer sur le seul run_id.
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
            # Filet de securite : la table doit exister, y compris si
            # init_audit_runs a ete skippe ou a echoue. DDL idempotente.
            cur.execute(AUDIT_TABLE_DDL)
            # UPSERT : garantit qu'une ligne existe pour ce run_id a la
            # sortie, que register_run_start ait tourne ou non.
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

#: Params du DAG. Deux leviers permettent au protocole experimental S7
#: de comparer une configuration baseline (sans quality gates) a la
#: version gouvernee (complete), sans dupliquer le DAG :
#:
#: * ``enable_quality_gates`` (bool, defaut ``True``) : si ``False``,
#:   les taches ``qg_bronze`` et ``qg_silver`` sont court-circuitees
#:   (echo no-op) afin de simuler un pipeline sans controle.
#: * ``data_subdir`` (str, defaut ``"generated"``) : sous-repertoire de
#:   ``/opt/data/`` consomme par l'ingestion Bronze et la validation
#:   Bronze. Permet de pointer sur un dataset corrompu precalcule par
#:   ``scripts/inject_corruptions.py`` (par exemple
#:   ``corrupted_exp/schema_drift``).
#:
#: Les valeurs par defaut reproduisent strictement le comportement
#: historique du DAG : aucune regression pour les triggers existants
#: (UI, ``make test-e2e``, ``make test-qg-corrupted``, etc.).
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
