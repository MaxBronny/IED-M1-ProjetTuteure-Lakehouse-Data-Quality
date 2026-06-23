# =====================================================================
# Nom : scripts/collect_results.py
# Rôle : Collecte et agrège les runs expérimentaux dans experiments/results.csv.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : python3 scripts/collect_results.py
# =====================================================================

"""Collecte post-hoc des metriques d'experimentation S7.

Ce script agrege, pour chaque run experimental ``exp__*`` (declenche par
``scripts/run_experiments.py``), les donnees deja produites par le
pipeline et les normalise dans un unique CSV tabulaire
``experiments/results.csv``, exploitable tel quel pour la suite de
l'analyse du memoire.

Le script est **strictement post-hoc** : il ne relance rien, ne
modifie pas les contrats, ne touche pas au pipeline. Il se contente de
lire :

* la table PostgreSQL ``audit_runs`` (statuts, volumes, dag_run.conf) ;
* la table PostgreSQL ``task_instance`` / ``dag_run`` d'Airflow
  (horodatages precis des taches critiques, pour calculer le temps de
  detection) ;
* les rapports JSON ``reports/bronze_report_<run_id>.json`` /
  ``reports/silver_report_<run_id>.json`` (taux de detection, severite
  des expectations echouees) ;
* les comptes ``reports/silver_counts_<run_id>.json`` /
  ``reports/gold_counts_<run_id>.json`` (volumes par source / par table
  Gold) ;
* les manifests de verite terrain ``data/corrupted_exp/<type>/_manifest.jsonl``
  (nombre de corruptions injectees par type) ;
* le journal des triggers ``experiments/runs.csv`` (severite et taux
  utilises lors du declenchement, horodatage de trigger).

Metriques NON collectees (documentation honnete) :

* **CPU / RAM par run** : pas d'instrumentation time-series dans le
  stack (ni Prometheus, ni cAdvisor, ni docker stats historise). La
  collecte ad hoc via ``docker stats`` ne permet pas de rattacher une
  mesure a un run_id precis sans rework d'infra. Non retenu.
* **KPI metier fins (CA, nb_transactions exacts) par run** : la couche
  Gold (``s3a://lakehouse/gold/``) est ecrasee par chaque run, sans
  partitionnement par ``run_id``. Lorsque plusieurs runs s'executent
  en concurrence, les parquets Gold finaux reflètent le dernier run
  ecrit, pas chaque run individuellement. Calcul fiable impossible
  sans reexecution sequentielle dediee (hors scope de cette collecte).
  On se rabat sur les **volumes** (nombre de lignes) par table Gold,
  qui sont, eux, archives par run_id dans
  ``reports/gold_counts_<run_id>.json``.

Usage
-----
::

    python scripts/collect_results.py \
        --reports-dir reports \
        --corrupted-dir data/corrupted_exp \
        --runs-csv experiments/runs.csv \
        --output experiments/results.csv

Code retour :
    0  CSV ecrit avec succes.
    2  erreur technique (DB inaccessible, CSV illisible, etc.).
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import re
import subprocess
import sys
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("collect_results")


# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

#: Pattern des run_id experimentaux, declare par scripts/run_experiments.py.
RUN_ID_RE = re.compile(
    r"^exp__(?P<ctype>[a-z_]+)__(?P<config>baseline|governed)__(?P<ts>[A-Z0-9]+)$"
)

#: Tables Gold suivies. Les noms correspondent aux cles de
#: ``reports/gold_counts_<run_id>.json`` produites par ``aggregate_gold``.
GOLD_TABLES: tuple[str, ...] = (
    "dim_produit",
    "dim_client",
    "fact_transactions",
    "fact_evenements",
)

#: Execution des requetes PostgreSQL depuis le conteneur lakehouse_postgres.
#: Permet de ne pas dependre d'un driver psycopg2 local cote developpeur.
PG_CONTAINER = "lakehouse_postgres"
PG_DB = os.environ.get("POSTGRES_DB", "airflow")
PG_USER = os.environ.get("POSTGRES_USER", "airflow")


# ---------------------------------------------------------------------------
# Dataclass
# ---------------------------------------------------------------------------

@dataclass
class ResultRow:
    run_id: str
    corruption_type: str
    config: str
    severity: str | None
    rate_used: float | None
    injected_count_manifest: int | None
    triggered_at_utc: str | None
    started_at_utc: str | None
    finished_at_utc: str | None
    dag_status: str | None
    dag_duration_seconds: float | None
    qg_bronze_triggered: int
    qg_bronze_report_found: int
    qg_bronze_overall_success: int | None
    qg_bronze_critical_failed: int | None
    qg_bronze_warning_failed: int | None
    qg_silver_triggered: int
    qg_silver_report_found: int
    qg_silver_overall_success: int | None
    qg_silver_critical_failed: int | None
    qg_silver_warning_failed: int | None
    detection_layer: str
    time_to_detection_seconds: float | None
    bronze_rows: int | None
    silver_rows: int | None
    gold_rows: int | None
    gold_dim_produit_rows: int | None
    gold_dim_client_rows: int | None
    gold_fact_transactions_rows: int | None
    gold_fact_evenements_rows: int | None
    ref_run_id: str | None
    ref_gold_dim_produit_rows: int | None
    ref_gold_dim_client_rows: int | None
    ref_gold_fact_transactions_rows: int | None
    ref_gold_fact_evenements_rows: int | None
    delta_dim_produit_pct: float | None
    delta_dim_client_pct: float | None
    delta_fact_transactions_pct: float | None
    delta_fact_evenements_pct: float | None


CSV_FIELDS = tuple(ResultRow.__dataclass_fields__.keys())


# ---------------------------------------------------------------------------
# Helpers PostgreSQL (via docker exec — pas de dependance psycopg2 locale)
# ---------------------------------------------------------------------------

def _psql_query_json(sql: str) -> list[dict]:
    """Execute une requete SQL dans lakehouse_postgres et retourne list[dict].

    Utilise ``psql -A -t`` avec une agregation JSON cote serveur pour
    renvoyer directement un document JSON lisible. Cela evite de se
    battre avec le CSV de psql (separateurs, guillemets, types).
    """
    wrapped = f"SELECT COALESCE(json_agg(t), '[]'::json) FROM ({sql}) t;"
    cmd = [
        "docker", "exec", PG_CONTAINER,
        "psql", "-U", PG_USER, "-d", PG_DB,
        "-A", "-t", "-c", wrapped,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    payload = result.stdout.strip()
    if not payload:
        return []
    try:
        return json.loads(payload)
    except json.JSONDecodeError as exc:
        log.error("JSON invalide renvoye par psql : %s", exc)
        return []


def read_audit_runs() -> list[dict]:
    """Lit ``audit_runs`` (tous les runs, pour trouver une reference propre)."""
    return _psql_query_json(
        """
        SELECT run_id,
               status,
               started_at::text AS started_at,
               finished_at::text AS finished_at,
               bronze_rows,
               silver_rows,
               gold_rows,
               details
          FROM audit_runs
         ORDER BY started_at
        """
    )


def read_task_timings(run_ids: list[str]) -> dict[tuple[str, str], dict[str, Any]]:
    """Pour chaque (run_id, task_id) : {state, start_date, end_date}.

    Lit la metadata Airflow (tables ``dag_run`` et ``task_instance``)
    afin de calculer le temps de detection a la seconde pres. La DB
    est partagee avec ``audit_runs`` (memes conteneur et meme base).
    """
    if not run_ids:
        return {}
    # Sous-selection : on ne s'interesse qu'aux taches critiques pour le
    # calcul detection / duree. Cela limite le volume retourne.
    quoted = ", ".join(f"'{rid}'" for rid in run_ids)
    sql = f"""
        SELECT dr.run_id AS run_id,
               ti.task_id AS task_id,
               ti.state   AS state,
               ti.start_date::text AS start_date,
               ti.end_date::text   AS end_date,
               dr.start_date::text AS dag_start,
               dr.end_date::text   AS dag_end
          FROM task_instance ti
          JOIN dag_run dr ON ti.run_id = dr.run_id
                          AND ti.dag_id = dr.dag_id
         WHERE dr.dag_id = 'lakehouse_pipeline'
           AND dr.run_id IN ({quoted})
           AND ti.task_id IN ('ingest_bronze', 'qg_bronze',
                              'transform_silver', 'qg_silver',
                              'aggregate_gold')
    """
    rows = _psql_query_json(sql)
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for r in rows:
        out[(r["run_id"], r["task_id"])] = r
    return out


# ---------------------------------------------------------------------------
# Helpers fichiers
# ---------------------------------------------------------------------------

def _read_json(path: Path) -> dict | None:
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        log.warning("JSON illisible %s : %s", path, exc)
        return None


def _count_jsonl(path: Path) -> int | None:
    if not path.is_file():
        return None
    try:
        with path.open("r", encoding="utf-8") as fh:
            return sum(1 for line in fh if line.strip())
    except Exception as exc:
        log.warning("lecture JSONL echouee %s : %s", path, exc)
        return None


def load_runs_csv(path: Path) -> dict[str, dict]:
    """Indexe ``experiments/runs.csv`` par ``run_id``."""
    if not path.is_file():
        log.warning("journal %s introuvable : severity / rate seront NULL", path)
        return {}
    out: dict[str, dict] = {}
    with path.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            out[row["run_id"]] = row
    return out


# ---------------------------------------------------------------------------
# Metriques par rapport QG
# ---------------------------------------------------------------------------

def _extract_qg_metrics(report: dict | None) -> dict:
    """Resume un rapport Bronze/Silver JSON en quatre champs.

    Retourne ``{overall_success: int|None, critical: int|None, warning: int|None}``
    ou None si le rapport n'est pas exploitable.
    """
    if not report:
        return {"overall_success": None, "critical": None, "warning": None}
    overall = 1 if report.get("overall_success") else 0
    critical = 0
    warning = 0
    for source in (report.get("sources") or {}).values():
        # Champs adaptes aux rapports Bronze (``failed``) comme Silver
        # (``critical_failed`` / ``warning_failed``).
        if "critical_failed" in source or "warning_failed" in source:
            critical += int(source.get("critical_failed") or 0)
            warning += int(source.get("warning_failed") or 0)
        else:
            critical += int(source.get("failed") or 0)
    return {"overall_success": overall, "critical": critical, "warning": warning}


# ---------------------------------------------------------------------------
# Recherche du run de reference propre
# ---------------------------------------------------------------------------

def _parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        # PostgreSQL renvoie ``YYYY-MM-DD HH:MM:SS.ffffff+00`` ; `fromisoformat`
        # gere ce format depuis Python 3.11 mais l'absence de ``T`` requiert
        # un ajustement. On espace tolere bien ici.
        return datetime.fromisoformat(ts.replace(" ", "T"))
    except ValueError:
        return None


def find_reference_run(
    audit_runs: list[dict],
    reports_dir: Path,
) -> tuple[str | None, dict[str, int]]:
    """Cherche un run propre (non-exp__), succes, avec gold_counts disponible.

    Retourne (run_id, {table: rows}). Si aucun candidat, ({}, {}).
    """
    candidates: list[tuple[datetime, str, Path]] = []
    for r in audit_runs:
        rid = r["run_id"]
        if rid.startswith("exp__"):
            continue
        if r.get("status") != "success":
            continue
        gc_path = reports_dir / f"gold_counts_{rid}.json"
        if not gc_path.is_file():
            continue
        ts = _parse_iso(r.get("started_at")) or datetime.min.replace(tzinfo=timezone.utc)
        candidates.append((ts, rid, gc_path))
    if not candidates:
        return None, {}
    candidates.sort(reverse=True)
    _, rid, gc_path = candidates[0]
    doc = _read_json(gc_path) or {}
    tables = doc.get("tables") or {}
    counts = {t: int((tables.get(t) or {}).get("rows") or 0) for t in GOLD_TABLES}
    log.info("run de reference retenu : %s", rid)
    return rid, counts


# ---------------------------------------------------------------------------
# Construction d'une ligne ResultRow
# ---------------------------------------------------------------------------

def _delta_pct(corrupted: int | None, ref: int | None) -> float | None:
    if corrupted is None or ref is None or ref == 0:
        return None
    return round((corrupted - ref) / ref * 100.0, 6)


def _time_between(earlier: str | None, later: str | None) -> float | None:
    a = _parse_iso(earlier)
    b = _parse_iso(later)
    if a is None or b is None:
        return None
    delta = (b - a).total_seconds()
    if delta < 0:
        return None
    return round(delta, 3)


def build_row(
    audit_row: dict,
    runs_csv_row: dict | None,
    reports_dir: Path,
    corrupted_dir: Path,
    task_times: dict[tuple[str, str], dict[str, Any]],
    ref_run_id: str | None,
    ref_counts: dict[str, int],
) -> ResultRow | None:
    run_id = audit_row["run_id"]
    m = RUN_ID_RE.match(run_id)
    if not m:
        return None
    ctype = m.group("ctype")
    config = m.group("config")

    # --- config & enable_qg ---
    details = audit_row.get("details") or {}
    conf = details.get("conf") or {}
    enable_qg = conf.get("enable_quality_gates")
    if enable_qg is None:
        # Fallback : le champ vient d'apparaitre avec la modif S7 du DAG.
        # Pour les run_ids exp__, on deduit du pattern.
        enable_qg = (config == "governed")
    qg_bronze_triggered = 1 if enable_qg else 0
    qg_silver_triggered = 1 if enable_qg else 0

    # --- rapports QG ---
    bronze_report_path = reports_dir / f"bronze_report_{run_id}.json"
    silver_report_path = reports_dir / f"silver_report_{run_id}.json"
    bronze_report = _read_json(bronze_report_path)
    silver_report = _read_json(silver_report_path)
    qb = _extract_qg_metrics(bronze_report)
    qs = _extract_qg_metrics(silver_report)

    # --- detection_layer ---
    detection_layer = "not_triggered"
    if enable_qg:
        if bronze_report and qb["overall_success"] == 0:
            detection_layer = "bronze"
        elif silver_report and qs["overall_success"] == 0:
            detection_layer = "silver"
        elif bronze_report or silver_report:
            detection_layer = "none"
        else:
            # Governed mais aucun rapport trouve : le pipeline a echoue
            # avant d'ecrire un rapport (crash infra, conflit MinIO, ...).
            detection_layer = "unknown"

    # --- time_to_detection ---
    dag_start = task_times.get((run_id, "ingest_bronze"), {}).get("dag_start")
    if dag_start is None:
        # Fallback : on prend la started_at de audit_runs.
        dag_start = audit_row.get("started_at")
    time_to_detection: float | None = None
    if detection_layer == "bronze":
        end = task_times.get((run_id, "qg_bronze"), {}).get("end_date")
        time_to_detection = _time_between(dag_start, end)
    elif detection_layer == "silver":
        end = task_times.get((run_id, "qg_silver"), {}).get("end_date")
        time_to_detection = _time_between(dag_start, end)

    # --- volumes Bronze/Silver/Gold ---
    bronze_rows = audit_row.get("bronze_rows")
    silver_rows = audit_row.get("silver_rows")
    gold_rows = audit_row.get("gold_rows")

    # --- volumes Gold par table ---
    gc_path = reports_dir / f"gold_counts_{run_id}.json"
    gc_doc = _read_json(gc_path) or {}
    gc_tables = gc_doc.get("tables") or {}
    gold_table_rows: dict[str, int | None] = {}
    for t in GOLD_TABLES:
        row = gc_tables.get(t) or {}
        val = row.get("rows")
        gold_table_rows[t] = int(val) if val is not None else None

    # --- deltas vs reference ---
    deltas: dict[str, float | None] = {}
    for t in GOLD_TABLES:
        deltas[t] = _delta_pct(gold_table_rows[t], ref_counts.get(t) if ref_run_id else None)

    # --- severity / rate / triggered_at ---
    # Source prioritaire : journal ``experiments/runs.csv`` (inclus les
    # parametres CLI du trigger depuis que run_experiments.py ecrit
    # severity/rate/seed). Fallback : premiere entree du manifest (severity
    # seulement, car le rate n'y est pas enregistre).
    severity: str | None = None
    rate_used: float | None = None
    triggered_at: str | None = None
    if runs_csv_row:
        triggered_at = runs_csv_row.get("triggered_at_utc") or None
        severity = runs_csv_row.get("severity") or None
        raw_rate = runs_csv_row.get("rate_used")
        if raw_rate not in (None, ""):
            try:
                rate_used = float(raw_rate)
            except ValueError:
                rate_used = None
    manifest_path = corrupted_dir / ctype / "_manifest.jsonl"
    injected_count = _count_jsonl(manifest_path)
    if severity is None and manifest_path.is_file():
        # Fallback : severity lue dans la premiere entree du manifest.
        try:
            with manifest_path.open("r", encoding="utf-8") as fh:
                first_line = fh.readline()
            entry = json.loads(first_line) if first_line.strip() else {}
            severity = entry.get("severity") or None
        except Exception:
            pass

    # --- duree DAG ---
    started = audit_row.get("started_at")
    finished = audit_row.get("finished_at")
    dag_duration = _time_between(started, finished)

    return ResultRow(
        run_id=run_id,
        corruption_type=ctype,
        config=config,
        severity=severity,
        rate_used=rate_used,
        injected_count_manifest=injected_count,
        triggered_at_utc=triggered_at,
        started_at_utc=started,
        finished_at_utc=finished,
        dag_status=audit_row.get("status"),
        dag_duration_seconds=dag_duration,
        qg_bronze_triggered=qg_bronze_triggered,
        qg_bronze_report_found=1 if bronze_report else 0,
        qg_bronze_overall_success=qb["overall_success"],
        qg_bronze_critical_failed=qb["critical"],
        qg_bronze_warning_failed=qb["warning"],
        qg_silver_triggered=qg_silver_triggered,
        qg_silver_report_found=1 if silver_report else 0,
        qg_silver_overall_success=qs["overall_success"],
        qg_silver_critical_failed=qs["critical"],
        qg_silver_warning_failed=qs["warning"],
        detection_layer=detection_layer,
        time_to_detection_seconds=time_to_detection,
        bronze_rows=bronze_rows,
        silver_rows=silver_rows,
        gold_rows=gold_rows,
        gold_dim_produit_rows=gold_table_rows["dim_produit"],
        gold_dim_client_rows=gold_table_rows["dim_client"],
        gold_fact_transactions_rows=gold_table_rows["fact_transactions"],
        gold_fact_evenements_rows=gold_table_rows["fact_evenements"],
        ref_run_id=ref_run_id,
        ref_gold_dim_produit_rows=ref_counts.get("dim_produit") if ref_run_id else None,
        ref_gold_dim_client_rows=ref_counts.get("dim_client") if ref_run_id else None,
        ref_gold_fact_transactions_rows=ref_counts.get("fact_transactions") if ref_run_id else None,
        ref_gold_fact_evenements_rows=ref_counts.get("fact_evenements") if ref_run_id else None,
        delta_dim_produit_pct=deltas["dim_produit"],
        delta_dim_client_pct=deltas["dim_client"],
        delta_fact_transactions_pct=deltas["fact_transactions"],
        delta_fact_evenements_pct=deltas["fact_evenements"],
    )


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

def collect(
    reports_dir: Path,
    corrupted_dir: Path,
    runs_csv_path: Path,
    output_path: Path,
    default_rate: float | None = None,
    default_severity: str | None = None,
) -> int:
    # Lecture bdd et fichiers
    audit = read_audit_runs()
    exp_ids = [r["run_id"] for r in audit if r["run_id"].startswith("exp__")]
    if not exp_ids:
        log.warning("aucun run experimental 'exp__%%' trouve dans audit_runs")
    task_times = read_task_timings(exp_ids)
    runs_csv_idx = load_runs_csv(runs_csv_path)
    ref_run_id, ref_counts = find_reference_run(audit, reports_dir)
    if ref_run_id is None:
        log.warning(
            "aucun run de reference propre trouve (non-exp__ + status=success + "
            "gold_counts_*.json present) ; les deltas seront NULL",
        )

    # Construction des lignes.
    # Pour chaque couple (type, config), on conserve le run le plus recent
    # afin qu'une nouvelle campagne (par exemple en mode --sequential) masque
    # les anciens runs obsoletes issus d'une campagne parallele bruitee. Les
    # runs anciens restent dans audit_runs pour l'historique, mais
    # results.csv reflete l'etat de la derniere campagne.
    exp_runs = [r for r in audit if r["run_id"].startswith("exp__")]
    latest_by_couple: dict[tuple[str, str], dict] = {}
    for r in exp_runs:
        m = RUN_ID_RE.match(r["run_id"])
        if not m:
            continue
        key = (m.group("ctype"), m.group("config"))
        started = _parse_iso(r.get("started_at")) or datetime.min.replace(tzinfo=timezone.utc)
        current = latest_by_couple.get(key)
        if current is None or (_parse_iso(current.get("started_at")) or datetime.min.replace(tzinfo=timezone.utc)) < started:
            latest_by_couple[key] = r

    rows: list[ResultRow] = []
    for r in latest_by_couple.values():
        row = build_row(
            audit_row=r,
            runs_csv_row=runs_csv_idx.get(r["run_id"]),
            reports_dir=reports_dir,
            corrupted_dir=corrupted_dir,
            task_times=task_times,
            ref_run_id=ref_run_id,
            ref_counts=ref_counts,
        )
        if row is None:
            continue
        # Fallbacks pour les runs anterieurs a l'enregistrement de
        # severity/rate dans runs.csv.
        if row.rate_used is None and default_rate is not None:
            row.rate_used = default_rate
        if row.severity is None and default_severity is not None:
            row.severity = default_severity
        rows.append(row)

    # Ecriture CSV
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_FIELDS)
        writer.writeheader()
        for row in rows:
            d = asdict(row)
            # Convertit None → "" pour lisibilite CSV ; evite aussi les
            # "None" string dans les outils qui ne lisent pas les None.
            writer.writerow({k: ("" if v is None else v) for k, v in d.items()})

    # Resume
    by_config = {"baseline": 0, "governed": 0}
    by_detection: dict[str, int] = {}
    for row in rows:
        by_config[row.config] = by_config.get(row.config, 0) + 1
        by_detection[row.detection_layer] = by_detection.get(row.detection_layer, 0) + 1
    log.info("CSV ecrit : %s", output_path)
    log.info("  lignes totales : %d", len(rows))
    log.info("  repartition par config : %s", by_config)
    log.info("  repartition par detection_layer : %s", by_detection)
    log.info("  run de reference : %s", ref_run_id or "(aucun)")
    return 0


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Collecte post-hoc des metriques d'experimentation S7. Produit "
            "experiments/results.csv a partir des donnees deja enregistrees "
            "par le pipeline (audit_runs, reports/, manifests, journal CSV)."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--reports-dir", type=Path, default=Path("reports"),
        help="Repertoire des rapports QG et des *_counts_*.json.",
    )
    parser.add_argument(
        "--corrupted-dir", type=Path, default=Path("data/corrupted_exp"),
        help="Racine des datasets corrompus (un sous-dossier par type).",
    )
    parser.add_argument(
        "--runs-csv", type=Path, default=Path("experiments/runs.csv"),
        help="Journal des triggers (produit par run_experiments.py).",
    )
    parser.add_argument(
        "--output", type=Path, default=Path("experiments/results.csv"),
        help="Chemin du CSV de sortie.",
    )
    parser.add_argument(
        "--default-rate", type=float, default=None,
        help=(
            "Valeur par defaut a utiliser pour rate_used lorsque runs.csv "
            "ne la contient pas (runs declenches avant l'enregistrement "
            "du champ)."
        ),
    )
    parser.add_argument(
        "--default-severity", type=str, default=None,
        help=(
            "Valeur par defaut a utiliser pour severity lorsque ni runs.csv "
            "ni le manifest ne la contiennent."
        ),
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        return collect(
            reports_dir=args.reports_dir,
            corrupted_dir=args.corrupted_dir,
            runs_csv_path=args.runs_csv,
            output_path=args.output,
            default_rate=args.default_rate,
            default_severity=args.default_severity,
        )
    except subprocess.CalledProcessError as exc:
        log.error("requete PostgreSQL echouee : %s", exc.stderr or exc)
        return 2
    except Exception as exc:  # pragma: no cover - garde-fou
        log.exception("echec collecte : %s", exc)
        return 2


if __name__ == "__main__":
    sys.exit(main())
