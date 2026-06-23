# =====================================================================
# Nom : tests/test_e2e_pipeline.py
# Rôle : Test d'intégration bout-en-bout : déclenche un run Airflow et vérifie les KPI servis par Superset.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make test-e2e
# =====================================================================

"""Test d'integration bout-en-bout du pipeline Lakehouse (S6).

Parcours reel verifie :

    1. Etat de reference : dernier run reussi + valeur des KPI metier
       actuellement servis par Superset.
    2. (optionnel, --trigger) Declenchement du DAG `lakehouse_pipeline`
       via `airflow dags trigger` dans le scheduler, puis attente de son
       succes en polling `airflow dags state` avec un timeout configurable.
    3. Post-run : refresh Gold -> PostgreSQL (appel de
       `export_gold_to_postgres.py` dans le scheduler).
    4. Verifications :
       * une ligne audit_runs existe pour le run_id attendu avec
         status='success' et volumes Bronze/Silver/Gold > 0 ;
       * les KPI metier reportes par Superset sont coherents et
         renvoient bien des donnees (CA total > 0, Nombre de transactions
         > 0, CA par categorie non vide, evolution temporelle non vide).

Par defaut, le test tourne en mode **check-only** : il ne declenche
rien mais verifie que le dernier run existant + les KPI actuels sont
coherents. C'est le mode utile pour confirmer rapidement que la
configuration S6 est en place. Mode --trigger pour un vrai test
declenche + attente (long : 30-60 min selon scale).

Usage :

    python3 tests/test_e2e_pipeline.py                # check-only
    python3 tests/test_e2e_pipeline.py --trigger      # trigger + wait
    python3 tests/test_e2e_pipeline.py --trigger --timeout-min 75

Code retour :
    0  toutes les verifications passent
    1  au moins une verification echoue
    2  erreur technique (stack non demarree, superset KO, etc.)
"""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
import time
from datetime import datetime

import requests


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("test_e2e_pipeline")


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

DAG_ID = "lakehouse_pipeline"
AIRFLOW_CONTAINER = "lakehouse_airflow_scheduler"
POSTGRES_CONTAINER = "lakehouse_postgres"
SUPERSET_URL = "http://localhost:8088"

KPI_CHART_NAMES = [
    "CA total",
    "Nombre de transactions",
    "CA par categorie",
    "Evolution du CA",
]


# ---------------------------------------------------------------------------
# Airflow wrappers
# ---------------------------------------------------------------------------

def airflow_cli(*args: str, capture: bool = True,
                timeout: int = 120) -> subprocess.CompletedProcess:
    cmd = ["docker", "exec", AIRFLOW_CONTAINER, "airflow", *args]
    return subprocess.run(cmd, capture_output=capture, text=True, timeout=timeout)


def trigger_dag(dag_id: str) -> str:
    """Declenche un DagRun avec un run_id horodate, retourne ce run_id."""
    run_id = f"e2e_test_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"
    r = airflow_cli("dags", "trigger", "--run-id", run_id, dag_id)
    if r.returncode != 0:
        raise RuntimeError(f"Echec trigger DAG : {r.stderr or r.stdout}")
    log.info("DAG %s declenche avec run_id=%s", dag_id, run_id)
    return run_id


def dag_state(dag_id: str, run_id: str) -> str | None:
    """Retourne l'etat du DagRun identifie par run_id, ou None si inconnu.

    ``airflow dags state`` attend une execution_date (datetime), pas un
    run_id. On passe donc par ``dags list-runs -o json`` qui donne
    l'etat complet de tous les DagRuns et on filtre cote Python.
    """
    r = airflow_cli("dags", "list-runs", "-d", dag_id, "-o", "json", timeout=60)
    if r.returncode != 0:
        return None
    try:
        runs = json.loads(r.stdout)
    except json.JSONDecodeError:
        return None
    for run in runs:
        if run.get("run_id") == run_id:
            return run.get("state")
    return None


def wait_for_dag(dag_id: str, run_id: str, timeout_s: int,
                 poll_interval_s: int = 30) -> str:
    """Poll dag_state jusqu'a success, failed, ou timeout. Retourne l'etat final."""
    deadline = time.time() + timeout_s
    last_state: str | None = None
    while time.time() < deadline:
        state = dag_state(dag_id, run_id)
        if state and state != last_state:
            log.info("  [%s] state=%s", run_id, state)
            last_state = state
        if state in ("success", "failed"):
            return state
        time.sleep(poll_interval_s)
    return last_state or "timeout"


# ---------------------------------------------------------------------------
# PostgreSQL wrappers (audit_runs)
# ---------------------------------------------------------------------------

def psql(sql: str, timeout: int = 30) -> str:
    cmd = [
        "docker", "exec", "-e", "PGPASSWORD=airflow", POSTGRES_CONTAINER,
        "psql", "-U", "airflow", "-d", "airflow", "-At", "-F", "|", "-c", sql,
    ]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"psql a echoue : {r.stderr or r.stdout}")
    return r.stdout.strip()


def fetch_latest_audit_run() -> dict | None:
    out = psql(
        "SELECT run_id, status, bronze_rows, silver_rows, gold_rows, "
        "finished_at FROM audit_runs ORDER BY started_at DESC LIMIT 1;"
    )
    if not out:
        return None
    parts = out.split("|")
    return {
        "run_id": parts[0],
        "status": parts[1],
        "bronze_rows": int(parts[2]) if parts[2] else None,
        "silver_rows": int(parts[3]) if parts[3] else None,
        "gold_rows": int(parts[4]) if parts[4] else None,
        "finished_at": parts[5] or None,
    }


def fetch_audit_run(run_id: str) -> dict | None:
    out = psql(
        f"SELECT run_id, status, bronze_rows, silver_rows, gold_rows, "
        f"finished_at FROM audit_runs WHERE run_id = '{run_id}';"
    )
    if not out:
        return None
    parts = out.split("|")
    return {
        "run_id": parts[0],
        "status": parts[1],
        "bronze_rows": int(parts[2]) if parts[2] else None,
        "silver_rows": int(parts[3]) if parts[3] else None,
        "gold_rows": int(parts[4]) if parts[4] else None,
        "finished_at": parts[5] or None,
    }


# ---------------------------------------------------------------------------
# Refresh Gold -> Postgres (reutilise le script existant)
# ---------------------------------------------------------------------------

def refresh_gold_to_postgres() -> None:
    log.info("Refresh Gold -> PostgreSQL via export_gold_to_postgres.py ...")
    cmd = [
        "docker", "exec",
        "-e", "MINIO_ROOT_USER=minioadmin",
        "-e", "MINIO_ROOT_PASSWORD=minioadmin",
        "-e", "POSTGRES_USER=airflow",
        "-e", "POSTGRES_PASSWORD=airflow",
        "-e", "POSTGRES_DB=airflow",
        "-e", "POSTGRES_HOST=postgres",
        AIRFLOW_CONTAINER,
        "python", "/opt/scripts/export_gold_to_postgres.py",
    ]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    if r.returncode != 0:
        raise RuntimeError(f"Refresh Gold -> PG a echoue : {r.stderr[-500:]}")
    log.info("Refresh Gold -> PostgreSQL termine.")


# ---------------------------------------------------------------------------
# Superset chart data probing
# ---------------------------------------------------------------------------

def superset_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"Referer": SUPERSET_URL})
    r = s.post(
        f"{SUPERSET_URL}/api/v1/security/login",
        json={"username": "admin", "password": "admin",
              "provider": "db", "refresh": True},
        timeout=30,
    )
    r.raise_for_status()
    s.headers.update({"Authorization": f"Bearer {r.json()['access_token']}"})
    r = s.get(f"{SUPERSET_URL}/api/v1/security/csrf_token/", timeout=30)
    r.raise_for_status()
    s.headers.update({"X-CSRFToken": r.json()["result"]})
    return s


def fetch_kpi_metier_snapshot(s: requests.Session) -> dict[str, int | float]:
    """Execute les 4 charts KPI metier et retourne un snapshot comparable."""
    r = s.get(f"{SUPERSET_URL}/api/v1/chart/", timeout=30)
    r.raise_for_status()
    charts = r.json()["result"]
    targets = {c["slice_name"]: c["id"]
               for c in charts if c["slice_name"] in KPI_CHART_NAMES}
    snap: dict[str, int | float] = {}
    for name, cid in targets.items():
        rr = s.get(f"{SUPERSET_URL}/api/v1/chart/{cid}/data/", timeout=60)
        rr.raise_for_status()
        data = rr.json()["result"][0]["data"]
        if name == "CA total" and data:
            snap["ca_total"] = float(data[0].get("CA") or 0)
        elif name == "Nombre de transactions" and data:
            snap["nb_transactions"] = int(data[0].get("Transactions") or 0)
        elif name == "CA par categorie":
            snap["nb_categories"] = len(data)
        elif name == "Evolution du CA":
            snap["nb_points_temporels"] = len(data)
    return snap


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(
        description="Test d'integration bout-en-bout (S6)."
    )
    parser.add_argument(
        "--trigger", action="store_true",
        help="Declenche un nouveau DagRun et attend sa completion. "
             "Sinon, verifie uniquement le dernier run existant.",
    )
    parser.add_argument(
        "--timeout-min", type=int, default=60,
        help="Timeout en minutes pour l'attente du DAG (defaut 60).",
    )
    parser.add_argument(
        "--skip-refresh", action="store_true",
        help="Ne pas ressolliciter export_gold_to_postgres apres le run.",
    )
    args = parser.parse_args()

    print("=" * 70)
    print("Test d'integration bout-en-bout du pipeline Lakehouse (S6)")
    print(f"Mode : {'TRIGGER (' + str(args.timeout_min) + 'min)' if args.trigger else 'CHECK-ONLY (verif du dernier run existant)'}")
    print("=" * 70)

    # 1. Baseline
    try:
        baseline_run = fetch_latest_audit_run()
    except Exception as exc:
        log.error("Impossible de lire audit_runs : %s", exc)
        return 2
    if baseline_run:
        log.info("Baseline : dernier run=%s status=%s volumes=%s/%s/%s",
                 baseline_run["run_id"], baseline_run["status"],
                 baseline_run["bronze_rows"], baseline_run["silver_rows"],
                 baseline_run["gold_rows"])
    else:
        log.warning("Aucun run dans audit_runs.")

    try:
        s = superset_session()
        baseline_kpi = fetch_kpi_metier_snapshot(s)
        log.info("Baseline KPI metier : %s", baseline_kpi)
    except Exception as exc:
        log.error("Superset inaccessible : %s", exc)
        return 2

    # 2. Trigger + wait (optionnel)
    if args.trigger:
        try:
            run_id = trigger_dag(DAG_ID)
        except Exception as exc:
            log.error("Echec trigger : %s", exc)
            return 1
        final = wait_for_dag(DAG_ID, run_id, timeout_s=args.timeout_min * 60)
        log.info("Run %s termine avec state=%s", run_id, final)
        if final != "success":
            log.error("DAG n'a pas reussi (state=%s).", final)
            return 1
    else:
        if not baseline_run:
            log.error("Mode check-only : aucun run existant a verifier.")
            return 1
        run_id = baseline_run["run_id"]

    # 3. Refresh Gold -> PG (sauf si on verifie juste l'etat deja en place)
    if not args.skip_refresh:
        try:
            refresh_gold_to_postgres()
        except Exception as exc:
            log.error("Refresh Gold -> PG : %s", exc)
            return 1

    # Re-login Superset si la session JWT a pu expirer pendant une longue
    # attente (mode --trigger peut durer 30-60 min, le token expire avant).
    if args.trigger:
        try:
            s = superset_session()
        except Exception as exc:
            log.error("Re-login Superset apres DAG wait : %s", exc)
            return 2

    # 4. Assertions
    errors: list[str] = []
    run = fetch_audit_run(run_id)
    if run is None:
        errors.append(f"audit_runs sans ligne pour run_id={run_id}")
    else:
        if run["status"] != "success":
            errors.append(
                f"audit_runs[{run_id}].status = '{run['status']}' != 'success'"
            )
        for col in ("bronze_rows", "silver_rows", "gold_rows"):
            if (run[col] or 0) <= 0:
                errors.append(
                    f"audit_runs[{run_id}].{col} = {run[col]} <= 0"
                )

    snap = fetch_kpi_metier_snapshot(s)
    if not snap.get("ca_total", 0) > 0:
        errors.append(f"KPI CA total = {snap.get('ca_total')} <= 0")
    if not snap.get("nb_transactions", 0) > 0:
        errors.append(f"KPI Nb transactions = {snap.get('nb_transactions')} <= 0")
    if not snap.get("nb_categories", 0) > 0:
        errors.append(f"KPI Nb categories = {snap.get('nb_categories')} <= 0")
    if not snap.get("nb_points_temporels", 0) > 0:
        errors.append(
            f"KPI Nb points temporels = {snap.get('nb_points_temporels')} <= 0"
        )

    print("\n" + "=" * 70)
    if errors:
        print("RESULTAT : ECHEC")
        for e in errors:
            print(f"  [x] {e}")
        return 1

    print("RESULTAT : OK")
    print(f"  audit_runs[{run_id}] : status=success, "
          f"bronze={run['bronze_rows']:,}, silver={run['silver_rows']:,}, "
          f"gold={run['gold_rows']:,}")
    print(f"  KPI metier actuellement servis par Superset :")
    print(f"    - CA total              : {snap['ca_total']:,.2f} EUR")
    print(f"    - Nb transactions       : {snap['nb_transactions']:,}")
    print(f"    - Nb categories         : {snap['nb_categories']}")
    print(f"    - Nb points temporels   : {snap['nb_points_temporels']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
