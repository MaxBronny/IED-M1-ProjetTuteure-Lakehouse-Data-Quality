# =====================================================================
# Nom : tests/test_audit_runs_failure.py
# Rôle : Test de robustesse : vérifie que la table audit_runs est renseignée même lorsqu'une étape du DAG échoue.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make test-audit-runs-failure
# =====================================================================

"""Test de robustesse de la table ``audit_runs`` (point de vigilance S5).

Ce script verifie factuellement que la ligne d'audit d'un run est bien
ecrite dans ``audit_runs`` dans deux scenarios :

    Scenario 1 - Chemin nominal avec echec metier
        register_run_start a insere une ligne status='running', puis
        register_run_end est appele avec un statut 'failed' (cas ou une
        tache metier a echoue). La ligne doit exister, ses volumes doivent
        etre a jour, started_at/commit_hash preserves.

    Scenario 2 - register_run_start n'a pas pu s'executer
        Aucune ligne prealable pour ce run_id. register_run_end est
        appele quand meme (``trigger_rule=all_done`` dans le DAG). Avec
        la logique UPSERT, une ligne doit etre creee avec status='failed'.

Le script n'appelle pas les fonctions Python du DAG (elles dependent
d'Airflow). Il reproduit a l'identique le SQL utilise par
``register_run_start`` et ``register_run_end`` dans
``airflow/dags/lakehouse_pipeline.py``, execute via ``docker exec psql``.

Prerequis : la stack Docker Compose doit etre demarree (``make up``). Le
conteneur ``lakehouse_postgres`` doit etre accessible.

Usage
-----
::

    python3 tests/test_audit_runs_failure.py

Code retour :
    0  les deux scenarios laissent bien une trace en base
    1  au moins un scenario a echoue (regression)
    2  erreur technique (stack non demarree, psql inaccessible, etc.)
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from typing import Optional


CONTAINER = "lakehouse_postgres"
DB = "airflow"
USER = "airflow"
PWD = "airflow"


# SQL aligne sur airflow/dags/lakehouse_pipeline.py
# (AUDIT_TABLE_DDL, register_run_start, register_run_end)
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

SQL_REGISTER_START = """
INSERT INTO audit_runs (run_id, commit_hash, started_at, status)
VALUES ('{run_id}', '{commit_hash}', NOW(), 'running')
ON CONFLICT (run_id) DO UPDATE SET
    commit_hash = EXCLUDED.commit_hash,
    started_at  = EXCLUDED.started_at,
    status      = 'running',
    finished_at = NULL,
    bronze_rows = NULL,
    silver_rows = NULL,
    gold_rows   = NULL,
    details     = NULL;
"""

SQL_REGISTER_END = """
INSERT INTO audit_runs
    (run_id, commit_hash, started_at, finished_at, status,
     bronze_rows, silver_rows, gold_rows, details)
VALUES ('{run_id}', '{commit_hash}', NOW(), NOW(), '{status}',
        {bronze}, {silver}, {gold}, '{details_json}'::jsonb)
ON CONFLICT (run_id) DO UPDATE SET
    finished_at = EXCLUDED.finished_at,
    status      = EXCLUDED.status,
    bronze_rows = EXCLUDED.bronze_rows,
    silver_rows = EXCLUDED.silver_rows,
    gold_rows   = EXCLUDED.gold_rows,
    details     = EXCLUDED.details,
    commit_hash = COALESCE(audit_runs.commit_hash, EXCLUDED.commit_hash);
"""


def psql(sql: str) -> str:
    """Execute un SQL via docker exec psql et retourne le stdout."""
    cmd = [
        "docker", "exec", "-e", f"PGPASSWORD={PWD}", CONTAINER,
        "psql", "-U", USER, "-d", DB, "-At", "-F", "|", "-c", sql,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(
            f"psql a echoue (code {result.returncode}).\n"
            f"stderr: {result.stderr}\nstdout: {result.stdout}"
        )
    return result.stdout.strip()


def ensure_table() -> None:
    psql(AUDIT_TABLE_DDL)


def delete_row(run_id: str) -> None:
    psql(f"DELETE FROM audit_runs WHERE run_id = '{run_id}';")


def fetch_row(run_id: str) -> Optional[dict]:
    out = psql(
        f"SELECT run_id, commit_hash, status, "
        f"bronze_rows, silver_rows, gold_rows, "
        f"started_at IS NOT NULL AS has_started, "
        f"finished_at IS NOT NULL AS has_finished "
        f"FROM audit_runs WHERE run_id = '{run_id}';"
    )
    if not out:
        return None
    parts = out.split("|")
    return {
        "run_id": parts[0],
        "commit_hash": parts[1],
        "status": parts[2],
        "bronze_rows": int(parts[3]) if parts[3] else None,
        "silver_rows": int(parts[4]) if parts[4] else None,
        "gold_rows": int(parts[5]) if parts[5] else None,
        "has_started": parts[6] == "t",
        "has_finished": parts[7] == "t",
    }


def scenario_1_classic_failure() -> bool:
    """register_run_start a tourne, puis une tache metier echoue."""
    print("\n--- Scenario 1 : register_run_start OK, puis tache metier en echec ---")
    run_id = f"test_s5_classic_{int(time.time())}"
    commit = "a" * 40  # commit hash fictif

    try:
        # 1. register_run_start simule : insertion status='running'.
        psql(SQL_REGISTER_START.format(run_id=run_id, commit_hash=commit))
        r = fetch_row(run_id)
        assert r is not None, "ligne manquante apres register_run_start"
        assert r["status"] == "running", f"status attendu 'running', vu {r['status']}"
        print(f"  [1/2] apres register_run_start : status={r['status']}, commit={r['commit_hash'][:8]}...")

        # 2. register_run_end simule avec status='failed' (echec metier).
        details = json.dumps({"note": "test s5 classic failure"})
        psql(SQL_REGISTER_END.format(
            run_id=run_id, commit_hash=commit, status="failed",
            bronze=0, silver=0, gold=0, details_json=details,
        ))
        r = fetch_row(run_id)
        assert r is not None, "ligne disparue apres register_run_end"
        assert r["status"] == "failed", f"status attendu 'failed', vu {r['status']}"
        assert r["has_finished"], "finished_at doit etre rempli"
        assert r["commit_hash"] == commit, "commit_hash doit etre preserve"
        print(f"  [2/2] apres register_run_end  : status={r['status']}, finished_at rempli, commit_hash preserve")
        print("  [OK] Scenario 1 : la ligne failed a bien ete ecrite.")
        return True
    except AssertionError as exc:
        print(f"  [ECHEC] {exc}")
        return False
    finally:
        delete_row(run_id)


def scenario_2_no_prior_insert() -> bool:
    """register_run_start n'a pas tourne (echec infra), register_run_end seul."""
    print("\n--- Scenario 2 : register_run_start absent, register_run_end seul ---")
    run_id = f"test_s5_no_start_{int(time.time())}"
    commit = "b" * 40

    try:
        # 1. S'assurer qu'aucune ligne n'existe.
        delete_row(run_id)
        r = fetch_row(run_id)
        assert r is None, "la ligne ne devrait pas exister au depart"
        print("  [1/2] aucune ligne prealable (simulation echec register_run_start)")

        # 2. register_run_end simule avec UPSERT.
        details = json.dumps({"note": "test s5 end-only"})
        psql(SQL_REGISTER_END.format(
            run_id=run_id, commit_hash=commit, status="failed",
            bronze=0, silver=0, gold=0, details_json=details,
        ))
        r = fetch_row(run_id)
        assert r is not None, (
            "la ligne aurait du etre creee par register_run_end "
            "(UPSERT absent ou defectueux)"
        )
        assert r["status"] == "failed", f"status attendu 'failed', vu {r['status']}"
        assert r["has_started"], "started_at doit etre rempli (par INSERT)"
        assert r["has_finished"], "finished_at doit etre rempli"
        assert r["commit_hash"] == commit, "commit_hash doit etre rempli par l'INSERT"
        print(f"  [2/2] apres register_run_end  : status={r['status']}, row cree, commit_hash={r['commit_hash'][:8]}...")
        print("  [OK] Scenario 2 : l'UPSERT a bien cree la ligne sans register_run_start prealable.")
        return True
    except AssertionError as exc:
        print(f"  [ECHEC] {exc}")
        return False
    finally:
        delete_row(run_id)


def main() -> int:
    print("=" * 70)
    print("Test de robustesse audit_runs (point de vigilance S5)")
    print("=" * 70)

    # Pre-check : stack up et DDL en place.
    try:
        ensure_table()
    except Exception as exc:
        print(f"[ERREUR TECH] impossible de preparer audit_runs : {exc}",
              file=sys.stderr)
        print("             verifier que `make up` a bien ete execute.",
              file=sys.stderr)
        return 2

    ok1 = scenario_1_classic_failure()
    ok2 = scenario_2_no_prior_insert()

    print("\n" + "=" * 70)
    if ok1 and ok2:
        print("RESULTAT GLOBAL : les deux scenarios reussissent. audit_runs")
        print("                  est bien ecrite en cas d'echec (S5 OK).")
        return 0
    print(f"RESULTAT GLOBAL : regression. scenario_1={ok1}, scenario_2={ok2}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
