# =====================================================================
# Nom : tests/test_kpi_metier_values.py
# Rôle : Test de réconciliation : compare les KPI métier servis par Superset au calcul direct sur les Parquet Gold.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make test-kpi-values
# =====================================================================

"""Reconciliation des KPI metier (S6, point de vigilance).

Verifie le point de vigilance S6 :

    "Verifier que les KPI calcules dans Superset correspondent aux
     valeurs attendues sur les donnees propres."

Strategie : comparer, pour chaque KPI metier affiche par le dashboard
"KPI metier", deux sources de verite **indépendantes** :

  A. Ground truth : calcul direct sur les **Parquet Gold dans MinIO**
     via pyarrow.fs.S3FileSystem. Ne passe ni par PostgreSQL ni par
     Superset. C'est l'etat reel de la couche Gold.

  B. Superset : valeur effectivement servie par le chart, recuperee
     via l'endpoint ``GET /api/v1/chart/<id>/data/``. C'est ce que
     l'utilisateur voit sur le dashboard.

Si A ~ B (tolerance flottante), la chaine
Gold Parquet -> gold.fact_transactions (Postgres) -> Superset est
fiable. Si A != B, le KPI est corrompu quelque part.

Les KPI compares :
  * CA total                 : SUM(revenue)
  * Nombre de transactions   : SUM(nb_orders)
  * Nombre de categories top : len(GROUP BY category LIMIT 10)
  * Nombre de points temporels : len(GROUP BY DATE_TRUNC('month', date))

Pre-requis :
  - Stack up (MinIO, PostgreSQL, Superset accessibles)
  - ``make export-gold`` execute au moins une fois (gold.fact_transactions
    peuple) et ``make setup-superset-kpi`` execute (charts Superset
    crees)

Le script tourne depuis l'hote. Il delegue le calcul Gold Parquet au
scheduler (qui a pyarrow + acces MinIO via nom docker-compose) via
``docker exec``, puis interroge Superset sur localhost:8088.

Code retour :
    0  ground truth == Superset (tolerance acceptee)
    1  divergence detectee (KPI corrompu)
    2  erreur technique (stack non demarree, dataset absent, ...)
"""

from __future__ import annotations

import json
import logging
import math
import subprocess
import sys

import requests


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("test_kpi_metier_values")


SUPERSET_URL = "http://localhost:8088"
SCHEDULER = "lakehouse_airflow_scheduler"

# Noms des charts cibles (tels que crees par setup_superset_kpi_metier.py)
CHART_CA = "CA total"
CHART_NB = "Nombre de transactions"
CHART_CATEGORIE = "CA par categorie"
CHART_EVOLUTION = "Evolution du CA"

# Tolerance flottante pour comparer les sommes de revenue. La discretisation
# en Parquet vs Postgres peut introduire des micro-ecarts (roundtrip de
# types DOUBLE/decimal). 1 EUR sur 270 M EUR est negligeable.
TOLERANCE_ABS = 1.0
TOLERANCE_REL = 1e-6


# ---------------------------------------------------------------------------
# Ground truth : calcul direct sur Gold Parquet via pyarrow.fs.S3FileSystem
# execute DANS le conteneur scheduler (pyarrow + acces MinIO disponibles).
# ---------------------------------------------------------------------------

GROUND_TRUTH_SCRIPT = r"""
import json, os
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pyarrow.compute as pc

s3 = pafs.S3FileSystem(
    endpoint_override=os.environ.get("S3_ENDPOINT", "http://minio:9000").replace("http://", ""),
    access_key=os.environ["MINIO_ROOT_USER"],
    secret_key=os.environ["MINIO_ROOT_PASSWORD"],
    scheme="http",
    allow_bucket_creation=False,
)

dataset = pq.ParquetDataset("lakehouse/gold/fact_transactions", filesystem=s3)
table = dataset.read(columns=["date", "category", "revenue", "nb_orders"])

ca = pc.sum(table["revenue"]).as_py()
nb = pc.sum(table["nb_orders"]).as_py()

# Categories distinctes
cats = pc.unique(table["category"]).to_pylist()
cats = [c for c in cats if c is not None]

# Mois distincts (tronque a AAAA-MM)
dates = table["date"].to_pylist()
months = sorted({(d.year, d.month) for d in dates if d is not None})

print(json.dumps({
    "ca_total": float(ca) if ca is not None else 0.0,
    "nb_transactions": int(nb) if nb is not None else 0,
    "nb_categories_distinctes": len(cats),
    "nb_mois_distincts": len(months),
    "nb_lignes_fact": table.num_rows,
}))
"""


def compute_ground_truth() -> dict:
    """Execute le script pyarrow dans le scheduler, retourne le JSON."""
    cmd = [
        "docker", "exec",
        "-e", "MINIO_ROOT_USER=minioadmin",
        "-e", "MINIO_ROOT_PASSWORD=minioadmin",
        "-e", "S3_ENDPOINT=http://minio:9000",
        SCHEDULER,
        "python", "-c", GROUND_TRUTH_SCRIPT,
    ]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
    if r.returncode != 0:
        raise RuntimeError(
            f"Calcul Gold Parquet echoue (exit {r.returncode}) : {r.stderr[-500:]}"
        )
    return json.loads(r.stdout.strip())


# ---------------------------------------------------------------------------
# Superset : valeurs servies par les charts via l'API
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


def fetch_superset_kpi(s: requests.Session) -> dict:
    r = s.get(f"{SUPERSET_URL}/api/v1/chart/", timeout=30)
    r.raise_for_status()
    charts = {c["slice_name"]: c["id"] for c in r.json()["result"]}
    out: dict[str, float | int] = {}
    for name, cid in charts.items():
        if name not in (CHART_CA, CHART_NB, CHART_CATEGORIE, CHART_EVOLUTION):
            continue
        rr = s.get(f"{SUPERSET_URL}/api/v1/chart/{cid}/data/", timeout=60)
        rr.raise_for_status()
        data = rr.json()["result"][0]["data"]
        if name == CHART_CA and data:
            out["ca_total"] = float(data[0].get("CA") or 0.0)
        elif name == CHART_NB and data:
            out["nb_transactions"] = int(data[0].get("Transactions") or 0)
        elif name == CHART_CATEGORIE:
            out["nb_categories_top"] = len(data)
        elif name == CHART_EVOLUTION:
            out["nb_mois_distincts"] = len(data)
    return out


# ---------------------------------------------------------------------------
# Comparaison
# ---------------------------------------------------------------------------

def _approx_equal(a: float, b: float) -> bool:
    """Egalite approximative avec tolerance absolue + relative."""
    if a == b:
        return True
    return math.isclose(a, b, abs_tol=TOLERANCE_ABS, rel_tol=TOLERANCE_REL)


def reconcile(gt: dict, ss: dict) -> tuple[bool, list[str]]:
    errs: list[str] = []

    if not _approx_equal(ss["ca_total"], gt["ca_total"]):
        errs.append(
            f"CA total : Superset={ss['ca_total']:.2f} "
            f"vs GroundTruth={gt['ca_total']:.2f} (diff > tolerance)"
        )
    if ss["nb_transactions"] != gt["nb_transactions"]:
        errs.append(
            f"Nb transactions : Superset={ss['nb_transactions']} "
            f"vs GroundTruth={gt['nb_transactions']}"
        )

    # Pour le top 10 categories : Superset retourne au plus 10 lignes,
    # ground truth compte les categories distinctes (probablement >= 10).
    # On verifie seulement que Superset remonte bien min(nb_cats, 10).
    expected_cats = min(gt["nb_categories_distinctes"], 10)
    if ss["nb_categories_top"] != expected_cats:
        errs.append(
            f"Nb categories top : Superset={ss['nb_categories_top']} "
            f"vs attendu min(nb_cats_distinctes, 10)={expected_cats} "
            f"(nb_cats_distinctes={gt['nb_categories_distinctes']})"
        )

    if ss["nb_mois_distincts"] != gt["nb_mois_distincts"]:
        errs.append(
            f"Nb mois distincts : Superset={ss['nb_mois_distincts']} "
            f"vs GroundTruth={gt['nb_mois_distincts']}"
        )

    return len(errs) == 0, errs


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    print("=" * 70)
    print("Reconciliation KPI metier : Superset vs Gold Parquet direct")
    print("=" * 70)

    # 1. Ground truth depuis Gold Parquet (MinIO) via pyarrow
    log.info("Calcul du ground truth depuis s3a://lakehouse/gold/fact_transactions ...")
    try:
        gt = compute_ground_truth()
    except Exception as exc:
        log.error("Ground truth indisponible : %s", exc)
        return 2
    log.info(
        "Ground truth : CA=%.2f, nb=%d, nb_cats_distinctes=%d, nb_mois=%d, nb_lignes_fact=%d",
        gt["ca_total"], gt["nb_transactions"],
        gt["nb_categories_distinctes"], gt["nb_mois_distincts"],
        gt["nb_lignes_fact"],
    )

    # 2. Valeurs servies par Superset
    log.info("Recuperation des valeurs servies par Superset ...")
    try:
        s = superset_session()
        ss = fetch_superset_kpi(s)
    except Exception as exc:
        log.error("Superset indisponible : %s", exc)
        return 2
    missing = [k for k in ("ca_total", "nb_transactions",
                            "nb_categories_top", "nb_mois_distincts")
               if k not in ss]
    if missing:
        log.error("Charts Superset manquants : %s. "
                  "Relancer `make setup-superset-kpi`.", missing)
        return 2
    log.info(
        "Superset    : CA=%.2f, nb=%d, nb_cats_top=%d, nb_mois=%d",
        ss["ca_total"], ss["nb_transactions"],
        ss["nb_categories_top"], ss["nb_mois_distincts"],
    )

    # 3. Comparaison
    ok, errs = reconcile(gt, ss)
    print("\n" + "=" * 70)
    if ok:
        print("RESULTAT : OK. Les KPI Superset correspondent aux valeurs")
        print("           attendues calculees directement sur les Parquet Gold.")
        print(f"  CA total              : {ss['ca_total']:,.2f} EUR")
        print(f"  Nombre de transactions : {ss['nb_transactions']:,}")
        print(f"  Nombre de categories (top){ss['nb_categories_top']:>5}"
              f"   (sur {gt['nb_categories_distinctes']} distinctes)")
        print(f"  Nombre de mois distincts : {ss['nb_mois_distincts']}")
        return 0
    print("RESULTAT : DIVERGENCE")
    for e in errs:
        print(f"  [x] {e}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
