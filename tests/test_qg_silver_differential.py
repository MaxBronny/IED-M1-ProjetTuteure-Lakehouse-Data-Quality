# =====================================================================
# Nom : tests/test_qg_silver_differential.py
# Rôle : Test de validation : prouve qu'une clé étrangère orpheline passe Bronze mais est bloquée par le quality gate Silver.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make test-qg-silver-differential
# =====================================================================

"""Test differentiel Quality Gate Bronze vs Silver.

But pedagogique : prouver qu'une corruption introduite en Bronze peut
passer le quality gate Bronze (qui ne couvre pas la coherence
referentielle inter-sources) tout en etant bloquee par le quality gate
Silver (qui, lui, verifie que tout product_id de source_a / source_b
existe bien dans le referentiel produits source_c).

Scenario : on ajoute une transaction dont le ``product_id`` est un
identifiant fictif (``ghost_product_xxx``) absent du catalogue
source_c. Bronze accepte (les expectations Bronze portent sur le
schema, la non-nullite, les bornes et les enums, mais pas sur
l'integrite referentielle). Silver refuse (la suite silver_source_a
porte une expectation ``expect_column_values_to_be_in_set`` resolue
dynamiquement vers source_c.product_id).

Ce test n'a besoin ni de Spark, ni de MinIO, ni d'Airflow : il execute
les expectations directement en memoire avec le moteur du projet, sur
un mini jeu de donnees synthetique. Il est conçu pour etre execute en
local et fournir une preuve reproductible du comportement attendu.

Usage
-----
::

    python tests/test_qg_silver_differential.py

Code retour :
    0  comportement attendu observe (Bronze passe, Silver bloque)
    1  comportement inattendu (regression detectee)
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

# Reuse the project's evaluation engine to stay faithful to runtime semantics.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from validate_bronze import evaluate_expectation  # type: ignore
from validate_silver import resolve_references  # type: ignore


GE_DIR = ROOT / "great_expectations" / "expectations"

GHOST_PRODUCT = "ghost_product_does_not_exist"


# ---------------------------------------------------------------------------
# Mini jeux de donnees synthetiques
# ---------------------------------------------------------------------------

def build_source_c() -> pd.DataFrame:
    """Catalogue produits Silver minimal : 3 produits valides."""
    return pd.DataFrame(
        {
            "product_id": ["p_001", "p_002", "p_003"],
            "product_category_name": ["livres", "musique", "jouets"],
            "category_name_english": ["books", "music", "toys"],
            "product_name_lenght": [10.0, 12.0, 8.0],
            "product_description_lenght": [100.0, 120.0, 80.0],
            "product_photos_qty": [1.0, 2.0, 3.0],
            "product_weight_g": [200.0, 300.0, 150.0],
            "product_length_cm": [20.0, 25.0, 15.0],
            "product_height_cm": [5.0, 6.0, 4.0],
            "product_width_cm": [15.0, 18.0, 12.0],
            "unit_price": [10.0, 20.0, 5.0],
            "valid_from": pd.to_datetime(["2026-01-01"] * 3),
            "valid_to": [pd.NaT, pd.NaT, pd.NaT],
            "year": [2026, 2026, 2026],
            "month": [1, 1, 1],
        }
    )


def build_source_a_corrupted() -> pd.DataFrame:
    """Transactions Silver : 2 lignes valides + 1 ligne avec product_id orphelin."""
    return pd.DataFrame(
        {
            "order_id": ["o_001", "o_002", "o_003"],
            "customer_id": ["c_001", "c_002", "c_003"],
            "customer_city": ["sao paulo", "rio", "curitiba"],
            "customer_state": ["SP", "RJ", "PR"],
            "order_purchase_timestamp": pd.to_datetime(
                ["2026-04-15 10:00:00", "2026-04-15 11:00:00",
                 "2026-04-15 12:00:00"]
            ),
            "product_id": ["p_001", "p_002", GHOST_PRODUCT],
            "price": [10.0, 20.0, 30.0],
            "freight_value": [1.0, 2.0, 3.0],
            "payment_type": ["credit_card", "boleto", "credit_card"],
            "payment_value": [11.0, 22.0, 33.0],
            "year": [2026, 2026, 2026],
            "month": [4, 4, 4],
            "day": [15, 15, 15],
        }
    )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _load_suite(name: str) -> dict:
    with (GE_DIR / f"{name}.json").open() as f:
        return json.load(f)


def _evaluate_suite(df: pd.DataFrame, suite: dict) -> tuple[int, int, list[dict]]:
    """Retourne (passed, critical_failed, details)."""
    passed = 0
    failed = 0
    details: list[dict] = []
    for exp in suite["expectations"]:
        ok, msg = evaluate_expectation(df, exp)
        sev = (exp.get("meta") or {}).get("severity", "critical")
        is_critical = sev != "warning"
        details.append({
            "expectation": exp["expectation_type"],
            "kwargs_keys": list(exp.get("kwargs", {}).keys()),
            "severity": sev,
            "ok": ok,
            "message": msg,
        })
        if ok:
            passed += 1
        elif is_critical:
            failed += 1
    return passed, failed, details


# ---------------------------------------------------------------------------
# Scenario
# ---------------------------------------------------------------------------

def main() -> int:
    print("=" * 70)
    print("Test differentiel Bronze vs Silver - injection product_id orphelin")
    print("=" * 70)

    df_c = build_source_c()
    df_a = build_source_a_corrupted()

    print(f"\nSource C (catalogue) : {len(df_c)} produits "
          f"({sorted(df_c['product_id'].tolist())})")
    print(f"Source A (transactions) : {len(df_a)} lignes, dont une avec "
          f"product_id = '{GHOST_PRODUCT}' (absent du catalogue)")

    # -----------------------------------------------------------------------
    # 1. Quality Gate Bronze sur source_a
    # -----------------------------------------------------------------------
    print("\n--- Quality Gate Bronze (source_a) ---")
    bronze_suite_a = _load_suite("bronze_source_a")
    # Le bronze ne connait pas year/month/day : on passe une vue compatible.
    bronze_view = df_a.drop(columns=["year", "month", "day"])
    p_b, f_b, det_b = _evaluate_suite(bronze_view, bronze_suite_a)
    print(f"Bronze : {p_b} pass, {f_b} critical fail")
    if f_b > 0:
        for d in det_b:
            if not d["ok"] and d["severity"] != "warning":
                print(f"  [FAIL Bronze] {d['expectation']} - {d['message']}")

    # -----------------------------------------------------------------------
    # 2. Quality Gate Silver sur source_a (avec FK resolue depuis source_c)
    # -----------------------------------------------------------------------
    print("\n--- Quality Gate Silver (source_a) ---")
    silver_suite_a = _load_suite("silver_source_a")
    frames = {"source_c": df_c, "source_a": df_a}
    resolved = resolve_references(silver_suite_a, frames)
    p_s, f_s, det_s = _evaluate_suite(df_a, resolved)
    print(f"Silver : {p_s} pass, {f_s} critical fail")
    fk_failed = False
    for d in det_s:
        if not d["ok"] and d["severity"] != "warning":
            print(f"  [FAIL Silver] {d['expectation']} - {d['message']}")
            if d["expectation"] == "expect_column_values_to_be_in_set":
                fk_failed = True

    # -----------------------------------------------------------------------
    # Verdict
    # -----------------------------------------------------------------------
    print("\n" + "=" * 70)
    bronze_passes = (f_b == 0)
    silver_blocks_on_fk = (f_s > 0 and fk_failed)

    if bronze_passes and silver_blocks_on_fk:
        print("RESULTAT : comportement attendu observe.")
        print("  - Bronze ACCEPTE la transaction orpheline (pas de FK).")
        print("  - Silver REJETTE la transaction orpheline (FK -> source_c).")
        print("  - Conclusion : la couche Silver ajoute bien une garantie")
        print("    d'integrite referentielle absente du Bronze.")
        return 0

    print("RESULTAT : comportement INATTENDU.")
    print(f"  - Bronze passes : {bronze_passes}")
    print(f"  - Silver bloque sur FK : {silver_blocks_on_fk}")
    print("  Voir details ci-dessus.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
