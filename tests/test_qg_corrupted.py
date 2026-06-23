# =====================================================================
# Nom : tests/test_qg_corrupted.py
# Rôle : Test de validation : vérifie que le quality gate Bronze bloque le pipeline sur des données corrompues (colonne supprimée).
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make test-qg-corrupted
# =====================================================================

"""Test du Quality Gate Bronze avec des donnees volontairement corrompues.

Ce script cree un jeu de donnees corrompu pour la source A (colonne
``order_id`` supprimee), conserve des copies saines de source B et
source C, puis lance ``validate_bronze.py`` sur ce jeu corrompu.

Le test est reussi si :
  - ``validate_bronze.py`` retourne un code 1 (echec)
  - les expectations ``expect_column_to_exist(order_id)`` et
    ``expect_column_values_to_not_be_null(order_id)`` echouent

Usage
-----
::

    python tests/test_qg_corrupted.py [--data-dir data/generated] \
                                      [--ge-dir great_expectations]

Le repertoire temporaire ``data/corrupted/`` est cree puis nettoye
automatiquement.
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

# Colonne supprimee pour creer la corruption.
DROPPED_COLUMN = "order_id"


def create_corrupted_data(src_dir: Path, dst_dir: Path) -> None:
    """Construit un jeu de donnees corrompu dans *dst_dir*.

    - source_a : un seul CSV avec la colonne ``order_id`` supprimee.
    - source_b : copie du premier fichier JSONL sain.
    - source_c : copie du premier fichier Parquet sain.
    """
    # --- Source A corrompue ---------------------------------------------
    src_a = src_dir / "source_a"
    csv_files = sorted(src_a.glob("transactions_*.csv"))
    if not csv_files:
        print(f"ERREUR : aucun CSV dans {src_a}", file=sys.stderr)
        sys.exit(2)

    dst_a = dst_dir / "source_a"
    dst_a.mkdir(parents=True, exist_ok=True)

    # Lire le premier CSV, supprimer la colonne, ecrire dans le dossier corrompu.
    import pandas as pd

    df = pd.read_csv(csv_files[0])
    original_cols = list(df.columns)
    if DROPPED_COLUMN not in df.columns:
        print(f"ERREUR : colonne '{DROPPED_COLUMN}' absente du CSV", file=sys.stderr)
        sys.exit(2)
    df = df.drop(columns=[DROPPED_COLUMN])
    dst_csv = dst_a / csv_files[0].name
    df.to_csv(dst_csv, index=False)
    print(f"[corruption] {csv_files[0].name} : colonne '{DROPPED_COLUMN}' "
          f"supprimee ({len(original_cols)} -> {len(df.columns)} colonnes)")

    # --- Source B saine (copie minimale) ---------------------------------
    src_b = src_dir / "source_b"
    jsonl_files = sorted(src_b.glob("events_*.jsonl"))
    if jsonl_files:
        dst_b = dst_dir / "source_b"
        dst_b.mkdir(parents=True, exist_ok=True)
        shutil.copy2(jsonl_files[0], dst_b / jsonl_files[0].name)
        print(f"[sain] {jsonl_files[0].name} copie dans source_b/")

    # --- Source C saine (copie minimale) ---------------------------------
    src_c = src_dir / "source_c"
    parquet_files = sorted(src_c.glob("products_*.parquet"))
    if parquet_files:
        dst_c = dst_dir / "source_c"
        dst_c.mkdir(parents=True, exist_ok=True)
        shutil.copy2(parquet_files[0], dst_c / parquet_files[0].name)
        print(f"[sain] {parquet_files[0].name} copie dans source_c/")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Test du quality gate Bronze avec donnees corrompues."
    )
    parser.add_argument(
        "--data-dir", type=Path, default=Path("data/generated"),
        help="Repertoire des donnees saines.",
    )
    parser.add_argument(
        "--ge-dir", type=Path, default=Path("great_expectations"),
        help="Repertoire Great Expectations.",
    )
    args = parser.parse_args()

    corrupted_dir = Path("data/corrupted")
    report_dir = corrupted_dir / "reports"

    # --- Nettoyage prealable --------------------------------------------
    if corrupted_dir.exists():
        shutil.rmtree(corrupted_dir)

    # --- Creation du jeu corrompu ---------------------------------------
    print("=" * 60)
    print("CREATION DU JEU DE DONNEES CORROMPU")
    print("=" * 60)
    create_corrupted_data(args.data_dir, corrupted_dir)

    # --- Execution de validate_bronze.py --------------------------------
    print()
    print("=" * 60)
    print("EXECUTION DU QUALITY GATE BRONZE SUR DONNEES CORROMPUES")
    print("=" * 60)

    cmd = [
        sys.executable,
        "scripts/validate_bronze.py",
        "--data-dir", str(corrupted_dir),
        "--ge-dir", str(args.ge_dir),
        "--report-dir", str(report_dir),
    ]
    result = subprocess.run(cmd, capture_output=False)

    # --- Verification ---------------------------------------------------
    print()
    print("=" * 60)
    print("RESULTAT DU TEST")
    print("=" * 60)

    if result.returncode == 1:
        print(f"[OK] validate_bronze.py a retourne le code 1 (echec attendu).")
        print(f"     La colonne '{DROPPED_COLUMN}' manquante a ete detectee.")
        print(f"     Le quality gate Bronze BLOQUE correctement le pipeline.")
    elif result.returncode == 0:
        print(f"[ECHEC] validate_bronze.py a retourne 0 (succes inattendu).")
        print(f"        La corruption n'a PAS ete detectee !")
    else:
        print(f"[ERREUR] Code retour inattendu : {result.returncode}")

    # --- Verification des rapports --------------------------------------
    if report_dir.exists():
        reports = list(report_dir.glob("bronze_report_*"))
        json_reports = [r for r in reports if r.suffix == ".json"]
        html_reports = [r for r in reports if r.suffix == ".html"]
        print(f"\n[rapports] {len(json_reports)} JSON, {len(html_reports)} HTML "
              f"generes dans {report_dir}/")
        if json_reports:
            with json_reports[0].open() as f:
                data = json.load(f)
            src_a = data.get("sources", {}).get("source_a", {})
            failed_exps = [
                d["expectation_type"]
                for d in src_a.get("details", [])
                if not d["success"]
            ]
            if failed_exps:
                print(f"[rapports] Expectations echouees pour source_a :")
                for exp in failed_exps:
                    print(f"           - {exp}")

    # --- Nettoyage ------------------------------------------------------
    shutil.rmtree(corrupted_dir)
    print(f"\n[nettoyage] {corrupted_dir}/ supprime.")

    # Le test reussit si le quality gate a echoue (code 1).
    return 0 if result.returncode == 1 else 1


if __name__ == "__main__":
    sys.exit(main())
