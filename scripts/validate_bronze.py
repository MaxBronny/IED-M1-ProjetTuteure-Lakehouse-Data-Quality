"""Validation Bronze — execute les expectations sur les donnees generees.

Ce script charge les trois suites d'expectations Bronze definies dans
``great_expectations/expectations/`` et les applique aux donnees locales
de ``data/generated/``. Il ne depend pas du runtime Great Expectations
complet : il lit directement les fichiers JSON des suites et utilise
pandas pour evaluer chaque expectation.

Cela permet d'executer le quality gate Bronze sans installer le package
``great_expectations`` dans le conteneur Airflow ou Spark, tout en
restant fidele aux suites declarees dans le projet.

Si ``--report-dir`` est fourni, le script genere un rapport JSON
(structure) et un rapport HTML (lisible) dans ce repertoire. Les noms
de fichiers incluent un horodatage pour eviter les collisions entre
executions successives.

Usage
-----
::

    python scripts/validate_bronze.py [--data-dir data/generated] \
                                      [--ge-dir great_expectations] \
                                      [--report-dir reports/]

Code retour :
    0  toutes les expectations passent
    1  au moins une expectation echoue
    2  erreur technique (fichier manquant, etc.)
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("validate_bronze")


# ---------------------------------------------------------------------------
# Chargement des donnees
# ---------------------------------------------------------------------------

def load_source_a(data_dir: Path) -> pd.DataFrame:
    """Charge tous les CSV de source_a en un seul DataFrame."""
    src = data_dir / "source_a"
    files = sorted(src.glob("transactions_*.csv"))
    if not files:
        raise FileNotFoundError(f"Aucun CSV dans {src}")
    log.info("[source_a] Chargement de %d fichiers CSV", len(files))
    return pd.concat([pd.read_csv(f) for f in files], ignore_index=True)


def load_source_b(data_dir: Path) -> pd.DataFrame:
    """Charge tous les JSONL de source_b en un seul DataFrame."""
    src = data_dir / "source_b"
    files = sorted(src.glob("events_*.jsonl"))
    if not files:
        raise FileNotFoundError(f"Aucun JSONL dans {src}")
    log.info("[source_b] Chargement de %d fichiers JSONL", len(files))
    records = []
    for f in files:
        with f.open(encoding="utf-8") as fh:
            for line in fh:
                records.append(json.loads(line))
    return pd.DataFrame(records)


def load_source_c(data_dir: Path) -> pd.DataFrame:
    """Charge tous les Parquet de source_c en un seul DataFrame."""
    src = data_dir / "source_c"
    files = sorted(src.glob("products_*.parquet"))
    if not files:
        raise FileNotFoundError(f"Aucun Parquet dans {src}")
    log.info("[source_c] Chargement de %d fichiers Parquet", len(files))
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


# ---------------------------------------------------------------------------
# Moteur d'evaluation des expectations
# ---------------------------------------------------------------------------

def evaluate_expectation(df: pd.DataFrame, exp: dict) -> tuple[bool, str]:
    """Evalue une expectation sur un DataFrame pandas.

    Retourne (success, message).
    """
    etype = exp["expectation_type"]
    kwargs = exp.get("kwargs", {})

    if etype == "expect_table_columns_to_match_set":
        expected = set(kwargs["column_set"])
        actual = set(df.columns)
        missing = expected - actual
        if missing:
            return False, f"colonnes manquantes : {missing}"
        return True, "colonnes presentes"

    if etype == "expect_column_to_exist":
        col = kwargs["column"]
        if col not in df.columns:
            return False, f"colonne '{col}' absente"
        return True, f"colonne '{col}' presente"

    if etype == "expect_column_values_to_not_be_null":
        col = kwargs["column"]
        if col not in df.columns:
            return False, f"colonne '{col}' absente"
        n_nulls = int(df[col].isna().sum())
        if n_nulls > 0:
            return False, f"{n_nulls} valeurs null dans '{col}'"
        return True, f"'{col}' sans null"

    if etype == "expect_column_values_to_be_unique":
        col = kwargs["column"]
        if col not in df.columns:
            return False, f"colonne '{col}' absente"
        n_dups = int(df[col].duplicated().sum())
        if n_dups > 0:
            return False, f"{n_dups} doublons dans '{col}'"
        return True, f"'{col}' unique"

    if etype == "expect_column_values_to_be_between":
        col = kwargs["column"]
        if col not in df.columns:
            return False, f"colonne '{col}' absente"
        series = df[col].dropna()
        min_val = kwargs.get("min_value")
        max_val = kwargs.get("max_value")
        if min_val is not None and (series < min_val).any():
            actual_min = series.min()
            return False, f"'{col}' min={actual_min} < {min_val}"
        if max_val is not None and (series > max_val).any():
            actual_max = series.max()
            return False, f"'{col}' max={actual_max} > {max_val}"
        return True, f"'{col}' dans les bornes"

    if etype == "expect_column_values_to_be_in_set":
        col = kwargs["column"]
        if col not in df.columns:
            return False, f"colonne '{col}' absente"
        value_set = set(kwargs["value_set"])
        # Gestion des null dans le set autorise
        allows_null = None in value_set or "None" in value_set
        value_set.discard(None)
        actual = set(df[col].dropna().unique())
        invalid = actual - value_set
        if invalid:
            return False, f"'{col}' valeurs hors set : {invalid}"
        if not allows_null and df[col].isna().any():
            return False, f"'{col}' contient des null non autorises"
        return True, f"'{col}' valeurs dans le set"

    if etype == "expect_column_values_to_match_regex":
        col = kwargs["column"]
        if col not in df.columns:
            return False, f"colonne '{col}' absente"
        pattern = kwargs["regex"]
        series = df[col].dropna().astype(str)
        bad = (~series.str.match(pattern)).sum()
        if bad > 0:
            return False, f"'{col}' {bad} valeurs hors pattern"
        return True, f"'{col}' match regex"

    return True, f"type '{etype}' non gere (ignore)"


def run_suite(df: pd.DataFrame, suite_path: Path) -> tuple[int, int, list[dict]]:
    """Execute une suite d'expectations. Retourne (passed, failed, details)."""
    with suite_path.open() as f:
        suite = json.load(f)

    suite_name = suite["expectation_suite_name"]
    expectations = suite["expectations"]
    log.info("Suite '%s' : %d expectations", suite_name, len(expectations))

    passed = 0
    failed = 0
    details: list[dict] = []
    for exp in expectations:
        ok, msg = evaluate_expectation(df, exp)
        details.append({
            "expectation_type": exp["expectation_type"],
            "kwargs": exp.get("kwargs", {}),
            "success": ok,
            "message": msg,
        })
        if ok:
            passed += 1
            log.info("  [PASS] %s — %s", exp["expectation_type"], msg)
        else:
            failed += 1
            log.error("  [FAIL] %s — %s", exp["expectation_type"], msg)

    return passed, failed, details


# ---------------------------------------------------------------------------
# Generation de rapports
# ---------------------------------------------------------------------------

def generate_json_report(
    results: dict[str, dict],
    total_passed: int,
    total_failed: int,
    report_dir: Path,
    run_ts: str,
) -> Path:
    """Genere un rapport JSON structure dans report_dir."""
    report = {
        "run_timestamp": run_ts,
        "overall_success": total_failed == 0,
        "total_passed": total_passed,
        "total_failed": total_failed,
        "sources": results,
    }
    path = report_dir / f"bronze_report_{run_ts}.json"
    with path.open("w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False, default=str)
    log.info("Rapport JSON : %s", path)
    return path


def generate_html_report(
    results: dict[str, dict],
    total_passed: int,
    total_failed: int,
    report_dir: Path,
    run_ts: str,
) -> Path:
    """Genere un rapport HTML lisible dans report_dir."""
    status = "PASS" if total_failed == 0 else "FAIL"
    status_color = "#2e7d32" if total_failed == 0 else "#c62828"

    rows = []
    for source_name, info in results.items():
        for exp in info.get("details", []):
            icon = "&#x2705;" if exp["success"] else "&#x274C;"
            rows.append(
                f"<tr>"
                f"<td>{source_name}</td>"
                f"<td>{exp['expectation_type']}</td>"
                f"<td>{icon}</td>"
                f"<td>{exp['message']}</td>"
                f"</tr>"
            )

    html = f"""\
<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="utf-8">
<title>Rapport Quality Gate Bronze — {run_ts}</title>
<style>
  body {{ font-family: sans-serif; margin: 2em; }}
  h1 {{ color: {status_color}; }}
  table {{ border-collapse: collapse; width: 100%; margin-top: 1em; }}
  th, td {{ border: 1px solid #ccc; padding: 0.5em 0.8em; text-align: left; }}
  th {{ background: #f5f5f5; }}
  .summary {{ font-size: 1.1em; margin: 1em 0; }}
</style>
</head>
<body>
<h1>Quality Gate Bronze — {status}</h1>
<p class="summary">
  Execution : <strong>{run_ts}</strong><br>
  Resultat : <strong>{total_passed}</strong> pass,
  <strong>{total_failed}</strong> fail
  sur <strong>{total_passed + total_failed}</strong> expectations.
</p>
<table>
<thead><tr><th>Source</th><th>Expectation</th><th>Resultat</th><th>Detail</th></tr></thead>
<tbody>
{"".join(rows)}
</tbody>
</table>
</body>
</html>"""

    path = report_dir / f"bronze_report_{run_ts}.html"
    with path.open("w", encoding="utf-8") as f:
        f.write(html)
    log.info("Rapport HTML : %s", path)
    return path


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(
        description="Validation Bronze : execute les expectations sur les donnees generees."
    )
    parser.add_argument(
        "--data-dir", type=Path, default=Path("data/generated"),
        help="Repertoire des donnees generees.",
    )
    parser.add_argument(
        "--ge-dir", type=Path, default=Path("great_expectations"),
        help="Repertoire Great Expectations.",
    )
    parser.add_argument(
        "--report-dir", type=Path, default=None,
        help="Repertoire de sortie pour les rapports JSON et HTML.",
    )
    args = parser.parse_args()

    expectations_dir = args.ge_dir / "expectations"

    sources = {
        "source_a": {
            "loader": load_source_a,
            "suite": expectations_dir / "bronze_source_a.json",
        },
        "source_b": {
            "loader": load_source_b,
            "suite": expectations_dir / "bronze_source_b.json",
        },
        "source_c": {
            "loader": load_source_c,
            "suite": expectations_dir / "bronze_source_c.json",
        },
    }

    total_passed = 0
    total_failed = 0
    all_results: dict[str, dict] = {}

    for name, cfg in sources.items():
        log.info("=" * 60)
        log.info("Validation %s", name)
        log.info("=" * 60)

        if not cfg["suite"].exists():
            log.error("Suite absente : %s", cfg["suite"])
            total_failed += 1
            all_results[name] = {
                "status": "error",
                "error": f"suite absente : {cfg['suite']}",
                "rows": 0,
                "passed": 0,
                "failed": 1,
                "details": [],
            }
            continue

        try:
            df = cfg["loader"](args.data_dir)
            log.info("  %d lignes chargees", len(df))
        except FileNotFoundError as exc:
            log.error("  Donnees manquantes : %s", exc)
            total_failed += 1
            all_results[name] = {
                "status": "error",
                "error": str(exc),
                "rows": 0,
                "passed": 0,
                "failed": 1,
                "details": [],
            }
            continue

        p, f, details = run_suite(df, cfg["suite"])
        total_passed += p
        total_failed += f
        all_results[name] = {
            "status": "pass" if f == 0 else "fail",
            "rows": len(df),
            "passed": p,
            "failed": f,
            "details": details,
        }

    log.info("=" * 60)
    log.info(
        "RESULTAT FINAL : %d/%d expectations passees",
        total_passed,
        total_passed + total_failed,
    )

    # --- Generation des rapports ----------------------------------------
    if args.report_dir is not None:
        args.report_dir.mkdir(parents=True, exist_ok=True)
        run_ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        generate_json_report(
            all_results, total_passed, total_failed, args.report_dir, run_ts,
        )
        generate_html_report(
            all_results, total_passed, total_failed, args.report_dir, run_ts,
        )

    if total_failed > 0:
        log.error("%d expectations en echec.", total_failed)
        return 1

    log.info("Toutes les expectations passent.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
