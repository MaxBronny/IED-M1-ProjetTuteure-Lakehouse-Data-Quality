# =====================================================================
# Nom : scripts/validate_bronze.py
# Rôle : Moteur du quality gate Bronze : évalue les suites Great Expectations sur les sources et produit un rapport JSON/HTML.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make validate-bronze
# =====================================================================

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
import os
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
    """Charge tous les JSONL de source_b en un seul DataFrame.

    Strategie memoire : on utilise ``pyarrow.json.read_json`` fichier
    par fichier plutot que ``pd.read_json``. Le parser natif C++
    d'Arrow et la representation colonnaire reduisent d'un ordre de
    grandeur la memoire consommee face a une liste Python de dicts
    (la version originelle explosait la RAM au-dela de 10 Go sur
    l'integralite du dataset). On concatene ensuite les tables Arrow
    et on ne convertit en pandas qu'a la toute fin, juste pour
    l'evaluation des expectations.

    Le contrat Bronze exige que la colonne ``metadata`` reste
    presente (cf. suite ``bronze_source_b.json``), on ne l'aplatit
    donc pas ici : c'est la responsabilite du job Silver.
    """
    src = data_dir / "source_b"
    files = sorted(src.glob("events_*.jsonl"))
    if not files:
        raise FileNotFoundError(f"Aucun JSONL dans {src}")
    log.info("[source_b] Chargement de %d fichiers JSONL", len(files))

    import pyarrow as pa  # type: ignore
    from pyarrow import json as pa_json  # type: ignore

    tables: list[pa.Table] = []
    for f in files:
        tables.append(pa_json.read_json(f))
    table = pa.concat_tables(tables, promote_options="default")
    # On laisse to_pandas choisir les dtypes par defaut : les
    # expectations ulterieures utilisent des operations pandas
    # classiques (regex, isin) qui restent les plus sures sur des
    # types numpy/object standard.
    return table.to_pandas()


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
        exact_match = bool(kwargs.get("exact_match", False))
        missing = expected - actual
        unexpected = actual - expected
        issues: list[str] = []
        if missing:
            issues.append(f"colonnes manquantes : {sorted(missing)}")
        if exact_match and unexpected:
            issues.append(f"colonnes inattendues : {sorted(unexpected)}")
        if issues:
            return False, " ; ".join(issues)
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

    if etype == "expect_compound_columns_to_be_unique":
        cols = kwargs["column_list"]
        missing = [c for c in cols if c not in df.columns]
        if missing:
            return False, f"colonnes absentes pour cle composite : {missing}"
        n_dups = int(df.duplicated(subset=cols).sum())
        if n_dups > 0:
            return False, f"{n_dups} doublons sur cle composite {cols}"
        return True, f"cle composite {cols} unique"

    if etype == "expect_column_values_to_be_between":
        col = kwargs["column"]
        if col not in df.columns:
            return False, f"colonne '{col}' absente"
        series = df[col].dropna()
        min_val = kwargs.get("min_value")
        max_val = kwargs.get("max_value")

        # Detection du type de comparaison : datetime si la colonne est
        # deja typee datetime ou si l'une des bornes est une chaine
        # parsable en date (cas typique : "2023-04-01"). Sinon numerique.
        def _is_date_str(v):
            if not isinstance(v, str):
                return False
            try:
                pd.Timestamp(v)
                return True
            except (ValueError, TypeError):
                return False

        if pd.api.types.is_datetime64_any_dtype(series) \
                or _is_date_str(min_val) or _is_date_str(max_val):
            cmp_series = pd.to_datetime(series, errors="coerce")
            n_invalid = int(cmp_series.isna().sum())
            # On separe la verification de parseabilite de la verification
            # de fenetre : une fraction de timestamps non parsables ne doit
            # pas masquer une violation de bornes sur les timestamps
            # parsables (cas late_data, fix S8).
            parseable = cmp_series.dropna()
            min_ts = pd.Timestamp(min_val) if min_val is not None else None
            max_ts = pd.Timestamp(max_val) if max_val is not None else None
            n_below = int((parseable < min_ts).sum()) if min_ts is not None else 0
            n_above = int((parseable > max_ts).sum()) if max_ts is not None else 0
            issues_dt: list[str] = []
            if n_invalid > 0:
                issues_dt.append(f"{n_invalid} non parsables en date")
            if n_below > 0:
                actual_min = parseable.min()
                issues_dt.append(f"{n_below} valeurs < {min_val} (min observed: {actual_min})")
            if n_above > 0:
                actual_max = parseable.max()
                issues_dt.append(f"{n_above} valeurs > {max_val} (max observed: {actual_max})")
            if issues_dt:
                return False, f"'{col}' " + " ; ".join(issues_dt)
            return True, f"'{col}' dans la fenetre temporelle"

        # Cas numerique. La coercion explicite signale les valeurs non
        # numeriques comme violation : un type incompatible viole de
        # facto la contrainte de plage qui presuppose une grandeur
        # numerique (capture la corruption invalid_type).
        # Symetrie avec le branchement datetime : on accumule les
        # findings pour exposer la cardinalite des violations
        # (fix S8 outlier : permet d'extraire un compte exploitable
        # depuis les messages des QG).
        coerced = pd.to_numeric(series, errors="coerce")
        n_invalid = int(coerced.isna().sum())
        valid = coerced.dropna()
        n_below = int((valid < min_val).sum()) if min_val is not None else 0
        n_above = int((valid > max_val).sum()) if max_val is not None else 0
        issues_num: list[str] = []
        if n_invalid > 0:
            issues_num.append(f"{n_invalid} valeurs non numeriques")
        if n_below > 0:
            actual_min = valid.min()
            issues_num.append(f"{n_below} valeurs < {min_val} (min observed: {actual_min})")
        if n_above > 0:
            actual_max = valid.max()
            issues_num.append(f"{n_above} valeurs > {max_val} (max observed: {actual_max})")
        if issues_num:
            return False, f"'{col}' " + " ; ".join(issues_num)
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


def _severity(exp: dict) -> str:
    """Severite d'une expectation : 'critical' (bloquant) par defaut, ou 'warning'."""
    sev = (exp.get("meta") or {}).get("severity", "critical")
    return "warning" if sev == "warning" else "critical"


def run_suite(df: pd.DataFrame, suite_path: Path) -> tuple[int, int, int, list[dict]]:
    """Execute une suite d'expectations.

    Retourne (passed, critical_failed, warning_failed, details).
    """
    with suite_path.open() as f:
        suite = json.load(f)

    suite_name = suite["expectation_suite_name"]
    expectations = suite["expectations"]
    log.info("Suite '%s' : %d expectations", suite_name, len(expectations))

    passed = 0
    critical_failed = 0
    warning_failed = 0
    details: list[dict] = []
    for exp in expectations:
        ok, msg = evaluate_expectation(df, exp)
        severity = _severity(exp)
        details.append({
            "expectation_type": exp["expectation_type"],
            "kwargs": exp.get("kwargs", {}),
            "severity": severity,
            "success": ok,
            "message": msg,
        })
        if ok:
            passed += 1
            log.info("  [PASS] %s — %s", exp["expectation_type"], msg)
        elif severity == "warning":
            warning_failed += 1
            log.warning("  [WARN] %s — %s", exp["expectation_type"], msg)
        else:
            critical_failed += 1
            log.error("  [FAIL] %s — %s", exp["expectation_type"], msg)

    return passed, critical_failed, warning_failed, details


# ---------------------------------------------------------------------------
# Generation de rapports
# ---------------------------------------------------------------------------

def generate_json_report(
    results: dict[str, dict],
    total_passed: int,
    critical_failed: int,
    warning_failed: int,
    report_dir: Path,
    run_ts: str,
    run_id: str,
    file_tag: str,
) -> Path:
    """Genere un rapport JSON structure dans report_dir."""
    report = {
        "run_id": run_id,
        "run_timestamp": run_ts,
        "overall_success": critical_failed == 0,
        "total_passed": total_passed,
        "critical_failed": critical_failed,
        "warning_failed": warning_failed,
        "sources": results,
    }
    path = report_dir / f"bronze_report_{file_tag}.json"
    with path.open("w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False, default=str)
    log.info("Rapport JSON : %s", path)
    return path


def generate_html_report(
    results: dict[str, dict],
    total_passed: int,
    critical_failed: int,
    warning_failed: int,
    report_dir: Path,
    run_ts: str,
    run_id: str,
    file_tag: str,
) -> Path:
    """Genere un rapport HTML lisible dans report_dir."""
    status = "PASS" if critical_failed == 0 else "FAIL"
    status_color = "#2e7d32" if critical_failed == 0 else "#c62828"
    total = total_passed + critical_failed + warning_failed

    rows = []
    for source_name, info in results.items():
        for exp in info.get("details", []):
            if exp["success"]:
                icon = "&#x2705;"
                label = "PASS"
            elif exp.get("severity") == "warning":
                icon = "&#x26A0;&#xFE0F;"
                label = "WARN"
            else:
                icon = "&#x274C;"
                label = "FAIL"
            rows.append(
                f"<tr>"
                f"<td>{source_name}</td>"
                f"<td>{exp['expectation_type']}</td>"
                f"<td>{exp.get('severity', 'critical')}</td>"
                f"<td>{icon} {label}</td>"
                f"<td>{exp['message']}</td>"
                f"</tr>"
            )

    html = f"""\
<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="utf-8">
<title>Rapport Quality Gate Bronze — {run_id}</title>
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
  Run ID : <strong>{run_id}</strong><br>
  Execution : <strong>{run_ts}</strong><br>
  Resultat : <strong>{total_passed}</strong> pass,
  <strong>{critical_failed}</strong> critical fail,
  <strong>{warning_failed}</strong> warning
  sur <strong>{total}</strong> expectations.
</p>
<table>
<thead><tr><th>Source</th><th>Expectation</th><th>Severite</th><th>Resultat</th><th>Detail</th></tr></thead>
<tbody>
{"".join(rows)}
</tbody>
</table>
</body>
</html>"""

    path = report_dir / f"bronze_report_{file_tag}.html"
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
    parser.add_argument(
        "--run-id", default=None,
        help=(
            "Identifiant d'execution integre au nom des rapports. "
            "Typiquement le run_id Airflow ({{ run_id }}). Si absent, "
            "repli sur AIRFLOW_RUN_ID puis sur un timestamp local."
        ),
    )
    args = parser.parse_args()

    run_ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_id = args.run_id or os.environ.get("AIRFLOW_RUN_ID") or run_ts
    # Assainit le run_id pour qu'il soit utilisable dans un nom de fichier
    # (les run_id Airflow contiennent des ':' et '+').
    file_tag = re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("_") or run_ts
    log.info("Run ID : %s (tag fichier : %s)", run_id, file_tag)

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
    total_critical_failed = 0
    total_warning_failed = 0
    all_results: dict[str, dict] = {}

    for name, cfg in sources.items():
        log.info("=" * 60)
        log.info("Validation %s", name)
        log.info("=" * 60)

        if not cfg["suite"].exists():
            log.error("Suite absente : %s", cfg["suite"])
            total_critical_failed += 1
            all_results[name] = {
                "status": "error",
                "error": f"suite absente : {cfg['suite']}",
                "rows": 0,
                "passed": 0,
                "critical_failed": 1,
                "warning_failed": 0,
                "details": [],
            }
            continue

        try:
            df = cfg["loader"](args.data_dir)
            log.info("  %d lignes chargees", len(df))
        except FileNotFoundError as exc:
            log.error("  Donnees manquantes : %s", exc)
            total_critical_failed += 1
            all_results[name] = {
                "status": "error",
                "error": str(exc),
                "rows": 0,
                "passed": 0,
                "critical_failed": 1,
                "warning_failed": 0,
                "details": [],
            }
            continue
        except Exception as exc:
            # Une erreur de parsing au niveau loader (ex. pyarrow ArrowInvalid
            # sur un JSONL ou la colonne timestamp passe de string a number)
            # signifie qu'un contrat de type/schema Bronze est viole avant
            # meme l'evaluation des expectations. On la traite comme une
            # violation critique structuree (au lieu de laisser l'exception
            # tuer le script et faire perdre le rapport JSON).
            log.error("  Erreur de chargement %s : %s", name, exc)
            total_critical_failed += 1
            all_results[name] = {
                "status": "fail",
                "error": f"loader: {exc}",
                "rows": 0,
                "passed": 0,
                "critical_failed": 1,
                "warning_failed": 0,
                "details": [{
                    "expectation_type": "loader_parse",
                    "kwargs": {"source": name},
                    "severity": "critical",
                    "success": False,
                    "message": f"loader a echoue : {exc}",
                }],
            }
            continue

        p, cf, wf, details = run_suite(df, cfg["suite"])
        total_passed += p
        total_critical_failed += cf
        total_warning_failed += wf
        all_results[name] = {
            "status": "pass" if cf == 0 else "fail",
            "rows": len(df),
            "passed": p,
            "critical_failed": cf,
            "warning_failed": wf,
            "details": details,
        }

    total = total_passed + total_critical_failed + total_warning_failed
    log.info("=" * 60)
    log.info(
        "RESULTAT FINAL : %d pass, %d critical fail, %d warning sur %d expectations",
        total_passed, total_critical_failed, total_warning_failed, total,
    )

    # --- Generation des rapports ----------------------------------------
    if args.report_dir is not None:
        args.report_dir.mkdir(parents=True, exist_ok=True)
        generate_json_report(
            all_results, total_passed, total_critical_failed,
            total_warning_failed, args.report_dir, run_ts, run_id, file_tag,
        )
        generate_html_report(
            all_results, total_passed, total_critical_failed,
            total_warning_failed, args.report_dir, run_ts, run_id, file_tag,
        )

    if total_critical_failed > 0:
        log.error(
            "%d expectations critiques en echec (bloquant).",
            total_critical_failed,
        )
        return 1

    if total_warning_failed > 0:
        log.warning(
            "%d avertissements (non bloquants) : quality gate OK.",
            total_warning_failed,
        )
    else:
        log.info("Toutes les expectations passent.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
