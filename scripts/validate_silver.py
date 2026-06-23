# =====================================================================
# Nom : scripts/validate_silver.py
# Rôle : Moteur du quality gate Silver : valide les Parquet Silver lus depuis MinIO, dont l'intégrité référentielle vers source_c.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make validate-silver
# =====================================================================

"""Validation Silver - execute les expectations Silver sur les donnees Parquet.

Ce script telecharge les Parquet ecrits par ``spark/jobs/transform_silver.py``
dans ``s3a://lakehouse/silver/`` (via le SDK MinIO), puis applique les
trois suites d'expectations Silver definies dans
``great_expectations/expectations/silver_source_*.json``.

Particularites par rapport au validateur Bronze :

* Lecture Parquet depuis MinIO (necessite ``minio`` et ``pyarrow``,
  installes a la volee si absents).
* Resolution des references referentielles : un ``value_set`` egal a
  la chaine ``"$ref:source_c.product_id"`` est remplace par les valeurs
  reelles de la colonne ``product_id`` de ``source_c`` (validee en
  premier). Cette regle materialise la coherence referentielle simple
  declaree dans ``contracts/silver/*.yaml``.

Le moteur d'evaluation reutilise ``scripts.validate_bronze`` afin de
garantir la coherence de comportement entre Bronze et Silver.

Code retour :
    0  toutes les expectations critiques passent
    1  au moins une expectation critique echoue
    2  erreur technique (donnees manquantes, etc.)
"""

from __future__ import annotations

import argparse
import io
import logging
import os
import re
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

# Reuse the Bronze evaluator so the semantics stay identical.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from validate_bronze import (  # type: ignore
    evaluate_expectation,
    generate_html_report,
    generate_json_report,
    run_suite,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("validate_silver")


# ---------------------------------------------------------------------------
# Lecture Silver depuis MinIO
# ---------------------------------------------------------------------------

def _minio_client(endpoint: str):
    """Cree un client MinIO. Endpoint sans schema (host:port)."""
    from minio import Minio  # type: ignore

    access_key = os.environ.get("MINIO_ROOT_USER") or os.environ.get(
        "AWS_ACCESS_KEY_ID"
    )
    secret_key = os.environ.get("MINIO_ROOT_PASSWORD") or os.environ.get(
        "AWS_SECRET_ACCESS_KEY"
    )
    if not access_key or not secret_key:
        raise KeyError(
            "Credentials MinIO manquants : definir MINIO_ROOT_USER et "
            "MINIO_ROOT_PASSWORD dans l'environnement."
        )

    return Minio(
        endpoint.replace("http://", "").replace("https://", "").rstrip("/"),
        access_key=access_key,
        secret_key=secret_key,
        secure=endpoint.startswith("https://"),
    )


_PARTITION_PATTERN = re.compile(r"(year|month|day)=(\d+)")


def _parse_partition_columns(object_name: str) -> dict[str, int]:
    """Extrait les colonnes de partitionnement encodees dans le chemin.

    Spark ecrit Silver avec ``partitionBy(year, month[, day])``. Les
    valeurs sont encodees dans le chemin (ex. ``year=2023/month=10/
    day=15/``) et ne sont PAS incluses dans le Parquet lui-meme. Lors
    d'une lecture via ``pd.read_parquet(BytesIO)``, ces colonnes sont
    donc absentes et les expectations Silver qui les attendent
    echouent. On les reconstruit ici.
    """
    return {
        name: int(value)
        for name, value in _PARTITION_PATTERN.findall(object_name)
    }


def load_silver_source(
    client, bucket: str, prefix: str, source_name: str
) -> pd.DataFrame:
    """Telecharge tous les Parquet sous bucket/prefix et concatene en un DF.

    Le prefixe est typiquement ``silver/<source>/``. Les colonnes de
    partitionnement (year/month/day) encodees dans le chemin des
    fichiers sont reinjectees dans chaque sous-DataFrame avant
    concatenation, pour coller au contrat Silver declare dans
    ``contracts/silver/*.yaml`` et aux suites d'expectations
    associees.
    """
    objects = list(client.list_objects(bucket, prefix=prefix, recursive=True))
    parquet_objs = [o for o in objects if o.object_name.endswith(".parquet")]
    if not parquet_objs:
        raise FileNotFoundError(
            f"Aucun Parquet trouve sous s3a://{bucket}/{prefix}"
        )
    log.info("[%s] %d fichiers Parquet a charger depuis %s",
             source_name, len(parquet_objs), prefix)

    dfs: list[pd.DataFrame] = []
    for obj in parquet_objs:
        resp = client.get_object(bucket, obj.object_name)
        try:
            data = resp.read()
        finally:
            resp.close()
            resp.release_conn()
        df = pd.read_parquet(io.BytesIO(data))
        for col, value in _parse_partition_columns(obj.object_name).items():
            # Ne pas ecraser une colonne deja presente dans le Parquet
            # (cas defensif, les partitions ne devraient pas collisionner).
            if col not in df.columns:
                df[col] = value
        dfs.append(df)
    return pd.concat(dfs, ignore_index=True)


# ---------------------------------------------------------------------------
# Resolution des references "$ref:source_c.product_id"
# ---------------------------------------------------------------------------

_REF_PATTERN = re.compile(r"^\$ref:(?P<source>[a-z0-9_]+)\.(?P<column>[a-z0-9_]+)$")


def resolve_references(suite: dict, frames: dict[str, pd.DataFrame]) -> dict:
    """Remplace toute kwarg ``value_set`` de la forme ``$ref:src.col`` par
    les valeurs reelles de cette colonne dans le DataFrame correspondant.

    Modifie une copie de la suite, ne mute pas l'original.
    """
    import copy
    suite = copy.deepcopy(suite)
    for exp in suite.get("expectations", []):
        kwargs = exp.get("kwargs", {})
        vs = kwargs.get("value_set")
        if isinstance(vs, str):
            m = _REF_PATTERN.match(vs)
            if not m:
                continue
            ref_source = m.group("source")
            ref_column = m.group("column")
            ref_df = frames.get(ref_source)
            if ref_df is None or ref_column not in ref_df.columns:
                # Pas de reference disponible : transformation non possible.
                # On laisse la kwarg telle quelle ; evaluate_expectation
                # echouera proprement.
                log.warning(
                    "Reference %s.%s introuvable, expectation ignoree.",
                    ref_source, ref_column,
                )
                kwargs["value_set"] = []
                continue
            values = set(ref_df[ref_column].dropna().unique().tolist())
            if kwargs.pop("ignore_nulls", False):
                values.add(None)
            kwargs["value_set"] = list(values)
            log.info(
                "FK resolue : %s/%s (%d valeurs autorisees) -> %s",
                ref_source, ref_column, len(values), exp["expectation_type"],
            )
    return suite


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

SOURCES_ORDER = ["source_c", "source_a", "source_b"]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Validation Silver : execute les expectations Silver "
                    "sur les Parquet de s3a://lakehouse/silver/."
    )
    parser.add_argument("--ge-dir", type=Path, default=Path("great_expectations"))
    parser.add_argument("--report-dir", type=Path, default=None)
    parser.add_argument(
        "--endpoint", default=os.environ.get("S3_ENDPOINT", "http://minio:9000")
    )
    parser.add_argument("--bucket", default="lakehouse")
    parser.add_argument(
        "--silver-prefix", default="silver",
        help="Prefixe sous lequel les sous-repertoires source_<x>/ sont lus.",
    )
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()

    run_ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_id = args.run_id or os.environ.get("AIRFLOW_RUN_ID") or run_ts
    file_tag = re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("_") or run_ts
    log.info("Run ID : %s", run_id)

    expectations_dir = args.ge_dir / "expectations"
    suite_paths = {
        name: expectations_dir / f"silver_{name}.json" for name in SOURCES_ORDER
    }

    client = _minio_client(args.endpoint)

    # 1. Charger les trois sources Silver depuis MinIO.
    frames: dict[str, pd.DataFrame] = {}
    all_results: dict[str, dict] = {}
    total_passed = 0
    total_critical_failed = 0
    total_warning_failed = 0

    for name in SOURCES_ORDER:
        log.info("=" * 60)
        log.info("Validation %s", name)
        log.info("=" * 60)

        suite_path = suite_paths[name]
        if not suite_path.exists():
            log.error("Suite absente : %s", suite_path)
            total_critical_failed += 1
            all_results[name] = {
                "status": "error", "error": f"suite absente : {suite_path}",
                "rows": 0, "passed": 0, "critical_failed": 1,
                "warning_failed": 0, "details": [],
            }
            continue

        prefix = f"{args.silver_prefix}/{name}/"
        try:
            df = load_silver_source(client, args.bucket, prefix, name)
            log.info("  %d lignes chargees", len(df))
        except FileNotFoundError as exc:
            log.error("  Donnees Silver manquantes : %s", exc)
            total_critical_failed += 1
            all_results[name] = {
                "status": "error", "error": str(exc),
                "rows": 0, "passed": 0, "critical_failed": 1,
                "warning_failed": 0, "details": [],
            }
            continue

        frames[name] = df

        import json as _json
        with suite_path.open() as f:
            suite = _json.load(f)
        resolved_suite = resolve_references(suite, frames)

        # Reuse run_suite logic by writing the resolved suite to a temp dict.
        # run_suite reads from a file path: re-implement the loop locally
        # to use the in-memory resolved suite.
        passed, cf, wf, details = _run_in_memory_suite(df, resolved_suite)
        total_passed += passed
        total_critical_failed += cf
        total_warning_failed += wf
        all_results[name] = {
            "status": "pass" if cf == 0 else "fail",
            "rows": len(df),
            "passed": passed,
            "critical_failed": cf,
            "warning_failed": wf,
            "details": details,
        }

    total = total_passed + total_critical_failed + total_warning_failed
    log.info("=" * 60)
    log.info(
        "RESULTAT FINAL : %d pass, %d critical fail, %d warning sur %d",
        total_passed, total_critical_failed, total_warning_failed, total,
    )

    if args.report_dir is not None:
        args.report_dir.mkdir(parents=True, exist_ok=True)
        # Reuse Bronze report helpers, just rename files to "silver_*".
        json_path = args.report_dir / f"silver_report_{file_tag}.json"
        html_path = args.report_dir / f"silver_report_{file_tag}.html"
        # Generate then rename (simplest reuse).
        generate_json_report(
            all_results, total_passed, total_critical_failed,
            total_warning_failed, args.report_dir, run_ts, run_id, file_tag,
        )
        generate_html_report(
            all_results, total_passed, total_critical_failed,
            total_warning_failed, args.report_dir, run_ts, run_id, file_tag,
        )
        # Bronze helpers prefix files with "bronze_report_" ; rename.
        bronze_json = args.report_dir / f"bronze_report_{file_tag}.json"
        bronze_html = args.report_dir / f"bronze_report_{file_tag}.html"
        if bronze_json.exists():
            bronze_json.rename(json_path)
        if bronze_html.exists():
            bronze_html.rename(html_path)
        log.info("Rapports : %s | %s", json_path, html_path)

    if total_critical_failed > 0:
        log.error("%d expectations critiques en echec.", total_critical_failed)
        return 1
    if total_warning_failed > 0:
        log.warning("%d avertissements (non bloquants).", total_warning_failed)
    else:
        log.info("Toutes les expectations Silver passent.")
    return 0


def _run_in_memory_suite(df: pd.DataFrame, suite: dict):
    """Execute les expectations d'une suite deja chargee en memoire."""
    suite_name = suite["expectation_suite_name"]
    expectations = suite["expectations"]
    log.info("Suite '%s' : %d expectations", suite_name, len(expectations))

    passed = 0
    critical_failed = 0
    warning_failed = 0
    details = []
    for exp in expectations:
        ok, msg = evaluate_expectation(df, exp)
        sev = (exp.get("meta") or {}).get("severity", "critical")
        sev = "warning" if sev == "warning" else "critical"
        details.append({
            "expectation_type": exp["expectation_type"],
            "kwargs": exp.get("kwargs", {}),
            "severity": sev,
            "success": ok,
            "message": msg,
        })
        if ok:
            passed += 1
            log.info("  [PASS] %s - %s", exp["expectation_type"], msg)
        elif sev == "warning":
            warning_failed += 1
            log.warning("  [WARN] %s - %s", exp["expectation_type"], msg)
        else:
            critical_failed += 1
            log.error("  [FAIL] %s - %s", exp["expectation_type"], msg)
    return passed, critical_failed, warning_failed, details


if __name__ == "__main__":
    sys.exit(main())
