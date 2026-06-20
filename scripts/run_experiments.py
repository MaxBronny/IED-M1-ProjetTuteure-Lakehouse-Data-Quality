# =====================================================================
# Nom : scripts/run_experiments.py
# Rôle : Orchestre le protocole expérimental : enchaîne les 14 runs (7 types x {baseline, governed}) et journalise les exécutions.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : python3 scripts/run_experiments.py
# =====================================================================

"""Orchestre le protocole experimental S7 : 7 types de corruption x 2 configs.

Ce script est le pendant de ``scripts/inject_corruptions.py`` (production
des datasets corrompus) cote Airflow : pour chaque type de corruption du
plan d'experiences (tableau 5 du cahier des charges), il declenche deux
executions du DAG ``lakehouse_pipeline`` :

* **baseline** : le DAG est trigger avec ``enable_quality_gates=False`` ;
  les taches ``qg_bronze`` / ``qg_silver`` retournent un no-op. Les
  donnees corrompues traversent tout le pipeline jusqu'a Gold.
* **governed** : le DAG est trigger avec ``enable_quality_gates=True`` ;
  les quality gates sont actifs et sont censes bloquer la propagation.

Le script ne modifie pas le DAG ni les contrats : il s'appuie uniquement
sur les deux ``params`` ajoutes au DAG (``enable_quality_gates`` et
``data_subdir``) et sur le runner Airflow deja disponible dans le
conteneur ``lakehouse_airflow_scheduler``.

Nommage des runs
----------------
``run_id = exp__<corruption_type>__<config>__<ts_utc>``

Exemples ::

    exp__schema_drift__baseline__20260424T150000Z
    exp__schema_drift__governed__20260424T150030Z

Tous les runs du protocole S7 sont donc retrouvables par ::

    SELECT * FROM audit_runs WHERE run_id LIKE 'exp\\_\\_%' ESCAPE '\\';

Chaque ligne ``audit_runs`` enregistree par ``register_run_end`` contient
par ailleurs la configuration complete du run dans ``details.conf``
(y compris ``enable_quality_gates`` et ``data_subdir``).

Journal des runs
----------------
Le script append une ligne dans ``experiments/runs.csv`` par trigger, ce
qui fournit un index lisible a la main et rejouable (diffables, versionnable
par Git).

Usage
-----
::

    # Prepare les 7 datasets corrompus + declenche les 14 runs.
    python scripts/run_experiments.py

    # Prepare les datasets mais ne declenche rien (utile en CI ou pour
    # relancer plus tard).
    python scripts/run_experiments.py --inject-only

    # Declenche les runs en reutilisant des datasets corrompus deja
    # presents (pas de re-injection).
    python scripts/run_experiments.py --trigger-only

    # Restreindre a quelques types / configs (ex. preuve de concept).
    python scripts/run_experiments.py --types schema_drift,null_spike
    python scripts/run_experiments.py --configs baseline

Code retour :
    0  toutes les etapes demandees se sont executees (pour --trigger,
       cela signifie que le dispatcher Airflow a accepte les triggers ;
       la duree reelle des runs est independante de cet exit code).
    2  erreur d'environnement (stack Docker absente, argument invalide).
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import shlex
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("run_experiments")


# ---------------------------------------------------------------------------
# Plan d'experiences (tableau 5 du cahier des charges)
# ---------------------------------------------------------------------------

#: Pour chaque type de corruption : le couple (sources ciblees, nb incidents
#: indicatif). Les sources decoulent directement de la colonne "Source" du
#: tab:exp. Le "Nb incidents" est traduit en taux effectif en combinant
#: ``--rate`` avec ``--severity`` dans ``inject_corruptions.py`` (qui opere
#: par probabilite et non par nombre exact) ; le manifest JSONL produit
#: enregistre le nombre reellement injecte.
EXPERIMENT_PLAN: dict[str, dict] = {
    "schema_drift":     {"sources": ["source_a", "source_b", "source_c"], "target_incidents": 5},
    "null_spike":       {"sources": ["source_a", "source_b"],             "target_incidents": 10},
    "duplicate":        {"sources": ["source_a"],                         "target_incidents": 10},
    "outlier":          {"sources": ["source_a", "source_b"],             "target_incidents": 10},
    "late_data":        {"sources": ["source_b"],                         "target_incidents": 5},
    "impossible_value": {"sources": ["source_a", "source_c"],             "target_incidents": 10},
    "invalid_type":     {"sources": ["source_a", "source_b"],             "target_incidents": 5},
}

CORRUPTION_TYPES = tuple(EXPERIMENT_PLAN)
CONFIGS = ("baseline", "governed")


# ---------------------------------------------------------------------------
# Constantes paths
# ---------------------------------------------------------------------------

DEFAULT_OUTPUT_DIR = Path("data/corrupted_exp")
DEFAULT_EXP_DIR = Path("experiments")
RUNS_CSV_NAME = "runs.csv"
AIRFLOW_SCHEDULER_CONTAINER = "lakehouse_airflow_scheduler"
DAG_ID = "lakehouse_pipeline"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _now_utc_compact() -> str:
    """Horodatage UTC compact (AAAAMMJJTHHMMSSZ) utilise dans les run_id."""
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _config_to_enable_flag(config: str) -> bool:
    """Traduit la config en valeur du param DAG ``enable_quality_gates``.

    governed -> True (quality gates actifs), baseline -> False (no-op).
    """
    return config == "governed"


def _run_id(corruption_type: str, config: str, ts: str) -> str:
    """Run_id structure ``exp__<type>__<config>__<ts>``.

    Ce format est un contrat implicite : ``collect_results.py`` et les
    requetes SQL d'analyse (LIKE 'exp\\_\\_%') le decomposent pour retrouver
    le type de corruption et la configuration de chaque run dans audit_runs.
    """
    return f"exp__{corruption_type}__{config}__{ts}"


def _check_stack() -> bool:
    """Retourne True si le conteneur Airflow scheduler est joignable."""
    try:
        result = subprocess.run(
            ["docker", "ps", "--filter", f"name={AIRFLOW_SCHEDULER_CONTAINER}",
             "--format", "{{.Names}}"],
            capture_output=True, text=True, check=True,
        )
    except (FileNotFoundError, subprocess.CalledProcessError) as exc:
        log.error("docker indisponible : %s", exc)
        return False
    return AIRFLOW_SCHEDULER_CONTAINER in result.stdout.splitlines()


# ---------------------------------------------------------------------------
# Etape 1 : injection des 7 datasets corrompus
# ---------------------------------------------------------------------------

def inject_dataset(
    corruption_type: str,
    output_dir: Path,
    rate: float,
    severity: str,
    seed: int,
) -> tuple[Path, Path]:
    """Appelle ``scripts/inject_corruptions.py`` pour un type donne.

    Retourne le couple (dataset_dir, manifest_path).
    """
    plan = EXPERIMENT_PLAN[corruption_type]
    dataset_dir = output_dir / corruption_type
    manifest_path = dataset_dir / "_manifest.jsonl"

    # Tous les taux a zero sauf le type vise : l'etude de S7 isole chaque
    # corruption pour pouvoir imputer proprement une eventuelle detection.
    rate_args = ["--rate", "0"]
    rate_args += [f"--rate-{corruption_type.replace('_', '-')}", str(rate)]

    cmd = [
        sys.executable,
        "scripts/inject_corruptions.py",
        "--input-dir", "data/generated",
        "--output-dir", str(dataset_dir),
        "--manifest-path", str(manifest_path),
        "--severity", severity,
        "--seed", str(seed),
        "--sources", ",".join(plan["sources"]),
        *rate_args,
    ]
    log.info("[inject] %s : %s", corruption_type, " ".join(shlex.quote(c) for c in cmd))
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        log.error("[inject] %s a echoue (code %d)", corruption_type, result.returncode)
        log.error(result.stderr.strip())
        raise RuntimeError(f"inject_corruptions failed for {corruption_type}")
    # Petit recap lisible dans le log principal.
    for line in result.stderr.strip().splitlines()[-10:]:
        log.info("    %s", line)
    return dataset_dir, manifest_path


# ---------------------------------------------------------------------------
# Etape 2 : trigger DAG Airflow
# ---------------------------------------------------------------------------

def trigger_dag(
    run_id: str,
    conf: dict,
) -> dict:
    """Declenche le DAG via ``docker exec airflow dags trigger``.

    Retourne un dict avec ``run_id``, ``status`` (accepted/rejected) et
    ``stderr`` en cas d'erreur pour traçabilite.
    """
    conf_json = json.dumps(conf, separators=(",", ":"), ensure_ascii=False)
    cmd = [
        "docker", "exec", AIRFLOW_SCHEDULER_CONTAINER,
        "airflow", "dags", "trigger",
        "--run-id", run_id,
        "--conf", conf_json,
        DAG_ID,
    ]
    log.info("[trigger] %s conf=%s", run_id, conf_json)
    result = subprocess.run(cmd, capture_output=True, text=True)
    status = "accepted" if result.returncode == 0 else "rejected"
    if result.returncode != 0:
        log.error("[trigger] echec run_id=%s (code %d)", run_id, result.returncode)
        log.error(result.stderr.strip())
    return {
        "run_id": run_id,
        "status": status,
        "stdout": result.stdout.strip(),
        "stderr": result.stderr.strip(),
    }


def wait_for_run_completion(
    run_id: str,
    poll_interval: int,
    timeout_seconds: int,
) -> str:
    """Bloque jusqu'a ce que ``audit_runs`` passe le run en etat terminal.

    Indispensable au mode sequentiel : permet de s'assurer qu'un run est
    termine avant d'en declencher un suivant, ce qui supprime la
    contention de RAM et les conflits d'ecriture MinIO observes lors de
    triggers simultanes. Retourne le statut final (``success`` / ``failed``)
    ou ``timeout`` / ``unknown``.
    """
    start = time.monotonic()
    last_status: str = "unknown"
    while time.monotonic() - start < timeout_seconds:
        result = subprocess.run(
            [
                "docker", "exec", "lakehouse_postgres",
                "psql", "-U", "airflow", "-d", "airflow",
                "-At", "-c",
                f"SELECT status FROM audit_runs WHERE run_id = '{run_id}';",
            ],
            capture_output=True, text=True, check=False,
        )
        status = result.stdout.strip() if result.returncode == 0 else ""
        if status in ("success", "failed"):
            elapsed = int(time.monotonic() - start)
            log.info("[wait] %s -> %s (%ds)", run_id, status, elapsed)
            return status
        last_status = status or last_status
        time.sleep(poll_interval)
    log.warning("[wait] %s timeout apres %ds (dernier statut vu : %s)",
                run_id, timeout_seconds, last_status)
    return "timeout"


# ---------------------------------------------------------------------------
# Etape 3 : journal CSV
# ---------------------------------------------------------------------------

CSV_HEADER = (
    "triggered_at_utc", "corruption_type", "config",
    "enable_quality_gates", "data_subdir",
    "severity", "rate_used", "seed",
    "run_id", "trigger_status",
    "dataset_dir", "manifest_path",
)


def append_run_row(csv_path: Path, row: dict) -> None:
    """Ajoute une ligne au journal CSV des declenchements (experiments/runs.csv).

    Append-only avec en-tete ecrit au premier passage : le journal survit
    aux campagnes successives et garde la trace de chaque trigger meme si
    le run Airflow echoue ensuite.
    """
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    new_file = not csv_path.exists()
    with csv_path.open("a", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_HEADER)
        if new_file:
            writer.writeheader()
        writer.writerow({k: row.get(k, "") for k in CSV_HEADER})


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

def run(args: argparse.Namespace) -> int:
    """Orchestre la campagne : validation du plan, injection, declenchements.

    Deroule en trois temps : (1) controle des types/configs demandes
    contre le plan d'experimentation ; (2) production des datasets
    corrompus via inject_corruptions (sauf --trigger-only) ; (3)
    declenchement des runs Airflow un a un avec ``--conf`` (sauf
    --inject-only), journalises dans experiments/runs.csv.
    Retourne 0 si tout est declenche, 2 en cas d'erreur de plan ou de stack.
    """
    requested_types = [t.strip() for t in args.types.split(",") if t.strip()]
    unknown = [t for t in requested_types if t not in EXPERIMENT_PLAN]
    if unknown:
        log.error("Types inconnus : %s. Plan : %s", unknown, list(EXPERIMENT_PLAN))
        return 2

    requested_configs = [c.strip() for c in args.configs.split(",") if c.strip()]
    unknown_cfg = [c for c in requested_configs if c not in CONFIGS]
    if unknown_cfg:
        log.error("Configs inconnues : %s. Options : %s", unknown_cfg, CONFIGS)
        return 2

    do_inject = not args.trigger_only
    do_trigger = not args.inject_only

    output_dir: Path = args.output_dir
    exp_dir: Path = args.experiments_dir
    csv_path = exp_dir / RUNS_CSV_NAME

    log.info("plan : %d types x %d configs = %d runs demandes",
             len(requested_types), len(requested_configs),
             len(requested_types) * len(requested_configs))
    log.info("output_dir=%s experiments_dir=%s", output_dir, exp_dir)

    # ------------------------------------------------------------------
    # Injection des datasets
    # ------------------------------------------------------------------
    dataset_paths: dict[str, tuple[Path, Path]] = {}
    if do_inject:
        output_dir.mkdir(parents=True, exist_ok=True)
        for corruption_type in requested_types:
            try:
                dataset_paths[corruption_type] = inject_dataset(
                    corruption_type=corruption_type,
                    output_dir=output_dir,
                    rate=args.rate,
                    severity=args.severity,
                    seed=args.seed,
                )
            except RuntimeError:
                return 2
    else:
        for corruption_type in requested_types:
            dataset_dir = output_dir / corruption_type
            manifest_path = dataset_dir / "_manifest.jsonl"
            if not dataset_dir.exists():
                log.error("[trigger-only] dataset absent : %s", dataset_dir)
                return 2
            dataset_paths[corruption_type] = (dataset_dir, manifest_path)

    if not do_trigger:
        log.info("inject-only : %d datasets produits dans %s", len(dataset_paths), output_dir)
        return 0

    # ------------------------------------------------------------------
    # Declenchement des runs Airflow
    # ------------------------------------------------------------------
    if not _check_stack():
        log.error("stack Docker Airflow indisponible (conteneur %s absent)",
                  AIRFLOW_SCHEDULER_CONTAINER)
        return 2

    exp_dir.mkdir(parents=True, exist_ok=True)
    triggers: list[dict] = []
    for corruption_type in requested_types:
        dataset_dir, manifest_path = dataset_paths[corruption_type]
        # ``data_subdir`` est interprete par le DAG relativement a
        # ``/opt/data/`` monte depuis ``./data``.
        try:
            data_subdir = dataset_dir.resolve().relative_to(Path("data").resolve()).as_posix()
        except ValueError:
            log.error("[trigger] %s est hors de data/ : impossible de construire data_subdir",
                      dataset_dir)
            return 2

        for config in requested_configs:
            ts = _now_utc_compact()
            run_id = _run_id(corruption_type, config, ts)
            conf = {
                "enable_quality_gates": _config_to_enable_flag(config),
                "data_subdir": data_subdir,
            }
            result = trigger_dag(run_id, conf)
            final_status = result["status"]
            if args.sequential and result["status"] == "accepted":
                final_status = wait_for_run_completion(
                    run_id=run_id,
                    poll_interval=args.poll_interval,
                    timeout_seconds=args.max_wait_per_run,
                )
            row = {
                "triggered_at_utc": ts,
                "corruption_type": corruption_type,
                "config": config,
                "enable_quality_gates": str(conf["enable_quality_gates"]).lower(),
                "data_subdir": data_subdir,
                "severity": args.severity,
                "rate_used": args.rate,
                "seed": args.seed,
                "run_id": run_id,
                "trigger_status": final_status,
                "dataset_dir": str(dataset_dir),
                "manifest_path": str(manifest_path),
            }
            append_run_row(csv_path, row)
            triggers.append(row)

    # ------------------------------------------------------------------
    # Recap
    # ------------------------------------------------------------------
    accepted = sum(1 for t in triggers if t["trigger_status"] == "accepted")
    rejected = len(triggers) - accepted
    log.info("triggers : %d acceptes, %d rejetes (journal : %s)",
             accepted, rejected, csv_path)
    if rejected:
        for t in triggers:
            if t["trigger_status"] != "accepted":
                log.warning("  REJETE %s", t["run_id"])
        return 2
    return 0


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _rate_type(value: str) -> float:
    """Type argparse : taux d'injection valide dans [0, 1]."""
    f = float(value)
    if not 0.0 <= f <= 1.0:
        raise argparse.ArgumentTypeError(f"taux hors [0,1] : {f}")
    return f


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Construit le parseur CLI et valide l'exclusion --inject-only/--trigger-only."""
    parser = argparse.ArgumentParser(
        description=(
            "Orchestre les experimentations S7 (baseline vs gouvernee) "
            "pour les 7 types de corruption du plan d'experiences."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--types", type=str, default=",".join(CORRUPTION_TYPES),
        help="Types de corruption a traiter (separes par des virgules).",
    )
    parser.add_argument(
        "--configs", type=str, default=",".join(CONFIGS),
        help="Configurations a executer (baseline, governed).",
    )
    parser.add_argument(
        "--rate", type=_rate_type, default=0.02,
        help="Taux d'injection applique au type vise.",
    )
    parser.add_argument(
        "--severity", choices=("low", "medium", "high"), default="medium",
        help="Severite transmise a inject_corruptions.py.",
    )
    parser.add_argument(
        "--seed", type=int, default=42,
        help="Graine aleatoire transmise a inject_corruptions.py.",
    )
    parser.add_argument(
        "--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR,
        help="Racine des datasets corrompus (sous data/).",
    )
    parser.add_argument(
        "--experiments-dir", type=Path, default=DEFAULT_EXP_DIR,
        help="Racine du journal CSV et des artefacts S7.",
    )
    parser.add_argument(
        "--inject-only", action="store_true",
        help="Ne declenche rien : produit uniquement les datasets corrompus.",
    )
    parser.add_argument(
        "--trigger-only", action="store_true",
        help="Ne reinjecte pas : reutilise les datasets deja presents sous --output-dir.",
    )
    parser.add_argument(
        "--sequential", action="store_true",
        help=(
            "Attend la fin de chaque run (via polling audit_runs) avant de "
            "declencher le suivant. Supprime la contention RAM/MinIO "
            "observee lors de triggers simultanes (14 pipelines qui "
            "chargent ~8 Go de donnees en parallele saturent la RAM hote)."
        ),
    )
    parser.add_argument(
        "--poll-interval", type=int, default=30,
        help="Secondes entre deux polls de statut en mode sequentiel.",
    )
    parser.add_argument(
        "--max-wait-per-run", type=int, default=3600,
        help="Timeout en secondes pour l'attente d'un run en mode sequentiel.",
    )
    args = parser.parse_args(argv)
    if args.inject_only and args.trigger_only:
        parser.error("--inject-only et --trigger-only sont mutuellement exclusifs")
    return args


def main(argv: list[str] | None = None) -> int:
    """Point d'entree CLI : parse les arguments puis delegue a :func:`run`."""
    args = parse_args(argv)
    try:
        return run(args)
    except KeyboardInterrupt:
        log.warning("interrompu par l'utilisateur")
        return 130


if __name__ == "__main__":
    sys.exit(main())
