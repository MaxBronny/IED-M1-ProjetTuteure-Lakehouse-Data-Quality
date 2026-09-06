# =====================================================================
# Nom : scripts/analyze_s8_results.py
# Rôle : Analyse quantitative des résultats expérimentaux : métriques par type, synthèse CSV et figures matplotlib.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : python3 scripts/analyze_s8_results.py
# =====================================================================

"""Analyse des resultats de la campagne d'experimentation (S8).

Ce script se lance une fois la campagne terminee. L'idee : repondre a
la question "qu'est-ce que les quality gates ont vraiment detecte, et
a quel cout ?" en croisant trois fichiers :

- ``experiments/results.csv`` : le recap des 14 runs (genere par
  ``collect_results.py``) ;
- ``reports/{bronze,silver}_report_<run_id>.json`` : les rapports des
  quality gates, pour savoir quelles expectations ont echoue ;
- ``data/corrupted_exp/<type>/_manifest.jsonl`` : la "verite terrain",
  c'est-a-dire la liste exacte des corruptions que j'ai injectees.

En sortie, il ecrit :

- ``experiments/analysis/metrics_summary.csv`` : une ligne de metriques
  par type de corruption (c'est le tableau repris dans le memoire) ;
- ``experiments/analysis/detection_analysis.md`` : la meme analyse en
  version lisible ;
- 4 graphiques matplotlib dans ``experiments/figures/``.

Attention a une subtilite : "le DAG s'est arrete" et "la quality gate
a echoue sur la colonne reellement corrompue" ne veulent pas dire la
meme chose. Le script mesure les deux separement, parce que les deux
ne coincident pas toujours : ``duplicate`` n'est jamais vu (la dedup
Silver corrige le defaut avant le controle) et ``late_data`` n'est
detecte que partiellement.
"""

from __future__ import annotations

import csv
import json
import logging
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS_CSV = ROOT / "experiments" / "results.csv"
MANIFESTS_DIR = ROOT / "data" / "corrupted_exp"
REPORTS_DIR = ROOT / "reports"
ANALYSIS_DIR = ROOT / "experiments" / "analysis"
FIGURES_DIR = ROOT / "experiments" / "figures"

# Run propre qui sert de reference (KPI Gold et doublons naturels du dataset)
REF_RUN_ID = "e2e_test_20260421_181824"

EXPECTED_TYPES = {"schema_drift", "null_spike", "duplicate", "outlier",
                  "late_data", "impossible_value", "invalid_type"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("analyze_s8")


# ---------------------------------------------------------------------------
# Lecture des sources
# ---------------------------------------------------------------------------

def load_results() -> dict:
    """results.csv regroupe en {type: {"baseline": row, "governed": row}}."""
    if not RESULTS_CSV.exists():
        raise FileNotFoundError(f"{RESULTS_CSV} introuvable")
    with RESULTS_CSV.open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    # Le run de reference est celui retenu par collect_results (colonne
    # ref_run_id) ; la constante ne sert que si la colonne est absente.
    global REF_RUN_ID
    refs = {r.get("ref_run_id") for r in rows if r.get("ref_run_id")}
    if len(refs) == 1:
        REF_RUN_ID = refs.pop()
    by_type = {}
    for r in rows:
        by_type.setdefault(r["corruption_type"], {})[r["config"]] = r
    log.info("results.csv : %d lignes, %d types", len(rows), len(by_type))
    return by_type


def load_manifest_breakdown(ctype: str) -> dict:
    """Compte les corruptions du manifest, au total, par source et par colonne."""
    manifest = MANIFESTS_DIR / ctype / "_manifest.jsonl"
    if not manifest.exists():
        log.warning("Manifest absent : %s", manifest)
        return {"total": 0, "by_source": {}, "by_column": {}}
    by_source = Counter()
    by_column = Counter()
    total = 0
    with manifest.open(encoding="utf-8") as f:
        for line in f:
            entry = json.loads(line)
            total += 1
            src = entry.get("source", "?")
            by_source[src] += 1
            col = entry.get("column")
            if col:
                by_column[(src, col)] += 1
    return {
        "total": total,
        "by_source": dict(by_source),
        "by_column": {f"{s}:{c}": n for (s, c), n in by_column.items()},
    }


def load_report(pattern: str) -> dict | None:
    """Premier fichier JSON de reports/ correspondant au motif, sinon None."""
    files = sorted(REPORTS_DIR.glob(pattern))
    if not files:
        return None
    with files[0].open(encoding="utf-8") as f:
        return json.load(f)


def get_dedup_count(silver_counts: dict | None, source: str) -> int | None:
    """Nombre de lignes supprimees par la dedup Silver pour une source."""
    if not silver_counts:
        return None
    info = silver_counts.get("sources", {}).get(source)
    if not info or info.get("status") != "ok":
        return None
    val = info.get("dropped_dedup")
    return int(val) if val is not None else None


# Les messages QG du type "12 345 valeurs ..." donnent une cardinalite ;
# ceux de bornes min/max n'en donnent pas (count reste None).
_COUNT_RE = re.compile(r"(\d{2,})\s+(?:valeurs|doublons|non parsables)")


def extract_violations(report: dict | None) -> dict:
    """Expectations en echec par source : {source: [violation, ...]}."""
    if not report:
        return {}
    out = {}
    for src, info in report.get("sources", {}).items():
        viols = []
        for d in info.get("details", []):
            if d.get("success"):
                continue
            msg = d.get("message", "")
            m = _COUNT_RE.search(msg)
            viols.append({
                "expectation": d.get("expectation_type"),
                "kwargs": d.get("kwargs", {}),
                "severity": d.get("severity"),
                "count": int(m.group(1)) if m else None,
                "message": msg,
            })
        out[src] = viols
    return out


# ---------------------------------------------------------------------------
# Classification primaire / collaterale par column-level matching
# ---------------------------------------------------------------------------

def split_violations(ctype: str, viols_by_src: dict, manifest_info: dict) -> tuple:
    """Separe les violations primaires (sur une colonne/source visee par le
    manifest) des violations collaterales (tout le reste)."""
    primary, collateral = [], []
    by_source = manifest_info["by_source"]
    targeted = defaultdict(set)
    for key in manifest_info["by_column"]:
        src, col = key.split(":", 1)
        targeted[src].add(col)

    for src, vlist in viols_by_src.items():
        for v in vlist:
            kwargs = v.get("kwargs", {})
            col = kwargs.get("column")
            col_list = kwargs.get("column_list")
            col_set = kwargs.get("column_set")

            is_primary = False
            if col is not None:
                is_primary = col in targeted.get(src, set())
            elif col_list:
                is_primary = any(c in targeted.get(src, set()) for c in col_list)
            elif col_set is not None:
                # mismatch de schema : primaire seulement pour schema_drift
                is_primary = ctype == "schema_drift" and src in by_source
            elif v["expectation"] == "loader_parse":
                # le loader pyarrow a plante sur une source visee (invalid_type)
                is_primary = src in by_source

            (primary if is_primary else collateral).append({**v, "source": src})
    return primary, collateral


# ---------------------------------------------------------------------------
# Calcul des metriques par type
# ---------------------------------------------------------------------------

def _to_float(v) -> float | None:
    if v is None or v == "":
        return None
    try:
        return float(v)
    except ValueError:
        return None


def compute_metrics(by_type: dict) -> list:
    """Une ligne de metriques par type de corruption."""
    # Le run de reference donne les doublons naturels du dataset propre :
    # l'excedent mesure sur un run corrompu = doublons injectes.
    ref_counts = load_report(f"silver_counts_{REF_RUN_ID}.json")
    ref_dedup = {
        "source_a": get_dedup_count(ref_counts, "source_a"),
        "source_b": get_dedup_count(ref_counts, "source_b"),
    }

    kpi_cols = [
        "delta_dim_produit_pct",
        "delta_dim_client_pct",
        "delta_fact_transactions_pct",
        "delta_fact_evenements_pct",
    ]

    rows_out = []
    for ctype in sorted(by_type):
        baseline = by_type[ctype].get("baseline", {})
        governed = by_type[ctype].get("governed", {})

        manifest_info = load_manifest_breakdown(ctype)
        injected = manifest_info["total"]

        layer = governed.get("detection_layer", "")
        blocked = 1 if layer in ("bronze", "silver") else 0

        viols_by_src = {}
        if blocked:
            report = load_report(f"{layer}_report_{governed['run_id']}.json")
            viols_by_src = extract_violations(report)
        primary, collateral = split_violations(ctype, viols_by_src, manifest_info)

        primary_count = sum(v["count"] for v in primary if v["count"] is not None)
        primary_unknown = sum(1 for v in primary if v["count"] is None)
        collateral_count = sum(v["count"] for v in collateral if v["count"] is not None)

        volumetric_rate = primary_count / injected if primary_count > 0 and injected > 0 else None

        # KPI : uniquement en baseline (Gold n'est pas produit en governed bloque)
        deltas = {c: _to_float(baseline.get(c, "")) for c in kpi_cols}
        abs_deltas = [abs(v) for v in deltas.values() if v is not None]
        kpi_avg_abs = sum(abs_deltas) / len(abs_deltas) if abs_deltas else None
        kpi_max_abs = max(abs_deltas) if abs_deltas else None

        base_dur = _to_float(baseline.get("dag_duration_seconds", "")) or 0.0
        gov_dur = _to_float(governed.get("dag_duration_seconds", "")) or 0.0
        relative_duration_pct = (gov_dur - base_dur) / base_dur * 100.0 if base_dur > 0 else None

        base_counts = load_report(f"silver_counts_{baseline.get('run_id', '')}.json")
        gov_counts = load_report(f"silver_counts_{governed.get('run_id', '')}.json")
        baseline_dedup_a = get_dedup_count(base_counts, "source_a")
        baseline_dedup_b = get_dedup_count(base_counts, "source_b")
        gov_dedup_a = get_dedup_count(gov_counts, "source_a")
        gov_dedup_b = get_dedup_count(gov_counts, "source_b")
        excess_dedup_a = (
            baseline_dedup_a - ref_dedup["source_a"]
            if baseline_dedup_a is not None and ref_dedup["source_a"] is not None
            else None
        )
        excess_dedup_b = (
            baseline_dedup_b - ref_dedup["source_b"]
            if baseline_dedup_b is not None and ref_dedup["source_b"] is not None
            else None
        )

        rows_out.append({
            "corruption_type": ctype,
            "injected_count_manifest": injected,
            "manifest_sources": ",".join(sorted(manifest_info["by_source"])),
            "detection_layer": layer or "none",
            "qg_blocked_dag": blocked,
            "true_positive_detection": 1 if primary else 0,
            "primary_violations_n": len(primary),
            "primary_violations_row_count": primary_count if primary_count > 0 else None,
            "primary_violations_count_unknown": primary_unknown,
            "collateral_violations_row_count": collateral_count if collateral_count > 0 else None,
            "volumetric_detection_rate": volumetric_rate,
            "qg_bronze_critical_failed": baseline.get("qg_bronze_critical_failed") or governed.get("qg_bronze_critical_failed") or 0,
            "qg_silver_critical_failed": baseline.get("qg_silver_critical_failed") or governed.get("qg_silver_critical_failed") or 0,
            "baseline_dag_status": baseline.get("dag_status", ""),
            "governed_dag_status": governed.get("dag_status", ""),
            "baseline_duration_s": base_dur,
            "governed_duration_s": gov_dur,
            "relative_duration_pct": relative_duration_pct,
            "baseline_delta_dim_produit_pct": deltas["delta_dim_produit_pct"],
            "baseline_delta_dim_client_pct": deltas["delta_dim_client_pct"],
            "baseline_delta_fact_transactions_pct": deltas["delta_fact_transactions_pct"],
            "baseline_delta_fact_evenements_pct": deltas["delta_fact_evenements_pct"],
            "baseline_kpi_avg_abs_pct": kpi_avg_abs,
            "baseline_kpi_max_abs_pct": kpi_max_abs,
            "governed_gold_produced": 1 if (governed.get("gold_rows") or "0") not in ("0", "", None) else 0,
            "ref_silver_dropped_dedup_a": ref_dedup["source_a"],
            "ref_silver_dropped_dedup_b": ref_dedup["source_b"],
            "baseline_silver_dropped_dedup_a": baseline_dedup_a,
            "baseline_silver_dropped_dedup_b": baseline_dedup_b,
            "governed_silver_dropped_dedup_a": gov_dedup_a,
            "governed_silver_dropped_dedup_b": gov_dedup_b,
            "excess_silver_dropped_dedup_a": excess_dedup_a,
            "excess_silver_dropped_dedup_b": excess_dedup_b,
        })
    return rows_out


# ---------------------------------------------------------------------------
# Sorties
# ---------------------------------------------------------------------------

def write_metrics_csv(rows: list) -> Path:
    ANALYSIS_DIR.mkdir(parents=True, exist_ok=True)
    out = ANALYSIS_DIR / "metrics_summary.csv"
    if not rows:
        out.write_text("", encoding="utf-8")
        return out
    cols = list(rows[0].keys())
    with out.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if v is None else v) for k, v in r.items()})
    log.info("Ecrit : %s (%d lignes, %d colonnes)", out, len(rows), len(cols))
    return out


def _bar_chart(plt, path, types, series, figsize, width, title, ylabel,
               legend, ylim=None, zero_line=False, symlog=False):
    """Barres groupees par type ; series = [(valeurs, label, couleur), ...]."""
    fig, ax = plt.subplots(figsize=figsize)
    n = len(series)
    for i, (vals, label, color) in enumerate(series):
        offset = (i - (n - 1) / 2) * width
        ax.bar([j + offset for j in range(len(types))], vals, width=width,
               label=label, color=color)
    ax.set_xticks(range(len(types)))
    ax.set_xticklabels(types, rotation=30, ha="right")
    if ylim:
        ax.set_ylim(*ylim)
    if zero_line:
        ax.axhline(0, color="black", linewidth=0.6)
    if symlog:
        ax.set_yscale("symlog")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.legend(**legend)
    ax.grid(axis="y", linestyle=":", alpha=0.5)
    fig.tight_layout()
    fig.savefig(path, dpi=140)
    plt.close(fig)
    log.info("Figure : %s", path)
    return path


def render_figures(rows: list) -> list:
    """4 graphiques baseline vs governed par type."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    FIGURES_DIR.mkdir(parents=True, exist_ok=True)
    types = [r["corruption_type"] for r in rows]
    col = lambda key, default=None: [r[key] if r[key] is not None else default for r in rows]

    return [
        _bar_chart(plt, FIGURES_DIR / "detection_per_type.png", types,
                   [(col("qg_blocked_dag"), "DAG bloque par la QG", "#3a86ff"),
                    (col("true_positive_detection"), "Detection sur la corruption injectee", "#06a77d")],
                   figsize=(9, 5), width=0.38, ylim=(0, 1.2),
                   title="S8 - Detection par type de corruption (governed)",
                   ylabel="Indicateur (0 ou 1)", legend={"loc": "upper right"}),
        _bar_chart(plt, FIGURES_DIR / "kpi_delta_baseline.png", types,
                   [(col("baseline_delta_dim_produit_pct", 0.0), "dim_produit", "#1f77b4"),
                    (col("baseline_delta_dim_client_pct", 0.0), "dim_client", "#ff7f0e"),
                    (col("baseline_delta_fact_transactions_pct", 0.0), "fact_transactions", "#2ca02c"),
                    (col("baseline_delta_fact_evenements_pct", 0.0), "fact_evenements", "#d62728")],
                   figsize=(11, 5), width=0.18, zero_line=True,
                   title="S8 - Ecart relatif des volumes Gold (baseline vs reference)",
                   ylabel="Ecart relatif vs run de reference (%)",
                   legend={"loc": "best", "fontsize": 8}),
        _bar_chart(plt, FIGURES_DIR / "duration_compare.png", types,
                   [(col("baseline_duration_s"), "baseline (sans QG)", "#a4c2f4"),
                    (col("governed_duration_s"), "governed (avec QG)", "#ffb84d")],
                   figsize=(10, 5), width=0.38,
                   title="S8 - Duree d'execution par type (baseline vs governed)",
                   ylabel="Duree DAG (s)", legend={"loc": "best"}),
        _bar_chart(plt, FIGURES_DIR / "violations_count.png", types,
                   [(col("primary_violations_row_count", 0), "Violations sur la corruption injectee", "#06a77d"),
                    (col("collateral_violations_row_count", 0), "Violations collaterales (autres sources/expectations)", "#bbbbbb")],
                   figsize=(10, 5), width=0.38, symlog=True,
                   title="S8 - Volume de violations critiques rapportees (governed)",
                   ylabel="Lignes flaguees par les QG (echelle symlog)",
                   legend={"loc": "best", "fontsize": 9}),
    ]


def _fmt_int(v) -> str:
    return f"{int(v):,}".replace(",", " ")


def _fmt_pct(v) -> str:
    return f"{v:+.2f}%" if v is not None else "n/a"


def write_analysis_md(rows: list) -> Path:
    """Synthese Markdown des chiffres. Les diagnostics par type et les
    limites sont rediges dans le memoire (chapitres 7 et 8)."""
    ANALYSIS_DIR.mkdir(parents=True, exist_ok=True)
    out = ANALYSIS_DIR / "detection_analysis.md"

    lines = []
    lines.append("# Analyse S8 - detection effective des corruptions\n")
    lines.append("Source : `experiments/results.csv` (14 runs, 7 types x "
                 "{baseline, governed}), croise avec "
                 "`data/corrupted_exp/<type>/_manifest.jsonl` et les rapports "
                 "QG `reports/{bronze,silver}_report_<run_id>.json`.\n")

    lines.append("## Tableau de synthese\n")
    lines.append("| Type | Layer | DAG bloque | Detection vraie "
                 "| Lignes flaguees | Surcout duree |")
    lines.append("|---|---|---|---|---|---|")
    for r in rows:
        rc = r["primary_violations_row_count"]
        rd = r["relative_duration_pct"]
        lines.append(
            f"| {r['corruption_type']} | {r['detection_layer']} "
            f"| {'oui' if r['qg_blocked_dag'] else 'non'} "
            f"| {'oui' if r['true_positive_detection'] else 'non'} "
            f"| {_fmt_int(rc) if rc else 'non extractible'} "
            f"| {f'{rd:+.1f}%' if rd is not None else 'n/a'} |"
        )
    lines.append("")
    lines.append("*DAG bloque* : la QG a stoppe le pipeline. "
                 "*Detection vraie* : au moins une expectation primaire "
                 "(source/colonne ciblee par le manifest) a echoue. "
                 "*Lignes flaguees* : cardinalites extraites des messages QG "
                 "quand le format le permet.\n")

    lines.append("## Mesures par type\n")
    for r in rows:
        ctype = r["corruption_type"]
        manifest_info = load_manifest_breakdown(ctype)
        sources = ", ".join(f"{src} ({_fmt_int(n)} entrees)"
                            for src, n in sorted(manifest_info["by_source"].items()))
        rd = r["relative_duration_pct"]
        lines.append(f"### `{ctype}`\n")
        lines.append(f"- sources ciblees par le manifest : {sources}")
        lines.append(f"- layer de blocage : `{r['detection_layer']}` "
                     f"(baseline={r['baseline_dag_status']}, "
                     f"governed={r['governed_dag_status']})")
        lines.append(f"- duree governed vs baseline : "
                     f"{f'{rd:+.1f}%' if rd is not None else 'n/a'} "
                     f"({r['governed_duration_s']:.0f}s vs {r['baseline_duration_s']:.0f}s)")
        ex_a = r.get("excess_silver_dropped_dedup_a")
        if ex_a is not None:
            lines.append(f"- excedent de deduplication Silver (source_a) "
                         f"vs run de reference : {_fmt_int(ex_a)} lignes")
        lines.append("")

    lines.append("## Ecart relatif des KPI metier (baseline)\n")
    lines.append(f"Mesure par rapport au run de reference `{REF_RUN_ID}` "
                 "(donnees propres). Les runs governed bloques ne produisent "
                 "pas de Gold : l'observable est `gold_rows = 0`, l'effet "
                 "attendu de la gouvernance.\n")
    lines.append("| Type | dim_produit | dim_client | fact_transactions "
                 "| fact_evenements | max abs |")
    lines.append("|---|---|---|---|---|---|")
    for r in rows:
        max_abs = r["baseline_kpi_max_abs_pct"]
        lines.append(
            f"| {r['corruption_type']} | "
            f"{_fmt_pct(r['baseline_delta_dim_produit_pct'])} | "
            f"{_fmt_pct(r['baseline_delta_dim_client_pct'])} | "
            f"{_fmt_pct(r['baseline_delta_fact_transactions_pct'])} | "
            f"{_fmt_pct(r['baseline_delta_fact_evenements_pct'])} | "
            f"{f'{max_abs:.2f}%' if max_abs is not None else 'n/a'} |"
        )
    lines.append("")
    lines.append("Diagnostics detailles par type, faux negatifs (duplicate, "
                 "late_data) et limites de l'analyse : memoire, "
                 "chapitres 7 et 8.")

    out.write_text("\n".join(lines), encoding="utf-8")
    log.info("Ecrit : %s (%d lignes)", out, len(lines))
    return out


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    by_type = load_results()

    missing = EXPECTED_TYPES - set(by_type)
    extra = set(by_type) - EXPECTED_TYPES
    if missing:
        log.warning("Types manquants dans results.csv : %s", sorted(missing))
    if extra:
        log.warning("Types inattendus dans results.csv : %s", sorted(extra))
    if not missing and not extra:
        log.info("Couverture : 7/7 types attendus presents.")

    rows = compute_metrics(by_type)
    write_metrics_csv(rows)
    render_figures(rows)
    write_analysis_md(rows)

    log.info("Analyse S8 terminee.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
