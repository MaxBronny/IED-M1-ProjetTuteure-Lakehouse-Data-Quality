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

"""Analyse S8 des resultats experimentaux.

Calcule les metriques de detection, l'ecart relatif des KPI metier
(baseline) et la difference de duree governed-vs-baseline a partir
de :

- ``experiments/results.csv`` (sortie de ``collect_results.py``)
- ``reports/{bronze,silver}_report_<run_id>.json`` (rapports QG)
- ``data/corrupted_exp/<type>/_manifest.jsonl`` (verite terrain)

Produit :

- ``experiments/analysis/metrics_summary.csv``
- ``experiments/analysis/detection_analysis.md``
- ``experiments/figures/{detection_per_type, kpi_delta_baseline,
  duration_compare, violations_count}.png``

Le script est volontairement conservateur : il distingue la detection
binaire (le DAG governed s'est-il arrete sur une QG) du fait que la
QG a effectivement vu la corruption injectee, deux notions qui ne
coincident pas pour ``duplicate`` et ``late_data``.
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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("analyze_s8")


# ---------------------------------------------------------------------------
# Lecture des sources
# ---------------------------------------------------------------------------

def load_results() -> dict[str, dict[str, dict]]:
    """Charge results.csv, regroupe par (corruption_type, config)."""
    if not RESULTS_CSV.exists():
        raise FileNotFoundError(f"{RESULTS_CSV} introuvable")
    with RESULTS_CSV.open(encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    by_type: dict[str, dict[str, dict]] = {}
    for r in rows:
        ctype = r["corruption_type"]
        cfg = r["config"]
        by_type.setdefault(ctype, {})[cfg] = r
    log.info("results.csv : %d lignes, %d types", len(rows), len(by_type))
    return by_type


def load_manifest_breakdown(ctype: str) -> dict:
    """Charge le manifest et compte les corruptions par (source, column)."""
    manifest = MANIFESTS_DIR / ctype / "_manifest.jsonl"
    if not manifest.exists():
        log.warning("Manifest absent : %s", manifest)
        return {"total": 0, "by_source": {}, "by_column": {}}
    by_source: Counter = Counter()
    by_column: Counter = Counter()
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


_COUNT_RE = re.compile(r"(\d{2,})\s+(?:valeurs|doublons|non parsables)")


def load_qg_report(run_id: str, layer: str) -> dict | None:
    """Lit le rapport JSON d'une QG. Retourne None si absent."""
    candidates = list(REPORTS_DIR.glob(f"{layer}_report_{run_id}.json"))
    if not candidates:
        return None
    with candidates[0].open(encoding="utf-8") as f:
        return json.load(f)


def load_silver_counts(run_id: str) -> dict | None:
    """Lit le rapport de volumes Silver (transform_silver) si disponible."""
    candidates = list(REPORTS_DIR.glob(f"silver_counts_{run_id}.json"))
    if not candidates:
        return None
    with candidates[0].open(encoding="utf-8") as f:
        return json.load(f)


def get_dedup_count(silver_counts: dict | None, source: str) -> int | None:
    """Extrait dropped_dedup pour une source dans un silver_counts payload."""
    if not silver_counts:
        return None
    src_info = silver_counts.get("sources", {}).get(source)
    if not src_info or src_info.get("status") != "ok":
        return None
    val = src_info.get("dropped_dedup")
    return int(val) if val is not None else None


def extract_violations(report: dict | None) -> dict:
    """Extrait les violations critiques par source.

    Retourne {source: [{expectation, kwargs, count, message, severity}]}.
    ``count`` est extrait du message quand le format le permet (null,
    doublons, non parsables, non numeriques) ; pour les violations de
    bornes ``min/max``, le message ne contient pas le nombre de lignes
    hors plage et ``count`` reste a None.
    """
    if not report:
        return {}
    out: dict[str, list[dict]] = {}
    for src, info in report.get("sources", {}).items():
        viols = []
        for d in info.get("details", []):
            if d.get("success"):
                continue
            msg = d.get("message", "")
            m = _COUNT_RE.search(msg)
            count = int(m.group(1)) if m else None
            viols.append({
                "expectation": d.get("expectation_type"),
                "kwargs": d.get("kwargs", {}),
                "severity": d.get("severity"),
                "count": count,
                "message": msg,
            })
        out[src] = viols
    return out


# ---------------------------------------------------------------------------
# Classification primaire / collaterale par column-level matching
# ---------------------------------------------------------------------------

def split_violations(ctype: str, viols_by_src: dict,
                     manifest_info: dict) -> tuple[list[dict], list[dict]]:
    """Separe les violations critiques en deux groupes :

    - **primaires** : la QG fait echouer une expectation sur une (source,
      colonne) ciblee par le manifest, OU sur le schema lui-meme dans le
      cas de ``schema_drift``, OU au niveau loader (parsing) sur une
      source ciblee. C'est ce qu'on appelle ici une "detection vraie".
    - **collaterales** : tout le reste (autre source, autre colonne,
      effets de bord pre-existants).

    Le ratio entre les deux est un signal honnete de la qualite de la
    detection.
    """
    primary, collateral = [], []
    by_column: dict[str, int] = manifest_info["by_column"]
    by_source: dict[str, int] = manifest_info["by_source"]
    targeted_columns_per_src: dict[str, set[str]] = defaultdict(set)
    for key in by_column.keys():
        src, col = key.split(":", 1)
        targeted_columns_per_src[src].add(col)

    for src, vlist in viols_by_src.items():
        for v in vlist:
            exp = v["expectation"]
            kwargs = v.get("kwargs", {})
            entry = {**v, "source": src}

            is_primary = False
            col = kwargs.get("column")
            col_list = kwargs.get("column_list")
            col_set = kwargs.get("column_set")

            if col is not None:
                if col in targeted_columns_per_src.get(src, set()):
                    is_primary = True
            elif col_list:
                for c in col_list:
                    if c in targeted_columns_per_src.get(src, set()):
                        is_primary = True
                        break
            elif col_set is not None:
                # expect_table_columns_to_match_set : echec = mismatch de
                # schema. Vrai positif uniquement pour schema_drift.
                if ctype == "schema_drift" and src in by_source:
                    is_primary = True
            elif exp == "loader_parse":
                # Loader pyarrow en echec sur une source ciblee = violation
                # contractuelle structuree (cas invalid_type / source_b).
                if src in by_source:
                    is_primary = True

            if is_primary:
                primary.append(entry)
            else:
                collateral.append(entry)
    return primary, collateral


# ---------------------------------------------------------------------------
# Calcul des metriques par type
# ---------------------------------------------------------------------------

def compute_metrics(by_type: dict) -> list[dict]:
    # Reference dedup (calcule une fois) : run propre de reference
    # e2e_test_20260421_181824 sert de "baseline naturelle" pour le
    # nombre de doublons que la generation synthetique produit
    # spontanement. Le delta vs ce nombre signale la corruption duplicate
    # injectee, que la deduplication Silver corrige silencieusement et
    # que le QG ne peut pas voir directement (ajouter une expectation
    # critique sur Bronze creerait des faux positifs sur les ~10k
    # doublons naturels du dataset clean).
    REF_RUN_ID = "e2e_test_20260421_181824"
    ref_silver_counts = load_silver_counts(REF_RUN_ID)
    ref_dedup = {
        "source_a": get_dedup_count(ref_silver_counts, "source_a"),
        "source_b": get_dedup_count(ref_silver_counts, "source_b"),
        "source_c": get_dedup_count(ref_silver_counts, "source_c"),
    }

    rows_out: list[dict] = []
    for ctype in sorted(by_type.keys()):
        configs = by_type[ctype]
        baseline = configs.get("baseline", {})
        governed = configs.get("governed", {})

        manifest_info = load_manifest_breakdown(ctype)
        injected = manifest_info["total"]

        layer = governed.get("detection_layer", "")
        detection_binary = 1 if layer in ("bronze", "silver") else 0

        # Charge les violations governed
        viols_by_src: dict = {}
        if layer in ("bronze", "silver"):
            report = load_qg_report(governed["run_id"], layer)
            viols_by_src = extract_violations(report)
        primary, collateral = split_violations(ctype, viols_by_src, manifest_info)

        # Total des comptes "extractibles" (count != None)
        primary_count = sum(v["count"] for v in primary if v["count"] is not None)
        primary_count_unknown = sum(1 for v in primary if v["count"] is None)
        collateral_count = sum(v["count"] for v in collateral if v["count"] is not None)
        primary_violations_n = len(primary)

        true_positive_detection = 1 if primary_violations_n > 0 else 0

        # Volumetric rate : seulement informatif quand count disponible
        if primary_count > 0 and injected > 0:
            volumetric_rate = primary_count / injected
        else:
            volumetric_rate = None

        # KPI deltas (baseline only : Gold non produit en governed)
        def f_or_none(v: str) -> float | None:
            if v is None or v == "":
                return None
            try:
                return float(v)
            except ValueError:
                return None

        kpi_cols = [
            "delta_dim_produit_pct",
            "delta_dim_client_pct",
            "delta_fact_transactions_pct",
            "delta_fact_evenements_pct",
        ]
        baseline_deltas = {c: f_or_none(baseline.get(c, "")) for c in kpi_cols}
        non_null = [abs(v) for v in baseline_deltas.values() if v is not None]
        kpi_avg_abs = sum(non_null) / len(non_null) if non_null else None
        kpi_max_abs = max(non_null) if non_null else None

        # Durees
        base_dur = f_or_none(baseline.get("dag_duration_seconds", "")) or 0.0
        gov_dur = f_or_none(governed.get("dag_duration_seconds", "")) or 0.0
        relative_duration_pct = None
        if base_dur > 0:
            relative_duration_pct = (gov_dur - base_dur) / base_dur * 100.0

        # Mesure pre/post deduplication Silver. Contournement honnete
        # pour la corruption duplicate, que le QG ne peut pas voir
        # directement (la dedup transform_silver corrige le defaut
        # silencieusement). On compare le nombre de lignes que Silver
        # supprime par dedup au nombre attendu sur des donnees clean
        # (run de reference). Le delta exposera la corruption.
        base_silver_counts = load_silver_counts(baseline.get("run_id", ""))
        gov_silver_counts = load_silver_counts(governed.get("run_id", ""))
        baseline_dedup_a = get_dedup_count(base_silver_counts, "source_a")
        baseline_dedup_b = get_dedup_count(base_silver_counts, "source_b")
        gov_dedup_a = get_dedup_count(gov_silver_counts, "source_a")
        gov_dedup_b = get_dedup_count(gov_silver_counts, "source_b")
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
            "manifest_sources": ",".join(sorted(manifest_info["by_source"].keys())),
            # Detection
            "detection_layer": layer or "none",
            "qg_blocked_dag": detection_binary,
            "true_positive_detection": true_positive_detection,
            "primary_violations_n": primary_violations_n,
            "primary_violations_row_count": primary_count if primary_count > 0 else None,
            "primary_violations_count_unknown": primary_count_unknown,
            "collateral_violations_row_count": collateral_count if collateral_count > 0 else None,
            "volumetric_detection_rate": volumetric_rate,
            "qg_bronze_critical_failed": baseline.get("qg_bronze_critical_failed") or governed.get("qg_bronze_critical_failed") or 0,
            "qg_silver_critical_failed": baseline.get("qg_silver_critical_failed") or governed.get("qg_silver_critical_failed") or 0,
            # Statuts DAG
            "baseline_dag_status": baseline.get("dag_status", ""),
            "governed_dag_status": governed.get("dag_status", ""),
            # Durees
            "baseline_duration_s": base_dur,
            "governed_duration_s": gov_dur,
            "relative_duration_pct": relative_duration_pct,
            # KPI deltas (baseline)
            "baseline_delta_dim_produit_pct": baseline_deltas["delta_dim_produit_pct"],
            "baseline_delta_dim_client_pct": baseline_deltas["delta_dim_client_pct"],
            "baseline_delta_fact_transactions_pct": baseline_deltas["delta_fact_transactions_pct"],
            "baseline_delta_fact_evenements_pct": baseline_deltas["delta_fact_evenements_pct"],
            "baseline_kpi_avg_abs_pct": kpi_avg_abs,
            "baseline_kpi_max_abs_pct": kpi_max_abs,
            # Outcome governed (Gold non produit = pipeline protege)
            "governed_gold_produced": 1 if (governed.get("gold_rows") or "0") not in ("0", "", None) else 0,
            # Mesure pre/post dedup Silver (fix S8 #1 pour duplicate)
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

def write_metrics_csv(rows: list[dict]) -> Path:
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
            row_norm = {k: ("" if v is None else v) for k, v in r.items()}
            w.writerow(row_norm)
    log.info("Ecrit : %s (%d lignes, %d colonnes)", out, len(rows), len(cols))
    return out


def render_figures(rows: list[dict]) -> list[Path]:
    """4 graphiques comparant baseline vs governed par type."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    FIGURES_DIR.mkdir(parents=True, exist_ok=True)
    types = [r["corruption_type"] for r in rows]
    paths: list[Path] = []

    # --- 1. Detection par type (binaire qg_blocked vs true_positive) ---------
    fig, ax = plt.subplots(figsize=(9, 5))
    qg_blocked = [r["qg_blocked_dag"] for r in rows]
    true_pos = [r["true_positive_detection"] for r in rows]
    x = range(len(types))
    width = 0.38
    ax.bar([i - width / 2 for i in x], qg_blocked, width=width,
           label="DAG bloque par la QG", color="#3a86ff")
    ax.bar([i + width / 2 for i in x], true_pos, width=width,
           label="Detection sur la corruption injectee", color="#06a77d")
    ax.set_xticks(list(x))
    ax.set_xticklabels(types, rotation=30, ha="right")
    ax.set_ylim(0, 1.2)
    ax.set_ylabel("Indicateur (0 ou 1)")
    ax.set_title("S8 - Detection par type de corruption (governed)")
    ax.legend(loc="upper right")
    ax.grid(axis="y", linestyle=":", alpha=0.5)
    fig.tight_layout()
    p = FIGURES_DIR / "detection_per_type.png"
    fig.savefig(p, dpi=140)
    plt.close(fig)
    paths.append(p)
    log.info("Figure : %s", p)

    # --- 2. Ecart relatif KPI (baseline) -------------------------------------
    fig, ax = plt.subplots(figsize=(11, 5))
    kpi_keys = [
        ("baseline_delta_dim_produit_pct", "dim_produit"),
        ("baseline_delta_dim_client_pct", "dim_client"),
        ("baseline_delta_fact_transactions_pct", "fact_transactions"),
        ("baseline_delta_fact_evenements_pct", "fact_evenements"),
    ]
    n = len(kpi_keys)
    width = 0.18
    colors = ["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728"]
    for i, (key, label) in enumerate(kpi_keys):
        vals = [r[key] if r[key] is not None else 0.0 for r in rows]
        offset = (i - (n - 1) / 2) * width
        ax.bar([j + offset for j in range(len(types))], vals, width=width,
               label=label, color=colors[i])
    ax.set_xticks(range(len(types)))
    ax.set_xticklabels(types, rotation=30, ha="right")
    ax.axhline(0, color="black", linewidth=0.6)
    ax.set_ylabel("Ecart relatif vs run de reference (%)")
    ax.set_title("S8 - Ecart relatif des volumes Gold (baseline vs reference)")
    ax.legend(loc="best", fontsize=8)
    ax.grid(axis="y", linestyle=":", alpha=0.5)
    fig.tight_layout()
    p = FIGURES_DIR / "kpi_delta_baseline.png"
    fig.savefig(p, dpi=140)
    plt.close(fig)
    paths.append(p)
    log.info("Figure : %s", p)

    # --- 3. Duree baseline vs governed ---------------------------------------
    fig, ax = plt.subplots(figsize=(10, 5))
    base_dur = [r["baseline_duration_s"] for r in rows]
    gov_dur = [r["governed_duration_s"] for r in rows]
    width = 0.38
    ax.bar([i - width / 2 for i in range(len(types))], base_dur, width=width,
           label="baseline (sans QG)", color="#a4c2f4")
    ax.bar([i + width / 2 for i in range(len(types))], gov_dur, width=width,
           label="governed (avec QG)", color="#ffb84d")
    ax.set_xticks(range(len(types)))
    ax.set_xticklabels(types, rotation=30, ha="right")
    ax.set_ylabel("Duree DAG (s)")
    ax.set_title("S8 - Duree d'execution par type (baseline vs governed)")
    ax.legend(loc="best")
    ax.grid(axis="y", linestyle=":", alpha=0.5)
    fig.tight_layout()
    p = FIGURES_DIR / "duration_compare.png"
    fig.savefig(p, dpi=140)
    plt.close(fig)
    paths.append(p)
    log.info("Figure : %s", p)

    # --- 4. Volume de violations critiques rapportees ------------------------
    fig, ax = plt.subplots(figsize=(10, 5))
    primary = [r["primary_violations_row_count"] or 0 for r in rows]
    collateral = [r["collateral_violations_row_count"] or 0 for r in rows]
    width = 0.38
    ax.bar([i - width / 2 for i in range(len(types))], primary, width=width,
           label="Violations sur la corruption injectee", color="#06a77d")
    ax.bar([i + width / 2 for i in range(len(types))], collateral, width=width,
           label="Violations collaterales (autres sources/expectations)",
           color="#bbbbbb")
    ax.set_xticks(range(len(types)))
    ax.set_xticklabels(types, rotation=30, ha="right")
    ax.set_yscale("symlog")
    ax.set_ylabel("Lignes flaguees par les QG (echelle symlog)")
    ax.set_title("S8 - Volume de violations critiques rapportees (governed)")
    ax.legend(loc="best", fontsize=9)
    ax.grid(axis="y", linestyle=":", alpha=0.5)
    fig.tight_layout()
    p = FIGURES_DIR / "violations_count.png"
    fig.savefig(p, dpi=140)
    plt.close(fig)
    paths.append(p)
    log.info("Figure : %s", p)

    return paths


def write_analysis_md(rows: list[dict]) -> Path:
    """Synthese Markdown des corruptions mal ou non detectees."""
    ANALYSIS_DIR.mkdir(parents=True, exist_ok=True)
    out = ANALYSIS_DIR / "detection_analysis.md"

    by_type = {r["corruption_type"]: r for r in rows}

    lines: list[str] = []
    lines.append("# Analyse S8 - detection effective des corruptions\n")
    lines.append("Source : `experiments/results.csv` (campagne 6, 14 runs) ")
    lines.append("croise avec `data/corrupted_exp/<type>/_manifest.jsonl` et ")
    lines.append("les rapports QG `reports/{bronze,silver}_report_<run_id>.json`.\n")

    lines.append("## Tableau de synthese\n")
    lines.append("| Type | Layer | DAG bloque | Detection vraie | Cout (lignes flaguees) | Surcout duree |")
    lines.append("|---|---|---|---|---|---|")
    for r in rows:
        layer = r["detection_layer"]
        blocked = "oui" if r["qg_blocked_dag"] else "non"
        true_pos = "oui" if r["true_positive_detection"] else "non"
        rc = r["primary_violations_row_count"]
        rc_str = f"{int(rc):,}".replace(",", " ") if rc else "non extractible"
        rd = r["relative_duration_pct"]
        rd_str = f"{rd:+.1f}%" if rd is not None else "n/a"
        lines.append(
            f"| {r['corruption_type']} | {layer} | {blocked} | {true_pos} | {rc_str} | {rd_str} |"
        )
    lines.append("")

    lines.append("**Lecture** :")
    lines.append("- *DAG bloque* indique que la QG a stoppe le pipeline (signal binaire " +
                 "`detection_layer in {bronze, silver}`).")
    lines.append("- *Detection vraie* indique qu'au moins une expectation primaire " +
                 "(en correspondance avec la corruption injectee, sur la source ciblee " +
                 "par le manifest) a echoue. C'est plus strict que le simple blocage.")
    lines.append("- Le compte de lignes flaguees est extrait des messages QG quand le " +
                 "format le permet (null, doublons, non parsables, non numeriques). " +
                 "Pour les violations de bornes min/max, le message ne contient pas " +
                 "le nombre de lignes hors plage : la valeur est marquee `non extractible`.\n")

    # Detail par type problematique ou non detecte
    lines.append("## Cas par cas\n")
    order = ["schema_drift", "null_spike", "impossible_value", "invalid_type",
             "outlier", "duplicate", "late_data"]
    for ctype in order:
        if ctype not in by_type:
            continue
        r = by_type[ctype]
        lines.append(f"### `{ctype}`\n")
        manifest_info = load_manifest_breakdown(ctype)
        sources_str = ", ".join(f"{s} ({n:,} entrees)".replace(",", " ")
                                for s, n in sorted(manifest_info["by_source"].items()))
        lines.append(f"- **Sources ciblees par le manifest** : {sources_str}.")
        lines.append(f"- **Layer de blocage** : `{r['detection_layer']}`.")
        lines.append(f"- **Status DAG** : baseline={r['baseline_dag_status']}, " +
                     f"governed={r['governed_dag_status']}.")
        rd = r["relative_duration_pct"]
        rd_str = f"{rd:+.1f}%" if rd is not None else "n/a"
        lines.append(f"- **Duree relative governed vs baseline** : {rd_str} " +
                     f"(baseline={r['baseline_duration_s']:.0f}s, " +
                     f"governed={r['governed_duration_s']:.0f}s).")

        # Diagnostic
        if ctype == "schema_drift":
            lines.append("- **Diagnostic** : detection vraie indirecte. La corruption " +
                         "renomme `customer_state -> state` (source_a) et " +
                         "`event_type -> type` (source_b) dans une fraction de fichiers. " +
                         "Le pandas `concat` aligne par nom de colonne et remplit avec " +
                         "NaN les fichiers ou la colonne d'origine n'existe plus, ce qui " +
                         "fait echouer `expect_column_values_to_not_be_null` sur " +
                         "`customer_state` (71 951 nulls) et `event_type` (464 501 nulls). " +
                         "L'expectation `expect_table_columns_to_match_set` passe avec " +
                         "succes parce qu'elle est en mode `exact_match: false` " +
                         "(les colonnes manquantes sont detectees, mais l'ajout " +
                         "d'une colonne supplementaire `injected_flag` / `ip_address` " +
                         "ne l'est pas).")
            lines.append("- **Cause de detection** : `expect_column_values_to_not_be_null` " +
                         "sur les colonnes critiques. La detection est obtenue par " +
                         "ricochet, pas par `expect_table_columns_to_match_set`.")
            lines.append("- **Limite (avant fix S8)** : la portion `extra column` de la " +
                         "corruption schema_drift (7 entrees `injected_flag` source_a + " +
                         "6 entrees `ip_address` source_b dans le manifest) n'etait pas " +
                         "detectee par le contrat. Deux causes : (i) `exact_match: false` " +
                         "autorise les colonnes inattendues ; (ii) le moteur " +
                         "`validate_bronze.py` ignorait de toute facon le kwarg " +
                         "`exact_match` et ne faisait qu'un subset-check.")
            lines.append("- **Fix S8 applique** : `validate_bronze.py` respecte maintenant " +
                         "`exact_match` et signale les colonnes inattendues. Les suites " +
                         "`bronze_source_a.json` et `bronze_source_b.json` sont passees en " +
                         "`exact_match: true`. Le test unitaire confirme la detection des " +
                         "colonnes supplementaires. Une nouvelle campagne ferait remonter " +
                         "`expect_table_columns_to_match_set` en violation primaire pour " +
                         "schema_drift, en plus de la detection actuelle par " +
                         "`expect_column_values_to_not_be_null`.")
        elif ctype == "null_spike":
            lines.append("- **Diagnostic** : detection vraie via " +
                         "`expect_column_values_to_not_be_null` sur les colonnes ciblees " +
                         "(`order_id`, `customer_id`, `event_id`, etc.). Les comptes " +
                         "rapportes (~9k sur source_a, ~140k sur source_b) sont " +
                         "coherents avec le manifest.")
            lines.append("- **Cause de detection** : contrat Bronze couvre les champs critiques.")
        elif ctype == "impossible_value":
            lines.append("- **Diagnostic** : detection vraie via " +
                         "`expect_column_values_to_be_between min_value=0` (prix negatifs), " +
                         "`expect_column_values_to_be_in_set` (`payment_type` hors enum), " +
                         "`expect_column_values_to_match_regex` (`customer_state` hors `^[A-Z]{2}$`).")
            lines.append("- **Cause de detection** : contrat Bronze couvre les bornes min, " +
                         "les enums et les patterns.")
        elif ctype == "invalid_type":
            lines.append("- **Diagnostic** : detection vraie en deux etapes. Sur source_a, " +
                         "la coercion numerique de `validate_bronze.py` flague les " +
                         "valeurs non numeriques (~45k sur `price`, ~45k sur " +
                         "`freight_value`). Sur source_b, le loader pyarrow plante en " +
                         "lisant des JSONL ou `timestamp` mute de string a number, " +
                         "exception capturee comme violation contractuelle structuree.")
            lines.append("- **Cause de detection** : extension de `expect_column_values_to_be_between` " +
                         "(coercion explicite) + capture de `pa_json.read_json` comme violation, " +
                         "deux fixes appliques pendant la campagne (campagne 6).")
        elif ctype == "outlier":
            lines.append("- **Diagnostic** : detection vraie en Silver via les nouvelles " +
                         "bornes superieures `expect_column_values_to_be_between max_value` " +
                         "(`price <= 100 000`, `freight_value <= 10 000`, " +
                         "`payment_value <= 100 000`). Les pics observes (`max=40,9 M`, " +
                         "`max=2,9 M`, `max=138,7 M`) depassent largement le seuil.")
            lines.append("- **Cause de detection** : ajout de `max_value` dans `silver_source_a.json`. " +
                         "Sans cet ajout, la corruption etait totalement invisible pour le contrat " +
                         "(le contrat Bronze d'origine n'avait que `min_value=0`).")
            lines.append("- **Limite** : le compte de lignes hors borne n'est pas extrait du " +
                         "message QG (format `min=X > seuil` sans cardinalite). Seul le pic " +
                         "max est rapporte.")
        elif ctype == "duplicate":
            base_d_a = r.get("baseline_silver_dropped_dedup_a")
            ref_d_a = r.get("ref_silver_dropped_dedup_a")
            ex_d_a = r.get("excess_silver_dropped_dedup_a")
            lines.append("- **Diagnostic** : detection mal posee au niveau du QG. La " +
                         "corruption cible `source_a` (44 853 lignes dupliquees), or " +
                         "`transform_silver` applique un " +
                         "`Window.partitionBy(order_id, product_id) row_number=1` qui " +
                         "supprime mecaniquement ces doublons avant la QG Silver. Le " +
                         "contrat `expect_compound_columns_to_be_unique` sur " +
                         "(order_id, product_id) passe donc avec succes : la corruption " +
                         "n'est pas vue par les expectations.")
            lines.append("- **Ce qui apparait dans le rapport Silver governed** : " +
                         "13 353 doublons `event_id` dans source_b et 11 105 timestamps " +
                         "non parsables. Or `source_b` n'est PAS ciblee par `duplicate` " +
                         "(manifest exclusivement sur source_a). Ces nombres reapparaissent " +
                         "a l'identique dans `outlier` et `late_data`. Diagnostic precis " +
                         "(verifie en S8) : ces signaux sont des partitions Silver " +
                         "residuelles laissees par les campagnes precedentes. " +
                         "`spark.sql.sources.partitionOverwriteMode = dynamic` ne supprime " +
                         "que les partitions reproduites par le DataFrame courant ; les " +
                         "partitions ecrites par un run anterieur (par exemple year=2022 " +
                         "issu d'une campagne late_data passee) persistent et sont " +
                         "concatenees a la lecture par `validate_silver`. Ce n'est ni " +
                         "un bug du generateur (`uuid.uuid4().hex` produit des event_id " +
                         "uniques par construction, verifie sur 4,3M evenements clean) " +
                         "ni un bug de la transformation Silver, mais un defaut " +
                         "d'hygiene de campagne.")
            ex_str = (f"{ex_d_a:,}".replace(",", " ") if ex_d_a is not None else "n/a")
            base_str = (f"{base_d_a:,}".replace(",", " ") if base_d_a is not None else "n/a")
            ref_str = (f"{ref_d_a:,}".replace(",", " ") if ref_d_a is not None else "n/a")
            lines.append("- **Mesure exploitable post-dedup (fix S8)** : `transform_silver` " +
                         "trace le nombre de lignes supprimees par dedup dans " +
                         "`reports/silver_counts_<run_id>.json`. Pour `duplicate__baseline`, " +
                         f"`source_a.dropped_dedup = {base_str}` lignes contre " +
                         f"`{ref_str}` pour le run de reference. Le surplus " +
                         f"`{ex_str}` correspond directement a la corruption " +
                         "injectee (manifest = 44 853 entrees source_a).")
            lines.append("- **Cause racine** : la deduplication transform_silver est une " +
                         "operation de nettoyage legitime, pas un defaut. Ajouter une " +
                         "expectation critique `expect_compound_columns_to_be_unique` sur " +
                         "Bronze creerait un faux positif systematique : le dataset clean " +
                         "synthetique contient deja ~10 000 doublons naturels (verifie " +
                         "dans le run de reference). La detection se fait donc " +
                         "necessairement post-dedup, en comparant la cardinalite " +
                         "supprimee a la baseline naturelle.")
            lines.append("- **Piste de correction operationnelle (non appliquee, " +
                         "documentee)** : nettoyer `s3a://lakehouse/silver/source_b/` " +
                         "avant chaque campagne pour eliminer les partitions " +
                         "residuelles, ou repasser `partitionOverwriteMode` en `static` " +
                         "pour les jobs experimentaux. Pour les fixes appliques en S8, " +
                         "voir `experiments/analysis/pipeline_minor_fixes.md`.")
        elif ctype == "late_data":
            lines.append("- **Diagnostic du run campagne 6 (avant fix S8)** : la corruption " +
                         "cible `source_b/timestamp` (560 255 decalages de +/- 180 jours). " +
                         "Les decalages produisent des ISO dates valides, donc parsables. " +
                         "L'expectation `expect_column_values_to_be_between` sur `timestamp` " +
                         "devrait les voir, mais l'ancienne version de `validate_bronze.py` " +
                         "faisait un early-return sur les 11 105 timestamps non-parsables " +
                         "prealables et n'executait jamais le check de bornes. Le run " +
                         "campagne 6 a donc echoue sur la non-parseabilite, pas sur les " +
                         "decalages.")
            lines.append("- **Fix S8 applique** : `validate_bronze.py` accumule maintenant " +
                         "les findings (non-parseables + valeurs hors fenetre) au lieu de " +
                         "court-circuiter. Le test unitaire confirme que sur un melange de " +
                         "timestamps parsables/non-parsables et hors fenetre, les trois " +
                         "comptes sont remontes simultanement. Une nouvelle campagne ferait " +
                         "remonter en plus du compte `non parsables` un compte " +
                         "`valeurs > max` ou `< min` correspondant aux decalages reels.")
            lines.append("- **Limite restante** : la fenetre `[2023-04-01, 2025-04-30]` " +
                         "englobe la quasi-totalite des decalages possibles (la donnee va " +
                         "deja jusqu'au 2025-03-31, +/-180 jours reste dans ou pres de la " +
                         "fenetre). Pour une detection plus stricte de `late_data`, " +
                         "introduire une expectation de coherence `year(timestamp) == " +
                         "year_partition` capturerait le decalage par rapport au fichier " +
                         "d'origine.")
        lines.append("")

    # KPI metier (baseline)
    lines.append("## Ecart relatif des KPI metier (baseline)\n")
    lines.append("Pour les runs *baseline* (`enable_quality_gates=false`), Gold est calcule. " +
                 "L'ecart est mesure par rapport au run de reference " +
                 "`e2e_test_20260421_181824` (donnees propres, generees au meme `--scale`).\n")
    lines.append("Les runs *governed* dont la QG a bloque la pipeline ne produisent " +
                 "PAS de Gold. Le \"ecart KPI\" n'est donc pas defini : l'observable est " +
                 "\"Gold protege / non publie\" (`gold_rows = 0`). C'est l'effet attendu de " +
                 "la gouvernance.\n")
    lines.append("| Type | dim_produit | dim_client | fact_transactions | fact_evenements | max abs |")
    lines.append("|---|---|---|---|---|---|")
    for r in rows:
        def fmt(v):
            return f"{v:+.2f}%" if v is not None else "n/a"
        max_abs = r["baseline_kpi_max_abs_pct"]
        lines.append(
            f"| {r['corruption_type']} | "
            f"{fmt(r['baseline_delta_dim_produit_pct'])} | "
            f"{fmt(r['baseline_delta_dim_client_pct'])} | "
            f"{fmt(r['baseline_delta_fact_transactions_pct'])} | "
            f"{fmt(r['baseline_delta_fact_evenements_pct'])} | "
            f"{(f'{max_abs:.2f}%' if max_abs is not None else 'n/a')} |"
        )
    lines.append("")

    # Note importante sur la reference
    lines.append("**Note importante** : le run de reference " +
                 "`e2e_test_20260421_181824` a ete execute en avril sur `data/generated/` " +
                 "a un certain `--scale`, et la campagne 6 sur `data/corrupted_exp/<type>/` " +
                 "a un `--scale` potentiellement different (l'ecart `+56,4%` sur " +
                 "`fact_evenements` apparait sur tous les baselines, y compris " +
                 "`schema_drift` qui ne touche pas le volume des evenements). Cette " +
                 "composante systematique est due a la regeneration du dataset, pas " +
                 "a la corruption. Les comparaisons type-par-type restent valides en " +
                 "ordre relatif (par delta a `schema_drift` qui est le \"placebo\" " +
                 "le plus inoffensif), mais en valeur absolue elles incorporent ce biais.")
    lines.append("")

    # Surcout
    lines.append("## Difference de duree governed vs baseline\n")
    lines.append("Le terme \"surcout gouvernee\" sous-entend que la gouvernance ralentirait " +
                 "le pipeline. La realite observee est en deux regimes : pour les corruptions " +
                 "detectees en Bronze (4 types sur 7), la gouvernance est ~80% plus rapide " +
                 "parce qu'elle court-circuite le pipeline tot. Pour les corruptions " +
                 "detectees en Silver (3 types sur 7), la gouvernance presente un surcout " +
                 "leger (+2 a +5%) parce que le pipeline a deja paye le cout de l'ecriture " +
                 "Silver avant que la QG ne bloque.\n")
    lines.append("| Type | baseline (s) | governed (s) | delta (governed - baseline)/baseline |")
    lines.append("|---|---|---|---|")
    for r in rows:
        rd = r["relative_duration_pct"]
        rd_str = f"{rd:+.1f}%" if rd is not None else "n/a"
        lines.append(
            f"| {r['corruption_type']} | "
            f"{r['baseline_duration_s']:.0f} | "
            f"{r['governed_duration_s']:.0f} | "
            f"{rd_str} |"
        )
    lines.append("")
    lines.append("La lecture honnete : les 4 types detectes en Bronze " +
                 "(schema_drift, null_spike, impossible_value, invalid_type) economisent " +
                 "~80% du temps. Les 3 types qui transitent par Silver " +
                 "(outlier, duplicate, late_data) presentent un surcout leger " +
                 "(+2.2% a +5.4%) parce que la QG bloque apres ecriture Silver. " +
                 "Le surcout reste petit en valeur absolue (~50 a 110 secondes) et " +
                 "doit etre mis en regard du benefice : Gold n'est pas pollue.")
    lines.append("")

    # Limites de l'analyse
    lines.append("## Limites de cette analyse\n")
    lines.append("- Le compte de lignes hors borne pour `expect_column_values_to_be_between` " +
                 "(min/max) n'est pas extrait des messages QG car le format actuel ne le " +
                 "contient pas. Pour `outlier` notamment, on connait le pic (max=40 M sur " +
                 "price) mais pas la cardinalite. Une evolution future de `validate_bronze.py` " +
                 "pourrait stocker `n_rows_violating` dans le message.")
    lines.append("- Le run de reference et la campagne 6 ne sont pas issus du *meme* dataset " +
                 "synthetique : un biais systematique de +56% sur `fact_evenements` apparait " +
                 "sur tous les baselines, y compris ceux qui ne touchent pas la source B.")
    lines.append("- Aucune mesure CPU/RAM par run n'a ete collectee. Le \"cout\" de la " +
                 "gouvernance n'est apprehende que par la duree DAG.")
    lines.append("- Les seuils retenus pour les nouvelles expectations Silver (`max_value=100 000` " +
                 "sur prix, fenetre [2023-04-01, 2025-04-30] sur timestamps) sont conservateurs " +
                 "et protegent le golden path. Un seuil plus serre attraperait davantage de " +
                 "valeurs, au prix d'un risque accru de faux positifs.")
    lines.append("")

    out.write_text("\n".join(lines), encoding="utf-8")
    log.info("Ecrit : %s (%d lignes)", out, len(lines))
    return out


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    by_type = load_results()

    # Couverture : 7 types attendus ?
    expected = {"schema_drift", "null_spike", "duplicate", "outlier",
                "late_data", "impossible_value", "invalid_type"}
    seen = set(by_type.keys())
    missing = expected - seen
    extra = seen - expected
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
