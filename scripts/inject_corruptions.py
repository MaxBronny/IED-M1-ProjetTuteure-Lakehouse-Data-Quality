# =====================================================================
# Nom : scripts/inject_corruptions.py
# Rôle : Injecte des corruptions contrôlées (sept types) dans les données et produit un manifest de vérité terrain (protocole expérimental).
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : python3 scripts/inject_corruptions.py --type <type> [...] (ou via run_experiments.py)
# =====================================================================

"""Injecte des corruptions controlees dans ``data/generated/``.

Ce script prend en entree le repertoire des donnees propres produites par
``scripts/generate_data.py`` et ecrit dans un repertoire de sortie
distinct une copie corrompue des trois sources heterogenes du projet
(Source A CSV, Source B JSONL, Source C Parquet). Il produit en outre un
manifest JSONL de verite terrain decrivant exactement chaque corruption
injectee. Ce manifest sert de reference dans le protocole experimental
de la semaine S7 pour mesurer les taux de detection des quality gates.

Les donnees d'entree ne sont jamais modifiees : seules des lectures sont
effectuees sur ``data/generated/`` et toutes les ecritures vont dans le
repertoire ``--output-dir``.

Sept types de corruption sont couverts, conformement au cahier des
charges du projet :

1. ``schema_drift``     : renommage ou ajout de colonne au niveau fichier.
2. ``null_spike``       : valeurs nulles injectees sur des colonnes
                          declarees non-null.
3. ``duplicate``        : lignes dupliquees (violation d'unicite pour
                          Source B, redondance pour A et C).
4. ``outlier``          : valeurs numeriques extremes (multiplication
                          par un facteur dependant de la severite).
5. ``late_data``        : horodatage en dehors de la fenetre temporelle
                          attendue du fichier (jour pour A/B, mois pour C).
6. ``impossible_value`` : valeur hors plage (prix negatif, poids negatif,
                          enum invalide, code etat non conforme au regex).
7. ``invalid_type``     : valeur d'un type incompatible avec la colonne
                          (string dans un champ numerique, int dans un
                          champ timestamp ; pour Parquet : cast d'une
                          colonne entiere en string au niveau fichier).

La CLI permet de parametrer finement les taux par type et la severite.
Tous les tirages aleatoires sont pilotes par ``--seed`` pour la
reproductibilite.

Usage
-----
::

    python scripts/inject_corruptions.py \
        --input-dir data/generated \
        --output-dir data/corrupted \
        --rate 0.01 \
        --severity medium \
        --seed 42

Format du manifest JSONL (une ligne par corruption injectee) ::

    {
      "run_id": "20260424T144532Z_8f3a1c",
      "seed": 42,
      "severity": "medium",
      "source": "source_a",
      "file": "transactions_2023-04-02.csv",
      "type": "null_spike",
      "line": 17,               # 1-based, null si non applicable
      "row_key": "2e7a8482...", # valeur de la cle naturelle, ou null
      "column": "price",        # null si non applicable
      "old_value": 39.99,       # null si non applicable
      "new_value": null,        # null si non applicable
      "details": {}             # contexte additionnel specifique au type
    }

Code retour :
    0  injection reussie (manifest ecrit).
    2  erreur technique (repertoire manquant, ecriture impossible, etc.).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import shutil
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

import numpy as np
import pandas as pd


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("inject_corruptions")


# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

CORRUPTION_TYPES: tuple[str, ...] = (
    "schema_drift",
    "null_spike",
    "duplicate",
    "outlier",
    "late_data",
    "impossible_value",
    "invalid_type",
)
SEVERITY_LEVELS: tuple[str, ...] = ("low", "medium", "high")
DEFAULT_SOURCES: tuple[str, ...] = ("source_a", "source_b", "source_c")

# Profils de severite. ``rate_mult`` amplifie les taux, ``outlier_mult``
# l'amplitude des valeurs aberrantes, ``late_days`` le decalage temporel,
# ``neg_magnitude`` la taille des valeurs impossibles negatives.
SEVERITY_PROFILES: dict[str, dict[str, float]] = {
    "low":    {"rate_mult": 0.5, "outlier_mult": 1.0e2, "late_days": 30.0,  "neg_magnitude": 1.0e2},
    "medium": {"rate_mult": 1.0, "outlier_mult": 1.0e4, "late_days": 180.0, "neg_magnitude": 1.0e3},
    "high":   {"rate_mult": 2.0, "outlier_mult": 1.0e6, "late_days": 365.0, "neg_magnitude": 1.0e5},
}

# Ordre d'application. ``duplicate`` ajoute des lignes en fin de frame ;
# ``schema_drift`` modifie le set de colonnes : tous deux se font en
# dernier pour ne pas perturber les injecteurs cellule-par-cellule.
INJECTION_ORDER: tuple[str, ...] = (
    "null_spike",
    "impossible_value",
    "outlier",
    "late_data",
    "invalid_type",
    "duplicate",
    "schema_drift",
)


# ---------------------------------------------------------------------------
# Dataclasses de configuration
# ---------------------------------------------------------------------------

@dataclass
class Rates:
    """Taux de corruption. ``base`` sert de defaut pour les types sans override."""

    base: float = 0.01
    schema_drift: float | None = None
    null_spike: float | None = None
    duplicate: float | None = None
    outlier: float | None = None
    late_data: float | None = None
    impossible_value: float | None = None
    invalid_type: float | None = None

    def for_type(self, corruption_type: str) -> float:
        """Taux pour un type donne : surcharge --rate-<type> si fournie, sinon le taux de base."""
        if corruption_type not in CORRUPTION_TYPES:
            raise ValueError(f"Unknown corruption type: {corruption_type}")
        override = getattr(self, corruption_type)
        return float(self.base if override is None else override)


@dataclass
class Context:
    """Etat global d'un run d'injection."""

    run_id: str
    seed: int
    severity: str
    rates: Rates
    rng: np.random.Generator
    manifest: "ManifestWriter"

    @property
    def profile(self) -> dict[str, float]:
        """Profil de severite courant (multiplicateurs de taux et d'amplitude)."""
        return SEVERITY_PROFILES[self.severity]

    def effective_rate(self, corruption_type: str) -> float:
        """Taux applique = rate_type x rate_mult (severite), borne a [0, 1]."""
        raw = self.rates.for_type(corruption_type) * self.profile["rate_mult"]
        return float(min(1.0, max(0.0, raw)))


@dataclass(frozen=True)
class SourceConfig:
    """Config immuable d'une source.

    Les listes de colonnes decoulent strictement des contrats
    ``contracts/*.yaml`` et du comportement observe de
    ``scripts/generate_data.py``. Une corruption cellule-par-cellule ne
    sera jamais appliquee a une colonne absente du fichier lu (garde-fou
    ``if col in df.columns``).
    """

    name: str
    file_format: str              # "csv" | "jsonl" | "parquet"
    cadence: str                  # "day" | "month"
    glob_pattern: str
    row_key_col: str
    ts_col: str
    non_null_cols: tuple[str, ...]
    outlier_cols: tuple[str, ...]
    positive_cols: tuple[str, ...]
    impossible_enum: tuple[tuple[str, tuple[Any, ...]], ...]
    schema_drift_renames: tuple[tuple[str, str], ...]
    schema_drift_extra_col: str
    invalid_type_cells: tuple[tuple[str, Any], ...]
    invalid_type_cast_col: str | None


SOURCE_A = SourceConfig(
    name="source_a",
    file_format="csv",
    cadence="day",
    glob_pattern="transactions_*.csv",
    row_key_col="order_id",
    ts_col="order_purchase_timestamp",
    non_null_cols=("order_id", "customer_id", "customer_state", "price", "product_id"),
    outlier_cols=("price", "freight_value", "payment_value"),
    positive_cols=("price", "freight_value", "payment_value"),
    impossible_enum=(
        ("customer_state", ("XX", "ZZZ", "999", "??")),
        ("payment_type", ("crypto", "bitcoin", "gift_card", "unknown")),
    ),
    schema_drift_renames=(("customer_state", "state"),),
    schema_drift_extra_col="injected_flag",
    invalid_type_cells=(
        ("price", "abc"),
        ("order_purchase_timestamp", "not-a-date"),
        ("freight_value", "NaNish"),
    ),
    invalid_type_cast_col=None,  # non applicable au CSV (pas de schema contraint)
)

SOURCE_B = SourceConfig(
    name="source_b",
    file_format="jsonl",
    cadence="day",
    glob_pattern="events_*.jsonl",
    row_key_col="event_id",
    ts_col="timestamp",
    non_null_cols=("event_id", "user_id", "event_type", "session_id"),
    outlier_cols=(),  # pas de champ numerique naturel dans source_b
    positive_cols=(),
    impossible_enum=(
        ("event_type", ("unknown", "scroll", "hover", "download")),
    ),
    schema_drift_renames=(("event_type", "type"),),
    schema_drift_extra_col="ip_address",
    invalid_type_cells=(
        ("timestamp", 1234567),        # int dans un champ timestamp string
        ("metadata", "a-string"),      # string dans un champ object imbrique
    ),
    invalid_type_cast_col=None,
)

SOURCE_C = SourceConfig(
    name="source_c",
    file_format="parquet",
    cadence="month",
    glob_pattern="products_*.parquet",
    row_key_col="product_id",
    ts_col="valid_from",
    non_null_cols=("product_id", "valid_from"),
    outlier_cols=(
        "product_weight_g", "product_length_cm",
        "product_height_cm", "product_width_cm",
        "unit_price",
    ),
    positive_cols=(
        "product_weight_g", "product_length_cm",
        "product_height_cm", "product_width_cm",
        "product_photos_qty", "unit_price",
    ),
    impossible_enum=(),  # source_c n'a pas d'enum dans le contrat
    schema_drift_renames=(),  # on utilisera uniquement l'ajout de colonne
    schema_drift_extra_col="injected_flag",
    invalid_type_cells=(),  # Parquet est fortement type : pas de cellule individuelle
    invalid_type_cast_col="product_weight_g",
)

SOURCE_CONFIGS: dict[str, SourceConfig] = {
    "source_a": SOURCE_A,
    "source_b": SOURCE_B,
    "source_c": SOURCE_C,
}


# ---------------------------------------------------------------------------
# Manifest JSONL
# ---------------------------------------------------------------------------

class ManifestWriter:
    """Ecrit les entrees manifest au fil de l'eau, une par ligne JSON."""

    def __init__(self, path: Path):
        """Prepare l'ecrivain (fichier ouvert seulement a l'entree du ``with``)."""
        self.path = path
        self._fh = None
        self.count = 0
        self.counts_by_type: dict[str, int] = {t: 0 for t in CORRUPTION_TYPES}
        self.counts_by_source: dict[str, int] = {}

    def __enter__(self) -> "ManifestWriter":
        """Ouvre le fichier manifest en ecriture (cree les dossiers parents)."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self.path.open("w", encoding="utf-8")
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        """Ferme le fichier manifest, meme en cas d'exception dans le ``with``."""
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def write(self, entry: dict) -> None:
        """Ecrit une entree (une ligne JSON) et met a jour les compteurs.

        Les compteurs par type et par source servent au recapitulatif de
        fin de run et au controle de coherence avec ``collect_results.py``.
        """
        if self._fh is None:
            raise RuntimeError("ManifestWriter is not opened")
        line = json.dumps(entry, ensure_ascii=False, default=_json_default)
        self._fh.write(line)
        self._fh.write("\n")
        self.count += 1
        self.counts_by_type[entry["type"]] = self.counts_by_type.get(entry["type"], 0) + 1
        src = entry.get("source", "?")
        self.counts_by_source[src] = self.counts_by_source.get(src, 0) + 1

    def write_all(self, entries: Iterable[dict]) -> None:
        """Ecrit une sequence d'entrees via :meth:`write`."""
        for e in entries:
            self.write(e)


def _json_default(obj: Any) -> Any:
    """Serializer tolerant pour Timestamp, numpy scalars, Path, etc."""
    if isinstance(obj, (pd.Timestamp, datetime)):
        return obj.isoformat()
    if isinstance(obj, np.generic):
        return obj.item()
    if isinstance(obj, (np.ndarray, pd.Series)):
        return obj.tolist()
    if isinstance(obj, Path):
        return str(obj)
    return str(obj)


def _sanitize_value(v: Any) -> Any:
    """Rend une valeur JSON-serialisable et remplace NaN/NaT par None."""
    if v is None:
        return None
    if isinstance(v, float) and np.isnan(v):
        return None
    if isinstance(v, pd.Timestamp):
        if pd.isna(v):
            return None
        return v.isoformat()
    if isinstance(v, datetime):
        return v.isoformat()
    if isinstance(v, np.generic):
        return v.item()
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    return v


def make_entry(
    ctx: Context,
    *,
    source: str,
    file: str,
    type_: str,
    line: int | None = None,
    row_key: str | None = None,
    column: str | None = None,
    old_value: Any = None,
    new_value: Any = None,
    details: dict | None = None,
) -> dict:
    """Construit une entree de manifest (verite terrain d'UNE corruption).

    Chaque entree localise precisement la corruption (source, fichier,
    ligne, cle metier, colonne) et conserve l'ancienne et la nouvelle
    valeur. C'est cette granularite qui permet ensuite de comparer ce que
    les quality gates detectent a ce qui a reellement ete injecte.
    """
    return {
        "run_id": ctx.run_id,
        "seed": ctx.seed,
        "severity": ctx.severity,
        "source": source,
        "file": file,
        "type": type_,
        "line": line,
        "row_key": row_key,
        "column": column,
        "old_value": _sanitize_value(old_value),
        "new_value": _sanitize_value(new_value),
        "details": details or {},
    }


# ---------------------------------------------------------------------------
# Helpers de run
# ---------------------------------------------------------------------------

def build_run_id() -> str:
    """Identifiant de run d'injection : horodatage UTC + suffixe aleatoire court."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}_{uuid.uuid4().hex[:6]}"


def reset_output_dir(output_dir: Path) -> None:
    """Reinitialise proprement le dossier de sortie (idempotence)."""
    if output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)


def _row_key(df: pd.DataFrame, idx: int, key_col: str) -> str | None:
    """Cle metier de la ligne ``idx`` (ex. order_id), ou None si absente/NaN.

    Best-effort volontaire : le manifest reste exploitable meme quand la
    colonne cle a elle-meme ete corrompue ou supprimee.
    """
    if key_col not in df.columns:
        return None
    try:
        val = df.iat[idx, df.columns.get_loc(key_col)]
    except (IndexError, KeyError):
        return None
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    return str(val)


def _pick_row_indices(ctx: Context, n: int, rate: float) -> list[int]:
    """Tire les lignes a corrompre : Bernoulli(rate) par ligne, RNG seedee.

    Le tirage par ligne (plutot qu'un quota fixe) reproduit des corruptions
    reparties naturellement dans le fichier ; la graine du Context rend la
    selection rejouable a l'identique (reproductibilite du protocole).
    """
    if n == 0 or rate <= 0:
        return []
    mask = ctx.rng.random(n) < rate
    return [int(i) for i in np.where(mask)[0]]


def expected_window(cfg: SourceConfig, filename: str) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Fenetre temporelle attendue dans le fichier, deduite du pattern."""
    if cfg.cadence == "day":
        m = re.search(r"(\d{4}-\d{2}-\d{2})", filename)
        if not m:
            return pd.Timestamp.min, pd.Timestamp.max
        day = pd.Timestamp(m.group(1))
        end = day + pd.Timedelta(days=1) - pd.Timedelta(microseconds=1)
        return day, end
    if cfg.cadence == "month":
        m = re.search(r"(\d{4}-\d{2})(?!-\d)", filename)
        if not m:
            return pd.Timestamp.min, pd.Timestamp.max
        start = pd.Timestamp(m.group(1) + "-01")
        end_of_month = start + pd.offsets.MonthEnd(0)
        end = end_of_month.normalize() + pd.Timedelta(days=1) - pd.Timedelta(microseconds=1)
        return start, end
    return pd.Timestamp.min, pd.Timestamp.max


# ---------------------------------------------------------------------------
# Loaders / writers
# ---------------------------------------------------------------------------

def load_file(cfg: SourceConfig, path: Path) -> pd.DataFrame:
    """Charge un fichier source en DataFrame selon le format declare (csv/jsonl/parquet).

    Le JSONL est lu ligne a ligne (json.loads) plutot que via pandas pour
    preserver fidelement les objets imbriques (champ ``metadata`` de source_b).
    """
    if cfg.file_format == "csv":
        return pd.read_csv(path)
    if cfg.file_format == "jsonl":
        rows: list[dict] = []
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                s = line.strip()
                if s:
                    rows.append(json.loads(s))
        return pd.DataFrame(rows)
    if cfg.file_format == "parquet":
        return pd.read_parquet(path)
    raise ValueError(f"Unsupported file format: {cfg.file_format}")


def write_file(cfg: SourceConfig, df: pd.DataFrame, path: Path) -> None:
    """Ecrit le DataFrame corrompu dans le format d'origine de la source.

    En JSONL, les NaN pandas sont reconvertis en ``null`` JSON : un NaN
    serialise tel quel produirait un JSON invalide et fausserait le test
    (echec de parsing au lieu de la corruption voulue).
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    if cfg.file_format == "csv":
        df.to_csv(path, index=False)
        return
    if cfg.file_format == "jsonl":
        with path.open("w", encoding="utf-8") as fh:
            for rec in df.to_dict(orient="records"):
                clean = {}
                for k, v in rec.items():
                    if isinstance(v, float) and pd.isna(v):
                        clean[k] = None
                    else:
                        clean[k] = v
                fh.write(json.dumps(clean, ensure_ascii=False, default=_json_default))
                fh.write("\n")
        return
    if cfg.file_format == "parquet":
        df.to_parquet(path, index=False)
        return
    raise ValueError(f"Unsupported file format: {cfg.file_format}")


# ---------------------------------------------------------------------------
# Injecteurs : cellule-par-cellule (operent sur DataFrame modifie in place)
# ---------------------------------------------------------------------------

def inject_null_spike(
    df: pd.DataFrame,
    cfg: SourceConfig,
    ctx: Context,
    filename: str,
    taken: set[tuple[int, str]],
) -> list[dict]:
    """Remet NaN/None sur des colonnes declarees non-null."""
    rate = ctx.effective_rate("null_spike")
    cols = [c for c in cfg.non_null_cols if c in df.columns]
    if rate == 0 or df.empty or not cols:
        return []
    indices = _pick_row_indices(ctx, len(df), rate)
    entries: list[dict] = []
    for i in indices:
        col = cols[int(ctx.rng.integers(0, len(cols)))]
        if (i, col) in taken:
            continue
        taken.add((i, col))
        col_loc = df.columns.get_loc(col)
        old = df.iat[i, col_loc]
        new_value = np.nan if pd.api.types.is_numeric_dtype(df[col]) else None
        try:
            df.iat[i, col_loc] = new_value
        except (ValueError, TypeError):
            df[col] = df[col].astype(object)
            df.iat[i, col_loc] = None
        entries.append(make_entry(
            ctx, source=cfg.name, file=filename, type_="null_spike",
            line=i + 1, row_key=_row_key(df, i, cfg.row_key_col),
            column=col, old_value=old, new_value=None,
        ))
    return entries


def inject_impossible_value(
    df: pd.DataFrame,
    cfg: SourceConfig,
    ctx: Context,
    filename: str,
    taken: set[tuple[int, str]],
) -> list[dict]:
    """Injecte des valeurs hors plage ou hors enum."""
    rate = ctx.effective_rate("impossible_value")
    if rate == 0 or df.empty:
        return []
    entries: list[dict] = []

    # 1. Valeurs negatives sur des colonnes declarees positives.
    neg_magnitude = float(ctx.profile["neg_magnitude"])
    pos_cols = [c for c in cfg.positive_cols if c in df.columns]
    if pos_cols:
        indices = _pick_row_indices(ctx, len(df), rate)
        for i in indices:
            col = pos_cols[int(ctx.rng.integers(0, len(pos_cols)))]
            if (i, col) in taken:
                continue
            taken.add((i, col))
            col_loc = df.columns.get_loc(col)
            old = df.iat[i, col_loc]
            new_value = -float(ctx.rng.uniform(1.0, neg_magnitude))
            try:
                df.iat[i, col_loc] = new_value
            except (ValueError, TypeError):
                df[col] = df[col].astype(object)
                df.iat[i, col_loc] = new_value
            entries.append(make_entry(
                ctx, source=cfg.name, file=filename, type_="impossible_value",
                line=i + 1, row_key=_row_key(df, i, cfg.row_key_col),
                column=col, old_value=old, new_value=new_value,
                details={"rule": "negative_on_positive_column"},
            ))

    # 2. Valeurs hors enum / regex.
    for col, invalid_values in cfg.impossible_enum:
        if col not in df.columns or not invalid_values:
            continue
        indices = _pick_row_indices(ctx, len(df), rate)
        for i in indices:
            if (i, col) in taken:
                continue
            taken.add((i, col))
            col_loc = df.columns.get_loc(col)
            old = df.iat[i, col_loc]
            new_value = invalid_values[int(ctx.rng.integers(0, len(invalid_values)))]
            try:
                df.iat[i, col_loc] = new_value
            except (ValueError, TypeError):
                df[col] = df[col].astype(object)
                df.iat[i, col_loc] = new_value
            entries.append(make_entry(
                ctx, source=cfg.name, file=filename, type_="impossible_value",
                line=i + 1, row_key=_row_key(df, i, cfg.row_key_col),
                column=col, old_value=old, new_value=new_value,
                details={"rule": "out_of_enum_or_regex"},
            ))
    return entries


def inject_outlier(
    df: pd.DataFrame,
    cfg: SourceConfig,
    ctx: Context,
    filename: str,
    taken: set[tuple[int, str]],
) -> list[dict]:
    """Multiplie des valeurs numeriques par un facteur tres grand."""
    rate = ctx.effective_rate("outlier")
    cols = [c for c in cfg.outlier_cols if c in df.columns]
    if rate == 0 or df.empty or not cols:
        return []
    factor = float(ctx.profile["outlier_mult"])
    indices = _pick_row_indices(ctx, len(df), rate)
    entries: list[dict] = []
    for i in indices:
        col = cols[int(ctx.rng.integers(0, len(cols)))]
        if (i, col) in taken:
            continue
        taken.add((i, col))
        col_loc = df.columns.get_loc(col)
        old = df.iat[i, col_loc]
        try:
            old_float = float(old)
        except (TypeError, ValueError):
            continue
        if np.isnan(old_float):
            continue
        new_value = old_float * factor if old_float != 0 else factor
        try:
            df.iat[i, col_loc] = new_value
        except (ValueError, TypeError):
            df[col] = df[col].astype(object)
            df.iat[i, col_loc] = new_value
        entries.append(make_entry(
            ctx, source=cfg.name, file=filename, type_="outlier",
            line=i + 1, row_key=_row_key(df, i, cfg.row_key_col),
            column=col, old_value=old, new_value=new_value,
            details={"factor": factor},
        ))
    return entries


def inject_late_data(
    df: pd.DataFrame,
    cfg: SourceConfig,
    ctx: Context,
    filename: str,
    taken: set[tuple[int, str]],
) -> list[dict]:
    """Decale un horodatage hors de la fenetre attendue du fichier."""
    rate = ctx.effective_rate("late_data")
    col = cfg.ts_col
    if rate == 0 or df.empty or col not in df.columns:
        return []
    offset_days = int(ctx.profile["late_days"])
    start, end = expected_window(cfg, filename)
    indices = _pick_row_indices(ctx, len(df), rate)
    entries: list[dict] = []
    for i in indices:
        if (i, col) in taken:
            continue
        taken.add((i, col))
        col_loc = df.columns.get_loc(col)
        old = df.iat[i, col_loc]
        direction = 1 if ctx.rng.random() < 0.5 else -1
        try:
            old_ts = pd.Timestamp(old)
        except (TypeError, ValueError):
            old_ts = start
        new_ts = old_ts + pd.Timedelta(days=direction * offset_days)
        if pd.notna(start) and pd.notna(end) and start <= new_ts <= end:
            new_ts = start - pd.Timedelta(days=offset_days)
        if pd.api.types.is_datetime64_any_dtype(df[col]):
            try:
                df.iat[i, col_loc] = new_ts
            except (ValueError, TypeError):
                df[col] = df[col].astype(object)
                df.iat[i, col_loc] = new_ts.isoformat()
        else:
            df.iat[i, col_loc] = new_ts.isoformat()
        entries.append(make_entry(
            ctx, source=cfg.name, file=filename, type_="late_data",
            line=i + 1, row_key=_row_key(df, i, cfg.row_key_col),
            column=col, old_value=old, new_value=new_ts,
            details={
                "expected_window_start": start.isoformat() if pd.notna(start) else None,
                "expected_window_end": end.isoformat() if pd.notna(end) else None,
                "offset_days": direction * offset_days,
            },
        ))
    return entries


def inject_invalid_type(
    df: pd.DataFrame,
    cfg: SourceConfig,
    ctx: Context,
    filename: str,
    taken: set[tuple[int, str]],
) -> list[dict]:
    """Injecte des valeurs de type incompatible.

    * Pour CSV et JSONL : on remplace des cellules individuelles par une
      valeur d'un type different (string dans un champ numerique, int
      dans un timestamp string, string dans un sous-objet metadata).
    * Pour Parquet : on cast une colonne entiere en string au niveau
      fichier (approche file-level, necessaire car Parquet est
      fortement type). Une entree manifest resume alors la corruption
      au niveau fichier (``line`` et ``row_key`` a null).
    """
    rate = ctx.effective_rate("invalid_type")
    if rate == 0 or df.empty:
        return []
    entries: list[dict] = []

    # --- Parquet : cast colonne entiere (file-level) ----------------------
    if cfg.invalid_type_cast_col is not None and cfg.invalid_type_cast_col in df.columns:
        if ctx.rng.random() < rate:
            col = cfg.invalid_type_cast_col
            original_dtype = str(df[col].dtype)
            df[col] = df[col].astype(str)
            entries.append(make_entry(
                ctx, source=cfg.name, file=filename, type_="invalid_type",
                line=None, row_key=None, column=col,
                old_value=None, new_value=None,
                details={
                    "rule": "column_dtype_casted_to_string",
                    "original_dtype": original_dtype,
                    "new_dtype": "string",
                },
            ))

    # --- CSV / JSONL : cellule individuelle --------------------------------
    for col, bad_value in cfg.invalid_type_cells:
        if col not in df.columns:
            continue
        indices = _pick_row_indices(ctx, len(df), rate)
        for i in indices:
            if (i, col) in taken:
                continue
            taken.add((i, col))
            col_loc = df.columns.get_loc(col)
            old = df.iat[i, col_loc]
            if not pd.api.types.is_object_dtype(df[col]):
                df[col] = df[col].astype(object)
                col_loc = df.columns.get_loc(col)
            df.iat[i, col_loc] = bad_value
            entries.append(make_entry(
                ctx, source=cfg.name, file=filename, type_="invalid_type",
                line=i + 1, row_key=_row_key(df, i, cfg.row_key_col),
                column=col, old_value=old, new_value=bad_value,
                details={"rule": "incompatible_cell_type"},
            ))
    return entries


# ---------------------------------------------------------------------------
# Injecteurs : row-level ou file-level
# ---------------------------------------------------------------------------

def inject_duplicate(
    df: pd.DataFrame,
    cfg: SourceConfig,
    ctx: Context,
    filename: str,
) -> tuple[pd.DataFrame, list[dict]]:
    """Duplique des lignes existantes.

    Les lignes sont clonees telles quelles (y compris la PK lorsqu'elle
    existe), ce qui viole l'unicite sur Source B (``event_id``) et
    cree de la redondance sur Source A / Source C.
    """
    rate = ctx.effective_rate("duplicate")
    if rate == 0 or df.empty:
        return df, []
    indices = _pick_row_indices(ctx, len(df), rate)
    if not indices:
        return df, []
    duplicates = df.iloc[indices].copy()
    original_len = len(df)
    df = pd.concat([df, duplicates], ignore_index=True)
    entries: list[dict] = []
    for offset, src_idx in enumerate(indices):
        new_idx = original_len + offset
        entries.append(make_entry(
            ctx, source=cfg.name, file=filename, type_="duplicate",
            line=new_idx + 1,
            row_key=_row_key(df, new_idx, cfg.row_key_col),
            column=None, old_value=None, new_value=None,
            details={"duplicated_from_line": src_idx + 1},
        ))
    return df, entries


def inject_schema_drift(
    df: pd.DataFrame,
    cfg: SourceConfig,
    ctx: Context,
    filename: str,
) -> tuple[pd.DataFrame, list[dict]]:
    """Applique une deviation de schema au niveau fichier.

    Deux strategies possibles (tirees chacune a probabilite ``rate``) :

    * Renommer une des colonnes declarees (ex: ``customer_state`` ->
      ``state``). Casse ``expect_table_columns_to_match_set`` et
      ``expect_column_to_exist``.
    * Ajouter une colonne supplementaire (ex: ``injected_flag``). Plus
      benin, mais detectable par ``expect_table_columns_to_match_set``
      en mode strict.
    """
    rate = ctx.effective_rate("schema_drift")
    if rate == 0:
        return df, []
    entries: list[dict] = []
    if cfg.schema_drift_renames and ctx.rng.random() < rate:
        old_name, new_name = cfg.schema_drift_renames[
            int(ctx.rng.integers(0, len(cfg.schema_drift_renames)))
        ]
        if old_name in df.columns and new_name not in df.columns:
            df = df.rename(columns={old_name: new_name})
            entries.append(make_entry(
                ctx, source=cfg.name, file=filename, type_="schema_drift",
                line=None, row_key=None, column=old_name,
                old_value=old_name, new_value=new_name,
                details={"rule": "column_renamed"},
            ))
    if cfg.schema_drift_extra_col and ctx.rng.random() < rate:
        new_col = cfg.schema_drift_extra_col
        if new_col not in df.columns:
            df[new_col] = True
            entries.append(make_entry(
                ctx, source=cfg.name, file=filename, type_="schema_drift",
                line=None, row_key=None, column=new_col,
                old_value=None, new_value=True,
                details={"rule": "extra_column_added"},
            ))
    return df, entries


# ---------------------------------------------------------------------------
# Dispatch par type
# ---------------------------------------------------------------------------

def apply_injection_pipeline(
    df: pd.DataFrame,
    cfg: SourceConfig,
    ctx: Context,
    filename: str,
) -> pd.DataFrame:
    """Applique les sept injecteurs dans l'ordre canonique."""
    taken: set[tuple[int, str]] = set()

    CELL_INJECTORS: dict[str, Callable] = {
        "null_spike": inject_null_spike,
        "impossible_value": inject_impossible_value,
        "outlier": inject_outlier,
        "late_data": inject_late_data,
        "invalid_type": inject_invalid_type,
    }

    for corruption_type in INJECTION_ORDER:
        if corruption_type in CELL_INJECTORS:
            fn = CELL_INJECTORS[corruption_type]
            entries = fn(df, cfg, ctx, filename, taken)
            ctx.manifest.write_all(entries)
        elif corruption_type == "duplicate":
            df, entries = inject_duplicate(df, cfg, ctx, filename)
            ctx.manifest.write_all(entries)
        elif corruption_type == "schema_drift":
            df, entries = inject_schema_drift(df, cfg, ctx, filename)
            ctx.manifest.write_all(entries)
    return df


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

def process_source(
    cfg: SourceConfig,
    input_dir: Path,
    output_dir: Path,
    ctx: Context,
    max_files: int | None,
) -> int:
    """Traite tous les fichiers d'une source. Retourne le nombre de fichiers ecrits."""
    src_in = input_dir / cfg.name
    src_out = output_dir / cfg.name
    src_out.mkdir(parents=True, exist_ok=True)

    files = sorted(src_in.glob(cfg.glob_pattern))
    if max_files and max_files > 0:
        files = files[:max_files]

    if not files:
        log.warning("[%s] aucun fichier trouve dans %s (pattern=%s)",
                    cfg.name, src_in, cfg.glob_pattern)
        return 0

    log.info("[%s] %d fichiers a traiter", cfg.name, len(files))
    count = 0
    for path in files:
        try:
            df = load_file(cfg, path)
        except Exception as exc:
            log.error("[%s] lecture impossible de %s : %s", cfg.name, path.name, exc)
            continue
        try:
            df = apply_injection_pipeline(df, cfg, ctx, path.name)
        except Exception as exc:
            log.exception("[%s] injection echouee sur %s : %s", cfg.name, path.name, exc)
            continue
        try:
            write_file(cfg, df, src_out / path.name)
        except Exception as exc:
            log.error("[%s] ecriture impossible de %s : %s", cfg.name, path.name, exc)
            continue
        count += 1
    log.info("[%s] %d fichiers ecrits dans %s", cfg.name, count, src_out)
    return count


def run(args: argparse.Namespace) -> int:
    """Point d'entree programmatique."""
    log.setLevel(args.log_level)

    input_dir: Path = args.input_dir
    output_dir: Path = args.output_dir
    manifest_path: Path = args.manifest_path or (output_dir / "_manifest.jsonl")

    if not input_dir.exists():
        log.error("Repertoire d'entree introuvable : %s", input_dir)
        return 2
    if input_dir.resolve() == output_dir.resolve():
        log.error("--output-dir doit etre distinct de --input-dir (%s)", input_dir)
        return 2
    try:
        output_dir.resolve().relative_to(input_dir.resolve())
        log.error("--output-dir (%s) ne peut pas etre sous --input-dir (%s)",
                  output_dir, input_dir)
        return 2
    except ValueError:
        pass  # output_dir n'est pas sous input_dir : bien.

    sources_requested = [s.strip() for s in args.sources.split(",") if s.strip()]
    unknown = [s for s in sources_requested if s not in SOURCE_CONFIGS]
    if unknown:
        log.error("Sources inconnues : %s. Options : %s",
                  unknown, list(SOURCE_CONFIGS))
        return 2

    rates = Rates(
        base=args.rate,
        schema_drift=args.rate_schema_drift,
        null_spike=args.rate_null_spike,
        duplicate=args.rate_duplicate,
        outlier=args.rate_outlier,
        late_data=args.rate_late_data,
        impossible_value=args.rate_impossible_value,
        invalid_type=args.rate_invalid_type,
    )

    run_id = build_run_id()
    rng = np.random.default_rng(args.seed)
    log.info("run_id=%s seed=%d severity=%s", run_id, args.seed, args.severity)
    log.info("taux effectifs (apres severite) :")
    preview_ctx = Context(
        run_id=run_id, seed=args.seed, severity=args.severity,
        rates=rates, rng=rng, manifest=None,  # type: ignore[arg-type]
    )
    for t in CORRUPTION_TYPES:
        log.info("    %-20s -> %.4f", t, preview_ctx.effective_rate(t))

    reset_output_dir(output_dir)

    with ManifestWriter(manifest_path) as manifest:
        ctx = Context(
            run_id=run_id, seed=args.seed, severity=args.severity,
            rates=rates, rng=rng, manifest=manifest,
        )
        total_files = 0
        for source_name in sources_requested:
            cfg = SOURCE_CONFIGS[source_name]
            total_files += process_source(
                cfg, input_dir, output_dir, ctx,
                max_files=args.max_files_per_source or None,
            )

        # Sources non ciblees : hardlink vers data/generated/<source>/ pour
        # que le dataset soit auto-suffisant. Sans cela, si un run experimental
        # ne ciblait par ex. que source_a, ingest_bronze ne reecrirait pas
        # les couches Bronze source_b/source_c sur MinIO et les donnees
        # corrompues d'un run anterieur pollueraient le pipeline suivant.
        # Les hardlinks n'occupent pas d'espace disque supplementaire et
        # preservent la conservation strictement en lecture de data/generated.
        for source_name in DEFAULT_SOURCES:
            if source_name in sources_requested:
                continue
            cfg = SOURCE_CONFIGS[source_name]
            src_dir = input_dir / source_name
            dst_dir = output_dir / source_name
            if not src_dir.is_dir():
                log.warning("[%s] source propre absente (%s), skip hardlink",
                            source_name, src_dir)
                continue
            dst_dir.mkdir(parents=True, exist_ok=True)
            src_files = sorted(src_dir.glob(cfg.glob_pattern))
            if args.max_files_per_source and args.max_files_per_source > 0:
                src_files = src_files[:args.max_files_per_source]
            n_linked = 0
            for src_file in src_files:
                dst_file = dst_dir / src_file.name
                if dst_file.exists():
                    dst_file.unlink()
                try:
                    os.link(src_file, dst_file)
                except OSError as exc:
                    log.warning("hardlink impossible %s -> %s (%s), fallback copie",
                                src_file, dst_file, exc)
                    shutil.copy2(src_file, dst_file)
                n_linked += 1
            log.info("[%s] %d fichiers propres hardlinkes depuis %s",
                     source_name, n_linked, src_dir)

        log.info("manifest ecrit : %s (%d entrees)", manifest.path, manifest.count)
        log.info("repartition par type :")
        for t in CORRUPTION_TYPES:
            log.info("    %-20s -> %d", t, manifest.counts_by_type.get(t, 0))
        log.info("repartition par source :")
        for s in sources_requested:
            log.info("    %-20s -> %d", s, manifest.counts_by_source.get(s, 0))
        log.info("%d fichiers corrompus ecrits dans %s", total_files, output_dir)

    return 0


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _rate_type(value: str) -> float:
    """Type argparse : taux de corruption valide dans [0, 1]."""
    f = float(value)
    if not 0.0 <= f <= 1.0:
        raise argparse.ArgumentTypeError(f"le taux doit etre dans [0, 1] (recu {f})")
    return f


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Construit et applique le parseur CLI (un flag --rate-<type> par corruption)."""
    parser = argparse.ArgumentParser(
        description=(
            "Injecte des corruptions controlees dans data/generated/ pour "
            "le protocole experimental S7. Produit une copie corrompue et "
            "un manifest JSONL de verite terrain."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--input-dir", type=Path, default=Path("data/generated"),
        help="Repertoire source (jamais modifie).",
    )
    parser.add_argument(
        "--output-dir", type=Path, default=Path("data/corrupted"),
        help="Repertoire de sortie (reinitialise a chaque run).",
    )
    parser.add_argument(
        "--manifest-path", type=Path, default=None,
        help="Chemin du manifest JSONL (defaut: <output-dir>/_manifest.jsonl).",
    )
    parser.add_argument(
        "--rate", type=_rate_type, default=0.01,
        help="Taux de base commun a tous les types (probabilite par ligne).",
    )
    for corruption_type in CORRUPTION_TYPES:
        parser.add_argument(
            f"--rate-{corruption_type.replace('_', '-')}",
            dest=f"rate_{corruption_type}",
            type=_rate_type, default=None,
            help=f"Surcharge du taux pour '{corruption_type}' (defaut: --rate).",
        )
    parser.add_argument(
        "--severity", choices=SEVERITY_LEVELS, default="medium",
        help="Amplifie taux et amplitudes (low < medium < high).",
    )
    parser.add_argument(
        "--seed", type=int, default=42,
        help="Graine aleatoire pour la reproductibilite.",
    )
    parser.add_argument(
        "--sources", type=str, default=",".join(DEFAULT_SOURCES),
        help="Liste des sources a traiter, separees par des virgules.",
    )
    parser.add_argument(
        "--max-files-per-source", type=int, default=0,
        help="Plafond de fichiers par source (0 = pas de limite ; utile pour tests rapides).",
    )
    parser.add_argument(
        "--log-level", default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Niveau de log.",
    )
    return parser.parse_args(argv)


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
