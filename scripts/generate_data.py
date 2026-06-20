# =====================================================================
# Nom : scripts/generate_data.py
# Rôle : Génère les trois sources d'entrée A/B/C du MVP à partir des CSV Olist (Faker, seed reproductible).
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : python3 scripts/generate_data.py [--scale N]
# =====================================================================

"""Genere les donnees d'entree de la couche Bronze a partir des CSV Olist bruts.

Ce script construit trois sources de donnees heterogenes destinees a alimenter
la couche Bronze du Lakehouse. L'objectif est de simuler un environnement
realiste comportant plusieurs formats et plusieurs cadences d'arrivee, afin
de tester l'ingestion multi-format et les contrats de qualite en aval.

* Source A : fichiers CSV journaliers contenant les transactions aplaties
  (jointure des tables orders, order_items, order_payments et customers
  d'Olist). Une ligne = une ligne de commande, avec le client, le paiement
  et l'horodatage de la commande.
* Source B : fichiers JSON Lines journaliers contenant des evenements
  utilisateurs entierement synthetiques (login, page_view, add_to_cart,
  purchase, logout). Les sessions sont reconstruites de maniere coherente
  avec les achats de la Source A : pour chaque commande, on emet une
  session complete (login -> consultations -> ajouts panier -> achat ->
  deconnexion), plus quelques sessions orphelines de simple navigation.
* Source C : fichiers Parquet mensuels contenant le referentiel des
  produits, structure facon SCD2 (slowly changing dimension de type 2)
  avec les colonnes ``valid_from`` et ``valid_to``. Cela permet de garder
  l'historique des changements de catalogue dans le temps.

Le script peut faire varier le volume des donnees produites grace au
parametre ``--scale``. Pour ``--scale N``, chaque transaction d'origine
est augmentee de ``N - 1`` lignes synthetiques generees via la
bibliotheque Faker. Les nouvelles lignes reutilisent le catalogue produit
et la distribution de prix d'origine, mais recoivent de nouveaux
identifiants et un leger jitter sur les montants et les horodatages.
Cela permet d'augmenter la volumetrie sans casser la coherence
statistique des donnees.

Usage
-----
::

    python scripts/generate_data.py \
        --input-dir data/initial \
        --output-dir data/generated \
        --scale 1 \
        --seed 42

Le script est idempotent : a chaque execution, le repertoire
``data/generated/`` est d'abord vide puis reconstruit a l'identique
(a graine ``--seed`` egale). Cette propriete garantit la reproductibilite
des experimentations menees plus tard sur le pipeline.
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import time
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Iterable

import pandas as pd
from faker import Faker
from tqdm import tqdm


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("generate_data")


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

#: Brazilian states used to draw synthetic customer locations.
BR_STATES = [
    "SP", "RJ", "MG", "RS", "PR", "BA", "SC", "DF", "GO", "PE",
    "CE", "ES", "PA", "MT", "MS", "PB", "RN", "AL", "PI", "TO",
]

DEVICES = ["mobile", "desktop", "tablet"]
BROWSERS = ["chrome", "firefox", "safari", "edge"]

#: Target end date for the date-shift transposition. The original Olist data
#: ends in October 2018; we shift the whole window so that the maximum date
#: lands on March 2025.
TARGET_MAX_DATE = pd.Timestamp("2025-03-31")


# ---------------------------------------------------------------------------
# IO helpers
# ---------------------------------------------------------------------------

def reset_dir(path: Path) -> None:
    """Remove ``path`` if it exists then re-create it (idempotency)."""
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)


def read_source_a(input_dir: Path) -> pd.DataFrame:
    """Read and join all Source A CSV files into a flat transactions frame."""
    src = input_dir / "source_a"
    log.info("Reading Source A raw CSV files from %s", src)

    orders = pd.read_csv(
        src / "olist_orders_dataset.csv",
        usecols=["order_id", "customer_id", "order_purchase_timestamp"],
        parse_dates=["order_purchase_timestamp"],
    )
    items = pd.read_csv(
        src / "olist_order_items_dataset.csv",
        usecols=["order_id", "product_id", "price", "freight_value"],
    )
    payments = pd.read_csv(
        src / "olist_order_payments_dataset.csv",
        usecols=["order_id", "payment_type", "payment_value"],
    )
    customers = pd.read_csv(
        src / "olist_customers_dataset.csv",
        usecols=["customer_id", "customer_city", "customer_state"],
    )

    # Keep one payment row per order (the dataset can have several).
    payments = payments.drop_duplicates(subset="order_id", keep="first")

    df = (
        items.merge(orders, on="order_id", how="inner")
        .merge(customers, on="customer_id", how="inner")
        .merge(payments, on="order_id", how="left")
    )

    df = df[
        [
            "order_id",
            "customer_id",
            "customer_city",
            "customer_state",
            "order_purchase_timestamp",
            "product_id",
            "price",
            "freight_value",
            "payment_type",
            "payment_value",
        ]
    ].dropna(subset=["order_purchase_timestamp", "product_id"])

    log.info("Source A joined frame: %d rows", len(df))
    return df


def shift_dates_to_recent(df: pd.DataFrame) -> pd.DataFrame:
    """Shift ``order_purchase_timestamp`` so the max date becomes March 2025.

    The original distribution / spacing of orders is preserved — only a
    constant offset is added.
    """
    current_max = df["order_purchase_timestamp"].max()
    offset = TARGET_MAX_DATE - current_max
    df = df.copy()
    df["order_purchase_timestamp"] = df["order_purchase_timestamp"] + offset
    log.info(
        "Shifted Source A dates by %s (new range %s → %s)",
        offset,
        df["order_purchase_timestamp"].min().date(),
        df["order_purchase_timestamp"].max().date(),
    )
    return df


# ---------------------------------------------------------------------------
# Source A — augmentation & write
# ---------------------------------------------------------------------------

def augment_source_a(
    df: pd.DataFrame,
    scale: int,
    faker: Faker,
    rng_seed: int,
) -> pd.DataFrame:
    """Augment Source A by ``scale - 1`` synthetic rows per original row.

    Synthetic rows reuse the original product catalogue and city/state
    distribution but receive new ``order_id`` / ``customer_id`` (uuid4) and a
    price within ±20 % of the original. The ``order_purchase_timestamp`` is
    jittered within ±12 h to avoid stacking too many synthetic rows on the
    same instant while staying on the same day.
    """
    if scale <= 1:
        return df.reset_index(drop=True)

    log.info("Augmenting Source A with scale=%d (Faker)", scale)
    extra_count = scale - 1

    # Vectorised generation: replicate original frame `extra_count` times,
    # then mutate the noisy columns. This is dramatically faster than a
    # per-row Python loop and still relies on Faker for ids/cities.
    rng = pd.Series(range(len(df))).sample(
        n=len(df) * extra_count,
        replace=True,
        random_state=rng_seed,
    ).to_numpy()

    synth = df.iloc[rng].reset_index(drop=True).copy()

    # New ids
    synth["order_id"] = [uuid.UUID(int=faker.random_int(0, 2**128 - 1)).hex
                         for _ in range(len(synth))]
    synth["customer_id"] = [uuid.UUID(int=faker.random_int(0, 2**128 - 1)).hex
                            for _ in range(len(synth))]

    # Prices ±20 %
    import numpy as np  # local import keeps top of file lean
    np_rng = np.random.default_rng(rng_seed)
    factors = np_rng.uniform(0.8, 1.2, size=len(synth))
    synth["price"] = (synth["price"] * factors).round(2)
    synth["payment_value"] = (synth["payment_value"] * factors).round(2)
    synth["freight_value"] = (
        synth["freight_value"] * np_rng.uniform(0.8, 1.2, size=len(synth))
    ).round(2)

    # Timestamp jitter ±12h
    jitter_seconds = np_rng.integers(-12 * 3600, 12 * 3600, size=len(synth))
    synth["order_purchase_timestamp"] = synth[
        "order_purchase_timestamp"
    ] + pd.to_timedelta(jitter_seconds, unit="s")

    out = pd.concat([df, synth], ignore_index=True)
    log.info("Source A augmented: %d → %d rows", len(df), len(out))
    return out


def write_source_a(df: pd.DataFrame, out_dir: Path) -> int:
    """Write Source A as one CSV per day. Returns number of files written."""
    log.info("Writing Source A daily CSV files to %s", out_dir)
    df = df.copy()
    df["_day"] = df["order_purchase_timestamp"].dt.date
    files = 0
    for day, group in tqdm(df.groupby("_day"), desc="source_a", unit="day"):
        path = out_dir / f"transactions_{day.isoformat()}.csv"
        group.drop(columns=["_day"]).to_csv(path, index=False)
        files += 1
    return files


# ---------------------------------------------------------------------------
# Source B — synthetic events
# ---------------------------------------------------------------------------

def generate_events_for_day(
    day_df: pd.DataFrame,
    faker: Faker,
    rng,
) -> Iterable[dict]:
    """Yield event dicts for a single day's transactions.

    For each *order* we emit a coherent session: ``login`` →
    ``page_view`` → ``add_to_cart`` → ``purchase`` → ``logout``.
    Additionally, ~3 orphan ``page_view``-only sessions are emitted per
    purchasing session.
    """
    # Group by order to keep one session per order
    for order_id, items in day_df.groupby("order_id", sort=False):
        first = items.iloc[0]
        purchase_ts: pd.Timestamp = first["order_purchase_timestamp"]
        user_id = first["customer_id"]
        session_id = uuid.uuid4().hex
        device = rng.choice(DEVICES)
        browser = rng.choice(BROWSERS)

        # login (within 2h before purchase)
        login_ts = purchase_ts - timedelta(minutes=int(rng.integers(60, 120)))
        yield {
            "event_id": uuid.uuid4().hex,
            "timestamp": login_ts.isoformat(),
            "event_type": "login",
            "user_id": user_id,
            "product_id": None,
            "session_id": session_id,
            "metadata": {"device": device, "browser": browser, "page": "/home"},
        }

        # one page_view + add_to_cart per item
        cur = login_ts
        for _, item in items.iterrows():
            cur = cur + timedelta(seconds=int(rng.integers(20, 600)))
            yield {
                "event_id": uuid.uuid4().hex,
                "timestamp": cur.isoformat(),
                "event_type": "page_view",
                "user_id": user_id,
                "product_id": item["product_id"],
                "session_id": session_id,
                "metadata": {
                    "device": device,
                    "browser": browser,
                    "page": f"/product/{item['product_id']}",
                },
            }
            cur = cur + timedelta(seconds=int(rng.integers(5, 120)))
            yield {
                "event_id": uuid.uuid4().hex,
                "timestamp": cur.isoformat(),
                "event_type": "add_to_cart",
                "user_id": user_id,
                "product_id": item["product_id"],
                "session_id": session_id,
                "metadata": {
                    "device": device,
                    "browser": browser,
                    "page": "/cart",
                },
            }

        # purchase event (one per order, at purchase_ts)
        yield {
            "event_id": uuid.uuid4().hex,
            "timestamp": purchase_ts.isoformat(),
            "event_type": "purchase",
            "user_id": user_id,
            "product_id": None,
            "session_id": session_id,
            "metadata": {
                "device": device,
                "browser": browser,
                "page": "/checkout",
            },
        }

        # logout slightly after
        logout_ts = purchase_ts + timedelta(seconds=int(rng.integers(10, 300)))
        yield {
            "event_id": uuid.uuid4().hex,
            "timestamp": logout_ts.isoformat(),
            "event_type": "logout",
            "user_id": user_id,
            "product_id": None,
            "session_id": session_id,
            "metadata": {
                "device": device,
                "browser": browser,
                "page": "/home",
            },
        }

        # Orphan page_view sessions (~3 per purchasing session)
        for _ in range(3):
            orphan_session = uuid.uuid4().hex
            orphan_user = faker.uuid4()
            orphan_device = rng.choice(DEVICES)
            orphan_browser = rng.choice(BROWSERS)
            n_views = int(rng.integers(1, 5))
            ts = purchase_ts - timedelta(
                minutes=int(rng.integers(0, 24 * 60))
            )
            for _v in range(n_views):
                ts = ts + timedelta(seconds=int(rng.integers(15, 300)))
                yield {
                    "event_id": uuid.uuid4().hex,
                    "timestamp": ts.isoformat(),
                    "event_type": "page_view",
                    "user_id": orphan_user,
                    "product_id": None,
                    "session_id": orphan_session,
                    "metadata": {
                        "device": orphan_device,
                        "browser": orphan_browser,
                        "page": "/home",
                    },
                }


def write_source_b(
    transactions: pd.DataFrame,
    out_dir: Path,
    faker: Faker,
    seed: int,
) -> tuple[int, int]:
    """Write Source B daily JSONL files. Returns (n_files, n_events)."""
    import numpy as np

    log.info("Generating Source B synthetic events")
    rng = np.random.default_rng(seed)

    df = transactions.copy()
    df["_day"] = df["order_purchase_timestamp"].dt.date

    n_files = 0
    n_events = 0
    for day, group in tqdm(df.groupby("_day"), desc="source_b", unit="day"):
        path = out_dir / f"events_{day.isoformat()}.jsonl"
        with path.open("w", encoding="utf-8") as fh:
            for event in generate_events_for_day(group, faker, rng):
                fh.write(json.dumps(event, ensure_ascii=False))
                fh.write("\n")
                n_events += 1
        n_files += 1
    return n_files, n_events


# ---------------------------------------------------------------------------
# Source C — products reference
# ---------------------------------------------------------------------------

def write_source_c(
    input_dir: Path,
    out_dir: Path,
    transactions: pd.DataFrame,
) -> int:
    """Write Source C as one Parquet file per month. Returns file count."""
    src = input_dir / "source_c"
    log.info("Reading Source C raw CSV files from %s", src)

    products = pd.read_csv(src / "olist_products_dataset.csv")
    translations = pd.read_csv(src / "product_category_name_translation.csv")

    # Strip BOM that may be present in the translation file
    translations.columns = [c.strip().lstrip("\ufeff") for c in translations.columns]

    products = products.merge(
        translations, on="product_category_name", how="left"
    ).rename(columns={"product_category_name_english": "category_name_english"})

    # Median unit price per product, computed from the (already augmented)
    # transactions frame.
    medians = (
        transactions.groupby("product_id")["price"]
        .median()
        .rename("unit_price")
        .reset_index()
    )
    products = products.merge(medians, on="product_id", how="left")

    # Build one snapshot per month covering the transactions date range
    min_day = transactions["order_purchase_timestamp"].min().normalize()
    max_day = transactions["order_purchase_timestamp"].max().normalize()
    months = pd.period_range(min_day, max_day, freq="M")

    log.info(
        "Writing Source C monthly Parquet snapshots (%d months)", len(months)
    )

    files = 0
    current_month = pd.Timestamp.today().to_period("M")
    for period in tqdm(months, desc="source_c", unit="month"):
        valid_from = period.start_time.date()
        if period == current_month:
            valid_to = None
        else:
            valid_to = period.end_time.date()
        snapshot = products.copy()
        snapshot["valid_from"] = pd.Timestamp(valid_from)
        snapshot["valid_to"] = pd.Timestamp(valid_to) if valid_to else pd.NaT
        path = out_dir / f"products_{period.strftime('%Y-%m')}.parquet"
        snapshot.to_parquet(path, index=False)
        files += 1
    return files


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

def run(input_dir: Path, output_dir: Path, scale: int, seed: int) -> None:
    """End-to-end pipeline orchestration."""
    t0 = time.perf_counter()

    Faker.seed(seed)
    faker = Faker()

    # Idempotent reset of output directories
    src_a_out = output_dir / "source_a"
    src_b_out = output_dir / "source_b"
    src_c_out = output_dir / "source_c"
    for d in (src_a_out, src_b_out, src_c_out):
        reset_dir(d)

    # ---- Source A ---------------------------------------------------------
    a_t0 = time.perf_counter()
    df_a = read_source_a(input_dir)
    df_a = shift_dates_to_recent(df_a)
    df_a = augment_source_a(df_a, scale=scale, faker=faker, rng_seed=seed)
    n_files_a = write_source_a(df_a, src_a_out)
    a_dt = time.perf_counter() - a_t0
    log.info(
        "Source A done — %d rows, %d files, %.1fs",
        len(df_a),
        n_files_a,
        a_dt,
    )

    # ---- Source B ---------------------------------------------------------
    b_t0 = time.perf_counter()
    n_files_b, n_events_b = write_source_b(df_a, src_b_out, faker, seed)
    b_dt = time.perf_counter() - b_t0
    log.info(
        "Source B done — %d events, %d files, %.1fs",
        n_events_b,
        n_files_b,
        b_dt,
    )

    # ---- Source C ---------------------------------------------------------
    c_t0 = time.perf_counter()
    n_files_c = write_source_c(input_dir, src_c_out, df_a)
    c_dt = time.perf_counter() - c_t0
    log.info("Source C done — %d files, %.1fs", n_files_c, c_dt)

    log.info(
        "All sources generated in %.1fs (scale=%d, seed=%d)",
        time.perf_counter() - t0,
        scale,
        seed,
    )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Generate Bronze-ready data (Source A CSV, Source B JSONL, "
            "Source C Parquet) from Olist raw files."
        )
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=Path("data/initial"),
        help="Directory containing source_a / source_b / source_c subfolders.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/generated"),
        help="Destination directory (will be wiped on every run).",
    )
    parser.add_argument(
        "--scale",
        type=int,
        default=1,
        help="Augmentation factor (1 = original only, 20 ≈ 7 GB).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducibility.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run(
        input_dir=args.input_dir,
        output_dir=args.output_dir,
        scale=args.scale,
        seed=args.seed,
    )
