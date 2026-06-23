# =====================================================================
# Nom : scripts/setup_superset_kpi_metier.py
# Rôle : Configure Superset (connexion Gold, dataset, charts) pour le dashboard KPI métier via l'API REST.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make setup-superset-kpi
# =====================================================================

"""Configure Superset pour le dashboard KPI metier de la S6.

Ce script configure Superset de bout-en-bout via son API REST v1 pour
que l'utilisateur arrive sur un dashboard "KPI metier" directement
utilisable apres execution. Il est concu pour etre idempotent :
chaque appel recree ou met a jour les objets existants sans les
dupliquer.

Sequence executee :

    1. Installation du driver psycopg2-binary dans le conteneur Superset
       (requis pour que Superset puisse parler au PostgreSQL ou les
       tables Gold ont ete materialisees).
    2. Login et recuperation d'un token JWT + CSRF.
    3. Creation de la connexion "Gold (PostgreSQL)" pointant sur le
       schema ``gold`` de la base airflow.
    4. Creation d'un dataset Superset pour ``gold.fact_transactions``
       (la seule table reellement necessaire pour les 4 KPI metier
       demandes par S6).
    5. Creation de 4 charts :
       * "CA total"                       - big_number_total, SUM(revenue)
       * "Nombre de transactions"         - big_number_total, SUM(nb_orders)
       * "CA par categorie"               - pie, groupby=category, SUM(revenue)
       * "Evolution du CA"                - line, x_axis=date, SUM(revenue)
    6. Creation du dashboard "KPI metier" qui positionne les 4 charts
       dans une grille 2x2.

Prerequis :
  - Stack Docker up (Superset sur http://localhost:8088)
  - Script export_gold_to_postgres.py deja execute (schema gold peuple)

Lancement typique :

    python3 scripts/setup_superset_kpi_metier.py

ou, via Makefile :

    make setup-superset-kpi

Variables d'environnement :

    SUPERSET_URL             (defaut : http://localhost:8088)
    SUPERSET_ADMIN_USER      (defaut : admin)
    SUPERSET_ADMIN_PASSWORD  (defaut : admin)
    POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_DB   (obligatoires)
    SUPERSET_CONTAINER       (defaut : lakehouse_superset)

Code retour :
    0  dashboard operationnel et accessible
    1  erreur au cours du setup (log explicite)
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import time
from typing import Any, Optional

import requests


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("setup_superset_kpi_metier")


# ---------------------------------------------------------------------------
# Constants / configuration
# ---------------------------------------------------------------------------

SUPERSET_URL = os.environ.get("SUPERSET_URL", "http://localhost:8088").rstrip("/")
SUPERSET_USER = os.environ.get("SUPERSET_ADMIN_USER", "admin")
SUPERSET_PWD = os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")
SUPERSET_CONTAINER = os.environ.get("SUPERSET_CONTAINER", "lakehouse_superset")

PG_USER = os.environ.get("POSTGRES_USER", "airflow")
PG_PWD = os.environ.get("POSTGRES_PASSWORD", "airflow")
PG_DB = os.environ.get("POSTGRES_DB", "airflow")
PG_HOST = os.environ.get("POSTGRES_HOST_SUPERSET", "postgres")  # hostname visible a Superset
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")

DB_NAME = "Gold (PostgreSQL)"
GOLD_SCHEMA = "gold"
DATASET_TABLE = "fact_transactions"

DASHBOARD_TITLE = "KPI metier"
DASHBOARD_SLUG = "kpi-metier"

CHART_CA = "CA total"
CHART_NB = "Nombre de transactions"
CHART_CATEGORIE = "CA par categorie"
CHART_EVOLUTION = "Evolution du CA"


# ---------------------------------------------------------------------------
# Helper : install psycopg2-binary dans le conteneur Superset
# ---------------------------------------------------------------------------

def ensure_psycopg2_in_superset() -> None:
    """pip install psycopg2-binary dans le venv Superset, si absent.

    Requis parce que l'image apache/superset:latest (Superset 6) n'embarque
    plus les drivers backend par defaut. Idempotent : pip skip si deja
    installe.
    """
    check = subprocess.run(
        ["docker", "exec", SUPERSET_CONTAINER,
         "/app/.venv/bin/python", "-c", "import psycopg2"],
        capture_output=True,
    )
    if check.returncode == 0:
        log.info("psycopg2 deja present dans Superset.")
        return

    log.info("Installation de psycopg2-binary dans le conteneur Superset ...")
    r = subprocess.run(
        ["docker", "exec", "-u", "0", SUPERSET_CONTAINER,
         "uv", "pip", "install", "--python", "/app/.venv/bin/python",
         "--quiet", "psycopg2-binary"],
        capture_output=True, text=True,
    )
    if r.returncode != 0:
        log.error("Echec uv pip install : %s", r.stderr)
        raise RuntimeError("Installation psycopg2-binary a echoue")
    log.info("psycopg2-binary installe.")


# ---------------------------------------------------------------------------
# SupersetClient : wrapper minimal autour de l'API REST v1
# ---------------------------------------------------------------------------

class SupersetClient:
    def __init__(self, url: str, user: str, password: str) -> None:
        self.url = url
        self.s = requests.Session()
        self.s.headers.update({"Referer": url})
        self._login(user, password)

    def _login(self, user: str, password: str) -> None:
        r = self.s.post(
            f"{self.url}/api/v1/security/login",
            json={"username": user, "password": password,
                  "provider": "db", "refresh": True},
            timeout=30,
        )
        r.raise_for_status()
        token = r.json()["access_token"]
        self.s.headers.update({"Authorization": f"Bearer {token}"})

        r = self.s.get(f"{self.url}/api/v1/security/csrf_token/", timeout=30)
        r.raise_for_status()
        self.s.headers.update({"X-CSRFToken": r.json()["result"]})
        log.info("Authentifie sur Superset (token + CSRF).")

    # --- generic helpers -------------------------------------------------

    def _list(self, endpoint: str, page_size: int = 100) -> list[dict]:
        """Paginate through /api/v1/<endpoint>/ and return all items."""
        results: list[dict] = []
        page = 0
        while True:
            rison = (
                "(order_column:changed_on_delta_humanized,"
                "order_direction:desc,"
                f"page:{page},page_size:{page_size})"
            )
            r = self.s.get(
                f"{self.url}/api/v1/{endpoint}/",
                params={"q": rison}, timeout=30,
            )
            r.raise_for_status()
            payload = r.json()
            chunk = payload.get("result", [])
            results.extend(chunk)
            if len(chunk) < page_size:
                break
            page += 1
        return results

    def _post(self, endpoint: str, body: dict) -> dict:
        r = self.s.post(f"{self.url}/api/v1/{endpoint}/", json=body, timeout=60)
        if r.status_code >= 400:
            log.error("POST %s -> %s : %s", endpoint, r.status_code, r.text)
            r.raise_for_status()
        return r.json()

    def _put(self, endpoint: str, obj_id: int, body: dict) -> dict:
        r = self.s.put(
            f"{self.url}/api/v1/{endpoint}/{obj_id}", json=body, timeout=60,
        )
        if r.status_code >= 400:
            log.error("PUT %s/%s -> %s : %s", endpoint, obj_id, r.status_code, r.text)
            r.raise_for_status()
        return r.json()

    # --- database --------------------------------------------------------

    def ensure_database(self, name: str, sqlalchemy_uri: str) -> int:
        existing = [d for d in self._list("database") if d["database_name"] == name]
        if existing:
            log.info("Connexion DB '%s' deja presente (id=%s), pas de recreation.",
                     name, existing[0]["id"])
            return existing[0]["id"]
        body = {
            "database_name": name,
            "sqlalchemy_uri": sqlalchemy_uri,
            "expose_in_sqllab": True,
            "allow_ctas": False,
            "allow_cvas": False,
            "allow_dml": False,
            "allow_run_async": False,
        }
        created = self._post("database", body)
        db_id = created["id"]
        log.info("Connexion DB '%s' creee (id=%s).", name, db_id)
        return db_id

    def test_connection(self, db_id: int) -> bool:
        # Superset propose POST /api/v1/database/{id}/test_connection/
        r = self.s.get(f"{self.url}/api/v1/database/{db_id}", timeout=30)
        r.raise_for_status()
        return r.status_code == 200

    # --- dataset ---------------------------------------------------------

    def ensure_dataset(self, db_id: int, schema: str, table_name: str) -> int:
        existing = [
            d for d in self._list("dataset")
            if d["table_name"] == table_name
            and d.get("schema") == schema
            and d.get("database", {}).get("id") == db_id
        ]
        if existing:
            ds_id = existing[0]["id"]
            log.info("Dataset %s.%s deja present (id=%s).", schema, table_name, ds_id)
            return ds_id
        body = {"database": db_id, "schema": schema, "table_name": table_name}
        created = self._post("dataset", body)
        ds_id = created["id"]
        log.info("Dataset %s.%s cree (id=%s).", schema, table_name, ds_id)
        return ds_id

    # --- chart -----------------------------------------------------------

    def ensure_chart(self, name: str, dataset_id: int, viz_type: str,
                     params: dict, query: dict) -> int:
        """Cree ou met a jour un chart.

        ``params`` alimente le formulaire d'explore ; ``query`` alimente
        le ``query_context.queries[0]`` utilise par l'endpoint
        /api/v1/chart/<id>/data/. Les deux sont obligatoires en
        Superset 6 pour que le dashboard rende des charts directement
        (sinon : "Chart has no query context saved").
        """
        existing = [c for c in self._list("chart") if c["slice_name"] == name]
        query_context = {
            "datasource": {"id": dataset_id, "type": "table"},
            "force": False,
            "queries": [query],
            "form_data": {**params, "datasource": f"{dataset_id}__table",
                           "viz_type": viz_type, "slice_id": None},
            "result_format": "json",
            "result_type": "full",
        }
        body = {
            "slice_name": name,
            "viz_type": viz_type,
            "datasource_id": dataset_id,
            "datasource_type": "table",
            "params": json.dumps(params, ensure_ascii=False),
            "query_context": json.dumps(query_context, ensure_ascii=False,
                                         default=str),
        }
        if existing:
            chart_id = existing[0]["id"]
            # PUT pour rafraichir les params/query_context.
            self._put("chart", chart_id, body)
            log.info("Chart '%s' mis a jour (id=%s).", name, chart_id)
            return chart_id
        created = self._post("chart", body)
        chart_id = created["id"]
        log.info("Chart '%s' cree (id=%s).", name, chart_id)
        return chart_id

    # --- dashboard -------------------------------------------------------

    def ensure_dashboard(self, title: str, slug: str, charts: list[int],
                         position_json: dict, json_metadata: dict) -> int:
        existing = [d for d in self._list("dashboard")
                    if d["dashboard_title"] == title]
        body = {
            "dashboard_title": title,
            "slug": slug,
            "published": True,
            "position_json": json.dumps(position_json, ensure_ascii=False),
            "json_metadata": json.dumps(json_metadata, ensure_ascii=False),
        }
        if existing:
            dash_id = existing[0]["id"]
            self._put("dashboard", dash_id, body)
            log.info("Dashboard '%s' mis a jour (id=%s).", title, dash_id)
        else:
            created = self._post("dashboard", body)
            dash_id = created["id"]
            log.info("Dashboard '%s' cree (id=%s).", title, dash_id)

        # Rattacher les charts au dashboard (dashboards a une relation m2m
        # vers les charts cote slices).
        for ch_id in charts:
            self._put("chart", ch_id, {"dashboards": [dash_id]})
        log.info("%d charts rattaches au dashboard.", len(charts))
        return dash_id


# ---------------------------------------------------------------------------
# Params de charts : construits pour fact_transactions
# ---------------------------------------------------------------------------

def _metric(column: str, aggregate: str, label: str, col_type: str = "DOUBLE PRECISION") -> dict:
    """Construit un objet metric Superset (expression simple)."""
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": column, "type": col_type},
        "aggregate": aggregate,
        "label": label,
        "optionName": f"metric_{column}_{aggregate.lower()}",
    }


def _base_query() -> dict:
    return {
        "annotation_layers": [],
        "applied_time_extras": {},
        "columns": [],
        "custom_form_data": {},
        "custom_params": {},
        "extras": {"having": "", "where": ""},
        "filters": [],
        "metrics": [],
        "orderby": [],
        "row_limit": 10000,
        "series_columns": [],
        "series_limit": 0,
        "series_limit_metric": None,
        "time_range": "No filter",
        "url_params": {},
    }


def build_chart_ca_total() -> tuple[dict, dict]:
    m = _metric("revenue", "SUM", "CA")
    params = {
        "viz_type": "big_number_total",
        "metric": m,
        "adhoc_filters": [],
        "time_range": "No filter",
        "y_axis_format": ",.0f",
        "header_font_size": 0.4,
        "subheader_font_size": 0.15,
    }
    query = {**_base_query(), "metrics": [m], "row_limit": 1}
    return params, query


def build_chart_nb_transactions() -> tuple[dict, dict]:
    m = _metric("nb_orders", "SUM", "Transactions", col_type="BIGINT")
    params = {
        "viz_type": "big_number_total",
        "metric": m,
        "adhoc_filters": [],
        "time_range": "No filter",
        "y_axis_format": ",.0f",
        "header_font_size": 0.4,
        "subheader_font_size": 0.15,
    }
    query = {**_base_query(), "metrics": [m], "row_limit": 1}
    return params, query


def build_chart_categorie() -> tuple[dict, dict]:
    m = _metric("revenue", "SUM", "CA")
    params = {
        "viz_type": "pie",
        "groupby": ["category"],
        "metric": m,
        "adhoc_filters": [],
        "time_range": "No filter",
        "row_limit": 10,
        "donut": False,
        "show_labels": True,
        "label_type": "key_percent",
        "number_format": ",.0f",
    }
    query = {
        **_base_query(),
        "columns": ["category"],
        "metrics": [m],
        "orderby": [[m, False]],
        "row_limit": 10,
    }
    return params, query


def build_chart_evolution() -> tuple[dict, dict]:
    m = _metric("revenue", "SUM", "CA")
    params = {
        "viz_type": "echarts_timeseries_line",
        "x_axis": "date",
        "time_grain_sqla": "P1M",
        "metrics": [m],
        "groupby": [],
        "adhoc_filters": [],
        "time_range": "No filter",
        "row_limit": 10000,
        "comparison_type": "values",
        "show_legend": True,
        "y_axis_format": ",.0f",
    }
    query = {
        **_base_query(),
        "columns": [{
            "columnType": "BASE_AXIS",
            "sqlExpression": "date",
            "label": "date",
            "expressionType": "SQL",
            "timeGrain": "P1M",
        }],
        "metrics": [m],
        "orderby": [],
        "row_limit": 10000,
        "extras": {"having": "", "where": "", "time_grain_sqla": "P1M"},
    }
    return params, query


# ---------------------------------------------------------------------------
# Layout dashboard (grid 2x2)
# ---------------------------------------------------------------------------

def build_dashboard_layout(chart_ids: dict[str, int]) -> dict:
    """Grille 2x2 : CA + NB en haut, Categorie + Evolution en bas."""
    def chart_box(key: str, name: str, width: int, height: int) -> dict:
        return {
            "type": "CHART",
            "id": f"CHART-{key}",
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID", f"ROW-{key[0]}"],
            "meta": {
                "width": width,
                "height": height,
                "chartId": chart_ids[name],
                "sliceName": name,
            },
        }

    return {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {
            "type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"],
        },
        "GRID_ID": {
            "type": "GRID", "id": "GRID_ID",
            "children": ["ROW-A", "ROW-B"],
            "parents": ["ROOT_ID"],
        },
        "ROW-A": {
            "type": "ROW", "id": "ROW-A",
            "children": ["CHART-A1", "CHART-A2"],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
        "ROW-B": {
            "type": "ROW", "id": "ROW-B",
            "children": ["CHART-B1", "CHART-B2"],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
        "CHART-A1": chart_box("A1", CHART_CA, width=6, height=40),
        "CHART-A2": chart_box("A2", CHART_NB, width=6, height=40),
        "CHART-B1": chart_box("B1", CHART_CATEGORIE, width=6, height=60),
        "CHART-B2": chart_box("B2", CHART_EVOLUTION, width=6, height=60),
    }


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    try:
        ensure_psycopg2_in_superset()
    except Exception as exc:
        log.error("Driver psycopg2 introuvable dans Superset : %s", exc)
        return 1

    # Attends que Superset reponde apres eventuel restart
    for _ in range(10):
        try:
            requests.get(f"{SUPERSET_URL}/health", timeout=5)
            break
        except Exception:
            time.sleep(1)

    client = SupersetClient(SUPERSET_URL, SUPERSET_USER, SUPERSET_PWD)

    sqlalchemy_uri = (
        f"postgresql+psycopg2://{PG_USER}:{PG_PWD}@"
        f"{PG_HOST}:{PG_PORT}/{PG_DB}"
    )
    db_id = client.ensure_database(DB_NAME, sqlalchemy_uri)
    dataset_id = client.ensure_dataset(db_id, GOLD_SCHEMA, DATASET_TABLE)

    # Creer les 4 charts avec les params et la query_context adaptes.
    p, q = build_chart_ca_total()
    id_ca = client.ensure_chart(CHART_CA, dataset_id, "big_number_total", p, q)
    p, q = build_chart_nb_transactions()
    id_nb = client.ensure_chart(CHART_NB, dataset_id, "big_number_total", p, q)
    p, q = build_chart_categorie()
    id_cat = client.ensure_chart(CHART_CATEGORIE, dataset_id, "pie", p, q)
    p, q = build_chart_evolution()
    id_evo = client.ensure_chart(
        CHART_EVOLUTION, dataset_id, "echarts_timeseries_line", p, q)
    chart_ids = {
        CHART_CA: id_ca,
        CHART_NB: id_nb,
        CHART_CATEGORIE: id_cat,
        CHART_EVOLUTION: id_evo,
    }

    # Layout et dashboard.
    layout = build_dashboard_layout(chart_ids)
    dash_meta = {
        "native_filter_configuration": [],
        "chart_configuration": {},
        "global_chart_configuration": {
            "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
            "chartsInScope": list(chart_ids.values()),
        },
        "color_scheme": "",
        "refresh_frequency": 0,
    }
    dash_id = client.ensure_dashboard(
        DASHBOARD_TITLE, DASHBOARD_SLUG,
        list(chart_ids.values()), layout, dash_meta,
    )

    dash_url = f"{SUPERSET_URL}/superset/dashboard/{DASHBOARD_SLUG}/"
    log.info("=" * 60)
    log.info("Dashboard operationnel : %s", dash_url)
    log.info("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
