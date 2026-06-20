# =====================================================================
# Nom : scripts/setup_superset_kpi_qualite.py
# Rôle : Configure Superset (datasets et charts) pour le dashboard KPI qualité via l'API REST.
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make setup-superset-qa
# =====================================================================

"""Configure Superset pour le dashboard KPI qualite (S6).

Reutilise la connexion DB "Gold (PostgreSQL)" creee par le dashboard
KPI metier. Ajoute trois datasets branches sur les tables reelles du
projet :

* ``public.audit_runs``       -> fraicheur, volumes par jour
* ``gold.qa_source_volumes``  -> taux de completude et duplicats par source
* ``gold.qa_checks``          -> taux d'echec des tests par couche et source

Cinq charts sont crees et rassembles dans le dashboard "KPI qualite" :

  1. Fraicheur du pipeline           (big_number_total, audit_runs)
  2. Volume ingere par jour          (echarts_timeseries_bar, audit_runs)
  3. Taux de completude par source   (echarts_timeseries_bar, qa_source_volumes)
  4. Taux de duplicats par source    (echarts_timeseries_bar, qa_source_volumes)
  5. Taux d'echec par couche/source  (echarts_timeseries_bar groupe par layer, qa_checks)

Pre-requis :
  - ``make kpi-metier`` a deja ete execute (DB connection "Gold (PostgreSQL)"
    en place dans Superset).
  - ``make export-qa`` a materialise gold.qa_source_volumes et
    gold.qa_checks.

Variables d'environnement : mêmes que setup_superset_kpi_metier.py.

Code retour :
    0  dashboard operationnel
    1  erreur
"""

from __future__ import annotations

import json
import logging
import os
import sys

import requests


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("setup_superset_kpi_qualite")


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

SUPERSET_URL = os.environ.get("SUPERSET_URL", "http://localhost:8088").rstrip("/")
SUPERSET_USER = os.environ.get("SUPERSET_ADMIN_USER", "admin")
SUPERSET_PWD = os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")

DB_NAME = "Gold (PostgreSQL)"

DS_AUDIT_RUNS = ("public", "audit_runs")
DS_QA_VOLUMES = ("gold", "qa_source_volumes")
DS_QA_CHECKS = ("gold", "qa_checks")

DASHBOARD_TITLE = "KPI qualite"
DASHBOARD_SLUG = "kpi-qualite"

CHART_FRESH = "Fraicheur du pipeline (heures)"
CHART_VOLUMES = "Volume ingere par jour"
CHART_COMPLETENESS = "Taux de completude par source"
CHART_DUPLICATES = "Taux de duplicats par source"
CHART_FAILURE = "Taux d'echec des tests par couche et par source"


# ---------------------------------------------------------------------------
# SupersetClient minimal (duplique le pattern du script KPI metier pour
# rester auto-suffisant et independant de l'ordre d'execution).
# ---------------------------------------------------------------------------

class SupersetClient:
    def __init__(self, url: str, user: str, password: str) -> None:
        self.url = url
        self.s = requests.Session()
        self.s.headers.update({"Referer": url})
        r = self.s.post(
            f"{self.url}/api/v1/security/login",
            json={"username": user, "password": password,
                  "provider": "db", "refresh": True},
            timeout=30,
        )
        r.raise_for_status()
        self.s.headers.update({
            "Authorization": f"Bearer {r.json()['access_token']}",
        })
        r = self.s.get(f"{self.url}/api/v1/security/csrf_token/", timeout=30)
        r.raise_for_status()
        self.s.headers.update({"X-CSRFToken": r.json()["result"]})
        log.info("Authentifie sur Superset.")

    def _list(self, endpoint: str) -> list[dict]:
        out: list[dict] = []
        page = 0
        while True:
            rison = (
                f"(order_column:changed_on_delta_humanized,"
                f"order_direction:desc,page:{page},page_size:100)"
            )
            r = self.s.get(f"{self.url}/api/v1/{endpoint}/",
                           params={"q": rison}, timeout=30)
            r.raise_for_status()
            chunk = r.json().get("result", [])
            out.extend(chunk)
            if len(chunk) < 100:
                break
            page += 1
        return out

    def _post(self, endpoint: str, body: dict) -> dict:
        r = self.s.post(f"{self.url}/api/v1/{endpoint}/", json=body, timeout=60)
        if r.status_code >= 400:
            log.error("POST %s -> %s : %s", endpoint, r.status_code, r.text)
            r.raise_for_status()
        return r.json()

    def _put(self, endpoint: str, pk: int, body: dict) -> dict:
        r = self.s.put(f"{self.url}/api/v1/{endpoint}/{pk}", json=body, timeout=60)
        if r.status_code >= 400:
            log.error("PUT %s/%s -> %s : %s", endpoint, pk, r.status_code, r.text)
            r.raise_for_status()
        return r.json()

    # --- databases / datasets / charts / dashboards ---------------------

    def find_database(self, name: str) -> int:
        for d in self._list("database"):
            if d["database_name"] == name:
                return d["id"]
        raise RuntimeError(
            f"La connexion DB '{name}' est introuvable. Executer "
            f"'make setup-superset-kpi' d'abord pour la creer."
        )

    def ensure_dataset(self, db_id: int, schema: str, table_name: str) -> int:
        for d in self._list("dataset"):
            if (d["table_name"] == table_name
                    and d.get("schema") == schema
                    and d.get("database", {}).get("id") == db_id):
                log.info("Dataset %s.%s deja present (id=%s).",
                         schema, table_name, d["id"])
                return d["id"]
        body = {"database": db_id, "schema": schema, "table_name": table_name}
        created = self._post("dataset", body)
        log.info("Dataset %s.%s cree (id=%s).",
                 schema, table_name, created["id"])
        return created["id"]

    def ensure_chart(self, name: str, dataset_id: int, viz_type: str,
                     params: dict, query: dict) -> int:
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
            cid = existing[0]["id"]
            self._put("chart", cid, body)
            log.info("Chart '%s' mis a jour (id=%s).", name, cid)
            return cid
        created = self._post("chart", body)
        log.info("Chart '%s' cree (id=%s).", name, created["id"])
        return created["id"]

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

        for cid in charts:
            existing_dashboards = [d["id"] for d in self._get_chart_dashboards(cid)]
            if dash_id not in existing_dashboards:
                self._put("chart", cid, {"dashboards": list(set(existing_dashboards + [dash_id]))})
        log.info("%d charts rattaches au dashboard.", len(charts))
        return dash_id

    def _get_chart_dashboards(self, chart_id: int) -> list[dict]:
        r = self.s.get(f"{self.url}/api/v1/chart/{chart_id}", timeout=30)
        r.raise_for_status()
        return r.json()["result"].get("dashboards", [])


# ---------------------------------------------------------------------------
# Chart builders
# ---------------------------------------------------------------------------

def _metric_simple(column: str, agg: str, label: str, col_type: str) -> dict:
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": column, "type": col_type},
        "aggregate": agg,
        "label": label,
        "optionName": f"metric_{column}_{agg.lower()}",
    }


def _metric_sql(sql: str, label: str, name: str) -> dict:
    return {
        "expressionType": "SQL",
        "sqlExpression": sql,
        "label": label,
        "optionName": f"metric_{name}",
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


def build_chart_fraicheur() -> tuple[dict, dict]:
    """Heures ecoulees depuis le dernier run success."""
    m = _metric_sql(
        "EXTRACT(EPOCH FROM (NOW() - MAX(finished_at))) / 3600.0",
        "Heures depuis dernier run success",
        "fraicheur_heures",
    )
    f = {"col": "status", "op": "==", "val": "success"}
    params = {
        "viz_type": "big_number_total",
        "metric": m,
        "adhoc_filters": [{
            "clause": "WHERE",
            "expressionType": "SIMPLE",
            "subject": "status",
            "operator": "==",
            "comparator": "success",
            "filterOptionName": "filter_status_success",
        }],
        "time_range": "No filter",
        "y_axis_format": ",.1f",
        "header_font_size": 0.4,
    }
    q = {**_base_query(), "metrics": [m], "filters": [f], "row_limit": 1}
    return params, q


def build_chart_volumes_par_jour() -> tuple[dict, dict]:
    """bronze_rows, silver_rows, gold_rows par jour."""
    m_bronze = _metric_simple("bronze_rows", "SUM", "Bronze", "BIGINT")
    m_silver = _metric_simple("silver_rows", "SUM", "Silver", "BIGINT")
    m_gold = _metric_simple("gold_rows", "SUM", "Gold", "BIGINT")
    params = {
        "viz_type": "echarts_timeseries_bar",
        "x_axis": "started_at",
        "time_grain_sqla": "P1D",
        "metrics": [m_bronze, m_silver, m_gold],
        "groupby": [],
        "adhoc_filters": [{
            "clause": "WHERE",
            "expressionType": "SIMPLE",
            "subject": "status",
            "operator": "==",
            "comparator": "success",
            "filterOptionName": "filter_vol_status_success",
        }],
        "time_range": "No filter",
        "row_limit": 10000,
        "show_legend": True,
        "y_axis_format": ",.0f",
    }
    q = {
        **_base_query(),
        "columns": [{
            "columnType": "BASE_AXIS",
            "sqlExpression": "started_at",
            "label": "started_at",
            "expressionType": "SQL",
            "timeGrain": "P1D",
        }],
        "metrics": [m_bronze, m_silver, m_gold],
        "filters": [{"col": "status", "op": "==", "val": "success"}],
        "extras": {"having": "", "where": "", "time_grain_sqla": "P1D"},
    }
    return params, q


def build_chart_completude() -> tuple[dict, dict]:
    m = _metric_simple("completeness_rate", "AVG", "Taux de completude",
                       "DOUBLE PRECISION")
    params = {
        "viz_type": "echarts_timeseries_bar",
        "x_axis": "source",
        "metrics": [m],
        "groupby": [],
        "adhoc_filters": [],
        "time_range": "No filter",
        "row_limit": 100,
        "y_axis_format": ".2%",
        "show_legend": False,
    }
    q = {
        **_base_query(),
        "columns": [{"columnType": "BASE_AXIS", "sqlExpression": "source",
                     "label": "source", "expressionType": "SQL"}],
        "metrics": [m],
        "orderby": [[m, False]],
        "row_limit": 100,
    }
    return params, q


def build_chart_duplicats() -> tuple[dict, dict]:
    m = _metric_simple("duplicate_rate", "AVG", "Taux de duplicats",
                       "DOUBLE PRECISION")
    params = {
        "viz_type": "echarts_timeseries_bar",
        "x_axis": "source",
        "metrics": [m],
        "groupby": [],
        "adhoc_filters": [],
        "time_range": "No filter",
        "row_limit": 100,
        "y_axis_format": ".2%",
        "show_legend": False,
    }
    q = {
        **_base_query(),
        "columns": [{"columnType": "BASE_AXIS", "sqlExpression": "source",
                     "label": "source", "expressionType": "SQL"}],
        "metrics": [m],
        "orderby": [[m, True]],
        "row_limit": 100,
    }
    return params, q


def build_chart_failure_rate() -> tuple[dict, dict]:
    m = _metric_simple("failure_rate", "AVG", "Taux d'echec",
                       "DOUBLE PRECISION")
    params = {
        "viz_type": "echarts_timeseries_bar",
        "x_axis": "source",
        "groupby": ["layer"],  # series (une barre par couche, groupees par source)
        "metrics": [m],
        "adhoc_filters": [],
        "time_range": "No filter",
        "row_limit": 100,
        "y_axis_format": ".2%",
        "show_legend": True,
        "stack": None,
    }
    q = {
        **_base_query(),
        "columns": [{"columnType": "BASE_AXIS", "sqlExpression": "source",
                     "label": "source", "expressionType": "SQL"}, "layer"],
        "metrics": [m],
        "orderby": [[m, True]],
        "row_limit": 100,
    }
    return params, q


# ---------------------------------------------------------------------------
# Layout dashboard : grille claire
# ---------------------------------------------------------------------------

def build_layout(chart_ids: dict[str, int]) -> dict:
    def chart_box(box_id: str, name: str, row_id: str, w: int, h: int) -> dict:
        return {
            "type": "CHART", "id": box_id, "children": [],
            "parents": ["ROOT_ID", "GRID_ID", row_id],
            "meta": {
                "width": w, "height": h,
                "chartId": chart_ids[name], "sliceName": name,
            },
        }

    return {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {
            "type": "GRID", "id": "GRID_ID",
            "children": ["ROW-A", "ROW-B", "ROW-C"],
            "parents": ["ROOT_ID"],
        },
        "ROW-A": {
            "type": "ROW", "id": "ROW-A",
            "children": ["CHART-FRESH", "CHART-VOL"],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
        "ROW-B": {
            "type": "ROW", "id": "ROW-B",
            "children": ["CHART-COMPL", "CHART-DUP"],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
        "ROW-C": {
            "type": "ROW", "id": "ROW-C",
            "children": ["CHART-FAIL"],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
        "CHART-FRESH": chart_box("CHART-FRESH", CHART_FRESH, "ROW-A", 4, 40),
        "CHART-VOL": chart_box("CHART-VOL", CHART_VOLUMES, "ROW-A", 8, 40),
        "CHART-COMPL": chart_box("CHART-COMPL", CHART_COMPLETENESS, "ROW-B", 6, 50),
        "CHART-DUP": chart_box("CHART-DUP", CHART_DUPLICATES, "ROW-B", 6, 50),
        "CHART-FAIL": chart_box("CHART-FAIL", CHART_FAILURE, "ROW-C", 12, 50),
    }


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    try:
        client = SupersetClient(SUPERSET_URL, SUPERSET_USER, SUPERSET_PWD)
        db_id = client.find_database(DB_NAME)
    except Exception as exc:
        log.error("Echec init Superset : %s", exc)
        return 1

    # Datasets
    ds_audit = client.ensure_dataset(db_id, *DS_AUDIT_RUNS)
    ds_volumes = client.ensure_dataset(db_id, *DS_QA_VOLUMES)
    ds_checks = client.ensure_dataset(db_id, *DS_QA_CHECKS)

    # Charts
    p, q = build_chart_fraicheur()
    id_fresh = client.ensure_chart(CHART_FRESH, ds_audit, "big_number_total", p, q)
    p, q = build_chart_volumes_par_jour()
    id_vol = client.ensure_chart(CHART_VOLUMES, ds_audit, "echarts_timeseries_bar", p, q)
    p, q = build_chart_completude()
    id_compl = client.ensure_chart(CHART_COMPLETENESS, ds_volumes, "echarts_timeseries_bar", p, q)
    p, q = build_chart_duplicats()
    id_dup = client.ensure_chart(CHART_DUPLICATES, ds_volumes, "echarts_timeseries_bar", p, q)
    p, q = build_chart_failure_rate()
    id_fail = client.ensure_chart(CHART_FAILURE, ds_checks, "echarts_timeseries_bar", p, q)

    chart_ids = {
        CHART_FRESH: id_fresh,
        CHART_VOLUMES: id_vol,
        CHART_COMPLETENESS: id_compl,
        CHART_DUPLICATES: id_dup,
        CHART_FAILURE: id_fail,
    }
    layout = build_layout(chart_ids)
    meta = {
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
        list(chart_ids.values()), layout, meta,
    )

    url = f"{SUPERSET_URL}/superset/dashboard/{DASHBOARD_SLUG}/"
    log.info("=" * 60)
    log.info("Dashboard KPI qualite operationnel : %s", url)
    log.info("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
