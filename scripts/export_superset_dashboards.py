# =====================================================================
# Nom : scripts/export_superset_dashboards.py
# Rôle : Exporte les dashboards Superset au format ZIP versionnable (métadonnées, datasets et charts).
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make export-dashboards
# =====================================================================

"""Exporte les dashboards Superset versionnables dans superset/dashboards/.

Utilise l'endpoint ``GET /api/v1/dashboard/export/?q=!(<id1>,<id2>,...)``
de Superset 6, qui produit un ZIP auto-suffisant (metadata.yaml +
databases/ + datasets/ + charts/ + dashboards/). Ce format est celui
attendu par la commande de reimport
``superset import-dashboards <zip>`` et par l'endpoint POST
/api/v1/assets/import/.

Pour chaque dashboard liste (par defaut : "KPI metier" et "KPI qualite"),
le script resout son id depuis la Superset REST API puis telecharge le
ZIP et l'ecrit dans ``superset/dashboards/<slug>.zip``.

Une fois exporte :
  - les fichiers ZIP sont versionnables
  - ils peuvent etre reimportes apres un ``make clean`` via :
      make import-dashboards    (voir Makefile)

Code retour :
    0  tous les dashboards cibles ont ete exportes
    1  au moins un export a echoue
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

import requests


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("export_superset_dashboards")


SUPERSET_URL = os.environ.get("SUPERSET_URL", "http://localhost:8088").rstrip("/")
SUPERSET_USER = os.environ.get("SUPERSET_ADMIN_USER", "admin")
SUPERSET_PWD = os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")

OUTPUT_DIR = Path(os.environ.get(
    "SUPERSET_EXPORT_DIR",
    str(Path(__file__).resolve().parents[1] / "superset" / "dashboards"),
))

# Mapping titre Superset -> nom de fichier versionne (slug stable).
TARGETS: list[tuple[str, str]] = [
    ("KPI metier", "kpi_metier.zip"),
    ("KPI qualite", "kpi_qualite.zip"),
]


def _login_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"Referer": SUPERSET_URL})
    r = s.post(
        f"{SUPERSET_URL}/api/v1/security/login",
        json={"username": SUPERSET_USER, "password": SUPERSET_PWD,
              "provider": "db", "refresh": True},
        timeout=30,
    )
    r.raise_for_status()
    s.headers.update({"Authorization": f"Bearer {r.json()['access_token']}"})
    r = s.get(f"{SUPERSET_URL}/api/v1/security/csrf_token/", timeout=30)
    r.raise_for_status()
    s.headers.update({"X-CSRFToken": r.json()["result"]})
    return s


def _find_dashboard_id(s: requests.Session, title: str) -> int | None:
    """Parcourt /api/v1/dashboard/ pour trouver le dashboard par titre."""
    page = 0
    while True:
        rison = (f"(order_column:changed_on_delta_humanized,"
                 f"order_direction:desc,page:{page},page_size:100)")
        r = s.get(f"{SUPERSET_URL}/api/v1/dashboard/",
                  params={"q": rison}, timeout=30)
        r.raise_for_status()
        chunk = r.json().get("result", [])
        for d in chunk:
            if d["dashboard_title"] == title:
                return d["id"]
        if len(chunk) < 100:
            return None
        page += 1


def _export_dashboard(s: requests.Session, dash_id: int, out_path: Path) -> int:
    r = s.get(f"{SUPERSET_URL}/api/v1/dashboard/export/",
              params={"q": f"!({dash_id})"}, timeout=120)
    r.raise_for_status()
    if not r.content.startswith(b"PK"):
        raise RuntimeError(
            f"Reponse de l'export dashboard {dash_id} n'est pas un ZIP "
            f"(Content-Type={r.headers.get('Content-Type')}). "
            f"Debut: {r.content[:80]!r}"
        )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_bytes(r.content)
    return len(r.content)


def main() -> int:
    try:
        s = _login_session()
    except Exception as exc:
        log.error("Login Superset impossible : %s", exc)
        return 1

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    ok = 0
    errors: list[str] = []
    for title, filename in TARGETS:
        dash_id = _find_dashboard_id(s, title)
        if dash_id is None:
            errors.append(f"'{title}' introuvable (pas encore cree ?)")
            continue
        out = OUTPUT_DIR / filename
        try:
            size = _export_dashboard(s, dash_id, out)
            log.info("Exporte '%s' (id=%s, %d octets) -> %s",
                     title, dash_id, size, out)
            ok += 1
        except Exception as exc:
            errors.append(f"'{title}' (id={dash_id}) : {exc}")

    log.info("=" * 60)
    log.info("Exports reussis : %d / %d", ok, len(TARGETS))
    if errors:
        for e in errors:
            log.error("  - %s", e)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
