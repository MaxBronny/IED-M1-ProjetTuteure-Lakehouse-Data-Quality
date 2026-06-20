# =====================================================================
# Nom : scripts/upload_reports_minio.py
# Rôle : Téléverse les rapports des quality gates vers le bucket MinIO (préfixe quality_reports).
# Auteur : Maxime BRONNY
# Version : V1
# Licence : Réalisé dans le cadre du projet tuteuré de Master 1 Informatique Big Data
# Usage :
#   Pour compiler : Non applicable
#   Pour exécuter : make upload-reports
# =====================================================================

"""Upload des rapports de qualite vers MinIO (s3a://lakehouse/quality_reports/).

Ce script uploade les fichiers de rapports (JSON et HTML) generes par
``validate_bronze.py`` vers le prefixe ``quality_reports/bronze/`` du
bucket ``lakehouse`` dans MinIO.

Il utilise le SDK Python ``minio`` pour l'upload S3-compatible. Les
credentials sont lus depuis les variables d'environnement
``MINIO_ROOT_USER`` / ``MINIO_ROOT_PASSWORD``.

Usage
-----
::

    python scripts/upload_reports_minio.py \
        --report-dir reports/ \
        [--endpoint minio:9000] \
        [--bucket lakehouse] \
        [--prefix quality_reports/bronze]

Code retour :
    0  upload reussi (ou aucun fichier a uploader)
    1  erreur d'upload
    2  erreur de configuration (credentials manquants, etc.)
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("upload_reports")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Upload des rapports de qualite vers MinIO."
    )
    parser.add_argument(
        "--report-dir", type=Path, required=True,
        help="Repertoire contenant les rapports a uploader.",
    )
    parser.add_argument(
        "--endpoint", default=os.environ.get("S3_ENDPOINT", "minio:9000"),
        help="Endpoint MinIO (defaut : minio:9000 ou $S3_ENDPOINT).",
    )
    parser.add_argument(
        "--bucket", default="lakehouse",
        help="Nom du bucket MinIO.",
    )
    parser.add_argument(
        "--prefix", default="quality_reports/bronze",
        help="Prefixe de destination dans le bucket.",
    )
    args = parser.parse_args()

    # --- Credentials ----------------------------------------------------
    access_key = os.environ.get("MINIO_ROOT_USER") or os.environ.get(
        "AWS_ACCESS_KEY_ID"
    )
    secret_key = os.environ.get("MINIO_ROOT_PASSWORD") or os.environ.get(
        "AWS_SECRET_ACCESS_KEY"
    )
    if not access_key or not secret_key:
        log.error(
            "Credentials MinIO manquants : definir MINIO_ROOT_USER et "
            "MINIO_ROOT_PASSWORD dans l'environnement."
        )
        return 2

    # --- Import du SDK --------------------------------------------------
    try:
        from minio import Minio  # type: ignore[import-untyped]
    except ImportError:
        log.error(
            "Le package 'minio' n'est pas installe. "
            "Installer avec : pip install minio"
        )
        return 2

    # --- Collecte des fichiers ------------------------------------------
    if not args.report_dir.exists():
        log.warning("Repertoire %s inexistant, rien a uploader.", args.report_dir)
        return 0

    files = sorted(
        f for f in args.report_dir.iterdir()
        if f.is_file() and f.suffix in (".json", ".html")
    )
    if not files:
        log.info("Aucun rapport a uploader dans %s.", args.report_dir)
        return 0

    # --- Upload ---------------------------------------------------------
    endpoint = args.endpoint.replace("http://", "").replace("https://", "")
    secure = args.endpoint.startswith("https://")
    client = Minio(endpoint, access_key=access_key, secret_key=secret_key,
                   secure=secure)

    uploaded = 0
    for f in files:
        object_name = f"{args.prefix}/{f.name}"
        content_type = "application/json" if f.suffix == ".json" else "text/html"
        try:
            client.fput_object(args.bucket, object_name, str(f),
                               content_type=content_type)
            log.info("  [OK] %s -> s3a://%s/%s", f.name, args.bucket, object_name)
            uploaded += 1
        except Exception as exc:
            log.error("  [FAIL] %s : %s", f.name, exc)

    log.info("Upload termine : %d/%d fichiers.", uploaded, len(files))
    return 0 if uploaded == len(files) else 1


if __name__ == "__main__":
    sys.exit(main())
