# =====================================================================
# Image Superset du projet Lakehouse.
# Ajoute le driver PostgreSQL psycopg2 a l'image officielle, requis par
# la connexion "Gold (PostgreSQL)" des dashboards KPI metier / KPI qualite.
# Sans ce driver, Superset leve "No module named 'psycopg2'" / "DB engine Error".
# L'installation est ici persistante (cuite dans l'image), contrairement a un
# `docker exec pip install` qui est perdu a chaque recreation du conteneur.
# =====================================================================
FROM apache/superset:latest

# L'image Superset 6 utilise uv + un venv dedie (/app/.venv). On installe donc
# psycopg2-binary dans CE venv (et pas dans le site-packages systeme, hors sys.path).
USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache psycopg2-binary
USER superset
