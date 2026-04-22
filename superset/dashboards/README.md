# Dashboards Superset versionnes

Bundles ZIP (format natif Superset 6) des dashboards BI du projet. Chaque
bundle est auto-suffisant : il embarque la configuration de la base
source, les datasets, les charts, et le dashboard lui-meme.

## Contenu

| Fichier | Dashboard | Charts embarques |
|---|---|---|
| `kpi_metier.zip` | KPI metier (S6) | CA total, Nombre de transactions, CA par categorie, Evolution du CA |
| `kpi_qualite.zip` | KPI qualite (S6) | Fraicheur du pipeline, Volume ingere par jour, Taux de completude par source, Taux de duplicats par source, Taux d'echec des tests par couche et par source |

Chaque ZIP contient :

```
dashboard_export_<timestamp>/
├── metadata.yaml                    # en-tete (version_superset, type, timestamp)
├── databases/Gold_PostgreSQL.yaml   # connexion DB
├── datasets/Gold_PostgreSQL/*.yaml  # datasets lies a la DB
├── charts/*.yaml                    # un fichier par chart
└── dashboards/*.yaml                # dashboard + layout
```

## Export (reproduction des fichiers versionnes)

```bash
make export-dashboards
```

Cette cible execute `scripts/export_superset_dashboards.py` qui :
- appelle `GET /api/v1/dashboard/export/` pour chaque dashboard cible
- ecrit les ZIP dans `superset/dashboards/`

## Reimport (apres `make clean` ou sur une machine vierge)

Prerequis : les tables PostgreSQL cibles doivent exister. Executer
d'abord :

```bash
make export-gold     # materialise gold.fact_transactions, dim_*, fact_evenements
make export-qa       # materialise gold.qa_source_volumes, gold.qa_checks
```

Puis reimporter chaque dashboard :

```bash
docker cp superset/dashboards/kpi_metier.zip lakehouse_superset:/tmp/kpi_metier.zip
docker exec lakehouse_superset superset import-dashboards -p /tmp/kpi_metier.zip -u admin

docker cp superset/dashboards/kpi_qualite.zip lakehouse_superset:/tmp/kpi_qualite.zip
docker exec lakehouse_superset superset import-dashboards -p /tmp/kpi_qualite.zip -u admin
```

Alternative : utiliser l'endpoint REST
`POST /api/v1/assets/import/` en joignant le ZIP (voir documentation
officielle de l'API Superset).

## Limites connues

- Les **mots de passe DB** ne sont pas exportes dans les bundles (par
  securite). Lors d'un reimport, Superset demande la saisie manuelle du
  password ou son injection via le flag `--password admin`. Dans ce
  projet, la DB `Gold (PostgreSQL)` utilise les memes credentials que
  PostgreSQL / Airflow (`airflow` / `airflow`), definis dans `.env`.
- Les bundles sont produits par Superset 6. La compatibilite avec une
  autre version majeure n'est pas garantie.
- Les `chartId` dans `position_json` des dashboards sont des identifiants
  Superset locaux : un reimport peut les reaffecter si la base Superset
  cible a deja des slices. Superset gere ce remapping automatiquement
  lors de l'import du bundle.
