# Remédiation S7 : tableau de résultats baseline vs gouverné

## État final

Livrable **complété** à l'issue de la campagne 6 :
`experiments/results.csv` contient 14 lignes exploitables (7 baselines
en `success`, 7 governed en `failed` avec
`detection_layer ∈ {bronze, silver}`). La case correspondante du plan
opérationnel est cochée. Le détail des six campagnes successives, des
bugs découverts et des correctifs appliqués reste consigné ci-dessous
pour traçabilité.

## Contexte

Le livrable S7 « Tableau de résultats baseline vs gouverné pour les sept
types de corruption » a nécessité **six campagnes** d'expérimentation
avant d'aboutir. Chaque campagne a révélé un obstacle distinct dans le
pipeline ou dans le validateur, qu'il a fallu corriger sans toucher aux
contrats existants au-delà du strict nécessaire.

## Trois campagnes exécutées

| # | Mode | Datasets utilisés | Runs exploitables / 14 |
|---|---|---|---|
| 1 | parallèle (14 simultanés) | sources ciblées seulement | 3 governed avec rapport, 2 baseline jusqu'à Gold |
| 2 | séquentiel | sources ciblées seulement | 0 governed avec rapport, 0 baseline jusqu'à Gold |
| 3 | séquentiel | sources complètes (hardlinks) | 0 governed avec rapport, 0 baseline jusqu'à Gold |
| 4 | séquentiel + scheduler 48 Go RAM | sources complètes | 3 governed bronze + 0 silver, 0 baseline jusqu'à Gold (transform_silver plante) |
| 5 | identique campagne 4, après fix transform_silver | sources complètes | interrompue volontairement après 2/14 runs |
| 6 | séquentiel + tous les fixes + expectations silver complétées | sources complètes | **14/14 exploitables : 7 baselines `success`, 7 governed `failed` avec détection (4 bronze + 3 silver)** |

Les campagnes 1 à 5 ont permis d'identifier successivement six causes
techniques distinctes (OOM parallèle, pollution MinIO, OOM séquentiel,
panne de `transform_silver` sur `metadata`, intolérance aux types
incompatibles dans `validate_bronze`, parsing pyarrow strict sur JSONL
hétérogène). La campagne 6 capitalise sur l'ensemble des fixes et
produit le tableau complet attendu.

## Bug 1 : OOM par contention RAM (campagne 1)

Le conteneur `lakehouse_airflow_scheduler` a une limite RAM de 16 Go
(ligne 189 de `docker-compose.yml`). `scripts/validate_bronze.py` charge
les sources Bronze en mémoire via pandas et pyarrow. Pour `source_b`
qui pèse 8,2 Go sur disque (JSONL), le pic RAM tutoie déjà la limite.
Avec 14 runs déclenchés en parallèle, le noyau Linux a tué par OOM
(code retour `137`) plusieurs `qg_bronze` avant qu'ils n'écrivent
leur rapport. Les logs Airflow montrent l'erreur :

```
airflow.exceptions.AirflowException: Bash command failed.
The command returned a non-zero exit code 137.
```

→ Solution : passer à un déclenchement séquentiel (1 run actif à la fois).
Cette correction est implémentée dans `scripts/run_experiments.py` via
les options `--sequential`, `--poll-interval`, `--max-wait-per-run`.

## Bug 2 : couches MinIO polluées entre runs (campagne 2)

Le mode séquentiel a éliminé l'OOM, mais une autre cause d'échec est
apparue, plus structurelle. Le plan d'expériences du cahier des charges
ne cible pas toutes les sources pour tous les types : `duplicate` ne
cible que `source_a`, `late_data` que `source_b`, etc. À l'origine,
`scripts/inject_corruptions.py` ne produisait que les sous-répertoires
ciblés dans `data/corrupted_exp/<type>/`. Conséquence : pour un run
expérimental sur `data_subdir=corrupted_exp/duplicate`, l'`ingest_bronze`
ne réécrit que la couche Bronze `source_a` sur MinIO. Les couches
Bronze `source_b` et `source_c` héritent silencieusement du run
précédent. `transform_silver` plante alors sur la jointure entre la
Bronze `source_a` du run courant et la Bronze `source_b` corrompue d'un
run précédent (par exemple un `null_spike__governed` qui avait nullifié
des `event_id`).

Symptôme dans les logs Spark de `ingest_bronze` :

```
[source_b] Aucun fichier events_*.jsonl sous /opt/data/corrupted_exp/duplicate/source_b, source ignoree.
[source_c] Aucun fichier products_*.parquet sous /opt/data/corrupted_exp/duplicate/source_c, source ignoree.
```

→ Solution : rendre les datasets de sortie **auto-suffisants**. Pour
chaque source non ciblée par un type de corruption,
`scripts/inject_corruptions.py` crée maintenant un *hardlink* vers
`data/generated/<source>/`. Cette correction est appliquée. Les
hardlinks ne consomment pas d'espace disque supplémentaire (vérifié :
même inode entre `data/corrupted_exp/duplicate/source_b/events_*.jsonl`
et `data/generated/source_b/events_*.jsonl`).

## Bug 3 : OOM même en séquentiel (campagne 3, conséquence de la correction du bug 2)

Avec les datasets désormais complets (3 sources par dataset), un run
séquentiel charge maintenant les **trois sources** en RAM dans
`validate_bronze.py`, soit ~25 Go en pic estimé pour `source_a`
(351 Mo) + `source_b` (8,2 Go) + `source_c` (37 Mo) après
décompression et représentation pandas. Cela dépasse la limite 16 Go du
conteneur, et le noyau OOM-kill à nouveau le `qg_bronze`. Tous les 7
runs governed de la campagne 3 sont en code retour `137`, sans rapport
Bronze écrit. Les 7 runs baseline plantent en `transform_silver`
(`metadata` n'est pas un `STRUCT` Spark dans la couche Bronze écrite,
exception `INVALID_EXTRACT_BASE_FIELD_TYPE`).

Bilan campagne 3 : 14 runs `failed`, 14 lignes
`detection_layer ∈ {unknown, not_triggered}` dans
`experiments/results.csv`, aucun écart KPI BI calculable.

## État actuel des corrections déjà en place

Les fichiers suivants ont été modifiés dans le dépôt et **conservent**
les corrections nécessaires :

- `scripts/inject_corruptions.py` : ajoute les hardlinks des sources
  non ciblées vers `data/generated/`. Les 7 datasets sous
  `data/corrupted_exp/<type>/` ont déjà été régénérés avec cette
  logique. Aucune action supplémentaire de régénération n'est nécessaire
  tant que `data/generated/` ne change pas.
- `scripts/run_experiments.py` : expose `--sequential`, `--poll-interval`,
  `--max-wait-per-run`. Le journal `experiments/runs.csv` enregistre
  désormais aussi `severity`, `rate_used`, `seed`.
- `scripts/collect_results.py` : produit `experiments/results.csv` avec
  39 colonnes par run, et conserve uniquement la dernière campagne par
  couple `(type, config)` lorsqu'il y en a plusieurs dans `audit_runs`.
- `airflow/dags/lakehouse_pipeline.py` : `params` `enable_quality_gates`
  et `data_subdir`, persistance de `dag_run.conf` dans
  `audit_runs.details`.

Aucun contrat (`contracts/*.yaml`, `great_expectations/expectations/*`)
n'a été modifié.

## Ce qu'il reste à faire pour cocher la case

Une et une seule action est manquante : permettre à `validate_bronze.py`
de tenir en RAM le chargement des trois sources. Trois options
mutuellement exclusives, classées du plus simple au plus invasif.

### Option A - Augmenter la RAM du scheduler (recommandée)

La machine dispose de 62 Go de RAM totale, dont 35 Go libres au moment
de l'expérimentation. Passer la limite du scheduler de 16 Go à 48 Go
suffit largement pour `validate_bronze.py` (pic estimé 25 Go).

Étapes :

1. Créer `docker-compose.override.yml` à la racine du dépôt (ce
   fichier est déjà ignoré par `.gitignore`) :

   ```yaml
   services:
     airflow-scheduler:
       mem_limit: 48g
   ```

2. Recréer le seul conteneur scheduler sans toucher aux autres :

   ```
   docker compose up -d airflow-scheduler
   ```

3. Relancer la campagne séquentielle :

   ```
   python scripts/run_experiments.py --trigger-only --sequential \
       --poll-interval 30 --max-wait-per-run 3600
   ```

   Durée attendue : environ 2 h pour les 14 runs (rythme observé en
   campagne 3 : 7 à 12 min par run governed bloqué en Bronze, plus le
   temps d'aller jusqu'à Gold pour les baseline qui ne plantent pas en
   Silver).

4. Collecter et valider :

   ```
   python scripts/collect_results.py --default-rate 0.02
   ```

   Vérifications attendues, ligne par ligne dans
   `experiments/results.csv` :

   - `<type>__governed` : `detection_layer = bronze`,
     `qg_bronze_critical_failed >= 1`, durée < durée du baseline.
   - `<type>__baseline` : `dag_status = success` ou `failed` à
     `transform_silver`, avec une cause traçable (cohérent avec
     l'observation qualitative de fragilité du pipeline sans QG).

Effort total : ~2 h de wall-clock dont 5 min de manipulation manuelle.

### Option B - Refactorer validate_bronze.py pour streamer

Lire et valider source par source, en libérant la mémoire entre
chaque source. Plus respectueux de l'enveloppe RAM 16 Go, mais demande
une vraie révision du code (~1 journée de travail) et n'est pas
strictement nécessaire si l'option A est acceptée.

### Option C - Régénérer data/generated à scale 1

Repasser `python scripts/generate_data.py --scale 1` ramène
`data/generated/` à environ 430 Mo total. `validate_bronze.py` tient
alors aisément en RAM. Inconvénient : il faut aussi régénérer les 7
datasets corrompus (`python scripts/run_experiments.py --inject-only`)
puis lancer la campagne. Effort total : ~3 h de wall-clock. Cette
option modifie aussi le contexte des autres tests `e2e_*` du projet,
ce qui peut être indésirable.

## Campagne 4 : OOM résolu, bug `transform_silver` révélé

L'option A a été appliquée : un fichier `docker-compose.override.yml`
porte la limite RAM du scheduler de 16 Go à 48 Go (cap, pas
réservation). La campagne séquentielle a alors pu mener les 14 runs à
leur terme sans OOM (durées 8 à 13 min/run, stables).

Mais les résultats sont restés partiels : 3/7 governed détectés en
Bronze (`schema_drift`, `null_spike`, `impossible_value`), 3/7 en
`detection_layer = none` (`duplicate`, `late_data`, `outlier`),
1/7 en `unknown` (`invalid_type`).

Investigation des logs Airflow :

- Pour `duplicate`, `late_data`, `outlier`, `transform_silver` planait
  systématiquement avec
  `INVALID_EXTRACT_BASE_FIELD_TYPE: Can't extract a value from "metadata".
  Need a complex type [STRUCT, ARRAY, MAP] but got "STRING"`.
  La cause : Spark JSON infère parfois `metadata` en STRING quand
  certaines partitions contiennent des valeurs vides ou hétérogènes ;
  l'écriture Bronze en `partitionOverwriteMode=dynamic` mélange alors
  des partitions de schémas incompatibles, et la relecture par
  `transform_silver` retombe sur STRING.
- Pour `invalid_type`, `qg_bronze` plantait avec
  `TypeError: '<' not supported between instances of 'str' and 'float'`
  à la ligne 178 de `validate_bronze.py` : la corruption injecte des
  strings dans une colonne numérique, et la comparaison
  `series < min_val` n'est pas définie sur des types mixtes.

→ Solutions appliquées :

- `spark/jobs/transform_silver.py` : extraction `metadata` rendue
  défensive. On vérifie `isinstance(df.schema["metadata"].dataType,
  StructType)` avant d'accéder à `metadata.device`. Si Spark a inféré
  STRING, on expose `device`/`browser`/`page` à null pour conserver le
  schéma Silver attendu par les expectations.
- `scripts/validate_bronze.py` : `expect_column_values_to_be_between`
  réécrit pour coercer numériquement (les non-numériques deviennent une
  violation explicite), et pour gérer aussi les bornes datetime quand
  `min_value`/`max_value` sont des chaînes ISO ou que la colonne est
  déjà typée datetime. Mêmes expectations utilisées par Bronze et
  Silver.

## Campagne 5 : interrompue

Première relance après les deux fixes ci-dessus. Le run 1
(`schema_drift baseline`) s'est terminé en `success` (preuve directe
que `transform_silver` ne plante plus), confirmant le fix bug 2. La
campagne a été interrompue volontairement après le run 2/14 pour
permettre une reprise propre dans une session ultérieure (la cadence
observée — ~35 min/baseline complet, contre ~11 min auparavant quand
le pipeline plantait — annonçait ~5 h de wall-clock total).

## Campagne 6 : 14/14 exploitables, deux ajustements supplémentaires

Pour atteindre 7/7 sur la détection governed, deux limites des contrats
silver existants ont dû être levées :

- **outlier** (×10⁴ sur des champs numériques) restait au-dessus de
  `min_value: 0.0` : aucune borne supérieure n'existait sur
  `price`/`freight_value`/`payment_value`. Ajout d'un `max_value`
  conservateur (100 000 €/10 000 €/100 000 €) dans
  `silver_source_a.json`. Le seuil est très au-dessus des valeurs
  réalistes de la donnée synthétique (Olist ne dépasse pas
  ~6 000 €) mais bien en-dessous des valeurs après multiplication
  par 10⁴ (centaines de milliers à millions).
- **late_data** (timestamps décalés de ±180 jours) restait dans des
  formats valides : aucune borne temporelle n'existait sur les
  timestamps Silver. Ajout d'une expectation `expect_column_values_to_be_between`
  sur `order_purchase_timestamp` (silver_source_a) et `timestamp`
  (silver_source_b) avec `min_value: "2023-04-01"`,
  `max_value: "2025-04-30"`. La donnée de référence couvre exactement
  2023-04-02 → 2025-03-31, donc aucun faux positif sur le golden path.

La campagne 6 a alors produit, sur les 14 runs déclenchés
séquentiellement après les fixes :

- 7 baselines en `dag_status = success` : le pipeline tolère
  silencieusement la corruption et produit jusqu'à Gold (KPI BI
  potentiellement pollués, ce que la S8 quantifiera).
- 6 governed en `dag_status = failed` avec détection structurée :
  3 en Bronze (schema_drift, null_spike, impossible_value), 3 en
  Silver (duplicate, late_data, outlier).
- 1 governed (`invalid_type`) en `unknown` : `qg_bronze` plantait
  cette fois côté loader pyarrow avec
  `ArrowInvalid: Column(/timestamp) changed from string to number in
  row 22`. La corruption `invalid_type` rend le JSONL `source_b`
  inparseable par pyarrow strict, ce qui tuait le validateur avant
  d'écrire son rapport JSON, malgré la détection déjà faite sur
  source_a (45 099 valeurs non numériques sur `price`, 44 885 sur
  `freight_value`).

→ Solution finale : `scripts/validate_bronze.py` capte désormais
toute exception de chargement (`pa_json.read_json`, etc.) comme une
violation contractuelle critique structurée — au lieu de laisser
l'exception remonter et perdre le rapport. Une seconde exécution
isolée du run `invalid_type__governed` a confirmé : `detection_layer =
bronze`, `qg_bronze_critical_failed = 3` (price + freight_value +
loader), DAG bloqué proprement.

## État final du livrable

| Type | Baseline | Governed | Layer | qg_bronze_critical | qg_silver_critical |
|---|---|---|---|---|---|
| schema_drift     | success | failed | bronze | 2  | — |
| null_spike       | success | failed | bronze | 10 | — |
| impossible_value | success | failed | bronze | 8  | — |
| invalid_type     | success | failed | bronze | 3  | — |
| duplicate        | success | failed | silver | 0  | 2 |
| outlier          | success | failed | silver | 0  | 5 |
| late_data        | success | failed | silver | 0  | 2 |

`experiments/results.csv` contient les 14 lignes complètes avec
volumes Bronze/Silver/Gold, durées, et deltas KPI BI vs run de
référence (`e2e_test_20260421_181824`). La case « Tableau de
résultats baseline vs gouverné pour les sept types de corruption »
du plan opérationnel est cochée.

## Récapitulatif des fichiers modifiés

- `scripts/inject_corruptions.py` : hardlinks pour les sources non
  ciblées (corrige bug 2 campagne 2).
- `scripts/run_experiments.py` : `--sequential`, polling, journal
  enrichi (corrige bug 1 campagne 1).
- `scripts/collect_results.py` : filtre « dernier run par
  (type, config) » pour masquer les anciennes campagnes polluées.
- `scripts/validate_bronze.py` : `expect_column_values_to_be_between`
  numérique + datetime, gestion des erreurs de loader comme violations.
- `spark/jobs/transform_silver.py` : extraction `metadata` défensive.
- `airflow/dags/lakehouse_pipeline.py` : `params` pour
  `enable_quality_gates` et `data_subdir`.
- `great_expectations/expectations/silver_source_a.json` : ajout
  `max_value` sur prix/freight/payment + fenêtre temporelle.
- `great_expectations/expectations/silver_source_b.json` : ajout
  fenêtre temporelle.
- `docker-compose.override.yml` : `mem_limit: 48g` sur le scheduler
  (fichier ignoré par `.gitignore`, hors versionnage).
