# Analyse S8 - detection effective des corruptions

Source : `experiments/results.csv` (14 runs, 7 types x {baseline, governed}), croise avec `data/corrupted_exp/<type>/_manifest.jsonl` et les rapports QG `reports/{bronze,silver}_report_<run_id>.json`.

## Tableau de synthese

| Type | Layer | DAG bloque | Detection vraie | Lignes flaguees | Surcout duree |
|---|---|---|---|---|---|
| duplicate | none | non | non | non extractible | +13.4% |
| impossible_value | bronze | oui | oui | 79 434 | -78.8% |
| invalid_type | bronze | oui | oui | 89 984 | -82.0% |
| late_data | silver | oui | oui | 8 515 | +4.9% |
| null_spike | bronze | oui | oui | 745 289 | -74.2% |
| outlier | silver | oui | oui | 44 394 | +20.2% |
| schema_drift | bronze | oui | oui | 536 452 | -75.0% |

*DAG bloque* : la QG a stoppe le pipeline. *Detection vraie* : au moins une expectation primaire (source/colonne ciblee par le manifest) a echoue. *Lignes flaguees* : cardinalites extraites des messages QG quand le format le permet.

## Mesures par type

### `duplicate`

- sources ciblees par le manifest : source_a (44 853 entrees)
- layer de blocage : `none` (baseline=success, governed=success)
- duree governed vs baseline : +13.4% (2004s vs 1768s)
- excedent de deduplication Silver (source_a) vs run de reference : 44 853 lignes

### `impossible_value`

- sources ciblees par le manifest : source_a (134 907 entrees), source_c (15 760 entrees)
- layer de blocage : `bronze` (baseline=success, governed=failed)
- duree governed vs baseline : -78.8% (452s vs 2132s)
- excedent de deduplication Silver (source_a) vs run de reference : 0 lignes

### `invalid_type`

- sources ciblees par le manifest : source_a (134 936 entrees), source_b (1 121 864 entrees)
- layer de blocage : `bronze` (baseline=success, governed=failed)
- duree governed vs baseline : -82.0% (374s vs 2081s)
- excedent de deduplication Silver (source_a) vs run de reference : -316 lignes

### `late_data`

- sources ciblees par le manifest : source_b (560 255 entrees)
- layer de blocage : `silver` (baseline=success, governed=failed)
- duree governed vs baseline : +4.9% (2548s vs 2429s)
- excedent de deduplication Silver (source_a) vs run de reference : 0 lignes

### `null_spike`

- sources ciblees par le manifest : source_a (44 878 entrees), source_b (560 463 entrees)
- layer de blocage : `bronze` (baseline=success, governed=failed)
- duree governed vs baseline : -74.2% (445s vs 1724s)
- excedent de deduplication Silver (source_a) vs run de reference : -224 lignes

### `outlier`

- sources ciblees par le manifest : source_a (44 878 entrees)
- layer de blocage : `silver` (baseline=success, governed=failed)
- duree governed vs baseline : +20.2% (2138s vs 1778s)
- excedent de deduplication Silver (source_a) vs run de reference : 0 lignes

### `schema_drift`

- sources ciblees par le manifest : source_a (24 entrees), source_b (15 entrees)
- layer de blocage : `bronze` (baseline=success, governed=failed)
- duree governed vs baseline : -75.0% (437s vs 1744s)
- excedent de deduplication Silver (source_a) vs run de reference : 0 lignes

## Ecart relatif des KPI metier (baseline)

Mesure par rapport au run de reference `e2e_reference_20260905_000611` (donnees propres). Les runs governed bloques ne produisent pas de Gold : l'observable est `gold_rows = 0`, l'effet attendu de la gouvernance.

| Type | dim_produit | dim_client | fact_transactions | fact_evenements | max abs |
|---|---|---|---|---|---|
| duplicate | +0.00% | +0.00% | +0.00% | +0.00% | 0.00% |
| impossible_value | +0.00% | +0.00% | +31.39% | +56.71% | 56.71% |
| invalid_type | +0.00% | -1.99% | -0.08% | +57.03% | 57.03% |
| late_data | +0.00% | +0.00% | +0.00% | +56.71% | 56.71% |
| null_spike | +0.00% | -1.20% | +6.63% | +0.00% | 6.63% |
| outlier | +0.00% | +0.00% | +0.00% | +0.00% | 0.00% |
| schema_drift | +0.00% | +0.00% | +0.00% | +0.00% | 0.00% |

Diagnostics detailles par type, faux negatifs (duplicate, late_data) et limites de l'analyse : memoire, chapitres 7 et 8.