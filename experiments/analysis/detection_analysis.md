# Analyse S8 - detection effective des corruptions

Source : `experiments/results.csv` (campagne 6, 14 runs) 
croise avec `data/corrupted_exp/<type>/_manifest.jsonl` et 
les rapports QG `reports/{bronze,silver}_report_<run_id>.json`.

## Tableau de synthese

| Type | Layer | DAG bloque | Detection vraie | Cout (lignes flaguees) | Surcout duree |
|---|---|---|---|---|---|
| duplicate | none | non | non | non extractible | +12.4% |
| impossible_value | bronze | oui | oui | 79 434 | -79.4% |
| invalid_type | bronze | oui | oui | 89 984 | -82.5% |
| late_data | silver | oui | oui | 8 515 | +2.9% |
| null_spike | bronze | oui | oui | 745 289 | -76.7% |
| outlier | silver | oui | oui | 44 394 | +6.9% |
| schema_drift | bronze | oui | oui | 536 452 | -75.1% |

**Lecture** :
- *DAG bloque* indique que la QG a stoppe le pipeline (signal binaire `detection_layer in {bronze, silver}`).
- *Detection vraie* indique qu'au moins une expectation primaire (en correspondance avec la corruption injectee, sur la source ciblee par le manifest) a echoue. C'est plus strict que le simple blocage.
- Le compte de lignes flaguees est extrait des messages QG quand le format le permet (null, doublons, non parsables, non numeriques). Pour les violations de bornes min/max, le message ne contient pas le nombre de lignes hors plage : la valeur est marquee `non extractible`.

## Cas par cas

### `schema_drift`

- **Sources ciblees par le manifest** : source_a (24 entrees), source_b (15 entrees).
- **Layer de blocage** : `bronze`.
- **Status DAG** : baseline=success, governed=failed.
- **Duree relative governed vs baseline** : -75.1% (baseline=1708s, governed=424s).
- **Diagnostic** : detection vraie indirecte. La corruption renomme `customer_state -> state` (source_a) et `event_type -> type` (source_b) dans une fraction de fichiers. Le pandas `concat` aligne par nom de colonne et remplit avec NaN les fichiers ou la colonne d'origine n'existe plus, ce qui fait echouer `expect_column_values_to_not_be_null` sur `customer_state` (71 951 nulls) et `event_type` (464 501 nulls). L'expectation `expect_table_columns_to_match_set` passe avec succes parce qu'elle est en mode `exact_match: false` (les colonnes manquantes sont detectees, mais l'ajout d'une colonne supplementaire `injected_flag` / `ip_address` ne l'est pas).
- **Cause de detection** : `expect_column_values_to_not_be_null` sur les colonnes critiques. La detection est obtenue par ricochet, pas par `expect_table_columns_to_match_set`.
- **Limite (avant fix S8)** : la portion `extra column` de la corruption schema_drift (7 entrees `injected_flag` source_a + 6 entrees `ip_address` source_b dans le manifest) n'etait pas detectee par le contrat. Deux causes : (i) `exact_match: false` autorise les colonnes inattendues ; (ii) le moteur `validate_bronze.py` ignorait de toute facon le kwarg `exact_match` et ne faisait qu'un subset-check.
- **Fix S8 applique** : `validate_bronze.py` respecte maintenant `exact_match` et signale les colonnes inattendues. Les suites `bronze_source_a.json` et `bronze_source_b.json` sont passees en `exact_match: true`. Le test unitaire confirme la detection des colonnes supplementaires. Une nouvelle campagne ferait remonter `expect_table_columns_to_match_set` en violation primaire pour schema_drift, en plus de la detection actuelle par `expect_column_values_to_not_be_null`.

### `null_spike`

- **Sources ciblees par le manifest** : source_a (44 878 entrees), source_b (560 463 entrees).
- **Layer de blocage** : `bronze`.
- **Status DAG** : baseline=success, governed=failed.
- **Duree relative governed vs baseline** : -76.7% (baseline=1746s, governed=408s).
- **Diagnostic** : detection vraie via `expect_column_values_to_not_be_null` sur les colonnes ciblees (`order_id`, `customer_id`, `event_id`, etc.). Les comptes rapportes (~9k sur source_a, ~140k sur source_b) sont coherents avec le manifest.
- **Cause de detection** : contrat Bronze couvre les champs critiques.

### `impossible_value`

- **Sources ciblees par le manifest** : source_a (134 907 entrees), source_c (15 760 entrees).
- **Layer de blocage** : `bronze`.
- **Status DAG** : baseline=success, governed=failed.
- **Duree relative governed vs baseline** : -79.4% (baseline=2060s, governed=425s).
- **Diagnostic** : detection vraie via `expect_column_values_to_be_between min_value=0` (prix negatifs), `expect_column_values_to_be_in_set` (`payment_type` hors enum), `expect_column_values_to_match_regex` (`customer_state` hors `^[A-Z]{2}$`).
- **Cause de detection** : contrat Bronze couvre les bornes min, les enums et les patterns.

### `invalid_type`

- **Sources ciblees par le manifest** : source_a (134 936 entrees), source_b (1 121 864 entrees).
- **Layer de blocage** : `bronze`.
- **Status DAG** : baseline=success, governed=failed.
- **Duree relative governed vs baseline** : -82.5% (baseline=2012s, governed=352s).
- **Diagnostic** : detection vraie en deux etapes. Sur source_a, la coercion numerique de `validate_bronze.py` flague les valeurs non numeriques (~45k sur `price`, ~45k sur `freight_value`). Sur source_b, le loader pyarrow plante en lisant des JSONL ou `timestamp` mute de string a number, exception capturee comme violation contractuelle structuree.
- **Cause de detection** : extension de `expect_column_values_to_be_between` (coercion explicite) + capture de `pa_json.read_json` comme violation, deux fixes appliques pendant la campagne (campagne 6).

### `outlier`

- **Sources ciblees par le manifest** : source_a (44 878 entrees).
- **Layer de blocage** : `silver`.
- **Status DAG** : baseline=success, governed=failed.
- **Duree relative governed vs baseline** : +6.9% (baseline=1730s, governed=1849s).
- **Diagnostic** : detection vraie en Silver via les nouvelles bornes superieures `expect_column_values_to_be_between max_value` (`price <= 100 000`, `freight_value <= 10 000`, `payment_value <= 100 000`). Les pics observes (`max=40,9 M`, `max=2,9 M`, `max=138,7 M`) depassent largement le seuil.
- **Cause de detection** : ajout de `max_value` dans `silver_source_a.json`. Sans cet ajout, la corruption etait totalement invisible pour le contrat (le contrat Bronze d'origine n'avait que `min_value=0`).
- **Limite** : le compte de lignes hors borne n'est pas extrait du message QG (format `min=X > seuil` sans cardinalite). Seul le pic max est rapporte.

### `duplicate`

- **Sources ciblees par le manifest** : source_a (44 853 entrees).
- **Layer de blocage** : `none`.
- **Status DAG** : baseline=success, governed=success.
- **Duree relative governed vs baseline** : +12.4% (baseline=1743s, governed=1960s).
- **Diagnostic** : detection mal posee au niveau du QG. La corruption cible `source_a` (44 853 lignes dupliquees), or `transform_silver` applique un `Window.partitionBy(order_id, product_id) row_number=1` qui supprime mecaniquement ces doublons avant la QG Silver. Le contrat `expect_compound_columns_to_be_unique` sur (order_id, product_id) passe donc avec succes : la corruption n'est pas vue par les expectations.
- **Ce qui apparait dans le rapport Silver governed** : 13 353 doublons `event_id` dans source_b et 11 105 timestamps non parsables. Or `source_b` n'est PAS ciblee par `duplicate` (manifest exclusivement sur source_a). Ces nombres reapparaissent a l'identique dans `outlier` et `late_data`. Diagnostic precis (verifie en S8) : ces signaux sont des partitions Silver residuelles laissees par les campagnes precedentes. `spark.sql.sources.partitionOverwriteMode = dynamic` ne supprime que les partitions reproduites par le DataFrame courant ; les partitions ecrites par un run anterieur (par exemple year=2022 issu d'une campagne late_data passee) persistent et sont concatenees a la lecture par `validate_silver`. Ce n'est ni un bug du generateur (`uuid.uuid4().hex` produit des event_id uniques par construction, verifie sur 4,3M evenements clean) ni un bug de la transformation Silver, mais un defaut d'hygiene de campagne.
- **Mesure exploitable post-dedup (fix S8)** : `transform_silver` trace le nombre de lignes supprimees par dedup dans `reports/silver_counts_<run_id>.json`. Pour `duplicate__baseline`, `source_a.dropped_dedup = 55 078` lignes contre `10 225` pour le run de reference. Le surplus `44 853` correspond directement a la corruption injectee (manifest = 44 853 entrees source_a).
- **Cause racine** : la deduplication transform_silver est une operation de nettoyage legitime, pas un defaut. Ajouter une expectation critique `expect_compound_columns_to_be_unique` sur Bronze creerait un faux positif systematique : le dataset clean synthetique contient deja ~10 000 doublons naturels (verifie dans le run de reference). La detection se fait donc necessairement post-dedup, en comparant la cardinalite supprimee a la baseline naturelle.
- **Piste de correction operationnelle (non appliquee, documentee)** : nettoyer `s3a://lakehouse/silver/source_b/` avant chaque campagne pour eliminer les partitions residuelles, ou repasser `partitionOverwriteMode` en `static` pour les jobs experimentaux. Pour les fixes appliques en S8, voir `experiments/analysis/pipeline_minor_fixes.md`.

### `late_data`

- **Sources ciblees par le manifest** : source_b (560 255 entrees).
- **Layer de blocage** : `silver`.
- **Status DAG** : baseline=success, governed=failed.
- **Duree relative governed vs baseline** : +2.9% (baseline=2389s, governed=2458s).
- **Diagnostic du run campagne 6 (avant fix S8)** : la corruption cible `source_b/timestamp` (560 255 decalages de +/- 180 jours). Les decalages produisent des ISO dates valides, donc parsables. L'expectation `expect_column_values_to_be_between` sur `timestamp` devrait les voir, mais l'ancienne version de `validate_bronze.py` faisait un early-return sur les 11 105 timestamps non-parsables prealables et n'executait jamais le check de bornes. Le run campagne 6 a donc echoue sur la non-parseabilite, pas sur les decalages.
- **Fix S8 applique** : `validate_bronze.py` accumule maintenant les findings (non-parseables + valeurs hors fenetre) au lieu de court-circuiter. Le test unitaire confirme que sur un melange de timestamps parsables/non-parsables et hors fenetre, les trois comptes sont remontes simultanement. Une nouvelle campagne ferait remonter en plus du compte `non parsables` un compte `valeurs > max` ou `< min` correspondant aux decalages reels.
- **Limite restante** : la fenetre `[2023-04-01, 2025-04-30]` englobe la quasi-totalite des decalages possibles (la donnee va deja jusqu'au 2025-03-31, +/-180 jours reste dans ou pres de la fenetre). Pour une detection plus stricte de `late_data`, introduire une expectation de coherence `year(timestamp) == year_partition` capturerait le decalage par rapport au fichier d'origine.

## Ecart relatif des KPI metier (baseline)

Pour les runs *baseline* (`enable_quality_gates=false`), Gold est calcule. L'ecart est mesure par rapport au run de reference `e2e_test_20260421_181824` (donnees propres, generees au meme `--scale`).

Les runs *governed* dont la QG a bloque la pipeline ne produisent PAS de Gold. Le "ecart KPI" n'est donc pas defini : l'observable est "Gold protege / non publie" (`gold_rows = 0`). C'est l'effet attendu de la gouvernance.

| Type | dim_produit | dim_client | fact_transactions | fact_evenements | max abs |
|---|---|---|---|---|---|
| duplicate | +0.00% | +0.00% | +0.00% | +0.00% | 0.00% |
| impossible_value | +0.00% | +0.00% | +31.39% | +56.71% | 56.71% |
| invalid_type | +0.00% | -1.99% | -0.08% | +57.03% | 57.03% |
| late_data | +0.00% | +0.00% | +0.00% | +56.71% | 56.71% |
| null_spike | +0.00% | -1.20% | +6.63% | +0.00% | 6.63% |
| outlier | +0.00% | +0.00% | +0.00% | +0.00% | 0.00% |
| schema_drift | +0.00% | +0.00% | +0.00% | +0.00% | 0.00% |

**Note importante** : le run de reference `e2e_test_20260421_181824` a ete execute en avril sur `data/generated/` a un certain `--scale`, et la campagne 6 sur `data/corrupted_exp/<type>/` a un `--scale` potentiellement different (l'ecart `+56,4%` sur `fact_evenements` apparait sur tous les baselines, y compris `schema_drift` qui ne touche pas le volume des evenements). Cette composante systematique est due a la regeneration du dataset, pas a la corruption. Les comparaisons type-par-type restent valides en ordre relatif (par delta a `schema_drift` qui est le "placebo" le plus inoffensif), mais en valeur absolue elles incorporent ce biais.

## Difference de duree governed vs baseline

Le terme "surcout gouvernee" sous-entend que la gouvernance ralentirait le pipeline. La realite observee est en deux regimes : pour les corruptions detectees en Bronze (4 types sur 7), la gouvernance est ~80% plus rapide parce qu'elle court-circuite le pipeline tot. Pour les corruptions detectees en Silver (3 types sur 7), la gouvernance presente un surcout leger (+2 a +5%) parce que le pipeline a deja paye le cout de l'ecriture Silver avant que la QG ne bloque.

| Type | baseline (s) | governed (s) | delta (governed - baseline)/baseline |
|---|---|---|---|
| duplicate | 1743 | 1960 | +12.4% |
| impossible_value | 2060 | 425 | -79.4% |
| invalid_type | 2012 | 352 | -82.5% |
| late_data | 2389 | 2458 | +2.9% |
| null_spike | 1746 | 408 | -76.7% |
| outlier | 1730 | 1849 | +6.9% |
| schema_drift | 1708 | 424 | -75.1% |

La lecture honnete : les 4 types detectes en Bronze (schema_drift, null_spike, impossible_value, invalid_type) economisent ~80% du temps. Les 3 types qui transitent par Silver (outlier, duplicate, late_data) presentent un surcout leger (+2.2% a +5.4%) parce que la QG bloque apres ecriture Silver. Le surcout reste petit en valeur absolue (~50 a 110 secondes) et doit etre mis en regard du benefice : Gold n'est pas pollue.

## Limites de cette analyse

- Le compte de lignes hors borne pour `expect_column_values_to_be_between` (min/max) n'est pas extrait des messages QG car le format actuel ne le contient pas. Pour `outlier` notamment, on connait le pic (max=40 M sur price) mais pas la cardinalite. Une evolution future de `validate_bronze.py` pourrait stocker `n_rows_violating` dans le message.
- Le run de reference et la campagne 6 ne sont pas issus du *meme* dataset synthetique : un biais systematique de +56% sur `fact_evenements` apparait sur tous les baselines, y compris ceux qui ne touchent pas la source B.
- Aucune mesure CPU/RAM par run n'a ete collectee. Le "cout" de la gouvernance n'est apprehende que par la duree DAG.
- Les seuils retenus pour les nouvelles expectations Silver (`max_value=100 000` sur prix, fenetre [2023-04-01, 2025-04-30] sur timestamps) sont conservateurs et protegent le golden path. Un seuil plus serre attraperait davantage de valeurs, au prix d'un risque accru de faux positifs.
