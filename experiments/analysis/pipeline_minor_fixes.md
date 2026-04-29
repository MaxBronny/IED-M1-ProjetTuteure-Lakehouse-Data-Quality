# Corrections mineures du pipeline (S8)

Document de tracabilite des corrections mineures appliquees au pipeline
suite a l'analyse S8. Chaque entree precise le defaut initial, la
cause technique, la correction effectuee, l'impact mesurable et les
limites restantes.

Aucun resultat brut existant n'a ete modifie : `experiments/results.csv`
et les rapports `reports/*.json` produits par la campagne 6 reflètent
le comportement *avant* corrections. Une nouvelle campagne sera
necessaire pour observer le comportement *apres* corrections sur des
runs reels (voir section finale).

## Fix 1 - duplicate : detection post-dedup quantitative

**Defaut initial.** La corruption `duplicate` injecte 44 853 lignes
dupliquees sur `source_a`. La QG Silver `expect_compound_columns_to_be_unique`
sur (order_id, product_id) passe avec succes, parce que la
transformation Silver `transform_silver.transform_source_a` applique
un `Window.partitionBy(order_id, product_id) row_number=1` qui
supprime les doublons avant le QG. La detection apparente en Silver
(13 353 doublons `event_id` sur `source_b`, constants entre runs)
provient de partitions Silver residuelles laissees par les campagnes
precedentes : `spark.sql.sources.partitionOverwriteMode = dynamic`
ne supprime que les partitions reproduites par le DataFrame courant.

**Verifications effectuees.**
- `data/generated/source_b/` ne contient pas de doublons `event_id` :
  4 374 801 evenements sur 200 fichiers, 4 374 801 event_id distincts,
  zero doublon. La generation s'appuie sur `uuid.uuid4().hex` qui
  garantit l'unicite par construction.
- Les rapports Silver des runs `duplicate__governed`, `outlier__governed`,
  `late_data__governed` rapportent les memes 13 353 doublons, signe
  d'un residu de campagne et non d'une regression ou d'une correlation
  avec la corruption.
- `silver_counts_e2e_test_20260421_181824.json` (run de reference,
  donnees propres) montre `source_a.dropped_dedup = 10 225`. Ces
  10 225 doublons naturels du dataset synthetique sont la baseline
  de comparaison.

**Correction appliquee.** Ajout d'une mesure post-dedup dans
`scripts/analyze_s8_results.py`. Le script lit
`reports/silver_counts_<run_id>.json` pour chaque run baseline et
governed, extrait `source_a.dropped_dedup` et calcule
`excess_silver_dropped_dedup_a = run - reference`. Le delta est
exporte dans `experiments/analysis/metrics_summary.csv`.

**Resultat mesure.**

| Type | dropped_dedup_a (baseline) | reference | excess | manifest source_a |
|---|---|---|---|---|
| duplicate | 55 078 | 10 225 | **44 853** | **44 853** |
| impossible_value | 10 225 | 10 225 | 0 | (n/a sur compound key) |
| invalid_type | 9 909 | 10 225 | -316 | (n/a) |
| late_data | 10 225 | 10 225 | 0 | (n/a) |
| null_spike | 10 001 | 10 225 | -224 | (n/a) |
| outlier | 10 225 | 10 225 | 0 | (n/a) |
| schema_drift | 10 225 | 10 225 | 0 | (n/a) |

L'excess sur `duplicate` correspond au nombre exact de duplicats
injectes par le manifest. La metrique distingue formellement
"corruption corrigee silencieusement par le nettoyage" de
"absence de corruption".

**Limite restante.** Cette detection est quantitative mais
**n'est pas bloquante** au sens du QG. La gouvernance ne stoppe pas
le pipeline sur cette signature : la dedup Silver est une
operation de nettoyage legitime que l'on n'a pas voulu remettre en
cause. Si l'on souhaite un blocage, il faut soit remettre la
deduplication apres une QG dediee (refactorisation Silver), soit
accepter d'ajouter une expectation critique
`expect_compound_columns_to_be_unique` sur Bronze, sachant qu'elle
echouerait sur les ~10 000 doublons naturels du dataset clean
(faux positif systematique).

**Pourquoi pas applique.** Modifier la generation pour eliminer les
10 225 doublons naturels (en garantissant l'unicite (order_id,
product_id) en sortie de `generate_data.py`) deplacerait le
periemtre du MVP : il faudrait revoir l'augmentation Faker. La
mesure post-dedup est la solution la plus honnete pour l'analyse
sans toucher a la generation.

**Defaut d'hygiene de campagne identifie.** Les partitions Silver
residuelles (13 353 doublons fantomes) auraient pu etre evitees en
nettoyant `s3a://lakehouse/silver/source_b/` avant chaque campagne.
Recommandation pour S9 (non appliquee, hors perimetre S8) : ajouter
une etape `make clean-experimental-state` qui supprime
`s3a://lakehouse/{bronze,silver,gold}/source_*/` avant la campagne
pour garantir un etat propre.

## Fix 2 - late_data : separation parseabilite / fenetre temporelle

**Defaut initial.** Dans
`scripts/validate_bronze.py:191-205` (avant fix), la branche datetime
de `expect_column_values_to_be_between` faisait un early-return des
qu'au moins une valeur etait non parsable :

```python
n_invalid = int(cmp_series.isna().sum())
if n_invalid > 0:
    return False, f"'{col}' {n_invalid} valeurs non parsables en date"
# le check de fenetre min/max ci-dessous n'etait jamais atteint si
# n_invalid > 0
```

Sur la campagne 6 `late_data__governed`, les 11 105 timestamps non
parsables prealables (effet de bord du dataset synthetique) ont
empeche l'evaluation des bornes. Les 560 255 decalages de timestamp
de la corruption injectee n'ont pas pu etre evalues par la regle
de fenetre, alors meme qu'ils sont parsables.

**Correction appliquee.** Suppression de l'early-return ; les trois
findings sont maintenant accumules :

```python
parseable = cmp_series.dropna()
n_below = int((parseable < min_ts).sum()) if min_ts is not None else 0
n_above = int((parseable > max_ts).sum()) if max_ts is not None else 0
issues_dt: list[str] = []
if n_invalid > 0:
    issues_dt.append(f"{n_invalid} non parsables en date")
if n_below > 0:
    actual_min = parseable.min()
    issues_dt.append(f"{n_below} valeurs < {min_val} (min observed: {actual_min})")
if n_above > 0:
    actual_max = parseable.max()
    issues_dt.append(f"{n_above} valeurs > {max_val} (max observed: {actual_max})")
```

**Verification effectuee.** Test unitaire avec un melange de
timestamps parsables/non-parsables et hors fenetre. Le message
remonte les trois comptes simultanement :

```
'ts' 1 non parsables en date ; 1 valeurs < 2023-04-01 (min observed: 2022-10-04 00:00:00) ; 1 valeurs > 2025-04-30 (max observed: 2025-09-27 00:00:00)
```

Sur des donnees cleanes (timestamps parsables et dans la fenetre),
le retour reste `True, "'ts' dans la fenetre temporelle"`.

**Limite restante.** La fenetre `[2023-04-01, 2025-04-30]` retenue
en S7 englobe la quasi-totalite des decalages possibles : la donnee
clean va deja jusqu'au 2025-03-31, donc des decalages de +/- 180 jours
restent en grande partie a l'interieur ou pres de la fenetre. Pour
une detection plus stricte de `late_data` il faudrait introduire une
expectation de coherence `year(timestamp) == year_partition` qui
capturerait directement le decalage par rapport au fichier d'origine.
Cet ajout sort du perimetre du MVP S8.

## Fix 3 - schema_drift : detection des colonnes inattendues

**Defaut initial.** Deux problemes cumules.

1. Les suites `bronze_source_a.json` et `bronze_source_b.json` etaient
   en `"exact_match": false`, autorisant les colonnes
   supplementaires.
2. Le moteur `validate_bronze.evaluate_expectation` ne respectait
   meme pas le kwarg `exact_match` : il faisait toujours un
   subset-check (`expected - actual`) et ignorait `actual - expected`.

Resultat : la portion `extra column` de la corruption schema_drift
(7 entrees `injected_flag` sur source_a + 6 entrees `ip_address` sur
source_b dans le manifest) n'etait jamais detectee par le contrat.

**Correction appliquee.**

1. `scripts/validate_bronze.py` : la branche
   `expect_table_columns_to_match_set` calcule maintenant
   `unexpected = actual - expected` et signale les colonnes
   inattendues quand `exact_match=true`.
2. `bronze_source_a.json` et `bronze_source_b.json` passes en
   `"exact_match": true`.

**Verification effectuee.** Test unitaire :

| Cas | exact_match | resultat |
|---|---|---|
| 3 colonnes presentes, 2 attendues | true | `False, "colonnes inattendues : ['c']"` |
| 3 colonnes presentes, 2 attendues | false | `True, "colonnes presentes"` (compatibilite descendante) |
| 3 colonnes presentes, 3 attendues | true | `True, "colonnes presentes"` |

Pas de regression sur les contrats Silver qui restent en
`exact_match: false` (leur cas d'usage est different : Silver ajoute
des colonnes derivees comme `year/month/day`, qu'on ne veut pas voir
echouer le QG).

**Limite restante.** Le contrat detecte maintenant
`injected_flag` ou `ip_address`, mais une nouvelle campagne est
necessaire pour observer la detection sur des runs reels. La
detection actuelle (par `expect_column_values_to_not_be_null` sur
les colonnes renommees) n'est pas remplacee, elle vient en
complement.

## Fix 4 - outlier : extraction de la cardinalite des violations de bornes

**Defaut initial.** Dans `scripts/validate_bronze.py:232-237` (avant
fix), la branche numerique de `expect_column_values_to_be_between`
emettait un message ne contenant que la valeur extreme observee :

```
'price' min=-999.94 < 0.0
'price' max=40921200.0 > 100000.0
```

L'analyse S8 ne peut pas extraire de ces messages le nombre de
lignes hors plage. La detection est binaire mais la cardinalite est
perdue. Pour `outlier` notamment, on connait le pic mais pas le
volume des violations.

**Correction appliquee.** Symetrie avec la branche datetime
(fix 2) : on calcule `n_below = (valid < min_val).sum()` et
`n_above = (valid > max_val).sum()` et on les inclut dans le
message :

```
'price' 2 valeurs < 0.0 (min observed: -7.0) ; 1 valeurs > 100000.0 (max observed: 200000.0)
```

Le format reste compatible avec la regex
`(\d{2,})\s+(?:valeurs|doublons|non parsables)` utilisee par
`scripts/analyze_s8_results.py` pour extraire les comptes.

**Verification effectuee.**

| Cas | message |
|---|---|
| Mix de valeurs avec 2 sous min, 1 au-dessus max | `'price' 2 valeurs < 0.0 (min observed: -7.0) ; 1 valeurs > 100000.0 (max observed: 200000.0)` |
| Strings dans une colonne numerique | `'price' 2 valeurs non numeriques` (inchange, fix campagne 6 preserve) |
| Valeurs cleanes dans les bornes | `'price' dans les bornes` (regression: pas de regression) |

**Limite restante.** Une nouvelle campagne est necessaire pour que
les rapports QG existants (`reports/*.json` issus de campagne 6)
contiennent ces nouveaux messages. L'analyse actuelle reflete les
anciens messages, donc la cardinalite reste non extractible pour
`outlier` jusqu'a la prochaine campagne.

## Synthese des corrections

| Fix | Fichier(s) modifie(s) | Type de correction | Impact attendu (apres nouvelle campagne) |
|---|---|---|---|
| 1 | `scripts/analyze_s8_results.py` | Enrichissement analyse | Mesure quantitative duplicate via dropped_dedup |
| 2 | `scripts/validate_bronze.py` | Bug fix logique | `late_data` detecte sur les decalages reels (pas juste les non parsables) |
| 3 | `scripts/validate_bronze.py`, `bronze_source_a.json`, `bronze_source_b.json` | Bug fix logique + contrat | `schema_drift extra column` detecte explicitement |
| 4 | `scripts/validate_bronze.py` | Enrichissement message | Cardinalite extractible pour `impossible_value` et `outlier` |

## Validation globale

- `scripts/analyze_s8_results.py` regenere `metrics_summary.csv` et
  `detection_analysis.md` sans erreur ; les 4 figures sont
  reproduites a l'identique pour les metriques portant sur la
  campagne 6 (les corrections 2/3/4 ne changent les rapports QG
  qu'apres une nouvelle campagne ; la correction 1 enrichit les
  metriques, qui apparaissent maintenant dans le CSV avec 8
  colonnes supplementaires).
- Aucun resultat brut n'a ete modifie. `experiments/results.csv`,
  les manifests `data/corrupted_exp/<type>/_manifest.jsonl` et les
  rapports `reports/*.json` sont inchanges.
- Test unitaire `python3 -c '...'` sur `evaluate_expectation`
  exerce les 3 fixes du validator et un cas de non-regression
  (donnees cleanes), tous OK.
- Le pipeline DAG n'a pas ete relance : aucune validation
  d'integration sur la stack n'a ete effectuee. C'est l'objet de
  la prochaine campagne, voir ci-dessous.

## Necessite d'une nouvelle campagne experimentale

**Oui, une nouvelle campagne est necessaire** pour exercer les
fixes 2, 3 et 4 sur de vrais runs et produire un nouveau
`results.csv` qui reflete le comportement corrige. Sans cela :

- `late_data` continuera a apparaitre comme detecte sur les seuls
  non parsables dans les rapports historiques.
- `schema_drift extra column` ne remontera pas dans les anciens
  rapports.
- La cardinalite des violations de bornes restera non extractible
  pour `impossible_value` et `outlier` dans l'analyse historique.

Conditions a verifier avant la nouvelle campagne :
1. Nettoyer `s3a://lakehouse/silver/source_b/` (et idealement les
   prefixes `bronze/source_*` et `silver/source_*` complets) pour
   eliminer les partitions residuelles des campagnes precedentes.
2. Conserver l'override `docker-compose.override.yml` (`mem_limit:
   48g`) sur le scheduler.
3. Lancer
   `python3 scripts/run_experiments.py --trigger-only --sequential
   --poll-interval 30 --max-wait-per-run 3600`
   (duree attendue ~5 h sur le scale actuel).
4. Lancer `python3 scripts/collect_results.py --default-rate 0.02`
   pour regenerer `experiments/results.csv`.
5. Lancer `python3 scripts/analyze_s8_results.py` pour mettre a
   jour `metrics_summary.csv`, les figures et le markdown.

La nouvelle campagne ne change pas le perimetre du MVP : elle ne
fait qu'utiliser le pipeline existant avec les contrats corriges.

## Confirmation par campagne 7 (post-nettoyage MinIO)

Une nouvelle campagne (dite *campagne 7*) a ete executee apres avoir
purge `s3a://lakehouse/{bronze,silver,gold}/` pour eliminer les
partitions residuelles des campagnes anterieures. Resultats agreges
dans `experiments/results.csv` regenere :

- 7 baselines en `success`, comme attendu.
- 6 governed en `failed` avec detection structuree.
- 1 governed (`duplicate__governed`) en `success`. Confirmation
  empirique du diagnostic du fix 1 : sans partitions silver
  fantomes, le QG ne voit plus rien sur la corruption duplicate ;
  `transform_silver` la corrige silencieusement et le pipeline va
  jusqu'a Gold.
- Cardinalites desormais extractibles : `outlier` rapporte 44 394
  violations de bornes (manifeste = 44 878, soit ~99 %) ;
  `impossible_value` rapporte 79 434 violations (vs 33 845 en
  campagne 6) ; `late_data` rapporte 8 515 valeurs hors fenetre
  (en plus des 11 105 non parsables historiques).
- `schema_drift` rapporte 5 violations primaires (vs 3 en
  campagne 6), grace a la detection des colonnes inattendues
  (`exact_match: true`).

Score reel post-campagne 7 : **6 / 7 corruptions detectees par les
QG**. Le 7e cas (duplicate) est mesurable uniquement par la
metrique post-dedup `excess_silver_dropped_dedup_a` (= 44 853, exact).

## Procedure reproductible de nettoyage de campagne (S8)

**Probleme observe.** Les campagnes successives accumulent des
partitions Spark residuelles dans `s3a://lakehouse/{bronze,silver,
gold}/`. `partitionOverwriteMode = dynamic` ne supprime que les
partitions reproduites par le DataFrame courant, donc les
partitions ecrites par un run anterieur (par exemple `year=2022`
issu d'une campagne `late_data` passee) persistent. Ces residus
sont concatenes a la lecture par `validate_silver` et provoquent
des faux signaux (typiquement les 13 353 doublons `event_id` et
les 11 105 timestamps non parsables observes en campagne 6 sur
les runs `duplicate`, `outlier`, `late_data`).

**Procedure reproductible.** Un script `scripts/clean_experiments.sh`
encapsule le nettoyage. Une cible Makefile `clean-experiments`
expose le script avec un mode dry-run par defaut.

```bash
make clean-experiments                          # dry-run, listing seul
make clean-experiments ARGS="--yes"             # applique
make clean-experiments ARGS="--yes --reports"   # + rapports exp__* locaux
```

Operations effectuees en mode `--yes` :

| Cible | Action | Effet |
|---|---|---|
| `local/lakehouse/bronze/` | `mc rm --recursive` | Vide la couche Bronze experimentale |
| `local/lakehouse/silver/` | `mc rm --recursive` | Vide la couche Silver experimentale (elimine les partitions fantomes) |
| `local/lakehouse/gold/` | `mc rm --recursive` | Vide la couche Gold experimentale |
| `experiments/logs/campaign_*.log` | `find -delete` | Supprime les logs de campagnes precedentes |
| `reports/{bronze,silver}_report_exp__*` | `find -delete` (avec `--reports`) | Supprime les rapports QG des campagnes experimentales (les e2e_* sont preserves) |

Operations explicitement non touchees :

- `local/lakehouse/quality_reports/` (rapports archives sur MinIO)
- `data/initial/`, `data/generated/`, `data/corrupted_exp/`
  (donnees sources, hardlinks et manifests)
- `experiments/results.csv`, `experiments/runs.csv`,
  `experiments/analysis/*` (analyses produites)
- `reports/*e2e_*` (rapports du run de reference)
- Table `audit_runs` PostgreSQL : `collect_results.py` filtre sur
  le dernier run par couple `(type, config)`, donc l'historique
  est conserve sans nuire aux analyses suivantes.

**Verification du dry-run.** Le mode par defaut affiche les
volumes qui seraient effaces sans toucher a quoi que ce soit. Le
mode `--yes` execute reellement et necessite le conteneur
`lakehouse_minio` actif (sinon l'etape MinIO est sautee avec un
avertissement).

**Quand l'utiliser.** Avant chaque campagne experimentale qui se
veut comparable a une autre. Si l'on accepte que les campagnes
soient sequentielles avec accumulation de residus, on peut s'en
passer, mais on perd la garantie d'isolation des runs.

## Documentation du cas `duplicate`

`duplicate` est le seul des 7 types de corruption pour lequel la
gouvernance, telle que codifiee aujourd'hui, **ne stoppe pas** le
pipeline. Cette section documente pourquoi, et explique pourquoi
ce comportement est defendable methodologiquement plutot que
dissimule pour atteindre artificiellement un score 7/7.

### Trois statuts possibles d'une corruption injectee

Pour chaque corruption, une de ces trois situations s'applique :

1. **Detectee par une quality gate.**
   La corruption produit une violation de contrat (expectation
   critique en echec) au passage Bronze ou Silver. Le DAG Airflow
   passe en `failed`, Gold n'est pas produit. Detection vraie au
   sens du livrable.
   *Cas observes : schema_drift, null_spike, impossible_value,
   invalid_type, outlier, late_data (voir reserves ci-dessous sur
   late_data).*

2. **Corrigee silencieusement par une transformation.**
   La corruption traverse les contrats sans declencher de
   violation parce qu'une operation de nettoyage normale du
   pipeline (deduplication, dropna, normalisation) la rend
   indetectable a posteriori. Le DAG passe en `success`, Gold est
   produit, et il peut etre numeriquement equivalent a Gold sur
   donnees propres. Le contrat ne signale rien parce que les
   violations ont ete annulees par la transformation.
   *Cas observe : duplicate.*

3. **Non detectee.**
   La corruption traverse les contrats parce qu'aucune expectation
   ne la cible et qu'aucune transformation ne la corrige. Gold est
   produit avec des donnees corrompues qui polluent les KPI BI.
   *Aucun cas pur observe ici, parce qu'au moins l'un des deux
   premiers comportements s'applique pour les 7 types.*

### Pourquoi `duplicate` releve du statut 2

`scripts/inject_corruptions.py:inject_duplicate` clone des lignes
existantes de `source_a` (44 853 entrees au manifest, conservation
de la cle primaire). Au passage Silver, `transform_silver.transform_source_a`
applique :

```python
window = Window.partitionBy(*SOURCE_A_DEDUP_KEYS).orderBy(
    F.col("order_purchase_timestamp").desc_nulls_last()
)
df = df.withColumn("_rn", F.row_number().over(window)) \
       .where(F.col("_rn") == 1).drop("_rn")
```

avec `SOURCE_A_DEDUP_KEYS = ["order_id", "product_id"]`.

Toutes les lignes dupliquees partagent la meme cle composite et
sont donc fusionnees a une seule occurrence. La QG silver
`expect_compound_columns_to_be_unique` sur (order_id, product_id)
passe avec succes parce qu'a ce stade il n'y a plus de doublons.

Conclusion : `transform_silver` corrige la corruption avant que la
QG ne puisse la voir. Ce n'est ni un bug ni un manquement du
contrat : la deduplication est une regle metier legitime
(plusieurs systemes amonts peuvent produire le meme order_id pour
la meme ligne de commande, et la convention retenue est de garder
la plus recente).

### Pourquoi un comptage 7/7 serait trompeur

Compter `duplicate` dans le score "X corruptions sur 7 detectees
par les QG" reviendrait a confondre :

- "le DAG s'est arrete sur une violation de contrat"
- "le DAG est passe en `success` parce qu'une transformation a
  efface la corruption"

Les deux situations ont des consequences operationnelles
opposees : dans le premier cas, l'operateur est notifie et doit
investiguer ; dans le second, rien n'est notifie et la corruption
est invisible meme si elle est numeriquement annulee. Comptabiliser
le second comme une "detection" donnerait l'impression que les
quality gates protegent contre `duplicate`, ce qui n'est pas le
cas dans le pipeline actuel.

### Le signal honnete : `excess_silver_dropped_dedup_a`

`transform_silver` produit un rapport de volumes par run dans
`reports/silver_counts_<run_id>.json`. Ce rapport contient
`source_a.dropped_dedup` : le nombre de lignes supprimees par la
deduplication. Sur le run de reference (donnees propres), cette
valeur est `10 225` (doublons naturels du dataset synthetique).
Sur le run baseline `duplicate`, elle est `55 078`. Le surplus,
`44 853`, correspond exactement au nombre de duplicats injectes
selon le manifest.

Ce signal est integre a `scripts/analyze_s8_results.py` :
`metrics_summary.csv` contient les colonnes
`baseline_silver_dropped_dedup_a`, `ref_silver_dropped_dedup_a`,
`excess_silver_dropped_dedup_a`. Le delta excess est la mesure de
detection quantitative pour `duplicate`. Cette mesure est :

- **post-dedup, donc post-correction** : on detecte que la
  correction a eu lieu, pas la corruption elle-meme ;
- **non bloquante** : le DAG a deja produit Gold quand la mesure
  est disponible ;
- **fiable en magnitude** : le delta est strictement egal au
  nombre de duplicats injectes, parce que `dropna` n'agit pas
  avant la dedup sur la couple (order_id, product_id) clean.

### Defendabilite dans le memoire

Plutot que de gonfler artificiellement le score de detection, le
memoire peut presenter ce constat :

> Sur 7 types de corruption injectes, 6 declenchent une violation
> contractuelle bloquante au niveau Bronze ou Silver. Le 7e
> (`duplicate`) est efface par la deduplication metier integree a
> la transformation Silver et ne peut pas etre vu par les contrats
> appliques aux sorties Silver. Une mesure quantitative
> complementaire (`excess_silver_dropped_dedup_a`) permet
> neanmoins de chiffrer la corruption a posteriori. Cette
> distinction entre "violation contractuelle bloquante" et
> "correction silencieuse" est une limite methodologique
> structurelle de l'approche "data quality as code" lorsqu'elle
> est combinee a une transformation qui nettoie ses entrees.

Ce constat est defendable et ne demande pas a etre maquille en
detection 7/7.

### Pistes pour aller plus loin (hors perimetre S8)

Si l'on souhaite remettre `duplicate` dans le perimetre des
detections bloquantes, il faut soit :

1. Ajouter un QG entre l'ecriture Bronze et la dedup Silver
   (un bronze post-ingest custom, ou une transformation
   intermediaire qui evalue la cle composite). Cela complexifie
   la pipeline et demande une etape supplementaire au DAG.
2. Stabiliser la generation pour eliminer les ~10 000 doublons
   naturels du dataset synthetique, puis ajouter
   `expect_compound_columns_to_be_unique` en *critical* sur
   bronze_source_a. Cela implique de revoir l'augmentation Faker
   dans `scripts/generate_data.py`.
3. Conserver `expect_compound_columns_to_be_unique` en *warning*
   sur Bronze (non bloquant), avec un seuil de tolerance. La QG
   produit une alerte mais ne bloque pas.

Les options 1 et 2 sortent du perimetre du MVP. L'option 3 reste
faisable mais introduit la notion de seuil de tolerance qui n'est
pas presente ailleurs dans les contrats actuels.

## Decision sur `late_data` : Option A retenue (documentation)

Apres exercice complet du fix #2 en campagne 7, la fenetre
`[2023-04-01, 2025-04-30]` reste trop large : seulement 8 515
des 560 255 timestamps decales (~1.5 %) sortent reellement de la
fenetre, parce que les decalages de +/- 180 jours appliques sur
des dates couvrant 2023-04-02 a 2025-03-31 retombent en grande
partie a l'interieur des bornes.

### Hypothese plus stricte envisagee

Une regle qui evaluerait, ligne par ligne, `year(timestamp) ==
year_partition` (ou plus generalement, la coherence date/partition)
attraperait directement le decalage par rapport au fichier
d'origine. Cette regle n'est pas exprimable telle quelle dans une
suite Great Expectations native (les expectations standards
n'acceptent pas de comparaison entre deux colonnes derivees du
meme champ). Elle exigerait :

- une expectation custom `expect_column_pair_values_to_be_equal`
  appliquee a `(year_extracted_from_timestamp, year_partition)` ;
- ou une transformation explicite dans `validate_silver.py` qui
  derive la colonne intermediaire et l'evalue.

Pseudo-code de la regle, en l'etat actuel non integre :

```python
# scripts/validate_silver.py - pseudo-code, NON ACTIF
from pyspark.sql import functions as F

def evaluate_partition_coherence(df: pd.DataFrame, ts_col: str,
                                  year_col: str = "year") -> tuple[bool, str]:
    """Verifie que year(ts_col) == year_col pour chaque ligne.

    Retourne (success, message). Compatible avec le moteur
    `evaluate_expectation` si on enregistre un nouveau type
    d'expectation `expect_partition_coherence`.
    """
    parsed = pd.to_datetime(df[ts_col], errors="coerce")
    parsed_year = parsed.dt.year
    declared_year = pd.to_numeric(df[year_col], errors="coerce")
    mismatches = (parsed_year != declared_year).sum()
    if mismatches > 0:
        return False, f"'{ts_col}' {int(mismatches)} lignes hors annee de partition"
    return True, f"'{ts_col}' coherent avec la partition annuelle"
```

### Pourquoi cette regle n'est pas activee maintenant

Trois raisons, justifiees ligne par ligne :

1. **Stabilite du protocole experimental.** Les 14 runs de
   campagne 7 ont ete executes avec la regle "fenetre large"
   actuelle. Activer la regle stricte maintenant invaliderait
   la comparabilite avec le `results.csv` produit. Le perimetre
   du livrable S8 etant l'analyse de ces 14 runs, on prefere
   conserver la regle qui les a produits.
2. **Hors perimetre MVP.** La regle stricte demande soit une
   expectation custom enregistree dans le moteur, soit une
   modification non triviale de `validate_silver.py`. Cela
   sort des "petits fixes localises" demandes en S8.
3. **Pas d'urgence empirique.** La fenetre actuelle attrape deja
   8 515 violations sur la corruption late_data, ce qui suffit
   a faire echouer la QG silver et bloquer le pipeline en
   `failed`. Le DAG est protege ; l'amelioration porte sur la
   precision quantitative, pas sur la detection binaire.

### Limite documentee

La regle actuelle pour `late_data` :

- **fonctionne** au sens binaire (le DAG est bloque, Gold n'est
  pas pollue) ;
- **est sous-documentee quantitativement** : le compte 8 515
  represente 1.5 % des decalages reels, mais seuls les
  decalages tombant hors fenetre sont visibles. Les 98.5 %
  restant transitent silencieusement.

Conclusion methodologique pour le memoire : sur `late_data`, la
gouvernance protege Gold mais ne quantifie pas finement le volume
de la corruption. C'est une limite attendue d'une fenetre
temporelle large par rapport au pas du decalage. La regle stricte
est documentee comme amelioration post-analyse, a evaluer dans
une future iteration du contrat (S9 ou hors perimetre PI2).

## Recommandations pour la prochaine campagne propre

Si l'on relance une campagne dans la meme configuration (memes
contrats, memes fixes appliques) :

1. `make clean-experiments ARGS="--yes"` avant de lancer.
   Optionnellement `--reports` pour purger aussi
   `reports/{bronze,silver}_report_exp__*` locaux.
2. Verifier que `docker-compose.override.yml` est en place
   avec `mem_limit: 48g` sur `airflow-scheduler`.
3. `python3 scripts/run_experiments.py --trigger-only --sequential
   --poll-interval 30 --max-wait-per-run 3600` (duree attendue
   ~6 h sur le scale actuel, baselines completees jusqu'a Gold).
4. `python3 scripts/collect_results.py --default-rate 0.02`.
5. `python3 scripts/analyze_s8_results.py`.

Les resultats ainsi produits sont comparables a la campagne 7
documentee ci-dessus.

Si l'on souhaite tester la regle stricte sur `late_data` ou la
re-introduction de `expect_compound_columns_to_be_unique` sur
Bronze pour `duplicate`, il faut :

- traiter cela comme une evolution post-analyse ;
- ne pas presenter les resultats de cette nouvelle campagne comme
  equivalents a ceux de la campagne 7, parce que le contrat aura
  change ;
- archiver explicitement les deux versions du contrat dans
  `experiments/analysis/` ou `contracts/` pour tracabilite.
