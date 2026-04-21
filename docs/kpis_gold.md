# KPI métier de la couche Gold

Ce document liste **tous** les KPI et attributs produits par
`spark/jobs/aggregate_gold.py` et écrits sous
`s3a://lakehouse/gold/`. Il est limité à ce qui est réellement calculé
par le code aujourd'hui — aucun KPI n'est listé ici s'il n'a pas son
équivalent dans `aggregate_gold.py`.

Ces KPI sont ceux qui seront mesurés lors des expérimentations prévues en
S7 (comparaison baseline sans quality gate vs pipeline gouverné). Leur
stabilité et leur sens métier doivent donc être figés dès S5.

---

## 1. Convention générale

- **Stockage** : un seul bucket `lakehouse`, préfixe `gold/`, un sous-dossier
  par table.
- **Format** : Parquet.
- **Mode d'écriture** : `overwrite` avec `spark.sql.sources.partitionOverwriteMode = dynamic`
  (rejouable sans effet de bord sur les partitions non reproduites).
- **Volumes mesurés par run** : écrits dans `reports/gold_counts_<run_id>.json`
  puis relus par `register_run_end` pour alimenter `audit_runs.gold_rows`.

---

## 2. `fact_transactions` — agrégats commerciaux

- **Chemin** : `s3a://lakehouse/gold/fact_transactions/`
- **Partitionnement** : `year/month`
- **Grain** : une ligne par triplet `(date, category, region)`
  - `date` = `to_date(order_purchase_timestamp)` (Silver source A)
  - `category` = `category_name_english` issue de la dimension produit,
    avec fallback `"unknown"` si le `product_id` n'a pas de correspondance
  - `region` = `customer_state` (code BR 2 lettres), fallback `"UNK"`

| Colonne | Type | Définition métier | Expression PySpark |
|---|---|---|---|
| `nb_orders` | `bigint` | Nombre de commandes distinctes sur le triplet | `countDistinct("order_id")` |
| `nb_items` | `bigint` | Nombre de lignes de commande (items) sur le triplet | `count(lit(1))` |
| `revenue` | `double` | Chiffre d'affaires produits (hors frais de port) | `coalesce(sum("price"), lit(0.0))` |
| `freight_total` | `double` | Total des frais de port | `coalesce(sum("freight_value"), lit(0.0))` |
| `payment_total` | `double` | Total payé (produits + frais + taxes côté paiement) | `coalesce(sum("payment_value"), lit(0.0))` |
| `year`, `month` | `int` | Colonnes de partition, dérivées de `date` | `year(date)`, `month(date)` |

**Note** : la distinction entre `revenue`, `freight_total` et `payment_total`
est volontaire et reflète la structure du dataset Olist :
- `revenue` = somme `price` (prix catalogue)
- `payment_total` = somme `payment_value` (ce que le client a effectivement
  payé, peut inclure frais, réductions, vouchers)
- `freight_total` = somme `freight_value` (coût de livraison facturé)

---

## 3. `fact_evenements` — agrégats web/comportement

- **Chemin** : `s3a://lakehouse/gold/fact_evenements/`
- **Partitionnement** : `year/month`
- **Grain** : une ligne par `date` (`to_date(timestamp)` de Silver source B)

| Colonne | Type | Définition métier | Expression PySpark |
|---|---|---|---|
| `nb_events` | `bigint` | Nombre total d'événements enregistrés ce jour | `count(lit(1))` |
| `nb_users` | `bigint` | Utilisateurs distincts actifs ce jour | `countDistinct("user_id")` |
| `nb_page_views` | `bigint` | Événements de type `page_view` | `sum(when(event_type == "page_view", 1))` |
| `nb_add_to_cart` | `bigint` | Événements de type `add_to_cart` | `sum(when(event_type == "add_to_cart", 1))` |
| `nb_purchases` | `bigint` | Événements de type `purchase` | `sum(when(event_type == "purchase", 1))` |
| `nb_sessions` | `bigint` | Sessions distinctes ce jour | `countDistinct("session_id")` |
| `nb_sessions_with_cart` | `bigint` | Sessions distinctes ayant au moins un `add_to_cart` | agrégat par session puis somme |
| `nb_sessions_with_purchase` | `bigint` | Sessions distinctes ayant au moins un `purchase` | agrégat par session puis somme |
| `cart_abandon_rate` | `double` | **Taux d'abandon panier** : `1 - (nb_sessions_with_purchase / nb_sessions_with_cart)`. `null` si dénominateur = 0 (aucun panier ce jour-là → le ratio n'a pas de sens). | expression conditionnelle |
| `year`, `month` | `int` | Colonnes de partition | `year(date)`, `month(date)` |

**Note sur `cart_abandon_rate`** : c'est le seul KPI composite produit en
Gold. Sa valeur est bornée dans `[0, 1]` quand elle est définie. Un `null`
ne signifie pas une erreur, mais l'absence de sessions avec panier —
comportement à garder en tête lors des expérimentations.

---

## 4. `dim_produit` — dimension produit (SCD2 → état courant)

- **Chemin** : `s3a://lakehouse/gold/dim_produit/`
- **Partitionnement** : aucun (petite table).
- **Grain** : une ligne par `product_id`.
- **Règle** : on part de la source C (SCD2, plusieurs lignes par produit
  avec `valid_from`/`valid_to`) et on garde la ligne la plus récente via
  `Window.partitionBy("product_id").orderBy(valid_to DESC NULLS FIRST,
  valid_from DESC).row_number() == 1`. L'ordre `NULLS FIRST` sur `valid_to`
  garantit que l'enregistrement actif (`valid_to IS NULL`) est prioritaire
  quand il existe.

| Colonne | Type | Définition |
|---|---|---|
| `product_id` | `string` | Clé métier du produit |
| `product_category_name` | `string` | Catégorie en portugais (libellé d'origine Olist) |
| `category_name_english` | `string` | Catégorie en anglais (utilisée dans `fact_transactions.category`) |
| `unit_price` | `double` | Prix catalogue unitaire |
| `product_weight_g` | `double` | Poids en grammes |
| `product_length_cm`, `product_height_cm`, `product_width_cm` | `double` | Dimensions physiques |
| `valid_from`, `valid_to` | `timestamp` | Horodatages SCD2 (pour traçabilité, même si cette dimension « active only ») |

---

## 5. `dim_client` — dimension client enrichie

- **Chemin** : `s3a://lakehouse/gold/dim_client/`
- **Partitionnement** : aucun.
- **Grain** : une ligne par `customer_id`.
- **Construction** : `groupBy(customer_id)` sur Silver source A, avec
  agrégats simples (pas de jointure).

| Colonne | Type | Définition métier |
|---|---|---|
| `customer_id` | `string` | Clé métier du client |
| `customer_city` | `string` | Ville (libellé libre, minuscules) — `max(...)` pour avoir une valeur stable |
| `customer_state` | `string` | État BR 2 lettres — `max(...)` idem |
| `nb_orders` | `bigint` | Nombre de commandes distinctes du client |
| `first_order_ts` | `timestamp` | Horodatage de la première commande |
| `last_order_ts` | `timestamp` | Horodatage de la dernière commande |
| `total_spent` | `double` | Somme de `payment_value` sur toutes les lignes du client |

---

## 6. Jointures employées dans `aggregate_gold.py`

Le plan S5 demande explicitement d'éviter les jointures trop coûteuses. On
recense ici toutes les jointures effectivement présentes, pour montrer
qu'elles restent minimales et justifiées.

| Où | Jointure | Taille estimée | Justification |
|---|---|---|---|
| `build_fact_transactions` | `df_a LEFT JOIN dim_produit ON product_id`, en sélectionnant seulement deux colonnes de `dim_produit` (`product_id`, `category_name_english`) | ~31 M lignes côté gauche, ~33 K lignes côté droit (taille `dim_produit` observée sur le run e2e de référence) | Nécessaire pour récupérer la catégorie enrichie utilisée comme dimension d'agrégation. `dim_produit` est `cache()` en amont. Avec une dimension de quelques Mo, Spark applique naturellement un **broadcast join** (seuil par défaut 10 Mo), ce qui évite un shuffle. |
| `build_fact_evenements` | `event_agg OUTER JOIN session_agg ON date` | Quelques centaines de lignes de chaque côté (une par jour) | Jointure interne sur agrégats journaliers déjà réduits. Coût négligeable. |

**Aucune autre jointure n'est effectuée.** En particulier :

- `build_dim_produit` : pas de jointure, seulement une fenêtre `row_number`.
- `build_dim_client` : pas de jointure, un seul `groupBy`.
- `fact_transactions` ne joint **pas** `source_a` avec `source_b` ni
  `source_c` directement (on joint uniquement la dimension produit
  pré-calculée).
- `fact_evenements` ne joint **pas** `source_b` avec `source_a`.

**Choix de conception** : les jointures inter-sources « massives »
(transactions × événements, transactions × catalogue complet) sont
volontairement écartées. Le MVP vise des agrégats simples et corrects,
pas des croisements riches, pour tenir le critère « éviter les jointures
trop coûteuses » du plan S5.

---

## 7. Traçabilité et alimentation de `audit_runs`

- À chaque écriture Gold, `aggregate_gold.py` produit un fichier
  `reports/gold_counts_<run_id>.json` contenant le nombre de lignes par
  table.
- `register_run_end` dans `airflow/dags/lakehouse_pipeline.py` somme ces
  lignes pour alimenter `audit_runs.gold_rows` et inclut le détail par
  table dans la colonne JSONB `audit_runs.details`.
- La ligne `audit_runs` est garantie présente à la fin du run (succès
  comme échec) via une logique **UPSERT** dans `register_run_end` (voir
  commentaires dans le code).

---

## 8. Synthèse des KPI mesurables en expérimentation (S7)

Les KPI ci-dessous sont les métriques à comparer en **baseline** (pipeline
sans quality gate) vs **version gouvernée** (pipeline avec QG actifs)
lors du protocole expérimental S7. Cette liste fige ce qui sera réellement
mesurable ; elle est à ne plus modifier à partir de la fin de S5.

**KPI commerciaux** (source : `fact_transactions`) :

- Chiffre d'affaires quotidien : somme de `revenue` par `date`
- Nombre de commandes quotidien : somme de `nb_orders` par `date`
- Répartition du CA par catégorie : somme de `revenue` par `category`
- Répartition du CA par région : somme de `revenue` par `region`

**KPI comportementaux** (source : `fact_evenements`) :

- Sessions par jour : `nb_sessions`
- Taux d'abandon panier quotidien : `cart_abandon_rate`
- Conversions quotidiennes : `nb_purchases` / `nb_sessions`

**KPI clients** (source : `dim_client`) :

- Nombre de clients uniques : `count(customer_id)`
- Panier moyen : moyenne de `total_spent`

**KPI produits** (source : `dim_produit` + `fact_transactions`) :

- Nombre de produits actifs distincts : `count(product_id)` dans
  `dim_produit`
- Top catégories par volume : classement de `sum(nb_items)` par `category`
