# Schémas des sources Bronze

Document de référence des trois sources hétérogènes ingérées en couche
Bronze par `spark/jobs/ingest_bronze.py`. Les schémas sont issus de
l'inspection directe des fichiers générés par `scripts/generate_data.py`
(seed = 42, scale = 1).

## Vue d'ensemble

| Source | Format | Cadence | Pattern fichier | Partition Bronze | Champ partition |
|---|---|---|---|---|---|
| A — Transactions | CSV (header) | journalier | `transactions_YYYY-MM-DD.csv` | `year=Y/month=M/day=D` | `order_purchase_timestamp` |
| B — Événements | JSON Lines | journalier | `events_YYYY-MM-DD.jsonl` | `year=Y/month=M/day=D` | `timestamp` (cast) |
| C — Catalogue produits | Parquet (snappy) | mensuel | `products_YYYY-MM.parquet` | `year=Y/month=M` | `valid_from` |

## Source A — Transactions (CSV)

10 colonnes. Une ligne = une ligne d'order item enrichie de la commande,
du paiement et du client. Issue de la jointure des tables Olist
`orders × order_items × order_payments × customers`.

| Colonne | Type | Nullable | Description / exemple |
|---|---|---|---|
| `order_id` | string (uuid hex) | non | identifiant de commande |
| `customer_id` | string (uuid hex) | non | identifiant client |
| `customer_city` | string | non | ville client (texte libre, minuscules) |
| `customer_state` | string | non | code état brésilien sur 2 lettres |
| `order_purchase_timestamp` | timestamp ISO | non | `2024-01-01 12:40:27` — utilisé pour le partitionnement Bronze par jour |
| `product_id` | string (uuid hex) | non | identifiant produit |
| `price` | double | non | prix unitaire |
| `freight_value` | double | non | frais de port |
| `payment_type` | string | oui | `credit_card`, `boleto`, `voucher`, `debit_card` |
| `payment_value` | double | oui | montant total payé |

## Source B — Événements utilisateurs (JSON Lines)

Un événement par ligne. Cinq types possibles : `login`, `page_view`,
`add_to_cart`, `purchase`, `logout`. Sessions cohérentes avec les
commandes de Source A + sessions orphelines de navigation.

| Champ | Type | Nullable | Description / exemple |
|---|---|---|---|
| `event_id` | string (uuid hex) | non | identifiant d'événement |
| `timestamp` | string ISO 8601 | non | `2024-01-01T11:14:27` — castée en timestamp pour le partitionnement |
| `event_type` | string (enum) | non | `login` / `page_view` / `add_to_cart` / `purchase` / `logout` |
| `user_id` | string | non | identifiant utilisateur (uuid hex pour les sessions liées à une commande, uuid4 pour les sessions orphelines) |
| `product_id` | string | oui | présent uniquement sur `page_view` et `add_to_cart` |
| `session_id` | string (uuid hex) | non | regroupe les événements d'une même session |
| `metadata` | object | non | sous-objet imbriqué (cf. ci-dessous) |
| `metadata.device` | string | non | `mobile` / `desktop` / `tablet` |
| `metadata.browser` | string | non | `chrome` / `firefox` / `safari` / `edge` |
| `metadata.page` | string | non | route de la page (ex. `/home`, `/checkout`, `/product/<id>`) |

## Source C — Catalogue produits (Parquet, SCD2)

Un snapshot mensuel du catalogue produit (≈ 33 000 lignes par snapshot).
Format SCD2 : chaque enregistrement porte un intervalle de validité.

| Colonne | Type Parquet | Nullable | Description / exemple |
|---|---|---|---|
| `product_id` | large_string | non | identifiant produit (clé de jointure avec source A) |
| `product_category_name` | large_string | oui | catégorie en portugais (`perfumaria`, `eletronicos`, …) |
| `product_name_lenght` | double | oui | longueur du nom (sic, faute d'orthographe d'origine Olist) |
| `product_description_lenght` | double | oui | longueur de la description |
| `product_photos_qty` | double | oui | nombre de photos |
| `product_weight_g` | double | oui | poids en grammes |
| `product_length_cm` | double | oui | longueur en cm |
| `product_height_cm` | double | oui | hauteur en cm |
| `product_width_cm` | double | oui | largeur en cm |
| `category_name_english` | large_string | oui | catégorie en anglais (`perfumery`, `electronics`, …) |
| `unit_price` | double | oui | prix médian observé sur les transactions de Source A |
| `valid_from` | timestamp[ms] | non | début de validité du snapshot — utilisé pour le partitionnement Bronze par mois |
| `valid_to` | timestamp[ms] | oui | fin de validité du snapshot ; `null` pour le mois courant (enregistrement actif SCD2) |

## Notes d'ingestion Bronze

- **Format préservé** : CSV pour A, JSON pour B, Parquet pour C. Aucune
  conversion en Bronze ; ce sera le rôle de Silver.
- **Schéma** : pour A, Spark utilise `inferSchema=true`. Pour B, le schéma
  JSON est inféré ligne par ligne. Pour C, le schéma Parquet est natif.
- **Aucune colonne renommée ou supprimée** entre la source et Bronze. Les
  colonnes `year`, `month` (et `day` pour A et B) de partitionnement sont
  ajoutées uniquement comme colonnes de partition Hive (visibles dans le
  path, pas dupliquées dans les fichiers grâce à `partitionBy`).
- **Volumes observés** (scale = 1, seed = 42) :
  - Source A : 360 MiB sur 620 partitions journalières
  - Source B : 7.3 GiB sur 1707 fichiers (Spark splitte les jours volumineux)
  - Source C : 36 MiB sur 24 partitions mensuelles
