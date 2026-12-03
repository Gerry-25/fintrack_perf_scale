# Performance Log — FinTrack Perf & Scale

Livrable obligatoire. Convention de ce document :

- **Mesuré** : chiffre obtenu en exécutant réellement le code de ce repo.
- **À mesurer (Snowflake)** : cellule à remplir sur le compte Snowflake de FinTrack avec la requête indiquée. Aucun chiffre Snowflake n'est inventé ici.
- **Estimation** : ordre de grandeur calculé à partir des volumes, signalé comme tel.

Toutes les mesures Snowflake se font avec les requêtes du script `scripts/snowflake/04_performance_features.sql` (§4 coûts par modèle, §5 avant/après), alimentées par la table `AUDIT.dbt_run_results` que le projet remplit à chaque run (macro `log_run_results`).

---

## 1. Génération et chargement

### 1.1 Génération (mesuré)

Machine : conteneur 2 vCPU, 7 Go RAM, Python 3.13, `--seed 42`. Le générateur est mono-thread ; la durée est presque entièrement celle des transactions (appels Faker ligne à ligne).

| Scale | Transactions | Comptes | Durée génération | Taille gzip totale | Fichiers transactions (500k lignes/fichier) |
|-------|-------------:|--------:|-----------------:|-------------------:|-----------------------------------------:|
| XS    | 10 000       | 200     | **4,2 s**        | **3,2 Mo**         | 1 |
| S     | 100 000      | 2 000   | **43 s**         | **31,6 Mo**        | 1 |
| M     | 1 000 000    | 20 000  | **7 min 14 s**   | **316 Mo**         | 2 |
| L     | 10 000 000   | 200 000 | ≈ 72 min *(estimation : débit mesuré ≈ 2 300 tx/s)* | ≈ 3,1 Go | 20 |
| XL    | 50 000 000   | 1 000 000 | ≈ 6 h *(estimation)* | ≈ 15,5 Go | 100 |

Débit mesuré : ~2 300 transactions/s, ~310 octets compressés par transaction.
Chaque génération écrit un `_manifest.json` (durées par étape, tailles par fichier).

**Optimisation du générateur :** le script d'origine écrivait **un seul** `raw_transactions.csv.gz`. Or `COPY INTO` parallélise *par fichier* (un thread par fichier) : un fichier de 3 Go à l'échelle L serait chargé par un seul thread, quelle que soit la taille du warehouse. Le générateur produit désormais `raw_transactions_NNNN.csv.gz` de 500 000 lignes (≈ 155 Mo, dans la plage de 100 à 250 Mo recommandée par Snowflake).

### 1.2 Chargement (à mesurer sur Snowflake)

Requête : dernière section de `03_stage_and_copy.sql` (QUERY_HISTORY_BY_SESSION, `query_type = 'COPY'`) + `COPY_HISTORY` pour les erreurs.

| Scale | Warehouse | Durée PUT | Durée COPY transactions | Lignes chargées | Lignes rejetées (`ON_ERROR=CONTINUE`) |
|-------|-----------|-----------|-------------------------|-----------------|------------------------------|
| M     | WH_INGESTION (M) | *à mesurer* | *à mesurer* | attendu 1 000 000 | attendu 0 |
| L     | WH_INGESTION (M) | *à mesurer* | *à mesurer* | attendu 10 000 000 | attendu 0 |

Contrôle obligatoire après chargement : `loaded_at_null = 0` sur toutes les tables (requête « VALIDATION POST-LOAD » du script 03), voir l'anomalie n°1 ci-dessous.

---

## 2. Défauts de performance et de justesse trouvés dans le pipeline hérité

Ces points expliquent l'essentiel du « ça marche mais ça tousse ». Chacun est corrigé dans le repo.

| # | Défaut | Effet | Correction |
|---|--------|-------|-----------|
| 1 | `COPY INTO` positionnel sans `_loaded_at` dans les CSV : Snowflake remplit les colonnes manquantes avec **NULL**, pas avec le `DEFAULT` | `max(_loaded_at)` NULL → la logique incrémentale ne fonctionne pas | `PARSE_HEADER` + `MATCH_BY_COLUMN_NAME` + `INCLUDE_METADATA (_loaded_at = METADATA$START_SCAN_TIME)` |
| 2 | `CLUSTER BY (tenant, mois)` sur `raw_transactions` | L'Automatic Clustering réordonne les partitions et **détruit l'ordre naturel de chargement**. La lecture incrémentale filtre sur `_loaded_at` et ne bénéficie plus d'aucun pruning (scan complet à chaque run), et le reclustering est facturé en continu | Pas de clustering sur RAW ni sur `stg_transactions` ; clustering orienté BI sur `fct_transactions` uniquement |
| 3 | `_loaded_at` absent des `merge_update_columns` de `stg_transactions` | La ligne mise à jour garde son ancien `_loaded_at` et `fct_transactions` (qui lit stg sur ce watermark) **ne voit jamais** le changement de statut | `_loaded_at` ajouté aux colonnes mises à jour |
| 4 | Filtre `statut in ('validee','en_attente')` appliqué au lot incrémental de `fct_transactions` | Une transaction `en_attente` devenue `rejetee` est écartée du lot et reste `en_attente` à vie dans le fait | En incrémental, tous les statuts passent dans le MERGE ; un post-hook purge ceux qui sortent du grain |
| 5 | Lookback de 7 jours sur `_loaded_at` | RAW est append-only : un changement de statut arrive **avec un nouveau `_loaded_at`**. La fenêtre de 7 jours ne capture rien de plus mais **retraite chaque ligne 168 fois** avec un run horaire | `var('incremental_lookback_days')`, défaut 1 jour (fractions acceptées) |
| 6 | Pas de déduplication dans le lot | Deux versions d'une même transaction dans un lot font échouer le MERGE (`Duplicate row detected during DML action`) | `qualify row_number() … = 1` sur `_loaded_at desc, updated_at desc` |
| 7 | MERGE sans prédicat de cible | Le MERGE de `fct_transactions` lit et réécrit potentiellement toute la table | `incremental_predicates` sur `date_transaction` (fenêtre de 90 jours), donc ~3 mois sur 24 lus |
| 8 | Marts (`mart_solde_journalier`, `mart_tenant_kpis_daily`, anomalies) en `table` | Chaque run ré-agrège l'historique complet (100M lignes et plus), fonctions de fenêtre sur tout l'historique des comptes | `delete+insert` sur une fenêtre de N jours ; le solde de départ est repris de l'historique |
| 9 | `on-run-start: alter session set query_tag` | Ne touche qu'**une** connexion sur N threads, donc la plupart des requêtes partent sans tag et le coût n'est pas attribuable | Tag JSON posé **par modèle** (surcharge `snowflake__set_query_tag`) |
| 10 | Macros projet `set_query_tag()` / `unset_query_tag()` | Écrasent les macros internes de dbt-snowflake ; `unset_query_tag()` sans argument casse l'appel des matérialisations | Supprimées, remplacées par la surcharge dispatchée |
| 11 | FX : `montant * taux` | Le référentiel est en base EUR (1 EUR = 1,08 USD) : il faut diviser. Erreur d'un facteur taux² : +17 % en USD, −28 % en GBP, ×125 en SEK, ×25 600 en JPY | `montant / taux` du jour (forward-fill), test de recalcul à < 0,01 % |
| 12 | `count(distinct case when …)` sur une clé déjà unique | Agrégat DISTINCT coûteux (hash de toutes les valeurs) pour rien | `count_if(...)` |
| 13 | Grilles FX en dur (2023 → 2025) | Silencieusement cassé au 1er janvier 2025 : plus aucun taux, donc repli sur le taux source | Grille dérivée des données, jusqu'à `current_date()` |

---

## 3. Baseline (avant optimisations) — à mesurer sur Snowflake

Procédure : checkout du commit initial (squelette), chargement scale L, `dbt build --full-refresh`, puis injection CDC (script 06) et `dbt build` incrémental. Mesures via `AUDIT.dbt_run_results` (le squelette n'en dispose pas : utiliser `QUERY_HISTORY` filtré sur la fenêtre horaire du run).

Warehouse : WH_TRANSFORM (M) Target : prod Date : ______

| Modèle | Rows | GB scannés | Elapsed (s) | Partitions scannées / total | Crédits |
|--------|------|------------|-------------|-----------------------------|---------|
| stg_transactions (incr.) | | | | | |
| fct_transactions (incr.) | | | | | |
| mart_solde_journalier | | | | | |
| mart_tenant_kpis_daily | | | | | |
| **Full run** | | | | | |

## 4. Après optimisations — à mesurer sur Snowflake

Même procédure sur le code actuel, avec `--vars '{merge_window_anchor: "2024-12-31"}'` (les données synthétiques sont figées en 2023-2024).

| Modèle | Rows | GB scannés | Elapsed (s) | Partitions scannées / total | Crédits | Gain |
|--------|------|------------|-------------|-----------------------------|---------|------|
| stg_transactions (incr.) | | | | | | |
| fct_transactions (incr.) | | | | | | |
| mart_solde_journalier (incr.) | | | | | | |
| mart_tenant_kpis_daily (incr.) | | | | | | |
| **Run horaire (`prod_hourly`)** | | | | | | |
| **Run nocturne (`prod_daily`)** | | | | | | |

### 4.1 Estimation du volume traité par run incrémental (estimation, à valider)

Hypothèses prod : 100M transactions/mois ≈ 140 000/heure, historique RAW de 24 mois (≈ 2,4 Md de lignes de versions).

| Étape | Pipeline hérité | Pipeline actuel | Facteur |
|-------|-----------------|-----------------|---------|
| Lecture RAW par `stg_transactions` | 7 jours de chargements **et** pas de pruning (anomalie 2) → scan complet de RAW | 1 h de nouveautés + 24 h de marge, pruning sur l'ordre de chargement | ≈ ×100 de moins |
| Lignes passées au MERGE `stg_transactions` | ≈ 23,5M (7 j) | ≈ 3,5M (25 h) | ≈ ×7 de moins |
| Partitions de `fct_transactions` lues par le MERGE | 100 % | ≈ 12 % (3 mois / 24) | ≈ ×8 de moins |
| Marts dérivés | ré-agrégation de tout l'historique à chaque run | fenêtre de 3 à 7 jours (`delete+insert`) | ≈ ×100 de moins |

C'est ce qui justifie l'objectif « < 1 h » pour le run complet et « < 15 min » pour stg + fct. La validation chiffrée se fait avec les tableaux 3 et 4.

---

## 5. Validation fonctionnelle (mesuré, hors Snowflake)

Faute d'accès au compte Snowflake depuis l'environnement de développement, le pipeline a été **exécuté de bout en bout sur DuckDB** avec le dataset XS (10 000 transactions). Le SQL Snowflake compilé par dbt a été transpilé à la volée (sqlglot). Seule différence d'implémentation : `merge` remplacé par `delete+insert` (dbt-duckdb ne supporte pas `merge`). Ce banc valide la **logique** ; il ne mesure pas la performance Snowflake.

| Étape | Résultat |
|-------|----------|
| `dbt parse` (adapter Snowflake, dbt 1.9) | OK |
| seed + snapshot + `run --full-refresh` | 25 modèles OK (24 matérialisés + 1 éphémère) |
| `dbt test` (tests de données + 10 tests unitaires) | 140/140 OK |
| Injection des scénarios CDC (script 06, sections A à E), puis run incrémental | voir ci-dessous |

| Scénario CDC | Attendu | Observé |
|--------------|---------|---------|
| A : `en_attente` → `validee` (10) | statut `validee`, 1 seule ligne | 10/10 `validee`, 0 doublon |
| B : `en_attente` → `rejetee` (5) | purgées du fait | 0/5 présentes |
| C : rapprochement (10) | `is_reconciled`, batch `BATCH-CDC-TEST` | 10/10 |
| D : 2 versions dans le même lot (5) | version la plus récente gagne, pas d'erreur de MERGE | 5/5 `validee` |
| E : mise à jour > 1 an (hors fenêtre du MERGE) (3) | écartée sans doublon, test d'alerte levé | 3 lignes restées `en_attente`, `assert_fct_transactions_synchro_stg` **WARN 3** ; après le run de rattrapage hebdo : 3/3 `validee`, test vert |

Contrôles de vraisemblance sur les sorties :

- `dim_categories` : 46 catégories (47 moins 1 inactive), chemins à 3 niveaux (`Loisirs > Restaurant > Fast-food`).
- FX : écart moyen de **0,30 %** entre `montant_eur` recalculé et le montant transmis par la source, soit exactement la marge bancaire simulée par le générateur. Le recalcul au taux officiel fonctionne.
- `mart_tenant_kpis_daily` : 181 transactions rejetées comptées (le squelette affichait toujours 0).
- `fct_virements` : 18 legs sortantes / 18 entrantes, Σ `montant_signe` = 0.
- Prototype microbatch : premier batch identique ligne à ligne à `fct_transactions` (0 ligne d'écart par `EXCEPT`) ; les batches suivants ne peuvent pas tourner sur dbt-duckdb (stratégie non supportée).

---

## 6. Analyse Query Profile — à capturer sur Snowflake

Les 3 requêtes de référence sont dans `04_performance_features.sql` §3c. Pour chacune : exécuter avec `USE_CACHED_RESULT = FALSE`, puis capturer `GET_QUERY_OPERATOR_STATS(<query_id>)` (équivalent tabulaire de l'onglet Profile) et une capture d'écran Snowsight.

### Query 1 : volume mensuel d'un tenant (dashboard marque blanche)

- Filtres : `tenant_id = ?` + 3 derniers mois sur `date_transaction`
- Bytes scanned : ______ Partitions scanned / total : ______ / ______
- Node dominant attendu : TableScan ; Aggregate négligeable
- **Attendu / recommandation :** avec la clé `(mois, tenant_id)`, pruning attendu > 95 % (3 mois × 1 tenant sur 24 × 15 combinaisons). Si la profondeur de clustering dépasse 3 (`SYSTEM$CLUSTERING_INFORMATION`), vérifier que l'Automatic Clustering n'est pas suspendu. Pour les tenants gold très consultés : vue sécurisée par tenant + row access policy, sans duplication de données.

### Query 2 : KPIs 30 jours toutes banques (dashboard exécutif)

- Lit `mart_tenant_kpis_daily` (≈ 15 tenants × 730 jours ≈ 11 000 lignes) et non `fct_transactions`.
- **Attendu / recommandation :** une ou deux partitions, résultat servi par le result cache aux rafraîchissements suivants. Gain structurel déjà obtenu par le mart pré-agrégé. Une materialized view n'apporterait rien ici et coûterait de la maintenance continue.

### Query 3 : non-rapprochées de plus de 3 jours (finance)

- Filtres : `is_reconciled = false`, `statut = 'validee'`, fenêtre de 90 jours
- **Attendu / recommandation :** pruning sur la date (clé de clustering) ; `is_reconciled` est booléen, donc pas de pruning dessus. Si la requête devient fréquente : l'exposer via `mart_reconciliation` (déjà agrégé par lot), qui évite de scanner le fait.

---

## 7. Décisions prises

- **Clustering de `fct_transactions` :** `(DATE_TRUNC('month', date_transaction), tenant_id)`. Le mois est en tête : le MERGE (prédicat sur la date seule) et les dashboards exécutifs filtrent sur la date ; les dashboards marque blanche filtrent tenant + date et profitent des deux clés. Cardinalité faible (24 × 15), donc profondeur < 3 tenable à coût de reclustering modéré.
- **Clustering de RAW et `stg_transactions` :** aucun (anomalie n°2). Économie : tout le reclustering RAW, qui est la plus grosse table.
- **Search Optimization :** à activer sur `fct_transactions.external_transaction_id` (lookups unitaires support/rapprochement sur 100M lignes : un full scan devient quelques partitions). Refusée sur `dim_comptes.iban` (≈ 1M lignes, quelques dizaines de partitions : gain négligeable pour un coût continu). Coût à confirmer avec `SYSTEM$ESTIMATE_SEARCH_OPTIMIZATION_COSTS` avant activation (script 04 §2).
- **Materialized view :** aucune. Les cas candidats sont couverts par des marts incrémentaux (coût maîtrisé, testables, versionnés) ; une MV sur une table soumise à des MERGE horaires serait maintenue en continu.
- **Merge vs microbatch :** **merge** en production (voir §8).
- **Warehouses :** WH_INGESTION LARGE → MEDIUM (COPY parallélisé par fichier) ; statement timeouts sur tous les warehouses ; resource monitor dédié au dev/CI.

## 8. Merge vs microbatch (US 3.2)

Prototype : `models/marts/core/fct_transactions_microbatch.sql` (même projection que `fct_transactions` via la macro `fct_transactions_columns`, `batch_size = day`, `lookback = 3`).

Protocole de benchmark (Snowflake, scale L) :

```bash
# merge : run incrémental après injection CDC (script 06 A-D)
dbt run -s fct_transactions --vars '{merge_window_anchor: "2024-12-31"}'
# microbatch : mêmes 3 derniers jours
dbt run -s fct_transactions_microbatch --event-time-start 2024-12-28 --event-time-end 2024-12-31
# backfill complet (24 mois) : full refresh merge vs microbatch
dbt run -s fct_transactions --full-refresh
dbt run -s fct_transactions_microbatch --full-refresh
```

| Mesure | merge | microbatch |
|--------|-------|-----------|
| Run incrémental horaire (s / crédits) | *à mesurer* | *à mesurer* |
| Backfill 24 mois (s / crédits) | *à mesurer* | *à mesurer* |
| Scénario A–D (statuts mis à jour) | correct (banc DuckDB) | correct si la transaction date de ≤ 3 jours |
| Scénario E (mise à jour à 10 jours) | rattrapé (test + run hebdo) | **perdu** silencieusement |

**Recommandation : merge.** La raison est fonctionnelle avant d'être une question de performance. Microbatch découpe le travail sur la **date métier** (`date_transaction`) alors que les changements de FinTrack arrivent selon la **date de chargement** : une transaction peut changer de statut (rapprochement, revue AML, rejet) des jours ou des semaines après sa date. Avec `lookback = 3`, ces mises à jour sont perdues sans alerte ; avec un lookback de 30 jours, chaque run horaire réécrit 30 partitions-jours, ce qui annule le gain. Le merge sur `transaction_id`, lu sur `_loaded_at` et borné par `incremental_predicates`, traite exactement ce qui a changé.

Microbatch reste pertinent pour deux usages, à réévaluer avec les mesures : (1) les **backfills** massifs (batches indépendants, rejouables un par un avec `dbt retry`, parallélisables avec `concurrent_batches` en dbt ≥ 1.10) ; (2) des tables d'événements **immuables** (logs d'audit, cotations FX).

---

## 9. Coûts Snowflake — à mesurer

Requête : `04_performance_features.sql` §4 (WAREHOUSE_METERING_HISTORY + QUERY_ATTRIBUTION_HISTORY par modèle).

| Semaine | Credits WH_INGESTION | Credits WH_TRANSFORM | Credits WH_REPORTING | Serverless (clustering + SO) | Total |
|---------|----------------------|----------------------|----------------------|------------------------------|-------|
| S-1 (baseline) | | | | | |
| S+1 (après) | | | | | |
