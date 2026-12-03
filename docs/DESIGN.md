# Design decisions — FinTrack Perf & Scale

## 1. Modélisation

### Kimball plutôt que Data Vault

- Les consommateurs sont des dashboards BI marque blanche et des marts finance : schéma en étoile, jointures simples, lisibilité pour les analystes.
- Les sources sont peu nombreuses et stables (un core banking par tenant, au format commun) : la flexibilité d'intégration multi-sources de Data Vault n'apporte pas assez pour compenser son coût (hubs/links/satellites, ×3 de tables, requêtes plus complexes).
- La traçabilité réglementaire que Data Vault apporterait est couverte par RAW append-only (toutes les versions CDC conservées) + `snapshot_comptes` (SCD2) + `AUDIT.*`.

### Couches

```
RAW (append-only, CDC)  →  STAGING (typage, dédup)  →  INTERMEDIATE  →  MARTS core / finance / analytics
                                                       (éphémère)
```

### Grain des tables de faits

| Table | Grain | Clé |
|-------|-------|-----|
| `fct_transactions` | une transaction `validee` ou `en_attente`, hors reversals | `transaction_id` |
| `fct_virements` | une **leg** de virement exécuté (2 lignes par virement : sortant / entrant) | `(virement_id, virement_leg)` |
| `mart_solde_journalier` | un compte × un jour **avec mouvement** | `(compte_id, jour)` |
| `mart_tenant_kpis_daily` | un tenant × un jour | `(tenant_id, jour)` |
| `mart_transactions_anomalies` | une transaction validée | `transaction_id` |

### Hiérarchie des catégories (`dim_categories`)

CTE récursive Snowflake (`WITH RECURSIVE`), l'ancre partant des racines. Points de robustesse :

- une catégorie dont le parent est inactif ou absent devient **racine orpheline** (`is_orpheline`) au lieu de disparaître ; un test `equal_rowcount` avec `stg_categories` le garantit ;
- garde-fou anti-cycle à 10 niveaux ;
- colonnes `chemin_complet` (« Loisirs > Restaurant > Fast-food »), `chemin_ids`, `niveau`, `id_racine`, `nom_racine`, `is_feuille`.

Le générateur produit désormais une vraie hiérarchie à 3 niveaux (8 racines, 30 catégories, 8 sous-catégories, 1 inactive).

### Double écriture (`fct_virements`)

`UNION ALL` de deux projections du même virement. La leg sortante porte les frais. Invariant testé : exactement 2 legs par virement et Σ `montant_signe` = 0 (`assert_virements_double_ecriture_equilibree`). Montants convertis en EUR au taux du jour.

### Bridge comptes ↔ titulaires (`bridge_comptes_titulaires`)

- **Sources** : `raw_titulaires` (personnes physiques) et `raw_compte_titulaires` (liens historisés `[date_debut, date_fin[`, rôle, quote-part), ajoutées au générateur et aux DDL.
- **Segmentation** : la vie de chaque compte est découpée aux dates où sa composition change ; sur chaque segment, `allocation_factor = quote_part / Σ quote_part`. Sans ce découpage, la somme des facteurs ne vaut pas 1 quand un co-titulaire est remplacé en cours de période.
- **Mandataires** (procuration) : quote-part 0, donc présents dans la bridge (« qui a accès ? ») sans capter de dépenses.
- **Repli** : un segment sans quote-part positive est réparti à parts égales entre titulaires économiques.
- **Tests** : Σ facteurs = 1 par segment ; ventilation conservative (`mart_depenses_titulaires_mensuel` redonne exactement le total des débits).
- `access: protected` (et non `private`) : la bridge doit pouvoir être référencée par les marts analytics hors du groupe `core`.

## 2. Matérialisations

| Modèle | Matérialisation | Raison |
|--------|-----------------|--------|
| `stg_transactions` | incremental **merge** | 50-100M lignes ; versions CDC à fusionner sur `transaction_id` ; dédup dans le lot |
| `stg_virements` | incremental merge | même logique CDC |
| autres `stg_*` | view | petits référentiels, zéro stockage |
| `int_transactions_normalisees` | **ephemeral** (TODO tranché) | le filtre incrémental est poussé jusqu'au scan de stg ; le matérialiser créerait une 3e copie de 100M × 90 colonnes |
| `int_fx_rates_daily` | table | petite (≈ 10 devises × 1 400 jours), jointe par tous les faits |
| `fct_transactions` (v1) | incremental merge + `incremental_predicates` | MERGE limité aux partitions des 90 derniers jours |
| `fct_transactions_v2` | **view** sur v1 | coexistence de versions sans doubler stockage ni MERGE |
| `fct_transactions_microbatch` | incremental microbatch | prototype de benchmark, exclu de la prod |
| `fct_virements` | incremental merge | idem stg + purge des virements annulés après exécution |
| `mart_solde_journalier` | incremental **delete+insert** par jour | fenêtre de 7 jours ; solde de départ repris de la dernière ligne avant fenêtre |
| `mart_tenant_kpis_daily` | incremental delete+insert par jour | fenêtre de 7 jours au lieu de ré-agréger 100M lignes |
| `mart_transactions_anomalies` | incremental delete+insert par jour | 3 jours recalculés, 90 jours d'historique relus |
| `mart_cohortes_retention`, `mart_reconciliation`, `mart_depenses_titulaires_mensuel` | table (nocturne) | agrégats globaux, recalcul quotidien suffisant |
| dimensions | table | volumétrie faible |

### Pattern incrémental retenu pour les faits

1. **Lecture** sur le watermark `_loaded_at` (`incremental_watermark_filter`), avec une marge de sécurité `var('incremental_lookback_days')` (défaut 1 jour, fractions acceptées).
2. **Déduplication** dans le lot : dernière version par clé.
3. **MERGE** sur la clé ; `merge_update_columns` = colonnes mutables **y compris `_loaded_at`**.
4. **Prédicat de cible** (`incremental_predicates`) : seules les partitions récentes sont lues et réécrites. Les mises à jour plus anciennes que la fenêtre sont écartées (sinon elles seraient insérées en doublon), signalées par `assert_fct_transactions_synchro_stg` (warn) et rattrapées par le run hebdomadaire élargi.
5. **Purge** par post-hook des lignes sorties du grain (statut devenu `rejetee`, virement annulé).

### Pourquoi `delete+insert` sur `jour` pour les marts dérivés

`unique_key = 'jour'` : dbt supprime tous les jours présents dans le lot puis réinsère. La fenêtre est donc remplacée en bloc, y compris les lignes d'un compte dont tous les mouvements du jour ont été annulés (un MERGE sur `(compte_id, jour)` les laisserait en place).

## 3. Clustering keys

| Table | Clustering key | Justification |
|-------|----------------|---------------|
| `raw_*` | **aucune** | append-only : l'ordre naturel de chargement donne le pruning sur `_loaded_at` gratuitement ; un clustering (tenant, mois) le détruirait et serait facturé en continu |
| `stg_transactions` | **aucune** | lue uniquement par `fct_transactions` sur `_loaded_at` ; même raisonnement |
| `fct_transactions` | `(DATE_TRUNC('month', date_transaction), tenant_id)` | MERGE (prédicat date) + dashboards exécutifs (date) + marque blanche (tenant + date) ; faible cardinalité donc profondeur < 3 |
| `fct_virements` | `(mois, tenant_id)` | idem |
| `mart_solde_journalier` | `(jour, tenant_id)` | le delete+insert supprime par `jour` |
| `mart_tenant_kpis_daily` | `(jour, tenant_id)` | idem + filtres BI sur la période |
| `dim_comptes_scd2`, `bridge_comptes_titulaires` | `compte_id` | jointures point-in-time par compte |

## 4. SCD Type 2

- `snapshot_comptes` : stratégie `check` (le `updated_at` de raw_comptes n'est pas fiable) sur statut, kyc_level, aml_flag, email, type_compte, customer_segment, is_pep ; `hard_deletes='invalidate'` (dbt 1.9) ; `schema` au lieu de `target_schema`, ce qui isole le snapshot en dev et en CI.
- `dim_comptes_scd2` : `compte_version_key` (surrogate), `date_debut_validite`, `date_fin_validite` (**9999-12-31** pour la version courante, ce qui permet un BETWEEN sans COALESCE), `is_current`, `version_number`, valeurs précédentes (`statut_precedent`, …), `is_deleted`.
- « Exactement une version courante par compte » : `unique` (where `is_current`) + `assert_scd2_une_version_courante_par_compte` (couvre aussi le cas « zéro ») + `mutually_exclusive_ranges` (ni chevauchement ni trou).

## 5. FX historisé

- Convention : base EUR, `taux` = unités de devise pour 1 EUR, donc `montant_eur = montant / taux`.
- `int_fx_rates_daily` : grille de dates dynamique jusqu'à `current_date()`, forward-fill week-ends et fériés, colonne `jours_depuis_cotation`.
- `fct_transactions` : `taux_fx_eur`, `fx_source` (eur / referentiel / taux_source / absent), `montant_eur` recalculé, `montant_eur_source` conservé pour l'audit.
- Tests : recalcul indépendant de 100 transactions à < 0,01 % (`assert_fx_montant_eur_echantillon`, tolérance plancher d'un demi-centime pour l'arrondi) ; couverture du référentiel ; trous de cotation > 5 jours.

## 6. Contracts et versioning

Voir `docs/CONTRACTS.md`. En résumé : `fct_transactions` a un contrat enforcé (46 colonnes typées, contraintes `not_null` appliquées par Snowflake à l'écriture, donc sans scan de test) ; la v2 est une vue pré-release.

## 7. Environnements, CI, orchestration

| Sujet | Décision |
|-------|----------|
| Schémas | prod : nom custom ; dev : `<DEV_USER>_<custom>` ; CI : `CI_<PR>_<custom>` (préfixe commun donc nettoyage en une passe, macro `drop_ci_schemas`) |
| Slim CI | manifest prod publié à chaque merge sur `main` (`dbt_prod_manifest.yml`), `dbt build --selector ci_slim --defer --state` ; `run --empty` préalable pour les tests unitaires incrémentaux |
| Sélecteurs | `prod_hourly` (chemin critique), `prod_daily`, `ci_slim` (`selectors.yml`) |
| Orchestration | Airflow 3, run horaire + branches nocturne / hebdo (voir `orchestration/README.md`) |
| dbt | 1.9 minimum (microbatch, snapshots `schema` / `hard_deletes`). Montée en 1.10+ recommandée (`concurrent_batches`, freshness en `config`) |

## 8. Observabilité et coûts

- **Query tags** JSON par modèle : `{"team","project","target","model","materialized","layer","invocation_id"}`. Le coût par modèle se lit via `QUERY_ATTRIBUTION_HISTORY`.
- **Audit** : `AUDIT.dbt_run_log` (pre/post des incrémentaux, watermark, volume) et `AUDIT.dbt_run_results` (durée, lignes, `query_id` de chaque nœud, joignable à QUERY_HISTORY).
- **Elementary** : `volume_anomalies` et `schema_changes` sur `fct_transactions` ; rapport HTML nocturne (`edr send-report`) ; désactivé en CI.
- **Tests d'alerte** (`severity: warn`) : synchro stg ↔ fct, couverture FX, trous de cotation, row_count_delta.

## 9. Convention de nommage

- `stg_<entity>` : staging
- `int_<action>_<entity>` : intermediate
- `dim_<entity>` / `fct_<entity>` / `bridge_<entity1>_<entity2>`
- `mart_<domain>_<subject>` : mart consommable
- tests singuliers : `assert_<invariant>`
