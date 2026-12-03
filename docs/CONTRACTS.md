# Model contracts & versioning

## Modèles publics

| Modèle | Version | Contrat | Consommateurs |
|--------|---------|---------|---------------|
| `fct_transactions` | **v1** (latest, table incrémentale, nom physique `fct_transactions`) | enforcé, 46 colonnes typées | Metabase, Hightouch, Data Science |
| `fct_transactions` | **v2** (pré-release, vue sur v1) | enforcé (noms + types) | opt-in : `ref('fct_transactions', v=2)` |
| `dim_comptes` | v1 | tests seulement | Metabase, CRM sync |
| `mart_tenant_kpis_daily` | v1 | tests seulement | Dashboard exécutif |

## Ce que garantit le contrat de `fct_transactions`

- `contract.enforced: true` : dbt compare **avant** la construction les colonnes et types produits par le SQL avec ceux déclarés dans `_core.yml`. Une colonne renommée, supprimée ou retypée fait échouer le build (en CI, donc avant la prod), pas les dashboards.
- Contraintes `not_null` sur `transaction_id`, `tenant_id`, `compte_id`, `date_transaction`, `montant_eur` : appliquées **par Snowflake** dans le DDL. Une ligne invalide est rejetée à l'écriture, et ces colonnes n'ont plus besoin de tests `not_null` qui scanneraient 100M lignes à chaque run.
- `primary_key (transaction_id)` : informatif dans Snowflake (non contrôlé), il documente la clé pour les outils BI. L'unicité reste couverte par le test `unique`.
- Types : dbt compare le type de base (precision et scale non contrôlées). Le SQL caste explicitement chaque colonne (macro `fct_transactions_columns`) pour que le DDL généré porte la précision voulue (`number(15, 2)`, `varchar(50)`…).
- Incrémental + contrat : dbt impose `on_schema_change` ∈ {`append_new_columns`, `fail`} ; le modèle utilise `append_new_columns`.

## v2 — contenu

| Changement | Type |
|------------|------|
| + `montant_hors_taxes_eur` = `montant_eur / (1 + taux_tva_applique)` pour les débits marchands ; HT = TTC sinon | ajout (non cassant) |
| + `taux_tva_applique` (seed `ref_taux_tva`, taux standard du pays du marchand) | ajout (non cassant) |
| `groupe` renommé `groupe_categorie` | **cassant** |

Un ajout de colonne seul n'exige pas de nouvelle version : il aurait pu aller dans la v1 (non cassant pour un `select col1, col2`). C'est le renommage qui justifie la v2.

Limites assumées du calcul HT : taux standard uniquement (pas de taux réduits par type de bien), taux en vigueur aujourd'hui (pas d'historique), pays absent du référentiel → pas de TVA.

## Stratégie de migration

### Pendant la coexistence (aujourd'hui)

- `latest_version: 1` : tous les `ref('fct_transactions')` existants pointent toujours sur la v1, sans changement.
- La v1 garde son nom physique (`alias: fct_transactions`) : les dashboards et syncs qui lisent la table directement ne voient rien.
- La v2 est une **vue** sur la v1 : ni stockage dupliqué (100M lignes), ni second MERGE horaire.
- Les consommateurs testent la v2 via `ref('fct_transactions', v=2)` ou la vue `fct_transactions_v2`.

### Bascule (J)

1. Annonce dans #data-platform + mise à jour des `exposures` (consommateurs identifiés) ; date de retrait de la v1 fixée à **J + 60 jours** (30 jours minimum ; 60 pour laisser un cycle de clôture mensuelle aux équipes finance).
2. `latest_version: 2` dans `_core.yml` et `deprecation_date` sur la v1 :
   ```yaml
   versions:
     - v: 1
       defined_in: fct_transactions
       deprecation_date: 2027-03-31
       config:
         alias: fct_transactions_v1
     - v: 2
       defined_in: fct_transactions_v2
       config:
         alias: fct_transactions
   ```
3. **Inversion physique** : la logique incrémentale passe dans `fct_transactions_v2.sql` (table, clustering, MERGE, contrat v2) et la v1 devient la vue de compatibilité (`groupe_categorie as groupe`, sans les colonnes HT). Le nom physique `fct_transactions` porte alors la v2 ; `fct_transactions_v1` reste lisible pour les retardataires.
4. dbt émet un avertissement de dépréciation à chaque `ref` vers la v1 : on suit les consommateurs restants dans les logs CI et dans QUERY_HISTORY (lectures de `fct_transactions_v1`).

### Retrait (J + 60)

5. Suppression de la version 1 dans `_core.yml` et de la vue `fct_transactions_v1`.
6. Une PR qui référence encore la v1 échoue en CI (référence vers une version inexistante).

## Règles pour les prochains changements

| Changement sur un modèle public | Version ? |
|---------------------------------|-----------|
| Ajout de colonne | non : mise à jour du contrat dans la même PR |
| Renommage / suppression / changement de type | **oui**, nouvelle version + période de dépréciation |
| Changement de grain ou de sémantique d'une colonne (ex. `montant_eur` calculé autrement) | **oui**, même si le schéma est identique |
| Correction de bug alignant les données sur la définition documentée | non, mais annonce aux consommateurs (ex. correction FX ×/÷ de ce sprint) |
