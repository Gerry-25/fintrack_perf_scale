# FinTrack Perf & Scale — Rapport final de mission

**Périmètre livré :** les 6 sprints (tous les TODO résolus), PERF_LOG, DESIGN, CONTRACTS, CI GitHub Actions, DAG Airflow 3.
**Statut des chiffres :** la logique du pipeline a été **exécutée et vérifiée** de bout en bout (banc DuckDB, dataset XS, scénarios CDC). Les temps et crédits **Snowflake restent à mesurer** sur le compte FinTrack : l'instrumentation est en place (`AUDIT.dbt_run_results`, query tags par modèle, script 04) et les tableaux avant/après de `PERF_LOG.md` sont prêts à remplir. Ce rapport ne présente aucun chiffre Snowflake inventé.

---

## 1. Gains de performance obtenus

### Ce qui est mesuré

- **Génération** : 2 300 transactions/s, M (1M) en 7 min 14 s pour 316 Mo. Les fichiers sont désormais découpés en blocs de 500k lignes (≈ 155 Mo) : l'ancien fichier unique aurait plafonné `COPY INTO` à un seul thread quelle que soit la taille du warehouse.
- **Justesse** : 25 modèles et 140 tests (dont 10 tests unitaires) passent. Les 5 scénarios CDC (validation, rejet, rapprochement, doublon intra-lot, mise à jour tardive) donnent le résultat attendu, sans aucun doublon dans le fait.

### Ce qui change structurellement (cause racine des 4 h et des 8 000 $/mois)

Trois défauts du pipeline hérité faisaient payer à chaque run le coût d'un full scan :

1. **`_loaded_at` jamais renseigné** par le `COPY INTO` positionnel (NULL au lieu du DEFAULT). Sans watermark valide, l'incrémental ne peut pas fonctionner.
2. **Clustering (tenant, mois) sur RAW.** L'Automatic Clustering détruit l'ordre naturel de chargement, seul critère de pruning de la lecture incrémentale. Résultat : scan complet de la plus grosse table à chaque run, plus le reclustering facturé en continu.
3. **Fenêtre de 7 jours** retraitée à chaque run, alors que RAW est append-only (un changement de statut arrive avec un nouveau `_loaded_at`).

S'y ajoutent des marts reconstruits intégralement et un MERGE qui pouvait lire toute la table de faits.

| Levier | Effet attendu (estimation, à confirmer par mesure) |
|--------|-----------------------------------------------|
| Plus de clustering RAW / stg, watermark corrigé | lecture RAW : d'un scan complet à ~1 h de données + marge, ≈ ×100 |
| Lookback 7 j → 1 j | lignes passées au MERGE de stg ≈ ×7 de moins |
| `incremental_predicates` (90 j) sur le MERGE de `fct_transactions` | partitions lues/réécrites ≈ 12 % de la table |
| Marts en `delete+insert` sur 3 à 7 jours | ≈ ×100 de données agrégées en moins par run |
| Run horaire limité au chemin critique (`prod_hourly`), marts lourds la nuit | l'essentiel du compute sort du cycle horaire |
| WH_INGESTION L → M, statement timeouts, monitor dev | plafonnement des dérives |

**Objectifs CTO :** le run complet repose désormais sur des volumes proportionnels au *delta* et non plus à l'*historique*. C'est la condition nécessaire pour descendre sous 1 h (objectif 1) et diviser le compute par 2 (objectif 2). Le passage horaire améliore en plus la fraîcheur (SLA gold de 2 h, intenable avec le run quotidien d'origine). La confirmation chiffrée se fait avec les tableaux §3–4 et §9 de `PERF_LOG.md`.

### Corrections fonctionnelles qui changent les chiffres métier

- **FX** : le squelette *multipliait* par un taux en base EUR. L'erreur est d'un facteur taux² : +17 % en USD, ×125 en SEK, ×25 600 en JPY. `montant_eur` est maintenant recalculé au taux historique du jour (forward-fill) et testé à < 0,01 %.
- **Statuts** : une transaction rejetée restait `en_attente` à vie dans le fait. Les KPIs de rejet valaient toujours 0.
- **Soldes** : virements et soldes initiaux étaient sommés en devise d'origine.

### Industrialisation (objectif 3)

Contrat enforcé + versioning v1/v2 sur `fct_transactions`, 10 tests unitaires, tests d'invariants (double écriture, Σ allocations = 1, une version SCD2 courante), Slim CI isolée par PR avec nettoyage automatique, coût par modèle via query tags JSON, Elementary.

---

## 2. Pourquoi merge plutôt que microbatch

Le prototype `fct_transactions_microbatch` produit exactement la même sortie (projection partagée, vérifiée ligne à ligne sur un batch). La recommandation est **merge**, pour une raison fonctionnelle avant d'être une question de performance :

- microbatch découpe le travail sur la **date métier** (`date_transaction`) ;
- chez FinTrack, les changements arrivent selon la **date de chargement** : rapprochement, revue AML et rejets surviennent des jours ou des semaines après la transaction ;
- avec `lookback = 3`, une mise à jour à J+10 est **perdue sans alerte**. Avec un lookback de 30 jours, chaque run horaire réécrit 30 jours de partitions, ce qui annule le gain.

Le merge sur `transaction_id`, lu sur `_loaded_at` et borné par `incremental_predicates`, traite exactement ce qui a changé. Les rares mises à jour plus anciennes que la fenêtre sont détectées (test d'alerte) et rattrapées chaque semaine.

Microbatch garde deux usages à valider par la mesure : les **backfills** massifs (batches indépendants et rejouables, parallélisables en dbt ≥ 1.10) et les tables d'événements **immuables**.

---

## 3. Les 3 principaux risques opérationnels

**1. Justesse de l'incrémental face au CDC réel.**
Deux cas échappent au MERGE nominal :
- les mises à jour plus anciennes que la fenêtre de 90 jours (écartées pour éviter les doublons, rattrapées au plus 7 jours plus tard) ;
- les versions **hors ordre** (une version ancienne chargée après une plus récente l'écrase, car la dédup se fait sur `_loaded_at`).

*Mitigation :* test `assert_fct_transactions_synchro_stg` (warn → Slack), run hebdomadaire élargi. À terme, exiger du core banking un numéro de séquence par transaction et dédupliquer dessus plutôt que sur l'heure de chargement.

**2. Perte silencieuse à l'ingestion.**
`ON_ERROR = CONTINUE` est exigé pour la tolérance, mais un changement de format chez **un seul des 15 tenants** (colonne renommée, format de date) peut rejeter tout son flux sans faire échouer le pipeline. Le chargement par nom de colonne résiste à l'ordre des colonnes, pas aux renommages.

*Mitigation :* contrôle de `error_count` dans `COPY_HISTORY` à chaque run (requête en fin de `copy_into_raw.sql`, à transformer en seuil bloquant par tenant), freshness par source, Elementary `volume_anomalies` (une chute de volume d'un tenant est le symptôme typique). À terme, un contrat d'interface par tenant (schéma versionné) à l'entrée.

**3. Isolation des tenants et données personnelles.**
Une plateforme marque blanche ne peut pas laisser une banque voir les données d'une autre. Aujourd'hui l'isolation repose sur les filtres des dashboards. Les PII (nom, email, IBAN, téléphone) sont en clair jusqu'aux marts.

*Mitigation :* row access policy sur `tenant_id` pour le rôle de reporting, masking policies sur les PII, vues sécurisées par tenant, audit via `ACCESS_HISTORY`. C'est le chantier prioritaire suivant (projet Sécurité).

*Risque secondaire à surveiller :* les dérives de coût serverless (reclustering de `fct_transactions`, Search Optimization) et le temps d'un `--full-refresh` de 100M+ lignes après un changement de contrat. Pour ce dernier, prévoir une construction dans un clone puis un `SWAP`, plutôt qu'en place pendant les heures de SLA.

---

## 4. Absorber 10× le volume (1 milliard de transactions / mois)

| Axe | Évolution |
|-----|-----------|
| **Ingestion** | Snowpipe auto-ingest (ou Snowpipe Streaming via Kafka) à la place du COPY horaire : latence de quelques minutes, coût serverless proportionnel au volume, plus de warehouse d'ingestion. |
| **Table de faits chaude / froide** | `fct_transactions_hot` (90 jours, seule cible du MERGE) + `fct_transactions_cold` (partitions mensuelles immuables, append une fois par mois), unies par une vue. Le MERGE ne touche plus jamais l'historique, et son coût devient indépendant de la profondeur d'historique. |
| **Clustering** | clé `(jour, tenant_id)` sur la partie chaude ; la partie froide est clusterisée une fois à l'écriture, donc sans reclustering continu. |
| **Fraîcheur par tier** | Dynamic Tables (matérialisation dbt `dynamic_table`) avec `target_lag` par niveau de service (gold 1 h, silver 4 h, bronze 24 h) au lieu d'une seule cadence pour tous. |
| **Compute** | warehouses dédiés par tier (et refacturables par tenant via les query tags), TRANSFORM en L pour les MERGE, Query Acceleration sur le reporting, `snowflake_warehouse` par modèle pour les seuls jobs qui spillent. |
| **Backfills** | microbatch avec `concurrent_batches` (dbt ≥ 1.10) pour reconstruire des mois en parallèle sans bloquer le flux horaire. |
| **Stockage** | rétention RAW limitée (13 mois chauds, au-delà export Iceberg / stockage externe), time travel réduit sur les tables transitoires, CDC compacté (dernière version seulement) après la fenêtre de MERGE. |
| **BI** | les dashboards ne lisent plus jamais le fait : agrégats incrémentaux par tenant et par jour, couche sémantique avec cache. |
| **Qualité** | tests restreints aux partitions récentes (`where`), tests complets en hebdo, Elementary pour les volumes. Les contraintes `not_null` (appliquées à l'écriture) remplacent déjà les tests de scan. |

L'architecture livrée est compatible avec ce chemin. Le pattern watermark + MERGE borné + marts à fenêtre glissante reste valable ; le passage à 10× consiste surtout à **séparer le chaud du froid** et à **différencier la fraîcheur par tier**.

---

## Reste à faire côté FinTrack

1. Exécuter les scripts 01 → 05 sur le compte Snowflake, charger L, remplir les tableaux §1.2, §3, §4, §6, §9 de `PERF_LOG.md` (requêtes fournies).
2. Configurer les secrets GitHub (`SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_CI_USER`, `SNOWFLAKE_CI_PASSWORD`), merger une première fois sur `main` (publication du manifest prod), puis ouvrir la PR de démonstration.
3. Activer la Search Optimization sur `external_transaction_id` après lecture de l'estimation de coût.
4. Lancer le benchmark merge vs microbatch (PERF_LOG §8) et confirmer la recommandation avec des chiffres.
