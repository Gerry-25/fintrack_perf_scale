# FinTrack Perf & Scale

Projet avancé de la série FinTrack Analytics — **niveau senior**.

Voir [`MISSION.md`](./MISSION.md) pour le briefing métier complet et les user stories sprintées.

**État :** tous les TODO des 6 sprints sont résolus. Points d'entrée :
[`docs/RAPPORT_FINAL.md`](./docs/RAPPORT_FINAL.md) (synthèse),
[`docs/PERF_LOG.md`](./docs/PERF_LOG.md) (défauts trouvés, mesures, protocole),
[`docs/DESIGN.md`](./docs/DESIGN.md), [`docs/CONTRACTS.md`](./docs/CONTRACTS.md).

---

## Contenu du repo

```
fintrack-perf-scale/
│
├── MISSION.md                         Briefing métier + user stories par sprint
├── README.md                          Ce fichier (setup technique)
├── .sqlfluff                          Config linter SQL
├── .pre-commit-config.yaml            Hooks Git
├── .github/workflows/                 CI GitHub Actions
│   ├── dbt_ci.yml                     Slim CI par PR (schémas CI_<PR>_*)
│   └── dbt_prod_manifest.yml          Publication du manifest prod (merge sur main)
│
├── dbt/                               Projet dbt
│   ├── dbt_project.yml
│   ├── selectors.yml                  prod_hourly / prod_daily / ci_slim
│   ├── packages.yml
│   ├── profiles.yml.example           Template — à copier vers ~/.dbt/
│   ├── ci/profiles.yml                Profil CI (secrets via env)
│   ├── models/
│   │   ├── staging/                   Vues staging (view + 2 incrementals)
│   │   ├── intermediate/              CTEs éphémères
│   │   └── marts/
│   │       ├── core/                  Dimensions et faits centraux
│   │       ├── finance/               Marts métier finance
│   │       └── analytics/             KPIs et analyses
│   ├── snapshots/                     SCD2 comptes
│   ├── seeds/                         ref_taux_tva (fct_transactions v2)
│   ├── macros/                        query tags, audit, incrémental, CI, tests génériques
│   ├── tests/                         Tests singuliers (invariants métier)
│   └── unit_tests/                    Tests unitaires (dbt ≥ 1.8)
│
├── scripts/
│   ├── python/
│   │   ├── generate_data.py           Générateur de données synthétiques
│   │   └── requirements.txt
│   └── snowflake/
│       ├── 01_setup_infrastructure.sql   Base, schémas, warehouses, rôles
│       ├── 02_ddl_raw_tables.sql         DDL avec clustering keys
│       ├── 03_stage_and_copy.sql         Stage + COPY INTO
│       ├── 04_performance_features.sql   Clustering, SO, Query Profile, coûts
│       ├── 05_audit_tables.sql           Tables d'audit pour hooks
│       └── 06_simulate_cdc.sql           Scénarios CDC / SCD2 / anomalie de volume
│
├── orchestration/
│   ├── README.md
│   ├── requirements.txt
│   ├── sql/copy_into_raw.sql          COPY horaire (stage externe)
│   └── airflow_dag_fintrack.py        DAG production (Airflow 3)
│
└── docs/
    ├── RAPPORT_FINAL.md
    ├── PERF_LOG.md
    ├── DESIGN.md
    └── CONTRACTS.md
```

---

## Prérequis

- Un compte **Snowflake** (trial gratuit ou payant — le trial suffit pour scale S/M)
- **Python 3.11+**
- **dbt-snowflake 1.9.x** (microbatch, snapshots `schema` / `hard_deletes`)
- **SnowSQL** pour uploader les CSV vers le stage interne
- **Git + GitHub** (pour la CI)

---

## Setup en 8 étapes

### 1. Cloner et créer un environnement virtuel

```bash
git clone <votre-repo> fintrack-perf-scale
cd fintrack-perf-scale
python -m venv .venv
source .venv/bin/activate
pip install -r scripts/python/requirements.txt
pip install "dbt-snowflake==1.9.*" sqlfluff sqlfluff-templater-dbt
pre-commit install
```

### 2. Provisionner Snowflake

Depuis Snowsight (rôle ACCOUNTADMIN), exécutez :

```bash
scripts/snowflake/01_setup_infrastructure.sql
```

Puis attribuez les rôles à votre utilisateur (dernières lignes du script).

### 3. Configurer dbt

```bash
cp dbt/profiles.yml.example ~/.dbt/profiles.yml
# Éditer les variables d'environnement :
export SNOWFLAKE_ACCOUNT=xy12345.eu-west-1
export SNOWFLAKE_USER=votre_user
export SNOWFLAKE_PASSWORD=***
```

Vérifier :

```bash
cd dbt
dbt debug --target dev
dbt deps
```

### 4. Créer les tables RAW

```bash
# Dans Snowsight, exécuter :
scripts/snowflake/02_ddl_raw_tables.sql      # rôle FINTRACK_INGESTION_ROLE
scripts/snowflake/05_audit_tables.sql
```

### 5. Générer et charger les données

```bash
# Générer (choisir un scale)
python scripts/python/generate_data.py --scale M --output data/raw/

# Uploader vers le stage Snowflake (SnowSQL) — les transactions sont
# découpées en raw_transactions_NNNN.csv.gz (500k lignes ≈ 155 Mo) pour que
# COPY INTO parallélise
snowsql -q "USE ROLE FINTRACK_INGESTION_ROLE; USE WAREHOUSE WH_INGESTION; \
           USE DATABASE FINTRACK_PROD; USE SCHEMA RAW; \
           PUT file://data/raw/*.csv.gz @fintrack_stage AUTO_COMPRESS=FALSE PARALLEL=16;"

# COPY INTO
snowsql -f scripts/snowflake/03_stage_and_copy.sql
```

### 6. Premier `dbt build`

```bash
cd dbt

# Build complet (initial). Les données synthétiques sont figées en 2023-2024 :
# on ancre la fenêtre de MERGE sur leur dernière date.
dbt seed && dbt snapshot
dbt run --exclude tag:experimental --vars '{merge_window_anchor: "2024-12-31"}'
dbt build --exclude tag:experimental --vars '{merge_window_anchor: "2024-12-31"}'

# Vérifier les modèles créés
dbt list --target dev --resource-type model
```

### 7. Vérifier les tests

```bash
dbt test --target dev --exclude tag:experimental
dbt test --select "test_type:unit"
```

> Les tests unitaires d'un modèle incrémental (`input: this`) exigent que la
> table existe déjà : lancer `dbt run` (ou `dbt run --empty`) avant le premier `dbt test`.

### 7 bis. Tester l'incrémental (CDC) et le SCD2

```bash
# Injecte des changements de statut, rapprochements, doublons, mise à jour tardive
snowsql -f scripts/snowflake/06_simulate_cdc.sql
dbt build --select stg_transactions+ --vars '{merge_window_anchor: "2024-12-31"}'
# puis requêtes de contrôle (section Z du script 06)
```

### 8. Générer et servir la doc

```bash
dbt docs generate --target dev
dbt docs serve --port 8080
```

---

## Presets de volume du générateur

| Scale | Transactions | Comptes | Durée génération | RAM |
|-------|--------------|---------|------------------|-----|
| XS    |         10k  |    200  |   ~30 sec        | <1 Go |
| S     |        100k  |     2k  |   ~3 min         | <1 Go |
| M     |          1M  |    20k  |   ~10 min        | 2 Go  |
| L     |         10M  |   200k  |   ~1 h           | 4 Go  |
| XL    |         50M  |     1M  |   ~5 h           | 8 Go  |
| XXL   |        100M  |     2M  |   ~10 h          | 16 Go |

**Recommandation :** commencez sur `M` pour valider votre pipeline, montez sur `L` pour benchmarker les optimisations du Sprint 3, `XL` uniquement si vous avez le crédit Snowflake.

---

## Convention Git

- `main` — production, protégée
- `staging` — pré-production, déployée depuis les PR mergées
- `feat/<sprint>-<us>-<slug>` — features (ex : `feat/sprint3-us31-incremental-merge`)
- `fix/<ticket>-<slug>` — corrections

Chaque PR doit :
- Passer la CI (lint + slim build)
- Contenir au moins un test si un modèle est ajouté/modifié
- Documenter les changements de matérialisation dans `docs/DESIGN.md`

---

## Commandes utiles

```bash
# Build seulement les modèles modifiés depuis prod
dbt build --selector ci_slim --defer --state prod-artifacts/

# Sélecteurs de production
dbt build --selector prod_hourly --target prod
dbt build --selector prod_daily  --target prod

# Run un tag précis
dbt run --select tag:staging
dbt run --select tag:critical

# Compiler sans exécuter (utile pour debug templating)
dbt compile --select fct_transactions

# Inspecter le lineage
dbt list --select +fct_transactions+

# Nettoyer les schémas CI après une PR (tous les CI_42*)
dbt run-operation drop_ci_schemas --target ci --args "{pr_id: 42}"

# Rattrapage des mises à jour plus anciennes que la fenêtre de MERGE
dbt build -s fct_transactions+ --vars '{merge_target_window_days: 3650, incremental_lookback_days: 8}'
```

---

## Debug perf Snowflake

- **Voir un plan de requête :** Snowsight → History → cliquer la query → onglet Profile
- **Coûts par modèle dbt** (query tags JSON posés par modèle) :
  ```sql
  SELECT TRY_PARSE_JSON(q.query_tag):model::STRING AS model,
         SUM(a.credits_attributed_compute)          AS credits
  FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY a
  JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY q USING (query_id)
  WHERE q.start_time > DATEADD(day, -7, CURRENT_TIMESTAMP())
    AND TRY_PARSE_JSON(q.query_tag):project::STRING = 'fintrack'
  GROUP BY 1 ORDER BY 2 DESC;
  ```
  (`credits_used_cloud_services` ne mesure que la couche services, pas le compute.)
- **Vérifier le clustering :**
  ```sql
  SELECT SYSTEM$CLUSTERING_INFORMATION('MARTS_CORE.fct_transactions');
  ```
- **Mesures avant/après d'un run :** `AUDIT.dbt_run_results` ⨝ `QUERY_HISTORY` (script 04 §5).

---

## Support

- Voir `MISSION.md` pour le contexte et les livrables attendus
- Erreur ? Vérifier d'abord : rôle actif, warehouse repris, base courante, fichiers uploadés
- Coûts qui dérivent ? Auto-suspend n'a pas fonctionné, ou une query hors du query_tag
