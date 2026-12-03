# Orchestration — DAG `fintrack_pipeline`

```
ingestion  : wait_landing_files (S3, reschedule) → copy_into_raw (COPY INTO, idempotent)
dbt        : source_freshness → build_hourly ─┬─► [nocturne] snapshot → build_daily ─┬─► elementary_report
                                             │                                      └─► [dimanche] weekly_catchup
reverse_etl: build_hourly → sync_tenant_kpis ; build_daily → sync_anomalies_crm
```

| Élément | Choix | Pourquoi |
|---|---|---|
| Cadence | horaire (hh:15) | SLA gold = 2 h ; un run quotidien à 03:00 ne peut pas le tenir |
| Chemin critique | `dbt build --selector prod_hourly` | staging incrémental → faits → KPIs tenants, rien d'autre |
| Branche nocturne | `ShortCircuitOperator` (run de 02:15 UTC) | snapshot SCD2, marts lourds, tests coûteux, rapport Elementary |
| Branche hebdo | dimanche | rattrapage des mises à jour hors fenêtre de MERGE + full refresh des marts à fenêtre |
| Retries ingestion | 4, backoff exponentiel | erreurs S3 / réseau transitoires ; COPY INTO idempotent |
| Retries dbt | 1, via `dbt retry` | ne rejoue que les nœuds en échec |
| Retries reverse ETL | 3 × 5 min | rate limits API |
| SLA | `deadline` DAG 90 min + durée cible par tâche + `execution_timeout` | `sla=` supprimé en Airflow 3 |
| Alerting | Slack (échec, retry, dépassement de durée, deadline) | connexion `slack_data_alerts` |

Validation effectuée : import du DAG dans Airflow 3.1.8 (DagBag sans erreur, 12 tâches,
dépendances et trigger rules vérifiées).

## Alternatives

- **dbt Cloud jobs** avec triggers webhook — plus simple, moins flexible
- **Dagster** — modélisation par assets, meilleure lisibilité
- **Prefect** — flows dynamiques
