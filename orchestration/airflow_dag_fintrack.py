"""
FinTrack — DAG de production : ingestion → dbt → reverse ETL.

Cible : Airflow 3.1+ (Task SDK). Airflow 2.x n'est plus maintenu.

Cadence
-------
Run HORAIRE (hh:15). Le SLA contractuel le plus strict (tenants gold : données
fraîches de moins de 2 h) est incompatible avec le run quotidien de 03:00 du
squelette. Chaque run horaire exécute le chemin critique (sélecteur dbt
`prod_hourly` : staging incrémental → faits → KPIs tenants), puis :
  - branche NOCTURNE (run de 02:15 UTC) : snapshot SCD2 + marts lourds
    (sélecteur `prod_daily`) + rapport Elementary ;
  - branche HEBDOMADAIRE (nuit de dimanche) : rattrapage des mises à jour
    tardives (fenêtres élargies) + full refresh des marts à fenêtre glissante.

Retries différenciés
--------------------
  ingestion    : 4 essais, backoff exponentiel (stage S3 / réseau : transitoire)
  dbt          : 1 retry via `dbt retry` (ne relance QUE les nœuds en échec)
  reverse ETL  : 3 essais espacés (rate limits API Hightouch)
  capteur      : mode reschedule (ne bloque pas un worker pendant l'attente)

« SLA par tâche » en Airflow 3
------------------------------
Le paramètre `sla=` des tâches a été SUPPRIMÉ en Airflow 3. Il est remplacé ici
par trois mécanismes complémentaires :
  1. `deadline` au niveau DAG (DeadlineAlert) : alerte Slack si le run n'est
     pas terminé 90 min après sa mise en file → garantit le SLA gold de 2 h ;
  2. TASK_SLAS + callback de succès : alerte Slack (non bloquante) quand une
     tâche réussit mais dépasse sa durée cible ;
  3. `execution_timeout` (= 2 × SLA) : coupe une tâche emballée.

Connexions Airflow attendues
----------------------------
  aws_landing         : lecture du bucket s3://fintrack-landing
  snowflake_ingestion : rôle FINTRACK_INGESTION_ROLE, warehouse WH_INGESTION
  slack_data_alerts   : webhook Slack #data-platform-alerts
  hightouch_api       : HTTP, host https://api.hightouch.com, token en password
Variables d'environnement worker : DBT_PROFILES_DIR, SNOWFLAKE_ACCOUNT,
SNOWFLAKE_PROD_USER, SNOWFLAKE_PRIVATE_KEY_PATH.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta, timezone

from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
from airflow.providers.slack.notifications.slack_webhook import SlackWebhookNotifier
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG, TaskGroup
from airflow.sdk.definitions.deadline import AsyncCallback, DeadlineAlert, DeadlineReference

log = logging.getLogger(__name__)

# ============================================================
# Paramètres
# ============================================================
DBT_DIR = os.environ.get("FINTRACK_DBT_DIR", "/opt/fintrack/dbt")
SQL_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql")
SLACK_CONN_ID = "slack_data_alerts"
NIGHTLY_HOUR_UTC = 2          # 03:15 Paris en hiver, 04:15 en été
WEEKLY_DAY = 6                # dimanche (lundi = 0)

# Durée cible par tâche (task_id complet) — alerte si dépassée
TASK_SLAS = {
    "ingestion.wait_landing_files": timedelta(minutes=20),
    "ingestion.copy_into_raw": timedelta(minutes=10),
    "dbt.source_freshness": timedelta(minutes=3),
    "dbt.build_hourly": timedelta(minutes=25),
    "dbt.snapshot": timedelta(minutes=10),
    "dbt.build_daily": timedelta(minutes=45),
    "dbt.elementary_report": timedelta(minutes=10),
    "dbt.weekly_catchup": timedelta(minutes=60),
    "reverse_etl.sync_tenant_kpis": timedelta(minutes=10),
    "reverse_etl.sync_anomalies_crm": timedelta(minutes=10),
}


def sla(task_id: str, group: str | None = None) -> dict:
    """execution_timeout = 2 × durée cible."""
    key = f"{group}.{task_id}" if group else task_id
    return {"execution_timeout": TASK_SLAS[key] * 2}


# ============================================================
# Callbacks Slack
# ============================================================
def _slack(text: str) -> None:
    try:
        SlackWebhookHook(slack_webhook_conn_id=SLACK_CONN_ID).send(text=text)
    except Exception:  # une alerte ne doit jamais faire échouer la tâche
        log.exception("Envoi Slack impossible")


def notify_failure(context) -> None:
    ti = context["ti"]
    _slack(
        ":red_circle: *FinTrack — échec de tâche*\n"
        f"• DAG : `{ti.dag_id}` — run `{context.get('run_id')}`\n"
        f"• Tâche : `{ti.task_id}` (essai {ti.try_number})\n"
        f"• Exception : `{str(context.get('exception'))[:300]}`\n"
        f"• Logs : {getattr(ti, 'log_url', 'n/a')}"
    )


def notify_retry(context) -> None:
    ti = context["ti"]
    _slack(f":warning: FinTrack — retry de `{ti.task_id}` (essai {ti.try_number}) : "
           f"`{str(context.get('exception'))[:200]}`")


def check_task_sla(context) -> None:
    """Callback de succès : alerte si la tâche a dépassé sa durée cible."""
    ti = context["ti"]
    target = TASK_SLAS.get(ti.task_id)
    start = getattr(ti, "start_date", None)
    if not target or not start:
        return
    elapsed = datetime.now(timezone.utc) - start
    if elapsed > target:
        _slack(f":hourglass: FinTrack — `{ti.task_id}` a pris {elapsed} "
               f"(cible {target}) — run `{context.get('run_id')}`")


# ============================================================
# Branchements
# ============================================================
def _is_nightly(data_interval_start, **_) -> bool:
    return data_interval_start.hour == NIGHTLY_HOUR_UTC


def _is_weekly(data_interval_start, **_) -> bool:
    return data_interval_start.weekday() == WEEKLY_DAY


# ============================================================
# Commandes dbt
# ============================================================
DBT_ENV = {"DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}


def dbt_cmd(command: str) -> str:
    """Au 1er essai : la commande. Aux essais suivants : `dbt retry`, qui ne
    rejoue que les nœuds en échec / sautés du run précédent (run_results.json)."""
    return (
        f"set -euo pipefail\n"
        f"cd {DBT_DIR}\n"
        "if [ \"{{ ti.try_number }}\" -gt 1 ] && [ -f target/run_results.json ]; then\n"
        "  dbt retry --target prod\n"
        "else\n"
        f"  {command}\n"
        "fi\n"
    )


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": notify_failure,
    "on_retry_callback": notify_retry,
    "on_success_callback": check_task_sla,
}


with DAG(
    dag_id="fintrack_pipeline",
    default_args=default_args,
    description="FinTrack — ingestion horaire + dbt (hourly/nightly/weekly) + reverse ETL",
    schedule="15 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,               # pas de MERGE concurrents sur les mêmes tables
    dagrun_timeout=timedelta(hours=3),
    template_searchpath=[SQL_DIR],
    tags=["fintrack", "dbt", "prod", "sla:gold-2h"],
    # SLA de bout en bout : un run non terminé 90 min après sa mise en file
    # menace la fraîcheur 2 h des tenants gold.
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=90),
        callback=AsyncCallback(
            SlackWebhookNotifier,
            kwargs={
                "slack_webhook_conn_id": SLACK_CONN_ID,
                "text": ":rotating_light: FinTrack — run fintrack_pipeline non terminé "
                        "90 min après sa mise en file : SLA de fraîcheur gold (2 h) menacé.",
            },
        ),
    ),
    doc_md=__doc__,
) as dag:

    # =========================================================
    # 1. INGESTION
    # =========================================================
    with TaskGroup("ingestion", tooltip="Dépôt S3 → COPY INTO RAW") as ingestion:

        wait_landing_files = S3KeySensor(
            task_id="wait_landing_files",
            aws_conn_id="aws_landing",
            bucket_name="fintrack-landing",
            # marqueur _SUCCESS déposé par le core banking à la fin de l'heure
            bucket_key="_markers/{{ data_interval_start.strftime('%Y%m%d/%H') }}/_SUCCESS",
            mode="reschedule",
            poke_interval=120,
            timeout=int(TASK_SLAS["ingestion.wait_landing_files"].total_seconds() * 2),
            retries=0,               # le timeout du capteur suffit
        )

        copy_into_raw = SQLExecuteQueryOperator(
            task_id="copy_into_raw",
            conn_id="snowflake_ingestion",
            sql="copy_into_raw.sql",
            split_statements=True,
            return_last=True,
            retries=4,
            retry_delay=timedelta(minutes=1),
            retry_exponential_backoff=True,
            max_retry_delay=timedelta(minutes=15),
            **sla("copy_into_raw", "ingestion"),
        )

        wait_landing_files >> copy_into_raw

    # =========================================================
    # 2. DBT
    # =========================================================
    with TaskGroup("dbt", tooltip="Transformations dbt") as dbt_group:

        source_freshness = BashOperator(
            task_id="source_freshness",
            # error_after (4 h sur raw_transactions) = tenant gold hors SLA :
            # inutile de publier des KPIs « frais » qui ne le sont pas.
            bash_command=f"cd {DBT_DIR} && dbt source freshness --target prod "
                         "--select source:fintrack_raw.raw_transactions source:fintrack_raw.raw_virements",
            env=DBT_ENV, append_env=True,
            retries=0,
            **sla("source_freshness", "dbt"),
        )

        build_hourly = BashOperator(
            task_id="build_hourly",
            bash_command=dbt_cmd("dbt build --selector prod_hourly --target prod"),
            env=DBT_ENV, append_env=True,
            **sla("build_hourly", "dbt"),
        )

        is_nightly = ShortCircuitOperator(
            task_id="is_nightly_run",
            python_callable=_is_nightly,
            # ne saute que la branche nocturne, pas le reverse ETL
            ignore_downstream_trigger_rules=False,
        )

        snapshot = BashOperator(
            task_id="snapshot",
            bash_command=dbt_cmd("dbt snapshot --target prod"),
            env=DBT_ENV, append_env=True,
            **sla("snapshot", "dbt"),
        )

        build_daily = BashOperator(
            task_id="build_daily",
            bash_command=dbt_cmd("dbt build --selector prod_daily --target prod"),
            env=DBT_ENV, append_env=True,
            **sla("build_daily", "dbt"),
        )

        elementary_report = BashOperator(
            task_id="elementary_report",
            # Rapport HTML d'observabilité (volumétrie, fraîcheur, schéma)
            # publié sur S3 + résumé des alertes dans Slack
            bash_command=(
                f"cd {DBT_DIR} && "
                "edr monitor --profile-target prod --slack-webhook \"$SLACK_ALERTS_WEBHOOK\" && "
                "edr send-report --profile-target prod "
                "--s3-bucket-name fintrack-data-reports --bucket-file-path elementary/index.html"
            ),
            env=DBT_ENV, append_env=True,
            retries=1,
            # le rapport doit sortir même si des tests ont échoué (failed OK),
            # mais pas les heures où la branche nocturne est sautée
            trigger_rule="none_skipped",
            **sla("elementary_report", "dbt"),
        )

        is_weekly = ShortCircuitOperator(
            task_id="is_weekly_run",
            python_callable=_is_weekly,
            ignore_downstream_trigger_rules=False,
        )

        weekly_catchup = BashOperator(
            task_id="weekly_catchup",
            # Rattrapage des mises à jour plus anciennes que la fenêtre de
            # pruning du MERGE (cf. test assert_fct_transactions_synchro_stg),
            # puis full refresh des marts à fenêtre glissante.
            bash_command=(
                f"set -euo pipefail\ncd {DBT_DIR}\n"
                "dbt build --target prod --select fct_transactions+ --exclude tag:experimental "
                "--vars '" + json.dumps({"merge_target_window_days": 3650,
                                         "incremental_lookback_days": 8}) + "'\n"
                "dbt run --target prod --full-refresh "
                "--select mart_solde_journalier mart_transactions_anomalies mart_tenant_kpis_daily\n"
            ),
            env=DBT_ENV, append_env=True,
            retries=1,
            retry_delay=timedelta(minutes=10),
            **sla("weekly_catchup", "dbt"),
        )

        source_freshness >> build_hourly >> is_nightly >> snapshot >> build_daily
        build_daily >> [elementary_report, is_weekly]
        is_weekly >> weekly_catchup

    # =========================================================
    # 3. REVERSE ETL (Hightouch)
    # =========================================================
    with TaskGroup("reverse_etl", tooltip="Synchronisations sortantes") as reverse_etl:

        sync_tenant_kpis = HttpOperator(
            task_id="sync_tenant_kpis",
            http_conn_id="hightouch_api",
            endpoint="/api/v1/syncs/trigger",
            method="POST",
            data=json.dumps({"syncSlug": "fintrack-tenant-kpis-daily", "fullResync": False}),
            headers={"Content-Type": "application/json"},
            response_check=lambda r: r.status_code in (200, 201, 202),
            log_response=True,
            retries=3,
            retry_delay=timedelta(minutes=5),
            **sla("sync_tenant_kpis", "reverse_etl"),
        )

        sync_anomalies_crm = HttpOperator(
            task_id="sync_anomalies_crm",
            http_conn_id="hightouch_api",
            endpoint="/api/v1/syncs/trigger",
            method="POST",
            data=json.dumps({"syncSlug": "fintrack-anomalies-crm", "fullResync": False}),
            headers={"Content-Type": "application/json"},
            response_check=lambda r: r.status_code in (200, 201, 202),
            retries=3,
            retry_delay=timedelta(minutes=5),
            **sla("sync_anomalies_crm", "reverse_etl"),
        )

    # Dépendances inter-groupes
    ingestion >> source_freshness
    build_hourly >> sync_tenant_kpis            # chaque heure, dès les KPIs prêts
    build_daily >> sync_anomalies_crm           # anomalies : produites la nuit
