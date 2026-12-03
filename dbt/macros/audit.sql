{#-
    Journalisation des runs dans le schéma AUDIT.

    - ensure_audit_tables()   : on-run-start, crée les tables si besoin
    - log_incremental_run()   : pre/post-hooks des modèles incrémentaux
    - log_run_results()       : on-run-end, 1 ligne par nœud exécuté avec
                                durée, lignes affectées et query_id Snowflake
                                → jointure avec QUERY_HISTORY pour PERF_LOG
                                (bytes scannés, partitions, spill, crédits).

    Le schéma d'audit suit generate_schema_name : AUDIT en prod,
    <DEV_SCHEMA>_AUDIT en dev, CI_<PR>_AUDIT en CI.
-#}

{% macro audit_schema() -%}
    {{- return(generate_schema_name('audit', none)) -}}
{%- endmacro %}


{% macro ensure_audit_tables() %}
    {% if execute and target.type == 'snowflake' %}
        {% set schema_fqn = target.database ~ '.' ~ audit_schema() %}
        {% if target.name != 'prod' %}
            {% do run_query('create schema if not exists ' ~ schema_fqn) %}
        {% endif %}
        {% do run_query(
            'create table if not exists ' ~ schema_fqn ~ '.dbt_run_log (
                run_id varchar(100), model_name varchar(200), phase varchar(20),
                invocation_id varchar(100), target_name varchar(50),
                run_started_at timestamp_ntz, logged_at timestamp_ntz,
                max_date_transaction_processed timestamp_ntz, row_count integer)'
        ) %}
        {% do run_query(
            'create table if not exists ' ~ schema_fqn ~ '.dbt_run_results (
                invocation_id varchar(100), target_name varchar(50),
                unique_id varchar(500), node_name varchar(200),
                resource_type varchar(30), materialized varchar(30),
                is_incremental_run boolean, status varchar(30),
                execution_time_s number(12, 3), rows_affected number(38, 0),
                query_id varchar(100), thread_id varchar(50),
                started_at timestamp_ntz, completed_at timestamp_ntz,
                run_started_at timestamp_ntz, logged_at timestamp_ntz)'
        ) %}
    {% endif %}
    select 1 as audit_tables_ready
{% endmacro %}


{% macro log_incremental_run(model_name, phase, date_column=none) %}
    {#-
        Usage :
            pre_hook  = "{{ log_incremental_run('fct_transactions', 'pre') }}"
            post_hook = "{{ log_incremental_run('fct_transactions', 'post', 'date_transaction') }}"
        En post, on journalise le volume et le watermark métier : count(*) et
        max() sont servis par les métadonnées de micro-partitions (≈ gratuit).
    -#}
    {% if execute and target.type == 'snowflake' %}
        {% set audit_fqn = target.database ~ '.' ~ audit_schema() ~ '.dbt_run_log' %}
        {% if phase == 'post' %}
            insert into {{ audit_fqn }}
            select
                '{{ invocation_id }}', '{{ model_name }}', '{{ phase }}',
                '{{ invocation_id }}', '{{ target.name }}',
                '{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S") }}'::timestamp_ntz,
                current_timestamp()::timestamp_ntz,
                {% if date_column %} max({{ date_column }}) {% else %} null {% endif %},
                count(*)
            from {{ this }}
        {% else %}
            insert into {{ audit_fqn }}
                (run_id, model_name, phase, invocation_id, target_name, run_started_at, logged_at)
            values (
                '{{ invocation_id }}', '{{ model_name }}', '{{ phase }}',
                '{{ invocation_id }}', '{{ target.name }}',
                '{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S") }}'::timestamp_ntz,
                current_timestamp()::timestamp_ntz
            )
        {% endif %}
    {% else %}
        select 1 as audit_noop
    {% endif %}
{% endmacro %}


{% macro log_run_results(results) %}
    {% if execute and target.type == 'snowflake' and results | length > 0 %}
        {% set audit_fqn = target.database ~ '.' ~ audit_schema() ~ '.dbt_run_results' %}
        {% set rows = [] %}
        {% for res in results if res.node.resource_type in ['model', 'snapshot', 'seed'] %}
            {% set ar = res.adapter_response or {} %}
            {% set ns = namespace(started=none, completed=none) %}
            {% for t in res.timing if t.name == 'execute' %}
                {% set ns.started = t.started_at %}
                {% set ns.completed = t.completed_at %}
            {% endfor %}
            {% set row %}
            (
                '{{ invocation_id }}', '{{ target.name }}',
                '{{ res.node.unique_id }}', '{{ res.node.name }}',
                '{{ res.node.resource_type }}', '{{ res.node.config.materialized }}',
                {{ 'true' if (res.node.config.materialized == 'incremental' and not flags.FULL_REFRESH) else 'false' }},
                '{{ res.status }}',
                {{ res.execution_time | round(3) }},
                {{ ar.get('rows_affected') if ar.get('rows_affected') is not none else 'null' }},
                {{ "'" ~ ar.get('query_id') ~ "'" if ar.get('query_id') else 'null' }},
                '{{ res.thread_id }}',
                {{ "'" ~ ns.started.strftime('%Y-%m-%d %H:%M:%S') ~ "'" if ns.started else 'null' }},
                {{ "'" ~ ns.completed.strftime('%Y-%m-%d %H:%M:%S') ~ "'" if ns.completed else 'null' }},
                '{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S") }}',
                current_timestamp()::timestamp_ntz
            )
            {% endset %}
            {% do rows.append(row) %}
        {% endfor %}
        {% if rows | length > 0 %}
            {% do run_query('insert into ' ~ audit_fqn ~ ' select column1, column2, column3, column4, column5, column6, column7, column8, column9, column10, column11, column12, column13::timestamp_ntz, column14::timestamp_ntz, column15::timestamp_ntz, column16 from values ' ~ rows | join(',')) %}
            {{ log('Audit : ' ~ rows | length ~ ' résultats écrits dans ' ~ audit_fqn, info=True) }}
        {% endif %}
    {% endif %}
    select 1 as run_results_logged
{% endmacro %}
