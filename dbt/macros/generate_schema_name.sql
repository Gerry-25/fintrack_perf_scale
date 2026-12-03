{% macro generate_schema_name(custom_schema_name, node) -%}
    {#-
        Convention multi-environnement :
          - target.name = 'prod'  → schéma custom tel quel (STAGING, MARTS_CORE, …)
          - target.name = 'ci'    → CI_<PR_ID>_<custom>   (isolé par PR)
          - autre (dev)           → <target.schema>_<custom>, ex. DEV_JDOE_MARTS_CORE

        CI : tous les schémas d'une PR partagent le préfixe CI_<PR_ID>, ce qui
        permet le nettoyage en une passe (macro drop_ci_schemas). L'ancienne
        convention CI_<custom>_<PR_ID> obligeait à connaître la liste des
        schémas pour les supprimer — et le job de cleanup ne supprimait rien.
    -#}

    {%- set default_schema = target.schema -%}

    {%- if target.name == 'prod' -%}
        {%- if custom_schema_name is none -%}
            {{ default_schema }}
        {%- else -%}
            {{ custom_schema_name | trim }}
        {%- endif -%}

    {%- elif target.name == 'ci' -%}
        {%- set pr_prefix = 'CI_' ~ env_var('DBT_CI_PR_ID', 'unknown') -%}
        {%- if custom_schema_name is none -%}
            {{ pr_prefix }}
        {%- else -%}
            {{ pr_prefix }}_{{ custom_schema_name | trim }}
        {%- endif -%}

    {%- else -%}
        {%- if custom_schema_name is none -%}
            {{ default_schema }}
        {%- else -%}
            {{ default_schema }}_{{ custom_schema_name | trim }}
        {%- endif -%}
    {%- endif -%}

{%- endmacro %}
