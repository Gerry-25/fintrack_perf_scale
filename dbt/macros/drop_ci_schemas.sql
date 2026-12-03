{% macro drop_ci_schemas(pr_id=none, dry_run=false) %}
    {#-
        Supprime tous les schémas d'une PR (préfixe CI_<PR_ID>, cf.
        generate_schema_name). Appelé en fin de job CI (if: always()).

            dbt run-operation drop_ci_schemas --target ci --args '{pr_id: 42}'

        Garde-fous : refuse de tourner hors target ci, et ne cible que les
        schémas CI_<PR_ID> ou CI_<PR_ID>_* (CI_4 ne touche pas CI_42_*).
    -#}
    {% if target.name != 'ci' %}
        {{ exceptions.raise_compiler_error("drop_ci_schemas ne s'exécute qu'avec --target ci") }}
    {% endif %}
    {% set pr = pr_id if pr_id is not none else env_var('DBT_CI_PR_ID') %}
    {% set prefix = 'CI_' ~ pr %}
    {% set q %}
        select schema_name
        from {{ target.database }}.information_schema.schemata
        where schema_name = upper('{{ prefix }}')
           or startswith(schema_name, upper('{{ prefix }}_'))
    {% endset %}
    {% set schemas = run_query(q).columns[0].values() %}
    {% for s in schemas %}
        {% if dry_run %}
            {{ log('[dry-run] drop schema ' ~ target.database ~ '.' ~ s, info=True) }}
        {% else %}
            {% do run_query('drop schema if exists ' ~ target.database ~ '.' ~ s ~ ' cascade') %}
            {{ log('Dropped ' ~ target.database ~ '.' ~ s, info=True) }}
        {% endif %}
    {% endfor %}
    {{ log(schemas | length ~ ' schéma(s) CI traité(s) pour la PR ' ~ pr, info=True) }}
{% endmacro %}
