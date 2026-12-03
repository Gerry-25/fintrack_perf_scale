{#-
    Helpers communs aux modèles incrémentaux.
-#}

{% macro incremental_watermark_filter(column='_loaded_at', relation=none) -%}
    {#-
        Prédicat de lecture incrémentale :
            <column> >= max(<column>) de la cible - var('incremental_lookback_days')
        La var est exprimée en jours (fractions acceptées, 0.25 = 6 h) et
        convertie en minutes pour rester exacte.
    -#}
    {%- set rel = relation if relation is not none else this -%}
    {%- set minutes = (var('incremental_lookback_days') | float * 1440) | int -%}
    {{ column }} >= (
        select coalesce(dateadd('minute', -{{ minutes }}, max({{ column }})), '1900-01-01'::timestamp_ntz)
        from {{ rel }}
    )
{%- endmacro %}


{% macro merge_window_start() -%}
    {#-
        Borne basse (date) de la fenêtre de pruning du MERGE de fct_transactions.
        Ancrée sur current_date() en prod, ou sur var('merge_window_anchor')
        (données synthétiques figées dans le passé).
    -#}
    {%- set anchor = var('merge_window_anchor', none) -%}
    {%- if anchor -%}
        dateadd('day', -{{ var('merge_target_window_days') }}, '{{ anchor }}'::date)
    {%- else -%}
        dateadd('day', -{{ var('merge_target_window_days') }}, current_date())
    {%- endif -%}
{%- endmacro %}


{% macro limit_data_in_dev(column) -%}
    {#- En dev / CI, on ne traite qu'une fenêtre de dates (vars dev_*). -#}
    {%- if target.name in ['dev', 'ci'] -%}
        and {{ column }} >= '{{ var("dev_start_date") }}'::date
        and {{ column }} <  dateadd('day', 1, '{{ var("dev_end_date") }}'::date)
    {%- endif -%}
{%- endmacro %}
