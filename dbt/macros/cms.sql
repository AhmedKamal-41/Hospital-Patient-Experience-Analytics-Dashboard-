{# Keep CMS IDs as text. Only parse explicitly numeric fields. #}
{% macro cms_number(column, integer=false, signed=false) -%}
    {% set pattern = '^[0-9]+$' if integer else '^[0-9]+([.][0-9]+)?$' %}
    {% if signed %}{% set pattern = "^-?[0-9]+([.][0-9]+)?$" %}{% endif %}
    {% set dtype = 'integer' if integer else 'decimal(20, 6)' %}
    {% set matcher = 'regexp_like' if target.type == 'snowflake' else 'regexp_full_match' %}
    case when {{ matcher }}({{ column }}, '{{ pattern }}')
         then try_cast({{ column }} as {{ dtype }}) end
{%- endmacro %}

{% macro cms_date(column) -%}
    {% if target.type == 'snowflake' -%}
        try_to_date({{ column }}, 'MM/DD/YYYY')
    {%- else -%}
        cast(try_strptime({{ column }}, '%m/%d/%Y') as date)
    {%- endif %}
{%- endmacro %}

{# Keep this list aligned with src/measure_taxonomy.py. An unknown suffix fails a source test. #}
{% macro hcahps_part(column, part) -%}
    {% set pattern = '^(.+)_(A_P|U_P|SN_P|Y_D_P|Y_SW_P|Y_P|N_P|DY|PY|DN|0_6|7_8|9_10|LINEAR_SCORE|STAR_RATING)$' %}
    {% if target.type == 'snowflake' -%}
        regexp_substr({{ column }}, '{{ pattern }}', 1, 1, 'e', {{ part }})
    {%- else -%}
        nullif(regexp_extract({{ column }}, '{{ pattern }}', {{ part }}), '')
    {%- endif %}
{%- endmacro %}

{% macro composite_measures() -%}
    ('H_COMP_1', 'H_COMP_2', 'H_COMP_5', 'H_COMP_6',
     'H_CLEAN', 'H_QUIET', 'H_HSP_RATING', 'H_RECMND')
{%- endmacro %}

{% macro cms_footnotes(fields) -%}
    nullif(array_to_string(
        {% if target.type == 'snowflake' %}array_construct_compact({% else %}[{% endif %}
        {% for field in fields %}
            nullif({{ field }}, ''){% if not loop.last %},{% endif %}
        {% endfor %}
        {% if target.type == 'snowflake' %}){% else %}]{% endif %}, ', '
    ), '')
{%- endmacro %}

{% macro combine_footnotes(column) -%}
    {% if target.type == 'snowflake' -%}
        nullif(listagg(distinct {{ column }}, '; ') within group (order by {{ column }}), '')
    {%- else -%}
        string_agg(distinct {{ column }}, '; ' order by {{ column }})
    {%- endif %}
{%- endmacro %}

{% macro score_object(measure, score) -%}
    {% if target.type == 'snowflake' -%}
        object_agg({{ measure }}, to_variant({{ score }}))
    {%- else -%}
        json_group_object({{ measure }}, {{ score }})
    {%- endif %}
{%- endmacro %}
