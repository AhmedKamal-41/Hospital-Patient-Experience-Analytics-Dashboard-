{% test primary_key(model, fields) %}
    {# Also catches whitespace-only natural keys in text files. #}
    select {{ fields | join(', ') }}, count(*) as row_count
    from {{ model }}
    group by {{ fields | join(', ') }}
    having count(*) > 1
        {% for field in fields %}
        or nullif(trim(cast({{ field }} as varchar)), '') is null
        {% endfor %}
{% endtest %}

{% test nonempty(model) %}
    select count(*) as row_count from {{ model }} having count(*) = 0
{% endtest %}

{% test known_survey_suffix(model, column_name) %}
    select {{ column_name }} as unknown_measure, count(*) as affected_rows
    from {{ model }}
    where {{ hcahps_part(column_name, 1) }} is null
    group by {{ column_name }}
{% endtest %}
