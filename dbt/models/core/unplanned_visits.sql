with parsed as (
    select
        facility_id,
        measure_id,
        nullif(measure_name, '') as measure_name,
        score as source_score,
        {{ cms_number('score', signed=true) }} as score,
        {{ cms_number('denominator', integer=true) }} as denominator,
        {{ cms_number('lower_estimate', signed=true) }} as lower_estimate,
        {{ cms_number('higher_estimate', signed=true) }} as higher_estimate,
        nullif(compared_to_national, '') as compared_to_national,
        nullif(footnote, '') as footnote_codes,
        {{ cms_date('start_date') }} as measurement_start,
        {{ cms_date('end_date') }} as measurement_end
    from {{ source('cms', 'unplanned_visits') }}
)
select
    facility_id,
    measure_id,
    measure_name,
    score,
    denominator,
    lower_estimate,
    higher_estimate,
    compared_to_national,
    footnote_codes,
    case
        when score is not null then 'ok'
        when source_score = 'Not Applicable' then 'not_applicable'
        when footnote_codes is not null then 'footnoted'
        else 'missing'
    end as data_quality_flag,
    measurement_start,
    measurement_end,
    current_timestamp as refreshed_at
from parsed
