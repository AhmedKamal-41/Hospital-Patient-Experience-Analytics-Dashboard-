-- Each CMS survey answer is a row. Split the answer suffix from the dimension
-- before combining ratings, survey counts and percentages for that dimension.
with answers as (
    select
        facility_id,
        {{ hcahps_part('hcahps_measure_id', 1) }} as dimension_root,
        {{ hcahps_part('hcahps_measure_id', 2) }} as suffix,
        hcahps_question,
        patient_survey_star_rating as raw_stars,
        {{ cms_number('patient_survey_star_rating', integer=true) }} as stars,
        {{ cms_number('hcahps_linear_mean_value') }} as linear_value,
        {{ cms_number('hcahps_answer_percent', integer=true) }} as pct,
        {{ cms_number('number_of_completed_surveys', integer=true) }} as completed,
        {{ cms_number('survey_response_rate_percent') }} as response_pct,
        {{ cms_footnotes([
            'hcahps_answer_percent_footnote',
            'patient_survey_star_rating_footnote',
            'number_of_completed_surveys_footnote',
            'survey_response_rate_percent_footnote'
        ]) }} as row_footnote
    from {{ source('cms', 'hcahps') }}
),
dimensions as (
    select
        facility_id,
        dimension_root as hcahps_measure_id,
        max(hcahps_question) as hcahps_question_text,
        max(case when suffix = 'STAR_RATING' then stars end) as star_rating,
        max(case when suffix = 'LINEAR_SCORE' then linear_value end) as linear_score,
        max(case when suffix in ('A_P', 'Y_D_P', 'Y_P', 'DY', '9_10') then pct end) as top_box_pct,
        max(case when suffix in ('U_P', 'Y_SW_P', 'PY', '7_8') then pct end) as middle_box_pct,
        max(case when suffix in ('SN_P', 'N_P', 'DN', '0_6') then pct end) as bottom_box_pct,
        max(completed) as completed_surveys,
        max(response_pct) as response_rate_pct,
        {{ combine_footnotes('row_footnote') }} as footnote_codes,
        max(case when raw_stars = 'Not Applicable' then 1 else 0 end) as inapplicable
    from answers
    where dimension_root is not null
    group by facility_id, dimension_root
)
select
    facility_id,
    hcahps_measure_id,
    hcahps_question_text,
    star_rating,
    linear_score,
    top_box_pct,
    middle_box_pct,
    bottom_box_pct,
    completed_surveys,
    response_rate_pct,
    footnote_codes,
    case
        when linear_score is not null then 'ok'
        when inapplicable = 1 then 'not_applicable'
        when footnote_codes is not null then 'footnoted'
        else 'missing'
    end as data_quality_flag,
    current_timestamp as refreshed_at
from dimensions
