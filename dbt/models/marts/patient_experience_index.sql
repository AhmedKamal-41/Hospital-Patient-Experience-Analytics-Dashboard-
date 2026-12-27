-- Each available dimension receives equal weight. Preserve a NULL score
-- below the six-dimension coverage threshold so missing data never ranks.
select
    facility_id,
    case when count(linear_score) >= 6 then avg(linear_score) end as composite_score,
    cast(count(linear_score) as integer) as n_dimensions_used,
    current_timestamp as updated_at
from {{ ref('patient_experience') }}
where hcahps_measure_id in {{ composite_measures() }}
group by facility_id
