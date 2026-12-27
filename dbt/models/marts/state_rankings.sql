select
    h.state,
    cast(count(*) as integer) as hospital_count,
    percentile_cont(0.50) within group (order by i.composite_score) as median_score,
    percentile_cont(0.25) within group (order by i.composite_score) as p25_score,
    percentile_cont(0.75) within group (order by i.composite_score) as p75_score,
    percentile_cont(0.90) within group (order by i.composite_score) as p90_score,
    current_timestamp as updated_at
from {{ ref('patient_experience_index') }} i
join {{ ref('hospitals') }} h on i.facility_id = h.facility_id
where h.state is not null and i.composite_score is not null
group by h.state
