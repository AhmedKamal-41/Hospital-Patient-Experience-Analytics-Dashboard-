with eligible as (
    select h.state, count(*) as expected_count
    from {{ ref('hospitals') }} h
    join {{ ref('patient_experience_index') }} i on h.facility_id = i.facility_id
    where h.state is not null and i.composite_score is not null
    group by h.state
)
select e.state as expected_state, e.expected_count, s.*
from eligible e
full outer join {{ ref('state_rankings') }} s on s.state = e.state
where e.state is null or s.state is null
   or s.hospital_count is distinct from e.expected_count
   or s.p25_score is null or s.median_score is null or s.p75_score is null or s.p90_score is null
   or s.p25_score > s.median_score or s.median_score > s.p75_score or s.p75_score > s.p90_score
