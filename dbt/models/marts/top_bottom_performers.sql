with ranked as (
    select
        facility_id,
        composite_score,
        row_number() over (order by composite_score desc, facility_id) as high_rank,
        row_number() over (order by composite_score asc, facility_id) as low_rank
    from {{ ref('patient_experience_index') }}
    where composite_score is not null
),
picked as (
    select facility_id, composite_score, high_rank as rank, 'top' as direction
    from ranked where high_rank <= 10
    union all
    select facility_id, composite_score, low_rank as rank, 'bottom' as direction
    from ranked where low_rank <= 10
)
select
    p.rank,
    p.direction,
    p.facility_id,
    p.composite_score as score,
    {{ score_object('e.hcahps_measure_id', 'e.linear_score') }} as key_dims,
    current_timestamp as updated_at
from picked p
join {{ ref('patient_experience') }} e on e.facility_id = p.facility_id
where e.hcahps_measure_id in {{ composite_measures() }} and e.linear_score is not null
group by p.rank, p.direction, p.facility_id, p.composite_score
