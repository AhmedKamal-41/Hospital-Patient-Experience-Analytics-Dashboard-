-- Reconcile directly to raw linear scores, independently of the answer pivot.
with measures as (
    select
        facility_id,
        {{ hcahps_part('hcahps_measure_id', 1) }} as dimension_root,
        case when {{ hcahps_part('hcahps_measure_id', 2) }} = 'LINEAR_SCORE'
             then try_cast(hcahps_linear_mean_value as decimal(20, 6)) end as linear_value
    from {{ source('cms', 'hcahps') }}
),
expected as (
    select facility_id, count(linear_value) as used, avg(linear_value) as mean_score
    from measures
    where dimension_root in {{ composite_measures() }}
    group by facility_id
)
select e.facility_id, e.used, e.mean_score, i.n_dimensions_used, i.composite_score
from expected e
full outer join {{ ref('patient_experience_index') }} i on i.facility_id = e.facility_id
where e.facility_id is null or i.facility_id is null
   or e.used <> i.n_dimensions_used
   or e.used > 8
   or (e.used < 6 and i.composite_score is not null)
   or (e.used >= 6 and (i.composite_score is null or abs(i.composite_score - e.mean_score) > 0.000001))
