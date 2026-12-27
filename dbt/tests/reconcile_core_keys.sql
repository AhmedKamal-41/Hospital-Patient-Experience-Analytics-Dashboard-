-- Membership in each fact must survive the load. Each survey answer set
-- becomes a single (hospital, dimension) pair, not one row per answer.
with expected_keys as (
    select 'hospitals' as dataset, facility_id, '-' as measure_id
    from {{ source('cms', 'hospital_general_info') }}
    union all
    select 'unplanned_visits', facility_id, measure_id
    from {{ source('cms', 'unplanned_visits') }}
    union all
    select distinct 'patient_experience', facility_id, {{ hcahps_part('hcahps_measure_id', 1) }}
    from {{ source('cms', 'hcahps') }}
),
actual_keys as (
    select 'hospitals' as dataset, facility_id, '-' as measure_id from {{ ref('hospitals') }}
    union all
    select 'unplanned_visits', facility_id, measure_id from {{ ref('unplanned_visits') }}
    union all
    select 'patient_experience', facility_id, hcahps_measure_id from {{ ref('patient_experience') }}
)
select
    coalesce(e.dataset, a.dataset) as dataset,
    coalesce(e.facility_id, a.facility_id) as facility_id,
    coalesce(e.measure_id, a.measure_id) as measure_id
from expected_keys e
full outer join actual_keys a
    on e.dataset = a.dataset and e.facility_id = a.facility_id and e.measure_id = a.measure_id
where e.facility_id is null or a.facility_id is null
