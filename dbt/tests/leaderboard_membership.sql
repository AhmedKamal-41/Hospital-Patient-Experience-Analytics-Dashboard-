-- A small fixture may have fewer than ten scored facilities. A facility
-- may then appear on both lists, with only one entry per direction.
with directions as (
    select 'top' as direction union all select 'bottom'
),
ranked as (
    select
        d.direction,
        i.facility_id,
        i.composite_score,
        row_number() over (
            partition by d.direction
            order by case when d.direction = 'top' then -i.composite_score else i.composite_score end,
                     i.facility_id
        ) as position_no
    from {{ ref('patient_experience_index') }} i
    cross join directions d
    where i.composite_score is not null
),
expected as (
    select * from ranked where position_no <= 10
)
select e.facility_id as expected_id, e.position_no, a.facility_id, a.rank, a.score
from expected e
full outer join {{ ref('top_bottom_performers') }} a
    on a.direction = e.direction and a.rank = e.position_no
where e.facility_id is distinct from a.facility_id
   or e.composite_score is distinct from a.score
