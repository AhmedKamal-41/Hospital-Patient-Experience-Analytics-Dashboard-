-- EDAC scores and confidence bounds can legitimately be negative.
select v.facility_id, v.measure_id, r.score as raw_score, v.score as parsed_score
from {{ ref('unplanned_visits') }} v
join {{ source('cms', 'unplanned_visits') }} r
    on r.facility_id = v.facility_id and r.measure_id = v.measure_id
where v.measurement_start > v.measurement_end
   or v.lower_estimate > v.higher_estimate
   or v.denominator < 0
   or v.score is distinct from try_cast(r.score as decimal(20, 6))
   or v.lower_estimate is distinct from try_cast(r.lower_estimate as decimal(20, 6))
   or v.higher_estimate is distinct from try_cast(r.higher_estimate as decimal(20, 6))
