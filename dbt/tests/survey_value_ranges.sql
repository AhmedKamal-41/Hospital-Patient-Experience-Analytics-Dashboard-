-- Suppressed values stay null. A published score has to be in range.
select *
from {{ ref('patient_experience') }}
where linear_score not between 0 and 100
   or top_box_pct not between 0 and 100
   or middle_box_pct not between 0 and 100
   or bottom_box_pct not between 0 and 100
   or response_rate_pct not between 0 and 100
   or star_rating not between 1 and 5
   or completed_surveys < 0
   or (data_quality_flag = 'ok' and linear_score is null)
   or (data_quality_flag <> 'ok' and linear_score is not null)
