select
    facility_id,
    facility_name,
    nullif(address, '') as address,
    nullif(citytown, '') as city,
    nullif(state, '') as state,
    nullif(zip_code, '') as zip_code,
    nullif(countyparish, '') as county,
    nullif(telephone_number, '') as telephone_number,
    nullif(hospital_type, '') as hospital_type,
    nullif(hospital_ownership, '') as hospital_ownership,
    case emergency_services when 'Yes' then true when 'No' then false end as emergency_services,
    case meets_criteria_for_birthing_friendly_designation
        when 'Y' then true when 'N' then false
    end as meets_birthing_friendly_criteria,
    case when hospital_overall_rating in ('0', '1', '2', '3', '4', '5')
         then try_cast(hospital_overall_rating as integer) end as overall_rating,
    nullif(hospital_overall_rating_footnote, '') as overall_rating_footnote,
    current_timestamp as refreshed_at
from {{ source('cms', 'hospital_general_info') }}
