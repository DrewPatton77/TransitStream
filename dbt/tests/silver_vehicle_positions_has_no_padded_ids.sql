SELECT vehicle_id
FROM {{ ref('silver_vehicle_positions') }}
WHERE vehicle_id RLIKE '^0.'