CREATE   VIEW gold.fact_observation AS
SELECT resource_id AS observation_id, patient_id, encounter_id, status, code, code_display,
       effective_ts, value_num, value_unit, last_updated
FROM lh_silver.dbo.silver_observation WHERE is_current = 1;

GO