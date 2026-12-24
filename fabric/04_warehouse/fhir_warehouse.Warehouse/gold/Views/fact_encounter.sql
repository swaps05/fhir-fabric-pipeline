CREATE   VIEW gold.fact_encounter AS
SELECT resource_id AS encounter_id, patient_id, status, class_code, start_ts, end_ts, last_updated
FROM lh_silver.dbo.silver_encounter WHERE is_current = 1;

GO