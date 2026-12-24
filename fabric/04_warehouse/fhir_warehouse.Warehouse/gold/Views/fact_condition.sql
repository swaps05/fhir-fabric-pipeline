CREATE   VIEW gold.fact_condition AS
SELECT resource_id AS condition_id, patient_id, encounter_id, clinical_status, code, code_display,
       onset_ts, last_updated
FROM lh_silver.dbo.silver_condition WHERE is_current = 1;

GO