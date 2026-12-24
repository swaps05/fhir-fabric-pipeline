CREATE   VIEW gold.vw_patient_history AS
SELECT resource_id AS patient_id, version_id, family_name, gender, city, valid_from, valid_to, is_current
FROM lh_silver.dbo.silver_patient;

GO