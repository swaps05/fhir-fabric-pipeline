CREATE   VIEW gold.dim_patient AS
SELECT resource_id AS patient_id, family_name, given_name, gender, birth_date, city, country, last_updated
FROM lh_silver.dbo.silver_patient WHERE is_current = 1;

GO