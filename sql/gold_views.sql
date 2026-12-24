-- Run in fhir_warehouse. Gold layer = views over the Silver lakehouse.
CREATE SCHEMA gold;
GO
CREATE OR ALTER VIEW gold.dim_patient AS
SELECT resource_id AS patient_id, family_name, given_name, gender, birth_date, city, country, last_updated
FROM lh_silver.dbo.silver_patient WHERE is_current = 1;
GO
CREATE OR ALTER VIEW gold.fact_encounter AS
SELECT resource_id AS encounter_id, patient_id, status, class_code, start_ts, end_ts, last_updated
FROM lh_silver.dbo.silver_encounter WHERE is_current = 1;
GO
CREATE OR ALTER VIEW gold.fact_observation AS
SELECT resource_id AS observation_id, patient_id, encounter_id, status, code, code_display,
       effective_ts, value_num, value_unit, last_updated
FROM lh_silver.dbo.silver_observation WHERE is_current = 1;
GO
CREATE OR ALTER VIEW gold.fact_condition AS
SELECT resource_id AS condition_id, patient_id, encounter_id, clinical_status, code, code_display,
       onset_ts, last_updated
FROM lh_silver.dbo.silver_condition WHERE is_current = 1;
GO
CREATE OR ALTER VIEW gold.vw_patient_summary AS
WITH e AS (SELECT patient_id, COUNT(*) AS n FROM gold.fact_encounter GROUP BY patient_id),
     o AS (SELECT patient_id, COUNT(*) AS n FROM gold.fact_observation GROUP BY patient_id),
     c AS (SELECT patient_id, COUNT(*) AS n FROM gold.fact_condition GROUP BY patient_id)
SELECT p.patient_id, p.gender, p.birth_date,
       COALESCE(e.n, 0) AS encounters, COALESCE(o.n, 0) AS observations, COALESCE(c.n, 0) AS conditions
FROM gold.dim_patient p
LEFT JOIN e ON e.patient_id = p.patient_id
LEFT JOIN o ON o.patient_id = p.patient_id
LEFT JOIN c ON c.patient_id = p.patient_id;
GO
CREATE OR ALTER VIEW gold.vw_observation_frequency AS
SELECT code, code_display, COUNT(*) AS observation_count, COUNT(DISTINCT patient_id) AS patient_count
FROM gold.fact_observation GROUP BY code, code_display;
GO
CREATE OR ALTER VIEW gold.vw_patient_history AS
SELECT resource_id AS patient_id, version_id, family_name, gender, city, valid_from, valid_to, is_current
FROM lh_silver.dbo.silver_patient;
GO
CREATE OR ALTER VIEW gold.vw_load_audit AS
SELECT load_date, resource, step, status, COUNT(*) AS events, SUM([rows]) AS total_rows,
       MIN(logged_at) AS first_logged_at, MAX(logged_at) AS last_logged_at
FROM lh_bronze.dbo.meta_pipeline_log
GROUP BY load_date, resource, step, status;
GO
