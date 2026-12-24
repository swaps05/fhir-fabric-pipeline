CREATE   VIEW gold.vw_observation_frequency AS
SELECT code, code_display, COUNT(*) AS observation_count, COUNT(DISTINCT patient_id) AS patient_count
FROM gold.fact_observation GROUP BY code, code_display;

GO