CREATE   VIEW gold.vw_patient_summary AS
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