CREATE   VIEW gold.vw_load_audit AS
SELECT load_date, resource, step, status, COUNT(*) AS events, SUM([rows]) AS total_rows,
       MIN(logged_at) AS first_logged_at, MAX(logged_at) AS last_logged_at
FROM lh_bronze.dbo.meta_pipeline_log
GROUP BY load_date, resource, step, status;

GO