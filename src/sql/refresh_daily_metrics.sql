-- Task — SQL task (condition-task TRUE branch): refresh a daily rollup table.
-- Demonstrates the sql_task type running on a serverless SQL warehouse.
-- Parameters injected via :catalog / :schema named SQL parameters.

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :schema || '.workflow_daily_metrics') (
  metric_date    DATE,
  region         STRING,
  scripts        BIGINT,
  filled         BIGINT,
  abandon_rate   DOUBLE,
  revenue        DOUBLE,
  refreshed_at   TIMESTAMP
);

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :schema || '.workflow_daily_metrics')
SELECT
  rx.fill_date                                                       AS metric_date,
  st.region                                                         AS region,
  COUNT(*)                                                          AS scripts,
  SUM(CASE WHEN rx.status = 'Filled' THEN 1 ELSE 0 END)            AS filled,
  SUM(CASE WHEN rx.status = 'Abandoned' THEN 1 ELSE 0 END) / COUNT(*) AS abandon_rate,
  SUM(rx.total_revenue)                                            AS revenue,
  current_timestamp()                                              AS refreshed_at
FROM IDENTIFIER(:catalog || '.' || :schema || '.fact_prescriptions') rx
JOIN IDENTIFIER(:catalog || '.' || :schema || '.dim_store') st
  ON rx.store_id = st.store_id
WHERE rx.fill_date >= date_sub(DATE'2026-06-11', 30)
GROUP BY rx.fill_date, st.region;
