-- ledgerwatch / hive / impala_refresh.hql
-- Impala keeps its own catalog cache separate from the Hive metastore.
-- Run this after MSCK REPAIR so newly written partitions are queryable
-- through Impala's low-latency SQL engine, not just through Hive/Spark.

INVALIDATE METADATA ledgerwatch.scored_transactions;
REFRESH ledgerwatch.daily_risk_summary;

-- ---------------------------------------------------------------------
-- Sample analyst queries — the kind of ad-hoc question Impala exists for.
-- These are meant to return in well under a second on a partitioned table,
-- which is the whole justification for running Impala alongside Hive.
-- ---------------------------------------------------------------------

-- Everything flagged for a specific account in the last 2 days
-- SELECT * FROM ledgerwatch.scored_transactions
-- WHERE account_id = 'ACC0004112'
--   AND txn_date >= date_sub(current_date(), 2)
--   AND decision IN ('HOLD', 'STOP')
-- ORDER BY event_time DESC;

-- Which merchants see the highest average risk score today
-- SELECT merchant, COUNT(*) AS txns, AVG(risk_score) AS avg_risk
-- FROM ledgerwatch.scored_transactions
-- WHERE txn_date = current_date()
-- GROUP BY merchant
-- ORDER BY avg_risk DESC
-- LIMIT 10;
