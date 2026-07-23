-- ledgerwatch / hive / create_tables.hql
-- Run once against the Hive metastore before starting the streaming job.

CREATE DATABASE IF NOT EXISTS ledgerwatch;
USE ledgerwatch;

-- Landing table for the Spark Structured Streaming job. Partitioned by
-- date and region so partition pruning keeps later Impala queries cheap
-- even as the table grows.
CREATE EXTERNAL TABLE IF NOT EXISTS scored_transactions (
    txn_id       STRING,
    account_id   STRING,
    merchant     STRING,
    txn_type     STRING,
    amount       DECIMAL(12,2),
    risk_score   DOUBLE,
    decision     STRING,
    event_time   TIMESTAMP
)
PARTITIONED BY (txn_date STRING, region STRING)
STORED AS PARQUET
LOCATION '/warehouse/scored_transactions'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Daily rollup, refreshed by the Airflow batch DAG (airflow/dags/pipeline_dag.py).
-- Exists so the dashboard never has to scan the full fact table.
CREATE TABLE IF NOT EXISTS daily_risk_summary (
    txn_date         STRING,
    region           STRING,
    total_txns       BIGINT,
    flagged_txns     BIGINT,
    flagged_amount   DECIMAL(14,2),
    avg_risk_score   DOUBLE
)
STORED AS PARQUET
LOCATION '/warehouse/daily_risk_summary';

-- After Spark writes new partitions directly to HDFS (rather than through
-- Hive's own insert path), the metastore doesn't know about them yet.
-- MSCK REPAIR (run nightly by Airflow) picks up new partitions.
-- Impala additionally needs INVALIDATE METADATA — see hive/impala_refresh.hql.
MSCK REPAIR TABLE scored_transactions;
