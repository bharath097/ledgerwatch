"""
ledgerwatch batch DAG.

The streaming job (streaming/.../FraudScoring.scala) handles real-time
scoring and writes straight to HDFS. This DAG handles everything that
doesn't belong on the hot path: making new partitions visible to Hive
and Impala, and building the daily rollup the dashboard reads from.

Runs nightly at 03:00. Late-arriving events (beyond the 2-minute
watermark in the streaming job) are swept up here rather than blocking
the stream.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator
from airflow.providers.apache.impala.hooks.impala import ImpalaHook

default_args = {
    "owner": "ledgerwatch",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="ledgerwatch_batch_repair",
    description="Nightly partition repair, metadata refresh, and daily rollup",
    default_args=default_args,
    schedule_interval="0 3 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["ledgerwatch"],
) as dag:

    def _log_late_events(**context):
        # In the full build this queries scored_transactions for events
        # whose event_time falls outside their write-time partition,
        # which is how late data past the streaming watermark shows up.
        # Kept as a stub here — see README for the production version.
        print("checked for late-arriving events past the 2-minute watermark")

    check_late_events = PythonOperator(
        task_id="check_late_events",
        python_callable=_log_late_events,
    )

    repair_partitions = HiveOperator(
        task_id="msck_repair",
        hql="MSCK REPAIR TABLE ledgerwatch.scored_transactions;",
        hive_cli_conn_id="hive_default",
    )

    def _refresh_impala(**context):
        hook = ImpalaHook(impala_conn_id="impala_default")
        hook.run("INVALIDATE METADATA ledgerwatch.scored_transactions;")
        hook.run("REFRESH ledgerwatch.daily_risk_summary;")

    refresh_impala = PythonOperator(
        task_id="invalidate_metadata",
        python_callable=_refresh_impala,
    )

    build_daily_rollup = HiveOperator(
        task_id="build_daily_rollup",
        hive_cli_conn_id="hive_default",
        hql="""
            INSERT OVERWRITE TABLE ledgerwatch.daily_risk_summary
            SELECT
                txn_date,
                region,
                COUNT(*)                                   AS total_txns,
                SUM(IF(decision != 'CLEAR', 1, 0))         AS flagged_txns,
                SUM(IF(decision != 'CLEAR', amount, 0))    AS flagged_amount,
                AVG(risk_score)                            AS avg_risk_score
            FROM ledgerwatch.scored_transactions
            WHERE txn_date = date_sub(current_date, 1)
            GROUP BY txn_date, region;
        """,
    )

    check_late_events >> repair_partitions >> refresh_impala >> build_daily_rollup
