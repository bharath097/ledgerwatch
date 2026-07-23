package ledgerwatch

import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout, OutputMode}
import org.apache.spark.sql.{Encoders, SparkSession}
import org.apache.spark.sql.functions._

/**
  * Reads raw transactions from Kafka, maintains a rolling per-account
  * behavior window in Spark's state store, scores each event against
  * that window, and writes the result to a Hive-managed table on HDFS.
  *
  * Run with:
  *   spark-submit --class ledgerwatch.FraudScoring \
  *     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  *     ledgerwatch-streaming-assembly-0.1.0.jar \
  *     kafka:9092 transactions.raw /warehouse/scored_transactions /chk/fraud-scoring
  */
object FraudScoring {

  def main(args: Array[String]): Unit = {
    val bootstrapServers = if (args.length > 0) args(0) else "localhost:9092"
    val topic            = if (args.length > 1) args(1) else "transactions.raw"
    val outputPath        = if (args.length > 2) args(2) else "/warehouse/scored_transactions"
    val checkpointPath    = if (args.length > 3) args(3) else "/chk/fraud-scoring"

    val spark = SparkSession.builder()
      .appName("ledgerwatch-fraud-scoring")
      .enableHiveSupport()
      .getOrCreate()

    import spark.implicits._

    val rawSchema = Encoders.product[TxnEvent].schema

    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrapServers)
      .option("subscribe", topic)
      .option("startingOffsets", "latest")
      .option("maxOffsetsPerTrigger", 5000)
      .load()

    val events = raw
      .selectExpr("CAST(value AS STRING) AS json")
      .select(from_json($"json", rawSchema).as("e"))
      .select("e.*")
      .withColumn("event_time", col("event_time").cast("timestamp"))
      .as[TxnEvent]

    val scored = events
      .withWatermark("event_time", "2 minutes")
      .groupByKey(_.account_id)
      .flatMapGroupsWithState(OutputMode.Append, GroupStateTimeout.NoTimeout) {
        (_: String, newEvents: Iterator[TxnEvent], state: GroupState[AccountWindow]) =>
          val window = if (state.exists) state.get else AccountWindow.empty
          val eventsList = newEvents.toList
          val updated = window.rollingUpdate(eventsList.iterator)
          state.update(updated)

          eventsList.iterator.map { e =>
            val riskScore = RiskModel.score(e, window) // score against pre-update history
            ScoredTxn(
              txn_id = e.txn_id,
              account_id = e.account_id,
              merchant = e.merchant,
              txn_type = e.txn_type,
              amount = e.amount,
              risk_score = riskScore,
              decision = RiskModel.decide(riskScore),
              event_time = e.event_time,
              txn_date = e.event_time.toString.substring(0, 10),
              region = "us-east" // single-region for this build; see README for multi-region notes
            )
          }
      }

    val query = scored.writeStream
      .format("hive")
      .option("checkpointLocation", checkpointPath)
      .option("path", outputPath)
      .partitionBy("txn_date", "region")
      .outputMode(OutputMode.Append())
      .trigger(org.apache.spark.sql.streaming.Trigger.ProcessingTime("10 seconds"))
      .start()

    query.awaitTermination()
  }
}
