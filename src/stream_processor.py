"""Score Kafka events with Spark Structured Streaming and write both sinks."""
from __future__ import annotations

from datetime import timedelta
import os

from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T

from src import db
from src.fraud_rules import (
    FREQUENCY_WINDOW_SECONDS,
    HIGH_AMOUNT_POINTS,
    HIGH_AMOUNT_THRESHOLD,
    HIGH_FREQUENCY_POINTS,
    HIGH_FREQUENCY_THRESHOLD,
    SUSPICIOUS_SCORE_THRESHOLD,
    UNUSUAL_COUNTRY_POINTS,
    WATCHLIST,
    WATCHLIST_POINTS,
)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
CHECKPOINT = os.getenv("CHECKPOINT_LOCATION", "/tmp/spark-checkpoint/fraud")
STARTING_OFFSETS = os.getenv("KAFKA_STARTING_OFFSETS", "latest")
WATERMARK_DELAY = os.getenv("SPARK_WATERMARK_DELAY", "2 minutes")
VALID_CHANNELS = ["web", "mobile", "store"]

REJECTED_TOTAL = 0

schema = T.StructType([
    T.StructField("transaction_id", T.StringType(), True),
    T.StructField("customer_id", T.StringType(), True),
    T.StructField("device_id", T.StringType(), True),
    T.StructField("event_time", T.StringType(), True),
    T.StructField("amount", T.DoubleType(), True),
    T.StructField("currency", T.StringType(), True),
    T.StructField("channel", T.StringType(), True),
    T.StructField("merchant_id", T.StringType(), True),
    T.StructField("country", T.StringType(), True),
    T.StructField("usual_country", T.StringType(), True),
])

recent_events_schema = T.StructType([
    T.StructField("transaction_id", T.StringType(), False),
    T.StructField("customer_id", T.StringType(), False),
    T.StructField("event_time", T.TimestampType(), False),
])


def build_valid_condition() -> F.Column:
    """Return the Spark SQL predicate defining a contract-compliant transaction."""
    parsed_ts = F.to_timestamp(F.col("data.event_time"))
    return (
        F.col("data").isNotNull()
        & F.col("data.transaction_id").isNotNull()
        & (F.length(F.trim(F.col("data.transaction_id"))) > 0)
        & F.col("data.customer_id").isNotNull()
        & parsed_ts.isNotNull()
        & F.col("data.amount").isNotNull()
        & (F.col("data.amount") >= 0)
        & F.col("data.currency").isNotNull()
        & F.col("data.channel").isin(VALID_CHANNELS)
        & F.col("data.merchant_id").isNotNull()
        & F.col("data.country").isNotNull()
        & F.col("data.usual_country").isNotNull()
    )


def score_dataframe(
    batch_df: DataFrame,
    recent_events_df: DataFrame | None = None,
) -> DataFrame:
    """Apply the 60s event-time frequency window and explainable scoring rules."""
    batch_dedup = batch_df.dropDuplicates(["transaction_id"])
    history_events = batch_dedup.select("transaction_id", "customer_id", "event_time")
    if recent_events_df is not None:
        history_events = history_events.unionByName(recent_events_df).dropDuplicates(["transaction_id"])

    event_time_ms = (F.col("event_time").cast("double") * 1000).cast("long")
    sliding_window = (
        Window.partitionBy("customer_id")
        .orderBy(event_time_ms)
        .rangeBetween(-FREQUENCY_WINDOW_SECONDS * 1000, 0)
    )
    counted = history_events.withColumn("customer_tx_count_60s", F.count("*").over(sliding_window))

    enriched = batch_dedup.join(
        counted.select("transaction_id", "customer_tx_count_60s"),
        on="transaction_id",
        how="left",
    )

    return (
        enriched
        .withColumn(
            "risk_score",
            F.when(F.col("amount") > HIGH_AMOUNT_THRESHOLD, HIGH_AMOUNT_POINTS).otherwise(0)
            + F.when(F.col("country") != F.col("usual_country"), UNUSUAL_COUNTRY_POINTS).otherwise(0)
            + F.when(F.col("customer_tx_count_60s") >= HIGH_FREQUENCY_THRESHOLD, HIGH_FREQUENCY_POINTS).otherwise(0)
            + F.when(F.col("merchant_id").isin(WATCHLIST), WATCHLIST_POINTS).otherwise(0),
        )
        .withColumn(
            "risk_reasons",
            F.filter(
                F.array(
                    F.when(F.col("amount") > HIGH_AMOUNT_THRESHOLD, F.lit("high_amount")),
                    F.when(F.col("country") != F.col("usual_country"), F.lit("unusual_country")),
                    F.when(F.col("customer_tx_count_60s") >= HIGH_FREQUENCY_THRESHOLD, F.lit("high_frequency")),
                    F.when(F.col("merchant_id").isin(WATCHLIST), F.lit("watchlist_merchant")),
                ),
                lambda reason: reason.isNotNull(),
            ),
        )
        .withColumn("is_suspicious", F.col("risk_score") >= SUSPICIOUS_SCORE_THRESHOLD)
        .drop("customer_tx_count_60s")
    )


def score_batch(batch: DataFrame, batch_id: int) -> None:
    """Compute 60s event-time scores, upsert into PostgreSQL, and emit fraud alerts."""
    if batch.isEmpty():
        return

    bounds = batch.agg(
        F.min("event_time").alias("min_ts"),
        F.max("event_time").alias("max_ts"),
    ).collect()[0]
    customer_ids = [row.customer_id for row in batch.select("customer_id").distinct().collect()]

    conn = db.get_connection()
    try:
        recent_rows = db.fetch_recent_customer_events(
            conn,
            customer_ids,
            bounds.min_ts - timedelta(seconds=FREQUENCY_WINDOW_SECONDS),
            bounds.max_ts,
        )
        recent_df = None
        if recent_rows:
            recent_df = batch.sparkSession.createDataFrame(
                [(tx_id, cust_id, ts) for cust_id, tx_id, ts in recent_rows],
                schema=recent_events_schema,
            )

        scored = score_dataframe(batch, recent_df).cache()
        rows_to_upsert = [
            (
                r.transaction_id,
                r.customer_id,
                r.device_id,
                r.event_time,
                float(r.amount),
                r.currency,
                r.channel,
                r.merchant_id,
                r.country,
                r.usual_country,
                int(r.risk_score),
                bool(r.is_suspicious),
                list(r.risk_reasons or []),
            )
            for r in scored.collect()
        ]
        upserted_count = db.upsert_transactions(conn, rows_to_upsert)
    finally:
        conn.close()

    alerts = scored.filter(F.col("is_suspicious")).select(
        F.col("transaction_id").cast("string").alias("key"),
        F.to_json(
            F.struct(
                "transaction_id",
                "customer_id",
                "device_id",
                "event_time",
                "amount",
                "currency",
                "channel",
                "merchant_id",
                "country",
                "risk_score",
                "is_suspicious",
                "risk_reasons",
            )
        ).alias("value"),
    )
    alert_count = alerts.count()
    if alert_count > 0:
        (
            alerts.write.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("topic", "fraud-alerts")
            .save()
        )
    scored.unpersist()
    print(
        f"Processed micro-batch {batch_id}: upserted={upserted_count}, alerts={alert_count}",
        flush=True,
    )


def handle_rejected_batch(batch: DataFrame, batch_id: int) -> None:
    """Count, log, and store malformed/invalid Kafka messages without crashing."""
    global REJECTED_TOTAL
    if batch.isEmpty():
        return

    rows = [
        (r.raw_value, r.rejection_reason, r.kafka_partition, r.kafka_offset)
        for r in batch.collect()
    ]
    REJECTED_TOTAL += len(rows)
    conn = db.get_connection()
    try:
        db.insert_rejected_events(conn, rows)
    finally:
        conn.close()
    print(
        f"[REJECTED] micro-batch {batch_id}: rejected={len(rows)} total_rejected={REJECTED_TOTAL}",
        flush=True,
    )


def main() -> None:
    conn = db.get_connection()
    try:
        db.ensure_schema(conn)
    finally:
        conn.close()

    spark = SparkSession.builder.appName("real-time-fraud-detection").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "transactions")
        .option("startingOffsets", STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("value").cast("string").alias("raw_value"),
            F.col("partition"),
            F.col("offset"),
        )
        .withColumn("data", F.from_json(F.col("raw_value"), schema))
    )

    valid_condition = build_valid_condition()

    valid_stream = (
        raw_stream.filter(valid_condition)
        .select(
            F.col("data.transaction_id").alias("transaction_id"),
            F.col("data.customer_id").alias("customer_id"),
            F.coalesce(F.col("data.device_id"), F.lit("unknown")).alias("device_id"),
            F.to_timestamp(F.col("data.event_time")).alias("event_time"),
            F.col("data.amount").alias("amount"),
            F.col("data.currency").alias("currency"),
            F.col("data.channel").alias("channel"),
            F.col("data.merchant_id").alias("merchant_id"),
            F.col("data.country").alias("country"),
            F.col("data.usual_country").alias("usual_country"),
        )
        .withWatermark("event_time", WATERMARK_DELAY)
        .dropDuplicatesWithinWatermark(["transaction_id"])
    )

    rejected_stream = (
        raw_stream.filter(~valid_condition)
        .select(
            F.col("raw_value"),
            F.when(
                F.col("data").isNull()
                | (
                    F.col("data.transaction_id").isNull()
                    & F.col("data.customer_id").isNull()
                    & F.col("data.event_time").isNull()
                ),
                F.lit("invalid_json"),
            )
            .when(F.to_timestamp(F.col("data.event_time")).isNull(), F.lit("invalid_event_time"))
            .when(~F.col("data.channel").isin(VALID_CHANNELS), F.lit("invalid_channel"))
            .when(F.col("data.amount") < 0, F.lit("negative_amount"))
            .otherwise(F.lit("missing_required_field"))
            .alias("rejection_reason"),
            F.col("partition").cast("int").alias("kafka_partition"),
            F.col("offset").cast("bigint").alias("kafka_offset"),
        )
    )

    valid_query = (
        valid_stream.writeStream.foreachBatch(score_batch)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="5 seconds")
        .start()
    )

    rejected_query = (
        rejected_stream.writeStream.foreachBatch(handle_rejected_batch)
        .option("checkpointLocation", f"{CHECKPOINT}-rejected")
        .trigger(processingTime="5 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
