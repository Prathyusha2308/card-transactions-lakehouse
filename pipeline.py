"""Run a bounded Structured Streaming job over available card events."""
import argparse
from pathlib import Path

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import LongType, StringType, StructType

SCHEMA = (
    StructType()
    .add("event_id", StringType())
    .add("transaction_id", StringType())
    .add("event_time", StringType())
    .add("merchant_id", StringType())
    .add("currency", StringType())
    .add("event_type", StringType())
    .add("amount_cents", LongType())
)


def local_spark(with_kafka=False):
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("Card Transactions Lakehouse")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
    )
    packages = ["org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"] if with_kafka else []
    return configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()


def validate(rows):
    events = rows.withColumn("event", F.from_json("payload", SCHEMA)).select("payload", "event.*")
    events = events.withColumn(
        "event_ts", F.try_to_timestamp("event_time", F.lit("yyyy-MM-dd'T'HH:mm:ssXXX"))
    )
    missing_key = (
        F.coalesce(F.trim("event_id"), F.lit("")) == ""
    ) | (F.coalesce(F.trim("transaction_id"), F.lit("")) == "") | (
        F.coalesce(F.trim("merchant_id"), F.lit("")) == ""
    )
    return events.withColumn(
        "error_reason",
        F.when(missing_key, "missing_required_id")
        .when(F.col("event_ts").isNull(), "invalid_timestamp")
        .when(~F.coalesce(F.col("event_type").isin("PURCHASE", "REFUND"), F.lit(False)), "invalid_event_type")
        .when(~F.coalesce(F.col("currency").rlike("^[A-Z]{3}$"), F.lit(False)), "invalid_currency")
        .when(F.col("amount_cents").isNull() | (F.col("amount_cents") <= 0), "invalid_amount"),
    )


def amount_metrics(silver):
    return (
        silver.groupBy(F.to_date("event_ts").alias("event_date"), "merchant_id", "currency")
        .agg(
            F.count_if(F.col("event_type") == "PURCHASE").alias("purchase_count"),
            F.count_if(F.col("event_type") == "REFUND").alias("refund_count"),
            F.sum(F.when(F.col("event_type") == "PURCHASE", F.col("amount_cents")).otherwise(0)).alias("gross_cents"),
            F.sum(F.when(F.col("event_type") == "REFUND", F.col("amount_cents")).otherwise(0)).alias("refund_cents"),
        )
        .withColumn("net_cents", F.col("gross_cents") - F.col("refund_cents"))
    )


def run_pipeline(spark, rows, root):
    root = Path(root).resolve()
    bronze = str(root / "bronze")
    silver = str(root / "silver")

    # Keep every delivery in Bronze, including retries and invalid payloads.
    rows.writeStream.format("delta").option(
        "checkpointLocation", str(root / "checkpoints" / "bronze")
    ).trigger(availableNow=True).start(bronze).awaitTermination()

    if not DeltaTable.isDeltaTable(spark, bronze):
        return

    def curate(batch, batch_id):
        checked = validate(batch)
        rejected = checked.where("error_reason IS NOT NULL")
        rejected.write.format("delta").mode("append").option(
            "txnAppId", "card-quarantine-v1"
        ).option("txnVersion", batch_id).save(str(root / "quarantine"))

        # A stable winner handles conflicting payloads within a micro-batch.
        # The first accepted version wins across micro-batches.
        order = Window.partitionBy("event_id").orderBy("event_ts", "payload")
        valid = (
            checked.where("error_reason IS NULL")
            .withColumn("rank", F.row_number().over(order))
            .where("rank = 1")
            .drop("rank", "payload", "error_reason", "event_time")
        )
        if not DeltaTable.isDeltaTable(spark, silver):
            valid.limit(0).write.format("delta").mode("ignore").save(silver)
        (
            DeltaTable.forPath(spark, silver)
            .alias("target")
            .merge(valid.alias("source"), "target.event_id = source.event_id")
            .whenNotMatchedInsertAll()
            .execute()
        )

    spark.readStream.format("delta").load(bronze).writeStream.foreachBatch(curate).option(
        "checkpointLocation", str(root / "checkpoints" / "silver")
    ).trigger(availableNow=True).start().awaitTermination()

    if DeltaTable.isDeltaTable(spark, silver):
        gold = amount_metrics(spark.read.format("delta").load(silver))
        gold.write.format("delta").mode("overwrite").save(str(root / "gold"))
        gold.orderBy("event_date", "merchant_id", "currency").show(truncate=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--files", help="Directory of newline-delimited JSON files")
    source.add_argument("--brokers", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="card-events")
    parser.add_argument("--output", required=True, help="Dedicated directory for tables and checkpoints")
    args = parser.parse_args()

    spark = local_spark(with_kafka=bool(args.brokers))
    try:
        spark.sparkContext.setLogLevel("WARN")
        if args.files:
            rows = spark.readStream.format("text").load(args.files)
        else:
            rows = (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", args.brokers)
                .option("subscribe", args.topic)
                .option("startingOffsets", "earliest")
                .load()
            )
        run_pipeline(spark, rows.selectExpr("CAST(value AS STRING) AS payload"), args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
