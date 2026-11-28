import argparse
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


READING_SCHEMA = "id STRING, sensor_id STRING, temperature DOUBLE, humidity DOUBLE, timestamp TIMESTAMP"
RULE_SCHEMA = "id INT, humidity_min DOUBLE, humidity_max DOUBLE, temperature_min DOUBLE, temperature_max DOUBLE, code INT, message STRING"


def within_rule(metric, field):
    lower = F.col(f"{field}_min")
    upper = F.col(f"{field}_max")
    return ((lower == -999) & (upper == -999)) | F.col(metric).between(lower, upper)


def main():
    parser = argparse.ArgumentParser(description="Потокові алерти для вимірів датчиків")
    parser.add_argument("--broker", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    parser.add_argument("--source", default="building_sensors_maryna")
    parser.add_argument("--target", default="alerts_maryna")
    parser.add_argument("--conditions", type=Path, default=Path(__file__).with_name("alerts_conditions.csv"))
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--show", action="store_true", help="Показати агреговані вікна та алерти")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName("GoIT HW06 Sensor Alerts")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    rules = spark.read.csv(str(args.conditions.resolve()), schema=RULE_SCHEMA, header=True)
    source = (
        spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.broker)
        .option("subscribe", args.source).option("startingOffsets", "earliest").load()
    )
    readings = (
        source.select(F.from_json(F.col("value").cast("string"), READING_SCHEMA).alias("data"))
        .select("data.*")
        .select(F.coalesce("id", "sensor_id").alias("id"), "temperature", "humidity", "timestamp")
        .dropna()
    )
    averages = (
        readings.withWatermark("timestamp", "10 seconds")
        .groupBy(F.window("timestamp", "1 minute", "30 seconds"))
        .agg(F.avg("temperature").alias("avg_temperature"), F.avg("humidity").alias("avg_humidity"))
    )

    def publish(batch, batch_id):
        batch.persist()
        try:
            if batch.isEmpty():
                return
            alerts = (
                batch.crossJoin(F.broadcast(rules))
                .where(within_rule("avg_temperature", "temperature") & within_rule("avg_humidity", "humidity"))
                .select(
                    F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "avg_temperature", "avg_humidity", "code", "message",
                )
            )
            if args.show:
                print(f"WINDOWS batch={batch_id}", flush=True)
                batch.orderBy("window.start").show(40, truncate=False)
                print(f"ALERTS batch={batch_id}", flush=True)
                alerts.orderBy("window_start", "code").show(40, truncate=False)
            payload = alerts.select(
                F.concat_ws("|", F.col("window_start").cast("string"), F.col("code")).alias("key"),
                F.to_json(F.struct("*")).alias("value"),
            )
            (
                payload.write.format("kafka").option("kafka.bootstrap.servers", args.broker)
                .option("topic", args.target).save()
            )
        finally:
            batch.unpersist()

    writer = (
        averages.writeStream.outputMode("append").option("checkpointLocation", args.checkpoint)
        .foreachBatch(publish)
    )
    if args.available_now:
        writer = writer.trigger(availableNow=True)
    try:
        writer.start().awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
