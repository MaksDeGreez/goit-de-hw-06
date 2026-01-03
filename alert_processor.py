import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from configs import kafka_config

os.environ["PYSPARK_SUBMIT_ARGS"] = (
    "--packages org.apache.spark:spark-streaming-kafka-0-10_2.13:4.1.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0 pyspark-shell"
)

spark = (
    SparkSession.builder.appName("BuildingAlertsMonitoring")
    .master("local[*]")
    .getOrCreate()
)

sensor_schema = StructType(
    [
        StructField("sensor_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("humidity", DoubleType(), True),
    ]
)

df_sensors = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"][0])
    .option("kafka.security.protocol", kafka_config["security_protocol"])
    .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"])
    .option(
        "kafka.sasl.jaas.config",
        f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{kafka_config["username"]}" password="{kafka_config["password"]}";',
    )
    .option("subscribe", "building_sensors_degreez")
    .option("startingOffsets", "latest")
    .load()
)

df_parsed = (
    df_sensors.selectExpr("CAST(value AS STRING) as json_value")
    .select(from_json(col("json_value"), sensor_schema).alias("data"))
    .select("data.*")
    .withColumn("timestamp", to_timestamp(col("timestamp")))
)

df_aggregated = (
    df_parsed.withWatermark("timestamp", "10 seconds")
    .groupBy(window(col("timestamp"), "1 minute", "30 seconds"))
    .agg(avg("temperature").alias("t_avg"), avg("humidity").alias("h_avg"))
)

df_alert_conditions = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv("alerts_conditions.csv")
)

df_cross = df_aggregated.crossJoin(df_alert_conditions)

df_alerts = df_cross.filter(
    ((col("temperature_min") == -999) | (col("t_avg") >= col("temperature_min")))
    & ((col("temperature_max") == -999) | (col("t_avg") <= col("temperature_max")))
    & ((col("humidity_min") == -999) | (col("h_avg") >= col("humidity_min")))
    & ((col("humidity_max") == -999) | (col("h_avg") <= col("humidity_max")))
)

df_final = df_alerts.select(
    struct(
        col("window.start").cast("string").alias("start"),
        col("window.end").cast("string").alias("end"),
    ).alias("window"),
    col("t_avg"),
    col("h_avg"),
    col("code").cast("string").alias("code"),
    col("message"),
    col("window.start").cast("string").alias("timestamp"),
)

df_to_kafka = df_final.select(
    to_json(struct("window", "t_avg", "h_avg", "code", "message", "timestamp")).alias(
        "value"
    )
)

query_console = (
    df_final.writeStream.outputMode("append")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/checkpoints-hw06-console")
    .start()
)

query_kafka = (
    df_to_kafka.writeStream.outputMode("append")
    .format("kafka")
    .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"][0])
    .option("topic", "building_alerts_degreez")
    .option("kafka.security.protocol", kafka_config["security_protocol"])
    .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"])
    .option(
        "kafka.sasl.jaas.config",
        f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{kafka_config["username"]}" password="{kafka_config["password"]}";',
    )
    .option("checkpointLocation", "/tmp/checkpoints-hw06-kafka")
    .start()
)

query_kafka.awaitTermination()
