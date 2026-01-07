from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp
from pyspark.sql.types import StructType, StringType
from spark_config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_NAME,
    CHECKPOINT_PATH,
    OUTPUT_PATH
)

spark = (
    SparkSession.builder
    .appName("KafkaStreamingProject")
    .config("spark.hadoop.io.native.lib.available", "false")
    .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
    .config("spark.hadoop.fs.file.impl.disable.cache", "true")
    .config("spark.sql.warehouse.dir", "file:/C:/tmp/spark-warehouse")

    .getOrCreate()
)

schema = StructType() \
    .add("user_id", StringType()) \
    .add("event_type", StringType()) \
    .add("content_id", StringType()) \
    .add("device", StringType()) \
    .add("event_time", StringType())

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", TOPIC_NAME) \
    .load()

parsed_df = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select(
    col("data.user_id"),
    col("data.event_type"),
    col("data.content_id"),
    col("data.device"),
    to_timestamp(col("data.event_time")).alias("event_time")
)

query = (
    parsed_df
    .writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "data/output/user_events")
    .option("checkpointLocation", "data/checkpoints/user_events")
    .start()
)

query.awaitTermination()
