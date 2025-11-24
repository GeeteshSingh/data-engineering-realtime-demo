# spark/spark_consumer.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, from_unixtime, date_format
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

schema = StructType([
    StructField("user", StringType()),
    StructField("page", StringType()),
    StructField("duration", DoubleType()),
    StructField("timestamp", LongType())
])

spark = SparkSession.builder \
    .appName("kafka-to-parquet") \
    .config("spark.sql.shuffle.partitions", "1") \
    .getOrCreate()

# change broker if necessary
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "events") \
    .option("startingOffsets", "latest") \
    .load()

json_df = kafka_df.selectExpr("CAST(value AS STRING) as json_str")

parsed = json_df.select(from_json(col("json_str"), schema).alias("data")).select("data.*")

# add timestamp and partition columns
stream = parsed.withColumn("event_time", to_timestamp(from_unixtime(col("timestamp")))) \
               .withColumn("event_date", date_format(col("event_time"), "yyyy-MM-dd"))

output_path = "/tmp/kafka_parquet_output"   # change if desired

query = stream.writeStream \
    .format("parquet") \
    .option("path", output_path) \
    .option("checkpointLocation", "/tmp/checkpoint_kafka_parquet") \
    .partitionBy("event_date") \
    .outputMode("append") \
    .start()

query.awaitTermination()
