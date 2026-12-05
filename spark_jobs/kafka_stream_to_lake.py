from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_json
from pyspark.sql.types import *

print("🚀 Initializing Spark Session...")
spark = SparkSession.builder \
    .appName("KafkaOrderProcessor") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("📜 Defining Kafka message schema...")
schema = StructType([
    StructField("order_id", LongType()),
    StructField("customer_id", IntegerType()),
    StructField("product_category_id", IntegerType()),
    StructField("destination_id", IntegerType()),
    StructField("date", StringType()),
    StructField("quantity", DoubleType()),
    StructField("data_source", StringType()),
    StructField("ingest_time", StringType())
])

print("🔌 Reading from Kafka topic: raw-orders...")
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "raw-orders") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

print("📦 Parsing Kafka messages and applying schema...")
parsed = df_raw.withColumn("json", from_json(col("value").cast("string"), schema))

print("✅ Filtering valid (good) records...")
good = parsed.filter(
    col("json").isNotNull() &
    col("json.order_id").isNotNull() &
    col("json.customer_id").isNotNull() &
    col("json.product_category_id").isNotNull() &
    col("json.destination_id").isNotNull() &
    col("json.date").isNotNull() &
    col("json.quantity").isNotNull()
).select(to_json(col("json")).alias("value"))

print("⚠️ Identifying malformed or schema-invalid (bad) records...")
bad = parsed.filter(
    col("json").isNull() |
    col("json.order_id").isNull() |
    col("json.customer_id").isNull() |
    col("json.product_category_id").isNull() |
    col("json.destination_id").isNull() |
    col("json.date").isNull() |
    col("json.quantity").isNull()
).selectExpr("CAST(value AS STRING) AS value")

print("📤 Writing GOOD records to Kafka topic: good-orders...")
good_query = good.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("topic", "good-orders") \
    .option("checkpointLocation", "/tmp/kafka-checkpoints/good") \
    .start()

print("📤 Writing BAD records to Kafka topic: bad-orders...")
bad_query = bad.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("topic", "bad-orders") \
    .option("checkpointLocation", "/tmp/kafka-checkpoints/bad") \
    .start()

print("✅ Spark streaming job is now RUNNING... Awaiting termination.")
spark.streams.awaitAnyTermination()
