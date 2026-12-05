from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Create Spark session
spark = SparkSession.builder \
    .appName("KafkaSparkTest") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

print("🔄 Starting Kafka stream...")

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "test-topic") \
    .option("startingOffsets", "latest") \
    .load()

print("✅ Connected to Kafka, schema:")
df.printSchema()

df_parsed = df.selectExpr("CAST(value AS STRING)").alias("message")

query = df_parsed.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .start()

print("🚀 Streaming started. Awaiting messages...")
query.awaitTermination()
