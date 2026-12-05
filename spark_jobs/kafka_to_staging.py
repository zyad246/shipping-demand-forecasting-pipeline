from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

print("🚀 Initializing Spark Session...")
spark = SparkSession.builder \
    .appName("KafkaToStagingDB") \
    .master("spark://spark-master:7077") \
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("🔌 Reading from Kafka topic: good-orders...")
df_raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "good-orders")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

print("📦 Extracting raw JSON values...")
json_df = df_raw.selectExpr("CAST(value AS STRING) as json_data") \
    .withColumn("ingest_time", current_timestamp())

# PostgreSQL connection
POSTGRES_URL = "jdbc:postgresql://postgres:5432/staging_db"
POSTGRES_TABLE = "raw_orders"
POSTGRES_PROPERTIES = {
    "user": "admin",
    "password": "admin",
    "driver": "org.postgresql.Driver"
}

def write_to_postgres(batch_df, batch_id):
    print(f"📤 Writing batch {batch_id} to PostgreSQL...")

    # 🔁 Cast json_data explicitly to jsonb-compatible string (already a string, just renaming column)
    batch_df.selectExpr("CAST(json_data AS STRING)", "ingest_time") \
        .write \
        .format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", POSTGRES_TABLE) \
        .option("user", POSTGRES_PROPERTIES["user"]) \
        .option("password", POSTGRES_PROPERTIES["password"]) \
        .option("driver", POSTGRES_PROPERTIES["driver"]) \
        .mode("append") \
        .save()

    print(f"✅ Batch {batch_id} written to PostgreSQL.")

print("🛢️ Writing Kafka JSON records to PostgreSQL staging...")
query = json_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .option("checkpointLocation", "/tmp/kafka-to-staging-checkpoint") \
    .start()

print("✅ Kafka to staging stream started.")
spark.streams.awaitAnyTermination()
