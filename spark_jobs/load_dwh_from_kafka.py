from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_date, year, month, dayofmonth, expr,
    quarter, last_day, when
)
from pyspark.sql.types import *

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("KafkaBatchToDWH") \
    .master("spark://spark-master:7077") \
    .config("spark.sql.debug.maxToStringFields", "1000") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# PostgreSQL connection info
jdbc_url = "jdbc:postgresql://postgres:5432/warehouse_db"
jdbc_props = {
    "user": "admin",
    "password": "admin",
    "driver": "org.postgresql.Driver"
}

# Define schema for parsing Kafka JSON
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

print("🔌 Reading historical Kafka data (batch)...")
df_raw = spark.read \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "good-orders") \
    .option("startingOffsets", "earliest") \
    .option("endingOffsets", "latest") \
    .load()

# Extract and parse JSON
json_df = df_raw.selectExpr("CAST(value AS STRING) as value") \
    .withColumn("json", from_json(col("value"), schema)) \
    .select("json.*")

# 🛠 Replace and filter destination_id
json_df = json_df.withColumn(
    "destination_id", when(col("destination_id") == 100, 102).otherwise(col("destination_id"))
)
json_df = json_df.filter(col("destination_id").isin([101, 102, 103]))

# Add parsed date columns
df_parsed = json_df.withColumn("parsed_date", to_date("date")) \
    .withColumn("year", year("parsed_date")) \
    .withColumn("month", month("parsed_date")) \
    .withColumn("day", dayofmonth("parsed_date")) \
    .withColumn("quarter", quarter("parsed_date")) \
    .withColumn("date_id", expr("year * 10000 + month * 100 + day")) \
    .withColumn("is_month_end", expr("day = day(last_day(parsed_date))")) \
    .withColumn("ingest_time", col("ingest_time").cast("timestamp"))

# ✅ Generate dim_date
dim_date = df_parsed.select(
    "date_id",
    col("parsed_date").alias("full_date"),
    "day", "month", "quarter", "year", "is_month_end"
).dropDuplicates(["date_id"])

# ✅ Generate fact_order
fact_order = df_parsed.select(
    "order_id", "customer_id", "product_category_id",
    "destination_id", "date_id", "quantity",
    "data_source", "ingest_time"
).dropDuplicates(["order_id"])

# Debug print
print("📊 dim_date sample:")
dim_date.show(5, truncate=False)

print("📊 fact_order sample:")
fact_order.show(5, truncate=False)

print("📈 fact_order row count:", fact_order.count())

# Write dim_date
try:
    dim_date.write.jdbc(jdbc_url, "dim_date", mode="ignore", properties=jdbc_props)
    print("✅ dim_date written successfully.")
except Exception as e:
    print("❌ dim_date write failed:")
    import traceback; traceback.print_exc()

# Write fact_order
try:
    fact_order.write.jdbc(jdbc_url, "fact_order", mode="append", properties=jdbc_props)
    print("✅ fact_order written successfully.")
except Exception as e:
    print("❌ fact_order write failed:")
    import traceback; traceback.print_exc()

spark.stop()
print("🏁 Kafka to DWH batch load completed.")
