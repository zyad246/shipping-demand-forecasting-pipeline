from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import *

# Kafka topics and their schemas
topics = {
    "dim_customer": {
        "topic": "customer-dim",
        "schema": StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("customer_region", StringType(), True),
            StructField("customer_segment", StringType(), True),
        ]),
        "add_created_at": True
    },
    "dim_product_category": {
        "topic": "product-dim",
        "schema": StructType([
            StructField("product_category_id", IntegerType(), False),
            StructField("category_name", StringType(), True),
            StructField("parent_category", StringType(), True),
        ]),
        "add_created_at": False
    },
    "dim_destination": {
        "topic": "destination-dim",
        "schema": StructType([
            StructField("destination_id", IntegerType(), False),
            StructField("country", StringType(), True),
            StructField("region", StringType(), True),
            StructField("timezone", StringType(), True),
        ]),
        "add_created_at": False
    }
}

# JDBC connection
jdbc_url = "jdbc:postgresql://postgres:5432/warehouse_db"
jdbc_props = {
    "user": "admin",
    "password": "admin",
    "driver": "org.postgresql.Driver"
}

# Start Spark
spark = SparkSession.builder \
    .appName("LoadDimsFromKafka") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

for table, config in topics.items():
    print(f"🔌 Reading from topic: {config['topic']}...")

    # Read JSON records from Kafka
    df_raw = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", config["topic"])
        .option("startingOffsets", "earliest")
        .load()
    )

    df_parsed = (
        df_raw.selectExpr("CAST(value AS STRING) AS json_str")
        .withColumn("data", from_json(col("json_str"), config["schema"]))
        .select("data.*")
        .dropDuplicates()
    )

    if config.get("add_created_at"):
        df_parsed = df_parsed.withColumn("created_at", current_timestamp())

    print(f"📥 Writing to table: {table}...")
    df_parsed.printSchema()

    try:
        df_parsed.write.jdbc(jdbc_url, table, mode="ignore", properties=jdbc_props)
        print(f"✅ {table} written to DWH.")
    except Exception as e:
        print(f"❌ Failed to write {table}: {e}")
        import traceback
        traceback.print_exc()

print("🏁 All dimension tables loaded from Kafka.")
