from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_date, year, month, dayofmonth, expr
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("LoadDWHFromStaging") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

# DB config
staging_url = "jdbc:postgresql://postgres:5432/staging_db"
dwh_url = "jdbc:postgresql://postgres:5432/warehouse_db"
db_props = {"user": "admin", "password": "admin", "driver": "org.postgresql.Driver"}

# Define schema to parse JSON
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

# Read raw JSON from staging table
df = spark.read \
    .format("jdbc") \
    .option("url", staging_url) \
    .option("dbtable", "raw_orders") \
    .option("user", db_props["user"]) \
    .option("password", db_props["password"]) \
    .option("driver", db_props["driver"]) \
    .load()

json_parsed = df.select(from_json(col("json_data"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("parsed_date", to_date("date")) \
    .withColumn("year", year("parsed_date")) \
    .withColumn("month", month("parsed_date")) \
    .withColumn("day", dayofmonth("parsed_date")) \
    .withColumn("quarter", expr("quarter(parsed_date)")) \
    .withColumn("is_month_end", expr("last_day(parsed_date) = parsed_date")) \
    .withColumn("date_id", expr("year * 10000 + month * 100 + day"))

# Write dim_date
json_parsed.selectExpr(
    "date_id", "parsed_date as full_date", "day", "month", "quarter", "year", "is_month_end"
).dropDuplicates(["date_id"]).write.jdbc(dwh_url, "dim_date", "append", properties=db_props)

# Write fact_order
json_parsed.selectExpr(
    "order_id", "customer_id", "product_category_id", "destination_id",
    "date_id", "quantity", "data_source", "cast(ingest_time as timestamp) as ingest_time"
).write.jdbc(dwh_url, "fact_order", "append", properties=db_props)
