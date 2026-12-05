from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, current_timestamp
from pyspark.sql.types import FloatType

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("LoadForecastFactTable") \
    .master("spark://spark-master:7077") \
    .config("spark.sql.debug.maxToStringFields", "1000") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# JDBC Config
jdbc_url = "jdbc:postgresql://postgres:5432/warehouse_db"
jdbc_props = {
    "user": "admin",
    "password": "admin",
    "driver": "org.postgresql.Driver"
}

print("🔄 Reading fact_order and dimension tables...")

# Load fact_order with related dimensions
fact_order = spark.read.jdbc(jdbc_url, "fact_order", properties=jdbc_props)
dim_date = spark.read.jdbc(jdbc_url, "dim_date", properties=jdbc_props)

# Join with dim_date to enrich fact_order
orders_with_date = fact_order.join(dim_date, on="date_id")

# Forecast logic: average quantity per customer/category/destination per date_id
print("📈 Generating forecast data...")

forecast_df = orders_with_date.groupBy(
    "customer_id", "product_category_id", "destination_id", "date_id"
).agg(
    avg("quantity").cast(FloatType()).alias("forecast_quantity")
).withColumn(
    "forecast_generated_at", current_timestamp()
).withColumnRenamed("forecast_quantity", "forecast_quantity")

# Add a unique forecast_id
from pyspark.sql.functions import monotonically_increasing_id
forecast_df = forecast_df.withColumn("forecast_id", monotonically_increasing_id())

# Reorder columns
forecast_df = forecast_df.select(
    "forecast_id",
    "customer_id",
    "product_category_id",
    "destination_id",
    "date_id",
    "forecast_quantity",
    "forecast_generated_at"
)

print("💾 Writing forecast data to fact_forecast table...")
try:
    forecast_df.write.jdbc(jdbc_url, "fact_forecast", mode="append", properties=jdbc_props)
    print("✅ Forecast data inserted successfully.")
except Exception as e:
    print("❌ Failed to write to fact_forecast:")
    import traceback
    traceback.print_exc()

spark.stop()
print("🏁 Forecasting job completed.")
