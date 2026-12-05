from pyspark.sql import SparkSession

# Simple Spark session for testing
spark = SparkSession.builder \
    .appName("SimpleTest") \
    .master("spark://spark-master:7077") \
    .config("spark.driver.host", "spark-master") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .getOrCreate()

print("✅ Spark session created successfully!")

# Simple test data
data = [("Alice", 25), ("Bob", 30), ("Charlie", 35)]
df = spark.createDataFrame(data, ["Name", "Age"])

print("\n📊 DataFrame:")
df.show()

print("\n📋 Schema:")
df.printSchema()

# Clean up
spark.stop()
print("\n✅ Test completed!")
