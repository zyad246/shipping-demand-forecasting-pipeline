from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("PostgresConnectionTest") \
    .master("spark://spark-master:7077") \
    .config("spark.driver.host", "spark-master") \
    .config("spark.jars", "/opt/spark-apps/jars/postgresql-42.7.7.jar") \
    .getOrCreate()

# Sample data
data = [("Alice", 25), ("Bob", 30), ("Charlie", 35), ("Zyad",22 )]
df = spark.createDataFrame(data, ["name", "age"])

# Write to PostgreSQL
df.write \
    .format("jdbc") \
    .option("url", "jdbc:postgresql://postgres:5432/warehouse") \
    .option("driver", "org.postgresql.Driver") \
    .option("dbtable", "public.people") \
    .option("user", "admin") \
    .option("password", "admin") \
    .mode("overwrite") \
    .save()

# Read it back
df2 = spark.read \
    .format("jdbc") \
    .option("url", "jdbc:postgresql://postgres:5432/warehouse") \
    .option("driver", "org.postgresql.Driver") \
    .option("dbtable", "public.people") \
    .option("user", "admin") \
    .option("password", "admin") \
    .load()

print("✅ Read from PostgreSQL:")
df2.show()

spark.stop()
