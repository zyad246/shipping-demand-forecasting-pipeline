from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("WriteStreamTest").getOrCreate()

df = spark.readStream.format("rate").option("rowsPerSecond", 1).load()

query = df.writeStream \
    .format("parquet") \
    .option("checkpointLocation", "/tmp/chk-test") \
    .option("path", "/tmp/test-output") \
    .outputMode("append") \
    .start()

query.awaitTermination()
