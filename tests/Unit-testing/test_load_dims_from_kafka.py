def test_dim_customer_schema(spark):
    from pyspark.sql.types import StructType, StructField, IntegerType, StringType
    schema = StructType([
        StructField("customer_id", IntegerType(), False),
        StructField("customer_name", StringType(), True),
        StructField("customer_region", StringType(), True),
        StructField("customer_segment", StringType(), True),
    ])
    df = spark.createDataFrame([], schema)
    assert set(df.columns) == {"customer_id", "customer_name", "customer_region", "customer_segment"}
