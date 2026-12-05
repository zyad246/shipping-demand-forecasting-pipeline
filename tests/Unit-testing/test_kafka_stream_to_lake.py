from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, StringType, DoubleType
from chispa import assert_df_equality

def test_filter_good_and_bad_records(spark):
    schema = StructType([
        StructField("order_id", LongType(), True),
        StructField("customer_id", IntegerType(), True),
        StructField("product_category_id", IntegerType(), True),
        StructField("destination_id", IntegerType(), True),
        StructField("date", StringType(), True),
        StructField("quantity", DoubleType(), True)
    ])
    data = [
        Row(order_id=1, customer_id=101, product_category_id=2, destination_id=100, date="2023-01-01", quantity=12.0),
        Row(order_id=None, customer_id=102, product_category_id=3, destination_id=101, date="2023-01-02", quantity=10.0)
    ]
    df = spark.createDataFrame(data, schema)

    good = df.filter("order_id IS NOT NULL")
    bad = df.filter("order_id IS NULL")

    assert good.count() == 1
    assert bad.count() == 1
