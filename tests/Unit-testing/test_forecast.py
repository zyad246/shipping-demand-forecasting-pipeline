from pyspark.sql import Row
from pyspark.sql.functions import avg
from chispa import assert_df_equality

def test_forecast_aggregation(spark):
    df = spark.createDataFrame([
        Row(customer_id=1, product_category_id=2, destination_id=3, quantity=10.0),
        Row(customer_id=1, product_category_id=2, destination_id=3, quantity=20.0),
    ])
    result = df.groupBy("customer_id", "product_category_id", "destination_id")                .agg(avg("quantity").alias("forecast_quantity"))

    forecast = result.collect()[0]["forecast_quantity"]
    assert forecast == 15.0
