from pyspark.sql import Row
from chispa import assert_df_equality

def test_date_id_computation(spark):
    df = spark.createDataFrame([
        Row(date="2023-01-15")
    ])

    df_parsed = df.withColumn("parsed_date", to_date("date"))         .withColumn("year", year("parsed_date"))         .withColumn("month", month("parsed_date"))         .withColumn("day", dayofmonth("parsed_date"))         .withColumn("date_id", expr("year * 10000 + month * 100 + day"))

    result = df_parsed.select("date_id").collect()[0]["date_id"]
    assert result == 20230115
