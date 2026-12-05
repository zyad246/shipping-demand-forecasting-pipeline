from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

with DAG(
    dag_id='full_batch_pipeline',
    start_date=days_ago(1),
    schedule_interval=None,
    catchup=False,
    description='End-to-end batch pipeline from producers to DWH'
) as dag:

    # ---------------------
    # 🔽 Data Producers
    # ---------------------
    csv_producer = BashOperator(
        task_id='csv_producer',
        bash_command='python kafka/csv_producer.py'
    )

    parquet_producer = BashOperator(
        task_id='parquet_producer',
        bash_command='python kafka/parquet_producer.py'
    )

    api_producer = BashOperator(
        task_id='api_producer',
        bash_command='python kafka/api_producer.py'
    )

    # ---------------------
    # 🔍 Spark validation (raw -> good/bad orders)
    # ---------------------
    spark_validate_orders = BashOperator(
        task_id='spark_validate_orders',
        bash_command='/opt/spark/bin/spark-submit --master spark://spark-master:7077 spark_jobs/validate_orders_streaming.py'
    )

    # ---------------------
    # 🗃 Stage orders JSON to Postgres (from good-orders)
    # ---------------------
    spark_stage_orders = BashOperator(
        task_id='spark_stage_orders',
        bash_command='/opt/spark/bin/spark-submit --master spark://spark-master:7077 spark_jobs/stage_orders_json.py'
    )

    # ---------------------
    # 🧱 Load Dimensions (in parallel)
    # ---------------------
    load_dim_customer = BashOperator(
        task_id='load_dim_customer',
        bash_command='/opt/spark/bin/spark-submit --master spark://spark-master:7077 spark_jobs/load_dims_from_kafka.py --dim customer'
    )

    load_dim_product = BashOperator(
        task_id='load_dim_product_category',
        bash_command='/opt/spark/bin/spark-submit --master spark://spark-master:7077 spark_jobs/load_dims_from_kafka.py --dim product'
    )

    load_dim_destination = BashOperator(
        task_id='load_dim_destination',
        bash_command='/opt/spark/bin/spark-submit --master spark://spark-master:7077 spark_jobs/load_dims_from_kafka.py --dim destination'
    )

    # ---------------------
    # 🕓 Load Fact + Date dimension
    # ---------------------
    load_fact_and_date = BashOperator(
        task_id='load_fact_and_date',
        bash_command='/opt/spark/bin/spark-submit --master spark://spark-master:7077 spark_jobs/load_dwh_from_kafka.py'
    )

    load_fact_forecast = BashOperator(
        task_id='load_to_forecast',
        bash_command='/opt/spark/bin/spark-submit --master spark://spark-master:7077 spark_jobs/load_fact_forecast.py'
    )

    # ---------------------
    # ✅ Final Completion Marker
    # ---------------------
    dwh_complete = BashOperator(
        task_id='load_to_dwh_complete',
        bash_command='echo "✅ Data Warehouse Load Complete."'
    )

    # ---------------------
    # 🔁 Join for final tasks
    # ---------------------
    join_dims_and_fact = EmptyOperator(task_id='join_dims_and_fact')

    # ---------------------
    # DAG Dependencies
    # ---------------------
    [csv_producer, parquet_producer, api_producer] >> spark_validate_orders
    spark_validate_orders >> spark_stage_orders

    spark_stage_orders >> [load_dim_customer, load_dim_product, load_dim_destination, load_fact_and_date]

    [load_dim_customer, load_dim_product, load_dim_destination, load_fact_and_date] >> join_dims_and_fact

    join_dims_and_fact >> [load_fact_forecast, dwh_complete]
