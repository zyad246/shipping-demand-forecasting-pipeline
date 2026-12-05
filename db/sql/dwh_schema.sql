-- Dimension Tables

CREATE TABLE IF NOT EXISTS dim_customer (
  customer_id INT PRIMARY KEY,
  customer_name TEXT,
  customer_region TEXT,
  customer_segment TEXT,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dim_product_category (
  product_category_id INT PRIMARY KEY,
  category_name TEXT,
  parent_category TEXT
);

CREATE TABLE IF NOT EXISTS dim_destination (
  destination_id INT PRIMARY KEY,
  country TEXT,
  region TEXT,
  timezone TEXT
);

CREATE TABLE IF NOT EXISTS dim_date (
  date_id INT PRIMARY KEY,
  full_date DATE,
  day INT,
  month INT,
  quarter INT,
  year INT,
  is_month_end BOOLEAN
);

-- Fact Tables

CREATE TABLE IF NOT EXISTS fact_order (
  order_id BIGINT PRIMARY KEY,
  customer_id INT REFERENCES dim_customer(customer_id),
  product_category_id INT REFERENCES dim_product_category(product_category_id),
  destination_id INT REFERENCES dim_destination(destination_id),
  date_id INT REFERENCES dim_date(date_id),
  quantity FLOAT,
  data_source TEXT,
  ingest_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fact_forecast (
  forecast_id BIGINT PRIMARY KEY,
  customer_id INT REFERENCES dim_customer(customer_id),
  product_category_id INT REFERENCES dim_product_category(product_category_id),
  destination_id INT REFERENCES dim_destination(destination_id),
  date_id INT REFERENCES dim_date(date_id),
  forecast_quantity FLOAT,
  forecast_generated_at TIMESTAMP
);
