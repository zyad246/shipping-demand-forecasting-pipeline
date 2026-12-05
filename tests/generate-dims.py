import pandas as pd
from pathlib import Path
from datetime import datetime

# Output path
data_path = Path("./tests/data")
data_path.mkdir(parents=True, exist_ok=True)

# --- 1. Customer CSV ---
customers = pd.DataFrame([
    {"customer_id": 1, "customer_name": "Acme Corp", "customer_region": "North", "customer_segment": "Enterprise"},
    {"customer_id": 2, "customer_name": "Globex Inc", "customer_region": "East", "customer_segment": "SMB"},
    {"customer_id": 3, "customer_name": "Initech", "customer_region": "West", "customer_segment": "Enterprise"},
])
customers.to_csv(data_path / "customers.csv", index=False)

# --- 2. Product Category CSV ---
product_categories = pd.DataFrame([
    {"product_category_id": 10, "category_name": "Electronics", "parent_category": None},
    {"product_category_id": 11, "category_name": "Phones", "parent_category": "Electronics"},
    {"product_category_id": 12, "category_name": "Accessories", "parent_category": "Electronics"},
])
product_categories.to_csv(data_path / "product_categories.csv", index=False)

# --- 3. Destination CSV ---
destinations = pd.DataFrame([
    {"destination_id": 101, "country": "USA", "region": "North America", "timezone": "America/New_York"},
    {"destination_id": 102, "country": "Germany", "region": "Europe", "timezone": "Europe/Berlin"},
    {"destination_id": 103, "country": "Egypt", "region": "Africa", "timezone": "Africa/Cairo"},
])
destinations.to_csv(data_path / "destinations.csv", index=False)

# Confirm output
list(data_path.glob("*.csv"))
