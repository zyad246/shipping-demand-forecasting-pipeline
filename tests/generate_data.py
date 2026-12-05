# producers/generate_synthetic_orders.py

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import os

np.random.seed(42)

def generate_orders(num_records=100, output_dir="data"):
    os.makedirs(output_dir, exist_ok=True)

    customer_ids = [1, 2, 3]
    categories = [10, 11, 12]
    destinations = [100, 101, 102]
    sources = ["api_import", "mobile_app", "website"]

    today = datetime.today()

    data = []
    for i in range(num_records):
        record = {
            "order_id": np.random.randint(1000000, 9999999),
            "customer_id": np.random.choice(customer_ids),
            "product_category_id": np.random.choice(categories),
            "destination_id": np.random.choice(destinations),
            "date": (today - timedelta(days=np.random.randint(0, 365))).strftime("%Y-%m-%d"),
            "quantity": round(np.random.uniform(5.0, 50.0), 2),
            "data_source": np.random.choice(sources)
        }
        data.append(record)

    df = pd.DataFrame(data)
    df["ingest_time"] = datetime.now().isoformat()

    csv_path = os.path.join(output_dir, "orders_sample.csv")
    parquet_path = os.path.join(output_dir, "orders_snapshot.parquet")

    df.to_csv(csv_path, index=False)
    df.to_parquet(parquet_path, index=False)

    print(f"✅ Generated {num_records} synthetic records:")
    print(f"📄 CSV: {csv_path}")
    print(f"🗂️  Parquet: {parquet_path}")

if __name__ == "__main__":
    generate_orders()
