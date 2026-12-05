# db/create_staging_db.py

import psycopg2
from config import DB_CONFIG

def create_database():
    conn = psycopg2.connect(dbname="warehouse", **DB_CONFIG)
    conn.autocommit = True
    cur = conn.cursor()

    cur.execute("SELECT 1 FROM pg_database WHERE datname='orders_staging'")
    exists = cur.fetchone()

    if not exists:
        print("📦 Creating 'orders_staging' database...")
        cur.execute("CREATE DATABASE orders_staging;")
    else:
        print("✅ Database 'orders_staging' already exists.")

    cur.close()
    conn.close()

if __name__ == "__main__":
    create_database()
