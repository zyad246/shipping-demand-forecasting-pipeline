import psycopg2
from config import DB_CONFIG

def create_staging_table():
    ddl = """
    CREATE TABLE IF NOT EXISTS raw_orders (
        id SERIAL PRIMARY KEY,
        payload JSONB NOT NULL,
        received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    conn = psycopg2.connect(dbname="staging_db", **DB_CONFIG)
    cur = conn.cursor()
    cur.execute(ddl)
    conn.commit()
    cur.close()
    conn.close()
    print("✅ Created table 'raw_orders' in staging database.")

if __name__ == "__main__":
    create_staging_table()
