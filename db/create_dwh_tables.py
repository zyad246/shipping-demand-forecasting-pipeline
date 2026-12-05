import psycopg2
from config import DB_CONFIG

def load_warehouse_ddl():
    with open("sql/dwh_schema.sql", "r") as f:
        ddl = f.read()

    conn = psycopg2.connect(dbname="warehouse_db", **DB_CONFIG)
    cur = conn.cursor()
    cur.execute(ddl)
    conn.commit()
    cur.close()
    conn.close()
    print("✅ Executed data warehouse schema from sql/dwh_schema.sql")

if __name__ == "__main__":
    load_warehouse_ddl()
