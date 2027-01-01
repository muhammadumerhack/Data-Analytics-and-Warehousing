from datetime import datetime, timedelta
from pathlib import Path
import duckdb
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator

RAW_DIR = Path("/opt/airflow/data/raw")
DB_PATH = Path("/opt/airflow/warehouse/pharma_dw.duckdb")

default_args = {
    "owner": "pharma-de-team",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}


def extract_and_validate_inventory():
    files = {
        "manufacturing": RAW_DIR / "02_manufacturing_data.csv",
        "delivery": RAW_DIR / "03_manufacturer_delivery_data.csv",
        "warehouse": RAW_DIR / "04_warehouse_data.csv",
    }
    for name, path in files.items():
        if not path.exists():
            raise FileNotFoundError(f"Missing Phase 2 source file: {path}")
        df = pd.read_csv(path, nrows=5)
        print(f"[OK] {name}: found {path.name} ({len(df.columns)} columns)")


def load_inventory_duckdb_mart():
    con = duckdb.connect(str(DB_PATH))
    con.execute("CREATE SCHEMA IF NOT EXISTS mart_inventory;")

    # Load Manufacturing Batches
    con.execute(f"""
        CREATE OR REPLACE TABLE mart_inventory.fact_manufacturing AS
        SELECT * FROM read_csv_auto('{RAW_DIR / "02_manufacturing_data.csv"}');
    """)

    # Load Manufacturer Deliveries
    con.execute(f"""
        CREATE OR REPLACE TABLE mart_inventory.fact_manufacturer_delivery AS
        SELECT * FROM read_csv_auto('{RAW_DIR / "03_manufacturer_delivery_data.csv"}');
    """)

    # Load Warehouse Inventory Snapshots
    con.execute(f"""
        CREATE OR REPLACE TABLE mart_inventory.fact_warehouse_inventory AS
        SELECT * FROM read_csv_auto('{RAW_DIR / "04_warehouse_data.csv"}');
    """)
    con.close()
    print("[OK] Loaded mart_inventory tables into pharma_dw.duckdb")


def run_inventory_audit_checks():
    con = duckdb.connect(str(DB_PATH))
    tables = [
        "fact_manufacturing",
        "fact_manufacturer_delivery",
        "fact_warehouse_inventory",
    ]
    for t in tables:
        cnt = con.execute(f"SELECT COUNT(*) FROM mart_inventory.{t}").fetchone()[0]
        print(f"mart_inventory.{t}: {cnt:,} rows")
    con.close()


with DAG(
    dag_id="dag_phase2_inventory",
    default_args=default_args,
    description="Phase 2: Manufacturing, Delivery & Warehouse Inventory Mart",
    schedule_interval=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["phase2", "inventory", "duckdb"],
) as dag:
    t1 = PythonOperator(
        task_id="extract_and_validate_inventory",
        python_callable=extract_and_validate_inventory,
    )
    t2 = PythonOperator(
        task_id="load_inventory_duckdb_mart",
        python_callable=load_inventory_duckdb_mart,
    )
    t3 = PythonOperator(
        task_id="run_inventory_audit_checks",
        python_callable=run_inventory_audit_checks,
    )

    t1 >> t2 >> t3
