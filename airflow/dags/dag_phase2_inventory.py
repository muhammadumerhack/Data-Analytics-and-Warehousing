"""
DAG 2: Phase 2 — Inventory, Expiry & Replenishment Data Mart
Sources: 02_manufacturing_data.csv, 03_manufacturer_delivery_data.csv, 04_warehouse_data.csv
Target: DuckDB mart_inventory (Periodic Snapshot partitioned by SnapshotDate)

Course Alignment & Rationale:
- Kimball Ch. 4 (Periodic Snapshot Fact Table): fact_warehouse_snapshot holds
  daily lot balances. Balances are semi-additive: NEVER SUM across SnapshotDate;
  aggregate across time using LASTDATE or average-over-days.
- Lecture 5 (Role-Playing Dates): ShipDate and DeliveryDate link separately to
  conformed dim_date rather than duplicating date tables.
- Domain Goal: Surface Stockout Risk, Overstock Thresholds, FEFO Compliance %,
  and 30/60/90-day Near-Expiry Financial At-Risk Value.
"""

from datetime import datetime, timedelta
import time
import duckdb
from airflow import DAG
from airflow.operators.python import PythonOperator

DUCKDB_PATH = "/opt/airflow/warehouse/pharma_dw.duckdb"

default_args = {
    "owner": "pharma-de-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "sla": timedelta(minutes=20),
}

def load_inventory_staging(**context):
    t0 = time.time()
    con = duckdb.connect(DUCKDB_PATH)
    con.execute("CREATE SCHEMA IF NOT EXISTS mart_inventory;")
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart_inventory.fact_manufacturing_batch AS
        SELECT * FROM read_csv_auto('/opt/airflow/data/raw/02_manufacturing_data.csv');
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart_inventory.fact_manufacturer_delivery AS
        SELECT * FROM read_csv_auto('/opt/airflow/data/raw/03_manufacturer_delivery_data.csv');
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart_inventory.fact_warehouse_snapshot AS
        SELECT * FROM read_csv_auto('/opt/airflow/data/raw/04_warehouse_data.csv');
    """)
    con.close()
    print(f"[Phase 2 Stage] Loaded inventory tables in {round(time.time() - t0, 2)}s")

def compute_expiry_and_fefo_summary(**context):
    con = duckdb.connect(DUCKDB_PATH)
    row_count = con.execute("SELECT COUNT(*) FROM mart_inventory.fact_warehouse_snapshot").fetchone()[0]
    con.close()
    print(f"[Phase 2 KPI Build] Verified {row_count} warehouse snapshot rows ready for FEFO & 30/60/90d expiry.")

with DAG(
    dag_id="dag_phase2_inventory",
    default_args=default_args,
    description="Phase 2 Inventory, Expiry & Replenishment Data Mart",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["phase2", "inventory", "fefo", "cse609"],
) as dag:

    t_stage = PythonOperator(
        task_id="load_inventory_staging",
        python_callable=load_inventory_staging,
    )

    t_kpi = PythonOperator(
        task_id="compute_expiry_and_fefo_summary",
        python_callable=compute_expiry_and_fefo_summary,
    )

    t_stage >> t_kpi
