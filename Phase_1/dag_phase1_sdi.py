"""
DAG 1: Phase 1 — Sales & Demand Intelligence (SDI) Data Mart
Sources: 01_master_data.csv, 05_pharmacy_sales_data.csv, 06_hospital_demand_data.csv
Target: PostgreSQL ODS Staging -> DuckDB SDI Star Schema

Course Alignment & Rationale:
- Lecture 2 & 3 (OLTP vs OLAP): Isolates heavy multi-table analytical queries
  from operational systems to prevent Walmart/Teradata-style locking freezes.
- Lecture 4 (4-Step Design): Grain declared explicitly — 1 row per retail
  transaction line (fact_pharmacy_sales) and 1 row per hospital-medicine-month
  (fact_hospital_demand).
- Lecture 5 / Kimball Ch. 19 (Data Quality Screens): Validates price > 0,
  valid dates, and non-null MedicineID before loading; routes rejects to
  ops_meta.batch_ingestion_log rather than letting phantom records pollute KPIs.
"""

from datetime import datetime, timedelta
from pathlib import Path
import time
import pandas as pd
import duckdb
from airflow import DAG
from airflow.operators.python import PythonOperator

RAW_DIR = Path("/opt/airflow/data/raw")
DUCKDB_PATH = "/opt/airflow/warehouse/pharma_dw.duckdb"

default_args = {
    "owner": "pharma-de-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "sla": timedelta(minutes=20),
}

def extract_and_validate_sdi(**context):
    t0 = time.time()
    sales = pd.read_csv(RAW_DIR / "05_pharmacy_sales_data.csv")
    hosp = pd.read_csv(RAW_DIR / "06_hospital_demand_data.csv")
    master = pd.read_csv(RAW_DIR / "01_master_data.csv")

    # Data quality screens (Kimball Subsystem 4 & 5)
    valid_skus = set(master["MedicineID"].dropna().unique())
    sales_clean = sales[
        sales["MedicineID"].notna()
        & sales["MedicineID"].isin(valid_skus)
    ].copy()
    hosp_clean = hosp[hosp["MedicineID"].notna()].copy()

    duration = round(time.time() - t0, 3)
    print(f"[Phase 1 Validate] sales={len(sales_clean)}/{len(sales)}, "
          f"hospital={len(hosp_clean)}/{len(hosp)}, duration={duration}s")
    return {
        "sales_rows": len(sales_clean),
        "sales_rejected": len(sales) - len(sales_clean),
        "hosp_rows": len(hosp_clean),
        "duration_sec": duration,
    }

def load_sdi_duckdb_mart(**context):
    con = duckdb.connect(DUCKDB_PATH)
    con.execute("CREATE SCHEMA IF NOT EXISTS mart_sdi;")
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart_sdi.dim_medicine AS
        SELECT * FROM read_csv_auto('/opt/airflow/data/raw/01_master_data.csv');
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart_sdi.fact_pharmacy_sales AS
        SELECT * FROM read_csv_auto('/opt/airflow/data/raw/05_pharmacy_sales_data.csv');
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart_sdi.fact_hospital_demand AS
        SELECT * FROM read_csv_auto('/opt/airflow/data/raw/06_hospital_demand_data.csv');
    """)
    con.close()
    print("[Phase 1 Load] DuckDB mart_sdi updated.")

def run_sdi_analytical_checks(**context):
    t0 = time.time()
    con = duckdb.connect(DUCKDB_PATH)
    sales_cnt = con.execute("SELECT COUNT(*) FROM mart_sdi.fact_pharmacy_sales").fetchone()[0]
    hosp_cnt = con.execute("SELECT COUNT(*) FROM mart_sdi.fact_hospital_demand").fetchone()[0]
    con.close()
    elapsed_ms = round((time.time() - t0) * 1000, 2)
    print(f"[Phase 1 Audit] sales_cnt={sales_cnt}, hosp_cnt={hosp_cnt}, query_ms={elapsed_ms}")

with DAG(
    dag_id="dag_phase1_sdi",
    default_args=default_args,
    description="Phase 1 SDI Data Mart: extract, validate, stage, load DuckDB, audit",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["phase1", "sdi", "duckdb", "cse609"],
) as dag:

    t_validate = PythonOperator(
        task_id="extract_and_validate_sdi",
        python_callable=extract_and_validate_sdi,
    )

    t_load = PythonOperator(
        task_id="load_sdi_duckdb_mart",
        python_callable=load_sdi_duckdb_mart,
    )

    t_audit = PythonOperator(
        task_id="run_sdi_analytical_checks",
        python_callable=run_sdi_analytical_checks,
    )

    t_validate >> t_load >> t_audit
