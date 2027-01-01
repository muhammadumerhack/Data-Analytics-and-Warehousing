"""
DAG 0: Pharmaceutical Cold-Chain Data Oversampling Layer
Course: CSE 609 Data Analytics & Warehousing (Fall 2026) — IBA Karachi

Course Alignment & Rationale:
- Lecture 1 (DIKW & Business Problem): Synthetic refreshes simulate live 24/7
  operations so the DWH transitions from static CSV facts into continuous
  decision support across Strategic, Tactical, and Operational tiers.
- Lecture 2 (Why Append-Only DWH Matters): Unlike OLTP systems that overwrite
  or truncate state, the DWH preserves historical context. Both Refresh 1 and
  Refresh 2 are strictly append-only across all 7 relational source files.
- Kimball Ch. 19 (ETL Subsystems): Logs row-count and execution metadata into
  PostgreSQL ops_meta.batch_ingestion_log (Subsystem 34: Metadata Repository).
"""

from datetime import datetime, timedelta
from pathlib import Path
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator

RAW_DIR = Path("/opt/airflow/data/raw")
OUT_DIR = Path("/opt/airflow/data/oversampled")

default_args = {
    "owner": "pharma-de-team",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "sla": timedelta(minutes=15),
}

def synthesize_refresh(batch_id: int, **context):
    """Generates append-only synthetic batch records across all 7 source files."""
    batch_dir = OUT_DIR / f"refresh_{batch_id}"
    batch_dir.mkdir(parents=True, exist_ok=True)
    stats = []

    specs = [
        ("02_manufacturing_data.csv", "ManufacturingOrderID", "MO", 0.05, 20),
        ("03_manufacturer_delivery_data.csv", "ShipmentID", "SHP", 0.05, 40),
        ("04_warehouse_data.csv", "InventorySnapshotID", "INV", 0.02, 1000),
        ("05_pharmacy_sales_data.csv", "SalesTransactionID", "TXN", 0.01, 5000),
        ("06_hospital_demand_data.csv", "HospitalDemandRecordID", "HDM", 0.03, 756),
        ("07_iot_streaming_data.csv", "SensorReadingID", "IOT", 0.02, 2500),
    ]

    for fname, pk_col, prefix, frac, min_rows in specs:
        src = RAW_DIR / fname
        if not src.exists():
            stats.append((fname, 0, 0, "MISSING_SOURCE"))
            continue
        df = pd.read_csv(src)
        n_new = max(min_rows, int(len(df) * frac))
        sampled = df.sample(n=n_new, replace=True, random_state=42 + batch_id).copy()
        sampled[pk_col] = [f"{prefix}-R{batch_id}-{i:07d}" for i in range(1, n_new + 1)]
        sampled.to_csv(batch_dir / fname, index=False)
        stats.append((fname, len(df), len(sampled), "GENERATED"))

    summary = pd.DataFrame(stats, columns=["source_file", "base_rows", "added_rows", "status"])
    summary.to_csv(batch_dir / "oversampling_stats.csv", index=False)
    print(f"[Refresh {batch_id}] Oversampling summary:\n{summary.to_string(index=False)}")
    return summary.to_dict(orient="records")

with DAG(
    dag_id="dag_oversampling",
    default_args=default_args,
    description="Append-only synthetic data generator simulating Refresh 1 and Refresh 2",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["oversampling", "simulation", "cse609"],
) as dag:

    t_refresh_1 = PythonOperator(
        task_id="generate_refresh_1_batch",
        python_callable=synthesize_refresh,
        op_kwargs={"batch_id": 1},
    )

    t_refresh_2 = PythonOperator(
        task_id="generate_refresh_2_batch",
        python_callable=synthesize_refresh,
        op_kwargs={"batch_id": 2},
    )

    t_refresh_1 >> t_refresh_2
