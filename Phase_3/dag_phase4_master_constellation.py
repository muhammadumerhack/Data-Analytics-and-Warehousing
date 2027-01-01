"""
DAG 4 (Bonus): Enterprise Fact Constellation Master Orchestrator
Coordinates Phases 1, 2, and 3 into a unified 360-degree Inventory Intelligence Platform.

Course Alignment & Rationale:
- Lecture 4 (Fact Constellation vs. Enterprise Galaxy): Unifies sales, demand,
  warehouse inventory, manufacturing, delivery, and IoT telemetry via conformed
  dimensions (Dim_Medicine, Dim_Date, Dim_Warehouse) — NEVER raw fact-to-fact joins.
- Kimball Ch. 4 & Lecture 5 (Multipass Drill-Across): Aggregates each fact to
  the common MedicineID + MonthKey grain before aligning metrics in Phase 4 SQL.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python import PythonOperator
import duckdb

DUCKDB_PATH = "/opt/airflow/warehouse/pharma_dw.duckdb"

default_args = {
    "owner": "pharma-de-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "sla": timedelta(minutes=45),
}

def verify_constellation_health(**context):
    con = duckdb.connect(DUCKDB_PATH)
    checks = {}
    for tbl in [
        "mart_sdi.fact_pharmacy_sales",
        "mart_sdi.fact_hospital_demand",
        "mart_inventory.fact_warehouse_snapshot",
        "mart_cold_chain.fact_iot_telemetry",
    ]:
        try:
            checks[tbl] = con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
        except Exception as e:
            checks[tbl] = f"ERROR: {e}"
    con.close()
    print("[Phase 4 Constellation Health]", checks)
    return checks

with DAG(
    dag_id="dag_phase4_master_constellation",
    default_args=default_args,
    description="Master DAG orchestrating Phases 1-3 into the Enterprise Fact Constellation",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["phase4", "bonus", "constellation", "master", "cse609"],
) as dag:

    trigger_p1 = TriggerDagRunOperator(
        task_id="trigger_phase1_sdi",
        trigger_dag_id="dag_phase1_sdi",
        wait_for_completion=True,
    )

    trigger_p2 = TriggerDagRunOperator(
        task_id="trigger_phase2_inventory",
        trigger_dag_id="dag_phase2_inventory",
        wait_for_completion=True,
    )

    trigger_p3 = TriggerDagRunOperator(
        task_id="trigger_phase3_cold_chain",
        trigger_dag_id="dag_phase3_cold_chain",
        wait_for_completion=True,
    )

    t_verify = PythonOperator(
        task_id="verify_constellation_health",
        python_callable=verify_constellation_health,
    )

    [trigger_p1, trigger_p2, trigger_p3] >> t_verify
