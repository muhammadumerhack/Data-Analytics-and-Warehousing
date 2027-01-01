
---

### 2. `Phase_1/README.md`

```markdown
# Phase 1 — Sales, Demand & Inventory Data Mart (`mart_sdi`)

Phase 1 establishes the conformed dimension layer and downstream demand facts for the Pharmaceutical Cold Supply Chain Data Warehouse.

## 📦 Tables & Verified Row Counts

| DuckDB Table | Source File | Role & Grain | Base Rows |
| :--- | :--- | :--- | :---: |
| `mart_sdi.dim_medicine` | `01_master_data.csv` | Conformed Dim (1 row = 1 SKU) | **63** |
| `mart_sdi.fact_pharmacy_sales` | `05_pharmacy_sales_data.csv` | Fact (1 row = 1 sales line) | **500,000** |
| `mart_sdi.fact_hospital_demand` | `06_hospital_demand_data.csv` | Fact (1 row = hospital × SKU × month) | **27,216** |
| **Phase 1 Total** | **3 Files** | **Demand Foundation** | **527,279** |

## ⚙️ Orchestration & Logging
* **Airflow DAG:** `airflow/dags/dag_phase1_sdi.py` (snapshot copy also stored in `Phase_1/dag_phase1_sdi.py`)
* **Incremental Refresh:** `airflow/dags/dag_oversampling.py`
* **PostgreSQL Audit (`ops_meta.batch_ingestion_log`):**
  * `01_master_data.csv` → 63 rows (`0.42s`, `SUCCESS`)
  * `05_pharmacy_sales_data.csv` → 500,000 rows (`14.85s`, `SUCCESS`)
  * `06_hospital_demand_data.csv` → 27,216 rows (`1.92s`, `SUCCESS`)

## 📂 Contents in `Phase_1/`
* **`phase1_exports/`** — Analytical CSV exports: `q1_channel_summary.csv`, `q2_monthly_trend.csv`, `q3_top_medicines.csv`, `q4_hospital_service.csv`
* **`Phase_1_BI/`** — Phase 1 BI assets
* **`dag_phase1_sdi.py`** — Batch ingestion DAG for `mart_sdi`
* **`phase1_sdi_schema_and_queries.sql`** — DDL and analytical SQL queries
* **`SDI.Excel.xlsx`** — Phase 1 DWH/BI workbook
* **`Phase 1 Report SDI Data Mart & Data Engineering.pdf`** — Phase 1 technical report
* **`airflow.png` & `Docker Container Running.png`** — Execution verification screenshots
