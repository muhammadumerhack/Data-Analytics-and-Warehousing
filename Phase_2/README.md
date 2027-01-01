# Phase 2 — Manufacturing, Delivery & Warehouse Inventory (`mart_inventory`)

Phase 2 models upstream pharmaceutical operations—from manufacturing batches and inbound shipments to warehouse lot-level inventory snapshots—reusing conformed dimensions from `mart_sdi`.

## 📦 Tables & Verified Row Counts

| DuckDB Table | Source File | Role & Grain | Columns | Base Rows |
| :--- | :--- | :--- | :---: | :---: |
| `mart_inventory.fact_manufacturing` | `02_manufacturing_data.csv` | Fact (1 row = 1 production batch) | 39 | **561** |
| `mart_inventory.fact_manufacturer_delivery` | `03_manufacturer_delivery_data.csv` | Fact (1 row = 1 shipment line) | 42 | **999** |
| `mart_inventory.fact_warehouse_inventory` | `04_warehouse_data.csv` | Fact (1 row = 1 lot snapshot) | 41 | **112,184** |
| **Phase 2 Total** | **3 Files** | **Supply & Inventory Layer** | — | **113,744** |

## ⚙️ Orchestration & Logging
* **Airflow DAG:** `airflow/dags/dag_phase2_inventory.py` (snapshot copy also stored in `Phase_2/dag_phase2_inventory.py`)
* **Incremental Refresh:** `airflow/dags/dag_oversampling.py`
* **PostgreSQL Audit (`ops_meta.batch_ingestion_log`):**
  * `02_manufacturing_data.csv` → 561 rows (`0.51s`, `SUCCESS`)
  * `03_manufacturer_delivery_data.csv` → 999 rows (`0.64s`, `SUCCESS`)
  * `04_warehouse_data.csv` → 112,184 rows (`4.38s`, `SUCCESS`)

## 📂 Contents in `Phase_2/`
* **`phase2_exports/`** — Sample exports: `fact_manufacturing_sample.csv`, `fact_manufacturer_delivery_sample.csv`, `fact_warehouse_inventory_sample.csv`
* **`dag_phase2_inventory.py`** — Batch ingestion DAG for `mart_inventory`
* **`pharma_dw.duckdb`** — DuckDB analytical warehouse snapshot
* **`Phase.2.DWH.Excel.xlsx`** — Star schema, append-only plan (`113,744 → 118,386`), `ops_meta` metrics, and SQL queries (`Q5–Q7`)
* **`Phase.2.BI.Excel.xlsx`** — Executive BI dashboard, Refresh Audit Log chart, and KPI contracts
* **`Phase 2 Report Pharmaceutical Cold Supply Chain.pdf`** — Technical & operational report with live `ops_meta` SQL output
* **`Airflow Working.png` & `Airflow Working Postgresql.png`** — Execution verification screenshots
