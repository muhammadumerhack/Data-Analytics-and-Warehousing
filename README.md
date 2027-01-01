# Pharmaceutical Cold Supply Chain — Data Warehouse & BI Pipeline

An end-to-end **Data Engineering, Data Warehousing, and Business Intelligence** platform tracking pharmaceutical products from manufacturing and inbound logistics through warehouse storage, IoT cold-chain telemetry, and pharmacy/hospital demand.

**Program:** MS Data Science, IBA Karachi — CSE 609 (Data Analytics & Warehousing)  
**Instructor:** Dr. Tariq Mahmood  
**Group Members:**
* **Muhammad Umer Farooqi** (22257)
* **Muhammad Areeb Younus** (33934)
* **Hussain Farooqi** (33941)

---

## 🏗️ Architecture & Tech Stack

| Layer | Technology | Role |
| :--- | :--- | :--- |
| **Orchestration** | Apache Airflow (`airflow/dags/`) | Automated batch, oversampling, and micro-batch DAG execution |
| **Analytical DWH** | DuckDB (`warehouse/pharma_dw.duckdb`) | Columnar star/constellation schema across 3 marts |
| **Operational Metadata** | PostgreSQL (`pharma_ods.ops_meta`) | Ingestion audit logs, durations, row counts, and status |
| **BI & Reporting** | Excel / PDF Reports | Executive KPIs, breach rankings, and Unified Control Tower |
| **Containerization** | Docker Compose (`docker-compose.yml`) | Reproducible Airflow + PostgreSQL environment |

---

## 📊 Enterprise Data Scale (Verified Baseline)

Across all three phases, the unified fact-constellation manages **934,448 base records** across 7 source files (raw CSVs in `data/` are excluded from Git via `.gitignore`):

| Phase | Data Mart | Primary Tables | Base Rows | Airflow DAG (`airflow/dags/`) |
| :--- | :--- | :--- | :---: | :--- |
| **Phase 1** | `mart_sdi` | `dim_medicine`, `fact_pharmacy_sales`, `fact_hospital_demand` | **527,279** | `dag_phase1_sdi.py` |
| **Phase 2** | `mart_inventory` | `fact_manufacturing`, `fact_manufacturer_delivery`, `fact_warehouse_inventory` | **113,744** | `dag_phase2_inventory.py` |
| **Phase 3** | `mart_cold_chain` | `fact_iot_telemetry` | **293,425** | `dag_phase3_cold_chain.py` |
| **Bonus / Unified** | `mart_unified` | Cross-mart views (`vw_stream_health_sla`, `vw_warehouse_breach_risk`) | **934,448** | `dag_phase4_master_constellation.py` |
| **Data Refresh** | All Marts | Append-only incremental oversampling | — | `dag_oversampling.py` |

---

## 📁 Repository Structure

```text
Data-Analytics-and-Warehousing/
├── airflow/
│   └── dags/
│       ├── dag_oversampling.py                 # Incremental append-only refresh DAG
│       ├── dag_phase1_sdi.py                   # Phase 1: Sales, Demand & Inventory (Batch)
│       ├── dag_phase2_inventory.py             # Phase 2: Manufacturing, Delivery & Warehouse (Batch)
│       ├── dag_phase3_cold_chain.py            # Phase 3: IoT Telemetry Micro-Batch (*/5 min)
│       └── dag_phase4_master_constellation.py  # Bonus: Master constellation orchestration DAG
├── data/                                       # Raw & staging data (excluded from Git)
├── Phase_1/
│   ├── phase1_exports/                         # q1–q4 analytical CSV exports
│   ├── Phase_1_BI/
│   ├── airflow.png
│   ├── dag_phase1_sdi.py
│   ├── Docker Container Running.png
│   ├── Phase 1 Report SDI Data Mart & Data Engineering.pdf
│   ├── phase1_sdi_schema_and_queries.sql
│   ├── README.md
│   └── SDI.Excel.xlsx
├── Phase_1_BI/                                 # Standalone Phase 1 BI workspace
├── Phase_2/
│   ├── phase2_exports/                         # Sample CSV exports
│   ├── Airflow Working Postgresql.png
│   ├── Airflow Working.png
│   ├── dag_phase2_inventory.py
│   ├── pharma_dw.duckdb
│   ├── Phase 2 Report Pharmaceutical Cold Supply Chain.pdf
│   ├── Phase.2.BI.Excel.xlsx
│   ├── Phase.2.DWH.Excel.xlsx
│   └── README.md
├── Phase_3/
│   ├── phase3_exports/                         # p3_alert_severity, stream_observability, warehouse_breaches
│   ├── dag_phase3_cold_chain.py
│   ├── dag_phase4_master_constellation.py
│   ├── Phase 3 Report — Cold Chain Traceability.pdf
│   ├── Phase.3.BI.Excel-v2.xlsx
│   ├── Phase.3.Bonus.Unified.ControlTower.xlsx
│   ├── Phase.3.DWH.Excel.xlsx
│   └── README.md
├── Shared_DE_Layer/                            # Shared DE utilities & common metadata logic
├── src/                                        # Source Python scripts & helpers
├── warehouse/
│   └── pharma_dw
