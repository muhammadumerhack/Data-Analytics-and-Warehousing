# Phase 3 — Cold Chain Traceability, IoT Streaming & Bonus Unified Control Tower (`mart_cold_chain`)

Phase 3 completes the enterprise warehouse by ingesting high-frequency IoT temperature and humidity telemetry (`07_iot_streaming_data.csv`) on a 5-minute micro-batch schedule, and adds the **Bonus Unified Control Tower** combining all three marts (`mart_sdi` + `mart_inventory` + `mart_cold_chain`).

## 📦 Table & Verified Metrics

* **Table:** `mart_cold_chain.fact_iot_telemetry` (**293,425 rows**, **30 columns**, PK: `SensorReadingID`)
* **Airflow DAGs (`airflow/dags/`):**
  * `dag_phase3_cold_chain.py` (schedule: `*/5 * * * *`, DLQ malformed counter + EPS throughput logging)
  * `dag_phase4_master_constellation.py` (master constellation orchestration / verification)
  * `dag_oversampling.py` (append-only incremental refresh simulation)
* **PostgreSQL Audit:** `ops_meta.stream_ingestion_log` (`events_processed: 293,425`, `dropped_malformed: 0`, `status: SUCCESS`)

### Live Streaming Observability (`phase3_exports/p3_stream_observability.csv`)

| SourceStream | Readings | Avg Latency (s) | Max Latency (s) | Late Arrivals | Threshold Breaches |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `mqtt/pharma/warehouse/environment` | 210,432 | 58.97 | 2,400 | 2,495 | 780 (0.37%) |
| `mqtt/pharma/transport/telemetry` | 82,993 | 121.16 | 3,600 | 2,137 | 320 (0.39%) |
| **Total / Weighted** | **293,425** | **76.56** | **3,600** | **4,632 (1.58%)** | **1,100 (0.37%)** |

### Thermal Exposure Spread (`phase3_exports/p3_alert_severity.csv`)

| AlertSeverity | Readings | Min Temp (°C) | Avg Temp (°C) | Max Temp (°C) | Temp Breaches | Humidity Breaches |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| Normal | 292,325 | 3.40 | 15.03 | 23.50 | 0 | 0 |
| Warning | 729 | 0.51 | 12.83 | 27.99 | 576 | 90 |
| Critical | 371 | 4.00 | 20.65 | 30.27 | 204 | 47 |

### Key Finding — Top 3 Cold-Room Breach Hotspots
1. **`WH001-COLD-01`** — 51 temp breaches (**0.58%**)
2. **`WH002-COLD-01`** — 48 temp breaches (**0.55%**)
3. **`WH004-COLD-02`** — 43 temp breaches (**0.49%**)

## 📂 Contents in `Phase_3/`
* **`phase3_exports/`** — Live DuckDB CSV exports: `p3_alert_severity.csv`, `p3_stream_observability.csv`, `p3_warehouse_breaches.csv`
* **`dag_phase3_cold_chain.py`** — IoT micro-batch ingestion DAG (snapshot)
* **`dag_phase4_master_constellation.py`** — Master constellation orchestration DAG (snapshot)
* **`Phase.3.DWH.Excel.xlsx`** — 30-column schema, live stream observability, alert severity spread, top 15 hotspots, `ops_meta` log, and SQL queries
* **`Phase.3.BI.Excel-v2.xlsx`** — Phase 3 BI dashboard with latency, breach-rate, hotspot, and thermal spread charts
* **`Phase.3.Bonus.Unified.ControlTower.xlsx`** — Bonus workbook unifying all 3 marts (**934,448 base records**), `mart_unified` SQL views, and prioritized action queue
* **`Phase 3 Report — Cold Chain Traceability.pdf`** — 5-page final report covering architecture, streaming observability, thermal spread, hotspots, and Bonus Control Tower
