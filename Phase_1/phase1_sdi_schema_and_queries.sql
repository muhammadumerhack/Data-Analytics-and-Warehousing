-- =====================================================================
-- PHASE 1: Sales & Demand Intelligence (SDI) Data Mart (DuckDB)
-- Course: CSE 609 Data Analytics & Warehousing (Fall 2026) — IBA
-- Grain:
--   1. fact_pharmacy_sales  : 1 row = 1 retail/hospital/e-comm sale line
--   2. fact_hospital_demand : 1 row = 1 hospital x medicine x month
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS mart_sdi;

-- Conformed Dimensions (from Schemas.zip & 01_master_data.csv)
CREATE TABLE IF NOT EXISTS mart_sdi.dim_medicine AS
SELECT * FROM read_csv_auto('../data/raw/01_master_data.csv');

-- Fact Tables
CREATE TABLE IF NOT EXISTS mart_sdi.fact_pharmacy_sales AS
SELECT * FROM read_csv_auto('../data/raw/05_pharmacy_sales_data.csv')
WHERE MedicineID IS NOT NULL;

CREATE TABLE IF NOT EXISTS mart_sdi.fact_hospital_demand AS
SELECT * FROM read_csv_auto('../data/raw/06_hospital_demand_data.csv')
WHERE MedicineID IS NOT NULL;

-- Analytical Query 1: Channel Revenue Split (Retail vs. Hospital vs. E-Commerce)
-- Uses ratio-of-sums pattern (Kimball Ch. 3) rather than averaging row margins.
SELECT
    SalesChannel,
    COUNT(*) AS total_transactions,
    ROUND(SUM(Revenue), 2) AS total_revenue,
    ROUND(SUM(GrossProfit) * 100.0 / NULLIF(SUM(Revenue), 0), 2) AS gross_margin_pct
FROM mart_sdi.fact_pharmacy_sales
GROUP BY SalesChannel
ORDER BY total_revenue DESC;

-- Analytical Query 2: Hospital Forecast vs. Actual Consumption & Unfulfilled Demand
SELECT
    d.MedicineID,
    m.MedicineName,
    m.TherapeuticClass,
    SUM(d.ForecastDemandQty) AS total_forecast_qty,
    SUM(d.ActualConsumptionQty) AS total_actual_qty,
    SUM(d.UnfulfilledDemandQty) AS total_unfulfilled_qty,
    ROUND(SUM(d.ActualConsumptionQty) * 100.0 / NULLIF(SUM(d.ForecastDemandQty), 0), 2) AS consumption_vs_forecast_pct
FROM mart_sdi.fact_hospital_demand d
JOIN mart_sdi.dim_medicine m ON d.MedicineID = m.MedicineID
GROUP BY d.MedicineID, m.MedicineName, m.TherapeuticClass
ORDER BY total_unfulfilled_qty DESC
LIMIT 15;

-- Analytical Query 3: Top 10 Fast-Moving vs. Slow-Moving Cold Chain Medicines
SELECT
    m.MedicineID,
    m.MedicineName,
    m.TherapeuticClass,
    SUM(s.QuantitySold) AS units_sold,
    ROUND(SUM(s.Revenue), 2) AS total_revenue
FROM mart_sdi.fact_pharmacy_sales s
JOIN mart_sdi.dim_medicine m ON s.MedicineID = m.MedicineID
GROUP BY m.MedicineID, m.MedicineName, m.TherapeuticClass
ORDER BY units_sold DESC
LIMIT 10;