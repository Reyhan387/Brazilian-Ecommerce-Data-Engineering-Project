-- Databricks notebook source


-- COMMAND ----------

SELECT
    ROUND(SUM(freight_value),2) AS Total_Freight
FROM fact_sales;

-- COMMAND ----------

SELECT
COUNT(DISTINCT order_id) AS Total_Orders
FROM fact_sales;

-- COMMAND ----------

SELECT
COUNT(DISTINCT customer_id) AS Total_Customers
FROM dim_customers;

-- COMMAND ----------

SELECT
product_id,
MAX(price) AS Highest_Price
FROM fact_sales
GROUP BY product_id
ORDER BY Highest_Price DESC
LIMIT 10;

-- COMMAND ----------

SELECT
customer_state,
COUNT(*) AS Customers
FROM dim_customers
GROUP BY customer_state
ORDER BY Customers DESC;

-- COMMAND ----------

SELECT
d.Year,
d.Month,
ROUND(SUM(f.price),2) AS Revenue
FROM fact_sales f
JOIN dim_date d
ON f.order_purchase_timestamp = d.order_purchase_timestamp
GROUP BY d.Year,d.Month
ORDER BY d.Year,d.Month;