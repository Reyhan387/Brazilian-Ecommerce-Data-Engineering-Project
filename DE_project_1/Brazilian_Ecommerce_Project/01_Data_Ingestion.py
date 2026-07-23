# Databricks notebook source
# MAGIC %sql
# MAGIC select*
# MAGIC from workspace.default.olist_customers_dataset
# MAGIC limit 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) as total
# MAGIC from workspace.default.olist_customers_dataset;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE workspace.default.olist_customers_dataset;

# COMMAND ----------

# MAGIC %sql
# MAGIC select customer_id, count(*) as duplicate_count
# MAGIC from workspace.default.olist_customers_dataset
# MAGIC group by customer_id
# MAGIC having count(*) > 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
# MAGIC SUM(CASE WHEN customer_city IS NULL THEN 1 ELSE 0 END) AS null_customer_city,
# MAGIC SUM(CASE WHEN customer_state IS NULL THEN 1 ELSE 0 END) AS null_customer_state
# MAGIC FROM workspace.default.olist_customers_dataset;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_state,
# MAGIC COUNT(*) AS total_customers
# MAGIC FROM workspace.default.olist_customers_dataset
# MAGIC GROUP BY customer_state
# MAGIC ORDER BY total_customers DESC;