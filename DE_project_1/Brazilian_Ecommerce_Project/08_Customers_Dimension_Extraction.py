# Databricks notebook source
dim_customers = sales_df.select(
    "customer_id",
    "customer_unique_id",
    "customer_city",
    "customer_state"
).dropDuplicates()

# COMMAND ----------

display(dim_customers)