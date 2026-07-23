# Databricks notebook source
customers_df = spark.table("workspace.default.olist_customers_dataset")
customers_df.count()
customers_df.printSchema()

# COMMAND ----------

customers_df.show(5)
len(customers_df.columns)

# COMMAND ----------

customers_df.columns

# COMMAND ----------

print("Rows",customers_df.count())
print("cloumns", len(customers_df.columns))

# COMMAND ----------

customers_df.select("customer_city","customer_state").show(6)

# COMMAND ----------

customers_df.select("customer_state").distinct().show()

# COMMAND ----------

# DBTITLE 1,Data Cleaning
from pyspark.sql.functions import col, sum

customers_df.select(
    sum(col("customer_id").isNull().cast("int")).alias("customer_id_null"),
    sum(col("customer_unique_id").isNull().cast("int")).alias("customer_unique_id_null"),
    sum(col("customer_zip_code_prefix").isNull().cast("int")).alias("zip_null"),
    sum(col("customer_city").isNull().cast("int")).alias("city_null"),
    sum(col("customer_state").isNull().cast("int")).alias("state_null")
).show()

# COMMAND ----------

customers_df.groupBy("customer_id").count().filter("count > 1").show()

# COMMAND ----------

customers_clean = customers_df.dropDuplicates()

# COMMAND ----------

customers_clean.count()

# COMMAND ----------

customers_clean.printSchema()

# COMMAND ----------

customers_clean.write.mode("overwrite").saveAsTable("workspace.default.core_customers")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.default.core_customers
# MAGIC LIMIT 10;