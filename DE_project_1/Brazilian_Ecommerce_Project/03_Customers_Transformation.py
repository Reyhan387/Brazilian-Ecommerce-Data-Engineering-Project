# Databricks notebook source
customers_df = spark.table("workspace.default.olist_customers_dataset")

# COMMAND ----------

customers_df.show(5)

# COMMAND ----------

customers_df.printSchema()
customers_df.count()

# COMMAND ----------

from pyspark.sql.functions import col, sum

customers_df.select(
    sum(col("customer_id").isNull().cast("int")).alias("customer_id"),
    sum(col("customer_city").isNull().cast("int")).alias("customer_city"),
    sum(col("customer_state").isNull().cast("int")).alias("customer_state")
).show()

# COMMAND ----------

customers_df.groupBy("customer_id").count().filter("count>1").show()


# COMMAND ----------

customers_clean = customers_df.dropDuplicates()

# COMMAND ----------

customers_clean.count()

# COMMAND ----------

customers_clean.write.mode("overwrite").saveAsTable("workspace.default.core_customers")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.default.core_customers
# MAGIC LIMIT 10;

# COMMAND ----------

# DBTITLE 1,Customers Transformation
customers_df = spark.table("workspace.default.olist_customers_dataset")

# COMMAND ----------

customers_df.count()

# COMMAND ----------

customers_df.printSchema()

# COMMAND ----------

customers_df.show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, sum

customers_df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in customers_df.columns
]).show()

# COMMAND ----------

customers_df.groupBy("customer_id").count().filter("count > 1").show()

# COMMAND ----------

customers_clean = customers_df.dropDuplicates()

# COMMAND ----------

customers_clean.count()

# COMMAND ----------

from pyspark.sql.functions import initcap

customers_clean = customers_clean.withColumn(
    "customer_city",
    initcap(col("customer_city"))
)

# COMMAND ----------

customers_clean.select(
    "customer_city",
    "customer_state"
).show(10, truncate=False)

# COMMAND ----------

customers_clean.write.mode("overwrite").saveAsTable("workspace.default.core_customers")