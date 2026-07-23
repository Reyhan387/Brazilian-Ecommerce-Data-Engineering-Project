# Databricks notebook source
products_df = spark.table("workspace.default.olist_products_dataset")

# COMMAND ----------

display(products_df)

# COMMAND ----------

products_df.count()

# COMMAND ----------

products_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, sum

products_df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in products_df.columns
]).show()

# COMMAND ----------

products_df.groupBy("product_id").count().filter("count > 1").show()

# COMMAND ----------

products_clean = products_df.dropDuplicates()

# COMMAND ----------

products_clean.count()

# COMMAND ----------

products_clean.write.mode("overwrite").saveAsTable(
    "workspace.default.core_products"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.default.core_products
# MAGIC LIMIT 10;