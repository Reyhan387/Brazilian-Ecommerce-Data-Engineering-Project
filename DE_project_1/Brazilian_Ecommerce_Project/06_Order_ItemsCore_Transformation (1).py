# Databricks notebook source
order_items_df = spark.table("workspace.default.olist_order_items_dataset")

# COMMAND ----------

display(order_items_df)

# COMMAND ----------

order_items_df.count()
order_items_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, sum

order_items_df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in order_items_df.columns
]).show()

# COMMAND ----------

order_items_df.groupBy(
    "order_id",
    "order_item_id"
).count().filter("count>1").show()

# COMMAND ----------

order_items_clean = order_items_df.dropDuplicates()

# COMMAND ----------

from pyspark.sql.functions import to_timestamp

order_items_clean = order_items_clean.withColumn(
    "shipping_limit_date",
    to_timestamp("shipping_limit_date")
)

# COMMAND ----------

order_items_clean.printSchema()

# COMMAND ----------

order_items_clean.write.mode("overwrite").saveAsTable(
    "workspace.default.core_order_items"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.default.core_order_items
# MAGIC LIMIT 10;