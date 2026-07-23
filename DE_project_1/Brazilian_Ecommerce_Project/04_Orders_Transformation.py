# Databricks notebook source
orders_df = spark.table("workspace.default.olist_orders_dataset")

# COMMAND ----------

orders_df.show(10, truncate=False)

# COMMAND ----------

orders_df.printSchema()
orders_df.count()

# COMMAND ----------

from pyspark.sql.functions import col, sum

orders_df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in orders_df.columns
]).show()

# COMMAND ----------

orders_df.groupBy("order_id").count().filter("count > 1").show()

# COMMAND ----------

orders_clean = orders_df.dropDuplicates()

# COMMAND ----------

orders_clean.count()

# COMMAND ----------

from pyspark.sql.functions import to_timestamp

orders_clean = orders_clean.withColumn(
    "order_purchase_timestamp",
    to_timestamp("order_purchase_timestamp")
)

# COMMAND ----------

orders_df = spark.table("workspace.default.olist_orders_dataset")

# COMMAND ----------

display(orders_df)

# COMMAND ----------

orders_df.show(10, truncate=False)

# COMMAND ----------

orders_df.count()

# COMMAND ----------

orders_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, sum

orders_df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in orders_df.columns
]).show()

# COMMAND ----------

orders_df.groupBy("order_id").count().filter("count > 1").show()

# COMMAND ----------


orders_clean = orders_df.dropDuplicates()

# COMMAND ----------

from pyspark.sql.functions import to_timestamp

orders_clean = orders_clean \
.withColumn("order_purchase_timestamp",
            to_timestamp("order_purchase_timestamp")) \
.withColumn("order_approved_at",
            to_timestamp("order_approved_at")) \
.withColumn("order_delivered_carrier_date",
            to_timestamp("order_delivered_carrier_date")) \
.withColumn("order_delivered_customer_date",
            to_timestamp("order_delivered_customer_date")) \
.withColumn("order_estimated_delivery_date",
            to_timestamp("order_estimated_delivery_date"))

# COMMAND ----------

orders_clean.write.mode("overwrite").saveAsTable("workspace.default.core_orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.default.core_orders
# MAGIC LIMIT 10;