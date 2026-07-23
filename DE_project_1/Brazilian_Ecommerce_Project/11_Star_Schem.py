# Databricks notebook source
customers = spark.table("workspace.default.core_customers")
orders = spark.table("workspace.default.core_orders")
order_items = spark.table("workspace.default.core_order_items")
products = spark.table("workspace.default.core_products")

# COMMAND ----------

customer_orders = customers.join(
    orders,
    on="customer_id",
    how="inner"
)
customer_orders.printSchema()

# COMMAND ----------

customer_orders_items = customer_orders.join(
    order_items,
    on="order_id",
    how="inner"
)
customer_orders_items.printSchema()


# COMMAND ----------

sales_df = customer_orders_items.join(
    products,
    on="product_id",
    how="inner"
)
sales_df.printSchema()

# COMMAND ----------

dim_customers = sales_df.select(
    "customer_id",
    "customer_unique_id",
    "customer_city",
    "customer_state"
).dropDuplicates()
display(dim_customers)

# COMMAND ----------

dim_customers.write.mode("overwrite").saveAsTable(
    "workspace.default.dim_customers"
)

# COMMAND ----------

# DBTITLE 1,Star Schema
dim_customers = sales_df.select(
    "customer_id",
    "customer_unique_id",
    "customer_city",
    "customer_state"
).dropDuplicates()

# COMMAND ----------

display(dim_customers)
dim_customers.count()

# COMMAND ----------

dim_customers.write.mode("overwrite").saveAsTable(
    "workspace.default.dim_customers"
)

# COMMAND ----------

# DBTITLE 1,Product Dimension
dim_products = sales_df.select(
    "product_id",
    "product_category_name",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm"
).dropDuplicates()

# COMMAND ----------

display(dim_products)
dim_products.count()

# COMMAND ----------

dim_products.write.mode("overwrite").saveAsTable(
    "workspace.default.dim_products"
)

# COMMAND ----------

# DBTITLE 1,Date Dimension
from pyspark.sql.functions import year, month, dayofmonth

dim_date = sales_df.select(
    "order_purchase_timestamp"
).dropDuplicates()

# COMMAND ----------

dim_date = dim_date.withColumn(
    "Year",
    year("order_purchase_timestamp")
)

dim_date = dim_date.withColumn(
    "Month",
    month("order_purchase_timestamp")
)

dim_date = dim_date.withColumn(
    "Day",
    dayofmonth("order_purchase_timestamp")
)

# COMMAND ----------

display(dim_date)

# COMMAND ----------

dim_date.write.mode("overwrite").saveAsTable(
    "workspace.default.dim_date"
)

# COMMAND ----------

fact_sales = sales_df.select(
    "order_id",
    "customer_id",
    "product_id",
    "price",
    "freight_value",
    "order_purchase_timestamp"
)

# COMMAND ----------

display(fact_sales)

# COMMAND ----------

fact_sales.count()

# COMMAND ----------

fact_sales.write.mode("overwrite").saveAsTable(
    "workspace.default.fact_sales"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES;