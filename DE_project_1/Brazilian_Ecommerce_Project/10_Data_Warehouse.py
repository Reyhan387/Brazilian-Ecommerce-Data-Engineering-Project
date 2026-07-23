# Databricks notebook source
customers = spark.table("workspace.default.core_customers")

orders = spark.table("workspace.default.core_orders")

order_items = spark.table("workspace.default.core_order_items")

products = spark.table("workspace.default.core_products")

# COMMAND ----------

print("Customers:", customers.count())

print("Orders:", orders.count())

print("Order Items:", order_items.count())

print("Products:", products.count())

# COMMAND ----------

customer_orders = customers.join(
    orders,
    on="customer_id",
    how="inner"
)

# COMMAND ----------

display(customer_orders)

# COMMAND ----------

customer_orders.count()
customer_orders.columns

# COMMAND ----------

customer_orders_items = customer_orders.join(
    order_items,
    on="order_id",
    how="inner"
)

# COMMAND ----------

display(customer_orders_items)

# COMMAND ----------

customer_orders_items.count()
customer_orders_items.columns

# COMMAND ----------

sales_df = customer_orders_items.join(
    products,
    on="product_id",
    how="inner"
)

# COMMAND ----------

display(sales_df)

# COMMAND ----------

sales_df.count()

# COMMAND ----------

sales_df.printSchema()