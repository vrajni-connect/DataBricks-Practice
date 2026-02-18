# Databricks notebook source
dbutils.fs.head('dbfs:/user/rajnikant.vanpratiwar@mindtree.com/dbacademy/developer-foundations-capstone/raw/orders/stream/order_0612a18b-0cc7-43ea-9f5b-155aad967cb9_2020-01-01.json')

# COMMAND ----------

# MAGIC %sql
# MAGIC describe line_items;

# COMMAND ----------

dbutils.fs.rm('/user/hive/warehouse/dbacademy_rajnikant_vanpratiwar_mindtree_com_db.db/line_items')

# COMMAND ----------

!pip install pyspark.pandas

# COMMAND ----------

from pyspark.pandas import read_csv

# COMMAND ----------



# COMMAND ----------

