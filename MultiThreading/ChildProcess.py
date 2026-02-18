# Databricks notebook source
dbutils.widgets.text("name"," ")
dbutils.widgets.text("age"," ")
Name= dbutils.widgets.get("name")
Age= dbutils.widgets.get("age")
print("Name =", Name)
print("Age =", Age)

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Create a SparkSession
spark = SparkSession.builder.appName("Testing PySpark Example").getOrCreate()

# COMMAND ----------

sample_data = [{"name": "John    D.", "age": 30},
  {"name": "Alice   G.", "age": 25},
  {"name": "Bob  T.", "age": 35},
  {"name": "Eve   A.", "age": 28}]
columns = ["name", "age"]
df = spark.createDataFrame(sample_data,columns)

# COMMAND ----------

from pyspark.sql.functions import col, regexp_replace

# Remove additional spaces in name
def remove_extra_spaces(df, column_name):
    # Remove extra spaces from the specified column
    df_transformed = df.withColumn(column_name, regexp_replace(col(column_name), "\\s+", " "))

    return df_transformed

transformed_df = remove_extra_spaces(df, "name")

# COMMAND ----------

new_row = spark.createDataFrame([(Name, Age)], columns)
new_transformed_df = transformed_df.union(new_row)
display(new_transformed_df)

# COMMAND ----------

table_name = "uc_payer_analytics_ingestion.default.delta_table_new"

# Write the DataFrame to the Delta table in append mode
new_transformed_df.write.format("delta").mode("append").saveAsTable(table_name)
