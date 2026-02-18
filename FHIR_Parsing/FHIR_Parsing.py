# Databricks notebook source
from pyspark.sql.functions import col
BUNDLE_PATH="s3://hls-eng-data-public/data/synthea/fhir/fhir/"
files=dbutils.fs.ls(BUNDLE_PATH)
print(f'there are {len(files)} bundles to process')
display(files)

# COMMAND ----------

import pyspark.sql.functions as F
df = spark.read.option("multiline","true").option("mergeSchema", "true").json('s3://hls-eng-data-public/data/synthea/fhir/fhir/*.json')
df_synthea=df.select("type","resourceType","entry").select(F.explode("entry").alias('entry')).select("entry.fullUrl","entry.request","entry.resource.*")
display(df_synthea)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- drop schema synthea_db CASCADE;
# MAGIC -- drop schema synthea_db_silver CASCADE;
# MAGIC create schema if not exists synthea_db;
# MAGIC create schema if not exists synthea_db_silver;

# COMMAND ----------

from pyspark.sql.functions import col
# Get the distinct resource types from the DataFrame
resource_types = [row['resourceType'] for row in df_synthea.select('resourceType').distinct().collect()]

# Loop through each resource type and process them
for resource_type in resource_types:
    # Dynamically create table names
    table_name = f"synthea_db.{resource_type}"    
    # Filter data for the current resource type
    df = df_synthea.filter(F.col('resourceType') == resource_type)
    df_nonnull = df.na.drop(how="all")
    # Write original cleaned data to the table
    df_nonnull.write \
        .option("mergeSchema", "true") \
        .mode("overwrite") \
        .saveAsTable(table_name)
