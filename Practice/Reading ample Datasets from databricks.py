# Databricks notebook source
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import *
import pyspark.sql.functions as F
import re
from pyspark.sql import types
from datetime import datetime
import traceback
from random import randint, randrange
conf = pyspark.SparkConf()
spark = SparkSession.builder.config(conf = conf).getOrCreate()

# COMMAND ----------

display(dbutils.fs.ls('/databricks-datasets'))
# display(dbutils.fs.ls('dbfs:/databricks-datasets/COVID/'))

# COMMAND ----------

display(dbutils.fs.ls('dbfs:/databricks-datasets/genomics/'))

# COMMAND ----------

# MAGIC %sql
# MAGIC SET spark.databricks.delta.formatCheck.enabled=false

# COMMAND ----------

covid_df = spark.read.format('json').load('dbfs:/databricks-datasets/genomics/test-vcfs/')

# COMMAND ----------

covid_df.printSchema()

# COMMAND ----------

covid_df.show()

# COMMAND ----------

